"""Unit tests for plugins.LinkAI.conversation.ConversationStore.

These tests are intentionally independent of network, WechatAPI, and any
third-party services. They exercise the pure in-memory conversation state
used by the LinkAI plugin.
"""

from __future__ import annotations

import asyncio
import time
import unittest

from plugins.LinkAI.conversation import ConversationStore


class TestHistoryRetention(unittest.TestCase):
    def test_305_appends_trim_to_300_preserving_newest_order(self) -> None:
        store = ConversationStore(max_messages=300, max_tokens=10_000)
        key = "user:alice"
        for i in range(305):
            store.append_success(key, f"u{i}", f"a{i}")

        history = store.history(key)
        # max_messages=300 individual records = 150 user/assistant pairs.
        # After 305 appends (610 records), the oldest 310 records (155 pairs)
        # are dropped, leaving the newest 300 records (pairs 155..304).
        self.assertEqual(len(history), 300)
        self.assertEqual(history[0]["role"], "user")
        self.assertEqual(history[0]["content"], "u155")
        self.assertEqual(history[1]["role"], "assistant")
        self.assertEqual(history[1]["content"], "a155")
        # Newest pair is preserved at the tail.
        self.assertEqual(history[-2]["content"], "u304")
        self.assertEqual(history[-1]["content"], "a304")

    def test_histories_are_isolated_per_key_and_history_returns_copy(self) -> None:
        store = ConversationStore(max_messages=10, max_tokens=1_000)
        store.append_success("user:a", "hello-a", "reply-a")
        store.append_success("user:b", "hello-b", "reply-b")

        history_a = store.history("user:a")
        history_b = store.history("user:b")
        self.assertEqual([m["content"] for m in history_a], ["hello-a", "reply-a"])
        self.assertEqual([m["content"] for m in history_b], ["hello-b", "reply-b"])

        # Mutating the returned list must not affect internal state.
        history_a.append({"role": "user", "content": "tampered"})
        history_a[0]["content"] = "tampered"
        self.assertEqual(
            [m["content"] for m in store.history("user:a")],
            ["hello-a", "reply-a"],
        )

    def test_odd_max_messages_trims_to_pair_boundary(self) -> None:
        # Pair-safe behavior: when max_messages is odd, the store keeps at
        # most max_messages records AND the retained history always starts
        # with a user message (a complete user/assistant pair). The store
        # achieves this by dropping one extra oldest record when trimming
        # would otherwise leave a leading assistant.
        store = ConversationStore(max_messages=5, max_tokens=10_000)
        key = "k"
        for i in range(4):
            store.append_success(key, f"u{i}", f"a{i}")

        history = store.history(key)
        # 4 pairs = 8 records, max_messages=5. Naive trim to 5 would leave
        # a leading assistant; pair-safe trim keeps 4 records (2 pairs).
        self.assertLessEqual(len(history), 5)
        self.assertEqual(len(history) % 2, 0)
        self.assertEqual(history[0]["role"], "user")
        # Newest pair is preserved.
        self.assertEqual(history[-2]["content"], "u3")
        self.assertEqual(history[-1]["content"], "a3")
        # Chronological roles alternate user/assistant.
        for idx, msg in enumerate(history):
            self.assertEqual(msg["role"], "user" if idx % 2 == 0 else "assistant")


class TestAppendAndRequestMessages(unittest.TestCase):
    def test_append_success_adds_pair_and_request_messages_does_not_mutate(self) -> None:
        store = ConversationStore(max_messages=10, max_tokens=1_000)
        store.append_success("k", "u1", "a1")
        before = store.history("k")

        request = store.request_messages("k", "u2")
        # Request contains history + current message.
        self.assertEqual(
            [(m["role"], m["content"]) for m in request],
            [("user", "u1"), ("assistant", "a1"), ("user", "u2")],
        )
        # Internal history unchanged.
        self.assertEqual(store.history("k"), before)

    def test_request_messages_on_empty_history_returns_only_current(self) -> None:
        store = ConversationStore(max_messages=10, max_tokens=1_000)
        request = store.request_messages("empty", "hi")
        self.assertEqual(request, [{"role": "user", "content": "hi"}])
        self.assertEqual(store.history("empty"), [])

    def test_request_messages_never_starts_with_leading_assistant(self) -> None:
        # Regression: budget selection must drop any incomplete leading
        # context so the returned history (excluding the current message)
        # always starts with a user message.
        store = ConversationStore(max_messages=100, max_tokens=10_000)
        key = "k"
        store.append_success(key, "u1", "a1")
        store.append_success(key, "u2", "a2")
        store.append_success(key, "u3", "a3")

        # Craft a budget that fits the newest assistant + current user but
        # not the matching user message. Without pair-aware trimming this
        # would yield a leading assistant.
        newest_assistant = {"role": "assistant", "content": "a3"}
        current = {"role": "user", "content": "current"}
        tight_budget = ConversationStore.estimate_tokens([newest_assistant, current])
        store_tight = ConversationStore(max_messages=100, max_tokens=tight_budget)
        store_tight.append_success(key, "u1", "a1")
        store_tight.append_success(key, "u2", "a2")
        store_tight.append_success(key, "u3", "a3")

        request = store_tight.request_messages(key, "current")
        # Last message is always the current user message.
        self.assertEqual(request[-1], {"role": "user", "content": "current"})
        # Any leading context must start with user.
        if len(request) > 1:
            self.assertEqual(request[0]["role"], "user")
        # Roles alternate properly throughout.
        for idx, msg in enumerate(request):
            expected = "user" if idx % 2 == 0 else "assistant"
            self.assertEqual(msg["role"], expected, f"bad role at index {idx}: {msg}")

    def test_request_messages_returns_defensive_copies(self) -> None:
        # Regression: mutating the dicts returned by request_messages must
        # not affect internal history state.
        store = ConversationStore(max_messages=10, max_tokens=10_000)
        store.append_success("k", "u1", "a1")

        request = store.request_messages("k", "u2")
        # Mutate every returned dict.
        for msg in request:
            msg["content"] = "tampered"
            msg["role"] = "system"

        # Internal history must be unchanged.
        self.assertEqual(
            store.history("k"),
            [
                {"role": "user", "content": "u1"},
                {"role": "assistant", "content": "a1"},
            ],
        )


class TestTokenBudget(unittest.TestCase):
    def test_budget_picks_newest_fitting_in_chronological_order(self) -> None:
        # Craft a tight budget that fits only the newest pair + current.
        # estimate_tokens is part of the public API; we use it to compute a
        # budget that fits exactly one pair plus the current message.
        one_pair_cost = ConversationStore.estimate_tokens(
            [
                {"role": "user", "content": "u3"},
                {"role": "assistant", "content": "a3"},
                {"role": "user", "content": "current"},
            ]
        )
        key = "k"
        store_tight = ConversationStore(max_messages=100, max_tokens=one_pair_cost)
        store_tight.append_success(key, "u1", "a1")
        store_tight.append_success(key, "u2", "a2")
        store_tight.append_success(key, "u3", "a3")

        request = store_tight.request_messages(key, "current")
        contents = [m["content"] for m in request]
        self.assertEqual(contents, ["u3", "a3", "current"])

    def test_current_message_over_budget_is_returned_alone(self) -> None:
        store = ConversationStore(max_messages=10, max_tokens=5)
        store.append_success("k", "old-user", "old-assistant")
        long_message = "x" * 500
        request = store.request_messages("k", long_message)
        self.assertEqual(request, [{"role": "user", "content": long_message}])
        # History untouched.
        self.assertEqual(len(store.history("k")), 2)

    def test_estimate_tokens_includes_message_overhead(self) -> None:
        empty = ConversationStore.estimate_tokens([])
        one = ConversationStore.estimate_tokens([{"role": "user", "content": "hi"}])
        two = ConversationStore.estimate_tokens(
            [
                {"role": "user", "content": "hi"},
                {"role": "user", "content": "hi"},
            ]
        )
        self.assertEqual(empty, 0)
        self.assertGreater(one, 0)
        # Adding a second message increases cost by at least the per-message
        # overhead, not just by content length.
        self.assertGreater(two, one)


class TestDocumentState(unittest.TestCase):
    def test_open_document_without_summary_returns_false(self) -> None:
        store = ConversationStore(max_messages=10, max_tokens=1_000)
        self.assertFalse(store.open_document("k", "file-1"))
        self.assertIsNone(store.file_id("k"))

    def test_document_transitions(self) -> None:
        store = ConversationStore(max_messages=10, max_tokens=1_000)
        store.append_success("k", "u", "a")
        store.set_summary("k", "summary-1")
        self.assertTrue(store.open_document("k", "file-1"))
        self.assertEqual(store.file_id("k"), "file-1")

        store.exit_document("k")
        self.assertIsNone(store.file_id("k"))
        # Ordinary history preserved.
        self.assertEqual(len(store.history("k")), 2)
        # Summary preserved: can reopen without re-setting summary.
        self.assertTrue(store.open_document("k", "file-2"))
        self.assertEqual(store.file_id("k"), "file-2")

    def test_reset_clears_history_summary_file_and_pending_media(self) -> None:
        store = ConversationStore(max_messages=10, max_tokens=1_000)
        store.append_success("k", "u", "a")
        store.set_summary("k", "summary-1")
        store.open_document("k", "file-1")
        store.set_pending_media("k", "image", {"path": "/tmp/x.png"}, ttl_seconds=60)

        store.reset("k")

        self.assertEqual(store.history("k"), [])
        self.assertIsNone(store.file_id("k"))
        self.assertFalse(store.open_document("k", "file-2"))
        self.assertIsNone(store.get_pending_media("k", "image"))

    def test_summary_id_getter_returns_none_when_unset(self) -> None:
        store = ConversationStore(max_messages=10, max_tokens=1_000)
        self.assertIsNone(store.summary_id("missing"))

    def test_summary_id_getter_returns_value_after_set(self) -> None:
        store = ConversationStore(max_messages=10, max_tokens=1_000)
        store.set_summary("k", "summary-1")
        self.assertEqual(store.summary_id("k"), "summary-1")

    def test_summary_id_cleared_by_reset(self) -> None:
        store = ConversationStore(max_messages=10, max_tokens=1_000)
        store.set_summary("k", "summary-1")
        store.reset("k")
        self.assertIsNone(store.summary_id("k"))


class TestPendingMedia(unittest.TestCase):
    def test_set_get_consume_clear(self) -> None:
        store = ConversationStore(max_messages=10, max_tokens=1_000)
        store.set_pending_media("k", "image", {"path": "/a.png"}, ttl_seconds=60)
        store.set_pending_media("k", "voice", {"path": "/a.mp3"}, ttl_seconds=60)

        self.assertEqual(store.get_pending_media("k", "image"), {"path": "/a.png"})
        # get does not consume.
        self.assertEqual(store.get_pending_media("k", "image"), {"path": "/a.png"})

        consumed = store.consume_pending_media("k", "image")
        self.assertEqual(consumed, {"path": "/a.png"})
        self.assertIsNone(store.get_pending_media("k", "image"))
        # Other named entries are independent.
        self.assertEqual(store.get_pending_media("k", "voice"), {"path": "/a.mp3"})

        store.clear_pending_media("k")
        self.assertIsNone(store.get_pending_media("k", "voice"))

    def test_expired_media_is_not_returned(self) -> None:
        store = ConversationStore(max_messages=10, max_tokens=1_000)
        store.set_pending_media("k", "image", {"path": "/a.png"}, ttl_seconds=0.05)
        time.sleep(0.1)
        self.assertIsNone(store.get_pending_media("k", "image"))
        self.assertIsNone(store.consume_pending_media("k", "image"))

    def test_reset_clears_pending_media(self) -> None:
        store = ConversationStore(max_messages=10, max_tokens=1_000)
        store.set_pending_media("k", "image", {"path": "/a.png"}, ttl_seconds=60)
        store.reset("k")
        self.assertIsNone(store.get_pending_media("k", "image"))


class TestLocks(unittest.TestCase):
    def test_lock_identity_and_independence(self) -> None:
        store = ConversationStore(max_messages=10, max_tokens=1_000)
        lock_a1 = store.lock("a")
        lock_a2 = store.lock("a")
        lock_b = store.lock("b")

        self.assertIs(lock_a1, lock_a2)
        self.assertIsNot(lock_a1, lock_b)
        self.assertIsInstance(lock_a1, asyncio.Lock)

    def test_locks_are_usable_in_async_context(self) -> None:
        store = ConversationStore(max_messages=10, max_tokens=1_000)

        async def use_lock() -> bool:
            lock = store.lock("k")
            async with lock:
                return lock.locked()

        self.assertTrue(asyncio.run(use_lock()))


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
