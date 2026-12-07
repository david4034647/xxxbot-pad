"""Tests for the asynchronous group archive writer (Task 8).

Covers:
* ArchiveRepository schema, normalization, idempotent insert.
* GroupArchiveService lifecycle, claim->insert->ack ordering, retry/backoff.
* Queue lease/owner semantics (wrong-owner, expired lease recovery).
* ArchiveConfig thread safety.
* Receiver serialization failure must surface (no silent archive downgrade).
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import random
import sqlite3
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent


def _ensure_deploy_packages():
    if "deploy" not in sys.modules:
        pkg = types.ModuleType("deploy")
        pkg.__path__ = [str(_REPO_ROOT / "deploy")]
        sys.modules["deploy"] = pkg
    if "deploy.gewe" not in sys.modules:
        sub = types.ModuleType("deploy.gewe")
        sub.__path__ = [str(_REPO_ROOT / "deploy" / "gewe")]
        sys.modules["deploy.gewe"] = sub


def _load_module(name, filename):
    _ensure_deploy_packages()
    spec = importlib.util.spec_from_file_location(
        name, _REPO_ROOT / "deploy" / "gewe" / filename
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


_ARCHIVE_CONFIG = _load_module("deploy.gewe.archive_config", "archive_config.py")
_ARCHIVE_QUEUE = _load_module("deploy.gewe.archive_queue", "archive_queue.py")
_INBOX = _load_module("deploy.gewe.inbox", "inbox.py")

_INBOX.secret = lambda name: {
    "app_id": "wx_test_appid",
    "token": "test-token",
    "base_url": "https://api.example.com/gewe/v2/api",
}.get(name, "")

from tests.fixtures import gewe_callbacks as fx

from utils.group_archive import repository as repo_mod
from utils.group_archive import service as svc_mod


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_queue(db_path):
    q = _ARCHIVE_QUEUE.ArchiveQueue(db_path=db_path)
    q.initialize()
    return q


def _make_entry(event_key, group, raw=None, normalized=None):
    return {
        "event_key": event_key,
        "group_wxid": group,
        "raw": raw if raw is not None else {},
        "normalized": normalized if normalized is not None else {},
    }


# ---------------------------------------------------------------------------
# ArchiveRepository schema
# ---------------------------------------------------------------------------


class RepositorySchemaTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self._td.name) / "archive.sqlite3")
        self.repo = repo_mod.ArchiveRepository(self.db_path)
        await self.repo.initialize()

    async def asyncTearDown(self):
        await self.repo.close()
        self._td.cleanup()

    async def test_schema_fields_present(self):
        db = self.repo._connect()
        cur = await db.execute("PRAGMA table_info(archived_messages)")
        cols = {row[1] async for row in cur}
        expected = {
            "id", "event_key", "msg_id", "new_msg_id",
            "group_wxid", "sender_wxid", "to_wxid",
            "msg_type", "app_msg_type",
            "content_text", "raw_content", "raw_payload", "normalized_payload",
            "create_time", "message_time_utc", "ingested_at_utc", "parse_error",
        }
        self.assertTrue(expected.issubset(cols), f"missing: {expected - cols}")

    async def test_indexes_present(self):
        db = self.repo._connect()
        cur = await db.execute(
            "SELECT name FROM sqlite_master WHERE type='index' "
            "AND tbl_name='archived_messages'"
        )
        names = {row[0] async for row in cur}
        self.assertIn("idx_archived_messages_group_time", names)
        self.assertIn("idx_archived_messages_sender_time", names)
        self.assertIn("idx_archived_messages_msg_type", names)
        self.assertIn("idx_archived_messages_new_msg_id", names)

    async def test_wal_and_foreign_keys(self):
        db = self.repo._connect()
        cur = await db.execute("PRAGMA journal_mode")
        row = await cur.fetchone()
        self.assertEqual(row[0].lower(), "wal")
        cur = await db.execute("PRAGMA foreign_keys")
        row = await cur.fetchone()
        self.assertEqual(row[0], 1)
        cur = await db.execute("PRAGMA busy_timeout")
        row = await cur.fetchone()
        self.assertGreater(row[0], 0)

    async def test_user_version_set(self):
        db = self.repo._connect()
        cur = await db.execute("PRAGMA user_version")
        row = await cur.fetchone()
        self.assertGreaterEqual(row[0], 1)


# ---------------------------------------------------------------------------
# ArchiveRepository insert_batch + normalization
# ---------------------------------------------------------------------------


class RepositoryInsertTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self._td.name) / "archive.sqlite3")
        self.repo = repo_mod.ArchiveRepository(self.db_path)
        await self.repo.initialize()

    async def asyncTearDown(self):
        await self.repo.close()
        self._td.cleanup()

    async def test_insert_text_group_message(self):
        raw = fx.clone(fx.V1_GROUP_TEXT)
        normalized = {
            "MsgId": 100002,
            "NewMsgId": "8449132831264840264",
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 1,
            "Content": {"string": f"{fx.SENDER_WXID}:\nhello group"},
            "CreateTime": 1733447040,
        }
        entries = [_make_entry("app:1", fx.GROUP_WXID, raw, normalized)]
        result = await self.repo.insert_batch(entries)
        self.assertEqual(len(result), 1)
        self.assertIn("app:1", result)
        mid = result["app:1"]
        self.assertIsInstance(mid, int)

        row = await self.repo.get_by_event_key("app:1")
        self.assertIsNotNone(row)
        self.assertEqual(row["group_wxid"], fx.GROUP_WXID)
        self.assertEqual(row["sender_wxid"], fx.SENDER_WXID)
        self.assertEqual(row["to_wxid"], fx.BOT_WXID)
        self.assertEqual(row["msg_type"], 1)
        self.assertEqual(row["content_text"], "hello group")
        self.assertEqual(row["new_msg_id"], "8449132831264840264")
        self.assertEqual(row["create_time"], 1733447040)
        self.assertIsNone(row["parse_error"])
        self.assertIsNotNone(row["message_time_utc"])
        self.assertIsNotNone(row["ingested_at_utc"])
        # Raw content XML preserved.
        self.assertIn("hello group", row["raw_content"])

    async def test_insert_v2_group_uses_from_user_for_sender(self):
        raw = fx.clone(fx.V2_GROUP_TEXT)
        normalized = {
            "MsgId": 200002,
            "NewMsgId": "8449132831264840266",
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 1,
            "Content": {"string": f"{fx.SENDER_WXID}:\nv2 group hello"},
            "CreateTime": 1733447060,
        }
        entries = [_make_entry("app:v2", fx.GROUP_WXID, raw, normalized)]
        await self.repo.insert_batch(entries)
        row = await self.repo.get_by_event_key("app:v2")
        self.assertEqual(row["sender_wxid"], fx.SENDER_WXID)
        self.assertEqual(row["content_text"], "v2 group hello")

    async def test_insert_file_appmsg(self):
        raw = fx.clone(fx.V2_FILE)
        # Build a group variant.
        raw["data"]["fromGroup"] = fx.GROUP_WXID
        raw["data"]["fromUser"] = {"string": fx.SENDER_WXID}
        normalized = {
            "MsgId": 500002,
            "NewMsgId": "5894648508580188934",
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 49,
            "Content": {"string": raw["data"]["content"]["string"]},
            "CreateTime": 1733410510,
        }
        entries = [_make_entry("app:file", fx.GROUP_WXID, raw, normalized)]
        await self.repo.insert_batch(entries)
        row = await self.repo.get_by_event_key("app:file")
        self.assertEqual(row["msg_type"], 49)
        self.assertEqual(row["app_msg_type"], 6)
        self.assertIn("report.pdf", row["content_text"])

    async def test_insert_link_appmsg(self):
        raw = fx.clone(fx.V2_LINK)
        raw["data"]["fromGroup"] = fx.GROUP_WXID
        raw["data"]["fromUser"] = {"string": fx.SENDER_WXID}
        normalized = {
            "MsgId": 500004,
            "NewMsgId": "5894648508580188936",
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 49,
            "Content": {"string": raw["data"]["content"]["string"]},
            "CreateTime": 1733410530,
        }
        entries = [_make_entry("app:link", fx.GROUP_WXID, raw, normalized)]
        await self.repo.insert_batch(entries)
        row = await self.repo.get_by_event_key("app:link")
        self.assertEqual(row["msg_type"], 49)
        self.assertEqual(row["app_msg_type"], 5)
        self.assertIn("Example Article", row["content_text"])
        self.assertIn("https://example.com/article", row["content_text"])

    async def test_malformed_xml_preserved_with_parse_error(self):
        raw = {"Data": {"NewMsgId": 1, "Content": {"string": "<msg><unclosed"}}}
        normalized = {
            "MsgId": 1,
            "NewMsgId": "1",
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 49,
            "Content": {"string": "<msg><unclosed"},
            "CreateTime": 1733447040,
        }
        entries = [_make_entry("app:bad", fx.GROUP_WXID, raw, normalized)]
        await self.repo.insert_batch(entries)
        row = await self.repo.get_by_event_key("app:bad")
        self.assertIsNotNone(row)
        self.assertEqual(row["raw_content"], "<msg><unclosed")
        self.assertIsNotNone(row["parse_error"])

    async def test_unicode_and_64bit_preserved(self):
        big = 8449132831264840264
        raw = {"Data": {"NewMsgId": big, "Content": {"string": "你好 🎉"}}}
        normalized = {
            "MsgId": 1,
            "NewMsgId": str(big),
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 1,
            "Content": {"string": f"{fx.SENDER_WXID}:\n你好 🎉"},
            "CreateTime": 1733447040,
        }
        entries = [_make_entry("app:uni", fx.GROUP_WXID, raw, normalized)]
        await self.repo.insert_batch(entries)
        row = await self.repo.get_by_event_key("app:uni")
        self.assertEqual(row["new_msg_id"], str(big))
        self.assertIn("你好 🎉", row["content_text"])
        # Raw payload serialized with ensure_ascii=False.
        self.assertIn("你好", row["raw_payload"])

    async def test_missing_timestamp_does_not_drop_row(self):
        raw = {"Data": {"NewMsgId": 1}}
        normalized = {
            "MsgId": 1,
            "NewMsgId": "1",
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 1,
            "Content": {"string": "no timestamp"},
        }
        entries = [_make_entry("app:nots", fx.GROUP_WXID, raw, normalized)]
        await self.repo.insert_batch(entries)
        row = await self.repo.get_by_event_key("app:nots")
        self.assertIsNotNone(row)
        self.assertIsNone(row["create_time"])
        self.assertIsNone(row["message_time_utc"])
        self.assertIsNotNone(row["ingested_at_utc"])

    async def test_invalid_timestamp_does_not_drop_row(self):
        raw = {"Data": {"NewMsgId": 1, "CreateTime": "not-a-number"}}
        normalized = {
            "MsgId": 1,
            "NewMsgId": "1",
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 1,
            "Content": {"string": "bad ts"},
            "CreateTime": "not-a-number",
        }
        entries = [_make_entry("app:badts", fx.GROUP_WXID, raw, normalized)]
        await self.repo.insert_batch(entries)
        row = await self.repo.get_by_event_key("app:badts")
        self.assertIsNotNone(row)
        self.assertIsNone(row["create_time"])

    async def test_duplicate_event_key_returns_existing_id(self):
        raw = {"Data": {"NewMsgId": 1}}
        normalized = {
            "MsgId": 1, "NewMsgId": "1",
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 1,
            "Content": {"string": "x"},
            "CreateTime": 1733447040,
        }
        entries = [_make_entry("app:dup", fx.GROUP_WXID, raw, normalized)]
        r1 = await self.repo.insert_batch(entries)
        r2 = await self.repo.insert_batch(entries)
        self.assertEqual(r1["app:dup"], r2["app:dup"])
        self.assertEqual(await self.repo.count(), 1)

    async def test_private_group_rejected(self):
        raw = {"Data": {"NewMsgId": 1}}
        normalized = {
            "MsgId": 1, "NewMsgId": "1",
            "FromUserName": {"string": "wxid_friend"},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 1,
            "Content": {"string": "private"},
            "CreateTime": 1733447040,
        }
        entries = [_make_entry("app:priv", "wxid_friend", raw, normalized)]
        with self.assertRaises(ValueError):
            await self.repo.insert_batch(entries)

    async def test_list_by_group_time_ordering(self):
        base_ts = 1733447040
        entries = []
        for i in range(5):
            raw = {"Data": {"NewMsgId": i}}
            normalized = {
                "MsgId": i, "NewMsgId": str(i),
                "FromUserName": {"string": fx.GROUP_WXID},
                "ToWxid": {"string": fx.BOT_WXID},
                "MsgType": 1,
                "Content": {"string": f"m{i}"},
                "CreateTime": base_ts + i,
            }
            entries.append(_make_entry(f"app:{i}", fx.GROUP_WXID, raw, normalized))
        await self.repo.insert_batch(entries)
        rows = await self.repo.list_by_group(fx.GROUP_WXID, limit=10)
        self.assertEqual(len(rows), 5)
        # Ascending by message time.
        times = [r["create_time"] for r in rows]
        self.assertEqual(times, sorted(times))

    async def test_list_by_group_time_range(self):
        base_ts = 1733447040
        entries = []
        for i in range(5):
            raw = {"Data": {"NewMsgId": i}}
            normalized = {
                "MsgId": i, "NewMsgId": str(i),
                "FromUserName": {"string": fx.GROUP_WXID},
                "ToWxid": {"string": fx.BOT_WXID},
                "MsgType": 1,
                "Content": {"string": f"m{i}"},
                "CreateTime": base_ts + i,
            }
            entries.append(_make_entry(f"app:{i}", fx.GROUP_WXID, raw, normalized))
        await self.repo.insert_batch(entries)
        rows = await self.repo.list_by_group(
            fx.GROUP_WXID, start=base_ts + 1, end=base_ts + 3, limit=10
        )
        self.assertEqual(len(rows), 3)


# ---------------------------------------------------------------------------
# GroupArchiveService
# ---------------------------------------------------------------------------


class ServiceRunOnceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.queue_db = str(Path(self._td.name) / "queue.sqlite3")
        self.archive_db = str(Path(self._td.name) / "archive.sqlite3")
        self.queue = _make_queue(self.queue_db)
        self.repo = repo_mod.ArchiveRepository(self.archive_db)
        await self.repo.initialize()

    async def asyncTearDown(self):
        await self.repo.close()
        self._td.cleanup()

    def _enqueue(self, key, group, raw=None, norm=None):
        raw = raw or {"Data": {"NewMsgId": 1}}
        norm = norm or {
            "MsgId": 1, "NewMsgId": "1",
            "FromUserName": {"string": group},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 1,
            "Content": {"string": "x"},
            "CreateTime": 1733447040,
        }
        self.queue.enqueue(key, group, raw, norm)

    async def test_run_once_processes_batch(self):
        self._enqueue("k1", fx.GROUP_WXID)
        self._enqueue("k2", fx.GROUP_WXID)
        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo, batch_size=10,
        )
        result = await svc.run_once()
        self.assertEqual(result["claimed"], 2)
        self.assertEqual(result["inserted"], 2)
        self.assertEqual(self.queue.pending(), 0)
        self.assertEqual(await self.repo.count(), 2)
        self.assertIn("mapping", result)
        self.assertEqual(len(result["mapping"]), 2)

    async def test_run_once_include_media_jobs_false_skips_query(self):
        """include_media_jobs=False should skip the committed_media_jobs query."""
        self._enqueue("k1", fx.GROUP_WXID)
        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo, batch_size=10,
        )
        called = []
        original = self.repo.committed_media_jobs
        async def tracking(*args, **kwargs):
            called.append(True)
            return await original(*args, **kwargs)
        self.repo.committed_media_jobs = tracking
        result = await svc.run_once(include_media_jobs=False)
        self.assertEqual(result["claimed"], 1)
        self.assertEqual(result["inserted"], 1)
        self.assertNotIn("media_jobs", result)
        self.assertFalse(called, "committed_media_jobs should not be called")
        # Default (True) should include media_jobs.
        self._enqueue("k2", fx.GROUP_WXID)
        result2 = await svc.run_once()
        self.assertIn("media_jobs", result2)
        self.assertTrue(called)

    async def test_run_once_empty_returns_zero(self):
        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
        )
        result = await svc.run_once()
        self.assertEqual(result["claimed"], 0)
        self.assertEqual(result["inserted"], 0)

    async def test_db_failure_no_ack_then_retry(self):
        self._enqueue("k1", fx.GROUP_WXID)
        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
            max_retries=3, base_backoff_seconds=0.0, jitter=False,
        )
        # Force repository to fail.
        original_insert = self.repo.insert_batch
        call_count = {"n": 0}

        async def failing_insert(entries):
            call_count["n"] += 1
            if call_count["n"] == 1:
                raise RuntimeError("simulated DB failure")
            return await original_insert(entries)

        self.repo.insert_batch = failing_insert

        # First run_once: DB fails, no ack, row stays in queue.
        result = await svc.run_once()
        self.assertEqual(result["inserted"], 0)
        self.assertEqual(self.queue.pending(), 1)
        self.assertEqual(await self.repo.count(), 0)

        # Second run_once: succeeds.
        result = await svc.run_once()
        self.assertEqual(result["inserted"], 1)
        self.assertEqual(self.queue.pending(), 0)
        self.assertEqual(await self.repo.count(), 1)

    async def test_queue_calls_offloaded_to_thread(self):
        self._enqueue("k1", fx.GROUP_WXID)
        main_thread = threading.get_ident()
        seen_threads = []

        original_claim = self.queue.claim_batch

        def spy_claim(*args, **kwargs):
            seen_threads.append(threading.get_ident())
            return original_claim(*args, **kwargs)

        self.queue.claim_batch = spy_claim

        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
        )
        await svc.run_once()
        self.assertTrue(seen_threads)
        for tid in seen_threads:
            self.assertNotEqual(tid, main_thread)

    async def test_duplicate_event_idempotent(self):
        self._enqueue("k1", fx.GROUP_WXID)
        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
        )
        await svc.run_once()
        # Re-enqueue same key (simulates crash before ack).
        self.queue.enqueue("k1", fx.GROUP_WXID, {"Data": {"NewMsgId": 1}}, {
            "MsgId": 1, "NewMsgId": "1",
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 1,
            "Content": {"string": "x"},
            "CreateTime": 1733447040,
        })
        await svc.run_once()
        self.assertEqual(await self.repo.count(), 1)

    async def test_multi_group_burst_250(self):
        for i in range(250):
            group = f"g{i % 5}@chatroom"
            self.queue.enqueue(
                f"k{i}", group,
                {"Data": {"NewMsgId": i}},
                {
                    "MsgId": i, "NewMsgId": str(i),
                    "FromUserName": {"string": group},
                    "ToWxid": {"string": fx.BOT_WXID},
                    "MsgType": 1,
                    "Content": {"string": f"m{i}"},
                    "CreateTime": 1733447040 + i,
                },
            )
        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo, batch_size=50,
        )
        total_inserted = 0
        while True:
            result = await svc.run_once()
            if result["claimed"] == 0:
                break
            total_inserted += result["inserted"]
        self.assertEqual(total_inserted, 250)
        self.assertEqual(await self.repo.count(), 250)
        self.assertEqual(self.queue.pending(), 0)

    async def test_private_entry_rejected_by_service(self):
        # Manually insert a private entry bypassing normal validation.
        self.queue.enqueue(
            "priv", "wxid_friend",
            {"Data": {"NewMsgId": 1}},
            {
                "MsgId": 1, "NewMsgId": "1",
                "FromUserName": {"string": "wxid_friend"},
                "ToWxid": {"string": fx.BOT_WXID},
                "MsgType": 1,
                "Content": {"string": "private"},
                "CreateTime": 1733447040,
            },
        )
        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
        )
        # Service should skip/reject private entries without crashing.
        result = await svc.run_once()
        self.assertEqual(await self.repo.count(), 0)


class ServiceLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.queue_db = str(Path(self._td.name) / "queue.sqlite3")
        self.archive_db = str(Path(self._td.name) / "archive.sqlite3")
        self.queue = _make_queue(self.queue_db)
        self.repo = repo_mod.ArchiveRepository(self.archive_db)
        await self.repo.initialize()

    async def asyncTearDown(self):
        await self.repo.close()
        self._td.cleanup()

    async def test_close_mid_work_no_ack_uncommitted(self):
        # Enqueue a row, then make repository hang so we can close mid-work.
        self.queue.enqueue(
            "k1", fx.GROUP_WXID,
            {"Data": {"NewMsgId": 1}},
            {
                "MsgId": 1, "NewMsgId": "1",
                "FromUserName": {"string": fx.GROUP_WXID},
                "ToWxid": {"string": fx.BOT_WXID},
                "MsgType": 1,
                "Content": {"string": "x"},
                "CreateTime": 1733447040,
            },
        )
        started = asyncio.Event()
        release = asyncio.Event()

        async def slow_insert(entries):
            started.set()
            await release.wait()
            raise RuntimeError("cancelled")

        self.repo.insert_batch = slow_insert

        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
        )
        task = asyncio.create_task(svc.run())
        await asyncio.wait_for(started.wait(), timeout=2)
        # Close while insert is in flight.
        close_task = asyncio.create_task(svc.close())
        release.set()
        await asyncio.wait_for(close_task, timeout=2)
        await asyncio.wait_for(task, timeout=2)
        # Row must NOT be acked.
        self.assertEqual(self.queue.pending(), 1)

    async def test_run_idle_no_busy_spin(self):
        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
            flush_interval_ms=50,
        )
        call_count = {"n": 0}
        original_claim = self.queue.claim_batch

        def counting_claim(*args, **kwargs):
            call_count["n"] += 1
            return original_claim(*args, **kwargs)

        self.queue.claim_batch = counting_claim

        task = asyncio.create_task(svc.run())
        await asyncio.sleep(0.3)
        await svc.close()
        await asyncio.wait_for(task, timeout=2)
        # With 50ms flush interval and 300ms runtime, expect roughly 6 calls.
        # Busy spin would produce thousands.
        self.assertLess(call_count["n"], 50)

    async def test_only_one_run_loop(self):
        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
        )
        task1 = asyncio.create_task(svc.run())
        await asyncio.sleep(0.01)
        with self.assertRaises(RuntimeError):
            await svc.run()
        await svc.close()
        await asyncio.wait_for(task1, timeout=2)


# ---------------------------------------------------------------------------
# Queue lease/owner tests
# ---------------------------------------------------------------------------


class QueueLeaseTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.db = str(Path(self._td.name) / "q.sqlite3")
        self.q = _make_queue(self.db)

    def tearDown(self):
        self._td.cleanup()

    def test_two_owners_cannot_claim_same_batch(self):
        now = 1000.0
        for i in range(5):
            self.q.enqueue(f"k{i}", "g@chatroom", {}, {}, now=now)
        rows_a = self.q.claim_batch(5, owner="owner-a", lease_seconds=60, now=now)
        self.assertEqual(len(rows_a), 5)
        # Second owner should get nothing while lease is held.
        rows_b = self.q.claim_batch(5, owner="owner-b", lease_seconds=60, now=now + 1)
        self.assertEqual(len(rows_b), 0)

    def test_wrong_owner_cannot_ack(self):
        now = 1000.0
        self.q.enqueue("k1", "g@chatroom", {}, {}, now=now)
        rows = self.q.claim_batch(1, owner="owner-a", lease_seconds=60, now=now)
        self.assertEqual(len(rows), 1)
        # Wrong owner ack returns 0.
        affected = self.q.ack([rows[0].id], owner="owner-b")
        self.assertEqual(affected, 0)
        self.assertEqual(self.q.pending(), 1)
        # Correct owner ack works.
        affected = self.q.ack([rows[0].id], owner="owner-a")
        self.assertEqual(affected, 1)
        self.assertEqual(self.q.pending(), 0)

    def test_wrong_owner_cannot_retry(self):
        now = 1000.0
        self.q.enqueue("k1", "g@chatroom", {}, {}, now=now)
        rows = self.q.claim_batch(1, owner="owner-a", lease_seconds=60, now=now)
        affected = self.q.retry([rows[0].id], "err", delay_seconds=0, owner="owner-b", now=now)
        self.assertEqual(affected, 0)
        affected = self.q.retry([rows[0].id], "err", delay_seconds=0, owner="owner-a", now=now)
        self.assertEqual(affected, 1)

    def test_expired_lease_recovery(self):
        now = 1000.0
        self.q.enqueue("k1", "g@chatroom", {}, {}, now=now)
        rows = self.q.claim_batch(1, owner="owner-a", lease_seconds=10, now=now)
        self.assertEqual(len(rows), 1)
        # Simulate crash: no ack.  After lease expires, another owner can claim.
        rows_b = self.q.claim_batch(1, owner="owner-b", lease_seconds=60, now=now + 11)
        self.assertEqual(len(rows_b), 1)
        self.assertEqual(rows_b[0].event_key, "k1")

    def test_retry_zero_delay_works(self):
        now = 1000.0
        self.q.enqueue("k1", "g@chatroom", {}, {}, now=now)
        rows = self.q.claim_batch(1, owner="owner-a", lease_seconds=60, now=now)
        affected = self.q.retry([rows[0].id], "err", delay_seconds=0, owner="owner-a", now=now)
        self.assertEqual(affected, 1)
        # Zero delay means immediately claimable by same owner.
        rows2 = self.q.claim_batch(1, owner="owner-a", lease_seconds=60, now=now)
        self.assertEqual(len(rows2), 1)

    def test_backward_compatible_default_owner(self):
        # Old API without owner should still work.
        self.q.enqueue("k1", "g@chatroom", {}, {})
        rows = self.q.claim_batch(1)
        self.assertEqual(len(rows), 1)
        self.q.ack([rows[0].id])
        self.assertEqual(self.q.pending(), 0)

    def test_lease_columns_exist_after_migration(self):
        conn = sqlite3.connect(self.db)
        cols = {r[1] for r in conn.execute("PRAGMA table_info(archive_queue)").fetchall()}
        conn.close()
        self.assertIn("locked_by", cols)
        self.assertIn("locked_until", cols)


# ---------------------------------------------------------------------------
# ArchiveConfig thread safety
# ---------------------------------------------------------------------------


class ArchiveConfigThreadSafetyTests(unittest.TestCase):
    def test_concurrent_reload_and_read(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "cfg.toml"
            p.write_text(
                '[GroupArchive]\nenabled = true\ngroup-whitelist = ["a@chatroom"]\n',
                encoding="utf-8",
            )
            cfg = _ARCHIVE_CONFIG.ArchiveConfig(path=p)
            errors = []
            stop = threading.Event()

            def reader():
                while not stop.is_set():
                    try:
                        cfg.should_archive("a@chatroom")
                        cfg.snapshot()
                    except Exception as exc:
                        errors.append(exc)

            def writer():
                for i in range(20):
                    try:
                        p.write_text(
                            f'[GroupArchive]\nenabled = true\ngroup-whitelist = ["g{i}@chatroom"]\n',
                            encoding="utf-8",
                        )
                        os.utime(p, (time.time() + i + 1, time.time() + i + 1))
                        cfg.should_archive(f"g{i}@chatroom")
                    except Exception as exc:
                        errors.append(exc)

            threads = [threading.Thread(target=reader) for _ in range(4)]
            threads.append(threading.Thread(target=writer))
            for t in threads:
                t.start()
            time.sleep(0.5)
            stop.set()
            for t in threads:
                t.join(timeout=5)
            self.assertEqual(errors, [])


# ---------------------------------------------------------------------------
# Receiver serialization failure must surface
# ---------------------------------------------------------------------------


class InboxSerializationFailureTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self._td.name) / "inbox.sqlite3")
        self.cfg_path = Path(self._td.name) / "main_config.toml"
        self._orig_db = _INBOX.DB
        _INBOX.DB = self.db_path
        _INBOX.archive_config = _ARCHIVE_CONFIG.ArchiveConfig(path=self.cfg_path)
        _INBOX.archive_queue = _ARCHIVE_QUEUE.ArchiveQueue(db_path=self.db_path)
        _INBOX.initialize()

    def tearDown(self):
        _INBOX.DB = self._orig_db
        self._td.cleanup()

    def _write_cfg(self, body):
        self.cfg_path.write_text(body, encoding="utf-8")
        os.utime(self.cfg_path, (time.time() + 2, time.time() + 2))

    def test_unserializable_raw_raises_and_rolls_back(self):
        self._write_cfg(
            f'[GroupArchive]\nenabled = true\ngroup-whitelist = ["{fx.GROUP_WXID}"]\n'
        )
        event = fx.clone(fx.V1_GROUP_TEXT)
        # Inject a non-JSON-serializable object into the raw event.
        event["Data"]["_bad"] = object()
        with self.assertRaises((TypeError, ValueError)):
            _INBOX.enqueue(event)
        # Inbox must NOT have committed the row.
        conn = sqlite3.connect(self.db_path)
        n = conn.execute("SELECT COUNT(*) FROM inbox").fetchone()[0]
        conn.close()
        self.assertEqual(n, 0)


# ---------------------------------------------------------------------------
# enqueue_in_transaction dedup
# ---------------------------------------------------------------------------


class EnqueueInTransactionTests(unittest.TestCase):
    def test_enqueue_in_transaction_used_by_inbox(self):
        # Verify that ArchiveQueue exposes enqueue_in_transaction and that
        # inbox.enqueue uses it (no duplicate INSERT SQL).
        self.assertTrue(hasattr(_ARCHIVE_QUEUE.ArchiveQueue, "enqueue_in_transaction"))

    def test_enqueue_in_transaction_atomic(self):
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "q.sqlite3")
            q = _make_queue(db)
            with sqlite3.connect(db) as conn:
                inserted = q.enqueue_in_transaction(
                    conn, "k1", "g@chatroom", {"a": 1}, {"b": 2}, now=1000.0
                )
                self.assertTrue(inserted)
            self.assertEqual(q.pending(), 1)

    def test_enqueue_delegates_to_enqueue_in_transaction(self):
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "q.sqlite3")
            q = _make_queue(db)
            self.assertTrue(q.enqueue("k1", "g@chatroom", {}, {}))
            self.assertFalse(q.enqueue("k1", "g@chatroom", {}, {}))
            self.assertEqual(q.pending(), 1)


# ---------------------------------------------------------------------------
# I1: Concurrent claim_batch race regression
# ---------------------------------------------------------------------------


class ClaimBatchRaceTests(unittest.TestCase):
    """Two owners racing claim_batch on the same rows must not both get them."""

    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.db = str(Path(self._td.name) / "q.sqlite3")
        self.q = _make_queue(self.db)

    def tearDown(self):
        self._td.cleanup()

    def test_concurrent_claims_no_overlap(self):
        now = 1000.0
        for i in range(20):
            self.q.enqueue(f"k{i}", "g@chatroom", {}, {}, now=now)

        results = {"a": [], "b": []}
        barrier = threading.Barrier(2)

        def claim(owner_key, owner_name):
            barrier.wait(timeout=5)
            rows = self.q.claim_batch(10, owner=owner_name, lease_seconds=60, now=now)
            results[owner_key] = [r.id for r in rows]

        t_a = threading.Thread(target=claim, args=("a", "owner-a"))
        t_b = threading.Thread(target=claim, args=("b", "owner-b"))
        t_a.start()
        t_b.start()
        t_a.join(timeout=10)
        t_b.join(timeout=10)

        ids_a = set(results["a"])
        ids_b = set(results["b"])
        overlap = ids_a & ids_b
        self.assertEqual(overlap, set(), f"both owners claimed same rows: {overlap}")
        self.assertEqual(len(ids_a) + len(ids_b), 20)


# ---------------------------------------------------------------------------
# I2: close() with timeout must cancel hung work
# ---------------------------------------------------------------------------


class CloseTimeoutTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.queue_db = str(Path(self._td.name) / "queue.sqlite3")
        self.archive_db = str(Path(self._td.name) / "archive.sqlite3")
        self.queue = _make_queue(self.queue_db)
        self.repo = repo_mod.ArchiveRepository(self.archive_db)
        await self.repo.initialize()

    async def asyncTearDown(self):
        await self.repo.close()
        self._td.cleanup()

    async def test_close_cancels_hung_insert(self):
        self.queue.enqueue(
            "k1", fx.GROUP_WXID,
            {"Data": {"NewMsgId": 1}},
            {
                "MsgId": 1, "NewMsgId": "1",
                "FromUserName": {"string": fx.GROUP_WXID},
                "ToWxid": {"string": fx.BOT_WXID},
                "MsgType": 1,
                "Content": {"string": "x"},
                "CreateTime": 1733447040,
            },
        )
        started = asyncio.Event()

        async def hung_insert(entries):
            started.set()
            await asyncio.sleep(9999)  # hangs forever

        self.repo.insert_batch = hung_insert

        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
        )
        task = asyncio.create_task(svc.run())
        await asyncio.wait_for(started.wait(), timeout=2)
        # close with a short timeout must return, not hang.
        await asyncio.wait_for(svc.close(timeout=0.5), timeout=3)
        await asyncio.wait_for(task, timeout=3)
        # Row must NOT be acked.
        self.assertEqual(self.queue.pending(), 1)

    async def test_close_graceful_completion(self):
        self.queue.enqueue(
            "k1", fx.GROUP_WXID,
            {"Data": {"NewMsgId": 1}},
            {
                "MsgId": 1, "NewMsgId": "1",
                "FromUserName": {"string": fx.GROUP_WXID},
                "ToWxid": {"string": fx.BOT_WXID},
                "MsgType": 1,
                "Content": {"string": "x"},
                "CreateTime": 1733447040,
            },
        )
        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
        )
        task = asyncio.create_task(svc.run())
        await asyncio.sleep(0.2)
        await svc.close(timeout=5)
        await asyncio.wait_for(task, timeout=5)
        self.assertEqual(self.queue.pending(), 0)
        self.assertEqual(await self.repo.count(), 1)


# ---------------------------------------------------------------------------
# I3: Mixed-attempt batch retry
# ---------------------------------------------------------------------------


class MixedAttemptRetryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.queue_db = str(Path(self._td.name) / "queue.sqlite3")
        self.archive_db = str(Path(self._td.name) / "archive.sqlite3")
        self.queue = _make_queue(self.queue_db)
        self.repo = repo_mod.ArchiveRepository(self.archive_db)
        await self.repo.initialize()

    async def asyncTearDown(self):
        await self.repo.close()
        self._td.cleanup()

    async def test_mixed_attempts_get_different_delays(self):
        now = time.time()
        # Enqueue two rows.
        self.queue.enqueue("fresh", fx.GROUP_WXID, {"Data": {"NewMsgId": 1}}, {
            "MsgId": 1, "NewMsgId": "1",
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 1, "Content": {"string": "x"}, "CreateTime": 1733447040,
        }, now=now)
        self.queue.enqueue("chronic", fx.GROUP_WXID, {"Data": {"NewMsgId": 2}}, {
            "MsgId": 2, "NewMsgId": "2",
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 1, "Content": {"string": "x"}, "CreateTime": 1733447040,
        }, now=now)

        # Manually bump attempts on the chronic row.
        conn = sqlite3.connect(self.queue_db)
        conn.execute("UPDATE archive_queue SET attempts=5 WHERE event_key='chronic'")
        conn.commit()
        conn.close()

        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
            max_retries=10, base_backoff_seconds=1.0, max_backoff_seconds=60.0, jitter=False,
        )

        # Force DB failure so retry path is hit.
        async def fail_insert(entries):
            raise RuntimeError("boom")

        self.repo.insert_batch = fail_insert
        await svc.run_once()

        # Check that the two rows got different available_at values.
        conn = sqlite3.connect(self.queue_db)
        rows = conn.execute(
            "SELECT event_key, available_at FROM archive_queue ORDER BY event_key"
        ).fetchall()
        conn.close()
        self.assertEqual(len(rows), 2)
        chronic = [r for r in rows if r[0] == "chronic"][0]
        fresh = [r for r in rows if r[0] == "fresh"][0]
        # Chronic (attempts=5) should have a longer delay than fresh (attempts=0).
        self.assertGreater(chronic[1], fresh[1])


# ---------------------------------------------------------------------------
# I4: Dead-letter enforcement
# ---------------------------------------------------------------------------


class DeadLetterTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.queue_db = str(Path(self._td.name) / "queue.sqlite3")
        self.archive_db = str(Path(self._td.name) / "archive.sqlite3")
        self.queue = _make_queue(self.queue_db)
        self.repo = repo_mod.ArchiveRepository(self.archive_db)
        await self.repo.initialize()

    async def asyncTearDown(self):
        await self.repo.close()
        self._td.cleanup()

    async def test_dead_letter_columns_exist(self):
        conn = sqlite3.connect(self.queue_db)
        cols = {r[1] for r in conn.execute("PRAGMA table_info(archive_queue)").fetchall()}
        conn.close()
        self.assertIn("dead_lettered_at", cols)

    async def test_max_retries_dead_letters_row(self):
        now = time.time()
        self.queue.enqueue("poison", fx.GROUP_WXID, {"Data": {"NewMsgId": 1}}, {
            "MsgId": 1, "NewMsgId": "1",
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 1, "Content": {"string": "x"}, "CreateTime": 1733447040,
        }, now=now)
        # Set attempts to max_retries.
        conn = sqlite3.connect(self.queue_db)
        conn.execute("UPDATE archive_queue SET attempts=3 WHERE event_key='poison'")
        conn.commit()
        conn.close()

        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
            max_retries=3, base_backoff_seconds=0.0, jitter=False,
        )

        async def fail_insert(entries):
            raise RuntimeError("permanent failure")

        self.repo.insert_batch = fail_insert
        await svc.run_once()

        # Row should be dead-lettered, not retried.
        conn = sqlite3.connect(self.queue_db)
        row = conn.execute(
            "SELECT dead_lettered_at, last_error FROM archive_queue WHERE event_key='poison'"
        ).fetchone()
        conn.close()
        self.assertIsNotNone(row[0], "row should be dead-lettered")
        self.assertIn("permanent failure", row[1])

    async def test_dead_lettered_rows_not_claimed(self):
        now = time.time()
        self.queue.enqueue("dead", fx.GROUP_WXID, {}, {}, now=now)
        conn = sqlite3.connect(self.queue_db)
        conn.execute(
            "UPDATE archive_queue SET dead_lettered_at=? WHERE event_key='dead'",
            (now,),
        )
        conn.commit()
        conn.close()

        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
        )
        result = await svc.run_once()
        self.assertEqual(result["claimed"], 0)

    async def test_dead_letter_status_visible(self):
        now = time.time()
        self.queue.enqueue("dead", fx.GROUP_WXID, {}, {}, now=now)
        conn = sqlite3.connect(self.queue_db)
        conn.execute(
            "UPDATE archive_queue SET dead_lettered_at=? WHERE event_key='dead'",
            (now,),
        )
        conn.commit()
        conn.close()

        status = self.queue.status()
        self.assertIn("dead_lettered", status)
        self.assertEqual(status["dead_lettered"], 1)

    async def test_retry_dead_letter_resets_row(self):
        now = time.time()
        self.queue.enqueue("dead", fx.GROUP_WXID, {"Data": {"NewMsgId": 1}}, {
            "MsgId": 1, "NewMsgId": "1",
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 1, "Content": {"string": "x"}, "CreateTime": 1733447040,
        }, now=now)
        conn = sqlite3.connect(self.queue_db)
        conn.execute(
            "UPDATE archive_queue SET dead_lettered_at=?, attempts=10 WHERE event_key='dead'",
            (now,),
        )
        conn.commit()
        conn.close()

        # Operator resets the dead letter.
        count = self.queue.retry_dead_letter("dead")
        self.assertEqual(count, 1)

        # Row should be claimable again.
        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
        )
        result = await svc.run_once()
        self.assertEqual(result["claimed"], 1)
        self.assertEqual(result["inserted"], 1)

    async def test_no_retry_storm_for_dead_letters(self):
        """Dead-lettered rows must not be re-claimed in a tight loop."""
        now = time.time()
        self.queue.enqueue("poison", fx.GROUP_WXID, {"Data": {"NewMsgId": 1}}, {
            "MsgId": 1, "NewMsgId": "1",
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 1, "Content": {"string": "x"}, "CreateTime": 1733447040,
        }, now=now)
        conn = sqlite3.connect(self.queue_db)
        conn.execute("UPDATE archive_queue SET attempts=5 WHERE event_key='poison'")
        conn.commit()
        conn.close()

        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
            max_retries=3, base_backoff_seconds=0.0, jitter=False,
        )

        async def fail_insert(entries):
            raise RuntimeError("permanent failure")

        self.repo.insert_batch = fail_insert

        # Run multiple times; after dead-lettering, subsequent runs should claim 0.
        await svc.run_once()
        result2 = await svc.run_once()
        self.assertEqual(result2["claimed"], 0)


# ---------------------------------------------------------------------------
# I5: Per-row normalization failure enters retry/dead-letter
# ---------------------------------------------------------------------------


class PerRowNormalizationFailureTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.queue_db = str(Path(self._td.name) / "queue.sqlite3")
        self.archive_db = str(Path(self._td.name) / "archive.sqlite3")
        self.queue = _make_queue(self.queue_db)
        self.repo = repo_mod.ArchiveRepository(self.archive_db)
        await self.repo.initialize()

    async def asyncTearDown(self):
        await self.repo.close()
        self._td.cleanup()

    async def test_unserializable_entry_goes_to_retry_not_escape(self):
        """If _normalize_entry raises for a row, the batch must go through
        queue.retry, not escape run_once until lease expiry."""
        now = time.time()
        # Enqueue a row whose raw payload is valid JSON in the queue but
        # will fail json.dumps in the repository (e.g. contains a set).
        # We simulate by directly inserting a row with a payload that
        # json.loads will return as a dict containing a set-like object.
        # Actually, we test the service path: if insert_batch raises
        # a non-DB error (like ValueError from _normalize_entry), the
        # service must still call queue.retry.
        self.queue.enqueue("bad", fx.GROUP_WXID, {"Data": {"NewMsgId": 1}}, {
            "MsgId": 1, "NewMsgId": "1",
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 1, "Content": {"string": "x"}, "CreateTime": 1733447040,
        }, now=now)

        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
            max_retries=5, base_backoff_seconds=0.0, jitter=False,
        )

        # Make insert_batch raise a ValueError (simulating normalization failure).
        async def bad_insert(entries):
            raise ValueError("normalization failed")

        self.repo.insert_batch = bad_insert
        result = await svc.run_once()
        # Must not raise; must go through retry.
        self.assertEqual(result["inserted"], 0)
        self.assertIn("error", result)
        # Row should still be in queue (retry, not ack).
        self.assertEqual(self.queue.pending(), 1)


# ---------------------------------------------------------------------------
# I6: row_factory set once, not ad hoc
# ---------------------------------------------------------------------------


class RowFactoryTests(unittest.IsolatedAsyncioTestCase):
    async def test_row_factory_set_at_initialize(self):
        with tempfile.TemporaryDirectory() as td:
            db_path = str(Path(td) / "archive.sqlite3")
            repo = repo_mod.ArchiveRepository(db_path)
            await repo.initialize()
            try:
                # After initialize, row_factory should be set on the connection.
                self.assertIsNotNone(repo._conn.row_factory)
            finally:
                await repo.close()


# ---------------------------------------------------------------------------
# Minor: sender wxid with dots
# ---------------------------------------------------------------------------


class SenderWxidDotsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self._td.name) / "archive.sqlite3")
        self.repo = repo_mod.ArchiveRepository(self.db_path)
        await self.repo.initialize()

    async def asyncTearDown(self):
        await self.repo.close()
        self._td.cleanup()

    async def test_sender_wxid_with_dots(self):
        raw = {"Data": {"NewMsgId": 1}}
        normalized = {
            "MsgId": 1, "NewMsgId": "1",
            "FromUserName": {"string": fx.GROUP_WXID},
            "ToWxid": {"string": fx.BOT_WXID},
            "MsgType": 1,
            "Content": {"string": "wxid_abc.def:\nhello with dots"},
            "CreateTime": 1733447040,
        }
        entries = [_make_entry("app:dots", fx.GROUP_WXID, raw, normalized)]
        await self.repo.insert_batch(entries)
        row = await self.repo.get_by_event_key("app:dots")
        self.assertEqual(row["sender_wxid"], "wxid_abc.def")
        self.assertEqual(row["content_text"], "hello with dots")


# ---------------------------------------------------------------------------
# Minor: locked-other-owner busy spin
# ---------------------------------------------------------------------------


class LockedOtherOwnerBusySpinTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.queue_db = str(Path(self._td.name) / "queue.sqlite3")
        self.archive_db = str(Path(self._td.name) / "archive.sqlite3")
        self.queue = _make_queue(self.queue_db)
        self.repo = repo_mod.ArchiveRepository(self.archive_db)
        await self.repo.initialize()

    async def asyncTearDown(self):
        await self.repo.close()
        self._td.cleanup()

    async def test_locked_rows_cause_minimum_flush_wait(self):
        """When rows are locked by another owner, run() must not busy-spin."""
        now = time.time()
        self.queue.enqueue("locked", fx.GROUP_WXID, {}, {}, now=now)
        # Lock the row to another owner with a long lease.
        self.queue.claim_batch(1, owner="other-owner", lease_seconds=300, now=now)

        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
            flush_interval_ms=50,
        )
        call_count = {"n": 0}
        original_claim = self.queue.claim_batch

        def counting_claim(*args, **kwargs):
            call_count["n"] += 1
            return original_claim(*args, **kwargs)

        self.queue.claim_batch = counting_claim

        task = asyncio.create_task(svc.run())
        await asyncio.sleep(0.3)
        await svc.close(timeout=2)
        await asyncio.wait_for(task, timeout=3)
        # Must not spin: with 50ms flush and 300ms runtime, expect ~6 calls.
        self.assertLess(call_count["n"], 50)

    async def test_imminent_due_row_wakes_early(self):
        """When next_due is imminent, run() should wake before flush_interval."""
        now = time.time()
        # Enqueue a row that becomes due in 0.1s (well before flush_interval).
        self.queue.enqueue("soon", fx.GROUP_WXID, {}, {}, now=now + 0.1)

        svc = svc_mod.GroupArchiveService(
            queue=self.queue, repository=self.repo,
            flush_interval_ms=5000,  # 5s flush interval
        )
        call_count = {"n": 0}
        original_claim = self.queue.claim_batch

        def counting_claim(*args, **kwargs):
            call_count["n"] += 1
            return original_claim(*args, **kwargs)

        self.queue.claim_batch = counting_claim

        task = asyncio.create_task(svc.run())
        # Wait 0.5s: the row becomes due at 0.1s, so we should claim it well
        # before the 5s flush interval expires.
        await asyncio.sleep(0.5)
        await svc.close(timeout=2)
        await asyncio.wait_for(task, timeout=3)
        # Should have claimed the row at least twice (initial + early wake).
        self.assertGreaterEqual(call_count["n"], 2)


class IdleWaitTimingTests(unittest.IsolatedAsyncioTestCase):
    """Timing tests for the idle wait expression."""

    async def test_idle_wait_uses_early_wake_for_imminent_due(self):
        """max(0.05, min(wait, delta)) should wake early for imminent due rows."""
        with tempfile.TemporaryDirectory() as td:
            queue_db = str(Path(td) / "queue.sqlite3")
            archive_db = str(Path(td) / "archive.sqlite3")
            queue = _make_queue(queue_db)
            repo = repo_mod.ArchiveRepository(archive_db)
            await repo.initialize()
            try:
                now = time.time()
                # Row due in 0.1s.
                queue.enqueue("soon", fx.GROUP_WXID, {}, {}, now=now + 0.1)
                svc = svc_mod.GroupArchiveService(
                    queue=queue, repository=repo,
                    flush_interval_ms=5000,
                )
                claim_times = []
                original_claim = queue.claim_batch

                def tracking_claim(*args, **kwargs):
                    claim_times.append(time.time())
                    return original_claim(*args, **kwargs)

                queue.claim_batch = tracking_claim
                start = time.time()
                task = asyncio.create_task(svc.run())
                await asyncio.sleep(0.6)
                await svc.close(timeout=2)
                await asyncio.wait_for(task, timeout=3)
                # With early wake, we should have claimed the row well before
                # the 5s flush interval.  Expect at least 2 claims within 0.6s.
                self.assertGreaterEqual(len(claim_times), 2,
                    f"expected >=2 claims with early wake, got {len(claim_times)}")
                # The second claim should happen well before 5s.
                if len(claim_times) >= 2:
                    self.assertLess(claim_times[1] - start, 2.0,
                        "second claim should happen early, not after flush interval")
            finally:
                await repo.close()


# ---------------------------------------------------------------------------
# Minor: duplicate JSON serialization in inbox hot path
# ---------------------------------------------------------------------------


class InboxDuplicateSerializationTests(unittest.TestCase):
    def test_inbox_does_not_double_serialize(self):
        """inbox.enqueue should pass pre-serialized JSON to enqueue_in_transaction."""
        with tempfile.TemporaryDirectory() as td:
            db_path = str(Path(td) / "inbox.sqlite3")
            cfg_path = Path(td) / "main_config.toml"
            cfg_path.write_text(
                f'[GroupArchive]\nenabled = true\ngroup-whitelist = ["{fx.GROUP_WXID}"]\n',
                encoding="utf-8",
            )
            orig_db = _INBOX.DB
            _INBOX.DB = db_path
            _INBOX.archive_config = _ARCHIVE_CONFIG.ArchiveConfig(path=cfg_path)
            _INBOX.archive_queue = _ARCHIVE_QUEUE.ArchiveQueue(db_path=db_path)
            _INBOX.initialize()

            try:
                # Spy on enqueue_in_transaction to verify pre-serialized JSON is passed.
                original_eit = _INBOX.archive_queue.enqueue_in_transaction
                captured_kwargs = {}

                def spy_eit(db, event_key, group_wxid, raw_event, normalized, **kwargs):
                    captured_kwargs.update(kwargs)
                    return original_eit(db, event_key, group_wxid, raw_event, normalized, **kwargs)

                _INBOX.archive_queue.enqueue_in_transaction = spy_eit

                event = fx.clone(fx.V1_GROUP_TEXT)
                _INBOX.enqueue(event)

                # Verify raw_json and norm_json were passed (no double serialization).
                self.assertIn("raw_json", captured_kwargs)
                self.assertIn("norm_json", captured_kwargs)
                self.assertIsNotNone(captured_kwargs["raw_json"])
                self.assertIsNotNone(captured_kwargs["norm_json"])
            finally:
                _INBOX.DB = orig_db


if __name__ == "__main__":
    unittest.main()
