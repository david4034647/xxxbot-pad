"""In-memory conversation state for the LinkAI plugin.

Pure standard-library module: no network, no WechatAPI, no third-party deps.
Keys are opaque strings supplied by callers (private keys are user-based,
group keys are group+sender-based); this module does not interpret them.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Any

# Conservative deterministic token estimate: 1 token per 4 characters of
# content, plus a fixed per-message overhead for role/formatting.
_CHARS_PER_TOKEN = 4
_MESSAGE_OVERHEAD_TOKENS = 4


@dataclass
class _PendingMedia:
    payload: Any
    expires_at: float


@dataclass
class _Conversation:
    history: list[dict[str, str]] = field(default_factory=list)
    summary_id: str | None = None
    file_id: str | None = None
    pending_media: dict[str, _PendingMedia] = field(default_factory=dict)


class ConversationStore:
    """Per-key conversation state: history, document mode, pending media, locks."""

    def __init__(self, max_messages: int = 300, max_tokens: int = 4_000) -> None:
        if max_messages <= 0:
            raise ValueError("max_messages must be positive")
        if max_tokens <= 0:
            raise ValueError("max_tokens must be positive")
        self._max_messages = max_messages
        self._max_tokens = max_tokens
        self._conversations: dict[str, _Conversation] = {}
        self._locks: dict[str, asyncio.Lock] = {}

    # ------------------------------------------------------------------
    # History
    # ------------------------------------------------------------------

    def _conv(self, key: str) -> _Conversation:
        conv = self._conversations.get(key)
        if conv is None:
            conv = _Conversation()
            self._conversations[key] = conv
        return conv

    def history(self, key: str) -> list[dict[str, str]]:
        """Return a copy of the chronological history for ``key``."""
        conv = self._conversations.get(key)
        if conv is None:
            return []
        return [dict(m) for m in conv.history]

    def append_success(self, key: str, user_message: str, assistant_message: str) -> None:
        """Atomically append a successful user/assistant pair and trim oldest.

        Pair-safe trimming: retained history always consists of complete
        user/assistant pairs and therefore starts with a user message.
        When ``max_messages`` is odd, the store keeps at most
        ``max_messages - 1`` records so a leading assistant is never left
        behind after trimming.
        """
        conv = self._conv(key)
        conv.history.append({"role": "user", "content": user_message})
        conv.history.append({"role": "assistant", "content": assistant_message})
        # Round cap down to an even number so history is always whole pairs.
        cap = self._max_messages - (self._max_messages % 2)
        if len(conv.history) > cap:
            del conv.history[: len(conv.history) - cap]

    # ------------------------------------------------------------------
    # Token budget / request building
    # ------------------------------------------------------------------

    @staticmethod
    def estimate_tokens(messages: list[dict[str, str]]) -> int:
        """Conservative deterministic token estimate including per-message overhead."""
        total = 0
        for m in messages:
            content = m.get("content", "") or ""
            total += _MESSAGE_OVERHEAD_TOKENS + (len(content) + _CHARS_PER_TOKEN - 1) // _CHARS_PER_TOKEN
        return total

    def request_messages(
        self, key: str, current_user_message: str
    ) -> list[dict[str, str]]:
        """Build a request payload without mutating history.

        Selects as many newest records as fit within ``max_tokens`` while
        always including ``current_user_message``. The current message is
        returned alone if it alone exceeds the budget. Result is in
        chronological order and any leading context always starts with a
        user message (incomplete leading pairs are dropped). Returned
        dicts are defensive copies.
        """
        current = {"role": "user", "content": current_user_message}
        conv = self._conversations.get(key)
        history = list(conv.history) if conv is not None else []

        current_cost = self.estimate_tokens([current])
        if current_cost >= self._max_tokens:
            return [current]

        budget = self._max_tokens - current_cost
        # Walk history newest-first, greedily keeping messages that fit.
        selected_reversed: list[dict[str, str]] = []
        for message in reversed(history):
            cost = self.estimate_tokens([message])
            if cost <= budget:
                selected_reversed.append(message)
                budget -= cost
            else:
                # Stop at the first message that does not fit; older messages
                # are unlikely to be more useful than the newest ones.
                break
        selected_reversed.reverse()
        # Drop any leading assistant messages so the context starts with a
        # complete user/assistant pair. This can happen when the budget
        # fits an assistant but not its paired user message.
        start = 0
        while start < len(selected_reversed) and selected_reversed[start]["role"] == "assistant":
            start += 1
        selected = selected_reversed[start:]
        # Defensive copies so callers cannot mutate internal state.
        return [dict(m) for m in selected] + [current]

    # ------------------------------------------------------------------
    # Document state
    # ------------------------------------------------------------------

    def set_summary(self, key: str, summary_id: str) -> None:
        self._conv(key).summary_id = summary_id

    def summary_id(self, key: str) -> str | None:
        conv = self._conversations.get(key)
        return conv.summary_id if conv is not None else None

    def open_document(self, key: str, file_id: str) -> bool:
        conv = self._conversations.get(key)
        if conv is None or conv.summary_id is None:
            return False
        conv.file_id = file_id
        return True

    def file_id(self, key: str) -> str | None:
        conv = self._conversations.get(key)
        return conv.file_id if conv is not None else None

    def exit_document(self, key: str) -> None:
        conv = self._conversations.get(key)
        if conv is not None:
            conv.file_id = None

    def reset(self, key: str) -> None:
        """Clear history, summary, file_id, and pending media for ``key``."""
        self._conversations.pop(key, None)
        # Locks are intentionally retained: another caller may hold them.

    # ------------------------------------------------------------------
    # Pending media
    # ------------------------------------------------------------------

    def set_pending_media(
        self, key: str, name: str, payload: Any, ttl_seconds: float
    ) -> None:
        conv = self._conv(key)
        conv.pending_media[name] = _PendingMedia(
            payload=payload, expires_at=time.monotonic() + ttl_seconds
        )

    def _get_live_media(self, key: str, name: str) -> _PendingMedia | None:
        conv = self._conversations.get(key)
        if conv is None:
            return None
        entry = conv.pending_media.get(name)
        if entry is None:
            return None
        if time.monotonic() >= entry.expires_at:
            # Lazy eviction of expired entry.
            conv.pending_media.pop(name, None)
            return None
        return entry

    def get_pending_media(self, key: str, name: str) -> Any | None:
        entry = self._get_live_media(key, name)
        return entry.payload if entry is not None else None

    def consume_pending_media(self, key: str, name: str) -> Any | None:
        entry = self._get_live_media(key, name)
        if entry is None:
            return None
        conv = self._conversations[key]
        conv.pending_media.pop(name, None)
        return entry.payload

    def clear_pending_media(self, key: str, name: str | None = None) -> None:
        conv = self._conversations.get(key)
        if conv is None:
            return
        if name is None:
            conv.pending_media.clear()
        else:
            conv.pending_media.pop(name, None)

    # ------------------------------------------------------------------
    # Locks
    # ------------------------------------------------------------------

    def lock(self, key: str) -> asyncio.Lock:
        """Return a stable asyncio.Lock for ``key``; independent across keys."""
        lock = self._locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[key] = lock
        return lock
