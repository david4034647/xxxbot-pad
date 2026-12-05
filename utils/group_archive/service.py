"""Asynchronous group archive writer service.

Drains the durable :class:`deploy.gewe.archive_queue.ArchiveQueue` into the
:class:`utils.group_archive.repository.ArchiveRepository`.

Lifecycle::

    svc = GroupArchiveService(queue=..., repository=...)
    await svc.run()        # blocks until close()
    # or, for one-shot drains:
    result = await svc.run_once()

The service uses a unique ``owner`` token for queue lease semantics so that
multiple service instances (or a crashed predecessor) cannot double-claim
rows.  SQLite queue calls are always dispatched via ``asyncio.to_thread``
so the event loop is never blocked.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
import uuid
from typing import Any, Optional

log = logging.getLogger(__name__)


class GroupArchiveService:
    """Async consumer that moves queue rows into the archive repository."""

    def __init__(
        self,
        *,
        queue: Any,
        repository: Any,
        batch_size: int = 200,
        flush_interval_ms: int = 1000,
        max_retries: int = 5,
        base_backoff_seconds: float = 1.0,
        max_backoff_seconds: float = 60.0,
        jitter: bool = True,
        lease_seconds: float = 300.0,
        owner: Optional[str] = None,
        sleep_fn: Any = None,
        random_fn: Any = None,
    ) -> None:
        self.queue = queue
        self.repository = repository
        self.batch_size = int(batch_size)
        self.flush_interval_ms = int(flush_interval_ms)
        self.max_retries = int(max_retries)
        self.base_backoff_seconds = float(base_backoff_seconds)
        self.max_backoff_seconds = float(max_backoff_seconds)
        self.jitter = bool(jitter)
        self.lease_seconds = float(lease_seconds)
        self.owner = owner or f"archive-writer-{uuid.uuid4().hex[:12]}"
        self._sleep = sleep_fn if sleep_fn is not None else asyncio.sleep
        self._random = random_fn if random_fn is not None else random.random
        self._closed = asyncio.Event()
        self._running = False
        self._run_lock = asyncio.Lock()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def run_once(self) -> dict:
        """Claim one batch, insert into repository, ack on success.

        Returns a dict with ``claimed``, ``inserted``, and ``mapping``
        (event_key -> archived message id).  On DB failure the rows are
        scheduled for retry with bounded exponential backoff and the
        returned dict has ``inserted == 0``.
        """
        entries = await asyncio.to_thread(
            self.queue.claim_batch,
            self.batch_size,
            owner=self.owner,
            lease_seconds=self.lease_seconds,
        )
        if not entries:
            return {"claimed": 0, "inserted": 0, "mapping": {}}

        # Defensive: drop private entries before hitting the repository.
        valid = []
        skipped = 0
        for e in entries:
            if isinstance(e.group_wxid, str) and e.group_wxid.endswith("@chatroom"):
                valid.append(e)
            else:
                skipped += 1
                log.warning("skipping private/non-group entry %s", e.event_key)

        if not valid:
            # Ack the skipped ones so they don't loop forever.
            ids = [e.id for e in entries]
            await asyncio.to_thread(self.queue.ack, ids, owner=self.owner)
            return {"claimed": len(entries), "inserted": 0, "mapping": {}, "skipped": skipped}

        batch = [
            {
                "event_key": e.event_key,
                "group_wxid": e.group_wxid,
                "raw": e.raw,
                "normalized": e.normalized,
            }
            for e in valid
        ]

        try:
            mapping = await self.repository.insert_batch(batch)
        except Exception as exc:
            log.warning("archive insert_batch failed: %s", exc)
            ids = [e.id for e in valid]
            delay = self._backoff(valid[0].attempts if valid else 0)
            await asyncio.to_thread(
                self.queue.retry, ids, str(exc), delay, owner=self.owner
            )
            return {
                "claimed": len(entries),
                "inserted": 0,
                "mapping": {},
                "error": str(exc),
            }

        # Ack only AFTER successful DB commit.
        valid_ids = {e.id for e in valid}
        ids = [e.id for e in valid]
        # Also ack any skipped private entries.
        ids.extend(e.id for e in entries if e.id not in valid_ids)
        await asyncio.to_thread(self.queue.ack, ids, owner=self.owner)
        return {
            "claimed": len(entries),
            "inserted": len(mapping),
            "mapping": mapping,
        }

    async def run(self) -> None:
        """Main loop: drain backlog, then wait for next due / flush interval."""
        async with self._run_lock:
            if self._running:
                raise RuntimeError("run() already in progress")
            self._running = True
        try:
            while not self._closed.is_set():
                result = await self.run_once()
                if result["claimed"] > 0 and result["inserted"] > 0:
                    # Drain backlog immediately.
                    continue
                # Idle: wait for flush interval or next due row.
                wait = self.flush_interval_ms / 1000.0
                next_due = await asyncio.to_thread(self.queue.next_due)
                if next_due is not None:
                    delta = next_due - time.time()
                    if delta > 0:
                        wait = min(wait, delta)
                    else:
                        wait = 0.01
                try:
                    await asyncio.wait_for(self._closed.wait(), timeout=wait)
                except asyncio.TimeoutError:
                    pass
        finally:
            self._running = False

    async def close(self) -> None:
        """Signal the run loop to stop.  Does not ack uncommitted work."""
        self._closed.set()

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _backoff(self, attempts: int) -> float:
        """Bounded exponential backoff with optional jitter."""
        exp = min(attempts, 30)
        delay = min(self.base_backoff_seconds * (2 ** exp), self.max_backoff_seconds)
        if self.jitter:
            delay = delay * (0.5 + self._random())
        return delay
