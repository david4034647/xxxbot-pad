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
import sqlite3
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
        self._active_task: Optional[asyncio.Task] = None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def run_once(self, *, include_media_jobs: bool = True) -> dict:
        """Claim one batch, insert into repository, ack on success.

        Returns a dict with ``claimed``, ``inserted``, and ``mapping``
        (event_key -> archived message id).  On DB failure the rows are
        scheduled for retry with bounded exponential backoff (grouped by
        attempts) or dead-lettered if max_retries is exceeded.

        ``include_media_jobs`` controls whether ``committed_media_jobs`` is
        queried after a successful insert.  Production writer loops that
        do not consume media jobs inline can pass ``False`` to avoid an
        unnecessary DB query per batch.  Defaults to ``True`` for backward
        compatibility.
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
            await self._handle_batch_failure(valid, exc)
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
        result = {
            "claimed": len(entries),
            "inserted": len(mapping),
            "mapping": mapping,
        }
        if include_media_jobs:
            result["media_jobs"] = await self.repository.committed_media_jobs(mapping.values())
        return result

    async def run(self) -> None:
        """Main loop: drain backlog, then wait for next due / flush interval."""
        async with self._run_lock:
            if self._running:
                raise RuntimeError("run() already in progress")
            self._running = True
        self._active_task = asyncio.current_task()
        try:
            while not self._closed.is_set():
                # Production writer loop does not consume media jobs inline;
                # the ArchiveMediaService polls them independently.  Skip
                # the committed_media_jobs query to avoid unnecessary DB work.
                try:
                    result = await self.run_once(include_media_jobs=False)
                except sqlite3.OperationalError as exc:
                    # Transient DB errors (e.g. receiver DB briefly locked
                    # or schema not yet visible) must not silently kill the
                    # writer.  Log and back off, then retry on next tick.
                    log.warning("archive writer transient OperationalError: %s", exc)
                    try:
                        await asyncio.wait_for(
                            self._closed.wait(),
                            timeout=max(0.05, self.flush_interval_ms / 1000.0),
                        )
                    except asyncio.TimeoutError:
                        pass
                    continue
                if result["claimed"] > 0 and result["inserted"] > 0:
                    # Drain backlog immediately.
                    continue
                # Idle: wait for flush interval or next due row.
                # Early wake for imminent due rows; anti-spin floor of 50ms.
                # When rows are locked by another owner (next_due in the past
                # but we claimed 0), keep the full flush wait to avoid spin.
                wait = self.flush_interval_ms / 1000.0
                try:
                    next_due = await asyncio.to_thread(self.queue.next_due)
                except sqlite3.OperationalError as exc:
                    log.warning("archive writer next_due OperationalError: %s", exc)
                    next_due = None
                if next_due is not None:
                    delta = next_due - time.time()
                    if delta > 0:
                        wait = max(0.05, min(wait, delta))
                    # If next_due is in the past but we claimed 0 rows,
                    # rows are locked by another owner; keep flush wait.
                try:
                    await asyncio.wait_for(self._closed.wait(), timeout=wait)
                except asyncio.TimeoutError:
                    pass
        except asyncio.CancelledError:
            pass
        finally:
            self._running = False
            self._active_task = None

    async def close(self, timeout: float = 10.0) -> None:
        """Signal the run loop to stop and wait for active work.

        Waits up to ``timeout`` seconds for the active run/run_once to
        finish.  If the work is hung, cancels it and awaits termination.
        Does not ack uncommitted rows.
        """
        self._closed.set()
        task = self._active_task
        if task is None or task.done():
            return
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=timeout)
        except asyncio.TimeoutError:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _handle_batch_failure(self, entries: list, exc: Exception) -> None:
        """Group entries by attempts and apply retry or dead-letter."""
        # Separate entries into retry-eligible and dead-letter groups.
        retry_groups: dict[int, list] = {}
        dead_ids: list[int] = []
        for e in entries:
            if e.attempts + 1 >= self.max_retries:
                dead_ids.append(e.id)
            else:
                retry_groups.setdefault(e.attempts, []).append(e.id)

        # Dead-letter rows that have exhausted retries.
        if dead_ids:
            await asyncio.to_thread(
                self.queue.dead_letter, dead_ids, str(exc), owner=self.owner,
            )

        # Retry each group with its own backoff delay.
        for attempts, ids in retry_groups.items():
            delay = self._backoff(attempts)
            await asyncio.to_thread(
                self.queue.retry, ids, str(exc), delay, owner=self.owner,
            )

    def _backoff(self, attempts: int) -> float:
        """Bounded exponential backoff with optional jitter."""
        exp = min(attempts, 30)
        delay = min(self.base_backoff_seconds * (2 ** exp), self.max_backoff_seconds)
        if self.jitter:
            delay = delay * (0.5 + self._random())
        return delay
