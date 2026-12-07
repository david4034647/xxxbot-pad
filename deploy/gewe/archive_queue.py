"""Durable group archive queue backed by SQLite.

Shares the same SQLite database file as the normal GeWe inbox by default.
A single-writer consumer (Task 8) will call :meth:`ArchiveQueue.claim_batch`,
perform side effects (persist messages / media), then :meth:`ArchiveQueue.ack`
the committed ids.  On failure the consumer calls :meth:`ArchiveQueue.retry`
to schedule the row for a later attempt.

Crash semantics: rows are never deleted before ``ack``.  A new
:class:`ArchiveQueue` instance pointed at the same DB will see the same
unacknowledged rows in :meth:`claim_batch` order.

Lease safety: ``claim_batch`` accepts an ``owner`` token and
``lease_seconds``.  Claimed rows are locked to that owner until the lease
expires.  ``ack`` and ``retry`` only affect rows owned by the caller.
Expired leases are automatically reclaimable, so a crashed consumer does
not permanently block rows.  The default owner is ``"default"`` for
backward compatibility, but production consumers should use unique owner
IDs.

Dead-letter: rows that exceed ``max_retries`` are marked with
``dead_lettered_at`` instead of being retried indefinitely.  Dead-lettered
rows are excluded from ``claim_batch`` but remain in the table for
operator inspection.  Use :meth:`retry_dead_letter` to reset a row for
re-processing.

Single-process, single-writer assumption: only one consumer calls
``claim_batch`` / ``ack`` / ``retry`` at a time per owner.  All operations
are synchronous ``sqlite3`` and intended to be invoked via
``asyncio.to_thread`` from async consumers.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Optional

log = logging.getLogger(__name__)

# Default DB path matches the normal GeWe inbox so both share one file.
DEFAULT_DB = "/var/lib/gewe/inbox.sqlite3"

# Cap stored error strings so a pathological exception cannot bloat the DB.
_ERROR_CAP = 500

_DEFAULT_OWNER = "default"


@dataclass
class ArchiveEntry:
    """A single archive_queue row returned by :meth:`ArchiveQueue.claim_batch`."""

    id: int
    event_key: str
    group_wxid: str
    raw: dict
    normalized: dict
    attempts: int
    enqueued_at: float
    available_at: float


class ArchiveQueue:
    """Durable FIFO queue for group archive events."""

    def __init__(
        self,
        db_path: "str | Path | None" = None,
        connection_factory: "Optional[Any]" = None,
    ) -> None:
        self.db_path = str(db_path) if db_path is not None else DEFAULT_DB
        self._connection_factory = connection_factory

    # ------------------------------------------------------------------
    # Connection helpers
    # ------------------------------------------------------------------

    def _connect(self) -> sqlite3.Connection:
        if self._connection_factory is not None:
            return self._connection_factory()
        return sqlite3.connect(self.db_path, timeout=5)

    # ------------------------------------------------------------------
    # Schema
    # ------------------------------------------------------------------

    def initialize(self) -> None:
        """Create the archive_queue table and indices if missing.

        Does not touch the normal ``inbox`` / ``failures`` tables.
        Adds lease columns (``locked_by`` / ``locked_until``) and
        dead-letter column (``dead_lettered_at``) via ALTER if absent
        so existing deployments migrate transparently.
        """
        with self._connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute(
                """
                CREATE TABLE IF NOT EXISTS archive_queue (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_key TEXT UNIQUE NOT NULL,
                    group_wxid TEXT NOT NULL,
                    raw_payload TEXT NOT NULL,
                    normalized_payload TEXT NOT NULL,
                    enqueued_at REAL NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    available_at REAL NOT NULL,
                    last_error TEXT
                )
                """
            )
            # Idempotent column migrations.
            cols = {
                r[1] for r in db.execute("PRAGMA table_info(archive_queue)").fetchall()
            }
            if "locked_by" not in cols:
                db.execute("ALTER TABLE archive_queue ADD COLUMN locked_by TEXT")
            if "locked_until" not in cols:
                db.execute("ALTER TABLE archive_queue ADD COLUMN locked_until REAL")
            if "dead_lettered_at" not in cols:
                db.execute("ALTER TABLE archive_queue ADD COLUMN dead_lettered_at REAL")
            db.execute(
                "CREATE INDEX IF NOT EXISTS idx_archive_queue_group ON archive_queue(group_wxid)"
            )
            db.execute(
                "CREATE INDEX IF NOT EXISTS idx_archive_queue_available ON archive_queue(available_at, id)"
            )

    # ------------------------------------------------------------------
    # Producer API
    # ------------------------------------------------------------------

    def enqueue_in_transaction(
        self,
        db: sqlite3.Connection,
        event_key: str,
        group_wxid: str,
        raw_event: dict,
        normalized: dict,
        now: "float | None" = None,
        *,
        raw_json: "str | None" = None,
        norm_json: "str | None" = None,
    ) -> bool:
        """Insert a new archive row inside an existing transaction.

        Returns True iff a row was inserted.  Duplicate ``event_key`` is
        silently ignored (idempotent).  The caller is responsible for
        committing or rolling back the transaction.

        Raises on JSON serialization failure so the caller can roll back
        and retry rather than silently losing the archive row.

        Optional ``raw_json`` / ``norm_json`` allow the caller to pass
        pre-serialized JSON strings to avoid double serialization in hot
        paths.
        """
        ts = time.time() if now is None else float(now)
        if raw_json is None:
            raw_json = json.dumps(raw_event, ensure_ascii=False)
        if norm_json is None:
            norm_json = json.dumps(normalized, ensure_ascii=False)
        cur = db.execute(
            """
            INSERT OR IGNORE INTO archive_queue
                (event_key, group_wxid, raw_payload, normalized_payload,
                 enqueued_at, attempts, available_at)
            VALUES (?, ?, ?, ?, ?, 0, ?)
            """,
            (event_key, group_wxid, raw_json, norm_json, ts, ts),
        )
        return cur.rowcount > 0

    def enqueue(
        self,
        event_key: str,
        group_wxid: str,
        raw_event: dict,
        normalized: dict,
        now: "float | None" = None,
    ) -> bool:
        """Insert a new archive row.  Returns True iff a row was inserted.

        Duplicate ``event_key`` is silently ignored (idempotent).
        """
        with self._connect() as db:
            return self.enqueue_in_transaction(
                db, event_key, group_wxid, raw_event, normalized, now=now
            )

    # ------------------------------------------------------------------
    # Consumer API
    # ------------------------------------------------------------------

    def claim_batch(
        self,
        limit: int,
        owner: str = _DEFAULT_OWNER,
        lease_seconds: float = 300.0,
        now: "float | None" = None,
    ) -> list[ArchiveEntry]:
        """Return up to ``limit`` due entries ordered by id, locked to ``owner``.

        Only claims rows that are unclaimed or whose lease has expired,
        excluding dead-lettered rows.  The UPDATE is conditional on the
        same predicate so concurrent owners cannot double-claim.  On
        crash, the lease expires and another owner can reclaim.
        """
        if limit <= 0:
            return []
        ts = time.time() if now is None else float(now)
        lock_until = ts + max(0.0, float(lease_seconds))
        with self._connect() as db:
            # Atomic conditional UPDATE: only lock rows that match the
            # claimable predicate at UPDATE time.  This prevents the
            # SELECT-then-UPDATE race where two owners both SELECT the
            # same rows before either UPDATEs.
            cur = db.execute(
                """
                UPDATE archive_queue
                SET locked_by = ?, locked_until = ?
                WHERE id IN (
                    SELECT id FROM archive_queue
                    WHERE available_at <= ?
                      AND dead_lettered_at IS NULL
                      AND (locked_by IS NULL OR locked_until <= ? OR locked_by = ?)
                    ORDER BY id ASC
                    LIMIT ?
                )
                AND available_at <= ?
                AND dead_lettered_at IS NULL
                AND (locked_by IS NULL OR locked_until <= ? OR locked_by = ?)
                """,
                (owner, lock_until, ts, ts, owner, limit, ts, ts, owner),
            )
            if cur.rowcount == 0:
                return []
            # Fetch only the rows we actually locked.
            full = db.execute(
                """
                SELECT id, event_key, group_wxid, raw_payload, normalized_payload,
                       attempts, enqueued_at, available_at
                FROM archive_queue
                WHERE locked_by = ? AND locked_until = ?
                ORDER BY id ASC
                """,
                (owner, lock_until),
            ).fetchall()
        return [
            ArchiveEntry(
                id=r[0],
                event_key=r[1],
                group_wxid=r[2],
                raw=json.loads(r[3]),
                normalized=json.loads(r[4]),
                attempts=r[5],
                enqueued_at=r[6],
                available_at=r[7],
            )
            for r in full
        ]

    def ack(self, ids: Iterable[int], owner: str = _DEFAULT_OWNER) -> int:
        """Delete the given committed ids owned by ``owner``.

        Returns the number of rows actually deleted.  Empty input is a no-op.
        """
        id_list = [int(i) for i in ids]
        if not id_list:
            return 0
        placeholders = ",".join("?" for _ in id_list)
        with self._connect() as db:
            cur = db.execute(
                f"DELETE FROM archive_queue WHERE id IN ({placeholders}) AND locked_by = ?",
                [*id_list, owner],
            )
            return cur.rowcount

    def retry(
        self,
        ids: Iterable[int],
        error: str,
        delay_seconds: float,
        owner: str = _DEFAULT_OWNER,
        now: "float | None" = None,
    ) -> int:
        """Schedule the given ids for a later attempt, if owned by ``owner``.

        Increments ``attempts`` and sets ``available_at = now + delay``.
        Also clears the lease so the row becomes claimable after the delay.
        Returns the number of rows actually updated.
        """
        id_list = [int(i) for i in ids]
        if not id_list:
            return 0
        ts = time.time() if now is None else float(now)
        next_at = ts + max(0.0, float(delay_seconds))
        safe_err = (error or "")[:_ERROR_CAP]
        placeholders = ",".join("?" for _ in id_list)
        with self._connect() as db:
            cur = db.execute(
                f"""
                UPDATE archive_queue
                SET attempts = attempts + 1,
                    available_at = ?,
                    last_error = ?,
                    locked_by = NULL,
                    locked_until = NULL
                WHERE id IN ({placeholders}) AND locked_by = ?
                """,
                [next_at, safe_err, *id_list, owner],
            )
            return cur.rowcount

    def dead_letter(
        self,
        ids: Iterable[int],
        error: str,
        owner: str = _DEFAULT_OWNER,
        now: "float | None" = None,
    ) -> int:
        """Mark the given ids as dead-lettered, if owned by ``owner``.

        Sets ``dead_lettered_at`` and clears the lease.  Dead-lettered rows
        are excluded from ``claim_batch`` but remain in the table for
        operator inspection.  Returns the number of rows actually updated.
        """
        id_list = [int(i) for i in ids]
        if not id_list:
            return 0
        ts = time.time() if now is None else float(now)
        safe_err = (error or "")[:_ERROR_CAP]
        placeholders = ",".join("?" for _ in id_list)
        with self._connect() as db:
            cur = db.execute(
                f"""
                UPDATE archive_queue
                SET dead_lettered_at = ?,
                    last_error = ?,
                    locked_by = NULL,
                    locked_until = NULL
                WHERE id IN ({placeholders}) AND locked_by = ?
                """,
                [ts, safe_err, *id_list, owner],
            )
            return cur.rowcount

    def retry_dead_letter(self, event_key: str) -> int:
        """Reset a dead-lettered row so it can be claimed again.

        Clears ``dead_lettered_at``, resets ``attempts`` to 0, and makes
        the row immediately available.  Returns 1 if the row was reset,
        0 if it was not found or not dead-lettered.
        """
        with self._connect() as db:
            cur = db.execute(
                """
                UPDATE archive_queue
                SET dead_lettered_at = NULL,
                    attempts = 0,
                    available_at = ?,
                    locked_by = NULL,
                    locked_until = NULL
                WHERE event_key = ? AND dead_lettered_at IS NOT NULL
                """,
                (time.time(), event_key),
            )
            return cur.rowcount

    # ------------------------------------------------------------------
    # Introspection helpers
    # ------------------------------------------------------------------

    def pending(self) -> int:
        """Return the total number of rows currently in the queue."""
        with self._connect() as db:
            return int(db.execute("SELECT COUNT(*) FROM archive_queue").fetchone()[0])

    def next_due(self) -> "float | None":
        """Return the smallest ``available_at`` among claimable rows, or None."""
        with self._connect() as db:
            row = db.execute(
                "SELECT MIN(available_at) FROM archive_queue WHERE dead_lettered_at IS NULL"
            ).fetchone()
        return row[0] if row and row[0] is not None else None

    def status(self) -> dict:
        """Return a small status dict useful for diagnostics."""
        with self._connect() as db:
            total = db.execute("SELECT COUNT(*) FROM archive_queue").fetchone()[0]
            dead = db.execute(
                "SELECT COUNT(*) FROM archive_queue WHERE dead_lettered_at IS NOT NULL"
            ).fetchone()[0]
            row = db.execute(
                "SELECT MIN(available_at) FROM archive_queue WHERE dead_lettered_at IS NULL"
            ).fetchone()
        return {
            "pending": int(total),
            "dead_lettered": int(dead),
            "next_due": row[0] if row and row[0] is not None else None,
        }
