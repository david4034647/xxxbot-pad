"""Durable group archive queue backed by SQLite.

Shares the same SQLite database file as the normal GeWe inbox by default.
A single-writer consumer (Task 8) will call :meth:`ArchiveQueue.claim_batch`,
perform side effects (persist messages / media), then :meth:`ArchiveQueue.ack`
the committed ids.  On failure the consumer calls :meth:`ArchiveQueue.retry`
to schedule the row for a later attempt.

Crash semantics: rows are never deleted before ``ack``.  A new
:class:`ArchiveQueue` instance pointed at the same DB will see the same
unacknowledged rows in :meth:`claim_batch` order.

Single-process, single-writer assumption: only one consumer calls
``claim_batch`` / ``ack`` / ``retry`` at a time.  All operations are
synchronous ``sqlite3`` and intended to be invoked via ``asyncio.to_thread``
from async consumers.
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
        # ``connection_factory`` is injectable for tests; by default we open
        # a fresh short-lived connection per operation with a busy timeout.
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
            db.execute(
                "CREATE INDEX IF NOT EXISTS idx_archive_queue_group ON archive_queue(group_wxid)"
            )
            db.execute(
                "CREATE INDEX IF NOT EXISTS idx_archive_queue_available ON archive_queue(available_at, id)"
            )

    # ------------------------------------------------------------------
    # Producer API
    # ------------------------------------------------------------------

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
        ts = time.time() if now is None else float(now)
        raw_json = json.dumps(raw_event, ensure_ascii=False)
        norm_json = json.dumps(normalized, ensure_ascii=False)
        with self._connect() as db:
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

    # ------------------------------------------------------------------
    # Consumer API
    # ------------------------------------------------------------------

    def claim_batch(
        self, limit: int, now: "float | None" = None
    ) -> list[ArchiveEntry]:
        """Return up to ``limit`` due entries ordered by id.

        Does NOT delete or lock rows; the consumer must call :meth:`ack`
        after committing side effects.  On crash, the same rows will be
        returned again on the next call.
        """
        if limit <= 0:
            return []
        ts = time.time() if now is None else float(now)
        with self._connect() as db:
            rows = db.execute(
                """
                SELECT id, event_key, group_wxid, raw_payload, normalized_payload,
                       attempts, enqueued_at, available_at
                FROM archive_queue
                WHERE available_at <= ?
                ORDER BY id ASC
                LIMIT ?
                """,
                (ts, limit),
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
            for r in rows
        ]

    def ack(self, ids: Iterable[int]) -> None:
        """Delete the given committed ids in a single transaction.

        Empty input is a no-op.
        """
        id_list = [int(i) for i in ids]
        if not id_list:
            return
        placeholders = ",".join("?" for _ in id_list)
        with self._connect() as db:
            db.execute(
                f"DELETE FROM archive_queue WHERE id IN ({placeholders})",
                id_list,
            )

    def retry(
        self,
        ids: Iterable[int],
        error: str,
        delay_seconds: float,
        now: "float | None" = None,
    ) -> None:
        """Schedule the given ids for a later attempt.

        Increments ``attempts`` and sets ``available_at = now + delay``.
        ``error`` is truncated to a safe length so a pathological payload
        cannot bloat the row.
        """
        id_list = [int(i) for i in ids]
        if not id_list:
            return
        ts = time.time() if now is None else float(now)
        next_at = ts + max(0.0, float(delay_seconds))
        safe_err = (error or "")[:_ERROR_CAP]
        placeholders = ",".join("?" for _ in id_list)
        with self._connect() as db:
            db.execute(
                f"""
                UPDATE archive_queue
                SET attempts = attempts + 1,
                    available_at = ?,
                    last_error = ?
                WHERE id IN ({placeholders})
                """,
                [next_at, safe_err, *id_list],
            )

    # ------------------------------------------------------------------
    # Introspection helpers
    # ------------------------------------------------------------------

    def pending(self) -> int:
        """Return the total number of rows currently in the queue."""
        with self._connect() as db:
            return int(db.execute("SELECT COUNT(*) FROM archive_queue").fetchone()[0])

    def next_due(self) -> "float | None":
        """Return the smallest ``available_at`` among pending rows, or None."""
        with self._connect() as db:
            row = db.execute(
                "SELECT MIN(available_at) FROM archive_queue"
            ).fetchone()
        return row[0] if row and row[0] is not None else None

    def status(self) -> dict:
        """Return a small status dict useful for diagnostics."""
        with self._connect() as db:
            total = db.execute("SELECT COUNT(*) FROM archive_queue").fetchone()[0]
            row = db.execute(
                "SELECT MIN(available_at) FROM archive_queue"
            ).fetchone()
        return {
            "pending": int(total),
            "next_due": row[0] if row and row[0] is not None else None,
        }
