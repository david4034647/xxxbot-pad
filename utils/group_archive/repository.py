"""aiosqlite-backed repository for archived group messages.

Independent SQLite database (separate from the queue DB) storing normalized
group messages for later analytics / media work.  All operations are async.

Schema is versioned via ``PRAGMA user_version``.  Migration v1 creates the
``archived_messages`` table and indexes.  No private (non-``@chatroom``)
records are accepted.
"""

from __future__ import annotations

import json
import logging
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Optional

import aiosqlite

log = logging.getLogger(__name__)

_SCHEMA_VERSION = 1

# Matches "wxid_xxx:\n<content>" prefix used by XYBot normalization.
# wxid can contain letters, digits, underscores, hyphens, dots, and @.
_SENDER_PREFIX_RE = re.compile(r"^([A-Za-z0-9_\-@.]+):\n", re.DOTALL)


def _extract_string(value: Any) -> str:
    """Extract a string from GeWe's ``{"string": ...}`` or plain str shapes."""
    if isinstance(value, dict):
        s = value.get("string", "")
        return s if isinstance(s, str) else ""
    if isinstance(value, str):
        return value
    return ""


def _safe_int(value: Any) -> Optional[int]:
    """Coerce to int if possible; return None on failure.  Never raises."""
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            return None
    return None


def _epoch_to_utc_iso(epoch: Optional[int]) -> Optional[str]:
    if epoch is None:
        return None
    try:
        return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()
    except (OSError, OverflowError, ValueError):
        return None


def _now_utc_iso() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


def _parse_appmsg(content: str) -> tuple[Optional[int], Optional[str], Optional[str], Optional[str]]:
    """Parse appmsg XML.  Returns (app_msg_type, title, url, parse_error).

    Never raises; on malformed XML returns (None, None, None, error_str).
    """
    if not content or "<" not in content:
        return None, None, None, None
    try:
        root = ET.fromstring(content)
    except ET.ParseError as exc:
        return None, None, None, f"xml parse error: {exc}"
    appmsg = root.find("appmsg")
    if appmsg is None:
        # Could be image/voice/video XML; not an appmsg.
        return None, None, None, None
    type_el = appmsg.find("type")
    title_el = appmsg.find("title")
    url_el = appmsg.find("url")
    app_type = _safe_int(type_el.text if type_el is not None else None)
    title = (title_el.text or "") if title_el is not None else ""
    url = (url_el.text or "") if url_el is not None else ""
    return app_type, title or None, url or None, None


def _derive_content_text(msg_type: Optional[int], app_msg_type: Optional[int],
                         title: Optional[str], url: Optional[str],
                         body: str) -> str:
    """Build a human-readable content_text column value."""
    if msg_type == 1:
        return body
    if msg_type == 49:
        parts = []
        if title:
            parts.append(title)
        if url:
            parts.append(url)
        if parts:
            return " ".join(parts)
        return body
    return body


def _normalize_entry(entry: dict) -> dict:
    """Turn a queue entry into a row dict ready for INSERT.

    Raises ValueError for private (non-@chatroom) groups.
    """
    event_key = entry["event_key"]
    group_wxid = entry["group_wxid"]
    if not isinstance(group_wxid, str) or not group_wxid.endswith("@chatroom"):
        raise ValueError(f"private/non-group wxid rejected: {group_wxid!r}")

    raw = entry.get("raw") or {}
    normalized = entry.get("normalized") or {}

    # IDs preserved as strings.
    msg_id = normalized.get("MsgId")
    new_msg_id = normalized.get("NewMsgId")
    msg_id_str = str(msg_id) if msg_id is not None else None
    new_msg_id_str = str(new_msg_id) if new_msg_id is not None else None

    # wxid fields from normalized dict shapes.
    from_user = _extract_string(normalized.get("FromUserName"))
    to_wxid = _extract_string(normalized.get("ToWxid")) or _extract_string(
        normalized.get("ToUserName")
    )

    # Raw Content preserved verbatim.
    raw_content = _extract_string(normalized.get("Content"))

    # Derive sender: prefer "wxid:\n" prefix; fall back to raw event fromUser.
    sender_wxid = ""
    body = raw_content
    m = _SENDER_PREFIX_RE.match(raw_content)
    if m:
        sender_wxid = m.group(1)
        body = raw_content[m.end():]
    else:
        # v2 raw event: data.fromUser.string is the actual sender.
        data = raw.get("Data") or raw.get("data") or {}
        if isinstance(data, dict):
            sender_wxid = _extract_string(data.get("fromUser")) or _extract_string(
                data.get("FromUserName")
            )
            # If fromUser is the group itself (v1 style), sender is unknown.
            if sender_wxid.endswith("@chatroom"):
                sender_wxid = ""

    msg_type = _safe_int(normalized.get("MsgType"))

    # Parse appmsg XML for file/link metadata.
    app_msg_type, title, url, parse_error = _parse_appmsg(body)

    content_text = _derive_content_text(msg_type, app_msg_type, title, url, body)

    # Timestamp handling: invalid/missing must not drop the row.
    create_time = _safe_int(normalized.get("CreateTime"))
    message_time_utc = _epoch_to_utc_iso(create_time)

    raw_payload = json.dumps(raw, ensure_ascii=False)
    normalized_payload = json.dumps(normalized, ensure_ascii=False)

    return {
        "event_key": event_key,
        "msg_id": msg_id_str,
        "new_msg_id": new_msg_id_str,
        "group_wxid": group_wxid,
        "sender_wxid": sender_wxid or None,
        "to_wxid": to_wxid or None,
        "msg_type": msg_type,
        "app_msg_type": app_msg_type,
        "content_text": content_text,
        "raw_content": raw_content,
        "raw_payload": raw_payload,
        "normalized_payload": normalized_payload,
        "create_time": create_time,
        "message_time_utc": message_time_utc,
        "ingested_at_utc": _now_utc_iso(),
        "parse_error": parse_error,
    }


class ArchiveRepository:
    """Async repository for archived group messages."""

    def __init__(self, db_path: "str | Path") -> None:
        self.db_path = str(db_path)
        self._conn: Optional[aiosqlite.Connection] = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def _connect(self) -> aiosqlite.Connection:
        """Return the shared connection, opening lazily."""
        if self._conn is None:
            raise RuntimeError("repository not initialized; call initialize()")
        return self._conn

    async def initialize(self) -> None:
        """Open the DB, set pragmas, and run migrations."""
        self._conn = await aiosqlite.connect(self.db_path)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA journal_mode=WAL")
        await self._conn.execute("PRAGMA busy_timeout=5000")
        await self._conn.execute("PRAGMA foreign_keys=ON")
        await self._migrate()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    async def _migrate(self) -> None:
        db = self._conn
        assert db is not None
        cur = await db.execute("PRAGMA user_version")
        row = await cur.fetchone()
        version = row[0] if row else 0
        if version < 1:
            await db.executescript(
                """
                CREATE TABLE IF NOT EXISTS archived_messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_key TEXT UNIQUE NOT NULL,
                    msg_id TEXT,
                    new_msg_id TEXT,
                    group_wxid TEXT NOT NULL,
                    sender_wxid TEXT,
                    to_wxid TEXT,
                    msg_type INTEGER,
                    app_msg_type INTEGER,
                    content_text TEXT,
                    raw_content TEXT,
                    raw_payload TEXT,
                    normalized_payload TEXT,
                    create_time INTEGER,
                    message_time_utc TEXT,
                    ingested_at_utc TEXT NOT NULL,
                    parse_error TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_archived_messages_group_time
                    ON archived_messages(group_wxid, create_time);
                CREATE INDEX IF NOT EXISTS idx_archived_messages_sender_time
                    ON archived_messages(sender_wxid, create_time);
                CREATE INDEX IF NOT EXISTS idx_archived_messages_msg_type
                    ON archived_messages(msg_type);
                CREATE INDEX IF NOT EXISTS idx_archived_messages_new_msg_id
                    ON archived_messages(new_msg_id);
                """
            )
            await db.execute(f"PRAGMA user_version={_SCHEMA_VERSION}")
            await db.commit()

    # ------------------------------------------------------------------
    # Insert
    # ------------------------------------------------------------------

    async def insert_batch(self, entries: Iterable[dict]) -> dict[str, int]:
        """Insert a batch in ONE transaction.  Returns event_key -> id mapping.

        Duplicate event_keys are ignored (INSERT OR IGNORE) but still appear
        in the returned mapping with their existing id.
        """
        rows = [_normalize_entry(e) for e in entries]
        if not rows:
            return {}
        db = self._conn
        assert db is not None
        mapping: dict[str, int] = {}
        try:
            await db.execute("BEGIN")
            for r in rows:
                cur = await db.execute(
                    """
                    INSERT OR IGNORE INTO archived_messages
                        (event_key, msg_id, new_msg_id, group_wxid, sender_wxid,
                         to_wxid, msg_type, app_msg_type, content_text, raw_content,
                         raw_payload, normalized_payload, create_time,
                         message_time_utc, ingested_at_utc, parse_error)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        r["event_key"], r["msg_id"], r["new_msg_id"],
                        r["group_wxid"], r["sender_wxid"], r["to_wxid"],
                        r["msg_type"], r["app_msg_type"], r["content_text"],
                        r["raw_content"], r["raw_payload"], r["normalized_payload"],
                        r["create_time"], r["message_time_utc"],
                        r["ingested_at_utc"], r["parse_error"],
                    ),
                )
                if cur.lastrowid:
                    mapping[r["event_key"]] = cur.lastrowid
                else:
                    # Already existed; fetch existing id.
                    fetch = await db.execute(
                        "SELECT id FROM archived_messages WHERE event_key=?",
                        (r["event_key"],),
                    )
                    existing = await fetch.fetchone()
                    if existing:
                        mapping[r["event_key"]] = existing[0]
            await db.commit()
        except Exception:
            await db.rollback()
            raise
        return mapping

    # ------------------------------------------------------------------
    # Query helpers
    # ------------------------------------------------------------------

    async def get_by_event_key(self, event_key: str) -> Optional[dict]:
        db = self._conn
        assert db is not None
        cur = await db.execute(
            "SELECT * FROM archived_messages WHERE event_key=?", (event_key,)
        )
        row = await cur.fetchone()
        return dict(row) if row else None

    async def count(self) -> int:
        db = self._conn
        assert db is not None
        cur = await db.execute("SELECT COUNT(*) FROM archived_messages")
        row = await cur.fetchone()
        return int(row[0])

    async def list_by_group(
        self,
        group_wxid: str,
        start: Optional[int] = None,
        end: Optional[int] = None,
        limit: int = 100,
    ) -> list[dict]:
        db = self._conn
        assert db is not None
        sql = "SELECT * FROM archived_messages WHERE group_wxid=?"
        params: list[Any] = [group_wxid]
        if start is not None:
            sql += " AND create_time >= ?"
            params.append(start)
        if end is not None:
            sql += " AND create_time <= ?"
            params.append(end)
        sql += " ORDER BY create_time ASC, id ASC LIMIT ?"
        params.append(limit)
        cur = await db.execute(sql, params)
        rows = await cur.fetchall()
        return [dict(r) for r in rows]
