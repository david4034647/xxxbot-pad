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
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Optional

import aiosqlite

log = logging.getLogger(__name__)

_SCHEMA_VERSION = 2

# Matches "wxid_xxx:\n<content>" prefix used by XYBot normalization.
# wxid can contain letters, digits, underscores, hyphens, dots, and @.
_SENDER_PREFIX_RE = re.compile(r"^([A-Za-z0-9_\-@.]+):\n", re.DOTALL)



from pathlib import Path as _Path
_CONTACTS_DB = _Path(__file__).resolve().parents[2] / 'database' / 'contacts.db'
_nickname_cache = {}

def _lookup_nickname(wxid):
    """Resolve a wxid to its nickname via the contacts database (cached)."""
    if wxid in _nickname_cache:
        return _nickname_cache[wxid]
    nickname = None
    try:
        import sqlite3 as _sq
        with _sq.connect(_CONTACTS_DB) as _c:
            _row = _c.execute('SELECT nickname FROM contacts WHERE wxid = ?', (wxid,)).fetchone()
            if _row and _row[0]:
                nickname = _row[0]
    except Exception:
        pass
    _nickname_cache[wxid] = nickname
    return nickname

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
        "sender_nickname": _lookup_nickname(sender_wxid) if sender_wxid else None,
        "to_wxid": to_wxid or None,
        "msg_type": msg_type,
        "app_msg_type": app_msg_type,
        "content_text": content_text,
        "raw_content": raw_content,
        "body": body,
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
                    sender_nickname TEXT,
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
            await db.execute("PRAGMA user_version=1")
            await db.commit()
        if version < 2:
            await db.executescript(
                """
                CREATE TABLE IF NOT EXISTS archived_media (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    message_id INTEGER NOT NULL REFERENCES archived_messages(id),
                    kind TEXT NOT NULL CHECK(kind IN ('image', 'voice', 'file', 'video')),
                    filename TEXT NOT NULL,
                    mime_type TEXT,
                    extension TEXT,
                    size_bytes INTEGER,
                    sha256 TEXT,
                    storage_path TEXT,
                    remote_url TEXT,
                    status TEXT NOT NULL DEFAULT 'pending'
                        CHECK(status IN ('pending', 'downloading', 'done', 'failed')),
                    attempts INTEGER NOT NULL DEFAULT 0,
                    next_retry_at REAL,
                    last_error TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    downloaded_at TEXT,
                    UNIQUE(message_id, kind, filename)
                );
                CREATE INDEX IF NOT EXISTS idx_archived_media_due
                    ON archived_media(status, next_retry_at);
                CREATE INDEX IF NOT EXISTS idx_archived_media_message
                    ON archived_media(message_id);
                CREATE INDEX IF NOT EXISTS idx_archived_media_sha256
                    ON archived_media(sha256);
                """
            )
            await db.execute("PRAGMA user_version=2")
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
                        (event_key, msg_id, new_msg_id, group_wxid, sender_wxid, sender_nickname,
                         to_wxid, msg_type, app_msg_type, content_text, raw_content,
                         raw_payload, normalized_payload, create_time,
                         message_time_utc, ingested_at_utc, parse_error)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        r["event_key"], r["msg_id"], r["new_msg_id"],
                        r["group_wxid"], r["sender_wxid"], r["sender_nickname"], r["to_wxid"],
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
                kind = {3: "image", 34: "voice", 43: "video"}.get(r["msg_type"])
                if r["msg_type"] == 49 and r["app_msg_type"] == 6:
                    kind = "file"
                if kind:
                    filename = "attachment"
                    extension = None
                    if kind == "video":
                        filename = "video.mp4"
                        extension = ".mp4"
                    if kind == "file":
                        filename = "file"
                        try:
                            # Parse the already-stripped body, not raw_content
                            # which still carries the group "wxid:\n" prefix.
                            appmsg = ET.fromstring(r["body"]).find("appmsg")
                            title_el = appmsg.find("title") if appmsg is not None else None
                            filename = (title_el.text or "").strip() or "file" if title_el is not None else "file"
                            attach = appmsg.find("appattach") if appmsg is not None else None
                            ext_el = attach.find("fileext") if attach is not None else None
                            extension = (ext_el.text or "").strip() or None
                        except (ET.ParseError, AttributeError):
                            pass
                    now = _now_utc_iso()
                    await db.execute(
                        """INSERT OR IGNORE INTO archived_media
                        (message_id, kind, filename, extension, created_at, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?)""",
                        (mapping[r["event_key"]], kind, filename, extension, now, now),
                    )
            await db.commit()
        except Exception:
            await db.rollback()
            raise
        return mapping

    # ------------------------------------------------------------------
    # Media jobs
    # ------------------------------------------------------------------

    async def committed_media_jobs(self, message_ids: Iterable[int]) -> list[dict]:
        ids = list(message_ids)
        if not ids:
            return []
        placeholders = ",".join("?" for _ in ids)
        cur = await self._connect().execute(
            f"""SELECT m.*, a.event_key, a.raw_payload, a.normalized_payload
            FROM archived_media m JOIN archived_messages a ON a.id=m.message_id
            WHERE m.message_id IN ({placeholders}) AND m.status='pending'""", ids,
        )
        return [self._media_dict(row) for row in await cur.fetchall()]

    @staticmethod
    def _media_dict(row: aiosqlite.Row) -> dict:
        result = dict(row)
        for column, key in (("raw_payload", "raw"), ("normalized_payload", "normalized")):
            try:
                result[key] = json.loads(result[column])
            except (TypeError, ValueError):
                result[key] = {}
        return result

    async def due_media_jobs(self, limit: int = 100, now: Optional[float] = None) -> list[dict]:
        now = time.time() if now is None else now
        cur = await self._connect().execute(
            """SELECT m.*, a.event_key, a.raw_payload, a.normalized_payload
            FROM archived_media m JOIN archived_messages a ON a.id=m.message_id
            WHERE (m.status='pending' OR (m.status='failed' AND m.next_retry_at IS NOT NULL
                  AND m.next_retry_at<=?))
            ORDER BY m.id LIMIT ?""", (now, limit),
        )
        return [self._media_dict(row) for row in await cur.fetchall()]

    async def get_media(self, media_id: int) -> Optional[dict]:
        cur = await self._connect().execute("SELECT * FROM archived_media WHERE id=?", (media_id,))
        row = await cur.fetchone()
        return dict(row) if row else None

    async def mark_media_downloading(self, media_id: int) -> bool:
        cur = await self._connect().execute(
            """UPDATE archived_media SET status='downloading', updated_at=?
            WHERE id=? AND status IN ('pending', 'failed')""",
            (_now_utc_iso(), media_id),
        )
        await self._connect().commit()
        return cur.rowcount == 1

    async def complete_media(self, media_id: int, record: dict) -> None:
        now = _now_utc_iso()
        await self._connect().execute(
            """UPDATE archived_media SET status='done', filename=?, mime_type=?,
            extension=?, size_bytes=?, sha256=?, storage_path=?, last_error=NULL,
            next_retry_at=NULL, updated_at=?, downloaded_at=? WHERE id=?""",
            (record.get("filename", "attachment"), record.get("mime_type"),
             record.get("extension"), record.get("size_bytes"), record.get("sha256"),
             record.get("storage_path"), now, now, media_id),
        )
        await self._connect().commit()

    async def fail_media(self, media_id: int, error: str, retry_at: Optional[float]) -> None:
        await self._connect().execute(
            """UPDATE archived_media SET status='failed', attempts=attempts+1,
            next_retry_at=?, last_error=?, updated_at=? WHERE id=?""",
            (retry_at, str(error)[:2000], _now_utc_iso(), media_id),
        )
        await self._connect().commit()

    async def recover_media_jobs(self) -> int:
        cur = await self._connect().execute(
            """UPDATE archived_media SET status='pending', next_retry_at=NULL, updated_at=?
            WHERE status='downloading' OR (status='failed' AND next_retry_at IS NOT NULL
                 AND next_retry_at<=?)""",
            (_now_utc_iso(), time.time()),
        )
        await self._connect().commit()
        return cur.rowcount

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

    async def enforce_message_retention(self, max_per_group: int) -> dict:
        """每个群最多保留 max_per_group 条消息，超出的最旧消息连同其媒体记录一并删除。

        返回 {"messages": 删除的消息数, "media_rows": 删除的媒体记录数,
              "sha256": 被删媒体的内容哈希列表}，调用方据此清理不再被引用的文件。
        """
        result = {"messages": 0, "media_rows": 0, "sha256": []}
        if not max_per_group or max_per_group <= 0:
            return result
        conn = self._connect()
        cur = await conn.execute("SELECT DISTINCT group_wxid FROM archived_messages")
        groups = [dict(row)["group_wxid"] for row in await cur.fetchall()]
        ids = []
        for group in groups:
            cur = await conn.execute(
                "SELECT id FROM archived_messages WHERE group_wxid = ? "
                "ORDER BY id DESC LIMIT -1 OFFSET ?",
                (group, max_per_group),
            )
            ids.extend(dict(row)["id"] for row in await cur.fetchall())
        if not ids:
            return result
        for start in range(0, len(ids), 400):
            batch = ids[start:start + 400]
            marks = ",".join("?" for _ in batch)
            cur = await conn.execute(
                "SELECT DISTINCT sha256 FROM archived_media "
                f"WHERE message_id IN ({marks}) AND sha256 IS NOT NULL AND sha256 != ''",
                batch,
            )
            result["sha256"].extend(dict(row)["sha256"] for row in await cur.fetchall())
            cur = await conn.execute(
                f"DELETE FROM archived_media WHERE message_id IN ({marks})", batch
            )
            result["media_rows"] += max(cur.rowcount, 0)
            cur = await conn.execute(
                f"DELETE FROM archived_messages WHERE id IN ({marks})", batch
            )
            result["messages"] += max(cur.rowcount, 0)
        await conn.commit()
        return result

    async def media_sha256_references(self) -> set:
        """返回 archived_media 表中仍被引用的全部 sha256 集合。"""
        conn = self._connect()
        cur = await conn.execute(
            "SELECT DISTINCT sha256 FROM archived_media "
            "WHERE sha256 IS NOT NULL AND sha256 != ''"
        )
        return {dict(row)["sha256"] for row in await cur.fetchall()}

    async def update_message_content_text(self, message_id: int, content_text: str) -> None:
        """更新消息的内容摘要（如语音转文字结果）。"""
        conn = self._connect()
        await conn.execute(
            "UPDATE archived_messages SET content_text = ? WHERE id = ?",
            (content_text, message_id),
        )
        await conn.commit()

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
