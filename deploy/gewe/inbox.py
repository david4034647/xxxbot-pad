"""Durable GeWe callback inbox shared by the receiver and the bot."""
import json
import logging
import sqlite3
import time
from pathlib import Path

try:
    # Package-style import (deploy.gewe.*).
    from .archive_config import ArchiveConfig
    from .archive_queue import ArchiveQueue
except ImportError:  # pragma: no cover - direct script execution
    # Standalone receiver direct-script import.
    import sys as _sys
    _here = Path(__file__).resolve().parent
    if str(_here) not in _sys.path:
        _sys.path.insert(0, str(_here))
    from archive_config import ArchiveConfig  # type: ignore
    from archive_queue import ArchiveQueue  # type: ignore

log = logging.getLogger(__name__)

DB = "/var/lib/gewe/inbox.sqlite3"

# Module-level singletons so tests can patch them and so the receiver does
# not re-read the config file on every single callback beyond mtime checks.
archive_config = ArchiveConfig()
archive_queue = ArchiveQueue(db_path=DB)


def connect():
    return sqlite3.connect(DB, timeout=2)


def initialize():
    with connect() as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE IF NOT EXISTS inbox (id INTEGER PRIMARY KEY, event_key TEXT UNIQUE, payload TEXT)")
        db.execute("CREATE TABLE IF NOT EXISTS failures (id INTEGER PRIMARY KEY, attempts INTEGER NOT NULL)")
    # Initialize the archive queue schema in the same DB.
    # If archive is enabled and schema init fails, surface the error so the
    # receiver does not start in a guaranteed-loss state.  If archive is
    # disabled or config is missing, preserve normal inbox startup.
    archive_queue.db_path = DB
    try:
        archive_enabled = bool(archive_config.enabled)
    except Exception as exc:  # pragma: no cover - defensive
        log.warning("archive config probe failed during initialize: %s", exc)
        archive_enabled = False
    try:
        archive_queue.initialize()
    except Exception as exc:
        if archive_enabled:
            # Archive is enabled but we cannot create its schema: this is a
            # guaranteed-loss state for whitelisted groups.  Fail clearly.
            raise
        log.warning("archive queue initialize failed (archive disabled): %s", exc)


def secret(name):
    return (Path("/run/gewe") / name).read_text().strip()


def normalize(event):
    """Translate GeWe callback v1 or v2 to XYBot's message shape."""
    if event.get("Appid", event.get("appid", event.get("appId"))) != secret("app_id"):
        return None
    data = event.get("Data", event.get("data", event))
    if not isinstance(data, dict):
        return None
    kind = data.get("MsgType", data.get("msgType"))
    kinds = {
        "TEXT": 1, "IMAGE": 3, "VOICE": 34, "VIDEO": 43, "EMOJI": 47,
        "APP": 49, "LINK": 49, "FILE": 49, "APPMSG": 49,
    }
    kind = kinds.get(kind, kind)
    key = data.get("NewMsgId") or data.get("newMsgId") or data.get("MsgId") or data.get("msgId")
    if not key or not str(kind).isdigit():
        return None
    msg = {k: data[k] for k in ("PushContent", "ImgBuf", "Status") if k in data}
    for dest, old, new in (("FromUserName", "FromUserName", "fromUser"), ("ToWxid", "ToUserName", "toUser"),
                           ("Content", "Content", "content")):
        val = data.get(old, data.get(new, ""))
        msg[dest] = val if isinstance(val, dict) else {"string": val}
    from_group = data.get("fromGroup")
    is_self = data.get("isSelf", False)
    if from_group:
        # Group callback: FromUserName must always be the actual group.
        msg["FromUserName"] = {"string": from_group}
        if not is_self:
            from_user = data.get("fromUser", data.get("FromUserName", ""))
            if isinstance(from_user, dict):
                from_user = from_user.get("string", "")
            content_str = msg["Content"].get("string", "")
            # Only prepend the sender prefix if it is not already present.
            prefix = f"{from_user}:\n"
            if not content_str.startswith(prefix):
                msg["Content"] = {"string": f"{prefix}{content_str}"}
    msg["MsgId"] = data.get("MsgId") or data.get("msgId") or key
    msg["NewMsgId"] = key
    msg["MsgType"] = int(kind)
    msg["CreateTime"] = data.get("CreateTime", data.get("createTime", 0))
    msg["MsgSource"] = data.get("MsgSource", data.get("msgSource", ""))
    return str(key), msg


def _extract_group_wxid(event, msg):
    """Return the group wxid if this event is a group message, else None."""
    data = event.get("Data", event.get("data", event))
    if not isinstance(data, dict):
        return None
    from_group = data.get("fromGroup")
    if isinstance(from_group, str) and from_group:
        return from_group
    # v1 group: FromUserName ends with @chatroom.
    from_user = msg.get("FromUserName", {})
    if isinstance(from_user, dict):
        s = from_user.get("string", "")
        if isinstance(s, str) and s.endswith("@chatroom"):
            return s
    return None


def enqueue(event):
    item = normalize(event)
    if not item:
        return
    key, msg = item
    full_key = secret("app_id") + ":" + key
    payload = json.dumps(msg, ensure_ascii=False)

    # Decide archive eligibility at receive time using the current config.
    group_wxid = _extract_group_wxid(event, msg)
    should_archive = False
    if group_wxid:
        try:
            should_archive = archive_config.should_archive(group_wxid)
        except Exception as exc:  # pragma: no cover - defensive
            log.warning("archive config check failed: %s", exc)
            should_archive = False

    raw_json = None
    if should_archive:
        # Serialization failure must surface so the receiver can retry.
        # Silently downgrading to inbox-only would lose whitelisted archive
        # data.  The exception propagates before the transaction commits.
        try:
            raw_json = json.dumps(event, ensure_ascii=False)
        except (TypeError, ValueError) as exc:
            log.error(
                "archive raw serialize failed for whitelisted group %s: %s",
                group_wxid, exc,
            )
            raise

    now = time.time()
    # Single transaction: normal inbox insert + optional archive insert.
    # If archive is enabled and the archive INSERT fails, the exception
    # propagates out of the ``with connect()`` block, which rolls back BOTH
    # inserts.  This guarantees the receiver can retry safely: a whitelisted
    # group event is never silently half-committed.
    with connect() as db:
        db.execute(
            "INSERT OR IGNORE INTO inbox(event_key,payload) VALUES (?,?)",
            (full_key, payload),
        )
        if should_archive:
            archive_queue.enqueue_in_transaction(
                db, full_key, group_wxid, event, msg, now=now,
                raw_json=raw_json, norm_json=payload,
            )
