"""Durable GeWe callback inbox shared by the receiver and the bot."""
import json
import sqlite3
from pathlib import Path

DB = "/var/lib/gewe/inbox.sqlite3"


def connect():
    return sqlite3.connect(DB, timeout=2)


def initialize():
    with connect() as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE IF NOT EXISTS inbox (id INTEGER PRIMARY KEY, event_key TEXT UNIQUE, payload TEXT)")
        db.execute("CREATE TABLE IF NOT EXISTS failures (id INTEGER PRIMARY KEY, attempts INTEGER NOT NULL)")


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


def enqueue(event):
    item = normalize(event)
    if item:
        key, msg = item
        with connect() as db:
            db.execute("INSERT OR IGNORE INTO inbox(event_key,payload) VALUES (?,?)",
                       (secret("app_id") + ":" + key, json.dumps(msg)))
