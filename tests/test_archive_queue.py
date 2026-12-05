"""Tests for durable group archive queue (Task 7).

Covers ArchiveConfig loading/reload, ArchiveQueue durable semantics, and
receiver-side integration in ``deploy.gewe.inbox.enqueue``.
"""

from __future__ import annotations

import importlib.util
import json
import os
import sqlite3
import sys
import tempfile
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


# Load modules under test.
_ARCHIVE_CONFIG = _load_module("deploy.gewe.archive_config", "archive_config.py")
_ARCHIVE_QUEUE = _load_module("deploy.gewe.archive_queue", "archive_queue.py")
_INBOX = _load_module("deploy.gewe.inbox", "inbox.py")

# Patch secrets so tests do not touch /run/gewe.
_INBOX.secret = lambda name: {
    "app_id": "wx_test_appid",
    "token": "test-token",
    "base_url": "https://api.example.com/gewe/v2/api",
}.get(name, "")

from tests.fixtures import gewe_callbacks as fx


# ---------------------------------------------------------------------------
# ArchiveConfig tests
# ---------------------------------------------------------------------------


class ArchiveConfigDefaultsTests(unittest.TestCase):
    def test_missing_config_disables_archive(self):
        with tempfile.TemporaryDirectory() as td:
            cfg = _ARCHIVE_CONFIG.ArchiveConfig(path=Path(td) / "nope.toml")
            self.assertFalse(cfg.enabled)
            self.assertEqual(cfg.group_whitelist, [])
            self.assertFalse(cfg.should_archive("12345@chatroom"))

    def test_empty_section_disables_archive(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "cfg.toml"
            p.write_text("[GroupArchive]\n", encoding="utf-8")
            cfg = _ARCHIVE_CONFIG.ArchiveConfig(path=p)
            self.assertFalse(cfg.enabled)
            self.assertEqual(cfg.group_whitelist, [])

    def test_malformed_toml_disables_archive(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "cfg.toml"
            p.write_text("[GroupArchive\nenabled = ", encoding="utf-8")
            cfg = _ARCHIVE_CONFIG.ArchiveConfig(path=p)
            self.assertFalse(cfg.enabled)
            self.assertEqual(cfg.group_whitelist, [])
            self.assertFalse(cfg.should_archive("12345@chatroom"))

    def test_malformed_config_recovers_after_fix(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "cfg.toml"
            p.write_text("[GroupArchive\nbroken", encoding="utf-8")
            cfg = _ARCHIVE_CONFIG.ArchiveConfig(path=p)
            self.assertFalse(cfg.enabled)
            # Fix the file.  mtime must change; force by writing different content.
            time.sleep(0.01)
            p.write_text(
                '[GroupArchive]\nenabled = true\ngroup-whitelist = ["g@chatroom"]\n',
                encoding="utf-8",
            )
            self.assertTrue(cfg.should_archive("g@chatroom"))


class ArchiveConfigWhitelistTests(unittest.TestCase):
    def _write(self, path, body):
        path.write_text(body, encoding="utf-8")

    def test_exact_whitelist_match(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "cfg.toml"
            self._write(
                p,
                '[GroupArchive]\nenabled = true\ngroup-whitelist = ["12345@chatroom"]\n',
            )
            cfg = _ARCHIVE_CONFIG.ArchiveConfig(path=p)
            self.assertTrue(cfg.enabled)
            self.assertTrue(cfg.should_archive("12345@chatroom"))
            self.assertFalse(cfg.should_archive("99999@chatroom"))
            self.assertFalse(cfg.should_archive("12345"))  # partial
            self.assertFalse(cfg.should_archive(""))

    def test_whitelist_strips_blanks_and_non_strings(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "cfg.toml"
            self._write(
                p,
                "[GroupArchive]\nenabled = true\n"
                'group-whitelist = ["", "  ", "a@chatroom", 42, "b@chatroom"]\n',
            )
            cfg = _ARCHIVE_CONFIG.ArchiveConfig(path=p)
            self.assertEqual(cfg.group_whitelist, ["a@chatroom", "b@chatroom"])
            self.assertFalse(cfg.should_archive(""))
            self.assertFalse(cfg.should_archive("  "))
            self.assertTrue(cfg.should_archive("a@chatroom"))

    def test_disabled_even_with_whitelist(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "cfg.toml"
            self._write(
                p,
                '[GroupArchive]\nenabled = false\ngroup-whitelist = ["g@chatroom"]\n',
            )
            cfg = _ARCHIVE_CONFIG.ArchiveConfig(path=p)
            self.assertFalse(cfg.should_archive("g@chatroom"))

    def test_reload_on_mtime_change(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "cfg.toml"
            self._write(
                p,
                '[GroupArchive]\nenabled = true\ngroup-whitelist = ["a@chatroom"]\n',
            )
            cfg = _ARCHIVE_CONFIG.ArchiveConfig(path=p)
            self.assertTrue(cfg.should_archive("a@chatroom"))
            self.assertFalse(cfg.should_archive("b@chatroom"))
            time.sleep(0.01)
            self._write(
                p,
                '[GroupArchive]\nenabled = true\ngroup-whitelist = ["b@chatroom"]\n',
            )
            # Force mtime bump on filesystems with coarse resolution.
            os.utime(p, (time.time() + 2, time.time() + 2))
            self.assertFalse(cfg.should_archive("a@chatroom"))
            self.assertTrue(cfg.should_archive("b@chatroom"))

    def test_default_path_derived_from_file(self):
        # ArchiveConfig() with no args should resolve to repo root main_config.toml.
        cfg = _ARCHIVE_CONFIG.ArchiveConfig()
        expected = _REPO_ROOT / "main_config.toml"
        self.assertEqual(Path(cfg.path), expected)


# ---------------------------------------------------------------------------
# ArchiveQueue tests
# ---------------------------------------------------------------------------


def _make_queue(db_path):
    q = _ARCHIVE_QUEUE.ArchiveQueue(db_path=db_path)
    q.initialize()
    return q


class ArchiveQueueSchemaTests(unittest.TestCase):
    def test_initialize_creates_table_and_preserves_inbox(self):
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "inbox.sqlite3")
            # Pre-create inbox/failures to simulate existing deployment.
            conn = sqlite3.connect(db)
            conn.execute(
                "CREATE TABLE IF NOT EXISTS inbox (id INTEGER PRIMARY KEY, event_key TEXT UNIQUE, payload TEXT)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS failures (id INTEGER PRIMARY KEY, attempts INTEGER NOT NULL)"
            )
            conn.execute("INSERT INTO inbox(event_key,payload) VALUES ('k1','p1')")
            conn.commit()
            conn.close()

            _make_queue(db)

            conn = sqlite3.connect(db)
            rows = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
            names = {r[0] for r in rows}
            self.assertIn("inbox", names)
            self.assertIn("failures", names)
            self.assertIn("archive_queue", names)
            # Inbox row preserved.
            cnt = conn.execute("SELECT COUNT(*) FROM inbox").fetchone()[0]
            self.assertEqual(cnt, 1)
            # WAL mode.
            mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
            self.assertEqual(mode.lower(), "wal")
            conn.close()


class ArchiveQueueEnqueueTests(unittest.TestCase):
    def test_enqueue_inserts_row(self):
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "q.sqlite3")
            q = _make_queue(db)
            raw = {"Appid": "wx_test_appid", "Data": {"NewMsgId": 8449132831264840264}}
            norm = {"MsgId": 1, "Content": {"string": "你好"}, "NewMsgId": "8449132831264840264"}
            inserted = q.enqueue("app:1", "g@chatroom", raw, norm)
            self.assertTrue(inserted)
            self.assertEqual(q.pending(), 1)

    def test_enqueue_duplicate_is_idempotent(self):
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "q.sqlite3")
            q = _make_queue(db)
            raw = {"x": 1}
            norm = {"y": 2}
            self.assertTrue(q.enqueue("k", "g@chatroom", raw, norm))
            self.assertFalse(q.enqueue("k", "g@chatroom", raw, norm))
            self.assertEqual(q.pending(), 1)

    def test_unicode_and_64bit_preserved(self):
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "q.sqlite3")
            q = _make_queue(db)
            big = 8449132831264840264
            raw = {"Data": {"NewMsgId": big, "Content": {"string": "你好 🎉"}}}
            norm = {"NewMsgId": str(big), "Content": {"string": "你好 🎉"}}
            q.enqueue("app:big", "g@chatroom", raw, norm)
            rows = q.claim_batch(1)
            self.assertEqual(len(rows), 1)
            r = rows[0]
            self.assertEqual(r.raw["Data"]["NewMsgId"], big)
            self.assertEqual(r.raw["Data"]["Content"]["string"], "你好 🎉")
            self.assertEqual(r.normalized["NewMsgId"], str(big))


class ArchiveQueueClaimTests(unittest.TestCase):
    def test_claim_batch_respects_limit_and_order(self):
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "q.sqlite3")
            q = _make_queue(db)
            for i in range(5):
                q.enqueue(f"k{i}", "g@chatroom", {"i": i}, {"i": i})
            rows = q.claim_batch(3)
            self.assertEqual([r.event_key for r in rows], ["k0", "k1", "k2"])
            self.assertEqual([r.id for r in rows], sorted(r.id for r in rows))

    def test_claim_batch_does_not_delete(self):
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "q.sqlite3")
            q = _make_queue(db)
            q.enqueue("k", "g@chatroom", {}, {})
            q.claim_batch(1)
            # Still pending until ack.
            self.assertEqual(q.pending(), 1)
            # Re-claim returns same row (crash recovery).
            rows = q.claim_batch(1)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0].event_key, "k")

    def test_recovery_with_new_queue_instance(self):
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "q.sqlite3")
            q = _make_queue(db)
            q.enqueue("k1", "g@chatroom", {}, {})
            q.enqueue("k2", "g@chatroom", {}, {})
            # Simulate crash: new instance, no acks.
            q2 = _ARCHIVE_QUEUE.ArchiveQueue(db_path=db)
            q2.initialize()
            rows = q2.claim_batch(10)
            self.assertEqual([r.event_key for r in rows], ["k1", "k2"])

    def test_multi_group_burst(self):
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "q.sqlite3")
            q = _make_queue(db)
            for i in range(25):
                q.enqueue(f"k{i}", f"g{i % 3}@chatroom", {"i": i}, {"i": i})
            seen = []
            while True:
                rows = q.claim_batch(7)
                if not rows:
                    break
                seen.extend(r.event_key for r in rows)
                q.ack([r.id for r in rows])
            self.assertEqual(seen, [f"k{i}" for i in range(25)])


class ArchiveQueueAckRetryTests(unittest.TestCase):
    def test_ack_deletes_only_listed(self):
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "q.sqlite3")
            q = _make_queue(db)
            for i in range(3):
                q.enqueue(f"k{i}", "g@chatroom", {}, {})
            rows = q.claim_batch(3)
            q.ack([rows[0].id, rows[2].id])
            self.assertEqual(q.pending(), 1)
            remaining = q.claim_batch(10)
            self.assertEqual([r.event_key for r in remaining], ["k1"])

    def test_ack_empty_is_noop(self):
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "q.sqlite3")
            q = _make_queue(db)
            q.enqueue("k", "g@chatroom", {}, {})
            q.ack([])
            self.assertEqual(q.pending(), 1)

    def test_retry_increments_attempts_and_delays(self):
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "q.sqlite3")
            q = _make_queue(db)
            now = 1000.0
            q.enqueue("k", "g@chatroom", {}, {}, now=now)
            rows = q.claim_batch(1, now=now)
            q.retry([rows[0].id], "boom", delay_seconds=60, now=now)
            # Not yet due.
            self.assertEqual(q.claim_batch(1, now=now + 1), [])
            # Due after delay.
            later = q.claim_batch(1, now=now + 61)
            self.assertEqual(len(later), 1)
            self.assertEqual(later[0].attempts, 1)

    def test_retry_caps_error_message(self):
        with tempfile.TemporaryDirectory() as td:
            db = str(Path(td) / "q.sqlite3")
            q = _make_queue(db)
            q.enqueue("k", "g@chatroom", {}, {})
            rows = q.claim_batch(1)
            long_err = "x" * 5000
            q.retry([rows[0].id], long_err, delay_seconds=0)
            conn = sqlite3.connect(db)
            stored = conn.execute(
                "SELECT last_error FROM archive_queue WHERE id=?", (rows[0].id,)
            ).fetchone()[0]
            conn.close()
            self.assertLessEqual(len(stored), 500)


# ---------------------------------------------------------------------------
# Receiver integration tests
# ---------------------------------------------------------------------------


class InboxArchiveIntegrationTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self._td.name) / "inbox.sqlite3")
        self.cfg_path = Path(self._td.name) / "main_config.toml"

        # Patch inbox DB and config path.
        self._orig_db = _INBOX.DB
        _INBOX.DB = self.db_path
        # Replace the archive config instance with one pointed at our temp file.
        _INBOX.archive_config = _ARCHIVE_CONFIG.ArchiveConfig(path=self.cfg_path)
        _INBOX.archive_queue = _ARCHIVE_QUEUE.ArchiveQueue(db_path=self.db_path)
        _INBOX.initialize()

    def tearDown(self):
        _INBOX.DB = self._orig_db
        self._td.cleanup()

    def _write_cfg(self, body):
        self.cfg_path.write_text(body, encoding="utf-8")
        # Force mtime bump.
        os.utime(self.cfg_path, (time.time() + 2, time.time() + 2))

    def _inbox_rows(self):
        conn = sqlite3.connect(self.db_path)
        rows = conn.execute("SELECT event_key, payload FROM inbox").fetchall()
        conn.close()
        return rows

    def _archive_rows(self):
        conn = sqlite3.connect(self.db_path)
        rows = conn.execute(
            "SELECT event_key, group_wxid, raw_payload, normalized_payload FROM archive_queue"
        ).fetchall()
        conn.close()
        return rows

    def test_whitelisted_group_enqueues_both(self):
        self._write_cfg(
            f'[GroupArchive]\nenabled = true\ngroup-whitelist = ["{fx.GROUP_WXID}"]\n'
        )
        _INBOX.enqueue(fx.clone(fx.V1_GROUP_TEXT))
        inbox = self._inbox_rows()
        archive = self._archive_rows()
        self.assertEqual(len(inbox), 1)
        self.assertEqual(len(archive), 1)
        self.assertEqual(archive[0][1], fx.GROUP_WXID)
        # Raw payload preserves the original event dict.
        raw = json.loads(archive[0][2])
        self.assertEqual(raw["Appid"], fx.APP_ID)
        self.assertEqual(raw["Data"]["NewMsgId"], 8449132831264840264)
        # Normalized payload matches inbox payload.
        self.assertEqual(json.loads(archive[0][3]), json.loads(inbox[0][1]))

    def test_private_message_not_archived(self):
        self._write_cfg(
            f'[GroupArchive]\nenabled = true\ngroup-whitelist = ["{fx.GROUP_WXID}"]\n'
        )
        _INBOX.enqueue(fx.clone(fx.V1_PRIVATE_TEXT))
        self.assertEqual(len(self._inbox_rows()), 1)
        self.assertEqual(len(self._archive_rows()), 0)

    def test_nonwhitelisted_group_not_archived(self):
        self._write_cfg(
            '[GroupArchive]\nenabled = true\ngroup-whitelist = ["other@chatroom"]\n'
        )
        _INBOX.enqueue(fx.clone(fx.V1_GROUP_TEXT))
        self.assertEqual(len(self._inbox_rows()), 1)
        self.assertEqual(len(self._archive_rows()), 0)

    def test_disabled_archive_skips_archive_but_keeps_inbox(self):
        self._write_cfg(
            f'[GroupArchive]\nenabled = false\ngroup-whitelist = ["{fx.GROUP_WXID}"]\n'
        )
        _INBOX.enqueue(fx.clone(fx.V1_GROUP_TEXT))
        self.assertEqual(len(self._inbox_rows()), 1)
        self.assertEqual(len(self._archive_rows()), 0)

    def test_missing_config_still_enqueues_inbox(self):
        # No config file written at all.
        _INBOX.enqueue(fx.clone(fx.V1_GROUP_TEXT))
        self.assertEqual(len(self._inbox_rows()), 1)
        self.assertEqual(len(self._archive_rows()), 0)

    def test_bot_self_group_event_archived(self):
        self._write_cfg(
            f'[GroupArchive]\nenabled = true\ngroup-whitelist = ["{fx.GROUP_WXID}"]\n'
        )
        _INBOX.enqueue(fx.clone(fx.V2_BOT_SELF_GROUP_TEXT))
        rows = self._archive_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][1], fx.GROUP_WXID)

    def test_duplicate_callback_idempotent_for_archive(self):
        self._write_cfg(
            f'[GroupArchive]\nenabled = true\ngroup-whitelist = ["{fx.GROUP_WXID}"]\n'
        )
        _INBOX.enqueue(fx.clone(fx.V1_GROUP_TEXT))
        _INBOX.enqueue(fx.clone(fx.V1_GROUP_TEXT))
        self.assertEqual(len(self._inbox_rows()), 1)
        self.assertEqual(len(self._archive_rows()), 1)

    def test_whitelist_change_affects_new_events(self):
        self._write_cfg(
            f'[GroupArchive]\nenabled = true\ngroup-whitelist = ["{fx.GROUP_WXID}"]\n'
        )
        _INBOX.enqueue(fx.clone(fx.V1_GROUP_TEXT))
        self.assertEqual(len(self._archive_rows()), 1)
        # Disable and send a different message.
        self._write_cfg('[GroupArchive]\nenabled = false\ngroup-whitelist = []\n')
        _INBOX.enqueue(fx.clone(fx.V2_GROUP_TEXT))
        self.assertEqual(len(self._archive_rows()), 1)  # unchanged
        self.assertEqual(len(self._inbox_rows()), 2)


if __name__ == "__main__":
    unittest.main()
