"""Archived media schema, storage, worker, and GeWe lifecycle tests."""
from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import os
import sqlite3
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from utils.group_archive.repository import ArchiveRepository
from utils.group_archive.service import GroupArchiveService

ROOT = Path(__file__).resolve().parent.parent
GROUP = "archive-test@chatroom"


def entry(key, msg_type=3, content="<msg><img/></msg>"):
    return {
        "event_key": key,
        "group_wxid": GROUP,
        "raw": {"Data": {"NewMsgId": key}},
        "normalized": {
            "MsgId": key,
            "NewMsgId": key,
            "FromUserName": {"string": GROUP},
            "MsgType": msg_type,
            "Content": {"string": content},
            "CreateTime": 1733447040,
        },
    }


def file_entry(key="file"):
    return entry(
        key,
        49,
        "<msg><appmsg><type>6</type><title>report.pdf</title>"
        "<appattach><fileext>pdf</fileext></appattach></appmsg></msg>",
    )


class RepositoryCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.td = tempfile.TemporaryDirectory()
        self.repo = ArchiveRepository(Path(self.td.name) / "archive.db")
        await self.repo.initialize()

    async def asyncTearDown(self):
        await self.repo.close()
        self.td.cleanup()

    async def test_v2_schema_is_idempotent_and_media_types_are_selective(self):
        await self.repo.insert_batch([
            entry("image"), entry("voice", 34, "<msg><voicemsg/></msg>"),
            file_entry(), entry("link", 49, "<msg><appmsg><type>5</type></appmsg></msg>"),
            entry("text", 1, "hello"),
        ])
        await self.repo.close()
        self.repo = ArchiveRepository(self.repo.db_path)
        await self.repo.initialize()
        cur = await self.repo._connect().execute("PRAGMA user_version")
        self.assertEqual((await cur.fetchone())[0], 2)
        jobs = await self.repo.due_media_jobs()
        self.assertEqual([j["kind"] for j in jobs], ["image", "voice", "file"])
        self.assertEqual(jobs[-1]["filename"], "report.pdf")
        self.assertEqual(jobs[0]["normalized"]["MsgType"], 3)
        self.assertIn("raw", jobs[0])
        cur = await self.repo._connect().execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='archived_media'"
        )
        indexes = {r[0] for r in await cur.fetchall()}
        self.assertTrue({"idx_archived_media_due", "idx_archived_media_message", "idx_archived_media_sha256"} <= indexes)

    async def test_file_placeholder_uses_attachment_title_not_url(self):
        item = file_entry("file-title")
        item["normalized"]["Content"]["string"] = item["normalized"]["Content"]["string"].replace(
            "</appmsg>", "<url>https://example.invalid/private?token=secret</url></appmsg>"
        )
        await self.repo.insert_batch([item])
        job = (await self.repo.due_media_jobs())[0]
        self.assertEqual(job["filename"], "report.pdf")

    async def test_group_file_placeholder_strips_sender_prefix(self):
        """Group file XML arrives with a 'wxid:\\n' sender prefix.

        The placeholder filename must be parsed from the already-stripped
        body, not the raw_content that still carries the prefix.  Otherwise
        XML parsing fails and the filename falls back to the generic 'file'.
        """
        item = file_entry("group-file")
        original = item["normalized"]["Content"]["string"]
        item["normalized"]["Content"]["string"] = "wxid_sender:\n" + original
        await self.repo.insert_batch([item])
        job = (await self.repo.due_media_jobs())[0]
        self.assertEqual(job["filename"], "report.pdf")
        self.assertEqual(job["extension"], "pdf")
        # Sender prefix must also be extracted into sender_wxid.
        row = await self.repo.get_by_event_key("group-file")
        self.assertEqual(row["sender_wxid"], "wxid_sender")

    async def test_group_file_malformed_xml_still_archived(self):
        """Malformed XML with a sender prefix must not drop the row."""
        item = entry("group-bad", 49, "wxid_sender:\n<msg><appmsg><type>6</type><title>x.pdf</title>")
        await self.repo.insert_batch([item])
        row = await self.repo.get_by_event_key("group-bad")
        self.assertIsNotNone(row)
        self.assertEqual(row["sender_wxid"], "wxid_sender")
        self.assertIsNotNone(row["parse_error"])

    async def test_duplicate_message_does_not_duplicate_placeholder(self):
        await self.repo.insert_batch([entry("same")])
        await self.repo.insert_batch([entry("same")])
        self.assertEqual(len(await self.repo.due_media_jobs()), 1)

    async def test_failed_media_preserves_message_and_retry_is_bounded(self):
        await self.repo.insert_batch([entry("image")])
        job = (await self.repo.due_media_jobs())[0]
        self.assertTrue(await self.repo.mark_media_downloading(job["id"]))
        await self.repo.fail_media(job["id"], "x" * 5000, retry_at=time.time() + 60)
        media = await self.repo.get_media(job["id"])
        self.assertEqual(media["status"], "failed")
        self.assertEqual(media["attempts"], 1)
        self.assertLessEqual(len(media["last_error"]), 2000)
        self.assertEqual(await self.repo.due_media_jobs(), [])
        self.assertIsNotNone(await self.repo.get_by_event_key("image"))

    async def test_restart_recovers_downloading_and_due_failed(self):
        await self.repo.insert_batch([entry("image"), entry("voice", 34)])
        jobs = await self.repo.due_media_jobs()
        await self.repo.mark_media_downloading(jobs[0]["id"])
        await self.repo.fail_media(jobs[1]["id"], "temporary", retry_at=time.time() - 1)
        recovered = await self.repo.recover_media_jobs()
        self.assertEqual(recovered, 2)
        self.assertEqual(len(await self.repo.due_media_jobs()), 2)

    async def test_recovery_preserves_terminal_failure_and_future_backoff(self):
        await self.repo.insert_batch([entry("terminal"), entry("backoff", 34)])
        jobs = await self.repo.due_media_jobs()
        await self.repo.fail_media(jobs[0]["id"], "permanent", retry_at=None)
        await self.repo.fail_media(jobs[1]["id"], "later", retry_at=time.time() + 3600)
        await self.repo.recover_media_jobs()
        self.assertEqual((await self.repo.get_media(jobs[0]["id"]))["status"], "failed")
        self.assertEqual((await self.repo.get_media(jobs[1]["id"]))["status"], "failed")
        self.assertEqual(await self.repo.due_media_jobs(), [])


class MediaStorageTests(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        from utils.group_archive.media import MediaStorage
        self.storage = MediaStorage(Path(self.td.name) / "media", max_bytes=100)

    def tearDown(self):
        self.td.cleanup()

    def test_hash_deduplicates_bytes_and_path_is_contained(self):
        first = self.storage.save_bytes(b"same bytes", "a.png", "image/png")
        second = self.storage.save_bytes(b"same bytes", "b.png", "image/png")
        self.assertEqual(first["storage_path"], second["storage_path"])
        self.assertEqual(first["sha256"], hashlib.sha256(b"same bytes").hexdigest())
        self.assertEqual(len(list((Path(self.td.name) / "media").rglob("*.png"))), 1)
        resolved = self.storage.resolve(first["storage_path"])
        self.assertTrue(resolved.is_relative_to(self.storage.root.resolve()))

    def test_different_bytes_do_not_overwrite(self):
        a = self.storage.save_bytes(b"a", "same.jpg", "image/jpeg")
        b = self.storage.save_bytes(b"b", "same.jpg", "image/jpeg")
        self.assertNotEqual(a["storage_path"], b["storage_path"])
        self.assertEqual(self.storage.resolve(a["storage_path"]).read_bytes(), b"a")
        self.assertEqual(self.storage.resolve(b["storage_path"]).read_bytes(), b"b")

    def test_unsafe_long_names_size_and_empty_input(self):
        record = self.storage.save_bytes(b"data", "../../\x00" + "界" * 100 + ".png", "image/png")
        self.assertLessEqual(len(record["filename"].encode("utf-8")), 255)
        self.assertNotIn("..", record["filename"])
        self.assertNotIn("\x00", record["filename"])
        with self.assertRaises(ValueError):
            self.storage.save_bytes(b"", "a", "")
        with self.assertRaises(ValueError):
            self.storage.save_bytes(b"x" * 101, "a", "")

    def test_atomic_failure_cleans_temp_and_preserves_existing(self):
        record = self.storage.save_bytes(b"original", "a.png", "image/png")
        with patch("utils.group_archive.media.os.link", side_effect=OSError("disk failure")), \
             patch("utils.group_archive.media.os.replace", side_effect=OSError("disk failure")):
            with self.assertRaises(OSError):
                self.storage.save_bytes(b"different", "a.png", "image/png")
        self.assertEqual(self.storage.resolve(record["storage_path"]).read_bytes(), b"original")
        self.assertEqual(list(self.storage.root.rglob("*.tmp")), [])


class FakeBot:
    def __init__(self, failures=0):
        self.failures = failures
        self.calls = []
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.hang = False
        self.active = 0
        self.max_active = 0

    async def _download(self, kind, message):
        self.calls.append((kind, message["MsgId"]))
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            if self.hang:
                self.started.set()
                await self.release.wait()
            if self.failures:
                self.failures -= 1
                raise RuntimeError("temporary download failure")
            return (kind + "-bytes").encode()
        finally:
            self.active -= 1

    async def download_image_message(self, message):
        return await self._download("image", message)

    async def download_voice_message(self, message):
        return await self._download("voice", message)

    async def download_file_message(self, message):
        content = await self._download("file", message)
        return {"content": content, "filename": "report.pdf", "mime_type": "application/pdf"}


class MediaWorkerTests(RepositoryCase):
    async def make_service(self, bot=None, **kwargs):
        from utils.group_archive.media import ArchiveMediaService, MediaStorage
        self.bot = bot or FakeBot()
        self.storage = MediaStorage(Path(self.td.name) / "media", max_bytes=1000)
        self.media = ArchiveMediaService(
            self.repo, self.bot, self.storage, max_attempts=2,
            base_backoff_seconds=0, flush_interval_ms=10, **kwargs,
        )
        return self.media

    async def test_download_routing_and_completion(self):
        await self.repo.insert_batch([entry("i"), entry("v", 34), file_entry()])
        media = await self.make_service()
        result = await media.run_once()
        self.assertEqual(result["done"], 3)
        self.assertEqual([c[0] for c in self.bot.calls], ["image", "voice", "file"])
        self.assertEqual(await self.repo.due_media_jobs(), [])

    async def test_failure_retries_then_remains_failed(self):
        await self.repo.insert_batch([entry("i")])
        media = await self.make_service(FakeBot(failures=10))
        await media.run_once()
        await asyncio.sleep(0.002)
        await media.run_once()
        self.assertEqual(len(self.bot.calls), 2)
        self.assertEqual((await media.run_once())["claimed"], 0)
        self.assertEqual(await self.repo.count(), 1)
        cur = await self.repo._connect().execute("SELECT status, attempts FROM archived_media")
        self.assertEqual(tuple(await cur.fetchone()), ("failed", 2))

    async def test_concurrency_is_bounded_and_disk_io_is_offloaded(self):
        for i in range(8):
            await self.repo.insert_batch([entry(str(i))])
        media = await self.make_service(concurrency=2)
        original = self.storage.save_bytes
        threads = []
        def save(*args):
            threads.append(threading.get_ident())
            return original(*args)
        self.storage.save_bytes = save
        await media.run_once()
        self.assertLessEqual(self.bot.max_active, 2)
        self.assertTrue(threads)
        self.assertNotEqual(threads[0], threading.get_ident())

    async def test_hung_close_leaves_job_recoverable_not_done(self):
        await self.repo.insert_batch([entry("i")])
        bot = FakeBot()
        bot.hang = True
        media = await self.make_service(bot)
        task = asyncio.create_task(media.run())
        await asyncio.wait_for(bot.started.wait(), 1)
        await media.close(timeout=0.05)
        await asyncio.wait_for(task, 1)
        cur = await self.repo._connect().execute("SELECT status FROM archived_media")
        self.assertNotEqual((await cur.fetchone())[0], "done")
        self.assertEqual(len(await self.repo.due_media_jobs()), 1)

    async def test_run_once_cleans_active_on_cancellation(self):
        """_active must be cleaned even if gather is cancelled."""
        await self.repo.insert_batch([entry("i")])
        bot = FakeBot()
        bot.hang = True
        media = await self.make_service(bot)
        task = asyncio.create_task(media.run_once())
        await asyncio.wait_for(bot.started.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        # _active must be empty after cancellation.
        self.assertEqual(len(media._active), 0)

    async def test_run_once_cleans_active_on_error(self):
        """_active must be cleaned even if gather raises."""
        await self.repo.insert_batch([entry("i")])
        media = await self.make_service()
        # Force _process to raise unexpectedly by patching repository.
        original = self.repo.mark_media_downloading
        async def boom(job_id):
            raise RuntimeError("unexpected")
        self.repo.mark_media_downloading = boom
        try:
            with self.assertRaises(RuntimeError):
                await media.run_once()
            self.assertEqual(len(media._active), 0)
        finally:
            self.repo.mark_media_downloading = original


class QueueDouble:
    def __init__(self):
        self.entries = []
        self.acked = False
    def claim_batch(self, *args, **kwargs):
        result, self.entries = self.entries, []
        return [types.SimpleNamespace(id=1, **result[0])] if result else []
    def ack(self, *args, **kwargs):
        self.acked = True
    def next_due(self):
        return None


class IndependenceTests(unittest.IsolatedAsyncioTestCase):
    async def test_message_commit_ack_precedes_hung_download_and_next_batch(self):
        with tempfile.TemporaryDirectory() as td:
            from utils.group_archive.media import ArchiveMediaService, MediaStorage
            repo = ArchiveRepository(Path(td) / "a.db")
            await repo.initialize()
            queue = QueueDouble()
            queue.entries = [entry("first")]
            writer = GroupArchiveService(queue=queue, repository=repo)
            result = await writer.run_once()
            self.assertTrue(queue.acked)
            self.assertIn("media_jobs", result)
            bot = FakeBot()
            bot.hang = True
            media = ArchiveMediaService(repo, bot, MediaStorage(Path(td) / "m"), flush_interval_ms=10)
            task = asyncio.create_task(media.run())
            await asyncio.wait_for(bot.started.wait(), 1)
            queue.entries = [entry("second", 1, "text")]
            queue.acked = False
            await asyncio.wait_for(writer.run_once(), 1)
            self.assertTrue(queue.acked)
            self.assertEqual(await repo.count(), 2)
            await media.close(timeout=0.05)
            await task
            await repo.close()


class LifecycleTests(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def import_bot_core():
        # Stub optional PAD imports; production imports and PAD flow are unchanged.
        saved = {name: sys.modules.get(name) for name in (
            "WechatAPI", "database.XYBotDB", "database.keyvalDB", "database.messsagDB",
            "utils.decorators", "utils.plugin_manager", "utils.xybot", "utils.notification_service",
        )}
        modules = {
            "WechatAPI": types.SimpleNamespace(WechatAPIClient=object),
            "database.XYBotDB": types.SimpleNamespace(XYBotDB=object),
            "database.keyvalDB": types.SimpleNamespace(KeyvalDB=object),
            "database.messsagDB": types.SimpleNamespace(MessageDB=object),
            "utils.decorators": types.SimpleNamespace(scheduler=types.SimpleNamespace(start=lambda: None)),
            "utils.plugin_manager": types.SimpleNamespace(plugin_manager=types.SimpleNamespace(
                load_plugins_from_directory=AsyncMock(return_value=[]),
            )),
            "utils.xybot": types.SimpleNamespace(XYBot=lambda bot: types.SimpleNamespace(
                update_profile=lambda *args: None,
            )),
            "utils.notification_service": types.SimpleNamespace(
                init_notification_service=lambda config: types.SimpleNamespace(enabled=False),
                get_notification_service=lambda: None,
            ),
        }
        for name, module in modules.items():
            sys.modules[name] = module
        try:
            spec = importlib.util.spec_from_file_location("bot_core_media_test", ROOT / "bot_core.py")
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            return module
        finally:
            for name, module in saved.items():
                if module is None:
                    sys.modules.pop(name, None)
                else:
                    sys.modules[name] = module

    async def test_gewe_lifecycle_independent_of_plugins_and_disabled_has_no_side_effects(self):
        bot_core = self.import_bot_core()
        with tempfile.TemporaryDirectory() as td:
            bot = types.SimpleNamespace(
                nickname="n", wxid="w", alias="a", phone="p",
                consume=AsyncMock(return_value=None),
            )
            fake_runtime = types.SimpleNamespace(
                start=AsyncMock(), close=AsyncMock(), tasks=(object(), object())
            )
            config = {"Protocol": {"version": "gewe"}, "GroupArchive": {"enabled": True}}
            with patch.object(bot_core, "start_group_archive", AsyncMock(return_value=fake_runtime)) as start, \
                 patch.object(bot_core.plugin_manager, "load_plugins_from_directory", AsyncMock(return_value=[])), \
                 patch.object(bot_core, "XYBotDB"), patch.object(bot_core, "MessageDB") as mdb, \
                 patch.object(bot_core, "KeyvalDB") as kdb, patch.object(bot_core.scheduler, "start"), \
                 patch.object(bot_core, "set_bot_instance"), patch.object(bot_core, "update_bot_status"):
                mdb.return_value.initialize = AsyncMock()
                kdb.return_value.initialize = AsyncMock()
                await bot_core.run_connected_bot(bot, config)
            start.assert_awaited_once()
            fake_runtime.close.assert_awaited_once()
            disabled = Path(td) / "disabled"
            with patch.object(bot_core, "start_group_archive", AsyncMock()) as start_disabled, \
                 patch.object(bot_core.plugin_manager, "load_plugins_from_directory", AsyncMock(return_value=[])), \
                 patch.object(bot_core, "XYBotDB"), patch.object(bot_core, "MessageDB") as mdb, \
                 patch.object(bot_core, "KeyvalDB") as kdb, patch.object(bot_core.scheduler, "start"), \
                 patch.object(bot_core, "set_bot_instance"), patch.object(bot_core, "update_bot_status"):
                mdb.return_value.initialize = AsyncMock()
                kdb.return_value.initialize = AsyncMock()
                await bot_core.run_connected_bot(bot, {"Protocol": {"version": "gewe"}, "GroupArchive": {"enabled": False}})
            start_disabled.assert_not_called()
            self.assertFalse(disabled.exists())

    async def test_bootstrap_paths_and_pad_untouched(self):
        bot_core = self.import_bot_core()
        from deploy.gewe.archive_queue import ArchiveQueue
        with tempfile.TemporaryDirectory() as td:
            receiver_db = str(Path(td) / "receiver_inbox.sqlite3")
            queue = ArchiveQueue(db_path=receiver_db)
            queue.initialize()
            config = {"Protocol": {"version": "gewe"}, "GroupArchive": {
                "enabled": True, "db-path": "db/messages.db", "media-dir": "objects",
            }}
            runtime = await bot_core.start_group_archive(config, object(), Path(td), queue=queue)
            self.assertTrue((Path(td) / "db").is_dir())
            self.assertTrue((Path(td) / "objects").is_dir())
            self.assertEqual(len(runtime.tasks), 2)
            await runtime.close()
            self.assertIsNone(await bot_core.start_group_archive(
                {"Protocol": {"version": "849"}, "GroupArchive": {"enabled": True}}, object(), Path(td)
            ))

    async def test_start_group_archive_does_not_mutate_receiver_inbox(self):
        """Regression: start_group_archive must NOT redirect inbox.DB /
        inbox.archive_queue.db_path away from the receiver's inbox path.

        The standalone GeWe receiver writes /var/lib/gewe/inbox.sqlite3.
        Mutating inbox.DB to the archive repository path breaks
        GeWeClient.consume (it would read callbacks from the wrong DB).
        """
        bot_core = self.import_bot_core()
        from deploy.gewe import inbox as receiver_inbox
        from deploy.gewe.archive_queue import ArchiveQueue

        # Snapshot receiver state before startup.
        original_db = receiver_inbox.DB
        original_queue_db = receiver_inbox.archive_queue.db_path

        with tempfile.TemporaryDirectory() as td:
            receiver_db = str(Path(td) / "receiver_inbox.sqlite3")
            # Simulate the receiver having its own inbox DB path.
            receiver_inbox.DB = receiver_db
            receiver_inbox.archive_queue.db_path = receiver_db
            queue = ArchiveQueue(db_path=receiver_db)
            queue.initialize()
            try:
                config = {"Protocol": {"version": "gewe"}, "GroupArchive": {
                    "enabled": True,
                    "db-path": "data/group_archive/messages.db",
                    "media-dir": "data/group_archive/media",
                }}
                runtime = await bot_core.start_group_archive(config, object(), Path(td), queue=queue)
                try:
                    # Receiver inbox state must be untouched.
                    self.assertEqual(receiver_inbox.DB, receiver_db,
                                     "start_group_archive must not mutate inbox.DB")
                    self.assertEqual(receiver_inbox.archive_queue.db_path, receiver_db,
                                     "start_group_archive must not mutate archive_queue.db_path")
                    # Writer must consume from the receiver queue DB.
                    self.assertEqual(runtime.writer.queue.db_path, receiver_db,
                                     "writer must consume from receiver inbox queue")
                    # Repository must use the configured archive DB path.
                    expected_archive = str(Path(td) / "data/group_archive/messages.db")
                    self.assertEqual(str(runtime.repository.db_path), expected_archive,
                                     "repository must use configured archive DB path")
                finally:
                    await runtime.close()
            finally:
                receiver_inbox.DB = original_db
                receiver_inbox.archive_queue.db_path = original_queue_db

    async def test_start_group_archive_repeated_calls_do_not_leak(self):
        """Repeated startup must not leak duplicate tasks or DB connections."""
        bot_core = self.import_bot_core()
        from deploy.gewe.archive_queue import ArchiveQueue

        with tempfile.TemporaryDirectory() as td:
            receiver_db = str(Path(td) / "receiver_inbox.sqlite3")
            queue = ArchiveQueue(db_path=receiver_db)
            queue.initialize()
            config = {"Protocol": {"version": "gewe"}, "GroupArchive": {
                "enabled": True,
                "db-path": "data/group_archive/messages.db",
                "media-dir": "data/group_archive/media",
            }}
            runtime1 = await bot_core.start_group_archive(config, object(), Path(td), queue=queue)
            runtime2 = await bot_core.start_group_archive(config, object(), Path(td), queue=queue)
            # Each runtime has its own tasks; closing one must not affect the other.
            self.assertIsNot(runtime1, runtime2)
            self.assertEqual(len(runtime1.tasks), 2)
            self.assertEqual(len(runtime2.tasks), 2)
            await runtime1.close()
            await runtime2.close()
            # After close, tasks should be done/cancelled.
            for t in runtime1.tasks:
                self.assertTrue(t.done() or t.cancelled())
            for t in runtime2.tasks:
                self.assertTrue(t.done() or t.cancelled())

    async def test_start_group_archive_initializes_fresh_receiver_queue(self):
        """start_group_archive must initialize the archive_queue schema.

        Production race: the bot can start before the standalone GeWe
        receiver has called ``inbox.initialize()``.  Without schema init
        the writer's first ``claim_batch`` dies on ``no such table:
        archive_queue`` and the run loop terminates silently.
        """
        bot_core = self.import_bot_core()
        from deploy.gewe.archive_queue import ArchiveQueue

        with tempfile.TemporaryDirectory() as td:
            receiver_db = str(Path(td) / "fresh_receiver.sqlite3")
            # Fresh queue: NO initialize() call, simulating receiver not yet started.
            queue = ArchiveQueue(db_path=receiver_db)
            config = {"Protocol": {"version": "gewe"}, "GroupArchive": {
                "enabled": True,
                "db-path": "data/group_archive/messages.db",
                "media-dir": "data/group_archive/media",
            }}
            runtime = await bot_core.start_group_archive(config, object(), Path(td), queue=queue)
            try:
                # The archive_queue table must exist after startup.
                import sqlite3
                conn = sqlite3.connect(receiver_db)
                try:
                    row = conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table' AND name='archive_queue'"
                    ).fetchone()
                    self.assertIsNotNone(row, "archive_queue table must be created by start_group_archive")
                finally:
                    conn.close()
                # Writer must be able to claim without raising.
                result = await runtime.writer.run_once(include_media_jobs=False)
                self.assertIn("claimed", result)
            finally:
                await runtime.close()

    async def test_writer_run_survives_transient_operational_error(self):
        """Writer run loop must log and retry transient OperationalError.

        If the receiver DB is briefly unavailable (e.g. locked during
        receiver startup), the writer must not silently terminate.
        """
        import sqlite3 as _sqlite3
        from utils.group_archive.service import GroupArchiveService

        class FlakyQueue:
            def __init__(self):
                self.calls = 0
                self._closed = False

            def claim_batch(self, limit, owner=None, lease_seconds=300.0):
                self.calls += 1
                if self.calls <= 2:
                    raise _sqlite3.OperationalError("no such table: archive_queue")
                return []

            def next_due(self):
                return None

        repo = AsyncMock()
        repo.insert_batch = AsyncMock(return_value={})
        queue = FlakyQueue()
        writer = GroupArchiveService(queue=queue, repository=repo, flush_interval_ms=10)
        task = asyncio.create_task(writer.run())
        # Let it spin through the transient failures.  Poll until the queue
        # has been called at least 3 times (2 failures + 1 success) or timeout.
        for _ in range(100):
            await asyncio.sleep(0.02)
            if queue.calls >= 3:
                break
        # Must still be running (not silently terminated).
        self.assertFalse(task.done(), "writer.run must survive transient OperationalError")
        self.assertGreaterEqual(queue.calls, 3)
        await writer.close(timeout=1.0)
        await task

    async def test_runtime_close_survives_writer_and_media_exceptions(self):
        """writer/media close exceptions must not skip repository.close."""
        bot_core = self.import_bot_core()
        from deploy.gewe.archive_queue import ArchiveQueue

        with tempfile.TemporaryDirectory() as td:
            receiver_db = str(Path(td) / "receiver_inbox.sqlite3")
            queue = ArchiveQueue(db_path=receiver_db)
            queue.initialize()
            config = {"Protocol": {"version": "gewe"}, "GroupArchive": {
                "enabled": True,
                "db-path": "data/group_archive/messages.db",
                "media-dir": "data/group_archive/media",
            }}
            runtime = await bot_core.start_group_archive(config, object(), Path(td), queue=queue)
            # Force writer.close and media.close to raise.
            async def bad_writer_close(timeout=10.0):
                raise RuntimeError("writer close failed")
            async def bad_media_close(timeout=10.0):
                raise RuntimeError("media close failed")
            runtime.writer.close = bad_writer_close
            runtime.media.close = bad_media_close
            # repository.close must still be called.
            closed = []
            original_repo_close = runtime.repository.close
            async def tracking_repo_close():
                closed.append(True)
                await original_repo_close()
            runtime.repository.close = tracking_repo_close
            # close() should not raise.
            await runtime.close()
            self.assertTrue(closed, "repository.close must be called even if writer/media close fail")
            # Tasks must be cancelled.
            for t in runtime.tasks:
                self.assertTrue(t.done() or t.cancelled())

    async def test_runtime_close_is_idempotent(self):
        """Repeated close() calls must be safe."""
        bot_core = self.import_bot_core()
        from deploy.gewe.archive_queue import ArchiveQueue

        with tempfile.TemporaryDirectory() as td:
            receiver_db = str(Path(td) / "receiver_inbox.sqlite3")
            queue = ArchiveQueue(db_path=receiver_db)
            queue.initialize()
            config = {"Protocol": {"version": "gewe"}, "GroupArchive": {
                "enabled": True,
                "db-path": "data/group_archive/messages.db",
                "media-dir": "data/group_archive/media",
            }}
            runtime = await bot_core.start_group_archive(config, object(), Path(td), queue=queue)
            await runtime.close()
            # Second close must not raise.
            await runtime.close()


if __name__ == "__main__":
    unittest.main()
