"""Content-addressed archived media storage and independent download worker."""
from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import re
import tempfile
import time
from pathlib import Path, PurePath
from typing import Optional

log = logging.getLogger(__name__)


def _safe_filename(filename: str, extension: Optional[str] = None) -> str:
    name = PurePath(str(filename or "attachment").replace("\\", "/")).name
    name = re.sub(r"[\x00-\x1f\x7f]", "", name).replace("..", "_").strip()
    if not name or name in {".", ".."}:
        name = "attachment"
    if extension and "." not in name:
        name += "." + re.sub(r"[^A-Za-z0-9]", "", extension)[:16]
    encoded = name.encode("utf-8")
    if len(encoded) <= 255:
        return name
    suffix = Path(name).suffix
    stem = name[:-len(suffix)] if suffix else name
    budget = max(1, 255 - len(suffix.encode("utf-8")))
    while len(stem.encode("utf-8")) > budget:
        stem = stem[:-1]
    return (stem or "a") + suffix


class MediaStorage:
    def __init__(self, root: "str | Path", max_bytes: int = 104857600) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.max_bytes = int(max_bytes)

    def resolve(self, relative_path: str) -> Path:
        path = (self.root / relative_path).resolve()
        if not path.is_relative_to(self.root.resolve()):
            raise ValueError("media path escapes storage root")
        return path

    def save_bytes(self, data: bytes, filename: str, mime_type: str = "") -> dict:
        if not isinstance(data, bytes) or not data:
            raise ValueError("media content must be nonempty bytes")
        if len(data) > self.max_bytes:
            raise ValueError("media content exceeds configured maximum")
        digest = hashlib.sha256(data).hexdigest()
        safe_name = _safe_filename(filename)
        extension = Path(safe_name).suffix[:32]
        relative = str(Path(digest[:2], digest[2:4], digest + extension))
        destination = self.resolve(relative)
        destination.parent.mkdir(parents=True, exist_ok=True)
        temporary = None
        try:
            fd, temporary = tempfile.mkstemp(prefix=".archive-", suffix=".tmp", dir=destination.parent)
            with os.fdopen(fd, "wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            if not destination.exists():
                try:
                    os.link(temporary, destination)
                except FileExistsError:
                    pass
                except OSError:
                    # Fallback for filesystems without hard-link support.
                    os.replace(temporary, destination)
                    temporary = None
            if destination.exists() and destination.stat().st_size != len(data):
                raise OSError("existing media object has unexpected size")
        finally:
            if temporary and os.path.exists(temporary):
                os.unlink(temporary)
        return {
            "filename": safe_name, "mime_type": mime_type or None,
            "extension": extension.lstrip(".") or None, "size_bytes": len(data),
            "sha256": digest, "storage_path": relative,
        }


    def delete_by_sha256(self, sha256: str) -> bool:
        """删除指定内容哈希对应的媒体文件（不限扩展名），返回是否有文件被删除。"""
        if not sha256 or len(sha256) < 8:
            return False
        removed = False
        folder = self.root / sha256[:2] / sha256[2:4]
        if folder.is_dir():
            for path in folder.glob(sha256 + "*"):
                try:
                    path.unlink()
                    removed = True
                except OSError:
                    pass
        return removed

    def sweep_orphans(self, valid_sha256: set, min_age_seconds: float = 600) -> int:
        """清理存储目录下没有任何数据库记录引用的孤儿文件。

        min_age_seconds 秒内新建的文件跳过，避免与正在下载的任务竞争。
        返回删除的文件数。
        """
        removed = 0
        now = time.time()
        for path in self.root.glob("*/*/*"):
            if not path.is_file():
                continue
            if path.name.split(".")[0] in valid_sha256:
                continue
            try:
                if now - path.stat().st_mtime < min_age_seconds:
                    continue
                path.unlink()
                removed += 1
            except OSError:
                continue
        for pattern in ("*/*", "*"):
            for folder in self.root.glob(pattern):
                if folder.is_dir():
                    try:
                        folder.rmdir()
                    except OSError:
                        pass
        return removed


class ArchiveMediaService:
    def __init__(self, repository, gewe_bot, storage: MediaStorage, *, concurrency: int = 4,
                 max_attempts: int = 5, base_backoff_seconds: float = 1.0,
                 max_backoff_seconds: float = 300.0, flush_interval_ms: int = 1000,
                 batch_size: int = 100, voice_transcriber=None) -> None:
        self.repository = repository
        self.bot = gewe_bot
        self.storage = storage
        self.concurrency = max(1, int(concurrency))
        self.max_attempts = max(1, int(max_attempts))
        self.base_backoff_seconds = base_backoff_seconds
        self.max_backoff_seconds = max_backoff_seconds
        self.flush_interval_ms = flush_interval_ms
        self.batch_size = batch_size
        self.voice_transcriber = voice_transcriber
        self._semaphore = asyncio.Semaphore(self.concurrency)
        self._closed = asyncio.Event()
        self._active = set()
        self._run_lock = asyncio.Lock()
        self._running = False

    async def run_once(self) -> dict:
        jobs = await self.repository.due_media_jobs(self.batch_size)
        tasks = [asyncio.create_task(self._process(job)) for job in jobs]
        self._active.update(tasks)
        try:
            results = await asyncio.gather(*tasks) if tasks else []
        finally:
            self._active.difference_update(tasks)
        return {"claimed": len(jobs), "done": sum(results), "failed": len(jobs) - sum(results)}

    async def _process(self, job: dict) -> bool:
        async with self._semaphore:
            if self._closed.is_set() or not await self.repository.mark_media_downloading(job["id"]):
                return False
            try:
                method = getattr(self.bot, f"download_{job['kind']}_message")
                downloaded = await method(job["normalized"])
                if isinstance(downloaded, dict):
                    data = downloaded["content"]
                    filename = downloaded.get("filename") or job["filename"]
                    mime = downloaded.get("mime_type") or job.get("mime_type") or ""
                else:
                    data, filename, mime = downloaded, job["filename"], job.get("mime_type") or ""
                record = await asyncio.to_thread(self.storage.save_bytes, data, filename, mime)
                await self.repository.complete_media(job["id"], record)
                if job["kind"] == "voice" and self.voice_transcriber is not None:
                    try:
                        text2 = await self.voice_transcriber.transcribe_silk(data)
                        if text2:
                            await self.repository.update_message_content_text(
                                job["message_id"], "[语音] " + text2
                            )
                            log.info("voice transcribed, message %s: %s", job["message_id"], text2[:50])
                    except Exception as exc:
                        log.warning("voice transcribe failed, media %s: %s", job["id"], exc)
                return True
            except asyncio.CancelledError:
                await asyncio.shield(self.repository.fail_media(
                    job["id"], "cancelled; retry on restart", time.time(),
                ))
                raise
            except Exception as exc:
                attempts = int(job.get("attempts") or 0) + 1
                retry_at = None
                if attempts < self.max_attempts:
                    delay = min(self.base_backoff_seconds * (2 ** min(attempts - 1, 30)),
                                self.max_backoff_seconds)
                    retry_at = time.time() + max(delay, 0.001)
                await self.repository.fail_media(job["id"], f"{type(exc).__name__}: {exc}", retry_at)
                log.warning("archived media %s attempt %s failed: %s", job["id"], attempts, type(exc).__name__)
                return False

    async def run(self) -> None:
        async with self._run_lock:
            if self._running:
                raise RuntimeError("run() already in progress")
            self._running = True
        try:
            await self.repository.recover_media_jobs()
            while not self._closed.is_set():
                result = await self.run_once()
                if result["claimed"] == self.batch_size:
                    continue
                try:
                    await asyncio.wait_for(self._closed.wait(), self.flush_interval_ms / 1000)
                except asyncio.TimeoutError:
                    pass
        except asyncio.CancelledError:
            pass
        finally:
            self._running = False

    async def close(self, timeout: float = 10.0) -> None:
        self._closed.set()
        tasks = list(self._active)
        if not tasks:
            return
        done, pending = await asyncio.wait(tasks, timeout=timeout)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        self._active.difference_update(done | pending)
