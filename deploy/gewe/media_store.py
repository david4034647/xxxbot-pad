"""Temporary media store for GeWe outbound attachments.

The store writes caller-supplied bytes under a configured root directory
using unguessable ``secrets.token_urlsafe(24)`` tokens as filenames.  Each
object is associated with a small metadata record (content type, original
filename, size, creation time) kept in a process-local registry guarded by a
lock.  The registry is rebuilt lazily from the filesystem on access so that
multiple receiver threads do not share mutable byte buffers.

Public URL shape::

    public_base_url.rstrip('/') + '/media/' + callback_key + '/' + token

The callback key is treated as a secret; comparison at the HTTP layer is
done with ``hmac.compare_digest``.  No query-string credentials are used.
"""

from __future__ import annotations

import os
import re
import secrets
import threading
import time
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Optional

# Tokens are URL-safe base64 from ``secrets.token_urlsafe(24)`` -> 32 chars
# drawn from ``[A-Za-z0-9_-]``.
_TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{32}$")


@dataclass(frozen=True)
class MediaRecord:
    """Returned by :meth:`TemporaryMediaStore.put`."""

    token: str
    url: str
    filename: str
    content_type: str
    size: int


@dataclass(frozen=True)
class ResolvedMedia:
    """Returned by :meth:`TemporaryMediaStore.resolve`."""

    token: str
    data: bytes
    filename: str
    content_type: str
    size: int


def _sanitize_filename(name: str) -> str:
    """Reduce ``name`` to a safe ASCII download filename.

    Path separators, control characters, and whitespace are stripped or
    replaced.  Unicode is transliterated to ASCII where practical.  The
    original caller-supplied name is never used as a filesystem path.
    """
    # Normalize unicode, then drop non-ASCII.
    normalized = unicodedata.normalize("NFKD", name)
    ascii_name = normalized.encode("ascii", "ignore").decode("ascii")
    # Replace path separators and whitespace with underscores.
    cleaned = re.sub(r"[\s/\\]+", "_", ascii_name)
    # Strip anything outside a conservative safe set.
    cleaned = re.sub(r"[^A-Za-z0-9._-]", "", cleaned)
    # Collapse leading dots to avoid hidden files / traversal.
    cleaned = cleaned.lstrip(".")
    if not cleaned:
        cleaned = "file"
    # Bound length to keep filesystems happy.
    if len(cleaned) > 128:
        stem, dot, ext = cleaned.rpartition(".")
        if dot and len(ext) <= 8:
            cleaned = stem[: 128 - len(ext) - 1] + "." + ext
        else:
            cleaned = cleaned[:128]
    return cleaned


class TemporaryMediaStore:
    """Filesystem-backed store for short-lived media attachments."""

    def __init__(
        self,
        *,
        root,
        callback_key: str,
        ttl_seconds: float,
        max_bytes: int,
        public_base_url: Optional[str] = None,
        url_callback: Optional[Callable[[str], str]] = None,
    ):
        if max_bytes < 0:
            raise ValueError("max_bytes must be nonnegative")
        if ttl_seconds < 0:
            raise ValueError("ttl_seconds must be nonnegative")
        if not callback_key:
            raise ValueError("callback_key must be nonempty")
        if public_base_url is None and url_callback is None:
            raise ValueError("public_base_url or url_callback is required")
        self._root = Path(root)
        self._root.mkdir(parents=True, exist_ok=True)
        self._callback_key = callback_key
        self._ttl = float(ttl_seconds)
        self._max_bytes = int(max_bytes)
        self._public_base_url = public_base_url.rstrip("/") if public_base_url else None
        self._url_callback = url_callback
        self._lock = threading.Lock()
        # token -> (filename, content_type, size, created_at)
        self._registry: dict[str, tuple[str, str, int, float]] = {}

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def put(self, data: bytes, *, filename: str, content_type: str) -> MediaRecord:
        """Persist ``data`` under a fresh token and return its record."""
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("data must be bytes-like")
        data = bytes(data)
        if not filename or not isinstance(filename, str):
            raise ValueError("filename must be a nonempty string")
        # Reject path traversal / separators outright rather than silently
        # sanitizing them; the caller supplied a bad name.
        if any(sep in filename for sep in ("/", "\\")) or filename in (".", ".."):
            raise ValueError("filename must not contain path separators")
        if len(data) > self._max_bytes:
            raise ValueError("payload exceeds max_bytes")
        safe_name = _sanitize_filename(filename)
        token = self._new_token()
        final_path = self._root / token
        # Atomic write: temp file in same directory + os.replace.
        tmp_path = self._root / f".{token}.tmp"
        try:
            fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                with os.fdopen(fd, "wb") as fh:
                    fh.write(data)
            except Exception:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
                raise
            # Do not overwrite an existing object on token collision.
            if final_path.exists():
                raise FileExistsError(f"token collision for {token!r}")
            os.replace(tmp_path, final_path)
        finally:
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass
        with self._lock:
            self._registry[token] = (safe_name, content_type, len(data), time.time())
        return MediaRecord(
            token=token,
            url=self._build_url(token),
            filename=safe_name,
            content_type=content_type,
            size=len(data),
        )

    def resolve(self, token: str) -> Optional[ResolvedMedia]:
        """Return the bytes/metadata for ``token`` or ``None`` if missing."""
        if not isinstance(token, str) or not _TOKEN_RE.match(token):
            return None
        path = self._root / token
        # Path containment check via resolve().
        try:
            resolved = path.resolve(strict=False)
            resolved.relative_to(self._root.resolve())
        except (OSError, ValueError):
            return None
        if not resolved.is_file():
            return None
        # Expiry check using mtime so we work across processes.
        try:
            stat = resolved.stat()
        except OSError:
            return None
        if self._is_expired(stat.st_mtime):
            try:
                resolved.unlink()
            except OSError:
                pass
            with self._lock:
                self._registry.pop(token, None)
            return None
        try:
            data = resolved.read_bytes()
        except OSError:
            return None
        with self._lock:
            meta = self._registry.get(token)
        if meta is None:
            # Fall back to conservative defaults if metadata is missing.
            filename, content_type, size = "file", "application/octet-stream", len(data)
        else:
            filename, content_type, size, _ = meta
        return ResolvedMedia(
            token=token,
            data=data,
            filename=filename,
            content_type=content_type,
            size=size,
        )

    def cleanup_expired(self) -> int:
        """Remove expired media files.  Returns the number removed."""
        removed = 0
        now = time.time()
        try:
            entries = list(self._root.iterdir())
        except OSError:
            return 0
        for entry in entries:
            if not entry.is_file():
                continue
            name = entry.name
            # Only consider files that look like tokens we issued.
            if not _TOKEN_RE.match(name):
                continue
            try:
                mtime = entry.stat().st_mtime
            except OSError:
                continue
            if self._is_expired(mtime, now=now):
                try:
                    entry.unlink()
                    removed += 1
                except OSError:
                    continue
                with self._lock:
                    self._registry.pop(name, None)
        return removed

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _new_token(self) -> str:
        return secrets.token_urlsafe(24)

    def _build_url(self, token: str) -> str:
        if self._url_callback is not None:
            return self._url_callback(token)
        return f"{self._public_base_url}/media/{self._callback_key}/{token}"

    def _is_expired(self, mtime: float, *, now: Optional[float] = None) -> bool:
        if self._ttl <= 0:
            return True
        if now is None:
            now = time.time()
        return (now - mtime) >= self._ttl


__all__ = ["TemporaryMediaStore", "MediaRecord", "ResolvedMedia"]
