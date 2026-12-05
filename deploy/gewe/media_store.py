"""Temporary media store for GeWe outbound attachments.

The store writes caller-supplied bytes under a configured root directory
using unguessable ``secrets.token_urlsafe(24)`` tokens as filenames.  Each
object is paired with a JSON sidecar ``<token>.json`` holding the safe
download filename, content type, size, and creation time.  Both files are
published atomically so that a separate process (e.g. the standalone
receiver) can resolve an object written by the bot process without any
shared in-memory state.

Public URL shape::

    public_base_url.rstrip('/') + '/media/' + callback_key + '/' + token

The callback key is treated as a secret; comparison at the HTTP layer is
done with ``hmac.compare_digest``.  No query-string credentials are used.

A "serving-only" store may be constructed without ``public_base_url`` or
``url_callback``; such a store can resolve and clean up objects but will
raise :class:`RuntimeError` if :meth:`put` is asked to generate a URL.
"""

from __future__ import annotations

import json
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

# Maximum number of token-generation retries on collision before giving up.
_COLLISION_RETRIES = 8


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
    normalized = unicodedata.normalize("NFKD", name)
    ascii_name = normalized.encode("ascii", "ignore").decode("ascii")
    cleaned = re.sub(r"[\s/\\]+", "_", ascii_name)
    cleaned = re.sub(r"[^A-Za-z0-9._-]", "", cleaned)
    cleaned = cleaned.lstrip(".")
    if not cleaned:
        cleaned = "file"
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
        # NOTE: public_base_url / url_callback are optional.  A serving-only
        # store (no URL generation) is a valid configuration; put() will
        # raise a clear error if URL generation is requested without one.
        self._root = Path(root)
        self._root.mkdir(parents=True, exist_ok=True)
        self._callback_key = callback_key
        self._ttl = float(ttl_seconds)
        self._max_bytes = int(max_bytes)
        self._public_base_url = public_base_url.rstrip("/") if public_base_url else None
        self._url_callback = url_callback
        self._lock = threading.Lock()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def put(self, data: bytes, *, filename: str, content_type: str) -> MediaRecord:
        """Persist ``data`` under a fresh token and return its record.

        Raises :class:`RuntimeError` if the store was constructed without
        ``public_base_url``/``url_callback`` (serving-only mode).
        """
        if self._public_base_url is None and self._url_callback is None:
            raise RuntimeError(
                "TemporaryMediaStore was constructed without public_base_url "
                "or url_callback; URL generation is not available on a "
                "serving-only store"
            )
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("data must be bytes-like")
        data = bytes(data)
        if not filename or not isinstance(filename, str):
            raise ValueError("filename must be a nonempty string")
        if any(sep in filename for sep in ("/", "\\")) or filename in (".", ".."):
            raise ValueError("filename must not contain path separators")
        if len(data) > self._max_bytes:
            raise ValueError("payload exceeds max_bytes")
        safe_name = _sanitize_filename(filename)
        created_at = time.time()
        token = self._publish(data, safe_name=safe_name, content_type=content_type,
                              created_at=created_at)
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
        blob = self._root / token
        sidecar = self._root / (token + ".json")
        # Path containment check via resolve().
        try:
            resolved = blob.resolve(strict=False)
            resolved.relative_to(self._root.resolve())
        except (OSError, ValueError):
            return None
        if not resolved.is_file():
            return None
        try:
            stat = resolved.stat()
        except OSError:
            return None
        if self._is_expired(stat.st_mtime):
            self._unlink_quietly(resolved)
            self._unlink_quietly(sidecar)
            return None
        # Read sidecar BEFORE the blob so we never return bytes without
        # metadata.  If the sidecar is missing or unreadable we treat the
        # object as not found (it may be mid-publication by another
        # process; the next poll will see it complete).
        meta = self._read_sidecar(sidecar)
        if meta is None:
            return None
        try:
            data = resolved.read_bytes()
        except OSError:
            return None
        return ResolvedMedia(
            token=token,
            data=data,
            filename=meta["filename"],
            content_type=meta["content_type"],
            size=meta["size"],
        )

    def cleanup_expired(self) -> int:
        """Remove expired media files (blob + sidecar).  Returns count."""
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
            # Only consider blob files that look like tokens we issued.
            # Sidecars are removed alongside their blob; we never touch
            # unrelated files.
            if not _TOKEN_RE.match(name):
                continue
            try:
                mtime = entry.stat().st_mtime
            except OSError:
                continue
            if self._is_expired(mtime, now=now):
                sidecar = self._root / (name + ".json")
                try:
                    entry.unlink()
                    removed += 1
                except OSError:
                    continue
                self._unlink_quietly(sidecar)
        return removed

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _new_token(self) -> str:
        return secrets.token_urlsafe(24)

    def _build_url(self, token: str) -> str:
        if self._url_callback is not None:
            return self._url_callback(token)
        if self._public_base_url is None:
            raise RuntimeError(
                "public_base_url is required to generate media URLs"
            )
        return f"{self._public_base_url}/media/{self._callback_key}/{token}"

    def _is_expired(self, mtime: float, *, now: Optional[float] = None) -> bool:
        if self._ttl <= 0:
            return True
        if now is None:
            now = time.time()
        return (now - mtime) >= self._ttl

    @staticmethod
    def _unlink_quietly(path: Path) -> None:
        try:
            path.unlink()
        except OSError:
            pass

    def _read_sidecar(self, sidecar: Path) -> Optional[dict]:
        try:
            raw = sidecar.read_text()
        except OSError:
            return None
        try:
            meta = json.loads(raw)
        except (ValueError, TypeError):
            return None
        if not isinstance(meta, dict):
            return None
        # Validate required keys with conservative types.
        try:
            filename = meta["filename"]
            content_type = meta["content_type"]
            size = meta["size"]
        except KeyError:
            return None
        if not isinstance(filename, str) or not isinstance(content_type, str):
            return None
        if not isinstance(size, int) or size < 0:
            return None
        return {"filename": filename, "content_type": content_type, "size": size}

    def _publish(self, data: bytes, *, safe_name: str, content_type: str,
                 created_at: float) -> str:
        """Atomically publish blob + sidecar under a fresh token.

        Uses hard-link based no-replace publication so that two processes
        racing on the same token cannot overwrite each other.  The sidecar
        is published FIRST; the blob is published SECOND.  Readers that
        see the blob will therefore always see the sidecar.
        """
        last_error: Optional[Exception] = None
        for _ in range(_COLLISION_RETRIES):
            token = self._new_token()
            blob = self._root / token
            sidecar = self._root / (token + ".json")
            tmp_blob = self._root / f".{token}.blob.tmp"
            tmp_sidecar = self._root / f".{token}.meta.tmp"
            try:
                # Write both temp files.
                self._write_tmp(tmp_blob, data)
                meta_body = json.dumps({
                    "filename": safe_name,
                    "content_type": content_type,
                    "size": len(data),
                    "created_at": created_at,
                }).encode("utf-8")
                self._write_tmp(tmp_sidecar, meta_body)
                # Publish sidecar first via hard-link (no-replace).
                try:
                    os.link(tmp_sidecar, sidecar)
                except FileExistsError:
                    # Token collision on sidecar; try a fresh token.
                    last_error = FileExistsError(f"sidecar collision for {token!r}")
                    continue
                # Publish blob second via hard-link (no-replace).
                try:
                    os.link(tmp_blob, blob)
                except FileExistsError:
                    # Token collision on blob; roll back the sidecar we
                    # just published so we don't leave an orphan.
                    self._unlink_quietly(sidecar)
                    last_error = FileExistsError(f"blob collision for {token!r}")
                    continue
                # Success.  Temp files are removed in the finally block.
                return token
            finally:
                self._unlink_quietly(tmp_blob)
                self._unlink_quietly(tmp_sidecar)
        # Exhausted retries.
        if last_error is not None:
            raise last_error
        raise FileExistsError("could not allocate a unique media token")

    @staticmethod
    def _write_tmp(path: Path, data: bytes) -> None:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(data)
        except Exception:
            try:
                os.unlink(path)
            except OSError:
                pass
            raise


__all__ = ["TemporaryMediaStore", "MediaRecord", "ResolvedMedia"]
