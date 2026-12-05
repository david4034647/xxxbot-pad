"""Group archive configuration loader.

Reads ``[GroupArchive]`` from ``main_config.toml`` and exposes a small
whitelist predicate used by the GeWe receiver.  The loader is intentionally
free of any LinkAI / XYBot dependencies so it can be imported from the
standalone receiver script as well as from package-style imports.

Missing or malformed configuration fails closed: archive is disabled and
the normal inbox path keeps working.  The config is cached by file mtime
and reloaded on change so a fixed file is picked up without restart.
"""

from __future__ import annotations

import logging
import os
import threading
import tomllib
from pathlib import Path

log = logging.getLogger(__name__)

# Repository root derived from this file's location.  Works both for the
# deployed layout (/app/deploy/gewe/archive_config.py) and the repo layout.
_DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent.parent.parent / "main_config.toml"


class ArchiveConfig:
    """Whitelist predicate for group archive.

    Parameters
    ----------
    path:
        Optional explicit path to ``main_config.toml``.  Defaults to the
        repository-root config derived from ``__file__``.
    """

    def __init__(self, path: "os.PathLike[str] | str | None" = None) -> None:
        self.path = Path(path) if path is not None else _DEFAULT_CONFIG_PATH
        self._mtime_ns: int | None = None
        self._size: int | None = None
        self._enabled: bool = False
        self._whitelist: list[str] = []
        self._loaded: bool = False
        self._lock = threading.Lock()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @property
    def enabled(self) -> bool:
        self._maybe_reload()
        return self._enabled

    @property
    def group_whitelist(self) -> list[str]:
        self._maybe_reload()
        return list(self._whitelist)

    def should_archive(self, group_wxid: str) -> bool:
        """Return True iff archive is enabled and ``group_wxid`` is whitelisted."""
        self._maybe_reload()
        if not self._enabled:
            return False
        if not isinstance(group_wxid, str):
            return False
        return group_wxid in self._whitelist

    def snapshot(self) -> dict:
        """Return a small dict view useful for diagnostics."""
        self._maybe_reload()
        return {
            "enabled": self._enabled,
            "group_whitelist": list(self._whitelist),
            "path": str(self.path),
        }

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _maybe_reload(self) -> None:
        with self._lock:
            self._maybe_reload_locked()

    def _maybe_reload_locked(self) -> None:
        try:
            st = os.stat(self.path)
            mtime_ns = st.st_mtime_ns
            size = st.st_size
        except FileNotFoundError:
            # Missing file -> disabled, but do not cache forever.
            self._enabled = False
            self._whitelist = []
            self._mtime_ns = None
            self._size = None
            self._loaded = True
            return
        except OSError as exc:  # pragma: no cover - defensive
            log.warning("archive config stat failed: %s", exc)
            self._enabled = False
            self._whitelist = []
            self._mtime_ns = None
            self._size = None
            self._loaded = True
            return

        if self._loaded and mtime_ns == self._mtime_ns and size == self._size:
            return

        # File changed (or first load) -> reparse.
        try:
            with open(self.path, "rb") as fh:
                data = tomllib.load(fh)
        except (OSError, tomllib.TOMLDecodeError) as exc:
            log.warning("archive config load failed (%s): %s", self.path, exc)
            # Fail closed but remember mtime so a fix triggers reload.
            self._enabled = False
            self._whitelist = []
            self._mtime_ns = mtime_ns
            self._size = size
            self._loaded = True
            return

        section = data.get("GroupArchive") or {}
        if not isinstance(section, dict):
            section = {}
        enabled = bool(section.get("enabled", False))
        raw_list = section.get("group-whitelist", []) or []
        whitelist: list[str] = []
        if isinstance(raw_list, (list, tuple)):
            for item in raw_list:
                if not isinstance(item, str):
                    continue
                s = item.strip()
                if s:
                    whitelist.append(s)

        self._enabled = enabled
        self._whitelist = whitelist
        self._mtime_ns = mtime_ns
        self._size = size
        self._loaded = True
