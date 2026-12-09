"""Async LinkAI API client.

Independent of network credentials and ``main_config.toml`` at import time.
Tests inject a ``transport`` callable so no real HTTP is performed.

The default transport uses :mod:`aiohttp` with an explicit timeout and
optional proxy. Multipart file-like objects are closed by the caller; this
module never leaks sessions or response contexts.
"""

from __future__ import annotations

import asyncio
import io
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

import aiohttp


# Cap server-supplied error text so we never log or raise huge payloads.
_MAX_ERROR_TEXT = 500


class LinkAIError(Exception):
    """Raised for any LinkAI API failure.

    Carries the HTTP status when one is available (``None`` for network or
    parse-level failures) and a safe human-readable message that never
    contains the API key.
    """

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.status = status

    def __str__(self) -> str:  # pragma: no cover - trivial
        if self.status is not None:
            return f"LinkAIError(status={self.status}): {self.message}"
        return f"LinkAIError: {self.message}"


@dataclass
class ChatResult:
    """Parsed result of a successful ``/v1/chat/completions`` call."""

    text: str
    image_urls: list[str] = field(default_factory=list)
    raw: dict = field(default_factory=dict)


# Type alias for the injectable transport. It receives the HTTP method, the
# path (e.g. ``/v1/chat/completions``) and arbitrary aiohttp-style kwargs
# (``json=...``, ``data=...``, ``headers=...``). It must return an object
# exposing ``status``, ``await json()`` and ``await read()``.
Transport = Callable[..., Awaitable[Any]]


def _safe_text(value: Any) -> str:
    """Stringify and cap a server-supplied message."""
    if value is None:
        return ""
    text = str(value)
    if len(text) > _MAX_ERROR_TEXT:
        return text[:_MAX_ERROR_TEXT] + "..."
    return text


def _scrub(text: str, secret: str) -> str:
    """Remove ``secret`` from ``text`` so it never reaches logs or callers."""
    if not secret:
        return text
    return text.replace(secret, "***")


class LinkAIClient:
    """Minimal async client for the LinkAI REST endpoints used by GeWe bot."""

    def __init__(
        self,
        api_key: str,
        base_url: str = "https://api.link-ai.tech",
        app_code: str = "42RTAKcw",
        request_timeout: float = 180,
        proxy: str = "",
        transport: Transport | None = None,
        max_retries: int = 3,
        sleep: Callable[[float], Awaitable[None]] | None = None,
        voice: str | None = None,
    ) -> None:
        if max_retries < 1:
            raise ValueError("max_retries must be >= 1")
        self.api_key = api_key
        # Normalize base_url: strip a single trailing slash.
        self.base_url = base_url.rstrip("/")
        self.app_code = app_code
        self.request_timeout = request_timeout
        self.proxy = proxy
        self.max_retries = max_retries
        self.voice = voice
        self._sleep = sleep if sleep is not None else asyncio.sleep
        self._transport = transport if transport is not None else self._aiohttp_transport

    # ------------------------------------------------------------------
    # Default aiohttp transport
    # ------------------------------------------------------------------

    async def _aiohttp_transport(self, method: str, path: str, **kwargs):
        url = self.base_url + path
        timeout = aiohttp.ClientTimeout(total=self.request_timeout)
        session_kwargs: dict[str, Any] = {"timeout": timeout}
        request_kwargs: dict[str, Any] = dict(kwargs)
        if self.proxy:
            request_kwargs["proxy"] = self.proxy

        session = aiohttp.ClientSession(**session_kwargs)
        try:
            response = await session.request(method, url, **request_kwargs)
            # Wrap the response so callers can ``await json()`` / ``await read()``
            # after the session is closed. We eagerly buffer the body.
            body = await response.read()
            status = response.status
            headers = dict(response.headers)
            content_type = response.content_type or ""
            response.release()
            return _BufferedResponse(
                status=status, body=body, headers=headers, content_type=content_type
            )
        finally:
            await session.close()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.api_key}"}

    async def _request(self, method: str, path: str, **kwargs):
        """Perform a request with bounded retries.

        Retries only on network errors, timeouts, and HTTP >=500. Deterministic
        4xx responses and JSON parse errors are NOT retried.

        For multipart uploads whose body contains file-like objects that are
        consumed/closed by the transport, use :meth:`_request_with_factory`
        so each attempt gets a fresh body.
        """
        kwargs.setdefault("headers", self._headers())

        async def _attempt():
            return await self._transport(method, path, **kwargs)

        return await self._run_with_retries(_attempt)

    async def _request_with_factory(self, method: str, path: str, kwargs_factory):
        """Like :meth:`_request` but builds kwargs fresh per attempt.

        ``kwargs_factory`` is a zero-arg callable returning the kwargs dict
        for one attempt. Use this for multipart bodies that contain
        file-like objects: each attempt gets a brand-new stream.
        """

        async def _attempt():
            kwargs = kwargs_factory()
            kwargs.setdefault("headers", self._headers())
            return await self._transport(method, path, **kwargs)

        return await self._run_with_retries(_attempt)

    async def _run_with_retries(self, attempt_fn):
        last_error: LinkAIError | None = None

        for attempt in range(1, self.max_retries + 1):
            try:
                response = await attempt_fn()
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                last_error = LinkAIError(
                    _scrub(_safe_text(exc) or exc.__class__.__name__, self.api_key),
                    status=None,
                )
                if attempt < self.max_retries:
                    await self._sleep(self._backoff(attempt))
                    continue
                raise last_error from exc

            status = getattr(response, "status", None)
            if status is not None and status >= 500:
                # Transient server error: retry.
                body_text = await self._safe_error_body(response)
                last_error = LinkAIError(
                    _scrub(body_text or f"HTTP {status}", self.api_key),
                    status=status,
                )
                if attempt < self.max_retries:
                    await self._sleep(self._backoff(attempt))
                    continue
                raise last_error

            if status is not None and status >= 400:
                # Deterministic client error: do NOT retry.
                body_text = await self._safe_error_body(response)
                raise LinkAIError(
                    _scrub(body_text or f"HTTP {status}", self.api_key),
                    status=status,
                )

            return response

        # Should be unreachable, but keep mypy happy.
        if last_error is not None:
            raise last_error
        raise LinkAIError("request failed", status=None)

    @staticmethod
    def _backoff(attempt: int) -> float:
        # Bounded exponential backoff: 0.1s, 0.2s, 0.4s, ... capped at 2s.
        return min(0.1 * (2 ** (attempt - 1)), 2.0)

    async def _safe_error_body(self, response) -> str:
        """Best-effort extraction of a short server error message."""
        try:
            data = await response.json()
        except Exception:  # noqa: BLE001 - best effort
            return ""
        if isinstance(data, dict):
            for key in ("message", "error", "msg", "detail"):
                if key in data:
                    value = data[key]
                    if isinstance(value, dict):
                        value = value.get("message") or value.get("msg") or str(value)
                    return _safe_text(value)
        return ""

    async def _parse_json(self, response) -> dict:
        try:
            data = await response.json()
        except Exception as exc:  # noqa: BLE001
            raise LinkAIError(
                f"invalid JSON response: {exc.__class__.__name__}",
                status=getattr(response, "status", None),
            ) from exc
        if not isinstance(data, dict):
            raise LinkAIError(
                "unexpected JSON shape (expected object)",
                status=getattr(response, "status", None),
            )
        return data

    def _check_api_code(self, payload: dict) -> None:
        """Raise if LinkAI's application-level ``code`` field indicates failure."""
        if "code" not in payload:
            return
        code = payload.get("code")
        if code == 200:
            return
        message = (
            payload.get("message")
            or payload.get("msg")
            or payload.get("error")
            or f"api code {code}"
        )
        raise LinkAIError(
            _scrub(_safe_text(message), self.api_key),
            status=None,
        )

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def chat(
        self,
        messages: list[dict[str, str]],
        file_id: str | None = None,
    ) -> ChatResult:
        body: dict[str, Any] = {
            "app_code": self.app_code,
            "messages": messages,
        }
        if file_id:
            body["file_id"] = file_id

        response = await self._request("POST", "/v1/chat/completions", json=body)
        payload = await self._parse_json(response)
        self._check_api_code(payload)

        try:
            choices = payload["choices"]
            if not isinstance(choices, list) or not choices:
                raise KeyError("choices")
            first = choices[0]
            if not isinstance(first, dict):
                raise KeyError("choices[0]")
            message = first["message"]
            if not isinstance(message, dict):
                raise KeyError("message")
            content = message["content"]
            if not isinstance(content, str):
                raise KeyError("content")
        except (KeyError, TypeError) as exc:
            raise LinkAIError(
                "malformed chat completion response",
                status=getattr(response, "status", None),
            ) from exc

        image_urls: list[str] = []
        raw_imgs = first.get("img_urls")
        if isinstance(raw_imgs, list):
            image_urls = [u for u in raw_imgs if isinstance(u, str)]

        return ChatResult(text=content, image_urls=image_urls, raw=payload)

    async def summarize_file(
        self,
        content: bytes,
        filename: str,
        app_code: str | None = None,
    ) -> dict:
        """Upload a file for summarization.

        Returns the ``data`` dict from the API response, which contains at
        least ``summary`` and ``summary_id`` on success.

        A fresh ``BytesIO`` is created per retry attempt so a consumed or
        closed stream is never reused.
        """
        effective_app_code = app_code if app_code is not None else self.app_code
        opened: list[io.BytesIO] = []

        def _build_kwargs():
            file_obj = io.BytesIO(content)
            opened.append(file_obj)
            return {
                "data": {
                    "file": file_obj,
                    "name": filename,
                    "app_code": effective_app_code,
                }
            }

        try:
            response = await self._request_with_factory(
                "POST", "/v1/summary/file", _build_kwargs
            )
            payload = await self._parse_json(response)
            self._check_api_code(payload)
        finally:
            for f in opened:
                try:
                    f.close()
                except Exception:  # noqa: BLE001
                    pass

        result = payload.get("data")
        if not isinstance(result, dict):
            raise LinkAIError(
                "summary response missing data object",
                status=getattr(response, "status", None),
            )
        if "summary" not in result or "summary_id" not in result:
            raise LinkAIError(
                "summary response missing summary/summary_id",
                status=getattr(response, "status", None),
            )
        return result

    async def summarize_url(self, url: str) -> dict:
        body = {"url": url, "app_code": self.app_code}
        response = await self._request("POST", "/v1/summary/url", json=body)
        payload = await self._parse_json(response)
        self._check_api_code(payload)

        result = payload.get("data")
        if not isinstance(result, dict):
            raise LinkAIError(
                "summary url response missing data object",
                status=getattr(response, "status", None),
            )
        if "summary" not in result or "summary_id" not in result:
            raise LinkAIError(
                "summary url response missing summary/summary_id",
                status=getattr(response, "status", None),
            )
        return result

    async def open_summary_chat(self, summary_id: str) -> dict:
        body = {"summary_id": summary_id}
        response = await self._request("POST", "/v1/summary/chat", json=body)
        payload = await self._parse_json(response)
        self._check_api_code(payload)

        result = payload.get("data")
        if not isinstance(result, dict) or "file_id" not in result:
            raise LinkAIError(
                "summary chat response missing file_id",
                status=getattr(response, "status", None),
            )
        return result

    async def transcribe(self, content: bytes, filename: str = "voice.mp3") -> str:
        """Transcribe audio bytes to text.

        A fresh ``BytesIO`` is created per retry attempt so a consumed or
        closed stream is never reused. API-level errors on HTTP 200 are
        surfaced via :meth:`_check_api_code`.
        """
        opened: list[io.BytesIO] = []

        def _build_kwargs():
            file_obj = io.BytesIO(content)
            opened.append(file_obj)
            form = aiohttp.FormData()
            form.add_field("model", "whisper-1")
            form.add_field(
                "file", file_obj, filename=filename or "voice.wav", content_type="audio/wav"
            )
            return {"data": form}

        try:
            response = await self._request_with_factory(
                "POST", "/v1/audio/transcriptions", _build_kwargs
            )
            payload = await self._parse_json(response)
            self._check_api_code(payload)
        finally:
            for f in opened:
                try:
                    f.close()
                except Exception:  # noqa: BLE001
                    pass

        text = payload.get("text")
        if not isinstance(text, str):
            raise LinkAIError(
                "transcription response missing text",
                status=getattr(response, "status", None),
            )
        return text

    async def synthesize(self, text: str) -> bytes:
        body: dict[str, Any] = {
            "model": "tts-1",
            "input": text,
            "app_code": self.app_code,
        }
        if self.voice:
            body["voice"] = self.voice

        response = await self._request("POST", "/v1/audio/speech", json=body)
        try:
            audio = await response.read()
        except Exception as exc:  # noqa: BLE001
            raise LinkAIError(
                "failed to read speech response body",
                status=getattr(response, "status", None),
            ) from exc
        if not audio:
            raise LinkAIError(
                "empty speech response body",
                status=getattr(response, "status", None),
            )

        # Defend against HTTP 200 responses that carry a JSON error body
        # instead of audio bytes. Two signals:
        #   1. Content-Type indicates JSON.
        #   2. The body parses as a JSON object with an API-level error code.
        content_type = (getattr(response, "content_type", "") or "").lower()
        looks_like_json_ct = "json" in content_type
        if looks_like_json_ct or self._body_looks_like_json_error(audio):
            payload = self._try_parse_json_bytes(audio)
            if isinstance(payload, dict):
                # Surface API-level error if present.
                self._check_api_code(payload)
                # Even without an explicit error code, a JSON body is not
                # valid audio; reject it.
                if looks_like_json_ct:
                    raise LinkAIError(
                        "speech endpoint returned JSON instead of audio",
                        status=getattr(response, "status", None),
                    )
        return audio

    @staticmethod
    def _body_looks_like_json_error(body: bytes) -> bool:
        """Heuristic: body starts with ``{`` and parses to a dict with code!=200."""
        stripped = body.lstrip()
        if not stripped.startswith(b"{"):
            return False
        payload = LinkAIClient._try_parse_json_bytes(body)
        if not isinstance(payload, dict):
            return False
        code = payload.get("code")
        return code is not None and code != 200

    @staticmethod
    def _try_parse_json_bytes(body: bytes):
        try:
            import json as _json

            return _json.loads(body.decode("utf-8"))
        except Exception:  # noqa: BLE001
            return None


class _BufferedResponse:
    """A response whose body has been fully read into memory.

    This lets us close the underlying aiohttp session/response immediately
    while still allowing callers to ``await json()`` / ``await read()``.
    """

    def __init__(
        self,
        status: int,
        body: bytes,
        headers: dict[str, str] | None = None,
        content_type: str = "",
    ) -> None:
        self.status = status
        self._body = body
        self.headers = headers or {}
        self.content_type = content_type

    async def read(self) -> bytes:
        return self._body

    async def json(self) -> Any:
        import json as _json

        return _json.loads(self._body.decode("utf-8"))
