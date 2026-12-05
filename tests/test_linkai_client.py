"""Unit tests for plugins.LinkAI.client.LinkAIClient.

These tests are independent of network, live credentials, and main_config.toml.
They use an injected async transport callable to simulate HTTP responses.
"""

from __future__ import annotations

import asyncio
import unittest

import aiohttp

from plugins.LinkAI.client import (
    ChatResult,
    LinkAIClient,
    LinkAIError,
)


# ---------------------------------------------------------------------------
# Test helpers
# ---------------------------------------------------------------------------


class FakeResponse:
    """Minimal response abstraction returned by fake transports."""

    def __init__(
        self,
        status: int = 200,
        json_data=None,
        body: bytes = b"",
        json_error: Exception | None = None,
        content_type: str = "application/json",
    ) -> None:
        self.status = status
        self._json_data = json_data
        self._body = body
        self._json_error = json_error
        self.content_type = content_type

    async def json(self):
        if self._json_error is not None:
            raise self._json_error
        return self._json_data

    async def read(self) -> bytes:
        return self._body


class FakeTransport:
    """Records calls and returns scripted responses/exceptions."""

    def __init__(self, responses):
        # ``responses`` is a list of FakeResponse | Exception | callable.
        self._responses = list(responses)
        self.calls = []

    async def __call__(self, method, path, **kwargs):
        self.calls.append({"method": method, "path": path, "kwargs": kwargs})
        if not self._responses:
            raise AssertionError("No more scripted responses")
        item = self._responses.pop(0)
        if isinstance(item, Exception):
            raise item
        if callable(item):
            return item(method, path, **kwargs)
        return item


def make_client(transport, **kwargs):
    kwargs.setdefault("api_key", "sk-test-key-12345")
    kwargs.setdefault("max_retries", 3)
    kwargs.setdefault("sleep", _no_sleep)
    return LinkAIClient(transport=transport, **kwargs)


async def _no_sleep(_delay):
    return None


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestChat(unittest.IsolatedAsyncioTestCase):
    async def test_chat_posts_correct_body_and_default_app_code(self):
        response = FakeResponse(
            status=200,
            json_data={
                "choices": [{"message": {"content": "hello world"}}],
            },
        )
        transport = FakeTransport([response])
        client = make_client(transport)

        result = await client.chat(messages=[{"role": "user", "content": "hi"}])

        self.assertIsInstance(result, ChatResult)
        self.assertEqual(result.text, "hello world")
        self.assertEqual(result.image_urls, [])
        self.assertEqual(result.raw, response._json_data)

        self.assertEqual(len(transport.calls), 1)
        call = transport.calls[0]
        self.assertEqual(call["method"], "POST")
        self.assertEqual(call["path"], "/v1/chat/completions")
        json_body = call["kwargs"]["json"]
        self.assertEqual(json_body["app_code"], "42RTAKcw")
        self.assertEqual(json_body["messages"], [{"role": "user", "content": "hi"}])
        self.assertNotIn("file_id", json_body)
        self.assertNotIn("model", json_body)
        self.assertNotIn("stream", json_body)

    async def test_chat_includes_file_id_when_truthy(self):
        response = FakeResponse(
            status=200,
            json_data={"choices": [{"message": {"content": "ok"}}]},
        )
        transport = FakeTransport([response])
        client = make_client(transport)

        await client.chat(
            messages=[{"role": "user", "content": "hi"}], file_id="file-abc"
        )
        json_body = transport.calls[0]["kwargs"]["json"]
        self.assertEqual(json_body["file_id"], "file-abc")

    async def test_chat_omits_file_id_when_falsy(self):
        response = FakeResponse(
            status=200,
            json_data={"choices": [{"message": {"content": "ok"}}]},
        )
        transport = FakeTransport([response])
        client = make_client(transport)

        await client.chat(messages=[{"role": "user", "content": "hi"}], file_id="")
        json_body = transport.calls[0]["kwargs"]["json"]
        self.assertNotIn("file_id", json_body)

    async def test_chat_parses_image_urls_when_present(self):
        response = FakeResponse(
            status=200,
            json_data={
                "choices": [
                    {
                        "message": {"content": "here you go"},
                        "img_urls": ["https://x/img1.png", "https://x/img2.png"],
                    }
                ]
            },
        )
        transport = FakeTransport([response])
        client = make_client(transport)

        result = await client.chat(messages=[{"role": "user", "content": "draw"}])
        self.assertEqual(result.text, "here you go")
        self.assertEqual(result.image_urls, ["https://x/img1.png", "https://x/img2.png"])

    async def test_chat_allows_empty_string_content_when_shape_valid(self):
        response = FakeResponse(
            status=200,
            json_data={"choices": [{"message": {"content": ""}}]},
        )
        transport = FakeTransport([response])
        client = make_client(transport)

        result = await client.chat(messages=[{"role": "user", "content": "hi"}])
        self.assertEqual(result.text, "")
        self.assertEqual(result.image_urls, [])

    async def test_chat_rejects_malformed_choices(self):
        bad_payloads = [
            {},  # no choices
            {"choices": []},  # empty
            {"choices": [{}]},  # no message
            {"choices": [{"message": {}}]},  # no content
            {"choices": [{"message": {"content": 123}}]},  # wrong type
            {"choices": "notalist"},
        ]
        for payload in bad_payloads:
            with self.subTest(payload=payload):
                response = FakeResponse(status=200, json_data=payload)
                transport = FakeTransport([response])
                client = make_client(transport)
                with self.assertRaises(LinkAIError):
                    await client.chat(messages=[{"role": "user", "content": "hi"}])

    async def test_chat_raises_on_api_code_error_even_with_http_200(self):
        response = FakeResponse(
            status=200,
            json_data={"code": 400, "message": "bad request"},
        )
        transport = FakeTransport([response])
        client = make_client(transport)

        with self.assertRaises(LinkAIError) as ctx:
            await client.chat(messages=[{"role": "user", "content": "hi"}])
        self.assertIn("bad request", str(ctx.exception))


class TestSummarizeFile(unittest.IsolatedAsyncioTestCase):
    async def test_summarize_file_posts_multipart_with_default_app_code(self):
        response = FakeResponse(
            status=200,
            json_data={"code": 200, "data": {"summary": "sum", "summary_id": "sid-1"}},
        )
        transport = FakeTransport([response])
        client = make_client(transport)

        result = await client.summarize_file(content=b"PDF", filename="doc.pdf")

        self.assertEqual(result["summary"], "sum")
        self.assertEqual(result["summary_id"], "sid-1")

        call = transport.calls[0]
        self.assertEqual(call["method"], "POST")
        self.assertEqual(call["path"], "/v1/summary/file")
        # multipart: data is a dict-like with file/name/app_code
        data = call["kwargs"]["data"]
        self.assertEqual(data["app_code"], "42RTAKcw")
        self.assertEqual(data["name"], "doc.pdf")
        # file field should carry the bytes
        self.assertIn("file", data)

    async def test_summarize_file_app_code_override(self):
        response = FakeResponse(
            status=200,
            json_data={"code": 200, "data": {"summary": "s", "summary_id": "x"}},
        )
        transport = FakeTransport([response])
        client = make_client(transport)

        await client.summarize_file(
            content=b"PDF", filename="doc.pdf", app_code="OVERRIDE"
        )
        data = transport.calls[0]["kwargs"]["data"]
        self.assertEqual(data["app_code"], "OVERRIDE")

    async def test_summarize_file_raises_on_api_error(self):
        response = FakeResponse(
            status=200,
            json_data={"code": 500, "message": "internal"},
        )
        transport = FakeTransport([response])
        client = make_client(transport)

        with self.assertRaises(LinkAIError):
            await client.summarize_file(content=b"PDF", filename="doc.pdf")


class TestSummarizeUrl(unittest.IsolatedAsyncioTestCase):
    async def test_summarize_url_posts_json(self):
        response = FakeResponse(
            status=200,
            json_data={"code": 200, "data": {"summary": "s", "summary_id": "sid"}},
        )
        transport = FakeTransport([response])
        client = make_client(transport)

        result = await client.summarize_url("https://example.com/article")

        self.assertEqual(result["summary"], "s")
        self.assertEqual(result["summary_id"], "sid")

        call = transport.calls[0]
        self.assertEqual(call["path"], "/v1/summary/url")
        json_body = call["kwargs"]["json"]
        self.assertEqual(json_body["url"], "https://example.com/article")
        self.assertEqual(json_body["app_code"], "42RTAKcw")

    async def test_summarize_url_raises_on_api_error(self):
        response = FakeResponse(
            status=200, json_data={"code": 400, "message": "bad url"}
        )
        transport = FakeTransport([response])
        client = make_client(transport)
        with self.assertRaises(LinkAIError):
            await client.summarize_url("https://example.com")


class TestOpenSummaryChat(unittest.IsolatedAsyncioTestCase):
    async def test_open_summary_chat_returns_data_with_file_id(self):
        response = FakeResponse(
            status=200,
            json_data={
                "code": 200,
                "data": {"file_id": "fid-1", "questions": ["q1", "q2"]},
            },
        )
        transport = FakeTransport([response])
        client = make_client(transport)

        result = await client.open_summary_chat("sid-1")

        self.assertEqual(result["file_id"], "fid-1")
        self.assertEqual(result["questions"], ["q1", "q2"])

        call = transport.calls[0]
        self.assertEqual(call["path"], "/v1/summary/chat")
        json_body = call["kwargs"]["json"]
        self.assertEqual(json_body["summary_id"], "sid-1")

    async def test_open_summary_chat_rejects_missing_file_id(self):
        response = FakeResponse(
            status=200, json_data={"code": 200, "data": {"questions": []}}
        )
        transport = FakeTransport([response])
        client = make_client(transport)
        with self.assertRaises(LinkAIError):
            await client.open_summary_chat("sid-1")


class TestTranscribe(unittest.IsolatedAsyncioTestCase):
    async def test_transcribe_returns_text(self):
        response = FakeResponse(status=200, json_data={"text": "hello audio"})
        transport = FakeTransport([response])
        client = make_client(transport)

        text = await client.transcribe(b"mp3-bytes", filename="voice.mp3")
        self.assertEqual(text, "hello audio")

        call = transport.calls[0]
        self.assertEqual(call["path"], "/v1/audio/transcriptions")
        data = call["kwargs"]["data"]
        self.assertEqual(data["model"], "whisper-1")
        self.assertIn("file", data)

    async def test_transcribe_rejects_missing_text(self):
        response = FakeResponse(status=200, json_data={"nope": 1})
        transport = FakeTransport([response])
        client = make_client(transport)
        with self.assertRaises(LinkAIError):
            await client.transcribe(b"mp3-bytes")


class TestSynthesize(unittest.IsolatedAsyncioTestCase):
    async def test_synthesize_returns_binary(self):
        response = FakeResponse(status=200, body=b"AUDIOBYTES")
        transport = FakeTransport([response])
        client = make_client(transport)

        audio = await client.synthesize("hello")
        self.assertEqual(audio, b"AUDIOBYTES")

        call = transport.calls[0]
        self.assertEqual(call["path"], "/v1/audio/speech")
        json_body = call["kwargs"]["json"]
        self.assertEqual(json_body["model"], "tts-1")
        self.assertEqual(json_body["input"], "hello")
        self.assertEqual(json_body["app_code"], "42RTAKcw")

    async def test_synthesize_rejects_empty_body(self):
        response = FakeResponse(status=200, body=b"")
        transport = FakeTransport([response])
        client = make_client(transport)
        with self.assertRaises(LinkAIError):
            await client.synthesize("hello")


class TestRetry(unittest.IsolatedAsyncioTestCase):
    async def test_500_then_success_retries(self):
        responses = [
            FakeResponse(status=500, json_data={"message": "oops"}),
            FakeResponse(
                status=200,
                json_data={"choices": [{"message": {"content": "ok"}}]},
            ),
        ]
        transport = FakeTransport(responses)
        client = make_client(transport)

        result = await client.chat(messages=[{"role": "user", "content": "hi"}])
        self.assertEqual(result.text, "ok")
        self.assertEqual(len(transport.calls), 2)

    async def test_network_error_then_success_retries(self):
        responses = [
            aiohttp.ClientConnectionError("boom"),
            FakeResponse(
                status=200,
                json_data={"choices": [{"message": {"content": "ok"}}]},
            ),
        ]
        transport = FakeTransport(responses)
        client = make_client(transport)

        result = await client.chat(messages=[{"role": "user", "content": "hi"}])
        self.assertEqual(result.text, "ok")
        self.assertEqual(len(transport.calls), 2)

    async def test_timeout_then_success_retries(self):
        responses = [
            asyncio.TimeoutError(),
            FakeResponse(
                status=200,
                json_data={"choices": [{"message": {"content": "ok"}}]},
            ),
        ]
        transport = FakeTransport(responses)
        client = make_client(transport)

        result = await client.chat(messages=[{"role": "user", "content": "hi"}])
        self.assertEqual(result.text, "ok")
        self.assertEqual(len(transport.calls), 2)

    async def test_deterministic_4xx_no_retry(self):
        for status in (401, 402, 403, 406, 409, 429):
            with self.subTest(status=status):
                response = FakeResponse(
                    status=status, json_data={"message": f"err-{status}"}
                )
                transport = FakeTransport([response])
                client = make_client(transport)
                with self.assertRaises(LinkAIError) as ctx:
                    await client.chat(messages=[{"role": "user", "content": "hi"}])
                self.assertEqual(ctx.exception.status, status)
                self.assertEqual(len(transport.calls), 1)

    async def test_exhausted_retries_raises(self):
        responses = [
            FakeResponse(status=500, json_data={"message": "e1"}),
            FakeResponse(status=500, json_data={"message": "e2"}),
            FakeResponse(status=500, json_data={"message": "e3"}),
        ]
        transport = FakeTransport(responses)
        client = make_client(transport, max_retries=3)

        with self.assertRaises(LinkAIError) as ctx:
            await client.chat(messages=[{"role": "user", "content": "hi"}])
        self.assertEqual(ctx.exception.status, 500)
        self.assertEqual(len(transport.calls), 3)

    async def test_invalid_json_not_retried(self):
        # 200 with malformed JSON should NOT trigger HTTP-style retries.
        response = FakeResponse(
            status=200, json_error=ValueError("not json")
        )
        transport = FakeTransport([response])
        client = make_client(transport, max_retries=3)

        with self.assertRaises(LinkAIError):
            await client.chat(messages=[{"role": "user", "content": "hi"}])
        self.assertEqual(len(transport.calls), 1)


class TestKeyLeakage(unittest.IsolatedAsyncioTestCase):
    async def test_api_key_not_in_error_string(self):
        response = FakeResponse(
            status=401, json_data={"message": "unauthorized"}
        )
        transport = FakeTransport([response])
        client = make_client(transport, api_key="sk-SUPERSECRET-xyz")

        with self.assertRaises(LinkAIError) as ctx:
            await client.chat(messages=[{"role": "user", "content": "hi"}])
        err_str = str(ctx.exception)
        self.assertNotIn("sk-SUPERSECRET-xyz", err_str)
        self.assertNotIn("SUPERSECRET", err_str)

    async def test_api_key_not_in_error_when_server_echoes_it(self):
        # Even if the server echoes the key in its message, we must not surface it.
        response = FakeResponse(
            status=400,
            json_data={"message": "bad request for key sk-SUPERSECRET-xyz"},
        )
        transport = FakeTransport([response])
        client = make_client(transport, api_key="sk-SUPERSECRET-xyz")

        with self.assertRaises(LinkAIError) as ctx:
            await client.chat(messages=[{"role": "user", "content": "hi"}])
        self.assertNotIn("sk-SUPERSECRET-xyz", str(ctx.exception))


class TestBaseUrlNormalization(unittest.IsolatedAsyncioTestCase):
    async def test_trailing_slash_normalized(self):
        response = FakeResponse(
            status=200,
            json_data={"choices": [{"message": {"content": "ok"}}]},
        )
        transport = FakeTransport([response])
        client = make_client(transport, base_url="https://api.link-ai.tech/")

        await client.chat(messages=[{"role": "user", "content": "hi"}])
        # The transport receives path; the client joins base_url + path.
        # We assert the client stored a normalized base_url.
        self.assertEqual(client.base_url, "https://api.link-ai.tech")

    async def test_no_trailing_slash_unchanged(self):
        client = make_client(
            FakeTransport([]), base_url="https://api.link-ai.tech"
        )
        self.assertEqual(client.base_url, "https://api.link-ai.tech")


class TestLongErrorMessageCapped(unittest.IsolatedAsyncioTestCase):
    async def test_long_server_message_truncated(self):
        long_msg = "x" * 5000
        response = FakeResponse(status=400, json_data={"message": long_msg})
        transport = FakeTransport([response])
        client = make_client(transport)

        with self.assertRaises(LinkAIError) as ctx:
            await client.chat(messages=[{"role": "user", "content": "hi"}])
        self.assertLess(len(str(ctx.exception)), 1000)


# ---------------------------------------------------------------------------
# Regression tests for code-review findings (C1, I1, I2)
# ---------------------------------------------------------------------------


class _ConsumingTransport:
    """Transport that consumes and closes any file-like objects in ``data``.

    Simulates what aiohttp's multipart encoder does: it reads the file to
    EOF and (on failure) the stream is left in a closed/consumed state. A
    second attempt with the same stream would see an empty body.
    """

    def __init__(self, responses):
        self._responses = list(responses)
        self.calls = []
        self.seen_file_ids = []

    async def __call__(self, method, path, **kwargs):
        self.calls.append({"method": method, "path": path, "kwargs": kwargs})
        data = kwargs.get("data")
        if isinstance(data, dict) and "file" in data:
            f = data["file"]
            # Identity of the file object, to detect reuse across attempts.
            self.seen_file_ids.append(id(f))
            # Consume the stream and close it, like a real multipart encoder.
            try:
                f.read()
            finally:
                f.close()
        if not self._responses:
            raise AssertionError("No more scripted responses")
        item = self._responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


class TestMultipartRetryRecreatesBody(unittest.IsolatedAsyncioTestCase):
    """C1: multipart retries must use a fresh BytesIO per attempt."""

    async def test_summarize_file_retry_uses_fresh_file_object(self):
        responses = [
            FakeResponse(status=500, json_data={"message": "boom"}),
            FakeResponse(
                status=200,
                json_data={
                    "code": 200,
                    "data": {"summary": "s", "summary_id": "sid"},
                },
            ),
        ]
        transport = _ConsumingTransport(responses)
        client = make_client(transport)

        result = await client.summarize_file(content=b"PDF", filename="doc.pdf")
        self.assertEqual(result["summary"], "s")
        self.assertEqual(len(transport.calls), 2)
        # Each attempt must have used a DIFFERENT file object; reusing the
        # same (now-closed) BytesIO would send an empty body on retry.
        self.assertEqual(len(transport.seen_file_ids), 2)
        self.assertNotEqual(
            transport.seen_file_ids[0],
            transport.seen_file_ids[1],
            "summarize_file retried with the same closed BytesIO instance",
        )

    async def test_transcribe_retry_uses_fresh_file_object(self):
        responses = [
            FakeResponse(status=500, json_data={"message": "boom"}),
            FakeResponse(status=200, json_data={"text": "hello"}),
        ]
        transport = _ConsumingTransport(responses)
        client = make_client(transport)

        text = await client.transcribe(b"mp3-bytes", filename="voice.mp3")
        self.assertEqual(text, "hello")
        self.assertEqual(len(transport.calls), 2)
        self.assertEqual(len(transport.seen_file_ids), 2)
        self.assertNotEqual(
            transport.seen_file_ids[0],
            transport.seen_file_ids[1],
            "transcribe retried with the same closed BytesIO instance",
        )


class TestTranscribeApiCodeValidation(unittest.IsolatedAsyncioTestCase):
    """I1: transcribe must surface API-level errors on HTTP 200."""

    async def test_transcribe_raises_on_api_code_error_http_200(self):
        response = FakeResponse(
            status=200,
            json_data={"code": 401, "message": "invalid api key"},
        )
        transport = FakeTransport([response])
        client = make_client(transport)

        with self.assertRaises(LinkAIError) as ctx:
            await client.transcribe(b"mp3-bytes")
        self.assertIn("invalid api key", str(ctx.exception))


class TestSynthesizeJsonErrorDetection(unittest.IsolatedAsyncioTestCase):
    """I2: synthesize must not return JSON error bodies as audio."""

    async def test_synthesize_raises_on_json_error_body_with_content_type(self):
        # Server returns HTTP 200 with a JSON error body and a JSON content-type.
        response = FakeResponse(
            status=200,
            body=b'{"code": 400, "message": "bad voice"}',
            content_type="application/json",
        )
        transport = FakeTransport([response])
        client = make_client(transport)

        with self.assertRaises(LinkAIError) as ctx:
            await client.synthesize("hello")
        self.assertIn("bad voice", str(ctx.exception))

    async def test_synthesize_raises_on_json_error_body_without_content_type(self):
        # Even without a JSON content-type, a body that parses as a JSON object
        # with an API-level error code must not be returned as audio.
        response = FakeResponse(
            status=200,
            body=b'{"code": 500, "message": "tts exploded"}',
            content_type="application/octet-stream",
        )
        transport = FakeTransport([response])
        client = make_client(transport)

        with self.assertRaises(LinkAIError) as ctx:
            await client.synthesize("hello")
        self.assertIn("tts exploded", str(ctx.exception))

    async def test_synthesize_still_returns_binary_audio(self):
        # Sanity check: real audio bytes (not JSON) are returned unchanged.
        audio_bytes = b"\xff\xfb\x90\x00BINARYAUDIO"
        response = FakeResponse(
            status=200,
            body=audio_bytes,
            content_type="audio/mpeg",
        )
        transport = FakeTransport([response])
        client = make_client(transport)

        result = await client.synthesize("hello")
        self.assertEqual(result, audio_bytes)


if __name__ == "__main__":
    unittest.main()
