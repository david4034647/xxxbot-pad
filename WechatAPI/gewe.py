import asyncio
import base64
import json
import re
import xml.etree.ElementTree as ET

import aiohttp
from loguru import logger

from deploy.gewe.inbox import connect, secret


def _validate_recipient(wxid):
    if not isinstance(wxid, str) or not wxid.strip():
        raise ValueError("recipient wxid must be a nonempty string")


def _validate_http_url(url, *, field):
    """Validate that ``url`` is an HTTP(S) URL string with a nonempty host.

    Error messages intentionally avoid echoing the URL so that signed
    query-string credentials are not leaked into logs or exception text.
    """
    if not isinstance(url, str) or not url:
        raise ValueError(f"{field} must be a nonempty HTTP(S) URL string")
    lowered = url.lower()
    if not (lowered.startswith("http://") or lowered.startswith("https://")):
        raise ValueError(f"{field} must be an HTTP(S) URL")
    # Strip scheme and require a nonempty host before any '/', '?', or '#'.
    if lowered.startswith("https://"):
        rest = url[len("https://"):]
    else:
        rest = url[len("http://"):]
    host = rest.split("/", 1)[0].split("?", 1)[0].split("#", 1)[0]
    if not host:
        raise ValueError(f"{field} must include a host")


def _validate_voice_duration(duration):
    # bool is a subclass of int; reject it explicitly.
    if isinstance(duration, bool) or not isinstance(duration, int):
        raise ValueError("voice_duration must be an integer number of milliseconds")
    if duration < 0:
        raise ValueError("voice_duration must be nonnegative")


class GeWeClient:
    """GeWe client — SaaS (api.geweapi.com) or self-hosted, per /run/gewe/base_url."""
    protocol = "gewe"

    @property
    def base_url(self):
        try:
            return secret("base_url").rstrip("/")
        except OSError:
            return "https://api.geweapi.com/gewe/v2/api"

    async def request(self, route, **params):
        body = {"appId": secret("app_id"), **params}
        headers = {"X-GEWE-TOKEN": secret("token")}
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
            async with session.post(self.base_url + route, json=body, headers=headers) as resp:
                resp.raise_for_status()
                result = await resp.json(content_type=None)
        if result.get("ret") != 200:
            raise RuntimeError(f"GeWe {route} returned {result.get('ret')}")
        return result.get("data")

    async def open(self):
        if not await self.is_logged_in():
            raise RuntimeError("GeWe node is offline")
        profile = await self.request("/personal/getProfile")
        self.wxid = profile["wxid"]
        self.nickname = profile["nickName"]
        self.alias = profile.get("alias", "")
        self.phone = profile.get("mobile", "")

    async def is_logged_in(self, wxid=None):
        return await self.request("/login/checkOnline") is True

    async def send_text_message(self, wxid, content, at=""):
        result = await self.request("/message/postText", toWxid=wxid, content=content,
                                    ats=",".join(at) if isinstance(at, list) else at or "")
        return result["msgId"], result["createTime"], result["newMsgId"]

    async def send_at_message(self, wxid, content, at):
        return await self.send_text_message(wxid, content, at)

    async def send_image_message(self, wxid, image):
        """Send an image message.

        ``image`` must be an HTTP(S) URL string.  Returns the ``data``
        dict from the GeWe API (typically ``msgId``/``createTime``/
        ``newMsgId``).
        """
        _validate_recipient(wxid)
        _validate_http_url(image, field="image")
        return await self.request("/message/postImage", toWxid=wxid, imgUrl=image)

    async def send_file_message(self, wxid, file_url, file_name):
        """Send a file attachment by URL.  Returns the API ``data`` dict."""
        _validate_recipient(wxid)
        _validate_http_url(file_url, field="file_url")
        if not isinstance(file_name, str) or not file_name:
            raise ValueError("file_name must be a nonempty string")
        return await self.request(
            "/message/postFile", toWxid=wxid, fileUrl=file_url, fileName=file_name
        )

    async def send_voice_message(self, wxid, voice_url, voice_duration):
        """Send a voice message.  ``voice_duration`` is integer milliseconds."""
        _validate_recipient(wxid)
        _validate_http_url(voice_url, field="voice_url")
        _validate_voice_duration(voice_duration)
        return await self.request(
            "/message/postVoice",
            toWxid=wxid,
            voiceUrl=voice_url,
            voiceDuration=voice_duration,
        )

    async def send_link_message(self, wxid, url, title="", description="", thumb_url=""):
        """Send a link/card message.  Returns the API ``data`` dict."""
        _validate_recipient(wxid)
        _validate_http_url(url, field="url")
        if thumb_url:
            _validate_http_url(thumb_url, field="thumb_url")
        return await self.request(
            "/message/postLink",
            toWxid=wxid,
            title=title or "",
            desc=description or "",
            linkUrl=url,
            thumbUrl=thumb_url or "",
        )

    # ------------------------------------------------------------------
    # Inbound media download helpers
    # ------------------------------------------------------------------

    @property
    def _download_base(self):
        """Optional base URL for resolving relative download paths."""
        try:
            return secret("download_url").rstrip("/")
        except OSError:
            return ""

    @staticmethod
    def _resolve_url(file_url, base=""):
        """Resolve *file_url* against *base* when it is relative."""
        if file_url.startswith("http://") or file_url.startswith("https://"):
            return file_url
        if base:
            return base + "/" + file_url.lstrip("/")
        return file_url

    async def _http_download(self, url, *, timeout=30, max_size=50 * 1024 * 1024):
        """Download bytes from *url* with explicit timeout and size limit.

        Rejects responses whose Content-Length exceeds *max_size* before
        reading the body.  When Content-Length is absent, streams at most
        *max_size* + 1 bytes to detect oversize payloads.
        """
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=timeout)) as session:
            async with session.get(url) as resp:
                resp.raise_for_status()
                # Reject oversize Content-Length before reading body.
                cl = resp.headers.get("Content-Length")
                if cl is not None:
                    try:
                        if int(cl) > max_size:
                            raise ValueError(
                                f"Content-Length {cl} exceeds {max_size} bytes"
                            )
                    except (TypeError, ValueError) as exc:
                        if "exceeds" in str(exc):
                            raise
                        # Non-numeric Content-Length: fall through to streamed read.
                # Stream at most max_size + 1 bytes.
                chunks = []
                downloaded = 0
                async for chunk in resp.content.iter_any():
                    chunks.append(chunk)
                    downloaded += len(chunk)
                    if downloaded > max_size:
                        raise ValueError(
                            f"Downloaded content exceeds {max_size} bytes"
                        )
                data = b"".join(chunks)
        if not data:
            raise ValueError("Downloaded content is empty")
        return data

    @staticmethod
    def _extract_xml(message):
        """Return the raw XML string from a normalized message."""
        content = message.get("Content", {})
        if isinstance(content, dict):
            xml = content.get("string", "")
        else:
            xml = str(content) if content else ""
        idx = xml.find("<")
        if idx > 0:
            xml = xml[idx:]
        return xml

    @staticmethod
    def _require_dict(data, *, context="API response"):
        """Validate that *data* is a dict, raising ValueError if not."""
        if not isinstance(data, dict):
            raise ValueError(f"{context} must be a dict, got {type(data).__name__}")
        return data

    async def download_image_message(self, message):
        """Download image bytes for a GeWe image message.

        Tries HD (type=1) first, falls back to normal (type=2).
        Returns actual image bytes.
        """
        xml = self._extract_xml(message)
        if not xml:
            raise ValueError("Image message has no XML content")

        data = None
        try:
            data = await self.request("/message/downloadImage", xml=xml, type=1)
        except Exception:
            logger.debug("HD image download failed, trying normal quality")
        if not isinstance(data, dict) or not data.get("fileUrl"):
            try:
                data = await self.request("/message/downloadImage", xml=xml, type=2)
            except Exception as exc:
                raise RuntimeError("Image download failed for both HD and normal") from exc
        self._require_dict(data, context="Image download response")
        if not data.get("fileUrl"):
            raise RuntimeError("Image download returned no fileUrl")

        url = self._resolve_url(data["fileUrl"], self._download_base)
        return await self._http_download(url)

    async def download_voice_message(self, message):
        """Download voice bytes for a GeWe voice message.

        Supports direct ImgBuf bytes when available; otherwise calls
        the GeWe downloadVoice API.
        Returns actual audio bytes (silk format).
        """
        # Try direct ImgBuf first (common in private chats)
        img_buf = message.get("ImgBuf", {})
        if isinstance(img_buf, dict):
            buf = img_buf.get("buffer", "")
            if buf:
                try:
                    return base64.b64decode(buf)
                except Exception:
                    pass  # fall through to API download

        xml = self._extract_xml(message)
        if not xml:
            raise ValueError("Voice message has no XML content")
        msg_id = message.get("NewMsgId") or message.get("MsgId", "")
        data = await self.request("/message/downloadVoice", xml=xml, msgId=str(msg_id))
        self._require_dict(data, context="Voice download response")
        if not data.get("fileUrl"):
            raise RuntimeError("Voice download returned no fileUrl")
        url = self._resolve_url(data["fileUrl"], self._download_base)
        return await self._http_download(url)

    async def download_video_message(self, message):
        """Download video bytes for a GeWe video message (msg_type 43)."""
        xml = self._extract_xml(message)
        if not xml:
            raise ValueError("Video message has no XML content")
        msg_id = message.get("NewMsgId") or message.get("MsgId", "")
        data = await self.request("/message/downloadVideo", xml=xml, msgId=str(msg_id))
        self._require_dict(data, context="Video download response")
        if not data.get("fileUrl"):
            raise RuntimeError("Video download returned no fileUrl")
        url = self._resolve_url(data["fileUrl"], self._download_base)
        return await self._http_download(url)

    async def download_file_message(self, message):
        """Download file attachment for a GeWe appmsg type-6 message.

        Returns a dict with ``content`` (bytes), ``filename`` (safe str),
        ``extension``, and ``mime_type``.
        """
        xml = self._extract_xml(message)
        if not xml:
            raise ValueError("File message has no XML content")

        try:
            root = ET.fromstring(xml)
            appmsg = root.find("appmsg")
            title = appmsg.find("title").text or "file"
            appattach = appmsg.find("appattach")
            attach_id = appattach.find("attachid").text or ""
            attach_id = attach_id[len("@cdn_"):] if attach_id.startswith("@cdn_") else attach_id
            aes_key = appattach.find("aeskey").text or ""
            total_len = int(appattach.find("totallen").text or "0")
            file_ext = appattach.find("fileext").text or ""
        except Exception as exc:
            raise ValueError("Cannot parse file message XML") from exc

        # Sanitize filename: strip path separators, traversal, control chars,
        # and truncate overlong UTF-8 names while preserving the extension.
        safe_name = re.sub(r'[/\\]', '_', title)
        safe_name = re.sub(r'\.\.', '_', safe_name)
        # Strip control characters (0x00-0x1F, 0x7F).
        safe_name = re.sub(r'[\x00-\x1f\x7f]', '', safe_name).strip()
        if not safe_name:
            safe_name = f"file.{file_ext}" if file_ext else "file"
        # Truncate to 255 bytes UTF-8, preserving extension.
        ext_suffix = f".{file_ext}" if file_ext else ""
        max_bytes = 255
        encoded = safe_name.encode("utf-8")
        if len(encoded) > max_bytes:
            ext_bytes = ext_suffix.encode("utf-8")
            stem_budget = max_bytes - len(ext_bytes)
            if stem_budget < 1:
                stem_budget = max_bytes
                ext_suffix = ""
                ext_bytes = b""
            # Truncate stem without splitting multibyte chars.
            stem = safe_name[:len(safe_name) - len(ext_suffix)] if ext_suffix and safe_name.endswith(ext_suffix) else safe_name
            stem_encoded = stem.encode("utf-8")
            if len(stem_encoded) > stem_budget:
                stem_encoded = stem_encoded[:stem_budget]
                # Back off to avoid splitting a multibyte character.
                while stem_encoded and (stem_encoded[-1] & 0xC0) == 0x80:
                    stem_encoded = stem_encoded[:-1]
                # Also check if we're mid-character (lead byte without continuation).
                if stem_encoded:
                    last = stem_encoded[-1]
                    if last >= 0xC0:
                        # Lead byte of a multibyte char that got truncated.
                        stem_encoded = stem_encoded[:-1]
                stem = stem_encoded.decode("utf-8", errors="ignore")
            safe_name = stem + ext_suffix

        data = await self.request(
            "/message/downloadCdn",
            aesKey=aes_key,
            fileId=attach_id,
            totalSize=total_len,
            type=5,
            suffix=file_ext,
        )
        self._require_dict(data, context="File download response")
        if not data.get("fileUrl"):
            raise RuntimeError("File download returned no fileUrl")
        url = self._resolve_url(data["fileUrl"], self._download_base)
        content = await self._http_download(url)

        mime_map = {
            "pdf": "application/pdf",
            "doc": "application/msword",
            "docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            "xls": "application/vnd.ms-excel",
            "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            "ppt": "application/vnd.ms-powerpoint",
            "pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
            "txt": "text/plain",
            "zip": "application/zip",
            "rar": "application/x-rar-compressed",
            "7z": "application/x-7z-compressed",
            "mp3": "audio/mpeg",
            "mp4": "video/mp4",
            "jpg": "image/jpeg",
            "jpeg": "image/jpeg",
            "png": "image/png",
            "gif": "image/gif",
        }
        return {
            "content": content,
            "filename": safe_name,
            "extension": file_ext,
            "mime_type": mime_map.get(file_ext.lower(), "application/octet-stream"),
        }

    async def get_contract_list(self, wx_seq=0, chatroom_seq=0):
        result = await self.request("/contacts/fetchContactsList")
        usernames = result.get("friends", []) + result.get("chatrooms", [])
        return {"ContactUsernameList": usernames, "CurrentWxcontactSeq": 0, "CurrentChatroomContactSeq": 0}

    async def get_contract_detail(self, wxid):
        records = await self.request("/contacts/getDetailInfo", wxids=[wxid] if isinstance(wxid, str) else wxid)
        return [{**item, "UserName": item.get("userName"), "NickName": item.get("nickName"),
                 "BigHeadImgUrl": item.get("bigHeadImgUrl"), "SmallHeadImgUrl": item.get("smallHeadImgUrl")}
                for item in records]

    async def get_chatroom_member_list(self, wxid):
        result = await self.request("/group/getChatroomMemberList", chatroomId=wxid)
        return [{**member, "nickname": member.get("nickName", member.get("wxid", ""))}
                for member in result["memberList"]]

    async def consume(self, xybot, *, max_workers=8):
        """Consume inbox messages with bounded concurrency.

        Up to *max_workers* messages are processed concurrently so that a
        slow message for one user/group does not block others.  Each task
        independently retries/marks failures and clears payload only after
        successful processing.  On cancellation, unacknowledged payloads
        remain recoverable in the inbox.
        """
        in_flight: set[int] = set()
        tasks: set[asyncio.Task] = set()

        async def _process_one(row_id: int, payload: str):
            """Process a single inbox row, then ack or mark failure."""
            try:
                await xybot.process_message(json.loads(payload))
            except Exception:
                with connect() as db:
                    db.execute(
                        "INSERT INTO failures VALUES (?, 1) ON CONFLICT(id) DO UPDATE SET attempts=attempts+1",
                        (row_id,),
                    )
                logger.exception("Could not process GeWe callback {}", row_id)
            else:
                with connect() as db:
                    db.execute("UPDATE inbox SET payload=NULL WHERE id=?", (row_id,))
                    db.execute("DELETE FROM failures WHERE id=?", (row_id,))
            finally:
                in_flight.discard(row_id)

        try:
            while True:
                # Reap completed tasks.
                done = {t for t in tasks if t.done()}
                tasks -= done

                # Fetch rows that are not already in-flight.
                with connect() as db:
                    placeholders = ",".join("?" for _ in in_flight) if in_flight else "''"
                    rows = db.execute(
                        f"""
                        SELECT inbox.id, payload FROM inbox LEFT JOIN failures USING (id)
                        WHERE payload IS NOT NULL AND COALESCE(attempts, 0) < 3
                          AND inbox.id NOT IN ({placeholders})
                        ORDER BY COALESCE(attempts, 0), inbox.id
                        LIMIT ?
                        """,
                        (*in_flight, max_workers - len(tasks)),
                    ).fetchall()

                if not rows:
                    if not tasks:
                        await asyncio.sleep(0.5)
                        continue
                    # Wait for at least one task to finish before polling again.
                    await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                    continue

                for row_id, payload in rows:
                    if len(tasks) >= max_workers:
                        break
                    in_flight.add(row_id)
                    task = asyncio.create_task(_process_one(row_id, payload))
                    tasks.add(task)

                # If we have a full worker pool, wait for at least one to finish.
                if len(tasks) >= max_workers:
                    await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            # Cancel all in-flight tasks and wait for cleanup.
            for t in tasks:
                t.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            raise
