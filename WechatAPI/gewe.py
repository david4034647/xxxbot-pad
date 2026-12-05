import asyncio
import json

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

    async def consume(self, xybot):
        while True:
            with connect() as db:
                row = db.execute("""
                    SELECT inbox.id, payload FROM inbox LEFT JOIN failures USING (id)
                    WHERE payload IS NOT NULL AND COALESCE(attempts, 0) < 3
                    ORDER BY COALESCE(attempts, 0), inbox.id LIMIT 1
                """).fetchone()
            if not row:
                await asyncio.sleep(0.5)
                continue
            try:
                await xybot.process_message(json.loads(row[1]))
            except Exception:
                with connect() as db:
                    db.execute("INSERT INTO failures VALUES (?, 1) ON CONFLICT(id) DO UPDATE SET attempts=attempts+1", (row[0],))
                logger.exception("Could not process GeWe callback {}", row[0])
                await asyncio.sleep(3)
                continue
            with connect() as db:
                db.execute("UPDATE inbox SET payload=NULL WHERE id=?", (row[0],))
                db.execute("DELETE FROM failures WHERE id=?", (row[0],))
