import asyncio
import json

import aiohttp
from loguru import logger

from deploy.gewe.inbox import connect, secret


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
