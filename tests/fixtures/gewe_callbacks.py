"""Shared GeWe callback fixtures for normalization and inbound-media tests.

Samples are derived from real GeWe v1/v2 callback shapes documented in
``dow/channel/gewechat/gewechat_message.py`` and the GeWe HTTP callback
spec.  They intentionally cover:

* v1 (numeric ``MsgType``) and v2 (named ``MsgType``) callbacks
* private and group text, group @, image XML, voice XML, voice ImgBuf
* appmsg type 6 (file) and type 5 (link)
* system messages (10002)
* 64-bit ``NewMsgId`` values that overflow a signed 32-bit int
* bot-self group events
"""

from __future__ import annotations

import copy

APP_ID = "wx_test_appid"
BOT_WXID = "wxid_bot"
FRIEND_WXID = "wxid_friend"
GROUP_WXID = "12345@chatroom"
SENDER_WXID = "wxid_sender"


def _v1_envelope(data):
    return {
        "TypeName": "AddMsg",
        "Appid": APP_ID,
        "Wxid": BOT_WXID,
        "Data": data,
    }


def _v2_envelope(data):
    return {
        "appId": APP_ID,
        "wxid": BOT_WXID,
        "data": data,
    }


# ---------------------------------------------------------------------------
# Text messages
# ---------------------------------------------------------------------------

V1_PRIVATE_TEXT = _v1_envelope({
    "MsgId": 100001,
    "NewMsgId": 5894648508580188926,
    "FromUserName": {"string": FRIEND_WXID},
    "ToUserName": {"string": BOT_WXID},
    "MsgType": 1,
    "Content": {"string": "hello bot"},
    "Status": 3,
    "ImgStatus": 1,
    "ImgBuf": {"iLen": 0},
    "CreateTime": 1733410112,
    "MsgSource": "<msgsource></msgsource>",
    "PushContent": "hello bot",
    "MsgSeq": 773900156,
})

V1_GROUP_TEXT = _v1_envelope({
    "MsgId": 100002,
    "NewMsgId": 8449132831264840264,
    "FromUserName": {"string": GROUP_WXID},
    "ToUserName": {"string": BOT_WXID},
    "MsgType": 1,
    "Content": {"string": f"{SENDER_WXID}:\nhello group"},
    "Status": 3,
    "ImgStatus": 1,
    "ImgBuf": {"iLen": 0},
    "CreateTime": 1733447040,
    "MsgSource": "<msgsource><atuserlist></atuserlist></msgsource>",
    "PushContent": "sender: hello group",
    "MsgSeq": 773900177,
})

V1_GROUP_AT_TEXT = _v1_envelope({
    "MsgId": 100003,
    "NewMsgId": 8449132831264840265,
    "FromUserName": {"string": GROUP_WXID},
    "ToUserName": {"string": BOT_WXID},
    "MsgType": 1,
    "Content": {"string": f"{SENDER_WXID}:\n@bot hello"},
    "Status": 3,
    "ImgStatus": 1,
    "ImgBuf": {"iLen": 0},
    "CreateTime": 1733447050,
    "MsgSource": (
        "<msgsource>\n\t<atuserlist><![CDATA[,wxid_bot]]></atuserlist>\n"
        "\t<pua>1</pua>\n</msgsource>\n"
    ),
    "PushContent": "sender 在群聊中@了你",
    "MsgSeq": 773900178,
})

V2_PRIVATE_TEXT = _v2_envelope({
    "msgId": 200001,
    "newMsgId": 5894648508580188927,
    "fromUser": {"string": FRIEND_WXID},
    "toUser": {"string": BOT_WXID},
    "msgType": "TEXT",
    "content": {"string": "v2 hello"},
    "createTime": 1733410200,
    "msgSource": "<msgsource></msgsource>",
})

V2_GROUP_TEXT = _v2_envelope({
    "msgId": 200002,
    "newMsgId": 8449132831264840266,
    "fromUser": {"string": SENDER_WXID},
    "toUser": {"string": BOT_WXID},
    "fromGroup": GROUP_WXID,
    "msgType": "TEXT",
    "content": {"string": "v2 group hello"},
    "createTime": 1733447060,
    "msgSource": "<msgsource></msgsource>",
})

# v2 group text where Content already has the sender prefix (no double-prefix).
V2_GROUP_TEXT_ALREADY_PREFIXED = _v2_envelope({
    "msgId": 200004,
    "newMsgId": 8449132831264840268,
    "fromUser": {"string": SENDER_WXID},
    "toUser": {"string": BOT_WXID},
    "fromGroup": GROUP_WXID,
    "msgType": "TEXT",
    "content": {"string": f"{SENDER_WXID}:\nalready prefixed hello"},
    "createTime": 1733447080,
    "msgSource": "<msgsource></msgsource>",
})

# v2 group image where Content already has the sender prefix before XML.
V2_GROUP_IMAGE_ALREADY_PREFIXED = _v2_envelope({
    "msgId": 200005,
    "newMsgId": 8449132831264840269,
    "fromUser": {"string": SENDER_WXID},
    "toUser": {"string": BOT_WXID},
    "fromGroup": GROUP_WXID,
    "msgType": "IMAGE",
    "content": {"string": f"{SENDER_WXID}:\n<msg><img aeskey='k' cdnmidimgurl='u' length='100'/></msg>"},
    "createTime": 1733447090,
    "msgSource": "<msgsource></msgsource>",
})

# v2 group voice where Content already has the sender prefix before XML.
V2_GROUP_VOICE_ALREADY_PREFIXED = _v2_envelope({
    "msgId": 200006,
    "newMsgId": 8449132831264840270,
    "fromUser": {"string": SENDER_WXID},
    "toUser": {"string": BOT_WXID},
    "fromGroup": GROUP_WXID,
    "msgType": "VOICE",
    "content": {"string": f"{SENDER_WXID}:\n<msg><voicemsg voiceurl='u' length='100'/></msg>"},
    "createTime": 1733447100,
    "msgSource": "<msgsource></msgsource>",
})

# v2 group file where Content already has the sender prefix before XML.
V2_GROUP_FILE_ALREADY_PREFIXED = _v2_envelope({
    "msgId": 200007,
    "newMsgId": 8449132831264840271,
    "fromUser": {"string": SENDER_WXID},
    "toUser": {"string": BOT_WXID},
    "fromGroup": GROUP_WXID,
    "msgType": "APP",
    "content": {"string": f"{SENDER_WXID}:\n<msg><appmsg><title>report.pdf</title><type>6</type><appattach><attachid>@cdn_abc</attachid><fileext>pdf</fileext></appattach></appmsg></msg>"},
    "createTime": 1733447110,
    "msgSource": "<msgsource></msgsource>",
})

# v2 group link where Content already has the sender prefix before XML.
V2_GROUP_LINK_ALREADY_PREFIXED = _v2_envelope({
    "msgId": 200008,
    "newMsgId": 8449132831264840272,
    "fromUser": {"string": SENDER_WXID},
    "toUser": {"string": BOT_WXID},
    "fromGroup": GROUP_WXID,
    "msgType": "LINK",
    "content": {"string": f"{SENDER_WXID}:\n<msg><appmsg><title>Article</title><type>5</type><url>https://example.com</url></appmsg></msg>"},
    "createTime": 1733447120,
    "msgSource": "<msgsource></msgsource>",
})

# Bot-self group event: fromUser is the bot itself, fromGroup is the chatroom.
V2_BOT_SELF_GROUP_TEXT = _v2_envelope({
    "msgId": 200003,
    "newMsgId": 8449132831264840267,
    "fromUser": {"string": BOT_WXID},
    "toUser": {"string": BOT_WXID},
    "fromGroup": GROUP_WXID,
    "isSelf": True,
    "msgType": "TEXT",
    "content": {"string": "self message"},
    "createTime": 1733447070,
    "msgSource": "<msgsource></msgsource>",
})

# ---------------------------------------------------------------------------
# Image message (XML content)
# ---------------------------------------------------------------------------

_IMAGE_XML = (
    '<?xml version="1.0"?>\n'
    '<msg>\n\t<img aeskey="abcdef0123456789" encryver="1" '
    'cdnthumbaeskey="thumbkey" cdnthumburl="https://cdn.example.com/thumb" '
    'cdnthumblength="5120" cdnthumbheight="120" cdnthumbwidth="120" '
    'cdnmidheight="0" cdnmidwidth="0" cdnhdheight="0" cdnhdwidth="0" '
    'cdnmidimgurl="https://cdn.example.com/mid" length="102400" '
    'cdnbigimgurl="https://cdn.example.com/big" hdlength="204800" '
    'md5="deadbeefcafebabe" hevc_mid_size="0" />\n'
    '\t<platformSignature></platformSignature>\n'
    '\t<imgdatahash></imgdatahash>\n'
    '\t<ImgSource><raw></raw></ImgSource>\n'
    '</msg>'
)

V1_IMAGE = _v1_envelope({
    "MsgId": 300001,
    "NewMsgId": 5894648508580188928,
    "FromUserName": {"string": FRIEND_WXID},
    "ToUserName": {"string": BOT_WXID},
    "MsgType": 3,
    "Content": {"string": _IMAGE_XML},
    "Status": 3,
    "ImgStatus": 2,
    "ImgBuf": {"iLen": 0},
    "CreateTime": 1733410300,
    "MsgSource": "<msgsource></msgsource>",
    "PushContent": "[图片]",
    "MsgSeq": 773900200,
})

V2_IMAGE = _v2_envelope({
    "msgId": 300002,
    "newMsgId": 5894648508580188929,
    "fromUser": {"string": FRIEND_WXID},
    "toUser": {"string": BOT_WXID},
    "msgType": "IMAGE",
    "content": {"string": _IMAGE_XML},
    "createTime": 1733410310,
    "msgSource": "<msgsource></msgsource>",
})

# ---------------------------------------------------------------------------
# Voice messages
# ---------------------------------------------------------------------------

_VOICE_XML = (
    '<?xml version="1.0"?>\n'
    '<msg><voicemsg endflag="1" cancelflag="0" forwardflag="0" '
    'voiceformat="4" voicelength="2340" length="4567" '
    'bufid="6543210987654321" '
    'clientmsgid="abc123" '
    'voiceurl="https://cdn.example.com/voice" '
    'aeskey="voiceaeskey" /></msg>'
)

V1_VOICE_XML = _v1_envelope({
    "MsgId": 400001,
    "NewMsgId": 5894648508580188930,
    "FromUserName": {"string": FRIEND_WXID},
    "ToUserName": {"string": BOT_WXID},
    "MsgType": 34,
    "Content": {"string": _VOICE_XML},
    "Status": 3,
    "ImgStatus": 1,
    "ImgBuf": {"iLen": 0},
    "CreateTime": 1733410400,
    "MsgSource": "<msgsource></msgsource>",
    "PushContent": "[语音]",
    "MsgSeq": 773900300,
})

V1_VOICE_IMGBUF = _v1_envelope({
    "MsgId": 400002,
    "NewMsgId": 5894648508580188931,
    "FromUserName": {"string": FRIEND_WXID},
    "ToUserName": {"string": BOT_WXID},
    "MsgType": 34,
    "Content": {"string": _VOICE_XML},
    "Status": 3,
    "ImgStatus": 1,
    "ImgBuf": {"iLen": 100, "buffer": "U0lMS19WQV9CQVNFNjQ="},
    "CreateTime": 1733410410,
    "MsgSource": "<msgsource></msgsource>",
    "PushContent": "[语音]",
    "MsgSeq": 773900301,
})

V2_VOICE = _v2_envelope({
    "msgId": 400003,
    "newMsgId": 5894648508580188932,
    "fromUser": {"string": FRIEND_WXID},
    "toUser": {"string": BOT_WXID},
    "msgType": "VOICE",
    "content": {"string": _VOICE_XML},
    "createTime": 1733410420,
    "msgSource": "<msgsource></msgsource>",
})

# ---------------------------------------------------------------------------
# App messages: file (type 6) and link (type 5)
# ---------------------------------------------------------------------------

_FILE_XML = (
    '<?xml version="1.0"?>\n'
    '<msg>\n\t<appmsg appid="" sdkver="0">\n'
    '\t\t<title>report.pdf</title>\n'
    '\t\t<des></des>\n'
    '\t\t<action></action>\n'
    '\t\t<type>6</type>\n'
    '\t\t<showtype>0</showtype>\n'
    '\t\t<soundtype>0</soundtype>\n'
    '\t\t<content></content>\n'
    '\t\t<url></url>\n'
    '\t\t<appattach>\n'
    '\t\t\t<totallen>123456</totallen>\n'
    '\t\t\t<attachid>@cdn_abc123attachid</attachid>\n'
    '\t\t\t<emoticonmd5></emoticonmd5>\n'
    '\t\t\t<fileext>pdf</fileext>\n'
    '\t\t\t<aeskey>fileaeskey0123456</aeskey>\n'
    '\t\t\t<cdnattachurl>https://cdn.example.com/attach</cdnattachurl>\n'
    '\t\t\t<encryver>1</encryver>\n'
    '\t\t\t<overwrite_newmsgid>0</overwrite_newmsgid>\n'
    '\t\t</appattach>\n'
    '\t\t<md5>filemd5deadbeef</md5>\n'
    '\t</appmsg>\n'
    '</msg>'
)

V1_FILE = _v1_envelope({
    "MsgId": 500001,
    "NewMsgId": 5894648508580188933,
    "FromUserName": {"string": FRIEND_WXID},
    "ToUserName": {"string": BOT_WXID},
    "MsgType": 49,
    "Content": {"string": _FILE_XML},
    "Status": 3,
    "ImgStatus": 1,
    "ImgBuf": {"iLen": 0},
    "CreateTime": 1733410500,
    "MsgSource": "<msgsource></msgsource>",
    "PushContent": "[文件] report.pdf",
    "MsgSeq": 773900400,
})

V2_FILE = _v2_envelope({
    "msgId": 500002,
    "newMsgId": 5894648508580188934,
    "fromUser": {"string": FRIEND_WXID},
    "toUser": {"string": BOT_WXID},
    "msgType": "APP",
    "content": {"string": _FILE_XML},
    "createTime": 1733410510,
    "msgSource": "<msgsource></msgsource>",
})

_LINK_XML = (
    '<?xml version="1.0"?>\n'
    '<msg>\n\t<appmsg appid="" sdkver="0">\n'
    '\t\t<title>Example Article</title>\n'
    '\t\t<des>A short description</des>\n'
    '\t\t<action>view</action>\n'
    '\t\t<type>5</type>\n'
    '\t\t<showtype>0</showtype>\n'
    '\t\t<url>https://example.com/article</url>\n'
    '\t\t<thumburl>https://cdn.example.com/thumb.png</thumburl>\n'
    '\t</appmsg>\n'
    '</msg>'
)

V1_LINK = _v1_envelope({
    "MsgId": 500003,
    "NewMsgId": 5894648508580188935,
    "FromUserName": {"string": FRIEND_WXID},
    "ToUserName": {"string": BOT_WXID},
    "MsgType": 49,
    "Content": {"string": _LINK_XML},
    "Status": 3,
    "ImgStatus": 1,
    "ImgBuf": {"iLen": 0},
    "CreateTime": 1733410520,
    "MsgSource": "<msgsource></msgsource>",
    "PushContent": "[链接] Example Article",
    "MsgSeq": 773900401,
})

V2_LINK = _v2_envelope({
    "msgId": 500004,
    "newMsgId": 5894648508580188936,
    "fromUser": {"string": FRIEND_WXID},
    "toUser": {"string": BOT_WXID},
    "msgType": "LINK",
    "content": {"string": _LINK_XML},
    "createTime": 1733410530,
    "msgSource": "<msgsource></msgsource>",
})

# ---------------------------------------------------------------------------
# System message (10002)
# ---------------------------------------------------------------------------

V1_SYSTEM = _v1_envelope({
    "MsgId": 600001,
    "NewMsgId": 5894648508580188937,
    "FromUserName": {"string": GROUP_WXID},
    "ToUserName": {"string": BOT_WXID},
    "MsgType": 10002,
    "Content": {"string": f"{GROUP_WXID}:\n<sysmsg type=\"sysmsgtemplate\">...</sysmsg>"},
    "Status": 4,
    "ImgStatus": 1,
    "ImgBuf": {"iLen": 0},
    "CreateTime": 1733410600,
    "MsgSource": "<msgsource></msgsource>",
    "PushContent": "",
    "MsgSeq": 773900500,
})

V2_SYSTEM = _v2_envelope({
    "msgId": 600002,
    "newMsgId": 5894648508580188938,
    "fromUser": {"string": GROUP_WXID},
    "toUser": {"string": BOT_WXID},
    "msgType": 10002,
    "content": {"string": "<sysmsg type=\"pat\">...</sysmsg>"},
    "createTime": 1733410610,
    "msgSource": "<msgsource></msgsource>",
})

# ---------------------------------------------------------------------------
# Video and emoji (named kinds)
# ---------------------------------------------------------------------------

V2_VIDEO = _v2_envelope({
    "msgId": 700001,
    "newMsgId": 5894648508580188939,
    "fromUser": {"string": FRIEND_WXID},
    "toUser": {"string": BOT_WXID},
    "msgType": "VIDEO",
    "content": {"string": "<msg><videomsg /></msg>"},
    "createTime": 1733410700,
    "msgSource": "<msgsource></msgsource>",
})

V2_EMOJI = _v2_envelope({
    "msgId": 700002,
    "newMsgId": 5894648508580188940,
    "fromUser": {"string": FRIEND_WXID},
    "toUser": {"string": BOT_WXID},
    "msgType": "EMOJI",
    "content": {"string": "<msg><emoji md5=\"abc\" /></msg>"},
    "createTime": 1733410710,
    "msgSource": "<msgsource></msgsource>",
})

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def clone(event):
    """Return a deep copy so tests can mutate without affecting others."""
    return copy.deepcopy(event)


def with_wrong_app_id(event):
    ev = clone(event)
    if "Appid" in ev:
        ev["Appid"] = "wx_wrong"
    else:
        ev["appId"] = "wx_wrong"
    return ev


ALL_VALID = [
    V1_PRIVATE_TEXT,
    V1_GROUP_TEXT,
    V1_GROUP_AT_TEXT,
    V2_PRIVATE_TEXT,
    V2_GROUP_TEXT,
    V2_GROUP_TEXT_ALREADY_PREFIXED,
    V2_GROUP_IMAGE_ALREADY_PREFIXED,
    V2_GROUP_VOICE_ALREADY_PREFIXED,
    V2_GROUP_FILE_ALREADY_PREFIXED,
    V2_GROUP_LINK_ALREADY_PREFIXED,
    V2_BOT_SELF_GROUP_TEXT,
    V1_IMAGE,
    V2_IMAGE,
    V1_VOICE_XML,
    V1_VOICE_IMGBUF,
    V2_VOICE,
    V1_FILE,
    V2_FILE,
    V1_LINK,
    V2_LINK,
    V1_SYSTEM,
    V2_SYSTEM,
    V2_VIDEO,
    V2_EMOJI,
]
