# LinkAI GeWe Plugin and Group Archive Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Deliver a GeWe-only LinkAI plugin for application `42RTAKcw` with multimodal conversations and an independent durable asynchronous archive for whitelisted groups.

**Architecture:** The LinkAI plugin uses small async client, conversation, and media-dispatch units. GeWe media adaptation and temporary URL serving sit below the plugin. A separate receiver-time durable queue feeds a single-writer archive service and a bounded media downloader, so archive work never shares LinkAI’s request path.

**Tech Stack:** Python 3.11, asyncio, aiohttp, aiosqlite/SQLite WAL, Pillow, FFmpeg/pysilk, loguru, unittest.

**Approved spec:** `docs/superpowers/specs/2026-12-05-linkai-gewe-group-archive-design.md`

---

## File map

- Create `plugins/LinkAI/{__init__.py,main.py,client.py,conversation.py,media.py,config.toml.example,README.md}`: fixed-application plugin, separated by API, state, and media responsibilities.
- Modify `WechatAPI/gewe.py`: asynchronous media download and outbound media methods.
- Modify `deploy/gewe/inbox.py`: media-safe normalization and receiver-time archive enqueue.
- Create `deploy/gewe/{archive_config.py,archive_queue.py,media_store.py}`: whitelist cache, durable queue, and temporary media storage shared with the receiver.
- Modify `deploy/gewe/receiver.py`: authenticated temporary media GET endpoint.
- Modify `utils/xybot.py`: narrow GeWe branches around PAD-specific image/voice/file download code.
- Create `utils/group_archive/{__init__.py,repository.py,media.py,service.py}`: archive schema, content-addressed media, and worker lifecycle.
- Modify `bot_core.py`: start/stop the independent archive service for GeWe.
- Modify `main_config.toml.example`, `.gitignore`: archive example and runtime exclusions.
- Create focused tests under `tests/`; no live credentials in tests.

### Task 1: Conversation history and document state

**Files:**
- Create: `plugins/LinkAI/conversation.py`
- Create: `plugins/LinkAI/__init__.py`
- Test: `tests/test_linkai_conversation.py`

- [ ] **Step 1: Write failing tests**

Use `unittest.IsolatedAsyncioTestCase`. Cover separate private/group keys, 300-record retention, failed-turn rollback, document transitions, cache expiry, and budget packing:

```python
store = ConversationStore(max_messages=300, max_tokens=100)
for index in range(305):
    store.append_success("private:u1", {"role": "user", "content": str(index)})
self.assertEqual(len(store.history("private:u1")), 300)
self.assertEqual(store.history("private:u1")[-1]["content"], "304")

store.set_summary("private:u1", "sum-1")
self.assertTrue(store.open_document("private:u1", "file-1"))
store.exit_document("private:u1")
self.assertIsNone(store.file_id("private:u1"))
self.assertEqual(len(store.history("private:u1")), 300)
store.reset("private:u1")
self.assertEqual(store.history("private:u1"), [])
```

Token-budget tests must assert newest records are selected, chronological order is restored, and the current user message is always retained. Use a conservative `estimate_tokens` function so tests are deterministic.

- [ ] **Step 2: Run tests and confirm RED**

Run: `python3 -m unittest tests.test_linkai_conversation -v`
Expected: FAIL with `ModuleNotFoundError: plugins.LinkAI.conversation`.

- [ ] **Step 3: Implement the minimal state unit**

Implement `ConversationStore` with `history`, `request_messages`, `append_success`, `set_summary`, `open_document`, `exit_document`, `reset`, pending-media methods, and `lock(key)`. Store records in an `OrderedDict` of bounded deques; create one `asyncio.Lock` per active conversation. `request_messages` selects newest-first within budget and reverses the selection before returning.

- [ ] **Step 4: Run tests and confirm GREEN**

Run: `python3 -m unittest tests.test_linkai_conversation -v`
Expected: all conversation tests PASS.

- [ ] **Step 5: Commit**

```bash
git add plugins/LinkAI tests/test_linkai_conversation.py
git commit -m "Add LinkAI conversation state"
```

### Task 2: Async LinkAI API client

**Files:**
- Create: `plugins/LinkAI/client.py`
- Test: `tests/test_linkai_client.py`

- [ ] **Step 1: Write failing client contract tests**

Use an injectable async transport function rather than patching global aiohttp internals. Test exact bodies and parsed results:

```python
async def transport(method, path, **kwargs):
    self.assertEqual(path, "/v1/chat/completions")
    self.assertEqual(kwargs["json"]["app_code"], "42RTAKcw")
    return 200, {"choices": [{"message": {"role": "assistant", "content": "你好"}}]}
client = LinkAIClient("key", app_code="42RTAKcw", transport=transport)
result = await client.chat([{"role": "user", "content": "hi"}])
self.assertEqual(result.text, "你好")
```

Add tests for summary file/URL, summary chat `file_id`, transcription, speech bytes, `img_urls`, malformed success payloads, timeout/network retry, 5xx retry, and no retry for 401/402/403/406/409/429. Define a safe `LinkAIError(status, message)` whose string never includes the API key.

- [ ] **Step 2: Run tests and confirm RED**

Run: `python3 -m unittest tests.test_linkai_client -v`
Expected: FAIL because `plugins.LinkAI.client` is absent.

- [ ] **Step 3: Implement the client**

Provide this public surface:

```python
@dataclass
class ChatResult:
    text: str
    image_urls: list[str]
    raw: dict

class LinkAIClient:
    async def chat(self, messages, file_id=None) -> ChatResult: ...
    async def summarize_file(self, content, filename, app_code=None) -> dict: ...
    async def summarize_url(self, url) -> dict: ...
    async def open_summary_chat(self, summary_id) -> dict: ...
    async def transcribe(self, content, filename="voice.mp3") -> str: ...
    async def synthesize(self, text) -> bytes: ...
```

Use `aiohttp.ClientTimeout`, explicit response-size checks, and limited exponential backoff only for network/5xx failures. The default transport builds multipart forms for file/audio APIs and JSON for the others. Validate `choices[0].message.content` before constructing `ChatResult`.

- [ ] **Step 4: Run tests and confirm GREEN**

Run: `python3 -m unittest tests.test_linkai_client -v`
Expected: all client tests PASS.

- [ ] **Step 5: Commit**

```bash
git add plugins/LinkAI/client.py tests/test_linkai_client.py
git commit -m "Add async LinkAI API client"
```

### Task 3: GeWe outbound media and temporary URL store

**Files:**
- Modify: `WechatAPI/gewe.py`
- Create: `deploy/gewe/media_store.py`
- Modify: `deploy/gewe/receiver.py`
- Test: `tests/test_gewe_media_server.py`
- Test: `tests/test_gewe_client.py`

- [ ] **Step 1: Write failing tests**

Fake `GeWeClient.request` and assert these calls:

```python
await client.send_image_message("room", "https://cdn/img.png")
self.assertEqual(client.last_route, "/message/postImage")
self.assertEqual(client.last_params["imgUrl"], "https://cdn/img.png")
```

Also cover `send_file_message`, `send_voice_message`, and `send_link_message`. For `TemporaryMediaStore`, test random URLs, byte round-trip, MIME/name metadata, TTL expiry, size limit, and path traversal rejection. Test receiver GET with the wrong secret returns 404 and a valid token returns bytes without directory listing.

- [ ] **Step 2: Run tests and confirm RED**

Run: `python3 -m unittest tests.test_gewe_client tests.test_gewe_media_server -v`
Expected: FAIL on missing media methods/store.

- [ ] **Step 3: Implement media sending and safe storage**

Add root-client methods matching plugin call conventions:

```python
async def send_image_message(self, wxid, image): ...
async def send_file_message(self, wxid, file_url, file_name): ...
async def send_voice_message(self, wxid, voice_url, voice_duration): ...
async def send_link_message(self, wxid, url, title="", description="", thumb_url=""): ...
```

`TemporaryMediaStore` uses a configured root, `secrets.token_urlsafe(24)`, atomic writes, `Path.resolve()` containment checks, and periodic `cleanup_expired`. Extend `Receiver.do_GET` with constant-time callback-key validation and a single random media token; do not expose arbitrary filesystem paths.

- [ ] **Step 4: Run tests and confirm GREEN**

Run: `python3 -m unittest tests.test_gewe_client tests.test_gewe_media_server -v`
Expected: all GeWe media-server tests PASS.

- [ ] **Step 5: Commit**

```bash
git add WechatAPI/gewe.py deploy/gewe/media_store.py deploy/gewe/receiver.py tests/test_gewe_client.py tests/test_gewe_media_server.py
git commit -m "Add GeWe outbound media support"
```

### Task 4: GeWe callback normalization and inbound media

**Files:**
- Modify: `deploy/gewe/inbox.py`
- Modify: `WechatAPI/gewe.py`
- Modify: `utils/xybot.py`
- Create: `tests/fixtures/gewe_callbacks.json`
- Test: `tests/test_gewe_inbox.py`
- Test: `tests/test_gewe_inbound_media.py`

- [ ] **Step 1: Add v1/v2 fixtures and failing normalization tests**

Include text, group @, image XML, voice XML/`ImgBuf`, appmsg type 6 file, appmsg type 5 link, system message, 64-bit `NewMsgId`, and bot-self group events. Assert event keys remain strings and file/link callbacks are not dropped. Keep original XML available until the downloader consumes it.

- [ ] **Step 2: Run normalization tests and confirm RED**

Run: `python3 -m unittest tests.test_gewe_inbox -v`
Expected: FAIL on file/link/self variants or missing raw metadata.

- [ ] **Step 3: Implement normalization and download methods**

Add `download_image_message(message)`, `download_voice_message(message)`, and `download_file_message(message)` returning bytes plus safe metadata. Call `/message/downloadImage`, `/message/downloadVoice`, and `/message/downloadCdn`; resolve returned file URLs against the configured GeWe download base when necessary, stream downloads with byte limits, and never infer a filesystem path from untrusted XML.

- [ ] **Step 4: Add failing XYBot dispatch regression tests**

Fake a GeWe client and assert image/voice/file events reach `EventManager` with `Content` or `File` bytes, without calling PAD-only `get_msg_image`/`download_attach`. Add a PAD fake to prove existing branches still execute.

Run: `python3 -m unittest tests.test_gewe_inbound_media -v`
Expected: FAIL before the narrow `protocol == "gewe"` branches.

- [ ] **Step 5: Implement minimal XYBot branches**

Branch only around media acquisition. Preserve current sender normalization, database calls, ignore checks, protection checks, and event names. Do not rewrite generic XML dispatch.

- [ ] **Step 6: Run tests and confirm GREEN**

Run: `python3 -m unittest tests.test_gewe_inbox tests.test_gewe_inbound_media -v`
Expected: all inbound tests PASS.

- [ ] **Step 7: Commit**

```bash
git add deploy/gewe/inbox.py WechatAPI/gewe.py utils/xybot.py tests/fixtures/gewe_callbacks.json tests/test_gewe_inbox.py tests/test_gewe_inbound_media.py
git commit -m "Add GeWe inbound media normalization"
```

### Task 5: LinkAI response parsing and outbound dispatch

**Files:**
- Create: `plugins/LinkAI/media.py`
- Test: `tests/test_linkai_media.py`

- [ ] **Step 1: Write failing parser and dispatcher tests**

Cover `img_urls`, Markdown images/files/links, plain URLs, mixed text and attachments, voice replies, partial media failures, and text fallback:

```python
result = ChatResult(
    text='说明\n![图](https://cdn/a.png)\n[报表](https://cdn/a.pdf)',
    image_urls=[], raw={}
)
reply = extract_reply(result)
self.assertEqual([a.kind for a in reply.attachments], ["image", "file"])
self.assertNotIn('https://cdn/a.pdf', reply.text)
```

Use a fake bot recording `send_*` calls. Assert a failed image send produces a URL fallback and does not prevent a later file send.

- [ ] **Step 2: Run tests and confirm RED**

Run: `python3 -m unittest tests.test_linkai_media -v`
Expected: FAIL because media helpers do not exist.

- [ ] **Step 3: Implement parser and dispatcher**

Define immutable `Attachment(kind, url, name)` and `PreparedReply(text, attachments)`. Parse with bounded regexes, sanitize filenames, ignore unsafe schemes, and preserve ordinary URLs in text. `dispatch_reply` sends group text with @ when appropriate, dispatches each attachment independently, and synthesizes/Silk-converts voice only when the source message was voice.

- [ ] **Step 4: Run tests and confirm GREEN**

Run: `python3 -m unittest tests.test_linkai_media -v`
Expected: all media tests PASS.

- [ ] **Step 5: Commit**

```bash
git add plugins/LinkAI/media.py tests/test_linkai_media.py
git commit -m "Add LinkAI multimodal reply dispatch"
```

### Task 6: LinkAI plugin handlers and configuration

**Files:**
- Create: `plugins/LinkAI/main.py`
- Create: `plugins/LinkAI/config.toml.example`
- Modify: `.gitignore`
- Test: `tests/test_linkai_plugin.py`

- [ ] **Step 1: Write failing event-handler tests**

Instantiate the plugin with injected fake client/store and temporary config. Cover:

- private text without prefix;
- group text ignored without @/`/ai`;
- @mention cleanup including ` `;
- private image immediate analysis plus follow-up;
- untriggered group media cached without an API call;
- `/ai 分析刚才的图片/文件/语音` consumption;
- summary → `开启对话` → document question → `退出对话`;
- `重置对话` clearing both states;
- voice-in causing voice-out;
- API error returning `False` after a safe error message;
- unrelated messages returning `True`;
- `is_ai_platform is True`.

- [ ] **Step 2: Run tests and confirm RED**

Run: `python3 -m unittest tests.test_linkai_plugin -v`
Expected: FAIL because `plugins.LinkAI.main` is absent.

- [ ] **Step 3: Implement handlers**

Use root decorators at priority 50 for text/@ and priority 50 for image/voice/file/article handlers. Keep handlers thin: extract a conversation key, enforce trigger rules, acquire the conversation lock, prepare input, call `LinkAIClient`, commit successful history, and dispatch `PreparedReply`.

Load `app-code` with default `42RTAKcw`, private-all behavior, `/ai`, 300 records, token budget, cache TTL, timeout, and proxy from config. Missing API key disables AI calls with a clear configuration error. Add the actual config path to `.gitignore`; commit only the example.

- [ ] **Step 4: Run tests and confirm GREEN**

Run: `python3 -m unittest tests.test_linkai_plugin -v`
Expected: all plugin tests PASS.

- [ ] **Step 5: Commit**

```bash
git add plugins/LinkAI/main.py plugins/LinkAI/config.toml.example .gitignore tests/test_linkai_plugin.py
git commit -m "Add LinkAI GeWe conversation plugin"
```

### Task 7: Durable archive queue and whitelist

**Files:**
- Create: `deploy/gewe/archive_config.py`
- Create: `deploy/gewe/archive_queue.py`
- Modify: `deploy/gewe/inbox.py`
- Test: `tests/test_archive_queue.py`

- [ ] **Step 1: Write failing queue tests**

Use temporary SQLite files and config files. Assert whitelisted groups enqueue original and normalized JSON; private and non-whitelisted groups do not. Test whitelist reload, duplicate `event_key`, batch retrieval, retry scheduling, acknowledgement, and restart recovery:

```python
queue.enqueue("app:1", "room@chatroom", {"raw": 1}, {"MsgId": "1"})
self.assertEqual(queue.pending(), 1)
batch = queue.claim_batch(200)
queue.ack([item.id for item in batch])
self.assertEqual(queue.pending(), 0)
```

- [ ] **Step 2: Run tests and confirm RED**

Run: `python3 -m unittest tests.test_archive_queue -v`
Expected: FAIL because queue/config modules are absent.

- [ ] **Step 3: Implement queue and cached whitelist**

Use SQLite WAL, `INSERT OR IGNORE`, attempts/next-retry fields, and transactions shared with normal inbox enqueue. Load `main_config.toml` from the repository root and cache by modification time. Queue at receiver time only when the group is enabled and whitelisted. Do not await or call LinkAI.

- [ ] **Step 4: Run tests and confirm GREEN**

Run: `python3 -m unittest tests.test_archive_queue tests.test_gewe_inbox -v`
Expected: all queue and prior normalization tests PASS.

- [ ] **Step 5: Commit**

```bash
git add deploy/gewe/archive_config.py deploy/gewe/archive_queue.py deploy/gewe/inbox.py tests/test_archive_queue.py
git commit -m "Add durable group archive queue"
```

### Task 8: Archive repository and batch worker

**Files:**
- Create: `utils/group_archive/__init__.py`
- Create: `utils/group_archive/repository.py`
- Create: `utils/group_archive/service.py`
- Test: `tests/test_group_archive_service.py`

- [ ] **Step 1: Write failing schema and recovery tests**

Test raw/normalized fields, 64-bit IDs, group+time queries, malformed XML preservation, duplicate insertion, multi-group bursts larger than one batch, DB-failure retry, and no acknowledgement before commit. Use `unittest.mock` to simulate a commit failure and assert the same rows are retried without duplicates.

- [ ] **Step 2: Run tests and confirm RED**

Run: `python3 -m unittest tests.test_group_archive_service -v`
Expected: FAIL because repository/service are absent.

- [ ] **Step 3: Implement schema and single-writer service**

`ArchiveRepository` uses aiosqlite, `PRAGMA journal_mode=WAL`, schema `user_version`, and one transaction per batch. `GroupArchiveService.run_once` claims a batch via `asyncio.to_thread`, inserts with `INSERT OR IGNORE`, acknowledges only after commit, and creates pending media work after row commit. `run` applies bounded flush intervals and backoff; `close` stops without acknowledging unfinished work.

- [ ] **Step 4: Run tests and confirm GREEN**

Run: `python3 -m unittest tests.test_group_archive_service -v`
Expected: all service tests PASS.

- [ ] **Step 5: Commit**

```bash
git add utils/group_archive tests/test_group_archive_service.py
git commit -m "Add asynchronous group archive writer"
```

### Task 9: Archive media storage and application lifecycle

**Files:**
- Create: `utils/group_archive/media.py`
- Modify: `utils/group_archive/service.py`
- Modify: `bot_core.py`
- Modify: `main_config.toml.example`
- Modify: `.gitignore`
- Test: `tests/test_group_archive_media.py`

- [ ] **Step 1: Write failing media and lifecycle tests**

Cover SHA-256 dedup, hash-prefix paths, atomic rename, unsafe filenames, size limits, message-success/media-failure states, bounded retries, and limited concurrency. Test that starting a connected GeWe bot starts archive independently of plugin loading and that shutdown cancels it cleanly.

- [ ] **Step 2: Run tests and confirm RED**

Run: `python3 -m unittest tests.test_group_archive_media -v`
Expected: FAIL because media storage/lifecycle wiring are absent.

- [ ] **Step 3: Implement media storage and service startup**

Download only after the message transaction commits. Save bytes to a temporary file in the configured media root, hash and atomically rename, then update `archived_media`. Repeated content shares physical storage but retains per-message metadata. Start one service task in `run_connected_bot` for GeWe; do not instantiate it in LinkAI. Add example configuration and ignore `data/group_archive/`.

- [ ] **Step 4: Run tests and confirm GREEN**

Run: `python3 -m unittest tests.test_group_archive_media tests.test_group_archive_service -v`
Expected: all archive tests PASS.

- [ ] **Step 5: Commit**

```bash
git add utils/group_archive bot_core.py main_config.toml.example .gitignore tests/test_group_archive_media.py
git commit -m "Add archived media storage and lifecycle"
```

### Task 10: Documentation and full verification

**Files:**
- Create: `plugins/LinkAI/README.md`
- Modify: `deploy/gewe/register_callback.py` only if needed to document/check `public_base_url`
- Create: `docs/group-archive-schema.md`

- [ ] **Step 1: Document deployment and query model**

Document LinkAI key setup, fixed app-code override, public media URL requirement, group whitelist reload, FFmpeg, permanent retention, media paths, and backup consistency. Include SQL examples for group activity by day, active senders, and message-type distribution.

- [ ] **Step 2: Run all root tests**

Run: `python3 -m unittest discover -s tests -v`
Expected: all root tests PASS with no live credentials.

- [ ] **Step 3: Run existing DOW regression tests**

Run: `PYTHONPATH=dow python3 -m unittest discover -s dow/tests -v`
Expected: existing 5 tests PASS.

- [ ] **Step 4: Compile changed Python modules**

Run: `python3 -m compileall -q plugins/LinkAI WechatAPI/gewe.py deploy/gewe utils/group_archive utils/xybot.py bot_core.py tests`
Expected: exit 0.

- [ ] **Step 5: Inspect the final diff and runtime exclusions**

Run: `git diff --check HEAD~9 && git status --short`
Expected: no whitespace errors; no API keys, actual `config.toml`, archive DB, or media files staged.

- [ ] **Step 6: Commit documentation and report live-verification limits**

```bash
git add plugins/LinkAI/README.md docs/group-archive-schema.md deploy/gewe/register_callback.py
git commit -m "Document LinkAI and group archive operations"
```

The final report must distinguish automated verification from real LinkAI/GeWe acceptance. If credentials, a reachable GeWe node, or public media URL are unavailable, state that live media acceptance was not run and list the exact manual checks remaining.
