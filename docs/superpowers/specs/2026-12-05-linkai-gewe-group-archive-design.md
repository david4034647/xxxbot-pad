# LinkAI GeWe Plugin and Group Archive Design

Date: 2026-12-05
Status: Approved by user

## 1. Goals

Deliver two independent features in the same implementation cycle:

1. A root-runtime `plugins/LinkAI` plugin for the fixed LinkAI application “李承泽”, with configurable `app-code` defaulting to `42RTAKcw`.
2. A standalone, asynchronous, whitelist-based group message archive with normalized database records and durable media storage.

The LinkAI plugin and archive must remain independently operable. Unloading LinkAI must not stop archiving, and archive throughput or failures must not block LinkAI replies.

## 2. Approved Scope

### LinkAI input

- Private text: handle every non-empty message without a prefix.
- Group text: require an @mention of the bot or the configurable `/ai` prefix.
- Images: download through GeWe and send to LinkAI vision input.
  - Private images are analyzed immediately using a configurable default prompt.
  - Images remain cached for five minutes for a follow-up question.
  - Untriggered group images are cached but do not call LinkAI until @ or `/ai` triggers them.
- Voice: download through GeWe, convert as needed, transcribe through LinkAI, and submit the transcript to the same conversation.
- Files and public-account links: use LinkAI summary APIs.
  - Return the summary first.
  - `开启对话` calls the summary-chat API and enables document-grounded questions using `file_id`.
  - `退出对话` clears document state only.
  - `重置对话` clears both conversation history and document state.
  - Group media follows the same @/`/ai` trigger requirement; pending media can be referenced by a later `/ai` command.

### LinkAI output

- Text replies, with safe chunking when necessary.
- Image URLs from `img_urls` and Markdown images as WeChat image messages.
- File URLs and Markdown file links as WeChat file messages.
- Ordinary explicit Markdown links as WeChat link cards; plain URLs remain in text to avoid card floods.
- Voice-in/voice-out: synthesize the text answer through LinkAI, convert to Silk with duration metadata, and send a voice message. Other returned attachments retain their own media type.
- If media delivery fails, send a text fallback containing the available URL or an error notice rather than silently dropping the response.

### Conversation behavior

- `app-code` is configuration, not a user-switchable command.
- Default request endpoint: `https://api.link-ai.tech/v1/chat/completions`.
- Use non-streaming chat responses.
- Private conversations are keyed by user wxid.
- Group AI conversations are keyed by group wxid plus sender wxid.
- Retain at most 300 successful user/assistant records per AI conversation.
- Build each request newest-first within a configurable conservative token budget, then restore chronological order. Retained records need not all be sent.
- Use a conservative configurable estimator because the application fixes neither a model nor its tokenizer.
- Serialize requests within one conversation using an async lock; unrelated conversations remain independent.
- Commit a user/assistant pair only after a successful AI response. Failures do not leave half a turn.
- Document state and short-lived media caches are separate from the 300-record text history.
- No points, multi-application management, or local OpenAI-compatible forwarding server.

### Group archive

- Archive only groups listed in `[GroupArchive].group-whitelist`.
- Capture group events at the GeWe receiver before XYBot ignore rules or LinkAI triggers.
- Include text, image, voice, file, link, system, and other supported group callbacks, including bot-self events when supplied by GeWe callbacks.
- Do not archive private messages.
- Store normalized searchable fields and original XML/JSON.
- Store image, voice, and file bytes in a content-addressed filesystem layout. Store metadata and relative paths in SQLite.
- Preserve original message timestamps and use text columns for 64-bit/external message identifiers.
- Default retention is permanent. Do not apply `MessageDB`’s optional three-day cleanup.
- Queue backlog must be durable and must not be dropped under burst load.

## 3. Non-Goals and Compatibility

- Target GeWe only for new media behavior. PAD behavior remains unchanged.
- Do not rewrite DOW’s LinkAI plugin or bot implementation.
- Do not modify the existing `messages` table to implement archiving.
- Do not place archive writes in the LinkAI request path.
- Do not persist private LinkAI conversations beyond process memory.
- Do not claim live API compatibility solely from mocked tests.

## 4. Components

### 4.1 `plugins/LinkAI/`

- `main.py`: `PluginBase` lifecycle, event handlers, trigger rules, and WeChat-facing commands. `is_ai_platform = True` preserves mutual exclusion with other root AI platform plugins.
- `client.py`: asynchronous LinkAI API client for:
  - `/v1/chat/completions`
  - `/v1/summary/file`
  - `/v1/summary/url`
  - `/v1/summary/chat`
  - `/v1/audio/transcriptions`
  - `/v1/audio/speech`
- `conversation.py`: bounded history, token-budget selection, per-conversation locks, pending media, and document state.
- `media.py`: inbound media preparation, response attachment extraction, outbound media dispatch, and text fallback.
- `config.toml.example`: documented defaults, including `app-code = "42RTAKcw"` and `max-context-messages = 300`.
- `README.md`: setup, commands, supported media, limitations, and real-environment verification.

The actual `plugins/LinkAI/config.toml` is ignored because it contains the API key.

### 4.2 GeWe media adaptation

Extend `WechatAPI/gewe.py` using the already vendored DOW GeWe API contract:

- `/message/downloadImage`
- `/message/downloadVoice`
- `/message/downloadCdn`
- `/message/postImage`
- `/message/postVoice`
- `/message/postFile`
- `/message/postLink`

Add consistent root-client methods for image, voice, file, and link sending and for media download. Keep request authentication in `GeWeClient.request`; never log tokens or signed URLs.

Update `deploy/gewe/inbox.py` normalization to preserve the original content/XML and metadata required by file, image, voice, and link processing. Handle GeWe v1/v2 callback field variants without weakening the existing app-id validation and deduplication.

Add a narrow media adaptation point in `XYBot` only where the current PAD-specific download calls prevent GeWe events from reaching plugins. Avoid branching LinkAI handlers on protocol payload internals.

### 4.3 Temporary media delivery

GeWe outbound media APIs require URLs. Extend the GeWe receiver with a temporary media endpoint backed by a dedicated media store:

- URLs use the externally reachable `/run/gewe/public_base_url` and an unguessable path containing the existing callback secret plus a random media token.
- No directory listing.
- Validate path resolution and reject traversal.
- Enforce configurable media size limits.
- Set correct content type and safe download filename.
- Expire and delete temporary files after a configurable TTL.
- Use atomic file creation/rename.
- Reuse direct remote LinkAI URLs where possible; use temporary URLs for generated voice, local bytes, or authenticated/relative resources that GeWe cannot fetch directly.

### 4.4 `GroupArchiveService`

Implement the archive as an application service, not a plugin:

- Durable queue tables live in the existing GeWe inbox SQLite database so callbacks can be queued even while the bot is down.
- Receiver enqueue atomically creates the normal inbox item and, for a currently whitelisted group, an archive queue item containing original and normalized payloads.
- Cache whitelist configuration with safe reload on file modification; only newly received events are governed by the then-current whitelist.
- A single async writer polls the durable queue using nonblocking thread offload for SQLite queue operations.
- Commit a batch of archive rows before acknowledging/deleting their queue items.
- Use bounded batch size and short flush intervals; backlog remains on disk.
- Media downloads run separately with limited concurrency after message commit.
- Update media status independently. Media retries do not reinsert messages.
- Surface pending count, failed downloads, and last successful commit through logs/status fields.
- Stop cleanly on application shutdown without acknowledging uncommitted work.

## 5. Archive Persistence Model

Use SQLite WAL and schema versioning. Exact DDL may evolve during implementation, but the logical model is fixed.

### `archived_messages`

- Internal integer primary key.
- Unique `event_key` (`app_id + NewMsgId`, with a documented deterministic fallback only when required by valid callbacks).
- External `msg_id` and `new_msg_id` as text.
- `group_wxid`, `sender_wxid`, and `to_wxid`, indexed for analysis.
- Numeric `msg_type` and optional `app_msg_type`.
- Normalized `content_text` where derivable.
- Original content/XML and complete raw JSON payload.
- Original epoch timestamp, normalized UTC message time, and UTC ingestion time.
- Parse/error metadata without discarding raw data.

Indexes support group+time, sender+time, type, and external message ID lookups.

### `archived_media`

- Internal primary key and message foreign key.
- Media kind, original safe filename, MIME type, extension, and byte size.
- SHA-256 content hash and relative storage path.
- Remote source URL where available.
- Download status, attempt count, last error, and timestamps.

Media is stored below the configured media directory by hash prefix. Identical content may share a physical object while each message retains its own metadata row.

### Queue and failures

The archive queue stores event key, group wxid, original/normalized payloads, attempt count, next retry time, and last error. Successfully committed entries are removed. Transient failures remain retryable. Invalid records retain raw payloads and error details rather than disappearing.

## 6. Configuration

Illustrative LinkAI configuration:

```toml
[LinkAI]
enable = true
api-key = ""
base-url = "https://api.link-ai.tech"
app-code = "42RTAKcw"
trigger-prefix = "/ai"
max-context-messages = 300
max-context-tokens = 32000
image-cache-seconds = 300
default-image-prompt = "请详细描述这张图片"
request-timeout-seconds = 180
http-proxy = ""
```

Illustrative archive configuration in `main_config.toml.example`:

```toml
[GroupArchive]
enabled = true
group-whitelist = ["xxxxx@chatroom"]
db-path = "data/group_archive/messages.db"
media-dir = "data/group_archive/media"
batch-size = 200
flush-interval-ms = 1000
media-download-concurrency = 4
max-media-bytes = 104857600
```

Runtime databases, media, LinkAI keys, and local configuration remain ignored.

## 7. Error Handling

### LinkAI

- Apply explicit connect/read/total timeouts.
- Limited retry is allowed for network failures and 5xx responses; do not retry deterministic 4xx errors.
- Map authentication, invalid app code, insufficient credits, moderation, and rate limiting to clear user-facing messages without secrets.
- Validate response shape before indexing `choices` or `usage`.
- A malformed successful response is an error, not an empty successful turn.
- On speech synthesis or GeWe media-send failure, send the text answer or URL fallback.
- Clean temporary media after success or TTL; cleanup failure is logged and retried by maintenance, not treated as an AI failure.

### Archive

- Do not acknowledge queue entries before database commit.
- Retry transient database and media failures with backoff and jitter.
- A slow or failed media download never blocks later message row commits.
- Malformed XML is stored as raw content with parse metadata.
- Reject oversized or unsafe downloads before writing outside the configured media root.
- Never remove archived records as part of plugin reload or ordinary queue retry.

## 8. Testing Strategy

Use root `unittest` tests with mocked HTTP and fake GeWe clients. Tests must not require live credentials.

### Unit tests

- LinkAI request bodies, configurable app code, non-200 responses, malformed JSON, timeouts, and retry boundaries.
- 300-record bound, newest-first token-budget packing, chronological request order, conversation isolation, and failed-turn rollback.
- Private/group trigger rules and pending group media.
- Image immediate analysis and follow-up cache expiry.
- Summary → `开启对话` → `file_id` questions → `退出对话`/`重置对话` transitions.
- Voice transcription and voice response dispatch.
- Text/image/file/link response extraction and partial media failure fallback.
- GeWe v1/v2 normalization, 64-bit IDs, file XML, media URL construction, and response mapping.
- Temporary media TTL, random access path, path traversal rejection, and size limits.

### Archive tests

- Whitelisted group accepted; non-whitelisted group and private message excluded.
- Event capture occurs independently of LinkAI enablement and XYBot ignore filtering.
- Duplicate callbacks are idempotent.
- Multi-group bursts span multiple batches with no loss or duplication.
- Simulated process restart leaves uncommitted queue entries recoverable.
- Database failure preserves queue items and retry state.
- Message success plus media failure remains queryable and retryable.
- Identical media is physically deduplicated.
- Unsafe filenames, oversized downloads, malformed XML, out-of-order timestamps, and bot-self messages are covered.
- Existing PAD and non-LinkAI plugin behavior is unchanged.

### Integration and acceptance

With a real LinkAI key, reachable GeWe node, and public media base URL:

1. Exercise text, image, voice, PDF/Office document, and public-account link input against application `42RTAKcw`.
2. Verify each supported outbound media type and text fallback.
3. Send bursts to multiple whitelisted groups and verify complete, nonduplicated archive rows and media.
4. Confirm archive lag and media retries do not block LinkAI responses.
5. Restart during backlog and verify recovery.

Mocked tests alone do not establish live GeWe/LinkAI compatibility.

## 9. Delivery Order

Both features are delivered in this cycle:

1. Add regression fixtures and failing tests for GeWe media, LinkAI behavior, and archive behavior.
2. Implement GeWe media and temporary URL infrastructure.
3. Implement the LinkAI client, conversation state, handlers, and output dispatch.
4. Implement durable archive queue, service, schema, media storage, and configuration.
5. Run unit, burst/recovery, and syntax verification.
6. Document live setup and report any live-environment verification that remains blocked by credentials or deployment access.
