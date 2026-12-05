# 群消息归档（Group Archive）

GeWe 协议下的群消息持久化归档系统。

## 架构概览

归档系统由两个独立的数据库组成：

| 数据库 | 路径 | 用途 |
|--------|------|------|
| **Receiver Inbox DB** | `/var/lib/gewe/inbox.sqlite3` | GeWe receiver 写入的原始回调 + 归档队列 |
| **Archive DB** | `data/group_archive/messages.db`（可配置） | 归档消息 + 媒体元数据 |

**关键设计**：`bot_core.start_group_archive` 不会修改 receiver inbox 的路径。Writer 从 receiver 的 `archive_queue` 表消费，写入独立的 Archive DB。

## 配置

在 `main_config.toml` 中：

```toml
[GroupArchive]
enabled = false                              # 默认关闭
# group-whitelist = ["123456789@chatroom"]   # 白名单群，热重载
db-path = "data/group_archive/messages.db"   # Archive DB 路径
media-dir = "data/group_archive/media"       # 媒体文件存储目录
batch-size = 200                             # 每批消费条数
flush-interval-ms = 1000                     # 空闲等待毫秒
media-download-concurrency = 4               # 媒体下载并发
max-media-bytes = 104857600                  # 单媒体文件最大字节
media-max-attempts = 5                       # 媒体下载最大重试
media-base-backoff-seconds = 1.0             # 媒体重试基础退避
```

### 白名单热重载

`group-whitelist` 通过文件 mtime 检测自动热重载，无需重启。修改 `main_config.toml` 后，下一条消息回调即生效。

## Archive DB Schema

### archived_messages（v2）

| 字段 | 类型 | 说明 |
|------|------|------|
| id | INTEGER PK | 自增主键 |
| event_key | TEXT UNIQUE | 事件唯一键（app_id:msg_id） |
| msg_id | TEXT | 微信消息 ID |
| new_msg_id | TEXT | 微信新消息 ID |
| group_wxid | TEXT NOT NULL | 群 wxid（@chatroom） |
| sender_wxid | TEXT | 发送者 wxid |
| to_wxid | TEXT | 接收者 wxid |
| msg_type | INTEGER | 消息类型（1=文本, 3=图片, 34=语音, 49=文件/链接） |
| app_msg_type | INTEGER | 应用消息子类型 |
| content_text | TEXT | 提取的纯文本内容 |
| raw_content | TEXT | 原始内容（XML/JSON） |
| raw_payload | TEXT | 完整原始回调 JSON |
| normalized_payload | TEXT | 规范化后的消息 JSON |
| create_time | INTEGER | 消息创建时间戳 |
| message_time_utc | TEXT | 消息时间 UTC |
| ingested_at_utc | TEXT NOT NULL | 归档时间 UTC |
| parse_error | TEXT | 解析错误信息 |

**索引**：
- `idx_archived_messages_group_time` (group_wxid, create_time)
- `idx_archived_messages_sender_time` (sender_wxid, create_time)
- `idx_archived_messages_msg_type` (msg_type)
- `idx_archived_messages_new_msg_id` (new_msg_id)

### archived_media

| 字段 | 类型 | 说明 |
|------|------|------|
| id | INTEGER PK | 自增主键 |
| message_id | INTEGER FK | 关联 archived_messages.id |
| kind | TEXT | 媒体类型：image / voice / file |
| filename | TEXT NOT NULL | 文件名 |
| mime_type | TEXT | MIME 类型 |
| extension | TEXT | 扩展名 |
| size_bytes | INTEGER | 文件大小 |
| sha256 | TEXT | 内容 SHA-256 |
| storage_path | TEXT | 内容寻址存储路径 |
| remote_url | TEXT | 远程 URL |
| status | TEXT | 状态：pending / downloading / done / failed |
| attempts | INTEGER | 已尝试次数 |
| next_retry_at | REAL | 下次重试时间戳 |
| last_error | TEXT | 最后一次错误 |
| created_at | TEXT NOT NULL | 创建时间 |
| updated_at | TEXT NOT NULL | 更新时间 |
| downloaded_at | TEXT | 下载完成时间 |

**索引**：
- `idx_archived_media_due` (status, next_retry_at)
- `idx_archived_media_message` (message_id)
- `idx_archived_media_sha256` (sha256)

## 数据存储

### 原始数据

- `raw_payload`：完整 GeWe 回调 JSON
- `raw_content`：消息原始 XML/JSON 内容
- `normalized_payload`：XYBot 规范化后的消息 JSON

### 媒体文件

媒体文件采用**内容寻址存储**（Content-Addressed Storage）：

```
media-dir/
  ab/                    # sha256 前 2 字符
    cd/                  # sha256 第 3-4 字符
      abcdef...xyz.png   # 完整 sha256 + 扩展名
```

相同内容的文件只存储一份，通过硬链接去重。

## 队列与消费

### Archive Queue

归档队列表 `archive_queue` 位于 receiver inbox DB 中，与正常 inbox 共享同一个 SQLite 文件。

### 租约（Lease）

- `claim_batch` 使用 `owner` token 和 `lease_seconds` 实现租约语义。
- 被锁定的行在租约过期前不会被其他 consumer 重复认领。
- 崩溃后租约自动过期，其他 consumer 可回收。

### ACK 语义

- 只有在 Archive DB 成功提交后才 ACK 删除队列行。
- 失败时通过 `retry` 安排重试（指数退避 + jitter）。
- 超过 `max_retries` 后标记为 dead-letter，不再自动重试。

### Dead Letter

- Dead-lettered 行保留在队列中供运维检查。
- 使用 `retry_dead_letter(event_key)` 可重置为可消费状态。

## 保留策略

**永久保留**。归档消息和媒体不会自动清理，没有三天过期机制。

## 备份

### SQLite WAL 模式

Archive DB 使用 WAL（Write-Ahead Logging）模式。备份时需要同时备份：
- `messages.db`（主数据库文件）
- `messages.db-wal`（WAL 文件）
- `messages.db-shm`（共享内存文件）

### 媒体文件一致性

媒体文件通过内容寻址存储，备份 `media-dir` 目录即可。由于采用硬链接去重，备份工具需支持硬链接（如 `rsync -H`）。

## 运维操作

### 查看队列状态

```python
from deploy.gewe.archive_queue import ArchiveQueue
q = ArchiveQueue(db_path="/var/lib/gewe/inbox.sqlite3")
print(q.status())
# {'pending': 42, 'dead_lettered': 3, 'next_due': 1733447040.0}
```

### 恢复 dead-letter 行

```python
q.retry_dead_letter("app_id:msg_id")
```

### 恢复媒体下载

重启后自动恢复：
- `downloading` 状态的媒体重置为 `pending`
- 已过 `next_retry_at` 的 `failed` 媒体重新可下载

## SQL 查询示例

### 群每日消息量

```sql
SELECT
    date(create_time, 'unixepoch') AS day,
    COUNT(*) AS message_count
FROM archived_messages
WHERE group_wxid = '123456789@chatroom'
GROUP BY day
ORDER BY day DESC
LIMIT 30;
```

### 群活跃用户

```sql
SELECT
    sender_wxid,
    COUNT(*) AS message_count
FROM archived_messages
WHERE group_wxid = '123456789@chatroom'
  AND create_time >= strftime('%s', 'now', '-7 days')
GROUP BY sender_wxid
ORDER BY message_count DESC
LIMIT 20;
```

### 消息类型分布

```sql
SELECT
    msg_type,
    COUNT(*) AS count
FROM archived_messages
WHERE group_wxid = '123456789@chatroom'
GROUP BY msg_type
ORDER BY count DESC;
```

### 媒体下载失败

```sql
SELECT
    m.id,
    m.kind,
    m.filename,
    m.status,
    m.attempts,
    m.last_error,
    a.group_wxid,
    a.sender_wxid
FROM archived_media m
JOIN archived_messages a ON a.id = m.message_id
WHERE m.status = 'failed'
ORDER BY m.updated_at DESC
LIMIT 50;
```

## 与 LinkAI 私聊上下文的区别

| 特性 | LinkAI 私聊上下文 | 群消息归档 |
|------|-------------------|------------|
| 存储位置 | 内存 | SQLite 数据库 |
| 持久化 | 重启丢失 | 永久保留 |
| 范围 | 单个会话 | 白名单群 |
| 用途 | AI 对话上下文 | 消息审计/分析 |
| 媒体 | 临时缓存 | 内容寻址持久存储 |
