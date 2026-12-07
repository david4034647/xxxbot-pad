# LinkAI 插件

将 XYBot/GeWe 消息事件桥接到 LinkAI 对话、摘要、转写接口。

## 环境要求

- Python 3.11+
- FFmpeg（语音转 Silk 时需要，通过 pydub 调用）
- 仅支持 GeWe 协议（`Protocol.version = "gewe"`）

## 配置

复制 `config.toml.example` 为 `config.toml` 并填写：

```toml
[LinkAI]
enable = true
api-key = "你的 LinkAI API Key"       # 必填，留空则触发时提示配置错误
base-url = "https://api.link-ai.tech"
app-code = "42RTAKcw"                  # 默认应用代码，可按需覆盖
trigger-prefix = "/ai"                 # 群聊触发前缀；私聊无需前缀
max-context-messages = 300             # 每会话最多保留消息条数
max-context-tokens = 32000             # 每会话 token 预算（粗略估算）
image-cache-seconds = 300              # 图片缓存秒数
default-image-prompt = "请详细描述这张图片"
request-timeout-seconds = 180
http-proxy = ""                        # 可选 HTTP 代理
# voice = "alloy"                      # 可选 TTS 音色
```

**注意**：`config.toml` 已被 `.gitignore` 忽略，不会提交到仓库。

## 触发方式

### 私聊

- 直接发送文本即可对话，无需前缀。
- 也可使用 `/ai <问题>` 显式触发。

### 群聊

- 使用 `/ai <问题>` 触发。
- @机器人 也可触发（自动去除 @ 提及）。

## 命令

| 命令 | 说明 |
|------|------|
| `重置对话` | 清空当前会话上下文 |
| `退出对话` | 退出文档/链接对话模式 |
| `开启对话` | 在文件/链接摘要后进入针对该内容的对话 |

## 图片

- **私聊**：发送图片后立即分析（使用 `default-image-prompt`），随后可追问一次。
- **群聊**：发送图片后缓存，使用 `/ai <问题>` 触发分析。
- 图片缓存 TTL 由 `image-cache-seconds` 控制（默认 300 秒）。
- 图片 URL 必须为 HTTPS（LinkAI 要求）。

## 文件 / 链接摘要

1. 发送文件或链接，机器人返回摘要。
2. 发送 `开启对话` 进入针对该文件/链接的对话模式。
3. 发送 `退出对话` 退出对话模式。

## 语音

- **语音输入**：私聊发送语音立即转写并对话；群聊缓存后通过 `/ai` 触发。
- **语音输出**：当 LinkAI 返回音频时，自动转换为 Silk 格式发送。需要 FFmpeg。

## 支持的输出类型

- 文本（自动分段发送）
- 图片（通过 URL）
- 文件（通过 URL）
- 链接卡片
- 语音（MP3 → Silk 转换）

当语音发送失败时，自动回退为文本发送。

## 媒体服务要求

- 需要 `/run/gewe/public_base_url` 配置可公网访问的媒体服务地址。
- 需要 `/run/gewe/media_root` 配置媒体文件存储根目录。
- 媒体服务由 GeWe receiver 进程独立提供，插件本身不启动 HTTP 服务。

## 会话上下文

- 每个会话最多保留 300 条消息（user+assistant 合计）。
- Token 预算约 32000（粗略估算）。
- 私聊上下文仅保存在内存中，重启后丢失。
- 群聊上下文同样仅保存在内存中。

## 限制

- 不支持积分/多应用切换。
- 不提供 API 代理功能。
- 需要有效的 LinkAI API Key 才能使用。

## 事件占用说明

当 LinkAI 插件启用时，它会**有意占用（claim）**所有已启用的图片、语音、文件、文章事件，
包括群聊中未触发的媒体消息（用于缓存后续 `/ai` 追问）。这意味着优先级更低的插件
**不会收到**这些事件。这是设计行为，确保媒体缓存和对话上下文的完整性。

群归档（Group Archive）是 receiver 独立的持久化管道，不受 LinkAI 事件占用影响，
所有群消息无论是否被 LinkAI 处理都会被正常归档。

## 线上验证

需要有效的 LinkAI API Key 和 GeWe 环境才能进行完整功能验证。
