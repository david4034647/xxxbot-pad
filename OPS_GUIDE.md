# XXXBot-Pad 运维操作指南

> 适用环境：gn-dev-web 服务器（10.110.6.9），经 JumpServer（jms.gnwe.net）登录。
> 本文档由 2026-12 运维实操整理，供值班运维与 AI 助手参照执行。

## 1. 环境概览

| 项目 | 说明 |
| --- | --- |
| 项目目录 | /opt/xxxbot/gewe-release-Tzsqry7C/app （挂载进容器 /app） |
| 密钥目录 | /opt/xxxbot/gewe-release-Tzsqry7C/secrets （挂载 /run/gewe，勿提交勿外泄） |
| bot 容器 | gewe-prod-xxxbot-1 （镜像 nanssye/xxxbot-pad:latest，微信机器人主体） |
| 接收容器 | gewe-prod-receiver-1 （gewe 消息回调接收） |
| gewe 容器 | gewe （gewe 协议 API 服务，属第三方组件，非必要不要重启） |
| 其他容器 | docker-db/redis/web/sandbox/weaviate 等为 Dify 服务，与本项目无关 |
| 日志 | app/logs/XYBot_*.log（loguru 滚动日志，取最新一个文件） |

## 2. 日常启动 / 重启 / 看日志

```bash
cd /opt/xxxbot/gewe-release-Tzsqry7C/app
# 重启 bot（只重启这个容器，别碰 gewe 和 Dify 容器）
docker restart gewe-prod-xxxbot-1
# 看容器实时日志
docker logs -f gewe-prod-xxxbot-1 --tail 50
# 看应用日志（推荐，含归档/插件细节）
tail -f $(ls -t logs/XYBot_*.log | head -1)
```
重启后确认日志出现 已加载插件 列表与 ready 即正常。

## 3. Git 代码管理与回滚

远程仓库（git remote -v）：
- origin ：上游 NanSsye/xxxbot-pad（只读参考）
- davidssh ：git@github.com:david4034647/xxxbot-pad.git（SSH deploy key，推送首选，稳定）
- david ：同一仓库 HTTPS 地址（github 直连不稳定，仅备用）
- david-mirror ：ghfast.top 代理镜像（拉取备用）

分支：gn-dev-web（本机工作分支，已推送到 davidssh）。
回滚 tag：v20261207 —— “rollback point: stable code before merging david/gn-dev-web (2026-12-07)”，出问题时：

```bash
git fetch davidssh
git checkout v20261207        # 临时查看
# 或硬回滚：
git reset --hard v20261207
docker restart gewe-prod-xxxbot-1
```

提交推送流程（git user 已全局设为 david <david4034647@gmail.com>）：

```bash
git add <改动的代码文件>
git commit -m "说明"
git push davidssh gn-dev-web
```

脱敏红线（.gitignore 已排除，勿强行提交）：
- main_config.toml（含 LinkAI api-key 等敏感配置）
- database/message.db、data/notification_history.json、files/ 等运行时数据
- secrets/ 目录

## 4. 配置文件说明

主配置：app/main_config.toml（容器内 /app/main_config.toml）。

### 4.1 [GroupArchive] 群消息归档段

```toml
[GroupArchive]
enabled = true
group-whitelist = [
    "35019587082@chatroom",   # ChatGPT测试群
    "1983035477@chatroom",    # 归农集团工作群
]
db-path = "data/group_archive/messages.db"
media-dir = "data/group_archive/media"
max-messages-per-group = 0      # 每群保留条数，0=不限制（永久保留）
cleanup-interval-seconds = 3600 # 清理任务运行间隔
voice-transcribe = true         # 语音转文字开关
whisper-model = "small"         # faster-whisper 本地模型名
```

热更新（改配置不重启）：group-whitelist、max-messages-per-group、cleanup-interval-seconds —— 清理任务每轮（按 cleanup-interval-seconds）用 tomllib 重读本段，下一轮即生效。
需重启生效：enabled、db-path、media-dir、voice-transcribe、whisper-model（启动时读一次），改后 docker restart gewe-prod-xxxbot-1。

### 4.2 LinkAI 插件

配置：app/plugins/LinkAI/config.toml

```toml
api-key = "Link_xxxxxxxx"                  # 后端 API 密钥（脱敏保管）
base-url = "https://api.link-ai.tech/v1"
```
改后重启 bot 容器生效。出现“对话服务暂时不可用”优先查：key 是否有效、api.link-ai.tech 连通性（curl 测试）、插件日志。

## 5. 群消息归档（持久化）操作

### 5.1 把新群加入白名单
1. 拿群 wxid（形如 12345678@chatroom）：看 bot 日志里收到的群消息，或用 gewe API get_contract_detail 反查群名验证。
2. 编辑 main_config.toml，把 wxid 加进 group-whitelist 数组，保存即可（最迟 1 小时内下一轮清理任务重读生效，无需重启）。
3. 验证：`sqlite3 data/group_archive/messages.db "SELECT COUNT(*) FROM archived_messages WHERE group_wxid='xxx@chatroom'"`

### 5.2 查询归档内容

```bash
DB=data/group_archive/messages.db
# 最近 20 条（含时间、发送者账号、昵称、类型、摘要）
sqlite3 -header -column $DB "SELECT id, datetime(timestamp,'unixepoch','+8 hours') AS time, sender_wxid, sender_nickname, msg_type, content_text FROM archived_messages WHERE group_wxid='35019587082@chatroom' ORDER BY id DESC LIMIT 20;"
# 媒体文件位置在 data/group_archive/media/ 下，按群分目录
```

要点：
- sender_wxid（发送者微信账号）与 sender_nickname（昵称）分列存储——昵称会改，聚合查询用 sender_wxid。
- 时间戳为 unix 秒，查询时转 +8 时区日期+时间展示。
- 语音消息经 faster-whisper（small 模型，存于 data/group_archive/models/faster-whisper-small）本地转写，识别文字直接写入 content_text 摘要列。
- 图片/视频/文件下载到 media-dir；内置清理任务每天执行一次，删除 7 天前的媒体文件（防磁盘膨胀），消息记录本身受 max-messages-per-group 控制（当前 0=永久保留）。
- 私聊中“自己账号发出的消息”已在 bot_core.py 过滤，不会触发自动回复。

## 6. 常见问题排查

| 现象 | 排查 |
| --- | --- |
| 回复“对话服务暂时不可用” | LinkAI key/额度、api.link-ai.tech 连通性、plugins/LinkAI/config.toml |
| “图片功能未配置/文件内容为空” | gewe API 容器状态：docker logs gewe --tail 50；媒体下载接口返回 |
| “语音识别失败” | 模型文件是否完整（models/faster-whisper-small）、容器内存、日志中 whisper 报错 |
| bot 无响应/不收消息 | 微信登录态：gewe 扫码重新登录；docker restart gewe-prod-xxxbot-1 |
| 微信提示“账号行为或设备网络环境异常” | 本服务器未使用代理、直连外网；属微信风控，需用户侧处理，勿频繁重启 |
| 推送 GitHub 超时 | 改用 davidssh（SSH）；拉取可用 david-mirror 代理 |

## 7. 巡检速查

```bash
docker ps | grep gewe                                   # 三个容器都在 Up
df -h /opt/xxxbot                                       # 磁盘
du -sh /opt/xxxbot/gewe-release-Tzsqry7C/app/data/group_archive/media
sqlite3 data/group_archive/messages.db "SELECT group_wxid, COUNT(*) FROM archived_messages GROUP BY group_wxid;"
tail -50 $(ls -t logs/XYBot_*.log | head -1)            # 无异常堆栈即可
