# Shinobu OneBot 适配器

在 Shinobu 中接入 OneBot 11 和 OneBot 12。每条连接可配置为正向 WebSocket、反向 WebSocket 或 HTTP API + HTTP Webhook，同一 Shinobu 实例可以同时运行多个连接。

## 安装

在 Shinobu 仓库根目录执行以下命令（需要 Shinobu ABI `1.0.0`）：

```sh
cargo xtask build-plugin onebot
cargo run
```

首次加载会生成 `configs/onebot/config.toml`。修改后重启 Shinobu，或通过插件管理器热重载（新加载的适配器会自动启动）。

## 配置

```toml
[[connections]]
name = "qq"
version = "11"
mode = "forward"
url = "ws://127.0.0.1:6700/"
access_token = "your-token"
reconnect_interval_ms = 3000
admin_users = ["10001"]
command_prefixes = ["/"]
require_mention_in_group = false

[[connections]]
name = "onebot12"
version = "12"
mode = "reverse"
listen = "127.0.0.1:6701"
path = "/onebot"
access_token = "another-token"
# platform = "qq"
# self_id = "10002"

[[connections]]
name = "http11"
version = "11"
mode = "http"
api_url = "http://127.0.0.1:5700"
webhook_listen = "127.0.0.1:5701"
webhook_path = "/webhook"
access_token = "your-token"
secret = "hmac-sha1-secret"
```

- **正向 WebSocket (`mode = "forward"`)**：支持 `ws://` / `wss://` 与断线自动重连。OneBot 11 使用 Universal 地址。
- **反向 WebSocket (`mode = "reverse"`)**：由 OneBot 实现拨入，支持新连接自动接管旧的半开连接；OneBot 12 支持协商 `12.<impl>` 子协议。
- **HTTP API + Webhook (`mode = "http"`)**：通过 `api_url` 发送动作（OB11 `POST /{action}` / OB12 `POST /`），并可选监听 `webhook_listen` 接收事件推送（支持 OB11 `X-Signature` HMAC-SHA1 与 `Authorization: Bearer` 校验）。
- `admin_users` / `group_admins_are_admins`：控制 Shinobu 管理员命令权限。
- `command_prefixes` / `require_mention_in_group`：自定义命令前缀与群聊 `@bot` 触发要求。
- `emit_meta_events`：是否将 `meta_event` / `meta` 广播为 `EventType::Meta`，默认 `true`。

## 消息、事件与动作 RPC

- **消息段**：双向适配文本、回复、行内提及 (`ContentItem::Mention`)、图片 (`Image`)、语音 (`Voice`)、音频 (`Audio`)、视频 (`Video`)、位置 (`Location`)、文件 (`File`，支持 URL/路径/ID/Base64) 以及自定义段 (`Other`)。OneBot 12 自动为未带 `file_id` 的媒体前置调用 `upload_file`；OneBot 11 的文件发送自动映射为 `upload_group_file` / `upload_private_file`。
- **一等事件类型**：通知 (`EventType::Notice`)、请求 (`EventType::Request`)、元事件 (`EventType::Meta`) 均保留 `Event::sub_type`、`Event::extra`（如 `flag`、`operator_id`、`onebot_connection`）、`Message::self_id`、`Message::timestamp` 以及原始 JSON (`Event::data`)，并由宿主异步分发池 (`emit_event_async`) 派发，不阻塞网络 I/O。
- **同步动作 RPC**：插件可直接调用 `bot.call_adapter("onebot", AdapterRequest::new("get_group_list", "{}").with_connection("qq"))` 获取同步 `AdapterResponse`，也可继续使用异步 `EventType::Other("onebot.action")` → `onebot.action_response` 透传通道。

[OneBot 11 标准](https://github.com/botuniverse/onebot-11) · [OneBot 12 标准](https://12.onebot.dev/)
