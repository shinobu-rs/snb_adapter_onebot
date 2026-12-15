# Shinobu OneBot 适配器

在 Shinobu 中通过 JSON WebSocket 接入 OneBot 11 和 OneBot 12。每条连接可配置为正向或反向 WebSocket，同一 Shinobu 实例可以同时运行多个连接。

## 安装

在 Shinobu 仓库根目录执行以下命令。插件固定使用 Shinobu 提交 `4123e5c7` 的 SDK（ABI 0.5.0）。请用同一提交和同一 Rust 工具链构建主程序与插件。

```sh
git clone https://github.com/shinobu-rs/snb_adapter_onebot.git plugins/snb_adapter_onebot
cargo build-plugin onebot
cargo run
```

首次加载会生成 `configs/onebot/config.toml`。修改后重启 Shinobu，或通过插件管理器重新加载。

## 配置

以下示例连接一个 OneBot 11 正向服务，并监听一个 OneBot 12 反向连接。

```toml
[[connections]]
name = "qq"
version = "11"
mode = "forward"
url = "ws://127.0.0.1:6700/"
access_token = "your-token"
reconnect_interval_ms = 3000
admin_users = ["10001"]

[[connections]]
name = "onebot12"
version = "12"
mode = "reverse"
listen = "127.0.0.1:6701"
path = "/onebot"
access_token = "another-token"
# platform = "qq"
# self_id = "10002"
```

- 正向连接使用实现提供的 WebSocket 地址，支持 `ws://` 和 `wss://`。OneBot 11 请使用同时收发事件和动作的 Universal 地址。
- 反向连接由 OneBot 实现拨入，例如 `ws://127.0.0.1:6701/onebot`。每条反向连接配置独占一个监听地址，同时服务一个 WebSocket。OneBot 11 请配置 Universal 客户端。OneBot 12 支持协商 `12.<impl>` 子协议。可通过 TLS 反向代理对外提供 `wss://`。
- 非回环反向监听需要设置 `access_token`。令牌支持 Bearer 请求头，反向连接也接受 URL 查询参数 `access_token`。
- `admin_users` 指定可执行 Shinobu 管理员命令的用户 ID。OneBot 11 可通过 `group_admins_are_admins = true` 授权群主和群管理员，默认关闭。
- OneBot 12 回应原消息时会携带消息里的机器人身份。主动推送时也可以通过 `platform` 和 `self_id` 配置默认身份。

## 消息与动作

支持私聊、群聊和 OneBot 12 频道收发，接收 OneBot 11 CQ 码和数组格式。适配文本、回复、提及和图片。OneBot 12 的文件和图片发送使用实现返回的 `file_id`。OneBot 11 图片可传 URL、绝对路径、文件 ID 或 Base64。

消息开头的 `/命令` 进入 Shinobu 命令处理。通知、请求和元事件以 `EventType::Other` 广播，原始 JSON 保存在 `Event::data`。适配器支持发送、撤回、定时撤回和发送结果回执。连接断开时，未确认的动作和待执行的定时撤回会失效。

回复时复制入站消息的 `Chat`，并将事件发往 `onebot`。主动推送指定 `Chat::kind` 和 `Chat::id`。配置多个连接时，通过 `Chat::extra["onebot_connection"]` 选择连接。频道消息还需设置 `Chat::extra["guild_id"]`。

传输范围为 JSON WebSocket。HTTP、Webhook、MessagePack 和 OneBot 11 分离式 API/Event WebSocket 不在此版本的支持范围内。

[OneBot 11 标准](https://github.com/botuniverse/onebot-11) · [OneBot 12 标准](https://12.onebot.dev/)
