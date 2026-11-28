# Nuono QQ 官方机器人适配器

[Nuono](https://github.com/xinxiuzhu/nuono) 官方维护的 QQ 官方机器人协议适配器，基于 `nuono-adapter` SDK 实现，并与内置的 QQ 官方 API v2 SDK（`crates/qq-sdk`）随宿主统一编译、静态链接。

## 能力概览

- **双模式接入**：支持 WebSocket Gateway（自动分片、心跳、断线重连与 Session Resume）与 HTTPS Webhook（Ed25519 签名校验与回调验证），并支持多实例部署及生产/沙箱环境切换。
- **扫码绑定**：支持在 Nuono 管理后台通过手机 QQ 扫码绑定机器人，后端自动完成 AES-256-GCM 凭据解密与资料拉取，临时密钥和 `AppSecret` 仅在后端处理。
- **统一事件与身份归一化**：支持群聊（`GROUP_AT_MESSAGE_CREATE` / `GROUP_MESSAGE_CREATE`）、单聊（`C2C_MESSAGE_CREATE`）与按钮交互事件（`INTERACTION_CREATE`），内置事件去重并保留原生 `openid` / `group_openid`。
- **富媒体与素材管理**：支持图片、视频、语音发送与撤回；5 MiB 及以上本地媒体自动分片上传（单文件上限 20 MiB），按接收方维度缓存有效结果；支持 Markdown 图文混排、动态按钮键盘与 `qqbot-media://` 可复用素材管理。
- **单聊流式回复**：支持 QQ 官方单聊 `replace` 模式原生流式输出，复用单次被动回复序号并带前缀校验、频率与超时边界控制。

## 安装

### 方式一：通过插件商店安装（推荐）

在 Nuono Dashboard 进入 **插件商店 → 平台适配器**，找到 **QQ 官方机器人** 直接点击安装，等待自动构建完成后重启即可生效。

### 方式二：从源码仓库手动安装

在 Nuono 主仓库根目录下执行：

```bash
git clone https://github.com/xinxiuzhu/nuono-adapter-qq.git adapters/qq_official
cargo run
```

## 接入与配置

安装并重启 Nuono 后，在管理后台进入 **机器人管理** 新增 **QQ 官方机器人** 实例：

- **扫码绑定**：创建实例时可直接点击「扫码绑定」，使用手机 QQ 扫码确认授权，成功后保存即可自动填入 `AppID` 与 `AppSecret`。
- **手动配置**：也可在 [QQ 开放平台](https://q.qq.com/) 获取 `AppID` 与 `AppSecret`，并选择接入方式（WebSocket Gateway / HTTPS Webhook）和运行环境（生产 / 沙箱）。
- **Webhook 回调**：使用 HTTPS Webhook 模式时，回调路径为 `/webhook/qq/<instance_id>`，需具备公网 HTTPS 入口并在 QQ 开放平台完成回调地址校验与事件订阅。
- **默认端点**：新实例默认使用 `https://api.bot.qq.com` 及其凭据接口，可在高级配置中按需覆盖 API Base URL、Token URL 与 Gateway Intents。

## 协议说明

- **媒体上传**：本地文件与 Base64 媒体单文件上限为 20 MiB，5 MiB 起自动启用官方分片上传，不重编码原始媒体；预签名对象存储 `PUT` 使用独立 HTTP 客户端，不携带平台认证头且不跟随重定向。
- **Markdown 图文与素材**：单条富消息最多包含 10 张内嵌图片（需读取的本地/素材图片总大小不超过 10 MiB）；标记为可复用的图片会自动通过素材接口上传为 `qqbot-media://` 引用并按内容哈希去重。
- **单聊流式回复**：仅适用于原生单聊被动回复，发送间隔范围 300–10000 毫秒，单流文本上限 64 KiB、生命周期 5 分钟，遇不确定网络失败立即封流且不自动重发。
- **普通文件通道**：QQ 官方 API v2 普通文件发送（`file_type=4`）暂未对普通机器人全面开放，因此 `send_file` 当前明确返回 `unsupported`。

协议参考：

- [QQ 机器人开放平台文档](https://bot.q.qq.com/wiki/develop/api-v2/)
- [富媒体消息上传](https://bot.q.qq.com/wiki/develop/api-v2/server-inter/message/rich-media.html)
- [Markdown 图片素材管理](https://bot.q.qq.com/wiki/develop/api-v2/server-inter/message/material-management.html)

## 本地开发与测试

独立运行本仓库（包含 `nuono-adapter-qq` 与 `nuono-qq-sdk`）的代码检查与测试：

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

所有测试均使用本地模拟 API 与 Gateway，无需真实机器人账号。安装到 Nuono 主仓库中统一构建时，Nuono 会自动将 `nuono-*` 依赖重定向到宿主本地 `crates/` 源码。

## 开源协议

本项目基于 [Apache-2.0](LICENSE) 协议开源。
