//! QQ 官方 Bot（非 OneBot）到 Nuono 的集成适配器。
//!
//! QQ 官方协议、OpenAPI、WebSocket Gateway 与 Webhook 校验由 `nuono-qq-sdk` 提供；
//! 本 crate 负责 Nuono 事件转换、原生身份归一化、兼容身份映射与出站 action 编码。

pub mod actions;
mod actions_v2;
pub mod adapter;
mod avatar;
mod interaction;
pub mod normalization;
mod rich;
mod rich_images;
mod text_streams;
pub use nuono_qq_sdk::{
    api_v2, callback, client, error, gateway, intents, material, media, message, stream, types,
};

pub use actions::QqActionSink;
pub use adapter::QqAdapter;
pub use nuono_qq_sdk::{
    ApiError, Error, Gateway, GatewayConfig, GatewayConnectionState, GatewayEvent, Intents,
    MessageRequest, MessageSequenceStore, MessageTarget, OutgoingMedia, OutgoingMessage, QqClient,
    QqClientConfig, QqMessenger, ReplyContext,
};

mod processor;
mod qr_login;
mod runtime;
pub use runtime::nuono_create_adapter;
