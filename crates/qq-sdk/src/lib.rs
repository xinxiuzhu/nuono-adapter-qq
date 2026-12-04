//! QQ 官方 Bot API v2 的 Rust SDK。
//!
//! 本 crate 负责 Access Token、OpenAPI、WebSocket Gateway、Webhook 校验和官方协议类型，
//! 不依赖 Nuono 运行时或 OneBot 协议。

pub mod api_v2;
pub mod callback;
pub mod client;
pub mod error;
pub mod gateway;
pub mod intents;
pub mod material;
pub mod media;
mod media_upload;
pub mod message;
pub mod session;
pub mod stream;
pub mod types;

pub use client::{QqClient, QqClientConfig};
pub use error::{ApiError, Error, Result};
pub use gateway::{Gateway, GatewayConfig, GatewayConnectionState, GatewayEvent};
pub use intents::Intents;
pub use message::{
    MessageRequest, MessageSequenceStore, MessageTarget, OutgoingMedia, OutgoingMessage,
    QqMessenger, ReplyContext,
};
pub use session::{GatewaySession, SessionStore};
