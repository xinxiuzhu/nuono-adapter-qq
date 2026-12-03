//! 将 Nuono 运行时 action 映射并转换为 QQ 官方机器人 API 调用。

use async_trait::async_trait;
use nuono_app::{platform::outbound::normalized_send_result, transport::RuntimeActionSink};
use nuono_error::{NuonoError, Result as NuonoResult};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use crate::{
    MessageTarget, OutgoingMedia, OutgoingMessage, QqClient, QqMessenger, ReplyContext,
    media::MediaType,
};

/// 在执行 action 前解析出 QQ 官方原生发送目标。
///
/// 显式指定的群聊/私聊 action 名称优先于回复上下文中的字段；
/// 拒绝使用兼容层纯数字 ID，强制要求传入 QQ 官方 `openid` / `group_openid`。
pub fn decode_action_target(action: &Value) -> NuonoResult<MessageTarget> {
    let (kind, target) = QqActionSink::target(
        QqActionSink::action_name(action),
        QqActionSink::params(action),
    )?;
    Ok(QqActionSink::sdk_target(kind, target))
}

/// 持有 QQ 官方客户端与宿主维护的在线状态，负责执行出站运行时 action。
#[derive(Clone)]
pub struct QqActionSink {
    messenger: QqMessenger,
    online: Arc<AtomicBool>,
    images: Option<Arc<dyn nuono_app::media::ImageResolver>>,
    streams: Arc<crate::text_streams::TextStreams>,
}

impl std::fmt::Debug for QqActionSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QqActionSink")
            .field("messenger", &self.messenger)
            .field("online", &self.online.load(Ordering::Acquire))
            .field("has_images", &self.images.is_some())
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy)]
enum TargetKind {
    Group,
    C2c,
}

impl QqActionSink {
    /// 共享宿主维护的在线状态标志，使 `get_status` 能实时反映 Gateway 连接生命周期。
    pub fn new(client: QqClient, app_id: String, online: Arc<AtomicBool>) -> Self {
        Self {
            messenger: QqMessenger::new(client, app_id),
            online,
            images: None,
            streams: Arc::new(crate::text_streams::TextStreams::default()),
        }
    }

    /// 注入宿主的受限图片读取器，用于在组装图文 Markdown 消息时读取本地或远程图片。
    pub fn with_images(mut self, images: Arc<dyn nuono_app::media::ImageResolver>) -> Self {
        self.images = Some(images);
        self
    }

    fn action_name(action: &Value) -> &str {
        action
            .get("action")
            .or_else(|| action.get("method"))
            .and_then(Value::as_str)
            .unwrap_or("")
    }

    fn params(action: &Value) -> &Value {
        action.get("params").unwrap_or(action)
    }

    fn string_id(value: Option<&Value>) -> Option<String> {
        value.and_then(Value::as_str).and_then(|value| {
            let value = value.trim();
            (!value.is_empty()).then(|| value.to_string())
        })
    }

    fn target(action_name: &str, params: &Value) -> NuonoResult<(TargetKind, String)> {
        let target_kind = match action_name {
            "send_group_msg" => TargetKind::Group,
            "send_private_msg" => TargetKind::C2c,
            _ => match params
                .get("message_type")
                .and_then(Value::as_str)
                .or_else(|| params.get("qq_target_type").and_then(Value::as_str))
            {
                Some("group") => TargetKind::Group,
                Some("private" | "direct" | "c2c") => TargetKind::C2c,
                _ if params.get("group_openid").is_some() => TargetKind::Group,
                _ if params.get("openid").is_some() => TargetKind::C2c,
                _ => {
                    return Err(NuonoError::MessageSend(
                        "QQ action 缺少明确的 group/c2c 目标类型".into(),
                    ));
                }
            },
        };

        match target_kind {
            TargetKind::Group => {
                let target = if action_name == "send_group_msg" {
                    Self::string_id(params.get("group_openid"))
                } else {
                    Self::string_id(
                        params
                            .get("group_openid")
                            .or_else(|| params.get("group_id")),
                    )
                };
                target
                    .map(|target| (TargetKind::Group, target))
                    .ok_or_else(|| {
                        NuonoError::MessageSend(
                            "QQ 群消息缺少原生 group_openid；不能使用兼容数字 ID".into(),
                        )
                    })
            }
            TargetKind::C2c => {
                let target = if action_name == "send_private_msg" {
                    Self::string_id(params.get("user_id").or_else(|| params.get("openid")))
                } else {
                    Self::string_id(params.get("openid").or_else(|| params.get("user_id")))
                };
                target
                    .map(|target| (TargetKind::C2c, target))
                    .ok_or_else(|| {
                        NuonoError::MessageSend(
                            "QQ C2C 消息缺少原生 openid；不能使用兼容数字 ID".into(),
                        )
                    })
            }
        }
    }

    fn media_source(segment: &Value) -> Option<String> {
        let data = segment.get("data")?;
        data.get("file")
            .or_else(|| data.get("url"))
            .and_then(Value::as_str)
            .map(str::to_string)
    }

    fn parse_message(value: &Value) -> NuonoResult<OutgoingMessage> {
        match value {
            Value::String(text) => Ok(OutgoingMessage {
                text: text.clone(),
                media: Vec::new(),
                reply: None,
            }),
            Value::Array(segments) => {
                let mut text = String::new();
                let mut media = Vec::new();
                for segment in segments {
                    let kind = segment.get("type").and_then(Value::as_str).unwrap_or("");
                    let data = segment.get("data").unwrap_or(&Value::Null);
                    match kind {
                        "text" => {
                            if let Some(value) = data.get("text").and_then(Value::as_str) {
                                text.push_str(value);
                            }
                        }
                        "at" | "mention" => {
                            // QQ 官方 v2 群聊/单聊 API 不支持结构化的 `@用户` 字段；
                            // 此处降级为拼入明文 `@标识 `，仅作文本展示，不会触发客户端的 `@` 提醒。
                            let value = nuono_app::platform::outbound::mention_user_id(data)
                                .ok_or_else(|| {
                                    NuonoError::MessageFormat("QQ 用户标签缺少原生身份".into())
                                })?;
                            text.push('@');
                            text.push_str(&value);
                            text.push(' ');
                        }
                        "image" | "video" | "record" | "voice" | "file" => {
                            let source = Self::media_source(segment).ok_or_else(|| {
                                NuonoError::MessageFormat(format!("QQ {kind} 消息段缺少 file/url"))
                            })?;
                            let media_type = match kind {
                                "image" => MediaType::Image,
                                "video" => MediaType::Video,
                                "record" | "voice" => MediaType::Voice,
                                _ => MediaType::File,
                            };
                            let file_name = data
                                .get("file_name")
                                .or_else(|| data.get("name"))
                                .and_then(Value::as_str)
                                .map(str::to_owned);
                            media.push(OutgoingMedia {
                                media_type,
                                source,
                                file_name,
                            });
                        }
                        "reply" => {}
                        other if !other.is_empty() => {
                            return Err(NuonoError::NotImplemented(format!(
                                "QQ 官方 Bot 暂不支持消息段 {other}"
                            )));
                        }
                        _ => {}
                    }
                }
                Ok(OutgoingMessage {
                    text,
                    media,
                    reply: None,
                })
            }
            other => Ok(OutgoingMessage {
                text: other.to_string(),
                media: Vec::new(),
                reply: None,
            }),
        }
    }

    fn message_value(action: &Value) -> Option<&Value> {
        let params = Self::params(action);
        params
            .get("message")
            .or_else(|| params.get("content"))
            .or_else(|| params.get("text"))
    }

    fn sdk_target(target_kind: TargetKind, target: String) -> MessageTarget {
        match target_kind {
            TargetKind::Group => MessageTarget::Group(target),
            TargetKind::C2c => MessageTarget::C2c(target),
        }
    }

    fn reply_context(params: &Value) -> Option<ReplyContext> {
        Self::string_id(params.get("message_id"))
            .map(ReplyContext::Message)
            .or_else(|| Self::string_id(params.get("event_id")).map(ReplyContext::Event))
    }

    async fn send_message(&self, action: &Value) -> NuonoResult<Value> {
        let params = Self::params(action);
        let target = decode_action_target(action)?;
        let message = Self::message_value(action)
            .ok_or_else(|| NuonoError::MessageFormat("QQ action 缺少 message".into()))?;
        if let Some(rich) = nuono_app::rich_message::RichMessage::from_segments(message)? {
            let reply = Self::reply_context(params);
            let client = self.messenger.client();
            let operation = async {
                let prepared = crate::rich_images::prepare(
                    client,
                    self.images.as_deref(),
                    &target,
                    message,
                    rich,
                )
                .await?;
                let response = self
                    .messenger
                    .send_request_with_reply(&target, prepared.request, reply.as_ref())
                    .await;
                if let Err(crate::Error::Api(error)) = &response
                    && matches!(error.code, Some(40035009 | 40035010))
                {
                    for id in &prepared.material_ids {
                        client.forget_material_image(id);
                    }
                }
                response.map_err(|error| NuonoError::MessageSend(error.to_string()))
            };
            let response = tokio::select! {
                biased;
                _=client.wait_for_media_shutdown()=>return Err(NuonoError::MessageSend("QQ 图文发送已取消".into())),
                result=tokio::time::timeout(std::time::Duration::from_secs(300),operation)=>result
                    .map_err(|_|NuonoError::MessageSend("QQ 图文发送超时".into()))??,
            };
            return Ok(normalized_send_result(vec![serde_json::to_value(
                response,
            )?]));
        }
        let mut outgoing = Self::parse_message(message)?;
        outgoing.reply = Self::reply_context(params);
        let response = self
            .messenger
            .send(&target, outgoing)
            .await
            .map_err(|error| NuonoError::MessageSend(error.to_string()))?;
        let raw = serde_json::to_value(response).map_err(NuonoError::from)?;
        Ok(normalized_send_result(vec![raw]))
    }

    async fn recall(&self, action: &Value) -> NuonoResult<Value> {
        let params = Self::params(action);
        let target = decode_action_target(action)?;
        let message_id = Self::string_id(params.get("message_id"))
            .ok_or_else(|| NuonoError::MessageFormat("QQ 撤回缺少 message_id".into()))?;
        self.messenger
            .recall(&target, &message_id)
            .await
            .map_err(|error| NuonoError::MessageSend(error.to_string()))?;
        Ok(json!({"message_id": message_id}))
    }

    async fn execute(&self, action: Value) -> NuonoResult<Value> {
        let name = Self::action_name(&action);
        if self.messenger.client().is_stopping()
            && (matches!(
                name,
                "send_msg" | "send_group_msg" | "send_private_msg" | "send_message"
            ) || (name == "text_stream" && Self::params(&action)["operation"] != "cancel"))
        {
            return Err(NuonoError::MessageSend(
                "QQ 实例已停止，回复不再投递".into(),
            ));
        }
        match name {
            "text_stream" => {
                self.streams
                    .execute(self, &self.messenger, Self::params(&action))
                    .await
            }
            "ack_interaction" => {
                let params = Self::params(&action);
                let id = Self::string_id(params.get("interaction_id")).ok_or_else(|| {
                    NuonoError::Validation("QQ 交互确认缺少 interaction_id".into())
                })?;
                self.messenger
                    .client()
                    .ack_interaction(&id, 0)
                    .await
                    .map_err(|error| NuonoError::Platform(error.to_string()))?;
                Ok(json!({"acknowledged":true}))
            }
            "send_file" => {
                let request: nuono_app::media::FileSendRequest =
                    serde_json::from_value(Self::params(&action).clone())
                        .map_err(|_| NuonoError::Validation("QQ 文件发送请求无效".into()))?;
                request.validate()?;
                // QQ 官方机器人 API 的 `file_type=4`（普通文件）目前暂未开放；
                // 直接返回 `unsupported`，不伪造或回退到其他媒体上传接口。
                Ok(json!({"status":"unsupported"}))
            }
            "read_inbound_file" => {
                let request: nuono_app::media::InboundFileRequest =
                    serde_json::from_value(Self::params(&action).clone())
                        .map_err(|_| NuonoError::Validation("QQ 入站文件请求无效".into()))?;
                request.validate()?;
                // 入站消息的 HTTP 附件自带下载链接并由插件 SDK 直接按 URL 读取；QQ 官方适配器不额外提供基于专有句柄的入站文件读取。
                Ok(json!({"status":"unsupported"}))
            }
            "get_message" | "get_msg" => {
                // QQ 官方机器人 v2 群聊/单聊 API 不提供按消息 ID 反查历史消息正文的接口，显式返回 unsupported。
                Ok(json!({"status":"unsupported"}))
            }
            "read_user_avatar" => {
                let request = serde_json::from_value(Self::params(&action).clone())
                    .map_err(|_| NuonoError::Validation("QQ 头像请求格式无效".into()))?;
                let response = crate::avatar::read_user_avatar(
                    &request,
                    &self.messenger.client().config().app_id,
                )
                .await?;
                serde_json::to_value(response)
                    .map_err(|_| NuonoError::Platform("QQ 头像响应编码失败".into()))
            }
            "send_msg" | "send_group_msg" | "send_private_msg" | "send_message" => {
                self.send_message(&action).await
            }
            "delete_msg" | "delete_message" => self.recall(&action).await,
            "get_login_info" => {
                let info = self
                    .messenger
                    .client()
                    .bot_info()
                    .await
                    .map_err(|error| NuonoError::Platform(error.to_string()))?;
                Ok(json!({
                    "user_id": info.id,
                    "nickname": info.username,
                    "avatar": info.avatar,
                }))
            }
            "get_status" => Ok(json!({
                "online": self.online.load(Ordering::Acquire),
                "good": self.online.load(Ordering::Acquire),
            })),
            "get_version_info" => Ok(json!({
                "app_name": "nuono-adapter-qq",
                "app_version": env!("CARGO_PKG_VERSION"),
                "protocol_version": "QQ Official Bot API v2",
                "app_id": self.messenger.client().config().app_id,
            })),
            "get_friend_list"
            | "get_group_list"
            | "get_group_member_info"
            | "get_group_member_list"
            | "set_group_ban"
            | "set_group_kick"
            | "set_group_admin"
            | "send_like" => Err(NuonoError::NotImplemented(format!(
                "QQ 官方 Bot 不支持 OneBot action {}",
                Self::action_name(&action)
            ))),
            action_name => Err(NuonoError::NotImplemented(format!(
                "QQ 官方 Bot 未实现 action {action_name}"
            ))),
        }
    }
}

#[async_trait]
impl RuntimeActionSink for QqActionSink {
    async fn validate_native_target(
        &self,
        target: &nuono_app::platform::normalization::DeliveryTarget,
    ) -> NuonoResult<()> {
        use nuono_app::platform::normalization::DeliveryTarget;
        use nuono_app::platform::normalization::{
            ConversationRef, IdentityKind, IdentityRef, IdentityScheme, Platform,
        };
        let app_id = &self.messenger.client().config().app_id;
        let check = |identity: &IdentityRef, kind: IdentityKind| -> NuonoResult<()> {
            if identity.platform() != &Platform::QqOfficial
                || identity.kind() != &kind
                || identity.scheme() != &IdentityScheme::OpenId
                || identity.namespace().map(|id| id.as_str()) != Some(app_id.as_str())
            {
                return Err(NuonoError::Validation(
                    "QQ target is not a native recipient of this application".into(),
                ));
            }
            Ok(())
        };
        match target {
            DeliveryTarget::Actor { actor } => check(actor, IdentityKind::User),
            DeliveryTarget::Conversation {
                conversation:
                    ConversationRef::Direct {
                        participant,
                        conversation: None,
                    },
            } => check(participant, IdentityKind::User),
            DeliveryTarget::Conversation {
                conversation: ConversationRef::Group { group },
            } => check(group, IdentityKind::Group),
            _ => Err(NuonoError::NotImplemented(
                "QQ native delivery supports C2C users and groups".into(),
            )),
        }
    }

    async fn send_action(&self, action: Value) -> NuonoResult<()> {
        self.execute(action).await.map(|_| ())
    }

    async fn call_action(&self, action: Value) -> NuonoResult<Value> {
        self.execute(action).await
    }
}

#[cfg(test)]
mod tests {
    use super::QqActionSink;
    use crate::{ReplyContext, media::MediaType};
    use serde_json::json;

    #[tokio::test]
    async fn file_send_is_explicitly_unsupported_without_contacting_official_api() {
        use nuono_app::transport::RuntimeActionSink;
        let client = crate::QqClient::new(
            crate::QqClientConfig::new("app", "synthetic-secret")
                .with_base_url("http://127.0.0.1:1")
                .with_token_url("http://127.0.0.1:1/token"),
        );
        let sink = QqActionSink::new(
            client,
            "app".into(),
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true)),
        );
        for target in [
            json!({"type":"group","group_id":"native-group"}),
            json!({"type":"private","user_id":"native-member"}),
        ] {
            assert_eq!(sink.call_action(json!({"action":"send_file","params":{
                "target":target,"base64":"e30=","file_name":"export.json","content_type":"application/json"
            }})).await.unwrap(), json!({"status":"unsupported"}));
        }
        assert_eq!(
            sink.call_action(json!({"action":"get_message","params":{"message_id":"msg-1"}}))
                .await
                .unwrap(),
            json!({"status":"unsupported"})
        );
    }

    #[test]
    fn normalizes_qq_send_result_without_losing_raw_response() {
        let result = super::normalized_send_result(vec![json!({
            "id": "qq-message",
            "timestamp": "now",
            "trace_id": "trace"
        })]);
        assert_eq!(result["message_id"], "qq-message");
        assert_eq!(result["message_ids"], json!(["qq-message"]));
        assert_eq!(result["raw"]["trace_id"], "trace");
    }

    #[test]
    fn requires_native_string_target() {
        let params = json!({"group_id": 123, "qq_target_type": "group"});
        assert!(QqActionSink::target("send_group_msg", &params).is_err());
        let params = json!({"group_openid": "group-openid"});
        let (_, target) = QqActionSink::target("send_group_msg", &params).expect("native target");
        assert_eq!(target, "group-openid");
    }

    #[test]
    fn accepts_standard_direct_target_type() {
        for message_type in ["private", "direct", "c2c"] {
            let params = json!({
                "message_type": message_type,
                "user_id": "native-openid"
            });
            let (kind, target) = QqActionSink::target("send_msg", &params).expect("c2c target");
            assert!(matches!(kind, super::TargetKind::C2c));
            assert_eq!(target, "native-openid");
        }
        let group = json!({"message_type": "group", "group_id": "group-openid"});
        let (kind, target) = QqActionSink::target("send_msg", &group).expect("group target");
        assert!(matches!(kind, super::TargetKind::Group));
        assert_eq!(target, "group-openid");
    }

    #[test]
    fn action_name_prevents_reply_context_from_switching_target_type() {
        let group_context = json!({
            "group_openid": "group-a",
            "openid": "user-a",
            "user_id": "user-b"
        });
        let (kind, target) =
            QqActionSink::target("send_private_msg", &group_context).expect("private target");
        assert!(matches!(kind, super::TargetKind::C2c));
        assert_eq!(target, "user-b");

        let c2c_context = json!({
            "openid": "user-a",
            "group_id": "group-b"
        });
        assert!(QqActionSink::target("send_group_msg", &c2c_context).is_err());
    }

    #[test]
    fn maps_reply_context_to_sdk_types() {
        assert!(matches!(
            QqActionSink::reply_context(&json!({"message_id": "msg"})),
            Some(ReplyContext::Message(id)) if id == "msg"
        ));
        assert!(matches!(
            QqActionSink::reply_context(&json!({"event_id": "event"})),
            Some(ReplyContext::Event(id)) if id == "event"
        ));
    }

    #[test]
    fn parses_text_and_media_segments() {
        let message = json!([
            {"type": "text", "data": {"text": "hello"}},
            {"type": "mention", "data": {"user_id": "user-openid"}},
            {"type": "image", "data": {"file": "https://example/image.png"}}
        ]);
        let outgoing = QqActionSink::parse_message(&message).expect("message");
        assert_eq!(outgoing.text, "hello@user-openid ");
        assert_eq!(outgoing.media.len(), 1);
        assert_eq!(outgoing.media[0].media_type, MediaType::Image);
        assert_eq!(outgoing.media[0].source, "https://example/image.png");
    }

    #[test]
    fn mention_degradation_keeps_exact_native_labels() {
        for (id, label) in [
            (json!("00123"), "@00123 "),
            (json!("user-openid"), "@user-openid "),
            (json!(18446744073709551615_u64), "@18446744073709551615 "),
        ] {
            let outgoing =
                QqActionSink::parse_message(&json!([{"type":"at","data":{"qq":id}}])).unwrap();
            assert_eq!(outgoing.text, label);
        }
        assert!(QqActionSink::parse_message(&json!([{"type":"at","data":{"qq":true}}])).is_err());
    }
}
