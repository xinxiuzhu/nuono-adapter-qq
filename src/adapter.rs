use async_trait::async_trait;
use nuono_app::platform::{
    Action, ActionTarget, AdapterCapabilities, MessageType, PlatformAdapter, SenderInfo,
    UnifiedEvent, UnifiedMessage, UnifiedSegment,
};
use nuono_error::{NuonoError, Result};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicI64, Ordering};

use crate::client::{QqClient, QqClientConfig};
use crate::types::{
    EVENT_C2C_MESSAGE_CREATE, EVENT_GROUP_AT_MESSAGE_CREATE, EVENT_GROUP_MESSAGE_CREATE,
    GatewayPayload, OP_DISPATCH,
};

pub struct QqAdapter {
    app_id: String,
    client_secret: String,
    base_url: String,
    token_url: String,
    self_id: AtomicI64,
}

impl std::fmt::Debug for QqAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QqAdapter")
            .field("app_id", &self.app_id)
            .field("client_secret", &"[REDACTED]")
            .field("base_url", &self.base_url)
            .field("token_url", &self.token_url)
            .field("self_id", &self.current_self_id())
            .finish()
    }
}

impl QqAdapter {
    pub(crate) fn app_id(&self) -> &str {
        &self.app_id
    }
    pub(crate) fn compatibility_self_id(&self) -> i64 {
        self.current_self_id()
    }
    pub fn new(app_id: impl Into<String>, client_secret: impl Into<String>) -> Self {
        Self {
            app_id: app_id.into(),
            client_secret: client_secret.into(),
            base_url: crate::client::DEFAULT_BASE_URL.to_string(),
            token_url: crate::client::DEFAULT_TOKEN_URL.to_string(),
            self_id: AtomicI64::new(0),
        }
    }

    pub fn with_endpoints(
        mut self,
        base_url: impl Into<String>,
        token_url: impl Into<String>,
    ) -> Self {
        self.base_url = base_url.into().trim_end_matches('/').to_string();
        self.token_url = token_url.into();
        self
    }

    pub fn with_self_id(self, self_id: i64) -> Self {
        self.self_id.store(self_id.max(0), Ordering::Release);
        self
    }

    pub fn create_client(&self) -> QqClient {
        QqClient::new(
            QqClientConfig::new(&self.app_id, &self.client_secret)
                .with_base_url(&self.base_url)
                .with_token_url(&self.token_url),
        )
    }

    pub fn set_self_id(&self, self_id: i64) {
        self.self_id.store(self_id.max(0), Ordering::Release);
    }

    fn current_self_id(&self) -> i64 {
        self.self_id.load(Ordering::Acquire)
    }

    /// 将任意长度的 QQ 原生标识映射到正的 i64；作用域前缀避免群 openid 与 C2C openid 混淆。
    pub fn stable_id(scope: &str, value: &str) -> i64 {
        let mut digest = Sha256::new();
        digest.update(scope.as_bytes());
        digest.update([0]);
        digest.update(value.as_bytes());
        let bytes = digest.finalize();
        let mut raw = [0_u8; 8];
        raw.copy_from_slice(&bytes[..8]);
        let id = u64::from_be_bytes(raw) & i64::MAX as u64;
        if id == 0 { 1 } else { id as i64 }
    }

    fn string(value: &Value, key: &str) -> Option<String> {
        value.get(key).and_then(Value::as_str).map(str::to_string)
    }

    fn raw_with_ids(payload: &GatewayPayload, data: &Value, native_id: &str) -> Value {
        let mut raw = data.clone();
        if let Value::Object(ref mut map) = raw {
            map.insert(
                "event_type".into(),
                Value::String(payload.t.clone().unwrap_or_default()),
            );
            map.insert("msg_id".into(), Value::String(native_id.to_string()));
            if let Some(event_id) = &payload.id {
                map.insert("event_id".into(), Value::String(event_id.clone()));
            } else {
                map.entry("event_id")
                    .or_insert_with(|| Value::String(native_id.to_string()));
            }
            if let Some(seq) = payload.s {
                map.insert("gateway_seq".into(), Value::Number(seq.into()));
            }
        }
        raw
    }

    fn attachments(data: &Value, segments: &mut Vec<UnifiedSegment>) {
        for attachment in data
            .get("attachments")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let url = Self::string(attachment, "url").unwrap_or_default();
            if url.is_empty() {
                continue;
            }
            let content_type = Self::string(attachment, "content_type").unwrap_or_default();
            if content_type.starts_with("image/") {
                segments.push(UnifiedSegment::Image { url });
            } else if content_type.starts_with("video/") {
                segments.push(UnifiedSegment::Video { url });
            } else if content_type.starts_with("audio/") {
                segments.push(UnifiedSegment::Voice { url });
            } else {
                segments.push(UnifiedSegment::File {
                    url,
                    name: Self::string(attachment, "filename").unwrap_or_default(),
                });
            }
        }
    }

    pub fn convert_payload(&self, payload: &GatewayPayload) -> Option<UnifiedEvent> {
        if payload.t.as_deref() == Some("INTERACTION_CREATE") {
            return self.convert_interaction(payload);
        }
        if payload.op != OP_DISPATCH {
            return None;
        }
        let event_type = payload.t.as_deref()?;
        let data = payload.d.as_ref()?;
        if !matches!(
            event_type,
            EVENT_GROUP_AT_MESSAGE_CREATE | EVENT_GROUP_MESSAGE_CREATE | EVENT_C2C_MESSAGE_CREATE
        ) {
            return None;
        }

        let native_message_id = Self::string(data, "id")
            .or_else(|| Self::string(data, "msg_id"))
            .or_else(|| payload.id.clone())
            .unwrap_or_else(|| format!("event-{}", payload.s.unwrap_or_default()));
        let is_group = matches!(
            event_type,
            EVENT_GROUP_AT_MESSAGE_CREATE | EVENT_GROUP_MESSAGE_CREATE
        );
        let (native_target, native_user, group_id) = if is_group {
            let group = Self::string(data, "group_openid")?;
            let author = data.get("author")?;
            let user = Self::string(author, "member_openid")
                .or_else(|| Self::string(author, "user_openid"))?;
            (group.clone(), user, Some(group))
        } else {
            let user = Self::string(data, "author_user_openid").or_else(|| {
                data.get("author")
                    .and_then(|author| Self::string(author, "user_openid"))
            })?;
            (user.clone(), user, None)
        };

        let content = Self::string(data, "content").unwrap_or_default();
        let mut segments = Vec::new();
        if !content.is_empty() {
            segments.push(UnifiedSegment::Text {
                text: content.clone(),
            });
        }
        Self::attachments(data, &mut segments);

        let mut raw = Self::raw_with_ids(payload, data, &native_message_id);
        if let Value::Object(ref mut map) = raw {
            map.insert("native_target".into(), Value::String(native_target));
            map.insert(
                "native_user_openid".into(),
                Value::String(native_user.clone()),
            );
            if let Some(group) = &group_id {
                map.insert("native_group_openid".into(), Value::String(group.clone()));
            }
        }

        let author = data.get("author");
        let nickname = author.and_then(|a| Self::string(a, "username"));
        let timestamp = Self::string(data, "timestamp")
            .and_then(|value| {
                value.parse::<i64>().ok().or_else(|| {
                    chrono::DateTime::parse_from_rfc3339(&value)
                        .ok()
                        .map(|time| time.timestamp())
                })
            })
            .unwrap_or_default();
        let user_id = Self::stable_id(
            if is_group {
                "qq-group-user"
            } else {
                "qq-c2c-user"
            },
            &native_user,
        );
        let group_numeric_id = group_id
            .as_deref()
            .map(|group| Self::stable_id("qq-group", group));

        Some(UnifiedEvent::Message(UnifiedMessage {
            message_id: native_message_id,
            self_id: self.current_self_id(),
            user_id,
            group_id: group_numeric_id,
            content,
            message_type: if is_group {
                MessageType::Group
            } else {
                MessageType::Private
            },
            sub_type: event_type.to_ascii_lowercase(),
            sender: SenderInfo {
                user_id: native_user,
                nickname,
                card: None,
                role: None,
            },
            time: timestamp,
            raw,
            segments,
        }))
    }

    pub fn parse_gateway_payload(&self, raw: &str) -> Result<UnifiedEvent> {
        let payload: GatewayPayload = serde_json::from_str(raw)
            .map_err(|e| NuonoError::Platform(format!("QQ Gateway JSON parse error: {}", e)))?;
        self.convert_payload(&payload)
            .ok_or_else(|| NuonoError::Platform("Unsupported QQ Gateway event".to_string()))
    }
}

#[async_trait]
impl PlatformAdapter for QqAdapter {
    fn platform_name(&self) -> &str {
        "QQ"
    }

    fn platform_version(&self) -> &str {
        "Official Bot Gateway"
    }

    fn capabilities(&self) -> AdapterCapabilities {
        AdapterCapabilities {
            markdown: true,
            template_markdown: true,
            buttons: true,
            interactions: true,
            send_message: true,
            delete_message: true,
            send_image: true,
            send_voice: true,
            send_video: true,
            ..Default::default()
        }
    }

    fn extract_self_id(&self, raw: &str) -> Option<i64> {
        let current = self.current_self_id();
        if current != 0 {
            return Some(current);
        }
        let payload = serde_json::from_str::<GatewayPayload>(raw).ok()?;
        if payload.op == OP_DISPATCH && payload.t.as_deref() == Some("READY") {
            let id = payload.d.as_ref()?.get("user")?.get("id")?.as_str()?;
            let value = id
                .parse::<i64>()
                .unwrap_or_else(|_| Self::stable_id("qq-bot", id));
            self.set_self_id(value);
            return Some(value);
        }
        None
    }

    fn parse_incoming(&self, raw: &str) -> Result<UnifiedEvent> {
        self.parse_gateway_payload(raw)
    }

    fn build_action(&self, action: &Action) -> Value {
        match action {
            Action::SendMessage { target, message } => {
                let text = message
                    .iter()
                    .filter_map(|segment| match segment {
                        UnifiedSegment::Text { text } => Some(text.as_str()),
                        _ => None,
                    })
                    .collect::<String>();
                let target = match target {
                    ActionTarget::Group { group_id } => json_target("group_id", *group_id),
                    ActionTarget::Private { user_id } => json_target("user_id", *user_id),
                    ActionTarget::Channel { .. } => return Value::Null,
                };
                serde_json::json!({"action": "send_message", "target": target, "content": text})
            }
            Action::DeleteMessage { message_id } => {
                serde_json::json!({"action": "delete_message", "message_id": message_id})
            }
            _ => Value::Null,
        }
    }

    fn build_send_message(
        &self,
        target_type: &MessageType,
        target_id: i64,
        content: &str,
    ) -> Value {
        match target_type {
            MessageType::Group => serde_json::json!({
                "action": "send_message", "group_id": target_id, "content": content
            }),
            MessageType::Private => serde_json::json!({
                "action": "send_message", "user_id": target_id, "content": content
            }),
            MessageType::Channel => Value::Null,
        }
    }

    fn segments_to_protocol(&self, segments: &[UnifiedSegment]) -> Value {
        let text = segments
            .iter()
            .filter_map(|segment| match segment {
                UnifiedSegment::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<String>();
        Value::String(text)
    }
}

fn json_target(key: &str, value: i64) -> Value {
    let mut object = Map::new();
    object.insert(key.to_string(), Value::Number(value.into()));
    Value::Object(object)
}

#[cfg(test)]
mod tests {
    use super::QqAdapter;
    use crate::types::{GatewayPayload, OP_DISPATCH};
    use nuono_app::platform::{MessageType, UnifiedEvent};
    use serde_json::{Value, json};

    fn payload(event: &str, data: Value) -> GatewayPayload {
        GatewayPayload {
            id: Some("event-envelope".into()),
            op: OP_DISPATCH,
            d: Some(data),
            s: Some(8),
            t: Some(event.into()),
        }
    }

    #[test]
    fn converts_group_at_and_preserves_native_ids() {
        let adapter = QqAdapter::new("app", "secret").with_self_id(7);
        let event = adapter
            .convert_payload(&payload(
                "GROUP_AT_MESSAGE_CREATE",
                json!({
                    "id": "msg-1",
                    "event_id": "evt-1",
                    "group_openid": "group-a",
                    "author": {"member_openid": "user-a", "username": "A"},
                    "content": "hello"
                }),
            ))
            .expect("message");
        let UnifiedEvent::Message(message) = event else {
            panic!("message")
        };
        assert_eq!(message.message_type, MessageType::Group);
        assert_eq!(message.raw["msg_id"], "msg-1");
        assert_eq!(message.raw["event_id"], "event-envelope");
        assert_eq!(message.raw["group_openid"], "group-a");
        assert_eq!(message.raw["native_user_openid"], "user-a");
    }

    #[test]
    fn message_id_falls_back_from_data_to_envelope_and_sequence() {
        let adapter = QqAdapter::new("app", "secret");
        let message_id = |payload: GatewayPayload| {
            let UnifiedEvent::Message(message) =
                adapter.convert_payload(&payload).expect("message")
            else {
                panic!("message")
            };
            message.message_id
        };
        let data = |extra: Value| {
            let mut value = json!({
                "group_openid": "group-a",
                "author": {"member_openid": "user-a"},
                "content": "hello"
            });
            value
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            value
        };

        assert_eq!(
            message_id(payload("GROUP_MESSAGE_CREATE", data(json!({"id": "d-id"})))),
            "d-id"
        );
        assert_eq!(
            message_id(payload(
                "GROUP_MESSAGE_CREATE",
                data(json!({"msg_id": "d-msg-id"}))
            )),
            "d-msg-id"
        );
        assert_eq!(
            message_id(payload("GROUP_MESSAGE_CREATE", data(json!({})))),
            "event-envelope"
        );

        let mut sequence_payload = payload("GROUP_MESSAGE_CREATE", data(json!({})));
        sequence_payload.id = None;
        assert_eq!(message_id(sequence_payload), "event-8");
    }

    #[test]
    fn isolates_group_and_c2c_ids() {
        assert_ne!(
            QqAdapter::stable_id("qq-group-user", "same"),
            QqAdapter::stable_id("qq-c2c-user", "same")
        );
        assert!(QqAdapter::stable_id("scope", "id") > 0);
    }

    #[test]
    fn converts_c2c_without_channel_support() {
        let adapter = QqAdapter::new("app", "secret");
        let event = adapter
            .convert_payload(&payload(
                "C2C_MESSAGE_CREATE",
                json!({
                    "id": "msg-2",
                    "author": {"user_openid": "user-b"},
                    "content": "private"
                }),
            ))
            .expect("message");
        let UnifiedEvent::Message(message) = event else {
            panic!("message")
        };
        assert_eq!(message.message_type, MessageType::Private);
        assert!(message.group_id.is_none());
        assert!(
            adapter
                .convert_payload(&payload("AT_MESSAGE_CREATE", json!({})))
                .is_none()
        );
    }
}
