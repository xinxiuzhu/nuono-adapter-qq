use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

fn deserialize_i64_from_string_or_number<'de, D>(deserializer: D) -> Result<i64, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    match value {
        Value::Number(number) => number
            .as_i64()
            .ok_or_else(|| serde::de::Error::custom("expires_in is outside i64 range")),
        Value::String(value) => value.parse().map_err(serde::de::Error::custom),
        _ => Err(serde::de::Error::custom(
            "expires_in must be a string or integer",
        )),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GatewayPayload {
    #[serde(default)]
    pub id: Option<String>,
    pub op: i32,
    #[serde(default)]
    pub d: Option<Value>,
    #[serde(default)]
    pub s: Option<i64>,
    #[serde(default)]
    pub t: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GatewayHello {
    pub heartbeat_interval: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GatewayReady {
    pub session_id: String,
    #[serde(default)]
    pub user: Option<BotUser>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotUser {
    pub id: String,
    #[serde(default)]
    pub username: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccessTokenResponse {
    pub access_token: String,
    #[serde(deserialize_with = "deserialize_i64_from_string_or_number")]
    pub expires_in: i64,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub error_description: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GatewayResponse {
    pub url: String,
    #[serde(default)]
    pub shards: Option<i64>,
    #[serde(default)]
    pub session_start_limit: Option<SessionStartLimit>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionStartLimit {
    #[serde(default)]
    pub total: Option<i64>,
    #[serde(default)]
    pub remaining: Option<i64>,
    #[serde(default)]
    pub reset_after: Option<i64>,
    #[serde(default)]
    pub max_concurrency: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotInfo {
    pub id: String,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub member_nickname: Option<String>,
    #[serde(default)]
    pub member_role: Option<String>,
    #[serde(default)]
    pub union_openid: Option<String>,
    #[serde(default)]
    pub avatar: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupMessage {
    #[serde(default)]
    pub id: Option<String>,
    pub content: String,
    #[serde(default)]
    pub timestamp: Option<String>,
    #[serde(default)]
    pub author: Option<Author>,
    pub group_openid: String,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
    #[serde(default)]
    pub mentions: Vec<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupAtMessage {
    #[serde(flatten)]
    pub message: GroupMessage,
    #[serde(default)]
    pub event_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct C2cMessage {
    #[serde(default)]
    pub id: Option<String>,
    pub content: String,
    #[serde(default)]
    pub timestamp: Option<String>,
    #[serde(default)]
    pub author: Option<Author>,
    pub author_user_openid: String,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
    #[serde(default)]
    pub mentions: Vec<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Author {
    #[serde(default)]
    pub user_openid: Option<String>,
    #[serde(default)]
    pub member_openid: Option<String>,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub member_nickname: Option<String>,
    #[serde(default)]
    pub member_role: Option<String>,
    #[serde(default)]
    pub union_openid: Option<String>,
    #[serde(default)]
    pub avatar: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Attachment {
    #[serde(default)]
    pub content_type: Option<String>,
    #[serde(default)]
    pub filename: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub width: Option<i64>,
    #[serde(default)]
    pub height: Option<i64>,
    #[serde(default)]
    pub voice_wav_url: Option<String>,
    #[serde(default)]
    pub asr_refer_text: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SendMessageResponse {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub timestamp: Option<String>,
    #[serde(flatten)]
    pub extra: std::collections::HashMap<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaUploadResponse {
    #[serde(default)]
    pub file_info: Option<String>,
    /// 平台返回的原生文件标识（`file_uuid`），可在当前接收方范围与有效期内复用。
    #[serde(default)]
    pub file_uuid: Option<String>,
    /// 服务端返回的资源有效时长（秒）；0 表示未声明固定过期时间。
    #[serde(default)]
    pub ttl: Option<u64>,
    /// 分片媒体上传成功后由平台返回的临时下载链接（`raw_url`）。
    #[serde(default)]
    pub raw_url: Option<String>,
    /// 当 `srv_send_msg=true` 由上传接口直接下发消息时，返回对应的消息 ID。
    #[serde(default)]
    pub id: Option<String>,
    #[serde(flatten)]
    pub extra: std::collections::HashMap<String, Value>,
}

pub const OP_DISPATCH: i32 = 0;
pub const OP_HEARTBEAT: i32 = 1;
pub const OP_IDENTIFY: i32 = 2;
pub const OP_RESUME: i32 = 6;
pub const OP_RECONNECT: i32 = 7;
pub const OP_INVALID_SESSION: i32 = 9;
pub const OP_HELLO: i32 = 10;
pub const OP_HEARTBEAT_ACK: i32 = 11;
pub const OP_HTTP_CALLBACK_ACK: i32 = 12;
pub const OP_CALLBACK_VALIDATION: i32 = 13;

pub const EVENT_GROUP_AT_MESSAGE_CREATE: &str = "GROUP_AT_MESSAGE_CREATE";
pub const EVENT_GROUP_MESSAGE_CREATE: &str = "GROUP_MESSAGE_CREATE";
pub const EVENT_C2C_MESSAGE_CREATE: &str = "C2C_MESSAGE_CREATE";
pub const EVENT_GROUP_ADD_ROBOT: &str = "GROUP_ADD_ROBOT";
pub const EVENT_GROUP_DEL_ROBOT: &str = "GROUP_DEL_ROBOT";
pub const EVENT_GROUP_MSG_REJECT: &str = "GROUP_MSG_REJECT";
pub const EVENT_GROUP_MSG_RECEIVE: &str = "GROUP_MSG_RECEIVE";
pub const EVENT_GROUP_MEMBER_ADD: &str = "GROUP_MEMBER_ADD";
pub const EVENT_GROUP_MEMBER_REMOVE: &str = "GROUP_MEMBER_REMOVE";
pub const EVENT_GROUP_JOIN_REQUEST: &str = "GROUP_JOIN_REQUEST";
pub const EVENT_INTERACTION_CREATE: &str = "INTERACTION_CREATE";
pub const EVENT_FRIEND_ADD: &str = "FRIEND_ADD";
pub const EVENT_FRIEND_DEL: &str = "FRIEND_DEL";
pub const EVENT_C2C_MSG_REJECT: &str = "C2C_MSG_REJECT";
pub const EVENT_C2C_MSG_RECEIVE: &str = "C2C_MSG_RECEIVE";

#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum DispatchEvent {
    Ready(GatewayReady),
    Resumed(Value),
    GroupAtMessage(GroupAtMessage),
    GroupMessage(GroupMessage),
    C2cMessage(C2cMessage),
    Unknown { event_type: String, data: Value },
}

impl GatewayPayload {
    pub fn dispatch_event(&self) -> Option<Result<DispatchEvent, serde_json::Error>> {
        if self.op != OP_DISPATCH {
            return None;
        }
        let event_type = self.t.clone().unwrap_or_default();
        let data = self.d.clone().unwrap_or(Value::Null);
        Some(match event_type.as_str() {
            "READY" => serde_json::from_value(data).map(DispatchEvent::Ready),
            "RESUMED" => Ok(DispatchEvent::Resumed(data)),
            EVENT_GROUP_AT_MESSAGE_CREATE => {
                serde_json::from_value(data).map(DispatchEvent::GroupAtMessage)
            }
            EVENT_GROUP_MESSAGE_CREATE => {
                serde_json::from_value(data).map(DispatchEvent::GroupMessage)
            }
            EVENT_C2C_MESSAGE_CREATE => serde_json::from_value(data).map(DispatchEvent::C2cMessage),
            _ => Ok(DispatchEvent::Unknown { event_type, data }),
        })
    }
}

pub const INTENT_GROUP_MEMBER_EVENT: i64 = 1 << 24;
pub const INTENT_GROUP_AND_C2C_MESSAGE: i64 = 1 << 25;

#[cfg(test)]
mod tests {
    use super::{AccessTokenResponse, DispatchEvent, GatewayPayload, OP_DISPATCH};

    #[test]
    fn token_expiration_accepts_string_or_number() {
        let string_value: AccessTokenResponse = serde_json::from_value(serde_json::json!({
            "access_token": "token",
            "expires_in": "7200"
        }))
        .expect("string expires_in");
        let number_value: AccessTokenResponse = serde_json::from_value(serde_json::json!({
            "access_token": "token",
            "expires_in": 7200
        }))
        .expect("numeric expires_in");
        assert_eq!(string_value.expires_in, 7200);
        assert_eq!(number_value.expires_in, 7200);
    }

    #[test]
    fn unknown_dispatch_preserves_event_type_and_data() {
        let payload = GatewayPayload {
            id: Some("event".into()),
            op: OP_DISPATCH,
            d: Some(serde_json::json!({"new_field": true})),
            s: Some(1),
            t: Some("FUTURE_EVENT".into()),
        };
        let DispatchEvent::Unknown { event_type, data } =
            payload.dispatch_event().unwrap().unwrap()
        else {
            panic!("unknown event")
        };
        assert_eq!(event_type, "FUTURE_EVENT");
        assert_eq!(data, serde_json::json!({"new_field": true}));
    }
}
