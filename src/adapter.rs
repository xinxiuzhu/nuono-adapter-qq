use async_trait::async_trait;
use nuono_app::platform::normalization::NoticeKind;
use nuono_app::platform::{
    Action, ActionTarget, AdapterCapabilities, MessageType, PlatformAdapter, SenderInfo,
    UnifiedEvent, UnifiedMessage, UnifiedNotice, UnifiedRequest, UnifiedSegment,
};
use nuono_error::{NuonoError, Result};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicI64, Ordering};

use crate::client::{QqClient, QqClientConfig};
use crate::types::{
    EVENT_C2C_MESSAGE_CREATE, EVENT_C2C_MSG_RECEIVE, EVENT_C2C_MSG_REJECT, EVENT_FRIEND_ADD,
    EVENT_FRIEND_DEL, EVENT_GROUP_ADD_ROBOT, EVENT_GROUP_AT_MESSAGE_CREATE, EVENT_GROUP_DEL_ROBOT,
    EVENT_GROUP_JOIN_REQUEST, EVENT_GROUP_MEMBER_ADD, EVENT_GROUP_MEMBER_REMOVE,
    EVENT_GROUP_MESSAGE_CREATE, EVENT_GROUP_MSG_RECEIVE, EVENT_GROUP_MSG_REJECT,
    EVENT_INTERACTION_CREATE, GatewayPayload, OP_DISPATCH,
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

    /// 提取 QQ 官方结构化卡片（`ark_data` 及非引用消息元素内的 `ark_data`）为统一 `json` 消息段，
    /// 供链接解析插件等下游能力通过标准 `json` 段读取卡片字段。
    fn extract_ark_segments(data: &Value, segments: &mut Vec<UnifiedSegment>) {
        let message_type = data.get("message_type").and_then(Value::as_i64);
        let is_reply = message_type == Some(103);
        let mut raw_cards: Vec<&Value> = Vec::new();
        if let Some(ark) = data.get("ark_data").filter(|value| !value.is_null()) {
            raw_cards.push(ark);
        } else if message_type == Some(3)
            && let Some(ark) = data.get("ark").filter(|value| !value.is_null())
        {
            raw_cards.push(ark);
        }
        if !is_reply
            && let Some(elements) = data.get("msg_elements")
        {
            Self::collect_element_arks(elements, &mut raw_cards, 0);
        }

        if message_type == Some(3) || !raw_cards.is_empty() {
            let top_keys: Vec<&str> = data
                .as_object()
                .map(|map| map.keys().map(String::as_str).collect())
                .unwrap_or_default();
            let first = raw_cards.first().copied();
            let ark_type = first
                .and_then(|card| card.get("ark_type"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let ark_name = first
                .and_then(|card| card.get("ark_name"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let field_keys: Vec<&str> = first
                .and_then(|card| card.get("fields"))
                .and_then(Value::as_object)
                .map(|map| map.keys().map(String::as_str).collect())
                .unwrap_or_default();
            tracing::debug!(
                message_type = ?message_type,
                card_count = raw_cards.len(),
                ark_type,
                ark_name,
                ?top_keys,
                ?field_keys,
                "收到 QQ 官方结构化卡片消息"
            );
        }

        for card in raw_cards {
            let normalized = match card {
                Value::String(raw) => serde_json::from_str::<Value>(raw)
                    .unwrap_or_else(|_| serde_json::json!({ "data": raw })),
                other => other.clone(),
            };
            segments.push(UnifiedSegment::Custom {
                type_name: "json".to_owned(),
                data: normalized,
            });
        }
    }

    fn collect_element_arks<'a>(value: &'a Value, out: &mut Vec<&'a Value>, depth: usize) {
        if depth > 4 {
            return;
        }
        let elements = match value {
            Value::Array(items) => items.as_slice(),
            Value::Object(_) => std::slice::from_ref(value),
            _ => return,
        };
        for element in elements {
            if let Some(ark) = element.get("ark_data").filter(|v| !v.is_null()) {
                out.push(ark);
            } else if element.get("message_type").and_then(Value::as_i64) == Some(3)
                && let Some(ark) = element.get("ark").filter(|v| !v.is_null())
            {
                out.push(ark);
            }
            if let Some(nested) = element.get("msg_elements") {
                Self::collect_element_arks(nested, out, depth + 1);
            }
        }
    }

    /// 解析 QQ 官方入站引用消息（`message_type == 103`、`message_scene.ext` 中的 `ref_msg_idx`、
    /// `message_reference` 与 `msg_elements`），构造统一 `UnifiedSegment::Reply` 快照段。
    fn extract_reply_segment(data: &Value) -> Option<UnifiedSegment> {
        let is_reply_type = data.get("message_type").and_then(Value::as_i64) == Some(103);
        let ref_from_reference = data
            .get("message_reference")
            .and_then(|r| Self::string(r, "message_id").or_else(|| Self::string(r, "id")));
        let ref_from_scene = data
            .get("message_scene")
            .and_then(|scene| scene.get("ext"))
            .and_then(Value::as_array)
            .and_then(|entries| {
                entries.iter().find_map(|entry| {
                    let raw = entry.as_str()?;
                    let value = raw.strip_prefix("ref_msg_idx=")?.trim();
                    (!value.is_empty()).then(|| value.to_owned())
                })
            });

        let mut texts = Vec::new();
        let mut images = Vec::new();
        let mut sender_id = data.get("message_reference").and_then(|r| {
            Self::string(r, "author_id")
                .or_else(|| Self::string(r, "member_openid"))
                .or_else(|| Self::string(r, "user_openid"))
        });
        let mut element_id = None;
        if let Some(elements) = data.get("msg_elements") {
            Self::collect_reply_elements(
                elements,
                &mut texts,
                &mut images,
                &mut sender_id,
                &mut element_id,
                0,
            );
        }

        let message_id = ref_from_reference.or(ref_from_scene).or(element_id);
        let text = (!texts.is_empty()).then(|| texts.join("\n"));

        if !is_reply_type && message_id.is_none() {
            return None;
        }
        let message_id = match message_id {
            Some(id) => id,
            None if text.is_some() || !images.is_empty() => String::new(),
            None => return None,
        };

        Some(UnifiedSegment::Reply {
            message_id,
            text,
            sender_id,
            images,
        })
    }

    fn collect_reply_elements(
        value: &Value,
        texts: &mut Vec<String>,
        images: &mut Vec<String>,
        sender_id: &mut Option<String>,
        element_id: &mut Option<String>,
        depth: usize,
    ) {
        if depth > 4 {
            return;
        }
        let elements = match value {
            Value::Array(items) => items.as_slice(),
            Value::Object(_) => std::slice::from_ref(value),
            _ => return,
        };
        for element in elements {
            if element_id.is_none() {
                *element_id =
                    Self::string(element, "id").or_else(|| Self::string(element, "msg_id"));
            }
            if sender_id.is_none() {
                *sender_id = Self::string(element, "author_user_openid").or_else(|| {
                    element.get("author").and_then(|author| {
                        Self::string(author, "member_openid")
                            .or_else(|| Self::string(author, "user_openid"))
                            .or_else(|| Self::string(author, "id"))
                    })
                });
            }
            if let Some(content) = Self::string(element, "content") {
                let trimmed = content.trim();
                if !trimmed.is_empty() {
                    texts.push(trimmed.to_owned());
                }
            }
            if let Some(ark) = element.get("ark_data") {
                if let Some(jump_url) = ark
                    .get("fields")
                    .and_then(|fields| {
                        ["jump_url", "jumpUrl", "qqdocurl", "url", "link"]
                            .into_iter()
                            .find_map(|key| Self::string(fields, key))
                    })
                    .filter(|url| !url.trim().is_empty())
                    && !texts.iter().any(|existing| existing.contains(&jump_url))
                {
                    texts.push(jump_url);
                } else if texts.is_empty()
                    && let Some(prompt) = Self::string(ark, "prompt")
                    && !prompt.trim().is_empty()
                {
                    texts.push(prompt.trim().to_owned());
                }
            }
            if let Some(attachments) = element.get("attachments").and_then(Value::as_array) {
                for attachment in attachments {
                    let content_type = Self::string(attachment, "content_type").unwrap_or_default();
                    if !content_type.starts_with("image/") {
                        continue;
                    }
                    if let Some(url) = Self::string(attachment, "url")
                        && !images.contains(&url)
                    {
                        images.push(url);
                    }
                }
            }
            if let Some(nested) = element.get("msg_elements") {
                Self::collect_reply_elements(
                    nested,
                    texts,
                    images,
                    sender_id,
                    element_id,
                    depth + 1,
                );
            }
        }
    }

    fn parse_timestamp(data: &Value) -> i64 {
        data.get("timestamp")
            .and_then(|value| match value {
                Value::Number(num) => num.as_i64(),
                Value::String(text) => text.parse::<i64>().ok().or_else(|| {
                    chrono::DateTime::parse_from_rfc3339(text)
                        .ok()
                        .map(|time| time.timestamp())
                }),
                _ => None,
            })
            .unwrap_or_default()
    }

    fn convert_robot_membership_notice(
        &self,
        payload: &GatewayPayload,
        event_type: &str,
        data: &Value,
    ) -> Option<UnifiedEvent> {
        let (kind, is_group) = match event_type {
            EVENT_GROUP_ADD_ROBOT => (NoticeKind::BotJoined, true),
            EVENT_GROUP_DEL_ROBOT => (NoticeKind::BotLeft, true),
            EVENT_GROUP_MSG_REJECT | EVENT_GROUP_MSG_RECEIVE => (
                NoticeKind::Custom {
                    kind: event_type.to_ascii_lowercase(),
                    data: data.clone(),
                    raw: data.clone(),
                },
                true,
            ),
            EVENT_FRIEND_ADD => (NoticeKind::BotJoined, false),
            EVENT_FRIEND_DEL => (NoticeKind::BotLeft, false),
            EVENT_C2C_MSG_REJECT | EVENT_C2C_MSG_RECEIVE => (
                NoticeKind::Custom {
                    kind: event_type.to_ascii_lowercase(),
                    data: data.clone(),
                    raw: data.clone(),
                },
                false,
            ),
            _ => return None,
        };
        let native_id = payload
            .id
            .clone()
            .or_else(|| Self::string(data, "event_id"))
            .unwrap_or_else(|| format!("event-{}", payload.s.unwrap_or_default()));
        let mut raw = Self::raw_with_ids(payload, data, &native_id);
        let (group_id, actor_id) = if is_group {
            let group = Self::string(data, "group_openid")?;
            let operator = Self::string(data, "op_member_openid");
            if let Value::Object(ref mut map) = raw {
                map.insert("native_group_openid".into(), Value::String(group.clone()));
                if let Some(op) = &operator {
                    map.insert("native_user_openid".into(), Value::String(op.clone()));
                }
            }
            (Some(group), operator)
        } else {
            let user = Self::string(data, "openid")?;
            if let Value::Object(ref mut map) = raw {
                map.insert("native_user_openid".into(), Value::String(user.clone()));
            }
            (None, Some(user))
        };
        let target_id = (!self.app_id.is_empty()).then(|| self.app_id.clone());
        let notice = UnifiedNotice::new(
            self.current_self_id(),
            kind,
            event_type.to_ascii_lowercase(),
            "",
            raw,
        )
        .with_actor(actor_id)
        .with_target(target_id)
        .with_group(group_id)
        .with_time(Self::parse_timestamp(data));
        Some(UnifiedEvent::Notice(notice))
    }

    fn convert_group_member_notice(
        &self,
        payload: &GatewayPayload,
        event_type: &str,
        data: &Value,
    ) -> Option<UnifiedEvent> {
        let kind = match event_type {
            EVENT_GROUP_MEMBER_ADD => NoticeKind::MemberJoined,
            EVENT_GROUP_MEMBER_REMOVE => NoticeKind::MemberLeft,
            _ => return None,
        };
        let group = Self::string(data, "group_openid")?;
        let member =
            Self::string(data, "member_openid").or_else(|| Self::string(data, "user_openid"))?;
        let native_id = payload
            .id
            .clone()
            .or_else(|| Self::string(data, "event_id"))
            .unwrap_or_else(|| format!("event-{}", payload.s.unwrap_or_default()));
        let mut raw = Self::raw_with_ids(payload, data, &native_id);
        if let Value::Object(ref mut map) = raw {
            map.insert("native_group_openid".into(), Value::String(group.clone()));
            map.insert("native_user_openid".into(), Value::String(member.clone()));
        }
        let notice = UnifiedNotice::new(
            self.current_self_id(),
            kind,
            event_type.to_ascii_lowercase(),
            "",
            raw,
        )
        .with_target(Some(member))
        .with_group(Some(group))
        .with_time(Self::parse_timestamp(data));
        Some(UnifiedEvent::Notice(notice))
    }

    fn convert_group_join_request(
        &self,
        payload: &GatewayPayload,
        data: &Value,
    ) -> Option<UnifiedEvent> {
        let group = Self::string(data, "group_openid")?;
        let member =
            Self::string(data, "member_openid").or_else(|| Self::string(data, "user_openid"))?;
        let join_request_id = Self::string(data, "join_request_id")?;
        let native_id = payload
            .id
            .clone()
            .or_else(|| Self::string(data, "event_id"))
            .unwrap_or_else(|| join_request_id.clone());
        let mut raw = Self::raw_with_ids(payload, data, &native_id);
        if let Value::Object(ref mut map) = raw {
            map.insert("native_group_openid".into(), Value::String(group.clone()));
            map.insert("native_user_openid".into(), Value::String(member.clone()));
            map.insert("flag".into(), Value::String(join_request_id));
            map.insert(
                "group_id".into(),
                Value::Number(Self::stable_id("qq-group", &group).into()),
            );
            map.insert(
                "user_id".into(),
                Value::Number(Self::stable_id("qq-user", &member).into()),
            );
        }
        Some(UnifiedEvent::Request(UnifiedRequest {
            self_id: self.current_self_id(),
            request_type: "group".to_owned(),
            sub_type: "add".to_owned(),
            raw,
        }))
    }

    pub fn convert_payload(&self, payload: &GatewayPayload) -> Option<UnifiedEvent> {
        if payload.t.as_deref() == Some(EVENT_INTERACTION_CREATE) {
            return self.convert_interaction(payload);
        }
        if payload.op != OP_DISPATCH {
            return None;
        }
        let event_type = payload.t.as_deref()?;
        let data = payload.d.as_ref()?;
        if matches!(
            event_type,
            EVENT_GROUP_ADD_ROBOT
                | EVENT_GROUP_DEL_ROBOT
                | EVENT_GROUP_MSG_REJECT
                | EVENT_GROUP_MSG_RECEIVE
                | EVENT_FRIEND_ADD
                | EVENT_FRIEND_DEL
                | EVENT_C2C_MSG_REJECT
                | EVENT_C2C_MSG_RECEIVE
        ) {
            return self.convert_robot_membership_notice(payload, event_type, data);
        }
        if matches!(
            event_type,
            EVENT_GROUP_MEMBER_ADD | EVENT_GROUP_MEMBER_REMOVE
        ) {
            return self.convert_group_member_notice(payload, event_type, data);
        }
        if event_type == EVENT_GROUP_JOIN_REQUEST {
            return self.convert_group_join_request(payload, data);
        }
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
        let self_id = self.current_self_id();
        let self_id_text = (self_id != 0).then(|| self_id.to_string());
        let canonical_bot_id = if !self.app_id.is_empty() {
            Some(self.app_id.as_str())
        } else {
            self_id_text.as_deref()
        };
        let mut segments = parse_content_segments(&content);
        // 收集 QQ 官方在正文与 mentions 中用来指代当前机器人的全部别名（数字 self_id 与
        // mentions 里 is_you=true 的 member_openid / user_openid / id），统一归并到 app_id，
        // 避免按钮触发的 GROUP_MESSAGE_CREATE 在句首残留伪装成普通群员的 @openid 并在句尾重复追加 @机器人。
        let mut bot_aliases = Vec::new();
        if let Some(numeric_self_id) = self_id_text.as_deref() {
            bot_aliases.push(numeric_self_id.to_owned());
        }
        if let Some(mentions) = data.get("mentions").and_then(Value::as_array) {
            for item in mentions {
                if item.get("is_you").and_then(Value::as_bool).unwrap_or(false) {
                    for key in ["member_openid", "user_openid", "id"] {
                        if let Some(alias) = Self::string(item, key)
                            && !alias.trim().is_empty()
                            && !bot_aliases.contains(&alias)
                        {
                            bot_aliases.push(alias);
                        }
                    }
                }
            }
        }
        if let Some(bot_id) = canonical_bot_id
            && !bot_aliases.is_empty()
        {
            for segment in &mut segments {
                if let UnifiedSegment::AtUser { user_id } = segment
                    && bot_aliases.iter().any(|alias| alias == user_id)
                {
                    *user_id = bot_id.to_owned();
                }
            }
        }
        // QQ 官方群 @ 机器人事件（GROUP_AT_MESSAGE_CREATE）通常会提前剥离正文里的 @机器人，
        // 若段列表中未显式包含指向当前机器人的 AtUser，则在队首补齐，供触发器、Agent 与日志统一识别。
        if event_type == EVENT_GROUP_AT_MESSAGE_CREATE
            && let Some(bot_id) = canonical_bot_id
        {
            let already_mentions_bot = segments.iter().any(|segment| {
                matches!(segment, UnifiedSegment::AtUser { user_id } if user_id == bot_id)
            });
            if !already_mentions_bot {
                segments.insert(
                    0,
                    UnifiedSegment::AtUser {
                        user_id: bot_id.to_string(),
                    },
                );
            }
        }
        // 解析 GROUP_AT_MESSAGE_CREATE / GROUP_MESSAGE_CREATE 下发的 `mentions` 数组，去重补齐到段列表。
        if let Some(mentions) = data.get("mentions").and_then(Value::as_array) {
            for item in mentions {
                if Self::string(item, "scope")
                    .as_deref()
                    .is_some_and(|scope| scope.eq_ignore_ascii_case("all"))
                {
                    if !segments
                        .iter()
                        .any(|segment| matches!(segment, UnifiedSegment::AtAll))
                    {
                        segments.push(UnifiedSegment::AtAll);
                    }
                    continue;
                }
                let is_you = item.get("is_you").and_then(Value::as_bool).unwrap_or(false);
                let mentioned_id = if is_you && !self.app_id.is_empty() {
                    Some(self.app_id.clone())
                } else {
                    Self::string(item, "member_openid")
                        .or_else(|| Self::string(item, "user_openid"))
                        .or_else(|| Self::string(item, "id"))
                        .filter(|id| !id.trim().is_empty())
                };
                let Some(mentioned_id) = mentioned_id else {
                    continue;
                };
                let already_present = segments.iter().any(|segment| {
                    matches!(segment, UnifiedSegment::AtUser { user_id } if user_id == &mentioned_id)
                });
                if !already_present {
                    segments.push(UnifiedSegment::AtUser {
                        user_id: mentioned_id,
                    });
                }
            }
        }
        Self::attachments(data, &mut segments);
        Self::extract_ark_segments(data, &mut segments);
        if let Some(reply) = Self::extract_reply_segment(data) {
            segments.insert(0, reply);
        }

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
        let card = author.and_then(|a| Self::string(a, "member_nickname"));
        let role = author.and_then(|a| Self::string(a, "member_role"));
        let timestamp = Self::string(data, "timestamp")
            .and_then(|value| {
                value.parse::<i64>().ok().or_else(|| {
                    chrono::DateTime::parse_from_rfc3339(&value)
                        .ok()
                        .map(|time| time.timestamp())
                })
            })
            .unwrap_or_default();
        let user_id = Self::stable_id("qq-user", &native_user);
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
                card,
                role,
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
            group_ban: true,
            group_kick: true,
            handle_request: true,
            custom_action: true,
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

/// 将 QQ 官方消息正文里的 `<@ID>`、`<@!ID>`、`<@all>`、`<@everyone>`、
/// `<qqbot-at-user id="ID" />` 与 `<qqbot-at-everyone />` 拆分为交错的文本与提及段，
/// 不误伤 `<faceType=6,...>` 这类 QQ 官方表情标签。
fn parse_content_segments(content: &str) -> Vec<UnifiedSegment> {
    if content.is_empty() {
        return Vec::new();
    }
    let mut segments = Vec::new();
    let mut cursor = 0;
    let mut scan = 0;

    while scan < content.len() {
        let Some(rel) = content[scan..].find('<') else {
            break;
        };
        let start = scan + rel;
        let rest = &content[start..];

        if let Some(after_at) = rest.strip_prefix("<@") {
            let Some(close_rel) = after_at.find('>') else {
                break;
            };
            let end = start + 2 + close_rel + 1;
            let raw_target = &after_at[..close_rel];
            let target = raw_target.strip_prefix('!').unwrap_or(raw_target);
            if is_valid_qq_mention_target(target) {
                if start > cursor {
                    segments.push(UnifiedSegment::Text {
                        text: content[cursor..start].to_string(),
                    });
                }
                if raw_target.eq_ignore_ascii_case("everyone")
                    || raw_target.eq_ignore_ascii_case("all")
                {
                    segments.push(UnifiedSegment::AtAll);
                } else {
                    segments.push(UnifiedSegment::AtUser {
                        user_id: target.to_string(),
                    });
                }
                cursor = end;
                scan = end;
                continue;
            }
        } else if let Some(after_tag) = rest.strip_prefix("<qqbot-at-everyone")
            && let Some(close_rel) = after_tag.find('>')
        {
            let inner = after_tag[..close_rel].trim();
            if inner.is_empty() || inner == "/" {
                let end = start + "<qqbot-at-everyone".len() + close_rel + 1;
                if start > cursor {
                    segments.push(UnifiedSegment::Text {
                        text: content[cursor..start].to_string(),
                    });
                }
                segments.push(UnifiedSegment::AtAll);
                cursor = end;
                scan = end;
                continue;
            }
        } else if let Some(after_tag) = rest.strip_prefix("<qqbot-at-user")
            && let Some(close_rel) = after_tag.find('>')
        {
            let inner = &after_tag[..close_rel];
            if let Some(id_pos) = inner.find("id=\"") {
                let id_tail = &inner[id_pos + 4..];
                if let Some(quote_end) = id_tail.find('"') {
                    let target = &id_tail[..quote_end];
                    if is_valid_qq_mention_target(target) {
                        let end = start + "<qqbot-at-user".len() + close_rel + 1;
                        if start > cursor {
                            segments.push(UnifiedSegment::Text {
                                text: content[cursor..start].to_string(),
                            });
                        }
                        segments.push(UnifiedSegment::AtUser {
                            user_id: target.to_string(),
                        });
                        cursor = end;
                        scan = end;
                        continue;
                    }
                }
            }
        }

        scan = start + 1;
    }

    if cursor < content.len() {
        segments.push(UnifiedSegment::Text {
            text: content[cursor..].to_string(),
        });
    }
    segments
}

fn is_valid_qq_mention_target(target: &str) -> bool {
    !target.is_empty()
        && target.len() <= 128
        && target
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

#[cfg(test)]
mod tests {
    use super::QqAdapter;
    use crate::types::{GatewayPayload, OP_DISPATCH};
    use nuono_app::platform::{MessageType, UnifiedEvent, UnifiedSegment};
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

    fn segment_summary(segments: &[UnifiedSegment]) -> Vec<(&'static str, String)> {
        segments
            .iter()
            .map(|segment| match segment {
                UnifiedSegment::Text { text } => ("text", text.clone()),
                UnifiedSegment::AtUser { user_id } => ("at", user_id.clone()),
                UnifiedSegment::AtAll => ("at_all", String::new()),
                other => ("other", format!("{other:?}")),
            })
            .collect()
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
        assert_eq!(
            segment_summary(&message.segments),
            vec![("at", "app".into()), ("text", "hello".into())]
        );
    }

    #[test]
    fn group_at_does_not_duplicate_existing_bot_mention_and_normalizes_numeric_self_id() {
        let adapter = QqAdapter::new("102030", "secret").with_self_id(8447102277510368683);

        let with_app_mention = adapter
            .convert_payload(&payload(
                "GROUP_AT_MESSAGE_CREATE",
                json!({
                    "id": "msg-app",
                    "group_openid": "group-a",
                    "author": {"member_openid": "user-a"},
                    "content": "<@!102030> /help"
                }),
            ))
            .expect("message");
        let UnifiedEvent::Message(msg_app) = with_app_mention else {
            panic!("message")
        };
        assert_eq!(msg_app.content, "<@!102030> /help");
        assert_eq!(
            segment_summary(&msg_app.segments),
            vec![("at", "102030".into()), ("text", " /help".into())]
        );

        let with_numeric_self = adapter
            .convert_payload(&payload(
                "GROUP_AT_MESSAGE_CREATE",
                json!({
                    "id": "msg-self",
                    "group_openid": "group-a",
                    "author": {"member_openid": "user-a"},
                    "content": "<@!8447102277510368683> 你好"
                }),
            ))
            .expect("message");
        let UnifiedEvent::Message(msg_self) = with_numeric_self else {
            panic!("message")
        };
        assert_eq!(
            segment_summary(&msg_self.segments),
            vec![("at", "102030".into()), ("text", " 你好".into())]
        );
    }

    #[test]
    fn parses_group_member_mentions_everyone_and_preserves_face_tags() {
        let adapter = QqAdapter::new("102030", "secret");
        let event = adapter
            .convert_payload(&payload(
                "GROUP_MESSAGE_CREATE",
                json!({
                    "id": "msg-face",
                    "group_openid": "group-a",
                    "author": {"member_openid": "user-a"},
                    "content": "<@B7E7DFB352E16726DC31B0DD5D0E1D88> 看看 <@everyone> <faceType=6,faceId=\"0\",ext=\"eyJ0ZXh0IjoiIn0=\">"
                }),
            ))
            .expect("message");
        let UnifiedEvent::Message(message) = event else {
            panic!("message")
        };
        assert_eq!(
            segment_summary(&message.segments),
            vec![
                ("at", "B7E7DFB352E16726DC31B0DD5D0E1D88".into()),
                ("text", " 看看 ".into()),
                ("at_all", String::new()),
                (
                    "text",
                    " <faceType=6,faceId=\"0\",ext=\"eyJ0ZXh0IjoiIn0=\">".into()
                ),
            ]
        );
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
    fn unifies_group_and_c2c_user_ids_while_separating_groups() {
        assert_eq!(
            QqAdapter::stable_id("qq-user", "same"),
            QqAdapter::stable_id("qq-user", "same")
        );
        assert_ne!(
            QqAdapter::stable_id("qq-user", "same"),
            QqAdapter::stable_id("qq-group", "same")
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

    #[test]
    fn maps_robot_group_and_friend_membership_events_to_typed_notices() {
        use nuono_app::platform::normalization::{
            BotIdentity, ConversationRef, IdentityKind, IdentityRef, IdentityScheme, NoticeKind,
            Platform, Utc,
        };

        let adapter = QqAdapter::new("app-1", "secret").with_self_id(7);
        let bot = BotIdentity::new(
            "qq-inst",
            IdentityRef::new(
                Platform::QqOfficial,
                IdentityKind::Bot,
                IdentityScheme::AppId,
                "app-1",
                None::<String>,
            )
            .unwrap(),
            None,
        )
        .unwrap();
        let now = Utc::now();

        let add_group = adapter
            .convert_payload(&payload(
                "GROUP_ADD_ROBOT",
                json!({
                    "timestamp": 1700000000,
                    "group_openid": "group-open-1",
                    "op_member_openid": "op-member-1"
                }),
            ))
            .expect("group add robot notice");
        let domain = crate::normalization::normalize_event(&bot, &add_group, now).unwrap();
        assert_eq!(domain.notice(), Some(&NoticeKind::BotJoined));
        assert_eq!(
            domain.actor.as_ref().unwrap().value().as_str(),
            "op-member-1"
        );
        assert_eq!(
            domain
                .actor
                .as_ref()
                .unwrap()
                .namespace()
                .map(|ns| ns.as_str()),
            Some("app-1")
        );
        assert_eq!(domain.target.as_ref(), Some(&bot.account_id));
        assert!(matches!(
            domain.conversation,
            Some(ConversationRef::Group { ref group }) if group.value().as_str() == "group-open-1"
        ));

        let del_group = adapter
            .convert_payload(&payload(
                "GROUP_DEL_ROBOT",
                json!({
                    "timestamp": 1700000001,
                    "group_openid": "group-open-1",
                    "op_member_openid": "op-member-1"
                }),
            ))
            .expect("group del robot notice");
        let domain = crate::normalization::normalize_event(&bot, &del_group, now).unwrap();
        assert_eq!(domain.notice(), Some(&NoticeKind::BotLeft));

        let friend_add = adapter
            .convert_payload(&payload(
                "FRIEND_ADD",
                json!({
                    "timestamp": 1700000002,
                    "openid": "c2c-user-1"
                }),
            ))
            .expect("friend add notice");
        let domain = crate::normalization::normalize_event(&bot, &friend_add, now).unwrap();
        assert_eq!(domain.notice(), Some(&NoticeKind::BotJoined));
        assert_eq!(
            domain.actor.as_ref().unwrap().value().as_str(),
            "c2c-user-1"
        );
        assert!(matches!(
            domain.conversation,
            Some(ConversationRef::Direct { .. })
        ));

        let friend_del = adapter
            .convert_payload(&payload(
                "FRIEND_DEL",
                json!({
                    "timestamp": 1700000003,
                    "openid": "c2c-user-1"
                }),
            ))
            .expect("friend del notice");
        let domain = crate::normalization::normalize_event(&bot, &friend_del, now).unwrap();
        assert_eq!(domain.notice(), Some(&NoticeKind::BotLeft));
    }

    #[test]
    fn extracts_reply_snapshot_with_text_and_quoted_images_from_qq_type_103() {
        use nuono_app::platform::normalization::{
            BotIdentity, DomainEventKind, FileSource, IdentityKind, IdentityRef, IdentityScheme,
            MessageSegment, Platform,
        };

        let adapter = QqAdapter::new("app-1", "secret");
        adapter.set_self_id(102000001);
        let payload = GatewayPayload {
            op: OP_DISPATCH,
            t: Some("GROUP_AT_MESSAGE_CREATE".into()),
            s: Some(42),
            id: Some("evt-reply-1".into()),
            d: Some(json!({
                "id": "msg-current-1",
                "group_openid": "group-open-1",
                "author": { "member_openid": "member-current" },
                "content": " 表情包",
                "message_type": 103,
                "timestamp": "2026-12-03T12:00:00+08:00",
                "message_scene": {
                    "source": "default",
                    "ext": [
                        "msg_idx=REFIDX_CURRENT==",
                        "ref_msg_idx=REFIDX_QUOTED=="
                    ]
                },
                "attachments": [
                    {
                        "content_type": "image/png",
                        "url": "https://cdn.example/current.png"
                    }
                ],
                "msg_elements": [
                    {
                        "content": "原消息文本",
                        "author": { "member_openid": "member-quoted" },
                        "attachments": [
                            {
                                "content_type": "image/jpeg",
                                "url": "https://cdn.example/quoted.jpg"
                            },
                            {
                                "content_type": "audio/mpeg",
                                "url": "https://cdn.example/ignored.mp3"
                            }
                        ],
                        "msg_elements": [
                            {
                                "content": "嵌套引用文本",
                                "attachments": [
                                    {
                                        "content_type": "image/png",
                                        "url": "https://cdn.example/nested.png"
                                    }
                                ]
                            }
                        ]
                    }
                ]
            })),
        };

        let event = adapter.convert_payload(&payload).expect("reply message");
        let UnifiedEvent::Message(msg) = &event else {
            panic!("expected message event");
        };
        // 队首应为 Reply 快照段，且被引用图片不能混入顶层 Image 段。
        assert!(matches!(
            msg.segments.first(),
            Some(UnifiedSegment::Reply {
                message_id,
                text,
                sender_id,
                images,
            }) if message_id == "REFIDX_QUOTED=="
                && text.as_deref() == Some("原消息文本\n嵌套引用文本")
                && sender_id.as_deref() == Some("member-quoted")
                && images == &vec![
                    "https://cdn.example/quoted.jpg".to_string(),
                    "https://cdn.example/nested.png".to_string(),
                ]
        ));
        let top_images: Vec<&str> = msg
            .segments
            .iter()
            .filter_map(|seg| match seg {
                UnifiedSegment::Image { url } => Some(url.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(top_images, vec!["https://cdn.example/current.png"]);

        let bot = BotIdentity::new(
            "qq-inst-1",
            IdentityRef::new(
                Platform::QqOfficial,
                IdentityKind::Bot,
                IdentityScheme::AppId,
                "app-1",
                None::<String>,
            )
            .unwrap(),
            None,
        )
        .unwrap();
        let domain =
            crate::normalization::normalize_event(&bot, &event, chrono::Utc::now()).unwrap();
        let DomainEventKind::Message(domain_msg) = &domain.kind else {
            panic!("expected domain message");
        };
        assert!(matches!(
            domain_msg.segments.first(),
            Some(MessageSegment::Reply {
                message_id,
                text,
                sender_id,
                images,
            }) if message_id == "REFIDX_QUOTED=="
                && text.as_deref() == Some("原消息文本\n嵌套引用文本")
                && sender_id.as_deref() == Some("member-quoted")
                && images == &vec![
                    FileSource::Url("https://cdn.example/quoted.jpg".into()),
                    FileSource::Url("https://cdn.example/nested.png".into()),
                ]
        ));
    }

    #[test]
    fn parses_mentions_array_and_author_member_nickname_without_duplicates() {
        let adapter = QqAdapter::new("app-1", "secret").with_self_id(7);
        let event = adapter
            .convert_payload(&payload(
                "GROUP_AT_MESSAGE_CREATE",
                json!({
                    "id": "msg-mentions-1",
                    "group_openid": "group-a",
                    "author": {
                        "member_openid": "sender-open",
                        "username": "原始昵称",
                        "member_nickname": "群内名片",
                        "member_role": "admin"
                    },
                    "content": "<@!member-inline> 看看",
                    "mentions": [
                        {"member_openid": "member-inline"},
                        {"id": "member-extra"},
                        {"user_openid": "member-extra"}
                    ]
                }),
            ))
            .expect("message");
        let UnifiedEvent::Message(message) = event else {
            panic!("expected message event");
        };
        assert_eq!(message.sender.nickname.as_deref(), Some("原始昵称"));
        assert_eq!(message.sender.card.as_deref(), Some("群内名片"));
        assert_eq!(message.sender.role.as_deref(), Some("admin"));
        assert_eq!(
            segment_summary(&message.segments),
            vec![
                ("at", "app-1".into()),
                ("at", "member-inline".into()),
                ("text", " 看看".into()),
                ("at", "member-extra".into()),
            ]
        );
    }

    #[test]
    fn maps_group_and_c2c_msg_reject_receive_events_to_custom_notices() {
        use nuono_app::platform::normalization::{
            BotIdentity, ConversationRef, IdentityKind, IdentityRef, IdentityScheme, NoticeKind,
            Platform, Utc,
        };

        let adapter = QqAdapter::new("app-1", "secret").with_self_id(7);
        let bot = BotIdentity::new(
            "qq-inst",
            IdentityRef::new(
                Platform::QqOfficial,
                IdentityKind::Bot,
                IdentityScheme::AppId,
                "app-1",
                None::<String>,
            )
            .unwrap(),
            None,
        )
        .unwrap();
        let now = Utc::now();

        for event_name in ["GROUP_MSG_REJECT", "GROUP_MSG_RECEIVE"] {
            let notice = adapter
                .convert_payload(&payload(
                    event_name,
                    json!({
                        "timestamp": 1700000010,
                        "group_openid": "group-open-1",
                        "op_member_openid": "op-member-1"
                    }),
                ))
                .expect("group push toggle notice");
            let domain = crate::normalization::normalize_event(&bot, &notice, now).unwrap();
            let expected = event_name.to_ascii_lowercase();
            assert!(matches!(
                domain.notice(),
                Some(NoticeKind::Custom { kind, .. }) if kind == &expected
            ));
            assert_eq!(
                domain.actor.as_ref().unwrap().value().as_str(),
                "op-member-1"
            );
            assert!(matches!(
                domain.conversation,
                Some(ConversationRef::Group { ref group }) if group.value().as_str() == "group-open-1"
            ));
        }

        for event_name in ["C2C_MSG_REJECT", "C2C_MSG_RECEIVE"] {
            let notice = adapter
                .convert_payload(&payload(
                    event_name,
                    json!({
                        "timestamp": 1700000020,
                        "openid": "c2c-user-1"
                    }),
                ))
                .expect("c2c push toggle notice");
            let domain = crate::normalization::normalize_event(&bot, &notice, now).unwrap();
            let expected = event_name.to_ascii_lowercase();
            assert!(matches!(
                domain.notice(),
                Some(NoticeKind::Custom { kind, .. }) if kind == &expected
            ));
            assert_eq!(
                domain.actor.as_ref().unwrap().value().as_str(),
                "c2c-user-1"
            );
            assert!(matches!(
                domain.conversation,
                Some(ConversationRef::Direct { .. })
            ));
        }
    }

    #[test]
    fn maps_group_member_events_and_join_requests_with_app_scoped_identities() {
        use nuono_app::platform::normalization::{
            BotIdentity, ConversationRef, IdentityKind, IdentityRef, IdentityScheme, NoticeKind,
            Platform, Utc,
        };

        let adapter = QqAdapter::new("app-1", "secret").with_self_id(7);
        let bot = BotIdentity::new(
            "qq-inst",
            IdentityRef::new(
                Platform::QqOfficial,
                IdentityKind::Bot,
                IdentityScheme::AppId,
                "app-1",
                None::<String>,
            )
            .unwrap(),
            None,
        )
        .unwrap();
        let now = Utc::now();

        let add = adapter
            .convert_payload(&payload(
                "GROUP_MEMBER_ADD",
                json!({
                    "timestamp": 1784276757,
                    "group_openid": "group-open-1",
                    "member_openid": "member-open-1"
                }),
            ))
            .expect("group member add");
        let domain = crate::normalization::normalize_event(&bot, &add, now).unwrap();
        assert_eq!(domain.notice(), Some(&NoticeKind::MemberJoined));
        assert_eq!(
            domain.target.as_ref().unwrap().value().as_str(),
            "member-open-1"
        );
        assert_eq!(
            domain
                .target
                .as_ref()
                .unwrap()
                .namespace()
                .map(|ns| ns.as_str()),
            Some("app-1")
        );
        assert!(matches!(
            domain.conversation,
            Some(ConversationRef::Group { ref group }) if group.value().as_str() == "group-open-1"
        ));

        let remove = adapter
            .convert_payload(&payload(
                "GROUP_MEMBER_REMOVE",
                json!({
                    "timestamp": 1784276759,
                    "group_openid": "group-open-1",
                    "member_openid": "member-open-1",
                    "user_openid": "member-open-1"
                }),
            ))
            .expect("group member remove");
        let domain = crate::normalization::normalize_event(&bot, &remove, now).unwrap();
        assert_eq!(domain.notice(), Some(&NoticeKind::MemberLeft));
        assert_eq!(
            domain.target.as_ref().unwrap().value().as_str(),
            "member-open-1"
        );

        let join_req = adapter
            .convert_payload(&payload(
                "GROUP_JOIN_REQUEST",
                json!({
                    "group_openid": "group-open-1",
                    "join_request_id": "req-token-123",
                    "member_openid": "applicant-1",
                    "username": "新人",
                    "apply_source": "self_apply"
                }),
            ))
            .expect("group join request");
        let UnifiedEvent::Request(request) = join_req else {
            panic!("expected request event");
        };
        assert_eq!(request.request_type, "group");
        assert_eq!(request.sub_type, "add");
        assert_eq!(request.raw["flag"], "req-token-123");
        assert_eq!(request.raw["native_group_openid"], "group-open-1");
        assert_eq!(request.raw["native_user_openid"], "applicant-1");
    }

    #[test]
    fn parses_qqbot_at_tags_and_mention_scope_fields() {
        let adapter = QqAdapter::new("102030", "secret");
        let event = adapter
            .convert_payload(&payload(
                "GROUP_MESSAGE_CREATE",
                json!({
                    "id": "msg-v2-tags",
                    "group_openid": "group-a",
                    "author": {"member_openid": "user-a", "member_role": "admin"},
                    "content": "<qqbot-at-user id=\"MEMBER_X\" /> 你好 <qqbot-at-everyone />",
                    "mentions": [
                        {"id": "bot-opaque", "is_you": true, "scope": "single"},
                        {"scope": "all"}
                    ]
                }),
            ))
            .expect("message");
        let UnifiedEvent::Message(message) = event else {
            panic!("message")
        };
        assert_eq!(message.sender.role.as_deref(), Some("admin"));
        assert_eq!(
            segment_summary(&message.segments),
            vec![
                ("at", "MEMBER_X".into()),
                ("text", " 你好 ".into()),
                ("at_all", String::new()),
                ("at", "102030".into()),
            ]
        );
    }

    #[test]
    fn normalizes_button_at_bot_member_openid_without_duplicate_tail_mention() {
        let adapter = QqAdapter::new("102030", "secret");
        let event = adapter
            .convert_payload(&payload(
                "GROUP_MESSAGE_CREATE",
                json!({
                    "id": "msg-button-at",
                    "group_openid": "group-a",
                    "author": {"member_openid": "user-a"},
                    "content": "<@!7BDBDEFE9B64FF9B4F3D4A8200C97B8F> 取消订阅up97075349",
                    "mentions": [
                        {
                            "id": "7BDBDEFE9B64FF9B4F3D4A8200C97B8F",
                            "member_openid": "7BDBDEFE9B64FF9B4F3D4A8200C97B8F",
                            "is_you": true,
                            "scope": "single"
                        }
                    ]
                }),
            ))
            .expect("message");
        let UnifiedEvent::Message(message) = event else {
            panic!("message")
        };
        assert_eq!(
            segment_summary(&message.segments),
            vec![
                ("at", "102030".into()),
                ("text", " 取消订阅up97075349".into()),
            ]
        );
    }

    #[test]
    fn converts_ark_data_into_json_segment_without_touching_quoted_reply_cards() {
        let adapter = QqAdapter::new("102030", "secret");
        let card_event = adapter
            .convert_payload(&payload(
                "GROUP_MESSAGE_CREATE",
                json!({
                    "id": "msg-ark-1",
                    "group_openid": "group-a",
                    "author": {"member_openid": "user-a"},
                    "content": "",
                    "message_type": 3,
                    "ark_data": {
                        "ark_type": "miniapp",
                        "ark_name": "小程序",
                        "prompt": "[QQ小程序]测试视频",
                        "fields": {
                            "title": "测试视频",
                            "jump_url": "https://b23.tv/example123",
                            "source": "哔哩哔哩"
                        }
                    }
                }),
            ))
            .expect("ark card message");
        let UnifiedEvent::Message(card_message) = card_event else {
            panic!("expected message");
        };
        let json_seg = card_message
            .segments
            .iter()
            .find_map(|seg| match seg {
                UnifiedSegment::Custom { type_name, data } if type_name == "json" => Some(data),
                _ => None,
            })
            .expect("expected json segment from ark_data");
        assert_eq!(json_seg["ark_type"], "miniapp");
        assert_eq!(json_seg["fields"]["jump_url"], "https://b23.tv/example123");

        // 引用消息里嵌套的 ark_data 只能进入 Reply 快照文本，不能提升为当前消息的顶层 json 段。
        let reply_event = adapter
            .convert_payload(&payload(
                "GROUP_MESSAGE_CREATE",
                json!({
                    "id": "msg-reply-ark",
                    "group_openid": "group-a",
                    "author": {"member_openid": "user-a"},
                    "content": "url",
                    "message_type": 103,
                    "message_reference": {"message_id": "msg-ark-1"},
                    "msg_elements": [{
                        "id": "msg-ark-1",
                        "message_type": 3,
                        "ark_data": {
                            "ark_type": "tuwen",
                            "prompt": "[分享]测试视频",
                            "fields": {
                                "jump_url": "https://www.bilibili.com/video/BV1xx411c7mD"
                            }
                        }
                    }]
                }),
            ))
            .expect("reply to ark card");
        let UnifiedEvent::Message(reply_message) = reply_event else {
            panic!("expected reply message");
        };
        assert!(
            !reply_message
                .segments
                .iter()
                .any(|seg| matches!(seg, UnifiedSegment::Custom { type_name, .. } if type_name == "json"))
        );
        let reply_text = reply_message
            .segments
            .iter()
            .find_map(|seg| match seg {
                UnifiedSegment::Reply { text, .. } => text.as_deref(),
                _ => None,
            })
            .expect("reply text should carry quoted card jump_url");
        assert!(reply_text.contains("https://www.bilibili.com/video/BV1xx411c7mD"));
    }
}
