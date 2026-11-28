use crate::{
    QqClient,
    media::{MediaType, MediaUpload},
    types::SendMessageResponse,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum MessageTarget {
    Group(String),
    C2c(String),
    Channel { channel_id: String },
}

impl MessageTarget {
    pub fn native_id(&self) -> &str {
        match self {
            Self::Group(id) | Self::C2c(id) => id,
            Self::Channel { channel_id } => channel_id,
        }
    }

    fn scope(&self) -> &'static str {
        match self {
            Self::Group(_) => "group",
            Self::C2c(_) => "c2c",
            Self::Channel { .. } => "channel",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplyContext {
    Message(String),
    Event(String),
}

impl ReplyContext {
    fn kind(&self) -> &'static str {
        match self {
            Self::Message(_) => "msg",
            Self::Event(_) => "event",
        }
    }

    fn id(&self) -> &str {
        match self {
            Self::Message(id) | Self::Event(id) => id,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutgoingMedia {
    pub media_type: MediaType,
    pub source: String,
    /// 调用方显式指定的文件名（不含目录路径）。
    pub file_name: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OutgoingMessage {
    pub text: String,
    pub media: Vec<OutgoingMedia>,
    pub reply: Option<ReplyContext>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageRequest {
    pub msg_type: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub markdown: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keyboard: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub media: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub msg_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub msg_seq: Option<u32>,
}

impl MessageRequest {
    pub fn text(content: impl Into<String>) -> Self {
        Self {
            msg_type: 0,
            content: Some(content.into()),
            markdown: None,
            keyboard: None,
            media: None,
            msg_id: None,
            event_id: None,
            msg_seq: None,
        }
    }

    pub fn markdown(content: impl Into<String>) -> Self {
        Self {
            msg_type: 2,
            content: None,
            markdown: Some(json!({"content": content.into()})),
            keyboard: None,
            media: None,
            msg_id: None,
            event_id: None,
            msg_seq: None,
        }
    }

    pub fn media(file_info: impl Into<String>, content: Option<String>) -> Self {
        Self {
            msg_type: 7,
            content,
            markdown: None,
            keyboard: None,
            media: Some(json!({"file_info": file_info.into()})),
            msg_id: None,
            event_id: None,
            msg_seq: None,
        }
    }

    pub fn apply_reply(&mut self, reply: &ReplyContext, sequence: u32) {
        match reply {
            ReplyContext::Message(id) => self.msg_id = Some(id.clone()),
            ReplyContext::Event(id) => self.event_id = Some(id.clone()),
        }
        self.msg_seq = Some(sequence);
    }
}

#[derive(Debug, Clone)]
pub struct MessageSequenceStore {
    app_id: String,
    ttl: Duration,
    entries: Arc<Mutex<HashMap<String, (u32, Instant)>>>,
}

impl MessageSequenceStore {
    pub fn new(app_id: impl Into<String>) -> Self {
        Self {
            app_id: app_id.into(),
            ttl: Duration::from_secs(7200),
            entries: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn next(&self, target: &MessageTarget, reply: &ReplyContext) -> u32 {
        let now = Instant::now();
        let mut entries = self.entries.lock().expect("message sequence lock poisoned");
        entries.retain(|_, (_, touched_at)| now.duration_since(*touched_at) < self.ttl);
        let key = serde_json::to_string(&(
            &self.app_id,
            target.scope(),
            target.native_id(),
            reply.kind(),
            reply.id(),
        ))
        .expect("reply sequence identity serializes");
        let (sequence, touched_at) = entries.entry(key).or_insert((0, now));
        *sequence = sequence.saturating_add(1);
        *touched_at = now;
        *sequence
    }
}

#[derive(Debug, Clone)]
pub struct QqMessenger {
    client: QqClient,
    sequences: MessageSequenceStore,
}

impl QqMessenger {
    pub fn new(client: QqClient, app_id: impl Into<String>) -> Self {
        Self {
            client,
            sequences: MessageSequenceStore::new(app_id),
        }
    }

    pub fn client(&self) -> &QqClient {
        &self.client
    }
    /// 为单聊（C2C）流式回复预留一个递增的 `msg_seq`，此时尚不发起网络请求。
    ///
    /// # Errors
    /// 当接收方 ID / 消息 ID 非法，或发送间隔不在 300–10000 毫秒范围内时返回错误。
    pub fn open_c2c_stream(
        &self,
        openid: &str,
        message_id: &str,
        interval: Duration,
    ) -> crate::Result<crate::stream::TextStream> {
        crate::stream::validate_options(openid, message_id, interval)?;
        let sequence = self.sequences.next(
            &MessageTarget::C2c(openid.into()),
            &ReplyContext::Message(message_id.into()),
        );
        Ok(crate::stream::TextStream::new(
            self.client.clone(),
            openid.into(),
            message_id.into(),
            sequence,
            interval,
        ))
    }

    pub async fn send(
        &self,
        target: &MessageTarget,
        message: OutgoingMessage,
    ) -> crate::Result<SendMessageResponse> {
        if message.text.trim().is_empty() && message.media.is_empty() {
            return Err(crate::Error::Validation("message content is empty".into()));
        }

        if message.media.is_empty() {
            let mut request = MessageRequest::text(message.text);
            self.apply_reply(target, message.reply.as_ref(), &mut request);
            return self.send_request(target, &request).await;
        }

        // 把本地源读取与投递纳入实例媒体生命周期。
        self.client
            .with_media_lifecycle(async {
                let mut last_response = None;
                for (index, media) in message.media.iter().enumerate() {
                    validate_voice_source(media)?;
                    let mut upload =
                        MediaUpload::from_source(media.media_type, &media.source).await?;
                    if let Some(name) = &media.file_name {
                        upload = upload.with_file_name(name);
                    }
                    let file_info = match target {
                        MessageTarget::Group(id) => {
                            self.client.upload_group_media(id, &upload).await?
                        }
                        MessageTarget::C2c(id) => self.client.upload_c2c_media(id, &upload).await?,
                        MessageTarget::Channel { .. } => {
                            return Err(crate::Error::Validation(
                                "channel media upload is not implemented".into(),
                            ));
                        }
                    }
                    .file_info
                    .ok_or_else(|| {
                        crate::Error::Validation("media response has no file_info".into())
                    })?;
                    let content = (index == 0 && !message.text.trim().is_empty())
                        .then(|| message.text.clone());
                    let mut request = MessageRequest::media(file_info, content);
                    self.apply_reply(target, message.reply.as_ref(), &mut request);
                    last_response = Some(self.send_request(target, &request).await?);
                }
                last_response
                    .ok_or_else(|| crate::Error::Validation("message content is empty".into()))
            })
            .await
    }

    pub async fn send_request(
        &self,
        target: &MessageTarget,
        request: &MessageRequest,
    ) -> crate::Result<SendMessageResponse> {
        let body = serde_json::to_value(request)
            .map_err(|error| crate::Error::protocol("serialize message", error))?;
        match target {
            MessageTarget::Group(id) => self.client.send_group_message(id, body).await,
            MessageTarget::C2c(id) => self.client.send_c2c_message(id, body).await,
            MessageTarget::Channel { .. } => Err(crate::Error::Validation(
                "channel messages are not implemented".into(),
            )),
        }
    }

    /// 发送富媒体/Markdown 请求，并与普通文本消息共用同一套被动回复 ID 与 `msg_seq` 序号分配器。
    pub async fn send_request_with_reply(
        &self,
        target: &MessageTarget,
        mut request: MessageRequest,
        reply: Option<&ReplyContext>,
    ) -> crate::Result<SendMessageResponse> {
        self.apply_reply(target, reply, &mut request);
        self.send_request(target, &request).await
    }

    pub async fn recall(&self, target: &MessageTarget, message_id: &str) -> crate::Result<()> {
        match target {
            MessageTarget::Group(id) => self.client.recall_group(id, message_id).await,
            MessageTarget::C2c(id) => self.client.recall_c2c(id, message_id).await,
            MessageTarget::Channel { .. } => Err(crate::Error::Validation(
                "channel recall is not implemented".into(),
            )),
        }
    }

    fn apply_reply(
        &self,
        target: &MessageTarget,
        reply: Option<&ReplyContext>,
        request: &mut MessageRequest,
    ) {
        if let Some(reply) = reply {
            request.apply_reply(reply, self.sequences.next(target, reply));
        }
    }
}

fn validate_voice_source(media: &OutgoingMedia) -> crate::Result<()> {
    if media.media_type != MediaType::Voice
        || media.source.starts_with("http://")
        || media.source.starts_with("https://")
        || media.source.starts_with("base64://")
    {
        return Ok(());
    }
    let path = media
        .source
        .strip_prefix("file://")
        .unwrap_or(&media.source);
    let extension = std::path::Path::new(path)
        .extension()
        .and_then(|value| value.to_str())
        .unwrap_or("");
    if matches!(extension.to_ascii_lowercase().as_str(), "silk" | "slk") {
        Ok(())
    } else {
        Err(crate::Error::Validation(
            "QQ voice messages require a .silk or .slk source".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reply_sequences_are_scoped_by_target_and_kind() {
        let store = MessageSequenceStore::new("app");
        let group_a = MessageTarget::Group("group-a".into());
        let group_b = MessageTarget::Group("group-b".into());
        let message = ReplyContext::Message("id".into());
        let event = ReplyContext::Event("id".into());
        assert_eq!(store.next(&group_a, &message), 1);
        assert_eq!(store.next(&group_a, &message), 2);
        assert_eq!(store.next(&group_b, &message), 1);
        assert_eq!(store.next(&group_a, &event), 1);
    }

    #[test]
    fn request_serialization_omits_unused_fields() {
        let request = MessageRequest::text("hello");
        assert_eq!(
            serde_json::to_value(request).unwrap(),
            json!({"msg_type": 0, "content": "hello"})
        );
    }
}
