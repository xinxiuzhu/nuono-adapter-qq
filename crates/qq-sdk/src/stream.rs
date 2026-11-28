//! 单聊（C2C）`replace` 模式流式消息：全程复用同一个 `msg_seq`，且每次更新必须完整保留已发送的文本前缀。
use crate::{Error, QqClient, Result, types::SendMessageResponse};
use reqwest::Method;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::Instant;

/// 本地累计文本预算；平台权限与更小限制仍生效。
pub const MAX_STREAM_BYTES: usize = 64 * 1024;

pub(crate) fn validate_options(openid: &str, message_id: &str, interval: Duration) -> Result<()> {
    for id in [openid, message_id] {
        if id.trim().is_empty()
            || id != id.trim()
            || id.len() > 256
            || id.chars().any(char::is_control)
            || matches!(id, "." | "..")
        {
            return Err(Error::Validation(
                "invalid stream recipient or reply id".into(),
            ));
        }
    }
    if !(Duration::from_millis(300)..=Duration::from_secs(10)).contains(&interval) {
        return Err(Error::Validation(
            "stream interval requires 300–10000 milliseconds".into(),
        ));
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum InputState {
    Generating,
    Done,
}

/// 单聊流式回复句柄；直接丢弃（Drop）不会自动发送完成帧或触发重试。
pub struct TextStream {
    client: QqClient,
    openid: String,
    message_id: String,
    sequence: u32,
    index: u32,
    stream_id: Option<String>,
    sent: String,
    closed: bool,
    interval: Duration,
    next_send: Instant,
    expires: Instant,
}
impl std::fmt::Debug for TextStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TextStream")
            .field("sequence", &self.sequence)
            .field("index", &self.index)
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}
impl TextStream {
    pub(crate) fn new(
        client: QqClient,
        openid: String,
        message_id: String,
        sequence: u32,
        interval: Duration,
    ) -> Self {
        Self {
            client,
            openid,
            message_id,
            sequence,
            index: 0,
            stream_id: None,
            sent: String::new(),
            closed: false,
            interval,
            next_send: Instant::now(),
            expires: Instant::now() + Duration::from_secs(300),
        }
    }
    fn validate_text(&self, text: &str) -> Result<()> {
        if self.closed || Instant::now() >= self.expires {
            return Err(Error::Validation("stream is closed or expired".into()));
        }
        if text.trim().is_empty() || text.len() > MAX_STREAM_BYTES || !text.starts_with(&self.sent)
        {
            return Err(Error::Validation(
                "stream text is empty, oversized or changes a published prefix".into(),
            ));
        }
        Ok(())
    }
    fn body(&self, text: &str, state: InputState) -> Result<Value> {
        self.validate_text(text)?;
        let mut body = json!({"input_mode":"replace","input_state":match state {InputState::Generating=>1,InputState::Done=>10},"content_type":"markdown","content_raw":text,"event_id":self.message_id,"msg_id":self.message_id,"msg_seq":self.sequence,"index":self.index});
        if let Some(id) = &self.stream_id {
            body["stream_msg_id"] = json!(id);
        }
        Ok(body)
    }
    /// 按设定的节流间隔发送截至目前累计的完整文本（`Generating` 状态）。
    ///
    /// # Errors
    /// 若修改了已发送前缀、流已关闭/超时、客户端已取消或服务端未返回有效回执，则返回错误。
    pub async fn update(&mut self, text: &str) -> Result<()> {
        self.validate_text(text)?;
        if text == self.sent {
            return Ok(());
        }
        self.send(text, InputState::Generating).await.map(|_| ())
    }
    /// 发送最终完整文本（`Done` 状态）并关闭当前流。
    ///
    /// # Errors
    /// 当参数校验失败、超时、被取消或平台报错时返回错误；流式帧发送失败绝不自动重试。
    pub async fn complete(&mut self, text: &str) -> Result<SendMessageResponse> {
        self.send(text, InputState::Done).await
    }
    /// 在本地直接将流标记为已关闭，不再向平台发送完成帧。
    pub fn cancel(&mut self) {
        self.closed = true;
    }

    async fn send(&mut self, text: &str, state: InputState) -> Result<SendMessageResponse> {
        let body = self.body(text, state)?;
        let next = self
            .index
            .checked_add(1)
            .ok_or_else(|| Error::Validation("stream index exhausted".into()))?;
        // 先将流标记为已关闭：一旦被取消或遇到不确定的 HTTP 错误，禁止后续继续在这个流上发送。
        self.closed = true;
        let path = format!(
            "/v2/users/{}/stream_messages",
            urlencoding::encode(&self.openid)
        );
        let result = tokio::select! {
            biased;
            _ = self.client.wait_for_media_shutdown() => Err(Error::StreamCancelled),
            result = tokio::time::timeout_at(self.expires, async {
                tokio::time::sleep_until(self.next_send).await;
                self.client.request_raw::<SendMessageResponse>(Method::POST, &path, Some(body)).await
            }) => result.map_err(|_| Error::StreamTimeout)?,
        };
        let response = result?;
        let id = response
            .id
            .as_deref()
            .filter(|id| {
                !id.trim().is_empty() && id.len() <= 256 && !id.chars().any(char::is_control)
            })
            .ok_or_else(|| Error::Validation("stream acknowledgement has no message id".into()))?;
        if self
            .stream_id
            .as_ref()
            .is_some_and(|previous| previous != id)
        {
            return Err(Error::Validation(
                "stream acknowledgement changed its message id".into(),
            ));
        }
        self.stream_id = Some(id.into());
        self.index = next;
        self.sent = text.into();
        self.next_send = Instant::now() + self.interval;
        self.closed = matches!(state, InputState::Done);
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn frame_indices_exceed_256_without_changing_the_reply_sequence() {
        let client = QqClient::new(crate::QqClientConfig::new("app", "synthetic"));
        let mut stream = TextStream::new(
            client,
            "user".into(),
            "trigger".into(),
            7,
            Duration::from_millis(300),
        );
        for index in 0..300 {
            stream.index = index;
            let body = stream.body("answer", InputState::Generating).unwrap();
            assert_eq!(body["index"], index);
            assert_eq!(body["msg_seq"], 7);
        }
    }
    #[test]
    fn reply_sequence_keys_keep_opaque_recipient_and_reply_boundaries() {
        let sequences = crate::MessageSequenceStore::new("app");
        assert_eq!(
            sequences.next(
                &crate::MessageTarget::C2c("user".into()),
                &crate::ReplyContext::Message("a:msg:b".into())
            ),
            1
        );
        assert_eq!(
            sequences.next(
                &crate::MessageTarget::C2c("user:msg:a".into()),
                &crate::ReplyContext::Message("b".into())
            ),
            1
        );
    }
}
