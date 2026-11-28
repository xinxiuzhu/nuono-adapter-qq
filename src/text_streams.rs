//! 面向 `text_stream` 运行时 action 的进程内流式会话句柄管理（带数量与超时限制）。
use crate::{QqActionSink, QqMessenger};
use nuono_app::{
    platform::normalization::{ConversationRef, DeliveryTarget},
    transport::RuntimeActionSink,
};
use nuono_error::{NuonoError, Result};
use nuono_qq_sdk::stream::TextStream;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Clone)]
struct Entry {
    created: Instant,
    stream: Arc<tokio::sync::Mutex<TextStream>>,
    stop: tokio::sync::watch::Sender<bool>,
}
#[derive(Default)]
pub(crate) struct TextStreams {
    entries: Mutex<HashMap<String, Entry>>,
}
fn invalid() -> NuonoError {
    NuonoError::Validation("QQ text_stream 请求无效".into())
}
impl TextStreams {
    pub(crate) async fn execute(
        &self,
        sink: &QqActionSink,
        messenger: &QqMessenger,
        params: &Value,
    ) -> Result<Value> {
        if params["protocol"] != 1 {
            return Err(invalid());
        }
        let id = params["stream_id"]
            .as_str()
            .filter(|id| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()))
            .ok_or_else(invalid)?;
        let operation = params["operation"].as_str().ok_or_else(invalid)?;
        if operation == "open" {
            let target: DeliveryTarget =
                serde_json::from_value(params["target"].clone()).map_err(|_| invalid())?;
            sink.validate_native_target(&target).await?;
            let openid = match target {
                DeliveryTarget::Conversation {
                    conversation:
                        ConversationRef::Direct {
                            participant,
                            conversation: None,
                        },
                } => participant.value().to_string(),
                _ => {
                    return Err(NuonoError::NotImplemented(
                        "QQ 流式只支持原生单聊回复".into(),
                    ));
                }
            };
            let message_id = params["message_id"].as_str().ok_or_else(invalid)?;
            let interval =
                Duration::from_millis(params["interval_ms"].as_u64().ok_or_else(invalid)?);
            let mut entries = self
                .entries
                .lock()
                .expect("text stream handles lock poisoned");
            entries.retain(|_, entry| entry.created.elapsed() < Duration::from_secs(300));
            if entries.len() >= 32 || entries.contains_key(id) {
                return Err(NuonoError::Conflict("QQ 流式会话已满或编号重复".into()));
            }
            let stream = messenger
                .open_c2c_stream(&openid, message_id, interval)
                .map_err(|error| NuonoError::Validation(error.to_string()))?;
            entries.insert(
                id.into(),
                Entry {
                    created: Instant::now(),
                    stream: Arc::new(tokio::sync::Mutex::new(stream)),
                    stop: tokio::sync::watch::channel(false).0,
                },
            );
            return Ok(json!({"protocol":1,"stream_id":id}));
        }
        if !matches!(operation, "update" | "complete" | "cancel") {
            return Err(invalid());
        }
        let entry = {
            let mut entries = self
                .entries
                .lock()
                .expect("text stream handles lock poisoned");
            entries.retain(|_, entry| entry.created.elapsed() < Duration::from_secs(300));
            if matches!(operation, "complete" | "cancel") {
                entries.remove(id)
            } else {
                entries.get(id).cloned()
            }
        };
        if operation == "cancel" {
            if let Some(entry) = entry {
                entry.stop.send_replace(true);
            }
            return Ok(json!({"cancelled":true}));
        }
        let entry =
            entry.ok_or_else(|| NuonoError::Conflict("QQ 流式会话已结束或不存在".into()))?;
        let mut stop = entry.stop.subscribe();
        let content = params["content"].as_str().ok_or_else(invalid)?;
        let operation = async {
            let mut stream = entry.stream.lock().await;
            if operation == "complete" {
                stream
                    .complete(content)
                    .await
                    .map(|response| json!({"message_id":response.id}))
            } else {
                stream
                    .update(content)
                    .await
                    .map(|()| json!({"updated":true}))
            }
        };
        let result = tokio::select! {
            biased;
            _=stop.wait_for(|stopped|*stopped)=>Err(nuono_qq_sdk::Error::StreamCancelled),
            result=operation=>result,
        };
        result.map_err(|error| NuonoError::MessageSend(error.to_string()))
    }
}
