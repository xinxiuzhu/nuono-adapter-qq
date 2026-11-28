use crate::{QqAdapter, types::GatewayPayload};
use nuono_adapter::{AdapterHost, BotProfile, Result, RuntimeActionSink, RuntimeBotRoute};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, RwLock},
    time::{Duration, Instant},
};
const EVENT_DEDUP_TTL: Duration = Duration::from_secs(7200);
const EVENT_DEDUP_MAX_ENTRIES: usize = 16_384;
const EVENT_DEDUP_LOW_WATERMARK: usize = 12_288;
const EVENT_DEDUP_PRUNE_INTERVAL: Duration = Duration::from_secs(60);

pub(super) struct QqEventProcessor {
    adapter: Arc<QqAdapter>,
    host: Arc<dyn AdapterHost>,
    sink: Arc<dyn RuntimeActionSink>,
    route: RuntimeBotRoute,
    profile: Arc<RwLock<BotProfile>>,
    processed_events: Mutex<HashMap<String, EventDedupState>>,
    next_dedup_prune: Mutex<Instant>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EventProcessOutcome {
    Processed,
    Duplicate,
    Unsupported,
}

#[derive(Clone)]
enum EventDedupState {
    Processing(tokio::sync::watch::Sender<bool>),
    Completed(Instant),
}

enum EventDedupClaim {
    Owner(tokio::sync::watch::Sender<bool>),
    Wait(tokio::sync::watch::Receiver<bool>),
    Completed,
}

// 若 HTTP 请求或消费者协程在事件被宿主正式接纳前被取消，则在 Drop 时自动释放去重占位。
struct EventProcessingLease<'a> {
    processor: &'a QqEventProcessor,
    event_id: Option<&'a str>,
    owner: Option<tokio::sync::watch::Sender<bool>>,
    admitted: bool,
}

impl EventProcessingLease<'_> {
    fn complete(mut self) {
        self.processor.complete(self.event_id, self.owner.as_ref());
        self.admitted = true;
    }
}

impl Drop for EventProcessingLease<'_> {
    fn drop(&mut self) {
        if !self.admitted {
            self.processor.release(self.event_id, self.owner.as_ref());
        }
    }
}

impl QqEventProcessor {
    pub(super) fn new(
        adapter: Arc<QqAdapter>,
        host: Arc<dyn AdapterHost>,
        sink: Arc<dyn RuntimeActionSink>,
        route: RuntimeBotRoute,
        profile: Arc<RwLock<BotProfile>>,
    ) -> Self {
        Self {
            adapter,
            host,
            sink,
            route,
            profile,
            processed_events: Mutex::new(HashMap::new()),
            next_dedup_prune: Mutex::new(Instant::now()),
        }
    }

    fn claim(&self, event_id: Option<&str>) -> Option<EventDedupClaim> {
        let event_id = event_id?;
        let now = Instant::now();
        let mut processed = self
            .processed_events
            .lock()
            .expect("event dedup lock poisoned");
        let mut next_prune = self
            .next_dedup_prune
            .lock()
            .expect("dedup prune timer lock poisoned");
        if now >= *next_prune || processed.len() >= EVENT_DEDUP_MAX_ENTRIES {
            processed.retain(|_, state| match state {
                EventDedupState::Processing(_) => true,
                EventDedupState::Completed(touched_at) => {
                    now.duration_since(*touched_at) < EVENT_DEDUP_TTL
                }
            });
            if processed.len() >= EVENT_DEDUP_MAX_ENTRIES {
                let mut completed = processed
                    .iter()
                    .filter_map(|(id, state)| match state {
                        EventDedupState::Completed(touched_at) => Some((id.clone(), *touched_at)),
                        EventDedupState::Processing(_) => None,
                    })
                    .collect::<Vec<_>>();
                completed.sort_unstable_by_key(|(_, touched_at)| *touched_at);
                let remove_count = processed.len().saturating_sub(EVENT_DEDUP_LOW_WATERMARK);
                for (id, _) in completed.into_iter().take(remove_count) {
                    processed.remove(&id);
                }
            }
            *next_prune = now + EVENT_DEDUP_PRUNE_INTERVAL;
        }
        match processed.get(event_id) {
            Some(EventDedupState::Processing(done)) => {
                Some(EventDedupClaim::Wait(done.subscribe()))
            }
            Some(EventDedupState::Completed(_)) => Some(EventDedupClaim::Completed),
            None => {
                let (done, _) = tokio::sync::watch::channel(false);
                processed.insert(
                    event_id.to_string(),
                    EventDedupState::Processing(done.clone()),
                );
                Some(EventDedupClaim::Owner(done))
            }
        }
    }

    fn complete(&self, event_id: Option<&str>, owner: Option<&tokio::sync::watch::Sender<bool>>) {
        if let Some(event_id) = event_id {
            self.processed_events
                .lock()
                .expect("event dedup lock poisoned")
                .insert(
                    event_id.to_string(),
                    EventDedupState::Completed(Instant::now()),
                );
        }
        if let Some(owner) = owner {
            owner.send_replace(true);
        }
    }

    fn release(&self, event_id: Option<&str>, _owner: Option<&tokio::sync::watch::Sender<bool>>) {
        if let Some(event_id) = event_id {
            self.processed_events
                .lock()
                .expect("event dedup lock poisoned")
                .remove(event_id);
        }
    }

    pub(super) async fn process(&self, payload: GatewayPayload) -> Result<EventProcessOutcome> {
        observe_connection_state(&self.adapter, &self.profile, &payload);
        let event_id = payload.id.as_deref();
        let claim = loop {
            let claim = self.claim(event_id);
            match claim {
                Some(EventDedupClaim::Completed) => {
                    return Ok(EventProcessOutcome::Duplicate);
                }
                Some(EventDedupClaim::Wait(mut done)) => {
                    while !*done.borrow() && done.changed().await.is_ok() {}
                    if *done.borrow() {
                        return Ok(EventProcessOutcome::Duplicate);
                    }
                }
                other => break other,
            }
        };
        let owner = match claim {
            Some(EventDedupClaim::Owner(done)) => Some(done),
            _ => None,
        };
        let lease = EventProcessingLease {
            processor: self,
            event_id,
            owner,
            admitted: false,
        };
        let Some(event) = self.adapter.convert_payload(&payload) else {
            lease.complete();
            return Ok(EventProcessOutcome::Unsupported);
        };
        match self
            .host
            .submit(event, self.sink.clone(), self.route.clone())
            .await
        {
            Ok(_) => {
                lease.complete();
                Ok(EventProcessOutcome::Processed)
            }
            Err(error) => Err(error),
        }
    }
}

fn observe_connection_state(
    adapter: &QqAdapter,
    profile: &RwLock<BotProfile>,
    payload: &GatewayPayload,
) {
    if payload.op != crate::types::OP_DISPATCH {
        return;
    }
    if let Some("READY") = payload.t.as_deref()
        && let Some(user) = payload.d.as_ref().and_then(|data| data.get("user"))
    {
        if let Some(id) = user.get("id").and_then(Value::as_str) {
            adapter.set_self_id(
                id.parse::<i64>()
                    .unwrap_or_else(|_| QqAdapter::stable_id("qq-bot", id)),
            );
        }
        let username = user
            .get("username")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        let avatar = crate::qr_login::normalize_avatar_url(
            user.get("avatar")
                .and_then(Value::as_str)
                .map(str::to_owned),
        );
        if (username.is_some() || avatar.is_some())
            && let Ok(mut guard) = profile.write()
        {
            if username.is_some() {
                guard.name = username;
            }
            if avatar.is_some() {
                guard.avatar_url = avatar;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ready_event_updates_bot_profile_and_self_id() {
        let adapter = QqAdapter::new("100000000", "secret");
        let profile = RwLock::new(BotProfile::default());
        let payload = GatewayPayload {
            op: crate::types::OP_DISPATCH,
            d: Some(json!({
                "session_id": "sess-1",
                "user": {
                    "id": "1000000000000000001",
                    "username": "测试机器人",
                    "avatar": "https://thirdqq.qlogo.cn/g?b=oidb&k=demo",
                    "bot": true
                }
            })),
            s: Some(1),
            t: Some("READY".into()),
            id: None,
        };
        observe_connection_state(&adapter, &profile, &payload);
        let saved = profile.read().unwrap().clone();
        assert_eq!(saved.name.as_deref(), Some("测试机器人"));
        assert_eq!(
            saved.avatar_url.as_deref(),
            Some("https://thirdqq.qlogo.cn/g?b=oidb&k=demo")
        );
    }
}
