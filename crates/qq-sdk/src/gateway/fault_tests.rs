use super::{
    ConnectionOutcome, Gateway, GatewayConfig, connection_until_stopped, tests::spawn_token_server,
};
use crate::{GatewaySession, QqClient, QqClientConfig, SessionStore};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

type Socket = WebSocketStream<tokio::net::TcpStream>;
const TEST_TIMEOUT: Duration = Duration::from_secs(5);

async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(TEST_TIMEOUT, future)
        .await
        .expect("QQ Gateway fault test timed out")
}

async fn until(mut condition: impl FnMut() -> bool) {
    bounded(async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
}

struct Fixture {
    gateway: Gateway,
    listener: TcpListener,
    token_server: JoinHandle<()>,
}

impl Fixture {
    async fn new(store: Option<Arc<dyn SessionStore>>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (token_url, token_server) = spawn_token_server().await;
        let client = QqClient::new(QqClientConfig::new("app", "secret").with_token_url(token_url));
        let mut gateway = Gateway::new(
            client,
            GatewayConfig {
                gateway_url: Some(format!("ws://{address}")),
                initial_backoff: Duration::from_millis(1),
                max_backoff: Duration::from_millis(1),
                backoff_jitter: Duration::ZERO,
                ..Default::default()
            },
        );
        if let Some(store) = store {
            gateway = gateway.with_session_store(store);
        }
        Self {
            gateway,
            listener,
            token_server,
        }
    }

    async fn hello(&self) -> (Socket, Value) {
        let (socket, _) = bounded(self.listener.accept()).await.unwrap();
        let mut socket = bounded(accept_async(socket)).await.unwrap();
        send(
            &mut socket,
            json!({"op":10,"d":{"heartbeat_interval":60000}}),
        )
        .await;
        let auth = receive(&mut socket).await;
        (socket, auth)
    }

    async fn wait_for_exit(&self) {
        until(|| {
            self.gateway
                .supervisor
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(JoinHandle::is_finished)
        })
        .await;
        assert!(!self.gateway.connection_state().connected);
        bounded(self.gateway.shutdown()).await;
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.token_server.abort();
        if let Some(supervisor) = self.gateway.supervisor.lock().unwrap().take() {
            supervisor.abort();
        }
    }
}

async fn send(socket: &mut Socket, payload: Value) {
    bounded(socket.send(Message::Text(payload.to_string().into())))
        .await
        .unwrap();
}

async fn receive(socket: &mut Socket) -> Value {
    let message = bounded(socket.next()).await.unwrap().unwrap();
    let Message::Text(text) = message else {
        panic!("expected Gateway JSON, received {message:?}");
    };
    serde_json::from_str(&text).unwrap()
}

async fn ready(socket: &mut Socket) {
    send(
        socket,
        json!({"op":0,"s":1,"t":"READY","d":{"session_id":"session","user":{"id":"bot"}}}),
    )
    .await;
}

async fn dispatch(socket: &mut Socket, seq: i64) {
    send(
        socket,
        json!({"id":format!("event-{seq}"),"op":0,"s":seq,"t":"C2C_MESSAGE_CREATE","d":{"id":format!("message-{seq}")}}),
    )
    .await;
}

async fn next_event(events: &mut mpsc::Receiver<super::GatewayEvent>) -> super::GatewayEvent {
    bounded(events.recv()).await.expect("event stream ended")
}

fn assert_resume(auth: &Value, session: &str, seq: i64) {
    assert_eq!(auth["op"], 6);
    assert_eq!(auth["d"]["token"], "access-token");
    assert_eq!(auth["d"]["session_id"], session);
    assert_eq!(auth["d"]["seq"], seq);
}

#[tokio::test]
async fn reconnect_sends_resume_from_committed_sequence_without_locking_state() {
    let fixture = Fixture::new(None).await;
    let mut events = bounded(fixture.gateway.start()).await.unwrap();
    let (mut socket, auth) = fixture.hello().await;
    assert_eq!(auth["op"], 2);
    ready(&mut socket).await;
    let ready = next_event(&mut events).await;
    assert!(bounded(fixture.gateway.commit(ready.generation, 1)).await);
    dispatch(&mut socket, 2).await;
    dispatch(&mut socket, 3).await;
    let message = next_event(&mut events).await;
    assert_eq!(message.payload.s, Some(2));
    assert!(bounded(fixture.gateway.commit(message.generation, 2)).await);
    assert_eq!(next_event(&mut events).await.payload.s, Some(3));
    send(&mut socket, json!({"op":7})).await;

    let (mut resumed, auth) = fixture.hello().await;
    assert_resume(&auth, "session", 2);
    assert_eq!(bounded(fixture.gateway.session()).await.1, Some(2));
    send(&mut resumed, json!({"op":0,"s":4,"t":"RESUMED","d":{}})).await;
    assert_eq!(next_event(&mut events).await.payload.s, Some(4));
    dispatch(&mut resumed, 5).await;
    let message = next_event(&mut events).await;
    assert!(bounded(fixture.gateway.commit(message.generation, 5)).await);
    assert_eq!(bounded(fixture.gateway.session()).await.1, Some(5));
    bounded(fixture.gateway.shutdown()).await;
}

#[derive(Debug)]
struct MemoryStore(tokio::sync::Mutex<Option<GatewaySession>>);

#[async_trait::async_trait]
impl SessionStore for MemoryStore {
    async fn load(&self, _shard: [i64; 2]) -> crate::Result<Option<GatewaySession>> {
        Ok(self.0.lock().await.clone())
    }

    async fn save(&self, _shard: [i64; 2], session: &GatewaySession) -> crate::Result<()> {
        *self.0.lock().await = Some(session.clone());
        Ok(())
    }

    async fn clear(&self, _shard: [i64; 2]) -> crate::Result<()> {
        *self.0.lock().await = None;
        Ok(())
    }
}

#[tokio::test]
async fn stored_session_resumes_on_first_connection_and_remains_committable() {
    let store = Arc::new(MemoryStore(tokio::sync::Mutex::new(Some(GatewaySession {
        session_id: "stored-session".into(),
        sequence: Some(42),
    }))));
    let fixture = Fixture::new(Some(store.clone())).await;
    let mut events = bounded(fixture.gateway.start()).await.unwrap();
    let (mut socket, auth) = fixture.hello().await;
    assert_resume(&auth, "stored-session", 42);
    send(&mut socket, json!({"op":0,"s":43,"t":"RESUMED","d":{}})).await;
    let event = next_event(&mut events).await;
    assert!(bounded(fixture.gateway.commit(event.generation, 43)).await);
    assert_eq!(
        bounded(store.load([0, 1])).await.unwrap().unwrap().sequence,
        Some(43)
    );
    bounded(fixture.gateway.shutdown()).await;
}

/// 填满容量为 256 的事件队列，并让第 258 号事件触发队列满背压断线并暂存在重连循环中。
async fn overflow(fixture: &Fixture) -> mpsc::Receiver<super::GatewayEvent> {
    let mut events = bounded(fixture.gateway.start()).await.unwrap();
    let (mut socket, auth) = fixture.hello().await;
    assert_eq!(auth["op"], 2);
    ready(&mut socket).await;
    let event = next_event(&mut events).await;
    assert!(bounded(fixture.gateway.commit(event.generation, 1)).await);
    for seq in 2..=258 {
        dispatch(&mut socket, seq).await;
    }
    until(|| events.len() == 256 && !fixture.gateway.connection_state().connected).await;
    assert_eq!(bounded(fixture.gateway.session()).await.1, Some(1));
    events
}

#[tokio::test]
async fn dropping_full_receiver_stops_offline_overflow_send() {
    let fixture = Fixture::new(None).await;
    let events = overflow(&fixture).await;
    drop(events);
    fixture.wait_for_exit().await;
}

#[tokio::test]
async fn dropping_receiver_after_overflow_enqueue_stops_commit_wait() {
    let fixture = Fixture::new(None).await;
    let mut events = overflow(&fixture).await;
    assert_eq!(next_event(&mut events).await.payload.s, Some(2));
    // 队列满后再消费一条事件；当队列长度重新回到 256 时，说明之前溢出的暂存事件已成功补入队列，且 supervisor 正在等待该事件的 sequence 提交。
    until(|| events.len() == 256).await;
    drop(events);
    fixture.wait_for_exit().await;
}

#[tokio::test]
async fn overflow_commit_allows_reconnect_and_resume_without_losing_retained_event() {
    let fixture = Fixture::new(None).await;
    let mut events = overflow(&fixture).await;
    let mut generation = None;
    for seq in 2..=258 {
        let event = next_event(&mut events).await;
        assert_eq!(event.payload.s, Some(seq));
        generation = Some(event.generation);
    }
    assert!(bounded(fixture.gateway.commit(generation.unwrap(), 258)).await);
    let (mut socket, auth) = fixture.hello().await;
    assert_resume(&auth, "session", 258);
    send(&mut socket, json!({"op":0,"s":259,"t":"RESUMED","d":{}})).await;
    assert_eq!(next_event(&mut events).await.payload.s, Some(259));
    dispatch(&mut socket, 260).await;
    assert_eq!(next_event(&mut events).await.payload.s, Some(260));
    bounded(fixture.gateway.shutdown()).await;
}

struct DropProbe(Arc<AtomicBool>);

impl Drop for DropProbe {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

async fn pending_connection_is_cancelled(shutdown: bool) {
    let (tx, rx) = mpsc::channel(1);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (entered_tx, entered_rx) = oneshot::channel();
    let dropped = Arc::new(AtomicBool::new(false));
    let probe = DropProbe(dropped.clone());
    let task = tokio::spawn(async move {
        connection_until_stopped(&tx, shutdown_rx, async move {
            let _probe = probe;
            entered_tx.send(()).unwrap();
            // 模拟底层 WebSocket `Sink::send` 永远不可写而无限挂起；外层取消边界必须在任务退出前直接丢弃该 Future。
            std::future::pending::<anyhow::Result<ConnectionOutcome>>().await
        })
        .await
    });
    bounded(entered_rx).await.unwrap();
    if shutdown {
        shutdown_tx.send_replace(true);
    } else {
        drop(rx);
    }
    let result = bounded(task).await.unwrap().unwrap();
    assert!(matches!(result, ConnectionOutcome::Stop));
    assert!(dropped.load(Ordering::Acquire));
}

#[tokio::test]
async fn receiver_drop_cancels_pending_connection_write_before_task_completion() {
    pending_connection_is_cancelled(false).await;
}

#[tokio::test]
async fn shutdown_cancels_pending_connection_write_before_task_completion() {
    pending_connection_is_cancelled(true).await;
}
