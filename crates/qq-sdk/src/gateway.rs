use anyhow::{Result as AnyResult, anyhow};
use futures_util::{SinkExt, StreamExt};
use rand::RngExt;
use serde_json::json;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, mpsc, watch};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, info, warn};

use crate::client::QqClient;
use crate::session::{GatewaySession, SessionStore};
use crate::types::{
    GatewayHello, GatewayPayload, GatewayReady, OP_DISPATCH, OP_HEARTBEAT, OP_HEARTBEAT_ACK,
    OP_HELLO, OP_IDENTIFY, OP_INVALID_SESSION, OP_RECONNECT, OP_RESUME,
};

#[derive(Debug, Clone)]
pub struct GatewayConfig {
    pub gateway_url: Option<String>,
    pub intents: i64,
    pub shard: [i64; 2],
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub backoff_jitter: Duration,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            gateway_url: None,
            intents: crate::Intents::DEFAULT.config_value(),
            shard: [0, 1],
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
            backoff_jitter: Duration::from_millis(250),
        }
    }
}

impl GatewayConfig {
    pub fn with_gateway_url(mut self, url: impl Into<String>) -> Self {
        self.gateway_url = Some(url.into());
        self
    }
}

#[derive(Debug, Clone)]
pub struct GatewayEvent {
    pub payload: GatewayPayload,
    pub generation: u64,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct GatewayConnectionState {
    pub generation: u64,
    pub connected: bool,
}

#[derive(Debug, Default)]
struct SessionState {
    session_id: Option<String>,
    received_seq: Option<i64>,
    committed_seq: Option<i64>,
    generation: u64,
}

impl SessionState {
    fn prepare_reconnect(&mut self, clear_session: bool) {
        if clear_session {
            self.session_id = None;
            self.received_seq = None;
            self.committed_seq = None;
            self.generation = self.generation.wrapping_add(1);
        } else {
            self.received_seq = self.committed_seq;
        }
    }
}

/// QQ 官方 Gateway 连接监督器。
///
/// 监督器负责管理单次及重连后的 WebSocket 会话生命周期；调用方只需消费收到的业务事件，
/// 无需关心 hello、心跳、重连和会话恢复。关闭事件接收端或调用 [`Self::shutdown`]
/// 都会停止重连循环。
pub struct Gateway {
    client: QqClient,
    config: GatewayConfig,
    session_store: Option<Arc<dyn SessionStore>>,
    state: Arc<Mutex<SessionState>>,
    reconnect_tx: watch::Sender<u64>,
    connection_state: Arc<StdMutex<GatewayConnectionState>>,
    fatal_close: Arc<StdMutex<Option<(u16, String)>>>,
    lifecycle: Mutex<()>,
    supervisor: StdMutex<Option<tokio::task::JoinHandle<()>>>,
    shutdown_tx: watch::Sender<bool>,
}

impl std::fmt::Debug for Gateway {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Gateway")
            .field("gateway_url", &self.config.gateway_url)
            .field("intents", &self.config.intents)
            .finish_non_exhaustive()
    }
}

impl Gateway {
    pub fn new(client: QqClient, config: GatewayConfig) -> Self {
        let (reconnect_tx, _) = watch::channel(0);
        let (shutdown_tx, _) = watch::channel(false);
        Self {
            client,
            config,
            session_store: None,
            state: Arc::new(Mutex::new(SessionState::default())),
            reconnect_tx,
            connection_state: Arc::new(StdMutex::new(GatewayConnectionState::default())),
            fatal_close: Arc::new(StdMutex::new(None)),
            lifecycle: Mutex::new(()),
            supervisor: StdMutex::new(None),
            shutdown_tx,
        }
    }

    pub fn with_defaults(client: QqClient) -> Self {
        Self::new(client, GatewayConfig::default())
    }

    pub fn with_session_store(mut self, store: Arc<dyn SessionStore>) -> Self {
        self.session_store = Some(store);
        self
    }

    /// 启动 supervisor，并返回带会话代次的有界 Gateway payload 流。
    pub async fn start(&self) -> crate::Result<mpsc::Receiver<GatewayEvent>> {
        crate::Intents::from_config(self.config.intents)?;
        let _lifecycle = self.lifecycle.lock().await;
        {
            let mut supervisor = self.supervisor.lock().expect("supervisor lock poisoned");
            if supervisor.as_ref().is_some_and(|task| !task.is_finished()) {
                return Err(crate::Error::Gateway(
                    "supervisor is already running".into(),
                ));
            }
            supervisor.take();
        }
        self.shutdown_tx.send_replace(false);
        *self.fatal_close.lock().expect("fatal_close lock poisoned") = None;
        if let Some(store) = &self.session_store
            && let Some(session) = store.load(self.config.shard).await?
        {
            let mut state = self.state.lock().await;
            state.session_id = Some(session.session_id);
            state.received_seq = session.sequence;
            state.committed_seq = session.sequence;
        }
        let (tx, rx) = mpsc::channel(256);
        let mut reconnect = self.reconnect_tx.subscribe();
        let mut shutdown = self.shutdown_tx.subscribe();
        let gateway_url = match &self.config.gateway_url {
            Some(url) => url.clone(),
            None => self.client.gateway_bot().await?.url,
        };
        let client = self.client.clone();
        let config = self.config.clone();
        let session_store = self.session_store.clone();
        let state = self.state.clone();
        let connection_state = self.connection_state.clone();
        let fatal_close = self.fatal_close.clone();

        let supervisor = tokio::spawn(async move {
            let mut backoff = config.initial_backoff;
            let mut reconnect_generation = *reconnect.borrow();
            'supervisor: loop {
                if *shutdown.borrow() || tx.is_closed() {
                    break;
                }
                let token = match tokio::select! {
                    result = client.access_token() => result,
                    _ = tx.closed() => break,
                    changed = shutdown.changed() => {
                        if changed.is_ok() && *shutdown.borrow() {
                            break;
                        }
                        continue;
                    }
                } {
                    Ok(token) => token,
                    Err(error) => {
                        warn!(%error, "QQ Gateway token refresh failed");
                        tokio::select! {
                            _ = tokio::time::sleep(jittered_backoff(backoff, config.backoff_jitter)) => {}
                            _ = tx.closed() => break,
                            changed = shutdown.changed() => {
                                if changed.is_ok() && *shutdown.borrow() {
                                    break;
                                }
                            }
                        }
                        backoff = (backoff * 2).min(config.max_backoff);
                        continue;
                    }
                };
                let connected_at = Instant::now();
                match connection_until_stopped(
                    &tx,
                    shutdown.clone(),
                    run_connection(
                        &gateway_url,
                        &token,
                        &config,
                        &state,
                        &connection_state,
                        &tx,
                        &mut reconnect,
                        &mut reconnect_generation,
                        &mut shutdown,
                    ),
                )
                .await
                {
                    Ok(ConnectionOutcome::Stop) => break,
                    Ok(ConnectionOutcome::Reconnect { clear_session }) => {
                        state.lock().await.prepare_reconnect(clear_session);
                        if clear_session
                            && let Some(store) = &session_store
                            && let Err(error) = store.clear(config.shard).await
                        {
                            warn!(%error, "QQ Gateway session clear failed");
                        }
                    }
                    Ok(ConnectionOutcome::Fatal { code, reason }) => {
                        warn!(code, %reason, "QQ Gateway encountered a permanent close");
                        *fatal_close.lock().expect("fatal_close lock poisoned") =
                            Some((code, reason));
                        break;
                    }
                    Ok(ConnectionOutcome::Backpressure(event)) => {
                        state.lock().await.prepare_reconnect(false);
                        connection_state
                            .lock()
                            .expect("connection_state lock poisoned")
                            .connected = false;
                        let seq = event.payload.s;
                        tokio::select! {
                            biased;
                            _ = tx.closed() => break 'supervisor,
                            changed = shutdown.changed() => {
                                if changed.is_ok() && *shutdown.borrow() {
                                    break 'supervisor;
                                }
                            }
                            result = tx.send(event) => {
                                if result.is_err() {
                                    break;
                                }
                            }
                        }
                        if let Some(seq) = seq {
                            loop {
                                if state
                                    .lock()
                                    .await
                                    .committed_seq
                                    .is_some_and(|value| value >= seq)
                                {
                                    break;
                                }
                                tokio::select! {
                                    biased;
                                    _ = tx.closed() => break 'supervisor,
                                    changed = shutdown.changed() => {
                                        if changed.is_ok() && *shutdown.borrow() {
                                            break 'supervisor;
                                        }
                                    }
                                    _ = tokio::time::sleep(Duration::from_millis(25)) => {}
                                }
                                if *shutdown.borrow() {
                                    break;
                                }
                            }
                        }
                    }
                    Err(error) => {
                        state.lock().await.prepare_reconnect(false);
                        warn!(%error, "QQ Gateway connection ended");
                    }
                }
                connection_state
                    .lock()
                    .expect("connection_state lock poisoned")
                    .connected = false;
                if connected_at.elapsed() >= Duration::from_secs(30) {
                    backoff = config.initial_backoff;
                }
                if *shutdown.borrow() {
                    break;
                }
                tokio::select! {
                    _ = tokio::time::sleep(jittered_backoff(backoff, config.backoff_jitter)) => {}
                    _ = tx.closed() => break,
                    changed = shutdown.changed() => {
                        if changed.is_ok() && *shutdown.borrow() {
                            break;
                        }
                    }
                }
                backoff = (backoff * 2).min(config.max_backoff);
            }
            connection_state
                .lock()
                .expect("connection_state lock poisoned")
                .connected = false;
            info!("QQ Gateway supervisor stopped");
        });
        *self.supervisor.lock().expect("supervisor lock poisoned") = Some(supervisor);
        Ok(rx)
    }

    /// 主动断开当前连接，并从最后已提交的 sequence 恢复。
    pub fn reconnect(&self) {
        self.connection_state
            .lock()
            .expect("connection_state lock poisoned")
            .connected = false;
        self.reconnect_tx
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    pub async fn shutdown(&self) {
        let _lifecycle = self.lifecycle.lock().await;
        self.shutdown_tx.send_replace(true);
        let supervisor = self
            .supervisor
            .lock()
            .expect("supervisor lock poisoned")
            .take();
        if let Some(supervisor) = supervisor {
            supervisor.abort();
            let _ = supervisor.await;
        }
        self.connection_state
            .lock()
            .expect("connection_state lock poisoned")
            .connected = false;
    }

    pub async fn session(&self) -> (Option<String>, Option<i64>) {
        let state = self.state.lock().await;
        (state.session_id.clone(), state.committed_seq)
    }

    pub fn connection_state(&self) -> GatewayConnectionState {
        *self
            .connection_state
            .lock()
            .expect("connection_state lock poisoned")
    }

    /// 返回最近一次导致 Gateway 永久停止的 WebSocket 关闭码与原因。
    pub fn fatal_close(&self) -> Option<(u16, String)> {
        self.fatal_close
            .lock()
            .expect("fatal_close lock poisoned")
            .clone()
    }

    /// 在业务事件完成后提交 sequence；过期会话的提交会被忽略。
    pub async fn commit(&self, generation: u64, seq: i64) -> bool {
        let mut state = self.state.lock().await;
        if state.generation != generation {
            return false;
        }
        state.committed_seq = Some(state.committed_seq.map_or(seq, |current| current.max(seq)));
        let session = state.session_id.clone().map(|session_id| GatewaySession {
            session_id,
            sequence: state.committed_seq,
        });
        drop(state);
        if let (Some(store), Some(session)) = (&self.session_store, session)
            && let Err(error) = store.save(self.config.shard, &session).await
        {
            warn!(%error, "QQ Gateway session save failed");
        }
        true
    }
}

#[derive(Debug, Clone)]
enum ConnectionOutcome {
    Stop,
    Reconnect { clear_session: bool },
    Fatal { code: u16, reason: String },
    Backpressure(GatewayEvent),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CloseAction {
    Resume,
    Identify,
    Fatal,
}

// 在 `run_connection` 外层统一监听停止信号：避免底层 WebSocket 发送数据或发送 Close 帧阻塞时导致内部的 `select!` 无法及时退出。
async fn connection_until_stopped(
    tx: &mpsc::Sender<GatewayEvent>,
    mut shutdown: watch::Receiver<bool>,
    connection: impl std::future::Future<Output = AnyResult<ConnectionOutcome>>,
) -> AnyResult<ConnectionOutcome> {
    tokio::select! {
        biased;
        _ = tx.closed() => Ok(ConnectionOutcome::Stop),
        _ = async {
            while !*shutdown.borrow_and_update() {
                if shutdown.changed().await.is_err() {
                    break;
                }
            }
        } => Ok(ConnectionOutcome::Stop),
        result = connection => result,
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "单次连接上下文共享监督器状态通道，拆分参数对象反而增加样板代码"
)]
async fn run_connection(
    gateway_url: &str,
    token: &str,
    config: &GatewayConfig,
    state: &Arc<Mutex<SessionState>>,
    connection_state: &Arc<StdMutex<GatewayConnectionState>>,
    tx: &mpsc::Sender<GatewayEvent>,
    reconnect: &mut watch::Receiver<u64>,
    reconnect_generation: &mut u64,
    shutdown: &mut watch::Receiver<bool>,
) -> AnyResult<ConnectionOutcome> {
    let url = gateway_url_with_query(gateway_url);
    let (socket, _) = tokio::select! {
        result = connect_async(&url) => result?,
        _ = tx.closed() => return Ok(ConnectionOutcome::Stop),
        changed = shutdown.changed() => {
            if changed.is_ok() && *shutdown.borrow() {
                return Ok(ConnectionOutcome::Stop);
            }
            return Ok(ConnectionOutcome::Reconnect { clear_session: false });
        }
    };
    let (mut writer, mut reader) = socket.split();
    let mut heartbeat: Option<tokio::time::Interval> = None;
    let mut heartbeat_pending = false;

    loop {
        tokio::select! {
            _ = tx.closed() => {
                let _ = writer.send(Message::Close(None)).await;
                return Ok(ConnectionOutcome::Stop);
            }
            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() {
                    let _ = writer.send(Message::Close(None)).await;
                    return Ok(ConnectionOutcome::Stop);
                }
            }
            changed = reconnect.changed() => {
                if changed.is_ok() && *reconnect.borrow() != *reconnect_generation {
                    *reconnect_generation = *reconnect.borrow();
                    let _ = writer.send(Message::Close(None)).await;
                    return Ok(ConnectionOutcome::Reconnect { clear_session: false });
                }
            }
            message = reader.next() => {
                let Some(message) = message else {
                    return Ok(ConnectionOutcome::Reconnect { clear_session: false });
                };
                match message? {
                    Message::Text(text) => {
                        let payload: GatewayPayload = serde_json::from_str(&text)?;
                        if let Some(seq) = payload.s {
                            state.lock().await.received_seq = Some(seq);
                        }
                        match payload.op {
                            OP_HELLO => {
                                let hello: GatewayHello = serde_json::from_value(payload.d.clone().ok_or_else(|| anyhow!("QQ hello has no data"))?)?;
                                let interval = Duration::from_millis(hello.heartbeat_interval.max(1) as u64);
                                heartbeat = Some(tokio::time::interval_at(
                                    tokio::time::Instant::now() + interval,
                                    interval,
                                ));
                                // 先拷出状态并立即释放 `state` 锁，再分支执行鉴权写入；
                                // 若直接在 `if let` 条件里 `state.lock().await`，锁守卫会一直延续到整个 `Some` 分支结束。
                                let (session_id, seq) = {
                                    let state = state.lock().await;
                                    (state.session_id.clone(), state.committed_seq)
                                };
                                if let Some(session_id) = session_id {
                                    send_payload(
                                        &mut writer,
                                        OP_RESUME,
                                        resume_data(token, &session_id, seq),
                                    )
                                    .await?;
                                } else {
                                    send_payload(
                                        &mut writer,
                                        OP_IDENTIFY,
                                        identify_data(token, config.intents, config.shard),
                                    )
                                    .await?;
                                }
                            }
                            OP_DISPATCH => {
                                if payload.t.as_deref() == Some("READY")
                                    && let Some(data) = payload.d.as_ref()
                                        && let Ok(ready) = serde_json::from_value::<GatewayReady>(data.clone()) {
                                            state.lock().await.session_id = Some(ready.session_id);
                                            info!("QQ Gateway READY");
                                        }
                                let generation = state.lock().await.generation;
                                {
                                    let mut connection = connection_state
                                        .lock()
                                        .expect("connection_state lock poisoned");
                                    connection.generation = generation;
                                    if matches!(payload.t.as_deref(), Some("READY" | "RESUMED")) {
                                        connection.connected = true;
                                    }
                                }
                                let event = GatewayEvent {
                                    payload,
                                    generation,
                                };
                                match tx.try_send(event) {
                                    Ok(()) => {}
                                    Err(mpsc::error::TrySendError::Closed(_)) => {
                                        return Ok(ConnectionOutcome::Stop);
                                    }
                                    Err(mpsc::error::TrySendError::Full(event)) => {
                                        warn!("QQ Gateway 业务事件队列已满，断开连接并在离线状态施加背压");
                                        return Ok(ConnectionOutcome::Backpressure(event));
                                    }
                                }
                            }
                            OP_HEARTBEAT => {
                                let seq = state.lock().await.received_seq;
                                send_payload(&mut writer, OP_HEARTBEAT, json!(seq)).await?;
                                heartbeat_pending = true;
                            }
                            OP_HEARTBEAT_ACK => {
                                heartbeat_pending = false;
                                debug!("QQ Gateway heartbeat ACK");
                            }
                            OP_RECONNECT => return Ok(ConnectionOutcome::Reconnect { clear_session: false }),
                            OP_INVALID_SESSION => {
                                let resumable = payload.d.as_ref().and_then(|value| value.as_bool()).unwrap_or(false);
                                return Ok(ConnectionOutcome::Reconnect { clear_session: !resumable });
                            }
                            _ => {}
                        }
                    }
                    Message::Close(frame) => {
                        let Some(frame) = frame else {
                            return Ok(ConnectionOutcome::Reconnect { clear_session: false });
                        };
                        let code = u16::from(frame.code);
                        let reason = frame.reason.to_string();
                        return Ok(match close_action(code) {
                            CloseAction::Resume => ConnectionOutcome::Reconnect { clear_session: false },
                            CloseAction::Identify => ConnectionOutcome::Reconnect { clear_session: true },
                            CloseAction::Fatal => ConnectionOutcome::Fatal { code, reason },
                        });
                    }
                    Message::Ping(data) => writer.send(Message::Pong(data)).await?,
                    _ => {}
                }
            }
            _ = async {
                if let Some(interval) = heartbeat.as_mut() {
                    interval.tick().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                if heartbeat_pending {
                    return Ok(ConnectionOutcome::Reconnect { clear_session: false });
                }
                let seq = state.lock().await.received_seq;
                send_payload(&mut writer, OP_HEARTBEAT, json!(seq)).await?;
                heartbeat_pending = true;
            }
        }
    }
}

fn identify_data(token: &str, intents: i64, shard: [i64; 2]) -> serde_json::Value {
    json!({
        "token": format!("QQBot {}", token),
        "intents": intents,
        "shard": shard,
    })
}

fn resume_data(token: &str, session_id: &str, seq: Option<i64>) -> serde_json::Value {
    json!({
        "token": token,
        "session_id": session_id,
        "seq": seq,
    })
}

async fn send_payload<S>(writer: &mut S, op: i32, data: serde_json::Value) -> AnyResult<()>
where
    S: futures_util::sink::Sink<Message> + Unpin,
    S::Error: std::error::Error + Send + Sync + 'static,
{
    let payload = GatewayPayload {
        id: None,
        op,
        d: Some(data),
        s: None,
        t: None,
    };
    writer
        .send(Message::Text(serde_json::to_string(&payload)?.into()))
        .await
        .map_err(|error| anyhow!(error))?;
    Ok(())
}

fn close_action(code: u16) -> CloseAction {
    match code {
        4009 => CloseAction::Resume,
        4006 | 4007 | 4008 | 4900..=4913 => CloseAction::Identify,
        4001 | 4002 | 4010..=4014 | 4914 | 4915 => CloseAction::Fatal,
        _ => CloseAction::Identify,
    }
}

fn jittered_backoff(backoff: Duration, jitter: Duration) -> Duration {
    if jitter.is_zero() {
        return backoff;
    }
    let max_millis = jitter.as_millis().min(u64::MAX as u128) as u64;
    backoff + Duration::from_millis(rand::rng().random_range(0..=max_millis))
}

fn gateway_url_with_query(url: &str) -> String {
    let (base, query) = url
        .split_once('?')
        .map_or((url, None), |(base, query)| (base, Some(query)));
    let mut base = base.trim_end_matches('/').to_string();
    let authority = base
        .split_once("://")
        .map(|(_, remainder)| remainder)
        .unwrap_or(&base);
    if !authority.contains('/') {
        base.push('/');
    }
    match query {
        Some(query) => format!("{base}?{query}&v=1&encoding=json"),
        None => format!("{base}?v=1&encoding=json"),
    }
}

#[cfg(test)]
mod fault_tests;

impl Drop for Gateway {
    fn drop(&mut self) {
        self.shutdown_tx.send_replace(true);
        if let Some(task) = self
            .supervisor
            .get_mut()
            .unwrap_or_else(|error| error.into_inner())
            .take()
        {
            task.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CloseAction, Gateway, GatewayConfig, SessionState, close_action, gateway_url_with_query,
        identify_data, resume_data,
    };
    use crate::{QqClient, QqClientConfig};
    use futures_util::{SinkExt, StreamExt};
    use serde_json::json;
    use std::time::Duration;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    pub(super) async fn spawn_token_server() -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buffer = [0_u8; 4096];
                    let mut request = Vec::new();
                    loop {
                        let read = socket.read(&mut buffer).await.unwrap();
                        if read == 0 {
                            return;
                        }
                        request.extend_from_slice(&buffer[..read]);
                        if request.windows(4).any(|value| value == b"\r\n\r\n") {
                            break;
                        }
                    }
                    let body = r#"{"access_token":"access-token","expires_in":7200}"#;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    socket.write_all(response.as_bytes()).await.unwrap();
                });
            }
        });
        (format!("http://{address}/token"), task)
    }

    #[tokio::test]
    async fn websocket_identifies_dispatches_and_commits() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway_address = listener.local_addr().unwrap();
        let gateway_server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(socket).await.unwrap();
            socket
                .send(Message::Text(
                    json!({"op": 10, "d": {"heartbeat_interval": 60000}})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            let Message::Text(identify) = socket.next().await.unwrap().unwrap() else {
                panic!("identify")
            };
            let identify: serde_json::Value = serde_json::from_str(&identify).unwrap();
            assert_eq!(identify["op"], 2);
            assert_eq!(identify["d"]["token"], "QQBot access-token");
            assert_eq!(
                identify["d"]["intents"],
                crate::Intents::DEFAULT.config_value()
            );
            socket
                .send(Message::Text(
                    json!({
                        "op": 0,
                        "s": 1,
                        "t": "READY",
                        "d": {"session_id": "session", "user": {"id": "bot"}}
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
            socket
                .send(Message::Text(
                    json!({
                        "id": "event",
                        "op": 0,
                        "s": 2,
                        "t": "C2C_MESSAGE_CREATE",
                        "d": {"id": "message", "author_user_openid": "user", "content": "hi"}
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
            futures_util::future::pending::<()>().await;
        });
        let (token_url, token_server) = spawn_token_server().await;
        let client = QqClient::new(QqClientConfig::new("app", "secret").with_token_url(token_url));
        let gateway = Gateway::new(
            client,
            GatewayConfig {
                gateway_url: Some(format!("ws://{gateway_address}")),
                backoff_jitter: Duration::ZERO,
                ..Default::default()
            },
        );
        let mut events = gateway.start().await.unwrap();
        let ready = tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ready.payload.t.as_deref(), Some("READY"));
        let message = tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(message.payload.t.as_deref(), Some("C2C_MESSAGE_CREATE"));
        assert_eq!(gateway.session().await.1, None);
        assert!(gateway.commit(message.generation, 2).await);
        assert_eq!(gateway.session().await.1, Some(2));
        gateway.shutdown().await;
        gateway_server.abort();
        token_server.abort();
    }

    #[test]
    fn identify_and_resume_use_different_token_formats() {
        let identify = identify_data("access-token", 1 << 25, [2, 4]);
        assert_eq!(identify["token"], "QQBot access-token");
        assert_eq!(identify["shard"], serde_json::json!([2, 4]));

        let resume = resume_data("access-token", "session", Some(42));
        assert_eq!(resume["token"], "access-token");
        assert_eq!(resume["session_id"], "session");
        assert_eq!(resume["seq"], 42);
    }

    #[tokio::test]
    async fn commit_sequence_is_monotonic() {
        let client = QqClient::new(QqClientConfig::new("app", "secret"));
        let gateway = Gateway::with_defaults(client);
        assert!(gateway.commit(0, 42).await);
        assert!(gateway.commit(0, 21).await);
        assert_eq!(gateway.session().await.1, Some(42));
    }

    #[tokio::test]
    async fn stale_generation_cannot_commit_into_new_session() {
        let client = QqClient::new(QqClientConfig::new("app", "secret"));
        let gateway = Gateway::with_defaults(client);
        assert!(gateway.commit(0, 42).await);
        gateway.state.lock().await.prepare_reconnect(true);
        assert!(!gateway.commit(0, 64).await);
        assert_eq!(gateway.session().await.1, None);
        assert!(gateway.commit(1, 1).await);
        assert_eq!(gateway.session().await.1, Some(1));
    }

    #[tokio::test]
    async fn rejects_second_concurrent_start() {
        let client = QqClient::new(
            QqClientConfig::new("app", "secret").with_token_url("http://127.0.0.1:1/token"),
        );
        let gateway = Gateway::new(
            client,
            GatewayConfig {
                gateway_url: Some("ws://127.0.0.1:1".into()),
                initial_backoff: Duration::from_secs(60),
                ..Default::default()
            },
        );
        let events = gateway.start().await.unwrap();
        assert!(gateway.start().await.is_err());
        drop(events);
        gateway.shutdown().await;
    }

    #[tokio::test]
    async fn dropping_receiver_stops_supervisor() {
        let client = QqClient::new(
            QqClientConfig::new("app", "secret").with_token_url("http://127.0.0.1:1/token"),
        );
        let gateway = Gateway::new(
            client,
            GatewayConfig {
                gateway_url: Some("ws://127.0.0.1:1".into()),
                initial_backoff: Duration::from_secs(60),
                ..Default::default()
            },
        );
        let events = gateway.start().await.unwrap();
        drop(events);
        let supervisor = gateway.supervisor.lock().unwrap().take().unwrap();
        tokio::time::timeout(Duration::from_secs(1), supervisor)
            .await
            .expect("dropping receiver should stop supervisor")
            .unwrap();
    }

    #[tokio::test]
    async fn shutdown_aborts_supervisor_during_backoff() {
        let client = QqClient::new(
            QqClientConfig::new("app", "secret").with_token_url("http://127.0.0.1:1/token"),
        );
        let gateway = Gateway::new(
            client,
            GatewayConfig {
                gateway_url: Some("ws://127.0.0.1:1".into()),
                initial_backoff: Duration::from_secs(60),
                ..Default::default()
            },
        );
        let _events = gateway.start().await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), gateway.shutdown())
            .await
            .expect("shutdown should not wait for token retry backoff");
        assert!(!gateway.connection_state().connected);
    }

    #[test]
    fn reconnect_rolls_received_sequence_back_to_committed() {
        let mut state = SessionState {
            session_id: Some("session".into()),
            received_seq: Some(64),
            committed_seq: Some(42),
            generation: 0,
        };
        state.prepare_reconnect(false);
        assert_eq!(state.session_id.as_deref(), Some("session"));
        assert_eq!(state.received_seq, Some(42));
        assert_eq!(state.committed_seq, Some(42));

        state.prepare_reconnect(true);
        assert!(state.session_id.is_none());
        assert!(state.received_seq.is_none());
        assert!(state.committed_seq.is_none());
        assert_eq!(state.generation, 1);
    }

    #[test]
    fn classifies_gateway_close_codes() {
        assert_eq!(close_action(4009), CloseAction::Resume);
        assert_eq!(close_action(4006), CloseAction::Identify);
        assert_eq!(close_action(4900), CloseAction::Identify);
        assert_eq!(close_action(4014), CloseAction::Fatal);
        assert_eq!(close_action(4915), CloseAction::Fatal);
    }

    #[test]
    fn appends_gateway_query_without_duplicate_separator() {
        assert_eq!(
            gateway_url_with_query("wss://gateway.test"),
            "wss://gateway.test/?v=1&encoding=json"
        );
        assert_eq!(
            gateway_url_with_query("wss://gateway.test?x=1"),
            "wss://gateway.test/?x=1&v=1&encoding=json"
        );
    }

    #[tokio::test]
    async fn fatal_close_code_is_recorded_when_supervisor_exits() {
        use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway_address = listener.local_addr().unwrap();
        let gateway_server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(socket).await.unwrap();
            socket
                .send(Message::Close(Some(CloseFrame {
                    code: CloseCode::from(4014),
                    reason: "disallowed intents".into(),
                })))
                .await
                .unwrap();
        });
        let (token_url, token_server) = spawn_token_server().await;
        let client = QqClient::new(QqClientConfig::new("app", "secret").with_token_url(token_url));
        let gateway = Gateway::new(
            client,
            GatewayConfig {
                gateway_url: Some(format!("ws://{gateway_address}")),
                backoff_jitter: Duration::ZERO,
                ..Default::default()
            },
        );
        let mut events = gateway.start().await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(2), events.recv())
                .await
                .expect("stream should close after fatal close")
                .is_none()
        );
        assert_eq!(
            gateway.fatal_close(),
            Some((4014, "disallowed intents".to_string()))
        );
        gateway.shutdown().await;
        gateway_server.abort();
        token_server.abort();
    }
}
