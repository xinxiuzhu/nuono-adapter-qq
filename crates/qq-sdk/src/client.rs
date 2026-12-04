use crate::{
    ApiError, Error, Result,
    error::ApiErrorBody,
    media::{MediaUpload, c2c_media_upload_path, group_media_upload_path},
    types::{
        AccessTokenResponse, BotInfo, GatewayResponse, MediaUploadResponse, SendMessageResponse,
    },
};
use reqwest::{Client, Method, Response};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;
use tracing::debug;

pub const DEFAULT_BASE_URL: &str = "https://api.bot.qq.com";
pub const DEFAULT_TOKEN_URL: &str = "https://api.bot.qq.com/app/getAppAccessToken";

#[derive(Clone)]
pub struct QqClientConfig {
    pub app_id: String,
    pub client_secret: String,
    pub base_url: String,
    pub token_url: String,
    pub refresh_skew: Duration,
    pub timeout: Duration,
}

impl std::fmt::Debug for QqClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QqClientConfig")
            .field("app_id", &self.app_id)
            .field("client_secret", &"[REDACTED]")
            .field("base_url", &self.base_url)
            .field("token_url", &self.token_url)
            .field("refresh_skew", &self.refresh_skew)
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl QqClientConfig {
    pub fn new(app_id: impl Into<String>, client_secret: impl Into<String>) -> Self {
        Self {
            app_id: app_id.into(),
            client_secret: client_secret.into(),
            base_url: DEFAULT_BASE_URL.to_string(),
            token_url: DEFAULT_TOKEN_URL.to_string(),
            refresh_skew: Duration::from_secs(60),
            timeout: Duration::from_secs(30),
        }
    }

    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into().trim_end_matches('/').to_string();
        self
    }

    pub fn with_token_url(mut self, token_url: impl Into<String>) -> Self {
        self.token_url = token_url.into();
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

#[derive(Debug, Clone)]
struct CachedToken {
    value: String,
    expires_at: Instant,
}

#[derive(Clone)]
pub struct QqClient {
    http: Client,
    pub(crate) media_http: Client,
    pub(crate) media_uploads: Arc<crate::media_upload::MediaUploads>,
    pub(crate) material_images: Arc<crate::material::MaterialImages>,
    config: QqClientConfig,
    token: Arc<Mutex<Option<CachedToken>>>,
}

impl std::fmt::Debug for QqClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QqClient")
            .field("base_url", &self.config.base_url)
            .field("token_url", &self.config.token_url)
            .finish_non_exhaustive()
    }
}

impl QqClient {
    pub fn new(config: QqClientConfig) -> Self {
        let http = Client::builder()
            .timeout(config.timeout)
            .build()
            .expect("reqwest client configuration is valid");
        Self::with_http_client(config, http)
    }

    pub fn with_http_client(config: QqClientConfig, http: Client) -> Self {
        // 对象存储预签名 URL 的上传请求不得携带机器人 API 凭据或调用方默认请求头，且禁止跟随重定向。
        let media_http = Client::builder()
            .timeout(config.timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("media HTTP client configuration is valid");
        Self {
            http,
            media_http,
            media_uploads: Arc::new(crate::media_upload::MediaUploads::new()),
            material_images: Arc::new(crate::material::MaterialImages::new()),
            config,
            token: Arc::new(Mutex::new(None)),
        }
    }

    pub fn config(&self) -> &QqClientConfig {
        &self.config
    }

    pub async fn access_token(&self) -> Result<String> {
        let mut guard = self.token.lock().await;
        if let Some(cached) = guard.as_ref()
            && cached.expires_at > Instant::now() + self.config.refresh_skew
        {
            return Ok(cached.value.clone());
        }

        let response = self
            .http
            .post(&self.config.token_url)
            .json(&json!({
                "appId": self.config.app_id,
                "clientSecret": self.config.client_secret,
            }))
            .send()
            .await
            .map_err(|error| Error::transport("get access token", error))?;
        let status = response.status();
        let retry_after = retry_after(&response);
        let text = response
            .text()
            .await
            .map_err(|error| Error::transport("read access token response", error))?;
        if !status.is_success() {
            return Err(api_error("get access token", status, retry_after, text).into());
        }
        if serde_json::from_str::<ApiErrorBody>(&text)
            .ok()
            .and_then(|body| body.effective_code())
            .is_some_and(|code| code != 0)
        {
            return Err(api_error("get access token", status, retry_after, text).into());
        }
        let token: AccessTokenResponse = serde_json::from_str(&text)
            .map_err(|error| Error::protocol("parse access token response", error))?;
        if token.access_token.is_empty() {
            return Err(Error::Validation(format!(
                "access token response has no token: {}",
                token.error_description.or(token.error).unwrap_or_default()
            )));
        }
        let value = token.access_token;
        let expires_at = Instant::now() + Duration::from_secs(token.expires_in.max(1) as u64);
        *guard = Some(CachedToken {
            value: value.clone(),
            expires_at,
        });
        Ok(value)
    }

    fn endpoint(&self, path: &str) -> String {
        format!("{}{}", self.config.base_url, path)
    }

    pub(crate) async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Response> {
        const MAX_ATTEMPTS: usize = 3;
        let mut refreshed_after_unauthorized = false;

        for attempt in 0..MAX_ATTEMPTS {
            let token = self.access_token().await?;
            let mut request = self
                .http
                .request(method.clone(), self.endpoint(path))
                .header("Authorization", format!("QQBot {token}"))
                .header("X-Union-Appid", &self.config.app_id);
            if let Some(body) = &body {
                request = request.json(body);
            }
            debug!(path, attempt, "QQ API request");
            let response = request
                .send()
                .await
                .map_err(|error| Error::transport(path, error))?;
            let status = response.status();
            if status.is_success() {
                return Ok(response);
            }

            if status == reqwest::StatusCode::UNAUTHORIZED && !refreshed_after_unauthorized {
                *self.token.lock().await = None;
                refreshed_after_unauthorized = true;
                continue;
            }

            let retry_after = retry_after(&response);
            let retryable = method == Method::GET
                && (status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error());
            let text = response.text().await.unwrap_or_default();
            if retryable && attempt + 1 < MAX_ATTEMPTS {
                let delay =
                    retry_after.unwrap_or_else(|| Duration::from_millis(250 * (1_u64 << attempt)));
                tokio::time::sleep(delay).await;
                continue;
            }
            return Err(api_error(path, status, retry_after, text).into());
        }

        Err(Error::Validation(format!(
            "request exhausted retries: {path}"
        )))
    }

    pub(crate) async fn request_json<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<T> {
        let response = self.request(method, path, body).await?;
        let status = response.status();
        let retry_after = retry_after(&response);
        let text = response
            .text()
            .await
            .map_err(|error| Error::transport(format!("read {path} response"), error))?;
        if serde_json::from_str::<ApiErrorBody>(&text)
            .ok()
            .and_then(|body| body.effective_code())
            .is_some_and(|code| code != 0)
        {
            return Err(api_error(path, status, retry_after, text).into());
        }
        serde_json::from_str(&text)
            .map_err(|error| Error::protocol(format!("parse {path} response"), error))
    }

    /// 发起请求并解析 JSON 响应；若接口按约定返回空响应体则归一化为空对象 `{}`。
    pub(crate) async fn request_value(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value> {
        let response = self.request(method, path, body).await?;
        let status = response.status();
        let retry_after = retry_after(&response);
        let text = response
            .text()
            .await
            .map_err(|error| Error::transport(format!("read {path} response"), error))?;
        if text.trim().is_empty() {
            return Ok(json!({}));
        }
        if serde_json::from_str::<ApiErrorBody>(&text)
            .ok()
            .and_then(|body| body.effective_code())
            .is_some_and(|code| code != 0)
        {
            return Err(api_error(path, status, retry_after, text).into());
        }
        serde_json::from_str(&text)
            .map_err(|error| Error::protocol(format!("parse {path} response"), error))
    }

    pub async fn request_raw<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<T> {
        self.request_json(method, path, body).await
    }

    pub async fn gateway(&self) -> Result<GatewayResponse> {
        self.request_json(Method::GET, "/gateway", None).await
    }

    pub async fn gateway_bot(&self) -> Result<GatewayResponse> {
        self.request_json(Method::GET, "/gateway/bot", None).await
    }

    pub async fn bot_info(&self) -> Result<BotInfo> {
        self.request_json(Method::GET, "/users/@me", None).await
    }

    pub async fn send_group_text(
        &self,
        group_openid: &str,
        content: &str,
    ) -> Result<SendMessageResponse> {
        self.send_group_message(group_openid, Self::message_body(content))
            .await
    }

    pub async fn send_c2c_text(&self, openid: &str, content: &str) -> Result<SendMessageResponse> {
        self.send_c2c_message(openid, Self::message_body(content))
            .await
    }

    pub async fn send_group_message(
        &self,
        group_openid: &str,
        body: Value,
    ) -> Result<SendMessageResponse> {
        self.request_json(
            Method::POST,
            &format!("/v2/groups/{}/messages", urlencoding::encode(group_openid)),
            Some(body),
        )
        .await
    }

    pub async fn send_c2c_message(&self, openid: &str, body: Value) -> Result<SendMessageResponse> {
        self.request_json(
            Method::POST,
            &format!("/v2/users/{}/messages", urlencoding::encode(openid)),
            Some(body),
        )
        .await
    }

    /// 调用 `/interactions/{id}` 接口确认按钮或菜单交互（独立于接收 Webhook 事件的 HTTP 响应）。
    pub async fn ack_interaction(&self, interaction_id: &str, code: u8) -> Result<()> {
        if interaction_id.trim().is_empty() || code > 5 {
            return Err(Error::Validation(
                "invalid interaction acknowledgement".into(),
            ));
        }
        self.request(
            Method::PUT,
            &format!("/interactions/{}", urlencoding::encode(interaction_id)),
            Some(json!({"code": code})),
        )
        .await?;
        Ok(())
    }

    /// 上传群聊富媒体文件（超过 5 MiB 的二进制内容自动走分片上传）。
    ///
    /// # Errors
    /// 当参数校验失败、协议/平台报错、上传被取消或超时时返回错误。
    pub async fn upload_group_media(
        &self,
        group_openid: &str,
        media: &MediaUpload,
    ) -> Result<MediaUploadResponse> {
        self.upload_media(&group_media_upload_path(group_openid), media)
            .await
    }

    /// 上传单聊（C2C）富媒体文件，按接收方维度独立缓存上传结果。
    ///
    /// # Errors
    /// 当参数校验失败、协议/平台报错、上传被取消或超时时返回错误。
    pub async fn upload_c2c_media(
        &self,
        openid: &str,
        media: &MediaUpload,
    ) -> Result<MediaUploadResponse> {
        self.upload_media(&c2c_media_upload_path(openid), media)
            .await
    }

    /// 强制通过分片上传通道上传群聊本地媒体，以获取平台返回的临时下载 URL（`raw_url`）。
    ///
    /// # Errors
    /// 若输入为远程 URL 或普通文件、响应未返回下载链接或上传失败，则返回错误。
    pub async fn upload_group_media_url(
        &self,
        group_openid: &str,
        media: &MediaUpload,
    ) -> Result<MediaUploadResponse> {
        self.upload_media_url(&group_media_upload_path(group_openid), media)
            .await
    }

    /// 强制通过分片上传通道上传单聊（C2C）本地媒体，并获取面向该接收方的临时下载 URL（`raw_url`）。
    ///
    /// # Errors
    /// 若输入为远程 URL 或普通文件、响应未返回下载链接或上传失败，则返回错误。
    pub async fn upload_c2c_media_url(
        &self,
        openid: &str,
        media: &MediaUpload,
    ) -> Result<MediaUploadResponse> {
        self.upload_media_url(&c2c_media_upload_path(openid), media)
            .await
    }

    pub async fn recall_group(&self, group_openid: &str, message_id: &str) -> Result<()> {
        self.recall_group_with_hidetip(group_openid, message_id, false)
            .await
    }

    pub async fn recall_group_with_hidetip(
        &self,
        group_openid: &str,
        message_id: &str,
        hidetip: bool,
    ) -> Result<()> {
        self.request(
            Method::DELETE,
            &recall_path("group", group_openid, message_id, hidetip),
            None,
        )
        .await?;
        Ok(())
    }

    pub async fn recall_c2c(&self, openid: &str, message_id: &str) -> Result<()> {
        self.recall_c2c_with_hidetip(openid, message_id, false)
            .await
    }

    pub async fn recall_c2c_with_hidetip(
        &self,
        openid: &str,
        message_id: &str,
        hidetip: bool,
    ) -> Result<()> {
        self.request(
            Method::DELETE,
            &recall_path("user", openid, message_id, hidetip),
            None,
        )
        .await?;
        Ok(())
    }

    pub fn group_message_path(group_openid: &str) -> String {
        format!("/v2/groups/{group_openid}/messages")
    }

    pub fn c2c_message_path(openid: &str) -> String {
        format!("/v2/users/{openid}/messages")
    }

    pub fn message_body(content: &str) -> Value {
        json!({"content": content, "msg_type": 0})
    }
}

fn retry_after(response: &Response) -> Option<Duration> {
    response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .map(Duration::from_secs)
}

pub(crate) fn api_error(
    operation: impl Into<String>,
    status: reqwest::StatusCode,
    retry_after: Option<Duration>,
    body: String,
) -> ApiError {
    let parsed = serde_json::from_str::<ApiErrorBody>(&body).unwrap_or_default();
    ApiError {
        operation: operation.into(),
        status,
        code: parsed.effective_code(),
        message: parsed.message,
        trace_id: parsed.trace_id,
        retry_after,
        retryable: status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error(),
        body,
    }
}

fn recall_path(kind: &str, target: &str, message_id: &str, hidetip: bool) -> String {
    let prefix = if kind == "group" { "groups" } else { "users" };
    let suffix = if hidetip { "?hidetip=true" } else { "" };
    format!(
        "/v2/{}/{}/messages/{}{}",
        prefix,
        urlencoding::encode(target),
        urlencoding::encode(message_id),
        suffix
    )
}

#[cfg(test)]
mod tests {
    use super::{QqClient, QqClientConfig};
    use crate::{
        Error,
        media::{
            MediaType, MediaUpload, c2c_media_upload_path, group_media_upload_path,
            media_upload_body,
        },
    };
    use serde_json::json;
    use std::{
        collections::HashMap,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    #[derive(Debug)]
    struct TestRequest {
        path: String,
        headers: HashMap<String, String>,
    }

    struct TestResponse {
        status: u16,
        headers: Vec<(&'static str, String)>,
        body: String,
    }

    impl TestResponse {
        fn json(status: u16, body: serde_json::Value) -> Self {
            Self {
                status,
                headers: vec![("Content-Type", "application/json".into())],
                body: body.to_string(),
            }
        }
    }

    async fn spawn_http_server(
        handler: Arc<dyn Fn(TestRequest) -> TestResponse + Send + Sync>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let handler = handler.clone();
                tokio::spawn(async move {
                    let mut buffer = Vec::new();
                    let mut chunk = [0_u8; 4096];
                    let header_end = loop {
                        let read = socket.read(&mut chunk).await.unwrap();
                        if read == 0 {
                            return;
                        }
                        buffer.extend_from_slice(&chunk[..read]);
                        if let Some(index) =
                            buffer.windows(4).position(|value| value == b"\r\n\r\n")
                        {
                            break index + 4;
                        }
                    };
                    let headers_text = String::from_utf8_lossy(&buffer[..header_end]);
                    let mut lines = headers_text.lines();
                    let request_line = lines.next().unwrap_or_default();
                    let path = request_line
                        .split_whitespace()
                        .nth(1)
                        .unwrap_or("/")
                        .to_string();
                    let headers = lines
                        .filter_map(|line| line.split_once(':'))
                        .map(|(name, value)| {
                            (name.trim().to_ascii_lowercase(), value.trim().to_string())
                        })
                        .collect::<HashMap<_, _>>();
                    let content_length = headers
                        .get("content-length")
                        .and_then(|value| value.parse::<usize>().ok())
                        .unwrap_or(0);
                    while buffer.len() < header_end + content_length {
                        let read = socket.read(&mut chunk).await.unwrap();
                        if read == 0 {
                            break;
                        }
                        buffer.extend_from_slice(&chunk[..read]);
                    }

                    let response = handler(TestRequest { path, headers });
                    let reason = match response.status {
                        200 => "OK",
                        400 => "Bad Request",
                        401 => "Unauthorized",
                        429 => "Too Many Requests",
                        _ => "Error",
                    };
                    let mut head = format!(
                        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
                        response.status,
                        reason,
                        response.body.len()
                    );
                    for (name, value) in response.headers {
                        head.push_str(&format!("{name}: {value}\r\n"));
                    }
                    head.push_str("\r\n");
                    socket.write_all(head.as_bytes()).await.unwrap();
                    socket.write_all(response.body.as_bytes()).await.unwrap();
                });
            }
        });
        (format!("http://{address}"), task)
    }

    #[test]
    fn endpoint_and_body_helpers_are_stable() {
        assert_eq!(QqClient::group_message_path("g"), "/v2/groups/g/messages");
        assert_eq!(QqClient::c2c_message_path("u"), "/v2/users/u/messages");
        assert_eq!(
            QqClient::message_body("hi"),
            json!({"content": "hi", "msg_type": 0})
        );
        assert_eq!(
            super::recall_path("group", "g", "m", false),
            "/v2/groups/g/messages/m"
        );
        assert_eq!(
            super::recall_path("user", "u", "m", true),
            "/v2/users/u/messages/m?hidetip=true"
        );
        assert_eq!(group_media_upload_path("g"), "/v2/groups/g/files");
        assert_eq!(c2c_media_upload_path("u"), "/v2/users/u/files");
        assert_eq!(
            media_upload_body(&MediaUpload {
                file_type: MediaType::Image,
                url: Some("https://x/image".into()),
                file_data: None,
                file_name: None,
                srv_send_msg: true,
            }),
            json!({"file_type": 1, "url": "https://x/image", "srv_send_msg": true})
        );
    }

    #[tokio::test]
    async fn concurrent_access_token_requests_are_single_flight() {
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = calls.clone();
        let (base_url, server) = spawn_http_server(Arc::new(move |request| {
            assert_eq!(request.path, "/token");
            handler_calls.fetch_add(1, Ordering::SeqCst);
            TestResponse::json(200, json!({"access_token": "token", "expires_in": 7200}))
        }))
        .await;
        let client = QqClient::new(
            QqClientConfig::new("app", "secret").with_token_url(format!("{base_url}/token")),
        );
        let mut tasks = Vec::new();
        for _ in 0..16 {
            let client = client.clone();
            tasks.push(tokio::spawn(
                async move { client.access_token().await.unwrap() },
            ));
        }
        for task in tasks {
            assert_eq!(task.await.unwrap(), "token");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        server.abort();
    }

    #[tokio::test]
    async fn unauthorized_response_refreshes_token_once() {
        let token_calls = Arc::new(AtomicUsize::new(0));
        let api_calls = Arc::new(AtomicUsize::new(0));
        let handler_token_calls = token_calls.clone();
        let handler_api_calls = api_calls.clone();
        let (base_url, server) =
            spawn_http_server(Arc::new(move |request| match request.path.as_str() {
                "/token" => {
                    let call = handler_token_calls.fetch_add(1, Ordering::SeqCst) + 1;
                    TestResponse::json(
                        200,
                        json!({
                            "access_token": format!("token-{call}"),
                            "expires_in": 7200
                        }),
                    )
                }
                "/users/@me" => {
                    let call = handler_api_calls.fetch_add(1, Ordering::SeqCst) + 1;
                    let expected = if call == 1 {
                        "QQBot token-1"
                    } else {
                        "QQBot token-2"
                    };
                    assert_eq!(request.headers.get("authorization").unwrap(), expected);
                    if call == 1 {
                        TestResponse::json(401, json!({"err_code": 11243, "message": "bad token"}))
                    } else {
                        TestResponse::json(200, json!({"id": "bot"}))
                    }
                }
                path => panic!("unexpected path {path}"),
            }))
            .await;
        let client = QqClient::new(
            QqClientConfig::new("app", "secret")
                .with_base_url(&base_url)
                .with_token_url(format!("{base_url}/token")),
        );
        assert_eq!(client.bot_info().await.unwrap().id, "bot");
        assert_eq!(token_calls.load(Ordering::SeqCst), 2);
        assert_eq!(api_calls.load(Ordering::SeqCst), 2);
        server.abort();
    }

    #[tokio::test]
    async fn get_retries_rate_limit_and_api_errors_are_structured() {
        let gateway_calls = Arc::new(AtomicUsize::new(0));
        let handler_gateway_calls = gateway_calls.clone();
        let (base_url, server) =
            spawn_http_server(Arc::new(move |request| match request.path.as_str() {
                "/token" => {
                    TestResponse::json(200, json!({"access_token": "token", "expires_in": 7200}))
                }
                "/gateway" => {
                    if handler_gateway_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        TestResponse {
                            status: 429,
                            headers: vec![
                                ("Content-Type", "application/json".into()),
                                ("Retry-After", "0".into()),
                            ],
                            body: json!({"err_code": 100001, "message": "slow down"}).to_string(),
                        }
                    } else {
                        TestResponse::json(200, json!({"url": "wss://gateway"}))
                    }
                }
                "/users/@me" => TestResponse::json(
                    400,
                    json!({"err_code": 11253, "message": "forbidden", "trace_id": "trace"}),
                ),
                path => panic!("unexpected path {path}"),
            }))
            .await;
        let client = QqClient::new(
            QqClientConfig::new("app", "secret")
                .with_base_url(&base_url)
                .with_token_url(format!("{base_url}/token")),
        );
        assert_eq!(client.gateway().await.unwrap().url, "wss://gateway");
        assert_eq!(gateway_calls.load(Ordering::SeqCst), 2);
        let Error::Api(error) = client.bot_info().await.unwrap_err() else {
            panic!("API error")
        };
        assert_eq!(error.code, Some(11253));
        assert_eq!(error.message.as_deref(), Some("forbidden"));
        assert_eq!(error.trace_id.as_deref(), Some("trace"));
        assert!(!error.retryable);
        server.abort();
    }

    #[test]
    fn config_debug_redacts_secret() {
        let debug = format!("{:?}", QqClientConfig::new("app", "very-secret"));
        assert!(debug.contains("[REDACTED]"));
        assert!(!debug.contains("very-secret"));
    }

    #[test]
    fn config_allows_api_endpoints_to_be_overridden() {
        let config = QqClientConfig::new("app", "secret")
            .with_base_url("http://api.test/")
            .with_token_url("http://token.test");
        assert_eq!(config.base_url, "http://api.test");
        assert_eq!(config.token_url, "http://token.test");
    }

    #[tokio::test]
    async fn gateway_error_preserves_code_and_message_when_both_code_and_err_code_present() {
        let (base_url, server) =
            spawn_http_server(Arc::new(move |request| match request.path.as_str() {
                "/token" => {
                    TestResponse::json(200, json!({"access_token": "token", "expires_in": 7200}))
                }
                "/gateway/bot" => TestResponse::json(
                    401,
                    json!({
                        "message": "接口访问源IP不在白名单",
                        "code": 11298,
                        "err_code": 40023002,
                        "trace_id": "trace-ip"
                    }),
                ),
                path => panic!("unexpected path {path}"),
            }))
            .await;
        let client = QqClient::new(
            QqClientConfig::new("app", "secret")
                .with_base_url(&base_url)
                .with_token_url(format!("{base_url}/token")),
        );
        let Error::Api(error) = client.gateway_bot().await.unwrap_err() else {
            panic!("expected Api error");
        };
        assert_eq!(error.code, Some(40023002));
        assert_eq!(error.message.as_deref(), Some("接口访问源IP不在白名单"));
        assert_eq!(error.trace_id.as_deref(), Some("trace-ip"));
        server.abort();
    }

    #[tokio::test]
    async fn access_token_http_200_error_body_returns_structured_api_error() {
        let (base_url, server) =
            spawn_http_server(Arc::new(move |request| match request.path.as_str() {
                "/token" => {
                    TestResponse::json(200, json!({"code": 100007, "message": "appid invalid"}))
                }
                path => panic!("unexpected path {path}"),
            }))
            .await;
        let client = QqClient::new(
            QqClientConfig::new("app", "secret").with_token_url(format!("{base_url}/token")),
        );
        let Error::Api(error) = client.access_token().await.unwrap_err() else {
            panic!("expected Api error");
        };
        assert_eq!(error.code, Some(100007));
        assert_eq!(error.message.as_deref(), Some("appid invalid"));
        server.abort();
    }
}
