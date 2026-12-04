use crate::{
    Gateway, GatewayConfig, QqActionSink, QqAdapter, QqClient, QqClientConfig,
    processor::QqEventProcessor,
};
use async_trait::async_trait;
use nuono_adapter::{
    AdapterDescriptor, AdapterHost, AdapterInstanceConfig, AdapterProvider, AdapterRequest,
    AdapterResponse, AdapterRuntime, BotIdentity, BotProfile, ConfigField, ConfigFieldOption,
    DomainEvent, DomainModelError, NuonoError, PlatformAdapter, QrLoginSession, Result,
    RuntimeActionSink, RuntimeBotRoute, RuntimeStatus, UnifiedEvent, constant_time_eq,
};
use serde_json::Value;
use std::sync::{
    Arc, RwLock,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::watch;
const API: &str = crate::client::DEFAULT_BASE_URL;
const TOKEN: &str = crate::client::DEFAULT_TOKEN_URL;
const LEGACY_API: &str = "https://api.sgroup.qq.com";
const INTENTS: i64 = (1 << 25) | (1 << 26);
pub fn nuono_create_adapter() -> Arc<dyn AdapterProvider> {
    Arc::new(Provider)
}
struct Provider;
#[async_trait]
impl AdapterProvider for Provider {
    fn qr_login_fields(&self) -> Vec<String> {
        vec!["app_id".into(), "app_secret".into()]
    }
    async fn start_qr_login(&self) -> Result<Box<dyn QrLoginSession>> {
        Ok(Box::new(crate::qr_login::Session::start().await?))
    }
    fn descriptor(&self) -> AdapterDescriptor {
        let options = |items: &[(&str, &str)]| {
            items
                .iter()
                .map(|(label, value)| ConfigFieldOption {
                    label: (*label).into(),
                    value: (*value).into(),
                })
                .collect()
        };
        let mut intents = ConfigField::number(
            "intents",
            "Intents",
            "Gateway 事件位掩码（默认订阅群聊/单聊与交互事件；若已开通群成员进退/入群申请权限，可叠加 1 << 24 = 16777216）",
            INTENTS,
        )
        .with_section("advanced");
        intents.min = Some(0);
        intents.max = Some(i64::MAX);
        AdapterDescriptor {
            id: "qq_official".into(),
            platform: "qq_official".into(),
            display_name: "QQ 官方机器人".into(),
            description: "QQ 官方机器人协议适配器，支持 WebSocket Gateway、HTTPS Webhook 与扫码绑定"
                .into(),
            supports_multiple_instances: true,
            fields: vec![
                ConfigField::select(
                    "connection_mode",
                    "接入方式",
                    "",
                    "websocket",
                    options(&[
                        ("WebSocket Gateway", "websocket"),
                        ("HTTPS Webhook", "webhook"),
                    ]),
                )
                .required(),
                ConfigField::select(
                    "environment",
                    "运行环境",
                    "旧版 QQ 官方机器人使用生产环境需在 QQ 开放平台配置 IP 白名单；新创建的机器人通常无需配置",
                    "production",
                    options(&[("生产环境", "production"), ("沙箱环境", "sandbox")]),
                )
                .required(),
                ConfigField::text("app_id", "AppID", "", "").required(),
                ConfigField::password("app_secret", "AppSecret", "编辑时留空保持原值").required(),
                ConfigField::text("api_base_url", "API Base URL", "", API)
                    .required()
                    .with_section("advanced"),
                ConfigField::text("token_url", "Token URL", "", TOKEN)
                    .required()
                    .with_section("advanced"),
                intents,
            ],
            secret_fields: vec!["app_secret".into()],
        }
    }
    fn validate_config(&self, config: &Value) -> Result<()> {
        for key in ["api_base_url", "token_url"] {
            let url = reqwest::Url::parse(config[key].as_str().unwrap_or_default())
                .map_err(|_| NuonoError::Validation(format!("{key} 地址无效")))?;
            if !matches!(url.scheme(), "http" | "https")
                || url.host_str().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
            {
                return Err(NuonoError::Validation(format!(
                    "{key} 必须是无登录信息的 HTTP(S) 地址"
                )));
            }
        }
        crate::Intents::from_config(config["intents"].as_i64().unwrap_or(INTENTS))
            .map_err(|_| NuonoError::Validation("QQ Intents 配置无效".into()))?;
        Ok(())
    }
    fn exclusive_key(&self, config: &Value) -> Option<String> {
        config["app_id"].as_str().map(str::to_owned)
    }
    fn callback_path(&self, id: &str, config: &Value) -> Option<String> {
        (config["connection_mode"] == "webhook")
            .then(|| format!("/webhook/qq/{}", urlencoding::encode(id)))
    }
    fn normalize(
        &self,
        bot: &BotIdentity,
        event: &UnifiedEvent,
        received: chrono::DateTime<chrono::Utc>,
    ) -> std::result::Result<DomainEvent, DomainModelError> {
        crate::normalization::normalize_event(bot, event, received)
    }
    async fn create(
        &self,
        config: AdapterInstanceConfig,
        host: Arc<dyn AdapterHost>,
    ) -> Result<Arc<dyn AdapterRuntime>> {
        self.validate_config(&config.config)?;
        let app = config.required("app_id")?;
        let secret = config.required("app_secret")?;
        let api = config.required("api_base_url")?;
        let api = if config.config["environment"] == "sandbox" && matches!(api, API | LEGACY_API) {
            "https://sandbox.api.sgroup.qq.com"
        } else {
            api
        };
        let token = config.required("token_url")?;
        let adapter = Arc::new(
            QqAdapter::new(app, secret)
                .with_endpoints(api, token)
                .with_self_id(
                    app.parse()
                        .unwrap_or_else(|_| QqAdapter::stable_id("qq-bot", app)),
                ),
        );
        let client = QqClient::new(
            QqClientConfig::new(app, secret)
                .with_base_url(api)
                .with_token_url(token),
        );
        let online = Arc::new(AtomicBool::new(false));
        let profile = Arc::new(RwLock::new(BotProfile::default()));
        let sink: Arc<dyn RuntimeActionSink> = Arc::new(
            QqActionSink::new(client.clone(), app.into(), online.clone())
                .with_images(host.images()),
        );
        let route = RuntimeBotRoute::new("qq_official", &config.id, app);
        let processor = Arc::new(QqEventProcessor::new(
            adapter.clone(),
            host.clone(),
            sink.clone(),
            route.clone(),
            profile.clone(),
        ));
        Ok(Arc::new(Runtime {
            adapter,
            client,
            host,
            sink,
            route,
            processor,
            online,
            profile,
            app_id: app.into(),
            app_secret: secret.into(),
            webhook: config.config["connection_mode"] == "webhook",
            intents: config.config["intents"].as_i64().unwrap_or(INTENTS),
            last_event: RwLock::new(None),
        }))
    }
}
struct Runtime {
    adapter: Arc<QqAdapter>,
    client: QqClient,
    host: Arc<dyn AdapterHost>,
    sink: Arc<dyn RuntimeActionSink>,
    route: RuntimeBotRoute,
    processor: Arc<QqEventProcessor>,
    online: Arc<AtomicBool>,
    profile: Arc<RwLock<BotProfile>>,
    app_id: String,
    app_secret: String,
    webhook: bool,
    intents: i64,
    last_event: RwLock<Option<String>>,
}

// 无论是正常停止还是 `run` Future 被外部直接取消丢弃，都在 Drop 时统一终止通过客户端克隆发起的所有在途媒体上传。
struct MediaUploadGuard(QqClient);
impl Drop for MediaUploadGuard {
    fn drop(&mut self) {
        self.0.cancel_media_uploads();
    }
}
#[async_trait]
impl AdapterRuntime for Runtime {
    fn platform(&self) -> Arc<dyn PlatformAdapter> {
        self.adapter.clone()
    }
    fn status(&self) -> RuntimeStatus {
        RuntimeStatus {
            connected: self.online.load(Ordering::Acquire),
            last_event_at: self
                .last_event
                .read()
                .expect("last_event lock poisoned")
                .clone(),
            last_error: None,
        }
    }
    fn profile(&self) -> BotProfile {
        self.profile
            .read()
            .expect("bot profile lock poisoned")
            .clone()
    }
    async fn run(&self, mut stop: watch::Receiver<bool>) -> Result<()> {
        let _uploads = MediaUploadGuard(self.client.clone());
        if *stop.borrow() {
            return Ok(());
        }
        let _lease = self
            .host
            .register_route(self.route.clone(), self.sink.clone())?;
        // 启动后异步拉取一次机器人官方昵称与头像（WebSocket 与 Webhook 通用），失败静默降级不阻塞运行。
        let profile_client = self.client.clone();
        let profile_store = self.profile.clone();
        let profile_app_id = self.app_id.clone();
        let profile_task = tokio::spawn(async move {
            match tokio::time::timeout(std::time::Duration::from_secs(5), profile_client.bot_info())
                .await
            {
                Ok(Ok(info)) => {
                    let name = info
                        .username
                        .map(|value| value.trim().to_owned())
                        .filter(|value| !value.is_empty());
                    let avatar = crate::qr_login::normalize_avatar_url(info.avatar);
                    tracing::info!(
                        app_id = %profile_app_id,
                        has_name = name.is_some(),
                        has_avatar = avatar.is_some(),
                        "已拉取 QQ 官方机器人资料"
                    );
                    if let Ok(mut guard) = profile_store.write() {
                        if name.is_some() {
                            guard.name = name;
                        }
                        if avatar.is_some() {
                            guard.avatar_url = avatar;
                        }
                    }
                }
                Ok(Err(error)) => {
                    tracing::warn!(app_id = %profile_app_id, %error, "拉取 QQ 官方机器人资料失败");
                }
                Err(_) => {
                    tracing::warn!(app_id = %profile_app_id, "拉取 QQ 官方机器人资料超时");
                }
            }
        });
        struct AbortOnDrop(tokio::task::JoinHandle<()>);
        impl Drop for AbortOnDrop {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let _profile_guard = AbortOnDrop(profile_task);
        if self.webhook {
            self.online.store(true, Ordering::Release);
            while !*stop.borrow_and_update() && stop.changed().await.is_ok() {}
        } else {
            let info = tokio::select! {
                biased;
                _ = stop.changed() => return Ok(()),
                result = self.client.gateway_bot() => result.map_err(|error| {
                    tracing::warn!(app_id = %self.app_id, %error, "QQ Gateway 查询失败");
                    format_gateway_error("QQ Gateway 查询失败", &error)
                })?,
            };
            let shards = info.shards.unwrap_or(1).max(1);
            if info
                .session_start_limit
                .as_ref()
                .and_then(|l| l.remaining)
                .is_some_and(|n| n < shards)
            {
                return Err(NuonoError::Platform("QQ Gateway 可用会话数不足".into()));
            }
            let concurrency = info
                .session_start_limit
                .as_ref()
                .and_then(|l| l.max_concurrency)
                .unwrap_or(1)
                .max(1);
            let mut gateways: Vec<Arc<Gateway>> = vec![];
            let mut consumers = tokio::task::JoinSet::new();
            let result: Result<()> = tokio::select! {
                biased;
                _=stop.wait_for(|stop|*stop)=>Ok(()),
                result=async {
                for shard in 0..shards {
                    if shard>0 && shard%concurrency==0 { tokio::time::sleep(std::time::Duration::from_secs(5)).await; }
                    let gateway=Arc::new(Gateway::new(self.client.clone(),GatewayConfig { gateway_url:Some(info.url.clone()),intents:self.intents,shard:[shard,shards],..Default::default() }));
                    let mut events=gateway.start().await.map_err(|error| {
                        tracing::warn!(app_id = %self.app_id, shard, %error, "QQ Gateway 启动失败");
                        format_gateway_error("QQ Gateway 启动失败", &error)
                    })?;
                    let consumer_gateway=gateway.clone(); let processor=self.processor.clone();
                    consumers.spawn(async move {
                        while let Some(event)=events.recv().await {
                            if let Err(error)=processor.process(event.payload.clone()).await { tracing::warn!(kind=error.kind(),"QQ 入站事件未接纳"); }
                            if let Some(seq)=event.payload.s { consumer_gateway.commit(event.generation,seq).await; }
                        }
                    });
                    gateways.push(gateway);
                }
                loop {
                    self.online.store(gateways.iter().any(|g|g.connection_state().connected),Ordering::Release);
                    if consumers.is_empty() {
                        if let Some((code, reason)) = gateways.iter().find_map(|g| g.fatal_close()) {
                            return Err(format_fatal_close_error(code, &reason));
                        }
                        return Err(NuonoError::Platform("QQ Gateway 事件流已结束".into()));
                    }
                    tokio::select! { _=tokio::time::sleep(std::time::Duration::from_millis(250))=>{}, _=consumers.join_next()=>{} }
                }
                } => {
                    // Gateway 工作循环只会以错误结束；正常停止由上面的分支处理。
                    let Err(error): Result<!> = result;
                    Err(error)
                },
            };
            // 收到停止信号或任意分片异常退出后，统一关闭所有 Gateway 分片并中止消费任务。
            self.online.store(false, Ordering::Release);
            for gateway in gateways {
                gateway.shutdown().await;
            }
            consumers.abort_all();
            while consumers.join_next().await.is_some() {}
            result?;
        }
        self.online.store(false, Ordering::Release);
        self.host.shutdown_ingress().await;
        Ok(())
    }
    async fn handle_request(&self, request: AdapterRequest) -> Result<AdapterResponse> {
        use crate::{
            callback::{
                CallbackValidationData, callback_ack, callback_validation_response,
                verify_callback_signature,
            },
            types::{GatewayPayload, OP_CALLBACK_VALIDATION, OP_DISPATCH},
        };
        if !self.webhook || !self.online.load(Ordering::Acquire) {
            return Err(NuonoError::NotFound("QQ 回调实例未运行".into()));
        }
        if request.method != "POST" {
            return Ok(AdapterResponse::empty(405));
        }
        if !constant_time_eq(
            request.header("x-bot-appid").unwrap_or_default().as_bytes(),
            self.app_id.as_bytes(),
        ) || !verify_callback_signature(
            &self.app_secret,
            request.header("x-signature-timestamp").unwrap_or_default(),
            &request.body,
            request.header("x-signature-ed25519").unwrap_or_default(),
        ) {
            return Err(NuonoError::Unauthorized("QQ 回调签名无效".into()));
        }
        let payload: GatewayPayload = serde_json::from_slice(&request.body)?;
        if payload.op == OP_CALLBACK_VALIDATION {
            let data: CallbackValidationData = serde_json::from_value(
                payload
                    .d
                    .ok_or_else(|| NuonoError::Validation("验证请求缺少 d".into()))?,
            )?;
            return AdapterResponse::json(
                200,
                &serde_json::to_value(callback_validation_response(&self.app_secret, &data))?,
            );
        }
        if payload.op != OP_DISPATCH {
            return Err(NuonoError::Validation("不支持的 QQ 回调 opcode".into()));
        }
        let accepted = self.processor.process(payload).await.is_ok();
        if accepted {
            *self.last_event.write().expect("last_event lock poisoned") =
                Some(chrono::Utc::now().to_rfc3339());
        }
        AdapterResponse::json(200, &serde_json::to_value(callback_ack(accepted))?)
    }
}

const MAX_ERROR_DETAIL_CHARS: usize = 160;

fn sanitize_error_text(text: &str) -> String {
    let cleaned: String = text
        .chars()
        .filter(|&ch| ch != '\0')
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect();
    let trimmed = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut chars = trimmed.chars();
    let truncated: String = chars.by_ref().take(MAX_ERROR_DETAIL_CHARS).collect();
    if chars.next().is_some() {
        format!("{truncated}…")
    } else {
        truncated
    }
}

fn format_gateway_error(stage: &str, error: &crate::Error) -> NuonoError {
    let message = match error {
        crate::Error::Api(api) => match api.code {
            Some(code @ (11298 | 40023002)) => format!(
                "{stage}：当前出口 IP 不在白名单（错误码 {code}）。旧版 QQ 官方机器人需在 QQ 开放平台「开发设置 -> IP 白名单」添加出口公网 IP（新创建的机器人通常无需配置）"
            ),
            Some(code @ (100007 | 100016)) => {
                format!("{stage}：AppID 或 AppSecret 无效（错误码 {code}）")
            }
            Some(code) => match api
                .message
                .as_deref()
                .map(sanitize_error_text)
                .filter(|m| !m.is_empty())
            {
                Some(detail) => format!(
                    "{stage}：HTTP {}（错误码 {code}）：{detail}",
                    api.status.as_u16()
                ),
                None => format!("{stage}：HTTP {}（错误码 {code}）", api.status.as_u16()),
            },
            None => match api
                .message
                .as_deref()
                .map(sanitize_error_text)
                .filter(|m| !m.is_empty())
            {
                Some(detail) => format!("{stage}：HTTP {}：{detail}", api.status.as_u16()),
                None => format!("{stage}：HTTP {}", api.status.as_u16()),
            },
        },
        crate::Error::Transport { .. } => {
            format!("{stage}：无法连接 QQ 开放平台接口，请检查网络或代理设置")
        }
        crate::Error::Protocol { .. } => format!("{stage}：QQ 接口响应格式异常"),
        crate::Error::Validation(detail) | crate::Error::Gateway(detail) => {
            let detail = sanitize_error_text(detail);
            if detail.is_empty() {
                stage.to_owned()
            } else {
                format!("{stage}：{detail}")
            }
        }
        _ => stage.to_owned(),
    };
    NuonoError::Platform(message)
}

fn format_fatal_close_error(code: u16, reason: &str) -> NuonoError {
    let message = match code {
        4014 => "QQ Gateway 拒绝连接（4014）：订阅的 Intents 无权限，请检查机器人权限或在高级设置中调整 Intents".to_owned(),
        4914 | 4915 => format!("QQ Gateway 拒绝连接（{code}）：机器人已下架或被封禁"),
        _ => {
            let detail = sanitize_error_text(reason);
            if detail.is_empty() {
                format!("QQ Gateway 永久断开（{code}）")
            } else {
                format!("QQ Gateway 永久断开（{code}）：{detail}")
            }
        }
    };
    NuonoError::Platform(message)
}

#[cfg(test)]
mod tests {
    use super::{format_fatal_close_error, format_gateway_error};
    use crate::ApiError;
    use nuono_adapter::NuonoError;
    use reqwest::StatusCode;

    #[test]
    fn provider_descriptor_validates_and_registers_cleanly() {
        let provider = super::nuono_create_adapter();
        let descriptor = provider.descriptor();
        descriptor.validate().expect("descriptor should be valid");
        assert_eq!(descriptor.id, "qq_official");
        assert_eq!(descriptor.platform, "qq_official");
        assert_eq!(provider.qr_login_fields(), vec!["app_id", "app_secret"]);

        let registry = nuono_adapter::AdapterRegistry::new([
            super::nuono_create_adapter as nuono_adapter::AdapterFactory
        ])
        .expect("provider should register cleanly");
        assert!(registry.get("qq_official").is_some());
        assert!(registry.for_platform("qq_official").is_some());
    }

    #[test]
    fn formats_ip_whitelist_error_with_actionable_guidance() {
        let error = crate::Error::from(ApiError {
            operation: "/gateway/bot".into(),
            status: StatusCode::UNAUTHORIZED,
            code: Some(40023002),
            message: Some("接口访问源IP不在白名单".into()),
            trace_id: Some("trace-1".into()),
            retry_after: None,
            retryable: false,
            body: String::new(),
        });
        let NuonoError::Platform(message) = format_gateway_error("QQ Gateway 查询失败", &error)
        else {
            panic!("expected Platform error");
        };
        assert!(message.contains("白名单"));
        assert!(message.contains("40023002"));
    }

    #[test]
    fn formats_invalid_credentials_and_generic_api_errors() {
        let invalid = crate::Error::from(ApiError {
            operation: "get access token".into(),
            status: StatusCode::OK,
            code: Some(100016),
            message: Some("invalid appid or secret".into()),
            trace_id: None,
            retry_after: None,
            retryable: false,
            body: String::new(),
        });
        let NuonoError::Platform(message) = format_gateway_error("QQ Gateway 查询失败", &invalid)
        else {
            panic!("expected Platform error");
        };
        assert!(message.contains("AppID 或 AppSecret 无效"));
        assert!(message.contains("100016"));

        let generic = crate::Error::from(ApiError {
            operation: "/gateway/bot".into(),
            status: StatusCode::FORBIDDEN,
            code: Some(11253),
            message: Some("forbidden\nline2".into()),
            trace_id: None,
            retry_after: None,
            retryable: false,
            body: "raw-secret-must-not-appear".into(),
        });
        let NuonoError::Platform(message) = format_gateway_error("QQ Gateway 查询失败", &generic)
        else {
            panic!("expected Platform error");
        };
        assert_eq!(
            message,
            "QQ Gateway 查询失败：HTTP 403（错误码 11253）：forbidden line2"
        );
        assert!(!message.contains("raw-secret-must-not-appear"));
    }

    #[test]
    fn formats_fatal_close_codes() {
        let NuonoError::Platform(intents) = format_fatal_close_error(4014, "disallowed intents")
        else {
            panic!("expected Platform error");
        };
        assert!(intents.contains("4014"));
        assert!(intents.contains("Intents"));

        let NuonoError::Platform(banned) = format_fatal_close_error(4914, "offline") else {
            panic!("expected Platform error");
        };
        assert!(banned.contains("4914"));

        let NuonoError::Platform(other) = format_fatal_close_error(4001, "unknown op") else {
            panic!("expected Platform error");
        };
        assert_eq!(other, "QQ Gateway 永久断开（4001）：unknown op");
    }
}
