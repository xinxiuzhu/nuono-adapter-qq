//! 腾讯官方机器人扫码绑定，凭据交换始终在后端完成。
use crate::{QqClient, QqClientConfig};
use aes_gcm::{Aes256Gcm, KeyInit, Nonce, aead::Aead};
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use nuono_adapter::{BotProfile, NuonoError, QrLoginSession, QrLoginStatus, Result};
use rand::TryRng;
use serde_json::{Value, json};
use std::time::Duration;

const BIND_ORIGIN: &str = "https://q.qq.com";
const MAX_RESPONSE_BYTES: usize = 64 * 1024;
/// 扫码完成后顺带拉取机器人昵称和头像的超时上限，失败时静默降级不阻塞绑定流程。
const PROFILE_FETCH_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct Session {
    client: reqwest::Client,
    task_id: String,
    key: [u8; 32],
    qr_url: String,
    profile: BotProfile,
}

impl Session {
    pub(super) async fn start() -> Result<Self> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| NuonoError::Internal("无法创建 QQ 绑定客户端".into()))?;
        let mut key = [0; 32];
        rand::rngs::SysRng
            .try_fill_bytes(&mut key)
            .map_err(|_| NuonoError::Internal("无法生成扫码绑定密钥".into()))?;
        let data = post(
            &client,
            "create_bind_task",
            json!({"key": STANDARD.encode(key)}),
        )
        .await?;
        let task_id = data["task_id"]
            .as_str()
            .filter(|value| !value.is_empty() && value.len() <= 512)
            .ok_or_else(|| NuonoError::Validation("QQ 绑定响应缺少任务编号".into()))?
            .to_owned();
        let qr_url = format!(
            "{BIND_ORIGIN}/qqbot/openclaw/connect.html?task_id={}&_wv=2",
            urlencoding::encode(&task_id)
        );
        Ok(Self {
            client,
            task_id,
            key,
            qr_url,
            profile: BotProfile::default(),
        })
    }
}

async fn post(client: &reqwest::Client, action: &str, payload: Value) -> Result<Value> {
    let mut response = client
        .post(format!("{BIND_ORIGIN}/lite/{action}"))
        .json(&payload)
        .send()
        .await
        .map_err(|_| NuonoError::Validation("QQ 绑定服务暂时不可用，请重试".into()))?;
    if !response.status().is_success() {
        return Err(NuonoError::Validation("QQ 绑定服务返回失败，请重试".into()));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| NuonoError::Validation("读取 QQ 绑定结果失败".into()))?
    {
        if bytes.len() + chunk.len() > MAX_RESPONSE_BYTES {
            return Err(NuonoError::Validation("QQ 绑定响应过大".into()));
        }
        bytes.extend_from_slice(&chunk);
    }
    let value: Value = serde_json::from_slice(&bytes)
        .map_err(|_| NuonoError::Validation("QQ 绑定响应格式无效".into()))?;
    if value
        .get("retcode")
        .is_some_and(|code| code.as_i64() != Some(0) && code.as_str() != Some("0"))
    {
        return Err(NuonoError::Validation(
            "QQ 绑定服务拒绝了请求，请重新扫码".into(),
        ));
    }
    value
        .get("data")
        .filter(|data| data.is_object())
        .cloned()
        .ok_or_else(|| NuonoError::Validation("QQ 绑定响应缺少结果".into()))
}

fn login_result(data: &Value, key: &[u8; 32]) -> Result<QrLoginStatus> {
    let status = data["status"]
        .as_i64()
        .or_else(|| data["status"].as_str()?.parse().ok());
    match status {
        Some(0 | 1) => Ok(QrLoginStatus::Pending),
        Some(3) => Ok(QrLoginStatus::Expired),
        Some(2) => {
            let app_id = match &data["bot_appid"] {
                Value::String(value) => value.clone(),
                Value::Number(value) => value.to_string(),
                _ => String::new(),
            };
            if app_id.is_empty()
                || app_id.len() > 128
                || !app_id.bytes().all(|b| b.is_ascii_digit())
            {
                return Err(NuonoError::Validation(
                    "扫码成功但 QQ 未返回有效 AppID".into(),
                ));
            }
            let encrypted = data["bot_encrypt_secret"].as_str().unwrap_or_default();
            let raw = STANDARD
                .decode(encrypted)
                .map_err(|_| NuonoError::Validation("QQ 绑定凭据格式无效".into()))?;
            if raw.len() <= 28 || raw.len() > 8192 {
                return Err(NuonoError::Validation("QQ 绑定凭据格式无效".into()));
            }
            let cipher = Aes256Gcm::new(key.into());
            let mut nonce = [0; 12];
            nonce.copy_from_slice(&raw[..12]);
            let secret = cipher
                .decrypt(&Nonce::from(nonce), &raw[12..])
                .map_err(|_| NuonoError::Validation("QQ 绑定凭据校验失败，请重新扫码".into()))?;
            let secret = String::from_utf8(secret)
                .ok()
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| NuonoError::Validation("QQ 未返回有效 AppSecret".into()))?;
            Ok(QrLoginStatus::Complete(
                json!({"app_id": app_id, "app_secret": secret}),
            ))
        }
        _ => Err(NuonoError::Validation("QQ 返回了未知的绑定状态".into())),
    }
}

pub(super) fn normalize_avatar_url(raw: Option<String>) -> Option<String> {
    let trimmed = raw?.trim().to_owned();
    if trimmed.is_empty() {
        return None;
    }
    let Ok(mut url) = reqwest::Url::parse(&trimmed) else {
        return None;
    };
    // 腾讯部分接口会返回 http:// 的 qlogo.cn 头像直链，统一升级为 https:// 以便浏览器安全加载。
    if url.scheme() == "http"
        && url
            .host_str()
            .is_some_and(|host| host == "qlogo.cn" || host.ends_with(".qlogo.cn"))
        && url.set_scheme("https").is_ok()
    {
        return Some(url.into());
    }
    Some(trimmed)
}

pub(super) async fn fetch_bot_profile(config: QqClientConfig) -> BotProfile {
    let client = QqClient::new(config);
    match tokio::time::timeout(PROFILE_FETCH_TIMEOUT, client.bot_info()).await {
        Ok(Ok(info)) => BotProfile {
            name: info
                .username
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty()),
            avatar_url: normalize_avatar_url(info.avatar),
        },
        Ok(Err(error)) => {
            tracing::debug!(%error, "扫码后拉取 QQ 官方机器人资料失败，将跳过自动预填");
            BotProfile::default()
        }
        Err(_) => {
            tracing::debug!("扫码后拉取 QQ 官方机器人资料超时，将跳过自动预填");
            BotProfile::default()
        }
    }
}

#[async_trait]
impl QrLoginSession for Session {
    fn qr_url(&self) -> &str {
        &self.qr_url
    }

    async fn poll(&mut self) -> Result<QrLoginStatus> {
        let data = post(
            &self.client,
            "poll_bind_result",
            json!({"task_id": self.task_id}),
        )
        .await?;
        let status = login_result(&data, &self.key)?;
        if let QrLoginStatus::Complete(config) = &status
            && let (Some(app_id), Some(app_secret)) =
                (config["app_id"].as_str(), config["app_secret"].as_str())
        {
            self.profile = fetch_bot_profile(QqClientConfig::new(app_id, app_secret)).await;
        }
        Ok(status)
    }

    fn profile(&self) -> BotProfile {
        self.profile.clone()
    }
}

#[cfg(test)]
#[path = "qr_login_tests.rs"]
mod tests;
