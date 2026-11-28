//! 绑定到当前机器人 `app_id` 的 QQ 官方用户头像读取。
//!
//! QQ 官方群聊/单聊事件仅下发 `member_openid` / `user_openid`，未提供查询用户头像的公开 OpenAPI。
//! 此处沿用社区与官方 Python SDK（botpy）兼容的头像 CDN 约定：`https://q.qlogo.cn/qqapp/{app_id}/{openid}/{size}`。
//! 注意：该地址属于兼容性约定而非正式文档化的机器人 API，若下载失败仍按错误处理。
//! <https://github.com/tencent-connect/botpy/blob/master/botpy/message.py>

use base64::{Engine as _, engine::general_purpose::STANDARD};
use nuono_app::{
    media::{UserAvatarRequest, UserAvatarResponse},
    platform::normalization::{IdentityScheme, Platform},
};
use nuono_error::{NuonoError, Result};
use reqwest::{Client, Url};
use sha2::{Digest, Sha256};
use std::time::Duration;

fn native_component(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn validated_source(request: &UserAvatarRequest, app_id: &str) -> Result<Url> {
    request.validate()?;
    let identity = &request.identity;
    let namespace = identity.namespace().map(|value| value.as_str());
    let namespace_matches = namespace.is_some_and(|namespace| {
        namespace == app_id
            || namespace
                .strip_prefix(app_id)
                .is_some_and(|tail| tail.strip_prefix("/groups/").is_some_and(native_component))
    });
    if identity.platform() != &Platform::QqOfficial
        || identity.scheme() != &IdentityScheme::OpenId
        || !native_component(app_id)
        || !native_component(identity.value().as_str())
        || !namespace_matches
    {
        return Err(NuonoError::Validation(
            "QQ 头像身份不属于当前应用或缺少原生作用域".into(),
        ));
    }
    let size = if request.size <= 100 { 100 } else { 640 };
    let default_source = format!(
        "https://q.qlogo.cn/qqapp/{app_id}/{}/{size}",
        identity.value().as_str()
    );
    let source = Url::parse(request.source_hint.as_deref().unwrap_or(&default_source))
        .map_err(|_| NuonoError::Validation("QQ 头像来源无效".into()))?;
    let prefix = format!("/qqapp/{app_id}/{}/", identity.value().as_str());
    if source.scheme() != "https"
        || source.host_str() != Some("q.qlogo.cn")
        || source.port().is_some()
        || !source.username().is_empty()
        || source.password().is_some()
        || source.query().is_some()
        || source.fragment().is_some()
        || !matches!(
            source.path().strip_prefix(&prefix),
            Some("40" | "100" | "140" | "640")
        )
    {
        return Err(NuonoError::Validation(
            "QQ 头像来源与当前应用及用户不匹配".into(),
        ));
    }
    Ok(source)
}

pub(crate) async fn read_user_avatar(
    request: &UserAvatarRequest,
    app_id: &str,
) -> Result<UserAvatarResponse> {
    let source = validated_source(request, app_id)?;
    download(source, request.max_bytes).await
}

async fn download(source: Url, limit: usize) -> Result<UserAvatarResponse> {
    // 头像下载客户端不携带 QQ API Access Token、AppSecret 或任何默认鉴权请求头。
    let http = Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| NuonoError::Platform("QQ 头像 HTTP 初始化失败".into()))?;
    let mut response = http
        .get(source)
        .send()
        .await
        .map_err(|_| NuonoError::Platform("QQ 头像下载失败".into()))?;
    if !response.status().is_success() {
        return Err(NuonoError::Platform(format!(
            "QQ 头像请求失败（HTTP {}）",
            response.status().as_u16()
        )));
    }
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        return Err(NuonoError::Platform("QQ 头像响应超出大小限制".into()));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| NuonoError::Platform("QQ 头像响应读取失败".into()))?
    {
        if chunk.len() > limit.saturating_sub(bytes.len()) {
            return Err(NuonoError::Platform("QQ 头像响应超出大小限制".into()));
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.is_empty() {
        return Err(NuonoError::Platform("QQ 头像响应为空".into()));
    }
    Ok(UserAvatarResponse::Available {
        version: Some(content_version(&bytes)),
        base64: STANDARD.encode(bytes),
    })
}

fn content_version(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut version = String::with_capacity(64);
    for byte in Sha256::digest(bytes) {
        version.push(char::from(HEX[usize::from(byte >> 4)]));
        version.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    version
}

#[cfg(test)]
#[path = "avatar_tests.rs"]
mod tests;
