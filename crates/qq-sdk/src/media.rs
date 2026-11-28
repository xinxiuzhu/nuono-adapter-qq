use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::Path;
use tokio::io::AsyncReadExt;

/// 本地媒体单文件大小上限（20 MiB）；启用分片上传也不会放宽该上限。
pub const MAX_MEDIA_BYTES: usize = 20 * 1024 * 1024;
/// 触发分片上传的阈值（5 MiB）：QQ 官方建议超过 5 MiB 的二进制媒体改走分片上传。
pub const CHUNKED_UPLOAD_THRESHOLD: usize = 5 * 1024 * 1024;

/// QQ 官方群/C2C媒体类型。普通文件 `4` 是否开放由机器人权限决定。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum MediaType {
    #[serde(rename = "1")]
    Image = 1,
    #[serde(rename = "2")]
    Video = 2,
    #[serde(rename = "3")]
    Voice = 3,
    #[serde(rename = "4")]
    File = 4,
}

impl MediaType {
    pub fn as_number(self) -> u8 {
        self as u8
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaUpload {
    pub file_type: MediaType,
    /// 与 `file_data` 二选一；QQ 服务端接受公开 URL 或 base64 数据。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_data: Option<String>,
    /// 二进制直传与分片上传完成时提交的文件名（不含目录路径）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_name: Option<String>,
    #[serde(default)]
    pub srv_send_msg: bool,
}

impl MediaUpload {
    pub fn from_url(file_type: MediaType, url: impl Into<String>) -> Self {
        Self {
            file_type,
            url: Some(url.into()),
            file_data: None,
            file_name: None,
            srv_send_msg: false,
        }
    }

    pub fn from_base64(file_type: MediaType, file_data: impl Into<String>) -> Self {
        Self {
            file_type,
            url: None,
            file_data: Some(file_data.into()),
            file_name: None,
            srv_send_msg: false,
        }
    }

    /// 设置调用方指定的不含目录路径的文件名，并在发起 API 请求前校验合法性。
    pub fn with_file_name(mut self, name: impl Into<String>) -> Self {
        self.file_name = Some(name.into());
        self
    }

    /// 从本地文件/`base64://` 读取媒体内容（限制 20 MiB 以内），或保留 `http(s)://` 公网 URL 交由平台拉取。
    ///
    /// # Errors
    /// 当本地媒体为空、格式非法、超过 20 MiB 或读取失败时返回错误。
    pub async fn from_source(file_type: MediaType, source: &str) -> crate::Result<Self> {
        if source.starts_with("http://") || source.starts_with("https://") {
            return Ok(Self::from_url(file_type, source));
        }
        if let Some(data) = source.strip_prefix("base64://") {
            let decoded = decode_media(data)?;
            return Ok(Self::from_base64(file_type, data)
                .with_file_name(default_file_name(file_type, &decoded)));
        }

        let path = source.strip_prefix("file://").unwrap_or(source);
        let file = tokio::fs::File::open(Path::new(path))
            .await
            .map_err(|error| crate::Error::io("open media", error))?;
        let metadata = file
            .metadata()
            .await
            .map_err(|error| crate::Error::io("read media metadata", error))?;
        if !metadata.is_file() || metadata.len() > MAX_MEDIA_BYTES as u64 {
            return Err(crate::Error::Validation(
                "media must be a regular file within the 20 MiB limit".into(),
            ));
        }
        // 限制最多读取 `MAX_MEDIA_BYTES + 1` 字节，防止读取完 metadata 后文件继续变大导致内存暴涨。
        let mut data = Vec::new();
        file.take(MAX_MEDIA_BYTES as u64 + 1)
            .read_to_end(&mut data)
            .await
            .map_err(|error| crate::Error::io("read media", error))?;
        validate_bytes(&data)?;
        let name = Path::new(path)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_else(|| default_file_name(file_type, &data))
            .to_owned();
        Ok(Self::from_base64(file_type, STANDARD.encode(data)).with_file_name(name))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaUploadResult {
    pub file_info: String,
    #[serde(flatten)]
    pub extra: std::collections::HashMap<String, Value>,
}

pub fn group_media_upload_path(group_openid: &str) -> String {
    format!("/v2/groups/{}/files", urlencoding::encode(group_openid))
}

pub fn c2c_media_upload_path(openid: &str) -> String {
    format!("/v2/users/{}/files", urlencoding::encode(openid))
}

pub fn media_upload_body(media: &MediaUpload) -> Value {
    let mut body = serde_json::Map::new();
    body.insert(
        "file_type".into(),
        Value::Number(media.file_type.as_number().into()),
    );
    body.insert("srv_send_msg".into(), Value::Bool(media.srv_send_msg));
    if let Some(url) = &media.url {
        body.insert("url".into(), Value::String(url.clone()));
    }
    if let Some(file_data) = &media.file_data {
        body.insert("file_data".into(), Value::String(file_data.clone()));
    }
    if let Some(name) = &media.file_name {
        body.insert("file_name".into(), Value::String(name.clone()));
    }
    Value::Object(body)
}

pub fn validate_media(media: &MediaUpload) -> crate::Result<()> {
    if media.url.is_some() == media.file_data.is_some() {
        return Err(crate::Error::Validation(
            "media requires exactly one of url or file_data".into(),
        ));
    }
    if let Some(name) = &media.file_name {
        validate_file_name(name)?;
    }
    if let Some(url) = &media.url {
        validate_upload_url(url)?;
    }
    Ok(())
}

pub(crate) fn decode_media(data: &str) -> crate::Result<Vec<u8>> {
    if data.len() > MAX_MEDIA_BYTES.div_ceil(3) * 4 {
        return Err(crate::Error::Validation(
            "media exceeds 20 MiB limit".into(),
        ));
    }
    let decoded = STANDARD
        .decode(data)
        .map_err(|_| crate::Error::Validation("invalid base64 media".into()))?;
    validate_bytes(&decoded)?;
    Ok(decoded)
}

fn validate_bytes(bytes: &[u8]) -> crate::Result<()> {
    if bytes.is_empty() || bytes.len() > MAX_MEDIA_BYTES {
        return Err(crate::Error::Validation(
            "media must contain 1 byte to 20 MiB".into(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_file_name(name: &str) -> crate::Result<()> {
    if name.trim().is_empty()
        || name.len() > 255
        || matches!(name, "." | "..")
        || name
            .chars()
            .any(|c| c.is_control() || matches!(c, '/' | '\\'))
    {
        return Err(crate::Error::Validation(
            "media file_name must be a nonempty basename within 255 bytes".into(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_upload_url(value: &str) -> crate::Result<()> {
    let url = reqwest::Url::parse(value)
        .map_err(|_| crate::Error::Validation("invalid media upload URL".into()))?;
    if !matches!(url.scheme(), "https" | "http")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(crate::Error::Validation(
            "media upload URL requires HTTP(S) without credentials or fragments".into(),
        ));
    }
    Ok(())
}

pub(crate) fn default_file_name(kind: MediaType, bytes: &[u8]) -> &'static str {
    match kind {
        MediaType::Image if bytes.starts_with(&[0xff, 0xd8, 0xff]) => "image.jpg",
        MediaType::Image if bytes.starts_with(b"GIF8") => "image.gif",
        MediaType::Image if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") => {
            "image.webp"
        }
        MediaType::Image if bytes.starts_with(b"BM") => "image.bmp",
        MediaType::Image => "image.png",
        MediaType::Video => "video.mp4",
        MediaType::Voice => "voice.silk",
        MediaType::File => "file.bin",
    }
}
