//! 带并发与超时控制、支持主动取消的 QQ 富媒体上传及按接收方维度的缓存复用。

use crate::{
    Error, QqClient, Result,
    media::{
        CHUNKED_UPLOAD_THRESHOLD, MAX_MEDIA_BYTES, MediaUpload, decode_media, default_file_name,
        media_upload_body, validate_media, validate_upload_url,
    },
    types::MediaUploadResponse,
};
use md5::{Digest, Md5};
use reqwest::Method;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha1::Sha1;
use std::{collections::HashMap, sync::Mutex, time::Duration};
use tokio::{
    sync::{Semaphore, watch},
    time::Instant,
};

// QQ 协议规定的 `md5_10m` 采样长度为固定 10,002,432 字节，而非 10 MB 或 10 MiB。
const MD5_HEAD_BYTES: usize = 10_002_432;
const UPLOAD_DEADLINE: Duration = Duration::from_secs(300);
const MAX_PARTS: usize = 1024;
const MAX_CACHE_ENTRIES: usize = 128;
const UPLOAD_ATTEMPTS: usize = 3;
const RETRY_DELAY: Duration = Duration::from_millis(250);

#[derive(Clone, Hash, PartialEq, Eq)]
struct CacheKey {
    path: String,
    digest: String,
    kind: u8,
    name: String,
}

struct CachedUpload {
    response: MediaUploadResponse,
    expires: Instant,
}

pub(crate) struct MediaUploads {
    cache: Mutex<HashMap<CacheKey, CachedUpload>>,
    stopped: watch::Sender<bool>,
    slots: Semaphore,
}

impl MediaUploads {
    pub(crate) fn new() -> Self {
        Self {
            cache: Mutex::new(HashMap::new()),
            stopped: watch::channel(false).0,
            // 单个客户端最多同时解码并上传 4 个媒体文件，限制内存峰值。
            slots: Semaphore::new(4),
        }
    }

    fn cached(&self, key: &CacheKey) -> Option<MediaUploadResponse> {
        let now = Instant::now();
        let mut cache = self.cache.lock().expect("media cache lock poisoned");
        cache.retain(|_, entry| entry.expires > now);
        let entry = cache.get(key)?;
        let mut response = entry.response.clone();
        let remaining = entry.expires.duration_since(now).as_secs();
        if remaining == 0 {
            return None;
        }
        response.ttl = Some(remaining);
        Some(response)
    }

    fn remember(&self, key: CacheKey, response: &MediaUploadResponse) {
        // 若服务端未返回有效正数 TTL，则不缓存该结果，避免将未知有效期误当作永久有效。
        let Some(ttl) = response.ttl.filter(|ttl| *ttl > 0) else {
            return;
        };
        let now = Instant::now();
        let lifetime = Duration::from_secs(ttl.saturating_sub((ttl / 10).min(60)));
        let Some(expires) = now.checked_add(lifetime) else {
            return;
        };
        let mut cache = self.cache.lock().expect("media cache lock poisoned");
        cache.retain(|_, entry| entry.expires > now);
        if cache.len() >= MAX_CACHE_ENTRIES
            && let Some(oldest) = cache
                .iter()
                .min_by_key(|(_, entry)| entry.expires)
                .map(|(key, _)| key.clone())
        {
            cache.remove(&oldest);
        }
        cache.insert(
            key,
            CachedUpload {
                response: response.clone(),
                expires,
            },
        );
    }
}

pub(crate) struct Hashes {
    pub(crate) md5: String,
    pub(crate) sha1: String,
    head: String,
}

impl Hashes {
    pub(crate) async fn calculate(bytes: &[u8]) -> Self {
        let mut md5 = Md5::new();
        let mut sha1 = Sha1::new();
        let mut head = Md5::new();
        let mut remaining = MD5_HEAD_BYTES;
        for block in bytes.chunks(64 * 1024) {
            md5.update(block);
            sha1.update(block);
            let count = block.len().min(remaining);
            head.update(&block[..count]);
            remaining -= count;
            tokio::task::yield_now().await;
        }
        Self {
            md5: hex::encode(md5.finalize()),
            sha1: hex::encode(sha1.finalize()),
            head: hex::encode(head.finalize()),
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum WireSize {
    Number(usize),
    Text(String),
}

impl WireSize {
    fn value(self) -> Result<usize> {
        match self {
            Self::Number(value) => Ok(value),
            Self::Text(text) => text
                .parse()
                .map_err(|_| Error::Validation("invalid upload block_size".into())),
        }
    }
}

#[derive(Deserialize)]
struct Part {
    index: usize,
    presigned_url: String,
}

#[derive(Default, Deserialize)]
struct UploadConfig {
    retry_timeout: Option<u64>,
    retry_delay: Option<u64>,
}

#[derive(Deserialize)]
struct Prepare {
    upload_id: String,
    block_size: WireSize,
    parts: Vec<Part>,
    #[serde(default)]
    upload_config: UploadConfig,
    retry_timeout: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum UploadMode {
    Auto,
    DownloadUrl,
}

impl QqClient {
    /// 取消当前客户端（及其所有克隆实例）正在进行和后续发起的媒体上传与流式消息。
    /// 重建适配器实例时会创建全新的客户端与独立的上传生命周期。
    pub fn cancel_media_uploads(&self) {
        self.media_uploads.stopped.send_replace(true);
    }

    /// 检查当前客户端的出站媒体/流式发送生命周期是否已停止。
    pub fn is_stopping(&self) -> bool {
        *self.media_uploads.stopped.borrow()
    }

    /// 异步等待当前客户端（含所有克隆实例）收到媒体生命周期停止信号。
    pub async fn wait_for_media_shutdown(&self) {
        let mut stopped = self.media_uploads.stopped.subscribe();
        let _ = stopped.wait_for(|stopped| *stopped).await;
    }

    pub(crate) async fn upload_media(
        &self,
        path: &str,
        media: &MediaUpload,
    ) -> Result<MediaUploadResponse> {
        self.with_media_lifecycle(self.upload_media_inner(path, media, UploadMode::Auto))
            .await
    }

    pub(crate) async fn upload_media_url(
        &self,
        path: &str,
        media: &MediaUpload,
    ) -> Result<MediaUploadResponse> {
        self.with_media_lifecycle(self.upload_media_inner(path, media, UploadMode::DownloadUrl))
            .await
    }

    pub(crate) async fn with_media_lifecycle<T>(
        &self,
        operation: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        let mut stopped = self.media_uploads.stopped.subscribe();
        if *stopped.borrow() {
            return Err(Error::UploadCancelled);
        }
        tokio::select! {
            biased;
            _ = stopped.wait_for(|stopped| *stopped) => Err(Error::UploadCancelled),
            result = tokio::time::timeout(UPLOAD_DEADLINE, operation) => {
                result.map_err(|_| Error::UploadTimeout)?
            }
        }
    }

    async fn upload_media_inner(
        &self,
        path: &str,
        media: &MediaUpload,
        mode: UploadMode,
    ) -> Result<MediaUploadResponse> {
        validate_media(media)?;
        if mode == UploadMode::DownloadUrl
            && (media.srv_send_msg
                || media.file_data.is_none()
                || media.file_type == crate::media::MediaType::File)
        {
            return Err(Error::Validation(
                "download URL upload requires local image, video or voice bytes without active sending".into(),
            ));
        }
        let _slot = self
            .media_uploads
            .slots
            .acquire()
            .await
            .map_err(|_| Error::UploadCancelled)?;
        let Some(encoded) = &media.file_data else {
            // 远程 URL 指向的内容可能随时变化，因此不能作为内容哈希缓存键。
            let response = self
                .upload_json(path, &media_upload_body(media), media.srv_send_msg)
                .await?;
            validate_response(&response)?;
            return Ok(response);
        };
        let bytes = decode_media(encoded)?;
        let name = media
            .file_name
            .as_deref()
            .unwrap_or_else(|| default_file_name(media.file_type, &bytes));
        let hashes = Hashes::calculate(&bytes).await;
        let key = CacheKey {
            path: path.into(),
            digest: hashes.md5.clone(),
            kind: media.file_type.as_number(),
            name: name.into(),
        };
        if !media.srv_send_msg
            && let Some(cached) = self.media_uploads.cached(&key)
            && (mode == UploadMode::Auto || validate_download_url(&cached).is_ok())
        {
            return Ok(cached);
        }
        let response = if mode == UploadMode::DownloadUrl || bytes.len() >= CHUNKED_UPLOAD_THRESHOLD
        {
            self.upload_chunked(path, media, name, &bytes, hashes)
                .await?
        } else {
            let mut body = media_upload_body(media);
            body["file_name"] = json!(name);
            self.upload_json(path, &body, media.srv_send_msg).await?
        };
        validate_response(&response)?;
        if mode == UploadMode::DownloadUrl {
            validate_download_url(&response)?;
        }
        if !media.srv_send_msg {
            self.media_uploads.remember(key, &response);
        }
        Ok(response)
    }

    async fn upload_chunked(
        &self,
        path: &str,
        media: &MediaUpload,
        name: &str,
        bytes: &[u8],
        hashes: Hashes,
    ) -> Result<MediaUploadResponse> {
        let prefix = path
            .strip_suffix("/files")
            .ok_or_else(|| Error::Validation("invalid media path".into()))?;
        let body = json!({"file_type":media.file_type.as_number(), "file_name":name,
            "file_size":bytes.len().to_string(), "md5":hashes.md5, "sha1":hashes.sha1, "md5_10m":hashes.head});
        let prepare: Prepare = self
            .upload_json(&format!("{prefix}/upload_prepare"), &body, false)
            .await?;
        let block_size = prepare.block_size.value()?;
        let mut parts = prepare.parts;
        if prepare.upload_id.trim().is_empty()
            || parts.len() > MAX_PARTS
            || (!parts.is_empty()
                && (block_size == 0
                    || block_size > MAX_MEDIA_BYTES
                    || parts.len() != bytes.len().div_ceil(block_size)))
        {
            return Err(Error::Validation(
                "invalid upload plan or incomplete part coverage".into(),
            ));
        }
        parts.sort_by_key(|part| part.index);
        // 若服务端返回的 `parts` 为空，说明平台侧已秒传命中该内容；
        // 但仍需调用完成接口确认上传并获取 `file_info`。
        let origin = parts.first().map(|part| part.index).unwrap_or(0);
        for (position, part) in parts.iter().enumerate() {
            if origin > 1 || part.index != origin + position {
                return Err(Error::Validation(
                    "upload part indices must form a complete zero- or one-based sequence".into(),
                ));
            }
            validate_upload_url(&part.presigned_url)?;
        }
        let retry_timeout = Duration::from_secs(
            prepare
                .upload_config
                .retry_timeout
                .or(prepare.retry_timeout)
                .unwrap_or(300)
                .clamp(1, 300),
        );
        let retry_delay = prepare
            .upload_config
            .retry_delay
            .map(|seconds| Duration::from_secs(seconds.min(5)))
            .unwrap_or(RETRY_DELAY);
        for (position, part) in parts.into_iter().enumerate() {
            let start = position * block_size;
            let end = (start + block_size).min(bytes.len());
            self.put_media_bytes(
                &part.presigned_url,
                &bytes[start..end],
                "application/octet-stream",
            )
            .await?;
            let body = json!({"upload_id":prepare.upload_id, "part_index":part.index,
                "block_size":end-start, "md5":hex::encode(Md5::digest(&bytes[start..end]))});
            tokio::time::timeout(
                retry_timeout,
                self.upload_json_with_delay::<Value>(
                    &format!("{prefix}/upload_part_finish"),
                    &body,
                    retry_delay,
                    false,
                ),
            )
            .await
            .map_err(|_| Error::UploadTimeout)??;
        }
        self.upload_json(path, &json!({"upload_id":prepare.upload_id,
            "file_type":media.file_type.as_number(), "file_name":name, "srv_send_msg":media.srv_send_msg}), media.srv_send_msg).await
    }

    pub(crate) async fn upload_json<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &Value,
        sends_message: bool,
    ) -> Result<T> {
        self.upload_json_with_delay(path, body, RETRY_DELAY, sends_message)
            .await
    }

    async fn upload_json_with_delay<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &Value,
        delay: Duration,
        sends_message: bool,
    ) -> Result<T> {
        for attempt in 0..UPLOAD_ATTEMPTS {
            match self
                .request_raw(Method::POST, path, Some(body.clone()))
                .await
            {
                Ok(response) => return Ok(response),
                Err(error) => {
                    if sends_message || attempt + 1 == UPLOAD_ATTEMPTS || !retryable(&error) {
                        return Err(error);
                    }
                    tokio::time::sleep(retry_delay(&error, delay.saturating_mul(1 << attempt)))
                        .await;
                }
            }
        }
        Err(Error::Validation("media upload exhausted retries".into()))
    }

    pub(crate) async fn put_media_bytes(
        &self,
        url: &str,
        bytes: &[u8],
        content_type: &str,
    ) -> Result<Option<String>> {
        for attempt in 0..UPLOAD_ATTEMPTS {
            let result = async {
                let response = self
                    .media_http
                    .put(url)
                    .header("Content-Type", content_type)
                    .body(bytes.to_vec())
                    .send()
                    .await
                    .map_err(|error| Error::transport("upload media part", error.without_url()))?;
                let status = response.status();
                if status.is_success() {
                    return Ok(response
                        .headers()
                        .get(reqwest::header::ETAG)
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned));
                }
                Err(
                    crate::client::api_error("upload media part", status, None, String::new())
                        .into(),
                )
            }
            .await;
            match result {
                Ok(etag) => return Ok(etag),
                Err(error) => {
                    if attempt + 1 == UPLOAD_ATTEMPTS || !retryable(&error) {
                        return Err(error);
                    }
                    tokio::time::sleep(retry_delay(
                        &error,
                        RETRY_DELAY.saturating_mul(1 << attempt),
                    ))
                    .await;
                }
            }
        }
        Err(Error::Validation("media part exhausted retries".into()))
    }
}

fn validate_download_url(response: &MediaUploadResponse) -> Result<()> {
    let url = response
        .raw_url
        .as_deref()
        .ok_or_else(|| Error::Validation("media upload returned no download URL".into()))?;
    validate_upload_url(url)
}

fn validate_response(response: &MediaUploadResponse) -> Result<()> {
    if response
        .file_info
        .as_deref()
        .is_none_or(|s| s.trim().is_empty())
    {
        return Err(Error::Validation(
            "media upload returned empty file_info".into(),
        ));
    }
    Ok(())
}

fn retryable(error: &Error) -> bool {
    match error {
        Error::Api(api) if matches!(api.code, Some(40093002 | 40035007)) => false,
        Error::Api(api) => matches!(api.code, Some(40093001 | 40035006)) || api.retryable,
        Error::Transport { .. } => true,
        _ => false,
    }
}

fn retry_delay(error: &Error, fallback: Duration) -> Duration {
    match error {
        Error::Api(api) => api
            .retry_after
            .unwrap_or(fallback)
            .min(Duration::from_secs(5)),
        _ => fallback,
    }
}
