//! 机器人维度的 Markdown 图片素材管理、上传限流与服务端素材列表恢复。

use crate::{Error, QqClient, Result, media::validate_upload_url, media_upload::Hashes};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::Mutex,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::Instant;

/// QQ Markdown 图片素材的单张大小上限（10 MiB）。
pub const MAX_MATERIAL_IMAGE_BYTES: usize = 10 * 1024 * 1024;
const MAX_MATERIALS: usize = 100;
const MAX_CATALOG_PAGES: usize = 10;
const MAX_MATERIAL_TTL: u64 = 90 * 24 * 60 * 60;

/// 已校验格式的原始图片字节，同时附带根据文件头推断出的扩展名与 MIME 类型。
#[derive(Clone)]
pub struct MaterialImage {
    bytes: Vec<u8>,
    extension: &'static str,
    content_type: &'static str,
}

impl std::fmt::Debug for MaterialImage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MaterialImage")
            .field("bytes", &self.bytes.len())
            .field("content_type", &self.content_type)
            .finish()
    }
}

impl MaterialImage {
    /// 根据文件魔数校验 PNG、JPEG、GIF 或 WebP 图片字节（不对图片内容做重编码）。
    ///
    /// # Errors
    /// 当图片为空、超过 10 MiB 或文件头格式不受支持时返回错误。
    pub fn from_bytes(bytes: impl Into<Vec<u8>>) -> Result<Self> {
        let bytes = bytes.into();
        if bytes.is_empty() || bytes.len() > MAX_MATERIAL_IMAGE_BYTES {
            return Err(Error::Validation(
                "material image must contain 1 byte to 10 MiB".into(),
            ));
        }
        let (extension, content_type) = if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
            ("png", "image/png")
        } else if bytes.starts_with(b"\xff\xd8\xff") {
            ("jpg", "image/jpeg")
        } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
            ("gif", "image/gif")
        } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
            ("webp", "image/webp")
        } else {
            return Err(Error::Validation(
                "material image requires PNG, JPEG, GIF or WebP".into(),
            ));
        };
        Ok(Self {
            bytes,
            extension,
            content_type,
        })
    }
}

/// 可嵌入 QQ Markdown 的图片素材引用（其中 `preview_url` 仅作临时预览）。
#[derive(Debug, Clone, Deserialize, Serialize)]
#[non_exhaustive]
pub struct MaterialImageReference {
    /// 归属当前机器人的素材图片 ID，用于删除素材或使本地缓存失效。
    pub image_id: String,
    /// 可直接嵌入 Markdown 的 `qqbot-media://` 素材链接。
    pub url: String,
    /// 素材引用的剩余有效时间（秒）。
    pub ttl: u64,
    /// 临时预览链接；不会写入本地素材缓存。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview_url: Option<String>,
}

/// 服务端机器人素材列表中返回的单张图片元数据。
#[derive(Debug, Clone, Deserialize, Serialize)]
#[non_exhaustive]
pub struct MaterialImageInfo {
    /// 归属当前机器人的素材图片 ID。
    pub image_id: String,
    /// 用于嵌入 Markdown 消息的 `qqbot-media://` 素材链接。
    pub url: String,
    /// 调用准备上传接口时提交的文件名。
    pub file_name: String,
    /// 素材创建时间（Unix 秒级时间戳）。
    pub created_at: u64,
    /// 服务端记录的过期时间（Unix 秒级时间戳）。
    pub expires_at: u64,
    /// 素材列表接口返回的临时预览 URL。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview_url: Option<String>,
}

/// 当前机器人名下的素材图片分页查询结果。
#[derive(Debug, Clone, Deserialize, Serialize)]
#[non_exhaustive]
pub struct MaterialImagePage {
    /// 当前页中的有效图片素材列表。
    pub images: Vec<MaterialImageInfo>,
    /// 下一页游标；无更多分页时为空字符串。
    #[serde(default)]
    pub next_cursor: String,
    /// 服务端返回的当前机器人有效图片素材总数。
    pub total: u64,
}

struct CachedMaterial {
    reference: MaterialImageReference,
    expires: Instant,
}
#[derive(Default)]
struct State {
    entries: HashMap<String, CachedMaterial>,
    catalog_loaded: bool,
    generation: u64,
}

pub(crate) struct MaterialImages {
    state: Mutex<State>,
    operation: tokio::sync::Mutex<()>,
}

impl MaterialImages {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(State::default()),
            operation: tokio::sync::Mutex::new(()),
        }
    }

    fn cached(&self, name: &str) -> Option<MaterialImageReference> {
        let state = self.state.lock().expect("material cache lock poisoned");
        let entry = state.entries.get(name)?;
        let remaining = entry
            .expires
            .checked_duration_since(Instant::now())?
            .as_secs();
        if remaining == 0 {
            return None;
        }
        let mut reference = entry.reference.clone();
        reference.ttl = remaining;
        Some(reference)
    }

    fn remember(&self, name: String, reference: MaterialImageReference) {
        let Some(entry) = cached_material(reference) else {
            return;
        };
        let mut state = self.state.lock().expect("material cache lock poisoned");
        state
            .entries
            .retain(|_, entry| entry.expires > Instant::now());
        if state.entries.len() < MAX_MATERIALS || state.entries.contains_key(&name) {
            state.entries.insert(name, entry);
        }
    }
}

fn cached_material(mut reference: MaterialImageReference) -> Option<CachedMaterial> {
    let ttl = reference.ttl.min(MAX_MATERIAL_TTL);
    let expires =
        Instant::now().checked_add(Duration::from_secs(ttl.saturating_sub((ttl / 10).min(60))))?;
    reference.preview_url = None;
    Some(CachedMaterial { reference, expires })
}

#[derive(Deserialize)]
struct Prepare {
    upload_id: String,
    presigned_url: String,
    expires_in: u64,
}

/// 校验即将嵌入 Markdown 的 `qqbot-media://` 素材链接格式。
///
/// # Errors
/// 拒绝非 `qqbot-media://image/v1/` 前缀、空 token 或包含可能破坏 Markdown 图片语法的非法字符。
pub fn validate_material_url(value: &str) -> Result<()> {
    let token = value
        .strip_prefix("qqbot-media://image/v1/")
        .ok_or_else(|| Error::Validation("invalid QQ material reference".into()))?;
    if token.is_empty()
        || token.len() > 4096
        || !token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-.=".contains(&b))
    {
        return Err(Error::Validation(
            "invalid QQ material reference token".into(),
        ));
    }
    Ok(())
}

fn validate_id(value: &str) -> Result<()> {
    if value.trim().is_empty()
        || value.trim() != value
        || matches!(value, "." | "..")
        || value.len() > 256
        || value.chars().any(char::is_control)
    {
        return Err(Error::Validation("invalid material image id".into()));
    }
    Ok(())
}

impl QqClient {
    /// 上传或复用当前机器人名下的 Markdown 图片素材，避免每次发送消息都重复上传。
    /// 文件名由内容哈希生成，因此重建客户端后仍可通过拉取服务端素材列表直接复用已有素材。
    ///
    /// # Errors
    /// 当素材列表查询、配额超限、对象存储 ETag 校验、取消或平台接口出错时返回错误。
    pub async fn upload_material_image(
        &self,
        image: &MaterialImage,
    ) -> Result<MaterialImageReference> {
        self.with_media_lifecycle(async {
            let _operation = self.material_images.operation.lock().await;
            let hashes = Hashes::calculate(&image.bytes).await;
            let name = format!("nuono-{}-{}.{}", hashes.md5, hashes.sha1, image.extension);
            if let Some(reference) = self.material_images.cached(&name) {
                return Ok(reference);
            }
            let reload = {
                let state = self
                    .material_images
                    .state
                    .lock()
                    .expect("material cache lock poisoned");
                !state.catalog_loaded || state.entries.contains_key(&name)
            };
            if reload {
                self.load_material_catalog().await?;
            }
            if let Some(reference) = self.material_images.cached(&name) {
                return Ok(reference);
            }
            let prepare: Prepare = self.upload_json("/v2/media-images/prepare", &json!({
                "file_name":name,"file_size":image.bytes.len(),"content_type":image.content_type,
                "md5":hashes.md5,"sha1":hashes.sha1
            }), false).await?;
            validate_id(&prepare.upload_id)?;
            validate_upload_url(&prepare.presigned_url)?;
            if prepare.expires_in == 0 {
                return Err(Error::Validation(
                    "material upload URL is already expired".into(),
                ));
            }
            let etag = tokio::time::timeout(
                Duration::from_secs(prepare.expires_in.min(4 * 60 * 60)),
                self.put_media_bytes(&prepare.presigned_url, &image.bytes, image.content_type),
            )
            .await
            .map_err(|_| Error::UploadTimeout)??;
            let etag = etag
                .as_deref()
                .map(|tag| tag.trim_matches('"'))
                .filter(|tag| {
                    tag.len() == 32
                        && tag.bytes().all(|b| b.is_ascii_hexdigit())
                        && tag.eq_ignore_ascii_case(&hashes.md5)
                })
                .ok_or_else(|| {
                    Error::Validation("material storage ETag does not match the image MD5".into())
                })?;
            let reference: MaterialImageReference = self
                .upload_json(
                    "/v2/media-images/complete",
                    &json!({
                        "upload_id":prepare.upload_id,"md5":etag.to_ascii_lowercase()
                    }),
                    false,
                )
                .await?;
            validate_id(&reference.image_id)?;
            validate_material_url(&reference.url)?;
            if reference.ttl == 0 {
                return Err(Error::Validation(
                    "material reference has no positive lifetime".into(),
                ));
            }
            self.material_images.remember(name, reference.clone());
            Ok(reference)
        })
        .await
    }

    /// 分页查询当前机器人名下已上传的 Markdown 图片素材。
    ///
    /// # Errors
    /// 当分页游标（`cursor`）非法、返回数量超过 100 张上限、请求被取消或平台报错时返回错误。
    pub async fn list_material_images(&self, cursor: Option<&str>) -> Result<MaterialImagePage> {
        self.with_media_lifecycle(self.material_page(cursor)).await
    }

    async fn material_page(&self, cursor: Option<&str>) -> Result<MaterialImagePage> {
        let path = if let Some(cursor) = cursor.filter(|cursor| !cursor.is_empty()) {
            if cursor.len() > 4096 || cursor.chars().any(char::is_control) {
                return Err(Error::Validation("invalid material cursor".into()));
            }
            format!("/v2/media-images?cursor={}", urlencoding::encode(cursor))
        } else {
            "/v2/media-images".into()
        };
        let page: MaterialImagePage = self.request_raw(Method::GET, &path, None).await?;
        if page.images.len() > MAX_MATERIALS || page.total > MAX_MATERIALS as u64 {
            return Err(Error::Validation(
                "material catalog exceeds the supported 100-image budget".into(),
            ));
        }
        Ok(page)
    }

    async fn load_material_catalog(&self) -> Result<()> {
        let generation = self
            .material_images
            .state
            .lock()
            .expect("material cache lock poisoned")
            .generation;
        let mut cursor = String::new();
        let mut seen = HashSet::new();
        let mut images = Vec::new();
        for _ in 0..MAX_CATALOG_PAGES {
            let page = self.material_page(Some(&cursor)).await?;
            images.extend(page.images);
            if images.len() > MAX_MATERIALS {
                return Err(Error::Validation(
                    "material catalog exceeds its image budget".into(),
                ));
            }
            if page.next_cursor.is_empty() {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| Error::Validation("system clock precedes Unix epoch".into()))?
                    .as_secs();
                let mut entries = HashMap::new();
                for image in images {
                    if image.file_name.len() <= 96
                        && image.file_name.starts_with("nuono-")
                        && image.expires_at > now
                        && validate_id(&image.image_id).is_ok()
                        && validate_material_url(&image.url).is_ok()
                        && let Some(entry) = cached_material(MaterialImageReference {
                            image_id: image.image_id,
                            url: image.url,
                            ttl: image.expires_at - now,
                            preview_url: None,
                        })
                    {
                        entries.insert(image.file_name, entry);
                    }
                }
                let mut state = self
                    .material_images
                    .state
                    .lock()
                    .expect("material cache lock poisoned");
                if state.generation == generation {
                    state.entries = entries;
                    state.catalog_loaded = true;
                }
                return Ok(());
            }
            if !seen.insert(page.next_cursor.clone()) {
                return Err(Error::Validation(
                    "material catalog repeated a cursor".into(),
                ));
            }
            cursor = page.next_cursor;
        }
        Err(Error::Validation(
            "material catalog exceeded its page budget".into(),
        ))
    }

    /// 删除指定 `image_id` 的图片素材，并同步清理本地缓存。
    ///
    /// # Errors
    /// 当 `image_id` 非法、平台报错或上传生命周期已停止时返回错误；绝不会误删其他图片。
    pub async fn delete_material_image(&self, image_id: &str) -> Result<()> {
        validate_id(image_id)?;
        self.with_media_lifecycle(async {
            let _operation = self.material_images.operation.lock().await;
            self.request_raw::<Value>(
                Method::DELETE,
                &format!("/v2/media-images/{}/delete", urlencoding::encode(image_id)),
                None,
            )
            .await?;
            self.forget_material_image(image_id);
            Ok(())
        })
        .await
    }

    /// 当素材在外部被删除或服务端返回引用已过期时，从本地缓存中移除该 `image_id` 并标记素材列表需重新加载。
    pub fn forget_material_image(&self, image_id: &str) {
        let mut state = self
            .material_images
            .state
            .lock()
            .expect("material cache lock poisoned");
        state
            .entries
            .retain(|_, entry| entry.reference.image_id != image_id);
        state.catalog_loaded = false;
        state.generation = state.generation.wrapping_add(1);
    }
}
