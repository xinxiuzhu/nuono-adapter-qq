//! 单条 QQ 原生图文 Markdown 消息的前置校验与内嵌图片上传/素材解析。

use crate::{
    MessageRequest, MessageTarget, QqClient,
    media::{MediaType, MediaUpload, validate_media},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use nuono_app::{
    media::{ImageResolver, MAX_IMAGE_BYTES, image_source},
    rich_message::RichMessage,
};
use nuono_error::{NuonoError, Result};
use nuono_qq_sdk::material::{MaterialImage, validate_material_url};
use serde_json::Value;

pub(crate) struct Prepared {
    pub(crate) request: MessageRequest,
    pub(crate) material_ids: Vec<String>,
}

enum BodyPart {
    Text(String),
    Image(usize),
}
enum Source {
    Public(String),
    Material(String),
    Local(String),
}
struct InlineImage {
    source: Source,
    reusable: bool,
    alt: String,
    dimensions: Option<(u64, u64)>,
}
enum Resolved {
    Reference(String),
    Upload(MediaUpload),
    Material(MaterialImage),
}

fn invalid(message: &str) -> NuonoError {
    NuonoError::MessageFormat(message.into())
}

fn public_url(value: &str) -> Result<String> {
    if value.len() > 8192 || value.chars().any(char::is_control) {
        return Err(invalid("内嵌图片 URL 无效"));
    }
    let url = reqwest::Url::parse(value).map_err(|_| invalid("内嵌图片 URL 无效"))?;
    if !matches!(url.scheme(), "https" | "http")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid("内嵌图片需要无认证信息的 HTTP(S) URL"));
    }
    Ok(url.into())
}

fn parse_image(segment: &Value) -> Result<InlineImage> {
    let source = image_source(segment)?;
    let source = if source.starts_with("qqbot-media://") {
        validate_material_url(source).map_err(|_| invalid("QQ 素材引用无效"))?;
        Source::Material(source.into())
    } else if source.starts_with("http://") || source.starts_with("https://") {
        Source::Public(public_url(source)?)
    } else if source.starts_with("base64://") || source.starts_with("file://") {
        Source::Local(source.into())
    } else {
        return Err(invalid("内嵌图片需要 URL、本机文件、Base64 或 QQ 素材引用"));
    };
    let data = &segment["data"];
    let reusable = match data.get("reuse").and_then(Value::as_str) {
        None if data.get("reuse").is_none() => false,
        Some("transient") => false,
        Some("persistent") => true,
        _ => return Err(invalid("图片 reuse 只接受 transient 或 persistent")),
    };
    let alt = data.get("alt").or_else(|| data.get("summary"));
    let alt = match alt {
        None => "图片",
        Some(value) => value.as_str().ok_or_else(|| invalid("图片说明需要文本"))?,
    };
    if alt.chars().count() > 200 || alt.chars().any(char::is_control) {
        return Err(invalid("图片说明最多 200 字且不能包含控制字符"));
    }
    let dimensions = match (data.get("width"), data.get("height")) {
        (None, None) => None,
        (Some(w), Some(h)) => Some((w.as_u64(), h.as_u64())),
        _ => return Err(invalid("图片宽高必须同时提供")),
    };
    let dimensions = match dimensions {
        None => None,
        Some((Some(w), Some(h))) if (1..=16384).contains(&w) && (1..=16384).contains(&h) => {
            Some((w, h))
        }
        _ => return Err(invalid("图片宽高需要 1–16384 的整数")),
    };
    Ok(InlineImage {
        source,
        reusable,
        alt: alt.into(),
        dimensions,
    })
}

pub(crate) async fn prepare(
    client: &QqClient,
    resolver: Option<&dyn ImageResolver>,
    target: &MessageTarget,
    message: &Value,
    rich: RichMessage,
) -> Result<Prepared> {
    if rich.attachments.is_empty() {
        return Ok(Prepared {
            request: crate::rich::request(rich)?,
            material_ids: Vec::new(),
        });
    }
    if rich.template.is_some() || rich.attachments.iter().any(|part| part["type"] != "image") {
        return Err(invalid(
            "QQ 只支持图片与自定义 Markdown 组合；模板及其他附件请分开发送",
        ));
    }
    if rich.attachments.len() > 10 {
        return Err(invalid("一条富消息最多包含 10 张内嵌图片"));
    }
    if !matches!(target, MessageTarget::Group(_) | MessageTarget::C2c(_)) {
        return Err(invalid("QQ 内嵌图片仅支持群聊和单聊"));
    }
    // 在发起任何平台网络请求前，先完成按钮令牌与所有内嵌图片参数的本地校验。
    let keyboard = crate::rich::keyboard(&rich)?;
    let segments = nuono_app::rich_message::segments(message)?;
    let mut images = Vec::new();
    let mut body = Vec::new();
    for part in segments {
        match part["type"].as_str() {
            Some("text") => body.push(BodyPart::Text(
                part["data"]["text"].as_str().unwrap_or_default().into(),
            )),
            Some("markdown") => {
                let data = &part["data"];
                body.push(BodyPart::Text(
                    data.as_str()
                        .or_else(|| data["content"].as_str())
                        .or_else(|| data["data"].as_str())
                        .ok_or_else(|| invalid("Markdown 缺少正文"))?
                        .into(),
                ));
            }
            Some("image") => {
                body.push(BodyPart::Image(images.len()));
                images.push(parse_image(&part)?);
            }
            Some("buttons" | "keyboard") => {}
            _ => return Err(invalid("QQ 图文消息包含不支持的消息段")),
        }
    }
    let mut resolved = Vec::new();
    let mut remaining = MAX_IMAGE_BYTES;
    for image in &images {
        match &image.source {
            Source::Material(url) => resolved.push(Resolved::Reference(url.clone())),
            Source::Public(url) if !image.reusable => {
                resolved.push(Resolved::Reference(url.clone()))
            }
            Source::Local(source) | Source::Public(source) => {
                if remaining == 0 {
                    return Err(invalid("内嵌图片总大小超过 10 MiB"));
                }
                let resolver = resolver.ok_or_else(|| invalid("QQ 图文消息缺少宿主图片解析器"))?;
                let upload = resolver.resolve_image(source, remaining).await?;
                if upload.bytes.is_empty() || upload.bytes.len() > remaining {
                    return Err(invalid("内嵌图片总大小超过 10 MiB 或内容为空"));
                }
                remaining -= upload.bytes.len();
                if image.reusable {
                    resolved.push(Resolved::Material(
                        MaterialImage::from_bytes(upload.bytes)
                            .map_err(|error| NuonoError::MessageFormat(error.to_string()))?,
                    ));
                } else {
                    let media =
                        MediaUpload::from_base64(MediaType::Image, STANDARD.encode(upload.bytes))
                            .with_file_name(upload.file_name);
                    validate_media(&media)
                        .map_err(|error| NuonoError::MessageFormat(error.to_string()))?;
                    resolved.push(Resolved::Upload(media));
                }
            }
        }
    }
    let mut urls = Vec::new();
    let mut material_ids = Vec::new();
    for image in resolved {
        let url = match image {
            Resolved::Reference(url) => url,
            Resolved::Material(image) => {
                let reference = client
                    .upload_material_image(&image)
                    .await
                    .map_err(|error| NuonoError::MessageSend(error.to_string()))?;
                material_ids.push(reference.image_id);
                reference.url
            }
            Resolved::Upload(media) => {
                let response = match target {
                    MessageTarget::Group(id) => client.upload_group_media_url(id, &media).await,
                    MessageTarget::C2c(id) => client.upload_c2c_media_url(id, &media).await,
                    _ => return Err(invalid("QQ 图文消息目标不受支持")),
                }
                .map_err(|error| NuonoError::MessageSend(error.to_string()))?;
                public_url(
                    response
                        .raw_url
                        .as_deref()
                        .ok_or_else(|| invalid("上传结果缺少图片直链"))?,
                )?
            }
        };
        urls.push(url);
    }
    let mut content = String::new();
    for part in body {
        match part {
            BodyPart::Text(text) => content.push_str(&text),
            BodyPart::Image(index) => {
                let image = &images[index];
                let alt = image
                    .alt
                    .replace('\\', "\\\\")
                    .replace('[', "\\[")
                    .replace(']', "\\]");
                let dimensions = image
                    .dimensions
                    .map(|(w, h)| format!(" #{w}px #{h}px"))
                    .unwrap_or_default();
                let url = urls[index].replace('(', "%28").replace(')', "%29");
                content.push_str(&format!("![{alt}{dimensions}]({url})"));
            }
        }
    }
    let mut request = MessageRequest::markdown(content);
    request.keyboard = keyboard;
    Ok(Prepared {
        request,
        material_ids,
    })
}
