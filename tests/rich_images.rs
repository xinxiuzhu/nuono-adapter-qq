#[path = "../crates/qq-sdk/tests/support/mod.rs"]
mod support;

use async_trait::async_trait;
use md5::{Digest, Md5};
use nuono_adapter_qq::{QqActionSink, QqClient};
use nuono_app::{
    media::{ImageResolver, ImageUpload},
    rich_message::ButtonOne,
    transport::RuntimeActionSink,
};
use nuono_error::{NuonoError, Result};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use support::{Request, Response, Server};

const PNG: &[u8] = b"\x89PNG\r\n\x1a\n";
#[derive(Default)]
struct Images {
    calls: Mutex<Vec<String>>,
}
#[async_trait]
impl ImageResolver for Images {
    async fn resolve_image(&self, source: &str, max: usize) -> Result<ImageUpload> {
        self.calls.lock().unwrap().push(source.into());
        if source.ends_with("bad") {
            return Err(NuonoError::Validation("invalid image".into()));
        }
        let bytes = if source.ends_with("large") {
            let mut bytes = PNG.to_vec();
            bytes.resize(6 * 1024 * 1024, 0);
            bytes
        } else {
            PNG.to_vec()
        };
        if bytes.len() > max {
            return Err(NuonoError::Validation("image budget exceeded".into()));
        }
        Ok(ImageUpload {
            bytes,
            file_name: "image.png".into(),
            content_type: "image/png",
        })
    }
}

fn response(base: &str, request: &Request) -> Response {
    if request.path == "/token" {
        return support::token_or_uploaded(base, request);
    }
    if request.method == "GET" {
        return Response::json(200, json!({"images":[],"total":0,"next_cursor":""}));
    }
    if request.path == "/v2/media-images/prepare" {
        return Response::json(
            200,
            json!({"upload_id":"material","presigned_url":format!("{base}/storage/material"),"expires_in":3600}),
        );
    }
    if request.path == "/v2/media-images/complete" {
        return Response::json(
            200,
            json!({"image_id":"asset-id","url":"qqbot-media://image/v1/asset-token","ttl":3600}),
        );
    }
    if request.path.ends_with("/upload_prepare") {
        return Response::json(
            200,
            json!({"upload_id":"temporary","block_size":1024,"parts":[{"index":0,"presigned_url":format!("{base}/storage/transient")}]}),
        );
    }
    if request.method == "PUT" {
        return Response::json(200, json!({}))
            .with_header("ETag", &format!("\"{}\"", hex_md5(&request.body)));
    }
    if request.path.ends_with("/upload_part_finish") {
        return Response::json(200, json!({}));
    }
    if request.path.ends_with("/files") {
        return Response::json(
            200,
            json!({"file_info":"temp-file","ttl":300,"raw_url":"https://cdn.example/temporary.png?signature=short"}),
        );
    }
    Response::json(200, json!({"id":"delivered"}))
}

fn hex_md5(bytes: &[u8]) -> String {
    Md5::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
fn sink(client: QqClient, images: Arc<Images>) -> QqActionSink {
    QqActionSink::new(client, "app".into(), Arc::new(AtomicBool::new(true))).with_images(images)
}
fn message() -> Value {
    let mut button = ButtonOne::callback("确认", "private-business-data");
    button.token = Some("host-issued-token".into());
    json!([
        {"type":"markdown","data":{"content":"前言\n"}},
        {"type":"image","data":{"file":"base64://persistent","reuse":"persistent","alt":"徽标","width":32,"height":32}},
        {"type":"markdown","data":{"content":"\n结果\n"}},
        {"type":"image","data":{"file":"base64://transient","alt":"结果图"}},
        {"type":"buttons","data":{"buttons":[[button]]}}
    ])
}

#[tokio::test]
async fn rich_delivery_keeps_image_positions_native_scope_and_opaque_buttons() {
    for (action, field, target, scope) in [
        ("send_group_msg", "group_openid", "group", "groups"),
        ("send_private_msg", "user_id", "user", "users"),
    ] {
        let images = Arc::new(Images::default());
        let parsed = images.clone();
        let server = Server::new(move |base, request| {
            assert_eq!(
                parsed.calls.lock().unwrap().len(),
                2,
                "all images resolve before the first platform request"
            );
            response(base, request)
        })
        .await;
        let sink = sink(server.client(), images.clone());
        let mut params = json!({"message_id":"trigger","message":message()});
        params[field] = json!(target);
        sink.call_action(json!({"action":action,"params":params}))
            .await
            .unwrap();
        let calls = server.requests.lock().unwrap();
        let sends: Vec<_> = calls
            .iter()
            .filter(|request| request.path.ends_with("/messages"))
            .collect();
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0].path, format!("/v2/{scope}/{target}/messages"));
        let body = sends[0].json();
        assert_eq!(body["msg_id"], "trigger");
        assert_eq!(body["msg_seq"], 1);
        assert_eq!(
            body["markdown"]["content"],
            "前言\n![徽标 #32px #32px](qqbot-media://image/v1/asset-token)\n结果\n![结果图](https://cdn.example/temporary.png?signature=short)"
        );
        assert_eq!(
            body["keyboard"]["content"]["rows"][0]["buttons"][0]["action"]["data"],
            "host-issued-token"
        );
        assert!(!body.to_string().contains("private-business-data"));
        for call in calls.iter().filter(|request| request.method == "PUT") {
            assert!(call.header("authorization").is_none());
        }
        assert_eq!(
            calls
                .iter()
                .filter(|r| r.path == "/v2/media-images/prepare")
                .count(),
            1
        );
        assert_eq!(
            calls
                .iter()
                .filter(|r| r.path.ends_with("/upload_prepare"))
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn declarations_buttons_and_late_image_errors_fail_before_platform_io() {
    for variant in 0..5 {
        let server = Server::new(response).await;
        let images = Arc::new(Images::default());
        let sink = sink(server.client(), images.clone());
        let mut value = message();
        match variant {
            0 => {
                value[4]["data"]["buttons"][0][0]["token"] = Value::Null;
            }
            1 => {
                value[3]["data"]["file"] = json!("base64://bad");
            }
            2 => {
                value[3]["data"]["width"] = json!(10);
            }
            3 => {
                value[1]["data"]["file"] = json!("qqbot-media://image/v1/inject)\ntext");
            }
            _ => {
                value[1]["data"]["file"] = json!("base64://large");
                value[3]["data"]["file"] = json!("base64://large");
            }
        }
        assert!(
            sink.call_action(
                json!({"action":"send_group_msg","params":{"group_openid":"g","message":value}})
            )
            .await
            .is_err()
        );
        assert!(server.requests.lock().unwrap().is_empty());
        if matches!(variant, 1 | 4) {
            assert_eq!(images.calls.lock().unwrap().len(), 2);
        } else {
            assert!(images.calls.lock().unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn expired_material_failure_is_not_replayed_and_the_next_send_refreshes_the_reference() {
    let sends = Arc::new(AtomicUsize::new(0));
    let count = sends.clone();
    let server = Server::new(move |base, request| {
        if request.path.ends_with("/messages") && count.fetch_add(1, Ordering::SeqCst) == 0 {
            return Response::json(400, json!({"code":40035009,"message":"expired"}));
        }
        response(base, request)
    })
    .await;
    let sink = sink(server.client(), Arc::new(Images::default()));
    let action =
        json!({"action":"send_group_msg","params":{"group_openid":"g","message":message()}});
    assert!(sink.call_action(action.clone()).await.is_err());
    assert_eq!(sends.load(Ordering::SeqCst), 1);
    sink.call_action(action).await.unwrap();
    assert_eq!(sends.load(Ordering::SeqCst), 2);
    assert_eq!(
        server
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.path == "/v2/media-images/prepare")
            .count(),
        2
    );
}

#[tokio::test]
async fn cancellation_during_image_upload_prevents_the_final_markdown_send() {
    let server = Server::new(|base, request| {
        let reply = response(base, request);
        if request.method == "PUT" {
            return reply.delayed(Duration::from_secs(5));
        }
        reply
    })
    .await;
    let client = server.client();
    let sink = sink(client.clone(), Arc::new(Images::default()));
    let task = tokio::spawn(async move {
        sink.call_action(
            json!({"action":"send_group_msg","params":{"group_openid":"g","message":message()}}),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if server
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.method == "PUT")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    client.cancel_media_uploads();
    assert!(
        tokio::time::timeout(Duration::from_millis(200), task)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(
        server
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|r| !r.path.ends_with("/messages"))
    );
}
