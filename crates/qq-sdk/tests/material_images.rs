mod support;

use md5::{Digest, Md5};
use nuono_qq_sdk::{
    Error,
    material::{MAX_MATERIAL_IMAGE_BYTES, MaterialImage},
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use support::{Request, Response, Server};

const PNG: &[u8] = b"\x89PNG\r\n\x1a\n";

fn base_response(base: &str, request: &Request) -> Response {
    if request.path == "/token" {
        return support::token_or_uploaded(base, request);
    }
    if request.method == "GET" {
        return Response::json(200, json!({"images":[],"total":0,"next_cursor":""}));
    }
    if request.path.ends_with("/prepare") {
        return Response::json(
            200,
            json!({"upload_id":"upload","presigned_url":format!("{base}/storage?signature=secret"),"expires_in":3600}),
        );
    }
    if request.method == "PUT" {
        return Response::json(200, json!({})).with_header(
            "ETag",
            &format!("\"{}\"", hex::encode(Md5::digest(&request.body))),
        );
    }
    Response::json(
        200,
        json!({"image_id":"material-id","url":"qqbot-media://image/v1/material-token","ttl":3600,"preview_url":"https://storage.example/preview?signature=temporary"}),
    )
}

#[tokio::test]
async fn material_upload_checks_mime_hashes_etag_and_caches_without_preview_urls() {
    let server = Server::new(base_response).await;
    let client = server.client();
    let image = MaterialImage::from_bytes(PNG.to_vec()).unwrap();
    let first = client.upload_material_image(&image).await.unwrap();
    assert!(first.preview_url.is_some());
    let cached = client.clone().upload_material_image(&image).await.unwrap();
    assert_eq!(cached.image_id, first.image_id);
    assert!(cached.preview_url.is_none());
    assert!(cached.ttl < 3600);
    let calls = server.requests.lock().unwrap();
    assert_eq!(calls.len(), 5);
    let prepare = &calls[2];
    assert_eq!(prepare.json()["content_type"], "image/png");
    assert_eq!(prepare.json()["file_size"], PNG.len());
    assert_eq!(prepare.json()["md5"], hex::encode(Md5::digest(PNG)));
    let name = prepare.json()["file_name"].as_str().unwrap().to_owned();
    assert!(name.starts_with("nuono-") && name.ends_with(".png"));
    let put = &calls[3];
    assert_eq!(put.body, PNG);
    assert_eq!(put.header("content-type"), Some("image/png"));
    assert!(put.header("authorization").is_none());
    assert!(put.header("x-union-appid").is_none());
    assert_eq!(
        calls[4].json(),
        json!({"upload_id":"upload","md5":hex::encode(Md5::digest(PNG))})
    );
}

#[tokio::test]
async fn catalogs_restore_materials_after_client_recreation_and_explicit_delete_invalidates_them() {
    let catalog = Arc::new(Mutex::new(None::<Value>));
    let pending_name = Arc::new(Mutex::new(String::new()));
    let shared = catalog.clone();
    let pending = pending_name.clone();
    let server = Server::new(move |base, request| {
        if request.path == "/v2/media-images" && request.method == "GET" {
            let images: Vec<Value> = shared.lock().unwrap().iter().cloned().collect();
            return Response::json(
                200,
                json!({"total":images.len(),"images":images,"next_cursor":""}),
            );
        }
        if request.path.ends_with("/prepare") {
            *pending.lock().unwrap() = request.json()["file_name"].as_str().unwrap().into();
        }
        if request.path.ends_with("/complete") {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs();
            *shared.lock().unwrap() = Some(
                json!({"image_id":"material-id","url":"qqbot-media://image/v1/material-token",
                "file_name":*pending.lock().unwrap(),"created_at":now,"expires_at":now+3600}),
            );
        }
        if request.method == "DELETE" {
            *shared.lock().unwrap() = None;
            return Response::json(200, json!({}));
        }
        base_response(base, request)
    })
    .await;
    let image = MaterialImage::from_bytes(PNG.to_vec()).unwrap();
    let first = server.client().upload_material_image(&image).await.unwrap();
    let restored_client = server.client();
    let restored = restored_client.upload_material_image(&image).await.unwrap();
    assert_eq!(first.url, restored.url);
    assert_eq!(
        server
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.path.ends_with("/prepare"))
            .count(),
        1
    );
    restored_client
        .delete_material_image(&restored.image_id)
        .await
        .unwrap();
    restored_client.upload_material_image(&image).await.unwrap();
    let calls = server.requests.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|r| r.path.ends_with("/prepare"))
            .count(),
        2
    );
    let deletes: Vec<_> = calls.iter().filter(|r| r.method == "DELETE").collect();
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].path, "/v2/media-images/material-id/delete");
}

#[tokio::test]
async fn same_client_concurrent_uploads_are_single_flight() {
    let server = Server::new(base_response).await;
    let client = server.client();
    let image = MaterialImage::from_bytes(PNG.to_vec()).unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let client = client.clone();
        let image = image.clone();
        tasks.spawn(async move { client.upload_material_image(&image).await.unwrap().image_id });
    }
    while let Some(result) = tasks.join_next().await {
        assert_eq!(result.unwrap(), "material-id");
    }
    assert_eq!(
        server
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.path.ends_with("/prepare"))
            .count(),
        1
    );
}

#[tokio::test]
async fn invalid_etag_or_reference_stops_without_publishing_a_cached_result() {
    for invalid_etag in [true, false] {
        let server=Server::new(move|base,request| {
            if invalid_etag && request.method=="PUT" {
                return Response::json(200,json!({})).with_header("ETag","\"00000000000000000000000000000000\"");
            }
            if !invalid_etag && request.path.ends_with("/complete") {
                return Response::json(200,json!({"image_id":"id","url":"https://not-a-material.invalid/image","ttl":3600}));
            }
            base_response(base,request)
        }).await;
        assert!(
            server
                .client()
                .upload_material_image(&MaterialImage::from_bytes(PNG.to_vec()).unwrap())
                .await
                .is_err()
        );
        let calls = server.requests.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|r| r.path.ends_with("/complete"))
                .count(),
            usize::from(!invalid_etag)
        );
    }
}

#[tokio::test]
async fn quota_errors_are_not_retried_and_never_delete_other_materials() {
    let server = Server::new(|base, request| {
        if request.path.ends_with("/prepare") {
            return Response::json(500, json!({"code":40035007,"message":"quota"}));
        }
        base_response(base, request)
    })
    .await;
    let error = server
        .client()
        .upload_material_image(&MaterialImage::from_bytes(PNG.to_vec()).unwrap())
        .await
        .unwrap_err();
    assert!(matches!(error,Error::Api(error) if error.code==Some(40035007)));
    let calls = server.requests.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|r| r.path.ends_with("/prepare"))
            .count(),
        1
    );
    assert!(
        calls
            .iter()
            .all(|r| r.method != "DELETE" && r.method != "PUT")
    );
}

#[tokio::test]
async fn list_cursors_are_encoded_and_cycles_are_bounded() {
    let count = Arc::new(AtomicUsize::new(0));
    let counter = count.clone();
    let server = Server::new(move |base, request| {
        if request.path.starts_with("/v2/media-images") && request.method == "GET" {
            counter.fetch_add(1, Ordering::SeqCst);
            return Response::json(200, json!({"images":[],"total":0,"next_cursor":"a b/?="}));
        }
        base_response(base, request)
    })
    .await;
    let client = server.client();
    client.list_material_images(Some("a b/?=")).await.unwrap();
    assert_eq!(
        server.requests.lock().unwrap()[1].path,
        "/v2/media-images?cursor=a%20b%2F%3F%3D"
    );
    assert!(
        client
            .upload_material_image(&MaterialImage::from_bytes(PNG.to_vec()).unwrap())
            .await
            .is_err()
    );
    assert_eq!(count.load(Ordering::SeqCst), 3);
    assert!(
        server
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|r| !r.path.ends_with("/prepare"))
    );
}

#[tokio::test]
async fn cancellation_interrupts_material_put_and_does_not_complete_it() {
    let server = Server::new(|base, request| {
        let response = base_response(base, request);
        if request.method == "PUT" {
            return response.delayed(Duration::from_secs(5));
        }
        response
    })
    .await;
    let client = server.client();
    let worker = client.clone();
    let task = tokio::spawn(async move {
        worker
            .upload_material_image(&MaterialImage::from_bytes(PNG.to_vec()).unwrap())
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
    assert!(matches!(
        tokio::time::timeout(Duration::from_millis(200), task)
            .await
            .unwrap()
            .unwrap(),
        Err(Error::UploadCancelled)
    ));
    assert!(
        server
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|r| !r.path.ends_with("/complete"))
    );
}

#[tokio::test]
async fn malformed_images_and_path_traversal_ids_reject_before_network() {
    let server = Server::new(base_response).await;
    for data in [
        Vec::new(),
        b"wrong".to_vec(),
        vec![0; MAX_MATERIAL_IMAGE_BYTES + 1],
    ] {
        assert!(MaterialImage::from_bytes(data).is_err());
    }
    for id in ["", ".", "..", " bad ", "id\n"] {
        assert!(server.client().delete_material_image(id).await.is_err());
    }
    assert!(server.requests.lock().unwrap().is_empty());
}
