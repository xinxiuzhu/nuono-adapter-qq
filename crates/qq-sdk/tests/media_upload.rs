mod support;

use nuono_qq_sdk::{
    Error,
    media::{CHUNKED_UPLOAD_THRESHOLD, MAX_MEDIA_BYTES, MediaType, MediaUpload},
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use support::{Request, Response, Server};

#[tokio::test]
async fn binary_upload_has_file_name_and_uses_the_native_recipient() {
    let server = Server::new(support::token_or_uploaded).await;
    let client = server.client();
    let media = MediaUpload::from_source(MediaType::Image, "base64://iVBORw0KGgo=")
        .await
        .unwrap();
    client
        .upload_group_media("000-group/one", &media)
        .await
        .unwrap();
    let calls = server.requests.lock().unwrap();
    let call = &calls[1];
    assert_eq!(call.path, "/v2/groups/000-group%2Fone/files");
    assert_eq!(call.method, "POST");
    assert_eq!(call.header("authorization"), Some("QQBot access"));
    let body = call.json();
    assert_eq!(body["file_name"], "image.png");
    assert_eq!(body["file_data"], "iVBORw0KGgo=");
    assert_eq!(body["srv_send_msg"], false);
}

const BLOCK: usize = 3 * 1024 * 1024;

#[tokio::test]
async fn download_url_mode_forces_chunking_small_images_and_does_not_reuse_url_less_results() {
    let server=Server::new(|base,request| {
        if request.path.ends_with("/upload_prepare") {
            return Response::json(200,json!({"upload_id":"small","block_size":"1024",
                "parts":[{"index":0,"presigned_url":format!("{base}/part/0")}]}));
        }
        if request.path.ends_with("/files") && request.json().get("upload_id").is_some() {
            return Response::json(200,json!({"file_info":"with-url","ttl":300,"raw_url":"https://cdn.example/image.png?signature=short"}));
        }
        support::token_or_uploaded(base,request)
    }).await;
    let client = server.client();
    let media = MediaUpload::from_base64(MediaType::Image, "iVBORw0KGgo=");
    client.upload_group_media("g", &media).await.unwrap();
    assert_eq!(server.requests.lock().unwrap().len(), 2);
    let response = client.upload_group_media_url("g", &media).await.unwrap();
    assert!(
        response
            .raw_url
            .as_deref()
            .unwrap()
            .starts_with("https://cdn.example")
    );
    let count = server.requests.lock().unwrap().len();
    client.upload_group_media_url("g", &media).await.unwrap();
    assert_eq!(server.requests.lock().unwrap().len(), count);
    assert_eq!(count, 6);
    let before = count;
    assert!(
        client
            .upload_group_media_url(
                "g",
                &MediaUpload::from_url(MediaType::Image, "https://example.com/x.png")
            )
            .await
            .is_err()
    );
    let mut active = media.clone();
    active.srv_send_msg = true;
    assert!(client.upload_group_media_url("g", &active).await.is_err());
    assert_eq!(server.requests.lock().unwrap().len(), before);
}

fn large_media() -> (Vec<u8>, MediaUpload) {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let mut bytes = vec![b'a'; CHUNKED_UPLOAD_THRESHOLD + 37];
    bytes[BLOCK..].fill(b'b');
    let media = MediaUpload::from_base64(MediaType::Image, STANDARD.encode(&bytes))
        .with_file_name("原图.png");
    (bytes, media)
}

fn chunk_response(base: &str, request: &Request, origin: usize, numeric: bool) -> Response {
    if request.path == "/token" {
        return support::token_or_uploaded(base, request);
    }
    if request.path.ends_with("/upload_prepare") {
        let size = if numeric {
            json!(BLOCK)
        } else {
            json!(BLOCK.to_string())
        };
        return Response::json(
            200,
            json!({"upload_id":"upload", "block_size":size,
            "parts":[
                {"index":origin+1,"presigned_url":format!("{base}/part/{}?signature=private",origin+1)},
                {"index":origin,"presigned_url":format!("{base}/part/{origin}?signature=private")}
            ], "upload_config":{"retry_timeout":5,"retry_delay":0}}),
        );
    }
    if request.path.starts_with("/part/") || request.path.ends_with("/upload_part_finish") {
        return Response::json(200, json!({}))
            .with_header("ETag", "\"0123456789abcdef0123456789abcdef\"");
    }
    Response::json(
        200,
        json!({"file_info":"chunks", "file_uuid":"chunk-uuid", "ttl":300,
        "raw_url":"https://storage.example/image?signature=temporary"}),
    )
}

#[tokio::test]
async fn chunked_group_and_c2c_preserve_bytes_with_both_upstream_index_and_size_shapes() {
    use md5::{Digest, Md5};
    use sha1::Sha1;
    for (origin, numeric) in [(0, false), (1, true)] {
        let server =
            Server::new(move |base, request| chunk_response(base, request, origin, numeric)).await;
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("x-api-private", "must-not-reach-storage".parse().unwrap());
        let client = nuono_qq_sdk::QqClient::with_http_client(
            nuono_qq_sdk::QqClientConfig::new("app", "secret")
                .with_base_url(&server.base)
                .with_token_url(format!("{}/token", server.base)),
            reqwest::Client::builder()
                .default_headers(headers)
                .build()
                .unwrap(),
        );
        let (bytes, media) = large_media();
        let (result, prefix) = if origin == 0 {
            (
                client.upload_group_media("group", &media).await.unwrap(),
                "/v2/groups/group",
            )
        } else {
            (
                client.upload_c2c_media("user", &media).await.unwrap(),
                "/v2/users/user",
            )
        };
        assert_eq!(result.file_uuid.as_deref(), Some("chunk-uuid"));
        assert_eq!(result.ttl, Some(300));
        assert!(
            result
                .raw_url
                .as_deref()
                .unwrap()
                .contains("signature=temporary")
        );
        let calls = server.requests.lock().unwrap();
        let prepare = calls
            .iter()
            .find(|call| call.path.ends_with("/upload_prepare"))
            .unwrap();
        assert_eq!(prepare.path, format!("{prefix}/upload_prepare"));
        let body = prepare.json();
        assert_eq!(body["file_size"], bytes.len().to_string());
        assert_eq!(body["file_name"], "原图.png");
        assert_eq!(body["md5"], hex::encode(Md5::digest(&bytes)));
        assert_eq!(body["sha1"], hex::encode(Sha1::digest(&bytes)));
        assert_eq!(body["md5_10m"], body["md5"]);
        let puts: Vec<_> = calls.iter().filter(|call| call.method == "PUT").collect();
        assert_eq!(puts.len(), 2);
        let uploaded: Vec<u8> = puts
            .iter()
            .flat_map(|call| call.body.iter().copied())
            .collect();
        assert_eq!(uploaded.len(), bytes.len());
        assert_eq!(Md5::digest(&uploaded), Md5::digest(&bytes));
        for put in &puts {
            assert!(put.header("authorization").is_none());
            assert!(put.header("x-union-appid").is_none());
            assert!(put.header("x-api-private").is_none());
        }
        let finishes: Vec<_> = calls
            .iter()
            .filter(|call| call.path.ends_with("/upload_part_finish"))
            .collect();
        assert_eq!(finishes.len(), 2);
        for (position, finish) in finishes.iter().enumerate() {
            let body = finish.json();
            assert_eq!(finish.path, format!("{prefix}/upload_part_finish"));
            assert_eq!(body["part_index"], origin + position);
            assert_eq!(body["block_size"], puts[position].body.len());
            assert_eq!(body["md5"], hex::encode(Md5::digest(&puts[position].body)));
        }
        assert_eq!(calls.last().unwrap().path, format!("{prefix}/files"));
        assert_eq!(
            calls.last().unwrap().json(),
            json!({"upload_id":"upload", "file_name":"原图.png", "file_type":1, "srv_send_msg":false})
        );
    }
}

#[tokio::test]
async fn head_digest_uses_exact_protocol_sample_length() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use md5::{Digest, Md5};
    let sample = 10_002_432;
    let mut bytes = vec![b'a'; sample + 1234];
    bytes[sample..].fill(b'b');
    let server = Server::new(|base, request| {
        if request.path.ends_with("/upload_prepare") {
            return Response::json(200, json!({"upload_id":"id","block_size":5*1024*1024,
                "parts":(0..2).map(|index|json!({"index":index,"presigned_url":format!("{base}/part/{index}")})).collect::<Vec<_>>()}));
        }
        chunk_response(base, request, 0, true)
    }).await;
    server
        .client()
        .upload_group_media(
            "g",
            &MediaUpload::from_base64(MediaType::Image, STANDARD.encode(&bytes)),
        )
        .await
        .unwrap();
    let calls = server.requests.lock().unwrap();
    let prepare = calls
        .iter()
        .find(|call| call.path.ends_with("/upload_prepare"))
        .unwrap()
        .json();
    assert_eq!(
        prepare["md5_10m"],
        hex::encode(Md5::digest(&bytes[..sample]))
    );
    assert_ne!(prepare["md5_10m"], prepare["md5"]);
    let uploaded: Vec<u8> = calls
        .iter()
        .filter(|call| call.method == "PUT")
        .flat_map(|call| call.body.iter().copied())
        .collect();
    assert_eq!(Md5::digest(&uploaded), Md5::digest(&bytes));
}

#[tokio::test]
async fn active_send_uploads_bypass_cache_and_are_never_retried_after_failure() {
    for status in [200, 500] {
        let server = Server::new(move |base, request| {
            if request.path == "/token" {
                return support::token_or_uploaded(base, request);
            }
            Response::json(
                status,
                if status == 200 {
                    json!({"file_info":"file","ttl":300,"id":"sent"})
                } else {
                    json!({"code":40093001})
                },
            )
        })
        .await;
        let client = server.client();
        let mut media = MediaUpload::from_base64(MediaType::Image, "aGVsbG8=");
        media.srv_send_msg = true;
        for _ in 0..2 {
            let result = client.upload_group_media("g", &media).await;
            if status == 200 {
                assert_eq!(result.unwrap().id.as_deref(), Some("sent"));
            } else {
                assert!(result.is_err());
            }
        }
        assert_eq!(
            server.requests.lock().unwrap().len(),
            3,
            "each invocation has only one sending POST"
        );
    }
}

#[tokio::test]
async fn cancellation_drops_an_in_flight_put_before_confirmation_or_merge() {
    let server = Server::new(|base, request| {
        let response = chunk_response(base, request, 0, false);
        if request.method == "PUT" {
            return response.delayed(Duration::from_secs(5));
        }
        response
    })
    .await;
    let client = server.client();
    let other = client.clone();
    let task = tokio::spawn(async move { other.upload_c2c_media("u", &large_media().1).await });
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if server
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|call| call.method == "PUT")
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
    assert_eq!(server.requests.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn storage_permission_errors_are_not_retried_or_exposed_with_signed_urls() {
    let server = Server::new(|base, request| {
        if request.method == "PUT" {
            return Response::json(403, json!({}));
        }
        chunk_response(base, request, 0, true)
    })
    .await;
    let error = server
        .client()
        .upload_group_media("g", &large_media().1)
        .await
        .unwrap_err();
    assert!(!error.to_string().contains("signature=private"));
    let calls = server.requests.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls.iter().filter(|call| call.method == "PUT").count(), 1);
}

#[tokio::test]
async fn part_confirmation_retries_business_errors_without_reuploading_or_sending_messages() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let count = attempts.clone();
    let server = Server::new(move |base, request| {
        if request.path.ends_with("/upload_part_finish")
            && count.fetch_add(1, Ordering::SeqCst) == 0
        {
            return Response::json(200, json!({"code":40093001,"message":"try again"}));
        }
        chunk_response(base, request, 0, false)
    })
    .await;
    server
        .client()
        .upload_group_media("g", &large_media().1)
        .await
        .unwrap();
    let calls = server.requests.lock().unwrap();
    assert_eq!(calls.iter().filter(|call| call.method == "PUT").count(), 2);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(
        calls
            .iter()
            .filter(|call| call.path.ends_with("/files"))
            .count(),
        1
    );
    assert!(calls.iter().all(|call| !call.path.ends_with("/messages")));
}

#[tokio::test]
async fn daily_quota_stops_even_on_http_500_and_never_completes_the_upload() {
    let server = Server::new(|base, request| {
        if request.path.ends_with("/upload_part_finish") {
            return Response::json(500, json!({"code":40093002,"message":"daily quota"}));
        }
        chunk_response(base, request, 1, true)
    })
    .await;
    let error = server
        .client()
        .upload_c2c_media("u", &large_media().1)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Api(api) if api.code == Some(40093002)));
    let calls = server.requests.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|call| call.path.ends_with("/upload_part_finish"))
            .count(),
        1
    );
    assert_eq!(calls.iter().filter(|call| call.method == "PUT").count(), 1);
    assert!(calls.iter().all(|call| !call.path.ends_with("/files")));
}

#[tokio::test]
async fn malformed_plans_reject_before_storage_put_or_merge() {
    for plan in [
        json!({"upload_id":"","block_size":0,"parts":[]}),
        json!({"upload_id":"id","block_size":BLOCK,"parts":[{"index":0,"presigned_url":"https://example.com"}]}),
        json!({"upload_id":"id","block_size":BLOCK,"parts":[{"index":0,"presigned_url":"https://example.com"},{"index":0,"presigned_url":"https://example.com"}]}),
        json!({"upload_id":"id","block_size":BLOCK,"parts":[{"index":0,"presigned_url":"file:///tmp/invalid"},{"index":1,"presigned_url":"https://example.com"}]}),
        json!({"upload_id":"id","block_size":"broken","parts":[]}),
    ] {
        let server = Server::new(move |base, request| {
            if request.path.ends_with("/upload_prepare") {
                return Response::json(200, plan.clone());
            }
            support::token_or_uploaded(base, request)
        })
        .await;
        assert!(
            server
                .client()
                .upload_group_media("g", &large_media().1)
                .await
                .is_err()
        );
        let calls = server.requests.lock().unwrap();
        assert_eq!(calls.len(), 2, "only token and prepare may run");
    }
}

#[tokio::test]
async fn existing_upload_completes_without_put_when_prepare_requires_no_parts() {
    let server = Server::new(|base, request| {
        if request.path.ends_with("/upload_prepare") {
            return Response::json(
                200,
                json!({"upload_id":"existing-upload","block_size":"0","parts":[]}),
            );
        }
        support::token_or_uploaded(base, request)
    })
    .await;
    let response = server
        .client()
        .upload_group_media("g", &large_media().1)
        .await
        .unwrap();
    assert_eq!(response.file_info.as_deref(), Some("uploaded"));
    let calls = server.requests.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert!(calls.iter().all(|call| call.method != "PUT"));
    assert_eq!(calls.last().unwrap().json()["upload_id"], "existing-upload");
}

#[tokio::test]
async fn cache_is_scoped_by_client_recipient_kind_content_and_filename() {
    let server = Server::new(support::token_or_uploaded).await;
    let client = server.client();
    let first =
        MediaUpload::from_base64(MediaType::Image, "iVBORw0KGgo=").with_file_name("one.png");
    client.upload_group_media("same", &first).await.unwrap();
    let cached = client
        .clone()
        .upload_group_media("same", &first)
        .await
        .unwrap();
    assert!(cached.ttl.unwrap() < 300);
    assert_eq!(server.requests.lock().unwrap().len(), 2);
    client.upload_c2c_media("same", &first).await.unwrap();
    client.upload_group_media("other", &first).await.unwrap();
    client
        .upload_group_media("same", &first.clone().with_file_name("two.png"))
        .await
        .unwrap();
    let different =
        MediaUpload::from_base64(MediaType::Image, "aGVsbG8=").with_file_name("one.png");
    client.upload_group_media("same", &different).await.unwrap();
    let voice =
        MediaUpload::from_base64(MediaType::Voice, "iVBORw0KGgo=").with_file_name("one.png");
    client.upload_group_media("same", &voice).await.unwrap();
    server
        .client()
        .upload_group_media("same", &first)
        .await
        .unwrap();
    let calls = server.requests.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|call| call.path.ends_with("/files"))
            .count(),
        7
    );
    assert_eq!(calls.iter().filter(|call| call.path == "/token").count(), 2);
}

#[tokio::test]
async fn expired_unknown_and_zero_ttls_are_not_reused_and_urls_are_not_content_cached() {
    for ttl in [json!(2), json!(0), Value::Null] {
        let reusable = ttl == json!(2);
        let server = Server::new(move |base, request| {
            if request.path == "/token" {
                return support::token_or_uploaded(base, request);
            }
            let mut result = json!({"file_info":"file"});
            if !ttl.is_null() {
                result["ttl"] = ttl.clone();
            }
            Response::json(200, result)
        })
        .await;
        let client = server.client();
        let media = MediaUpload::from_base64(MediaType::Image, "aGVsbG8=");
        client.upload_group_media("g", &media).await.unwrap();
        client.upload_group_media("g", &media).await.unwrap();
        assert_eq!(
            server.requests.lock().unwrap().len(),
            if reusable { 2 } else { 3 }
        );
        if reusable {
            tokio::time::sleep(Duration::from_millis(2100)).await;
        }
        client.upload_group_media("g", &media).await.unwrap();
        let url = MediaUpload::from_url(MediaType::Image, "https://example.com/changing.png");
        client.upload_group_media("g", &url).await.unwrap();
        client.upload_group_media("g", &url).await.unwrap();
        assert_eq!(
            server
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|call| call.path.ends_with("/files"))
                .count(),
            if reusable { 4 } else { 5 }
        );
    }
}

#[tokio::test]
async fn invalid_sources_and_names_fail_before_token_requests() {
    let server = Server::new(support::token_or_uploaded).await;
    let client = server.client();
    for media in [
        MediaUpload::from_base64(MediaType::Image, "%%%"),
        MediaUpload::from_base64(MediaType::Image, ""),
        MediaUpload::from_base64(MediaType::Image, "aGVsbG8=").with_file_name("../secret.png"),
        MediaUpload::from_base64(
            MediaType::Image,
            "A".repeat(MAX_MEDIA_BYTES.div_ceil(3) * 4 + 4),
        ),
    ] {
        assert!(client.upload_group_media("g", &media).await.is_err());
    }
    assert!(server.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn local_sources_preserve_basename_and_reject_empty_oversized_and_directory_inputs() {
    struct TempDir(std::path::PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).expect("remove test media directory");
        }
    }
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = TempDir(
        std::env::temp_dir().join(format!("nuono-qq-media-{}-{nonce}", std::process::id())),
    );
    std::fs::create_dir(&dir.0).unwrap();
    let path = dir.0.join("原始素材.png");
    std::fs::write(&path, b"\x89PNG\r\n\x1a\n").unwrap();
    let upload = MediaUpload::from_source(MediaType::Image, &format!("file://{}", path.display()))
        .await
        .unwrap();
    assert_eq!(upload.file_name.as_deref(), Some("原始素材.png"));
    assert_eq!(upload.file_data.as_deref(), Some("iVBORw0KGgo="));
    let server = Server::new(support::token_or_uploaded).await;
    server
        .client()
        .upload_c2c_media("native-user", &upload)
        .await
        .unwrap();
    assert_eq!(
        server.requests.lock().unwrap()[1].json()["file_name"],
        "原始素材.png"
    );
    std::fs::write(&path, b"").unwrap();
    assert!(
        MediaUpload::from_source(MediaType::Image, path.to_str().unwrap())
            .await
            .is_err()
    );
    std::fs::File::create(&path)
        .unwrap()
        .set_len(MAX_MEDIA_BYTES as u64 + 1)
        .unwrap();
    assert!(
        MediaUpload::from_source(MediaType::Image, path.to_str().unwrap())
            .await
            .is_err()
    );
    assert!(
        MediaUpload::from_source(MediaType::Image, dir.0.to_str().unwrap())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn cancellation_interrupts_retry_and_prevents_further_requests_from_clones() {
    let server = Server::new(|base, request| {
        if request.path.ends_with("/upload_prepare") {
            return Response::json(200, json!({"upload_id":"id","block_size":BLOCK,
                "parts":[{"index":0,"presigned_url":format!("{base}/part/0")},{"index":1,"presigned_url":format!("{base}/part/1")}],
                "upload_config":{"retry_delay":5,"retry_timeout":30}}));
        }
        if request.path.ends_with("/upload_part_finish") { return Response::json(400, json!({"code":40093001})); }
        chunk_response(base, request, 0, false)
    }).await;
    let client = server.client();
    let worker_client = client.clone();
    let task = tokio::spawn(async move {
        worker_client
            .upload_group_media("g", &large_media().1)
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if server
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.path.ends_with("/upload_part_finish"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    client.cancel_media_uploads();
    let result = tokio::time::timeout(Duration::from_millis(200), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(Error::UploadCancelled)));
    let count = server.requests.lock().unwrap().len();
    assert!(matches!(
        client.upload_group_media("g", &large_media().1).await,
        Err(Error::UploadCancelled)
    ));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(server.requests.lock().unwrap().len(), count);
    assert!(
        server
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|call| !call.path.ends_with("/files"))
    );
}
