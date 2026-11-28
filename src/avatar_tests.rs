use super::*;
use nuono_app::{
    platform::normalization::{IdentityKind, IdentityRef},
    transport::RuntimeActionSink,
};
use serde_json::json;
use std::{
    io::{Read, Write},
    net::TcpListener,
    sync::{Arc, atomic::AtomicBool},
    thread::{self, JoinHandle},
};

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aY5sAAAAASUVORK5CYII=";

fn request(namespace: &str) -> UserAvatarRequest {
    UserAvatarRequest {
        identity: IdentityRef::new(
            Platform::QqOfficial,
            IdentityKind::User,
            IdentityScheme::OpenId,
            "member-A",
            Some(namespace),
        )
        .unwrap(),
        size: 256,
        max_bytes: 1024,
        source_hint: None,
    }
}

fn server(status: &str, headers: &str, body: &[u8]) -> (Url, JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let base = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let mut reply = format!("HTTP/1.1 {status}\r\nConnection: close\r\n{headers}\r\n").into_bytes();
    reply.extend_from_slice(body);
    let task = thread::spawn(move || {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "mock request did not arrive"
                    );
                    thread::sleep(Duration::from_millis(2));
                }
                Err(error) => panic!("mock accept failed: {error}"),
            }
        };
        stream.set_nonblocking(false).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            stream.read_exact(&mut byte).unwrap();
            request.push(byte[0]);
            assert!(request.len() <= 16 * 1024);
        }
        let _ = stream.write_all(&reply);
        String::from_utf8(request).unwrap()
    });
    (base, task)
}

#[tokio::test]
async fn legacy_discovery_preserves_group_and_c2c_native_identity_without_hint() {
    let png = STANDARD.decode(PNG).unwrap();
    for namespace in ["app-A", "app-A/groups/group-A", "app-A/groups/group-B"] {
        let request = request(namespace);
        let source = validated_source(&request, "app-A").unwrap();
        assert_eq!(
            source.as_str(),
            "https://q.qlogo.cn/qqapp/app-A/member-A/640"
        );
        assert_eq!(request.identity.namespace().unwrap().as_str(), namespace);
        let (mut local, task) = server(
            "200 OK",
            &format!("Content-Length: {}\r\n", png.len()),
            &png,
        );
        local.set_path(source.path());
        let result = download(local, request.max_bytes).await.unwrap();
        match result {
            UserAvatarResponse::Available { base64, version } => {
                assert_eq!(STANDARD.decode(base64).unwrap(), png);
                assert_eq!(
                    version.as_deref(),
                    Some("d4319d0e09098dcfe00710d154cdd7c679e751aa7407abcc91bf3529f295e0c2")
                );
            }
            _ => panic!("expected available avatar"),
        }
        let wire = task.join().unwrap();
        assert!(wire.starts_with("GET /qqapp/app-A/member-A/640 HTTP/1.1"));
        assert!(!wire.to_ascii_lowercase().contains("authorization:"));
    }
    let mut request = request("app-A");
    request.size = 80;
    assert_eq!(
        validated_source(&request, "app-A").unwrap().path(),
        "/qqapp/app-A/member-A/100"
    );
}

#[tokio::test]
async fn action_uses_real_client_app_id_and_rejects_cross_application_or_unknown_scope() {
    let client = crate::QqClient::new(
        crate::QqClientConfig::new("real-app", "synthetic-secret")
            .with_base_url("http://127.0.0.1:1")
            .with_token_url("http://127.0.0.1:1/token"),
    );
    // 故意给 `QqActionSink::new` 的 `app_id` 参数传入与 `client.config().app_id` 不同的值，以验证头像读取严格以客户端真实配置的 `app_id` 为准。
    let sink = crate::QqActionSink::new(
        client,
        "wrong-messenger-app".into(),
        Arc::new(AtomicBool::new(true)),
    );
    for namespace in [
        "wrong-messenger-app",
        "wrong-messenger-app/groups/group-A",
        "real-app/groups/",
        "real-app/guilds/guild-A",
        "real-app/groups/group-A/nested",
    ] {
        let result = sink
            .call_action(json!({"action":"read_user_avatar","params":request(namespace)}))
            .await;
        let error = result.err().unwrap().to_string();
        assert!(error.contains("作用域"));
        assert!(!error.contains("synthetic-secret"));
    }
    let mut request = request("real-app/groups/group-A");
    request.source_hint = Some("https://q.qlogo.cn/qqapp/wrong-messenger-app/member-A/640".into());
    let error = sink
        .call_action(json!({"action":"read_user_avatar","params":request}))
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("来源"));
}

#[test]
fn hints_are_bound_to_exact_app_user_origin_and_full_group_namespace() {
    let mut valid = request("app-A/groups/group-A");
    valid.source_hint = Some("https://q.qlogo.cn/qqapp/app-A/member-A/100".into());
    assert_eq!(
        validated_source(&valid, "app-A").unwrap().path(),
        "/qqapp/app-A/member-A/100"
    );
    for hint in [
        "https://q.qlogo.cn.evil.invalid/qqapp/app-A/member-A/640",
        "http://q.qlogo.cn/qqapp/app-A/member-A/640",
        "https://q.qlogo.cn:444/qqapp/app-A/member-A/640",
        "https://secret@q.qlogo.cn/qqapp/app-A/member-A/640",
        "https://q.qlogo.cn/qqapp/other-app/member-A/640",
        "https://q.qlogo.cn/qqapp/app-A/member-B/640",
        "https://q.qlogo.cn/qqapp/app-A/member-A/640?token=secret",
        "https://q.qlogo.cn/qqapp/app-A/member-A/640#fragment",
        "https://127.0.0.1/private",
    ] {
        let mut invalid = valid.clone();
        invalid.source_hint = Some(hint.into());
        assert!(validated_source(&invalid, "app-A").is_err());
    }
    assert!(
        IdentityRef::new(
            Platform::QqOfficial,
            IdentityKind::User,
            IdentityScheme::OpenId,
            "member-A",
            None::<String>,
        )
        .is_err()
    );
    let mut invalid = valid.clone();
    invalid.identity = IdentityRef::new(
        Platform::QqOfficial,
        IdentityKind::User,
        IdentityScheme::Native,
        "member-A",
        Some("app-A/groups/group-A"),
    )
    .unwrap();
    assert!(validated_source(&invalid, "app-A").is_err());
    invalid = valid;
    invalid.identity = IdentityRef::new(
        Platform::OneBot,
        IdentityKind::User,
        IdentityScheme::Native,
        "member-A",
        None::<String>,
    )
    .unwrap();
    assert!(validated_source(&invalid, "app-A").is_err());
}

#[tokio::test]
async fn download_rejects_redirect_and_both_size_encodings_without_echoing_remote_secrets() {
    for (status, headers, body, expected) in [
        (
            "302 Found",
            "Location: http://127.0.0.1:1/secret\r\nContent-Length: 0\r\n",
            b"".as_slice(),
            "HTTP 302",
        ),
        (
            "403 Forbidden",
            "Content-Length: 6\r\n",
            b"secret".as_slice(),
            "HTTP 403",
        ),
        (
            "200 OK",
            "Content-Length: 2000\r\n",
            b"".as_slice(),
            "大小限制",
        ),
        (
            "200 OK",
            "Transfer-Encoding: chunked\r\n",
            b"8\r\n12345678\r\n8\r\nabcdefgh\r\n0\r\n\r\n".as_slice(),
            "大小限制",
        ),
    ] {
        let (url, task) = server(status, headers, body);
        let error = download(url.clone(), 12).await.err().unwrap().to_string();
        assert!(error.contains(expected));
        assert!(!error.contains("secret"));
        assert!(!error.contains(url.as_str()));
        assert!(
            !task
                .join()
                .unwrap()
                .to_ascii_lowercase()
                .contains("authorization:")
        );
    }
}
