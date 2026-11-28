mod support;
use nuono_qq_sdk::{Error, MessageTarget, OutgoingMessage, QqMessenger, ReplyContext};
use serde_json::json;
use std::time::Duration;
use support::{Response, Server};

#[tokio::test]
async fn stream_keeps_one_reply_sequence_full_prefix_and_native_message_identity() {
    let server=Server::new(|base,request| {
        if request.path=="/token" {return support::token_or_uploaded(base,request);}
        Response::json(200,json!({"id":if request.path.ends_with("stream_messages") {"stream-id"}else{"ordinary-id"}}))
    }).await;
    let messenger = QqMessenger::new(server.client(), "app");
    let mut stream = messenger
        .open_c2c_stream("native/user", "trigger", Duration::from_millis(300))
        .unwrap();
    assert!(server.requests.lock().unwrap().is_empty());
    stream.update("你").await.unwrap();
    stream.update("你好").await.unwrap();
    stream.complete("你好！").await.unwrap();
    assert!(stream.update("你好！再来").await.is_err());
    messenger
        .send(
            &MessageTarget::C2c("native/user".into()),
            OutgoingMessage {
                text: "next".into(),
                reply: Some(ReplyContext::Message("trigger".into())),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let calls = server.requests.lock().unwrap();
    let frames: Vec<_> = calls
        .iter()
        .filter(|call| call.path.ends_with("stream_messages"))
        .collect();
    assert_eq!(frames.len(), 3);
    for (index, frame) in frames.iter().enumerate() {
        assert_eq!(frame.method, "POST");
        assert!(frame.header("authorization").is_some());
        assert_eq!(frame.path, "/v2/users/native%2Fuser/stream_messages");
        let body = frame.json();
        assert_eq!(body["msg_seq"], 1);
        assert_eq!(body["index"], index);
        assert_eq!(body["msg_id"], "trigger");
        assert_eq!(body["event_id"], "trigger");
        assert_eq!(body["input_mode"], "replace");
        assert_eq!(body["content_type"], "markdown");
        if index > 0 {
            assert_eq!(body["stream_msg_id"], "stream-id");
        }
    }
    assert_eq!(frames[2].json()["input_state"], 10);
    assert_eq!(frames[2].json()["content_raw"], "你好！");
    assert_eq!(calls.last().unwrap().json()["msg_seq"], 2);
}

#[tokio::test]
async fn invalid_options_and_rewritten_prefixes_do_not_start_another_platform_request() {
    let server = Server::new(|base, request| {
        if request.path == "/token" {
            support::token_or_uploaded(base, request)
        } else {
            Response::json(200, json!({"id":"same-id"}))
        }
    })
    .await;
    let messenger = QqMessenger::new(server.client(), "app");
    assert!(
        messenger
            .open_c2c_stream("user", "", Duration::from_millis(300))
            .is_err()
    );
    assert!(
        messenger
            .open_c2c_stream("user", "trigger", Duration::from_millis(299))
            .is_err()
    );
    assert!(server.requests.lock().unwrap().is_empty());
    let mut stream = messenger
        .open_c2c_stream("user", "trigger", Duration::from_millis(300))
        .unwrap();
    stream.update("prefix").await.unwrap();
    assert!(stream.update("new prefix").await.is_err());
    assert_eq!(server.requests.lock().unwrap().len(), 2);
    stream.complete("prefix continued").await.unwrap();
    assert_eq!(
        server.requests.lock().unwrap().last().unwrap().json()["index"],
        1
    );
}

#[tokio::test]
async fn failed_acknowledgements_seal_the_stream_without_replaying_the_post() {
    let server = Server::new(|base, request| {
        if request.path == "/token" {
            support::token_or_uploaded(base, request)
        } else {
            Response::json(429, json!({"code":50002,"message":"rate limit"}))
                .with_header("Retry-After", "1")
        }
    })
    .await;
    let messenger = QqMessenger::new(server.client(), "app");
    let mut stream = messenger
        .open_c2c_stream("user", "trigger", Duration::from_millis(300))
        .unwrap();
    assert!(stream.update("partial").await.is_err());
    assert!(stream.complete("partial answer").await.is_err());
    assert_eq!(server.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn stopping_the_client_cancels_an_in_flight_frame_and_never_completes_it() {
    let server = Server::new(|base, request| {
        if request.path == "/token" {
            support::token_or_uploaded(base, request)
        } else {
            Response::json(200, json!({"id":"stream"})).delayed(Duration::from_secs(5))
        }
    })
    .await;
    let client = server.client();
    let messenger = QqMessenger::new(client.clone(), "app");
    let mut stream = messenger
        .open_c2c_stream("user", "trigger", Duration::from_millis(300))
        .unwrap();
    let task = tokio::spawn(async move { stream.update("partial").await });
    tokio::time::timeout(Duration::from_secs(3), async {
        while server.requests.lock().unwrap().len() < 2 {
            tokio::task::yield_now().await;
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
        Err(Error::StreamCancelled)
    ));
    assert_eq!(server.requests.lock().unwrap().len(), 2);
}
