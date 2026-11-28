#[path = "../crates/qq-sdk/tests/support/mod.rs"]
mod support;
use nuono_adapter_qq::{QqActionSink, QqClient};
use nuono_app::{
    platform::normalization::{
        ConversationRef, DeliveryTarget, IdentityKind, IdentityRef, IdentityScheme, Platform,
    },
    transport::RuntimeActionSink,
};
use serde_json::{Value, json};
use std::sync::{Arc, atomic::AtomicBool};
use support::{Response, Server};

fn target(app: &str, group: bool) -> DeliveryTarget {
    let identity = IdentityRef::new(
        Platform::QqOfficial,
        if group {
            IdentityKind::Group
        } else {
            IdentityKind::User
        },
        IdentityScheme::OpenId,
        "native-id",
        Some(app),
    )
    .unwrap();
    DeliveryTarget::Conversation {
        conversation: if group {
            ConversationRef::Group { group: identity }
        } else {
            ConversationRef::Direct {
                participant: identity,
                conversation: None,
            }
        },
    }
}
fn sink(client: QqClient) -> QqActionSink {
    QqActionSink::new(client, "app".into(), Arc::new(AtomicBool::new(true)))
}
fn action(operation: &str) -> Value {
    json!({"action":"text_stream","params":{"protocol":1,"operation":operation,"stream_id":"0123456789abcdef0123456789abcdef","target":target("app",false),"message_id":"trigger","interval_ms":300,"content":"answer"}})
}

#[tokio::test]
async fn raw_stream_handle_negotiation_has_no_send_effect_and_preserves_native_scope() {
    let server = Server::new(|base, request| {
        if request.path == "/token" {
            support::token_or_uploaded(base, request)
        } else {
            Response::json(200, json!({"id":"native-stream-id"}))
        }
    })
    .await;
    let sink = sink(server.client());
    assert_eq!(
        sink.call_action(action("open")).await.unwrap()["protocol"],
        1
    );
    assert!(server.requests.lock().unwrap().is_empty());
    sink.clone().call_action(action("update")).await.unwrap();
    sink.call_action(action("complete")).await.unwrap();
    assert!(sink.call_action(action("update")).await.is_err());
    let calls = server.requests.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[1].path, "/v2/users/native-id/stream_messages");
    assert_eq!(calls[1].method, "POST");
    assert!(calls[1].header("authorization").is_some());
    assert_eq!(calls[2].json()["msg_seq"], calls[1].json()["msg_seq"]);
    assert_eq!(calls[2].json()["index"], 1);
    assert_eq!(calls[2].json()["input_state"], 10);
}
#[tokio::test]
async fn wrong_application_groups_and_unknown_handles_fail_before_platform_io() {
    let server = Server::new(support::token_or_uploaded).await;
    let sink = sink(server.client());
    for target in [target("other-app", false), target("app", true)] {
        let mut value = action("open");
        value["params"]["target"] = serde_json::to_value(target).unwrap();
        assert!(sink.call_action(value).await.is_err());
    }
    assert!(sink.call_action(action("update")).await.is_err());
    sink.call_action(action("cancel")).await.unwrap();
    assert!(server.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_rejected_frame_prevents_later_writes_and_explicit_cancel_releases_the_handle() {
    let server = Server::new(|base, request| {
        if request.path == "/token" {
            support::token_or_uploaded(base, request)
        } else {
            Response::json(429, json!({"code":50002,"message":"rate limit"}))
                .with_header("Retry-After", "1")
                .delayed(std::time::Duration::from_millis(5))
        }
    })
    .await;
    let sink = sink(server.client());
    sink.call_action(action("open")).await.unwrap();
    assert!(sink.call_action(action("update")).await.is_err());
    assert!(sink.call_action(action("complete")).await.is_err());
    sink.call_action(action("cancel")).await.unwrap();
    sink.call_action(action("open")).await.unwrap();
    assert_eq!(server.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn cancelling_a_handle_interrupts_an_in_flight_update_without_a_done_frame() {
    use std::time::Duration;
    let server = Server::new(|base, request| {
        if request.path == "/token" {
            support::token_or_uploaded(base, request)
        } else {
            Response::json(200, json!({"id":"native-stream-id"})).delayed(Duration::from_secs(5))
        }
    })
    .await;
    let sink = sink(server.client());
    sink.call_action(action("open")).await.unwrap();
    let sender = sink.clone();
    let task = tokio::spawn(async move { sender.call_action(action("update")).await });
    tokio::time::timeout(Duration::from_secs(3), async {
        while server.requests.lock().unwrap().len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    sink.call_action(action("cancel")).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(200), task)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert_eq!(server.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn stopped_instance_rejects_streams_and_late_status_replies_without_http() {
    let server = Server::new(support::token_or_uploaded).await;
    let client = server.client();
    let sink = sink(client.clone());
    sink.call_action(action("open")).await.unwrap();
    client.cancel_media_uploads();
    assert!(sink.call_action(action("update")).await.is_err());
    assert!(sink.call_action(json!({"action":"send_private_msg","params":{"user_id":"native-id","message":"late failure notice"}})).await.is_err());
    sink.call_action(action("cancel")).await.unwrap();
    assert!(server.requests.lock().unwrap().is_empty());
}
