mod rich_support;

use nuono_adapter_qq::{QqActionSink, QqClient, QqClientConfig};
use nuono_app::transport::RuntimeActionSink;
use rich_support::{Server, json as reply};
use serde_json::{Value, json};
use std::sync::{Arc, atomic::AtomicBool};

#[tokio::test]
async fn named_media_reuses_uploads_but_each_reply_keeps_its_native_identity_and_sequence() {
    for (action, field, target, scope) in [
        ("send_group_msg", "group_openid", "native-group", "groups"),
        ("send_private_msg", "user_id", "native-user", "users"),
    ] {
        let server = Server::new(vec![
            reply(json!({"access_token":"access","expires_in":7200})),
            reply(json!({"file_info":"media-id","file_uuid":"uuid","ttl":300})),
            reply(json!({"id":"first"})),
            reply(json!({"id":"second"})),
        ]);
        let sink = QqActionSink::new(
            QqClient::new(
                QqClientConfig::new("app", "secret")
                    .with_base_url(&server.base)
                    .with_token_url(format!("{}/token", server.base)),
            ),
            "app".into(),
            Arc::new(AtomicBool::new(true)),
        );
        let mut params = json!({"message_id":"trigger", "message":[
            {"type":"text","data":{"text":"配图"}},
            {"type":"image","data":{"file":"base64://iVBORw0KGgo=","name":"测试图.png"}}
        ]});
        params[field] = json!(target);
        for id in ["first", "second"] {
            let receipt = sink
                .call_action(json!({"action":action,"params":params}))
                .await
                .unwrap();
            assert_eq!(receipt["message_ids"], json!([id]));
        }
        let calls = server.requests.lock().unwrap();
        assert_eq!(calls.len(), 4, "two replies share exactly one upload");
        assert_eq!(calls[1].header("authorization"), Some("QQBot access"));
        assert!(
            calls[1]
                .headers
                .starts_with(&format!("POST /v2/{scope}/{target}/files "))
        );
        let body: Value = serde_json::from_slice(&calls[1].body).unwrap();
        assert_eq!(body["file_name"], "测试图.png");
        assert_eq!(body["srv_send_msg"], false);
        for (sequence, call) in calls[2..].iter().enumerate() {
            assert!(
                call.headers
                    .starts_with(&format!("POST /v2/{scope}/{target}/messages "))
            );
            let body: Value = serde_json::from_slice(&call.body).unwrap();
            assert_eq!(body["msg_id"], "trigger");
            assert_eq!(body["msg_seq"], sequence + 1);
            assert_eq!(body["media"]["file_info"], "media-id");
            assert_eq!(body["content"], "配图");
        }
    }
}
