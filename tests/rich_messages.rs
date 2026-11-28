mod rich_support;
use nuono_adapter_qq::{QqActionSink, QqClient, QqClientConfig};
use nuono_app::{
    rich_message::{ButtonOne, ButtonStyle},
    transport::RuntimeActionSink,
};
use rich_support::{Server, json as reply, response};
use serde_json::{Value, json};
use std::sync::{Arc, atomic::AtomicBool};

fn token() -> Vec<u8> {
    reply(json!({"access_token":"access","expires_in":7200}))
}
fn sink(server: &Server) -> QqActionSink {
    QqActionSink::new(
        QqClient::new(
            QqClientConfig::new("app", "secret")
                .with_base_url(&server.base)
                .with_token_url(format!("{}/token", server.base)),
        ),
        "app".into(),
        Arc::new(AtomicBool::new(true)),
    )
}
fn message() -> Value {
    let mut callback = ButtonOne::command("继续", "must-not-send-as-command")
        .with_style(ButtonStyle::Blue)
        .with_pressed_text("已选择");
    callback.token = Some("host-opaque-token".into());
    json!([
        {"type":"markdown","data":{"content":"**QQ**"}},
        {"type":"buttons","data":{"buttons":[[
            callback, ButtonOne::jump("官网", "https://example.org/")
        ]]}}
    ])
}

#[tokio::test]
async fn native_markdown_callback_keyboard_and_ack_use_qq_contract() {
    let server = Server::new(vec![
        token(),
        reply(json!({"id":"message"})),
        response(204, b""),
    ]);
    let sink = sink(&server);
    let receipt = sink
        .call_action(json!({"action":"send_group_msg","params":{
            "group_openid":"000-group","message_id":"native-source","message":message()
        }}))
        .await
        .unwrap();
    assert_eq!(receipt["message_ids"], json!(["message"]));
    sink.call_action(json!({"action":"ack_interaction","params":{
        "interaction_id":"native-click","interaction_context":{}
    }}))
    .await
    .unwrap();
    let calls = server.requests.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert!(
        calls[1]
            .headers
            .starts_with("POST /v2/groups/000-group/messages ")
    );
    assert_eq!(calls[1].header("authorization"), Some("QQBot access"));
    let body: Value = serde_json::from_slice(&calls[1].body).unwrap();
    assert_eq!(body["msg_type"], 2);
    assert_eq!(body["msg_id"], "native-source");
    assert_eq!(body["msg_seq"], 1);
    assert_eq!(body["markdown"], json!({"content":"**QQ**"}));
    let buttons = &body["keyboard"]["content"]["rows"][0]["buttons"];
    assert_eq!(buttons[0]["action"]["type"], 1);
    assert_eq!(buttons[0]["action"]["data"], "host-opaque-token");
    assert_eq!(
        buttons[0]["render_data"],
        json!({"label":"继续","visited_label":"已选择","style":1})
    );
    assert_eq!(buttons[1]["action"]["type"], 0);
    assert_eq!(buttons[1]["action"]["data"], "https://example.org/");
    assert!(!String::from_utf8_lossy(&calls[1].body).contains("must-not-send-as-command"));
    assert!(
        calls[2]
            .headers
            .starts_with("PUT /interactions/native-click ")
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&calls[2].body).unwrap(),
        json!({"code":0})
    );
}

#[tokio::test]
async fn template_markdown_parameters_and_approved_static_keyboard_are_preserved() {
    let server = Server::new(vec![token(), reply(json!({"id":"message"}))]);
    sink(&server)
        .call_action(json!({"action":"send_private_msg","params":{
            "user_id":"000-user","message":[
                {"type":"template_markdown","data":{"template_id":"md-template",
                    "params":{"title":"标题","lines":["一","二"]},"fallback":"备用文字"}},
                {"type":"keyboard","data":{"id":"approved-keyboard"}}
            ]
        }}))
        .await
        .unwrap();
    let calls = server.requests.lock().unwrap();
    assert!(
        calls[1]
            .headers
            .starts_with("POST /v2/users/000-user/messages ")
    );
    let body: Value = serde_json::from_slice(&calls[1].body).unwrap();
    assert_eq!(body["markdown"]["custom_template_id"], "md-template");
    let params = body["markdown"]["params"].as_array().unwrap();
    assert!(params.contains(&json!({"key":"title","values":["标题"]})));
    assert!(params.contains(&json!({"key":"lines","values":["一","二"]})));
    assert_eq!(body["keyboard"], json!({"id":"approved-keyboard"}));
}

#[tokio::test]
async fn invalid_rich_messages_reject_before_token_fetch_and_http_errors_do_not_fallback() {
    let server = Server::new(vec![]);
    let sink = sink(&server);
    let mut missing_token = message();
    missing_token[1]["data"]["buttons"][0][0]
        .as_object_mut()
        .unwrap()
        .remove("token");
    let mut mixed = message();
    mixed
        .as_array_mut()
        .unwrap()
        .push(json!({"type":"image","data":{"file":"unused"}}));
    let mut conflicting_keyboard = message();
    conflicting_keyboard
        .as_array_mut()
        .unwrap()
        .push(json!({"type":"keyboard","data":{"id":"approved"}}));
    for message in [missing_token, mixed, conflicting_keyboard] {
        assert!(
            sink.call_action(json!({"action":"send_group_msg","params":{
                "group_openid":"000-group","message":message
            }}))
            .await
            .is_err()
        );
    }
    assert!(server.requests.lock().unwrap().is_empty());
    let server = Server::new(vec![token(), response(400, b"invalid markdown")]);
    assert!(
        self::sink(&server)
            .call_action(json!({"action":"send_group_msg",
        "params":{"group_openid":"000-group","message":message()}}))
            .await
            .is_err()
    );
    assert_eq!(server.requests.lock().unwrap().len(), 2);
}
