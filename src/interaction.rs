//! 已校验应用归属的 QQ 按钮回调事件转换（在宿主解析交互令牌前统一封装为 `interaction` 通知事件）。
use crate::{
    QqAdapter,
    types::{GatewayPayload, OP_DISPATCH},
};
use nuono_app::platform::{UnifiedEvent, UnifiedNotice};
use serde_json::{Value, json};

fn text<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value
        .get(key)?
        .as_str()
        .filter(|value| !value.trim().is_empty())
}

impl QqAdapter {
    pub(crate) fn convert_interaction(&self, payload: &GatewayPayload) -> Option<UnifiedEvent> {
        if payload.op != OP_DISPATCH || payload.t.as_deref() != Some("INTERACTION_CREATE") {
            return None;
        }
        let native = payload.d.as_ref()?;
        if native.get("type").and_then(Value::as_u64) != Some(11)
            || text(native, "application_id") != Some(self.app_id())
        {
            return None;
        }
        let resolved = native.get("data")?.get("resolved")?;
        let token = text(resolved, "button_data")?;
        let interaction_id = text(native, "id")?;
        let mut raw = json!({
            "post_type":"interaction", "platform":"qq", "self_id":self.app_id(),
            "interaction_id":interaction_id, "interaction_token":token,
            "event_id":payload.id.as_deref().unwrap_or(interaction_id),
            "interaction_context":{}, "native_raw":native,
        });
        if let Some(message_id) = text(resolved, "message_id") {
            raw["message_id"] = json!(message_id);
        }
        let scene = text(native, "scene").or_else(|| match native["chat_type"].as_u64() {
            Some(0) => Some("guild"),
            Some(1) => Some("group"),
            Some(2) => Some("c2c"),
            _ => None,
        })?;
        match scene {
            "group" => {
                raw["message_type"] = json!("group");
                raw["user_id"] = json!(text(native, "group_member_openid")?);
                raw["group_id"] = json!(text(native, "group_openid")?);
            }
            "c2c" => {
                raw["message_type"] = json!("private");
                raw["user_id"] = json!(text(native, "user_openid")?);
            }
            "guild" => {
                raw["message_type"] = json!("channel");
                raw["user_id"] = json!(text(resolved, "user_id")?);
                raw["channel_id"] = json!(text(native, "channel_id")?);
                raw["guild_id"] = json!(text(native, "guild_id")?);
            }
            _ => return None,
        }
        Some(UnifiedEvent::Notice(UnifiedNotice {
            self_id: self.compatibility_self_id(),
            notice_type: "interaction".into(),
            sub_type: "button".into(),
            raw,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_click_keeps_openids_and_does_not_become_message_text() {
        let adapter = QqAdapter::new("app", "secret");
        let native = json!({"application_id":"app","id":"click-id","type":11,"scene":"group",
            "group_openid":"000-group","group_member_openid":"000-user",
            "data":{"resolved":{"button_data":"opaque-token","button_id":"button"}}});
        let mut payload = GatewayPayload {
            id: Some("event-id".into()),
            op: OP_DISPATCH,
            d: Some(native.clone()),
            s: None,
            t: Some("INTERACTION_CREATE".into()),
        };
        let UnifiedEvent::Notice(event) = adapter.convert_payload(&payload).unwrap() else {
            panic!("interaction is a notice container")
        };
        assert_eq!(event.raw["post_type"], "interaction");
        assert_eq!(event.raw["user_id"], "000-user");
        assert_eq!(event.raw["group_id"], "000-group");
        assert_eq!(event.raw["interaction_id"], "click-id");
        assert_eq!(event.raw["interaction_token"], "opaque-token");
        assert_eq!(event.raw["native_raw"], native);
        assert!(event.raw.get("raw_message").is_none());
        payload.d.as_mut().unwrap()["application_id"] = json!("another-app");
        assert!(adapter.convert_payload(&payload).is_none());
    }
}
