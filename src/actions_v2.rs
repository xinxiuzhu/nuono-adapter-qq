//! QQ 官方 Bot API v2 扩展动作路由（用户/群信息、成员管理、禁言、入群审批、菜单与指令面板、输入态与图文卡片）。

use chrono::{Duration, SecondsFormat, Utc};
use nuono_error::{NuonoError, Result as NuonoResult};
use serde_json::{Value, json};

use crate::{MessageRequest, MessageTarget, QqClient, QqMessenger, ReplyContext};

/// 官 Q 单次群成员禁言最长 30 天（秒）。
const MAX_MUTE_SECONDS: i64 = 30 * 24 * 60 * 60;

fn string_param(params: &Value, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| {
        params.get(*key).and_then(Value::as_str).and_then(|value| {
            let trimmed = value.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_owned())
        })
    })
}

fn required_string(params: &Value, keys: &[&str], label: &str) -> NuonoResult<String> {
    string_param(params, keys).ok_or_else(|| NuonoError::Validation(format!("QQ 动作缺少 {label}")))
}

fn optional_u32(params: &Value, key: &str) -> Option<u32> {
    params
        .get(key)
        .and_then(Value::as_u64)
        .and_then(|value| u32::try_from(value).ok())
}

fn string_list_param(params: &Value, list_key: &str, single_keys: &[&str]) -> Vec<String> {
    if let Some(items) = params.get(list_key).and_then(Value::as_array) {
        let parsed = items
            .iter()
            .filter_map(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
            .collect::<Vec<_>>();
        if !parsed.is_empty() {
            return parsed;
        }
    }
    string_param(params, single_keys).into_iter().collect()
}

fn map_sdk_err(error: crate::Error) -> NuonoError {
    NuonoError::Platform(error.to_string())
}

/// 构造群成员禁言请求体（将 Nuono/OneBot 风格的 `duration` 秒数转换为官 Q `restrict_chat_setting` 负载）。
pub(crate) fn build_member_mute_body(
    member_openid: &str,
    duration_seconds: i64,
    now: chrono::DateTime<Utc>,
) -> Value {
    if duration_seconds <= 0 {
        json!({
            "members": [{
                "op": "del",
                "member_openid": member_openid,
                "mute_expire_at": ""
            }]
        })
    } else {
        let clamped = duration_seconds.min(MAX_MUTE_SECONDS);
        let expire_at =
            (now + Duration::seconds(clamped)).to_rfc3339_opts(SecondsFormat::Secs, true);
        json!({
            "members": [{
                "op": "add",
                "member_openid": member_openid,
                "mute_expire_at": expire_at
            }]
        })
    }
}

/// 构造入群申请审批请求体（同时兼容标准 `approve`/`flag`/`reason` 与官 Q 原生 `op`/`join_request_id`/`reject_reason`）。
pub(crate) fn build_join_approval_body(params: &Value) -> NuonoResult<Value> {
    let op = match string_param(params, &["op"]).as_deref() {
        Some("approve") => "approve",
        Some("decline" | "reject") => "decline",
        Some(other) => {
            return Err(NuonoError::Validation(format!(
                "入群审批 op 仅支持 approve 或 decline，收到 {other}"
            )));
        }
        None => match params.get("approve").and_then(Value::as_bool) {
            Some(true) => "approve",
            Some(false) => "decline",
            None => {
                return Err(NuonoError::Validation(
                    "入群审批缺少 op（approve/decline）或 approve 布尔值".into(),
                ));
            }
        },
    };
    let mut body = serde_json::Map::new();
    body.insert("op".into(), Value::String(op.to_owned()));
    if let Some(request_id) = string_param(params, &["join_request_id", "flag"]) {
        body.insert("join_request_id".into(), Value::String(request_id));
    }
    if op == "decline" {
        if let Some(reason) = string_param(params, &["reject_reason", "reason"]) {
            body.insert("reject_reason".into(), Value::String(reason));
        }
        if let Some(blacklist) = params
            .get("add_to_member_blacklist")
            .and_then(Value::as_bool)
        {
            body.insert("add_to_member_blacklist".into(), Value::Bool(blacklist));
        }
    }
    Ok(Value::Object(body))
}

/// 执行 QQ 官方 API v2 扩展动作；若动作名不属于本模块范围则返回 `None`。
pub(crate) async fn execute_v2_action(
    name: &str,
    params: &Value,
    messenger: &QqMessenger,
    reply: Option<&ReplyContext>,
) -> Option<NuonoResult<Value>> {
    let client = messenger.client();
    let result = match name {
        // 用户与群基础信息、分享链接
        "get_stranger_info" | "qq_get_user_info" => handle_user_info(client, params).await,
        "qq_generate_url_link" => {
            let callback = string_param(params, &["callback_data"]);
            client
                .generate_url_link(callback.as_deref())
                .await
                .map_err(map_sdk_err)
        }
        "get_group_info" | "qq_get_group_info" => handle_group_info(client, params).await,
        "qq_get_group_bot_state" => handle_group_bot_state(client, params).await,

        // 群成员管理与黑名单
        "get_group_member_list" | "qq_get_group_members" => {
            handle_group_members(client, params).await
        }
        "get_group_member_info" | "qq_get_group_member_info" => {
            handle_group_member_info(client, params).await
        }
        "set_group_kick" | "qq_batch_remove_members" => handle_group_kick(client, params).await,
        "qq_get_group_blacklist" => handle_get_group_blacklist(client, params).await,
        "qq_set_group_blacklist" => handle_set_group_blacklist(client, params).await,

        // 群禁言管理
        "qq_get_group_mute_setting" => handle_get_group_mute_setting(client, params).await,
        "set_group_ban" | "qq_set_group_mute_setting" => {
            handle_set_group_mute(client, name, params).await
        }

        // 入群申请与自动审批策略
        "qq_get_group_join_requests" => handle_get_group_join_requests(client, params).await,
        "set_group_add_request" | "qq_approve_group_join_request" => {
            handle_approve_group_join_request(client, params).await
        }
        "qq_list_join_strategies" => {
            let cursor = string_param(params, &["cursor"]);
            let limit = optional_u32(params, "limit");
            client
                .list_join_approval_strategies(cursor.as_deref(), limit)
                .await
                .map_err(map_sdk_err)
        }
        "qq_create_join_strategy" => client
            .create_join_approval_strategy(params.clone())
            .await
            .map_err(map_sdk_err),
        "qq_update_join_strategy" => handle_update_join_strategy(client, params).await,
        "qq_delete_join_strategy" => handle_delete_join_strategy(client, params).await,
        "qq_execute_join_strategy" => handle_execute_join_strategy(client, params).await,
        "qq_update_join_strategy_whitelist" => {
            handle_update_join_strategy_whitelist(client, params).await
        }

        // 全局自定义菜单与指令面板
        "qq_get_menu" => client.get_menu().await.map_err(map_sdk_err),
        "qq_set_menu" => {
            let body = if params.get("menu").is_some() {
                params.clone()
            } else {
                json!({"menu": params})
            };
            client.update_menu(body).await.map_err(map_sdk_err)
        }
        "qq_list_panels" => handle_list_panels(client, params).await,
        "qq_create_panel" => client
            .create_panel(params.clone())
            .await
            .map_err(map_sdk_err),
        "qq_get_panel" => handle_panel_by_id(client, params, PanelOp::Get).await,
        "qq_update_panel" => handle_panel_by_id(client, params, PanelOp::Update).await,
        "qq_delete_panel" => handle_panel_by_id(client, params, PanelOp::Delete).await,
        "qq_update_panel_target" => handle_panel_by_id(client, params, PanelOp::UpdateTarget).await,

        // 单聊输入中状态（msg_type=6）与图文卡片（msg_type=8）
        "qq_send_input_notify" => handle_send_input_notify(messenger, params, reply).await,
        "qq_send_card" => handle_send_card(messenger, params, reply).await,

        _ => return None,
    };
    Some(result)
}

async fn handle_user_info(client: &QqClient, params: &Value) -> NuonoResult<Value> {
    let user_openid =
        required_string(params, &["user_openid", "openid", "user_id"], "user_openid")?;
    client.user_info(&user_openid).await.map_err(map_sdk_err)
}

async fn handle_group_info(client: &QqClient, params: &Value) -> NuonoResult<Value> {
    let group_openid = required_string(params, &["group_openid", "group_id"], "group_openid")?;
    client.group_info(&group_openid).await.map_err(map_sdk_err)
}

async fn handle_group_bot_state(client: &QqClient, params: &Value) -> NuonoResult<Value> {
    let group_openid = required_string(params, &["group_openid", "group_id"], "group_openid")?;
    client
        .group_bot_state(&group_openid)
        .await
        .map_err(map_sdk_err)
}

async fn handle_group_members(client: &QqClient, params: &Value) -> NuonoResult<Value> {
    let group_openid = required_string(params, &["group_openid", "group_id"], "group_openid")?;
    let cursor = string_param(params, &["cursor"]);
    client
        .group_members(&group_openid, cursor.as_deref())
        .await
        .map_err(map_sdk_err)
}

async fn handle_group_member_info(client: &QqClient, params: &Value) -> NuonoResult<Value> {
    let group_openid = required_string(params, &["group_openid", "group_id"], "group_openid")?;
    let member_openid = required_string(
        params,
        &["member_openid", "user_openid", "openid", "user_id"],
        "member_openid",
    )?;
    client
        .group_member_info(&group_openid, &member_openid)
        .await
        .map_err(map_sdk_err)
}

async fn handle_group_kick(client: &QqClient, params: &Value) -> NuonoResult<Value> {
    let group_openid = required_string(params, &["group_openid", "group_id"], "group_openid")?;
    let member_openids = string_list_param(
        params,
        "member_openids",
        &["member_openid", "user_openid", "openid", "user_id"],
    );
    if member_openids.is_empty() {
        return Err(NuonoError::Validation(
            "QQ 移出群成员缺少 member_openid 或 member_openids".into(),
        ));
    }
    let result = client
        .batch_remove_group_members(&group_openid, &member_openids)
        .await
        .map_err(map_sdk_err)?;
    if params
        .get("reject_add_request")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        let _ = client
            .update_group_member_blacklist(&group_openid, "add", &member_openids)
            .await
            .map_err(map_sdk_err)?;
    }
    Ok(result)
}

async fn handle_get_group_blacklist(client: &QqClient, params: &Value) -> NuonoResult<Value> {
    let group_openid = required_string(params, &["group_openid", "group_id"], "group_openid")?;
    let cursor = string_param(params, &["cursor"]);
    let limit = optional_u32(params, "limit");
    client
        .group_member_blacklist(&group_openid, cursor.as_deref(), limit)
        .await
        .map_err(map_sdk_err)
}

async fn handle_set_group_blacklist(client: &QqClient, params: &Value) -> NuonoResult<Value> {
    let group_openid = required_string(params, &["group_openid", "group_id"], "group_openid")?;
    let op = required_string(params, &["op"], "op")?;
    let member_openids = string_list_param(
        params,
        "member_openids",
        &["member_openid", "user_openid", "openid", "user_id"],
    );
    client
        .update_group_member_blacklist(&group_openid, &op, &member_openids)
        .await
        .map_err(map_sdk_err)
}

async fn handle_get_group_mute_setting(client: &QqClient, params: &Value) -> NuonoResult<Value> {
    let group_openid = required_string(params, &["group_openid", "group_id"], "group_openid")?;
    client
        .group_restrict_chat_setting(&group_openid)
        .await
        .map_err(map_sdk_err)
}

async fn handle_set_group_mute(
    client: &QqClient,
    name: &str,
    params: &Value,
) -> NuonoResult<Value> {
    let group_openid = required_string(params, &["group_openid", "group_id"], "group_openid")?;
    let body = if name == "qq_set_group_mute_setting" && params.get("members").is_some() {
        json!({"members": params["members"]})
    } else {
        let member_openid = required_string(
            params,
            &["member_openid", "user_openid", "openid", "user_id"],
            "member_openid",
        )?;
        let duration = params
            .get("duration")
            .and_then(Value::as_i64)
            .unwrap_or(600);
        build_member_mute_body(&member_openid, duration, Utc::now())
    };
    client
        .set_group_restrict_chat_setting(&group_openid, body)
        .await
        .map_err(map_sdk_err)
}

async fn handle_get_group_join_requests(client: &QqClient, params: &Value) -> NuonoResult<Value> {
    let group_openid = required_string(params, &["group_openid", "group_id"], "group_openid")?;
    let cursor = string_param(params, &["cursor"]);
    let limit = optional_u32(params, "limit");
    client
        .group_join_requests(&group_openid, cursor.as_deref(), limit)
        .await
        .map_err(map_sdk_err)
}

async fn handle_approve_group_join_request(
    client: &QqClient,
    params: &Value,
) -> NuonoResult<Value> {
    let group_openid = required_string(params, &["group_openid", "group_id"], "group_openid")?;
    let member_openid = required_string(
        params,
        &["member_openid", "user_openid", "openid", "user_id"],
        "member_openid",
    )?;
    let body = build_join_approval_body(params)?;
    client
        .approve_group_join_request(&group_openid, &member_openid, body)
        .await
        .map_err(map_sdk_err)
}

async fn handle_update_join_strategy(client: &QqClient, params: &Value) -> NuonoResult<Value> {
    let strategy_id = required_string(params, &["strategy_id"], "strategy_id")?;
    let mut body = params.as_object().cloned().unwrap_or_default();
    body.remove("strategy_id");
    client
        .update_join_approval_strategy(&strategy_id, Value::Object(body))
        .await
        .map_err(map_sdk_err)
}

async fn handle_delete_join_strategy(client: &QqClient, params: &Value) -> NuonoResult<Value> {
    let strategy_id = required_string(params, &["strategy_id"], "strategy_id")?;
    client
        .delete_join_approval_strategy(&strategy_id)
        .await
        .map_err(map_sdk_err)
}

async fn handle_execute_join_strategy(client: &QqClient, params: &Value) -> NuonoResult<Value> {
    let strategy_id = required_string(params, &["strategy_id"], "strategy_id")?;
    client
        .execute_join_approval_strategy(&strategy_id)
        .await
        .map_err(map_sdk_err)
}

async fn handle_update_join_strategy_whitelist(
    client: &QqClient,
    params: &Value,
) -> NuonoResult<Value> {
    let strategy_id = required_string(params, &["strategy_id"], "strategy_id")?;
    let mut body = params.as_object().cloned().unwrap_or_default();
    body.remove("strategy_id");
    client
        .update_join_approval_strategy_whitelist(&strategy_id, Value::Object(body))
        .await
        .map_err(map_sdk_err)
}

async fn handle_list_panels(client: &QqClient, params: &Value) -> NuonoResult<Value> {
    let scope = required_string(params, &["scope"], "scope")?;
    let cursor = string_param(params, &["cursor"]);
    let limit = optional_u32(params, "limit");
    client
        .list_panels(&scope, cursor.as_deref(), limit)
        .await
        .map_err(map_sdk_err)
}

enum PanelOp {
    Get,
    Update,
    Delete,
    UpdateTarget,
}

async fn handle_panel_by_id(client: &QqClient, params: &Value, op: PanelOp) -> NuonoResult<Value> {
    let panel_id = required_string(params, &["panel_id"], "panel_id")?;
    match op {
        PanelOp::Get => client.get_panel(&panel_id).await.map_err(map_sdk_err),
        PanelOp::Delete => client.delete_panel(&panel_id).await.map_err(map_sdk_err),
        PanelOp::Update => {
            let mut body = params.as_object().cloned().unwrap_or_default();
            body.remove("panel_id");
            client
                .update_panel(&panel_id, Value::Object(body))
                .await
                .map_err(map_sdk_err)
        }
        PanelOp::UpdateTarget => {
            let mut body = params.as_object().cloned().unwrap_or_default();
            body.remove("panel_id");
            client
                .update_panel_target(&panel_id, Value::Object(body))
                .await
                .map_err(map_sdk_err)
        }
    }
}

async fn handle_send_input_notify(
    messenger: &QqMessenger,
    params: &Value,
    reply: Option<&ReplyContext>,
) -> NuonoResult<Value> {
    let openid = required_string(params, &["user_openid", "openid", "user_id"], "user_openid")?;
    let input_type = params
        .get("input_type")
        .and_then(Value::as_u64)
        .and_then(|v| u8::try_from(v).ok())
        .unwrap_or(1);
    let input_second = optional_u32(params, "input_second")
        .unwrap_or(60)
        .clamp(1, 60);
    let request = MessageRequest::input_notify(input_type, input_second);
    let response = messenger
        .send_request_with_reply(&MessageTarget::C2c(openid), request, reply)
        .await
        .map_err(|error| NuonoError::MessageSend(error.to_string()))?;
    serde_json::to_value(response).map_err(NuonoError::from)
}

async fn handle_send_card(
    messenger: &QqMessenger,
    params: &Value,
    reply: Option<&ReplyContext>,
) -> NuonoResult<Value> {
    let target = if let Some(group_openid) = string_param(params, &["group_openid"]) {
        MessageTarget::Group(group_openid)
    } else if let Some(openid) = string_param(params, &["user_openid", "openid", "user_id"]) {
        MessageTarget::C2c(openid)
    } else if let Some(group_id) = string_param(params, &["group_id"]) {
        MessageTarget::Group(group_id)
    } else {
        return Err(NuonoError::Validation(
            "QQ 图文卡片缺少 group_openid 或 user_openid".into(),
        ));
    };
    let card = params
        .get("card")
        .cloned()
        .ok_or_else(|| NuonoError::Validation("QQ 图文卡片缺少 card 对象".into()))?;
    let mut request = MessageRequest::card(card);
    if let Some(keyboard) = params.get("keyboard").cloned() {
        request = request.with_keyboard(keyboard);
    }
    if params
        .get("is_wakeup")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        && matches!(target, MessageTarget::C2c(_))
    {
        request = request.with_wakeup(true);
    }
    let response = messenger
        .send_request_with_reply(&target, request, reply)
        .await
        .map_err(|error| NuonoError::MessageSend(error.to_string()))?;
    serde_json::to_value(response).map_err(NuonoError::from)
}

#[cfg(test)]
mod tests {
    use super::{build_join_approval_body, build_member_mute_body};
    use chrono::{TimeZone, Utc};
    use serde_json::json;

    #[test]
    fn builds_member_mute_and_unmute_payloads_with_30_day_cap() {
        let now = Utc.with_ymd_and_hms(2026, 8, 5, 10, 0, 0).unwrap();
        let muted = build_member_mute_body("MEMBER_1", 600, now);
        assert_eq!(
            muted,
            json!({
                "members": [{
                    "op": "add",
                    "member_openid": "MEMBER_1",
                    "mute_expire_at": "2026-08-05T10:10:00Z"
                }]
            })
        );

        let capped = build_member_mute_body("MEMBER_1", 99 * 86400, now);
        assert_eq!(
            capped["members"][0]["mute_expire_at"],
            "2026-09-04T10:00:00Z"
        );

        let unmuted = build_member_mute_body("MEMBER_1", 0, now);
        assert_eq!(
            unmuted,
            json!({
                "members": [{
                    "op": "del",
                    "member_openid": "MEMBER_1",
                    "mute_expire_at": ""
                }]
            })
        );
    }

    #[test]
    fn builds_join_approval_payloads_for_standard_and_native_params() {
        let approve = build_join_approval_body(&json!({
            "approve": true,
            "flag": "req-1"
        }))
        .unwrap();
        assert_eq!(
            approve,
            json!({"op": "approve", "join_request_id": "req-1"})
        );

        let decline = build_join_approval_body(&json!({
            "op": "decline",
            "join_request_id": "req-2",
            "reject_reason": "不符要求",
            "add_to_member_blacklist": true
        }))
        .unwrap();
        assert_eq!(
            decline,
            json!({
                "op": "decline",
                "join_request_id": "req-2",
                "reject_reason": "不符要求",
                "add_to_member_blacklist": true
            })
        );
        assert!(build_join_approval_body(&json!({})).is_err());
    }
}
