//! QQ 官方 Bot API v2 扩展接口（用户/群信息、成员管理、禁言、入群审批、菜单与指令面板）。

use crate::{Error, QqClient, Result};
use reqwest::Method;
use serde_json::{Value, json};

fn require_non_empty<'a>(value: &'a str, field: &str) -> Result<&'a str> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(Error::Validation(format!("{field} 不能为空")));
    }
    Ok(trimmed)
}

fn append_query(base: String, pairs: &[(&str, Option<String>)]) -> String {
    let mut query = Vec::new();
    for (key, value) in pairs {
        if let Some(value) = value {
            query.push(format!("{key}={}", urlencoding::encode(value)));
        }
    }
    if query.is_empty() {
        base
    } else {
        format!("{base}?{}", query.join("&"))
    }
}

impl QqClient {
    /// 获取用户基本信息：`GET /v2/users/{user_openid}/info`。
    pub async fn user_info(&self, user_openid: &str) -> Result<Value> {
        let openid = require_non_empty(user_openid, "user_openid")?;
        self.request_value(
            Method::GET,
            &format!("/v2/users/{}/info", urlencoding::encode(openid)),
            None,
        )
        .await
    }

    /// 生成好友分享链接：`POST /v2/generate_url_link`。
    pub async fn generate_url_link(&self, callback_data: Option<&str>) -> Result<Value> {
        let mut body = serde_json::Map::new();
        if let Some(data) = callback_data.map(str::trim).filter(|v| !v.is_empty()) {
            if data.chars().count() > 32 {
                return Err(Error::Validation("callback_data 最长 32 个字符".into()));
            }
            body.insert("callback_data".into(), Value::String(data.to_owned()));
        }
        self.request_value(
            Method::POST,
            "/v2/generate_url_link",
            Some(Value::Object(body)),
        )
        .await
    }

    /// 获取群基本信息：`GET /v2/groups/{group_openid}/info`。
    pub async fn group_info(&self, group_openid: &str) -> Result<Value> {
        let group = require_non_empty(group_openid, "group_openid")?;
        self.request_value(
            Method::GET,
            &format!("/v2/groups/{}/info", urlencoding::encode(group)),
            None,
        )
        .await
    }

    /// 获取机器人在群内的状态：`GET /v2/groups/{group_openid}/bot_state`。
    pub async fn group_bot_state(&self, group_openid: &str) -> Result<Value> {
        let group = require_non_empty(group_openid, "group_openid")?;
        self.request_value(
            Method::GET,
            &format!("/v2/groups/{}/bot_state", urlencoding::encode(group)),
            None,
        )
        .await
    }

    /// 分页获取群成员列表：`GET /v2/groups/{group_openid}/members`。
    pub async fn group_members(&self, group_openid: &str, cursor: Option<&str>) -> Result<Value> {
        let group = require_non_empty(group_openid, "group_openid")?;
        let path = append_query(
            format!("/v2/groups/{}/members", urlencoding::encode(group)),
            &[(
                "cursor",
                cursor
                    .map(str::trim)
                    .filter(|v| !v.is_empty())
                    .map(str::to_owned),
            )],
        );
        self.request_value(Method::GET, &path, None).await
    }

    /// 获取单个群成员信息：`GET /v2/groups/{group_openid}/members/{member_openid}`。
    pub async fn group_member_info(
        &self,
        group_openid: &str,
        member_openid: &str,
    ) -> Result<Value> {
        let group = require_non_empty(group_openid, "group_openid")?;
        let member = require_non_empty(member_openid, "member_openid")?;
        self.request_value(
            Method::GET,
            &format!(
                "/v2/groups/{}/members/{}",
                urlencoding::encode(group),
                urlencoding::encode(member)
            ),
            None,
        )
        .await
    }

    /// 批量移除群成员：`POST /v2/groups/{group_openid}/batch_remove_members`（单次最多 20 人）。
    pub async fn batch_remove_group_members(
        &self,
        group_openid: &str,
        member_openids: &[String],
    ) -> Result<Value> {
        let group = require_non_empty(group_openid, "group_openid")?;
        if member_openids.is_empty() || member_openids.len() > 20 {
            return Err(Error::Validation(
                "member_openids 数量必须在 1 到 20 之间".into(),
            ));
        }
        self.request_value(
            Method::POST,
            &format!(
                "/v2/groups/{}/batch_remove_members",
                urlencoding::encode(group)
            ),
            Some(json!({"member_openids": member_openids})),
        )
        .await
    }

    /// 分页查询群黑名单：`GET /v2/groups/{group_openid}/member_blacklist`。
    pub async fn group_member_blacklist(
        &self,
        group_openid: &str,
        cursor: Option<&str>,
        limit: Option<u32>,
    ) -> Result<Value> {
        let group = require_non_empty(group_openid, "group_openid")?;
        let path = append_query(
            format!("/v2/groups/{}/member_blacklist", urlencoding::encode(group)),
            &[
                (
                    "cursor",
                    cursor
                        .map(str::trim)
                        .filter(|v| !v.is_empty())
                        .map(str::to_owned),
                ),
                ("limit", limit.map(|v| v.clamp(1, 100).to_string())),
            ],
        );
        self.request_value(Method::GET, &path, None).await
    }

    /// 增删群黑名单：`POST /v2/groups/{group_openid}/member_blacklist`（`op` 为 `add` 或 `del`）。
    pub async fn update_group_member_blacklist(
        &self,
        group_openid: &str,
        op: &str,
        member_openids: &[String],
    ) -> Result<Value> {
        let group = require_non_empty(group_openid, "group_openid")?;
        if !matches!(op, "add" | "del") {
            return Err(Error::Validation(
                "群黑名单操作 op 仅支持 add 或 del".into(),
            ));
        }
        if member_openids.is_empty() || member_openids.len() > 20 {
            return Err(Error::Validation(
                "member_openids 数量必须在 1 到 20 之间".into(),
            ));
        }
        self.request_value(
            Method::POST,
            &format!("/v2/groups/{}/member_blacklist", urlencoding::encode(group)),
            Some(json!({
                "op": op,
                "member_openids": member_openids,
            })),
        )
        .await
    }

    /// 查询群禁言状态：`GET /v2/groups/{group_openid}/restrict_chat_setting`。
    pub async fn group_restrict_chat_setting(&self, group_openid: &str) -> Result<Value> {
        let group = require_non_empty(group_openid, "group_openid")?;
        self.request_value(
            Method::GET,
            &format!(
                "/v2/groups/{}/restrict_chat_setting",
                urlencoding::encode(group)
            ),
            None,
        )
        .await
    }

    /// 设置或解除群成员禁言：`POST /v2/groups/{group_openid}/restrict_chat_setting`。
    pub async fn set_group_restrict_chat_setting(
        &self,
        group_openid: &str,
        body: Value,
    ) -> Result<Value> {
        let group = require_non_empty(group_openid, "group_openid")?;
        self.request_value(
            Method::POST,
            &format!(
                "/v2/groups/{}/restrict_chat_setting",
                urlencoding::encode(group)
            ),
            Some(body),
        )
        .await
    }

    /// 拉取入群申请列表：`GET /v2/groups/{group_openid}/join_request_list`。
    pub async fn group_join_requests(
        &self,
        group_openid: &str,
        cursor: Option<&str>,
        limit: Option<u32>,
    ) -> Result<Value> {
        let group = require_non_empty(group_openid, "group_openid")?;
        let path = append_query(
            format!(
                "/v2/groups/{}/join_request_list",
                urlencoding::encode(group)
            ),
            &[
                (
                    "cursor",
                    cursor
                        .map(str::trim)
                        .filter(|v| !v.is_empty())
                        .map(str::to_owned),
                ),
                ("limit", limit.map(|v| v.clamp(1, 50).to_string())),
            ],
        );
        self.request_value(Method::GET, &path, None).await
    }

    /// 审批入群申请：`POST /v2/groups/{group_openid}/approval_join_request/{member_openid}`。
    pub async fn approve_group_join_request(
        &self,
        group_openid: &str,
        member_openid: &str,
        body: Value,
    ) -> Result<Value> {
        let group = require_non_empty(group_openid, "group_openid")?;
        let member = require_non_empty(member_openid, "member_openid")?;
        self.request_value(
            Method::POST,
            &format!(
                "/v2/groups/{}/approval_join_request/{}",
                urlencoding::encode(group),
                urlencoding::encode(member)
            ),
            Some(body),
        )
        .await
    }

    /// 查询入群自动审批策略列表：`GET /v2/groups/join_approval_strategy`。
    pub async fn list_join_approval_strategies(
        &self,
        cursor: Option<&str>,
        limit: Option<u32>,
    ) -> Result<Value> {
        let path = append_query(
            "/v2/groups/join_approval_strategy".to_owned(),
            &[
                (
                    "cursor",
                    cursor
                        .map(str::trim)
                        .filter(|v| !v.is_empty())
                        .map(str::to_owned),
                ),
                ("limit", limit.map(|v| v.clamp(1, 50).to_string())),
            ],
        );
        self.request_value(Method::GET, &path, None).await
    }

    /// 创建入群自动审批策略：`POST /v2/groups/join_approval_strategy`。
    pub async fn create_join_approval_strategy(&self, body: Value) -> Result<Value> {
        self.request_value(
            Method::POST,
            "/v2/groups/join_approval_strategy",
            Some(body),
        )
        .await
    }

    /// 修改入群自动审批策略：`PATCH /v2/groups/join_approval_strategy/{strategy_id}`。
    pub async fn update_join_approval_strategy(
        &self,
        strategy_id: &str,
        body: Value,
    ) -> Result<Value> {
        let id = require_non_empty(strategy_id, "strategy_id")?;
        self.request_value(
            Method::PATCH,
            &format!(
                "/v2/groups/join_approval_strategy/{}",
                urlencoding::encode(id)
            ),
            Some(body),
        )
        .await
    }

    /// 删除入群自动审批策略：`DELETE /v2/groups/join_approval_strategy/{strategy_id}`。
    pub async fn delete_join_approval_strategy(&self, strategy_id: &str) -> Result<Value> {
        let id = require_non_empty(strategy_id, "strategy_id")?;
        self.request_value(
            Method::DELETE,
            &format!(
                "/v2/groups/join_approval_strategy/{}",
                urlencoding::encode(id)
            ),
            None,
        )
        .await
    }

    /// 执行入群自动审批策略全量扫描：`POST /v2/groups/join_approval_strategy/{strategy_id}/execute`。
    pub async fn execute_join_approval_strategy(&self, strategy_id: &str) -> Result<Value> {
        let id = require_non_empty(strategy_id, "strategy_id")?;
        self.request_value(
            Method::POST,
            &format!(
                "/v2/groups/join_approval_strategy/{}/execute",
                urlencoding::encode(id)
            ),
            Some(json!({})),
        )
        .await
    }

    /// 修改入群自动审批策略的白名单号码：`POST /v2/groups/join_approval_strategy/{strategy_id}/whitelist_users`。
    pub async fn update_join_approval_strategy_whitelist(
        &self,
        strategy_id: &str,
        body: Value,
    ) -> Result<Value> {
        let id = require_non_empty(strategy_id, "strategy_id")?;
        self.request_value(
            Method::POST,
            &format!(
                "/v2/groups/join_approval_strategy/{}/whitelist_users",
                urlencoding::encode(id)
            ),
            Some(body),
        )
        .await
    }

    /// 查询单聊全局自定义菜单：`GET /v2/menu`。
    pub async fn get_menu(&self) -> Result<Value> {
        self.request_value(Method::GET, "/v2/menu", None).await
    }

    /// 修改单聊全局自定义菜单：`PUT /v2/menu`。
    pub async fn update_menu(&self, body: Value) -> Result<Value> {
        self.request_value(Method::PUT, "/v2/menu", Some(body))
            .await
    }

    /// 查询指令面板列表：`GET /v2/panels?scope=...`。
    pub async fn list_panels(
        &self,
        scope: &str,
        cursor: Option<&str>,
        limit: Option<u32>,
    ) -> Result<Value> {
        if !matches!(scope, "c2c" | "group" | "channel" | "dm") {
            return Err(Error::Validation(
                "指令面板 scope 仅支持 c2c、group、channel 或 dm".into(),
            ));
        }
        let path = append_query(
            "/v2/panels".to_owned(),
            &[
                ("scope", Some(scope.to_owned())),
                (
                    "cursor",
                    cursor
                        .map(str::trim)
                        .filter(|v| !v.is_empty())
                        .map(str::to_owned),
                ),
                ("limit", limit.map(|v| v.clamp(1, 50).to_string())),
            ],
        );
        self.request_value(Method::GET, &path, None).await
    }

    /// 创建指令面板：`POST /v2/panels`。
    pub async fn create_panel(&self, body: Value) -> Result<Value> {
        self.request_value(Method::POST, "/v2/panels", Some(body))
            .await
    }

    /// 查询指令面板详情：`GET /v2/panels/{panel_id}`。
    pub async fn get_panel(&self, panel_id: &str) -> Result<Value> {
        let id = require_non_empty(panel_id, "panel_id")?;
        self.request_value(
            Method::GET,
            &format!("/v2/panels/{}", urlencoding::encode(id)),
            None,
        )
        .await
    }

    /// 修改指令面板：`PUT /v2/panels/{panel_id}`。
    pub async fn update_panel(&self, panel_id: &str, body: Value) -> Result<Value> {
        let id = require_non_empty(panel_id, "panel_id")?;
        self.request_value(
            Method::PUT,
            &format!("/v2/panels/{}", urlencoding::encode(id)),
            Some(body),
        )
        .await
    }

    /// 删除指令面板：`DELETE /v2/panels/{panel_id}`。
    pub async fn delete_panel(&self, panel_id: &str) -> Result<Value> {
        let id = require_non_empty(panel_id, "panel_id")?;
        self.request_value(
            Method::DELETE,
            &format!("/v2/panels/{}", urlencoding::encode(id)),
            None,
        )
        .await
    }

    /// 修改指令面板关联对象：`PUT /v2/panels/{panel_id}/target`。
    pub async fn update_panel_target(&self, panel_id: &str, body: Value) -> Result<Value> {
        let id = require_non_empty(panel_id, "panel_id")?;
        self.request_value(
            Method::PUT,
            &format!("/v2/panels/{}/target", urlencoding::encode(id)),
            Some(body),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::append_query;
    use crate::{QqClient, QqClientConfig};

    #[test]
    fn builds_encoded_query_strings() {
        assert_eq!(
            append_query(
                "/v2/panels".into(),
                &[("scope", Some("c2c".into())), ("cursor", None)]
            ),
            "/v2/panels?scope=c2c"
        );
        assert_eq!(
            append_query(
                "/v2/groups/g1/members".into(),
                &[("cursor", Some("a+b/c".into()))]
            ),
            "/v2/groups/g1/members?cursor=a%2Bb%2Fc"
        );
    }

    #[tokio::test]
    async fn validates_local_arguments_before_network() {
        let client = QqClient::new(
            QqClientConfig::new("app", "secret")
                .with_base_url("http://127.0.0.1:1")
                .with_token_url("http://127.0.0.1:1/token"),
        );
        assert!(client.user_info(" ").await.is_err());
        assert!(client.group_info("").await.is_err());
        assert!(client.batch_remove_group_members("g", &[]).await.is_err());
        assert!(
            client
                .update_group_member_blacklist("g", "invalid", &["u1".into()])
                .await
                .is_err()
        );
        assert!(client.list_panels("invalid", None, None).await.is_err());
        assert!(
            client
                .generate_url_link(Some("123456789012345678901234567890123"))
                .await
                .is_err()
        );
    }
}
