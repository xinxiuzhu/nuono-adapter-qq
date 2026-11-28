use crate::MessageRequest;
use nuono_app::rich_message::{ButtonAction, ButtonPermission, ButtonStyle, RichMessage};
use nuono_error::{NuonoError, Result};
use serde_json::{Value, json};

pub(crate) fn request(rich: RichMessage) -> Result<MessageRequest> {
    if !rich.attachments.is_empty() {
        return Err(NuonoError::NotImplemented(
            "QQ Markdown 不支持混合附件段；请单独发送附件".into(),
        ));
    }
    let keyboard = keyboard(&rich)?;
    let mut request = MessageRequest::markdown(rich.content());
    if let Some(template) = rich.template {
        let params = template
            .params
            .into_iter()
            .map(|(key, value)| {
                let values = if value.is_array() {
                    value
                } else {
                    json!([value])
                };
                json!({"key":key,"values":values})
            })
            .collect::<Vec<_>>();
        request.markdown = Some(json!({"custom_template_id":template.template_id,"params":params}));
    } else if request
        .markdown
        .as_ref()
        .and_then(|markdown| markdown["content"].as_str())
        .is_none_or(|text| text.trim().is_empty())
    {
        return Err(NuonoError::MessageFormat(
            "QQ Markdown 或按钮消息需要非空正文".into(),
        ));
    }
    request.keyboard = keyboard;
    Ok(request)
}

pub(crate) fn keyboard(rich: &RichMessage) -> Result<Option<Value>> {
    if rich.keyboard.is_some() && !rich.buttons.is_empty() {
        return Err(NuonoError::MessageFormat(
            "QQ 不能混用按钮模板与动态按钮".into(),
        ));
    }
    if rich.buttons.is_empty() {
        Ok(rich.keyboard.clone())
    } else {
        let rows=rich.buttons.iter().enumerate().map(|(row,buttons)| {
            let buttons=buttons.iter().enumerate().map(|(column,button)| {
                let permission = match button.permission {
                    ButtonPermission::SpecifiedUser => 0,
                    ButtonPermission::Manager => 1,
                    ButtonPermission::All => 2,
                    ButtonPermission::SpecifiedRole => 3,
                    _ => {
                        return Err(NuonoError::NotImplemented(
                            "QQ 按钮暂不支持此权限类型".into(),
                        ));
                    }
                };
                let (kind,data)=if matches!(button.action,ButtonAction::Jump) { (0,button.data.as_str()) } else {
                    (1,button.token.as_deref().filter(|token| !token.is_empty()&&token.len()<=64)
                        .ok_or_else(||NuonoError::MessageFormat("交互按钮缺少宿主签发的有效令牌".into()))?)
                };
                Ok(json!({"id":format!("b{row}-{column}"),
                    "render_data":{"label":button.text,"visited_label":button.pressed_text.as_ref().unwrap_or(&button.text),
                        "style":if matches!(button.style,ButtonStyle::Blue){1}else{0}},
                    "action":{"type":kind,"data":data,"permission":{"type":permission,
                        "specify_user_ids":button.specify_user_ids,"specify_role_ids":button.specify_role_ids},
                        "unsupport_tips":button.unsupport_tips}}))
            }).collect::<Result<Vec<Value>>>()?;
            Ok(json!({"buttons":buttons}))
        }).collect::<Result<Vec<Value>>>()?;
        Ok(Some(json!({"content":{"rows":rows}})))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nuono_app::rich_message::ButtonOne;

    #[test]
    fn native_button_ids_are_unique_positions_independent_of_repeated_business_ids() {
        let buttons = [
            ButtonOne::callback("一", "one").with_id("private-business-id"),
            ButtonOne::callback("二", "two").with_id("private-business-id"),
            ButtonOne::callback("三", "three").with_id("b0-3"),
            ButtonOne::callback("四", "four"),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, mut button)| {
            button.token = Some(format!("host-token-{index}"));
            button
        })
        .collect::<Vec<_>>();
        let rich = RichMessage::from_segments(&json!([
            {"type":"markdown","data":{"content":"选择"}},
            {"type":"buttons","data":{"buttons":[buttons]}}
        ]))
        .unwrap()
        .unwrap();
        let keyboard = request(rich).unwrap().keyboard.unwrap();
        let ids = keyboard["content"]["rows"][0]["buttons"]
            .as_array()
            .unwrap()
            .iter()
            .map(|button| button["id"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(ids, ["b0-0", "b0-1", "b0-2", "b0-3"]);
        assert!(!keyboard.to_string().contains("private-business-id"));
        assert_eq!(
            keyboard["content"]["rows"][0]["buttons"][0]["action"]["data"],
            "host-token-0"
        );
    }
}
