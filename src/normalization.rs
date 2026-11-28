//! QQ 官方机器人原生身份标识与事件元数据归一化。

use nuono_app::platform::normalization::{
    BotIdentity, ConversationRef, DateTime, DomainEvent, DomainModelError, EventMetadataPaths,
    IdentityKind, IdentityScheme, Platform, Utc, first_string, identity, missing, normalize_with,
};
use nuono_app::platform::{MessageType, UnifiedEvent};

const METADATA_PATHS: EventMetadataPaths = EventMetadataPaths {
    message_id: &[&["id"], &["msg_id"]],
    event_id: &[
        &["event_id"],
        &["gateway_event_id"],
        &["message_id"],
        &["message", "message_id"],
    ],
    occurred_at: &[&["timestamp"]],
};

pub fn normalize_event(
    bot: &BotIdentity,
    event: &UnifiedEvent,
    received_at: DateTime<Utc>,
) -> Result<DomainEvent, DomainModelError> {
    if bot.platform() != &Platform::QqOfficial {
        return Err(DomainModelError::PlatformMismatch {
            field: "bot.account_id.platform",
        });
    }
    normalize_with(bot, event, received_at, METADATA_PATHS, |message| {
        let app_id = bot.account_id.value().as_str().to_owned();
        match message.message_type {
            MessageType::Private => {
                let actor_id = first_string(
                    &message.raw,
                    &[
                        &["author_user_openid"],
                        &["author", "user_openid"],
                        &["native_user_openid"],
                    ],
                )
                .ok_or(missing("actor"))?;
                let actor = identity(
                    Platform::QqOfficial,
                    IdentityKind::User,
                    IdentityScheme::OpenId,
                    actor_id,
                    Some(app_id),
                )?;
                Ok((actor.clone(), ConversationRef::direct(actor, None)?))
            }
            MessageType::Group => {
                let group_id = first_string(
                    &message.raw,
                    &[
                        &["group_openid"],
                        &["native_group_openid"],
                        &["native_target"],
                    ],
                )
                .ok_or(missing("conversation"))?;
                let actor_id = first_string(
                    &message.raw,
                    &[
                        &["author", "member_openid"],
                        &["native_user_openid"],
                        &["author", "user_openid"],
                    ],
                )
                .ok_or(missing("actor"))?;
                let actor_namespace = format!("{app_id}/groups/{group_id}");
                let actor = identity(
                    Platform::QqOfficial,
                    IdentityKind::User,
                    IdentityScheme::OpenId,
                    actor_id,
                    Some(actor_namespace),
                )?;
                let group = identity(
                    Platform::QqOfficial,
                    IdentityKind::Group,
                    IdentityScheme::OpenId,
                    group_id,
                    Some(app_id),
                )?;
                Ok((actor, ConversationRef::group(group)?))
            }
            MessageType::Channel => Err(DomainModelError::InvalidValue {
                field: "message_type",
                expected: "QQ Official C2C or group message support",
            }),
        }
    })
}
