//! QQ 官方机器人原生身份标识与事件元数据归一化。

use nuono_app::platform::normalization::{
    BotIdentity, ConversationRef, DateTime, DomainEvent, DomainModelError, EventMetadataPaths,
    IdentityKind, IdentityScheme, NoticeContext, NoticeKind, Platform, Utc, first_string, identity,
    missing, non_sentinel, normalize_with,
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
    let app_id = bot.account_id.value().as_str().to_owned();
    normalize_with(
        bot,
        event,
        received_at,
        METADATA_PATHS,
        |message| match message.message_type {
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
                    Some(app_id.clone()),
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
                let actor = identity(
                    Platform::QqOfficial,
                    IdentityKind::User,
                    IdentityScheme::OpenId,
                    actor_id,
                    Some(app_id.clone()),
                )?;
                let group = identity(
                    Platform::QqOfficial,
                    IdentityKind::Group,
                    IdentityScheme::OpenId,
                    group_id,
                    Some(app_id.clone()),
                )?;
                Ok((actor, ConversationRef::group(group)?))
            }
            MessageType::Channel => Err(DomainModelError::InvalidValue {
                field: "message_type",
                expected: "QQ Official C2C or group message support",
            }),
        },
        |notice| {
            let group_id = notice
                .group_id
                .as_deref()
                .and_then(non_sentinel)
                .or_else(|| {
                    first_string(&notice.raw, &[&["group_openid"], &["native_group_openid"]])
                });
            let actor_raw = notice
                .actor_id
                .as_deref()
                .and_then(non_sentinel)
                .or_else(|| {
                    first_string(
                        &notice.raw,
                        &[&["op_member_openid"], &["openid"], &["native_user_openid"]],
                    )
                });

            let (actor, conversation) = if let Some(group_id) = group_id {
                let actor = actor_raw
                    .map(|actor_id| {
                        identity(
                            Platform::QqOfficial,
                            IdentityKind::User,
                            IdentityScheme::OpenId,
                            actor_id,
                            Some(app_id.clone()),
                        )
                    })
                    .transpose()?;
                let group = identity(
                    Platform::QqOfficial,
                    IdentityKind::Group,
                    IdentityScheme::OpenId,
                    group_id,
                    Some(app_id.clone()),
                )?;
                (actor, Some(ConversationRef::group(group)?))
            } else {
                let actor = actor_raw
                    .map(|actor_id| {
                        identity(
                            Platform::QqOfficial,
                            IdentityKind::User,
                            IdentityScheme::OpenId,
                            actor_id,
                            Some(app_id.clone()),
                        )
                    })
                    .transpose()?;
                let conversation = actor
                    .as_ref()
                    .map(|user| ConversationRef::direct(user.clone(), None))
                    .transpose()?;
                (actor, conversation)
            };

            let target = match notice.kind {
                NoticeKind::BotJoined | NoticeKind::BotLeft => Some(bot.account_id.clone()),
                NoticeKind::MemberJoined | NoticeKind::MemberLeft => notice
                    .target_id
                    .as_deref()
                    .and_then(non_sentinel)
                    .or_else(|| {
                        first_string(
                            &notice.raw,
                            &[
                                &["member_openid"],
                                &["user_openid"],
                                &["native_user_openid"],
                            ],
                        )
                    })
                    .map(|member_id| {
                        identity(
                            Platform::QqOfficial,
                            IdentityKind::User,
                            IdentityScheme::OpenId,
                            member_id,
                            Some(app_id.clone()),
                        )
                    })
                    .transpose()?,
                _ => None,
            };

            Ok(NoticeContext {
                actor,
                target,
                conversation,
            })
        },
    )
}
