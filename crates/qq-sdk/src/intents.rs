use bitflags::bitflags;

bitflags! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct Intents: u64 {
        const GUILDS = 1 << 0;
        const GUILD_MEMBERS = 1 << 1;
        const GUILD_MESSAGES = 1 << 9;
        const GUILD_MESSAGE_REACTIONS = 1 << 10;
        const DIRECT_MESSAGE = 1 << 12;
        const GROUP_MEMBER_EVENT = 1 << 24;
        const GROUP_AND_C2C_EVENT = 1 << 25;
        const INTERACTION = 1 << 26;
        const MESSAGE_AUDIT = 1 << 27;
        const FORUMS_EVENT = 1 << 28;
        const AUDIO_ACTION = 1 << 29;
        const PUBLIC_GUILD_MESSAGES = 1 << 30;
    }
}

impl Intents {
    pub const DEFAULT: Self = Self::GROUP_AND_C2C_EVENT.union(Self::INTERACTION);

    pub fn from_config(value: i64) -> crate::Result<Self> {
        let bits = u64::try_from(value)
            .map_err(|_| crate::Error::Validation("intents cannot be negative".into()))?;
        Self::from_bits(bits).ok_or_else(|| {
            crate::Error::Validation(format!("intents contain unknown bits: {bits}"))
        })
    }

    pub fn config_value(self) -> i64 {
        self.bits() as i64
    }
}

#[cfg(test)]
mod tests {
    use super::Intents;

    #[test]
    fn combines_and_validates_intents() {
        assert!(Intents::DEFAULT.contains(Intents::INTERACTION));
        let intents = Intents::GUILDS | Intents::GROUP_MEMBER_EVENT | Intents::GROUP_AND_C2C_EVENT;
        assert_eq!(
            Intents::from_config(intents.config_value()).unwrap(),
            intents
        );
        assert!(Intents::from_config(-1).is_err());
        assert!(Intents::from_config(1 << 20).is_err());
    }
}
