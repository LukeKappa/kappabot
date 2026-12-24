pub mod core;
pub mod custom_commands;
pub mod mod_tools;
pub mod music;

use crate::{Data, Error};
use poise::serenity_prelude as serenity;
use std::future::Future;
use std::pin::Pin;

/// Every bot feature implements `BotModule`.
/// To extend the bot: add `src/modules/<name>.rs`, implement `BotModule`,
/// and push `Box::new(<name>::Module)` in `all_modules()`.
pub trait BotModule: Send + Sync {
    fn name(&self) -> &'static str;
    fn commands(&self) -> Vec<poise::Command<Data, Error>>;
    fn on_event<'a>(
        &'a self,
        _ctx: &'a serenity::Context,
        _event: &'a serenity::FullEvent,
        _data: &'a Data,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }
}

pub fn all_modules() -> Vec<Box<dyn BotModule>> {
    vec![
        Box::new(core::Module),
        Box::new(mod_tools::Module),
        Box::new(custom_commands::Module),
        Box::new(music::Module),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn modules_register_cleanly_with_valid_discord_commands() {
        let mods = all_modules();
        let mut mod_names = HashSet::new();
        let mut cmd_names = HashSet::new();
        for m in &mods {
            assert!(mod_names.insert(m.name()), "duplicate module {}", m.name());
            let cmds = m.commands();
            assert!(!cmds.is_empty(), "module {} has no commands", m.name());
            for c in cmds {
                assert!(cmd_names.insert(c.name.clone()), "duplicate command {}", c.name);
                if let Some(desc) = &c.description {
                    assert!(
                        desc.len() <= 100,
                        "command {} description exceeds Discord 100-char limit ({})",
                        c.name,
                        desc.len()
                    );
                }
            }
        }
        assert!(cmd_names.contains("play"));
        assert!(cmd_names.contains("status"));
        assert!(cmd_names.contains("cc"));
    }
}
