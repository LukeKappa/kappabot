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
