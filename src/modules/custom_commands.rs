use crate::modules::BotModule;
use crate::{Context_, Data, Error};
use poise::serenity_prelude as serenity;
use std::future::Future;
use std::pin::Pin;

pub struct Module;

impl BotModule for Module {
    fn name(&self) -> &'static str {
        "custom_commands"
    }

    fn commands(&self) -> Vec<poise::Command<Data, Error>> {
        vec![cc()]
    }

    fn on_event<'a>(
        &'a self,
        ctx: &'a serenity::Context,
        event: &'a serenity::FullEvent,
        data: &'a Data,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            let serenity::FullEvent::Message { new_message: msg } = event else {
                return Ok(());
            };
            if msg.author.bot {
                return Ok(());
            }
            let Some(guild_id) = msg.guild_id else {
                return Ok(());
            };
            let gid = guild_id.get();
            if !data.db.is_module_enabled(gid, "custom_commands") {
                return Ok(());
            }
            let Some(rest) = msg.content.strip_prefix(&data.prefix) else {
                return Ok(());
            };
            let trigger = rest.split_whitespace().next().unwrap_or("");
            if trigger.is_empty() {
                return Ok(());
            }
            if let Some(resp) = data.db.get_custom_command(gid, trigger) {
                let _ = msg.channel_id.say(&ctx.http, resp).await;
            }
            Ok(())
        })
    }
}

/// Manage runtime custom `!trigger` commands (no restart needed)
#[poise::command(
    slash_command,
    prefix_command,
    aliases("customcom"),
    guild_only,
    subcommands("cc_add", "cc_remove", "cc_list"),
    subcommand_required
)]
async fn cc(_ctx: Context_<'_>) -> Result<(), Error> {
    Ok(())
}

/// Add or update a custom command
#[poise::command(
    slash_command,
    prefix_command,
    rename = "add",
    guild_only,
    required_permissions = "MANAGE_MESSAGES"
)]
async fn cc_add(ctx: Context_<'_>, trigger: String, #[rest] response: String) -> Result<(), Error> {
    let gid = ctx.guild_id().unwrap().get();
    let trig = trigger.trim().trim_start_matches(&ctx.data().prefix);
    ctx.data()
        .db
        .set_custom_command(gid, trig, response.trim(), ctx.author().id.get())?;
    ctx.say(format!(
        "Saved custom command `{}{}`.",
        ctx.data().prefix,
        trig.to_lowercase()
    ))
    .await?;
    Ok(())
}

/// Remove a custom command
#[poise::command(
    slash_command,
    prefix_command,
    rename = "remove",
    guild_only,
    required_permissions = "MANAGE_MESSAGES"
)]
async fn cc_remove(ctx: Context_<'_>, trigger: String) -> Result<(), Error> {
    let gid = ctx.guild_id().unwrap().get();
    let trig = trigger.trim().trim_start_matches(&ctx.data().prefix);
    let removed = ctx.data().db.remove_custom_command(gid, trig)?;
    if removed {
        ctx.say(format!("Removed `{}{}`.", ctx.data().prefix, trig.to_lowercase()))
            .await?;
    } else {
        ctx.say(format!("No custom command `{trig}` found.")).await?;
    }
    Ok(())
}

/// List all custom commands in this server
#[poise::command(slash_command, prefix_command, rename = "list", guild_only)]
async fn cc_list(ctx: Context_<'_>) -> Result<(), Error> {
    let gid = ctx.guild_id().unwrap().get();
    let cmds = ctx.data().db.list_custom_commands(gid);
    if cmds.is_empty() {
        ctx.say("No custom commands yet. Add one with `/cc add`!").await?;
        return Ok(());
    }
    let lines: Vec<String> = cmds
        .iter()
        .map(|(t, _)| format!("`{}{t}`", ctx.data().prefix))
        .collect();
    ctx.say(format!("Custom commands: {}", lines.join(", ")))
        .await?;
    Ok(())
}
