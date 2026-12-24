use crate::modules::BotModule;
use crate::{Context_, Data, Error};
use poise::serenity_prelude as serenity;

pub struct Module;

impl BotModule for Module {
    fn name(&self) -> &'static str {
        "mod"
    }

    fn commands(&self) -> Vec<poise::Command<Data, Error>> {
        vec![cleanup(), warn(), warnings(), clearwarnings(), kick(), ban()]
    }
}

/// Delete the last N messages in this channel (1-100)
#[poise::command(
    slash_command,
    prefix_command,
    guild_only,
    required_permissions = "MANAGE_MESSAGES",
    required_bot_permissions = "MANAGE_MESSAGES"
)]
async fn cleanup(ctx: Context_<'_>, count: u8) -> Result<(), Error> {
    let n = count.clamp(1, 100);
    let channel = ctx.channel_id();
    let msgs = channel
        .messages(&ctx.http(), serenity::GetMessages::new().limit(n))
        .await?;
    let ids: Vec<serenity::MessageId> = msgs.iter().map(|m| m.id).collect();
    if ids.len() == 1 {
        channel.delete_message(&ctx.http(), ids[0]).await?;
    } else if !ids.is_empty() {
        channel.delete_messages(&ctx.http(), &ids).await?;
    }
    ctx.send(
        poise::CreateReply::default()
            .content(format!("Deleted **{}** messages.", ids.len()))
            .ephemeral(true),
    )
    .await?;
    Ok(())
}

/// Issue a warning to a user (saved in SQLite)
#[poise::command(
    slash_command,
    prefix_command,
    guild_only,
    required_permissions = "MODERATE_MEMBERS"
)]
async fn warn(
    ctx: Context_<'_>,
    user: serenity::User,
    #[rest] reason: Option<String>,
) -> Result<(), Error> {
    let gid = ctx.guild_id().unwrap().get();
    let reason = reason.unwrap_or_else(|| "No reason provided".to_string());
    let id = ctx
        .data()
        .db
        .add_warning(gid, user.id.get(), ctx.author().id.get(), &reason)?;
    ctx.say(format!(
        "Warned **{}** (warning `#{id}`): {reason}",
        user.name
    ))
    .await?;
    Ok(())
}

/// View warnings for a user
#[poise::command(slash_command, prefix_command, guild_only)]
async fn warnings(ctx: Context_<'_>, user: serenity::User) -> Result<(), Error> {
    let gid = ctx.guild_id().unwrap().get();
    let rows = ctx.data().db.list_warnings(gid, user.id.get());
    if rows.is_empty() {
        ctx.say(format!("**{}** has no warnings.", user.name)).await?;
        return Ok(());
    }
    let lines: Vec<String> = rows
        .iter()
        .map(|w| {
            format!(
                "`#{}` ({}) by <@{}> — {}",
                w.id, w.created_at, w.moderator_id, w.reason
            )
        })
        .collect();
    let embed = serenity::CreateEmbed::new()
        .title(format!("Warnings for {}", user.name))
        .description(lines.join("\n"))
        .color(0xFAA61A);
    ctx.send(poise::CreateReply::default().embed(embed)).await?;
    Ok(())
}

/// Clear all warnings for a user
#[poise::command(
    slash_command,
    prefix_command,
    guild_only,
    required_permissions = "MODERATE_MEMBERS"
)]
async fn clearwarnings(ctx: Context_<'_>, user: serenity::User) -> Result<(), Error> {
    let gid = ctx.guild_id().unwrap().get();
    let n = ctx.data().db.clear_warnings(gid, user.id.get())?;
    ctx.say(format!("Cleared **{n}** warning(s) for **{}**.", user.name))
        .await?;
    Ok(())
}

/// Kick a member from the server
#[poise::command(
    slash_command,
    prefix_command,
    guild_only,
    required_permissions = "KICK_MEMBERS",
    required_bot_permissions = "KICK_MEMBERS"
)]
async fn kick(
    ctx: Context_<'_>,
    member: serenity::Member,
    #[rest] reason: Option<String>,
) -> Result<(), Error> {
    let name = member.user.name.clone();
    match &reason {
        Some(r) => member.kick_with_reason(&ctx.http(), r).await?,
        None => member.kick(&ctx.http()).await?,
    }
    ctx.say(format!(
        "Kicked **{name}**{}.",
        reason.map(|r| format!(" ({r})")).unwrap_or_default()
    ))
    .await?;
    Ok(())
}

/// Ban a member from the server
#[poise::command(
    slash_command,
    prefix_command,
    guild_only,
    required_permissions = "BAN_MEMBERS",
    required_bot_permissions = "BAN_MEMBERS"
)]
async fn ban(
    ctx: Context_<'_>,
    member: serenity::Member,
    #[rest] reason: Option<String>,
) -> Result<(), Error> {
    let name = member.user.name.clone();
    match &reason {
        Some(r) => member.ban_with_reason(&ctx.http(), 0, r).await?,
        None => member.ban(&ctx.http(), 0).await?,
    }
    ctx.say(format!(
        "Banned **{name}**{}.",
        reason.map(|r| format!(" ({r})")).unwrap_or_default()
    ))
    .await?;
    Ok(())
}
