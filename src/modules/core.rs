use crate::modules::BotModule;
use crate::{Context_, Data, Error};
use poise::serenity_prelude as serenity;
use std::time::Instant;

pub struct Module;

impl BotModule for Module {
    fn name(&self) -> &'static str {
        "core"
    }

    fn commands(&self) -> Vec<poise::Command<Data, Error>> {
        vec![ping(), status(), help(), module(), register()]
    }
}

/// Check bot latency
#[poise::command(slash_command, prefix_command)]
async fn ping(ctx: Context_<'_>) -> Result<(), Error> {
    let start = Instant::now();
    let msg = ctx.say("Pong...").await?;
    let ms = start.elapsed().as_millis();
    msg.edit(ctx, poise::CreateReply::default().content(format!("Pong! `{ms} ms`")))
        .await?;
    Ok(())
}

/// Show bot uptime, memory usage, and loaded modules
#[poise::command(slash_command, prefix_command)]
async fn status(ctx: Context_<'_>) -> Result<(), Error> {
    let uptime = ctx.data().started_at.elapsed().as_secs();
    let (h, m, s) = (uptime / 3600, (uptime % 3600) / 60, uptime % 60);
    let rss_mb = read_rss_mb()
        .map(|v| format!("{v:.1} MiB"))
        .unwrap_or_else(|| "n/a".into());
    let guild_id = ctx.guild_id().map(|g| g.get());
    let mods: Vec<String> = ctx
        .data()
        .module_names
        .iter()
        .map(|name| {
            let on = guild_id
                .map(|gid| ctx.data().db.is_module_enabled(gid, name))
                .unwrap_or(true);
            if on {
                format!("`{name}`")
            } else {
                format!("~~`{name}`~~")
            }
        })
        .collect();

    let embed = serenity::CreateEmbed::new()
        .title("KappaBot (Rust)")
        .field("Uptime", format!("{h}h {m}m {s}s"), true)
        .field("Memory (RSS)", rss_mb, true)
        .field("Prefix", format!("`{}` & `/`", ctx.data().prefix), true)
        .field("Modules", mods.join(" · "), false)
        .color(0x5865F2);

    ctx.send(poise::CreateReply::default().embed(embed)).await?;
    Ok(())
}

/// Show help for commands
#[poise::command(slash_command, prefix_command)]
async fn help(
    ctx: Context_<'_>,
    #[description = "Specific command to get help for"] command: Option<String>,
) -> Result<(), Error> {
    poise::builtins::help(
        ctx,
        command.as_deref(),
        poise::builtins::HelpConfiguration {
            extra_text_at_bottom: "Tip: Every command works with both `/` and `!`.",
            ..Default::default()
        },
    )
    .await?;
    Ok(())
}

/// Enable, disable, or list modules for this server
#[poise::command(
    slash_command,
    prefix_command,
    guild_only,
    required_permissions = "MANAGE_GUILD",
    subcommands("module_list", "module_enable", "module_disable"),
    subcommand_required
)]
async fn module(_ctx: Context_<'_>) -> Result<(), Error> {
    Ok(())
}

/// List all modules and their status in this server
#[poise::command(slash_command, prefix_command, rename = "list", guild_only)]
async fn module_list(ctx: Context_<'_>) -> Result<(), Error> {
    let gid = ctx.guild_id().unwrap().get();
    let lines: Vec<String> = ctx
        .data()
        .module_names
        .iter()
        .map(|m| {
            let icon = if ctx.data().db.is_module_enabled(gid, m) {
                "✅"
            } else {
                "❌"
            };
            format!("{icon} `{m}`")
        })
        .collect();
    ctx.say(lines.join("\n")).await?;
    Ok(())
}

/// Enable a module in this server
#[poise::command(slash_command, prefix_command, rename = "enable", guild_only)]
async fn module_enable(ctx: Context_<'_>, name: String) -> Result<(), Error> {
    let name_l = name.to_lowercase();
    if !ctx.data().module_names.contains(&name_l.as_str()) {
        ctx.say(format!("Unknown module `{name}`.")).await?;
        return Ok(());
    }
    ctx.data()
        .db
        .set_module_enabled(ctx.guild_id().unwrap().get(), &name_l, true)?;
    ctx.say(format!("Module `{name_l}` **enabled**.")).await?;
    Ok(())
}

/// Disable a module in this server
#[poise::command(slash_command, prefix_command, rename = "disable", guild_only)]
async fn module_disable(ctx: Context_<'_>, name: String) -> Result<(), Error> {
    let name_l = name.to_lowercase();
    if name_l == "core" {
        ctx.say("You can't disable `core`.").await?;
        return Ok(());
    }
    if !ctx.data().module_names.contains(&name_l.as_str()) {
        ctx.say(format!("Unknown module `{name}`.")).await?;
        return Ok(());
    }
    ctx.data()
        .db
        .set_module_enabled(ctx.guild_id().unwrap().get(), &name_l, false)?;
    ctx.say(format!("Module `{name_l}` **disabled**.")).await?;
    Ok(())
}

/// Owner-only: re-register slash commands
#[poise::command(prefix_command, owners_only)]
async fn register(ctx: Context_<'_>) -> Result<(), Error> {
    poise::builtins::register_application_commands_buttons(ctx).await?;
    Ok(())
}

fn read_rss_mb() -> Option<f64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: f64 = rest.split_whitespace().next()?.parse().ok()?;
            return Some(kb / 1024.0);
        }
    }
    None
}
