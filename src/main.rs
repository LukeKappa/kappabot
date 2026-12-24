mod db;
mod modules;

use anyhow::{Context, Result};
use db::Db;
use modules::BotModule;
use poise::serenity_prelude as serenity;
use songbird::SerenityInit;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;
use tracing::{error, info};

pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub type Context_<'a> = poise::Context<'a, Data, Error>;

pub struct Data {
    pub db: Arc<Db>,
    pub http: reqwest::Client,
    pub data_dir: PathBuf,
    pub prefix: String,
    pub started_at: Instant,
    pub module_names: Vec<&'static str>,
    pub modules: Vec<Box<dyn BotModule>>,
    pub music: Arc<modules::music::MusicState>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "kappabot=info,poise=warn,serenity=warn".into()),
        )
        .init();

    let token = std::env::var("TOKEN")
        .or_else(|_| std::env::var("DISCORD_TOKEN"))
        .context("Set TOKEN or DISCORD_TOKEN environment variable")?;
    let prefix = std::env::var("PREFIX").unwrap_or_else(|_| "!".to_string());
    let owner_id = std::env::var("OWNER")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok());
    let data_dir = PathBuf::from(std::env::var("DATA_DIR").unwrap_or_else(|_| "./data".into()));

    let db = Arc::new(Db::open(&data_dir.join("bot.db"))?);
    let loaded_modules: Vec<Box<dyn BotModule>> = modules::all_modules();
    let module_names: Vec<&'static str> = loaded_modules.iter().map(|m| m.name()).collect();

    let mut commands = Vec::new();
    for m in &loaded_modules {
        commands.extend(m.commands());
    }

    let prefix_clone = prefix.clone();

    let mut owners = std::collections::HashSet::new();
    if let Some(id) = owner_id {
        owners.insert(serenity::UserId::new(id));
    }

    let framework = poise::Framework::builder()
        .options(poise::FrameworkOptions {
            commands,
            owners,
            prefix_options: poise::PrefixFrameworkOptions {
                prefix: Some(prefix.clone()),
                case_insensitive_commands: true,
                ..Default::default()
            },
            event_handler: |ctx, event, _framework, data| {
                Box::pin(async move {
                    for m in &data.modules {
                        if let Err(e) = m.on_event(ctx, event, data).await {
                            error!(module = m.name(), error = %e, "module event error");
                        }
                    }
                    Ok(())
                })
            },
            on_error: |err| {
                Box::pin(async move {
                    if let Err(e) = poise::builtins::on_error(err).await {
                        error!("Error handling framework error: {e}");
                    }
                })
            },
            ..Default::default()
        })
        .setup(move |ctx, ready, framework| {
            Box::pin(async move {
                info!(
                    user = %ready.user.name,
                    guilds = ready.guilds.len(),
                    modules = ?module_names,
                    "KappaBot connected"
                );
                poise::builtins::register_globally(ctx, &framework.options().commands).await?;
                for g in &ready.guilds {
                    if let Err(e) =
                        poise::builtins::register_in_guild(ctx, &framework.options().commands, g.id)
                            .await
                    {
                        error!(guild = g.id.get(), error = %e, "Failed to register guild slash commands");
                    } else {
                        info!(guild = g.id.get(), "Registered slash commands in guild (instant)");
                    }
                }
                let music = Arc::new(modules::music::MusicState::default());
                Ok(Data {
                    db,
                    http: reqwest::Client::new(),
                    data_dir,
                    prefix: prefix_clone,
                    started_at: Instant::now(),
                    module_names,
                    modules: loaded_modules,
                    music,
                })
            })
        })
        .build();

    let intents = serenity::GatewayIntents::non_privileged()
        | serenity::GatewayIntents::MESSAGE_CONTENT
        | serenity::GatewayIntents::GUILD_MEMBERS;

    let mut client = serenity::ClientBuilder::new(token, intents)
        .framework(framework)
        .register_songbird()
        .await
        .context("Failed to create Discord client")?;

    let shard_manager = client.shard_manager.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        info!("Shutting down cleanly...");
        shard_manager.shutdown_all().await;
    });

    client.start().await.context("Discord client exited with error")?;
    Ok(())
}
