use crate::modules::BotModule;
use crate::{Context_, Data, Error};
use poise::serenity_prelude as serenity;
use serde::Deserialize;
use songbird::driver::Bitrate;
use songbird::events::{CoreEvent, Event, EventContext, EventHandler, TrackEvent};
use songbird::input::YoutubeDl;
use songbird::tracks::Track;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use tokio::process::Command;
use tracing::{error, info, warn};

pub struct Module;

impl BotModule for Module {
    fn name(&self) -> &'static str {
        "music"
    }

    fn commands(&self) -> Vec<poise::Command<Data, Error>> {
        vec![play(), skip(), pause(), resume(), queue(), nowplaying(), stop()]
    }

    /// Auto-disconnect cleanly if everyone leaves the voice channel
    fn on_event<'a>(
        &'a self,
        ctx: &'a serenity::Context,
        event: &'a serenity::FullEvent,
        _data: &'a Data,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            let serenity::FullEvent::VoiceStateUpdate { new, .. } = event else {
                return Ok(());
            };
            let Some(guild_id) = new.guild_id else {
                return Ok(());
            };
            let bot_id = ctx.cache.current_user().id;

            // If the bot itself was kicked/disconnected, clean up its voice state & queue
            if new.user_id == bot_id && new.channel_id.is_none() {
                if let Some(manager) = songbird::get(ctx).await {
                    if let Some(h) = manager.get(guild_id) {
                        h.lock().await.queue().stop();
                    }
                    let _ = manager.remove(guild_id).await;
                    info!(guild = guild_id.get(), "Bot disconnected from voice; cleaned up stale handler");
                }
                return Ok(());
            }

            // If bot is alone in its current voice channel, leave cleanly
            let bot_alone = ctx.cache.guild(guild_id).map(|guild| {
                let Some(bot_ch) = guild.voice_states.get(&bot_id).and_then(|v| v.channel_id) else {
                    return false;
                };
                let non_bot_count = guild
                    .voice_states
                    .values()
                    .filter(|vs| vs.channel_id == Some(bot_ch) && vs.user_id != bot_id)
                    .count();
                non_bot_count == 0
            }).unwrap_or(false);

            if bot_alone {
                if let Some(manager) = songbird::get(ctx).await {
                    if let Some(h) = manager.get(guild_id) {
                        h.lock().await.queue().stop();
                    }
                    let _ = manager.remove(guild_id).await;
                    info!(guild = guild_id.get(), "Left empty voice channel");
                }
            }
            Ok(())
        })
    }
}

#[derive(Clone, Debug)]
struct TrackMeta {
    title: String,
    source_url: Option<String>,
    duration_secs: Option<u64>,
    requested_by: String,
    source_label: String,
}

#[derive(Deserialize)]
struct SpotifyOEmbed {
    title: String,
}

struct TrackErrorNotifier {
    http: Arc<serenity::Http>,
    channel_id: serenity::ChannelId,
    title: String,
}

#[serenity::async_trait]
impl EventHandler for TrackErrorNotifier {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        if let EventContext::Track(list) = ctx {
            for (state, _handle) in *list {
                error!(title = %self.title, playing = ?state.playing, "Track playback error");
            }
            let _ = self
                .channel_id
                .say(
                    &self.http,
                    format!("⚠️ Failed to play **{}** (stream error or blocked by source).", self.title),
                )
                .await;
        }
        None
    }
}

struct DisconnectCleaner {
    manager: Arc<songbird::Songbird>,
    guild_id: serenity::GuildId,
}

#[serenity::async_trait]
impl EventHandler for DisconnectCleaner {
    async fn act(&self, _ctx: &EventContext<'_>) -> Option<Event> {
        warn!(guild = self.guild_id.get(), "Voice driver disconnected; cleaning up");
        if let Some(h) = self.manager.get(self.guild_id) {
            h.lock().await.queue().stop();
        }
        let _ = self.manager.remove(self.guild_id).await;
        None
    }
}

fn format_duration(secs: Option<u64>) -> String {
    match secs {
        Some(s) => format!("{}:{:02}", s / 60, s % 60),
        None => "live".into(),
    }
}

/// Pure helper so we can unit-test rejoin/move/kicked logic cleanly.
fn needs_voice_join(current_channel: Option<u64>, target_channel: u64) -> bool {
    current_channel != Some(target_channel)
}

fn cookies_file_path(data_dir: &Path) -> Option<PathBuf> {
    let p = data_dir.join("cookies.txt");
    if p.is_file() { Some(p) } else { None }
}

fn build_yt_dlp_args(cookies: Option<&Path>) -> Vec<String> {
    let mut args = vec![
        "-f".into(),
        "bestaudio[acodec=opus]/bestaudio/best".into(),
        "--no-playlist".into(),
        "--no-warnings".into(),
    ];
    if let Some(c) = cookies {
        args.push("--cookies".into());
        args.push(c.to_string_lossy().to_string());
    }
    args
}

async fn get_user_voice_channel(ctx: Context_<'_>) -> Option<serenity::ChannelId> {
    let guild_id = ctx.guild_id()?;
    let user_id = ctx.author().id;
    let guild = ctx.serenity_context().cache.guild(guild_id)?;
    guild
        .voice_states
        .get(&user_id)
        .and_then(|vs| vs.channel_id)
}

/// Always ensures the bot is actively connected to `channel_id` (rejoining if kicked,
/// disconnected, or if the user moved to a different voice channel).
async fn ensure_voice_connected(
    manager: &Arc<songbird::Songbird>,
    guild_id: serenity::GuildId,
    channel_id: serenity::ChannelId,
) -> Result<Arc<tokio::sync::Mutex<songbird::Call>>, Error> {
    let current = if let Some(h) = manager.get(guild_id) {
        h.lock().await.current_channel().map(|c| c.0.get())
    } else {
        None
    };

    if needs_voice_join(current, channel_id.get()) {
        // Clean up any stale disconnected handler before joining
        if manager.get(guild_id).is_some() && current.is_none() {
            let _ = manager.remove(guild_id).await;
        }
        let handler_lock = manager.join(guild_id, channel_id).await?;
        let mut handler = handler_lock.lock().await;
        handler.set_bitrate(Bitrate::Max);
        handler.remove_all_global_events();
        handler.add_global_event(
            Event::Core(CoreEvent::DriverDisconnect),
            DisconnectCleaner {
                manager: Arc::clone(manager),
                guild_id,
            },
        );
        drop(handler);
        Ok(handler_lock)
    } else {
        Ok(manager.get(guild_id).unwrap())
    }
}

struct ResolvedStream {
    title: String,
    webpage_url: String,
    duration_secs: Option<u64>,
    source_label: String,
}

/// Probe a URL or search query via yt-dlp once so we fail fast with a clear error
/// (and automatically fall back to SoundCloud if YouTube blocks search without cookies).
async fn resolve_playable(
    query: &str,
    is_url: bool,
    cookies: Option<&Path>,
) -> Result<ResolvedStream, String> {
    let primary_target = if is_url {
        query.to_string()
    } else {
        format!("ytsearch1:{query}")
    };

    match probe_yt_dlp(&primary_target, cookies).await {
        Ok(res) => Ok(res),
        Err(yt_err) => {
            if !is_url {
                warn!(error = %yt_err, query = %query, "YouTube search failed; falling back to SoundCloud");
                let sc_target = format!("scsearch1:{query}");
                match probe_yt_dlp(&sc_target, cookies).await {
                    Ok(mut res) => {
                        res.source_label = "SoundCloud (YT fallback)".into();
                        return Ok(res);
                    }
                    Err(sc_err) => {
                        return Err(format!(
                            "YouTube failed ({yt_err}) and SoundCloud fallback failed ({sc_err})."
                        ));
                    }
                }
            }
            Err(yt_err)
        }
    }
}

async fn probe_yt_dlp(target: &str, cookies: Option<&Path>) -> Result<ResolvedStream, String> {
    let mut args = build_yt_dlp_args(cookies);
    args.extend([
        "--skip-download".into(),
        "--dump-json".into(),
        target.to_string(),
    ]);

    let out = Command::new("yt-dlp")
        .args(&args)
        .output()
        .await
        .map_err(|e| format!("failed to run yt-dlp: {e}"))?;

    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let first_err = stderr
            .lines()
            .find(|l| l.contains("ERROR:"))
            .unwrap_or_else(|| stderr.trim())
            .to_string();
        if first_err.contains("Sign in to confirm") {
            return Err("YouTube requires cookies on this IP (add /data/cookies.txt)".into());
        }
        return Err(if first_err.is_empty() {
            "yt-dlp returned no playable stream".into()
        } else {
            first_err
        });
    }

    let stdout = String::from_utf8_lossy(&out.stdout);
    let first_line = stdout
        .lines()
        .find(|l| l.trim_start().starts_with('{'))
        .ok_or_else(|| "yt-dlp returned empty JSON".to_string())?;
    let json: serde_json::Value =
        serde_json::from_str(first_line).map_err(|e| format!("invalid yt-dlp json: {e}"))?;

    let title = json
        .get("title")
        .and_then(|v| v.as_str())
        .unwrap_or(target)
        .to_string();
    let webpage_url = json
        .get("webpage_url")
        .or_else(|| json.get("original_url"))
        .and_then(|v| v.as_str())
        .unwrap_or(target)
        .to_string();
    let duration_secs = json.get("duration").and_then(|v| v.as_f64()).map(|d| d as u64);
    let extractor = json
        .get("extractor_key")
        .and_then(|v| v.as_str())
        .unwrap_or("yt-dlp")
        .to_string();

    Ok(ResolvedStream {
        title,
        webpage_url,
        duration_secs,
        source_label: extractor,
    })
}

async fn resolve_spotify(http: &reqwest::Client, url: &str) -> Result<Vec<(String, String)>, Error> {
    let clean = url.split('?').next().unwrap_or(url);

    if let Some(track_id) = extract_spotify_id(clean, "track") {
        let embed_url = format!("https://open.spotify.com/embed/track/{track_id}");
        if let Ok(html) = http.get(&embed_url).send().await?.text().await {
            if let Some(items) = parse_spotify_next_data(&html) {
                if !items.is_empty() {
                    return Ok(items);
                }
            }
        }
        let oembed_url = format!("https://open.spotify.com/oembed?url={clean}");
        if let Ok(resp) = http.get(&oembed_url).send().await {
            if let Ok(oe) = resp.json::<SpotifyOEmbed>().await {
                return Ok(vec![(oe.title.clone(), oe.title)]);
            }
        }
    }

    for kind in ["playlist", "album"] {
        if let Some(id) = extract_spotify_id(clean, kind) {
            let embed_url = format!("https://open.spotify.com/embed/{kind}/{id}");
            let html = http.get(&embed_url).send().await?.text().await?;
            if let Some(items) = parse_spotify_next_data(&html) {
                if !items.is_empty() {
                    return Ok(items);
                }
            }
        }
    }

    Err("Could not resolve Spotify link (make sure the track/playlist is public).".into())
}

fn extract_spotify_id(url: &str, kind: &str) -> Option<String> {
    let needle = format!("/{kind}/");
    let idx = url.find(&needle)?;
    let rest = &url[idx + needle.len()..];
    let id = rest.split('/').next()?.trim();
    if id.is_empty() { None } else { Some(id.to_string()) }
}

fn parse_spotify_next_data(html: &str) -> Option<Vec<(String, String)>> {
    let marker = r#"id="__NEXT_DATA__" type="application/json">"#;
    let start = html.find(marker)? + marker.len();
    let end = html[start..].find("</script>")? + start;
    let json: serde_json::Value = serde_json::from_str(&html[start..end]).ok()?;
    let entity = json.pointer("/props/pageProps/state/data/entity")?;

    if let Some(list) = entity.get("trackList").and_then(|v| v.as_array()) {
        let mut out = Vec::new();
        for t in list.iter().take(50) {
            let title = t.get("title").and_then(|v| v.as_str()).unwrap_or("");
            let artist = t.get("subtitle").and_then(|v| v.as_str()).unwrap_or("");
            if !title.is_empty() {
                let display = if artist.is_empty() {
                    title.to_string()
                } else {
                    format!("{artist} - {title}")
                };
                out.push((display.clone(), display));
            }
        }
        if !out.is_empty() {
            return Some(out);
        }
    }

    let title = entity.get("name").or_else(|| entity.get("title"))?.as_str()?;
    let artist = entity
        .pointer("/artists/0/name")
        .or_else(|| entity.get("subtitle"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let display = if artist.is_empty() {
        title.to_string()
    } else {
        format!("{artist} - {title}")
    };
    Some(vec![(display.clone(), display)])
}

async fn expand_yt_playlist(url: &str, cookies: Option<&Path>) -> Option<Vec<(String, String)>> {
    let mut args = vec![
        "--flat-playlist".into(),
        "--playlist-end".into(),
        "50".into(),
        "--dump-single-json".into(),
        "--no-warnings".into(),
    ];
    if let Some(c) = cookies {
        args.push("--cookies".into());
        args.push(c.to_string_lossy().to_string());
    }
    args.push(url.to_string());

    let out = Command::new("yt-dlp").args(&args).output().await.ok()?;
    if !out.status.success() {
        return None;
    }
    let json: serde_json::Value = serde_json::from_slice(&out.stdout).ok()?;
    let entries = json.get("entries")?.as_array()?;
    let mut results = Vec::new();
    for e in entries {
        let title = e.get("title").and_then(|v| v.as_str()).unwrap_or("Unknown").to_string();
        let entry_url = e
            .get("url")
            .or_else(|| e.get("webpage_url"))
            .and_then(|v| v.as_str())
            .map(|u| {
                if u.starts_with("http") {
                    u.to_string()
                } else {
                    format!("https://www.youtube.com/watch?v={u}")
                }
            });
        if let Some(u) = entry_url {
            results.push((title, u));
        }
    }
    if results.is_empty() { None } else { Some(results) }
}

fn best_audio_source(
    http: reqwest::Client,
    url: String,
    cookies: Option<&Path>,
) -> YoutubeDl<'static> {
    YoutubeDl::new(http, url).user_args(build_yt_dlp_args(cookies))
}

async fn enqueue_with_error_hook(
    handler_lock: &Arc<tokio::sync::Mutex<songbird::Call>>,
    src: YoutubeDl<'static>,
    meta: TrackMeta,
    http: Arc<serenity::Http>,
    channel_id: serenity::ChannelId,
) -> usize {
    let title = meta.title.clone();
    let mut handler = handler_lock.lock().await;
    let handle = handler
        .enqueue(Track::new_with_data(src.into(), Arc::new(meta)))
        .await;
    let _ = handle.add_event(
        Event::Track(TrackEvent::Error),
        TrackErrorNotifier {
            http,
            channel_id,
            title,
        },
    );
    handler.queue().len()
}

/// Play YouTube, Spotify, SoundCloud, or any URL/search query at max audio fidelity
#[poise::command(slash_command, prefix_command, aliases("p"), guild_only)]
async fn play(
    ctx: Context_<'_>,
    #[description = "Spotify/YouTube/SoundCloud/any URL or search query"]
    #[rest]
    query: String,
) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    if !ctx.data().db.is_module_enabled(guild_id.get(), "music") {
        return Ok(());
    }

    let Some(channel_id) = get_user_voice_channel(ctx).await else {
        ctx.say("Join a voice channel first!").await?;
        return Ok(());
    };

    ctx.defer().await?;

    let manager = songbird::get(ctx.serenity_context())
        .await
        .ok_or("Songbird voice manager not initialized")?;

    let handler_lock = ensure_voice_connected(&manager, guild_id, channel_id).await?;
    let cookies = cookies_file_path(&ctx.data().data_dir);
    let q = query.trim();
    let is_url = q.starts_with("http://") || q.starts_with("https://");
    let requester = ctx.author().name.clone();
    let text_ch = ctx.channel_id();
    let discord_http = Arc::clone(&ctx.serenity_context().http);

    // 1. Spotify track / album / playlist
    if is_url && q.contains("open.spotify.com/") {
        let tracks = resolve_spotify(&ctx.data().http, q).await?;
        let mut queued = 0usize;
        let mut first_title = String::new();
        let mut first_source = String::new();

        for (display, search_q) in tracks {
            if let Ok(resolved) = resolve_playable(&search_q, false, cookies.as_deref()).await {
                if queued == 0 {
                    first_title = display.clone();
                    first_source = resolved.source_label.clone();
                }
                let src = best_audio_source(
                    ctx.data().http.clone(),
                    resolved.webpage_url.clone(),
                    cookies.as_deref(),
                );
                let meta = TrackMeta {
                    title: display,
                    source_url: Some(resolved.webpage_url),
                    duration_secs: resolved.duration_secs,
                    requested_by: requester.clone(),
                    source_label: resolved.source_label,
                };
                enqueue_with_error_hook(
                    &handler_lock,
                    src,
                    meta,
                    Arc::clone(&discord_http),
                    text_ch,
                )
                .await;
                queued += 1;
            }
        }

        if queued == 0 {
            ctx.say("❌ Couldn't find a playable stream for that Spotify link.").await?;
        } else if queued == 1 {
            ctx.say(format!("▶️ Queued from Spotify ({first_source}): **{first_title}**"))
                .await?;
        } else {
            ctx.say(format!(
                "📃 Queued **{queued}** tracks from Spotify (starting with **{first_title}**)"
            ))
            .await?;
        }
        return Ok(());
    }

    // 2. YouTube playlist
    if is_url && (q.contains("youtube.com/playlist") || q.contains("&list=")) {
        if let Some(entries) = expand_yt_playlist(q, cookies.as_deref()).await {
            let count = entries.len();
            let first_title = entries[0].0.clone();
            for (title, url) in entries {
                let src = best_audio_source(ctx.data().http.clone(), url.clone(), cookies.as_deref());
                let meta = TrackMeta {
                    title,
                    source_url: Some(url),
                    duration_secs: None,
                    requested_by: requester.clone(),
                    source_label: "YouTube".into(),
                };
                enqueue_with_error_hook(
                    &handler_lock,
                    src,
                    meta,
                    Arc::clone(&discord_http),
                    text_ch,
                )
                .await;
            }
            ctx.say(format!(
                "📃 Queued **{count}** tracks from playlist (starting with **{first_title}**)"
            ))
            .await?;
            return Ok(());
        }
    }

    // 3. Single URL or search query (with automatic YT -> SoundCloud fallback on search)
    let resolved = match resolve_playable(q, is_url, cookies.as_deref()).await {
        Ok(r) => r,
        Err(err) => {
            ctx.say(format!("❌ Could not play `{q}`: {err}")).await?;
            return Ok(());
        }
    };

    let src = best_audio_source(
        ctx.data().http.clone(),
        resolved.webpage_url.clone(),
        cookies.as_deref(),
    );
    let dur = format_duration(resolved.duration_secs);
    let title = resolved.title.clone();
    let source_label = resolved.source_label.clone();
    let meta = TrackMeta {
        title: title.clone(),
        source_url: Some(resolved.webpage_url),
        duration_secs: resolved.duration_secs,
        requested_by: requester,
        source_label: source_label.clone(),
    };
    let pos = enqueue_with_error_hook(&handler_lock, src, meta, discord_http, text_ch).await;

    let label = if pos <= 1 {
        format!("▶️ Now playing ({source_label}): **{title}** (`{dur}`)")
    } else {
        format!("➕ Queued (#{pos}, {source_label}): **{title}** (`{dur}`)")
    };
    ctx.say(label).await?;
    Ok(())
}

/// Show the currently playing track
#[poise::command(slash_command, prefix_command, aliases("np"), guild_only)]
async fn nowplaying(ctx: Context_<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context())
        .await
        .ok_or("Songbird not initialized")?;
    let Some(handler_lock) = manager.get(guild_id) else {
        ctx.say("Nothing is playing.").await?;
        return Ok(());
    };
    let current = handler_lock.lock().await.queue().current();
    let Some(handle) = current else {
        ctx.say("Nothing is playing.").await?;
        return Ok(());
    };
    let meta = handle.data::<TrackMeta>();
    let dur = format_duration(meta.duration_secs);
    let url_part = meta
        .source_url
        .as_deref()
        .map(|u| format!("\n{u}"))
        .unwrap_or_default();
    ctx.say(format!(
        "▶️ **{}** (`{dur}`, {}) — requested by *{}*{url_part}",
        meta.title, meta.source_label, meta.requested_by
    ))
    .await?;
    Ok(())
}

/// Skip the current track
#[poise::command(slash_command, prefix_command, aliases("s", "next"), guild_only)]
async fn skip(ctx: Context_<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context())
        .await
        .ok_or("Songbird not initialized")?;
    let Some(handler_lock) = manager.get(guild_id) else {
        ctx.say("Not in a voice channel.").await?;
        return Ok(());
    };
    let _ = handler_lock.lock().await.queue().skip();
    ctx.say("⏭️ Skipped.").await?;
    Ok(())
}

/// Pause playback
#[poise::command(slash_command, prefix_command, guild_only)]
async fn pause(ctx: Context_<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context())
        .await
        .ok_or("Songbird not initialized")?;
    let Some(handler_lock) = manager.get(guild_id) else {
        ctx.say("Not in a voice channel.").await?;
        return Ok(());
    };
    let _ = handler_lock.lock().await.queue().pause();
    ctx.say("⏸️ Paused.").await?;
    Ok(())
}

/// Resume playback
#[poise::command(slash_command, prefix_command, guild_only)]
async fn resume(ctx: Context_<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context())
        .await
        .ok_or("Songbird not initialized")?;
    let Some(handler_lock) = manager.get(guild_id) else {
        ctx.say("Not in a voice channel.").await?;
        return Ok(());
    };
    let _ = handler_lock.lock().await.queue().resume();
    ctx.say("▶️ Resumed.").await?;
    Ok(())
}

/// Show the current music queue
#[poise::command(slash_command, prefix_command, aliases("q"), guild_only)]
async fn queue(ctx: Context_<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context())
        .await
        .ok_or("Songbird not initialized")?;
    let Some(handler_lock) = manager.get(guild_id) else {
        ctx.say("Queue is empty.").await?;
        return Ok(());
    };
    let tracks = handler_lock.lock().await.queue().current_queue();
    if tracks.is_empty() {
        ctx.say("Queue is empty.").await?;
        return Ok(());
    }

    let mut lines = Vec::new();
    for (idx, handle) in tracks.iter().take(15).enumerate() {
        let meta = handle.data::<TrackMeta>();
        let dur = format_duration(meta.duration_secs);
        let line = if idx == 0 {
            format!("▶️ **{}** (`{dur}`, {}) — *{}*", meta.title, meta.source_label, meta.requested_by)
        } else {
            format!("{}. {} (`{dur}`) — *{}*", idx, meta.title, meta.requested_by)
        };
        lines.push(line);
    }
    if tracks.len() > 15 {
        lines.push(format!("...and {} more", tracks.len() - 15));
    }

    let embed = serenity::CreateEmbed::new()
        .title("Music Queue")
        .description(lines.join("\n"))
        .color(0x5865F2);
    ctx.send(poise::CreateReply::default().embed(embed)).await?;
    Ok(())
}

/// Stop playback, clear queue, and leave voice channel
#[poise::command(slash_command, prefix_command, aliases("leave", "dc"), guild_only)]
async fn stop(ctx: Context_<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context())
        .await
        .ok_or("Songbird not initialized")?;
    if let Some(handler_lock) = manager.get(guild_id) {
        handler_lock.lock().await.queue().stop();
    }
    let _ = manager.remove(guild_id).await;
    ctx.say("⏹️ Stopped and disconnected.").await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn voice_rejoin_logic_handles_kick_move_and_same_channel() {
        // Kicked / disconnected -> must rejoin
        assert!(needs_voice_join(None, 12345));
        // User moved to another voice channel -> must move
        assert!(needs_voice_join(Some(99999), 12345));
        // Already in the same channel -> no rejoin needed
        assert!(!needs_voice_join(Some(12345), 12345));
    }

    #[test]
    fn yt_dlp_args_include_opus_and_optional_cookies() {
        let base = build_yt_dlp_args(None);
        assert!(base.contains(&"bestaudio[acodec=opus]/bestaudio/best".to_string()));
        assert!(!base.contains(&"--cookies".to_string()));

        let with_cookies = build_yt_dlp_args(Some(Path::new("/data/cookies.txt")));
        assert!(with_cookies.contains(&"--cookies".to_string()));
        assert!(with_cookies.contains(&"/data/cookies.txt".to_string()));
    }

    #[test]
    fn cookies_file_detection() {
        let dir = std::env::temp_dir().join(format!("kappabot_cookies_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        assert!(cookies_file_path(&dir).is_none());
        std::fs::write(dir.join("cookies.txt"), "# Netscape HTTP Cookie File\n").unwrap();
        assert!(cookies_file_path(&dir).is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn spotify_id_extraction() {
        assert_eq!(
            extract_spotify_id("https://open.spotify.com/track/4cOdK2wGLETKBW3PvgPWqT", "track").as_deref(),
            Some("4cOdK2wGLETKBW3PvgPWqT")
        );
        assert_eq!(
            extract_spotify_id("https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M/extra", "playlist").as_deref(),
            Some("37i9dQZF1DXcBWIGoYBM5M")
        );
        assert_eq!(extract_spotify_id("https://youtube.com/watch?v=abc", "track"), None);
    }

    #[test]
    fn spotify_next_data_single_and_playlist() {
        let single_html = r#"<script id="__NEXT_DATA__" type="application/json">{"props":{"pageProps":{"state":{"data":{"entity":{"name":"Never Gonna Give You Up","artists":[{"name":"Rick Astley"}]}}}}}}</script>"#;
        let single = parse_spotify_next_data(single_html).unwrap();
        assert_eq!(single.len(), 1);
        assert_eq!(single[0].0, "Rick Astley - Never Gonna Give You Up");

        let pl_html = r#"<script id="__NEXT_DATA__" type="application/json">{"props":{"pageProps":{"state":{"data":{"entity":{"trackList":[{"title":"Song A","subtitle":"Artist 1"},{"title":"Song B","subtitle":"Artist 2"}]}}}}}}</script>"#;
        let pl = parse_spotify_next_data(pl_html).unwrap();
        assert_eq!(pl.len(), 2);
        assert_eq!(pl[1].0, "Artist 2 - Song B");
    }

    #[test]
    fn duration_formatting() {
        assert_eq!(format_duration(Some(0)), "0:00");
        assert_eq!(format_duration(Some(65)), "1:05");
        assert_eq!(format_duration(None), "live");
    }
}
