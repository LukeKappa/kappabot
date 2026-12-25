use crate::modules::BotModule;
use crate::{Context_, Data, Error};
use dashmap::DashMap;
use poise::serenity_prelude as serenity;
use rand::seq::SliceRandom;
use serde::Deserialize;
use songbird::driver::Bitrate;
use songbird::events::{CoreEvent, Event, EventContext, EventHandler, TrackEvent};
use songbird::input::core::io::ReadOnlySource;
use songbird::input::{AudioStream, AudioStreamError, ChildContainer, Compose, Input, RawAdapter};
use songbird::tracks::Track;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Command as StdCommand, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tracing::{error, info, warn};

pub struct Module;

#[derive(Clone, Copy, Debug, PartialEq, Eq, poise::ChoiceParameter)]
pub enum LoopMode {
    #[name = "off"]
    Off,
    #[name = "track"]
    Track,
    #[name = "queue"]
    Queue,
}

impl LoopMode {
    pub fn next(self) -> Self {
        match self {
            Self::Off => Self::Track,
            Self::Track => Self::Queue,
            Self::Queue => Self::Off,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Off => "Off",
            Self::Track => "Track 🔂",
            Self::Queue => "Queue 🔁",
        }
    }
}

#[derive(Clone, Debug)]
pub struct GuildMusicState {
    pub loop_mode: LoopMode,
    pub volume: f32,
    pub autoplay: bool,
    pub paused: bool,
    pub last_played: Option<TrackMeta>,
}

impl Default for GuildMusicState {
    fn default() -> Self {
        Self {
            loop_mode: LoopMode::Off,
            volume: 1.0,
            autoplay: false,
            paused: false,
            last_played: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct SearchCandidate {
    pub title: String,
    pub url: String,
    pub duration_secs: Option<u64>,
    pub source_label: String,
}

#[derive(Clone, Debug)]
struct CachedStream {
    resolved: ResolvedStream,
    cached_at: Instant,
}

const YT_WORKER_SCRIPT: &str = r#"
import json, os, sys
sys.path.insert(0, "/usr/local/bin/yt-dlp")
import yt_dlp

cookies = sys.argv[1] if len(sys.argv) > 1 and sys.argv[1] else None

def make_ydl(clients):
    opts = {
        "format": "bestaudio[acodec=opus]/bestaudio/best",
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "cachedir": "/tmp/ytcache",
        "extractor_args": {"youtube": {"player_client": clients, "skip": ["hls", "dash", "translated_subs"]}},
    }
    if cookies and os.path.isfile(cookies):
        opts["cookiefile"] = cookies
    return yt_dlp.YoutubeDL(opts)

ydl_primary = make_ydl(["tv_downgraded"])
ydl_fallback = make_ydl(["web"])
print(json.dumps({"ready": True}), flush=True)

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        req = json.loads(line)
        target = req["target"]
        try:
            info = ydl_primary.extract_info(target, download=False)
        except Exception:
            info = ydl_fallback.extract_info(target, download=False)
        if info and "entries" in info and info["entries"]:
            info = info["entries"][0]
        out = {
            "ok": True,
            "title": info.get("title") or target,
            "webpage_url": info.get("webpage_url") or info.get("original_url") or target,
            "url": info.get("url"),
            "http_headers": info.get("http_headers") or {},
            "duration": info.get("duration"),
            "extractor_key": info.get("extractor_key") or "yt-dlp",
        }
    except Exception as e:
        out = {"ok": False, "error": str(e)}
    print(json.dumps(out), flush=True)
"#;

struct YtWorker {
    _child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    last_used: Instant,
}

impl YtWorker {
    async fn spawn(cookies: Option<&Path>) -> Result<Self, String> {
        let mut cmd = Command::new("python3");
        cmd.args(["-u", "-c", YT_WORKER_SCRIPT]);
        if let Some(c) = cookies {
            cmd.arg(c.to_string_lossy().to_string());
        }
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("failed to spawn yt worker: {e}"))?;
        let stdin = child.stdin.take().ok_or("yt worker stdin unavailable")?;
        let stdout = BufReader::new(child.stdout.take().ok_or("yt worker stdout unavailable")?);
        let mut worker = Self {
            _child: child,
            stdin,
            stdout,
            last_used: Instant::now(),
        };
        let mut ready_line = String::new();
        tokio::time::timeout(Duration::from_secs(15), worker.stdout.read_line(&mut ready_line))
            .await
            .map_err(|_| "yt worker startup timed out".to_string())?
            .map_err(|e| format!("yt worker startup read failed: {e}"))?;
        if !ready_line.contains("\"ready\"") {
            return Err(format!("yt worker failed ready handshake: {}", ready_line.trim()));
        }
        info!("Persistent yt_dlp worker ready");
        Ok(worker)
    }

    async fn extract(&mut self, target: &str) -> Result<ResolvedStream, String> {
        self.last_used = Instant::now();
        let payload = serde_json::json!({ "target": target }).to_string() + "\n";
        self.stdin
            .write_all(payload.as_bytes())
            .await
            .map_err(|e| format!("yt worker write error: {e}"))?;
        self.stdin
            .flush()
            .await
            .map_err(|e| format!("yt worker flush error: {e}"))?;
        let mut line = String::new();
        let n = tokio::time::timeout(Duration::from_secs(25), self.stdout.read_line(&mut line))
            .await
            .map_err(|_| "yt worker timed out".to_string())?
            .map_err(|e| format!("yt worker read error: {e}"))?;
        if n == 0 {
            return Err("yt worker exited unexpectedly".into());
        }
        parse_worker_json(&line, target)
    }
}

fn parse_worker_json(line: &str, target: &str) -> Result<ResolvedStream, String> {
    let json: serde_json::Value =
        serde_json::from_str(line.trim()).map_err(|e| format!("invalid worker json: {e}"))?;
    if !json.get("ok").and_then(|v| v.as_bool()).unwrap_or(false) {
        let err = json
            .get("error")
            .and_then(|v| v.as_str())
            .unwrap_or("yt worker extraction failed");
        if err.contains("Sign in to confirm") {
            return Err("YouTube requires signed-in /data/cookies.txt".into());
        }
        return Err(err.to_string());
    }
    let direct_url = json.get("url").and_then(|v| v.as_str()).map(|s| s.to_string());
    let http_headers = json
        .get("http_headers")
        .and_then(|v| v.as_object())
        .map(|obj| {
            obj.iter()
                .filter_map(|(k, v)| v.as_str().map(|val| format!("{k}: {val}\r\n")))
                .collect::<String>()
        })
        .unwrap_or_default();
    Ok(ResolvedStream {
        title: json
            .get("title")
            .and_then(|v| v.as_str())
            .unwrap_or(target)
            .to_string(),
        webpage_url: json
            .get("webpage_url")
            .and_then(|v| v.as_str())
            .unwrap_or(target)
            .to_string(),
        direct_url,
        http_headers,
        duration_secs: json.get("duration").and_then(|v| v.as_f64()).map(|d| d as u64),
        source_label: json
            .get("extractor_key")
            .and_then(|v| v.as_str())
            .unwrap_or("yt-dlp")
            .to_string(),
    })
}

#[derive(Default)]
pub struct MusicState {
    pub guilds: DashMap<u64, GuildMusicState>,
    pub searches: DashMap<String, Vec<SearchCandidate>>,
    stream_cache: DashMap<String, CachedStream>,
    worker: tokio::sync::Mutex<Option<YtWorker>>,
}

impl MusicState {
    pub fn get_guild(&self, guild_id: u64) -> GuildMusicState {
        self.guilds
            .get(&guild_id)
            .map(|r| r.clone())
            .unwrap_or_default()
    }

    async fn probe_with_worker(
        self: &Arc<Self>,
        target: &str,
        cookies: Option<&Path>,
    ) -> Result<ResolvedStream, String> {
        let mut guard = self.worker.lock().await;
        let spawned_new = if guard.is_none() {
            if let Ok(w) = YtWorker::spawn(cookies).await {
                *guard = Some(w);
                true
            } else {
                false
            }
        } else {
            false
        };
        if spawned_new {
            let music_reaper = Arc::clone(self);
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    let mut g = music_reaper.worker.lock().await;
                    match g.as_ref() {
                        Some(w) if w.last_used.elapsed() >= Duration::from_secs(300) => {
                            *g = None;
                            info!("Shut down idle yt_dlp worker to reclaim RAM");
                            break;
                        }
                        None => break,
                        _ => {}
                    }
                }
            });
        }
        if let Some(worker) = guard.as_mut() {
            match worker.extract(target).await {
                Ok(res) => return Ok(res),
                Err(e) if e.contains("worker") => {
                    warn!(error = %e, "Resetting persistent yt_dlp worker");
                    *guard = None;
                }
                Err(e) => return Err(e),
            }
        }
        drop(guard);
        probe_yt_dlp(target, cookies).await
    }
}

impl BotModule for Module {
    fn name(&self) -> &'static str {
        "music"
    }

    fn commands(&self) -> Vec<poise::Command<Data, Error>> {
        vec![
            play(),
            search(),
            nowplaying(),
            pause(),
            resume(),
            skip(),
            skipto(),
            seek(),
            replay(),
            volume(),
            loop_cmd(),
            shuffle(),
            remove(),
            move_track(),
            clear(),
            autoplay(),
            queue(),
            stop(),
        ]
    }

    fn on_event<'a>(
        &'a self,
        ctx: &'a serenity::Context,
        event: &'a serenity::FullEvent,
        data: &'a Data,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            match event {
                serenity::FullEvent::VoiceStateUpdate { new, .. } => {
                    handle_voice_state(ctx, new).await?;
                }
                serenity::FullEvent::InteractionCreate {
                    interaction: serenity::Interaction::Component(comp),
                } => {
                    if comp.data.custom_id.starts_with("mb:") {
                        handle_player_button(ctx, comp, data).await?;
                    } else if comp.data.custom_id.starts_with("ms:") {
                        handle_search_button(ctx, comp, data).await?;
                    }
                }
                _ => {}
            }
            Ok(())
        })
    }
}

#[derive(Clone, Debug)]
pub struct TrackMeta {
    pub title: String,
    pub source_url: String,
    pub duration_secs: Option<u64>,
    pub requested_by: String,
    pub source_label: String,
}

#[derive(Deserialize)]
struct SpotifyOEmbed {
    title: String,
}

// --- Event Handlers ---

async fn handle_voice_state(
    ctx: &serenity::Context,
    new: &serenity::VoiceState,
) -> Result<(), Error> {
    let Some(guild_id) = new.guild_id else {
        return Ok(());
    };
    let bot_id = ctx.cache.current_user().id;

    if new.user_id == bot_id && new.channel_id.is_none() {
        if let Some(manager) = songbird::get(ctx).await {
            if let Some(h) = manager.get(guild_id) {
                h.lock().await.queue().stop();
            }
            let _ = manager.remove(guild_id).await;
            info!(guild = guild_id.get(), "Bot disconnected from voice; cleaned up handler");
        }
        return Ok(());
    }

    let bot_alone = ctx
        .cache
        .guild(guild_id)
        .map(|guild| {
            let Some(bot_ch) = guild.voice_states.get(&bot_id).and_then(|v| v.channel_id) else {
                return false;
            };
            guild
                .voice_states
                .values()
                .filter(|vs| vs.channel_id == Some(bot_ch) && vs.user_id != bot_id)
                .count()
                == 0
        })
        .unwrap_or(false);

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
}

async fn handle_player_button(
    ctx: &serenity::Context,
    comp: &serenity::ComponentInteraction,
    data: &Data,
) -> Result<(), Error> {
    let Some(guild_id) = comp.guild_id else {
        return Ok(());
    };
    let Some(manager) = songbird::get(ctx).await else {
        return Ok(());
    };
    let action = comp.data.custom_id.strip_prefix("mb:").unwrap_or("");
    match action {
        "toggle" => {
            if let Some(h) = manager.get(guild_id) {
                let handler = h.lock().await;
                if let Some(cur) = handler.queue().current() {
                    let mut entry = data.music.guilds.entry(guild_id.get()).or_default();
                    let now_paused = !entry.paused;
                    entry.paused = now_paused;
                    drop(entry);
                    if now_paused {
                        let _ = cur.pause();
                    } else {
                        let _ = cur.play();
                    }
                    let _ = comp
                        .create_response(
                            &ctx.http,
                            serenity::CreateInteractionResponse::UpdateMessage(
                                serenity::CreateInteractionResponseMessage::new()
                                    .components(vec![player_buttons(now_paused)]),
                            ),
                        )
                        .await;
                    return Ok(());
                }
            }
            let _ = comp
                .create_response(
                    &ctx.http,
                    serenity::CreateInteractionResponse::Message(
                        serenity::CreateInteractionResponseMessage::new()
                            .content("Nothing is playing.")
                            .ephemeral(true),
                    ),
                )
                .await;
        }
        "skip" => {
            if let Some(h) = manager.get(guild_id) {
                let _ = h.lock().await.queue().skip();
                data.music.guilds.entry(guild_id.get()).or_default().paused = false;
            }
            let _ = comp
                .create_response(
                    &ctx.http,
                    serenity::CreateInteractionResponse::UpdateMessage(
                        serenity::CreateInteractionResponseMessage::new()
                            .components(vec![player_buttons(false)]),
                    ),
                )
                .await;
        }
        "loop" => {
            let mut entry = data.music.guilds.entry(guild_id.get()).or_default();
            entry.loop_mode = entry.loop_mode.next();
            let mode = entry.loop_mode;
            drop(entry);
            if let Some(h) = manager.get(guild_id) {
                if let Some(cur) = h.lock().await.queue().current() {
                    if mode == LoopMode::Track {
                        let _ = cur.enable_loop();
                    } else {
                        let _ = cur.disable_loop();
                    }
                }
            }
            let _ = comp
                .create_response(
                    &ctx.http,
                    serenity::CreateInteractionResponse::Message(
                        serenity::CreateInteractionResponseMessage::new()
                            .content(format!("🔁 Loop mode: **{}**", mode.label()))
                            .ephemeral(true),
                    ),
                )
                .await;
        }
        "shuffle" => {
            let text = if let Some(h) = manager.get(guild_id) {
                let count = shuffle_upcoming(&h).await;
                format!("🔀 Shuffled **{count}** upcoming tracks.")
            } else {
                "Queue is empty.".to_string()
            };
            let _ = comp
                .create_response(
                    &ctx.http,
                    serenity::CreateInteractionResponse::Message(
                        serenity::CreateInteractionResponseMessage::new()
                            .content(text)
                            .ephemeral(true),
                    ),
                )
                .await;
        }
        "stop" => {
            if let Some(h) = manager.get(guild_id) {
                h.lock().await.queue().stop();
            }
            data.music.guilds.entry(guild_id.get()).or_default().paused = false;
            let _ = manager.remove(guild_id).await;
            let _ = comp
                .create_response(
                    &ctx.http,
                    serenity::CreateInteractionResponse::UpdateMessage(
                        serenity::CreateInteractionResponseMessage::new()
                            .content("⏹️ Stopped and disconnected.")
                            .components(vec![]),
                    ),
                )
                .await;
        }
        _ => {}
    }
    Ok(())
}

async fn handle_search_button(
    ctx: &serenity::Context,
    comp: &serenity::ComponentInteraction,
    data: &Data,
) -> Result<(), Error> {
    let Some(guild_id) = comp.guild_id else {
        return Ok(());
    };
    let rest = comp.data.custom_id.strip_prefix("ms:").unwrap_or("");
    let mut parts = rest.splitn(2, ':');
    let Some(key) = parts.next() else { return Ok(()) };
    let idx: usize = parts.next().and_then(|s| s.parse().ok()).unwrap_or(99);

    let Some((_, list)) = data.music.searches.remove(key) else {
        let _ = comp
            .create_response(
                &ctx.http,
                serenity::CreateInteractionResponse::Message(
                    serenity::CreateInteractionResponseMessage::new()
                        .content("Search expired—run `/search` again.")
                        .ephemeral(true),
                ),
            )
            .await;
        return Ok(());
    };
    let Some(chosen) = list.get(idx).cloned() else {
        return Ok(());
    };

    let user_ch = ctx
        .cache
        .guild(guild_id)
        .and_then(|g| g.voice_states.get(&comp.user.id).and_then(|v| v.channel_id));
    let Some(channel_id) = user_ch else {
        let _ = comp
            .create_response(
                &ctx.http,
                serenity::CreateInteractionResponse::Message(
                    serenity::CreateInteractionResponseMessage::new()
                        .content("Join a voice channel first!")
                        .ephemeral(true),
                ),
            )
            .await;
        return Ok(());
    };

    let _ = comp.defer(&ctx.http).await;

    let Some(manager) = songbird::get(ctx).await else {
        return Ok(());
    };
    let handler_lock = ensure_voice_connected(&manager, guild_id, channel_id).await?;
    let cookies = cookies_file_path(&data.data_dir);
    let src = best_audio_source(data.http.clone(), chosen.url.clone(), cookies.as_deref());
    let meta = TrackMeta {
        title: chosen.title.clone(),
        source_url: chosen.url,
        duration_secs: chosen.duration_secs,
        requested_by: comp.user.name.clone(),
        source_label: chosen.source_label,
    };
    let pos = enqueue_track(
        &handler_lock,
        &manager,
        guild_id,
        src,
        meta.clone(),
        Arc::clone(&ctx.http),
        comp.channel_id,
        data,
    )
    .await;

    let dur = format_duration(meta.duration_secs);
    let text = if pos <= 1 {
        format!("▶️ Now playing ({}): **{}** (`{dur}`)", meta.source_label, meta.title)
    } else {
        format!("➕ Queued (#{pos}, {}): **{}** (`{dur}`)", meta.source_label, meta.title)
    };
    let _ = comp
        .edit_response(
            &ctx.http,
            serenity::EditInteractionResponse::new()
                .content(text)
                .components(vec![]),
        )
        .await;
    Ok(())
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
            for (state, _) in *list {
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

struct TrackEndHandler {
    manager: Arc<songbird::Songbird>,
    guild_id: serenity::GuildId,
    channel_id: serenity::ChannelId,
    discord_http: Arc<serenity::Http>,
    http: reqwest::Client,
    data_dir: PathBuf,
    music: Arc<MusicState>,
    finished_meta: TrackMeta,
}

#[serenity::async_trait]
impl EventHandler for TrackEndHandler {
    async fn act(&self, _ctx: &EventContext<'_>) -> Option<Event> {
        let state = self.music.get_guild(self.guild_id.get());
        let Some(handler_lock) = self.manager.get(self.guild_id) else {
            return None;
        };

        // Queue loop: re-add the finished track to the back of the queue
        if state.loop_mode == LoopMode::Queue {
            let cookies = cookies_file_path(&self.data_dir);
            let src = best_audio_source(
                self.http.clone(),
                self.finished_meta.source_url.clone(),
                cookies.as_deref(),
            );
            let mut handler = handler_lock.lock().await;
            let handle = handler
                .enqueue(Track::new_with_data(
                    src,
                    Arc::new(self.finished_meta.clone()),
                ))
                .await;
            let _ = handle.set_volume(state.volume);
            let _ = handle.add_event(
                Event::Track(TrackEvent::End),
                TrackEndHandler {
                    manager: Arc::clone(&self.manager),
                    guild_id: self.guild_id,
                    channel_id: self.channel_id,
                    discord_http: Arc::clone(&self.discord_http),
                    http: self.http.clone(),
                    data_dir: self.data_dir.clone(),
                    music: Arc::clone(&self.music),
                    finished_meta: self.finished_meta.clone(),
                },
            );
            return None;
        }

        let is_empty = handler_lock.lock().await.queue().is_empty();
        if !is_empty {
            return None;
        }

        // Autoplay / Radio mode: queue a related track automatically
        if state.autoplay {
            let cookies = cookies_file_path(&self.data_dir);
            let radio_q = format!("{} similar song", self.finished_meta.title);
            if let Ok(resolved) = resolve_playable_fast(
                &self.http,
                &self.music,
                &radio_q,
                false,
                cookies.as_deref(),
            )
            .await
            {
                if resolved.title != self.finished_meta.title {
                    let src = direct_audio_source(self.http.clone(), &resolved, cookies.as_deref());
                    let meta = TrackMeta {
                        title: resolved.title.clone(),
                        source_url: resolved.webpage_url,
                        duration_secs: resolved.duration_secs,
                        requested_by: "Autoplay 📻".into(),
                        source_label: resolved.source_label,
                    };
                    let mut handler = handler_lock.lock().await;
                    let handle = handler
                        .enqueue(Track::new_with_data(src, Arc::new(meta.clone())))
                        .await;
                    let _ = handle.set_volume(state.volume);
                    let _ = handle.add_event(
                        Event::Track(TrackEvent::End),
                        TrackEndHandler {
                            manager: Arc::clone(&self.manager),
                            guild_id: self.guild_id,
                            channel_id: self.channel_id,
                            discord_http: Arc::clone(&self.discord_http),
                            http: self.http.clone(),
                            data_dir: self.data_dir.clone(),
                            music: Arc::clone(&self.music),
                            finished_meta: meta.clone(),
                        },
                    );
                    let _ = self
                        .channel_id
                        .say(&self.discord_http, format!("📻 Autoplay: **{}**", meta.title))
                        .await;
                    return None;
                }
            }
        }

        // Idle timeout: leave after 5 minutes of silence if still empty
        let mgr = Arc::clone(&self.manager);
        let gid = self.guild_id;
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(300)).await;
            if let Some(h) = mgr.get(gid) {
                if h.lock().await.queue().is_empty() {
                    let _ = mgr.remove(gid).await;
                    info!(guild = gid.get(), "Disconnected after 5m idle");
                }
            }
        });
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

// --- Pure Helpers ---

fn format_duration(secs: Option<u64>) -> String {
    match secs {
        Some(s) if s >= 3600 => format!("{}:{:02}:{:02}", s / 3600, (s % 3600) / 60, s % 60),
        Some(s) => format!("{}:{:02}", s / 60, s % 60),
        None => "live".into(),
    }
}

/// Parse `"90"`, `"1:30"`, or `"1:02:05"` into seconds.
fn parse_seek_time(input: &str) -> Option<u64> {
    let s = input.trim();
    if s.is_empty() {
        return None;
    }
    let parts: Vec<&str> = s.split(':').collect();
    match parts.len() {
        1 => parts[0].parse::<u64>().ok(),
        2 => {
            let m = parts[0].parse::<u64>().ok()?;
            let sec = parts[1].parse::<u64>().ok()?;
            if sec < 60 { Some(m * 60 + sec) } else { None }
        }
        3 => {
            let h = parts[0].parse::<u64>().ok()?;
            let m = parts[1].parse::<u64>().ok()?;
            let sec = parts[2].parse::<u64>().ok()?;
            if m < 60 && sec < 60 {
                Some(h * 3600 + m * 60 + sec)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn clamp_volume_pct(pct: u16) -> f32 {
    (pct.min(200) as f32) / 100.0
}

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
        "--cache-dir".into(),
        "/tmp/ytcache".into(),
        "--extractor-args".into(),
        "youtube:player_client=tv_downgraded;skip=hls,dash,translated_subs".into(),
    ];
    if let Some(c) = cookies {
        args.push("--cookies".into());
        args.push(c.to_string_lossy().to_string());
    }
    args
}

fn ion_emoji(name: &str, id: u64) -> serenity::ReactionType {
    serenity::ReactionType::Custom {
        animated: false,
        id: serenity::EmojiId::new(id),
        name: Some(name.to_string()),
    }
}

fn player_buttons(paused: bool) -> serenity::CreateActionRow {
    let toggle_icon = if paused {
        ion_emoji("ion_play", 1585796583767801997)
    } else {
        ion_emoji("ion_pause", 1585796586594639984)
    };
    serenity::CreateActionRow::Buttons(vec![
        serenity::CreateButton::new("mb:toggle")
            .emoji(toggle_icon)
            .style(if paused {
                serenity::ButtonStyle::Primary
            } else {
                serenity::ButtonStyle::Secondary
            }),
        serenity::CreateButton::new("mb:skip")
            .emoji(ion_emoji("ion_skip", 1585796589157613701))
            .style(serenity::ButtonStyle::Secondary),
        serenity::CreateButton::new("mb:loop")
            .emoji(ion_emoji("ion_repeat", 1585796592890544221))
            .style(serenity::ButtonStyle::Secondary),
        serenity::CreateButton::new("mb:shuffle")
            .emoji(ion_emoji("ion_shuffle", 1585796595557994496))
            .style(serenity::ButtonStyle::Secondary),
        serenity::CreateButton::new("mb:stop")
            .emoji(ion_emoji("ion_stop", 1585796598460448929))
            .style(serenity::ButtonStyle::Danger),
    ])
}

async fn shuffle_upcoming(handler_lock: &Arc<tokio::sync::Mutex<songbird::Call>>) -> usize {
    let handler = handler_lock.lock().await;
    let mut shuffled_count = 0usize;
    handler.queue().modify_queue(|q| {
        if q.len() > 2 {
            let mut rest: Vec<_> = q.drain(1..).collect();
            shuffled_count = rest.len();
            rest.shuffle(&mut rand::thread_rng());
            for item in rest {
                q.push_back(item);
            }
        }
    });
    shuffled_count
}

async fn get_user_voice_channel(ctx: Context_<'_>) -> Option<serenity::ChannelId> {
    let guild_id = ctx.guild_id()?;
    let user_id = ctx.author().id;
    let guild = ctx.serenity_context().cache.guild(guild_id)?;
    guild.voice_states.get(&user_id).and_then(|vs| vs.channel_id)
}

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
        if manager.get(guild_id).is_some() && current.is_none() {
            let _ = manager.remove(guild_id).await;
        }
        let handler_lock = manager.join(guild_id, channel_id).await?;
        let mut handler = handler_lock.lock().await;
        handler.set_bitrate(Bitrate::Bits(128_000));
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

#[derive(Clone, Debug)]
struct ResolvedStream {
    title: String,
    webpage_url: String,
    direct_url: Option<String>,
    http_headers: String,
    duration_secs: Option<u64>,
    source_label: String,
}

/// Fast pure-Rust YouTube search (~200ms vs 3-4s in yt-dlp) to grab the top video URL.
async fn fast_yt_search_url(http: &reqwest::Client, query: &str) -> Option<String> {
    let encoded: String = query
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' => (b as char).to_string(),
            b' ' => "+".to_string(),
            _ => format!("%{:02X}", b),
        })
        .collect();
    let url = format!("https://www.youtube.com/results?search_query={encoded}");
    let html = http
        .get(&url)
        .header("User-Agent", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36")
        .header("Accept-Language", "en-US,en;q=0.9")
        .send()
        .await
        .ok()?
        .text()
        .await
        .ok()?;
    extract_first_yt_video_id(&html).map(|id| format!("https://www.youtube.com/watch?v={id}"))
}

fn extract_first_yt_video_id(html: &str) -> Option<String> {
    let needle = r#""videoRenderer":{"videoId":""#;
    let start = html.find(needle)? + needle.len();
    let id = &html[start..start.checked_add(11)?];
    if id.len() == 11 && id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_') {
        Some(id.to_string())
    } else {
        None
    }
}

fn extract_yt_search_results(html: &str, limit: usize) -> Vec<SearchCandidate> {
    let mut results = Vec::new();
    let needle = r#""videoRenderer":{"videoId":""#;
    let mut offset = 0;
    while results.len() < limit {
        let Some(pos) = html[offset..].find(needle) else {
            break;
        };
        let id_start = offset + pos + needle.len();
        let Some(id_end) = id_start.checked_add(11) else {
            break;
        };
        if id_end > html.len() {
            break;
        }
        let id = &html[id_start..id_end];
        offset = id_end;
        if !id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_') {
            continue;
        }
        let window_end = (id_end + 4096).min(html.len());
        let window = &html[id_end..window_end];
        let title_needle = r#""title":{"runs":[{"text":""#;
        let title = if let Some(tp) = window.find(title_needle) {
            let ts = tp + title_needle.len();
            window[ts..]
                .find('"')
                .map(|te| window[ts..ts + te].replace("\\\"", "\"").replace("\\u0026", "&"))
                .unwrap_or_else(|| id.to_string())
        } else {
            id.to_string()
        };
        let dur_needle = r#""lengthText":{"#;
        let duration_secs = window.find(dur_needle).and_then(|dp| {
            let sub = &window[dp..];
            let st_needle = r#""simpleText":""#;
            let sp = sub.find(st_needle)? + st_needle.len();
            let se = sub[sp..].find('"')?;
            parse_seek_time(&sub[sp..sp + se])
        });
        results.push(SearchCandidate {
            title,
            url: format!("https://www.youtube.com/watch?v={id}"),
            duration_secs,
            source_label: "YouTube".into(),
        });
    }
    results
}

async fn resolve_playable(
    music: &Arc<MusicState>,
    query: &str,
    is_url: bool,
    cookies: Option<&Path>,
) -> Result<ResolvedStream, String> {
    let primary_target = if is_url {
        query.to_string()
    } else {
        format!("ytsearch1:{query}")
    };

    match music.probe_with_worker(&primary_target, cookies).await {
        Ok(res) => Ok(res),
        Err(yt_err) => {
            if !is_url {
                warn!(error = %yt_err, query = %query, "YouTube search failed; falling back to SoundCloud");
                let sc_target = format!("scsearch1:{query}");
                match music.probe_with_worker(&sc_target, cookies).await {
                    Ok(mut res) => {
                        res.source_label = "SoundCloud".into();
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

async fn resolve_playable_fast(
    http: &reqwest::Client,
    music: &Arc<MusicState>,
    query: &str,
    is_url: bool,
    cookies: Option<&Path>,
) -> Result<ResolvedStream, String> {
    let cache_key = query.trim().to_lowercase();
    if let Some(entry) = music.stream_cache.get(&cache_key) {
        if entry.cached_at.elapsed() < Duration::from_secs(1800) {
            return Ok(entry.resolved.clone());
        }
    }

    let resolved = if !is_url {
        if let Some(yt_url) = fast_yt_search_url(http, query).await {
            match music.probe_with_worker(&yt_url, cookies).await {
                Ok(r) => r,
                Err(_) => resolve_playable(music, query, false, cookies).await?,
            }
        } else {
            resolve_playable(music, query, false, cookies).await?
        }
    } else {
        resolve_playable(music, query, true, cookies).await?
    };

    music.stream_cache.insert(
        cache_key,
        CachedStream {
            resolved: resolved.clone(),
            cached_at: Instant::now(),
        },
    );
    Ok(resolved)
}

async fn probe_yt_dlp(target: &str, cookies: Option<&Path>) -> Result<ResolvedStream, String> {
    let mut args = build_yt_dlp_args(cookies);
    args.extend(["--skip-download".into(), "--dump-json".into(), target.to_string()]);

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
            return Err("YouTube requires signed-in /data/cookies.txt".into());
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

    let direct_url = json
        .get("url")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let http_headers = json
        .get("http_headers")
        .and_then(|v| v.as_object())
        .map(|obj| {
            obj.iter()
                .filter_map(|(k, v)| v.as_str().map(|val| format!("{k}: {val}\r\n")))
                .collect::<String>()
        })
        .unwrap_or_default();

    Ok(ResolvedStream {
        title: json.get("title").and_then(|v| v.as_str()).unwrap_or(target).to_string(),
        webpage_url: json
            .get("webpage_url")
            .or_else(|| json.get("original_url"))
            .and_then(|v| v.as_str())
            .unwrap_or(target)
            .to_string(),
        direct_url,
        http_headers,
        duration_secs: json.get("duration").and_then(|v| v.as_f64()).map(|d| d as u64),
        source_label: json
            .get("extractor_key")
            .and_then(|v| v.as_str())
            .unwrap_or("yt-dlp")
            .to_string(),
    })
}

async fn search_top5(http: &reqwest::Client, query: &str, cookies: Option<&Path>) -> Vec<SearchCandidate> {
    let encoded: String = query
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' => (b as char).to_string(),
            b' ' => "+".to_string(),
            _ => format!("%{:02X}", b),
        })
        .collect();
    let url = format!("https://www.youtube.com/results?search_query={encoded}");
    if let Ok(resp) = http
        .get(&url)
        .header("User-Agent", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36")
        .header("Accept-Language", "en-US,en;q=0.9")
        .send()
        .await
    {
        if let Ok(html) = resp.text().await {
            let fast = extract_yt_search_results(&html, 5);
            if !fast.is_empty() {
                return fast;
            }
        }
    }
    for (prefix, label) in [("ytsearch5:", "YouTube"), ("scsearch5:", "SoundCloud")] {
        let mut args = vec![
            "--flat-playlist".into(),
            "--dump-single-json".into(),
            "--no-warnings".into(),
        ];
        if let Some(c) = cookies {
            args.push("--cookies".into());
            args.push(c.to_string_lossy().to_string());
        }
        args.push(format!("{prefix}{query}"));

        let Ok(out) = Command::new("yt-dlp").args(&args).output().await else {
            continue;
        };
        if !out.status.success() {
            continue;
        }
        let Ok(json) = serde_json::from_slice::<serde_json::Value>(&out.stdout) else {
            continue;
        };
        let Some(entries) = json.get("entries").and_then(|v| v.as_array()) else {
            continue;
        };
        let mut results = Vec::new();
        for e in entries.iter().take(5) {
            let title = e.get("title").and_then(|v| v.as_str()).unwrap_or("Unknown").to_string();
            let url = e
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
            let dur = e.get("duration").and_then(|v| v.as_f64()).map(|d| d as u64);
            if let Some(u) = url {
                results.push(SearchCandidate {
                    title,
                    url: u,
                    duration_secs: dur,
                    source_label: label.into(),
                });
            }
        }
        if !results.is_empty() {
            return results;
        }
    }
    vec![]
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
    Err("Could not resolve Spotify link — note that personalized 'Made For You' playlists (like Your Top Songs / Discover Weekly) are private to your account. Copy the songs into a normal public playlist and try again!".into())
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

/// Continuous background-prefetching reader (~3 MB / ~8s of 48kHz stereo f32le PCM).
/// Starts playing on the very first chunk (zero startup delay) while downloading ahead
/// to absorb YouTube CDN stalls and HTTP reconnects without audio choppiness.
struct BufferedAudioReader {
    rx: std::sync::Mutex<std::sync::mpsc::Receiver<Vec<u8>>>,
    current: Vec<u8>,
    pos: usize,
}

impl BufferedAudioReader {
    fn new<R: std::io::Read + Send + 'static>(mut inner: R) -> Self {
        // 192 * 16 KiB = 3 MiB (~8.0s of 48kHz stereo f32le PCM at 384 KB/s)
        let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<u8>>(192);
        std::thread::spawn(move || {
            let mut buf = vec![0u8; 16 * 1024];
            loop {
                match inner.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        if tx.send(buf[..n].to_vec()).is_err() {
                            break;
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
        });
        Self {
            rx: std::sync::Mutex::new(rx),
            current: Vec::new(),
            pos: 0,
        }
    }
}

impl std::io::Read for BufferedAudioReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.pos >= self.current.len() {
            let recv = self
                .rx
                .lock()
                .map_err(|_| std::io::Error::other("audio buffer lock poisoned"))?
                .recv();
            match recv {
                Ok(chunk) => {
                    self.current = chunk;
                    self.pos = 0;
                }
                Err(_) => return Ok(0),
            }
        }
        let avail = &self.current[self.pos..];
        let n = avail.len().min(out.len());
        out[..n].copy_from_slice(&avail[..n]);
        self.pos += n;
        Ok(n)
    }
}

/// Fast direct source: streams compressed audio (~3-5 MB total for a song) at full wire speed
/// via reqwest into local RAM (closing YouTube's connection in ~1s so CDN stalls can NEVER
/// happen mid-track), piped into ffmpeg -> BufferedAudioReader -> Songbird.
struct PipedYtDlp {
    http: reqwest::Client,
    url: String,
    direct_url: Option<String>,
    http_headers: String,
    cookies: Option<PathBuf>,
}

fn parse_header_lines(raw: &str) -> Vec<(String, String)> {
    raw.lines()
        .filter_map(|line| {
            let (k, v) = line.split_once(':')?;
            let k = k.trim();
            let v = v.trim();
            if k.is_empty() {
                None
            } else {
                Some((k.to_string(), v.to_string()))
            }
        })
        .collect()
}

#[serenity::async_trait]
impl Compose for PipedYtDlp {
    fn create(
        &mut self,
    ) -> Result<AudioStream<Box<dyn songbird::input::core::io::MediaSource>>, AudioStreamError> {
        let mut yt_args = build_yt_dlp_args(self.cookies.as_deref());
        yt_args.extend(["-o".into(), "-".into(), self.url.clone()]);

        let mut ytdlp = StdCommand::new("yt-dlp")
            .args(&yt_args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| AudioStreamError::Fail(Box::new(e)))?;

        let ytdlp_stdout = ytdlp
            .stdout
            .take()
            .ok_or_else(|| AudioStreamError::Fail("yt-dlp stdout unavailable".into()))?;

        let ffmpeg = StdCommand::new("ffmpeg")
            .args([
                "-hide_banner",
                "-loglevel",
                "error",
                "-probesize",
                "32768",
                "-analyzeduration",
                "0",
                "-i",
                "pipe:0",
                "-f",
                "f32le",
                "-acodec",
                "pcm_f32le",
                "-ar",
                "48000",
                "-ac",
                "2",
                "pipe:1",
            ])
            .stdin(Stdio::from(ytdlp_stdout))
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| AudioStreamError::Fail(Box::new(e)))?;

        // ChildContainer reads from the LAST child's stdout (ffmpeg) and kills all on Drop
        let children = ChildContainer::from(vec![ytdlp, ffmpeg]);
        let buffered = BufferedAudioReader::new(children);
        let raw = RawAdapter::new(ReadOnlySource::new(buffered), 48_000, 2);
        Ok(AudioStream {
            input: Box::new(raw),
        })
    }

    async fn create_async(
        &mut self,
    ) -> Result<AudioStream<Box<dyn songbird::input::core::io::MediaSource>>, AudioStreamError> {
        let Some(ref direct) = self.direct_url else {
            return self.create();
        };

        let mut req = self.http.get(direct);
        for (k, v) in parse_header_lines(&self.http_headers) {
            req = req.header(&k, &v);
        }
        let resp = match req.send().await {
            Ok(r) if r.status().is_success() => r,
            Ok(r) => {
                warn!(status = %r.status(), "Direct stream HTTP error; falling back to yt-dlp pipe");
                return self.create();
            }
            Err(e) => {
                warn!(error = %e, "Direct stream request failed; falling back to yt-dlp pipe");
                return self.create();
            }
        };

        let mut ffmpeg = StdCommand::new("ffmpeg")
            .args([
                "-hide_banner",
                "-loglevel",
                "error",
                "-probesize",
                "32768",
                "-analyzeduration",
                "0",
                "-i",
                "pipe:0",
                "-f",
                "f32le",
                "-acodec",
                "pcm_f32le",
                "-ar",
                "48000",
                "-ac",
                "2",
                "pipe:1",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| AudioStreamError::Fail(Box::new(e)))?;

        let mut ffmpeg_stdin = ffmpeg
            .stdin
            .take()
            .ok_or_else(|| AudioStreamError::Fail("ffmpeg stdin unavailable".into()))?;

        // Buffer up to 32 MiB of compressed audio (~32 minutes of Opus!) in RAM so a normal
        // 3-5 MB song finishes downloading in <1s and closes YouTube's HTTP connection cleanly.
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<u8>>(1024);

        tokio::spawn(async move {
            let mut resp = resp;
            while let Ok(Some(chunk)) = resp.chunk().await {
                if !chunk.is_empty() && tx.send(chunk.to_vec()).await.is_err() {
                    break;
                }
            }
        });

        std::thread::spawn(move || {
            use std::io::Write;
            while let Some(chunk) = rx.blocking_recv() {
                if ffmpeg_stdin.write_all(&chunk).is_err() {
                    break;
                }
            }
        });

        let children = ChildContainer::from(vec![ffmpeg]);
        let buffered = BufferedAudioReader::new(children);
        let raw = RawAdapter::new(ReadOnlySource::new(buffered), 48_000, 2);
        Ok(AudioStream {
            input: Box::new(raw),
        })
    }

    fn should_create_async(&self) -> bool {
        self.direct_url.is_some()
    }
}

fn best_audio_source(
    http: reqwest::Client,
    url: String,
    cookies: Option<&Path>,
) -> Input {
    Input::Lazy(Box::new(PipedYtDlp {
        http,
        url,
        direct_url: None,
        http_headers: String::new(),
        cookies: cookies.map(|p| p.to_path_buf()),
    }))
}

fn direct_audio_source(
    http: reqwest::Client,
    resolved: &ResolvedStream,
    cookies: Option<&Path>,
) -> Input {
    Input::Lazy(Box::new(PipedYtDlp {
        http,
        url: resolved.webpage_url.clone(),
        direct_url: resolved.direct_url.clone(),
        http_headers: resolved.http_headers.clone(),
        cookies: cookies.map(|p| p.to_path_buf()),
    }))
}

#[allow(clippy::too_many_arguments)]
async fn enqueue_track_parts(
    handler_lock: &Arc<tokio::sync::Mutex<songbird::Call>>,
    manager: &Arc<songbird::Songbird>,
    guild_id: serenity::GuildId,
    src: Input,
    meta: TrackMeta,
    discord_http: Arc<serenity::Http>,
    channel_id: serenity::ChannelId,
    http: reqwest::Client,
    data_dir: PathBuf,
    music: Arc<MusicState>,
) -> usize {
    let state = music.get_guild(guild_id.get());
    {
        let mut entry = music.guilds.entry(guild_id.get()).or_default();
        entry.last_played = Some(meta.clone());
    }

    let mut handler = handler_lock.lock().await;
    let handle = handler
        .enqueue(Track::new_with_data(src, Arc::new(meta.clone())))
        .await;
    let _ = handle.set_volume(state.volume);
    if state.loop_mode == LoopMode::Track {
        let _ = handle.enable_loop();
    }
    let _ = handle.add_event(
        Event::Track(TrackEvent::Error),
        TrackErrorNotifier {
            http: Arc::clone(&discord_http),
            channel_id,
            title: meta.title.clone(),
        },
    );
    let _ = handle.add_event(
        Event::Track(TrackEvent::End),
        TrackEndHandler {
            manager: Arc::clone(manager),
            guild_id,
            channel_id,
            discord_http,
            http,
            data_dir,
            music,
            finished_meta: meta,
        },
    );
    handler.queue().len()
}

#[allow(clippy::too_many_arguments)]
async fn enqueue_track(
    handler_lock: &Arc<tokio::sync::Mutex<songbird::Call>>,
    manager: &Arc<songbird::Songbird>,
    guild_id: serenity::GuildId,
    src: Input,
    meta: TrackMeta,
    discord_http: Arc<serenity::Http>,
    channel_id: serenity::ChannelId,
    data: &Data,
) -> usize {
    enqueue_track_parts(
        handler_lock,
        manager,
        guild_id,
        src,
        meta,
        discord_http,
        channel_id,
        data.http.clone(),
        data.data_dir.clone(),
        Arc::clone(&data.music),
    )
    .await
}

// --- Slash & Prefix Commands ---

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
        .ok_or("Songbird not initialized")?;
    let cookies = cookies_file_path(&ctx.data().data_dir);
    let q = query.trim();
    let is_url = q.starts_with("http://") || q.starts_with("https://");
    let requester = ctx.author().name.clone();
    let text_ch = ctx.channel_id();
    let discord_http = Arc::clone(&ctx.serenity_context().http);

    if is_url && q.contains("open.spotify.com/") {
        let (voice_res, sp_res) = tokio::join!(
            ensure_voice_connected(&manager, guild_id, channel_id),
            resolve_spotify(&ctx.data().http, q)
        );
        let handler_lock = voice_res?;
        let tracks = sp_res?;
        let total = tracks.len();
        let mut iter = tracks.into_iter();
        let Some((first_display, first_search)) = iter.next() else {
            ctx.say("❌ Couldn't find any tracks in that Spotify link.").await?;
            return Ok(());
        };
        let Ok(first_resolved) = resolve_playable_fast(
            &ctx.data().http,
            &ctx.data().music,
            &first_search,
            false,
            cookies.as_deref(),
        )
        .await
        else {
            ctx.say("❌ Couldn't find a playable stream for that Spotify link.").await?;
            return Ok(());
        };

        let first_source = first_resolved.source_label.clone();
        let src = direct_audio_source(ctx.data().http.clone(), &first_resolved, cookies.as_deref());
        let meta = TrackMeta {
            title: first_display.clone(),
            source_url: first_resolved.webpage_url,
            duration_secs: first_resolved.duration_secs,
            requested_by: requester.clone(),
            source_label: first_resolved.source_label,
        };
        enqueue_track(
            &handler_lock,
            &manager,
            guild_id,
            src,
            meta,
            Arc::clone(&discord_http),
            text_ch,
            ctx.data(),
        )
        .await;

        let remaining: Vec<(String, String)> = iter.collect();
        if !remaining.is_empty() {
            let bg_handler = Arc::clone(&handler_lock);
            let bg_manager = Arc::clone(&manager);
            let bg_discord_http = Arc::clone(&discord_http);
            let bg_http = ctx.data().http.clone();
            let bg_data_dir = ctx.data().data_dir.clone();
            let bg_music = Arc::clone(&ctx.data().music);
            let bg_cookies = cookies.clone();
            let bg_requester = requester.clone();
            tokio::spawn(async move {
                for (display, search_q) in remaining {
                    if let Ok(resolved) = resolve_playable_fast(
                        &bg_http,
                        &bg_music,
                        &search_q,
                        false,
                        bg_cookies.as_deref(),
                    )
                    .await
                    {
                        let src = direct_audio_source(bg_http.clone(), &resolved, bg_cookies.as_deref());
                        let meta = TrackMeta {
                            title: display,
                            source_url: resolved.webpage_url,
                            duration_secs: resolved.duration_secs,
                            requested_by: bg_requester.clone(),
                            source_label: resolved.source_label,
                        };
                        enqueue_track_parts(
                            &bg_handler,
                            &bg_manager,
                            guild_id,
                            src,
                            meta,
                            Arc::clone(&bg_discord_http),
                            text_ch,
                            bg_http.clone(),
                            bg_data_dir.clone(),
                            Arc::clone(&bg_music),
                        )
                        .await;
                    }
                }
            });
        }

        if total == 1 {
            ctx.send(
                poise::CreateReply::default()
                    .content(format!("▶️ Playing from Spotify ({first_source}): **{first_display}**"))
                    .components(vec![player_buttons(false)]),
            )
            .await?;
        } else {
            ctx.send(
                poise::CreateReply::default()
                    .content(format!(
                        "📃 Playing **{first_display}** now — queueing **{}** more Spotify tracks in the background!",
                        total - 1
                    ))
                    .components(vec![player_buttons(false)]),
            )
            .await?;
        }
        return Ok(());
    }

    if is_url && (q.contains("youtube.com/playlist") || q.contains("&list=")) {
        let (voice_res, pl_res) = tokio::join!(
            ensure_voice_connected(&manager, guild_id, channel_id),
            expand_yt_playlist(q, cookies.as_deref())
        );
        let handler_lock = voice_res?;
        if let Some(entries) = pl_res {
            let count = entries.len();
            let mut iter = entries.into_iter();
            let (first_title, first_url) = iter.next().unwrap();
            let first_src = match resolve_playable_fast(
                &ctx.data().http,
                &ctx.data().music,
                &first_url,
                true,
                cookies.as_deref(),
            )
            .await
            {
                Ok(r) => direct_audio_source(ctx.data().http.clone(), &r, cookies.as_deref()),
                Err(_) => best_audio_source(ctx.data().http.clone(), first_url.clone(), cookies.as_deref()),
            };
            enqueue_track(
                &handler_lock,
                &manager,
                guild_id,
                first_src,
                TrackMeta {
                    title: first_title.clone(),
                    source_url: first_url,
                    duration_secs: None,
                    requested_by: requester.clone(),
                    source_label: "YouTube".into(),
                },
                Arc::clone(&discord_http),
                text_ch,
                ctx.data(),
            )
            .await;

            for (title, url) in iter {
                let src = best_audio_source(ctx.data().http.clone(), url.clone(), cookies.as_deref());
                let meta = TrackMeta {
                    title,
                    source_url: url,
                    duration_secs: None,
                    requested_by: requester.clone(),
                    source_label: "YouTube".into(),
                };
                enqueue_track(
                    &handler_lock,
                    &manager,
                    guild_id,
                    src,
                    meta,
                    Arc::clone(&discord_http),
                    text_ch,
                    ctx.data(),
                )
                .await;
            }
            ctx.send(
                poise::CreateReply::default()
                    .content(format!("📃 Queued **{count}** playlist tracks (starting with **{first_title}**)"))
                    .components(vec![player_buttons(false)]),
            )
            .await?;
            return Ok(());
        }
    }

    let (voice_res, resolved_res) = tokio::join!(
        ensure_voice_connected(&manager, guild_id, channel_id),
        resolve_playable_fast(
            &ctx.data().http,
            &ctx.data().music,
            q,
            is_url,
            cookies.as_deref(),
        )
    );
    let handler_lock = voice_res?;
    let resolved = match resolved_res {
        Ok(r) => r,
        Err(err) => {
            ctx.say(format!("❌ Could not play `{q}`: {err}")).await?;
            return Ok(());
        }
    };

    let src = direct_audio_source(ctx.data().http.clone(), &resolved, cookies.as_deref());
    let dur = format_duration(resolved.duration_secs);
    let meta = TrackMeta {
        title: resolved.title.clone(),
        source_url: resolved.webpage_url,
        duration_secs: resolved.duration_secs,
        requested_by: requester,
        source_label: resolved.source_label.clone(),
    };
    let pos = enqueue_track(
        &handler_lock,
        &manager,
        guild_id,
        src,
        meta.clone(),
        discord_http,
        text_ch,
        ctx.data(),
    )
    .await;

    let label = if pos <= 1 {
        format!("▶️ Now playing ({}): **{}** (`{dur}`)", meta.source_label, meta.title)
    } else {
        format!("➕ Queued (#{pos}, {}): **{}** (`{dur}`)", meta.source_label, meta.title)
    };
    ctx.send(
        poise::CreateReply::default()
            .content(label)
            .components(vec![player_buttons(false)]),
    )
    .await?;
    Ok(())
}

/// Search top 5 results and pick with buttons
#[poise::command(slash_command, prefix_command, guild_only)]
async fn search(
    ctx: Context_<'_>,
    #[description = "Song or artist to search for"]
    #[rest]
    query: String,
) -> Result<(), Error> {
    ctx.defer().await?;
    let cookies = cookies_file_path(&ctx.data().data_dir);
    let results = search_top5(&ctx.data().http, query.trim(), cookies.as_deref()).await;
    if results.is_empty() {
        ctx.say(format!("No results found for `{query}`.")).await?;
        return Ok(());
    }

    let key = format!("{}-{}", ctx.author().id.get(), ctx.id());
    let lines: Vec<String> = results
        .iter()
        .enumerate()
        .map(|(i, c)| format!("**{}.** {} (`{}` · {})", i + 1, c.title, format_duration(c.duration_secs), c.source_label))
        .collect();
    let buttons: Vec<serenity::CreateButton> = (0..results.len())
        .map(|i| {
            serenity::CreateButton::new(format!("ms:{key}:{i}"))
                .label(format!("{}", i + 1))
                .style(serenity::ButtonStyle::Primary)
        })
        .collect();
    ctx.data().music.searches.insert(key, results);

    let embed = serenity::CreateEmbed::new()
        .title(format!("Search: {query}"))
        .description(lines.join("\n"))
        .color(0x5865F2);
    ctx.send(
        poise::CreateReply::default()
            .embed(embed)
            .components(vec![serenity::CreateActionRow::Buttons(buttons)]),
    )
    .await?;
    Ok(())
}

/// Show the currently playing track with interactive controls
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
    let state = ctx.data().music.get_guild(guild_id.get());
    let pos_secs = handle.get_info().await.ok().map(|i| i.position.as_secs());
    let progress = format!(
        "{} / {}",
        format_duration(pos_secs),
        format_duration(meta.duration_secs)
    );
    let embed = serenity::CreateEmbed::new()
        .title(&meta.title)
        .url(&meta.source_url)
        .field("Progress", progress, true)
        .field("Volume", format!("{}%", (state.volume * 100.0).round() as u16), true)
        .field("Loop", state.loop_mode.label(), true)
        .field("Autoplay", if state.autoplay { "On 📻" } else { "Off" }, true)
        .field("Source", &meta.source_label, true)
        .field("Requested by", &meta.requested_by, true)
        .color(0x5865F2);
    ctx.send(
        poise::CreateReply::default()
            .embed(embed)
            .components(vec![player_buttons(state.paused)]),
    )
    .await?;
    Ok(())
}

/// Seek the current track (e.g. `1:30` or `90`)
#[poise::command(slash_command, prefix_command, guild_only)]
async fn seek(
    ctx: Context_<'_>,
    #[description = "Timestamp (e.g. 1:30 or 90)"] timestamp: String,
) -> Result<(), Error> {
    let Some(secs) = parse_seek_time(&timestamp) else {
        ctx.say("Invalid timestamp. Use seconds (`90`) or `mm:ss` (`1:30`).").await?;
        return Ok(());
    };
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context()).await.ok_or("Songbird not initialized")?;
    let Some(h) = manager.get(guild_id) else {
        ctx.say("Nothing is playing.").await?;
        return Ok(());
    };
    let Some(cur) = h.lock().await.queue().current() else {
        ctx.say("Nothing is playing.").await?;
        return Ok(());
    };
    match cur.seek_async(Duration::from_secs(secs)).await {
        Ok(_) => ctx.say(format!("⏩ Seeked to `{}`.", format_duration(Some(secs)))).await?,
        Err(e) => ctx.say(format!("❌ Seek failed (stream may not be seekable): {e}")).await?,
    };
    Ok(())
}

/// Restart the current track from 0:00
#[poise::command(slash_command, prefix_command, guild_only)]
async fn replay(ctx: Context_<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context()).await.ok_or("Songbird not initialized")?;
    let Some(h) = manager.get(guild_id) else {
        ctx.say("Nothing is playing.").await?;
        return Ok(());
    };
    let Some(cur) = h.lock().await.queue().current() else {
        ctx.say("Nothing is playing.").await?;
        return Ok(());
    };
    match cur.seek_async(Duration::ZERO).await {
        Ok(_) => ctx.say("⏮️ Replaying from `0:00`.").await?,
        Err(e) => ctx.say(format!("❌ Replay failed: {e}")).await?,
    };
    Ok(())
}

/// Set playback volume (0 to 200%)
#[poise::command(slash_command, prefix_command, aliases("vol"), guild_only)]
async fn volume(
    ctx: Context_<'_>,
    #[description = "Volume percentage (0-200, default 100)"] percent: u16,
) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let vol = clamp_volume_pct(percent);
    {
        let mut entry = ctx.data().music.guilds.entry(guild_id.get()).or_default();
        entry.volume = vol;
    }
    if let Some(manager) = songbird::get(ctx.serenity_context()).await {
        if let Some(h) = manager.get(guild_id) {
            if let Some(cur) = h.lock().await.queue().current() {
                let _ = cur.set_volume(vol);
            }
        }
    }
    ctx.say(format!("🔊 Volume set to **{}%**.", percent.min(200))).await?;
    Ok(())
}

/// Set loop mode (off, track, or queue)
#[poise::command(slash_command, prefix_command, rename = "loop", guild_only)]
async fn loop_cmd(
    ctx: Context_<'_>,
    #[description = "Loop mode: off, track, or queue"] mode: LoopMode,
) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    {
        let mut entry = ctx.data().music.guilds.entry(guild_id.get()).or_default();
        entry.loop_mode = mode;
    }
    if let Some(manager) = songbird::get(ctx.serenity_context()).await {
        if let Some(h) = manager.get(guild_id) {
            if let Some(cur) = h.lock().await.queue().current() {
                if mode == LoopMode::Track {
                    let _ = cur.enable_loop();
                } else {
                    let _ = cur.disable_loop();
                }
            }
        }
    }
    ctx.say(format!("🔁 Loop mode set to **{}**.", mode.label())).await?;
    Ok(())
}

/// Shuffle upcoming tracks in the queue
#[poise::command(slash_command, prefix_command, guild_only)]
async fn shuffle(ctx: Context_<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context()).await.ok_or("Songbird not initialized")?;
    let Some(h) = manager.get(guild_id) else {
        ctx.say("Queue is empty.").await?;
        return Ok(());
    };
    let count = shuffle_upcoming(&h).await;
    if count == 0 {
        ctx.say("Need at least 2 upcoming tracks to shuffle.").await?;
    } else {
        ctx.say(format!("🔀 Shuffled **{count}** upcoming tracks.")).await?;
    }
    Ok(())
}

/// Remove a track from the upcoming queue (1-based index)
#[poise::command(slash_command, prefix_command, aliases("rm"), guild_only)]
async fn remove(
    ctx: Context_<'_>,
    #[description = "Track number from /queue (1 = next up)"] index: usize,
) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context()).await.ok_or("Songbird not initialized")?;
    let Some(h) = manager.get(guild_id) else {
        ctx.say("Queue is empty.").await?;
        return Ok(());
    };
    let removed_title = {
        let handler = h.lock().await;
        let mut title = None;
        handler.queue().modify_queue(|q| {
            if index >= 1 && index < q.len() {
                if let Some(item) = q.remove(index) {
                    title = Some(item.handle().data::<TrackMeta>().title.clone());
                }
            }
        });
        title
    };
    match removed_title {
        Some(t) => ctx.say(format!("🗑️ Removed **#{index}**: **{t}**.")).await?,
        None => ctx.say(format!("Invalid queue index `{index}`.")).await?,
    };
    Ok(())
}

/// Move a track in the upcoming queue from one position to another
#[poise::command(slash_command, prefix_command, rename = "move", guild_only)]
async fn move_track(
    ctx: Context_<'_>,
    #[description = "Current position (1 = next up)"] from: usize,
    #[description = "New position (1 = next up)"] to: usize,
) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context()).await.ok_or("Songbird not initialized")?;
    let Some(h) = manager.get(guild_id) else {
        ctx.say("Queue is empty.").await?;
        return Ok(());
    };
    let ok = {
        let handler = h.lock().await;
        let mut moved = false;
        handler.queue().modify_queue(|q| {
            if from >= 1 && to >= 1 && from < q.len() && to < q.len() {
                if let Some(item) = q.remove(from) {
                    q.insert(to, item);
                    moved = true;
                }
            }
        });
        moved
    };
    if ok {
        ctx.say(format!("↕️ Moved track **#{from}** → **#{to}**.")).await?;
    } else {
        ctx.say("Invalid positions (check `/queue`).").await?;
    }
    Ok(())
}

/// Clear all upcoming tracks (keeps current track playing)
#[poise::command(slash_command, prefix_command, guild_only)]
async fn clear(ctx: Context_<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context()).await.ok_or("Songbird not initialized")?;
    let Some(h) = manager.get(guild_id) else {
        ctx.say("Queue is empty.").await?;
        return Ok(());
    };
    let cleared = {
        let handler = h.lock().await;
        let mut n = 0usize;
        handler.queue().modify_queue(|q| {
            if q.len() > 1 {
                n = q.len() - 1;
                q.truncate(1);
            }
        });
        n
    };
    ctx.say(format!("🧹 Cleared **{cleared}** upcoming track(s).")).await?;
    Ok(())
}

/// Skip directly to track #N in the queue
#[poise::command(slash_command, prefix_command, guild_only)]
async fn skipto(
    ctx: Context_<'_>,
    #[description = "Track number from /queue (1 = next up)"] index: usize,
) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context()).await.ok_or("Songbird not initialized")?;
    let Some(h) = manager.get(guild_id) else {
        ctx.say("Queue is empty.").await?;
        return Ok(());
    };
    let ok = {
        let handler = h.lock().await;
        let mut valid = false;
        handler.queue().modify_queue(|q| {
            if index >= 1 && index < q.len() {
                q.drain(1..index);
                valid = true;
            }
        });
        if valid {
            let _ = handler.queue().skip();
        }
        valid
    };
    if ok {
        ctx.say(format!("⏭️ Skipped to **#{index}**.")).await?;
    } else {
        ctx.say(format!("Invalid queue index `{index}`.")).await?;
    }
    Ok(())
}

/// Toggle Autoplay / Radio mode (queues similar songs when queue ends)
#[poise::command(slash_command, prefix_command, aliases("radio"), guild_only)]
async fn autoplay(ctx: Context_<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let mut entry = ctx.data().music.guilds.entry(guild_id.get()).or_default();
    entry.autoplay = !entry.autoplay;
    let on = entry.autoplay;
    drop(entry);
    ctx.say(format!(
        "📻 Autoplay is now **{}**.",
        if on { "ON" } else { "OFF" }
    ))
    .await?;
    Ok(())
}

/// Skip the current track
#[poise::command(slash_command, prefix_command, aliases("s", "next"), guild_only)]
async fn skip(ctx: Context_<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context()).await.ok_or("Songbird not initialized")?;
    let Some(h) = manager.get(guild_id) else {
        ctx.say("Not in a voice channel.").await?;
        return Ok(());
    };
    let _ = h.lock().await.queue().skip();
    ctx.say("⏭️ Skipped.").await?;
    Ok(())
}

/// Pause playback
#[poise::command(slash_command, prefix_command, guild_only)]
async fn pause(ctx: Context_<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context()).await.ok_or("Songbird not initialized")?;
    let Some(h) = manager.get(guild_id) else {
        ctx.say("Not in a voice channel.").await?;
        return Ok(());
    };
    if let Some(cur) = h.lock().await.queue().current() {
        let _ = cur.pause();
    }
    ctx.data().music.guilds.entry(guild_id.get()).or_default().paused = true;
    ctx.say("⏸️ Paused.").await?;
    Ok(())
}

/// Resume playback
#[poise::command(slash_command, prefix_command, guild_only)]
async fn resume(ctx: Context_<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context()).await.ok_or("Songbird not initialized")?;
    let Some(h) = manager.get(guild_id) else {
        ctx.say("Not in a voice channel.").await?;
        return Ok(());
    };
    if let Some(cur) = h.lock().await.queue().current() {
        let _ = cur.play();
    }
    ctx.data().music.guilds.entry(guild_id.get()).or_default().paused = false;
    ctx.say("▶️ Resumed.").await?;
    Ok(())
}

/// Show the current music queue
#[poise::command(slash_command, prefix_command, aliases("q"), guild_only)]
async fn queue(ctx: Context_<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context()).await.ok_or("Songbird not initialized")?;
    let Some(h) = manager.get(guild_id) else {
        ctx.say("Queue is empty.").await?;
        return Ok(());
    };
    let tracks = h.lock().await.queue().current_queue();
    if tracks.is_empty() {
        ctx.say("Queue is empty.").await?;
        return Ok(());
    }
    let state = ctx.data().music.get_guild(guild_id.get());

    let mut lines = Vec::new();
    for (idx, handle) in tracks.iter().take(15).enumerate() {
        let meta = handle.data::<TrackMeta>();
        let dur = format_duration(meta.duration_secs);
        let line = if idx == 0 {
            format!("▶️ **{}** (`{dur}`, {}) — *{}*", meta.title, meta.source_label, meta.requested_by)
        } else {
            format!("**{}.** {} (`{dur}`) — *{}*", idx, meta.title, meta.requested_by)
        };
        lines.push(line);
    }
    if tracks.len() > 15 {
        lines.push(format!("...and {} more", tracks.len() - 15));
    }

    let embed = serenity::CreateEmbed::new()
        .title("Music Queue")
        .description(lines.join("\n"))
        .footer(serenity::CreateEmbedFooter::new(format!(
            "Loop: {} • Volume: {}% • Autoplay: {}",
            state.loop_mode.label(),
            (state.volume * 100.0).round() as u16,
            if state.autoplay { "On" } else { "Off" }
        )))
        .color(0x5865F2);
    ctx.send(
        poise::CreateReply::default()
            .embed(embed)
            .components(vec![player_buttons(state.paused)]),
    )
    .await?;
    Ok(())
}

/// Stop playback, clear queue, and leave voice channel
#[poise::command(slash_command, prefix_command, aliases("leave", "dc"), guild_only)]
async fn stop(ctx: Context_<'_>) -> Result<(), Error> {
    let guild_id = ctx.guild_id().unwrap();
    let manager = songbird::get(ctx.serenity_context()).await.ok_or("Songbird not initialized")?;
    if let Some(h) = manager.get(guild_id) {
        h.lock().await.queue().stop();
    }
    let _ = manager.remove(guild_id).await;
    ctx.say("⏹️ Stopped and disconnected.").await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seek_time_parsing() {
        assert_eq!(parse_seek_time("90"), Some(90));
        assert_eq!(parse_seek_time("1:30"), Some(90));
        assert_eq!(parse_seek_time("0:05"), Some(5));
        assert_eq!(parse_seek_time("1:02:05"), Some(3725));
        assert_eq!(parse_seek_time("1:99"), None);
        assert_eq!(parse_seek_time("abc"), None);
        assert_eq!(parse_seek_time(""), None);
    }

    #[test]
    fn loop_mode_cycle() {
        assert_eq!(LoopMode::Off.next(), LoopMode::Track);
        assert_eq!(LoopMode::Track.next(), LoopMode::Queue);
        assert_eq!(LoopMode::Queue.next(), LoopMode::Off);
    }

    #[test]
    fn volume_clamping() {
        assert_eq!(clamp_volume_pct(0), 0.0);
        assert_eq!(clamp_volume_pct(100), 1.0);
        assert_eq!(clamp_volume_pct(250), 2.0);
    }

    #[test]
    fn voice_rejoin_logic_handles_kick_move_and_same_channel() {
        assert!(needs_voice_join(None, 12345));
        assert!(needs_voice_join(Some(99999), 12345));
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
    fn fast_yt_video_id_extraction() {
        let html = r#"stuff "videoRenderer":{"videoId":"BbWBRnDK_AE","thumbnail":...}"#;
        assert_eq!(extract_first_yt_video_id(html).as_deref(), Some("BbWBRnDK_AE"));
        assert_eq!(extract_first_yt_video_id("no video here"), None);
    }

    #[test]
    fn fast_yt_search_top5_extraction() {
        let html = r#"{"videoRenderer":{"videoId":"BbWBRnDK_AE","title":{"runs":[{"text":"Radiohead - Nude"}]},"lengthText":{"simpleText":"4:17"}}},{"videoRenderer":{"videoId":"dQw4w9WgXcQ","title":{"runs":[{"text":"Rick Astley"}]},"lengthText":{"simpleText":"3:33"}}}"#;
        let res = extract_yt_search_results(html, 5);
        assert_eq!(res.len(), 2);
        assert_eq!(res[0].title, "Radiohead - Nude");
        assert_eq!(res[0].duration_secs, Some(257));
        assert_eq!(res[1].url, "https://www.youtube.com/watch?v=dQw4w9WgXcQ");
    }

    #[test]
    fn worker_json_parsing() {
        let ok = r#"{"ok":true,"title":"Nude","webpage_url":"https://youtu.be/BbWBRnDK_AE","url":"https://rr1.googlevideo.com/x","http_headers":{"User-Agent":"ua"},"duration":257.0,"extractor_key":"Youtube"}"#;
        let parsed = parse_worker_json(ok, "q").unwrap();
        assert_eq!(parsed.title, "Nude");
        assert_eq!(parsed.direct_url.as_deref(), Some("https://rr1.googlevideo.com/x"));
        assert_eq!(parsed.duration_secs, Some(257));
        assert!(parsed.http_headers.contains("User-Agent: ua\r\n"));

        let err = r#"{"ok":false,"error":"Sign in to confirm you're not a bot"}"#;
        assert!(parse_worker_json(err, "q").unwrap_err().contains("cookies.txt"));
    }

    #[test]
    fn buffered_audio_reader_streams_exact_bytes() {
        use std::io::Read;
        let payload: Vec<u8> = (0..50_000u32).map(|i| (i % 251) as u8).collect();
        let mut reader = BufferedAudioReader::new(std::io::Cursor::new(payload.clone()));
        let mut out = Vec::new();
        reader.read_to_end(&mut out).unwrap();
        assert_eq!(out, payload);
    }

    #[test]
    fn duration_formatting() {
        assert_eq!(format_duration(Some(0)), "0:00");
        assert_eq!(format_duration(Some(65)), "1:05");
        assert_eq!(format_duration(Some(3665)), "1:01:05");
        assert_eq!(format_duration(None), "live");
    }
}
