use crate::modules::BotModule;
use crate::{Context_, Data, Error};
use poise::serenity_prelude as serenity;
use serde::Deserialize;
use songbird::driver::Bitrate;
use songbird::input::{Compose, YoutubeDl};
use songbird::tracks::Track;
use std::sync::Arc;
use tokio::process::Command;

pub struct Module;

impl BotModule for Module {
    fn name(&self) -> &'static str {
        "music"
    }

    fn commands(&self) -> Vec<poise::Command<Data, Error>> {
        vec![play(), skip(), pause(), resume(), queue(), nowplaying(), stop()]
    }
}

#[derive(Clone, Debug)]
struct TrackMeta {
    title: String,
    source_url: Option<String>,
    duration_secs: Option<u64>,
    requested_by: String,
}

#[derive(Deserialize)]
struct SpotifyOEmbed {
    title: String,
}

fn format_duration(secs: Option<u64>) -> String {
    match secs {
        Some(s) => format!("{}:{:02}", s / 60, s % 60),
        None => "live".into(),
    }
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

/// Resolve Spotify track / album / playlist URLs into YouTube search queries
/// without requiring Spotify API credentials.
async fn resolve_spotify(http: &reqwest::Client, url: &str) -> Result<Vec<(String, String)>, Error> {
    // Strip query string (?si=...)
    let clean = url.split('?').next().unwrap_or(url);

    // Track: fast embed page parse for "Track - Artist" (fallback to oEmbed)
    if let Some(track_id) = extract_spotify_id(clean, "track") {
        let embed_url = format!("https://open.spotify.com/embed/track/{track_id}");
        if let Ok(html) = http.get(&embed_url).send().await?.text().await {
            if let Some(items) = parse_spotify_next_data(&html) {
                if !items.is_empty() {
                    return Ok(items);
                }
            }
        }
        // Fallback: Spotify oEmbed
        let oembed_url = format!("https://open.spotify.com/oembed?url={clean}");
        if let Ok(resp) = http.get(&oembed_url).send().await {
            if let Ok(oe) = resp.json::<SpotifyOEmbed>().await {
                return Ok(vec![(oe.title.clone(), format!("{} audio", oe.title))]);
            }
        }
    }

    // Playlist or Album: parse embed __NEXT_DATA__ trackList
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
    if id.is_empty() {
        None
    } else {
        Some(id.to_string())
    }
}

fn parse_spotify_next_data(html: &str) -> Option<Vec<(String, String)>> {
    let marker = r#"id="__NEXT_DATA__" type="application/json">"#;
    let start = html.find(marker)? + marker.len();
    let end = html[start..].find("</script>")? + start;
    let json: serde_json::Value = serde_json::from_str(&html[start..end]).ok()?;
    let entity = json.pointer("/props/pageProps/state/data/entity")?;

    // Playlist / Album have `trackList`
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
                out.push((display.clone(), format!("{display} audio")));
            }
        }
        if !out.is_empty() {
            return Some(out);
        }
    }

    // Single track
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
    Some(vec![(display.clone(), format!("{display} audio"))])
}

/// Expand a YouTube playlist URL into individual video URLs (up to 50)
async fn expand_yt_playlist(url: &str) -> Option<Vec<(String, String)>> {
    let out = Command::new("yt-dlp")
        .args([
            "--flat-playlist",
            "--playlist-end",
            "50",
            "--dump-single-json",
            "--no-warnings",
            url,
        ])
        .output()
        .await
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let json: serde_json::Value = serde_json::from_slice(&out.stdout).ok()?;
    let entries = json.get("entries")?.as_array()?;
    let mut results = Vec::new();
    for e in entries {
        let title = e
            .get("title")
            .and_then(|v| v.as_str())
            .unwrap_or("Unknown")
            .to_string();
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

fn best_audio_source(http: reqwest::Client, query_or_url: String, is_url: bool) -> YoutubeDl<'static> {
    let src = if is_url {
        YoutubeDl::new(http, query_or_url)
    } else {
        YoutubeDl::new_search(http, query_or_url)
    };
    // Prefer native 48kHz Opus (YouTube itag 251) -> zero resampling loss + lowest CPU
    src.user_args(vec![
        "-f".into(),
        "bestaudio[acodec=opus]/bestaudio/best".into(),
        "--no-playlist".into(),
    ])
}

/// Play YouTube, Spotify, SoundCloud, or any URL/search query at max audio fidelity
#[poise::command(slash_command, prefix_command, aliases("p"), guild_only)]
async fn play(
    ctx: Context_<'_>,
    #[description = "Spotify/YouTube/any URL or search query"]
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

    let handler_lock = if let Some(h) = manager.get(guild_id) {
        h
    } else {
        let h = manager.join(guild_id, channel_id).await?;
        // Set max Opus bitrate allowed by the voice channel
        h.lock().await.set_bitrate(Bitrate::Max);
        h
    };

    let q = query.trim();
    let is_url = q.starts_with("http://") || q.starts_with("https://");
    let requester = ctx.author().name.clone();

    // 1. Spotify track / album / playlist
    if is_url && q.contains("open.spotify.com/") {
        let tracks = resolve_spotify(&ctx.data().http, q).await?;
        let count = tracks.len();
        let first_title = tracks[0].0.clone();
        let mut handler = handler_lock.lock().await;
        for (display, search_q) in tracks {
            let src = best_audio_source(ctx.data().http.clone(), search_q, false);
            let meta = Arc::new(TrackMeta {
                title: display,
                source_url: Some(q.to_string()),
                duration_secs: None,
                requested_by: requester.clone(),
            });
            handler.enqueue(Track::new_with_data(src.into(), meta)).await;
        }
        let msg = if count == 1 {
            format!("▶️ Queued from Spotify: **{first_title}**")
        } else {
            format!("📃 Queued **{count}** tracks from Spotify (starting with **{first_title}**)")
        };
        ctx.say(msg).await?;
        return Ok(());
    }

    // 2. YouTube playlist
    if is_url && (q.contains("youtube.com/playlist") || q.contains("&list=")) {
        if let Some(entries) = expand_yt_playlist(q).await {
            let count = entries.len();
            let first_title = entries[0].0.clone();
            let mut handler = handler_lock.lock().await;
            for (title, url) in entries {
                let src = best_audio_source(ctx.data().http.clone(), url.clone(), true);
                let meta = Arc::new(TrackMeta {
                    title,
                    source_url: Some(url),
                    duration_secs: None,
                    requested_by: requester.clone(),
                });
                handler.enqueue(Track::new_with_data(src.into(), meta)).await;
            }
            ctx.say(format!(
                "📃 Queued **{count}** tracks from playlist (starting with **{first_title}**)"
            ))
            .await?;
            return Ok(());
        }
    }

    // 3. Any single URL (YouTube, SoundCloud, Bandcamp, direct mp3/flac/opus, etc.) or search query
    let mut src = best_audio_source(ctx.data().http.clone(), q.to_string(), is_url);
    let aux = src.aux_metadata().await.ok();
    let title = aux
        .as_ref()
        .and_then(|m| m.title.clone())
        .unwrap_or_else(|| q.to_string());
    let source_url = aux.as_ref().and_then(|m| m.source_url.clone());
    let duration_secs = aux.as_ref().and_then(|m| m.duration.map(|d| d.as_secs()));

    let meta = Arc::new(TrackMeta {
        title: title.clone(),
        source_url,
        duration_secs,
        requested_by: requester,
    });
    let mut handler = handler_lock.lock().await;
    handler.enqueue(Track::new_with_data(src.into(), meta)).await;
    let pos = handler.queue().len();
    drop(handler);

    let dur = format_duration(duration_secs);
    let label = if pos <= 1 {
        format!("▶️ Now playing: **{title}** (`{dur}`)")
    } else {
        format!("➕ Queued (#{pos}): **{title}** (`{dur}`)")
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
        "▶️ **{}** (`{dur}`) — requested by *{}*{url_part}",
        meta.title, meta.requested_by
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
    let handler = handler_lock.lock().await;
    let _ = handler.queue().skip();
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
    let handler = handler_lock.lock().await;
    let _ = handler.queue().pause();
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
    let handler = handler_lock.lock().await;
    let _ = handler.queue().resume();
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
    let tracks = {
        let handler = handler_lock.lock().await;
        handler.queue().current_queue()
    };
    if tracks.is_empty() {
        ctx.say("Queue is empty.").await?;
        return Ok(());
    }

    let mut lines = Vec::new();
    for (idx, handle) in tracks.iter().take(15).enumerate() {
        let meta = handle.data::<TrackMeta>();
        let dur = format_duration(meta.duration_secs);
        let line = if idx == 0 {
            format!("▶️ **{}** (`{dur}`) — *{}*", meta.title, meta.requested_by)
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
