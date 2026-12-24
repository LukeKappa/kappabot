# KappaBot (Rust)

Lightweight, extensible Discord bot built with **Serenity + Poise + SQLite** (~10–15 MiB RAM).

## Included Modules
- `core`: `/ping`, `/status` (uptime, RSS memory, loaded modules), `/help`, `/module [list|enable|disable]`, `!register`
- `mod`: `/cleanup`, `/warn`, `/warnings`, `/clearwarnings`, `/kick`, `/ban`
- `custom_commands`: `/cc [add|remove|list]` + runtime `!trigger` responses stored in SQLite

All commands work with both `/` slash commands and `!` prefix commands.

## Adding a New Module
1. Create `src/modules/my_feature.rs` implementing `BotModule` (`name()`, `commands()`, optional `on_event()`).
2. Add `pub mod my_feature;` and `Box::new(my_feature::Module)` to `src/modules/mod.rs`.
3. Rebuild (`cargo build --release` or `docker compose up -d --build`).

## Running Locally or with Docker
```bash
cp .env.example .env   # set TOKEN=...
docker compose up -d --build
```
