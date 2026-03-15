# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Overview

claude-web is a browser-based terminal UI for the Claude Code CLI. Rust/Axum backend spawns `claude` as a subprocess per message and streams responses over WebSocket to a single-page terminal-styled frontend.

## Build & Run

```bash
cargo build              # debug build
cargo build --release    # release build
cargo run                # run on http://0.0.0.0:3141
```

No tests, linter, or formatter are configured.

## Architecture

- `src/main.rs` — Axum server with two routes: `GET /` (frontend) and `GET /ws` (WebSocket)
- `static/index.html` — Entire frontend (HTML + CSS + JS, no build step, embedded via `include_str!`)

**WebSocket protocol**: JSON messages with `action` field (client→server) and `type` field (server→client). Client actions: `send`, `new_session`, `list_sessions`, `delete_session`, `rename_session`, `set_working_dir`, `get_history`. Server message types: `sessions`, `session_created`, `history`, `start`, `stream`, `done`, `error`, `ok`.

**Message flow**: On `send`, the server spawns `claude -p --output-format stream-json [--resume <id>] <prompt>` in the session's working directory, parses streaming JSON events (`content_block_delta`, `content_block_start`, `result`), and forwards raw lines to the client. The Claude session ID is captured from the first response and saved for `--resume` continuity.

**Persistence** (`~/.claude-web/`): `sessions.json` for metadata, `history/<session_id>.json` for chat messages.

## Key Design Decisions

- Single HTML file embedded at compile time — no static file serving
- Frontend is a terminal emulator, not a chat UI — inline prompt, monospace, no bubbles
- Working directory is per-session and switchable via top-bar buttons (hardcoded in HTML)
- Claude CLI session IDs captured and reused via `--resume` for multi-turn conversations
