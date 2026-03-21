# claude-web

Web-based terminal UI for [Claude Code](https://claude.ai/code) — use the Claude CLI from your phone (or any browser) over Tailscale.

## What it does

- Spawns `claude -p --output-format stream-json` per message
- Streams responses in real-time over WebSocket
- Multi-session support with `--resume` for conversation continuity
- Persistent chat history saved to `~/.claude-web/`
- Terminal-style UI — monospace, inline prompt, no chat bubbles

## Stack

- **Backend**: Rust, Axum, WebSocket
- **Frontend**: Single HTML file, vanilla JS, no build step
- **Requires**: `claude` CLI installed and authenticated

## Getting Started

### Prerequisites

- [Rust](https://rustup.rs/) (stable toolchain)
- [Claude Code CLI](https://claude.ai/code) installed and locally authenticated — run `claude` once in your terminal to complete the auth flow before starting the server

### Install & Run

```bash
git clone https://github.com/saurabh150/claude-web.git && cd claude-web
cargo build --release
./target/release/claude-web
```

Server starts on `http://0.0.0.0:3141`.

### Quick Start

1. Open `http://localhost:3141` in your browser (or `http://<tailscale-ip>:3141` from your phone)
2. Click **+** in the sidebar to create a new session
3. Type a prompt and hit Enter — responses stream in real-time
4. Use the top-bar buttons to switch the session's working directory
5. Sessions persist across restarts — click a session in the sidebar to resume it

### Development

```bash
cargo run                # run in debug mode with hot recompile
```

Note: the frontend HTML is embedded at compile time via `include_str!`, so changes to `static/index.html` require recompilation.

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                        Browser                              │
│  ┌───────────────────────────────────────────────────────┐  │
│  │  static/index.html (terminal UI)                      │  │
│  │                                                       │  │
│  │  ┌─────────┐  ┌──────────────┐  ┌─────────────────┐  │  │
│  │  │ Sidebar │  │  Top Bar     │  │  Terminal Area   │  │  │
│  │  │Sessions │  │  Dir Switch  │  │  Stream output   │  │  │
│  │  │ List    │  │  Status dot  │  │  Inline prompt   │  │  │
│  │  └─────────┘  └──────────────┘  └─────────────────┘  │  │
│  └──────────────────────┬────────────────────────────────┘  │
└─────────────────────────┼───────────────────────────────────┘
                          │ WebSocket (JSON)
                          │
          Client→Server:  │  Server→Client:
          ─────────────   │  ─────────────
          send            │  start
          new_session     │  stream (raw claude JSON)
          delete_session  │  done
          rename_session  │  error
          set_working_dir │  sessions / session_created
          get_history     │  history / ok
          list_sessions   │
                          │
┌─────────────────────────┼───────────────────────────────────┐
│  Axum Server (:3141)    │                src/main.rs        │
│                         ▼                                   │
│  ┌──────────────────────────────────────────────────────┐   │
│  │  GET /    → index()  (serves index.html via          │   │
│  │                       include_str! at compile time)   │   │
│  │                                                      │   │
│  │  GET /ws  → handle_socket()                          │   │
│  │            ┌──────────────────────────────────┐      │   │
│  │            │  Parse ClientMsg (serde tagged)   │      │   │
│  │            │         │                        │      │   │
│  │            │         ▼                        │      │   │
│  │            │  ┌─── "send" ──────────────────┐ │      │   │
│  │            │  │                             │ │      │   │
│  │            │  │  Spawn subprocess:          │ │      │   │
│  │            │  │  claude -p                  │ │      │   │
│  │            │  │    --output-format          │ │      │   │
│  │            │  │      stream-json            │ │      │   │
│  │            │  │    [--resume <session_id>]   │ │      │   │
│  │            │  │    <prompt>                 │ │      │   │
│  │            │  │         │                   │ │      │   │
│  │            │  │         ▼                   │ │      │   │
│  │            │  │  Read stdout line-by-line   │ │      │   │
│  │            │  │  Forward each JSON line     │ │      │   │
│  │            │  │  as "stream" msg to client  │ │      │   │
│  │            │  │         │                   │ │      │   │
│  │            │  │  Capture session_id from    │ │      │   │
│  │            │  │  first response for --resume│ │      │   │
│  │            │  └─────────────────────────────┘ │      │   │
│  │            │                                  │      │   │
│  │            │  Other actions: CRUD on sessions │      │   │
│  │            └──────────────────────────────────┘      │   │
│  └──────────────────────────────────────────────────────┘   │
│                         │                                   │
│              ┌──────────┴──────────┐                        │
│              ▼                     ▼                        │
│  Arc<Mutex<HashMap>>      ~/.claude-web/                    │
│  (in-memory sessions)     ├── sessions.json                 │
│                           └── history/                      │
│                               └── <uuid>.json               │
└─────────────────────────────────────────────────────────────┘
                          │
                          │ subprocess stdin/stdout
                          ▼
                 ┌─────────────────┐
                 │   claude CLI    │
                 │  (runs in       │
                 │   session's     │
                 │   working_dir)  │
                 └─────────────────┘
```

Essentially a **WebSocket-to-subprocess bridge** — the server translates between browser WebSocket messages and the `claude` CLI's streaming JSON output, while managing session state on disk.

## Data

Sessions and chat history are stored in `~/.claude-web/`:

```
~/.claude-web/
├── sessions.json          # Session metadata
└── history/
    └── <session-id>.json  # Per-session message history
```

## License

[MIT](LICENSE)
