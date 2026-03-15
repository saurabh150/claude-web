# claude-web v0.2.0 → v0.3.0 — Background Execution

## Problem

Currently, the `claude` subprocess is spawned and read inline inside `handle_socket()` (the WebSocket handler in `src/main.rs`). When the browser refreshes or disconnects, the WebSocket loop exits, the child process is dropped (killed), and all streaming output is lost. The user sees no result and no activity indicator on reconnect.

## Goal

Claude subprocess must run independently of any WebSocket connection. Clients should be able to disconnect and reconnect, seeing buffered output and live streaming resume seamlessly.

## Current Architecture

- **`src/main.rs`** — Single file Axum server (~440 lines). Two routes: `GET /` serves embedded HTML, `GET /ws` upgrades to WebSocket.
- **`static/index.html`** — Entire frontend (HTML+CSS+JS, no build step). Embedded at compile time via `include_str!`.
- **Dependencies**: axum 0.8 (ws), tokio, serde/serde_json, futures, uuid, tower-http.
- **Persistence**: `~/.claude-web/sessions.json` (session metadata), `~/.claude-web/history/<id>.json` (chat messages).
- **Session model**: `Session { id, claude_session_id, name, working_dir, created_at }`. `claude_session_id` is captured from first claude response and used for `--resume`.
- **Shared state**: `Sessions = Arc<Mutex<HashMap<String, Session>>>` passed to each WS handler.

### Current flow (lines 313-436 of main.rs)
1. Client sends `{action: "send", session_id, prompt}`
2. Server looks up session, builds args: `claude -p --output-format stream-json [--resume <csid>] <prompt>`
3. Spawns subprocess in session's `working_dir`
4. Sends `{type: "start"}` to client
5. Reads stdout line-by-line, sends each as `{type: "stream", content: <raw_json_line>}`
6. On EOF: saves assistant text to history, saves claude_session_id, sends `{type: "done"}`
7. **Problem**: Steps 4-6 happen inside the `while let Some(Ok(msg)) = socket.next().await` loop — tied to WS lifetime

### Frontend flow
- `streamEvent(ev)` parses events: `content_block_delta` (text + thinking), `content_block_start` (tool_use), `content_block_stop`, `result`
- `busySessions` Set tracks which sessions have active claude runs → green dot
- On `switchTo(id)`: sends `get_history` to reload chat, clears terminal
- `localStorage` saves `claude-web-active` for session persistence across refresh

## Implementation Plan

### Backend Changes (src/main.rs)

#### 1. New shared state: `RunningTasks`
```
type RunningTasks = Arc<Mutex<HashMap<String, TaskState>>>;

struct TaskState {
    sender: tokio::sync::broadcast::Sender<String>,  // stream events
    buffer: Vec<String>,  // ring buffer of raw JSON lines, max 1000
    running: bool,
    session_id: String,
}
```
Pass `RunningTasks` alongside `Sessions` into each WS handler.

#### 2. On `ClientMsg::Send`: spawn detached task
- Instead of reading stdout inline, `tokio::spawn` an async task that:
  - Reads stdout line-by-line
  - Sends each line to `broadcast::Sender`
  - Appends to `buffer` (cap at 1000, drop oldest)
  - On completion: saves history, saves claude_session_id, sets `running = false`
- The WS handler just subscribes to the broadcast receiver and forwards to the client
- If the WS drops, the spawned task keeps running

#### 3. On `ClientMsg::GetHistory`: check for running/buffered task
- If `RunningTasks` has an entry for this session:
  - Send all buffered events as `{type: "stream"}` messages (replay)
  - If still `running`: send `{type: "start"}`, subscribe to broadcast, forward live events
  - If finished: send `{type: "done"}` after replay
- If no entry: just send history as before

#### 4. Add `running` flag to session list response
- When sending `sessions` list, include which sessions are currently running
- Add `running: bool` field to session list (or send separately)

#### 5. WS handler restructure
- The main `while let` loop should:
  - Handle client messages (send, list, etc.)
  - Concurrently forward from any active broadcast subscription
  - Use `tokio::select!` to handle both client messages and broadcast events
- When client sends a new prompt while already subscribed to a session, unsubscribe old and start new

### Frontend Changes (static/index.html)

#### 1. Restore activity state on reconnect
- Add `running` field to session objects in `handle()` → when session list arrives, populate `busySessions`
- In `switchTo()`: if session is in `busySessions`, show green dot + thinking animation

#### 2. Handle replayed buffer
- Replayed `stream` events arrive via the same `{type: "stream"}` messages — `streamEvent()` already handles them
- Need to handle the `start` → replay → (live or done) transition:
  - On `start`, show thinking indicator as now
  - Replayed events render as normal
  - If `done` arrives, finalize as normal

No structural changes needed to `streamEvent()` — it's already stateless per event.

### Dependencies
- `tokio::sync::broadcast` — already available (tokio with "full" feature)
- No new crate dependencies needed

## Version bump
- Update `Cargo.toml` version to `0.3.0`
- Update the `v0.2.0` label in `static/index.html` topbar to `v0.3.0`

## Testing
- Start a long-running prompt (e.g. "read and summarize every file in this directory")
- Refresh browser mid-stream → should reconnect, replay buffer, continue live
- Open second tab → both should show live output
- Wait for completion, refresh → should show full history
