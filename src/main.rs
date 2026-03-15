use axum::{
    extract::ws::{Message, WebSocket, WebSocketUpgrade},
    response::Html,
    routing::get,
    Router,
};
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::{broadcast, Mutex};
use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

/// A single chat message
#[derive(Clone, Serialize, Deserialize)]
struct ChatMsg {
    role: String, // "user", "assistant", "tool", "error"
    text: String,
}

/// Persistent session state
#[derive(Clone, Serialize, Deserialize)]
struct Session {
    id: String,
    claude_session_id: Option<String>,
    name: String,
    working_dir: String,
    created_at: u64,
}

type Sessions = Arc<Mutex<HashMap<String, Session>>>;

/// State for a running Claude subprocess
struct TaskState {
    sender: broadcast::Sender<String>,
    buffer: Arc<Mutex<Vec<String>>>,
    running: Arc<Mutex<bool>>,
}

type RunningTasks = Arc<Mutex<HashMap<String, Arc<TaskState>>>>;

/// Latest rate-limit / usage info from Claude CLI
#[derive(Clone, Serialize, Deserialize, Default)]
struct RateLimitInfo {
    utilization: Option<f64>, // 0.0 – 1.0, None when CLI doesn't report it
    resets_at: Option<u64>,   // unix timestamp (seconds)
    rate_limit_type: String,
    status: String,           // "allowed", "allowed_warning", "rejected"
    is_using_overage: bool,
}

/// Per-session cumulative token/cost stats
#[derive(Clone, Serialize, Deserialize, Default)]
struct SessionUsage {
    input_tokens: u64,
    output_tokens: u64,
    cost_usd: f64,
}

/// Usage from a single turn (result event)
#[derive(Clone, Default)]
struct TurnUsage {
    input_tokens: u64,
    output_tokens: u64,
    cost_usd: f64,
}

/// Stores rate limits keyed by type (e.g. "five_hour", "seven_day")
type UsageState = Arc<Mutex<HashMap<String, RateLimitInfo>>>;
type SessionUsageState = Arc<Mutex<HashMap<String, SessionUsage>>>;

fn data_dir() -> std::path::PathBuf {
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
    std::path::PathBuf::from(home).join(".claude-web")
}

fn sessions_path() -> std::path::PathBuf {
    data_dir().join("sessions.json")
}

fn history_path(session_id: &str) -> std::path::PathBuf {
    data_dir().join("history").join(format!("{session_id}.json"))
}

fn load_sessions() -> HashMap<String, Session> {
    let path = sessions_path();
    if let Ok(data) = std::fs::read_to_string(&path) {
        serde_json::from_str(&data).unwrap_or_default()
    } else {
        HashMap::new()
    }
}

fn save_sessions(sessions: &HashMap<String, Session>) {
    let path = sessions_path();
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(data) = serde_json::to_string_pretty(sessions) {
        let _ = std::fs::write(&path, data);
    }
}

fn load_history(session_id: &str) -> Vec<ChatMsg> {
    let path = history_path(session_id);
    if let Ok(data) = std::fs::read_to_string(&path) {
        serde_json::from_str(&data).unwrap_or_default()
    } else {
        Vec::new()
    }
}

fn append_history(session_id: &str, msg: &ChatMsg) {
    let path = history_path(session_id);
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let mut history = load_history(session_id);
    history.push(msg.clone());
    if let Ok(data) = serde_json::to_string(&history) {
        let _ = std::fs::write(&path, data);
    }
}

fn delete_history(session_id: &str) {
    let _ = std::fs::remove_file(history_path(session_id));
}

/// Run a cheap claude probe to get current rate limit info
async fn probe_usage(usage: &UsageState) {
    let child = Command::new("claude")
        .args(["-p", "--output-format", "stream-json", "hi"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn();
    let mut child = match child {
        Ok(c) => c,
        Err(e) => {
            eprintln!("[probe] failed to spawn: {e}");
            return;
        }
    };
    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout).lines();
    while let Ok(Some(line)) = reader.next_line().await {
        if let Ok(val) = serde_json::from_str::<serde_json::Value>(&line) {
            if val.get("type").and_then(|v| v.as_str()) == Some("rate_limit_event") {
                if let Some(info) = val.get("rate_limit_info") {
                    let rl = RateLimitInfo {
                        utilization: info.get("utilization").and_then(|v| v.as_f64()),
                        resets_at: info.get("resetsAt").and_then(|v| v.as_u64()),
                        rate_limit_type: info.get("rateLimitType").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                        status: info.get("status").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                        is_using_overage: info.get("isUsingOverage").and_then(|v| v.as_bool()).unwrap_or(false),
                    };
                    eprintln!("[probe] usage: status={} util={:?} type={}", rl.status, rl.utilization, rl.rate_limit_type);
                    usage.lock().await.insert(rl.rate_limit_type.clone(), rl);
                }
            }
        }
    }
    let _ = child.wait().await;
}

#[tokio::main]
async fn main() {
    // Dual-output logging: JSON → file, human-readable → stderr (systemd journal)
    let log_dir = format!("{}/.local/log", std::env::var("HOME").unwrap());
    let file_appender = tracing_appender::rolling::daily(&log_dir, "claude-web.log");
    let (non_blocking, _guard) = tracing_appender::non_blocking(file_appender);

    tracing_subscriber::registry()
        .with(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".parse().unwrap()),
        )
        .with(fmt::layer().with_writer(std::io::stderr))
        .with(fmt::layer().json().with_writer(non_blocking))
        .init();

    let sessions: Sessions = Arc::new(Mutex::new(load_sessions()));
    let running_tasks: RunningTasks = Arc::new(Mutex::new(HashMap::new()));
    let usage: UsageState = Arc::new(Mutex::new(HashMap::new()));

    // Probe claude for initial usage data in background
    {
        let usage = usage.clone();
        tokio::spawn(async move {
            probe_usage(&usage).await;
        });
    }

    let app = Router::new()
        .route("/", get(index))
        .route("/ws", get({
            let sessions = sessions.clone();
            let running_tasks = running_tasks.clone();
            let usage = usage.clone();
            move |ws: WebSocketUpgrade| {
                let sessions = sessions.clone();
                let running_tasks = running_tasks.clone();
                let usage = usage.clone();
                async move {
                    ws.on_upgrade(move |socket| handle_socket(socket, sessions, running_tasks, usage))
                }
            }
        }));

    let addr = "0.0.0.0:3141";
    tracing::info!(addr, "claude-web v0.3.0 listening");
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

async fn index() -> Html<&'static str> {
    Html(include_str!("../static/index.html"))
}

#[derive(Deserialize)]
#[serde(tag = "action")]
enum ClientMsg {
    #[serde(rename = "send")]
    Send {
        session_id: String,
        prompt: String,
    },
    #[serde(rename = "new_session")]
    NewSession {
        #[serde(default)]
        name: String,
        #[serde(default)]
        working_dir: String,
    },
    #[serde(rename = "list_sessions")]
    ListSessions,
    #[serde(rename = "delete_session")]
    DeleteSession {
        session_id: String,
    },
    #[serde(rename = "rename_session")]
    RenameSession {
        session_id: String,
        name: String,
    },
    #[serde(rename = "set_working_dir")]
    SetWorkingDir {
        session_id: String,
        working_dir: String,
    },
    #[serde(rename = "get_history")]
    GetHistory {
        session_id: String,
    },
    #[serde(rename = "get_usage")]
    GetUsage,
}

#[derive(Serialize)]
struct OutMsg {
    #[serde(rename = "type")]
    msg_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    content: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sessions: Option<Vec<SessionOut>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    history: Option<Vec<ChatMsg>>,
}

#[derive(Clone, Serialize)]
struct SessionOut {
    id: String,
    claude_session_id: Option<String>,
    name: String,
    working_dir: String,
    created_at: u64,
    running: bool,
}

fn now_ts() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn send_msg(msg_type: &str, content: Option<&str>, session_id: Option<&str>) -> String {
    serde_json::to_string(&OutMsg {
        msg_type: msg_type.into(),
        content: content.map(String::from),
        session_id: session_id.map(String::from),
        sessions: None,
        history: None,
    })
    .unwrap()
}

fn stream_msg(line: String, session_id: &str) -> String {
    serde_json::to_string(&OutMsg {
        msg_type: "stream".into(),
        content: Some(line),
        session_id: Some(session_id.into()),
        sessions: None,
        history: None,
    })
    .unwrap()
}

async fn session_list(sessions: &HashMap<String, Session>, running_tasks: &RunningTasks) -> Vec<SessionOut> {
    let tasks = running_tasks.lock().await;
    let mut list = Vec::new();
    for s in sessions.values() {
        let running = if let Some(task) = tasks.get(&s.id) {
            *task.running.lock().await
        } else {
            false
        };
        list.push(SessionOut {
            id: s.id.clone(),
            claude_session_id: s.claude_session_id.clone(),
            name: s.name.clone(),
            working_dir: s.working_dir.clone(),
            created_at: s.created_at,
            running,
        });
    }
    list.sort_by(|a, b| b.created_at.cmp(&a.created_at));
    list
}

async fn handle_socket(socket: WebSocket, sessions: Sessions, running_tasks: RunningTasks, usage: UsageState) {
    let (mut sink, mut stream) = socket.split();

    // Active broadcast subscription for the current session
    let mut active_rx: Option<(String, broadcast::Receiver<String>)> = None;

    loop {
        // If we have an active subscription, select between client messages and broadcast events
        if let Some((ref session_id, ref mut rx)) = active_rx {
            let sid = session_id.clone();
            tokio::select! {
                // Forward broadcast events to client
                result = rx.recv() => {
                    match result {
                        Ok(line) if line == "__done__" => {
                            // Task finished — send done and clear subscription
                            let _ = sink.send(Message::Text(
                                send_msg("done", Some("exit 0"), Some(&sid)).into()
                            )).await;
                            active_rx = None;
                        }
                        Ok(line) => {
                            let out = stream_msg(line, &sid);
                            if sink.send(Message::Text(out.into())).await.is_err() {
                                return; // WS closed
                            }
                        }
                        Err(broadcast::error::RecvError::Closed) => {
                            let _ = sink.send(Message::Text(
                                send_msg("done", Some("exit 0"), Some(&sid)).into()
                            )).await;
                            active_rx = None;
                        }
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            tracing::warn!(lagged = n, "broadcast lagged");
                        }
                    }
                }
                // Handle client messages
                msg = stream.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            handle_client_msg(
                                &text.to_string(), &mut sink, &sessions, &running_tasks, &usage, &mut active_rx
                            ).await;
                        }
                        Some(Ok(Message::Close(_))) | None => return,
                        _ => {}
                    }
                }
            }
        } else {
            // No active subscription — just wait for client messages
            match stream.next().await {
                Some(Ok(Message::Text(text))) => {
                    handle_client_msg(
                        &text.to_string(), &mut sink, &sessions, &running_tasks, &usage, &mut active_rx
                    ).await;
                }
                Some(Ok(Message::Close(_))) | None => return,
                _ => {}
            }
        }
    }
}

async fn handle_client_msg(
    text: &str,
    sink: &mut futures::stream::SplitSink<WebSocket, Message>,
    sessions: &Sessions,
    running_tasks: &RunningTasks,
    usage: &UsageState,
    active_rx: &mut Option<(String, broadcast::Receiver<String>)>,
) {
    let client_msg: ClientMsg = match serde_json::from_str(text) {
        Ok(m) => m,
        Err(e) => {
            tracing::warn!(%e, input = text, "failed to parse client message");
            let _ = sink
                .send(Message::Text(send_msg("error", Some(&format!("Bad request: {e}")), None).into()))
                .await;
            return;
        }
    };

    match client_msg {
        ClientMsg::ListSessions => {
            let map = sessions.lock().await;
            let list = session_list(&map, running_tasks).await;
            let _ = sink
                .send(Message::Text(
                    serde_json::to_string(&OutMsg {
                        msg_type: "sessions".into(),
                        content: None,
                        session_id: None,
                        sessions: Some(list),
                        history: None,
                    })
                    .unwrap()
                    .into(),
                ))
                .await;
        }

        ClientMsg::NewSession { name, working_dir } => {
            let id = uuid::Uuid::new_v4().to_string();
            let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
            let session = Session {
                id: id.clone(),
                claude_session_id: None,
                name: if name.is_empty() { "New chat".into() } else { name },
                working_dir: if working_dir.is_empty() { home } else { working_dir },
                created_at: now_ts(),
            };
            let mut map = sessions.lock().await;
            map.insert(id.clone(), session);
            save_sessions(&map);
            let list = session_list(&map, running_tasks).await;
            let _ = sink
                .send(Message::Text(
                    serde_json::to_string(&OutMsg {
                        msg_type: "session_created".into(),
                        content: None,
                        session_id: Some(id),
                        sessions: Some(list),
                        history: None,
                    })
                    .unwrap()
                    .into(),
                ))
                .await;
        }

        ClientMsg::DeleteSession { session_id } => {
            let mut map = sessions.lock().await;
            map.remove(&session_id);
            save_sessions(&map);
            delete_history(&session_id);
            running_tasks.lock().await.remove(&session_id);
            let list = session_list(&map, running_tasks).await;
            let _ = sink
                .send(Message::Text(
                    serde_json::to_string(&OutMsg {
                        msg_type: "sessions".into(),
                        content: None,
                        session_id: None,
                        sessions: Some(list),
                        history: None,
                    })
                    .unwrap()
                    .into(),
                ))
                .await;
        }

        ClientMsg::RenameSession { session_id, name } => {
            let mut map = sessions.lock().await;
            if let Some(s) = map.get_mut(&session_id) {
                s.name = name;
                save_sessions(&map);
            }
            let _ = sink
                .send(Message::Text(send_msg("ok", None, Some(&session_id)).into()))
                .await;
        }

        ClientMsg::GetHistory { session_id } => {
            let history = load_history(&session_id);
            let _ = sink
                .send(Message::Text(
                    serde_json::to_string(&OutMsg {
                        msg_type: "history".into(),
                        content: None,
                        session_id: Some(session_id.clone()),
                        sessions: None,
                        history: Some(history),
                    })
                    .unwrap()
                    .into(),
                ))
                .await;

            // Check if there's a running task — replay buffer and subscribe
            let tasks = running_tasks.lock().await;
            if let Some(task) = tasks.get(&session_id) {
                let is_running = *task.running.lock().await;
                // Hold buffer lock while subscribing — no gap between snapshot and subscription
                let (buffered, rx) = {
                    let buf = task.buffer.lock().await;
                    let rx = task.sender.subscribe();
                    (buf.clone(), rx)
                };

                // Send start indicator
                let _ = sink.send(Message::Text(
                    send_msg("start", None, Some(&session_id)).into()
                )).await;

                // Replay buffered events (skip sentinel)
                for line in &buffered {
                    if line == "__done__" { continue; }
                    let out = stream_msg(line.clone(), &session_id);
                    let _ = sink.send(Message::Text(out.into())).await;
                }

                if is_running {
                    *active_rx = Some((session_id, rx));
                } else {
                    let _ = sink.send(Message::Text(
                        send_msg("done", Some("exit 0"), Some(&session_id)).into()
                    )).await;
                }
            }
        }

        ClientMsg::SetWorkingDir { session_id, working_dir } => {
            let mut map = sessions.lock().await;
            if let Some(s) = map.get_mut(&session_id) {
                s.working_dir = working_dir;
                save_sessions(&map);
            }
            let _ = sink
                .send(Message::Text(send_msg("ok", None, Some(&session_id)).into()))
                .await;
        }

        ClientMsg::GetUsage => {
            let map = usage.lock().await;
            let limits: Vec<serde_json::Value> = map.values().map(|rl| {
                serde_json::json!({
                    "utilization": rl.utilization,
                    "resets_at": rl.resets_at,
                    "rate_limit_type": rl.rate_limit_type,
                    "status": rl.status,
                    "is_using_overage": rl.is_using_overage,
                })
            }).collect();
            let payload = serde_json::json!({ "type": "usage", "limits": limits });
            let _ = sink.send(Message::Text(payload.to_string().into())).await;
        }
        ClientMsg::Send { session_id, prompt } => {
            eprintln!("[send] sid={session_id} len={}", prompt.len());
            let (working_dir, claude_session_id) = {
                let map = sessions.lock().await;
                match map.get(&session_id) {
                    Some(s) => (s.working_dir.clone(), s.claude_session_id.clone()),
                    None => {
                        let _ = sink
                            .send(Message::Text(send_msg("error", Some("Session not found"), Some(&session_id)).into()))
                            .await;
                        return;
                    }
                }
            };

            let mut args = vec![
                "-p".to_string(),
                "--output-format".to_string(),
                "stream-json".to_string(),
            ];

            if let Some(ref csid) = claude_session_id {
                args.push("--resume".to_string());
                args.push(csid.clone());
            }

            args.push(prompt.clone());

            // Save user message to history
            append_history(&session_id, &ChatMsg { role: "user".into(), text: prompt });

            let child = match Command::new("claude")
                .args(&args)
                .current_dir(&working_dir)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
            {
                Ok(c) => c,
                Err(e) => {
                    let _ = sink
                        .send(Message::Text(send_msg("error", Some(&format!("Failed to spawn claude: {e}")), Some(&session_id)).into()))
                        .await;
                    return;
                }
            };

            // Create broadcast channel and task state
            let (tx, rx) = broadcast::channel::<String>(4096);
            let buffer = Arc::new(Mutex::new(Vec::new()));
            let running = Arc::new(Mutex::new(true));

            let task_state = Arc::new(TaskState {
                sender: tx.clone(),
                buffer: buffer.clone(),
                running: running.clone(),
            });

            running_tasks.lock().await.insert(session_id.clone(), task_state);

            // Subscribe this client
            *active_rx = Some((session_id.clone(), rx));

            // Send start
            eprintln!("[send] start msg to client for sid={session_id}");
            let _ = sink.send(Message::Text(
                send_msg("start", None, Some(&session_id)).into()
            )).await;

            // Spawn detached task to read subprocess
            let task_sessions = sessions.clone();
            let task_session_id = session_id.clone();
            let task_usage = usage.clone();
            tokio::spawn(async move {
                let mut child = child;
                let stdout = child.stdout.take().unwrap();
                let mut reader = BufReader::new(stdout).lines();

                let mut captured_claude_session_id: Option<String> = claude_session_id.clone();
                let mut assistant_text = String::new();

                while let Ok(Some(line)) = reader.next_line().await {
                    if line.trim().is_empty() {
                        continue;
                    }

                    // Parse stream event for session_id and assistant text
                    if let Ok(val) = serde_json::from_str::<serde_json::Value>(&line) {
                        if captured_claude_session_id.is_none() || claude_session_id.is_none() {
                            if let Some(sid) = val.get("session_id").and_then(|v| v.as_str()) {
                                captured_claude_session_id = Some(sid.to_string());
                            }
                        }
                        let event_type = val.get("type").and_then(|v| v.as_str()).unwrap_or("");
                        match event_type {
                            "assistant" => {
                                if let Some(content) = val.get("message").and_then(|m| m.get("content")).and_then(|c| c.as_array()) {
                                    for block in content {
                                        let block_type = block.get("type").and_then(|t| t.as_str()).unwrap_or("");
                                        if block_type == "text" {
                                            if let Some(text) = block.get("text").and_then(|t| t.as_str()) {
                                                assistant_text = text.to_string();
                                            }
                                        } else if block_type == "tool_use" {
                                            let tool_name = block.get("name").and_then(|n| n.as_str()).unwrap_or("tool");
                                            let input = block.get("input");
                                            let cmd = input.and_then(|i| {
                                                i.get("command").or(i.get("pattern")).or(i.get("file_path")).or(i.get("prompt")).or(i.get("description"))
                                            }).and_then(|v| v.as_str()).unwrap_or("");
                                            if cmd.is_empty() {
                                                append_history(&task_session_id, &ChatMsg { role: "tool".into(), text: format!("⚡ {tool_name}") });
                                            } else {
                                                append_history(&task_session_id, &ChatMsg { role: "tool".into(), text: format!("⚡ {tool_name}\n$ {cmd}") });
                                            }
                                        }
                                    }
                                }
                            }
                            "user" => {
                                // Save tool result output to history
                                if let Some(content) = val.get("message").and_then(|m| m.get("content")).and_then(|c| c.as_array()) {
                                    for block in content {
                                        if block.get("type").and_then(|t| t.as_str()) == Some("tool_result") {
                                            if let Some(text) = block.get("content").and_then(|c| c.as_str()) {
                                                let lines: Vec<&str> = text.lines().collect();
                                                let preview = if lines.len() > 15 {
                                                    format!("{}\n... ({} lines total)", lines[..15].join("\n"), lines.len())
                                                } else {
                                                    text.to_string()
                                                };
                                                append_history(&task_session_id, &ChatMsg { role: "tool-output".into(), text: preview });
                                            }
                                        }
                                    }
                                }
                            }
                            "rate_limit_event" => {
                                if let Some(info) = val.get("rate_limit_info") {
                                    let rl = RateLimitInfo {
                                        utilization: info.get("utilization").and_then(|v| v.as_f64()),
                                        resets_at: info.get("resetsAt").and_then(|v| v.as_u64()),
                                        rate_limit_type: info.get("rateLimitType").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                                        status: info.get("status").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                                        is_using_overage: info.get("isUsingOverage").and_then(|v| v.as_bool()).unwrap_or(false),
                                    };
                                    task_usage.lock().await.insert(rl.rate_limit_type.clone(), rl);
                                }
                            }
                            "result" => {
                                if val.get("is_error").and_then(|v| v.as_bool()).unwrap_or(false) {
                                    // Resume failed — clear stale claude_session_id
                                    let err_msg = val.get("errors")
                                        .and_then(|e| e.as_array())
                                        .and_then(|a| a.first())
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("Unknown error");
                                    eprintln!("[error] claude error: {err_msg}");
                                    assistant_text = format!("Error: {err_msg}");
                                    // Clear stale session ID so next attempt works fresh
                                    captured_claude_session_id = None;
                                    let mut map = task_sessions.lock().await;
                                    if let Some(s) = map.get_mut(&task_session_id) {
                                        s.claude_session_id = None;
                                        save_sessions(&map);
                                    }
                                } else if let Some(text) = val.get("result").and_then(|r| r.as_str()) {
                                    if assistant_text.is_empty() {
                                        assistant_text = text.to_string();
                                    }
                                }
                            }
                            _ => {}
                        }
                    }

                    // Buffer the line
                    {
                        let mut buf = buffer.lock().await;
                        buf.push(line.clone());
                        if buf.len() > 2000 {
                            let drain = buf.len() - 2000;
                            buf.drain(..drain);
                        }
                    }

                    // Broadcast to all subscribers
                    let _ = tx.send(line);
                }

                let status = child.wait().await;
                let _exit_code = status.map(|s| s.code().unwrap_or(-1)).unwrap_or(-1);

                // Save assistant response to history
                if !assistant_text.is_empty() {
                    append_history(&task_session_id, &ChatMsg { role: "assistant".into(), text: assistant_text });
                }

                // Save the claude session ID
                if let Some(csid) = captured_claude_session_id {
                    let mut map = task_sessions.lock().await;
                    if let Some(s) = map.get_mut(&task_session_id) {
                        s.claude_session_id = Some(csid);
                        save_sessions(&map);
                    }
                }

                // Mark task as done and send sentinel through broadcast
                *running.lock().await = false;
                let _ = tx.send("__done__".to_string());
            });
        }
    }
}
