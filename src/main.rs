use axum::{
    extract::ws::{Message, WebSocket, WebSocketUpgrade},
    response::Html,
    routing::get,
    Router,
};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::Mutex;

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

#[tokio::main]
async fn main() {
    let sessions: Sessions = Arc::new(Mutex::new(load_sessions()));

    let app = Router::new()
        .route("/", get(index))
        .route("/ws", get({
            let sessions = sessions.clone();
            move |ws: WebSocketUpgrade| async move {
                ws.on_upgrade(move |socket| handle_socket(socket, sessions))
            }
        }));

    let addr = "0.0.0.0:3141";
    println!("claude-web listening on http://{addr}");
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
    sessions: Option<Vec<Session>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    history: Option<Vec<ChatMsg>>,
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

async fn handle_socket(mut socket: WebSocket, sessions: Sessions) {
    while let Some(Ok(msg)) = socket.next().await {
        let text = match msg {
            Message::Text(t) => t.to_string(),
            Message::Close(_) => break,
            _ => continue,
        };

        let client_msg: ClientMsg = match serde_json::from_str(&text) {
            Ok(m) => m,
            Err(e) => {
                let _ = socket
                    .send(Message::Text(send_msg("error", Some(&format!("Bad request: {e}")), None).into()))
                    .await;
                continue;
            }
        };

        match client_msg {
            ClientMsg::ListSessions => {
                let map = sessions.lock().await;
                let mut list: Vec<Session> = map.values().cloned().collect();
                list.sort_by(|a, b| b.created_at.cmp(&a.created_at));
                let _ = socket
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
                let mut list: Vec<Session> = map.values().cloned().collect();
                list.sort_by(|a, b| b.created_at.cmp(&a.created_at));
                let _ = socket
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
                let mut list: Vec<Session> = map.values().cloned().collect();
                list.sort_by(|a, b| b.created_at.cmp(&a.created_at));
                let _ = socket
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
                let _ = socket
                    .send(Message::Text(send_msg("ok", None, Some(&session_id)).into()))
                    .await;
            }

            ClientMsg::GetHistory { session_id } => {
                let history = load_history(&session_id);
                let _ = socket
                    .send(Message::Text(
                        serde_json::to_string(&OutMsg {
                            msg_type: "history".into(),
                            content: None,
                            session_id: Some(session_id),
                            sessions: None,
                            history: Some(history),
                        })
                        .unwrap()
                        .into(),
                    ))
                    .await;
            }

            ClientMsg::SetWorkingDir { session_id, working_dir } => {
                let mut map = sessions.lock().await;
                if let Some(s) = map.get_mut(&session_id) {
                    s.working_dir = working_dir;
                    save_sessions(&map);
                }
                let _ = socket
                    .send(Message::Text(send_msg("ok", None, Some(&session_id)).into()))
                    .await;
            }

            ClientMsg::Send { session_id, prompt } => {
                let (working_dir, claude_session_id) = {
                    let map = sessions.lock().await;
                    match map.get(&session_id) {
                        Some(s) => (s.working_dir.clone(), s.claude_session_id.clone()),
                        None => {
                            let _ = socket
                                .send(Message::Text(send_msg("error", Some("Session not found"), Some(&session_id)).into()))
                                .await;
                            continue;
                        }
                    }
                };

                let mut args = vec![
                    "-p".to_string(),
                    "--output-format".to_string(),
                    "stream-json".to_string(),
                ];

                // Resume existing claude session or start new one with a session ID
                if let Some(ref csid) = claude_session_id {
                    args.push("--resume".to_string());
                    args.push(csid.clone());
                }

                args.push(prompt.clone());

                // Save user message to history
                append_history(&session_id, &ChatMsg { role: "user".into(), text: prompt });

                let mut child = match Command::new("claude")
                    .args(&args)
                    .current_dir(&working_dir)
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()
                {
                    Ok(c) => c,
                    Err(e) => {
                        let _ = socket
                            .send(Message::Text(send_msg("error", Some(&format!("Failed to spawn claude: {e}")), Some(&session_id)).into()))
                            .await;
                        continue;
                    }
                };

                let stdout = child.stdout.take().unwrap();
                let mut reader = BufReader::new(stdout).lines();

                let _ = socket
                    .send(Message::Text(send_msg("start", None, Some(&session_id)).into()))
                    .await;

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
                        // Accumulate assistant text
                        if val.get("type").and_then(|v| v.as_str()) == Some("content_block_delta") {
                            if let Some(text) = val.get("delta").and_then(|d| d.get("text")).and_then(|t| t.as_str()) {
                                assistant_text.push_str(text);
                            }
                        } else if val.get("type").and_then(|v| v.as_str()) == Some("result") {
                            if let Some(text) = val.get("result").and_then(|r| r.as_str()) {
                                if assistant_text.is_empty() {
                                    assistant_text = text.to_string();
                                }
                            }
                        } else if val.get("type").and_then(|v| v.as_str()) == Some("content_block_start") {
                            if let Some("tool_use") = val.get("content_block").and_then(|c| c.get("type")).and_then(|t| t.as_str()) {
                                let tool_name = val.get("content_block").and_then(|c| c.get("name")).and_then(|n| n.as_str()).unwrap_or("tool");
                                append_history(&session_id, &ChatMsg { role: "tool".into(), text: format!("⚡ {tool_name}") });
                            }
                        }
                    }

                    let _ = socket
                        .send(Message::Text(
                            serde_json::to_string(&OutMsg {
                                msg_type: "stream".into(),
                                content: Some(line),
                                session_id: Some(session_id.clone()),
                                sessions: None,
                                history: None,
                            })
                            .unwrap()
                            .into(),
                        ))
                        .await;
                }

                let status = child.wait().await;
                let exit_code = status.map(|s| s.code().unwrap_or(-1)).unwrap_or(-1);

                // Save assistant response to history
                if !assistant_text.is_empty() {
                    append_history(&session_id, &ChatMsg { role: "assistant".into(), text: assistant_text });
                }

                // Save the claude session ID for future --resume
                if let Some(csid) = captured_claude_session_id {
                    let mut map = sessions.lock().await;
                    if let Some(s) = map.get_mut(&session_id) {
                        s.claude_session_id = Some(csid);
                        save_sessions(&map);
                    }
                }

                let _ = socket
                    .send(Message::Text(send_msg("done", Some(&format!("exit {exit_code}")), Some(&session_id)).into()))
                    .await;
            }
        }
    }
}
