//! `run_interactive` loop and every session state write.
//!
//! Discovery:
//!   `~/.snippet/serve.json` → `{ api_url, token, … }`
//!   Always connect to `api_url` (e.g. `http://127.0.0.1:8787`), never the
//!   public tunnel URL. The tunnel is for remote clients only.
//!
//! Protocol (same as mobile):
//!   GET  /health
//!   POST /sessions              {folder, resume?, new_conversation?}
//!   WS   /attach?session=&token=  → state snapshot/delta + live stream frames
//!                                 ← LoopInput JSON
//!
//! Wire frames from the daemon:
//!   `{ "wire": "snapshot", …HarnessState }`
//!   `{ "wire": "delta", "new_events": […], "event_count": N, …scalars }`
//!   `{ "wire": "stream", "text": "…", "thinking": "…", "text_visible": bool }`

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::config::workspaces_root;
use crate::harness::{HarnessEvent, HarnessState, LoopInput};
use crate::llm::{StreamBuffer, StreamHandle};

/// Parsed from `~/.snippet/serve.json`.
#[derive(Debug, Clone, Deserialize)]
pub struct DaemonInfo {
    /// Public/tunnel URL (mobile / status display only).
    #[serde(default)]
    pub url: String,
    /// Auth token.
    pub token: String,
    /// Daemon PID (informational).
    #[serde(default)]
    pub pid: u32,
    /// Local API base, e.g. `http://127.0.0.1:8787`. Prefer this over `url`.
    #[serde(default = "default_api_url")]
    pub api_url: String,
}

fn default_api_url() -> String {
    "http://127.0.0.1:8787".to_string()
}

fn serve_json_path() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".snippet/serve.json")
}

/// Read `~/.snippet/serve.json` if present and parseable.
pub fn read_daemon_info() -> Option<DaemonInfo> {
    let bytes = std::fs::read(serve_json_path()).ok()?;
    let info: DaemonInfo = serde_json::from_slice(&bytes).ok()?;
    if info.token.trim().is_empty() {
        return None;
    }
    Some(info)
}

/// True when the daemon answers `/health` on its local API URL.
pub async fn probe_daemon(info: &DaemonInfo) -> bool {
    let url = format!("{}/health", info.api_url.trim_end_matches('/'));
    let Ok(client) = reqwest::Client::builder()
        .timeout(std::time::Duration::from_millis(800))
        .build()
    else {
        return false;
    };
    matches!(client.get(&url).send().await, Ok(r) if r.status().is_success())
}

/// Discover a live local daemon: read serve.json, probe `/health`.
pub async fn discover() -> Option<DaemonInfo> {
    let info = read_daemon_info()?;
    if probe_daemon(&info).await {
        Some(info)
    } else {
        None
    }
}

/// Discover a live daemon, or enable/start the OS service and wait until `/health` answers.
/// The TUI has no in-process agent path — this is the only way sessions run.
pub async fn discover_or_start(config_path: &Path) -> Result<DaemonInfo, String> {
    discover_or_start_with_progress(config_path, |_| {}).await
}

/// Like [`discover_or_start`], but reports short human phase labels so a TUI can
/// paint a connecting screen instead of hanging on a blank frame.
pub async fn discover_or_start_with_progress(
    config_path: &Path,
    mut on_phase: impl FnMut(&str),
) -> Result<DaemonInfo, String> {
    on_phase("Looking for local serve…");
    if let Some(info) = discover().await {
        on_phase("Connected");
        return Ok(info);
    }
    on_phase("Starting snippet serve…");
    // Blocking systemd/launchctl work off the async runtime.
    let config_path = config_path.to_path_buf();
    tokio::task::spawn_blocking(move || crate::serve::ensure_service(&config_path))
        .await
        .map_err(|e| format!("ensure serve task: {e}"))?
        .map_err(|e| format!("enable/start snippet serve: {e}"))?;

    // Service starts asynchronously — poll until health is up.
    for i in 0..40 {
        on_phase(if i < 4 {
            "Waiting for serve health…"
        } else {
            "Still starting serve…"
        });
        if let Some(info) = discover().await {
            on_phase("Connected");
            return Ok(info);
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    Err(
        "snippet serve did not become healthy after enable/start (check `snippet serve --status`)"
            .to_string(),
    )
}

/// Map a state file path to the daemon session id
/// (`path` relative to `workspaces_root()`).
pub fn state_path_to_session_id(state_path: &Path) -> String {
    let root = workspaces_root();
    state_path
        .strip_prefix(&root)
        .unwrap_or(state_path)
        .display()
        .to_string()
}

/// One TUI↔daemon session attachment.
pub struct SidecarAttach {
    /// Latest state from snapshot/delta frames, and how many older events it leaves out.
    pub state_rx: watch::Receiver<Option<(usize, HarnessState)>>,
    /// Every frame to the daemon, in the order it was sent.
    frame_tx: mpsc::UnboundedSender<String>,
    pub term_rx: mpsc::UnboundedReceiver<serde_json::Value>,
    /// Messages the daemon refused, named by their nonce.
    pub refused_rx: mpsc::UnboundedReceiver<serde_json::Value>,
    /// Live token stream — written by stream frames, read by the TUI renderer.
    pub stream: StreamHandle,
    /// True while the WS tasks are still running.
    connected: Arc<std::sync::atomic::AtomicBool>,
    _tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl SidecarAttach {
    pub fn is_connected(&self) -> bool {
        self.connected.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn send(&self, input: LoopInput) -> Result<(), String> {
        let (input, source) = input.unwrap_source();
        let mut frame = serde_json::to_value(&input).map_err(|e| e.to_string())?;
        if matches!(
            input,
            LoopInput::Approve
                | LoopInput::ApproveAll
                | LoopInput::ApproveRule
                | LoopInput::Deny
                | LoopInput::Answer(_)
                | LoopInput::UserMessage(_)
                | LoopInput::Interrupt
        ) {
            frame["via"] = source.map_or("tui".to_string(), |s| s.via).into();
        }
        self.send_frame(&frame)
    }

    pub fn send_frame(&self, frame: &serde_json::Value) -> Result<(), String> {
        if !self.is_connected() {
            return Err("sidecar session disconnected".to_string());
        }
        self.frame_tx
            .send(frame.to_string())
            .map_err(|_| "sidecar session disconnected".to_string())
    }
}

/// Attach to a live daemon session (starts/resumes it via `/attach` if needed).
pub async fn attach(info: &DaemonInfo, state_path: &Path) -> Result<SidecarAttach, String> {
    let session_id = state_path_to_session_id(state_path);
    let ws_url = ws_attach_url(info, &session_id)?;

    let (ws, _) = tokio_tungstenite::connect_async(&ws_url)
        .await
        .map_err(|e| {
            let safe_url = ws_url.split('?').next().unwrap_or(&ws_url);
            format!("connect {safe_url}: {e}")
        })?;
    let (mut sink, mut source) = ws.split();

    let (state_tx, state_rx) = watch::channel::<Option<(usize, HarnessState)>>(None);
    let (frame_tx, mut frame_rx) = mpsc::unbounded_channel::<String>();
    let (refused_tx, refused_rx) = mpsc::unbounded_channel::<serde_json::Value>();
    let (term_in_tx, term_in_rx) = mpsc::unbounded_channel::<serde_json::Value>();
    let stream: StreamHandle = Arc::new(Mutex::new(StreamBuffer::default()));
    let connected = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let mut tasks = Vec::new();

    let connected_out = connected.clone();
    tasks.push(tokio::spawn(async move {
        while let Some(frame) = frame_rx.recv().await {
            if sink.send(WsMessage::Text(frame.into())).await.is_err() {
                break;
            }
        }
        connected_out.store(false, std::sync::atomic::Ordering::Relaxed);
    }));

    let stream_in = stream.clone();
    let connected_in = connected.clone();
    tasks.push(tokio::spawn(async move {
        let mut accumulated: Option<(usize, HarnessState)> = None;
        while let Some(Ok(msg)) = source.next().await {
            let WsMessage::Text(text) = msg else {
                if matches!(msg, WsMessage::Close(_)) {
                    break;
                }
                continue;
            };
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text)
                && let Some(tx) = match v["wire"].as_str() {
                    Some("term") => Some(&term_in_tx),
                    Some("refused") => Some(&refused_tx),
                    _ => None,
                }
            {
                let _ = tx.send(v);
                continue;
            }
            apply_wire_frame(&text, &mut accumulated, &state_tx, &stream_in);
        }
        connected_in.store(false, std::sync::atomic::Ordering::Relaxed);
    }));

    Ok(SidecarAttach {
        state_rx,
        frame_tx,
        term_rx: term_in_rx,
        refused_rx,
        stream,
        connected,
        _tasks: tasks,
    })
}

/// Ensure the daemon has a live session for this workspace folder.
/// Returns the daemon session id.
/// POST /sessions — open or create a session, returning its id and the
/// workspace it runs in (a new worktree's path when `workspace` asked for one).
pub async fn open_session(
    info: &DaemonInfo,
    folder: &Path,
    resume: bool,
    new_conversation: bool,
    workspace: crate::session::WorkspaceMode,
) -> Result<(String, std::path::PathBuf), String> {
    let url = format!("{}/sessions", info.api_url.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(60))
        .build()
        .map_err(|e| e.to_string())?;
    let resp = client
        .post(&url)
        .query(&[("token", info.token.as_str())])
        .json(&serde_json::json!({
            "folder": folder.display().to_string(),
            "resume": resume,
            "new_conversation": new_conversation,
            "workspace": workspace,
        }))
        .send()
        .await
        .map_err(|e| format!("open session: {e}"))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = error_detail(&resp.text().await.unwrap_or_default());
        return Err(format!("open session {status}: {body}"));
    }
    let body: serde_json::Value = resp
        .json()
        .await
        .map_err(|e| format!("open session body: {e}"))?;
    let id = body
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| format!("open session: missing id in {body}"))?;
    let workspace = body
        .get("folder")
        .and_then(|v| v.as_str())
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| folder.to_path_buf());
    Ok((id.to_string(), workspace))
}

/// One session as the daemon reports it in `GET /sessions`.
///
/// Mirrors `session::SessionInfo` — the TUI renders from this instead of walking
/// the filesystem, so a conversation that lives in the database appears in the
/// picker exactly like one on disk.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SessionRow {
    /// Stable id (path relative to the workspaces root). Used to attach.
    pub id: String,
    /// The workspace the session runs in.
    #[serde(default)]
    pub folder: String,
    /// For a session in a git worktree: the folder in the main checkout.
    #[serde(default)]
    pub origin_folder: Option<String>,
    #[serde(default)]
    pub branch: Option<String>,
    /// Conversation name: `default` for the workspace root state, else the stem.
    #[serde(default)]
    pub conversation: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub last_active: i64,
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub task_id: Option<String>,
    #[serde(default)]
    pub parent_session_id: Option<String>,
    #[serde(default)]
    pub members: Option<Vec<crate::session::SessionMember>>,
}

/// GET /sessions[?folder=] — the daemon's session catalog.
///
/// `folder` scopes the list to one folder and the git worktrees made from it,
/// which is what the TUI's picker shows.
pub async fn list_sessions(
    info: &DaemonInfo,
    folder: Option<&Path>,
) -> Result<Vec<SessionRow>, String> {
    let url = format!("{}/sessions", info.api_url.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|e| e.to_string())?;
    let mut query: Vec<(&str, String)> = vec![("token", info.token.clone())];
    if let Some(folder) = folder {
        query.push(("folder", folder.display().to_string()));
    }
    let resp = client
        .get(&url)
        .query(&query)
        .send()
        .await
        .map_err(|e| format!("list sessions: {e}"))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = error_detail(&resp.text().await.unwrap_or_default());
        return Err(format!("list sessions {status}: {body}"));
    }
    resp.json::<Vec<SessionRow>>()
        .await
        .map_err(|e| format!("list sessions body: {e}"))
}

/// POST /session/delete — remove a conversation from wherever it lives.
///
/// Goes through the daemon rather than deleting files, so the store row, its
/// messages, and its events all go with it.
pub async fn delete_session(info: &DaemonInfo, session_id: &str) -> Result<(), String> {
    post_session_op(info, "/session/delete", session_id, serde_json::json!({})).await
}

/// POST /session/rename — set a conversation's title override.
pub async fn rename_session(
    info: &DaemonInfo,
    session_id: &str,
    title: &str,
) -> Result<(), String> {
    post_session_op(
        info,
        "/session/rename",
        session_id,
        serde_json::json!({ "title": title }),
    )
    .await
}

async fn post_session_op(
    info: &DaemonInfo,
    path: &str,
    session_id: &str,
    extra: serde_json::Value,
) -> Result<(), String> {
    let url = format!("{}{path}", info.api_url.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|e| e.to_string())?;
    let mut body = serde_json::json!({ "session": session_id });
    if let (Some(dst), Some(src)) = (body.as_object_mut(), extra.as_object()) {
        for (k, v) in src {
            dst.insert(k.clone(), v.clone());
        }
    }
    let resp = client
        .post(&url)
        .query(&[("token", info.token.as_str())])
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("{path}: {e}"))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let text = error_detail(&resp.text().await.unwrap_or_default());
        return Err(format!("{path} {status}: {text}"));
    }
    Ok(())
}

/// POST /session/model — switch the model profile for one live conversation.
pub async fn set_session_model(
    info: &DaemonInfo,
    session_id: &str,
    profile: &str,
) -> Result<(), String> {
    let url = format!("{}/session/model", info.api_url.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|e| e.to_string())?;
    let resp = client
        .post(&url)
        .query(&[("token", info.token.as_str())])
        .json(&serde_json::json!({
            "session": session_id,
            "profile": profile,
        }))
        .send()
        .await
        .map_err(|e| format!("model switch: {e}"))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = error_detail(&resp.text().await.unwrap_or_default());
        return Err(format!("model switch {status}: {body}"));
    }
    Ok(())
}

/// POST /session/rewind — restore workspace files + truncate conversation history.
pub async fn rewind_session(
    info: &DaemonInfo,
    session_id: &str,
    checkpoint: &str,
) -> Result<(), String> {
    let url = format!("{}/session/rewind", info.api_url.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(60))
        .build()
        .map_err(|e| e.to_string())?;
    let resp = client
        .post(&url)
        .query(&[("token", info.token.as_str())])
        .json(&serde_json::json!({
            "session": session_id,
            "checkpoint": checkpoint,
        }))
        .send()
        .await
        .map_err(|e| format!("rewind: {e}"))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = error_detail(&resp.text().await.unwrap_or_default());
        return Err(format!("rewind {status}: {body}"));
    }
    Ok(())
}

fn ws_attach_url(info: &DaemonInfo, session_id: &str) -> Result<String, String> {
    let base = info.api_url.trim_end_matches('/');
    let ws_base = if let Some(rest) = base.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = base.strip_prefix("http://") {
        format!("ws://{rest}")
    } else {
        return Err(format!("bad api_url: {base}"));
    };
    Ok(format!(
        "{ws_base}/attach?session={}&token={}",
        urlencoding::encode(session_id),
        urlencoding::encode(&info.token),
    ))
}

fn apply_wire_frame(
    text: &str,
    accumulated: &mut Option<(usize, HarnessState)>,
    state_tx: &watch::Sender<Option<(usize, HarnessState)>>,
    stream: &StreamHandle,
) {
    let Ok(mut v) = serde_json::from_str::<serde_json::Value>(text) else {
        return;
    };
    // The TUI also renders raw history, but blocks left on the wire are always literal.
    if text.contains("<items ") {
        for key in ["events", "new_events", "queued_inputs"] {
            for row in v
                .get_mut(key)
                .and_then(|v| v.as_array_mut())
                .into_iter()
                .flatten()
            {
                if (key == "queued_inputs"
                    || matches!(row["kind"].as_str(), Some("user_input" | "steer")))
                    && let Some(words) = row["text"].as_str().filter(|s| s.contains("<items "))
                {
                    row["text"] = crate::items::quote_item_blocks(words).into();
                }
            }
        }
    }
    let wire = v.get("wire").and_then(|w| w.as_str()).unwrap_or("");
    match wire {
        "stream" => {
            let text = v
                .get("text")
                .and_then(|t| t.as_str())
                .unwrap_or("")
                .to_string();
            let thinking = v
                .get("thinking")
                .and_then(|t| t.as_str())
                .unwrap_or("")
                .to_string();
            let visible = v
                .get("text_visible")
                .and_then(|t| t.as_bool())
                .unwrap_or(false);
            if let Ok(mut buf) = stream.try_lock() {
                buf.text = text;
                buf.thinking = thinking;
                buf.text_visible = visible;
                buf.changed.signal();
            }
        }
        "snapshot" => {
            // Full state; clear live stream (committed into events).
            StreamBuffer::clear(stream);
            let offset = v["event_offset"].as_u64().unwrap_or(0) as usize;
            if let Ok(state) = serde_json::from_value::<HarnessState>(v) {
                *accumulated = Some((offset, state));
                let _ = state_tx.send(accumulated.clone());
            }
        }
        "delta" => {
            StreamBuffer::clear(stream);
            let new_events: Vec<HarnessEvent> = v
                .get("new_events")
                .cloned()
                .and_then(|e| serde_json::from_value(e).ok())
                .unwrap_or_default();
            // Merge scalars from the delta envelope onto the accumulated state.
            if let Some((offset, acc)) = accumulated.as_mut() {
                if let Ok(partial) = serde_json::from_value::<HarnessState>(v.clone()) {
                    // Keep event log; splice tail; take latest scalars from partial
                    // by re-serializing through a value merge is messy — copy fields
                    // the UI cares about from `partial` (which has empty events).
                    acc.status = partial.status;
                    acc.why = partial.why;
                    acc.final_text = partial.final_text;
                    acc.approval_mode = partial.approval_mode;
                    acc.allow_rules = partial.allow_rules;
                    acc.pending_question = partial.pending_question;
                    acc.total_tokens = partial.total_tokens;
                    acc.prompt_tokens = partial.prompt_tokens;
                    acc.completion_tokens = partial.completion_tokens;
                    acc.cache_read_tokens = partial.cache_read_tokens;
                    acc.last_prompt_tokens = partial.last_prompt_tokens;
                    acc.context_window = partial.context_window;
                    acc.rate_limit = partial.rate_limit;
                    // Only replace checkpoints when the delta explicitly includes them.
                    // Serde default would otherwise wipe a post-rewind list with [].
                    if v.get("checkpoints").is_some() {
                        acc.checkpoints = partial.checkpoints;
                    }
                    if v.get("lanes").is_some() {
                        acc.lanes = partial.lanes;
                    }
                    acc.watches = partial.watches;
                    acc.compacting = partial.compacting;
                    acc.turn_started_at = partial.turn_started_at;
                    acc.compacting_started_at = partial.compacting_started_at;
                    acc.queued_inputs = partial.queued_inputs;
                    if let Some(t) = partial.title {
                        acc.title = Some(t);
                    }
                }
                acc.events.extend(new_events);
                let _ = state_tx.send(Some((*offset, acc.clone())));
            } else if let Ok(mut state) = serde_json::from_value::<HarnessState>(v) {
                // First frame was a delta (rare) — treat events as the full log.
                if state.events.is_empty() {
                    state.events = new_events;
                }
                *accumulated = Some((0, state));
                let _ = state_tx.send(accumulated.clone());
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::harness::{HarnessEvent, HarnessStatus};

    #[test]
    fn wire_snapshot_without_messages_updates_state() {
        // Daemon strips `messages` from attach frames (clients render events).
        // Deserializing must still succeed so the TUI/mobile get live updates.
        let (state_tx, state_rx) = watch::channel::<Option<(usize, HarnessState)>>(None);
        let stream: StreamHandle = Arc::new(Mutex::new(StreamBuffer::default()));
        let mut accumulated = None;
        let frame = serde_json::json!({
            "wire": "snapshot",
            "version": 1,
            "status": "running",
            "created_at": "t0",
            "updated_at": "t1",
            "events": [
                {"kind": "user_input", "text": "hello from user"}
            ],
            "iterations": 1
        });
        apply_wire_frame(&frame.to_string(), &mut accumulated, &state_tx, &stream);
        let (_, state) = state_rx
            .borrow()
            .clone()
            .expect("snapshot should publish state");
        assert_eq!(state.status, HarnessStatus::Running);
        assert_eq!(state.events.len(), 1);
        assert!(matches!(
            &state.events[0],
            HarnessEvent::UserInput { text } if text == "hello from user"
        ));
        assert!(state.messages.is_empty());
    }

    #[test]
    fn only_the_complete_paste_acknowledges_a_terminal_send_on_snapshot_or_delta() {
        use crate::tui::{App, Draft, Form, Outgoing, TuiOptions};
        let words = "Quoted words.\n\n<items message=\"sm-12345678-1234-1234-1234-123456789abc\">note</items>";
        for delta in [false, true] {
            let mut app = App::new(TuiOptions {
                config_path: "/nonexistent/config.toml".into(),
                config: crate::config::SnippetConfig::default(),
                resume: None,
            });
            app.outbox.push(Outgoing {
                form: Form::Message,
                words: words.into(),
                files: vec![],
                nonce: "paste".into(),
                draft: Draft::default(),
                sent: true,
                seen: 0,
            });
            app.pending_steers.push(words.into());
            let (state_tx, _rx) = watch::channel(None);
            let stream = Arc::new(Mutex::new(StreamBuffer::default()));
            let mut accumulated = None;
            for (complete, text) in [(false, "Quoted words."), (true, words)] {
                let mut frame = serde_json::to_value(HarnessState::blank("/tmp", None)).unwrap();
                let (wire, key, kind) = if delta && complete {
                    ("delta", "new_events", "steer")
                } else {
                    ("snapshot", "events", "user_input")
                };
                frame["wire"] = wire.into();
                frame[key] = serde_json::json!([{"kind":kind, "text":text}]);
                apply_wire_frame(&frame.to_string(), &mut accumulated, &state_tx, &stream);
                app.state = Some(accumulated.as_ref().unwrap().1.clone());
                app.confirm_sent();
                app.prune_pending_steers();
                assert_eq!(app.outbox.is_empty(), complete);
                assert_eq!(app.pending_steers.is_empty(), complete);
                app.sent_turn_pending = false;
                app.resend_outbox();
                assert_eq!(app.sent_turn_pending, !complete);
            }
        }
    }

    #[test]
    fn wire_delta_appends_events_without_messages_field() {
        let (state_tx, state_rx) = watch::channel::<Option<(usize, HarnessState)>>(None);
        let stream: StreamHandle = Arc::new(Mutex::new(StreamBuffer::default()));
        let mut accumulated = None;
        let snap = serde_json::json!({
            "wire": "snapshot",
            "version": 1,
            "status": "idle",
            "created_at": "t0",
            "updated_at": "t0",
            "events": [],
            "iterations": 0
        });
        apply_wire_frame(&snap.to_string(), &mut accumulated, &state_tx, &stream);
        let delta = serde_json::json!({
            "wire": "delta",
            "version": 1,
            "status": "running",
            "created_at": "t0",
            "updated_at": "t1",
            "new_events": [
                {"kind": "user_input", "text": "next turn"},
                {"kind": "assistant_text", "text": "ok"}
            ],
            "event_count": 2,
            "iterations": 1
        });
        apply_wire_frame(&delta.to_string(), &mut accumulated, &state_tx, &stream);
        let (_, state) = state_rx
            .borrow()
            .clone()
            .expect("delta should publish state");
        assert_eq!(state.status, HarnessStatus::Running);
        assert_eq!(state.events.len(), 2);
        assert!(matches!(&state.events[0], HarnessEvent::UserInput { .. }));
        assert!(matches!(
            &state.events[1],
            HarnessEvent::AssistantText { .. }
        ));
    }

    #[test]
    fn session_id_strips_workspaces_root() {
        let root = workspaces_root();
        let path = root.join("proj/conversations/abc.json");
        assert_eq!(
            state_path_to_session_id(&path),
            "proj/conversations/abc.json"
        );
    }
}

/// A JSON request to the daemon's API, for the TUI's panels (agents, tasks,
/// jobs, usage, vault). `method` is GET, POST, PUT or DELETE; the token rides
/// in the query like every other call here.
/// The message from a daemon error body `{"error": ...}`, or the trimmed body.
pub fn error_detail(body: &str) -> String {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(body) else {
        return body.trim().to_string();
    };
    let Some(message) = value
        .get("error")
        .and_then(|e| e.as_str())
        .or_else(|| value.as_str())
    else {
        return body.trim().to_string();
    };
    let mut detail = message.to_string();
    let mut facts = Vec::new();
    for key in ["code", "field", "retryable", "correlation_id"] {
        if let Some(found) = value.get(key) {
            let rendered = match found {
                serde_json::Value::String(text) => text.clone(),
                other => other.to_string(),
            };
            facts.push(format!("{key}={rendered}"));
        }
    }
    if !facts.is_empty() {
        detail.push_str(&format!(" [{}]", facts.join(", ")));
    }
    if let Some(actions) = value.get("allowed_next_actions").and_then(|v| v.as_array())
        && !actions.is_empty()
    {
        let rendered: Vec<String> = actions
            .iter()
            .filter_map(|action| {
                if let Some(tool) = action.get("tool").and_then(|v| v.as_str()) {
                    let args = action
                        .get("arguments")
                        .map(|v| serde_json::to_string(v).unwrap_or_default())
                        .filter(|s| s != "{}");
                    return Some(match args {
                        Some(args) => format!("{tool} {args}"),
                        None => tool.to_string(),
                    });
                }
                action
                    .get("action")
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
            })
            .collect();
        if !rendered.is_empty() {
            detail.push_str(&format!(". Next: {}", rendered.join("; ")));
        }
    }
    detail
}

pub async fn api_json(
    info: &DaemonInfo,
    method: reqwest::Method,
    path: &str,
    query: &[(&str, String)],
    body: Option<serde_json::Value>,
) -> Result<serde_json::Value, String> {
    let url = format!("{}{path}", info.api_url.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|e| e.to_string())?;
    let mut q: Vec<(&str, String)> = vec![("token", info.token.clone())];
    q.extend(query.iter().cloned());
    let mut req = client.request(method, &url).query(&q);
    if let Some(body) = body {
        req = req.json(&body);
    }
    let resp = req.send().await.map_err(|e| format!("{path}: {e}"))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(format!("{path} {status}: {}", error_detail(&text)));
    }
    if text.trim().is_empty() {
        return Ok(serde_json::Value::Null);
    }
    serde_json::from_str(&text).map_err(|e| format!("{path} body: {e}"))
}

/// POST /lead/open — the dedicated Lead session's id,
/// created on first use.
pub async fn open_lead(info: &DaemonInfo) -> Result<String, String> {
    let v = api_json(
        info,
        reqwest::Method::POST,
        "/lead/open",
        &[],
        Some(serde_json::json!({})),
    )
    .await?;
    v.get("id")
        .and_then(|id| id.as_str())
        .map(str::to_string)
        .ok_or_else(|| "lead: no session id".to_string())
}
