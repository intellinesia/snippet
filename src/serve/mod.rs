//! Headless control daemon. Runs alongside (never replacing) the TUI: it manages
//! sessions across the device and exposes them over HTTP + WebSocket so a remote
//! client (mobile app) can browse folders, open a session in any folder, list every
//! session on the box, and stream/drive one. Every endpoint is token-authed.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{DefaultBodyLimit, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{get, post, put};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tokio::sync::mpsc::UnboundedSender;
use tokio::task::JoinHandle;

use crate::config::{InferenceProfileConfig, SnippetConfig, save_config, workspaces_root};
use crate::harness::{HarnessEvent, LoopInput};
use crate::lead as mc;
use crate::session::{
    SessionRole, list_device_sessions, read_session_meta, read_session_profile,
    read_session_sidecar, read_session_state, read_session_state_tail, replay_notification_events,
    session_id_for_state_path, start_session, state_path_for_id, subscribe_device_events,
    write_session_profile,
};

mod account_routes;
pub mod agent_now;
pub mod agent_routes;
mod ambient_context;
pub(crate) mod ambient_room;
mod ambient_router;
mod ambient_routes;
mod ambient_stream;
mod ambient_watch;
mod assembly;
mod call_detect;
pub(crate) mod call_track;
mod listener;
mod recording_routes;
mod speakers;
pub(crate) use agent_routes::*;
pub mod config_routes;
pub(crate) use config_routes::*;
mod coordination;
pub use coordination::{COORDINATION_THREAD, queue_coordination_wake};
mod direct;
mod due;
pub(crate) use direct::{
    desk_answer, human_dm_thread, post_to_human, relay_desk_reply, relay_question, relay_restart,
    relay_stop, take_over_session,
};
mod artifact_routes;
pub(crate) mod attention;
mod autonomy;
mod canvas_routes;
mod canvas_share_routes;
mod fs;
mod git;
mod github_batch;
mod github_routes;
mod lifecycle;
mod link_preview;
pub mod maintenance;
mod memory_routes;
mod references;
mod unified;
pub(crate) use maintenance::*;
mod lead;
pub use lead::{mission_error, validated_owned_paths};
mod agent_wakes;
mod blocked;
mod disk;
mod followups;
mod groups;
pub(crate) mod handoff;
mod limit_resume;
mod loose_ends;
mod recurring;
mod review;
mod routing_routes;
pub mod session_routes;
mod settle_routes;
mod stall;
use crate::term::SessionTerms;
pub(crate) use session_routes::*;
pub mod sidecar;
mod tool_routes;
mod transcribe;
mod tunnel;
pub(crate) mod vault_live;
mod vault_rules;
mod work_recovery;
pub(crate) use tunnel::find_cloudflared;
pub mod ws;
pub(crate) use ws::*;

pub use self::lifecycle::*;
pub use self::tunnel::setup_help;

use self::fs::*;
use self::git::*;

pub(crate) struct LiveSession {
    input_tx: UnboundedSender<LoopInput>,
    join: JoinHandle<Result<crate::harness::HarnessState, String>>,
    state_path: PathBuf,
    /// The profile this session's model was built from (per-conversation override,
    /// in-memory only — reverts to the global active profile on daemon restart).
    profile: Option<String>,
    /// Live token stream for attached clients (TUI/mobile). Shared with the
    /// harness so /attach can push partial answer/thinking without waiting for
    /// the next state write.
    stream: crate::llm::StreamHandle,
    parking: crate::harness::parking::Parking,
    /// Interactive human PTYs for this session (not used by the agent bash tool).
    terms: Arc<SessionTerms>,
}

pub(crate) fn is_agent_desk(id: &str) -> bool {
    id.starts_with("inbox-") && crate::session::is_inbox_session_id(id)
}

pub(crate) fn live_from_handle(
    handle: crate::session::SessionHandle,
    profile: Option<String>,
) -> LiveSession {
    let cwd = {
        let from_state = read_session_meta(&handle.state_path)
            .map(|s| PathBuf::from(s.workspace))
            .filter(|p| p.is_dir());
        from_state
            .or_else(|| std::env::current_dir().ok())
            .unwrap_or_else(|| PathBuf::from("."))
    };
    LiveSession {
        input_tx: handle.input_tx,
        join: handle.join,
        state_path: handle.state_path,
        profile,
        stream: handle.stream.unwrap_or_else(|| {
            std::sync::Arc::new(std::sync::Mutex::new(crate::llm::StreamBuffer::default()))
        }),
        parking: handle.parking,
        terms: SessionTerms::new(cwd),
    }
}

/// Apply a named profile's model to a workspace config (no-op if the name isn't a
/// known setup). Shared by the session open / resume / attach paths.
pub(crate) fn apply_profile(cfg: &mut SnippetConfig, profile: &Option<String>) {
    if let Some(name) = profile.as_ref()
        && let Some(m) = cfg.setups.as_ref().and_then(|s| s.get(name)).cloned()
    {
        cfg.model = m;
        cfg.active_setup = Some(name.clone());
    }
}

/// Resolve a session id to its (state_path, workspace_dir), reading and validating
/// the persisted state. Returns the error Response to send on any failure.
fn load_session_workspace(session: &str) -> Result<(PathBuf, PathBuf), Response> {
    let Some(sp) = state_path_for_id(session) else {
        return Err(api_error(StatusCode::NOT_FOUND, "no such session"));
    };
    // Store-or-file: a session ported to the database has no state file, so
    // reading the file directly would 404 every migrated session.
    let Some(state) = read_session_meta(&sp) else {
        return Err(api_error(StatusCode::NOT_FOUND, "session state unreadable"));
    };
    let folder = PathBuf::from(&state.workspace);
    if state.workspace.is_empty() || !folder.is_dir() {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "session workspace missing",
        ));
    }
    Ok((sp, folder))
}

pub(crate) struct Daemon {
    config: std::sync::Mutex<SnippetConfig>,
    config_path: PathBuf,
    token: String,
    hostname: String,
    sessions: Mutex<HashMap<String, LiveSession>>,
    /// Daemon-wide interactive shells, NOT tied to any session.
    ///
    /// A shell belongs to the machine: switching or closing a session must not
    /// kill it. The pty machinery was already sessionless (`SessionTerms::new`);
    /// only the transport was not, because `/attach` requires a live session.
    /// `/shells` exposes the same `wire: term` frames over a socket that needs no
    /// session at all.
    shells: Arc<crate::term::SessionTerms>,
    /// Serializes git WRITE operations daemon-wide so a user's git action can't
    /// race the agent's edits (or another git write) on the same index.
    git_write: Mutex<()>,
    /// A pending send from this daemon may still be in flight.
    admission_owner: String,
    /// Queue entries removed/steered while an in-flight step still owns the
    /// harness state. The attach stream applies this shared overlay immediately
    /// for every connected client; the harness later persists the real removal.
    queue_hidden: std::sync::Mutex<HashMap<String, Vec<String>>>,
    queue_revision: AtomicU64,
    /// Deploy/restart admission lease. Sealing is serialized with `sessions` so
    /// no work can slip between the idle scan and the closed door.
    drain: DrainControl,
    lead_root: PathBuf,
    store: crate::store::Store,
    coordination_events:
        tokio::sync::broadcast::Sender<crate::coordination::types::CoordinationEvent>,
    recurring_root: PathBuf,
    pub(crate) canvas: Arc<crate::canvas::CanvasService>,
}

/// The machine's hostname, used as the app's default instance name.
fn machine_hostname() -> String {
    std::process::Command::new("hostname")
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| std::env::var("HOSTNAME").ok().filter(|s| !s.is_empty()))
        .unwrap_or_else(|| "snippet".to_string())
}

type Shared = Arc<Daemon>;

// A stale task brief is acknowledged; a delivery failure must stay retryable.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DeliveryOutcome {
    Delivered,
    /// Accepted durably while the daemon drains for restart; the drain-start
    /// flusher owns exactly one later delivery attempt.
    Held,
    Stale,
}

#[derive(Clone, Copy)]
struct TaskDeliveryGuard<'a> {
    task_id: &'a str,
    attempt: Option<i64>,
    brief: Option<(&'a str, &'a str)>,
}

static LIVE_DAEMON: std::sync::OnceLock<Shared> = std::sync::OnceLock::new();

pub(crate) fn live_daemon() -> Option<&'static Shared> {
    LIVE_DAEMON.get()
}

pub(crate) fn live_artifact_signing_token() -> Option<String> {
    live_daemon().map(|daemon| daemon.token.clone())
}

/// Working directory for daemon-wide shells.
///
/// Deliberately the daemon's own cwd (`~` when started by the service manager),
/// NOT a session workspace: a global shell belongs to the machine, so it must
/// not silently follow whichever session happened to be open. A session that
/// wants its own workspace shell already gets one through its `wire: term`.
fn global_shell_cwd() -> std::path::PathBuf {
    std::env::current_dir().unwrap_or_else(|_| std::path::PathBuf::from("."))
}

/// Constant-time token check: hash both sides to a fixed 32-byte digest and compare
/// without short-circuiting, so neither token length nor content leaks via timing.
fn token_matches(provided: &str, expected: &str) -> bool {
    use sha2::{Digest, Sha256};
    let a = Sha256::digest(provided.as_bytes());
    let b = Sha256::digest(expected.as_bytes());
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Inputs that put a settled session back to work: a message, an answer, or a goal (recurring runs set one).
pub(crate) fn wakes_settled(input: &LoopInput) -> bool {
    matches!(
        input.inner(),
        LoopInput::UserMessage(_)
            | LoopInput::Answer(_)
            | LoopInput::DrainQueue { .. }
            | LoopInput::Queue(_)
            | LoopInput::SteerQueued(_)
    )
}

impl Daemon {
    fn authed(&self, token: &Option<String>) -> bool {
        token
            .as_deref()
            .is_some_and(|t| token_matches(t, &self.token))
    }

    fn admit_request(
        &self,
        session: &str,
        nonce: Option<&str>,
        fingerprint: Option<&str>,
        recoverable: bool,
        items: Option<(&str, &serde_json::Value)>,
    ) -> Result<crate::admission::Admission, crate::store::StoreError> {
        let request = crate::admission::Request {
            session,
            nonce,
            fingerprint,
            owner: &self.admission_owner,
        };
        let now = chrono::Utc::now().timestamp();
        self.store.admit_request(&request, recoverable, items, now)
    }

    fn release_request(&self, session: &str, nonce: &str) {
        if let Err(error) = self.store.release_request(session, nonce) {
            eprintln!("[nonce] `{session}` cannot resend a refused input: {error}");
        }
    }

    /// Re-read the on-disk config so provider profiles added or removed out-of-band
    /// (from the TUI, or a hand-edit) are reflected here. `config.toml` is the
    /// single source of truth: the TUI and this daemon are independent writers, so
    /// we reload before every config read and before every read-modify-write —
    /// otherwise our stale in-memory copy would hide the TUI's newly-added profiles
    /// and clobber the ones it deleted. Keeps the last good config if a read/parse
    /// transiently fails (never wipes profiles on a bad read).
    async fn reload_config(&self) {
        if let Ok(fresh) = SnippetConfig::load(&self.config_path).await {
            crate::tts::apply_config(&fresh);
            crate::recording_policy::sync(&fresh.recording);
            *self.config.lock().unwrap() = fresh;
        }
    }

    /// Return a live session's input channel + state path, starting (resuming) it
    /// from disk if it isn't already running.
    async fn ensure_live(
        &self,
        id: &str,
    ) -> Option<(
        UnboundedSender<LoopInput>,
        PathBuf,
        crate::llm::StreamHandle,
    )> {
        if crate::session::is_lane_session_id(id) {
            return None;
        }
        let mut sessions = self.sessions.lock().await;
        if let Some(s) = sessions.get(id)
            && !s.join.is_finished()
            && !s.input_tx.is_closed()
        {
            return Some((s.input_tx.clone(), s.state_path.clone(), s.stream.clone()));
        }
        let sp = state_path_for_id(id)?;
        // Read through the store-or-file reader: a session ported to the
        // database has no state file, and reading the file directly would make
        // every such session unopenable.
        let state = read_session_meta(&sp)?;
        // Passive opens/websocket attaches must not resurrect a parked session
        // while the daemon is draining: resurrection is a process start too.
        // Durable deliveries are already captured before this point and flush
        // after the restart.
        if self.daemon_draining() {
            return None;
        }
        let folder = PathBuf::from(&state.workspace);
        if state.workspace.is_empty() || !folder.is_dir() {
            return None;
        }
        let profile = self.resume_profile(id, &sp);
        let cfg = {
            let c = self.config.lock().unwrap();
            let mut w = c.for_workspace(folder);
            apply_profile(&mut w, &profile);
            w
        };
        // Role-aware resume. ONE place decides the role — see `start_role_aware`.
        // A session opened as Lead must come back with the MC
        // prompt/tools/lane restrictions, and an agent session with its
        // specialized identity, rather than silently downgrading either.
        let handle = self.start_role_aware(&cfg, sp.clone(), None).await;
        let tx = handle.input_tx.clone();
        let live = live_from_handle(handle, profile);
        let stream = live.stream.clone();
        sessions.insert(id.to_string(), live);
        Some((tx, sp, stream))
    }

    /// Start (or resume) a session with the ROLE it was created with.
    ///
    /// The single place that decides role. Two callers need it and previously
    /// only one had it: `ensure_live` dispatched on the `.role` sidecar, while
    /// `set_session_model` always started a plain session. Switching the model
    /// mid-conversation therefore DOWNGRADED a Lead or agent session
    /// to an ordinary one — losing the MC prompt/tools/lane restrictions until
    /// the next daemon restart restored them from the sidecar.
    ///
    /// Falls back to a plain session whenever the role's home is unavailable, so
    /// a missing identity can never wedge a session.
    async fn start_role_aware(
        &self,
        cfg: &SnippetConfig,
        sp: PathBuf,
        initial: Option<String>,
    ) -> crate::session::SessionHandle {
        // Cloned per call: a `StreamHandle` is an `Arc<Mutex<StreamBuffer>>`, so
        // cloning is a refcount bump, and each call site needs its own value
        // because the match arms move it.
        let stream = || {
            Some(std::sync::Arc::new(std::sync::Mutex::new(
                crate::llm::StreamBuffer::default(),
            )))
        };
        // One reader, one shape. The arms are on the enum rather than on a
        // hand-parsed string, so a grammar this function does not know about is
        // now impossible to write.
        let sidecar = crate::session::read_session_sidecar_in(&self.store, &sp)
            .or_else(|| read_session_sidecar(&sp));
        if let Some(sidecar) = sidecar.as_ref()
            && sidecar.role == SessionRole::Lead
        {
            return crate::session::start_lead_session(
                cfg,
                sp,
                initial,
                true,
                Some(crate::speech::lead_stream()),
            );
        }
        let session_id = session_id_for_state_path(&sp);
        if crate::session::is_inbox_session_id(&session_id) {
            let agent_id = sidecar
                .as_ref()
                .and_then(|s| s.agent_id.clone())
                .unwrap_or_else(|| session_id.trim_start_matches("inbox-").to_string());
            let home = crate::coordination::AgentHome::new(
                crate::coordination::agents_root(&self.lead_root),
                &agent_id,
            )
            .ok();
            let identity = home.as_ref().and_then(|home| match home.read_identity() {
                Ok(identity) => Some(identity),
                Err(error) => {
                    eprintln!("[coordination] inbox `{agent_id}` has no identity ({error}); using the minimal one");
                    None
                }
            });
            return crate::session::start_inbox_session_at(
                cfg,
                sp,
                initial,
                true,
                stream(),
                &agent_id,
                identity,
                home.map(|h| h.identity_path()),
            );
        }
        if let Some(agent_id) = sidecar.as_ref().and_then(|s| s.agent_id.as_deref()) {
            // Identity revision is re-read on every resume, so an agent whose
            // identity was updated comes back with the new guidance.
            match crate::coordination::AgentHome::new(
                crate::coordination::agents_root(&self.lead_root),
                agent_id,
            ) {
                Ok(home) => match crate::session::start_specialized_agent_session(
                    cfg,
                    sp.clone(),
                    initial.clone(),
                    true,
                    stream(),
                    home,
                ) {
                    Ok(handle) => return handle,
                    Err(error) => {
                        eprintln!(
                            "[coordination] agent `{agent_id}` identity unavailable ({error}); \
                             running as an ordinary session"
                        );
                    }
                },
                Err(_) => {}
            }
        }
        start_session(cfg, sp, initial, true, stream())
    }

    /// Run a session on a named inference profile, restarting its loop.
    ///
    /// A model is bound when the loop STARTS (`build_model_for_session`), and
    /// nothing switches it per turn. So changing the profile of a live session
    /// means replacing the loop — that is why this is shared with
    /// `POST /session/model` rather than applied in place.
    ///
    /// Stops the old loop first, so its in-flight turn is abandoned rather than
    /// left generating on a model the caller just replaced.
    ///
    /// `persist` decides whether this becomes the session's own model or only
    /// this run's. They are different questions:
    ///
    /// - `POST /session/model` — the user is pinning THIS chat to a model. The
    ///   choice outlives the run, so it is written to `sessions.profile` and
    ///   survives a daemon restart or a resume.
    /// - A dispatch — Lead is choosing a model for ONE assignment.
    ///   The next task may want a different one, and the session's own default
    ///   is not the dispatcher's to overwrite. So the profile is in-memory only:
    ///   it drives this run, and a later start falls back to whatever the
    ///   session was already set to.
    pub(crate) fn active_task_profile(&self, id: &str) -> Option<String> {
        self.store
            .list_tasks(None, Some(&crate::coordination::TaskStatus::InProgress))
            .ok()
            .and_then(|tasks| {
                tasks
                    .into_iter()
                    .filter(|t| t.session_id == id)
                    .find_map(|t| self.task_profile(&t))
            })
    }

    pub(crate) fn pinned_session_profile(&self, id: &str, sp: &std::path::Path) -> Option<String> {
        // A desk runs on its agent's profile and keeps no pin of its own.
        if is_agent_desk(id) {
            return None;
        }
        self.store
            .get_session_row(id)
            .ok()
            .flatten()
            .and_then(|r| r.profile)
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty())
            .or_else(|| read_session_profile(sp))
            .filter(|p| self.profile_defined(p))
    }

    /// Whether the config still defines profile `name`.
    pub(crate) fn profile_defined(&self, name: &str) -> bool {
        self.config
            .lock()
            .is_ok_and(|c| c.setups.as_ref().is_some_and(|s| s.contains_key(name)))
    }

    /// The profile Lead starts on: its saved one, else its route.
    pub(crate) fn lead_start_profile(&self) -> Option<String> {
        let lead = crate::lead::SESSION_ID;
        self.pinned_session_profile(lead, &crate::lead::session_state_path())
            .or_else(|| self.routed_profile(lead))
    }

    pub(crate) fn owner_agent_profile(&self, id: &str) -> Option<String> {
        if mc::is_session_id(id) || is_agent_desk(id) || crate::session::is_lane_session_id(id) {
            return None;
        }
        let row_agent = self
            .store
            .get_session_row(id)
            .ok()
            .flatten()
            .and_then(|r| r.agent_id);
        let owner = crate::session::owner_agent_id_for(id, row_agent.as_deref());
        self.agent_profile(&owner)
    }

    /// One board read for a whole list instead of one per row.
    pub(crate) fn in_progress_task_profiles(&self) -> HashMap<String, String> {
        let mut out = HashMap::new();
        for task in self
            .store
            .list_tasks(None, Some(&crate::coordination::TaskStatus::InProgress))
            .unwrap_or_default()
        {
            if !out.contains_key(&task.session_id)
                && let Some(profile) = self.task_profile(&task)
            {
                out.insert(task.session_id.clone(), profile);
            }
        }
        out
    }

    /// `resume_profile` for a listed row, reusing the row and the task map already loaded.
    pub(crate) fn listed_profile(
        &self,
        s: &crate::session::SessionInfo,
        tasks: &HashMap<String, String>,
    ) -> Option<String> {
        tasks
            .get(&s.id)
            .cloned()
            .or_else(|| {
                if is_agent_desk(&s.id) {
                    return None;
                }
                s.profile
                    .as_deref()
                    .map(str::trim)
                    .filter(|p| !p.is_empty())
                    .map(str::to_string)
                    .or_else(|| state_path_for_id(&s.id).and_then(|sp| read_session_profile(&sp)))
                    .filter(|p| self.profile_defined(p))
            })
            .or_else(|| self.owner_agent_profile(&s.id))
            .or_else(|| self.routed_profile(&s.id))
    }

    pub(crate) fn resume_profile(&self, id: &str, sp: &std::path::Path) -> Option<String> {
        self.active_task_profile(id)
            .or_else(|| self.pinned_session_profile(id, sp))
            .or_else(|| self.owner_agent_profile(id))
            .or_else(|| self.routed_profile(id))
    }

    fn session_busy_for_profile_follow(&self, id: &str, sp: &std::path::Path) -> bool {
        if let Ok(Some(row)) = self.store.get_session_row(id) {
            return matches!(row.status.as_str(), "running" | "waiting_for_input");
        }
        read_session_meta(sp).is_some_and(|s| {
            matches!(
                s.status,
                crate::harness::HarnessStatus::Running
                    | crate::harness::HarnessStatus::WaitingForInput
            )
        }) || recurring::session_busy_for_recurring(id)
    }

    /// Moves a live desk and any unpinned live sessions owned by `agent_id` onto
    /// the agent's current profile once any turn in flight has finished.
    pub(crate) fn follow_agent_profile(self: &Arc<Self>, agent_id: &str, desk_only: bool) {
        let agent_id = agent_id.to_string();
        let d = self.clone();
        tokio::spawn(async move {
            let mut targets = vec![format!("inbox-{agent_id}")];
            let live_ids: Vec<String> = d
                .sessions
                .lock()
                .await
                .iter()
                .filter(|(id, live)| {
                    !live.join.is_finished()
                        && !mc::is_session_id(id)
                        && !is_agent_desk(id)
                        && !crate::session::is_lane_session_id(id)
                })
                .map(|(id, _)| id.clone())
                .collect();
            for id in live_ids {
                let row_agent = d
                    .store
                    .get_session_row(&id)
                    .ok()
                    .flatten()
                    .and_then(|r| r.agent_id);
                if crate::session::owner_agent_id_for(&id, row_agent.as_deref()) == agent_id {
                    targets.push(id);
                }
            }
            for _ in 0..1800 {
                let mut next = Vec::new();
                for id in targets {
                    let live_info = d
                        .sessions
                        .lock()
                        .await
                        .get(&id)
                        .filter(|l| !l.join.is_finished())
                        .map(|l| (l.profile.clone(), l.state_path.clone()));
                    let Some((current, sp)) = live_info else {
                        if is_agent_desk(&id) && !desk_only {
                            let target = d.agent_profile(&agent_id).unwrap_or_default();
                            d.on_desk_provider_changed(&agent_id, "", &target, false);
                        }
                        continue;
                    };
                    if !is_agent_desk(&id) && d.pinned_session_profile(&id, &sp).is_some() {
                        continue;
                    }
                    let target = if is_agent_desk(&id) {
                        match d.routed_profile(&id) {
                            Some(t) => Some(t),
                            None => continue,
                        }
                    } else {
                        d.resume_profile(&id, &sp)
                    };
                    if current == target {
                        continue;
                    }
                    if !d.session_busy_for_profile_follow(&id, &sp) {
                        match d
                            .restart_session_with_profile(&id, target.as_deref(), false, None, None)
                            .await
                        {
                            Ok(()) => {
                                config_routes::notify_models(Some(&id));
                                if is_agent_desk(&id) && !desk_only {
                                    d.on_desk_provider_changed(
                                        &agent_id,
                                        current.as_deref().unwrap_or(""),
                                        target.as_deref().unwrap_or(""),
                                        false,
                                    );
                                }
                            }
                            Err(error) => {
                                eprintln!("[agents] session `{id}` stayed on its model: {error}")
                            }
                        }
                    } else {
                        next.push(id);
                    }
                }
                if next.is_empty() {
                    return;
                }
                targets = next;
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        });
    }

    /// A desk moved provider: reset its cap to auto for the new window and
    /// park the work over it behind a `slots_paused` desk event.
    pub(crate) fn on_desk_provider_changed(
        self: &Arc<Self>,
        agent_id: &str,
        from_profile: &str,
        to_profile: &str,
        desk_only: bool,
    ) -> Option<crate::coordination::slots::ProviderChangeOutcome> {
        let window = {
            let cfg = self.config.lock().unwrap();
            crate::coordination_tools::profile_slot_window(
                Some(&cfg),
                &self.store,
                agent_id,
                Some(to_profile).filter(|p| !p.is_empty()),
            )
        };
        let now = chrono::Utc::now().to_rfc3339();
        let outcome = match self.store.apply_desk_provider_change(
            agent_id,
            from_profile,
            to_profile,
            window,
            desk_only,
            &now,
        ) {
            Ok(outcome) => outcome,
            Err(error) => {
                eprintln!("[slots] provider change for {agent_id}: {error}");
                return None;
            }
        };
        for paused in &outcome.paused {
            self.pause_session_gracefully(
                &paused.session_id,
                from_profile,
                to_profile,
                outcome.parallelism.max_parallel,
            );
        }
        Some(outcome)
    }

    fn pause_session_gracefully(self: &Arc<Self>, id: &str, from: &str, to: &str, cap: u32) {
        const GRACE_POLLS: u32 = 40;
        let running = |d: &Daemon, id: &str| {
            d.store
                .get_session_row(id)
                .ok()
                .flatten()
                .is_some_and(|row| row.status == "running")
        };
        if !running(self, id) {
            return;
        }
        let steer = crate::envelope::Envelope::new("slot_paused")
            .attr("reason", "provider_change")
            .attr("from", from)
            .attr("to", to)
            .attr("cap", cap.to_string())
            .child(
                "note",
                format!("Your desk moved from {from} to {to} and now runs at most {cap} work sessions, so this one is paused. Save your state now (commit or note work in progress, report progress) and end this turn cleanly. Your desk resumes the task when a slot frees."),
            )
            .render();
        let d = self.clone();
        let id = id.to_string();
        tokio::spawn(async move {
            d.deliver_or_log(&id, LoopInput::UserMessage(steer)).await;
            for _ in 0..GRACE_POLLS {
                tokio::time::sleep(Duration::from_secs(3)).await;
                if !running(&d, &id) {
                    return;
                }
            }
            d.deliver_or_log(&id, LoopInput::Interrupt).await;
        });
    }

    /// The profile each live desk runs on, by agent id. A stopped Lead is
    /// reported on the profile it would start with.
    pub(crate) async fn desk_profiles(&self) -> HashMap<String, String> {
        let lead = crate::lead::SESSION_ID;
        let sessions = self.sessions.lock().await;
        let lead_live = sessions
            .iter()
            .any(|(id, live)| mc::is_session_id(id) && !live.join.is_finished());
        let mut desks: HashMap<String, String> = sessions
            .iter()
            .filter(|(id, _)| lead_live || !mc::is_session_id(id))
            .filter_map(|(id, live)| {
                let agent = if mc::is_session_id(id) {
                    lead
                } else {
                    id.strip_prefix("inbox-")?
                };
                Some((agent.to_string(), live.profile.clone()?))
            })
            .collect();
        drop(sessions);
        if !lead_live && let Some(profile) = self.lead_start_profile() {
            desks.insert(lead.to_string(), profile);
        }
        desks
    }

    /// The profile an agent is configured to work on, when it names one the
    /// config still defines. A stale name is ignored rather than failing a start.
    pub(crate) fn agent_profile(&self, agent_id: &str) -> Option<String> {
        let profile = self.store.agent_profile(agent_id).ok().flatten()?;
        let known = self
            .config
            .lock()
            .map(|c| c.profile_names().iter().any(|name| *name == profile))
            .unwrap_or(false);
        if !known {
            eprintln!("[agents] profile `{profile}` of `{agent_id}` is not defined; ignoring it");
        }
        known.then_some(profile)
    }

    /// The profile an agent's desk is kept on apart from its work, when set and still defined.
    pub(crate) fn agent_desk_profile(&self, agent_id: &str) -> Option<String> {
        let profile = self.store.agent_desk_profile(agent_id).ok().flatten()?;
        let known = self
            .config
            .lock()
            .map(|c| c.profile_names().iter().any(|name| *name == profile))
            .unwrap_or(false);
        known.then_some(profile)
    }

    /// The profile a task runs on: its own override first, then the session's
    /// pin, then the profile of the agent doing the work.
    pub(crate) fn task_profile(&self, task: &crate::coordination::Task) -> Option<String> {
        if let Some(profile) = task
            .profile
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty())
        {
            return Some(profile.to_string());
        }
        if let Some(pin) = crate::session::state_path_for_id(&task.session_id)
            .and_then(|sp| self.pinned_session_profile(&task.session_id, &sp))
        {
            return Some(pin);
        }
        let roster = self.store.list_task_agents(&task.id).ok()?;
        let worker = roster
            .iter()
            .find(|m| m.status == "active" && m.removed_at.is_none())?;
        self.agent_profile(&worker.agent_id)
    }

    pub(crate) fn routed_profile(&self, id: &str) -> Option<String> {
        if let Some(agent_id) = id.strip_prefix("inbox-")
            && let Some(profile) = self
                .agent_desk_profile(agent_id)
                .or_else(|| self.agent_profile(agent_id))
        {
            return Some(profile);
        }
        let route = if id == crate::lead::SESSION_ID {
            crate::routing::Route::Lead
        } else if crate::session::is_inbox_session_id(id) {
            crate::routing::Route::Inbox
        } else {
            return None;
        };
        let c = self.config.lock().unwrap();
        crate::routing::candidates(&c, route).into_iter().next()
    }

    pub(crate) fn load_session_workspace_in(
        &self,
        session: &str,
    ) -> Result<(PathBuf, PathBuf), String> {
        if let Ok(Some(row)) = self.store.get_session_row(session) {
            let sp =
                state_path_for_id(&row.id).ok_or_else(|| format!("unknown session `{session}`"))?;
            let folder = PathBuf::from(&row.workspace);
            if row.workspace.is_empty() || !folder.is_dir() {
                return Err("session workspace missing".into());
            }
            return Ok((sp, folder));
        }
        load_session_workspace(session).map_err(|_| format!("unknown session `{session}`"))
    }

    /// Abort any live loop for `session`, optionally persist an event, and
    /// restart role-aware on `profile` (or the default model when `None`).
    pub(crate) async fn restart_session_with_profile(
        &self,
        session: &str,
        profile: Option<&str>,
        persist: bool,
        event: Option<HarnessEvent>,
        initial: Option<String>,
    ) -> Result<(), String> {
        self.reload_config().await; // a profile added in the TUI must be usable
        let model_cfg = match profile {
            Some(name) => {
                let c = self.config.lock().unwrap();
                let m = c
                    .setups
                    .as_ref()
                    .and_then(|m| m.get(name))
                    .cloned()
                    .ok_or_else(|| format!("no such profile `{name}`"))?;
                Some((name.to_string(), m))
            }
            None => None,
        };
        let (sp, folder) = self.load_session_workspace_in(session)?;
        let cfg = {
            let c = self.config.lock().unwrap();
            let mut w = c.for_workspace(folder);
            if let Some((name, m)) = model_cfg {
                w.model = m;
                w.active_setup = Some(name);
            }
            w
        };
        let mut sessions = self.sessions.lock().await;
        if self.daemon_draining() {
            return Err("daemon is draining; restart request deferred".to_string());
        }
        if let Some(old) = sessions.remove(session) {
            old.join.abort();
        }
        if let Some(ev) = event {
            let now = chrono::Utc::now().to_rfc3339();
            self.store
                .append_conversation_events(session, &[ev], &now)
                .map_err(|e| e.to_string())?;
        }
        let handle = self.start_role_aware(&cfg, sp.clone(), initial).await;
        if persist && let Some(name) = profile {
            crate::session::write_session_profile_in(&self.store, &sp, name);
        }
        let live = live_from_handle(handle, profile.map(str::to_string));

        sessions.insert(session.to_string(), live);
        Ok(())
    }

    pub(crate) async fn run_session_on_profile(
        &self,
        session: &str,
        profile: &str,
        persist: bool,
    ) -> Result<(), String> {
        self.restart_session_with_profile(session, Some(profile), persist, None, None)
            .await
    }

    /// The provider actually driving a session: its per-chat profile's provider
    /// when overridden, else the global active model's. Used to scope
    /// provider-specific extras (e.g. the ChatGPT usage overlay) on the wire.
    async fn session_provider(&self, id: &str) -> String {
        let profile = self
            .sessions
            .lock()
            .await
            .get(id)
            .and_then(|s| s.profile.clone());
        let c = self.config.lock().unwrap();
        if let Some(name) = profile
            && let Some(m) = c.setups.as_ref().and_then(|s| s.get(&name))
        {
            return m.provider.clone();
        }
        c.model.provider.clone()
    }

    /// Rebuild a live session's model from the CURRENT config (call after a config
    /// reload). Idle sessions are restarted in place — resume=true reloads their
    /// persisted state, so nothing is lost and the app's socket keeps streaming.
    /// A busy session is left alone (returns Busy) so a running turn isn't cut off.
    async fn rebuild_session_model(&self, id: &str) -> RebuildOutcome {
        let mut sessions = self.sessions.lock().await;
        if self.daemon_draining() {
            return RebuildOutcome::Busy;
        }
        let Some(existing) = sessions.get(id) else {
            return RebuildOutcome::Gone;
        };
        let sp = existing.state_path.clone();
        let profile = existing.profile.clone();

        // Don't restart mid-turn: only Idle / terminal states are safe.
        let Some(state) = read_session_meta(&sp) else {
            return RebuildOutcome::Gone;
        };
        use crate::harness::HarnessStatus::*;
        if matches!(state.status, Running | WaitingForInput) {
            return RebuildOutcome::Busy;
        }
        let folder = PathBuf::from(&state.workspace);
        if state.workspace.is_empty() || !folder.is_dir() {
            return RebuildOutcome::Gone;
        }
        let cfg = {
            let c = self.config.lock().unwrap();
            let mut w = c.for_workspace(folder);
            apply_profile(&mut w, &profile);
            w
        };
        if let Some(old) = sessions.remove(id) {
            old.join.abort();
        }
        // ONE resolver for every role. This path used to handle only
        // `lead`, so a config reload silently rebuilt a specialized
        // agent as an ordinary session — losing its identity, prompt and tool
        // set, with nothing logged. Routing both readers through
        // `start_role_aware` makes that asymmetry unrepresentable.
        let handle = self.start_role_aware(&cfg, sp.clone(), None).await;
        sessions.insert(id.to_string(), live_from_handle(handle, profile));
        RebuildOutcome::Rebuilt
    }

    /// Mark a queued entry invisible immediately for every attached client.
    /// The harness may be borrowing its state in an in-flight step, so it still
    /// receives the original control input and persists the durable mutation at
    /// the next safe boundary.
    async fn hide_queued(&self, id: &str, queue_id: &str) {
        let path = self
            .sessions
            .lock()
            .await
            .get(id)
            .map(|s| s.state_path.clone())
            .or_else(|| state_path_for_id(id));
        let Some(path) = path else {
            return;
        };
        let Some(state) = read_session_meta(&path) else {
            return;
        };
        let Some(item) = state.queued_inputs.iter().find(|item| item.id == queue_id) else {
            return;
        };
        let mut hidden = self.queue_hidden.lock().unwrap();
        let entries = hidden.entry(id.to_string()).or_default();
        if !entries.contains(&item.id) {
            entries.push(item.id.clone());
            self.queue_revision.fetch_add(1, Ordering::Release);
            crate::conversations::signal_session_change();
        }
    }

    /// Send a loop input to a session. Audio attachment markers are expanded here,
    /// before the input reaches the harness, so every model/provider receives the
    /// same transcript plus the original attachment reference.
    pub(crate) async fn broadcast_mode(&self, mode: crate::harness::ApprovalMode) {
        let sessions = self.unsealed_sessions().await;
        for s in sessions.values() {
            if !s.join.is_finished() {
                let _ = s.parking.send(&s.input_tx, LoopInput::SetMode(mode));
            }
        }
    }

    async fn with_transcripts(&self, text: String) -> String {
        match transcribe::prepare_message(self, text.clone()).await {
            Ok(text) => text,
            Err(error) => format!(
                "{text}\n\n[Audio transcription unavailable: {error}. The original audio attachment remains available.]"
            ),
        }
    }

    /// A wake with nobody there to choose: the session's resume mode decides
    /// whether a lapsed cache continues lean first.
    pub(crate) async fn deliver_wake(
        &self,
        id: &str,
        input: LoopInput,
    ) -> Result<DeliveryOutcome, String> {
        let lean = match input.inner() {
            LoopInput::UserMessage(text) => !skip_lean_for_voice(text) && resume_lean(id, false),
            _ => false,
        };
        if lean && let Err(error) = Box::pin(self.deliver(id, LoopInput::ContinueLean)).await {
            eprintln!("[deliver] `{id}` wakes without lean context: {error}");
        }
        Box::pin(self.deliver(id, input)).await
    }

    /// `Ok` means the input reached the session or is held durably for it; on
    /// `Err` nothing was accepted, so a caller must not record it as sent.
    pub(crate) async fn deliver(
        &self,
        id: &str,
        input: LoopInput,
    ) -> Result<DeliveryOutcome, String> {
        self.deliver_guarded(id, input, None).await
    }

    /// `deliver` for a caller with nobody to tell and nothing to retry.
    pub(crate) async fn deliver_or_log(&self, id: &str, input: LoopInput) {
        if let Err(error) = self.deliver(id, input).await {
            eprintln!("[deliver] `{id}` did not take an input: {error}");
        }
    }

    fn task_delivery_current(
        &self,
        guard: TaskDeliveryGuard<'_>,
        session: &str,
    ) -> Result<bool, crate::store::StoreError> {
        let canonical = crate::conversations::canonical_session_id(session);
        Ok(self
            .store
            .task_delivery_owner(guard.task_id, guard.attempt, guard.brief)?
            .is_some_and(|bound| crate::conversations::canonical_session_id(&bound) == canonical))
    }

    fn send_delivery_input(
        &self,
        id: &str,
        live: &LiveSession,
        input: LoopInput,
        guard: Option<TaskDeliveryGuard<'_>>,
        wake: bool,
    ) -> Result<DeliveryOutcome, String> {
        let send = || {
            if matches!(input.inner(), LoopInput::Interrupt) {
                crate::checkpoint::cancel_session(id);
            }
            live.parking.send(&live.input_tx, input)
        };
        if let Some(task) = guard {
            let Some(sent) = self
                .store
                .admit_task_delivery(task.task_id, task.attempt, task.brief, id, send)
                .map_err(|e| e.to_string())?
            else {
                return Ok(DeliveryOutcome::Stale);
            };
            sent?;
            if wake {
                crate::session::wake_settled(id);
            }
        } else {
            send()?;
        }
        Ok(DeliveryOutcome::Delivered)
    }

    async fn deliver_guarded(
        &self,
        id: &str,
        input: LoopInput,
        guard: Option<TaskDeliveryGuard<'_>>,
    ) -> Result<DeliveryOutcome, String> {
        self.deliver_addressed(id, input.with_item_blocks_quoted(), guard)
            .await
    }

    /// `deliver` for text that ends with its own `<items>` block from `address_message`.
    /// Every other caller's blocks are pasted words, which `deliver` quotes.
    async fn deliver_addressed(
        &self,
        id: &str,
        input: LoopInput,
        guard: Option<TaskDeliveryGuard<'_>>,
    ) -> Result<DeliveryOutcome, String> {
        let hide = match input.inner() {
            LoopInput::Unqueue(queued) | LoopInput::SteerQueued(queued) => Some(queued.clone()),
            _ => None,
        };
        let outcome = self.deliver_guarded_inner(id, input, guard).await?;
        if let Some(queued) = hide {
            self.hide_queued(id, &queued).await;
        }
        Ok(outcome)
    }

    async fn deliver_guarded_inner(
        &self,
        id: &str,
        input: LoopInput,
        guard: Option<TaskDeliveryGuard<'_>>,
    ) -> Result<DeliveryOutcome, String> {
        if let Some(task) = guard
            && !self
                .task_delivery_current(task, id)
                .map_err(|e| e.to_string())?
        {
            return Ok(DeliveryOutcome::Stale);
        }
        let wake = wakes_settled(&input);
        if guard.is_none() && wake {
            crate::session::wake_settled(id);
        }
        let (inner, source) = input.unwrap_source();
        let has_human_direction = source.as_ref().is_some_and(|s| s.human_direction.is_some());
        // The first turn of a new loop drops the source, and the receipt with it.
        let has_receipt = source.as_ref().is_some_and(|s| s.receipt.is_some());
        let inner = match inner {
            LoopInput::UserMessage(text) => {
                LoopInput::UserMessage(self.with_transcripts(text).await)
            }
            LoopInput::Queue(item)
                if item.id.starts_with("checklist:")
                    && crate::envelope::is(
                        &item.text,
                        crate::coordination::checklist_notice::TAG,
                    ) =>
            {
                // This is already a structured internal contract, not an upload.
                LoopInput::Queue(item)
            }
            LoopInput::Queue(mut item) => {
                item.text = self.with_transcripts(item.text).await;
                LoopInput::Queue(item)
            }
            other => other,
        };
        let input = match source {
            Some(src) => inner.with_decision_source(src),
            None => inner,
        };
        let mut sessions = self.sessions.lock().await;
        if let Some(task) = guard
            && !self
                .task_delivery_current(task, id)
                .map_err(|e| e.to_string())?
        {
            return Ok(DeliveryOutcome::Stale);
        }
        // This check is intentionally inside the sessions mutex. Drain lease
        // acquisition takes the same mutex, so a start cannot pass this check
        // in the gap between the deployer's final idle check and the swap.
        let live = sessions.get(id).is_some_and(|s| !s.join.is_finished());
        if let Some(outcome) =
            self.admit_input_for_drain_locked(id, &input, guard.is_some(), live)?
        {
            return Ok(outcome);
        }
        if let Some(s) = sessions.get(id)
            && !s.join.is_finished()
        {
            return self.send_delivery_input(id, s, input, guard, wake);
        }
        // The resident loop isn't alive — e.g. after a daemon restart, before this
        // session has been activated this run. Revive it, then deliver the input.
        // A text message starts the loop WITH that message as the first turn; any
        // control input (compact / goal / mode / title) revives the parked loop and
        // is FORWARDED to it. Previously everything but text was dropped here, so a
        // phone-triggered compaction (or /goal, mode/title change) on a not-yet-live
        // session silently did nothing.
        let (sp, profile) = match sessions.get(id) {
            Some(s) => (s.state_path.clone(), s.profile.clone()),
            None => match state_path_for_id(id) {
                Some(sp) => {
                    let p = self.resume_profile(id, &sp);
                    (sp, p)
                }
                None => return Err(format!("cannot locate session `{id}`")),
            },
        };
        let Some(state) = read_session_meta(&sp) else {
            return Err(format!("cannot read session `{id}` metadata"));
        };
        let initial = if guard.is_some()
            || has_human_direction
            || has_receipt
            || state.pending_question.is_some()
            || matches!(input.inner(), LoopInput::Answer(_))
        {
            None
        } else {
            match input.inner() {
                LoopInput::UserMessage(t) => Some(t.clone()),
                _ => None,
            }
        };
        let folder = PathBuf::from(&state.workspace);
        if state.workspace.is_empty() || !folder.is_dir() {
            return Err(format!("session `{id}` workspace is unavailable"));
        }
        let cfg = {
            let c = self.config.lock().unwrap();
            let mut w = c.for_workspace(folder);
            apply_profile(&mut w, &profile);
            w
        };
        let forward = initial.is_none();
        // ROLE-AWARE revive. This used to call the plain standard start, so any
        // session revived by a delivery came back as an ordinary coding session —
        // an agent's inbox got bash and workspace tools it must never have, and a
        // specialized agent lost its identity. The role is a property of the
        // session, and a delivery is not a reason to change it.
        let handle = self.start_role_aware(&cfg, sp.clone(), initial).await;
        // Control inputs weren't consumed as the first turn — hand them to the
        // freshly-parked loop so it acts on them (idle-arm compaction, goal, etc.).
        let live = live_from_handle(handle, profile);

        sessions.insert(id.to_string(), live);
        if forward {
            let live = sessions.get(id).expect("newly revived session is present");
            return self.send_delivery_input(id, live, input, guard, wake);
        }
        Ok(DeliveryOutcome::Delivered)
    }
}

/// How the daemon is reached from outside the box.
pub enum Tunnel {
    /// Use whatever is already set up: Tailscale, then cloudflared, else local only.
    Auto { ts_port: u16 },
    /// A cloudflared quick tunnel (random public HTTPS URL, no account).
    Cloudflare,
    /// `tailscale serve` (tailnet only) or `tailscale funnel` (public).
    Tailscale { funnel: bool, port: u16 },
    /// Bring-your-own: just advertise this public URL.
    Url(String),
    /// Local only (no public URL).
    None,
}

pub const TUNNEL_KINDS: &str = "auto, tailscale, funnel, cloudflare, none";

pub fn resolve_tunnel(
    kind: Option<&str>,
    no_tunnel: bool,
    public_url: Option<String>,
    tailscale_port: Option<u16>,
) -> Result<Tunnel, String> {
    if no_tunnel {
        return Ok(Tunnel::None);
    }
    if let Some(u) = public_url {
        return Ok(Tunnel::Url(u));
    }
    let port = tailscale_port.unwrap_or(tunnel::DEFAULT_TAILSCALE_PORT);
    let kind = kind.map(|k| k.trim().to_ascii_lowercase());
    let uses_tailscale = matches!(
        kind.as_deref(),
        None | Some("" | "auto" | "tailscale" | "ts" | "funnel" | "tailscale-funnel")
    );
    if port == 0 && uses_tailscale {
        return Err("--tailscale-port must be between 1 and 65535".into());
    }
    match kind.as_deref() {
        None | Some("") | Some("auto") => Ok(Tunnel::Auto { ts_port: port }),
        Some("cloudflare" | "cloudflared" | "cf") => Ok(Tunnel::Cloudflare),
        Some("tailscale" | "ts") => Ok(Tunnel::Tailscale {
            funnel: false,
            port,
        }),
        Some("funnel" | "tailscale-funnel") => {
            if !tunnel::FUNNEL_PORTS.contains(&port) {
                return Err(format!(
                    "Tailscale Funnel only serves on ports 443, 8443 and 10000, not {port}"
                ));
            }
            Ok(Tunnel::Tailscale { funnel: true, port })
        }
        Some("none" | "local") => Ok(Tunnel::None),
        Some(other) => Err(format!(
            "unknown tunnel `{other}` (use one of: {TUNNEL_KINDS})"
        )),
    }
}

fn compression()
-> tower_http::compression::CompressionLayer<impl tower_http::compression::Predicate> {
    use tower_http::compression::predicate::{NotForContentType, Predicate, SizeAbove};
    tower_http::compression::CompressionLayer::new().compress_when(
        SizeAbove::new(1024)
            .and(NotForContentType::IMAGES)
            .and(NotForContentType::SSE)
            .and(NotForContentType::const_new("audio/"))
            .and(NotForContentType::const_new("video/"))
            .and(NotForContentType::const_new("application/zip")),
    )
}

fn daemon_router(daemon: &Shared) -> Router {
    // The upload endpoint carries the file base64-encoded inside a JSON body, which
    // inflates it by ~4/3. Size the request-body limit so a ~1 GB file still fits
    // once encoded (≈1.33 GB) plus headroom for the JSON envelope. Every other route
    // keeps axum's small default body limit.
    const MAX_UPLOAD_FILE_BYTES: usize = 1024 * 1024 * 1024;
    const UPLOAD_BODY_LIMIT: usize = MAX_UPLOAD_FILE_BYTES / 3 * 4 + 64 * 1024;
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/build", get(build_info))
        .route("/drain", get(drain_status).post(begin_drain))
        .route("/drain/release", post(release_drain))
        .route("/agents", get(list_agents).post(create_agent))
        .route("/agents/{agent_id}/now", get(agent_now::agent_now))
        .route("/agents/{agent_id}/board", get(agent_board))
        .route("/agents/{agent_id}/inbox", get(agent_inbox))
        .route("/agents/{agent_id}/status", post(set_agent_status))
        .route("/agents/{agent_id}/color", post(set_agent_color))
        .route("/agents/{agent_id}/character", post(set_agent_character))
        .route("/agents/{agent_id}/nickname", post(set_agent_nickname))
        .route("/agents/{agent_id}/profile", post(set_agent_profile))
        .route(
            "/agents/{agent_id}/desk-profile",
            post(set_agent_desk_profile),
        )
        .route(
            "/agents/{agent_id}/context",
            post(agent_routes::set_agent_context),
        )
        .route(
            "/agents/{agent_id}/overflow",
            post(agent_routes::set_agent_overflow),
        )
        .route(
            "/agents/{agent_id}/unread",
            post(agent_routes::set_agent_unread),
        )
        .route(
            "/agents/{agent_id}/reach",
            get(get_agent_reach).put(put_agent_reach),
        )
        .route(
            "/agents/{agent_id}/sessions/{session_id}/release",
            post(agent_routes::release_agent_session),
        )
        .route("/agents/{agent_id}", axum::routing::delete(delete_agent))
        .merge(coordination::router())
        .merge(groups::router())
        .merge(loose_ends::router())
        .route(
            "/coordination/direct/messages",
            get(direct::direct_list_messages).post(direct::direct_send_message),
        )
        .route(
            "/coordination/direct/threads",
            get(direct::direct_list_threads),
        )
        .route("/coordination/direct/read", post(direct::direct_mark_read))
        .route(
            "/coordination/direct/read-through",
            post(direct::direct_mark_read_through),
        )
        .route(
            "/coordination/messages/{event_id}/items/{id}",
            get(read_item),
        )
        .route(
            "/coordination/messages/{event_id}/unsend",
            post(direct::unsend_message),
        )
        .route("/coordination/direct/answer", post(direct::direct_answer))
        .route("/sessions", get(list_sessions).post(open_session))
        .route("/usage", get(usage_summary))
        .route("/notifications", get(notification_replay))
        .route("/obligations/health", get(obligations_health))
        .merge(agent_wakes::router())
        .merge(memory_routes::router())
        .merge(artifact_routes::router())
        .merge(link_preview::router())
        .merge(canvas_routes::router())
        .merge(references::router())
        .merge(github_routes::router())
        .merge(lead::router())
        .route("/fs", get(browse_fs))
        .route("/fs/file", get(read_fs_file))
        .route("/fs/files", get(list_fs_files))
        .route(
            "/fs/upload",
            post(upload_fs_file).layer(DefaultBodyLimit::max(UPLOAD_BODY_LIMIT)),
        )
        .route("/fs/write", post(write_fs_file))
        .route("/fs/mkdir", post(make_fs_dir))
        .route("/fs/delete", post(delete_fs_path))
        .route("/fs/rename", post(rename_fs_path))
        .route("/fs/download", get(download_fs_file))
        .route("/attach", get(attach_ws))
        .route("/shells", get(shells_ws))
        .route("/events", get(events_ws))
        .route("/config", get(get_config))
        .route("/config/profile", put(put_profile).delete(delete_profile))
        .route("/config/keep_task_profile", post(set_keep_task_profile))
        .route(
            "/config/tool_mode",
            post(config_routes::set_universal_tool_mode),
        )
        .route("/config/manual_approval", post(set_manual_approval))
        .route("/config/voice", post(config_routes::set_voice))
        .merge(config_routes::classifier_router())
        .route("/config/web_search", post(config_routes::set_web_search))
        .route("/config/routing", post(set_routing))
        .route("/provider/models", post(provider_models))
        .route(
            "/vault",
            get(vault_list).put(vault_set).delete(vault_delete),
        )
        .merge(vault_rules::router())
        .route("/ambient/events", get(ambient_routes::list))
        .route("/ambient/stream", get(ambient_stream::stream))
        .route("/ambient/lease", post(ambient_routes::lease))
        .route(
            "/ambient/recording",
            get(recording_routes::get).post(recording_routes::set),
        )
        .route("/ambient/recordings/delete", post(recording_routes::delete))
        .route("/ambient/call", get(call_track::status))
        .route("/ambient/call/{call_id}/track", post(call_track::track))
        .route("/ambient/call/{call_id}/ignore", post(call_track::ignore))
        .route("/ambient/call/{call_id}/stop", post(call_track::stop))
        .route(
            "/ambient/tuning",
            get(ambient_routes::get_tuning)
                .post(ambient_routes::set_tuning)
                .delete(ambient_routes::clear_tuning),
        )
        .route(
            "/ambient/settings",
            get(ambient_routes::get_settings).post(ambient_routes::set_settings),
        )
        .route(
            "/ambient/voiceprints",
            post(ambient_routes::enroll_voiceprint).delete(ambient_routes::delete_voiceprint),
        )
        .route("/accounts", get(account_routes::list_accounts))
        .route("/accounts/add", post(account_routes::add_account))
        .route("/accounts/complete", post(account_routes::complete_account))
        .route("/accounts/remove", post(account_routes::remove_account))
        .route("/accounts/update", post(account_routes::update_account))
        .route("/xai/login", post(xai_login))
        .route("/xai/status", get(xai_status))
        .route("/xai/logout", post(xai_logout))
        .route("/chatgpt/login", post(chatgpt_login))
        .route("/chatgpt/status", get(chatgpt_status))
        .route("/cli-agent/status", get(cli_agent_status))
        .route("/reasoning", get(reasoning_spec))
        .route("/chatgpt/logout", post(chatgpt_logout))
        .route("/session/model", post(set_session_model))
        .route("/session/limit", post(routing_routes::resolve_limit))
        .route("/session/rewind", post(rewind_session))
        .route("/session/fork", post(fork_session))
        .route("/session/exec", post(exec_in_session))
        .route("/session/delete", post(delete_session))
        .route("/session/settle", post(settle_routes::settle_route))
        .route("/session/keep_awake", post(settle_routes::keep_awake_route))
        .route(
            "/session/tool_mode",
            get(config_routes::get_session_tool_mode).post(config_routes::set_session_tool_mode),
        )
        .route(
            "/session/resume_mode",
            post(settle_routes::resume_mode_route),
        )
        .route("/session/cache", get(settle_routes::cache_route))
        .route("/session/unsettle", post(settle_routes::unsettle_route))
        .route(
            "/session/interrupt",
            post(session_routes::interrupt_session),
        )
        .route("/session/rename", post(rename_session))
        .route("/session/compact", post(session_routes::compact_session))
        .route("/session/wait", post(session_routes::wait_session))
        .route("/session/seen", post(session_routes::seen_session))
        .route("/session/handoff", post(handoff::handoff_route))
        .route("/git/worktrees", get(git_worktrees))
        .route("/git/status", get(git_status))
        .route("/git/diff", get(git_diff))
        .route("/git/log", get(git_log))
        .route("/git/branches", get(git_branches))
        .route("/git/stage", post(git_stage))
        .route("/git/unstage", post(git_unstage))
        .route("/git/commit", post(git_commit))
        .route("/git/checkout", post(git_checkout))
        .route("/git/push", post(git_push))
        .route("/git/pull", post(git_pull))
        .route("/bg", get(bg_list))
        .route("/bg/kill", post(bg_kill))
        .route("/bg/log", get(bg_log))
        .route("/git/stash", post(git_stash))
        .route("/git/discard", post(git_discard))
        .route("/session/checkpoint-stats", post(checkpoint_stats))
        .route("/session/turn-diff", get(session_routes::turn_diff))
        .route("/session/lane", get(session_routes::lane_detail))
        .route("/session/lane/cancel", post(session_routes::cancel_lane))
        .route("/session/lane/retry", post(session_routes::retry_lane))
        .route("/git/init", post(git_init))
        .route("/api/tools", get(tool_routes::list_tools))
        .route("/api/tools/run", post(tool_routes::run_tool))
        .layer(axum::middleware::from_fn_with_state(
            daemon.clone(),
            require_token,
        ))
        .layer(compression())
        .with_state(daemon.clone())
}

/// Run the daemon's HTTP/WS server on `127.0.0.1:port`, bring up the tunnel, and
/// print a scannable QR + connection string. The token is the app-layer auth gate.
pub async fn run_serve(
    _ownership: &DaemonOwnership,
    config: SnippetConfig,
    config_path: PathBuf,
    host: &str,
    port: u16,
    token: String,
    tunnel: Tunnel,
    supervised: bool,
) -> Result<(), String> {
    crate::serve::lifecycle::stamp_binary_hash();
    let token_for_print = token.clone();
    let mut config = config;
    config.ensure_setups();
    let store = crate::store::Store::open(crate::store::default_db_path())
        .map_err(|error| format!("open store: {error}"))?;
    let daemon: Shared = Arc::new(Daemon {
        config: std::sync::Mutex::new(config),
        config_path,
        token,
        hostname: machine_hostname(),
        sessions: Mutex::new(HashMap::new()),
        shells: crate::term::SessionTerms::new(global_shell_cwd()),
        git_write: Mutex::new(()),
        admission_owner: uuid::Uuid::new_v4().to_string(),
        queue_hidden: std::sync::Mutex::new(HashMap::new()),
        queue_revision: AtomicU64::new(0),
        drain: DrainControl::default(),
        lead_root: mc::LeadStore::default_root(None),
        store,
        coordination_events: tokio::sync::broadcast::channel(256).0,
        recurring_root: crate::recurring::default_root(),
        canvas: crate::canvas::CanvasService::default_instance(),
    });

    let _ = LIVE_DAEMON.set(daemon.clone());
    // Register the built-in agents before anything can address them.
    lead::register_builtin_agents(&daemon);
    // Before any loop runs: an event this process presents must not be requeued.
    if let Err(error) = daemon.store.requeue_inflight_desk_events() {
        eprintln!("[restart] requeue inflight desk events failed: {error}");
    }
    ambient_routes::resume(daemon.clone());
    ambient_room::init(daemon.clone());
    call_track::recover(daemon.clone());
    call_track::sweep_loop(daemon.clone());
    ambient_routes::warm_voice(daemon.clone());
    {
        static RESUME: std::sync::OnceLock<(Shared, tokio::runtime::Handle)> =
            std::sync::OnceLock::new();
        let _ = RESUME.set((daemon.clone(), tokio::runtime::Handle::current()));
        crate::speech::set_resume_hook(|| {
            if let Some((d, handle)) = RESUME.get() {
                let _guard = handle.enter();
                autonomy::resume_after_barge_in(d.clone());
            }
        });
    }
    {
        let d = daemon.clone();
        let handle = tokio::runtime::Handle::current();
        crate::ambient::set_mode_hook(Box::new(move |mode, reason| {
            let d = d.clone();
            let body = format!("Ambient mode is now {mode} ({reason}).");
            handle.spawn(async move {
                agent_routes::record_agent_message(
                    &d,
                    crate::lead::SESSION_ID,
                    "ambient mode",
                    &body,
                    false,
                )
                .await;
            });
        }));
    }

    // Background self-update: periodically check for a newer release and replace
    // the binary in place; the binary watch below restarts onto it.
    if !crate::update::disabled() {
        tokio::spawn(self_update_loop());
    }
    // Binary watch: detect external replacement (manual `cp` + `mv`) and
    // restart onto it once every session is between turns.
    {
        let d = daemon.clone();
        tokio::spawn(async move { binary_watch_loop(d, supervised).await });
    }
    // Watch config.toml: when it changes (a profile edited in the app/TUI, an
    // added model, image support toggled, …) reload it and rebuild the model of
    // every live session so the change takes effect WITHOUT a manual model switch.
    {
        let d = daemon.clone();
        tokio::spawn(async move { config_watch_loop(d).await });
    }
    {
        let d = daemon.clone();
        tokio::spawn(async move { worktree_totals_loop(d).await });
    }
    tokio::spawn(github_routes::pr_refresh_loop());
    {
        let d = daemon.clone();
        tokio::spawn(async move { lead::dispatch_loop(d).await });
    }
    {
        let d = daemon.clone();
        tokio::spawn(async move { autonomy::autonomy_loop(d).await });
    }
    {
        let d = daemon.clone();
        let groups_d = d.clone();
        let fallback_d = d.clone();
        tokio::spawn(async move { direct::direct_dispatch_loop(d).await });
        tokio::spawn(async move { groups::group_dispatch_loop(groups_d).await });
        let restart_d = fallback_d.clone();
        let disk_d = fallback_d.clone();
        tokio::spawn(async move { due::due_loop(fallback_d).await });
        tokio::spawn(async move { disk::watch_loop(disk_d).await });
        tokio::spawn(async move { direct::restart_continuation(restart_d).await });
        tokio::spawn(crate::bg::watch_loop());
    }
    {
        let d = daemon.clone();
        tokio::spawn(async move { recurring::tick_loop(d).await });
    }
    {
        let d = daemon.clone();
        tokio::spawn(async move { coordination::coordination_wake_loop(d).await });
    }
    {
        let d = daemon.clone();
        tokio::spawn(async move { memory_routes::consolidation_loop(d).await });
    }
    {
        let d = daemon.clone();
        tokio::spawn(async move { drain_start_flush_loop(d).await });
    }
    {
        let d = daemon.clone();
        tokio::spawn(async move { settle_routes::settle_loop(d).await });
    }
    {
        let d = daemon.clone();
        tokio::spawn(async move { ws::terminal_pump_loop(d).await });
    }
    if let Some(rx) = crate::routing::subscribe() {
        let d = daemon.clone();
        tokio::spawn(async move { routing_routes::routing_loop(d, rx).await });
    }
    let app = daemon_router(&daemon);
    let addr: SocketAddr = format!("{host}:{port}")
        .parse()
        .map_err(|e| format!("invalid bind address {host}:{port}: {e}"))?;
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| format!("bind {addr}: {e}"))?;

    let listener = axum::serve::ListenerExt::tap_io(listener, |tcp| {
        let _ = tcp.set_nodelay(true);
    });
    let mut server = tokio::spawn(async move { axum::serve(listener, app).await });

    // A tunnel the user asked for by name is fatal when it fails. Auto mode with
    // nothing set up stays local and prints how to set one up.
    let (public_url, running) = match tunnel::open(tunnel, port).await {
        Ok(up) => up,
        Err(e) => {
            server.abort();
            return Err(format!("could not establish the tunnel: {e}"));
        }
    };

    // This stdout is a LOG (the daemonized worker's serve.log / the journal in
    // supervised mode), never a user terminal — the launcher and `--status` print
    // the real QR from serve.json. Keep the token out of it.
    println!(
        "serve up at {public_url} (token elided — `snippet serve --status` shows the connection)"
    );
    write_serve_state(&public_url, &token_for_print, host, port);
    crate::serve::lifecycle::stamp_binary_hash();

    // Run until the listener dies or we get SIGTERM/SIGINT (`serve --stop`); either
    // way tear down the tunnel so cloudflared doesn't linger, and clear our pidfile.
    let result = tokio::select! {
        joined = &mut server => match joined {
            Ok(inner) => inner.map_err(|e| e.to_string()),
            Err(e) => Err(e.to_string()),
        },
        _ = shutdown_signal() => Ok(()),
    };
    crate::checkpoint::shutdown();
    let interrupted = tokio::time::timeout(
        Duration::from_secs(2),
        snapshot_interrupted_sessions(&daemon),
    )
    .await
    .unwrap_or_default();
    server.abort();
    running.stop().await;
    // Append daemon_restart AFTER running.stop() so shutdown tool_result and
    // turn_changes events flush first and daemon_restart stays the final event.
    let _ = tokio::time::timeout(
        Duration::from_secs(3),
        announce_restart(&daemon, interrupted),
    )
    .await;
    let _ = std::fs::remove_file(state_json_path());
    let _ = std::fs::remove_file(pid_path());
    result
}

async fn snapshot_interrupted_sessions(d: &Shared) -> Vec<(String, crate::harness::HarnessState)> {
    let live: Vec<(String, PathBuf)> = d
        .sessions
        .lock()
        .await
        .iter()
        .filter(|(_, l)| !l.join.is_finished())
        .map(|(id, l)| (id.clone(), l.state_path.clone()))
        .collect();
    let mut out = Vec::new();
    for (id, path) in live {
        let Some(meta) = read_session_meta(&path) else {
            continue;
        };
        if meta.status == crate::harness::HarnessStatus::Running
            || meta.status == crate::harness::HarnessStatus::WaitingForInput
            || !meta.human_waiting.is_empty()
            || has_running_lane(&meta)
        {
            out.push((id, meta));
        }
    }
    out
}

fn has_running_lane(state: &crate::harness::HarnessState) -> bool {
    let running = crate::lanes::LaneStatus::Running;
    state.lanes.iter().any(|lane| lane.status == running)
}

async fn announce_restart(d: &Shared, interrupted: Vec<(String, crate::harness::HarnessState)>) {
    for (id, meta) in interrupted {
        let event = crate::harness::HarnessEvent::SystemDecision {
            step: "daemon_restart".to_string(),
            reasoning: "Snippet restarted mid-turn; resuming automatically".to_string(),
        };
        let _ = d
            .store
            .append_conversation_events(&id, &[event], &chrono::Utc::now().to_rfc3339());
        relay_restart(&d.store, &id, &meta);
    }
}

fn unauthorized() -> Response {
    api_error(StatusCode::UNAUTHORIZED, "unauthorized")
}

/// The one error shape every route returns: `{"error": "..."}` with a real status.
fn item_error(refusal: crate::items::Refusal) -> Response {
    let status = if refusal.code == "item_not_saved" {
        StatusCode::INTERNAL_SERVER_ERROR
    } else {
        StatusCode::BAD_REQUEST
    };
    (status, Json(refusal)).into_response()
}

const ITEMS_UNSUPPORTED: &str = "Notes, files and Snippet items can't be sent here yet. Nothing was sent.";

const APP_OUTDATED: &str = "Update the Snippet app to send files. Nothing was sent.";

const APP_OUTDATED_REPEAT: &str =
    "Update the Snippet app to send files. An earlier message with this id was already received.";

/// Places that cannot keep items refuse them, since ignoring the field would lose a file silently.
fn refuse_items(meta: &serde_json::Value) -> Result<(), Response> {
    if has_items(meta) {
        return Err(item_error(crate::items::Refusal::new(
            "items_unsupported",
            ITEMS_UNSUPPORTED,
        )));
    }
    Ok(())
}

fn has_items(meta: &serde_json::Value) -> bool {
    !meta.is_null() && meta.as_array().is_none_or(|items| !items.is_empty())
}

fn idempotency_conflict() -> Response {
    (
        StatusCode::CONFLICT,
        Json(serde_json::json!({
            "error": "idempotency_conflict",
            "message": "this idempotency key already belongs to a different send",
        })),
    )
        .into_response()
}

/// Validate a send's items before anything else is looked up.
fn check_items(
    body: &str,
    meta: &mut [crate::items::Input],
    reaction: bool,
) -> Result<(), Response> {
    if !meta.is_empty() && reaction {
        return Err(item_error(crate::items::Refusal::new(
            "invalid_meta",
            "meta cannot accompany a reaction",
        )));
    }
    crate::items::normalize(body, meta).map_err(item_error)
}

/// Whether a request repeats the one that saved this message.
fn repeats(
    saved: &serde_json::Value,
    fingerprint: &str,
    words: &str,
    old_files: &serde_json::Value,
) -> bool {
    // A message saved before fingerprints has nothing to compare, so its retry returns it.
    let Some(original) = saved["request_fingerprint"].as_str() else {
        return true;
    };
    if !has_items(old_files) {
        return original == fingerprint;
    }
    // Only an earlier daemon saved files without items, so the send was accepted before the update.
    has_items(&saved["attachments"])
        && saved.get("meta").is_none()
        && saved["body"]
            .as_str()
            .is_some_and(|body| body.starts_with(words.trim()))
}

/// The body to save and, when the send carries items, their pinned list.
async fn prepare_body(
    d: &Shared,
    sender: (&str, &str),
    body: &str,
    old_files: &serde_json::Value,
    meta: Vec<crate::items::Input>,
) -> Result<(String, Option<serde_json::Value>), Response> {
    // Refused only here, after the replay lookup, so a retry of a saved send is not told it failed.
    if has_items(old_files) {
        // The app shows `error` as it stands, so it is words and not a code.
        return Err(api_error(StatusCode::BAD_REQUEST, APP_OUTDATED));
    }
    if meta.is_empty() {
        return Ok((body.trim().to_string(), None));
    }
    let (store, body) = (d.store.clone(), body.to_string());
    let sender = [(sender.0.to_string(), sender.1.to_string())];
    // Uploads reach 1 GB, so copying and hashing stays off the async workers.
    tokio::task::spawn_blocking(move || crate::items::prepare(&store, &sender, &body, &meta))
        .await
        .map_err(|error| api_error(StatusCode::INTERNAL_SERVER_ERROR, error))?
        .map(|(body, meta)| (body, Some(meta)))
        .map_err(item_error)
}

/// GET /coordination/messages/{event_id}/items/{id}: open one item of a message.
async fn read_item(
    axum::extract::State(d): axum::extract::State<Shared>,
    axum::extract::Path((event, id)): axum::extract::Path<(String, String)>,
) -> Response {
    let reader = ("human", crate::coordination::LOCAL_HUMAN_ID);
    match crate::items::read(&d.store, reader, &event, &id) {
        Some(item) => Json(item).into_response(),
        None => api_error(StatusCode::NOT_FOUND, "item_unavailable"),
    }
}

pub(crate) fn api_error(status: StatusCode, message: impl std::fmt::Display) -> Response {
    (
        status,
        Json(serde_json::json!({ "error": message.to_string() })),
    )
        .into_response()
}

/// Project a tool error envelope onto the HTTP API. The top-level `error`
/// string remains the compatibility shape while stable machine fields travel
/// beside it, so older clients can keep reading prose and newer callers do not
/// have to parse it.
pub(crate) fn actionable_api_error(status: StatusCode, error: &serde_json::Value) -> Response {
    let Some(object) = error.as_object() else {
        return api_error(status, "tool execution failed");
    };
    let Some(message) = object.get("message").and_then(serde_json::Value::as_str) else {
        return api_error(status, "tool execution failed");
    };
    let machine_keys = object
        .keys()
        .any(|key| !matches!(key.as_str(), "code" | "message" | "user_message"));
    if !machine_keys {
        return api_error(status, message);
    }
    let mut body = serde_json::Map::new();
    body.insert("error".into(), serde_json::json!(message));
    for (key, value) in object {
        if matches!(key.as_str(), "message" | "user_message") {
            continue;
        }
        body.insert(key.clone(), value.clone());
    }
    (status, Json(serde_json::Value::Object(body))).into_response()
}

async fn obligations_health(State(d): State<Shared>) -> Response {
    let gaps = match d.store.obligation_gaps() {
        Ok(gaps) => gaps,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let healthy = gaps.is_healthy();
    let mut rungs = serde_json::Map::new();
    for (kind, phase, count) in d.store.obligation_phase_counts().unwrap_or_default() {
        if let Some(kinds) = rungs
            .entry(kind)
            .or_insert_with(|| serde_json::json!({}))
            .as_object_mut()
        {
            kinds.insert(phase, serde_json::json!(count));
        }
    }
    Json(serde_json::json!({
        "gaps": gaps,
        "healthy": healthy,
        "rungs": rungs,
    }))
    .into_response()
}

#[derive(Deserialize)]
struct TokenQuery {
    token: Option<String>,
}

/// Every route needs the daemon token except `/health`, the MCP bridge (its token
/// is in the path) and signed artifact links (`/a/{exp}/{sig}` and the stills at
/// `/a-still/{exp}/{sig}`, checked by their handlers).
async fn require_token(
    State(d): State<Shared>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let path = request.uri().path();
    let open = path == "/health" || path.starts_with("/a/") || path.starts_with("/a-still/");
    let token = Query::<TokenQuery>::try_from_uri(request.uri())
        .ok()
        .and_then(|q| q.0.token);
    if open || d.authed(&token) {
        next.run(request).await
    } else {
        unauthorized()
    }
}

const STALE_RUNNING_SECS: i64 = 600;

/// Marks idle the runs a killed worker left "running": no loop and no activity for ten minutes.
pub(crate) async fn settle_stale_running(d: &Shared) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let live: std::collections::HashSet<String> = d
        .sessions
        .lock()
        .await
        .iter()
        .filter(|(_, l)| !l.join.is_finished())
        .map(|(id, _)| id.clone())
        .collect();
    let store = d.store.clone();
    let cutoff = now - STALE_RUNNING_SECS;
    let _ = tokio::task::spawn_blocking(move || {
        for s in list_device_sessions() {
            if s.status != "running"
                || now - s.last_active <= STALE_RUNNING_SECS
                || live.contains(&s.id)
            {
                continue;
            }
            let _ = store.park_session_row(
                &s.id,
                &crate::harness::StatusWhy::Stale,
                Some("running"),
                Some(cutoff),
            );
        }
    })
    .await;
}

#[derive(Deserialize)]
struct ListQuery {
    #[serde(default)]
    folder: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

// GET /sessions[?folder=] — device sessions (optionally scoped to one folder),
// each with a `running` flag.
async fn list_sessions(State(d): State<Shared>, Query(q): Query<ListQuery>) -> Response {
    let mut sessions = list_device_sessions();
    // A folder's sessions include those in worktrees made from it.
    if let Some(folder) = q.folder.as_deref().filter(|f| !f.is_empty()) {
        sessions.retain(|s| s.folder == folder || s.origin_folder.as_deref() == Some(folder));
    }
    if let Some(n) = q.limit {
        sessions.truncate(n);
    }
    crate::session_stats::attach_git(&mut sessions);
    github_routes::attach_cached_prs(&mut sessions);
    let live: HashMap<String, (bool, Option<String>)> = {
        let live = d.sessions.lock().await;
        sessions
            .iter()
            .filter_map(|s| {
                live.get(&s.id)
                    .map(|l| (s.id.clone(), (!l.join.is_finished(), l.profile.clone())))
            })
            .collect()
    };
    let task_profiles = d.in_progress_task_profiles();
    let out: Vec<serde_json::Value> = sessions
        .into_iter()
        .map(|mut s| {
            let live_s = live.get(&s.id);
            let alive = live_s.is_some_and(|(alive, _)| *alive);
            // A run left "running" by a killed worker stays stuck forever; with no loop
            // and no activity for 10 minutes it is not running.
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);
            if s.status == "running"
                && !alive
                && now - s.last_active > STALE_RUNNING_SECS
                && d.store
                    .park_session_row(
                        &s.id,
                        &crate::harness::StatusWhy::Stale,
                        Some("running"),
                        Some(now - STALE_RUNNING_SECS),
                    )
                    .unwrap_or(false)
            {
                s.status = "idle".to_string();
            }
            let running = s.status == "running";
            s.came_back = crate::session::compute_came_back(
                &s.id,
                s.managed_by == "agent" && !s.taken_over,
                &s.status,
                s.finished_at,
                s.user_seen_at,
            ) && !alive;
            crate::session_stats::attach_running_since(&mut s);
            // A live session without a profile runs on the default, whatever it would start on now.
            let profile = live_s.and_then(|(_, p)| p.clone()).or_else(|| {
                (!alive).then(|| state_path_for_id(&s.id))??;
                d.listed_profile(&s, &task_profiles)
            });
            let mut v = serde_json::to_value(&s).unwrap_or_default();
            if let Some(obj) = v.as_object_mut() {
                obj.insert("running".into(), serde_json::json!(running));
                obj.insert("profile".into(), serde_json::json!(profile));
            }
            v
        })
        .collect();
    Json(out).into_response()
}

#[derive(Deserialize)]
struct UsageQuery {
    #[serde(default)]
    since: Option<i64>,
}

async fn usage_summary(State(d): State<Shared>, Query(q): Query<UsageQuery>) -> Response {
    let totals = match d.store.usage_totals(q.since) {
        Ok(rows) => rows,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let sessions: HashMap<String, u64> = d
        .store
        .usage_sessions_by_provider(q.since)
        .unwrap_or_default()
        .into_iter()
        .collect();
    let pooled = |provider: &str| {
        crate::accounts::active(provider)
            .and_then(|id| crate::accounts::usage(provider, &id))
            .filter(|rate| rate.is_reported())
    };
    crate::claude_usage::refresh_if_stale(300);
    crate::devin_usage::refresh_if_stale(300);
    crate::antigravity::refresh_quota_if_stale(300);
    // Only the active account's limits: the one new work runs on.
    let chatgpt_rates: Vec<crate::llm::RateLimitSnapshot> = pooled("chatgpt")
        .or_else(|| crate::chatgpt::read_global_usage().filter(|rate| rate.is_reported()))
        .into_iter()
        .collect();
    let claude_rates: Vec<crate::llm::RateLimitSnapshot> = {
        let active = crate::accounts::active("claude-code");
        let snaps = active
            .as_deref()
            .map(crate::claude_usage::cached_for)
            .unwrap_or_default();
        if !snaps.is_empty() {
            snaps
        } else if active.is_some() {
            pooled("claude-code").into_iter().collect()
        } else {
            crate::harness::claude_rate_limits()
                .filter(|rate| rate.is_reported())
                .into_iter()
                .collect()
        }
    };
    let devin_rates = crate::devin_usage::cached();
    let agy_quota = crate::antigravity::cached_quota()
        .map(|(_, groups)| groups)
        .unwrap_or_default();
    let mut order: Vec<String> = Vec::new();
    let mut providers: HashMap<String, serde_json::Value> = HashMap::new();
    for row in totals {
        let entry = providers.entry(row.provider.clone()).or_insert_with(|| {
            order.push(row.provider.clone());
            let rate_limits: Vec<serde_json::Value> = match row.provider.as_str() {
                "chatgpt" => chatgpt_rates.iter().map(|r| serde_json::to_value(r).unwrap_or_default()).collect(),
                "claude-code" => claude_rates.iter().map(|r| serde_json::to_value(r).unwrap_or_default()).collect(),
                "devin" => devin_rates.iter().map(|r| serde_json::to_value(r).unwrap_or_default()).collect(),
                "antigravity" => agy_quota.iter().map(|r| serde_json::to_value(r).unwrap_or_default()).collect(),
                _ => Vec::new(),
            };
            serde_json::json!({
                "provider": row.provider,
                "model": row.model,
                "sessions": sessions.get(&row.provider).copied().unwrap_or(0),
                "calls": 0,
                "total_tokens": 0,
                "prompt_tokens": 0,
                "completion_tokens": 0,
                "cache_read_tokens": 0,
                "cache_creation_tokens": 0,
                "rate_limits_supported": crate::config::provider_reports_rate_limits(&row.provider),
                "rate_limits": rate_limits,
                "accounts": if crate::accounts::is_pooled(&row.provider) { serde_json::to_value(crate::accounts::list(&row.provider)).unwrap_or_default() } else { serde_json::json!([]) },
                "models": [],
            })
        });
        let Some(obj) = entry.as_object_mut() else {
            continue;
        };
        for (key, value) in [
            ("calls", row.calls),
            ("total_tokens", row.total_tokens),
            ("prompt_tokens", row.prompt_tokens),
            ("completion_tokens", row.completion_tokens),
            ("cache_read_tokens", row.cache_read_tokens),
            ("cache_creation_tokens", row.cache_creation_tokens),
        ] {
            let current = obj[key].as_u64().unwrap_or(0);
            obj.insert(key.into(), serde_json::json!(current.saturating_add(value)));
        }
        if let Some(models) = obj.get_mut("models").and_then(|m| m.as_array_mut()) {
            models.push(serde_json::to_value(&row).unwrap_or_default());
        }
    }
    let list: Vec<serde_json::Value> = order
        .into_iter()
        .filter_map(|p| providers.remove(&p))
        .collect();
    Json(serde_json::json!({ "providers": list, "since": q.since })).into_response()
}

#[derive(Deserialize)]
struct OpenReq {
    folder: String,
    #[serde(default = "default_true")]
    resume: bool,
    /// Optional profile to build this session's model from (else the global active).
    #[serde(default)]
    profile: Option<String>,
    /// Start a brand-new conversation in the folder (a fresh `conversations/<uuid>.json`)
    /// instead of opening the folder's default session. Lets a folder hold many
    /// conversations, like the TUI — the existing ones are left untouched.
    #[serde(default)]
    new_conversation: bool,
    /// Work in a new git worktree of the folder, or in the folder itself.
    /// Required: where a session's edits land is the caller's choice.
    workspace: crate::session::WorkspaceMode,
}
fn default_true() -> bool {
    true
}

// POST /sessions {folder, resume?} — open a folder, start/resume its session.
async fn open_session(State(d): State<Shared>, Json(req): Json<OpenReq>) -> Response {
    let folder =
        match crate::session::checked_session_workspace(Path::new(&req.folder), req.workspace) {
            Ok(folder) => folder,
            Err(error) => return api_error(StatusCode::BAD_REQUEST, error),
        };
    let base_state = {
        let c = d.config.lock().unwrap();
        c.for_workspace(folder.clone()).state_path
    };
    // Default session vs new conversation branch.
    let (sp, resume) = if req.new_conversation {
        let path = base_state
            .join("conversations")
            .join(uuid::Uuid::new_v4().to_string());
        (path, false)
    } else {
        (base_state.clone(), req.resume)
    };
    // Canonical (filename stripped) so this matches `session_id_for_state_path`.
    let id = crate::conversations::canonical_session_id(
        &sp.strip_prefix(workspaces_root())
            .unwrap_or(&sp)
            .display()
            .to_string(),
    );
    // Effective model: a persisted per-conversation override is AUTHORITATIVE on
    // resume — the app re-sends a profile on plain navigation (foregrounding,
    // reopening the chat), and honoring it silently reverted the model the user
    // set for this chat via /session/model. An explicit profile only seeds a
    // conversation that has no override yet (e.g. new_conversation).
    let pin_or_task = d
        .active_task_profile(&id)
        .or_else(|| d.pinned_session_profile(&id, &sp));
    let explicit = req
        .profile
        .as_deref()
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .map(str::to_string);
    let profile = pin_or_task
        .clone()
        .or_else(|| explicit.clone())
        .or_else(|| d.resume_profile(&id, &sp));
    let cfg = {
        let c = d.config.lock().unwrap();
        let mut w = c.for_workspace(folder.clone());
        apply_profile(&mut w, &profile);
        w
    };

    let mut sessions = d.sessions.lock().await;
    if !sessions.contains_key(&id) {
        if d.daemon_draining() {
            return (
                StatusCode::CONFLICT,
                Json(serde_json::json!({
                    "error": "daemon is draining for restart; new session admission is closed",
                    "draining": true
                })),
            )
                .into_response();
        }
        let handle = if resume {
            d.start_role_aware(&cfg, sp.clone(), None).await
        } else {
            start_session(
                &cfg,
                sp.clone(),
                None,
                false,
                Some(std::sync::Arc::new(std::sync::Mutex::new(
                    crate::llm::StreamBuffer::default(),
                ))),
            )
        };
        if pin_or_task.is_none()
            && let Some(name) = explicit
        {
            let sp = sp.clone();
            tokio::spawn(async move {
                for _ in 0..100 {
                    if crate::session::read_session_meta(&sp).is_some() {
                        write_session_profile(&sp, &name);
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            });
        }
        sessions.insert(id.clone(), live_from_handle(handle, profile));
    }
    Json(serde_json::json!({ "id": id, "folder": folder.display().to_string() })).into_response()
}

#[derive(Serialize)]
struct ProfileView {
    name: String,
    provider: String,
    base_url: String,
    model: String,
    has_key: bool,
    active: bool,
    context_window: u64,
    compact_at_pct: u8,
    reasoning_effort: Option<String>,
    stream: bool,
    /// Returned so profile editors can round-trip it — without it, an app edit
    /// can only guess and silently resets the flag.
    supports_images: bool,
    /// xAI only: attach the built-in X search server tool.
    #[serde(default)]
    x_search: bool,
}

#[derive(Serialize)]
struct ConfigView {
    profiles: Vec<ProfileView>,
    active: Option<String>,
    theme: Option<String>,
    manual_approval: bool,
    keep_task_profile: bool,
    tool_mode: Option<&'static str>,
    routing: std::collections::BTreeMap<&'static str, Vec<String>>,
    limited: std::collections::HashMap<String, i64>,
    hostname: String,
    voice: config_routes::VoiceView,
    web_search: config_routes::WebSearchView,
}

// GET /config — profiles with keys redacted (has_key only), active profile, theme.
async fn get_config(State(d): State<Shared>) -> Response {
    d.reload_config().await; // reflect profiles the TUI added/removed
    let c = d.config.lock().unwrap();
    let active = c.active_setup.clone();
    let mut profiles = Vec::new();
    if let Some(setups) = c.setups.as_ref() {
        for (name, m) in setups {
            profiles.push(ProfileView {
                name: name.clone(),
                provider: m.provider.clone(),
                base_url: m.base_url.clone(),
                model: m.model.clone(),
                has_key: !m.api_key.trim().is_empty(),
                active: active.as_deref() == Some(name.as_str()),
                context_window: m.context_window,
                compact_at_pct: m.compact_at_pct,
                reasoning_effort: m.reasoning_effort.clone(),
                stream: m.stream,
                supports_images: m.supports_images,
                x_search: m.x_search,
            });
        }
    }
    Json(ConfigView {
        profiles,
        active,
        theme: c.theme.clone(),
        manual_approval: c.manual_approval,
        keep_task_profile: c.keep_task_profile,
        tool_mode: crate::code_mode::mode::universal(),
        routing: crate::routing::Route::ALL
            .into_iter()
            .map(|r| (r.key(), crate::routing::configured(&c, r)))
            .collect(),
        limited: crate::routing::limited_now(),
        hostname: d.hostname.clone(),
        voice: config_routes::VoiceView::of(&c),
        web_search: config_routes::WebSearchView::of(&c),
    })
    .into_response()
}

fn skip_lean_for_voice(text: &str) -> bool {
    text.contains("<ambient_turn")
}

/// Whether the next user turn should continue lean first: the session's stored
/// resume mode over its prompt-cache state. `attended` marks a live client
/// send, where `ask` leaves the choice to the app.
fn resume_lean(id: &str, attended: bool) -> bool {
    let Some(store) = crate::session::store_for_sessions() else {
        return false;
    };
    let Some(row) = store.get_session_row(id).ok().flatten() else {
        return false;
    };
    let Ok((Some(touched), Some(context))) = store.cache_touch(&row.id) else {
        return false;
    };
    let ttl = crate::settle::ttl_for(&crate::settle::profile_cache_ttls(), row.profile.as_deref());
    let lapsed =
        context > 0 && crate::settle::idle_secs(chrono::Utc::now().timestamp(), touched) >= ttl;
    let slept = store.slept_since_turn(&row.id).unwrap_or(false);
    crate::settle::resume_action(&row.resume_mode, lapsed, attended, slept)
}

#[cfg(test)]
mod item_tests;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod wake_tests {
    use super::*;

    #[test]
    fn user_messages_wake_a_settled_session() {
        assert!(wakes_settled(&LoopInput::UserMessage("hi".into())));
        assert!(!wakes_settled(&LoopInput::Compact));
    }

    #[test]
    fn voice_turns_skip_the_lean_handover() {
        assert!(skip_lean_for_voice(
            "<ambient_turn mode=\"active\" ids=\"a\">hi</ambient_turn>"
        ));
        assert!(!skip_lean_for_voice("hello there"));
        assert!(!skip_lean_for_voice(
            "<ambient_resume>back</ambient_resume>"
        ));
    }
}
