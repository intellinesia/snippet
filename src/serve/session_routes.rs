use super::api_error;
use super::*;

pub(crate) fn session_event_page(
    events: &[crate::harness::HarnessEvent],
    before: Option<usize>,
    limit: Option<usize>,
) -> (usize, usize, bool) {
    let end = before.unwrap_or(events.len()).min(events.len());
    let start = match limit {
        Some(size) => end.saturating_sub(size.clamp(1, 500)),
        None => turn_page_start(&events[..end]),
    };
    (start, end, start > 0)
}

fn turn_page_start(events: &[crate::harness::HarnessEvent]) -> usize {
    const MAX_EVENTS: usize = 160;
    // Wakes count as turns, so a few quiet wakes must not empty the opening view.
    const MIN_EVENTS: usize = 120;
    const TURNS: usize = 8;
    let len = events.len();
    let floor = len.saturating_sub(MAX_EVENTS);
    let mut seen = 0;
    let mut start = floor;
    for i in (floor..len).rev() {
        if matches!(events[i], crate::harness::HarnessEvent::UserInput { .. }) {
            seen += 1;
            if seen == TURNS {
                start = i;
                break;
            }
        }
    }
    start.min(len.saturating_sub(MIN_EVENTS))
}

pub(crate) fn clip_json(
    value: &mut serde_json::Value,
    string_limit: usize,
    array_limit: usize,
) -> bool {
    match value {
        serde_json::Value::String(text) if text.len() > string_limit => {
            let mut cut = string_limit;
            while !text.is_char_boundary(cut) {
                cut -= 1;
            }
            text.truncate(cut);
            true
        }
        serde_json::Value::Array(items) => {
            let mut clipped = items.len() > array_limit;
            items.truncate(array_limit);
            for item in items.iter_mut() {
                clipped |= clip_json(item, string_limit, array_limit);
            }
            clipped
        }
        serde_json::Value::Object(map) => {
            let mut clipped = false;
            for item in map.values_mut() {
                clipped |= clip_json(item, string_limit, array_limit);
            }
            clipped
        }
        _ => false,
    }
}

pub(crate) fn wire_events(events: &[crate::harness::HarnessEvent]) -> serde_json::Value {
    wire_events_slice(events, 0)
}

pub(crate) fn wire_events_slice(
    all: &[crate::harness::HarnessEvent],
    start: usize,
) -> serde_json::Value {
    let mut pending: std::collections::VecDeque<(String, String)> =
        std::collections::VecDeque::new();
    let mut out = Vec::with_capacity(all.len().saturating_sub(start));
    for (idx, event) in all.iter().enumerate() {
        let mut rewritten: Option<(String, Option<serde_json::Value>, String)> = None;
        match event {
            crate::harness::HarnessEvent::ToolCall {
                tool_name,
                arguments,
            } => {
                if let Ok(Some((internal, lowered))) = crate::surface::lower(tool_name, arguments)
                    && internal != *tool_name
                {
                    pending.push_back((tool_name.clone(), internal.clone()));
                    rewritten = Some((internal, Some(lowered), tool_name.clone()));
                }
            }
            crate::harness::HarnessEvent::ToolResult { tool_name, .. }
            | crate::harness::HarnessEvent::InvalidToolCall { tool_name, .. } => {
                if let Some(pos) = pending.iter().position(|(s, _)| s == tool_name)
                    && let Some((surface, internal)) = pending.remove(pos)
                {
                    rewritten = Some((internal, None, surface));
                }
            }
            _ => {}
        }
        if idx < start {
            continue;
        }
        let mut v = serde_json::to_value(event).unwrap_or_default();
        // Keep absolute event offsets stable across pages, deltas and rewinds.
        if let crate::harness::HarnessEvent::UserInput { text }
        | crate::harness::HarnessEvent::Steer { text } = event
        {
            let s = text.trim_start();
            if s.starts_with("<desk_events")
                || (s.starts_with("now:\n")
                    && (s.contains("<desk_events") || s.starts_with("now:\n  slots:")))
            {
                v["text"] = serde_json::json!("[Desk update]");
            } else if s.starts_with("<desk_recovery ") {
                v["text"] = serde_json::json!("[Work resumed]");
            }
            let attachments = crate::attachments::parse(text);
            if !attachments.is_empty() && v.get("text") == Some(&serde_json::json!(text)) {
                v["attachments"] = serde_json::json!(attachments);
            }
        }
        if let (Some((internal, lowered_args, surface)), Some(o)) = (rewritten, v.as_object_mut()) {
            o.insert("tool_name".into(), serde_json::Value::String(internal));
            if let Some(args) = lowered_args {
                o.insert("arguments".into(), args);
            }
            o.insert("surface_tool".into(), serde_json::Value::String(surface));
        }
        out.push(v);
    }
    serde_json::Value::Array(out)
}

const TASK_SUMMARY_TEXT_LIMIT: usize = 280;

pub(crate) fn task_summary(mut task: serde_json::Value) -> serde_json::Value {
    let Some(o) = task.as_object_mut() else {
        return task;
    };
    let mut clipped = o.remove("checklist").is_some();
    for key in ["description", "plan", "result", "handoff", "ledger", "brief"] {
        if let Some(field) = o.get_mut(key) {
            clipped |= clip_json(field, TASK_SUMMARY_TEXT_LIMIT, 8);
        }
    }
    if let Some(serde_json::Value::Array(markers)) = o.get_mut("notifications") {
        let total = markers.len();
        markers.retain(|m| m.get("delivered").and_then(|d| d.as_bool()) != Some(true));
        for marker in markers.iter_mut() {
            clip_json(marker, TASK_SUMMARY_TEXT_LIMIT, 8);
        }
        clipped |= markers.len() != total;
        o.insert("notification_count".into(), serde_json::json!(total));
    }
    o.insert("summary".into(), serde_json::json!(clipped));
    task
}

#[derive(Deserialize)]
pub(crate) struct RewindReq {
    session: String,
    checkpoint: String,
}

// The blocking restore can outlive cancellation of the HTTP request.
struct RestoreGuard(Arc<std::sync::atomic::AtomicUsize>);
impl RestoreGuard {
    fn new(d: &Daemon) -> Self {
        d.drain.restores.fetch_add(1, Ordering::AcqRel);
        Self(d.drain.restores.clone())
    }
}
impl Drop for RestoreGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

// POST /session/rewind {session, checkpoint} — restore workspace files AND
// truncate conversation history to that checkpoint. Always updates the state
// file so clients (mobile/TUI) see the truncated transcript immediately; also
// notifies a live loop when present so in-memory state matches.
pub(crate) async fn rewind_session(
    State(d): State<Shared>,
    Json(req): Json<RewindReq>,
) -> Response {
    let sessions = d.sessions.lock().await;
    if d.daemon_draining() {
        return api_error(StatusCode::CONFLICT, "rewind unavailable during drain");
    }
    let (sp, workspace) = match load_session_workspace(&req.session) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if let Err(error) = crate::checkpoint::validate_workspace(&workspace) {
        return api_error(StatusCode::BAD_REQUEST, error);
    }
    let checkpoint_id = req.checkpoint.clone();

    // Load current state (store or file — authoritative for history indices).
    let Some(mut state) = read_session_state(&sp) else {
        return api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "failed to read session state",
        );
    };

    let label = match state.apply_checkpoint_rewind(&checkpoint_id) {
        Ok(label) => label,
        Err(_) => return api_error(StatusCode::NOT_FOUND, "checkpoint not found"),
    };

    // Persist truncated history first so any client re-read sees the cut.
    // `write_session_state` targets whichever store holds the session, so a
    // rewind does not silently write a file a DB session will never read.
    if let Err(error) = crate::session::write_session_state(&sp, &state) {
        return api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to write state: {error}"),
        );
    }
    crate::items::release_unsent(&d.store, &req.session, &state.unsent);
    // Keep a live loop in sync (it may overwrite disk on its next persist otherwise).
    if let Some(s) = sessions.get(&req.session)
        && !s.join.is_finished()
    {
        if let Err(error) = s.parking.send(
            &s.input_tx,
            LoopInput::Rewind {
                checkpoint: checkpoint_id.clone(),
            },
        ) {
            return api_error(StatusCode::CONFLICT, error);
        }
    }
    let restore = RestoreGuard::new(&d);
    drop(sessions);

    // Restore workspace files to the shadow commit.
    let checkpoint_for_restore = checkpoint_id.clone();
    let result = crate::checkpoint::spawn(Some(req.session.clone()), move || {
        let _restore = restore;
        crate::checkpoint::restore(&workspace, &checkpoint_for_restore)
    })
    .await;
    match result {
        Ok(Ok(())) => Json(serde_json::json!({
            "restored": checkpoint_id,
            "label": label,
            "event_end": state.events.len(),
            "message_end": state.messages.len(),
        }))
        .into_response(),
        Ok(Err(e)) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
pub(crate) struct ExecReq {
    session: String,
    command: String,
}

// POST /session/exec {session, command} — run a shell command in the session's
// workspace and return its output. Token-gated; runs as the daemon user.
pub(crate) async fn exec_in_session(Json(req): Json<ExecReq>) -> Response {
    let (_sp, dir) = match load_session_workspace(&req.session) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if req.command.trim().is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "empty command");
    }
    let _build = crate::build_cache::enter_shell(&[&dir]).await;
    let fut = tokio::process::Command::new("sh")
        .arg("-c")
        .arg(&req.command)
        .current_dir(&dir)
        .stdin(std::process::Stdio::null())
        // On timeout the output future is dropped — kill the child then, or it
        // keeps running detached forever with no handle to find or stop it.
        .kill_on_drop(true)
        .output();
    let out = match tokio::time::timeout(Duration::from_secs(60), fut).await {
        Ok(Ok(o)) => o,
        Ok(Err(e)) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(_) => {
            return Json(serde_json::json!({
                "exit_code": -1, "stdout": "", "stderr": "timed out after 60s", "truncated": false,
            }))
            .into_response();
        }
    };
    let (stdout, t1) = clip_output(&out.stdout, 20_000);
    let (stderr, t2) = clip_output(&out.stderr, 20_000);
    Json(serde_json::json!({
        "exit_code": out.status.code().unwrap_or(-1),
        "stdout": stdout,
        "stderr": stderr,
        "truncated": t1 || t2,
    }))
    .into_response()
}

#[derive(Deserialize)]
pub(crate) struct BgReq {
    session: String,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    tail: Option<usize>,
}

// GET /bg?session — snapshot of the session's background processes.
pub(crate) async fn bg_list(Query(req): Query<BgReq>) -> Response {
    let dir = match resolve_session_dir(&req.session) {
        Ok(d) => d,
        Err(r) => return r,
    };
    Json(serde_json::json!({ "processes": crate::bg::list(&dir) })).into_response()
}

// POST /bg/kill {session, id} — terminate one background process.
pub(crate) async fn bg_kill(Json(req): Json<BgReq>) -> Response {
    let dir = match resolve_session_dir(&req.session) {
        Ok(d) => d,
        Err(r) => return r,
    };
    let Some(id) = req.id.as_deref() else {
        return api_error(StatusCode::BAD_REQUEST, "id required");
    };
    match crate::bg::kill_by_id(&dir, id) {
        Ok(_) => Json(serde_json::json!({"ok": true})).into_response(),
        Err(e) => Json(serde_json::json!({"ok": false, "error": e.to_string()})).into_response(),
    }
}

// GET /bg/log?session&id&tail? — tail a background process's log.
pub(crate) async fn bg_log(Query(req): Query<BgReq>) -> Response {
    let dir = match resolve_session_dir(&req.session) {
        Ok(d) => d,
        Err(r) => return r,
    };
    let Some(id) = req.id.as_deref() else {
        return api_error(StatusCode::BAD_REQUEST, "id required");
    };
    if !crate::bg::valid_id(id) {
        return api_error(StatusCode::BAD_REQUEST, "invalid id");
    }
    let vault = match crate::vault::Vault::load_strict() {
        Ok(vault) => vault,
        Err(e) => return api_error(StatusCode::SERVICE_UNAVAILABLE, e),
    };
    const MAX_LOG_WINDOW: u64 = 256 * 1024;
    let mut sought = false;
    let text = match std::fs::File::open(crate::bg::log_path(&dir, id)) {
        Ok(mut f) => {
            use std::io::{Read, Seek, SeekFrom};
            let mut lead = 0;
            if let Ok(meta) = f.metadata()
                && meta.len() > MAX_LOG_WINDOW
            {
                let start = meta.len() - MAX_LOG_WINDOW;
                let context = start.min(vault.context_len() as u64);
                if f.seek(SeekFrom::Start(start - context)).is_ok() {
                    sought = true;
                    lead = context;
                }
            }
            let mut buf = Vec::new();
            let _ = f.take(lead + MAX_LOG_WINDOW + 1024).read_to_end(&mut buf);
            let start = (lead as usize).min(buf.len());
            let (redacted, _) = vault.redact_range(&buf, start..buf.len());
            String::from_utf8_lossy(&redacted).into_owned()
        }
        Err(_) => String::new(),
    };
    let mut lines: Vec<&str> = text.lines().collect();
    if sought && !lines.is_empty() {
        lines.remove(0);
    }
    let start = lines.len().saturating_sub(req.tail.unwrap_or(400));
    Json(serde_json::json!({ "log": lines[start..].join("\n"), "truncated": sought || start > 0 }))
        .into_response()
}

/// Change-detector for a session, from whichever store holds it: the store's
/// row timestamp plus its log lengths, else the state file's bytes.
///
/// The attach stream re-checks on a timer, so this must stay cheap and must NOT
/// load the transcript — not loading it is the whole point of having moved it
/// into the database.
pub(crate) fn session_state_fingerprint(
    store: &crate::store::Store,
    state_path: &Path,
) -> Option<u64> {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    let id = session_id_for_state_path(state_path);
    if let Ok(Some(fingerprint)) = store.conversation_fingerprint(&id) {
        fingerprint.hash(&mut hasher);
        return Some(hasher.finish());
    }
    let bytes = std::fs::read(state_path).ok()?;
    bytes.hash(&mut hasher);
    Some(hasher.finish())
}

pub(crate) fn resolve_session_dir(session: &str) -> Result<PathBuf, Response> {
    if let Some(sp) = state_path_for_id(session)
        && let Some(state) = read_session_meta(&sp)
    {
        let dir = PathBuf::from(&state.workspace);
        if !state.workspace.is_empty() && dir.is_dir() {
            return Ok(dir);
        }
    }
    // Not a session id → treat it as a folder path (no-session git).
    let dir = PathBuf::from(session);
    if dir.is_dir() {
        return Ok(dir);
    }
    Err(api_error(
        StatusCode::NOT_FOUND,
        "no such session or directory",
    ))
}

/// Lossy-decode bytes and clip to `max` chars, returning (text, was_truncated).
pub(crate) fn clip_output(b: &[u8], max: usize) -> (String, bool) {
    let s = String::from_utf8_lossy(b);
    if s.chars().count() > max {
        (s.chars().take(max).collect::<String>() + "\u{2026}", true)
    } else {
        (s.into_owned(), false)
    }
}

#[derive(Deserialize)]
pub(crate) struct DeleteReq {
    session: String,
}

// POST /session/delete {session} — stop the live loop (if any) and delete the
// session's conversation file.
pub(crate) async fn delete_session(
    State(d): State<Shared>,
    Json(req): Json<DeleteReq>,
) -> Response {
    if !purge_session(&d, &req.session, false).await {
        return api_error(StatusCode::NOT_FOUND, "no such session");
    }
    Json(serde_json::json!({"deleted": true})).into_response()
}

/// Stop a session's loop and remove its record, transcript and artifacts. Memory is removed
/// too unless `keep_memory`. False when the session does not exist.
pub(crate) async fn purge_session(d: &Shared, id: &str, keep_memory: bool) -> bool {
    let Some(sp) = state_path_for_id(id) else {
        return false;
    };
    if let Some(s) = d.sessions.lock().await.remove(id) {
        s.join.abort();
    }
    crate::session::remove_session_files(&sp);
    if !keep_memory {
        crate::memory::delete_session_memory(id);
    }
    crate::artifacts::delete_session(id);
    if let Ok(members) = d.store.session_members(id) {
        for m in members {
            if let Some(ref child_id) = m.work_session_id {
                if child_id != id {
                    if let Some(s) = d.sessions.lock().await.remove(child_id) {
                        s.join.abort();
                    }
                    if let Some(csp) = state_path_for_id(child_id) {
                        crate::session::remove_session_files(&csp);
                    }
                    if !keep_memory {
                        crate::memory::delete_session_memory(child_id);
                    }
                    crate::artifacts::delete_session(child_id);
                }
            }
        }
    }
    true
}

#[derive(Deserialize)]
pub(crate) struct InterruptReq {
    session: String,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    actor_kind: Option<String>,
    #[serde(default)]
    actor_id: Option<String>,
}

fn stop_decision(
    actor_kind: Option<&str>,
    actor_id: Option<&str>,
    reason: &str,
) -> (String, String) {
    let kind = actor_kind.map(str::trim).filter(|kind| !kind.is_empty());
    let id = actor_id.map(str::trim).filter(|id| !id.is_empty());
    match kind {
        Some("desk") => {
            let who = id
                .map(|id| format!("desk {id}"))
                .unwrap_or_else(|| "desk".to_string());
            (
                "stopped_by_desk".to_string(),
                format!("Stopped by {who}: {reason}"),
            )
        }
        Some("lead") => (
            "stopped_by_lead".to_string(),
            format!("Stopped by Lead: {reason}"),
        ),
        Some("human") | Some("user") => (
            "stopped_by_user".to_string(),
            format!("Stopped by user: {reason}"),
        ),
        Some("system") => (
            "stopped_by_system".to_string(),
            format!("Stopped by system: {reason}"),
        ),
        _ => ("stopped".to_string(), format!("Stopped: {reason}")),
    }
}

fn cancel_persisted_running_lanes(state: &mut crate::harness::HarnessState) -> usize {
    let mut results = Vec::new();
    for record in state
        .lanes
        .iter_mut()
        .filter(|lane| lane.status == crate::lanes::LaneStatus::Running)
    {
        let Ok(title) = crate::lanes::cancel_record(record, crate::lanes::PARENT_INTERRUPT_REASON)
        else {
            continue;
        };
        results.push(crate::lanes::LaneResult {
            id: record.id.clone(),
            title,
            status: crate::lanes::LaneStatus::Cancelled,
            summary: None,
            report: None,
            error: Some(format!(
                "cancelled by parent: {}",
                crate::lanes::PARENT_INTERRUPT_REASON
            )),
            structured: None,
        });
    }
    let count = results.len();
    for result in results {
        crate::harness::record_lane_cancellation(
            state,
            &result,
            crate::lanes::PARENT_INTERRUPT_REASON,
        );
    }
    count
}

/// Interrupt a resolvable session using the same rules as POST /session/interrupt.
///
/// Kept separate from the route so daemon-internal enforcement can use the exact
/// interruption path without making a loopback HTTP request to itself. The JSON
/// shape is the route contract; internal callers inspect only `stopped`.
pub(crate) async fn interrupt_existing_session(
    d: &Shared,
    session: &str,
    sp: &Path,
    reason: Option<&str>,
    actor_kind: Option<&str>,
    actor_id: Option<&str>,
) -> serde_json::Value {
    let live = d
        .sessions
        .lock()
        .await
        .get(session)
        .is_some_and(|s| !s.join.is_finished());
    let meta = crate::session::read_session_meta(sp);
    let status = meta.as_ref().map(|s| s.status);
    let active_turn = matches!(
        status,
        Some(
            crate::harness::HarnessStatus::Running | crate::harness::HarnessStatus::WaitingForInput
        )
    );
    let lanes_running = meta.as_ref().is_some_and(|state| {
        state
            .lanes
            .iter()
            .any(|lane| lane.status == crate::lanes::LaneStatus::Running)
    });
    let working = active_turn || lanes_running;
    if !live
        && working
        && let Some(mut state) = crate::session::read_session_state(sp)
    {
        if active_turn {
            crate::harness::transition(
                &mut state,
                crate::harness::HarnessStatus::Idle,
                Some(crate::harness::StatusWhy::Restarted),
            );
        }
        let cancelled_lanes = cancel_persisted_running_lanes(&mut state);
        if crate::session::write_session_state(sp, &state).is_ok() {
            let note = match (active_turn, cancelled_lanes) {
                (true, 0) => "cleared a run left over from a restart".to_string(),
                (true, n) => format!(
                    "cleared a run and cancelled {n} delegated lane(s) left over from a restart"
                ),
                (false, n) => format!("cancelled {n} delegated lane(s) left over from a restart"),
            };
            return serde_json::json!({"stopped": true, "was": status, "cancelled_lanes": cancelled_lanes, "note": note});
        }
    }
    if !live || !working {
        return serde_json::json!({"stopped": false, "status": status, "note": "the session isn't running"});
    }
    if let Err(error) = d.deliver(session, LoopInput::Interrupt).await {
        return serde_json::json!({"stopped": false, "status": status, "note": error});
    }
    if let Some(reason) = reason.map(str::trim).filter(|r| !r.is_empty()) {
        let (step, reasoning) = stop_decision(actor_kind, actor_id, reason);
        d.deliver_or_log(
            session,
            LoopInput::Notice(crate::harness::HarnessEvent::SystemDecision { step, reasoning }),
        )
        .await;
    }
    serde_json::json!({"stopped": true, "was": status})
}

pub(crate) async fn interrupt_session(
    State(d): State<Shared>,
    Json(req): Json<InterruptReq>,
) -> Response {
    let Some(sp) = state_path_for_id(&req.session) else {
        return api_error(StatusCode::NOT_FOUND, "no such session");
    };
    let outcome = interrupt_existing_session(
        &d,
        &req.session,
        &sp,
        req.reason.as_deref(),
        req.actor_kind.as_deref(),
        req.actor_id.as_deref(),
    )
    .await;
    Json(outcome).into_response()
}

#[derive(Deserialize)]
pub(crate) struct RenameReq {
    session: String,
    title: String,
}

// POST /session/rename {session, title} — set the session's title override. A live
// session goes through its loop so the in-memory state stays in sync; otherwise the
// state file is edited directly (without reviving the loop).
pub(crate) async fn rename_session(
    State(d): State<Shared>,
    Json(req): Json<RenameReq>,
) -> Response {
    let Some(sp) = state_path_for_id(&req.session) else {
        return api_error(StatusCode::NOT_FOUND, "no such session");
    };
    {
        let sessions = d.unsealed_sessions().await;
        if let Some(s) = sessions.get(&req.session)
            && !s.join.is_finished()
        {
            return match s
                .parking
                .send(&s.input_tx, LoopInput::SetTitle(req.title.clone()))
            {
                Ok(()) => Json(serde_json::json!({"renamed": true})).into_response(),
                Err(error) => api_error(StatusCode::CONFLICT, error),
            };
        }
    }
    match crate::session::set_session_title(&sp, &req.title) {
        Ok(()) => Json(serde_json::json!({"renamed": true})).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

#[derive(Deserialize)]
pub(crate) struct CompactReq {
    session: String,
}

// POST /session/compact {session} — queue a compaction pass on the live loop,
// reviving a parked session first through the same delivery path as other controls.
pub(crate) async fn compact_session(
    State(d): State<Shared>,
    Json(req): Json<CompactReq>,
) -> Response {
    if state_path_for_id(&req.session).is_none() {
        return api_error(StatusCode::NOT_FOUND, "no such session");
    }
    if let Err(error) = d.deliver(&req.session, LoopInput::Compact).await {
        return api_error(StatusCode::SERVICE_UNAVAILABLE, error);
    }
    Json(serde_json::json!({"compact": "queued"})).into_response()
}

#[derive(Deserialize)]
pub(crate) struct WaitReq {
    session: String,
    on: String,
    until: String,
}

// POST /session/wait {session,on,until} — park as idle{waiting_on}. The input is
// applied by the loop after the current turn, so a worker can declare the wait as
// its final act without truncating that turn.
pub(crate) async fn wait_session(State(d): State<Shared>, Json(req): Json<WaitReq>) -> Response {
    if state_path_for_id(&req.session).is_none() {
        return api_error(StatusCode::NOT_FOUND, "no such session");
    }
    if req.on.trim().is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "on must say what the session waits for",
        );
    }
    if chrono::DateTime::parse_from_rfc3339(&req.until).is_err() {
        return api_error(StatusCode::BAD_REQUEST, "until must be RFC3339");
    }
    let wait = LoopInput::Wait {
        on: req.on.trim().to_string(),
        until: req.until,
    };
    if let Err(error) = d.deliver(&req.session, wait).await {
        return api_error(StatusCode::SERVICE_UNAVAILABLE, error);
    }
    Json(serde_json::json!({"waiting": true})).into_response()
}

#[derive(Deserialize)]
pub(crate) struct ForkReq {
    session: String,
    /// Checkpoint id (or unique prefix) — same cut as `/session/rewind`.
    #[serde(default)]
    checkpoint: Option<String>,
    /// Inclusive event index to keep through (snapped to a provider-safe boundary).
    /// When omitted alongside `checkpoint`, forks the full conversation.
    #[serde(default)]
    event_index: Option<usize>,
    /// Optional custom title for the forked conversation.
    #[serde(default)]
    title: Option<String>,
}

// POST /session/fork {session, checkpoint?|event_index?} — branch a NEW conversation
// at the chosen history point. Source session is left untouched. Workspace files are
// shared (not snapshotted); only conversation history is forked.
pub(crate) async fn fork_session(State(d): State<Shared>, Json(req): Json<ForkReq>) -> Response {
    let Some(sp) = state_path_for_id(&req.session) else {
        return api_error(StatusCode::NOT_FOUND, "no such session");
    };

    // Prefer the live session's own path when it is running, so the fork sees a
    // turn that has not flushed yet. The reader resolves whichever store holds
    // the session, so a database-backed session forks exactly like a file one.
    // This used to be a nested if/else cascade that repeated the same read four
    // times, which is how the file-only assumption got baked in four times over.
    let state = {
        let sessions = d.sessions.lock().await;
        let path = sessions
            .get(&req.session)
            .filter(|live| !live.join.is_finished())
            .map(|live| live.state_path.clone())
            .unwrap_or_else(|| sp.clone());
        drop(sessions);
        match read_session_state(&path) {
            Some(state) => state,
            None => {
                return api_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "session state unreadable",
                );
            }
        }
    };

    let point = match crate::session::resolve_fork_point(
        &state,
        req.checkpoint.as_deref(),
        req.event_index,
    ) {
        Ok(p) => p,
        Err(e) => return api_error(StatusCode::BAD_REQUEST, e),
    };

    match crate::session::write_forked_conversation(&sp, &state, point) {
        Ok(mut forked) => {
            if let Some(custom) = req
                .title
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                && crate::session::set_session_title(&forked.state_path, custom).is_ok()
            {
                forked.title = custom.to_string();
            }
            crate::harness::fork_cli_conversations(
                &crate::session::session_id_for_state_path(&sp),
                &crate::session::session_id_for_state_path(&forked.state_path),
                state.messages.len(),
                forked.message_end,
            );
            Json(serde_json::json!({
            "id": forked.id,
            "title": forked.title,
            "event_end": forked.event_end,
            "message_end": forked.message_end,
            }))
            .into_response()
        }
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

#[derive(Deserialize)]
pub(crate) struct AttachQuery {
    pub(crate) session: String,
    #[serde(default)]
    pub(crate) stream_delta: Option<String>,
    #[serde(default)]
    pub(crate) enc: Option<String>,
    #[serde(default)]
    pub(crate) from: Option<usize>,
    #[serde(default)]
    pub(crate) at: Option<i64>,
    #[serde(default)]
    pub(crate) term_inventory: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct TurnDiffQuery {
    session: String,
    from: String,
    to: String,
    path: String,
    /// A renamed file's old path.
    old: Option<String>,
}

/// GET /session/turn-diff: one file's changes over a turn, between the snapshots
/// its `turn_changes` event names. Gone once those snapshots are cleaned away.
pub(crate) async fn turn_diff(Query(q): Query<TurnDiffQuery>) -> Response {
    let dir = match resolve_session_dir(&q.session) {
        Ok(dir) => dir,
        Err(r) => return r,
    };
    let session = q.session.clone();
    let diff = crate::checkpoint::spawn(Some(session), move || {
        crate::checkpoint::file_diff(&dir, &q.from, &q.to, &q.path, q.old.as_deref())
    })
    .await;
    match diff {
        Ok(Ok(diff)) => Json(serde_json::json!({ "diff": diff })).into_response(),
        _ => api_error(StatusCode::NOT_FOUND, "These changes are no longer kept"),
    }
}

#[derive(Deserialize)]
pub(crate) struct CheckpointStatsReq {
    session: String,
    ids: Vec<String>,
}

pub(crate) async fn checkpoint_stats(Json(req): Json<CheckpointStatsReq>) -> Response {
    let dir = match resolve_session_dir(&req.session) {
        Ok(dir) => dir,
        Err(r) => return r,
    };
    let ids = req.ids;
    let stats = crate::checkpoint::spawn(Some(req.session.clone()), move || {
        let mut out = serde_json::Map::new();
        for (i, id) in ids.iter().enumerate() {
            let next = ids.get(i + 1).map(String::as_str);
            if let Some((files, add, del)) = crate::checkpoint::shortstat(&dir, id, next) {
                out.insert(
                    id.clone(),
                    serde_json::json!({"files": files, "add": add, "del": del}),
                );
            }
        }
        out
    })
    .await
    .unwrap_or_default();
    Json(serde_json::Value::Object(stats)).into_response()
}

#[derive(Deserialize)]
pub(crate) struct LaneQuery {
    session: String,
    id: String,
}

/// GET /session/lane — one lane in full; attach snapshots carry finished lanes trimmed.
pub(crate) async fn lane_detail(Query(q): Query<LaneQuery>) -> Response {
    let session = q.session.clone();
    let state = tokio::task::spawn_blocking(move || {
        crate::session::state_path_for_id(&session)
            .and_then(|p| crate::session::read_session_state(&p))
    })
    .await
    .ok()
    .flatten();
    let Some(state) = state else {
        return api_error(StatusCode::NOT_FOUND, "no such session");
    };
    match state.lanes.into_iter().find(|l| l.id == q.id) {
        Some(lane) => {
            let mut v = serde_json::to_value(&lane).unwrap_or_default();
            crate::lanes::attach_recent(&mut v, &lane);
            Json(v).into_response()
        }
        None => api_error(StatusCode::NOT_FOUND, "no such lane"),
    }
}

#[derive(Deserialize)]
pub(crate) struct LaneControlReq {
    session: String,
    #[serde(alias = "id")]
    lane: String,
}

const LANE_CONTROL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(25);

fn lane_control_error(msg: String) -> Response {
    let status = if msg.starts_with("no delegated task") {
        StatusCode::NOT_FOUND
    } else {
        StatusCode::BAD_REQUEST
    };
    api_error(status, msg)
}

async fn run_live_lane_control(
    d: &Daemon,
    session: &str,
    tx: UnboundedSender<LoopInput>,
    request_id: String,
    input: LoopInput,
) -> Result<String, Response> {
    let sessions = d.sessions.lock().await;
    if d.daemon_draining() && matches!(input, LoopInput::RetryLane { .. }) {
        return Err(api_error(
            StatusCode::CONFLICT,
            "lane retry unavailable during drain",
        ));
    }
    let rx = crate::lanes::register_control(&request_id);
    if !sessions
        .get(session)
        .is_some_and(|s| s.input_tx.same_channel(&tx) && s.parking.send(&tx, input).is_ok())
    {
        crate::lanes::complete_control(&request_id, Err("session closed".into()));
        return Err(api_error(StatusCode::GONE, "session closed"));
    }
    drop(sessions);
    match tokio::time::timeout(LANE_CONTROL_TIMEOUT, rx).await {
        Ok(Ok(Ok(val))) => Ok(val),
        Ok(Ok(Err(msg))) => Err(lane_control_error(msg)),
        Ok(Err(_)) | Err(_) => {
            crate::lanes::complete_control(&request_id, Err("timed out".into()));
            Err(api_error(
                StatusCode::GATEWAY_TIMEOUT,
                "session loop did not answer",
            ))
        }
    }
}

/// POST /session/lane/cancel {session, lane} — stop a running or paused lane.
pub(crate) async fn cancel_lane(
    State(d): State<Shared>,
    Json(req): Json<LaneControlReq>,
) -> Response {
    let Some(sp) = state_path_for_id(&req.session) else {
        return api_error(StatusCode::NOT_FOUND, "no such session");
    };
    let live_tx = {
        let sessions = d.sessions.lock().await;
        sessions
            .get(&req.session)
            .filter(|s| !s.join.is_finished())
            .map(|s| s.input_tx.clone())
    };
    let reason = "stopped by the user";
    if let Some(tx) = live_tx {
        let request_id = format!("lc-{}", uuid::Uuid::new_v4().simple());
        return match run_live_lane_control(
            &d,
            &req.session,
            tx,
            request_id.clone(),
            LoopInput::CancelLane {
                request_id,
                lane_id: req.lane.clone(),
                reason: reason.to_string(),
            },
        )
        .await
        {
            Ok(title) => Json(serde_json::json!({
                "cancelled": true,
                "id": req.lane,
                "title": title,
            }))
            .into_response(),
            Err(resp) => resp,
        };
    }

    let lane_id = req.lane.clone();
    let offline = tokio::task::spawn_blocking(move || {
        let Some(mut state) = crate::session::read_session_state(&sp) else {
            return Err(api_error(StatusCode::NOT_FOUND, "no such session"));
        };
        let Some(record) = state.lanes.iter_mut().find(|l| l.id == lane_id) else {
            return Err(api_error(
                StatusCode::NOT_FOUND,
                format!("no delegated task `{lane_id}` is known in this conversation."),
            ));
        };
        let title = crate::lanes::cancel_record(record, reason).map_err(lane_control_error)?;
        state
            .events
            .push(crate::harness::HarnessEvent::LaneCancelled {
                id: lane_id.clone(),
                title: title.clone(),
                reason: reason.to_string(),
            });
        crate::session::write_session_state(&sp, &state)
            .map_err(|e| api_error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(title)
    })
    .await;
    match offline {
        Ok(Ok(title)) => Json(serde_json::json!({
            "cancelled": true,
            "id": req.lane,
            "title": title,
        }))
        .into_response(),
        Ok(Err(resp)) => resp,
        Err(_) => api_error(StatusCode::INTERNAL_SERVER_ERROR, "cancel task failed"),
    }
}

/// POST /session/lane/retry {session, lane} — re-run a failed or cancelled lane.
pub(crate) async fn retry_lane(
    State(d): State<Shared>,
    Json(req): Json<LaneControlReq>,
) -> Response {
    if state_path_for_id(&req.session).is_none() {
        return api_error(StatusCode::NOT_FOUND, "no such session");
    }
    let Some((tx, _, _)) = d.ensure_live(&req.session).await else {
        return api_error(StatusCode::BAD_REQUEST, "session cannot be resumed");
    };
    let request_id = format!("lr-{}", uuid::Uuid::new_v4().simple());
    match run_live_lane_control(
        &d,
        &req.session,
        tx,
        request_id.clone(),
        LoopInput::RetryLane {
            request_id,
            lane_id: req.lane.clone(),
        },
    )
    .await
    {
        Ok(new_id) => Json(serde_json::json!({
            "id": new_id,
            "retry_of": req.lane,
        }))
        .into_response(),
        Err(resp) => resp,
    }
}

#[derive(Deserialize)]
pub(crate) struct SeenReq {
    session: String,
}

/// POST /session/seen {session} — record that the user viewed this session.
pub(crate) async fn seen_session(State(d): State<Shared>, Json(req): Json<SeenReq>) -> Response {
    let id = state_path_for_id(&req.session)
        .map(|p| session_id_for_state_path(&p))
        .unwrap_or_else(|| crate::conversations::canonical_session_id(&req.session));
    let now = crate::session::now_unix_secs();
    match d.store.set_session_user_seen(&id, now) {
        Ok(true) => Json(serde_json::json!({ "ok": true, "session": id, "user_seen_at": now }))
            .into_response(),
        Ok(false) => api_error(StatusCode::NOT_FOUND, "no such session"),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[cfg(test)]
mod wire_surface_tests {
    use super::*;
    use crate::harness::HarnessEvent;
    use serde_json::json;

    #[tokio::test]
    async fn drain_blocks_rewind_before_lookup_and_tracks_detached_restore() {
        let d = Arc::new(crate::serve::tests::test_daemon());
        let advance = || d.advance_drain(Some("test".into()), "test", "deploy", 60);
        let restore = RestoreGuard::new(&d);
        advance().await.unwrap();
        assert!(!d.daemon_draining());
        drop(restore);
        advance().await.unwrap();
        assert_eq!(drain_status_json(&d).await["safe_to_restart"], true);
        let resp = rewind_session(
            State(d.clone()),
            Json(RewindReq {
                session: "missing".into(),
                checkpoint: "missing".into(),
            }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);
    }

    #[test]
    fn persisted_running_lanes_cancel_with_a_scope_revalidation_report() {
        let mut state = crate::harness::HarnessState::blank("/tmp", None);
        state.lanes.push(
            serde_json::from_value(json!({
                "id": "lane-persisted",
                "title": "implementation slice",
                "status": "running",
                "started_at": "2026-12-20T00:00:00Z"
            }))
            .unwrap(),
        );

        assert_eq!(cancel_persisted_running_lanes(&mut state), 1);
        assert_eq!(state.lanes[0].status, crate::lanes::LaneStatus::Cancelled);
        assert!(
            state.lanes[0]
                .error
                .as_deref()
                .is_some_and(|error| error.contains("revalidate scope before resuming"))
        );
        assert!(state.events.iter().any(|event| matches!(
            event,
            HarnessEvent::LaneCancelled { id, reason, .. }
                if id == "lane-persisted" && reason.contains("revalidate scope")
        )));
        assert!(state.messages.iter().any(|message| matches!(
            message,
            crate::llm::HarnessMessage::User { content, .. }
                if content.contains("<lane_report") && content.contains("Revalidate the current scope")
        )));
    }

    #[test]
    fn wire_events_hide_desk_batches_without_changing_offsets() {
        use crate::harness::HarnessEvent::*;
        let events = [
            UserInput {
                text: "now:\n  slots: 1/6\nsecret\n<desk_events>secret</desk_events>".into(),
            },
            Steer {
                text: "<desk_events>secret</desk_events>".into(),
            },
            UserInput {
                text: "explain <desk_events>".into(),
            },
        ];
        for start in 0..=2 {
            let page = wire_events_slice(&events, start);
            assert_eq!(page.as_array().unwrap().len(), 3 - start);
            assert!(!page.to_string().contains("secret"));
            assert_eq!(page[2 - start]["text"], "explain <desk_events>");
        }
    }

    #[test]
    fn wire_events_rewrites_surface_calls_and_results() {
        let events = vec![
            HarnessEvent::ToolCall {
                tool_name: "web".into(),
                arguments: json!({"action": "search", "query": "rust"}),
            },
            HarnessEvent::ToolResult {
                tool_name: "web".into(),
                result: json!({"status": "success", "data": {"count": 2}}),
            },
            HarnessEvent::ToolCall {
                tool_name: "bash".into(),
                arguments: json!({"command": "ls"}),
            },
            HarnessEvent::ToolResult {
                tool_name: "bash".into(),
                result: json!({"status": "success", "data": {"exit_code": 0}}),
            },
        ];

        {
            let wired = wire_events(&events);
            let arr = wired.as_array().unwrap();
            assert_eq!(arr[0]["tool_name"], "web_search");
            assert_eq!(arr[0]["arguments"], json!({"query": "rust"}));
            assert_eq!(arr[0]["surface_tool"], "web");
            assert_eq!(arr[1]["tool_name"], "web_search");
            assert_eq!(arr[1]["surface_tool"], "web");
            assert_eq!(arr[2]["tool_name"], "bash");
            assert!(arr[2].get("surface_tool").is_none());
            assert_eq!(arr[3]["tool_name"], "bash");
            assert!(arr[3].get("surface_tool").is_none());
        }

        // Delta slice containing only ToolResult still resolves its preceding ToolCall.
        let delta = wire_events_slice(&events, 1);
        let arr = delta.as_array().unwrap();
        assert_eq!(arr[0]["tool_name"], "web_search");
        assert_eq!(arr[0]["surface_tool"], "web");
    }

    #[test]
    fn stop_decision_uses_the_actor_that_requested_the_stop() {
        assert_eq!(
            stop_decision(Some("desk"), Some("snippet"), "done"),
            (
                "stopped_by_desk".to_string(),
                "Stopped by desk snippet: done".to_string(),
            )
        );
        assert_eq!(
            stop_decision(Some("lead"), None, "done"),
            (
                "stopped_by_lead".to_string(),
                "Stopped by Lead: done".to_string(),
            )
        );
        assert_eq!(
            stop_decision(None, None, "done"),
            ("stopped".to_string(), "Stopped: done".to_string())
        );
    }
}

#[cfg(test)]
mod redaction_tests {
    use super::*;
    use crate::tools::Tool;

    const SECRET: &str = "synthetic-secret-for-this-test";

    // Runs in a child process with its own HOME, away from any real vault.
    #[test]
    fn command_output_is_redacted_or_withheld() {
        if std::env::var_os("SNIPPET_REDACTION_FIXTURE").is_none() {
            let home = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "serve::session_routes::redaction_tests::command_output_is_redacted_or_withheld",
                    "--nocapture",
                ])
                .env_clear()
                .env("HOME", home.path())
                .env("SNIPPET_REDACTION_FIXTURE", "1")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout} {}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(check());
    }

    async fn log(ws: &Path, tail: Option<usize>) -> (StatusCode, serde_json::Value) {
        let response = bg_log(Query(BgReq {
            session: ws.display().to_string(),
            id: Some("proc1".into()),
            tail,
        }))
        .await;
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    async fn check() {
        use base64::Engine;
        let vault_file = crate::vault::vault_path();
        let ws = tempfile::tempdir().unwrap();
        let ws = ws.path();
        std::fs::create_dir_all(crate::bg::bg_dir(ws)).unwrap();
        let log_file = crate::bg::log_path(ws, "proc1");
        std::fs::write(&log_file, format!("one\nkey={SECRET}\nthree\n")).unwrap();
        let saved = crate::output_handles::store_bytes_output(
            ws,
            vec!["session:main".into()],
            "shell",
            "payload",
            &[b"\xff\x00", SECRET.as_bytes(), b"\xfe"].concat(),
            serde_json::json!({}),
        )
        .unwrap();
        let ctx = crate::tools::ToolContext::new(ws).unwrap();
        let read = |encoding: &str| {
            crate::builtins::output::ReadOutputTool.execute(
                &ctx,
                serde_json::json!({"handle": saved.meta.id, "encoding": encoding}),
            )
        };
        let decode = |value: &serde_json::Value| {
            base64::engine::general_purpose::STANDARD
                .decode(value["data"]["bytes_base64"].as_str().unwrap())
                .unwrap()
        };

        // No vault file: nothing is secret, output is untouched.
        assert!(!vault_file.exists());
        let (status, body) = log(ws, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["log"], format!("one\nkey={SECRET}\nthree"));
        assert_eq!(body["truncated"], false);
        let raw = read("base64").await.unwrap().value;
        assert_eq!(
            decode(&raw),
            [b"\xff\x00", SECRET.as_bytes(), b"\xfe"].concat()
        );
        assert!(raw["data"].get("redacted").is_none());

        let mut vault = crate::vault::Vault::load();
        vault.set("KEY", SECRET).unwrap();
        let (_, body) = log(ws, Some(2)).await;
        assert_eq!(body["log"], "key=[vault:KEY]\nthree");
        assert_eq!(body["truncated"], true);
        let clean = read("base64").await.unwrap().value;
        assert_eq!(decode(&clean), b"\xff\x00[vault:KEY]\xfe");
        assert_eq!(clean["data"]["redacted"], true);
        assert_eq!(clean["data"]["returned_bytes"], SECRET.len() + 3);

        // The window opens four bytes before the end of a multi-line value.
        let multiline = "synthetic-first-line\nabc";
        vault.set("PEM", multiline).unwrap();
        let mut big = format!("early {multiline}").into_bytes();
        big.push(b'\n');
        big.resize(big.len() + 256 * 1024 - 5, b'.');
        std::fs::write(&log_file, &big).unwrap();
        let (_, body) = log(ws, None).await;
        assert_eq!(body["truncated"], true);
        assert!(!body["log"].as_str().unwrap().contains("abc"));

        // A vault that exists but cannot be used withholds output and is not overwritten.
        std::fs::write(&log_file, SECRET).unwrap();
        for unreadable in [false, true] {
            std::fs::remove_file(&vault_file).unwrap();
            if unreadable {
                std::fs::create_dir(&vault_file).unwrap();
            } else {
                std::fs::write(&vault_file, format!("{{\"KEY\": \"{SECRET}")).unwrap();
            }
            let (status, body) = log(ws, None).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(!body.to_string().contains(SECRET));
            for encoding in ["text", "base64"] {
                let error = read(encoding).await.unwrap_err().to_string();
                assert!(error.contains("redaction is unavailable"), "{error}");
            }
            assert!(vault.set("OTHER", "another-synthetic").is_err());
        }

        // Snippet's own credential files: valid ones redact, broken ones withhold.
        std::fs::remove_dir(&vault_file).unwrap();
        let toml = format!("[profiles.a]\nmodel = \"test\"\napi_key = \"{SECRET}\"\n");
        let daemon = format!(r#"{{"token":"{SECRET}"}}"#);
        let json = format!("{{\"access_token\": \"{SECRET}\"}}");
        for (name, valid) in [
            ("config.toml", &toml),
            ("serve.json", &daemon),
            ("serve.json.bak", &daemon),
            ("xai_auth.json", &json),
            ("chatgpt_auth.json", &json),
        ] {
            let file = vault_file.with_file_name(name);
            std::fs::write(&file, valid).unwrap();
            let (status, body) = log(ws, None).await;
            assert_eq!(status, StatusCode::OK, "{name}");
            let text = body["log"].as_str().unwrap();
            assert!(
                text.starts_with(&format!("[secret:{name} ")),
                "{name}: {text}"
            );
            assert!(!text.contains(SECRET), "{name}");

            let truncated = valid.trim_end_matches(['"', '}', '\n']).as_bytes().to_vec();
            let not_utf8 = [valid.as_bytes(), b"#\xff"].concat();
            for broken in [Some(truncated), Some(not_utf8), None] {
                std::fs::remove_file(&file).unwrap();
                match &broken {
                    Some(bytes) => std::fs::write(&file, bytes).unwrap(),
                    None => std::fs::create_dir(&file).unwrap(),
                }
                // Twice: the second answer comes from the parse cache.
                for _ in 0..2 {
                    let (status, body) = log(ws, None).await;
                    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{name}");
                    assert!(body.to_string().contains(name), "{body}");
                    assert!(!body.to_string().contains(SECRET), "{name}");
                }
                for encoding in ["text", "base64"] {
                    let error = read(encoding).await.unwrap_err().to_string();
                    assert!(error.contains("redaction is unavailable"), "{error}");
                }
                vault
                    .set("OTHER", "unrelated-value")
                    .expect("the vault itself is fine");
            }
            std::fs::remove_dir(&file).unwrap();
            let (_, body) = log(ws, None).await;
            assert_eq!(body["log"], SECRET, "nothing is configured");
        }

        for raw in [
            "api_key = 'S",
            "manual_approval = 'S'",
            "[model]\nprovider = 'S'\nmodel = 'test'\napi_key = ''",
        ] {
            let file = vault_file.with_file_name("config.toml");
            std::fs::write(&file, raw.replace('S', SECRET)).unwrap();
            let err = crate::config::SnippetConfig::load(&file).await.unwrap_err();
            assert!(!format!("{err:?} {err}").contains(SECRET));
            std::fs::remove_file(file).unwrap();
        }

        // Files that parse but hide a credential from a plain key lookup.
        let mut leaks = Vec::new();
        for (name, hidden) in [
            ("config.toml", "[profiles.a]\napi_key = 'S'"),
            (
                "config.toml",
                "manual_approval = 'S'\nexa_api_key = 'other-value'",
            ),
            ("serve.json", r#"{"token":"other-value","pid":"S"}"#),
            ("serve.json.bak", r#"{"token":null,"url":"S"}"#),
            ("serve.token", "other-value\nS"),
            ("serve.json", r#"{"token": {"value": "S"}}"#),
            ("serve.json", r#"{"a": [{"token": [{"value": "S"}]}]}"#),
            ("serve.json", r#"{"token": ["S"]}"#),
            ("serve.json", r#"{"token": 12345678901234567890123}"#),
            ("serve.json", r#"{"token": "S", "token": "other-value"}"#),
            (
                "serve.json",
                r#"{"token":"other-value","a": [{"token": "S", "tok\u0065n": null}]}"#,
            ),
            ("serve.json", r#"{"token":"other-value","a": {"token": "S"}, "a": {}}"#),
            ("config.toml", "[model.api_key]\nvalue = \"S\""),
            ("config.toml", "[[setups.a.api_key]]\nvalue = \"S\""),
            // A profile or setup name gets no exception.
            ("config.toml", "[setups.work_token]\nvalue = \"S\""),
            ("config.toml", "[profiles.work_token.a.b]\nvalue = \"S\""),
            ("config.toml", "[profiles.token]\nvalue = [[\"S\"]]"),
            ("config.toml", "[[setups.api_key]]\nvalue = \"S\""),
            ("config.toml", "[setups]\npassword = [\"S\"]"),
            ("config.toml", "[setups]\npassword = 1234567890"),
            ("serve.json", r#"{"setups": {"token": {"value": "S"}}}"#),
            ("serve.json", r#"{"profiles": {"a_token": {"b": ["S"]}}}"#),
            ("serve.json", r#"{"profiles": {"secret": [{"b": "S"}]}}"#),
            ("serve.json", r#"{"setups": {"api_key": 1234567890}}"#),
        ] {
            let file = vault_file.with_file_name(name);
            std::fs::write(&file, hidden.replace('S', SECRET)).unwrap();
            let (status, body) = log(ws, None).await;
            assert!(!body.to_string().contains(SECRET), "{name}");
            if status != StatusCode::SERVICE_UNAVAILABLE || !body.to_string().contains(name) {
                leaks.push(hidden);
            }
            std::fs::remove_file(&file).unwrap();
        }
        // The vault itself: the first value would be lost, then saved over.
        for repeated in [
            r#"{"KEY": "S", "KEY": "other-value"}"#,
            r#"{"KEY": "S", "K\u0045Y": "other-value"}"#,
        ] {
            let text = repeated.replace('S', SECRET);
            std::fs::write(&vault_file, &text).unwrap();
            let (status, _) = log(ws, None).await;
            if status != StatusCode::SERVICE_UNAVAILABLE
                || vault.set("OTHER", "unrelated-value").is_ok()
                || std::fs::read_to_string(&vault_file).unwrap() != text
            {
                leaks.push(repeated);
            }
        }
        assert!(leaks.is_empty(), "{leaks:#?}");
    }
}
