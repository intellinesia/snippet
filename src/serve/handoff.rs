use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use serde::{Deserialize, Serialize};

use crate::conversations::SessionRow;
use crate::coordination::types::{AgentKind, AgentStatus};
use crate::harness::HarnessEvent;
use crate::session::{SessionRole, SessionSidecar};
use crate::store::Store;

use super::{Shared, api_error, is_agent_desk};

const MAX_NOTE_CHARS: usize = 4000;
const MAX_BRIEF_CHARS: usize = 8000;
const BRIEF_TIMEOUT_SECS: u64 = 15 * 60;

static APPLY_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct PendingHandoff {
    /// Names this request through replacement, timeout and switch.
    #[serde(default)]
    pub(crate) id: String,
    pub(crate) to_agent: String,
    pub(crate) note: String,
    pub(crate) by: String,
    pub(crate) at: i64,
    #[serde(default)]
    pub(crate) needs_brief: bool,
    #[serde(default)]
    pub(crate) brief_from: Option<i64>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub(crate) struct HandoffOutcome {
    pub(crate) id: String,
    pub(crate) session: String,
    pub(crate) from: String,
    pub(crate) to: String,
    pub(crate) pending: bool,
}

#[derive(Debug)]
pub(crate) enum HandoffError {
    NotFound(String),
    BadRequest(String),
    Internal(String),
    Items(crate::items::Refusal),
    /// The request id already belongs to a different hand-off.
    Conflict,
}

/// What a hand-off request carries beside its note.
#[derive(Default)]
pub(crate) struct HandoffExtras {
    pub(crate) items: Vec<crate::items::Input>,
    pub(crate) key: Option<String>,
}

impl HandoffError {
    pub(crate) fn message(&self) -> &str {
        match self {
            Self::NotFound(m) | Self::BadRequest(m) | Self::Internal(m) => m,
            Self::Items(refusal) => &refusal.message,
            Self::Conflict => "this idempotency key already belongs to a different hand-off",
        }
    }

    fn into_response(self) -> Response {
        match self {
            Self::NotFound(m) => api_error(StatusCode::NOT_FOUND, m),
            Self::BadRequest(m) => api_error(StatusCode::BAD_REQUEST, m),
            Self::Internal(m) => api_error(StatusCode::INTERNAL_SERVER_ERROR, m),
            Self::Items(refusal) => super::item_error(refusal),
            Self::Conflict => super::idempotency_conflict(),
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct HandoffReq {
    session: String,
    to_agent: String,
    #[serde(default)]
    note: String,
    #[serde(default)]
    meta: Vec<crate::items::Input>,
    #[serde(default)]
    idempotency_key: Option<String>,
}

/// POST /session/handoff {session, to_agent, note?, meta?, idempotency_key?}
/// -> {id, session, from, to, pending}
pub(crate) async fn handoff_route(
    State(d): State<Shared>,
    Json(req): Json<HandoffReq>,
) -> Response {
    let extras = HandoffExtras {
        items: req.meta,
        key: req.idempotency_key,
    };
    match hand_off_session(&d, &req.session, &req.to_agent, &req.note, "human", extras).await {
        Ok(out) => Json(out).into_response(),
        Err(err) => err.into_response(),
    }
}

fn durable_id(session: &str) -> String {
    crate::session::state_path_for_id(session)
        .map(|p| crate::session::session_id_for_state_path(&p))
        .unwrap_or_else(|| crate::conversations::canonical_session_id(session))
}

/// The answer an accepted request already got, or `None` for a new one.
fn earlier_request(
    store: &Store,
    session: &str,
    to_agent: &str,
    id: &str,
    claim: &(String, String),
) -> Result<Option<HandoffOutcome>, HandoffError> {
    let internal = |e: crate::store::StoreError| HandoffError::Internal(e.to_string());
    match store.request_nonce(session, &claim.0).map_err(internal)? {
        None => return Ok(None),
        Some(stored) if stored.as_deref() != Some(&claim.1) => return Err(HandoffError::Conflict),
        Some(_) => {}
    }
    let row = store
        .get_session_row(session)
        .map_err(internal)?
        .ok_or_else(|| HandoffError::NotFound(format!("unknown session `{session}`")))?;
    let from = store
        .load_conversation_events(session)
        .map_err(internal)?
        .into_iter()
        .find_map(|event| match event {
            HarnessEvent::SessionHandoff {
                id: found, from, ..
            } if found == id => Some(from),
            _ => None,
        })
        .unwrap_or_else(|| crate::session::owner_agent_id_for(&row.id, row.agent_id.as_deref()));
    let pending = row
        .pending_handoff
        .and_then(|raw| serde_json::from_str::<PendingHandoff>(&raw).ok())
        .is_some_and(|pending| pending.id == id);
    Ok(Some(HandoffOutcome {
        id: id.to_string(),
        session: row.id,
        from,
        to: to_agent.trim().to_string(),
        pending,
    }))
}

/// Pin the items for the session, checking that the new owner can open them too.
fn pin_items(
    store: &Store,
    session: &str,
    to: &str,
    note: &str,
    mut items: Vec<crate::items::Input>,
) -> Result<Option<serde_json::Value>, HandoffError> {
    if items.is_empty() {
        return Ok(None);
    }
    crate::items::normalize(note, &mut items).map_err(HandoffError::Items)?;
    if let Some(item) = items.iter().find(|item| item.voice_note) {
        return Err(HandoffError::Items(
            crate::items::Refusal::new(
                "invalid_voice_note",
                "a hand-off cannot carry a voice note; write the note instead",
            )
            .item(&item.id),
        ));
    }
    let audience = [
        (
            "human".to_string(),
            crate::coordination::LOCAL_HUMAN_ID.to_string(),
        ),
        ("session".to_string(), session.to_string()),
    ];
    let (_, meta) =
        crate::items::prepare(store, &audience, note, &items).map_err(HandoffError::Items)?;
    crate::items::check_new_owner(store, &meta, session, to).map_err(HandoffError::Items)?;
    Ok(Some(meta))
}

pub(crate) fn validate_handoff_request(
    store: &Store,
    session: &str,
    to_agent: &str,
    note: &str,
    agent_hint: Option<&str>,
) -> Result<(SessionRow, String, String), HandoffError> {
    let id = durable_id(session);
    if crate::lead::is_session_id(&id)
        || is_agent_desk(&id)
        || crate::session::is_lane_session_id(&id)
    {
        return Err(HandoffError::BadRequest(
            "cannot hand off Lead, an agent desk, or a lane".into(),
        ));
    }
    let row = store
        .get_session_row(&id)
        .map_err(|e| HandoffError::Internal(e.to_string()))?
        .ok_or_else(|| HandoffError::NotFound(format!("unknown session `{id}`")))?;
    if matches!(row.role.as_str(), "lead" | "coordination")
        || matches!(row.kind.as_str(), "lead" | "inbox")
    {
        return Err(HandoffError::BadRequest(
            "cannot hand off Lead, an agent desk, or a coordination session".into(),
        ));
    }
    if note.chars().count() > MAX_NOTE_CHARS {
        return Err(HandoffError::BadRequest(format!(
            "handoff note exceeds {MAX_NOTE_CHARS} characters"
        )));
    }
    let seated = crate::session::session_task_contexts(store)
        .seats
        .get(&row.id)
        .and_then(|(_, _, agent)| agent.clone());
    let bound = row.agent_id.as_deref().or(seated.as_deref()).or(agent_hint);
    let from = crate::session::owner_agent_id_for(&row.id, bound);

    let to = to_agent.trim();
    if to.is_empty() {
        return Err(HandoffError::BadRequest("to_agent is required".into()));
    }
    let agent = store
        .get_agent(to)
        .map_err(|e| HandoffError::Internal(e.to_string()))?
        .ok_or_else(|| HandoffError::NotFound(format!("unknown agent `{to}`")))?;
    if agent.status != AgentStatus::Active {
        return Err(HandoffError::BadRequest(format!(
            "agent `{to}` is not active"
        )));
    }
    if agent.kind != AgentKind::Worker {
        return Err(HandoffError::BadRequest(format!(
            "cannot hand off session to `{to}`"
        )));
    }
    if to == from {
        return Err(HandoffError::BadRequest(format!(
            "session is already owned by `{to}`"
        )));
    }
    Ok((row, from, to.to_string()))
}

fn emit_handoff_device_event(session: &str, status: &str, from: &str, to: &str, pending: bool) {
    crate::session::emit_device_event(serde_json::json!({
        "kind": "session_handoff",
        "session": session,
        "status": status,
        "from": from,
        "to": to,
        "pending": pending,
    }));
}

pub(crate) fn queue_pending_handoff_in_store(
    store: &Store,
    session: &str,
    to_agent: &str,
    note: &str,
    by: &str,
    agent_hint: Option<&str>,
    needs_brief: bool,
    extras: HandoffExtras,
) -> Result<HandoffOutcome, HandoffError> {
    let note = note.trim();
    let session = durable_id(session);
    let claim = extras.key.map(|key| {
        use sha2::Digest;
        let content = serde_json::json!([to_agent.trim(), note, by, extras.items]).to_string();
        let fingerprint = format!("{:x}", sha2::Sha256::digest(content.as_bytes()));
        (format!("handoff:{key}"), fingerprint)
    });
    let id = match &claim {
        Some((nonce, _)) => {
            use sha2::Digest;
            let digest = sha2::Sha256::digest(format!("{session}\n{nonce}").as_bytes());
            format!("ho-{}", &format!("{digest:x}")[..32])
        }
        None => format!("ho-{}", uuid::Uuid::new_v4().simple()),
    };
    if let Some(claim) = &claim
        && let Some(earlier) = earlier_request(store, &session, to_agent, &id, claim)?
    {
        return Ok(earlier);
    }
    let (row, from, to) = validate_handoff_request(store, &session, to_agent, note, agent_hint)?;
    let meta = pin_items(store, &row.id, &to, note, extras.items)?;
    let at = crate::session::now_unix_secs();
    let pending = PendingHandoff {
        id: id.clone(),
        to_agent: to.clone(),
        note: note.to_string(),
        by: by.to_string(),
        at,
        needs_brief,
        brief_from: None,
    };
    let encoded =
        serde_json::to_string(&pending).map_err(|e| HandoffError::Internal(e.to_string()))?;
    let event = HarnessEvent::SessionHandoff {
        id: id.clone(),
        from: from.clone(),
        to: to.clone(),
        note: note.to_string(),
        by: by.to_string(),
        at,
        pending: true,
    };
    let queued = store
        .queue_handoff(
            &row.id,
            &encoded,
            &event,
            claim
                .as_ref()
                .map(|(key, print)| (key.as_str(), print.as_str())),
            meta.as_ref().map(|meta| (id.as_str(), meta)),
        )
        .map_err(|e| HandoffError::Internal(e.to_string()))?;
    if !queued
        && let Some(claim) = &claim
        && let Some(earlier) = earlier_request(store, &row.id, to_agent, &id, claim)?
    {
        return Ok(earlier);
    }
    emit_handoff_device_event(&row.id, &row.status, &from, &to, true);
    Ok(HandoffOutcome {
        id,
        session: row.id,
        from,
        to,
        pending: true,
    })
}

pub(crate) fn queue_pending_handoff_from_tool(
    store: &Store,
    session: &str,
    agent_hint: Option<&str>,
    to_agent: &str,
    note: &str,
    extras: HandoffExtras,
) -> Result<HandoffOutcome, HandoffError> {
    let (row, from, _) = validate_handoff_request(store, session, to_agent, note, agent_hint)?;
    queue_pending_handoff_in_store(
        store, &row.id, to_agent, note, &from, agent_hint, false, extras,
    )
}

fn session_busy(row: &SessionRow) -> bool {
    matches!(row.status.as_str(), "running" | "waiting_for_input")
        || crate::session::state_path_for_id(&row.id)
            .and_then(|sp| crate::session::read_session_meta(&sp))
            .is_some_and(|s| {
                matches!(
                    s.status,
                    crate::harness::HarnessStatus::Running
                        | crate::harness::HarnessStatus::WaitingForInput
                )
            })
}

pub(crate) async fn hand_off_session(
    d: &Shared,
    session: &str,
    to_agent: &str,
    note: &str,
    by: &str,
    extras: HandoffExtras,
) -> Result<HandoffOutcome, HandoffError> {
    let (store, target, to, note, sender) = (
        d.store.clone(),
        session.to_string(),
        to_agent.to_string(),
        note.to_string(),
        by.to_string(),
    );
    // Uploads reach 1 GB, so copying and hashing stays off the async workers.
    let out = tokio::task::spawn_blocking(move || {
        queue_pending_handoff_in_store(&store, &target, &to, &note, &sender, None, true, extras)
    })
    .await
    .map_err(|e| HandoffError::Internal(e.to_string()))??;
    apply_pending_handoff(d, &out.session, None).await;
    let row = d.store.get_session_row(&out.session).ok().flatten();
    Ok(HandoffOutcome {
        pending: row
            .and_then(|r| r.pending_handoff)
            .and_then(|raw| serde_json::from_str::<PendingHandoff>(&raw).ok())
            .is_some_and(|pending| pending.id == out.id),
        ..out
    })
}

fn by_label(by: &str) -> &str {
    if by == "human" { "the user" } else { by }
}

fn clip(text: &str, max: usize) -> String {
    match text.char_indices().nth(max) {
        Some((cut, _)) => format!("{}…", &text[..cut]),
        None => text.to_string(),
    }
}

pub(crate) enum Brief<'a> {
    Written(&'a str),
    Missing,
    NotNeeded,
}

pub(crate) fn handoff_envelope(
    from: &str,
    by: &str,
    brief: &Brief<'_>,
    request_note: &str,
    items: Option<&str>,
) -> String {
    let instructions = match brief {
        Brief::Written(_) => format!(
            "You now own this session. Its history above is {from}'s; {from}'s handoff brief for you is in this message. Start from it, and check live state before acting on anything it calls current."
        ),
        Brief::Missing => format!(
            "You now own this session. Its history above is {from}'s. {from} ended its turn without writing a handoff brief, so read the recent history and live state before acting."
        ),
        Brief::NotNeeded => format!("You now own this session. Its history above is {from}'s."),
    };
    let brief_text = match brief {
        Brief::Written(text) => Some(text.trim()),
        _ => None,
    };
    crate::envelope::Envelope::new("handoff")
        .attr("from", from)
        .attr("by", by_label(by))
        .child_opt("handoff_brief", brief_text)
        .child("request_note", request_note.trim())
        .child_opt("items", items)
        .child("note", instructions)
        .render()
}

pub(crate) fn listed_items(
    store: &Store,
    session: &str,
    id: &str,
    by: &str,
    note: &str,
) -> Option<String> {
    let meta = crate::items::meta_in(store, session, id)?;
    crate::items::list(id, by == "human", note, &meta)
}

fn brief_request_envelope(to: &str, by: &str, request_note: &str, items: Option<&str>) -> String {
    let who = by_label(by);
    crate::envelope::Envelope::new("handoff_brief_request")
        .attr("to", to)
        .attr("by", who)
        .child("request_note", request_note.trim())
        .child_opt("items", items)
        .child(
            "note",
            format!(
                "{} is handing this session to {to}. Before it switches, write {to}'s handoff brief as your final reply: the goal, the current state (branch, commits, deployed or not, with file and session links), decisions and why, what is open and the next step, and traps to avoid. {} Check live state where your memory may be stale. Write it for {to}, start no new work, and end your turn; the session switches to {to} when this turn ends.",
                capitalise(who),
                crate::prompts::HANDOFF_TEXT,
            ),
        )
        .render()
}

fn capitalise(text: &str) -> String {
    let mut chars = text.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

fn has_history(store: &Store, session: &str) -> bool {
    store
        .with_connection(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM session_events WHERE session_id = ?1
                 AND json_extract(payload_json, '$.kind') = 'assistant_text')",
                [session],
                |r| r.get::<_, bool>(0),
            )
        })
        .unwrap_or(false)
}

fn read_brief(store: &Store, session: &str, from: i64) -> (bool, Option<String>) {
    let rows = store.session_events_from(session, from).unwrap_or_default();
    let asked = rows.iter().any(|(_, kind, _)| kind == "user_input");
    let brief = rows
        .iter()
        .rev()
        .filter(|(_, kind, _)| kind == "assistant_text")
        .find_map(|(_, _, raw)| {
            let v: serde_json::Value = serde_json::from_str(raw).ok()?;
            let text = v.get("text")?.as_str()?.trim();
            (!text.is_empty()).then(|| clip(text, MAX_BRIEF_CHARS))
        });
    (asked, brief)
}

async fn request_brief(d: &Shared, session: &str, to: &str, mut pending: PendingHandoff) {
    let next = d
        .store
        .load_conversation_events_from(session, usize::MAX)
        .map(|(_, n)| i64::try_from(n).unwrap_or(i64::MAX))
        .unwrap_or(0);
    pending.brief_from = Some(next);
    let Ok(encoded) = serde_json::to_string(&pending) else {
        return;
    };
    if d.store
        .set_pending_handoff(session, Some(&encoded))
        .is_err()
    {
        return;
    }
    let items = listed_items(&d.store, session, &pending.id, &pending.by, &pending.note);
    let text = brief_request_envelope(to, &pending.by, &pending.note, items.as_deref());
    // On failure the timeout below still switches the session, without a brief.
    d.deliver_or_log(session, crate::harness::LoopInput::UserMessage(text))
        .await;
    let d = d.clone();
    let session = session.to_string();
    let id = pending.id;
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(BRIEF_TIMEOUT_SECS)).await;
        apply_pending_handoff(&d, &session, Some(id)).await;
    });
}

pub(crate) async fn apply_handoff_now(
    d: &Shared,
    session: &str,
    from: &str,
    to_agent: &str,
    brief: &Brief<'_>,
    request_note: &str,
    pending: &PendingHandoff,
) -> Result<HandoffOutcome, HandoffError> {
    let by = pending.by.as_str();
    let _ = d.store.set_pending_handoff(session, None);
    let note = match brief {
        Brief::Written(text) if !request_note.trim().is_empty() => {
            format!(
                "{}\n\nNote from {}: {}",
                text.trim(),
                by_label(by),
                request_note.trim()
            )
        }
        Brief::Written(text) => text.trim().to_string(),
        _ => request_note.trim().to_string(),
    };
    let (sp, _) = d
        .load_session_workspace_in(session)
        .map_err(HandoffError::BadRequest)?;
    let agent_id =
        (to_agent != crate::coordination::SNIPPET_AGENT_ID).then(|| to_agent.to_string());
    crate::session::write_session_sidecar_in(
        &d.store,
        &sp,
        &SessionSidecar {
            role: SessionRole::Standard,
            agent_id,
        },
    );
    let profile = d.resume_profile(session, &sp);
    let at = crate::session::now_unix_secs();
    let event = HarnessEvent::SessionHandoff {
        id: pending.id.clone(),
        from: from.to_string(),
        to: to_agent.to_string(),
        note: note.to_string(),
        by: by.to_string(),
        at,
        pending: false,
    };
    let items = listed_items(&d.store, session, &pending.id, by, &pending.note);
    let envelope = handoff_envelope(from, by, brief, request_note, items.as_deref());
    d.restart_session_with_profile(
        session,
        profile.as_deref(),
        false,
        Some(event),
        Some(envelope),
    )
    .await
    .map_err(HandoffError::Internal)?;
    let status = d
        .store
        .get_session_row(session)
        .ok()
        .flatten()
        .map(|r| r.status)
        .unwrap_or_else(|| "idle".to_string());
    emit_handoff_device_event(session, &status, from, to_agent, false);
    Ok(HandoffOutcome {
        id: pending.id.clone(),
        session: session.to_string(),
        from: from.to_string(),
        to: to_agent.to_string(),
        pending: false,
    })
}

pub(crate) fn apply_pending_handoff<'a>(
    d: &'a Shared,
    session: &'a str,
    force: Option<String>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(apply_pending_handoff_inner(d, session, force))
}

async fn apply_pending_handoff_inner(d: &Shared, session: &str, force: Option<String>) {
    let _guard = APPLY_LOCK.lock().await;
    // The pending row is the queue; `sweep_pending` finds it again.
    let Some(_pass) = d.queue_pass().await else {
        return;
    };
    let Ok(Some(row)) = d.store.get_session_row(session) else {
        return;
    };
    if session_busy(&row) {
        return;
    }
    let Some(raw) = row.pending_handoff.clone() else {
        return;
    };
    let Ok(pending) = serde_json::from_str::<PendingHandoff>(&raw) else {
        let _ = d.store.set_pending_handoff(&row.id, None);
        return;
    };
    let Ok((_, from, to)) =
        validate_handoff_request(&d.store, &row.id, &pending.to_agent, &pending.note, None)
    else {
        let _ = d.store.set_pending_handoff(&row.id, None);
        return;
    };
    let written;
    let (brief, request_note) = if !pending.needs_brief {
        (Brief::Written(pending.note.as_str()), "")
    } else if !has_history(&d.store, &row.id) {
        (Brief::NotNeeded, pending.note.as_str())
    } else {
        match pending.brief_from {
            None => {
                request_brief(d, &row.id, &to, pending.clone()).await;
                return;
            }
            Some(start) => {
                let (asked, text) = read_brief(&d.store, &row.id, start);
                if !asked && force.as_ref() != Some(&pending.id) {
                    return;
                }
                written = text;
                match written.as_deref() {
                    Some(text) => (Brief::Written(text), pending.note.as_str()),
                    None => (Brief::Missing, pending.note.as_str()),
                }
            }
        }
    };
    if let Err(err) =
        apply_handoff_now(d, &row.id, &from, &to, &brief, request_note, &pending).await
    {
        eprintln!(
            "[handoff] could not apply pending hand-off on `{}`: {}",
            row.id,
            err.message()
        );
    }
}

/// Hand-offs whose turn end or brief timeout met a restart: nothing else would
/// come back for them.
pub(super) async fn sweep_pending(d: &Shared) {
    let Ok(rows) = d.store.pending_handoffs() else {
        return;
    };
    let overdue = crate::session::now_unix_secs() - BRIEF_TIMEOUT_SECS as i64;
    for (session, raw) in rows {
        let force = serde_json::from_str::<PendingHandoff>(&raw)
            .ok()
            .filter(|pending| pending.at < overdue)
            .map(|pending| pending.id);
        apply_pending_handoff(d, &session, force).await;
    }
}

pub(crate) fn apply_pending_handoff_if_due(session_id: &str) {
    let Some(d) = super::live_daemon() else {
        return;
    };
    let Ok(Some(row)) = d.store.get_session_row(session_id) else {
        return;
    };
    if row.pending_handoff.is_none()
        || matches!(row.status.as_str(), "running" | "waiting_for_input")
    {
        return;
    }
    let d = d.clone();
    let session_id = row.id;
    tokio::spawn(async move {
        apply_pending_handoff(&d, &session_id, None).await;
    });
}
