//! A managed session's questions, approvals, files and results reach its desk,
//! which decides what the user sees. Nothing is posted to the user implicitly.

use super::Store;
use super::types::{AgentStatus, CoordinationEvent};

/// The desk an agent-managed session reports to.
pub fn managing_desk(store: &Store, session: &str) -> Option<String> {
    if crate::lead::is_session_id(session) || crate::session::is_inbox_session_id(session) {
        return None;
    }
    let row = store.get_session_row(session).ok().flatten()?;
    if row.managed_by != "agent" {
        return None;
    }
    Some(crate::session::owner_agent_id_for(
        &row.id,
        row.agent_id.as_deref(),
    ))
}

/// Whether an event may alert the user. An agent-managed session, and any lane
/// under it, reports to its desk; only an approval still goes to the user. One
/// the user started keeps alerting them after a desk takes it over, except for
/// messages sent to it.
/// Fails open: a spare alert beats a session nobody hears.
pub fn notifies_user(store: &Store, event: &serde_json::Value) -> bool {
    let destination = &event["destination"];
    let Some(session) = destination["id"]
        .as_str()
        .filter(|_| destination["type"] == "session")
    else {
        return true;
    };
    let waiting = event["kind"] == "waiting";
    // Nothing relays a lane's own wait to the desk.
    if waiting
        && (event["attention"]["type"] == "approval" || crate::session::is_lane_session_id(session))
    {
        return true;
    }
    let root = session
        .split_once("/lanes/")
        .map_or(session, |(root, _)| root);
    let Some(desk) = managing_desk(store, root) else {
        return true;
    };
    if event["kind"] != "direct_message.sent"
        && !matches!(store.get_session_row(root), Ok(Some(row)) if !row.taken_over)
    {
        return true;
    }
    !matches!(
        store.get_agent(&desk),
        Ok(Some(agent)) if matches!(agent.status, AgentStatus::Active | AgentStatus::Draining)
    )
}

/// Whether a question in this session alerted the user when it was asked.
pub fn question_alerts_user(store: &Store, session: &str) -> bool {
    notifies_user(
        store,
        &serde_json::json!({
            "kind": "waiting",
            "attention": {"type": "question"},
            "destination": {"type": "session", "id": session},
        }),
    ) && crate::session::session_may_alert(store, session)
}

/// The ask a waiting session puts to the user. An agent-managed session's
/// question is hidden only while the fallback that hands it over is pending.
pub fn user_attention(store: &Store, session: &str) -> Option<serde_json::Value> {
    let attention = store.current_attention(session).ok().flatten()?;
    let event = serde_json::json!({
        "kind": "waiting",
        "attention": attention,
        "destination": {"type": "session", "id": session},
    });
    let ordinal = attention["id"].as_str()?.split_once(':')?.0;
    (notifies_user(store, &event)
        || !store
            .desk_fallback_pending(&question_key(session, ordinal))
            .unwrap_or(false))
    .then_some(attention)
}

/// Names one question of one session, on its fallback and on its card.
pub fn question_key(session: &str, ordinal: impl std::fmt::Display) -> String {
    format!("ask:{session}:{ordinal}")
}

/// Tell the desk managing `session` something it may pass on to the user, once
/// per `key`. Nothing reaches the desk's chat with the user unless it posts it.
pub fn tell_managing_desk(
    store: &Store,
    session: &str,
    key: &str,
    body: &str,
    extra: serde_json::Map<String, serde_json::Value>,
) -> Option<CoordinationEvent> {
    let desk = managing_desk(store, session)?;
    store
        .send_direct_message_typed(
            ("session", session),
            ("agent", desk.as_str()),
            body,
            key,
            &chrono::Utc::now().to_rfc3339(),
            None,
            None,
            None,
            extra,
        )
        .map_err(|e| eprintln!("[origin] desk notice failed for {session}: {e}"))
        .ok()
}

/// A session's title for a one-line card.
pub fn session_label(store: &Store, session: &str) -> String {
    store
        .get_session_row(session)
        .ok()
        .flatten()
        .and_then(|r| r.title)
        .filter(|t| !t.trim().is_empty())
        .unwrap_or_else(|| session.to_string())
}
