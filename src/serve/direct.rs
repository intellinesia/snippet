//! Direct messaging between coordination participants over HTTP.
//!
//! The durable half lives in [`crate::coordination::direct`]. This module is the
//! daemon's surface for it: the routes a client calls, and the loop that hands
//! each accepted message to its recipient's session.
//!
//! Delivery is pull-based from the store rather than pushed by the request
//! handler, so a message accepted just before a restart is still delivered after
//! it, and a reconnecting client cannot cause a second delivery.

use super::api_error;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use serde::Deserialize;
use serde_json::json;

use crate::harness::{HarnessState, LoopInput};
use crate::session::{SessionRole, SessionSidecar, state_path_for_id, write_session_sidecar};

use super::Shared;

/// Recent messages included when a recipient is woken. Enough to read the
/// current exchange, small enough to keep the wake cheap.
pub(super) const DIRECT_HISTORY_ON_WAKE: u32 = 10;

/// How many pending deliveries one pass of the loop takes.
const DELIVER_BATCH: u32 = 50;

/// The session that receives a message addressed to `agent_id`.
///
/// Lead's own session IS its inbox — it is a singleton whose whole
/// job is being addressed. Every other agent gets a dedicated inbox session, so
/// a message never lands in whichever task session happens to be running.
pub(super) fn recipient_session_id(agent_id: &str) -> String {
    if agent_id == crate::lead::SESSION_ID {
        crate::lead::SESSION_ID.to_string()
    } else {
        crate::session::inbox_session_id(agent_id)
    }
}

pub(super) fn with_history(
    envelope: crate::envelope::Envelope,
    history: &[crate::coordination::types::CoordinationEvent],
) -> crate::envelope::Envelope {
    with_history_quoted(envelope, history, None)
}

fn with_history_quoted(
    envelope: crate::envelope::Envelope,
    history: &[crate::coordination::types::CoordinationEvent],
    quoted_audio: Option<&str>,
) -> crate::envelope::Envelope {
    let history: Vec<_> = history
        .iter()
        .filter(|prior| {
            prior.payload.get("auto").is_none()
                && !crate::coordination::unsend::is_unsent(&prior.payload)
                && !prior
                    .payload
                    .get("system")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false)
        })
        .collect();
    if history.is_empty() {
        return envelope.child("history", "(first message in this conversation)");
    }
    let mut lines = String::new();
    for prior in &history {
        let prior_body = if quoted_audio == Some(prior.event_id.as_str()) {
            "(this voice note is quoted above)".into()
        } else if let Some(r) = prior.payload.get("reaction").and_then(|v| v.as_str()) {
            let target = prior
                .payload
                .get("reply_to")
                .and_then(|v| v.as_str())
                .unwrap_or_default();
            if crate::coordination::direct::is_removed_reaction(&prior.payload) {
                format!("(removed reaction {r} from {target})")
            } else {
                format!("(reacted {r} to {target})")
            }
        } else {
            crate::attachments::model_audio(
                prior
                    .payload
                    .get("body")
                    .and_then(|value| value.as_str())
                    .unwrap_or_default(),
            )
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
        };
        lines.push_str(&format!(
            "{} {}:{}: {}\n",
            prior.sequence, prior.actor_kind, prior.actor_id, prior_body
        ));
    }
    let count = history.len().to_string();
    envelope.child_with(
        "history",
        &[("messages", count.as_str()), ("order", "oldest first")],
        lines,
    )
}

/// The relay marks a managed worker's attempted human post. It arrived privately at
/// the desk; neither text in the body nor a public human message marks a relay.
fn private_worker_suggestion(event: &crate::coordination::types::CoordinationEvent) -> bool {
    event.actor_kind == "session" && event.payload["for_user"].as_bool() == Some(true)
}

fn direct_message_envelope(
    event: &crate::coordination::types::CoordinationEvent,
    history: &[crate::coordination::types::CoordinationEvent],
) -> String {
    use crate::envelope::Envelope;
    let sender = format!("{}:{}", event.actor_kind, event.actor_id);
    let payload_str = |key: &str| {
        event
            .payload
            .get(key)
            .and_then(|value| value.as_str())
            .map(str::trim)
            .filter(|v| !v.is_empty())
    };
    if let Some(reaction) = payload_str("reaction") {
        return Envelope::new("reaction")
            .attr("from", &sender)
            .attr("emoji", reaction)
            .attr_opt("to_message", payload_str("reply_to"))
            .child(
                "note",
                "Acknowledgment only; it does not answer a question or authorize action.",
            )
            .render();
    }
    let body = payload_str("body").unwrap_or_default();
    let about_thread = payload_str("about_thread").filter(|s| s.starts_with("direct:agent:"));
    let is_system_relay = event
        .payload
        .get("system")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
        || event.payload.get("auto").is_some();
    let reply_to = if about_thread.is_some() {
        "human".to_string()
    } else if event.actor_kind == "human" {
        payload_str("origin_session")
            .map(|session| format!("session:{session}"))
            .unwrap_or_else(|| "human".to_string())
    } else if is_system_relay {
        "none".to_string()
    } else {
        payload_str("origin_session")
            .map(|session| format!("session:{session}"))
            .unwrap_or_else(|| sender.clone())
    };
    let mut envelope = Envelope::new("direct_message")
        .attr("event_id", &event.event_id)
        .attr("thread_id", &event.thread_id)
        .attr("from", &sender)
        .attr("from_kind", &event.actor_kind)
        .attr("to", payload_str("recipient").unwrap_or_default())
        .attr("reply_to", &reply_to)
        .attr_opt("reply_to_message", payload_str("reply_to"))
        .attr_opt("about_thread", about_thread)
        .attr_opt("about_task", payload_str("about_task"))
        .attr_opt("about_task_title", payload_str("about_task_title"));
    envelope = crate::coordination::typed::envelope_attrs(envelope, &event.payload);
    let mut quoted_audio = None;
    if let Some(target_id) = payload_str("reply_to")
        && let Some(target) = history
            .iter()
            .find(|prior| prior.event_id == target_id && usable_dm_quote(event, prior))
        && let Some((quoted, audio)) =
            dm_quote_text(target.payload["body"].as_str().unwrap_or_default())
    {
        envelope = envelope.child("quoted", quoted);
        if audio {
            quoted_audio = Some(target_id);
        }
    }
    if let Some(ff) = event.payload.get("forwarded_from") {
        let field = |k: &str| ff.get(k).and_then(|v| v.as_str()).unwrap_or_default();
        let from = format!("{}:{}", field("actor_kind"), field("actor_id"));
        envelope = envelope.child_with(
            "forwarded",
            &[
                ("from", from.as_str()),
                ("thread_id", field("thread_id")),
                ("event_id", field("event_id")),
                ("at", field("created_at")),
            ],
            if field("text").is_empty() {
                "(original message)"
            } else {
                field("text")
            },
        );
    }
    if private_worker_suggestion(event) {
        // The recipient is the desk, not an audience chosen by the worker.
        envelope = envelope.child("reply_style", crate::prompts::REPORT_REPLY);
    } else {
        let who = if event.actor_kind == "human" {
            "The user"
        } else {
            "A colleague"
        };
        let answer = if reply_to == "human" {
            "message.send to `human` replies; plain reply text is not delivered."
        } else {
            "message.send to `reply_to` replies; that is where they are reading."
        };
        envelope = envelope.child(
            "note",
            format!("{who} wrote directly; this is not a turn in your own conversation. {answer} Recent history only; read.agent has more."),
        );
        if event.actor_kind == "human" {
            envelope = envelope.child("reply_style", crate::prompts::CHAT_REPLY);
        }
    }
    with_history_quoted(envelope, history, quoted_audio)
        .child_opt("items", crate::items::summary(event))
        .child("body", crate::attachments::model_audio(body))
        .render()
}

pub(crate) fn envelope_about_thread(text: &str) -> Option<String> {
    if !crate::envelope::is(text, "direct_message") {
        return None;
    }
    crate::envelope::attr(text, "about_thread").filter(|id| id.starts_with("direct:agent:"))
}

/// The thread of a direct message from the user that is owed an answer in their DM thread.
pub(crate) fn human_dm_thread(text: &str) -> Option<String> {
    if !crate::envelope::is(text, "direct_message") {
        return None;
    }
    if let Some(about) = envelope_about_thread(text) {
        return Some(about);
    }
    let attr = |name: &str| crate::envelope::attr(text, name);
    if attr("from_kind").as_deref() != Some("human") || attr("reply_to").as_deref() != Some("human")
    {
        return None;
    }
    Some(attr("thread_id").unwrap_or_default())
}

fn sent_to_human_ok(
    turn: &[crate::harness::HarnessEvent],
    from: usize,
    forwarder: Option<&str>,
) -> bool {
    use crate::harness::HarnessEvent as E;
    let mut sent = false;
    for (i, event) in turn.iter().enumerate().skip(from) {
        let E::ToolCall {
            tool_name,
            arguments,
        } = event
        else {
            continue;
        };
        let lowered = crate::surface::lower(tool_name, arguments).ok().flatten();
        let (resolved_name, resolved_args) = match lowered.as_ref() {
            Some((n, a)) => (n.as_str(), a),
            None => (tool_name.as_str(), arguments),
        };
        if resolved_name == "send_agent_message"
            && resolved_args
                .get("reaction")
                .and_then(|v| v.as_str())
                .is_none_or(|r| r.trim().is_empty())
            && resolved_args
                .get("to")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .is_some_and(|to| {
                    matches!(to, "human" | "local" | "human:local")
                        || forwarder
                            .is_some_and(|f| to == f || to.strip_prefix("agent:") == Some(f))
                })
        {
            let failed = turn[i + 1..].iter().find_map(|e| match e {
                E::ToolResult {
                    tool_name: rn,
                    result,
                } if rn == tool_name => Some(
                    result.get("error").is_some() || result.get("is_error") == Some(&json!(true)),
                ),
                E::InvalidToolCall { tool_name: rn, .. } if rn == tool_name => Some(true),
                _ => None,
            });
            if failed == Some(false) {
                sent = true;
            }
        }
    }
    sent
}

/// What to say to the human when a turn ends with `waiting` human messages
/// outstanding: `(turn start index, line)`, or None when they already got a reply.
#[cfg(test)]
pub(crate) fn turn_end_relay(
    waiting: usize,
    who: &str,
    events: &[crate::harness::HarnessEvent],
) -> Option<(usize, String)> {
    turn_end_relay_with_notice(waiting, who, events, None).map(|(start, line, _)| (start, line))
}

fn turn_end_relay_with_notice(
    waiting: usize,
    who: &str,
    events: &[crate::harness::HarnessEvent],
    forwarder: Option<&str>,
) -> Option<(usize, String, String)> {
    use crate::harness::HarnessEvent as E;
    if waiting == 0 {
        return None;
    }
    let start = events
        .iter()
        .rposition(|e| matches!(e, E::UserInput { .. }))
        .unwrap_or(0);
    let turn = events.get(start + 1..).unwrap_or(&[]);
    // A reply sent before the latest human message does not answer it.
    let last_dm = turn
        .iter()
        .rposition(|e| matches!(e, E::Steer { text } if human_dm_thread(text).is_some()))
        .map(|i| i + 1)
        .unwrap_or(0);
    if sent_to_human_ok(turn, last_dm, forwarder) {
        return None;
    }
    eprintln!("[relay] no reply from {who}");
    let last_tool = turn
        .iter()
        .rev()
        .find_map(|e| match e {
            E::ToolCall {
                tool_name,
                arguments,
            } => Some(crate::surface::resolve(tool_name, arguments)),
            _ => None,
        })
        .unwrap_or_else(|| "none".to_string());
    let line =
        format!("{who} finished this turn without posting a reply; its last step was {last_tool}.");
    Some((start, line, last_tool))
}

fn turn_about_thread(events: &[crate::harness::HarnessEvent]) -> Option<String> {
    use crate::harness::HarnessEvent as E;
    let start = events
        .iter()
        .rposition(|e| matches!(e, E::UserInput { .. }))
        .unwrap_or(0);
    let slice = events.get(start..).unwrap_or(events);
    let latest_human_input = slice.iter().rev().find_map(|e| match e {
        E::UserInput { text } | E::Steer { text } if human_dm_thread(text).is_some() => Some(text),
        _ => None,
    })?;
    envelope_about_thread(latest_human_input)
}

fn agent_from_thread_id(thread_id: &str) -> Option<String> {
    let rest = thread_id.strip_prefix("direct:agent:")?;
    let agent_id = rest.split('|').next()?.trim();
    (!agent_id.is_empty()).then(|| agent_id.to_string())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn post_to_human(
    store: &crate::store::Store,
    agent_id: &str,
    session_id: &str,
    origin: Option<&str>,
    about_task: Option<&str>,
    key: &str,
    text: &str,
    extra: serde_json::Map<String, serde_json::Value>,
) -> bool {
    let mut fields = crate::coordination::typed::payload_fields(
        None,
        crate::coordination::typed::Urgency::Normal,
        None,
    );
    fields.insert("channel".into(), json!("chat"));
    fields.extend(extra);
    match store.send_direct_message_typed(
        ("agent", agent_id),
        ("human", crate::coordination::LOCAL_HUMAN_ID),
        text,
        key,
        &chrono::Utc::now().to_rfc3339(),
        origin,
        None,
        about_task,
        fields,
    ) {
        Ok(saved) => {
            crate::session::emit_device_event(json!({
                "kind": "coordination_event",
                "event": saved,
            }));
            true
        }
        Err(error) => {
            eprintln!("relay desk reply for {session_id}: {error}");
            false
        }
    }
}

fn usable_dm_quote(
    event: &crate::coordination::types::CoordinationEvent,
    target: &crate::coordination::types::CoordinationEvent,
) -> bool {
    let same_thread = target.thread_id == event.thread_id && target.sequence < event.sequence;
    let routed_reply = event.payload["recipient"]
        .as_str()
        .and_then(|recipient| recipient.strip_prefix("session:"))
        .is_some_and(|session| exact_session_reply_target(event, target, session));
    (same_thread || routed_reply)
        && target.event_type == "direct_message.sent"
        && !crate::coordination::unsend::is_unsent(&target.payload)
        && target.payload.get("system").and_then(|v| v.as_bool()) != Some(true)
        && ["auto", "reaction"]
            .iter()
            .all(|key| target.payload.get(*key).is_none_or(|v| v.is_null()))
}

/// An audio quote is an excerpt for context, not a second playable attachment.
fn dm_quote_text(body: &str) -> Option<(String, bool)> {
    let body = body.trim();
    if body.is_empty() {
        return None;
    }
    if let Some(audio) = crate::attachments::audio_view(body) {
        let line = audio
            .excerpt()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let mut chars = line.chars();
        let mut excerpt: String = chars.by_ref().take(240).collect();
        if chars.next().is_some() {
            excerpt.push('…');
        }
        Some((excerpt, true))
    } else {
        Some((
            crate::attachments::clip(&crate::items::visible_words(body), 160, ""),
            false,
        ))
    }
}

fn exact_dm_quote(
    store: &crate::store::Store,
    event: &crate::coordination::types::CoordinationEvent,
    already_shown: Option<&str>,
) -> Option<crate::envelope::Envelope> {
    if event.event_type != "direct_message.sent"
        || event.payload.get("reaction").is_some_and(|r| !r.is_null())
        || crate::coordination::unsend::is_unsent(&event.payload)
    {
        return None;
    }
    let target_id = event.payload.get("reply_to")?.as_str()?;
    let target = store.event_by_id(target_id).ok()??;
    if !usable_dm_quote(event, &target) {
        return None;
    }
    let (mut quoted, audio) = dm_quote_text(target.payload.get("body")?.as_str()?)?;
    if audio
        && already_shown.is_some_and(|summary| {
            summary.contains(&format!("[msg:{}]", target.event_id)) && summary.contains(&quoted)
        })
    {
        quoted = "The quoted voice transcript already appears in this desk wake.".into();
    }
    Some(
        crate::envelope::Envelope::new("reply_context")
            .attr("for_message", &event.event_id)
            .attr("event_id", &target.event_id)
            .attr("thread_id", &target.thread_id)
            .child("quoted", quoted),
    )
}

fn with_dm_quote(
    store: &crate::store::Store,
    event: &crate::coordination::types::CoordinationEvent,
    envelope: String,
) -> String {
    if crate::envelope::child(&envelope, "quoted").is_none()
        && let Some(quote) = exact_dm_quote(store, event, None)
    {
        crate::envelope::insert_before_child(&envelope, "body", &quote.render())
    } else {
        envelope
    }
}

fn with_desk_dm_quotes(
    store: &crate::store::Store,
    events: &[crate::coordination::desk_inbox::DeskEvent],
    mut envelope: String,
) -> String {
    // Keep quoted content attached to one conversation in a desk wake.
    if events.first().is_some_and(|first| {
        events
            .iter()
            .any(|event| event.thread_id != first.thread_id)
    }) {
        return envelope;
    }
    for row in events.iter().filter(|e| e.kind == "dm") {
        // Limit to the inputs represented in the coalesced desk row. The most
        // recent input may be unquoted while an earlier displayed one isn't.
        let Ok(ids) = store.with_read_connection(|conn| {
            let mut q = conn.prepare("SELECT message_id FROM loose_origins WHERE inbox_id=?1 AND owner=?2 AND thread_id=?3 ORDER BY rowid DESC LIMIT ?4")?;
            q.query_map(rusqlite::params![row.id, row.agent_id, row.thread_id, crate::coordination::desk_inbox::RECENT_PARTS as i64], |r| r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()
        }) else { continue };
        for id in ids.iter().rev() {
            let Some(event) = store.event_by_id(id).ok().flatten() else {
                continue;
            };
            let recipient = format!("agent:{}", row.agent_id);
            if row.thread_id.as_deref() != Some(event.thread_id.as_str())
                || event.payload.get("recipient").and_then(|r| r.as_str())
                    != Some(recipient.as_str())
            {
                continue;
            }
            if let Some(quote) = exact_dm_quote(store, &event, Some(&row.summary)) {
                envelope =
                    crate::envelope::insert_before_child(&envelope, "event", &quote.render());
            }
        }
    }
    envelope
}

/// The agent a session works for, when the session names one at all.
fn relay_agent_id(store: &crate::store::Store, session_id: &str) -> Option<String> {
    session_id
        .strip_prefix("inbox-")
        .map(str::to_string)
        .or_else(|| {
            store
                .get_session_row(session_id)
                .ok()
                .flatten()
                .and_then(|row| row.agent_id)
                .filter(|a| !a.is_empty())
        })
        // A task session with no agent row: the worker on its task's roster.
        .or_else(|| {
            let task = store.open_task_of_session(session_id).ok().flatten()?;
            store
                .list_task_agents(&task.id)
                .ok()?
                .into_iter()
                .find(|m| m.removed_at.is_none() && m.status == "active")
                .map(|m| m.agent_id)
        })
        .or_else(|| {
            let row = store.get_session_row(session_id).ok().flatten()?;
            Some(crate::session::owner_agent_id_for(
                &row.id,
                row.agent_id.as_deref(),
            ))
        })
}

fn relay_agent_name(store: &crate::store::Store, agent_id: &str, session_id: &str) -> String {
    store
        .get_agent(agent_id)
        .ok()
        .flatten()
        .map(|a| a.display_name)
        .filter(|n| !n.trim().is_empty())
        .unwrap_or_else(|| session_id.to_string())
}

fn relay_identity(store: &crate::store::Store, session_id: &str) -> (String, String) {
    let agent_id = relay_agent_id(store, session_id).unwrap_or_else(|| "snippet".to_string());
    let name = relay_agent_name(store, &agent_id, session_id);
    (agent_id, name)
}

/// At turn end, tell the human something if they were waiting; then clear the wait.
pub(crate) fn relay_desk_reply(
    store: &crate::store::Store,
    session_id: &str,
    state: &mut crate::harness::HarnessState,
) {
    if state.human_waiting.is_empty() {
        return;
    }
    if state.pending_question.is_some() {
        state.human_waiting.clear();
        return;
    }
    let waiting = state.human_waiting.len();
    let about_thread =
        turn_about_thread(&state.events).filter(|t| agent_from_thread_id(t).is_some());
    let (agent_id, name) = match about_thread.as_deref().and_then(agent_from_thread_id) {
        Some(agent_id) => {
            let name = relay_agent_name(store, &agent_id, session_id);
            (agent_id, name)
        }
        None => relay_identity(store, session_id),
    };
    let forwarder = about_thread.as_deref().and_then(agent_from_thread_id);
    let relay = turn_end_relay_with_notice(waiting, &name, &state.events, forwarder.as_deref());
    state.human_waiting.clear();
    let (Some((start, _, last_step)), Some(desk)) = (relay, forwarder) else {
        return;
    };
    if crate::session::is_inbox_session_id(session_id) || agent_id != desk {
        return;
    }
    let body = crate::envelope::Envelope::new("session_no_reply")
        .attr("session", session_id)
        .child("note", format!(
            "the work you forwarded ended its turn without replying (last step: {last_step}). message.send to session:{session_id} reaches it; the user saw nothing."
        ))
        .render();
    let mut extra = serde_json::Map::new();
    extra.insert("kind".into(), json!("status"));
    extra.insert("auto".into(), json!("session_no_reply"));
    let _ = store.send_direct_message_typed(
        ("session", session_id),
        ("agent", &desk),
        &body,
        &format!("desk-relay:{session_id}:{start}"),
        &chrono::Utc::now().to_rfc3339(),
        None,
        None,
        None,
        extra,
    );
}

/// When a session pauses on `ask_user`, put the question in the agent's chat so
/// the human can answer it there. Keyed on the `UserQuestion` event's index, so
/// a re-persist never posts the same question twice.
pub(crate) fn relay_question(
    store: &crate::store::Store,
    session_id: &str,
    state: &crate::harness::HarnessState,
) {
    if session_id == crate::lead::SESSION_ID {
        return;
    }
    let Some(question) = state.pending_question.as_ref() else {
        return;
    };
    let managing = crate::coordination::origin::managing_desk(store, session_id);
    let managed = managing.is_some();
    let Some(agent_id) = managing.or_else(|| question_desk(store, session_id, state)) else {
        return;
    };
    let Some(index) = state
        .events
        .iter()
        .rposition(|e| matches!(e, crate::harness::HarnessEvent::UserQuestion { .. }))
    else {
        return;
    };
    let Some(questions) = question.get("questions").and_then(|q| q.as_array()) else {
        return;
    };
    let body = questions
        .iter()
        .filter_map(|q| {
            let text = q.get("text").and_then(|t| t.as_str())?.trim();
            if text.is_empty() {
                return None;
            }
            Some(
                match q
                    .get("header")
                    .and_then(|h| h.as_str())
                    .map(str::trim)
                    .filter(|h| !h.is_empty())
                {
                    Some(header) => format!("{header}: {text}"),
                    None => text.to_string(),
                },
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    if body.is_empty() {
        return;
    }
    let name = relay_agent_name(store, &agent_id, session_id);
    let key = crate::coordination::origin::question_key(session_id, index);
    let origin = session_id.starts_with("inbox-").then_some(session_id);
    let task = store.open_task_of_session(session_id).ok().flatten();
    let about_task = task.as_ref().map(|t| t.id.as_str());
    let mut extra = serde_json::Map::new();
    extra.insert("kind".into(), json!("question"));
    extra.insert("auto".into(), json!("ask"));
    let request_id = store
        .latest_attention_request_meta(session_id, "user_question")
        .ok()
        .flatten()
        .map(|(id, _)| id);
    let mut question_obj = json!({
        "session": session_id,
        "questions": questions,
        "asked_at": chrono::Utc::now().to_rfc3339(),
    });
    if let Some(id) = request_id {
        question_obj["request_id"] = json!(id);
    }
    extra.insert("question".into(), question_obj);
    if !crate::session::is_inbox_session_id(session_id) {
        if managed || question_reaches_desk(state) {
            tell_desk_of_question(
                store, &agent_id, session_id, managed, index, question, &body, extra,
            );
        }
        return;
    }
    crate::coordination::reach::reach_with_key(
        store,
        &agent_id,
        crate::coordination::reach::Kind::Question,
        &name,
        &body,
        false,
        origin,
        about_task,
        Some(&key),
        extra,
    );
}

const DESK_FALLBACK_SECS: i64 = 120;
/// A managing desk owns its sessions' questions; this bounds a stalled desk.
const QUESTION_FALLBACK_SECS: i64 = 600;

/// One place per question: a task's origin chat shows it, a session the user
/// leads shows it, and only a managed or desk-forwarded one goes to the desk.
fn question_reaches_desk(state: &crate::harness::HarnessState) -> bool {
    turn_about_thread(&state.events)
        .as_deref()
        .and_then(agent_from_thread_id)
        .is_some()
}

#[allow(clippy::too_many_arguments)]
fn schedule_desk_fallback(
    store: &crate::store::Store,
    desk: &str,
    session_id: &str,
    what: &str,
    after_secs: i64,
    key: String,
    index: usize,
    body: String,
    mut extra: serde_json::Map<String, serde_json::Value>,
) {
    // Bind when scheduled: a session can be assigned different work later.
    let mut body = body;
    if let Ok(Some(task)) = store.open_task_of_session(session_id) {
        let group = store
            .task_review_origin(desk, &task.id)
            .ok()
            .flatten()
            .filter(|id| id.starts_with("group:"))
            .and_then(|id| store.get_group(&id).ok().flatten())
            .filter(|g| g.archived_at.is_none());
        let context = match group {
            Some(g) => format!("{} · {}", g.title, task.title),
            None => task.title.clone(),
        };
        extra.insert("about_task".into(), json!(task.id));
        extra.insert("about_task_title".into(), json!(task.title));
        body = format!("{}\n{}", crate::attachments::clip(&context, 160, "…"), body);
    }
    let now = chrono::Utc::now();
    let fallback = crate::coordination::desk_fallbacks::DeskFallback {
        key,
        desk: desk.to_string(),
        session_id: session_id.to_string(),
        what: what.to_string(),
        event_index: index,
        body,
        extra,
        created_at: now.to_rfc3339(),
        due_at: (now + chrono::Duration::seconds(after_secs)).to_rfc3339(),
    };
    if let Err(error) = store.schedule_desk_fallback(&fallback) {
        eprintln!("[relay] schedule fallback for {session_id}: {error}");
        return;
    }
    let label = crate::coordination::origin::session_label(store, session_id);
    let event = crate::coordination::desk_inbox::NewDeskEvent {
        agent_id: desk.to_string(),
        kind: what.to_string(),
        reply_thread: Some(crate::coordination::direct_thread_id(
            ("agent", desk),
            ("human", crate::coordination::LOCAL_HUMAN_ID),
        )),
        source_ref: Some(fallback.key.clone()),
        priority: crate::coordination::desk_inbox::APPROVAL_PRIORITY,
        summary: if after_secs == QUESTION_FALLBACK_SECS {
            format!("{label} ({session_id}) waits on you for an answer")
        } else {
            format!("{label} ({session_id}) waits on the user's {what}")
        },
        payload: Some(json!({"session": session_id})),
        wake: false,
        ..Default::default()
    };
    if let Err(error) = store.enqueue_desk_event(&event, &fallback.created_at) {
        eprintln!("[relay] desk event for {session_id}: {error}");
    }
}

/// A work session's question goes to its desk, which passes it on in its own
/// words; the card itself is the fallback when the desk stays silent.
#[allow(clippy::too_many_arguments)]
fn tell_desk_of_question(
    store: &crate::store::Store,
    desk: &str,
    session_id: &str,
    managed: bool,
    index: usize,
    question: &serde_json::Value,
    body: &str,
    mut card: serde_json::Map<String, serde_json::Value>,
) {
    let label = crate::coordination::origin::session_label(store, session_id);
    let refusal = desk_answer_refusal(question);
    if managed || refusal.is_some() {
        card.insert("fallback".into(), json!(true));
        schedule_desk_fallback(
            store,
            desk,
            session_id,
            "question",
            if managed {
                QUESTION_FALLBACK_SECS
            } else {
                DESK_FALLBACK_SECS
            },
            crate::coordination::origin::question_key(session_id, index),
            index,
            format!("{label} asks:\n{body}"),
            card,
        );
    }
    if managed {
        return;
    }
    let mut envelope = crate::envelope::Envelope::new("session_question")
        .attr("session", session_id)
        .attr("title", &label)
        .child("question", body);
    let note = match refusal {
        None => {
            envelope = envelope.attr("desk_may_answer", "yes");
            "answer it with task.answer when you can, or ask whoever the work is for; the session waits on you.".to_string()
        }
        Some(reason) => {
            envelope = envelope
                .attr("desk_may_answer", "no")
                .child("held_for_user", reason);
            format!(
                "only the user can answer this; do not post prose asking them to open the session; the daemon forwards the question card after {} minutes if still pending.",
                DESK_FALLBACK_SECS / 60
            )
        }
    };
    let mut extra = serde_json::Map::new();
    extra.insert("kind".into(), json!("question"));
    extra.insert("auto".into(), json!("session_question"));
    let _ = store.send_direct_message_typed(
        ("session", session_id),
        ("agent", desk),
        &envelope.child("note", note).render(),
        &format!("session-question:{session_id}:{index}"),
        &chrono::Utc::now().to_rfc3339(),
        None,
        None,
        None,
        extra,
    );
}

pub(super) fn fallback_still_pending(
    store: &crate::store::Store,
    f: &crate::coordination::desk_fallbacks::DeskFallback,
) -> Result<bool, crate::store::StoreError> {
    // Metadata alone has no event log. Use the same persisted request identity
    // as the app's attention card, including its exact stored ordinal.
    let Some(request) = store.current_attention_request(&f.session_id)? else {
        return Ok(false);
    };
    let Some((ordinal, _)) = request.id.split_once(':') else {
        return Ok(false);
    };
    if ordinal.parse::<usize>().ok() != Some(f.event_index) {
        return Ok(false);
    }
    match (f.what.as_str(), request.kind.as_str()) {
        ("question", "user_question") => Ok(true),
        ("approval", "approval_request") => {
            let (events, _) = store
                .load_conversation_events_from(&f.session_id, f.event_index.saturating_add(1))?;
            Ok(!events.iter().any(|e| e.settles("approval")))
        }
        _ => Ok(false),
    }
}

// The user still owes an answer after a transport failure. Retry the same key
// with backoff. After the limit, stop automatic sends but leave its desk event
// open with the failure recorded; never record a successful delivery.
fn retry_desk_fallback(
    store: &crate::store::Store,
    mut row: crate::coordination::due::DueRow,
    now: &str,
    error: &str,
) {
    let attempt = row.payload["failed_attempts"]
        .as_u64()
        .unwrap_or(0)
        .saturating_add(1);
    row.payload["failed_attempts"] = json!(attempt);
    row.payload["delivery_error"] = json!(error.chars().take(200).collect::<String>());
    let delay = match attempt {
        1 => 15,
        2 => 60,
        3 => 300,
        _ => {
            if let Err(e) = store.with_connection(|conn| conn.execute("UPDATE due_rows SET kind='desk_fallback_failed', payload_json=?2, claimed_until=NULL WHERE key=?1 AND done_at IS NULL",
            rusqlite::params![row.key, row.payload.to_string()]).map(|_| ())) { eprintln!("[relay] record failed retry: {e}"); }
            return;
        }
    };
    let Ok(at) = chrono::DateTime::parse_from_rfc3339(now) else {
        return;
    };
    if let Err(e) = store.reschedule_due(
        &row.key,
        &(at + chrono::Duration::seconds(delay)).to_rfc3339(),
        &row.payload,
    ) {
        eprintln!("[relay] reschedule failed retry: {e}");
    }
}

pub(super) fn run_desk_fallbacks(
    store: &crate::store::Store,
    now: &str,
    pending: impl Fn(
        &crate::coordination::desk_fallbacks::DeskFallback,
    ) -> Result<bool, crate::store::StoreError>,
) {
    let Ok(due) = store.claim_due(crate::coordination::desk_fallbacks::KIND, now, 20) else {
        return;
    };
    for row in due {
        let f = crate::coordination::desk_fallbacks::from_due(row.clone());
        let posted = match pending(&f) {
            // Failing to tell means posting: a spare card beats a silent stall.
            Ok(pending) => {
                pending && !(f.what == "question" && store.user_was_asked(&f).unwrap_or(false))
            }
            Err(error) => {
                retry_desk_fallback(store, row, now, &error.to_string());
                continue;
            }
        };
        if posted {
            let mut extra = f.extra.clone();
            extra.insert("fallback".into(), json!(true));
            extra.insert("session".into(), json!(f.session_id));
            let push = f.what == "question"
                && crate::coordination::origin::managing_desk(store, &f.session_id).is_some()
                && !crate::coordination::origin::question_alerts_user(store, &f.session_id);
            if push {
                extra.insert("notify_key".into(), json!(f.key));
            }
            if !post_to_human(
                store,
                &f.desk,
                &f.session_id,
                None,
                None,
                &f.key,
                &f.body,
                extra,
            ) {
                retry_desk_fallback(store, row, now, "message not stored");
                continue;
            }
            if push {
                crate::coordination::reach::push_question(store, &f.desk, &f.body, &f.key);
            }
        }
        let _ = store.finish_desk_fallback(&f.key, now);
        let resolution = if posted { "fallback" } else { "settled" };
        let _ = store.settle_desk_events_for_source(&f.desk, &f.key, resolution, now);
    }
}

const DESK_HOLD_MAX_SECS: i64 = 60;

const USER_WAITING_NOTE: &str = "user_waiting: the user is waiting on these. Answer in that thread now if you can; otherwise post one natural line before lookup, dispatch or action, unless you already did or they asked to hear only when done. A group post squarely in another member's scope may instead be assigned (event.release assign=) with no post of yours: they answer first. Target the exact ask throughout: reply_to in a DM (interim kind=status without re), in_reply_to with reply_stage=status, clarification or answer in a group. Only the answer settles it, but an untargeted group post can close it early. Then do the work and post the real answer, reading the last few messages first only if it needs earlier context. Write a chat reply, not a ticket or a worker brief: no routing or queue mechanics, and never imply something is done before it is.";

fn awaits_user_reply(event: &crate::coordination::desk_inbox::DeskEvent) -> bool {
    event.resolved_at.is_none()
        && event
            .payload
            .get("awaits_reply")
            .and_then(serde_json::Value::as_bool)
            == Some(true)
}

/// The roster line of each group a batch touches, as `(thread_id, line)`.
pub(crate) fn group_rosters(
    store: &crate::store::Store,
    events: &[crate::coordination::desk_inbox::DeskEvent],
) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for thread in events.iter().filter_map(|e| e.thread_id.as_deref()) {
        if !thread.starts_with("group:") || out.iter().any(|(t, _)| t == thread) {
            continue;
        }
        if let Ok(Some(line)) = store.group_roster_line(thread) {
            out.push((thread.to_string(), line));
        }
    }
    out
}

const ALIAS_PEER_CAP: usize = 12;

/// The `<aliases>` line for `self_id`: its own nickname marked as itself, then peers'.
pub(crate) fn alias_note(
    nicknames: &std::collections::HashMap<String, String>,
    self_id: &str,
) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(nick) = nicknames
        .get(self_id)
        .map(|n| n.trim())
        .filter(|n| !n.is_empty())
    {
        parts.push(format!(
            "\"{nick}\" is the user's nickname for you ({self_id}); a message that says {nick} means you, not another agent."
        ));
    }
    let mut peers: Vec<(&str, &str)> = nicknames
        .iter()
        .map(|(id, n)| (id.as_str(), n.trim()))
        .filter(|(id, n)| *id != self_id && !n.is_empty())
        .collect();
    peers.sort();
    if !peers.is_empty() {
        let list: Vec<String> = peers
            .iter()
            .take(ALIAS_PEER_CAP)
            .map(|(id, n)| format!("{n} = {id}"))
            .collect();
        parts.push(format!("Peer nicknames: {}.", list.join(", ")));
    }
    (!parts.is_empty()).then(|| parts.join(" "))
}

/// Prepend the current `<aliases>` for `self_id`, read now so renames reach a running desk.
pub(crate) fn with_aliases(store: &crate::store::Store, self_id: &str, envelope: String) -> String {
    let nicknames = store.agent_nicknames().unwrap_or_default();
    match alias_note(&nicknames, self_id) {
        Some(note) => crate::envelope::insert_first_child(
            &envelope,
            &format!("<aliases>{}</aliases>", crate::envelope::escape_text(&note)),
        ),
        None => envelope,
    }
}

const SHELL_APPROVAL_NOTE: &str = "A shell_approval line approves the one command in its allow_next_shell. Run it exactly as written, and only if the user already authorized that command; otherwise leave it to the user.";

/// One `<desk_events>` envelope for a batch, most pressing first, with one
/// `<roster>` line per group it touches so ownership survives compaction.
pub(crate) fn desk_events_envelope(
    events: &[crate::coordination::desk_inbox::DeskEvent],
    rosters: &[(String, String)],
) -> String {
    let mut envelope =
        crate::envelope::Envelope::new("desk_events").attr("count", events.len().to_string());
    if events.iter().any(awaits_user_reply) {
        envelope = envelope
            .child("note", USER_WAITING_NOTE)
            .child("reply_style", crate::prompts::CHAT_REPLY);
    }
    if events
        .iter()
        .any(|e| e.kind == "task_report" || e.payload["worker_suggestion"].as_bool() == Some(true))
    {
        envelope = envelope.child("note", crate::prompts::REPORT_REPLY);
    }
    for (thread, line) in rosters {
        envelope = envelope.child_with("roster", &[("group", thread.as_str())], line);
    }
    for e in events {
        let priority = e.priority.to_string();
        let mut attrs: Vec<(&str, &str)> = vec![
            ("id", e.id.as_str()),
            ("kind", e.kind.as_str()),
            ("priority", priority.as_str()),
        ];
        if e.is_mention {
            attrs.push(("mention", "yes"));
        }
        if crate::coordination::desk_inbox::is_fyi(e) {
            attrs.push(("fyi", "yes"));
        }
        if awaits_user_reply(e) {
            attrs.push(("user_waiting", "yes"));
        }
        if let Some(reply) = e.reply_thread.as_deref().or(e.thread_id.as_deref()) {
            attrs.push(("reply_thread", reply));
        }
        if let Some(deadline) = e.deadline_at.as_deref() {
            attrs.push(("deadline", deadline));
        }
        if let Some(route) = crate::coordination::desk_inbox::overflow_route(e) {
            attrs.push(("overflow", route));
        }
        let mut body = e.summary.clone();
        if e.kind == crate::coordination::desk_inbox::PLAN_FINDING {
            body.push_str("\nDecide if the plan should change. This is not a completion report. Only tell the requester in the original chat if it affects them or needs a decision.");
        }
        if e.kind == "loose_end_review" {
            let candidates = e
                .payload
                .get("candidates")
                .and_then(serde_json::Value::as_array)
                .cloned()
                .unwrap_or_default();
            if !candidates.is_empty() {
                let (older, recent): (Vec<_>, Vec<_>) =
                    candidates.into_iter().partition(|c| c["older"] == true);
                if !recent.is_empty() {
                    body.push_str("\nCandidates:");
                }
                let recent_count = recent.len();
                for (n, candidate) in recent.into_iter().chain(older).enumerate() {
                    if n == recent_count {
                        body.push_str("\nOlder than two days:");
                    }
                    let id = candidate
                        .get("id")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or_default();
                    let excerpt = candidate
                        .get("excerpt")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or_default();
                    body.push_str(&format!("\n- {id}: {excerpt}"));
                }
                body.push_str(&format!(
                    "\nAccept the ones worth keeping with loose.track {{\"review_id\":\"{}\",\"ids\":[...]}}. If none need tracking, use event.noop {{\"ids\":[\"{}\"]}}.",
                    e.id, e.id
                ));
            }
        }
        envelope = envelope.child_with("event", &attrs, &body);
        if e.payload["shell_approval"].is_object() {
            envelope = envelope.child_with(
                "shell_approval",
                &[("event", e.id.as_str())],
                shell_approval_call(&e.payload["shell_approval"]),
            );
        }
    }
    if events
        .iter()
        .any(|e| e.payload["shell_approval"].is_object())
    {
        envelope = envelope.child("note", SHELL_APPROVAL_NOTE);
    }
    envelope
        .child(
            "note",
            "Handle these in order via bash (`snippet tool <name> key=value`, `--list`). Pass re=<id> (comma-separated for several) on the call that handles an event and it is acked when the call succeeds; event.noop closes ones that need nothing, event.defer brings one back later; fyi events are already closed. An approval or question you do not ack reaches the user as an automatic notice.",
        )
        .render()
}

fn desk_mid_turn(d: &Shared, session_id: &str) -> bool {
    d.store
        .get_session_row(session_id)
        .ok()
        .flatten()
        .is_some_and(|row| row.status == "running")
}

/// Add only evidence-linked follow-ups to a claimed wake; opening a deadline never calls this.
fn with_early_followups(
    store: &crate::store::Store,
    desk: &str,
    events: &[crate::coordination::desk_inbox::DeskEvent],
    now: &str,
    envelope: String,
) -> String {
    // A task's reply alias is not a safe audience. Do not surface extra context
    // if the same turn is handling multiple threads.
    if events
        .first()
        .is_none_or(|first| events.iter().any(|e| e.thread_id != first.thread_id))
    {
        return envelope;
    }
    let mut hints = crate::envelope::Envelope::new("related_followups");
    let mut seen = std::collections::HashSet::new();
    let mut origin_thread = None;
    for event in events
        .iter()
        .filter(|e| {
            e.wake
                && e.attempts == 0
                && matches!(
                    e.kind.as_str(),
                    "dm" | "group" | "task_report" | crate::coordination::desk_inbox::PLAN_FINDING
                )
        })
        .take(8)
    {
        for hint in store
            .followups_for_desk_wake(desk, event, now)
            .unwrap_or_default()
        {
            if origin_thread
                .as_ref()
                .is_some_and(|t| t != &hint.origin_thread)
            {
                return envelope;
            }
            origin_thread = Some(hint.origin_thread.clone());
            if !seen.insert(hint.id.clone()) {
                continue;
            }
            hints = hints.child_with(
                "followup",
                &[
                    ("event", &event.id),
                    ("id", &hint.id),
                    ("version", &hint.version.to_string()),
                    ("deadline", &hint.deadline),
                    ("linked_task", hint.linked_task.as_deref().unwrap_or("")),
                ],
                &hint.title,
            );
            if seen.len() == 3 {
                break;
            }
        }
        if seen.len() == 3 {
            break;
        }
    }
    if seen.is_empty() {
        return envelope;
    }
    let hints = hints.child("note",
        "These are not additional events. If the new evidence advances the outcome, take the next authorized step. Close with loose.update only after verifying the result; a linked_task is still in progress, not a completion or review receipt. Keep approvals and required deliveries. Otherwise leave it and its deadline alone. No reminder post.");
    crate::envelope::insert_before_child(&envelope, "event", &hints.render())
}

/// A batch for a desk that is mid-turn waits for the turn to end, so what
/// arrives meanwhile lands as one next turn; a waiting user never waits, and
/// nothing waits past [`DESK_HOLD_MAX_SECS`].
fn hold_for_turn_end(
    mid_turn: bool,
    events: &[crate::coordination::desk_inbox::DeskEvent],
    now: &str,
) -> bool {
    if !mid_turn || events.iter().any(awaits_user_reply) {
        return false;
    }
    let Ok(now) = chrono::DateTime::parse_from_rfc3339(now) else {
        return false;
    };
    events
        .iter()
        .filter(|e| e.wake)
        .filter_map(|e| {
            chrono::DateTime::parse_from_rfc3339(e.deadline_at.as_deref().unwrap_or(&e.created_at))
                .ok()
        })
        .all(|due| (now - due).num_seconds() < DESK_HOLD_MAX_SECS)
}

pub(super) async fn present_desk_batches(d: &Shared, now: &str) {
    let due = match d.store.due_desk_batches(now) {
        Ok(due) => due,
        Err(error) => {
            eprintln!("[desk events] due query failed: {error}");
            return;
        }
    };
    for mut batch in due {
        // Presenting is this queue's receipt, so a sealed daemon leaves the batch due.
        let Some(_pass) = d.queue_pass().await else {
            return;
        };
        if super::routing_routes::is_desk_profile_limited(d, &batch.agent_id).await {
            continue;
        }
        // An absent desk keeps its blockers unseen, so they reach it when it is back.
        match super::coordination::owner_away(&d.store, &batch.agent_id) {
            Ok(None) => {}
            Ok(Some(_)) => batch.events.retain(|e| e.payload["blocker"].is_null()),
            Err(error) => {
                eprintln!("[desk events] status of {}: {error}", batch.agent_id);
                continue;
            }
        }
        if !batch.events.iter().any(|e| e.wake) {
            continue;
        }
        let mid_turn = desk_mid_turn(d, &crate::session::inbox_session_id(&batch.agent_id));
        let mut held_findings = Vec::new();
        if mid_turn {
            // A plan finding is not a steer or an urgent ask. Hold it even if
            // other events in this batch must go now or hit the normal hold cap.
            batch.events.retain(|e| {
                if e.kind == crate::coordination::desk_inbox::PLAN_FINDING {
                    held_findings.push(e.id.clone());
                    false
                } else {
                    true
                }
            });
            if !batch.events.iter().any(|e| e.wake) {
                continue;
            }
        }
        if hold_for_turn_end(mid_turn, &batch.events, now) {
            continue;
        }
        let batch = match d.store.claim_desk_batch(&batch, now) {
            Ok(batch) if !batch.events.is_empty() => batch,
            Ok(_) => continue,
            Err(error) => {
                eprintln!("[desk events] claim for {}: {error}", batch.agent_id);
                continue;
            }
        };
        let session = crate::session::inbox_session_id(&batch.agent_id);
        let delivered = async {
            ensure_agent_inbox(d, &batch.agent_id).await?;
            let Some((tx, _path, _stream)) = d.ensure_live(&session).await else {
                return Err(format!("session `{session}` could not be opened"));
            };
            drop(tx);
            let rosters = group_rosters(&d.store, &batch.events);
            let mut envelope = with_aliases(
                &d.store,
                &batch.agent_id,
                with_desk_dm_quotes(
                    &d.store,
                    &batch.events,
                    desk_events_envelope(&batch.events, &rosters),
                ),
            );
            let batch_ids: Vec<&str> = batch
                .events
                .iter()
                .map(|e| e.id.as_str())
                .chain(held_findings.iter().map(String::as_str))
                .collect();
            let (direction, context) = super::groups::desk_group_turn(&d.store, &batch.events);
            if let Some(context) = context {
                envelope =
                    crate::envelope::insert_before_child(&envelope, "event", &context.render());
            }
            if let Some(so_far) = chat_so_far(&d.store, &batch) {
                envelope = crate::envelope::insert_before_child(&envelope, "event", &so_far);
            }
            let now_state =
                crate::progress::desk_state_render_excluding(&d.store, &batch.agent_id, &batch_ids);
            envelope =
                with_early_followups(&d.store, &batch.agent_id, &batch.events, now, envelope);
            if !now_state.is_empty() {
                envelope = format!("{now_state}\n{envelope}");
            }
            let user_waiting = batch.events.iter().any(awaits_user_reply);
            deliver_by_urgency_with_direction(
                d,
                &session,
                envelope,
                &json!({}),
                user_waiting,
                direction,
            )
            .await
        }
        .await;
        if let Err(error) = &delivered {
            eprintln!(
                "[desk events] {} for {}: {error}",
                batch.events.len(),
                batch.agent_id
            );
            continue;
        }
        let ids: Vec<String> = batch.events.iter().map(|e| e.id.clone()).collect();
        if let Err(error) = d.store.mark_desk_events_presented(&ids, now) {
            eprintln!(
                "[desk events] mark presented for {}: {error}",
                batch.agent_id
            );
        }
        log_unread(d, &batch, now);
    }
}

/// Where the group stands, for a wake about one group. A wake that touches
/// several chats carries none of them; the check on each reply covers those.
fn chat_so_far(
    store: &crate::store::Store,
    batch: &crate::coordination::desk_inbox::DeskBatch,
) -> Option<String> {
    let mut places = batch.events.iter().map(|e| {
        let thread = e.thread_id.as_deref();
        e.reply_thread.as_deref().or(thread)
    });
    let thread = places.next()??;
    if !thread.starts_with("group:") || places.any(|other| other != Some(thread)) {
        return None;
    }
    let carried: String = batch.events.iter().map(|e| e.summary.as_str()).collect();
    let (lines, through) = store
        .chat_so_far(&batch.agent_id, thread, &carried)
        .inspect_err(|error| eprintln!("[desk events] chat so far: {error}"))
        .ok()??;
    let envelope = crate::envelope::Envelope::new("chat_so_far")
        .attr("thread_id", thread)
        .attr("through", through.to_string())
        .child("recent", lines);
    Some(envelope.render())
}

/// Counts behind the unread list at this steer, for measuring it. Never text.
fn log_unread(d: &Shared, batch: &crate::coordination::desk_inbox::DeskBatch, now: &str) {
    use crate::coordination::unread::UnreadMode;
    let tag = match d.store.unread_mode(&batch.agent_id) {
        Ok(UnreadMode::Off) => return,
        Ok(UnreadMode::Shadow) => "[unread shadow]",
        Ok(UnreadMode::On) => "[unread steer]",
        Err(error) => {
            eprintln!("[unread] mode for {}: {error}", batch.agent_id);
            return;
        }
    };
    let showing = batch
        .events
        .iter()
        .filter(|e| e.kind == "group")
        .map(|e| e.id.clone())
        .collect();
    let groups = match d.store.group_unread(&batch.agent_id, &showing) {
        Ok(groups) => groups,
        Err(error) => {
            eprintln!("{tag} {}: {error}", batch.agent_id);
            return;
        }
    };
    let secs = |at: &str| {
        let at = chrono::DateTime::parse_from_rfc3339(at).ok()?;
        let now = chrono::DateTime::parse_from_rfc3339(now).ok()?;
        Some((now - at).num_seconds().max(0))
    };
    let user_waiting = batch.events.iter().any(awaits_user_reply);
    for g in groups {
        eprintln!(
            "{tag} agent={} group={} unread={} from_user={} opened={} oldest_secs={} user_waiting={user_waiting}",
            batch.agent_id,
            g.thread_id,
            g.posts,
            g.from_user,
            g.opened,
            secs(&g.oldest_at).unwrap_or(-1),
        );
    }
}

const RESTART_SETTLE_SECS: u64 = 3;

/// What an interrupted session is told, or `None` if loading it was enough: its
/// lanes restart with it, and a saved question still waits for its answer.
fn resume_note(before: &crate::harness::HarnessState) -> Option<&'static str> {
    use crate::harness::{HarnessStatus, StatusWhy};
    if before.pending_question.is_some() {
        return None;
    }
    if before.status == HarnessStatus::WaitingForInput
        && matches!(before.why, Some(StatusWhy::Approval | StatusWhy::Vault))
    {
        return Some(
            "Snippet restarted while an approval was waiting. The request lapsed and the action did not run. If it is still needed, make the same call again so the user is asked again. Then carry on from where you left off.",
        );
    }
    if before.status.is_parked()
        && before.human_waiting.is_empty()
        && super::has_running_lane(before)
    {
        return None;
    }
    Some("Snippet restarted while this turn was running. Carry on from where you left off.")
}

/// After a restart, notify owning desks about interrupted agent-managed tasks,
/// and auto-resume every session (desk, agent-managed, or human-managed) that
/// was actively running at shutdown.
pub(crate) async fn restart_continuation(d: Shared) {
    tokio::time::sleep(std::time::Duration::from_secs(RESTART_SETTLE_SECS)).await;
    let _pass = d.next_queue_pass().await;
    let now_dt = chrono::Utc::now();
    let now = now_dt.to_rfc3339();
    let cutoff_dt = now_dt - chrono::Duration::minutes(5);
    let cutoff = cutoff_dt.to_rfc3339();
    let cutoff_unix = cutoff_dt.timestamp();

    let held = d.store.note_held_replies_cut_off().unwrap_or_else(|error| {
        eprintln!("[restart] held replies: {error}");
        Vec::new()
    });
    let mut resumed: std::collections::HashSet<String> = std::collections::HashSet::new();
    match d.store.restart_interrupted_resumable(&cutoff, cutoff_unix) {
        Ok(resumable) => {
            for session_id in resumable {
                let Some(before) = state_path_for_id(&session_id)
                    .and_then(|path| crate::session::read_session_meta(&path))
                else {
                    continue;
                };
                if session_id == crate::lead::SESSION_ID
                    && let Err(error) = super::lead::open_lead(&d, None).await
                {
                    eprintln!("[restart] Lead not reopened: {error}");
                    continue;
                }
                if let Some(agent_id) = session_id.strip_prefix("inbox-") {
                    if super::routing_routes::is_desk_profile_limited(&d, agent_id).await {
                        continue;
                    }
                    if ensure_agent_inbox(&d, agent_id).await.is_err() {
                        continue;
                    }
                }
                if d.ensure_live(&session_id).await.is_none() {
                    continue;
                }
                let Some(note) = resume_note(&before) else {
                    resumed.insert(session_id);
                    continue;
                };
                let resume_envelope = crate::envelope::Envelope::new("daemon_restart")
                    .child("note", note)
                    .render();
                // Left out of `resumed` on failure, so its desk hears it was interrupted.
                match d
                    .deliver(&session_id, LoopInput::UserMessage(resume_envelope))
                    .await
                {
                    Ok(_) => {
                        resumed.insert(session_id);
                    }
                    Err(error) => eprintln!("[restart] `{session_id}` not resumed: {error}"),
                }
            }
        }
        Err(error) => {
            eprintln!("[restart] resumable sessions query failed: {error}");
        }
    }

    // A resumed turn sends its own version, or leaves this for its end.
    for session in held.iter().filter(|id| !resumed.contains(*id)) {
        d.store
            .settle_held_replies(session, crate::coordination::catch_up::TurnEnd::CutOff);
    }

    if let Ok(hits) = d.store.restart_interrupted_sessions() {
        for hit in hits {
            let _ = d
                .store
                .settle_stale_relays_for_session(&hit.agent_id, &hit.session_id, &now);
            if resumed.contains(&hit.session_id) {
                continue;
            }
            if let Err(error) = d.store.enqueue_restart_interrupted(&hit, &now) {
                eprintln!(
                    "[restart] notify {} about {}: {error}",
                    hit.agent_id, hit.session_id
                );
            }
        }
    }
}

/// The approval a session is paused on: its event index and summary.
fn pending_approval(state: &crate::harness::HarnessState) -> Option<(usize, String)> {
    use crate::harness::HarnessEvent as E;
    if state.status != crate::harness::HarnessStatus::WaitingForInput {
        return None;
    }
    let index = crate::harness::pending_approval_index(&state.events)?;
    let E::ApprovalRequest {
        tool_name,
        summary,
        title,
        ..
    } = &state.events[index]
    else {
        return None;
    };
    let line = title.clone().unwrap_or_else(|| summary.clone());
    let line = crate::attachments::clip(&line, 200, "…");
    Some((index, format!("{tool_name}: {line}")))
}

/// Id and exact command of an ordinary shell approval a desk may answer.
fn shell_request(
    store: &crate::store::Store,
    session_id: &str,
    state: &crate::harness::HarnessState,
    index: usize,
) -> Option<serde_json::Value> {
    let crate::harness::HarnessEvent::ApprovalRequest {
        command: Some(command),
        ..
    } = state.events.get(index)?
    else {
        return None;
    };
    if command.chars().count() > crate::mission_tools::SHELL_APPROVAL_MAX_CHARS {
        return None;
    }
    let stamp = store
        .event_stamps(session_id, index, index + 1)
        .ok()?
        .pop()??;
    Some(json!({
        "session_id": session_id,
        "approval_id": format!("{index}:{stamp}"),
        "allow_next_shell": command,
    }))
}

/// The call that answers a shell approval, as one line a desk can run verbatim:
/// JSON escapes keep newlines, and leave nothing for XML or the shell to change.
fn shell_approval_call(args: &serde_json::Value) -> String {
    let mut json = args.to_string();
    for c in ['\'', '&', '<', '>'] {
        json = json.replace(c, &format!("\\u{:04x}", c as u32));
    }
    format!("snippet tool task.session '{json}'")
}

/// When an agent-managed session stops, tell the desk that manages it. The
/// session's `why` decides: a reported turn, a user interrupt, a restart, a
/// stale sweep or a usage limit (routing owns those) stays quiet; a question,
/// an approval, a failure or a turn that ended without a report does not.
pub(crate) fn stop_notifies(status: &str, why: Option<&crate::harness::StatusWhy>) -> bool {
    use crate::harness::StatusWhy as W;
    match status {
        "waiting_for_input" | "failed" => true,
        "idle" => matches!(why, None | Some(W::TurnEnd)),
        _ => false,
    }
}

/// Approvals reach the user directly and idle task holders by the stall sweep, so only these wake.
fn stop_wakes_desk(
    store: &crate::store::Store,
    session_id: &str,
    status: &str,
    desk_decides: bool,
    held: bool,
) -> bool {
    match status {
        "failed" => true,
        _ if desk_decides => true,
        "waiting_for_input" => !held,
        "idle" => store
            .tasks_worked_in(
                session_id,
                Some(&crate::coordination::TaskStatus::InProgress),
            )
            .map(|tasks| tasks.is_empty())
            .unwrap_or(true),
        _ => false,
    }
}

/// Give `desk` a session the user led. What it already waits on goes to the
/// desk, which never saw it stop.
pub(crate) fn take_over_session(
    store: &crate::store::Store,
    session_id: &str,
    desk: &str,
) -> Result<(), crate::store::StoreError> {
    let role = crate::session::role_str(crate::session::SessionRole::Standard);
    store.set_session_role(session_id, role, Some(desk))?;
    store.take_over_session(session_id)?;
    let Some(scalar) = store.load_session_scalar(session_id)? else {
        return Ok(());
    };
    let events = store.load_conversation_events(session_id)?;
    let Ok(state) = crate::harness::state_from_scalar(&scalar, Vec::new(), events) else {
        return Ok(());
    };
    if state.status == crate::harness::HarnessStatus::WaitingForInput {
        relay_question(store, session_id, &state);
        relay_stop(store, session_id, "waiting_for_input", &state);
    }
    Ok(())
}

pub(crate) fn relay_stop(
    store: &crate::store::Store,
    session_id: &str,
    status: &str,
    state: &crate::harness::HarnessState,
) {
    use crate::harness::HarnessEvent as E;
    if crate::lead::is_session_id(session_id) || crate::session::is_inbox_session_id(session_id) {
        return;
    }
    let Some(row) = store.get_session_row(session_id).ok().flatten() else {
        return;
    };
    if row.managed_by != "agent" {
        return;
    }
    let desk = crate::session::owner_agent_id_for(&row.id, row.agent_id.as_deref());
    let start = state
        .events
        .iter()
        .rposition(|e| matches!(e, E::UserInput { .. }))
        .unwrap_or(0);
    let last_said = state.events[start..].iter().rev().find_map(|e| match e {
        E::AssistantText { text, .. } if !text.trim().is_empty() => {
            let text = text.trim();
            Some(match text.char_indices().nth(600) {
                Some((cut, _)) => format!("{}…", &text[..cut]),
                None => text.to_string(),
            })
        }
        _ => None,
    });
    let question = state
        .pending_question
        .as_ref()
        .map(super::autonomy::question_text)
        .filter(|q| !q.trim().is_empty());
    let approval = pending_approval(state);
    let approval_pending = approval.is_some();
    if question.is_none() && approval.is_none() && !stop_notifies(status, state.why.as_ref()) {
        return;
    }
    let title = row
        .title
        .as_deref()
        .filter(|t| !t.trim().is_empty())
        .unwrap_or("untitled");
    let mut envelope = crate::envelope::Envelope::new("session_stopped")
        .attr("session", session_id)
        .attr("title", title)
        .attr("status", status);
    if let Some(why) = state
        .why
        .as_ref()
        .and_then(|w| serde_json::to_value(w).ok())
        .and_then(|v| v.get("kind").and_then(|k| k.as_str()).map(str::to_string))
    {
        envelope = envelope.attr("why", why);
    }
    if let Some(text) = last_said {
        envelope = envelope.child("last_said", text);
    }
    let mut desk_decides = false;
    let mut shell_approval = None;
    let mut note =
        format!("a session you manage stopped. message.send to session:{session_id} reaches it.");
    if let Some((index, summary)) = approval {
        envelope = envelope
            .child("approval", &summary)
            .attr("desk_may_answer", "no")
            .child("held_for_user", "approvals stay with the user");
        let replaced = matches!(
            state.events[..index].last(),
            Some(E::Decision { request, outcome, .. })
                if request == "approval" && outcome == "outdated"
        );
        {
            note.push_str(&format!(
                " {}Do not post prose telling them to approve it; the daemon posts it in chat after {} minutes if still pending.",
                if replaced {
                    "It replaced an earlier approval, which can no longer be answered; the user gets no new alert. "
                } else if crate::session::session_may_alert(store, session_id) {
                    "The user is alerted directly. "
                } else {
                    "The user's notification setting does not alert them for this session. "
                },
                DESK_FALLBACK_SECS / 60
            ));
        }
        shell_approval = shell_request(store, session_id, state, index);
        if crate::coordination::origin::managing_desk(store, session_id).is_some() {
            let mut extra = serde_json::Map::new();
            extra.insert("kind".into(), json!("notice"));
            extra.insert("system".into(), json!(true));
            schedule_desk_fallback(
                store,
                &desk,
                session_id,
                "approval",
                DESK_FALLBACK_SECS,
                format!("desk-approval:{session_id}:{index}"),
                index,
                format!("{title} is waiting on your approval: {summary}."),
                extra,
            );
        }
    }
    if let Some(text) = question.as_deref() {
        envelope = envelope.child("question", text);
        note.push_str(&format!(
            " The question is yours to settle and the user was {}alerted. The session stays paused until task.answer. If you need the user, ask them yourself with kind=question and link [{title}](session:{session_id}) in it, then pass their reply on with task.answer user_reply=<its event id>. After {} minutes still pending, the daemon posts the question to them unless you asked with that link.",
            if crate::coordination::origin::question_alerts_user(store, session_id) {
                "also "
            } else {
                "not "
            },
            QUESTION_FALLBACK_SECS / 60
        ));
        match state
            .pending_question
            .as_ref()
            .and_then(desk_answer_refusal)
        {
            None => {
                desk_decides = true;
                envelope = envelope.attr("desk_may_answer", "yes");
                note.push_str(" task.answer answers its question for the user.");
            }
            Some(reason) => {
                envelope = envelope
                    .attr("desk_may_answer", "no")
                    .child("held_for_user", reason);
            }
        }
    }
    let body = envelope.child("note", note).render();
    let key = format!("session-stopped:{session_id}:{}", state.events.len());
    let mut extra = serde_json::Map::new();
    extra.insert("kind".into(), json!("status"));
    extra.insert("auto".into(), json!("session_stopped"));
    if let Some(approval) = shell_approval {
        extra.insert("shell_approval".into(), approval);
    }
    extra.insert(
        "wake".into(),
        json!(stop_wakes_desk(
            store,
            session_id,
            status,
            desk_decides,
            approval_pending
        )),
    );
    if let Err(error) = store.send_direct_message_typed(
        ("session", session_id),
        ("agent", &desk),
        &body,
        &key,
        &chrono::Utc::now().to_rfc3339(),
        None,
        None,
        None,
        extra,
    ) {
        eprintln!("relay stop for {session_id}: {error}");
    }
}

/// The desk a session's pending question is relayed to.
fn question_desk(
    store: &crate::store::Store,
    session_id: &str,
    state: &crate::harness::HarnessState,
) -> Option<String> {
    turn_about_thread(&state.events)
        .as_deref()
        .and_then(agent_from_thread_id)
        .or_else(|| relay_agent_id(store, session_id))
}

const DESK_BLOCKED_TERMS: &[&str] = &[
    "vault",
    "secret",
    "password",
    "passphrase",
    "credential",
    "token",
    "api key",
    "private key",
    "ssh key",
    "permission",
    "grant",
    "approve",
    "approval",
    "authori",
    "sudo",
    "delete",
    "remove",
    "drop ",
    "wipe",
    "destroy",
    "rm -rf",
    "force push",
    "force-push",
    "--force",
    "reset --hard",
    "rewrite history",
    "deploy",
    "publish",
    "release",
    "merge",
    "production",
    "pay",
    "purchase",
    "irreversible",
    "cannot be undone",
];

/// Why a desk may not answer this pending question for the user, if it may not.
pub(crate) fn desk_answer_refusal(question: &serde_json::Value) -> Option<String> {
    let items = question
        .get("questions")
        .and_then(|q| q.as_array())
        .cloned()
        .unwrap_or_default();
    if items.is_empty() {
        return Some("the question has no readable items".into());
    }
    for q in &items {
        let kind = q
            .pointer("/answer_kind/kind")
            .and_then(|k| k.as_str())
            .unwrap_or("free_text");
        if !matches!(
            kind,
            "free_text" | "single_choice" | "multi_choice" | "yes_no"
        ) {
            return Some(format!("{kind} questions stay with the user"));
        }
    }
    let text = question.to_string().to_lowercase();
    DESK_BLOCKED_TERMS
        .iter()
        .find(|term| text.contains(*term))
        .map(|term| format!("it touches \"{}\", which stays with the user", term.trim()))
}

/// A desk answers a session's pending question on the user's behalf: only the
/// desk the question reached, never a blocked kind, always with an audit line in
/// the user's chat. Returns the session's question text.
pub(crate) fn desk_answer(
    store: &crate::store::Store,
    desk: &str,
    session_id: &str,
    answer: &str,
    user_reply: Option<&str>,
) -> Result<String, String> {
    let answer = answer.trim();
    if answer.is_empty() {
        return Err("answer must not be empty".into());
    }
    if crate::lead::is_session_id(session_id) || crate::session::is_inbox_session_id(session_id) {
        return Err("only work sessions can be answered this way".into());
    }
    let row = store
        .get_session_row(session_id)
        .ok()
        .flatten()
        .ok_or_else(|| format!("no session `{session_id}`"))?;
    let state = crate::session::state_path_for_id(session_id)
        .and_then(|path| crate::session::read_session_meta(&path))
        .ok_or_else(|| format!("no state for session `{session_id}`"))?;
    let question = state
        .pending_question
        .as_ref()
        .filter(|_| state.status == crate::harness::HarnessStatus::WaitingForInput)
        .ok_or_else(|| format!("session `{session_id}` isn't waiting on a question"))?;
    let forwarded_by_desk = turn_about_thread(&state.events)
        .as_deref()
        .and_then(agent_from_thread_id)
        .is_some_and(|a| a == desk);
    let managed_by_desk = row.managed_by == "agent"
        && crate::session::owner_agent_id_for(&row.id, row.agent_id.as_deref()) == desk;
    if !forwarded_by_desk && !managed_by_desk {
        return Err(format!(
            "session `{session_id}` is not yours to answer: the user leads it or another desk manages it"
        ));
    }
    let request = store
        .current_attention_request(session_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("session `{session_id}` isn't waiting on a question"))?;
    let (ordinal, asked_at) = request.id.split_once(':').unwrap_or((&request.id, ""));
    let quoted = user_reply
        .map(|id| user_reply_text(store, desk, id, asked_at))
        .transpose()?;
    if quoted.is_none()
        && let Some(reason) = desk_answer_refusal(question)
    {
        return Err(format!(
            "refused: {reason}. Ask the user, then pass their reply's event id as user_reply."
        ));
    }
    let relayed = match &quoted {
        Some(words) => format!("{answer}\n\nThe user's own words: {words}"),
        None => answer.to_string(),
    };
    crate::mission_autonomy::queue_answer_in(store, session_id, &relayed, desk)?;
    // The fallback stays armed in case the queued answer never lands.
    let _ = store.settle_desk_events_for_source(
        desk,
        &crate::coordination::origin::question_key(session_id, ordinal),
        "ack",
        &chrono::Utc::now().to_rfc3339(),
    );
    let question_text = super::autonomy::question_text(question);
    let name = relay_agent_name(store, desk, desk);
    let mut extra = serde_json::Map::new();
    extra.insert("system".into(), json!(true));
    extra.insert("kind".into(), json!("notice"));
    extra.insert("answered_by".into(), json!(desk));
    extra.insert("audit".into(), json!(true));
    if let Some(asked) = latest_question_event(store, session_id) {
        extra.insert("answer_to".into(), json!(asked.event_id));
    }
    let task = store.open_task_of_session(session_id).ok().flatten();
    post_to_human(
        store,
        desk,
        session_id,
        None,
        task.as_ref().map(|t| t.id.as_str()),
        &format!("desk-answer:{session_id}:{ordinal}"),
        &format!(
            "System audit: desk {name} answered on your behalf: {answer}\nQuestion: {question_text}"
        ),
        extra,
    );
    Ok(question_text)
}

/// The user's message a desk cites as the answer: theirs, after the question,
/// in the desk's own chat with them or a group it sits in.
fn user_reply_text(
    store: &crate::store::Store,
    desk: &str,
    event_id: &str,
    asked_at: &str,
) -> Result<String, String> {
    let event_id = event_id
        .trim()
        .trim_start_matches('[')
        .trim_start_matches("msg:")
        .trim_end_matches(']');
    let event = store
        .event_by_id(event_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("no message `{event_id}`"))?;
    let own_chat = crate::coordination::direct_thread_id(
        ("agent", desk),
        ("human", crate::coordination::LOCAL_HUMAN_ID),
    );
    let reachable = match event.event_type.as_str() {
        "direct_message.sent" => event.thread_id == own_chat,
        "group_message" => store
            .with_connection(|c| {
                c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM board_participants
                     WHERE thread_id=?1 AND actor_kind='agent' AND actor_id=?2)",
                    [event.thread_id.as_str(), desk],
                    |r| r.get(0),
                )
            })
            .map_err(|e| e.to_string())?,
        _ => false,
    };
    let time = |at: &str| chrono::DateTime::parse_from_rfc3339(at).ok();
    let after = time(&event.created_at)
        .zip(time(asked_at))
        .is_some_and(|(reply, asked)| reply >= asked);
    let words = event.payload["body"].as_str().unwrap_or_default().trim();
    if event.actor_kind != "human"
        || !reachable
        || !after
        || words.is_empty()
        || crate::coordination::unsend::is_unsent(&event.payload)
        || event.payload.get("reaction").is_some()
        || event.payload["system"] == true
    {
        return Err(format!(
            "`{event_id}` is not the user's reply to this question: cite a message they sent you after it was asked"
        ));
    }
    Ok(crate::attachments::clip(words, 2_000, "…"))
}

/// The newest relayed `ask_user` question for `session_id`, when its agent's
/// chat thread carries one.
pub(super) fn latest_question_event(
    store: &crate::store::Store,
    session_id: &str,
) -> Option<crate::coordination::types::CoordinationEvent> {
    let agent_id = relay_agent_id(store, session_id)?;
    let thread = crate::coordination::direct_thread_id(
        ("agent", agent_id.as_str()),
        ("human", crate::coordination::LOCAL_HUMAN_ID),
    );
    store
        .recent_direct_thread_events(&thread, 50)
        .ok()?
        .into_iter()
        .rev()
        .find(|event| {
            event.payload.get("auto").and_then(|v| v.as_str()) == Some("ask")
                && event
                    .payload
                    .get("question")
                    .and_then(|q| q.get("session"))
                    .and_then(|v| v.as_str())
                    == Some(session_id)
        })
}

/// The human's answer to a relayed question, posted back onto the agent's chat
/// thread. Keyed on the question event, so chat and session-screen answers of
/// the same question post once. Returns the saved event id.
pub(super) fn record_question_answer(
    store: &crate::store::Store,
    session_id: &str,
    question_event_id: &str,
    text: &str,
    answers: Option<&serde_json::Map<String, serde_json::Value>>,
) -> Option<String> {
    let agent_id = relay_agent_id(store, session_id)?;
    let mut extra = serde_json::Map::new();
    extra.insert("channel".into(), json!("chat"));
    extra.insert("auto".into(), json!("answer"));
    extra.insert("answer_to".into(), json!(question_event_id));
    if let Some(answers) = answers.filter(|a| !a.is_empty()) {
        extra.insert("answers".into(), json!(answers));
    }
    let key = format!("answer:{question_event_id}");
    let origin = session_id.starts_with("inbox-").then_some(session_id);
    let task = store.open_task_of_session(session_id).ok().flatten();
    let about_task = task.as_ref().map(|t| t.id.as_str());
    match store.send_direct_message_typed(
        ("human", crate::coordination::LOCAL_HUMAN_ID),
        ("agent", agent_id.as_str()),
        text,
        &key,
        &chrono::Utc::now().to_rfc3339(),
        origin,
        None,
        about_task,
        extra,
    ) {
        Ok(saved) => {
            // The session already took this as its answer; a queued delivery would wake the agent a second time.
            let now = chrono::Utc::now().to_rfc3339();
            let _ = store.mark_direct_delivered(&saved.event_id, "agent", &agent_id, &now);
            let _ = store.mark_direct_read_event(&saved.event_id, &now);
            crate::session::emit_device_event(json!({
                "kind": "coordination_event",
                "event": saved.clone(),
            }));
            Some(saved.event_id)
        }
        Err(error) => {
            eprintln!("record question answer for {session_id}: {error}");
            None
        }
    }
}

/// Shutdown notice for a session that was mid-turn or had a human waiting.
pub(crate) fn relay_restart(
    store: &crate::store::Store,
    session_id: &str,
    state: &crate::harness::HarnessState,
) {
    if state.human_waiting.is_empty() {
        return;
    }
    let (agent_id, name) = relay_identity(store, session_id);
    let text = format!("Snippet restarted while {name} was answering; it will pick this up.");
    let key = format!("restart-relay:{session_id}:{}", state.events.len());
    let origin = session_id.starts_with("inbox-").then_some(session_id);
    let mut extra = serde_json::Map::new();
    extra.insert("system".into(), json!(true));
    extra.insert("kind".into(), json!("notice"));
    post_to_human(
        store, &agent_id, session_id, origin, None, &key, &text, extra,
    );
}

/// Create (or re-bind) an agent's durable inbox session.
///
/// The row is written once; the sidecar is re-written every time because it is
/// what makes a resume come back as this agent rather than as a plain session.
pub(super) async fn ensure_agent_inbox(d: &Shared, agent_id: &str) -> Result<(), String> {
    let session_id = crate::session::inbox_session_id(agent_id);
    let path = state_path_for_id(&session_id)
        .ok_or_else(|| format!("invalid inbox session id `{session_id}`"))?;
    let agent = d
        .store
        .get_agent(agent_id)
        .map_err(|error| format!("look up agent `{agent_id}`: {error}"))?
        .ok_or_else(|| format!("unknown agent `{agent_id}`"))?;
    let home = crate::coordination::AgentHome::new(
        crate::coordination::agents_root(&d.lead_root),
        agent_id,
    )
    .map_err(|error| error.to_string())?;
    let identity = format!(
        "# {name}\n\nYou are {name}, a durable agent in this device's coordination \
         directory. Direct messages from the human and from peer agents arrive in this \
         inbox. Answer each one where it came from: the envelope's `reply_to` names that \
         session, and that is where the sender is reading, not this inbox. Your shell \
         is read-only: answer and look things up yourself, and start anything that changes \
         files, has side effects or takes long as a task in one of your work sessions.\n",
        name = agent.display_name,
    );
    home.ensure_layout(&identity)
        .map_err(|error| error.to_string())?;

    let sidecar = SessionSidecar {
        role: SessionRole::Standard,
        agent_id: Some(agent_id.to_string()),
    };
    if d.store.has_conversation(&session_id).unwrap_or(false) {
        write_session_sidecar(&path, &sidecar);
        return Ok(());
    }

    let state = HarnessState::blank(
        home.root().display().to_string(),
        Some(format!("{} inbox", agent.display_name)),
    );
    d.store
        .import_session(
            &session_id,
            &crate::config::workspace_key(home.root()),
            &state,
            &crate::conversations::SessionExtras::default(),
        )
        .map_err(|error| format!("create inbox session: {error}"))?;
    write_session_sidecar(&path, &sidecar);
    Ok(())
}

/// The canonical session id a stored delivery recipient names.
fn canonical_session_id(id: &str) -> Option<String> {
    let path = state_path_for_id(id)?;
    Some(crate::session::session_id_for_state_path(&path))
}

const COLLEAGUE_STEER_NOTE_PREFIX: &str = "steer: a colleague wrote while you were working; weigh it at your very next step and reply only if it needs one. ";
const STEER_NOTE_PREFIX: &str = "steer: the user wrote while you were working; let it shape your very next step and acknowledge it in one line. ";
const STOP_NOTE_PREFIX: &str =
    "stop: the user asked you to stop; report where you stopped and what is left, then wait.";

/// Whether a human message body asks the running session to stop right now.
pub(crate) fn is_stop_command(body: &str) -> bool {
    let trimmed = body
        .trim()
        .trim_end_matches(['.', '!', '…'])
        .trim()
        .to_lowercase();
    let words: Vec<&str> = trimmed.split_whitespace().collect();
    let normalized = words.join(" ");
    let command = normalized.strip_prefix("please ").unwrap_or(&normalized);
    matches!(
        command,
        "stop" | "stop now" | "stop that" | "hold on" | "wait" | "pause" | "cancel that" | "abort"
    ) || command.strip_prefix("stop ").is_some_and(|what| {
        let what = what
            .strip_prefix("the ")
            .or_else(|| what.strip_prefix("this "))
            .unwrap_or(what);
        let what = what.strip_prefix("current ").unwrap_or(what);
        matches!(
            what,
            "run"
                | "task"
                | "work"
                | "build"
                | "deploy"
                | "deployment"
                | "test"
                | "tests"
                | "command"
                | "session"
        )
    })
}

fn body_of(payload: &serde_json::Value, envelope: &str) -> String {
    if let Some(body) = payload.get("body").and_then(|v| v.as_str()) {
        return body.to_string();
    }
    crate::envelope::child(envelope, "body").unwrap_or_else(|| envelope.to_string())
}

fn prefix_envelope_note(envelope: String, prefix: &str) -> String {
    crate::envelope::prefix_child(&envelope, "note", prefix)
}

/// Hand a message to a session by its urgency and sender. Urgent ends the
/// current run, then delivers. Normal from the human steers a busy session (or
/// interrupts first on a stop command); normal from an agent queues while busy.
pub(super) fn session_busy(d: &Shared, session_id: &str) -> bool {
    d.store
        .get_session_row(session_id)
        .ok()
        .flatten()
        .map(|row| matches!(row.status.as_str(), "running" | "waiting_for_input"))
        .unwrap_or_else(|| {
            crate::session::state_path_for_id(session_id)
                .and_then(|path| crate::session::read_session_meta(&path))
                .is_some_and(|meta| {
                    matches!(
                        meta.status,
                        crate::harness::HarnessStatus::Running
                            | crate::harness::HarnessStatus::WaitingForInput
                    )
                })
        })
}

/// Hand an envelope to a session now: a steer when it is mid-run, so it can
/// change course or stop, otherwise a fresh turn.
pub(super) async fn deliver_steer(
    d: &Shared,
    session_id: &str,
    envelope: String,
) -> Result<(), String> {
    if !session_busy(d, session_id) {
        crate::session::wake_settled(session_id);
    }
    d.deliver(session_id, LoopInput::UserMessage(envelope))
        .await
        .map(drop)
}

pub(super) async fn deliver_by_urgency(
    d: &Shared,
    session_id: &str,
    envelope: String,
    payload: &serde_json::Value,
    from_human: bool,
) -> Result<(), String> {
    let direction = from_human
        .then(|| payload.get("body")?.as_str().map(str::to_owned))
        .flatten();
    deliver_by_urgency_with_direction(d, session_id, envelope, payload, from_human, direction).await
}

pub(super) async fn deliver_by_urgency_with_direction(
    d: &Shared,
    session_id: &str,
    envelope: String,
    payload: &serde_json::Value,
    from_human: bool,
    direction: Option<String>,
) -> Result<(), String> {
    let is_reaction = payload.get("reaction").is_some_and(|v| !v.is_null())
        || payload.get("kind").and_then(|v| v.as_str()) == Some("reaction");
    let from_human = from_human && !is_reaction;
    // Side metadata for summaries does not certify the entire envelope as a
    // human answer. Keep the existing urgency and decision routes unchanged.
    let input = |envelope| {
        let input = LoopInput::UserMessage(envelope);
        match direction {
            Some(body) if !is_reaction => input.with_compaction_direction(body),
            _ => input,
        }
    };
    let busy = session_busy(d, session_id);
    if is_reaction {
        if busy {
            let item = crate::harness::QueuedInput {
                id: uuid::Uuid::new_v4().to_string(),
                text: envelope,
                source: None,
            };
            d.deliver(session_id, LoopInput::Queue(item)).await?;
        }
        return Ok(());
    }
    match crate::coordination::typed::urgency_of(payload) {
        crate::coordination::typed::Urgency::Urgent => {
            if busy {
                d.deliver(session_id, LoopInput::Interrupt).await?;
            }
            d.deliver(session_id, input(envelope)).await?;
        }
        crate::coordination::typed::Urgency::Normal if busy && from_human => {
            if is_stop_command(&body_of(payload, &envelope)) {
                let envelope = prefix_envelope_note(envelope, STOP_NOTE_PREFIX);
                d.deliver(session_id, LoopInput::Interrupt).await?;
                d.deliver(session_id, input(envelope)).await?;
            } else {
                let envelope = prefix_envelope_note(envelope, STEER_NOTE_PREFIX);
                d.deliver(session_id, input(envelope)).await?;
            }
        }
        crate::coordination::typed::Urgency::Normal if busy => {
            let envelope = prefix_envelope_note(envelope, COLLEAGUE_STEER_NOTE_PREFIX);
            d.deliver(session_id, input(envelope)).await?;
        }
        crate::coordination::typed::Urgency::Normal => {
            crate::session::wake_settled(session_id);
            d.deliver(session_id, input(envelope)).await?;
        }
    }
    Ok(())
}

async fn deliver_direct(
    d: &Shared,
    pending: &crate::coordination::PendingDirectMessage,
) -> Result<(), String> {
    let event = &pending.event;
    // The session already took this answer as LoopInput::Answer.
    if event.payload.get("auto").and_then(|v| v.as_str()) == Some("answer") {
        return Ok(());
    }

    // A reply addressed to a SESSION comes back to where the question was asked.
    // Recorded as a NOTICE: it lands in the transcript and in the model's next
    // context, but the session's agent is NOT woken. Waking it would spend a turn
    // on a reply whose own envelope says not to act on it — and would start a
    // cold session just to hand it a notice.
    if pending.recipient_kind == "session" {
        // A session that no longer resolves cannot be retried into existence:
        // resolution is a pure lookup, so retrying every 500ms would only storm
        // the log. Report it once and let the delivery row be marked done.
        let Some(session_id) = canonical_session_id(pending.recipient_id.as_str()) else {
            if event.payload["notice"].as_str() == Some(crate::coordination::checklist_notice::TAG)
            {
                return Err(
                    "cannot resolve the assigned work session for its checklist change".into(),
                );
            }
            eprintln!(
                "[coordination] direct message {event_id} addressed to unknown session `{session}`",
                event_id = event.event_id,
                session = pending.recipient_id
            );
            return Ok(());
        };
        let body = event
            .payload
            .get("body")
            .and_then(|value| value.as_str())
            .unwrap_or_default();
        match event.payload.get("notice").and_then(|v| v.as_str()) {
            Some(crate::coordination::checklist_notice::TAG) => {
                let p = &event.payload;
                let task = p["notice_task"]
                    .as_str()
                    .ok_or("missing task for checklist change")?;
                let rev = p["notice_revision"]
                    .as_u64()
                    .ok_or("missing checklist revision")?;
                if !d
                    .store
                    .stage_checklist_notice(&session_id, &event.event_id, chrono::Utc::now())
                    .map_err(|e| e.to_string())?
                {
                    return Ok(());
                }
                let current = d.store.task_checklist(task).map_err(|e| e.to_string())?;
                let text = crate::coordination::checklist_notice::envelope(
                    task,
                    &event.event_id,
                    rev,
                    body,
                    &current.brief(),
                    p["checklist_stall_stamp"].is_string(),
                );
                let input = LoopInput::Queue(crate::harness::QueuedInput {
                    id: format!("checklist:{}", event.event_id),
                    text,
                    source: None,
                });
                d.deliver_guarded(
                    &session_id,
                    input,
                    Some(super::TaskDeliveryGuard {
                        task_id: task,
                        attempt: p["notice_attempt"].as_i64(),
                        brief: Some((&event.event_id, &pending.recipient_id)),
                    }),
                )
                .await?;
                // Persisted UserInput/Steer writes the receipt. If this process
                // dies before the recipient saves it, retry_at releases the row.
                return Ok(());
            }
            Some("task_brief") => {
                let Some(task_id) = event.payload.get("notice_task").and_then(|v| v.as_str())
                else {
                    return Ok(());
                };
                // An obsolete brief may be acknowledged, but a transient failure must
                // reach record_direct_delivery_failure rather than mark_direct_delivered.
                d.deliver_guarded(
                    &session_id,
                    LoopInput::UserMessage(body.to_string()),
                    Some(super::TaskDeliveryGuard {
                        task_id,
                        attempt: event.payload["notice_attempt"].as_i64(),
                        brief: Some((&event.event_id, &pending.recipient_id)),
                    }),
                )
                .await?;
                return Ok(());
            }
            Some(_) => {
                super::record_agent_message(d, &session_id, &event.actor_id, body, false).await;
                return Ok(());
            }
            None => {}
        }
        if crate::coordination::direct::is_removed_reaction(&event.payload) {
            return Ok(());
        }
        if event.payload.get("reaction").is_some() {
            let envelope = direct_message_envelope(event, &[]);
            if let Some(lane) = reply_lane(d, event, &session_id).as_deref()
                && crate::lanes::deliver_to_lane(&session_id, lane, envelope.clone())
            {
                return Ok(());
            }
            return deliver_by_urgency(d, &session_id, envelope, &event.payload, false).await;
        }
        if event
            .payload
            .get("about_task")
            .and_then(|v| v.as_str())
            .is_some()
            || event
                .payload
                .get("about_thread")
                .and_then(|v| v.as_str())
                .is_some_and(|s| s.trim().starts_with("direct:agent:"))
            || event.payload.get("forwarded_from").is_some()
        {
            let Some((tx, _path, _stream)) = d.ensure_live(&session_id).await else {
                return Err(format!("could not start session `{session_id}`"));
            };
            let history = prior_dm_history(&d.store, event);
            drop(tx);
            deliver_by_urgency(
                d,
                &session_id,
                with_aliases(
                    &d.store,
                    &session_owner(d, &session_id),
                    with_dm_quote(&d.store, event, direct_message_envelope(event, &history)),
                ),
                &event.payload,
                event.actor_kind == "human"
                    || event
                        .payload
                        .get("about_thread")
                        .and_then(|v| v.as_str())
                        .is_some_and(|s| s.trim().starts_with("direct:agent:")),
            )
            .await?;
            return Ok(());
        }
        let ask = asked_from_session(d, event, &session_id);
        let lane = ask.as_ref().and_then(origin_lane);
        if let Some(lane) = lane {
            let envelope = agent_reply_envelope(
                event,
                "this replies to a message you sent; use it for your work. No reply is needed unless you have a follow-up.",
                &body,
            );
            if crate::lanes::deliver_to_lane(
                &session_id,
                lane,
                with_dm_quote(&d.store, event, envelope),
            ) {
                return Ok(());
            }
        }
        if ask.is_some() {
            let note = match lane {
                Some(lane) => format!(
                    "this replies to a message your lane {lane} sent, and that lane has finished. Use it yourself, or pass it on with delegate.run (lane_id {lane}) if the lane should act on it."
                ),
                None => "this replies to a message this session sent. Use it for your work. No reply is needed unless you have a follow-up.".to_string(),
            };
            let envelope =
                with_dm_quote(&d.store, event, agent_reply_envelope(event, &note, &body));
            let source_via = if event.actor_kind == "human" {
                "desk"
            } else {
                "agent"
            };
            let source_by = if event.actor_kind == "human" {
                "human"
            } else {
                event.actor_id.as_str()
            };
            d.deliver(
                &session_id,
                if event.actor_kind == "human" && event.payload.get("reaction").is_none() {
                    LoopInput::UserMessage(envelope)
                        .with_human_direction(source_via, body.to_owned())
                } else {
                    LoopInput::UserMessage(envelope).with_source(source_by, source_via)
                },
            )
            .await?;
            return Ok(());
        }
        // By the session it came from, not the actor's name: agent `snippet`
        // must still reach a session called `snippet-service-…`.
        let from = event
            .payload
            .get("origin_session")
            .and_then(|v| v.as_str())
            .or((event.actor_kind == "session").then_some(event.actor_id.as_str()));
        let from_self = from.is_some_and(|from| {
            session_id.starts_with(from) || from.starts_with(session_id.as_str())
        });
        if !from_self && !crate::session::is_lane_session_id(&session_id) {
            let reply_to = if event.actor_kind == "agent" {
                event.actor_id.clone()
            } else {
                "human".to_string()
            };
            let envelope = with_aliases(
                &d.store,
                &session_owner(d, &session_id),
                with_dm_quote(
                    &d.store,
                    event,
                    session_message_envelope(
                        event,
                        Some(&reply_to),
                        "this was sent to this session directly; act on it or answer it with message.send to reply_to.",
                        &body,
                    ),
                ),
            );
            deliver_by_urgency(
                d,
                &session_id,
                envelope,
                &event.payload,
                event.actor_kind == "human",
            )
            .await?;
            return Ok(());
        }
        if crate::session::is_lane_session_id(&session_id)
            && let Some((parent, lane)) = session_id.rsplit_once("/lanes/")
        {
            let envelope = session_message_envelope(
                event,
                None,
                "sent to this lane while it runs; act on it now.",
                &body,
            );
            let reached = crate::lanes::deliver_to_lane(
                parent,
                lane,
                with_dm_quote(&d.store, event, envelope),
            );
            eprintln!(
                "[coordination] message to lane {lane} of {parent}: live mailbox reached = {reached}"
            );
            if reached {
                return Ok(());
            }
        }
        super::record_agent_message(d, &session_id, &event.actor_id, body, false).await;
        return Ok(());
    }

    if pending.recipient_kind != "agent" {
        return Ok(());
    }
    let agent_id = pending.recipient_id.as_str();
    if crate::coordination::direct::is_removed_reaction(&event.payload) {
        return Ok(());
    }
    let is_interrupt = event
        .payload
        .get("kind")
        .and_then(serde_json::Value::as_str)
        == Some("interrupt")
        || event
            .payload
            .get("urgency")
            .and_then(serde_json::Value::as_str)
            == Some("urgent");
    if agent_id != crate::lead::SESSION_ID && !is_interrupt {
        enqueue_direct_for_desk(&d.store, agent_id, event)?;
        return Ok(());
    }
    let session_id = recipient_session_id(agent_id);
    if agent_id != crate::lead::SESSION_ID
        && !d
            .sessions
            .lock()
            .await
            .get(&session_id)
            .is_some_and(|s| !s.join.is_finished())
    {
        ensure_agent_inbox(d, agent_id).await?;
    }
    let Some((tx, _path, _stream)) = d.ensure_live(&session_id).await else {
        return Err(format!("could not start inbox session `{session_id}`"));
    };
    if event.payload.get("reaction").is_some() {
        let envelope = direct_message_envelope(event, &[]);
        drop(tx);
        return deliver_by_urgency(d, &session_id, envelope, &event.payload, false).await;
    }
    // Exclude the message being delivered: the envelope carries it as `body`.
    let mut history = prior_dm_history(&d.store, event);
    if agent_id == crate::lead::SESSION_ID {
        // Lead's next turn shows these in its digest. If that can't be read, send no
        // history rather than show an update twice.
        match d.store.held_for_lead(&event.thread_id) {
            Ok(held) => history.retain(|prior| !held.contains(&prior.event_id)),
            Err(error) => {
                eprintln!("[coordination] held updates unread: {error}");
                history.clear();
            }
        }
    }
    let envelope = with_aliases(
        &d.store,
        agent_id,
        with_dm_quote(&d.store, event, direct_message_envelope(event, &history)),
    );
    drop(tx);
    // The user is talking to the agent: steer a running desk turn rather than
    // wait behind it, as an agent's reply already does.
    if event.actor_kind == "human" {
        let envelope = desk_open_tasks_envelope(&d.store, agent_id, envelope);
        deliver_by_urgency(d, &session_id, envelope, &event.payload, true).await
    } else if is_task_offer(&event.payload) {
        let envelope = desk_open_tasks_envelope(&d.store, agent_id, envelope);
        deliver_by_urgency(d, &session_id, envelope, &event.payload, false).await
    } else {
        deliver_by_urgency(d, &session_id, envelope, &event.payload, false).await
    }
}

fn prior_dm_history(
    store: &crate::store::Store,
    event: &crate::coordination::types::CoordinationEvent,
) -> Vec<crate::coordination::types::CoordinationEvent> {
    store
        .direct_thread_events_before(
            &event.thread_id,
            Some(event.sequence),
            DIRECT_HISTORY_ON_WAKE,
        )
        .unwrap_or_default()
}

fn enqueue_direct_for_desk(
    store: &crate::store::Store,
    agent_id: &str,
    event: &crate::coordination::types::CoordinationEvent,
) -> Result<(), String> {
    let body = event
        .payload
        .get("body")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    let auto = event
        .payload
        .get("auto")
        .and_then(serde_json::Value::as_str);
    // A held_for_user session_question already enqueued a relay desk event in
    // schedule_desk_fallback; skip duplicating it here.
    if auto == Some("session_question") && body.contains("<held_for_user>") {
        return Ok(());
    }
    let sender = match event.actor_kind.as_str() {
        "human" => "human".to_string(),
        "agent" => event.actor_id.clone(),
        "session" => format!("session:{}", event.actor_id),
        other => format!("{other}:{}", event.actor_id),
    };
    let reply_thread = match event.actor_kind.as_str() {
        "human" => "human".to_string(),
        "agent" => event.actor_id.clone(),
        "session" => format!("session:{}", event.actor_id),
        _ => event.thread_id.clone(),
    };
    // Attribution leads the sender's own words so row clipping cannot erase it;
    // marker-safe clipping can still preserve a forwarded attachment later in the row.
    let body = crate::attachments::model_audio(body);
    let text = match event.payload.get("forwarded_from") {
        Some(forwarded) => {
            let field = |k: &str| {
                forwarded
                    .get(k)
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
            };
            format!(
                "(forwarded from {}:{}, event {}) {body} {}",
                field("actor_kind"),
                field("actor_id"),
                field("event_id"),
                field("text"),
            )
        }
        None if private_worker_suggestion(event) => {
            format!("Private worker update (not delivered): {body}")
        }
        None => body.to_string(),
    };
    let mut awaits_reply = false;
    let (kind, priority, summary) = if let Some(reaction) = event
        .payload
        .get("reaction")
        .and_then(serde_json::Value::as_str)
    {
        (
            "dm",
            10,
            format!(
                "{sender} reacted :{reaction} [msg:{}] (acknowledgment only)",
                event.event_id
            ),
        )
    } else if is_task_offer(&event.payload) {
        (
            "task_offer",
            35,
            format!("{sender} [msg:{}]: {body}", event.event_id),
        )
    } else if auto.is_some() {
        let (k, p) = match auto {
            Some("session_question") => (
                "question",
                crate::coordination::desk_inbox::APPROVAL_PRIORITY,
            ),
            Some("session_approval") => (
                "approval",
                crate::coordination::desk_inbox::APPROVAL_PRIORITY,
            ),
            _ => ("session", 20),
        };
        (k, p, format!("{sender} [msg:{}]: {body}", event.event_id))
    } else {
        awaits_reply = event.actor_kind == "human";
        let prio = if awaits_reply { 30 } else { 15 };
        (
            "dm",
            prio,
            format!(
                "{sender} [msg:{}]{}: {text}",
                event.event_id,
                crate::items::desk_tag(&event.payload)
            ),
        )
    };
    let mut payload = serde_json::json!({
        "event_id": event.event_id,
        "from": format!("{}:{}", event.actor_kind, event.actor_id),
        "thread_id": event.thread_id,
    });
    // Always replace this per-message flag when a private DM row is coalesced.
    payload["worker_suggestion"] = serde_json::json!(private_worker_suggestion(event));
    payload["open_thread_owner"] = serde_json::json!(agent_id);
    if awaits_reply {
        payload["awaits_reply"] = serde_json::json!(true);
    }
    if let Some(reply_to) = event.payload.get("reply_to").and_then(|v| v.as_str()) {
        payload["reply_to"] = serde_json::json!(reply_to);
    }
    // The summary is clipped and flattened; an exact command has to survive both.
    if auto == Some("session_stopped") && event.payload["shell_approval"].is_object() {
        payload["shell_approval"] = event.payload["shell_approval"].clone();
    }
    payload["origin_message_id"] = serde_json::json!(event.event_id);
    payload["open_thread_eligible"] = serde_json::json!(
        event.actor_kind == "human"
            && event.payload.get("reaction").is_none_or(|r| r.is_null())
            && !crate::coordination::unsend::is_unsent(&event.payload)
    );
    let now = chrono::Utc::now().to_rfc3339();
    let desk_event = crate::coordination::desk_inbox::NewDeskEvent {
        agent_id: agent_id.to_string(),
        kind: kind.to_string(),
        thread_id: Some(event.thread_id.clone()),
        reply_thread: Some(reply_thread),
        source_ref: Some(event.event_id.clone()),
        priority,
        is_mention: false,
        summary,
        payload: Some(payload),
        deadline_at: None,
        wake: match auto {
            Some("session_stopped") => event
                .payload
                .get("wake")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(!body.contains("<held_for_user>")),
            _ => true,
        },
    };
    store
        .enqueue_desk_event(&desk_event, &now)
        .map(|_| ())
        .map_err(|e| format!("enqueue desk event for `{agent_id}`: {e}"))
}

fn is_task_offer(payload: &serde_json::Value) -> bool {
    payload
        .get("body")
        .and_then(|b| b.as_str())
        .is_some_and(|b| crate::envelope::is(b, "task_offer"))
}

fn desk_open_tasks_envelope(
    store: &crate::store::Store,
    agent_id: &str,
    envelope: String,
) -> String {
    let tasks = store.open_tasks_of_agent(agent_id, 12).unwrap_or_default();
    let task_sessions: std::collections::HashSet<String> =
        tasks.iter().map(|t| t.session_id.clone()).collect();
    let (mut running, mut assisting, mut offers) = (String::new(), String::new(), String::new());
    let mut sessions = String::new();
    for row in store.list_all_sessions().unwrap_or_default() {
        let owner = row
            .agent_id
            .as_deref()
            .unwrap_or(crate::coordination::SNIPPET_AGENT_ID);
        if owner != agent_id
            || matches!(row.kind.as_str(), "inbox" | "lead")
            || row.id.starts_with("inbox-")
            || task_sessions.contains(&row.id)
        {
            continue;
        }
        let state = if matches!(row.status.as_str(), "running" | "waiting_for_input") {
            row.status.clone()
        } else {
            let Some(minutes) = chrono::DateTime::parse_from_rfc3339(&row.updated_at)
                .ok()
                .map(|at| (chrono::Utc::now() - at.with_timezone(&chrono::Utc)).num_minutes())
                .filter(|m| (0..=10).contains(m))
            else {
                continue;
            };
            format!("{}, active {minutes}m ago", row.status)
        };
        let title: String = row
            .title
            .as_deref()
            .unwrap_or("untitled")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        sessions.push_str(&format!("  {state}  {title}  session:{}\n", row.id));
    }
    for task in tasks {
        let title: String = task.title.split_whitespace().collect::<Vec<_>>().join(" ");
        let line = format!(
            "  {}  {}  {}  session:{}\n",
            task.id,
            task.status.as_str(),
            title,
            task.session_id
        );
        let offered = store
            .list_task_agents(&task.id)
            .unwrap_or_default()
            .iter()
            .any(|m| m.agent_id == agent_id && m.removed_at.is_none() && m.status == "offered");
        let human = store
            .session_managed_by(&task.session_id)
            .ok()
            .flatten()
            .is_some_and(|m| m == "human");
        let section = if offered {
            &mut offers
        } else if human {
            &mut assisting
        } else {
            &mut running
        };
        section.push_str(&line);
    }
    let mut tasks_block = String::new();
    for (label, body) in [
        ("running (you lead)", running),
        ("assisting (the user leads)", assisting),
        ("offers", offers),
        (
            "sessions as you, no task (working or active in the last 10m)",
            sessions,
        ),
    ] {
        if !body.is_empty() {
            tasks_block.push_str(&format!("{label}:\n{body}"));
        }
    }
    if tasks_block.is_empty() {
        tasks_block = "no open tasks or working sessions".to_string();
    }
    let envelope = crate::envelope::prefix_child(
        &envelope,
        "note",
        "forward with message.send to task:<id> and forward: <event_id> when it is about running work.",
    );
    let now = format!(
        "<now>\n{}\n</now>",
        crate::envelope::escape_text(tasks_block.trim_end())
    );
    crate::envelope::insert_before_child(&envelope, "body", &now)
}

fn session_owner(d: &crate::serve::Daemon, session_id: &str) -> String {
    let row_agent = d
        .store
        .get_session_row(session_id)
        .ok()
        .flatten()
        .and_then(|row| row.agent_id);
    crate::session::owner_agent_id_for(session_id, row_agent.as_deref())
}

fn agent_reply_envelope(
    event: &crate::coordination::types::CoordinationEvent,
    note: &str,
    body: &str,
) -> String {
    crate::envelope::Envelope::new("agent_reply")
        .attr("from", format!("{}:{}", event.actor_kind, event.actor_id))
        .attr("thread_id", &event.thread_id)
        .child("note", note)
        .child("body", body)
        .render()
}

fn session_message_envelope(
    event: &crate::coordination::types::CoordinationEvent,
    reply_to: Option<&str>,
    note: &str,
    body: &str,
) -> String {
    let envelope = crate::envelope::Envelope::new("direct_message")
        .attr("event_id", &event.event_id)
        .attr("thread_id", &event.thread_id)
        .attr("from", format!("{}:{}", event.actor_kind, event.actor_id))
        .attr_opt("reply_to", reply_to)
        .attr_opt("reply_to_message", event.payload["reply_to"].as_str());
    crate::coordination::typed::envelope_attrs(envelope, &event.payload)
        .child("note", note)
        .child("body", body)
        .render()
}

fn origin_lane(event: &crate::coordination::types::CoordinationEvent) -> Option<&str> {
    event.payload["origin_lane"]
        .as_str()
        .filter(|lane| !lane.trim().is_empty())
}

fn reply_lane(
    d: &crate::serve::Daemon,
    event: &crate::coordination::types::CoordinationEvent,
    session_id: &str,
) -> Option<String> {
    origin_lane(&asked_from_session(d, event, session_id)?).map(str::to_string)
}

fn exact_session_reply_target(
    event: &crate::coordination::types::CoordinationEvent,
    target: &crate::coordination::types::CoordinationEvent,
    session_id: &str,
) -> bool {
    let replier = crate::coordination::actor_ref(&event.actor_kind, &event.actor_id);
    // Sequences are comparable only within the same thread.
    (if event.thread_id == target.thread_id {
        target.sequence < event.sequence
    } else {
        matches!(
            (
                chrono::DateTime::parse_from_rfc3339(&target.created_at),
                chrono::DateTime::parse_from_rfc3339(&event.created_at),
            ),
            (Ok(asked), Ok(replied)) if asked <= replied
        )
    }) && crate::coordination::direct::is_session_reply_target(target, session_id, &replier)
}

/// An exact quote routes to its own session/lane. Fall back only when there is
/// one outstanding question; ambiguity or an invalid quote stays with the parent.
fn asked_from_session(
    d: &crate::serve::Daemon,
    event: &crate::coordination::types::CoordinationEvent,
    session_id: &str,
) -> Option<crate::coordination::types::CoordinationEvent> {
    if let Some(reply_to) = event.payload["reply_to"].as_str() {
        return d
            .store
            .event_by_id(reply_to)
            .ok()
            .flatten()
            .filter(|target| exact_session_reply_target(event, target, session_id));
    }
    if event.payload["unmatched_session_quote"].as_bool() == Some(true)
        || !matches!(event.payload["kind"].as_str(), None | Some("result"))
    {
        return None;
    }
    let replier = crate::coordination::actor_ref(&event.actor_kind, &event.actor_id);
    d.store
        .unique_open_session_ask(session_id, &replier, &event.created_at)
        .ok()
        .flatten()
}

/// Deliver every accepted-but-undelivered direct message.
///
/// The same shape as the assignment dispatcher: read the pending set, hand each
/// one over, and record the outcome durably. A failure is counted rather than
/// swallowed, so a permanently undeliverable message is visible instead of being
/// retried in silence forever.
pub(super) async fn direct_dispatch_loop(d: Shared) {
    loop {
        let now = chrono::Utc::now().to_rfc3339();
        match d.store.list_pending_direct_deliveries(DELIVER_BATCH, &now) {
            Ok(pending) => {
                for message in pending {
                    let Some(_pass) = d.queue_pass().await else {
                        break;
                    };
                    let at = chrono::Utc::now().to_rfc3339();
                    match deliver_direct(&d, &message).await {
                        Ok(())
                            if message.recipient_kind == "session"
                                && message.event.payload["notice"].as_str()
                                    == Some(crate::coordination::checklist_notice::TAG) =>
                        {
                            ()
                        }
                        Ok(()) => {
                            if d.store
                                .mark_direct_delivered(
                                    &message.event.event_id,
                                    &message.recipient_kind,
                                    &message.recipient_id,
                                    &at,
                                )
                                .is_ok()
                            {
                                crate::session::emit_device_event(json!({
                                    "kind": "coordination_event",
                                    "event": {
                                        "event_type": "direct_message.delivered",
                                        "event_id": message.event.event_id,
                                        "thread_id": message.event.thread_id,
                                    },
                                }));
                            }
                        }
                        Err(error) => {
                            eprintln!("[coordination] direct message not delivered: {error}");
                            let _ = d.store.record_direct_delivery_failure(
                                &message.event.event_id,
                                &message.recipient_kind,
                                &message.recipient_id,
                                &error,
                                chrono::Utc::now(),
                            );
                        }
                    }
                }
            }
            Err(error) => {
                eprintln!("[coordination] could not list pending direct messages: {error}");
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
}

#[derive(Deserialize, serde::Serialize)]
pub(super) struct DirectSendReq {
    /// `human` or `agent`. A session may only send as itself, so an agent sender
    /// is validated against the directory and the human sender id is fixed.
    from_kind: String,
    from_id: String,
    /// `agent`, `human`, or `session`. A `session` recipient is how a reply goes
    /// back to the chat that asked the question.
    to_kind: String,
    to_id: String,
    #[serde(default)]
    body: String,
    /// The session this message was asked FROM, when it came from one. Recorded
    /// on the event so the exchange is traceable.
    #[serde(default)]
    origin_session: Option<String>,
    #[serde(default)]
    idempotency_key: String,
    #[serde(default)]
    reply_to: Option<String>,
    #[serde(default)]
    reaction: Option<String>,
    #[serde(default)]
    remove: bool,
    #[serde(default)]
    kind: Option<String>,
    /// Files the way older apps send them. Only refused, never read.
    #[serde(default, skip_serializing)]
    attachments: serde_json::Value,
    #[serde(default)]
    meta: Vec<crate::items::Input>,
}

/// POST /coordination/direct/messages — send one direct message.
///
/// Answers 202 rather than 200: the message is durably accepted, and the
/// recipient is woken by the delivery loop, not by this request.
pub(super) async fn direct_send_message(
    State(d): State<Shared>,
    Json(mut req): Json<DirectSendReq>,
) -> Response {
    let reaction = req.reaction.is_some();
    if let Err(refused) = super::check_items(&req.body, &mut req.meta, reaction) {
        return refused;
    }
    let from = (req.from_kind.trim(), req.from_id.trim());
    let to = (req.to_kind.trim(), req.to_id.trim());
    if from.1.is_empty() || to.1.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "from_id and to_id are required");
    }
    let key = if req.idempotency_key.trim().is_empty() {
        uuid::Uuid::new_v4().to_string()
    } else {
        req.idempotency_key.trim().to_string()
    };
    use sha2::{Digest, Sha256};
    let fingerprint = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&req).expect("a send request serializes"))
    );
    let replay = |saved: crate::coordination::types::CoordinationEvent| {
        let changed = !super::repeats(&saved.payload, &fingerprint, &req.body, &req.attachments);
        if saved.actor_kind != from.0 || saved.event_type != "direct_message.sent" || changed {
            return super::idempotency_conflict();
        }
        (StatusCode::ACCEPTED, Json(saved)).into_response()
    };
    let thread = crate::coordination::direct::direct_thread_id(from, to);
    match d.store.message_for_key(&thread, from.1, &key) {
        Ok(Some(saved)) => return replay(saved),
        Ok(None) => {}
        Err(error) => {
            return api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("look up send: {error}"),
            );
        }
    }
    let (reply_to, reaction) = match crate::coordination::typed::parse_reply_and_reaction(
        req.reply_to.as_deref(),
        req.reaction.as_deref(),
    ) {
        Ok(parsed) => parsed,
        Err(error) => return api_error(StatusCode::BAD_REQUEST, error),
    };
    let mut extra = serde_json::Map::new();
    if let Some(reaction_name) = reaction.as_ref() {
        if let Some(k) = req.kind.as_deref().map(str::trim).filter(|k| !k.is_empty())
            && k != "reaction"
        {
            return api_error(StatusCode::BAD_REQUEST, "reaction kind must be reaction");
        }
        crate::coordination::typed::apply_reply_and_reaction(
            &mut extra,
            reply_to.as_deref(),
            Some(reaction_name.as_str()),
        );
        if req.remove {
            extra.insert("removed".into(), json!(true));
        }
    } else {
        if req.remove {
            return api_error(StatusCode::BAD_REQUEST, "remove needs a reaction");
        }
        if let Some(k) = req.kind.as_deref().map(str::trim).filter(|k| !k.is_empty()) {
            let (parsed_kind, _) = match crate::coordination::typed::parse(Some(k), None) {
                Ok(parsed) => parsed,
                Err(error) => return api_error(StatusCode::BAD_REQUEST, error),
            };
            if let Some(kind_str) = parsed_kind {
                extra.insert("kind".into(), json!(kind_str));
            }
        }
        crate::coordination::typed::apply_reply_and_reaction(&mut extra, reply_to.as_deref(), None);
    }
    // A caller may not send as just any identity. The local human is the only
    // human; an agent sender must be a real directory entry. This is what stops
    // the API from impersonating another agent.
    match from.0 {
        "human" => {
            if from.1 != crate::coordination::LOCAL_HUMAN_ID {
                return api_error(StatusCode::FORBIDDEN, "unknown human sender");
            }
        }
        "agent" => match d.store.get_agent(from.1) {
            Ok(Some(_)) => {}
            Ok(None) => {
                return api_error(StatusCode::NOT_FOUND, "unknown sender agent");
            }
            Err(error) => {
                return api_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("look up sender: {error}"),
                );
            }
        },
        _ => return api_error(StatusCode::BAD_REQUEST, "from_kind must be human or agent"),
    }
    if to.0 != "agent" && to.0 != "human" && to.0 != "session" {
        return api_error(
            StatusCode::BAD_REQUEST,
            "to_kind must be agent, human, or session",
        );
    }
    // A human recipient is the local operator — the only human this device knows.
    // An agent replying to the person who messaged it is the same direct-message
    // path, just the other direction, so it needs no separate endpoint.
    match to.0 {
        "human" => {
            if to.1 != crate::coordination::LOCAL_HUMAN_ID {
                return api_error(StatusCode::NOT_FOUND, "unknown human recipient");
            }
        }
        // A SESSION recipient puts the message back where the question was asked,
        // so a dispatch from inside a chat is answerable in that chat.
        "session" => {
            if crate::session::state_path_for_id(to.1).is_none()
                || crate::session::read_session_meta(
                    &crate::session::state_path_for_id(to.1).expect("checked above"),
                )
                .is_none()
            {
                return api_error(StatusCode::NOT_FOUND, "unknown recipient session");
            }
        }
        _ => match d.store.get_agent(to.1) {
            Ok(Some(_)) => {}
            Ok(None) => return api_error(StatusCode::NOT_FOUND, "unknown recipient agent"),
            Err(error) => {
                return api_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("look up recipient: {error}"),
                );
            }
        },
    }

    let has_items = !req.meta.is_empty();
    let meta = std::mem::take(&mut req.meta);
    let (body, meta) = match super::prepare_body(&d, from, &req.body, &req.attachments, meta).await
    {
        Ok(prepared) => prepared,
        Err(refused) => return refused,
    };
    if let Some(meta) = meta {
        extra.insert("meta".into(), meta);
    }
    if body.is_empty() && reaction.is_none() && !has_items {
        return api_error(StatusCode::BAD_REQUEST, "body is required");
    }
    let now = chrono::Utc::now().to_rfc3339();
    // The session a message was ASKED FROM, when the caller names one. Recorded
    // so the exchange is traceable and a reply knows where to go.
    let origin = req
        .origin_session
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let prepared_body = if reaction.is_some() {
        String::new()
    } else {
        match super::transcribe::prepare_message(&d, body).await {
            Ok(t) => t,
            Err(error) => return api_error(StatusCode::BAD_REQUEST, error),
        }
    };
    if to.0 == "human" {
        extra.insert("channel".into(), json!("chat"));
        if from.0 == "agent" && reaction.is_none() && from.1 != crate::lead::SESSION_ID {
            crate::coordination::reach::apply_outbound_human(
                &d.store,
                from.1,
                &prepared_body,
                &mut extra,
            );
        }
    }
    extra.insert("request_fingerprint".into(), json!(fingerprint));
    match d.store.send_direct_with_payload(
        from,
        to,
        &prepared_body,
        &key,
        &now,
        origin,
        None,
        None,
        extra, None) {
        Ok((saved, false)) => replay(saved),
        Ok((saved, true)) => {
            let _ = d.coordination_events.send(saved.clone());
            crate::session::emit_device_event(serde_json::json!({
                "kind": "coordination_event",
                "event": saved.clone(),
            }));
            // Record what this session SENT, so a later reply has something to
            // attach to. Without it the answer would appear with no question
            // before it and the model could not tell what was asked.
            if let Some(origin) = origin
                && reaction.is_none()
            {
                super::record_agent_message(&d, origin, to.1, &prepared_body, true).await;
            }
            (StatusCode::ACCEPTED, Json(saved)).into_response()
        }
        Err(crate::store::StoreError::Refused(refusal)) => (
            StatusCode::CONFLICT,
            Json(json!({"error": refusal.code, "message": refusal.message})),
        )
            .into_response(),
        Err(error) => api_error(
            StatusCode::CONFLICT,
            format!("send direct message: {error}"),
        ),
    }
}

#[derive(Deserialize)]
pub(super) struct DirectActorQuery {
    actor_kind: String,
    actor_id: String,
}

/// GET /coordination/direct/threads?actor_kind=&actor_id= — one participant's
/// conversations, with unread counts.
pub(super) async fn direct_list_threads(
    State(d): State<Shared>,
    Query(q): Query<DirectActorQuery>,
) -> Response {
    match d.store.list_direct_threads(&q.actor_kind, &q.actor_id) {
        Ok(threads) => Json(threads).into_response(),
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("list direct threads: {error}"),
        ),
    }
}

#[derive(Deserialize)]
pub(super) struct DirectMessagesQuery {
    actor_kind: String,
    actor_id: String,
    peer_kind: String,
    peer_id: String,
    #[serde(default)]
    after_sequence: u64,
    #[serde(default)]
    before_sequence: Option<u64>,
    #[serde(default)]
    latest: bool,
    #[serde(default = "default_direct_limit")]
    limit: u32,
}
fn default_direct_limit() -> u32 {
    50
}

/// GET /coordination/direct/messages — one page of the conversation between two
/// participants, oldest first. The thread is derived from the pair, so a client
/// never needs to know or remember a thread id. `latest` reads the newest page
/// and `before_sequence` the page before it.
pub(super) async fn direct_list_messages(
    State(d): State<Shared>,
    Query(q): Query<DirectMessagesQuery>,
) -> Response {
    let from = (q.actor_kind.as_str(), q.actor_id.as_str());
    let to = (q.peer_kind.as_str(), q.peer_id.as_str());
    let thread_id = crate::coordination::direct_thread_id(from, to);
    let limit = q.limit.clamp(1, 200);
    let page = if q.latest || q.before_sequence.is_some() {
        d.store
            .direct_thread_events_before(&thread_id, q.before_sequence, limit)
    } else {
        d.store
            .direct_thread_events(&thread_id, q.after_sequence, limit)
    };
    match page {
        Ok(mut events) => {
            d.store.attach_desk_decisions(&mut events);
            let event_ids: Vec<String> =
                events.iter().map(|event| event.event_id.clone()).collect();
            let deliveries = match d.store.direct_deliveries(&event_ids) {
                Ok(deliveries) => deliveries
                    .into_iter()
                    .map(|(event_id, (delivered_at, read_at))| {
                        (
                            event_id,
                            json!({"delivered_at": delivered_at, "read_at": read_at}),
                        )
                    })
                    .collect::<serde_json::Map<String, serde_json::Value>>(),
                Err(error) => {
                    return api_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("read direct deliveries: {error}"),
                    );
                }
            };
            Json(json!({
                "thread_id": thread_id,
                "events": events,
                "deliveries": deliveries,
                "read_through_supported": true,
            }))
            .into_response()
        }
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("read direct messages: {error}"),
        ),
    }
}

#[derive(Deserialize, Default)]
pub(super) struct UnsendReq {
    #[serde(default)]
    thread_id: Option<String>,
}

/// POST /coordination/messages/:event_id/unsend {thread_id?} — the user
/// unsends a group post or direct message within 30 minutes of posting. The
/// event keeps its id and sequence with its content redacted; clients get a
/// silent `message_unsent` frame. Errors carry `code`.
pub(super) async fn unsend_message(
    axum::extract::Path(event_id): axum::extract::Path<String>,
    State(d): State<Shared>,
    body: Option<Json<UnsendReq>>,
) -> Response {
    use crate::coordination::unsend::UnsendError;
    let req = body.map(|Json(r)| r).unwrap_or_default();
    let thread = req
        .thread_id
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty());
    let now = chrono::Utc::now().to_rfc3339();
    match d.store.unsend_message(
        &event_id,
        thread,
        ("human", crate::coordination::LOCAL_HUMAN_ID),
        &now,
    ) {
        Ok(unsent) => {
            crate::coordination::unsend::announce(&unsent);
            Json(json!({
                "event": unsent.event,
                "revoked_notifications": unsent.revoked_notifications,
            }))
            .into_response()
        }
        Err(error) => {
            let status = match &error {
                UnsendError::NotFound(_) => StatusCode::NOT_FOUND,
                UnsendError::WrongThread { .. } | UnsendError::NotUnsendable(..) => {
                    StatusCode::BAD_REQUEST
                }
                UnsendError::NotAllowed => StatusCode::FORBIDDEN,
                UnsendError::AlreadyUnsent(_)
                | UnsendError::Expired(_)
                | UnsendError::SettledRequest(_) => StatusCode::CONFLICT,
                UnsendError::Store(_) => StatusCode::INTERNAL_SERVER_ERROR,
            };
            (
                status,
                Json(json!({"error": error.to_string(), "code": error.code()})),
            )
                .into_response()
        }
    }
}

#[derive(Deserialize)]
pub(super) struct DirectReadReq {
    actor_kind: String,
    actor_id: String,
    peer_kind: String,
    peer_id: String,
}

/// POST /coordination/direct/read — legacy whole-thread acknowledgement.
pub(super) async fn direct_mark_read(
    State(d): State<Shared>,
    Json(req): Json<DirectReadReq>,
) -> Response {
    acknowledge_direct(&d, req, None)
}

#[derive(Deserialize)]
pub(super) struct DirectReadThroughReq {
    #[serde(flatten)]
    reader: DirectReadReq,
    through_sequence: u64,
    through_event_id: String,
}

/// A separate route: old daemons must fail closed, not ignore cursor fields
/// on their legacy whole-thread read route.
pub(super) async fn direct_mark_read_through(
    State(d): State<Shared>,
    Json(req): Json<DirectReadThroughReq>,
) -> Response {
    acknowledge_direct(
        &d,
        req.reader,
        Some((req.through_sequence, &req.through_event_id)),
    )
}

fn acknowledge_direct(d: &Shared, req: DirectReadReq, boundary: Option<(u64, &str)>) -> Response {
    let thread_id = crate::coordination::direct_thread_id(
        (req.actor_kind.as_str(), req.actor_id.as_str()),
        (req.peer_kind.as_str(), req.peer_id.as_str()),
    );
    let at = chrono::Utc::now().to_rfc3339();
    let result = match boundary {
        None => d
            .store
            .mark_direct_read(&req.actor_kind, &req.actor_id, &thread_id, &at),
        Some((sequence, event_id)) => d.store.mark_direct_read_through(
            &req.actor_kind,
            &req.actor_id,
            &thread_id,
            sequence,
            event_id,
            &at,
        ),
    };
    match result {
        Ok(()) => Json(json!({"thread_id": thread_id, "read_at": at})).into_response(),
        Err(crate::store::StoreError::InvalidInput(message)) => {
            api_error(StatusCode::BAD_REQUEST, message)
        }
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("mark read: {error}"),
        ),
    }
}

#[derive(Deserialize)]
pub(super) struct DirectAnswerReq {
    session: String,
    question_event_id: String,
    text: String,
    /// Per-question answers, keyed by question id or index.
    #[serde(default)]
    answers: serde_json::Map<String, serde_json::Value>,
}

/// POST /coordination/direct/answer — answer a relayed `ask_user` question from
/// the agent's chat. The session gets `LoopInput::Answer` exactly as the
/// session-screen path delivers it, and the exchange lands on the chat thread.
pub(super) async fn direct_answer(
    State(d): State<Shared>,
    Json(req): Json<DirectAnswerReq>,
) -> Response {
    let session = req.session.trim();
    if session.is_empty() || req.question_event_id.trim().is_empty() || req.text.trim().is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "session, question_event_id and text are required",
        );
    }
    let waiting = d
        .store
        .get_session_row(session)
        .ok()
        .flatten()
        .is_some_and(|row| row.status == "waiting_for_input")
        && d.store
            .load_session_scalar(session)
            .ok()
            .flatten()
            .and_then(|scalar| serde_json::from_str::<serde_json::Value>(&scalar).ok())
            .is_some_and(|state| state.get("pending_question").is_some_and(|q| !q.is_null()));
    if !waiting {
        return api_error(
            StatusCode::CONFLICT,
            "no question is waiting in that session",
        );
    }
    if latest_question_event(&d.store, session)
        .is_some_and(|q| q.event_id != req.question_event_id.trim())
    {
        return api_error(
            StatusCode::CONFLICT,
            "that question is no longer the one waiting in that session",
        );
    }
    crate::speech::cancel_all("interrupted");
    let _ = d
        .store
        .set_session_user_seen(session, crate::session::now_unix_secs());
    if let Err(error) = d
        .deliver(
            session,
            LoopInput::Answer(req.text.trim().to_string())
                .with_human_direction("desk", req.text.trim().to_string()),
        )
        .await
    {
        return api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the answer was not delivered: {error}"),
        );
    }
    match record_question_answer(
        &d.store,
        session,
        req.question_event_id.trim(),
        req.text.trim(),
        Some(&req.answers),
    ) {
        Some(event_id) => Json(json!({"event_id": event_id})).into_response(),
        None => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "could not record the answer",
        ),
    }
}

#[cfg(test)]
pub(super) mod tests {
    #[tokio::test]
    async fn direct_read_route_marks_only_the_confirmed_page_boundary() {
        use axum::{
            Router,
            body::Body,
            http::{Request, StatusCode},
            routing::{get, post},
        };
        use serde_json::{Value, json};
        use tower::ServiceExt;
        let d = test_daemon();
        let app = Router::new()
            .route(
                "/coordination/direct/messages",
                get(super::direct_list_messages),
            )
            .route("/coordination/direct/read", post(super::direct_mark_read))
            .route(
                "/coordination/direct/read-through",
                post(super::direct_mark_read_through),
            )
            .with_state(d.clone());
        let send = |key| {
            d.store
                .send_direct_message(
                    ("agent", "review-worker"),
                    ("human", "local"),
                    key,
                    key,
                    "2026-12-20T10:00:00Z",
                )
                .unwrap()
        };
        let first = send("visible");
        let page = app.clone().oneshot(Request::get(
            "/coordination/direct/messages?actor_kind=human&actor_id=local&peer_kind=agent&peer_id=review-worker&latest=true"
        ).body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(page.status(), StatusCode::OK);
        let body = axum::body::to_bytes(page.into_body(), 64 * 1024)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["read_through_supported"], true);
        let second = send("arrived-between-fetch-and-ack");
        let mark = |path: &'static str, boundary: Value| {
            let app = app.clone();
            let mut body = json!({"actor_kind":"human","actor_id":"local","peer_kind":"agent","peer_id":"review-worker"});
            body.as_object_mut()
                .unwrap()
                .extend(boundary.as_object().unwrap().clone());
            async move {
                app.oneshot(
                    Request::post(path)
                        .header("content-type", "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap()
                .status()
            }
        };
        let bounded = "/coordination/direct/read-through";
        assert_eq!(
            mark(bounded, json!({"through_event_id": first.event_id})).await,
            StatusCode::UNPROCESSABLE_ENTITY
        );
        assert_eq!(
            mark(
                bounded,
                json!({"through_sequence": second.sequence, "through_event_id":first.event_id})
            )
            .await,
            StatusCode::BAD_REQUEST
        );
        let unread = || d.store.list_direct_threads("human", "local").unwrap()[0].unread;
        assert_eq!(unread(), 2);
        assert_eq!(
            mark(
                bounded,
                json!({"through_sequence":first.sequence,"through_event_id":first.event_id})
            )
            .await,
            StatusCode::OK
        );
        assert_eq!(unread(), 1);
        assert_eq!(
            mark("/coordination/direct/read", json!({})).await,
            StatusCode::OK
        );
        assert_eq!(unread(), 0);
    }

    #[test]
    fn a_mid_turn_desk_holds_a_batch_until_its_turn_ends_unless_the_user_waits() {
        let store = crate::store::Store::open_in_memory().unwrap();
        let at = "2026-11-26T10:00:00Z";
        let enqueue = |thread: &str, awaits: bool| {
            let mut payload = serde_json::json!({});
            if awaits {
                payload["awaits_reply"] = serde_json::json!(true);
            }
            store
                .enqueue_desk_event(
                    &crate::coordination::desk_inbox::NewDeskEvent {
                        agent_id: "a".into(),
                        kind: "dm".into(),
                        thread_id: Some(thread.into()),
                        summary: "m".into(),
                        payload: Some(payload),
                        wake: true,
                        ..Default::default()
                    },
                    at,
                )
                .unwrap()
        };
        let peer = vec![enqueue("t1", false)];
        assert!(super::hold_for_turn_end(
            true,
            &peer,
            "2026-11-26T10:00:05Z"
        ));
        assert!(!super::hold_for_turn_end(
            false,
            &peer,
            "2026-11-26T10:00:05Z"
        ));
        assert!(
            !super::hold_for_turn_end(true, &peer, "2026-11-26T10:02:00Z"),
            "a hold has an exit"
        );
        let user = vec![peer[0].clone(), enqueue("t2", true)];
        assert!(!super::hold_for_turn_end(
            true,
            &user,
            "2026-11-26T10:00:05Z"
        ));
    }

    use crate::harness::HarnessEvent as E;

    fn dm(reply_to: &str) -> E {
        E::UserInput {
            text: format!(
                "<direct_message thread_id=\"t\" from=\"human:local\" from_kind=\"human\" to=\"agent:a\" reply_to=\"{reply_to}\">\n<body>hi</body>\n</direct_message>"
            ),
        }
    }
    fn say(text: &str) -> E {
        E::AssistantText {
            text: text.into(),
            quiet: false,
        }
    }
    fn send(to: &str, ok: bool) -> Vec<E> {
        vec![
            E::ToolCall {
                tool_name: "send_agent_message".into(),
                arguments: serde_json::json!({"to": to, "body": "x"}),
            },
            E::ToolResult {
                tool_name: "send_agent_message".into(),
                result: if ok {
                    serde_json::json!({"to": "human:local"})
                } else {
                    serde_json::json!({"error": "no"})
                },
            },
        ]
    }

    #[test]
    fn no_relay_when_tool_sent_to_human() {
        for to in ["human", "local", "human:local"] {
            let mut events = vec![dm("human")];
            events.extend(send(to, true));
            events.push(say("done"));
            assert_eq!(super::turn_end_relay(1, "Scout", &events), None, "{to}");
        }
    }

    #[test]
    fn relays_when_tool_send_failed_or_went_elsewhere() {
        let mut events = vec![dm("human")];
        events.extend(send("human", false));
        events.push(say("answer"));
        assert!(super::turn_end_relay(1, "Scout", &events).is_some());
        let mut events = vec![dm("human")];
        events.extend(send("lead", true));
        events.push(say("answer"));
        assert!(super::turn_end_relay(1, "Scout", &events).is_some());
    }

    #[test]
    fn tool_call_only_turn_gets_fixed_line() {
        let events = vec![
            dm("human"),
            E::ToolCall {
                tool_name: "bash".into(),
                arguments: serde_json::json!({}),
            },
        ];
        assert_eq!(
            super::turn_end_relay(1, "Scout", &events),
            Some((
                0,
                "Scout finished this turn without posting a reply; its last step was bash.".into()
            ))
        );
        assert_eq!(
            super::turn_end_relay(1, "Scout", &[dm("human"), say("  ")])
                .map(|r| r.1.contains("without posting a reply")),
            Some(true)
        );
    }

    #[test]
    fn nothing_waiting_means_no_relay() {
        assert_eq!(
            super::turn_end_relay(0, "Scout", &[dm("human"), say("x")]),
            None
        );
    }

    #[test]
    fn reply_before_a_later_steer_does_not_cover_it() {
        let steer = E::Steer { text: "<direct_message thread_id=\"t\" from_kind=\"human\" reply_to=\"human\">\n<body>and?</body>\n</direct_message>".into() };
        let mut events = vec![dm("human")];
        events.extend(send("human", true));
        events.push(steer);
        events.push(say("late"));
        assert!(super::turn_end_relay(2, "Scout", &events).is_some());
    }

    #[test]
    fn parses_human_dm_envelope() {
        assert_eq!(
            super::human_dm_thread(&match dm("human") {
                E::UserInput { text } => text,
                _ => unreachable!(),
            }),
            Some("t".into())
        );
        assert_eq!(
            super::human_dm_thread("<direct_message from_kind=\"human\" reply_to=\"session:x\"/>"),
            None
        );
        assert_eq!(super::human_dm_thread("hello"), None);
    }

    #[test]
    fn a_lost_approval_is_asked_again_and_a_question_is_left_alone() {
        use crate::harness::{HarnessState, HarnessStatus, StatusWhy};
        let mut state = HarnessState {
            status: HarnessStatus::WaitingForInput,
            why: Some(StatusWhy::Vault),
            ..Default::default()
        };
        let note = super::resume_note(&state).unwrap();
        assert!(note.contains("did not run") && note.contains("asked again"));
        state.why = Some(StatusWhy::Question);
        state.pending_question = Some(serde_json::json!({}));
        assert_eq!(super::resume_note(&state), None);
        state.pending_question = None;
        state.status = HarnessStatus::Running;
        assert!(super::resume_note(&state).unwrap().contains("Carry on"));
    }

    #[test]
    fn old_state_json_loads_without_human_waiting() {
        let w: crate::harness::HumanWait =
            serde_json::from_str(r#"{"thread_id":"t","since":"s"}"#).unwrap();
        assert!(!w.steered);
    }

    #[test]
    fn only_latest_turn_counts() {
        let mut events = vec![dm("human")];
        events.extend(send("human", true));
        events.push(E::UserInput {
            text: "other".into(),
        });
        events.push(say("x"));
        assert_eq!(
            super::turn_end_relay(1, "Scout", &events),
            Some((
                3,
                "Scout finished this turn without posting a reply; its last step was none.".into()
            ))
        );
    }
    use super::*;
    use crate::coordination::types::CoordinationEvent;

    fn event(sequence: u64, actor_id: &str, body: &str, recipient: &str) -> CoordinationEvent {
        CoordinationEvent {
            event_id: format!("e{sequence}"),
            thread_id: "direct:agent:a|human:local".into(),
            partition_key: "thread:direct:agent:a|human:local".into(),
            sequence,
            event_type: "direct_message.sent".into(),
            actor_kind: "human".into(),
            actor_id: actor_id.into(),
            payload_version: 1,
            payload: json!({"body": body, "recipient": recipient}),
            causation_id: None,
            correlation_id: None,
            idempotency_key: format!("k{sequence}"),
            created_at: "2026-01-01T00:00:00Z".into(),
        }
    }

    #[test]
    fn lead_uses_its_own_session_not_an_inbox() {
        assert_eq!(
            recipient_session_id(crate::lead::SESSION_ID),
            crate::lead::SESSION_ID
        );
    }

    #[test]
    fn other_agents_get_a_dedicated_inbox_session() {
        let id = recipient_session_id("snippet");
        assert!(crate::session::is_inbox_session_id(&id));
        assert_eq!(id, "inbox-snippet");
    }

    #[test]
    fn inbox_ids_are_recognised_but_ordinary_sessions_are_not() {
        assert!(crate::session::is_inbox_session_id(
            &crate::session::inbox_session_id("researcher")
        ));
        assert!(!crate::session::is_inbox_session_id(
            "snippet-service-61c2d836"
        ));
        assert!(!crate::session::is_inbox_session_id(
            "thing-2a3f/conversations/x.json"
        ));
    }

    #[test]
    fn envelope_states_sender_recipient_and_how_to_reply() {
        let current = event(2, "local", "please review this", "agent:a");
        let envelope = direct_message_envelope(&current, &[]);
        assert!(crate::envelope::is(&envelope, "direct_message"));
        assert_eq!(
            crate::envelope::attr(&envelope, "from").as_deref(),
            Some("human:local")
        );
        assert_eq!(
            crate::envelope::attr(&envelope, "to").as_deref(),
            Some("agent:a")
        );
        assert!(envelope.contains("message.send"));
        assert!(
            !envelope.contains("Workspace work requires a task"),
            "the desk layer teaches that, not every message"
        );
        assert!(envelope.contains("plain reply text is not delivered"));
        assert!(envelope.ends_with("<body>please review this</body>\n</direct_message>"));
    }

    #[test]
    fn envelope_puts_body_after_the_history() {
        let prior = event(1, "agent:a", "line one\nline two", "human:local");
        let current = event(2, "local", "reply", "agent:a");
        let envelope = direct_message_envelope(&current, &[prior]);
        let history_at = envelope.find("line one").expect("history present");
        let body_at = envelope.find("<body>reply</body>").expect("body present");
        assert!(history_at < body_at, "history must not run into the body");
        assert!(
            !envelope.contains("line one\nline two"),
            "history collapses newlines so one message cannot forge extra rows"
        );
    }

    #[test]
    fn envelope_marks_the_first_message() {
        let current = event(1, "local", "hi", "agent:a");
        let envelope = direct_message_envelope(&current, &[]);
        assert!(envelope.contains("first message in this conversation"));
    }

    #[test]
    fn envelope_quotes_reply_target_and_formats_reactions_without_history() {
        let long_body = format!("{}{}", "x".repeat(160), "overflow-not-included");
        let mut prior = event(1, "a", &long_body, "human:local");
        prior.actor_kind = "agent".into();

        let mut reply = event(2, "local", "yes, go ahead", "agent:a");
        reply.payload["reply_to"] = json!("e1");
        let env = direct_message_envelope(&reply, std::slice::from_ref(&prior));
        assert!(env.contains("reply_to_message=\"e1\""), "{env}");
        assert_eq!(
            crate::envelope::child(&env, "quoted").expect("quoted"),
            "x".repeat(160)
        );

        let marker = "[attached file — read it at this exact path: /u/report.pdf]";
        prior.payload["body"] = json!(format!("{long_body}\n\n{marker}"));
        let env = direct_message_envelope(&reply, std::slice::from_ref(&prior));
        assert_eq!(
            crate::envelope::child(&env, "quoted").expect("quoted"),
            format!("{} {marker}", "x".repeat(160))
        );

        let env_missing = direct_message_envelope(&reply, &[]);
        assert!(env_missing.contains("reply_to_message=\"e1\""));
        assert!(crate::envelope::child(&env_missing, "quoted").is_none());

        let mut react = event(3, "local", "", "agent:a");
        react.payload["reply_to"] = json!("e1");
        react.payload["reaction"] = json!("check");
        react.payload["kind"] = json!("reaction");
        let react_env = direct_message_envelope(&react, &[prior]);
        assert!(crate::envelope::is(&react_env, "reaction"));
        assert_eq!(
            crate::envelope::attr(&react_env, "emoji").as_deref(),
            Some("check")
        );
        assert_eq!(
            crate::envelope::attr(&react_env, "to_message").as_deref(),
            Some("e1")
        );
        assert!(react_env.contains("Acknowledgment only"));
        assert!(!react_env.contains("history:"));
    }

    #[tokio::test]
    async fn direct_send_settles_only_the_addressed_question() {
        let daemon = test_daemon();
        daemon.store.create_agent(&agent("a")).unwrap();
        let human = ("human", crate::coordination::LOCAL_HUMAN_ID);
        let ask = |key, body| {
            daemon
                .store
                .send_direct_message_typed(
                    ("agent", "a"),
                    human,
                    body,
                    key,
                    "2026-01-01T00:00:00Z",
                    None,
                    None,
                    None,
                    crate::coordination::typed::payload_fields(
                        Some("question"),
                        crate::coordination::typed::Urgency::Normal,
                        None,
                    ),
                )
                .unwrap()
        };
        let q1 = ask("first", "First question?");
        let q2 = ask("second", "Second question?");
        let send = |id: &str, reply_to: Option<&str>, kind: Option<&str>| {
            super::direct_send_message(
                State(daemon.clone()),
                Json(super::DirectSendReq {
                    attachments: Default::default(),
                    from_kind: "human".into(),
                    from_id: human.1.into(),
                    to_kind: "agent".into(),
                    to_id: "a".into(),
                    body: "This is a message".into(),
                    origin_session: None,
                    idempotency_key: id.into(),
                    reply_to: reply_to.map(str::to_string),
                    reaction: None,
                    remove: false,
                    kind: kind.map(str::to_string),
                    meta: vec![],
                }),
            )
        };
        let pending = || {
            daemon
                .store
                .latest_open_desk_question("a")
                .unwrap()
                .map(|e| e.event_id)
        };
        assert_eq!(pending().as_deref(), Some(q2.event_id.as_str()));
        assert_eq!(
            send("other", None, None).await.status(),
            StatusCode::ACCEPTED
        );
        assert_eq!(
            send("update", Some(&q2.event_id), Some("status"))
                .await
                .status(),
            StatusCode::ACCEPTED
        );
        assert_eq!(pending().as_deref(), Some(q2.event_id.as_str()));
        // Relayed answers may only target a relayed ask, not an ordinary question.
        daemon
            .store
            .send_direct_message_typed(
                human,
                ("agent", "a"),
                "This answers an approval card",
                "wrong-relay-target",
                "2026-01-01T00:01:00Z",
                None,
                None,
                None,
                serde_json::Map::from_iter([
                    ("auto".into(), json!("answer")),
                    ("answer_to".into(), json!(&q2.event_id)),
                ]),
            )
            .unwrap();
        assert_eq!(pending().as_deref(), Some(q2.event_id.as_str()));
        assert_eq!(
            send("answer-2", Some(&q2.event_id), None).await.status(),
            StatusCode::ACCEPTED
        );
        assert_eq!(pending().as_deref(), Some(q1.event_id.as_str()));
        assert_eq!(
            send("answer-1", Some(&q1.event_id), None).await.status(),
            StatusCode::ACCEPTED
        );
        assert_eq!(pending(), None);
    }

    #[tokio::test]
    async fn direct_send_accepts_reaction_with_empty_body_and_rejects_plain_empty() {
        use axum::body::to_bytes;
        let d = test_daemon();
        d.store.create_agent(&agent("a")).unwrap();
        let target = human_says(&d.store, "initial", "k-init");

        let bad_plain = super::direct_send_message(
            State(d.clone()),
            Json(super::DirectSendReq {
                attachments: Default::default(),
                from_kind: "human".into(),
                from_id: "local".into(),
                to_kind: "agent".into(),
                to_id: "a".into(),
                body: "".into(),
                origin_session: None,
                idempotency_key: "k-empty".into(),
                reply_to: None,
                reaction: None,
                remove: false,
                kind: None,
                meta: vec![],
            }),
        )
        .await;
        assert_eq!(bad_plain.status(), StatusCode::BAD_REQUEST);

        let bad_react = super::direct_send_message(
            State(d.clone()),
            Json(super::DirectSendReq {
                attachments: Default::default(),
                from_kind: "human".into(),
                from_id: "local".into(),
                to_kind: "agent".into(),
                to_id: "a".into(),
                body: "".into(),
                origin_session: None,
                idempotency_key: "k-no-target".into(),
                reply_to: None,
                reaction: Some("check".into()),
                remove: false,
                kind: Some("reaction".into()),
                meta: vec![],
            }),
        )
        .await;
        assert_eq!(bad_react.status(), StatusCode::BAD_REQUEST);

        let ok_react = super::direct_send_message(
            State(d.clone()),
            Json(super::DirectSendReq {
                attachments: Default::default(),
                from_kind: "human".into(),
                from_id: "local".into(),
                to_kind: "agent".into(),
                to_id: "a".into(),
                body: "".into(),
                origin_session: None,
                idempotency_key: "k-react".into(),
                reply_to: Some(target.event_id.clone()),
                reaction: Some("check".into()),
                remove: false,
                kind: Some("reaction".into()),
                meta: vec![],
            }),
        )
        .await;
        assert_eq!(ok_react.status(), StatusCode::ACCEPTED);
        let bytes = to_bytes(ok_react.into_body(), 16 * 1024).await.unwrap();
        let saved: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(saved["payload"]["reply_to"], target.event_id);
        assert_eq!(saved["payload"]["reaction"], "check");
        assert_eq!(saved["payload"]["kind"], "reaction");
        assert_eq!(saved["payload"]["body"], "");

        let mut lead_rx = fake_busy_session(&d, crate::lead::SESSION_ID).await;
        let mut react_extra = serde_json::Map::new();
        crate::coordination::typed::apply_reply_and_reaction(
            &mut react_extra,
            Some(&target.event_id),
            Some("eyes"),
        );
        let react_event = d
            .store
            .send_direct_message_typed(
                ("human", "local"),
                ("agent", crate::lead::SESSION_ID),
                "",
                "k-mc-react",
                "2026-01-01T00:00:05Z",
                None,
                None,
                None,
                react_extra,
            )
            .unwrap();
        super::deliver_direct(
            &d,
            &crate::coordination::PendingDirectMessage {
                event: react_event,
                recipient_kind: "agent".into(),
                recipient_id: crate::lead::SESSION_ID.into(),
            },
        )
        .await
        .unwrap();
        match lead_rx.try_recv().expect("reaction queued on busy session") {
            LoopInput::Queue(item) => {
                assert!(crate::envelope::is(&item.text, "reaction"));
                assert_eq!(
                    crate::envelope::attr(&item.text, "emoji").as_deref(),
                    Some("eyes")
                );
                assert_eq!(
                    crate::envelope::attr(&item.text, "to_message").as_deref(),
                    Some(target.event_id.as_str())
                );
                assert!(item.text.contains("Acknowledgment only"));
            }
            other => panic!("expected Queue for reaction on busy session, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn direct_messages_page_carries_agent_delivery_state() {
        use axum::body::to_bytes;
        let d = test_daemon();
        d.store.create_agent(&agent("a")).unwrap();
        let event = human_says(&d.store, "hello", "k-page-deliveries");
        d.store
            .mark_direct_delivered(&event.event_id, "agent", "a", "2026-01-01T00:00:01Z")
            .unwrap();
        d.store
            .mark_direct_read_event(&event.event_id, "2026-01-01T00:00:02Z")
            .unwrap();

        let response = super::direct_list_messages(
            State(d),
            Query(super::DirectMessagesQuery {
                actor_kind: "human".into(),
                actor_id: "local".into(),
                peer_kind: "agent".into(),
                peer_id: "a".into(),
                after_sequence: 0,
                before_sequence: None,
                latest: false,
                limit: 50,
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
        let page: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(page["events"].as_array().unwrap().len(), 1);
        assert_eq!(
            page["deliveries"][event.event_id.as_str()],
            json!({"delivered_at": "2026-01-01T00:00:01Z", "read_at": "2026-01-01T00:00:02Z"})
        );
    }

    fn test_daemon() -> super::Shared {
        std::sync::Arc::new(crate::serve::Daemon {
            config: std::sync::Mutex::new(crate::config::SnippetConfig::default()),
            config_path: std::path::PathBuf::new(),
            token: String::new(),
            hostname: "test".into(),
            sessions: tokio::sync::Mutex::new(std::collections::HashMap::new()),
            shells: crate::term::SessionTerms::new(std::env::temp_dir()),
            git_write: tokio::sync::Mutex::new(()),
            admission_owner: uuid::Uuid::new_v4().to_string(),
            queue_hidden: std::sync::Mutex::new(std::collections::HashMap::new()),
            queue_revision: std::sync::atomic::AtomicU64::new(0),
            drain: crate::serve::DrainControl::default(),
            lead_root: crate::test_dirs::fixture_dir(),
            store: crate::store::Store::open_in_memory().unwrap(),
            coordination_events: tokio::sync::broadcast::channel(16).0,
            recurring_root: crate::test_dirs::fixture_dir(),
            canvas: std::sync::Arc::new(crate::canvas::CanvasService::with_stub_renderer(
                crate::test_dirs::fixture_dir(),
            )),
        })
    }

    #[tokio::test]
    async fn overdue_dm_reminder_answers_only_its_original_question() {
        let sandbox = tempfile::tempdir().unwrap();
        let path = sandbox.path().join("snippet.db");
        let mut d = test_daemon();
        std::sync::Arc::get_mut(&mut d).unwrap().store =
            crate::store::Store::open_cached(&path).unwrap();
        let store = &d.store;
        for id in ["answerer", "asker", "other"] {
            store.create_agent(&agent(id)).unwrap();
        }
        let blank = HarnessState::blank("/tmp", None);
        for id in ["asking-session", "newer-session"] {
            store
                .import_session(id, "wk", &blank, &Default::default())
                .unwrap();
        }
        let ask = |from, to, kind: &str, key: &str, at: &str, origin| {
            store
                .send_direct_message_typed(
                    from,
                    ("agent", to),
                    "Did it pass <today>?",
                    key,
                    at,
                    origin,
                    None,
                    None,
                    serde_json::Map::from_iter([("kind".into(), json!(kind))]),
                )
                .unwrap()
        };
        let awaiting = |id: &str| {
            store
                .with_connection(|conn| {
                    conn.query_row(
                        "SELECT awaiting_reply IS NOT NULL FROM message_deliveries
                         WHERE event_id=?1 AND recipient_kind='agent' AND recipient_id='answerer'",
                        [id],
                        |r| r.get::<_, bool>(0),
                    )
                })
                .unwrap()
        };
        store.caught_up("inbox-answerer", "direct:agent:answerer|human:local");
        let send = |to: &str, reply_to: Option<&str>, kind: Option<&str>| {
            let d = d.clone();
            let req = serde_json::from_value(json!({
                "session_id": "inbox-answerer",
                "tool": "message.send",
                "arguments": {"to": to, "body": if kind.is_some() {"On it."} else {"Yes, it passed."},
                              "reply_to": reply_to, "kind": kind}
            }))
            .unwrap();
            async move {
                let response = crate::serve::tool_routes::run_tool(State(d), Json(req)).await;
                let status = response.status();
                let body = axum::body::to_bytes(response.into_body(), 16 * 1024)
                    .await
                    .unwrap();
                assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
                let result: serde_json::Value = serde_json::from_slice(&body).unwrap();
                result["data"]["event_id"].as_str().unwrap().to_string()
            }
        };
        let wrong_quote = ask(
            ("human", "local"),
            "other",
            "question",
            "someone-elses",
            "2026-01-01T00:24:00+00:00",
            None,
        );
        let cases = [
            (("agent", "asker"), "asker", Some("asking-session")),
            (("human", "local"), "human", None),
            (
                ("session", "asking-session"),
                "session:asking-session",
                None,
            ),
        ];
        let now = "2026-01-01T00:26:00+00:00".parse().unwrap();
        for (idx, (from, expected_to, origin)) in cases.into_iter().enumerate() {
            let original = ask(
                from,
                "answerer",
                "question",
                &format!("target-{idx}"),
                "2026-01-01T00:00:00+00:00",
                origin,
            );
            let other = ask(
                from,
                "answerer",
                "blocker",
                &format!("keep-{idx}"),
                "2026-01-01T00:24:00+00:00",
                origin,
            );
            let ordinary_request = if from.0 == "human" {
                let request = store
                    .send_direct_message(
                        from,
                        ("agent", "answerer"),
                        "Can you check the report?",
                        "ordinary-request",
                        "2026-01-01T00:23:00+00:00",
                    )
                    .unwrap();
                store
                    .send_direct_message_from(
                        from,
                        ("agent", "answerer"),
                        "New topic",
                        "new-session-message",
                        "2026-01-01T00:25:00+00:00",
                        Some("newer-session"),
                    )
                    .unwrap();
                Some(request)
            } else {
                None
            };

            let notices = super::super::stall::owed_sweep(store, now);
            assert_eq!(notices.len(), 1);
            assert_eq!(notices[0].0, "inbox-answerer");
            let reminder = &notices[0].1;
            assert!(crate::envelope::is(reminder, "owed_reply"));
            let to = crate::envelope::attr(reminder, "to").unwrap();
            let reply_to = crate::envelope::attr(reminder, "event_id").unwrap();
            assert_eq!(to, expected_to);
            assert_eq!(reply_to, original.event_id);
            assert_eq!(
                crate::envelope::attr(reminder, "thread_id").as_deref(),
                Some(original.thread_id.as_str())
            );
            assert!(reminder.contains("Did it pass &lt;today&gt;?"));
            assert!(reminder.contains("set reply_to to this event_id"));
            assert!(super::super::stall::owed_sweep(store, now).is_empty());

            let blank_quote = send(&to, None, None).await;
            let mut unrelated = vec![blank_quote];
            if from.0 == "session" {
                let req = serde_json::from_value(json!({
                    "session_id": "inbox-answerer", "tool": "message.send",
                    "arguments": {"to": to, "body": "Yes", "reply_to": wrong_quote.event_id},
                }))
                .unwrap();
                let response =
                    crate::serve::tool_routes::run_tool(State(d.clone()), Json(req)).await;
                let bytes = axum::body::to_bytes(response.into_body(), 16 * 1024)
                    .await
                    .unwrap();
                assert!(
                    String::from_utf8_lossy(&bytes)
                        .contains("isn't a message this session sent to you")
                );
            } else {
                unrelated.push(send(&to, Some(&wrong_quote.event_id), None).await);
            }
            for id in unrelated {
                let event = store.event_by_id(&id).unwrap().unwrap();
                assert!(event.payload.get("reply_to").is_none(), "{event:?}");
                if from.0 == "human" {
                    assert_eq!(event.payload["recipient"], "session:newer-session");
                }
            }
            if let Some(request) = ordinary_request {
                // A written ack to an ordinary request stays in the user's
                // original DM. A status acknowledging the typed question
                // also stays in the DM, but neither constitutes an answer.
                for target in [&request, &original] {
                    let ack = send("human", Some(&target.event_id), Some("status")).await;
                    let ack = store.event_by_id(&ack).unwrap().unwrap();
                    assert_eq!(ack.thread_id, target.thread_id);
                    assert_eq!(ack.payload["recipient"], "human:local");
                    assert_eq!(ack.payload["reply_to"], target.event_id);
                    assert_eq!(ack.payload["kind"], "status");
                    assert!(awaiting(&original.event_id));
                    assert!(awaiting(&other.event_id));
                }
            }
            let wrong_destination = send("other", Some(&reply_to), None).await;
            let unexpected = store.event_by_id(&wrong_destination).unwrap().unwrap();
            assert!(unexpected.payload.get("reply_to").is_none());
            assert!(awaiting(&original.event_id));
            assert!(awaiting(&other.event_id));

            let actual = send(&to, Some(&reply_to), None).await;
            let saved = store.event_by_id(&actual).unwrap().unwrap();
            assert_eq!(saved.payload["reply_to"], reply_to);
            assert_eq!(saved.thread_id, original.thread_id);
            assert_eq!(saved.payload["recipient"], format!("{}:{}", from.0, from.1));
            assert!(!awaiting(&original.event_id));
            assert!(awaiting(&other.event_id));
            assert!(super::super::stall::owed_sweep(store, now).is_empty());
        }
    }

    pub(in crate::serve) async fn fake_session(
        d: &super::Shared,
        id: &str,
    ) -> tokio::sync::mpsc::UnboundedReceiver<LoopInput> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let live = crate::serve::LiveSession {
            input_tx: tx,
            join: tokio::spawn(std::future::pending()),
            state_path: std::path::PathBuf::new(),
            profile: None,
            stream: std::sync::Arc::new(std::sync::Mutex::new(crate::llm::StreamBuffer::default())),
            parking: Default::default(),
            terms: crate::term::SessionTerms::new(std::env::temp_dir()),
        };
        d.sessions.lock().await.insert(id.to_string(), live);
        rx
    }

    #[tokio::test]
    async fn a_delayed_lead_message_keeps_the_history_that_existed_when_it_was_sent() {
        let d = test_daemon();
        let lead = crate::lead::SESSION_ID;
        let mut inbox = fake_session(&d, lead).await;
        let say = |body: &str, key: &str| {
            d.store
                .send_direct_message(
                    ("human", "local"),
                    ("agent", lead),
                    body,
                    key,
                    "2026-01-01T00:00:00Z",
                )
                .unwrap()
        };
        say("previous decision: use blue", "prior");
        let delayed = say("build the matching preview", "delayed");
        for i in 0..=super::DIRECT_HISTORY_ON_WAKE + 1 {
            say(&format!("later message {i}"), &format!("later-{i}"));
        }
        let delivery = d
            .store
            .list_pending_direct_deliveries(50, "9999")
            .unwrap()
            .into_iter()
            .find(|delivery| delivery.event.event_id == delayed.event_id)
            .unwrap();
        super::deliver_direct(&d, &delivery).await.unwrap();

        let (input, _) = inbox.try_recv().unwrap().unwrap_source();
        let LoopInput::UserMessage(envelope) = input else {
            panic!("expected Lead input")
        };
        let history = crate::envelope::child(&envelope, "history").unwrap();
        assert!(history.contains("previous decision: use blue"), "{history}");
        assert!(
            !history.contains("build the matching preview") && !history.contains("later message"),
            "{history}"
        );
    }

    #[tokio::test]
    async fn held_updates_never_reach_lead_idle_or_busy_but_questions_and_the_user_do() {
        for busy in [false, true] {
            let d = test_daemon();
            let lead = crate::lead::SESSION_ID;
            let mut inbox = if busy {
                fake_busy_session(&d, lead).await
            } else {
                fake_session(&d, lead).await
            };
            let send = |from: (&str, &str), kind: &str| {
                let extra = serde_json::Map::from_iter([("kind".to_string(), json!(kind))]);
                d.store
                    .send_direct_message_typed(
                        from,
                        ("agent", lead),
                        &format!("the {kind}"),
                        kind,
                        "2026-01-01T00:00:00Z",
                        None,
                        None,
                        None,
                        extra,
                    )
                    .unwrap();
            };
            for kind in [
                "status",
                "note",
                "result",
                "question",
                "blocker",
                "handoff_note",
            ] {
                send(("agent", "a"), kind);
            }
            send(("human", "local"), "note");
            for delivery in d.store.list_pending_direct_deliveries(50, "9999").unwrap() {
                super::deliver_direct(&d, &delivery).await.unwrap();
            }
            let mut heard = Vec::new();
            while let Ok(input) = inbox.try_recv() {
                let LoopInput::UserMessage(text) = input.unwrap_source().0 else {
                    panic!("expected a message")
                };
                assert!(
                    !text.contains("the status") && !text.contains("the result"),
                    "{text}"
                );
                heard.push(crate::envelope::child(&text, "body").unwrap());
            }
            heard.sort();
            assert_eq!(
                heard,
                [
                    "the blocker",
                    "the handoff_note",
                    "the note",
                    "the question"
                ],
                "busy {busy}"
            );
            assert_eq!(d.store.held_lead_updates(50).unwrap().len(), 3);
        }
    }

    #[tokio::test]
    async fn a_session_reply_reaches_the_quoted_lane_instead_of_the_latest_lane() {
        let sandbox = tempfile::tempdir().unwrap();
        let mut d = test_daemon();
        std::sync::Arc::get_mut(&mut d).unwrap().store =
            crate::store::Store::open_cached(&sandbox.path().join("snippet.db")).unwrap();
        let store = &d.store;
        let (parent, peer, peer_inbox) = ("lane-replies", "lane-peer", "inbox-lane-peer");
        for id in [peer, "lane-owner"] {
            store.create_agent(&agent(id)).unwrap();
        }
        let blank = HarnessState::blank("/tmp", None);
        for id in [parent, peer_inbox] {
            store
                .import_session(id, "wk", &blank, &Default::default())
                .unwrap();
        }
        let mut parent_inbox = fake_session(&d, parent).await;
        let (_live_a, lane_a) = crate::lanes::test_live_lane(parent, "one");
        let (_live_b, lane_b) = crate::lanes::test_live_lane(parent, "two");
        let ask = |lane, body, at| {
            store
                .send_direct_message_typed(
                    ("agent", "lane-owner"),
                    ("agent", peer),
                    body,
                    lane,
                    at,
                    Some(parent),
                    Some(lane),
                    None,
                    serde_json::Map::from_iter([("kind".into(), json!("question"))]),
                )
                .unwrap()
        };
        let first = ask("one", "Which preview file?", "2026-01-01T00:00:00Z");
        let second = ask("two", "Which build target?", "2026-01-01T00:01:00Z");
        let reply = |quote: Option<&str>, body: &str| {
            let d = d.clone();
            let request = serde_json::from_value(json!({
                "session_id": peer_inbox, "tool": "message.send",
                "arguments": {"to": format!("session:{parent}"), "body": body, "reply_to": quote},
            }))
            .unwrap();
            async move {
                let response =
                    crate::serve::tool_routes::run_tool(State(d.clone()), Json(request)).await;
                assert_eq!(response.status(), StatusCode::OK);
                let bytes = axum::body::to_bytes(response.into_body(), 16 * 1024)
                    .await
                    .unwrap();
                let out: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                let id = out["data"]["event_id"].as_str().expect("accepted message");
                let pending = d
                    .store
                    .list_pending_direct_deliveries(50, "9999")
                    .unwrap()
                    .into_iter()
                    .find(|delivery| delivery.event.event_id == id)
                    .unwrap();
                super::deliver_direct(&d, &pending).await.unwrap();
                pending.event
            }
        };

        reply(None, "I'll send that shortly").await;
        let (input, _) = parent_inbox
            .try_recv()
            .expect("ambiguous reply goes to parent")
            .unwrap_source();
        assert!(matches!(input, LoopInput::UserMessage(s) if s.contains("I'll send that shortly")));
        assert!(lane_a.drain().is_empty() && lane_b.drain().is_empty());

        let exact = reply(Some(&first.event_id), "Use preview.png").await;
        assert_ne!(exact.thread_id, first.thread_id);
        assert_eq!(exact.payload["reply_to"], first.event_id);
        let a = lane_a.drain();
        assert_eq!(a.len(), 1);
        assert!(
            a[0].contains("Which preview file?") && a[0].contains("Use preview.png"),
            "{}",
            a[0]
        );
        assert!(lane_b.drain().is_empty());
        assert!(parent_inbox.try_recv().is_err());
        assert_eq!(
            store
                .unique_open_session_ask(parent, "agent:lane-peer", &exact.created_at)
                .unwrap()
                .unwrap()
                .event_id,
            second.event_id
        );

        reply(None, "Use the desktop target").await;
        let b = lane_b.drain();
        assert_eq!(b.len(), 1);
        assert!(b[0].contains("Use the desktop target"));
        assert!(lane_a.drain().is_empty() && parent_inbox.try_recv().is_err());
    }

    #[tokio::test]
    async fn desk_edit_enters_only_its_workers_guarded_mailbox() {
        use crate::coordination::{
            HandoffMode, Task,
            checklist::{Actor, Change},
        };
        let d = test_daemon();
        let (worker, other) = ("worker-checklist", "worker-not-in-this-task");
        let mut input = fake_session(&d, worker).await;
        let mut unrelated = fake_session(&d, other).await;
        let now = "2026-01-01T00:00:00Z";
        let task = Task::dispatched_to(
            "checklist-flow".into(),
            worker.into(),
            "A task".into(),
            "work".into(),
            vec![],
            HandoffMode::Resume,
            "agent",
            "desk",
            now.into(),
        );
        d.store.create_task(&task).unwrap();
        d.store.claim_task_for_dispatch(&task.id, now).unwrap();
        let (list, _) = d
            .store
            .checklist_call(
                &task.id,
                Actor::Desk("desk"),
                Some(0),
                Some(Change::Add("Check the actual preview".into())),
                now,
            )
            .unwrap();
        let msg = d
            .store
            .list_pending_direct_deliveries(10, "9999")
            .unwrap()
            .into_iter()
            .find(|m| m.event.payload["notice"] == crate::coordination::checklist_notice::TAG)
            .unwrap();
        super::deliver_direct(&d, &msg).await.unwrap();
        let LoopInput::Queue(item) = input.try_recv().unwrap() else {
            panic!("must not supply a human answer")
        };
        assert!(
            item.text.contains(&list.items[0].id) && item.text.contains("Check the actual preview")
        );
        assert_eq!(
            crate::coordination::checklist_notice::id(&item.text).as_deref(),
            Some(msg.event.event_id.as_str())
        );
        super::deliver_direct(&d, &msg).await.unwrap();
        assert!(input.try_recv().is_err() && unrelated.try_recv().is_err());
    }

    #[tokio::test]
    async fn cancelled_and_reopened_task_never_admits_its_selected_old_brief() {
        use crate::coordination::{HandoffMode, PendingDirectMessage, Task, TaskStatus};
        let d = test_daemon();
        let session = "worker-attempt";
        let mut input = fake_session(&d, session).await;
        let now = "2026-01-01T00:00:00Z";
        let mut task = Task::dispatched_to(
            "retry-brief".into(),
            session.into(),
            "A task".into(),
            "work".into(),
            vec![],
            HandoffMode::Resume,
            "agent",
            "a",
            now.into(),
        );
        task.owned_paths = vec![std::path::PathBuf::from("/tmp/conflicting-review-path")];
        d.store.create_task(&task).unwrap();
        let (_, attempt) = d
            .store
            .claim_task_for_dispatch_with_attempt(&task.id, now)
            .unwrap();
        let attempt = attempt.unwrap();
        assert!(
            d.store
                .claim_task_for_dispatch_with_attempt(&task.id, now)
                .unwrap()
                .1
                .is_none()
        );
        let event = d
            .store
            .send_task_brief(("agent", "a"), session, &task.id, attempt, "old brief", now)
            .unwrap();
        let old = PendingDirectMessage {
            event,
            recipient_kind: "session".into(),
            recipient_id: session.into(),
        };
        assert_eq!(
            super::canonical_session_id(session).as_deref(),
            Some(session)
        );

        // The daemon selected the old durable delivery and started processing
        // it; pause at its live session lock until a new claim owns the session.
        let lock = d.sessions.lock().await;
        let mut admission = std::pin::pin!(super::deliver_direct(&d, &old));
        assert!(futures_util::poll!(admission.as_mut()).is_pending());
        d.store
            .move_task(&task.id, TaskStatus::Cancelled, "cancel first claim", now)
            .unwrap();
        d.store
            .move_task(&task.id, TaskStatus::Todo, "explicitly start again", now)
            .unwrap();
        // Cancellation drops path ownership. Re-declare the paths for the
        // explicit restart, while both tasks are queued. The back-to-back
        // claims model dispatchers that both passed the initial path check.
        d.store
            .update_task_in(&task.id, now, |t| {
                t.owned_paths.clone_from(&task.owned_paths);
            })
            .unwrap();
        let owner = Task::dispatched_to(
            "other-owner".into(),
            "other-worker".into(),
            "Different work".into(),
            "work".into(),
            task.owned_paths.clone(),
            HandoffMode::Resume,
            "agent",
            "b",
            now.into(),
        );
        d.store.create_task(&owner).unwrap();
        let (_, next) = d
            .store
            .claim_task_for_dispatch_with_attempt(&task.id, now)
            .unwrap();
        let next = next.unwrap();
        d.store.claim_task_for_dispatch(&owner.id, now).unwrap();
        assert_ne!(attempt, next, "equal wall-clock stamps don't reuse a claim");
        drop(lock);
        admission.await.unwrap();
        assert!(
            input.try_recv().is_err(),
            "old brief never reached the worker"
        );

        let stale_lead_dispatch = d
            .deliver_guarded(
                session,
                LoopInput::UserMessage("old inline dispatch".into()),
                Some(super::super::TaskDeliveryGuard {
                    task_id: &task.id,
                    attempt: Some(attempt),
                    brief: None,
                }),
            )
            .await
            .unwrap();
        assert_eq!(stale_lead_dispatch, super::super::DeliveryOutcome::Stale);
        let still_claimed = d
            .store
            .update_task_for_attempt(&task.id, attempt, now, "old failed dispatch", |t| {
                t.status = TaskStatus::Todo;
            })
            .unwrap();
        assert_eq!(still_claimed.status, TaskStatus::InProgress);

        // A delayed workspace conflict check is also a release of the old
        // claim, not permission to requeue the replacement attempt.
        let observed = super::super::lead::wait_for_path_owners(&d, &task.id, now, Some(attempt))
            .unwrap()
            .expect("another task owns the path");
        assert_eq!(observed.status, TaskStatus::InProgress);
        assert_eq!(observed.reporting_session.as_deref(), Some(session));

        let event = d
            .store
            .send_task_brief(("agent", "a"), session, &task.id, next, "new brief", now)
            .unwrap();
        assert_ne!(event.event_id, old.event.event_id);
        let fresh = PendingDirectMessage {
            event,
            recipient_kind: "session".into(),
            recipient_id: session.into(),
        };
        super::deliver_direct(&d, &fresh).await.unwrap();
        assert!(
            matches!(input.try_recv(), Ok(LoopInput::UserMessage(body)) if body == "new brief")
        );
    }

    fn agent(id: &str) -> crate::coordination::types::Agent {
        use crate::coordination::types::{Agent, AgentKind, AgentStatus};
        Agent {
            id: id.into(),
            display_name: "Scout".into(),
            handle: id.into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        }
    }

    fn human_says(
        store: &crate::store::Store,
        body: &str,
        key: &str,
    ) -> crate::coordination::types::CoordinationEvent {
        store
            .send_direct_message_typed(
                ("human", "local"),
                ("agent", "a"),
                body,
                key,
                "2026-01-01T00:00:00Z",
                None,
                None,
                None,
                Default::default(),
            )
            .unwrap()
    }

    #[test]
    fn the_ack_is_not_the_model_replying_and_stays_out_of_history() {
        let mut ack = event(
            2,
            "a",
            "Scout has your message and is working on it.",
            "human:local",
        );
        ack.payload["auto"] = json!("ack");
        let envelope = direct_message_envelope(&event(3, "local", "and?", "agent:a"), &[ack]);
        assert!(envelope.contains("first message in this conversation"));
        assert!(!envelope.contains("has your message"));
        let events = vec![
            E::UserInput { text: "<direct_message thread_id=\"t\" from_kind=\"human\" reply_to=\"human\">\n<body>hi</body>\n</direct_message>".into() },
            E::ToolCall { tool_name: "bash".into(), arguments: json!({}) },
        ];
        assert!(super::turn_end_relay(1, "Scout", &events).is_some());
    }

    fn working_task(store: &crate::store::Store, id: &str, session: &str) {
        let mut task = crate::coordination::Task::filed_by_human(
            id.into(),
            format!("Task {id}"),
            "d".into(),
            "s1".into(),
            0,
            "2026-01-01T00:00:00Z".into(),
        );
        task.status = crate::coordination::TaskStatus::InProgress;
        task.session_id = session.into();
        store.create_task(&task).unwrap();
        store
            .add_task_agent_full(
                id,
                "a",
                "implementer",
                Some(session),
                "",
                "active",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
    }

    #[tokio::test]
    async fn worker_attempt_to_message_user_is_private_input_on_the_desk_wake() {
        use crate::tools::{Tool, ToolContext};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snippet.db");
        let store = crate::store::Store::open_cached(&path).unwrap();
        store.create_agent(&agent("a")).unwrap();
        let worker = "test-build-worker";
        store
            .import_session(
                worker,
                "wk",
                &crate::harness::HarnessState::blank("/tmp", None),
                &Default::default(),
            )
            .unwrap();
        store
            .set_session_role(worker, "standard", Some("a"))
            .unwrap();
        store.set_session_managed_by(worker, "agent").unwrap();
        let ctx = ToolContext::new(dir.path())
            .unwrap()
            .with_durable_session_id(worker)
            .with_store_path(path);
        // The internal evidence remains available for follow-up questions, not implicitly posted.
        let evidence = "Healthy after restart. Build unchanged. PID 42. APK not tested on a phone.";
        crate::coordination_tools::SendAgentMessage
            .execute(
                &ctx,
                json!({"to":"human", "body":evidence, "kind":"result"}),
            )
            .await
            .unwrap();
        let private = crate::coordination::direct_thread_id(("session", worker), ("agent", "a"));
        let relay = store
            .recent_direct_thread_events(&private, 4)
            .unwrap()
            .pop()
            .unwrap();
        super::enqueue_direct_for_desk(&store, "a", &relay).unwrap();
        let events = store.list_open_desk_events("a", 10).unwrap();
        let wake = super::desk_events_envelope(&events, &[]);
        assert!(
            wake.contains(crate::prompts::REPORT_REPLY) && wake.contains(evidence),
            "{wake}"
        );
        let public = crate::coordination::direct_thread_id(("human", "local"), ("agent", "a"));
        assert!(
            store
                .recent_direct_thread_events(&public, 4)
                .unwrap()
                .is_empty()
        );

        let ping = crate::mission_tools::PingUser
            .execute(
                &ctx,
                json!({"title": "Built", "message": "APK ready", "kind": "result"}),
            )
            .await
            .unwrap();
        assert_eq!(ping.value["data"]["to"], "desk");

        // Ordinary coordination in the same coalesced thread must not inherit the last
        // message's relay flag. The next question is for the worker, not a public update.
        let peer = store
            .send_direct_message(
                ("session", worker),
                ("agent", "a"),
                "Which fixture?",
                "ordinary",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        super::enqueue_direct_for_desk(&store, "a", &peer).unwrap();
        let events = store.list_open_desk_events("a", 10).unwrap();
        assert_eq!(events.len(), 1);
        assert!(!super::desk_events_envelope(&events, &[]).contains(crate::prompts::REPORT_REPLY));
    }

    #[tokio::test]
    async fn plan_finding_waits_for_owning_desk_and_never_posts_to_the_chat() {
        use crate::coordination::desk_inbox::NewDeskEvent;
        use crate::harness::{HarnessState, HarnessStatus};

        let sandbox = tempfile::tempdir().unwrap();
        let path = sandbox.path().join("snippet.db");
        let mut d = test_daemon();
        std::sync::Arc::get_mut(&mut d).unwrap().store =
            crate::store::Store::open_cached(&path).unwrap();
        let store = &d.store;
        store.create_agent(&agent("a")).unwrap();

        let task_session = "finding-worker";
        let desk_session = "inbox-a";
        let blank = HarnessState::blank("/tmp", None);
        store
            .import_session(task_session, "wk", &blank, &Default::default())
            .unwrap();
        store
            .set_session_role(task_session, "standard", Some("a"))
            .unwrap();
        store.set_session_managed_by(task_session, "agent").unwrap();
        working_task(store, "finding-task", task_session);
        let message = human_says(store, "Follow up on the build", "finding-origin");
        let stamp = "2026-01-01T00:00:00Z";
        super::enqueue_direct_for_desk(store, "a", &message).unwrap();
        let intake = store
            .list_open_desk_events("a", 10)
            .unwrap()
            .into_iter()
            .find(|e| e.source_ref.as_deref() == Some(message.event_id.as_str()))
            .expect("the actual DM intake created a desk event");
        assert_eq!(intake.reply_thread.as_deref(), Some("human"));
        assert_eq!(
            intake.thread_id.as_deref(),
            Some(message.thread_id.as_str())
        );
        store
            .ack_desk_events_via(
                "a",
                &[intake.id],
                "task.start",
                Some("finding-task"),
                &chrono::Utc::now().to_rfc3339(),
            )
            .unwrap();
        let mut busy = blank.clone();
        busy.status = HarnessStatus::Running;
        store
            .import_session(desk_session, "wk", &busy, &Default::default())
            .unwrap();
        let mut desk_rx = fake_session(&d, desk_session).await;
        let mut lead_rx = fake_session(&d, crate::lead::SESSION_ID).await;
        let submit = |change: &str| {
            let req = serde_json::from_value(json!({
                "session_id":task_session, "tool":"progress.report",
                "arguments":{
                    "summary":change,
                    "finding":{"proof":"verified","evidence":"Restart smoke test failed","open":"Choose the release gate"}
                }
            })).unwrap();
            let d = d.clone();
            async move {
                let res = crate::serve::tool_routes::run_tool(State(d), Json(req)).await;
                let status = res.status();
                let body = axum::body::to_bytes(res.into_body(), 64 * 1024)
                    .await
                    .unwrap();
                assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
                serde_json::from_slice::<serde_json::Value>(&body).unwrap()
            }
        };
        let first = submit("Retry loses the upload").await;
        let repeat = submit("  Retry loses the upload  ").await;
        assert_eq!(first, repeat);
        submit("Fix belongs in the daemon").await;
        let open = store.list_open_desk_events("a", 10).unwrap();
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].payload["count"], 2);
        assert_eq!(
            open[0].reply_thread.as_deref(),
            Some(message.thread_id.as_str())
        );

        let later = (chrono::Utc::now() + chrono::Duration::minutes(2)).to_rfc3339();
        super::present_desk_batches(&d, &later).await;
        assert!(
            desk_rx.try_recv().is_err(),
            "do not steer a desk mid-turn even past normal hold"
        );
        // Holding the finding must not swallow a separate ask that needs the desk.
        let ask = store
            .enqueue_desk_event(
                &NewDeskEvent {
                    agent_id: "a".into(),
                    kind: "question".into(),
                    wake: true,
                    summary: "Decide the build target".into(),
                    payload: Some(json!({"awaits_reply":true})),
                    ..Default::default()
                },
                stamp,
            )
            .unwrap();
        super::present_desk_batches(&d, &later).await;
        let LoopInput::UserMessage(other) = desk_rx.try_recv().expect("separate ask is not held")
        else {
            panic!("normal ask used an unexpected input type");
        };
        assert!(other.contains("Decide the build target"), "{other}");
        assert!(!other.contains("kind=\"plan_finding\""), "{other}");
        assert!(
            !other.contains("plan_finding"),
            "a held finding must not leak through now-state: {other}"
        );
        store.ack_desk_events("a", &[ask.id], &later).unwrap();

        store
            .import_session(desk_session, "wk", &blank, &Default::default())
            .unwrap();
        super::present_desk_batches(&d, &later).await;
        let LoopInput::UserMessage(text) = desk_rx.try_recv().expect("owning desk got normal wake")
        else {
            panic!("plan findings never send an interrupt");
        };
        assert!(text.contains("kind=\"plan_finding\""), "{text}");
        assert!(text.contains("2 plan-changing findings"), "{text}");
        assert!(text.contains("Fix belongs in the daemon"), "{text}");
        assert!(
            text.contains("Evidence (verified): Restart smoke test failed"),
            "{text}"
        );
        assert!(
            text.contains("Still open: Choose the release gate"),
            "{text}"
        );
        assert!(
            text.contains(&format!("reply_thread=\"{}\"", message.thread_id)),
            "{text}"
        );
        assert!(desk_rx.try_recv().is_err());
        assert!(lead_rx.try_recv().is_err());
        assert_eq!(
            store
                .recent_direct_thread_events(&message.thread_id, 10)
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            store.get_task("finding-task").unwrap().unwrap().status,
            crate::coordination::TaskStatus::InProgress
        );
        let board = store.read_board("a", &Default::default(), 10).unwrap();
        assert_eq!(board.iter().filter(|row| row.kind == "progress").count(), 2);

        // Restart recovery re-presents one unresolved inbox row, not two
        // findings and not another board write.
        assert_eq!(store.requeue_inflight_desk_events().unwrap(), 1);
        super::present_desk_batches(&d, &later).await;
        assert!(matches!(desk_rx.try_recv(), Ok(LoopInput::UserMessage(_))));
        store
            .ack_desk_events("a", &[open[0].id.clone()], &later)
            .unwrap();
        super::present_desk_batches(&d, &later).await;
        assert!(desk_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn missed_group_posts_wake_nobody_and_show_as_one_line_without_text() {
        let d = test_daemon();
        for id in ["a", "b"] {
            d.store.create_agent(&agent(id)).unwrap();
        }
        let group = d
            .store
            .create_group(
                "build",
                ("human", "human"),
                &["a".into(), "b".into()],
                None,
                "2026-01-01T00:00:00Z",
            )
            .unwrap()
            .id;
        d.store
            .set_unread_mode("a", crate::coordination::unread::UnreadMode::On)
            .unwrap();
        let mut desk_rx = fake_session(&d, "inbox-a").await;
        for n in 0..100 {
            d.store
                .post_group_message(
                    &group,
                    ("agent", "b"),
                    &format!("private body {n}"),
                    &[],
                    None,
                    &format!("k{n}"),
                    "2026-01-01T00:00:00Z",
                )
                .unwrap();
        }
        let after = (chrono::Utc::now() + chrono::Duration::seconds(35)).to_rfc3339();
        super::present_desk_batches(&d, &after).await;
        assert!(desk_rx.try_recv().is_err(), "unread wakes nobody");

        let event = human_says(&d.store, "how is it going", "k1");
        super::enqueue_direct_for_desk(&d.store, "a", &event).unwrap();
        super::present_desk_batches(&d, &after).await;
        let LoopInput::UserMessage(text) = desk_rx.try_recv().expect("the message wakes the desk")
        else {
            panic!("expected a steer");
        };
        assert_eq!(text.matches(&group).count(), 1, "{text}");
        assert!(
            text.contains(&format!("- build {group}: 100 missed #1-100, newest ")),
            "{text}"
        );
        assert!(!text.contains("private body"), "{text}");
        assert!(text.contains("user_waiting=\"yes\""), "{text}");
        assert!(text.find("unread, awareness only").unwrap() < text.find("<desk_events").unwrap());
        assert!(desk_rx.try_recv().is_err());
        let unread = d.store.group_unread("a", &Default::default()).unwrap();
        assert_eq!(unread[0].posts, 100);

        d.store
            .mark_group_read_through("a", &group, 100, true)
            .unwrap();
        let post = d
            .store
            .post_group_message(
                &group,
                ("human", "human"),
                "shown live",
                &["a".into()],
                None,
                "live",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        d.store
            .enqueue_desk_event(
                &crate::coordination::desk_inbox::NewDeskEvent {
                    agent_id: "a".into(),
                    kind: "group".into(),
                    thread_id: Some(group.clone()),
                    summary: format!("[build] human [msg:{}]: shown live", post.event_id),
                    wake: true,
                    ..Default::default()
                },
                &after,
            )
            .unwrap();
        super::present_desk_batches(&d, &after).await;
        let LoopInput::UserMessage(text) = desk_rx.try_recv().expect("the post wakes the desk")
        else {
            panic!("expected a steer");
        };
        assert!(text.contains("shown live"), "{text}");
        assert!(!text.contains("unread, awareness only"), "{text}");
    }

    #[tokio::test]
    async fn human_dm_goes_to_the_desk_even_with_one_working_task() {
        let d = test_daemon();
        d.store.create_agent(&agent("a")).unwrap();
        working_task(&d.store, "t1", "task-session");
        let mut task_rx = fake_session(&d, "task-session").await;
        let mut desk_rx = fake_session(&d, "inbox-a").await;
        let event = human_says(&d.store, "how is it going", "k1");
        super::deliver_direct(
            &d,
            &crate::coordination::PendingDirectMessage {
                event: event.clone(),
                recipient_kind: "agent".into(),
                recipient_id: "a".into(),
            },
        )
        .await
        .unwrap();
        assert!(
            task_rx.try_recv().is_err(),
            "the task session hears it only through the desk"
        );
        assert!(
            desk_rx.try_recv().is_err(),
            "desk DM waits in desk_inbox for the next sweep"
        );
        let after = (chrono::Utc::now() + chrono::Duration::seconds(35)).to_rfc3339();
        super::present_desk_batches(&d, &after).await;
        match desk_rx.try_recv().expect("desk got the batch") {
            LoopInput::UserMessage(text) => {
                assert!(text.contains("<desk_events"), "{text}");
                assert!(text.contains("how is it going"), "{text}");
                assert!(text.contains("reply_thread=\"human\""), "{text}");
            }
            other => panic!("expected the batch on the desk, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_long_forward_reaches_desks_reads_and_task_sessions_with_its_file() {
        use crate::tools::Tool;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snippet.db");
        let mut d = test_daemon();
        std::sync::Arc::get_mut(&mut d).unwrap().store =
            crate::store::Store::open_cached(&path).unwrap();
        for id in ["a", "b"] {
            d.store.create_agent(&agent(id)).unwrap();
        }
        d.store
            .import_session(
                "task-session",
                "wk",
                &crate::harness::HarnessState::blank("/tmp", None),
                &Default::default(),
            )
            .unwrap();
        working_task(&d.store, "t1", "task-session");
        let mut task_rx = fake_session(&d, "task-session").await;
        let mut desk_rx = fake_session(&d, "inbox-b").await;

        let marker = "[attached file — Q3 report.pdf; read it at this exact path: /u/0a1b.pdf]";
        let original = human_says(
            &d.store,
            &format!("start {}\n\n{marker}", "x".repeat(1600)),
            "k-long",
        );
        let ctx = crate::tools::ToolContext::new(dir.path())
            .unwrap()
            .with_durable_session_id("inbox-a")
            .with_store_path(path)
            .with_agent_id("a");
        for (to, kind, id) in [("b", "agent", "b"), ("task:t1", "session", "task-session")] {
            crate::coordination_tools::SendAgentMessage
                .execute(
                    &ctx,
                    json!({"to": to, "forward": original.event_id, "body": "please check"}),
                )
                .await
                .unwrap();
            let thread = crate::coordination::direct_thread_id(("agent", "a"), (kind, id));
            let event = d
                .store
                .recent_direct_thread_events(&thread, 1)
                .unwrap()
                .pop()
                .unwrap();
            super::deliver_direct(
                &d,
                &crate::coordination::PendingDirectMessage {
                    event,
                    recipient_kind: kind.into(),
                    recipient_id: id.into(),
                },
            )
            .await
            .unwrap();
        }
        let after = (chrono::Utc::now() + chrono::Duration::seconds(35)).to_rfc3339();
        super::present_desk_batches(&d, &after).await;
        for rx in [&mut desk_rx, &mut task_rx] {
            let got = format!("{:?}", rx.try_recv().expect("delivered"));
            assert!(got.contains("please check"), "{got}");
            assert!(got.contains("start xxx"), "{got}");
            assert!(got.contains(marker), "{got}");
        }

        let read = crate::coordination_tools::ReadAgentThread
            .execute(&ctx, json!({"peer": "b"}))
            .await
            .unwrap();
        let message = &read.value["data"]["messages"][0];
        assert_eq!(message["body"], "please check");
        assert_eq!(message["forwarded_from"]["event_id"], original.event_id);
        let text = message["forwarded_from"]["text"].as_str().unwrap();
        assert!(text.ends_with(marker), "{text}");
    }

    #[tokio::test]
    async fn two_working_tasks_leave_the_message_with_the_desk() {
        let d = test_daemon();
        d.store.create_agent(&agent("a")).unwrap();
        working_task(&d.store, "t1", "s-one");
        working_task(&d.store, "t2", "s-two");
        let mut rx = fake_session(&d, "s-one").await;
        let mut desk_rx = fake_session(&d, "inbox-a").await;
        let event = human_says(&d.store, "hello", "k1");
        super::deliver_direct(
            &d,
            &crate::coordination::PendingDirectMessage {
                event: event.clone(),
                recipient_kind: "agent".into(),
                recipient_id: "a".into(),
            },
        )
        .await
        .unwrap();
        assert!(rx.try_recv().is_err());
        assert!(
            desk_rx.try_recv().is_err(),
            "waits in desk_inbox for the next sweep"
        );
        let after = (chrono::Utc::now() + chrono::Duration::seconds(35)).to_rfc3339();
        super::present_desk_batches(&d, &after).await;
        match desk_rx.try_recv().expect("desk got the batch") {
            LoopInput::UserMessage(text) => {
                assert!(text.contains("<desk_events"), "{text}");
                assert!(text.contains("hello"), "{text}");
                assert!(text.contains("now:"), "{text}");
                let now_pos = text.find("now:").unwrap();
                let batch_pos = text.find("<desk_events").unwrap();
                assert!(now_pos < batch_pos, "{text}");
            }
            other => panic!("unexpected desk input: {other:?}"),
        }

        // Desk forwards the human message to s-one with about_thread; turn-end reply lands in event.thread_id.
        let mut extra = serde_json::Map::new();
        extra.insert("about_task".into(), json!("t1"));
        extra.insert("about_thread".into(), json!(event.thread_id));
        extra.insert(
            "forwarded_from".into(),
            json!({
                "event_id": event.event_id,
                "thread_id": event.thread_id,
                "actor_kind": "human",
                "actor_id": "local",
            }),
        );
        let forwarded = d
            .store
            .send_direct_message_typed(
                ("agent", "a"),
                ("session", "unindexed-task-session"),
                "handle this",
                "k-fwd",
                "2026-01-01T00:00:01Z",
                Some("inbox-a"),
                None,
                Some("t1"),
                extra,
            )
            .unwrap();
        let fwd_env = direct_message_envelope(&forwarded, &[]);
        assert_eq!(
            crate::envelope::child_attrs(&fwd_env, "forwarded")
                .into_iter()
                .find(|(k, _)| k == "from")
                .map(|(_, v)| v)
                .as_deref(),
            Some("human:local"),
            "{fwd_env}"
        );
        assert_eq!(
            crate::envelope::attr(&fwd_env, "about_thread").as_deref(),
            Some("direct:agent:a|human:local")
        );
        assert_eq!(
            crate::envelope::attr(&fwd_env, "reply_to").as_deref(),
            Some("human")
        );
        assert!(
            !fwd_env.contains("reply_to=\"session:inbox-a\""),
            "{fwd_env}"
        );
        assert!(
            fwd_env.contains("plain reply text is not delivered"),
            "{fwd_env}"
        );
        assert_eq!(
            super::human_dm_thread(&fwd_env),
            Some(event.thread_id.clone())
        );

        let mut task_state = crate::harness::HarnessState::blank("/tmp", None);
        task_state.human_waiting.push(crate::harness::HumanWait {
            thread_id: event.thread_id.clone(),
            since: "s".into(),
            steered: false,
        });
        task_state.events.push(E::UserInput { text: fwd_env });
        task_state.events.push(E::AssistantText {
            text: "Handled in task t1.".into(),
            quiet: false,
        });
        // Even on an unindexed session where relay_identity would fall back to `snippet`,
        // about_thread routes the reply back to the original human↔agent thread.
        super::relay_desk_reply(&d.store, "unindexed-task-session", &mut task_state);
        assert!(task_state.human_waiting.is_empty());

        // A later lane-result or watch wake (with human_waiting empty) must not relay again.
        task_state.events.push(E::Steer {
            text: "[lane_report] lane-1 finished".into(),
        });
        task_state.events.push(E::AssistantText {
            text: "Follow-up from lane wake.".into(),
            quiet: false,
        });
        super::relay_desk_reply(&d.store, "unindexed-task-session", &mut task_state);

        let thread_events = d
            .store
            .recent_direct_thread_events(&event.thread_id, 10)
            .unwrap();
        assert_eq!(
            thread_events.len(),
            1,
            "nothing is posted into the desk's chat"
        );
        let to_desk = d
            .store
            .recent_direct_thread_events(
                &crate::coordination::direct_thread_id(
                    ("session", "unindexed-task-session"),
                    ("agent", "a"),
                ),
                10,
            )
            .unwrap();
        let told = to_desk
            .iter()
            .filter(|e| e.payload["auto"] == "session_no_reply")
            .count();
        assert_eq!(told, 1, "the forwarding desk is told once");
    }

    #[tokio::test]
    async fn desk_envelope_reports_none_when_agent_has_no_open_tasks() {
        let d = test_daemon();
        d.store.create_agent(&agent("a")).unwrap();
        let mut desk_rx = fake_session(&d, "inbox-a").await;
        let event = human_says(&d.store, "anyone there?", "k-none");
        super::deliver_direct(
            &d,
            &crate::coordination::PendingDirectMessage {
                event,
                recipient_kind: "agent".into(),
                recipient_id: "a".into(),
            },
        )
        .await
        .unwrap();
        assert!(
            desk_rx.try_recv().is_err(),
            "waits in desk_inbox for the next sweep"
        );
        let after = (chrono::Utc::now() + chrono::Duration::seconds(35)).to_rfc3339();
        super::present_desk_batches(&d, &after).await;
        match desk_rx.try_recv().expect("desk got the batch") {
            LoopInput::UserMessage(text) => {
                assert!(text.contains("<desk_events"), "{text}");
                assert_eq!(text.matches("anyone there?").count(), 1, "{text}");
                assert!(!text.contains("now:"), "{text}");
            }
            other => panic!("unexpected desk input: {other:?}"),
        }
    }

    #[test]
    fn harness_notices_carry_system_flag_and_do_not_update_agent_last_dm() {
        let store = crate::store::Store::open_in_memory().unwrap();
        store.create_agent(&agent("a")).unwrap();
        let human = human_says(&store, "real human message", "k-real");
        assert_eq!(
            store.agent_last_messages().unwrap()["a"].text,
            "real human message"
        );

        let mut state = crate::harness::HarnessState::blank("/tmp", None);
        state.human_waiting.push(crate::harness::HumanWait {
            thread_id: human.thread_id.clone(),
            since: "s".into(),
            steered: false,
        });
        state.events.push(E::UserInput {
            text: "<direct_message thread_id=\"direct:agent:a|human:local\" from_kind=\"human\" reply_to=\"human\">\n<body>real human message</body>\n</direct_message>".into(),
        });
        state.events.push(E::ToolCall {
            tool_name: "bash".into(),
            arguments: json!({}),
        });
        super::relay_desk_reply(&store, "inbox-a", &mut state);

        state.human_waiting.push(crate::harness::HumanWait {
            thread_id: human.thread_id.clone(),
            since: "s2".into(),
            steered: false,
        });
        super::relay_restart(&store, "inbox-a", &state);

        let events = store
            .recent_direct_thread_events(&human.thread_id, 10)
            .unwrap();
        assert_eq!(events.len(), 2, "a desk's own silent turn posts no notice");
        assert_eq!(
            events[1].payload["body"],
            "Snippet restarted while Scout was answering; it will pick this up."
        );
        assert_eq!(events[1].payload["system"], json!(true));
        assert_eq!(events[1].payload["kind"], json!("notice"));
        assert_eq!(
            store.agent_last_messages().unwrap()["a"].text,
            "real human message"
        );
    }

    #[test]
    fn about_thread_only_honours_human_agent_direct_threads_and_history_drops_system() {
        assert_eq!(
            super::agent_from_thread_id("direct:agent:scout|human:local"),
            Some("scout".into())
        );
        assert_eq!(super::agent_from_thread_id("task:t1"), None);
        assert_eq!(
            super::agent_from_thread_id("direct:human:local|session:s1"),
            None
        );

        let bogus_env = "<direct_message thread_id=\"direct:agent:a|session:s1\" from_kind=\"agent\" reply_to=\"session:inbox-a\" about_thread=\"task:t1\">\n<body>hi</body>\n</direct_message>";
        assert_eq!(super::envelope_about_thread(bogus_env), None);
        assert_eq!(super::human_dm_thread(bogus_env), None);

        let mut notice = event(2, "a", "finished this turn without a reply", "human:local");
        notice.payload["system"] = json!(true);
        let mut real = event(1, "local", "hello", "agent:a");
        real.actor_kind = "human".into();
        let digest_env =
            direct_message_envelope(&event(3, "local", "follow up", "agent:a"), &[real, notice]);
        assert!(digest_env.contains("hello"));
        assert!(!digest_env.contains("finished this turn without a reply"));
    }

    #[tokio::test]
    async fn desk_open_tasks_envelope_sanitizes_multiline_titles() {
        let d = test_daemon();
        d.store.create_agent(&agent("a")).unwrap();
        let mut task = crate::coordination::Task::filed_by_human(
            "t-multi".into(),
            "Line one\nLine\t\ttwo\r\nLine three".into(),
            "d".into(),
            "s1".into(),
            0,
            "2026-01-01T00:00:00Z".into(),
        );
        task.status = crate::coordination::TaskStatus::InProgress;
        task.session_id = "sess-multi".into();
        d.store.create_task(&task).unwrap();
        d.store
            .add_task_agent_full(
                "t-multi",
                "a",
                "implementer",
                Some("sess-multi"),
                "",
                "active",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        let env = direct_message_envelope(&human_says(&d.store, "status?", "k-multi"), &[]);
        let out = super::desk_open_tasks_envelope(&d.store, "a", env);
        assert!(
            out.contains(
                "  t-multi  in_progress  Line one Line two Line three  session:sess-multi\n"
            ),
            "{out}"
        );
    }

    #[tokio::test]
    async fn deliver_direct_ensures_inbox_when_held_session_loop_finished() {
        let d = test_daemon();
        d.store.create_agent(&agent("a")).unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let join = tokio::spawn(async { Ok(HarnessState::blank("/tmp", None)) });
        while !join.is_finished() {
            tokio::task::yield_now().await;
        }
        d.sessions.lock().await.insert(
            "inbox-a".into(),
            crate::serve::LiveSession {
                input_tx: tx,
                join,
                state_path: std::path::PathBuf::new(),
                profile: None,
                stream: std::sync::Arc::new(std::sync::Mutex::new(
                    crate::llm::StreamBuffer::default(),
                )),
                parking: Default::default(),
                terms: crate::term::SessionTerms::new(std::env::temp_dir()),
            },
        );
        assert!(!d.store.has_conversation("inbox-a").unwrap());
        let ev = human_says(&d.store, "wake up", "k-finished");
        super::deliver_direct(
            &d,
            &crate::coordination::PendingDirectMessage {
                event: ev,
                recipient_kind: "agent".into(),
                recipient_id: "a".into(),
            },
        )
        .await
        .unwrap();
        let after = (chrono::Utc::now() + chrono::Duration::seconds(35)).to_rfc3339();
        super::present_desk_batches(&d, &after).await;
        assert!(d.store.has_conversation("inbox-a").unwrap());
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn reaction_to_idle_session_delivers_no_loop_input() {
        let d = test_daemon();
        let mut idle_rx = fake_session(&d, "idle-s").await;
        let mut reaction_ev = event(1, "local", "", "agent:a");
        reaction_ev.payload["reaction"] = json!("thumbs_up");
        reaction_ev.payload["kind"] = json!("reaction");
        reaction_ev.payload["reply_to"] = json!("evt-1");
        let reaction_env = direct_message_envelope(&reaction_ev, &[]);

        super::deliver_by_urgency(
            &d,
            "idle-s",
            reaction_env.clone(),
            &reaction_ev.payload,
            true,
        )
        .await
        .unwrap();
        assert!(
            idle_rx.try_recv().is_err(),
            "reaction must not wake an idle session"
        );

        let mut busy_rx = fake_busy_session(&d, "busy-react").await;
        super::deliver_by_urgency(&d, "busy-react", reaction_env, &reaction_ev.payload, true)
            .await
            .unwrap();
        assert!(
            matches!(busy_rx.try_recv(), Ok(LoopInput::Queue(_))),
            "reaction to busy session still queues"
        );
    }

    #[tokio::test]
    async fn reacting_to_a_lead_question_is_recorded_but_does_not_wake_lead() {
        let d = test_daemon();
        let lead = crate::lead::SESSION_ID;
        d.store.create_agent(&agent(lead)).unwrap();
        let mut rx = fake_session(&d, lead).await;
        let question = d
            .store
            .send_direct_message_typed(
                ("agent", lead),
                ("human", "local"),
                "Which file do you mean?",
                "question",
                "2026-01-01T00:00:00Z",
                None,
                None,
                None,
                serde_json::Map::from_iter([("kind".into(), json!("question"))]),
            )
            .unwrap();
        let request = serde_json::from_value(json!({
            "from_kind": "human", "from_id": "local",
            "to_kind": "agent", "to_id": lead,
            "reply_to": question.event_id, "reaction": "thumbs_up",
        }))
        .unwrap();
        let response = super::direct_send_message(State(d.clone()), Json(request)).await;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let delivery = d
            .store
            .list_pending_direct_deliveries(10, "9999")
            .unwrap()
            .into_iter()
            .find(|m| m.recipient_kind == "agent")
            .unwrap();
        assert_eq!(delivery.event.payload["reaction"], "thumbs_up");
        super::deliver_direct(&d, &delivery).await.unwrap();
        assert!(
            rx.try_recv().is_err(),
            "an acknowledgment must not wake Lead as an answer"
        );
        assert_eq!(
            d.store
                .latest_open_desk_question(lead)
                .unwrap()
                .unwrap()
                .event_id,
            question.event_id
        );
    }

    #[test]
    fn a_reply_from_a_task_session_carries_the_task() {
        let store = crate::store::Store::open_in_memory().unwrap();
        store.create_agent(&agent("a")).unwrap();
        working_task(&store, "t1", "task-session");
        let mut state = crate::harness::HarnessState::blank("/tmp", None);
        state.human_waiting.push(crate::harness::HumanWait {
            thread_id: "t".into(),
            since: "s".into(),
            steered: true,
        });
        state.events.push(E::UserInput { text: "<direct_message thread_id=\"t\" from_kind=\"human\" reply_to=\"human\">\n<body>hi</body>\n</direct_message>".into() });
        state.events.push(E::AssistantText {
            text: "Almost done.".into(),
            quiet: false,
        });
        super::relay_desk_reply(&store, "task-session", &mut state);
        // No session row: the identity comes from the task's roster, not the fallback.
        let thread =
            crate::coordination::direct::direct_thread_id(("agent", "a"), ("human", "local"));
        let sent = store.recent_direct_thread_events(&thread, 5).unwrap();
        assert!(sent.is_empty(), "no notice in the desk's chat");
        assert!(state.human_waiting.is_empty());
    }

    #[test]
    fn stop_commands_are_recognised() {
        for cmd in [
            "stop",
            "Stop now.",
            "hold on",
            "stop the deploy",
            "stop that",
            "wait!",
            "pause",
            "cancel that.",
            "abort",
        ] {
            assert!(super::is_stop_command(cmd), "expected stop command: {cmd}");
        }
        for non_stop in [
            "stop words are tricky in this sentence and keep going anyway",
            "Stop button color looks wrong",
            "stop the deployment?",
            "please continue",
            "stopping by to check status",
            "",
        ] {
            assert!(
                !super::is_stop_command(non_stop),
                "expected non-stop: {non_stop}"
            );
        }
    }

    async fn fake_busy_session(
        d: &super::Shared,
        id: &str,
    ) -> tokio::sync::mpsc::UnboundedReceiver<LoopInput> {
        let mut state = HarnessState::blank("/tmp", None);
        state.status = crate::harness::HarnessStatus::Running;
        d.store
            .import_session(
                id,
                "ws",
                &state,
                &crate::conversations::SessionExtras::default(),
            )
            .unwrap();
        fake_session(d, id).await
    }

    #[tokio::test]
    async fn deliver_by_urgency_steers_human_and_agent_and_interrupts_on_stop() {
        let d = test_daemon();
        let mut rx = fake_busy_session(&d, "busy-s").await;

        let human_ev = event(1, "local", "use sqlite instead", "agent:a");
        let human_env = direct_message_envelope(&human_ev, &[]);
        super::deliver_by_urgency(&d, "busy-s", human_env, &human_ev.payload, true)
            .await
            .unwrap();
        let (input, source) = rx
            .try_recv()
            .expect("human normal message delivered")
            .unwrap_source();
        let source = source.expect("human steer carries compaction provenance");
        assert_eq!(
            source.human_direction.as_deref(),
            Some("use sqlite instead")
        );
        assert!(source.by.is_empty() && source.via.is_empty());
        match input {
            LoopInput::UserMessage(text) => {
                assert!(
                    text.contains("<note>steer: the user wrote while you were working; let it shape your very next step and acknowledge it in one line."),
                    "{text}"
                );
            }
            other => panic!("expected UserMessage steer, got {other:?}"),
        }
        assert!(rx.try_recv().is_err());

        let mut agent_ev = event(2, "peer", "status update", "agent:a");
        agent_ev.actor_kind = "agent".into();
        let agent_env = direct_message_envelope(&agent_ev, &[]);
        super::deliver_by_urgency(&d, "busy-s", agent_env, &agent_ev.payload, false)
            .await
            .unwrap();
        match rx.try_recv().expect("agent normal message steers") {
            LoopInput::UserMessage(text) => {
                assert!(text.contains("<body>status update</body>"), "{text}");
                assert!(
                    text.contains("<note>steer: a colleague wrote while you were working;"),
                    "{text}"
                );
            }
            other => panic!("expected a steer for agent normal message, got {other:?}"),
        }
        assert!(rx.try_recv().is_err());

        let design = event(3, "local", "Stop button color looks wrong", "agent:a");
        let env = direct_message_envelope(&design, &[]);
        super::deliver_by_urgency(&d, "busy-s", env, &design.payload, true)
            .await
            .unwrap();
        let (input, _) = rx.try_recv().expect("ordinary steer").unwrap_source();
        assert!(
            matches!(input, LoopInput::UserMessage(text) if text.contains("Stop button color looks wrong") && text.contains("steer:"))
        );
        assert!(
            rx.try_recv().is_err(),
            "a Stop button discussion is not an interruption"
        );

        let stop_ev = event(4, "local", "stop now", "agent:a");
        let stop_env = direct_message_envelope(&stop_ev, &[]);
        super::deliver_by_urgency(&d, "busy-s", stop_env, &stop_ev.payload, true)
            .await
            .unwrap();
        assert!(matches!(
            rx.try_recv().expect("interrupt first"),
            LoopInput::Interrupt
        ));
        let (input, source) = rx.try_recv().expect("stop message second").unwrap_source();
        assert_eq!(
            source.and_then(|s| s.human_direction).as_deref(),
            Some("stop now")
        );
        match input {
            LoopInput::UserMessage(text) => {
                assert!(
                    text.contains("<note>stop: the user asked you to stop; report where you stopped and what is left, then wait."),
                    "{text}"
                );
            }
            other => panic!("expected UserMessage after Interrupt, got {other:?}"),
        }
        assert!(rx.try_recv().is_err());
    }

    fn force_quiet_hours(store: &crate::store::Store, quiet: bool) {
        use chrono::Timelike;
        let now_utc_hour = chrono::Utc::now().hour() as i32;
        // Shift user local clock to 02:00 (inside 22:00..08:00) or 13:00 (outside 22:00..08:00).
        let target_hour = if quiet { 2 } else { 13 };
        let mut diff_hours = target_hour - now_utc_hour;
        if diff_hours > 12 {
            diff_hours -= 24;
        } else if diff_hours < -12 {
            diff_hours += 24;
        }
        crate::mission_autonomy::update_in(store, |st| {
            st.settings.quiet_start = Some("22:00".into());
            st.settings.quiet_end = Some("08:00".into());
            st.settings.utc_offset_minutes = Some(diff_hours * 60);
        })
        .unwrap();
    }

    #[tokio::test]
    async fn agent_reach_routes_tool_and_non_mc_ping_user_work_end_to_end() {
        use crate::tools::{Tool, ToolContext};
        use axum::body::to_bytes;

        let d = test_daemon();
        let agent_id = "reach-route-worker";
        d.store
            .create_agent(&crate::coordination::types::Agent {
                id: agent_id.into(),
                display_name: "Route Worker".into(),
                handle: agent_id.into(),
                kind: crate::coordination::types::AgentKind::Worker,
                status: crate::coordination::types::AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();

        let missing = crate::serve::agent_routes::get_agent_reach(
            State(d.clone()),
            axum::extract::Path("ghost".into()),
        )
        .await;
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);

        let get_resp = crate::serve::agent_routes::get_agent_reach(
            State(d.clone()),
            axum::extract::Path(agent_id.into()),
        )
        .await;
        assert_eq!(get_resp.status(), StatusCode::OK);
        let initial: serde_json::Value =
            serde_json::from_slice(&to_bytes(get_resp.into_body(), 16 * 1024).await.unwrap())
                .unwrap();
        assert_eq!(initial["agent_id"], agent_id);
        assert_eq!(initial["policy"]["question"], json!(["push", "chat"]));
        assert_eq!(initial["channels"]["push"]["enabled"], true);
        assert_eq!(initial["channels"]["voice"]["enabled"], false);

        let put_resp = crate::serve::agent_routes::put_agent_reach(
            State(d.clone()),
            axum::extract::Path(agent_id.into()),
            Json(json!({
                "channels": { "push": { "enabled": false, "quiet_hours": true } },
                "policy": { "question": ["push", "chat"], "result": ["chat"] }
            })),
        )
        .await;
        assert_eq!(put_resp.status(), StatusCode::OK);
        let updated: serde_json::Value =
            serde_json::from_slice(&to_bytes(put_resp.into_body(), 16 * 1024).await.unwrap())
                .unwrap();
        assert_eq!(updated["channels"]["push"]["enabled"], false);

        // Verify reach_policy tool and non-Mission-Control ping_user on a file-backed store.
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("reach-tool.sqlite");
        let file_store = crate::store::Store::open(&db_path).unwrap();
        file_store
            .create_agent(&crate::coordination::types::Agent {
                id: agent_id.into(),
                display_name: "Route Worker".into(),
                handle: agent_id.into(),
                kind: crate::coordination::types::AgentKind::Worker,
                status: crate::coordination::types::AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        force_quiet_hours(&file_store, false);

        let ctx = ToolContext::new(dir.path().to_path_buf())
            .unwrap()
            .with_store_path(db_path.clone())
            .with_agent_id(agent_id);

        let tool = crate::mission_tools::ReachPolicyTool;
        let got = tool.execute(&ctx, json!({"action": "get"})).await.unwrap();
        assert_eq!(got.value["data"]["agent_id"], agent_id);
        assert_eq!(got.value["data"]["channels"]["push"]["enabled"], true);

        let set_res = tool
            .execute(
                &ctx,
                json!({"action": "set", "channel": "push", "enabled": false}),
            )
            .await
            .unwrap();
        assert_eq!(set_res.value["data"]["channels"]["push"]["enabled"], false);

        let mut dev_rx = crate::session::subscribe_device_events();
        let ping_res = crate::mission_tools::PingUser
            .execute(
                &ctx,
                json!({"title": "Need input", "message": "Pick option A or B?", "kind": "decision"}),
            )
            .await
            .unwrap();
        assert_eq!(ping_res.value["data"]["ping"], "chat");
        assert_eq!(ping_res.value["data"]["reason"], "disabled");
        assert_eq!(ping_res.value["data"]["used"], json!(["chat"]));
        let quiet_res = crate::mission_tools::PingUser
            .execute(
                &ctx,
                json!({"title":"Progress","message":"Still working.","kind":"update"}),
            )
            .await
            .unwrap();
        assert_eq!(quiet_res.value["data"]["ping"], "not_sent");
        assert_eq!(quiet_res.value["data"]["used"], json!([]));
        assert_eq!(quiet_res.value["data"]["held"], json!([]));
        assert_eq!(
            quiet_res.value["data"]["note"],
            "No message or phone notification was sent."
        );
        while let Ok(ev) = dev_rx.try_recv() {
            assert!(
                !(ev["kind"] == "ping" && ev["agent"] == agent_id),
                "disabled push must not emit ping"
            );
        }

        let identity = crate::session::minimal_inbox_identity(agent_id);
        let prompt = crate::prompts::specialized_coordination_prompt(
            crate::prompts::SpecializedAgentPromptContext {
                agent_id,
                identity: &identity,
                identity_path: None,
                context: &crate::prompts::PromptContext::default(),
            },
        );
        let tools = crate::session::coordination_tool_registry(None);
        let desk_cli = crate::surface::desk_cli_definitions(&tools.definitions());
        for name in ["reach_policy", "task.start", "loose.update"] {
            assert!(desk_cli.iter().any(|tool| tool.name == name));
            assert!(prompt.contains(name));
        }
    }

    fn waiting_question_state() -> crate::harness::HarnessState {
        let mut state = crate::harness::HarnessState::blank("/tmp", None);
        state.status = crate::harness::HarnessStatus::WaitingForInput;
        state.pending_question = Some(json!({
            "questions": [
                {"id": "q0", "text": "Ship now or wait for review?", "header": "Deploy", "answer_kind": {"kind": "yes_no"}},
                {"id": "q1", "text": "Which channel?", "answer_kind": {"kind": "free_text"}},
            ],
            "context": null,
        }));
        state.events.push(E::UserQuestion {
            questions: state.pending_question.clone().unwrap(),
        });
        state
    }

    fn import_waiting_session(
        store: &crate::store::Store,
        id: &str,
        agent_id: &str,
        state: &crate::harness::HarnessState,
    ) {
        store
            .import_session(
                id,
                "wk",
                state,
                &crate::conversations::SessionExtras {
                    agent_id: Some(agent_id.to_string()),
                    ..Default::default()
                },
            )
            .unwrap();
    }

    fn thread_events(
        store: &crate::store::Store,
        agent_id: &str,
    ) -> Vec<crate::coordination::types::CoordinationEvent> {
        let thread = crate::coordination::direct_thread_id(
            ("agent", agent_id),
            ("human", crate::coordination::LOCAL_HUMAN_ID),
        );
        store.recent_direct_thread_events(&thread, 50).unwrap()
    }

    #[test]
    fn stops_reach_the_desk_by_why_not_by_round_count() {
        use crate::harness::{HarnessStatus, StatusWhy, transition};
        let store = crate::store::Store::open_in_memory().unwrap();
        let mut idle = crate::harness::HarnessState::blank("/tmp", None);
        idle.events.push(E::AssistantText {
            text: "Done.".into(),
            quiet: false,
        });
        store
            .import_session("sess-short", "wk", &idle, &Default::default())
            .unwrap();
        store.set_session_managed_by("sess-short", "agent").unwrap();
        let stops = |store: &crate::store::Store| {
            let thread = crate::coordination::direct_thread_id(
                ("agent", "snippet"),
                ("session", "sess-short"),
            );
            store
                .recent_direct_thread_events(&thread, 50)
                .unwrap()
                .len()
        };
        for why in [
            StatusWhy::Reported,
            StatusWhy::Interrupted,
            StatusWhy::Limit { resets_at: None },
        ] {
            transition(&mut idle, HarnessStatus::Idle, Some(why));
            super::relay_stop(&store, "sess-short", "idle", &idle);
        }
        assert_eq!(
            stops(&store),
            0,
            "reported, interrupted and limited stops stay quiet"
        );

        super::relay_stop(
            &store,
            "sess-short",
            "waiting_for_input",
            &waiting_question_state(),
        );
        assert_eq!(
            stops(&store),
            1,
            "a pending question always reaches the desk"
        );

        idle.events.push(E::AssistantText {
            text: "Stopped mid-way.".into(),
            quiet: false,
        });
        transition(&mut idle, HarnessStatus::Idle, Some(StatusWhy::TurnEnd));
        super::relay_stop(&store, "sess-short", "idle", &idle);
        assert_eq!(
            stops(&store),
            2,
            "a turn that ends without a report reaches the desk"
        );
    }

    #[test]
    fn a_stop_wakes_the_desk_only_when_the_desk_must_act() {
        let store = crate::store::Store::open_in_memory().unwrap();
        let wakes = |status: &str, decides: bool, held: bool| {
            super::stop_wakes_desk(&store, "s1", status, decides, held)
        };
        assert!(wakes("failed", false, false), "a failure wakes");
        assert!(
            wakes("waiting_for_input", true, true),
            "a question the desk may answer wakes"
        );
        assert!(
            !wakes("waiting_for_input", false, true),
            "an approval alerts the user itself"
        );
        assert!(!wakes("interrupted", false, false));
        assert!(
            wakes("idle", false, false),
            "a turn end with no task is the reply"
        );

        let mut task = crate::coordination::Task::filed_by_human(
            "t1".into(),
            "T".into(),
            "d".into(),
            "s1".into(),
            0,
            "2026-01-01T00:00:00Z".into(),
        );
        task.status = crate::coordination::TaskStatus::InProgress;
        task.reporting_session = Some("s1".into());
        store.create_task(&task).unwrap();
        assert!(
            !wakes("idle", false, false),
            "an idle session holding a task is the stall sweep's"
        );

        for (sequence, wake) in [(1, true), (2, false)] {
            let relay = crate::coordination::types::CoordinationEvent {
                event_id: format!("e{sequence}"),
                thread_id: "direct:agent:a|session:s1".into(),
                partition_key: "thread:direct:agent:a|session:s1".into(),
                sequence,
                event_type: "direct_message.sent".into(),
                actor_kind: "session".into(),
                actor_id: "s1".into(),
                payload_version: 1,
                payload: json!({"body": "<session_stopped/>", "auto": "session_stopped", "wake": wake}),
                causation_id: None,
                correlation_id: None,
                idempotency_key: format!("k{sequence}"),
                created_at: "2026-01-01T00:00:00Z".into(),
            };
            super::enqueue_direct_for_desk(&store, "a", &relay).unwrap();
            let open = store.list_open_desk_events("a", 10).unwrap();
            assert_eq!(
                (open.len(), open[0].kind.as_str(), open[0].wake),
                (1, "session", wake)
            );
            store
                .resolve_desk_events("a", &[open[0].id.clone()], "noop", "2026-01-01T00:00:00Z")
                .unwrap();
        }
    }

    #[test]
    fn an_agent_managed_session_tells_its_desk_once_when_it_stops() {
        let store = crate::store::Store::open_in_memory().unwrap();
        let mut state = waiting_question_state();
        state.events.push(E::AssistantText {
            text: "Need a call on the deploy.".into(),
            quiet: false,
        });
        for id in ["sess-agent", "sess-human"] {
            store
                .import_session(id, "wk", &state, &Default::default())
                .unwrap();
        }
        store.set_session_managed_by("sess-agent", "agent").unwrap();
        store.set_session_managed_by("sess-human", "human").unwrap();
        for id in ["sess-agent", "sess-agent", "sess-human"] {
            super::relay_stop(&store, id, "waiting_for_input", &state);
        }
        let thread = |id: &str| {
            let thread =
                crate::coordination::direct_thread_id(("agent", "snippet"), ("session", id));
            store.recent_direct_thread_events(&thread, 50).unwrap()
        };
        let sent = thread("sess-agent");
        assert_eq!(sent.len(), 1);
        let body = sent[0].payload["body"].as_str().unwrap();
        assert!(body.contains("session_stopped"));
        assert!(body.contains("Need a call on the deploy."));
        assert!(body.contains("Ship now or wait for review?"));
        assert!(thread("sess-human").is_empty());
    }

    #[test]
    fn failed_fallback_stays_owed_then_posts_once_with_its_task_title() {
        let store = crate::store::Store::open_in_memory().unwrap();
        store.create_agent(&agent("a")).unwrap();
        let state = waiting_question_state();
        import_waiting_session(&store, "sess-1", "a", &state);
        store.set_session_managed_by("sess-1", "agent").unwrap();
        working_task(&store, "release-prep", "sess-1");
        super::relay_question(&store, "sess-1", &state);
        store.with_connection(|conn| conn.execute_batch("CREATE TEMP TRIGGER fail_card BEFORE INSERT ON board_events WHEN NEW.event_type='direct_message.sent' BEGIN SELECT RAISE(ABORT,'temporarily busy'); END;")).unwrap();
        let run = |at| {
            super::run_desk_fallbacks(&store, at, |f| super::fallback_still_pending(&store, f))
        };
        run("2999-01-01T00:00:00+00:00");
        assert!(thread_events(&store, "a").is_empty());
        assert!(!store.list_open_desk_events("a", 10).unwrap().is_empty());
        store
            .with_connection(|conn| conn.execute_batch("DROP TRIGGER fail_card"))
            .unwrap();
        run("2999-01-01T00:00:30+00:00");
        run("2999-01-01T00:01:00+00:00");
        let sent = thread_events(&store, "a");
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].payload["about_task_title"], "Task release-prep");
        assert!(
            sent[0].payload["body"]
                .as_str()
                .unwrap()
                .contains("Task release-prep")
        );
    }

    #[test]
    fn queued_desk_recovers_the_exact_quote_even_before_an_unquoted_followup() {
        let store = crate::store::Store::open_in_memory().unwrap();
        let mut original = event(1, "a", "Original release choice", "human:local");
        original.actor_kind = "agent".into();
        store.append_event(&original).unwrap();
        let mut reply = event(2, "local", "that one", "agent:a");
        reply.payload["reply_to"] = json!(original.event_id);
        let reply = store.append_event(&reply).unwrap();
        enqueue_direct_for_desk(&store, "a", &reply).unwrap();
        let newest = store
            .append_event(&event(3, "local", "also tonight", "agent:a"))
            .unwrap();
        enqueue_direct_for_desk(&store, "a", &newest).unwrap();
        let rows = store.list_open_desk_events("a", 10).unwrap();
        let env = with_desk_dm_quotes(&store, &rows, desk_events_envelope(&rows, &[]));
        assert!(env.contains("Original release choice"), "{env}");
        assert!(env.contains("for_message=\"e2\""), "{env}");
        let mut wrong = original.clone();
        wrong.thread_id = "other-room".into();
        assert!(!usable_dm_quote(&reply, &wrong));
        let mut removed = original;
        removed.payload["unsent"] = json!(true);
        assert!(!usable_dm_quote(&reply, &removed));
    }

    #[test]
    fn forwarded_attribution_survives_long_sender_words_in_desk_row() {
        let store = crate::store::Store::open_in_memory().unwrap();
        store.create_agent(&agent("a")).unwrap();
        let marker = "[attached file — Q3 report.pdf; read it at this exact path: /u/report.pdf]";
        let sender_words = format!("check {}", "x".repeat(1_000));
        let mut forwarded = event(1, "b", &sender_words, "agent:a");
        forwarded.actor_kind = "agent".into();
        forwarded.payload["forwarded_from"] = json!({
            "event_id": "original-event",
            "thread_id": "direct:agent:a|human:local",
            "actor_kind": "human",
            "actor_id": "local",
            "text": format!("{} {marker}", "quote ".repeat(300)),
        });

        enqueue_direct_for_desk(&store, "a", &forwarded).unwrap();
        let rows = store.list_open_desk_events("a", 10).unwrap();
        assert_eq!(rows.len(), 1);
        let summary = &rows[0].summary;
        let attribution = "(forwarded from human:local, event original-event)";
        assert!(summary.contains(attribution), "{summary}");
        assert!(summary.contains(marker), "{summary}");
        assert!(
            summary.find(attribution).unwrap() < summary.find("check").unwrap(),
            "{summary}"
        );
    }

    #[test]
    fn relay_question_posts_once_per_question_event() {
        let store = crate::store::Store::open_in_memory().unwrap();
        store.create_agent(&agent("a")).unwrap();
        let state = waiting_question_state();
        import_waiting_session(&store, "sess-1", "a", &state);
        store.set_session_managed_by("sess-1", "agent").unwrap();
        super::relay_question(&store, "sess-1", &state);
        super::relay_question(&store, "sess-1", &state);
        assert!(
            thread_events(&store, "a").is_empty(),
            "the desk speaks first"
        );
        let later = "2999-01-01T00:00:00Z";
        super::run_desk_fallbacks(&store, later, |f| super::fallback_still_pending(&store, f));
        super::run_desk_fallbacks(&store, later, |f| super::fallback_still_pending(&store, f));
        let asks: Vec<_> = thread_events(&store, "a")
            .into_iter()
            .filter(|e| e.payload.get("auto").and_then(|v| v.as_str()) == Some("ask"))
            .collect();
        assert_eq!(asks.len(), 1);
        assert_eq!(asks[0].payload["fallback"], true);
        let ask = &asks[0];
        assert_eq!(ask.payload["kind"], "question");
        assert!(
            ask.payload["body"]
                .as_str()
                .unwrap()
                .ends_with("asks:\nDeploy: Ship now or wait for review?\nWhich channel?"),
            "{}",
            ask.payload["body"]
        );
        assert_eq!(ask.payload["question"]["session"], "sess-1");
        assert_eq!(
            ask.payload["question"]["questions"],
            state.pending_question.as_ref().unwrap()["questions"]
        );
        assert!(ask.payload["question"]["asked_at"].as_str().is_some());
        assert_eq!(ask.idempotency_key, "ask:sess-1:0");
    }

    #[test]
    fn a_question_after_a_desk_forward_reaches_the_desk_instead_of_a_no_reply_event() {
        let store = crate::store::Store::open_in_memory().unwrap();
        store.create_agent(&agent("a")).unwrap();
        let mut state = crate::harness::HarnessState::blank("/tmp", None);
        state.events.push(E::UserInput {
            text: crate::envelope::Envelope::new("direct_message")
                .attr("from", "agent:a")
                .attr("reply_to", "human")
                .attr("about_thread", "direct:agent:a|human:local")
                .child("body", "remove it")
                .render(),
        });
        state.events.push(E::ToolCall {
            tool_name: "bash".into(),
            arguments: json!({"command": "ls"}),
        });
        let asked = waiting_question_state();
        state.pending_question = asked.pending_question.clone();
        state.events.extend(asked.events);
        state.human_waiting.push(crate::harness::HumanWait {
            thread_id: "direct:agent:a|human:local".into(),
            since: String::new(),
            steered: false,
        });
        super::relay_desk_reply(&store, "sess-unowned", &mut state);
        super::relay_question(&store, "sess-unowned", &state);
        assert!(thread_events(&store, "a").is_empty());
        let told = store
            .recent_direct_thread_events(
                &crate::coordination::direct_thread_id(("session", "sess-unowned"), ("agent", "a")),
                10,
            )
            .unwrap();
        assert_eq!(told.len(), 1, "only the question, no no-reply event");
        assert_eq!(told[0].payload["auto"], "session_question");
    }

    #[test]
    fn a_delivered_reply_to_the_forwarding_desk_or_the_human_raises_no_notice() {
        for to in ["a", "agent:a", "human"] {
            let store = crate::store::Store::open_in_memory().unwrap();
            store.create_agent(&agent("a")).unwrap();
            let mut state = crate::harness::HarnessState::blank("/tmp", None);
            state.events.push(E::UserInput {
                text: crate::envelope::Envelope::new("direct_message")
                    .attr("from", "agent:a")
                    .attr("reply_to", "human")
                    .attr("about_thread", "direct:agent:a|human:local")
                    .child("body", "status?")
                    .render(),
            });
            state.events.push(E::ToolCall {
                tool_name: "message".into(),
                arguments: json!({"action": "send", "to": to, "body": "done"}),
            });
            state.events.push(E::ToolResult {
                tool_name: "message".into(),
                result: json!({"status": "success", "data": {"output": "ok"}}),
            });
            state.human_waiting.push(crate::harness::HumanWait {
                thread_id: "direct:agent:a|human:local".into(),
                since: String::new(),
                steered: false,
            });
            super::relay_desk_reply(&store, "sess-forwarded", &mut state);
            assert!(
                thread_events(&store, "a")
                    .iter()
                    .all(|e| e.payload.get("kind") != Some(&json!("notice"))),
                "{to}"
            );
            assert!(state.human_waiting.is_empty());
        }
    }

    #[test]
    fn a_desk_may_answer_plain_questions_but_never_blocked_kinds() {
        let q = |text: &str, kind: &str| json!({"questions": [{"id": "q0", "text": text, "answer_kind": {"kind": kind}}]});
        for (text, kind) in [
            ("Which colour for the header?", "single_choice"),
            ("Use British spelling in the docs?", "yes_no"),
            ("What should the lane be called?", "free_text"),
        ] {
            assert_eq!(super::desk_answer_refusal(&q(text, kind)), None, "{text}");
        }
        for (text, kind) in [
            ("Ship it?", "confirm"),
            ("Allow use of the vault secret GEMINI_API_KEY?", "yes_no"),
            ("Paste the API key for Buffer", "free_text"),
            ("Grant write permission to ~/.ssh?", "yes_no"),
            ("Force push over main?", "yes_no"),
            ("Delete the old worktrees?", "single_choice"),
            ("Deploy to production now?", "yes_no"),
        ] {
            assert!(
                super::desk_answer_refusal(&q(text, kind)).is_some(),
                "{text}"
            );
        }
        assert!(super::desk_answer_refusal(&json!({"questions": []})).is_some());
    }

    #[test]
    fn a_desk_cannot_answer_lead_its_own_inbox_or_an_unknown_session() {
        let store = crate::store::Store::open_in_memory().unwrap();
        for session in [crate::lead::SESSION_ID, "inbox-snippet", "sess-missing"] {
            assert!(
                super::desk_answer(&store, "snippet", session, "blue", None).is_err(),
                "{session}"
            );
        }
        assert!(super::desk_answer(&store, "snippet", "sess-missing", "  ", None).is_err());
    }

    #[test]
    fn a_managed_sessions_approval_reaches_the_desk_chat_once_and_is_held_for_the_user() {
        let store = crate::store::Store::open_in_memory().unwrap();
        let mut state = crate::harness::HarnessState::blank("/tmp", Some("Ship".into()));
        state.status = crate::harness::HarnessStatus::WaitingForInput;
        state.events.push(E::ApprovalRequest {
            tool_name: "bash".into(),
            summary: "uses vault secret(s) [BUFFER_API_KEY]".into(),
            index: 1,
            total: 1,
            title: None,
            reason: None,
            rule: None,
            command: None,
        });
        for id in ["sess-agent", "sess-human"] {
            store
                .import_session(id, "wk", &state, &Default::default())
                .unwrap();
        }
        store.set_session_managed_by("sess-agent", "agent").unwrap();
        for id in ["sess-agent", "sess-agent", "sess-human"] {
            super::relay_stop(&store, id, "waiting_for_input", &state);
        }
        assert!(
            thread_events(&store, "snippet").is_empty(),
            "the desk speaks first"
        );
        let later = "2999-01-01T00:00:00Z";
        super::run_desk_fallbacks(&store, later, |f| super::fallback_still_pending(&store, f));
        super::run_desk_fallbacks(&store, later, |f| super::fallback_still_pending(&store, f));
        let notices = thread_events(&store, "snippet");
        assert_eq!(notices.len(), 1);
        assert_eq!(notices[0].payload["session"], "sess-agent");
        assert_eq!(notices[0].payload["fallback"], true);
        assert!(
            notices[0].payload["body"]
                .as_str()
                .unwrap()
                .starts_with("Ship is waiting on your approval")
        );
        let thread =
            crate::coordination::direct_thread_id(("agent", "snippet"), ("session", "sess-agent"));
        let stopped = store.recent_direct_thread_events(&thread, 50).unwrap();
        let body = stopped[0].payload["body"].as_str().unwrap();
        assert!(body.contains("desk_may_answer=\"no\""));
        assert!(body.contains("approvals stay with the user"));
        assert!(stopped[0].payload.get("shell_approval").is_none(), "vault");
    }

    #[test]
    fn a_desk_gets_a_shell_approval_it_can_run_back_exactly() {
        use crate::mission_tools::{SHELL_APPROVAL_MAX_CHARS, shell_approval};
        let store = crate::store::Store::open_in_memory().unwrap();
        let steer = |id: &str, command: &str| {
            let mut state = crate::harness::HarnessState::blank("/tmp", Some("Ship".into()));
            state.status = crate::harness::HarnessStatus::WaitingForInput;
            state.events.push(E::AssistantText {
                text: "Long update. ".repeat(200),
                quiet: false,
            });
            state.events.push(E::ApprovalRequest {
                tool_name: "bash".into(),
                summary: command.into(),
                index: 1,
                total: 1,
                title: Some("Tidy up".into()),
                reason: None,
                rule: None,
                command: Some(command.into()),
            });
            store
                .import_session(id, "wk", &state, &Default::default())
                .unwrap();
            store.set_session_managed_by(id, "agent").unwrap();
            super::relay_stop(&store, id, "waiting_for_input", &state);
            let thread =
                crate::coordination::direct_thread_id(("agent", "snippet"), ("session", id));
            let stopped = store.recent_direct_thread_events(&thread, 50).unwrap();
            super::enqueue_direct_for_desk(&store, "snippet", &stopped[0]).unwrap();
            let open = store.list_open_desk_events("snippet", 50).unwrap();
            let rows: Vec<_> = open
                .into_iter()
                .filter(|e| e.source_ref.as_deref() == Some(stopped[0].event_id.as_str()))
                .collect();
            assert_eq!(rows.len(), 1);
            super::desk_events_envelope(&rows, &[])
        };

        let command = format!(
            "cat <<'EOF' > \"a b\"\n\tit's $(x) `y` &amp; [msg:e1]\nEOF\n\n  git add . && echo '{}é' \\\n  | wc\n",
            "x".repeat(1200)
        );
        let text = steer("wk/conversations/one", &command);
        let line = text
            .lines()
            .find_map(|l| l.strip_prefix("<shell_approval "))
            .and_then(|l| l.split_once('>'))
            .and_then(|(_, l)| l.strip_suffix("</shell_approval>"))
            .expect("the approval is one line of its own");
        assert!(crate::harness::desk_cap::desk_command(line), "{line}");
        let argument = line.strip_prefix("snippet tool task.session ").unwrap();
        let shell = std::process::Command::new("bash")
            .args(["-c", &format!("printf %s {argument}")])
            .output()
            .unwrap();
        let args: serde_json::Value = serde_json::from_slice(&shell.stdout).unwrap();
        assert_eq!(args["allow_next_shell"], command);
        let answer = |command: &str| {
            shell_approval(
                &store,
                args["session_id"].as_str().unwrap(),
                args["approval_id"].as_str().unwrap(),
                command,
                "snippet",
            )
        };
        assert!(answer(args["allow_next_shell"].as_str().unwrap()).is_ok());
        assert!(answer(command.trim_end()).is_err());

        let long = "x".repeat(SHELL_APPROVAL_MAX_CHARS + 1);
        assert!(!steer("wk/conversations/two", &long).contains("shell_approval"));
        let waiting = store
            .current_attention_request("wk/conversations/two")
            .unwrap()
            .unwrap();
        let refused = shell_approval(
            &store,
            "wk/conversations/two",
            &waiting.id,
            &long,
            "snippet",
        );
        assert!(refused.unwrap_err().contains("only the user"));
    }

    #[test]
    fn a_desk_asking_the_user_or_a_settled_wait_suppresses_the_fallback() {
        let store = crate::store::Store::open_in_memory().unwrap();
        store.create_agent(&agent("a")).unwrap();
        let state = waiting_question_state();
        import_waiting_session(&store, "sess-1", "a", &state);
        store.set_session_managed_by("sess-1", "agent").unwrap();
        super::relay_question(&store, "sess-1", &state);
        super::run_desk_fallbacks(&store, "2999-01-01T00:00:00Z", |_| Ok(false));
        assert!(thread_events(&store, "a").is_empty(), "answered already");

        let mut second = waiting_question_state();
        second.events.insert(
            0,
            E::AssistantText {
                text: "x".into(),
                quiet: false,
            },
        );
        super::relay_question(&store, "sess-1", &second);
        let open = store.list_open_desk_events("a", 10).unwrap();
        assert_eq!(open.len(), 1, "the settled wait closed its event: {open:?}");
        let relay = &open[0];
        assert_eq!(relay.kind, "question");
        assert_eq!(
            relay.priority,
            crate::coordination::desk_inbox::APPROVAL_PRIORITY
        );
        store
            .send_direct_message_typed(
                ("agent", "a"),
                ("human", crate::coordination::LOCAL_HUMAN_ID),
                "[Build](session:sess-1) asks whether to ship now.",
                "desk-own",
                &chrono::Utc::now().to_rfc3339(),
                None,
                None,
                None,
                [("kind".to_string(), json!("question"))]
                    .into_iter()
                    .collect(),
            )
            .unwrap();
        store
            .ack_desk_events("a", &[relay.id.clone()], &chrono::Utc::now().to_rfc3339())
            .unwrap();
        super::run_desk_fallbacks(&store, "2999-01-01T00:00:00Z", |_| Ok(true));
        let events = thread_events(&store, "a");
        assert_eq!(events.len(), 1, "only the desk's own words");
        assert_eq!(events[0].idempotency_key, "desk-own");
    }

    #[test]
    fn an_unrelated_desk_post_no_longer_suppresses_the_fallback() {
        let store = crate::store::Store::open_in_memory().unwrap();
        store.create_agent(&agent("a")).unwrap();
        let state = waiting_question_state();
        import_waiting_session(&store, "sess-1", "a", &state);
        store.set_session_managed_by("sess-1", "agent").unwrap();
        super::relay_question(&store, "sess-1", &state);
        store
            .send_direct_message_typed(
                ("agent", "a"),
                ("human", crate::coordination::LOCAL_HUMAN_ID),
                "Unrelated chatter.",
                "desk-chat",
                &chrono::Utc::now().to_rfc3339(),
                None,
                None,
                None,
                serde_json::Map::new(),
            )
            .unwrap();
        super::run_desk_fallbacks(&store, "2999-01-01T00:00:00Z", |_| Ok(true));
        let events = thread_events(&store, "a");
        assert_eq!(events.len(), 2, "the fallback still reaches the user");
        let closed = store.list_open_desk_events("a", 10).unwrap();
        assert!(closed.is_empty(), "a posted fallback closes its event");
    }

    fn managed_wait(store: &crate::store::Store) -> crate::harness::HarnessState {
        store.create_agent(&agent("a")).unwrap();
        let state = waiting_question_state();
        import_waiting_session(store, "sess-1", "a", &state);
        store.set_session_managed_by("sess-1", "agent").unwrap();
        super::relay_question(store, "sess-1", &state);
        state
    }

    fn held_pings(store: &crate::store::Store, key: &str) -> usize {
        let mut held = 0;
        crate::mission_autonomy::update_in(store, |st| {
            held = st
                .held_pings
                .iter()
                .filter(|p| p.source_key.as_deref() == Some(key))
                .count();
        })
        .unwrap();
        held
    }

    #[test]
    fn a_stalled_desk_hands_its_sessions_question_to_the_user_once_after_ten_minutes() {
        let store = crate::store::Store::open_in_memory().unwrap();
        force_quiet_hours(&store, true);
        managed_wait(&store);
        let shown = || crate::coordination::origin::user_attention(&store, "sess-1").is_some();
        let run = |minutes: i64| {
            let at = (chrono::Utc::now() + chrono::Duration::minutes(minutes)).to_rfc3339();
            super::run_desk_fallbacks(&store, &at, |f| super::fallback_still_pending(&store, f));
        };
        let relay = store.list_open_desk_events("a", 10).unwrap().remove(0);
        store
            .ack_desk_events("a", &[relay.id], &chrono::Utc::now().to_rfc3339())
            .unwrap();
        run(9);
        assert!(thread_events(&store, "a").is_empty() && !shown());
        run(11);
        run(12);
        assert_eq!(
            thread_events(&store, "a").len(),
            1,
            "an ack is not an answer"
        );
        assert_eq!(held_pings(&store, "ask:sess-1:0"), 1);
        assert!(shown(), "the question is the user's now");
    }

    #[test]
    fn asking_the_user_about_something_else_leaves_a_question_owed() {
        for (body, named) in [
            ("[Other](session:sess-10) asks which colour?", false),
            ("Which release first?", false),
            ("[Build](session:sess-1) asks: ship now?", true),
        ] {
            let store = crate::store::Store::open_in_memory().unwrap();
            managed_wait(&store);
            let relay = store.list_open_desk_events("a", 10).unwrap().remove(0);
            let now = chrono::Utc::now();
            store
                .send_direct_message_typed(
                    ("agent", "a"),
                    ("human", crate::coordination::LOCAL_HUMAN_ID),
                    body,
                    "desk-own",
                    &now.to_rfc3339(),
                    None,
                    None,
                    None,
                    [("kind".to_string(), json!("question"))]
                        .into_iter()
                        .collect(),
                )
                .unwrap();
            store
                .ack_desk_events("a", &[relay.id], &now.to_rfc3339())
                .unwrap();
            let shown = || crate::coordination::origin::user_attention(&store, "sess-1").is_some();
            assert!(!shown());
            let later = (now + chrono::Duration::minutes(11)).to_rfc3339();
            super::run_desk_fallbacks(&store, &later, |f| super::fallback_still_pending(&store, f));
            let cards = thread_events(&store, "a").len() - 1;
            assert_eq!(cards, usize::from(!named), "{body}");
            assert!(shown(), "still unanswered, so the user sees it: {body}");
        }
    }

    #[test]
    fn taking_over_a_waiting_session_hands_its_question_to_the_desk() {
        let store = crate::store::Store::open_in_memory().unwrap();
        store.create_agent(&agent("a")).unwrap();
        force_quiet_hours(&store, true);
        let mut settings = crate::lead::ControlSettings::default();
        settings.notification_policy = "all_sessions".into();
        store.save_control_settings(&settings).unwrap();
        import_waiting_session(&store, "sess-1", "b", &waiting_question_state());
        let shown = || crate::coordination::origin::user_attention(&store, "sess-1").is_some();
        assert!(shown());
        super::take_over_session(&store, "sess-1", "a").unwrap();
        super::take_over_session(&store, "sess-1", "a").unwrap();
        assert!(shown(), "the user started it, so it stays in front of them");
        assert_eq!(store.list_open_desk_events("a", 10).unwrap().len(), 1);
        let desk_thread =
            crate::coordination::direct_thread_id(("agent", "a"), ("session", "sess-1"));
        let told = store.recent_direct_thread_events(&desk_thread, 10).unwrap();
        assert_eq!(told.len(), 1);
        assert_eq!(told[0].payload["wake"], true);
        let later = (chrono::Utc::now() + chrono::Duration::minutes(11)).to_rfc3339();
        super::run_desk_fallbacks(&store, &later, |f| super::fallback_still_pending(&store, f));
        assert_eq!(thread_events(&store, "a").len(), 1);
        assert_eq!(
            held_pings(&store, "ask:sess-1:0"),
            0,
            "alerted when it asked"
        );
        assert!(shown());
    }

    #[test]
    fn a_desk_answers_a_user_bound_question_only_with_the_users_own_reply() {
        let store = crate::store::Store::open_in_memory().unwrap();
        let before = human_says(&store, "yes to everything", "early");
        std::thread::sleep(std::time::Duration::from_millis(5));
        managed_wait(&store);
        let own = store
            .send_direct_message(
                ("agent", "a"),
                ("human", "local"),
                "Ship now?",
                "desk-own",
                &chrono::Utc::now().to_rfc3339(),
            )
            .unwrap();
        let after = store
            .send_direct_message(
                ("human", "local"),
                ("agent", "a"),
                "ship it",
                "late",
                &chrono::Utc::now().to_rfc3339(),
            )
            .unwrap();
        let reply = |id: &str| super::user_reply_text(&store, "a", id, &asked_at(&store));
        assert!(reply(&before.event_id).is_err(), "said before the question");
        assert!(reply(&own.event_id).is_err(), "the desk's own words");
        assert!(reply("missing").is_err());
        assert!(
            super::user_reply_text(&store, "b", &after.event_id, &asked_at(&store)).is_err(),
            "another desk's chat"
        );
        assert_eq!(reply(&after.event_id).unwrap(), "ship it");
    }

    fn asked_at(store: &crate::store::Store) -> String {
        let id = store
            .current_attention_request("sess-1")
            .unwrap()
            .unwrap()
            .id;
        id.split_once(':').unwrap().1.to_string()
    }

    #[test]
    fn desk_events_carry_one_roster_line_per_group() {
        let db = crate::store::Store::open_in_memory().unwrap();
        for id in ["acra", "snippet"] {
            db.create_agent(&crate::coordination::types::Agent {
                id: id.into(),
                display_name: id.into(),
                handle: id.into(),
                kind: crate::coordination::types::AgentKind::Worker,
                status: crate::coordination::types::AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        }
        let g = db
            .create_group(
                "harness",
                ("human", "human"),
                &["acra".into(), "snippet".into()],
                Some("acra"),
                "2026-01-01T00:00:00Z",
            )
            .unwrap()
            .id;
        db.set_group_role(
            &g,
            "snippet",
            Some("client UI"),
            "human",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        let event = |id: &str, thread: &str| {
            db.enqueue_desk_event(
                &crate::coordination::desk_inbox::NewDeskEvent {
                    agent_id: "acra".into(),
                    kind: if thread.starts_with("group:") {
                        "group".into()
                    } else {
                        "dm".into()
                    },
                    thread_id: Some(thread.to_string()),
                    summary: id.to_string(),
                    wake: true,
                    ..Default::default()
                },
                "2026-01-01T00:00:00Z",
            )
            .unwrap()
        };
        let events = vec![
            event("one", &g),
            event("two", "direct:x"),
            event("three", &g),
        ];
        let rosters = super::group_rosters(&db, &events);
        assert_eq!(
            rosters,
            [(g.clone(), "acra (lead); snippet: client UI".to_string())]
        );
        let text = super::desk_events_envelope(&events, &rosters);
        assert_eq!(text.matches("<roster ").count(), 1, "{text}");
        assert!(
            text.contains(&format!(
                "<roster group=\"{g}\">acra (lead); snippet: client UI</roster>"
            )),
            "{text}"
        );
    }

    #[tokio::test]
    async fn exact_evidence_can_close_a_followup_on_an_existing_wake_before_its_deadline() {
        use crate::coordination::desk_inbox::NewDeskEvent;
        use crate::coordination_tools::{OpenThreadTrack, OpenThreadUpdate};
        use crate::tools::{Tool, ToolContext};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snippet.db");
        let db = crate::store::Store::open(&path).unwrap();
        db.create_agent(&agent("a")).unwrap();
        let ctx = ToolContext::new(dir.path())
            .unwrap()
            .with_store_path(&path)
            .with_agent_id("a")
            .with_durable_session_id("inbox-a");
        let now = chrono::Utc::now().to_rfc3339();
        let render = |desk: &str, events: &[crate::coordination::desk_inbox::DeskEvent]| {
            super::with_early_followups(
                &db,
                desk,
                events,
                &now,
                super::desk_events_envelope(events, &super::group_rosters(&db, events)),
            )
        };
        let deadline = "2099-01-01T00:00:00Z";
        let request = human_says(&db, "Check whether the patch landed", "patch-request");
        super::enqueue_direct_for_desk(&db, "a", &request).unwrap();
        let tracked = OpenThreadTrack
            .execute(
                &ctx,
                json!({
                    "title":"Check <patch>","message_id":request.event_id,"deadline_at":deadline,
                }),
            )
            .await
            .unwrap();
        let id = tracked.value["data"]["id"].as_str().unwrap();
        let version = tracked.value["data"]["version"].as_i64().unwrap();
        let intake = db.list_open_desk_events("a", 5).unwrap();
        db.settle_desk_events_with_provenance(
            "a",
            &[intake[0].id.clone()],
            "task.start",
            Some("compile"),
            &now,
        )
        .unwrap();

        // A deadline is not a second job, post, or periodic wake. An unquoted new
        // human message in the very same DM is not evidence about this particular item.
        assert!(db.due_desk_batches(&now).unwrap().is_empty());
        let unrelated = human_says(&db, "Change the font", "unrelated");
        super::enqueue_direct_for_desk(&db, "a", &unrelated).unwrap();
        let batch = db.due_desk_batches(&now).unwrap().remove(0);
        assert!(!render("a", &batch.events).contains("<related_followups>"));

        // The exact reply still counts after an unrelated message is coalesced after it.
        let mut extra = serde_json::Map::new();
        extra.insert("reply_to".into(), json!(request.event_id));
        let reply = db
            .send_direct_message_typed(
                ("human", "local"),
                ("agent", "a"),
                "I verified the patch in production",
                "verified",
                &now,
                None,
                None,
                None,
                extra,
            )
            .unwrap();
        super::enqueue_direct_for_desk(&db, "a", &reply).unwrap();
        let chatter = human_says(&db, "Thanks", "chatter");
        super::enqueue_direct_for_desk(&db, "a", &chatter).unwrap();
        let batch = db.due_desk_batches(&now).unwrap().remove(0);
        let claimed = db.claim_desk_batch(&batch, &now).unwrap();
        let shown = render("a", &claimed.events);
        assert!(
            shown.contains(id) && shown.contains(deadline) && shown.contains("Check &lt;patch&gt;"),
            "{shown}"
        );
        assert!(!render("another-desk", &claimed.events).contains(id));
        let report = |task: &str| {
            db.enqueue_desk_event(
                &NewDeskEvent {
                    agent_id: "a".into(),
                    kind: "task_report".into(),
                    reply_thread: Some("human".into()),
                    wake: true,
                    payload: Some(json!({"task_id":task})),
                    summary: "Passed checks".into(),
                    ..Default::default()
                },
                &now,
            )
            .unwrap()
        };
        let irrelevant = report("unrelated");
        assert!(!render("a", &[irrelevant]).contains("<related_followups>"));
        let other = report("different-task");
        // A mixed turn can have the right evidence and the wrong audience.
        assert!(!render("a", &[claimed.events[0].clone(), other]).contains("<related_followups>"));
        let relevant = report("compile");
        assert!(render("a", std::slice::from_ref(&relevant)).contains(id));
        db.mark_desk_events_presented(&[relevant.id.clone()], &now)
            .unwrap();
        let repeat = db.get_desk_event("a", &relevant.id).unwrap().unwrap();
        assert!(!render("a", &[repeat]).contains("<related_followups>"));
        // Rendering does not write a disposition or spend a deadline attempt.
        let open = db.list_open_threads(Some("a"), Some("open")).unwrap();
        assert_eq!((open[0].version, open[0].checks), (version, 0));
        let completed = OpenThreadUpdate
            .execute(
                &ctx,
                json!({"id":id,"version":version,"state":"done",
            "reason":format!("Requester confirmed production in {}", reply.event_id)}),
            )
            .await
            .unwrap();
        assert_eq!(completed.value["data"]["state"], "done");
        assert!(!render("a", &claimed.events).contains("<related_followups>"));
        assert!(db.due_open_threads(deadline, 10).unwrap().is_empty());
    }

    #[test]
    fn evidence_after_a_deadline_retires_an_outstanding_private_check() {
        use crate::coordination::desk_inbox::NewDeskEvent;
        let db = crate::store::Store::open_in_memory().unwrap();
        db.create_agent(&agent("a")).unwrap();
        let start = "2026-01-01T00:00:00Z";
        let due = "2026-01-02T00:00:00Z";
        let watchdog = "2026-01-03T00:00:00Z";
        let origin = human_says(&db, "Check rollout", "rollout");
        super::enqueue_direct_for_desk(&db, "a", &origin).unwrap();
        let item = db
            .track_open_thread_origin_with_deadline(
                "a",
                "Check rollout",
                None,
                &origin.event_id,
                "track-rollout",
                start,
                Some(due),
                false,
            )
            .unwrap();
        let source = db.list_open_desk_events("a", 10).unwrap().remove(0);
        db.settle_desk_events_with_provenance(
            "a",
            &[source.id],
            "task.start",
            Some("rollout"),
            start,
        )
        .unwrap();
        let report = db
            .enqueue_desk_event(
                &NewDeskEvent {
                    agent_id: "a".into(),
                    kind: "task_report".into(),
                    summary: "Verified the rollout".into(),
                    payload: Some(json!({"task_id":"rollout"})),
                    wake: true,
                    ..Default::default()
                },
                due,
            )
            .unwrap();
        let shown = || {
            super::with_early_followups(
                &db,
                "a",
                std::slice::from_ref(&report),
                due,
                super::desk_events_envelope(std::slice::from_ref(&report), &[]),
            )
        };
        assert!(
            shown().contains(&item.id),
            "the scheduled sweep may not have run yet"
        );
        let check = NewDeskEvent {
            agent_id: "a".into(),
            kind: "loose_end".into(),
            summary: "Check rollout".into(),
            payload: Some(json!({"open_thread_id":item.id})),
            wake: true,
            ..Default::default()
        };
        assert!(
            db.issue_open_thread_check_with_event(&item.id, item.version, &check, watchdog, due)
                .unwrap()
        );
        let current = db
            .list_open_threads(Some("a"), Some("open"))
            .unwrap()
            .remove(0);
        assert_eq!(current.phase, "checking");
        let receipt = current.check_inbox_id.unwrap();
        assert!(
            shown().contains(&item.id),
            "fresh evidence during the watchdog cannot be lost"
        );
        db.update_open_thread(
            &item.id,
            "a",
            current.version,
            Some("done"),
            None,
            None,
            Some("Verified rollout"),
            "a",
            "close-rollout",
            due,
        )
        .unwrap()
        .unwrap();
        assert!(
            db.get_desk_event("a", &receipt)
                .unwrap()
                .unwrap()
                .resolved_at
                .is_some()
        );
        assert!(db.due_open_threads(watchdog, 10).unwrap().is_empty());
    }

    #[test]
    fn a_finding_for_a_live_linked_task_is_progress_not_a_disposition() {
        use crate::coordination::desk_inbox::{DeskEvent, NewDeskEvent, PLAN_FINDING};
        let db = crate::store::Store::open_in_memory().unwrap();
        db.create_agent(&agent("a")).unwrap();
        let now = chrono::Utc::now().to_rfc3339();
        let origin = human_says(&db, "Let me know if the patch ships", "patch");
        super::enqueue_direct_for_desk(&db, "a", &origin).unwrap();
        let item = db
            .track_open_thread_origin_with_deadline(
                "a",
                "Report on patch",
                None,
                &origin.event_id,
                "track",
                &now,
                Some("2099-01-01T00:00:00Z"),
                false,
            )
            .unwrap();
        working_task(&db, "release", "worker");
        let item = db
            .link_open_thread_task(&item.id, "a", item.version, "release", true, &now)
            .unwrap()
            .unwrap();
        let finding = db
            .enqueue_desk_event(
                &NewDeskEvent {
                    agent_id: "a".into(),
                    kind: PLAN_FINDING.into(),
                    summary: "QA found a regression; release remains in progress".into(),
                    payload: Some(json!({"task_id":"release"})),
                    wake: true,
                    ..Default::default()
                },
                &now,
            )
            .unwrap();
        let render = |desk: &str, e: &DeskEvent| {
            super::with_early_followups(
                &db,
                desk,
                std::slice::from_ref(e),
                &now,
                super::desk_events_envelope(std::slice::from_ref(e), &[]),
            )
        };
        let shown = render("a", &finding);
        assert!(
            shown.contains(&item.id) && shown.contains("linked_task=\"release\""),
            "{shown}"
        );
        assert!(!render("other", &finding).contains("<related_followups>"));
        let mut retry = finding.clone();
        retry.attempts = 1;
        assert!(!render("a", &retry).contains("<related_followups>"));
        let mut wrong = finding.clone();
        wrong.payload = json!({"task_id":"different"});
        assert!(!render("a", &wrong).contains("<related_followups>"));
        let stored = db.list_open_threads(Some("a"), Some("tasked")).unwrap();
        assert_eq!(stored[0].version, item.version);
        db.with_connection(|c| {
            c.execute(
                "UPDATE open_threads SET not_before='2098-01-01T00:00:00Z' WHERE id=?1",
                [&item.id],
            )
        })
        .unwrap();
        assert!(!render("a", &finding).contains("<related_followups>"));
    }

    #[test]
    fn desk_events_envelope_lists_each_event_with_its_reply_target() {
        let store = crate::store::Store::open_in_memory().unwrap();
        let e = store
            .enqueue_desk_event(
                &crate::coordination::desk_inbox::NewDeskEvent {
                    agent_id: "a".into(),
                    kind: "dm".into(),
                    thread_id: Some("t1".into()),
                    reply_thread: Some("t1".into()),
                    is_mention: true,
                    summary: "ping".into(),
                    wake: true,
                    ..Default::default()
                },
                "2026-11-26T10:00:00Z",
            )
            .unwrap();
        let text = super::desk_events_envelope(&[e.clone()], &[]);
        assert!(!text.contains("thread_context"), "{text}");
        assert!(crate::envelope::is(&text, "desk_events"));
        assert_eq!(
            crate::envelope::child(&text, "event").as_deref(),
            Some("ping")
        );
        let attrs = crate::envelope::child_attrs(&text, "event");
        assert!(attrs.contains(&("id".to_string(), e.id.clone())));
        assert!(attrs.contains(&("reply_thread".to_string(), "t1".to_string())));
        assert!(attrs.contains(&("mention".to_string(), "yes".to_string())));
        assert!(!attrs.iter().any(|(k, _)| k == "overflow"));
        let routed = store
            .route_desk_event("a", &e.id, "answer", "2026-11-26T10:01:00Z")
            .unwrap()
            .unwrap();
        let attrs =
            crate::envelope::child_attrs(&super::desk_events_envelope(&[routed], &[]), "event");
        assert!(attrs.contains(&("overflow".to_string(), "answer".to_string())));
    }

    #[test]
    fn desk_events_envelope_renders_review_candidates_and_acceptance_instructions() {
        let store = crate::store::Store::open_in_memory().unwrap();
        let event = store
            .enqueue_desk_event(
                &crate::coordination::desk_inbox::NewDeskEvent {
                    agent_id: "a".into(),
                    kind: "loose_end_review".into(),
                    summary:
                        "Daily Open Thread review: 1 settled human message may still be loose ends."
                            .into(),
                    payload: Some(serde_json::json!({
                        "candidates": [{"id":"msg-1","excerpt":"renew the passport"}]
                    })),
                    wake: true,
                    ..Default::default()
                },
                "2026-11-26T10:00:00Z",
            )
            .unwrap();
        let text = super::desk_events_envelope(&[event.clone()], &[]);
        let body = crate::envelope::child(&text, "event").unwrap_or_default();
        assert!(body.contains("msg-1: renew the passport"), "{body}");
        assert!(
            body.contains(&format!("\"review_id\":\"{}\"", event.id)),
            "{body}"
        );
        assert!(body.contains("event.noop"), "{body}");
    }

    #[test]
    fn desk_and_direct_envelopes_name_the_desks_own_nickname_as_itself() {
        let store = crate::store::Store::open_in_memory().unwrap();
        for id in ["snippet", "acra", "plain"] {
            store.create_agent(&agent(id)).unwrap();
        }
        store.set_agent_nickname("snippet", Some("Duke")).unwrap();
        store.set_agent_nickname("acra", Some("Ari")).unwrap();
        let mut duke = event(1, "local", "duke", "agent:snippet");
        duke.thread_id = "direct:agent:snippet|human:local".into();
        super::enqueue_direct_for_desk(&store, "snippet", &duke).unwrap();
        let mut not_duke = event(2, "local", "you are not duke?", "agent:snippet");
        not_duke.thread_id = duke.thread_id.clone();
        super::enqueue_direct_for_desk(&store, "snippet", &not_duke).unwrap();
        let open = store.list_open_desk_events("snippet", 10).unwrap();
        let render =
            || super::with_aliases(&store, "snippet", super::desk_events_envelope(&open, &[]));

        let text = render();
        assert!(crate::envelope::is(&text, "desk_events"), "{text}");
        let aliases = crate::envelope::child(&text, "aliases").unwrap();
        assert!(
            aliases.contains("\"Duke\" is the user's nickname for you (snippet)"),
            "{text}"
        );
        assert!(aliases.contains("means you, not another agent"), "{text}");
        assert!(aliases.contains("Peer nicknames: Ari = acra."), "{text}");
        assert!(
            text.find("<aliases>").unwrap() < text.find("<event ").unwrap(),
            "{text}"
        );
        assert!(text.contains("you are not duke?"), "{text}");

        store
            .set_agent_nickname("snippet", Some("Duchess"))
            .unwrap();
        let renamed = render();
        assert!(
            renamed.contains("\"Duchess\" is the user's nickname for you (snippet)"),
            "{renamed}"
        );
        assert!(!renamed.contains("\"Duke\""), "{renamed}");

        let direct = super::with_aliases(
            &store,
            "snippet",
            super::direct_message_envelope(&duke, &[]),
        );
        assert!(crate::envelope::is(&direct, "direct_message"), "{direct}");
        assert_eq!(
            crate::envelope::child(&direct, "body").as_deref(),
            Some("duke")
        );
        assert!(
            crate::envelope::child(&direct, "aliases")
                .unwrap()
                .contains("\"Duchess\" is the user's nickname for you (snippet)")
        );

        let peer_view =
            super::with_aliases(&store, "acra", super::direct_message_envelope(&duke, &[]));
        let peer_aliases = crate::envelope::child(&peer_view, "aliases").unwrap();
        assert!(
            peer_aliases.contains("\"Ari\" is the user's nickname for you (acra)"),
            "{peer_view}"
        );
        assert!(peer_aliases.contains("Duchess = snippet"), "{peer_view}");

        let plain =
            super::with_aliases(&store, "plain", super::direct_message_envelope(&duke, &[]));
        assert!(
            !crate::envelope::child(&plain, "aliases")
                .unwrap()
                .contains("for you"),
            "{plain}"
        );
        store.set_agent_nickname("snippet", None).unwrap();
        store.set_agent_nickname("acra", None).unwrap();
        let bare = super::direct_message_envelope(&duke, &[]);
        assert_eq!(super::with_aliases(&store, "snippet", bare.clone()), bare);
    }

    #[test]
    fn desk_hears_one_utterance_and_resolves_its_exact_voice_quote_at_delivery() {
        let db = crate::store::Store::open_in_memory().unwrap();
        let human = ("human", "human");
        let desk = ("agent", "a");
        let time = "2026-11-26T10:00:00Z";
        let src = "[attached file — recorded voice note: /tmp/sample.m4a]";
        let body =
            format!("{src}\n\n[Audio transcript for /tmp/sample.m4a]\nPlease check the preview.");
        let note = db
            .send_direct_message(human, desk, &body, "voice", time)
            .unwrap();
        enqueue_direct_for_desk(&db, "a", &note).unwrap();
        let render = |rows: &[crate::coordination::desk_inbox::DeskEvent]| {
            with_desk_dm_quotes(&db, rows, desk_events_envelope(rows, &[]))
        };
        let rows = db.list_open_desk_events("a", 10).unwrap();
        let text = render(&rows);
        assert!(
            text.contains("Voice note transcript: Please check the preview.")
                && text.contains("Source of this transcript: [attached file"),
            "{text}"
        );
        assert_eq!(text.matches("Please check the preview.").count(), 1);
        let reply = |id: &str, key: &str| {
            db.send_direct_message_typed(
                human,
                desk,
                "This one?",
                key,
                "2026-11-26T10:01:01Z",
                None,
                None,
                None,
                serde_json::json!({"reply_to":id})
                    .as_object()
                    .unwrap()
                    .clone(),
            )
            .unwrap()
        };
        let coalesced_reply = reply(&note.event_id, "coalesced-quote");
        enqueue_direct_for_desk(&db, "a", &coalesced_reply).unwrap();
        let coalesced = db.list_open_desk_events("a", 10).unwrap();
        let text = render(&coalesced);
        assert_eq!(text.matches("<reply_context ").count(), 1, "{text}");
        assert_eq!(
            text.matches("Please check the preview.").count(),
            1,
            "{text}"
        );

        db.ack_desk_events("a", &[rows[0].id.clone()], "2026-11-26T10:01:00Z")
            .unwrap();

        let latest = reply(&note.event_id, "quote");
        enqueue_direct_for_desk(&db, "a", &latest).unwrap();
        let rows = db.list_open_desk_events("a", 10).unwrap();
        let text = render(&rows);
        assert_eq!(text.matches("<reply_context ").count(), 1, "{text}");
        assert!(
            text.contains(&format!("event_id=\"{}\"", note.event_id)),
            "{text}"
        );
        assert_eq!(
            text.matches("Voice note transcript: Please check the preview.")
                .count(),
            1,
            "{text}"
        );
        assert!(
            !text.contains("/tmp/sample.m4a"),
            "the quote must not present a second file"
        );

        // Recent and paged-out targets use one rendering contract. The recent
        // target is labeled in history but not repeated as a second transcript.
        for history in [std::slice::from_ref(&note), &[]] {
            let projected = with_dm_quote(&db, &latest, direct_message_envelope(&latest, history));
            assert_eq!(projected.matches("<quoted>").count(), 1, "{projected}");
            assert_eq!(
                projected.matches("Please check the preview.").count(),
                1,
                "{projected}"
            );
            assert!(!projected.contains("/tmp/sample.m4a"), "{projected}");
        }

        let other = db
            .send_direct_message(human, ("agent", "b"), &body, "other", time)
            .unwrap();
        assert!(
            !usable_dm_quote(&latest, &other),
            "similar content in another thread is not the source"
        );
        let mut mixed = rows.clone();
        let mut extra = rows[0].clone();
        extra.thread_id = Some(other.thread_id);
        extra.summary = "Independent conversation".into();
        mixed.push(extra);
        assert!(!render(&mixed).contains("Please check the preview."));
        db.unsend_message(
            &note.event_id,
            Some(&note.thread_id),
            human,
            "2026-11-26T10:01:02Z",
        )
        .unwrap();
        assert!(!render(&rows).contains("Please check the preview."));
    }

    #[test]
    fn desk_batches_show_only_the_new_message_and_leave_earlier_context_to_the_desk() {
        let store = crate::store::Store::open_in_memory().unwrap();
        let (human, me) = (("human", "human"), ("agent", "a"));
        store
            .send_direct_message(human, me, "why is it slow?", "d1", "2026-11-26T10:00:00Z")
            .unwrap();
        store
            .send_direct_message(
                me,
                human,
                "Checking the logs.",
                "d2",
                "2026-11-26T10:00:01Z",
            )
            .unwrap();
        let latest = store
            .send_direct_message(
                human,
                me,
                "and the duplicates?",
                "d3",
                "2026-11-26T10:00:02Z",
            )
            .unwrap();
        super::enqueue_direct_for_desk(&store, "a", &latest).unwrap();
        let open = store.list_open_desk_events("a", 10).unwrap();
        let text = super::desk_events_envelope(&open, &[]);
        assert!(text.contains("and the duplicates?"), "{text}");
        assert!(
            !text.contains("thread_context")
                && !text.contains("why is it slow?")
                && !text.contains("Checking the logs."),
            "{text}"
        );
        assert!(
            text.contains("reading the last few messages first only if it needs earlier context"),
            "{text}"
        );
    }

    #[test]
    fn a_human_message_marks_the_user_waiting_until_settled_and_a_peer_or_reaction_does_not() {
        let store = crate::store::Store::open_in_memory().unwrap();
        let mut peer = event(2, "b", "fyi", "agent:a");
        peer.actor_kind = "agent".into();
        peer.thread_id = "direct:agent:a|agent:b".into();
        super::enqueue_direct_for_desk(&store, "a", &peer).unwrap();
        let open = store.list_open_desk_events("a", 10).unwrap();
        let text = super::desk_events_envelope(&open, &[]);
        assert!(!text.contains("user_waiting"), "{text}");

        super::enqueue_direct_for_desk(&store, "a", &event(1, "human", "why so slow?", "agent:a"))
            .unwrap();
        let mut thumbs = event(3, "human", "", "agent:a");
        thumbs.payload = json!({"reaction": "thumbs_up", "recipient": "agent:a"});
        super::enqueue_direct_for_desk(&store, "a", &thumbs).unwrap();
        let open = store.list_open_desk_events("a", 10).unwrap();
        let human = open
            .iter()
            .find(|e| e.thread_id.as_deref() == Some("direct:agent:a|human:local"))
            .unwrap()
            .clone();
        let text = super::desk_events_envelope(&open, &[]);
        assert!(text.contains("user_waiting: the user is waiting"), "{text}");
        assert!(text.contains("never imply something is done"), "{text}");
        assert_eq!(text.matches("user_waiting=\"yes\"").count(), 1, "{text}");

        store
            .ack_desk_events("a", &[human.id.clone()], "2026-01-01T00:01:00Z")
            .unwrap();
        let settled = store.get_desk_event("a", &human.id).unwrap().unwrap();
        assert!(!super::desk_events_envelope(&[settled], &[]).contains("user_waiting"));
    }

    #[test]
    fn relay_question_skips_lead_and_agentless_sessions() {
        let store = crate::store::Store::open_in_memory().unwrap();
        store.create_agent(&agent("a")).unwrap();
        let state = waiting_question_state();
        super::relay_question(&store, crate::lead::SESSION_ID, &state);
        super::relay_question(&store, "sess-unknown", &state);
        assert!(thread_events(&store, "a").is_empty());
        // The relay_identity fallback must not post as `snippet` either.
        let snippet_thread = crate::coordination::direct_thread_id(
            ("agent", "snippet"),
            ("human", crate::coordination::LOCAL_HUMAN_ID),
        );
        assert!(
            store
                .recent_direct_thread_events(&snippet_thread, 50)
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn direct_answer_conflicts_when_no_question_waits() {
        let d = test_daemon();
        let res = super::direct_answer(
            State(d.clone()),
            Json(super::DirectAnswerReq {
                session: "sess-1".into(),
                question_event_id: "e1".into(),
                text: "yes".into(),
                answers: Default::default(),
            }),
        )
        .await;
        assert_eq!(res.status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn direct_answer_delivers_and_records_on_the_thread() {
        let d = test_daemon();
        let store = d.store.clone();
        store.create_agent(&agent("a")).unwrap();
        let state = waiting_question_state();
        import_waiting_session(&store, "sess-1", "a", &state);
        store.set_session_managed_by("sess-1", "agent").unwrap();
        super::relay_question(&store, "sess-1", &state);
        super::run_desk_fallbacks(&store, "2999-01-01T00:00:00Z", |_| Ok(true));
        let ask = thread_events(&store, "a")
            .into_iter()
            .find(|e| e.payload.get("auto").and_then(|v| v.as_str()) == Some("ask"))
            .unwrap();
        let mut rx = fake_session(&d, "sess-1").await;
        let mut answers = serde_json::Map::new();
        answers.insert("q0".into(), json!("wait"));
        let res = super::direct_answer(
            State(d.clone()),
            Json(super::DirectAnswerReq {
                session: "sess-1".into(),
                question_event_id: ask.event_id.clone(),
                text: "wait for review".into(),
                answers,
            }),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        let (input, source) = rx
            .try_recv()
            .expect("answer delivered to session")
            .unwrap_source();
        match input {
            LoopInput::Answer(text) => assert_eq!(text, "wait for review"),
            other => panic!("expected LoopInput::Answer, got {other:?}"),
        }
        let source = source.expect("a desk answer carries its source");
        assert_eq!((source.by.as_str(), source.via.as_str()), ("human", "desk"));
        let events = thread_events(&store, "a");
        let answer = events
            .iter()
            .find(|e| e.payload.get("auto").and_then(|v| v.as_str()) == Some("answer"))
            .expect("human answer event on the thread");
        assert_eq!(answer.actor_kind, "human");
        assert_eq!(answer.payload["body"], "wait for review");
        assert_eq!(answer.payload["answer_to"], ask.event_id);
        assert_eq!(answer.payload["answers"]["q0"], "wait");
        assert_eq!(answer.idempotency_key, format!("answer:{}", ask.event_id));
    }

    #[tokio::test]
    async fn a_pasted_item_block_in_an_answer_stays_words_on_every_route() {
        use futures_util::SinkExt;
        use tokio_tungstenite::tungstenite::Message as WsMessage;
        let meta = json!([{"id": "n", "md": "mine", "attach": true}]);
        for from in ["sess-1", "other"] {
            for (route, shape) in ["http", "socket", "agent", "own"]
                .into_iter()
                .flat_map(|route| (0..3).map(move |shape| (route, shape)))
            {
                let mut d = crate::serve::tests::test_daemon();
                d.store = crate::store::Store::open_in_memory().unwrap();
                let d = std::sync::Arc::new(d);
                let store = d.store.clone();
                store.create_agent(&agent("a")).unwrap();
                let state = waiting_question_state();
                import_waiting_session(&store, "sess-1", "a", &state);
                store.set_session_managed_by("sess-1", "agent").unwrap();
                super::relay_question(&store, "sess-1", &state);
                super::run_desk_fallbacks(&store, "2999-01-01T00:00:00Z", |_| Ok(true));
                let ask = super::latest_question_event(&store, "sess-1").unwrap();
                let sender = [("human".into(), crate::coordination::LOCAL_HUMAN_ID.into())];
                let items: Vec<_> = serde_json::from_value(meta.clone()).unwrap();
                let (body, kept) =
                    crate::items::prepare(&store, &sender, "original", &items).unwrap();
                let (id, original) = crate::items::address_message(&body, &kept);
                crate::items::replace_message(&store, &id, from, &kept).unwrap();
                let mut source = json!({"kind": "user_input", "text": original});
                crate::items::show_items(&store, from, [&mut source]);
                assert_eq!(source["message_id"], id, "the copied block is a live one");
                let (_, block) = original.split_once("\n\n").unwrap();
                let words = match shape {
                    0 => original.clone(),
                    1 => block.to_string(),
                    _ => format!("Quoted words.\n\n{block}\n{block}\n<items literal=other>"),
                };
                let mut rx = fake_session(&d, "sess-1").await;
                match route {
                    "http" => {
                        let res = super::direct_answer(
                            State(d.clone()),
                            Json(super::DirectAnswerReq {
                                session: "sess-1".into(),
                                question_event_id: ask.event_id.clone(),
                                text: words.clone(),
                                answers: Default::default(),
                            }),
                        )
                        .await;
                        assert_eq!(res.status(), StatusCode::OK);
                    }
                    "agent" => {
                        let queued = crate::mission_autonomy::QueuedAnswer {
                            session_id: "sess-1".into(),
                            answer: words.clone(),
                            by: "lead".into(),
                        };
                        crate::serve::autonomy::deliver_answer(&d, &queued)
                            .await
                            .unwrap();
                    }
                    _ => {
                        let app = axum::Router::new()
                            .route("/attach", axum::routing::get(crate::serve::ws::attach_ws))
                            .with_state(d.clone());
                        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                        let url =
                            format!("ws://{}/attach?session=sess-1", listener.local_addr().unwrap());
                        let server =
                            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
                        let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
                        let frame = if route == "own" {
                            json!({"kind": "user_message", "value": words, "meta": meta})
                        } else {
                            json!({"kind": "answer", "value": words})
                        };
                        ws.send(WsMessage::Text(frame.to_string().into()))
                            .await
                            .unwrap();
                        // The answer reaches the thread only after the session has it.
                        let arrived = || match route {
                            "own" => !rx.is_empty(),
                            _ => thread_events(&store, "a")
                                .iter()
                                .any(|e| e.payload["auto"] == "answer"),
                        };
                        tokio::time::timeout(std::time::Duration::from_secs(10), async {
                            while !arrived() {
                                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                            }
                        })
                        .await
                        .unwrap();
                        server.abort();
                    }
                }
                let text = match rx.try_recv().unwrap().unwrap_source().0 {
                    LoopInput::Answer(text) if route != "own" => text,
                    LoopInput::UserMessage(text) if route == "own" => text,
                    other => panic!("{route}: {other:?}"),
                };
                let mut view = json!([{"kind": "user_input", "text": text}]);
                let rows = view.as_array_mut().unwrap();
                crate::items::show_items(&store, "sess-1", rows.iter_mut());
                let case = format!("{route} {shape} from {from}");
                assert_eq!(view[0]["text"], words, "{case}");
                if route == "own" {
                    let fresh = view[0]["message_id"].as_str().expect("its own id");
                    assert_ne!(fresh, id, "{case}");
                    assert_eq!(view[0]["meta"][0]["id"], "n", "{case}");
                } else {
                    assert!(view[0].get("message_id").is_none(), "{case}");
                    assert!(view[0].get("meta").is_none(), "{case}");
                }
                if matches!(route, "http" | "socket") {
                    let events = thread_events(&store, "a");
                    let answer = events.iter().find(|e| e.payload["auto"] == "answer").unwrap();
                    assert_eq!(answer.payload["body"], words, "{case}");
                }
            }
        }
    }

    #[tokio::test]
    async fn session_screen_answer_mirrors_to_the_thread_once() {
        let d = test_daemon();
        let store = d.store.clone();
        store.create_agent(&agent("a")).unwrap();
        let state = waiting_question_state();
        import_waiting_session(&store, "sess-1", "a", &state);
        store.set_session_managed_by("sess-1", "agent").unwrap();
        super::relay_question(&store, "sess-1", &state);
        super::run_desk_fallbacks(&store, "2999-01-01T00:00:00Z", |_| Ok(true));
        // What the ws `answer` frame does: find the relayed question, mirror it.
        for _ in 0..2 {
            let question = super::latest_question_event(&store, "sess-1").unwrap();
            super::record_question_answer(&store, "sess-1", &question.event_id, "ship it", None);
        }
        let ask = thread_events(&store, "a")
            .into_iter()
            .find(|e| e.payload.get("auto").and_then(|v| v.as_str()) == Some("ask"))
            .unwrap();
        let answers: Vec<_> = thread_events(&store, "a")
            .into_iter()
            .filter(|e| e.payload.get("auto").and_then(|v| v.as_str()) == Some("answer"))
            .collect();
        assert_eq!(answers.len(), 1);
        assert_eq!(answers[0].payload["answer_to"], ask.event_id);
        assert_eq!(answers[0].payload["body"], "ship it");
    }
}
