//! Marks direct and group messages read at the moment a harness consumes
//! their envelope, and tells attached devices so the app can show "seen".

use serde_json::json;

/// The envelope `text` opens with when it is one of `tags`, else None.
///
/// A `note:` line may sit ahead of the tag by older steer/stop prefixes; the
/// tag itself stays intact.
fn envelope_body<'a>(text: &'a str, tags: &[&str]) -> Option<&'a str> {
    let mut body = text.trim_start();
    if let Some(rest) = body.strip_prefix("note:") {
        body = rest
            .split_once('\n')
            .map(|(_, after)| after.trim_start())
            .unwrap_or("");
    }
    tags.iter()
        .any(|tag| crate::envelope::is(body, tag))
        .then_some(body)
}

/// Extract `[msg:<event_id>]` references from a `<desk_events>` batch (which may
/// be preceded by a `now:` status block or `note:` line).
fn desk_event_msg_ids(text: &str) -> Vec<String> {
    let Some(start) = text.find("<desk_events") else {
        return Vec::new();
    };
    let slice = &text[start..];
    let mut ids = Vec::new();
    for line in slice.lines() {
        let trimmed = line.trim_start();
        if !trimmed.starts_with("<event ") {
            continue;
        }
        let mut rest = trimmed;
        while let Some(pos) = rest.find("[msg:") {
            let after = &rest[pos + 5..];
            if let Some(end) = after.find(']') {
                let id = after[..end].trim();
                if !id.is_empty() && !ids.iter().any(|existing| existing == id) {
                    ids.push(id.to_string());
                }
                rest = &after[end + 1..];
            } else {
                break;
            }
        }
    }
    ids
}

/// The chat a wake brought up to date, and the newest message it reached. Only
/// the service's own tag counts: one inside a message is escaped.
fn chat_so_far(text: &str) -> Option<(String, u64)> {
    let tag = &text[text.find("<chat_so_far ")?..];
    let thread = crate::envelope::attr(tag, "thread_id")?;
    let through = crate::envelope::attr(tag, "through")?.parse().ok()?;
    Some((thread, through))
}

/// The agent a session reads for: Lead, or the agent behind an inbox session.
fn session_agent(session_id: &str) -> Option<&str> {
    if session_id == crate::lead::SESSION_ID {
        Some(session_id)
    } else {
        session_id
            .strip_prefix("inbox-")
            .filter(|id| !id.is_empty())
    }
}

/// Record that the turn of `session_id` consumed the messages `text` carries.
///
/// `<direct_message>` envelopes mark that DM read; `<group_message>` and
/// `<owed_reply>` envelopes mark the post seen by the session's agent;
/// `<desk_events>` batches carry `[msg:<event_id>]` for either kind. Returns
/// whether anything was marked.
pub fn envelope_consumed(session_id: Option<&str>, text: &str) -> bool {
    let event_id = |body: &str| crate::envelope::attr(body, "event_id").filter(|id| !id.is_empty());
    let mut direct: Vec<String> = Vec::new();
    let mut group: Vec<String> = Vec::new();
    if let Some(body) = envelope_body(text, &["direct_message"]) {
        direct.extend(event_id(body));
    } else if let Some(body) = envelope_body(text, &["group_message", "owed_reply"]) {
        group.extend(event_id(body));
    } else if text.contains("<desk_events") {
        direct = desk_event_msg_ids(text);
        group = direct.clone();
    }
    let agent = session_id.and_then(session_agent);
    if agent.is_none() {
        group.clear();
    }
    if direct.is_empty() && group.is_empty() {
        return false;
    }
    let Some(store) = crate::session::store_for_sessions() else {
        return false;
    };
    if let (Some(session), Some((thread, through))) = (session_id, chat_so_far(text))
        && let Err(error) = store.note_chat_seen(session, &thread, through)
    {
        eprintln!("[catch up] {session}: {error}");
    }
    let now = chrono::Utc::now().to_rfc3339();
    let mut marked = false;
    for event_id in direct {
        if store.mark_direct_read_event(&event_id, &now).unwrap_or(0) == 0 {
            continue;
        }
        marked = true;
        crate::session::emit_device_event(json!({
            "kind": "coordination_event",
            "event": {"event_type": "direct_message.read", "event_id": event_id},
        }));
    }
    if let Some(agent) = agent
        && !group.is_empty()
    {
        for (event_id, thread_id) in store
            .mark_group_seen(agent, &group, &now)
            .unwrap_or_default()
        {
            marked = true;
            crate::session::emit_device_event(json!({
                "kind": "coordination_event",
                "event": {
                    "event_type": "group_message.seen",
                    "event_id": event_id,
                    "thread_id": thread_id,
                    "agent_id": agent,
                    "at": now,
                },
            }));
        }
    }
    marked
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::types::{Agent, AgentKind, AgentStatus};

    fn agent(id: &str) -> Agent {
        Agent {
            id: id.into(),
            display_name: id.into(),
            handle: id.into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        }
    }

    fn store() -> crate::store::Store {
        crate::session::store_for_sessions().expect("session store")
    }

    fn send(agent_id: &str, key: &str) -> crate::coordination::types::CoordinationEvent {
        store()
            .send_direct_message_typed(
                ("human", "local"),
                ("agent", agent_id),
                "hello",
                key,
                "2026-01-01T00:00:00Z",
                None,
                None,
                None,
                Default::default(),
            )
            .unwrap()
    }

    fn envelope(event_id: &str) -> String {
        crate::envelope::Envelope::new("direct_message")
            .attr("event_id", event_id)
            .attr("thread_id", "direct:agent:x|human:local")
            .attr("from", "human:local")
            .attr("reply_to", "human")
            .child("body", "hi")
            .render()
    }

    #[tokio::test]
    async fn consumed_marks_the_event_read_and_pushes_the_frame() {
        let agent_id = "consumed-read-agent";
        store().create_agent(&agent(agent_id)).unwrap();
        let event = send(agent_id, "k-consumed-read");
        let mut rx = crate::session::subscribe_device_events();

        assert!(envelope_consumed(None, &envelope(&event.event_id)));

        let found = store()
            .direct_deliveries(&[event.event_id.clone()])
            .unwrap();
        assert!(found[&event.event_id].1.is_some(), "read_at set");
        let frame = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while let Ok(frame) = rx.recv().await {
                if frame["event"]["event_type"] == "direct_message.read"
                    && frame["event"]["event_id"] == event.event_id
                {
                    return frame;
                }
            }
            panic!("device event channel closed");
        })
        .await
        .expect("direct_message.read frame pushed");
        assert_eq!(frame["kind"], "coordination_event");
    }

    #[test]
    fn a_group_wake_is_seen_only_by_the_agent_whose_session_consumed_it() {
        let db = store();
        for id in ["seen-a", "seen-b"] {
            db.create_agent(&agent(id)).unwrap();
        }
        let group = db
            .create_group(
                "seen",
                ("human", "human"),
                &["seen-a".into(), "seen-b".into()],
                None,
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        let post = db
            .post_group_message(
                &group.id,
                ("human", "human"),
                "@seen-a @seen-b hi",
                &["seen-a".into(), "seen-b".into()],
                None,
                "k-seen",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        let batch = format!(
            "now: idle\n<desk_events count=\"1\">\n<event id=\"1\" kind=\"group\">[seen] human [msg:{}]: hi</event>\n</desk_events>",
            post.event_id
        );
        assert!(!envelope_consumed(None, &batch));
        assert!(envelope_consumed(Some("inbox-seen-a"), &batch));
        assert!(
            !envelope_consumed(Some("inbox-seen-a"), &batch),
            "replay is a no-op"
        );
        let receipts = db.group_receipts(&[post.event_id.clone()]).unwrap();
        let seen: Vec<(&str, bool)> = receipts[&post.event_id]
            .agents
            .iter()
            .map(|r| (r.agent_id.as_str(), r.seen_at.is_some()))
            .collect();
        assert_eq!(seen, vec![("seen-a", true), ("seen-b", false)]);
    }

    #[test]
    fn consumed_parses_plain_and_task_routed_forms_and_ignores_other_text() {
        let agent_id = "consumed-forms-agent";
        store().create_agent(&agent(agent_id)).unwrap();
        let plain = send(agent_id, "k-consumed-plain");
        let routed = send(agent_id, "k-consumed-routed");

        assert!(envelope_consumed(None, &envelope(&plain.event_id)));
        // The routed-to-task form can carry a `note:` line ahead of the tag.
        let routed_text = format!(
            "note: about task t1 (Task t1); routed to the session doing it.\n{}",
            envelope(&routed.event_id)
        );
        assert!(envelope_consumed(None, &routed_text));
        let found = store()
            .direct_deliveries(&[plain.event_id.clone(), routed.event_id.clone()])
            .unwrap();
        assert!(found[&plain.event_id].1.is_some());
        assert!(found[&routed.event_id].1.is_some());

        assert!(!envelope_consumed(None, "just a message"));
        assert!(!envelope_consumed(None, "<agent_reply from=\"agent:a\"/>"));
        assert!(!envelope_consumed(
            None,
            &envelope("").replace(" event_id=\"\"", "")
        ));
    }
}
