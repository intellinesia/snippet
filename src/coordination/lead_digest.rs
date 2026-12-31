//! Non-urgent agent updates to Lead: held unread, then shown together in a turn
//! Lead was starting anyway. An update is held while its delivery row is
//! undelivered, and is receipted by the write that saves the message showing it.
//! The harness carries the ids it rendered; message text never settles anything.

use std::sync::LazyLock;

use rusqlite::{Connection, params};

use super::direct::{MAX_DELIVERY_ATTEMPTS, PENDING_DIRECT, direct_columns, event_from_row};
use super::types::CoordinationEvent;
use super::{Store, StoreError, actor_ref};
use crate::envelope::Envelope;
use crate::lead::SESSION_ID as LEAD;

const TAG: &str = "status_digest";
const MAX_UPDATES: u32 = 50;
const MAX_BODY_CHARS: usize = 1_500;
/// Rendered size of the updates in one digest. One update always fits: a body of
/// the longest escapes is under 10 KB.
const MAX_DIGEST_BYTES: usize = 24_000;

/// A rendered digest and the updates it shows.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct LeadDigest {
    pub text: String,
    pub shown: Vec<String>,
}

/// A message to Lead that can wait: from an agent, typed as an update, not
/// urgent, and not carrying the user's words. Reads `e`.
const UPDATE_FOR_LEAD: &str = "(e.actor_kind <> 'human'
      AND COALESCE(json_extract(e.payload_json, '$.kind'), '') IN ('status', 'note', 'result')
      AND COALESCE(json_extract(e.payload_json, '$.urgency'), '') <> 'urgent'
      AND COALESCE(json_extract(e.payload_json, '$.forwarded_from.actor_kind'), '') <> 'human')";

/// True for a pending row `p`/`e` that must not wake Lead. The first live result
/// answering a question Lead asked is never held: it comes from the agent or the
/// session that was asked, and a withdrawn answer leaves the next one first.
pub(super) static HELD_FOR_LEAD: LazyLock<String> = LazyLock::new(|| {
    format!(
        "(p.actor_kind = 'agent' AND p.actor_id = '{LEAD}' AND e.actor_id <> '{LEAD}'
          AND {UPDATE_FOR_LEAD}
          AND NOT (json_extract(e.payload_json, '$.kind') = 'result' AND EXISTS (
                SELECT 1 FROM board_events q
                WHERE q.event_id = json_extract(e.payload_json, '$.reply_to')
                  AND q.event_type = 'direct_message.sent'
                  AND json_extract(e.payload_json, '$.reaction') IS NULL
                  AND COALESCE(json_extract(e.payload_json, '$.system'), 0) = 0
                  AND q.actor_kind = 'agent' AND q.actor_id = '{LEAD}'
                  AND json_extract(q.payload_json, '$.kind') IN ('question', 'blocker')
                  AND json_extract(q.payload_json, '$.unsent') IS NULL
                  AND json_extract(q.payload_json, '$.recipient') IN (
                        e.actor_kind || ':' || e.actor_id,
                        'session:' || json_extract(e.payload_json, '$.origin_session'),
                        'session:' || json_extract(e.payload_json, '$.origin_session') || '.json',
                        'session:' || json_extract(e.payload_json, '$.origin_session') || '/lanes/'
                            || json_extract(e.payload_json, '$.origin_lane'))
                  AND NOT EXISTS (
                        SELECT 1 FROM board_events r
                        WHERE r.thread_id = e.thread_id AND r.sequence < e.sequence
                          AND r.actor_kind = e.actor_kind AND r.actor_id = e.actor_id
                          AND (json_extract(q.payload_json, '$.recipient') = r.actor_kind || ':' || r.actor_id
                               OR (json_extract(r.payload_json, '$.origin_session') = json_extract(e.payload_json, '$.origin_session')
                                   AND json_extract(r.payload_json, '$.origin_lane') IS json_extract(e.payload_json, '$.origin_lane')))
                          AND json_extract(r.payload_json, '$.reply_to') = q.event_id
                          AND json_extract(r.payload_json, '$.kind') = 'result'
                          AND json_extract(r.payload_json, '$.unsent') IS NULL
                          AND json_extract(r.payload_json, '$.reaction') IS NULL
                          AND COALESCE(json_extract(r.payload_json, '$.system'), 0) = 0))))"
    )
});

/// Receipt the updates a saved message shows, inside the transaction that saves
/// it. An id that is not an update sent to Lead settles nothing.
pub(crate) fn receipt_shown(
    conn: &Connection,
    session_id: &str,
    shown: &[String],
    now: &str,
) -> Result<(), rusqlite::Error> {
    if session_id != LEAD {
        return Ok(());
    }
    for id in shown {
        conn.execute(
            &format!(
                "INSERT INTO message_deliveries
                 (event_id, recipient_kind, recipient_id, recipient, queued_at, delivered_at, read_at)
                 SELECT e.event_id, 'agent', ?2, ?3, e.created_at, ?4, ?4 FROM board_events e
                 WHERE e.event_id = ?1 AND e.event_type = 'direct_message.sent'
                   AND json_extract(e.payload_json, '$.recipient') = ?3 AND {UPDATE_FOR_LEAD}
                 ON CONFLICT(event_id, recipient) DO UPDATE SET
                    delivered_at = COALESCE(message_deliveries.delivered_at, excluded.delivered_at),
                    read_at = COALESCE(message_deliveries.read_at, excluded.read_at)"
            ),
            params![id, LEAD, actor_ref("agent", LEAD), now],
        )?;
    }
    Ok(())
}

/// An update Lead read in its thread needs no digest; without this its row would
/// stay queued for good.
pub(super) fn settle_read(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute(
        &format!(
            "UPDATE message_deliveries SET delivered_at = read_at
             WHERE recipient = ?1 AND read_at IS NOT NULL
               AND delivered_at IS NULL AND skipped_at IS NULL
               AND EXISTS (SELECT 1 FROM board_events e
                    JOIN board_participants p ON p.thread_id = e.thread_id
                    WHERE e.event_id = message_deliveries.event_id AND {})",
            *HELD_FOR_LEAD
        ),
        [actor_ref("agent", LEAD)],
    )
    .map(|_| ())
}

/// Tell devices that Lead has seen these updates.
pub(crate) fn announce_shown(shown: &[String]) {
    for id in shown {
        crate::session::emit_device_event(serde_json::json!({
            "kind": "coordination_event",
            "event": {"event_type": "direct_message.read", "event_id": id},
        }));
    }
}

/// How an update reads in the digest.
fn update_text(event: &CoordinationEvent) -> String {
    let body = event.payload["body"].as_str().unwrap_or_default();
    let mut text: String = body.chars().take(MAX_BODY_CHARS).collect();
    if text.len() < body.len() {
        text.push_str("… (cut; the thread has the full text)");
    }
    if text.trim().is_empty() {
        text = "(no text; see the thread)".into();
    }
    if let Some(items) = crate::items::summary(event) {
        text.push('\n');
        text.push_str(&items);
    }
    text
}

fn with_update(digest: Envelope, event: &CoordinationEvent) -> Envelope {
    let field = |key: &str| event.payload[key].as_str().unwrap_or_default();
    let bounded = |value: &str| value.chars().take(256).collect::<String>();
    digest.child_with(
        "update",
        &[
            ("event_id", event.event_id.as_str()),
            ("from", &bounded(&actor_ref(&event.actor_kind, &event.actor_id))),
            ("kind", field("kind")),
            ("thread_id", &bounded(&event.thread_id)),
            ("about_task", &bounded(field("about_task"))),
            ("at", &bounded(&event.created_at)),
        ],
        update_text(event),
    )
}

fn render(updates: &[CoordinationEvent]) -> LeadDigest {
    // Reserve the outer envelope and note; each child estimate also includes a wrapper.
    let mut size = 512;
    let fit = updates
        .iter()
        .take_while(|event| {
            size += with_update(Envelope::new(TAG), event).render().len();
            size <= MAX_DIGEST_BYTES
        })
        .count()
        .max(1)
        .min(updates.len());
    let digest = Envelope::new(TAG)
        .attr("count", fit.to_string())
        .child(
            "note",
            "Context only: updates agents sent since your last turn. They need no reply, check or follow-up; their owners have the work.",
        );
    LeadDigest {
        text: updates[..fit].iter().fold(digest, with_update).render(),
        shown: updates[..fit].iter().map(|e| e.event_id.clone()).collect(),
    }
}

impl Store {
    /// Updates held for Lead, oldest first.
    pub(crate) fn held_lead_updates(
        &self,
        limit: u32,
    ) -> Result<Vec<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {} {PENDING_DIRECT} AND {} AND d.read_at IS NULL
                 ORDER BY e.created_at, e.sequence LIMIT ?1",
                direct_columns(),
                *HELD_FOR_LEAD
            ))?;
            stmt.query_map(
                params![
                    limit,
                    MAX_DELIVERY_ATTEMPTS,
                    chrono::Utc::now().to_rfc3339()
                ],
                event_from_row,
            )?
            .collect()
        })
    }

    /// Ids of the updates held for Lead in one thread.
    pub(crate) fn held_for_lead(
        &self,
        thread_id: &str,
    ) -> Result<std::collections::HashSet<String>, StoreError> {
        self.with_connection(|conn| {
            conn.prepare(&format!(
                "SELECT e.event_id {PENDING_DIRECT} AND {} AND d.read_at IS NULL AND e.thread_id = ?1",
                *HELD_FOR_LEAD
            ))?
            .query_map(
                params![
                    thread_id,
                    MAX_DELIVERY_ATTEMPTS,
                    chrono::Utc::now().to_rfc3339()
                ],
                |r| r.get(0),
            )?
            .collect()
        })
    }

    /// The digest to add to Lead's next request, leaving out updates in `unsaved`
    /// messages. What does not fit stays held for the turn after.
    pub(crate) fn lead_digest(&self, unsaved: &[String]) -> Result<Option<LeadDigest>, StoreError> {
        let mut updates = self.held_lead_updates(MAX_UPDATES + unsaved.len() as u32)?;
        updates.retain(|event| !unsaved.contains(&event.event_id));
        updates.truncate(MAX_UPDATES as usize);
        Ok((!updates.is_empty()).then(|| render(&updates)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Map, Value, json};

    const AT: &str = "2026-01-01T00:00:00Z";

    fn send(db: &Store, from: (&str, &str), to: &str, key: &str, extra: Value) -> String {
        let extra: Map<String, Value> = extra.as_object().cloned().unwrap();
        db.send_direct_message_typed(from, ("agent", to), key, key, AT, None, None, None, extra)
            .unwrap()
            .event_id
    }

    fn wakes(db: &Store) -> Vec<String> {
        db.list_pending_direct_deliveries(50, "9999")
            .unwrap()
            .into_iter()
            .filter(|p| p.recipient_id == LEAD)
            .map(|p| p.event.event_id)
            .collect()
    }

    fn held(db: &Store) -> Vec<String> {
        let held = db.held_lead_updates(50).unwrap();
        held.into_iter().map(|e| e.event_id).collect()
    }

    #[test]
    fn only_non_urgent_agent_updates_are_held_for_lead() {
        for (from, extra, is_held) in [
            (("agent", "a"), json!({"kind": "status"}), true),
            (("agent", "a"), json!({"kind": "note"}), true),
            (("agent", "a"), json!({"kind": "result"}), true),
            (("session", "s"), json!({"kind": "status"}), true),
            (("agent", "a"), json!({}), false),
            (("agent", "a"), json!({"kind": "question"}), false),
            (("agent", "a"), json!({"kind": "blocker"}), false),
            (("agent", "a"), json!({"kind": "handoff_note"}), false),
            (
                ("agent", "a"),
                json!({"kind": "status", "urgency": "urgent"}),
                false,
            ),
            (
                ("agent", "a"),
                json!({"kind": "interrupt", "urgency": "urgent"}),
                false,
            ),
            (
                ("agent", "a"),
                json!({"kind": "note", "forwarded_from": {"actor_kind": "human"}}),
                false,
            ),
            (("human", "local"), json!({}), false),
            (("human", "local"), json!({"kind": "note"}), false),
        ] {
            let db = Store::open_in_memory().unwrap();
            let id = send(&db, from, LEAD, "m", extra.clone());
            let (expect_held, expect_wake) = if is_held {
                (vec![id], vec![])
            } else {
                (vec![], vec![id])
            };
            assert_eq!(held(&db), expect_held, "{from:?} {extra}");
            assert_eq!(wakes(&db), expect_wake, "{from:?} {extra}");
        }
        let db = Store::open_in_memory().unwrap();
        send(&db, ("agent", "a"), "b", "m", json!({"kind": "status"}));
        assert_eq!(
            db.list_pending_direct_deliveries(50, "9999").unwrap().len(),
            1
        );
        assert!(held(&db).is_empty(), "other desks keep their own inbox");
    }

    #[test]
    fn only_the_first_exact_result_to_leads_question_wakes_it() {
        let db = Store::open_in_memory().unwrap();
        let ask = send(
            &db,
            ("agent", LEAD),
            "a",
            "ask",
            json!({"kind": "question"}),
        );
        let told = send(&db, ("agent", LEAD), "a", "told", json!({"kind": "note"}));
        let mut expect_held = Vec::new();
        for (from, key, extra) in [
            ("a", "unrelated", json!({"kind": "result"})),
            (
                "a",
                "to a note",
                json!({"kind": "result", "reply_to": told}),
            ),
            ("a", "progress", json!({"kind": "status", "reply_to": ask})),
            ("b", "not asked", json!({"kind": "result", "reply_to": ask})),
        ] {
            expect_held.push(send(&db, ("agent", from), LEAD, key, extra));
        }
        let answer = send(
            &db,
            ("agent", "a"),
            LEAD,
            "answer",
            json!({"kind": "result", "reply_to": ask}),
        );
        expect_held.push(send(
            &db,
            ("agent", "a"),
            LEAD,
            "again",
            json!({"kind": "result", "reply_to": ask}),
        ));
        assert_eq!(wakes(&db), [answer]);
        assert_eq!(held(&db).len(), expect_held.len());
        assert!(held(&db).iter().all(|id| expect_held.contains(id)));
    }

    /// Save `shown` as Lead's harness does.
    fn save(db: &Store, session: &str, content: &str, shown: &[String]) {
        db.with_connection(|c| c.execute(
            "INSERT OR IGNORE INTO sessions(id,workspace_key,workspace,status,created_at,updated_at)
             VALUES(?1,'wk','/tmp','idle',?2,?2)", params![session, AT],
        )).unwrap();
        db.append_messages_showing(
            session,
            &[crate::llm::HarnessMessage::user(content.into())],
            shown,
            AT,
        )
        .unwrap();
    }

    fn marks(db: &Store, id: &str) -> (bool, bool) {
        let marks = db.direct_deliveries(&[id.to_string()]).unwrap();
        let (delivered, read) = &marks[id];
        (delivered.is_some(), read.is_some())
    }

    #[test]
    fn a_withdrawn_answer_leaves_its_correction_first() {
        for (recipient, from, origin) in [
            (("agent", "a"), ("agent", "a"), Some("work-1")),
            (("session", "work-1"), ("agent", "a"), Some("work-1")),
            (("session", "work-1"), ("session", "work-1"), None),
        ] {
            let db = Store::open_in_memory().unwrap();
            let kind = |k: &str, to: Option<&str>| {
                let mut extra = Map::from_iter([("kind".to_string(), json!(k))]);
                if let Some(to) = to {
                    extra.insert("reply_to".into(), json!(to));
                }
                extra
            };
            let ask = db
                .send_direct_message_typed(
                    ("agent", LEAD),
                    recipient,
                    "which?",
                    "ask",
                    AT,
                    None,
                    None,
                    None,
                    kind("question", None),
                )
                .unwrap()
                .event_id;
            let answer = |key: &str, origin: Option<&str>| {
                db.send_direct_message_typed(
                    from,
                    ("agent", LEAD),
                    key,
                    key,
                    AT,
                    origin,
                    None,
                    None,
                    kind("result", Some(&ask)),
                )
                .unwrap()
                .event_id
            };
            let first = answer("wrong", origin);
            assert_eq!(wakes(&db), [first.clone()], "{recipient:?}");
            db.unsend_message(&first, None, from, AT).unwrap();
            let fixed = answer("right", origin);
            let extra = answer("more", origin);
            assert_eq!(wakes(&db), [fixed], "{recipient:?}");
            assert_eq!(held(&db), [extra]);
        }
    }

    #[test]
    fn another_session_does_not_answer_the_session_lead_asked() {
        let db = Store::open_in_memory().unwrap();
        let ask = db
            .send_direct_message_typed(
                ("agent", LEAD),
                ("session", "work-1"),
                "which?",
                "ask",
                AT,
                None,
                None,
                None,
                Map::from_iter([("kind".to_string(), json!("question"))]),
            )
            .unwrap()
            .event_id;
        let other = db
            .send_direct_message_typed(
                ("agent", "b"),
                ("agent", LEAD),
                "me",
                "me",
                AT,
                Some("work-2"),
                None,
                None,
                Map::from_iter([
                    ("kind".to_string(), json!("result")),
                    ("reply_to".to_string(), json!(ask)),
                ]),
            )
            .unwrap()
            .event_id;
        assert!(wakes(&db).is_empty());
        assert_eq!(held(&db), [other]);
    }

    #[test]
    fn only_ids_the_harness_rendered_settle_an_update_sent_to_lead() {
        let db = Store::open_in_memory().unwrap();
        let status = json!({"kind": "status"});
        let update = send(&db, ("agent", "a"), LEAD, "update", status.clone());
        let question = send(
            &db,
            ("agent", "a"),
            LEAD,
            "asks",
            json!({"kind": "question"}),
        );
        let elsewhere = send(&db, ("agent", "a"), "b", "elsewhere", status);
        let digest = db.lead_digest(&[]).unwrap().unwrap();
        assert_eq!(digest.shown, [update.clone()]);

        save(&db, LEAD, &digest.text, &[]);
        assert_eq!(
            marks(&db, &update),
            (false, false),
            "pasted text settles nothing"
        );
        save(&db, "work-1", &digest.text, &digest.shown);
        assert_eq!(
            marks(&db, &update),
            (false, false),
            "only Lead's session settles"
        );
        save(&db, LEAD, "", &[question.clone(), elsewhere.clone()]);
        assert_eq!(marks(&db, &question), (false, false));
        assert_eq!(marks(&db, &elsewhere), (false, false));

        save(&db, LEAD, &digest.text, &digest.shown);
        assert_eq!(marks(&db, &update), (true, true));
        assert!(held(&db).is_empty());
        assert_eq!(wakes(&db), [question]);
    }

    #[test]
    fn an_update_lists_the_items_it_carries() {
        let db = Store::open_in_memory().unwrap();
        let meta = json!([{"id": "log", "kind": "note", "title": "Build log", "size": 9, "ref": "x", "attach": true}]);
        let with = send(&db, ("agent", "a"), LEAD, "with", json!({"kind": "status", "meta": meta}));
        let digest = db.lead_digest(&[]).unwrap().unwrap().text;
        assert!(digest.contains(&format!("read.item event_id={with} ")), "{digest}");
        assert!(digest.contains("Build log"), "{digest}");
        let db = Store::open_in_memory().unwrap();
        send(&db, ("agent", "a"), LEAD, "plain", json!({"kind": "status"}));
        assert!(!db.lead_digest(&[]).unwrap().unwrap().text.contains("read.item"));
    }

    #[test]
    fn a_large_backlog_is_shown_in_bounded_parts_without_loss() {
        let db = Store::open_in_memory().unwrap();
        let mut sent: Vec<String> = (0..70)
            .map(|n| {
                let body = format!("{n} {}", "\"".repeat(1_490));
                let items: Vec<_> = (0..8)
                    .map(|i| json!({"id": format!("i{i}"), "kind": "note", "title": "\"".repeat(200), "size": 9, "ref": "x", "attach": true}))
                    .collect();
                send(&db, ("agent", "a"), LEAD, &body, json!({"kind": "status", "about_task": "&".repeat(6000), "meta": items}))
            })
            .collect();
        let mut shown = Vec::new();
        while let Some(digest) = db.lead_digest(&[]).unwrap() {
            assert!(!digest.shown.is_empty() && digest.text.len() <= MAX_DIGEST_BYTES);
            let again = db.lead_digest(&digest.shown).unwrap();
            assert!(again.is_none_or(|a| a.shown.iter().all(|id| !digest.shown.contains(id))));
            save(&db, LEAD, &digest.text, &digest.shown);
            shown.extend(digest.shown);
        }
        sent.sort();
        shown.sort();
        assert_eq!(shown, sent);
    }

    #[test]
    fn an_update_lead_read_in_its_thread_is_settled() {
        let db = Store::open_in_memory().unwrap();
        let update = send(
            &db,
            ("agent", "a"),
            LEAD,
            "update",
            json!({"kind": "status"}),
        );
        let question = send(
            &db,
            ("agent", "a"),
            LEAD,
            "asks",
            json!({"kind": "question"}),
        );
        let thread = db.event_by_id(&update).unwrap().unwrap().thread_id;
        assert!(db.held_for_lead(&thread).unwrap().contains(&update));
        db.mark_direct_read("agent", LEAD, &thread, AT).unwrap();
        assert_eq!(marks(&db, &update), (true, true));
        assert!(db.lead_digest(&[]).unwrap().is_none());
        assert_eq!(wakes(&db), [question], "a read question still wakes");
    }

    #[test]
    fn a_withdrawn_update_is_not_shown() {
        let db = Store::open_in_memory().unwrap();
        let victim = send(
            &db,
            ("agent", "a"),
            LEAD,
            "victim",
            json!({"kind": "status"}),
        );
        let id = send(&db, ("agent", "b"), LEAD, "kept", json!({"kind": "status"}));
        db.unsend_message(&victim, None, ("agent", "a"), AT)
            .unwrap();
        assert_eq!(held(&db), [id]);
    }
}
