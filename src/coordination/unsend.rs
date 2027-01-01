//! Unsending a channel message: a group post or a direct/chat message.
//!
//! The event keeps its id, sequence and delivery rows so paging, replies,
//! reactions and desk references stay valid; its payload is redacted in place
//! to routing metadata plus an `unsent` stamp. Wakes not yet delivered are
//! closed, desk rows not yet shown are scrubbed, and journal notifications
//! sourced from it are revoked. Nothing is posted to the channel. What a model
//! already read stays in its context.

use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};

use super::direct::event_from_row;
use super::types::CoordinationEvent;
use super::{Store, StoreError};

pub const UNSEND_WINDOW_SECS: i64 = 30 * 60;

const KEPT_KEYS: &[&str] = &[
    "from_kind",
    "from_id",
    "recipient",
    "request_fingerprint",
    "in_reply_to",
    "reply_to",
    "origin_session",
    "origin_lane",
    "about_task",
    "channel",
];

const CARD_KEYS: &[&str] = &[
    "reaction", "approval", "question", "notice", "system", "auto",
];

#[derive(Debug, thiserror::Error)]
pub enum UnsendError {
    #[error("no message `{0}`")]
    NotFound(String),
    #[error("message `{event_id}` is not in thread `{thread_id}`")]
    WrongThread { event_id: String, thread_id: String },
    #[error("message `{0}` cannot be unsent: {1}")]
    NotUnsendable(String, &'static str),
    #[error("only the user can unsend another participant's message")]
    NotAllowed,
    /// The file it shows settled a request, and that receipt has to stay true.
    #[error(
        "message `{0}` delivered the file for a finished request, so it can't be unsent; send a correction instead"
    )]
    SettledRequest(String),
    #[error("message `{0}` was already unsent")]
    AlreadyUnsent(String),
    #[error("message `{0}` is older than 30 minutes and can no longer be unsent")]
    Expired(String),
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl UnsendError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotFound(_) => "not_found",
            Self::WrongThread { .. } => "wrong_thread",
            Self::NotUnsendable(..) => "not_unsendable",
            Self::NotAllowed => "not_allowed",
            Self::SettledRequest(_) => "settled_request",
            Self::AlreadyUnsent(_) => "already_unsent",
            Self::Expired(_) => "expired",
            Self::Store(_) => "store",
        }
    }
}

impl From<rusqlite::Error> for UnsendError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Store(StoreError::Sqlite(error))
    }
}

#[derive(Debug, Clone)]
pub struct Unsent {
    pub event: CoordinationEvent,
    pub revoked_notifications: Vec<String>,
}

pub fn is_unsent(payload: &Value) -> bool {
    payload.get("unsent").is_some_and(|v| !v.is_null())
}

/// The live frame clients use to drop the row; not a notification.
pub fn unsent_frame(unsent: &Unsent) -> Value {
    let e = &unsent.event;
    json!({
        "kind": "message_unsent",
        "event_id": e.event_id,
        "thread_id": e.thread_id,
        "event_type": e.event_type,
        "sequence": e.sequence,
        "unsent": e.payload["unsent"],
        "revoked_notifications": unsent.revoked_notifications,
    })
}

/// Tell connected clients; neither frame becomes a notification.
pub fn announce(unsent: &Unsent) {
    crate::session::emit_device_event(unsent_frame(unsent));
    if !unsent.revoked_notifications.is_empty() {
        crate::session::emit_device_event(json!({
            "kind": "notification_revoked",
            "notification_ids": unsent.revoked_notifications,
            "source_key": unsent.event.event_id,
        }));
    }
}

fn redacted(payload: &Value, at: &str, by: (&str, &str)) -> Value {
    let mut out = serde_json::Map::new();
    for key in KEPT_KEYS {
        if let Some(value) = payload.get(*key) {
            out.insert((*key).to_string(), value.clone());
        }
    }
    out.insert("body".into(), json!(""));
    out.insert(
        "unsent".into(),
        json!({"at": at, "by_kind": by.0, "by_id": by.1}),
    );
    Value::Object(out)
}

fn millis(ts: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(ts)
        .ok()
        .map(|t| t.timestamp_millis())
}

impl Store {
    /// Unsend `event_id` as `actor`. The user (`human`) may unsend any channel
    /// message; anyone else only their own. `thread_id`, when given, must be the
    /// message's thread.
    pub fn unsend_message(
        &self,
        event_id: &str,
        thread_id: Option<&str>,
        actor: (&str, &str),
        now: &str,
    ) -> Result<Unsent, UnsendError> {
        let now_ms = millis(now).ok_or_else(|| {
            StoreError::InvalidInput(format!("`{now}` is not an RFC 3339 timestamp"))
        })?;
        let desk_now = super::desk_inbox::normalize_ts(now)?;
        let (event, notify_key, revoked) = self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let found = tx
                .query_row(
                    "SELECT event_id, thread_id, partition_key, sequence, event_type,
                            actor_kind, actor_id, payload_version, payload_json,
                            causation_id, correlation_id, idempotency_key, created_at
                     FROM board_events WHERE event_id = ?1",
                    params![event_id],
                    event_from_row,
                )
                .optional()?;
            let checked = check(found, event_id, thread_id, actor, now_ms);
            let mut event = match checked {
                Ok(event) => event,
                Err(error) => return Ok(Err(error)),
            };
            let settled: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM open_threads WHERE settled_link = ?1
                 AND settled_via = 'artifact_delivery' AND state = 'done')",
                [&event.event_id],
                |row| row.get(0),
            )?;
            if settled {
                return Ok(Err(UnsendError::SettledRequest(event_id.to_string())));
            }
            let notify_key = event.payload["notify_key"].as_str().map(str::to_string);
            let payload = redacted(&event.payload, now, actor);
            let changed = tx.execute(
                "UPDATE board_events SET payload_json = ?2
                 WHERE event_id = ?1 AND json_extract(payload_json, '$.unsent') IS NULL",
                params![event.event_id, payload.to_string()],
            )?;
            if changed == 0 {
                return Ok(Err(UnsendError::AlreadyUnsent(event_id.to_string())));
            }
            tx.execute("DELETE FROM item_files WHERE event_id=?1", [&event.event_id])?;
            tx.execute(
                "UPDATE message_deliveries
                 SET delivered_at = COALESCE(delivered_at, ?2), skipped_at = COALESCE(skipped_at, ?2)
                 WHERE event_id = ?1 AND delivered_at IS NULL AND recipient_kind <> 'human'",
                params![event.event_id, now],
            )?;
            tx.execute(
                "UPDATE message_deliveries
                 SET awaiting_reply = NULL,
                     read_at = CASE WHEN recipient_kind = 'human' THEN COALESCE(read_at, ?2) ELSE read_at END
                 WHERE event_id = ?1",
                params![event.event_id, now],
            )?;
            tx.execute(
                "DELETE FROM group_replies WHERE reply_event_id = ?1",
                params![event.event_id],
            )?;
            settle_round(&tx, &event)?;
            super::desk_inbox::scrub_unsent(&tx, &event.event_id, &desk_now)?;
            tx.execute("DELETE FROM loose_origins WHERE message_id=?1",params![event.event_id])?;
            let open_rows = {
                let mut q = tx.prepare("SELECT id,check_inbox_id,version,cycle FROM open_threads WHERE origin_message=?1 AND state NOT IN ('done','dropped','dormant')")?;
                q.query_map(params![event.event_id], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?
            };
            for (item_id, check_row, version, cycle) in open_rows {
                let changed = tx.execute(
                    "UPDATE open_threads SET state='dropped',phase='off',check_event=NULL,check_inbox_id=NULL,check_version=NULL,version=version+1,updated_at=?2 WHERE id=?1 AND version=?3 AND state NOT IN ('done','dropped','dormant')",
                    params![item_id, desk_now, version],
                )?;
                if changed != 1 {
                    continue;
                }
                if let Some(check_row) = check_row {
                    tx.execute(
                        "UPDATE desk_inbox SET resolved_at=?2,resolution='superseded',updated_at=?2 WHERE id=?1 AND resolved_at IS NULL",
                        params![check_row, desk_now],
                    )?;
                }
                tx.execute(
                    "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,'system','origin_unsent',?4,?5)",
                    params![
                        item_id,
                        version + 1,
                        cycle,
                        desk_now,
                        format!("unsend:{}:{}:{}", event.event_id, item_id, version)
                    ],
                )?;
            }
            if let Some(at_ms) = millis(&event.created_at) {
                let peer = event.payload["recipient"]
                    .as_str()
                    .and_then(|r| r.split_once(':'))
                    .map(|(_, id)| id.to_string())
                    .unwrap_or_default();
                tx.execute(
                    "DELETE FROM agent_last_dm WHERE at_ms = ?1 AND agent_id IN (?2, ?3)",
                    params![at_ms, event.actor_id, peer],
                )?;
            }
            let mut keys = vec![event.event_id.clone()];
            keys.extend(notify_key.clone());
            let revoked = revoke_notifications(&tx, &keys, now_ms / 1000)?;
            tx.commit()?;
            event.payload = payload;
            Ok(Ok((event, notify_key, revoked)))
        })??;
        if let Some(key) = notify_key {
            crate::mission_autonomy::drop_held_pings_in(self, &key);
        }
        Ok(Unsent {
            event,
            revoked_notifications: revoked,
        })
    }

    /// Notification ids revoked within the journal's retention, so a client
    /// catching up can withdraw what it already showed.
    pub fn revoked_notification_ids(&self) -> Result<Vec<String>, StoreError> {
        self.with_connection(|conn| {
            conn.prepare(
                "SELECT json_extract(payload_json, '$.notification_id') FROM notification_journal
                 WHERE json_extract(payload_json, '$.revoked_at') IS NOT NULL
                   AND json_extract(payload_json, '$.notification_id') IS NOT NULL
                   AND created_at >= ?1
                 ORDER BY event_id",
            )?
            .query_map(
                params![chrono::Utc::now().timestamp() - 24 * 60 * 60],
                |row| row.get::<_, String>(0),
            )?
            .collect()
        })
    }
}

fn check(
    found: Option<CoordinationEvent>,
    event_id: &str,
    thread_id: Option<&str>,
    actor: (&str, &str),
    now_ms: i64,
) -> Result<CoordinationEvent, UnsendError> {
    let event = found
        .filter(|e| {
            matches!(
                e.event_type.as_str(),
                "group_message" | "direct_message.sent"
            )
        })
        .ok_or_else(|| UnsendError::NotFound(event_id.to_string()))?;
    if let Some(thread) = thread_id
        && thread != event.thread_id
    {
        return Err(UnsendError::WrongThread {
            event_id: event_id.to_string(),
            thread_id: thread.to_string(),
        });
    }
    let human = actor.0 == "human";
    if !human && (event.actor_kind != actor.0 || event.actor_id != actor.1) {
        return Err(UnsendError::NotAllowed);
    }
    if is_unsent(&event.payload) {
        return Err(UnsendError::AlreadyUnsent(event_id.to_string()));
    }
    if CARD_KEYS.iter().any(|k| {
        event
            .payload
            .get(*k)
            .is_some_and(|v| !v.is_null() && v != &json!(false))
    }) {
        return Err(UnsendError::NotUnsendable(
            event_id.to_string(),
            "reactions, cards and daemon notices are not messages",
        ));
    }
    let age = millis(&event.created_at).map(|at| now_ms - at);
    if age.is_none_or(|age| age > UNSEND_WINDOW_SECS * 1000) {
        return Err(UnsendError::Expired(event_id.to_string()));
    }
    Ok(event)
}

/// An open, unanswered round whose newest post is unsent falls back to the
/// previous live human post of that round, or closes when none is left.
fn settle_round(conn: &rusqlite::Connection, event: &CoordinationEvent) -> rusqlite::Result<()> {
    if event.event_type != "group_message" || event.actor_kind != "human" {
        return Ok(());
    }
    let round: Option<(String, String)> = conn
        .query_row(
            "SELECT round_id, opened_at FROM group_rounds
             WHERE thread_id = ?1 AND status = 'open' AND latest_event_id = ?2",
            params![event.thread_id, event.event_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((round_id, opened_at)) = round else {
        return Ok(());
    };
    let previous: Option<String> = conn
        .query_row(
            "SELECT event_id FROM board_events
             WHERE thread_id = ?1 AND event_type = 'group_message' AND actor_kind = 'human'
               AND event_id <> ?2 AND sequence < ?3 AND created_at >= ?4
               AND json_extract(payload_json, '$.unsent') IS NULL
               AND json_extract(payload_json, '$.reaction') IS NULL
             ORDER BY sequence DESC LIMIT 1",
            params![event.thread_id, event.event_id, event.sequence, opened_at],
            |row| row.get(0),
        )
        .optional()?;
    match previous {
        Some(previous) => conn.execute(
            "UPDATE group_rounds SET latest_event_id = ?2 WHERE round_id = ?1",
            params![round_id, previous],
        )?,
        None => conn.execute(
            "UPDATE group_rounds SET status = 'closed' WHERE round_id = ?1",
            params![round_id],
        )?,
    };
    Ok(())
}

/// Strip journal notifications sourced from `keys` to a revoked stub. Replay
/// skips them and lists their ids under `revoked`.
fn revoke_notifications(
    conn: &rusqlite::Connection,
    keys: &[String],
    now: i64,
) -> rusqlite::Result<Vec<String>> {
    let mut revoked = Vec::new();
    for key in keys {
        let rows: Vec<(i64, String)> = conn
            .prepare(
                "SELECT j.event_id, j.payload_json FROM notification_journal j
                 JOIN notification_sources s ON s.event_id = j.event_id
                 WHERE s.source_key = ?1",
            )?
            .query_map(params![key], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        for (id, raw) in rows {
            let old: Value = serde_json::from_str(&raw).unwrap_or_else(|_| json!({}));
            if old.get("revoked_at").is_some() {
                continue;
            }
            let mut stub = serde_json::Map::new();
            for k in [
                "kind",
                "notification_id",
                "created_at",
                "expires_at",
                "destination",
                "thread_id",
                "source_key",
            ] {
                if let Some(v) = old.get(k) {
                    stub.insert(k.to_string(), v.clone());
                }
            }
            stub.insert("revoked_at".into(), json!(now));
            conn.execute(
                "UPDATE notification_journal SET payload_json = ?2 WHERE event_id = ?1",
                params![id, Value::Object(stub).to_string()],
            )?;
            if let Some(nid) = old["notification_id"].as_str() {
                revoked.push(nid.to_string());
            }
        }
    }
    Ok(revoked)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::desk_inbox::NewDeskEvent;
    use crate::coordination::types::{Agent, AgentKind, AgentStatus};

    const T0: &str = "2026-01-01T00:00:00+00:00";
    const T1: &str = "2026-01-01T00:00:10+00:00";
    const LIMIT: &str = "2026-01-01T00:30:00+00:00";
    const PAST: &str = "2026-01-01T00:30:01+00:00";

    fn group() -> (Store, String) {
        let db = Store::open_in_memory().unwrap();
        for id in ["a", "b"] {
            db.create_agent(&Agent {
                id: id.into(),
                display_name: id.into(),
                handle: id.into(),
                kind: AgentKind::Worker,
                status: AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        }
        let g = db
            .create_group(
                "build",
                ("human", "human"),
                &["a".into(), "b".into()],
                Some("a"),
                T0,
            )
            .unwrap();
        (db, g.id)
    }

    fn post(
        db: &Store,
        g: &str,
        who: (&str, &str),
        body: &str,
        mentions: &[&str],
        at: &str,
    ) -> CoordinationEvent {
        let mentions: Vec<String> = mentions.iter().map(|m| m.to_string()).collect();
        db.post_group_message(
            g,
            who,
            body,
            &mentions,
            None,
            &uuid::Uuid::new_v4().to_string(),
            at,
        )
        .unwrap()
    }

    #[test]
    fn permission_matrix_and_errors() {
        let (db, g) = group();
        let mine = post(&db, &g, ("agent", "a"), "a says", &[], T0);
        let human = post(&db, &g, ("human", "human"), "human says", &[], T0);
        assert!(matches!(
            db.unsend_message(&mine.event_id, None, ("agent", "b"), T1),
            Err(UnsendError::NotAllowed)
        ));
        assert!(matches!(
            db.unsend_message(&human.event_id, None, ("agent", "a"), T1),
            Err(UnsendError::NotAllowed)
        ));
        assert!(matches!(
            db.unsend_message(&mine.event_id, Some("group:other"), ("agent", "a"), T1),
            Err(UnsendError::WrongThread { .. })
        ));
        assert!(matches!(
            db.unsend_message("nope", None, ("human", "human"), T1),
            Err(UnsendError::NotFound(_))
        ));
        db.unsend_message(&mine.event_id, Some(&g), ("agent", "a"), T1)
            .unwrap();
        assert!(matches!(
            db.unsend_message(&mine.event_id, None, ("agent", "a"), T1),
            Err(UnsendError::AlreadyUnsent(_))
        ));
        let other = post(&db, &g, ("agent", "b"), "b says", &[], T0);
        let by_user = db
            .unsend_message(&other.event_id, None, ("human", "human"), T1)
            .unwrap();
        assert_eq!(by_user.event.payload["unsent"]["by_kind"], "human");
        let reaction = db
            .post_group_reaction(&g, ("agent", "a"), &human.event_id, "check", "rk", T1)
            .unwrap();
        assert!(matches!(
            db.unsend_message(&reaction.event_id, None, ("agent", "a"), T1),
            Err(UnsendError::NotUnsendable(..))
        ));
    }

    #[test]
    fn the_window_is_thirty_minutes_inclusive() {
        let (db, g) = group();
        let late = post(&db, &g, ("agent", "a"), "late", &[], T0);
        assert!(matches!(
            db.unsend_message(&late.event_id, None, ("human", "human"), PAST),
            Err(UnsendError::Expired(_))
        ));
        assert!(
            db.unsend_message(&late.event_id, None, ("agent", "a"), LIMIT)
                .is_ok()
        );
    }

    #[test]
    fn group_reads_previews_and_sequence_stay_coherent() {
        let (db, g) = group();
        let first = post(&db, &g, ("human", "human"), "keep me", &[], T0);
        let gone = post(&db, &g, ("agent", "a"), "secret @human", &["human"], T0);
        db.post_group_message(
            &g,
            ("human", "human"),
            "reply",
            &[],
            Some(&gone.event_id),
            "rq",
            T1,
        )
        .unwrap();
        db.unsend_message(&gone.event_id, None, ("agent", "a"), T1)
            .unwrap();

        let events = db.events_for_thread(&g, 0, 10).unwrap();
        let row = events.iter().find(|e| e.event_id == gone.event_id).unwrap();
        assert_eq!(row.sequence, gone.sequence);
        assert_eq!(row.payload["body"], "");
        assert!(row.payload.get("mentions").is_none());
        assert!(is_unsent(&row.payload));
        assert!(!serde_json::to_string(&events).unwrap().contains("secret"));
        let quoted = events
            .iter()
            .find(|e| e.payload["in_reply_to"] == gone.event_id.as_str());
        assert!(quoted.is_some());

        let next = post(&db, &g, ("agent", "b"), "after", &[], T1);
        assert_eq!(next.sequence, events.last().unwrap().sequence + 1);
        db.unsend_message(&next.event_id, None, ("agent", "b"), T1)
            .unwrap();
        let summary = db.get_group(&g).unwrap().unwrap();
        let last = summary.last_message.unwrap();
        assert_eq!(last.body, "reply");
        let before = db.events_before(&g, u64::MAX >> 1, 10).unwrap();
        assert!(before.iter().all(|e| !is_unsent(&e.payload)));
        assert!(before.iter().any(|e| e.event_id == first.event_id));
    }

    #[test]
    fn pending_wakes_close_and_a_reply_claim_is_released() {
        let (db, g) = group();
        let ask = post(&db, &g, ("human", "human"), "@b look", &["b"], T0);
        assert!(!db.list_pending_group_deliveries(50, T1).unwrap().is_empty());
        let reply = db
            .post_group_message(
                &g,
                ("agent", "b"),
                "on it",
                &[],
                Some(&ask.event_id),
                "r1",
                T0,
            )
            .unwrap();
        db.unsend_message(&ask.event_id, None, ("human", "human"), T1)
            .unwrap();
        let pending = db.list_pending_group_deliveries(50, PAST).unwrap();
        assert!(pending.iter().all(|p| p.event.event_id != ask.event_id));
        assert!(db.open_group_round(&g).unwrap().is_none());

        let ask2 = post(&db, &g, ("human", "human"), "@b again", &["b"], T0);
        let r2 = db
            .post_group_message(
                &g,
                ("agent", "b"),
                "first try",
                &[],
                Some(&ask2.event_id),
                "r2",
                T0,
            )
            .unwrap();
        db.unsend_message(&r2.event_id, None, ("agent", "b"), T1)
            .unwrap();
        db.post_group_message(
            &g,
            ("agent", "b"),
            "second try",
            &[],
            Some(&ask2.event_id),
            "r3",
            T1,
        )
        .unwrap();
        assert!(!reply.event_id.is_empty());
    }

    #[test]
    fn direct_messages_unsend_and_stop_their_wake_and_preview() {
        let (db, _) = group();
        let older = db
            .send_direct_message(("agent", "a"), ("human", "local"), "older", "d0", T0)
            .unwrap();
        let dm = db
            .send_direct_message(("agent", "a"), ("human", "local"), "private", "d1", T1)
            .unwrap();
        assert_eq!(
            db.agent_last_message_or_backfill("a")
                .unwrap()
                .unwrap()
                .text,
            "private"
        );
        db.unsend_message(&dm.event_id, Some(&dm.thread_id), ("agent", "a"), T1)
            .unwrap();
        assert_eq!(
            db.agent_last_message_or_backfill("a")
                .unwrap()
                .unwrap()
                .text,
            "older"
        );
        let page = db.direct_thread_events(&dm.thread_id, 0, 10).unwrap();
        assert!(!serde_json::to_string(&page).unwrap().contains("private"));
        assert_eq!(page.len(), 2);
        let threads = db.list_direct_threads("human", "local").unwrap();
        assert_eq!(threads[0].unread, 1);
        assert!(older.sequence < dm.sequence);

        let to_agent = db
            .send_direct_message(("human", "local"), ("agent", "b"), "wake b", "d2", T1)
            .unwrap();
        let pending = |db: &Store| {
            db.list_pending_direct_deliveries(50, PAST)
                .unwrap()
                .into_iter()
                .filter(|p| p.event.event_id == to_agent.event_id)
                .count()
        };
        assert_eq!(pending(&db), 1);
        db.unsend_message(&to_agent.event_id, None, ("human", "local"), T1)
            .unwrap();
        assert_eq!(pending(&db), 0);
        let inbox = db.read_inbox("b", &Default::default(), 10).unwrap();
        assert!(inbox.iter().all(|e| e.event_id != to_agent.event_id));
    }

    #[test]
    fn undelivered_desk_rows_are_scrubbed_and_delivered_ones_kept() {
        let (db, g) = group();
        let one = post(&db, &g, ("human", "human"), "one", &[], T0);
        let two = post(&db, &g, ("human", "human"), "two", &[], T0);
        let chat = |id: &str, body: &str| NewDeskEvent {
            agent_id: "a".into(),
            kind: "group".into(),
            thread_id: Some(g.clone()),
            reply_thread: Some(g.clone()),
            summary: format!("[build] human [msg:{id}]: {body}"),
            wake: true,
            ..Default::default()
        };
        db.enqueue_desk_event(&chat(&one.event_id, "one"), T0)
            .unwrap();
        let row = db
            .enqueue_desk_event(&chat(&two.event_id, "two"), T0)
            .unwrap();
        db.unsend_message(&one.event_id, None, ("human", "human"), T1)
            .unwrap();
        let row = db.get_desk_event("a", &row.id).unwrap().unwrap();
        assert!(!row.summary.contains(": one"));
        assert!(row.summary.contains(": two"));
        assert_eq!(row.payload["count"], 1);

        db.claim_desk_batch(
            &crate::coordination::desk_inbox::DeskBatch {
                agent_id: "a".into(),
                events: vec![row.clone()],
            },
            T1,
        )
        .unwrap();
        db.unsend_message(&two.event_id, None, ("human", "human"), T1)
            .unwrap();
        let frozen = db.get_desk_event("a", &row.id).unwrap().unwrap();
        assert!(frozen.summary.contains(": two"));
        assert!(frozen.resolved_at.is_none());

        let three = post(&db, &g, ("human", "human"), "three", &[], T1);
        let lone = db
            .enqueue_desk_event(&chat(&three.event_id, "three"), T1)
            .unwrap();
        db.unsend_message(&three.event_id, None, ("human", "human"), T1)
            .unwrap();
        let lone = db.get_desk_event("a", &lone.id).unwrap().unwrap();
        assert_eq!(lone.resolution.as_deref(), Some("unsent"));
        assert!(!lone.summary.contains("three"));
    }

    #[test]
    fn journal_notifications_from_the_message_are_revoked() {
        let (db, g) = group();
        let mention = post(&db, &g, ("agent", "a"), "look @human", &["human"], T0);
        let mut extra = serde_json::Map::new();
        extra.insert("notify_key".into(), json!("nk-1"));
        let dm = db
            .send_direct_message_typed(
                ("agent", "a"),
                ("human", "local"),
                "pinged",
                "d1",
                T0,
                None,
                None,
                None,
                extra,
            )
            .unwrap();
        let journal = |body: &str, key: &str| {
            db.append_notification_event(json!({"kind": "ping", "title": "a", "message": body, "body": body, "source_key": key}), 86400)
                .unwrap()
        };
        let n1 = journal("look @human", &mention.event_id);
        let n2 = journal("pinged", "nk-1");
        let keep = journal("unrelated", "other");

        let unsent = db
            .unsend_message(&mention.event_id, None, ("agent", "a"), T1)
            .unwrap();
        assert_eq!(
            unsent.revoked_notifications,
            vec![n1["notification_id"].as_str().unwrap().to_string()]
        );
        db.unsend_message(&dm.event_id, None, ("agent", "a"), T1)
            .unwrap();

        let rows = db.notification_events_since(0, 50).unwrap();
        let text = serde_json::to_string(&rows).unwrap();
        assert!(!text.contains("look @human") && !text.contains("pinged"));
        assert!(text.contains("unrelated"));
        let revoked = db.revoked_notification_ids().unwrap();
        assert_eq!(revoked.len(), 2);
        assert!(revoked.contains(&n2["notification_id"].as_str().unwrap().to_string()));
        assert!(!revoked.contains(&keep["notification_id"].as_str().unwrap().to_string()));

        let frame = unsent_frame(&unsent);
        assert_eq!(frame["kind"], "message_unsent");
        assert_eq!(frame["event_id"], mention.event_id.as_str());
        assert!(!frame.to_string().contains("look @human"));
    }
}
