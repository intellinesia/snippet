use rusqlite::{OptionalExtension, params};
use serde_json::Value;

use super::{Store, StoreError, types::CoordinationEvent};

/// Transactional event append: same idempotency and sequence rules as
/// [`Store::append_event`], but the caller owns commit/rollback.
pub(crate) fn append_event_tx(
    tx: &rusqlite::Transaction<'_>,
    event: &CoordinationEvent,
) -> Result<CoordinationEvent, rusqlite::Error> {
    if let Some(existing) = tx
        .query_row(
            "SELECT event_id, thread_id, partition_key, sequence, event_type,
                    actor_kind, actor_id, payload_version, payload_json,
                    causation_id, correlation_id, idempotency_key, created_at
             FROM board_events
             WHERE thread_id = ?1 AND actor_id = ?2 AND idempotency_key = ?3",
            params![event.thread_id, event.actor_id, event.idempotency_key],
            event_from_row,
        )
        .optional()?
    {
        return Ok(existing);
    }

    tx.execute(
        "INSERT OR IGNORE INTO board_threads
         (id, scope, subject_id, title, created_at)
         VALUES (?1, 'system', NULL, 'Coordination', ?2)",
        params![event.thread_id, event.created_at],
    )?;

    let next_sequence: u64 = tx.query_row(
        "SELECT COALESCE(MAX(sequence), 0) + 1 FROM board_events
             WHERE partition_key = ?1",
        params![event.partition_key],
        |row| row.get(0),
    )?;
    let sequence = if event.sequence == 0 {
        next_sequence
    } else if next_sequence != event.sequence {
        return Err(rusqlite::Error::InvalidParameterName(format!(
            "event sequence must be {next_sequence}"
        )));
    } else {
        event.sequence
    };

    let mut event = event.clone();
    crate::attachments::stamp(&mut event.payload);
    let payload = serde_json::to_string(&event.payload)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    tx.execute(
        "INSERT INTO board_events
         (event_id, thread_id, partition_key, sequence, event_type, actor_kind,
          actor_id, payload_version, payload_json, causation_id, correlation_id,
          idempotency_key, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        params![
            event.event_id,
            event.thread_id,
            event.partition_key,
            sequence,
            event.event_type,
            event.actor_kind,
            event.actor_id,
            event.payload_version,
            payload,
            event.causation_id,
            event.correlation_id,
            event.idempotency_key,
            event.created_at,
        ],
    )?;
    crate::items::record(tx, &event)?;
    super::loose_ends::settle_shown_file_tx(tx, &event)?;
    if event.actor_kind == "agent" {
        tx.execute(
            "UPDATE tasks SET last_progress_at = ?2 WHERE thread_id = ?1 AND status = 'in_progress'",
            params![event.thread_id, event.created_at],
        )?;
    }
    event.sequence = sequence;
    Ok(event)
}

impl Store {
    // Record intent and notify together before admitting a change, not as a claim of success.
    pub(crate) fn record_task_takeover(
        &self,
        task: &super::Task,
        owner: &str,
        action: &str,
        reason: &str,
        now: &str,
    ) -> Result<(), StoreError> {
        let at = super::desk_inbox::normalize_ts(now)?;
        let id = uuid::Uuid::new_v4().to_string();
        let body = format!("Lead requested tasks.{action} on {}: {reason}", task.id);
        let event = CoordinationEvent {
            event_id: id.clone(),
            thread_id: task.thread_id.clone(),
            partition_key: format!("thread:{}", task.thread_id),
            sequence: 0,
            event_type: "task.takeover".into(),
            actor_kind: "agent".into(),
            actor_id: crate::lead::SESSION_ID.into(),
            payload_version: 1,
            payload: serde_json::json!({
                "task_id": task.id, "owner": owner, "action": action,
                "takeover_reason": reason, "body": body,
            }),
            causation_id: None,
            correlation_id: Some(task.id.clone()),
            idempotency_key: id.clone(),
            created_at: at.clone(),
        };
        self.with_connection(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
            append_event_tx(&tx, &event)?;
            if !owner.is_empty() {
                let notice = super::desk_inbox::NewDeskEvent {
                    agent_id: owner.into(),
                    kind: "task_takeover".into(),
                    source_ref: Some(id),
                    summary: body,
                    payload: Some(event.payload),
                    wake: true,
                    ..Default::default()
                };
                super::desk_inbox::insert_row(&tx, &notice, &at)?;
            }
            tx.commit()
        })
    }

    /// A wake may finish long after it was configured. Recheck its task room
    /// inside the append transaction so removal or reassignment takes effect.
    pub(crate) fn append_wake_task_report(
        &self, task_id: &str, owner: &str, kind: crate::agent_wakes::OwnerKind, body: &str,
    ) -> Result<Option<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let Some(thread) = crate::agent_wakes::permitted_task_room(&tx, owner, kind, task_id)? else { return Ok(None); };
            let event = CoordinationEvent {
                event_id: uuid::Uuid::new_v4().to_string(),
                partition_key: format!("thread:{thread}"), thread_id: thread,
                sequence: 0, event_type: "message.posted".into(), actor_kind: kind.board_actor().into(),
                actor_id: owner.into(), payload_version: 1,
                payload: serde_json::json!({"body": body, "task_id": task_id, "origin_session": crate::agent_wakes::session_for(owner, kind)}),
                causation_id: None, correlation_id: Some(task_id.into()),
                idempotency_key: uuid::Uuid::new_v4().to_string(), created_at: chrono::Utc::now().to_rfc3339(),
            };
            let saved = append_event_tx(&tx, &event)?;
            tx.commit()?;
            Ok(Some(saved))
        })
    }

    /// Append an event atomically. Repeating an idempotency
    /// key returns the original event without creating a duplicate sequence.
    pub fn append_event(&self, event: &CoordinationEvent) -> Result<CoordinationEvent, StoreError> {
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let saved = append_event_tx(&tx, event)?;
            tx.commit()?;
            Ok(saved)
        })
    }

    pub fn event_by_id(&self, event_id: &str) -> Result<Option<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT event_id, thread_id, partition_key, sequence, event_type,
                        actor_kind, actor_id, payload_version, payload_json,
                        causation_id, correlation_id, idempotency_key, created_at
                 FROM board_events
                 WHERE event_id = ?1",
                params![event_id],
                event_from_row,
            )
            .optional()
        })
    }

    pub fn events_for_thread(
        &self,
        thread_id: &str,
        after_sequence: u64,
        limit: u32,
    ) -> Result<Vec<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT event_id, thread_id, partition_key, sequence, event_type,
                        actor_kind, actor_id, payload_version, payload_json,
                        causation_id, correlation_id, idempotency_key, created_at
                 FROM board_events WHERE thread_id = ?1 AND sequence > ?2
                 ORDER BY sequence LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![thread_id, after_sequence, limit], event_from_row)?;
            rows.collect()
        })
    }

    /// The most recent `limit` events on a thread, returned oldest→newest.
    /// Used to give a newly-woken participant a bounded slice of room history
    /// without replaying the whole thread.
    pub fn recent_events_for_thread(
        &self,
        thread_id: &str,
        limit: u32,
    ) -> Result<Vec<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT event_id, thread_id, partition_key, sequence, event_type,
                        actor_kind, actor_id, payload_version, payload_json,
                        causation_id, correlation_id, idempotency_key, created_at
                 FROM board_events WHERE thread_id = ?1
                 ORDER BY sequence DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![thread_id, limit], event_from_row)?;
            let mut events = rows.collect::<Result<Vec<_>, _>>()?;
            events.reverse();
            Ok(events)
        })
    }

    /// The `(after_sequence, limit)` that reads exactly the newest `limit` events
    /// up to and including `through`, or none when there are none.
    pub fn thread_window_through(
        &self,
        thread_id: &str,
        through: u64,
        limit: u32,
    ) -> Result<Option<(u64, u32)>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT MIN(sequence), COUNT(*) FROM (
                     SELECT sequence FROM board_events
                     WHERE thread_id = ?1 AND sequence <= ?2
                     ORDER BY sequence DESC LIMIT ?3)",
                params![thread_id, through, limit],
                |row| {
                    let lowest: Option<u64> = row.get(0)?;
                    let count: u32 = row.get(1)?;
                    Ok(lowest.map(|lowest| (lowest.saturating_sub(1), count)))
                },
            )
        })
    }

    /// The newest `limit` non-auto events on `thread_id` with `sequence < sequence`,
    /// returned oldest→newest.
    pub fn events_before(
        &self,
        thread_id: &str,
        sequence: u64,
        limit: u32,
    ) -> Result<Vec<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT event_id, thread_id, partition_key, sequence, event_type,
                        actor_kind, actor_id, payload_version, payload_json,
                        causation_id, correlation_id, idempotency_key, created_at
                 FROM board_events
                 WHERE thread_id = ?1
                   AND sequence < ?2
                   AND json_extract(payload_json, '$.auto') IS NULL
                   AND json_extract(payload_json, '$.unsent') IS NULL
                 ORDER BY sequence DESC LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![thread_id, sequence, limit], event_from_row)?;
            let mut events = rows.collect::<Result<Vec<_>, _>>()?;
            events.reverse();
            Ok(events)
        })
    }

    pub fn events_after(
        &self,
        partition_key: &str,
        after_sequence: u64,
        limit: u32,
    ) -> Result<Vec<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT event_id, thread_id, partition_key, sequence, event_type,
                        actor_kind, actor_id, payload_version, payload_json,
                        causation_id, correlation_id, idempotency_key, created_at
                 FROM board_events
                 WHERE partition_key = ?1 AND sequence > ?2
                 ORDER BY sequence LIMIT ?3",
            )?;
            let rows = stmt.query_map(
                params![partition_key, after_sequence, limit],
                event_from_row,
            )?;
            rows.collect()
        })
    }

    /// Origin-card events in a thread whose `approval`/`question` payload has
    /// no `outcome` yet — the set the outcome sweep considers stamping.
    pub fn unstamped_card_events(
        &self,
        thread_id: &str,
    ) -> Result<Vec<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT event_id, thread_id, partition_key, sequence, event_type,
                        actor_kind, actor_id, payload_version, payload_json,
                        causation_id, correlation_id, idempotency_key, created_at
                 FROM board_events
                 WHERE thread_id = ?1
                   AND (json_extract(payload_json, '$.approval.approval_id') IS NOT NULL
                        OR json_extract(payload_json, '$.question.question_id') IS NOT NULL)
                   AND json_extract(payload_json, '$.approval.outcome') IS NULL
                   AND json_extract(payload_json, '$.question.outcome') IS NULL
                 ORDER BY sequence",
            )?;
            let rows = stmt.query_map(params![thread_id], event_from_row)?;
            rows.collect()
        })
    }

    /// Write `outcome` into the event's `key` card payload, once: an existing
    /// outcome or a lost compare-and-swap returns `None`. Returns the thread
    /// id when this call did the stamping, so the caller can push the update
    /// frame.
    pub fn stamp_event_card_outcome(
        &self,
        event_id: &str,
        key: &str,
        outcome: &Value,
    ) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            let row = conn
                .query_row(
                    "SELECT thread_id, payload_json FROM board_events WHERE event_id = ?1",
                    params![event_id],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                )
                .optional()?;
            let Some((thread_id, raw)) = row else {
                return Ok(None);
            };
            let mut payload: Value = serde_json::from_str(&raw).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    1,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })?;
            let Some(card) = payload.get_mut(key).and_then(Value::as_object_mut) else {
                return Ok(None);
            };
            if card.contains_key("outcome") {
                return Ok(None);
            }
            card.insert("outcome".into(), outcome.clone());
            let updated = serde_json::to_string(&payload)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            let changed = conn.execute(
                "UPDATE board_events SET payload_json = ?2
                 WHERE event_id = ?1 AND payload_json = ?3",
                params![event_id, updated, raw],
            )?;
            Ok((changed == 1).then_some(thread_id))
        })
    }
}

pub(super) fn event_from_row(
    row: &rusqlite::Row<'_>,
) -> Result<CoordinationEvent, rusqlite::Error> {
    let payload_json: String = row.get(8)?;
    let mut payload: Value = serde_json::from_str(&payload_json).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(8, rusqlite::types::Type::Text, Box::new(error))
    })?;
    crate::attachments::name_files(&mut payload);
    Ok(CoordinationEvent {
        event_id: row.get(0)?,
        thread_id: row.get(1)?,
        partition_key: row.get(2)?,
        sequence: row.get(3)?,
        event_type: row.get(4)?,
        actor_kind: row.get(5)?,
        actor_id: row.get(6)?,
        payload_version: row.get(7)?,
        payload,
        causation_id: row.get(9)?,
        correlation_id: row.get(10)?,
        idempotency_key: row.get(11)?,
        created_at: row.get(12)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn event(sequence: u64, key: &str) -> CoordinationEvent {
        CoordinationEvent {
            event_id: format!("event-{key}"),
            thread_id: "thread-1".into(),
            partition_key: "goal:1".into(),
            sequence,
            event_type: "message.posted".into(),
            actor_kind: "agent".into(),
            actor_id: "agent-1".into(),
            payload_version: 1,
            payload: json!({"body": key}),
            causation_id: None,
            correlation_id: Some("goal-1".into()),
            idempotency_key: key.into(),
            created_at: "2026-01-01T00:00:00.000Z".into(),
        }
    }

    #[test]
    fn append_replay_is_idempotent() {
        let db = Store::open_in_memory().unwrap();
        let first = db.append_event(&event(1, "one")).unwrap();
        let replay = db.append_event(&event(1, "one")).unwrap();
        assert_eq!(replay, first);
        assert_eq!(db.events_after("goal:1", 0, 20).unwrap().len(), 1);
    }

    /// A key is unique per thread: reusing one in a second room is a new post,
    /// not a replay of the first room's message.
    #[test]
    fn idempotency_keys_are_scoped_to_their_thread() {
        let db = Store::open_in_memory().unwrap();
        db.append_event(&event(0, "status")).unwrap();
        let mut elsewhere = event(0, "status");
        elsewhere.event_id = "event-elsewhere".into();
        elsewhere.thread_id = "thread-2".into();
        elsewhere.partition_key = "thread:thread-2".into();
        let saved = db.append_event(&elsewhere).unwrap();
        assert_eq!(saved.thread_id, "thread-2");
        assert_eq!(db.events_for_thread("thread-2", 0, 10).unwrap().len(), 1);
    }

    #[test]
    fn events_for_thread_filters_other_threads() {
        let db = Store::open_in_memory().unwrap();
        let first = event(1, "first");
        db.append_event(&first).unwrap();
        let mut second = event(1, "second");
        second.event_id = "event-second".into();
        second.thread_id = "thread-other".into();
        second.partition_key = "thread:other".into();
        db.append_event(&second).unwrap();
        let events = db.events_for_thread("thread-1", 0, 20).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].idempotency_key, "first");
    }

    #[test]
    fn append_assigns_zero_sequence() {
        let db = Store::open_in_memory().unwrap();
        let mut first = event(0, "auto");
        first.event_id = "event-auto".into();
        let saved = db.append_event(&first).unwrap();
        assert_eq!(saved.sequence, 1);
    }

    #[test]
    fn sequences_are_partition_local() {
        let db = Store::open_in_memory().unwrap();
        db.append_event(&event(1, "one")).unwrap();
        let mut other = event(1, "two");
        other.partition_key = "session:1".into();
        other.event_id = "event-two".into();
        db.append_event(&other).unwrap();
        assert_eq!(db.events_after("goal:1", 0, 20).unwrap()[0].sequence, 1);
        assert_eq!(db.events_after("session:1", 0, 20).unwrap()[0].sequence, 1);
    }
}
