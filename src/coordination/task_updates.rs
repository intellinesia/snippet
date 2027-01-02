//! What a task's page says happened: the updates its agents wrote.
//!
//! An update is a quiet event in the task's own room. Only an agent writes one,
//! with `progress.report` or its final report; what the daemon does to a task is
//! recorded beside it under other event types and is never shown as an update.

use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::types::CoordinationEvent;
use super::{Store, StoreError};

pub(crate) const PROGRESS: &str = "task.progress";

/// Room events number from 1; rows kept from before they held the updates come
/// first, so paging back runs from one into the other.
const EVENT_IDS: i64 = 1_000_000_000;

/// One update, in the shape the apps have always read a task's log in.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TaskUpdate {
    pub id: i64,
    pub agent_id: String,
    /// `progress` or `reported`.
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub summary: String,
    /// The task.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    pub created_at: String,
}

fn update_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TaskUpdate> {
    let text: String = row.get(4)?;
    // Reports from before they led with the outcome.
    let summary = ["done", "blocked", "failed"]
        .iter()
        .find_map(|s| text.strip_prefix(&format!("Task reported {s}: ")))
        .unwrap_or(&text)
        .to_string();
    Ok(TaskUpdate {
        id: row.get(0)?,
        agent_id: row.get(1)?,
        kind: row.get(2)?,
        session_id: row.get(3)?,
        summary,
        correlation_id: row.get(5)?,
        created_at: row.get(6)?,
    })
}

fn event_columns() -> String {
    format!(
        "{EVENT_IDS} + e.sequence, e.actor_id,
         CASE e.event_type WHEN 'task.reported' THEN 'reported' ELSE 'progress' END,
         json_extract(e.payload_json, '$.origin_session'),
         COALESCE(json_extract(e.payload_json, '$.body'), ''), e.correlation_id, e.created_at"
    )
}

fn update_event(
    agent: &str,
    session: &str,
    lane: Option<&str>,
    task: Option<&str>,
    body: &str,
    key: &str,
    now: &str,
) -> CoordinationEvent {
    // Work outside a task keeps its updates under its session.
    let thread = task.map_or_else(|| format!("session:{session}"), super::Task::thread_for);
    let mut payload = serde_json::json!({
        "body": body, "task_id": task, "origin_session": session,
    });
    if let Some(lane) = lane {
        payload["lane"] = lane.into();
    }
    CoordinationEvent {
        event_id: uuid::Uuid::new_v4().to_string(),
        partition_key: format!("thread:{thread}"),
        thread_id: thread,
        sequence: 0,
        event_type: PROGRESS.into(),
        actor_kind: "agent".into(),
        actor_id: agent.into(),
        payload_version: 1,
        payload,
        causation_id: None,
        correlation_id: task.map(str::to_string),
        idempotency_key: key.into(),
        created_at: now.into(),
    }
}

/// Tell open pages. Nobody is woken: an update is there to be read.
fn announce(event: CoordinationEvent) {
    // Installed apps refresh a task's log on this one.
    crate::session::emit_device_event(serde_json::json!({
        "kind": "agent_board", "agent": event.actor_id, "correlation_id": event.correlation_id,
    }));
    crate::session::emit_device_event(serde_json::json!({
        "kind": "coordination_event", "event": event,
    }));
}

/// Only recover the chat from a genuine desk event acknowledged by task.start.
/// Prefer the recorded chat: a DM has a reply alias like `human`, not another
/// thread id. If the desk started from several chats, do not guess which one.
fn plan_finding_origin(
    conn: &rusqlite::Connection,
    desk: &str,
    task: Option<&str>,
) -> rusqlite::Result<Option<String>> {
    let Some(task) = task else { return Ok(None) };
    if let Some((_, thread)) = super::asks::task_origin(conn, desk, task)? {
        return Ok(Some(thread));
    }
    let mut query = conn.prepare(
        "SELECT DISTINCT b.id FROM desk_inbox d
         LEFT JOIN board_threads canonical ON canonical.id=d.thread_id
         JOIN board_threads b ON b.id=COALESCE(canonical.id,d.reply_thread)
         JOIN board_participants p ON p.thread_id=b.id AND p.actor_kind='agent' AND p.actor_id=d.agent_id
         WHERE d.agent_id=?1 AND d.settled_via='task.start' AND d.settled_link=?2
           AND b.scope IN ('direct','group') LIMIT 2",
    )?;
    let matches: Vec<String> = query
        .query_map(params![desk, task], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok((matches.len() == 1).then(|| matches[0].clone()))
}

impl Store {
    /// A user verdict belongs to the human who actually requested the task, not to an
    /// arbitrary reply alias. Share the same ambiguity and audience checks as desk findings/follow-ups.
    pub(crate) fn task_review_origin(
        &self,
        desk: &str,
        task: &str,
    ) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            if let Some((_, thread)) = super::asks::task_origin(conn, desk, task)? {
                return Ok(Some(thread));
            }
            let Some(thread) = plan_finding_origin(conn, desk, Some(task))? else { return Ok(None) };
            let mut stmt = conn.prepare("SELECT e.event_id FROM desk_inbox d
                JOIN board_events e ON e.event_id=d.source_ref AND e.actor_kind='human' AND e.thread_id=?3
                WHERE d.agent_id=?1 AND d.settled_via='task.start' AND d.settled_link=?2")?;
            for event in stmt.query_map(params![desk, task, &thread], |r| r.get::<_,String>(0))? {
                if super::attention::human_origin_problem(conn, desk, &event?, &thread)?.is_none() {
                    return Ok(Some(thread));
                }
            }
            Ok(None)
        })
    }

    /// Put an agent's own words on the task it is working on.
    pub(crate) fn record_task_update(
        &self,
        agent: &str,
        session: &str,
        lane: Option<&str>,
        task: Option<&str>,
        text: &str,
        now: &str,
    ) -> Result<String, StoreError> {
        let key = uuid::Uuid::new_v4().to_string();
        let saved = self.append_event(&update_event(agent, session, lane, task, text, &key, now))?;
        let id = saved.event_id.clone();
        announce(saved);
        Ok(id)
    }

    /// Put a desk's next ask on the task, as the chat message it is.
    pub(crate) fn record_task_ask(
        &self,
        event_id: &str,
        agent: &str,
        task: &super::Task,
        words: &str,
        meta: Option<&serde_json::Value>,
        now: &str,
    ) -> Result<(), StoreError> {
        let mut event = update_event(agent, &task.session_id, None, Some(&task.id), words, event_id, now);
        event.event_id = event_id.to_string();
        if let Some(meta) = meta {
            event.payload["meta"] = meta.clone();
        }
        announce(self.append_event(&event)?);
        Ok(())
    }

    /// A plan-changing observation is an update on the task that also wakes the
    /// owning desk, not the requester. Update and wake commit together.
    pub(crate) fn record_plan_finding(
        &self,
        session: &str,
        finding: &str,
        now: &str,
    ) -> Result<(String, String), StoreError> {
        let session = crate::conversations::canonical_session_id(session);
        if crate::lead::is_session_id(&session)
            || crate::session::is_inbox_session_id(&session)
            || crate::session::is_lane_session_id(&session)
        {
            return Err(StoreError::InvalidInput(
                "a plan finding needs a desk-owned work session".into(),
            ));
        }
        let now = super::loose_ends::norm(now)?;
        let receipt = self.with_connection(|conn| {
            // A second tool retry/daemon process must see both halves or neither.
            let tx = rusqlite::Transaction::new_unchecked(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let owner: Option<String> = tx
                .query_row(
                    "SELECT s.agent_id FROM sessions s JOIN agents a ON a.id=s.agent_id
                 WHERE s.id=?1 AND s.managed_by='agent' AND s.role='standard'
                   AND s.settled_at IS NULL AND a.kind='worker' AND a.status='active'
                   AND a.id <> ?2",
                    params![session, crate::lead::SESSION_ID],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(owner) = owner else { return Ok(None) };
            let task: Option<String> = tx
                .query_row(
                    "SELECT t.id FROM tasks t
                 WHERE t.status IN ('in_progress','blocked','in_review')
                   AND (t.reporting_session=?1 OR EXISTS(
                       SELECT 1 FROM task_agents ta
                       WHERE ta.task_id=t.id AND ta.agent_id=?2 AND ta.work_session_id=?1
                         AND ta.removed_at IS NULL AND ta.status IN ('active','parked')))
                 ORDER BY t.created_at DESC, t.id LIMIT 1",
                    params![session, owner],
                    |r| r.get(0),
                )
                .optional()?;
            let hash =
                |v: serde_json::Value| format!("{:x}", Sha256::digest(v.to_string().as_bytes()));
            // Stable even when the pending event was coalesced or acknowledged.
            let source = format!(
                "plan-finding:{}",
                hash(serde_json::json!([session, task, finding]))
            );
            let event = update_event(&owner, &session, None, task.as_deref(), finding, &source, &now);
            let saved = super::events::append_event_tx(&tx, &event)?;
            if saved.event_id != event.event_id {
                tx.commit()?;
                return Ok(Some((saved, owner, false)));
            }
            let origin = plan_finding_origin(&tx, &owner, task.as_deref())?;
            super::desk_inbox::enqueue_plan_finding_tx(
                &tx,
                &owner,
                &session,
                &format!("plan-finding:{}", hash(serde_json::json!([session, task]))),
                origin.as_deref(),
                task.as_deref(),
                &saved.event_id,
                finding,
                &now,
            )?;
            super::slots::mark_session_progress_reported_tx(&tx, &session, &now)?;
            tx.commit()?;
            Ok(Some((saved, owner, true)))
        })?;
        let Some((saved, owner, created)) = receipt else {
            return Err(StoreError::InvalidInput(
                "a plan finding needs an active owning desk on this work session".into(),
            ));
        };
        let id = saved.event_id.clone();
        if created {
            announce(saved);
        }
        Ok((id, owner))
    }

    /// One task's updates from everyone who worked on it, newest first. A
    /// helper's notes to its session are left out.
    pub fn task_log(
        &self,
        task_id: &str,
        before_id: Option<i64>,
        limit: u32,
    ) -> Result<Vec<TaskUpdate>, StoreError> {
        let columns = event_columns();
        self.with_connection(|conn| {
            conn.prepare(&format!(
                "SELECT * FROM (
                     SELECT {columns} FROM board_events e
                     WHERE e.thread_id = ?1 AND e.event_type IN ('task.progress', 'task.reported')
                       AND json_extract(e.payload_json, '$.lane') IS NULL
                       AND (?3 IS NULL OR {EVENT_IDS} + e.sequence < ?3)
                     ORDER BY e.sequence DESC LIMIT ?4)
                 UNION ALL
                 SELECT * FROM (
                     SELECT id, agent_id, kind, session_id, summary, correlation_id, created_at
                     FROM agent_board
                     WHERE correlation_id = ?2 AND kind = 'progress'
                       AND summary NOT LIKE 'Automatic, %' AND summary NOT LIKE 'lane %'
                       AND (?3 IS NULL OR id < ?3)
                     ORDER BY id DESC LIMIT ?4)
                 ORDER BY 1 DESC LIMIT ?4"
            ))?
            .query_map(
                params![super::Task::thread_for(task_id), task_id, before_id, limit],
                update_from_row,
            )?
            .collect()
        })
    }

    /// The newest updates on an agent's recent work, newest first.
    pub fn recent_updates(&self, agent: &str, limit: u32) -> Result<Vec<TaskUpdate>, StoreError> {
        let columns = event_columns();
        self.with_connection(|conn| {
            conn.prepare(&format!(
                "SELECT {columns} FROM board_events e
                 WHERE e.event_type IN ('task.progress', 'task.reported')
                   AND json_extract(e.payload_json, '$.lane') IS NULL
                   AND e.thread_id IN (
                     SELECT * FROM (
                         SELECT thread_id FROM tasks
                         WHERE created_by_id = ?1
                            OR id IN (SELECT task_id FROM task_agents WHERE agent_id = ?1)
                         ORDER BY updated_at DESC LIMIT 20)
                     UNION ALL SELECT * FROM (
                         SELECT 'session:' || id FROM sessions
                         WHERE managed_by = 'agent' AND COALESCE(NULLIF(agent_id, ''), 'snippet') = ?1
                         ORDER BY last_active DESC LIMIT 20))
                 ORDER BY e.created_at DESC, e.sequence DESC LIMIT ?2"
            ))?
            .query_map(params![agent, limit], update_from_row)?
            .collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::{HandoffMode, Task};

    #[test]
    fn a_task_shows_only_what_its_agents_wrote_old_and_new() {
        let db = Store::open_in_memory().unwrap();
        let task = Task::dispatched_to(
            "t".into(), "s".into(), "T".into(), "d".into(), vec![],
            HandoffMode::Resume, "agent", "a", "2027-01-01T00:00:00Z".into(),
        );
        db.create_task(&task).unwrap();
        db.with_connection(|c| {
            c.execute_batch(
                "INSERT INTO agent_board(agent_id,kind,summary,correlation_id,created_at) VALUES
                 ('a','dispatched','t - claimed: T','t','1'),
                 ('a','progress','Automatic, the session wrote no report: 20 tool calls','t','2'),
                 ('a','progress','lane l1 started: look','t','3'),
                 ('a','progress','old but written','t','4');",
            )
        })
        .unwrap();
        let now = "2027-01-01T01:00:00Z";
        db.record_task_update("a", "s", None, Some("t"), "parser done", now).unwrap();
        db.record_task_update("a", "s", Some("l2"), Some("t"), "helper note", now).unwrap();
        db.record_task_update("a", "s", None, Some("t"), "tests pass", now).unwrap();
        let said = |rows: Vec<TaskUpdate>| rows.into_iter().map(|r| r.summary).collect::<Vec<_>>();
        let first = db.task_log("t", None, 2).unwrap();
        assert_eq!(said(first.clone()), ["tests pass", "parser done"]);
        let older = db.task_log("t", first.last().map(|r| r.id), 50).unwrap();
        assert_eq!(said(older), ["old but written"]);
        assert_eq!(said(db.recent_updates("a", 1).unwrap()), ["tests pass"]);
    }
}
