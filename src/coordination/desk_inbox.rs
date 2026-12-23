//! The desk's event queue: what a desk has been told and not yet settled. Chat
//! rows coalesce per thread, everything else is an ordered row; a desk settles
//! rows with ack, noop or defer, and `serve::direct` presents due rows as one
//! `<desk_events>` batch.

use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};

use super::{Store, StoreError};
use crate::attachments::clip;

pub const APPROVAL_PRIORITY: i64 = 50;
const SUMMARY_PART_CHARS: usize = 800;
pub(crate) const RECENT_PARTS: usize = 4;

#[derive(Debug, Clone, PartialEq)]
pub struct DeskEvent {
    pub id: String,
    pub agent_id: String,
    pub kind: String,
    pub thread_id: Option<String>,
    pub reply_thread: Option<String>,
    pub source_ref: Option<String>,
    pub priority: i64,
    pub is_mention: bool,
    pub summary: String,
    pub payload: Value,
    pub deadline_at: Option<String>,
    pub wake: bool,
    pub created_at: String,
    pub updated_at: String,
    pub delivered_at: Option<String>,
    pub presented_at: Option<String>,
    pub resolved_at: Option<String>,
    pub resolution: Option<String>,
    pub attempts: i64,
}

#[derive(Debug, Clone, Default)]
pub struct NewDeskEvent {
    pub agent_id: String,
    pub kind: String,
    pub thread_id: Option<String>,
    pub reply_thread: Option<String>,
    pub source_ref: Option<String>,
    pub priority: i64,
    pub is_mention: bool,
    pub summary: String,
    pub payload: Option<Value>,
    pub deadline_at: Option<String>,
    pub wake: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DeskBatch {
    pub agent_id: String,
    pub events: Vec<DeskEvent>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeskWorkSession {
    pub session_id: String,
    pub task_id: String,
    pub reply_thread: Option<String>,
    pub updated_at: String,
}

const COLUMNS: &str = "id, agent_id, kind, thread_id, reply_thread, source_ref, priority, is_mention, summary, payload_json, deadline_at, wake, created_at, updated_at, delivered_at, presented_at, resolved_at, resolution, attempts";

const ORDER: &str = "is_mention DESC, priority DESC, (CASE WHEN is_mention = 1 THEN updated_at END) DESC, created_at ASC";

fn row(row: &rusqlite::Row<'_>) -> rusqlite::Result<DeskEvent> {
    let payload: String = row.get(9)?;
    Ok(DeskEvent {
        id: row.get(0)?,
        agent_id: row.get(1)?,
        kind: row.get(2)?,
        thread_id: row.get(3)?,
        reply_thread: row.get(4)?,
        source_ref: row.get(5)?,
        priority: row.get(6)?,
        is_mention: row.get::<_, i64>(7)? != 0,
        summary: row.get(8)?,
        payload: serde_json::from_str(&payload).unwrap_or_else(|_| json!({})),
        deadline_at: row.get(10)?,
        wake: row.get::<_, i64>(11)? != 0,
        created_at: row.get(12)?,
        updated_at: row.get(13)?,
        delivered_at: row.get(14)?,
        presented_at: row.get(15)?,
        resolved_at: row.get(16)?,
        resolution: row.get(17)?,
        attempts: row.get(18)?,
    })
}

pub const OVERFLOW_POLICIES: &[&str] = &["answer", "defer", "delegate", "lead"];
pub const DEFAULT_OVERFLOW_POLICY: &str = "defer";

pub fn cap_defers(event: &DeskEvent) -> i64 {
    event
        .payload
        .get("cap_defers")
        .and_then(Value::as_i64)
        .unwrap_or(0)
}

/// The route an overflowed event must take on the desk's next turn, if any.
pub fn overflow_route(event: &DeskEvent) -> Option<&str> {
    event
        .payload
        .get("overflow")
        .and_then(Value::as_str)
        .filter(|r| matches!(*r, "answer" | "delegate"))
}

pub fn is_chat_kind(kind: &str) -> bool {
    matches!(kind, "dm" | "group")
}

/// Relay rows stay open even when quiet: their ack is what stops the fallback.
pub fn is_fyi(event: &DeskEvent) -> bool {
    !event.wake && !is_relay_kind(&event.kind)
}

const FYI: &str =
    "wake = 0 AND kind NOT IN ('approval', 'question', 'invisible_ask') AND resolved_at IS NULL";

pub fn is_relay_kind(kind: &str) -> bool {
    matches!(kind, "approval" | "question" | "invisible_ask")
}

/// One UTC second-precision form, so stored timestamps compare as text.
pub fn normalize_ts(ts: &str) -> Result<String, StoreError> {
    chrono::DateTime::parse_from_rfc3339(ts.trim())
        .map(|t| {
            t.with_timezone(&chrono::Utc)
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        })
        .map_err(|_| StoreError::InvalidInput(format!("`{ts}` is not an RFC 3339 timestamp")))
}

fn new_id() -> String {
    let raw = uuid::Uuid::new_v4().simple().to_string();
    format!("ev-{}", &raw[..10])
}

fn chat_summary(count: i64, recent: &[String]) -> String {
    let earlier = count - recent.len() as i64;
    let joined = recent.join(" | ");
    if earlier > 0 {
        format!("({earlier} earlier) {joined}")
    } else {
        joined
    }
}

fn parts_of(payload: &Value) -> (i64, Vec<String>) {
    let count = payload.get("count").and_then(Value::as_i64).unwrap_or(1);
    let recent = payload
        .get("recent")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    (count, recent)
}

/// Drop an unsent message's part from every desk row not yet handed to a
/// desk; a row left with nothing is settled `unsent`. Delivered rows stay
/// frozen: what a desk was shown cannot be taken back. Answers rows touched.
pub(super) fn scrub_unsent(
    conn: &rusqlite::Connection,
    event_id: &str,
    now: &str,
) -> rusqlite::Result<usize> {
    let marker = format!("[msg:{event_id}]");
    let like = format!(
        "%{}%",
        marker
            .replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_")
    );
    let unanswered = format!("unanswered:{event_id}");
    let rows = conn
        .prepare(&format!(
            "SELECT {COLUMNS} FROM desk_inbox
             WHERE resolved_at IS NULL AND delivered_at IS NULL
               AND (summary LIKE ?1 ESCAPE '\\' OR payload_json LIKE ?1 ESCAPE '\\' OR source_ref = ?2)"
        ))?
        .query_map(params![like, unanswered], row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for event in &rows {
        let (count, recent) = parts_of(&event.payload);
        let kept: Vec<String> = recent
            .iter()
            .filter(|part| !part.contains(&marker))
            .cloned()
            .collect();
        let removed = (recent.len() - kept.len()) as i64;
        let chat = is_chat_kind(&event.kind);
        if chat && removed == 0 {
            continue;
        }
        if !chat || kept.is_empty() {
            conn.execute(
                "UPDATE desk_inbox SET resolved_at = ?2, resolution = 'unsent', updated_at = ?2,
                     summary = '(unsent)', payload_json = '{}'
                 WHERE id = ?1 AND resolved_at IS NULL AND delivered_at IS NULL",
                params![event.id, now],
            )?;
            continue;
        }
        let count = (count - removed).max(kept.len() as i64);
        let mut payload = match event.payload.clone() {
            Value::Object(map) => map,
            _ => serde_json::Map::new(),
        };
        payload.insert("count".into(), json!(count));
        payload.insert("recent".into(), json!(kept));
        conn.execute(
            "UPDATE desk_inbox SET summary = ?2, payload_json = ?3
             WHERE id = ?1 AND resolved_at IS NULL AND delivered_at IS NULL",
            params![
                event.id,
                chat_summary(count, &kept),
                Value::Object(payload).to_string()
            ],
        )?;
    }
    Ok(rows.len())
}

fn bind_reply_if_eligible(
    tx: &rusqlite::Transaction<'_>,
    agent_id: &str,
    payload: &mut serde_json::Map<String, Value>,
    now: &str,
) -> rusqlite::Result<Vec<(String, i64, i64)>> {
    let eligible = payload
        .get("open_thread_eligible")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        && payload
            .get("from")
            .and_then(Value::as_str)
            .is_some_and(|from| from.starts_with("human:"));
    if !eligible {
        return Ok(Vec::new());
    }
    let Some(reply_event) = payload.get("event_id").and_then(Value::as_str) else {
        return Ok(Vec::new());
    };
    let target = payload
        .get("reply_to")
        .and_then(Value::as_str)
        .or_else(|| payload.get("in_reply_to").and_then(Value::as_str));
    let binding =
        super::loose_ends::bind_open_thread_reply_tx(tx, agent_id, reply_event, target, now)?;
    if !binding.bound.is_empty() {
        payload.insert("open_thread_ids".into(), json!(binding.bound));
        payload.remove("open_thread_candidates");
    } else if binding.candidates.len() > 1 {
        payload.insert("open_thread_candidates".into(), json!(binding.candidates));
        payload.remove("open_thread_ids");
    }
    Ok(binding.changed)
}

fn emit_bound_open_threads(changes: &[(String, i64, i64)]) {
    for (id, version, cycle) in changes {
        crate::session::emit_device_event(json!({
            "kind": "open_thread",
            "id": id,
            "version": version,
            "cycle": cycle,
        }));
    }
}

pub(crate) const PLAN_FINDING: &str = "plan_finding";

/// One pending wake per work session/task, with a short latest finding and a
/// durable board receipt for every distinct report. A claimed batch is frozen.
#[allow(clippy::too_many_arguments)]
pub(crate) fn enqueue_plan_finding_tx(
    tx: &rusqlite::Transaction<'_>,
    desk: &str,
    session: &str,
    source: &str,
    thread: Option<&str>,
    task: Option<&str>,
    board_entry: i64,
    finding: &str,
    now: &str,
) -> rusqlite::Result<()> {
    let pending: Option<(String, i64)> = tx
        .query_row(
            "SELECT id, COALESCE(json_extract(payload_json, '$.count'), 1) FROM desk_inbox
         WHERE agent_id=?1 AND source_ref=?2 AND kind=?3
           AND delivered_at IS NULL AND presented_at IS NULL AND resolved_at IS NULL
           AND deadline_at IS NULL ORDER BY created_at LIMIT 1",
            params![desk, source, PLAN_FINDING],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let count = pending.as_ref().map_or(1, |(_, n)| n.saturating_add(1));
    let payload =
        json!({"session":session, "task_id":task, "board_entry":board_entry, "count":count});
    let lead = if count == 1 {
        format!("Plan-changing finding from [work session](session:{session}):")
    } else {
        format!(
            "{count} plan-changing findings from [work session](session:{session}); see the board for all. Latest:"
        )
    };
    let summary = clip(&format!("{lead}\n{finding}"), SUMMARY_PART_CHARS, "…");
    if let Some((id, _)) = pending {
        tx.execute(
            "UPDATE desk_inbox SET summary=?2,payload_json=?3,thread_id=?4,reply_thread=?4,updated_at=?5 WHERE id=?1",
            params![id, summary, payload.to_string(), thread, now],
        )?;
    } else {
        tx.execute(
            "INSERT INTO desk_inbox(id,agent_id,kind,thread_id,reply_thread,source_ref,priority,summary,payload_json,wake,created_at,updated_at)
             VALUES(?1,?2,?3,?4,?4,?5,0,?6,?7,1,?8,?8)",
            params![new_id(), desk,PLAN_FINDING,thread,source,summary,payload.to_string(),now],
        )?;
    }
    Ok(())
}

/// A reference for a desk that is already working. Never a wake or a settlement receipt.
pub(crate) struct FollowupHint {
    pub id: String,
    pub version: i64,
    pub deadline: String,
    pub title: String,
    pub origin_thread: String,
    pub linked_task: Option<String>,
}

impl Store {
    pub(crate) fn followups_for_desk_wake(
        &self,
        desk: &str,
        event: &DeskEvent,
        now: &str,
    ) -> Result<Vec<FollowupHint>, StoreError> {
        if event.agent_id != desk
            || !event.wake
            || event.resolved_at.is_some()
            || event.attempts > 0
        {
            return Ok(vec![]);
        }
        let now = normalize_ts(now)?;
        self.with_read_connection(|c| {
            // Use durable message references, never text, a routing alias or a room alone.
            // Check each of the small number of inputs displayed in a coalesced chat row.
            let origins: Vec<(String, Option<String>, Option<String>)> = match event.kind.as_str() {
                "dm" | "group" => {
                    let mut q = c.prepare(
                        "SELECT o.thread_id,coalesce(json_extract(b.payload_json,'$.reply_to'),
                           json_extract(b.payload_json,'$.in_reply_to')),b.event_id
                         FROM (SELECT thread_id,message_id,eligible FROM loose_origins
                           WHERE inbox_id=?1 AND owner=?2 ORDER BY rowid DESC LIMIT ?3) o
                         JOIN board_events b ON b.event_id=o.message_id AND b.thread_id=o.thread_id
                         WHERE o.eligible=1 AND b.actor_kind='human' AND o.thread_id=?4
                           AND (json_type(b.payload_json,'$.reply_to')='text'
                                OR json_type(b.payload_json,'$.in_reply_to')='text')")?;
                    q.query_map(params![event.id, desk, RECENT_PARTS as i64, event.thread_id], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                    })?.collect::<rusqlite::Result<_>>()?
                }
                "task_report" | PLAN_FINDING => {
                    let Some(task) = event.payload["task_id"].as_str() else { return Ok(vec![]) };
                    if let Some((message, thread)) = super::asks::task_origin(c, desk, task)? {
                        vec![(thread, Some(message), None)]
                    } else {
                    // A task may report to an alias such as `human`; that is not the original
                    // request. Prefer silence to guessing which message in a mixed batch started it.
                    let mut q = c.prepare(
                        "SELECT d.thread_id,d.source_ref FROM desk_inbox d
                         JOIN board_events b ON b.event_id=d.source_ref AND b.thread_id=d.thread_id
                         WHERE d.agent_id=?1 AND d.settled_via='task.start' AND d.settled_link=?2
                           AND d.kind IN ('dm','group') AND b.actor_kind='human'
                           AND coalesce(json_extract(d.payload_json,'$.count'),1)=1 LIMIT 4")?;
                    q.query_map(params![desk, task], |r| Ok((r.get(0)?,r.get(1)?,None)))?
                        .collect::<rusqlite::Result<_>>()?
                    }
                }
                _ => return Ok(vec![]),
            };
            let mut hints = Vec::new();
            let row = |r: &rusqlite::Row<'_>| Ok((
                FollowupHint { id:r.get(0)?, version:r.get(1)?, deadline:r.get(2)?, title:r.get(3)?,
                    origin_thread:r.get(4)?, linked_task:r.get(5)? },
                r.get::<_,String>(6)?,
            ));
            let mut accept = |pair: (FollowupHint,String)| -> rusqlite::Result<()> {
                let (hint, origin) = pair;
                if !hints.iter().any(|h: &FollowupHint| h.id == hint.id)
                    && super::attention::human_origin_problem(c, desk, &origin, &hint.origin_thread)?.is_none() {
                    hints.push(hint);
                }
                Ok(())
            };
            // Probe the two exact message indexes first. NOT INDEXED on the outer table
            // deliberately selects its integer rowid, not a range over a desk's entire chat.
            let mut query = c.prepare(
                "SELECT id,version,deadline_at,substr(title,1,120),thread_id,NULL,origin_message FROM open_threads NOT INDEXED
                 WHERE owner=?1 AND thread_id=?2 AND kind='thread' AND state='open' AND deadline_at IS NOT NULL
                   AND phase IN ('scheduled','checking','waiting_evidence')
                   AND (not_before IS NULL OR not_before<=?5)
                   AND rowid IN (SELECT rowid FROM open_threads WHERE origin_message=?3
                                 UNION ALL SELECT rowid FROM open_threads WHERE reply_message=?4)
                 ORDER BY deadline_at,id LIMIT 2")?;
            // A live linked task may have a useful finding before it is done. Present that
            // relationship as context, never as a fulfillment or human review receipt.
            let linked = "SELECT f.id,f.version,f.deadline_at,substr(f.title,1,120),f.thread_id,t.id,f.origin_message
                 FROM open_threads f JOIN tasks t ON t.id=f.task_id
                 WHERE f.owner=?1 AND f.kind='thread' AND f.state='tasked' AND f.phase='off'
                   AND f.deadline_at IS NOT NULL AND f.origin_message IS NOT NULL AND f.thread_id IS NOT NULL
                   AND (f.not_before IS NULL OR f.not_before<=?2)
                   AND t.status IN ('todo','in_progress','blocked','in_review')";
            let chat = is_chat_kind(&event.kind);
            if !chat && let Some(task) = event.payload["task_id"].as_str() {
                let mut q=c.prepare(&format!("{linked} AND f.task_id=?3 ORDER BY f.deadline_at,f.id LIMIT 3"))?;
                for result in q.query_map(params![desk,now,task],row)? { accept(result?)?; }
            }
            for (thread, target, reply) in origins {
                if let Some(reply) = reply.as_deref()
                    && super::attention::human_origin_problem(c, desk, reply, &thread)?.is_some() {
                    continue;
                }
                for result in query.query_map(params![desk,thread,target,reply,now], row)? {
                    accept(result?)?;
                }
                if chat {
                    let mut q=c.prepare(&format!("{linked} AND f.origin_message=?3 AND f.thread_id=?4"))?;
                    for result in q.query_map(params![desk,now,target,thread], row)? { accept(result?)?; }
                }
            }
            Ok(hints)
        })
    }

    /// Chat kinds with a thread coalesce into that thread's open row; every
    /// other kind is a new ordered row. A relay (approval or question) with a
    /// `source_ref` is enqueued once per ref.
    pub fn enqueue_desk_event(
        &self,
        event: &NewDeskEvent,
        now: &str,
    ) -> Result<DeskEvent, StoreError> {
        let now = normalize_ts(now)?;
        let deadline = event.deadline_at.as_deref().map(normalize_ts).transpose()?;
        let part = clip(&event.summary, SUMMARY_PART_CHARS, "…");
        if part.is_empty() {
            return Err(StoreError::InvalidInput("summary must not be empty".into()));
        }
        let agent = event.agent_id.as_str();
        if is_relay_kind(&event.kind)
            && let Some(source) = event.source_ref.as_deref()
        {
            let existing = self.with_connection(|conn| {
                conn.query_row(
                    &format!("SELECT {COLUMNS} FROM desk_inbox WHERE agent_id = ?1 AND source_ref = ?2 LIMIT 1"),
                    params![agent, source],
                    row,
                )
                .optional()
            })?;
            if let Some(existing) = existing {
                return Ok(existing);
            }
        }
        if is_chat_kind(&event.kind)
            && let Some(thread) = event.thread_id.as_deref()
            && let Some(open) = self.with_connection(|conn| {
                conn.query_row(
                    &format!("SELECT {COLUMNS} FROM desk_inbox WHERE agent_id = ?1 AND thread_id = ?2 AND kind = ?3 AND resolved_at IS NULL AND delivered_at IS NULL ORDER BY created_at LIMIT 1"),
                    params![agent, thread, event.kind],
                    row,
                )
                .optional()
            })?
        {
            let (count, mut recent) = parts_of(&open.payload);
            if recent.is_empty() {
                recent.push(open.summary.clone());
            }
            recent.push(part.clone());
            let keep = recent.len().saturating_sub(RECENT_PARTS);
            recent.drain(..keep);
            let count = count + 1;
            let mut payload = match open.payload.clone() {
                Value::Object(map) => map,
                _ => serde_json::Map::new(),
            };
            // Reply metadata belongs to one message, not to the coalesced row.
            // Drop it before merging so an untargeted follow-up cannot inherit
            // the previous message's target and accidentally bind an Open Thread.
            for key in [
                "reply_to",
                "in_reply_to",
                "open_thread_ids",
                "open_thread_candidates",
            ] {
                payload.remove(key);
            }
            if let Some(Value::Object(extra)) = &event.payload {
                payload.extend(extra.clone());
            }
            payload.insert("count".into(), json!(count));
            payload.insert("recent".into(), json!(recent));
            let summary = chat_summary(count, &recent);
            let created = open.created_at.clone();
            let reply = event.reply_thread.clone().or(open.reply_thread.clone());
            let deadline = deadline.clone().or(open.deadline_at.clone());
            let mut bound_changes = Vec::new();
            let merged = self.with_connection(|conn| {
                let tx = conn.unchecked_transaction()?;
                bound_changes = bind_reply_if_eligible(&tx, agent, &mut payload, &now)?;
                let changed = tx.execute(
                    "UPDATE desk_inbox SET summary = ?2, payload_json = ?3, is_mention = MAX(is_mention, ?4),
                         priority = MAX(priority, ?5), updated_at = ?6, created_at = ?7,
                         reply_thread = ?8, deadline_at = ?9, wake = MAX(wake, ?10)
                     WHERE id = ?1 AND delivered_at IS NULL AND resolved_at IS NULL",
                    params![
                        open.id,
                        summary,
                        Value::Object(payload).to_string(),
                        event.is_mention as i64,
                        event.priority,
                        now,
                        created,
                        reply,
                        deadline,
                        event.wake as i64
                    ],
                )?;
                if changed > 0 {
                    if let Some(origin) = event.payload.as_ref().and_then(|p| p.get("origin_message_id")).and_then(Value::as_str) {
                        tx.execute("INSERT OR IGNORE INTO loose_origins(inbox_id,message_id,owner,thread_id,eligible) VALUES(?1,?2,?3,?4,?5)", params![open.id,origin,agent,event.thread_id,event.payload.as_ref().and_then(|p|p.get("open_thread_eligible")).and_then(Value::as_bool).unwrap_or(false) as i64])?;
                    }
                }
                tx.commit()?;
                Ok(changed)
            })?;
            emit_bound_open_threads(&bound_changes);
            if merged > 0 {
                return self
                    .get_desk_event(agent, &open.id)?
                    .ok_or_else(|| StoreError::InvalidInput("coalesced event vanished".into()));
            }
        }
        let mut payload = match &event.payload {
            Some(Value::Object(map)) => map.clone(),
            _ => serde_json::Map::new(),
        };
        if is_chat_kind(&event.kind) {
            payload.insert("count".into(), json!(1));
            payload.insert("recent".into(), json!([part.clone()]));
        }
        let id = new_id();
        let mut bound_changes = Vec::new();
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            bound_changes = bind_reply_if_eligible(&tx, agent, &mut payload, &now)?;
            if event.kind == "task_report" && event.source_ref.as_deref().is_some_and(|s| s.ends_with(":stalled")) {
                tx.execute(
                    "UPDATE desk_inbox SET resolved_at = ?3, resolution = 'superseded', updated_at = ?3
                     WHERE agent_id = ?1 AND source_ref = ?2 AND resolved_at IS NULL",
                    params![agent, event.source_ref, now],
                )?;
            }
            tx.execute(
                &format!(
                    "INSERT INTO desk_inbox ({COLUMNS}) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?13, NULL, NULL, NULL, NULL, 0)"
                ),
                params![
                    id,
                    agent,
                    event.kind,
                    event.thread_id,
                    event.reply_thread,
                    event.source_ref,
                    event.priority,
                    event.is_mention as i64,
                    part,
                    Value::Object(payload).to_string(),
                    deadline,
                    event.wake as i64,
                    now
                ],
            )?;
            if let Some(origin) = event.payload.as_ref().and_then(|p| p.get("origin_message_id")).and_then(Value::as_str) {
                tx.execute("INSERT OR IGNORE INTO loose_origins(inbox_id,message_id,owner,thread_id,eligible) VALUES(?1,?2,?3,?4,?5)", params![id,origin,agent,event.thread_id,event.payload.as_ref().and_then(|p|p.get("open_thread_eligible")).and_then(Value::as_bool).unwrap_or(false) as i64])?;
            }
            tx.commit()
        })?;
        emit_bound_open_threads(&bound_changes);
        self.get_desk_event(agent, &id)?
            .ok_or_else(|| StoreError::InvalidInput("inserted event vanished".into()))
    }

    pub fn get_desk_event(
        &self,
        agent_id: &str,
        id: &str,
    ) -> Result<Option<DeskEvent>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                &format!("SELECT {COLUMNS} FROM desk_inbox WHERE agent_id = ?1 AND id = ?2"),
                params![agent_id, id],
                row,
            )
            .optional()
        })
    }

    pub fn list_open_desk_events(
        &self,
        agent_id: &str,
        limit: u32,
    ) -> Result<Vec<DeskEvent>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {COLUMNS} FROM desk_inbox WHERE agent_id = ?1 AND resolved_at IS NULL ORDER BY {ORDER} LIMIT ?2"
            ))?;
            let rows = stmt
                .query_map(params![agent_id, limit], row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
    }

    /// Agents with a batch due now: a waking row is due at once, or at its
    /// deadline if it has one, so a deferred or self-set event is pushed when it
    /// comes due and once per deadline. Non-waking rows never trigger a batch but
    /// ride along with one.
    pub fn due_desk_batches(&self, now: &str) -> Result<Vec<DeskBatch>, StoreError> {
        let now = normalize_ts(now)?;
        const PENDING: &str = "resolved_at IS NULL
             AND (presented_at IS NULL OR (deadline_at IS NOT NULL AND deadline_at <= ?1 AND presented_at < deadline_at))";
        self.with_connection(|conn| {
            let mut agents = conn.prepare(&format!(
                "SELECT DISTINCT agent_id FROM desk_inbox WHERE {PENDING} AND wake = 1
                 AND (deadline_at IS NULL OR deadline_at <= ?1)
                 ORDER BY agent_id"
            ))?;
            let agents = agents
                .query_map(params![now], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut rows = conn.prepare(&format!(
                "SELECT {COLUMNS} FROM desk_inbox WHERE agent_id = ?2 AND {PENDING}
                 AND (deadline_at IS NULL OR deadline_at <= ?1)
                 ORDER BY {ORDER}"
            ))?;
            let mut out = Vec::new();
            for agent in agents {
                let events = rows
                    .query_map(params![now, agent], row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                if !events.is_empty() {
                    out.push(DeskBatch {
                        agent_id: agent,
                        events,
                    });
                }
            }
            Ok(out)
        })
    }

    /// Freeze a due batch for delivery: stamp `delivered_at` and re-read the
    /// rows under the same lock, so what the desk is shown is exactly what an
    /// ack can settle. Later chat lands in a fresh row.
    pub fn claim_desk_batch(&self, batch: &DeskBatch, now: &str) -> Result<DeskBatch, StoreError> {
        let now = normalize_ts(now)?;
        self.with_connection(|conn| {
            let mut events = Vec::with_capacity(batch.events.len());
            for event in &batch.events {
                conn.execute(
                    "UPDATE desk_inbox SET delivered_at = COALESCE(delivered_at, ?2) WHERE id = ?1",
                    params![event.id, now],
                )?;
                let fresh = conn
                    .query_row(
                        &format!(
                            "SELECT {COLUMNS} FROM desk_inbox WHERE id = ?1 AND resolved_at IS NULL"
                        ),
                        params![event.id],
                        row,
                    )
                    .optional()?;
                events.extend(fresh);
            }
            Ok(DeskBatch {
                agent_id: batch.agent_id.clone(),
                events,
            })
        })
    }

    pub fn mark_desk_events_presented(&self, ids: &[String], now: &str) -> Result<(), StoreError> {
        let now = normalize_ts(now)?;
        self.with_connection(|conn| {
            for id in ids {
                conn.execute(
                    &format!("UPDATE desk_inbox SET presented_at = ?2, delivered_at = COALESCE(delivered_at, ?2),
                         resolved_at = CASE WHEN {FYI} THEN ?2 ELSE resolved_at END,
                         resolution = CASE WHEN {FYI} THEN 'fyi' ELSE resolution END,
                         updated_at = CASE WHEN {FYI} THEN ?2 ELSE updated_at END,
                         attempts = attempts + 1
                     WHERE id = ?1"),
                    params![id, now],
                )?;
            }
            Ok(())
        })
    }

    /// On daemon startup, clear `presented_at` on unresolved waking events that
    /// were in-flight when the previous daemon stopped so they re-deliver.
    pub fn requeue_inflight_desk_events(&self) -> Result<usize, StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE desk_inbox SET presented_at = NULL
                 WHERE resolved_at IS NULL AND presented_at IS NOT NULL
                   AND deadline_at IS NULL AND wake = 1",
                [],
            )
        })
    }

    /// Settle the desk's own open events; returns the rows it settled.
    pub fn resolve_desk_events(
        &self,
        agent_id: &str,
        ids: &[String],
        resolution: &str,
        now: &str,
    ) -> Result<Vec<DeskEvent>, StoreError> {
        if !matches!(resolution, "ack" | "noop" | "escalated") {
            return Err(StoreError::InvalidInput(format!(
                "resolution must be ack, noop or escalated (got `{resolution}`)"
            )));
        }
        self.settle(agent_id, ids, resolution, now)
    }

    fn settle(
        &self,
        agent_id: &str,
        ids: &[String],
        resolution: &str,
        now: &str,
    ) -> Result<Vec<DeskEvent>, StoreError> {
        let now = normalize_ts(now)?;
        let mut settled = Vec::new();
        for id in ids {
            let changed = self.with_connection(|conn| {
                conn.execute(
                    "UPDATE desk_inbox SET resolved_at = ?3, resolution = ?4, updated_at = ?3
                     WHERE agent_id = ?1 AND id = ?2 AND resolved_at IS NULL",
                    params![agent_id, id, now, resolution],
                )
            })?;
            if changed > 0
                && let Some(event) = self.get_desk_event(agent_id, id)?
            {
                settled.push(event);
            }
        }
        Ok(settled)
    }

    /// Ack the desk's events and finish the fallback any of them stood for,
    /// so the daemon does not post a notice the desk already passed on.
    pub fn ack_desk_events(
        &self,
        agent_id: &str,
        ids: &[String],
        now: &str,
    ) -> Result<Vec<DeskEvent>, StoreError> {
        let settled = self.resolve_desk_events(agent_id, ids, "ack", now)?;
        for event in &settled {
            self.finish_acked_relay(event, now)?;
        }
        Ok(settled)
    }

    /// Ack desk events with provenance: records how each was settled
    /// (`settled_via`/`settled_link`) and still finishes any relay fallback the
    /// ack stands for, exactly like [`Self::ack_desk_events`].
    pub fn ack_desk_events_via(
        &self,
        agent_id: &str,
        ids: &[String],
        via: &str,
        link: Option<&str>,
        now: &str,
    ) -> Result<Vec<DeskEvent>, StoreError> {
        let settled = self.settle_desk_events_with_provenance(agent_id, ids, via, link, now)?;
        for event in &settled {
            self.finish_acked_relay(event, now)?;
        }
        Ok(settled)
    }

    /// An acked question keeps its fallback until the desk has asked the user.
    fn finish_acked_relay(&self, event: &DeskEvent, now: &str) -> Result<(), StoreError> {
        let Some(key) = event.source_ref.as_deref() else {
            return Ok(());
        };
        if !is_relay_kind(&event.kind)
            || (event.kind == "question"
                && !self.desk_asked_user_since(&event.agent_id, &event.created_at)?)
        {
            return Ok(());
        }
        self.finish_desk_fallback(key, &normalize_ts(now)?)
    }

    fn desk_asked_user_since(&self, agent_id: &str, since: &str) -> Result<bool, StoreError> {
        let thread = super::direct_thread_id(("agent", agent_id), ("human", super::LOCAL_HUMAN_ID));
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM board_events
                 WHERE actor_kind = 'agent' AND actor_id = ?1
                   AND julianday(created_at) >= julianday(?2)
                   AND ((event_type = 'direct_message.sent' AND thread_id = ?3
                         AND json_extract(payload_json, '$.kind') IN ('question', 'blocker')
                         AND json_extract(payload_json, '$.auto') IS NULL)
                        OR (event_type = 'group_message' AND EXISTS(
                            SELECT 1 FROM json_each(payload_json, '$.mentions') WHERE value = 'human'))))",
                params![agent_id, since, thread],
                |row| row.get(0),
            )
        })
    }

    pub fn question_card_posted(&self, key: &str) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM due_rows d JOIN board_events e
                     ON e.thread_id = 'direct:agent:' || d.owner || '|human:' || ?2
                    AND e.actor_id = d.owner AND e.idempotency_key = d.key
                 WHERE d.key = ?1)",
                params![key, super::LOCAL_HUMAN_ID],
                |row| row.get(0),
            )
        })
    }

    /// Close the relay events a finished fallback stood for.
    pub fn settle_desk_events_for_source(
        &self,
        agent_id: &str,
        source_ref: &str,
        resolution: &str,
        now: &str,
    ) -> Result<(), StoreError> {
        let now = normalize_ts(now)?;
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE desk_inbox SET resolved_at = ?3, resolution = ?4, updated_at = ?3
                 WHERE agent_id = ?1 AND source_ref = ?2 AND resolved_at IS NULL",
                params![agent_id, source_ref, now, resolution],
            )
            .map(|_| ())
        })
    }

    /// On restart, close stale pre-restart approval/question relays and
    /// fallbacks for a session whose pending prompt was canceled by shutdown.
    pub fn settle_stale_relays_for_session(
        &self,
        agent_id: &str,
        session_id: &str,
        now: &str,
    ) -> Result<usize, StoreError> {
        let now = normalize_ts(now)?;
        self.with_connection(|conn| {
            let pattern = format!("%:{session_id}:%");
            let count = conn.execute(
                "UPDATE desk_inbox
                 SET resolved_at = ?3, resolution = 'restart', updated_at = ?3
                 WHERE agent_id = ?1 AND resolved_at IS NULL
                   AND kind IN ('approval', 'question')
                   AND (json_extract(payload_json, '$.session') = ?2 OR source_ref LIKE ?4)",
                params![agent_id, session_id, now, pattern],
            )?;
            conn.execute(
                "UPDATE due_rows SET done_at = ?3
                 WHERE kind = 'desk_fallback' AND owner = ?1 AND subject = ?2 AND done_at IS NULL",
                params![agent_id, session_id, now],
            )?;
            Ok(count)
        })
    }

    /// Move an open event's deadline; it is presented again when the deadline
    /// comes, and stays open until the desk settles it.
    pub fn defer_desk_event(
        &self,
        agent_id: &str,
        id: &str,
        deadline_at: &str,
        now: &str,
    ) -> Result<Option<DeskEvent>, StoreError> {
        let now = normalize_ts(now)?;
        let deadline = normalize_ts(deadline_at)?;
        let changed = self.with_connection(|conn| {
            conn.execute(
                "UPDATE desk_inbox SET deadline_at = ?3, presented_at = NULL, updated_at = ?4
                 WHERE agent_id = ?1 AND id = ?2 AND resolved_at IS NULL",
                params![agent_id, id, deadline, now],
            )
        })?;
        if changed == 0 {
            return Ok(None);
        }
        self.get_desk_event(agent_id, id)
    }

    pub fn desk_overflow_policy(&self, agent_id: &str) -> Result<String, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT policy FROM desk_overflow WHERE agent_id = ?1",
                params![agent_id],
                |r| r.get::<_, String>(0),
            )
            .optional()
        })
        .map(|p| p.unwrap_or_else(|| DEFAULT_OVERFLOW_POLICY.to_string()))
    }

    pub fn desk_overflow_policies(
        &self,
    ) -> Result<std::collections::HashMap<String, String>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare("SELECT agent_id, policy FROM desk_overflow")?;
            let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
            rows.collect::<Result<_, _>>()
        })
    }

    pub fn set_desk_overflow_policy(
        &self,
        agent_id: &str,
        policy: &str,
        now: &str,
    ) -> Result<(), StoreError> {
        if !OVERFLOW_POLICIES.contains(&policy) {
            return Err(StoreError::InvalidInput(format!(
                "overflow policy must be one of {} (got `{policy}`)",
                OVERFLOW_POLICIES.join(", ")
            )));
        }
        let now = normalize_ts(now)?;
        self.with_connection(|conn| {
            conn.execute(
                "INSERT INTO desk_overflow (agent_id, policy, updated_at) VALUES (?1, ?2, ?3)
                 ON CONFLICT(agent_id) DO UPDATE SET policy = ?2, updated_at = ?3",
                params![agent_id, policy, now],
            )
            .map(|_| ())
        })
    }

    /// Marks (or clears) that the desk's current turn has reached the soft cap.
    pub fn set_desk_cap_pressure(
        &self,
        agent_id: &str,
        on: bool,
        now: &str,
    ) -> Result<(), StoreError> {
        let now = normalize_ts(now)?;
        let pressure = on.then_some(now.as_str());
        self.with_connection(|conn| {
            conn.execute(
                "INSERT INTO desk_overflow (agent_id, cap_pressure_at, updated_at) VALUES (?1, ?2, ?3)
                 ON CONFLICT(agent_id) DO UPDATE SET cap_pressure_at = ?2, updated_at = ?3",
                params![agent_id, pressure, now],
            )
            .map(|_| ())
        })
    }

    pub fn desk_cap_pressure(&self, agent_id: &str) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT cap_pressure_at IS NOT NULL FROM desk_overflow WHERE agent_id = ?1",
                params![agent_id],
                |r| r.get::<_, bool>(0),
            )
            .optional()
        })
        .map(|p| p.unwrap_or(false))
    }

    /// Counts a defer made under cap pressure on an open event; returns the new count.
    pub fn note_cap_defer(
        &self,
        agent_id: &str,
        id: &str,
        now: &str,
    ) -> Result<Option<i64>, StoreError> {
        let now = normalize_ts(now)?;
        let changed = self.with_connection(|conn| {
            conn.execute(
                "UPDATE desk_inbox
                 SET payload_json = json_set(COALESCE(NULLIF(payload_json, ''), '{}'), '$.cap_defers',
                     COALESCE(json_extract(payload_json, '$.cap_defers'), 0) + 1),
                     updated_at = ?3
                 WHERE agent_id = ?1 AND id = ?2 AND resolved_at IS NULL",
                params![agent_id, id, now],
            )
        })?;
        if changed == 0 {
            return Ok(None);
        }
        Ok(self.get_desk_event(agent_id, id)?.map(|e| cap_defers(&e)))
    }

    /// Re-queues an open event for the desk's next turn with an overflow route
    /// (`answer` or `delegate`) it must follow instead of deferring.
    pub fn route_desk_event(
        &self,
        agent_id: &str,
        id: &str,
        route: &str,
        now: &str,
    ) -> Result<Option<DeskEvent>, StoreError> {
        let now = normalize_ts(now)?;
        let changed = self.with_connection(|conn| {
            conn.execute(
                "UPDATE desk_inbox
                 SET payload_json = json_set(COALESCE(NULLIF(payload_json, ''), '{}'), '$.overflow', ?3),
                     deadline_at = NULL, presented_at = NULL, wake = 1, updated_at = ?4
                 WHERE agent_id = ?1 AND id = ?2 AND resolved_at IS NULL",
                params![agent_id, id, route, now],
            )
        })?;
        if changed == 0 {
            return Ok(None);
        }
        self.get_desk_event(agent_id, id)
    }

    pub fn create_self_desk_event(
        &self,
        agent_id: &str,
        summary: &str,
        deadline_at: Option<&str>,
        thread_id: Option<&str>,
        priority: i64,
        now: &str,
    ) -> Result<DeskEvent, StoreError> {
        self.enqueue_desk_event(
            &NewDeskEvent {
                agent_id: agent_id.to_string(),
                kind: "self".into(),
                thread_id: thread_id.map(str::to_string),
                reply_thread: thread_id.map(str::to_string),
                priority,
                summary: summary.to_string(),
                deadline_at: deadline_at.map(str::to_string),
                wake: true,
                ..Default::default()
            },
            now,
        )
    }

    /// The agent's sessions with a task in progress, and where its requester reads.
    pub fn desk_work_sessions(
        &self,
        agent_id: &str,
        limit: u32,
    ) -> Result<Vec<DeskWorkSession>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT COALESCE(NULLIF(ta.work_session_id, ''), t.session_id) AS sid, ta.task_id, tr.reply_to, t.updated_at
                 FROM task_agents ta
                 JOIN tasks t ON t.id = ta.task_id
                 LEFT JOIN task_requesters tr ON tr.task_id = ta.task_id
                 WHERE ta.agent_id = ?1 AND ta.removed_at IS NULL
                   AND COALESCE(NULLIF(ta.work_session_id, ''), t.session_id) IS NOT NULL
                   AND COALESCE(NULLIF(ta.work_session_id, ''), t.session_id) != ''
                   AND t.status IN ('in_progress', 'blocked', 'in_review')
                 ORDER BY t.updated_at DESC LIMIT ?2",
            )?;
            let rows = stmt
                .query_map(params![agent_id, limit], |r| {
                    Ok(DeskWorkSession {
                        session_id: r.get(0)?,
                        task_id: r.get(1)?,
                        reply_thread: r.get(2)?,
                        updated_at: r.get(3)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chat(agent: &str, kind: &str, thread: &str, text: &str, mention: bool) -> NewDeskEvent {
        NewDeskEvent {
            agent_id: agent.into(),
            kind: kind.into(),
            thread_id: Some(thread.into()),
            reply_thread: Some(thread.into()),
            is_mention: mention,
            summary: text.into(),
            wake: true,
            ..Default::default()
        }
    }

    const T0: &str = "2026-11-26T10:00:00Z";
    const T1: &str = "2026-11-26T10:00:10Z";
    const T2: &str = "2026-11-26T10:00:20Z";

    #[test]
    fn newer_stall_supersedes_open_one_for_the_same_task() {
        let store = Store::open_in_memory().unwrap();
        let stall = |summary: &str, task: &str| NewDeskEvent {
            agent_id: "a".into(),
            kind: "task_report".into(),
            source_ref: Some(format!("task-report:{task}:stalled")),
            summary: summary.into(),
            wake: true,
            ..Default::default()
        };
        let old = store
            .enqueue_desk_event(&stall("stalled 20 min; running", "t1"), T0)
            .unwrap();
        let other = store
            .enqueue_desk_event(&stall("stalled 20 min; running", "t2"), T0)
            .unwrap();
        let new = store
            .enqueue_desk_event(&stall("stalled 10 min; idle", "t1"), T1)
            .unwrap();
        assert_ne!(old.id, new.id);
        let old = store.get_desk_event("a", &old.id).unwrap().unwrap();
        assert_eq!(old.resolution.as_deref(), Some("superseded"));
        assert!(
            store
                .get_desk_event("a", &new.id)
                .unwrap()
                .unwrap()
                .resolved_at
                .is_none()
        );
        assert!(
            store
                .get_desk_event("a", &other.id)
                .unwrap()
                .unwrap()
                .resolved_at
                .is_none()
        );
    }

    #[test]
    fn chat_rows_coalesce_per_thread_and_progress_rows_stay_separate() {
        let store = Store::open_in_memory().unwrap();
        let a = store
            .enqueue_desk_event(&chat("a", "dm", "t1", "hi", false), T0)
            .unwrap();
        let b = store
            .enqueue_desk_event(
                &NewDeskEvent {
                    priority: 5,
                    ..chat("a", "dm", "t1", "are you there?", true)
                },
                T1,
            )
            .unwrap();
        assert_eq!(a.id, b.id);
        assert_eq!(b.created_at, T0);
        assert_eq!(b.updated_at, T1);
        assert!(b.is_mention);
        assert_eq!(b.priority, 5);
        assert_eq!(b.summary, "hi | are you there?");
        assert_eq!(b.payload["count"], 2);

        for text in ["p1", "p2"] {
            store
                .enqueue_desk_event(
                    &NewDeskEvent {
                        agent_id: "a".into(),
                        kind: "progress".into(),
                        thread_id: Some("t1".into()),
                        summary: text.into(),
                        wake: true,
                        ..Default::default()
                    },
                    T1,
                )
                .unwrap();
        }
        assert_eq!(store.list_open_desk_events("a", 10).unwrap().len(), 3);

        store
            .mark_desk_events_presented(&[a.id.clone()], T1)
            .unwrap();
        let c = store
            .enqueue_desk_event(&chat("a", "dm", "t1", "one more", false), T2)
            .unwrap();
        assert_ne!(c.id, a.id, "a presented row is never rewritten");
        for i in 0..6 {
            store
                .enqueue_desk_event(&chat("a", "dm", "t1", &format!("m{i}"), false), T2)
                .unwrap();
        }
        let d = store.get_desk_event("a", &c.id).unwrap().unwrap();
        assert_eq!(d.summary, "(3 earlier) m2 | m3 | m4 | m5");
    }

    #[test]
    fn open_events_rank_mentions_by_recency_then_priority_then_age() {
        let store = Store::open_in_memory().unwrap();
        let old_mention = store
            .enqueue_desk_event(&chat("a", "group", "g1", "@a one", true), T0)
            .unwrap();
        let new_mention = store
            .enqueue_desk_event(&chat("a", "group", "g2", "@a two", true), T1)
            .unwrap();
        let urgent = store
            .enqueue_desk_event(
                &NewDeskEvent {
                    priority: APPROVAL_PRIORITY,
                    ..chat("a", "dm", "d1", "approve?", false)
                },
                T2,
            )
            .unwrap();
        let plain = store
            .enqueue_desk_event(&chat("a", "dm", "d2", "fyi", false), T0)
            .unwrap();
        let ids: Vec<String> = store
            .list_open_desk_events("a", 10)
            .unwrap()
            .into_iter()
            .map(|e| e.id)
            .collect();
        assert_eq!(
            ids,
            vec![new_mention.id, old_mention.id, urgent.id, plain.id]
        );
    }

    #[test]
    fn bulk_noop_defer_and_self_events() {
        let store = Store::open_in_memory().unwrap();
        let x = store
            .enqueue_desk_event(&chat("a", "dm", "t1", "x", false), T0)
            .unwrap();
        let y = store
            .enqueue_desk_event(&chat("a", "dm", "t2", "y", false), T0)
            .unwrap();
        let other = store
            .enqueue_desk_event(&chat("b", "dm", "t3", "z", false), T0)
            .unwrap();
        let settled = store
            .resolve_desk_events(
                "a",
                &[x.id.clone(), y.id.clone(), other.id.clone()],
                "noop",
                T1,
            )
            .unwrap();
        assert_eq!(settled.len(), 2, "only the desk's own events");
        assert!(
            settled
                .iter()
                .all(|e| e.resolution.as_deref() == Some("noop"))
        );
        assert!(store.list_open_desk_events("a", 10).unwrap().is_empty());
        assert!(
            store
                .resolve_desk_events("a", &[x.id.clone()], "done", T1)
                .is_err()
        );

        let due = store.due_desk_batches("2026-11-26T10:01:00Z").unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].agent_id, "b");
        store
            .mark_desk_events_presented(&[other.id.clone()], "2026-11-26T10:01:00Z")
            .unwrap();
        assert!(
            store
                .due_desk_batches("2026-11-26T10:02:00Z")
                .unwrap()
                .is_empty()
        );

        let deferred = store
            .defer_desk_event(
                "b",
                &other.id,
                "2026-11-26T11:00:00+00:00",
                "2026-11-26T10:02:00Z",
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            deferred.deadline_at.as_deref(),
            Some("2026-11-26T11:00:00Z")
        );
        assert!(deferred.presented_at.is_none() && deferred.resolved_at.is_none());
        assert!(
            store
                .due_desk_batches("2026-11-26T10:30:00Z")
                .unwrap()
                .is_empty()
        );
        let at_deadline = store.due_desk_batches("2026-11-26T11:00:00Z").unwrap();
        assert_eq!(at_deadline.len(), 1);
        store
            .mark_desk_events_presented(&[other.id.clone()], "2026-11-26T11:00:05Z")
            .unwrap();
        assert!(
            store
                .due_desk_batches("2026-11-26T11:30:00Z")
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .get_desk_event("b", &other.id)
                .unwrap()
                .unwrap()
                .resolved_at
                .is_none()
        );

        let reminder = store
            .create_self_desk_event(
                "a",
                "check CI on #150",
                Some("2026-11-26T12:00:00Z"),
                Some("t1"),
                3,
                T0,
            )
            .unwrap();
        assert_eq!(reminder.kind, "self");
        assert_eq!(reminder.priority, 3);
        assert!(
            store
                .due_desk_batches("2026-11-26T11:59:00Z")
                .unwrap()
                .iter()
                .all(|b| b.agent_id != "a")
        );
        let due = store.due_desk_batches("2026-11-26T12:00:00Z").unwrap();
        assert!(
            due.iter()
                .any(|b| b.agent_id == "a" && b.events[0].id == reminder.id)
        );
    }

    #[test]
    fn quiet_rows_ride_along_with_a_waking_batch_but_never_wake_alone() {
        let store = Store::open_in_memory().unwrap();
        let quiet = store
            .enqueue_desk_event(
                &NewDeskEvent {
                    agent_id: "a".into(),
                    kind: "progress".into(),
                    summary: "step 3 of 5 done".into(),
                    wake: false,
                    ..Default::default()
                },
                T0,
            )
            .unwrap();
        assert!(
            store
                .due_desk_batches("2026-11-26T11:00:00Z")
                .unwrap()
                .is_empty()
        );
        let loud = store
            .enqueue_desk_event(
                &chat("a", "dm", "t1", "ping", false),
                "2026-11-26T11:00:00Z",
            )
            .unwrap();
        let due = store.due_desk_batches("2026-11-26T11:00:30Z").unwrap();
        assert_eq!(due.len(), 1);
        let ids: Vec<&str> = due[0].events.iter().map(|e| e.id.as_str()).collect();
        assert!(
            ids.contains(&loud.id.as_str()) && ids.contains(&quiet.id.as_str()),
            "{ids:?}"
        );
    }

    #[test]
    fn quiet_rows_settle_as_fyi_when_presented_but_relays_and_waking_rows_stay_open() {
        let store = Store::open_in_memory().unwrap();
        let quiet = |kind: &str| NewDeskEvent {
            agent_id: "a".into(),
            kind: kind.into(),
            source_ref: Some(format!("ref:{kind}")),
            summary: format!("{kind} note"),
            wake: false,
            ..Default::default()
        };
        let mut fyi = Vec::new();
        for kind in ["loose_end_note", "group", "round", "session", "progress"] {
            fyi.push(store.enqueue_desk_event(&quiet(kind), T0).unwrap());
        }
        let relay = store.enqueue_desk_event(&quiet("approval"), T0).unwrap();
        let loud = store
            .enqueue_desk_event(&chat("a", "dm", "t1", "ping", false), T0)
            .unwrap();
        let mut ids: Vec<String> = fyi.iter().map(|e| e.id.clone()).collect();
        ids.extend([relay.id.clone(), loud.id.clone()]);
        store
            .mark_desk_events_presented(&ids, "2026-11-26T10:00:30Z")
            .unwrap();
        for event in &fyi {
            let event = store.get_desk_event("a", &event.id).unwrap().unwrap();
            assert_eq!(event.resolution.as_deref(), Some("fyi"), "{}", event.kind);
        }
        for id in [&relay.id, &loud.id] {
            let event = store.get_desk_event("a", id).unwrap().unwrap();
            assert!(event.resolved_at.is_none(), "{} stays open", event.kind);
        }
    }

    #[test]
    fn chat_after_presentation_is_a_fresh_row_due_at_once() {
        let store = Store::open_in_memory().unwrap();
        let first = store
            .enqueue_desk_event(&chat("a", "dm", "t1", "x", false), T0)
            .unwrap();
        store
            .mark_desk_events_presented(&[first.id.clone()], "2026-11-26T10:00:30Z")
            .unwrap();
        let again = store
            .enqueue_desk_event(&chat("a", "dm", "t1", "y", false), "2026-11-26T10:05:00Z")
            .unwrap();
        assert_ne!(again.id, first.id);
        assert_eq!(again.summary, "y");
        let due = store.due_desk_batches("2026-11-26T10:05:00Z").unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].events[0].id, again.id);
    }

    fn present(store: &Store, at: &str) -> Vec<DeskEvent> {
        let batch = store.due_desk_batches(at).unwrap().pop().unwrap();
        let shown = store.claim_desk_batch(&batch, at).unwrap();
        let ids: Vec<String> = shown.events.iter().map(|e| e.id.clone()).collect();
        store.mark_desk_events_presented(&ids, at).unwrap();
        shown.events
    }

    fn human_group(text: &str, event_id: &str) -> NewDeskEvent {
        NewDeskEvent {
            source_ref: Some(event_id.into()),
            payload: Some(json!({"awaits_reply": true})),
            ..chat("a", "group", "group:g", text, false)
        }
    }

    #[test]
    fn messages_batched_before_presentation_are_acked_together() {
        let store = Store::open_in_memory().unwrap();
        store
            .enqueue_desk_event(&human_group("why slow?", "e1"), T0)
            .unwrap();
        store
            .enqueue_desk_event(&human_group("and duplicates?", "e2"), T1)
            .unwrap();
        let shown = present(&store, T2);
        assert_eq!(shown.len(), 1);
        assert_eq!(shown[0].summary, "why slow? | and duplicates?");
        store
            .ack_desk_events("a", &[shown[0].id.clone()], T2)
            .unwrap();
        assert!(store.list_open_desk_events("a", 10).unwrap().is_empty());
    }

    #[test]
    fn a_human_message_after_delivery_survives_the_ack_of_the_delivered_row() {
        let store = Store::open_in_memory().unwrap();
        store
            .enqueue_desk_event(&human_group("latency?", "seq414"), T0)
            .unwrap();
        let shown = present(&store, T1);
        let late = store
            .enqueue_desk_event(
                &human_group("also the duplicates", "seq417"),
                "2026-11-26T10:00:15Z",
            )
            .unwrap();
        assert_ne!(late.id, shown[0].id);
        store
            .ack_desk_events("a", &[shown[0].id.clone()], T2)
            .unwrap();
        let open = store.list_open_desk_events("a", 10).unwrap();
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].summary, "also the duplicates");
        assert_eq!(open[0].payload["awaits_reply"], true);
        assert!(open[0].presented_at.is_none() && open[0].delivered_at.is_none());
        let next = present(&store, "2026-11-26T10:00:30Z");
        assert_eq!(
            next.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
            [late.id.as_str()]
        );
    }

    #[test]
    fn a_message_landing_between_due_query_and_delivery_waits_for_its_own_presentation() {
        let store = Store::open_in_memory().unwrap();
        store
            .enqueue_desk_event(&human_group("one", "e1"), T0)
            .unwrap();
        let due = store.due_desk_batches(T1).unwrap().pop().unwrap();
        store
            .enqueue_desk_event(&human_group("two", "e2"), T1)
            .unwrap();
        let shown = store.claim_desk_batch(&due, T1).unwrap();
        assert_eq!(
            shown.events[0].summary, "one | two",
            "claim renders the row as it is frozen"
        );
        store
            .mark_desk_events_presented(&[shown.events[0].id.clone()], T1)
            .unwrap();
        let three = store
            .enqueue_desk_event(&human_group("three", "e3"), T2)
            .unwrap();
        store
            .ack_desk_events("a", &[shown.events[0].id.clone()], T2)
            .unwrap();
        let open = store.list_open_desk_events("a", 10).unwrap();
        assert_eq!(
            open.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
            [three.id.as_str()]
        );
    }

    #[test]
    fn a_deferred_row_does_not_absorb_new_chat() {
        let store = Store::open_in_memory().unwrap();
        store
            .enqueue_desk_event(&chat("a", "dm", "t1", "x", false), T0)
            .unwrap();
        let shown = present(&store, T1);
        store
            .defer_desk_event("a", &shown[0].id, "2026-11-26T11:00:00Z", T1)
            .unwrap();
        let y = store
            .enqueue_desk_event(&chat("a", "dm", "t1", "y", false), T2)
            .unwrap();
        assert_ne!(y.id, shown[0].id);
        store
            .ack_desk_events("a", &[shown[0].id.clone()], T2)
            .unwrap();
        assert_eq!(store.list_open_desk_events("a", 10).unwrap()[0].id, y.id);
    }

    #[test]
    fn chat_rows_are_due_at_once_and_coalesce_until_delivered() {
        let store = Store::open_in_memory().unwrap();
        let due = |at: &str| store.due_desk_batches(at).unwrap();
        let x = store
            .enqueue_desk_event(&chat("a", "dm", "t1", "x", false), T0)
            .unwrap();
        assert_eq!(due(T0).len(), 1);
        let y = store
            .enqueue_desk_event(&chat("a", "dm", "t1", "y", false), "2026-11-26T10:00:01Z")
            .unwrap();
        assert_eq!(y.id, x.id, "held while undelivered, so it coalesces");
        let batch = due("2026-11-26T10:00:01Z").pop().unwrap();
        assert_eq!(batch.events.len(), 1);
        assert_eq!(batch.events[0].payload["count"], 2);
    }

    #[test]
    fn ack_finishes_a_questions_fallback_only_once_the_desk_asked_the_user() {
        for (what, asked, owed) in [
            ("approval", false, false),
            ("question", false, true),
            ("question", true, false),
        ] {
            let store = Store::open_in_memory().unwrap();
            store
                .schedule_desk_fallback(&crate::coordination::desk_fallbacks::DeskFallback {
                    key: "ask:s:1".into(),
                    desk: "a".into(),
                    session_id: "s".into(),
                    what: what.into(),
                    event_index: 1,
                    body: "b".into(),
                    extra: Default::default(),
                    created_at: T0.into(),
                    due_at: T1.into(),
                })
                .unwrap();
            let relay = NewDeskEvent {
                agent_id: "a".into(),
                kind: what.into(),
                source_ref: Some("ask:s:1".into()),
                priority: APPROVAL_PRIORITY,
                summary: "s asks".into(),
                wake: true,
                ..Default::default()
            };
            let e = store.enqueue_desk_event(&relay, T0).unwrap();
            assert_eq!(store.enqueue_desk_event(&relay, T1).unwrap().id, e.id);
            if asked {
                store
                    .send_direct_message_typed(
                        ("agent", "a"),
                        ("human", super::super::LOCAL_HUMAN_ID),
                        "Ship now?",
                        "asked",
                        T1,
                        None,
                        None,
                        None,
                        [("kind".to_string(), json!("question"))]
                            .into_iter()
                            .collect(),
                    )
                    .unwrap();
            }
            store.ack_desk_events("a", &[e.id], T1).unwrap();
            let due = store
                .due_desk_fallbacks("2999-01-01T00:00:00Z", 10)
                .unwrap();
            assert_eq!(!due.is_empty(), owed, "{what}, asked: {asked}");
        }
    }

    #[test]
    fn settle_stale_relays_for_session_clears_approval_and_preserves_other_events() {
        let store = Store::open_in_memory().unwrap();
        let approval = store
            .enqueue_desk_event(
                &NewDeskEvent {
                    agent_id: "a".into(),
                    kind: "approval".into(),
                    source_ref: Some("desk-approval:s1:188".into()),
                    priority: APPROVAL_PRIORITY,
                    summary: "s1 waits on approval".into(),
                    payload: Some(json!({"session": "s1"})),
                    wake: true,
                    ..Default::default()
                },
                T0,
            )
            .unwrap();
        let other = store
            .enqueue_desk_event(
                &NewDeskEvent {
                    agent_id: "a".into(),
                    kind: "dm".into(),
                    thread_id: Some("direct:agent:a|human:local".into()),
                    priority: 30,
                    summary: "human: hello".into(),
                    wake: true,
                    ..Default::default()
                },
                T0,
            )
            .unwrap();
        let cleared = store
            .settle_stale_relays_for_session("a", "s1", T1)
            .unwrap();
        assert_eq!(cleared, 1);
        let open = store.list_open_desk_events("a", 10).unwrap();
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].id, other.id);
        let closed = store.get_desk_event("a", &approval.id).unwrap().unwrap();
        assert_eq!(closed.resolution.as_deref(), Some("restart"));
    }
}
