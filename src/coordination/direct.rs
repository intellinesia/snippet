//! Durable direct messaging between coordination participants.
//!
//! A direct message is an ordinary board event on a thread whose scope is
//! `direct`. The thread id is derived from the two participants, so both ends
//! always resolve the same conversation instead of manufacturing a second one.
//!
//! Delivery is recorded per recipient in `message_deliveries`. The pending query
//! is a LEFT JOIN rather than a read of that table alone, so a message whose
//! delivery row was never written (a crash between the event insert and the
//! delivery insert) is still discovered and delivered once.

use std::collections::HashMap;

use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::types::CoordinationEvent;
use super::{Store, StoreError};
use crate::actionable::{next_action, simple_action};
use crate::tools::ActionableError;

// Only ordinary questions from this desk to the local human. Session relays,
// approvals and explicitly tracked Open Threads have their own lifecycles.
const DESK_QUESTION: &str = "e.thread_id=?1 AND e.actor_kind='agent' AND e.actor_id=?2
    AND e.event_type='direct_message.sent'
    AND json_extract(e.payload_json, '$.kind')='question'
    AND json_extract(e.payload_json, '$.unsent') IS NULL
    AND json_extract(e.payload_json, '$.auto') IS NULL
    AND COALESCE(json_extract(e.payload_json, '$.system'),0)=0
    AND json_extract(e.payload_json, '$.attention_post') IS NULL
    AND json_extract(e.payload_json, '$.open_threads') IS NULL";

/// ?1 thread, ?2 human id, ?3 this desk as recipient.
const HUMAN_DM: &str = "thread_id=?1 AND event_type='direct_message.sent'
    AND actor_kind='human' AND actor_id=?2
    AND json_extract(payload_json,'$.recipient')=?3 AND json_extract(payload_json,'$.unsent') IS NULL
    AND json_extract(payload_json,'$.reaction') IS NULL AND json_extract(payload_json,'$.auto') IS NULL
    AND COALESCE(json_extract(payload_json,'$.system'),0)=0
    AND COALESCE(json_extract(payload_json,'$.kind'),'result') IN ('result','note')";

/// ?4 question sequence, ?5 question id. A reply about another message is no evidence for this ask.
const ABOUT_QUESTION: &str =
    "sequence>?4 AND COALESCE(json_extract(payload_json,'$.reply_to'),?5)=?5";

const READ_THESE: usize = 3;

fn refused(code: &str, field: &str, message: impl Into<String>) -> ActionableError {
    ActionableError::new(code, message).field(field)
}

/// Closure authority: only the desk that asked may withdraw its question.
const ASKING_DESK: &str = "asking_desk";

fn question_not_yours() -> StoreError {
    StoreError::Refused(Box::new(
        refused(
            "question_not_yours",
            "id",
            "not your ordinary direct question",
        )
        .allowed_next_actions(vec![next_action(
            "message.questions",
            json!({}),
            "list the questions you can withdraw",
        )]),
    ))
}

/// Ignore attachment metadata and empty STT results. A caption or actual
/// transcript supplies words; the fact that a file arrived does not.
fn answer_lines(body: &str) -> impl Iterator<Item = &str> {
    body.lines().map(str::trim).filter(|&line| {
        !line.is_empty()
            && line != "(no speech detected)"
            && !((line.starts_with("[attached file")
                || line.starts_with("[attached image")
                || line.starts_with("[Audio transcript for ")
                || line.starts_with("[Audio transcription unavailable:"))
                && line.ends_with(']'))
    })
}

struct AskedQuestion<'a> {
    id: &'a str,
    thread: &'a str,
    desk: &'a str,
    seq: i64,
    task: Option<&'a str>,
}

impl AskedQuestion<'_> {
    /// Name the failed check. Runs only after a refusal, so it can never allow one.
    fn explain(
        &self,
        tx: &rusqlite::Transaction<'_>,
        evidence: &str,
    ) -> Result<ActionableError, rusqlite::Error> {
        let task_status: Option<String> = match self.task {
            Some(id) => tx
                .query_row("SELECT status FROM tasks WHERE id=?1", [id], |r| r.get(0))
                .optional()?,
            None => None,
        };
        let error = if let Some(msg) = evidence.strip_prefix("message:").filter(|m| !m.is_empty()) {
            self.explain_message(tx, msg)?
        } else if let Some(id) = evidence.strip_prefix("task:").filter(|t| !t.is_empty()) {
            if Some(id) != self.task {
                refused(
                    "question_task_not_linked",
                    "evidence",
                    match self.task {
                        Some(_) => "that task is not linked to this question",
                        None => "this question has no linked task, so a task cannot close it",
                    },
                )
            } else if matches!(task_status.as_deref(), Some("done" | "cancelled")) {
                refused(
                    "question_task_finished_earlier",
                    "evidence",
                    "the linked task finished before you asked, so it does not answer this question",
                )
            } else {
                refused(
                    "question_task_unfinished",
                    "evidence",
                    "the linked task is not done or cancelled",
                )
            }
        } else {
            refused(
                "question_evidence_invalid",
                "evidence",
                "evidence must be message:<later human DM id> or task:<linked task id>",
            )
        };
        let read_these = self.read_these(tx)?;
        let mut next: Vec<serde_json::Value> = read_these
            .iter()
            .map(|(_, sequence, _)| {
                next_action(
                    "read.thread",
                    json!({"thread_id": self.thread, "after_sequence": sequence - 1, "limit": 1}),
                    "read this later message and judge whether it answers the question",
                )
            })
            .collect();
        next.push(simple_action(
            "keep_question_open",
            "Leave the question open unless a message you have read, or its finished linked task, settles it.",
        ));
        let mut message = format!("{}. The question stays open.", error.message);
        if let Some(id) = self.task {
            let status = task_status.as_deref().unwrap_or("missing");
            message.push_str(&format!(" Its linked task `{id}` is {status}."));
        }
        if !read_these.is_empty() {
            let ids: Vec<&str> = read_these.iter().map(|(id, ..)| id.as_str()).collect();
            message.push_str(&format!(
                " Later messages to read before deciding: {}.",
                ids.join(", ")
            ));
        }
        let mut details = json!({
            "read_these": read_these
                .iter()
                .map(|(id, sequence, at)| json!({"event_id": id, "sequence": sequence, "at": at}))
                .collect::<Vec<_>>(),
        });
        if let Some(id) = self.task {
            details["linked_task"] = json!({"id": id, "status": task_status});
        }
        Ok(ActionableError { message, ..error }
            .allowed_next_actions(next)
            .details(details))
    }

    fn explain_message(
        &self,
        tx: &rusqlite::Transaction<'_>,
        msg: &str,
    ) -> Result<ActionableError, rusqlite::Error> {
        let checks: Option<(bool, bool, bool)> = tx
            .query_row(
                &format!(
                    "SELECT sequence>?4, COALESCE(({HUMAN_DM}),0),
                            COALESCE(json_extract(payload_json,'$.reply_to'),?5)=?5
                     FROM board_events WHERE event_id=?6 AND thread_id=?1"
                ),
                params![
                    self.thread,
                    super::LOCAL_HUMAN_ID,
                    self.desk,
                    self.seq,
                    self.id,
                    msg
                ],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        Ok(match checks {
            None => refused(
                "question_evidence_wrong_chat",
                "evidence",
                "that id is not a message in the chat where you asked",
            ),
            Some((false, ..)) => refused(
                "question_evidence_too_early",
                "evidence",
                "that message is not later than the question",
            ),
            Some((_, false, _)) => refused(
                "question_evidence_not_human_message",
                "evidence",
                "that is not a message the user wrote to you, or it was unsent",
            ),
            Some((.., false)) => refused(
                "question_evidence_other_message",
                "evidence",
                "that message replies to a different message",
            ),
            Some(_) => refused(
                "question_quote_mismatch",
                "quote",
                "the quote must be 1-240 characters copied exactly from one line of that message, not from attachment details",
            ),
        })
    }

    fn read_these(
        &self,
        tx: &rusqlite::Transaction<'_>,
    ) -> Result<Vec<(String, i64, String)>, rusqlite::Error> {
        let mut stmt = tx.prepare(&format!(
            "SELECT event_id,sequence,created_at,json_extract(payload_json,'$.body') FROM board_events
             WHERE {HUMAN_DM} AND {ABOUT_QUESTION}
             ORDER BY sequence"
        ))?;
        let mut rows = stmt.query(params![
            self.thread,
            super::LOCAL_HUMAN_ID,
            self.desk,
            self.seq,
            self.id
        ])?;
        let mut found = Vec::new();
        while found.len() < READ_THESE
            && let Some(row) = rows.next()?
        {
            let body: Option<String> = row.get(3)?;
            if body.is_some_and(|body| answer_lines(&body).next().is_some()) {
                found.push((row.get(0)?, row.get(1)?, row.get(2)?));
            }
        }
        Ok(found)
    }
}

/// A participant reference in its canonical wire form: `kind:id`.
pub fn actor_ref(kind: &str, id: &str) -> String {
    format!("{kind}:{id}")
}

/// The canonical thread id for a pair of participants.
///
/// The pair is SORTED, so `a → b` and `b → a` are the same conversation. Two
/// unsorted ids would give each direction its own thread and the two ends would
/// never see each other's messages.
pub fn direct_thread_id(a: (&str, &str), b: (&str, &str)) -> String {
    let mut ends = [actor_ref(a.0, a.1), actor_ref(b.0, b.1)];
    ends.sort();
    format!("direct:{}", ends.join("|"))
}

/// Transactional writer for a tagged attention DM. It preserves the board
/// event, the human delivery row and the sender copy, but deliberately does
/// not touch `awaiting_reply` or any older owed-reply state.
#[allow(clippy::too_many_arguments)]
pub(crate) fn append_attention_direct_tx(
    tx: &rusqlite::Transaction<'_>,
    sender: (&str, &str),
    recipient: (&str, &str),
    thread_id: &str,
    body: &str,
    event_id: &str,
    idempotency_key: &str,
    created_at: &str,
    extra: serde_json::Map<String, serde_json::Value>,
) -> Result<CoordinationEvent, rusqlite::Error> {
    let title = format!("{} ↔ {}", recipient.1, actor_ref(sender.0, sender.1));
    tx.execute(
        "INSERT OR IGNORE INTO board_threads (id, scope, subject_id, title, created_at)
         VALUES (?1, 'direct', ?2, ?3, ?4)",
        params![thread_id, thread_id, title, created_at],
    )?;
    for (kind, id) in [sender, recipient] {
        tx.execute(
            "INSERT OR IGNORE INTO board_participants (thread_id, actor_id, actor_kind)
             VALUES (?1, ?2, ?3)",
            params![thread_id, id, kind],
        )?;
    }

    let recipient_ref = actor_ref(recipient.0, recipient.1);
    let mut payload = serde_json::json!({
        "body": body,
        "recipient": recipient_ref,
    });
    if let Some(dst) = payload.as_object_mut() {
        dst.extend(extra);
    }
    let event = CoordinationEvent {
        event_id: event_id.to_string(),
        thread_id: thread_id.to_string(),
        partition_key: format!("thread:{thread_id}"),
        sequence: 0,
        event_type: "direct_message.sent".into(),
        actor_kind: sender.0.to_string(),
        actor_id: sender.1.to_string(),
        payload_version: 1,
        payload,
        causation_id: None,
        correlation_id: None,
        idempotency_key: idempotency_key.to_string(),
        created_at: created_at.to_string(),
    };
    let saved = super::events::append_event_tx(tx, &event)?;

    tx.execute(
        "INSERT OR IGNORE INTO message_deliveries
         (event_id, recipient_kind, recipient_id, recipient, queued_at)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            saved.event_id,
            recipient.0,
            recipient.1,
            recipient_ref,
            created_at
        ],
    )?;
    tx.execute(
        "INSERT OR IGNORE INTO message_deliveries
         (event_id, recipient_kind, recipient_id, recipient, queued_at, delivered_at, read_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?5, ?5)",
        params![
            saved.event_id,
            sender.0,
            sender.1,
            actor_ref(sender.0, sender.1),
            created_at
        ],
    )?;

    if sender.0 == "agent" && recipient.0 == "human" {
        let text = super::last_message::snippet_text(&envelope_text(body));
        if !text.is_empty() {
            let at_ms = chrono::DateTime::parse_from_rfc3339(created_at)
                .map(|at| at.timestamp_millis())
                .unwrap_or_else(|_| chrono::Utc::now().timestamp_millis());
            tx.execute(
                "INSERT INTO agent_last_dm (agent_id, text, at_ms, from_side)
                 VALUES (?1, ?2, ?3, 'agent')
                 ON CONFLICT(agent_id) DO UPDATE SET
                    text = excluded.text, at_ms = excluded.at_ms, from_side = excluded.from_side
                 WHERE excluded.at_ms >= agent_last_dm.at_ms",
                params![sender.1, text, at_ms],
            )?;
        }
    }
    Ok(saved)
}

/// Narrows an inbox read to one kind of arrival.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboxKind {
    Offer,
    Message,
    Room,
}

impl InboxKind {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "offer" => Some(Self::Offer),
            "message" => Some(Self::Message),
            "room" => Some(Self::Room),
            _ => None,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Offer => "offer",
            Self::Message => "message",
            Self::Room => "room",
        }
    }
}

#[derive(Debug, Clone)]
pub struct OwedReply {
    pub event_id: String,
    pub recipient: String,
    pub sender: String,
    pub sender_kind: String,
    pub thread_id: String,
    pub since: String,
    pub body: String,
}

#[derive(Debug, Clone, Default)]
pub struct InboxQuery<'a> {
    pub contains: Option<&'a str>,
    pub kind: Option<InboxKind>,
    pub before_id: Option<i64>,
}

/// One arrival: a direct message delivered to the agent, or a room post that
/// names it.
#[derive(Debug, Clone, Serialize)]
pub struct InboxEntry {
    pub id: i64,
    pub event_id: String,
    /// `offer`, `message` or `room`.
    pub source: &'static str,
    pub thread_id: String,
    pub from_kind: String,
    pub from_id: String,
    /// Who it was addressed to, which differs from the agent on the copy of what
    /// its own session sent.
    pub to_id: Option<String>,
    /// The `[envelope]` the message arrived in, when it has one.
    pub envelope: Option<String>,
    /// The poster's own label: `question`, `blocker`, and so on.
    pub post_kind: Option<String>,
    pub task_id: Option<String>,
    pub title: Option<String>,
    pub text: String,
    pub created_at: String,
}

/// The text a person reads, with any envelope stripped.
pub(super) fn envelope_text(body: &str) -> String {
    parse_envelope(body).3
}

/// Splits an envelope into its name, task, title and the text a person reads.
fn parse_envelope(body: &str) -> (Option<String>, Option<String>, Option<String>, String) {
    let body = body.trim();
    let Some(name) = crate::envelope::kind(body) else {
        return (None, None, None, body.to_string());
    };
    let text = ["scope", "briefing", "body", "summary", "note"]
        .iter()
        .find_map(|c| crate::envelope::child(body, c))
        .unwrap_or_default()
        .trim()
        .to_string();
    (
        Some(name.to_string()),
        crate::envelope::attr(body, "task_id"),
        crate::envelope::attr(body, "title"),
        text,
    )
}

/// Undelivered direct messages by recipient `p`. ?2 is the attempt limit, ?3 now.
pub(super) const PENDING_DIRECT: &str = "FROM board_events e
     JOIN board_threads t ON t.id = e.thread_id AND t.scope = 'direct'
     JOIN board_participants p
       ON p.thread_id = e.thread_id
      AND (p.actor_id <> e.actor_id
           OR (json_extract(e.payload_json, '$.origin_session') IS NOT NULL
               AND json_extract(e.payload_json, '$.origin_session') <> ('inbox-' || p.actor_id)))
     LEFT JOIN message_deliveries d
       ON d.event_id = e.event_id
      AND d.recipient_kind = p.actor_kind
      AND d.recipient_id = p.actor_id
     WHERE (d.event_id IS NULL
            OR (d.delivered_at IS NULL AND d.skipped_at IS NULL
                AND d.attempts < ?2
                AND (d.retry_at IS NULL OR d.retry_at <= ?3)))
       AND NOT EXISTS (
            SELECT 1 FROM agents a
            WHERE p.actor_kind = 'agent' AND a.id = p.actor_id
              AND a.status IN ('paused', 'disabled'))";

pub(super) fn direct_columns() -> String {
    format!("{EVENT_COLUMNS_QUALIFIED}, p.actor_kind, p.actor_id")
}

/// One message awaiting delivery to one recipient.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingDirectMessage {
    pub event: CoordinationEvent,
    pub recipient_kind: String,
    pub recipient_id: String,
}

/// A direct conversation as listed for one participant.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DirectThreadSummary {
    pub thread_id: String,
    pub title: String,
    /// The other participant's kind and id.
    pub peer_kind: String,
    pub peer_id: String,
    pub unread: i64,
    pub last_sequence: i64,
    pub created_at: String,
}

/// Failed deliveries after which a message is given up on.
pub const MAX_DELIVERY_ATTEMPTS: u32 = 12;

const EVENT_COLUMNS: &str = "event_id, thread_id, partition_key, sequence, event_type,
     actor_kind, actor_id, payload_version, payload_json, causation_id, correlation_id,
     idempotency_key, created_at";

/// [`EVENT_COLUMNS`] qualified with the `e` alias.
///
/// The delivery query joins `message_deliveries`, which also has an `event_id`, so
/// the shared unqualified list is ambiguous there.
pub(super) const EVENT_COLUMNS_QUALIFIED: &str =
    "e.event_id, e.thread_id, e.partition_key, e.sequence,
     e.event_type, e.actor_kind, e.actor_id, e.payload_version, e.payload_json,
     e.causation_id, e.correlation_id, e.idempotency_key, e.created_at";

pub(super) fn event_from_row(
    row: &rusqlite::Row<'_>,
) -> Result<CoordinationEvent, rusqlite::Error> {
    let payload_json: String = row.get(8)?;
    let mut payload = serde_json::from_str(&payload_json).map_err(|error| {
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

pub(crate) fn is_removed_reaction(payload: &serde_json::Value) -> bool {
    payload.get("removed").and_then(|v| v.as_bool()) == Some(true)
}

/// A reply addressed to a session can quote an event from the agent's DM.
/// Its authoring session and addressed replier must both match; an event ID
/// alone is not a routing or quote authorization.
pub(crate) fn is_session_reply_target(
    target: &CoordinationEvent,
    session_id: &str,
    replier: &str,
) -> bool {
    let canonical = crate::conversations::canonical_session_id;
    target.event_type == "direct_message.sent"
        && !super::unsend::is_unsent(&target.payload)
        && target.payload["auto"].is_null()
        && target.payload["reaction"].is_null()
        && target.payload["system"].as_bool() != Some(true)
        && target.payload["recipient"].as_str() == Some(replier)
        && target.payload["origin_session"]
            .as_str()
            .or((target.actor_kind == "session").then_some(target.actor_id.as_str()))
            .is_some_and(|origin| canonical(origin) == canonical(session_id))
}

/// `(delivered_at, read_at)` for one event.
pub type DeliveryMarks = (Option<String>, Option<String>);

impl Store {
    /// Send one direct message, recording the conversation and the recipient's
    /// delivery state alongside the event.
    ///
    /// The thread and its participants are written FIRST with `INSERT OR IGNORE`.
    /// `append_event` also inserts the thread row, but with a generic scope, and
    /// its `OR IGNORE` means whichever ran first wins — so writing the direct
    /// thread here is what guarantees the scope is `direct`.
    pub fn send_direct_message(
        &self,
        sender: (&str, &str),
        recipient: (&str, &str),
        body: &str,
        idempotency_key: &str,
        created_at: &str,
    ) -> Result<CoordinationEvent, StoreError> {
        self.send_direct_message_from(sender, recipient, body, idempotency_key, created_at, None)
    }

    /// Send a direct message that originated in a SESSION.
    ///
    /// `origin_session` is what makes a dispatch-from-a-session traceable and
    /// answerable: the recipient's reply comes back to that session, and the
    /// session's own record shows the message it sent out. Without it the
    /// sender's session has no record of the exchange at all.
    #[allow(clippy::too_many_arguments)]
    pub fn send_direct_message_from(
        &self,
        sender: (&str, &str),
        recipient: (&str, &str),
        body: &str,
        idempotency_key: &str,
        created_at: &str,
        origin_session: Option<&str>,
    ) -> Result<CoordinationEvent, StoreError> {
        self.send_direct_message_with_origin(
            sender,
            recipient,
            body,
            idempotency_key,
            created_at,
            origin_session,
            None,
            None,
        )
    }

    /// A durable notice to a session about a task (`notice` names its kind, e.g.
    /// `task_cancelled`). Delivered by the direct loop, so it survives a restart.
    pub fn send_task_notice(
        &self,
        sender: (&str, &str),
        session_id: &str,
        task_id: &str,
        notice: &str,
        body: &str,
        created_at: &str,
    ) -> Result<CoordinationEvent, StoreError> {
        self.send_task_notice_inner(sender, session_id, task_id, notice, body, created_at, None)
    }

    pub(crate) fn send_task_brief(
        &self,
        sender: (&str, &str),
        session_id: &str,
        task_id: &str,
        attempt: i64,
        body: &str,
        created_at: &str,
    ) -> Result<CoordinationEvent, StoreError> {
        self.send_task_notice_inner(
            sender,
            session_id,
            task_id,
            "task_brief",
            body,
            created_at,
            Some(attempt),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn send_task_notice_inner(
        &self,
        sender: (&str, &str),
        session_id: &str,
        task_id: &str,
        notice: &str,
        body: &str,
        created_at: &str,
        attempt: Option<i64>,
    ) -> Result<CoordinationEvent, StoreError> {
        let mut extra = serde_json::Map::new();
        extra.insert("notice".into(), serde_json::json!(notice));
        extra.insert("notice_task".into(), serde_json::json!(task_id));
        let mut key = format!("{notice}:{task_id}:{session_id}:{created_at}");
        if let Some(attempt) = attempt {
            extra.insert("notice_attempt".into(), serde_json::json!(attempt));
            key = format!("{key}:{attempt}");
        }
        self.send_direct_with_payload(
            sender,
            ("session", session_id),
            body,
            &key,
            created_at,
            None,
            None,
            None,
            extra,
            None,
        )
        .map(|(event, _)| event)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn send_direct_message_with_origin(
        &self,
        sender: (&str, &str),
        recipient: (&str, &str),
        body: &str,
        idempotency_key: &str,
        created_at: &str,
        origin_session: Option<&str>,
        origin_lane: Option<&str>,
        about_task: Option<&str>,
    ) -> Result<CoordinationEvent, StoreError> {
        self.send_direct_with_payload(
            sender,
            recipient,
            body,
            idempotency_key,
            created_at,
            origin_session,
            origin_lane,
            about_task,
            serde_json::Map::new(),
            None,
        )
        .map(|(event, _)| event)
    }

    /// A direct message carrying a kind, an urgency and optionally its task.
    #[allow(clippy::too_many_arguments)]
    pub fn send_direct_message_typed(
        &self,
        sender: (&str, &str),
        recipient: (&str, &str),
        body: &str,
        idempotency_key: &str,
        created_at: &str,
        origin_session: Option<&str>,
        origin_lane: Option<&str>,
        about_task: Option<&str>,
        extra: serde_json::Map<String, serde_json::Value>,
    ) -> Result<CoordinationEvent, StoreError> {
        self.send_direct_with_payload(
            sender,
            recipient,
            body,
            idempotency_key,
            created_at,
            origin_session,
            origin_lane,
            about_task,
            extra,
            None,
        )
        .map(|(event, _)| event)
    }

    pub(crate) fn message_for_key(
        &self,
        thread_id: &str,
        actor_id: &str,
        key: &str,
    ) -> Result<Option<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                &format!(
                    "SELECT {EVENT_COLUMNS} FROM board_events
                     WHERE thread_id = ?1 AND actor_id = ?2 AND idempotency_key = ?3"
                ),
                params![thread_id, actor_id, key],
                event_from_row,
            )
            .optional()
        })
    }

    /// A send this actor already made with `key`, in whichever direct thread it was routed to.
    pub(crate) fn sent_direct_for_key(
        &self,
        sender: (&str, &str),
        key: &str,
    ) -> Result<Option<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                &format!(
                    "SELECT {EVENT_COLUMNS_QUALIFIED} FROM board_participants p
                     JOIN board_events e ON e.thread_id = p.thread_id
                      AND e.actor_id = p.actor_id AND e.idempotency_key = ?3
                     WHERE p.actor_kind = ?1 AND p.actor_id = ?2 AND e.actor_kind = ?1
                       AND e.event_type = 'direct_message.sent' LIMIT 1"
                ),
                params![sender.0, sender.1, key],
                event_from_row,
            )
            .optional()
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn send_direct_with_payload(
        &self,
        sender: (&str, &str),
        recipient: (&str, &str),
        body: &str,
        idempotency_key: &str,
        created_at: &str,
        origin_session: Option<&str>,
        origin_lane: Option<&str>,
        about_task: Option<&str>,
        mut extra: serde_json::Map<String, serde_json::Value>,
        mut gate: Option<&mut super::catch_up::Gate>,
    ) -> Result<(CoordinationEvent, bool), StoreError> {
        if let Some(gate) = &mut gate {
            gate.reply = Some(serde_json::json!({
                "from_kind": sender.0, "from": sender.1, "to_kind": recipient.0,
                "to": recipient.1, "body": body, "key": idempotency_key,
                "session": origin_session, "lane": origin_lane, "task": about_task,
                "extra": extra,
            }));
        }
        let body: &str = &match (sender.0, recipient.0) {
            (from, "human") if from != "human" => super::groups::without_human_opener(body),
            _ => body.into(),
        };
        let thread_id = extra
            .remove("target_thread")
            .and_then(|v| v.as_str().map(str::to_string))
            .filter(|t| !t.trim().is_empty())
            .unwrap_or_else(|| direct_thread_id(sender, recipient));
        let title = format!("{} ↔ {}", recipient.1, actor_ref(sender.0, sender.1));
        let sender_ref = actor_ref(sender.0, sender.1);
        let recipient_ref = actor_ref(recipient.0, recipient.1);

        let (saved, created) = self.with_connection_store(|db| {
            let conn = db.unchecked_transaction()?;
            conn.execute(
                "INSERT OR IGNORE INTO board_threads (id, scope, subject_id, title, created_at)
                 VALUES (?1, 'direct', ?2, ?3, ?4)",
                params![thread_id, thread_id, title, created_at],
            )?;
            for (kind, id) in [sender, recipient] {
                conn.execute(
                    "INSERT OR IGNORE INTO board_participants (thread_id, actor_id, actor_kind)
                     VALUES (?1, ?2, ?3)",
                    params![thread_id, id, kind],
                )?;
            }
            if let Some(gate) = &mut gate
                && let Some(moved_on) = super::catch_up::check(&conn, gate)?
            {
                conn.commit()?;
                return Err(moved_on);
            }
            let event = CoordinationEvent {
                event_id: uuid::Uuid::new_v4().to_string(),
                thread_id: thread_id.clone(),
                partition_key: format!("thread:{thread_id}"),
                sequence: 0,
                event_type: "direct_message.sent".into(),
                actor_kind: sender.0.to_string(),
                actor_id: sender.1.to_string(),
                payload_version: 1,
                payload: {
                    let mut payload = serde_json::json!({
                        "body": body,
                        "recipient": recipient_ref,
                    });
                    if let Some(session) = origin_session.filter(|s| !s.trim().is_empty()) {
                        payload["origin_session"] = serde_json::json!(session);
                    }
                    if let Some(lane) = origin_lane.filter(|l| !l.trim().is_empty()) {
                        payload["origin_lane"] = serde_json::json!(lane);
                    }
                    if let Some(task) = about_task.filter(|t| !t.trim().is_empty()) {
                        payload["about_task"] = serde_json::json!(task);
                    }
                    for (key, value) in extra {
                        payload[key] = value;
                    }
                    payload
                },
                causation_id: None,
                correlation_id: None,
                idempotency_key: idempotency_key.to_string(),
                created_at: created_at.to_string(),
            };
            let saved = super::events::append_event_tx(&conn, &event)?;
            if saved.event_id != event.event_id {
                return Ok((saved, false));
            }

            let is_system = saved
                .payload
                .get("system")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let reaction = saved.payload.get("reaction").and_then(|v| v.as_str());
            let is_reaction = reaction.is_some()
                || saved.payload.get("kind").and_then(|k| k.as_str()) == Some("reaction");
            let owes_reply = (!is_reaction
                && !is_system
                && matches!(
                    saved.payload.get("kind").and_then(|k| k.as_str()),
                    Some("question" | "blocker")
                ))
            .then_some(created_at);
            let recipient_read_at = (recipient.0 == "human" && is_reaction).then_some(created_at);
            // The sender has by definition already seen this message; the recipient
            // has not, so its `read_at` stays NULL until it reads the thread.
            conn.execute(
                "INSERT OR IGNORE INTO message_deliveries
                 (event_id, recipient_kind, recipient_id, recipient, queued_at, read_at, awaiting_reply)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    saved.event_id,
                    recipient.0,
                    recipient.1,
                    recipient_ref,
                    created_at,
                    recipient_read_at,
                    owes_reply
                ],
            )?;
            // Emoji acknowledges a message; it cannot select a choice, supply a
            // missing detail or stand in for a human approval.
            let settles = !is_reaction
                && !is_system
                && !super::unsend::is_unsent(&saved.payload)
                && matches!(saved.payload["kind"].as_str(), None | Some("result"))
                && saved.payload["body"].as_str().is_some_and(|body| if sender.0 == "human" { answer_lines(body).next().is_some() } else { !body.trim().is_empty() });
            // A reply is evidence only for the event it targets. A new topic, a
            // status update or an acknowledgement does not answer older questions.
            let quoted_target = saved.payload["reply_to"].as_str();
            let relayed_target = (saved.payload["auto"].as_str() == Some("answer"))
                .then(|| saved.payload["answer_to"].as_str())
                .flatten();
            if settles && let Some(target_id) = quoted_target.or(relayed_target) {
                let updated = conn.execute(
                    "UPDATE message_deliveries SET awaiting_reply = NULL
                     WHERE awaiting_reply IS NOT NULL AND recipient = ?1 AND event_id = ?2
                       AND EXISTS (SELECT 1 FROM board_events
                           WHERE event_id = ?2 AND thread_id = ?3 AND actor_id = ?4 AND actor_kind = ?5
                             AND sequence < ?6 AND json_extract(payload_json, '$.unsent') IS NULL
                             AND (?7 OR json_extract(payload_json, '$.auto') = 'ask'))",
                    params![sender_ref, target_id, saved.thread_id, recipient.1, recipient.0, saved.sequence, quoted_target.is_some()],
                )?;
                if updated == 0 && recipient.0 == "session" && quoted_target.is_some() {
                    let target = conn.query_row(
                        &format!("SELECT {EVENT_COLUMNS} FROM board_events WHERE event_id=?1
                                  AND julianday(created_at) <= julianday(?2)"),
                        params![target_id, saved.created_at],
                        event_from_row,
                    ).optional()?;
                    if target.as_ref().is_some_and(|target| {
                        is_session_reply_target(target, recipient.1, &sender_ref)
                            && matches!(target.payload["kind"].as_str(), Some("question" | "blocker"))
                    }) {
                        conn.execute(
                            "UPDATE message_deliveries SET awaiting_reply=NULL
                             WHERE event_id=?1 AND recipient=?2 AND awaiting_reply IS NOT NULL",
                            params![target_id, sender_ref],
                        )?;
                    }
                }
            }
            conn.execute(
                "INSERT OR IGNORE INTO message_deliveries
                 (event_id, recipient_kind, recipient_id, recipient, queued_at, delivered_at, read_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?5, ?5)",
                params![
                    saved.event_id,
                    sender.0,
                    sender.1,
                    sender_ref,
                    created_at
                ],
            )?;
            if let Some(gate) = gate {
                super::catch_up::sent(&conn, gate)?;
            }
            conn.commit()?;
            Ok((saved, true))
        })?;
        if created {
            let is_system = saved.payload["system"].as_bool().unwrap_or(false);
            let preview = if is_system {
                None
            } else {
                match (sender.0, recipient.0) {
                    ("human", "agent") => Some((recipient.1, "user")),
                    ("agent", "human") => Some((sender.1, "agent")),
                    _ => None,
                }
            };
            if let Some((agent, from)) = preview {
                let _ = self.note_agent_last_message(agent, &envelope_text(body), created_at, from);
            }
        }
        Ok((saved, created))
    }

    /// Quietly withdraw one of the calling desk's own questions. The original
    /// chat event stays immutable and this never answers an approval or wakes a session.
    pub(crate) fn withdraw_desk_question(
        &self,
        owner: &str,
        question: &str,
        evidence: &str,
        quote: &str,
        reason: &str,
        now: &str,
    ) -> Result<&'static str, StoreError> {
        let reason = reason.trim();
        if reason.is_empty() || reason.chars().count() > 240 {
            return Err(StoreError::Refused(Box::new(
                refused(
                    "question_reason_invalid",
                    "reason",
                    "give a brief reason (1-240 characters)",
                )
                .allowed_next_actions(vec![simple_action(
                    "correct_input",
                    "say in one line why the question is no longer needed",
                )]),
            )));
        }
        let human = ("human", super::LOCAL_HUMAN_ID);
        let peer = actor_ref(human.0, human.1);
        let thread = direct_thread_id(("agent", owner), human);
        let desk = actor_ref("agent", owner);
        self.with_connection_store(|c| {
            let tx = c.unchecked_transaction()?;
            let target: Option<(i64, Option<String>, String, bool)> = tx.query_row(
                &format!("SELECT e.sequence,json_extract(e.payload_json,'$.about_task'),e.created_at,
                          d.awaiting_reply IS NOT NULL FROM board_events e JOIN message_deliveries d
                          ON d.event_id=e.event_id WHERE {DESK_QUESTION} AND d.recipient=?3 AND e.event_id=?4"),
                params![thread, owner, peer, question], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))
            ).optional()?;
            let Some((seq, task, asked_at, open)) = target else {
                return Err(question_not_yours());
            };
            if !open { return Ok("already_closed"); }
            let grounded: bool = if let Some(msg) = evidence.strip_prefix("message:") {
                tx.query_row(
                    &format!("SELECT json_extract(payload_json,'$.body') FROM board_events
                              WHERE event_id=?6 AND {HUMAN_DM} AND {ABOUT_QUESTION}"),
                    params![thread,human.1,desk,seq,question,msg], |r|r.get::<_,String>(0))
                    .optional()?.is_some_and(|body| !quote.trim().is_empty() && quote.chars().count()<=240
                        && answer_lines(&body).any(|line| line.contains(quote.trim())))
            } else if let Some(id) = evidence.strip_prefix("task:").filter(|id| Some(*id)==task.as_deref()) {
                tx.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND status IN ('done','cancelled')
                              AND julianday(COALESCE(completed_at,updated_at))>=julianday(?2))",
                    params![id,asked_at], |r|r.get(0))?
            } else { false };
            if !grounded {
                let asked = AskedQuestion { id: question, thread: &thread, desk: &desk, seq, task: task.as_deref() };
                return Err(StoreError::Refused(Box::new(asked.explain(&tx, evidence)?)));
            }
            tx.execute("UPDATE message_deliveries SET awaiting_reply=NULL,
                       question_closure_json=json_object('by',?3,'at',?4,'evidence',?5,
                         'reason',?6,'authority',?7)
                       WHERE event_id=?1 AND recipient=?2 AND awaiting_reply IS NOT NULL",
                       params![question,peer,owner,now,evidence,reason,ASKING_DESK])?;
            tx.commit()?;
            Ok("withdrawn")
        })
    }

    /// One of the desk's own questions, whether it is still open, and its withdrawal receipt.
    pub(crate) fn desk_question(
        &self,
        owner: &str,
        question: &str,
    ) -> Result<(CoordinationEvent, bool, Option<serde_json::Value>), StoreError> {
        let human = ("human", super::LOCAL_HUMAN_ID);
        let found = self.with_read_connection(|c| {
            c.query_row(
                &format!(
                    "SELECT {EVENT_COLUMNS_QUALIFIED}, d.awaiting_reply IS NOT NULL AS open,
                            d.question_closure_json
                     FROM board_events e JOIN message_deliveries d ON d.event_id=e.event_id
                     WHERE {DESK_QUESTION} AND d.recipient=?3 AND e.event_id=?4"
                ),
                params![
                    direct_thread_id(("agent", owner), human),
                    owner,
                    actor_ref(human.0, human.1),
                    question
                ],
                |r| {
                    Ok((
                        event_from_row(r)?,
                        r.get("open")?,
                        r.get("question_closure_json")?,
                    ))
                },
            )
            .optional()
        })?;
        let (event, open, closure): (_, _, Option<String>) =
            found.ok_or_else(question_not_yours)?;
        let closure = closure
            .map(|raw| serde_json::from_str(&raw))
            .transpose()
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        Ok((event, open, closure))
    }

    /// The newest still-owed question a desk asked directly of the human.
    pub fn latest_open_desk_question(
        &self,
        agent_id: &str,
    ) -> Result<Option<CoordinationEvent>, StoreError> {
        Ok(self
            .open_desk_questions(agent_id, Some(1))?
            .into_iter()
            .next())
    }

    /// The exact direct questions this desk still needs the human to answer.
    pub(crate) fn open_desk_questions(
        &self,
        agent_id: &str,
        limit: Option<i64>,
    ) -> Result<Vec<CoordinationEvent>, StoreError> {
        self.desk_questions_page(agent_id, limit, None, false)
    }

    pub(crate) fn desk_questions_page(
        &self,
        agent_id: &str,
        limit: Option<i64>,
        after: Option<i64>,
        oldest_first: bool,
    ) -> Result<Vec<CoordinationEvent>, StoreError> {
        let human = ("human", super::LOCAL_HUMAN_ID);
        let thread = direct_thread_id(("agent", agent_id), human);
        let direction = if oldest_first { "ASC" } else { "DESC" };
        self.with_read_connection(|c| {
            let mut q = c.prepare(&format!(
                "SELECT {EVENT_COLUMNS_QUALIFIED}
                 FROM board_events e JOIN message_deliveries d ON d.event_id=e.event_id
                 WHERE {DESK_QUESTION} AND d.recipient=?3 AND d.awaiting_reply IS NOT NULL
                   AND (?5 IS NULL OR e.sequence > ?5)
                 ORDER BY e.sequence {direction} LIMIT ?4"
            ))?;
            q.query_map(
                params![
                    thread,
                    agent_id,
                    actor_ref(human.0, human.1),
                    limit.unwrap_or(-1),
                    after
                ],
                event_from_row,
            )?
            .collect()
        })
    }

    /// Questions and blockers still unanswered past `cutoff` and eligible for a nag:
    /// Includes the original message and participants. Marks nothing.
    pub fn owed_replies(
        &self,
        cutoff: &str,
        renag_before: &str,
    ) -> Result<Vec<OwedReply>, StoreError> {
        self.eligible_replies(cutoff, renag_before, "9999")
    }

    pub fn due_replies(&self, cutoff: &str, now: &str) -> Result<Vec<OwedReply>, StoreError> {
        self.eligible_replies(cutoff, cutoff, now)
    }

    fn eligible_replies(
        &self,
        cutoff: &str,
        renag_before: &str,
        now: &str,
    ) -> Result<Vec<OwedReply>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT d.event_id, d.recipient_id, e.actor_id, e.actor_kind, e.thread_id, d.awaiting_reply,
                        COALESCE(e.payload_json->>'body', '')
                 FROM message_deliveries d JOIN board_events e ON e.event_id = d.event_id
                 JOIN due_rows r ON r.subject=d.event_id AND r.owner=d.recipient_id
                 WHERE r.kind='owed_reply' AND r.done_at IS NULL AND r.due_at <= ?3
                   AND d.awaiting_reply IS NOT NULL AND d.awaiting_reply < ?1 AND d.recipient_kind = 'agent'
                   AND d.nag_count < 2 AND (d.nagged_at IS NULL OR d.nagged_at < ?2)",
            )?;
            let rows = stmt.query_map(params![cutoff, renag_before, now], |row| {
                Ok(OwedReply {
                    event_id: row.get(0)?,
                    recipient: row.get(1)?,
                    sender: row.get(2)?,
                    sender_kind: row.get(3)?,
                    thread_id: row.get(4)?,
                    since: row.get(5)?,
                    body: row.get(6)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn mark_nagged(&self, event_id: &str, recipient: &str, at: &str) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE message_deliveries SET nagged_at = ?3, nag_count = nag_count + 1
                 WHERE event_id = ?1 AND recipient_id = ?2",
                params![event_id, recipient, at],
            )?;
            Ok(())
        })
    }

    /// What has reached an agent, newest first.
    pub fn read_inbox(
        &self,
        agent_id: &str,
        query: &InboxQuery<'_>,
        limit: u32,
    ) -> Result<Vec<InboxEntry>, StoreError> {
        let contains = query.contains.map(|text| {
            let escaped = text
                .replace('\\', "\\\\")
                .replace('%', "\\%")
                .replace('_', "\\_");
            format!("%{escaped}%")
        });
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT e.rowid, e.event_id, e.thread_id, e.actor_kind, e.actor_id,
                        e.event_type, e.payload_json, e.created_at, t.title
                 FROM board_events e
                 LEFT JOIN tasks t ON t.thread_id = e.thread_id
                 WHERE ((e.event_type = 'direct_message.sent' AND EXISTS (
                            SELECT 1 FROM message_deliveries d
                            WHERE d.event_id = e.event_id
                              AND d.recipient_kind = 'agent' AND d.recipient_id = ?1))
                     OR (e.event_type = 'message.posted' AND EXISTS (
                            SELECT 1 FROM json_each(e.payload_json, '$.to') j
                            WHERE j.value = ?1)))
                   AND json_extract(e.payload_json, '$.unsent') IS NULL
                   AND (?2 IS NULL OR e.rowid < ?2)
                   AND (?3 IS NULL OR json_extract(e.payload_json, '$.body') LIKE ?3 ESCAPE '\\')
                   AND (?4 IS NULL
                        OR (?4 = 'room' AND e.event_type = 'message.posted')
                        OR (?4 = 'offer' AND e.event_type = 'direct_message.sent'
                            AND json_extract(e.payload_json, '$.body') LIKE '[task\\_offer]%' ESCAPE '\\')
                        OR (?4 = 'message' AND e.event_type = 'direct_message.sent'
                            AND json_extract(e.payload_json, '$.body') NOT LIKE '[task\\_offer]%' ESCAPE '\\'))
                 ORDER BY e.rowid DESC
                 LIMIT ?5",
            )?;
            let rows = stmt.query_map(
                params![
                    agent_id,
                    query.before_id,
                    contains,
                    query.kind.map(InboxKind::as_str),
                    limit
                ],
                |row| {
                    let thread_id: String = row.get(2)?;
                    let event_type: String = row.get(5)?;
                    let payload: String = row.get(6)?;
                    let room_title: Option<String> = row.get(8)?;
                    let payload: serde_json::Value =
                        serde_json::from_str(&payload).unwrap_or_default();
                    let body = payload["body"].as_str().unwrap_or_default();
                    let (envelope, task_id, title, text) = parse_envelope(body);
                    let room = event_type == "message.posted";
                    Ok(InboxEntry {
                        id: row.get(0)?,
                        event_id: row.get(1)?,
                        source: if room {
                            "room"
                        } else if envelope.as_deref() == Some("task_offer") {
                            "offer"
                        } else {
                            "message"
                        },
                        task_id: task_id.or_else(|| {
                            thread_id.strip_prefix("task:").map(str::to_string)
                        }),
                        title: title.or(room_title),
                        thread_id,
                        from_kind: row.get(3)?,
                        from_id: row.get(4)?,
                        to_id: payload["recipient"]
                            .as_str()
                            .map(|r| r.rsplit(':').next().unwrap_or(r).to_string()),
                        envelope,
                        post_kind: payload["kind"].as_str().map(str::to_string),
                        text,
                        created_at: row.get(7)?,
                    })
                },
            )?;
            rows.collect()
        })
    }

    /// Direct messages not yet handed to their recipient, oldest first.
    ///
    /// A LEFT JOIN against `message_deliveries`: an event with no delivery row is
    /// reported as pending, which is what makes a crash between the two inserts
    /// self-healing rather than a silently dropped message.
    /// Messages due for delivery: never delivered, not given up on, past their
    /// retry time, and not addressed to a paused or disabled agent, whose mail
    /// waits without holding up anyone else's. Updates held for Lead are not due.
    pub fn list_pending_direct_deliveries(
        &self,
        limit: u32,
        now: &str,
    ) -> Result<Vec<PendingDirectMessage>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {} {PENDING_DIRECT} AND NOT {}
                 ORDER BY e.created_at, e.sequence
                 LIMIT ?1",
                direct_columns(),
                *super::lead_digest::HELD_FOR_LEAD
            ))?;
            let rows = stmt.query_map(params![limit, MAX_DELIVERY_ATTEMPTS, now], |row| {
                Ok(PendingDirectMessage {
                    event: event_from_row(row)?,
                    recipient_kind: row.get(13)?,
                    recipient_id: row.get(14)?,
                })
            })?;
            rows.collect()
        })
    }

    /// Record that a room event owes its participants a wake. The row is the
    /// wake: it outlives a restart, and the room loop marks it delivered.
    pub fn queue_room_wake(
        &self,
        event_id: &str,
        thread_id: &str,
        at: &str,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "INSERT OR IGNORE INTO message_deliveries
                 (event_id, recipient_kind, recipient_id, recipient, queued_at)
                 VALUES (?1, 'room', ?2, ?3, ?4)",
                params![event_id, thread_id, actor_ref("room", thread_id), at],
            )?;
            Ok(())
        })
    }

    /// Room wakes not yet delivered, oldest first.
    pub fn list_pending_room_wakes(
        &self,
        limit: u32,
        now: &str,
    ) -> Result<Vec<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {EVENT_COLUMNS_QUALIFIED}
                 FROM message_deliveries d
                 JOIN board_events e ON e.event_id = d.event_id
                 WHERE d.recipient_kind = 'room'
                   AND d.delivered_at IS NULL
                   AND d.attempts < ?2
                   AND (d.retry_at IS NULL OR d.retry_at <= ?3)
                 ORDER BY e.created_at, e.sequence
                 LIMIT ?1"
            ))?;
            let rows =
                stmt.query_map(params![limit, MAX_DELIVERY_ATTEMPTS, now], event_from_row)?;
            rows.collect()
        })
    }

    /// The newest human post in a room, which resets its agent-chain guard.
    pub fn last_human_event_at(&self, thread_id: &str) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT MAX(created_at) FROM board_events
                 WHERE thread_id = ?1 AND actor_kind = 'human'",
                params![thread_id],
                |row| row.get(0),
            )
        })
    }

    /// Mark a message delivered to one recipient. Idempotent.
    pub fn mark_direct_delivered(
        &self,
        event_id: &str,
        recipient_kind: &str,
        recipient_id: &str,
        at: &str,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "INSERT INTO message_deliveries
                 (event_id, recipient_kind, recipient_id, recipient, queued_at, delivered_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?5)
                 ON CONFLICT(event_id, recipient) DO UPDATE SET
                    delivered_at = COALESCE(message_deliveries.delivered_at, excluded.delivered_at)",
                params![
                    event_id,
                    recipient_kind,
                    recipient_id,
                    actor_ref(recipient_kind, recipient_id),
                    at
                ],
            )?;
            Ok(())
        })
    }

    /// Count a failed delivery attempt so a permanently undeliverable message is
    /// visible rather than retried forever in silence.
    /// Count a failed delivery and push the next attempt back, doubling from
    /// two seconds up to five minutes. After [`MAX_DELIVERY_ATTEMPTS`] the
    /// message is no longer pending; `last_error` says why.
    pub fn record_direct_delivery_failure(
        &self,
        event_id: &str,
        recipient_kind: &str,
        recipient_id: &str,
        error: &str,
        at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            let recipient = actor_ref(recipient_kind, recipient_id);
            let attempts: u32 = conn
                .query_row(
                    "SELECT attempts FROM message_deliveries WHERE event_id = ?1 AND recipient = ?2",
                    params![event_id, recipient],
                    |row| row.get(0),
                )
                .unwrap_or(0)
                + 1;
            let backoff = (1i64 << attempts.min(9)).min(300);
            let retry_at = (at + chrono::Duration::seconds(backoff)).to_rfc3339();
            conn.execute(
                "INSERT INTO message_deliveries
                 (event_id, recipient_kind, recipient_id, recipient, queued_at, attempts, last_error, retry_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT(event_id, recipient) DO UPDATE SET
                    attempts = excluded.attempts,
                    last_error = excluded.last_error,
                    retry_at = excluded.retry_at",
                params![
                    event_id,
                    recipient_kind,
                    recipient_id,
                    recipient,
                    at.to_rfc3339(),
                    attempts,
                    error,
                    retry_at
                ],
            )?;
            Ok(())
        })
    }

    /// Legacy clients acknowledge the whole thread. The first read time is a
    /// receipt, not a last-opened timestamp.
    pub fn mark_direct_read(
        &self,
        reader_kind: &str,
        reader_id: &str,
        thread_id: &str,
        at: &str,
    ) -> Result<(), StoreError> {
        self.mark_direct_read_inner((reader_kind, reader_id), thread_id, None, at)
    }

    /// Acknowledge only through the exact event the client saw in this thread.
    pub fn mark_direct_read_through(
        &self,
        reader_kind: &str,
        reader_id: &str,
        thread_id: &str,
        sequence: u64,
        event_id: &str,
        at: &str,
    ) -> Result<(), StoreError> {
        let sequence = i64::try_from(sequence)
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| StoreError::InvalidInput("invalid read sequence".into()))?;
        self.mark_direct_read_inner(
            (reader_kind, reader_id),
            thread_id,
            Some((sequence, event_id)),
            at,
        )
    }

    fn mark_direct_read_inner(
        &self,
        reader: (&str, &str),
        thread_id: &str,
        boundary: Option<(i64, &str)>,
        at: &str,
    ) -> Result<(), StoreError> {
        let valid = self.with_connection(|conn| {
            if let Some((sequence, event_id)) = boundary {
                // Validation and the recipient-scoped update are both bounded by
                // the exact event identity; later commits cannot extend the ack.
                let tx = conn.unchecked_transaction()?;
                let valid: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM board_events
                     WHERE event_id=?1 AND thread_id=?2 AND sequence=?3)",
                    params![event_id, thread_id, sequence],
                    |row| row.get(0),
                )?;
                if !valid {
                    return Ok(false);
                }
                tx.execute(
                    "UPDATE message_deliveries SET read_at = ?1
                     WHERE read_at IS NULL AND recipient_kind = ?2 AND recipient_id = ?3
                       AND event_id IN (SELECT event_id FROM board_events WHERE thread_id = ?4
                                        AND sequence <= ?5)",
                    params![at, reader.0, reader.1, thread_id, sequence],
                )?;
                if reader == ("agent", crate::lead::SESSION_ID) {
                    super::lead_digest::settle_read(&tx)?;
                }
                tx.commit()?;
            } else {
                conn.execute(
                    "UPDATE message_deliveries SET read_at = ?1
                     WHERE read_at IS NULL AND recipient_kind = ?2 AND recipient_id = ?3
                       AND event_id IN (SELECT event_id FROM board_events WHERE thread_id = ?4)",
                    params![at, reader.0, reader.1, thread_id],
                )?;
                if reader == ("agent", crate::lead::SESSION_ID) {
                    super::lead_digest::settle_read(conn)?;
                }
            }
            Ok(true)
        })?;
        if valid {
            Ok(())
        } else {
            Err(StoreError::InvalidInput(
                "read boundary is not an event in this thread".into(),
            ))
        }
    }

    /// Delivery state of the given events for their agent *recipient*, as
    /// `(delivered_at, read_at)`. Events with no such `message_deliveries` row —
    /// including the agent's own outgoing messages — are absent.
    pub fn direct_deliveries(
        &self,
        event_ids: &[String],
    ) -> Result<HashMap<String, DeliveryMarks>, StoreError> {
        if event_ids.is_empty() {
            return Ok(HashMap::new());
        }
        self.with_connection(|conn| {
            let marks = vec!["?"; event_ids.len()].join(",");
            let mut stmt = conn.prepare(&format!(
                "SELECT d.event_id, d.delivered_at, d.read_at
                 FROM message_deliveries d
                 JOIN board_events e ON e.event_id = d.event_id
                 WHERE d.recipient_kind = 'agent'
                   AND 'agent:' || d.recipient_id = json_extract(e.payload_json, '$.recipient')
                   AND d.event_id IN ({marks})"
            ))?;
            let rows = stmt.query_map(rusqlite::params_from_iter(event_ids.iter()), |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            })?;
            let mut found = HashMap::new();
            for row in rows {
                let (event_id, delivered_at, read_at) = row?;
                found.insert(event_id, (delivered_at, read_at));
            }
            Ok(found)
        })
    }

    /// Mark one event read for every agent recipient, the first time only.
    pub fn mark_direct_read_event(&self, event_id: &str, at: &str) -> Result<usize, StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE message_deliveries SET read_at = ?1
                 WHERE event_id = ?2 AND recipient_kind = 'agent' AND read_at IS NULL",
                params![at, event_id],
            )
        })
    }

    /// One participant's direct conversations, most recent first.
    pub fn list_direct_threads(
        &self,
        actor_kind: &str,
        actor_id: &str,
    ) -> Result<Vec<DirectThreadSummary>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT t.id, t.title, t.created_at, p.actor_kind, p.actor_id,
                        (SELECT COALESCE(MAX(sequence), 0) FROM board_events e
                          WHERE e.thread_id = t.id),
                        (SELECT COUNT(*) FROM message_deliveries d
                          JOIN board_events e ON e.event_id = d.event_id
                          WHERE e.thread_id = t.id
                            AND d.recipient_kind = ?1 AND d.recipient_id = ?2
                            AND d.read_at IS NULL)
                 FROM board_threads t
                 JOIN board_participants me
                   ON me.thread_id = t.id AND me.actor_id = ?2 AND me.actor_kind = ?1
                 JOIN board_participants p
                   ON p.thread_id = t.id AND NOT (p.actor_id = ?2 AND p.actor_kind = ?1)
                 WHERE t.scope = 'direct'
                 ORDER BY t.created_at DESC",
            )?;
            let rows = stmt.query_map(params![actor_kind, actor_id], |row| {
                Ok(DirectThreadSummary {
                    thread_id: row.get(0)?,
                    title: row.get(1)?,
                    created_at: row.get(2)?,
                    peer_kind: row.get(3)?,
                    peer_id: row.get(4)?,
                    last_sequence: row.get(5)?,
                    unread: row.get(6)?,
                })
            })?;
            rows.collect()
        })
    }

    /// One page of a direct thread's messages, oldest first.
    ///
    /// `after_sequence: 0` means "from the beginning"; the caller pages forward
    /// with the returned newest sequence.
    pub fn direct_thread_events(
        &self,
        thread_id: &str,
        after_sequence: u64,
        limit: u32,
    ) -> Result<Vec<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {EVENT_COLUMNS} FROM board_events
                 WHERE thread_id = ?1 AND sequence > ?2
                 ORDER BY sequence LIMIT ?3"
            ))?;
            let rows = stmt.query_map(params![thread_id, after_sequence, limit], event_from_row)?;
            rows.collect()
        })
    }

    /// The newest `limit` messages of a direct thread below `before_sequence`,
    /// oldest first; `None` reads from the newest message.
    pub fn direct_thread_events_before(
        &self,
        thread_id: &str,
        before_sequence: Option<u64>,
        limit: u32,
    ) -> Result<Vec<CoordinationEvent>, StoreError> {
        let before = before_sequence.map_or(i64::MAX, |s| s as i64);
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {EVENT_COLUMNS} FROM board_events
                 WHERE thread_id = ?1 AND sequence < ?2
                 ORDER BY sequence DESC LIMIT ?3"
            ))?;
            let rows = stmt.query_map(params![thread_id, before, limit], event_from_row)?;
            let mut events: Vec<CoordinationEvent> = rows.collect::<Result<_, _>>()?;
            events.reverse();
            Ok(events)
        })
    }

    /// The single outstanding ask from this session to the replier, if any.
    /// With multiple candidates an unquoted reply must stay with the parent.
    pub(crate) fn unique_open_session_ask(
        &self,
        session_id: &str,
        recipient: &str,
        before: &str,
    ) -> Result<Option<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {EVENT_COLUMNS_QUALIFIED} FROM board_events e
                 JOIN message_deliveries d ON d.event_id = e.event_id AND d.recipient = ?2
                 WHERE e.event_type = 'direct_message.sent'
                   AND e.actor_kind <> 'human'
                   AND json_extract(e.payload_json, '$.origin_session') IN (?1, ?1 || '.json')
                   AND json_extract(e.payload_json, '$.recipient') = ?2
                   AND json_extract(e.payload_json, '$.kind') IN ('question', 'blocker')
                   AND json_extract(e.payload_json, '$.unsent') IS NULL
                   AND json_extract(e.payload_json, '$.auto') IS NULL
                   AND COALESCE(json_extract(e.payload_json, '$.system'), 0) = 0
                   AND d.awaiting_reply IS NOT NULL
                   AND julianday(e.created_at) <= julianday(?3)
                 LIMIT 2"
            ))?;
            let canonical = crate::conversations::canonical_session_id(session_id);
            let mut rows = stmt.query_map(params![canonical, recipient, before], event_from_row)?;
            let first = rows.next().transpose()?;
            Ok(if rows.next().transpose()?.is_some() {
                None
            } else {
                first
            })
        })
    }

    /// The most recent messages of a thread, oldest first — the slice handed to a
    /// recipient when it is woken, so the exchange reads as a conversation.
    pub fn recent_direct_thread_events(
        &self,
        thread_id: &str,
        limit: u32,
    ) -> Result<Vec<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {EVENT_COLUMNS} FROM board_events
                 WHERE thread_id = ?1 ORDER BY sequence DESC LIMIT ?2"
            ))?;
            let rows = stmt.query_map(params![thread_id, limit], event_from_row)?;
            let mut events = rows.collect::<Result<Vec<_>, _>>()?;
            events.reverse();
            Ok(events)
        })
    }

    /// Whether `agent_id` has sent anything on `thread_id` after `since`. The
    /// daemon's own acknowledgements (`auto` set) do not count as the agent.
    pub fn agent_replied_on_thread_since(
        &self,
        thread_id: &str,
        agent_id: &str,
        since: &str,
    ) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            let found: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM board_events
                     WHERE thread_id = ?1 AND event_type = 'direct_message.sent'
                       AND actor_kind = 'agent' AND actor_id = ?2 AND created_at > ?3
                       AND json_extract(payload_json, '$.auto') IS NULL
                       AND COALESCE(json_extract(payload_json, '$.system'), 0) = 0
                     LIMIT 1",
                    params![thread_id, agent_id, since],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(found.is_some())
        })
    }
}

/// The human participant of the local device.
pub const LOCAL_HUMAN_ID: &str = "local";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::types::{Agent, AgentKind, AgentStatus};

    fn worker(id: &str) -> Agent {
        Agent {
            id: id.into(),
            display_name: id.into(),
            handle: id.into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        }
    }

    #[test]
    fn a_refused_withdrawal_names_the_failed_check_and_what_to_read() {
        use crate::coordination::{LOCAL_HUMAN_ID, TaskStatus};
        let db = Store::open_in_memory().unwrap();
        let at = "2026-01-01T00:00:00Z";
        let desk = ("agent", "scout");
        let human = ("human", LOCAL_HUMAN_ID);
        let say =
            |from: (&str, &str), to: (&str, &str), body: &str, task, extra: serde_json::Value| {
                db.send_direct_message_typed(
                    from,
                    to,
                    body,
                    body,
                    at,
                    None,
                    None,
                    task,
                    extra.as_object().unwrap().clone(),
                )
                .unwrap()
                .event_id
            };
        let task = |id: &str, created: &str| {
            db.create_task(&crate::coordination::Task::dispatched_to(
                id.into(),
                format!("session-{id}"),
                "Pick".into(),
                "Pick".into(),
                vec![],
                crate::coordination::HandoffMode::Resume,
                "agent",
                "scout",
                created.into(),
            ))
            .unwrap();
        };
        task("linked", at);
        task("early", "2025-01-01T00:00:00Z");
        db.move_task(
            "early",
            TaskStatus::Cancelled,
            "dropped",
            "2025-01-02T00:00:00Z",
        )
        .unwrap();
        let before = say(human, desk, "Earlier words", None, json!({}));
        let q = say(
            desk,
            human,
            "Which format?",
            Some("linked"),
            json!({"kind":"question"}),
        );
        let other_q = say(
            desk,
            human,
            "Ship it?",
            Some("early"),
            json!({"kind":"question"}),
        );
        let bare_q = say(desk, human, "Which day?", None, json!({"kind":"question"}));
        let approval = say(
            desk,
            human,
            "Approve?",
            None,
            json!({"kind":"question","auto":"approval"}),
        );
        let theirs = say(
            ("agent", "rival"),
            human,
            "Rival asks",
            None,
            json!({"kind":"question"}),
        );
        let own = say(desk, human, "Checking", None, json!({"kind":"status"}));
        let elsewhere = say(human, ("agent", "rival"), "Private words", None, json!({}));
        let about_other = say(human, desk, "Yes ship", None, json!({"reply_to": own}));
        say(
            human,
            desk,
            "[attached file: /uploads/a.m4a]",
            None,
            json!({}),
        );
        let later: Vec<String> = (1..=4)
            .map(|n| say(human, desk, &format!("Later words {n}"), None, json!({})))
            .collect();

        let refuse = |question: &str, evidence: &str, quote: &str, reason: &str| match db
            .withdraw_desk_question("scout", question, evidence, quote, reason, at)
        {
            Err(StoreError::Refused(refusal)) => *refusal,
            other => panic!("{question} {evidence}: {other:?}"),
        };
        let words = format!("message:{}", later[0]);
        for (question, evidence, quote, reason, code) in [
            (
                q.as_str(),
                words.clone(),
                "Later words",
                "",
                "question_reason_invalid",
            ),
            (
                "nope",
                words.clone(),
                "Later words",
                "r",
                "question_not_yours",
            ),
            (
                &approval,
                words.clone(),
                "Later words",
                "r",
                "question_not_yours",
            ),
            (
                &theirs,
                words.clone(),
                "Later words",
                "r",
                "question_not_yours",
            ),
            (&q, "answered".into(), "", "r", "question_evidence_invalid"),
            (
                &q,
                "message:nope".into(),
                "Later words",
                "r",
                "question_evidence_wrong_chat",
            ),
            (
                &q,
                format!("message:{elsewhere}"),
                "Private words",
                "r",
                "question_evidence_wrong_chat",
            ),
            (
                &q,
                format!("message:{before}"),
                "Earlier words",
                "r",
                "question_evidence_too_early",
            ),
            (
                &q,
                format!("message:{own}"),
                "Checking",
                "r",
                "question_evidence_not_human_message",
            ),
            (
                &q,
                format!("message:{about_other}"),
                "Yes ship",
                "r",
                "question_evidence_other_message",
            ),
            (
                &q,
                words.clone(),
                "Other words",
                "r",
                "question_quote_mismatch",
            ),
            (&q, words.clone(), "", "r", "question_quote_mismatch"),
            (&q, "task:early".into(), "", "r", "question_task_not_linked"),
            (
                &bare_q,
                "task:linked".into(),
                "",
                "r",
                "question_task_not_linked",
            ),
            (
                &q,
                "task:linked".into(),
                "",
                "r",
                "question_task_unfinished",
            ),
            (
                &other_q,
                "task:early".into(),
                "",
                "r",
                "question_task_finished_earlier",
            ),
        ] {
            let refusal = refuse(question, &evidence, quote, reason);
            assert_eq!(refusal.code, code, "{evidence}: {}", refusal.message);
            let wire = refusal.error_json().to_string();
            assert!(
                !wire.contains(&elsewhere) && !wire.contains("words"),
                "{wire}"
            );
            if matches!(code, "question_not_yours" | "question_reason_invalid") {
                assert!(refusal.details.is_none(), "{wire}");
            }
        }
        for asked in [&q, &other_q, &bare_q] {
            assert!(
                db.open_desk_questions("scout", None)
                    .unwrap()
                    .iter()
                    .any(|open| &open.event_id == asked)
            );
            let (_, open, closure) = db.desk_question("scout", asked).unwrap();
            assert!(open && closure.is_none(), "a refusal leaves no closure");
        }

        let details = refuse(&q, "message:nope", "x", "r").details.unwrap();
        let ids: Vec<&str> = details["read_these"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["event_id"].as_str().unwrap())
            .collect();
        assert_eq!(
            ids,
            [&later[0], &later[1], &later[2]],
            "substantive messages only, three at most"
        );
        assert_eq!(details["linked_task"]["id"], "linked");
        assert_ne!(details["linked_task"]["status"], "done");
        assert_eq!(
            db.withdraw_desk_question("scout", &q, &words, "Later words", "r", at)
                .unwrap(),
            "withdrawn"
        );
    }

    #[test]
    fn withdrawn_question_requires_its_exact_linked_task_to_be_finished() {
        use super::super::{Task, TaskStatus};
        use crate::coordination::tasks::HandoffMode;
        let db = Store::open_in_memory().unwrap();
        let at = "2026-01-01T00:00:00Z";
        for id in ["linked", "unrelated"] {
            let task = Task::dispatched_to(
                id.into(),
                format!("session-{id}"),
                "Pick a format".into(),
                "Determine the format".into(),
                vec![],
                HandoffMode::Resume,
                "agent",
                "scout",
                at.into(),
            );
            db.create_task(&task).unwrap();
        }
        let q = db
            .send_direct_message_typed(
                ("agent", "scout"),
                ("human", crate::coordination::LOCAL_HUMAN_ID),
                "Which format?",
                "ask",
                at,
                None,
                None,
                Some("linked"),
                serde_json::Map::from_iter([("kind".into(), serde_json::json!("question"))]),
            )
            .unwrap();
        let later = "2026-01-01T00:01:00Z";
        db.move_task(
            "unrelated",
            TaskStatus::Cancelled,
            "no longer needed",
            later,
        )
        .unwrap();
        let withdraw = |evidence: &str| {
            db.withdraw_desk_question(
                "scout",
                &q.event_id,
                evidence,
                "",
                "Cancelled scope no longer needs a format",
                later,
            )
        };
        assert!(withdraw("task:unrelated").is_err());
        assert!(withdraw("task:linked").is_err());
        db.move_task("linked", TaskStatus::Cancelled, "no longer needed", later)
            .unwrap();
        assert_eq!(withdraw("task:linked").unwrap(), "withdrawn");
        let (_, open, closure) = db.desk_question("scout", &q.event_id).unwrap();
        let first = closure.unwrap();
        assert!(!open);
        assert_eq!(
            first,
            json!({"by":"scout","at":later,"evidence":"task:linked","authority":"asking_desk",
                   "reason":"Cancelled scope no longer needs a format"})
        );
        assert_eq!(withdraw("task:unrelated").unwrap(), "already_closed");
        let (_, _, closure) = db.desk_question("scout", &q.event_id).unwrap();
        assert_eq!(
            closure.unwrap(),
            first,
            "a replay cannot rewrite the receipt"
        );
        assert!(db.latest_open_desk_question("scout").unwrap().is_none());
    }

    #[test]
    fn thread_id_is_order_independent() {
        let forward = direct_thread_id(("agent", "a"), ("human", "local"));
        let backward = direct_thread_id(("human", "local"), ("agent", "a"));
        assert_eq!(forward, backward);
        assert!(forward.starts_with("direct:"));
    }

    #[test]
    fn thread_id_separates_different_pairs() {
        assert_ne!(
            direct_thread_id(("agent", "a"), ("agent", "b")),
            direct_thread_id(("agent", "a"), ("agent", "c"))
        );
    }

    #[test]
    fn a_direct_message_is_pending_for_the_recipient_only() {
        let db = Store::open_in_memory().unwrap();
        db.create_agent(&worker("a")).unwrap();
        db.create_agent(&worker("b")).unwrap();
        db.send_direct_message(
            ("agent", "a"),
            ("agent", "b"),
            "hello",
            "key-1",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();

        let pending = db.list_pending_direct_deliveries(50, "9999").unwrap();
        assert_eq!(pending.len(), 1, "exactly one undelivered recipient");
        assert_eq!(pending[0].recipient_id, "b");
        assert_eq!(pending[0].event.payload["body"], "hello");
    }

    #[test]
    fn a_typed_urgent_message_keeps_its_kind_urgency_and_task() {
        let db = Store::open_in_memory().unwrap();
        db.create_agent(&worker("a")).unwrap();
        db.create_agent(&worker("b")).unwrap();
        let extra = crate::coordination::typed::payload_fields(
            Some("blocker"),
            crate::coordination::typed::Urgency::Urgent,
            Some("t1"),
        );
        db.send_direct_message_typed(
            ("agent", "a"),
            ("agent", "b"),
            "stuck",
            "key-t",
            "2026-01-01T00:00:00Z",
            None,
            None,
            Some("t1"),
            extra,
        )
        .unwrap();
        let pending = db.list_pending_direct_deliveries(50, "9999").unwrap();
        let payload = &pending[0].event.payload;
        assert_eq!(payload["kind"], "blocker");
        assert_eq!(payload["task_id"], "t1");
        assert_eq!(
            crate::coordination::typed::urgency_of(payload),
            crate::coordination::typed::Urgency::Urgent
        );
    }

    /// A failing delivery backs off and is eventually given up on, so it can
    /// never hold the queue; a paused agent's mail waits without being tried.
    #[test]
    fn failed_deliveries_back_off_and_paused_mail_waits() {
        let db = Store::open_in_memory().unwrap();
        db.create_agent(&worker("a")).unwrap();
        db.create_agent(&worker("b")).unwrap();
        let sent = db
            .send_direct_message(
                ("agent", "a"),
                ("agent", "b"),
                "hi",
                "k",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        let t0 = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        db.record_direct_delivery_failure(&sent.event_id, "agent", "b", "no inbox", t0)
            .unwrap();
        assert!(
            db.list_pending_direct_deliveries(50, "2026-01-01T00:00:01+00:00")
                .unwrap()
                .is_empty(),
            "not retried before its backoff"
        );
        assert_eq!(
            db.list_pending_direct_deliveries(50, "2026-01-01T00:00:03+00:00")
                .unwrap()
                .len(),
            1
        );

        for _ in 1..MAX_DELIVERY_ATTEMPTS {
            db.record_direct_delivery_failure(&sent.event_id, "agent", "b", "no inbox", t0)
                .unwrap();
        }
        assert!(
            db.list_pending_direct_deliveries(50, "9999")
                .unwrap()
                .is_empty(),
            "given up"
        );

        db.send_direct_message(
            ("agent", "a"),
            ("agent", "b"),
            "later",
            "k2",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        db.set_agent_status("b", &crate::coordination::types::AgentStatus::Paused)
            .unwrap();
        assert!(
            db.list_pending_direct_deliveries(50, "9999")
                .unwrap()
                .is_empty()
        );
        db.set_agent_status("b", &crate::coordination::types::AgentStatus::Active)
            .unwrap();
        assert_eq!(
            db.list_pending_direct_deliveries(50, "9999").unwrap().len(),
            1
        );
    }

    #[test]
    fn replaying_an_idempotency_key_does_not_duplicate() {
        let db = Store::open_in_memory().unwrap();
        db.create_agent(&worker("a")).unwrap();
        db.create_agent(&worker("b")).unwrap();
        for _ in 0..2 {
            db.send_direct_message(
                ("agent", "a"),
                ("agent", "b"),
                "hello",
                "same-key",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        }
        let thread = direct_thread_id(("agent", "a"), ("agent", "b"));
        assert_eq!(db.direct_thread_events(&thread, 0, 50).unwrap().len(), 1);
    }

    #[test]
    fn delivery_is_recorded_then_absent_from_pending() {
        let db = Store::open_in_memory().unwrap();
        db.create_agent(&worker("a")).unwrap();
        db.create_agent(&worker("b")).unwrap();
        let saved = db
            .send_direct_message(
                ("agent", "a"),
                ("agent", "b"),
                "hello",
                "key-1",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        db.mark_direct_delivered(&saved.event_id, "agent", "b", "2026-01-01T00:00:01Z")
            .unwrap();
        assert!(
            db.list_pending_direct_deliveries(50, "9999")
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn an_event_without_a_delivery_row_is_still_pending() {
        // Simulates a crash between the event insert and the delivery insert.
        let db = Store::open_in_memory().unwrap();
        db.create_agent(&worker("a")).unwrap();
        db.create_agent(&worker("b")).unwrap();
        let thread = direct_thread_id(("agent", "a"), ("agent", "b"));
        db.with_connection(|conn| {
            conn.execute(
                "INSERT OR IGNORE INTO board_threads (id, scope, subject_id, title, created_at)
                 VALUES (?1, 'direct', ?1, 'pair', '2026-01-01T00:00:00Z')",
                params![thread],
            )?;
            for id in ["a", "b"] {
                conn.execute(
                    "INSERT OR IGNORE INTO board_participants (thread_id, actor_id, actor_kind)
                     VALUES (?1, ?2, 'agent')",
                    params![thread, id],
                )?;
            }
            Ok(())
        })
        .unwrap();
        db.append_event(&CoordinationEvent {
            event_id: "e1".into(),
            thread_id: thread.clone(),
            partition_key: format!("thread:{thread}"),
            sequence: 0,
            event_type: "direct_message.sent".into(),
            actor_kind: "agent".into(),
            actor_id: "a".into(),
            payload_version: 1,
            payload: serde_json::json!({"body": "orphan"}),
            causation_id: None,
            correlation_id: None,
            idempotency_key: "orphan-key".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
        })
        .unwrap();

        let pending = db.list_pending_direct_deliveries(50, "9999").unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].recipient_id, "b");
    }

    #[test]
    fn unread_is_counted_per_participant_and_cleared_on_read() {
        let db = Store::open_in_memory().unwrap();
        db.create_agent(&worker("a")).unwrap();
        db.create_agent(&worker("b")).unwrap();
        let thread = direct_thread_id(("agent", "a"), ("agent", "b"));
        db.send_direct_message(("agent", "a"), ("agent", "b"), "one", "k1", "t1")
            .unwrap();
        db.send_direct_message(("agent", "a"), ("agent", "b"), "two", "k2", "t2")
            .unwrap();

        let for_b = db.list_direct_threads("agent", "b").unwrap();
        assert_eq!(for_b.len(), 1);
        assert_eq!(for_b[0].unread, 2);
        assert_eq!(for_b[0].peer_id, "a");

        let for_a = db.list_direct_threads("agent", "a").unwrap();
        assert_eq!(for_a[0].unread, 0, "sender's own messages are already read");

        db.mark_direct_read("agent", "b", &thread, "t3").unwrap();
        assert_eq!(db.list_direct_threads("agent", "b").unwrap()[0].unread, 0);
    }

    #[test]
    fn bounded_read_preserves_first_receipt_and_other_recipients() {
        let db = Store::open_in_memory().unwrap();
        db.create_agent(&worker("a")).unwrap();
        db.create_agent(&worker("b")).unwrap();
        db.create_agent(&worker("c")).unwrap();
        let send = |from, to, key| {
            db.send_direct_message(("agent", from), ("agent", to), key, key, "t")
                .unwrap()
        };
        let first = send("a", "b", "first");
        let own_outgoing = send("b", "a", "outgoing");
        let latest = send("a", "b", "latest");
        let other = send("c", "b", "other-thread");

        db.mark_direct_read_through(
            "agent",
            "b",
            &first.thread_id,
            own_outgoing.sequence,
            &own_outgoing.event_id,
            "t1",
        )
        .unwrap();
        db.mark_direct_read_through(
            "agent",
            "b",
            &first.thread_id,
            first.sequence,
            &first.event_id,
            "t2",
        )
        .unwrap();
        assert!(
            db.mark_direct_read_through(
                "agent",
                "b",
                &first.thread_id,
                other.sequence,
                &other.event_id,
                "t3"
            )
            .is_err()
        );
        assert!(
            db.mark_direct_read_through(
                "agent",
                "b",
                &first.thread_id,
                latest.sequence + 1,
                &latest.event_id,
                "t3"
            )
            .is_err()
        );
        let ids = [
            first.event_id.clone(),
            latest.event_id.clone(),
            own_outgoing.event_id.clone(),
            other.event_id.clone(),
        ];
        let receipts = db.direct_deliveries(&ids).unwrap();
        assert_eq!(receipts[&first.event_id].1.as_deref(), Some("t1"));
        for id in &ids[1..] {
            assert_eq!(receipts[id].1, None, "{id}");
        }
        db.mark_direct_read("agent", "b", &first.thread_id, "t4")
            .unwrap();
        let receipts = db.direct_deliveries(&ids).unwrap();
        assert_eq!(receipts[&first.event_id].1.as_deref(), Some("t1"));
        assert_eq!(receipts[&latest.event_id].1.as_deref(), Some("t4"));
        assert_eq!(receipts[&own_outgoing.event_id].1, None);
        assert_eq!(receipts[&other.event_id].1, None);
    }

    #[test]
    fn both_directions_share_one_thread() {
        let db = Store::open_in_memory().unwrap();
        db.create_agent(&worker("a")).unwrap();
        db.create_agent(&worker("b")).unwrap();
        let thread = direct_thread_id(("agent", "a"), ("agent", "b"));
        db.send_direct_message(("agent", "a"), ("agent", "b"), "ping", "k1", "t1")
            .unwrap();
        db.send_direct_message(("agent", "b"), ("agent", "a"), "pong", "k2", "t2")
            .unwrap();

        let events = db.direct_thread_events(&thread, 0, 50).unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].actor_id, "a");
        assert_eq!(events[1].actor_id, "b");
        assert_eq!(
            db.list_direct_threads("agent", "a").unwrap().len(),
            1,
            "one conversation, not one per direction"
        );
    }

    #[test]
    fn recent_events_return_the_newest_slice_in_order() {
        let db = Store::open_in_memory().unwrap();
        db.create_agent(&worker("a")).unwrap();
        db.create_agent(&worker("b")).unwrap();
        let thread = direct_thread_id(("agent", "a"), ("agent", "b"));
        for i in 0..5 {
            db.send_direct_message(
                ("agent", "a"),
                ("agent", "b"),
                &format!("m{i}"),
                &format!("k{i}"),
                &format!("2026-01-01T00:00:0{i}Z"),
            )
            .unwrap();
        }
        let recent = db.recent_direct_thread_events(&thread, 2).unwrap();
        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0].payload["body"], "m3");
        assert_eq!(recent[1].payload["body"], "m4");
    }

    fn room_event(actor: (&str, &str), at: &str) -> CoordinationEvent {
        CoordinationEvent {
            event_id: uuid::Uuid::new_v4().to_string(),
            thread_id: "task:t1".into(),
            partition_key: "thread:task:t1".into(),
            sequence: 0,
            event_type: "message.posted".into(),
            actor_kind: actor.0.into(),
            actor_id: actor.1.into(),
            payload_version: 1,
            payload: serde_json::json!({"body": "hi"}),
            causation_id: None,
            correlation_id: None,
            idempotency_key: uuid::Uuid::new_v4().to_string(),
            created_at: at.into(),
        }
    }

    /// A room wake is a row: it survives until marked, and never reads as a
    /// direct delivery.
    #[test]
    fn a_room_wake_is_durable_until_delivered() {
        let db = Store::open_in_memory().unwrap();
        db.create_agent(&worker("a")).unwrap();
        let human = db
            .append_event(&room_event(("human", "local"), "2026-01-01T00:00:00Z"))
            .unwrap();
        let post = db
            .append_event(&room_event(("agent", "a"), "2026-01-01T00:00:05Z"))
            .unwrap();
        db.queue_room_wake(&post.event_id, &post.thread_id, &post.created_at)
            .unwrap();
        db.queue_room_wake(&post.event_id, &post.thread_id, &post.created_at)
            .unwrap();

        let pending = db.list_pending_room_wakes(50, "9999").unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].event_id, post.event_id);
        assert!(
            db.list_pending_direct_deliveries(50, "9999")
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            db.last_human_event_at("task:t1").unwrap().as_deref(),
            Some(human.created_at.as_str())
        );

        db.mark_direct_delivered(&post.event_id, "room", "task:t1", "2026-01-01T00:00:06Z")
            .unwrap();
        assert!(db.list_pending_room_wakes(50, "9999").unwrap().is_empty());
        assert_eq!(db.last_human_event_at("task:other").unwrap(), None);
    }

    #[test]
    fn reactions_are_acknowledgments_and_only_text_settles_the_exact_ask() {
        let db = Store::open_in_memory().unwrap();
        db.create_agent(&worker("a")).unwrap();
        let human = ("human", LOCAL_HUMAN_ID);
        let agent = ("agent", "a");
        let send = |from, to, key, body, fields| {
            db.send_direct_message_typed(
                from,
                to,
                body,
                key,
                "2026-01-01T00:00:00Z",
                None,
                None,
                None,
                fields,
            )
            .unwrap()
        };
        let ask = |key, body, choices: serde_json::Value| {
            send(
                agent,
                human,
                key,
                body,
                serde_json::Map::from_iter([
                    ("kind".into(), serde_json::json!("question")),
                    ("choices".into(), choices),
                ]),
            )
        };
        let open = |event: &CoordinationEvent| {
            db.open_desk_questions("a", None)
                .unwrap()
                .iter()
                .any(|q| q.event_id == event.event_id)
        };
        let open_ended = ask("open", "Which file should I use?", serde_json::Value::Null);
        let choice = ask("choice", "Pick a color", serde_json::json!(["Red", "Blue"]));
        let binary = ask(
            "binary",
            "Is this the correct file?",
            serde_json::json!(["Yes", "No"]),
        );
        let reply = |target: &CoordinationEvent, key, reaction, body| {
            let mut fields = serde_json::Map::new();
            crate::coordination::typed::apply_reply_and_reaction(
                &mut fields,
                Some(&target.event_id),
                reaction,
            );
            send(human, agent, key, body, fields)
        };
        for (q, key, emoji) in [
            (&open_ended, "react-open", "check"),
            (&choice, "react-choice", "👍🏽"),
            (&binary, "react-binary", "thumbs_up"),
        ] {
            let reaction = reply(q, key, Some(emoji), "");
            assert_eq!(reaction.payload["reply_to"], q.event_id);
            assert_eq!(reaction.payload["reaction"], emoji);
            assert!(open(q), "an emoji is not a decision");
        }

        reply(&binary, "explicit-choice", None, "Yes");
        assert!(!open(&binary));
        assert!(open(&open_ended) && open(&choice));
        reply(&binary, "react-closed", Some("✅"), "");
        assert!(!open(&binary));

        let mut agent_reaction = serde_json::Map::new();
        crate::coordination::typed::apply_reply_and_reaction(
            &mut agent_reaction,
            Some(&binary.event_id),
            Some("eyes"),
        );
        db.mark_direct_read(
            "human",
            LOCAL_HUMAN_ID,
            &binary.thread_id,
            "2026-01-01T00:00:06Z",
        )
        .unwrap();
        send(agent, human, "agent-react", "", agent_reaction);
        assert_eq!(
            db.list_direct_threads("human", LOCAL_HUMAN_ID).unwrap()[0].unread,
            0
        );
    }

    #[test]
    fn direct_deliveries_reports_agent_recipients_and_omits_the_rest() {
        let db = Store::open_in_memory().unwrap();
        db.create_agent(&worker("b")).unwrap();
        let to_b = db
            .send_direct_message_typed(
                ("human", LOCAL_HUMAN_ID),
                ("agent", "b"),
                "hi",
                "k-deliveries-1",
                "2026-01-01T00:00:00Z",
                None,
                None,
                None,
                Default::default(),
            )
            .unwrap();
        db.mark_direct_delivered(&to_b.event_id, "agent", "b", "2026-01-01T00:00:01Z")
            .unwrap();
        // The agent's own reply has an agent *sender* row but no agent
        // recipient, so it must not show up as the human's outgoing message.
        let from_b = db
            .send_direct_message_typed(
                ("agent", "b"),
                ("human", LOCAL_HUMAN_ID),
                "yo",
                "k-deliveries-2",
                "2026-01-01T00:00:02Z",
                None,
                None,
                None,
                Default::default(),
            )
            .unwrap();

        let found = db
            .direct_deliveries(&[
                to_b.event_id.clone(),
                from_b.event_id.clone(),
                "no-such-event".to_string(),
            ])
            .unwrap();
        assert_eq!(
            found.len(),
            1,
            "only the human's message has an agent recipient"
        );
        let (delivered, read) = &found[&to_b.event_id];
        assert_eq!(delivered.as_deref(), Some("2026-01-01T00:00:01Z"));
        assert_eq!(read.as_deref(), None);
    }

    #[test]
    fn mark_direct_read_event_sets_read_at_once_and_keeps_delivered_at() {
        let db = Store::open_in_memory().unwrap();
        db.create_agent(&worker("b")).unwrap();
        let sent = db
            .send_direct_message_typed(
                ("human", LOCAL_HUMAN_ID),
                ("agent", "b"),
                "hi",
                "k-read-event",
                "2026-01-01T00:00:00Z",
                None,
                None,
                None,
                Default::default(),
            )
            .unwrap();
        db.mark_direct_delivered(&sent.event_id, "agent", "b", "2026-01-01T00:00:01Z")
            .unwrap();
        db.mark_direct_read_event(&sent.event_id, "2026-01-01T00:00:02Z")
            .unwrap();
        db.mark_direct_read_event(&sent.event_id, "2026-01-01T00:00:03Z")
            .unwrap();
        let found = db.direct_deliveries(&[sent.event_id.clone()]).unwrap();
        let (delivered, read) = &found[&sent.event_id];
        assert_eq!(delivered.as_deref(), Some("2026-01-01T00:00:01Z"));
        assert_eq!(
            read.as_deref(),
            Some("2026-01-01T00:00:02Z"),
            "first read wins"
        );
    }

    #[test]
    fn system_notices_do_not_clear_awaiting_reply_or_count_as_replies() {
        let db = Store::open_in_memory().unwrap();
        db.create_agent(&worker("a")).unwrap();
        let mut q_extra = serde_json::Map::new();
        q_extra.insert("kind".into(), serde_json::json!("question"));
        let question = db
            .send_direct_message_typed(
                ("human", LOCAL_HUMAN_ID),
                ("agent", "a"),
                "did it pass?",
                "k-q",
                "2026-01-01T00:00:00Z",
                None,
                None,
                None,
                q_extra,
            )
            .unwrap();

        let mut sys_extra = serde_json::Map::new();
        sys_extra.insert("system".into(), serde_json::json!(true));
        sys_extra.insert("kind".into(), serde_json::json!("notice"));
        db.send_direct_message_typed(
            ("agent", "a"),
            ("human", LOCAL_HUMAN_ID),
            "a finished this turn without a reply; its last step was bash.",
            "k-sys",
            "2026-01-01T00:00:01Z",
            None,
            None,
            None,
            sys_extra,
        )
        .unwrap();

        let owed = db
            .owed_replies("2026-01-01T00:05:00Z", "2026-01-01T00:00:00Z")
            .unwrap();
        assert_eq!(owed.len(), 1);
        assert_eq!(owed[0].event_id, question.event_id);
        assert!(
            !db.agent_replied_on_thread_since(&question.thread_id, "a", "2026-01-01T00:00:00Z")
                .unwrap()
        );

        let mut reply = serde_json::Map::new();
        crate::coordination::typed::apply_reply_and_reaction(
            &mut reply,
            Some(&question.event_id),
            None,
        );
        db.send_direct_message_typed(
            ("agent", "a"),
            ("human", LOCAL_HUMAN_ID),
            "yes, all green",
            "k-real",
            "2026-01-01T00:00:02Z",
            None,
            None,
            None,
            reply,
        )
        .unwrap();
        assert!(
            db.owed_replies("2026-01-01T00:05:00Z", "2026-01-01T00:00:00Z")
                .unwrap()
                .is_empty()
        );
        assert!(
            db.agent_replied_on_thread_since(&question.thread_id, "a", "2026-01-01T00:00:00Z")
                .unwrap()
        );
    }
}
