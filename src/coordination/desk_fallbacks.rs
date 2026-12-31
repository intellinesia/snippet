//! Notices a desk was told about and is expected to pass on to the user. When
//! the desk stays silent past `due_at`, the `serve::due` engine
//! posts the notice itself, labelled as automatic.

use super::due::DueRow;
use super::{Store, StoreError};

pub const KIND: &str = "desk_fallback";

#[derive(Debug, Clone, PartialEq)]
pub struct DeskFallback {
    pub key: String,
    pub desk: String,
    pub session_id: String,
    /// `approval` or `question`.
    pub what: String,
    pub event_index: usize,
    pub body: String,
    pub extra: serde_json::Map<String, serde_json::Value>,
    pub created_at: String,
    pub due_at: String,
}

pub(crate) fn from_due(due: DueRow) -> DeskFallback {
    let field = |name: &str| due.payload.get(name).cloned().unwrap_or_default();
    DeskFallback {
        key: due.key,
        desk: due.owner,
        session_id: due.subject,
        what: field("what").as_str().unwrap_or_default().to_string(),
        event_index: field("event_index").as_u64().unwrap_or_default() as usize,
        body: field("body").as_str().unwrap_or_default().to_string(),
        extra: field("extra").as_object().cloned().unwrap_or_default(),
        created_at: due.created_at,
        due_at: due.due_at,
    }
}

impl Store {
    /// Idempotent per key: a re-persist of the same stop schedules nothing new.
    pub fn schedule_desk_fallback(&self, f: &DeskFallback) -> Result<(), StoreError> {
        self.schedule_due(&DueRow {
            key: f.key.clone(),
            kind: KIND.into(),
            owner: f.desk.clone(),
            subject: f.session_id.clone(),
            due_at: f.due_at.clone(),
            payload: serde_json::json!({
                "what": f.what,
                "event_index": f.event_index,
                "body": f.body,
                "extra": f.extra,
            }),
            created_at: f.created_at.clone(),
        })
    }

    #[cfg(test)]
    pub fn due_desk_fallbacks(
        &self,
        now: &str,
        limit: u32,
    ) -> Result<Vec<DeskFallback>, StoreError> {
        Ok(self
            .due_rows(KIND, now, limit)?
            .into_iter()
            .map(from_due)
            .collect())
    }

    /// Whether the daemon still means to post this notice.
    pub fn desk_fallback_pending(&self, key: &str) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM due_rows
                 WHERE key = ?1 AND kind = ?2 AND done_at IS NULL)",
                [key, KIND],
                |row| row.get(0),
            )
        })
    }

    /// Whether an agent has asked the user, in their own chat, a question that
    /// links this session since the notice was scheduled.
    pub fn user_was_asked(&self, f: &DeskFallback) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM board_events
                 WHERE event_type = 'direct_message.sent' AND actor_kind = 'agent'
                   AND thread_id LIKE 'direct:agent:%|human:' || ?1
                   AND julianday(created_at) >= julianday(?2)
                   AND json_extract(payload_json, '$.kind') IN ('question', 'blocker')
                   AND json_extract(payload_json, '$.auto') IS NULL
                   AND instr(json_extract(payload_json, '$.body'), '(session:' || ?3 || ')') > 0)",
                [super::LOCAL_HUMAN_ID, &f.created_at, &f.session_id],
                |row| row.get(0),
            )
        })
    }

    pub fn finish_desk_fallback(&self, key: &str, now: &str) -> Result<(), StoreError> {
        self.finish_due(key, now)
    }
}
