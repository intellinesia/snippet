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

    pub fn finish_desk_fallback(&self, key: &str, now: &str) -> Result<(), StoreError> {
        self.finish_due(key, now)
    }
}
