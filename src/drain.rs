//! Durable drain-held work starts.
//!
//! The serve daemon owns admission while draining for a restart. Inputs accepted
//! during that window must survive the restart itself, so they live in the
//! device store rather than in process memory. The schema and row operations
//! are deliberately small: `serve::maintenance` owns the admission policy and
//! this module owns persistence.

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::harness::LoopInput;
use crate::store::{Store, StoreError};

pub(crate) const DRAIN_QUEUE_PREFIX: &str = "drain:";

pub(crate) fn ensure_schema(connection: &Connection) -> Result<(), rusqlite::Error> {
    connection.execute_batch(
        r#"CREATE TABLE IF NOT EXISTS drain_starts (
             id TEXT PRIMARY KEY NOT NULL,
             session_id TEXT NOT NULL,
             payload_json TEXT NOT NULL,
             state TEXT NOT NULL DEFAULT 'pending',
             state_reason TEXT,
             attempts INTEGER NOT NULL DEFAULT 0,
             retry_at TEXT,
             created_at TEXT NOT NULL,
             updated_at TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS drain_starts_state_created
           ON drain_starts(state, created_at);"#,
    )
}

/// The durable shape of one input held by drain admission. `LoopInput::Sourced`
/// is process-only and skipped by serde, so its source travels beside the input.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct HeldInput {
    pub(crate) input: LoopInput,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) source: Option<crate::harness::DecisionSource>,
    #[serde(skip)]
    pub(crate) receipt: Option<crate::admission::Receipt>,
}

impl HeldInput {
    pub(crate) fn of(input: &LoopInput) -> Self {
        let (input, mut source) = input.clone().unwrap_source();
        let receipt = source.as_mut().and_then(|source| source.receipt.take());
        // A bare receipt names no one.
        let source = source.filter(|source| *source != Default::default());
        Self {
            input,
            source,
            receipt,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct DrainStartStatus {
    pub(crate) id: String,
    pub(crate) session_id: String,
    pub(crate) state: String,
    pub(crate) state_reason: Option<String>,
    pub(crate) attempts: u32,
    pub(crate) retry_at: Option<String>,
    pub(crate) created_at: String,
    pub(crate) updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DrainStartRow {
    pub(crate) id: String,
    pub(crate) session_id: String,
    pub(crate) payload_json: String,
    pub(crate) attempts: u32,
    pub(crate) retry_at: Option<String>,
}

impl Store {
    pub(crate) fn enqueue_drain_start(
        &self,
        session_id: &str,
        payload: &HeldInput,
        now: &str,
    ) -> Result<String, StoreError> {
        let id = uuid::Uuid::new_v4().simple().to_string();
        let payload_json = serde_json::to_string(payload)
            .map_err(|error| StoreError::InvalidInput(error.to_string()))?;
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "INSERT INTO drain_starts
                   (id, session_id, payload_json, state, created_at, updated_at)
                 VALUES (?1, ?2, ?3, 'pending', ?4, ?4)",
                params![id, session_id, payload_json, now],
            )?;
            if let Some(receipt) = &payload.receipt {
                crate::admission::settle(&tx, receipt)?;
            }
            tx.commit()
        })?;
        Ok(id)
    }

    pub(crate) fn pending_drain_starts(
        &self,
        limit: usize,
    ) -> Result<Vec<DrainStartRow>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT id, session_id, payload_json, attempts, retry_at
                 FROM drain_starts WHERE state = 'pending'
                 ORDER BY created_at, id LIMIT ?1",
            )?;
            let rows = stmt.query_map([limit as i64], |row| {
                Ok(DrainStartRow {
                    id: row.get(0)?,
                    session_id: row.get(1)?,
                    payload_json: row.get(2)?,
                    attempts: row.get(3)?,
                    retry_at: row.get(4)?,
                })
            })?;
            rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
        })
    }

    /// Recent rows for operators/deployers. Payload text is deliberately
    /// excluded: it can contain user or task secrets and is not needed for
    /// drain status.
    pub(crate) fn drain_start_statuses(
        &self,
        limit: usize,
    ) -> Result<Vec<DrainStartStatus>, StoreError> {
        self.with_read_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT id, session_id, state, state_reason, attempts, retry_at,
                        created_at, updated_at
                 FROM drain_starts ORDER BY created_at DESC, id DESC LIMIT ?1",
            )?;
            let rows = stmt.query_map([limit as i64], |row| {
                Ok(DrainStartStatus {
                    id: row.get(0)?,
                    session_id: row.get(1)?,
                    state: row.get(2)?,
                    state_reason: row.get(3)?,
                    attempts: row.get(4)?,
                    retry_at: row.get(5)?,
                    created_at: row.get(6)?,
                    updated_at: row.get(7)?,
                })
            })?;
            rows.collect::<Result<Vec<_>, _>>()
        })
    }

    pub(crate) fn count_pending_drain_starts(&self) -> Result<usize, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM drain_starts WHERE state = 'pending'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map(|count| count as usize)
            .map_err(Into::into)
        })
    }

    pub(crate) fn count_failed_drain_starts(&self) -> Result<usize, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM drain_starts WHERE state = 'failed'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map(|count| count as usize)
            .map_err(Into::into)
        })
    }

    /// Keep the row pending and record why this attempt did not deliver it.
    pub(crate) fn retry_drain_start(
        &self,
        id: &str,
        reason: &str,
        retry_at: &str,
        now: &str,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE drain_starts SET attempts = attempts + 1, state_reason = ?2,
                        retry_at = ?3, updated_at = ?4
                 WHERE id = ?1 AND state = 'pending'",
                params![id, reason, retry_at, now],
            )?;
            Ok(())
        })
    }

    pub(crate) fn fail_drain_start(
        &self,
        id: &str,
        reason: &str,
        now: &str,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE drain_starts SET state = 'failed', state_reason = ?2, updated_at = ?3
                 WHERE id = ?1 AND state = 'pending'",
                params![id, reason, now],
            )?;
            Ok(())
        })
    }

    /// Move one held text input into the target session's durable queue and mark
    /// its drain row complete in the same transaction. This is the restart-safe
    /// path for a session with no live writer: either both facts exist or neither
    /// does, so a crash cannot make the start replay twice.
    pub(crate) fn admit_drain_start_to_session_queue(
        &self,
        drain_id: &str,
        session_id: &str,
        item: &crate::harness::QueuedInput,
        now: &str,
    ) -> Result<bool, StoreError> {
        self.with_connection_store(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            // A consumed queue ID is no longer in the scalar. The drain row is its receipt.
            if tx.execute("UPDATE drain_starts SET state='completed', state_reason=NULL, updated_at=?3 WHERE id=?1 AND session_id=?2 AND state='pending'",params![drain_id,session_id,now])? == 0 {
                return Ok(false);
            }
            let scalar: Option<String> = tx
                .query_row(
                    "SELECT state_json FROM sessions WHERE id = ?1",
                    params![session_id],
                    |row| row.get(0),
                )
                .optional()?;
            let scalar = scalar.ok_or_else(|| {
                StoreError::InvalidInput(format!("session `{session_id}` is missing"))
            })?;
            let mut value: serde_json::Value = serde_json::from_str(&scalar).map_err(|error| {
                StoreError::AppDecode(format!("session `{session_id}` state is corrupt: {error}"))
            })?;
            let object = value.as_object_mut().ok_or_else(|| {
                StoreError::AppDecode(format!("session `{session_id}` state is not an object"))
            })?;
            if !object.contains_key("queued_inputs") {
                object.insert(
                    "queued_inputs".to_string(),
                    serde_json::Value::Array(Vec::new()),
                );
            }
            let queued = object
                .get_mut("queued_inputs")
                .and_then(serde_json::Value::as_array_mut)
                .ok_or_else(|| {
                    StoreError::AppDecode(format!(
                        "session `{session_id}` queued_inputs is corrupt"
                    ))
                })?;
            let already = queued.iter().any(|entry| {
                entry.get("id").and_then(serde_json::Value::as_str) == Some(item.id.as_str())
            });
            if !already {
                queued.push(
                    serde_json::to_value(item)
                        .map_err(|error| StoreError::ScalarEncode(error.to_string()))?,
                );
            }
            let updated_scalar = serde_json::to_string(&value)
                .map_err(|error| StoreError::ScalarEncode(error.to_string()))?;
            tx.execute(
                "UPDATE sessions SET state_json = ?2, updated_at = ?3 WHERE id = ?1",
                params![session_id, updated_scalar, now],
            )?;
            tx.commit()?;
            Ok(true)
        })
    }
}
