//! Timed follow-ups the daemon owes, one row each: `kind` names the handler in
//! `serve::due`, `owner` and `subject` say who and what it is about.

use rusqlite::params;

use super::{Store, StoreError};

#[derive(Debug, Clone, PartialEq)]
pub struct DueRow {
    pub key: String,
    pub kind: String,
    pub owner: String,
    pub subject: String,
    pub due_at: String,
    pub payload: serde_json::Value,
    pub created_at: String,
}

const COLUMNS: &str = "key, kind, owner, subject, due_at, payload_json, created_at";

pub(crate) fn stamp_for_unix(at: i64) -> String {
    chrono::DateTime::from_timestamp(at, 0)
        .map(|t| t.format("%Y-%m-%dT%H:%M:%S").to_string())
        .unwrap_or_else(|| chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S").to_string())
}

pub(crate) fn stamp_for_time(at: chrono::DateTime<chrono::Utc>) -> String {
    at.format("%Y-%m-%dT%H:%M:%S").to_string()
}

fn row(row: &rusqlite::Row<'_>) -> rusqlite::Result<DueRow> {
    let payload: String = row.get(5)?;
    Ok(DueRow {
        key: row.get(0)?,
        kind: row.get(1)?,
        owner: row.get(2)?,
        subject: row.get(3)?,
        due_at: row.get(4)?,
        payload: serde_json::from_str(&payload).unwrap_or_default(),
        created_at: row.get(6)?,
    })
}

impl Store {
    /// Idempotent per key: scheduling the same follow-up twice keeps the first.
    pub fn schedule_due(&self, due: &DueRow) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                &format!(
                    "INSERT OR IGNORE INTO due_rows ({COLUMNS}) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)"
                ),
                params![
                    due.key,
                    due.kind,
                    due.owner,
                    due.subject,
                    due.due_at,
                    due.payload.to_string(),
                    due.created_at
                ],
            )
            .map(|_| ())
        })
    }

    pub fn due_rows(&self, kind: &str, now: &str, limit: u32) -> Result<Vec<DueRow>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {COLUMNS} FROM due_rows
                 WHERE kind = ?1 AND done_at IS NULL AND due_at <= ?2 ORDER BY due_at LIMIT ?3"
            ))?;
            let rows = stmt
                .query_map(params![kind, now, limit], row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
    }

    pub fn reschedule_due(
        &self,
        key: &str,
        due_at: &str,
        payload: &serde_json::Value,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE due_rows SET due_at = ?2, payload_json = ?3, claimed_until = NULL
                 WHERE key = ?1 AND done_at IS NULL",
                params![key, due_at, payload.to_string()],
            )
            .map(|_| ())
        })
    }

    pub fn finish_due(&self, key: &str, now: &str) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE due_rows SET done_at = ?2 WHERE key = ?1",
                params![key, now],
            )
            .map(|_| ())
        })
    }

    /// A crash before finish must release the notice for another sweep.
    pub fn claim_due(&self, kind: &str, now: &str, limit: u32) -> Result<Vec<DueRow>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "UPDATE due_rows SET claimed_until = unixepoch() + 15
                 WHERE key IN (SELECT key FROM due_rows
                    WHERE kind = ?1 AND done_at IS NULL AND due_at <= ?2
                      AND (claimed_until IS NULL OR claimed_until <= unixepoch())
                    ORDER BY due_at LIMIT ?3)
                 RETURNING {COLUMNS}"
            ))?;
            let mut rows = stmt
                .query_map(params![kind, now, limit], row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows.sort_by(|a, b| a.due_at.cmp(&b.due_at));
            Ok(rows)
        })
    }
}
