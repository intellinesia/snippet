//! Session leases with fencing tokens. The active roster seat is the lease;
//! a seat mints its token in the same write that makes it active, and tokens
//! only grow per session, so a write made under an older lease can be told
//! from the current one.

use rusqlite::{OptionalExtension, params};

use super::{Store, StoreError};

#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq)]
pub struct Lease {
    pub task_id: String,
    pub session_id: String,
    pub agent_id: String,
    pub fencing_token: u64,
    pub acquired_at: String,
}

/// The next token for task `?1`'s session.
pub(crate) const MINT_LEASE_TOKEN: &str = "(SELECT COALESCE(MAX(m.lease_token), 0) + 1
     FROM task_agents m JOIN tasks mt ON mt.id = m.task_id
     WHERE mt.session_id = (SELECT session_id FROM tasks WHERE id = ?1))";

const LEASE_SELECT: &str =
    "SELECT ta.task_id, t.session_id, ta.agent_id, ta.lease_token, ta.lease_at
     FROM task_agents ta JOIN tasks t ON t.id = ta.task_id
     WHERE ta.status = 'active' AND ta.removed_at IS NULL AND ta.lease_token IS NOT NULL";

impl Store {
    /// Every lease still held, oldest first.
    pub fn open_leases(&self) -> Result<Vec<Lease>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt =
                conn.prepare(&format!("{LEASE_SELECT} ORDER BY ta.lease_at, ta.task_id"))?;
            let rows = stmt.query_map([], lease_from_row)?;
            rows.collect()
        })
    }

    /// The task's current lease: its active seat, if any.
    pub fn lease_of(&self, task_id: &str) -> Result<Option<Lease>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                &format!("{LEASE_SELECT} AND ta.task_id = ?1 ORDER BY ta.added_at LIMIT 1"),
                params![task_id],
                lease_from_row,
            )
            .optional()
        })
    }

    pub fn current_lease(&self, task_id: &str) -> Result<Option<Lease>, StoreError> {
        self.lease_of(task_id)
    }

    /// Whether `token` is still the task's current fencing token.
    pub fn lease_token_is_current(&self, task_id: &str, token: u64) -> Result<bool, StoreError> {
        Ok(self
            .lease_of(task_id)?
            .is_none_or(|l| l.fencing_token == token))
    }
}

fn lease_from_row(row: &rusqlite::Row<'_>) -> Result<Lease, rusqlite::Error> {
    Ok(Lease {
        task_id: row.get(0)?,
        session_id: row.get(1)?,
        agent_id: row.get(2)?,
        fencing_token: row.get::<_, i64>(3)? as u64,
        acquired_at: row.get::<_, Option<String>>(4)?.unwrap_or_default(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::Task;

    #[test]
    fn tokens_grow_with_each_change_of_holder_and_stale_ones_are_refused() {
        let db = Store::open_in_memory().unwrap();
        let task = Task::filed_by_human(
            "t".into(),
            "t".into(),
            "d".into(),
            "s1".into(),
            0,
            "2026-01-01T00:00:00Z".into(),
        );
        db.create_task(&task).unwrap();
        for id in ["a", "b"] {
            db.create_agent(&crate::coordination::types::Agent {
                id: id.into(),
                display_name: id.into(),
                handle: id.into(),
                kind: crate::coordination::types::AgentKind::Worker,
                status: crate::coordination::types::AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        }
        assert!(db.current_lease("t").unwrap().is_none());
        db.add_task_agent_full(
            "t",
            "a",
            "implementer",
            None,
            "",
            "active",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        db.add_task_agent_full(
            "t",
            "b",
            "reviewer",
            None,
            "",
            "waiting",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        let first = db.current_lease("t").unwrap().unwrap();
        assert_eq!((first.agent_id.as_str(), first.fencing_token), ("a", 1));
        assert_eq!(
            db.current_lease("t").unwrap().unwrap().fencing_token,
            1,
            "idempotent"
        );
        db.transfer_task_session_lease("t", "a", "b").unwrap();
        let second = db.current_lease("t").unwrap().unwrap();
        assert_eq!((second.agent_id.as_str(), second.fencing_token), ("b", 2));
        assert!(!db.lease_token_is_current("t", 1).unwrap());
        assert!(db.lease_token_is_current("t", 2).unwrap());
    }
}
