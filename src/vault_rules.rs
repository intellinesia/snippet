//! Human-authored, per-secret *preview* rules. No function in this module can
//! inject a credential or answer a live approval. The current bash/custom-tool
//! execution paths cannot attest to an operation or destination.
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use uuid::Uuid;

pub(crate) const MODE: &str = "preview_only";
pub(crate) const MAX_RULES: usize = 8;
#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("Invalid rule: use up to eight distinct instructions, 1–320 characters each.")]
    Rules,
    #[error("Rules changed. Reload and try again.")]
    Stale,
    #[error("Vault rule storage is unavailable.")]
    Store,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct Policy {
    pub revision: String,
    pub rules: Vec<String>,
}

pub(crate) fn db_path() -> PathBuf {
    crate::vault::vault_path().with_file_name("vault-rules.sqlite3")
}

fn connect(path: &Path) -> Result<Connection, Error> {
    // Private from creation, including before SQLite first writes the header.
    let mut opts = std::fs::OpenOptions::new();
    opts.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path).map_err(|_| Error::Store)?;
    let conn = Connection::open(path).map_err(|_| Error::Store)?;
    conn.busy_timeout(std::time::Duration::from_secs(2))
        .map_err(|_| Error::Store)?;
    conn.execute_batch("CREATE TABLE IF NOT EXISTS vault_rule_docs(name TEXT PRIMARY KEY, revision TEXT NOT NULL, rules TEXT NOT NULL);
       CREATE TABLE IF NOT EXISTS vault_rule_events(id INTEGER PRIMARY KEY, name TEXT NOT NULL, revision TEXT NOT NULL, action TEXT NOT NULL, provider TEXT, at INTEGER NOT NULL);").map_err(|_| Error::Store)?;
    Ok(conn)
}

fn record(
    conn: &Connection,
    name: &str,
    revision: &str,
    action: &str,
    provider: Option<&str>,
) -> Result<(), Error> {
    conn.execute("INSERT INTO vault_rule_events(name,revision,action,provider,at) VALUES(?,?,?,?,unixepoch())",params![name,revision,action,provider]).map_err(|_|Error::Store)?;
    // Bounded metadata only: never store rule text, request text or credentials in the audit trail.
    conn.execute("DELETE FROM vault_rule_events WHERE id <= (SELECT id FROM vault_rule_events ORDER BY id DESC LIMIT 1 OFFSET 512)",[]).map_err(|_|Error::Store)?;
    Ok(())
}
pub(crate) fn policy_scope(name: &str, generation: &str) -> String {
    // Vault names never contain a colon. Old unbound rows are not authoritative.
    format!("{name}:{generation}")
}

pub(crate) fn forget_retired(name: &str, generation: &str) {
    let path = db_path();
    if path.is_file()
        && let Ok(mut conn) = Connection::open(path)
    {
        // Cleanup is intentionally nonblocking. A locked/damaged sidecar cannot
        // cause credential rotation to fail, or let the old document return.
        let _ = conn.busy_timeout(std::time::Duration::ZERO);
        let _ = forget(&mut conn, &policy_scope(name, generation));
    }
}

fn forget(conn: &mut Connection, scope: &str) -> Result<(), Error> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| Error::Store)?;
    tx.execute("DELETE FROM vault_rule_docs WHERE name=?", [scope])
        .map_err(|_| Error::Store)?;
    tx.execute("DELETE FROM vault_rule_events WHERE name=?", [scope])
        .map_err(|_| Error::Store)?;
    tx.commit().map_err(|_| Error::Store)
}
fn read_or_init(conn: &Connection, name: &str) -> Result<Policy, Error> {
    let row: Option<(String, String)> = conn
        .query_row(
            "SELECT revision,rules FROM vault_rule_docs WHERE name=?",
            [name],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(|_| Error::Store)?;
    if let Some((revision, raw)) = row {
        return Ok(Policy {
            revision,
            rules: serde_json::from_str(&raw).map_err(|_| Error::Store)?,
        });
    }
    let revision = Uuid::new_v4().to_string();
    conn.execute(
        "INSERT INTO vault_rule_docs VALUES(?,?,'[]')",
        params![name, revision],
    )
    .map_err(|_| Error::Store)?;
    Ok(Policy {
        revision,
        rules: vec![],
    })
}
pub(crate) fn read(path: &Path, name: &str) -> Result<Policy, Error> {
    let mut conn = connect(path)?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| Error::Store)?;
    let doc = read_or_init(&tx, name)?;
    tx.commit().map_err(|_| Error::Store)?;
    Ok(doc)
}
pub(crate) fn write(
    path: &Path,
    name: &str,
    revision: &str,
    mut rules: Vec<String>,
) -> Result<Policy, Error> {
    let mut unique = std::collections::HashSet::new();
    if rules.len() > MAX_RULES {
        return Err(Error::Rules);
    }
    for rule in &mut rules {
        *rule = rule.trim().to_owned();
        if rule.is_empty()
            || rule.chars().count() > 320
            || rule.chars().any(|c| c.is_control() && c != '\n')
            || !unique.insert(rule.to_lowercase())
        {
            return Err(Error::Rules);
        }
    }
    let mut conn = connect(path)?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| Error::Store)?;
    let old = read_or_init(&tx, name)?;
    if old.revision != revision {
        return Err(Error::Stale);
    }
    if old.rules == rules {
        tx.commit().map_err(|_| Error::Store)?;
        return Ok(old);
    }
    let rev = Uuid::new_v4().to_string();
    let raw = serde_json::to_string(&rules).map_err(|_| Error::Store)?;
    tx.execute(
        "UPDATE vault_rule_docs SET revision=?,rules=? WHERE name=?",
        params![rev, raw, name],
    )
    .map_err(|_| Error::Store)?;
    record(&tx, name, &rev, "edited", None)?;
    tx.commit().map_err(|_| Error::Store)?;
    Ok(Policy {
        revision: rev,
        rules,
    })
}
pub(crate) fn finish_preview(
    path: &Path,
    name: &str,
    revision: &str,
    matched: bool,
    provider: &str,
) -> Result<(), Error> {
    let mut conn = connect(path)?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| Error::Store)?;
    let current: Option<String> = tx
        .query_row(
            "SELECT revision FROM vault_rule_docs WHERE name=?",
            [name],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| Error::Store)?;
    if current.as_deref() != Some(revision) {
        return Err(Error::Stale);
    }
    record(
        &tx,
        name,
        revision,
        if matched {
            "preview_match"
        } else {
            "preview_ask"
        },
        Some(provider),
    )?;
    tx.commit().map_err(|_| Error::Store)
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Intent {
    ReadStatus,
    DeployStaging,
    PublishRelease,
}
impl Intent {
    pub(crate) fn phrase(self) -> &'static str {
        match self {
            Self::ReadStatus => "Read staging deployment status.",
            Self::DeployStaging => "Deploy the service to staging.",
            Self::PublishRelease => "Publish a production release.",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn revision_blocks_stale_edit_and_inflight_preview_even_after_recreate() {
        let t = tempfile::tempdir().unwrap();
        let p = t.path().join("policy.sqlite3");
        let initial = read(&p, "A").unwrap();
        let doc = write(&p, "A", &initial.revision, vec!["Read health only.".into()]).unwrap();
        assert!(matches!(
            write(&p, "A", &initial.revision, vec![]),
            Err(Error::Stale)
        ));
        assert!(matches!(
            finish_preview(&p, "A", &initial.revision, true, "local"),
            Err(Error::Stale)
        ));
        finish_preview(&p, "A", &doc.revision, false, "local").unwrap();
        let conn = connect(&p).unwrap();
        let actions: String = conn
            .query_row(
                "SELECT group_concat(action, ',') FROM vault_rule_events",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(actions, "edited,preview_ask");
        forget(&mut connect(&p).unwrap(), "A").unwrap();
        let fresh = read(&p, "A").unwrap();
        assert!(fresh.rules.is_empty());
        assert_ne!(fresh.revision, doc.revision);
        assert!(matches!(
            finish_preview(&p, "A", &doc.revision, true, "google"),
            Err(Error::Stale)
        ));
    }
    #[test]
    fn bounded_per_secret_docs_never_share_rules() {
        let t = tempfile::tempdir().unwrap();
        let p = t.path().join("db");
        let a = read(&p, "A").unwrap();
        let b = read(&p, "B").unwrap();
        assert!(matches!(
            write(&p, "B", &a.revision, vec!["x".into()]),
            Err(Error::Stale)
        ));
        assert!(matches!(
            write(&p, "A", &a.revision, vec!["x".into(), " X ".into()]),
            Err(Error::Rules)
        ));
        assert!(matches!(
            write(&p, "A", &a.revision, vec!["x".repeat(321)]),
            Err(Error::Rules)
        ));
        assert_eq!(read(&p, "B").unwrap(), b);
    }
}
