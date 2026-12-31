//! Per-secret owner rules, opt-in scopes, and bounded decision receipts.
//! This store never injects credentials or authorizes a shell command.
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
       CREATE TABLE IF NOT EXISTS vault_live_scopes(name TEXT PRIMARY KEY, revision TEXT NOT NULL, binding TEXT NOT NULL);
       CREATE TABLE IF NOT EXISTS vault_https_scopes(name TEXT PRIMARY KEY, revision TEXT NOT NULL, binding TEXT NOT NULL);
       CREATE TABLE IF NOT EXISTS vault_live_control(id INTEGER PRIMARY KEY CHECK(id=1), enabled INTEGER NOT NULL CHECK(enabled IN (0,1)), revision TEXT NOT NULL);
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
    tx.execute("DELETE FROM vault_live_scopes WHERE name=?", [scope])
        .map_err(|_| Error::Store)?;
    let has_https: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='vault_https_scopes')",
        [], |r| r.get(0),
    ).map_err(|_| Error::Store)?;
    if has_https {
        tx.execute("DELETE FROM vault_https_scopes WHERE name=?", [scope])
            .map_err(|_| Error::Store)?;
    }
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
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct HttpsScope {
    pub provider: LiveProvider,
    // Keep existing JSON bindings pinned. Only a new owner save can widen consent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub share_context: bool,
}

#[cfg(test)]
pub(crate) fn write(
    path: &Path,
    name: &str,
    revision: &str,
    rules: Vec<String>,
) -> Result<Policy, Error> {
    write_with_evaluation(path, name, revision, rules, None)
}

/// None: compatibility write. Some(None): explicit revoke. Some(Some):
/// owner-authorized classifier and context sharing, saved with the rule text.
pub(crate) fn write_with_evaluation(
    path: &Path,
    name: &str,
    revision: &str,
    mut rules: Vec<String>,
    evaluation: Option<Option<&HttpsScope>>,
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
    if evaluation.flatten().is_some() && rules.is_empty() {
        return Err(Error::Rules);
    }
    if evaluation.flatten().is_some()
        && tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM vault_live_scopes WHERE name=? AND revision=?)",
                params![name, revision],
                |r| r.get::<_, bool>(0),
            )
            .map_err(|_| Error::Store)?
    {
        return Err(Error::Stale);
    }
    if old.rules == rules && evaluation.is_none() {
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
    // Every write with changed text or explicit consent invalidates older grants.
    tx.execute("DELETE FROM vault_https_scopes WHERE name=?", [name])
        .map_err(|_| Error::Store)?;
    tx.execute("DELETE FROM vault_live_scopes WHERE name=?", [name])
        .map_err(|_| Error::Store)?;
    if let Some(scope) = evaluation.flatten() {
        tx.execute(
            "INSERT INTO vault_https_scopes VALUES(?,?,?)",
            params![
                name,
                rev,
                serde_json::to_string(scope).map_err(|_| Error::Store)?
            ],
        )
        .map_err(|_| Error::Store)?;
    }
    record(
        &tx,
        name,
        &rev,
        match evaluation {
            Some(Some(_)) => "https_enabled",
            Some(None) => "https_disabled",
            None => "edited",
        },
        evaluation.flatten().map(|scope| scope.provider.id()),
    )?;
    tx.commit().map_err(|_| Error::Store)?;
    Ok(Policy {
        revision: rev,
        rules,
    })
}
// The binding is revision-specific. Even a rule edit by an older compatible
// daemon invalidates it without relying on an optional cleanup callback.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum LiveProvider {
    Jev,
    Google,
}
impl LiveProvider {
    pub(crate) fn id(self) -> &'static str {
        match self {
            Self::Jev => "jev",
            Self::Google => "google",
        }
    }
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct LiveScope {
    pub provider: LiveProvider,
    pub agent: String,
    pub agent_instance: String,
    pub repository: String,
}
pub(crate) fn valid_repo(s: &str) -> bool {
    let Some((o, r)) = s.split_once('/') else {
        return false;
    };
    !o.is_empty()
        && o.len() <= 39
        && !o.starts_with('-')
        && !o.ends_with('-')
        && o.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        && !r.is_empty()
        && r.len() <= 100
        && !matches!(r, "." | "..")
        && r.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}
/// Daemon-wide gate, independent of keys, previews, and individual grants.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct LiveControl {
    pub enabled: bool,
    pub revision: String,
}
fn control(conn: &Connection) -> Result<LiveControl, Error> {
    let load = || {
        conn.query_row(
            "SELECT enabled,revision FROM vault_live_control WHERE id=1",
            [],
            |r| {
                Ok(LiveControl {
                    enabled: r.get(0)?,
                    revision: r.get(1)?,
                })
            },
        )
        .optional()
        .map_err(|_| Error::Store)
    };
    if let Some(gate) = load()? {
        return Ok(gate);
    }
    // Preserve existing scoped consent at upgrade. This gate by itself never
    // grants access. Even initial revisions must not be valid on other daemons.
    conn.execute(
        "INSERT OR IGNORE INTO vault_live_control(id,enabled,revision) VALUES(1,1,?)",
        [Uuid::new_v4().to_string()],
    )
    .map_err(|_| Error::Store)?;
    load()?.ok_or(Error::Store)
}
pub(crate) fn live_control(path: &Path) -> Result<LiveControl, Error> {
    control(&connect(path)?)
}
pub(crate) fn set_live_control(
    path: &Path,
    expected: &str,
    enabled: bool,
) -> Result<LiveControl, Error> {
    let mut conn = connect(path)?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| Error::Store)?;
    let old = control(&tx)?;
    if old.revision != expected {
        return Err(Error::Stale);
    }
    if old.enabled == enabled {
        tx.commit().map_err(|_| Error::Store)?;
        return Ok(old);
    }
    let next = LiveControl {
        enabled,
        revision: Uuid::new_v4().to_string(),
    };
    tx.execute(
        "UPDATE vault_live_control SET enabled=?,revision=? WHERE id=1",
        params![enabled, next.revision],
    )
    .map_err(|_| Error::Store)?;
    tx.commit().map_err(|_| Error::Store)?;
    Ok(next)
}
pub(crate) fn read_live(path: &Path, name: &str, rev: &str) -> Result<Option<LiveScope>, Error> {
    let conn = connect(path)?;
    // Distinguish an off switch (NULL) from a stale or unreadable document.
    let raw: Option<String> = conn
        .query_row(
            "SELECT l.binding FROM vault_rule_docs d LEFT JOIN vault_live_scopes l
           ON l.name=d.name AND l.revision=d.revision WHERE d.name=? AND d.revision=?",
            params![name, rev],
            |row| row.get(0),
        )
        .optional()
        .map_err(|_| Error::Store)?
        .ok_or(Error::Stale)?;
    raw.map(|s| serde_json::from_str(&s).map_err(|_| Error::Store))
        .transpose()
}
pub(crate) fn set_live(
    path: &Path,
    name: &str,
    expected: &str,
    scope: Option<&LiveScope>,
) -> Result<Policy, Error> {
    let mut conn = connect(path)?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| Error::Store)?;
    let mut doc = read_or_init(&tx, name)?;
    if doc.revision != expected {
        return Err(Error::Stale);
    }
    if scope.is_some()
        && tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM vault_https_scopes WHERE name=? AND revision=?)",
                params![name, expected],
                |r| r.get::<_, bool>(0),
            )
            .map_err(|_| Error::Store)?
    {
        return Err(Error::Stale);
    }
    if scope.is_some() && doc.rules.is_empty() {
        return Err(Error::Rules);
    }
    doc.revision = Uuid::new_v4().to_string();
    tx.execute(
        "UPDATE vault_rule_docs SET revision=? WHERE name=?",
        params![doc.revision, name],
    )
    .map_err(|_| Error::Store)?;
    tx.execute("DELETE FROM vault_live_scopes WHERE name=?", [name])
        .map_err(|_| Error::Store)?;
    tx.execute("DELETE FROM vault_https_scopes WHERE name=?", [name])
        .map_err(|_| Error::Store)?;
    if let Some(s) = scope {
        tx.execute(
            "INSERT INTO vault_live_scopes VALUES(?,?,?)",
            params![
                name,
                doc.revision,
                serde_json::to_string(s).map_err(|_| Error::Store)?
            ],
        )
        .map_err(|_| Error::Store)?;
    }
    record(
        &tx,
        name,
        &doc.revision,
        if scope.is_some() {
            "live_enabled"
        } else {
            "live_disabled"
        },
        scope.map(|s| s.provider.id()),
    )?;
    tx.commit().map_err(|_| Error::Store)?;
    Ok(doc)
}
/// This transaction is the linearization point of a single scoped use, not a grant
/// remembered for later requests. Call inside the Vault generation lock.
pub(crate) fn commit_live(
    path: &Path,
    name: &str,
    rev: &str,
    scope: &LiveScope,
    gate: &LiveControl,
    event: &'static str,
) -> Result<(), Error> {
    let mut conn = connect(path)?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| Error::Store)?;
    // Check the same revision inside the dispatch transaction: even a pause
    // followed by a resume invalidates a classifier verdict already in flight.
    if !gate.enabled || control(&tx)? != *gate {
        return Err(Error::Stale);
    }
    let raw:Option<String>=tx.query_row("SELECT l.binding FROM vault_live_scopes l JOIN vault_rule_docs d ON d.name=l.name AND d.revision=l.revision WHERE l.name=? AND d.revision=?", params![name,rev], |r|r.get(0)).optional().map_err(|_|Error::Store)?;
    if raw
        .as_deref()
        .and_then(|s| serde_json::from_str::<LiveScope>(s).ok())
        .as_ref()
        != Some(scope)
    {
        return Err(Error::Stale);
    }
    record(&tx, name, rev, event, Some(scope.provider.id()))?;
    tx.commit().map_err(|_| Error::Store)
}

fn https_scope(conn: &Connection, name: &str, rev: &str) -> Result<Option<HttpsScope>, Error> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT l.binding FROM vault_rule_docs d LEFT JOIN vault_https_scopes l
         ON l.name=d.name AND l.revision=d.revision WHERE d.name=? AND d.revision=?",
            params![name, rev],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| Error::Store)?
        .ok_or(Error::Stale)?;
    raw.map(|s| serde_json::from_str(&s).map_err(|_| Error::Store))
        .transpose()
}

pub(crate) fn read_https(path: &Path, name: &str, rev: &str) -> Result<Option<HttpsScope>, Error> {
    https_scope(&connect(path)?, name, rev)
}

pub(crate) fn commit_https(
    path: &Path,
    name: &str,
    rev: &str,
    scope: &HttpsScope,
    gate: &LiveControl,
) -> Result<(), Error> {
    let mut conn = connect(path)?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| Error::Store)?;
    if !gate.enabled
        || control(&tx)? != *gate
        || https_scope(&tx, name, rev)?.as_ref() != Some(scope)
    {
        return Err(Error::Stale);
    }
    record(
        &tx,
        name,
        rev,
        "https_dispatched",
        Some(scope.provider.id()),
    )?;
    tx.commit().map_err(|_| Error::Store)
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
    fn global_pause_survives_reopen_and_preserves_each_scope() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rules.db");
        let scope = LiveScope {
            agent: "reviewer".into(),
            agent_instance: "fixture".into(),
            repository: "example/repo".into(),
            provider: LiveProvider::Google,
        };
        let on = live_control(&path).unwrap();
        let other = dir.path().join("other-daemon.db");
        assert_ne!(live_control(&other).unwrap(), on);
        assert!(matches!(
            set_live_control(&other, &on.revision, false),
            Err(Error::Stale)
        ));
        let docs = ["A:g1", "B:g2"].map(|name| {
            let initial = read(&path, name).unwrap();
            let doc = write(
                &path,
                name,
                &initial.revision,
                vec!["Repository status only.".into()],
            )
            .unwrap();
            (
                name,
                set_live(&path, name, &doc.revision, Some(&scope)).unwrap(),
            )
        });
        let off = set_live_control(&path, &on.revision, false).unwrap();
        assert_eq!(live_control(&path).unwrap(), off);
        for (name, doc) in &docs {
            assert_eq!(read(&path, name).unwrap(), *doc);
            assert_eq!(
                read_live(&path, name, &doc.revision).unwrap().as_ref(),
                Some(&scope)
            );
            assert!(matches!(
                commit_live(&path, name, &doc.revision, &scope, &on, "live_scoped_read"),
                Err(Error::Stale)
            ));
        }
        let resumed = set_live_control(&path, &off.revision, true).unwrap();
        for (name, doc) in &docs {
            assert!(matches!(
                commit_live(&path, name, &doc.revision, &scope, &on, "live_scoped_read"),
                Err(Error::Stale)
            ));
            commit_live(
                &path,
                name,
                &doc.revision,
                &scope,
                &resumed,
                "live_scoped_read",
            )
            .unwrap();
        }
    }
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
