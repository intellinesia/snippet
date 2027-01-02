use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use rusqlite::{Connection, OpenFlags};

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("sqlite: {0}")]
    Sqlite(#[source] rusqlite::Error),
    #[error(
        "Task {0} requires a human verdict. Show the report to its requester; use the task’s review controls to approve, request changes, or waive review."
    )]
    HumanReviewRequired(String),
    #[error("database path has no parent: {0}")]
    NoParent(PathBuf),
    #[error("database lock poisoned")]
    LockPoisoned,
    #[error("handoff record is malformed: {0}")]
    HandoffDecode(String),
    #[error("task {id} was already terminal ({status}); refusing to overwrite its result")]
    AlreadyTerminal { id: String, status: String },
    #[error(
        "Session {session} already has unfinished task {task_id} ({status}). For the same outcome, ask its creating desk to extend that checklist. Otherwise choose another session or wait until this task finishes."
    )]
    SessionAssigned {
        session: String,
        task_id: String,
        status: String,
    },
    #[error("task {id} is {status}; finished work cannot be retried")]
    NotRetryable { id: String, status: String },
    #[error(
        "task {id} is still being worked in session {session}; message it, or wait for it to stop"
    )]
    WorkerBusy { id: String, session: String },
    #[error("task {id} is {status}; only a done task can be revised")]
    NotRevisable { id: String, status: String },
    #[error("task {id} cannot be moved to {status} by hand; only a dispatch starts work")]
    InvalidTransition { id: String, status: String },
    #[error("{from} blocking {to} would make a dependency cycle")]
    DependencyCycle { from: String, to: String },
    #[error("task status must be terminal, got {0}")]
    NotTerminal(String),
    #[error("could not encode session state: {0}")]
    ScalarEncode(String),
    #[error(
        "task {task_id} ledger is at version {actual}, not {expected}; read it again and resend your patch"
    )]
    StaleTaskState {
        task_id: String,
        expected: u64,
        actual: u64,
    },
    #[error("{0}")]
    ChecklistConflict(String),
    #[error("stored record is malformed: {0}")]
    AppDecode(String),
    #[error("{0}")]
    InvalidInput(String),
    #[error("{}", .0.message)]
    Refused(Box<crate::tools::ActionableError>),
}

impl From<rusqlite::Error> for StoreError {
    /// A refusal raised inside a SQLite closure comes out as itself.
    fn from(error: rusqlite::Error) -> Self {
        match error {
            rusqlite::Error::ToSqlConversionFailure(inner) => match inner.downcast() {
                Ok(refusal) => Self::Refused(refusal),
                Err(inner) => Self::Sqlite(rusqlite::Error::ToSqlConversionFailure(inner)),
            },
            other => Self::Sqlite(other),
        }
    }
}

/// Canonical location of the snippet database.
///
/// Top-level on purpose: this is the general-purpose store for the whole device
/// (coordination, sessions, conversations), not a file belonging to any one
/// subsystem. It used to live under `lead/` only because the
/// coordination plane grew out of that store.
///
/// Under `cfg(test)` this resolves to a per-process temp path instead. `cargo
/// test` runs with the developer's real `HOME`, so the production path here made
/// the suite open, MIGRATE and mutate the live database — observed directly: a
/// test run rewrote session rows and merged a duplicate in the real store. Every
/// caller (`store_for_sessions`, `AppStore`, each `ToolContext`) funnels through
/// this one function, so redirecting it here is what makes the suite hermetic.
pub fn default_db_path() -> PathBuf {
    #[cfg(test)]
    {
        crate::test_dirs::root().join("snippet.db")
    }
    #[cfg(not(test))]
    {
        crate::config::snippet_home().join("snippet.db")
    }
}

fn cached_stores() -> &'static Mutex<HashMap<PathBuf, Store>> {
    static CACHE: OnceLock<Mutex<HashMap<PathBuf, Store>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Shared SQLite connection for the local snippet store.
/// Mutations must be short and must never perform external work while locked.
#[derive(Clone)]
pub struct Store {
    connection: Arc<Mutex<Connection>>,
    read_connection: Arc<Mutex<Connection>>,
    path: Option<PathBuf>,
}

impl Store {
    pub fn open_cached(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = path.as_ref().to_path_buf();
        // Held while opening, so two first callers never migrate the same file at once.
        let mut cache = cached_stores()
            .lock()
            .map_err(|_| StoreError::LockPoisoned)?;
        if let Some(store) = cache.get(&path) {
            return Ok(store.clone());
        }
        let opened = Self::open(&path)?;
        Ok(cache.entry(path).or_insert(opened).clone())
    }

    #[cfg(test)]
    pub(crate) fn forget_cached(path: &Path) {
        cached_stores().lock().unwrap().remove(path);
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                StoreError::Sqlite(rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
            })?;
        } else {
            return Err(StoreError::NoParent(path.to_path_buf()));
        }
        let connection = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_FULL_MUTEX,
        )?;
        configure(&connection)?;
        migrate(&connection)?;
        let read_connection = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_FULL_MUTEX,
        )?;
        configure_reader(&read_connection)?;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            read_connection: Arc::new(Mutex::new(read_connection)),
            path: Some(path.to_path_buf()),
        })
    }

    pub fn open_in_memory() -> Result<Self, StoreError> {
        let connection = Connection::open_in_memory()?;
        configure(&connection)?;
        migrate(&connection)?;
        let connection = Arc::new(Mutex::new(connection));
        Ok(Self {
            read_connection: connection.clone(),
            connection,
            path: None,
        })
    }

    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    pub fn with_connection<T>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T, rusqlite::Error>,
    ) -> Result<T, StoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| StoreError::LockPoisoned)?;
        Ok(f(&connection)?)
    }

    /// Connection access for mutations whose validation failure is a domain
    /// error rather than SQLite's. Keep the critical section short, exactly as
    /// with `with_connection`.
    pub(crate) fn with_connection_store<T>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| StoreError::LockPoisoned)?;
        f(&connection)
    }

    pub fn with_read_connection<T>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T, rusqlite::Error>,
    ) -> Result<T, StoreError> {
        let connection = self
            .read_connection
            .lock()
            .map_err(|_| StoreError::LockPoisoned)?;
        Ok(f(&connection)?)
    }

    pub fn write<T>(&self, f: impl FnOnce(&Connection) -> Result<T, rusqlite::Error>) {
        if let Err(e) = self.with_connection(f) {
            eprintln!("[store] write failed: {e}");
        }
    }
}

fn configure_reader(connection: &Connection) -> Result<(), rusqlite::Error> {
    connection.execute_batch(
        "PRAGMA busy_timeout = 5000;
         PRAGMA query_only = ON;",
    )
}

fn configure(connection: &Connection) -> Result<(), rusqlite::Error> {
    connection.execute_batch(
        "PRAGMA foreign_keys = ON;
         PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA busy_timeout = 5000;
         PRAGMA recursive_triggers = ON;",
    )
}

/// Bring the database up to date: each domain ensures its own tables.
///
/// The store owns the CONNECTION, not the schema. Coordination and conversations
/// each declare their own DDL next to the code that uses it, so a table's shape
/// lives with its domain instead of accumulating here — which is how this file
/// came to look like the coordination plane owned the whole database.
///
/// Order matters only in that `agents` must exist before anything referencing it;
/// the domains are otherwise independent.
fn migrate(connection: &Connection) -> Result<(), rusqlite::Error> {
    retire_dead_schema(connection)?;
    add_missing_columns(connection)?;
    create_schema(connection)?;
    fold_wakes(connection)?;
    fold_leases(connection)?;
    fold_desk_fallbacks(connection)?;
    crate::coordination::unread::backfill(connection)?;
    crate::coordination::timers::install(connection)
}

/// Keep settled keys too so re-persisting a stop cannot replay it.
fn fold_desk_fallbacks(connection: &Connection) -> Result<(), rusqlite::Error> {
    if table_columns(connection, "desk_fallbacks")?.is_empty() {
        return Ok(());
    }
    connection.execute_batch(
        "BEGIN;
         INSERT INTO due_rows (key, kind, owner, subject, due_at, payload_json, created_at, done_at)
         SELECT key, 'desk_fallback', desk, session_id, due_at,
                json_object('what', what, 'event_index', event_index, 'body', body,
                            'extra', json(CASE WHEN json_valid(extra_json) THEN extra_json ELSE '{}' END)),
                created_at, done_at
         FROM desk_fallbacks;
         DROP TABLE desk_fallbacks;
         COMMIT;",
    )
}

/// Moves each seat's latest fencing token from `session_leases` onto its roster
/// row, then mints one for any active seat the old table never caught up with.
fn fold_leases(connection: &Connection) -> Result<(), rusqlite::Error> {
    if table_columns(connection, "session_leases")?.is_empty() {
        return Ok(());
    }
    connection.execute_batch(
        "BEGIN;
         UPDATE task_agents SET
           lease_token = (SELECT l.fencing_token FROM session_leases l
                          WHERE l.task_id = task_agents.task_id AND l.agent_id = task_agents.agent_id
                          ORDER BY l.fencing_token DESC LIMIT 1),
           lease_at = (SELECT l.acquired_at FROM session_leases l
                       WHERE l.task_id = task_agents.task_id AND l.agent_id = task_agents.agent_id
                       ORDER BY l.fencing_token DESC LIMIT 1)
         WHERE lease_token IS NULL;
         UPDATE task_agents SET
           lease_token = (SELECT COALESCE(MAX(l.fencing_token), 0) + 1 FROM session_leases l
                          WHERE l.session_id = (SELECT session_id FROM tasks WHERE id = task_agents.task_id)),
           lease_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
         WHERE status = 'active' AND removed_at IS NULL
           AND NOT EXISTS (SELECT 1 FROM session_leases l
                           WHERE l.task_id = task_agents.task_id AND l.agent_id = task_agents.agent_id
                             AND l.released_at IS NULL);
         DROP TABLE session_leases;
         COMMIT;",
    )
}

/// Moves pending rows from the pre-fold one-shot and recurring wake tables into `wakes`.
fn fold_wakes(connection: &Connection) -> Result<(), rusqlite::Error> {
    let exists = |table: &str| table_columns(connection, table).map(|c| !c.is_empty());
    if exists("recurring_jobs")? {
        connection.execute_batch(
            "BEGIN;
             INSERT OR IGNORE INTO wakes
               (id, kind, session_id, owner, title, prompt, plan_path, schedule_json, delivery,
                enabled, next_run_at, last_run_at, last_error, queued, created_at, updated_at,
                wake_json, last_result, report_group)
             SELECT id, 'every', session_id, json_extract(wake_json, '$.owner'), title, prompt,
                    plan_path, schedule_json, delivery, enabled, next_run_at, last_run_at,
                    last_error, queued, created_at, updated_at, wake_json, last_result, report_group
             FROM recurring_jobs;
             DROP TABLE recurring_jobs;
             COMMIT;",
        )?;
    }
    if exists("session_followups")? {
        connection.execute_batch(
            "BEGIN;
             INSERT OR IGNORE INTO wakes
               (id, kind, session_id, owner, prompt, next_run_at, created_at, updated_at)
             SELECT id, 'once', session_id, owner, note,
                    CAST(strftime('%s', due_at) AS INTEGER),
                    CAST(strftime('%s', created_at) AS INTEGER),
                    CAST(strftime('%s', created_at) AS INTEGER)
             FROM session_followups WHERE delivered_at IS NULL;
             DROP TABLE session_followups;
             COMMIT;",
        )?;
    }
    Ok(())
}

fn retire_dead_schema(connection: &Connection) -> Result<(), rusqlite::Error> {
    connection.execute_batch(
        "DROP TABLE IF EXISTS outbox;
         DROP TABLE IF EXISTS lane_offers;
         DROP TABLE IF EXISTS managed_sessions;
         DROP TABLE IF EXISTS slot_claims;
         DROP TABLE IF EXISTS goals;
         DROP TABLE IF EXISTS agent_shapes;
         DROP TABLE IF EXISTS group_snoozes;
         DROP TABLE IF EXISTS tool_intents;
         DROP TABLE IF EXISTS agent_watch_events;
         DROP TABLE IF EXISTS agent_watches;
         DROP INDEX IF EXISTS tasks_goal;",
    )?;
    let tasks = table_columns(connection, "tasks")?;
    for column in [
        "goal_id",
        "origin_thread",
        "origin_attention",
        "origin_attention_event",
    ] {
        if tasks.iter().any(|c| c.eq_ignore_ascii_case(column)) {
            connection.execute(&format!("ALTER TABLE tasks DROP COLUMN \"{column}\""), [])?;
        }
    }
    Ok(())
}

fn create_schema(connection: &Connection) -> Result<(), rusqlite::Error> {
    crate::coordination::schema::ensure(connection)?;
    crate::conversations::ensure_schema(connection)?;
    crate::app_schema::ensure(connection)?;
    // Written by builds that handed messages back for showing codes. Nothing reads it
    // now; it stays so those builds still run on this database.
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS message_checks (
             writer TEXT NOT NULL, chat TEXT NOT NULL, handed_back_at INTEGER,
             handed_back INTEGER NOT NULL DEFAULT 0, sent_anyway INTEGER NOT NULL DEFAULT 0,
             PRIMARY KEY(writer, chat)
         );",
    )?;
    crate::coordination::catch_up::ensure(connection)?;
    crate::history_archive::ensure_schema(connection)?;
    crate::usage_ledger::ensure_schema(connection)?;
    crate::reflection::ensure_schema(connection)?;
    crate::drain::ensure_schema(connection)?;
    Ok(())
}

/// Each table has one CREATE; a database from an older release gets the columns
/// added since, taken from a fresh copy of the schema, before any index needs them.
fn add_missing_columns(connection: &Connection) -> Result<(), rusqlite::Error> {
    let fresh = Connection::open_in_memory()?;
    create_schema(&fresh)?;
    let tables: Vec<String> = fresh
        .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND sql LIKE 'CREATE TABLE%'",
        )?
        .query_map([], |row| row.get(0))?
        .collect::<Result<_, _>>()?;
    for table in tables {
        let have = table_columns(connection, &table)?;
        if have.is_empty() {
            continue;
        }
        let mut want = fresh.prepare(&format!("PRAGMA table_info(\"{table}\")"))?;
        let want: Vec<(String, String, bool, Option<String>)> = want
            .query_map([], |row| {
                Ok((row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?))
            })?
            .collect::<Result<_, _>>()?;
        for (name, ty, not_null, default) in want {
            if have.iter().any(|c| c.eq_ignore_ascii_case(&name)) {
                continue;
            }
            let base = format!("ALTER TABLE \"{table}\" ADD COLUMN \"{name}\" {ty}");
            let full = match (&default, not_null) {
                (Some(d), true) => format!("{base} NOT NULL DEFAULT {d}"),
                (Some(d), false) => format!("{base} DEFAULT {d}"),
                (None, _) => base.clone(),
            };
            if connection.execute(&full, []).is_err() {
                connection.execute(&base, [])?;
            }
        }
    }
    Ok(())
}

fn table_columns(connection: &Connection, table: &str) -> Result<Vec<String>, rusqlite::Error> {
    connection
        .prepare(&format!("PRAGMA table_info(\"{table}\")"))?
        .query_map([], |row| row.get(1))?
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cached_open_reuses_connection() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("snippet.db");
        let first = Store::open_cached(&path).unwrap();
        let second = Store::open_cached(&path).unwrap();

        assert!(Arc::ptr_eq(&first.connection, &second.connection));
    }

    #[test]
    fn an_older_database_gains_new_columns() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("snippet.db");
        {
            let c = Connection::open(&path).unwrap();
            c.execute_batch(
                "CREATE TABLE tasks (id TEXT PRIMARY KEY, title TEXT NOT NULL);
                 INSERT INTO tasks (id, title) VALUES ('old', 'kept');
                 CREATE TABLE agent_board (id INTEGER PRIMARY KEY AUTOINCREMENT, agent_id TEXT NOT NULL);",
            )
            .unwrap();
        }
        let db = Store::open(&path).unwrap();
        db.with_connection(|c| {
            let tasks = table_columns(c, "tasks")?;
            assert!(tasks.iter().any(|n| n == "expected_minutes"));
            assert!(tasks.iter().any(|n| n == "work_plan_json"));
            assert!(
                table_columns(c, "agent_board")?
                    .iter()
                    .any(|n| n == "folder")
            );
            let title: String =
                c.query_row("SELECT title FROM tasks WHERE id = 'old'", [], |r| r.get(0))?;
            assert_eq!(title, "kept");
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn fallback_migration_preserves_due_time_claims_and_settled_keys() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        Connection::open(&path)
            .unwrap()
            .execute_batch(
                r#"
            CREATE TABLE desk_fallbacks(key TEXT PRIMARY KEY, desk, session_id, what, event_index,
                body, extra_json, created_at, due_at, done_at);
            INSERT INTO desk_fallbacks VALUES
                ('a','desk','s','approval',7,'ask','{"flag":true}','t0','t2',NULL),
                ('b','desk','s','question',8,'done','{}','t0','t1','t1');
        "#,
            )
            .unwrap();
        let db = Store::open(&path).unwrap();
        let kind = crate::coordination::desk_fallbacks::KIND;
        assert!(db.claim_due(kind, "t1", 20).unwrap().is_empty());
        let mut due = db.due_desk_fallbacks("t2", 20).unwrap();
        assert_eq!(due.len(), 1);
        let mut f = due.pop().unwrap();
        assert_eq!(f.event_index, 7);
        assert_eq!(f.extra["flag"], true);
        f.key = "b".into();
        db.schedule_desk_fallback(&f).unwrap();
        assert_eq!(db.claim_due(kind, "t2", 20).unwrap().len(), 1);
        assert!(db.claim_due(kind, "t2", 20).unwrap().is_empty());
        db.with_connection(|c| {
            assert!(table_columns(c, "desk_fallbacks")?.is_empty());
            c.execute_batch("UPDATE due_rows SET claimed_until = 0")
        })
        .unwrap();
        drop(db);
        let db = Store::open(&path).unwrap();
        assert_eq!(db.claim_due(kind, "t3", 20).unwrap()[0].key, "a");
    }

    #[test]
    fn migrating_sessions_leaves_came_back_fields_null() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("snippet.db");
        {
            let c = Connection::open(&path).unwrap();
            c.execute_batch(
                "CREATE TABLE sessions (
                    id TEXT PRIMARY KEY NOT NULL,
                    workspace_key TEXT NOT NULL,
                    workspace TEXT NOT NULL,
                    title TEXT,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                INSERT INTO sessions (id, workspace_key, workspace, title, status, created_at, updated_at)
                VALUES ('legacy-1', 'wk', '/tmp/w', 'old', 'idle', 't0', 't0');",
            )
            .unwrap();
        }
        let db = Store::open(&path).unwrap();
        let row = db.get_session_row("legacy-1").unwrap().unwrap();
        assert_eq!(row.user_seen_at, None);
        assert_eq!(row.finished_at, None);
        assert_eq!(row.result_summary, None);
        assert!(!crate::session::compute_came_back(
            &row.id,
            row.managed_by == "agent",
            &row.status,
            row.finished_at,
            row.user_seen_at
        ));
    }

    #[test]
    fn pending_wakes_survive_the_fold_into_one_table() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("snippet.db");
        {
            let c = Connection::open(&path).unwrap();
            c.execute_batch(
                r#"CREATE TABLE recurring_jobs (
                    id TEXT PRIMARY KEY NOT NULL, title TEXT NOT NULL, session_id TEXT NOT NULL,
                    prompt TEXT NOT NULL, plan_path TEXT, schedule_json TEXT NOT NULL,
                    delivery TEXT NOT NULL, enabled INTEGER NOT NULL, next_run_at INTEGER NOT NULL,
                    last_run_at INTEGER, last_error TEXT, queued INTEGER NOT NULL,
                    created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, wake_json TEXT,
                    last_result TEXT, report_group TEXT);
                INSERT INTO recurring_jobs VALUES ('job', 'Daily', 'inbox-hunter', 'post', '/p.md',
                    '{"kind":"daily","hour":21,"minute":0}', 'goal', 1, 1766005200, 1765918800,
                    NULL, 0, 1764000000, 1765918800, NULL, 'ok', NULL);
                INSERT INTO recurring_jobs VALUES ('owned', 'Owned', 'inbox-a', 'x', NULL,
                    '{"kind":"daily","hour":9,"minute":0}', 'goal', 1, 1766005200, NULL,
                    NULL, 0, 1764000000, 1764000000, '{"owner":"a"}', NULL, NULL);
                CREATE TABLE session_followups (
                    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, owner TEXT,
                    due_at TEXT NOT NULL, note TEXT NOT NULL, created_at TEXT NOT NULL,
                    delivered_at TEXT, error TEXT);
                INSERT INTO session_followups VALUES ('due', 'inbox-acra', 'acra',
                    '2026-12-17T18:54:23Z', 'check CI', '2026-12-16T10:00:00Z', NULL, NULL);
                INSERT INTO session_followups VALUES ('done', 'inbox-acra', 'acra',
                    '2026-12-01T00:00:00Z', 'old', '2026-11-30T00:00:00Z',
                    '2026-12-01T00:00:05Z', NULL);"#,
            )
            .unwrap();
        }
        let db = Store::open(&path).unwrap();
        let pending = db.pending_followups("inbox-acra").unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, "due");
        assert_eq!(pending[0].owner.as_deref(), Some("acra"));
        assert_eq!(pending[0].due_at, "2026-12-17T18:54:23Z");
        assert_eq!(pending[0].created_at, "2026-12-16T10:00:00Z");
        assert_eq!(pending[0].note, "check CI");
        assert!(db.get_followup("done").unwrap().is_none());
        let job = db.get_recurring_job("job").unwrap().unwrap();
        assert_eq!(job.next_run_at, 1766005200);
        assert_eq!(job.last_run_at, Some(1765918800));
        assert_eq!(job.plan_path.as_deref(), Some("/p.md"));
        assert_eq!(db.list_recurring_jobs().unwrap().len(), 2);
        db.with_connection(|c| {
            assert!(table_columns(c, "recurring_jobs")?.is_empty());
            assert!(table_columns(c, "session_followups")?.is_empty());
            let owner: Option<String> =
                c.query_row("SELECT owner FROM wakes WHERE id = 'owned'", [], |r| {
                    r.get(0)
                })?;
            assert_eq!(owner.as_deref(), Some("a"));
            Ok(())
        })
        .unwrap();
        drop(db);
        let reopened = Store::open(&path).unwrap();
        assert_eq!(reopened.pending_followups("inbox-acra").unwrap().len(), 1);
    }

    #[test]
    fn open_leases_survive_the_fold_into_the_roster() {
        use crate::coordination::Task;
        use crate::coordination::types::{Agent, AgentKind, AgentStatus};
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("snippet.db");
        let at = "2026-01-01T00:00:00Z";
        {
            let db = Store::open(&path).unwrap();
            for id in ["a", "b", "c"] {
                db.create_agent(&Agent {
                    id: id.into(),
                    display_name: id.into(),
                    handle: id.into(),
                    kind: AgentKind::Worker,
                    status: AgentStatus::Active,
                    capabilities: vec![],
                })
                .unwrap();
            }
            for id in ["t1", "t2"] {
                db.create_task(&Task::filed_by_human(
                    id.into(),
                    id.into(),
                    "d".into(),
                    if id == "t1" { "s" } else { "s2" }.into(),
                    0,
                    at.into(),
                ))
                .unwrap();
            }
            for (task, agent, status) in [
                ("t1", "a", "active"),
                ("t1", "b", "waiting"),
                ("t2", "c", "active"),
            ] {
                db.add_task_agent_full(task, agent, "implementer", None, "", status, at)
                    .unwrap();
            }
            db.with_connection(|c| {
                c.execute_batch(
                    // This fixture represents a pre-upgrade overlap. Both tickets
                    // originally shared a session and its fencing counter.
                    "UPDATE tasks SET session_id = 's' WHERE id = 't2';
                     UPDATE task_agents SET lease_token = NULL, lease_at = NULL;
                     CREATE TABLE session_leases (
                         lease_id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL,
                         session_id TEXT NOT NULL, agent_id TEXT NOT NULL,
                         fencing_token INTEGER NOT NULL, acquired_at TEXT NOT NULL,
                         released_at TEXT, release_reason TEXT);
                     INSERT INTO session_leases (task_id, session_id, agent_id, fencing_token, acquired_at, released_at, release_reason)
                     VALUES ('t1', 's', 'b', 3, '2025-12-01T00:00:00Z', '2025-12-02T00:00:00Z', 'transferred'),
                            ('t1', 's', 'a', 7, '2025-12-02T00:00:00Z', NULL, NULL);",
                )
            })
            .unwrap();
        }
        let db = Store::open(&path).unwrap();
        let lease = db.lease_of("t1").unwrap().unwrap();
        assert_eq!((lease.agent_id.as_str(), lease.fencing_token), ("a", 7));
        assert_eq!(lease.acquired_at, "2025-12-02T00:00:00Z");
        let minted = db.lease_of("t2").unwrap().unwrap();
        assert_eq!((minted.agent_id.as_str(), minted.fencing_token), ("c", 8));
        db.with_connection(|c| {
            assert!(table_columns(c, "session_leases")?.is_empty());
            Ok(())
        })
        .unwrap();
        db.transfer_task_session_lease("t1", "a", "b").unwrap();
        let moved = db.lease_of("t1").unwrap().unwrap();
        assert_eq!((moved.agent_id.as_str(), moved.fencing_token), ("b", 9));
        assert!(!db.lease_token_is_current("t1", 7).unwrap());
    }

    #[test]
    fn initializes_schema() {
        let db = Store::open_in_memory().unwrap();
        db.with_connection(|connection| {
            let foreign_keys: i64 =
                connection.query_row("PRAGMA foreign_keys", [], |row| row.get(0))?;
            assert_eq!(foreign_keys, 1);
            Ok(())
        })
        .unwrap();
    }
}
