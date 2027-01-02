//! Durable conversations in the shared store.
//!
//! A conversation used to be one gzip'd MessagePack blob rewritten in full on
//! every step — so each persist re-serialized and recompressed the entire
//! transcript, and the cost grew with the history. Here a transcript is
//! **append-only rows**: adding a turn inserts one row, and nothing reads or
//! rewrites the messages it did not touch.
//!
//! The session's scalar state (status, goal, counters, lanes, checkpoints) is
//! kept as one JSON column on the `sessions` row. Those fields are small and
//! genuinely mutate together; splitting them into columns would add schema
//! churn for no read that needs it.

use rusqlite::{OptionalExtension, params};

use crate::harness::HarnessEvent;
use crate::llm::HarnessMessage;
use crate::store::{Store, StoreError};

static SESSION_CHANGES: std::sync::OnceLock<tokio::sync::watch::Sender<()>> =
    std::sync::OnceLock::new();

fn session_changes_tx() -> &'static tokio::sync::watch::Sender<()> {
    SESSION_CHANGES.get_or_init(|| tokio::sync::watch::channel(()).0)
}

/// Wakes `/attach` pushers when a write could change `conversation_fingerprint`.
pub fn session_changes() -> tokio::sync::watch::Receiver<()> {
    session_changes_tx().subscribe()
}

pub fn signal_session_change() {
    session_changes_tx().send_replace(());
}

struct SessionChangeSignal;

impl Drop for SessionChangeSignal {
    fn drop(&mut self) {
        signal_session_change();
    }
}

/// Schema for durable conversations.
///
/// The DDL lives with the data it describes. [`crate::store`] owns the
/// connection and calls each domain's `ensure`; keeping the session tables here
/// is what stops the store from reading like the coordination plane's private
/// database, which is exactly how the naming drifted.
///
/// Every statement is `IF NOT EXISTS`.
pub fn ensure_schema(connection: &rusqlite::Connection) -> Result<(), rusqlite::Error> {
    connection.execute_batch(
        r#"CREATE TABLE IF NOT EXISTS sessions (
             id TEXT PRIMARY KEY NOT NULL,
             workspace_key TEXT NOT NULL,
             workspace TEXT NOT NULL,
             title TEXT,
             status TEXT NOT NULL,
             created_at TEXT NOT NULL,
             updated_at TEXT NOT NULL,
             tags_json TEXT NOT NULL DEFAULT '[]',
             -- The session's scalar state (status, goal, counters, lanes,
             -- checkpoints, queue), WITHOUT its two append-only logs. Those are
             -- rows here, so this column is small and its rewrite is cheap.
             state_json TEXT NOT NULL DEFAULT '{}',
             -- Last *user* activity, unix seconds. Drives the session list's
             -- order. Was a `.meta.json` sidecar, so a migrated session had no
             -- value and fell back to a file mtime that no longer exists.
             last_active INTEGER,
             -- Per-conversation model override (profile name). Was `.profile`.
             profile TEXT,
             -- RFC 3339 write stamp for that override. A pin older than a
             -- limit episode is background configuration, not a response to it.
             profile_set_at TEXT,
             -- 'lead' | 'standard'. Was `.role`.
             role TEXT NOT NULL DEFAULT 'standard',
             -- The agent working this session, if any. Was `.role`'s agent_id.
             agent_id TEXT,
             -- What kind of session this is: 'default' | 'conversation' |
             -- 'inbox' | 'lead'. This used to be parsed out of the
             -- id's suffix, which is the coupling opaque ids remove.
             kind TEXT NOT NULL DEFAULT 'conversation',
             -- Unix seconds when the session was settled (parked: not routed to,
             -- deleted 15 days later), or NULL while it is awake.
             settled_at INTEGER,
             -- Unix seconds the session last went to sleep; kept after it wakes.
             slept_at INTEGER,
             -- 1 opts the session out of AUTOMATIC settling (manual settle still works).
             keep_awake INTEGER NOT NULL DEFAULT 0,
             -- How the session resumes once its prompt cache lapses: ask|lean|full.
             resume_mode TEXT NOT NULL DEFAULT 'ask',
             -- JSON {files, added, removed} of the last turn that changed files, or NULL.
             last_changes TEXT,
             -- JSON {files, added, removed} summed over every turn since the session began.
             total_changes TEXT,
             -- Fresh token while the session is stopped idle; cleared by user input.
             stop_identity TEXT,
             -- Unix seconds when the user last viewed or sent input in this session.
             user_seen_at INTEGER,
             -- Unix seconds when a turn last ended with a result.
             finished_at INTEGER,
             -- First line of the done/idle result body, trimmed to 200 chars.
             result_summary TEXT,
             -- Queued hand-off JSON ({to_agent, note, by, at}) applied at turn end.
             pending_handoff TEXT,
             managed_by TEXT NOT NULL DEFAULT 'human',
             -- 1 when a desk started or already ran the session, 0 when a desk took over
             -- one the user started, NULL when never recorded.
             desk_started INTEGER
         );
         CREATE INDEX IF NOT EXISTS sessions_workspace
             ON sessions(workspace_key, updated_at DESC);

         -- One row per message. A transcript is APPENDED to, never rewritten:
         -- the previous single-blob state file re-serialized and recompressed the
         -- whole conversation on every step, so its cost grew with history.
         CREATE TABLE IF NOT EXISTS session_messages (
             session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
             ordinal INTEGER NOT NULL,
             role TEXT NOT NULL,
             payload_json TEXT NOT NULL,
             created_at TEXT NOT NULL,
             PRIMARY KEY (session_id, ordinal)
         );

         -- The display event log, append-only for the same reason as messages.
         CREATE TABLE IF NOT EXISTS session_events (
             session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
             ordinal INTEGER NOT NULL,
             payload_json TEXT NOT NULL,
             created_at TEXT NOT NULL,
             PRIMARY KEY (session_id, ordinal)
         );
         -- Per-kind reads (plan summaries on every session list) otherwise scan every payload.
         CREATE INDEX IF NOT EXISTS session_events_kind
             ON session_events(json_extract(payload_json, '$.kind'), session_id, ordinal);

         -- Every status change a session made, with why it left its old status.
         CREATE TABLE IF NOT EXISTS session_transitions (
             session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
             from_status TEXT NOT NULL,
             to_status TEXT NOT NULL,
             why_json TEXT,
             at TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS session_transitions_session
             ON session_transitions(session_id, at);

         -- Client request ids accepted by the daemon. Kept independently of a
         -- session row so pre-migration file sessions also get replay protection.
         CREATE TABLE IF NOT EXISTS request_nonces (
             session_id TEXT NOT NULL,
             nonce TEXT NOT NULL,
             accepted_at INTEGER NOT NULL,
             -- What a send with items held, so a changed retry is refused.
             fingerprint TEXT,
             -- 1 until the session has saved the message, so a crash cannot make its
             -- retry look like a repeat. `message_id` is its items until then.
             pending INTEGER NOT NULL DEFAULT 0,
             message_id TEXT,
             owner TEXT,
             PRIMARY KEY (session_id, nonce)
         );

         -- Items sent into a session or with a hand-off. A fork adds a place, and
         -- a message goes with its last place.
         CREATE TABLE IF NOT EXISTS item_messages (
             id TEXT PRIMARY KEY,
             meta TEXT NOT NULL,
             created_at TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS item_message_places (
             message_id TEXT NOT NULL REFERENCES item_messages(id) ON DELETE CASCADE,
             session_id TEXT NOT NULL,
             PRIMARY KEY (message_id, session_id)
         );
         CREATE INDEX IF NOT EXISTS item_message_places_session
             ON item_message_places(session_id);
         CREATE TABLE IF NOT EXISTS item_message_files (
             message_id TEXT NOT NULL REFERENCES item_messages(id) ON DELETE CASCADE,
             item_id TEXT NOT NULL,
             filename TEXT NOT NULL,
             PRIMARY KEY (message_id, item_id)
         );
         CREATE INDEX IF NOT EXISTS item_message_files_filename
             ON item_message_files(filename);"#,
    )?;
    connection.execute_batch(
        r#"CREATE TRIGGER IF NOT EXISTS session_stop_insert AFTER INSERT ON sessions
             WHEN NEW.status = 'idle'
             BEGIN UPDATE sessions SET stop_identity = lower(hex(randomblob(16))) WHERE id = NEW.id; END;
           CREATE TRIGGER IF NOT EXISTS session_stop_transition AFTER UPDATE OF status ON sessions
             WHEN OLD.status != NEW.status
             BEGIN UPDATE sessions SET stop_identity = CASE WHEN NEW.status = 'idle'
                 THEN lower(hex(randomblob(16))) ELSE NULL END WHERE id = NEW.id; END;
           CREATE TRIGGER IF NOT EXISTS session_stop_user_input AFTER INSERT ON session_messages
             WHEN NEW.role = 'user'
             BEGIN UPDATE sessions SET stop_identity = NULL WHERE id = NEW.session_id; END;"#,
    )?;
    Ok(())
}

/// A session id from its state path: the `.json` file suffix is dropped.
pub fn canonical_session_id(id: &str) -> String {
    id.strip_suffix(".json").unwrap_or(id).to_string()
}

/// A conversation's row: identity plus the scalar state, without its messages.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionRow {
    /// Durable session id (the state path relative to the workspaces root, so
    /// existing references keep resolving).
    pub id: String,
    /// Stable key of the workspace folder (see `config::workspace_key`).
    pub workspace_key: String,
    /// Absolute folder the session runs in.
    pub workspace: String,
    pub title: Option<String>,
    pub status: String,
    pub created_at: String,
    pub updated_at: String,
    /// Last *user* activity, unix seconds. Orders the session list. Was a
    /// `.meta.json` sidecar, so a session listing it from disk had to have that
    /// file; here the row is the only thing the list needs.
    pub last_active: Option<i64>,
    /// Per-conversation model override (profile name). Was `.profile`.
    pub profile: Option<String>,
    /// `lead` or `standard`. Was `.role`.
    pub role: String,
    /// The agent working this session. Was `.role`'s `agent_id`.
    pub agent_id: Option<String>,
    /// `default` | `conversation` | `inbox` | `lead`.
    pub kind: String,
    /// When the session was settled, unix seconds; `None` while awake.
    pub settled_at: Option<i64>,
    /// Opted out of automatic settling.
    pub keep_awake: bool,
    /// `ask` | `lean` | `full`: how the session resumes after its cache lapses.
    pub resume_mode: String,
    /// JSON totals of the last turn that changed files.
    pub last_changes: Option<String>,
    /// JSON lifetime totals over all turns that changed files.
    pub total_changes: Option<String>,
    /// Unix seconds when the user last saw or interacted with this session.
    pub user_seen_at: Option<i64>,
    /// Unix seconds when a turn last finished with a result.
    pub finished_at: Option<i64>,
    /// First line of the finished turn's result, trimmed to 200 chars.
    pub result_summary: Option<String>,
    /// Queued hand-off payload JSON while waiting for turn end / input resolution.
    pub pending_handoff: Option<String>,
    pub managed_by: String,
    /// A desk runs this session, but the user started it.
    pub taken_over: bool,
    /// Why the session is in `status`; none while running.
    pub why: Option<crate::harness::StatusWhy>,
}

/// Session metadata that used to live in sidecar files.
///
/// Bundled so the importer can carry all of it in one argument rather than
/// growing a parameter list, and so "no sidecars present" is a `Default` rather
/// than a pile of `None`s at every call site.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SessionExtras {
    /// Last *user* activity, unix seconds. Was `.meta.json`.
    pub last_active: Option<i64>,
    /// Model override (profile name). Was `.profile`.
    pub profile: Option<String>,
    /// `lead` or `standard`. Was `.role`.
    pub role: Option<String>,
    /// The agent working this session. Was `.role`'s `agent_id`.
    pub agent_id: Option<String>,
    pub managed_by: Option<String>,
}

/// A session's live approval/question request in raw form — what
/// [`Store::current_attention_request`] returns for origin-chat cards.
#[derive(Debug, Clone)]
pub struct AttentionRequest {
    /// `"{ordinal}:{created_at}"`, the same id `current_attention` reports.
    pub id: String,
    /// `approval_request` or `user_question` (the stored event kind).
    pub kind: String,
    /// The raw event payload: `tool_name`/`summary`/`index`/`total` for an
    /// approval, `questions` for a question.
    pub payload: serde_json::Value,
    /// `state_json.pending_question`, exactly as stored.
    pub pending_question: Option<serde_json::Value>,
    pub session_title: Option<String>,
}

/// A stored message, with its position so ordering survives a round trip.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredMessage {
    pub ordinal: i64,
    pub role: String,
    pub message: HarnessMessage,
    pub created_at: String,
}

/// The message-kind discriminator stored beside each payload.
///
/// Kept explicit rather than derived from the enum so the column can be indexed
/// and filtered in SQL without deserializing every payload.
fn role_of(message: &HarnessMessage) -> &'static str {
    match message {
        HarnessMessage::User { .. } => "user",
        HarnessMessage::Assistant { .. } => "assistant",
        HarnessMessage::ToolResult { .. } => "tool_result",
        HarnessMessage::Summary { .. } => "summary",
        HarnessMessage::System { .. } => "system",
    }
}

impl Store {
    /// Create a session with its initial transcript, in one transaction.
    ///
    /// The messages are written in the same transaction as the row so a session
    /// can never exist with a partially-written history.
    pub fn create_conversation(
        &self,
        session: &SessionRow,
        messages: &[HarnessMessage],
        tags_json: &str,
    ) -> Result<(), StoreError> {
        let _signal = SessionChangeSignal;
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "INSERT INTO sessions (id, workspace_key, workspace, title, status,
                    created_at, updated_at, tags_json)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                params![
                    session.id,
                    session.workspace_key,
                    session.workspace,
                    session.title,
                    session.status,
                    session.created_at,
                    session.updated_at,
                    tags_json,
                ],
            )?;
            for (ordinal, message) in messages.iter().enumerate() {
                insert_message(
                    &tx,
                    &session.id,
                    ordinal as i64,
                    message,
                    &session.updated_at,
                )?;
            }
            tx.commit()?;
            Ok(())
        })
    }

    /// Append messages to the end of a transcript.
    ///
    /// This is the hot path: one INSERT per message, no read of what is already
    /// stored. `ordinal` continues from the current maximum, computed inside the
    /// same transaction so two writers cannot collide on a position.
    pub fn append_conversation_messages(
        &self,
        session_id: &str,
        messages: &[HarnessMessage],
        now: &str,
    ) -> Result<Vec<i64>, StoreError> {
        self.append_messages_showing(session_id, messages, &[], now)
    }

    /// Append messages and receipt the held updates they show Lead, or neither.
    pub(crate) fn append_messages_showing(
        &self,
        session_id: &str,
        messages: &[HarnessMessage],
        shown: &[String],
        now: &str,
    ) -> Result<Vec<i64>, StoreError> {
        let _signal = SessionChangeSignal;
        if messages.is_empty() {
            return Ok(Vec::new());
        }
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let written = append_conversation_messages(&tx, session_id, messages, now)?;
            crate::coordination::lead_digest::receipt_shown(&tx, session_id, shown, now)?;
            tx.commit()?;
            Ok(written)
        })
    }

    /// Replace the transcript from `from_ordinal` onward.
    ///
    /// Compaction is the one legitimate rewrite: it folds a span of history into
    /// a summary. Scoping the delete to `>= from_ordinal` keeps everything
    /// before the cut byte-for-byte, instead of rewriting the whole table.
    pub fn replace_conversation_tail(
        &self,
        session_id: &str,
        from_ordinal: i64,
        messages: &[HarnessMessage],
        now: &str,
    ) -> Result<(), StoreError> {
        let _signal = SessionChangeSignal;
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "DELETE FROM session_messages WHERE session_id = ?1 AND ordinal >= ?2",
                params![session_id, from_ordinal],
            )?;
            for (offset, message) in messages.iter().enumerate() {
                insert_message(&tx, session_id, from_ordinal + offset as i64, message, now)?;
            }
            tx.execute(
                "UPDATE sessions SET updated_at = ?2 WHERE id = ?1",
                params![session_id, now],
            )?;
            tx.commit()?;
            Ok(())
        })
    }

    /// Load a session's row, without its messages.
    /// A session by its id — or by the path-shaped id it used to have.
    ///
    /// THE lookup. Every reader funnels here, so accepting both forms in one
    /// place is what lets an id captured before the rewrite (in a message
    /// payload, a client cache, a log) still resolve to its session instead of
    /// silently matching nothing.
    pub fn get_session_row(&self, id: &str) -> Result<Option<SessionRow>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {SESSION_COLUMNS} FROM sessions WHERE id = ?1"
            ))?;
            stmt.query_row(params![id], session_row_from).optional()
        })
    }

    /// Whether a session's transcript holds `needle` at or after `since`, optionally
    /// only in what the session itself asked for rather than what it was shown.
    pub fn session_mentions(
        &self,
        session_id: &str,
        since: &str,
        needle: &str,
        calls_only: bool,
    ) -> Result<bool, StoreError> {
        let encoded = serde_json::to_string(needle).unwrap_or_default();
        let encoded = encoded.trim_matches('"').to_string();
        let row = self.get_session_row(session_id)?;
        let id = row.map_or_else(|| session_id.to_string(), |row| row.id);
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM session_events
                 WHERE session_id = ?1 AND created_at >= ?2 AND instr(payload_json, ?3) > 0
                   AND (?4 = 0 OR payload_json LIKE '{\"kind\":\"tool_call\"%'))",
                params![id, since, encoded, calls_only],
                |row| row.get(0),
            )
        })
    }

    /// Load a session's transcript in order.
    pub fn load_conversation_messages(
        &self,
        session_id: &str,
    ) -> Result<Vec<HarnessMessage>, StoreError> {
        let rows = self.load_conversation_rows(session_id, None)?;
        Ok(rows.into_iter().map(|row| row.message).collect())
    }

    /// Load at most the newest `limit` messages, in transcript order.
    ///
    /// Selection happens in SQL (newest-first with a LIMIT, reversed after), so
    /// opening a long conversation does not read the history it is not showing.
    pub fn load_recent_conversation(
        &self,
        session_id: &str,
        limit: u32,
    ) -> Result<Vec<StoredMessage>, StoreError> {
        self.load_conversation_rows(session_id, Some(limit))
    }

    fn load_conversation_rows(
        &self,
        session_id: &str,
        limit: Option<u32>,
    ) -> Result<Vec<StoredMessage>, StoreError> {
        self.with_connection(|conn| {
            let mut rows: Vec<StoredMessage> = match limit {
                Some(limit) => {
                    let mut stmt = conn.prepare(
                        "SELECT ordinal, role, payload_json, created_at
                         FROM session_messages WHERE session_id = ?1
                         ORDER BY ordinal DESC LIMIT ?2",
                    )?;
                    let mapped = stmt.query_map(params![session_id, limit], message_row_from)?;
                    mapped.collect::<Result<Vec<_>, _>>()?
                }
                None => {
                    let mut stmt = conn.prepare(
                        "SELECT ordinal, role, payload_json, created_at
                         FROM session_messages WHERE session_id = ?1
                         ORDER BY ordinal",
                    )?;
                    let mapped = stmt.query_map(params![session_id], message_row_from)?;
                    mapped.collect::<Result<Vec<_>, _>>()?
                }
            };
            if limit.is_some() {
                // The LIMIT took the newest rows; restore transcript order.
                rows.reverse();
            }
            Ok(rows)
        })
    }

    /// How many messages a session holds, without reading any of them.
    pub fn conversation_message_count(&self, session_id: &str) -> Result<i64, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT COALESCE((SELECT ordinal + 1 FROM session_messages WHERE session_id = ?1 ORDER BY ordinal DESC LIMIT 1), 0)",
                params![session_id],
                |row| row.get(0),
            )
        })
    }

    /// Every session for a workspace, newest activity first — the session list.
    ///
    /// Reads only the `sessions` rows: the previous implementation had to open
    /// (and for older sessions, decompress) every transcript just to enumerate.
    pub fn list_conversations_for_workspace(
        &self,
        workspace_key: &str,
    ) -> Result<Vec<SessionRow>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {SESSION_COLUMNS} FROM sessions
                 WHERE workspace_key = ?1
                 ORDER BY updated_at DESC"
            ))?;
            let rows = stmt.query_map(params![workspace_key], session_row_from)?;
            rows.collect()
        })
    }

    /// Park a session that has no loop behind it, in place, without rewriting
    /// its transcript: the row-level twin of `harness::transition`.
    /// `only_from` and `idle_before` guard against a loop that came back.
    pub fn park_session_row(
        &self,
        id: &str,
        why: &crate::harness::StatusWhy,
        only_from: Option<&str>,
        idle_before: Option<i64>,
    ) -> Result<bool, StoreError> {
        let _signal = SessionChangeSignal;
        let to = crate::session::status_str(why.status());
        let why_json =
            serde_json::to_string(why).map_err(|e| StoreError::InvalidInput(e.to_string()))?;
        let at = chrono::Utc::now().to_rfc3339();
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let from: Option<String> = tx
                .query_row(
                    "SELECT status FROM sessions WHERE id = ?1
                       AND (?2 IS NULL OR status = ?2)
                       AND (?3 IS NULL OR COALESCE(last_active, 0) <= ?3)",
                    params![id, only_from, idle_before],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(from) = from else {
                return Ok(false);
            };
            tx.execute(
                "UPDATE sessions
                 SET status = ?2,
                     state_json = CASE WHEN json_valid(state_json)
                         THEN json_set(state_json, '$.status', ?2, '$.why', json(?3))
                         ELSE state_json END
                 WHERE id = ?1",
                params![id, to, why_json],
            )?;
            tx.execute(
                "INSERT INTO session_transitions (session_id, from_status, to_status, why_json, at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![id, from, to, why_json, at],
            )?;
            tx.commit()?;
            Ok(true)
        })
    }

    pub fn append_session_transitions(
        &self,
        id: &str,
        changes: &[crate::harness::StatusChange],
    ) -> Result<(), StoreError> {
        if changes.is_empty() {
            return Ok(());
        }
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            append_session_transitions(&tx, id, changes)?;
            tx.commit()?;
            Ok(())
        })
    }

    /// When the session last moved into `status`, from the recorded transitions.
    pub fn last_entered(&self, id: &str, status: &str) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT at FROM session_transitions WHERE session_id = ?1 AND to_status = ?2
                 ORDER BY rowid DESC LIMIT 1",
                params![id, status],
                |r| r.get(0),
            )
            .optional()
        })
    }

    /// `(from, to, why_json, at)`, oldest first.
    pub fn session_transitions(
        &self,
        id: &str,
        limit: usize,
    ) -> Result<Vec<SessionTransitionRow>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT from_status, to_status, why_json, at FROM session_transitions
                 WHERE session_id = ?1 ORDER BY rowid DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![id, limit as i64], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })?;
            let mut out: Vec<_> = rows.collect::<Result<_, _>>()?;
            out.reverse();
            Ok(out)
        })
    }

    /// Delete a session and its transcript.
    pub fn delete_conversation(&self, id: &str) -> Result<bool, StoreError> {
        let _signal = SessionChangeSignal;
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "DELETE FROM request_nonces WHERE session_id = ?1",
                params![id],
            )?;
            tx.execute(
                "DELETE FROM tool_modes WHERE scope = 'session' AND id = ?1",
                params![id],
            )?;
            tx.execute(
                "DELETE FROM session_progress WHERE session_id = ?1",
                params![id],
            )?;
            crate::items::drop_session(&tx, id)?;
            let deleted = tx.execute("DELETE FROM sessions WHERE id = ?1", params![id])? == 1;
            tx.commit()?;
            Ok(deleted)
        })
    }

    /// Every session in the store, newest first — the device-wide catalog.
    ///
    /// The catalog used to be a `read_dir` walk of the workspaces tree, which
    /// meant a session living only in the store was invisible to it. The store is
    /// the inventory now; the walk survives only for sessions not yet moved.
    pub fn list_all_sessions(&self) -> Result<Vec<SessionRow>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {SESSION_COLUMNS} FROM sessions
                 ORDER BY COALESCE(last_active, 0) DESC, updated_at DESC"
            ))?;
            let rows = stmt.query_map([], session_row_from)?;
            rows.collect()
        })
    }

    /// Record a session's last *user* activity.
    ///
    /// Separate from the scalar save because it is written on a different
    /// schedule: opening or attaching must NOT move it (the list would jump every
    /// time a chat was opened), so only a real user message calls this.
    pub fn set_session_last_active(&self, id: &str, last_active: i64) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE sessions SET last_active = ?2, settled_at = NULL WHERE id = ?1",
                params![id, last_active],
            )?;
            Ok(())
        })
    }

    /// Settle (`Some(at)`) or wake (`None`) a session. Returns whether a row changed.
    pub fn set_session_settled(
        &self,
        id: &str,
        settled_at: Option<i64>,
    ) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            let changed = conn.execute(
                "UPDATE sessions SET settled_at = ?2, slept_at = COALESCE(?2, slept_at)
                 WHERE id = ?1 AND settled_at IS NOT ?2",
                params![id, settled_at],
            )?;
            Ok(changed > 0)
        })
    }

    /// Record a turn that changed files: it becomes the session's last-turn totals and is added
    /// to its lifetime totals. Read-modify-write on the one store connection.
    pub fn record_turn_changes(
        &self,
        id: &str,
        files: u64,
        added: u64,
        removed: u64,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            let current: Option<String> = conn
                .query_row(
                    "SELECT total_changes FROM sessions WHERE id = ?1",
                    params![id],
                    |r| r.get(0),
                )
                .optional()?
                .flatten();
            let sum = |key: &str| {
                current
                    .as_deref()
                    .and_then(|j| serde_json::from_str::<serde_json::Value>(j).ok())
                    .and_then(|v| v.get(key).and_then(serde_json::Value::as_u64))
                    .unwrap_or(0)
            };
            let last = serde_json::json!({"files": files, "added": added, "removed": removed});
            let total = serde_json::json!({
                "files": sum("files") + files,
                "added": sum("added") + added,
                "removed": sum("removed") + removed,
            });
            conn.execute(
                "UPDATE sessions SET last_changes = ?2, total_changes = ?3 WHERE id = ?1",
                params![id, last.to_string(), total.to_string()],
            )?;
            Ok(())
        })
    }

    /// Replace a session's lifetime totals with a figure measured from its worktree.
    pub fn set_total_changes(
        &self,
        id: &str,
        total: &crate::session_stats::Changes,
    ) -> Result<(), StoreError> {
        let json = serde_json::to_string(total).unwrap_or_default();
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE sessions SET total_changes = ?2 WHERE id = ?1",
                params![id, json],
            )?;
            Ok(())
        })
    }

    /// Opt a session in or out of automatic settling. Returns whether it exists.
    pub fn set_session_keep_awake(&self, id: &str, on: bool) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            let changed = conn.execute(
                "UPDATE sessions SET keep_awake = ?2 WHERE id = ?1",
                params![id, on as i64],
            )?;
            Ok(changed > 0)
        })
    }

    /// Set how a session resumes after its prompt cache lapses. Returns whether
    /// it exists; an unknown mode is refused.
    pub fn set_session_resume_mode(&self, id: &str, mode: &str) -> Result<bool, StoreError> {
        if !matches!(mode, "ask" | "lean" | "full") {
            return Err(StoreError::InvalidInput(format!(
                "resume mode must be ask, lean or full, got {mode:?}"
            )));
        }
        self.with_connection(|conn| {
            let changed = conn.execute(
                "UPDATE sessions SET resume_mode = ?2 WHERE id = ?1",
                params![id, mode],
            )?;
            Ok(changed > 0)
        })
    }

    /// Ids of sessions settled strictly before `cutoff` (unix seconds).
    pub fn sessions_settled_before(&self, cutoff: i64) -> Result<Vec<String>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT id FROM sessions WHERE settled_at IS NOT NULL AND settled_at < ?1",
            )?;
            let rows = stmt.query_map(params![cutoff], |r| r.get::<_, String>(0))?;
            rows.collect()
        })
    }

    /// Set (or clear) a session's model override. Was the `.profile` sidecar.
    pub fn set_session_profile(&self, id: &str, profile: Option<&str>) -> Result<(), StoreError> {
        let value = profile.map(str::trim).filter(|p| !p.is_empty());
        let written = chrono::Utc::now().to_rfc3339();
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE sessions
                 SET profile = ?2,
                     profile_set_at = CASE
                         WHEN profile IS ?2 THEN profile_set_at
                         ELSE ?3
                     END
                 WHERE id = ?1",
                params![id, value, written],
            )?;
            Ok(())
        })
    }

    /// When the session's model override was last written, if this database knows.
    pub fn session_profile_set_at(&self, id: &str) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT profile_set_at FROM sessions WHERE id = ?1",
                params![id],
                |row| row.get(0),
            )
            .optional()
            .map(Option::flatten)
        })
    }

    /// Set a session's kind and the agent working it. Was the `.role` sidecar.
    pub fn set_session_role(
        &self,
        id: &str,
        role: &str,
        agent_id: Option<&str>,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE sessions SET role = ?2, agent_id = ?3 WHERE id = ?1",
                params![id, role, agent_id],
            )?;
            Ok(())
        })
    }

    pub fn set_session_managed_by(&self, id: &str, managed_by: &str) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            Ok(conn.execute(
                "UPDATE sessions SET managed_by = ?2,
                     desk_started = CASE WHEN 'agent' IN (?2, managed_by)
                         THEN COALESCE(desk_started, 1) ELSE desk_started END
                 WHERE id = ?1",
                params![id, managed_by],
            )? == 1)
        })
    }

    /// Hand a session to a desk without the user having asked for that, so it
    /// keeps alerting them unless a desk ran it before.
    pub fn take_over_session(&self, id: &str) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            Ok(conn.execute(
                "UPDATE sessions SET managed_by = 'agent',
                     desk_started = COALESCE(desk_started, managed_by = 'agent')
                 WHERE id = ?1",
                params![id],
            )? == 1)
        })
    }

    pub fn session_managed_by(&self, id: &str) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT managed_by FROM sessions WHERE id = ?1",
                params![id],
                |row| row.get(0),
            )
            .optional()
        })
    }

    pub fn set_session_user_seen(&self, id: &str, seen_at: i64) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            Ok(conn.execute(
                "UPDATE sessions SET user_seen_at = ?2 WHERE id = ?1",
                params![id, seen_at],
            )? == 1)
        })
    }

    pub fn set_session_finished(
        &self,
        id: &str,
        finished_at: i64,
        result_summary: Option<&str>,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE sessions SET finished_at = ?2, result_summary = ?3 WHERE id = ?1",
                params![id, finished_at, result_summary],
            )?;
            Ok(())
        })
    }

    pub fn set_pending_handoff(
        &self,
        id: &str,
        pending_json: Option<&str>,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE sessions SET pending_handoff = ?2 WHERE id = ?1",
                params![id, pending_json],
            )?;
            Ok(())
        })
    }

    /// Idle sessions with a hand-off still to apply: `(session, pending_json)`.
    /// Queue a hand-off, its transcript entry and its items together. `false` means
    /// the request id was already used, and nothing changed.
    pub(crate) fn queue_handoff(
        &self,
        session: &str,
        pending_json: &str,
        event: &HarnessEvent,
        claim: Option<(&str, &str)>,
        items: Option<(&str, &serde_json::Value)>,
    ) -> Result<bool, StoreError> {
        let _signal = SessionChangeSignal;
        let now = chrono::Utc::now();
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            if let Some((nonce, fingerprint)) = claim
                && !claim_nonce(&tx, session, nonce, now.timestamp(), Some(fingerprint))?
            {
                return Ok(false);
            }
            if let Some((id, meta)) = items {
                crate::items::record_message(&tx, id, session, meta)?;
            }
            tx.execute(
                "UPDATE sessions SET pending_handoff = ?2 WHERE id = ?1",
                params![session, pending_json],
            )?;
            let next: i64 = tx.query_row(
                "SELECT COALESCE(MAX(ordinal) + 1, 0) FROM session_events WHERE session_id = ?1",
                params![session],
                |row| row.get(0),
            )?;
            insert_event(&tx, session, next, event, &now.to_rfc3339())?;
            tx.commit()?;
            Ok(true)
        })
    }

    pub fn pending_handoffs(&self) -> Result<Vec<(String, String)>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT id, pending_handoff FROM sessions
                 WHERE pending_handoff IS NOT NULL
                   AND status NOT IN ('running', 'waiting_for_input')",
            )?;
            let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
            rows.collect()
        })
    }

    pub fn take_pending_handoff(&self, id: &str) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let current: Option<String> = tx
                .query_row(
                    "SELECT pending_handoff FROM sessions WHERE id = ?1",
                    params![id],
                    |row| row.get(0),
                )
                .optional()
                .map(Option::flatten)?;
            if current.is_some() {
                tx.execute(
                    "UPDATE sessions SET pending_handoff = NULL WHERE id = ?1",
                    params![id],
                )?;
            }
            tx.commit()?;
            Ok(current)
        })
    }

    /// Import a whole session — scalar state plus both logs — in one transaction.
    ///
    /// Unlike [`Self::create_conversation`] this takes the session's real scalar
    /// (counters, goal, checkpoints, lanes) and its event log, which is what a
    /// migration has and a new session does not. One transaction so an
    /// interrupted import leaves no half-written session behind: either the row
    /// and its full history are there or nothing is.
    ///
    /// Re-importing the same id replaces it, so a migration can be re-run safely
    /// after a failure without duplicating messages.
    pub fn import_session(
        &self,
        id: &str,
        workspace_key: &str,
        state: &crate::harness::HarnessState,
        extras: &SessionExtras,
    ) -> Result<(), StoreError> {
        let _signal = SessionChangeSignal;
        let scalar = crate::harness::scalar_json(state).map_err(StoreError::ScalarEncode)?;
        let status = crate::session::status_str(state.status);
        let role = extras
            .role
            .clone()
            .unwrap_or_else(|| "standard".to_string());
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "INSERT INTO sessions (id, workspace_key, workspace, title, status,
                    created_at, updated_at, tags_json, state_json,
                    last_active, profile, role, agent_id, managed_by)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,'[]',?8,?9,?10,?11,?12,?13)
                 ON CONFLICT(id) DO UPDATE SET
                    workspace_key = excluded.workspace_key,
                    workspace = excluded.workspace,
                    title = excluded.title,
                    status = excluded.status,
                    updated_at = excluded.updated_at,
                    state_json = excluded.state_json,
                    last_active = excluded.last_active,
                    profile = excluded.profile,
                    -- An imported sidecar pin has no reliable write time.
                    profile_set_at = NULL,
                    role = excluded.role,
                    agent_id = excluded.agent_id",
                params![
                    id,
                    workspace_key,
                    state.workspace,
                    state.title,
                    status,
                    state.created_at,
                    state.updated_at,
                    scalar,
                    extras.last_active,
                    extras.profile,
                    role,
                    extras.agent_id,
                    extras.managed_by.as_deref().unwrap_or("human"),
                ],
            )?;
            // Replace rather than append: an import states the whole truth, so a
            // re-run must not stack a second copy of every message.
            tx.execute(
                "DELETE FROM session_messages WHERE session_id = ?1",
                params![id],
            )?;
            tx.execute(
                "DELETE FROM session_events WHERE session_id = ?1",
                params![id],
            )?;
            for (ordinal, message) in state.messages.iter().enumerate() {
                insert_message(&tx, id, ordinal as i64, message, &state.updated_at)?;
            }
            for (ordinal, event) in state.events.iter().enumerate() {
                insert_event(&tx, id, ordinal as i64, event, &state.updated_at)?;
            }
            tx.commit()?;
            Ok(())
        })
    }
}

const SESSION_COLUMNS: &str = "id, workspace_key, workspace, title, status, created_at, \
     updated_at, last_active, profile, role, agent_id, kind, settled_at, keep_awake, resume_mode, last_changes, total_changes, \
     user_seen_at, finished_at, result_summary, pending_handoff, managed_by, \
     managed_by = 'agent' AND desk_started IS 0, \
     CASE WHEN json_valid(state_json) THEN json_extract(state_json, '$.why') END";

impl Store {
    /// Save a session's scalar state, creating the row on first write.
    ///
    /// Upsert rather than insert-or-fail: a session created before this store
    /// existed has no row, and the first persist must be able to establish one.
    /// `state_json` deliberately excludes the two append-only logs, so rewriting
    /// it on every persist stays cheap regardless of conversation length.
    #[allow(clippy::too_many_arguments)]
    pub fn save_session_scalar(
        &self,
        id: &str,
        workspace_key: &str,
        workspace: &str,
        title: Option<&str>,
        status: &str,
        scalar_json: &str,
        created_at: &str,
        now: &str,
    ) -> Result<(), StoreError> {
        let _signal = SessionChangeSignal;
        self.with_connection(|conn| {
            save_session_scalar(
                conn,
                id,
                workspace_key,
                workspace,
                title,
                status,
                scalar_json,
                created_at,
                now,
            )?;
            Ok(())
        })
    }

    /// The status the parent's lane records hold for `lane`, if they list it.
    pub fn session_lane_record_status(
        &self,
        parent: &str,
        lane: &str,
    ) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT json_extract(l.value, '$.status')
                 FROM sessions s, json_each(s.state_json, '$.lanes') l
                 WHERE s.id = ?1 AND json_extract(l.value, '$.id') = ?2",
                params![parent, lane],
                |row| row.get(0),
            )
            .optional()
        })
    }

    /// Set the row's status and the status held in its state JSON, nothing else.
    pub fn session_has_running_lanes(&self, id: &str) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT EXISTS (
                     SELECT 1 FROM sessions s, json_each(s.state_json, '$.lanes') l
                     WHERE s.id = ?1
                       AND json_extract(l.value, '$.status') = 'running')",
                params![id],
                |row| row.get(0),
            )
        })
    }

    pub fn session_has_watches(&self, id: &str) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT EXISTS (
                     SELECT 1 FROM sessions s, json_each(s.state_json, '$.watches') w
                     WHERE s.id = ?1)",
                params![id],
                |row| row.get(0),
            )
        })
    }

    pub fn current_stop_identity(&self, id: &str) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT stop_identity FROM sessions WHERE id = ?1 AND status = 'idle'",
                params![id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .map(Option::flatten)
        })
    }

    pub fn current_attention(&self, id: &str) -> Result<Option<serde_json::Value>, StoreError> {
        self.with_connection(|conn| {
            let request = conn.query_row(
                "SELECT e.ordinal, e.created_at, json_extract(e.payload_json, '$.kind'), e.payload_json
                 FROM sessions s JOIN session_events e ON e.session_id = s.id
                 WHERE s.id = ?1 AND s.status = 'waiting_for_input'
                   AND json_extract(e.payload_json, '$.kind') IN ('user_question', 'approval_request')
                   AND e.ordinal = (SELECT MAX(ordinal) FROM session_events
                       WHERE session_id = s.id AND json_extract(payload_json, '$.kind')
                           IN ('user_question', 'approval_request'))
                   AND ((json_extract(e.payload_json, '$.kind') = 'user_question'
                         AND json_extract(s.state_json, '$.pending_question') IS NOT NULL
                         AND json_extract(s.state_json, '$.pending_question') = json_extract(e.payload_json, '$.questions'))
                        OR (json_extract(e.payload_json, '$.kind') = 'approval_request'
                            AND json_extract(s.state_json, '$.pending_question') IS NULL))",
                params![id],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, String>(3)?)),
            ).optional()?;
            Ok(request.map(|(ordinal, created_at, kind, payload)| {
                let mut attention = serde_json::json!({
                    "type": if kind == "user_question" { "question" } else { "approval" },
                    "id": format!("{ordinal}:{created_at}")
                });
                let payload: serde_json::Value = serde_json::from_str(&payload).unwrap_or_default();
                attention_detail(&mut attention, &payload);
                approval_call_detail(conn, id, ordinal, &payload, &mut attention);
                attention
            }))
        })
    }

    /// The session's live approval/question request in raw form: the event
    /// payload (tool, summary, index/total for approvals; the question list
    /// for questions), the `pending_question` state value, and the session
    /// title — everything an origin-chat card needs. `id` matches the id
    /// [`Self::current_attention`] reports.
    pub fn current_attention_request(
        &self,
        id: &str,
    ) -> Result<Option<AttentionRequest>, StoreError> {
        self.with_connection(|conn| {
            let row = conn
                .query_row(
                    "SELECT e.ordinal, e.created_at, json_extract(e.payload_json, '$.kind'), e.payload_json,
                            json_extract(s.state_json, '$.pending_question'), s.title
                     FROM sessions s JOIN session_events e ON e.session_id = s.id
                     WHERE s.id = ?1 AND s.status = 'waiting_for_input'
                       AND json_extract(e.payload_json, '$.kind') IN ('user_question', 'approval_request')
                       AND e.ordinal = (SELECT MAX(ordinal) FROM session_events
                           WHERE session_id = s.id AND json_extract(payload_json, '$.kind')
                               IN ('user_question', 'approval_request'))
                       AND ((json_extract(e.payload_json, '$.kind') = 'user_question'
                             AND json_extract(s.state_json, '$.pending_question') IS NOT NULL
                             AND json_extract(s.state_json, '$.pending_question') = json_extract(e.payload_json, '$.questions'))
                            OR (json_extract(e.payload_json, '$.kind') = 'approval_request'
                                AND json_extract(s.state_json, '$.pending_question') IS NULL))",
                    params![id],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, String>(3)?,
                            row.get::<_, Option<String>>(4)?,
                            row.get::<_, Option<String>>(5)?,
                        ))
                    },
                )
                .optional()?;
            Ok(row.map(|(ordinal, created_at, kind, payload, pending, title)| {
                AttentionRequest {
                    id: format!("{ordinal}:{created_at}"),
                    kind,
                    payload: serde_json::from_str(&payload).unwrap_or_default(),
                    pending_question: pending.and_then(|raw| serde_json::from_str(&raw).ok()),
                    session_title: title,
                }
            }))
        })
    }

    /// `(ordinal, kind, payload_json)` for a session's event log at or after
    /// `from_ordinal`, in order — the raw rows card-outcome stamping reads.
    pub fn session_events_from(
        &self,
        session_id: &str,
        from_ordinal: i64,
    ) -> Result<Vec<(i64, String, String)>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT ordinal, COALESCE(json_extract(payload_json, '$.kind'), ''), payload_json
                 FROM session_events
                 WHERE session_id = ?1 AND ordinal >= ?2
                 ORDER BY ordinal",
            )?;
            let rows = stmt.query_map(params![session_id, from_ordinal], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?;
            rows.collect()
        })
    }

    /// Latest persisted event id (`"{ordinal}:{created_at}"`) and raw payload
    /// for `event_kind` (`"approval_request"` or `"user_question"`).
    pub fn latest_attention_request_meta(
        &self,
        session_id: &str,
        event_kind: &str,
    ) -> Result<Option<(String, serde_json::Value)>, StoreError> {
        self.with_connection(|conn| {
            let row = conn
                .query_row(
                    "SELECT ordinal, created_at, payload_json
                     FROM session_events
                     WHERE session_id = ?1 AND json_extract(payload_json, '$.kind') = ?2
                     ORDER BY ordinal DESC
                     LIMIT 1",
                    params![session_id, event_kind],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                        ))
                    },
                )
                .optional()?;
            Ok(row.map(|(ordinal, created_at, payload)| {
                (
                    format!("{ordinal}:{created_at}"),
                    serde_json::from_str(&payload).unwrap_or_default(),
                )
            }))
        })
    }

    /// Attach persisted `decision` payloads onto desk/group approval and
    /// question cards so restarted clients render them as decided.
    pub fn attach_desk_decisions(
        &self,
        events: &mut [crate::coordination::types::CoordinationEvent],
    ) {
        let mut sessions = std::collections::BTreeSet::new();
        for event in events.iter() {
            if let Some((session, request_id)) = desk_card_target(&event.payload)
                && !session.is_empty()
                && !request_id.is_empty()
            {
                sessions.insert(session);
            }
        }
        if sessions.is_empty() {
            return;
        }
        let Ok(decisions) = self.with_connection(|conn| {
            let mut map = std::collections::HashMap::new();
            let mut stmt = conn.prepare(
                "SELECT payload_json FROM session_events
                 WHERE session_id = ?1 AND json_extract(payload_json, '$.kind') = 'decision'
                 ORDER BY ordinal ASC",
            )?;
            for session_id in &sessions {
                let rows = stmt.query_map(params![session_id], |row| row.get::<_, String>(0))?;
                for raw in rows {
                    let raw = raw?;
                    let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
                        continue;
                    };
                    let Some(request_id) = val.get("request_id").and_then(|v| v.as_str()) else {
                        continue;
                    };
                    if !request_id.is_empty() {
                        map.insert((session_id.clone(), request_id.to_string()), val);
                    }
                }
            }
            Ok(map)
        }) else {
            return;
        };
        if decisions.is_empty() {
            return;
        }
        for event in events.iter_mut() {
            let Some((session, request_id)) = desk_card_target(&event.payload) else {
                continue;
            };
            if let Some(decision) = decisions.get(&(session, request_id))
                && let Some(obj) = event.payload.as_object_mut()
            {
                obj.insert("decision".to_string(), decision.clone());
            }
        }
    }

    /// The agent's last words this turn, for the notification when it stops.
    pub fn last_assistant_excerpt(&self, id: &str) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            let text = conn.query_row(
                "SELECT json_extract(payload_json, '$.text') FROM session_events
                 WHERE session_id = ?1 AND json_extract(payload_json, '$.kind') = 'assistant_text'
                   AND ordinal > COALESCE((SELECT MAX(ordinal) FROM session_events
                       WHERE session_id = ?1 AND json_extract(payload_json, '$.kind') IN ('user_input', 'steer')), -1)
                 ORDER BY ordinal DESC LIMIT 1",
                params![id],
                |row| row.get::<_, Option<String>>(0),
            ).optional().map(Option::flatten)?;
            Ok(text.map(|t| clip_keeping_lines(&crate::items::reply_words(&t), 700)).filter(|t| !t.is_empty()))
        })
    }

    /// Read a session's stored scalar state, if this store has the session.
    pub fn load_session_scalar(&self, id: &str) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT state_json FROM sessions WHERE id = ?1",
                params![id],
                |row| row.get(0),
            )
            .optional()
        })
    }

    /// Whether this store has a row for the session. Drives DB-vs-file selection on
    /// read, so a session that has not been migrated is still served from disk.
    pub fn has_conversation(&self, id: &str) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM sessions WHERE id = ?1",
                params![id],
                |row| row.get(0),
            )?;
            Ok(count > 0)
        })
    }
}

impl Store {
    /// Cheap change-detector: the row's `updated_at` plus the two log lengths.
    ///
    /// Lets a poller notice a change without loading the transcript. The attach
    /// stream needs this because it re-reads on a timer, and loading a long
    /// conversation just to discover nothing changed would defeat the point of
    /// moving it into the database.
    pub fn conversation_fingerprint(&self, id: &str) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            conn
                .query_row(
                    "SELECT s.updated_at,
                            COALESCE((SELECT ordinal + 1 FROM session_messages WHERE session_id = s.id ORDER BY ordinal DESC LIMIT 1), 0),
                            COALESCE((SELECT ordinal + 1 FROM session_events WHERE session_id = s.id ORDER BY ordinal DESC LIMIT 1), 0),
                            COALESCE(s.last_changes, ''),
                            COALESCE(s.total_changes, '')
                     FROM sessions s WHERE s.id = ?1",
                    params![id],
                    |row| {
                        let updated: String = row.get(0)?;
                        let messages: i64 = row.get(1)?;
                        let events: i64 = row.get(2)?;
                        let last_changes: String = row.get(3)?;
                        let total_changes: String = row.get(4)?;
                        Ok(format!("{updated}|{messages}|{events}|{last_changes}|{total_changes}"))
                    },
                )
                .optional()
        })
    }

    /// Replace a transcript wholesale.
    ///
    /// The escape hatch for the writers that genuinely rewrite history —
    /// compaction, checkpoint rewind, interrupt rollback. Scoped as delete-all +
    /// insert rather than a diff, because after one of those the two lists have
    /// little in common and diffing would cost more than rewriting.
    pub fn replace_conversation_messages(
        &self,
        session_id: &str,
        messages: &[HarnessMessage],
        now: &str,
    ) -> Result<(), StoreError> {
        self.replace_messages_showing(session_id, messages, &[], now)
    }

    pub(crate) fn replace_messages_showing(
        &self,
        session_id: &str,
        messages: &[HarnessMessage],
        shown: &[String],
        now: &str,
    ) -> Result<(), StoreError> {
        let _signal = SessionChangeSignal;
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            replace_conversation_messages(&tx, session_id, messages, now)?;
            crate::coordination::lead_digest::receipt_shown(&tx, session_id, shown, now)?;
            tx.commit()?;
            Ok(())
        })
    }

    /// Replace the event log wholesale. Same escape hatch as messages.
    pub fn replace_conversation_events(
        &self,
        session_id: &str,
        events: &[HarnessEvent],
        now: &str,
    ) -> Result<(), StoreError> {
        let _signal = SessionChangeSignal;
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            replace_conversation_events(&tx, session_id, events, now)?;
            tx.commit()?;
            Ok(())
        })
    }

    /// The fingerprint an accepted request was stored with; the outer `None` is a new request.
    pub fn request_nonce(
        &self,
        session_id: &str,
        nonce: &str,
    ) -> Result<Option<Option<String>>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT fingerprint FROM request_nonces WHERE session_id = ?1 AND nonce = ?2",
                params![session_id, nonce],
                |row| row.get(0),
            )
            .optional()
        })
    }

    /// Append events to the log, continuing from the current maximum ordinal.
    pub fn append_conversation_events(
        &self,
        session_id: &str,
        events: &[HarnessEvent],
        now: &str,
    ) -> Result<(), StoreError> {
        let _signal = SessionChangeSignal;
        if events.is_empty() {
            return Ok(());
        }
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            append_conversation_events(&tx, session_id, events, now)?;
            tx.commit()?;
            Ok(())
        })
    }

    /// Write time (unix ms) of each event ordinal in `[start, end)`; `None`
    /// where the row is missing or its stamp is not RFC 3339.
    pub fn event_times(
        &self,
        session_id: &str,
        start: usize,
        end: usize,
    ) -> Result<Vec<Option<i64>>, StoreError> {
        Ok(self
            .event_stamps(session_id, start, end)?
            .into_iter()
            .map(|at| stamp_millis(&at?))
            .collect())
    }

    /// Stored `created_at` of each event ordinal in `[start, end)`, verbatim:
    /// the second half of a request id.
    pub fn event_stamps(
        &self,
        session_id: &str,
        start: usize,
        end: usize,
    ) -> Result<Vec<Option<String>>, StoreError> {
        let mut out = vec![None; end.saturating_sub(start)];
        if out.is_empty() {
            return Ok(out);
        }
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT ordinal, created_at FROM session_events
                 WHERE session_id = ?1 AND ordinal >= ?2 AND ordinal < ?3",
            )?;
            let rows = stmt.query_map(params![session_id, start as i64, end as i64], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })?;
            for row in rows {
                let (ordinal, at) = row?;
                if let Some(slot) = out.get_mut((ordinal as usize).wrapping_sub(start)) {
                    *slot = Some(at);
                }
            }
            Ok(out)
        })
    }

    /// Load the full event log in order.
    pub fn load_conversation_events(
        &self,
        session_id: &str,
    ) -> Result<Vec<HarnessEvent>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT payload_json FROM session_events
                 WHERE session_id = ?1 ORDER BY ordinal",
            )?;
            let rows = stmt.query_map(params![session_id], |row| {
                let raw: String = row.get(0)?;
                serde_json::from_str(&raw).map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        0,
                        rusqlite::types::Type::Text,
                        Box::new(e),
                    )
                })
            })?;
            rows.collect()
        })
    }

    pub fn load_conversation_events_from(
        &self,
        session_id: &str,
        from: usize,
    ) -> Result<(Vec<HarnessEvent>, usize), StoreError> {
        self.with_connection(|conn| {
            let count: i64 = conn.query_row(
                "SELECT COALESCE((SELECT ordinal + 1 FROM session_events WHERE session_id = ?1 ORDER BY ordinal DESC LIMIT 1), 0)",
                params![session_id],
                |row| row.get(0),
            )?;
            let mut stmt = conn.prepare(
                "SELECT payload_json FROM session_events
                 WHERE session_id = ?1 ORDER BY ordinal LIMIT -1 OFFSET ?2",
            )?;
            let offset = i64::try_from(from).unwrap_or(i64::MAX);
            let rows = stmt.query_map(params![session_id, offset], |row| {
                let raw: String = row.get(0)?;
                serde_json::from_str(&raw).map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        0,
                        rusqlite::types::Type::Text,
                        Box::new(e),
                    )
                })
            })?;
            let events = rows.collect::<Result<Vec<HarnessEvent>, _>>()?;
            Ok((events, count as usize))
        })
    }

    pub fn load_conversation_event_page(
        &self,
        session_id: &str,
        before: Option<usize>,
        size: usize,
    ) -> Result<(Vec<HarnessEvent>, usize, usize), StoreError> {
        self.with_connection(|conn| {
            let count: i64 = conn.query_row(
                "SELECT COALESCE((SELECT ordinal + 1 FROM session_events WHERE session_id = ?1 ORDER BY ordinal DESC LIMIT 1), 0)",
                params![session_id],
                |row| row.get(0),
            )?;
            let count = count as usize;
            let end = before.unwrap_or(count).min(count);
            let start = end.saturating_sub(size);
            let mut stmt = conn.prepare(
                "SELECT payload_json FROM session_events
                 WHERE session_id = ?1 ORDER BY ordinal LIMIT ?2 OFFSET ?3",
            )?;
            let rows = stmt.query_map(params![session_id, (end - start) as i64, start as i64], |row| {
                let raw: String = row.get(0)?;
                serde_json::from_str(&raw).map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
                })
            })?;
            Ok((rows.collect::<Result<Vec<HarnessEvent>, _>>()?, start, end))
        })
    }

    /// Latest `PlanUpdated` summary per session without loading full transcripts.
    pub fn session_plans(&self) -> std::collections::HashMap<String, crate::session::SessionPlan> {
        #[derive(serde::Deserialize)]
        struct PlanPayload {
            #[serde(default)]
            steps: Vec<crate::harness::PlanStep>,
        }
        let mut by_session: std::collections::HashMap<
            String,
            Vec<(Vec<crate::harness::PlanStep>, Option<i64>)>,
        > = std::collections::HashMap::new();
        let _ = self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT session_id, payload_json, created_at
                 FROM session_events INDEXED BY session_events_kind
                 WHERE json_extract(payload_json, '$.kind') = 'plan_updated'
                 ORDER BY session_id, ordinal DESC",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let sid: String = row.get(0)?;
                let payload_raw: String = row.get(1)?;
                let created_at: String = row.get(2)?;
                let Ok(payload) = serde_json::from_str::<PlanPayload>(&payload_raw) else {
                    continue;
                };
                let ts = chrono::DateTime::parse_from_rfc3339(&created_at)
                    .ok()
                    .map(|dt| dt.timestamp());
                by_session.entry(sid).or_default().push((payload.steps, ts));
            }
            Ok(())
        });
        by_session
            .into_iter()
            .filter_map(|(sid, events)| {
                crate::session::compute_session_plan(&events).map(|p| (sid, p))
            })
            .collect()
    }

    /// Running delegated lanes per session (capped at 3 items; `running` holds full count).
    pub fn session_running_lanes(
        &self,
    ) -> std::collections::HashMap<String, crate::session::SessionLanes> {
        #[derive(serde::Deserialize)]
        struct LaneRow {
            id: String,
            title: String,
            #[serde(default)]
            status: crate::lanes::LaneStatus,
            #[serde(default)]
            agent: Option<String>,
            #[serde(default)]
            activity: Option<String>,
        }
        let mut out = std::collections::HashMap::new();
        let _ = self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT id, json_extract(state_json, '$.lanes')
                 FROM sessions
                 WHERE json_extract(state_json, '$.lanes') IS NOT NULL",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let sid: String = row.get(0)?;
                let raw: Option<String> = row.get(1)?;
                let Some(raw) = raw else { continue };
                let Ok(lanes) = serde_json::from_str::<Vec<LaneRow>>(&raw) else {
                    continue;
                };
                let running_lanes: Vec<LaneRow> = lanes
                    .into_iter()
                    .filter(|l| l.status == crate::lanes::LaneStatus::Running)
                    .collect();
                if running_lanes.is_empty() {
                    continue;
                }
                let running = running_lanes.len();
                let items = running_lanes
                    .into_iter()
                    .take(3)
                    .map(|l| crate::session::SessionLaneItem {
                        id: l.id,
                        title: l.title,
                        agent: l.agent.filter(|s| !s.trim().is_empty()),
                        activity: l.activity.filter(|s| !s.trim().is_empty()),
                    })
                    .collect();
                out.insert(sid, crate::session::SessionLanes { running, items });
            }
            Ok(())
        });
        out
    }

    /// Earliest pending `schedule_wake` unix timestamp per session.
    pub fn session_next_wakes(&self) -> std::collections::HashMap<String, i64> {
        let mut out: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
        let _ = self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT session_id, MIN(next_run_at) FROM wakes
                 WHERE kind = 'once' AND last_run_at IS NULL GROUP BY session_id",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                out.insert(row.get(0)?, row.get(1)?);
            }
            Ok(())
        });
        out
    }
}

pub(crate) fn stamp_millis(at: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(at)
        .ok()
        .map(|t| t.timestamp_millis())
}

pub(crate) fn claim_nonce(
    conn: &rusqlite::Connection,
    session_id: &str,
    nonce: &str,
    accepted_at: i64,
    fingerprint: Option<&str>,
) -> Result<bool, rusqlite::Error> {
    let inserted = conn.execute(
        "INSERT INTO request_nonces (session_id, nonce, accepted_at, fingerprint)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(session_id, nonce) DO NOTHING",
        params![session_id, nonce, accepted_at, fingerprint],
    )? == 1;
    if inserted {
        conn.execute(
            "DELETE FROM request_nonces
             WHERE session_id = ?1 AND pending = 0 AND nonce != ?2
               AND nonce NOT IN (
                   SELECT nonce FROM request_nonces
                   WHERE session_id = ?1 AND pending = 0
                   ORDER BY accepted_at DESC, rowid DESC
                   LIMIT 512
               )",
            params![session_id, nonce],
        )?;
    }
    Ok(inserted)
}

#[allow(clippy::too_many_arguments)]
fn save_session_scalar(
    tx: &rusqlite::Connection,
    id: &str,
    workspace_key: &str,
    workspace: &str,
    title: Option<&str>,
    status: &str,
    scalar_json: &str,
    created_at: &str,
    now: &str,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO sessions (id, workspace_key, workspace, title, status,
        created_at, updated_at, state_json, role)
     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)
     ON CONFLICT(id) DO UPDATE SET
        workspace = excluded.workspace,
        title = excluded.title,
        status = excluded.status,
        updated_at = excluded.updated_at,
        state_json = excluded.state_json",
        params![
            id,
            workspace_key,
            workspace,
            title,
            status,
            created_at,
            now,
            scalar_json,
            if crate::lead::is_session_id(id) {
                "lead"
            } else {
                "standard"
            }
        ],
    )?;
    Ok(())
}

fn append_session_transitions(
    tx: &rusqlite::Connection,
    id: &str,
    changes: &[crate::harness::StatusChange],
) -> rusqlite::Result<()> {
    {
        let mut insert = tx.prepare(
            "INSERT INTO session_transitions (session_id, from_status, to_status, why_json, at)
             SELECT ?1, ?2, ?3, ?4, ?5 WHERE EXISTS (SELECT 1 FROM sessions WHERE id = ?1)",
        )?;
        for change in changes {
            let why = change
                .why
                .as_ref()
                .and_then(|w| serde_json::to_string(w).ok());
            insert.execute(params![
                id,
                crate::session::status_str(change.from),
                crate::session::status_str(change.to),
                why,
                change.at
            ])?;
        }
    }
    Ok(())
}

fn replace_conversation_events(
    tx: &rusqlite::Connection,
    session_id: &str,
    events: &[HarnessEvent],
    now: &str,
) -> rusqlite::Result<()> {
    // Unchanged rows keep their original time, so a rewind or a title edit
    // does not restamp the whole history with "now". A row is matched by what
    // it holds, not only by its place: when rows before it were dropped or
    // added, everything after moves, and matching by place alone gave every
    // moved row the same new time.
    let prior: Vec<(i64, String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT ordinal, payload_json, created_at FROM session_events
             WHERE session_id = ?1 ORDER BY ordinal",
        )?;
        stmt.query_map(params![session_id], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?
        .collect::<Result<_, _>>()?
    };
    let mut at_place: std::collections::HashMap<i64, usize> = Default::default();
    let mut by_payload: std::collections::HashMap<&str, std::collections::VecDeque<usize>> =
        Default::default();
    for (i, (ordinal, payload, _)) in prior.iter().enumerate() {
        at_place.insert(*ordinal, i);
        by_payload.entry(payload.as_str()).or_default().push_back(i);
    }
    let mut used = vec![false; prior.len()];
    tx.execute(
        "DELETE FROM session_events WHERE session_id = ?1",
        params![session_id],
    )?;
    for (ordinal, event) in events.iter().enumerate() {
        let ordinal = ordinal as i64;
        let payload = serde_json::to_string(event).ok();
        let stamp = payload.as_deref().and_then(|payload| {
            // The same row in the same place first, then the earliest unused
            // row that holds the same thing.
            let same_place = at_place
                .get(&ordinal)
                .copied()
                .filter(|&i| !used[i] && prior[i].1 == payload);
            let found = same_place.or_else(|| {
                let queue = by_payload.get_mut(payload)?;
                while let Some(&i) = queue.front() {
                    if used[i] {
                        queue.pop_front();
                    } else {
                        return Some(i);
                    }
                }
                None
            })?;
            used[found] = true;
            Some(prior[found].2.as_str())
        });
        insert_event(tx, session_id, ordinal, event, stamp.unwrap_or(now))?;
    }
    Ok(())
}

fn append_conversation_events(
    tx: &rusqlite::Connection,
    session_id: &str,
    events: &[HarnessEvent],
    now: &str,
) -> rusqlite::Result<()> {
    let mut next: i64 = tx.query_row(
        "SELECT COALESCE(MAX(ordinal) + 1, 0) FROM session_events WHERE session_id = ?1",
        params![session_id],
        |row| row.get(0),
    )?;
    for event in events {
        insert_event(tx, session_id, next, event, now)?;
        next += 1;
    }
    Ok(())
}

fn append_conversation_messages(
    tx: &rusqlite::Connection,
    session_id: &str,
    messages: &[HarnessMessage],
    now: &str,
) -> rusqlite::Result<Vec<i64>> {
    let mut next: i64 = tx.query_row(
        "SELECT COALESCE(MAX(ordinal) + 1, 0) FROM session_messages WHERE session_id = ?1",
        params![session_id],
        |row| row.get(0),
    )?;
    let mut written = Vec::with_capacity(messages.len());
    for message in messages {
        insert_message(tx, session_id, next, message, now)?;
        written.push(next);
        next += 1;
    }
    tx.execute(
        "UPDATE sessions SET updated_at = ?2 WHERE id = ?1",
        params![session_id, now],
    )?;
    Ok(written)
}

fn replace_conversation_messages(
    tx: &rusqlite::Connection,
    session_id: &str,
    messages: &[HarnessMessage],
    now: &str,
) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM session_messages WHERE session_id = ?1",
        params![session_id],
    )?;
    for (ordinal, message) in messages.iter().enumerate() {
        insert_message(tx, session_id, ordinal as i64, message, now)?;
    }
    Ok(())
}

impl Store {
    /// A receipt is final exactly when the session and both logs become durable.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn save_harness_snapshot(
        &self,
        id: &str,
        key: &str,
        workspace: &str,
        status: &str,
        scalar: &str,
        state: &crate::harness::HarnessState,
        messages_from: Option<usize>,
        events_from: Option<usize>,
        receipts: &[crate::admission::Receipt],
    ) -> Result<(), StoreError> {
        let _signal = SessionChangeSignal;
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let now = &state.updated_at;
            save_session_scalar(
                &tx,
                id,
                key,
                workspace,
                state.title.as_deref(),
                status,
                scalar,
                &state.created_at,
                now,
            )?;
            if !state.transitions.is_empty() {
                append_session_transitions(&tx, id, &state.transitions)?;
            }
            match messages_from {
                None => replace_conversation_messages(&tx, id, &state.messages, now)?,
                Some(n) if n < state.messages.len() => {
                    append_conversation_messages(&tx, id, &state.messages[n..], now)?;
                }
                _ => {}
            }
            match events_from {
                None => replace_conversation_events(&tx, id, &state.events, now)?,
                Some(n) if n < state.events.len() => {
                    append_conversation_events(&tx, id, &state.events[n..], now)?
                }
                _ => {}
            }
            crate::coordination::lead_digest::receipt_shown(&tx, id, &state.unsaved_updates, now)?;
            for receipt in receipts {
                crate::admission::settle(&tx, receipt)?;
            }
            tx.commit()
        })
    }
}

fn insert_event(
    conn: &rusqlite::Connection,
    session_id: &str,
    ordinal: i64,
    event: &HarnessEvent,
    now: &str,
) -> Result<(), rusqlite::Error> {
    let payload = serde_json::to_string(event)
        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
    conn.execute(
        "INSERT INTO session_events (session_id, ordinal, payload_json, created_at)
         VALUES (?1, ?2, ?3, ?4)",
        params![session_id, ordinal, payload, now],
    )?;
    if let HarnessEvent::UserInput { text } | HarnessEvent::Steer { text } = event {
        crate::coordination::followups::receipt_tx(conn, session_id, text, now)?;
        crate::coordination::checklist_notice::receipt_tx(conn, session_id, text, now)?;
        crate::coordination::blockers::receipt_tx(conn, session_id, text, now)?;
    }
    Ok(())
}

fn session_row_from(row: &rusqlite::Row<'_>) -> Result<SessionRow, rusqlite::Error> {
    let status: String = row.get(4)?;
    // A reason that doesn't fit the status is left over from an earlier stop.
    let why = row
        .get::<_, Option<String>>(23)
        .ok()
        .flatten()
        .and_then(|json| serde_json::from_str::<crate::harness::StatusWhy>(&json).ok())
        .filter(|why| crate::session::status_str(why.status()) == status);
    Ok(SessionRow {
        id: row.get(0)?,
        workspace_key: row.get(1)?,
        workspace: row.get(2)?,
        title: row.get(3)?,
        status,
        created_at: row.get(5)?,
        updated_at: row.get(6)?,
        last_active: row.get(7)?,
        profile: row.get(8)?,
        role: row.get(9)?,
        agent_id: row.get(10)?,
        kind: row.get(11)?,
        settled_at: row.get(12)?,
        keep_awake: row.get::<_, i64>(13)? != 0,
        resume_mode: row.get(14)?,
        last_changes: row.get(15)?,
        total_changes: row.get(16)?,
        user_seen_at: row.get(17)?,
        finished_at: row.get(18)?,
        result_summary: row.get(19)?,
        pending_handoff: row.get(20)?,
        managed_by: row.get(21)?,
        taken_over: row.get(22)?,
        why,
    })
}

fn message_row_from(row: &rusqlite::Row<'_>) -> Result<StoredMessage, rusqlite::Error> {
    let payload: String = row.get(2)?;
    let message: HarnessMessage = serde_json::from_str(&payload).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(2, rusqlite::types::Type::Text, Box::new(e))
    })?;
    Ok(StoredMessage {
        ordinal: row.get(0)?,
        role: row.get(1)?,
        message,
        created_at: row.get(3)?,
    })
}

fn insert_message(
    conn: &rusqlite::Connection,
    session_id: &str,
    ordinal: i64,
    message: &HarnessMessage,
    now: &str,
) -> Result<(), rusqlite::Error> {
    let payload = serde_json::to_string(message)
        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
    conn.execute(
        "INSERT INTO session_messages (session_id, ordinal, role, payload_json, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![session_id, ordinal, role_of(message), payload, now],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn db() -> Store {
        Store::open_in_memory().unwrap()
    }

    fn session(id: &str) -> SessionRow {
        SessionRow {
            id: id.into(),
            workspace_key: "wk1".into(),
            workspace: "/code/thing".into(),
            title: Some("Thing".into()),
            status: "idle".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            last_active: None,
            profile: None,
            role: "standard".into(),
            agent_id: None,
            kind: "conversation".into(),
            settled_at: None,
            keep_awake: false,
            resume_mode: "ask".into(),
            last_changes: None,
            total_changes: None,
            user_seen_at: None,
            finished_at: None,
            result_summary: None,
            pending_handoff: None,
            managed_by: "human".into(),
            taken_over: false,
            why: None,
        }
    }

    fn user(text: &str) -> HarnessMessage {
        HarnessMessage::user(text.into())
    }

    #[test]
    fn request_nonces_are_idempotent_and_bounded() {
        let db = db();
        let claim = |nonce: &str, at| {
            let request = crate::admission::Request {
                session: "s1",
                nonce: Some(nonce),
                fingerprint: None,
                owner: &uuid::Uuid::new_v4().to_string(),
            };
            db.admit_request(&request, false, None, at).unwrap() == crate::admission::Admission::New
        };
        assert!(claim("first", 1));
        assert!(!claim("first", 2));
        for i in 0..513 {
            assert!(claim(&format!("nonce-{i}"), i + 3));
        }
        let count: i64 = db
            .with_connection(|connection| {
                connection.query_row(
                    "SELECT COUNT(*) FROM request_nonces WHERE session_id = 's1'",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(count, 512);
        assert!(claim("first", 600));
    }

    #[test]
    fn appending_grows_the_transcript_without_rewriting_it() {
        let db = db();
        db.create_conversation(&session("s1"), &[user("one")], "[]")
            .unwrap();
        assert_eq!(db.conversation_message_count("s1").unwrap(), 1);

        // Two separate appends: the second must continue the ordinals, not
        // restart them, so the transcript order survives.
        db.append_conversation_messages("s1", &[user("two")], "2026-01-01T00:00:01Z")
            .unwrap();
        db.append_conversation_messages("s1", &[user("three")], "2026-01-01T00:00:02Z")
            .unwrap();

        assert_eq!(db.conversation_message_count("s1").unwrap(), 3);
        let loaded = db.load_conversation_messages("s1").unwrap();
        assert_eq!(loaded, vec![user("one"), user("two"), user("three")]);
    }

    #[test]
    fn recent_load_reads_only_the_tail() {
        let db = db();
        let all: Vec<_> = (0..10).map(|i| user(&format!("m{i}"))).collect();
        db.create_conversation(&session("s1"), &all, "[]").unwrap();

        let recent = db.load_recent_conversation("s1", 3).unwrap();
        assert_eq!(recent.len(), 3);
        // Newest selected, transcript order preserved.
        assert_eq!(recent[0].message, user("m7"));
        assert_eq!(recent[2].message, user("m9"));
    }

    #[test]
    fn compaction_replaces_only_the_tail() {
        let db = db();
        let all: Vec<_> = (0..6).map(|i| user(&format!("m{i}"))).collect();
        db.create_conversation(&session("s1"), &all, "[]").unwrap();

        // Fold everything from ordinal 3 into one summary.
        db.replace_conversation_tail(
            "s1",
            3,
            &[HarnessMessage::summary("compact".into(), "folded".into())],
            "2026-01-01T00:00:03Z",
        )
        .unwrap();

        let loaded = db.load_conversation_messages("s1").unwrap();
        assert_eq!(loaded.len(), 4, "3 kept + 1 summary");
        assert_eq!(loaded[0], user("m0"));
        assert_eq!(loaded[2], user("m2"));
        assert!(matches!(loaded[3], HarnessMessage::Summary { .. }));
    }

    #[test]
    fn the_session_list_does_not_touch_transcripts() {
        let db = db();
        db.create_conversation(&session("s1"), &[user("a")], "[]")
            .unwrap();
        db.create_conversation(
            &SessionRow {
                id: "s2".into(),
                updated_at: "2026-01-02T00:00:00Z".into(),
                ..session("s2")
            },
            &[user("b")],
            "[]",
        )
        .unwrap();

        let rows = db.list_conversations_for_workspace("wk1").unwrap();
        assert_eq!(
            rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["s2", "s1"],
            "newest activity first"
        );
    }

    #[test]
    fn deleting_a_session_takes_its_transcript() {
        let db = db();
        db.create_conversation(&session("s1"), &[user("a")], "[]")
            .unwrap();
        assert!(db.delete_conversation("s1").unwrap());
        assert_eq!(db.conversation_message_count("s1").unwrap(), 0);
        assert!(db.get_session_row("s1").unwrap().is_none());
    }

    #[test]
    fn event_times_survive_a_rewrite_of_unchanged_rows() {
        let db = db();
        db.create_conversation(&session("s1"), &[user("a")], "[]")
            .unwrap();
        let ev = |t: &str| HarnessEvent::UserInput { text: t.into() };
        db.append_conversation_events("s1", &[ev("one")], "2026-01-01T00:00:01Z")
            .unwrap();
        db.append_conversation_events("s1", &[ev("two")], "2026-01-01T00:00:05Z")
            .unwrap();
        assert_eq!(
            db.event_times("s1", 0, 3).unwrap(),
            [Some(1_767_225_601_000), Some(1_767_225_605_000), None]
        );

        db.replace_conversation_events("s1", &[ev("one"), ev("changed")], "2026-01-01T00:00:09Z")
            .unwrap();
        assert_eq!(
            db.event_times("s1", 0, 2).unwrap(),
            [Some(1_767_225_601_000), Some(1_767_225_609_000)],
            "the unchanged row keeps its time; the changed one is restamped"
        );
        assert_eq!(
            db.event_times("s1", 1, 2).unwrap(),
            [Some(1_767_225_609_000)]
        );
    }

    #[test]
    fn event_times_survive_a_rewrite_that_moves_rows() {
        let db = db();
        db.create_conversation(&session("s1"), &[user("a")], "[]")
            .unwrap();
        let ev = |t: &str| HarnessEvent::UserInput { text: t.into() };
        db.append_conversation_events("s1", &[ev("one")], "2026-01-01T00:00:01Z")
            .unwrap();
        db.append_conversation_events("s1", &[ev("two")], "2026-01-01T00:00:05Z")
            .unwrap();
        db.append_conversation_events("s1", &[ev("three")], "2026-01-01T00:00:07Z")
            .unwrap();

        // The first row goes and a new one comes at the end: the rows that
        // moved keep their own times, and only the new one is "now".
        db.replace_conversation_events(
            "s1",
            &[ev("two"), ev("three"), ev("four")],
            "2026-01-01T00:00:09Z",
        )
        .unwrap();
        assert_eq!(
            db.event_times("s1", 0, 3).unwrap(),
            [
                Some(1_767_225_605_000),
                Some(1_767_225_607_000),
                Some(1_767_225_609_000)
            ]
        );

        // Two rows holding the same thing keep their times in order.
        db.replace_conversation_events(
            "s1",
            &[ev("two"), ev("two"), ev("three")],
            "2026-01-01T00:00:11Z",
        )
        .unwrap();
        assert_eq!(
            db.event_times("s1", 0, 3).unwrap(),
            [
                Some(1_767_225_605_000),
                Some(1_767_225_611_000),
                Some(1_767_225_607_000)
            ]
        );
    }

    #[test]
    fn deleting_a_session_takes_its_events_too() {
        // `create_conversation` writes messages but no events, so the event-log
        // cascade is only exercised by a full import — which is also the path the
        // migration uses.
        let db = db();
        let mut state = crate::harness::HarnessState::blank("/code/thing", Some("Thing".into()));
        state.messages = vec![user("one"), user("two")];
        state.events = vec![HarnessEvent::UserInput { text: "one".into() }];
        db.import_session("s1", "wk1", &state, &SessionExtras::default())
            .unwrap();
        assert_eq!(db.conversation_message_count("s1").unwrap(), 2);
        assert_eq!(db.load_conversation_events("s1").unwrap().len(), 1);

        assert!(db.delete_conversation("s1").unwrap());

        // Both logs must go with the row. A leftover message or event would keep
        // the deleted conversation readable through the log tables.
        assert_eq!(db.conversation_message_count("s1").unwrap(), 0);
        assert!(db.load_conversation_events("s1").unwrap().is_empty());
        assert!(db.get_session_row("s1").unwrap().is_none());
    }

    #[test]
    fn re_importing_replaces_instead_of_duplicating() {
        // The migration is re-runnable, so importing the same id twice must not
        // stack a second copy of every message.
        let db = db();
        let mut state = crate::harness::HarnessState::blank("/code/thing", Some("Thing".into()));
        state.messages = vec![user("one")];
        db.import_session("s1", "wk1", &state, &SessionExtras::default())
            .unwrap();
        db.import_session("s1", "wk1", &state, &SessionExtras::default())
            .unwrap();
        assert_eq!(db.conversation_message_count("s1").unwrap(), 1);
    }

    #[test]
    fn attach_desk_decisions_enriches_approval_and_question_cards_and_serializes_decision_shape() {
        let db = db();
        let s = session("s-dec");
        db.create_conversation(&s, &[], "[]").unwrap();
        db.append_conversation_events(
            &s.id,
            &[
                crate::harness::HarnessEvent::ApprovalRequest {
                    tool_name: "bash".into(),
                    summary: "git push --force-with-lease".into(),
                    index: 1,
                    total: 1,
                    title: None,
                    reason: None,
                    rule: None,
                    command: None,
                },
                crate::harness::HarnessEvent::Decision {
                    request: "approval".into(),
                    request_id: "0:2026-11-16T09:52:00Z".into(),
                    outcome: "approved".into(),
                    answer: None,
                    tool_name: Some("bash".into()),
                    summary: Some("git push --force-with-lease".into()),
                    by: "human".into(),
                    via: "desk".into(),
                    at: 1763286720,
                    rule: None,
                },
                crate::harness::HarnessEvent::UserQuestion {
                    questions: serde_json::json!({"questions": [{"id": "q1", "text": "Which?"}]}),
                },
                crate::harness::HarnessEvent::Decision {
                    request: "question".into(),
                    request_id: "2:2026-11-16T09:53:00Z".into(),
                    outcome: "answered".into(),
                    answer: Some("Blue".into()),
                    tool_name: None,
                    summary: None,
                    by: "human".into(),
                    via: "app".into(),
                    at: 1763286780,
                    rule: None,
                },
            ],
            "2026-11-16T09:52:00Z",
        )
        .unwrap();

        let (id, payload) = db
            .latest_attention_request_meta(&s.id, "approval_request")
            .unwrap()
            .unwrap();
        assert_eq!(id, "0:2026-11-16T09:52:00Z");
        assert_eq!(payload["tool_name"], "bash");

        let mut cards = vec![
            crate::coordination::types::CoordinationEvent {
                event_id: "e1".into(),
                thread_id: "direct:1".into(),
                partition_key: "p".into(),
                sequence: 1,
                event_type: "message".into(),
                actor_kind: "agent".into(),
                actor_id: "builder".into(),
                payload_version: 1,
                payload: serde_json::json!({
                    "approval": {
                        "session": "s-dec",
                        "approval_id": "0:2026-11-16T09:52:00Z",
                        "summary": "git push --force-with-lease"
                    }
                }),
                causation_id: None,
                correlation_id: None,
                idempotency_key: "k1".into(),
                created_at: "2026-11-16T09:52:01Z".into(),
            },
            crate::coordination::types::CoordinationEvent {
                event_id: "e2".into(),
                thread_id: "direct:1".into(),
                partition_key: "p".into(),
                sequence: 2,
                event_type: "message".into(),
                actor_kind: "agent".into(),
                actor_id: "builder".into(),
                payload_version: 1,
                payload: serde_json::json!({
                    "question": {
                        "session": "s-dec",
                        "question_id": "2:2026-11-16T09:53:00Z",
                        "questions": []
                    }
                }),
                causation_id: None,
                correlation_id: None,
                idempotency_key: "k2".into(),
                created_at: "2026-11-16T09:53:01Z".into(),
            },
        ];
        db.attach_desk_decisions(&mut cards);
        assert_eq!(cards[0].payload["decision"]["kind"], "decision");
        assert_eq!(cards[0].payload["decision"]["outcome"], "approved");
        assert_eq!(cards[0].payload["decision"]["via"], "desk");
        assert!(
            cards[0].payload["decision"]
                .get("answer")
                .unwrap()
                .is_null()
        );
        assert_eq!(cards[1].payload["decision"]["outcome"], "answered");
        assert_eq!(cards[1].payload["decision"]["answer"], "Blue");
    }

    #[test]
    fn session_plans_backfill_and_read_through_the_kind_index() {
        use crate::harness::{PlanStatus, PlanStep};
        let plan = |steps: &[(&str, PlanStatus)]| HarnessEvent::PlanUpdated {
            steps: steps
                .iter()
                .map(|(s, st)| PlanStep {
                    step: (*s).into(),
                    status: *st,
                })
                .collect(),
            explanation: None,
        };
        let text = |t: &str| HarnessEvent::AssistantText {
            text: t.into(),
            quiet: false,
        };
        let db = db();
        db.create_conversation(&session("a"), &[user("go")], "[]")
            .unwrap();
        db.create_conversation(&session("b"), &[user("go")], "[]")
            .unwrap();
        db.create_conversation(&session("c"), &[user("go")], "[]")
            .unwrap();
        db.with_connection(|c| c.execute_batch("DROP INDEX session_events_kind"))
            .unwrap();
        db.append_conversation_events(
            "a",
            &[
                plan(&[
                    ("one", PlanStatus::InProgress),
                    ("two", PlanStatus::Pending),
                ]),
                text("mentions \"plan_updated\" in prose"),
            ],
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        db.append_conversation_events(
            "a",
            &[plan(&[
                ("one", PlanStatus::InProgress),
                ("two", PlanStatus::Pending),
            ])],
            "2026-01-01T00:01:00Z",
        )
        .unwrap();
        db.append_conversation_events("b", &[text("no plan")], "2026-01-01T00:00:00Z")
            .unwrap();
        db.append_conversation_events(
            "c",
            &[plan(&[("x", PlanStatus::Done)]), plan(&[])],
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        db.with_connection(ensure_schema).unwrap();
        db.append_conversation_events(
            "a",
            &[plan(&[
                ("one", PlanStatus::Done),
                ("two", PlanStatus::InProgress),
            ])],
            "2026-01-01T00:02:00Z",
        )
        .unwrap();

        let plans = db.session_plans();
        assert_eq!(plans.len(), 1);
        let a = &plans["a"];
        assert_eq!((a.done, a.total, a.current.as_deref()), (1, 2, Some("two")));
        assert_eq!(a.step_started_at, Some(1767225720));

        let detail: String = db
            .with_connection(|c| {
                c.query_row(
                    "EXPLAIN QUERY PLAN SELECT session_id FROM session_events
                     WHERE json_extract(payload_json, '$.kind') = 'plan_updated'",
                    [],
                    |row| row.get(3),
                )
            })
            .unwrap();
        assert!(
            detail.contains("USING INDEX session_events_kind"),
            "{detail}"
        );
    }
}

#[cfg(test)]
#[test]
fn vault_attention_exposes_only_bounded_review_reasons() {
    let mut req = serde_json::json!({"kind":"approval_request","tool_name":"bash","summary":"⚠ uses vault secret(s) [TEST] — inspect","reason":"The classifier flagged a possible risk. Review the request."});
    let mut out = serde_json::json!({});
    attention_detail(&mut out, &req);
    assert_eq!(out["reason"], req["reason"]);
    req["reason"] = "user supplied details".into();
    let mut out = serde_json::json!({});
    attention_detail(&mut out, &req);
    assert!(out.get("reason").is_none());
}

fn clip(text: &str, max: usize) -> String {
    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if text.chars().count() <= max {
        return text;
    }
    format!("{}…", text.chars().take(max).collect::<String>().trim_end())
}

fn clip_keeping_lines(text: &str, max: usize) -> String {
    let text = text.trim();
    if text.chars().count() <= max {
        return text.to_string();
    }
    format!("{}…", text.chars().take(max).collect::<String>().trim_end())
}

/// The label and real command of the call being approved. A lane's request or a
/// parallel call has a different call before it, and a wrong one on an approval
/// misleads, so the call must be the whole command in the summary.
fn approval_call_detail(
    conn: &rusqlite::Connection,
    id: &str,
    ordinal: i64,
    payload: &serde_json::Value,
    attention: &mut serde_json::Value,
) -> Option<()> {
    if payload["kind"] != "approval_request" || payload["tool_name"] != "bash" {
        return None;
    }
    let call: String = conn.query_row(
        "SELECT payload_json FROM session_events
         WHERE session_id = ?1 AND ordinal = ?2 AND json_extract(payload_json, '$.kind') = 'tool_call'",
        params![id, ordinal - 1],
        |row| row.get(0),
    ).ok()?;
    let call: serde_json::Value = serde_json::from_str(&call).ok()?;
    let command = call["arguments"]["command"].as_str()?;
    let summary = payload["summary"].as_str()?;
    let asked = summary
        .strip_prefix("⚠ uses vault secret(s) [")
        .and_then(|rest| rest.split_once("] — "))
        .map_or(summary, |(_, command)| command);
    if !asked.split_whitespace().eq(command.split_whitespace()) {
        return None;
    }
    attention["command"] = clip_keeping_lines(command, 2000).into();
    let label = call["arguments"]["label"].as_str().unwrap_or("").trim();
    if !label.is_empty() {
        attention["label"] = clip(label, 120).into();
    }
    Some(())
}

/// What a notification needs to show the request without opening the chat.
fn attention_detail(attention: &mut serde_json::Value, payload: &serde_json::Value) {
    if payload["kind"] == "approval_request" {
        attention["tool"] = payload["tool_name"].clone();
        if let Some(summary) = payload["summary"].as_str() {
            attention["text"] = clip(summary, 400).into();
            // Only the Vault gate generates this prefix for a bash approval.
            // Never copy model-supplied free-form reasons into notifications.
            if payload["tool_name"] == "bash"
                && summary.starts_with("⚠ uses vault secret(s) [")
                && let Some(reason) = payload["reason"]
                    .as_str()
                    .filter(|r| crate::serve::vault_live::safe_attention_reason(r))
            {
                attention["reason"] = reason.into();
            }
        }
        return;
    }
    let Some(questions) = payload["questions"]["questions"].as_array() else {
        return;
    };
    let Some(first) = questions.first() else {
        return;
    };
    if let Some(text) = first["text"].as_str() {
        attention["text"] = clip(text, 600).into();
    }
    if questions.len() > 1 {
        attention["more"] = (questions.len() - 1).into();
        return;
    }
    let kind = &first["answer_kind"];
    let choices: Vec<serde_json::Value> = match kind["kind"].as_str() {
        Some("single_choice") => kind["choices"]
            .as_array()
            .map(|cs| {
                cs.iter()
                    .filter_map(|c| {
                        let value = c["value"].as_str()?;
                        let label = c["label"].as_str().unwrap_or(value);
                        Some(serde_json::json!({"label": clip(label, 60), "value": value}))
                    })
                    .take(4)
                    .collect()
            })
            .unwrap_or_default(),
        Some("yes_no") => vec![
            serde_json::json!({"label": "Yes", "value": "yes"}),
            serde_json::json!({"label": "No", "value": "no"}),
        ],
        _ => Vec::new(),
    };
    if !choices.is_empty() {
        attention["choices"] = choices.into();
    }
}

fn desk_card_target(payload: &serde_json::Value) -> Option<(String, String)> {
    if let Some(approval) = payload.get("approval").and_then(|v| v.as_object()) {
        let session = approval.get("session").and_then(|v| v.as_str())?.trim();
        let id = approval.get("approval_id").and_then(|v| v.as_str())?.trim();
        if !session.is_empty() && !id.is_empty() {
            return Some((session.to_string(), id.to_string()));
        }
    }
    if let Some(question) = payload.get("question").and_then(|v| v.as_object()) {
        let session = question.get("session").and_then(|v| v.as_str())?.trim();
        let id = question
            .get("question_id")
            .or_else(|| question.get("request_id"))
            .and_then(|v| v.as_str())?
            .trim();
        if !session.is_empty() && !id.is_empty() {
            return Some((session.to_string(), id.to_string()));
        }
    }
    None
}

pub type SessionTransitionRow = (String, String, Option<String>, String);
