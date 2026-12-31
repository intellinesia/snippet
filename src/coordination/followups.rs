//! One-shot self wakes for desks and work sessions: `schedule_wake` stores a
//! `once` row in `wakes`, the recurring tick loop delivers it when due.

use rusqlite::{OptionalExtension, params};

use super::{Store, StoreError};

pub const MAX_PENDING_PER_SESSION: i64 = 20;
pub const NOTE_MAX_CHARS: usize = 2000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Followup {
    pub id: String,
    pub session_id: String,
    pub owner: Option<String>,
    pub due_at: String,
    pub note: String,
    pub created_at: String,
}

pub fn now_rfc3339() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn epoch(stamp: &str) -> Result<i64, StoreError> {
    chrono::DateTime::parse_from_rfc3339(stamp.trim())
        .map(|t| t.timestamp())
        .map_err(|_| StoreError::InvalidInput(format!("not an RFC 3339 time: {stamp}")))
}

fn stamp(epoch: i64) -> String {
    chrono::DateTime::from_timestamp(epoch, 0)
        .unwrap_or_default()
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Followup> {
    Ok(Followup {
        id: row.get(0)?,
        session_id: row.get(1)?,
        owner: row.get(2)?,
        due_at: stamp(row.get(3)?),
        note: row.get(4)?,
        created_at: stamp(row.get(5)?),
    })
}

const COLUMNS: &str = "id, session_id, owner, next_run_at, prompt, created_at";
const PENDING: &str = "kind = 'once' AND last_run_at IS NULL";

impl Store {
    pub fn schedule_followup(
        &self,
        session_id: &str,
        owner: Option<&str>,
        due_at: &str,
        note: &str,
        now: &str,
    ) -> Result<Followup, StoreError> {
        let note: String = note.trim().chars().take(NOTE_MAX_CHARS).collect();
        if note.is_empty() {
            return Err(StoreError::InvalidInput(
                "note must say what to do when the wake is due".into(),
            ));
        }
        let (due, created) = (epoch(due_at)?, epoch(now)?);
        let pending: i64 = self.with_connection(|conn| {
            conn.query_row(
                &format!("SELECT COUNT(*) FROM wakes WHERE session_id = ?1 AND {PENDING}"),
                params![session_id],
                |r| r.get(0),
            )
        })?;
        if pending >= MAX_PENDING_PER_SESSION {
            return Err(StoreError::InvalidInput(format!(
                "at most {MAX_PENDING_PER_SESSION} pending wakes per session; cancel one first"
            )));
        }
        let followup = Followup {
            id: uuid::Uuid::new_v4().to_string(),
            session_id: session_id.to_string(),
            owner: owner.map(str::to_string),
            due_at: stamp(due),
            note,
            created_at: stamp(created),
        };
        self.with_connection(|conn| {
            conn.execute(
                "INSERT INTO wakes
                   (id, kind, session_id, owner, prompt, next_run_at, created_at, updated_at, source)
                 VALUES (?1, 'once', ?2, ?3, ?4, ?5, ?6, ?6, ?7)",
                params![
                    followup.id,
                    followup.session_id,
                    followup.owner,
                    followup.note,
                    due,
                    created,
                    crate::review_limits::source()
                ],
            )?;
            Ok(())
        })?;
        Ok(followup)
    }

    pub fn pending_followups(&self, session_id: &str) -> Result<Vec<Followup>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {COLUMNS} FROM wakes
                 WHERE session_id = ?1 AND {PENDING} ORDER BY next_run_at"
            ))?;
            let rows = stmt
                .query_map(params![session_id], row)?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
    }

    pub fn all_pending_followups(&self) -> Result<Vec<Followup>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {COLUMNS} FROM wakes WHERE {PENDING} ORDER BY next_run_at"
            ))?;
            let rows = stmt.query_map([], row)?.collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
    }

    pub fn has_unstarted_followup_after(
        &self,
        session_id: &str,
        unix: i64,
    ) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM wakes
                     WHERE session_id = ?1 AND {PENDING} AND enabled <> 0 AND last_error IS NULL AND next_run_at > ?2)"
                ),
                params![session_id, unix],
                |row| row.get(0),
            )
        })
    }

    /// Drop a pending wake; only the session that set it may.
    pub fn cancel_followup(&self, session_id: &str, id: &str) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            Ok(conn.execute(
                &format!("DELETE FROM wakes WHERE id = ?1 AND session_id = ?2 AND {PENDING}"),
                params![id, session_id],
            )? > 0)
        })
    }

    pub fn due_followups(&self, now: &str, limit: u32) -> Result<Vec<Followup>, StoreError> {
        let now = epoch(now)?;
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {COLUMNS} FROM wakes
                 WHERE {PENDING} AND next_run_at <= ?1 ORDER BY next_run_at LIMIT ?2"
            ))?;
            let rows = stmt
                .query_map(params![now, limit], row)?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
    }

    /// Atomically claim this due instant, not the entire wake. A daemon that dies
    /// after sending, but before the recipient persists it, must not lose the wake.
    /// No new row, timer or counter: last_error marks an attempt, and the previous
    /// retry interval is already in (next_run_at - updated_at).
    pub(crate) fn attempt_followup(
        &self,
        id: &str,
        now: &str,
        enqueue: impl FnOnce() -> Result<(), String>,
    ) -> Result<bool, StoreError> {
        let now = epoch(now)?;
        // Commit the single-statement claim before exposing the delivery. A
        // recipient on another Store connection must see the attempt immediately.
        // A crash in this gap is safe: the row remains pending for the next retry.
        let claimed = self.with_connection(|conn| {
            Ok(conn.execute(
                "UPDATE wakes SET next_run_at = ?2 + CASE WHEN last_error IS NULL THEN 60
                 ELSE min(900, max(60, 2*(next_run_at-updated_at))) END,
                 updated_at=?2, last_error='awaiting session receipt'
                 WHERE id=?1 AND kind='once' AND last_run_at IS NULL AND next_run_at<=?2",
                params![id, now],
            )? != 0)
        })?;
        if claimed && let Err(error) = enqueue() {
            self.with_connection(|conn| {
                conn.execute(
                    "UPDATE wakes SET last_error=?3 WHERE id=?1 AND kind='once'
                     AND last_run_at IS NULL AND updated_at=?2
                     AND last_error='awaiting session receipt'",
                    params![id, now, error.chars().take(400).collect::<String>()],
                )?;
                Ok(())
            })?;
        }
        Ok(claimed)
    }

    /// Admit only a pending attempt issued to this exact durable session.
    pub(crate) fn followup_receivable(&self, session: &str, id: &str) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                &format!(
                    "SELECT EXISTS (SELECT 1 FROM wakes
                    WHERE id=?1 AND session_id=?2 AND {PENDING} AND last_error IS NOT NULL)"
                ),
                params![id, session],
                |row| row.get(0),
            )
        })
    }

    pub fn get_followup(&self, id: &str) -> Result<Option<Followup>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                &format!("SELECT {COLUMNS} FROM wakes WHERE id = ?1 AND kind = 'once'"),
                params![id],
                row,
            )
            .optional()
        })
    }
}

pub(crate) fn wake_id(text: &str) -> Option<String> {
    if crate::envelope::is(text, "wake") {
        crate::envelope::attr(text, "wake_id")
    } else {
        None
    }
}

/// Only the recipient recording the wake in its own session spends the row.
pub(crate) fn receipt_tx(
    conn: &rusqlite::Connection,
    session: &str,
    text: &str,
    now: &str,
) -> rusqlite::Result<()> {
    if let Some(id) = wake_id(text) {
        conn.execute(
            "UPDATE wakes SET last_run_at=unixepoch(?3),updated_at=unixepoch(?3),last_error=NULL
             WHERE id=?1 AND session_id=?2 AND kind='once' AND last_run_at IS NULL
               AND last_error IS NOT NULL AND unixepoch(?3) IS NOT NULL",
            params![id, session, now],
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const T0: &str = "2026-11-14T10:00:00+00:00";
    const T1: &str = "2026-11-14T10:30:00+00:00";
    const T2: &str = "2026-11-14T11:00:00+00:00";

    #[test]
    fn a_followup_is_due_once_and_only_after_its_time() {
        let db = Store::open_in_memory().unwrap();
        let f = db
            .schedule_followup("inbox-a", Some("a"), T1, "check the deploy", T0)
            .unwrap();
        assert!(db.due_followups(T0, 10).unwrap().is_empty());
        assert_eq!(db.due_followups(T2, 10).unwrap(), vec![f.clone()]);
        db.attempt_followup(&f.id, T2, || Ok(())).unwrap();
        db.with_connection(|c| {
            receipt_tx(
                c,
                "inbox-a",
                &crate::envelope::Envelope::new("wake")
                    .attr("wake_id", &f.id)
                    .render(),
                T2,
            )
        })
        .unwrap();
        assert!(db.due_followups(T2, 10).unwrap().is_empty());
        assert!(db.pending_followups("inbox-a").unwrap().is_empty());
    }

    #[test]
    fn only_the_setting_session_can_cancel_and_notes_are_required() {
        let db = Store::open_in_memory().unwrap();
        assert!(db.schedule_followup("s", None, T1, "  ", T0).is_err());
        let f = db
            .schedule_followup("s", None, T1, "look again", T0)
            .unwrap();
        assert!(!db.cancel_followup("other", &f.id).unwrap());
        assert!(db.cancel_followup("s", &f.id).unwrap());
        assert!(db.get_followup(&f.id).unwrap().is_none());
    }

    #[test]
    fn retry_survives_restart_until_recipient_persists_a_wake() {
        use crate::harness::HarnessEvent;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.sqlite");
        let build = |id: &str| {
            crate::envelope::Envelope::new("wake")
                .attr("wake_id", id)
                .render()
        };
        let db = Store::open(&path).unwrap();
        for session in ["s", "other"] {
            db.save_session_scalar(session, "wk", "/tmp", None, "idle", "{}", T0, T0)
                .unwrap();
        }
        let f = db
            .schedule_followup("s", None, T1, "check the deploy", T0)
            .unwrap();
        let text = build(&f.id);
        assert!(
            db.attempt_followup(&f.id, T1, || Err("session unavailable".into()))
                .unwrap()
        );
        assert!(
            !db.attempt_followup(&f.id, T1, || panic!("duplicate attempt"))
                .unwrap()
        );
        assert!(
            db.due_followups("2026-11-14T10:30:59Z", 20)
                .unwrap()
                .is_empty()
        );
        drop(db);
        let db = Store::open(&path).unwrap();
        let retry = "2026-11-14T10:31:00Z";
        assert_eq!(db.due_followups(retry, 20).unwrap()[0].id, f.id);
        assert!(db.attempt_followup(&f.id, retry, || Ok(())).unwrap());
        assert_eq!(
            db.get_followup(&f.id).unwrap().unwrap().due_at,
            "2026-11-14T10:33:00Z"
        );
        for (to, ev) in [
            ("other", HarnessEvent::UserInput { text: text.clone() }),
            (
                "s",
                HarnessEvent::AssistantText {
                    text: text.clone(),
                    quiet: false,
                },
            ),
        ] {
            db.append_conversation_events(to, &[ev], retry).unwrap();
            assert_eq!(db.pending_followups("s").unwrap().len(), 1);
        }
        // An injected DB failure rolls the event AND wake receipt back together.
        db.with_connection(|c| c.execute_batch("CREATE TRIGGER break_ack BEFORE UPDATE OF last_run_at ON wakes BEGIN SELECT RAISE(ABORT,'injected'); END;")).unwrap();
        let ev = HarnessEvent::Steer { text };
        assert!(
            db.append_conversation_events("s", std::slice::from_ref(&ev), retry)
                .is_err()
        );
        assert_eq!(db.pending_followups("s").unwrap().len(), 1);
        db.with_connection(|c| c.execute_batch("DROP TRIGGER break_ack"))
            .unwrap();
        db.append_conversation_events("s", &[ev], retry).unwrap();
        drop(db);
        let db = Store::open(&path).unwrap();
        assert!(db.pending_followups("s").unwrap().is_empty());
        assert!(
            !db.attempt_followup(&f.id, T2, || panic!("already acknowledged"))
                .unwrap()
        );
    }

    #[test]
    fn enqueue_sees_committed_claim_and_late_error_cannot_reopen_received_wake() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.sqlite");
        let sender = Store::open(&path).unwrap();
        let recipient = Store::open(&path).unwrap();
        let f = sender
            .schedule_followup("session", None, T1, "check", T0)
            .unwrap();
        let text = crate::envelope::Envelope::new("wake")
            .attr("wake_id", &f.id)
            .render();
        assert!(!recipient.followup_receivable("session", &f.id).unwrap());
        assert!(
            sender
                .attempt_followup(&f.id, T1, || {
                    assert!(recipient.followup_receivable("session", &f.id).unwrap());
                    recipient
                        .with_connection(|c| receipt_tx(c, "session", &text, T1))
                        .unwrap();
                    Err("late failed enqueue report".into())
                })
                .unwrap()
        );
        assert!(!recipient.followup_receivable("session", &f.id).unwrap());
        assert!(sender.pending_followups("session").unwrap().is_empty());
        sender
            .with_connection(|c| {
                assert_eq!(
                    c.query_row("SELECT last_error FROM wakes WHERE id=?1", [&f.id], |r| {
                        r.get::<_, Option<String>>(0)
                    })?,
                    None,
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn retry_backoff_is_bounded_and_cancel_wins_over_a_stale_due_snapshot() {
        let db = Store::open_in_memory().unwrap();
        let f = db.schedule_followup("s", None, T1, "check", T0).unwrap();
        let mut at = epoch(T1).unwrap();
        for delay in [60, 120, 240, 480, 900, 900] {
            assert!(
                db.attempt_followup(&f.id, &stamp(at), || Err("down".into()))
                    .unwrap()
            );
            at += delay;
            assert_eq!(db.get_followup(&f.id).unwrap().unwrap().due_at, stamp(at));
        }
        assert!(db.cancel_followup("s", &f.id).unwrap());
        assert!(
            !db.attempt_followup(&f.id, &stamp(at), || panic!("cancelled wake"))
                .unwrap()
        );
    }

    #[test]
    fn pending_wakes_per_session_are_capped() {
        let db = Store::open_in_memory().unwrap();
        for _ in 0..MAX_PENDING_PER_SESSION {
            db.schedule_followup("s", None, T1, "x", T0).unwrap();
        }
        assert!(db.schedule_followup("s", None, T1, "x", T0).is_err());
        assert!(db.schedule_followup("t", None, T1, "x", T0).is_ok());
    }
}
