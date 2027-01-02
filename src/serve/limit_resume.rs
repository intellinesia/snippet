use super::{Shared, routing_routes};
use crate::coordination::due::{DueRow, stamp_for_time, stamp_for_unix};
use crate::coordination::{BlockedReason, Store, StoreError, TaskStatus};
use crate::harness::LoopInput;
use chrono::{DateTime, Duration, Utc};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

pub(crate) const KIND: &str = "limit_resume";
const SESSION_ROW_PREFIX: &str = "limit-resume-session:";
const RESET_GRACE_SECS: i64 = 5;
const FIRST_RETRY_SECS: i64 = 30;
const MAX_RETRY_SECS: i64 = 15 * 60;

fn retry_delay_secs(attempt: u64) -> i64 {
    let shift = attempt.saturating_sub(1).min(8) as u32;
    (FIRST_RETRY_SECS * 2_i64.pow(shift)).min(MAX_RETRY_SECS)
}

pub(crate) fn has_pending(store: &Store, session: &str) -> bool {
    store
        .with_connection(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM due_rows
                 WHERE kind='limit_resume' AND owner=?1 AND done_at IS NULL)",
                [session],
                |row| row.get(0),
            )
        })
        .unwrap_or(false)
}

fn attempts(row: &DueRow) -> u64 {
    row.payload
        .get("resume_attempts")
        .and_then(|n| n.as_u64())
        .unwrap_or(0)
}

fn payload(row: &DueRow, profile: Option<&str>, attempts: u64) -> serde_json::Value {
    let mut object = row.payload.as_object().cloned().unwrap_or_default();
    if let Some(profile) = profile.filter(|p| !p.is_empty()) {
        object.insert("profile".into(), profile.into());
    } else {
        object.remove("profile");
    }
    object.insert("resume_attempts".into(), attempts.into());
    serde_json::Value::Object(object)
}

/// The narrow session-level fallback: a desk-owned work session that is bound
/// to task work can hit a limit after the formal task report (for example a
/// gate-hold follow-up). Being agent-managed alone is not enough — that would
/// restart idle agent chats — and task association alone is not enough either,
/// because a human-owned project session may be idle conversation.
fn eligible_agent_work_session(store: &Store, session: &str) -> bool {
    let Ok(Some(row)) = store.get_session_row(session) else {
        return false;
    };
    if row.managed_by != "agent"
        || row.role != "standard"
        || row.kind != "conversation"
        || row.settled_at.is_some()
    {
        return false;
    }
    store
        .tasks_worked_in(session, None)
        .map(|tasks| !tasks.is_empty())
        .unwrap_or(false)
}

/// Persist the reset wake for the narrow session-level fallback. The row is
/// keyed by session rather than task because the originating case is precisely
/// the case where no formal task is still InProgress. Upserting refreshes both
/// the reset and the episode stamp, so a later limit is not hidden behind the
/// input idempotency of an earlier one.
pub(crate) fn write_session_limit_resume(
    store: &Store,
    session: &str,
    profile: &str,
    reset: i64,
    now: &str,
) -> Result<bool, StoreError> {
    if !eligible_agent_work_session(store, session) {
        return Ok(false);
    }
    let key = format!("{SESSION_ROW_PREFIX}{session}");
    let payload = serde_json::json!({
        "profile": profile,
        "reset": reset,
        "resume_attempts": 0,
        "session_fallback": true,
    });
    store.with_connection(|conn| {
        conn.execute(
            "INSERT INTO due_rows (key, kind, owner, subject, due_at, payload_json, created_at)
             VALUES (?1, 'limit_resume', ?2, ?2, ?3, ?4, ?5)
             ON CONFLICT(key) DO UPDATE SET
               owner=excluded.owner,
               subject=excluded.subject,
               due_at=excluded.due_at,
               done_at=NULL,
               claimed_until=NULL,
               payload_json=excluded.payload_json,
               created_at=excluded.created_at",
            rusqlite::params![
                key,
                session,
                stamp_for_unix(reset),
                payload.to_string(),
                now,
            ],
        )
        .map(|_| ())
    })?;
    Ok(true)
}

struct Pending {
    row: DueRow,
    session: String,
    profile: Option<String>,
    reset: i64,
}

enum RowAction {
    Ready(Pending),
    Finish(DueRow),
    Hold {
        row: DueRow,
        until: i64,
        profile: Option<String>,
    },
}

fn prepare_row(store: &Store, row: DueRow, now: DateTime<Utc>) -> RowAction {
    if row
        .payload
        .get("session_fallback")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
    {
        if row.subject != row.owner || !eligible_agent_work_session(store, &row.owner) {
            return RowAction::Finish(row);
        }
        let Some(reset) = row.payload.get("reset").and_then(|v| v.as_i64()) else {
            return RowAction::Finish(row);
        };
        let profile = row
            .payload
            .get("profile")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        if reset > now.timestamp() {
            return RowAction::Hold {
                row,
                until: reset + RESET_GRACE_SECS,
                profile,
            };
        }
        return RowAction::Ready(Pending {
            session: row.owner.clone(),
            row,
            profile,
            reset,
        });
    }

    let task = match store.get_task(&row.subject) {
        Ok(Some(task)) => task,
        _ => return RowAction::Finish(row),
    };
    if task.status != TaskStatus::Blocked
        || task.session_id.is_empty()
        || task.session_id != row.owner
    {
        return RowAction::Finish(row);
    }
    if task
        .reporting_session
        .as_deref()
        .is_some_and(|reporting| reporting != task.session_id)
    {
        return RowAction::Finish(row);
    }
    let Some(BlockedReason::Limit {
        resets_at: Some(reset),
        profile,
    }) = task.blocked_reason.clone()
    else {
        return RowAction::Finish(row);
    };
    if reset > now.timestamp() {
        return RowAction::Hold {
            row,
            until: reset + RESET_GRACE_SECS,
            profile,
        };
    }
    RowAction::Ready(Pending {
        session: task.session_id.clone(),
        row,
        profile,
        reset,
    })
}

fn finish_row(store: &Store, row: &DueRow, now: DateTime<Utc>) {
    let _ = store.finish_due(&row.key, &now.to_rfc3339());
}

fn reschedule_row(store: &Store, row: &DueRow, until: i64, tries: u64, profile: Option<&str>) {
    let _ = store.reschedule_due(
        &row.key,
        &stamp_for_unix(until),
        &payload(row, profile, tries),
    );
}

pub(crate) fn session_running(store: &Store, session: &str) -> bool {
    store
        .get_session_row(session)
        .ok()
        .flatten()
        .is_some_and(|row| row.status == "running")
}

fn reset_envelope(profile: &str, reset: i64) -> String {
    crate::envelope::Envelope::new("routing")
        .attr("kind", "window_reset")
        .attr("from", profile)
        .attr("resets_at", reset.to_string())
        .child(
            "note",
            format!("{profile}'s usage window has reset. The last turn stopped unfinished."),
        )
        .render()
}

type ResetSender = tokio::sync::mpsc::UnboundedSender<LoopInput>;
type QueuedResets = Mutex<HashMap<(String, i64, String), (ResetSender, Instant)>>;

fn queued_resets() -> &'static QueuedResets {
    static QUEUED: OnceLock<QueuedResets> = OnceLock::new();
    QUEUED.get_or_init(Default::default)
}

fn reset_key(session: &str, reset: i64, episode: Option<&str>) -> (String, i64, String) {
    (
        session.to_string(),
        reset,
        episode.unwrap_or_default().to_string(),
    )
}

fn reset_already_queued(
    session: &str,
    reset: i64,
    episode: Option<&str>,
    tx: &ResetSender,
) -> bool {
    queued_resets()
        .lock()
        .unwrap()
        .get(&reset_key(session, reset, episode))
        .is_some_and(|(queued, _)| queued.same_channel(tx))
}

fn remember_reset(session: &str, reset: i64, episode: Option<&str>, tx: ResetSender) {
    let mut queued = queued_resets().lock().unwrap();
    let cutoff = Instant::now();
    queued.retain(|_, (_, at)| cutoff.duration_since(*at).as_secs() < 24 * 3600);
    queued.insert(reset_key(session, reset, episode), (tx, cutoff));
}

fn forget_reset(session: &str, reset: i64, episode: Option<&str>, tx: &ResetSender) {
    let mut queued = queued_resets().lock().unwrap();
    let key = reset_key(session, reset, episode);
    if queued
        .get(&key)
        .is_some_and(|(queued, _)| queued.same_channel(tx))
    {
        queued.remove(&key);
    }
}

fn reset_started(store: &Store, session: &str, request: &str, since: Option<&str>) -> bool {
    store
        .with_connection(|db| {
            db.query_row(
                "SELECT EXISTS(SELECT 1 FROM session_events
                 WHERE session_id=?1
                   AND json_extract(payload_json,'$.kind')='user_input'
                   AND json_extract(payload_json,'$.text')=?2
                   AND (?3 IS NULL OR julianday(created_at) >= julianday(?3)))",
                (session, request, since),
                |row| row.get(0),
            )
        })
        .unwrap_or(false)
}

pub(crate) async fn send_reset(
    d: &Shared,
    session: &str,
    profile: &str,
    reset: i64,
    episode: Option<&str>,
) -> Result<(), String> {
    let text = reset_envelope(profile, reset);
    if reset_started(&d.store, session, &text, episode) {
        return Ok(());
    }
    let sessions = d.sessions.lock().await;
    if let Some(live) = sessions
        .get(session)
        .filter(|live| !live.join.is_finished() && !live.input_tx.is_closed())
    {
        let tx = live.input_tx.clone();
        if reset_already_queued(session, reset, episode, &tx) {
            return Ok(());
        }
        return match live.parking.send(&tx, LoopInput::UserMessage(text)) {
            Ok(()) => {
                remember_reset(session, reset, episode, tx);
                Ok(())
            }
            Err(_) => {
                forget_reset(session, reset, episode, &tx);
                Err("session input is closed".to_string())
            }
        };
    }
    drop(sessions);
    d.restart_session_with_profile(session, Some(profile), false, None, Some(text.clone()))
        .await?;
    for _ in 0..50 {
        if reset_started(&d.store, session, &text, episode) {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    Err("reset input was not confirmed as started".to_string())
}

fn stamp_time(stamp: &str) -> Option<chrono::DateTime<chrono::FixedOffset>> {
    chrono::DateTime::parse_from_rfc3339(stamp).ok()
}

fn pin_postdates_episodes(choice: &routing_routes::ProfileChoice, pending: &[Pending]) -> bool {
    if choice.source != routing_routes::ProfileSource::SessionPin {
        return false;
    }
    let Some(pin_at) = choice.written_at.as_deref().and_then(stamp_time) else {
        return false;
    };
    let Some(episode_at) = pending
        .iter()
        .filter_map(|item| stamp_time(&item.row.created_at))
        .max()
    else {
        return false;
    };
    pin_at >= episode_at
}

async fn resume_group(d: &Shared, session: &str, pending: Vec<Pending>, now: DateTime<Utc>) {
    let choice = routing_routes::profile_choice(d, session).await;
    let durable_profile = pending
        .iter()
        .filter_map(|item| {
            item.profile
                .as_deref()
                .filter(|profile| !profile.is_empty())
                .map(|profile| (item.row.created_at.as_str(), profile))
        })
        .max_by(|(a, _), (b, _)| a.cmp(b))
        .map(|(_, profile)| profile.to_string());
    // Desk and live profiles describe the work as it is actually running now.
    // A dormant session pin only proves a post-limit choice when its write stamp
    // postdates the limit episode: the pin may have existed all along while a
    // task profile took precedence. The global active setup is only a default.
    let choice_is_current = match choice.source {
        routing_routes::ProfileSource::DeskPin | routing_routes::ProfileSource::Live => true,
        routing_routes::ProfileSource::SessionPin => pin_postdates_episodes(&choice, &pending),
        routing_routes::ProfileSource::Fallback => false,
    };
    let current = if choice_is_current {
        choice.name
    } else {
        durable_profile.unwrap_or(choice.name)
    };
    if current.is_empty() {
        for item in &pending {
            finish_row(&d.store, &item.row, now);
        }
        return;
    }
    let (pending, switched): (Vec<_>, Vec<_>) = pending.into_iter().partition(|item| {
        item.profile
            .as_deref()
            .is_none_or(|profile| profile.is_empty() || profile == current)
    });
    for item in &switched {
        finish_row(&d.store, &item.row, now);
    }
    if pending.is_empty() {
        return;
    }
    if let Some(until) = crate::routing::limited_until(&current) {
        for item in &pending {
            reschedule_row(
                &d.store,
                &item.row,
                until + RESET_GRACE_SECS,
                attempts(&item.row),
                item.profile.as_deref(),
            );
        }
        return;
    }
    if session_running(&d.store, session) {
        if d.store
            .resume_limit_blocked(session, &now.to_rfc3339())
            .is_ok()
        {
            for item in &pending {
                finish_row(&d.store, &item.row, now);
            }
        } else {
            for item in &pending {
                reschedule_row(
                    &d.store,
                    &item.row,
                    now.timestamp() + FIRST_RETRY_SECS,
                    attempts(&item.row),
                    item.profile.as_deref(),
                );
            }
        }
        return;
    }
    let next_attempt = pending
        .iter()
        .map(|item| attempts(&item.row))
        .max()
        .unwrap_or(0)
        + 1;
    let reset = pending
        .iter()
        .map(|item| item.reset)
        .max()
        .unwrap_or_else(|| now.timestamp());
    let episode = pending
        .iter()
        .map(|item| item.row.created_at.as_str())
        .max();
    let result = send_reset(d, session, &current, reset, episode).await;
    if let Err(error) = &result {
        eprintln!("[limit resume] {session}: {error}");
    }
    let retry_at = now + Duration::seconds(retry_delay_secs(next_attempt));
    let retry_stamp = stamp_for_time(retry_at);
    for item in &pending {
        let _ = d.store.reschedule_due(
            &item.row.key,
            &retry_stamp,
            &payload(&item.row, item.profile.as_deref(), next_attempt),
        );
    }
}

pub(crate) async fn sweep(d: &Shared, now: DateTime<Utc>) {
    // Every attempt is counted and pushed back, so none is made while sealed.
    let Some(_pass) = d.queue_pass().await else {
        return;
    };
    let rows = match d.store.claim_due(KIND, &now.to_rfc3339(), 100) {
        Ok(rows) => rows,
        Err(error) => {
            eprintln!("[limit resume] claim due rows: {error}");
            return;
        }
    };
    let mut by_session: BTreeMap<String, Vec<Pending>> = BTreeMap::new();
    for row in rows {
        match prepare_row(&d.store, row, now) {
            RowAction::Ready(item) => by_session
                .entry(item.session.clone())
                .or_default()
                .push(item),
            RowAction::Finish(row) => finish_row(&d.store, &row, now),
            RowAction::Hold {
                row,
                until,
                profile,
            } => reschedule_row(&d.store, &row, until, attempts(&row), profile.as_deref()),
        }
    }
    for (session, pending) in by_session {
        resume_group(d, &session, pending, now).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::Task;
    use std::sync::Arc;

    fn session_row(id: &str) -> crate::conversations::SessionRow {
        crate::conversations::SessionRow {
            id: id.into(),
            workspace_key: "workspace".into(),
            workspace: "/code/thing".into(),
            title: None,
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

    fn daemon() -> Shared {
        Arc::new(crate::serve::tests::test_daemon())
    }

    fn process_db_lock() -> &'static tokio::sync::Mutex<()> {
        static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
    }

    fn block_task(d: &Shared, session: &str, task_id: &str, profile: &str, reset: i64) {
        let stamp = Utc::now().to_rfc3339();
        let mut task = Task::filed_by_human(
            task_id.into(),
            task_id.into(),
            "work".into(),
            session.into(),
            0,
            stamp.clone(),
        );
        task.status = TaskStatus::InProgress;
        task.reporting_session = Some(session.into());
        d.store.create_task(&task).unwrap();
        assert_eq!(
            d.store
                .block_tasks_for_session(
                    session,
                    "limited",
                    BlockedReason::Limit {
                        resets_at: Some(reset),
                        profile: Some(profile.into()),
                    },
                    &stamp,
                )
                .unwrap(),
            1
        );
    }

    async fn install_live(
        d: &Shared,
        session: &str,
        profile: &str,
    ) -> tokio::sync::mpsc::UnboundedReceiver<LoopInput> {
        let (input_tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let join = tokio::spawn(async {
            std::future::pending::<Result<crate::harness::HarnessState, String>>().await
        });
        d.sessions.lock().await.insert(
            session.into(),
            super::super::LiveSession {
                input_tx,
                join,
                state_path: std::path::PathBuf::new(),
                profile: Some(profile.into()),
                stream: std::sync::Arc::new(std::sync::Mutex::new(
                    crate::llm::StreamBuffer::default(),
                )),
                parking: Default::default(),
                terms: crate::term::SessionTerms::new(std::env::temp_dir()),
            },
        );
        rx
    }

    fn one_input(rx: &mut tokio::sync::mpsc::UnboundedReceiver<LoopInput>) -> String {
        match rx.try_recv() {
            Ok(LoopInput::UserMessage(text)) => text,
            other => panic!("expected one user input, got {other:?}"),
        }
    }

    #[test]
    fn retry_backoff_grows_and_caps() {
        assert_eq!(retry_delay_secs(1), 30);
        assert_eq!(retry_delay_secs(2), 60);
        assert_eq!(retry_delay_secs(3), 120);
        assert_eq!(retry_delay_secs(6), 900);
        assert_eq!(retry_delay_secs(20), 900);
    }

    #[tokio::test]
    async fn a_reset_input_is_idempotent_only_within_a_blockage() {
        let d = daemon();
        let session = "limit-idempotent-live";
        let profile = "opus-idempotent-live";
        let first = reset_envelope(profile, 100);
        let episode = Utc::now();
        d.store
            .create_conversation(&session_row(session), &[], "[]")
            .unwrap();
        d.store
            .append_conversation_events(
                session,
                &[crate::harness::HarnessEvent::UserInput { text: first }],
                &episode.to_rfc3339(),
            )
            .unwrap();
        let mut rx = install_live(&d, session, profile).await;

        send_reset(&d, session, profile, 100, Some(&episode.to_rfc3339()))
            .await
            .unwrap();
        assert!(rx.try_recv().is_err());
        let reblocked = (episode + Duration::seconds(1)).to_rfc3339();
        send_reset(&d, session, profile, 100, Some(&reblocked))
            .await
            .unwrap();
        let text = one_input(&mut rx);
        assert!(text.contains("resets_at=\"100\"") || text.contains("resets_at=100"));
    }

    #[tokio::test]
    async fn due_work_resumes_once_then_backs_off_without_duplicate_inputs() {
        let d = daemon();
        let now = Utc::now();
        let session = "limit-auto-live";
        let profile = "opus-auto-live";
        block_task(&d, session, "limit-auto-task", profile, now.timestamp() - 1);
        assert!(has_pending(&d.store, session));
        let mut rx = install_live(&d, session, profile).await;

        sweep(&d, now).await;
        let text = one_input(&mut rx);
        assert!(text.contains("kind=\"window_reset\"") || text.contains("window_reset"));
        assert!(text.contains(profile));
        assert!(rx.try_recv().is_err());

        sweep(&d, now).await;
        assert!(
            rx.try_recv().is_err(),
            "the same due row must not fire twice"
        );
        let rows = d.store.due_rows(KIND, "9999", 10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].payload["resume_attempts"], 1);
        assert_eq!(rows[0].due_at, stamp_for_time(now + Duration::seconds(30)));

        sweep(&d, now + Duration::seconds(29)).await;
        assert!(rx.try_recv().is_err(), "backoff has not elapsed");
        sweep(&d, now + Duration::seconds(31)).await;
        assert!(
            rx.try_recv().is_err(),
            "a reset input already queued on the same live loop must not duplicate"
        );
        let rows = d.store.due_rows(KIND, "9999", 10).unwrap();
        assert_eq!(rows[0].payload["resume_attempts"], 2);
        assert_eq!(
            rows[0].due_at,
            stamp_for_time(now + Duration::seconds(31) + Duration::seconds(60))
        );

        let mut replacement = install_live(&d, session, profile).await;
        sweep(&d, now + Duration::seconds(92)).await;
        let retry = one_input(&mut replacement);
        assert!(retry.contains("window_reset"));
        assert!(replacement.try_recv().is_err());
    }

    #[tokio::test]
    async fn an_already_running_session_resumes_work_without_another_input() {
        let d = daemon();
        let now = Utc::now();
        let session = "limit-running-live";
        let profile = "opus-running-live";
        block_task(
            &d,
            session,
            "limit-running-task",
            profile,
            now.timestamp() - 1,
        );
        let mut row = session_row(session);
        row.status = "running".into();
        row.profile = Some(profile.into());
        d.store.create_conversation(&row, &[], "[]").unwrap();
        let mut rx = install_live(&d, session, profile).await;

        sweep(&d, now).await;

        assert!(rx.try_recv().is_err());
        let task = d.store.get_task("limit-running-task").unwrap().unwrap();
        assert_eq!(task.status, TaskStatus::InProgress);
        assert_eq!(task.reporting_session.as_deref(), Some(session));
        assert!(!has_pending(&d.store, session));
    }

    #[tokio::test]
    async fn a_still_limited_profile_waits_for_the_extended_window() {
        let d = daemon();
        let now = Utc::now();
        let session = "limit-held-live";
        let profile = "opus-held-live";
        let until = now.timestamp() + 600;
        crate::routing::mark_limited(profile, until);
        let until = crate::routing::limited_until(profile).unwrap();
        block_task(&d, session, "limit-held-task", profile, now.timestamp() - 1);
        let mut rx = install_live(&d, session, profile).await;

        sweep(&d, now).await;
        assert!(rx.try_recv().is_err());
        let rows = d.store.due_rows(KIND, "9999", 10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].payload["resume_attempts"], 0);
        assert_eq!(rows[0].due_at, stamp_for_unix(until + RESET_GRACE_SECS));
    }

    #[tokio::test]
    async fn a_profile_choice_cancels_the_original_limits_auto_resume() {
        let d = daemon();
        let now = Utc::now();
        let session = "limit-switched-live";
        block_task(
            &d,
            session,
            "limit-switched-task",
            "opus-original-choice",
            now.timestamp() - 1,
        );
        let mut rx = install_live(&d, session, "opus-chosen-instead").await;

        sweep(&d, now).await;
        assert!(rx.try_recv().is_err());
        assert!(!has_pending(&d.store, session));
        let task = d.store.get_task("limit-switched-task").unwrap().unwrap();
        assert_eq!(task.status, TaskStatus::Blocked);
    }

    #[tokio::test]
    async fn a_persisted_profile_choice_cancels_the_original_limits_auto_resume() {
        let d = daemon();
        let now = Utc::now();
        let session = "limit-persisted-choice";
        block_task(
            &d,
            session,
            "limit-persisted-choice-task",
            "opus-persisted-original",
            now.timestamp() - 1,
        );
        d.store
            .create_conversation(&session_row(session), &[], "[]")
            .unwrap();
        d.store
            .set_session_profile(session, Some("opus-persisted-choice"))
            .unwrap();

        sweep(&d, now).await;

        assert!(!has_pending(&d.store, session));
        let task = d
            .store
            .get_task("limit-persisted-choice-task")
            .unwrap()
            .unwrap();
        assert_eq!(task.status, TaskStatus::Blocked);
    }

    #[tokio::test]
    async fn a_profile_choice_cancels_only_the_abandoned_profiles_rows() {
        let d = daemon();
        let now = Utc::now();
        let session = "limit-mixed-choice-live";
        block_task(
            &d,
            session,
            "limit-mixed-original-task",
            "opus-mixed-original",
            now.timestamp() - 2,
        );
        let stamp = Utc::now().to_rfc3339();
        let mut second = Task::filed_by_human(
            "limit-mixed-chosen-task".into(),
            "limit-mixed-chosen-task".into(),
            "work".into(),
            "limit-mixed-other-session".into(),
            0,
            stamp.clone(),
        );
        second.status = TaskStatus::InProgress;
        second.reporting_session = Some("limit-mixed-other-session".into());
        d.store.create_task(&second).unwrap();
        d.store
            .with_connection(|conn| {
                conn.execute(
                    "UPDATE tasks SET session_id=?2, reporting_session=?2 WHERE id=?1",
                    rusqlite::params!["limit-mixed-chosen-task", session],
                )
            })
            .unwrap();
        assert_eq!(
            d.store
                .block_tasks_for_session(
                    session,
                    "limited",
                    BlockedReason::Limit {
                        resets_at: Some(now.timestamp() - 1),
                        profile: Some("codex-mixed-chosen".into()),
                    },
                    &stamp,
                )
                .unwrap(),
            1
        );
        let mut rx = install_live(&d, session, "codex-mixed-chosen").await;

        sweep(&d, now).await;
        let text = one_input(&mut rx);
        assert!(text.contains("codex-mixed-chosen"));
        let rows = d.store.due_rows(KIND, "9999", 10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].key, "limit-resume:limit-mixed-chosen-task");
        for task in ["limit-mixed-original-task", "limit-mixed-chosen-task"] {
            assert_eq!(
                d.store.get_task(task).unwrap().unwrap().status,
                TaskStatus::Blocked
            );
        }
    }

    fn done_task_for_session(d: &Shared, session: &str, task_id: &str) {
        let stamp = Utc::now().to_rfc3339();
        let mut task = Task::filed_by_human(
            task_id.into(),
            task_id.into(),
            "work".into(),
            session.into(),
            0,
            stamp,
        );
        task.status = TaskStatus::Done;
        d.store.create_task(&task).unwrap();
    }

    #[test]
    fn session_fallback_rows_are_narrowly_scoped_and_refresh_episodes() {
        let d = daemon();
        let agent_session = "limit-agent-task-session";
        let mut row = session_row(agent_session);
        row.managed_by = "agent".into();
        row.agent_id = Some("snippet".into());
        d.store.create_conversation(&row, &[], "[]").unwrap();
        d.store
            .set_session_managed_by(agent_session, "agent")
            .unwrap();
        d.store
            .set_session_role(agent_session, "standard", Some("snippet"))
            .unwrap();
        done_task_for_session(&d, agent_session, "limit-agent-done-task");

        let human_session = "limit-human-task-session";
        d.store
            .create_conversation(&session_row(human_session), &[], "[]")
            .unwrap();
        done_task_for_session(&d, human_session, "limit-human-done-task");

        let untasked_session = "limit-agent-untasked-session";
        let mut untasked = session_row(untasked_session);
        untasked.managed_by = "agent".into();
        d.store.create_conversation(&untasked, &[], "[]").unwrap();
        d.store
            .set_session_managed_by(untasked_session, "agent")
            .unwrap();

        let settled_session = "limit-agent-settled-session";
        let mut settled = session_row(settled_session);
        settled.managed_by = "agent".into();
        settled.settled_at = Some(1);
        d.store.create_conversation(&settled, &[], "[]").unwrap();
        d.store
            .set_session_managed_by(settled_session, "agent")
            .unwrap();
        d.store
            .set_session_settled(settled_session, Some(1))
            .unwrap();
        done_task_for_session(&d, settled_session, "limit-settled-done-task");

        let first = "2026-01-01T00:00:00Z";
        assert!(
            write_session_limit_resume(
                &d.store,
                agent_session,
                "opus-session-fallback",
                100,
                first
            )
            .unwrap()
        );
        for session in [human_session, untasked_session, settled_session] {
            assert!(
                !write_session_limit_resume(&d.store, session, "opus-session-fallback", 100, first)
                    .unwrap(),
                "{session} must not gain an idle-session resume row"
            );
        }

        let second = "2026-01-01T00:10:00Z";
        assert!(
            write_session_limit_resume(
                &d.store,
                agent_session,
                "opus-session-fallback",
                200,
                second
            )
            .unwrap()
        );
        let rows = d.store.due_rows(KIND, "9999", 10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].owner, agent_session);
        assert_eq!(rows[0].subject, agent_session);
        assert_eq!(rows[0].created_at, second);
        assert_eq!(rows[0].payload["reset"], 200);
        assert_eq!(rows[0].payload["resume_attempts"], 0);
        assert_eq!(rows[0].payload["session_fallback"], true);
    }

    #[tokio::test]
    async fn a_limit_hit_after_the_formal_task_is_done_writes_the_session_fallback() {
        let d = daemon();
        let session = "limit-hit-gatehold-session";
        let profile = "opus-hit-gatehold-profile";
        let mut row = session_row(session);
        row.managed_by = "agent".into();
        row.agent_id = Some("snippet".into());
        d.store.create_conversation(&row, &[], "[]").unwrap();
        d.store.set_session_managed_by(session, "agent").unwrap();
        done_task_for_session(&d, session, "limit-hit-done-task");
        d.config.lock().unwrap().active_setup = Some(profile.into());
        let reset = Utc::now().timestamp() + 600;

        routing_routes::handle_limit_hit(
            &d,
            &crate::routing::LimitHit {
                session_id: session.into(),
                message: "usage limit".into(),
                resets_at: reset,
            },
        )
        .await;

        let rows = d.store.due_rows(KIND, "9999", 10).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].key.starts_with(SESSION_ROW_PREFIX));
        assert_eq!(rows[0].payload["session_fallback"], true);
        assert_eq!(rows[0].payload["profile"], profile);
    }

    #[tokio::test]
    async fn a_done_task_gatehold_session_resumes_from_the_session_fallback_row() {
        let d = daemon();
        let now = Utc::now();
        let session = "limit-swept-gatehold-session";
        let profile = "opus-swept-gatehold-profile";
        let mut row = session_row(session);
        row.managed_by = "agent".into();
        row.agent_id = Some("snippet".into());
        d.store.create_conversation(&row, &[], "[]").unwrap();
        d.store.set_session_managed_by(session, "agent").unwrap();
        done_task_for_session(&d, session, "limit-swept-done-task");
        assert!(
            write_session_limit_resume(
                &d.store,
                session,
                profile,
                now.timestamp() - 1,
                &now.to_rfc3339(),
            )
            .unwrap()
        );
        let mut rx = install_live(&d, session, profile).await;

        sweep(&d, now).await;

        let text = one_input(&mut rx);
        assert!(text.contains("window_reset"));
        assert!(text.contains(profile));
        assert!(rx.try_recv().is_err());
        let rows = d.store.due_rows(KIND, "9999", 10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].payload["resume_attempts"], 1);
        assert_eq!(rows[0].payload["session_fallback"], true);
        assert_eq!(rows[0].payload["reset"], now.timestamp() - 1);
    }

    #[tokio::test]
    async fn a_stopped_agent_session_restarts_role_aware_on_its_original_profile() {
        let _process_db = process_db_lock().lock().await;
        let mut raw = crate::serve::tests::test_daemon();
        raw.store = crate::store::Store::open(crate::store::default_db_path()).unwrap();
        let d = Arc::new(raw);
        let workspace = tempfile::tempdir().unwrap();
        let info = crate::session::create_blank_session_in(
            &d.store,
            workspace.path(),
            "limit restart",
            true,
            crate::session::WorkspaceMode::Folder,
        )
        .unwrap();
        let session = info.id;
        let agent = "limit-reset-worker";
        let marker = "LIMIT RESET ROLE-AWARE IDENTITY MARKER";
        d.store
            .set_session_role(&session, "standard", Some(agent))
            .unwrap();
        d.store.set_session_managed_by(&session, "agent").unwrap();
        let home = crate::coordination::AgentHome::new(
            crate::coordination::agents_root(&d.lead_root),
            agent,
        )
        .unwrap();
        home.write_identity(&format!("# Limit worker\n\n{marker}"))
            .unwrap();

        let profile = "opus-positive-restart-profile";
        let profile_cfg: crate::config::InferenceProfileConfig =
            serde_json::from_value(serde_json::json!({
                "provider": "openai",
                "api_key": "test-key",
                "base_url": "http://127.0.0.1:9",
                "model": "m",
                "max_retries": 0
            }))
            .unwrap();
        {
            let mut cfg = d.config.lock().unwrap();
            cfg.setups = Some(std::iter::once((profile.into(), profile_cfg)).collect());
            cfg.active_setup = Some(profile.into());
        }
        let reset = Utc::now().timestamp() - 1;
        let expected = reset_envelope(profile, reset);

        send_reset(&d, &session, profile, reset, None)
            .await
            .unwrap();

        assert!(reset_started(&d.store, &session, &expected, None));
        let events = d.store.load_conversation_events(&session).unwrap();
        assert!(
            events.iter().any(|event| matches!(
                event,
                crate::harness::HarnessEvent::UserInput { text } if text == &expected
            )),
            "the reset context must be the restarted turn's input"
        );
        let messages = d.store.load_conversation_messages(&session).unwrap();
        assert!(
            messages.iter().any(|message| matches!(
                message,
                crate::llm::HarnessMessage::System { content } if content.contains(marker)
            )),
            "the restart must use the owning agent's role-aware identity"
        );
        assert!(
            messages.iter().any(|message| matches!(
                message,
                crate::llm::HarnessMessage::User { content, .. } if content == &expected
            )),
            "the model context must include the reset input"
        );
        let mut sessions = d.sessions.lock().await;
        let live = sessions
            .remove(&session)
            .expect("restart installs a live session");
        assert_eq!(live.profile.as_deref(), Some(profile));
        drop(sessions);
        live.join.abort();
        let _ = live.join.await;
        d.store.delete_conversation(&session).unwrap();
    }

    #[tokio::test]
    async fn a_restart_without_live_profile_uses_the_durable_original_profile() {
        let _process_db = process_db_lock().lock().await;
        let mut raw = crate::serve::tests::test_daemon();
        raw.store = crate::store::Store::open(crate::store::default_db_path()).unwrap();
        let d = Arc::new(raw);
        let workspace = tempfile::tempdir().unwrap();
        let info = crate::session::create_blank_session_in(
            &d.store,
            workspace.path(),
            "limit original profile",
            true,
            crate::session::WorkspaceMode::Folder,
        )
        .unwrap();
        let session = info.id;
        let original = "opus-durable-original-profile";
        let fallback = "opus-active-fallback-profile";
        let profile_cfg = || {
            serde_json::from_value::<crate::config::InferenceProfileConfig>(serde_json::json!({
                "provider": "openai",
                "api_key": "test-key",
                "base_url": "http://127.0.0.1:9",
                "model": "m",
                "max_retries": 0
            }))
            .unwrap()
        };
        {
            let mut cfg = d.config.lock().unwrap();
            cfg.setups = Some(
                [
                    (original.into(), profile_cfg()),
                    (fallback.into(), profile_cfg()),
                ]
                .into_iter()
                .collect(),
            );
            cfg.active_setup = Some(fallback.into());
        }
        let task_id = format!("limit-origin-profile-{}", uuid::Uuid::new_v4());
        block_task(&d, &session, &task_id, original, Utc::now().timestamp() - 1);

        sweep(&d, Utc::now()).await;

        let mut sessions = d.sessions.lock().await;
        let live = sessions
            .remove(&session)
            .expect("the reset sweep must restart the stopped session");
        assert_eq!(
            live.profile.as_deref(),
            Some(original),
            "the global active fallback must not replace the durable limited profile"
        );
        drop(sessions);
        live.join.abort();
        let _ = live.join.await;
        d.store
            .with_connection(|conn| {
                conn.execute("DELETE FROM due_rows WHERE owner = ?1", [&session])
                    .map(|_| ())
            })
            .unwrap();
        d.store.delete_conversation(&session).unwrap();
    }

    #[tokio::test]
    async fn an_older_session_pin_does_not_cancel_a_task_profile_resume() {
        let _process_db = process_db_lock().lock().await;
        let mut raw = crate::serve::tests::test_daemon();
        raw.store = crate::store::Store::open(crate::store::default_db_path()).unwrap();
        let d = Arc::new(raw);
        let workspace = tempfile::tempdir().unwrap();
        let info = crate::session::create_blank_session_in(
            &d.store,
            workspace.path(),
            "limit pin precedence",
            true,
            crate::session::WorkspaceMode::Folder,
        )
        .unwrap();
        let session = info.id;
        let original = "opus-task-profile-original";
        let older_pin = "opus-preexisting-session-pin";
        let fallback = "opus-active-pin-fallback";
        let profile_cfg = || {
            serde_json::from_value::<crate::config::InferenceProfileConfig>(serde_json::json!({
                "provider": "openai",
                "api_key": "test-key",
                "base_url": "http://127.0.0.1:9",
                "model": "m",
                "max_retries": 0
            }))
            .unwrap()
        };
        {
            let mut cfg = d.config.lock().unwrap();
            cfg.setups = Some(
                [
                    (original.into(), profile_cfg()),
                    (older_pin.into(), profile_cfg()),
                    (fallback.into(), profile_cfg()),
                ]
                .into_iter()
                .collect(),
            );
            cfg.active_setup = Some(fallback.into());
        }
        // The pin predates the limit episode. Rewind its stamp deterministically:
        // the writes otherwise happen within the same scheduling quantum.
        d.store
            .set_session_profile(&session, Some(older_pin))
            .unwrap();
        d.store
            .with_connection(|conn| {
                conn.execute(
                    "UPDATE sessions SET profile_set_at = '2020-01-01T00:00:00Z' WHERE id = ?1",
                    [&session],
                )
                .map(|_| ())
            })
            .unwrap();
        let task_id = format!("limit-pin-precedence-{}", uuid::Uuid::new_v4());
        block_task(&d, &session, &task_id, original, Utc::now().timestamp() - 1);
        let stamp = Utc::now().to_rfc3339();
        d.store
            .update_task_in(&task_id, &stamp, |task| {
                task.profile = Some(original.into())
            })
            .unwrap();

        sweep(&d, Utc::now()).await;

        let mut sessions = d.sessions.lock().await;
        let live = sessions
            .remove(&session)
            .expect("the reset sweep must restart the stopped session");
        assert_eq!(
            live.profile.as_deref(),
            Some(original),
            "a pin older than the limit episode must not erase the task-profile run"
        );
        drop(sessions);
        live.join.abort();
        let _ = live.join.await;
        d.store
            .with_connection(|conn| {
                conn.execute("DELETE FROM due_rows WHERE owner = ?1", [&session])
                    .map(|_| ())
            })
            .unwrap();
        d.store.delete_conversation(&session).unwrap();
    }

    #[tokio::test]
    async fn a_restart_failure_backs_off_instead_of_spinning() {
        let d = daemon();
        let now = Utc::now();
        let session = "limit-missing-session";
        let profile = "opus-missing-session";
        {
            let mut cfg = d.config.lock().unwrap();
            let profile_cfg: crate::config::InferenceProfileConfig =
                serde_json::from_value(serde_json::json!({"api_key": "k", "model": "m"})).unwrap();
            cfg.setups = Some(std::iter::once((profile.into(), profile_cfg)).collect());
            cfg.active_setup = Some(profile.into());
        }
        block_task(
            &d,
            session,
            "limit-missing-task",
            profile,
            now.timestamp() - 1,
        );

        sweep(&d, now).await;
        let rows = d.store.due_rows(KIND, "9999", 10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].payload["resume_attempts"], 1);
        assert_eq!(rows[0].due_at, stamp_for_time(now + Duration::seconds(30)));
    }
}
