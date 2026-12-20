use super::{Shared, routing_routes};
use crate::coordination::due::{DueRow, stamp_for_time, stamp_for_unix};
use crate::coordination::{BlockedReason, Store, Task, TaskStatus};
use crate::harness::LoopInput;
use chrono::{DateTime, Duration, Utc};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

pub(crate) const KIND: &str = "limit_resume";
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

fn payload(profile: Option<&str>, attempts: u64) -> serde_json::Value {
    let mut object = serde_json::Map::new();
    if let Some(profile) = profile.filter(|p| !p.is_empty()) {
        object.insert("profile".into(), profile.into());
    }
    object.insert("resume_attempts".into(), attempts.into());
    serde_json::Value::Object(object)
}

struct Pending {
    row: DueRow,
    task: Task,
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
        row,
        task,
        profile,
        reset,
    })
}

fn finish_row(store: &Store, row: &DueRow, now: DateTime<Utc>) {
    let _ = store.finish_due(&row.key, &now.to_rfc3339());
}

fn reschedule_row(store: &Store, row: &DueRow, until: i64, tries: u64, profile: Option<&str>) {
    let _ = store.reschedule_due(&row.key, &stamp_for_unix(until), &payload(profile, tries));
}

pub(crate) fn session_running(store: &Store, session: &str) -> bool {
    store
        .get_session_row(session)
        .ok()
        .flatten()
        .is_some_and(|row| row.status == "running")
}

async fn live_input(
    d: &Shared,
    session: &str,
) -> Option<tokio::sync::mpsc::UnboundedSender<LoopInput>> {
    d.sessions
        .lock()
        .await
        .get(session)
        .filter(|live| !live.join.is_finished() && !live.input_tx.is_closed())
        .map(|live| live.input_tx.clone())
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
    if let Some(tx) = live_input(d, session).await {
        if reset_already_queued(session, reset, episode, &tx) {
            return Ok(());
        }
        return match tx.send(LoopInput::UserMessage(text)) {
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

async fn resume_group(d: &Shared, session: &str, pending: Vec<Pending>, now: DateTime<Utc>) {
    let current = routing_routes::profile_of(d, session).await;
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
            &payload(item.profile.as_deref(), next_attempt),
        );
    }
}

pub(crate) async fn sweep(d: &Shared, now: DateTime<Utc>) {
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
                .entry(item.task.session_id.clone())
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
        }
    }

    fn daemon() -> Shared {
        Arc::new(crate::serve::tests::test_daemon())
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
