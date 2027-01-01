use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;

use super::Shared;
use crate::harness::{HarnessStatus, LoopInput};
use crate::recurring::{self};
use crate::session::{read_session_meta, state_path_for_id, status_str};

pub(super) fn session_busy_for_recurring(id: &str) -> bool {
    let Some(sp) = state_path_for_id(id) else {
        return false;
    };
    let Some(state) = read_session_meta(&sp) else {
        return false;
    };
    recurring::session_is_busy(&status_str(state.status))
        || state
            .lanes
            .iter()
            .any(|l| matches!(l.status, crate::lanes::LaneStatus::Running))
}

pub async fn tick_loop(daemon: Shared) {
    resume_pending_attempts(&daemon);
    loop {
        super::followups::deliver_due(&daemon).await;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let due = recurring::due_jobs(&daemon.recurring_root, now).unwrap_or_default();
        let mut started = HashSet::new();
        for job in due {
            // Jobs stay due until they are fired, so a restart seal only postpones them.
            let Some(_pass) = daemon.queue_pass().await else {
                break;
            };
            if let Some(wake) = &job.wake
                && !wake_may_fire(&daemon, &job, wake, now)
            {
                continue;
            }
            if started.contains(&job.session_id) || session_busy_for_recurring(&job.session_id) {
                if !job.queued {
                    let _ = recurring::mark_queued(&daemon.recurring_root, &job.id);
                }
                continue;
            }
            if let Some(wake) = &job.wake
                && let Err(error) = open_owner(&daemon, wake).await
            {
                let _ = recurring::mark_error(&daemon.recurring_root, &job.id, &error);
                continue;
            }
            let workspace = state_path_for_id(&job.session_id)
                .and_then(|sp| read_session_meta(&sp))
                .map(|s| PathBuf::from(s.workspace))
                .filter(|p| p.is_dir());
            match job.render_goal(workspace.as_deref()) {
                Ok(text) => {
                    let run = recurring::store_at(&daemon.recurring_root).and_then(|s| {
                        s.insert_recurring_run(
                            &job.id,
                            job.wake.as_ref().map(|w| w.owner.as_str()),
                            &job.session_id,
                            now as i64,
                        )
                        .map_err(|e| e.to_string())
                    });
                    let run_id = match run {
                        Ok(id) => id,
                        Err(error) => {
                            let _ = recurring::mark_error(&daemon.recurring_root, &job.id, &error);
                            continue;
                        }
                    };
                    let payload = crate::envelope::Envelope::new("scheduled_run")
                        .attr("id", run_id.to_string())
                        .attr("title", format!("Scheduled: {}", job.title.trim()))
                        .child("body", text)
                        .render();
                    if let Err(error) = daemon
                        .deliver(&job.session_id, LoopInput::UserMessage(payload))
                        .await
                    {
                        if let Ok(store) = recurring::store_at(&daemon.recurring_root) {
                            let _ = store.settle_recurring_attempt(
                                run_id,
                                &job.session_id,
                                "failed",
                                Some(&error),
                                now as i64,
                            );
                        }
                        let _ = recurring::mark_error(&daemon.recurring_root, &job.id, &error);
                        continue;
                    }
                    let _ = recurring::mark_fired(&daemon.recurring_root, &job.id, now);
                    started.insert(job.session_id.clone());
                    tokio::spawn(watch_run(daemon.clone(), job, run_id));
                }
                Err(error) => {
                    let _ = recurring::mark_error(&daemon.recurring_root, &job.id, &error);
                }
            }
        }
        let wait = if recurring::has_queued(&daemon.recurring_root) {
            Duration::from_millis(250)
        } else {
            Duration::from_secs(5)
        };
        tokio::time::sleep(wait).await;
    }
}

/// Quiet hours and the daily cap; a deferred wake moves its next run.
fn wake_may_fire(
    daemon: &Shared,
    job: &recurring::RecurringJob,
    wake: &crate::agent_wakes::WakePolicy,
    now: u64,
) -> bool {
    let store = recurring::store_at(&daemon.recurring_root).ok();
    let day_ago = now as i64 - 86_400;
    let runs = store
        .as_ref()
        .and_then(|s| s.count_recurring_runs_since(&job.id, day_ago).ok())
        .unwrap_or(0);
    let oldest = store
        .as_ref()
        .and_then(|s| {
            s.list_recurring_runs(Some(&job.id), None, wake.max_runs_per_day)
                .ok()
        })
        .and_then(|r| {
            r.into_iter()
                .filter(|r| r.fired_at >= day_ago)
                .map(|r| r.fired_at as u64)
                .min()
        });
    let offset = crate::agent_wakes::policy_offset(wake);
    if let crate::agent_wakes::Gate::Defer { until, reason } =
        crate::agent_wakes::gate(wake, offset, now, runs, oldest)
    {
        eprintln!("[wakes] {} deferred until {until}: {reason}", wake.owner);
        let _ = recurring::update_job(&daemon.recurring_root, &job.id, |j| {
            j.next_run_at = until;
            j.queued = false;
        });
        return false;
    }
    true
}

async fn open_owner(daemon: &Shared, wake: &crate::agent_wakes::WakePolicy) -> Result<(), String> {
    match wake.owner_kind {
        crate::agent_wakes::OwnerKind::Agent => {
            super::direct::ensure_agent_inbox(daemon, &wake.owner).await
        }
        crate::agent_wakes::OwnerKind::Lead => {
            super::lead::open_lead(daemon, None).await.map(|_| ())
        }
        crate::agent_wakes::OwnerKind::Session => Ok(()),
    }
}

/// Only an approval or question on this exact attempt keeps its wait alive.
fn attempt_waits_for_input(session: &str, run_id: i64, can_resume_after_restart: bool) -> bool {
    let Some(path) = state_path_for_id(session) else {
        return false;
    };
    // Usually the turn is running. Load the event log only for a potential pause.
    let waiting = |state: &crate::harness::HarnessState| {
        state.status == HarnessStatus::WaitingForInput
            // A question lives in the durable session scalar. An approval may
            // hold a live tool/process and cannot be resumed after restart.
            && (!can_resume_after_restart
                || state.why == Some(crate::harness::StatusWhy::Question))
    };
    read_session_meta(&path).as_ref().is_some_and(&waiting)
        && crate::session::read_session_state(&path).is_some_and(|state| {
            waiting(&state)
                && recurring::active_attempt(&state.events).map(|(id, _)| id) == Some(run_id)
        })
}

fn resume_pending_attempts(daemon: &Shared) {
    let Ok(store) = recurring::store_at(&daemon.recurring_root) else {
        return;
    };
    let Ok(attempts) = store.running_recurring_attempts() else {
        return;
    };
    let Ok(jobs) = recurring::list_jobs(&daemon.recurring_root) else {
        return;
    };
    for (id, job_id, session) in attempts {
        if attempt_waits_for_input(&session, id, true)
            && let Some(job) = jobs.iter().find(|job| job.id == job_id)
        {
            tokio::spawn(watch_run(daemon.clone(), job.clone(), id));
        } else {
            let _ = store.settle_recurring_attempt(
                id,
                &session,
                "interrupted",
                None,
                chrono::Utc::now().timestamp(),
            );
        }
    }
}

/// Report the attempt outcome saved by the harness, never the current session's
/// possibly unrelated turn. Approval time is not a completion or a timeout.
async fn watch_run(daemon: Shared, job: recurring::RecurringJob, run_id: i64) {
    let Ok(store) = recurring::store_at(&daemon.recurring_root) else {
        return;
    };
    let mut checked_at = tokio::time::Instant::now();
    let mut was_waiting = false;
    let mut active_time = Duration::ZERO;
    loop {
        tokio::time::sleep(Duration::from_secs(20)).await;
        let (status, summary) = match store.recurring_attempt_outcome(run_id) {
            Ok(Some((status, summary))) if status != "running" => {
                let summary = outcome_summary(&status, summary);
                (status, summary)
            }
            Ok(Some(_)) => {
                let now = tokio::time::Instant::now();
                let waiting = attempt_waits_for_input(&job.session_id, run_id, false);
                // Don't spend timeout budget during any interval with a known
                // input wait, including the interval in which the answer arrives.
                if !waiting && !was_waiting {
                    active_time += now.duration_since(checked_at);
                }
                checked_at = now;
                was_waiting = waiting;
                if !waiting && active_time >= Duration::from_secs(4 * 60 * 60) {
                    let _ = store.settle_recurring_attempt(
                        run_id,
                        &job.session_id,
                        "timed_out",
                        Some(TIMEOUT_SUMMARY),
                        chrono::Utc::now().timestamp(),
                    );
                }
                continue;
            }
            Ok(None) => return,
            _ => continue,
        };
        let previous = job.last_result.as_deref();
        let primary = match &job.wake {
            Some(wake) => {
                report_wake(&daemon, &job, wake, run_id, &status, &summary, previous).await
            }
            None => {
                report_run(&daemon, &job.title, &job.session_id, &status, &summary).await
            }
        };
        let same_group = job.report_group.as_deref().is_some_and(|thread| {
            job.wake.as_ref().is_some_and(|w| {
                crate::agent_wakes::route(&w.report, &status, &summary, previous)
                    == Some(crate::agent_wakes::ReportTo::Group)
                    && w.report.group.as_deref() == Some(thread)
            })
        });
        // Retry only a failed group leg, never the successful lead/phone leg.
        let secondary = if same_group {
            None
        } else {
            report_run_to_group(&daemon, &job, run_id, &status, &summary).await
        };
        let outcome = match (primary, secondary) {
            (Ok(p), Some(Ok(s))) => Ok(format!("{p}; {s}")),
            (Ok(p), None) => Ok(p),
            (Err(e), _) | (_, Some(Err(e))) => Err(e),
        };
        if let Err(e) = finish_report(
            &daemon.recurring_root,
            &store,
            &job,
            run_id,
            &status,
            &summary,
            outcome,
        ) {
            eprintln!("[recurring] report for run {run_id}: {e}");
        }
        return;
    }
}

const TIMEOUT_SUMMARY: &str = "No result arrived before the four-hour active run limit.";

fn outcome_summary(status: &str, summary: Option<String>) -> String {
    summary.filter(|s| !s.trim().is_empty()).unwrap_or_else(|| {
        if status == "timed_out" {
            TIMEOUT_SUMMARY.into()
        } else {
            String::new()
        }
    })
}

fn finish_report(
    root: &std::path::Path,
    store: &crate::store::Store,
    job: &recurring::RecurringJob,
    run_id: i64,
    status: &str,
    summary: &str,
    outcome: Result<String, String>,
) -> Result<(), String> {
    match outcome {
        Ok(destinations) => {
            store
                .note_recurring_attempt_reported(run_id, &destinations)
                .map_err(|e| e.to_string())?;
            let latest = store
                .list_recurring_runs(Some(&job.id), None, 1)
                .map_err(|e| e.to_string())?;
            if latest.first().is_some_and(|run| run.id == run_id) {
                recurring::update_job(root, &job.id, |j| {
                    if j.last_error
                        .as_deref()
                        .is_some_and(|e| e.starts_with("Report delivery failed:"))
                    {
                        j.last_error = None;
                    }
                    j.last_result = Some(if status == "completed" {
                        summary.to_owned()
                    } else {
                        format!("{status}: {summary}")
                    });
                })?;
            }
            Ok(())
        }
        Err(error) => {
            recurring::update_job(root, &job.id, |j| {
                j.last_error = Some(format!("Report delivery failed: {error}"))
            })?;
            Err(error)
        }
    }
}

async fn report_wake(
    daemon: &Shared,
    job: &recurring::RecurringJob,
    wake: &crate::agent_wakes::WakePolicy,
    run_id: i64,
    status: &str,
    summary: &str,
    previous: Option<&str>,
) -> Result<String, String> {
    use crate::agent_wakes::ReportTo;
    let Some(to) = crate::agent_wakes::route(&wake.report, status, summary, previous) else {
        return Ok(if wake.report.to == ReportTo::None {
            "none".into()
        } else {
            "suppressed: no change".into()
        });
    };
    let label = if job.title.trim().is_empty() {
        wake.owner.as_str()
    } else {
        job.title.trim()
    };
    let to = match to {
        ReportTo::Lead => crate::agent_wakes::destination(wake),
        to => to,
    };
    match to {
        ReportTo::None => Ok("none".into()),
        ReportTo::Owner => {
            let text = wake_report(job, wake, status, summary);
            report_to_owner(daemon, &job.session_id, label, (status, summary), text).await
        }
        ReportTo::User => match crate::mission_autonomy::ping(label, summary, "update") {
            Ok(sent) => Ok(format!("user: {sent}")),
            Err(error) => Err(format!("user: {error}")),
        },
        ReportTo::Lead => {
            let text = wake_report(job, wake, status, summary);
            super::lead::wake_lead(daemon, text)
                .await
                .map(|_| "lead".into())
                .map_err(|error| format!("lead: {error}"))
        }
        ReportTo::Group => {
            let thread = wake.report.group.clone().unwrap_or_default();
            let poster = match crate::agent_wakes::group_poster(
                &daemon.recurring_root,
                &wake.owner,
                wake.owner_kind,
            ) {
                Ok(poster) => poster,
                Err(error) => return Err(format!("group: {error}")),
            };
            let body = if status == "completed" {
                format!("{label}: {summary}")
            } else {
                format!("{label} ({status}): {summary}")
            };
            post_run_card(daemon, run_id, &thread, &poster, &body).await
        }
        ReportTo::TaskRoom => {
            let task_id = wake.report.task_id.clone().unwrap_or_default();
            match post_to_task_room(
                daemon,
                wake,
                &task_id,
                &format!("Scheduled wake ({status}): {summary}"),
            ) {
                Ok(()) => Ok(format!("task_room: {task_id}")),
                Err(error) => Err(format!("task_room: {error}")),
            }
        }
    }
}

fn wake_report(
    job: &recurring::RecurringJob,
    wake: &crate::agent_wakes::WakePolicy,
    status: &str,
    summary: &str,
) -> String {
    crate::envelope::Envelope::new("agent_wake_report")
        .attr("owner", &wake.owner)
        .attr("schedule", job.schedule.display().to_string())
        .attr("session_id", &job.session_id)
        .attr("status", status.to_string())
        .child("summary", summary)
        .child(
            "instructions",
            "A scheduled wake finished. No reply is expected.",
        )
        .render()
}

/// Tell the desk that keeps a schedule how its run went. A run in the desk itself already ends
/// where its owner reads, so only a failure is raised there. A session the user leads has no
/// desk, and a failure there goes to the user.
async fn report_to_owner(
    daemon: &Shared,
    session_id: &str,
    label: &str,
    (status, summary): (&str, &str),
    text: String,
) -> Result<String, String> {
    let to = match crate::coordination::origin::managing_desk(&daemon.store, session_id) {
        Some(desk) => {
            super::direct::ensure_agent_inbox(daemon, &desk).await?;
            crate::session::inbox_session_id(&desk)
        }
        None if status == "completed" => return Ok("owner: in its own session".into()),
        None if crate::session::is_inbox_session_id(session_id) => session_id.to_string(),
        None => {
            return crate::mission_autonomy::ping(label, summary, "blocked")
                .map(|sent| format!("user: {sent}"))
                .map_err(|error| format!("user: {error}"));
        }
    };
    daemon
        .deliver_wake(&to, LoopInput::UserMessage(text))
        .await
        .map(|_| format!("owner: {to}"))
        .map_err(|error| format!("owner: {error}"))
}

fn post_to_task_room(
    daemon: &Shared,
    wake: &crate::agent_wakes::WakePolicy,
    task_id: &str,
    body: &str,
) -> Result<(), String> {
    let saved = daemon.store.append_wake_task_report(task_id, &wake.owner, wake.owner_kind, body)
        .map_err(|e| e.to_string())?.ok_or("this wake owner can no longer post to that task room")?;
    crate::session::emit_device_event(
        serde_json::json!({"kind": "coordination_event", "event": saved.clone()}),
    );
    super::queue_coordination_wake(&daemon.store, saved);
    Ok(())
}

/// Posts the run's outcome to the job's group, waking nobody: the run itself
/// names whoever it hands work to.
async fn report_run_to_group(
    daemon: &Shared,
    job: &recurring::RecurringJob,
    run_id: i64,
    status: &str,
    summary: &str,
) -> Option<Result<String, String>> {
    let thread = job.report_group.as_deref()?;
    let poster = recurring::group_poster(&daemon.store, &job.session_id);
    let label = if job.title.trim().is_empty() {
        "Scheduled run"
    } else {
        job.title.trim()
    };
    let body = if status == "completed" {
        format!("{label}: {summary}")
    } else {
        format!("{label} ({status}): {summary}")
    };
    Some(post_run_card(daemon, run_id, thread, &poster, &body).await)
}

async fn retry_group<T>(
    mut post: impl FnMut() -> Result<T, String>,
    pause: Duration,
) -> Result<T, String> {
    for n in 1..=3 {
        match post() {
            Ok(saved) => return Ok(saved),
            Err(e) if n == 3 => return Err(e),
            Err(_) => tokio::time::sleep(pause * n).await,
        }
    }
    unreachable!()
}

async fn post_run_card(
    daemon: &Shared,
    run_id: i64,
    thread: &str,
    poster: &str,
    body: &str,
) -> Result<String, String> {
    let key = format!("scheduled-report:{run_id}:{thread}");
    let event = retry_group(
        || {
            daemon
                .store
                .post_group_card(
                    thread,
                    ("agent", poster),
                    body,
                    None,
                    &key,
                    &chrono::Utc::now().to_rfc3339(),
                )
                .map_err(|e| format!("group: {e}"))
        },
        Duration::from_secs(2),
    )
    .await?;
    crate::session::emit_device_event(
        serde_json::json!({"kind":"coordination_event","event":event}),
    );
    Ok(format!("group: {thread}"))
}

/// A plain recurring run's outcome, for the desk that manages its session. With no desk it
/// goes to Lead while automated wakes are on: completed runs wait for the next wake, others
/// open a turn.
async fn report_run(
    daemon: &Shared,
    title: &str,
    session_id: &str,
    status: &str,
    summary: &str,
) -> Result<String, String> {
    let label = if title.trim().is_empty() {
        "untitled job"
    } else {
        title.trim()
    };
    let report = || {
        crate::envelope::Envelope::new("recurring_run_report")
            .attr("job", label)
            .attr("session_id", session_id)
            .attr("status", status.to_string())
            .child("summary", summary.trim())
            .child(
                "instructions",
                "Recurring run report. The report is the run's outcome; no reply is expected.",
            )
            .render()
    };
    if crate::coordination::origin::managing_desk(&daemon.store, session_id).is_some() {
        return report_to_owner(daemon, session_id, label, (status, summary), report()).await;
    }
    if !crate::mission_autonomy::is_on() {
        return Ok("none: automated wakes off".into());
    }
    if status == "completed" {
        let line = summary.split_whitespace().collect::<Vec<_>>().join(" ");
        let line: String = line.chars().take(240).collect();
        let note = format!("- {label} · {line}");
        crate::mission_autonomy::update(|s| {
            s.run_notes.push(note);
            let excess = s.run_notes.len().saturating_sub(20);
            s.run_notes.drain(..excess);
        })?;
        return Ok("lead: next wake".into());
    }
    super::lead::wake_lead(daemon, report())
        .await
        .map(|_| "lead".into())
        .map_err(|error| format!("lead: {error}"))
}

#[cfg(test)]
mod delivery_tests {
    use super::*;

    #[test]
    fn unsuccessful_delivery_neither_marks_reported_nor_changes_the_baseline() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let job = recurring::create_job(
            root,
            "Scheduled status",
            "work",
            "Check status",
            recurring::Schedule::Interval { every_secs: 300 },
            None,
        )
        .unwrap();
        let store = recurring::store_at(root).unwrap();
        let id = store
            .insert_recurring_run(&job.id, None, "work", 10)
            .unwrap();
        let summary = outcome_summary("timed_out", None);
        assert!(!summary.is_empty());
        store
            .settle_recurring_attempt(id, "work", "timed_out", Some(&summary), 20)
            .unwrap();
        assert!(
            finish_report(
                root,
                &store,
                &job,
                id,
                "timed_out",
                &summary,
                Err("room unavailable".into())
            )
            .is_err()
        );
        let row = || {
            store
                .list_recurring_runs(Some(&job.id), None, 1)
                .unwrap()
                .remove(0)
        };
        assert_eq!(row().reported_to, None);
        assert_eq!(
            store
                .get_recurring_job(&job.id)
                .unwrap()
                .unwrap()
                .last_result,
            None
        );
        finish_report(
            root,
            &store,
            &job,
            id,
            "timed_out",
            &summary,
            Ok("group: test".into()),
        )
        .unwrap();
        assert_eq!(row().reported_to.as_deref(), Some("group: test"));
        assert!(
            store
                .get_recurring_job(&job.id)
                .unwrap()
                .unwrap()
                .last_result
                .unwrap()
                .contains("active run limit")
        );
    }
    #[tokio::test]
    async fn group_retries_are_bounded_and_return_the_actual_result() {
        let mut calls = 0;
        let result = retry_group(
            || {
                calls += 1;
                if calls == 2 {
                    Ok("stored")
                } else {
                    Err("database busy".into())
                }
            },
            Duration::ZERO,
        )
        .await;
        assert_eq!(result.unwrap(), "stored");
        assert_eq!(calls, 2);
        let mut calls = 0;
        let result: Result<(), _> = retry_group(
            || {
                calls += 1;
                Err("unreachable".into())
            },
            Duration::ZERO,
        )
        .await;
        assert!(result.is_err());
        assert_eq!(calls, 3);
    }
}
