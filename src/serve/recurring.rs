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
                    daemon
                        .deliver(&job.session_id, LoopInput::UserMessage(payload))
                        .await;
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
            Ok(Some((status, _))) if status == "timed_out" => return,
            Ok(Some((status, summary))) if status != "running" => {
                (status, summary.unwrap_or_default())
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
                        None,
                        chrono::Utc::now().timestamp(),
                    );
                }
                continue;
            }
            Ok(None) => return,
            _ => continue,
        };
        let previous = job.last_result.clone();
        let _ = recurring::update_job(&daemon.recurring_root, &job.id, |j| {
            j.last_result = Some(if status == "completed" {
                summary.clone()
            } else {
                format!("{status}: {summary}")
            });
        });
        let reported = match &job.wake {
            Some(wake) => {
                report_wake(&daemon, &job, wake, &status, &summary, previous.as_deref()).await
            }
            None => report_run_to_lead(&daemon, &job.title, &job.session_id, &status, &summary)
                .await
                .to_string(),
        };
        let reported = match report_run_to_group(&daemon, &job, &status, &summary) {
            Some(group) => format!("{reported}; {group}"),
            None => reported,
        };
        let _ = store.note_recurring_attempt_reported(run_id, &reported);
        return;
    }
}

async fn report_wake(
    daemon: &Shared,
    job: &recurring::RecurringJob,
    wake: &crate::agent_wakes::WakePolicy,
    status: &str,
    summary: &str,
    previous: Option<&str>,
) -> String {
    use crate::agent_wakes::ReportTo;
    let Some(to) = crate::agent_wakes::route(&wake.report, status, summary, previous) else {
        return if wake.report.to == ReportTo::None {
            "none".into()
        } else {
            "suppressed: no change".into()
        };
    };
    let label = if job.title.trim().is_empty() {
        wake.owner.as_str()
    } else {
        job.title.trim()
    };
    match to {
        ReportTo::None => "none".into(),
        ReportTo::User => match crate::mission_autonomy::ping(label, summary, "update") {
            Ok(sent) => format!("user: {sent}"),
            Err(error) => format!("user: failed: {error}"),
        },
        ReportTo::Lead => {
            let text = crate::envelope::Envelope::new("agent_wake_report")
                .attr("owner", &wake.owner)
                .attr("schedule", job.schedule.display().to_string())
                .attr("session_id", &job.session_id)
                .attr("status", status.to_string())
                .child("summary", &summary)
                .child(
                    "instructions",
                    "A scheduled wake finished. No reply is expected.",
                )
                .render();
            if super::lead::open_lead(daemon, None).await.is_ok() {
                daemon
                    .deliver_wake(crate::lead::SESSION_ID, LoopInput::UserMessage(text))
                    .await;
                "lead".into()
            } else {
                "lead: unavailable".into()
            }
        }
        ReportTo::Group => {
            let thread = wake.report.group.clone().unwrap_or_default();
            let poster = match crate::agent_wakes::group_poster(
                &daemon.recurring_root,
                &wake.owner,
                wake.owner_kind,
            ) {
                Ok(poster) => poster,
                Err(error) => return format!("group: failed: {error}"),
            };
            let body = if status == "completed" {
                format!("{label}: {summary}")
            } else {
                format!("{label} ({status}): {summary}")
            };
            post_run_card(daemon, &thread, &poster, &body)
        }
        ReportTo::TaskRoom => {
            let task_id = wake.report.task_id.clone().unwrap_or_default();
            match post_to_task_room(
                daemon,
                wake,
                &task_id,
                &format!("Scheduled wake ({status}): {summary}"),
            ) {
                Ok(()) => format!("task_room: {task_id}"),
                Err(error) => format!("task_room: failed: {error}"),
            }
        }
    }
}

fn post_to_task_room(
    daemon: &Shared,
    wake: &crate::agent_wakes::WakePolicy,
    task_id: &str,
    body: &str,
) -> Result<(), String> {
    let task = daemon
        .store
        .get_task(task_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("task `{task_id}` not found"))?;
    let actor_kind = match wake.owner_kind {
        crate::agent_wakes::OwnerKind::Agent => "agent",
        crate::agent_wakes::OwnerKind::Session => "session",
        crate::agent_wakes::OwnerKind::Lead => "system",
    };
    let event = crate::coordination::types::CoordinationEvent {
        event_id: uuid::Uuid::new_v4().to_string(),
        thread_id: task.thread_id.clone(),
        partition_key: format!("thread:{}", task.thread_id),
        sequence: 0,
        event_type: "message.posted".into(),
        actor_kind: actor_kind.into(),
        actor_id: wake.owner.clone(),
        payload_version: 1,
        payload: serde_json::json!({"body": body, "task_id": task_id, "origin_session": crate::agent_wakes::session_for(&wake.owner, wake.owner_kind)}),
        causation_id: None,
        correlation_id: Some(task_id.to_string()),
        idempotency_key: uuid::Uuid::new_v4().to_string(),
        created_at: chrono::Utc::now().to_rfc3339(),
    };
    let saved = daemon
        .store
        .append_event(&event)
        .map_err(|e| e.to_string())?;
    crate::session::emit_device_event(
        serde_json::json!({"kind": "coordination_event", "event": saved.clone()}),
    );
    super::queue_coordination_wake(&daemon.store, saved);
    Ok(())
}

/// A plain recurring run's outcome for Lead. Completed runs are
/// noted for the next wake; others open a turn. Only while automated wakes are on.
/// Posts the run's outcome to the job's group, waking nobody: the run itself
/// names whoever it hands work to.
fn report_run_to_group(
    daemon: &Shared,
    job: &recurring::RecurringJob,
    status: &str,
    summary: &str,
) -> Option<String> {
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
    Some(post_run_card(daemon, thread, &poster, &body))
}

fn post_run_card(daemon: &Shared, thread: &str, poster: &str, body: &str) -> String {
    match daemon.store.post_group_card(
        thread,
        ("agent", poster),
        body,
        None,
        &uuid::Uuid::new_v4().to_string(),
        &chrono::Utc::now().to_rfc3339(),
    ) {
        Ok(event) => {
            crate::session::emit_device_event(serde_json::json!({
                "kind": "coordination_event",
                "event": event,
            }));
            format!("group: {thread}")
        }
        Err(error) => format!("group: failed: {error}"),
    }
}

async fn report_run_to_lead(
    daemon: &Shared,
    title: &str,
    session_id: &str,
    status: &str,
    summary: &str,
) -> &'static str {
    if !crate::mission_autonomy::is_on() {
        return "none: automated wakes off";
    }
    let label = if title.trim().is_empty() {
        "untitled job"
    } else {
        title.trim()
    };
    if status == "completed" {
        let line = summary.split_whitespace().collect::<Vec<_>>().join(" ");
        let line: String = line.chars().take(240).collect();
        let note = format!("- {label} · {line}");
        let _ = crate::mission_autonomy::update(|s| {
            s.run_notes.push(note);
            let excess = s.run_notes.len().saturating_sub(20);
            s.run_notes.drain(..excess);
        });
        return "lead: next wake";
    }
    let text = crate::envelope::Envelope::new("recurring_run_report")
        .attr("job", label)
        .attr("session_id", session_id)
        .attr("status", status.to_string())
        .child("summary", summary.trim())
        .child(
            "instructions",
            "Recurring run report. The report is the run's outcome; no reply is expected.",
        )
        .render();
    if super::lead::open_lead(daemon, None).await.is_err() {
        return "lead: unavailable";
    }
    daemon
        .deliver_wake(crate::lead::SESSION_ID, LoopInput::UserMessage(text))
        .await;
    "lead"
}
