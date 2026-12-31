//! Starting the reviewer for a task that reported done and is waiting in review.

use crate::coordination::{Task, TaskState, TaskStatus, VerifyMode};
use crate::harness::{LaneSpawn, LoopInput};

use super::{Daemon, Shared};

/// With nobody seated to review, the agent doing the work checks it from a fresh
/// read-only lane, which hasn't seen its reasoning.
fn pick_reviewer(d: &Daemon, task: &Task) -> Option<String> {
    let roster = d.store.list_task_agents(&task.id).unwrap_or_default();
    let live = || roster.iter().filter(|m| m.removed_at.is_none());
    live()
        .find(|m| m.status == "active")
        .or_else(|| live().next())
        .map(|m| m.agent_id.clone())
}

fn git(workspace: &std::path::Path, args: &[&str]) -> String {
    std::process::Command::new("git")
        .arg("-C")
        .arg(workspace)
        .args(args)
        .output()
        .ok()
        .filter(|out| out.status.success())
        .map(|out| String::from_utf8_lossy(&out.stdout).to_string())
        .unwrap_or_default()
}

/// The brief a reviewer starts from: the ledger, what the worker claims, which
/// commits and files changed, where to read the details and what to check.
pub(super) fn review_brief(
    task: &Task,
    state: &TaskState,
    workspace: &std::path::Path,
    seated: bool,
) -> String {
    let base = if state.dispatch_rev.is_empty() {
        "HEAD"
    } else {
        state.dispatch_rev.as_str()
    };
    let stat = git(workspace, &["diff", "--stat", base]);
    let commits = git(workspace, &["log", "--oneline", &format!("{base}..HEAD")]);
    let untracked = git(workspace, &["ls-files", "--others", "--exclude-standard"]);
    let report = state.pending_report.clone().unwrap_or_default();
    let review_tool = if seated {
        "task.review"
    } else {
        "submit_review"
    };
    let revision = state
        .held_checklist_revision
        .map(|v| format!(", checklist_revision {v}"))
        .unwrap_or_default();
    let room = if seated {
        format!("read.room with thread_id `task:{}`", task.id)
    } else {
        format!("message_parent asking for the room of task `{}`", task.id)
    };
    format!(
        "Review task \"{title}\" (task {id}) before it is accepted. You are read-only: do not change files. The worker says it is done; your job is to find out whether that is true.\n\n\
         {ledger}\n\n\
         worker's report:\n{summary}\n\n\
         workspace: {workspace}\ncommits since dispatch ({base}):\n{commits}\nfiles changed:\n{stat}\nnew untracked files:\n{untracked}\n\n\
         Read the work yourself: `git -C {workspace} diff {base} -- <path>` for the changes, and {room} for the conversation behind them, including decisions and clarifications made along the way. Don't rely on the report alone.\n\n\
         Checklist:\n\
         1. Is the report true? Re-run what it cites and compare, open any artifact, look at any screenshot with view_image.\n\
         2. Is the scope delivered, and only that? A scope change or something left out needs a good reason in the report or the room. Flag unrelated files, leftovers and anything half-done.\n\
         3. Are there tests for new behaviour, and do they pass?\n\
         4. Anything unsafe, hard-coded or fragile; any claim in the report the diff does not support.\n\
         5. Content work: does it fit the audience, length, tone and definition of good in the ledger? Would its real reader accept it? For ideas and proposals, is each one specific and worth paying for?\n\n\
         Finish by calling {review_tool} (task_id {id}{revision}): verdict approve only if the scope is delivered and the report holds up, and say what you ran; otherwise changes with one finding per problem (file:line, what is wrong, what to do).",
        title = task.title,
        id = task.id,
        ledger = format!(
            "{}{}",
            state.render(true),
            crate::review_tools::review_checklist(&state.checklist)
        ),
        summary = report.summary,
        workspace = workspace.display(),
    )
}

/// review_due envelopes Lead gets before the task goes to the user.
const MAX_REVIEW_NUDGES: u32 = 3;

/// What the review clock owes a Lead or user verdict: one
/// `<review_due>` envelope per further timeout (at most three), then the user.
/// `None` while the current window is still open or the task was escalated.
pub(super) fn review_due_action(
    state: &crate::coordination::TaskState,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<ReviewDue> {
    if state.review_escalated {
        return None;
    }
    // A report held before the clock existed has no start; treat it as due now.
    let elapsed = chrono::DateTime::parse_from_rfc3339(&state.review_started_at)
        .map(|at| (now - at.with_timezone(&chrono::Utc)).num_seconds())
        .unwrap_or(crate::review_tools::REVIEW_TIMEOUT_SECS + 1);
    let period = crate::review_tools::REVIEW_TIMEOUT_SECS;
    let due = elapsed > (state.review_nudges as i64 + 1) * period;
    if !due {
        return None;
    }
    Some(if state.review_nudges < MAX_REVIEW_NUDGES {
        ReviewDue::Nudge
    } else {
        ReviewDue::Escalate
    })
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ReviewDue {
    Nudge,
    Escalate,
}

/// Start a reviewer for every task waiting on one, drive the Lead
/// and user verdicts on their clock, and hand tasks whose reviewer went quiet
/// to Lead.
pub(super) async fn drive_reviews(d: &Shared) {
    // Every step here records that it told someone, so wait out a restart seal.
    let Some(_pass) = d.queue_pass().await else {
        return;
    };
    let Ok(tasks) = d.store.list_tasks(None, Some(&TaskStatus::InReview)) else {
        return;
    };
    let now = chrono::Utc::now();
    let stamp = now.to_rfc3339();
    for task in tasks {
        let Ok(Some(state)) = d.store.task_state(&task.id) else {
            continue;
        };
        match crate::review_tools::review_route(&d.store, &task, &state) {
            VerifyMode::Reviewer => {
                if state.review_escalated {
                    continue;
                }
                if state.review_started_at.is_empty() {
                    start_review(d.as_ref(), &task, &state, &stamp).await;
                    continue;
                }
            }
            mode @ (VerifyMode::Lead | VerifyMode::User) => {
                review_due(d, &task, &state, mode, now).await;
                continue;
            }
            VerifyMode::SelfCheck => continue,
        }
        let elapsed_secs = chrono::DateTime::parse_from_rfc3339(&state.review_started_at)
            .map(|at| (now - at.with_timezone(&chrono::Utc)).num_seconds())
            .unwrap_or(crate::review_tools::REVIEW_TIMEOUT_SECS + 1);
        let lane_alive = elapsed_secs < 20
            || crate::session::state_path_for_id(&task.session_id)
                .and_then(|p| crate::session::read_session_meta(&p))
                .is_some_and(|meta| {
                    meta.lanes
                        .iter()
                        .any(|l| l.status == crate::lanes::LaneStatus::Running)
                });
        let seated = crate::review_tools::seated_reviewer(&d.store, &task).is_some();
        if elapsed_secs > crate::review_tools::REVIEW_TIMEOUT_SECS || (!seated && !lane_alive) {
            crate::review_tools::escalate(
                &d.store,
                &task.id,
                "the reviewer gave no verdict in time; check the work and tasks.review yourself",
                &stamp,
            );
        }
    }
}

/// One step of the Lead / user review clock: nag Lead
/// with the report, or after the last nudge put the question to the user.
async fn review_due(
    d: &Shared,
    task: &Task,
    state: &crate::coordination::TaskState,
    mode: VerifyMode,
    now: chrono::DateTime<chrono::Utc>,
) {
    let Some(action) = review_due_action(state, now) else {
        return;
    };
    let stamp = now.to_rfc3339();
    let report = state
        .pending_report
        .as_ref()
        .map(|r| r.summary.as_str())
        .unwrap_or("");
    let age_minutes = chrono::DateTime::parse_from_rfc3339(&state.review_started_at)
        .map(|at| (now - at.with_timezone(&chrono::Utc)).num_minutes())
        .unwrap_or(0);
    let owner = match d.store.task_desk(task) {
        Ok(Some(owner)) => owner,
        Ok(None) => {
            // Its notice already asked the user. Remind them once, at the end of the clock.
            if action == ReviewDue::Escalate {
                ask_user_for_verdict(d, task, "reminder");
            }
            let _ = d.store.modify_task_state(&task.id, &stamp, |s| match action {
                ReviewDue::Nudge => s.review_nudges = state.review_nudges + 1,
                ReviewDue::Escalate => s.review_escalated = true,
            });
            return;
        }
        Err(error) => {
            eprintln!("[review] desk of {} unread: {error}", task.id);
            return;
        }
    };
    let desk_owned = owner != crate::lead::SESSION_ID;
    if mode == VerifyMode::User {
        // Same bounded clock. The timeout changes only reminder state, never the verifier.
        let last = action == ReviewDue::Escalate;
        let n = state.review_nudges + 1;
        let envelope = crate::envelope::Envelope::new("review_due")
            .attr("task_id", &task.id)
            .attr("verifier", "user")
            .child(
                "note",
                crate::review_tools::human_review_prompt(&d.store, task, report),
            )
            .render();
        if desk_owned {
            if !tell_review_owner(
                d,
                task,
                &owner,
                &envelope,
                &format!("user-review:{}:{}:{n}", task.id, state.review_started_at),
            ) {
                return;
            }
        } else if super::autonomy::deliver_to_lead(d, envelope).await.is_err() {
            return;
        }
        let _ = d.store.modify_task_state(&task.id, &stamp, |s| {
            if s.review_started_at == state.review_started_at
                && s.review_nudges == state.review_nudges
            {
                if last {
                    s.review_escalated = true;
                } else {
                    s.review_nudges = n;
                }
            }
        });
        return;
    }
    let contract = crate::review_tools::review_checklist(&state.checklist);
    match action {
        ReviewDue::Nudge => {
            let nudges = state.review_nudges + 1;
            let tool = if desk_owned {
                "task.review"
            } else {
                "tasks.review"
            };
            let envelope = crate::envelope::Envelope::new("review_due")
                .attr("task_id", &task.id)
                .attr("title", &task.title)
                .attr("in_review_minutes", age_minutes.to_string())
                .child("report", format!("{report}{contract}"))
                .child("note", format!("No verdict has arrived. {tool} takes verdict approve, or changes with findings."))
                .render();
            if desk_owned {
                tell_review_owner(
                    d,
                    task,
                    &owner,
                    &envelope,
                    &format!("review-due:{}:{nudges}", task.id),
                );
            } else if super::autonomy::deliver_to_lead(d, envelope).await.is_err() {
                return;
            }
            let _ = d
                .store
                .modify_task_state(&task.id, &stamp, |s| s.review_nudges = nudges);
        }
        ReviewDue::Escalate if desk_owned => {
            let _ = d
                .store
                .modify_task_state(&task.id, &stamp, |s| s.review_escalated = true);
            let envelope = crate::envelope::Envelope::new("review_due")
                .attr("task_id", &task.id)
                .attr("title", &task.title)
                .attr("in_review_minutes", age_minutes.to_string())
                .attr("escalated", "true")
                .child("report", format!("{report}{contract}"))
                .child("note", "Still no verdict after every reminder. Decide now with task.review, or ask the user in your own words if only they can.")
                .render();
            tell_review_owner(
                d,
                task,
                &owner,
                &envelope,
                &format!("review-escalated:{}", task.id),
            );
        }
        ReviewDue::Escalate => {
            let _ = d
                .store
                .modify_task_state(&task.id, &stamp, |s| s.review_escalated = true);
            ask_user_for_verdict(d, task, "reminder");
        }
    }
}

/// Put a verdict to the user. `step` and the review round key the message, so a
/// replay asks nothing twice.
pub(super) fn ask_user_for_verdict(d: &Daemon, task: &Task, step: &str) {
    let round = d
        .store
        .task_state(&task.id)
        .ok()
        .flatten()
        .map(|s| s.review_rounds)
        .unwrap_or_default();
    let body = format!(
        "“{}” is waiting for your review. [Open task](task:{}) to approve it or request changes.",
        task.title, task.id
    );
    crate::coordination::reach::reach_with_key(
        &d.store,
        crate::lead::SESSION_ID,
        crate::coordination::reach::Kind::Question,
        &task.title,
        &body,
        false,
        None,
        Some(&task.id),
        Some(&format!("review-verdict:{}:{round}:{step}", task.id)),
        serde_json::Map::new(),
    );
}

/// A desk-owned task's review clock reaches its desk, never the user directly.
fn tell_review_owner(d: &Shared, task: &Task, desk: &str, body: &str, key: &str) -> bool {
    let mut extra = serde_json::Map::new();
    extra.insert("kind".into(), serde_json::json!("status"));
    extra.insert("auto".into(), serde_json::json!("review_due"));
    let from = if task.session_id.trim().is_empty() {
        ("agent", crate::lead::SESSION_ID)
    } else {
        ("session", task.session_id.as_str())
    };
    if let Err(error) = d.store.send_direct_message_typed(
        from,
        ("agent", desk),
        body,
        key,
        &chrono::Utc::now().to_rfc3339(),
        None,
        None,
        Some(&task.id),
        extra,
    ) {
        eprintln!("[review] review_due for {} to {desk}: {error}", task.id);
        return false;
    }
    true
}

async fn start_review(d: &Daemon, task: &Task, state: &TaskState, now: &str) {
    let workspace = crate::session::state_path_for_id(&task.session_id)
        .and_then(|p| crate::session::read_session_meta(&p))
        .map(|s| std::path::PathBuf::from(s.workspace));
    let Some(workspace) = workspace else {
        crate::review_tools::escalate(
            &d.store,
            &task.id,
            "no reviewer could start: the work session's workspace is gone",
            now,
        );
        return;
    };
    if let Some(member) = crate::review_tools::seated_reviewer(&d.store, task) {
        crate::members::seat_holder(&d.store, task);
        match crate::members::seat(&d.store, task, &member.agent_id, now) {
            Ok(session) => {
                let brief = review_brief(task, state, &workspace, true);
                let envelope = crate::envelope::Envelope::new("review_request")
                    .attr("task_id", &task.id)
                    .attr("round", (state.review_rounds + 1).to_string())
                    .child("note", "You are the reviewer seated on this task, in your own conversation. Only your approval finishes the work. The worker is reachable in the room with message.task (`to`).")
                    .child("brief", &brief)
                    .render();
                let sent = d.deliver(&session, LoopInput::UserMessage(envelope)).await;
                review_started(d, task, now, sent);
            }
            Err(error) => crate::review_tools::escalate(
                &d.store,
                &task.id,
                &format!(
                    "the seated reviewer {} couldn't start: {error}; check the work and tasks.review yourself.",
                    member.agent_id
                ),
                now,
            ),
        }
        return;
    }
    let Some(reviewer) = pick_reviewer(d, task) else {
        crate::review_tools::escalate(
            &d.store,
            &task.id,
            "this task has no agent to review it; check the work and tasks.review yourself",
            now,
        );
        return;
    };
    let profile = d.store.agent_profile(&reviewer).ok().flatten();
    let spec = LaneSpawn {
        title: format!("Review: {}", task.title),
        brief: review_brief(task, state, &workspace, false),
        read_only: true,
        agent: Some(reviewer),
        profile,
        paths: Vec::new(),
    };
    let sent = d
        .deliver(&task.session_id, LoopInput::SpawnLane(spec))
        .await;
    review_started(d, task, now, sent);
}

/// Start the review clock only for a reviewer that was reached.
fn review_started(
    d: &Daemon,
    task: &Task,
    now: &str,
    sent: Result<super::DeliveryOutcome, String>,
) {
    match sent {
        Ok(_) => {
            let _ = d
                .store
                .modify_task_state(&task.id, now, |s| s.review_started_at = now.to_string());
        }
        Err(error) => crate::review_tools::escalate(
            &d.store,
            &task.id,
            &format!("no reviewer could start: {error}; check the work and tasks.review yourself"),
            now,
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::PendingReport;

    #[test]
    fn the_review_brief_lists_files_and_points_at_the_diff_and_room() {
        let dir = tempfile::tempdir().unwrap();
        let run = |args: &[&str]| {
            assert!(
                std::process::Command::new("git")
                    .arg("-C")
                    .arg(dir.path())
                    .args(args)
                    .output()
                    .unwrap()
                    .status
                    .success()
            )
        };
        run(&["init", "-q", "-b", "main"]);
        run(&["config", "user.email", "t@t"]);
        run(&["config", "user.name", "t"]);
        std::fs::write(dir.path().join("a.txt"), "one\n").unwrap();
        run(&["add", "-A"]);
        run(&["commit", "-qm", "base"]);
        let base = crate::task_state_tools::head_rev(dir.path()).unwrap();
        std::fs::write(dir.path().join("a.txt"), "two\n").unwrap();
        let task = Task::filed_by_human(
            "r1".into(),
            "Fix a".into(),
            "d".into(),
            "s".into(),
            0,
            "2026-01-01T00:00:00Z".into(),
        );
        let mut state = TaskState::seeded(&task);
        state.dispatch_rev = base;
        state.pending_report = Some(PendingReport {
            summary: "changed a".into(),
            artifacts: vec![],
        });
        state.checklist = crate::coordination::checklist::TaskChecklist::new(
            &(1..=15)
                .map(|n| format!("Check outcome {n} in full"))
                .collect::<Vec<_>>(),
            "t",
        )
        .unwrap();
        state.checklist.items[0].removed = true;
        state.held_checklist_revision = Some(state.checklist.revision);
        let brief = review_brief(&task, &state, dir.path(), true);
        for needle in [
            "<task_ledger version=\"1\">",
            "worker's report:\nchanged a",
            "a.txt",
            "thread_id `task:r1`",
            "task.review (task_id r1, checklist_revision 1)",
            "Check outcome 15 in full",
            "Checklist",
        ] {
            assert!(brief.contains(needle), "missing {needle}: {brief}");
        }
        assert!(
            !brief.contains("Check outcome 1 in full") && !brief.contains("+two"),
            "the diff itself stays out of the brief: {brief}"
        );
    }

    #[test]
    fn review_due_nudges_once_per_timeout_then_goes_to_the_user() {
        let now = chrono::Utc::now();
        let t = crate::review_tools::REVIEW_TIMEOUT_SECS;
        let mut state = crate::coordination::TaskState::default();
        state.review_started_at = (now - chrono::Duration::seconds(t + 1)).to_rfc3339();
        assert_eq!(review_due_action(&state, now), Some(ReviewDue::Nudge));
        // A restart inside the next window must not re-fire: the nudge count
        // is what the ledger persisted.
        state.review_nudges = 1;
        state.review_started_at = (now - chrono::Duration::seconds(t + t / 2)).to_rfc3339();
        assert_eq!(review_due_action(&state, now), None);
        state.review_started_at = (now - chrono::Duration::seconds(2 * t + 1)).to_rfc3339();
        assert_eq!(review_due_action(&state, now), Some(ReviewDue::Nudge));
        state.review_nudges = 3;
        state.review_started_at = (now - chrono::Duration::seconds(4 * t + 1)).to_rfc3339();
        assert_eq!(review_due_action(&state, now), Some(ReviewDue::Escalate));
        state.review_escalated = true;
        assert_eq!(review_due_action(&state, now), None);
    }

    #[tokio::test]
    async fn human_review_clock_reminds_the_desk_of_the_exact_ask_without_deciding() {
        use crate::coordination::{LOCAL_HUMAN_ID, desk_inbox::NewDeskEvent};
        let d = std::sync::Arc::new(super::super::tests::test_daemon());
        let now = chrono::Utc::now();
        let start = (now - chrono::Duration::hours(4)).to_rfc3339();
        let mut task = Task::filed_by_human(
            "needs-review".into(),
            "Inspect the build".into(),
            "Check the result".into(),
            "build-session".into(),
            0,
            start.clone(),
        );
        task.created_by_kind = "agent".into();
        task.created_by_id = "builder".into();
        task.status = TaskStatus::InReview;
        d.store.create_task(&task).unwrap();
        let origin = d
            .store
            .send_direct_message(
                ("human", LOCAL_HUMAN_ID),
                ("agent", "builder"),
                "Can I check the build myself?",
                "request",
                &start,
            )
            .unwrap();
        let event = d
            .store
            .enqueue_desk_event(
                &NewDeskEvent {
                    agent_id: "builder".into(),
                    kind: "dm".into(),
                    thread_id: Some(origin.thread_id.clone()),
                    reply_thread: Some("human".into()),
                    source_ref: Some(origin.event_id.clone()),
                    summary: "Can I check the build myself?".into(),
                    ..Default::default()
                },
                &start,
            )
            .unwrap();
        d.store
            .with_connection(|c| {
                c.execute(
                    "UPDATE desk_inbox SET settled_via='task.start', settled_link=?1 WHERE id=?2",
                    rusqlite::params![task.id, event.id],
                )
            })
            .unwrap();
        let state = d
            .store
            .modify_task_state(&task.id, &start, |s| {
                s.verify_mode = Some(VerifyMode::User);
                s.review_started_at = start.clone();
                s.review_nudges = MAX_REVIEW_NUDGES;
                s.pending_report = Some(PendingReport {
                    summary: "Build ready for inspection".into(),
                    artifacts: vec![],
                });
            })
            .unwrap();
        assert_eq!(
            Some(origin.thread_id.clone()),
            d.store.task_review_origin("builder", &task.id).unwrap()
        );
        review_due(&d, &task, &state, VerifyMode::User, now).await;
        let after = d.store.task_state(&task.id).unwrap().unwrap();
        assert_eq!(
            crate::review_tools::review_route(&d.store, &task, &after),
            VerifyMode::User
        );
        assert!(review_due_action(&after, now).is_none());
        assert_eq!(
            d.store.get_task(&task.id).unwrap().unwrap().status,
            TaskStatus::InReview
        );
        // No automatic post in the user's chat. Its owning desk alone gets one reminder with proof and the original destination.
        assert_eq!(
            d.store
                .events_for_thread(&origin.thread_id, 0, 20)
                .unwrap()
                .len(),
            1
        );
        let desk_thread = crate::coordination::direct_thread_id(
            ("session", &task.session_id),
            ("agent", "builder"),
        );
        let reminders = d.store.events_for_thread(&desk_thread, 0, 20).unwrap();
        assert_eq!(reminders.len(), 1);
        let body = reminders[0].payload["body"].as_str().unwrap();
        assert!(
            body.contains(&origin.thread_id)
                && body.contains("task:needs-review")
                && body.contains("Build ready for inspection")
        );
        // Without the original message the desk may not substitute an address provided by an agent.
        d.store
            .with_connection(|c| {
                c.execute(
                    "UPDATE desk_inbox SET source_ref=NULL WHERE id=?1",
                    [&event.id],
                )
            })
            .unwrap();
        d.store.set_task_requester(&task.id, "human").unwrap();
        assert!(
            d.store
                .task_review_origin("builder", &task.id)
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn an_owner_verdict_on_a_user_filed_task_goes_to_its_desk_or_else_the_user() {
        use crate::coordination::LOCAL_HUMAN_ID;
        for (kind, seated, escalated) in [
            ("human", true, false),
            ("human", true, true),
            ("human", false, false),
            ("human", false, true),
            ("agent", false, false),
        ] {
            let case = format!("{kind}, seated {seated}, escalated {escalated}");
            let d = std::sync::Arc::new(super::super::tests::test_daemon());
            let mut lead =
                super::super::direct::tests::fake_session(&d, crate::lead::SESSION_ID).await;
            let now = chrono::Utc::now();
            let start = (now - chrono::Duration::hours(1)).to_rfc3339();
            let mut task = Task::filed_by_human(
                "uf1".into(),
                "Check it".into(),
                "d".into(),
                "work-1".into(),
                0,
                start.clone(),
            );
            if kind == "agent" {
                task.created_by_kind = "agent".into();
                task.created_by_id = "rook".into();
            }
            task.status = TaskStatus::InReview;
            d.store.create_task(&task).unwrap();
            d.store
                .create_agent(&crate::coordination::types::Agent {
                    id: "rook".into(),
                    display_name: "rook".into(),
                    handle: "rook".into(),
                    kind: crate::coordination::types::AgentKind::Worker,
                    status: crate::coordination::types::AgentStatus::Active,
                    capabilities: vec![],
                })
                .unwrap();
            if seated {
                d.store
                    .add_task_agent_full("uf1", "rook", "implementer", None, "", "active", &start)
                    .unwrap();
            }
            let mode = if escalated { VerifyMode::Reviewer } else { VerifyMode::Lead };
            d.store
                .modify_task_state("uf1", &start, |s| {
                    s.verify_mode = Some(mode);
                    s.review_started_at = start.clone();
                })
                .unwrap();
            if escalated {
                crate::review_tools::escalate(&d.store, "uf1", "no verdict in time", &start);
            } else {
                d.store
                    .update_task_in("uf1", &start, |t| t.notify_once("in_review", "Ready"))
                    .unwrap();
            }
            let asked = || {
                let thread = crate::coordination::direct_thread_id(
                    ("agent", crate::lead::SESSION_ID),
                    ("human", LOCAL_HUMAN_ID),
                );
                d.store.events_for_thread(&thread, 0, 20).unwrap().len()
            };
            let desk = seated || kind == "agent";
            super::super::lead::deliver_lead_reports(&d).await;
            super::super::lead::deliver_lead_reports(&d).await;
            let rows = d.store.list_open_desk_events("rook", 9).unwrap().len();
            assert_eq!((rows, asked()), (usize::from(desk), usize::from(!desk)), "{case}");

            let task = d.store.get_task("uf1").unwrap().unwrap();
            let state = d.store.task_state("uf1").unwrap().unwrap();
            review_due(&d, &task, &state, VerifyMode::Lead, now).await;
            let nudged = crate::coordination::direct_thread_id(
                ("session", "work-1"),
                ("agent", "rook"),
            );
            let nudges = d.store.events_for_thread(&nudged, 0, 9).unwrap().len();
            assert_eq!(nudges, usize::from(desk && !escalated), "{case}");
            assert_eq!(asked(), usize::from(!desk), "{case}");
            if !desk && !escalated {
                let late = now + chrono::Duration::hours(24);
                for _ in 0..4 {
                    let state = d.store.task_state("uf1").unwrap().unwrap();
                    review_due(&d, &task, &state, VerifyMode::Lead, late).await;
                }
                assert_eq!(asked(), 2, "one reminder at the end: {case}");
            }
            assert!(lead.try_recv().is_err(), "Lead is not brought in: {case}");
        }
    }

    #[test]
    fn review_nudges_survive_a_store_round_trip() {
        let store = crate::store::Store::open_in_memory().unwrap();
        let task = Task::filed_by_human(
            "rd1".into(),
            "T".into(),
            "d".into(),
            "s1".into(),
            0,
            "2026-01-01T00:00:00Z".into(),
        );
        store.create_task(&task).unwrap();
        store
            .modify_task_state("rd1", "t", |s| {
                s.review_nudges = 2;
                s.review_started_at =
                    (chrono::Utc::now() - chrono::Duration::seconds(2 * 60 * 60)).to_rfc3339();
            })
            .unwrap();
        let state = store.task_state("rd1").unwrap().unwrap();
        assert_eq!(state.review_nudges, 2);
        let now = chrono::Utc::now();
        // 2h in with 2 nudges recorded: inside the third window, nothing due.
        assert_eq!(review_due_action(&state, now), None);
    }
}
