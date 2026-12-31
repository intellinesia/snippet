//! The verification gate: where a done report goes, the
//! hand-off to a reviewer, and the verdict that completes or reopens the task.

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::coordination::{PendingReport, Task, TaskResult, TaskStatus, VerifyMode};
use crate::llm::NativeToolDefinition;
use crate::store::Store;
use crate::tools::{Tool, ToolContext, ToolError, ToolResult};

/// Reviews that may send work back before every later report goes to Lead.
pub const REVIEW_CHANGE_ROUNDS: u32 = 1;

/// Rounds with a seated reviewer before the disagreement goes to Lead.
pub const SEATED_REVIEW_ROUNDS: u32 = 4;

/// A reviewer silent for this long is replaced by Lead.
pub const REVIEW_TIMEOUT_SECS: i64 = 45 * 60;

fn clip(text: &str, max: usize) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.chars().count() <= max {
        flat
    } else {
        format!("{}…", flat.chars().take(max).collect::<String>())
    }
}

/// Who verifies the next report on this task.
pub fn route(state: &crate::coordination::TaskState) -> VerifyMode {
    match state.effective_mode() {
        VerifyMode::Reviewer if state.review_rounds >= REVIEW_CHANGE_ROUNDS => VerifyMode::Lead,
        mode => mode,
    }
}

/// The member seated to review this task, unless it holds the turn itself.
pub fn seated_reviewer(store: &Store, task: &Task) -> Option<crate::coordination::TaskAgent> {
    store
        .list_task_agents(&task.id)
        .ok()?
        .into_iter()
        .find(|m| m.role == "reviewer" && m.removed_at.is_none() && m.status != "active")
}

/// Who verifies this task's next report. A seated reviewer outranks the ledger's
/// agent mode. Human review always takes precedence.
pub fn review_route(
    store: &Store,
    task: &Task,
    state: &crate::coordination::TaskState,
) -> VerifyMode {
    if state.verify_mode == Some(VerifyMode::User) {
        return state.effective_mode();
    }
    if state.review_escalated && task.status == TaskStatus::InReview {
        return VerifyMode::Lead;
    }
    if seated_reviewer(store, task).is_none() {
        let reviewer_reports = store
            .list_task_agents(&task.id)
            .unwrap_or_default()
            .iter()
            .any(|m| m.role == "reviewer" && m.status == "active" && m.removed_at.is_none());
        return if reviewer_reports {
            VerifyMode::SelfCheck
        } else {
            route(state)
        };
    }
    if state.review_rounds >= SEATED_REVIEW_ROUNDS {
        VerifyMode::Lead
    } else {
        VerifyMode::Reviewer
    }
}

/// Check a done report against the ledger. `Ok(None)`: complete it now.
/// `Ok(Some(mode))`: hold it for that verifier.
pub fn gate_done(store: &Store, task: &Task, now: &str) -> Result<Option<VerifyMode>, ToolError> {
    let state = store
        .task_state(&task.id)
        .map_err(|e| ToolError::msg(format!("read ledger: {e}")))?
        .ok_or_else(|| ToolError::msg("task has no ledger"))?;
    crate::task_state_tools::sync_changed_files(store, task, now);
    let mode = review_route(store, task, &state);
    Ok((mode != VerifyMode::SelfCheck).then_some(mode))
}

/// The desk carries the question back; it never substitutes its own verdict.
pub(crate) fn human_review_prompt(store: &Store, task: &Task, report: &str) -> String {
    let route = store.task_review_origin(&task.notification_target(), &task.id).ok().flatten()
        .map(|thread| format!("In the original conversation ({thread}), show the result and an accessible evidence link or the task link. Ask the requester to approve or request changes in the task, then wait; don't repeat an unanswered ask."))
        .unwrap_or_else(|| "No original human chat was verified. Leave the task pending for the requester’s review; don’t send the report to a guessed destination.".to_owned());
    format!(
        "Human review: [open task](task:{}). {route}\nWorker’s report: {report}",
        task.id
    )
}

/// The verifier may be a read-only lane without checklist tool access.
pub(crate) fn review_checklist(
    checklist: &crate::coordination::checklist::TaskChecklist,
) -> String {
    if checklist.untouched() {
        return String::new();
    }
    let mut out = format!(
        "\n\nRequired outcomes (checklist_revision={}):",
        checklist.revision
    );
    for item in checklist.items.iter().filter(|i| !i.removed) {
        out.push_str(&format!("\n- {}", item.text));
    }
    out
}

/// Hold a finished report for its verifier: the task moves to `in_review`.
pub fn submit_for_review(
    ctx: &ToolContext,
    store: &Store,
    task: &Task,
    mode: VerifyMode,
    summary: &str,
    artifacts: &[String],
    now: &str,
    checklist_revision: Option<u64>,
) -> Result<Task, ToolError> {
    let by_mc = matches!(mode, VerifyMode::Lead | VerifyMode::User);
    let instructions = if mode == VerifyMode::User {
        Some(human_review_prompt(store, task, summary))
    } else if by_mc {
        let list = store
            .task_checklist(&task.id)
            .map_err(|e| ToolError::msg(e.to_string()))?;
        Some(format!(
            "{summary}{}\nCheck the result against these outcomes and the scope, then give your verdict.",
            review_checklist(&list)
        ))
    } else {
        None
    };
    let (updated, _) = store
        .hold_task_report(
            &task.id,
            now,
            crate::mission_tools::checklist_reporter(ctx),
            checklist_revision,
            &PendingReport {
                summary: summary.into(),
                artifacts: artifacts.to_vec(),
            },
            false,
            by_mc,
            |t| {
                if let Some(instructions) = &instructions {
                    t.notify_once("in_review", instructions);
                }
            },
        )
        .map_err(|e| ToolError::msg(format!("update task: {e}")))?;
    post_room(
        ctx,
        store,
        &updated,
        "task.in_review",
        &format!("Submitted for review ({}).", mode.as_str()),
    );
    Ok(updated)
}

fn post_room(ctx: &ToolContext, store: &Store, task: &Task, event_type: &str, body: &str) {
    let author = ctx.agent_id().unwrap_or("reviewer").to_string();
    let payload =
        crate::coordination_tools::stamp_origin(ctx, json!({"body": body, "task_id": task.id}));
    room_event(
        store,
        task,
        event_type,
        "agent",
        &author,
        payload,
        &chrono::Utc::now().to_rfc3339(),
    );
}

/// One event in the task's room, persisted, pushed to devices and queued as a
/// wake for its participants.
pub(crate) fn room_event(
    store: &Store,
    task: &Task,
    event_type: &str,
    actor_kind: &str,
    actor_id: &str,
    payload: Value,
    created_at: &str,
) {
    let event = crate::coordination::types::CoordinationEvent {
        event_id: uuid::Uuid::new_v4().to_string(),
        thread_id: task.thread_id.clone(),
        partition_key: format!("thread:{}", task.thread_id),
        sequence: 0,
        event_type: event_type.into(),
        actor_kind: actor_kind.into(),
        actor_id: actor_id.into(),
        payload_version: 1,
        payload,
        causation_id: None,
        correlation_id: Some(task.id.clone()),
        idempotency_key: uuid::Uuid::new_v4().to_string(),
        created_at: created_at.to_string(),
    };
    if let Ok(saved) = store.append_event(&event) {
        crate::session::emit_device_event(
            json!({"kind": "coordination_event", "event": saved.clone()}),
        );
        crate::serve::queue_coordination_wake(store, saved);
    }
}

/// A worker re-reports while its task is still in review: the new report
/// replaces the pending one, the round count and review clock restart, and the
/// room hears that the earlier report was superseded.
pub fn supersede_report(
    ctx: &ToolContext,
    store: &Store,
    task: &Task,
    summary: &str,
    artifacts: &[String],
    now: &str,
    checklist_revision: Option<u64>,
) -> Result<Task, ToolError> {
    let (updated, changed) = store
        .hold_task_report(
            &task.id,
            now,
            crate::mission_tools::checklist_reporter(ctx),
            checklist_revision,
            &PendingReport {
                summary: summary.into(),
                artifacts: artifacts.to_vec(),
            },
            true,
            true,
            |t| {
                t.notify_once(
                    "report_superseded",
                    &format!("{summary}\nThe worker re-reported while the task was in review."),
                );
            },
        )
        .map_err(|e| ToolError::msg(format!("supersede report: {e}")))?;
    if !changed {
        return Ok(updated);
    }
    let rounds = store
        .task_state(&task.id)
        .map_err(|e| ToolError::msg(e.to_string()))?
        .unwrap_or_default()
        .review_rounds;
    post_room(
        ctx,
        store,
        &updated,
        "task.report_superseded",
        &format!("New report supersedes the pending one (review round {rounds}).\n{summary}"),
    );
    Ok(updated)
}

/// Hand a review the reviewer cannot give to Lead. The task stays in
/// review with its report, because silence is not a verdict.
pub fn escalate(store: &Store, task_id: &str, reason: &str, now: &str) {
    let state = store
        .modify_task_state(task_id, now, |s| s.review_escalated = true)
        .ok();
    let report = state
        .and_then(|s| s.pending_report)
        .map(|r| r.summary)
        .unwrap_or_default();
    let message = if report.is_empty() {
        reason.to_string()
    } else {
        format!("{reason}\nworker's report:\n{report}")
    };
    let _ = store.update_task_in(task_id, now, |t| {
        if t.status == TaskStatus::InReview {
            t.notify_once("review_escalated", &message);
        }
    });
}

#[derive(Clone, Copy)]
pub(crate) enum VerdictBy<'a> {
    Human,
    Agent(&'a str),
}
impl<'a> VerdictBy<'a> {
    fn label(self) -> &'a str {
        match self {
            Self::Human => "user",
            Self::Agent(id) => id,
        }
    }
}

/// Complete a task from the report it held for review.
pub(crate) fn approve_pending(
    ctx: &ToolContext,
    store: &Store,
    task: &Task,
    state: &crate::coordination::TaskState,
    authority: VerdictBy<'_>,
    decision: &str,
    now: String,
) -> Result<Task, ToolError> {
    let by = authority.label();
    let pending = state
        .pending_report
        .clone()
        .ok_or_else(|| ToolError::msg("no report is waiting for review"))?;
    let result = TaskResult {
        summary: pending.summary.clone(),
        artifacts: pending.artifacts.iter().map(Into::into).collect(),
        authoritative: true,
    };
    let done = store
        .complete_reviewed_task(
            &task.id,
            result,
            &now,
            matches!(authority, VerdictBy::Human),
            state.held_checklist_revision,
        )
        .map_err(|e| ToolError::msg(format!("complete task: {e}")))?;
    let patch = crate::coordination::StatePatch {
        add_decisions: vec![decision.to_string()],
        ..Default::default()
    };
    let _ = store.patch_task_state(&task.id, &patch, None, by, &now);
    if let Some(workspace) = crate::members::task_workspace(store, task) {
        crate::members::close_turn(store, task, &workspace, &now);
    }
    crate::mission_tools::announce_report(
        ctx,
        store,
        &done,
        TaskStatus::Done,
        &pending.summary,
        now,
    );
    Ok(done)
}

pub fn revision_envelope(
    task: &Task,
    state: &crate::coordination::TaskState,
    feedback: &str,
    by: &str,
) -> String {
    let envelope = crate::envelope::Envelope::new("lead_task")
        .attr("task_id", &task.id)
        .attr("title", &task.title)
        .attr("revision", state.revision.to_string())
        .attr(
            "requested_by",
            format!("agent {by} (your finished work reopened, same session)"),
        )
        .child(
            "previous_result",
            state
                .previous_result
                .as_ref()
                .map(|p| p.summary.as_str())
                .unwrap_or(""),
        )
        .child("feedback", feedback)
        .child(
            "note",
            format!(
                "The task is back with you in this session. task.report (task_id {}) reports it again, with evidence for each acceptance criterion.",
                task.id
            ),
        )
        .render();
    crate::envelope::insert_before_child(&envelope, "note", &state.render(false))
}

/// Reopen a done task in its own session with the reviewer's or Mission
/// Control's feedback, and the previous result in the envelope.
pub fn revise_task(
    store: &Store,
    task_id: &str,
    feedback: &str,
    by: &str,
    now: &str,
) -> Result<Task, ToolError> {
    let feedback = feedback.trim();
    if feedback.is_empty() {
        return Err(ToolError::msg("revise needs feedback: say what to change"));
    }
    let before = store
        .get_task(task_id)
        .map_err(|e| ToolError::msg(e.to_string()))?
        .ok_or_else(|| ToolError::msg(format!("no task `{task_id}`")))?;
    let reopened = store
        .reopen_for_revision(task_id, now)
        .map_err(|e| ToolError::msg(e.to_string()))?;
    let back = crate::members::working_session(store, &reopened);
    let reopened = store
        .update_task_in(task_id, now, |t| t.reporting_session = Some(back.clone()))
        .map_err(|e| ToolError::msg(e.to_string()))?;
    if let Some(holder) = reopened_holder(store, task_id)
        && let Some(workspace) = crate::members::task_workspace(store, &reopened)
    {
        let snap = serde_json::to_string(&crate::members::snapshot(&workspace)).unwrap_or_default();
        let _ = store.open_turn(task_id, &holder, &back, &snap, now);
    }
    let previous = before.result.as_ref().map(|r| PendingReport {
        summary: r.summary.clone(),
        artifacts: r
            .artifacts
            .iter()
            .map(|p| p.display().to_string())
            .collect(),
    });
    let state = store
        .modify_task_state(task_id, now, |s| {
            s.revision += 1;
            s.previous_result = previous.clone();
            s.review_rounds = 0;
            s.review_findings.clear();
            s.review_started_at.clear();
            s.review_escalated = false;
            s.pending_report = None;
            s.held_checklist_revision = None;
        })
        .map_err(|e| ToolError::msg(e.to_string()))?;
    let patch = crate::coordination::StatePatch {
        add_decisions: vec![format!(
            "revision {} requested: {}",
            state.revision,
            clip(feedback, 300)
        )],
        ..Default::default()
    };
    let _ = store.patch_task_state(task_id, &patch, None, by, now);
    let state = store.task_state(task_id).ok().flatten().unwrap_or(state);
    let envelope = revision_envelope(&reopened, &state, feedback, by);
    store
        .send_task_notice(
            ("agent", by),
            &back,
            &reopened.id,
            "task_brief",
            &envelope,
            now,
        )
        .map_err(|e| ToolError::msg(format!("send revision: {e}")))?;
    Ok(reopened)
}

fn reopened_holder(store: &Store, task_id: &str) -> Option<String> {
    store
        .list_task_agents(task_id)
        .ok()?
        .into_iter()
        .find(|m| m.status == "active" && m.removed_at.is_none())
        .map(|m| m.agent_id)
}

#[derive(Deserialize)]
struct SubmitReviewArgs {
    takeover_reason: Option<String>,
    #[serde(default)]
    checklist_revision: Option<u64>,
    #[serde(default)]
    task_id: Option<String>,
    verdict: String,
    #[serde(default)]
    findings: Vec<String>,
}

pub struct SubmitReview;
#[async_trait]
impl Tool for SubmitReview {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "submit_review".into(),
            description: "Give a verdict only when you hold review. Approve or request changes with findings; human review stays with the requester.".into(),
            input_schema: json!({"type":"object","properties":{
                "task_id":{"type":"string","description":"Defaults to the task in review in the session you review for."},
                "verdict":{"type":"string","enum":["approve","changes"]},
                "checklist_revision":{"type":"integer","minimum":0,"description":"For a checklist task, the revision you reviewed."},
                "findings":{"type":"array","items":{"type":"string"},"description":"For changes: each problem with file:line and what to do. For approve: optional notes."}
            },"required":["verdict"]}),
        }
    }
    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let tool_name = if ctx.is_lead() {
            "tasks.review"
        } else if ctx.lane_origin().is_some() {
            "submit_review"
        } else {
            "task.review"
        };
        let args: SubmitReviewArgs = serde_json::from_value(arguments)
            .map_err(|e| ToolError::msg(format!("{tool_name} arguments: {e}")))?;
        let approve = match args.verdict.as_str() {
            "approve" => true,
            "changes" => false,
            other => {
                return Err(ToolError::msg(format!(
                    "verdict must be approve or changes, got `{other}`"
                )));
            }
        };
        let findings: Vec<String> = args
            .findings
            .iter()
            .map(|f| f.trim().to_string())
            .filter(|f| !f.is_empty())
            .collect();
        if !approve && findings.is_empty() {
            return Err(ToolError::msg("changes needs findings: say what to fix"));
        }
        let store = ctx
            .store()
            .map_err(|e| ToolError::msg(format!("open store: {e}")))?;
        let canonical = |id: &str| crate::conversations::canonical_session_id(id);
        let is_mc = ctx.lane_origin().is_none()
            && (ctx.agent_id() == Some(crate::lead::SESSION_ID)
                || ctx
                    .durable_session_id()
                    .is_some_and(|s| canonical(s) == crate::lead::SESSION_ID));
        let seat = ctx
            .durable_session_id()
            .filter(|_| ctx.lane_origin().is_none())
            .and_then(|s| store.member_by_session(s).ok().flatten())
            .filter(|m| m.role == "reviewer");
        let task = match args
            .task_id
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
        {
            Some(id) => store
                .get_task(id)
                .map_err(|e| ToolError::msg(e.to_string()))?
                .ok_or_else(|| ToolError::msg(format!("no task `{id}`")))?,
            None if seat.is_some() => {
                let id = seat.as_ref().map(|m| m.task_id.clone()).unwrap_or_default();
                store
                    .get_task(&id)
                    .map_err(|e| ToolError::msg(e.to_string()))?
                    .ok_or_else(|| ToolError::msg(format!("no task `{id}`")))?
            }
            None => {
                let origin = ctx
                    .lane_origin()
                    .map(|(s, _)| canonical(s))
                    .ok_or_else(|| ToolError::msg("name a task_id"))?;
                store
                    .list_tasks(None, Some(&TaskStatus::InReview))
                    .map_err(|e| ToolError::msg(e.to_string()))?
                    .into_iter()
                    .find(|t| canonical(&t.session_id) == origin)
                    .ok_or_else(|| ToolError::msg("no task is in review for this session"))?
            }
        };
        if task.status.is_terminal() {
            return Ok(ToolResult::success(
                json!({"task_id": task.id, "status": task.status.as_str()}),
            ));
        }
        let state = store
            .task_state(&task.id)
            .map_err(|e| ToolError::msg(e.to_string()))?
            .unwrap_or_default();
        let mode = review_route(&store, &task, &state);
        if mode == VerifyMode::User {
            return Err(ToolError::msg(
                crate::store::StoreError::HumanReviewRequired(task.id.clone()).to_string(),
            ));
        }
        state
            .check_reviewed_revision(args.checklist_revision)
            .map_err(|e| ToolError::msg(e.to_string()))?;
        let owner = store
            .task_desk(&task)
            .map_err(|e| ToolError::msg(format!("lookup task desk: {e}")))?;
        let desk_holds = ctx.lane_origin().is_none()
            && ctx
                .durable_session_id()
                .and_then(|s| s.strip_prefix("inbox-"))
                .is_some_and(|desk| owner.as_deref() == Some(desk));
        let holds_lead_review = (is_mc || desk_holds) && mode == VerifyMode::Lead;
        // An owner's verdict is Lead's only on Lead's own task.
        if holds_lead_review
            && !desk_holds
            && (approve || task.status == TaskStatus::InReview)
        {
            crate::mission_tools::guard_task_change(
                ctx,
                &store,
                &task.id,
                "review",
                args.takeover_reason.as_deref(),
            )?;
        }
        if task.status != TaskStatus::InReview {
            if holds_lead_review && approve {
                let now = chrono::Utc::now().to_rfc3339();
                let note = if findings.is_empty() {
                    String::new()
                } else {
                    format!(" Notes: {}", findings.join("; "))
                };
                let done = approve_pending(
                    ctx,
                    &store,
                    &task,
                    &state,
                    VerdictBy::Agent(
                        owner
                            .as_deref()
                            .filter(|_| desk_holds)
                            .unwrap_or(crate::lead::SESSION_ID),
                    ),
                    &format!("approved by the review owner.{note}"),
                    now,
                )?;
                return Ok(ToolResult::success(
                    json!({"task_id": done.id, "status": "done"}),
                ));
            }
            return Err(ToolError::msg(format!(
                "task `{}` is {}, not in review",
                task.id, task.status
            )));
        }
        let seated_here = seat
            .as_ref()
            .filter(|m| m.task_id == task.id && m.status != "active");
        let reviewer = if holds_lead_review {
            owner
                .clone()
                .filter(|_| desk_holds)
                .unwrap_or_else(|| crate::lead::SESSION_ID.to_string())
        } else if let Some(member) = seated_here {
            if review_route(&store, &task, &state) != VerifyMode::Reviewer {
                return Err(ToolError::msg(format!(
                    "this review has used its rounds and is with the task's owner, {}, now",
                    owner.as_deref().unwrap_or("the user")
                )));
            }
            member.agent_id.clone()
        } else {
            let lane_of_worker = ctx
                .lane_origin()
                .is_some_and(|(s, _)| canonical(s) == canonical(&task.session_id));
            if !lane_of_worker
                || mode != VerifyMode::Reviewer
                || seated_reviewer(&store, &task).is_some()
            {
                return Err(ToolError::msg(
                    "only the reviewer of this task, or its owner once the review is with them, may give a verdict",
                ));
            }
            ctx.agent_id().unwrap_or("reviewer").to_string()
        };
        let now = chrono::Utc::now().to_rfc3339();
        let verdict = apply_verdict(
            ctx,
            &store,
            &task,
            &state,
            approve,
            &findings,
            VerdictBy::Agent(&reviewer),
            now,
        )?;
        if approve {
            return Ok(ToolResult::success(
                json!({"task_id": verdict.id, "status": "done"}),
            ));
        }
        Ok(ToolResult::success(json!({
            "task_id": verdict.id,
            "status": "in_progress",
            "sent_back_to": verdict.reporting_session,
        })))
    }
}

/// Apply a verdict on a task in review, recorded against `reviewer`: approve
/// completes it from the pending report; changes sends it back to the worker
/// with the findings. Shared by `submit_review` and the human verdict route.
pub(crate) fn apply_verdict(
    ctx: &ToolContext,
    store: &Store,
    task: &Task,
    state: &crate::coordination::TaskState,
    approve: bool,
    findings: &[String],
    authority: VerdictBy<'_>,
    now: String,
) -> Result<Task, ToolError> {
    let reviewer = authority.label();
    let human = matches!(authority, VerdictBy::Human);
    if !human && state.requires_human_verdict() {
        return Err(ToolError::msg(
            crate::store::StoreError::HumanReviewRequired(task.id.clone()).to_string(),
        ));
    }
    let approved = if approve {
        let note = if findings.is_empty() {
            String::new()
        } else {
            format!(" Notes: {}", findings.join("; "))
        };
        Some(approve_pending(
            ctx,
            store,
            task,
            state,
            authority,
            &format!("review approved.{note}"),
            now.clone(),
        )?)
    } else {
        None
    };
    let reopened = if approve {
        None
    } else {
        let worker = crate::members::working_session(store, task);
        Some(
            store
                .return_review_to_worker(&task.id, &now, worker, human, state, findings)
                .map_err(|e| ToolError::msg(format!("return review: {e}")))?,
        )
    };
    if reviewer != crate::lead::SESSION_ID {
        let verdict = if approve { "approved" } else { "sent back" };
        let summary = format!(
            "{} {verdict}: {} {}",
            task.id,
            task.title,
            findings.join("; ")
        );
        let _ = store.record_board_entry(
            reviewer,
            crate::coordination::BoardEntryKind::Noted,
            &crate::coordination::NewBoardEntry {
                session_id: Some(&task.session_id),
                workspace: None,
                summary: summary.trim(),
                correlation_id: Some(&task.id),
                created_at: &now,
            },
        );
    }
    let by = if human { "human" } else { reviewer };
    let at = chrono::DateTime::parse_from_rfc3339(&now)
        .map(|at| at.timestamp())
        .unwrap_or(0);
    room_event(
        store,
        task,
        "task.verdict",
        if human { "human" } else { "agent" },
        by,
        json!({
            "verdict": if approve { "approved" } else { "sent_back" },
            "by": by,
            "task_id": task.id,
            "task_title": task.title,
            "reason": findings.iter().map(|f| f.trim()).find(|f| !f.is_empty())
                .map(|f| f.chars().take(200).collect::<String>()),
            "findings_count": findings.len(),
            "at": at,
        }),
        &now,
    );
    if let Some(done) = approved {
        return Ok(done);
    }
    let rounds = state.review_rounds + 1;
    let patch = crate::coordination::StatePatch {
        add_decisions: vec![format!("review asked for changes (round {rounds})")],
        ..Default::default()
    };
    let _ = store.patch_task_state(&task.id, &patch, None, reviewer, &now);
    let state = store
        .task_state(&task.id)
        .map_err(|e| ToolError::msg(e.to_string()))?
        .unwrap_or_default();
    let reopened = reopened.ok_or_else(|| ToolError::msg("missing changes verdict"))?;
    post_room(
        ctx,
        store,
        &reopened,
        "task.review_findings",
        &format!(
            "{reviewer} sent the work back (round {rounds}):\n{}",
            findings.join("\n")
        ),
    );
    let envelope = crate::envelope::Envelope::new("review_findings")
        .attr("task_id", &task.id)
        .attr("title", &task.title)
        .attr("reviewer", reviewer)
        .attr("round", rounds.to_string())
        .child(
            "findings",
            findings
                .iter()
                .map(|f| format!("- {f}"))
                .collect::<Vec<_>>()
                .join("\n"),
        )
        .child(
            "note",
            format!(
                "The review sent this task back. task.report (task_id {}) reports it again.",
                task.id
            ),
        )
        .render();
    let envelope = {
        let mut ledger = state.clone();
        ledger.review_findings.clear();
        crate::envelope::insert_before_child(&envelope, "note", &ledger.render(false))
    };
    store
        .send_task_notice(
            ("agent", reviewer),
            reopened
                .reporting_session
                .as_deref()
                .unwrap_or(&task.session_id),
            &task.id,
            "task_brief",
            &envelope,
            &now,
        )
        .map_err(|e| ToolError::msg(format!("send findings: {e}")))?;
    Ok(reopened)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::StatePatch;
    use std::path::Path;

    fn seed(root: &Path, session: &str) -> (Store, Task) {
        let store = Store::open(root.join("snippet.db")).unwrap();
        let mut task = Task::filed_by_human(
            "rv1".into(),
            "T".into(),
            "Brief".into(),
            session.into(),
            0,
            "2026-01-01T00:00:00Z".into(),
        );
        task.status = TaskStatus::InProgress;
        task.reporting_session = Some(session.into());
        store.create_task(&task).unwrap();
        let patch = StatePatch {
            verify_mode: Some(VerifyMode::Reviewer),
            ..Default::default()
        };
        store
            .patch_task_state("rv1", &patch, None, "lead", "2026-01-01T00:00:01Z")
            .unwrap();
        (store, task)
    }

    #[tokio::test]
    async fn checklist_report_requires_current_scope_and_only_then_enters_review() {
        use crate::coordination::checklist::{Actor, Change, ChecklistStatus, TaskChecklist};
        use crate::mission_tools::ReportMissionTask;
        let dir = tempfile::tempdir().unwrap();
        let (store, _) = seed(dir.path(), "s1");
        let worker = ToolContext::new(dir.path())
            .unwrap()
            .with_durable_session_id("s1")
            .with_store_path(dir.path().join("snippet.db"));
        let lead = ToolContext::new(dir.path())
            .unwrap()
            .with_durable_session_id(crate::lead::SESSION_ID)
            .with_agent_id(crate::lead::SESSION_ID)
            .with_store_path(dir.path().join("snippet.db"));
        let lane = worker.clone().with_lane_origin("s1", "lane");
        let list = TaskChecklist::new(&["Confirm the receipt".into()], "t").unwrap();
        let item_id = list.items[0].id.clone();
        store
            .modify_task_state("rv1", "t", |s| s.checklist = list)
            .unwrap();
        let report = |rev| json!({"task_id":"rv1","status":"done","summary":"Receipt verified","checklist_revision":rev});
        let negative_report =
            |status| json!({"task_id":"rv1","status":status,"summary":"Service unreachable"});

        for status in ["blocked", "failed"] {
            let err = ReportMissionTask
                .execute(&lane, negative_report(status))
                .await
                .unwrap_err()
                .to_string();
            assert!(err.contains("lane cannot report"), "{err}");
            assert!(
                ReportMissionTask
                    .execute(&lead, negative_report(status))
                    .await
                    .is_err()
            );
        }

        let err = ReportMissionTask
            .execute(&worker, report(1))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("Confirm the receipt"), "{err}");
        let first = store.task_state("rv1").unwrap().unwrap();
        assert!(first.pending_report.is_none());
        assert_eq!(
            store.get_task("rv1").unwrap().unwrap().status,
            TaskStatus::InProgress
        );
        let (list, _) = store
            .checklist_call(
                "rv1",
                Actor::Session("s1"),
                Some(1),
                Some(Change::Progress {
                    id: item_id,
                    status: ChecklistStatus::Done,
                    note: None,
                }),
                "t2",
            )
            .unwrap();
        let rev = list.revision;
        assert!(ReportMissionTask.execute(&worker, report(1)).await.is_err());
        assert!(ReportMissionTask.execute(&lead, report(rev)).await.is_err());
        let err = ReportMissionTask
            .execute(&lane, report(rev))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("lane cannot report"), "{err}");
        assert!(
            store
                .move_task("rv1", TaskStatus::Done, "Can't skip reporting", "t2")
                .is_err()
        );

        let held = ReportMissionTask
            .execute(&worker, report(rev))
            .await
            .unwrap();
        assert_eq!(held.value["data"]["in_review"], "reviewer");
        assert_eq!(
            store
                .task_state("rv1")
                .unwrap()
                .unwrap()
                .held_checklist_revision,
            Some(rev)
        );
        assert!(ReportMissionTask.execute(&worker, report(1)).await.is_err());
        for status in ["blocked", "failed"] {
            let err = ReportMissionTask
                .execute(&worker, negative_report(status))
                .await
                .unwrap_err()
                .to_string();
            assert!(err.contains("already with its verifier"), "{err}");
        }
        assert_eq!(
            store.get_task("rv1").unwrap().unwrap().status,
            TaskStatus::InReview
        );
        assert_eq!(
            store
                .task_state("rv1")
                .unwrap()
                .unwrap()
                .pending_report
                .unwrap()
                .summary,
            "Receipt verified"
        );

        let retry = ReportMissionTask
            .execute(&worker, report(rev))
            .await
            .unwrap();
        assert_eq!(retry.value["data"]["in_review"], "reviewer");
        let mut replacement = report(rev);
        replacement["summary"] = json!("Different evidence");
        assert!(
            ReportMissionTask
                .execute(&worker, replacement)
                .await
                .is_err()
        );
        assert_eq!(store.task_state("rv1").unwrap().unwrap().review_rounds, 0);
        assert!(
            !store
                .events_for_thread(&Task::thread_for("rv1"), 0, 100)
                .unwrap()
                .iter()
                .any(|e| e.event_type == "task.report_superseded")
        );
        // A newer checklist can have another report with exactly the same words.
        // A verifier holding the old snapshot must not approve or reject the replacement.
        let task = store.get_task("rv1").unwrap().unwrap();
        let old = store.task_state("rv1").unwrap().unwrap();
        apply_verdict(
            &worker,
            &store,
            &task,
            &old,
            false,
            &["Clarify evidence".into()],
            VerdictBy::Human,
            "t3".into(),
        )
        .unwrap();
        let again = store.task_state("rv1").unwrap().unwrap().checklist.revision;
        assert_ne!(again, rev);
        ReportMissionTask
            .execute(&worker, report(again))
            .await
            .unwrap();
        let verdict_count = || {
            store
                .events_for_thread(&task.thread_id, 0, 100)
                .unwrap()
                .iter()
                .filter(|e| e.event_type == "task.verdict")
                .count()
        };
        let before_verdicts = verdict_count();
        for approve in [true, false] {
            assert!(
                apply_verdict(
                    &worker,
                    &store,
                    &task,
                    &old,
                    approve,
                    &["On the old version".into()],
                    VerdictBy::Human,
                    "t4".into()
                )
                .is_err()
            );
        }
        assert_eq!(
            store.get_task("rv1").unwrap().unwrap().status,
            TaskStatus::InReview
        );
        assert_eq!(verdict_count(), before_verdicts);
        let current = store.task_state("rv1").unwrap().unwrap();
        assert_eq!(
            apply_verdict(
                &worker,
                &store,
                &task,
                &current,
                true,
                &[],
                VerdictBy::Human,
                "t5".into()
            )
            .unwrap()
            .status,
            TaskStatus::Done
        );
    }

    #[test]
    fn a_done_report_goes_to_its_verifier() {
        let dir = tempfile::tempdir().unwrap();
        let (store, task) = seed(dir.path(), "s1");
        assert_eq!(
            gate_done(&store, &task, "2026-01-02T00:00:00Z").unwrap(),
            Some(VerifyMode::Reviewer)
        );
    }

    #[test]
    fn a_waiver_completes_without_review_and_one_round_escalates() {
        let dir = tempfile::tempdir().unwrap();
        let (store, task) = seed(dir.path(), "s1");
        store
            .modify_task_state("rv1", "t", |s| s.waiver = "user said skip".into())
            .unwrap();
        assert_eq!(gate_done(&store, &task, "t").unwrap(), None);
        store
            .modify_task_state("rv1", "t", |s| {
                s.waiver.clear();
                s.review_rounds = 1;
            })
            .unwrap();
        let state = store.task_state("rv1").unwrap().unwrap();
        assert_eq!(route(&state), VerifyMode::Lead);
        let bare = crate::coordination::TaskState::default();
        assert_eq!(bare.effective_mode(), VerifyMode::SelfCheck);
    }

    #[tokio::test]
    async fn reporting_done_holds_the_task_for_review_and_a_re_report_supersedes() {
        let dir = tempfile::tempdir().unwrap();
        let (store, _) = seed(dir.path(), "s1");
        let worker = ToolContext::new(dir.path())
            .unwrap()
            .with_durable_session_id("s1")
            .with_store_path(dir.path().join("snippet.db"));
        let report = |how: &str| json!({"task_id": "rv1", "status": "done", "scope": "fix a", "done": "all of it", "how": how});
        let refused = crate::mission_tools::ReportMissionTask
            .execute(&worker, json!({"task_id": "rv1", "status": "done"}))
            .await
            .unwrap_err()
            .to_string();
        assert!(refused.contains("say what happened"), "{refused}");
        let held = crate::mission_tools::ReportMissionTask
            .execute(&worker, report("ran the tests"))
            .await
            .unwrap();
        assert_eq!(held.value["data"]["in_review"], "reviewer");
        assert_eq!(
            store.get_task("rv1").unwrap().unwrap().status,
            TaskStatus::InReview
        );
        let task = store.get_task("rv1").unwrap().unwrap();
        let again = crate::mission_tools::ReportMissionTask
            .execute(&worker, report("re-ran everything"))
            .await
            .unwrap();
        assert_eq!(again.value["data"]["in_review"], "lead");
        assert_eq!(
            store.get_task("rv1").unwrap().unwrap().status,
            TaskStatus::InReview
        );
        let state = store.task_state("rv1").unwrap().unwrap();
        assert_eq!(state.review_rounds, 1);
        assert!(!state.review_started_at.is_empty());
        assert_eq!(
            state.pending_report.unwrap().summary,
            "Scope: fix a
Done: all of it
How: re-ran everything"
        );
        let events = store.events_for_thread(&task.thread_id, 0, 100).unwrap();
        assert!(
            events
                .iter()
                .any(|e| e.event_type == "task.report_superseded"),
            "{events:?}"
        );
    }

    #[tokio::test]
    async fn human_review_survives_reports_reminders_and_board_edits() {
        let dir = tempfile::tempdir().unwrap();
        let (store, task) = seed(dir.path(), "s1");
        let ctx = ToolContext::new(dir.path())
            .unwrap()
            .with_durable_session_id(crate::lead::SESSION_ID)
            .with_agent_id(crate::lead::SESSION_ID)
            .with_store_path(dir.path().join("snippet.db"));
        store
            .modify_task_state("rv1", "t", |s| {
                s.verify_mode = Some(VerifyMode::User);
                s.waiver = "legacy agent note".into();
            })
            .unwrap();
        use crate::coordination::types::{Agent, AgentKind, AgentStatus};
        store
            .create_agent(&Agent {
                id: "reviewer-a".into(),
                display_name: "Reviewer".into(),
                handle: "reviewer-a".into(),
                kind: AgentKind::Worker,
                status: AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        store
            .add_task_agent_full(
                "rv1",
                "reviewer-a",
                "reviewer",
                Some("s2"),
                "",
                "waiting",
                "t",
            )
            .unwrap();
        let report = crate::mission_tools::ReportMissionTask
            .execute(
                &ctx,
                json!({"task_id":"rv1","status":"done","summary":"Ready to inspect","takeover_reason":"user: report it for me"}),
            )
            .await
            .unwrap();
        assert_eq!(report.value["data"]["in_review"], "user");
        store
            .modify_task_state("rv1", "t", |s| {
                s.review_nudges = 3;
                s.review_escalated = true;
                s.review_rounds = 8;
            })
            .unwrap();
        assert_eq!(
            gate_done(&store, &task, "t").unwrap(),
            Some(VerifyMode::User)
        );
        for verdict in ["approve", "changes"] {
            assert!(
                SubmitReview
                    .execute(
                        &ctx,
                        json!({"task_id":"rv1","verdict":verdict,"findings":["Check result"]})
                    )
                    .await
                    .is_err()
            );
        }
        for fields in [
            json!({"status":"done"}),
            json!({"waive_verification":"skip it"}),
        ] {
            let mut request = fields;
            request["task_id"] = json!("rv1");
            assert!(
                crate::mission_tools::UpdateMissionTask
                    .execute(&ctx, request)
                    .await
                    .is_err()
            );
        }
        assert!(
            store
                .patch_task_state(
                    "rv1",
                    &StatePatch {
                        verify_mode: Some(VerifyMode::SelfCheck),
                        ..Default::default()
                    },
                    None,
                    "lead",
                    "t"
                )
                .is_err()
        );
        let saved = store.get_task("rv1").unwrap().unwrap();
        assert_eq!(saved.status, TaskStatus::InReview);
        assert!(saved.result.is_none());
        assert_eq!(
            store
                .task_state("rv1")
                .unwrap()
                .unwrap()
                .pending_report
                .unwrap()
                .summary,
            "Ready to inspect"
        );
        assert!(
            !store
                .events_for_thread(&task.thread_id, 0, 100)
                .unwrap()
                .iter()
                .any(|e| e.event_type == "task.verdict")
        );
    }

    #[test]
    fn a_changed_report_needs_fresh_acceptance_and_emits_no_verdict() {
        let dir = tempfile::tempdir().unwrap();
        let (store, task) = seed(dir.path(), "s1");
        let ctx = ToolContext::new(dir.path())
            .unwrap()
            .with_store_path(dir.path().join("snippet.db"));
        store
            .modify_task_state("rv1", "t", |s| s.verify_mode = Some(VerifyMode::User))
            .unwrap();
        let held = submit_for_review(
            &ctx,
            &store,
            &task,
            VerifyMode::User,
            "First build",
            &[],
            "t",
            None,
        )
        .unwrap();
        let stale = store.task_state("rv1").unwrap().unwrap();
        supersede_report(&ctx, &store, &held, "Second build", &[], "t2", None).unwrap();
        assert!(
            apply_verdict(
                &ctx,
                &store,
                &held,
                &stale,
                true,
                &[],
                VerdictBy::Human,
                "t3".into()
            )
            .is_err()
        );
        assert_eq!(
            store.get_task("rv1").unwrap().unwrap().status,
            TaskStatus::InReview
        );
        assert!(
            !store
                .events_for_thread(&held.thread_id, 0, 100)
                .unwrap()
                .iter()
                .any(|e| e.event_type == "task.verdict")
        );
    }

    #[tokio::test]
    async fn review_timeout_hands_an_actual_reviewer_verdict_to_lead() {
        let dir = tempfile::tempdir().unwrap();
        let (store, task) = seed(dir.path(), "s1");
        let lead = ToolContext::new(dir.path())
            .unwrap()
            .with_agent_id(crate::lead::SESSION_ID)
            .with_store_path(dir.path().join("snippet.db"));
        submit_for_review(
            &lead,
            &store,
            &task,
            VerifyMode::Reviewer,
            "Ready",
            &[],
            "t",
            None,
        )
        .unwrap();
        let args = json!({"task_id":"rv1","verdict":"approve","takeover_reason":"user: settle this review"});
        assert!(SubmitReview.execute(&lead, args.clone()).await.is_err());
        escalate(&store, "rv1", "Reviewer unavailable", "t");
        SubmitReview.execute(&lead, args).await.unwrap();
        assert_eq!(
            store.get_task("rv1").unwrap().unwrap().status,
            TaskStatus::Done
        );
    }

    #[tokio::test]
    async fn only_the_owning_desk_gives_an_owner_verdict_unless_lead_records_a_takeover() {
        // Filed by the desk, or by the user with the desk seated on it, or with no desk.
        for (filed_by, seated) in [("agent", false), ("human", true), ("human", false)] {
        for escalated in [false, true] {
            for verdict in ["approve", "changes"] {
                for (caller, reason, allowed) in [
                    ("lead", None, false),
                    ("lead", Some("relay: owner has not acted"), false),
                    ("lead", Some("user: settle this review"), true),
                    ("inbox-rook", None, true),
                    ("inbox-other", None, false),
                ] {
                    let desk = filed_by == "agent" || seated;
                    let allowed = allowed && (desk || caller == "lead");
                    let case = format!("{filed_by} {seated} {escalated} {verdict} {caller} {reason:?}");
                    let dir = tempfile::tempdir().unwrap();
                    let (store, _) = seed(dir.path(), "s1");
                    store
                        .with_connection(|c| {
                            c.execute(
                                "UPDATE tasks SET created_by_id = 'rook', created_by_kind = ?1",
                                [filed_by],
                            )
                        })
                        .unwrap();
                    if seated {
                        store
                            .create_agent(&crate::coordination::types::Agent {
                                id: "rook".into(),
                                display_name: "rook".into(),
                                handle: "rook".into(),
                                kind: crate::coordination::types::AgentKind::Worker,
                                status: crate::coordination::types::AgentStatus::Active,
                                capabilities: vec![],
                            })
                            .unwrap();
                        store
                            .add_task_agent_full(
                                "rv1", "rook", "implementer", None, "", "active", "t",
                            )
                            .unwrap();
                    }
                    let task = store.get_task("rv1").unwrap().unwrap();
                    let ctx = ToolContext::new(dir.path())
                        .unwrap()
                        .with_durable_session_id(caller)
                        .with_agent_id(caller.trim_start_matches("inbox-"))
                        .with_store_path(dir.path().join("snippet.db"));
                    let mode = if escalated { VerifyMode::Reviewer } else { VerifyMode::Lead };
                    store
                        .modify_task_state("rv1", "t", |s| s.verify_mode = Some(mode))
                        .unwrap();
                    submit_for_review(&ctx, &store, &task, mode, "Ready", &[], "t", None).unwrap();
                    if escalated {
                        escalate(&store, "rv1", "Reviewer unavailable", "t");
                    }
                    let mut args =
                        json!({"task_id":"rv1","verdict":verdict,"findings":["Check result"]});
                    if let Some(reason) = reason {
                        args["takeover_reason"] = reason.into();
                    }
                    let given = SubmitReview.execute(&ctx, args).await;
                    assert_eq!(given.is_ok(), allowed, "{case}");
                    if caller == "lead" && !allowed {
                        let named = if desk { "rook" } else { "filed by the user" };
                        assert!(given.unwrap_err().to_string().contains(named), "{case}");
                    }
                    let status = store.get_task("rv1").unwrap().unwrap().status;
                    let expected = match (allowed, verdict) {
                        (false, _) => TaskStatus::InReview,
                        (true, "approve") => TaskStatus::Done,
                        (true, _) => TaskStatus::InProgress,
                    };
                    assert_eq!(status, expected, "{case}");
                    let told = store
                        .list_open_desk_events("rook", 10)
                        .unwrap()
                        .iter()
                        .filter(|e| e.kind == "task_takeover" && e.payload["action"] == "review")
                        .count();
                    assert_eq!(told, usize::from(desk && caller == "lead" && allowed), "{case}");
                }
            }
        }
        }
    }

    #[test]
    fn revising_a_done_task_reopens_it_in_the_same_session_with_the_previous_result() {
        let dir = tempfile::tempdir().unwrap();
        let (store, task) = seed(dir.path(), "s1");
        assert!(
            revise_task(&store, "rv1", "tighten it", "lead", "2026-01-02T00:00:00Z")
                .unwrap_err()
                .to_string()
                .contains("only a done task")
        );
        store
            .complete_task(
                "rv1",
                TaskStatus::Done,
                TaskResult {
                    summary: "first cut".into(),
                    artifacts: vec![],
                    authoritative: true,
                },
                "2026-01-02T00:00:00Z",
            )
            .unwrap();
        assert!(revise_task(&store, "rv1", " ", "lead", "t").is_err());
        let back = revise_task(
            &store,
            "rv1",
            "tighten the intro",
            "lead",
            "2026-01-03T00:00:00Z",
        )
        .unwrap();
        assert_eq!(
            (
                &back.status,
                back.session_id.as_str(),
                back.reporting_session.as_deref()
            ),
            (&TaskStatus::InProgress, "s1", Some("s1"))
        );
        let state = store.task_state("rv1").unwrap().unwrap();
        assert_eq!(
            (
                state.revision,
                state.previous_result.as_ref().unwrap().summary.as_str()
            ),
            (1, "first cut")
        );
        assert!(
            state
                .decisions
                .iter()
                .any(|d| d.text.contains("revision 1 requested: tighten the intro"))
        );
        let envelope = revision_envelope(&back, &state, "tighten the intro", "lead");
        assert_eq!(
            crate::envelope::attr(&envelope, "revision").as_deref(),
            Some("1")
        );
        assert_eq!(
            crate::envelope::child(&envelope, "previous_result").as_deref(),
            Some("first cut")
        );
        assert_eq!(
            crate::envelope::child(&envelope, "feedback").as_deref(),
            Some("tighten the intro")
        );
        assert!(envelope.contains("task.report (task_id rv1)"), "{envelope}");
        let _ = task;
        assert!(revise_task(&store, "rv1", "again", "lead", "t").is_err());
    }

    #[tokio::test]
    async fn the_reviewer_lane_approves_or_sends_back_and_the_worker_cannot() {
        let dir = tempfile::tempdir().unwrap();
        let (store, task) = seed(dir.path(), "s1");
        let worker = ToolContext::new(dir.path())
            .unwrap()
            .with_durable_session_id("s1")
            .with_store_path(dir.path().join("snippet.db"));
        let lane = ToolContext::new(dir.path())
            .unwrap()
            .with_lane_origin("s1", "lane-1")
            .with_store_path(dir.path().join("snippet.db"));
        submit_for_review(
            &worker,
            &store,
            &task,
            VerifyMode::Reviewer,
            "did it",
            &[],
            "2026-01-02T00:00:00Z",
            None,
        )
        .unwrap();
        assert_eq!(
            store.get_task("rv1").unwrap().unwrap().status,
            TaskStatus::InReview
        );
        let refused = SubmitReview
            .execute(&worker, json!({"verdict": "approve"}))
            .await
            .unwrap_err()
            .to_string();
        assert!(
            refused.contains("no task is in review")
                || refused.contains("name a task_id")
                || refused.contains("only the reviewer"),
            "{refused}"
        );
        let refused = SubmitReview
            .execute(&worker, json!({"task_id": "rv1", "verdict": "approve"}))
            .await
            .unwrap_err()
            .to_string();
        assert!(refused.contains("only the reviewer"), "{refused}");
        assert!(
            SubmitReview
                .execute(&lane, json!({"verdict": "changes"}))
                .await
                .is_err()
        );
        SubmitReview
            .execute(
                &lane,
                json!({"verdict": "changes", "findings": ["src/a.rs:3 unchecked unwrap"]}),
            )
            .await
            .unwrap();
        let back = store.get_task("rv1").unwrap().unwrap();
        assert_eq!(back.status, TaskStatus::InProgress);
        let state = store.task_state("rv1").unwrap().unwrap();
        assert_eq!((state.review_rounds, state.review_findings.len()), (1, 1));
        assert_eq!(
            crate::envelope::child_attrs(&state.render(false), "review_findings"),
            [("round".to_string(), "1".to_string())]
        );
        assert_eq!(route(&state), VerifyMode::Lead);
        submit_for_review(
            &worker,
            &store,
            &back,
            VerifyMode::Lead,
            "fixed",
            &[],
            "2026-01-03T00:00:00Z",
            None,
        )
        .unwrap();
        assert!(
            store
                .get_task("rv1")
                .unwrap()
                .unwrap()
                .notifications
                .iter()
                .any(|n| n.kind == "in_review")
        );
        let mc = ToolContext::new(dir.path())
            .unwrap()
            .with_agent_id(crate::lead::SESSION_ID)
            .with_store_path(dir.path().join("snippet.db"));
        SubmitReview
            .execute(&mc, json!({"task_id": "rv1", "verdict": "approve", "takeover_reason": "user: settle this review"}))
            .await
            .unwrap();
        let done = store.get_task("rv1").unwrap().unwrap();
        assert_eq!(
            (done.status, done.result.unwrap().summary.as_str()),
            (TaskStatus::Done, "fixed")
        );
    }

    #[test]
    fn a_verdict_posts_a_task_verdict_event_to_the_room() {
        let dir = tempfile::tempdir().unwrap();
        let (store, task) = seed(dir.path(), "s1");
        let ctx = ToolContext::new(dir.path())
            .unwrap()
            .with_store_path(dir.path().join("snippet.db"));
        let state = store.task_state("rv1").unwrap().unwrap();
        apply_verdict(
            &ctx,
            &store,
            &task,
            &state,
            false,
            &["src/a.rs:3 unchecked unwrap".to_string()],
            VerdictBy::Agent("reviewer-1"),
            "2026-01-04T00:00:00Z".to_string(),
        )
        .unwrap();
        let events = store.events_for_thread(&task.thread_id, 0, 100).unwrap();
        let verdict = events
            .iter()
            .find(|e| e.event_type == "task.verdict")
            .expect("the room hears the verdict");
        assert_eq!(verdict.payload["verdict"], "sent_back");
        assert_eq!(verdict.payload["by"], "reviewer-1");
        assert_eq!(verdict.payload["task_id"], "rv1");
        assert_eq!(verdict.payload["findings_count"], 1);
        assert_eq!(verdict.payload["task_title"], task.title);
        assert_eq!(verdict.payload["reason"], "src/a.rs:3 unchecked unwrap");
        assert_eq!(verdict.actor_kind, "agent");
        assert_eq!(verdict.actor_id, "reviewer-1");
    }
}
