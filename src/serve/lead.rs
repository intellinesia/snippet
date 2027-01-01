use super::api_error;
use std::path::{Path, PathBuf};
use std::time::Duration;

use axum::Router;
use axum::extract::{Json, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::Deserialize;

use super::{Daemon, LoopInput, Shared, apply_profile, live_from_handle, record_dispatch_notice};
use crate::conversations::SessionRow;
use crate::coordination::{HandoffMode, NotificationMarker, Task, TaskStatus};
use crate::lead;
use crate::serve::task_summary;
use crate::session::{SessionRole, SessionSidecar, start_lead_session, write_session_sidecar};

pub fn router() -> Router<Shared> {
    Router::new()
        .route("/agents/build", post(build_agent_from_prompt))
        .route("/lead/overview", get(overview))
        .route("/lead/autonomy", get(autonomy).post(update_autonomy))
        .route("/lead/open", post(open))
        .route("/lead/tasks", get(tasks))
}

#[derive(Deserialize)]
struct MissionListQuery {
    archived: Option<bool>,
    #[serde(default)]
    view: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    offset: Option<usize>,
}

pub fn validated_owned_paths(
    raw_paths: &[String],
    workspace: &Path,
) -> Result<Vec<PathBuf>, String> {
    let root = workspace
        .canonicalize()
        .unwrap_or_else(|_| workspace.to_path_buf());
    let mut out = Vec::new();
    for raw in raw_paths {
        let path = PathBuf::from(raw);
        let path = if path.is_relative() {
            root.join(path)
        } else {
            path
        };
        let mut prefix = path.clone();
        let mut suffix = Vec::new();
        let resolved = loop {
            match prefix.canonicalize() {
                Ok(canonical) => {
                    let mut resolved = canonical;
                    for part in suffix.iter().rev() {
                        resolved.push(part);
                    }
                    break resolved;
                }
                Err(_) => match prefix.parent() {
                    Some(parent) => {
                        if let Some(name) = prefix.file_name() {
                            suffix.push(name.to_os_string());
                        }
                        prefix = parent.to_path_buf();
                    }
                    None => break path.clone(),
                },
            }
        };
        if resolved.starts_with(&root) {
            out.push(resolved);
        } else {
            return Err(format!(
                "owned path '{raw}' is outside the target session's workspace"
            ));
        }
    }
    if out.is_empty() {
        out.push(root);
    }
    Ok(out)
}

fn mission_task_view(store: &crate::store::Store, task: &Task) -> serde_json::Value {
    let sub = store.board_sub_status(task);
    let mut view = serde_json::json!({
        "id": task.id,
        "title": task.title,
        "description": task.description,
        "status": task.status,
        "session_id": task.session_id,
        "created_at": task.created_at,
        "updated_at": task.updated_at,
        "archived": task.status.is_terminal(),
        "owned_paths": task.owned_paths,
        "handoff": task.handoff,
        "handoff_mode": task.handoff_mode,
        "result": task.result,
        "notifications": task.notifications,
        "dispatch_failures": task.dispatch_failures,
        "status_reason": sub.status_reason,
        "waiting_on": sub.waiting_on,
        "current_step": sub.current_step,
        "superseded_by": task.superseded_by,
        "last_progress_at": task.last_progress_at,
        "expected_minutes": task.expected_minutes,
        "stalled_minutes": sub.stalled_minutes,
        "lease": sub.lease,
        "handover": sub.handover,
    });
    if let Some(map) = view.as_object_mut() {
        map.extend(crate::task_state_tools::api_fields(store, task));
    }
    view
}

fn mission_session_view(session: &SessionRow, task_count: usize) -> serde_json::Value {
    let epoch = |at: &str| {
        chrono::DateTime::parse_from_rfc3339(at)
            .map(|t| t.timestamp())
            .unwrap_or_default()
    };
    serde_json::json!({
        "id": session.id,
        "session_id": session.id,
        "folder": session.workspace,
        "title": session.title.as_deref().unwrap_or("Managed session"),
        "status": "active",
        "created_at": epoch(&session.created_at),
        "last_active_at": session.last_active.unwrap_or_else(|| epoch(&session.updated_at)),
        "task_count": task_count,
        "archived": false,
        "metadata": {},
    })
}

pub fn mission_error(error: String) -> Response {
    api_error(StatusCode::BAD_REQUEST, error)
}

#[derive(Deserialize)]
struct AgentBuildReq {
    prompt: String,
    #[serde(default)]
    nickname: Option<String>,
    #[serde(default)]
    character: Option<String>,
}

async fn build_agent_from_prompt(
    State(d): State<Shared>,
    Json(req): Json<AgentBuildReq>,
) -> Response {
    let prompt = req.prompt.trim();
    if prompt.len() < 12 {
        return api_error(
            StatusCode::BAD_REQUEST,
            "prompt must describe the desired agent",
        );
    }
    let character = match super::agent_routes::normalize_agent_character(req.character.as_deref()) {
        Ok(character) => character,
        Err(msg) => return api_error(StatusCode::BAD_REQUEST, msg),
    };
    if !d.store.has_conversation(lead::SESSION_ID).unwrap_or(false)
        && let Err(error) = open_lead(&d, None).await
    {
        return api_error(StatusCode::SERVICE_UNAVAILABLE, error);
    }
    let session_id = crate::lead::SESSION_ID;
    let task_id = uuid::Uuid::new_v4().to_string();
    let title = "Build specialized agent";
    let nickname_note = req
        .nickname
        .as_deref()
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .map(|n| {
            format!(
                "\n\nThe user chose the nickname \"{n}\": pass it as `nickname` to snippet tool register_agent."
            )
        })
        .unwrap_or_default();
    let character_note = character
        .as_deref()
        .map(|c| {
            format!(
                "\n\nThe user chose character \"{c}\": pass it as `character` to snippet tool register_agent."
            )
        })
        .unwrap_or_default();
    let description = format!(
        "Build a specialized agent from this user brief:\n\n{prompt}{nickname_note}{character_note}\n\nResearch the domain first (web.search / web.read when available): the domain's standards, the checks an expert runs, common failure modes. Choose a short kebab-case id and a display name, then write the identity: who the agent is, its mandate, how it works step by step, what it checks, and how it reports. Create the agent with snippet tool register_agent, then report this task with tasks.report: the agent id, a two-line identity summary, and the sources you used."
    );
    let task = Task::dispatched_to(
        task_id,
        session_id.to_string(),
        title.to_string(),
        description,
        Vec::new(),
        HandoffMode::Resume,
        "lead",
        "lead",
        chrono::Utc::now().to_rfc3339(),
    );
    if let Err(error) = d.store.create_task(&task) {
        return mission_error(error.to_string());
    }
    match dispatch_mission_task(&d, &task.id).await {
        Ok(task) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!({
                "build_id": task.id,
                "status": format!("{:?}", task.status).to_lowercase(),
                "task_id": task.id,
            })),
        )
            .into_response(),
        Err(error) => mission_error(error),
    }
}

async fn overview(State(d): State<Shared>) -> Response {
    let Ok(tasks) = d.store.list_tasks(None, None) else {
        return mission_error("could not read Lead tasks".to_string());
    };
    let mut seen = std::collections::HashSet::new();
    let sessions: Vec<SessionRow> = tasks
        .iter()
        .filter(|task| seen.insert(task.session_id.as_str()))
        .filter(|task| {
            !lead::is_session_id(&task.session_id)
                && !crate::session::is_inbox_session_id(&task.session_id)
        })
        .filter_map(|task| d.store.get_session_row(&task.session_id).ok().flatten())
        .collect();
    let active_tasks = tasks
        .iter()
        .filter(|task| !task.status.is_terminal())
        .count();
    let done_tasks = tasks
        .iter()
        .filter(|task| task.status == TaskStatus::Done)
        .count();
    let active_sessions = sessions.len();
    let recent_tasks = tasks
        .iter()
        .rev()
        .take(12)
        .map(|task| mission_task_view(&d.store, task))
        .map(task_summary)
        .collect::<Vec<_>>();
    let recent_sessions = sessions
        .iter()
        .rev()
        .take(12)
        .map(|session| {
            let count = tasks
                .iter()
                .filter(|task| task.session_id == session.id)
                .count();
            mission_session_view(session, count)
        })
        .collect::<Vec<_>>();
    let lead_session_id = Some(lead::SESSION_ID);
    Json(serde_json::json!({
        "active_tasks": active_tasks,
        "completed_tasks": done_tasks,
        "total_tasks": tasks.len(),
        "active_sessions": active_sessions,
        "total_sessions": sessions.len(),
        "recent_tasks": recent_tasks,
        "recent_sessions": recent_sessions,
        "lead_session_id": lead_session_id,
    }))
    .into_response()
}

async fn tasks(State(d): State<Shared>, Query(q): Query<MissionListQuery>) -> Response {
    let summary = q.view.as_deref() == Some("summary");
    match d.store.list_tasks(None, None) {
        Ok(tasks) => Json(
            tasks
                .iter()
                .filter(|task| {
                    q.archived
                        .is_none_or(|archived| archived == task.status.is_terminal())
                })
                .skip(q.offset.unwrap_or(0))
                .take(q.limit.unwrap_or(usize::MAX))
                .map(|task| mission_task_view(&d.store, task))
                .map(|view| if summary { task_summary(view) } else { view })
                .collect::<Vec<_>>(),
        )
        .into_response(),
        Err(error) => mission_error(error.to_string()),
    }
}

pub(super) async fn dispatch_mission_task(d: &Daemon, task_id: &str) -> Result<Task, String> {
    let now = chrono::Utc::now().to_rfc3339();
    // A sealed daemon leaves the task queued: no claim, so nothing to count as a failure.
    let Some(_pass) = d.queue_pass().await else {
        return d
            .store
            .get_task(task_id)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("unknown task {task_id}"));
    };
    // Checked before the claim so a task waiting on someone else's paths stays
    // queued without being claimed and released every tick.
    if let Some(offered) = await_claim(d, task_id, &now)? {
        return Ok(offered);
    }
    if let Some(waiting) = wait_for_path_owners(d, task_id, &now, None)? {
        return Ok(waiting);
    }
    if let Some(waiting) = wait_for_worker(d, task_id, &now)? {
        return Ok(waiting);
    }
    if let Some(waiting) = wait_for_idle_switch(d, task_id).await? {
        return Ok(waiting);
    }
    let (task, attempt) = d
        .store
        .claim_task_for_dispatch_with_attempt(task_id, &now)
        .map_err(|error| error.to_string())?;
    let Some(attempt) = attempt else {
        return Ok(task);
    };
    let guard = super::TaskDeliveryGuard {
        task_id,
        attempt: Some(attempt),
        brief: None,
    };
    if task.session_id.trim().is_empty() {
        release_failed_claim(d, &task, attempt, "task has no target session")?;
        return Err("task has no target session".to_string());
    }
    for blocker_id in d
        .store
        .blockers_of(task_id)
        .map_err(|error| error.to_string())?
    {
        let other = match d.store.get_task(&blocker_id) {
            Ok(Some(other)) => other,
            Ok(None) => {
                let error = format!("dependency {blocker_id} no longer exists");
                release_failed_claim(d, &task, attempt, &error)?;
                return Err(error);
            }
            Err(error) => {
                let message = error.to_string();
                release_failed_claim(d, &task, attempt, &message)?;
                return Err(message);
            }
        };
        if !other.status.releases_dependants() {
            let reason = if other.status.is_terminal() {
                format!(
                    "dependency {blocker_id} is {}; retry it, or cancel or unlink this task",
                    other.status
                )
            } else {
                format!("waiting on dependency {blocker_id}")
            };
            let blocked = d
                .store
                .update_task_for_attempt(task_id, attempt, &now, "dispatch", |task| {
                    task.status = TaskStatus::Blocked;
                    task.blocked_reason = Some(crate::coordination::BlockedReason::Dependency);
                    task.reporting_session = None;
                    task.notify_once("blocked", &reason);
                })
                .map_err(|error| error.to_string())?;
            return Ok(blocked);
        }
    }
    // Lead's own work (building an agent) runs in its home; it is
    // not a managed session, and listing it as one would show it to the human.
    let (session_id, workspace) = if lead::is_session_id(&task.session_id) {
        if !d.store.has_conversation(lead::SESSION_ID).unwrap_or(false) {
            let error = "Lead has not been opened yet".to_string();
            release_failed_claim(d, &task, attempt, &error)?;
            return Err(error);
        }
        (lead::SESSION_ID.to_string(), lead::workspace_path())
    } else {
        let Some(target) = d.store.get_session_row(&task.session_id).ok().flatten() else {
            let error = format!("no session `{}`", task.session_id);
            release_failed_claim(d, &task, attempt, &error)?;
            return Err(error);
        };
        (target.id, PathBuf::from(target.workspace))
    };
    // A concurrent dispatch may have taken the paths between the check above
    // and the claim; hand the claim back rather than deliver into them.
    if let Some(waiting) = wait_for_path_owners(d, task_id, &now, Some(attempt))? {
        return Ok(waiting);
    }
    let handoff = task
        .handoff
        .as_ref()
        .map(|handoff| handoff.description.as_str())
        .unwrap_or("");
    let mode_line = match task.handoff_mode {
        HandoffMode::Fresh => "fresh (self-contained briefing; the session has no prior context)",
        HandoffMode::Resume => "",
    };
    let roster = d.store.list_task_agents(task_id).unwrap_or_default();
    let active_worker = roster
        .iter()
        .find(|m| m.status == "active" && m.removed_at.is_none())
        .map(|m| m.agent_id.as_str())
        .unwrap_or("snippet");

    let roster_summary: Vec<String> = roster
        .iter()
        .filter(|m| m.removed_at.is_none())
        .map(|m| format!("{} ({}, {})", m.agent_id, m.role, m.status))
        .collect();
    let roster_line = roster_summary.join(", ");

    let owned_line = task
        .owned_paths
        .iter()
        .map(|p| p.display().to_string())
        .collect::<Vec<_>>()
        .join(", ");

    let git = |args: &[&str]| {
        std::process::Command::new("git")
            .arg("-C")
            .arg(&workspace)
            .args(args)
            .output()
            .ok()
            .filter(|out| out.status.success())
            .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_string())
            .filter(|text| !text.is_empty())
    };
    let revision_line = match (
        git(&["rev-parse", "--abbrev-ref", "HEAD"]),
        git(&["log", "-1", "--format=%h %s"]),
    ) {
        (Some(branch), Some(head)) => format!("{branch} at {head}"),
        _ => String::new(),
    };
    let inputs: Vec<String> = d
        .store
        .blockers_of(&task.id)
        .unwrap_or_default()
        .iter()
        .filter_map(|id| d.store.get_task(id).ok().flatten())
        .map(|blocker| input_line(&blocker))
        .collect();
    let inputs_line = inputs.join("\n");
    let identity = super::coordination::identity_overlay(d, active_worker, &session_id);
    let scope = if handoff.is_empty() {
        task.description.as_str()
    } else {
        handoff
    };
    let ledger = crate::task_state_tools::dispatch_ledger(&d.store, &task, &workspace, scope, &now);
    let report_tool = if crate::lead::is_session_id(&session_id) {
        "tasks.report"
    } else {
        "task.report"
    };
    let rendered = crate::envelope::Envelope::new("lead_task")
            .attr("task_id", &task.id)
            .attr("title", &task.title)
            .attr(
                "requested_by",
                format!("{} {}", task.created_by_kind, task.created_by_id)
            )
            .attr("handoff_mode", mode_line)
            .attr("active_agent", active_worker)
            .attr("owned_paths", owned_line)
            .attr("workspace", workspace.display().to_string())
            .attr("branch", revision_line)
            .child("plan", task.plan.trim())
            .child("collaborators", roster_line)
            .child_with("inputs", &[("note", "tasks this one waited on, with their reports")], inputs_line)
            .child("scope", scope)
            .child("note", format!("This task is yours, in this session. Its owner is {owner}: take questions and blockers there with message.send. {report_tool} (task_id {}) reports it done, blocked or failed, with what was done, files changed, how it was verified and what is left open.", task.id, owner = if task.created_by_kind == "human" { "human".to_string() } else { task.notification_target() }))
            .render();
    let rendered = if ledger.trim().is_empty() {
        rendered
    } else {
        crate::envelope::insert_before_child(&rendered, "note", ledger.trim())
    };
    let text = if identity.trim().is_empty() {
        rendered
    } else {
        crate::envelope::insert_before_child(&rendered, "scope", identity.trim())
    };
    let task_profile = d.task_profile(&task);
    let switch_to = match task_profile.as_deref() {
        Some(profile) => {
            let sessions = d.sessions.lock().await;
            let same = sessions
                .get(&session_id)
                .is_some_and(|live| live.profile.as_deref().map(str::trim) == Some(profile.trim()));
            (!same).then_some(profile)
        }
        None => None,
    };
    if !d
        .task_delivery_current(guard, &session_id)
        .map_err(|err| err.to_string())?
    {
        return d
            .store
            .get_task(task_id)
            .map_err(|err| err.to_string())?
            .ok_or_else(|| format!("unknown task {task_id}"));
    }
    let keep = d.config.lock().map(|c| c.keep_task_profile).unwrap_or(true);
    if let Some(profile) = task_profile.as_deref().filter(|_| keep)
        && let Some(sp) = crate::session::state_path_for_id(&session_id)
    {
        crate::session::write_session_profile(&sp, profile);
    }
    if let Some(profile) = switch_to
        && let Err(error) = d.run_session_on_profile(&session_id, profile, keep).await
    {
        release_failed_claim(d, &task, attempt, &error)?;
        return Err(error);
    }
    if let Err(error) = d
        .deliver_guarded(&session_id, LoopInput::UserMessage(text), Some(guard))
        .await
    {
        release_failed_claim(d, &task, attempt, &error)?;
        return Err(error);
    }
    if !d
        .task_delivery_current(guard, &session_id)
        .map_err(|err| err.to_string())?
    {
        return d
            .store
            .get_task(task_id)
            .map_err(|err| err.to_string())?
            .ok_or_else(|| format!("unknown task {task_id}"));
    }
    record_dispatch_notice(d, &task).await;
    let task = d
        .store
        .update_task_for_attempt(task_id, attempt, &now, "dispatch", |t| {
            t.dispatch_failures = 0
        })
        .map_err(|error| error.to_string())?;
    Ok(task)
}

pub(super) fn input_line(blocker: &Task) -> String {
    let summary = blocker
        .result
        .as_ref()
        .map(|r| r.summary.trim().to_string())
        .unwrap_or_default();
    let summary = if summary.is_empty() {
        "no report".to_string()
    } else {
        summary
    };
    if blocker.status == TaskStatus::Cancelled {
        return format!(
            "- {} ({}): blocker {} cancelled, so its output is not available: {summary}",
            blocker.title, blocker.id, blocker.id
        );
    }
    format!(
        "- {} ({}, {}): {summary}",
        blocker.title, blocker.id, blocker.status
    )
}

/// If other in-progress tasks own any of this task's paths, leave it queued
/// behind them. Only the matching attempt may hand an existing claim back.
///
/// The wait is not written as a `blocks` link: that edge would outlive the
/// conflict, and a failed owner would then hold this task forever.
pub(super) fn wait_for_path_owners(
    d: &Daemon,
    task_id: &str,
    now: &str,
    attempt: Option<i64>,
) -> Result<Option<Task>, String> {
    let Some(task) = d
        .store
        .get_task(task_id)
        .map_err(|error| error.to_string())?
    else {
        return Err(format!("unknown task {task_id}"));
    };
    let expected = if attempt.is_some() {
        TaskStatus::InProgress
    } else {
        TaskStatus::Todo
    };
    if task.status != expected {
        return Ok(None);
    }
    let conflicts = d
        .store
        .task_path_conflicts(task_id, &task.owned_paths)
        .map_err(|error| error.to_string())?;
    if conflicts.is_empty() {
        return Ok(None);
    }
    let Some(attempt) = attempt else {
        return Ok(Some(task));
    };
    d.store
        .update_task_for_attempt(task_id, attempt, now, "dispatch", |task| {
            task.status = TaskStatus::Todo;
            task.reporting_session = None;
        })
        .map(Some)
        .map_err(|error| error.to_string())
}

/// If the agent holding the task's lease is paused, draining or disabled, leave
/// the task queued until it is active again, and tell Lead once.
/// A task starts only once its agent has claimed it. Until then the agent is on
/// the roster as `offered` and its inbox gets the offer, once.
fn await_claim(d: &Daemon, task_id: &str, now: &str) -> Result<Option<Task>, String> {
    let Some(task) = d
        .store
        .get_task(task_id)
        .map_err(|error| error.to_string())?
    else {
        return Err(format!("unknown task {task_id}"));
    };
    if task.status != TaskStatus::Todo || lead::is_session_id(&task.session_id) {
        return Ok(None);
    }
    let roster = d
        .store
        .list_task_agents(task_id)
        .map_err(|error| error.to_string())?;
    let current: Vec<_> = roster.iter().filter(|m| m.removed_at.is_none()).collect();
    if current.iter().any(|m| m.status == "active") {
        return Ok(None);
    }
    let agent = match current.iter().find(|m| m.status == "offered") {
        Some(member) => member.agent_id.clone(),
        None => {
            let agent = crate::session::state_path_for_id(&task.session_id)
                .and_then(|path| crate::session::read_session_sidecar(&path))
                .and_then(|sidecar| sidecar.agent_id)
                .unwrap_or_else(|| crate::coordination::SNIPPET_AGENT_ID.to_string());
            if d.store.get_agent(&agent).ok().flatten().is_none() {
                return Ok(None);
            }
            d.store
                .add_task_agent_full(task_id, &agent, "implementer", None, "", "offered", now)
                .map_err(|error| error.to_string())?;
            agent
        }
    };
    if agent == lead::SESSION_ID {
        return Ok(None);
    }
    let marker = crate::coordination::offer_marker(&agent);
    if let Some(offered_at) = task
        .notifications
        .iter()
        .find(|n| n.target == marker && n.kind == "offered")
        .map(|n| n.message.clone())
    {
        if let Some(error) = inbox_failure_since(&agent, &offered_at) {
            let note = format!(
                "The offer to {agent} is stuck: its inbox can't run ({error}). Offer the task to another agent (tasks.assign, then tasks.retry), or wait until it recovers."
            );
            if !task.notifications.iter().any(|n| n.kind == "offer_stuck") {
                return d
                    .store
                    .update_task_in(task_id, now, |t| t.notify_once("offer_stuck", &note))
                    .map(Some)
                    .map_err(|error| error.to_string());
            }
            return Ok(Some(task));
        }
        if secs_between(&offered_at, now) < OFFER_RESEND_SECS || inbox_busy(&agent) {
            return Ok(Some(task));
        }
        let resent = task
            .notifications
            .iter()
            .filter(|n| n.target == marker && n.kind == "offer_resent")
            .count();
        if resent >= OFFER_RESENDS {
            if task
                .notifications
                .iter()
                .any(|n| n.kind == "offer_unclaimed")
            {
                return Ok(Some(task));
            }
            let note = format!(
                "{agent} hasn't claimed or declined this task after {} offers. Ask it directly (message.send), offer it to another agent (tasks.assign, then tasks.retry), or tell the user.",
                resent + 1
            );
            return d
                .store
                .update_task_in(task_id, now, |t| t.notify_once("offer_unclaimed", &note))
                .map(Some)
                .map_err(|error| error.to_string());
        }
        d.store
            .send_direct_message(
                ("agent", lead::SESSION_ID),
                ("agent", &agent),
                &task_offer_body(&task),
                &uuid::Uuid::new_v4().to_string(),
                now,
            )
            .map_err(|error| error.to_string())?;
        return d
            .store
            .update_task_in(task_id, now, |t| {
                if let Some(m) = t
                    .notifications
                    .iter_mut()
                    .find(|n| n.target == marker && n.kind == "offered")
                {
                    m.message = now.to_string();
                }
                t.notifications
                    .push(crate::coordination::NotificationMarker {
                        target: marker.clone(),
                        kind: "offer_resent".into(),
                        message: now.to_string(),
                        delivered: true,
                        origin_reported: false,
                        blocker: None,
                    });
            })
            .map(Some)
            .map_err(|error| error.to_string());
    }
    d.store
        .send_direct_message(
            ("agent", lead::SESSION_ID),
            ("agent", &agent),
            &task_offer_body(&task),
            &uuid::Uuid::new_v4().to_string(),
            now,
        )
        .map_err(|error| error.to_string())?;
    let _ = d.store.record_board_entry(
        &agent,
        crate::coordination::BoardEntryKind::Noted,
        &crate::coordination::NewBoardEntry {
            session_id: Some(&task.session_id),
            workspace: None,
            summary: &format!("{} - offered to you: {}", task.id, task.title),
            correlation_id: Some(&task.id),
            created_at: now,
        },
    );
    d.store
        .update_task_in(task_id, now, |t| {
            t.notifications
                .push(crate::coordination::NotificationMarker {
                    target: marker.clone(),
                    kind: "offered".into(),
                    message: now.to_string(),
                    delivered: true,
                    origin_reported: false,
                    blocker: None,
                })
        })
        .map(Some)
        .map_err(|error| error.to_string())
}

const OFFER_RESEND_SECS: i64 = 600;
const OFFER_RESENDS: usize = 2;

fn secs_between(from: &str, to: &str) -> i64 {
    match (
        chrono::DateTime::parse_from_rfc3339(from),
        chrono::DateTime::parse_from_rfc3339(to),
    ) {
        (Ok(a), Ok(b)) => (b - a).num_seconds(),
        _ => 0,
    }
}

fn inbox_busy(agent: &str) -> bool {
    crate::session::state_path_for_id(&crate::session::inbox_session_id(agent))
        .and_then(|path| crate::session::read_session_meta(&path))
        .is_some_and(|state| {
            matches!(
                state.status,
                crate::harness::HarnessStatus::Running
                    | crate::harness::HarnessStatus::WaitingForInput
            )
        })
}

/// The model error an agent's inbox ended on after `since`, if its last turn failed.
fn inbox_failure_since(agent: &str, since: &str) -> Option<String> {
    let path = crate::session::state_path_for_id(&crate::session::inbox_session_id(agent))?;
    let state = crate::session::read_session_state(&path)?;
    if state.updated_at.as_str() < since {
        return None;
    }
    match state.events.last()? {
        crate::harness::HarnessEvent::ModelError { message } => Some(message.clone()),
        _ => None,
    }
}

fn task_offer_body(task: &Task) -> String {
    let owned = if task.owned_paths.is_empty() {
        "none".to_string()
    } else {
        task.owned_paths
            .iter()
            .map(|p| p.display().to_string())
            .collect::<Vec<_>>()
            .join(", ")
    };
    crate::envelope::Envelope::new("task_offer")
        .attr("task_id", &task.id)
        .attr("title", &task.title)
        .attr("target_session", &task.session_id)
        .attr("handoff", format!("{:?}", task.handoff_mode))
        .attr("owned_paths", owned)
        .child("briefing", task.description.trim())
        .child("note", "This is an offer only. task.claim claims it; declining takes a reason. The offer stays open until claimed or declined.")
        .render()
}

fn wait_for_worker(d: &Daemon, task_id: &str, now: &str) -> Result<Option<Task>, String> {
    let roster = d
        .store
        .list_task_agents(task_id)
        .map_err(|error| error.to_string())?;
    let Some(worker) = roster
        .iter()
        .find(|m| m.status == "active" && m.removed_at.is_none())
    else {
        return Ok(None);
    };
    if d.store
        .agent_takes_work(&worker.agent_id)
        .map_err(|error| error.to_string())?
    {
        return Ok(None);
    }
    let reason = format!(
        "agent {} is not taking work; activate it or move the lease",
        worker.agent_id
    );
    let Some(task) = d
        .store
        .get_task(task_id)
        .map_err(|error| error.to_string())?
    else {
        return Err(format!("unknown task {task_id}"));
    };
    if task.status != TaskStatus::Todo {
        return Ok(None);
    }
    if task.notifications.iter().any(|n| n.message == reason) {
        return Ok(Some(task));
    }
    d.store
        .update_task_in(task_id, now, |task| task.notify_once("blocked", &reason))
        .map(Some)
        .map_err(|error| error.to_string())
}

async fn wait_for_idle_switch(d: &Daemon, task_id: &str) -> Result<Option<Task>, String> {
    let Some(task) = d
        .store
        .get_task(task_id)
        .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    let Some(profile) = d.task_profile(&task) else {
        return Ok(None);
    };
    let profile = profile.as_str();
    let same = {
        let sessions = d.sessions.lock().await;
        match sessions.get(&task.session_id) {
            Some(live) => live.profile.as_deref().map(str::trim) == Some(profile.trim()),
            None => return Ok(None),
        }
    };
    if same {
        return Ok(None);
    }
    let busy = crate::session::state_path_for_id(&task.session_id)
        .and_then(|path| crate::session::read_session_meta(&path))
        .is_some_and(|state| {
            matches!(
                state.status,
                crate::harness::HarnessStatus::Running
                    | crate::harness::HarnessStatus::WaitingForInput
            )
        });
    Ok(busy.then_some(task))
}

fn release_failed_claim(d: &Daemon, task: &Task, attempt: i64, error: &str) -> Result<(), String> {
    const MAX_DISPATCH_FAILURES: u32 = 5;
    let now = chrono::Utc::now().to_rfc3339();
    d.store
        .update_task_for_attempt(&task.id, attempt, &now, "dispatch", |t| {
            if t.status != TaskStatus::InProgress || t.reporting_session != task.reporting_session {
                return;
            }
            t.dispatch_failures += 1;
            t.reporting_session = None;
            if t.dispatch_failures >= MAX_DISPATCH_FAILURES {
                t.status = TaskStatus::Blocked;
                t.blocked_reason = Some(crate::coordination::BlockedReason::DispatchFailed);
                let target = t.notification_target();
                t.notifications.push(NotificationMarker {
                    target,
                    kind: "blocked".to_string(),
                    message: format!("dispatch failed {} times: {error}", t.dispatch_failures),
                    delivered: false,
                    origin_reported: false,
                    blocker: None,
                });
            } else {
                t.status = TaskStatus::Todo;
            }
        })
        .map(|_| ())
        .map_err(|error| error.to_string())
}

#[derive(Deserialize)]
struct MissionOpenReq {
    #[serde(default)]
    profile: Option<String>,
}

async fn open(State(d): State<Shared>, Json(req): Json<MissionOpenReq>) -> Response {
    match open_lead(&d, req.profile).await {
        Ok((id, home)) => Json(serde_json::json!({ "id": id, "folder": home })).into_response(),
        Err(error) => mission_error(error),
    }
}

pub(super) const WORKFLOW_REPORT: &str = "Use tasks.update (revise) for finished work. Give a verdict only if review is yours; for human review, share the task and evidence with its requester, then wait.";

pub(super) async fn open_lead(
    d: &Shared,
    requested_profile: Option<String>,
) -> Result<(String, std::path::PathBuf), String> {
    let home = lead::ensure_home()?;
    let state_path = lead::session_state_path();
    let id = lead::SESSION_ID.to_string();
    // The conversation lives in the store; its path is only a key.
    let resume = d.store.has_conversation(&id).unwrap_or(false);
    let profile = requested_profile
        .filter(|name| d.profile_defined(name))
        .or_else(|| d.lead_start_profile());
    write_session_sidecar(
        &state_path,
        &SessionSidecar {
            role: SessionRole::Lead,
            agent_id: None,
        },
    );
    let cfg = {
        let config = d.config.lock().unwrap();
        let mut workspace = config.for_workspace(home.clone());
        apply_profile(&mut workspace, &profile);
        workspace
    };
    let mut sessions = d.sessions.lock().await;
    let alive = sessions.get(&id).is_some_and(|s| !s.join.is_finished());
    if !alive && d.daemon_draining() {
        return Err("daemon is draining; lead start deferred".to_string());
    }
    if !alive {
        let handle = start_lead_session(
            &cfg,
            state_path,
            None,
            resume,
            Some(crate::speech::lead_stream()),
        );
        sessions.insert(id.clone(), live_from_handle(handle, profile));
        if !resume && let Some(live) = sessions.get(&id) {
            let _ = live
                .parking
                .send(&live.input_tx, LoopInput::SetTitle("Lead".into()));
        }
    }
    drop(sessions);
    if let Err(error) = lead::set_lead_session(&d.lead_root, &id) {
        eprintln!("[lead] failed to persist active MC session: {error}");
    }
    Ok((id, home))
}

/// Open Lead if needed and hand it `text`. A seal refuses to start Lead but
/// still holds the message, so only the delivery decides the result.
pub(super) async fn wake_lead(d: &Shared, text: String) -> Result<(), String> {
    let opened = open_lead(d, None).await;
    d.deliver_wake(lead::SESSION_ID, LoopInput::UserMessage(text))
        .await
        .map(drop)
        .map_err(|error| opened.err().unwrap_or(error))
}

pub fn register_builtin_agents(d: &Shared) {
    let coordinator = crate::coordination::types::Agent {
        id: crate::lead::SESSION_ID.to_string(),
        display_name: "Lead".into(),
        handle: "lead".into(),
        kind: crate::coordination::types::AgentKind::Lead,
        status: crate::coordination::types::AgentStatus::Active,
        capabilities: vec![
            "orchestration".into(),
            "agent-directory".into(),
            "task-dispatch".into(),
        ],
    };
    let default_worker = crate::coordination::types::Agent {
        id: crate::coordination::SNIPPET_AGENT_ID.to_string(),
        display_name: "Snippet".into(),
        handle: "snippet".into(),
        kind: crate::coordination::types::AgentKind::Worker,
        status: crate::coordination::types::AgentStatus::Active,
        capabilities: vec![
            "coding".into(),
            "bash".into(),
            "files".into(),
            "web-search".into(),
        ],
    };
    for agent in [&coordinator, &default_worker] {
        if agent.id == crate::coordination::SNIPPET_AGENT_ID {
            let home = match crate::coordination::AgentHome::new(
                crate::coordination::agents_root(&d.lead_root),
                &agent.id,
            ) {
                Ok(home) => home,
                Err(error) => {
                    eprintln!(
                        "[coordination] invalid built-in agent id `{}`: {error}",
                        agent.id
                    );
                    continue;
                }
            };
            let identity = "# Snippet\n\nYou are Snippet, the general coding agent. You own work \
                            end to end: read the relevant code before you change it, make the \
                            smallest change that achieves the goal, and verify it with the \
                            narrowest check that proves it.\n\nThis identity is the default. \
                            Lead dispatches work here unless a user names a more \
                            specialized agent.\n";
            if let Err(error) = home.ensure_layout(identity) {
                eprintln!(
                    "[coordination] could not create the home for agent `{}`: {error}",
                    agent.id
                );
                continue;
            }
        }
        if let Err(error) = d.store.upsert_agent(agent) {
            eprintln!(
                "[coordination] could not register agent `{}`: {error}",
                agent.id
            );
        }
    }
}

/// Seat sweep runs on the dispatch tick but scans every task, so it is
/// throttled to once a minute.
static SEAT_SWEEP_AT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
static OPEN_THREAD_SWEEP_AT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
const OPEN_THREAD_SWEEP_EVERY_SECS: i64 = 60;
const SEAT_SWEEP_EVERY_SECS: i64 = 60;

fn seat_sweep_due(last: &std::sync::atomic::AtomicI64, now: i64) -> bool {
    use std::sync::atomic::Ordering::Relaxed;
    let previous = last.load(Relaxed);
    if previous != 0 && now.saturating_sub(previous) < SEAT_SWEEP_EVERY_SECS {
        return false;
    }
    last.store(now, Relaxed);
    true
}

#[cfg(test)]
mod dispatch_tests {
    use super::*;

    #[test]
    fn frequent_dispatch_ticks_do_not_postpone_seat_cleanup() {
        let last = std::sync::atomic::AtomicI64::new(0);
        assert!(seat_sweep_due(&last, 100));
        for tick in (102..160).step_by(2) {
            assert!(!seat_sweep_due(&last, tick));
        }
        assert!(seat_sweep_due(&last, 160));
        assert!(!seat_sweep_due(&last, 162));
        assert!(seat_sweep_due(&last, 220));
    }
}

pub async fn dispatch_loop(daemon: Shared) {
    loop {
        let now = chrono::Utc::now().to_rfc3339();
        let _ = daemon.store.unblock_ready_tasks(&now);
        let tasks = daemon
            .store
            .list_tasks(None, Some(&TaskStatus::Todo))
            .unwrap_or_default();
        for task in tasks {
            if let Err(error) = dispatch_mission_task(&daemon, &task.id).await {
                tracing_log_dispatch_failure(&task.id, &error);
            }
        }
        super::review::drive_reviews(&daemon).await;
        drive_reflection(&daemon).await;
        let sweep_now = chrono::Utc::now();
        if seat_sweep_due(&SEAT_SWEEP_AT, sweep_now.timestamp()) {
            super::stall::seat_sweep(&daemon.store, sweep_now);
        }
        let open_thread_now = chrono::Utc::now();
        if open_thread_now.timestamp()
            - OPEN_THREAD_SWEEP_AT.load(std::sync::atomic::Ordering::Relaxed)
            >= OPEN_THREAD_SWEEP_EVERY_SECS
        {
            OPEN_THREAD_SWEEP_AT.store(
                open_thread_now.timestamp(),
                std::sync::atomic::Ordering::Relaxed,
            );
            let sender = daemon.coordination_events.clone();
            super::stall::open_thread_sweep_broadcast(
                &daemon.store,
                open_thread_now,
                move |event| {
                    let _ = sender.send(event);
                },
            );
            if let Err(error) = daemon
                .store
                .project_obligations(&open_thread_now.to_rfc3339())
            {
                eprintln!("[lead] obligation projection failed: {error}");
            }
            let (quiet, on_call) =
                crate::mission_autonomy::quiet_and_call_at_in(&daemon.store, open_thread_now);
            if let Err(error) = daemon
                .store
                .sweep_asks(&open_thread_now.to_rfc3339(), quiet && !on_call)
            {
                eprintln!("[lead] owed asks sweep failed: {error}");
            }
        }
        deliver_lead_reports(&daemon).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

static REFLECTION_SWEEP_AT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

async fn drive_reflection(daemon: &Shared) {
    let now = chrono::Utc::now().timestamp();
    let last = REFLECTION_SWEEP_AT.load(std::sync::atomic::Ordering::Relaxed);
    if now - last < 300 {
        return;
    }
    let Some(_pass) = daemon.queue_pass().await else {
        return;
    };
    REFLECTION_SWEEP_AT.store(now, std::sync::atomic::Ordering::Relaxed);
    let root = crate::coordination::agents_root(&daemon.lead_root);
    for agent in daemon.store.list_agents().unwrap_or_default() {
        if agent.id == lead::SESSION_ID
            || agent.kind != crate::coordination::types::AgentKind::Worker
            || agent.status != crate::coordination::types::AgentStatus::Active
        {
            continue;
        }
        let Ok(home) = crate::coordination::AgentHome::new(&root, &agent.id) else {
            continue;
        };
        if !home.identity_path().exists() {
            continue;
        }
        let _ = home.ensure_repo();
        home.commit("Update agent home");
        let identity = home.last_identity_commit();
        let Some(mut mark) = daemon.store.reflection_mark(&agent.id).ok().flatten() else {
            let latest = daemon
                .store
                .board_since(&agent.id, 0)
                .unwrap_or_default()
                .last()
                .map(|l| l.id)
                .unwrap_or(0);
            let _ = daemon.store.set_reflection_mark(
                &agent.id,
                &crate::reflection::ReflectionMark {
                    last_board_id: latest,
                    last_at: now,
                    identity_commit: identity.map(|(hash, _)| hash),
                    reviews_today: 0,
                    day: crate::reflection::day_key(now),
                    last_plan_board_id: None,
                },
            );
            continue;
        };
        if let Some((hash, subject)) = identity.as_ref()
            && mark.identity_commit.as_deref() != Some(hash.as_str())
        {
            let size = std::fs::metadata(home.identity_path())
                .map(|m| m.len() as usize)
                .unwrap_or(0);
            let notice = crate::reflection::identity_notice(&agent.id, hash, subject, size);
            let at = chrono::Utc::now().to_rfc3339();
            for recipient in [
                ("human", crate::coordination::LOCAL_HUMAN_ID),
                ("agent", lead::SESSION_ID),
            ] {
                let _ = daemon.store.send_direct_message(
                    ("agent", &agent.id),
                    recipient,
                    &notice,
                    &uuid::Uuid::new_v4().to_string(),
                    &at,
                );
            }
            mark.identity_commit = Some(hash.clone());
            let _ = daemon.store.set_reflection_mark(&agent.id, &mark);
        }
        if inbox_busy(&agent.id) {
            continue;
        }
        let Ok(input) = daemon.store.review_input(&agent.id, &mark, now) else {
            continue;
        };
        let last_resolved = daemon
            .store
            .last_resolved_inbox_at(&agent.id)
            .ok()
            .flatten();
        let warm = crate::reflection::warm_cache(last_resolved, now);
        let reviews_today = crate::reflection::reviews_today_for(&mark, now);
        if crate::reflection::review_decision(input.score(), mark.last_at, now, reviews_today, warm)
            == crate::reflection::ReviewDecision::Defer
        {
            continue;
        }
        if super::direct::ensure_agent_inbox(daemon, &agent.id)
            .await
            .is_err()
        {
            continue;
        }
        let inbox = crate::session::inbox_session_id(&agent.id);
        let Some((tx, _, _)) = daemon.ensure_live(&inbox).await else {
            continue;
        };
        let sessions = daemon.sessions.lock().await;
        let Some(live) = sessions
            .get(&inbox)
            .filter(|l| l.input_tx.same_channel(&tx))
        else {
            continue;
        };
        if inbox_busy(&agent.id) {
            continue;
        }
        let envelope = crate::reflection::review_envelope(home.root(), &input, mark.last_at, now);
        let previous = mark.clone();
        let next = crate::reflection::next_review_mark(&mark, &input.board_lines, now);
        if daemon.store.set_reflection_mark(&agent.id, &next).is_err() {
            continue;
        }
        if live
            .parking
            .send(
                &tx,
                crate::harness::LoopInput::UserMessage(envelope)
                    .with_source("daemon", "self_review"),
            )
            .is_err()
            && daemon
                .store
                .set_reflection_mark(&agent.id, &previous)
                .is_err()
        {
            eprintln!("[lead] self-review mark rollback failed for {}", agent.id);
        }
    }
}

fn task_artifacts_block(session_id: &str, created_at: &str) -> String {
    if session_id.trim().is_empty() {
        return String::new();
    }
    let since = chrono::DateTime::parse_from_rfc3339(created_at)
        .map(|t| t.timestamp())
        .unwrap_or(0);
    let dir = crate::artifacts::session_dir_name(session_id);
    let lines: Vec<String> = crate::artifacts::list(session_id)
        .into_iter()
        .filter_map(|a| {
            let v = a.latest().filter(|v| v.created_at >= since)?;
            let path = crate::artifacts::version_dir(&dir, &a.id, v.n)?.join(&v.entry);
            path.exists().then(|| {
                format!(
                    "- {} ({}, v{})",
                    crate::artifacts::markdown_link(session_id, &a.title, &a.id, v.n),
                    a.kind,
                    v.n
                )
            })
        })
        .collect();
    if lines.is_empty() {
        String::new()
    } else {
        lines.join("\n")
    }
}

/// The room post a blocker notice is about, while it is still there to open.
fn blocker_post(
    store: &crate::store::Store,
    marker: &crate::coordination::NotificationMarker,
) -> Option<crate::coordination::types::CoordinationEvent> {
    let blocker = marker.blocker.as_ref()?;
    store
        .event_by_id(blocker.post.as_ref().unwrap_or(&blocker.blocker))
        .ok()
        .flatten()
        .filter(|event| !crate::coordination::unsend::is_unsent(&event.payload))
}

fn report_text(
    task: &Task,
    marker: &crate::coordination::NotificationMarker,
    items: Option<String>,
) -> String {
    if marker.kind == crate::coordination::BLOCKER_ESCALATED || task.created_by_kind == "human" {
        return relay_text(task, marker, items);
    }
    crate::envelope::Envelope::new("mission_task_report")
        .attr("task_id", &task.id)
        .attr("title", &task.title)
        .attr("status", &marker.kind)
        .child("summary", &marker.message)
        .child(
            "artifacts",
            task_artifacts_block(&task.session_id, &task.created_at),
        )
        .child("instructions", WORKFLOW_REPORT)
        .child("reply_style", crate::prompts::REPORT_REPLY)
        .render()
}

const NOTICE_CHARS: usize = 500;

fn notice_text(message: &str) -> String {
    clip_notice(message, NOTICE_CHARS)
}

fn clip_notice(message: &str, max: usize) -> String {
    if message.chars().count() <= max {
        return message.to_string();
    }
    let mut text: String = message.chars().take(max).collect();
    text.push_str("… (the task room has the full post)");
    text
}

/// A relay names the blocker and its owner and nothing else: Lead is passing it
/// on, not picking the task up.
fn relay_text(
    task: &Task,
    marker: &crate::coordination::NotificationMarker,
    items: Option<String>,
) -> String {
    crate::envelope::Envelope::new(crate::coordination::blockers::RELAY_TAG)
        .attr("task_id", &task.id)
        .attr("title", &task.title)
        .attr("owner", if task.created_by_kind == "human" { "human".into() } else { task.notification_target() })
        .attr_opt("notice_id", marker.blocker.as_ref().map(|b| &b.notice))
        .child(
            "note",
            "Relay only. Get this to someone who can settle it, or tell the user. The task stays with its owner.",
        )
        .child_opt("items", items)
        .child("blocker", notice_text(&marker.message))
        .render()
}

/// The outcome first, then the task it is about, in a row the inbox stores uncut.
fn outcome_row(task: &Task, status: &str, message: &str) -> String {
    use crate::attachments::{clip, fit};
    use crate::coordination::desk_inbox::SUMMARY_PART_CHARS;
    use crate::envelope::{Envelope, escape_attr, escape_text};
    let about = Envelope::new("task")
        .attr("id", &task.id)
        .attr("status", status)
        .attr("title", fit(&task.title, 100, escape_attr));
    let render = |text: &str| Envelope::new("task_report").text(text).nested(&about).render();
    let stored = |row: &str| clip(row, usize::MAX, "").chars().count();
    let mut room = SUMMARY_PART_CHARS.saturating_sub(stored(&render("")) + 1);
    // Storing can add spaces that only show in the finished row, so measure that.
    loop {
        let row = render(&fit(message, room, escape_text));
        let over = stored(&row).saturating_sub(SUMMARY_PART_CHARS);
        if over == 0 || room == 0 {
            return row;
        }
        room = room.saturating_sub(over);
    }
}

// Desks read their task room for artifacts; Lead's workflow block would crowd out the outcome.
fn desk_report_text(
    task: &Task,
    marker: &crate::coordination::NotificationMarker,
    post: Option<&crate::coordination::types::CoordinationEvent>,
) -> String {
    let tag = post
        .map(|post| (post, crate::items::desk_tag(&post.payload)))
        .filter(|(_, tag)| !tag.is_empty());
    if tag.is_none() && marker.kind != crate::coordination::BLOCKER {
        return outcome_row(task, &marker.kind, &marker.message);
    }
    // A desk row is clipped, which would cut a long post without saying so.
    let message = if let Some((post, tag)) = tag {
        // The items go first and take from the words' room, so the row keeps both.
        let head = format!("[msg:{}]", post.event_id);
        let words = marker.message.strip_prefix(&head).unwrap_or(&marker.message);
        let room = NOTICE_CHARS.saturating_sub(tag.chars().count());
        format!("{head}{tag}: {}", clip_notice(words.trim_start(), room))
    } else {
        notice_text(&marker.message)
    };
    crate::envelope::Envelope::new("task_report")
        .attr("task_id", &task.id)
        .attr("title", &task.title)
        .attr("status", &marker.kind)
        .text(&message)
        .render()
}

/// Outcomes that must not wait behind a question to the user.
fn is_outcome_report(kind: &str) -> bool {
    matches!(
        kind,
        "done"
            | "failed"
            | "stalled"
            | "blocked"
            | crate::coordination::BLOCKER
            | crate::coordination::BLOCKER_ESCALATED
            | "review_escalated"
            | "member_stopped"
            | "room_limit"
    )
}

/// Relays handed to a Lead loop that has not saved them yet. Saving settles the
/// marker, so one lost with its loop is sent to the next.
static RELAYS_SENT: std::sync::Mutex<
    Vec<(
        String,
        tokio::sync::mpsc::WeakUnboundedSender<LoopInput>,
    )>,
> = std::sync::Mutex::new(Vec::new());


async fn relay_in_flight(daemon: &Shared, notice: &str) -> bool {
    let live = daemon
        .sessions
        .lock()
        .await
        .get(lead::SESSION_ID)
        .filter(|s| !s.join.is_finished())
        .map(|s| s.input_tx.clone());
    let mut sent = RELAYS_SENT.lock().unwrap();
    sent.retain(|(_, tx)| tx.strong_count() > 0);
    sent.iter().any(|(id, tx)| {
        id == notice
            && live
                .as_ref()
                .zip(tx.upgrade())
                .is_some_and(|(live, tx)| live.same_channel(&tx))
    })
}

async fn note_relay_sent(daemon: &Shared, notice: &str) {
    if let Some(live) = daemon.sessions.lock().await.get(lead::SESSION_ID) {
        RELAYS_SENT.lock().unwrap().push((
            notice.to_string(),
            live.input_tx.downgrade(),
        ));
    }
}

pub(super) async fn deliver_lead_reports(daemon: &Shared) {
    // Undelivered markers are the queue; leave them there through a restart seal.
    let Some(_pass) = daemon.queue_pass().await else {
        return;
    };
    let awaiting = lead::awaiting_user();
    let Ok(tasks) = daemon.store.list_tasks(None, None) else {
        return;
    };
    let mut delivered_any = false;
    let mut digest: Vec<String> = Vec::new();
    let mut digested = Vec::new();
    let mark_delivered = |task_id: &str, marker: &crate::coordination::NotificationMarker| {
        let _ = daemon
            .store
            .update_task_in(task_id, &chrono::Utc::now().to_rfc3339(), |t| {
                // Matched by content, not position: the list can change
                // between this read and the write.
                if let Some(n) = t
                    .notifications
                    .iter_mut()
                    .find(|n| !n.delivered && **n == *marker)
                {
                    n.delivered = true;
                }
            });
    };
    for task in tasks {
        for marker in &task.notifications {
            if marker.delivered || marker.target.starts_with("offer:") {
                continue;
            }
            let mut target = marker.target.clone();
            if task.created_by_kind == "human" && target == lead::SESSION_ID
                && marker.kind != crate::coordination::BLOCKER_ESCALATED
            {
                match daemon.store.blocked_task_owner(&task) {
                    Ok(Some(desk)) => target = desk,
                    Ok(None) if marker.blocker.is_some() => (),
                    Ok(None) => {
                        // The board is the requester's surface, but a verdict only they can give needs asking.
                        if matches!(marker.kind.as_str(), "in_review" | "review_escalated") {
                            super::review::ask_user_for_verdict(daemon, &task, "asked");
                        }
                        mark_delivered(&task.id, marker);
                        continue;
                    }
                    Err(_) => continue,
                }
            }
            if target == lead::SESSION_ID {
                let relay = marker
                    .blocker
                    .as_ref()
                    .filter(|_| marker.kind == crate::coordination::BLOCKER_ESCALATED || task.created_by_kind == "human");
                if let Some(relay) = relay
                    && relay_in_flight(daemon, &relay.notice).await
                {
                    continue;
                }
                if awaiting && !is_outcome_report(&marker.kind) {
                    continue;
                }
                let items = blocker_post(&daemon.store, marker)
                    .and_then(|post| crate::items::summary(&post));
                let text = report_text(&task, marker, items);
                if let Some(relay) = relay.filter(|_| awaiting) {
                    // Keep the relay separate so its own saved input receipts it.
                    let item = crate::harness::QueuedInput {
                        id: format!("relay:{}", relay.notice),
                        text,
                        source: None,
                    };
                    if let Err(error) = daemon.deliver(lead::SESSION_ID, LoopInput::Queue(item)).await {
                        eprintln!("[lead] relay not queued: {error}");
                        continue;
                    }
                } else if awaiting {
                    digest.push(text);
                    digested.push((task.id.clone(), marker.clone()));
                    continue;
                } else if let Err(error) = daemon
                    .deliver_wake(lead::SESSION_ID, LoopInput::UserMessage(text))
                    .await
                {
                    eprintln!("[lead] report for {} not delivered: {error}", task.id);
                    continue;
                }
                delivered_any = true;
                match relay {
                    Some(relay) => note_relay_sent(daemon, &relay.notice).await,
                    None => mark_delivered(&task.id, marker),
                }
            } else {
                let post = blocker_post(&daemon.store, marker);
                let text = desk_report_text(&task, marker, post.as_ref());
                let now = chrono::Utc::now().to_rfc3339();
                let reply_thread = daemon
                    .store
                    .task_requester(&task.id)
                    .ok()
                    .flatten()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| "human".to_string());
                let event = crate::coordination::desk_inbox::NewDeskEvent {
                    agent_id: target,
                    kind: "task_report".to_string(),
                    thread_id: Some(task.thread_id.clone()),
                    reply_thread: Some(reply_thread),
                    source_ref: Some(format!("task-report:{}:{}", task.id, marker.kind)),
                    priority: 30,
                    is_mention: false,
                    summary: text,
                    payload: Some(serde_json::json!({
                        "task_id": task.id,
                        "kind": marker.kind,
                        "session_id": task.session_id,
                        "blocker": marker.blocker.as_ref().map(|b| &b.blocker),
                    })),
                    deadline_at: None,
                    wake: true,
                };
                if let Err(error) = daemon
                    .store
                    .deliver_desk_notice(&task.id, marker, &event, &now)
                {
                    eprintln!(
                        "[lead] enqueue task_report for {} on {}: {error}",
                        marker.target, task.id
                    );
                }
            }
        }
    }
    if !digest.is_empty() {
        let text = format!(
            "{}\n{}",
            crate::envelope::Envelope::new("report_digest")
                .child(
                    "note",
                    "Outcomes that arrived while you waited on the user."
                )
                .render(),
            digest.join("\n")
        );
        let item = crate::harness::QueuedInput {
            id: uuid::Uuid::new_v4().to_string(),
            text,
            source: None,
        };
        match daemon
            .deliver(lead::SESSION_ID, LoopInput::Queue(item))
            .await
        {
            Ok(_) => {
                for (task_id, marker) in &digested {
                    mark_delivered(task_id, marker);
                }
                delivered_any = true;
            }
            Err(error) => eprintln!("[lead] report digest not delivered: {error}"),
        }
    }
    if delivered_any && let Ok(tasks) = daemon.store.list_tasks(None, None) {
        super::autonomy::mark_board_seen(&tasks);
    }
}

fn tracing_log_dispatch_failure(task_id: &str, error: &str) {
    eprintln!("[lead] dispatch {task_id} failed: {error}");
}

fn autonomy_view() -> serde_json::Value {
    let state = crate::mission_autonomy::load();
    serde_json::json!({
        "on": state.settings.on,
        "round_minutes": state.settings.round_minutes,
        "quiet_start": state.settings.quiet_start,
        "quiet_end": state.settings.quiet_end,
        "utc_offset_minutes": state.settings.utc_offset_minutes,
        "open_thread_posts": state.settings.open_thread_posts,
        "open_thread_post_agents": state.settings.open_thread_post_agents,
        "in_quiet_hours": crate::mission_autonomy::in_quiet_hours(&state.settings),
        "last_round_at": (state.last_round_at > 0).then_some(state.last_round_at),
        "last_round_summary": state.last_round_summary,
        "next_round_at": crate::mission_autonomy::next_round_at(&state),
        "followups": state.followups,
        "wakes": state.followups,
        "held_pings": state.held_pings.len(),
        "pings_sent": state.pings_sent,
        "has_brief": !crate::mission_autonomy::read_brief().trim().is_empty(),
    })
}

#[derive(Deserialize)]
struct AutonomyReq {
    #[serde(default)]
    on: Option<bool>,
    #[serde(default)]
    round_minutes: Option<u32>,
    #[serde(default)]
    quiet_start: Option<String>,
    #[serde(default)]
    quiet_end: Option<String>,
    #[serde(default)]
    utc_offset_minutes: Option<i32>,
    #[serde(default)]
    open_thread_posts: Option<bool>,
    #[serde(default)]
    open_thread_post_agents: Option<Vec<String>>,
}

async fn autonomy() -> Response {
    Json(autonomy_view()).into_response()
}

async fn update_autonomy(Json(req): Json<AutonomyReq>) -> Response {
    for clock in [&req.quiet_start, &req.quiet_end].into_iter().flatten() {
        if !clock.is_empty() && !crate::mission_autonomy::valid_clock(clock) {
            return api_error(
                StatusCode::BAD_REQUEST,
                format!("quiet hours must be HH:MM, got `{clock}`"),
            );
        }
    }
    let result = crate::mission_autonomy::update(|state| {
        if let Some(on) = req.on {
            if on && !state.settings.on {
                state.last_round_at = 0;
                state.last_digest.clear();
            }
            state.settings.on = on;
        }
        if let Some(minutes) = req.round_minutes {
            state.settings.round_minutes =
                minutes.clamp(crate::mission_autonomy::MIN_ROUND_MINUTES, 24 * 60);
        }
        if let Some(start) = req.quiet_start {
            state.settings.quiet_start = Some(start).filter(|s| !s.is_empty());
        }
        if let Some(offset) = req.utc_offset_minutes.filter(|m| m.abs() <= 14 * 60) {
            state.settings.utc_offset_minutes = Some(offset);
        }
        if let Some(end) = req.quiet_end {
            state.settings.quiet_end = Some(end).filter(|s| !s.is_empty());
        }
        if let Some(enabled) = req.open_thread_posts {
            state.settings.open_thread_posts = enabled;
        }
        if let Some(agents) = req.open_thread_post_agents {
            state.settings.open_thread_post_agents = agents
                .into_iter()
                .map(|agent| agent.trim().to_string())
                .filter(|agent| !agent.is_empty())
                .collect();
        }
    });
    match result {
        Ok(()) => Json(autonomy_view()).into_response(),
        Err(error) => mission_error(error),
    }
}
