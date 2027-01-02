use super::api_error;
use axum::Router;
use axum::extract::{Json, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use serde::Deserialize;

use crate::coordination::types::CoordinationEvent;
use crate::coordination::{Task, TaskFilter, TaskLink, TaskLinkKind, TaskStatus};
use crate::serve::task_summary;

use super::{LoopInput, Shared, direct};

pub const COORDINATION_THREAD: &str = "system";

static ROOM_WAKE_NUDGE: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// A wake older than this when the loop reaches it (the daemon was down) is
/// dropped: the room has moved on, and a late turn would answer stale news.
const ROOM_WAKE_MAX_AGE_SECS: i64 = 30 * 60;

/// Persist a room wake and nudge the loop. The row, not the nudge, is the wake.
pub fn queue_coordination_wake(store: &crate::store::Store, event: CoordinationEvent) {
    if let Err(error) = store.queue_room_wake(&event.event_id, &event.thread_id, &event.created_at)
    {
        eprintln!(
            "[coordination] room wake not queued for {}: {error}",
            event.event_id
        );
    }
    ROOM_WAKE_NUDGE.notify_one();
}

pub async fn coordination_wake_loop(d: Shared) {
    loop {
        drain_room_wakes(&d).await;
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            ROOM_WAKE_NUDGE.notified(),
        )
        .await;
    }
}

pub(super) async fn drain_room_wakes(d: &Shared) {
    let now = chrono::Utc::now();
    let pending = match d.store.list_pending_room_wakes(50, &now.to_rfc3339()) {
        Ok(pending) => pending,
        Err(error) => {
            eprintln!("[coordination] room wakes unreadable: {error}");
            return;
        }
    };
    for event in pending {
        let Some(_pass) = d.queue_pass().await else {
            return;
        };
        let stale = chrono::DateTime::parse_from_rfc3339(&event.created_at).is_ok_and(|t| {
            (now - t.with_timezone(&chrono::Utc)).num_seconds() > ROOM_WAKE_MAX_AGE_SECS
        });
        // Left pending on a store error, so the blocker is tried again.
        if let Err(error) = tell_owner_of_blocker(d, &event).await {
            eprintln!(
                "[coordination] blocker {} not routed: {error}",
                event.event_id
            );
            continue;
        }
        if !stale {
            wake_coordination_thread_participants(d, &event).await;
        }
        if d.store
            .mark_direct_delivered(
                &event.event_id,
                "room",
                &event.thread_id,
                &chrono::Utc::now().to_rfc3339(),
            )
            .is_ok()
        {
            crate::session::emit_device_event(serde_json::json!({
                "kind": "coordination_event",
                "event": {
                    "event_type": "direct_message.delivered",
                    "event_id": event.event_id,
                    "thread_id": event.thread_id,
                },
            }));
        }
    }
}

pub fn router() -> Router<Shared> {
    Router::new()
        .route("/coordination/tasks", get(list_tasks).post(create_task))
        .route(
            "/coordination/tasks/{task_id}",
            get(get_task).patch(update_task),
        )
        .route(
            "/coordination/tasks/{task_id}/status",
            post(set_task_status),
        )
        .route(
            "/coordination/tasks/{task_id}/links",
            get(task_links).post(link_tasks),
        )
        .route(
            "/coordination/tasks/{task_id}/links/{other_id}",
            delete(unlink_tasks),
        )
        .route("/coordination/tasks/{task_id}/turns", get(task_turns))
        .route("/coordination/tasks/{task_id}/log", get(task_log))
        .route(
            "/coordination/tasks/{task_id}/agents",
            get(task_agents).post(add_task_agent),
        )
        .route(
            "/coordination/tasks/{task_id}/agents/{agent_id}",
            delete(remove_task_agent),
        )
        .route(
            "/coordination/tasks/{task_id}/agents/{agent_id}/lease",
            post(transfer_task_lease),
        )
        .route("/coordination/tasks/{task_id}/verdict", post(task_verdict))
        .route(
            "/coordination/threads/{thread_id}/events",
            get(thread_events),
        )
        .route(
            "/coordination/threads/{thread_id}/messages",
            post(post_message),
        )
}

#[derive(Deserialize)]
pub struct CoordinationTasksQuery {
    #[serde(default)]
    pub after_priority: Option<i64>,
    #[serde(default)]
    pub after_created: Option<String>,
    #[serde(default)]
    pub after_id: Option<String>,
    #[serde(default = "default_limit")]
    pub limit: u32,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub view: Option<String>,
    /// `recent`: most recently updated first, paged by `offset`.
    #[serde(default)]
    pub order: Option<String>,
    #[serde(default)]
    pub offset: u32,
}

fn default_limit() -> u32 {
    50
}

pub fn parse_task_status(value: &str) -> Result<TaskStatus, String> {
    serde_json::from_str(&format!("\"{value}\""))
        .map_err(|_| format!("unknown task status: {value}"))
}

#[derive(Deserialize)]
pub struct CoordinationTaskReq {
    #[serde(default)]
    pub id: Option<String>,
    pub title: String,
    #[serde(default)]
    pub description: String,
    pub session_id: String,
    #[serde(default)]
    pub plan: Option<String>,
    #[serde(default)]
    pub priority: i64,
}

#[derive(Deserialize)]
pub struct CoordinationTaskPatch {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub plan: Option<String>,
    #[serde(default)]
    pub priority: Option<i64>,
}

#[derive(Deserialize)]
pub struct CoordinationTaskStatusReq {
    pub status: String,
}

#[derive(Deserialize)]
pub struct CoordinationTaskLinkReq {
    pub to_task_id: String,
    #[serde(default)]
    pub kind: Option<String>,
}

#[derive(Deserialize)]
pub struct TaskVerdictReq {
    pub verdict: String,
    #[serde(default)]
    pub checklist_revision: Option<u64>,
    #[serde(default)]
    pub findings: Vec<String>,
}

/// POST /coordination/tasks/{task_id}/verdict — the human's approve or send-back
/// on a task in review, through the same path `submit_review` takes.
pub(super) async fn task_verdict(
    State(d): State<Shared>,
    Path(task_id): Path<String>,
    Json(req): Json<TaskVerdictReq>,
) -> Response {
    let waiver = req.verdict.trim() == "waive";
    let approve = match req.verdict.trim() {
        "approve" | "waive" => true,
        "changes" => false,
        other => {
            return api_error(
                StatusCode::BAD_REQUEST,
                format!("verdict must be approve, changes or waive, got `{other}`"),
            );
        }
    };
    let findings: Vec<String> = req
        .findings
        .iter()
        .map(|f| f.trim().to_string())
        .filter(|f| !f.is_empty())
        .collect();
    if !approve && findings.is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "changes needs findings: say what to fix",
        );
    }
    let task = match d.store.get_task(&task_id) {
        Ok(Some(task)) => task,
        Ok(None) => return api_error(StatusCode::NOT_FOUND, format!("no task `{task_id}`")),
        Err(error) => {
            return api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("load task: {error}"),
            );
        }
    };
    let state = match d.store.task_state(&task_id) {
        Ok(Some(s)) => s,
        Ok(None) => return api_error(StatusCode::NOT_FOUND, "task ledger not found"),
        Err(e) => return store_error(e),
    };
    if let Err(error) = state.check_reviewed_revision(req.checklist_revision) {
        return api_error(StatusCode::CONFLICT, error.to_string());
    }
    // A human can explicitly accept this held report without checking it. This
    // is a verdict on that report only, never a standing waiver on future work.
    if waiver && !state.requires_human_verdict() {
        return api_error(
            StatusCode::CONFLICT,
            "Only human review on a finished report may be waived here",
        );
    }
    if task.status != TaskStatus::InReview {
        return api_error(
            StatusCode::CONFLICT,
            format!("task `{task_id}` is {}, not in_review", task.status),
        );
    }
    let mut findings = findings;
    if waiver {
        findings.insert(
            0,
            "User explicitly waived review of this report.".to_owned(),
        );
    }
    let workspace =
        crate::members::task_workspace(&d.store, &task).unwrap_or_else(|| d.lead_root.clone());
    let ctx = crate::ToolContext::with_owner(workspace, "user")
        .unwrap_or_else(|_| crate::ToolContext::with_owner("/", "user").unwrap())
        .with_agent_id("user")
        .with_store_path(crate::store::default_db_path());
    match crate::review_tools::apply_verdict(
        &ctx,
        &d.store,
        &task,
        &state,
        approve,
        &findings,
        crate::review_tools::VerdictBy::Human,
        chrono::Utc::now().to_rfc3339(),
    ) {
        Ok(done) => Json(serde_json::json!({
            "task_id": done.id,
            "status": done.status.as_str(),
        }))
        .into_response(),
        Err(error) => api_error(StatusCode::CONFLICT, error.to_string()),
    }
}

#[derive(Deserialize)]
pub struct CoordinationTaskAgentReq {
    pub agent_id: String,
    #[serde(default)]
    pub role: String,
    #[serde(default)]
    pub work_session_id: Option<String>,
    #[serde(default)]
    pub scope: String,
    #[serde(default = "default_agent_status")]
    pub status: String,
}

fn default_agent_status() -> String {
    "pending".into()
}

#[derive(Deserialize)]
pub struct CoordinationTransferLeaseReq {
    pub to_agent_id: String,
}

#[derive(Deserialize)]
pub struct CoordinationEventsQuery {
    #[serde(default)]
    pub after_sequence: u64,
    #[serde(default = "default_limit")]
    pub limit: u32,
}

#[derive(Deserialize, serde::Serialize)]
pub struct CoordinationMessageReq {
    pub body: String,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub to: Vec<String>,
    /// Files the way older apps send them. Only refused, never read.
    #[serde(default, skip_serializing)]
    pub attachments: serde_json::Value,
    #[serde(default)]
    pub meta: Vec<crate::items::Input>,
}

async fn list_tasks(State(d): State<Shared>, Query(q): Query<CoordinationTasksQuery>) -> Response {
    let after = match (
        q.after_priority,
        q.after_created.as_deref(),
        q.after_id.as_deref(),
    ) {
        (Some(priority), Some(created), Some(id)) => Some((priority, created, id)),
        (None, None, None) => None,
        _ => {
            return api_error(
                StatusCode::BAD_REQUEST,
                "after_priority, after_created and after_id must be provided together",
            );
        }
    };
    let status = match q.status.as_deref().filter(|s| !s.trim().is_empty()) {
        Some(raw) => match parse_task_status(raw) {
            Ok(status) => Some(status),
            Err(message) => return api_error(StatusCode::BAD_REQUEST, message),
        },
        None => None,
    };
    let filter = TaskFilter {
        status,
        agent_id: q.agent_id.as_deref().filter(|s| !s.trim().is_empty()),
    };
    let summary = q.view.as_deref() == Some("summary");
    let limit = q.limit.clamp(1, 500);
    let page = if q.order.as_deref() == Some("recent") {
        d.store.list_tasks_recent(&filter, q.offset, limit)
    } else {
        d.store.list_tasks_page(&filter, after, limit)
    };
    match page {
        Ok(tasks) if summary => Json(
            tasks
                .iter()
                .map(|task| task_summary(task_with_sub_status(&d.store, task)))
                .collect::<Vec<_>>(),
        )
        .into_response(),
        Ok(tasks) => Json(
            tasks
                .iter()
                .map(|task| task_with_sub_status(&d.store, task))
                .collect::<Vec<_>>(),
        )
        .into_response(),
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("list tasks: {error}"),
        ),
    }
}

async fn create_task(State(d): State<Shared>, Json(req): Json<CoordinationTaskReq>) -> Response {
    let title = req.title.trim();
    if title.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "title is required");
    }
    if crate::session::is_inbox_session_id(req.session_id.trim()) {
        return api_error(
            StatusCode::BAD_REQUEST,
            "session_id names an agent's inbox; route to a work session instead",
        );
    }
    let Some(target_path) = crate::session::state_path_for_id(req.session_id.trim()) else {
        return api_error(
            StatusCode::BAD_REQUEST,
            "session_id must name a real session",
        );
    };
    if crate::session::read_session_meta(&target_path).is_none() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "session_id must name a real session",
        );
    }
    let session_id = crate::session::session_id_for_state_path(&target_path);
    let now = chrono::Utc::now().to_rfc3339();
    let id = req
        .id
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let mut task = Task::filed_by_human(
        id,
        title.to_string(),
        req.description.trim().to_string(),
        session_id.clone(),
        req.priority,
        now,
    );
    if let Some(plan) = req.plan {
        task.plan = plan.trim().to_string();
    }
    match d.store.create_task(&task) {
        Ok(()) => (StatusCode::CREATED, shown_task(&d.store, &task)).into_response(),
        Err(error @ crate::store::StoreError::SessionAssigned { .. }) => {
            api_error(StatusCode::CONFLICT, error.to_string())
        }
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("create task: {error}"),
        ),
    }
}

fn shown_task(store: &crate::store::Store, task: &Task) -> Response {
    let mut view = serde_json::to_value(task).unwrap_or_default();
    crate::items::show_brief(store, task, &mut view);
    Json(view).into_response()
}

/// The task as stored, plus the derived board fields (`status_reason`,
/// `waiting_on`, `current_step`). Additive, so older clients ignore them.
pub(super) fn task_with_sub_status(store: &crate::store::Store, task: &Task) -> serde_json::Value {
    let mut value = serde_json::to_value(task).unwrap_or_default();
    if let (Some(map), Ok(serde_json::Value::Object(extra))) = (
        value.as_object_mut(),
        serde_json::to_value(store.board_sub_status(task)),
    ) {
        map.extend(extra);
        map.extend(crate::task_state_tools::api_fields(store, task));
        // The lease holder is the room's turn holder; `since` is unix seconds.
        if let Ok(Some(lease)) = store.lease_of(&task.id) {
            let since = chrono::DateTime::parse_from_rfc3339(&lease.acquired_at)
                .map(|at| at.timestamp())
                .unwrap_or(0);
            map.insert(
                "turn".into(),
                serde_json::json!({"agent": lease.agent_id, "since": since}),
            );
        }
    }
    crate::items::show_brief(store, task, &mut value);
    value
}

async fn get_task(State(d): State<Shared>, Path(task_id): Path<String>) -> Response {
    match d.store.get_task(&task_id) {
        Ok(Some(task)) => Json(task_with_sub_status(&d.store, &task)).into_response(),
        Ok(None) => api_error(StatusCode::NOT_FOUND, "no such task"),
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("get task: {error}"),
        ),
    }
}

pub(super) async fn update_task(
    State(d): State<Shared>,
    Path(task_id): Path<String>,
    Json(req): Json<CoordinationTaskPatch>,
) -> Response {
    let now = chrono::Utc::now().to_rfc3339();
    let title = req
        .title
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty());
    let description = req.description.as_deref().map(str::trim);
    let plan = req.plan.as_deref().map(str::trim);
    let before = match d.store.get_task(&task_id) {
        Ok(Some(task)) => task,
        Ok(None) => return api_error(StatusCode::NOT_FOUND, "no such task"),
        Err(error) => {
            return api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("load task: {error}"),
            );
        }
    };
    // An app gives back the brief as it was shown; that is no edit.
    let description = description
        .filter(|text| *text != crate::items::shown_description(&d.store, &before).trim());
    let description_scope_changed =
        description.is_some_and(|updated| updated != before.description.trim());
    match d
        .store
        .update_task_full(&task_id, title, description, plan, req.priority, &now)
    {
        Ok(true) => match d.store.get_task(&task_id) {
            Ok(Some(task)) => {
                if description_scope_changed {
                    let body = format!(
                        "Task scope updated through the coordination API:\n{}",
                        crate::items::shown_description(&d.store, &task)
                    );
                    let event = CoordinationEvent {
                        event_id: uuid::Uuid::new_v4().to_string(),
                        thread_id: task.thread_id.clone(),
                        partition_key: format!("thread:{}", task.thread_id),
                        sequence: 0,
                        event_type: "task.updated".into(),
                        actor_kind: "human".into(),
                        actor_id: "human".into(),
                        payload_version: 1,
                        payload: serde_json::json!({
                            "body": body,
                            "task_id": task.id,
                            "scope_changed": true,
                        }),
                        causation_id: None,
                        correlation_id: Some(task.id.clone()),
                        idempotency_key: uuid::Uuid::new_v4().to_string(),
                        created_at: now,
                    };
                    match d.store.append_event(&event) {
                        Ok(saved) => {
                            crate::session::emit_device_event(serde_json::json!({
                                "kind": "coordination_event",
                                "event": saved.clone(),
                            }));
                            queue_coordination_wake(&d.store, saved);
                        }
                        Err(error) => {
                            eprintln!(
                                "[coordination] scope update event not recorded for {task_id}: {error}"
                            );
                        }
                    }
                }
                shown_task(&d.store, &task)
            }
            _ => api_error(StatusCode::INTERNAL_SERVER_ERROR, "task vanished"),
        },
        Ok(false) => api_error(StatusCode::NOT_FOUND, "no such task"),
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("update task: {error}"),
        ),
    }
}

async fn set_task_status(
    State(d): State<Shared>,
    Path(task_id): Path<String>,
    Json(req): Json<CoordinationTaskStatusReq>,
) -> Response {
    let status = match parse_task_status(req.status.trim()) {
        Ok(status) => status,
        Err(message) => return api_error(StatusCode::BAD_REQUEST, message),
    };
    let now = chrono::Utc::now().to_rfc3339();
    let note = format!("Marked {status} on the board.");
    match d.store.move_task(&task_id, status, &note, &now) {
        Ok(task) => shown_task(&d.store, &task),
        Err(error) => store_error(error),
    }
}

/// The response for a store error: refused transitions are conflicts.
pub(super) fn store_error(error: crate::store::StoreError) -> Response {
    use crate::store::StoreError;
    let code = match &error {
        StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows) => StatusCode::NOT_FOUND,
        StoreError::ChecklistConflict(_)
        | StoreError::HumanReviewRequired(_)
        | StoreError::AlreadyTerminal { .. }
        | StoreError::NotRetryable { .. }
        | StoreError::InvalidTransition { .. }
        | StoreError::NotRevisable { .. }
        | StoreError::StaleTaskState { .. }
        | StoreError::WorkerBusy { .. }
        | StoreError::DependencyCycle { .. } => StatusCode::CONFLICT,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (code, error.to_string()).into_response()
}

async fn task_links(State(d): State<Shared>, Path(task_id): Path<String>) -> Response {
    match d.store.task_links(&task_id) {
        Ok(links) => {
            let blockers = d.store.blockers_of(&task_id).unwrap_or_default();
            Json(serde_json::json!({ "links": links, "blocked_by": blockers })).into_response()
        }
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("task links: {error}"),
        ),
    }
}

async fn link_tasks(
    State(d): State<Shared>,
    Path(task_id): Path<String>,
    Json(req): Json<CoordinationTaskLinkReq>,
) -> Response {
    let to_task_id = req.to_task_id.trim();
    if to_task_id.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "to_task_id is required");
    }
    if to_task_id == task_id {
        return api_error(StatusCode::BAD_REQUEST, "a task cannot link to itself");
    }
    let kind = match req.kind.as_deref().unwrap_or("blocks") {
        "blocks" => TaskLinkKind::Blocks,
        "relates_to" => TaskLinkKind::RelatesTo,
        other => {
            return api_error(
                StatusCode::BAD_REQUEST,
                format!("unknown link kind: {other}"),
            );
        }
    };
    let now = chrono::Utc::now().to_rfc3339();
    let link = TaskLink {
        from_task_id: task_id,
        to_task_id: to_task_id.to_string(),
        kind,
        created_at: now,
    };
    match d.store.link_tasks(&link) {
        Ok(()) => (StatusCode::CREATED, Json(link)).into_response(),
        Err(error) => store_error(error),
    }
}

async fn unlink_tasks(
    State(d): State<Shared>,
    Path((task_id, other_id)): Path<(String, String)>,
) -> Response {
    let mut removed = false;
    for (from, to) in [
        (task_id.as_str(), other_id.as_str()),
        (other_id.as_str(), task_id.as_str()),
    ] {
        for kind in [TaskLinkKind::Blocks, TaskLinkKind::RelatesTo] {
            match d.store.unlink_tasks(from, to, &kind) {
                Ok(true) => removed = true,
                Ok(false) => {}
                Err(error) => {
                    return api_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("unlink tasks: {error}"),
                    );
                }
            }
        }
    }
    if removed {
        StatusCode::NO_CONTENT.into_response()
    } else {
        api_error(StatusCode::NOT_FOUND, "no such link")
    }
}

async fn task_agents(State(d): State<Shared>, Path(task_id): Path<String>) -> Response {
    match d.store.list_task_agents(&task_id) {
        Ok(agents) => Json(agents).into_response(),
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("task agents: {error}"),
        ),
    }
}

async fn task_turns(State(d): State<Shared>, Path(task_id): Path<String>) -> Response {
    match d.store.list_turns(&task_id) {
        Ok(turns) => Json(turns).into_response(),
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("task turns: {error}"),
        ),
    }
}

#[derive(Deserialize)]
struct TaskLogQuery {
    #[serde(default)]
    before: Option<i64>,
    #[serde(default)]
    limit: Option<u32>,
}

async fn task_log(
    State(d): State<Shared>,
    Query(q): Query<TaskLogQuery>,
    Path(task_id): Path<String>,
) -> Response {
    match d
        .store
        .task_log(&task_id, q.before, q.limit.unwrap_or(50).clamp(1, 200))
    {
        Ok(rows) => Json(rows).into_response(),
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("task log: {error}"),
        ),
    }
}

async fn add_task_agent(
    State(d): State<Shared>,
    Path(task_id): Path<String>,
    Json(req): Json<CoordinationTaskAgentReq>,
) -> Response {
    let agent_id = req.agent_id.trim();
    if agent_id.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "agent_id is required");
    }
    let now = chrono::Utc::now().to_rfc3339();
    match d.store.add_task_agent_full(
        &task_id,
        agent_id,
        req.role.trim(),
        req.work_session_id.as_deref(),
        req.scope.trim(),
        req.status.trim(),
        &now,
    ) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("add task agent: {error}"),
        ),
    }
}

async fn remove_task_agent(
    State(d): State<Shared>,
    Path((task_id, agent_id)): Path<(String, String)>,
) -> Response {
    match d
        .store
        .remove_task_agent(&task_id, &agent_id, &chrono::Utc::now().to_rfc3339())
    {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => api_error(StatusCode::NOT_FOUND, "agent is not on this task"),
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("remove task agent: {error}"),
        ),
    }
}

async fn transfer_task_lease(
    State(d): State<Shared>,
    Path((task_id, agent_id)): Path<(String, String)>,
    Json(req): Json<CoordinationTransferLeaseReq>,
) -> Response {
    let to_agent = req.to_agent_id.trim();
    if to_agent.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "to_agent_id is required");
    }
    let now = chrono::Utc::now().to_rfc3339();
    // An in-progress assignment always goes through the atomic turn handoff.
    // A missing workspace may prevent seating a new worker; it must not
    // downgrade the operation into changing the lease without the reporter.
    let live_task = match d.store.get_task(&task_id) {
        Ok(task) => task.filter(|t| t.status == TaskStatus::InProgress),
        Err(error) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()),
    };
    let mut body = format!("Session lease transferred from {agent_id} to {to_agent}");
    let moved = match &live_task {
        Some(task) => {
            let handover = crate::coordination::handoffs::Handover {
                id: uuid::Uuid::new_v4().to_string(),
                task_id: task_id.clone(),
                from_agent: agent_id.clone(),
                to_agent: to_agent.to_string(),
                done: "The user moved the turn.".to_string(),
                next: String::new(),
                risks: String::new(),
                files: Vec::new(),
                created_at: now.clone(),
                acked_at: None,
            };
            crate::members::pass_turn(&d.store, task, to_agent, &handover, &now).map(|passed| {
                body = crate::members::handover_body(&handover, &passed);
            })
        }
        None => d
            .store
            .transfer_task_session_lease(&task_id, &agent_id, to_agent)
            .map_err(|e| e.to_string()),
    };
    match moved {
        Ok(()) => {
            if let Ok(Some(task)) = d.store.get_task(&task_id) {
                let event = CoordinationEvent {
                    event_id: uuid::Uuid::new_v4().to_string(),
                    partition_key: format!("thread:{}", task.thread_id),
                    thread_id: task.thread_id.clone(),
                    sequence: 0,
                    event_type: "task.lease_transferred".to_string(),
                    actor_kind: "system".to_string(),
                    actor_id: "coordination".to_string(),
                    payload_version: 1,
                    payload: serde_json::json!({
                        "body": body,
                        "task_id": task_id,
                        "from_agent_id": agent_id,
                        "to_agent_id": to_agent,
                    }),
                    causation_id: None,
                    correlation_id: Some(task_id.clone()),
                    idempotency_key: uuid::Uuid::new_v4().to_string(),
                    created_at: now,
                };
                if let Ok(saved) = d.store.append_event(&event) {
                    let _ = d.coordination_events.send(saved.clone());
                    crate::session::emit_device_event(serde_json::json!({
                        "kind": "coordination_event",
                        "event": saved.clone(),
                    }));
                    queue_coordination_wake(&d.store, saved);
                }
            }
            StatusCode::NO_CONTENT.into_response()
        }
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("transfer task lease: {error}"),
        ),
    }
}

async fn thread_events(
    State(d): State<Shared>,
    Query(q): Query<CoordinationEventsQuery>,
    Path(thread_id): Path<String>,
) -> Response {
    match d
        .store
        .events_for_thread(&thread_id, q.after_sequence, q.limit.clamp(1, 500))
    {
        Ok(events) => Json(events).into_response(),
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("thread events: {error}"),
        ),
    }
}

pub(super) async fn post_message(
    State(d): State<Shared>,
    Path(thread_id): Path<String>,
    Json(mut req): Json<CoordinationMessageReq>,
) -> Response {
    if let Err(refused) = super::check_items(&req.body, &mut req.meta, false) {
        return refused;
    }
    if let Err(refused) = super::refuse_old_files(&req.attachments) {
        return refused;
    }
    let key = req
        .idempotency_key
        .as_deref()
        .map(str::trim)
        .filter(|key| !key.is_empty())
        .map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_string);
    use sha2::{Digest, Sha256};
    let fingerprint = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&req).expect("a note request serializes"))
    );
    let replay = |saved: CoordinationEvent| {
        let changed = !super::repeats(&saved.payload, &fingerprint);
        if saved.actor_kind != "human" || saved.event_type != "message.posted" || changed {
            return super::idempotency_conflict();
        }
        Json(saved).into_response()
    };
    match d.store.message_for_key(&thread_id, "human", &key) {
        Ok(Some(saved)) => return replay(saved),
        Ok(None) => {}
        Err(error) => {
            return api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("look up note: {error}"),
            );
        }
    }
    let has_items = !req.meta.is_empty();
    let meta = std::mem::take(&mut req.meta);
    let (body, meta) = match super::prepare_body(&d, ("human", "human"), &req.body, meta).await {
        Ok(prepared) => prepared,
        Err(refused) => return refused,
    };
    if body.is_empty() && !has_items {
        return api_error(StatusCode::BAD_REQUEST, "body is required");
    }
    let now = chrono::Utc::now().to_rfc3339();
    let mut payload = serde_json::json!({
        "body": body,
        "thread_id": thread_id,
        "request_fingerprint": fingerprint,
    });
    if let Some(meta) = meta {
        payload["meta"] = meta;
    }
    let to: Vec<&str> = req
        .to
        .iter()
        .map(|a| a.trim())
        .filter(|a| !a.is_empty())
        .collect();
    if !to.is_empty() {
        let Ok(Some(task)) = d.store.get_task_by_thread(&thread_id) else {
            return api_error(
                StatusCode::BAD_REQUEST,
                "only a task's room can address its members",
            );
        };
        let roster = d.store.list_task_agents(&task.id).unwrap_or_default();
        if let Some(stranger) = to.iter().find(|a| {
            **a != crate::lead::SESSION_ID
                && !roster
                    .iter()
                    .any(|m| m.agent_id == **a && m.removed_at.is_none())
        }) {
            return api_error(
                StatusCode::BAD_REQUEST,
                format!("{stranger} isn't on this task"),
            );
        }
        if crate::members::task_workspace(&d.store, &task).is_some() {
            crate::members::seat_holder(&d.store, &task);
            for agent in to.iter().filter(|a| **a != crate::lead::SESSION_ID) {
                if let Err(error) = crate::members::seat(&d.store, &task, agent, &now) {
                    return api_error(StatusCode::CONFLICT, error);
                }
            }
        }
        payload["to"] = serde_json::json!(to);
    }
    let event = CoordinationEvent {
        event_id: uuid::Uuid::new_v4().to_string(),
        partition_key: format!("thread:{thread_id}"),
        thread_id: thread_id.clone(),
        sequence: 0,
        event_type: "message.posted".to_string(),
        actor_kind: "human".to_string(),
        actor_id: "human".to_string(),
        payload_version: 1,
        payload,
        causation_id: None,
        correlation_id: None,
        idempotency_key: key,
        created_at: now,
    };
    match d.store.append_event(&event) {
        Ok(saved) if saved.event_id != event.event_id => replay(saved),
        Ok(saved) => {
            let _ = d.coordination_events.send(saved.clone());
            crate::session::emit_device_event(serde_json::json!({
                "kind": "coordination_event",
                "event": saved.clone(),
            }));
            queue_coordination_wake(&d.store, saved.clone());
            Json(saved).into_response()
        }
        Err(error) => api_error(
            StatusCode::CONFLICT,
            format!("post coordination message: {error}"),
        ),
    }
}

fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
pub fn board_message_envelope(event: &CoordinationEvent, history: &[CoordinationEvent]) -> String {
    board_message_envelope_with_task(event, history, None, None)
}

pub fn board_message_envelope_with_task(
    event: &CoordinationEvent,
    history: &[CoordinationEvent],
    task: Option<&Task>,
    ledger: Option<&str>,
) -> String {
    let body = event
        .payload
        .get("body")
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    let mut envelope = crate::envelope::Envelope::new("coordination_board_message")
        .attr("thread_id", &event.thread_id)
        .attr("from_id", &event.actor_id)
        .attr("from_kind", &event.actor_kind);
    envelope = crate::coordination::typed::envelope_attrs(envelope, &event.payload);
    let mut ledger_xml = None;
    if let Some(t) = task {
        envelope = envelope
            .attr("task_id", &t.id)
            .attr("task_title", &t.title)
            .attr("task_status", t.status.to_string())
            .child("task_plan", t.plan.trim());
        // A ledger update's body already is the delta; the full ledger would bury it.
        ledger_xml = ledger.filter(|l| !l.is_empty() && event.event_type != "task.state_updated");
    }
    let note = if event.event_type == "task.lease_transferred" {
        "the turn on this task has passed to you; you may change files now."
    } else if task.is_some()
        && event.actor_kind == "human"
        && event.payload["to"].as_array().is_none_or(Vec::is_empty)
    {
        "the user wrote this on the task, and every agent on it got it. Answer with message.task \
         if it asks for you or your part; otherwise the turn holder answers, or whoever did the \
         work when nobody holds the turn. With nothing to add, end your turn without posting."
    } else if task.is_some() && event.actor_kind == "human" {
        "the user wrote this to you on the task. Answer with message.task."
    } else {
        "a teammate posted on the shared task board; this isn't a turn in your own \
         conversation. message.task replies on a task thread, message.send to the sender elsewhere."
    };
    envelope = envelope.child(
        "note",
        format!(
            "{note} task.inspect shows the task's plan and roster; read.room has more than the recent history shown here."
        ),
    );
    if history.is_empty() {
        envelope = envelope.child("history", "(start of the room)");
    } else {
        let mut lines = String::new();
        for prior in history {
            let prior_body = one_line(
                prior
                    .payload
                    .get("body")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default(),
            );
            lines.push_str(&format!(
                "{} {}:{}: {}\n",
                prior.sequence, prior.actor_kind, prior.actor_id, prior_body
            ));
        }
        envelope = envelope.child_with(
            "history",
            &[
                ("messages", history.len().to_string().as_str()),
                ("order", "oldest first"),
            ],
            lines,
        );
    }
    let rendered = envelope
        .child_opt("items", crate::items::summary(event))
        .child("body", body)
        .render();
    match ledger_xml {
        Some(xml) => crate::envelope::insert_before_child(&rendered, "note", xml.trim()),
        None => rendered,
    }
}

pub(super) fn should_wake_lead(actor_id: &str) -> bool {
    actor_id != crate::lead::SESSION_ID
}

/// Consecutive agent-to-agent messages after which a room stops waking anyone
/// until a human posts. Without it two agents can answer each other forever.
pub(super) const MAX_AGENT_CHAIN: usize = 8;

/// Limits for a room of seated members, counted from the last human or Mission
/// Control post. They stand in for the chain stop above, which would end real
/// collaboration, and hitting one asks rather than going silent.
const ROOM_TALK_BUDGET: usize = 40;
const ROOM_TURN_BUDGET: usize = 20;
const ROOM_HOURS_BUDGET: i64 = 12;
const ROOM_TOKEN_BUDGET: u64 = 5_000_000;

/// Why a room of seated members should stop waking anyone, if it should.
pub(super) fn room_over_budget(
    events: &[CoordinationEvent],
    now: chrono::DateTime<chrono::Utc>,
    tokens: u64,
) -> Option<String> {
    let mc = crate::lead::SESSION_ID;
    let start = events
        .iter()
        .rposition(|e| {
            e.actor_kind == "human"
                || (e.actor_id == mc && CHATTER_EVENTS.contains(&e.event_type.as_str()))
        })
        .map_or(0, |at| at + 1);
    let run = &events[start..];
    let turns = run
        .iter()
        .filter(|e| e.event_type == "task.lease_transferred")
        .count();
    let last_pass = run
        .iter()
        .rposition(|e| e.event_type == "task.lease_transferred")
        .map_or(0, |at| at + 1);
    let talk = run[last_pass..]
        .iter()
        .filter(|e| CHATTER_EVENTS.contains(&e.event_type.as_str()))
        .count();
    if talk >= ROOM_TALK_BUDGET {
        return Some(format!(
            "{talk} messages since the turn last moved, so they may be going in circles"
        ));
    }
    if turns >= ROOM_TURN_BUDGET {
        return Some(format!("the turn has passed {turns} times"));
    }
    if tokens >= ROOM_TOKEN_BUDGET {
        return Some(format!("its members have used about {tokens} fresh tokens"));
    }
    let hours = run
        .first()
        .and_then(|e| chrono::DateTime::parse_from_rfc3339(&e.created_at).ok())
        .map_or(0, |at| (now - at.with_timezone(&chrono::Utc)).num_hours());
    (hours >= ROOM_HOURS_BUDGET).then(|| format!("they have been at it for {hours} hours"))
}

/// Events that are recorded on the room but are not worth a turn for anyone.
const QUIET_EVENTS: &[&str] = &["task.agent_assigned", "task.dispatched"];

/// Events Lead already receives as a task notification; waking it
/// for the room post as well would deliver the same news twice.
const NOTIFIED_EVENTS: &[&str] = &[
    "task.reported",
    "task.message",
    "task.state_updated",
    "task.in_review",
];

/// One session a board event should wake. `inbox_agent` is set when the
/// session is that agent's inbox, which may need creating first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct WakeTarget {
    pub session: String,
    pub inbox_agent: Option<String>,
}

const CHATTER_EVENTS: &[&str] = &["message.posted", "task.message"];

/// Whether the room's tail is an agent-only exchange long enough to stop.
/// `human_at` is the room's own last human post, so a human speaking in one
/// room never re-arms another.
fn agent_chain_exhausted(
    history: &[CoordinationEvent],
    event: &CoordinationEvent,
    human_at: Option<&str>,
) -> bool {
    use crate::coordination::typed::{Urgency, urgency_of};
    let chatter = |e: &&CoordinationEvent| CHATTER_EVENTS.contains(&e.event_type.as_str());
    let kind = event.payload.get("kind").and_then(|v| v.as_str());
    if !chatter(&event)
        || event.actor_id == crate::lead::SESSION_ID
        || urgency_of(&event.payload) == Urgency::Urgent
        || matches!(kind, Some("result" | "blocker" | "interrupt"))
    {
        return false;
    }
    let human = human_at.and_then(|h| chrono::DateTime::parse_from_rfc3339(h).ok());
    let after_human = |e: &&CoordinationEvent| {
        human.is_none_or(|h| {
            chrono::DateTime::parse_from_rfc3339(&e.created_at).is_ok_and(|t| t > h)
        })
    };
    let tail: Vec<&CoordinationEvent> = history
        .iter()
        .chain(std::iter::once(event))
        .rev()
        .take_while(|e| {
            e.actor_kind != "human"
                && e.actor_id != crate::lead::SESSION_ID
                && chatter(e)
                && after_human(e)
        })
        .collect();
    let mut actors: Vec<&str> = tail.iter().map(|e| e.actor_id.as_str()).collect();
    actors.sort();
    actors.dedup();
    tail.len() >= MAX_AGENT_CHAIN && actors.len() >= 2
}

fn is_blocker_post(event: &CoordinationEvent) -> bool {
    CHATTER_EVENTS.contains(&event.event_type.as_str())
        && event.payload.get("kind").and_then(|v| v.as_str()) == Some("blocker")
}

/// Why an agent's desk takes nothing now, if it doesn't. A draining desk still
/// finishes the work it has.
pub(super) fn owner_away(
    store: &crate::store::Store,
    owner: &str,
) -> Result<Option<&'static str>, crate::store::StoreError> {
    use crate::coordination::types::AgentStatus;
    Ok(match store.get_agent(owner)?.map(|agent| agent.status) {
        Some(AgentStatus::Active | AgentStatus::Draining) => None,
        Some(AgentStatus::Paused) => Some("is paused"),
        Some(AgentStatus::Disabled) => Some("is disabled"),
        None => Some("no longer exists"),
    })
}

/// Why Lead should relay this blocker now, or `None` while its owner still has
/// it. Time before `up_since` doesn't count: nobody could be shown anything.
async fn relay_reason(
    d: &super::Daemon,
    open: &crate::coordination::blockers::OpenBlocker,
    up_since: chrono::DateTime<chrono::Utc>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Option<&'static str>, crate::store::StoreError> {
    let waited = |ts: &str| {
        chrono::DateTime::parse_from_rfc3339(ts)
            .map(|t| (now - t.with_timezone(&chrono::Utc).max(up_since)).num_minutes())
            .unwrap_or(0)
    };
    if let Some(shown) = open.presented_at.as_deref() {
        return Ok((waited(shown) >= super::stall::OWED_AFTER_MINUTES)
            .then_some("was shown this and has not acted on it"));
    }
    if let Some(away) = owner_away(&d.store, &open.owner)? {
        return Ok(Some(away));
    }
    // A reset sooner than the wait an owner gets anyway is not worth a relay.
    if let Some(until) = super::routing_routes::desk_limited_until(d, &open.owner).await
        && until - now.timestamp() > super::stall::OWED_AFTER_MINUTES * 60
    {
        return Ok(Some("is out of usage for now"));
    }
    Ok(None)
}

/// Relay to Lead, once each, the blockers whose owner cannot act or was shown
/// them and did not. Returns the blockers relayed.
pub(super) async fn relay_stuck_blockers(
    d: &super::Daemon,
    up_since: chrono::DateTime<chrono::Utc>,
    now: chrono::DateTime<chrono::Utc>,
) -> Vec<String> {
    let at = now.to_rfc3339();
    let open = d.store.open_blockers(&at).unwrap_or_else(|error| {
        eprintln!("[coordination] open blockers unreadable: {error}");
        Vec::new()
    });
    let mut relayed = Vec::new();
    for blocker in open {
        let sent = match relay_reason(d, &blocker, up_since, now).await {
            Ok(Some(why)) => d.store.relay_blocker(&blocker, why, &at),
            Ok(None) => continue,
            Err(error) => Err(error),
        };
        match sent {
            Ok(true) => relayed.push(blocker.blocker),
            Ok(false) => {}
            Err(error) => eprintln!(
                "[coordination] blocker {} not relayed: {error}",
                blocker.blocker
            ),
        }
    }
    relayed
}

/// Queue a task-room blocker for the task's owner. Worker and owning desk are
/// usually one agent, so participant routing cannot be relied on to reach it.
pub(super) async fn tell_owner_of_blocker(
    d: &Shared,
    event: &CoordinationEvent,
) -> Result<(), crate::store::StoreError> {
    if !is_blocker_post(event) {
        return Ok(());
    }
    let Some(task) = d.store.get_task_by_thread(&event.thread_id)? else {
        return Ok(());
    };
    let owner = task.notification_target();
    let desk = direct::recipient_session_id(&owner);
    let origin = event.payload.get("origin_session").and_then(|v| v.as_str());
    if origin == Some(desk.as_str())
        || (owner == crate::lead::SESSION_ID && event.actor_id == owner)
    {
        return Ok(());
    }
    let now = chrono::Utc::now().to_rfc3339();
    let queued = d.store.queue_blocker(&task.id, event, &now)?;
    if queued
        && crate::coordination::typed::urgency_of(&event.payload)
            == crate::coordination::typed::Urgency::Urgent
        && direct::session_busy(d, &desk)
    {
        d.deliver_or_log(&desk, LoopInput::Interrupt).await;
    }
    Ok(())
}

/// The sessions a board event wakes. Pure, so the routing rules are testable.
/// `idle_agents` are the paused, draining and disabled ones, which are not woken.
///
/// Never the session the event came from: a worker posting to its own task
/// room used to be handed its own message back as a new turn.
///
/// `blocker_owner` is set when the event is a blocker on that agent's task.
/// `tell_owner_of_blocker` reaches the owner, so the room does not wake it again.
///
/// `lead_out` names the owner of a task Lead has no part in. A post there never
/// wakes Lead; one that names Lead, or asks the room, goes to that owner.
pub(super) fn wake_targets(
    event: &CoordinationEvent,
    history: &[CoordinationEvent],
    participants: &[(String, String)],
    roster: &[crate::coordination::TaskAgent],
    task_session: Option<&str>,
    idle_agents: &[String],
    human_at: Option<&str>,
    blocker_owner: Option<&str>,
    lead_out: Option<&str>,
) -> Vec<WakeTarget> {
    let mc = crate::lead::SESSION_ID;
    let seats = roster.iter().any(|m| {
        m.removed_at.is_none() && m.work_session_id.as_deref().is_some_and(|s| !s.is_empty())
    });
    if QUIET_EVENTS.contains(&event.event_type.as_str())
        || (!seats && agent_chain_exhausted(history, event, human_at))
    {
        return Vec::new();
    }
    let mut targets: Vec<WakeTarget> = Vec::new();
    if participants.is_empty() && blocker_owner.is_none() {
        if should_wake_lead(&event.actor_id) {
            targets.push(WakeTarget {
                session: mc.to_string(),
                inbox_agent: None,
            });
        }
        redirect_from_lead(&mut targets, event, lead_out);
        return targets;
    }
    let lease_to = (event.event_type == "task.lease_transferred")
        .then(|| event.payload.get("to_agent_id").and_then(|v| v.as_str()))
        .flatten();
    let live = || roster.iter().filter(|m| m.removed_at.is_none());
    let seated = live().any(|m| m.work_session_id.as_deref().is_some_and(|s| !s.is_empty()));
    let addressed: Vec<&str> = event
        .payload
        .get("to")
        .and_then(|v| v.as_array())
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str())
        .collect();
    let holder = live()
        .find(|m| m.status == "active")
        .map(|m| m.agent_id.as_str());
    let chatter = CHATTER_EVENTS.contains(&event.event_type.as_str());
    let from_user = chatter && event.actor_kind == "human";
    // An agent's desk posting about its own task must still reach its work session.
    let from_own_desk = event.payload.get("origin_session").and_then(|v| v.as_str())
        == Some(crate::session::inbox_session_id(&event.actor_id).as_str());
    for (actor_id, actor_kind) in participants {
        if (*actor_id == event.actor_id && !from_own_desk)
            || lease_to.is_some_and(|to| to != actor_id)
        {
            continue;
        }
        // The user's posts reach every agent on the task. Waking costs a model
        // turn per member, so once a task has seats an agent's post reaches
        // only who it names, or the holder when it names nobody.
        if seated && lease_to.is_none() {
            let is_mc = actor_id == mc || actor_kind == "system";
            let wanted = if !chatter {
                is_mc
            } else if addressed.is_empty() && from_user {
                live().any(|m| m.agent_id == *actor_id)
            } else if addressed.is_empty() {
                holder == Some(actor_id.as_str())
            } else {
                addressed.contains(&actor_id.as_str())
            };
            if !wanted {
                continue;
            }
        }
        if actor_id == mc || actor_kind == "system" {
            if blocker_owner.is_none() && !NOTIFIED_EVENTS.contains(&event.event_type.as_str()) {
                targets.push(WakeTarget {
                    session: mc.to_string(),
                    inbox_agent: None,
                });
            }
            continue;
        }
        if actor_kind != "agent" || idle_agents.contains(actor_id) {
            continue;
        }
        let member = roster.iter().find(|m| m.agent_id == *actor_id);
        if member.is_some_and(|m| m.removed_at.is_some()) {
            continue;
        }
        let working = member
            .and_then(|m| {
                m.work_session_id
                    .clone()
                    .filter(|session| !session.is_empty())
                    .or_else(|| {
                        (m.status == "active")
                            .then(|| task_session.map(str::to_string))
                            .flatten()
                    })
            })
            .filter(|session| !session.is_empty());
        targets.push(match working {
            Some(session) => WakeTarget {
                session,
                inbox_agent: None,
            },
            None => WakeTarget {
                session: crate::session::inbox_session_id(actor_id),
                inbox_agent: Some(actor_id.clone()),
            },
        });
    }
    if blocker_owner.is_some_and(|owner| owner != mc)
        && addressed.contains(&mc)
        && event.actor_id != mc
    {
        targets.push(WakeTarget {
            session: mc.to_string(),
            inbox_agent: None,
        });
    }
    if blocker_owner.is_some() && lead_out.is_some() {
        targets.retain(|t| t.session != mc);
    } else {
        // Nobody on the task to hear the user: its owner does.
        if from_user && targets.is_empty() {
            targets.push(WakeTarget {
                session: mc.to_string(),
                inbox_agent: None,
            });
        }
        redirect_from_lead(&mut targets, event, lead_out);
    }
    let origin = event.payload.get("origin_session").and_then(|v| v.as_str());
    let from_session = (event.actor_kind == "session").then_some(event.actor_id.as_str());
    let told = blocker_owner.map(direct::recipient_session_id);
    let mut seen = std::collections::HashSet::new();
    targets.retain(|t| {
        Some(t.session.as_str()) != origin
            && Some(t.session.as_str()) != told.as_deref()
            && Some(t.session.as_str()) != from_session
            && seen.insert(t.session.clone())
    });
    targets
}

/// Take Lead out of a post's targets on a task it has no part in, passing on to
/// the owner what was meant for Lead to answer.
fn redirect_from_lead(
    targets: &mut Vec<WakeTarget>,
    event: &CoordinationEvent,
    lead_out: Option<&str>,
) {
    let mc = crate::lead::SESSION_ID;
    let Some(owner) = lead_out
    else {
        return;
    };
    let before = targets.len();
    targets.retain(|t| t.session != mc);
    if owner.is_empty() || !CHATTER_EVENTS.contains(&event.event_type.as_str()) { return; }
    let named = event.payload["to"]
        .as_array()
        .is_some_and(|to| to.iter().any(|v| v.as_str() == Some(mc)));
    let unheard = event.actor_kind == "human" && targets.is_empty();
    let asked = before > targets.len()
        && (unheard || event.payload["kind"].as_str() == Some("question"));
    let desk = crate::session::inbox_session_id(owner);
    if (named || asked) && event.payload["origin_session"].as_str() != Some(desk.as_str()) {
        targets.push(WakeTarget {
            session: desk,
            inbox_agent: Some(owner.to_string()),
        });
    }
}

/// The task's owner, when Lead has no part in the task: the user did not bring
/// Lead in. An empty owner means the task has no desk yet.
fn lead_out_of(d: &super::Daemon, task: &Task, _event: &CoordinationEvent) -> Option<String> {
    let owner = d.store.task_desk(task).ok().flatten().unwrap_or_default();
    if owner == crate::lead::SESSION_ID {
        return None;
    }
    let invited = d.store.lead_invited(task).unwrap_or_else(|error| {
        eprintln!("[coordination] Lead's part in {} unread: {error}", task.id);
        false
    });
    (!invited).then_some(owner)
}

/// The identity an agent brings into a session it does not own.
///
/// A session's system prompt is fixed when its loop starts, so an agent that
/// takes the lease on a running conversation brings its identity in the message
/// that hands it the work. Empty when the session already runs as that agent.
pub(super) fn identity_overlay(d: &super::Daemon, agent_id: &str, session_id: &str) -> String {
    let owner = crate::session::state_path_for_id(session_id)
        .and_then(|path| crate::session::read_session_sidecar(&path))
        .and_then(|sidecar| sidecar.agent_id);
    let native = owner
        .as_deref()
        .unwrap_or(crate::coordination::SNIPPET_AGENT_ID);
    if native == agent_id {
        return String::new();
    }
    let identity = crate::coordination::AgentHome::new(
        crate::coordination::agents_root(&d.lead_root),
        agent_id,
    )
    .and_then(|home| crate::prompts::work_identity_at(&home));
    match identity {
        Ok(identity) => format!(
            "{}\n",
            crate::envelope::Envelope::new("agent_identity")
                .attr("agent_id", agent_id)
                .child(
                    "note",
                    format!(
                        "You are working this task as {agent_id} until the lease moves. This identity takes precedence over the one this session started with."
                    )
                )
                .child("identity", identity.trim())
                .render()
        ),
        Err(error) => {
            eprintln!("[coordination] identity of `{agent_id}` unavailable: {error}");
            String::new()
        }
    }
}

/// Whether this room event is an explicit structured scope edit. Progress-only
/// ledger updates deliberately do not carry the marker and remain ordinary wakes.
pub(super) fn scope_update_interrupt_event(event: &CoordinationEvent) -> bool {
    matches!(
        event.event_type.as_str(),
        "task.updated" | "task.state_updated"
    ) && event
        .payload
        .get("scope_changed")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
}

/// Interrupt the task's bound worker before the scope-change wake is delivered.
/// The interrupt cancels running lanes in the harness; a direct revalidation wake
/// then makes the parent re-read the updated scope instead of resuming them by
/// accident. Returns the worker session so ordinary room routing does not duplicate it.
pub(super) async fn interrupt_scope_updated_worker(
    d: &Shared,
    event: &CoordinationEvent,
    room_task: Option<&Task>,
) -> Option<String> {
    if !scope_update_interrupt_event(event) {
        return None;
    }
    let task = match room_task.cloned() {
        Some(task) => Some(task),
        None => {
            let task_id = event
                .payload
                .get("task_id")
                .and_then(|v| v.as_str())
                .or(event.correlation_id.as_deref());
            match task_id {
                Some(id) => d.store.get_task(id).ok().flatten(),
                None => None,
            }
        }
    };
    let task = task?;
    if task.thread_id != event.thread_id {
        return None;
    }
    let session = task.bound_worker_session()?;
    let sp = crate::session::state_path_for_id(&session)?;
    let actor = if event.actor_id.trim().is_empty() {
        "the task owner"
    } else {
        event.actor_id.as_str()
    };
    let reason = format!(
        "task {} scope updated by {actor}; revalidate the updated scope before resuming, continuing, or starting delegated work",
        task.id
    );
    let outcome =
        super::interrupt_existing_session(d, &session, &sp, Some(&reason), Some("system"), None)
            .await;
    let interrupted = outcome
        .get("stopped")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let update = event
        .payload
        .get("body")
        .and_then(|v| v.as_str())
        .unwrap_or("the task scope changed");
    let ledger = crate::task_state_tools::ledger_block(&d.store, &task, true);
    let note = if interrupted {
        "Active work was interrupted because the task scope changed. Running delegated lanes were cancelled by that interrupt. Before mutating files, taking visible or irreversible action, or resuming or spawning any lane, re-read this ledger and revalidate the plan against the updated scope. Cancel what no longer fits; resume or redelegate only what still does."
    } else {
        "The task scope changed. Before mutating files, taking visible or irreversible action, or resuming or spawning any lane, re-read this ledger and revalidate the plan against the updated scope. Cancel what no longer fits; resume or redelegate only what still does."
    };
    let envelope = crate::envelope::Envelope::new("task_scope_updated")
        .attr("task_id", &task.id)
        .attr("actor_id", actor)
        .attr("interrupted", if interrupted { "true" } else { "false" })
        .child("note", note)
        .child("update", update)
        .child("current_task_description", crate::items::brief_text(&task.description))
        .child_opt("files", crate::items::brief_files(&d.store, &task))
        .child("task_ledger", ledger)
        .render();
    match d
        .deliver_guarded(&session, LoopInput::UserMessage(envelope), None)
        .await
    {
        Ok(_) => Some(session),
        Err(error) => {
            eprintln!(
                "[coordination] scope revalidation wake undeliverable to `{session}`: {error}"
            );
            None
        }
    }
}

pub async fn wake_coordination_thread_participants(d: &Shared, saved: &CoordinationEvent) {
    let participants = d
        .store
        .list_thread_participants(&saved.thread_id)
        .unwrap_or_default();
    let history: Vec<_> = d
        .store
        .recent_events_for_thread(
            &saved.thread_id,
            crate::coordination_tools::BOARD_HISTORY_ON_WAKE + 1,
        )
        .unwrap_or_default()
        .into_iter()
        .filter(|e| e.sequence < saved.sequence)
        .collect();
    let task = d.store.get_task_by_thread(&saved.thread_id).ok().flatten();
    let roster = task
        .as_ref()
        .and_then(|t| d.store.list_task_agents(&t.id).ok())
        .unwrap_or_default();
    let scope_worker = if scope_update_interrupt_event(saved) {
        interrupt_scope_updated_worker(d, saved, task.as_ref()).await
    } else {
        None
    };
    // The budget stops agents talking among themselves, never the user.
    if let Some(task) = task.as_ref().filter(|_| saved.actor_kind != "human").filter(|_| {
        roster.iter().any(|m| {
            m.removed_at.is_none() && m.work_session_id.as_deref().is_some_and(|s| !s.is_empty())
        })
    }) {
        let events = d
            .store
            .events_for_thread(&saved.thread_id, 0, 2000)
            .unwrap_or_default();
        let sessions: Vec<String> = roster
            .iter()
            .filter_map(|m| m.work_session_id.clone())
            .collect();
        let since =
            chrono::DateTime::parse_from_rfc3339(&task.created_at).map_or(0, |at| at.timestamp());
        let tokens = d
            .store
            .fresh_tokens_for_sessions(&sessions, since)
            .unwrap_or(0);
        if let Some(reason) = room_over_budget(&events, chrono::Utc::now(), tokens) {
            let note = format!(
                "The room stopped waking its members: {reason}. Check the room; a post from you lets them carry on, or take it to the user."
            );
            let _ = d
                .store
                .update_task_in(&task.id, &chrono::Utc::now().to_rfc3339(), |t| {
                    t.notify_once("room_limit", &note)
                });
            return;
        }
    }
    let idle_agents: Vec<String> = d
        .store
        .list_agents()
        .unwrap_or_default()
        .into_iter()
        .filter(|agent| agent.status != crate::coordination::types::AgentStatus::Active)
        .map(|agent| agent.id)
        .collect();
    let human_at = d.store.last_human_event_at(&saved.thread_id).ok().flatten();
    let blocker_owner = task
        .as_ref()
        .filter(|_| is_blocker_post(saved))
        .map(|t| t.notification_target());
    let lead_out = task.as_ref().and_then(|t| lead_out_of(d, t, saved));
    let mut targets = wake_targets(
        saved,
        &history,
        &participants,
        &roster,
        task.as_ref().map(|t| t.session_id.as_str()),
        &idle_agents,
        human_at.as_deref(),
        blocker_owner.as_deref(),
        lead_out.as_deref(),
    );
    if let Some(worker) = scope_worker.as_deref() {
        targets.retain(|target| target.session != worker);
    }
    if targets.is_empty() {
        return;
    }
    let room = crate::members::room_line(&roster);
    let ledger = task.as_ref().map(|t| {
        let mut ledger = crate::task_state_tools::ledger_block(&d.store, t, false);
        if saved.event_type == "task.lease_transferred" {
            ledger.push_str(&crate::task_state_tools::checklist_block(&d.store, t));
        }
        if room.is_empty() {
            ledger
        } else {
            format!("{room}\n{ledger}")
        }
    });
    let envelope =
        board_message_envelope_with_task(saved, &history, task.as_ref(), ledger.as_deref());
    let incoming = (saved.event_type == "task.lease_transferred")
        .then(|| saved.payload.get("to_agent_id").and_then(|v| v.as_str()))
        .flatten();
    // Marked before the send so the fallback sweep cannot repeat it meanwhile.
    let told_blocker = task
        .as_ref()
        .filter(|_| {
            blocker_owner.is_some()
                && targets.iter().any(|t| t.session == crate::lead::SESSION_ID)
        })
        .map(|t| (t.id.clone(), saved.event_id.clone()));
    let mark_told = |store: &crate::store::Store, (task, event): &(String, String), told| {
        let now = chrono::Utc::now().to_rfc3339();
        if let Err(error) = store.set_blocker_lead_told(task, event, told, &now) {
            eprintln!("[coordination] blocker {event} delivery to Lead not recorded: {error}");
        }
    };
    if let Some(blocker) = &told_blocker {
        mark_told(&d.store, blocker, true);
    }
    for target in targets {
        let told_blocker = told_blocker
            .clone()
            .filter(|_| target.session == crate::lead::SESSION_ID);
        let daemon = d.clone();
        let payload = saved.payload.clone();
        let urgent = crate::coordination::typed::urgency_of(&payload)
            == crate::coordination::typed::Urgency::Urgent;
        let from_human = saved.actor_kind == "human";
        let envelope = match incoming {
            Some(agent_id) if target.inbox_agent.is_none() => {
                let overlay = identity_overlay(d, agent_id, &target.session);
                if overlay.trim().is_empty() {
                    envelope.clone()
                } else {
                    crate::envelope::insert_before_child(&envelope, "note", overlay.trim())
                }
            }
            _ => envelope.clone(),
        };
        tokio::spawn(async move {
            if let Some(agent_id) = target.inbox_agent.as_deref()
                && let Err(error) = direct::ensure_agent_inbox(&daemon, agent_id).await
            {
                eprintln!("[coordination] no inbox for `{agent_id}`: {error}");
                return;
            }
            let delivered = if urgent {
                direct::deliver_by_urgency(&daemon, &target.session, envelope, &payload, from_human)
                    .await
            } else {
                daemon
                    .deliver(&target.session, LoopInput::UserMessage(envelope))
                    .await
                    .map(drop)
            };
            if let Err(error) = delivered {
                eprintln!(
                    "[coordination] room wake undeliverable to `{}`: {error}",
                    target.session
                );
                if let Some(blocker) = &told_blocker {
                    mark_told(&daemon.store, blocker, false);
                }
            }
        });
    }
}
