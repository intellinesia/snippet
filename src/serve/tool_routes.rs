use std::collections::HashMap;
use std::path::{Path, PathBuf};

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::llm::NativeToolDefinition;
use crate::serve::{Daemon, Shared, actionable_api_error, api_error};
use crate::session::{
    SessionRole, read_session_meta, read_session_sidecar, read_session_sidecar_in,
    session_id_for_state_path, state_path_for_id,
};
use crate::tools::{ToolContext, ToolRegistry};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Seat {
    Lead,
    Desk,
    Work,
}

impl Seat {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Lead => "lead",
            Self::Desk => "desk",
            Self::Work => "work",
        }
    }

    pub(crate) fn allowlist(self) -> &'static [&'static str] {
        match self {
            Self::Work => &[
                "record_coordination_note",
                "list_coordination_agents",
                "context_limit",
                "reach_policy",
                "schedule_wake",
                "wake_schedule",
                "progress_report",
                "loose_track",
                "loose_list",
                "loose_update",
            ],
            Self::Desk => &[
                "record_coordination_note",
                "list_coordination_agents",
                "context_limit",
                "reach_policy",
                "share_artifact",
                "upload_file",
            ],
            Self::Lead => &[
                "list_coordination_agents",
                "list_profiles",
                "context_limit",
                "reach_policy",
                "register_agent",
                "desk_overflow",
                "loose_track",
                "loose_list",
                "loose_update",
            ],
        }
    }
}

pub(crate) struct ResolvedSessionTools {
    pub(crate) seat: Seat,
    pub(crate) session_id: String,
    pub(crate) context: ToolContext,
    pub(crate) registry: ToolRegistry,
}

#[derive(Deserialize)]
pub(crate) struct ToolsListQuery {
    #[serde(default)]
    session_id: String,
}

#[derive(Deserialize)]
pub(crate) struct ToolRunReq {
    #[serde(default)]
    session_id: String,
    #[serde(default)]
    tool: String,
    #[serde(default)]
    arguments: Value,
}

#[derive(Serialize)]
struct ToolsListResponse {
    session_id: String,
    seat: &'static str,
    tools: Vec<NativeToolDefinition>,
}

pub(crate) fn build_session_tools(
    d: &Daemon,
    raw_session_id: &str,
) -> Result<ResolvedSessionTools, Response> {
    let session_id = raw_session_id.trim();
    if session_id.is_empty() {
        return Err(api_error(StatusCode::BAD_REQUEST, "session_id is required"));
    }
    let sp = state_path_for_id(session_id).ok_or_else(|| {
        api_error(
            StatusCode::BAD_REQUEST,
            format!("invalid session id `{session_id}`"),
        )
    })?;
    let canonical_id = session_id_for_state_path(&sp);
    let row = d
        .store
        .get_session_row(&canonical_id)
        .ok()
        .flatten()
        .or_else(|| d.store.get_session_row(session_id).ok().flatten());
    let sidecar = read_session_sidecar_in(&d.store, &sp).or_else(|| read_session_sidecar(&sp));
    let exa_api_key = d.config.lock().unwrap().exa_api_key.clone();
    let store_path = d
        .store
        .path()
        .map(Path::to_path_buf)
        .unwrap_or_else(crate::store::default_db_path);

    if crate::lead::is_session_id(&canonical_id)
        || sidecar
            .as_ref()
            .is_some_and(|s| s.role == SessionRole::Lead)
    {
        let context = ToolContext::lead(d.lead_root.clone())
            .map_err(|e| api_error(StatusCode::INTERNAL_SERVER_ERROR, e))?
            .with_durable_session_id(canonical_id.clone())
            .with_store_path(store_path)
            .with_agent_id(crate::lead::SESSION_ID);
        let registry = crate::session::lead_tool_registry(exa_api_key);
        return Ok(ResolvedSessionTools {
            seat: Seat::Lead,
            session_id: canonical_id,
            context,
            registry,
        });
    }

    if crate::session::is_inbox_session_id(&canonical_id)
        || sidecar
            .as_ref()
            .is_some_and(|s| s.role == SessionRole::Coordination)
    {
        let agent_id = sidecar
            .as_ref()
            .and_then(|s| s.agent_id.clone())
            .or_else(|| canonical_id.strip_prefix("inbox-").map(str::to_string))
            .ok_or_else(|| {
                api_error(
                    StatusCode::BAD_REQUEST,
                    "desk session requires an agent identity",
                )
            })?;
        let workspace = row
            .as_ref()
            .map(|r| PathBuf::from(&r.workspace))
            .filter(|p| !p.as_os_str().is_empty() && p.is_dir())
            .or_else(|| {
                crate::coordination::AgentHome::new(
                    crate::coordination::agents_root(&d.lead_root),
                    &agent_id,
                )
                .ok()
                .map(|home| home.root().to_path_buf())
            })
            .unwrap_or_else(|| d.lead_root.clone());
        let context = ToolContext::new(workspace)
            .map_err(|e| api_error(StatusCode::INTERNAL_SERVER_ERROR, e))?
            .with_durable_session_id(canonical_id.clone())
            .with_store_path(store_path)
            .with_agent_id(agent_id);
        let mut registry = crate::session::coordination_tool_registry(exa_api_key);
        if crate::review_limits::active(&context)
            .map_err(|e| api_error(StatusCode::INTERNAL_SERVER_ERROR, e))?
            .is_some()
        {
            registry.insert(crate::coordination_tools::ProgressReportTool);
            registry.insert(crate::mission_tools::FileFollowUpTask);
        }
        return Ok(ResolvedSessionTools {
            seat: Seat::Desk,
            session_id: canonical_id,
            context,
            registry,
        });
    }

    let workspace_str = row
        .as_ref()
        .map(|r| r.workspace.clone())
        .or_else(|| read_session_meta(&sp).map(|m| m.workspace))
        .ok_or_else(|| {
            api_error(
                StatusCode::NOT_FOUND,
                format!("unknown session `{session_id}`"),
            )
        })?;
    if workspace_str.trim().is_empty() {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "session workspace missing",
        ));
    }
    let agent_id = row
        .as_ref()
        .and_then(|r| r.agent_id.clone())
        .or_else(|| sidecar.and_then(|s| s.agent_id));
    let context = ToolContext::new(PathBuf::from(workspace_str))
        .map_err(|e| api_error(StatusCode::INTERNAL_SERVER_ERROR, e))?
        .with_durable_session_id(canonical_id.clone())
        .with_store_path(store_path)
        .with_agent_id_opt(agent_id.clone());
    let custom_dir = crate::agent_tools::tools_dir(agent_id.as_deref().unwrap_or("snippet"));
    let registry = crate::session::work_tool_registry(exa_api_key, custom_dir);
    Ok(ResolvedSessionTools {
        seat: Seat::Work,
        session_id: canonical_id,
        context,
        registry,
    })
}

pub(crate) fn allowed_definitions(
    seat: Seat,
    registry: &ToolRegistry,
) -> Vec<NativeToolDefinition> {
    if seat == Seat::Desk {
        return crate::surface::desk_cli_definitions(&registry.definitions());
    }
    let mut by_name: HashMap<String, NativeToolDefinition> = registry
        .definitions()
        .into_iter()
        .map(|def| (def.name.clone(), def))
        .collect();
    seat.allowlist()
        .iter()
        .filter_map(|name| by_name.remove(*name))
        .collect()
}

pub(crate) async fn list_tools(
    State(d): State<Shared>,
    Query(query): Query<ToolsListQuery>,
) -> Response {
    let resolved = match build_session_tools(&d, &query.session_id) {
        Ok(resolved) => resolved,
        Err(response) => return response,
    };
    let tools = allowed_definitions(resolved.seat, &resolved.registry);
    (
        StatusCode::OK,
        Json(ToolsListResponse {
            session_id: resolved.session_id,
            seat: resolved.seat.as_str(),
            tools,
        }),
    )
        .into_response()
}

/// Canonical `settled_via` label for desk-event provenance: the public dotted
/// tool name, not the internal snake_case exec name.
fn canonical_settled_via(exec_name: &str, args: &Value) -> String {
    match exec_name {
        "send_agent_message" => "message.send".into(),
        "group_thread" if args.get("action").and_then(Value::as_str) == Some("post") => {
            "message.group".into()
        }
        "start_task" => "task.start".into(),
        "desk_event_noop" => "event.noop".into(),
        "desk_event_defer" => "event.defer".into(),
        other => other.replace('_', "."),
    }
}

pub(crate) async fn run_tool(State(d): State<Shared>, Json(req): Json<ToolRunReq>) -> Response {
    let resolved = match build_session_tools(&d, &req.session_id) {
        Ok(resolved) => resolved,
        Err(response) => return response,
    };
    let tool_name = req.tool.trim();
    if tool_name.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "tool name is required");
    }
    let mut re_ids: Vec<String> = Vec::new();
    let arguments = match req.arguments {
        Value::Null => json!({}),
        Value::Object(mut map) => {
            if resolved.seat == Seat::Desk {
                if let Some(re) = map.remove("re") {
                    re_ids = crate::coordination_tools::parse_event_ids(&re);
                }
                if map.contains_key("track") || map.contains_key("track_message_id") {
                    return api_error(
                        StatusCode::BAD_REQUEST,
                        "track= shorthand is disabled until replay-safe capture is implemented",
                    );
                }
            }
            Value::Object(map)
        }
        _ => {
            return api_error(
                StatusCode::BAD_REQUEST,
                format!("tool `{tool_name}` expects a JSON object for arguments"),
            );
        }
    };
    let (exec_name, exec_args) = match crate::surface::lower_dotted(tool_name, &arguments) {
        Ok(Some((internal, lowered))) => (internal, lowered),
        Ok(None) => (tool_name.to_string(), arguments),
        Err(err) => return api_error(StatusCode::BAD_REQUEST, err),
    };
    let mut exec_args = exec_args;
    if !re_ids.is_empty() {
        match crate::review_limits::active(&resolved.context) {
            Ok(Some(_)) => {
                let recovering = exec_name == "steer_session" && exec_args["resume"] == true;
                if recovering && re_ids.len() != 1 {
                    return api_error(
                        StatusCode::BAD_REQUEST,
                        "review recovery requires exactly one re=<desk event id>",
                    );
                }
                if matches!(
                    exec_name.as_str(),
                    "desk_questions"
                        | "withdraw_desk_question"
                        | "desk_event_ack"
                        | "desk_event_noop"
                        | "desk_event_defer"
                ) {
                    return api_error(
                        StatusCode::BAD_REQUEST,
                        "use the tool's own target; omit re during review settlement",
                    );
                }
            }
            Ok(None) => {}
            Err(error) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()),
        }
    }
    if exec_name == "steer_session" && exec_args["resume"] == true {
        let Some(id) = re_ids.first() else {
            return api_error(
                StatusCode::BAD_REQUEST,
                "resume=true requires re=<desk event id>",
            );
        };
        exec_args["recovery_event"] = json!(id);
    }
    if !re_ids.is_empty()
        && exec_name == "group_thread"
        && exec_args["action"] == "post"
        && (matches!(
            exec_args["reply_stage"].as_str(),
            Some("status" | "clarification")
        ) || exec_args["reaction"].is_string()
            || (exec_args["choices"].is_array() && exec_args["in_reply_to"].is_string()))
    {
        return api_error(
            StatusCode::BAD_REQUEST,
            "Only a final threaded group answer can settle a desk event with re=. Omit re for an interim post or reaction.",
        );
    }
    if !re_ids.is_empty()
        && let Some(agent) = resolved.context.agent_id()
    {
        let group_post = exec_name == "group_thread" && exec_args["action"] == "post";
        let status_dm = exec_name == "send_agent_message" && exec_args["kind"] == "status";
        let (check, internal) = d
            .store
            .owner_checks_among(agent, &re_ids)
            .unwrap_or_default();
        if (check && status_dm) || (internal && group_post) {
            return api_error(
                StatusCode::BAD_REQUEST,
                "An owner check is private. Settle it with loose.update or event.noop. Post only a result, a failure or a decision for the user, without re=.",
            );
        }
        // A post that settles one user message is the answer to it, so say so.
        if group_post
            && exec_args["in_reply_to"].as_str().is_none_or(str::is_empty)
            && exec_args["choices"].is_null()
            && let Some(thread) = exec_args["thread_id"].as_str()
            && let Ok(Some(target)) = d.store.settling_reply_target(agent, &re_ids, thread)
        {
            exec_args["in_reply_to"] = json!(target);
            exec_args["reply_stage"] = json!("answer");
        }
    }
    if !re_ids.is_empty() && exec_name.starts_with("loose_") {
        let refusal = crate::tools::ActionableError::new(
            "loose_event_coupling_unsupported",
            format!("`{tool_name}` does not take re=. Nothing ran and no event was settled. Call `{tool_name}` without re=, then event.ack with the event ids."),
        )
        .field("re")
        .allowed_next_actions(vec![
            json!({"tool": tool_name, "reason": "first, the same call with the same arguments but without re="}),
            crate::actionable::next_action(
                "event.ack",
                json!({"ids": re_ids}),
                "then, once that succeeds, settle the event",
            ),
        ])
        .correlation_id(crate::actionable::new_correlation_id());
        return actionable_api_error(StatusCode::BAD_REQUEST, &refusal.error_json());
    }
    let is_allowed = if resolved.seat == Seat::Desk {
        !matches!(
            exec_name.as_str(),
            "bash" | "change_files" | "view_image" | "read_output"
        )
            && resolved
                .registry
                .definitions()
                .iter()
                .any(|def| def.name == exec_name)
    } else {
        allowed_definitions(resolved.seat, &resolved.registry)
            .iter()
            .any(|def| def.name == exec_name)
    };
    if !is_allowed {
        let allowed = allowed_definitions(resolved.seat, &resolved.registry);
        let names: Vec<&str> = allowed.iter().map(|def| def.name.as_str()).collect();
        return api_error(
            StatusCode::FORBIDDEN,
            format!(
                "tool `{tool_name}` is not allowed for seat `{}` (allowed tools: {})",
                resolved.seat.as_str(),
                names.join(", ")
            ),
        );
    }
    match resolved
        .registry
        .execute(&resolved.context, &exec_name, exec_args.clone())
        .await
    {
        Ok(result) => {
            if result.value.get("status").and_then(Value::as_str) == Some("error") {
                let error = result
                    .value
                    .get("error")
                    .cloned()
                    .unwrap_or_else(|| json!({"message":"tool execution failed"}));
                return actionable_api_error(tool_error_status(&error), &error);
            }
            let mut value = result.value;
            if let Some(agent) = resolved.context.agent_id() {
                let now = chrono::Utc::now().to_rfc3339();
                if !re_ids.is_empty() {
                    let via = canonical_settled_via(&exec_name, &exec_args);
                    let link = (via == "task.start")
                        .then(|| {
                            value
                                .pointer("/data/task_id")
                                .and_then(Value::as_str)
                                .map(str::to_string)
                        })
                        .flatten();
                    if let Some(task) = link.as_deref()
                        && let Err(error) =
                            d.store.set_task_origin_from_events(task, agent, &re_ids)
                    {
                        eprintln!("[tools] task origin for {task}: {error}");
                    }
                    match d
                        .store
                        .ack_desk_events_via(agent, &re_ids, &via, link.as_deref(), &now)
                    {
                        Ok(settled) => {
                            let acked: Vec<&str> = settled.iter().map(|e| e.id.as_str()).collect();
                            if let Some(map) = value.as_object_mut() {
                                map.insert("re_acked".into(), json!(acked));
                            }
                        }
                        Err(error) => {
                            eprintln!("[tools] ack re={re_ids:?} for {agent}: {error}");
                            // The events may have closed before the failure, so report only those still open.
                            let open: Vec<&String> = re_ids
                                .iter()
                                .filter(|id| {
                                    d.store.get_desk_event(agent, id).map_or(true, |e| {
                                        e.is_some_and(|e| e.resolved_at.is_none())
                                    })
                                })
                                .collect();
                            if !open.is_empty()
                                && let Some(map) = value.as_object_mut()
                            {
                                map.insert("re_failed".into(), json!(open));
                                map.insert(
                                    "re_failed_note".into(),
                                    json!("The action succeeded. Do not repeat it. Settle these events with event.ack."),
                                );
                            }
                        }
                    }
                }
            }
            (StatusCode::OK, Json(value)).into_response()
        }
        Err(err) => {
            let wire = err.error_value();
            let error = wire
                .get("error")
                .cloned()
                .unwrap_or_else(|| json!({"message": err.to_string()}));
            actionable_api_error(tool_error_status(&error), &error)
        }
    }
}

fn tool_error_status(error: &Value) -> StatusCode {
    match error
        .get("code")
        .and_then(Value::as_str)
        .unwrap_or_default()
    {
        "coordination_store_error" => StatusCode::INTERNAL_SERVER_ERROR,
        code if code.ends_with("_not_found") || code == "task_not_found" => StatusCode::NOT_FOUND,
        code if code.ends_with("_forbidden") || code == "task_forbidden" => StatusCode::FORBIDDEN,
        "task_owner_mismatch" | "coordination_thread_access_denied" => StatusCode::FORBIDDEN,
        "task_stale_revision" | "task_checklist_conflict" | "task_already_terminal" => {
            StatusCode::CONFLICT
        }
        _ => StatusCode::BAD_REQUEST,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loose_domain_errors_are_bad_requests() {
        let error = crate::actionable::store_error(
            crate::store::StoreError::InvalidInput("Use present.share".into()),
            "loose.update",
            None,
        );
        assert_eq!(
            tool_error_status(&error.error_json()),
            StatusCode::BAD_REQUEST
        );
    }
    use axum::Router;
    use axum::body::Body;
    use axum::http::Request;
    use axum::routing::{get, post};
    use std::sync::atomic::AtomicU64;
    use tower::ServiceExt;

    fn daemon_with_disk_store(dir: &Path) -> Shared {
        let store = crate::store::Store::open(dir.join("snippet.db")).unwrap();
        let lead_root = dir.join("mc");
        std::fs::create_dir_all(&lead_root).unwrap();
        let recurring_root = dir.join("recurring");
        std::fs::create_dir_all(&recurring_root).unwrap();
        std::sync::Arc::new(Daemon {
            config: std::sync::Mutex::new(crate::config::SnippetConfig::default()),
            config_path: dir.join("config.toml"),
            token: "secret-token".into(),
            hostname: "test".into(),
            sessions: tokio::sync::Mutex::new(HashMap::new()),
            shells: crate::term::SessionTerms::new(dir.to_path_buf()),
            git_write: tokio::sync::Mutex::new(()),
            admission_owner: uuid::Uuid::new_v4().to_string(),
            queue_hidden: std::sync::Mutex::new(HashMap::new()),
            queue_revision: AtomicU64::new(0),
            drain: crate::serve::DrainControl::default(),
            lead_root: lead_root,
            store,
            coordination_events: tokio::sync::broadcast::channel(32).0,
            recurring_root,
            canvas: std::sync::Arc::new(crate::canvas::CanvasService::with_stub_renderer(
                dir.join("canvases"),
            )),
        })
    }

    fn test_router(d: Shared) -> Router {
        Router::new()
            .route("/api/tools", get(list_tools))
            .route("/api/tools/run", post(run_tool))
            .layer(axum::middleware::from_fn_with_state(
                d.clone(),
                crate::serve::require_token,
            ))
            .with_state(d)
    }

    async fn body_json(response: Response) -> Value {
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn review_http_recovery_accepts_one_wake_and_cannot_piggyback_ack() {
        let dir = tempfile::tempdir().unwrap();
        let d = daemon_with_disk_store(dir.path());
        let state = crate::harness::HarnessState::blank(dir.path().display().to_string(), None);
        d.store
            .import_session(
                "inbox-scout",
                "project",
                &state,
                &crate::conversations::SessionExtras {
                    agent_id: Some("scout".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        let ctx = build_session_tools(&d, "inbox-scout").ok().unwrap().context;
        d.store
            .with_connection(|c| {
                c.execute_batch(
                    "INSERT INTO agent_reflections(agent_id,last_at) VALUES('scout',100)",
                )
            })
            .unwrap();
        crate::review_limits::accept(
            &ctx,
            r#"<review review_id="100"/>"#,
            Some(&crate::harness::DecisionSource {
                by: "daemon".into(),
                via: "self_review".into(),
                human_direction: None,
                request_id: None,
                receipt: None,
            }),
        );
        let event = d
            .store
            .enqueue_desk_event(
                &crate::coordination::desk_inbox::NewDeskEvent {
                    agent_id: "scout".into(),
                    kind: "task_report".into(),
                    summary: "Existing task needs recovery".into(),
                    wake: true,
                    ..Default::default()
                },
                "2026-12-20T10:00:00Z",
            )
            .unwrap();
        let app = test_router(d.clone());
        let call = |tool: &str, args: Value| {
            let app = app.clone();
            let body = json!({"session_id":"inbox-scout","tool":tool,"arguments":args}).to_string();
            async move {
                let res = app
                    .oneshot(
                        Request::post("/api/tools/run?token=secret-token")
                            .header("content-type", "application/json")
                            .body(Body::from(body))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                (res.status(), body_json(res).await)
            }
        };
        let mut resume = json!({
            "session_id":"missing-work", "profile":"work", "resume":true, "re": event.id
        });
        let (status, error) = call("task.session", resume.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(error.to_string().contains("unknown session"), "{error}");
        resume["re"] = json!([event.id, "another-event"]);
        let (status, error) = call("task.session", resume).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(error.to_string().contains("exactly one re"), "{error}");
        for (tool, args) in [
            ("event.noop", json!({"id":event.id,"re":event.id})),
            (
                "message.withdraw",
                json!({"id":"ordinary-question","re":event.id}),
            ),
        ] {
            let (status, error) = call(tool, args).await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert!(error.to_string().contains("omit re"), "{error}");
        }
        assert!(
            d.store
                .get_desk_event("scout", &event.id)
                .unwrap()
                .unwrap()
                .resolved_at
                .is_none()
        );
    }

    #[tokio::test]
    async fn the_owning_desk_records_the_verdict_when_verification_is_with_lead() {
        use crate::coordination::{StatePatch, Task, TaskStatus, VerifyMode};
        use crate::tools::Tool as _;
        let dir = tempfile::tempdir().unwrap();
        let d = daemon_with_disk_store(dir.path());
        for (session, agent) in [
            ("inbox-scout", "scout"),
            ("inbox-other", "other"),
            ("work-1", "scout"),
        ] {
            let state = crate::harness::HarnessState::blank(dir.path().display().to_string(), None);
            let extras = crate::conversations::SessionExtras {
                agent_id: Some(agent.into()),
                ..Default::default()
            };
            d.store
                .import_session(session, "project", &state, &extras)
                .unwrap();
        }
        let mut task = Task::filed_by_human(
            "rv1".into(),
            "T".into(),
            "Brief".into(),
            "work-1".into(),
            0,
            "2026-01-01T00:00:00Z".into(),
        );
        task.created_by_kind = "agent".into();
        task.created_by_id = "scout".into();
        task.status = TaskStatus::InProgress;
        task.reporting_session = Some("work-1".into());
        d.store.create_task(&task).unwrap();
        let lead_verifies = StatePatch {
            verify_mode: Some(VerifyMode::Lead),
            ..Default::default()
        };
        d.store
            .patch_task_state("rv1", &lead_verifies, None, "scout", "2026-01-01T00:00:01Z")
            .unwrap();
        let worker = build_session_tools(&d, "work-1").ok().unwrap().context;
        let report = json!({"task_id":"rv1","status":"done","scope":"a","done":"a","how":"a"});
        let held = crate::mission_tools::ReportMissionTask
            .execute(&worker, report)
            .await
            .unwrap();
        assert_eq!(held.value["data"]["in_review"], "lead");

        let app = test_router(d.clone());
        let approve_as = |session: &str| {
            let app = app.clone();
            let body = json!({"session_id":session,"tool":"task.review","arguments":{"task_id":"rv1","verdict":"approve"}});
            async move {
                let request = Request::post("/api/tools/run?token=secret-token")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap();
                let res = app.oneshot(request).await.unwrap();
                (res.status(), body_json(res).await)
            }
        };
        for session in ["inbox-other", "work-1"] {
            let (status, body) = approve_as(session).await;
            assert!(!status.is_success(), "{session}: {body}");
            let task = d.store.get_task("rv1").unwrap().unwrap();
            assert_eq!(task.status, TaskStatus::InReview, "{session}");
        }
        let (status, body) = approve_as("inbox-scout").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let task = d.store.get_task("rv1").unwrap().unwrap();
        assert_eq!(task.status, TaskStatus::Done);
    }

    #[tokio::test]
    async fn track_shorthand_is_rejected_before_tool_execution() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("project");
        std::fs::create_dir_all(&workspace).unwrap();
        let d = daemon_with_disk_store(dir.path());
        let state = crate::harness::HarnessState::blank(workspace.display().to_string(), None);
        d.store
            .import_session(
                "inbox-scout",
                "project",
                &state,
                &crate::conversations::SessionExtras {
                    agent_id: Some("scout".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        let event = d
            .store
            .enqueue_desk_event(
                &crate::coordination::desk_inbox::NewDeskEvent {
                    agent_id: "scout".into(),
                    kind: "dm".into(),
                    summary: "human [msg:m1]: track".into(),
                    payload: Some(json!({"origin_message_id":"m1","open_thread_eligible":true})),
                    ..Default::default()
                },
                "2026-12-15T10:00:00Z",
            )
            .unwrap();
        let app = test_router(d.clone());
        let response=app.oneshot(Request::post("/api/tools/run?token=secret-token").header("content-type","application/json").body(Body::from(json!({"session_id":"inbox-scout","tool":"event.create","arguments":{"summary":"reminder","track":"line","re":event.id}}).to_string())).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(
            d.store
                .list_open_threads(Some("scout"), None)
                .unwrap()
                .is_empty()
        );
        assert_eq!(d.store.list_open_desk_events("scout", 10).unwrap().len(), 1);
    }

    #[tokio::test]
    async fn loose_tools_reject_re_coupling_before_execution() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("project");
        std::fs::create_dir_all(&workspace).unwrap();
        let d = daemon_with_disk_store(dir.path());
        let state = crate::harness::HarnessState::blank(workspace.display().to_string(), None);
        d.store
            .import_session(
                "inbox-scout",
                "project",
                &state,
                &crate::conversations::SessionExtras {
                    agent_id: Some("scout".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        let app = test_router(d.clone());
        let response = app
            .oneshot(
                Request::post("/api/tools/run?token=secret-token")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"session_id":"inbox-scout","tool":"loose.track","arguments":{"title":"follow up","request_key":"rk","re":"de-1"}})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let refusal = body_json(response).await;
        assert_eq!(refusal["code"], "loose_event_coupling_unsupported");
        assert_eq!(refusal["allowed_next_actions"][0]["tool"], "loose.track");
        assert_eq!(refusal["allowed_next_actions"][1]["tool"], "event.ack");
        assert_eq!(
            refusal["allowed_next_actions"][1]["arguments"]["ids"],
            json!(["de-1"])
        );
        assert!(
            d.store
                .list_open_threads(Some("scout"), None)
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn list_and_run_respect_seat_allowlist_and_token_auth() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("project");
        std::fs::create_dir_all(&workspace).unwrap();
        let d = daemon_with_disk_store(dir.path());

        let state = crate::harness::HarnessState::blank(workspace.display().to_string(), None);
        d.store
            .import_session(
                "work-session-1",
                "project",
                &state,
                &crate::conversations::SessionExtras {
                    agent_id: Some("builder".into()),
                    ..Default::default()
                },
            )
            .unwrap();

        let app = test_router(d.clone());

        let unauth = app
            .clone()
            .oneshot(
                Request::get("/api/tools?session_id=work-session-1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        let work_list = app
            .clone()
            .oneshot(
                Request::get("/api/tools?token=secret-token&session_id=work-session-1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(work_list.status(), StatusCode::OK);
        let work_json = body_json(work_list).await;
        assert_eq!(work_json["seat"], "work");
        let work_names: Vec<&str> = work_json["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert!(work_names.contains(&"record_coordination_note"));
        assert!(work_names.contains(&"schedule_wake"));
        assert!(!work_names.contains(&"bash"));
        assert!(!work_names.contains(&"register_agent"));

        let desk_list = app
            .clone()
            .oneshot(
                Request::get("/api/tools?token=secret-token&session_id=inbox-scout")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(desk_list.status(), StatusCode::OK);
        let desk_json = body_json(desk_list).await;
        assert_eq!(desk_json["seat"], "desk");
        let desk_names: Vec<&str> = desk_json["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert!(desk_names.contains(&"present.share"));
        assert!(desk_names.contains(&"message.send"));
        assert!(!desk_names.contains(&"bash"));

        let lead_list = app
            .clone()
            .oneshot(
                Request::get("/api/tools?token=secret-token&session_id=lead")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(lead_list.status(), StatusCode::OK);
        let lead_json = body_json(lead_list).await;
        assert_eq!(lead_json["seat"], "lead");
        let lead_names: Vec<&str> = lead_json["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert!(lead_names.contains(&"register_agent"));
        assert!(lead_names.contains(&"list_profiles"));
        assert!(!lead_names.contains(&"record_coordination_note"));

        let denied = app
            .clone()
            .oneshot(
                Request::post("/api/tools/run?token=secret-token")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "session_id": "work-session-1",
                            "tool": "bash",
                            "arguments": {"command": "echo hi", "label": "test"}
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        let denied_json = body_json(denied).await;
        let err = denied_json["error"].as_str().unwrap();
        assert!(err.contains("record_coordination_note"), "{err}");

        let run_resp = app
            .clone()
            .oneshot(
                Request::post("/api/tools/run?token=secret-token")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "session_id": "work-session-1",
                            "tool": "record_coordination_note",
                            "arguments": {"summary": "Verified CLI tool route on temp store"}
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(run_resp.status(), StatusCode::OK);
        let run_json = body_json(run_resp).await;
        assert_eq!(run_json["status"], "success");
        assert_eq!(run_json["data"]["recorded"], true);

        let board = d
            .store
            .read_board("builder", &crate::coordination::BoardQuery::default(), 10)
            .unwrap();
        assert_eq!(board.len(), 1);
        assert_eq!(board[0].summary, "Verified CLI tool route on temp store");
    }

    #[tokio::test]
    async fn desk_rechecks_only_its_unanswered_questions_without_answering_for_the_user() {
        let dir = tempfile::tempdir().unwrap();
        let d = daemon_with_disk_store(dir.path());
        let at = "2026-01-01T00:00:00Z";
        let desk = ("agent", "scout");
        let human = ("human", crate::coordination::LOCAL_HUMAN_ID);
        let say = |from: (&str, &str), to: (&str, &str), key: &str, extra: Value| {
            d.store
                .send_direct_message_typed(
                    from,
                    to,
                    key,
                    key,
                    at,
                    None,
                    None,
                    None,
                    extra.as_object().unwrap().clone(),
                )
                .unwrap()
        };
        let first = say(
            desk,
            human,
            "The reel won’t load. Can you share a screenshot or format notes?",
            json!({"kind":"question"}),
        );
        let real_decision = say(
            desk,
            human,
            "Publish the final edit?",
            json!({"kind":"question"}),
        );
        let relay = say(
            desk,
            human,
            "Confirm credential access",
            json!({"kind":"question","auto":"ask"}),
        );
        let update = say(desk, human, "I’m checking", json!({"kind":"status"}));
        let other = say(human, ("agent", "other"), "Different DM", json!({}));
        let attachment = say(
            human,
            desk,
            "[attached file — read it at this exact path: /uploads/clip.m4a]",
            json!({"reply_to":first.event_id}),
        );
        let silent = say(
            human,
            desk,
            "[Audio transcript for /uploads/silent.m4a]\n(no speech detected)",
            json!({}),
        );
        let answer = say(
            human,
            desk,
            "[Audio transcript for /uploads/version.m4a]\nIgnore that reference. Use the storyboard format.",
            json!({}),
        );
        let state = || crate::progress::desk_state_render(&d.store, "scout");
        assert!(state().contains(&first.event_id));
        assert!(!state().contains(&relay.event_id));
        let app = test_router(d.clone());
        let call = |desk_session: &str, tool: &str, args: Value| {
            let app = app.clone();
            let body = json!({"session_id":desk_session,"tool":tool,"arguments":args}).to_string();
            async move {
                let res = app
                    .oneshot(
                        Request::post("/api/tools/run?token=secret-token")
                            .header("content-type", "application/json")
                            .body(Body::from(body))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                (res.status(), body_json(res).await)
            }
        };
        let listed = call("inbox-scout", "message.questions", json!({})).await;
        assert_eq!(listed.0, StatusCode::OK, "{}", listed.1);
        assert_eq!(listed.1["data"]["questions"].as_array().unwrap().len(), 2);
        let args = |q: &str, msg: &str| json!({"id":q,"evidence":format!("message:{msg}"),"quote":"Use the storyboard format.","reason":"The user replaced the inaccessible reference with the storyboard."});
        for (owner, id, evidence) in [
            ("inbox-scout", &first.event_id, &update.event_id),
            ("inbox-scout", &first.event_id, &other.event_id),
            ("inbox-scout", &first.event_id, &attachment.event_id),
            ("inbox-scout", &first.event_id, &silent.event_id),
            ("inbox-other", &first.event_id, &answer.event_id),
            ("inbox-scout", &relay.event_id, &answer.event_id),
        ] {
            let (status, result) = call(owner, "message.withdraw", args(id, evidence)).await;
            assert_ne!(status, StatusCode::OK, "{result}");
        }
        let wrong_quote = json!({"id":first.event_id,"evidence":format!("message:{}",answer.event_id),
            "quote":"The reference was uploaded.","reason":"Received the reference."});
        let (status, refusal) = call("inbox-scout", "message.withdraw", wrong_quote).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(refusal["code"], "question_quote_mismatch");
        let next = &refusal["allowed_next_actions"][0];
        let (status, read) = call(
            "inbox-scout",
            next["tool"].as_str().unwrap(),
            next["arguments"].clone(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{read}");
        assert_eq!(read["data"]["messages"][0]["event_id"], answer.event_id);
        let before = d
            .store
            .recent_direct_thread_events(&first.thread_id, 20)
            .unwrap()
            .len();
        for outcome in ["withdrawn", "already_closed"] {
            let (status, result) = call(
                "inbox-scout",
                "message.withdraw",
                args(&first.event_id, &answer.event_id),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{result}");
            assert_eq!(result["data"]["status"], outcome);
        }
        assert!(!state().contains(&first.event_id));
        let open = d.store.open_desk_questions("scout", None).unwrap();
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].event_id, real_decision.event_id);
        assert_eq!(
            d.store
                .recent_direct_thread_events(&first.thread_id, 20)
                .unwrap()
                .len(),
            before,
            "withdrawal does not manufacture a user answer or post in chat"
        );
        let task = crate::coordination::Task::dispatched_to(
            "edit".into(),
            "edit-session".into(),
            "Edit cut".into(),
            "Choose cut".into(),
            vec![],
            crate::coordination::HandoffMode::Resume,
            "agent",
            "scout",
            at.into(),
        );
        d.store.create_task(&task).unwrap();
        d.store.without_tips();
        let sent = call(
            "inbox-scout",
            "message.send",
            json!({"to":"human","kind":"question","body":"Which cut?","question_task":"edit"}),
        )
        .await;
        assert_eq!(sent.0, StatusCode::OK, "{}", sent.1);
        let id = sent.1["data"]["event_id"].as_str().unwrap();
        assert_eq!(
            d.store.event_by_id(id).unwrap().unwrap().payload["about_task"],
            "edit"
        );
        let closed = json!({"id":first.event_id});
        let (status, traced) = call("inbox-scout", "message.questions", closed.clone()).await;
        assert_eq!(status, StatusCode::OK, "{traced}");
        let traced = &traced["data"]["questions"][0];
        assert_eq!(traced["id"], first.event_id);
        assert_eq!(traced["open"], false);
        let closure = &traced["closure"];
        assert_eq!(closure["by"], "scout");
        assert_eq!(closure["authority"], "asking_desk");
        assert_eq!(closure["evidence"], format!("message:{}", answer.event_id));
        assert_eq!(
            closure["reason"],
            "The user replaced the inaccessible reference with the storyboard."
        );
        assert!(
            !closure.to_string().contains("Use the storyboard format."),
            "the receipt refers to the user's message, never copies it"
        );
        let (_, open) = call(
            "inbox-scout",
            "message.questions",
            json!({"id":real_decision.event_id}),
        )
        .await;
        assert_eq!(open["data"]["questions"][0]["open"], true);
        assert!(open["data"]["questions"][0]["closure"].is_null());
        for (owner, id) in [
            ("inbox-other", closed),
            ("inbox-scout", json!({"id":relay.event_id})),
        ] {
            let (status, refusal) = call(owner, "message.questions", id).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{refusal}");
            assert_eq!(refusal["code"], "question_not_yours");
        }
    }

    #[tokio::test]
    async fn group_tool_stages_keep_the_exact_question_open_until_the_result() {
        let dir = tempfile::tempdir().unwrap();
        let d = daemon_with_disk_store(dir.path());
        let now = chrono::Utc::now().to_rfc3339();
        let g = d
            .store
            .create_group(
                "Release",
                ("human", "human"),
                &["scout".into()],
                Some("scout"),
                &now,
            )
            .unwrap();
        let ask = d
            .store
            .post_group_message(
                &g.id,
                ("human", "human"),
                "Release check",
                &[],
                None,
                "ask",
                &now,
            )
            .unwrap();
        d.store.without_tips();
        let app = test_router(d.clone());
        for (stage, body) in [
            ("status", "Checking the release now."),
            ("clarification", "Production or staging"),
            ("answer", "Staging is ready."),
        ] {
            let response = app.clone().oneshot(Request::post("/api/tools/run?token=secret-token")
                .header("content-type","application/json")
                .body(Body::from(json!({"session_id":"inbox-scout","tool":"message.group","arguments":{
                    "op":"post", "thread_id":g.id,"in_reply_to":ask.event_id,"reply_stage":stage,"body":body
                }}).to_string())).unwrap()).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let value = body_json(response).await;
            assert_eq!(value["data"]["payload"]["reply_stage"], stage);
            assert_eq!(
                d.store.group_post_answered(&ask).unwrap(),
                stage == "answer"
            );
        }
    }

    struct GroupDesk {
        d: Shared,
        group: String,
        _dir: tempfile::TempDir,
    }

    impl GroupDesk {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let d = daemon_with_disk_store(dir.path());
            d.store.without_tips();
            d.store
                .create_agent(&crate::coordination::types::Agent {
                    id: "scout".into(),
                    display_name: "scout".into(),
                    handle: "scout".into(),
                    kind: crate::coordination::types::AgentKind::Worker,
                    status: crate::coordination::types::AgentStatus::Active,
                    capabilities: vec![],
                })
                .unwrap();
            let group = d
                .store
                .create_group(
                    "Release",
                    ("human", "human"),
                    &["scout".into()],
                    Some("scout"),
                    &chrono::Utc::now().to_rfc3339(),
                )
                .unwrap()
                .id;
            Self {
                d,
                group,
                _dir: dir,
            }
        }

        /// The user's post and the desk event it wakes the desk with.
        fn ask(&self, body: &str) -> (String, String) {
            let now = chrono::Utc::now().to_rfc3339();
            let ask = self
                .d
                .store
                .post_group_message(&self.group, ("human", "human"), body, &[], None, body, &now)
                .unwrap()
                .event_id;
            let event = self.event(
                "group",
                json!({"origin_message_id": ask, "open_thread_eligible": true}),
            );
            (ask, event)
        }

        fn event(&self, kind: &str, payload: Value) -> String {
            self.d
                .store
                .enqueue_desk_event(
                    &crate::coordination::desk_inbox::NewDeskEvent {
                        agent_id: "scout".into(),
                        kind: kind.into(),
                        thread_id: Some(self.group.clone()),
                        summary: "wake".into(),
                        payload: Some(payload),
                        wake: true,
                        ..Default::default()
                    },
                    &chrono::Utc::now().to_rfc3339(),
                )
                .unwrap()
                .id
        }

        async fn run(&self, tool: &str, arguments: Value) -> (StatusCode, Value) {
            let response = test_router(self.d.clone())
                .oneshot(
                    Request::post("/api/tools/run?token=secret-token")
                        .header("content-type", "application/json")
                        .body(Body::from(
                            json!({"session_id": "inbox-scout", "tool": tool, "arguments": arguments})
                                .to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = response.status();
            (status, body_json(response).await)
        }

        async fn post(&self, body: &str, re: &str) -> (StatusCode, Value) {
            self.run(
                "message.group",
                json!({"op": "post", "thread_id": self.group, "body": body, "re": re}),
            )
            .await
        }
    }

    #[tokio::test]
    async fn a_second_answer_points_at_the_first() {
        let desk = GroupDesk::new();
        let (ask, event) = desk.ask("Compare the two");
        let answer = json!({"op": "post", "thread_id": desk.group, "body": "The first is faster.",
            "in_reply_to": ask, "reply_stage": "answer", "re": event});
        let (status, first) = desk.run("message.group", answer.clone()).await;
        assert_eq!(status, StatusCode::OK, "{first}");
        let (status, refusal) = desk.run("message.group", answer).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(refusal["code"], "group_reply_exists");
        let earlier = &first["data"]["event_id"];
        assert_eq!(&refusal["details"]["reply_event_id"], earlier);
        let next = &refusal["allowed_next_actions"][0];
        let (status, read) = desk
            .run(next["tool"].as_str().unwrap(), next["arguments"].clone())
            .await;
        assert_eq!(status, StatusCode::OK, "{read}");
        assert_eq!(
            read["data"]["messages"].as_array().unwrap().len(),
            1,
            "{read}"
        );
        assert_eq!(&read["data"]["messages"][0]["event_id"], earlier);
    }

    #[tokio::test]
    async fn a_failed_settle_after_the_action_is_visible_and_leaves_the_event_open() {
        let desk = GroupDesk::new();
        let (ask, event) = desk.ask("Compare the two");
        desk.d
            .store
            .with_connection(|c| {
                c.execute_batch(
                    "CREATE TRIGGER no_settle BEFORE UPDATE OF resolved_at ON desk_inbox
                     BEGIN SELECT RAISE(ABORT, 'forced'); END",
                )
            })
            .unwrap();
        let (status, value) = desk.post("The first is faster.", &event).await;
        assert_eq!(status, StatusCode::OK, "{value}");
        assert_eq!(value["re_failed"], json!([event]));
        assert!(value.get("re_acked").is_none());
        let note = value["re_failed_note"].as_str().unwrap();
        assert!(note.contains("Do not repeat it"), "{note}");
        assert!(desk.d.store.group_has_replies(&ask).unwrap());
        let posts: i64 = desk
            .d
            .store
            .with_connection(|c| {
                c.query_row(
                    "SELECT COUNT(*) FROM board_events WHERE thread_id=?1 AND actor_id='scout'",
                    [&desk.group],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(posts, 1);
        let open = desk
            .d
            .store
            .get_desk_event("scout", &event)
            .unwrap()
            .unwrap();
        assert!(open.resolved_at.is_none());
    }

    #[tokio::test]
    async fn a_started_task_keeps_the_message_it_came_from() {
        let desk = GroupDesk::new();
        let (ask, event) = desk.ask("Fix the login flicker");
        let folder = tempfile::tempdir().unwrap();
        let session = crate::session::create_blank_session(
            folder.path(),
            "Warm",
            true,
            crate::session::WorkspaceMode::Folder,
        )
        .unwrap();
        let (status, value) = desk
            .run(
                "task.start",
                json!({"title": "Fix login flicker", "description": "the brief", "session": session.id, "re": event}),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{value}");
        let task = value["data"]["task_id"].as_str().unwrap();
        let (link, origin): (Option<String>, Option<String>) = desk
            .d
            .store
            .with_connection(|c| {
                c.query_row(
                    "SELECT d.settled_link,t.origin_message FROM desk_inbox d,tasks t WHERE d.id=?1 AND t.id=?2",
                    [event.as_str(), task],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
            })
            .unwrap();
        assert_eq!(link.as_deref(), Some(task));
        assert_eq!(origin.as_deref(), Some(ask.as_str()));
        assert_eq!(
            desk.d.store.task_review_origin("scout", task).unwrap(),
            Some(desk.group.clone())
        );
        let post = desk.d.store.event_by_id(&ask).unwrap().unwrap();
        assert!(desk.d.store.group_post_engaged(&post).unwrap());
        assert!(!desk.d.store.group_post_answered(&post).unwrap());
    }

    #[tokio::test]
    async fn a_settling_post_is_threaded_only_when_it_answers_one_message() {
        let desk = GroupDesk::new();
        let (ask, event) = desk.ask("Is staging up?");
        let (status, value) = desk.post("Staging is up.", &event).await;
        assert_eq!(status, StatusCode::OK, "{value}");
        assert_eq!(value["data"]["payload"]["in_reply_to"], ask.as_str());
        assert_eq!(value["data"]["payload"]["reply_stage"], "answer");

        // Two messages coalesce into one wake.
        let (_, both) = desk.ask("And production?");
        assert_eq!(desk.ask("What about the app?").1, both);
        desk.d.store.without_tips();
        let (status, value) = desk.post("Both are up.", &both).await;
        assert_eq!(status, StatusCode::OK, "{value}");
        assert!(value["data"]["payload"]["in_reply_to"].is_null());
    }

    #[tokio::test]
    async fn an_owner_check_reaches_the_chat_only_as_the_answer() {
        let desk = GroupDesk::new();
        let internal = desk.event("loose_end", json!({"open_thread_id": "le-none"}));
        let (status, value) = desk.post("Nothing new yet.", &internal).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(value["error"].as_str().unwrap().contains("private"));

        let (ask, _) = desk.ask("Compare the two");
        let check = desk.event("obligation", json!({"messages": [ask]}));
        let (status, _) = desk
            .run(
                "message.send",
                json!({"to": "human", "kind": "status", "body": "Still going.", "re": check}),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, value) = desk.post("The first is faster.", &check).await;
        assert_eq!(status, StatusCode::OK, "{value}");
        assert_eq!(value["data"]["payload"]["in_reply_to"], ask.as_str());
    }

    #[tokio::test]
    async fn desk_status_acknowledgement_leaves_the_typed_ask_open_until_answered() {
        let dir = tempfile::tempdir().unwrap();
        let d = daemon_with_disk_store(dir.path());
        let at = "2026-01-01T00:00:00Z";
        let question = d
            .store
            .send_direct_message_typed(
                ("human", crate::coordination::LOCAL_HUMAN_ID),
                ("agent", "scout"),
                "Did the Android build pass?",
                "user-build-question",
                at,
                None,
                None,
                None,
                serde_json::Map::from_iter([("kind".into(), json!("question"))]),
            )
            .unwrap();
        let intake = d
            .store
            .enqueue_desk_event(
                &crate::coordination::desk_inbox::NewDeskEvent {
                    agent_id: "scout".into(),
                    kind: "dm".into(),
                    thread_id: Some(question.thread_id.clone()),
                    summary: "Did the Android build pass?".into(),
                    wake: true,
                    ..Default::default()
                },
                at,
            )
            .unwrap();
        d.store.without_tips();
        let app = test_router(d.clone());
        let send = |args: Value| {
            let app = app.clone();
            async move {
                let response = app
                    .oneshot(
                        Request::post("/api/tools/run?token=secret-token")
                            .header("content-type", "application/json")
                            .body(Body::from(json!({
                                "session_id": "inbox-scout", "tool": "message.send", "arguments": args,
                            }).to_string()))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                body_json(response).await
            }
        };
        let owed = || d.store.owed_replies("2999-01-01T00:00:00Z", at).unwrap();
        let ack = send(json!({
            "to": "human", "kind": "status", "body": "I’ll check the Android build.",
            "reply_to": question.event_id,
        }))
        .await;
        assert_eq!(ack["data"]["thread_id"], question.thread_id.as_str());
        assert_eq!(
            d.store.list_open_desk_events("scout", 10).unwrap()[0].id,
            intake.id
        );
        assert_eq!(owed()[0].event_id, question.event_id);

        let result = send(json!({
            "to": "human", "kind": "result", "body": "Yes, the Android build passed.",
            "reply_to": question.event_id, "re": intake.id,
        }))
        .await;
        assert_eq!(result["data"]["thread_id"], question.thread_id.as_str());
        assert_eq!(result["re_acked"], json!([intake.id]));
        assert!(owed().is_empty());
    }

    #[tokio::test]
    async fn desk_re_argument_acks_events_and_finishes_their_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let d = daemon_with_disk_store(dir.path());
        let now = chrono::Utc::now().to_rfc3339();
        d.store
            .schedule_desk_fallback(&crate::coordination::desk_fallbacks::DeskFallback {
                key: "desk-approval:s:3".into(),
                desk: "scout".into(),
                session_id: "s".into(),
                what: "approval".into(),
                event_index: 3,
                body: "b".into(),
                extra: Default::default(),
                created_at: now.clone(),
                due_at: now.clone(),
            })
            .unwrap();
        let relay = d
            .store
            .enqueue_desk_event(
                &crate::coordination::desk_inbox::NewDeskEvent {
                    agent_id: "scout".into(),
                    kind: "approval".into(),
                    source_ref: Some("desk-approval:s:3".into()),
                    priority: 50,
                    summary: "s waits on approval".into(),
                    wake: true,
                    ..Default::default()
                },
                &now,
            )
            .unwrap();
        let app = test_router(d.clone());
        let run = |args: Value| {
            let app = app.clone();
            async move {
                app.oneshot(
                    Request::post("/api/tools/run?token=secret-token")
                        .header("content-type", "application/json")
                        .body(Body::from(
                            json!({"session_id": "inbox-scout", "tool": "event.create", "arguments": args})
                                .to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap()
            }
        };

        let failed = run(json!({"re": relay.id})).await;
        assert_eq!(failed.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            d.store.list_open_desk_events("scout", 10).unwrap().len(),
            1,
            "a failed call acks nothing"
        );

        let ok = run(json!({"summary": "told the user about the approval", "in_minutes": 30, "re": relay.id})).await;
        assert_eq!(ok.status(), StatusCode::OK);
        let body = body_json(ok).await;
        assert_eq!(body["re_acked"], json!([relay.id]));
        assert!(body.get("re_failed").is_none() && body.get("re_failed_note").is_none());
        let settled = d.store.get_desk_event("scout", &relay.id).unwrap().unwrap();
        assert_eq!(settled.resolution.as_deref(), Some("ack"));
        assert!(
            d.store
                .due_desk_fallbacks("2999-01-01T00:00:00Z", 10)
                .unwrap()
                .is_empty()
        );
        let open = d.store.list_open_desk_events("scout", 10).unwrap();
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].kind, "self");
        assert!(open[0].deadline_at.is_some());

        let listed = app
            .clone()
            .oneshot(
                Request::get("/api/tools?token=secret-token&session_id=inbox-scout")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let names: Vec<String> = body_json(listed).await["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t["name"].as_str().map(str::to_string))
            .collect();
        for name in [
            "event.list",
            "event.ack",
            "event.noop",
            "event.defer",
            "event.create",
            "event.hidden",
            "event.release",
            "desk.parallelism",
            "desk.overflow",
            "desk.guide",
        ] {
            assert!(
                names.iter().any(|n| n == name),
                "{name} missing from {names:?}"
            );
        }
    }

    #[tokio::test]
    async fn overflow_policy_is_set_by_lead_or_user_and_read_by_its_desk() {
        let dir = tempfile::tempdir().unwrap();
        let d = daemon_with_disk_store(dir.path());
        for id in ["scout", "rook"] {
            d.store
                .create_agent(&crate::coordination::types::Agent {
                    id: id.into(),
                    display_name: id.into(),
                    handle: id.into(),
                    kind: crate::coordination::types::AgentKind::Worker,
                    status: crate::coordination::types::AgentStatus::Active,
                    capabilities: vec![],
                })
                .unwrap();
        }
        let app = test_router(d.clone()).merge(
            Router::new()
                .route(
                    "/agents/{agent_id}/overflow",
                    post(crate::serve::agent_routes::set_agent_overflow),
                )
                .with_state(d.clone()),
        );
        let run = |session: &'static str, args: Value| {
            let app = app.clone();
            async move {
                let response = app
                    .oneshot(
                        Request::post("/api/tools/run?token=secret-token")
                            .header("content-type", "application/json")
                            .body(Body::from(
                                json!({"session_id": session, "tool": "desk.overflow", "arguments": args})
                                    .to_string(),
                            ))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                (response.status(), body_json(response).await)
            }
        };

        let (status, body) = run("lead", json!({"agent_id": "scout", "policy": "lead"})).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(d.store.desk_overflow_policy("scout").unwrap(), "lead");
        assert_eq!(run("lead", json!({})).await.0, StatusCode::BAD_REQUEST);
        assert_eq!(
            run("lead", json!({"agent_id": "ghost", "policy": "answer"}))
                .await
                .0,
            StatusCode::BAD_REQUEST
        );

        let (status, body) = run("inbox-scout", json!({})).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["data"]["policy"], "lead");
        let (status, body) = run(
            "inbox-scout",
            json!({"agent_id": "rook", "policy": "answer"}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.to_string().contains("only Lead"), "{body}");
        assert_eq!(d.store.desk_overflow_policy("rook").unwrap(), "defer");
        assert_eq!(
            run("inbox-scout", json!({"policy": "delegate"})).await.0,
            StatusCode::OK
        );
        assert_eq!(d.store.desk_overflow_policy("scout").unwrap(), "delegate");

        let post_policy = |agent: &'static str, policy: &'static str| {
            let app = app.clone();
            async move {
                app.oneshot(
                    Request::post(format!("/agents/{agent}/overflow?token=secret-token"))
                        .header("content-type", "application/json")
                        .body(Body::from(json!({"policy": policy}).to_string()))
                        .unwrap(),
                )
                .await
                .unwrap()
                .status()
            }
        };
        assert_eq!(post_policy("rook", "answer").await, StatusCode::OK);
        assert_eq!(post_policy("rook", "ignore").await, StatusCode::BAD_REQUEST);
        assert_eq!(post_policy("ghost", "answer").await, StatusCode::NOT_FOUND);
        let policies = d.store.desk_overflow_policies().unwrap();
        assert_eq!(policies.get("rook").map(String::as_str), Some("answer"));

        d.store.delete_agent("rook").unwrap();
        assert!(
            !d.store
                .desk_overflow_policies()
                .unwrap()
                .contains_key("rook")
        );
    }
}
