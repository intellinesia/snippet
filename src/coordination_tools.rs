use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::coordination::{
    NotificationMarker, Store, StoreError, TaskStatus, types::CoordinationEvent,
};
use crate::llm::NativeToolDefinition;
use crate::tools::{ActionableError, Tool, ToolContext, ToolError, ToolRegistry, ToolResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadDetail {
    Compact,
    All,
}

impl ReadDetail {
    fn as_str(self) -> &'static str {
        match self {
            Self::Compact => "summary",
            Self::All => "all",
        }
    }
}

fn read_detail(
    raw: Option<&str>,
    retry_tool: &str,
    retry_args: Value,
) -> Result<ReadDetail, ToolError> {
    match raw.map(str::trim).filter(|v| !v.is_empty()) {
        None | Some("compact" | "summary") => Ok(ReadDetail::Compact),
        Some("all" | "full" | "detail") => Ok(ReadDetail::All),
        Some(other) => Err(crate::actionable::invalid_input(
            "coordination_invalid_detail",
            format!(
                "unknown detail `{other}`; use summary, or all for the compatibility projection"
            ),
            "detail",
            vec![crate::actionable::next_action(
                retry_tool,
                retry_args,
                "detail=all preserves the legacy full rows",
            )],
        )),
    }
}

fn clip_chars(text: &str, limit: usize) -> (String, bool) {
    let mut chars = text.chars();
    let clipped: String = chars.by_ref().take(limit).collect();
    (clipped, chars.next().is_some())
}

const COMPACT_READ_BYTES: usize = 7_500;

fn take_within_budget(rows: &[Value], byte_budget: usize) -> (Vec<Value>, usize) {
    // Conservative allowance for the page envelope, cursor and metadata. The
    // first row is always kept so a caller can make progress even with a tight
    // explicit budget; compact projections are expected to fit comfortably.
    let mut used = 256usize;
    let mut out = Vec::new();
    for row in rows {
        let cost = serde_json::to_vec(row).map(|v| v.len() + 1).unwrap_or(1024);
        if !out.is_empty() && used.saturating_add(cost) > byte_budget {
            break;
        }
        used = used.saturating_add(cost);
        out.push(row.clone());
    }
    let consumed = out.len();
    (out, consumed)
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

fn hex_decode(raw: &str) -> Option<Vec<u8>> {
    if !raw.len().is_multiple_of(2) {
        return None;
    }
    let bytes = raw.as_bytes();
    let value = |b: u8| -> Option<u8> {
        match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks_exact(2) {
        out.push((value(pair[0])? << 4) | value(pair[1])?);
    }
    Some(out)
}

fn encode_keyset_cursor(parts: &[&str]) -> String {
    hex_encode(serde_json::to_string(&parts).unwrap_or_default().as_bytes())
}

fn decode_keyset_cursor(raw: &str, len: usize) -> Result<Vec<String>, ToolError> {
    let invalid = || {
        crate::actionable::invalid_input(
            "coordination_invalid_cursor",
            "invalid cursor; omit it for the first page or pass the exact next_cursor returned by the previous page",
            "cursor",
            vec![crate::actionable::simple_action(
                "restart_without_cursor",
                "start again without cursor when the saved cursor is not trusted",
            )],
        )
    };
    let Some(bytes) = hex_decode(raw) else {
        return Err(invalid());
    };
    let parts: Vec<String> = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
    if parts.len() != len {
        return Err(invalid());
    }
    Ok(parts)
}

fn actionable_result(error: ActionableError) -> ToolResult {
    ToolResult::actionable_error(error)
}

#[derive(Deserialize)]
struct OpenThreadTrackArgs {
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    check_in: Option<String>,
    #[serde(default)]
    deadline_at: Option<String>,
    #[serde(default)]
    message_id: Option<String>,
    #[serde(default)]
    detail: Option<String>,
    #[serde(default)]
    request_key: Option<String>,
    #[serde(default)]
    review_id: Option<String>,
    #[serde(default)]
    require_artifact_delivery: bool,
    #[serde(default)]
    ids: Vec<String>,
}
pub struct OpenThreadTrack;
#[async_trait]
impl Tool for OpenThreadTrack {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "loose_track".into(),
            description: "Track a desk follow-up by message_id or stable request_key. Accept review with only review_id and ids. Settle the source event separately.".into(),
            input_schema: schema(
                json!({"title":{"type":"string"},"detail":{"type":"string"},"deadline_at":{"type":"string","description":"Owner deadline (RFC3339, 12h default). Act early on evidence."},"check_in":{"type":"string","description":"RFC3339 hold or snooze (max two). No deadline_at."},"message_id":{"type":"string"},"require_artifact_delivery":{"type":"boolean","description":"Require the selected artifact version attached here."},"request_key":{"type":"string"},"review_id":{"type":"string"},"ids":{"type":"array","items":{"type":"string"}}}),
                &[],
            ),
        }
    }
    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        let a: OpenThreadTrackArgs = serde_json::from_value(args)?;
        let Some(owner) = ctx.agent_id() else {
            return Ok(ToolResult::error(
                "Open Threads require an owning agent desk",
            ));
        };
        if ctx.lane_origin().is_some() {
            return Ok(ToolResult::error("lanes cannot manage Open Threads"));
        }
        if a.check_in.is_some() && a.deadline_at.is_some() {
            return Ok(ToolResult::error("use deadline_at or check_in, not both"));
        }
        if let Some(review_id) = a.review_id.as_deref() {
            if a.title.is_some()
                || a.detail.is_some()
                || a.check_in.is_some()
                || a.deadline_at.is_some()
                || a.message_id.is_some()
                || a.request_key.is_some()
                || a.require_artifact_delivery
            {
                return Ok(ToolResult::error(
                    "review acceptance is exclusive: pass only review_id and ids",
                ));
            }
            let now = chrono::Utc::now().to_rfc3339();
            return match ctx
                .store()
                .and_then(|s| s.accept_loose_end_review(owner, review_id, &a.ids, &now))
            {
                Ok(outcomes) => Ok(ToolResult::success(json!({
                    "review_id": review_id,
                    "settled": true,
                    "outcomes": outcomes,
                }))),
                Err(error) => Ok(actionable_result(crate::actionable::store_error(
                    error,
                    "loose.track review acceptance",
                    Some(json!({"review_id": review_id, "ids": a.ids})),
                ))),
            };
        }
        if !a.ids.is_empty() {
            return Ok(ToolResult::error("ids require review_id"));
        }
        let Some(title) = a.title.as_deref().filter(|title| !title.trim().is_empty()) else {
            return Ok(ToolResult::error("title is required"));
        };
        if a.require_artifact_delivery {
            desk_agent(ctx)?;
            if a.message_id.is_none() {
                return Ok(ToolResult::error(
                    "artifact delivery tracking requires the original human message_id",
                ));
            }
        }
        if a.message_id.is_none() && a.request_key.as_deref().is_none_or(|k| k.trim().is_empty()) {
            return Ok(ToolResult::error(
                "originless Open Threads require a stable request_key",
            ));
        }
        let key = a.request_key.unwrap_or_else(|| Uuid::new_v4().to_string());
        let now = chrono::Utc::now().to_rfc3339();
        match ctx.store().and_then(|s| {
            if let Some(message_id) = a.message_id.as_deref() {
                let track = if a.check_in.is_some() {
                    Store::track_open_thread_origin_with_delivery
                } else {
                    Store::track_open_thread_origin_with_deadline
                };
                track(
                    &s,
                    owner,
                    title,
                    a.detail.as_deref(),
                    message_id,
                    &key,
                    &now,
                    a.check_in.as_deref().or(a.deadline_at.as_deref()),
                    a.require_artifact_delivery,
                )
            } else {
                let track = if a.check_in.is_some() {
                    Store::track_open_thread_with_check
                } else {
                    Store::track_open_thread_with_deadline
                };
                track(
                    &s,
                    owner,
                    title,
                    a.detail.as_deref(),
                    None,
                    None,
                    &now,
                    &key,
                    a.check_in.as_deref().or(a.deadline_at.as_deref()),
                )
            }
        }) {
            Ok(item) => {
                item.emit_update();
                Ok(ToolResult::success(json!(item)))
            }
            Err(error) => Ok(actionable_result(crate::actionable::store_error(
                error,
                "loose.track",
                Some(json!({"title": title, "request_key": key})),
            ))),
        }
    }
}
#[derive(Deserialize)]
struct OpenThreadListArgs {
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    detail: Option<String>,
    #[serde(default)]
    byte_budget: Option<usize>,
}

fn open_thread_summary(item: &crate::coordination::loose_ends::OpenThread, now: &str) -> Value {
    let (title, title_clipped) = clip_chars(&item.title, 96);
    let due = chrono::DateTime::parse_from_rfc3339(&item.next_check_at)
        .ok()
        .zip(chrono::DateTime::parse_from_rfc3339(now).ok())
        .is_some_and(|(at, now)| at <= now);
    let mut row = json!({
        "id": item.id,
        "title": title,
        "state": item.state,
        "phase": item.phase,
        "next_check_at": item.next_check_at,
        "due": due,
        "version": item.version,
        "cycle": item.cycle,
        "action_requested": item.action_requested,
        "allowed_actions": crate::coordination::loose_ends::allowed_open_thread_actions(item),
    });
    if let Some(object) = row.as_object_mut() {
        for (key, value) in [
            ("thread_id", item.thread_id.as_deref()),
            ("deadline_at", item.deadline_at.as_deref()),
            ("not_before", item.not_before.as_deref()),
            ("task_id", item.task_id.as_deref()),
            ("check_event", item.check_inbox_id.as_deref()),
        ] {
            if let Some(value) = value {
                object.insert(key.into(), json!(value));
            }
        }
        if title_clipped {
            object.insert("title_clipped".into(), json!(true));
        }
        if item.require_artifact_delivery {
            object.insert("require_artifact_delivery".into(), json!(true));
        }
    }
    row
}

pub struct OpenThreadList;
#[async_trait]
impl Tool for OpenThreadList {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "loose_list".into(),
            description: "List your Open Threads. Default is bounded actionable rows; detail=all returns legacy rows. next_cursor is keyset.".into(),
            input_schema: schema(
                json!({"state":{"type":"string"},"thread_id":{"type":"string"},"cursor":{"type":"string"},"limit":{"type":"integer","maximum":100},"detail":{"type":"string","enum":["summary","compact","full","all"],"description":"summary default; all preserves legacy rows"},"byte_budget":{"type":"integer","minimum":512,"maximum":65536}}),
                &[],
            ),
        }
    }
    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        let a: OpenThreadListArgs = serde_json::from_value(args)?;
        let detail = read_detail(a.detail.as_deref(), "loose.list", json!({"detail":"all"}))?;
        let Some(owner) = ctx.agent_id() else {
            return Ok(actionable_result(
                ActionableError::new(
                    "coordination_desk_required",
                    "Open Threads require an owning agent desk",
                )
                .retryable(false)
                .allowed_next_actions(vec![crate::actionable::simple_action(
                    "call_from_owning_desk",
                    "loose.list is scoped to the owning desk",
                )])
                .correlation_id(crate::actionable::new_correlation_id()),
            ));
        };
        let result = ctx.store().and_then(|s| {
            s.list_open_threads_page(
                owner,
                a.state.as_deref(),
                a.thread_id.as_deref(),
                a.cursor.as_deref(),
                a.limit.unwrap_or(50),
            )
        });
        let page = match result {
            Ok(page) => page,
            Err(error) => {
                let mut error = crate::actionable::store_error(
                    error,
                    "loose.list",
                    Some(json!({"owner": owner, "state": a.state, "thread_id": a.thread_id})),
                );
                if error.message.contains("state") {
                    error.field = Some("state".into());
                } else if a.cursor.is_some() {
                    error.field = Some("cursor".into());
                    if error.message.contains("cursor") || error.message.contains("timestamp") {
                        error.code = "coordination_invalid_cursor".into();
                        error.allowed_next_actions = vec![crate::actionable::simple_action(
                            "restart_without_cursor",
                            "start again without cursor when the saved cursor is not trusted",
                        )];
                    }
                }
                return Err(ToolError::actionable(error));
            }
        };
        let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let rows: Vec<Value> = match detail {
            ReadDetail::Compact => page
                .items
                .iter()
                .map(|item| open_thread_summary(item, &now))
                .collect(),
            ReadDetail::All => page
                .items
                .iter()
                .map(|item| serde_json::to_value(item).unwrap_or_default())
                .collect(),
        };
        let explicit_budget = a.byte_budget.map(|budget| budget.clamp(512, 65_536));
        let budget = match (detail, explicit_budget) {
            (_, Some(budget)) => Some(budget),
            (ReadDetail::Compact, None) => Some(COMPACT_READ_BYTES),
            (ReadDetail::All, None) => None,
        };
        let (items, consumed) = match budget {
            Some(budget) => take_within_budget(&rows, budget),
            None => (rows, page.items.len()),
        };
        let budget_truncated = consumed < page.items.len();
        let next_cursor = if budget_truncated {
            page.items
                .get(consumed.saturating_sub(1))
                .map(|item| format!("{}|{}", item.next_check_at, item.id))
        } else {
            page.next_cursor
        };
        let mut out = json!({
            "items": items,
            "next_cursor": next_cursor,
            "detail": detail.as_str(),
            "returned": consumed,
        });
        if let (Some(object), Some(budget)) = (out.as_object_mut(), budget) {
            object.insert("byte_budget".into(), json!(budget));
            object.insert("budget_truncated".into(), json!(budget_truncated));
        }
        Ok(ToolResult::success(out))
    }
}
#[derive(Deserialize)]
struct OpenThreadUpdateArgs {
    id: String,
    version: i64,
    #[serde(default)]
    request_key: Option<String>,
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    check_in: Option<String>,
    #[serde(default)]
    task_id: Option<String>,
    #[serde(default)]
    fulfills: Option<bool>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    detail: Option<String>,
    #[serde(default)]
    owner: Option<String>,
    #[serde(default)]
    select_artifact: Option<String>,
    #[serde(default)]
    artifact_version: Option<u32>,
    #[serde(default)]
    artifact_session: Option<String>,
}
pub struct OpenThreadUpdate;

const LOOSE_UPDATE_SHAPE_ERROR: &str = concat!(
    "loose.update accepts exactly one operation per call. Working done call: ",
    "loose.update {\"id\":\"thread-id\",\"version\":3,\"state\":\"done\",\"reason\":\"outcome evidence\"}. ",
    "Other single operations are check_in, task_id, title/detail, owner, or select_artifact with artifact_version. ",
    "state=done requires a non-empty reason. Check events must be settled separately with ",
    "event.ack {\"ids\":\"check-event-id\"} or event.noop {\"ids\":\"check-event-id\"}; do not pass re= on loose tools."
);

#[async_trait]
impl Tool for OpenThreadUpdate {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "loose_update".into(),
            description: "Use current version. Done needs outcome evidence. Bind the exact file version, then share it.".into(),
            input_schema: schema(
                json!({"id":{"type":"string"},"version":{"type":"integer"},"request_key":{"type":"string"},"state":{"type":"string","enum":["done"]},"check_in":{"type":"string","description":"Future RFC3339 snooze (max two)."},"task_id":{"type":"string"},"fulfills":{"type":"boolean","description":"True only if task done fulfills the thread. Otherwise review on task end."},"select_artifact":{"type":"string","description":"Artifact ID to bind."},"artifact_version":{"type":"integer","minimum":1},"artifact_session":{"type":"string","description":"Worker artifact session."},"title":{"type":"string"},"detail":{"type":"string"},"reason":{"type":"string"},"owner":{"type":"string","description":"New desk for open, checkable item with valid origin."}}),
                &["id", "version"],
            ),
        }
    }
    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        let a: OpenThreadUpdateArgs = serde_json::from_value(args)?;
        if let Some(state) = a.state.as_deref()
            && state != "done"
        {
            return Ok(ToolResult::error(
                "agents can only mark an Open Thread done; open, asked, tasked, dropped and dormant transitions are reserved for the system or user",
            ));
        }
        let Some(owner) = ctx.agent_id() else {
            return Ok(ToolResult::error(
                "Open Threads require an owning agent desk",
            ));
        };
        if ctx.lane_origin().is_some() {
            return Ok(ToolResult::error("lanes cannot manage Open Threads"));
        }
        let key = a
            .request_key
            .clone()
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        if let Some(task_id) = a.task_id.as_deref() {
            let store = ctx.store().map_err(|e| ToolError::msg(e.to_string()))?;
            let task = store
                .get_task(task_id)
                .map_err(|e| ToolError::msg(e.to_string()))?;
            let Some(task) = task else {
                return Ok(ToolResult::error("task not found"));
            };
            let member = store
                .list_task_agents(task_id)
                .map_err(|e| ToolError::msg(e.to_string()))?
                .iter()
                .any(|m| m.agent_id == owner && m.removed_at.is_none());
            let owns_session = ctx
                .durable_session_id()
                .is_some_and(|s| s == task.session_id);
            if task.created_by_id != owner && !member && !owns_session && !ctx.is_lead() {
                return Ok(ToolResult::error("task is not accessible to this owner"));
            }
        }
        let operations = [
            a.state.is_some(),
            a.check_in.is_some(),
            a.task_id.is_some(),
            a.title.is_some() || a.detail.is_some(),
            a.owner.is_some(),
            a.select_artifact.is_some(),
        ]
        .into_iter()
        .filter(|v| *v)
        .count();
        if operations != 1
            || (a.state.is_some() && a.reason.as_deref().is_none_or(|r| r.trim().is_empty()))
        {
            return Ok(ToolResult::error(LOOSE_UPDATE_SHAPE_ERROR));
        }
        if a.fulfills.is_some() && a.task_id.is_none() {
            return Ok(ToolResult::error("fulfills requires task_id"));
        }
        if a.select_artifact.is_none()
            && (a.artifact_version.is_some() || a.artifact_session.is_some())
        {
            return Ok(ToolResult::error(
                "artifact_version and artifact_session require select_artifact",
            ));
        }
        let output = if let Some(id) = a.select_artifact.as_deref() {
            desk_agent(ctx)?;
            let own = ctx
                .durable_session_id()
                .ok_or_else(|| ToolError::msg("a desk session is required"))?;
            let session = artifact_source(ctx, own, a.artifact_session.as_deref())?;
            let version = a.artifact_version.filter(|n| *n > 0).ok_or_else(|| {
                ToolError::msg("select_artifact requires its positive artifact_version")
            })?;
            if !crate::artifacts::get(&session, id)
                .is_some_and(|a| a.versions.iter().any(|v| v.n == version))
            {
                return Err(ToolError::msg(
                    "selected artifact version not found in this session",
                ));
            }
            Some(json!({"session":session, "id":id, "version":version}))
        } else {
            None
        };
        match ctx.store().and_then(|s| {
            if let Some(selected) = &output {
                return s.edit_open_thread_with_output(
                    &a.id,
                    owner,
                    a.version,
                    None,
                    None,
                    Some(selected),
                    &key,
                    &chrono::Utc::now().to_rfc3339(),
                );
            }
            if let Some(dest) = a.owner.as_deref() {
                return s
                    .pass_open_thread_owner(
                        &a.id,
                        owner,
                        dest,
                        a.version,
                        &key,
                        &chrono::Utc::now().to_rfc3339(),
                    )
                    .map_err(|e| e);
            }
            if a.title.is_some() || a.detail.is_some() {
                return s.edit_open_thread(
                    &a.id,
                    owner,
                    a.version,
                    a.title.as_deref(),
                    a.detail.as_deref(),
                    &key,
                    &chrono::Utc::now().to_rfc3339(),
                );
            }
            if let Some(task) = a.task_id.as_deref() {
                return s
                    .link_open_thread_task(
                        &a.id,
                        owner,
                        a.version,
                        task,
                        a.fulfills.unwrap_or(false),
                        &chrono::Utc::now().to_rfc3339(),
                    )
                    .map_err(|e| e);
            }
            if let Some(check_in) = a.check_in.as_deref() {
                return s
                    .snooze_open_thread(
                        &a.id,
                        owner,
                        a.version,
                        check_in,
                        &chrono::Utc::now().to_rfc3339(),
                    )
                    .map_err(|e| e);
            }
            s.update_open_thread(
                &a.id,
                owner,
                a.version,
                a.state.as_deref(),
                a.check_in.as_deref(),
                a.task_id.as_deref(),
                a.reason.as_deref(),
                owner,
                &key,
                &chrono::Utc::now().to_rfc3339(),
            )
        }) {
            Ok(Some(item)) => {
                item.emit_update();
                Ok(ToolResult::success(json!(item)))
            }
            Ok(None) => Ok(actionable_result(
                ActionableError::new(
                    "loose_thread_not_found_or_stale",
                    "Open Thread not found, not owned, or stale version",
                )
                .field("version")
                .retryable(false)
                .allowed_next_actions(vec![crate::actionable::next_action(
                    "loose.list",
                    json!({"detail":"compact"}),
                    "read the current row and version before retrying the mutation",
                )])
                .correlation_id(crate::actionable::new_correlation_id())
                .details(json!({"id": a.id, "expected_version": a.version})),
            )),
            Err(error) => Ok(actionable_result(crate::actionable::store_error(
                error,
                "loose.update",
                Some(json!({"id": a.id, "expected_version": a.version})),
            ))),
        }
    }
}

fn schema(properties: Value, required: &[&str]) -> Value {
    json!({"type":"object","properties":properties,"required":required,"additionalProperties":false})
}

/// Tools every coordination-aware session (Lead and workers) can use
/// to discover peers and post to the board.
pub fn add_coordination_tools(registry: &mut ToolRegistry) {
    registry.insert(OpenThreadTrack);
    registry.insert(OpenThreadList);
    registry.insert(OpenThreadUpdate);
    registry.insert(ListCoordinationAgents);
    registry.insert(PostCoordinationMessage);
    registry.insert(ReadCoordinationThread);
    // Direct peer conversation: the human and any agent can address one named
    // agent, and every agent can always reach Lead.
    registry.insert(SendAgentMessage);
    registry.insert(ReadAgentThread);
    registry.insert(ReadAgentInbox);
    // Per-agent coordination memory: recall before acting, and record what is
    // worth keeping.
    registry.insert(ReadCoordinationBoard);
    registry.insert(RecordCoordinationNote);
    // Task-based coordination and session lease handoff
    registry.insert(MessageLead);
    registry.insert(PostTaskCoordination);
    registry.insert(PassTurn);
    registry.insert(InspectTask);
    registry.insert(ClaimAndDispatchTask);
    registry.insert(crate::agent_wakes::WakeScheduleTool);
    registry.insert(crate::agent_context::ContextLimitTool);
    registry.insert(crate::code_mode::mode::ToolModeTool);
    registry.insert(crate::mission_tools::ReachPolicyTool);
    registry.insert(ShareArtifactTool);
    registry.insert(UploadFileTool);
    registry.insert(GroupThread);
    registry.insert(UnsendMessage);
    // One chat surface over every thread kind: list them, read any, post to any.
    registry.insert(Chats);
    registry.insert(ReadChat);
}

/// Open the store the daemon owns: the path bound to this session when present,
/// otherwise the canonical general-purpose store.
/// The shared store. A fresh one migrates on opening, which fails when calls arrive together.
fn db(ctx: &ToolContext) -> Result<Store, ToolError> {
    ctx.store()
        .map_err(|e| crate::actionable::store_tool_error(e, "open store", None))
}

/// The board identity of the current session. The model never supplies this: a
/// session posts as itself, so it cannot impersonate another agent.
///
/// The kind separates the two cases that used to be conflated: an agent working
/// the session posts as `agent`, a plain session posts as `session`. Both are
/// addressable, but only the former is an identity the directory knows.
fn actor(ctx: &ToolContext) -> Result<(&'static str, String), ToolError> {
    // A lane speaks as the agent it was given, else as whoever its parent
    // session speaks for.
    if ctx.lane_origin().is_some()
        && let Some(agent_id) = ctx.agent_id()
    {
        return Ok(("agent", agent_id.to_string()));
    }
    let session = ctx
        .durable_session_id()
        .or(ctx.lane_origin().map(|(session, _)| session));
    if let Some(member) =
        session.and_then(|session| db(ctx).ok()?.member_by_session(session).ok().flatten())
    {
        return Ok(("agent", member.agent_id));
    }
    // The lease holder on work dispatched here comes first: a lease can move an
    // agent into a session that belongs to someone else, or to no one.
    if let Some(agent_id) = session.and_then(|session| lease_holder(ctx, session)) {
        return Ok(("agent", agent_id));
    }
    if let Some(agent_id) = ctx.agent_id() {
        return Ok(("agent", agent_id.to_string()));
    }
    if let Some(session_id) = session {
        return Ok(("session", session_id.to_string()));
    }
    Err(ToolError::msg(
        "posting to the coordination board requires a session identity",
    ))
}

/// Refuse a board thread this session has no place in. Allowed: the shared
/// room, a room it is a member of, the room of a task dispatched to this
/// session, and every room for Lead, which coordinates them all.
/// On a direct thread the participant PAIR (kind and id) must match, so either
/// end of the conversation — agent or human — reads it and nobody else does.
fn require_thread_access(
    db: &Store,
    ctx: &ToolContext,
    actor: (&str, &str),
    thread_id: &str,
) -> Result<(), ToolError> {
    let (actor_kind, actor_id) = actor;
    if thread_id == crate::serve::COORDINATION_THREAD {
        return Ok(());
    }
    let lookup = |error: StoreError| {
        ToolError::actionable(crate::actionable::store_error(
            error,
            "thread access lookup",
            Some(json!({"thread_id": thread_id})),
        ))
    };
    if !db.thread_exists(thread_id).map_err(lookup)? {
        return Err(crate::actionable::invalid_input(
            "coordination_thread_not_found",
            format!("no thread `{thread_id}`"),
            "thread_id",
            vec![crate::actionable::next_action(
                "read.chats",
                json!({}),
                "find a thread visible to this actor",
            )],
        ));
    }
    if actor_id == crate::lead::SESSION_ID
        || db
            .list_thread_participants(thread_id)
            .map_err(lookup)?
            .iter()
            .any(|(member, kind)| member.as_str() == actor_id && kind.as_str() == actor_kind)
    {
        return Ok(());
    }
    let own_task = db
        .get_task_by_thread(thread_id)
        .map_err(lookup)?
        .is_some_and(|task| Some(task.session_id.as_str()) == ctx.durable_session_id());
    if own_task {
        return Ok(());
    }
    Err(ToolError::actionable(
        ActionableError::new(
            "coordination_thread_access_denied",
            format!("this session is not a member of `{thread_id}`"),
        )
        .field("thread_id")
        .retryable(false)
        .allowed_next_actions(vec![crate::actionable::next_action(
            "read.chats",
            json!({}),
            "use a visible thread or message the thread owner instead of retrying this id",
        )])
        .correlation_id(crate::actionable::new_correlation_id())
        .details(json!({"thread_id": thread_id, "actor": format!("{actor_kind}:{actor_id}")})),
    ))
}

/// The specialized agent holding the lease on a task this session is running.
/// The default worker is not one: it has no identity beyond the session's own.
pub(crate) fn speaks_as(ctx: &ToolContext) -> Option<(&'static str, String)> {
    actor(ctx).ok()
}

/// The task in progress in a session, if any: its id and title.
pub(crate) fn session_task(ctx: &ToolContext, session_id: &str) -> Option<(String, String)> {
    let db = db(ctx).ok()?;
    db.tasks_worked_in(
        session_id,
        Some(&crate::coordination::TaskStatus::InProgress),
    )
    .ok()?
    .into_iter()
    .find(|task| task.reporting_session.as_deref() == Some(session_id))
    .map(|task| (task.id, task.title))
}

pub(crate) fn task_awareness(ctx: &ToolContext) -> String {
    use crate::coordination::TaskStatus;
    if ctx.agent_id() == Some(crate::lead::SESSION_ID) {
        return String::new();
    }
    let path = ctx
        .store_path()
        .unwrap_or_else(crate::store::default_db_path);
    let Ok(db) = Store::open_cached(path) else {
        return String::new();
    };
    let session = ctx
        .durable_session_id()
        .or(ctx.lane_origin().map(|(session, _)| session));
    let label = |status: &TaskStatus| status.as_str().replace('_', " ");
    let mut out: Vec<String> = Vec::new();
    if let (Some(agent), Some(session)) = (ctx.agent_id(), session)
        && crate::session::is_inbox_session_id(session)
    {
        let state = crate::progress::desk_state_render(&db, agent);
        if !state.is_empty() {
            out.push(state);
        }
        let digest = crate::progress::inbox_digest(&db, agent);
        if !digest.is_empty() {
            out.push(digest);
        }
    }

    let current: Vec<crate::coordination::Task> = session
        .and_then(|session| db.tasks_worked_in(session, None).ok())
        .unwrap_or_default()
        .into_iter()
        .filter(|task| !task.status.is_terminal() && task.status != TaskStatus::Todo)
        .collect();
    let mut agent = ctx.agent_id().map(str::to_string);
    for task in &current {
        let roster: Vec<_> = db
            .list_task_agents(&task.id)
            .unwrap_or_default()
            .into_iter()
            .filter(|m| m.removed_at.is_none())
            .collect();
        if agent.is_none() {
            agent = roster
                .iter()
                .find(|m| m.status == "active")
                .map(|m| m.agent_id.clone());
        }
        let mut text = format!(
            "Task you're on: \"{}\" (task {}, {}), from {}.\n{}",
            sanitize_line(&task.title),
            task.id,
            label(&task.status),
            task.created_by_id,
            crate::task_state_tools::ledger_block(&db, task, false)
        );
        if !roster.is_empty() {
            let team: Vec<String> = roster
                .iter()
                .map(|m| {
                    if m.status == "active" {
                        format!("{} ({}, holds the turn)", m.agent_id, m.role)
                    } else {
                        format!("{} ({})", m.agent_id, m.role)
                    }
                })
                .collect();
            text.push_str(&format!("\nTeam: {}", team.join("; ")));
        }
        if let Some(me) = session
            .and_then(|s| {
                roster
                    .iter()
                    .find(|m| m.work_session_id.as_deref() == Some(s))
            })
            .filter(|m| m.status != "active")
        {
            let holder = roster
                .iter()
                .find(|m| m.status == "active")
                .map_or("nobody", |m| m.agent_id.as_str());
            text.push_str(&format!(
                "\nYou are seated here as {} and {holder} holds the turn: read anything and talk in the room, but only the holder changes files.",
                me.agent_id
            ));
        }
        let waits: Vec<String> = db
            .task_links(&task.id)
            .unwrap_or_default()
            .into_iter()
            .filter(|l| {
                l.kind == crate::coordination::TaskLinkKind::Blocks && l.to_task_id == task.id
            })
            .filter_map(|l| db.get_task(&l.from_task_id).ok().flatten())
            .filter(|t| !t.status.is_terminal())
            .map(|t| {
                format!(
                    "\"{}\" (task {}, {})",
                    sanitize_line(&t.title),
                    t.id,
                    label(&t.status)
                )
            })
            .collect();
        if !waits.is_empty() {
            text.push_str(&format!("\nWaiting on: {}", waits.join("; ")));
        }
        out.push(text);
    }
    if !current.is_empty() {
        out.push(
            "Use message.task when someone on the task needs to act or know; routine progress stays on the board. Report with task.report when done.".to_string(),
        );
    }

    if let Some(agent) = agent.as_deref() {
        let others: Vec<String> = db
            .list_tasks_page(
                &crate::coordination::TaskFilter {
                    status: None,
                    agent_id: Some(agent),
                },
                None,
                50,
            )
            .unwrap_or_default()
            .into_iter()
            .filter(|t| !t.status.is_terminal() && !current.iter().any(|c| c.id == t.id))
            .take(8)
            .map(|t| {
                let place = if t.session_id.is_empty() {
                    "not dispatched yet".to_string()
                } else {
                    format!("session {}", t.session_id)
                };
                format!(
                    "- \"{}\" (task {}, {}, {place})",
                    sanitize_line(&t.title),
                    t.id,
                    label(&t.status)
                )
            })
            .collect();
        if !others.is_empty() {
            out.push(format!(
                "Your other open tasks as {agent} (task.inspect for detail; message.send to task:<id> reaches the session doing it):\n{}",
                others.join("\n")
            ));
        }
    }
    out.join("\n")
}

/// Escapes inside backtick code spans are content, and a body that already has real newlines is left unchanged.
pub(crate) fn check_body_newlines(body: &str) -> Result<(), ToolError> {
    if body.contains('\n') {
        return Ok(());
    }
    let prose: String = body.split('`').step_by(2).collect::<Vec<_>>().join(" ");
    if prose.contains("\\n") || prose.contains("\\r") {
        return Err(ToolError::msg(
            "body contains literal `\\n` escapes and no real newlines, so it would render as one line with visible backslashes; resend it with real line breaks (a heredoc or printf in the shell, or literal newlines in the JSON string), or wrap a literal escape in a code span",
        ));
    }
    Ok(())
}

fn sanitize_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn lease_holder(ctx: &ToolContext, session_id: &str) -> Option<String> {
    let db = db(ctx).ok()?;
    let tasks = db
        .list_tasks(
            Some(session_id),
            Some(&crate::coordination::TaskStatus::InProgress),
        )
        .ok()?;
    tasks
        .iter()
        .filter(|task| task.reporting_session.as_deref() == Some(session_id))
        .find_map(|task| {
            db.list_task_agents(&task.id)
                .ok()?
                .into_iter()
                .find(|m| m.status == "active" && m.removed_at.is_none())
                .map(|m| m.agent_id)
                .filter(|agent| agent != crate::coordination::SNIPPET_AGENT_ID)
        })
}

pub struct ListCoordinationAgents;
#[async_trait]
impl Tool for ListCoordinationAgents {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "list_coordination_agents".into(),
            description: "The agent directory: every agent's id, status, capabilities, the inference profile it works on (when it has one) and a one-line summary of what it is for. Only active agents take new work.".into(),
            input_schema: schema(json!({}), &[]),
        }
    }
    async fn execute(&self, ctx: &ToolContext, _: Value) -> Result<ToolResult, ToolError> {
        let agents = db(ctx)?
            .list_agents()
            .map_err(|e| ToolError::msg(format!("list agents: {e}")))?;
        let root = crate::coordination::agents_root(
            &ctx.lead_root()
                .unwrap_or_else(|| crate::config::snippet_home().join("lead")),
        );
        let mut profiles = db(ctx)?.agent_profiles().unwrap_or_default();
        if let Ok(config) =
            crate::config::SnippetConfig::load(crate::config::default_config_path()).await
        {
            let known = config.profile_names();
            profiles.retain(|_, name| known.contains(name));
        }
        let agents: Vec<Value> = agents
            .into_iter()
            .map(|agent| {
                let summary = crate::coordination::AgentHome::new(root.clone(), &agent.id)
                    .ok()
                    .and_then(|home| home.read_identity().ok())
                    .map(|text| identity_summary(&text))
                    .unwrap_or_default();
                let mut row = serde_json::to_value(&agent).unwrap_or(Value::Null);
                if !summary.is_empty() {
                    row["summary"] = json!(summary);
                }
                if let Some(profile) = profiles.get(&agent.id) {
                    row["profile"] = json!(profile);
                }
                row
            })
            .collect();
        Ok(ToolResult::success(json!({"agents": agents})))
    }
}

/// What an agent-managed session, or a lane of one, says to the user goes to
/// its desk. `None` when the caller speaks to the user itself.
/// The words to save and the items an agent wrote as `<meta>` tags beside them.
fn split_items(body: &str) -> Result<(String, Vec<crate::items::Input>), ToolError> {
    let (words, items) = crate::items::parse_tags(body).map_err(refused_items)?;
    let words = words.trim();
    if words.is_empty() && items.is_empty() {
        return Err(ToolError::msg("body must not be empty"));
    }
    Ok((words.to_string(), items))
}

const TIP: &str = "This chat's tip, from reading it or from your last receipt. With a tip and no body, your returned draft is sent.";

/// The chat this reply has to be caught up with.
fn tip_gate(
    db: &Store,
    ctx: &ToolContext,
    me: &str,
    thread: &str,
    tip: Option<&str>,
) -> Option<crate::coordination::catch_up::Gate> {
    Some(crate::coordination::catch_up::Gate {
        session: reading_session(ctx)?,
        me: me.to_string(),
        thread: thread.to_string(),
        tip: tip.map(str::to_string),
        // A desk at its turn cap has no calls left to read with.
        hold: !ctx
            .agent_id()
            .is_some_and(|agent| db.desk_cap_pressure(agent).unwrap_or(false)),
        reply: None,
        missed: None,
        next_tip: None,
    })
}

fn reading_session(ctx: &ToolContext) -> Option<String> {
    ctx.durable_session_id()
        .or(ctx.lane_origin().map(|(session, _)| session))
        .map(str::to_string)
}

fn add_tip(out: &mut Value, gate: Option<crate::coordination::catch_up::Gate>) {
    let Some(gate) = gate else { return };
    if let Some(tip) = gate.next_tip {
        out["tip"] = json!(tip);
    }
    if let Some(missed) = gate.missed {
        out["said_meanwhile"] = json!(missed);
    }
}

fn refused(error: StoreError, what: &str) -> ToolError {
    crate::actionable::store_tool_error(error, what, None)
}

/// Send the draft that came back in this chat.
fn send_kept(db: &Store, gate: Option<crate::coordination::catch_up::Gate>) -> Result<ToolResult, ToolError> {
    let mut gate = gate.ok_or_else(|| ToolError::msg("`body` is required"))?;
    let event = db
        .send_kept_draft(&mut gate)
        .map_err(|e| refused(e, "send your draft"))?;
    let mut out = ToolResult::success(json!(event));
    note_closed_request(db, &event, &mut out.value["data"]);
    add_tip(&mut out.value, Some(gate));
    Ok(out)
}

/// What a read with no range shows, or None when the caller named one.
fn since_last_look(
    db: &Store,
    ctx: &ToolContext,
    thread: &str,
    after: Option<u64>,
    limit: Option<u64>,
) -> Option<Vec<CoordinationEvent>> {
    if after.is_some() || limit.is_some() {
        return None;
    }
    db.chat_since_last_look(&reading_session(ctx)?, thread)
        .inspect_err(|error| eprintln!("[catch up] read {thread}: {error}"))
        .ok()
}

/// A read that reached the newest message earns the chat's tip.
fn read_tip(db: &Store, ctx: &ToolContext, thread: &str, through: u64, out: &mut Value) {
    let Some(session) = reading_session(ctx) else {
        return;
    };
    match db.chat_tip(&session, thread, through) {
        Ok(Some(tip)) => out["tip"] = json!(tip),
        Ok(None) => {}
        Err(error) => eprintln!("[catch up] tip of {thread}: {error}"),
    }
}

/// Hand a message the user will read back once when its words show codes.
fn check_words(
    db: &Store,
    writer: &str,
    chat: &str,
    answering: Option<&CoordinationEvent>,
    body: &str,
    choices: &[String],
) -> Result<(), ToolError> {
    let words = |event: &CoordinationEvent| {
        event.payload["body"]
            .as_str()
            .filter(|_| event.actor_kind == "human")
            .map(str::to_string)
    };
    let asked = answering.and_then(words).or_else(|| {
        let recent = db.recent_events_for_thread(chat, 20).ok()?;
        recent.iter().rev().find_map(words)
    });
    let said = [&[body.to_string()], choices].concat().join("\n");
    crate::plain_words::check(db, writer, chat, &said, asked.as_deref().unwrap_or_default())
        .map_err(ToolError::msg)
}

/// Tell the sender which file request its message closed.
fn note_closed_request(db: &Store, sent: &CoordinationEvent, out: &mut Value) {
    if sent.payload["meta"].is_array()
        && let Some(request) = db.request_closed_by(&sent.event_id)
    {
        out["request_closed"] = json!(request);
    }
}

fn refused_items(refusal: crate::items::Refusal) -> ToolError {
    ToolError::msg(format!("{refusal}. Nothing was sent."))
}

/// The names a caller sends items as. A session can hold what its agent cannot read elsewhere.
fn item_sender(ctx: &ToolContext) -> Vec<(String, String)> {
    let named = |kind: &str, id: String| (kind.to_string(), id);
    let session = ctx
        .durable_session_id()
        .or(ctx.lane_origin().map(|(session, _)| session));
    speaks_as(ctx)
        .map(|(kind, id)| named(kind, id))
        .into_iter()
        .chain(session.map(|id| named("session", id.to_string())))
        .collect()
}

/// Pin an agent's items, checking that it can read each source itself.
async fn pin_items(
    db: &Store,
    ctx: &ToolContext,
    body: String,
    items: Vec<crate::items::Input>,
) -> Result<(String, Option<Value>), ToolError> {
    if items.is_empty() {
        return Ok((body, None));
    }
    let (db, sender) = (db.clone(), item_sender(ctx));
    tokio::task::spawn_blocking(move || crate::items::prepare(&db, &sender, &body, &items))
        .await
        .map_err(|e| ToolError::msg(format!("save items: {e}")))?
        .map(|(body, meta)| (body, Some(meta)))
        .map_err(refused_items)
}

pub(crate) async fn tell_desk_instead(
    db: &Store,
    ctx: &ToolContext,
    kind: &str,
    body: &str,
    items: &[crate::items::Input],
    request: Option<&(String, String)>,
) -> Result<Option<ToolResult>, ToolError> {
    let Some(session) = ctx
        .durable_session_id()
        .or(ctx.lane_origin().map(|(session, _)| session))
        .filter(|id| crate::coordination::origin::managing_desk(db, id).is_some())
    else {
        return Ok(None);
    };
    let (body, meta) = pin_items(db, ctx, body.to_string(), items.to_vec()).await?;
    let mut extra = serde_json::Map::new();
    extra.insert("kind".into(), json!(kind));
    extra.insert("for_user".into(), json!(true));
    if let Some(meta) = meta {
        extra.insert("meta".into(), meta);
    }
    let key = match request {
        Some((key, print)) => {
            extra.insert("request_fingerprint".into(), json!(print));
            key.clone()
        }
        None => Uuid::new_v4().to_string(),
    };
    let saved = crate::coordination::origin::tell_managing_desk(db, session, &key, &body, extra)
        .ok_or_else(|| ToolError::msg("could not reach your desk"))?;
    same_request(&saved, request)?;
    Ok(Some(told_desk()))
}

fn told_desk() -> ToolResult {
    ToolResult::success(json!({
        "to": "desk",
        "note": "your desk decides what reaches the user",
    }))
}

/// One caller at a time per key. The store saves one event per key and thread, but routing and
/// seating happen before that save, so two calls at once could each do them.
async fn hold_request(
    ctx: &ToolContext,
    scope: &str,
    request: Option<&(String, String)>,
) -> Option<tokio::sync::OwnedMutexGuard<()>> {
    type Turns = std::collections::HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>;
    static TURNS: std::sync::LazyLock<std::sync::Mutex<Turns>> =
        std::sync::LazyLock::new(Default::default);
    let (key, _) = request?;
    let sender = speaks_as(ctx).map(|(_, id)| id).unwrap_or_default();
    let turn = {
        let mut turns = TURNS.lock().unwrap_or_else(|e| e.into_inner());
        turns.retain(|_, turn| turn.strong_count() > 0);
        let slot = turns.entry(format!("{sender}|{scope}|{key}")).or_default();
        slot.upgrade().unwrap_or_else(|| {
            let turn = std::sync::Arc::default();
            *slot = std::sync::Arc::downgrade(&turn);
            turn
        })
    };
    Some(turn.lock_owned().await)
}

/// Refuse a key that already sent something else. `request` is the stored key and fingerprint.
fn same_request(
    saved: &CoordinationEvent,
    request: Option<&(String, String)>,
) -> Result<(), ToolError> {
    match request {
        Some((_, print)) if saved.payload["request_fingerprint"] != json!(print) => {
            Err(ToolError::msg(
                "idempotency_conflict: this key already sent a different message. Nothing was sent.",
            ))
        }
        _ => Ok(()),
    }
}

pub(crate) fn identity_summary(identity: &str) -> String {
    let para = identity
        .split("\n\n")
        .map(str::trim)
        .find(|p| !p.is_empty() && !p.starts_with('#'))
        .unwrap_or("");
    let line = para.split_whitespace().collect::<Vec<_>>().join(" ");
    if line.chars().count() > 240 {
        format!("{}…", line.chars().take(239).collect::<String>())
    } else {
        line
    }
}

#[derive(Deserialize)]
struct PostArgs {
    thread_id: String,
    body: String,
    #[serde(default)]
    idempotency_key: Option<String>,
}

pub struct PostCoordinationMessage;
#[async_trait]
impl Tool for PostCoordinationMessage {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "post_coordination_message".into(),
            description: "Post a message or update to a coordination board thread. This talks to other permitted agents directly; it does not transfer ownership or acquire a session lease. The post is attributed to this session automatically.".into(),
            input_schema: schema(
                json!({
                    "thread_id":{"type":"string"},
                    "body":{"type":"string","description":POST_BODY},
                    "idempotency_key":{"type":"string"}
                }),
                &["thread_id", "body"],
            ),
        }
    }
    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: PostArgs =
            serde_json::from_value(arguments).map_err(|e| ToolError::msg(e.to_string()))?;
        if args.thread_id.trim().is_empty() {
            return Err(ToolError::msg("thread_id must not be empty"));
        }
        let (body, items) = split_items(&args.body)?;
        check_body_newlines(&body)?;
        let (actor_kind, actor_id) = actor(ctx)?;
        let db = db(ctx)?;
        require_thread_access(&db, ctx, (actor_kind, actor_id.as_str()), &args.thread_id)?;
        let (body, meta) = pin_items(&db, ctx, body, items).await?;
        let mut payload = json!({"body": body});
        if let Some(meta) = meta {
            payload["meta"] = meta;
        }
        let key = args
            .idempotency_key
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let event = CoordinationEvent {
            event_id: Uuid::new_v4().to_string(),
            thread_id: args.thread_id.clone(),
            partition_key: format!("thread:{}", args.thread_id),
            sequence: 0,
            event_type: "message.posted".into(),
            actor_kind: actor_kind.to_string(),
            actor_id,
            payload_version: 1,
            payload: stamp_origin(ctx, payload),
            causation_id: None,
            correlation_id: None,
            idempotency_key: key,
            created_at: chrono::Utc::now().to_rfc3339(),
        };
        let saved = db
            .append_event(&event)
            .map_err(|e| ToolError::msg(format!("post message: {e}")))?;
        crate::session::emit_device_event(json!({
            "kind": "coordination_event",
            "event": saved.clone(),
        }));
        crate::serve::queue_coordination_wake(&db, saved.clone());
        Ok(ToolResult::success(json!({"event": saved})))
    }
}

/// Default slice of room history handed over when a participant is woken. Small
/// enough to keep the wake cheap, large enough to hold the current exchange.
pub const BOARD_HISTORY_ON_WAKE: u32 = 10;

#[derive(Deserialize)]
struct ReadThreadArgs {
    #[serde(default)]
    thread_id: Option<String>,
    /// Page forward from just after this sequence. Omit to get the most recent
    /// messages instead (the usual first call).
    #[serde(default)]
    after_sequence: Option<u64>,
    #[serde(default)]
    limit: Option<u32>,
    #[serde(default)]
    detail: Option<String>,
}

/// One board message, flattened for the model: who said what, when.
fn flatten_event_detail(event: &CoordinationEvent, detail: ReadDetail) -> Value {
    let out = flatten_event(event);
    if detail != ReadDetail::Compact {
        return out;
    }
    let mut out = out;
    if let Some(body) = out.get("body").and_then(Value::as_str).map(str::to_string) {
        let (body, clipped) = clip_chars(&body, 800);
        if let Some(object) = out.as_object_mut() {
            object.insert("body".into(), json!(body));
            if clipped {
                object.insert("body_clipped".into(), json!(true));
            }
        }
    }
    out
}

/// Agents see a ping of the user as the argument that asks for one, not as a name to type.
fn show_needs_user(event: &mut Value) {
    let Some(payload) = event.get_mut("payload").and_then(Value::as_object_mut) else {
        return;
    };
    let Some(mentions) = payload.get_mut("mentions").and_then(Value::as_array_mut) else {
        return;
    };
    let named = mentions.len();
    mentions.retain(|m| m != "human");
    if mentions.len() < named {
        payload.insert("needs_user".into(), json!(true));
    }
}

fn raw_event_detail(event: &CoordinationEvent, detail: ReadDetail) -> Value {
    let mut out = json!(event);
    show_needs_user(&mut out);
    if detail != ReadDetail::Compact {
        return out;
    }
    if let Some(body) = out
        .pointer("/payload/body")
        .and_then(Value::as_str)
        .map(str::to_string)
    {
        let (body, clipped) = clip_chars(&body, 800);
        if let Some(payload) = out.get_mut("payload").and_then(Value::as_object_mut) {
            payload.insert("body".into(), json!(body));
            if clipped {
                payload.insert("body_clipped".into(), json!(true));
            }
        }
    }
    out
}

fn flatten_event(event: &CoordinationEvent) -> Value {
    let mut out = json!({
        "event_id": event.event_id,
        "sequence": event.sequence,
        "from": event.actor_id,
        "kind": event.actor_kind,
        "at": event.created_at,
        "body": crate::attachments::model_audio(event.payload.get("body").and_then(|v| v.as_str()).unwrap_or_default()),
    });
    if let Some(reply_to) = event.payload.get("reply_to").and_then(|v| v.as_str()) {
        out["reply_to"] = json!(reply_to);
    }
    if let Some(reaction) = event.payload.get("reaction").and_then(|v| v.as_str()) {
        out["reaction"] = json!(reaction);
        if crate::coordination::direct::is_removed_reaction(&event.payload) {
            out["removed"] = json!(true);
        }
    }
    if let Some(forwarded) = event.payload.get("forwarded_from") {
        out["forwarded_from"] = forwarded.clone();
    }
    if let Some(items) = crate::items::summary(event) {
        out["items"] = json!(items);
    }
    out
}

pub struct ReadCoordinationThread;
#[async_trait]
impl Tool for ReadCoordinationThread {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "read_coordination_thread".into(),
            description: "Read the coordination room's messages, oldest first. Call with no arguments for the most recent messages; pass after_sequence to page further back (use the returned oldest_sequence) or forward. The wake message already includes the recent history. For direct, group and task threads addressed by peer or id, use read_chat.".into(),
            input_schema: schema(
                json!({
                    "thread_id":{"type":"string","description":"defaults to the shared room"},
                    "after_sequence":{"type":"integer","minimum":0,"description":"omit for the most recent messages"},
                    "limit":{"type":"integer","minimum":1,"maximum":100},
                    "detail":{"type":"string","enum":["summary","compact","full","all"],"description":"summary clips bodies; all preserves legacy messages"}
                }),
                &[],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: ReadThreadArgs =
            serde_json::from_value(arguments).map_err(|e| ToolError::msg(e.to_string()))?;
        let thread_id = args
            .thread_id
            .filter(|t| !t.trim().is_empty())
            .unwrap_or_else(|| crate::serve::COORDINATION_THREAD.to_string());
        let limit = args.limit.unwrap_or(20).clamp(1, 100);
        let detail = read_detail(
            args.detail.as_deref(),
            "read.room",
            json!({"thread_id": thread_id, "detail":"all"}),
        )?;
        let db = db(ctx)?;
        let (actor_kind, actor_id) = actor(ctx)?;
        require_thread_access(&db, ctx, (actor_kind, actor_id.as_str()), &thread_id)?;
        let limit = since_last_look(&db, ctx, &thread_id, args.after_sequence, args.limit.map(u64::from))
            .map_or(limit, |news| (news.len() as u32).max(1));
        let mut page = thread_page(&db, &thread_id, args.after_sequence, limit, false, detail)?;
        let newest = page["newest_sequence"].as_u64().unwrap_or_default();
        read_tip(&db, ctx, &thread_id, newest, &mut page);
        note_opened_page(ctx, &db, &thread_id, &page);
        Ok(ToolResult::success(page))
    }
}

fn note_opened_page(ctx: &ToolContext, db: &Store, thread_id: &str, page: &Value) {
    let posts = page["messages"].as_array().map_or(&[][..], Vec::as_slice);
    note_opened(ctx, db, thread_id, page, posts);
}

/// Only the agent's own desk opens a channel; a failure never fails the read.
fn note_opened(ctx: &ToolContext, db: &Store, thread_id: &str, page: &Value, posts: &[Value]) {
    let (Ok(agent), Some(first), Some(last)) = (
        question_owner(ctx),
        page["oldest_sequence"].as_u64(),
        page["newest_sequence"].as_u64(),
    ) else {
        return;
    };
    if first == 0 {
        return;
    }
    let clipped = posts
        .iter()
        .filter(|p| p["body_clipped"] == true || p["payload"]["body_clipped"] == true)
        .filter_map(|p| p["sequence"].as_u64())
        .collect();
    if let Err(error) = db.note_group_opened(&agent, thread_id, first, last, &clipped) {
        eprintln!("[unread] opened_through for {agent}: {error}");
    }
}

/// One page of a thread's events, flattened for the model — the paging and
/// result shape `read_coordination_thread` and `read_chat` share. `hide_auto`
/// drops the daemon's own acknowledgement events, the rule wake envelopes use.
/// The sequence cursors still cover the raw page, so paging stays honest.
fn thread_page(
    db: &Store,
    thread_id: &str,
    after_sequence: Option<u64>,
    limit: u32,
    hide_auto: bool,
    detail: ReadDetail,
) -> Result<Value, ToolError> {
    // No cursor → the most recent messages. Cursor → the next page forward.
    // `after_sequence: 0` deliberately means "from the beginning".
    let (events, page_forward) = match after_sequence {
        Some(after) => (
            db.events_for_thread(thread_id, after, limit)
                .map_err(|error| {
                    ToolError::actionable(crate::actionable::store_error(
                        error,
                        "thread read",
                        Some(json!({"thread_id": thread_id, "after_sequence": after})),
                    ))
                })?,
            true,
        ),
        None => (
            db.recent_events_for_thread(thread_id, limit)
                .map_err(|error| {
                    ToolError::actionable(crate::actionable::store_error(
                        error,
                        "thread read",
                        Some(json!({"thread_id": thread_id})),
                    ))
                })?,
            false,
        ),
    };

    let oldest = events.first().map(|e| e.sequence).unwrap_or(0);
    let newest = events.last().map(|e| e.sequence).unwrap_or(0);
    // A full page is a hint there may be more; the caller pages with the
    // oldest sequence to go back, or the newest to move forward.
    let full_page = events.len() as u32 >= limit;
    let messages: Vec<Value> = events
        .iter()
        .filter(|event| !hide_auto || event.payload.get("auto").is_none())
        .filter(|event| !crate::coordination::unsend::is_unsent(&event.payload))
        .map(|event| flatten_event_detail(event, detail))
        .collect();
    Ok(json!({
        "thread_id": thread_id,
        "messages": messages,
        "oldest_sequence": oldest,
        "newest_sequence": newest,
        "may_have_more": full_page,
        "direction": if page_forward { "forward" } else { "recent" },
        "detail": detail.as_str(),
    }))
}

#[derive(Deserialize)]
struct SendAgentMessageArgs {
    to: String,
    #[serde(default)]
    body: String,
    #[serde(default)]
    idempotency_key: Option<String>,
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    urgency: Option<String>,
    #[serde(default)]
    reply_to: Option<String>,
    #[serde(default)]
    reaction: Option<String>,
    #[serde(default)]
    forward: Option<String>,
    #[serde(default)]
    choices: Option<Vec<String>>,
    #[serde(default)]
    question_task: Option<String>,
    #[serde(default)]
    tip: Option<String>,
}

/// The session id named by the most recent human message in a direct thread.
///
/// Pure selection, split from resolution so the rule is testable on its own: the
/// newest message from the human is the one being answered, so its origin wins.
fn latest_human_origin(events: &[CoordinationEvent]) -> Option<&str> {
    events
        .iter()
        .rev()
        .find(|event| event.actor_kind == "human" && event.payload.get("reaction").is_none())
        .and_then(|event| event.payload.get("origin_session"))
        .and_then(|value| value.as_str())
        .map(str::trim)
        .filter(|session| !session.is_empty())
}

/// The session an agent's reply to `human` should actually land in.
///
/// An agent answers where it was asked. When the last message it received from
/// the human came from a session, that session is where the human is reading —
/// so the reply belongs there, not in the human's own thread. The destination is
/// derived from the thread rather than taken from the model's argument, because a
/// model that names the wrong address loses the answer somewhere the asker is not
/// looking.
fn reply_session_for_agent(db: &Store, agent_id: &str, human_id: &str) -> Option<String> {
    let thread = crate::coordination::direct_thread_id(("agent", agent_id), ("human", human_id));
    let events = db.recent_direct_thread_events(&thread, 10).ok()?;
    let origin = latest_human_origin(&events)?;
    // Only redirect to a session the store actually has: a stale origin would
    // create a delivery that can never land — worse than the human thread.
    db.has_conversation(origin)
        .ok()?
        .then(|| origin.to_string())
}

/// Send a direct message to a peer agent by id.
///
/// The recipient is an AGENT ID from the directory, never a raw thread id: the
/// thread is derived from the pair, so two agents exchanging messages cannot
/// each invent a different conversation. The message is written durably and the
/// daemon's delivery loop wakes the recipient — a tool call never delivers
/// inline, or a message sent to a stopped session would be lost.
#[derive(Default)]
pub struct SendAgentMessage;

const CHOICES: &str = "Answer buttons. Each label is two or three plain words that say what happens, like \"Restart now\" or \"Not yet\"; details go in the message.";
pub(crate) const POST_BODY: &str = "Say what it means for them, as you'd say it out loud, answering the latest ask. How you got there goes in a note on its own line: <meta id=how attach>Markdown</meta>. A file: <meta id=f ref=REF attach>, REF from present.upload.";
const FORWARD_MAX_CHARS: usize = 1500;
pub(crate) const REACTION_TARGET: &str =
    "Exact message ID for an answer or reaction, including a reply to its source session.";
pub(crate) const DESK_QUOTE: &str = "exact event id a reaction acknowledges, a question/blocker you are answering, a message you are replying to in its source session, or the user message your desk quotes";
#[async_trait]
impl Tool for SendAgentMessage {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "send_agent_message".into(),
            description: "Reply to a message or contact an agent. For a session-origin message the recipient is its exact `reply_to` value (`session:<id>`); `human` is the user, otherwise an agent id or `task:<id>`. This is conversation only: it cannot create work, transfer ownership or authorise workspace changes (`post_task_coordination` posts task updates). `urgent` interrupts the recipient. reaction acknowledges the message in reply_to without words (check, eyes, thumbs_up, question, thinking); it does not answer a question or authorize action. Set reply_to to the exact question or blocker you answered, or message you are answering at its source session. For other messages, only a desk's reply to `human` quotes it.".into(),
            input_schema: schema(
                json!({
                    "to":{"type":"string","description":"agent id, `task:<id>`, `session:<id>` or `human`"},
                    "body":{"type":"string","description":POST_BODY},
                    "idempotency_key":{"type":"string"},
                    "kind":{"type":"string","enum":["note","question","status","handoff_note","blocker","result","interrupt"],"description":format!("For handoff_note: {}", crate::prompts::HANDOFF_TEXT)},
                    "urgency":{"type":"string","enum":["normal","urgent"],"description":"default normal; `interrupt` is always urgent"},
                    "reply_to":{"type":"string","description":DESK_QUOTE},
                    "tip":{"type":"string","description":TIP},
                    "reaction":{"type":"string","enum":["check","eyes","thumbs_up","question","thinking"]},
                    "forward":{"type":"string","description":"Quote this message ID above the body (1,500 chars; attached items kept)."},
                    "question_task":{"type":"string","description":"Desk question to human only: id of your open task this answer would unblock."},
                    "choices":{"type":"array","items":{"type":"string"},"description":CHOICES}
                }),
                &["to"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: SendAgentMessageArgs =
            serde_json::from_value(arguments).map_err(|e| ToolError::msg(e.to_string()))?;
        let recipient = bare_address(&args.to);
        if recipient.is_empty() {
            return Err(ToolError::msg("to must not be empty"));
        }
        let (reply_to, reaction) = crate::coordination::typed::parse_reply_and_reaction(
            args.reply_to.as_deref(),
            args.reaction.as_deref(),
        )
        .map_err(ToolError::msg)?;
        let forward_id = args
            .forward
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty());
        if let Some(tip) = args.tip.as_deref()
            && args.body.trim().is_empty()
            && reaction.is_none()
            && forward_id.is_none()
        {
            let (kind, id) = actor(ctx)?;
            let peer = match recipient {
                "human" | "local" => ("human", crate::coordination::LOCAL_HUMAN_ID),
                other => match other.strip_prefix("session:") {
                    Some(session) => ("session", session.trim()),
                    None => ("agent", other),
                },
            };
            let thread = crate::coordination::direct_thread_id((kind, &id), peer);
            let db = db(ctx)?;
            return send_kept(&db, tip_gate(&db, ctx, &id, &thread, Some(tip)));
        }
        let (body, items) = if reaction.is_some()
            || (forward_id.is_some() && args.body.trim().is_empty())
        {
            (String::new(), Vec::new())
        } else {
            split_items(&args.body)?
        };
        check_body_newlines(&body)?;
        // `human` (or `local`) addresses the operator who is talking to this
        // agent. `session:<id>` answers a message in the session it was asked
        // from, which is where the asker is reading. Without these an agent could
        // receive a message and have no way to answer where it matters.
        let (requested_kind, requested_id) = match recipient {
            "human" | "local" => ("human", crate::coordination::LOCAL_HUMAN_ID),
            other => match other.strip_prefix("session:") {
                Some(session) if !session.trim().is_empty() => ("session", session.trim()),
                _ => ("agent", other),
            },
        };
        let db = db(ctx)?;
        let request = args
            .idempotency_key
            .as_deref()
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .map(|key| {
                use sha2::{Digest, Sha256};
                let address = if recipient == "local" {
                    "human"
                } else {
                    recipient
                };
                let sent = json!([
                    body.trim(),
                    items,
                    args.kind,
                    args.urgency,
                    reply_to,
                    reaction,
                    forward_id,
                    args.question_task,
                    args.choices,
                ]);
                (
                    // Kept apart from the keys of internal messages.
                    format!("direct-send:{address}:{key}"),
                    format!("{:x}", Sha256::digest(sent.to_string())),
                )
            });
        let receipt = |saved: &CoordinationEvent| {
            let mut out = json!({
                "event_id": saved.event_id,
                "thread_id": saved.thread_id,
                "sequence": saved.sequence,
                "to": saved.payload["recipient"],
                "note": "Accepted and queued for delivery. This is conversation only; it does not start work.",
            });
            note_closed_request(&db, saved, &mut out);
            out
        };
        let _turn = hold_request(ctx, "", request.as_ref()).await;
        // Looked up before routing or opening a source: either can change between tries.
        if let Some((key, _)) = &request {
            for (kind, id) in item_sender(ctx) {
                if let Some(saved) = db
                    .sent_direct_for_key((&kind, &id), key)
                    .map_err(|e| ToolError::msg(format!("look up message: {e}")))?
                {
                    same_request(&saved, request.as_ref())?;
                    return Ok(if saved.payload["for_user"] == json!(true) {
                        told_desk()
                    } else {
                        ToolResult::success(receipt(&saved))
                    });
                }
            }
        }
        let task_session;
        let mut about_task: Option<String> = None;
        let mut about_task_title: Option<String> = None;
        let (requested_kind, requested_id) = match recipient.strip_prefix("task:") {
            Some(task_id) => {
                let task = db
                    .get_task(task_id.trim())
                    .map_err(|e| ToolError::msg(format!("look up task: {e}")))?
                    .ok_or_else(|| ToolError::msg(format!("no task `{}`", task_id.trim())))?;
                if task.status.is_terminal() {
                    return Err(ToolError::msg(format!(
                        "task `{}` is {}; nobody is working on it. Message the agent instead.",
                        task.id, task.status
                    )));
                }
                if task.session_id.is_empty() {
                    return Err(ToolError::msg(format!(
                        "task `{}` has not been dispatched to a session yet. Ask lead about it.",
                        task.id
                    )));
                }
                about_task = Some(task.id.clone());
                about_task_title = Some(task.title.clone());
                task_session = crate::members::working_session(&db, &task);
                ("session", task_session.as_str())
            }
            None => (requested_kind, requested_id),
        };
        // An agent always answers where it was asked. When the message it is
        // answering came from a SESSION, that session is where the human is
        // reading — so a reply addressed to the person is routed there instead of
        // to the human's own thread. Decided here rather than left to the
        // argument: a wrong address loses the answer in a thread nobody watches,
        // which is exactly what the guidance in the description failed to prevent.
        if requested_kind == "human"
            && reaction.is_none()
            && let Some(told) = tell_desk_instead(
                &db,
                ctx,
                args.kind.as_deref().unwrap_or("note"),
                &body,
                &items,
                request.as_ref(),
            )
            .await?
        {
            return Ok(told);
        }
        let (sender_kind, sender_id) = actor(ctx)?;
        let quoted = reply_to
            .as_deref()
            .filter(|_| reaction.is_none())
            .and_then(|id| db.event_by_id(id).ok().flatten());
        let valid_quote = |recipient: (&str, &str)| {
            quoted.as_ref().filter(|e| {
                e.actor_kind == recipient.0
                    && e.actor_id == recipient.1
                    && e.thread_id
                        == crate::coordination::direct_thread_id(
                            (sender_kind, &sender_id),
                            recipient,
                        )
                    && !crate::coordination::unsend::is_unsent(&e.payload)
            })
        };
        let sender_is_desk = ctx
            .durable_session_id()
            .is_some_and(crate::session::is_inbox_session_id);
        let accepts_quote = |recipient: (&str, &str)| {
            (recipient.0 == "session"
                && quoted.as_ref().is_some_and(|target| {
                    crate::coordination::direct::is_session_reply_target(
                        target,
                        recipient.1,
                        &crate::coordination::actor_ref(sender_kind, &sender_id),
                    )
                }))
                || valid_quote(recipient).is_some_and(|e| {
                    (recipient.0 == "human" && sender_is_desk)
                        || matches!(e.payload["kind"].as_str(), Some("question" | "blocker"))
                })
        };
        // A valid exact quote keeps an answer or desk acknowledgment in its
        // original DM, even after a newer message from another session.
        let redirect =
            if requested_kind == "human" && !accepts_quote((requested_kind, requested_id)) {
                ctx.agent_id()
                    .and_then(|agent_id| reply_session_for_agent(&db, agent_id, requested_id))
            } else {
                None
            };
        let (to_kind, to_id): (&str, &str) = match redirect.as_deref() {
            Some(session) => ("session", session),
            None => (requested_kind, requested_id),
        };
        let has_unmatched_session_quote = to_kind == "session"
            && reaction.is_none()
            && reply_to.is_some()
            && !accepts_quote((to_kind, to_id));
        if has_unmatched_session_quote && redirect.is_none() {
            return Err(ToolError::msg(
                "reply_to isn't a message this session sent to you. Use the exact event_id or omit reply_to for a new message.",
            ));
        }
        if to_kind == "agent" {
            // A recipient that is not in the directory would sit undelivered
            // forever, so an unknown id is refused rather than accepted and dropped.
            // A paused agent's mail waits; a disabled agent takes none.
            match db
                .get_agent(to_id)
                .map_err(|e| ToolError::msg(format!("look up agent: {e}")))?
            {
                None => {
                    return Err(ToolError::msg(format!(
                        "unknown agent `{to_id}`; snippet tool list_coordination_agents shows the directory. Use `human` to reply to the person."
                    )));
                }
                Some(agent)
                    if agent.status == crate::coordination::types::AgentStatus::Disabled =>
                {
                    return Err(ToolError::msg(format!("agent `{to_id}` is disabled")));
                }
                Some(_) => {}
            }
        } else if to_kind == "session" {
            // A session id that does not resolve would create a delivery row that
            // can never be delivered, so it is refused at send time rather than
            // retried forever.
            //
            // The message must NOT suggest an alternative address. The previous
            // wording ended with "Use `human` to reply to the person instead",
            // and a model read that as guidance: every later reply went to
            // `human`, so the asker's session never saw one. Point back at the
            // value it was given — that is the correct target — and nothing else.
            let resolves = db.has_conversation(to_id).unwrap_or(false)
                || crate::session::state_path_for_id(to_id)
                    .map(|path| crate::session::read_session_meta(&path).is_some())
                    .unwrap_or(false);
            if !resolves {
                return Err(ToolError::msg(format!(
                    "unknown session `{to_id}`. Copy the `reply_to` value from the envelope as written, in full: it names the session the sender is reading."
                )));
            }
        }
        let user_reads = requested_kind == "human"
            || quoted
                .as_ref()
                .is_some_and(|e| requested_kind == "session" && e.actor_kind == "human");
        let mut gate = None;
        if reaction.is_none() {
            let peer = if user_reads {
                ("human", crate::coordination::LOCAL_HUMAN_ID)
            } else {
                (to_kind, to_id)
            };
            let thread = crate::coordination::direct_thread_id((sender_kind, &sender_id), peer);
            gate = tip_gate(&db, ctx, &sender_id, &thread, args.tip.as_deref());
            if let Some(gate) = &mut gate {
                gate.hold &= !matches!(
                    crate::coordination::typed::parse(args.kind.as_deref(), args.urgency.as_deref()),
                    Ok((_, crate::coordination::typed::Urgency::Urgent))
                );
            }
        }
        if user_reads && reaction.is_none() {
            let chat = if to_kind == "human" {
                crate::coordination::direct_thread_id((sender_kind, &sender_id), (to_kind, to_id))
            } else {
                format!("session:{to_id}")
            };
            let choices = args.choices.as_deref().unwrap_or_default();
            check_words(&db, &sender_id, &chat, quoted.as_ref(), &body, choices)?;
        }
        let (body, meta) = pin_items(&db, ctx, body, items).await?;
        if to_kind == "session"
            && reaction.is_none()
            && ctx.agent_id() == Some(crate::lead::SESSION_ID)
        {
            let target_canon = crate::conversations::canonical_session_id(to_id);
            if let Ok(in_review) = db.list_tasks(None, Some(&TaskStatus::InReview)) {
                let now = now_rfc3339();
                for t in in_review {
                    let back = crate::members::working_session(&db, &t);
                    if crate::conversations::canonical_session_id(&back) == target_canon {
                        let mv = crate::coordination::TaskMove::new(
                            &[TaskStatus::InReview],
                            TaskStatus::InProgress,
                            "lead",
                        );
                        let _ = db.transition_task(&t.id, &now, mv, |task| {
                            task.reporting_session = Some(back);
                        });
                        let _ = db.modify_task_state(&t.id, &now, |s| {
                            s.pending_report = None;
                            s.review_started_at.clear();
                        });
                    }
                }
            }
        }
        let (kind, urgency) = if reaction.is_some() {
            (
                Some("reaction"),
                crate::coordination::typed::Urgency::Normal,
            )
        } else {
            crate::coordination::typed::parse(args.kind.as_deref(), args.urgency.as_deref())
                .map_err(ToolError::msg)?
        };
        if let Some(task_id) = args.question_task.as_deref() {
            let owner = question_owner(ctx)?;
            if kind != Some("question") || to_kind != "human" {
                return Err(ToolError::msg(
                    "question_task applies only to a desk question in the human DM",
                ));
            }
            let task = db
                .get_task(task_id)
                .map_err(|e| ToolError::msg(e.to_string()))?
                .filter(|t| {
                    t.created_by_kind == "agent"
                        && t.created_by_id == owner
                        && !t.status.is_terminal()
                })
                .ok_or_else(|| {
                    ToolError::msg("question_task must be an open task created by this desk")
                })?;
            about_task = Some(task.id);
        }
        let mut extra =
            crate::coordination::typed::payload_fields(kind, urgency, about_task.as_deref());
        if let Ok(id) = crate::review_limits::REVIEW.try_with(|id| *id) {
            extra.insert("source".into(), json!("self_review"));
            extra.insert("review_id".into(), json!(id));
        }
        if let Some(meta) = meta {
            extra.insert("meta".into(), meta);
        }
        if let Some((_, print)) = &request {
            extra.insert("request_fingerprint".into(), json!(print));
        }
        let desk_to_user = to_kind == "human" && sender_is_desk;
        if has_unmatched_session_quote {
            // Keep an old human-DM reply at its routed session, but do not guess a lane.
            extra.insert("unmatched_session_quote".into(), json!(true));
        }
        let reply_to = reply_to.filter(|_| reaction.is_some() || accepts_quote((to_kind, to_id)));
        crate::coordination::typed::apply_reply_and_reaction(
            &mut extra,
            reply_to.as_deref(),
            reaction.as_deref(),
        );
        if let Some(raw_choices) = args.choices {
            if reaction.is_some() {
                return Err(ToolError::msg("a reaction cannot include `choices`"));
            }
            if to_kind == "human" {
                let mut cleaned = Vec::new();
                for c in raw_choices {
                    let s = c.trim();
                    if s.is_empty() {
                        continue;
                    }
                    if s.chars().count() > 40 {
                        return Err(ToolError::msg("each choice must be at most 40 characters"));
                    }
                    cleaned.push(s.to_string());
                }
                if cleaned.len() > 4 {
                    return Err(ToolError::msg("at most 4 choices are allowed"));
                }
                if !cleaned.is_empty() {
                    extra.insert("choices".into(), json!(cleaned));
                }
            }
        }
        if let Some(title) = &about_task_title {
            extra.insert("about_task_title".into(), json!(title));
        }
        if let Some(forward_id) = forward_id {
            let orig = db
                .event_by_id(forward_id)
                .map_err(|e| ToolError::msg(format!("look up event: {e}")))?
                .ok_or_else(|| ToolError::msg(format!("no event `{forward_id}`")))?;
            require_thread_access(&db, ctx, (sender_kind, sender_id.as_str()), &orig.thread_id)?;
            let mut forwarded_text = String::new();
            if reaction.is_none() {
                let orig_body = orig
                    .payload
                    .get("body")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default();
                forwarded_text = crate::attachments::clip(
                    &crate::items::visible_words(orig_body),
                    FORWARD_MAX_CHARS,
                    "",
                );
                let items = crate::items::forwarded(&db, &item_sender(ctx), &orig)
                    .and_then(|items| crate::items::join(extra.remove("meta"), items))
                    .map_err(refused_items)?;
                if items.as_array().is_some_and(|items| !items.is_empty()) {
                    extra.insert("meta".into(), items);
                }
            }
            extra.insert(
                "forwarded_from".into(),
                json!({
                    "event_id": orig.event_id,
                    "thread_id": orig.thread_id,
                    "actor_kind": orig.actor_kind,
                    "actor_id": orig.actor_id,
                    "created_at": orig.created_at,
                    "text": forwarded_text,
                }),
            );
            if orig.actor_kind == "human"
                && orig.event_type == "direct_message.sent"
                && orig.thread_id.starts_with("direct:agent:")
                && requested_kind == "session"
            {
                extra.insert("about_thread".into(), json!(orig.thread_id));
            }
        }
        if to_kind == "human" {
            extra.insert("channel".into(), json!("chat"));
            if sender_kind == "agent" && reaction.is_none() && sender_id != crate::lead::SESSION_ID
            {
                crate::coordination::reach::apply_outbound_human(
                    &db, &sender_id, &body, &mut extra,
                );
            }
        }
        // The session this message is asked FROM, taken from the context rather
        // than the model's arguments: the model must not be able to claim a
        // different origin any more than it can claim a different sender.
        let origin = ctx
            .durable_session_id()
            .or(ctx.lane_origin().map(|(session, _)| session))
            .map(str::to_string);
        let key = request
            .as_ref()
            .map_or_else(|| Uuid::new_v4().to_string(), |(key, _)| key.clone());
        let (saved, created) = db
            .send_direct_with_payload(
                (sender_kind, &sender_id),
                (to_kind, to_id),
                &body,
                &key,
                &chrono::Utc::now().to_rfc3339(),
                origin.as_deref(),
                ctx.lane_origin().map(|(_, lane)| lane),
                about_task.as_deref(),
                extra, gate.as_mut())
            .map_err(|e| match e {
                StoreError::Refused(refusal) => ToolError::Actionable(refusal),
                other => ToolError::msg(format!("send message: {other}")),
            })?;
        if !created {
            same_request(&saved, request.as_ref())?;
            return Ok(ToolResult::success(receipt(&saved)));
        }
        crate::session::emit_device_event(json!({
            "kind": "coordination_event",
            "event": saved,
        }));
        if reaction.is_some()
            && let Some(session) = ctx.durable_session_id()
        {
            let _ = db.drop_held_reply(session, &saved.thread_id);
        }
        let mut res = receipt(&saved);
        add_tip(&mut res, gate);
        if desk_to_user && reaction.is_none() && body.chars().count() > 400 {
            res["hint"] =
                json!("Long DM (>400 chars); keep user DMs to 1-2 lines + link/artifact.");
        }
        Ok(ToolResult::success(res))
    }
}

#[derive(Deserialize)]
struct ReadAgentThreadArgs {
    peer: String,
    #[serde(default)]
    after_sequence: Option<u64>,
    #[serde(default)]
    limit: Option<u32>,
    #[serde(default)]
    detail: Option<String>,
}

/// Read the direct conversation between this session's actor and one peer.
pub struct ReadAgentThread;
#[async_trait]
impl Tool for ReadAgentThread {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "read_agent_thread".into(),
            description: "Read your direct conversation with one agent (or with `human`/`local` for the user), oldest first. Omit after_sequence for the most recent messages; pass it to page forward. The wake message already includes the recent history. For group threads, task rooms and any thread by id, use read_chat.".into(),
            input_schema: schema(
                json!({
                    "peer":{"type":"string","description":"peer agent id or `human`"},
                    "after_sequence":{"type":"integer","minimum":0},
                    "limit":{"type":"integer","minimum":1,"maximum":100},
                    "detail":{"type":"string","enum":["summary","compact","full","all"]}
                }),
                &["peer"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: ReadAgentThreadArgs =
            serde_json::from_value(arguments).map_err(|e| ToolError::msg(e.to_string()))?;
        let peer = args.peer.trim();
        if peer.is_empty() {
            return Err(ToolError::msg("peer must not be empty"));
        }
        let (kind, id) = actor(ctx)?;
        let (peer_kind, peer_id) = match peer {
            "human" | "local" => ("human", crate::coordination::LOCAL_HUMAN_ID),
            agent => ("agent", agent),
        };
        let thread_id = crate::coordination::direct_thread_id((kind, &id), (peer_kind, peer_id));
        let limit = args.limit.unwrap_or(20).clamp(1, 100);
        let detail = read_detail(
            args.detail.as_deref(),
            "read.agent",
            json!({"peer": peer, "detail":"all"}),
        )?;
        let db = db(ctx)?;
        let limit = since_last_look(&db, ctx, &thread_id, args.after_sequence, args.limit.map(u64::from))
            .map_or(limit, |news| (news.len() as u32).max(1));
        let events = match args.after_sequence {
            Some(after) => db
                .direct_thread_events(&thread_id, after, limit)
                .map_err(|error| {
                    ToolError::actionable(crate::actionable::store_error(
                        error,
                        "direct thread read",
                        Some(json!({"thread_id": thread_id, "after_sequence": after})),
                    ))
                })?,
            None => db
                .recent_direct_thread_events(&thread_id, limit)
                .map_err(|error| {
                    ToolError::actionable(crate::actionable::store_error(
                        error,
                        "direct thread read",
                        Some(json!({"thread_id": thread_id})),
                    ))
                })?,
        };
        let mut out = json!({
            "thread_id": thread_id,
            "peer": if peer_kind == "human" { "human" } else { peer },
            "messages": events
                .iter()
                .filter(|e| !crate::coordination::unsend::is_unsent(&e.payload))
                .map(|event| flatten_event_detail(event, detail))
                .collect::<Vec<_>>(),
            "oldest_sequence": events.first().map(|e| e.sequence).unwrap_or(0),
            "newest_sequence": events.last().map(|e| e.sequence).unwrap_or(0),
            "detail": detail.as_str(),
        });
        let newest = events.last().map_or(0, |e| e.sequence);
        read_tip(&db, ctx, &thread_id, newest, &mut out);
        Ok(ToolResult::success(out))
    }
}

/// The conversations this actor is part of, with unread counts — the inbox.
pub struct ReadAgentInbox;
#[async_trait]
impl Tool for ReadAgentInbox {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "read_agent_inbox".into(),
            description: "List your direct conversations with unread counts, most recent first. Use it to find messages you have not answered; read one with read_agent_thread.".into(),
            input_schema: schema(json!({}), &[]),
        }
    }

    async fn execute(&self, ctx: &ToolContext, _: Value) -> Result<ToolResult, ToolError> {
        let (kind, id) = actor(ctx)?;
        let threads = db(ctx)?
            .list_direct_threads(kind, &id)
            .map_err(|e| ToolError::msg(format!("list inbox: {e}")))?;
        Ok(ToolResult::success(json!({
            "actor": format!("{kind}:{id}"),
            "threads": threads,
        })))
    }
}

/// Read back this agent's own coordination memory.
///
/// The point of the board is recall: before dispatching, an agent asks "have I
/// sent work about this workspace before, and how did it go". Filtering by
/// workspace and searching the summaries are what make that a query instead of
/// a re-read of every transcript.
pub struct ReadCoordinationBoard;
#[async_trait]
impl Tool for ReadCoordinationBoard {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "read_coordination_board".into(),
            description: "Read your or another agent's board, newest first. Search with `contains`; filter by task_id, workspace or kind, or group by task/folder. Use `before_id` with the returned `next_before_id` to page back. `task_id` alone reads that task's log across all agents.".into(),
            input_schema: schema(
                json!({
                    "agent_id":{"type":"string","description":"whose board to read, or all for every agent's; defaults to your own"},
                    "task_id":{"type":"string","description":"only rows linked to this task; on its own, that task's log across everyone on it"},
                    "group_by":{"type":"string","enum":["task","folder"],"description":"one row per task or folder: its newest row and how many it holds"},
                    "workspace":{"type":"string","description":"only rows about this folder"},
                    "contains":{"type":"string","description":"substring to find in summaries"},
                    "kind":{"type":"string","enum":["dispatched","reported","noted","progress"]},
                    "outstanding_only":{"type":"boolean","description":"only dispatches with no report yet"},
                    "before_id":{"type":"integer","description":"only rows older than this id; pass next_before_id to read further back"},
                    "limit":{"type":"integer","minimum":1,"maximum":100}
                }),
                &[],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        #[derive(Deserialize)]
        struct Args {
            #[serde(default)]
            agent_id: Option<String>,
            #[serde(default)]
            task_id: Option<String>,
            #[serde(default)]
            group_by: Option<String>,
            #[serde(default)]
            workspace: Option<String>,
            #[serde(default)]
            contains: Option<String>,
            #[serde(default)]
            kind: Option<String>,
            #[serde(default)]
            outstanding_only: bool,
            #[serde(default)]
            before_id: Option<i64>,
            #[serde(default)]
            limit: Option<u32>,
        }
        let args: Args =
            serde_json::from_value(arguments).map_err(|e| ToolError::msg(e.to_string()))?;
        let named = args
            .agent_id
            .as_deref()
            .map(str::trim)
            .filter(|a| !a.is_empty());
        let db = db(ctx)?;
        let task_alone = args
            .task_id
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .filter(|_| {
                named.is_none()
                    && args.group_by.is_none()
                    && args.workspace.is_none()
                    && args.contains.is_none()
                    && args.kind.is_none()
                    && !args.outstanding_only
            });
        if let Some(task) = task_alone {
            let limit = args.limit.unwrap_or(30).clamp(1, 100);
            let rows = db
                .task_log(task, args.before_id, limit)
                .map_err(|e| ToolError::msg(format!("read task log: {e}")))?;
            let next = rows
                .last()
                .map(|r| r.id)
                .filter(|_| rows.len() as u32 == limit);
            return Ok(ToolResult::success(json!({
                "task_id": task,
                "count": rows.len(),
                "entries": rows,
                "next_before_id": next,
            })));
        }
        let agent_id = match named {
            Some("all") => {
                if args.outstanding_only {
                    return Err(ToolError::msg(
                        "outstanding_only reads one agent's board; name that agent",
                    ));
                }
                crate::coordination::ALL_AGENTS.to_string()
            }
            Some(agent) => agent.to_string(),
            None => board_agent_id(ctx)?,
        };
        if args.outstanding_only {
            let outstanding = db
                .board_awaiting_report(&agent_id)
                .map_err(|e| ToolError::msg(format!("read board: {e}")))?;
            return Ok(ToolResult::success(json!({
                "agent_id": agent_id,
                "outstanding": outstanding,
                "note": "Dispatches with no report yet. Read a specific one by searching its correlation id.",
            })));
        }
        let kind = match args
            .kind
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
        {
            None => None,
            Some(raw) => Some(crate::coordination::BoardEntryKind::parse(raw).ok_or_else(
                || {
                    ToolError::msg(format!(
                        "unknown kind `{raw}`; use dispatched, reported, noted, or progress"
                    ))
                },
            )?),
        };
        let query = crate::coordination::BoardQuery {
            workspace: args.workspace.as_deref().filter(|w| !w.trim().is_empty()),
            contains: args.contains.as_deref().filter(|c| !c.trim().is_empty()),
            kind,
            before_id: args.before_id,
            outstanding: false,
            correlation: args.task_id.as_deref().filter(|t| !t.trim().is_empty()),
        };
        let limit = args.limit.unwrap_or(30).clamp(1, 100);
        let (entries, last_id) = match args
            .group_by
            .as_deref()
            .map(str::trim)
            .filter(|g| !g.is_empty())
        {
            Some(raw) => {
                let grouping = crate::coordination::BoardGrouping::parse(raw).ok_or_else(|| {
                    ToolError::msg(format!("unknown group_by `{raw}`: use task or folder"))
                })?;
                let groups = db
                    .read_board_groups(&agent_id, grouping, &query, limit)
                    .map_err(|e| ToolError::msg(format!("read board: {e}")))?;
                let last = groups.last().map(|g| g.latest.id);
                (json!(groups), last.filter(|_| groups.len() as u32 == limit))
            }
            None => {
                let rows = db
                    .read_board(&agent_id, &query, limit)
                    .map_err(|e| ToolError::msg(format!("read board: {e}")))?;
                let last = rows.last().map(|r| r.id);
                (json!(rows), last.filter(|_| rows.len() as u32 == limit))
            }
        };
        Ok(ToolResult::success(json!({
            "agent_id": agent_id,
            "count": entries.as_array().map_or(0, Vec::len),
            "entries": entries,
            "next_before_id": last_id,
        })))
    }
}

#[derive(Deserialize)]
struct NoteArgs {
    summary: String,
    #[serde(default)]
    workspace: Option<String>,
    #[serde(default)]
    session_id: Option<String>,
    #[serde(default)]
    correlation_id: Option<String>,
}

/// Record a note on this agent's board.
///
/// For conclusions the mechanical record cannot capture — which agent suited a
/// kind of work, what a workspace's conventions are, why an approach failed.
/// Dispatches and reports are recorded automatically; this is the agent's own
/// judgment, which is exactly the part worth keeping.
pub struct RecordCoordinationNote;
#[async_trait]
impl Tool for RecordCoordinationNote {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "record_coordination_note".into(),
            description: "Write a note to your own coordination memory, so a later turn can recall it. One or two sentences per row. Dispatches and their reports are recorded automatically.".into(),
            input_schema: schema(
                json!({
                    "summary":{"type":"string","description":"one or two sentences"},
                    "workspace":{"type":"string","description":"the folder it concerns, when it concerns one"},
                    "session_id":{"type":"string","description":"the session it concerns, when it concerns one"},
                    "correlation_id":{"type":"string","description":"an assignment or goal id to link it to"}
                }),
                &["summary"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: NoteArgs =
            serde_json::from_value(arguments).map_err(|e| ToolError::msg(e.to_string()))?;
        let summary = args.summary.trim();
        if summary.is_empty() {
            return Err(ToolError::msg("summary must not be empty"));
        }
        let agent_id = board_agent_id(ctx)?;
        let session = ctx
            .durable_session_id()
            .filter(|id| !crate::session::is_inbox_session_id(id));
        let here = ctx.workspace_root().display().to_string();
        let on_task = session.and_then(|s| crate::progress::working_as(ctx, s).1);
        let id = db(ctx)?
            .record_board_entry(
                &agent_id,
                crate::coordination::BoardEntryKind::Noted,
                &crate::coordination::NewBoardEntry {
                    session_id: args
                        .session_id
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .or(session),
                    workspace: args
                        .workspace
                        .as_deref()
                        .filter(|w| !w.trim().is_empty())
                        .or(session.map(|_| here.as_str())),
                    summary,
                    correlation_id: args
                        .correlation_id
                        .as_deref()
                        .filter(|c| !c.trim().is_empty())
                        .or(on_task.as_deref()),
                    created_at: &now_rfc3339(),
                },
            )
            .map_err(|e| ToolError::msg(format!("record note: {e}")))?;
        Ok(ToolResult::success(json!({"id": id, "recorded": true})))
    }
}

/// The agent identity a board row belongs to.
///
/// The board is PER AGENT, so a session with no agent identity has no board —
/// this is the same rule the turn lease uses, and for the same reason: a session
/// is not an agent.
fn board_agent_id(ctx: &ToolContext) -> Result<String, ToolError> {
    if let Ok((kind, id)) = actor(ctx)
        && kind == "agent"
    {
        return Ok(id);
    }
    if let Some(agent_id) = ctx.agent_id() {
        return Ok(agent_id.to_string());
    }
    // A plain conversation runs as `snippet` and logs there, so it reads there too.
    ctx.durable_session_id()
        .map(|session| crate::progress::working_as(ctx, session).0)
        .ok_or_else(|| {
            ToolError::msg(
                "this session is not working as an agent, and coordination memory requires an agent identity",
            )
        })
}
#[derive(Deserialize)]
struct MessageLeadArgs {
    task_id: String,
    message: String,
}

pub struct MessageLead;
#[async_trait]
impl Tool for MessageLead {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "message_lead".into(),
            description: "Message the owner of the task board item you are working on. This posts to the task thread, notifies whoever owns the task (Lead only when it does), and records the update on the task board so your progress or question is linked to the task.".into(),
            input_schema: schema(
                json!({
                    "task_id": {"type": "string", "description": "The task ID you are working on"},
                    "message": {"type": "string", "description": "Message, question, or status update for the task's owner"}
                }),
                &["task_id", "message"],
            ),
        }
    }
    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: MessageLeadArgs =
            serde_json::from_value(arguments).map_err(|e| ToolError::msg(e.to_string()))?;
        let task_id = args.task_id.trim();
        let message = args.message.trim();
        if task_id.is_empty() || message.is_empty() {
            return Err(ToolError::msg("task_id and message must not be empty"));
        }
        let db = db(ctx)?;
        let task = db
            .get_task(task_id)
            .map_err(|e| ToolError::msg(format!("lookup task: {e}")))?
            .ok_or_else(|| ToolError::msg(format!("task `{task_id}` not found")))?;
        let (actor_kind, actor_id) = actor(ctx)?;
        require_thread_access(&db, ctx, (actor_kind, actor_id.as_str()), &task.thread_id)?;
        let now = now_rfc3339();
        let event = CoordinationEvent {
            event_id: Uuid::new_v4().to_string(),
            thread_id: task.thread_id.clone(),
            partition_key: format!("thread:{}", task.thread_id),
            sequence: 0,
            event_type: "task.message".into(),
            actor_kind: actor_kind.to_string(),
            actor_id: actor_id.clone(),
            payload_version: 1,
            payload: stamp_origin(
                ctx,
                json!({
                    "body": message,
                    "task_id": task_id,
                    "to": "lead",
                }),
            ),
            causation_id: None,
            correlation_id: Some(task_id.to_string()),
            idempotency_key: Uuid::new_v4().to_string(),
            created_at: now.clone(),
        };
        let saved = db
            .append_event(&event)
            .map_err(|e| ToolError::msg(format!("post message: {e}")))?;
        let _ = db.update_task_in(task_id, &now, |t| {
            let target = t.notification_target();
            t.notifications.push(NotificationMarker {
                target,
                kind: "message".into(),
                message: format!("{actor_id}: {message}"),
                delivered: false,
                origin_reported: false,
                blocker: None,
            });
        });
        crate::session::emit_device_event(json!({
            "kind": "coordination_event",
            "event": saved.clone(),
        }));
        crate::serve::queue_coordination_wake(&db, saved.clone());
        Ok(ToolResult::success(json!({
            "sent": true,
            "task_id": task_id,
            "event": saved,
        })))
    }
}

#[derive(Deserialize)]
struct PostTaskCoordinationArgs {
    task_id: String,
    #[serde(default)]
    body: String,
    #[serde(default)]
    tip: Option<String>,
    #[serde(default)]
    to: Vec<String>,
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    urgency: Option<String>,
    #[serde(default)]
    idempotency_key: Option<String>,
}

#[derive(Default)]
pub struct PostTaskCoordination;
#[async_trait]
impl Tool for PostTaskCoordination {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "post_task_coordination".into(),
            description: "Post context, a plan proposal or status to the task thread of a task board item. Everyone on the task sees it. The task room is the task's one channel, in task order. Optional `kind` types the post; `urgency: urgent` stops the other sessions' runs and wakes them now, while normal posts wait for their next turn.".into(),
            input_schema: schema(
                json!({
                    "task_id": {"type": "string", "description": "The task ID on the task board"},
                    "body": {"type": "string", "description": format!("Task-room chat: name the next action or decision and link evidence when useful. {POST_BODY}")},
                    "to": {"type": "array", "items": {"type": "string"}, "description": "Only these agents wake; all members can read. Omit for the turn holder."},
                    "kind": {"type": "string", "enum": ["note","question","status","handoff_note","blocker","result","interrupt"], "description": "optional"},
                    "urgency": {"type": "string", "enum": ["normal","urgent"], "description": "optional, default normal"},
                    "tip": {"type": "string", "description": TIP},
                    "idempotency_key": {"type": "string"}
                }),
                &["task_id"],
            ),
        }
    }
    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: PostTaskCoordinationArgs =
            serde_json::from_value(arguments).map_err(|e| ToolError::msg(e.to_string()))?;
        let task_id = args.task_id.trim();
        let draft = args.body.trim().is_empty() && args.tip.is_some();
        if task_id.is_empty() || (args.body.trim().is_empty() && !draft) {
            return Err(ToolError::msg("task_id and body must not be empty"));
        }
        let db = db(ctx)?;
        let task = db
            .get_task(task_id)
            .map_err(|e| ToolError::msg(format!("lookup task: {e}")))?
            .ok_or_else(|| ToolError::msg(format!("task `{task_id}` not found")))?;
        let (actor_kind, actor_id) = actor(ctx)?;
        require_thread_access(&db, ctx, (actor_kind, actor_id.as_str()), &task.thread_id)?;
        let mut gate = tip_gate(&db, ctx, &actor_id, &task.thread_id, args.tip.as_deref());
        if draft {
            return send_kept(&db, gate);
        }
        let (body, items) = split_items(&args.body)?;
        check_body_newlines(&body)?;
        let (kind, urgency) =
            crate::coordination::typed::parse(args.kind.as_deref(), args.urgency.as_deref())
                .map_err(ToolError::msg)?;
        if let Some(gate) = &mut gate {
            gate.hold &= !matches!(urgency, crate::coordination::typed::Urgency::Urgent);
        }
        let to: Vec<String> = args
            .to
            .iter()
            .map(|a| bare_address(a).to_string())
            .filter(|a| !a.is_empty())
            .collect();
        // Compared before any source is opened, so a retry survives a source that has gone.
        let request = args
            .idempotency_key
            .as_deref()
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .map(|key| {
                use sha2::{Digest, Sha256};
                let sent = json!([args.body.trim(), to, args.kind, args.urgency]);
                (
                    // Kept apart from the keys of internal task events.
                    format!("task-post:{key}"),
                    format!("{:x}", Sha256::digest(sent.to_string())),
                )
            });
        let _turn = hold_request(ctx, &task.thread_id, request.as_ref()).await;
        if let Some((key, _)) = &request
            && let Some(saved) = db
                .message_for_key(&task.thread_id, &actor_id, key)
                .map_err(|e| ToolError::msg(format!("look up message: {e}")))?
        {
            same_request(&saved, request.as_ref())?;
            return Ok(ToolResult::success(json!({"event": saved})));
        }
        let (body, meta) = pin_items(&db, ctx, body, items).await?;
        let mut payload = json!({"body": body, "task_id": task_id});
        if let Some(meta) = meta {
            payload["meta"] = meta;
        }
        if let Some((_, print)) = &request {
            payload["request_fingerprint"] = json!(print);
        }
        if !to.is_empty() {
            let roster = db.list_task_agents(task_id).unwrap_or_default();
            if let Some(stranger) = to.iter().find(|a| {
                a.as_str() != crate::lead::SESSION_ID
                    && !roster
                        .iter()
                        .any(|m| m.agent_id == **a && m.removed_at.is_none())
            }) {
                return Err(ToolError::msg(format!(
                    "`{stranger}` isn't on this task. Use task.invite to bring them in."
                )));
            }
            crate::members::seat_holder(&db, &task);
            for agent in to.iter().filter(|a| a.as_str() != crate::lead::SESSION_ID) {
                crate::members::seat(&db, &task, agent, &now_rfc3339()).map_err(ToolError::msg)?;
            }
            payload["to"] = json!(to);
        }
        for (key, value) in crate::coordination::typed::payload_fields(kind, urgency, None) {
            payload[key] = value;
        }
        let now = now_rfc3339();
        if task.status == TaskStatus::InReview && actor_id == crate::lead::SESSION_ID {
            let back = crate::members::working_session(&db, &task);
            let mv = crate::coordination::TaskMove::new(
                &[TaskStatus::InReview],
                TaskStatus::InProgress,
                "lead",
            );
            let _ = db.transition_task(&task.id, &now, mv, |t| {
                t.reporting_session = Some(back);
            });
            let _ = db.modify_task_state(&task.id, &now, |s| {
                s.pending_report = None;
                s.review_started_at.clear();
            });
        }
        let event = CoordinationEvent {
            event_id: Uuid::new_v4().to_string(),
            thread_id: task.thread_id.clone(),
            partition_key: format!("thread:{}", task.thread_id),
            sequence: 0,
            event_type: "message.posted".into(),
            actor_kind: actor_kind.to_string(),
            actor_id,
            payload_version: 1,
            payload: stamp_origin(ctx, payload),
            causation_id: None,
            correlation_id: Some(task_id.to_string()),
            idempotency_key: request
                .as_ref()
                .map_or_else(|| Uuid::new_v4().to_string(), |(key, _)| key.clone()),
            created_at: now,
        };
        let saved = db
            .append_event_checked(&event, gate.as_mut())
            .map_err(|e| refused(e, "post to the task room"))?;
        if saved.event_id != event.event_id {
            same_request(&saved, request.as_ref())?;
            return Ok(ToolResult::success(json!({"event": saved})));
        }
        crate::session::emit_device_event(json!({
            "kind": "coordination_event",
            "event": saved.clone(),
        }));
        crate::serve::queue_coordination_wake(&db, saved.clone());
        let mut out = json!({"event": saved});
        if !task.status.is_terminal()
            && ctx.durable_session_id().is_some_and(|s| {
                crate::conversations::canonical_session_id(s)
                    == crate::conversations::canonical_session_id(&task.session_id)
            })
        {
            let step_line = body
                .lines()
                .map(|l| l.trim().trim_start_matches(['#', '-', '*', ' ']))
                .find(|l| !l.is_empty())
                .unwrap_or("")
                .chars()
                .take(120)
                .collect::<String>();
            let now_step = now_rfc3339();
            let _ = db.touch_task_progress(&task.id, &now_step);
            let _ = step_line;
            out["note"] = json!(
                "Posted to the task room. Note: a room post does not complete the task; call task.report when the work is finished."
            );
        }
        add_tip(&mut out, gate);
        Ok(ToolResult::success(out))
    }
}

#[derive(Deserialize)]
struct PassTurnArgs {
    task_id: String,
    to_agent_id: String,
    done: String,
    next: String,
    #[serde(default)]
    risks: String,
    #[serde(default)]
    files: Vec<String>,
}

pub struct PassTurn;
#[async_trait]
impl Tool for PassTurn {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "pass_turn".into(),
            description: "Hand the task turn to another agent, waking them in their task conversation. Only the turn holder may change files or pass it. Include what they need to continue; end your turn after passing. You remain on the task and can be addressed later.".into(),
            input_schema: schema(
                json!({
                    "task_id": {"type": "string"},
                    "to_agent_id": {"type": "string", "description": "Any working agent, on the task or not"},
                    "done": {"type": "string", "description": "What is finished"},
                    "next": {"type": "string", "description": "What to do and how to check it. For multiple steps, use separate lines or bullets; do not repeat done or risks."},
                    "risks": {"type": "string", "description": "What could go wrong; open doubts"},
                    "files": {"type": "array", "items": {"type": "string"}, "description": "Files to look at. What actually changed is measured and added for you."}
                }),
                &["task_id", "to_agent_id", "done", "next"],
            ),
        }
    }
    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: PassTurnArgs =
            serde_json::from_value(arguments).map_err(|e| ToolError::msg(e.to_string()))?;
        let task_id = args.task_id.trim();
        let to_agent = args.to_agent_id.trim();
        if task_id.is_empty() || to_agent.is_empty() {
            return Err(ToolError::msg("task_id and to_agent_id must not be empty"));
        }
        if args.done.trim().is_empty() || args.next.trim().is_empty() {
            return Err(ToolError::msg("passing the turn needs `done` and `next`"));
        }
        let db = db(ctx)?;
        let task = db
            .get_task(task_id)
            .map_err(|e| ToolError::msg(format!("lookup task: {e}")))?
            .ok_or_else(|| ToolError::msg(format!("task `{task_id}` not found")))?;
        if task.status != TaskStatus::InProgress {
            return Err(ToolError::msg(format!(
                "task `{task_id}` is {}, so there is no turn to pass",
                task.status
            )));
        }
        let holder = db
            .list_task_agents(task_id)
            .unwrap_or_default()
            .into_iter()
            .find(|m| m.status == "active" && m.removed_at.is_none())
            .map(|m| m.agent_id)
            .ok_or_else(|| ToolError::msg("nobody holds this task's turn yet"))?;
        let session = ctx
            .durable_session_id()
            .or(ctx.lane_origin().map(|(s, _)| s))
            .unwrap_or_default();
        let bound = task
            .reporting_session
            .as_deref()
            .unwrap_or(&task.session_id);
        if crate::conversations::canonical_session_id(bound)
            != crate::conversations::canonical_session_id(session)
        {
            return Err(ToolError::msg(format!(
                "only the holder of the turn can pass it, and that is `{holder}`. Ask them in the room."
            )));
        }
        if to_agent == holder {
            return Err(ToolError::msg("you already hold the turn"));
        }
        crate::mission_tools::require_working_agent(&db, to_agent)?;
        let now = now_rfc3339();
        let handover = crate::coordination::handoffs::Handover {
            id: Uuid::new_v4().to_string(),
            task_id: task_id.to_string(),
            from_agent: holder.clone(),
            to_agent: to_agent.to_string(),
            done: args.done.trim().to_string(),
            next: args.next.trim().to_string(),
            risks: args.risks.trim().to_string(),
            files: args.files.clone(),
            created_at: now.clone(),
            acked_at: None,
        };
        let passed = crate::members::pass_turn(&db, &task, to_agent, &handover, &now)
            .map_err(ToolError::msg)?;
        let body = crate::members::handover_body(&handover, &passed);
        post_handover_event(
            &db,
            ctx,
            &task.thread_id,
            "task.lease_transferred",
            &holder,
            &body,
            json!({
                "task_id": task_id, "handoff_id": handover.id, "from_agent_id": holder, "to_agent_id": to_agent,
            }),
        )?;
        Ok(ToolResult::success(json!({
            "passed": true,
            "holder": to_agent,
            "changed_files": passed.files,
            "commits": passed.commits,
            "note": "End your turn now. You stay on the task and hear when someone addresses you.",
        })))
    }
}

fn post_handover_event(
    db: &Store,
    ctx: &ToolContext,
    thread_id: &str,
    event_type: &str,
    actor_id: &str,
    body: &str,
    mut payload: Value,
) -> Result<CoordinationEvent, ToolError> {
    payload["body"] = json!(body);
    let event = CoordinationEvent {
        event_id: Uuid::new_v4().to_string(),
        thread_id: thread_id.to_string(),
        partition_key: format!("thread:{thread_id}"),
        sequence: 0,
        event_type: event_type.into(),
        actor_kind: "agent".into(),
        actor_id: actor_id.to_string(),
        payload_version: 1,
        payload: stamp_origin(ctx, payload),
        causation_id: None,
        correlation_id: None,
        idempotency_key: Uuid::new_v4().to_string(),
        created_at: now_rfc3339(),
    };
    let saved = db
        .append_event(&event)
        .map_err(|e| ToolError::msg(format!("record event: {e}")))?;
    crate::session::emit_device_event(
        json!({"kind": "coordination_event", "event": saved.clone()}),
    );
    crate::serve::queue_coordination_wake(db, saved.clone());
    Ok(saved)
}

#[derive(Deserialize)]
struct InspectTaskArgs {
    task_id: String,
}

pub struct InspectTask;
#[async_trait]
impl Tool for InspectTask {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "inspect_task".into(),
            description: "Inspect a task's brief and plan, step statuses, assigned agents and lease holder, blockers, owned paths and result.".into(),
            input_schema: schema(
                json!({
                    "task_id": {"type": "string", "description": "The task ID to inspect"}
                }),
                &["task_id"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: InspectTaskArgs =
            serde_json::from_value(arguments).map_err(|e| ToolError::msg(e.to_string()))?;
        let task_id = args.task_id.trim();
        if task_id.is_empty() {
            return Err(ToolError::msg("task_id must not be empty"));
        }
        let db = db(ctx)?;
        let task = db
            .get_task(task_id)
            .map_err(|e| ToolError::msg(format!("lookup task: {e}")))?
            .ok_or_else(|| ToolError::msg(format!("task `{task_id}` not found")))?;
        let roster = db.list_task_agents(task_id).unwrap_or_default();
        let blockers = db.blockers_of(task_id).unwrap_or_default();
        let links = db.task_links(task_id).unwrap_or_default();

        Ok(ToolResult::success(json!({
            "task_id": task.id,
            "title": task.title,
            "description": task.description,
            "status": task.status,
            "profile": task.profile,
            "session_id": task.session_id,
            "owned_paths": task.owned_paths,
            "roster": roster,
            "turns": db.list_turns(&task.id).unwrap_or_default(),
            "blockers": blockers,
            "links": links,
            "thread_id": task.thread_id,
            "result": task.result,
        })))
    }
}

#[derive(Deserialize)]
struct ClaimAndDispatchArgs {
    task_id: String,
    #[serde(default)]
    profile: Option<String>,
    #[serde(default)]
    context: Option<String>,
}

pub struct ClaimAndDispatchTask;
#[async_trait]
impl Tool for ClaimAndDispatchTask {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "claim_and_dispatch_task".into(),
            description: "Claim an offered task to start it in its target session under your identity. Pass `profile` only to move it to another model; otherwise the session keeps its model and prompt cache. Finished or running tasks are refused.".into(),
            input_schema: schema(
                json!({
                    "task_id": {"type": "string", "description": "The task ID to claim"},
                    "profile": {"type": "string", "description": "Optional inference profile name, for work that outgrew the session's model. Omit to keep its prompt cache."},
                    "context": {"type": "string", "description": "Add only the memory, skills or past work the worker still needs. Put separate constraints or checks on separate lines; keep exact source links."}
                }),
                &["task_id"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: ClaimAndDispatchArgs =
            serde_json::from_value(arguments).map_err(|e| ToolError::msg(e.to_string()))?;
        let task_id = args.task_id.trim();
        if task_id.is_empty() {
            return Err(ToolError::msg("task_id must not be empty"));
        }
        let profile = args
            .profile
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .map(str::to_string);
        if let Some(name) = profile.as_deref() {
            crate::mission_tools::check_profile(name).await?;
        }
        let db = db(ctx)?;
        let task = db
            .get_task(task_id)
            .map_err(|e| ToolError::msg(format!("lookup task: {e}")))?
            .ok_or_else(|| ToolError::msg(format!("task `{task_id}` not found")))?;
        if task.status.is_terminal() || task.status == crate::coordination::TaskStatus::InProgress {
            return Err(ToolError::msg(format!(
                "task `{task_id}` is {}; only queued or blocked work can be claimed",
                task.status
            )));
        }
        let (actor_kind, actor_id) = actor(ctx)?;
        if actor_kind != "agent" {
            return Err(ToolError::msg(
                "claiming a task needs an agent identity; this session has none",
            ));
        }
        if actor_id == crate::lead::SESSION_ID {
            return Err(ToolError::msg(
                "Lead routes work and never takes a task's lease. To send a blocked or failed task to its session again, use tasks.retry (pass profile to switch the worker's model).",
            ));
        }
        crate::mission_tools::require_working_agent(&db, &actor_id)?;
        let now = now_rfc3339();
        let desk_context = args
            .context
            .as_deref()
            .map(str::trim)
            .filter(|c| !c.is_empty())
            .map(str::to_string);
        db.add_task_agent_full(task_id, &actor_id, "implementer", None, "", "active", &now)
            .map_err(|e| ToolError::msg(format!("take the lease: {e}")))?;
        db.retry_task(task_id, &now)
            .map_err(|e| ToolError::msg(format!("queue task: {e}")))?;
        let queued = db
            .update_task_in(task_id, &now, |t| {
                if profile.is_some() {
                    t.profile = profile.clone();
                }
                if let Some(context) = desk_context.as_deref() {
                    t.description = format!(
                        "{}\n\nFrom your desk ({actor_id}), when it took this on:\n{context}",
                        t.description
                    );
                }
            })
            .map_err(|e| ToolError::msg(format!("queue task: {e}")))?;

        let event = CoordinationEvent {
            event_id: Uuid::new_v4().to_string(),
            thread_id: task.thread_id.clone(),
            partition_key: format!("thread:{}", task.thread_id),
            sequence: 0,
            event_type: "task.dispatched".into(),
            actor_kind: actor_kind.to_string(),
            actor_id: actor_id.clone(),
            payload_version: 1,
            payload: stamp_origin(
                ctx,
                json!({
                    "body": format!("{actor_id} claimed the task"),
                    "task_id": task_id,
                    "agent_id": actor_id,
                    "profile": queued.profile,
                }),
            ),
            causation_id: None,
            correlation_id: Some(task_id.to_string()),
            idempotency_key: Uuid::new_v4().to_string(),
            created_at: now,
        };
        let _ = db.append_event(&event);
        let _ = db.record_board_entry(
            &actor_id,
            crate::coordination::BoardEntryKind::Dispatched,
            &crate::coordination::NewBoardEntry {
                session_id: Some(&queued.session_id),
                workspace: None,
                summary: &format!("{task_id} - claimed: {}", task.title),
                correlation_id: Some(task_id),
                created_at: &event.created_at,
            },
        );

        Ok(ToolResult::success(json!({
            "queued": true,
            "task_id": task_id,
            "session_id": queued.session_id,
            "profile": queued.profile,
            "active_agent": actor_id,
            "note": "Lease taken; the daemon dispatches the task to its session within seconds.",
        })))
    }
}

#[derive(Deserialize)]
struct DeclineTaskArgs {
    task_id: String,
    reason: String,
}

pub struct DeclineTask;

#[async_trait]
impl Tool for DeclineTask {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "decline_task".into(),
            description: "Turn down a task you were offered, with a reason. You leave the roster, the task waits as blocked, and its owner is told the reason.".into(),
            input_schema: schema(
                json!({
                    "task_id": {"type": "string", "description": "The full task id from the offer."},
                    "reason": {"type": "string", "description": "Why, and what would make it work (another agent, session or scope)."}
                }),
                &["task_id", "reason"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: DeclineTaskArgs =
            serde_json::from_value(arguments).map_err(|e| ToolError::msg(e.to_string()))?;
        let task_id = args.task_id.trim();
        let reason = args.reason.trim();
        if task_id.is_empty() || reason.is_empty() {
            return Err(ToolError::msg("task_id and reason must not be empty"));
        }
        let (actor_kind, actor_id) = actor(ctx)?;
        if actor_kind != "agent" {
            return Err(ToolError::msg(
                "declining a task needs an agent identity; this session has none",
            ));
        }
        let db = db(ctx)?;
        let task = db
            .get_task(task_id)
            .map_err(|e| ToolError::msg(format!("lookup task: {e}")))?
            .ok_or_else(|| ToolError::msg(format!("task `{task_id}` not found")))?;
        if task.status.is_terminal() || task.status == crate::coordination::TaskStatus::InProgress {
            return Err(ToolError::msg(format!(
                "task `{task_id}` is {}; only work that hasn't started can be declined",
                task.status
            )));
        }
        let now = now_rfc3339();
        db.remove_task_agent(task_id, &actor_id, &now)
            .map_err(|e| ToolError::msg(format!("leave the roster: {e}")))?;
        let message = format!("{actor_id} declined the task: {reason}");
        db.move_task(
            task_id,
            crate::coordination::TaskStatus::Blocked,
            &message,
            &now,
        )
        .map_err(|e| ToolError::msg(format!("park task: {e}")))?;
        let marker = crate::coordination::offer_marker(&actor_id);
        db.update_task_in(task_id, &now, |t| {
            t.notifications.retain(|n| n.target != marker);
            t.notify_once("declined", &message);
        })
        .map_err(|e| ToolError::msg(format!("notify Lead: {e}")))?;
        let _ = db.record_board_entry(
            &actor_id,
            crate::coordination::BoardEntryKind::Noted,
            &crate::coordination::NewBoardEntry {
                session_id: Some(&task.session_id),
                workspace: None,
                summary: &format!("{task_id} - declined: {reason}"),
                correlation_id: Some(task_id),
                created_at: &now,
            },
        );
        let event = CoordinationEvent {
            event_id: Uuid::new_v4().to_string(),
            thread_id: task.thread_id.clone(),
            partition_key: format!("thread:{}", task.thread_id),
            sequence: 0,
            event_type: "task.declined".into(),
            actor_kind: actor_kind.to_string(),
            actor_id: actor_id.clone(),
            payload_version: 1,
            payload: stamp_origin(
                ctx,
                json!({"body": message, "task_id": task_id, "agent_id": actor_id}),
            ),
            causation_id: None,
            correlation_id: Some(task_id.to_string()),
            idempotency_key: Uuid::new_v4().to_string(),
            created_at: now,
        };
        let _ = db.append_event(&event);
        Ok(ToolResult::success(json!({
            "declined": true,
            "task_id": task_id,
            "note": "The task's owner has been told why; the task waits as blocked until it is reassigned or reshaped.",
        })))
    }
}

/// Unsend one of the caller's own group posts or direct messages.
pub struct UnsendMessage;

#[async_trait]
impl Tool for UnsendMessage {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "unsend_message".into(),
            description: "Unsend your own group post or direct message within 30 minutes of posting. The channel hides it with no notice and its notifications are withdrawn; anyone who already read it keeps what they read.".into(),
            input_schema: schema(
                json!({
                    "event_id": {"type": "string", "description": "the message's event id"},
                    "thread_id": {"type": "string", "description": "optional; must be the message's thread"}
                }),
                &["event_id"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let event_id = arguments
            .get("event_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ToolError::msg("`event_id` is required"))?;
        let thread_id = arguments
            .get("thread_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let db = db(ctx)?;
        let (kind, id) = actor(ctx)?;
        let mut identities = vec![(kind.to_string(), id)];
        if ctx.is_lead() {
            for kind in ["agent", "session"] {
                let lead = (kind.to_string(), crate::lead::SESSION_ID.to_string());
                if !identities.contains(&lead) {
                    identities.push(lead);
                }
            }
        }
        let now = now_rfc3339();
        let mut result = None;
        for (kind, id) in &identities {
            let attempt = db.unsend_message(event_id, thread_id, (kind, id), &now);
            let denied = matches!(
                attempt,
                Err(crate::coordination::unsend::UnsendError::NotAllowed)
            );
            result = Some(attempt);
            if !denied {
                break;
            }
        }
        match result.expect("at least one identity") {
            Ok(unsent) => {
                crate::coordination::unsend::announce(&unsent);
                Ok(ToolResult::success(json!({
                    "event_id": unsent.event.event_id,
                    "thread_id": unsent.event.thread_id,
                    "unsent": unsent.event.payload["unsent"],
                })))
            }
            Err(error) => Err(ToolError::msg(error.to_string())),
        }
    }
}

/// Group threads: rooms with several agents and the human where a post fans
/// out and agents take turns like colleagues in a chat.
#[derive(Default)]
pub struct GroupThread;

/// The board identity a group call speaks as. Group threads belong to agents
/// and Lead; a plain session has no place in one.
fn group_agent(ctx: &ToolContext) -> Result<String, ToolError> {
    if ctx.is_lead() {
        return Ok(crate::lead::SESSION_ID.to_string());
    }
    match actor(ctx)? {
        ("agent", id) => Ok(id),
        ("session", id) if id == crate::lead::SESSION_ID => Ok(id),
        _ => Err(ToolError::msg("group threads are for agents and Lead")),
    }
}

fn known_group_agent(db: &Store, id: &str) -> bool {
    id == crate::lead::SESSION_ID || db.get_agent(id).ok().flatten().is_some()
}

fn require_group(
    db: &Store,
    group_id: &str,
) -> Result<crate::coordination::GroupSummary, ToolError> {
    db.get_group(group_id)
        .map_err(|e| ToolError::msg(format!("look up group: {e}")))?
        .ok_or_else(|| ToolError::msg(format!("no group `{group_id}`")))
}

fn require_group_member(
    group: &crate::coordination::GroupSummary,
    agent_id: &str,
) -> Result<(), ToolError> {
    if agent_id == crate::lead::SESSION_ID
        || group
            .members
            .iter()
            .any(|m| m.kind == "agent" && m.id == agent_id)
    {
        return Ok(());
    }
    Err(ToolError::msg(format!(
        "this agent is not a member of `{}`",
        group.id
    )))
}

fn group_read_cursor(arguments: &Value, thread_id: &str) -> Result<Option<u64>, ToolError> {
    let Some(raw) = arguments.get("after_sequence").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    raw.as_u64()
        .filter(|after| i64::try_from(*after).is_ok())
        .map(Some)
        .ok_or_else(|| {
            crate::actionable::invalid_input(
                "group_read_cursor_invalid",
                "`after_sequence` must be a whole number, 0 or higher. Omit it for the newest posts; 0 starts from the oldest.",
                "after_sequence",
                vec![crate::actionable::next_action(
                    "read.group",
                    json!({"thread_id": thread_id}),
                    "read the newest posts",
                )],
            )
        })
}

/// Cursors cover the raw page, unsent posts included, so paging never skips.
/// `older` is the exact window before this page, whatever is posted meanwhile.
fn group_read_page(
    db: &Store,
    thread_id: &str,
    events: &[CoordinationEvent],
    after: Option<u64>,
    limit: u32,
    more: bool,
) -> Result<Value, StoreError> {
    let mut page = json!({
        "oldest_sequence": events.first().map_or(0, |e| e.sequence),
        "newest_sequence": events.last().map_or(after.unwrap_or(0), |e| e.sequence),
        "may_have_more": more,
        "direction": if after.is_some() { "forward" } else { "recent" },
    });
    let through = events
        .first()
        .map(|e| e.sequence.saturating_sub(1))
        .or(after);
    if let Some(through) = through
        && let Some((start, count)) = db.thread_window_through(thread_id, through, limit)?
    {
        page["older"] = json!({"after_sequence": start, "limit": count});
    }
    Ok(page)
}

/// An address as the envelopes write it (`agent:snippet`, `human:local`) in
/// the bare form the tools take (`snippet`, `human`).
pub(crate) fn bare_address(raw: &str) -> &str {
    let raw = raw.trim();
    if raw == "human" || raw.starts_with("human:") {
        return "human";
    }
    raw.strip_prefix("agent:").map(str::trim).unwrap_or(raw)
}

fn string_list(arguments: &Value, key: &str) -> Vec<String> {
    arguments
        .get(key)
        .and_then(|v| v.as_array())
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(bare_address).map(str::to_string))
        .filter(|s| !s.is_empty())
        .collect()
}

fn parse_group_choices(arguments: &Value) -> Result<Option<Vec<String>>, ToolError> {
    let Some(raw) = arguments.get("choices").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let items = raw
        .as_array()
        .ok_or_else(|| ToolError::msg("`choices` must be an array of strings"))?;
    let mut choices = Vec::with_capacity(items.len());
    for item in items {
        let s = item
            .as_str()
            .ok_or_else(|| ToolError::msg("each entry in `choices` must be a string"))?
            .trim();
        if s.is_empty() {
            return Err(ToolError::msg("each option in `choices` must be non-empty"));
        }
        if s.chars().count() > 40 {
            return Err(ToolError::msg(
                "each option in `choices` must be at most 40 characters",
            ));
        }
        choices.push(s.to_string());
    }
    if !(2..=5).contains(&choices.len()) {
        return Err(ToolError::msg(
            "`choices` must contain between 2 and 5 options",
        ));
    }
    Ok(Some(choices))
}

fn strip_leading_mentions(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        let Some(rest) = s.strip_prefix('@') else {
            return s;
        };
        let end = rest
            .find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.')))
            .unwrap_or(rest.len());
        if end == 0 {
            return s;
        }
        s = rest[end..].trim_start_matches([',', ':']);
    }
}

const GROUP_POST_MAX_CHARS: usize = 2500;
const GROUP_POST_MAX_QUOTED_CHARS: usize = 6000;

fn check_group_post_chatter(body: &str) -> Result<(), &'static str> {
    const ACK_PREFIXES: &[&str] = &[
        "thank you",
        "sounds good",
        "standing by",
        "understood",
        "confirmed",
        "will do",
        "got it",
        "on it",
        "agreed",
        "copied",
        "acked",
        "noted",
        "roger",
        "thanks",
        "holding",
        "copy",
        "seen",
        "okay",
        "ack",
        "ok",
    ];
    let trimmed = body.trim();
    let unquoted: usize = trimmed
        .lines()
        .filter(|l| !l.trim_start().starts_with('>'))
        .map(|l| l.chars().count())
        .sum();
    if unquoted > GROUP_POST_MAX_CHARS || trimmed.chars().count() > GROUP_POST_MAX_QUOTED_CHARS {
        return Err(
            "Too long for one post. Post the gist, then start a new line with <meta id=detail attach>Markdown</meta>, or attach a file using the ref from present.upload.",
        );
    }
    let stripped = strip_leading_mentions(trimmed);
    if !stripped.contains('?') {
        let lower = stripped.to_ascii_lowercase();
        let separator = |c: char| !c.is_alphanumeric() && c != '_';
        let mut rest = lower.as_str();
        // Acknowledgement-only posts belong in reactions. A substantive next
        // clause ("On it. I'll check the logs.") belongs in the original chat.
        while let Some(after) = ACK_PREFIXES.iter().find_map(|ack| {
            rest.strip_prefix(ack)
                .filter(|s| s.chars().next().is_none_or(separator))
        }) {
            rest = after.trim_start_matches(separator);
            if rest.is_empty() {
                return Err(
                    "That only acknowledges. React to the post instead: reaction \"check\" with in_reply_to.",
                );
            }
        }
    }
    Ok(())
}

#[async_trait]
impl Tool for GroupThread {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "group_thread".into(),
            description: "Group threads: several agents and the user taking turns like colleagues. A post wakes whom it names (mention or name in text); one naming nobody goes to the lead, then to all with any replies. An agent's first post after the user's reaches the other agents mid-turn; later ones reach only whom they name. `choices` pings the user's phone; without them, needs_user=true does, when they must answer or step in. Actions: create {title, members, lead?}, list, read {thread_id, after_sequence?, limit?}, post {thread_id, body, mentions?, in_reply_to?, choices?, needs_user?, reaction? (with in_reply_to, no body)}, set_lead {thread_id, agent}, add_member {thread_id, agent}. An aside to the user is a normal DM whose body starts 'From the <title> group: '.".into(),
            input_schema: schema(
                json!({
                    "action": {"type": "string", "enum": ["create", "list", "read", "post", "set_lead", "add_member"]},
                    "title": {"type": "string"},
                    "members": {"type": "array", "items": {"type": "string"}},
                    "lead": {"type": "string"},
                    "agent": {"type": "string"},
                    "thread_id": {"type": "string"},
                    "body": {"type": "string", "description": POST_BODY},
                    "mentions": {"type": "array", "items": {"type": "string"}},
                    "in_reply_to": {"type": "string"},
                    "tip": {"type": "string", "description": TIP},
                    "reply_stage": {"type":"string", "enum":["status","clarification","answer"], "description":"Only answer settles the ask. Omit for reactions."},
                    "choices": {"type": "array", "items": {"type": "string"}, "description": CHOICES},
                    "needs_user": {"type": "boolean"},
                    "reaction": {"type": "string"},
                    "idempotency_key": {"type": "string"},
                    "after_sequence": {"type": "integer"},
                    "limit": {"type": "integer"},
                    "detail": {"type": "string"}
                }),
                &["action"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let action = arguments
            .get("action")
            .and_then(Value::as_str)
            .ok_or_else(|| ToolError::msg("missing `action`"))?;
        let db = db(ctx)?;
        let agent_id = group_agent(ctx)?;
        match action {
            "create" => {
                let title = arguments
                    .get("title")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|t| !t.is_empty())
                    .ok_or_else(|| ToolError::msg("`title` is required"))?;
                let members = string_list(&arguments, "members");
                if members.is_empty() {
                    return Err(ToolError::msg("`members` must name at least one agent"));
                }
                let mut deduped: Vec<String> = Vec::new();
                for member in &members {
                    if !known_group_agent(&db, member) {
                        return Err(ToolError::msg(format!("unknown agent `{member}`")));
                    }
                    if !deduped.contains(member) {
                        deduped.push(member.clone());
                    }
                }
                let lead = arguments
                    .get("lead")
                    .and_then(Value::as_str)
                    .map(bare_address)
                    .filter(|l| !l.is_empty());
                if let Some(lead) = lead
                    && !deduped.iter().any(|m| m == lead)
                {
                    return Err(ToolError::msg(format!(
                        "lead `{lead}` is not one of the group's members"
                    )));
                }
                let group = db
                    .create_group(
                        title,
                        ("agent", agent_id.as_str()),
                        &deduped,
                        lead,
                        &now_rfc3339(),
                    )
                    .map_err(|e| ToolError::msg(format!("create group: {e}")))?;
                Ok(ToolResult::success(json!(group)))
            }
            "list" => {
                let groups = db
                    .list_groups(false)
                    .map_err(|e| ToolError::msg(format!("list groups: {e}")))?;
                let groups: Vec<_> = if agent_id == crate::lead::SESSION_ID {
                    groups
                } else {
                    groups
                        .into_iter()
                        .filter(|g| {
                            g.members
                                .iter()
                                .any(|m| m.kind == "agent" && m.id == agent_id)
                        })
                        .collect()
                };
                Ok(ToolResult::success(json!(groups)))
            }
            "read" => {
                let thread_id = arguments
                    .get("thread_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| ToolError::msg("`thread_id` is required"))?;
                let group = require_group(&db, thread_id)?;
                require_group_member(&group, &agent_id)?;
                let after = group_read_cursor(&arguments, thread_id)?;
                let asked = arguments.get("limit").and_then(Value::as_u64);
                let news = since_last_look(&db, ctx, thread_id, after, asked);
                let limit = asked
                    .or(news.as_ref().map(|news| news.len() as u64))
                    .unwrap_or(50)
                    .clamp(1, 200) as u32;
                let detail = read_detail(
                    arguments.get("detail").and_then(Value::as_str),
                    "read.group",
                    json!({"thread_id": thread_id, "detail":"all"}),
                )?;
                // One row past the page tells an exactly full page from one with more.
                let failed = |error| {
                    ToolError::actionable(crate::actionable::store_error(
                        error,
                        "group thread read",
                        Some(json!({"thread_id": thread_id, "after_sequence": after})),
                    ))
                };
                let mut events = match after {
                    Some(after) => db.events_for_thread(thread_id, after, limit + 1),
                    None => db.recent_events_for_thread(thread_id, limit + 1),
                }
                .map_err(failed)?;
                let more = events.len() > limit as usize;
                if more {
                    events.remove(if after.is_some() { limit as usize } else { 0 });
                }
                let page =
                    group_read_page(&db, thread_id, &events, after, limit, more).map_err(failed)?;
                events.retain(|e| !crate::coordination::unsend::is_unsent(&e.payload));
                let posts: Vec<Value> = events
                    .iter()
                    .map(|event| raw_event_detail(event, detail))
                    .collect();
                note_opened(ctx, &db, thread_id, &page, &posts);
                let mut result = ToolResult::success(json!(posts));
                // Beside `data`, which stays the plain array callers already read.
                let newest = page["newest_sequence"].as_u64().unwrap_or_default();
                result.value["page"] = page;
                read_tip(&db, ctx, thread_id, newest, &mut result.value);
                Ok(result)
            }
            "post" => {
                let thread_id = arguments
                    .get("thread_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| ToolError::msg("`thread_id` is required"))?;
                let group = require_group(&db, thread_id)?;
                require_group_member(&group, &agent_id)?;
                let in_reply_to = arguments
                    .get("in_reply_to")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|id| !id.is_empty());
                let reaction = arguments
                    .get("reaction")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|r| !r.is_empty());
                // Compared before any source is opened, so a retry survives a source that has gone.
                let request = arguments
                    .get("idempotency_key")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|key| !key.is_empty())
                    .map(|key| {
                        use sha2::{Digest, Sha256};
                        let sent = json!([
                            arguments["body"].as_str().map(str::trim),
                            in_reply_to,
                            reaction,
                            arguments["mentions"],
                            arguments["reply_stage"],
                            arguments["choices"],
                        ]);
                        (
                            // Kept apart from the keys of internal group events.
                            format!("group-post:{key}"),
                            format!("{:x}", Sha256::digest(sent.to_string())),
                        )
                    });
                let posted = |event: &CoordinationEvent| {
                    let mut out = json!(event);
                    show_needs_user(&mut out);
                    note_closed_request(&db, event, &mut out);
                    ToolResult::success(out)
                };
                let _turn = hold_request(ctx, thread_id, request.as_ref()).await;
                if let Some((key, _)) = &request
                    && let Some(saved) = db
                        .message_for_key(thread_id, &agent_id, key)
                        .map_err(|e| ToolError::msg(format!("look up message: {e}")))?
                {
                    same_request(&saved, request.as_ref())?;
                    return Ok(posted(&saved));
                }
                let key = request
                    .as_ref()
                    .map_or_else(|| Uuid::new_v4().to_string(), |(key, _)| key.clone());
                if let Some(reaction) = reaction {
                    if arguments.get("reply_stage").is_some_and(|v| !v.is_null()) {
                        return Err(ToolError::msg("a reaction cannot include reply_stage"));
                    }
                    if arguments.get("choices").is_some_and(|v| !v.is_null()) {
                        return Err(ToolError::msg("a reaction cannot include `choices`"));
                    }
                    let target = in_reply_to
                        .ok_or_else(|| ToolError::msg("a reaction needs `in_reply_to`"))?;
                    let (event, _) = db
                        .post_group_reaction_with_outcome(
                            thread_id,
                            ("agent", agent_id.as_str()),
                            target,
                            reaction,
                            false,
                            &key,
                            &now_rfc3339(),
                            request.as_ref().map(|(_, print)| print.as_str()),
                        )
                        .map_err(|e| ToolError::msg(format!("react in group: {e}")))?;
                    if let Some(session) = ctx.durable_session_id() {
                        let _ = db.drop_held_reply(session, thread_id);
                    }
                    same_request(&event, request.as_ref())?;
                    return Ok(ToolResult::success(json!(event)));
                }
                let tip = arguments.get("tip").and_then(Value::as_str);
                let mut gate = tip_gate(&db, ctx, &agent_id, thread_id, tip);
                let Some(body) = arguments
                    .get("body")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|b| !b.is_empty())
                else {
                    return send_kept(&db, gate.filter(|_| tip.is_some()));
                };
                let (body, items) = split_items(body)?;
                if items.is_empty() || !body.is_empty() {
                    check_group_post_chatter(&body).map_err(ToolError::msg)?;
                }
                check_body_newlines(&body)?;
                let choices = parse_group_choices(&arguments)?;
                let mut mentions = string_list(&arguments, "mentions");
                // Stored as a mention of `human`, which is what the app and its alerts read.
                if choices.is_some() || arguments["needs_user"].as_bool() == Some(true) {
                    mentions.push("human".into());
                }
                let stage = arguments.get("reply_stage").filter(|v| !v.is_null());
                let mut extra = serde_json::Map::new();
                match (in_reply_to, stage.and_then(Value::as_str)) {
                    (Some(_), Some(s @ ("status" | "clarification" | "answer"))) => {
                        if s == "answer" && choices.is_some() {
                            return Err(ToolError::msg(
                                "a choice question is a clarification, not a final answer",
                            ));
                        }
                        extra.insert("reply_stage".into(), json!(s));
                    }
                    (Some(_), None) if choices.is_some() => {
                        extra.insert("reply_stage".into(), json!("clarification"));
                    }
                    (None, None) if stage.is_none() => {}
                    _ => {
                        return Err(ToolError::msg(
                            "For a threaded message pass in_reply_to and reply_stage: status, clarification or answer.",
                        ));
                    }
                }
                let target = in_reply_to.and_then(|id| db.event_by_id(id).ok().flatten());
                check_words(
                    &db,
                    &agent_id,
                    thread_id,
                    target.as_ref(),
                    &body,
                    choices.as_deref().unwrap_or_default(),
                )?;
                if let Some(c) = choices {
                    extra.insert("choices".into(), json!(c));
                }
                let (body, meta) = pin_items(&db, ctx, body, items).await?;
                if let Some(meta) = meta {
                    extra.insert("meta".into(), meta);
                }
                if let Some((_, print)) = &request {
                    extra.insert("request_fingerprint".into(), json!(print));
                }
                let extra = (!extra.is_empty()).then_some(Value::Object(extra));
                let (event, created) = db
                    .post_group_message_with_outcome(
                        thread_id,
                        ("agent", agent_id.as_str()),
                        &body,
                        &mentions,
                        in_reply_to,
                        &key,
                        &now_rfc3339(),
                        extra, gate.as_mut())
                    .map_err(|e| crate::actionable::store_tool_error(e, "post to group", None))?;
                if created {
                    crate::session::emit_device_event(json!({
                        "kind": "coordination_event",
                        "event": event.clone(),
                    }));
                } else {
                    same_request(&event, request.as_ref())?;
                }
                let mut out = posted(&event);
                add_tip(&mut out.value, gate);
                Ok(out)
            }
            "set_lead" => {
                let thread_id = arguments
                    .get("thread_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| ToolError::msg("`thread_id` is required"))?;
                let agent = arguments
                    .get("agent")
                    .and_then(Value::as_str)
                    .map(bare_address)
                    .filter(|a| !a.is_empty())
                    .ok_or_else(|| ToolError::msg("`agent` is required"))?;
                let group = require_group(&db, thread_id)?;
                require_group_member(&group, &agent_id)?;
                db.set_group_lead(thread_id, agent)
                    .map_err(|e| ToolError::msg(format!("set lead: {e}")))?;
                Ok(ToolResult::success(
                    json!({"thread_id": thread_id, "lead": agent}),
                ))
            }
            "add_member" => {
                let thread_id = arguments
                    .get("thread_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| ToolError::msg("`thread_id` is required"))?;
                let agent = arguments
                    .get("agent")
                    .and_then(Value::as_str)
                    .map(bare_address)
                    .filter(|a| !a.is_empty())
                    .ok_or_else(|| ToolError::msg("`agent` is required"))?;
                let group = require_group(&db, thread_id)?;
                require_group_member(&group, &agent_id)?;
                if !known_group_agent(&db, agent) {
                    return Err(ToolError::msg(format!("unknown agent `{agent}`")));
                }
                db.add_group_member(thread_id, agent)
                    .map_err(|e| ToolError::msg(format!("add member: {e}")))?;
                Ok(ToolResult::success(
                    json!({"thread_id": thread_id, "member": agent}),
                ))
            }
            other => Err(ToolError::msg(format!(
                "unknown action `{other}`; use create, list, read, post, set_lead or add_member"
            ))),
        }
    }
}

fn now_rfc3339() -> String {
    chrono::Utc::now().to_rfc3339()
}

/// A freshly presented artifact is offered to the desk managing its session,
/// which decides whether and how the user sees it.
pub(crate) fn mirror_origin_artifact(
    ctx: &ToolContext,
    session: &str,
    artifact: &crate::artifacts::Artifact,
) {
    let Ok(db) = db(ctx) else { return };
    mirror_artifact_to_desk(&db, session, artifact);
}

/// An agent-managed session's artifact is offered to its desk, which shares it
/// with the user itself.
fn mirror_artifact_to_desk(db: &Store, session: &str, artifact: &crate::artifacts::Artifact) {
    let Some(card) = artifact_payload(session, artifact) else {
        return;
    };
    let version = artifact.latest().map(|v| v.n).unwrap_or_default();
    let label = crate::coordination::origin::session_label(db, session);
    let body = crate::envelope::Envelope::new("session_artifact")
        .attr("session", session)
        .attr("title", &label)
        .attr("artifact_id", &artifact.id)
        .attr("version", version.to_string())
        .child("artifact_title", &artifact.title)
        .child(
            "note",
            "Available in the worker session, not delivered to the requester. To deliver, reply in the original chat and start a new line with <meta id=f ref=artifact:SESSION/ID@VERSION attach>. For a tracked file, select that version with loose.update first and check request_closed afterwards.",
        )
        .render();
    let mut extra = serde_json::Map::new();
    extra.insert("kind".into(), json!("status"));
    extra.insert("auto".into(), json!("session_artifact"));
    extra.insert("artifact".into(), card);
    crate::coordination::origin::tell_managing_desk(
        db,
        session,
        &format!("desk-artifact:{session}:{}:{version}", artifact.id),
        &body,
        extra,
    );
}

/// The session an artifact is read from: the caller's own, or one it manages.
fn artifact_source(ctx: &ToolContext, own: &str, named: Option<&str>) -> Result<String, ToolError> {
    let Some(named) = named.map(str::trim).filter(|s| !s.is_empty() && *s != own) else {
        return Ok(own.to_string());
    };
    let db = db(ctx)?;
    let manager = crate::coordination::origin::managing_desk(&db, named);
    match (manager, ctx.agent_id()) {
        (Some(desk), Some(me)) if desk == me => Ok(named.to_string()),
        _ => Err(crate::actionable::invalid_input(
            "artifact_session_not_managed",
            format!(
                "session `{named}` is not one you manage; share only your own artifacts or a managed session's"
            ),
            "session",
            vec![crate::actionable::simple_action(
                "correct_input",
                "name your own session or one you manage",
            )],
        )),
    }
}

/// Record the session an event was posted from, so the room's wake-up skips it.
const SHARE_ARTIFACT_TTL_SECS: i64 = 30 * 24 * 60 * 60;

/// The `payload.artifact` object `share_artifact` builds and origin mirrors
/// post: the latest version's signed link, valid for
/// [`SHARE_ARTIFACT_TTL_SECS`].
fn artifact_ref_from_payload(payload: &Value) -> Option<String> {
    let session = payload.get("session")?.as_str()?;
    let id = payload.get("id")?.as_str()?;
    let version = payload.get("version").and_then(Value::as_u64);
    Some(match version {
        Some(v) => format!("artifact:{session}/{id}@{v}"),
        None => format!("artifact:{session}/{id}"),
    })
}

pub(crate) fn artifact_payload(
    session: &str,
    artifact: &crate::artifacts::Artifact,
) -> Option<Value> {
    let version = artifact.latest()?;
    let secret = artifact_signing_secret();
    let url = crate::artifacts::signed_path(
        &secret,
        session,
        &artifact.id,
        version,
        SHARE_ARTIFACT_TTL_SECS,
    );
    Some(json!({
        "session": session,
        "id": artifact.id,
        "title": artifact.title,
        "version": version.n,
        "url": url,
        "kind": artifact.kind,
    }))
}

fn artifact_download_readable(secret: &str, link: &Value) -> bool {
    let Some(url) = link.as_str().and_then(|url| url.strip_prefix("/a/")) else {
        return false;
    };
    let mut parts = url.splitn(3, '/');
    let expiry = parts
        .next()
        .and_then(|p| p.parse::<i64>().ok())
        .unwrap_or(0);
    let sig = parts.next().unwrap_or_default();
    let Ok(rest) = urlencoding::decode(parts.next().unwrap_or_default()) else {
        return false;
    };
    crate::artifacts::resolve_signed(secret, expiry, sig, &rest)
        .is_some_and(|p| p.is_file() && std::fs::File::open(p).is_ok())
}

fn artifact_signing_secret() -> String {
    if let Some(token) = crate::serve::live_artifact_signing_token() {
        return token;
    }
    let home = crate::config::snippet_home();
    if let Ok(bytes) = std::fs::read(home.join("serve.json"))
        && let Ok(val) = serde_json::from_slice::<Value>(&bytes)
        && let Some(tok) = val.get("token").and_then(Value::as_str).map(str::trim)
        && !tok.is_empty()
    {
        return tok.to_string();
    }
    if let Ok(tok) = std::fs::read_to_string(home.join("serve.token")) {
        let tok = tok.trim();
        if tok.len() >= 16 {
            return tok.to_string();
        }
    }
    crate::serve::resolve_token(None)
}

#[derive(Deserialize)]
struct ShareArtifactArgs {
    #[serde(default)]
    artifact_id: Option<String>,
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    title: Option<String>,
    to: String,
    #[serde(default)]
    note: Option<String>,
    #[serde(default)]
    session: Option<String>,
    #[serde(default)]
    request_id: Option<String>,
    #[serde(default)]
    request_version: Option<i64>,
    #[serde(default)]
    version: Option<u32>,
}

/// A `canvas:<id>` (optionally `/<frame>[/<el>][@rev]`) reference: its canvas id
/// and the link to paste.
fn canvas_share_ref(raw: &str) -> Result<(String, String), ToolError> {
    let raw = raw.trim();
    if let Ok(link) = crate::canvas::links::parse_canvas_ref(raw) {
        return Ok((link.canvas_id, raw.to_string()));
    }
    let id = raw.trim_start_matches("canvas:");
    if crate::canvas::links::is_safe_component(id) {
        return Ok((id.to_string(), format!("canvas:{id}")));
    }
    Err(ToolError::msg(format!(
        "`{raw}` is not a canvas link; use canvas:<id> or canvas:<id>/<frame>"
    )))
}

/// Share a canvas by link: the post carries the ready-to-paste `canvas:` link
/// and a `canvas` card instead of a file artifact.
fn share_canvas(
    ctx: &ToolContext,
    session: &str,
    target: &str,
    canvas_id: &str,
    link: &str,
    title: Option<&str>,
    note: Option<&str>,
) -> Result<ToolResult, ToolError> {
    let label = title.unwrap_or(canvas_id);
    let note = note.map(str::trim).filter(|n| !n.is_empty());
    let body = match note {
        Some(n) if n.contains(link) => n.to_string(),
        Some(n) => format!("{n}\n{link}"),
        None => format!("{label}\n{link}"),
    };
    let card = json!({"id": canvas_id, "title": label, "link": link});
    let db = db(ctx)?;
    let (sender_kind, sender_id) = actor(ctx)?;
    let to_user = target == "human" || matches!(target, "channel:chat" | "channel:push");
    if to_user && let Some(desk) = crate::coordination::origin::managing_desk(&db, session) {
        let mut extra = serde_json::Map::new();
        extra.insert("kind".into(), json!("status"));
        extra.insert("auto".into(), json!("session_canvas"));
        extra.insert("canvas".into(), card.clone());
        let envelope = crate::envelope::Envelope::new("session_canvas")
            .attr("session", session)
            .attr("canvas", canvas_id)
            .child("link", link)
            .child("note", "Available in the worker session, not delivered to the requester. To send a frame, reply in the original chat and start a new line with <meta id=view ref=canvas:ID/FRAME attach>.")
            .render();
        crate::coordination::origin::tell_managing_desk(
            &db,
            session,
            &format!("desk-canvas:{session}:{link}"),
            &envelope,
            extra,
        );
        return Ok(ToolResult::success(json!({
            "to": "desk",
            "desk": desk,
            "canvas": card,
            "link": link,
            "note": "available to your desk, not delivered to the requester",
        })));
    }
    let about_task = session_task(ctx, session).map(|(id, _)| id);
    let mut extra = crate::coordination::typed::payload_fields(
        Some("result"),
        crate::coordination::typed::Urgency::Normal,
        about_task.as_deref(),
    );
    extra.insert("canvas".into(), card.clone());
    let saved = deliver_share(
        ctx,
        &db,
        session,
        target,
        (sender_kind, sender_id.as_str()),
        &body,
        about_task.as_deref(),
        extra,
        "canvas",
        &card,
    )?;
    Ok(ToolResult::success(json!({
        "event_id": saved.event_id,
        "thread_id": saved.thread_id,
        "to": target,
        "canvas": card,
        "link": link,
    })))
}

/// Post a share to its target: a group, a channel, the user or an agent.
#[allow(clippy::too_many_arguments)]
fn deliver_share(
    ctx: &ToolContext,
    db: &Store,
    session: &str,
    target: &str,
    sender: (&str, &str),
    body: &str,
    about_task: Option<&str>,
    mut extra: serde_json::Map<String, Value>,
    card_key: &str,
    card: &Value,
) -> Result<CoordinationEvent, ToolError> {
    let (sender_kind, sender_id) = sender;
    let sender_id = sender_id.to_string();
    let body = body.to_string();
    let about_task = about_task.map(str::to_string);
    let mut group_payload = serde_json::Map::new();
    group_payload.insert(card_key.to_string(), card.clone());
    Ok(if target.starts_with("group:") {
        let now = chrono::Utc::now().to_rfc3339();
        let ev = db
            .post_group_message_ex(
                target,
                (sender_kind, sender_id.as_str()),
                &body,
                &[],
                None,
                &Uuid::new_v4().to_string(),
                &now,
                Some(Value::Object(group_payload)),
            )
            .map_err(|e| {
                ToolError::msg(format!(
                    "share artifact to group: {e}; `to` must name a group you belong to"
                ))
            })?;
        crate::session::emit_device_event(json!({
            "kind": "coordination_event",
            "event": ev.clone(),
        }));
        ev
    } else if let Some(raw_ch) = target.strip_prefix("channel:") {
        crate::coordination::reach::deliver_channel(
            db,
            (sender_kind, &sender_id),
            raw_ch.trim(),
            &body,
            Some(session),
            ctx.lane_origin().map(|(_, lane)| lane),
            about_task.as_deref(),
            extra,
        )
        .map_err(ToolError::msg)?
    } else if target == "human" {
        extra.insert("channel".into(), json!("chat"));
        if sender_kind == "agent" && sender_id != crate::lead::SESSION_ID {
            crate::coordination::reach::apply_outbound_human(db, &sender_id, &body, &mut extra);
        }
        let key = Uuid::new_v4().to_string();
        let ev = db
            .send_direct_message_typed(
                (sender_kind, &sender_id),
                ("human", crate::coordination::LOCAL_HUMAN_ID),
                &body,
                &key,
                &chrono::Utc::now().to_rfc3339(),
                Some(session),
                ctx.lane_origin().map(|(_, lane)| lane),
                about_task.as_deref(),
                extra,
            )
            .map_err(|e| ToolError::msg(format!("share artifact: {e}")))?;
        crate::session::emit_device_event(json!({
            "kind": "coordination_event",
            "event": ev.clone(),
        }));
        ev
    } else {
        match db
            .get_agent(target)
            .map_err(|e| ToolError::msg(format!("look up agent: {e}")))?
        {
            None => {
                return Err(ToolError::msg(format!(
                    "unknown target `{target}`; supported targets are `human`, a directory agent id, `channel:chat`, or `channel:push`"
                )));
            }
            Some(agent) if agent.status == crate::coordination::types::AgentStatus::Disabled => {
                return Err(ToolError::msg(format!("agent `{target}` is disabled")));
            }
            Some(_) => {}
        }
        let key = Uuid::new_v4().to_string();
        let ev = db
            .send_direct_message_typed(
                (sender_kind, &sender_id),
                ("agent", target),
                &body,
                &key,
                &chrono::Utc::now().to_rfc3339(),
                Some(session),
                ctx.lane_origin().map(|(_, lane)| lane),
                about_task.as_deref(),
                extra,
            )
            .map_err(|e| ToolError::msg(format!("share artifact: {e}")))?;
        crate::session::emit_device_event(json!({
            "kind": "coordination_event",
            "event": ev.clone(),
        }));
        ev
    })
}

fn artifact_delivery_error(
    error: StoreError,
    request: &str,
    target: &str,
    artifact: &Value,
) -> ToolError {
    let actions = vec![crate::actionable::next_action(
        "loose.list",
        json!({"detail":"compact","limit":50}),
        "read the request's current state and version before binding or retrying delivery",
    )];
    let details = || {
        json!({
            "request_id": request,
            "to": target,
            "artifact_id": artifact.get("id").cloned().unwrap_or(Value::Null),
            "artifact_version": artifact.get("version").cloned().unwrap_or(Value::Null),
        })
    };
    match error {
        StoreError::Sqlite(rusqlite::Error::InvalidParameterName(message)) => {
            ToolError::actionable(
                ActionableError::new(
                    "artifact_delivery_mismatch",
                    format!("artifact delivery not confirmed; the request stays open unless already delivered: {message}"),
                )
                .field("request_id")
                .retryable(false)
                .allowed_next_actions(actions)
                .correlation_id(crate::actionable::new_correlation_id())
                .details(details()),
            )
        }
        StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows) => ToolError::actionable(
            ActionableError::new(
                "artifact_delivery_request_not_found",
                "artifact delivery not confirmed; the request stays open unless already delivered: no matching tracked request belongs to this desk",
            )
            .field("request_id")
            .retryable(false)
            .allowed_next_actions(actions)
            .correlation_id(crate::actionable::new_correlation_id())
            .details(details()),
        ),
        other => {
            let mut error = crate::actionable::store_error(
                other,
                "tracked artifact delivery",
                Some(details()),
            );
            error.message = format!(
                "artifact delivery not confirmed; the request stays open unless already delivered. {}",
                error.message
            );
            ToolError::actionable(error)
        }
    }
}

#[derive(Deserialize)]
struct UploadFileArgs {
    path: String,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    artifact_id: Option<String>,
}

/// Keep a file or folder as an artifact version of this session. Nothing is sent or shown.
async fn upload_artifact(
    session: &str,
    path: std::path::PathBuf,
    title: Option<String>,
    id: Option<String>,
) -> Result<ToolResult, ToolError> {
    let (owner, raw) = (session.to_string(), path.display().to_string());
    let stored = tokio::task::spawn_blocking(move || {
        crate::artifacts::present(&owner, &path, title.as_deref(), id.as_deref(), None)
    })
    .await
    .map_err(|e| ToolError::msg(format!("upload: {e}")))?
    .map_err(|e| ToolError::msg(format!("cannot upload `{raw}`: {e}")))?;
    let mut out = json!({
        "ref": format!("artifact:{session}/{}@{}", stored.artifact.id, stored.version),
        "artifact_id": stored.artifact.id,
        "version": stored.version,
        "title": stored.artifact.title,
        "unchanged": stored.unchanged,
    });
    if !stored.broken.is_empty() {
        out["broken_references"] = json!(stored.broken);
    }
    Ok(ToolResult::success(out))
}

pub struct UploadFileTool;

#[async_trait]
impl Tool for UploadFileTool {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "upload_file".into(),
            description: "Store a file and return its ref for a message item.".into(),
            input_schema: schema(
                json!({
                    "path": {"type": "string"},
                    "title": {"type": "string"},
                    "artifact_id": {"type": "string"}
                }),
                &["path"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: UploadFileArgs =
            serde_json::from_value(arguments).map_err(|e| ToolError::msg(e.to_string()))?;
        let path = ctx.workspace_root().join(args.path.trim());
        let name = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        let given = |text: Option<String>| text.filter(|text| !text.trim().is_empty());
        let (title, artifact_id) = (given(args.title), given(args.artifact_id));
        let folder = path.is_dir();
        if folder && std::fs::read_dir(&path).is_ok_and(|mut files| files.next().is_none()) {
            return Err(ToolError::msg(format!(
                "cannot upload `{}`: the folder is empty",
                args.path.trim()
            )));
        }
        let as_artifact = folder || title.is_some() || artifact_id.is_some();
        let source = path.clone();
        let check = move || {
            let meta = std::fs::metadata(&path).map_err(|e| e.to_string())?;
            if !meta.is_file() || meta.len() == 0 {
                return Err("not a file with content".to_string());
            }
            if meta.len() > crate::scratch::MAX_UPLOAD_FILE_BYTES as u64 {
                return Err("over the 1 GB upload limit".to_string());
            }
            if as_artifact {
                return Ok(None);
            }
            let bytes = std::fs::read(&path).map_err(|e| e.to_string())?;
            let ext = crate::scratch::upload_ext(path.to_str(), "bin");
            let stored = crate::scratch::store_upload(&bytes, ext).map_err(|e| e.message)?;
            let reference = crate::scratch::upload_ref(&stored).ok_or("upload was not stored")?;
            Ok(Some((reference, bytes.len())))
        };
        let uploaded = if folder {
            None
        } else {
            tokio::task::spawn_blocking(check)
                .await
                .map_err(|e| ToolError::msg(format!("upload: {e}")))?
                .map_err(|e| ToolError::msg(format!("cannot upload `{}`: {e}", args.path.trim())))?
        };
        let Some((reference, size)) = uploaded else {
            let session = ctx
                .durable_session_id()
                .filter(|session| !session.trim().is_empty())
                .ok_or_else(|| ToolError::msg("an artifact needs a durable session"))?;
            return upload_artifact(session, source, title, artifact_id).await;
        };
        Ok(ToolResult::success(
            json!({"ref": reference, "name": name, "size": size}),
        ))
    }
}

pub struct ShareArtifactTool;

#[async_trait]
impl Tool for ShareArtifactTool {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "share_artifact".into(),
            description:
                "Share a file, artifact or canvas once in the requested chat. The card is delivery."
                    .into(),
            input_schema: schema(
                json!({
                    "artifact_id": {"type": "string"},
                    "path": {"type": "string", "description":"File path or canvas:<id>."},
                    "title": {"type": "string", "description":"Card label, e.g. Latest Android APK."},
                    "to": {"type": "string", "description": "`human`, agent id, `group:<id>`, or `channel:<id>`"},
                    "note": {"type": "string", "description":"Optional. Put any essential caveat in the chat reply."},
                    "session": {"type": "string"},
                    "request_id": {"type":"string","description":"Open Thread ID. Bind via loose.update, or pass its version as request_version."},
                    "request_version": {"type":"integer"},
                    "version": {"type":"integer","minimum":1,"description":"Exact version; needed with request_id"}
                }),
                &["to"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: ShareArtifactArgs =
            serde_json::from_value(arguments).map_err(|e| ToolError::msg(e.to_string()))?;
        let artifact_id = args
            .artifact_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let path = args
            .path
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let title = args
            .title
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let target = bare_address(&args.to);
        if target.is_empty() {
            return Err(ToolError::msg("to must not be empty"));
        }
        let session = ctx
            .durable_session_id()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| ToolError::msg("present.share requires a durable session"))?;
        if args.request_id.is_some() {
            desk_agent(ctx)?;
            if artifact_id.is_none_or(|id| id.starts_with("canvas:"))
                || path.is_some()
                || args.version.is_none_or(|v| v == 0)
            {
                return Err(ToolError::msg(
                    "request_id requires an existing artifact_id and its exact version",
                ));
            }
        } else if args.request_version.is_some() {
            return Err(crate::actionable::invalid_input(
                "artifact_request_required",
                "request_version is the current version of the request named by request_id",
                "request_id",
                vec![crate::actionable::next_action(
                    "loose.list",
                    json!({"detail":"compact"}),
                    "find the request and its version",
                )],
            ));
        } else if args.version.is_some() {
            return Err(ToolError::msg("version is used with request_id"));
        }
        if let Some(raw) = path.or(artifact_id).filter(|r| r.starts_with("canvas:")) {
            if artifact_id.is_some() && path.is_some() {
                return Err(ToolError::msg(
                    "provide either `artifact_id` or `path`, not both",
                ));
            }
            let (canvas_id, link) = canvas_share_ref(raw)?;
            return share_canvas(
                ctx,
                session,
                target,
                &canvas_id,
                &link,
                title,
                args.note.as_deref(),
            );
        }
        let mut shared_from: Option<String> = None;
        let artifact = match (artifact_id, path) {
            (Some(_), Some(_)) => {
                return Err(ToolError::msg(
                    "provide either `artifact_id` or `path`, not both",
                ));
            }
            (None, None) => {
                return Err(ToolError::msg("provide `artifact_id` or `path`"));
            }
            (Some(id), None) => {
                let source = artifact_source(ctx, session, args.session.as_deref())?;
                let artifact = crate::artifacts::get(&source, id).ok_or_else(|| {
                    crate::actionable::invalid_input(
                        "artifact_unknown",
                        format!("unknown artifact `{id}` in session `{source}`"),
                        "artifact_id",
                        vec![crate::actionable::simple_action(
                            "correct_input",
                            "pass the artifact's id and the session that presented it",
                        )],
                    )
                })?;
                if source != session {
                    shared_from = Some(source);
                }
                artifact
            }
            (None, Some(raw_path)) => {
                let resolved = if std::path::Path::new(raw_path).is_absolute() {
                    std::path::PathBuf::from(raw_path)
                } else {
                    ctx.workspace_root().join(raw_path)
                };
                if !resolved.exists() {
                    return Err(ToolError::msg(format!("file `{raw_path}` does not exist")));
                }
                crate::artifacts::present(session, &resolved, title, None, None)
                    .map_err(ToolError::msg)?
                    .artifact
            }
        };
        let mut artifact = artifact;
        if let Some(version) = args.version {
            let stored: Vec<u32> = artifact.versions.iter().map(|v| v.n).collect();
            artifact.versions.retain(|v| v.n == version);
            if artifact.versions.is_empty() {
                return Err(crate::actionable::invalid_input(
                    "artifact_version_missing",
                    format!(
                        "artifact `{}` has no version {version}; stored versions: {stored:?}",
                        artifact.id
                    ),
                    "version",
                    vec![crate::actionable::simple_action(
                        "correct_input",
                        "pass the exact version you checked",
                    )],
                ));
            }
        }
        // title labels this share, not the underlying artifact or its selected version.
        if let Some(title) = title {
            artifact.title = title.to_owned();
        }
        let artifact_payload =
            artifact_payload(shared_from.as_deref().unwrap_or(session), &artifact).ok_or_else(
                || ToolError::msg(format!("artifact `{}` has no versions", artifact.id)),
            )?;
        let artifact_ref = format!(
            "artifact:{}/{}{}",
            artifact_payload["session"].as_str().unwrap_or(session),
            artifact.id,
            artifact_payload["version"]
                .as_u64()
                .map(|v| format!("@{v}"))
                .unwrap_or_default()
        );
        let body = args
            .note
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&artifact.title)
            .to_string();

        let db = db(ctx)?;
        let (sender_kind, sender_id) = actor(ctx)?;
        if let Some(request) = args.request_id.as_deref() {
            let secret = artifact_signing_secret();
            let readable = |link: &Value| artifact_download_readable(&secret, link);
            if !readable(&artifact_payload["url"]) {
                return Err(crate::actionable::invalid_input(
                    "artifact_version_unreadable",
                    "the exact artifact version is not readable; no new delivery was recorded",
                    "version",
                    vec![crate::actionable::simple_action(
                        "present_again",
                        "present the file again and share the new version",
                    )],
                ));
            }
            let source = shared_from.unwrap_or_else(|| session.to_string());
            let intact = tokio::task::spawn_blocking(move || {
                let version = artifact.latest()?;
                crate::artifacts::version_intact(&source, &artifact.id, version)
            })
            .await
            .map_err(|e| ToolError::msg(format!("check artifact: {e}")))?;
            let exact = crate::coordination::loose_ends::ExactShare {
                request_version: args.request_version,
                intact,
            };
            let now = now_rfc3339();
            let mut attempt = 0;
            let (event, replay, refreshed) = loop {
                match db.deliver_open_thread_artifact(
                    request,
                    &sender_id,
                    target,
                    &body,
                    &artifact_payload,
                    exact,
                    &now,
                    readable,
                ) {
                    Ok(receipt) => break receipt,
                    Err(StoreError::Sqlite(rusqlite::Error::SqliteFailure(err, _)))
                        if matches!(
                            err.code,
                            rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                        ) && attempt < 2 =>
                    {
                        attempt += 1;
                        tokio::time::sleep(std::time::Duration::from_millis(100 * attempt)).await;
                    }
                    Err(err) => {
                        return Err(artifact_delivery_error(
                            err,
                            request,
                            target,
                            &artifact_payload,
                        ));
                    }
                }
            };
            if !replay || refreshed {
                if !replay && event.event_type == "direct_message.sent" {
                    let _ = db.note_agent_last_message(&sender_id, &body, &now, "agent");
                }
                crate::session::emit_device_event(
                    json!({"kind": "coordination_event", "event": event}),
                );
            }
            let delivered = match &event.payload["artifact"] {
                Value::Null => &artifact_payload, // delivered as an attached item
                card => card,
            };
            let delivered_ref =
                artifact_ref_from_payload(delivered).unwrap_or_else(|| artifact_ref.clone());
            return Ok(ToolResult::success(json!({
                "event_id":event.event_id, "thread_id":event.thread_id, "artifact":delivered, "ref":delivered_ref,
                "request_id":request, "request_closed":true, "replayed":replay, "link_refreshed":refreshed,
            })));
        }
        let to_user = target == "human" || matches!(target, "channel:chat" | "channel:push");
        if to_user && crate::coordination::origin::managing_desk(&db, session).is_some() {
            mirror_artifact_to_desk(&db, session, &artifact);
            return Ok(ToolResult::success(json!({
                "to": "desk",
                "artifact": artifact_payload,
                "ref": artifact_ref,
                "note": "available to your desk, not delivered to the requester",
            })));
        }
        let about_task = session_task(ctx, session).map(|(id, _)| id);
        let mut extra = crate::coordination::typed::payload_fields(
            Some("result"),
            crate::coordination::typed::Urgency::Normal,
            about_task.as_deref(),
        );
        extra.insert("artifact".into(), artifact_payload.clone());

        let saved = deliver_share(
            ctx,
            &db,
            session,
            target,
            (sender_kind, sender_id.as_str()),
            &body,
            about_task.as_deref(),
            extra,
            "artifact",
            &artifact_payload,
        )?;

        Ok(ToolResult::success(json!({
            "event_id": saved.event_id,
            "thread_id": saved.thread_id,
            "to": target,
            "artifact": artifact_payload,
            "ref": artifact_ref,
        })))
    }
}

#[derive(Deserialize)]
struct ChatsArgs {
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    detail: Option<String>,
    #[serde(default)]
    byte_budget: Option<usize>,
}

fn compact_chat_row(row: &Value) -> Value {
    let mut compact = row.clone();
    if let Some(object) = compact.as_object_mut()
        && let Some(title) = object
            .get("title")
            .and_then(Value::as_str)
            .map(str::to_string)
    {
        let (title, clipped) = clip_chars(&title, 72);
        object.insert("title".into(), json!(title));
        if clipped {
            object.insert("title_clipped".into(), json!(true));
        }
    }
    compact
}

/// The kind of chat thread an id names: a `direct:` thread, a group thread or
/// a task room. `None` for anything else, the shared board room included.
fn chat_thread_kind(db: &Store, thread_id: &str) -> Option<&'static str> {
    if thread_id.starts_with("direct:") {
        return Some("direct");
    }
    if db.get_group(thread_id).ok().flatten().is_some() {
        return Some("group");
    }
    if db.get_task_by_thread(thread_id).ok().flatten().is_some() {
        return Some("task");
    }
    None
}

/// The `last` preview on a `chats` row: who wrote the newest event and the
/// start of its body, plus the event's sequence and time for sorting.
fn chat_preview(db: &Store, thread_id: &str) -> (u64, Option<String>, Option<Value>) {
    let event = db
        .events_before(thread_id, i64::MAX as u64, 1)
        .ok()
        .and_then(|mut events| events.pop());
    match event {
        Some(event) => {
            let body: String = event
                .payload
                .get("body")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .chars()
                .take(160)
                .collect();
            (
                event.sequence,
                Some(event.created_at.clone()),
                Some(json!({
                    "from": format!("{}:{}", event.actor_kind, event.actor_id),
                    "body": body,
                })),
            )
        }
        None => (0, None, None),
    }
}

/// Every chat thread the calling actor belongs to: direct conversations
/// (the human's included), group threads it is a member of, and the rooms of
/// open tasks it is seated on. Lead sees every group and open task.
pub struct Chats;
#[async_trait]
impl Tool for Chats {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "chats".into(),
            description: "List direct/group/task chats, newest first. Default is a bounded page with keyset next_cursor; detail=all preserves legacy rows. Open one with read_chat.".into(),
            input_schema: schema(
                json!({
                    "kind": {"type": "string", "enum": ["direct", "group", "task"]},
                    "cursor": {"type": "string"},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100},
                    "detail": {"type": "string", "enum": ["summary", "compact", "full", "all"]},
                    "byte_budget": {"type": "integer", "minimum": 512, "maximum": 65536}
                }),
                &[],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: ChatsArgs =
            serde_json::from_value(arguments).map_err(|e| ToolError::msg(e.to_string()))?;
        let only = match args
            .kind
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
        {
            None => None,
            Some(kind @ ("direct" | "group" | "task")) => Some(kind),
            Some(other) => {
                return Err(crate::actionable::invalid_input(
                    "coordination_invalid_chat_kind",
                    format!("unknown kind `{other}`; use direct, group or task"),
                    "kind",
                    vec![crate::actionable::simple_action(
                        "retry_with_valid_kind",
                        "use direct, group, task, or omit kind",
                    )],
                ));
            }
        };
        let detail = read_detail(
            args.detail.as_deref(),
            "read.chats",
            json!({"detail":"all"}),
        )?;
        let (actor_kind, actor_id) = actor(ctx)?;
        let db = db(ctx)?;
        let lead = ctx.is_lead() || actor_id == crate::lead::SESSION_ID;
        let mut rows: Vec<(String, Value)> = Vec::new();

        if only.is_none() || only == Some("direct") {
            for thread in db
                .list_direct_threads(actor_kind, &actor_id)
                .map_err(|error| {
                    ToolError::actionable(crate::actionable::store_error(
                        error,
                        "read.chats direct list",
                        Some(json!({"actor": format!("{actor_kind}:{actor_id}")})),
                    ))
                })?
            {
                let (sequence, at, last) = chat_preview(&db, &thread.thread_id);
                let last_at = at.unwrap_or_else(|| thread.created_at.clone());
                let last_sequence = if sequence > 0 {
                    sequence
                } else {
                    thread.last_sequence.max(0) as u64
                };
                rows.push((
                    last_at.clone(),
                    json!({
                        "thread_id": thread.thread_id,
                        "kind": "direct",
                        "title": thread.peer_id,
                        "peer": format!("{}:{}", thread.peer_kind, thread.peer_id),
                        "unread": thread.unread,
                        "last_sequence": last_sequence,
                        "last_at": last_at,
                        "last": last,
                    }),
                ));
            }
        }

        if only.is_none() || only == Some("group") {
            for group in db.list_groups(false).map_err(|error| {
                ToolError::actionable(crate::actionable::store_error(
                    error,
                    "read.chats group list",
                    Some(json!({"actor": format!("{actor_kind}:{actor_id}")})),
                ))
            })? {
                if !lead
                    && !group
                        .members
                        .iter()
                        .any(|m| m.kind == "agent" && m.id == actor_id)
                {
                    continue;
                }
                let (sequence, at, last) = chat_preview(&db, &group.id);
                let last_at = at.unwrap_or_else(|| group.created_at.clone());
                rows.push((
                    last_at.clone(),
                    json!({
                        "thread_id": group.id,
                        "kind": "group",
                        "title": group.title,
                        "status": group.status,
                        "last_sequence": sequence,
                        "last_at": last_at,
                        "last": last,
                    }),
                ));
            }
        }

        if only.is_none() || only == Some("task") {
            let tasks = db
                .list_open_tasks((!lead).then_some(actor_id.as_str()))
                .map_err(|error| {
                    ToolError::actionable(crate::actionable::store_error(
                        error,
                        "read.chats task list",
                        Some(json!({"actor": format!("{actor_kind}:{actor_id}")})),
                    ))
                })?;
            for task in tasks {
                let (sequence, at, last) = chat_preview(&db, &task.thread_id);
                let last_at = at.unwrap_or_else(|| task.created_at.clone());
                rows.push((
                    last_at.clone(),
                    json!({
                        "thread_id": task.thread_id,
                        "kind": "task",
                        "title": task.title,
                        "last_sequence": sequence,
                        "last_at": last_at,
                        "last": last,
                    }),
                ));
            }
        }

        rows.sort_by(|a, b| {
            b.0.cmp(&a.0).then_with(|| {
                a.1.get("thread_id")
                    .and_then(Value::as_str)
                    .cmp(&b.1.get("thread_id").and_then(Value::as_str))
            })
        });
        let mut rows: Vec<Value> = rows.into_iter().map(|(_, row)| row).collect();
        if let Some(cursor) = args.cursor.as_deref() {
            let parts = decode_keyset_cursor(cursor, 2)?;
            let (cursor_at, cursor_id) = (parts[0].as_str(), parts[1].as_str());
            rows.retain(|row| {
                let at = row
                    .get("last_at")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let id = row
                    .get("thread_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                at < cursor_at || (at == cursor_at && id > cursor_id)
            });
        }
        let explicit_budget = args.byte_budget.map(|budget| budget.clamp(512, 65_536));
        let unpaged_legacy = detail == ReadDetail::All
            && args.cursor.is_none()
            && args.limit.is_none()
            && explicit_budget.is_none();
        let total_after_cursor = rows.len();
        let limit = args.limit.unwrap_or(30).clamp(1, 100);
        let visible = if unpaged_legacy {
            rows
        } else {
            rows.into_iter().take(limit).collect()
        };
        let projected: Vec<Value> = visible
            .iter()
            .map(|row| match detail {
                ReadDetail::Compact => compact_chat_row(row),
                ReadDetail::All => row.clone(),
            })
            .collect();
        let budget = match (detail, explicit_budget) {
            (_, Some(budget)) => Some(budget),
            (ReadDetail::Compact, None) => Some(COMPACT_READ_BYTES),
            (ReadDetail::All, None) => None,
        };
        let (chats, consumed) = match budget {
            Some(budget) => take_within_budget(&projected, budget),
            None => (projected, visible.len()),
        };
        let next_cursor = if consumed < total_after_cursor {
            visible.get(consumed.saturating_sub(1)).and_then(|row| {
                let at = row.get("last_at").and_then(Value::as_str)?;
                let id = row.get("thread_id").and_then(Value::as_str)?;
                Some(encode_keyset_cursor(&[at, id]))
            })
        } else {
            None
        };
        let mut out = json!({
            "actor": format!("{actor_kind}:{actor_id}"),
            "chats": chats,
            "next_cursor": next_cursor,
            "detail": detail.as_str(),
            "returned": consumed,
        });
        if let (Some(object), Some(budget)) = (out.as_object_mut(), budget) {
            object.insert("byte_budget".into(), json!(budget));
        }
        Ok(ToolResult::success(out))
    }
}

#[derive(Deserialize)]
struct ReadChatArgs {
    thread_id: String,
    #[serde(default)]
    after_sequence: Option<u64>,
    #[serde(default)]
    limit: Option<u32>,
    #[serde(default)]
    detail: Option<String>,
    #[serde(default)]
    unread: bool,
}

/// Must fit the 20,000 bytes a desk shell shows, or posts count as opened unseen.
const UNREAD_PAGE_BYTES: usize = 14_000;

/// The posts this desk was never shown, whole and oldest first.
fn unread_page(
    ctx: &ToolContext,
    db: &Store,
    thread_id: &str,
    args: &ReadChatArgs,
) -> Result<Value, ToolError> {
    let agent = question_owner(ctx)
        .map_err(|_| ToolError::msg("only the agent's own desk has unread channels"))?;
    let mode = db
        .unread_mode(&agent)
        .map_err(|e| ToolError::msg(format!("read unread mode: {e}")))?;
    if mode != crate::coordination::unread::UnreadMode::On {
        return Err(ToolError::actionable(
            ActionableError::new(
                "unread_not_on",
                "Unread is not turned on for you. Read the thread without `unread`",
            )
            .field("unread")
            .allowed_next_actions(vec![crate::actionable::next_action(
                "read.thread",
                json!({"thread_id": thread_id}),
                "read the newest posts",
            )]),
        ));
    }
    let page = db
        .group_unread_page(
            &agent,
            thread_id,
            args.after_sequence.unwrap_or(0).min(i64::MAX as u64),
            args.limit.unwrap_or(100).clamp(1, 100) as usize,
            UNREAD_PAGE_BYTES,
        )
        .map_err(|e| crate::actionable::store_tool_error(e, "read unread posts", None))?;
    let messages: Vec<Value> = page
        .posts
        .iter()
        .map(|event| {
            let mut out = flatten_event_detail(event, ReadDetail::All);
            if let Some(standing) = page.standing.get(&event.event_id) {
                out["standing"] = json!(standing);
            }
            out
        })
        .collect();
    let mut out = json!({
        "thread_id": thread_id,
        "messages": messages,
        "still_unread_after_page": page.remaining,
    });
    if let Some(last) = page.posts.last().map(|e| e.sequence) {
        // The page holds every unread post from the cursor on, so nothing is skipped.
        let read = json!({"oldest_sequence": page.after + 1, "newest_sequence": last});
        note_opened(ctx, db, thread_id, &read, &[]);
        out["mark_through"] = json!(last);
    }
    Ok(out)
}

/// Read any chat thread — the general form of `read_agent_thread` and
/// `group_thread read`.
pub struct ReadChat;
#[async_trait]
impl Tool for ReadChat {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "read_chat".into(),
            description: "Read one chat thread (group, task room or direct), oldest first, by `thread_id`; read_agent_thread reads a direct thread by peer. Omit after_sequence for the most recent messages; pass it to page forward.".into(),
            input_schema: schema(
                json!({
                    "thread_id": {"type": "string"},
                    "after_sequence": {"type": "integer", "minimum": 0},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100},
                    "detail": {"type": "string", "enum": ["summary", "compact", "full", "all"]},
                    "unread": {"type": "boolean", "description": "a group's posts you were never shown, oldest first; then read.mark"}
                }),
                &["thread_id"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: ReadChatArgs =
            serde_json::from_value(arguments).map_err(|e| ToolError::msg(e.to_string()))?;
        let thread_id = args.thread_id.trim().to_string();
        if thread_id.is_empty() {
            return Err(ToolError::msg("thread_id must not be empty"));
        }
        let (actor_kind, actor_id) = actor(ctx)?;
        let db = db(ctx)?;
        if args.unread {
            return Ok(ToolResult::success(unread_page(
                ctx, &db, &thread_id, &args,
            )?));
        }
        let limit = args.limit.unwrap_or(20).clamp(1, 100);
        let detail = read_detail(
            args.detail.as_deref(),
            "read.thread",
            json!({"thread_id": thread_id, "detail":"all"}),
        )?;
        require_thread_access(&db, ctx, (actor_kind, actor_id.as_str()), &thread_id)?;
        let limit = since_last_look(&db, ctx, &thread_id, args.after_sequence, args.limit.map(u64::from))
            .map_or(limit, |news| (news.len() as u32).max(1));
        let mut page = thread_page(&db, &thread_id, args.after_sequence, limit, true, detail)?;
        let newest = page["newest_sequence"].as_u64().unwrap_or_default();
        read_tip(&db, ctx, &thread_id, newest, &mut page);
        page["thread_kind"] = json!(chat_thread_kind(&db, &thread_id).unwrap_or("room"));
        note_opened_page(ctx, &db, &thread_id, &page);
        Ok(ToolResult::success(page))
    }
}

pub(crate) fn stamp_origin(ctx: &ToolContext, mut payload: Value) -> Value {
    if let Some(session) = ctx.durable_session_id() {
        payload["origin_session"] = json!(session);
    }
    payload
}

pub fn add_desk_event_tools(registry: &mut ToolRegistry) {
    registry.insert(DeskEventList);
    registry.insert(DeskQuestions);
    registry.insert(WithdrawDeskQuestion);
    registry.insert(MarkChannelRead);
    registry.insert(DeskEventAck);
    registry.insert(DeskEventNoop);
    registry.insert(DeskEventDefer);
    registry.insert(DeskEventCreate);
    registry.insert(DeskEventHidden);
    registry.insert(DeskEventRelease);
    registry.insert(GroupRoleTool);
    registry.insert(DeskParallelismTool);
    registry.insert(DeskOverflowTool);
    registry.insert(DeskGuideTool);
}

/// Event ids from a comma-separated string or an array of strings.
pub(crate) fn parse_event_ids(value: &Value) -> Vec<String> {
    let mut ids: Vec<String> = match value {
        Value::String(s) => s.split(',').map(|p| p.trim().to_string()).collect(),
        Value::Array(items) => items
            .iter()
            .filter_map(Value::as_str)
            .flat_map(|s| s.split(','))
            .map(|p| p.trim().to_string())
            .collect(),
        _ => Vec::new(),
    };
    ids.retain(|id| !id.is_empty());
    ids.dedup();
    ids
}

fn desk_agent(ctx: &ToolContext) -> Result<String, ToolError> {
    let session = ctx
        .durable_session_id()
        .filter(|s| crate::session::is_inbox_session_id(s))
        .ok_or_else(|| ToolError::msg("desk events belong to a desk (inbox) session"))?;
    Ok(ctx
        .agent_id()
        .map(str::to_string)
        .unwrap_or_else(|| session.trim_start_matches("inbox-").to_string()))
}

fn event_json(e: &crate::coordination::desk_inbox::DeskEvent) -> Value {
    json!({
        "id": e.id,
        "kind": e.kind,
        "priority": e.priority,
        "mention": e.is_mention,
        "thread_id": e.thread_id,
        "reply_thread": e.reply_thread,
        "deadline_at": e.deadline_at,
        "summary": e.summary,
        "created_at": e.created_at,
        "updated_at": e.updated_at,
        "presented": e.presented_at.is_some(),
    })
}

fn deadline_from(args: &Value, required: bool) -> Result<Option<String>, ToolError> {
    if let Some(at) = args
        .get("deadline")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        return crate::coordination::desk_inbox::normalize_ts(at)
            .map(Some)
            .map_err(|e| ToolError::msg(e.to_string()));
    }
    let seconds = match (
        args.get("in_seconds").and_then(Value::as_i64),
        args.get("in_minutes").and_then(Value::as_i64),
    ) {
        (Some(s), _) => Some(s),
        (None, Some(m)) => Some(m.saturating_mul(60)),
        (None, None) => None,
    };
    match seconds {
        Some(s) if s < 1 => Err(ToolError::msg("in_seconds / in_minutes must be positive")),
        Some(s) => Ok(Some(
            (chrono::Utc::now() + chrono::Duration::seconds(s.min(366 * 86_400)))
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        )),
        None if required => Err(ToolError::msg(
            "give deadline (RFC 3339), in_minutes or in_seconds",
        )),
        None => Ok(None),
    }
}

fn ids_schema() -> Value {
    json!({
        "type": "string",
        "description": "event ids, comma-separated (an array of ids also works)"
    })
}

fn deadline_props(mut props: Value) -> Value {
    props["deadline"] = json!({"type": "string", "description": "RFC 3339 time"});
    props["in_minutes"] = json!({"type": "integer", "minimum": 1});
    props["in_seconds"] = json!({"type": "integer", "minimum": 1});
    props
}

fn question_owner(ctx: &ToolContext) -> Result<String, ToolError> {
    let agent = desk_agent(ctx)?;
    if ctx.lane_origin().is_some()
        || ctx.durable_session_id() != Some(format!("inbox-{agent}").as_str())
    {
        return Err(ToolError::msg(
            "only the owning desk can manage its questions",
        ));
    }
    Ok(agent)
}

pub struct DeskQuestions;
#[async_trait]
impl Tool for DeskQuestions {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "desk_questions".into(),
            description:
                "List your open human DM questions, oldest first. Continue using after_sequence. With `id`, show that one question and, if you withdrew it, its closure record."
                    .into(),
            input_schema: schema(
                json!({"id":{"type":"string"},"after_sequence":{"type":"integer","minimum":0}}),
                &[],
            ),
        }
    }
    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        let owner = question_owner(ctx)?;
        let row = |q: &crate::coordination::types::CoordinationEvent| {
            json!({"id":q.event_id, "thread_id":q.thread_id,
            "question":q.payload["body"],"task":q.payload["about_task"],"asked_at":q.created_at})
        };
        if let Some(id) = args["id"]
            .as_str()
            .map(str::trim)
            .filter(|id| !id.is_empty())
        {
            let (event, open, closure) = db(ctx)?
                .desk_question(&owner, id)
                .map_err(|e| crate::actionable::store_tool_error(e, "read question", None))?;
            let mut question = row(&event);
            question["open"] = json!(open);
            question["closure"] = json!(closure);
            return Ok(ToolResult::success(
                json!({"questions":[question],"next_after_sequence":null}),
            ));
        }
        let events = db(ctx)?
            .desk_questions_page(&owner, Some(11), args["after_sequence"].as_i64(), true)
            .map_err(|e| ToolError::msg(e.to_string()))?;
        let next = (events.len() > 10).then(|| events[9].sequence);
        let questions: Vec<_> = events.iter().take(10).map(row).collect();
        Ok(ToolResult::success(
            json!({"questions":questions,"next_after_sequence":next}),
        ))
    }
}

pub struct WithdrawDeskQuestion;
#[async_trait]
impl Tool for WithdrawDeskQuestion {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition { name: "withdraw_desk_question".into(), description: "Quietly withdraw your exact ordinary DM question only when its answer or a change of scope makes it unnecessary. Read the evidence first. Never substitute this for consent, re-ask, or clear due to age or unrelated activity.".into(),
            input_schema: schema(json!({"id":{"type":"string"},"evidence":{"type":"string","description":"message:<later human DM id> or task:<exact linked done/cancelled task id>"},"quote":{"type":"string","description":"For a message, quote the words answering or superseding this request, not attachment metadata.","maxLength":240},"reason":{"type":"string","maxLength":240}}), &["id","evidence","reason"]) }
    }
    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        let owner = question_owner(ctx)?;
        let val = |key: &str| args[key].as_str().unwrap_or("").trim();
        let status = db(ctx)?
            .withdraw_desk_question(
                &owner,
                val("id"),
                val("evidence"),
                val("quote"),
                val("reason"),
                &now_rfc3339(),
            )
            .map_err(|e| crate::actionable::store_tool_error(e, "withdraw question", None))?;
        if status == "withdrawn" {
            crate::session::emit_device_event(json!({"kind":"agent_attention","agent_id":owner}));
        }
        Ok(ToolResult::success(json!({"id":val("id"),"status":status})))
    }
}

pub struct MarkChannelRead;
#[async_trait]
impl Tool for MarkChannelRead {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "mark_channel_read".into(),
            description: "Move your group bookmark to post `through`. Later posts stay unread. It answers and settles nothing.".into(),
            input_schema: schema(
                json!({
                    "thread_id": {"type": "string"},
                    "through": {"type": "integer", "minimum": 0},
                    "skip": {"type": "boolean"}
                }),
                &["thread_id", "through"],
            ),
        }
    }
    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        let agent = question_owner(ctx)
            .map_err(|_| ToolError::msg("only the agent's own desk can mark a channel read"))?;
        let thread_id = args["thread_id"].as_str().unwrap_or("").trim();
        let through = args["through"]
            .as_u64()
            .filter(|n| i64::try_from(*n).is_ok())
            .ok_or_else(|| {
                ToolError::msg("`through` is required: the sequence of the last post you read")
            })?;
        let skip = args["skip"].as_bool().unwrap_or(false);
        let mark = db(ctx)?
            .mark_group_read_through(&agent, thread_id, through, skip)
            .map_err(|e| crate::actionable::store_tool_error(e, "mark channel read", None))?;
        eprintln!(
            "[unread] mark agent={agent} group={thread_id} through={} moved={} marked={} skipped={} skipped_from_user={}",
            mark.read_through, mark.moved, mark.marked, mark.skipped, mark.skipped_from_user
        );
        Ok(ToolResult::success(json!(mark)))
    }
}

pub struct DeskEventList;
#[async_trait]
impl Tool for DeskEventList {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "desk_event_list".into(),
            description:
                "Your open desk events, most pressing first: mentions, then priority, then age."
                    .into(),
            input_schema: schema(
                json!({"limit": {"type": "integer", "minimum": 1, "maximum": 100}}),
                &[],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        let agent = desk_agent(ctx)?;
        let limit = args
            .get("limit")
            .and_then(Value::as_u64)
            .unwrap_or(30)
            .clamp(1, 100) as u32;
        let events = db(ctx)?
            .list_open_desk_events(&agent, limit)
            .map_err(|e| ToolError::msg(format!("list events: {e}")))?;
        Ok(ToolResult::success(json!({
            "events": events.iter().map(event_json).collect::<Vec<_>>(),
        })))
    }
}

async fn settle_events(
    ctx: &ToolContext,
    args: &Value,
    resolution: &str,
) -> Result<ToolResult, ToolError> {
    let agent = desk_agent(ctx)?;
    let ids = parse_event_ids(
        args.get("ids")
            .or_else(|| args.get("id"))
            .unwrap_or(&Value::Null),
    );
    if ids.is_empty() {
        return Err(ToolError::msg(
            "ids is required (comma-separated or an array)",
        ));
    }
    let db = db(ctx)?;
    let now = now_rfc3339();
    let settled = if resolution == "ack" {
        db.ack_desk_events(&agent, &ids, &now)
    } else {
        db.resolve_desk_events(&agent, &ids, resolution, &now)
    }
    .map_err(|e| ToolError::msg(format!("{resolution} events: {e}")))?;
    let done: Vec<&str> = settled.iter().map(|e| e.id.as_str()).collect();
    let unknown: Vec<&String> = ids
        .iter()
        .filter(|id| !done.contains(&id.as_str()))
        .collect();
    Ok(ToolResult::success(json!({
        "resolution": resolution,
        "settled": done,
        "not_open": unknown,
    })))
}

pub struct DeskEventAck;
#[async_trait]
impl Tool for DeskEventAck {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "desk_event_ack".into(),
            description: "Mark desk events handled. re=<id> on any other call does the same once that call succeeds.".into(),
            input_schema: schema(json!({"ids": ids_schema()}), &["ids"]),
        }
    }

    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        settle_events(ctx, &args, "ack").await
    }
}

pub struct DeskEventNoop;
#[async_trait]
impl Tool for DeskEventNoop {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "desk_event_noop".into(),
            description: "Close desk events that need nothing from you. A noop on an approval or question still lets the daemon's fallback notice reach the user.".into(),
            input_schema: schema(json!({"ids": ids_schema()}), &["ids"]),
        }
    }

    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        settle_events(ctx, &args, "noop").await
    }
}

pub struct DeskEventDefer;
#[async_trait]
impl Tool for DeskEventDefer {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "desk_event_defer".into(),
            description: "Push a desk event back: it stays open and is presented again at the deadline. An event presented 3 times cannot be deferred again, and a second defer past the soft turn limit follows your `desk.overflow` policy instead.".into(),
            input_schema: schema(deadline_props(json!({"id": {"type": "string"}})), &["id"]),
        }
    }

    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        let agent = desk_agent(ctx)?;
        let id = args
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ToolError::msg("id is required"))?;
        let deadline = deadline_from(&args, true)?.unwrap_or_default();
        let db = db(ctx)?;
        let now = now_rfc3339();
        let open = db
            .get_desk_event(&agent, id)
            .map_err(|e| ToolError::msg(format!("read event: {e}")))?
            .filter(|e| e.resolved_at.is_none())
            .ok_or_else(|| ToolError::msg(format!("no open event `{id}`")))?;
        if let Some(route) = crate::coordination::desk_inbox::overflow_route(&open) {
            return Err(ToolError::msg(overflow_refusal(route, id)));
        }
        let budget_spent = open.attempts >= DEFER_BUDGET;
        if db.desk_cap_pressure(&agent).unwrap_or(false) {
            let count = db
                .note_cap_defer(&agent, id, &now)
                .map_err(|e| ToolError::msg(format!("count defer: {e}")))?
                .unwrap_or(0);
            if count >= OVERFLOW_AFTER_DEFERS {
                let policy = db
                    .desk_overflow_policy(&agent)
                    .map_err(|e| ToolError::msg(format!("read overflow policy: {e}")))?;
                if policy != "defer" {
                    return route_overflow(ctx, &db, &agent, &open, &policy, &now).await;
                }
            }
        }
        if budget_spent {
            return Err(ToolError::msg(format!(
                "Not deferred: `{id}` has been presented {} times. Settle it now: answer or delegate it with re={id}, or event.noop it.",
                open.attempts
            )));
        }
        let event = db
            .defer_desk_event(&agent, id, &deadline, &now)
            .map_err(|e| ToolError::msg(format!("defer event: {e}")))?
            .ok_or_else(|| ToolError::msg(format!("no open event `{id}`")))?;
        Ok(ToolResult::success(json!({"event": event_json(&event)})))
    }
}

const OVERFLOW_AFTER_DEFERS: i64 = 2;
const DEFER_BUDGET: i64 = 3;
const HANDOFF_SUMMARY_CHARS: usize = 600;

fn overflow_refusal(route: &str, id: &str) -> String {
    match route {
        "delegate" => format!(
            "Not deferred: overflow policy `delegate` routes `{id}` to work. For a confirmed follow-up to an active task you created, add it with `task.checklist ... re={id}`. Otherwise use `session.create` then `task.start ... re={id}`."
        ),
        _ => format!(
            "Not deferred: overflow policy `answer` requires an answer to `{id}` now. Reply with re={id}, or event.noop if it needs nothing."
        ),
    }
}

/// What a report event is about, said up front so no later clip can cut it.
fn handoff_report(db: &Store, event: &crate::coordination::desk_inbox::DeskEvent) -> String {
    let status = event.payload["kind"].as_str().unwrap_or("unknown");
    let is_report = event.kind == "task_report" && status != crate::coordination::BLOCKER;
    let Some(id) = event.payload["task_id"].as_str().filter(|_| is_report) else {
        return String::new();
    };
    let title = db
        .get_task(id)
        .ok()
        .flatten()
        .map_or_else(|| id.to_string(), |t| crate::attachments::fit(&t.title, 100, str::to_string));
    format!(" It reports [{title}](task:{id}) with status {status}.")
}

/// Routes an event a desk keeps deferring under cap pressure, per its overflow policy.
async fn route_overflow(
    ctx: &ToolContext,
    db: &Store,
    agent: &str,
    event: &crate::coordination::desk_inbox::DeskEvent,
    policy: &str,
    now: &str,
) -> Result<ToolResult, ToolError> {
    if policy == "lead" {
        let thread = event.reply_thread.as_deref().or(event.thread_id.as_deref());
        let summary: String = event.summary.chars().take(HANDOFF_SUMMARY_CHARS).collect();
        let report = handoff_report(db, event);
        let waiting = if event.payload.get("awaits_reply").and_then(Value::as_bool) == Some(true) {
            " The user is waiting."
        } else {
            ""
        };
        let place = thread
            .map(|t| format!(" in [thread](thread:{t})"))
            .unwrap_or_default();
        let body = format!(
            "Overflow handoff from {agent}: its desk hit the turn cap and deferred event `{}` ({}) twice.{report}{waiting} Please answer or route it{place}.\n\n{summary}",
            event.id, event.kind
        );
        SendAgentMessage
            .execute(
                ctx,
                json!({"to": crate::lead::SESSION_ID, "kind": "handoff_note", "body": body}),
            )
            .await?;
        db.resolve_desk_events(agent, std::slice::from_ref(&event.id), "escalated", now)
            .map_err(|e| ToolError::msg(format!("settle event: {e}")))?;
        return Ok(ToolResult::success(json!({
            "routed": "lead",
            "event_id": event.id,
            "note": "Handed to Lead with the event context; it is settled on your desk.",
        })));
    }
    let mut kept_because = None;
    if policy == "delegate" {
        match delegate_overflow(ctx, db, agent, event, now).await {
            Ok(result) => return Ok(result),
            Err(reason) => kept_because = Some(reason),
        }
    }
    let routed = db
        .route_desk_event(agent, &event.id, policy, now)
        .map_err(|e| ToolError::msg(format!("route event: {e}")))?
        .ok_or_else(|| ToolError::msg(format!("no open event `{}`", event.id)))?;
    let mut out = json!({
        "routed": policy,
        "event": event_json(&routed),
        "note": format!("Not deferred: it returns at the start of your next turn marked overflow={policy}, and further defers are refused. End this turn now."),
    });
    if let Some(reason) = kept_because {
        out["not_started"] = json!(reason);
    }
    Ok(ToolResult::success(out))
}

enum OverflowPlace {
    Task(Box<crate::coordination::Task>, String),
    Home(std::path::PathBuf),
}

fn is_work_session(id: &str) -> bool {
    !id.trim().is_empty()
        && !crate::session::is_inbox_session_id(id)
        && !crate::lead::is_session_id(id)
}

/// A reviewer or a not-yet-accepted seat does not own the task's session.
fn works_on(seat: &crate::coordination::TaskAgent, agent: &str) -> bool {
    seat.agent_id == agent
        && seat.removed_at.is_none()
        && seat.status == "active"
        && seat.role != "reviewer"
}

/// A task room identifies one job. A matching requester DM links context, not
/// scope: do not add to an arbitrary ticket just because it came from that DM.
fn overflow_place(
    ctx: &ToolContext,
    db: &Store,
    agent: &str,
    event: &crate::coordination::desk_inbox::DeskEvent,
) -> Result<OverflowPlace, String> {
    if crate::coordination::desk_inbox::is_relay_kind(&event.kind) {
        return Err(format!(
            "a {} stays with you so its user fallback still fires",
            event.kind
        ));
    }
    if let Some(thread) = event.thread_id.as_deref()
        && let Some(task) = db.get_task_by_thread(thread).map_err(|e| e.to_string())?
        && let Some(seat) = db
            .list_task_agents(&task.id)
            .map_err(|e| e.to_string())?
            .into_iter()
            .find(|a| works_on(a, agent))
    {
        let session = seat
            .work_session_id
            .filter(|s| !s.trim().is_empty())
            .or_else(|| task.reporting_session.clone())
            .unwrap_or_else(|| task.session_id.clone());
        if !is_work_session(&session) {
            return Err("this task room does not have a work session".into());
        }
        return Ok(OverflowPlace::Task(Box::new(task), session));
    }
    let root = crate::coordination::agents_root(
        &ctx.lead_root()
            .unwrap_or_else(|| crate::config::snippet_home().join("lead")),
    );
    match crate::coordination::AgentHome::new(root, agent) {
        Ok(home) if home.root().is_dir() => Ok(OverflowPlace::Home(home.root().to_path_buf())),
        _ => Err("no task room or agent home to place it in".into()),
    }
}

/// Route a task-room commitment to its existing work, or start independent
/// work in a fresh session in the desk's own home.
async fn delegate_overflow(
    ctx: &ToolContext,
    db: &Store,
    agent: &str,
    event: &crate::coordination::desk_inbox::DeskEvent,
    now: &str,
) -> Result<ToolResult, String> {
    let path = match overflow_place(ctx, db, agent, event)? {
        OverflowPlace::Task(task, session) => {
            let (checklist, saved) = db
                .append_overflow_commitment(&task.id, agent, &event.id, now)
                .map_err(|e| e.to_string())?;
            if let Some(saved) = saved {
                crate::session::emit_device_event(json!({
                    "kind": "coordination_event", "event": saved,
                }));
            }
            return Ok(ToolResult::success(json!({
                "routed": "delegate",
                "event_id": event.id,
                "task_id": task.id,
                "session_id": session,
                "link": format!("[{}](task:{})", task.title, task.id),
                "placed_in": "task session",
                "checklist_revision": checklist.revision,
                "note": "Added to the existing task's checklist and acknowledged this event. End this turn now.",
            })));
        }
        OverflowPlace::Home(path) => path,
    };
    let headline: String = event
        .summary
        .lines()
        .find(|l| !l.trim().is_empty())
        .unwrap_or(event.kind.as_str())
        .trim()
        .chars()
        .take(60)
        .collect();
    let summary: String = event.summary.chars().take(HANDOFF_SUMMARY_CHARS).collect();
    let report = handoff_report(db, event);
    let waiting = if event.payload.get("awaits_reply").and_then(Value::as_bool) == Some(true) {
        " The user is waiting."
    } else {
        ""
    };
    let place_note = event
        .reply_thread
        .as_deref()
        .or(event.thread_id.as_deref())
        .map(|t| format!(" It came from [thread](thread:{t})."))
        .unwrap_or_default();
    let description = format!(
        "Desk {agent} hit its turn cap and deferred desk event `{}` ({}) twice, so it is delegated to you.{report}{waiting}{place_note} Handle it end to end; your report reaches the desk, which answers whoever asked.\n\n{summary}",
        event.id, event.kind
    );
    let isolation = if path.join(".git").exists() {
        "worktree"
    } else {
        "folder"
    };
    let args = json!({
        "title": format!("Overflow: {headline}"),
        "description": description,
        "verify_mode": "self",
        "folder": path.display().to_string(),
        "workspace": isolation,
        "force_new": true,
    });
    let started = crate::mission_tools::StartTask
        .execute(ctx, args)
        .await
        .map_err(|e| format!("task.start failed: {e}"))?;
    let data = started.value.get("data").cloned().unwrap_or(Value::Null);
    if let Err(e) = db.ack_desk_events(agent, std::slice::from_ref(&event.id), now) {
        eprintln!("[desk overflow] ack {} for {agent}: {e}", event.id);
    }
    Ok(ToolResult::success(json!({
        "routed": "delegate",
        "event_id": event.id,
        "task_id": data["task_id"],
        "session_id": data["session_id"],
        "link": data["link"],
        "placed_in": "agent home",
        "note": "Not deferred: started as a task and acked on your desk; its report arrives as an event. End this turn now.",
    })))
}

pub struct DeskEventCreate;
#[async_trait]
impl Tool for DeskEventCreate {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "desk_event_create".into(),
            description: "Open a desk event for yourself: a commitment or follow-up that is presented back to you at its deadline and stays open until you ack it.".into(),
            input_schema: schema(
                deadline_props(json!({
                    "summary": {"type": "string"},
                    "thread_id": {"type": "string", "description": "the chat it concerns, where the answer goes"},
                    "priority": {"type": "integer", "minimum": 0, "maximum": 100}
                })),
                &["summary"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        let agent = desk_agent(ctx)?;
        let summary = args
            .get("summary")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ToolError::msg("summary is required"))?;
        let deadline = deadline_from(&args, false)?;
        let thread = args
            .get("thread_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let priority = args
            .get("priority")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            .clamp(0, 100);
        let event = db(ctx)?
            .create_self_desk_event(
                &agent,
                summary,
                deadline.as_deref(),
                thread,
                priority,
                &now_rfc3339(),
            )
            .map_err(|e| ToolError::msg(format!("create event: {e}")))?;
        Ok(ToolResult::success(json!({"event": event_json(&event)})))
    }
}

const HIDDEN_EVENT_PRIORITY: i64 = 20;
const ROUND_WAKE_PRIORITY: i64 = 40;

/// A group the caller belongs to (Lead and the group's lead always do).
fn member_group(
    db: &Store,
    args: &Value,
    caller: &str,
) -> Result<crate::coordination::GroupSummary, ToolError> {
    let thread_id = args
        .get("thread_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ToolError::msg("thread_id is required"))?;
    let group = require_group(db, thread_id)?;
    if group.lead.as_deref() != Some(caller) {
        require_group_member(&group, caller)?;
    }
    Ok(group)
}

/// A group member that can take desk events: an agent with a desk, not Lead.
fn desk_member(group: &crate::coordination::GroupSummary, raw: &str) -> Result<String, ToolError> {
    let id = bare_address(raw).to_string();
    if id == crate::lead::SESSION_ID {
        return Err(ToolError::msg(
            "Lead has no desk inbox; reach it with message.send",
        ));
    }
    if !group
        .members
        .iter()
        .any(|m| m.kind == "agent" && m.id == id)
    {
        return Err(ToolError::msg(format!(
            "`{id}` is not an agent member of `{}`",
            group.id
        )));
    }
    Ok(id)
}

fn clipped_title(title: &str) -> String {
    let title: String = title.chars().take(40).collect();
    title
}

pub struct DeskEventHidden;
#[async_trait]
impl Tool for DeskEventHidden {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "desk_event_hidden".into(),
            description: "Hand a group member a private desk event about that group: it reaches only their desk inbox, never the thread, and wakes them. Use it to steer a peer without posting.".into(),
            input_schema: schema(
                deadline_props(json!({
                    "thread_id": {"type": "string", "description": "the group it concerns"},
                    "to": {"type": "string", "description": "the agent member it is for"},
                    "summary": {"type": "string"},
                    "priority": {"type": "integer", "minimum": 0, "maximum": 100}
                })),
                &["thread_id", "to", "summary"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        let caller = group_agent(ctx)?;
        let db = db(ctx)?;
        let group = member_group(&db, &args, &caller)?;
        let to = args
            .get("to")
            .and_then(Value::as_str)
            .ok_or_else(|| ToolError::msg("to is required"))?;
        let to = desk_member(&group, to)?;
        if to == caller {
            return Err(ToolError::msg(
                "that is you; event.create opens an event for yourself",
            ));
        }
        let summary = args
            .get("summary")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ToolError::msg("summary is required"))?;
        let deadline = deadline_from(&args, false)?;
        let priority = args
            .get("priority")
            .and_then(Value::as_i64)
            .unwrap_or(HIDDEN_EVENT_PRIORITY)
            .clamp(0, 100);
        let event = db
            .enqueue_desk_event(
                &crate::coordination::desk_inbox::NewDeskEvent {
                    agent_id: to.clone(),
                    kind: "hidden".into(),
                    thread_id: Some(group.id.clone()),
                    reply_thread: Some(group.id.clone()),
                    priority,
                    is_mention: true,
                    summary: format!(
                        "from {caller} about \"{}\": {summary}",
                        clipped_title(&group.title)
                    ),
                    payload: Some(json!({"from": caller})),
                    deadline_at: deadline,
                    wake: true,
                    ..Default::default()
                },
                &now_rfc3339(),
            )
            .map_err(|e| ToolError::msg(format!("hidden event: {e}")))?;
        Ok(ToolResult::success(
            json!({"to": to, "event": event_json(&event)}),
        ))
    }
}

pub struct DeskEventRelease;
#[async_trait]
impl Tool for DeskEventRelease {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "desk_event_release".into(),
            description: "Release the group round you lead, with your decision. wake_agents are woken to engage; with a decision and nobody named, the other members are woken with it, else they get it as a quiet event. Stops the round's owed-reply nudge. assign=<agent> instead hands the open round to that member: it owes the first visible post and the follow-ups, your owed reply is settled, and a stall comes back to you.".into(),
            input_schema: schema(
                json!({
                    "thread_id": {"type": "string"},
                    "wake_agents": {"type": "string", "description": "agent members to wake, comma-separated (an array also works)"},
                    "decision": {"type": "string", "description": "what you decided, passed to the members (with assign: a one-line note to the assignee)"},
                    "assign": {"type": "string", "description": "agent member to hand the round to; refused if it is rate-limited or paused"}
                }),
                &["thread_id"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        let caller = group_agent(ctx)?;
        let db = db(ctx)?;
        let group = member_group(&db, &args, &caller)?;
        if let Some(to) = args
            .get("assign")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return assign_round(&db, &group, &caller, to, &args);
        }
        let wake: Vec<String> = parse_event_ids(args.get("wake_agents").unwrap_or(&Value::Null))
            .iter()
            .map(|raw| desk_member(&group, raw))
            .collect::<Result<_, _>>()?;
        let decision = args
            .get("decision")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let now = now_rfc3339();
        let Some(round) = db
            .release_group_round(&group.id, &caller, decision, &now)
            .map_err(|e| ToolError::msg(format!("release round: {e}")))?
        else {
            let open = db.open_group_round(&group.id).ok().flatten();
            return Err(ToolError::msg(match open {
                Some(round) => format!(
                    "this round is led by {}; only its lead releases it",
                    round.lead_agent
                ),
                None => "there is no open round in this group to release".to_string(),
            }));
        };
        let title = clipped_title(&group.title);
        let said = decision.map(|d| format!(": {d}")).unwrap_or_default();
        let enqueue = |agent: &str, summary: String, priority: i64, mention: bool, wake: bool| {
            db.enqueue_desk_event(
                &crate::coordination::desk_inbox::NewDeskEvent {
                    agent_id: agent.to_string(),
                    kind: "round".into(),
                    thread_id: Some(group.id.clone()),
                    reply_thread: Some(group.id.clone()),
                    priority,
                    is_mention: mention,
                    summary,
                    payload: Some(json!({
                        "round_id": round.round_id,
                        "from": caller,
                        "decision": decision,
                    })),
                    wake,
                    ..Default::default()
                },
                &now,
            )
            .map(|e| e.id)
            .map_err(|e| ToolError::msg(format!("round event for {agent}: {e}")))
        };
        let mut woken = Vec::new();
        for agent in wake.iter().filter(|a| **a != caller) {
            enqueue(
                agent,
                format!("{caller} released the round in \"{title}\" and asks you to engage{said}"),
                ROUND_WAKE_PRIORITY,
                true,
                true,
            )?;
            woken.push(agent.clone());
        }
        let mut told = Vec::new();
        if decision.is_some() {
            for member in group.members.iter().filter(|m| m.kind == "agent") {
                let id = member.id.as_str();
                if id == caller || id == crate::lead::SESSION_ID || wake.iter().any(|w| w == id) {
                    continue;
                }
                enqueue(
                    id,
                    format!("{caller} released the round in \"{title}\"{said}."),
                    0,
                    false,
                    false,
                )?;
                told.push(id.to_string());
            }
        }
        Ok(ToolResult::success(json!({
            "round_id": round.round_id,
            "decision": round.lead_decision,
            "woken": woken,
            "told": told,
        })))
    }
}

/// Whether the agent's desk runs on a profile inside a usage-limit window.
fn desk_limited(db: &Store, agent_id: &str) -> bool {
    let profile = db
        .agent_desk_profile(agent_id)
        .ok()
        .flatten()
        .filter(|p| !p.trim().is_empty())
        .or_else(|| {
            crate::session::state_path_for_id(&crate::session::inbox_session_id(agent_id))
                .and_then(|path| crate::session::read_session_profile(&path))
        });
    profile.is_some_and(|p| crate::routing::limited_until(&p).is_some())
}

fn assign_round(
    db: &Store,
    group: &crate::coordination::GroupSummary,
    caller: &str,
    raw: &str,
    args: &Value,
) -> Result<ToolResult, ToolError> {
    if args.get("wake_agents").is_some_and(|v| !v.is_null()) {
        return Err(ToolError::msg(
            "assign hands the round to one member; drop wake_agents",
        ));
    }
    let to = desk_member(group, raw)?;
    if to == caller {
        return Err(ToolError::msg("you already lead this round"));
    }
    let now = now_rfc3339();
    let unavailable = if db.get_agent(&to).ok().flatten().is_none_or(|a| {
        matches!(
            a.status,
            crate::coordination::types::AgentStatus::Paused
                | crate::coordination::types::AgentStatus::Disabled
        )
    }) {
        Some("is paused or unavailable")
    } else if desk_limited(db, &to) {
        Some("is rate-limited")
    } else {
        None
    };
    if let Some(why) = unavailable {
        return Err(ToolError::msg(format!(
            "{to} {why}; answer this round yourself"
        )));
    }
    let note = args
        .get("decision")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let Some(round) = db
        .assign_group_round(&group.id, caller, &to, note, &now)
        .map_err(|e| ToolError::msg(format!("assign round: {e}")))?
    else {
        let open = db.open_group_round(&group.id).ok().flatten();
        return Err(ToolError::msg(match open {
            Some(round) => format!(
                "this round is led by {}; only its lead assigns it",
                round.lead_agent
            ),
            None => "there is no open round in this group to assign".to_string(),
        }));
    };
    Ok(ToolResult::success(json!({
        "round_id": round.round_id,
        "assigned_to": round.lead_agent,
        "assigned_by": round.assigned_by,
    })))
}

pub struct GroupRoleTool;
#[async_trait]
impl Tool for GroupRoleTool {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "group_role".into(),
            description: "Set or clear a one-line scope in a group: what a member owns and answers there, shown to every member on each wake. An unaddressed human post whose words match only your scope comes to you first. You set your own; the group lead and Lead may set anyone's. A blank or missing scope clears it.".into(),
            input_schema: schema(
                json!({
                    "thread_id": {"type": "string"},
                    "scope": {"type": "string", "description": "one line, e.g. 'client UI: desktop and mobile app'"},
                    "agent": {"type": "string", "description": "member whose scope to set; defaults to you"}
                }),
                &["thread_id"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        let caller = group_agent(ctx)?;
        let db = db(ctx)?;
        let group = member_group(&db, &args, &caller)?;
        let agent = args
            .get("agent")
            .and_then(Value::as_str)
            .map(bare_address)
            .filter(|a| !a.is_empty())
            .unwrap_or(caller.as_str())
            .to_string();
        if agent != caller
            && caller != crate::lead::SESSION_ID
            && group.lead.as_deref() != Some(caller.as_str())
        {
            return Err(ToolError::msg(
                "only the group lead or Lead sets another member's scope; set your own",
            ));
        }
        let scope = args.get("scope").and_then(Value::as_str);
        let role = db
            .set_group_role(&group.id, &agent, scope, &caller, &now_rfc3339())
            .map_err(|e| ToolError::msg(format!("group role: {e}")))?;
        if let Ok(Some(group)) = db.get_group(&group.id) {
            crate::session::emit_device_event(json!({"kind": "group_changed", "group": group}));
        }
        Ok(ToolResult::success(json!({
            "thread_id": group.id,
            "agent": agent,
            "scope": role.map(|r| r.scope),
        })))
    }
}

/// Fallback when no config names the work model's window: the full 6 slots.
const SLOT_FALLBACK_WINDOW: u64 = 200_000;

/// The profile an agent's work sessions run on and its effective window.
pub(crate) fn agent_slot_window(db: &Store, agent_id: &str) -> (Option<String>, u64) {
    let config = std::fs::read_to_string(crate::config::default_config_path())
        .ok()
        .and_then(|raw| toml::from_str::<crate::config::SnippetConfig>(&raw).ok());
    let profile = db
        .agent_profile(agent_id)
        .ok()
        .flatten()
        .or_else(|| config.as_ref().and_then(|c| c.active_setup.clone()));
    let window = profile_slot_window(config.as_ref(), db, agent_id, profile.as_deref());
    (profile, window)
}

/// The effective window an agent gets on `profile`, after its context limit.
pub(crate) fn profile_slot_window(
    config: Option<&crate::config::SnippetConfig>,
    db: &Store,
    agent_id: &str,
    profile: Option<&str>,
) -> u64 {
    let window = config
        .map(|c| {
            profile
                .and_then(|p| c.setups.as_ref()?.get(p))
                .unwrap_or(&c.model)
                .context_window
        })
        .filter(|w| *w > 0)
        .unwrap_or(SLOT_FALLBACK_WINDOW);
    let limit = db.agent_context_limit(agent_id).ok().flatten();
    crate::agent_context::effective_context_window(window, limit)
}

/// `used/cap` for an agent: live work sessions against its cap.
pub(crate) fn slot_usage(db: &Store, agent_id: &str) -> Result<(u32, u32), ToolError> {
    let (_, window) = agent_slot_window(db, agent_id);
    let cap = db
        .get_desk_parallelism(agent_id, window)
        .map_err(|e| ToolError::msg(format!("read parallelism: {e}")))?
        .max_parallel;
    let active = db
        .count_active_slots(agent_id)
        .map_err(|e| ToolError::msg(format!("count slots: {e}")))?;
    Ok((active, cap))
}

/// The `session_progress` row a work session or lane counts its rounds in.
pub(crate) fn progress_key(ctx: &ToolContext) -> Option<String> {
    let work = |s: &str| {
        !s.trim().is_empty()
            && !crate::session::is_inbox_session_id(s)
            && !crate::lead::is_session_id(s)
    };
    if let Some((session, lane)) = ctx.lane_origin() {
        return work(session).then(|| format!("{session}#{lane}"));
    }
    ctx.durable_session_id()
        .filter(|s| work(s))
        .map(str::to_string)
}

pub struct DeskParallelismTool;
#[async_trait]
impl Tool for DeskParallelismTool {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "desk_parallelism".into(),
            description: "Show how many work sessions you run at once (slots used/cap). max_parallel (1 to 6) pins the cap; auto: true returns to the default scaled by the work model's context window.".into(),
            input_schema: schema(
                json!({
                    "max_parallel": {"type": "integer", "minimum": 1, "maximum": 6},
                    "auto": {"type": "boolean"}
                }),
                &[],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        let agent = desk_agent(ctx)?;
        let db = db(ctx)?;
        let now = now_rfc3339();
        let (profile, window) = agent_slot_window(&db, &agent);
        let auto = args.get("auto").and_then(Value::as_bool).unwrap_or(false);
        let max = args.get("max_parallel").and_then(Value::as_u64);
        if auto && max.is_some() {
            return Err(ToolError::msg("pass max_parallel or auto: true, not both"));
        }
        let set = if auto {
            Some((
                crate::coordination::slots::auto_parallel_cap(window),
                "auto",
            ))
        } else {
            max.map(|m| (m.min(u32::MAX as u64) as u32, "manual"))
        };
        if let Some((cap, source)) = set {
            db.set_desk_parallelism(&agent, cap, source, profile.as_deref(), Some(window), &now)
                .map_err(|e| ToolError::msg(e.to_string()))?;
        }
        let p = db
            .get_desk_parallelism(&agent, window)
            .map_err(|e| ToolError::msg(e.to_string()))?;
        let (used, cap) = slot_usage(&db, &agent)?;
        Ok(ToolResult::success(json!({
            "max_parallel": p.max_parallel,
            "source": p.source,
            "basis_profile": p.basis_profile.or(profile),
            "basis_window": p.basis_window,
            "slots": format!("{used}/{cap}"),
        })))
    }
}

pub struct DeskOverflowTool;
#[async_trait]
impl Tool for DeskOverflowTool {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "desk_overflow".into(),
            description: "Show or set what happens when you defer the same event twice past the soft turn limit. defer (default): it is deferred as asked. answer: it returns next turn and must be answered. delegate: it starts as a task in its task's session, its thread's work session or your home, else returns next turn for a work session. lead: it is handed to Lead with its context and settled on your desk. Lead passes agent_id.".into(),
            input_schema: schema(
                json!({
                    "policy": {"type": "string", "enum": crate::coordination::desk_inbox::OVERFLOW_POLICIES},
                    "agent_id": {"type": "string", "description": "Lead only."}
                }),
                &[],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        let named = args
            .get("agent_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let db = db(ctx)?;
        let agent = if ctx.is_lead() {
            let agent = named.ok_or_else(|| {
                ToolError::msg("pass agent_id: the desk whose policy to show or set")
            })?;
            if db
                .get_agent(agent)
                .map_err(|e| ToolError::msg(e.to_string()))?
                .is_none()
            {
                return Err(ToolError::msg(format!("no agent `{agent}`")));
            }
            agent.to_string()
        } else {
            let own = desk_agent(ctx)?;
            if named.is_some_and(|n| n != own) {
                return Err(ToolError::msg(
                    "only Lead or the user can set another agent's overflow policy",
                ));
            }
            own
        };
        if let Some(policy) = args
            .get("policy")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            db.set_desk_overflow_policy(&agent, policy, &now_rfc3339())
                .map_err(|e| ToolError::msg(e.to_string()))?;
        }
        let policy = db
            .desk_overflow_policy(&agent)
            .map_err(|e| ToolError::msg(e.to_string()))?;
        Ok(ToolResult::success(json!({
            "agent_id": agent,
            "policy": policy,
            "options": crate::coordination::desk_inbox::OVERFLOW_POLICIES,
        })))
    }
}

pub struct DeskGuideTool;
#[async_trait]
impl Tool for DeskGuideTool {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "desk_guide".into(),
            description:
                "The desk handbook, one topic at a time. Without topic it lists the topics.".into(),
            input_schema: schema(json!({"topic": {"type": "string"}}), &[]),
        }
    }

    async fn execute(&self, _ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        let topics = crate::prompts::desk_guide_topics();
        let Some(topic) = args
            .get("topic")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|t| !t.is_empty())
        else {
            return Ok(ToolResult::success(json!({
                "topics": topics,
                "next": "desk.guide topic=<name>",
            })));
        };
        let section =
            crate::prompts::desk_guide_section(&topic.to_ascii_lowercase()).ok_or_else(|| {
                ToolError::msg(format!(
                    "unknown topic `{topic}`; topics: {}",
                    topics.join(", ")
                ))
            })?;
        Ok(ToolResult::success(json!({
            "topic": topic.to_ascii_lowercase(),
            "guide": section,
        })))
    }
}

#[derive(Deserialize)]
struct ProgressReportArgs {
    summary: String,
    finding: Option<PlanFinding>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PlanFinding {
    proof: FindingProof,
    evidence: String,
    open: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum FindingProof {
    Verified,
    Unverified,
}

impl PlanFinding {
    fn render(&self, summary: &str) -> Result<String, ToolError> {
        let (summary, evidence, open) = (summary.trim(), self.evidence.trim(), self.open.trim());
        for (name, text, max) in [
            ("summary", summary, 200),
            ("evidence", evidence, 200),
            ("open", open, 150),
        ] {
            if text.is_empty() || text.chars().count() > max {
                return Err(ToolError::msg(format!(
                    "a plan finding needs {name} with 1 to {max} characters"
                )));
            }
        }
        let proof = match self.proof {
            FindingProof::Verified => "verified",
            FindingProof::Unverified => "unverified",
        };
        Ok(format!(
            "{summary}\nEvidence ({proof}): {evidence}\nStill open: {open}"
        ))
    }
}

pub struct ProgressReportTool;
#[async_trait]
impl Tool for ProgressReportTool {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "progress_report".into(),
            description: "Quiet board update. Only a plan-changing finding wakes the owning desk; include proof, evidence and what's open. Never posts or completes work. Lanes report quietly.".into(),
            input_schema: schema(json!({
                "summary": {"type": "string", "description":"Board delta: what changed and what remains; no recap."},
                "finding": {
                    "type":"object",
                    "properties":{
                        "proof":{"type":"string","enum":["verified","unverified"]},
                        "evidence":{"type":"string","description":"What you checked or observed; link the result if useful."},
                        "open":{"type":"string","description":"What still needs deciding or checking."}
                    },
                    "required":["proof","evidence","open"],
                    "additionalProperties":false
                }
            }), &["summary"]),
        }
    }

    async fn execute(&self, ctx: &ToolContext, args: Value) -> Result<ToolResult, ToolError> {
        let args: ProgressReportArgs =
            serde_json::from_value(args).map_err(|e| ToolError::msg(e.to_string()))?;
        let lane = ctx.lane_origin().map(|(_, lane)| lane.to_string());
        let session = ctx
            .lane_origin()
            .map(|(session, _)| session.to_string())
            .or_else(|| ctx.durable_session_id().map(str::to_string))
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| ToolError::msg("progress.report needs a work session"))?;
        if let Ok(id) = crate::review_limits::REVIEW.try_with(|id| *id) {
            return crate::review_limits::plan(ctx, id, &args.summary);
        }
        if crate::session::is_inbox_session_id(&session) || crate::lead::is_session_id(&session) {
            return Err(ToolError::msg(
                "progress.report is for work sessions and lanes",
            ));
        }
        let db = db(ctx)?;
        if let Some(finding) = args.finding {
            if lane.is_some() {
                return Err(ToolError::msg(
                    "lanes report findings to their parent, not a desk",
                ));
            }
            let body = finding.render(&args.summary)?;
            let workspace = ctx.workspace_root().display().to_string();
            let (entry, desk) = db
                .record_plan_finding(&session, &workspace, &body, &now_rfc3339())
                .map_err(|e| ToolError::msg(e.to_string()))?;
            return Ok(ToolResult::success(
                json!({"board_entry": entry, "agent": desk}),
            ));
        }
        let desk = crate::coordination::origin::managing_desk(&db, &session)
            .ok_or_else(|| ToolError::msg("no desk manages this session; nothing to report to"))?;
        let summary = match lane.as_deref() {
            Some(lane) => format!("lane {lane}: {}", args.summary.trim()),
            None => args.summary.trim().to_string(),
        };
        let key = progress_key(ctx).unwrap_or_else(|| session.clone());
        let now = now_rfc3339();
        let (_, task) = crate::progress::working_as(ctx, &session);
        let workspace = ctx.workspace_root().display().to_string();
        let entry = db
            .record_board_entry(
                &desk,
                crate::coordination::BoardEntryKind::Progress,
                &crate::coordination::NewBoardEntry {
                    session_id: Some(&session),
                    workspace: Some(&workspace),
                    summary: &summary,
                    correlation_id: task.as_deref(),
                    created_at: &now,
                },
            )
            .map_err(|e| ToolError::msg(e.to_string()))?;
        db.mark_session_progress_reported(&key, &now)
            .map_err(|e| ToolError::msg(e.to_string()))?;
        Ok(ToolResult::success(json!({
            "board_entry": entry,
            "agent": desk,
        })))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::types::{Agent, AgentKind, AgentStatus};

    fn context(root: &std::path::Path, session: &str) -> ToolContext {
        ToolContext::new(root)
            .unwrap()
            .with_durable_session_id(session)
            .with_store_path(root.join("snippet.db"))
    }

    /// Also what a restart does: the tools' shared store is opened again too.
    fn migrate(root: &std::path::Path) -> Store {
        Store::forget_cached(&root.join("snippet.db"));
        Store::open(root.join("snippet.db")).unwrap()
    }

    #[test]
    fn envelope_addresses_resolve_to_the_bare_forms_the_tools_take() {
        assert_eq!(bare_address(" agent:snippet "), "snippet");
        assert_eq!(bare_address("snippet"), "snippet");
        assert_eq!(bare_address("human:local"), "human");
        assert_eq!(bare_address("human"), "human");
        assert_eq!(bare_address("session:abc/def"), "session:abc/def");
        assert_eq!(bare_address("task:t1"), "task:t1");
        assert_eq!(bare_address("group:g1"), "group:g1");
    }

    /// A session cannot read or post in a room it has no place in, such as
    /// another task's room or a direct thread between two others.
    #[tokio::test]
    async fn rooms_are_closed_to_outsiders() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        db.create_task(&crate::coordination::Task::filed_by_human(
            "t1".into(),
            "Private".into(),
            "work".into(),
            "work-1".into(),
            0,
            "2026-01-01T00:00:00Z".into(),
        ))
        .unwrap();
        let room = crate::coordination::Task::thread_for("t1");

        let outsider = context(dir.path(), "work-2");
        assert!(
            PostCoordinationMessage
                .execute(&outsider, json!({"thread_id": room, "body": "hi"}))
                .await
                .is_err()
        );
        assert!(
            ReadCoordinationThread
                .execute(&outsider, json!({"thread_id": room}))
                .await
                .is_err()
        );
        assert!(
            PostCoordinationMessage
                .execute(&outsider, json!({"thread_id": "made-up", "body": "hi"}))
                .await
                .is_err()
        );

        // The task's own session and Lead are let in.
        let worker = context(dir.path(), "work-1");
        PostCoordinationMessage
            .execute(&worker, json!({"thread_id": room, "body": "progress"}))
            .await
            .unwrap();
        let mc = context(dir.path(), "mc").with_agent_id("lead");
        ReadCoordinationThread
            .execute(&mc, json!({"thread_id": room}))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn thread_reads_clip_long_bodies_only_in_summary_detail() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        db.create_task(&crate::coordination::Task::filed_by_human(
            "t-long".into(),
            "Long read".into(),
            "work".into(),
            "work-long".into(),
            0,
            "2026-01-01T00:00:00Z".into(),
        ))
        .unwrap();
        let room = crate::coordination::Task::thread_for("t-long");
        let worker = context(dir.path(), "work-long");
        let body = "x".repeat(1_500);
        PostCoordinationMessage
            .execute(&worker, json!({"thread_id": room, "body": body}))
            .await
            .unwrap();

        let compact = ReadChat
            .execute(&worker, json!({"thread_id": room}))
            .await
            .unwrap();
        let message = &compact.value["data"]["messages"][0];
        assert_eq!(compact.value["data"]["detail"], "summary");
        assert_eq!(message["body"].as_str().unwrap().chars().count(), 800);
        assert_eq!(message["body_clipped"], true);
        let newest = compact.value["data"]["newest_sequence"].as_u64().unwrap();
        assert!(newest > 0);

        let full = ReadChat
            .execute(&worker, json!({"thread_id": room, "detail":"all"}))
            .await
            .unwrap();
        let full_message = &full.value["data"]["messages"][0];
        assert_eq!(full.value["data"]["detail"], "all");
        assert_eq!(full_message["body"].as_str().unwrap().len(), 1_500);
        assert!(full_message.get("body_clipped").is_none());

        let forward = ReadChat
            .execute(
                &worker,
                json!({"thread_id": room, "after_sequence": newest, "detail":"compact"}),
            )
            .await
            .unwrap();
        assert_eq!(forward.value["data"]["direction"], "forward");
        assert!(
            forward.value["data"]["messages"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn loose_list_is_bounded_compact_and_keeps_detail_all_compatible() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        let detail = "detail ".repeat(180);
        for index in 0..105 {
            db.track_open_thread(
                "a",
                &format!("follow up {index}: {}", "title ".repeat(12)),
                Some(&detail),
                None,
                None,
                "2026-12-15T10:00:00Z",
                &format!("loose-{index}"),
            )
            .unwrap();
        }
        let ctx = context(dir.path(), "inbox-a").with_agent_id("a");

        let compact = OpenThreadList.execute(&ctx, json!({})).await.unwrap();
        let data = &compact.value["data"];
        assert_eq!(data["detail"], "summary");
        assert_eq!(data["byte_budget"], COMPACT_READ_BYTES);
        assert_eq!(data["budget_truncated"], true);
        let rows = data["items"].as_array().unwrap();
        assert!(
            rows.len() < 105,
            "compact page was not bounded: {}",
            rows.len()
        );
        assert!(!rows.is_empty());
        assert!(rows.iter().all(|row| row.get("owner").is_none()));
        assert!(rows.iter().all(|row| row.get("checks").is_none()));
        assert!(rows.iter().all(|row| row.get("allowed_actions").is_some()));
        assert!(data["next_cursor"].as_str().is_some());
        let compact_bytes = serde_json::to_vec(&compact.value).unwrap().len();
        assert!(
            compact_bytes <= COMPACT_READ_BYTES,
            "compact response is {compact_bytes} bytes"
        );

        let cursor = data["next_cursor"].as_str().unwrap().to_string();
        let second = OpenThreadList
            .execute(&ctx, json!({"cursor": cursor}))
            .await
            .unwrap();
        let first_ids: std::collections::HashSet<_> =
            rows.iter().filter_map(|row| row["id"].as_str()).collect();
        assert!(
            second.value["data"]["items"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|row| row["id"].as_str())
                .all(|id| !first_ids.contains(id)),
            "keyset continuation repeated a row"
        );

        let full = OpenThreadList
            .execute(&ctx, json!({"detail":"all"}))
            .await
            .unwrap();
        let full_rows = full.value["data"]["items"].as_array().unwrap();
        assert_eq!(full_rows.len(), 50);
        assert!(full_rows.iter().all(|row| row.get("owner").is_some()));
        assert!(full_rows.iter().all(|row| row.get("checks").is_some()));
        assert!(full.value["data"]["next_cursor"].as_str().is_some());

        let check_in = (chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
        let stale = OpenThreadUpdate
            .execute(
                &ctx,
                json!({"id": rows[0]["id"], "version": 999, "check_in": check_in}),
            )
            .await
            .unwrap();
        assert_eq!(
            stale.value["error"]["code"],
            "loose_thread_not_found_or_stale"
        );
        assert_eq!(stale.value["error"]["field"], "version");
        assert_eq!(
            stale.value["error"]["allowed_next_actions"][0]["tool"],
            "loose.list"
        );

        let invalid = OpenThreadList
            .execute(&ctx, json!({"detail":"everything"}))
            .await
            .unwrap_err();
        let error = invalid.error_value();
        assert_eq!(error["error"]["code"], "coordination_invalid_detail");
        assert_eq!(error["error"]["field"], "detail");
        assert!(error["error"]["correlation_id"].as_str().is_some());

        let bad_cursor = OpenThreadList
            .execute(&ctx, json!({"cursor":"not-a-keyset-cursor"}))
            .await
            .unwrap_err();
        let error = bad_cursor.error_value();
        assert_eq!(error["error"]["code"], "coordination_invalid_cursor");
        assert_eq!(error["error"]["field"], "cursor");
        assert_eq!(
            error["error"]["allowed_next_actions"][0]["action"],
            "restart_without_cursor"
        );
    }

    #[tokio::test]
    async fn chats_pages_tied_rows_with_a_stable_keyset_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["a", "peer-b", "peer-c", "peer-d"] {
            db.create_agent(&Agent {
                id: id.into(),
                display_name: id.into(),
                handle: id.into(),
                kind: AgentKind::Worker,
                status: AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        }
        for peer in ["peer-b", "peer-c", "peer-d"] {
            db.send_direct_message(
                ("agent", "a"),
                ("agent", peer),
                &format!("hello {peer}"),
                &format!("chat-{peer}"),
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        }
        let ctx = context(dir.path(), "inbox-a").with_agent_id("a");
        let mut expected: Vec<String> = ["peer-b", "peer-c", "peer-d"]
            .iter()
            .map(|peer| crate::coordination::direct_thread_id(("agent", "a"), ("agent", peer)))
            .collect();
        expected.sort();

        let first = Chats
            .execute(&ctx, json!({"kind":"direct","limit":1}))
            .await
            .unwrap();
        let first_rows = first.value["data"]["chats"].as_array().unwrap();
        assert_eq!(first_rows.len(), 1);
        assert_eq!(first_rows[0]["thread_id"], json!(expected[0]));
        let cursor = first.value["data"]["next_cursor"]
            .as_str()
            .unwrap()
            .to_string();
        let second = Chats
            .execute(&ctx, json!({"kind":"direct","limit":1,"cursor":cursor}))
            .await
            .unwrap();
        let second_rows = second.value["data"]["chats"].as_array().unwrap();
        assert_eq!(second_rows.len(), 1);
        assert_eq!(second_rows[0]["thread_id"], json!(expected[1]));
        let third = Chats
            .execute(
                &ctx,
                json!({
                    "kind":"direct",
                    "limit":1,
                    "cursor":second.value["data"]["next_cursor"].as_str().unwrap()
                }),
            )
            .await
            .unwrap();
        let third_rows = third.value["data"]["chats"].as_array().unwrap();
        assert_eq!(third_rows.len(), 1);
        assert_eq!(third_rows[0]["thread_id"], json!(expected[2]));
        assert!(third.value["data"]["next_cursor"].is_null());

        let legacy = Chats
            .execute(&ctx, json!({"kind":"direct","detail":"all"}))
            .await
            .unwrap();
        assert_eq!(legacy.value["data"]["chats"].as_array().unwrap().len(), 3);
        assert!(legacy.value["data"]["next_cursor"].is_null());

        let full_second = Chats
            .execute(
                &ctx,
                json!({"kind":"direct","detail":"all","limit":1,"cursor":cursor}),
            )
            .await
            .unwrap();
        let full_rows = full_second.value["data"]["chats"].as_array().unwrap();
        assert_eq!(full_rows.len(), 1);
        assert_eq!(full_rows[0]["thread_id"], json!(expected[1]));
        assert!(full_rows[0].get("last").is_some());

        let invalid = Chats
            .execute(&ctx, json!({"cursor":"not-a-cursor"}))
            .await
            .unwrap_err();
        assert_eq!(
            invalid.error_value()["error"]["code"],
            "coordination_invalid_cursor"
        );
    }

    /// Claiming takes the lease (demoting the holder) and queues the task for
    /// the dispatcher; it used to mark the task running and deliver nothing.
    #[tokio::test]
    async fn claiming_takes_the_lease_and_queues_for_dispatch() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["snippet", "reviewer"] {
            db.create_agent(&Agent {
                id: id.into(),
                display_name: id.into(),
                handle: id.into(),
                kind: AgentKind::Worker,
                status: AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        }
        let mut task = crate::coordination::Task::filed_by_human(
            "t1".into(),
            "Review".into(),
            "look".into(),
            "work-1".into(),
            0,
            "2026-01-01T00:00:00Z".into(),
        );
        task.status = crate::coordination::TaskStatus::Blocked;
        db.create_task(&task).unwrap();
        db.add_task_agent_full(
            "t1",
            "snippet",
            "implementer",
            None,
            "",
            "active",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();

        let ctx = context(dir.path(), "inbox-reviewer").with_agent_id("reviewer");
        ClaimAndDispatchTask
            .execute(&ctx, json!({"task_id": "t1"}))
            .await
            .unwrap();

        let task = db.get_task("t1").unwrap().unwrap();
        assert_eq!(task.status, crate::coordination::TaskStatus::Todo);
        let roster = db.list_task_agents("t1").unwrap();
        let status = |id: &str| {
            roster
                .iter()
                .find(|m| m.agent_id == id)
                .unwrap()
                .status
                .clone()
        };
        assert_eq!(status("reviewer"), "active");
        assert_eq!(status("snippet"), "waiting", "one lease holder at a time");

        db.claim_task_for_dispatch("t1", "2026-01-01T00:00:01Z")
            .unwrap();
        assert!(
            ClaimAndDispatchTask
                .execute(&ctx, json!({"task_id": "t1"}))
                .await
                .is_err()
        );
    }

    /// A lease moves an agent into a session it does not own; posts from that
    /// session are the lease holder's, not the session owner's.
    #[tokio::test]
    async fn posts_are_attributed_to_the_lease_holder() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        db.create_agent(&Agent {
            id: "reviewer".into(),
            display_name: "Reviewer".into(),
            handle: "reviewer".into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        })
        .unwrap();
        let mut task = crate::coordination::Task::filed_by_human(
            "t1".into(),
            "Review".into(),
            "look".into(),
            "s1".into(),
            0,
            "2026-01-01T00:00:00Z".into(),
        );
        task.status = crate::coordination::TaskStatus::InProgress;
        task.reporting_session = Some("s1".into());
        db.create_task(&task).unwrap();
        db.add_task_agent_full(
            "t1",
            "reviewer",
            "reviewer",
            None,
            "",
            "active",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();

        let ctx = context(dir.path(), "s1").with_agent_id("owner");
        let posted = PostTaskCoordination
            .execute(&ctx, json!({"task_id": "t1", "body": "looks good"}))
            .await
            .unwrap();
        assert_eq!(posted.value["data"]["event"]["actor_id"], "reviewer");
        assert_eq!(
            posted.value["data"]["event"]["payload"]["origin_session"],
            "s1"
        );
    }

    #[tokio::test]
    async fn post_message_is_attributed_to_the_session_not_the_model() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        let ctx = context(dir.path(), "lead");

        let result = PostCoordinationMessage
            .execute(&ctx, json!({"thread_id":"system","body":"starting"}))
            .await
            .unwrap();

        let event_id = result.value["data"]["event"]["event_id"]
            .as_str()
            .unwrap()
            .to_string();
        let events = db.events_for_thread("system", 0, 10).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_id, event_id);
        // Identity came from the session, not from caller arguments. This session
        // has no agent bound, so it posts as the session — not as an "agent",
        // which is exactly the conflation this split removes.
        assert_eq!(events[0].actor_id, "lead");
        assert_eq!(events[0].actor_kind, "session");
    }

    #[tokio::test]
    async fn post_message_posts_as_the_bound_agent() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        let ctx = context(dir.path(), "s1").with_agent_id("rust-pr-reviewer");

        PostCoordinationMessage
            .execute(&ctx, json!({"thread_id":"system","body":"reviewing"}))
            .await
            .unwrap();

        let events = db.events_for_thread("system", 0, 10).unwrap();
        // An agent-bound session posts as the AGENT, so the board names the
        // identity rather than the address it happens to run in.
        assert_eq!(events[0].actor_id, "rust-pr-reviewer");
        assert_eq!(events[0].actor_kind, "agent");
    }

    #[tokio::test]
    async fn post_message_requires_a_session_identity() {
        let dir = tempfile::tempdir().unwrap();
        migrate(dir.path());
        let ctx = ToolContext::new(dir.path()).unwrap();
        let error = PostCoordinationMessage
            .execute(&ctx, json!({"thread_id":"t1","body":"hi"}))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("session identity"));
    }

    #[tokio::test]
    async fn post_message_is_idempotent_for_a_repeated_key() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        let ctx = context(dir.path(), "lead");
        let args = json!({"thread_id":"system","body":"once","idempotency_key":"k1"});

        PostCoordinationMessage
            .execute(&ctx, args.clone())
            .await
            .unwrap();
        PostCoordinationMessage.execute(&ctx, args).await.unwrap();

        assert_eq!(db.events_for_thread("system", 0, 10).unwrap().len(), 1);
    }

    #[tokio::test]
    async fn list_agents_reports_registered_agents() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        db.create_agent(&Agent {
            id: "web-researcher".into(),
            display_name: "Web Research Specialist".into(),
            handle: "web_researcher".into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec!["web_search".into()],
        })
        .unwrap();
        let ctx = context(dir.path(), "lead");

        let result = ListCoordinationAgents
            .execute(&ctx, json!({}))
            .await
            .unwrap();
        let agents = result.value["data"]["agents"].as_array().unwrap();
        assert_eq!(agents.len(), 1);
        assert_eq!(agents[0]["id"], "web-researcher");
    }

    /// The separation itself: a session is not an agent, so a session with no
    /// agent bound cannot take a turn. Before this split the session id stood in
    /// as the identity, which made every session an agent.

    #[tokio::test]
    async fn read_thread_defaults_to_the_shared_room_most_recent_first() {
        let dir = tempfile::tempdir().unwrap();
        migrate(dir.path());
        let ctx = context(dir.path(), "lead");
        for body in ["one", "two", "three"] {
            PostCoordinationMessage
                .execute(
                    &ctx,
                    json!({"thread_id": crate::serve::COORDINATION_THREAD, "body": body}),
                )
                .await
                .unwrap();
        }

        // No arguments: the most recent messages, oldest first, defaults to the
        // shared room.
        let read = ReadCoordinationThread
            .execute(&ctx, json!({}))
            .await
            .unwrap();
        let data = &read.value["data"];
        assert_eq!(data["thread_id"], crate::serve::COORDINATION_THREAD);
        let bodies: Vec<&str> = data["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["body"].as_str().unwrap())
            .collect();
        assert_eq!(bodies, ["one", "two", "three"]);
        assert_eq!(data["oldest_sequence"], 1);
        assert_eq!(data["newest_sequence"], 3);
    }

    #[tokio::test]
    async fn read_thread_pages_forward_and_back_by_cursor() {
        let dir = tempfile::tempdir().unwrap();
        migrate(dir.path());
        let ctx = context(dir.path(), "lead");
        for body in ["m1", "m2", "m3", "m4"] {
            PostCoordinationMessage
                .execute(&ctx, json!({"thread_id": "system", "body": body}))
                .await
                .unwrap();
        }

        // Recent window, then page further back using the returned oldest.
        let recent = ReadCoordinationThread
            .execute(&ctx, json!({"thread_id": "system", "limit": 2}))
            .await
            .unwrap();
        let data = &recent.value["data"];
        assert_eq!(
            data["messages"].as_array().unwrap().len(),
            2,
            "limit bounds the window"
        );
        assert_eq!(data["newest_sequence"], 4);
        assert_eq!(data["oldest_sequence"], 3);
        assert_eq!(data["may_have_more"], true);

        // after_sequence pages forward from a cursor.
        let forward = ReadCoordinationThread
            .execute(&ctx, json!({"thread_id": "system", "after_sequence": 2}))
            .await
            .unwrap();
        let fwd: Vec<&str> = forward.value["data"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["body"].as_str().unwrap())
            .collect();
        assert_eq!(fwd, ["m3", "m4"]);
        assert_eq!(forward.value["data"]["direction"], "forward");
    }

    #[tokio::test]
    async fn read_thread_reports_an_empty_room_without_error() {
        let dir = tempfile::tempdir().unwrap();
        migrate(dir.path());
        let ctx = context(dir.path(), "lead");
        let read = ReadCoordinationThread
            .execute(&ctx, json!({}))
            .await
            .unwrap();
        let data = &read.value["data"];
        assert!(data["messages"].as_array().unwrap().is_empty());
        assert_eq!(data["may_have_more"], false);
        assert_eq!(data["newest_sequence"], 0);
    }

    fn direct_event(actor_kind: &str, origin: Option<&str>) -> CoordinationEvent {
        let mut payload = json!({"body": "x", "recipient": "agent:snippet"});
        if let Some(origin) = origin {
            payload["origin_session"] = json!(origin);
        }
        CoordinationEvent {
            event_id: format!("e-{actor_kind}-{origin:?}"),
            thread_id: "direct:agent:snippet|human:local".into(),
            partition_key: "thread:x".into(),
            sequence: 0,
            event_type: "direct_message.sent".into(),
            actor_kind: actor_kind.into(),
            actor_id: if actor_kind == "human" {
                "local".into()
            } else {
                "snippet".into()
            },
            payload_version: 1,
            payload,
            causation_id: None,
            correlation_id: None,
            idempotency_key: "k".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
        }
    }

    #[test]
    fn the_newest_human_message_decides_where_a_reply_goes() {
        // The agent's own earlier reply sits between the two questions; it must
        // not be mistaken for the question being answered now.
        let events = vec![
            direct_event("human", Some("ws-a")),
            direct_event("agent", None),
            direct_event("human", Some("ws-b")),
        ];
        assert_eq!(latest_human_origin(&events), Some("ws-b"));
    }

    #[test]
    fn a_human_message_without_a_session_does_not_redirect() {
        let events = vec![direct_event("human", None)];
        assert_eq!(latest_human_origin(&events), None);
    }

    #[tokio::test]
    async fn a_reply_to_the_human_is_routed_to_the_session_that_asked() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        let state = crate::harness::HarnessState::blank("/tmp/ws", Some("asking".into()));
        db.import_session(
            "ws-a",
            "key",
            &state,
            &crate::conversations::SessionExtras::default(),
        )
        .unwrap();
        db.send_direct_message_from(
            ("human", "local"),
            ("agent", "snippet"),
            "did the dispatch land?",
            "k1",
            "2026-01-01T00:00:00Z",
            Some("ws-a"),
        )
        .unwrap();

        assert_eq!(
            reply_session_for_agent(&db, "snippet", "local").as_deref(),
            Some("ws-a"),
            "a reply addressed to the person belongs in the session that asked"
        );
    }

    #[tokio::test]
    async fn a_reply_is_not_routed_to_a_session_the_store_does_not_have() {
        // A stale origin must fall back to the human thread: redirecting into a
        // session that no longer exists is a delivery that can never land.
        let db = Store::open_in_memory().unwrap();
        db.send_direct_message_from(
            ("human", "local"),
            ("agent", "snippet"),
            "hello",
            "k1",
            "2026-01-01T00:00:00Z",
            Some("gone"),
        )
        .unwrap();

        assert_eq!(reply_session_for_agent(&db, "snippet", "local"), None);
    }

    #[tokio::test]
    async fn task_coordination_and_lease_handoff_flow() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        db.create_agent(&Agent {
            id: "agent-a".into(),
            display_name: "Agent A".into(),
            handle: "agent_a".into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        })
        .unwrap();
        db.create_agent(&Agent {
            id: "agent-b".into(),
            display_name: "Agent B".into(),
            handle: "agent_b".into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        })
        .unwrap();

        let task = crate::coordination::Task::filed_by_human(
            "t1".into(),
            "Title".into(),
            "Desc".into(),
            "sess-1".into(),
            0,
            "2026-01-01T00:00:00Z".into(),
        );
        db.create_task(&task).unwrap();
        db.add_task_agent_full(
            "t1",
            "agent-a",
            "implementer",
            None,
            "",
            "active",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        db.add_task_agent_full(
            "t1",
            "agent-b",
            "reviewer",
            None,
            "",
            "waiting",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();

        let ctx_a = ToolContext::new(dir.path())
            .unwrap()
            .with_store_path(dir.path().join("snippet.db"))
            .with_durable_session_id("sess-1")
            .with_agent_id("agent-a");

        let res = MessageLead
            .execute(
                &ctx_a,
                json!({"task_id": "t1", "message": "Need clarification on auth"}),
            )
            .await
            .unwrap();
        assert_eq!(res.value["status"], "success");

        let t = db.get_task("t1").unwrap().unwrap();
        assert_eq!(t.notifications.len(), 1);
        assert_eq!(t.notifications[0].target, "lead");
        assert!(
            t.notifications[0]
                .message
                .contains("Need clarification on auth")
        );

        let res = PostTaskCoordination
            .execute(
                &ctx_a,
                json!({"task_id": "t1", "body": "Auth implementation ready for review"}),
            )
            .await
            .unwrap();
        assert_eq!(res.value["status"], "success");

        db.transfer_task_session_lease("t1", "agent-a", "agent-b")
            .unwrap();

        // Verify InspectTask provides maximum visibility
        let ctx_b = ToolContext::new(dir.path())
            .unwrap()
            .with_store_path(dir.path().join("snippet.db"))
            .with_durable_session_id("sess-1")
            .with_agent_id("agent-b");

        let inspect_res = InspectTask
            .execute(&ctx_b, json!({"task_id": "t1"}))
            .await
            .unwrap();
        assert_eq!(inspect_res.value["status"], "success");
        let val = &inspect_res.value["data"];
        assert_eq!(val["task_id"], "t1");
        assert_eq!(val["title"], "Title");
        assert_eq!(val["roster"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn send_agent_message_schema_and_reply_reaction_behavior() {
        let def = SendAgentMessage.definition();
        assert!(def.description.contains(
            "reaction acknowledges the message in reply_to without words (check, eyes, thumbs_up, question, thinking); it does not answer a question or authorize action."
        ));
        let props = &def.input_schema["properties"];
        assert_eq!(props["reply_to"]["type"], "string");
        assert_eq!(
            props["reaction"]["enum"],
            json!(["check", "eyes", "thumbs_up", "question", "thinking"])
        );

        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["sender", "peer"] {
            db.create_agent(&Agent {
                id: id.into(),
                display_name: id.into(),
                handle: id.into(),
                kind: AgentKind::Worker,
                status: AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        }
        let ctx = context(dir.path(), "s-sender").with_agent_id("sender");

        let first = SendAgentMessage
            .execute(&ctx, json!({"to": "peer", "body": "can you verify?"}))
            .await
            .unwrap();
        let target_id = first.value["data"]["event_id"]
            .as_str()
            .unwrap()
            .to_string();

        assert!(
            SendAgentMessage
                .execute(&ctx, json!({"to": "peer", "reaction": "eyes"}))
                .await
                .is_err()
        );
        assert!(
            SendAgentMessage
                .execute(&ctx, json!({"to": "peer", "body": ""}))
                .await
                .is_err()
        );

        SendAgentMessage
            .execute(
                &ctx,
                json!({
                    "to": "peer",
                    "reply_to": target_id,
                    "reaction": "eyes",
                    "body": "ignored text",
                }),
            )
            .await
            .unwrap();

        SendAgentMessage
            .execute(
                &ctx,
                json!({
                    "to": "peer",
                    "reply_to": target_id,
                    "body": "all set",
                }),
            )
            .await
            .unwrap();

        let thread = crate::coordination::direct_thread_id(("agent", "sender"), ("agent", "peer"));
        let events = db.direct_thread_events(&thread, 0, 10).unwrap();
        assert_eq!(events.len(), 3);
        assert_eq!(events[1].payload["body"], "");
        assert_eq!(events[1].payload["kind"], "reaction");
        assert_eq!(events[1].payload["reaction"], "eyes");
        assert_eq!(events[1].payload["reply_to"], target_id);
        assert_eq!(events[2].payload["body"], "all set");
        assert!(events[2].payload.get("reply_to").is_none());

        let human = crate::coordination::LOCAL_HUMAN_ID;
        let thread = crate::coordination::direct_thread_id(("agent", "sender"), ("human", human));
        let said = db
            .send_direct_message_typed(
                ("human", human),
                ("agent", "sender"),
                "do it",
                "k-human",
                &now_rfc3339(),
                None,
                None,
                None,
                Default::default(),
            )
            .unwrap();
        let said_id = said.event_id.clone();
        db.without_tips();
        for (session, quote, quoted) in [
            ("s-sender", said_id.as_str(), false),
            ("inbox-sender", said_id.as_str(), true),
            ("inbox-sender", "human", false),
            ("inbox-sender", target_id.as_str(), false),
        ] {
            let ctx = context(dir.path(), session).with_agent_id("sender");
            SendAgentMessage
                .execute(
                    &ctx,
                    json!({"to": "human", "reply_to": quote, "body": "on it"}),
                )
                .await
                .unwrap();
            let last = db
                .direct_thread_events(&thread, 0, 50)
                .unwrap()
                .pop()
                .unwrap();
            assert_eq!(
                last.payload.get("reply_to").is_some(),
                quoted,
                "{session} {quote}"
            );
        }
    }

    #[tokio::test]
    async fn send_agent_message_forward_quotes_body_sets_payload_and_checks_access() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["a", "b", "outsider"] {
            db.create_agent(&Agent {
                id: id.into(),
                display_name: id.into(),
                handle: id.into(),
                kind: AgentKind::Worker,
                status: AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        }
        let long_tail = "x".repeat(1600);
        let raw_body = format!("first   line\n\nsecond\tline {long_tail}");
        let orig = db
            .send_direct_message_typed(
                ("human", crate::coordination::LOCAL_HUMAN_ID),
                ("agent", "a"),
                &raw_body,
                "k-orig",
                "2026-01-01T00:00:00Z",
                None,
                None,
                None,
                Default::default(),
            )
            .unwrap();

        // An agent not on the thread cannot forward the event.
        let outsider_ctx = context(dir.path(), "s-outsider").with_agent_id("outsider");
        let denied = SendAgentMessage
            .execute(
                &outsider_ctx,
                json!({
                    "to": "b",
                    "forward": orig.event_id,
                    "body": "leak",
                }),
            )
            .await;
        assert!(denied.is_err());

        // Agent `a` can forward to peer `b`.
        let a_ctx = context(dir.path(), "inbox-a").with_agent_id("a");
        SendAgentMessage
            .execute(
                &a_ctx,
                json!({
                    "to": "b",
                    "forward": orig.event_id,
                    "body": "please check",
                }),
            )
            .await
            .unwrap();

        let ab_thread = crate::coordination::direct_thread_id(("agent", "a"), ("agent", "b"));
        let ab_events = db.direct_thread_events(&ab_thread, 0, 10).unwrap();
        assert_eq!(ab_events.len(), 1);
        let fwd = &ab_events[0];
        let expected_clipped: String = raw_body
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .chars()
            .take(1500)
            .collect();
        assert_eq!(expected_clipped.chars().count(), 1500);
        assert_eq!(fwd.payload["body"], "please check");
        assert_eq!(
            fwd.payload["forwarded_from"],
            json!({
                "event_id": orig.event_id,
                "thread_id": orig.thread_id,
                "actor_kind": "human",
                "actor_id": "local",
                "created_at": "2026-01-01T00:00:00Z",
                "text": expected_clipped,
            })
        );
        assert!(fwd.payload.get("about_thread").is_none());

        // Forwarding a human message to a task sets about_thread to the original thread.
        let mut task = crate::coordination::Task::filed_by_human(
            "t-fwd".into(),
            "Forward task".into(),
            "desc".into(),
            "s1".into(),
            0,
            "2026-01-01T00:00:00Z".into(),
        );
        task.status = TaskStatus::InProgress;
        task.session_id = "task-sess-fwd".into();
        db.create_task(&task).unwrap();
        db.import_session(
            "task-sess-fwd",
            "wk",
            &crate::harness::HarnessState::blank("/tmp", None),
            &crate::conversations::SessionExtras::default(),
        )
        .unwrap();
        SendAgentMessage
            .execute(
                &a_ctx,
                json!({
                    "to": "task:t-fwd",
                    "forward": orig.event_id,
                    "body": "on your task",
                }),
            )
            .await
            .unwrap();
        let task_thread =
            crate::coordination::direct_thread_id(("agent", "a"), ("session", "task-sess-fwd"));
        let task_events = db.direct_thread_events(&task_thread, 0, 10).unwrap();
        assert_eq!(task_events.len(), 1);
        assert_eq!(task_events[0].payload["about_thread"], orig.thread_id);
        assert_eq!(
            task_events[0].payload["forwarded_from"]["event_id"],
            orig.event_id
        );

        // Forwarding a human post from a task room sets no about_thread.
        db.add_task_agent_full(
            "t-fwd",
            "a",
            "implementer",
            Some("task-sess-fwd"),
            "",
            "active",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        let room_post = db
            .append_event(&CoordinationEvent {
                event_id: uuid::Uuid::new_v4().to_string(),
                thread_id: task.thread_id.clone(),
                partition_key: format!("thread:{}", task.thread_id),
                sequence: 0,
                event_type: "message.posted".into(),
                actor_kind: "human".into(),
                actor_id: crate::coordination::LOCAL_HUMAN_ID.into(),
                payload_version: 1,
                payload: json!({"body": "note in task room"}),
                causation_id: None,
                correlation_id: None,
                idempotency_key: "k-room-post".into(),
                created_at: "2026-01-01T00:00:01Z".into(),
            })
            .unwrap();
        SendAgentMessage
            .execute(
                &a_ctx,
                json!({
                    "to": "task:t-fwd",
                    "forward": room_post.event_id,
                    "body": "from room",
                }),
            )
            .await
            .unwrap();
        let task_events = db.direct_thread_events(&task_thread, 0, 10).unwrap();
        assert_eq!(task_events.len(), 2);
        assert!(task_events[1].payload.get("about_thread").is_none());
        assert_eq!(
            task_events[1].payload["forwarded_from"]["event_id"],
            room_post.event_id
        );
    }

    #[tokio::test]
    async fn forwarding_a_long_message_keeps_its_attachments() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["a", "b"] {
            db.create_agent(&Agent {
                id: id.into(),
                display_name: id.into(),
                handle: id.into(),
                kind: AgentKind::Worker,
                status: AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        }
        let marker = "[attached file — Q3 report.pdf; read it at this exact path: /u/0a1b.pdf]";
        let image =
            "[attached image — call view_image on this exact path to see it: /u/screen.png]";
        let body = format!("{}\n\n{marker}\n\n{image}", "x".repeat(1600));
        let human = ("human", crate::coordination::LOCAL_HUMAN_ID);
        let at = "2026-01-01T00:00:00Z";

        let direct = db
            .send_direct_message_typed(
                human,
                ("agent", "a"),
                &body,
                "k-direct",
                at,
                None,
                None,
                None,
                Default::default(),
            )
            .unwrap();
        let group = db
            .create_group("G", human, &["a".into(), "b".into()], Some("a"), at)
            .unwrap();
        let group = db
            .post_group_message(&group.id, ("agent", "b"), &body, &[], None, "k-group", at)
            .unwrap();

        let ctx = context(dir.path(), "inbox-a").with_agent_id("a");
        db.without_tips();
        for source in [&direct, &group] {
            for (to, peer) in [("b", ("agent", "b")), ("human", human)] {
                SendAgentMessage
                    .execute(&ctx, json!({"to": to, "forward": source.event_id}))
                    .await
                    .unwrap();
                let thread = crate::coordination::direct_thread_id(("agent", "a"), peer);
                let sent = db
                    .recent_direct_thread_events(&thread, 1)
                    .unwrap()
                    .pop()
                    .unwrap();
                let quote = &sent.payload["forwarded_from"];
                assert_eq!(quote["event_id"], source.event_id);
                let text = quote["text"].as_str().unwrap();
                assert_eq!(text, format!("{} {marker} {image}", "x".repeat(1500)));
                let forwarded = crate::attachments::parse(text);
                assert_eq!(forwarded.len(), 2, "{forwarded:?}");
                assert_eq!(json!(forwarded), source.payload["attachments"]);
            }
        }
    }

    #[tokio::test]
    async fn share_artifact_payload_shape_channels_and_unknown_errors() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["sender", "peer"] {
            db.create_agent(&Agent {
                id: id.into(),
                display_name: id.into(),
                handle: id.into(),
                kind: AgentKind::Worker,
                status: AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        }
        let session = format!("test-share-{}", Uuid::new_v4());
        let ctx = context(dir.path(), &session).with_agent_id("sender");

        let err = ShareArtifactTool
            .execute(&ctx, json!({"artifact_id": "missing", "to": "human"}))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown artifact"), "{err}");

        let page = dir.path().join("report.html");
        std::fs::write(
            &page,
            "<!doctype html><title>Weekly Report</title><h1>Hi</h1>",
        )
        .unwrap();
        let presented =
            crate::artifacts::present(&session, &page, Some("Weekly Report"), None, None).unwrap();
        assert_eq!(presented.version, 1);
        let aid = presented.artifact.id.clone();

        let shared_human = ShareArtifactTool
            .execute(&ctx, json!({"artifact_id": aid, "to": "human"}))
            .await
            .unwrap();
        let art = &shared_human.value["data"]["artifact"];
        assert_eq!(art["session"], session);
        assert_eq!(art["id"], aid);
        assert_eq!(art["title"], "Weekly Report");
        assert_eq!(art["version"], 1);
        assert_eq!(art["kind"], "html");
        assert_eq!(
            shared_human.value["data"]["ref"],
            format!("artifact:{session}/{aid}@1")
        );
        let url = art["url"].as_str().unwrap();
        assert!(url.starts_with("/a/"), "{url}");

        let parts: Vec<&str> = url.trim_start_matches("/a/").splitn(3, '/').collect();
        let exp: i64 = parts[0].parse().unwrap();
        let now = chrono::Utc::now().timestamp();
        assert!(
            exp >= now + 29 * 86_400 && exp <= now + 31 * 86_400,
            "exp={exp}, now={now}"
        );
        let resolved =
            crate::artifacts::resolve_signed(&artifact_signing_secret(), exp, parts[1], parts[2]);
        assert!(resolved.is_some_and(|p| p.is_file()));

        let human_thread = crate::coordination::direct_thread_id(
            ("agent", "sender"),
            ("human", crate::coordination::LOCAL_HUMAN_ID),
        );
        let human_events = db.direct_thread_events(&human_thread, 0, 10).unwrap();
        assert_eq!(human_events.len(), 1);
        assert_eq!(human_events[0].payload["body"], "Weekly Report");
        assert_eq!(human_events[0].payload["artifact"], *art);

        ShareArtifactTool
            .execute(
                &ctx,
                json!({
                    "artifact_id": aid,
                    "to": "peer",
                    "note": "Check this chart"
                }),
            )
            .await
            .unwrap();
        let peer_thread =
            crate::coordination::direct_thread_id(("agent", "sender"), ("agent", "peer"));
        let peer_events = db.direct_thread_events(&peer_thread, 0, 10).unwrap();
        assert_eq!(peer_events.len(), 1);
        assert_eq!(peer_events[0].payload["body"], "Check this chart");
        assert_eq!(peer_events[0].payload["artifact"]["id"], aid);

        ShareArtifactTool
            .execute(
                &ctx,
                json!({
                    "artifact_id": aid,
                    "to": "channel:chat",
                    "note": "Posted on chat"
                }),
            )
            .await
            .unwrap();
        let human_events = db.direct_thread_events(&human_thread, 0, 10).unwrap();
        assert_eq!(human_events.len(), 2);
        assert_eq!(human_events[1].payload["body"], "Posted on chat");
        assert_eq!(human_events[1].payload["channel"], "chat");
        assert_eq!(human_events[1].payload["artifact"]["id"], aid);

        let bad_chan = ShareArtifactTool
            .execute(&ctx, json!({"artifact_id": aid, "to": "channel:voice"}))
            .await
            .unwrap_err()
            .to_string();
        assert!(bad_chan.contains("supported targets"), "{bad_chan}");

        crate::artifacts::delete_session(&session);
    }

    fn assert_loose_invalid_input(result: ToolResult, instruction: &str) {
        assert_eq!(result.value["status"], "error", "{:?}", result.value);
        let error = &result.value["error"];
        assert_eq!(error["code"], "coordination_invalid_input");
        assert_eq!(error["retryable"], false);
        assert_eq!(error["message"], instruction);
    }

    #[tokio::test]
    async fn loose_track_requires_a_human_chat_for_artifact_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        let ctx = context(dir.path(), "inbox-owner").with_agent_id("owner");
        db.with_connection(|c| {
            c.execute(
                "INSERT INTO loose_origins(inbox_id,message_id,owner,eligible)
                 VALUES('event','origin','owner',1)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
        let result = OpenThreadTrack
            .execute(
                &ctx,
                json!({"title":"Send report", "message_id":"origin", "require_artifact_delivery":true}),
            )
            .await
            .unwrap();
        assert_loose_invalid_input(
            result,
            "Artifact delivery requires an open request from a human group chat or direct chat",
        );
    }

    #[tokio::test]
    async fn loose_update_preserves_artifact_selection_and_fulfilling_task_instructions() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        let session = format!("inbox-{}", Uuid::new_v4());
        let owner = session.trim_start_matches("inbox-");
        let ctx = context(dir.path(), &session).with_agent_id(owner);
        let tracked = OpenThreadTrack
            .execute(
                &ctx,
                json!({"title":"Check report", "request_key":"report"}),
            )
            .await
            .unwrap();
        let id = tracked.value["data"]["id"].as_str().unwrap();
        let path = dir.path().join("report.txt");
        std::fs::write(&path, "report").unwrap();
        let report = crate::artifacts::present(&session, &path, None, None, None).unwrap();
        let selection = OpenThreadUpdate
            .execute(
                &ctx,
                json!({"id":id, "version":1, "select_artifact":report.artifact.id,
                       "artifact_version":report.version}),
            )
            .await
            .unwrap();
        crate::artifacts::delete_session(&session);
        assert_loose_invalid_input(selection, "not an artifact request");

        let now = chrono::Utc::now().to_rfc3339();
        let task = crate::coordination::Task::filed_by_human(
            "report".into(),
            "Check report".into(),
            "Verify figures".into(),
            "work-report".into(),
            0,
            now.clone(),
        );
        db.create_task(&task).unwrap();
        let linked = db
            .link_open_thread_task(id, owner, 1, &task.id, true, &now)
            .unwrap()
            .unwrap();
        let result = OpenThreadUpdate
            .execute(
                &ctx,
                json!({"id":id, "version":linked.version, "state":"done", "reason":"checked"}),
            )
            .await
            .unwrap();
        assert_loose_invalid_input(
            result,
            "The fulfilling task must finish with any required review before closing this follow-up",
        );
    }

    #[tokio::test]
    async fn loose_update_validation_error_shows_the_accepted_shapes() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = context(dir.path(), "inbox-owner").with_agent_id("owner");
        let expected = concat!(
            "loose.update accepts exactly one operation per call. Working done call: ",
            "loose.update {\"id\":\"thread-id\",\"version\":3,\"state\":\"done\",\"reason\":\"outcome evidence\"}. ",
            "Other single operations are check_in, task_id, title/detail, owner, or select_artifact with artifact_version. ",
            "state=done requires a non-empty reason. Check events must be settled separately with ",
            "event.ack {\"ids\":\"check-event-id\"} or event.noop {\"ids\":\"check-event-id\"}; do not pass re= on loose tools."
        );

        for args in [
            json!({"id":"thread-id","version":3}),
            json!({"id":"thread-id","version":3,"state":"done","reason":"outcome evidence","check_in":"future-RFC3339-time"}),
            json!({"id":"thread-id","version":3,"state":"done"}),
            json!({"id":"thread-id","version":3,"state":"done","reason":"  "}),
        ] {
            let result = OpenThreadUpdate.execute(&ctx, args).await.unwrap();
            assert_eq!(result.value["status"], "error");
            assert_eq!(result.value["error"]["message"], expected);
        }
    }

    #[tokio::test]
    async fn apk_request_survives_worker_done_and_failed_send_then_delivers_once_to_origin() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        let owner = format!("desk-{}", Uuid::new_v4());
        db.create_agent(&Agent {
            id: owner.clone(),
            display_name: owner.clone(),
            handle: owner.clone(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        })
        .unwrap();
        let session = format!("inbox-{owner}");
        let ctx = context(dir.path(), &session).with_agent_id(&owner);
        let now = "2026-12-18T00:00:00Z";
        let group = db
            .create_group(
                "Release chat",
                ("human", "human"),
                &[owner.clone()],
                None,
                now,
            )
            .unwrap();
        let origin = db
            .post_group_message(
                &group.id,
                ("human", "human"),
                "Send the Android APK",
                &[],
                None,
                "human-request",
                now,
            )
            .unwrap();
        db.with_connection(|c| {
            c.execute(
                "INSERT INTO loose_origins(inbox_id,message_id,owner,thread_id,eligible)
                VALUES('inbox-event',?1,?2,?3,1)",
                rusqlite::params![origin.event_id, owner, group.id],
            )?;
            Ok(())
        })
        .unwrap();
        let tracked = OpenThreadTrack.execute(&ctx, json!({
            "title":"Send the Android APK", "message_id":origin.event_id, "require_artifact_delivery":true,
        })).await.unwrap();
        assert_eq!(tracked.value["status"], "success", "{:?}", tracked.value);
        let request = tracked.value["data"]["id"].as_str().unwrap();
        let task = crate::coordination::Task::dispatched_to(
            "release".into(),
            "worker".into(),
            "Build the APK".into(),
            "Android only".into(),
            vec![],
            crate::coordination::HandoffMode::Resume,
            "agent",
            &owner,
            now.into(),
        );
        db.create_task(&task).unwrap();
        db.link_open_thread_task(request, &owner, 1, &task.id, true, now)
            .unwrap()
            .unwrap();
        db.move_task(&task.id, TaskStatus::Done, "Build succeeded", now)
            .unwrap();
        assert_eq!(db.reconcile_open_thread_tasks(now, 10).unwrap(), 1);
        let open = db.list_open_threads(Some(&owner), None).unwrap().remove(0);
        assert_eq!(open.state, "open");
        let premature_close = OpenThreadUpdate
            .execute(
                &ctx,
                json!({"id":request, "version":open.version, "state":"done", "reason":"worker done"}),
            )
            .await
            .unwrap();
        assert_loose_invalid_input(
            premature_close,
            "This request stays open until you attach the selected artifact version in the original chat",
        );

        let worker = format!("build-{}", Uuid::new_v4());
        db.import_session(
            &worker,
            "wk",
            &crate::harness::HarnessState::blank("/tmp", None),
            &Default::default(),
        )
        .unwrap();
        db.set_session_managed_by(&worker, "agent").unwrap();
        db.set_session_role(&worker, "standard", Some(&owner))
            .unwrap();
        let apk = dir.path().join("test.apk");
        std::fs::write(&apk, "test fixture, not an actual build").unwrap();
        let source_title = "Snippet Android main@abc1234 arm64";
        let built =
            crate::artifacts::present(&worker, &apk, Some(source_title), None, None).unwrap();
        mirror_origin_artifact(&context(dir.path(), &worker), &worker, &built.artifact);
        // The worker notice is private. An actual share in the original group is still owed.
        let internal =
            crate::coordination::direct_thread_id(("session", &worker), ("agent", &owner));
        let notice = db.direct_thread_events(&internal, 0, 10).unwrap();
        assert_eq!(notice.len(), 1);
        assert_eq!(notice[0].payload["artifact"]["title"], source_title);
        assert_eq!(db.events_for_thread(&group.id, 0, 20).unwrap().len(), 1);
        let send = json!({"to":group.id, "session":worker, "artifact_id":built.artifact.id,
            "title":"Latest Android APK", "version":built.version, "request_id":request});
        // Both are valid and belong to this desk. Only the version deliberately selected for this request settles it.
        let unselected = ShareArtifactTool
            .execute(&ctx, send.clone())
            .await
            .unwrap_err()
            .error_value();
        assert_eq!(unselected["error"]["code"], "artifact_delivery_mismatch");
        assert_eq!(unselected["error"]["field"], "request_id");
        assert!(unselected["error"]["correlation_id"].as_str().is_some());
        assert_eq!(
            unselected["error"]["allowed_next_actions"][0]["tool"],
            "loose.list"
        );
        let selection = OpenThreadUpdate.execute(&ctx, json!({
            "id":request, "version":open.version, "select_artifact":built.artifact.id, "artifact_session":worker, "artifact_version":built.version
        })).await.unwrap();
        assert_eq!(selection.value["status"], "success", "{}", selection.value);
        let other = dir.path().join("notes.txt");
        std::fs::write(&other, "a real but different deliverable").unwrap();
        let other = crate::artifacts::present(&worker, &other, Some("Notes"), None, None).unwrap();
        let mut wrong_file = send.clone();
        wrong_file["artifact_id"] = json!(other.artifact.id);
        wrong_file["version"] = json!(other.version);
        assert!(ShareArtifactTool.execute(&ctx, wrong_file).await.is_err());
        std::fs::write(&apk, "another real APK version").unwrap();
        let later = crate::artifacts::present(
            &worker,
            &apk,
            Some(source_title),
            Some(&built.artifact.id),
            None,
        )
        .unwrap();
        assert_ne!(built.version, later.version);
        let mut wrong_existing_version = send.clone();
        wrong_existing_version["version"] = json!(later.version);
        assert!(
            ShareArtifactTool
                .execute(&ctx, wrong_existing_version)
                .await
                .is_err()
        );
        assert_eq!(db.events_for_thread(&group.id, 0, 20).unwrap().len(), 1);
        assert_eq!(
            db.list_open_threads(Some(&owner), None).unwrap()[0].state,
            "open"
        );
        let mut wrong_chat = send.clone();
        wrong_chat["to"] = json!("human");
        assert!(ShareArtifactTool.execute(&ctx, wrong_chat).await.is_err());
        let mut wrong_version = send.clone();
        wrong_version["version"] = json!(999);
        assert!(
            ShareArtifactTool
                .execute(&ctx, wrong_version)
                .await
                .is_err()
        );

        // Inject a failure after the chat event has been appended inside the transaction.
        db.with_connection(|c| c.execute_batch(
            "CREATE TRIGGER fail_delivery BEFORE UPDATE ON open_threads WHEN NEW.settled_via='artifact_delivery'
             BEGIN SELECT RAISE(ABORT,'test delivery transaction failure'); END;"
        )).unwrap();
        let failed_delivery = ShareArtifactTool
            .execute(&ctx, send.clone())
            .await
            .unwrap_err()
            .error_value();
        assert_eq!(failed_delivery["error"]["code"], "coordination_store_error");
        let message = failed_delivery["error"]["message"].as_str().unwrap();
        assert!(
            !message.contains("test delivery transaction failure"),
            "{message}"
        );
        assert!(
            !message.to_ascii_lowercase().contains("sqlite"),
            "{message}"
        );
        assert!(
            failed_delivery["error"]["correlation_id"]
                .as_str()
                .is_some()
        );
        assert_eq!(db.events_for_thread(&group.id, 0, 20).unwrap().len(), 1);
        assert_eq!(
            db.list_open_threads(Some(&owner), None).unwrap()[0].state,
            "open"
        );
        db.with_connection(|c| c.execute_batch("DROP TRIGGER fail_delivery"))
            .unwrap();

        let first = ShareArtifactTool.execute(&ctx, send.clone()).await.unwrap();
        let mut retry = send.clone();
        retry["title"] = json!("A different display label");
        let replay = ShareArtifactTool.execute(&ctx, retry).await.unwrap();
        assert_eq!(
            replay.value["data"]["artifact"]["title"],
            "Latest Android APK"
        );
        assert_eq!(replay.value["data"]["link_refreshed"], false);
        let expected_ref = format!("artifact:{worker}/{}@{}", built.artifact.id, built.version);
        assert_eq!(first.value["data"]["ref"], expected_ref);
        assert_eq!(replay.value["data"]["ref"], expected_ref);
        assert_eq!(first.value["data"]["request_closed"], true);
        assert_eq!(replay.value["data"]["replayed"], true);
        assert_eq!(
            first.value["data"]["event_id"],
            replay.value["data"]["event_id"]
        );
        assert!(db.group_post_answered(&origin).unwrap());
        assert_eq!(db.group_post_replies(&origin.event_id).unwrap().len(), 1);
        // Synthetic expiry: the original card no longer resolves, but the
        // exact selected file is still present. A retry repairs the same card.
        let event_id = first.value["data"]["event_id"].as_str().unwrap();
        db.with_connection(|c| c.execute(
            "UPDATE board_events SET payload_json=json_set(payload_json,'$.artifact.url','/a/1/expired/path') WHERE event_id=?1",
            [event_id],
        )).unwrap();
        let repaired = ShareArtifactTool.execute(&ctx, send).await.unwrap();
        assert_eq!(repaired.value["data"]["ref"], expected_ref);
        assert_eq!(repaired.value["data"]["replayed"], true);
        assert_eq!(repaired.value["data"]["link_refreshed"], true);
        assert_eq!(repaired.value["data"]["event_id"], event_id);
        assert!(artifact_download_readable(
            &artifact_signing_secret(),
            &repaired.value["data"]["artifact"]["url"]
        ));
        let events = db.events_for_thread(&group.id, 0, 20).unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(
            events[1].payload["artifact"]["url"],
            repaired.value["data"]["artifact"]["url"]
        );
        assert_eq!(events[1].payload["artifact"]["title"], "Latest Android APK");
        assert_eq!(events[1].payload["body"], "Latest Android APK");
        assert_eq!(events[1].payload["artifact"]["session"], worker);
        assert_eq!(events[1].payload["artifact"]["id"], built.artifact.id);
        assert_eq!(
            crate::artifacts::get(&worker, &built.artifact.id)
                .unwrap()
                .title,
            source_title
        );
        assert_eq!(events[1].payload["artifact"]["version"], built.version);
        assert_eq!(events[1].payload["in_reply_to"], origin.event_id);
        let done = db
            .list_open_threads(Some(&owner), Some("done"))
            .unwrap()
            .remove(0);
        assert_eq!(
            done.settled_link.as_deref(),
            first.value["data"]["event_id"].as_str()
        );
        crate::artifacts::delete_session(&worker);
    }

    /// A desk that owes a file to a human group, with the file presented.
    struct OwedFile {
        dir: tempfile::TempDir,
        db: Store,
        session: String,
        owner: String,
        group: String,
        request: String,
        file: std::path::PathBuf,
        artifact: String,
    }

    impl OwedFile {
        async fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let db = migrate(dir.path());
            let session = format!("inbox-{}", Uuid::new_v4());
            let owner = session.trim_start_matches("inbox-").to_string();
            db.create_agent(&chat_agent(&owner)).unwrap();
            db.create_agent(&chat_agent("colleague")).unwrap();
            let group = db
                .create_group(
                    "Release",
                    ("human", "human"),
                    &[owner.clone(), "colleague".into()],
                    None,
                    CHAT_T0,
                )
                .unwrap()
                .id;
            let origin = db
                .post_group_message(
                    &group,
                    ("human", "human"),
                    "Send it",
                    &[],
                    None,
                    "ask",
                    CHAT_T0,
                )
                .unwrap()
                .event_id;
            db.with_connection(|c| {
                c.execute(
                    "INSERT INTO loose_origins(inbox_id,message_id,owner,thread_id,eligible)
                     VALUES('event',?1,?2,?3,1)",
                    rusqlite::params![origin, owner, group],
                )
            })
            .unwrap();
            let file = dir.path().join("report.txt");
            std::fs::write(&file, "one").unwrap();
            let artifact = crate::artifacts::present(&session, &file, None, None, None)
                .unwrap()
                .artifact
                .id;
            let mut owed = Self {
                dir,
                db,
                session,
                owner,
                group,
                request: String::new(),
                file,
                artifact,
            };
            let tracked = OpenThreadTrack
                .execute(
                    &owed.ctx(),
                    json!({"title":"Send it", "message_id":origin, "require_artifact_delivery":true}),
                )
                .await
                .unwrap();
            owed.request = tracked.value["data"]["id"].as_str().unwrap().into();
            owed
        }

        fn ctx(&self) -> ToolContext {
            context(self.dir.path(), &self.session).with_agent_id(&self.owner)
        }

        fn args(&self, extra: Value) -> Value {
            let mut args = json!({"to":self.group, "artifact_id":self.artifact, "version":1,
                "request_id":self.request, "request_version":1});
            for (key, value) in extra.as_object().unwrap() {
                args[key.as_str()] = value.clone();
            }
            args
        }

        async fn share(&self, extra: Value) -> Result<Value, Value> {
            ShareArtifactTool
                .execute(&self.ctx(), self.args(extra))
                .await
                .map(|r| r.value["data"].clone())
                .map_err(|e| e.error_value()["error"].clone())
        }

        fn item(&self) -> crate::coordination::loose_ends::OpenThread {
            self.db
                .with_connection(|c| {
                    c.query_row(
                        &format!("{} WHERE id=?1", crate::coordination::loose_ends::SELECT),
                        [&self.request],
                        crate::coordination::loose_ends::row,
                    )
                })
                .unwrap()
        }

        fn posts(&self) -> usize {
            self.db.events_for_thread(&self.group, 0, 20).unwrap().len() - 1
        }

        /// Refused with `code`, with nothing posted, bound or moved on.
        async fn refuses(&self, extra: Value, code: &str) -> Value {
            let before = json!(self.item());
            let error = self.share(extra.clone()).await.unwrap_err();
            assert_eq!(error["code"], code, "{extra}: {error}");
            assert!(!error["allowed_next_actions"].as_array().unwrap().is_empty());
            assert_eq!(json!(self.item()), before, "{extra}");
            assert_eq!(self.posts(), 0, "{extra}");
            error
        }
    }

    impl Drop for OwedFile {
        fn drop(&mut self) {
            crate::artifacts::delete_session(&self.session);
        }
    }

    #[tokio::test]
    async fn only_the_chosen_file_attached_in_the_original_chat_closes_a_request() {
        let owed = OwedFile::new().await;
        owed.db.without_tips();
        crate::items::bind_session(&owed.db, &owed.session, &owed.owner);
        std::fs::write(&owed.file, "two").unwrap();
        crate::artifacts::present(&owed.session, &owed.file, None, Some(&owed.artifact), None)
            .unwrap();
        let exact = |version: u32, how: &str| {
            format!(
                "<meta id=f ref=artifact:{}/{}@{version}{how}>",
                owed.session, owed.artifact
            )
        };
        let group = |thread: &str, body: String| {
            let args = json!({"action": "post", "thread_id": thread, "body": body});
            async { GroupThread.execute(&owed.ctx(), args).await.unwrap().value["data"].clone() }
        };
        let elsewhere = owed
            .db
            .create_group(
                "Other",
                ("human", "human"),
                &[owed.owner.clone()],
                None,
                CHAT_T0,
            )
            .unwrap()
            .id;
        let refused = async |body: String| {
            let before = (owed.posts(), json!(owed.item()));
            let args = json!({"action": "post", "thread_id": owed.group, "body": body});
            let error = GroupThread.execute(&owed.ctx(), args).await.unwrap_err();
            let error = error.error_value()["error"].clone();
            assert_eq!(error["code"], "request_open", "{error}");
            assert_eq!(error["details"]["request_id"], owed.request);
            assert_eq!((owed.posts(), json!(owed.item())), before);
            error["message"].as_str().unwrap().to_string()
        };
        let attached = format!("The report.\n{}", exact(1, " attach"));
        let unbound = refused(attached.clone()).await;
        assert!(unbound.contains("no version is chosen"), "{unbound}");

        let selected = OpenThreadUpdate
            .execute(
                &owed.ctx(),
                json!({"id": owed.request, "version": 1, "select_artifact": owed.artifact,
                    "artifact_version": 1}),
            )
            .await
            .unwrap();
        assert_ne!(selected.value["status"], "error", "{:?}", selected.value);
        for (thread, body) in [
            (&owed.group, format!("The report.\n{}", exact(1, ""))),
            (
                &owed.group,
                format!("The [report](meta:f).\n{}", exact(1, "")),
            ),
            (&elsewhere, attached.clone()),
        ] {
            let sent = group(thread, body.clone()).await;
            assert!(sent.get("request_closed").is_none(), "{body}");
            assert_eq!(owed.item().state, "open", "{body}");
        }
        let wrong = refused(format!("The report.\n{}", exact(2, " attach"))).await;
        assert!(wrong.contains("version 1"), "{wrong}");

        owed.db
            .with_connection(|c| {
                c.execute_batch(
                    "CREATE TRIGGER fail_close BEFORE UPDATE ON open_threads
                     WHEN NEW.settled_via='artifact_delivery'
                     BEGIN SELECT RAISE(ABORT, 'close failed'); END;",
                )
            })
            .unwrap();
        let posts = owed.posts();
        let args = json!({"action": "post", "thread_id": owed.group, "body": attached});
        assert!(GroupThread.execute(&owed.ctx(), args).await.is_err());
        assert_eq!(
            owed.posts(),
            posts,
            "the message and the closing go together"
        );
        owed.db
            .with_connection(|c| c.execute_batch("DROP TRIGGER fail_close"))
            .unwrap();

        let sent = group(&owed.group, attached.clone()).await;
        assert_eq!(sent["request_closed"], owed.request);
        let item = owed.item();
        assert_eq!(item.state, "done");
        assert_eq!(item.settled_link.as_deref(), sent["event_id"].as_str());
        let id = sent["event_id"].as_str().unwrap();
        assert!(crate::items::read(&owed.db, ("agent", "colleague"), id, "f").is_some());

        let posts = owed.posts();
        let shared = owed.share(json!({"request_version": null})).await.unwrap();
        assert_eq!(shared["replayed"], true);
        assert_eq!(shared["event_id"], sent["event_id"]);
        assert_eq!(owed.posts(), posts, "present.share does not post it twice");
        for actor in [("agent", owed.owner.as_str()), ("human", "human")] {
            let kept = owed.db.unsend_message(id, None, actor, &now_rfc3339());
            assert_eq!(kept.unwrap_err().code(), "settled_request");
        }
        assert!(crate::items::read(&owed.db, ("agent", "colleague"), id, "f").is_some());
        let again = group(&owed.group, attached).await;
        assert!(again.get("request_closed").is_none());
        assert_eq!(owed.item().settled_link, item.settled_link);
    }

    #[tokio::test]
    async fn a_file_owed_twice_closes_only_the_request_that_was_answered() {
        let owed = OwedFile::new().await;
        crate::items::bind_session(&owed.db, &owed.session, &owed.owner);
        let choose = async |request: &str| {
            OpenThreadUpdate
                .execute(
                    &owed.ctx(),
                    json!({"id": request, "version": 1, "select_artifact": owed.artifact,
                        "artifact_version": 1}),
                )
                .await
                .unwrap()
        };
        let origin = owed
            .db
            .post_group_message(
                &owed.group,
                ("human", "human"),
                "And again",
                &[],
                None,
                "ask-2",
                CHAT_T0,
            )
            .unwrap()
            .event_id;
        owed.db
            .with_connection(|c| {
                c.execute(
                    "INSERT INTO loose_origins(inbox_id,message_id,owner,thread_id,eligible)
                     VALUES('event-2',?1,?2,?3,1)",
                    rusqlite::params![origin, owed.owner, owed.group],
                )
            })
            .unwrap();
        let second = OpenThreadTrack
            .execute(
                &owed.ctx(),
                json!({"title":"Send it again", "message_id":origin, "require_artifact_delivery":true}),
            )
            .await
            .unwrap()
            .value["data"]["id"]
            .as_str()
            .unwrap()
            .to_string();
        choose(&owed.request).await;
        choose(&second).await;
        owed.db.without_tips();
        let post = async |extra: Value| {
            let mut args = json!({"action": "post", "thread_id": owed.group, "body": format!(
                "The report.\n<meta id=f ref=artifact:{}/{}@1 attach>", owed.session, owed.artifact
            )});
            for (key, value) in extra.as_object().unwrap() {
                args[key.as_str()] = value.clone();
            }
            agent_send(&owed.ctx(), &GroupThread, args).await
        };
        let unclear = post(json!({})).await.unwrap_err();
        assert!(unclear.contains("more than one request"), "{unclear}");
        let reply = post(json!({"in_reply_to": origin, "reply_stage": "answer"}))
            .await
            .unwrap();
        assert_eq!(reply["request_closed"], second);
        assert_eq!(owed.item().state, "open");
        assert_eq!(
            post(json!({})).await.unwrap()["request_closed"],
            owed.request,
            "only one is left, so nothing is ambiguous"
        );
    }

    #[tokio::test]
    async fn one_call_binds_and_delivers_the_exact_version_once() {
        let owed = OwedFile::new().await;
        std::fs::write(&owed.file, "two").unwrap();
        crate::artifacts::present(&owed.session, &owed.file, None, Some(&owed.artifact), None)
            .unwrap();

        // Without request_version an unbound request is refused, as before.
        owed.refuses(
            json!({"request_version": null}),
            "artifact_delivery_mismatch",
        )
        .await;

        let first = owed.share(json!({})).await.unwrap();
        let exact = format!("artifact:{}/{}@1", owed.session, owed.artifact);
        assert_eq!(first["ref"], exact, "the version named, not the latest");
        assert_eq!(first["request_closed"], true);
        assert_eq!(first["replayed"], false);
        let item = owed.item();
        assert_eq!((item.state.as_str(), item.version), ("done", 3));
        assert_eq!(item.selected_artifact.unwrap()["version"], 1);
        let steps: Vec<String> = owed
            .db
            .with_connection(|c| {
                c.prepare("SELECT action FROM loose_changes WHERE item_id=?1 AND version>1 ORDER BY version")?
                    .query_map([&owed.request], |r| r.get(0))?
                    .collect()
            })
            .unwrap();
        assert_eq!(steps, ["select_artifact", "artifact_delivery"]);

        for request_version in [json!(1), json!(3), json!(null)] {
            let again = owed
                .share(json!({"request_version": request_version}))
                .await
                .unwrap();
            assert_eq!(again["replayed"], true);
            assert_eq!(again["event_id"], first["event_id"]);
        }
        assert!(
            owed.share(json!({"version": 2})).await.is_err(),
            "a repeat cannot swap the delivered version"
        );
        assert_eq!(owed.posts(), 1);
    }

    #[tokio::test]
    async fn replay_refresh_requires_intact_bytes_even_without_request_version() {
        let owed = OwedFile::new().await;
        let first = owed.share(json!({})).await.unwrap();
        let event = first["event_id"].as_str().unwrap();
        let closed = json!(owed.item());
        let copy = crate::artifacts::version_dir(
            &crate::artifacts::session_dir_name(&owed.session),
            &owed.artifact,
            1,
        )
        .unwrap()
        .join("report.txt");
        let card = || owed.db.event_by_id(event).unwrap().unwrap().payload;
        std::fs::write(&copy, "changed").unwrap();
        // Returning the existing receipt is not a new publication.
        let receipt = owed.share(json!({})).await.unwrap();
        assert_eq!(receipt["link_refreshed"], false);
        assert_eq!(receipt["event_id"], event);
        owed.db
            .with_connection(|c| {
                c.execute(
                    "UPDATE board_events SET payload_json=json_set(payload_json,'$.artifact.url','/a/1/expired/path') WHERE event_id=?1",
                    [event],
                )
            })
            .unwrap();
        let expired = card();
        for args in [json!({}), json!({"request_version": null})] {
            let error = owed.share(args).await.unwrap_err();
            assert_eq!(error["code"], "artifact_version_changed");
            assert_eq!(card(), expired);
            assert_eq!(json!(owed.item()), closed);
            assert_eq!(owed.posts(), 1);
        }

        // The original request version is stale after delivery, but still valid for retry.
        std::fs::write(&copy, "one").unwrap();
        let repaired = owed.share(json!({})).await.unwrap();
        assert_eq!(repaired["event_id"], event);
        assert_eq!(repaired["replayed"], true);
        assert_eq!(repaired["link_refreshed"], true);
        assert!(artifact_download_readable(
            &artifact_signing_secret(),
            &card()["artifact"]["url"]
        ));
        assert_eq!(json!(owed.item()), closed);
        assert_eq!(owed.posts(), 1);
    }

    #[tokio::test]
    async fn one_call_delivery_refuses_anything_but_the_exact_file_and_request() {
        let owed = OwedFile::new().await;
        let stale = owed
            .refuses(json!({"request_version": 7}), "artifact_request_stale")
            .await;
        assert_eq!(stale["details"]["actual"], 1);
        let missing = owed
            .refuses(json!({"version": 9}), "artifact_version_missing")
            .await;
        assert!(missing["message"].as_str().unwrap().contains("[1]"));
        owed.refuses(json!({"artifact_id": "nope"}), "artifact_unknown")
            .await;
        owed.refuses(json!({"to": "human"}), "artifact_delivery_mismatch")
            .await;
        let elsewhere = owed
            .db
            .create_group(
                "Other",
                ("human", "human"),
                &[owed.owner.clone()],
                None,
                CHAT_T0,
            )
            .unwrap();
        owed.refuses(json!({"to": elsewhere.id}), "artifact_delivery_mismatch")
            .await;
        owed.refuses(
            json!({"session": "someone-elses-session"}),
            "artifact_session_not_managed",
        )
        .await;
        owed.refuses(json!({"request_id": null}), "artifact_request_required")
            .await;
        for version in [json!(null), json!(0)] {
            assert!(owed.share(json!({"version": version})).await.is_err());
        }

        // Another desk cannot settle or learn about this request.
        let outsider = context(owed.dir.path(), "inbox-outsider").with_agent_id("outsider");
        let path = owed.dir.path().join("other.txt");
        std::fs::write(&path, "other").unwrap();
        let theirs = crate::artifacts::present("inbox-outsider", &path, None, None, None).unwrap();
        let error = ShareArtifactTool
            .execute(
                &outsider,
                owed.args(json!({"artifact_id": theirs.artifact.id})),
            )
            .await
            .unwrap_err()
            .error_value();
        crate::artifacts::delete_session("inbox-outsider");
        assert_eq!(
            error["error"]["code"],
            "artifact_delivery_request_not_found"
        );
        assert_eq!(owed.posts(), 0);

        // Bound to something else in the meantime: the exact current version is not enough.
        std::fs::write(&owed.file, "two").unwrap();
        crate::artifacts::present(&owed.session, &owed.file, None, Some(&owed.artifact), None)
            .unwrap();
        OpenThreadUpdate
            .execute(
                &owed.ctx(),
                json!({"id":owed.request, "version":1, "select_artifact":owed.artifact, "artifact_version":2}),
            )
            .await
            .unwrap();
        owed.refuses(json!({}), "artifact_request_stale").await;
        let bound = owed
            .refuses(
                json!({"request_version": 2}),
                "artifact_request_bound_elsewhere",
            )
            .await;
        assert_eq!(bound["details"]["bound"]["version"], 2);
        let sent = owed
            .share(json!({"request_version": 2, "version": 2}))
            .await
            .unwrap();
        assert_eq!(sent["artifact"]["version"], 2);
        assert_eq!(owed.posts(), 1);
    }

    #[tokio::test]
    async fn one_call_delivery_detects_changed_files_and_binds_nothing_when_it_fails() {
        let owed = OwedFile::new().await;
        let dir = crate::artifacts::version_dir(
            &crate::artifacts::session_dir_name(&owed.session),
            &owed.artifact,
            1,
        )
        .unwrap();
        std::fs::write(dir.join("report.txt"), "tampered").unwrap();
        owed.refuses(json!({}), "artifact_version_changed").await;
        // Presenting the same file again must give a version that can be shared.
        let again = || {
            crate::artifacts::present(&owed.session, &owed.file, None, Some(&owed.artifact), None)
                .unwrap()
        };
        assert_eq!(again().version, 2);
        assert!(again().unchanged);

        // Stored before content checks: the original still passes, a changed one is not vouched for.
        let manifest = dir.parent().unwrap().join("manifest.json");
        let mut old: Value =
            serde_json::from_str(&std::fs::read_to_string(&manifest).unwrap()).unwrap();
        old["versions"][0]
            .as_object_mut()
            .unwrap()
            .remove("stored_hash")
            .unwrap();
        std::fs::write(&manifest, old.to_string()).unwrap();
        owed.refuses(json!({}), "artifact_version_unverifiable")
            .await;
        std::fs::remove_file(dir.join("report.txt")).unwrap();
        owed.refuses(json!({}), "artifact_version_unreadable").await;
        std::fs::write(dir.join("report.txt"), "one").unwrap();

        owed.db
            .with_connection(|c| {
                c.execute_batch(
                    "CREATE TRIGGER fail_delivery BEFORE UPDATE ON open_threads
                     WHEN NEW.settled_via='artifact_delivery'
                     BEGIN SELECT RAISE(ABORT,'forced'); END;",
                )
            })
            .unwrap();
        owed.refuses(json!({}), "coordination_store_error").await;
        owed.db
            .with_connection(|c| c.execute_batch("DROP TRIGGER fail_delivery"))
            .unwrap();
        let sent = owed.share(json!({})).await.unwrap();
        assert_eq!(
            sent["replayed"], false,
            "the same call works once the fault clears"
        );
        assert_eq!(owed.posts(), 1);
    }

    #[test]
    fn stored_content_checks_cover_every_stored_file() {
        let dir = tempfile::tempdir().unwrap();
        let session = format!("test-intact-{}", Uuid::new_v4());
        let assets = [
            "style.css",
            "node_modules/app.js",
            "target/app.js",
            ".hidden/app.js",
        ];
        let mut page = String::new();
        for asset in assets {
            let path = dir.path().join(asset);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, "original").unwrap();
            page.push_str(&format!("<link href=\"{asset}\">"));
        }
        std::fs::write(dir.path().join("page.html"), page).unwrap();
        // A presented folder leaves out the last three; a page brings what it refers to.
        for (source, stored_assets) in [
            (dir.path().join("page.html"), &assets[..]),
            (dir.path().to_path_buf(), &assets[..1]),
        ] {
            let made =
                crate::artifacts::present(&session, &source, Some("Page"), None, None).unwrap();
            let version = made.artifact.latest().unwrap();
            let check = || crate::artifacts::version_intact(&session, &made.artifact.id, version);
            let stored = crate::artifacts::version_dir(
                &crate::artifacts::session_dir_name(&session),
                &made.artifact.id,
                version.n,
            )
            .unwrap();
            assert_eq!(check(), Some(true));
            for asset in stored_assets {
                let path = stored.join(asset);
                std::fs::write(&path, "changed!").unwrap();
                assert_eq!(check(), Some(false), "changed {asset}");
                std::fs::remove_file(&path).unwrap();
                assert_eq!(check(), Some(false), "deleted {asset}");
                std::os::unix::fs::symlink(dir.path().join(asset), &path).unwrap();
                assert_eq!(check(), Some(false), "symlinked {asset}");
                std::fs::remove_file(&path).unwrap();
                std::fs::write(&path, "original").unwrap();
                assert_eq!(check(), Some(true), "restored {asset}");
            }
            for extra in ["extra.js", "node_modules/extra.js"] {
                let path = stored.join(extra);
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(&path, "added").unwrap();
                assert_eq!(check(), Some(false), "added {extra}");
                std::fs::remove_file(&path).unwrap();
            }
        }
        crate::artifacts::delete_session(&session);
    }

    #[tokio::test]
    async fn an_old_artifact_presented_again_becomes_shareable() {
        for damage in ["none", "changed", "deleted"] {
            let owed = OwedFile::new().await;
            let dir = crate::artifacts::version_dir(
                &crate::artifacts::session_dir_name(&owed.session),
                &owed.artifact,
                1,
            )
            .unwrap();
            let manifest = dir.parent().unwrap().join("manifest.json");
            let mut old: Value =
                serde_json::from_str(&std::fs::read_to_string(&manifest).unwrap()).unwrap();
            old["versions"][0]
                .as_object_mut()
                .unwrap()
                .remove("stored_hash")
                .unwrap();
            std::fs::write(&manifest, old.to_string()).unwrap();
            let present = || {
                crate::artifacts::present(
                    &owed.session,
                    &owed.file,
                    None,
                    Some(&owed.artifact),
                    None,
                )
                .unwrap()
            };
            match damage {
                "changed" => {
                    std::fs::write(dir.join("report.txt"), "tampered").unwrap();
                    owed.refuses(json!({}), "artifact_version_unverifiable")
                        .await;
                }
                "deleted" => {
                    std::fs::remove_file(dir.join("report.txt")).unwrap();
                    owed.refuses(json!({}), "artifact_version_unreadable").await;
                }
                _ => {}
            }
            let version = if damage == "none" { 1 } else { 2 };
            assert_eq!(present().version, version, "{damage}");
            assert!(present().unchanged, "{damage}: the good copy is reused");
            let sent = owed.share(json!({"version": version})).await.unwrap();
            assert_eq!(sent["artifact"]["version"], version, "{damage}");
        }
    }

    #[tokio::test]
    async fn share_artifact_to_group_posts_the_artifact_card() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        db.create_agent(&Agent {
            id: "sender".into(),
            display_name: "sender".into(),
            handle: "sender".into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        })
        .unwrap();
        let group = db
            .create_group(
                "launch",
                ("agent", "sender"),
                &["sender".into()],
                None,
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        let session = format!("test-share-group-{}", Uuid::new_v4());
        let ctx = context(dir.path(), &session).with_agent_id("sender");
        let page = dir.path().join("report.html");
        std::fs::write(&page, "<html><body>hi</body></html>").unwrap();
        let presented =
            crate::artifacts::present(&session, &page, Some("Report"), None, None).unwrap();
        let aid = presented.artifact.id.clone();

        ShareArtifactTool
            .execute(&ctx, json!({"artifact_id": aid, "to": group.id.clone()}))
            .await
            .unwrap();
        let events = db.events_for_thread(&group.id, 0, 10).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].payload["artifact"]["id"], aid);
        assert_eq!(events[0].payload["artifact"]["session"], session);
        assert!(
            events[0].payload["artifact"]["url"]
                .as_str()
                .unwrap()
                .starts_with("/a/")
        );

        // A group the caller is not in is refused.
        let other = db
            .create_group(
                "other",
                ("agent", "sender"),
                &["sender".into()],
                None,
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        db.remove_group_member(&other.id, "sender").unwrap();
        let err = ShareArtifactTool
            .execute(&ctx, json!({"artifact_id": aid, "to": other.id}))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("not a member"), "{err}");

        crate::artifacts::delete_session(&session);
    }

    fn chat_agent(id: &str) -> Agent {
        Agent {
            id: id.into(),
            display_name: id.into(),
            handle: id.into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        }
    }

    const CHAT_T0: &str = "2026-01-01T00:00:00Z";

    /// `chats` lists the direct thread with the human, a group the actor is in
    /// and the room of a task it is seated on — and nothing it is not part of.
    #[tokio::test]
    async fn chats_lists_direct_group_and_task_threads() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["w", "other"] {
            db.create_agent(&chat_agent(id)).unwrap();
        }
        db.send_direct_message(
            ("agent", "w"),
            ("human", crate::coordination::LOCAL_HUMAN_ID),
            "hi human",
            "k1",
            CHAT_T0,
        )
        .unwrap();
        let human_thread_for_auto = crate::coordination::direct_thread_id(
            ("agent", "w"),
            ("human", crate::coordination::LOCAL_HUMAN_ID),
        );
        db.append_event(&CoordinationEvent {
            event_id: "auto-ack".into(),
            thread_id: human_thread_for_auto.clone(),
            partition_key: format!("thread:{human_thread_for_auto}"),
            sequence: 0,
            event_type: "direct_message.sent".into(),
            actor_kind: "agent".into(),
            actor_id: "w".into(),
            payload_version: 1,
            payload: json!({"body": "auto ack", "auto": "ack"}),
            causation_id: None,
            correlation_id: None,
            idempotency_key: "k-auto".into(),
            created_at: "2026-01-01T00:00:05Z".into(),
        })
        .unwrap();
        db.send_direct_message(
            ("agent", "other"),
            ("human", crate::coordination::LOCAL_HUMAN_ID),
            "other human dm",
            "k-other-dm",
            CHAT_T0,
        )
        .unwrap();
        let mine = db
            .create_group(
                "mine",
                ("agent", "w"),
                &["w".into()],
                None,
                "2026-01-01T00:00:01Z",
            )
            .unwrap();
        let theirs = db
            .create_group(
                "theirs",
                ("agent", "other"),
                &["other".into()],
                None,
                "2026-01-01T00:00:02Z",
            )
            .unwrap();
        db.create_task(&crate::coordination::Task::filed_by_human(
            "t1".into(),
            "Task One".into(),
            "work".into(),
            "work-1".into(),
            0,
            "2026-01-01T00:00:03Z".into(),
        ))
        .unwrap();
        db.add_task_agent_full("t1", "w", "implementer", None, "", "active", CHAT_T0)
            .unwrap();
        let mut done = crate::coordination::Task::filed_by_human(
            "t2".into(),
            "Done".into(),
            "work".into(),
            "work-1".into(),
            0,
            "2026-01-01T00:00:04Z".into(),
        );
        done.status = crate::coordination::TaskStatus::Done;
        db.create_task(&done).unwrap();
        db.add_task_agent_full("t2", "w", "implementer", None, "", "active", CHAT_T0)
            .unwrap();
        db.create_task(&crate::coordination::Task::filed_by_human(
            "t3".into(),
            "Other Open".into(),
            "work".into(),
            "work-2".into(),
            0,
            "2026-01-01T00:00:05Z".into(),
        ))
        .unwrap();
        db.add_task_agent_full("t3", "other", "implementer", None, "", "active", CHAT_T0)
            .unwrap();

        let ctx = context(dir.path(), "s-w").with_agent_id("w");
        let result = Chats.execute(&ctx, json!({})).await.unwrap();
        let chats = result.value["data"]["chats"].as_array().unwrap();
        let ids: Vec<&str> = chats
            .iter()
            .map(|c| c["thread_id"].as_str().unwrap())
            .collect();
        let human_thread = crate::coordination::direct_thread_id(
            ("agent", "w"),
            ("human", crate::coordination::LOCAL_HUMAN_ID),
        );
        let other_human_thread = crate::coordination::direct_thread_id(
            ("agent", "other"),
            ("human", crate::coordination::LOCAL_HUMAN_ID),
        );
        assert!(ids.contains(&human_thread.as_str()), "{ids:?}");
        assert!(!ids.contains(&other_human_thread.as_str()), "{ids:?}");
        assert!(ids.contains(&mine.id.as_str()), "{ids:?}");
        assert!(!ids.contains(&theirs.id.as_str()), "{ids:?}");
        assert!(ids.contains(&crate::coordination::Task::thread_for("t1").as_str()));
        assert!(!ids.contains(&crate::coordination::Task::thread_for("t2").as_str()));
        assert!(!ids.contains(&crate::coordination::Task::thread_for("t3").as_str()));

        let direct = chats
            .iter()
            .find(|c| c["thread_id"] == human_thread)
            .unwrap();
        assert_eq!(direct["kind"], "direct");
        assert_eq!(direct["title"], "local");
        assert_eq!(direct["peer"], "human:local");
        assert!(direct.get("unread").is_some());
        assert_eq!(direct["last"]["from"], "agent:w");
        assert_eq!(direct["last"]["body"], "hi human");
        let group = chats.iter().find(|c| c["thread_id"] == mine.id).unwrap();
        assert_eq!(group["kind"], "group");
        assert_eq!(group["title"], "mine");
        assert!(group.get("unread").is_none());
        let task = chats
            .iter()
            .find(|c| c["thread_id"] == crate::coordination::Task::thread_for("t1"))
            .unwrap();
        assert_eq!(task["kind"], "task");
        assert_eq!(task["title"], "Task One");

        let only_groups = Chats.execute(&ctx, json!({"kind": "group"})).await.unwrap();
        let rows = only_groups.value["data"]["chats"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["thread_id"], mine.id.as_str());
        assert!(Chats.execute(&ctx, json!({"kind": "nope"})).await.is_err());
    }

    /// `read_chat` resolves `peer: "human"` to the actor's own human thread,
    /// reads a group by id, and refuses a task room the actor is not on.
    #[tokio::test]
    async fn read_chat_reads_threads_by_id_with_access_checks() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["w", "other"] {
            db.create_agent(&chat_agent(id)).unwrap();
        }
        db.send_direct_message(
            ("agent", "w"),
            ("human", crate::coordination::LOCAL_HUMAN_ID),
            "hello human",
            "k1",
            CHAT_T0,
        )
        .unwrap();
        db.send_direct_message(
            ("human", crate::coordination::LOCAL_HUMAN_ID),
            ("agent", "w"),
            "yo agent",
            "k2",
            "2026-01-01T00:00:01Z",
        )
        .unwrap();
        let group = db
            .create_group(
                "build",
                ("agent", "w"),
                &["w".into(), "other".into()],
                None,
                "2026-01-01T00:00:02Z",
            )
            .unwrap();
        db.post_group_message(
            &group.id,
            ("agent", "w"),
            "group hello",
            &[],
            None,
            "k3",
            "2026-01-01T00:00:03Z",
        )
        .unwrap();
        db.create_task(&crate::coordination::Task::filed_by_human(
            "t1".into(),
            "Private".into(),
            "work".into(),
            "work-1".into(),
            0,
            "2026-01-01T00:00:04Z".into(),
        ))
        .unwrap();
        db.add_task_agent_full("t1", "other", "implementer", None, "", "active", CHAT_T0)
            .unwrap();

        let ctx = context(dir.path(), "s-w").with_agent_id("w");
        let human_thread = crate::coordination::direct_thread_id(
            ("agent", "w"),
            ("human", crate::coordination::LOCAL_HUMAN_ID),
        );
        let human = ReadChat
            .execute(&ctx, json!({"thread_id": human_thread}))
            .await
            .unwrap();
        assert_eq!(human.value["data"]["thread_kind"], "direct");
        let bodies: Vec<&str> = human.value["data"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["body"].as_str().unwrap())
            .collect();
        assert_eq!(bodies, ["hello human", "yo agent"]);

        let group_page = ReadChat
            .execute(&ctx, json!({"thread_id": group.id}))
            .await
            .unwrap();
        assert_eq!(group_page.value["data"]["thread_kind"], "group");
        assert_eq!(
            group_page.value["data"]["messages"]
                .as_array()
                .unwrap()
                .len(),
            1
        );

        let room = crate::coordination::Task::thread_for("t1");
        assert!(
            ReadChat
                .execute(&ctx, json!({"thread_id": room}))
                .await
                .is_err()
        );
        let mc = context(dir.path(), "mc").with_agent_id("lead");
        ReadChat
            .execute(&mc, json!({"thread_id": room}))
            .await
            .unwrap();
        assert!(
            ReadChat
                .execute(&ctx, json!({"thread_id": room, "peer": "human"}))
                .await
                .is_err()
        );

        // Refused on another pair's direct thread and on a group the actor is not in.
        db.send_direct_message(
            ("agent", "other"),
            ("human", crate::coordination::LOCAL_HUMAN_ID),
            "private dm",
            "k-priv",
            CHAT_T0,
        )
        .unwrap();
        let other_dm = crate::coordination::direct_thread_id(
            ("agent", "other"),
            ("human", crate::coordination::LOCAL_HUMAN_ID),
        );
        assert!(
            ReadChat
                .execute(&ctx, json!({"thread_id": other_dm}))
                .await
                .is_err()
        );
        let foreign_group = db
            .create_group(
                "foreign",
                ("agent", "other"),
                &["other".into()],
                None,
                "2026-01-01T00:00:05Z",
            )
            .unwrap();
        assert!(
            ReadChat
                .execute(&ctx, json!({"thread_id": foreign_group.id}))
                .await
                .is_err()
        );

        // Plain session whose id equals a member agent id is refused on non-direct threads too.
        let spoof_session = context(dir.path(), "other");
        assert!(
            ReadChat
                .execute(&spoof_session, json!({"thread_id": foreign_group.id}))
                .await
                .is_err()
        );
        assert!(
            ReadChat
                .execute(&spoof_session, json!({"thread_id": room}))
                .await
                .is_err()
        );

        // `read_chat` hides events with `payload.auto`.
        db.append_event(&CoordinationEvent {
            event_id: "auto-1".into(),
            thread_id: human_thread.clone(),
            partition_key: format!("thread:{human_thread}"),
            sequence: 0,
            event_type: "direct_message.sent".into(),
            actor_kind: "agent".into(),
            actor_id: "w".into(),
            payload_version: 1,
            payload: json!({"body": "auto ack", "auto": "ack"}),
            causation_id: None,
            correlation_id: None,
            idempotency_key: "k-auto-1".into(),
            created_at: "2026-01-01T00:00:06Z".into(),
        })
        .unwrap();
        let after_auto = ReadChat
            .execute(&ctx, json!({"thread_id": human_thread}))
            .await
            .unwrap();
        let bodies_after: Vec<&str> = after_auto.value["data"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["body"].as_str().unwrap())
            .collect();
        assert_eq!(bodies_after, ["hello human", "yo agent"]);
    }

    #[tokio::test]
    async fn share_artifact_from_path_creates_and_shares_and_is_available_on_desks() {
        let desk_registry = crate::session::coordination_tool_registry(None);
        assert!(
            desk_registry.contains("share_artifact"),
            "desk tool registry must include share_artifact for CLI access"
        );
        let (desk_defs, _) = crate::lanes::role_tool_definitions("desk", None).unwrap();
        assert!(
            !desk_defs.iter().any(|d| d.name == "share_artifact"),
            "desk advertised tool definitions must hide share_artifact"
        );

        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("ws");
        std::fs::create_dir_all(workspace.join("notes")).unwrap();
        std::fs::write(workspace.join("notes/brief.md"), "# Launch Brief\nReady.\n").unwrap();

        let outside = tempfile::tempdir().unwrap();
        let abs_file = outside.path().join("summary.html");
        std::fs::write(&abs_file, "<html><body>Summary</body></html>").unwrap();

        let db = migrate(dir.path());
        db.create_agent(&chat_agent("desk-agent")).unwrap();
        let group = db
            .create_group(
                "launch",
                ("agent", "desk-agent"),
                &["desk-agent".into()],
                None,
                CHAT_T0,
            )
            .unwrap();

        let session = format!("inbox-test-share-path-{}", Uuid::new_v4());
        let ctx = ToolContext::new(&workspace)
            .unwrap()
            .with_durable_session_id(&session)
            .with_store_path(dir.path().join("snippet.db"))
            .with_agent_id("desk-agent");

        let both_err = ShareArtifactTool
            .execute(
                &ctx,
                json!({"artifact_id": "a1", "path": "notes/brief.md", "to": "human"}),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(both_err.contains("not both"), "{both_err}");

        let neither_err = ShareArtifactTool
            .execute(&ctx, json!({"to": "human"}))
            .await
            .unwrap_err()
            .to_string();
        assert!(neither_err.contains("artifact_id"), "{neither_err}");

        let missing_err = ShareArtifactTool
            .execute(&ctx, json!({"path": "notes/missing.md", "to": "human"}))
            .await
            .unwrap_err()
            .to_string();
        assert!(missing_err.contains("does not exist"), "{missing_err}");

        let rel_shared = ShareArtifactTool
            .execute(
                &ctx,
                json!({
                    "path": "notes/brief.md",
                    "title": "Launch Brief",
                    "to": group.id.clone(),
                }),
            )
            .await
            .unwrap();
        let rel_art = &rel_shared.value["data"]["artifact"];
        assert_eq!(rel_art["session"], session);
        assert_eq!(rel_art["title"], "Launch Brief");
        assert_eq!(rel_art["kind"], "markdown");
        assert!(rel_art["url"].as_str().unwrap().starts_with("/a/"));

        let abs_shared = ShareArtifactTool
            .execute(
                &ctx,
                json!({
                    "path": abs_file.to_string_lossy(),
                    "to": group.id.clone(),
                    "note": "Read this HTML summary.",
                }),
            )
            .await
            .unwrap();
        let abs_art = &abs_shared.value["data"]["artifact"];
        assert_eq!(abs_art["title"], "summary");
        assert_eq!(abs_art["kind"], "html");

        let events = db.events_for_thread(&group.id, 0, 10).unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].payload["body"], "Launch Brief");
        assert_eq!(events[0].payload["artifact"], *rel_art);
        assert_eq!(events[1].payload["body"], "Read this HTML summary.");
        assert_eq!(events[1].payload["artifact"], *abs_art);

        crate::artifacts::delete_session(&session);
    }

    async fn agent_send(
        ctx: &ToolContext,
        tool: &dyn Tool,
        arguments: Value,
    ) -> Result<Value, String> {
        tool.execute(ctx, arguments)
            .await
            .map(|result| result.value["data"].clone())
            .map_err(|error| error.to_string())
    }

    #[tokio::test]
    async fn an_agent_uploads_a_file_and_sends_it_with_tags_in_one_message() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["maker", "peer", "outsider"] {
            db.create_agent(&chat_agent(id)).unwrap();
        }
        let ctx = context(dir.path(), "tags-session").with_agent_id("maker");
        std::fs::write(dir.path().join("rows.csv"), "id,phone\n1,\n").unwrap();
        let uploaded = agent_send(&ctx, &UploadFileTool, json!({"path": "rows.csv"}))
            .await
            .unwrap();
        assert_eq!(uploaded["name"], "rows.csv");
        let reference = uploaded["ref"].as_str().unwrap();
        let words = "12 failed. See [the 12](meta:rows).";
        let body = format!(
            "{words}\n\n<META ID=rows ref='{reference}' title=\"rows.csv\" attach>\n<meta id=how>Checked by hand.</meta>"
        );
        let send = json!({"to": "peer", "body": body, "idempotency_key": "once"});
        let sent = agent_send(&ctx, &SendAgentMessage, send.clone())
            .await
            .unwrap();
        let id = sent["event_id"].as_str().unwrap();
        let event = db.event_by_id(id).unwrap().unwrap();
        let stored = event.payload["body"].as_str().unwrap();
        assert!(stored.starts_with(words) && !stored.contains("<meta"), "{stored}");
        assert!(!event.payload.to_string().contains("Checked by hand"));
        assert_eq!(event.payload["attachments"].as_array().unwrap().len(), 1);
        let note = crate::items::read(&db, ("agent", "peer"), id, "how").unwrap();
        assert_eq!(note["md"], "Checked by hand.");
        assert!(crate::items::read(&db, ("agent", "outsider"), id, "how").is_none());

        // The retry must not need the upload again.
        let name = reference.strip_prefix("upload:").unwrap();
        for root in crate::scratch::upload_roots() {
            let _ = std::fs::remove_file(root.join(name));
        }
        let again = agent_send(&ctx, &SendAgentMessage, send.clone())
            .await
            .unwrap();
        assert_eq!(again["event_id"], sent["event_id"]);
        for changed in ["Other words", &body.replace("by hand", "by eye")] {
            let mut other = send.clone();
            other["body"] = json!(changed);
            let refused = agent_send(&ctx, &SendAgentMessage, other).await.unwrap_err();
            assert!(refused.contains("idempotency_conflict"), "{refused}");
        }
    }

    #[tokio::test]
    async fn a_refused_tag_names_the_item_and_line_and_posts_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["maker", "peer"] {
            db.create_agent(&chat_agent(id)).unwrap();
        }
        let group = db
            .create_group("G", ("agent", "maker"), &["maker".into(), "peer".into()], None, CHAT_T0)
            .unwrap()
            .id;
        let ctx = context(dir.path(), "tags-refused").with_agent_id("maker");
        let post = |body: &str| json!({"action": "post", "thread_id": group, "body": body});
        for (body, code) in [
            ("Look.\n<meta id=f ref=/etc/hosts attach />", "line 2: invalid_reference: item `f`"),
            ("Look at [it](meta:gone).", "missing_item"),
            ("<meta id=f>only a note</meta>", "nothing_visible"),
        ] {
            let refused = agent_send(&ctx, &GroupThread, post(body)).await.unwrap_err();
            assert!(refused.contains(code), "{refused}");
            assert!(refused.contains("Nothing was sent"), "{refused}");
        }
        assert!(db.events_for_thread(&group, 0, 5).unwrap().is_empty());

        let long = "x".repeat(GROUP_POST_MAX_CHARS + 1);
        let sent = agent_send(
            &ctx,
            &GroupThread,
            post(&format!("The gist. `<meta>` stays in code.\n<meta id=all>{long}</meta>")),
        )
        .await
        .unwrap();
        assert_eq!(sent["payload"]["body"], "The gist. `<meta>` stays in code.");
        let id = sent["event_id"].as_str().unwrap();
        let note = crate::items::read(&db, ("agent", "peer"), id, "all").unwrap();
        assert_eq!(note["md"], json!(long));
    }

    #[tokio::test]
    async fn sending_an_artifact_shares_that_version_with_whoever_reads_the_message() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["maker", "peer", "third", "outsider"] {
            db.create_agent(&chat_agent(id)).unwrap();
        }
        let session = format!("inbox-{}", Uuid::new_v4());
        let maker = context(dir.path(), &session).with_agent_id("maker");
        let peer = context(dir.path(), "peer-session").with_agent_id("peer");
        let file = dir.path().join("report.txt");
        std::fs::write(&file, "first").unwrap();
        let args = json!({"path": "report.txt", "title": "Report"});
        let made = agent_send(&maker, &UploadFileTool, args).await.unwrap();
        let first = made["ref"].as_str().unwrap().to_string();
        std::fs::write(&file, "second").unwrap();
        let args = json!({"path": "report.txt", "artifact_id": made["artifact_id"]});
        agent_send(&maker, &UploadFileTool, args).await.unwrap();

        let tag = |reference: &str| format!("The report.\n<meta id=r ref={reference} attach>");
        let opens = |agent: &str, id: &str| {
            crate::items::read(&db, ("agent", agent), id, "r").map(|i| i["source"]["ref"].clone())
        };
        let group = db
            .create_group(
                "Two agents",
                ("human", "human"),
                &["maker".into(), "peer".into()],
                None,
                CHAT_T0,
            )
            .unwrap()
            .id;
        let args = json!({"action": "post", "thread_id": group, "body": tag(&first)});
        let posted = agent_send(&maker, &GroupThread, args).await.unwrap();
        let posted = posted["event_id"].as_str().unwrap();
        let args = json!({"to": "peer", "body": tag(&first)});
        let sent = agent_send(&maker, &SendAgentMessage, args).await.unwrap();
        let sent = sent["event_id"].as_str().unwrap();
        for id in [posted, sent] {
            assert_eq!(opens("peer", id), Some(json!(first)));
            assert_eq!(opens("outsider", id), None);
        }

        // Reading one version gives no right to send that artifact by name.
        for reference in [first.clone(), first.replace("@1", "@2")] {
            let args = json!({"to": "third", "body": tag(&reference)});
            let refused = agent_send(&peer, &SendAgentMessage, args)
                .await
                .unwrap_err();
            assert!(refused.contains("source_not_shared"), "{refused}");
        }
        let args = json!({"to": "third", "body": "", "forward": sent});
        let copy = agent_send(&peer, &SendAgentMessage, args).await.unwrap();
        let copy = copy["event_id"].as_str().unwrap();
        assert_eq!(opens("third", copy), Some(json!(first)));
        assert_eq!(opens("third", sent), None);

        db.unsend_message(sent, None, ("agent", "maker"), &now_rfc3339())
            .unwrap();
        assert_eq!(opens("peer", sent), None);
        assert_eq!(opens("peer", posted), Some(json!(first)));
        assert_eq!(opens("third", copy), Some(json!(first)));
        crate::artifacts::delete_session(&session);
        assert_eq!(opens("peer", posted), None);
    }

    #[tokio::test]
    async fn an_upload_makes_an_artifact_version_only_when_asked() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        let session = format!("inbox-{}", Uuid::new_v4());
        let ctx = context(dir.path(), &session).with_agent_id("maker");
        let upload = async |args: Value| agent_send(&ctx, &UploadFileTool, args).await;
        std::fs::write(dir.path().join("a.txt"), "one").unwrap();
        std::fs::create_dir_all(dir.path().join("site/css")).unwrap();
        std::fs::create_dir(dir.path().join("empty")).unwrap();

        let plain = upload(json!({"path": "a.txt", "title": " "}))
            .await
            .unwrap();
        assert!(plain["ref"].as_str().unwrap().starts_with("upload:"));
        assert!(crate::artifacts::list(&session).is_empty());

        let made = upload(json!({"path": "a.txt", "title": "Notes"}))
            .await
            .unwrap();
        assert_eq!(made["ref"], format!("artifact:{session}/notes@1"));
        let version = json!({"path": "a.txt", "artifact_id": "notes"});
        let same = upload(version.clone()).await.unwrap();
        assert_eq!(
            (&same["version"], &same["unchanged"]),
            (&json!(1), &json!(true))
        );
        std::fs::write(dir.path().join("a.txt"), "two").unwrap();
        let next = upload(version).await.unwrap();
        assert_eq!(next["ref"], format!("artifact:{session}/notes@2"));

        std::fs::write(dir.path().join("site/index.html"), "<p>hi</p>").unwrap();
        std::fs::write(dir.path().join("site/css/a.css"), "p{}").unwrap();
        let site = upload(json!({"path": "site"})).await.unwrap();
        assert_eq!(site["ref"], format!("artifact:{session}/site@1"));
        let human = [("human".to_string(), "local".to_string())];
        let item = serde_json::from_value(json!({"id": "s", "ref": site["ref"]})).unwrap();
        let (_, meta) = crate::items::prepare(&db, &human, "see", &[item]).unwrap();
        assert_eq!(meta[0]["size"], 12, "both files are kept");

        for args in [
            json!({"path": "empty"}),
            json!({"path": "gone", "title": "Gone"}),
            json!({"path": "a.txt", "artifact_id": "unknown"}),
        ] {
            assert!(upload(args.clone()).await.is_err(), "{args}");
        }
        let events: i64 = db
            .with_connection(|c| c.query_row("SELECT COUNT(*) FROM board_events", [], |r| r.get(0)))
            .unwrap();
        assert_eq!(events, 0, "nothing was sent");
        crate::artifacts::delete_session(&session);
    }

    #[tokio::test]
    async fn a_repeated_group_post_is_sent_once_even_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["maker", "peer"] {
            db.create_agent(&chat_agent(id)).unwrap();
        }
        let members = ["maker".to_string(), "peer".to_string()];
        let group = db
            .create_group("Retry", ("human", "human"), &members, None, CHAT_T0)
            .unwrap()
            .id;
        let ctx = context(dir.path(), "retry-session").with_agent_id("maker");
        let stored = crate::scratch::store_upload(b"id\n1\n", "csv").unwrap();
        let reference = crate::scratch::upload_ref(&stored).unwrap();
        let post = |words: &str| {
            json!({"action": "post", "thread_id": group, "idempotency_key": "k",
                "body": format!("{words}\n<meta id=f ref={reference} attach>")})
        };
        let first = agent_send(&ctx, &GroupThread, post("The rows."))
            .await
            .unwrap();
        std::fs::remove_file(stored).unwrap();
        drop(db);
        let db = migrate(dir.path());
        let again = agent_send(&ctx, &GroupThread, post("The rows."))
            .await
            .unwrap();
        assert_eq!(again["event_id"], first["event_id"]);
        let changed = agent_send(&ctx, &GroupThread, post("Other rows."))
            .await
            .unwrap_err();
        assert!(changed.contains("idempotency_conflict"), "{changed}");
        let mut plain = post("");
        plain["body"] = json!("Only words here.");
        assert!(agent_send(&ctx, &GroupThread, plain.clone()).await.is_err());
        plain["idempotency_key"] = json!("k2");
        let one = agent_send(&ctx, &GroupThread, plain.clone()).await.unwrap();
        let two = agent_send(&ctx, &GroupThread, plain).await.unwrap();
        assert_eq!(one["event_id"], two["event_id"]);
        assert_eq!(db.events_for_thread(&group, 0, 9).unwrap().len(), 2);
    }

    #[tokio::test]
    async fn a_repeated_direct_send_is_saved_once_even_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["maker", "peer", "other"] {
            db.create_agent(&chat_agent(id)).unwrap();
        }
        let ctx = context(dir.path(), "retry-direct").with_agent_id("maker");
        let send = json!({"to": "peer", "body": "The count is 12.", "idempotency_key": "k"});
        let mut first = agent_send(&ctx, &SendAgentMessage, send.clone())
            .await
            .unwrap();
        first.as_object_mut().unwrap().remove("tip").expect("a tip");
        let id = first["event_id"].as_str().unwrap();
        drop(db);
        let db = migrate(dir.path());
        let again = agent_send(&ctx, &SendAgentMessage, send.clone())
            .await
            .unwrap();
        assert_eq!(again, first);
        for (field, value) in [
            ("body", json!("The count is 13.")),
            (
                "body",
                json!("The count is 12.\n<meta id=a attach>one</meta>"),
            ),
            ("kind", json!("question")),
            ("urgency", json!("urgent")),
            ("reply_to", json!(id)),
            ("forward", json!(id)),
            ("choices", json!(["Yes"])),
            ("question_task", json!("t1")),
        ] {
            let mut changed = send.clone();
            changed[field] = value;
            let refused = agent_send(&ctx, &SendAgentMessage, changed)
                .await
                .unwrap_err();
            assert!(
                refused.contains("idempotency_conflict"),
                "{field}: {refused}"
            );
        }
        let rows = |table: &str| -> i64 {
            let sql = format!("SELECT COUNT(*) FROM {table}");
            db.with_connection(|c| c.query_row(&sql, [], |r| r.get(0)))
                .unwrap()
        };
        assert_eq!(rows("board_events"), 1);
        assert_eq!(rows("message_deliveries WHERE recipient = 'agent:peer'"), 1);

        let mut elsewhere = send.clone();
        elsewhere["to"] = json!("other");
        let elsewhere = agent_send(&ctx, &SendAgentMessage, elsewhere)
            .await
            .unwrap();
        assert_ne!(elsewhere["event_id"], first["event_id"]);
        for _ in 0..2 {
            agent_send(
                &ctx,
                &SendAgentMessage,
                json!({"to": "peer", "body": "Hi."}),
            )
            .await
            .unwrap();
        }
        assert_eq!(rows("board_events"), 4, "without a key every send is new");
    }

    #[tokio::test]
    async fn a_repeated_reaction_is_saved_once_even_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["maker", "peer"] {
            db.create_agent(&chat_agent(id)).unwrap();
        }
        let members = ["maker".to_string(), "peer".to_string()];
        let group = db
            .create_group("React", ("human", "human"), &members, None, CHAT_T0)
            .unwrap()
            .id;
        let human = ("human", "human");
        let post = |key: &str| {
            db.post_group_message(&group, human, "Ready?", &[], None, key, CHAT_T0)
                .unwrap()
                .event_id
        };
        let (target, other) = (post("p1"), post("p2"));
        let ctx = context(dir.path(), "react-session").with_agent_id("maker");
        let react = json!({"action": "post", "thread_id": group, "in_reply_to": target,
            "reaction": "check", "idempotency_key": "k"});
        let first = agent_send(&ctx, &GroupThread, react.clone()).await.unwrap();
        drop(db);
        let db = migrate(dir.path());
        let again = agent_send(&ctx, &GroupThread, react.clone()).await.unwrap();
        assert_eq!(again["event_id"], first["event_id"]);
        for (field, value) in [
            ("reaction", json!("eyes")),
            ("in_reply_to", json!(other)),
            ("reaction", Value::Null),
        ] {
            let mut changed = react.clone();
            changed[field] = value;
            let refused = agent_send(&ctx, &GroupThread, changed).await.unwrap_err();
            assert!(
                refused.contains("idempotency_conflict"),
                "{field}: {refused}"
            );
        }
        assert_eq!(db.events_for_thread(&group, 0, 9).unwrap().len(), 3);

        let react = json!({"to": "peer", "reaction": "check", "reply_to": target,
            "idempotency_key": "k"});
        let first = agent_send(&ctx, &SendAgentMessage, react.clone())
            .await
            .unwrap();
        let again = agent_send(&ctx, &SendAgentMessage, react.clone())
            .await
            .unwrap();
        assert_eq!(again, first);
        let mut changed = react;
        changed["reaction"] = json!("eyes");
        let refused = agent_send(&ctx, &SendAgentMessage, changed)
            .await
            .unwrap_err();
        assert!(refused.contains("idempotency_conflict"), "{refused}");
    }

    /// Runs every call at once and returns the saved event ids and the refusals.
    async fn at_once<T: Tool + Default + 'static>(
        ctx: &std::sync::Arc<ToolContext>,
        calls: Vec<Value>,
    ) -> (std::collections::HashSet<String>, Vec<String>) {
        let gate = std::sync::Arc::new(tokio::sync::Barrier::new(calls.len()));
        let mut running = tokio::task::JoinSet::new();
        for call in calls {
            let (ctx, gate) = (ctx.clone(), gate.clone());
            running.spawn(async move {
                gate.wait().await;
                agent_send(&ctx, &T::default(), call).await
            });
        }
        let (mut ids, mut refused) = (std::collections::HashSet::new(), Vec::new());
        for reply in running.join_all().await {
            match reply {
                Ok(sent) => {
                    let event = sent.get("event").unwrap_or(&sent);
                    ids.insert(event["event_id"].as_str().unwrap().to_string());
                }
                Err(error) => refused.push(error),
            }
        }
        (ids, refused)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn identical_sends_at_the_same_moment_are_saved_and_seated_once() {
        let dir = tempfile::tempdir().unwrap();
        migrate(dir.path());
        // The daemon's one shared store, open before any call arrives.
        let db = crate::store::Store::open_cached(dir.path().join("snippet.db")).unwrap();
        for id in ["maker", "peer"] {
            db.create_agent(&chat_agent(id)).unwrap();
        }
        let members = ["maker".to_string(), "peer".to_string()];
        let group = db
            .create_group("Busy", ("human", "human"), &members, None, CHAT_T0)
            .unwrap()
            .id;
        let target = db
            .post_group_message(
                &group,
                ("human", "human"),
                "Ready?",
                &[],
                None,
                "p",
                CHAT_T0,
            )
            .unwrap()
            .event_id;
        db.without_tips();
        let ctx = std::sync::Arc::new(context(dir.path(), "busy").with_agent_id("maker"));
        let count = |sql: String| -> i64 {
            db.with_connection(|c| c.query_row(&sql, [], |r| r.get(0)))
                .unwrap()
        };
        let sessions = || count("SELECT COUNT(*) FROM sessions".into());

        for round in 0..12 {
            let key = format!("k{round}");
            let task = format!("t{round}");
            let work = format!("work{round}");
            db.import_session(
                &work,
                "wk",
                &crate::harness::HarnessState::blank(dir.path().to_str().unwrap(), None),
                &Default::default(),
            )
            .unwrap();
            let mut row = crate::coordination::Task::filed_by_human(
                task.clone(),
                "Rows".into(),
                "count".into(),
                work.clone(),
                0,
                CHAT_T0.into(),
            );
            row.status = TaskStatus::InProgress;
            db.create_task(&row).unwrap();
            db.add_task_agent_full(&task, "maker", "", Some(&work), "", "active", CHAT_T0)
                .unwrap();
            db.add_task_agent_full(&task, "peer", "", None, "", "waiting", CHAT_T0)
                .unwrap();
            let before = sessions();
            let direct = json!({"to": "peer", "body": "Twelve pass.", "idempotency_key": key});
            let post = json!({"action": "post", "thread_id": group, "body": "Twelve pass.",
                "idempotency_key": key});
            let react = json!({"action": "post", "thread_id": group, "in_reply_to": target,
                "reaction": "check", "idempotency_key": format!("r{round}")});
            let note = json!({"task_id": task, "to": ["peer"], "body": "Twelve pass.",
                "idempotency_key": key});
            for (ids, refused) in [
                at_once::<SendAgentMessage>(&ctx, vec![direct.clone(); 8]).await,
                at_once::<GroupThread>(&ctx, vec![post; 8]).await,
                at_once::<GroupThread>(&ctx, vec![react; 8]).await,
                at_once::<PostTaskCoordination>(&ctx, vec![note; 8]).await,
            ] {
                assert_eq!((ids.len(), refused), (1, vec![]), "round {round}");
            }
            assert_eq!(sessions(), before + 1, "one seat for the peer");

            let rivals = (0..8)
                .map(|n| {
                    let mut call = direct.clone();
                    call["body"] = json!(format!("{n} pass."));
                    call["idempotency_key"] = json!(format!("rival{round}"));
                    call
                })
                .collect();
            let (ids, refused) = at_once::<SendAgentMessage>(&ctx, rivals).await;
            assert_eq!((ids.len(), refused.len()), (1, 7));
            assert!(refused.iter().all(|e| e.contains("idempotency_conflict")));
        }
        let sent = "SELECT COUNT(*) FROM board_events WHERE actor_id = 'maker'";
        assert_eq!(count(sent.into()), 12 * 5);
        let waiting = "SELECT COUNT(*) FROM message_deliveries WHERE recipient = 'agent:peer'";
        assert_eq!(count(waiting.into()), 12 * 2);
    }

    #[tokio::test]
    async fn a_direct_retry_returns_the_first_send_when_its_route_has_changed() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        db.create_agent(&chat_agent("maker")).unwrap();
        for id in ["asked-here", "work", "managed"] {
            db.import_session(
                id,
                "wk",
                &crate::harness::HarnessState::blank("/tmp", None),
                &Default::default(),
            )
            .unwrap();
        }
        let mut task = crate::coordination::Task::filed_by_human(
            "t1".into(),
            "Rows".into(),
            "count".into(),
            "work".into(),
            0,
            CHAT_T0.into(),
        );
        task.status = TaskStatus::InProgress;
        db.create_task(&task).unwrap();
        let ctx = context(dir.path(), "inbox-maker").with_agent_id("maker");
        let send = |to: &str| json!({"to": to, "body": "All 12 pass.", "idempotency_key": "k"});
        let mut to_user = agent_send(&ctx, &SendAgentMessage, send("human"))
            .await
            .unwrap();
        let mut to_task = agent_send(&ctx, &SendAgentMessage, send("task:t1"))
            .await
            .unwrap();
        // A retry tells what was sent, not where the chat stands now.
        for first in [&mut to_user, &mut to_task] {
            first.as_object_mut().unwrap().remove("tip").expect("a tip");
        }

        db.send_direct_message_typed(
            ("human", crate::coordination::LOCAL_HUMAN_ID),
            ("agent", "maker"),
            "And now?",
            "ask",
            &now_rfc3339(),
            Some("asked-here"),
            None,
            None,
            Default::default(),
        )
        .unwrap();
        db.with_connection(|c| c.execute("UPDATE tasks SET status = 'done'", []))
            .unwrap();
        db.without_tips();
        let mut fresh = send("human");
        fresh["idempotency_key"] = json!("k2");
        let rerouted = agent_send(&ctx, &SendAgentMessage, fresh).await.unwrap();
        assert_eq!(rerouted["to"], "session:asked-here", "the route did change");
        for (to, first) in [
            ("human", &to_user),
            ("local", &to_user),
            ("task:t1", &to_task),
        ] {
            let again = agent_send(&ctx, &SendAgentMessage, send(to)).await.unwrap();
            assert_eq!(&again, first, "{to}");
        }

        // A session its desk manages tells the desk instead of the user.
        db.set_session_role("managed", "standard", Some("maker"))
            .unwrap();
        db.set_session_managed_by("managed", "agent").unwrap();
        let worker = context(dir.path(), "managed");
        for _ in 0..2 {
            let told = agent_send(&worker, &SendAgentMessage, send("human"))
                .await
                .unwrap();
            assert_eq!(told["to"], "desk");
        }
        let mut changed = send("human");
        changed["body"] = json!("Only 11 pass.");
        let refused = agent_send(&worker, &SendAgentMessage, changed)
            .await
            .unwrap_err();
        assert!(refused.contains("idempotency_conflict"), "{refused}");
        let desk =
            crate::coordination::direct_thread_id(("session", "managed"), ("agent", "maker"));
        assert_eq!(db.recent_direct_thread_events(&desk, 9).unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_repeated_task_note_is_saved_once_even_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["maker", "peer"] {
            db.create_agent(&chat_agent(id)).unwrap();
        }
        let mut task = crate::coordination::Task::filed_by_human(
            "t1".into(),
            "Rows".into(),
            "count".into(),
            "retry-task".into(),
            0,
            CHAT_T0.into(),
        );
        task.status = TaskStatus::InProgress;
        db.create_task(&task).unwrap();
        for (id, session, status) in [
            ("maker", "retry-task", "active"),
            ("peer", "peer-seat", "waiting"),
        ] {
            db.add_task_agent_full("t1", id, id, Some(session), "", status, CHAT_T0)
                .unwrap();
        }
        let ctx = context(dir.path(), "retry-task").with_agent_id("maker");
        let stored = crate::scratch::store_upload(b"id\n1\n", "csv").unwrap();
        let reference = crate::scratch::upload_ref(&stored).unwrap();
        let note = json!({"task_id": "t1", "to": ["peer"], "kind": "status",
            "idempotency_key": "k",
            "body": format!("The rows.\n<meta id=f ref={reference} attach>")});
        let notes = |db: &crate::store::Store| {
            db.events_for_thread(&task.thread_id, 0, 50)
                .unwrap()
                .into_iter()
                .filter(|e| e.event_type == "message.posted")
                .count()
        };
        let first = agent_send(&ctx, &PostTaskCoordination, note.clone())
            .await
            .unwrap();
        std::fs::remove_file(stored).unwrap();
        drop(db);
        let db = migrate(dir.path());
        let progress = db.get_task("t1").unwrap().unwrap().updated_at;
        let again = agent_send(&ctx, &PostTaskCoordination, note.clone())
            .await
            .unwrap();
        assert_eq!(again["event"]["event_id"], first["event"]["event_id"]);
        for (field, value) in [
            ("body", json!("Other rows.")),
            ("to", json!([])),
            ("kind", json!("question")),
            ("urgency", json!("urgent")),
        ] {
            let mut changed = note.clone();
            changed[field] = value;
            let refused = agent_send(&ctx, &PostTaskCoordination, changed)
                .await
                .unwrap_err();
            assert!(
                refused.contains("idempotency_conflict"),
                "{field}: {refused}"
            );
        }
        assert_eq!(notes(&db), 1);
        assert_eq!(db.get_task("t1").unwrap().unwrap().updated_at, progress);

        let plain = json!({"task_id": "t1", "body": "Only words."});
        for _ in 0..2 {
            agent_send(&ctx, &PostTaskCoordination, plain.clone())
                .await
                .unwrap();
        }
        assert_eq!(notes(&db), 3, "without a key every post is new");
    }

    #[tokio::test]
    async fn a_forward_keeps_the_senders_own_items_beside_the_forwarded_ones() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["maker", "peer"] {
            db.create_agent(&chat_agent(id)).unwrap();
        }
        let ctx = context(dir.path(), "tags-forward").with_agent_id("maker");
        let first = json!({"to": "peer", "body": "First.\n<meta id=a attach>one</meta>"});
        let first = agent_send(&ctx, &SendAgentMessage, first).await.unwrap();
        let forward = |body: &str| json!({"to": "peer", "body": body, "forward": first["event_id"]});
        let clash = agent_send(&ctx, &SendAgentMessage, forward("Mine.\n<meta id=a>two</meta>"))
            .await
            .unwrap_err();
        assert!(clash.contains("duplicate_id"), "{clash}");
        let sent = agent_send(&ctx, &SendAgentMessage, forward("Mine.\n<meta id=b>two</meta>"))
            .await
            .unwrap();
        let id = sent["event_id"].as_str().unwrap();
        for (item, text) in [("a", "one"), ("b", "two")] {
            assert_eq!(
                crate::items::read(&db, ("agent", "peer"), id, item).unwrap()["md"],
                text
            );
        }
    }

    #[test]
    fn chat_bodies_reject_literal_newline_escapes_only_when_single_line() {
        assert!(check_body_newlines("Done.\n\n- one\n- two").is_ok());
        let err = check_body_newlines("Done.\\n\\n- one\\n- two")
            .unwrap_err()
            .to_string();
        assert!(err.contains("real line breaks") && err.contains("heredoc"));
        assert!(check_body_newlines("Line one.\\r\\nLine two.").is_err());
        assert!(check_body_newlines("Split on `\\n` before parsing.").is_ok());
        assert!(check_body_newlines("Split on `\\n` then\\nship.").is_err());
        assert!(check_body_newlines("Mixed:\nreal line, plus a stray \\n escape.").is_ok());
    }

    #[tokio::test]
    async fn group_thread_post_accepts_long_lines_but_rejects_literal_newline_escapes() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        db.create_agent(&chat_agent("lead")).unwrap();
        let group = db
            .create_group(
                "escapes",
                ("agent", "lead"),
                &["lead".into()],
                Some("lead"),
                CHAT_T0,
            )
            .unwrap();
        let ctx = context(dir.path(), "s-lead").with_agent_id("lead");
        let err = GroupThread
            .execute(
                &ctx,
                json!({"action": "post", "thread_id": group.id, "body": "Cut ready.\\n\\n- render done"}),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("real line breaks"));
        for body in [
            "word ".repeat(200),
            format!("Intro\n{}", "word ".repeat(40)),
        ] {
            GroupThread
                .execute(
                    &ctx,
                    json!({"action": "post", "thread_id": group.id, "body": body}),
                )
                .await
                .unwrap();
        }
        GroupThread
            .execute(
                &ctx,
                json!({"action": "post", "thread_id": group.id, "body": "Cut ready.\n\n- render done"}),
            )
            .await
            .unwrap();
        let compact = GroupThread
            .execute(&ctx, json!({"action": "read", "thread_id": group.id}))
            .await
            .unwrap();
        let compact_long = compact.value["data"]
            .as_array()
            .unwrap()
            .iter()
            .find(|event| {
                event["payload"]["body"]
                    .as_str()
                    .is_some_and(|body| body.starts_with("word"))
            })
            .unwrap();
        assert_eq!(compact_long["payload"]["body"].as_str().unwrap().len(), 800);
        assert_eq!(compact_long["payload"]["body_clipped"], true);
        let full = GroupThread
            .execute(
                &ctx,
                json!({"action": "read", "thread_id": group.id, "detail": "all"}),
            )
            .await
            .unwrap();
        let full_long = full.value["data"]
            .as_array()
            .unwrap()
            .iter()
            .find(|event| {
                event["payload"]["body"]
                    .as_str()
                    .is_some_and(|body| body.starts_with("word"))
            })
            .unwrap();
        assert!(full_long["payload"]["body"].as_str().unwrap().len() > 800);
        assert!(full_long["payload"].get("body_clipped").is_none());
    }

    #[tokio::test]
    async fn group_read_starts_at_the_newest_posts_and_pages_back_exactly() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        let group = |title: &str| {
            db.create_group(title, ("human", "human"), &["a".into()], None, CHAT_T0)
                .unwrap()
                .id
        };
        let post = |group: &str, n: u64| {
            let body = format!("p{n}");
            db.post_group_message(group, ("human", "human"), &body, &[], None, &body, CHAT_T0)
                .unwrap()
        };
        let member = context(dir.path(), "s-a").with_agent_id("a");
        let read = |thread: String, extra: Value| {
            let ctx = member.clone();
            async move {
                let mut args = json!({"action": "read", "thread_id": thread});
                for (key, value) in extra.as_object().unwrap() {
                    args[key.as_str()] = value.clone();
                }
                GroupThread.execute(&ctx, args).await.map(|r| r.value)
            }
        };
        let seqs = |value: &Value| -> Vec<u64> {
            value["data"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| e["sequence"].as_u64().unwrap())
                .collect()
        };

        let id = group("Busy");
        let empty = read(id.clone(), json!({})).await.unwrap();
        assert!(seqs(&empty).is_empty());
        assert_eq!(
            empty["page"],
            json!({"oldest_sequence": 0, "newest_sequence": 0, "may_have_more": false, "direction": "recent"})
        );

        for n in 1..=50 {
            post(&id, n);
        }
        let small = read(id.clone(), json!({"limit": 60})).await.unwrap();
        assert_eq!(seqs(&small), (1..=50).collect::<Vec<_>>());
        for value in [&small, &read(id.clone(), json!({"limit": 50})).await.unwrap()] {
            assert_eq!(seqs(value).len(), 50);
            assert_eq!(value["page"]["may_have_more"], false);
            assert!(value["page"].get("older").is_none());
        }

        for n in 51..=125 {
            post(&id, n);
        }
        let newest = read(id.clone(), json!({"limit": 50})).await.unwrap();
        assert_eq!(seqs(&newest), (76..=125).collect::<Vec<_>>());
        assert_eq!(newest["page"]["may_have_more"], true);
        assert_eq!(newest["page"]["newest_sequence"], 125);

        db.unsend_message(
            &db.events_for_thread(&id, 74, 1).unwrap()[0].event_id,
            None,
            ("human", "human"),
            CHAT_T0,
        )
        .unwrap();
        post(&id, 126);
        let mut walked = seqs(&newest);
        let mut page = newest["page"].clone();
        while let Some(older) = page.get("older") {
            let value = read(id.clone(), older.clone()).await.unwrap();
            let mut batch = seqs(&value);
            batch.extend(walked);
            walked = batch;
            page = value["page"].clone();
        }
        assert_eq!(
            walked,
            (1..=125).filter(|n| *n != 75).collect::<Vec<_>>(),
            "no gaps or repeats, and a post made meanwhile does not shift the window"
        );

        let next = read(id.clone(), json!({"after_sequence": 125}))
            .await
            .unwrap();
        assert_eq!(seqs(&next), [126]);
        assert_eq!(next["page"]["direction"], "forward");
        let caught_up = read(id.clone(), json!({"after_sequence": 126}))
            .await
            .unwrap();
        assert!(seqs(&caught_up).is_empty());
        assert_eq!(caught_up["page"]["newest_sequence"], 126);
        let start = read(id.clone(), json!({"after_sequence": 0, "limit": 2}))
            .await
            .unwrap();
        assert_eq!(seqs(&start), [1, 2]);
        assert_eq!(start["page"]["may_have_more"], true);
        let last_two = read(id.clone(), json!({"after_sequence": 124, "limit": 2}))
            .await
            .unwrap();
        assert_eq!(last_two["page"]["may_have_more"], false);

        for bad in [
            json!(-1),
            json!("12"),
            json!(1.5),
            json!([]),
            json!(u64::MAX),
        ] {
            let error = read(id.clone(), json!({"after_sequence": bad}))
                .await
                .unwrap_err()
                .error_value();
            assert_eq!(error["error"]["code"], "group_read_cursor_invalid", "{bad}");
        }

        let outsider = context(dir.path(), "s-b").with_agent_id("b");
        for cursor in [json!(null), json!(0), json!("bad")] {
            let error = GroupThread
                .execute(
                    &outsider,
                    json!({"action": "read", "thread_id": id, "after_sequence": cursor}),
                )
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains("not a member"), "{error}");
        }
        assert!(read("group:nope".into(), json!({})).await.is_err());
    }

    #[tokio::test]
    async fn group_paging_back_follows_the_posts_that_exist() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        let id = db
            .create_group("Gaps", ("human", "human"), &["a".into()], None, CHAT_T0)
            .unwrap()
            .id;
        for n in 1..=130 {
            let body = format!("p{n}");
            db.post_group_message(&id, ("human", "human"), &body, &[], None, &body, CHAT_T0)
                .unwrap();
        }
        let ctx = context(dir.path(), "s-a").with_agent_id("a");
        // Reads back from `first` to the start; returns every sequence seen and the reads used.
        let walk = |first: Value| {
            let (ctx, id) = (ctx.clone(), id.clone());
            async move {
                let (mut seen, mut reads, mut next) = (Vec::<u64>::new(), 0, Some(first));
                while let Some(mut args) = next {
                    reads += 1;
                    assert!(reads <= 200, "paging back never ends: {args}");
                    args["action"] = json!("read");
                    args["thread_id"] = json!(id);
                    let value = GroupThread.execute(&ctx, args).await.unwrap().value;
                    let mut batch: Vec<u64> = value["data"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|e| e["sequence"].as_u64().unwrap())
                        .collect();
                    batch.extend(seen);
                    seen = batch;
                    next = value["page"].get("older").cloned();
                }
                (seen, reads)
            }
        };

        let all: Vec<u64> = (1..=130).collect();
        for past in [130, 131, 100_000, i64::MAX as u64] {
            let (seen, reads) = walk(json!({"after_sequence": past})).await;
            assert_eq!(seen, all, "from {past}");
            assert_eq!(reads, 4, "one empty page, then the posts, from {past}");
        }

        let missing = |n: &u64| matches!(n, 1 | 40 | 81..=93 | 129);
        db.with_connection(|c| {
            c.execute(
                "DELETE FROM board_events WHERE thread_id = ?1
                 AND (sequence IN (1, 40, 129) OR sequence BETWEEN 81 AND 93)",
                [&id],
            )
        })
        .unwrap();
        let left: Vec<u64> = all.into_iter().filter(|n| !missing(n)).collect();
        for limit in [1, 7, 10, 50, 113, 114, 115, 200] {
            let (seen, _) = walk(json!({"limit": limit})).await;
            assert_eq!(seen, left, "limit {limit}");
            let (seen, _) = walk(json!({"after_sequence": 5_000, "limit": limit})).await;
            assert_eq!(seen, left, "limit {limit} from past the end");
        }
        // A cursor inside a hole still pages back over everything at or below it.
        let (seen, _) = walk(json!({"after_sequence": 90, "limit": 200})).await;
        assert_eq!(seen, left);
    }

    #[tokio::test]
    async fn an_unread_page_holds_only_missed_posts_and_leads_to_a_mark() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["a", "b", "c"] {
            db.create_agent(&chat_agent(id)).unwrap();
        }
        let group = db
            .create_group(
                "build",
                ("human", "human"),
                &["a".into(), "b".into()],
                Some("a"),
                CHAT_T0,
            )
            .unwrap()
            .id;
        let key = std::cell::Cell::new(0);
        let post = |actor: (&str, &str), body: &str, reply: Option<&str>| {
            key.set(key.get() + 1);
            db.post_group_message(
                &group,
                actor,
                body,
                &[],
                reply,
                &key.get().to_string(),
                CHAT_T0,
            )
            .unwrap()
            .event_id
        };
        let human = ("human", "human");
        let done = post(human, "is it done?", None);
        post(("agent", "a"), "yes, it shipped", Some(&done));
        post(("agent", "b"), "my own post", None);
        post(("agent", "a"), &"long ".repeat(300), None);
        post(human, "what next?", None);
        let seen = post(human, "shown live", None);
        db.enqueue_desk_event(
            &crate::coordination::desk_inbox::NewDeskEvent {
                agent_id: "b".into(),
                kind: "group".into(),
                thread_id: Some(group.clone()),
                summary: format!("[build] human [msg:{seen}]: shown live"),
                wake: true,
                ..Default::default()
            },
            CHAT_T0,
        )
        .unwrap();
        let batch = db.due_desk_batches("2026-01-02T00:00:00Z").unwrap();
        let row = batch.into_iter().find(|b| b.agent_id == "b").unwrap();
        db.claim_desk_batch(&row, CHAT_T0).unwrap();
        db.mark_group_seen("b", &[seen], CHAT_T0).unwrap();

        let desk = context(dir.path(), "inbox-b").with_agent_id("b");
        let read = |more: Value| {
            let mut args = json!({"thread_id": group, "unread": true});
            args.as_object_mut()
                .unwrap()
                .extend(more.as_object().unwrap().clone());
            args
        };
        for ctx in [
            context(dir.path(), "work").with_agent_id("b"),
            context(dir.path(), "inbox-c").with_agent_id("c"),
        ] {
            assert!(ReadChat.execute(&ctx, read(json!({}))).await.is_err());
        }

        let refused = ReadChat.execute(&desk, read(json!({}))).await.unwrap_err();
        assert!(refused.to_string().contains("not turned on"), "{refused}");
        db.with_connection(|c| c.execute("INSERT INTO agent_unread_modes VALUES ('b', 'on')", []))
            .unwrap();

        let page = ReadChat
            .execute(&desk, read(json!({"limit": 2})))
            .await
            .unwrap();
        let page = &page.value["data"];
        assert_eq!(page["messages"][0]["standing"], "answered by a");
        assert_eq!(page["messages"][1]["body"], "yes, it shipped");
        assert_eq!(
            (&page["mark_through"], &page["still_unread_after_page"]),
            (&json!(2), &json!(2))
        );

        let rest = ReadChat
            .execute(&desk, read(json!({"after_sequence": 2})))
            .await
            .unwrap();
        let rest = &rest.value["data"];
        let sequences: Vec<u64> = rest["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["sequence"].as_u64().unwrap())
            .collect();
        assert_eq!(sequences, [4, 5], "own and shown posts are left out");
        assert!(rest["messages"][0]["body"].as_str().unwrap().len() > 1_000);
        assert_eq!(rest["messages"][1]["standing"], "unanswered, with a");
        assert_eq!(
            db.group_unread("b", &Default::default()).unwrap()[0].opened,
            4
        );

        post(human, "one more", None);
        let mark = MarkChannelRead
            .execute(&desk, json!({"thread_id": group, "through": 5}))
            .await
            .unwrap();
        let mark = &mark.value["data"];
        assert_eq!(
            (&mark["marked"], &mark["skipped"], &mark["still_unread"]),
            (&json!(4), &json!(0), &json!(1))
        );
        let last = ReadChat.execute(&desk, read(json!({}))).await.unwrap();
        assert_eq!(last.value["data"]["mark_through"], 7);
        assert!(
            db.open_group_round(&group).unwrap().is_some(),
            "marking read settles nothing"
        );
    }

    #[tokio::test]
    async fn only_the_desk_opens_and_marks_a_channel() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        for id in ["a", "b"] {
            db.create_agent(&chat_agent(id)).unwrap();
        }
        let group = db
            .create_group(
                "build",
                ("human", "human"),
                &["a".into(), "b".into()],
                None,
                CHAT_T0,
            )
            .unwrap()
            .id;
        let post = |body: &str, key: &str| {
            db.post_group_message(&group, ("agent", "a"), body, &[], None, key, CHAT_T0)
                .unwrap()
        };
        post("one", "k1");
        post(&"long ".repeat(300), "k2");
        post("three", "k3");
        let desk = context(dir.path(), "inbox-b").with_agent_id("b");
        let work = context(dir.path(), "work").with_agent_id("b");
        let through = |n: u64| json!({"thread_id": group, "through": n});
        let opened = || db.group_unread("b", &Default::default()).unwrap()[0].opened;

        let read = json!({"action": "read", "thread_id": group, "detail": "all"});
        GroupThread.execute(&work, read.clone()).await.unwrap();
        assert_eq!(
            opened(),
            0,
            "a work session does not open the desk's channel"
        );
        let refused = MarkChannelRead
            .execute(&work, through(3))
            .await
            .unwrap_err();
        assert!(refused.to_string().contains("own desk"), "{refused}");
        for bad in [
            json!({"thread_id": group}),
            json!({"thread_id": group, "through": "all"}),
        ] {
            assert!(MarkChannelRead.execute(&desk, bad).await.is_err());
        }

        ReadChat
            .execute(&desk, json!({"thread_id": group}))
            .await
            .unwrap();
        assert_eq!(opened(), 1, "a clipped post is not opened");
        let refused = MarkChannelRead
            .execute(&desk, through(3))
            .await
            .unwrap_err();
        assert!(refused.to_string().contains("never opened"), "{refused}");
        GroupThread.execute(&desk, read).await.unwrap();
        assert_eq!(opened(), 3);

        let mark = MarkChannelRead.execute(&desk, through(3)).await.unwrap();
        assert_eq!(mark.value["data"]["marked"], 3);
        assert_eq!(mark.value["data"]["skipped"], 0);
        assert!(
            db.group_unread("b", &Default::default())
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn group_thread_post_validates_and_stores_choices() {
        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        db.create_agent(&chat_agent("lead")).unwrap();
        let group = db
            .create_group(
                "decisions",
                ("agent", "lead"),
                &["lead".into()],
                Some("lead"),
                CHAT_T0,
            )
            .unwrap();
        let ctx = context(dir.path(), "s-lead").with_agent_id("lead");

        for bad in [
            json!("not-an-array"),
            json!([]),
            json!(["Only one"]),
            json!(["1", "2", "3", "4", "5", "6"]),
            json!(["Valid", 42]),
            json!(["Valid", "   "]),
            json!(["Valid", "a".repeat(41)]),
        ] {
            let err = GroupThread
                .execute(
                    &ctx,
                    json!({
                        "action": "post",
                        "thread_id": group.id,
                        "body": "Which option should we pick?",
                        "choices": bad,
                    }),
                )
                .await
                .unwrap_err()
                .to_string();
            assert!(!err.is_empty());
        }

        let exact_40 = "x".repeat(40);
        let posted = GroupThread
            .execute(
                &ctx,
                json!({
                    "action": "post",
                    "thread_id": group.id,
                    "body": "Pick a release track.",
                    "choices": ["  Ship today  ", exact_40.clone()],
                }),
            )
            .await
            .unwrap();
        let event_id = posted.value["data"]["event_id"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(
            posted.value["data"]["payload"]["choices"],
            json!(["Ship today", exact_40])
        );

        let react_err = GroupThread
            .execute(
                &ctx,
                json!({
                    "action": "post",
                    "thread_id": group.id,
                    "in_reply_to": event_id,
                    "reaction": "check",
                    "choices": ["A", "B"],
                }),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(react_err.contains("choices"), "{react_err}");

        let answer = db
            .post_group_message(
                &group.id,
                ("human", "human"),
                "Ship today",
                &[],
                Some(&event_id),
                "k-human-choice",
                "2026-01-01T00:00:05Z",
            )
            .unwrap();
        assert_eq!(answer.payload["body"], "Ship today");
        assert_eq!(answer.payload["in_reply_to"], event_id);
    }

    #[tokio::test]
    async fn group_post_chatter_rules_refuse_bare_acks_and_oversized_posts() {
        for ack in [
            "ack",
            "Acked.",
            "COPY",
            "copied!",
            "seen",
            "Noted.",
            "agreed",
            "Got it",
            "on it",
            "ok",
            "Okay.",
            "thanks",
            "Thank you!",
            "sounds good",
            "will do",
            "Understood",
            "roger",
            "confirmed",
            "holding",
            "standing by",
            "@sanjay ok",
            "  @lead, @peer: noted, standing by  ",
        ] {
            let err = check_group_post_chatter(ack).unwrap_err();
            assert_eq!(
                err,
                "That only acknowledges. React to the post instead: reaction \"check\" with in_reply_to.",
                "expected refusal for `{ack}`"
            );
        }

        let long_ok = format!(
            "Ok, Sujith's draft is below: {}",
            "please review the wording for the partner note. ".repeat(2)
        );
        assert!(long_ok.chars().count() > 80);
        assert!(check_group_post_chatter(&long_ok).is_ok());

        assert!(check_group_post_chatter("Should we ship today?").is_ok());
        assert!(check_group_post_chatter("Ok, which draft should we send?").is_ok());
        assert!(check_group_post_chatter("Okayama office confirmed the booking.").is_ok());
        assert!(check_group_post_chatter("Copyright check passed.").is_ok());
        assert!(check_group_post_chatter(&"a".repeat(2500)).is_ok());
        let draft = format!("Draft for you:\n> {}", "word ".repeat(1000));
        assert!(check_group_post_chatter(&draft).is_ok());
        let too_long = "a".repeat(2501);
        let err = check_group_post_chatter(&too_long).unwrap_err();
        assert!(err.starts_with("Too long for one post."), "{err}");
        assert!(!err.contains("several short posts"), "{err}");
        assert!(check_group_post_chatter(&format!("> {}", "a".repeat(6000))).is_err());

        let dir = tempfile::tempdir().unwrap();
        let db = migrate(dir.path());
        db.create_agent(&chat_agent("a")).unwrap();
        let group = db
            .create_group("ops", ("agent", "a"), &["a".into()], Some("a"), CHAT_T0)
            .unwrap();
        let ctx = context(dir.path(), "s-a").with_agent_id("a");

        let seed = GroupThread
            .execute(
                &ctx,
                json!({
                    "action": "post",
                    "thread_id": group.id,
                    // An acknowledgement with a useful next step, through the real group post path.
                    "body": "On it. I’ll check what happens when the app resumes.",
                }),
            )
            .await
            .unwrap();
        let seed_id = seed.value["data"]["event_id"].as_str().unwrap().to_string();

        let ack_err = GroupThread
            .execute(
                &ctx,
                json!({
                    "action": "post",
                    "thread_id": group.id,
                    "body": "@a Noted.",
                    "in_reply_to": seed_id,
                }),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(ack_err.contains("React to the post instead"), "{ack_err}");

        let update = "The debug tunnel is back.\n\n[Open the debug tunnel](https://example.com)";
        let posted = GroupThread
            .execute(
                &ctx,
                json!({
                    "action": "post",
                    "thread_id": group.id,
                    "body": update,
                    "in_reply_to": &seed_id,
                    "reply_stage":"answer",
                }),
            )
            .await
            .unwrap();
        assert_eq!(posted.value["data"]["payload"]["body"], update);

        let len_err = GroupThread
            .execute(
                &ctx,
                json!({
                    "action": "post",
                    "thread_id": group.id,
                    "body": "x".repeat(2501),
                }),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(len_err.contains("Too long for one post"), "{len_err}");

        // Reactions on the same post still succeed without a body.
        GroupThread
            .execute(
                &ctx,
                json!({
                    "action": "post",
                    "thread_id": group.id,
                    "in_reply_to": seed_id,
                    "reaction": "check",
                }),
            )
            .await
            .unwrap();
    }
}

#[cfg(test)]
mod group_round_tool_tests {
    use super::*;
    use crate::coordination::types::{Agent, AgentKind, AgentStatus};

    fn agent(id: &str) -> Agent {
        Agent {
            id: id.into(),
            display_name: id.into(),
            handle: id.into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        }
    }

    fn desk(root: &std::path::Path, id: &str) -> ToolContext {
        ToolContext::new(root)
            .unwrap()
            .with_durable_session_id(format!("inbox-{id}"))
            .with_store_path(root.join("snippet.db"))
            .with_agent_id(id)
    }

    fn setup(root: &std::path::Path) -> (Store, String) {
        let db = Store::open(root.join("snippet.db")).unwrap();
        for id in ["a", "b", "c", "outsider"] {
            db.create_agent(&agent(id)).unwrap();
        }
        let group = db
            .create_group(
                "ops",
                ("human", "human"),
                &["a".into(), "b".into(), "c".into()],
                Some("a"),
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        (db, group.id)
    }

    async fn say(ctx: &ToolContext, mut args: Value) -> Result<Value, String> {
        args["action"] = json!("post");
        GroupThread
            .execute(ctx, args)
            .await
            .map(|out| out.value)
            .map_err(|e| e.to_string())
    }

    fn user_says(db: &Store, group: &str, body: &str) -> CoordinationEvent {
        let key = Uuid::new_v4().to_string();
        db.post_group_message(group, ("human", "human"), body, &[], None, &key, &now_rfc3339())
            .unwrap()
    }

    #[tokio::test]
    async fn buttons_or_needs_user_ping_the_user_and_agents_never_see_the_tag() {
        let root = tempfile::tempdir().unwrap();
        let (db, group) = setup(root.path());
        db.without_tips();
        let a = desk(root.path(), "a");
        let post = |extra: Value| {
            let mut args = json!({"thread_id": group, "body": "human, restart now?"});
            args.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
            args
        };
        for (extra, pings) in [
            (json!({"choices": ["Restart", "Wait"]}), true),
            (json!({"needs_user": true}), true),
            (json!({"mentions": ["human"]}), true),
            (json!({}), false),
        ] {
            let out = say(&a, post(extra)).await.unwrap();
            assert!(!out.to_string().contains("\"mentions\":[\"human\"]"), "{out}");
            let id = out["data"]["event_id"].as_str().unwrap();
            let saved = db.event_by_id(id).unwrap().unwrap().payload;
            assert_eq!(saved["body"], "Restart now?");
            assert_eq!(saved["mentions"] == json!(["human"]), pings, "{saved}");
        }
    }

    fn tip_in(refusal: &str) -> String {
        refusal.split("The tip is now ").nth(1).unwrap()[..7].to_string()
    }

    async fn read(ctx: &ToolContext, thread: &str) -> Value {
        let args = json!({"thread_id": thread});
        ReadChat.execute(ctx, args).await.unwrap().value["data"].clone()
    }

    #[tokio::test]
    async fn a_post_needs_the_tip_that_reading_the_chat_gives() {
        let dir = tempfile::tempdir().unwrap();
        let (db, g) = setup(dir.path());
        let a = desk(dir.path(), "a");
        let ask = user_says(&db, &g, "can we drop the blue icon?");
        let seen = read(&a, &g).await;
        let tip = seen["tip"].as_str().unwrap().to_string();
        assert_eq!(tip.len(), 7);
        assert!(seen["messages"].to_string().contains("drop the blue icon"));
        let status = json!({"thread_id": g, "tip": tip, "in_reply_to": ask.event_id, "reply_stage": "status", "body": "Taking the icon out now."});
        let sent = say(&a, status).await.unwrap();
        let next = sent["tip"].as_str().unwrap().to_string();
        assert_ne!(next, tip, "the chat moved on");
        say(&a, json!({"thread_id": g, "tip": next, "body": "Halfway there."}))
            .await
            .expect("only its own post since");

        // Someone speaks: the old tip is spent, and the draft waits for the new one.
        user_says(&db, &g, "wait, keep it on tablets");
        let done = json!({"thread_id": g, "tip": next, "in_reply_to": ask.event_id, "reply_stage": "answer", "body": "The icon is gone."});
        let before = board_count(&db, &g);
        let held = say(&a, done).await.unwrap_err();
        assert!(held.contains("keep it on tablets") && !held.contains("blue icon?"), "{held}");
        assert_eq!(board_count(&db, &g), before, "nothing was posted");
        let sent = say(&a, json!({"thread_id": g, "tip": tip_in(&held)})).await.unwrap();
        assert_eq!(sent["data"]["payload"]["body"], "The icon is gone.");
        assert_eq!(sent["data"]["payload"]["in_reply_to"], ask.event_id);

        // A busy chat can't hold a reply for ever.
        for more in ["one", "two"] {
            user_says(&db, &g, more);
            let held = say(&a, json!({"thread_id": g, "body": "All done."})).await.unwrap_err();
            assert!(held.contains(more), "{held}");
        }
        user_says(&db, &g, "three");
        let sent = say(&a, json!({"thread_id": g, "body": "All done."})).await.unwrap();
        assert!(sent["said_meanwhile"].as_str().unwrap().contains("three"));
        let react = json!({"thread_id": g, "in_reply_to": ask.event_id, "reaction": "check"});
        say(&a, react).await.expect("a reaction needs no tip");
    }

    #[tokio::test]
    async fn a_read_shows_all_that_is_new_and_no_tip_short_of_the_end() {
        let dir = tempfile::tempdir().unwrap();
        let (db, g) = setup(dir.path());
        let a = desk(dir.path(), "a");
        for n in 0..70 {
            user_says(&db, &g, &format!("message {n}"));
        }
        read(&a, &g).await;
        for n in 70..100 {
            user_says(&db, &g, &format!("message {n}"));
        }
        let page = ReadChat
            .execute(&a, json!({"thread_id": g, "after_sequence": 3, "limit": 5}))
            .await
            .unwrap();
        assert!(page.value["data"]["tip"].is_null(), "it stops before the end");
        let page = read(&a, &g).await;
        let shown = page["messages"].as_array().unwrap();
        assert!(shown.len() > 30 && shown.len() < 60, "{}", shown.len());
        assert!(page["tip"].is_string());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn of_two_agents_answering_at_once_the_second_sees_the_first() {
        let dir = tempfile::tempdir().unwrap();
        let (db, g) = setup(dir.path());
        let ask = user_says(&db, &g, "is the build green?");
        let mut runs = Vec::new();
        let mut ready = Vec::new();
        for id in ["a", "b"] {
            let ctx = desk(dir.path(), id);
            let tip = read(&ctx, &g).await["tip"].clone();
            ready.push((id, ctx, tip));
        }
        for (id, ctx, tip) in ready {
            let args = json!({"thread_id": g, "tip": tip, "in_reply_to": ask.event_id, "reply_stage": "answer", "body": format!("Green, says {id}.")});
            runs.push(tokio::spawn(async move { say(&ctx, args).await }));
        }
        let (mut sent, mut held) = (0, String::new());
        for run in runs {
            match run.await.unwrap() {
                Ok(_) => sent += 1,
                Err(error) => held = error,
            }
        }
        assert_eq!(sent, 1);
        assert!(held.contains("Green, says"), "{held}");
    }

    #[tokio::test]
    async fn a_direct_message_needs_the_tip_unless_it_is_urgent() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _) = setup(dir.path());
        let a = desk(dir.path(), "a");
        let send = |body: &str| {
            let key = Uuid::new_v4().to_string();
            db.send_direct_message(("human", "local"), ("agent", "a"), body, &key, &now_rfc3339())
                .unwrap()
        };
        let reply = |args: Value| {
            let a = a.clone();
            async move { SendAgentMessage.execute(&a, args).await.map(|r| r.value) }
        };
        let hello = json!({"to": "b", "body": "Hi, first message."});
        reply(hello).await.expect("an empty chat has nothing to read");
        send("book the 9am slot");
        let page = ReadAgentThread.execute(&a, json!({"peer": "human"})).await.unwrap();
        let tip = page.value["data"]["tip"].clone();
        send("make it 10 instead");
        let booked = json!({"to": "human", "tip": tip, "body": "Booked you in for 9."});
        let held = reply(booked).await.unwrap_err().to_string();
        assert!(held.contains("make it 10 instead") && !held.contains("book the 9am"), "{held}");
        let fixed = json!({"to": "human", "tip": tip_in(&held), "body": "Booked you in for 10."});
        assert!(reply(fixed).await.unwrap()["data"]["tip"].is_string());
        send("great");
        let warning = json!({"to": "human", "body": "The disk is full, stop the import.", "urgency": "urgent"});
        let sent = reply(warning).await.expect("an urgent message never waits");
        assert!(sent.to_string().contains("great"), "{sent}");
    }

    #[tokio::test]
    async fn a_held_reply_goes_out_when_its_agent_is_cut_off() {
        use crate::coordination::catch_up::TurnEnd;
        use crate::harness::StatusWhy as W;
        let limit = W::Limit { resets_at: None };
        assert_eq!(TurnEnd::of("idle", Some(&limit)), Some(TurnEnd::CutOff));
        assert_eq!(TurnEnd::of("failed", Some(&W::Fatal)), Some(TurnEnd::CutOff));
        assert_eq!(TurnEnd::of("idle", Some(&W::TurnEnd)), Some(TurnEnd::Finished));
        assert_eq!(TurnEnd::of("idle", Some(&W::Restarted)), None);
        assert_eq!(TurnEnd::of("waiting_for_input", Some(&W::Approval)), None);

        let dir = tempfile::tempdir().unwrap();
        let (db, g) = setup(dir.path());
        let a = desk(dir.path(), "a");
        let said = |text: &str| {
            let posts = db.events_for_thread(&g, 0, 200).unwrap();
            posts.iter().filter(|e| e.payload["body"] == text).count()
        };
        let held = async |ask: &str, body: &str| {
            let ask = user_says(&db, &g, ask);
            user_says(&db, &g, "one more thing");
            let args = json!({"thread_id": g, "in_reply_to": ask.event_id, "reply_stage": "answer", "body": body});
            say(&a, args).await.unwrap_err();
        };
        let end = |how| db.settle_held_replies("inbox-a", how);

        held("is it done?", "Yes, done.").await;
        end(TurnEnd::CutOff);
        end(TurnEnd::CutOff);
        assert_eq!(said("Yes, done."), 1, "sent once, as it was");

        held("and now?", "Still done.").await;
        end(TurnEnd::Finished);
        assert_eq!(said("Still done."), 0, "the agent left it");

        held("sure?", "Quite sure.").await;
        let tip = read(&a, &g).await["tip"].clone();
        say(&a, json!({"thread_id": g, "tip": tip})).await.unwrap();
        end(TurnEnd::CutOff);
        assert_eq!(said("Quite sure."), 1, "it already sent its own");

        held("before the restart?", "Before it.").await;
        assert_eq!(db.note_held_replies_cut_off().unwrap(), ["inbox-a"]);
        end(TurnEnd::Finished);
        assert_eq!(said("Before it."), 1, "a resumed turn that forgot it still sends it");

        db.send_direct_message(("human", "local"), ("agent", "a"), "ping", "dm", &now_rfc3339())
            .unwrap();
        let dm = json!({"to": "human", "body": "All good here."});
        SendAgentMessage.execute(&a, dm).await.unwrap_err();
        end(TurnEnd::CutOff);
        let sent = db.recent_direct_thread_events("direct:agent:a|human:local", 5).unwrap();
        assert_eq!(sent.last().unwrap().payload["body"], "All good here.");
    }

    #[tokio::test]
    async fn a_restart_shows_only_messages_the_desk_never_replied_to() {
        let dir = tempfile::tempdir().unwrap();
        let (db, g) = setup(dir.path());
        db.without_tips();
        let a = desk(dir.path(), "a");
        let shown = |event: &CoordinationEvent| {
            let row = crate::coordination::desk_inbox::NewDeskEvent {
                agent_id: "a".into(),
                kind: "group".into(),
                thread_id: Some(g.clone()),
                summary: format!("[ops] human [msg:{}]: hi", event.event_id),
                payload: Some(json!({"origin_message_id": event.event_id, "open_thread_eligible": true})),
                wake: true,
                ..Default::default()
            };
            let row = db.enqueue_desk_event(&row, &now_rfc3339()).unwrap();
            db.mark_desk_events_presented(&[row.id.clone()], &now_rfc3339()).unwrap();
            db.mark_group_seen("a", &[event.event_id.clone()], "t").unwrap();
            row.id
        };
        let open = |id: &str| db.get_desk_event("a", id).unwrap().unwrap();
        let reply = |to: &CoordinationEvent, stage: &str, body: &str| {
            json!({"thread_id": g, "in_reply_to": to.event_id, "reply_stage": stage, "body": body})
        };

        let icon = user_says(&db, &g, "can we remove the icon?");
        let icon_row = shown(&icon);
        say(&a, reply(&icon, "status", "Taking it out now.")).await.unwrap();
        assert_eq!(db.requeue_inflight_desk_events().unwrap(), 0, "already being handled");
        assert!(open(&icon_row).resolved_at.is_none(), "the result is still owed");
        say(&a, reply(&icon, "clarification", "It's out. Merge now, or wait for the batch?"))
            .await
            .unwrap();
        assert!(open(&icon_row).resolved_at.is_some(), "the next move is the user's");

        let next = user_says(&db, &g, "and the title?");
        let next_row = shown(&next);
        assert_eq!(db.requeue_inflight_desk_events().unwrap(), 1, "nobody replied yet");
        assert!(open(&next_row).presented_at.is_none());

        // Saying nothing settles it once the desk has read it, so no nudge follows.
        db.resolve_desk_events("a", &[next_row], "noop", &now_rfc3339()).unwrap();
        assert!(!db.group_post_engaged(&next).unwrap(), "it never read the message");
        read(&a, &g).await;
        assert!(db.group_post_engaged(&next).unwrap());
    }

    fn board_count(db: &Store, thread: &str) -> usize {
        db.events_for_thread(thread, 0, 200).unwrap().len()
    }

    #[tokio::test]
    async fn hidden_events_reach_only_the_target_desk_and_never_the_board() {
        let dir = tempfile::tempdir().unwrap();
        let (db, group) = setup(dir.path());
        let before = board_count(&db, &group);
        let out = DeskEventHidden
            .execute(
                &desk(dir.path(), "a"),
                json!({"thread_id": group, "to": "b", "summary": "take the CI question", "in_minutes": 5}),
            )
            .await
            .unwrap();
        assert_eq!(out.value["data"]["to"], "b");
        assert_eq!(
            board_count(&db, &group),
            before,
            "a hidden event writes no board event"
        );
        let open = db.list_open_desk_events("b", 10).unwrap();
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].kind, "hidden");
        assert_eq!(open[0].thread_id.as_deref(), Some(group.as_str()));
        assert_eq!(open[0].reply_thread.as_deref(), Some(group.as_str()));
        assert!(open[0].wake && open[0].deadline_at.is_some());
        assert!(open[0].summary.contains("from a"), "{}", open[0].summary);
        assert!(db.list_open_desk_events("c", 10).unwrap().is_empty());

        let err = DeskEventHidden
            .execute(
                &desk(dir.path(), "outsider"),
                json!({"thread_id": group, "to": "b", "summary": "x"}),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("not a member"), "{err}");
        let err = DeskEventHidden
            .execute(
                &desk(dir.path(), "a"),
                json!({"thread_id": group, "to": "outsider", "summary": "x"}),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("not an agent member"), "{err}");
    }

    #[tokio::test]
    async fn release_wakes_named_agents_and_passes_the_decision() {
        let dir = tempfile::tempdir().unwrap();
        let (db, group) = setup(dir.path());
        db.post_group_message(
            &group,
            ("human", "human"),
            "what ships today?",
            &[],
            None,
            "k1",
            "2026-01-01T00:01:00Z",
        )
        .unwrap();
        let round = db.open_group_round(&group).unwrap().unwrap();
        assert_eq!(round.lead_agent, "a");

        let err = DeskEventRelease
            .execute(
                &desk(dir.path(), "b"),
                json!({"thread_id": group, "decision": "ship"}),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("led by a"), "{err}");

        let out = DeskEventRelease
            .execute(
                &desk(dir.path(), "a"),
                json!({"thread_id": group, "wake_agents": "b", "decision": "ship the API today"}),
            )
            .await
            .unwrap();
        assert_eq!(out.value["data"]["woken"], json!(["b"]));
        assert_eq!(out.value["data"]["told"], json!(["c"]));
        assert_eq!(out.value["data"]["decision"], "ship the API today");
        let b = db.list_open_desk_events("b", 10).unwrap();
        assert_eq!(b.len(), 1);
        assert!(b[0].wake && b[0].is_mention && b[0].priority >= 40);
        assert_eq!(b[0].payload["decision"], "ship the API today");
        let c = db.list_open_desk_events("c", 10).unwrap();
        assert_eq!(c.len(), 1);
        assert!(
            !c[0].wake,
            "with someone named, peers get the decision quietly"
        );
        assert!(c[0].summary.contains("ship the API today"));
        assert!(db.open_group_round(&group).unwrap().is_none());
    }

    #[tokio::test]
    async fn assign_hands_the_round_to_an_available_member_only() {
        let dir = tempfile::tempdir().unwrap();
        let (db, group) = setup(dir.path());
        db.post_group_message(
            &group,
            ("human", "human"),
            "client tab bug",
            &[],
            None,
            "k1",
            "2026-01-01T00:01:00Z",
        )
        .unwrap();
        let run = |who: &str, args: Value| {
            let ctx = desk(dir.path(), who);
            async move { DeskEventRelease.execute(&ctx, args).await }
        };

        let err = run("a", json!({"thread_id": group, "assign": "outsider"}))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("not an agent member"), "{err}");
        let err = run("a", json!({"thread_id": group, "assign": "a"}))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("already lead"), "{err}");
        let err = run(
            "a",
            json!({"thread_id": group, "assign": "b", "wake_agents": "c"}),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("drop wake_agents"), "{err}");
        let err = run("b", json!({"thread_id": group, "assign": "c"}))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("led by a"), "{err}");

        let profile = format!("limited-{}", uuid::Uuid::new_v4().simple());
        db.set_agent_desk_profile("c", Some(&profile)).unwrap();
        crate::routing::mark_limited(&profile, chrono::Utc::now().timestamp() + 600);
        let err = run("a", json!({"thread_id": group, "assign": "c"}))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("rate-limited"), "{err}");
        assert_eq!(
            db.open_group_round(&group).unwrap().unwrap().lead_agent,
            "a",
            "a refused assignment leaves the round"
        );

        let out = run(
            "a",
            json!({"thread_id": group, "assign": "b", "decision": "client UI"}),
        )
        .await
        .unwrap();
        assert_eq!(out.value["data"]["assigned_to"], "b");
        assert_eq!(out.value["data"]["assigned_by"], "a");
        let round = db.open_group_round(&group).unwrap().unwrap();
        assert_eq!(
            (round.lead_agent.as_str(), round.status.as_str()),
            ("b", "open"),
            "assigning keeps the round open"
        );
        let b = db.list_open_desk_events("b", 10).unwrap();
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].payload["awaits_reply"], true);
    }

    #[tokio::test]
    async fn members_set_their_own_scope_and_the_lead_sets_anyones() {
        let dir = tempfile::tempdir().unwrap();
        let (db, group) = setup(dir.path());
        GroupRoleTool
            .execute(
                &desk(dir.path(), "b"),
                json!({"thread_id": group, "scope": "client UI"}),
            )
            .await
            .unwrap();
        let err = GroupRoleTool
            .execute(
                &desk(dir.path(), "b"),
                json!({"thread_id": group, "agent": "c", "scope": "docs"}),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("only the group lead"), "{err}");
        GroupRoleTool
            .execute(
                &desk(dir.path(), "a"),
                json!({"thread_id": group, "agent": "c", "scope": "docs"}),
            )
            .await
            .unwrap();
        let err = GroupRoleTool
            .execute(
                &desk(dir.path(), "a"),
                json!({"thread_id": group, "agent": "outsider", "scope": "x"}),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("not an agent in this group"), "{err}");
        assert!(
            GroupRoleTool
                .execute(
                    &desk(dir.path(), "outsider"),
                    json!({"thread_id": group, "scope": "x"})
                )
                .await
                .is_err()
        );
        let err = GroupRoleTool
            .execute(
                &desk(dir.path(), "b"),
                json!({"thread_id": group, "scope": "a\nb"}),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("one line"), "{err}");
        let roles = db.get_group(&group).unwrap().unwrap().roles;
        let pairs: Vec<(&str, &str, &str)> = roles
            .iter()
            .map(|r| (r.agent_id.as_str(), r.scope.as_str(), r.set_by.as_str()))
            .collect();
        assert_eq!(pairs, [("b", "client UI", "b"), ("c", "docs", "a")]);
        GroupRoleTool
            .execute(&desk(dir.path(), "b"), json!({"thread_id": group}))
            .await
            .unwrap();
        assert_eq!(
            db.get_group(&group).unwrap().unwrap().roles.len(),
            1,
            "no scope clears yours"
        );
    }

    #[tokio::test]
    async fn repeat_defers_under_cap_pressure_follow_the_overflow_policy() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _) = setup(dir.path());
        let ctx = desk(dir.path(), "a").with_lead_root(dir.path().join("lead"));
        let now = now_rfc3339();
        let open = |summary: &str| {
            db.create_self_desk_event("a", summary, None, Some("dm:a"), 0, &now)
                .unwrap()
                .id
        };
        let defer = |id: String| {
            let ctx = ctx.clone();
            async move {
                DeskEventDefer
                    .execute(&ctx, json!({"id": id, "in_minutes": 5}))
                    .await
            }
        };

        let out = DeskOverflowTool.execute(&ctx, json!({})).await.unwrap();
        assert_eq!(out.value["data"]["policy"], "defer");
        assert!(
            DeskOverflowTool
                .execute(&ctx, json!({"policy": "ignore"}))
                .await
                .is_err()
        );

        let calm = open("calm");
        for _ in 0..3 {
            defer(calm.clone()).await.unwrap();
        }
        assert_eq!(
            crate::coordination::desk_inbox::cap_defers(
                &db.get_desk_event("a", &calm).unwrap().unwrap()
            ),
            0,
            "defers without cap pressure are not counted"
        );
        let shown = open("shown");
        for at in 0..3 {
            db.mark_desk_events_presented(&[shown.clone()], &now)
                .unwrap();
            if at < 2 {
                defer(shown.clone()).await.unwrap();
            }
        }
        assert!(
            defer(shown.clone()).await.is_err(),
            "an event shown 3 times is settled, not deferred again"
        );

        db.set_desk_cap_pressure("a", true, &now).unwrap();
        let kept = open("kept");
        for _ in 0..3 {
            let out = defer(kept.clone()).await.unwrap();
            assert!(out.value["data"]["event"]["deadline_at"].is_string());
        }

        DeskOverflowTool
            .execute(&ctx, json!({"policy": "answer"}))
            .await
            .unwrap();
        let answer = open("answer me");
        defer(answer.clone()).await.unwrap();
        let out = defer(answer.clone()).await.unwrap();
        assert_eq!(out.value["data"]["routed"], "answer");
        let routed = db.get_desk_event("a", &answer).unwrap().unwrap();
        assert!(
            routed.resolved_at.is_none()
                && routed.presented_at.is_none()
                && routed.deadline_at.is_none()
        );
        assert_eq!(
            crate::coordination::desk_inbox::overflow_route(&routed),
            Some("answer")
        );
        db.set_desk_cap_pressure("a", false, &now).unwrap();
        let err = defer(answer.clone()).await.unwrap_err().to_string();
        assert!(err.contains("requires an answer"), "{err}");

        db.set_desk_cap_pressure("a", true, &now).unwrap();
        DeskOverflowTool
            .execute(&ctx, json!({"policy": "delegate"}))
            .await
            .unwrap();
        let work = open("needs a session");
        defer(work.clone()).await.unwrap();
        let out = defer(work.clone()).await.unwrap();
        assert_eq!(out.value["data"]["routed"], "delegate");
        assert!(
            out.value["data"]["not_started"]
                .as_str()
                .is_some_and(|r| r.contains("agent home")),
            "{out:?}"
        );
        let err = defer(work).await.unwrap_err().to_string();
        assert!(err.contains("task.start"), "{err}");

        db.create_agent(&agent(crate::lead::SESSION_ID)).unwrap();
        DeskOverflowTool
            .execute(&ctx, json!({"policy": "lead"}))
            .await
            .unwrap();
        let up = open("route this upstairs");
        defer(up.clone()).await.unwrap();
        let out = defer(up.clone()).await.unwrap();
        assert_eq!(out.value["data"]["routed"], "lead");
        let settled = db.get_desk_event("a", &up).unwrap().unwrap();
        assert_eq!(settled.resolution.as_deref(), Some("escalated"));
        let handed: i64 = db
            .with_connection(|c| {
                c.query_row(
                    "SELECT COUNT(*) FROM board_events WHERE payload_json LIKE '%Overflow handoff from a%route this upstairs%'",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(handed, 1);

        let mut task = crate::coordination::Task::dispatched_to(
            "t-over".into(), "s-over".into(), "Ship the build".into(), "d".into(), vec![],
            crate::coordination::HandoffMode::Resume, "agent", "a", now.clone(),
        );
        task.thread_id = "task:t-over".into();
        db.create_task(&task).unwrap();
        let about = "It reports [Ship the build](task:t-over) with status done.";
        let report = |kind: &str| {
            let event = crate::coordination::desk_inbox::NewDeskEvent {
                agent_id: "a".into(),
                kind: "task_report".into(),
                summary: "long ".repeat(150),
                payload: Some(json!({"task_id": "t-over", "kind": kind})),
                wake: true,
                ..Default::default()
            };
            db.enqueue_desk_event(&event, &now).unwrap()
        };
        assert_eq!(handoff_report(&db, &report(crate::coordination::BLOCKER)), "");
        let row = report("done");
        assert!(handoff_report(&db, &row).ends_with(about));
        defer(row.id.clone()).await.unwrap();
        assert_eq!(defer(row.id).await.unwrap().value["data"]["routed"], "lead");
        let handed: i64 = db
            .with_connection(|c| {
                c.query_row(
                    "SELECT COUNT(*) FROM board_events WHERE instr(payload_json, ?1)",
                    [about],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(handed, 1);

        std::fs::create_dir_all(dir.path().join("agents").join("a")).unwrap();
        let ctx = ctx.clone().with_lead_root(dir.path().join("lead"));
        let out = delegate_overflow(&ctx, &db, "a", &report("done"), &now).await.unwrap();
        let started = out.value["data"]["task_id"].as_str().unwrap();
        let started = db.get_task(started).unwrap().unwrap();
        assert!(started.description.contains(about), "{}", started.description);
    }

    #[tokio::test]
    async fn overflow_delegate_starts_a_task_only_where_it_is_safe() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _) = setup(dir.path());
        std::fs::create_dir_all(dir.path().join("agents").join("a")).unwrap();
        let ctx = desk(dir.path(), "a").with_lead_root(dir.path().join("lead"));
        let now = now_rfc3339();
        db.set_desk_overflow_policy("a", "delegate", &now).unwrap();
        db.set_desk_cap_pressure("a", true, &now).unwrap();
        let overflow = |id: String| {
            let ctx = ctx.clone();
            async move {
                for _ in 0..2 {
                    let out = DeskEventDefer
                        .execute(&ctx, json!({"id": id, "in_minutes": 5}))
                        .await
                        .unwrap();
                    if out.value["data"]["routed"].is_string() {
                        return out.value["data"].clone();
                    }
                }
                panic!("not routed");
            }
        };

        let home = db
            .create_self_desk_event("a", "tidy the notes", None, Some("dm:a"), 0, &now)
            .unwrap();
        let out = overflow(home.id.clone()).await;
        assert_eq!(out["placed_in"], "agent home", "{out}");
        let task = db
            .get_task(out["task_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(task.title, "Overflow: tidy the notes");
        assert!(task.description.contains(&home.id), "{}", task.description);
        let roster = db.list_task_agents(&task.id).unwrap();
        assert_eq!(
            (roster[0].agent_id.as_str(), roster[0].status.as_str()),
            ("a", "active")
        );
        let settled = db.get_desk_event("a", &home.id).unwrap().unwrap();
        assert_eq!(settled.resolution.as_deref(), Some("ack"));

        let room = db
            .create_self_desk_event(
                "a",
                "follow up on the task",
                None,
                Some(&task.thread_id),
                0,
                &now,
            )
            .unwrap();
        let out = overflow(room.id.clone()).await;
        assert_eq!(out["placed_in"], "task session", "{out}");
        assert_eq!(out["session_id"], json!(task.session_id));
        assert_eq!(out["task_id"], json!(task.id));
        let checklist = db.task_checklist(&task.id).unwrap();
        assert_eq!(checklist.items[0].text, "follow up on the task");
        assert_eq!(checklist.items.len(), 1);
        assert_eq!(
            db.list_tasks(Some(&task.session_id), None).unwrap().len(),
            1
        );
        let settled = db.get_desk_event("a", &room.id).unwrap().unwrap();
        assert_eq!(settled.resolution.as_deref(), Some("ack"));
        assert!(
            DeskEventDefer
                .execute(&ctx, json!({"id": room.id, "in_minutes": 5}))
                .await
                .is_err()
        );

        let ambiguous = db
            .enqueue_desk_event(
                &crate::coordination::desk_inbox::NewDeskEvent {
                    agent_id: "a".into(),
                    kind: "task_report".into(),
                    thread_id: Some(task.thread_id.clone()),
                    summary: "work is waiting on an answer".into(),
                    wake: true,
                    ..Default::default()
                },
                &now,
            )
            .unwrap();
        let out = overflow(ambiguous.id.clone()).await;
        assert!(out["task_id"].is_null(), "{out}");
        assert!(
            db.get_desk_event("a", &ambiguous.id)
                .unwrap()
                .unwrap()
                .resolved_at
                .is_none()
        );
        assert_eq!(db.task_checklist(&task.id).unwrap().items.len(), 1);

        let reviewed = crate::coordination::Task::dispatched_to(
            "rev-1".into(),
            "someone-elses-session".into(),
            "their work".into(),
            "d".into(),
            vec![],
            crate::coordination::HandoffMode::Resume,
            "agent",
            "b",
            now.clone(),
        );
        db.create_task(&reviewed).unwrap();
        db.add_task_agent("rev-1", "a", "reviewer", &now).unwrap();
        let review = db
            .create_self_desk_event(
                "a",
                "reviewer note",
                None,
                Some(&reviewed.thread_id),
                0,
                &now,
            )
            .unwrap();
        let out = overflow(review.id.clone()).await;
        assert_eq!(
            out["placed_in"], "agent home",
            "a reviewer seat is not a place: {out}"
        );

        let approval = db
            .enqueue_desk_event(
                &crate::coordination::desk_inbox::NewDeskEvent {
                    agent_id: "a".into(),
                    kind: "approval".into(),
                    thread_id: Some("dm:a".into()),
                    summary: "approve rm -rf build".into(),
                    source_ref: Some("approval:x".into()),
                    wake: true,
                    ..Default::default()
                },
                &now,
            )
            .unwrap();
        let out = overflow(approval.id.clone()).await;
        assert!(out["task_id"].is_null(), "{out}");
        assert!(
            out["not_started"].as_str().unwrap().contains("fallback"),
            "{out}"
        );
        let kept = db.get_desk_event("a", &approval.id).unwrap().unwrap();
        assert!(kept.resolved_at.is_none());
        assert_eq!(
            crate::coordination::desk_inbox::overflow_route(&kept),
            Some("delegate")
        );
    }

    #[tokio::test]
    async fn desk_guide_lists_topics_and_returns_one_section() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = desk(dir.path(), "a");
        let out = DeskGuideTool.execute(&ctx, json!({})).await.unwrap();
        assert_eq!(
            out.value["data"]["topics"],
            json!([
                "loop",
                "threads",
                "drafting",
                "orchestration",
                "parallelism",
                "learning"
            ])
        );
        let out = DeskGuideTool
            .execute(&ctx, json!({"topic": "Threads"}))
            .await
            .unwrap();
        let guide = out.value["data"]["guide"].as_str().unwrap();
        assert!(guide.starts_with("## threads"), "{guide}");
        assert!(!guide.contains("## drafting"), "{guide}");
        let err = DeskGuideTool
            .execute(&ctx, json!({"topic": "bogus"}))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("loop, threads"), "{err}");
    }

    #[tokio::test]
    async fn parallelism_and_slot_usage_on_the_desk() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _) = setup(dir.path());
        let ctx = desk(dir.path(), "a");
        let out = DeskParallelismTool
            .execute(&ctx, json!({"max_parallel": 1}))
            .await
            .unwrap();
        assert_eq!(out.value["data"]["max_parallel"], 1);
        assert_eq!(out.value["data"]["source"], "manual");
        assert_eq!(out.value["data"]["slots"], "0/1");
        assert!(
            DeskParallelismTool
                .execute(&ctx, json!({"max_parallel": 1, "auto": true}))
                .await
                .is_err()
        );

        db.with_connection(|conn| {
            conn.execute(
                "INSERT INTO sessions (id, workspace_key, workspace, status, created_at, updated_at, agent_id, kind, managed_by)
                 VALUES ('busy', 'wk', '/tmp/wk', 'running', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', 'a', 'conversation', 'agent')",
                [],
            )
        })
        .unwrap();
        let out = DeskParallelismTool.execute(&ctx, json!({})).await.unwrap();
        assert_eq!(out.value["data"]["slots"], "1/1");
        let state = crate::progress::desk_state_render(&db, "a");
        assert!(state.is_empty() || state.contains("slots: 1/1"), "{state}");

        let out = DeskParallelismTool
            .execute(&ctx, json!({"auto": true}))
            .await
            .unwrap();
        assert_eq!(out.value["data"]["source"], "auto");
        assert!(out.value["data"]["max_parallel"].as_u64().unwrap() >= 2);
        let state = crate::progress::desk_state_render(&db, "a");
        assert!(state.contains("slots: 1/"), "{state}");
    }

    #[tokio::test]
    async fn progress_report_lands_on_the_board_and_never_wakes_the_desk() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _) = setup(dir.path());
        db.import_session(
            "work-1",
            "wk",
            &crate::harness::HarnessState::blank("/tmp", None),
            &Default::default(),
        )
        .unwrap();
        db.set_session_managed_by("work-1", "agent").unwrap();
        let ctx = ToolContext::new(dir.path())
            .unwrap()
            .with_durable_session_id("work-1")
            .with_store_path(dir.path().join("snippet.db"));
        for _ in 0..3 {
            db.record_session_tool_round("work-1", None, &chrono::Utc::now().to_rfc3339())
                .unwrap();
        }
        let desk_id = crate::coordination::SNIPPET_AGENT_ID;
        for summary in ["parser done", "tests pass"] {
            let out = ProgressReportTool
                .execute(&ctx, json!({"summary": summary, "wake": true}))
                .await
                .unwrap();
            assert_eq!(out.value["data"]["agent"], desk_id);
        }
        assert!(
            db.list_open_desk_events(desk_id, 10).unwrap().is_empty(),
            "a progress report is not a desk event"
        );
        let board: Vec<String> = db
            .read_board(desk_id, &Default::default(), 10)
            .unwrap()
            .into_iter()
            .filter(|row| row.kind == "progress")
            .map(|row| row.summary)
            .collect();
        assert_eq!(board, vec!["tests pass", "parser done"]);
        let (_, since) = db
            .record_session_tool_round("work-1", None, &chrono::Utc::now().to_rfc3339())
            .unwrap();
        assert_eq!(since, 1, "the report restarts the nudge count");
        assert!(
            ProgressReportTool
                .execute(&desk(dir.path(), "a"), json!({"summary": "x"}))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn plan_finding_is_owned_and_receipt_rolls_back_on_enqueue_failure() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _) = setup(dir.path());
        db.import_session(
            "finding",
            "wk",
            &crate::harness::HarnessState::blank("/tmp", None),
            &Default::default(),
        )
        .unwrap();
        let context = |session: &str| {
            ToolContext::new(dir.path())
                .unwrap()
                .with_durable_session_id(session)
                .with_store_path(dir.path().join("snippet.db"))
        };
        let ctx = context("finding");
        let args = json!({
            "summary": "The retry loses data",
            "finding": {"proof":"unverified","evidence":"One restart trace","open":"Reproduce before choosing a fix"},
            "to": "lead",
        });
        let report = ProgressReportTool;
        assert!(
            report.execute(&ctx, args.clone()).await.is_err(),
            "human-owned session"
        );
        db.set_session_managed_by("finding", "agent").unwrap();
        assert!(
            report.execute(&ctx, args.clone()).await.is_err(),
            "legacy implicit owner"
        );
        db.set_session_role("finding", "standard", Some("a"))
            .unwrap();
        assert!(
            report
                .execute(
                    &context("finding/lanes/l1").with_lane_origin("finding", "l1"),
                    args.clone()
                )
                .await
                .is_err(),
            "a lane cannot use its parent's owning desk"
        );
        let mut invalid = args.clone();
        invalid["finding"]["open"] = json!("");
        assert!(
            report.execute(&ctx, invalid).await.is_err(),
            "say what remains open"
        );
        db.with_connection(|c| {
            c.execute_batch(
            "CREATE TRIGGER fail_finding BEFORE INSERT ON desk_inbox WHEN NEW.kind='plan_finding'
             BEGIN SELECT RAISE(ABORT,'injected wake write failure'); END;"
        )
        })
        .unwrap();
        assert!(report.execute(&ctx, args.clone()).await.is_err());
        assert!(
            db.read_board("a", &Default::default(), 5)
                .unwrap()
                .is_empty()
        );
        db.with_connection(|c| c.execute_batch("DROP TRIGGER fail_finding"))
            .unwrap();
        let first = report.execute(&ctx, args.clone()).await.unwrap();
        let now = now_rfc3339();
        assert_eq!(first.value["data"]["agent"], "a");
        let pending = db.list_open_desk_events("a", 10).unwrap();
        assert_eq!(pending.len(), 1);
        assert!(pending[0].reply_thread.is_none(), "do not invent an origin");
        assert!(
            db.list_open_desk_events(crate::lead::SESSION_ID, 10)
                .unwrap()
                .is_empty()
        );
        db.ack_desk_events("a", &[pending[0].id.clone()], &now)
            .unwrap();
        assert_eq!(report.execute(&ctx, args).await.unwrap().value, first.value);
        assert!(db.list_open_desk_events("a", 10).unwrap().is_empty());
        assert_eq!(db.read_board("a", &Default::default(), 5).unwrap().len(), 1);
    }
}
