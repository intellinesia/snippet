use std::collections::{BTreeMap, HashMap};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;

use crate::llm::NativeToolDefinition;

// Re-export so `crate::tools::coding_tools` resolves (the tool registry is defined
// in `builtins`); lanes.rs imports it via this path.
pub use crate::builtins::coding_tools;

/// A machine-actionable tool failure. `message` remains the human-readable
/// text; the surrounding fields are stable enough for a caller to correct and
/// retry without probing schemas or parsing prose.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ActionableError {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_next_actions: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

impl ActionableError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            field: None,
            retryable: false,
            allowed_next_actions: Vec::new(),
            correlation_id: None,
            details: None,
        }
    }

    pub fn field(mut self, field: impl Into<String>) -> Self {
        self.field = Some(field.into());
        self
    }

    pub fn retryable(mut self, retryable: bool) -> Self {
        self.retryable = retryable;
        self
    }

    pub fn allowed_next_actions(mut self, actions: Vec<Value>) -> Self {
        self.allowed_next_actions = actions;
        self
    }

    pub fn correlation_id(mut self, correlation_id: impl Into<String>) -> Self {
        self.correlation_id = Some(correlation_id.into());
        self
    }

    pub fn details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }

    pub fn error_json(&self) -> Value {
        serde_json::to_value(self).unwrap_or_else(|_| {
            json!({"code":"tool_execution_error","message":self.message,"retryable":self.retryable})
        })
    }

    pub fn into_result(self) -> ToolResult {
        ToolResult::actionable_error(self)
    }
}

impl std::fmt::Display for ActionableError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ActionableError {}

#[derive(Debug, Error)]
pub enum ToolError {
    #[error("{0}")]
    Actionable(Box<ActionableError>),
    #[error("{0}")]
    Message(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("unknown tool `{0}`")]
    UnknownTool(String),
    #[error("tool `{tool}` expected JSON object arguments")]
    InvalidArguments { tool: String },
    #[error("path `{path}` escapes workspace root `{root}`")]
    PathEscapesWorkspace { path: String, root: String },
    /// The harness declined the call to steer the agent; `user_message` is the copy clients show.
    #[error("{message}")]
    PolicyRejected {
        message: String,
        user_message: String,
    },
    /// A model request that failed, tagged with whether a retry could plausibly
    /// help. Fatal (`retryable: false`) covers auth/permission/not-found/bad-
    /// request — retrying those just floods the screen and never succeeds.
    #[error("{message}")]
    ModelRequest {
        message: String,
        retryable: bool,
        status: Option<u16>,
        code: Option<String>,
    },
}

impl ToolError {
    pub fn msg(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }

    pub fn actionable(error: ActionableError) -> Self {
        Self::Actionable(Box::new(error))
    }

    /// The canonical wire envelope for this failure. Generic errors keep the
    /// legacy shape; actionable errors retain their machine-readable fields.
    pub fn error_value(&self) -> Value {
        if let Self::Actionable(error) = self {
            return json!({
                "schema_version": 1,
                "status": "error",
                "error": error.error_json(),
            });
        }
        if let Self::PolicyRejected {
            message,
            user_message,
        } = self
        {
            return json!({
                "schema_version": 1,
                "status": "error",
                "error": {
                    "code": "policy_rejected",
                    "message": message,
                    "user_message": user_message,
                }
            });
        }
        json!({
            "schema_version": 1,
            "status": "error",
            "error": {
                "code": "tool_execution_error",
                "message": self.to_string(),
            }
        })
    }

    pub fn policy(message: impl Into<String>, user_message: impl Into<String>) -> Self {
        Self::PolicyRejected {
            message: message.into(),
            user_message: user_message.into(),
        }
    }

    pub fn model_request(message: impl Into<String>, retryable: bool) -> Self {
        Self::ModelRequest {
            message: message.into(),
            retryable,
            status: None,
            code: None,
        }
    }

    pub fn model_http(
        status: u16,
        code: Option<String>,
        message: impl Into<String>,
        retryable: bool,
    ) -> Self {
        Self::ModelRequest {
            message: message.into(),
            retryable,
            status: Some(status),
            code,
        }
    }

    /// HTTP status / provider error code when this is a `ModelRequest` that saw
    /// a provider response; `None` for other variants and transport failures.
    pub fn http_status(&self) -> Option<u16> {
        match self {
            Self::ModelRequest { status, .. } => *status,
            _ => None,
        }
    }

    pub fn provider_code(&self) -> Option<&str> {
        match self {
            Self::ModelRequest { code, .. } => code.as_deref(),
            _ => None,
        }
    }

    /// Whether the harness should attempt recovery after this error. Non-model
    /// errors default to retryable (treated as transient until proven otherwise).
    pub fn retryable(&self) -> bool {
        match self {
            Self::ModelRequest { retryable, .. } => *retryable,
            Self::Actionable(error) => error.retryable,
            _ => true,
        }
    }
}

/// Stable content fingerprint for the staleness guard (DefaultHasher over bytes).
fn content_hash(bytes: &[u8]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut hasher);
    hasher.finish()
}

#[derive(Clone)]
pub struct ToolContext {
    workspace_root: PathBuf,
    owner: String,
    /// Whole-file content hashes this context last saw per path — recorded on read
    /// and after its own writes. A write is rejected when the file on disk no
    /// longer matches the recorded hash, catching any change since (including
    /// external edits, another lane, or a concurrent process). Optimistic
    /// concurrency; replaces the former lock registry.
    seen: Arc<Mutex<HashMap<PathBuf, u64>>>,
    lead: bool,
    /// Durable session identity (state path relative to the workspaces root).
    /// Set for daemon-managed sessions; lets `report_mission_task` verify the
    /// caller actually owns the task it is reporting on.
    durable_session_id: Option<String>,
    /// Same store the daemon dispatcher uses. Set for Lead so tools
    /// do not recompute the root from HOME independently.
    lead_root: Option<PathBuf>,
    /// Absolute path to the SQLite store (`~/.snippet/snippet.db`). Set for every
    /// daemon-managed session so coordination tools reach the same database the
    /// daemon writes.
    store_path: Option<PathBuf>,
    /// The directory agent id this session runs as (specialized sessions only),
    /// so board writes and direct messages are attributed to the agent.
    agent_id: Option<String>,
    /// For a lane: the session that delegated it and the lane's id, so its
    /// messages are answerable and replies find their way back into the lane.
    lane_origin: Option<(String, String)>,
    /// A writing lane's declared paths; `change_files` outside them is refused.
    write_scope: Vec<PathBuf>,
    /// Fencing token of the task lease this lane was started under.
    lease_token: Option<u64>,
    /// The shell's working directory, carried across `bash` calls. Relative
    /// paths in the file tools resolve against it too, so there is one "here".
    current_dir: Arc<Mutex<PathBuf>>,
}

impl ToolContext {
    pub fn new(workspace_root: impl Into<PathBuf>) -> Result<Self, ToolError> {
        Self::with_owner(workspace_root, "main")
    }

    pub fn lead(workspace_root: impl Into<PathBuf>) -> Result<Self, ToolError> {
        let root = workspace_root.into();
        let mut context = Self::with_owner(root.clone(), "lead")?;
        context.lead = true;
        context.lead_root = Some(root);
        Ok(context)
    }

    /// Build a context with an `owner` label (e.g. "main" or a lane id). Each
    /// context tracks its own seen-hashes; staleness is detected against the file
    /// on disk, so lanes need not share any state.
    pub fn with_owner(
        workspace_root: impl Into<PathBuf>,
        owner: impl Into<String>,
    ) -> Result<Self, ToolError> {
        let root = workspace_root.into();
        let root = if root.exists() {
            root.canonicalize()?
        } else {
            root
        };
        Ok(Self {
            current_dir: Arc::new(Mutex::new(root.clone())),
            workspace_root: root,
            owner: owner.into(),
            seen: Arc::new(Mutex::new(HashMap::new())),
            lead: false,
            durable_session_id: None,
            lead_root: None,
            store_path: None,
            agent_id: None,
            lane_origin: None,
            write_scope: Vec::new(),
            lease_token: None,
        })
    }

    pub fn workspace_root(&self) -> &Path {
        &self.workspace_root
    }

    /// Where the next `bash` call starts and relative file paths resolve.
    pub fn current_dir(&self) -> PathBuf {
        let mut dir = self.current_dir.lock().unwrap_or_else(|e| e.into_inner());
        if !dir.is_dir() && self.workspace_root.is_dir() {
            *dir = self.workspace_root.clone();
        }
        dir.clone()
    }

    pub fn set_current_dir(&self, dir: PathBuf) {
        if dir.is_dir() {
            *self.current_dir.lock().unwrap_or_else(|e| e.into_inner()) = dir;
        }
    }

    pub fn owner(&self) -> &str {
        &self.owner
    }

    pub fn is_lead(&self) -> bool {
        self.lead
    }

    /// Bind this context to a durable daemon-managed session id. Called by the
    /// serve layer when starting/resuming managed sessions.
    pub fn with_durable_session_id(mut self, id: impl Into<String>) -> Self {
        self.durable_session_id = Some(id.into());
        self
    }

    /// Bind a durable id that may be absent, so a caller wiring several kinds of
    /// session can apply it uniformly rather than branching on `Option` itself.
    pub fn with_durable_session_id_opt(mut self, id: Option<String>) -> Self {
        self.durable_session_id = id;
        self
    }

    pub fn durable_session_id(&self) -> Option<&str> {
        self.durable_session_id.as_deref()
    }

    pub fn lead_root(&self) -> Option<PathBuf> {
        self.lead_root.clone()
    }

    /// Bind the Lead root used to locate agent homes.
    pub fn with_lead_root(mut self, root: impl Into<PathBuf>) -> Self {
        self.lead_root = Some(root.into());
        self
    }

    /// Bind the store path for this session's tools.
    pub fn with_store_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.store_path = Some(path.into());
        self
    }

    pub fn store_path(&self) -> Option<PathBuf> {
        self.store_path.clone()
    }

    pub fn store(&self) -> Result<crate::store::Store, crate::store::StoreError> {
        let path = self
            .store_path
            .clone()
            .unwrap_or_else(crate::store::default_db_path);
        crate::store::Store::open_cached(path)
    }

    /// Bind the directory agent id this session runs as.
    pub fn with_agent_id(mut self, id: impl Into<String>) -> Self {
        self.agent_id = Some(id.into());
        self
    }

    /// Bind an optional agent id, so a caller wiring several kinds of session
    /// applies it uniformly instead of branching on `Option` itself.
    pub fn with_agent_id_opt(mut self, id: Option<String>) -> Self {
        self.agent_id = id;
        self
    }

    pub fn agent_id(&self) -> Option<&str> {
        self.agent_id.as_deref()
    }

    pub fn with_lane_origin(
        mut self,
        session_id: impl Into<String>,
        lane_id: impl Into<String>,
    ) -> Self {
        self.lane_origin = Some((session_id.into(), lane_id.into()));
        self
    }

    pub fn with_write_scope(mut self, paths: Vec<PathBuf>) -> Self {
        self.write_scope = paths;
        self
    }

    pub fn write_scope(&self) -> &[PathBuf] {
        &self.write_scope
    }

    pub fn with_lease_token(mut self, token: Option<u64>) -> Self {
        self.lease_token = token;
        self
    }

    pub fn lease_token(&self) -> Option<u64> {
        self.lease_token
    }

    pub fn lane_origin(&self) -> Option<(&str, &str)> {
        self.lane_origin
            .as_ref()
            .map(|(session, lane)| (session.as_str(), lane.as_str()))
    }

    /// Record that this context has seen `path`'s current on-disk contents (read).
    pub fn mark_read(&self, path: &Path) {
        self.remember(path);
    }

    /// Whether `path` is tracked in `seen` and matches its current bytes on disk.
    pub fn is_file_unchanged(&self, path: &Path) -> bool {
        let stored = self.seen.lock().unwrap().get(path).copied();
        if let Some(stored) = stored
            && let Ok(current) = std::fs::read(path)
        {
            return content_hash(&current) == stored;
        }
        false
    }

    /// Record that this context just wrote `path`, so its own follow-up writes
    /// aren't flagged stale.
    pub fn record_change(&self, path: &Path) {
        self.remember(path);
    }

    fn remember(&self, path: &Path) {
        if let Ok(bytes) = std::fs::read(path) {
            self.seen
                .lock()
                .unwrap()
                .insert(path.to_path_buf(), content_hash(&bytes));
        }
    }

    pub fn resolve_workspace_path(&self, raw: &str) -> Result<PathBuf, ToolError> {
        // No workspace jail: the working directory is just the base for relative
        // paths. Absolute paths and `~` resolve as given, so the agent can read or
        // edit any file you point it at (bash already has full access anyway).
        Ok(normalize_workspace_path(&self.current_dir(), raw))
    }
}

fn normalize_workspace_path(root: &Path, raw: &str) -> PathBuf {
    // Expand a leading `~` to the home directory (so `~/code/wacht` works).
    let expanded = if raw == "~" || raw.starts_with("~/") {
        match std::env::var_os("HOME") {
            Some(home) => format!("{}{}", home.to_string_lossy(), &raw[1..]),
            None => raw.to_string(),
        }
    } else {
        raw.to_string()
    };
    let candidate = Path::new(&expanded);
    let joined = if candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        root.join(candidate)
    };
    let mut normalized = PathBuf::new();
    for component in joined.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

#[derive(Debug, Clone)]
pub struct ToolResult {
    pub value: Value,
}

impl ToolResult {
    pub fn success(value: Value) -> Self {
        Self {
            value: json!({
                "schema_version": 1,
                "status": "success",
                "data": value,
            }),
        }
    }

    pub fn error(message: impl Into<String>) -> Self {
        Self {
            value: json!({
                "schema_version": 1,
                "status": "error",
                "error": {
                    "code": "tool_execution_error",
                    "message": message.into(),
                },
            }),
        }
    }

    pub fn actionable_error(error: ActionableError) -> Self {
        Self {
            value: json!({
                "schema_version": 1,
                "status": "error",
                "error": error.error_json(),
            }),
        }
    }
}

#[async_trait]
pub trait Tool: Send + Sync {
    fn definition(&self) -> NativeToolDefinition;
    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError>;
}

#[derive(Default)]
pub struct ToolRegistry {
    tools: BTreeMap<String, Box<dyn Tool>>,
    custom_dir: Option<PathBuf>,
}

impl ToolRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert<T>(&mut self, tool: T)
    where
        T: Tool + 'static,
    {
        let name = tool.definition().name;
        self.tools.insert(name, Box::new(tool));
    }

    pub fn with_custom_dir(mut self, dir: Option<PathBuf>) -> Self {
        self.custom_dir = dir;
        self
    }

    pub fn custom_dir(&self) -> Option<&Path> {
        self.custom_dir
            .as_deref()
            .filter(|_| self.tools.contains_key("bash"))
    }

    fn custom_tools(&self) -> Vec<crate::agent_tools::CustomTool> {
        self.custom_dir()
            .map(crate::agent_tools::load)
            .unwrap_or_default()
            .into_iter()
            .filter(|tool| !self.tools.contains_key(&tool.name))
            .collect()
    }

    pub fn definitions(&self) -> Vec<NativeToolDefinition> {
        let mut defs: Vec<NativeToolDefinition> =
            self.tools.values().map(|tool| tool.definition()).collect();
        defs.extend(self.custom_definitions());
        defs
    }

    pub fn custom_definitions(&self) -> Vec<NativeToolDefinition> {
        self.custom_tools()
            .iter()
            .map(crate::agent_tools::definition)
            .collect()
    }

    pub fn definition_for(&self, name: &str) -> Option<NativeToolDefinition> {
        if let Some(tool) = self.tools.get(name) {
            return Some(tool.definition());
        }
        self.custom_tools()
            .into_iter()
            .find(|t| t.name == name)
            .map(|t| crate::agent_tools::definition(&t))
    }

    pub fn is_custom(&self, name: &str) -> bool {
        !self.tools.contains_key(name) && self.custom_tools().iter().any(|t| t.name == name)
    }

    /// Remove a tool by name (used to derive scoped registries, e.g. read-only
    /// investigation lanes).
    pub fn remove(&mut self, name: &str) {
        self.tools.remove(name);
    }

    pub fn contains(&self, name: &str) -> bool {
        self.tools.contains_key(name) || self.is_custom(name)
    }

    pub async fn execute(
        &self,
        ctx: &ToolContext,
        name: &str,
        arguments: Value,
    ) -> Result<ToolResult, ToolError> {
        note_session_activity(ctx);
        let gate = crate::ownership::gate(ctx, name, &arguments);
        if let crate::ownership::Gate::Refuse(reason) = &gate {
            return Err(ToolError::msg(reason.clone()));
        }
        let tool = match self.tools.get(name) {
            Some(tool) => tool,
            None => return self.execute_custom(ctx, name, arguments).await,
        };
        let label = crate::progress::call_label(&arguments);
        let mut result = if let Some((store, agent, id)) = crate::review_limits::active(ctx)? {
            crate::review_limits::reserve(&store, agent, id, name, &arguments)
                .map_err(ToolError::msg)?;
            let mut out = crate::review_limits::REVIEW
                .scope(id, tool.execute(ctx, arguments))
                .await?;
            if let Some(map) = out.value.as_object_mut() {
                map.insert("source".into(), Value::from("self_review"));
            }
            out
        } else {
            tool.execute(ctx, arguments).await?
        };
        if let (crate::ownership::Gate::Warn(note), Some(map)) =
            (&gate, result.value.as_object_mut())
        {
            map.insert("ownership_warning".into(), Value::String(note.clone()));
        }
        result.value = bound_tool_output(ctx, name, result.value);
        if let (Some(note), Some(map)) = (
            crate::progress::note_tool_call(ctx, name, label),
            result.value.as_object_mut(),
        ) {
            map.insert("harness_note".into(), Value::String(note));
        }
        Ok(result)
    }

    async fn execute_custom(
        &self,
        ctx: &ToolContext,
        name: &str,
        arguments: Value,
    ) -> Result<ToolResult, ToolError> {
        let dir = self
            .custom_dir()
            .ok_or_else(|| ToolError::UnknownTool(name.to_string()))?;
        let call = crate::agent_tools::prepare(dir, name, &arguments)
            .ok_or_else(|| ToolError::UnknownTool(name.to_string()))?
            .map_err(|e| ToolError::msg(format!("{name}: {e}")))?;
        if call.needs_first_approval {
            return Err(ToolError::msg(format!(
                "custom tool `{name}` is new and hasn't been approved by the user yet"
            )));
        }
        let bash = self
            .tools
            .get("bash")
            .ok_or_else(|| ToolError::UnknownTool(name.to_string()))?;
        let mut result = bash
            .execute(ctx, crate::agent_tools::bash_arguments(&call))
            .await?;
        if let Some(data) = result.value.get_mut("data").and_then(Value::as_object_mut) {
            data.insert("custom_tool".into(), Value::String(name.to_string()));
        }
        Ok(result)
    }
}

/// Tool activity in a worker session (or its lane) is progress on the task it
/// reports for. Written at most every 30 seconds per session.
fn note_session_activity(ctx: &ToolContext) {
    static LAST: std::sync::LazyLock<Mutex<HashMap<String, std::time::Instant>>> =
        std::sync::LazyLock::new(Default::default);
    if ctx.is_lead() {
        return;
    }
    let Some(session) = ctx
        .durable_session_id()
        .or(ctx.lane_origin().map(|(s, _)| s))
    else {
        return;
    };
    let Some(path) = ctx.store_path() else { return };
    {
        let mut last = LAST.lock().unwrap_or_else(|e| e.into_inner());
        if last
            .get(session)
            .is_some_and(|at| at.elapsed() < std::time::Duration::from_secs(30))
        {
            return;
        }
        last.insert(session.to_string(), std::time::Instant::now());
    }
    if let Ok(store) = crate::store::Store::open_cached(path) {
        let _ = store.touch_session_progress(session, &chrono::Utc::now().to_rfc3339());
    }
}

/// Inline ceiling before a tool result is spilled to an immutable output object
/// the agent pages with `read_output`. Ported from wacht's `apply_output_postprocess`.
const MAX_INLINE_OUTPUT_CHARS: usize = 96_000;

/// Keep tool output bounded: when a result renders larger than the inline
/// ceiling, write the full payload as an output handle under
/// `<workspace>/.snippet/scratch/output/` and return a small preview envelope
/// pointing at it. `bash` truncates and saves its own output and `view_image`
/// carries an image, so they're exempt.
fn bound_tool_output(ctx: &ToolContext, name: &str, value: Value) -> Value {
    if matches!(name, "view_image" | "canvas_thumbnail" | "bash") {
        return value;
    }
    let rendered = serde_json::to_string_pretty(&value).unwrap_or_default();
    let char_count = rendered.chars().count();
    if char_count <= MAX_INLINE_OUTPUT_CHARS {
        return value;
    }

    let preview: String = rendered.chars().take(4000).collect();
    let stats = json!({ "char_count": char_count, "size_bytes": rendered.len() });

    let readers = crate::output_handles::stored_readers(ctx);
    let write = crate::output_handles::store_bytes_output(
        ctx.workspace_root(),
        readers,
        "tool_output",
        "payload",
        rendered.as_bytes(),
        json!({ "tool": name }),
    );
    match write {
        Ok(saved) => {
            let rel = saved.relative_path.clone();
            let preview_bytes = preview.len() as u64;
            let preview_meta = json!({
                "payload": {
                    "truncated": true,
                    "ranges": [{ "offset": 0, "byte_length": preview_bytes }],
                    "resume_offset": preview_bytes,
                },
                "next_offset": preview_bytes,
            });
            json!({
                "truncated": true,
                "data_omitted": true,
                "preview": preview,
                "saved_output_path": rel,
                "output_handle": saved.summary(Some(preview_meta)),
                "output_save": {
                    "status": "saved",
                    "expires_at": saved.meta.expires_at,
                    "write_complete": true,
                },
                "original_stats": stats,
                "hint": format!(
                    "Output exceeded the inline limit; the full immutable result was saved to `{rel}` as output handle `{}` until `{}`. Use `read_output` with stream `payload`, `offset` and `max_bytes` to page exact byte ranges without rerunning, or read `{rel}` directly.\
                     ",
                    saved.meta.id, saved.meta.expires_at
                ),
            })
        }
        // If the object write fails, fall back to an inline preview and say plainly
        // that no saved output exists rather than advertising a missing file.
        Err(error) => json!({
            "truncated": true,
            "data_omitted": true,
            "preview": preview,
            "output_save": {
                "status": "failed",
                "write_complete": false,
                "error": error.to_string(),
            },
            "original_stats": stats,
            "hint": format!(
                "Output exceeded the inline limit, but saving the full result failed: {error}. No saved output path or output handle is available; rerun with a narrower command or read a smaller slice."
            ),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value_with_rendered_chars(target: usize) -> (Value, String) {
        let unicode = "é🙂";
        let empty = json!({ "payload": "" });
        let overhead = serde_json::to_string_pretty(&empty)
            .expect("render empty payload")
            .chars()
            .count();
        let filler_len = target - overhead - unicode.chars().count();
        let payload = format!("{}{}", unicode, "x".repeat(filler_len));
        let value = json!({ "payload": payload });
        let rendered = serde_json::to_string_pretty(&value).expect("render payload");
        assert_eq!(rendered.chars().count(), target);
        (value, rendered)
    }

    #[test]
    fn actionable_error_envelope_preserves_machine_fields() {
        let error = ActionableError::new("task_stale_revision", "ledger is at version 2, not 1")
            .field("expected_version")
            .retryable(false)
            .allowed_next_actions(vec![
                json!({"tool":"task.ledger","arguments":{"task_id":"t1"},"reason":"read current"}),
            ])
            .correlation_id("err-test")
            .details(json!({"expected":1,"actual":2}));
        let wire = ToolError::actionable(error).error_value();
        assert_eq!(wire["status"], "error");
        assert_eq!(wire["error"]["code"], "task_stale_revision");
        assert_eq!(wire["error"]["field"], "expected_version");
        assert_eq!(wire["error"]["retryable"], false);
        assert_eq!(wire["error"]["correlation_id"], "err-test");
        assert_eq!(wire["error"]["details"]["actual"], 2);
        assert_eq!(
            wire["error"]["allowed_next_actions"][0]["tool"],
            "task.ledger"
        );
        assert!(
            wire["error"]["message"]
                .as_str()
                .unwrap()
                .contains("version 2")
        );
    }

    #[test]
    fn inline_boundary_stays_inline_and_over_spills_to_an_output_handle() {
        let dir = tempfile::tempdir().expect("temporary workspace");
        let ctx = ToolContext::new(dir.path()).expect("tool context");

        let (inline_value, inline_rendered) = value_with_rendered_chars(MAX_INLINE_OUTPUT_CHARS);
        assert_eq!(inline_rendered.chars().count(), 96_000);
        assert!(inline_rendered.contains("é🙂"));
        let inline_output = bound_tool_output(&ctx, "read.sessions", inline_value.clone());
        assert_eq!(inline_output, inline_value);

        let (spilled_value, spilled_rendered) =
            value_with_rendered_chars(MAX_INLINE_OUTPUT_CHARS + 1);
        let spilled_output = bound_tool_output(&ctx, "read.sessions", spilled_value.clone());
        assert_eq!(spilled_output["truncated"], Value::Bool(true));
        assert_eq!(
            spilled_output["original_stats"]["char_count"],
            Value::from(MAX_INLINE_OUTPUT_CHARS + 1)
        );
        let saved_rel = spilled_output["saved_output_path"]
            .as_str()
            .expect("spilled output path");
        let saved = std::fs::read_to_string(dir.path().join(saved_rel)).expect("saved output");
        assert_eq!(saved, spilled_rendered);
        let recovered: Value = serde_json::from_str(&saved).expect("recover saved output");
        assert_eq!(recovered, spilled_value);
        assert_eq!(spilled_output["output_save"]["status"], "saved");
        let handle = spilled_output["output_handle"]["id"]
            .as_str()
            .expect("output handle id");
        assert!(handle.starts_with("out_"));
        let preview_len = spilled_output["output_handle"]["preview"]["next_offset"]
            .as_u64()
            .expect("preview next offset");
        assert!(preview_len >= 4000);
        let read = crate::output_handles::read_range(
            &ctx,
            handle,
            Some("payload"),
            preview_len,
            128,
        )
        .expect("range read spilled payload");
        let expected =
            &spilled_rendered.as_bytes()[preview_len as usize..preview_len as usize + 128];
        assert_eq!(read.bytes, expected);
    }

    #[test]
    fn oversized_output_write_failure_is_honest() {
        let dir = tempfile::tempdir().expect("temporary workspace");
        let ctx = ToolContext::new(dir.path()).expect("tool context");
        let scratch = dir.path().join(".snippet").join("scratch");
        std::fs::create_dir_all(&scratch).expect("scratch directory");
        std::fs::write(scratch.join("output"), b"blocked").expect("block output root");

        let mut value = json!({"items": []});
        value["items"] = json!(vec!["x".repeat(2048); 60]);
        let bounded = bound_tool_output(&ctx, "web_search", value);
        assert_eq!(bounded["truncated"], true);
        assert!(bounded.get("saved_output_path").is_none(), "{bounded}");
        assert!(bounded.get("output_handle").is_none(), "{bounded}");
        assert_eq!(bounded["output_save"]["status"], "failed");
        assert_eq!(bounded["output_save"]["write_complete"], false);
        let hint = bounded["hint"].as_str().expect("failure hint");
        assert!(hint.contains("saving the full result failed"), "{hint}");
    }
}
