use super::*;

use std::collections::{HashMap, HashSet};
use std::process::Stdio;

use axum::extract::{Path as AxPath, Request, State as AxState};
use axum::http::StatusCode;
use axum::response::sse::{KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::oneshot;

use crate::config::InferenceProfileConfig;
use crate::llm::{ModelOutput, StreamBuffer, StreamHandle};

const MCP_SERVER: &str = "snippet";
const MCP_PREFIX: &str = "mcp__snippet__";
const QUIET_TOOLS: [&str; 2] = ["update_plan", "ask_user"];
const COMMAND_MARK: &str = "\u{1}command\u{1}";

#[derive(Clone, Copy, PartialEq, Eq)]
enum CliCompaction {
    Idle,
    Saving,
    Compacting,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CliKind {
    ClaudeCode,
    Antigravity,
    Devin,
}

impl CliKind {
    fn memory_save_after(self) -> std::time::Duration {
        let _ = self;
        std::time::Duration::from_secs(50 * 60)
    }

    fn of(provider: &str) -> Self {
        match provider {
            "antigravity" => Self::Antigravity,
            "devin" => Self::Devin,
            _ => Self::ClaudeCode,
        }
    }

    /// How long a tool call may hold its request open. Devin drops the request
    /// after 120s and sends the call again, which would run it twice.
    fn sync_wait(self) -> std::time::Duration {
        std::time::Duration::from_secs(match self {
            Self::Devin => 100,
            Self::ClaudeCode | Self::Antigravity => 200,
        })
    }

    fn is_acp(self) -> bool {
        matches!(self, Self::Devin | Self::Antigravity)
    }

    fn label(self) -> &'static str {
        match self {
            Self::ClaudeCode => "Claude Code",
            Self::Antigravity => "Antigravity",
            Self::Devin => "Devin",
        }
    }

    fn dir(self) -> &'static str {
        match self {
            Self::ClaudeCode => "claude-code",
            Self::Antigravity => "antigravity",
            Self::Devin => "devin",
        }
    }

    fn pooled_provider(self) -> Option<&'static str> {
        match self {
            Self::ClaudeCode => Some("claude-code"),
            Self::Devin => Some("devin"),
            Self::Antigravity => None,
        }
    }

    fn user_line(self, text: &str) -> Value {
        let message = json!({"role": "user", "content": text});
        match self {
            Self::ClaudeCode => json!({"type": "user", "message": message}),
            Self::Antigravity => json!({"event": "user", "message": message}),
            Self::Devin => json!({"type": "text", "text": text}),
        }
    }
}

struct CliSession {
    kind: CliKind,
    key: String,
    id: Option<String>,
    started: bool,
    synced: usize,
    tool_guide: String,
    forking: bool,
    mark: String,
    tokens: u64,
    compactions: u64,
    /// Which wording of the writing rules this conversation last got.
    rules: String,
}

impl CliSession {
    fn open(kind: CliKind, snippet_session: &str, reuse: bool) -> Self {
        let key = sanitize_key(snippet_session);
        let file = Self::sidecar(kind, &key);
        let raw = std::fs::read_to_string(&file).unwrap_or_default();
        let mut lines = raw.lines();
        let existing = lines
            .next()
            .map(|id| id.trim().to_string())
            .filter(|id| reuse && !id.is_empty());
        let synced = lines
            .next()
            .and_then(|n| n.trim().parse().ok())
            .unwrap_or(0);
        let (mut forking, mut mark, mut tokens, mut compactions) =
            (false, String::new(), 0u64, 0u64);
        let mut rules = String::new();
        for line in lines {
            let line = line.trim();
            if line == "fork" {
                forking = true;
            } else if let Some(v) = line.strip_prefix("m=") {
                mark = v.to_string();
            } else if let Some(v) = line.strip_prefix("t=") {
                tokens = v.parse().unwrap_or(0);
            } else if let Some(v) = line.strip_prefix("c=") {
                compactions = v.parse().unwrap_or(0);
            } else if let Some(v) = line.strip_prefix("r=") {
                rules = v.to_string();
            }
        }
        let fresh = |id: Option<String>| Self {
            kind,
            key: key.clone(),
            id,
            started: false,
            synced: 0,
            tool_guide: String::new(),
            forking: false,
            mark: String::new(),
            tokens: 0,
            compactions: 0,
            rules: String::new(),
        };
        let session = match (kind, existing) {
            (_, Some(id)) => Self {
                kind,
                key: key.clone(),
                id: Some(id),
                started: true,
                synced,
                tool_guide: String::new(),
                forking,
                mark,
                tokens,
                compactions,
                rules,
            },
            (CliKind::ClaudeCode, None) => fresh(Some(uuid::Uuid::new_v4().to_string())),
            (CliKind::Antigravity | CliKind::Devin, None) => fresh(None),
        };
        if !session.started {
            session.save();
        }
        session
    }

    fn sidecar(kind: CliKind, key: &str) -> PathBuf {
        let dir = crate::config::snippet_home()
            .join(kind.dir())
            .join("sessions");
        let _ = std::fs::create_dir_all(&dir);
        dir.join(key)
    }

    fn save(&self) {
        let file = Self::sidecar(self.kind, &self.key);
        match self.id.as_deref() {
            Some(id) => {
                let flag = if self.forking { "\nfork" } else { "" };
                let _ = std::fs::write(
                    file,
                    format!(
                        "{id}\n{}{flag}\nm={}\nt={}\nc={}\nr={}",
                        self.synced, self.mark, self.tokens, self.compactions, self.rules
                    ),
                );
            }
            None => {
                let _ = std::fs::remove_file(file);
            }
        }
    }

    fn adopt(&mut self, id: &str) {
        self.started = true;
        if self.id.as_deref() != Some(id) {
            self.id = Some(id.to_string());
            self.save();
        }
    }

    fn mark_synced(&mut self, messages: &[HarnessMessage], compactions: u64, tokens: u64) {
        let upto = messages.len();
        let mark = transcript_mark(messages, upto);
        if self.synced != upto
            || self.mark != mark
            || self.compactions != compactions
            || self.tokens != tokens
        {
            self.synced = upto;
            self.mark = mark;
            self.compactions = compactions;
            self.tokens = tokens;
            self.save();
        }
    }

    fn restart(&mut self) {
        self.id = match self.kind {
            CliKind::ClaudeCode => Some(uuid::Uuid::new_v4().to_string()),
            CliKind::Antigravity | CliKind::Devin => None,
        };
        self.started = false;
        self.forking = false;
        self.synced = 0;
        self.mark.clear();
        self.tokens = 0;
        self.compactions = 0;
        self.rules.clear();
        self.save();
    }

    /// The writing rules to send with the next message. An ACP runtime reads its rule files
    /// when a conversation opens and may summarise them away later, so they go again after
    /// a compaction and when a new build changed the wording.
    fn due_rules(&self, messages: &[HarnessMessage]) -> Option<String> {
        let rules = writing_rules(messages);
        (self.kind.is_acp()
            && self.synced > 0
            && !rules.is_empty()
            && self.rules != rules_mark(&rules))
        .then(|| {
            format!("How you write to the user. This replaces any earlier wording you remember.\n\n{rules}")
        })
    }

    fn forget_rules(&mut self) {
        self.rules.clear();
        self.save();
    }
}

/// The writing rules this seat's own prompt carries.
fn writing_rules(messages: &[HarnessMessage]) -> String {
    [
        crate::prompts::WRITING_LAYER.trim(),
        crate::prompts::TASK_WRITING_LAYER.trim(),
    ]
    .into_iter()
    .filter(|rules| {
        messages
            .iter()
            .any(|m| matches!(m, HarnessMessage::System { content } if content.contains(rules)))
    })
    .collect::<Vec<_>>()
    .join("\n\n")
}

/// Names a wording of the writing rules.
fn rules_mark(rules: &str) -> String {
    use sha2::{Digest, Sha256};
    let hash = format!("{:x}", Sha256::digest(rules));
    hash[..16].to_string()
}

const ACP_LOAD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(90);

#[derive(Debug)]
enum AcpOpenError {
    Transport(String),
    Unloadable(String),
    Fatal(String),
}

impl From<String> for AcpOpenError {
    fn from(e: String) -> Self {
        Self::Fatal(e)
    }
}

// Only pre-prompt transport failures are safe to replay on a fresh process.
fn startup_retry(error: &AcpOpenError, retries: usize) -> Option<std::time::Duration> {
    if !matches!(error, AcpOpenError::Transport(_)) {
        return None;
    }
    [300, 1200]
        .get(retries)
        .copied()
        .map(std::time::Duration::from_millis)
}

fn recover_unloadable(
    session: &mut CliSession,
    recovered: &mut bool,
    error: AcpOpenError,
) -> Result<String, String> {
    match error {
        AcpOpenError::Unloadable(reason) if !*recovered => {
            *recovered = true;
            session.restart();
            Ok(reason)
        }
        AcpOpenError::Transport(e) | AcpOpenError::Unloadable(e) | AcpOpenError::Fatal(e) => Err(e),
    }
}

fn transcript_mark(messages: &[HarnessMessage], upto: usize) -> String {
    use std::hash::{Hash, Hasher};
    if upto == 0 || upto > messages.len() {
        return String::new();
    }
    let mut h = std::collections::hash_map::DefaultHasher::new();
    upto.hash(&mut h);
    match &messages[upto - 1] {
        HarnessMessage::User { content, .. } => ("user", content.as_str()).hash(&mut h),
        HarnessMessage::Assistant {
            content,
            tool_calls,
        } => {
            ("assistant", content.as_str()).hash(&mut h);
            for call in tool_calls {
                call.name.hash(&mut h);
            }
        }
        HarnessMessage::ToolResult {
            tool_name,
            tool_call_id,
            ..
        } => ("tool", tool_name.as_str(), tool_call_id.as_str()).hash(&mut h),
        HarnessMessage::Summary { kind, content, .. } => {
            ("summary", kind.as_str(), content.as_str()).hash(&mut h)
        }
        HarnessMessage::System { .. } => "system".hash(&mut h),
    }
    format!("{:016x}", h.finish())
}

const HANDOFF_BUDGET: usize = 40_000;
/// Room for a whole Lead digest, whose updates are capped at 24 KB.
const DIGEST_CHARS: usize = 25_000;

fn clip_chars(text: &str, max: usize) -> String {
    let text = text.trim();
    if text.chars().count() > max {
        format!("{}…", text.chars().take(max).collect::<String>())
    } else {
        text.to_string()
    }
}

fn call_target(arguments: &Value) -> Option<String> {
    for key in [
        "file_path",
        "path",
        "command",
        "cmd",
        "query",
        "pattern",
        "url",
        "description",
        "title",
    ] {
        if let Some(v) = arguments
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            return Some(clip_chars(&v.replace('\n', " "), 100));
        }
    }
    None
}

fn touched_paths(arguments: &Value, out: &mut Vec<String>) {
    let mut push = |p: &str| {
        let p = p.trim();
        if !p.is_empty() && !out.iter().any(|x| x == p) {
            out.push(p.to_string());
        }
    };
    for key in ["file_path", "path", "new_path"] {
        if let Some(p) = arguments.get(key).and_then(Value::as_str) {
            push(p);
        }
    }
    for key in ["paths", "files", "changes"] {
        if let Some(list) = arguments.get(key).and_then(Value::as_array) {
            for item in list {
                match item {
                    Value::String(p) => push(p),
                    Value::Object(_) => {
                        for k in ["path", "file_path", "new_path"] {
                            if let Some(p) = item.get(k).and_then(Value::as_str) {
                                push(p);
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
}

fn writes_files(name: &str) -> bool {
    let n = name.to_ascii_lowercase();
    [
        "edit", "write", "change", "patch", "create", "delete", "move", "rename", "replace",
    ]
    .iter()
    .any(|w| n.contains(w))
}

struct Handoff {
    text: String,
    dropped: usize,
}

const DURABLE_SAVE: &str = "Memory (global, project or agent) takes what holds beyond this conversation: user preferences and rules, decisions and why, root causes, project facts and conventions. The conversation's own working state belongs in the summary, not in memory. An agent curates its own agent memory here and nowhere else. ";

#[test]
fn cli_catch_up_keeps_a_saved_digest_after_a_long_request() {
    let digest = format!("<status_digest count=\"1\">{}</status_digest>", "x".repeat(23_900));
    let messages = [HarnessMessage::user(format!("{}\n\n{digest}", "y".repeat(4_000)))];
    for fresh in [true, false] {
        assert!(handoff(&messages, fresh).unwrap().text.contains(&digest));
    }
}

fn handoff(messages: &[HarnessMessage], fresh: bool) -> Option<Handoff> {
    let mut entries: Vec<String> = Vec::new();
    let mut touched: Vec<String> = Vec::new();
    let mut summary: Option<String> = None;
    let last_user = messages
        .iter()
        .rposition(|m| matches!(m, HarnessMessage::User { .. }));
    for (at, m) in messages.iter().enumerate() {
        match m {
            HarnessMessage::User { content, .. } if !content.trim().is_empty() => {
                // A saved digest is already receipted. If the CLI died before reading
                // it, this catch-up is its only showing, so don't clip it away.
                let digest = (!fresh || Some(at) == last_user)
                    .then(|| content.rfind("\n\n<status_digest "))
                    .flatten()
                    .unwrap_or(content.len());
                let (request, digest) = content.split_at(digest);
                let mut entry = format!("user: {}", clip_chars(request, 2_000));
                if !digest.is_empty() {
                    entry.push_str("\n\n");
                    entry.push_str(&clip_chars(digest, DIGEST_CHARS));
                }
                entries.push(entry);
            }
            HarnessMessage::Assistant {
                content,
                tool_calls,
            } => {
                let mut line = format!("assistant: {}", clip_chars(content, 2_000));
                for call in tool_calls {
                    match call_target(&call.arguments) {
                        Some(t) => line.push_str(&format!("\n  · {} {t}", call.name)),
                        None => line.push_str(&format!("\n  · {}", call.name)),
                    }
                    if writes_files(&call.name) {
                        touched_paths(&call.arguments, &mut touched);
                    }
                }
                if !content.trim().is_empty() || !tool_calls.is_empty() {
                    entries.push(line);
                }
            }
            HarnessMessage::Summary { content, .. } if !content.trim().is_empty() => {
                summary = Some(clip_chars(content, 8_000));
            }
            _ => {}
        }
    }
    if entries.is_empty() && summary.is_none() {
        return None;
    }
    let mut used = 0;
    let mut keep = entries.len();
    while keep > 0 && used + entries[keep - 1].len() <= HANDOFF_BUDGET {
        used += entries[keep - 1].len();
        keep -= 1;
    }
    let dropped = keep;
    let dropped_requests: Vec<String> = messages
        .iter()
        .filter_map(|m| match m {
            HarnessMessage::User { content, .. } if !content.trim().is_empty() => {
                Some(content.as_str())
            }
            _ => None,
        })
        .take(
            entries[..keep]
                .iter()
                .filter(|e| e.starts_with("user: "))
                .count(),
        )
        .map(|c| clip_chars(&c.replace('\n', " "), 200))
        .collect();
    entries.drain(..keep);
    let mut out = String::from("<conversation_so_far>\n");
    out.push_str(if fresh {
        "This session's conversation so far, from before this runtime joined it. Treat it as your own history.\n"
    } else {
        "What happened in this session while another runtime was handling it, since your last turn. Treat it as your own history.\n"
    });
    if let Some(summary) = summary {
        out.push_str(&format!("\nSummary of earlier work:\n{summary}\n"));
    }
    if !dropped_requests.is_empty() {
        let skip = dropped_requests.len().saturating_sub(40);
        let earlier = if skip > 0 {
            format!("({skip} earlier requests not listed)\n")
        } else {
            String::new()
        };
        out.push_str(&format!(
            "\nEarlier requests, oldest first ({dropped} older messages are not shown in full; {}):\n{earlier}- {}\n",
            crate::history_archive::HISTORY_NOTE,
            dropped_requests[skip..].join("\n- ")
        ));
    }
    if !entries.is_empty() {
        out.push_str("\n");
        out.push_str(&entries.join("\n\n"));
        out.push('\n');
    }
    if !touched.is_empty() {
        let shown: Vec<&String> = touched.iter().take(40).collect();
        out.push_str(&format!(
            "\nFiles changed in that time{}:\n{}\n",
            if touched.len() > shown.len() {
                format!(" (first {})", shown.len())
            } else {
                String::new()
            },
            shown
                .iter()
                .map(|p| format!("- {p}"))
                .collect::<Vec<_>>()
                .join("\n")
        ));
    }
    out.push_str("</conversation_so_far>\n\n");
    Some(Handoff { text: out, dropped })
}

#[derive(Default)]
struct CliParse {
    tool_names: HashMap<String, String>,
    tool_hashes: HashMap<String, u64>,
    active_prompt_id: Option<u64>,
    devin_text: String,
    devin_tools: HashSet<String>,
    devin_window: u64,
    calls: Vec<crate::llm::TokenUsage>,
    claude_call: Option<crate::llm::TokenUsage>,
    served: ServedResults,
    envelope_marker: Option<PathBuf>,
    prev_prompt_tokens: u64,
    silent_compaction: bool,
    retry_pending: bool,
    retried: bool,
}

const SILENT_COMPACTION_FLOOR: u64 = 50_000;

impl CliParse {
    /// An ACP runtime compacts on its own; a context that shrinks below 60% of
    /// a large previous one means the injected state was summarised away.
    fn note_context_size(&mut self, current: u64) {
        if current == 0 {
            return;
        }
        let previous = self.prev_prompt_tokens;
        if previous > SILENT_COMPACTION_FLOOR
            && current.saturating_mul(10) < previous.saturating_mul(6)
        {
            self.silent_compaction = true;
        }
        self.prev_prompt_tokens = current;
    }

    /// The size to compare the next report with, in the unit this runtime reports.
    fn context_size(&self, kind: CliKind, state: &HarnessState) -> u64 {
        if kind.is_acp() {
            self.prev_prompt_tokens
        } else {
            state.last_prompt_tokens
        }
    }
}

pub struct CliAgentModel {
    profile: InferenceProfileConfig,
}

impl CliAgentModel {
    pub fn new(profile: InferenceProfileConfig) -> Self {
        Self { profile }
    }
}

#[async_trait::async_trait]
impl AgentModel for CliAgentModel {
    async fn generate(
        &mut self,
        _messages: &[HarnessMessage],
        _tools: &[NativeToolDefinition],
        _force_tool: bool,
        _sink: Option<StreamHandle>,
    ) -> Result<ModelOutput, ToolError> {
        Err(ToolError::msg(format!(
            "the {} profile runs through its CLI and can't serve a direct model call",
            self.profile.provider
        )))
    }

    fn supports_images(&self) -> bool {
        true
    }

    fn cli_agent_profile(&self) -> Option<InferenceProfileConfig> {
        Some(self.profile.clone())
    }
}

async fn run_probe(bin: &Path, args: &[&str]) -> Option<String> {
    let out = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        Command::new(bin)
            .args(args)
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .ok()?
    .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn claude_rate_limits_path() -> PathBuf {
    crate::config::snippet_home().join("claude-code/rate_limits.json")
}

pub fn claude_rate_limits() -> Option<crate::llm::RateLimitSnapshot> {
    serde_json::from_str(&std::fs::read_to_string(claude_rate_limits_path()).ok()?).ok()
}

pub async fn cli_agent_status(provider: &str) -> Value {
    let kind = CliKind::of(provider);
    let bin = match kind {
        CliKind::ClaudeCode => claude_binary(),
        CliKind::Antigravity => crate::antigravity::binary(),
        CliKind::Devin => crate::devin::binary(),
    };
    let Some(bin) = bin else {
        return json!({"provider": provider, "label": kind.label(), "installed": false, "signed_in": false});
    };
    let version = run_probe(&bin, &["--version"]).await.map(|v| {
        let mut parts = v.split_whitespace();
        match (parts.next(), parts.next()) {
            (Some("devin"), Some(ver)) => ver.to_string(),
            (Some(first), _) => first.to_string(),
            _ => String::new(),
        }
    });
    let (signed_in, account) = match kind {
        CliKind::ClaudeCode => {
            let status = run_probe(&bin, &["auth", "status"])
                .await
                .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
                .unwrap_or(Value::Null);
            (
                status
                    .get("loggedIn")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                status
                    .get("authMethod")
                    .and_then(Value::as_str)
                    .map(str::to_string),
            )
        }
        CliKind::Antigravity => (crate::antigravity::models().await.is_ok(), None),
        CliKind::Devin => crate::devin::auth_status().await,
    };
    json!({
        "provider": provider,
        "label": kind.label(),
        "installed": true,
        "path": bin.display().to_string(),
        "version": version,
        "signed_in": signed_in,
        "account": account,
    })
}

struct McpCall {
    name: String,
    arguments: Value,
    surface_name: Option<String>,
    uses_op: bool,
    inner: bool,
    reply: oneshot::Sender<Value>,
}

type InnerLog = std::sync::Arc<std::sync::Mutex<Vec<HarnessEvent>>>;

struct CliExec {
    calls: mpsc::UnboundedSender<McpCall>,
    log: InnerLog,
    workspace: PathBuf,
}

impl CliExec {
    fn dispatch_inner(&self, name: String, args: Value) -> crate::code_mode::runner::CallFuture {
        let calls = self.calls.clone();
        let log = self.log.clone();
        Box::pin(async move {
            let (reply, rx) = oneshot::channel();
            let sent = calls.send(McpCall {
                name: name.clone(),
                arguments: args,
                surface_name: None,
                uses_op: false,
                inner: true,
                reply,
            });
            let result = match sent {
                Ok(()) => rx
                    .await
                    .unwrap_or_else(|_| error_result("interrupted", "The call was interrupted.")),
                Err(_) => error_result("interrupted", "The session ended."),
            };
            if let Ok(mut log) = log.lock() {
                log.push(HarnessEvent::ToolResult {
                    tool_name: name,
                    result: result.clone(),
                });
            }
            result
        })
    }
}

#[async_trait::async_trait]
impl crate::code_mode::runner::InnerCalls for CliExec {
    async fn call(&mut self, name: &str, args: Value) -> Value {
        self.dispatch_inner(name.to_string(), args).await
    }

    fn call_concurrent(
        &self,
        name: &str,
        args: Value,
    ) -> Option<crate::code_mode::runner::CallFuture> {
        Some(self.dispatch_inner(name.to_string(), args))
    }

    fn workspace(&self) -> Option<PathBuf> {
        Some(self.workspace.clone())
    }
}

type SteerQueue = std::sync::Arc<std::sync::Mutex<Vec<String>>>;

const PROGRESS_NUDGE_TAG: &str = "progress_nudge";

fn is_system_nudge(text: &str) -> bool {
    text.trim_start()
        .strip_prefix('<')
        .is_some_and(|rest| rest.starts_with(PROGRESS_NUDGE_TAG))
}

const COMPACTION_PROGRESS_MIN_ROUNDS: u64 = 15;

fn progress_nudge(rounds: u64, since: u64) -> String {
    crate::envelope::Envelope::new(PROGRESS_NUDGE_TAG)
        .attr("rounds", rounds.to_string())
        .attr("since_report", since.to_string())
        .child(
            "note",
            format!(
                "{since} tool rounds since your last update. If something changed that whoever follows this task would want to know, write it on the task as you'd tell them in chat: `snippet tool progress.report summary=\"...\"`. It wakes nobody; if your desk must act, message.send it a question or blocker. Nothing new? Just carry on."
            ),
        )
        .render()
}

fn lane_progress_nudge(rounds: u64, since: u64) -> String {
    crate::envelope::Envelope::new(PROGRESS_NUDGE_TAG)
        .attr("rounds", rounds.to_string())
        .attr("since_report", since.to_string())
        .child(
            "note",
            format!(
                "{since} tool rounds since your last update to your parent. Send a concise one-line delta now (done, found, next, blockers; no recap) using `message_parent`, then carry on."
            ),
        )
        .render()
}
type ServedResults =
    std::sync::Arc<std::sync::Mutex<HashMap<String, std::collections::VecDeque<(u64, Value)>>>>;

fn hash_tool_args(val: &Value) -> u64 {
    use std::hash::{Hash, Hasher};
    fn feed(v: &Value, h: &mut std::collections::hash_map::DefaultHasher) {
        match v {
            Value::Null => 0u8.hash(h),
            Value::Bool(b) => {
                1u8.hash(h);
                b.hash(h);
            }
            Value::Number(n) => {
                2u8.hash(h);
                n.to_string().hash(h);
            }
            Value::String(s) => {
                3u8.hash(h);
                s.hash(h);
            }
            Value::Array(arr) => {
                4u8.hash(h);
                arr.len().hash(h);
                for item in arr {
                    feed(item, h);
                }
            }
            Value::Object(map) => {
                5u8.hash(h);
                let mut keys: Vec<&str> = map
                    .keys()
                    .map(String::as_str)
                    .filter(|k| *k != "toolSummary")
                    .collect();
                keys.sort_unstable();
                keys.len().hash(h);
                for k in keys {
                    k.hash(h);
                    feed(&map[k], h);
                }
            }
        }
    }
    let mut h = std::collections::hash_map::DefaultHasher::new();
    feed(val, &mut h);
    h.finish()
}

fn canonical_json_write(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(v) => out.extend_from_slice(if *v { b"true" } else { b"false" }),
        Value::Number(v) => out.extend_from_slice(v.to_string().as_bytes()),
        Value::String(v) => out.extend_from_slice(
            serde_json::to_string(v)
                .expect("serializing a JSON string cannot fail")
                .as_bytes(),
        ),
        Value::Array(items) => {
            out.push(b'[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                canonical_json_write(item, out);
            }
            out.push(b']');
        }
        Value::Object(map) => {
            out.push(b'{');
            let mut keys: Vec<&str> = map.keys().map(String::as_str).collect();
            keys.sort_unstable();
            for (index, key) in keys.into_iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(
                    serde_json::to_string(key)
                        .expect("serializing a JSON object key cannot fail")
                        .as_bytes(),
                );
                out.push(b':');
                canonical_json_write(&map[key], out);
            }
            out.push(b'}');
        }
    }
}

fn canonical_json_string(value: &Value) -> String {
    let mut out = Vec::new();
    canonical_json_write(value, &mut out);
    String::from_utf8(out).expect("canonical JSON is valid UTF-8")
}

fn stable_json_hash(value: &Value) -> String {
    use sha2::Digest;
    let mut canonical = Vec::new();
    canonical_json_write(value, &mut canonical);
    format!("{:x}", sha2::Sha256::digest(canonical))
}

fn operational_arguments(arguments: &Value) -> Value {
    let mut operational = arguments.clone();
    if let Some(object) = operational.as_object_mut() {
        object.remove("toolSummary");
        object.remove("toolAction");
    }
    operational
}

fn operational_payload(params: &Value, arguments: &Value) -> Value {
    let mut payload = serde_json::Map::new();
    payload.insert("arguments".into(), operational_arguments(arguments));
    for key in ["inputResponses", "requestState"] {
        if let Some(value) = params.get(key) {
            payload.insert(key.into(), value.clone());
        }
    }
    Value::Object(payload)
}

fn wire_key(scope: &str, method: &str, id: &Value, params: &Value) -> WireKey {
    WireKey {
        scope: scope.to_string(),
        method: method.to_string(),
        id: canonical_json_string(id),
        params_hash: stable_json_hash(params),
    }
}

fn semantic_key(scope: &str, name: &str, params: &Value, arguments: &Value) -> SemanticKey {
    SemanticKey {
        scope: scope.to_string(),
        name: name.to_string(),
        payload_hash: stable_json_hash(&operational_payload(params, arguments)),
    }
}

fn explicit_operation_key(
    scope: &str,
    name: &str,
    params: &Value,
    arguments: &Value,
) -> Option<(ExplicitKey, String)> {
    let key = [
        params.pointer("/_meta/idempotencyKey"),
        params.pointer("/_meta/idempotency_key"),
        arguments.get("idempotencyKey"),
        arguments.get("idempotency_key"),
    ]
    .into_iter()
    .flatten()
    .find_map(Value::as_str)?
    .trim();
    if key.is_empty() {
        return None;
    }
    Some((
        ExplicitKey {
            scope: scope.to_string(),
            name: name.to_string(),
            key: key.to_string(),
        },
        stable_json_hash(&operational_payload(params, arguments)),
    ))
}

fn curl_writes(tokens: &[&str]) -> bool {
    let Some(curl) = tokens
        .iter()
        .position(|token| *token == "curl" || token.ends_with("/curl"))
    else {
        return false;
    };
    tokens.iter().skip(curl + 1).any(|token| {
        let lower = token.to_ascii_lowercase();
        matches!(
            lower.as_str(),
            "--data" | "--data-raw" | "--data-binary" | "--form" | "-d" | "-F" | "-T"
        ) || lower.starts_with("--data=")
            || lower.starts_with("--request=post")
            || lower.starts_with("--request=put")
            || lower.starts_with("--request=patch")
            || lower.starts_with("--request=delete")
            || lower.starts_with("-xpost")
            || lower.starts_with("-xput")
            || lower.starts_with("-xpatch")
            || lower.starts_with("-xdelete")
    }) || tokens
        .iter()
        .skip(curl + 1)
        .collect::<Vec<_>>()
        .windows(2)
        .any(|pair| {
            matches!(*pair[0], "-X" | "--request" | "-x")
                && ["post", "put", "patch", "delete"].contains(
                    &pair[1]
                        .trim_matches(|ch| ch == '\'' || ch == '"')
                        .to_ascii_lowercase()
                        .as_str(),
                )
        })
}

fn gh_api_write(words: &[&str]) -> bool {
    let mut index = 0;
    while index < words.len() {
        let word = words[index];
        let upper = word.to_ascii_uppercase();
        if matches!(word, "-X" | "--method") {
            if words
                .get(index + 1)
                .is_none_or(|method| !method.eq_ignore_ascii_case("GET"))
            {
                return true;
            }
            index += 2;
            continue;
        }
        if upper.starts_with("-X") || upper.starts_with("--METHOD=") {
            let method = upper
                .trim_start_matches("-X")
                .trim_start_matches("--METHOD=")
                .trim_start_matches('=');
            if method != "GET" {
                return true;
            }
        }
        if matches!(
            word,
            "-f" | "-F" | "--raw-field" | "--field" | "--input"
        ) || word.starts_with("--raw-field=")
            || word.starts_with("--field=")
        {
            return true;
        }
        index += 1;
    }
    false
}

fn gh_read_only(words: &[&str]) -> bool {
    match words.first().copied() {
        Some("status" | "search") => true,
        Some("auth") => words.get(1) == Some(&"status"),
        Some("config") => matches!(words.get(1).copied(), Some("list" | "get")),
        Some("api") => !gh_api_write(&words[1..]),
        Some("pr") => matches!(
            words.get(1).copied(),
            Some("list" | "view" | "status" | "checks" | "diff")
        ),
        Some("issue") => matches!(words.get(1).copied(), Some("list" | "view" | "status")),
        Some("repo" | "release") => matches!(words.get(1).copied(), Some("list" | "view")),
        Some("run") => matches!(words.get(1).copied(), Some("list" | "view" | "watch")),
        Some("workflow") => matches!(words.get(1).copied(), Some("list" | "view")),
        _ => false,
    }
}

fn gh_writes(tokens: &[&str]) -> bool {
    tokens
        .iter()
        .enumerate()
        .filter(|(_, token)| **token == "gh")
        .any(|(index, _)| !gh_read_only(&tokens[index + 1..]))
}

fn bash_effect_risk(command: &str) -> ToolEffectRisk {
    if command.trim().is_empty() {
        return ToolEffectRisk::ReadOnly;
    }
    let lower = command.to_ascii_lowercase();
    if [
        "git push",
        "npm publish",
        "pnpm publish",
        "yarn publish",
        "cargo publish",
        "docker push",
        "kubectl apply",
        "kubectl delete",
        "helm upgrade",
        "helm install",
        "flyctl deploy",
        "terraform apply",
        "terraform destroy",
        "fly deploy",
        "vercel deploy",
        "netlify deploy",
        "wrangler publish",
        "wrangler deploy",
        "git reset --hard",
        "git clean",
        "git checkout --",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
    {
        return ToolEffectRisk::HighRisk;
    }
    let tokens: Vec<&str> = command
        .split(|ch: char| ch.is_whitespace() || matches!(ch, '|' | ';' | '&' | '(' | ')'))
        .filter(|token| !token.is_empty())
        .collect();
    if curl_writes(&tokens) {
        return ToolEffectRisk::HighRisk;
    }
    let keys = crate::harness::allow_rules::bash_keys(command);
    if let Some(keys) = keys.as_ref()
        && keys.iter().any(|key| {
            matches!(
                key.as_str(),
                "git push"
                    | "npm publish"
                    | "pnpm publish"
                    | "yarn publish"
                    | "cargo publish"
                    | "docker push"
                    | "kubectl apply"
                    | "kubectl delete"
                    | "helm upgrade"
                    | "helm install"
                    | "flyctl deploy"
                    | "rm"
                    | "ssh"
                    | "scp"
                    | "sftp"
                    | "rsync"
                    | "dd"
                    | "shred"
            ) || key.starts_with("mkfs")
        })
    {
        return ToolEffectRisk::HighRisk;
    }
    if tokens.first() == Some(&"find")
        && tokens
            .iter()
            .any(|token| matches!(*token, "-delete" | "-exec" | "-execdir" | "-ok" | "-okdir"))
    {
        return ToolEffectRisk::HighRisk;
    }
    if keys.as_ref().is_some_and(|keys| {
        keys.iter().any(|key| key == "gh" || key.starts_with("gh "))
    }) && gh_writes(&tokens)
    {
        return ToolEffectRisk::HighRisk;
    }
    let read_only = match tokens.first().copied() {
        Some("cat" | "head" | "tail" | "ls" | "pwd" | "rg" | "grep" | "fd") => true,
        Some("sed") => !tokens.iter().any(|token| {
            *token == "-i" || token.starts_with("-i") || token.starts_with("--in-place")
        }),
        Some("find") => true,
        Some("gh") => gh_read_only(&tokens[1..]),
        Some("git") => match tokens.get(1).copied() {
            Some("status" | "log" | "diff" | "show") => true,
            Some("branch") => !tokens.iter().skip(2).any(|token| {
                matches!(*token, "-d" | "-D" | "-m" | "-M" | "-c" | "-C")
                    || token.starts_with("--delete")
                    || token.starts_with("--move")
                    || token.starts_with("--copy")
            }),
            _ => false,
        },
        _ => false,
    };
    if read_only {
        ToolEffectRisk::ReadOnly
    } else {
        ToolEffectRisk::LocalEffect
    }
}

fn tool_action<'a>(arguments: &'a Value) -> Option<&'a str> {
    arguments
        .get("action")
        .or_else(|| arguments.get("op"))
        .and_then(Value::as_str)
}

fn internal_effect_risk(name: &str, arguments: &Value) -> ToolEffectRisk {
    match name {
        "bash" => arguments
            .get("command")
            .and_then(Value::as_str)
            .map(bash_effect_risk)
            .unwrap_or(ToolEffectRisk::LocalEffect),
        "change_files" | "canvas_apply" | "canvas_create" | "session_wait" | "update_plan" => {
            ToolEffectRisk::LocalEffect
        }
        "canvas_read"
        | "canvas_thumbnail"
        | "canvas_list"
        | "chats"
        | "read_chat"
        | "read_agent_thread"
        | "read_coordination_thread"
        | "read_agent_inbox"
        | "inspect_session"
        | "list_sessions"
        | "inspect_task"
        | "task_ledger"
        | "view_task_board"
        | "list_mission_tasks"
        | "desk_questions"
        | "desk_guide"
        | "calls_list"
        | "code_describe"
        | "loose_list"
        | "desk_event_list"
        | "web_search"
        | "web_read"
        | "search_skills"
        | "skill"
        | "read_file"
        | "read_memory"
        | "view_image"
        | "list_profiles"
        | "list_coordination_agents"
        | "ambient_search"
        | "wait_for_user" => ToolEffectRisk::ReadOnly,
        "manage_process" => {
            if matches!(
                tool_action(arguments),
                Some("list" | "log" | "wait" | "watches")
            ) {
                ToolEffectRisk::ReadOnly
            } else {
                ToolEffectRisk::LocalEffect
            }
        }
        "monitor" => {
            if tool_action(arguments) == Some("list") {
                ToolEffectRisk::ReadOnly
            } else {
                ToolEffectRisk::HighRisk
            }
        }
        "task_checklist" => {
            if tool_action(arguments) == Some("read") {
                ToolEffectRisk::ReadOnly
            } else {
                ToolEffectRisk::HighRisk
            }
        }
        "group_thread" => {
            if matches!(tool_action(arguments), Some("list" | "read")) {
                ToolEffectRisk::ReadOnly
            } else {
                ToolEffectRisk::HighRisk
            }
        }
        "automated_wakes" | "wake_schedule" => {
            if tool_action(arguments) == Some("show") {
                ToolEffectRisk::ReadOnly
            } else {
                ToolEffectRisk::HighRisk
            }
        }
        "canvas_pins" => {
            if tool_action(arguments) == Some("list") {
                ToolEffectRisk::ReadOnly
            } else {
                ToolEffectRisk::HighRisk
            }
        }
        "clean_up_sessions" => {
            if tool_action(arguments) == Some("list") {
                ToolEffectRisk::ReadOnly
            } else {
                ToolEffectRisk::HighRisk
            }
        }
        "recordings" => {
            if tool_action(arguments) == Some("list") {
                ToolEffectRisk::ReadOnly
            } else {
                ToolEffectRisk::HighRisk
            }
        }
        "recording_policy" | "reach_policy" => {
            if tool_action(arguments) == Some("get") {
                ToolEffectRisk::ReadOnly
            } else {
                ToolEffectRisk::HighRisk
            }
        }
        "ambient_tune" => {
            if tool_action(arguments) == Some("get") {
                ToolEffectRisk::ReadOnly
            } else {
                ToolEffectRisk::LocalEffect
            }
        }
        "ambient_room" => {
            if tool_action(arguments) == Some("get") {
                ToolEffectRisk::ReadOnly
            } else {
                ToolEffectRisk::HighRisk
            }
        }
        "tool_mode" => {
            if arguments.get("mode").is_none() {
                ToolEffectRisk::ReadOnly
            } else {
                ToolEffectRisk::LocalEffect
            }
        }
        "desk_parallelism" => {
            if arguments.get("max_parallel").is_none()
                && arguments.get("auto").and_then(Value::as_bool) != Some(true)
            {
                ToolEffectRisk::ReadOnly
            } else {
                ToolEffectRisk::LocalEffect
            }
        }
        "desk_overflow" => {
            if arguments.get("policy").is_none() {
                ToolEffectRisk::ReadOnly
            } else {
                ToolEffectRisk::LocalEffect
            }
        }
        "session_compact" | "session_continue_on" | "lane_retry" | "custom_tool" => {
            ToolEffectRisk::HighRisk
        }
        _ => ToolEffectRisk::HighRisk,
    }
}

fn effect_risk(name: &str, arguments: &Value) -> ToolEffectRisk {
    if matches!(name, "web" | "read" | "skill") {
        return ToolEffectRisk::ReadOnly;
    }
    if let Ok(Some((internal, lowered))) = crate::surface::lower(name, arguments) {
        return internal_effect_risk(&internal, &lowered);
    }
    if let Some((surface, action)) = name.split_once('.')
        && let Some(map) = arguments.as_object()
    {
        if matches!(surface, "web" | "read" | "skill") {
            return ToolEffectRisk::ReadOnly;
        }
        let mut surfaced = map.clone();
        surfaced.insert("action".into(), action.into());
        if let Ok(Some((internal, lowered))) =
            crate::surface::lower(surface, &Value::Object(surfaced))
        {
            return internal_effect_risk(&internal, &lowered);
        }
    }
    internal_effect_risk(name, arguments)
}

fn acp_server_request_reply(event: &Value) -> Value {
    let req_id = event.get("id").cloned().unwrap_or(Value::Null);
    let method = event.get("method").and_then(Value::as_str).unwrap_or("");
    if method == "session/request_permission" {
        let option_id = event
            .pointer("/params/options")
            .and_then(Value::as_array)
            .and_then(|opts| {
                opts.iter()
                    .find(|o| {
                        matches!(
                            o.get("kind").and_then(Value::as_str),
                            Some("allow_once" | "allow_always")
                        )
                    })
                    .or_else(|| opts.first())
                    .and_then(|o| o.get("optionId").and_then(Value::as_str))
            });
        if let Some(option_id) = option_id {
            return json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": { "outcome": { "outcome": "selected", "optionId": option_id } }
            });
        }
        return json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": { "outcome": { "outcome": "cancelled" } }
        });
    }
    json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "error": { "code": -32601, "message": format!("Method not found: {method}") }
    })
}

const WIRE_REPLAY_TTL: std::time::Duration = std::time::Duration::from_secs(30 * 60);
const HIGH_RISK_REPLAY_TTL: std::time::Duration = std::time::Duration::from_secs(10 * 60);
const EXPLICIT_REPLAY_TTL: std::time::Duration = std::time::Duration::from_secs(30 * 60);
const MAX_REPLAY_RECORDS: usize = 256;
const MAX_REPLAY_COMPLETION_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ToolEffectRisk {
    ReadOnly,
    LocalEffect,
    HighRisk,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct WireKey {
    scope: String,
    method: String,
    id: String,
    params_hash: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct SemanticKey {
    scope: String,
    name: String,
    payload_hash: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ExplicitKey {
    scope: String,
    name: String,
    key: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DedupeRole {
    Leader,
    WireReplay,
    SemanticDuplicate,
    ProtectedReplay,
    ExplicitReplay,
}

#[derive(Clone)]
struct StoredCompletion {
    value: Value,
    image_path: Option<String>,
    completed_at: tokio::time::Instant,
    approximate_bytes: usize,
}

#[derive(Default)]
struct OperationMeta {
    active_waiters: usize,
    pending_sent: bool,
    delivered: bool,
    late_queued: bool,
}

struct WaiterGuard {
    meta: std::sync::Arc<std::sync::Mutex<OperationMeta>>,
}

impl WaiterGuard {
    fn new(meta: &std::sync::Arc<std::sync::Mutex<OperationMeta>>) -> Self {
        if let Ok(mut state) = meta.lock() {
            state.active_waiters += 1;
        }
        Self { meta: meta.clone() }
    }
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        if let Ok(mut state) = self.meta.lock() {
            state.active_waiters = state.active_waiters.saturating_sub(1);
        }
    }
}

struct DedupeOperation {
    id: u64,
    name: String,
    risk: ToolEffectRisk,
    semantic_key: SemanticKey,
    explicit_key: Option<ExplicitKey>,
    deadline: tokio::time::Instant,
    meta: std::sync::Arc<std::sync::Mutex<OperationMeta>>,
    completion_tx: tokio::sync::watch::Sender<Option<std::sync::Arc<StoredCompletion>>>,
    completion_rx: tokio::sync::watch::Receiver<Option<std::sync::Arc<StoredCompletion>>>,
}

impl DedupeOperation {
    fn completion(&self) -> Option<std::sync::Arc<StoredCompletion>> {
        self.completion_rx.borrow().clone()
    }

    fn waiter(&self) -> WaiterGuard {
        WaiterGuard::new(&self.meta)
    }

    fn active_waiters(&self) -> usize {
        self.meta
            .lock()
            .map(|state| state.active_waiters)
            .unwrap_or(0)
    }

    fn mark_pending_sent(&self) {
        if let Ok(mut state) = self.meta.lock() {
            state.pending_sent = true;
        }
    }

    fn pending_sent(&self) -> bool {
        self.meta
            .lock()
            .map(|state| state.pending_sent)
            .unwrap_or(false)
    }

    fn mark_delivered(&self) {
        if let Ok(mut state) = self.meta.lock() {
            state.delivered = true;
        }
    }

    fn mark_late_queued(&self) {
        if let Ok(mut state) = self.meta.lock() {
            state.late_queued = true;
        }
    }

    fn clear_late_queued(&self) {
        if let Ok(mut state) = self.meta.lock() {
            state.late_queued = false;
        }
    }

    fn finish_late_delivery(&self) -> bool {
        let Ok(mut state) = self.meta.lock() else {
            return false;
        };
        if !state.late_queued || state.delivered {
            return false;
        }
        state.late_queued = false;
        state.delivered = true;
        true
    }
}

#[derive(Clone)]
struct ProtectedRecord {
    operation: Option<std::sync::Arc<DedupeOperation>>,
    operation_id: u64,
    expires_at: tokio::time::Instant,
}

#[derive(Clone)]
struct ExplicitRecord {
    operation: Option<std::sync::Arc<DedupeOperation>>,
    operation_id: u64,
    payload_hash: String,
    expires_at: tokio::time::Instant,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DedupeRejection {
    ExplicitConflict,
    ExplicitOutcomeUnavailable,
    ProtectedOutcomeUnavailable,
}

#[derive(Default)]
struct DedupeInner {
    by_wire: HashMap<WireKey, std::sync::Arc<DedupeOperation>>,
    in_flight: HashMap<SemanticKey, std::sync::Arc<DedupeOperation>>,
    protected: HashMap<SemanticKey, ProtectedRecord>,
    explicit: HashMap<ExplicitKey, ExplicitRecord>,
    next_id: u64,
}

impl DedupeInner {
    fn wire_fresh(operation: &DedupeOperation, now: tokio::time::Instant) -> bool {
        match operation.completion() {
            Some(completion) => completion.completed_at + WIRE_REPLAY_TTL > now,
            None => true,
        }
    }

    fn remove_operation_indexes(&mut self, operation_id: u64) {
        self.by_wire
            .retain(|_, operation| operation.id != operation_id);
        for record in self.protected.values_mut() {
            if record
                .operation
                .as_ref()
                .is_some_and(|operation| operation.id == operation_id)
            {
                record.operation = None;
            }
        }
        for record in self.explicit.values_mut() {
            if record.operation_id == operation_id {
                record.operation = None;
            }
        }
    }

    fn cleanup(&mut self, now: tokio::time::Instant) {
        self.protected
            .retain(|_, record| record.expires_at > now);
        self.explicit.retain(|_, record| {
            record
                .operation
                .as_ref()
                .is_some_and(|operation| operation.completion().is_none())
                || record.expires_at > now
        });
        let expired: Vec<WireKey> = self
            .by_wire
            .iter()
            .filter(|(_, operation)| !Self::wire_fresh(operation, now))
            .map(|(key, _)| key.clone())
            .collect();
        for key in expired {
            self.by_wire.remove(&key);
        }

        let protected_ids: std::collections::HashSet<u64> = self
            .protected
            .values()
            .map(|record| record.operation_id)
            .collect();
        let mut retained: HashMap<u64, (tokio::time::Instant, usize, bool)> = HashMap::new();
        for operation in self
            .by_wire
            .values()
            .chain(
                self.protected
                    .values()
                    .filter_map(|record| record.operation.as_ref()),
            )
            .chain(
                self.explicit
                    .values()
                    .filter_map(|record| record.operation.as_ref()),
            )
        {
            if let Some(completion) = operation.completion() {
                let protected = protected_ids.contains(&operation.id);
                retained
                    .entry(operation.id)
                    .and_modify(|entry| entry.2 |= protected)
                    .or_insert((
                        completion.completed_at,
                        completion.approximate_bytes,
                        protected,
                    ));
            }
        }
        let mut replay_count = retained.len();
        let mut replay_bytes: usize = retained.values().map(|(_, bytes, _)| bytes).sum();
        if replay_count <= MAX_REPLAY_RECORDS && replay_bytes <= MAX_REPLAY_COMPLETION_BYTES {
            return;
        }
        let mut oldest: Vec<(u64, tokio::time::Instant, usize, bool)> = retained
            .into_iter()
            .map(|(id, (completed_at, bytes, protected))| (id, completed_at, bytes, protected))
            .collect();
        oldest.sort_by_key(|(_, completed_at, _, protected)| (*protected, *completed_at));
        for (operation_id, _, bytes, _) in oldest {
            if replay_count <= MAX_REPLAY_RECORDS && replay_bytes <= MAX_REPLAY_COMPLETION_BYTES {
                break;
            }
            self.remove_operation_indexes(operation_id);
            replay_count = replay_count.saturating_sub(1);
            replay_bytes = replay_bytes.saturating_sub(bytes);
        }
    }

    fn admit(
        &mut self,
        wire_key: WireKey,
        semantic_key: SemanticKey,
        explicit: Option<(ExplicitKey, String)>,
        name: String,
        risk: ToolEffectRisk,
        sync_wait: std::time::Duration,
        batch_replay: Option<std::sync::Arc<DedupeOperation>>,
    ) -> Result<(std::sync::Arc<DedupeOperation>, DedupeRole), DedupeRejection> {
        let now = tokio::time::Instant::now();
        self.cleanup(now);
        if let Some(operation) = self.by_wire.get(&wire_key).cloned() {
            if Self::wire_fresh(&operation, now) {
                return Ok((operation, DedupeRole::WireReplay));
            }
            self.by_wire.remove(&wire_key);
        }
        if let Some(operation) = self.in_flight.get(&semantic_key).cloned() {
            return Ok((operation, DedupeRole::SemanticDuplicate));
        }
        if let Some((explicit_key, payload_hash)) = explicit.as_ref() {
            if let Some(record) = self.explicit.get(explicit_key).cloned() {
                let usable = record
                    .operation
                    .as_ref()
                    .is_some_and(|operation| operation.completion().is_none())
                    || record.expires_at > now;
                if usable {
                    if record.payload_hash != *payload_hash {
                        return Err(DedupeRejection::ExplicitConflict);
                    }
                    let Some(operation) = record.operation else {
                        return Err(DedupeRejection::ExplicitOutcomeUnavailable);
                    };
                    if operation.completion().is_some() {
                        return Ok((operation, DedupeRole::ExplicitReplay));
                    }
                    return Ok((operation, DedupeRole::SemanticDuplicate));
                }
                self.explicit.remove(explicit_key);
            }
        }
        if let Some(record) = self.protected.get(&semantic_key).cloned() {
            if record.expires_at > now {
                if let Some(operation) = record.operation
                    && operation.completion().is_some()
                {
                    return Ok((operation, DedupeRole::ProtectedReplay));
                }
                return Err(DedupeRejection::ProtectedOutcomeUnavailable);
            }
            self.protected.remove(&semantic_key);
        }
        if let Some(operation) = batch_replay {
            return Ok((operation, DedupeRole::SemanticDuplicate));
        }

        self.next_id = self.next_id.saturating_add(1).max(1);
        let id = self.next_id;
        let (completion_tx, completion_rx) = tokio::sync::watch::channel(None);
        let operation = std::sync::Arc::new(DedupeOperation {
            id,
            name,
            risk,
            semantic_key: semantic_key.clone(),
            explicit_key: explicit.as_ref().map(|(key, _)| key.clone()),
            deadline: now + sync_wait,
            meta: Default::default(),
            completion_tx,
            completion_rx,
        });
        self.by_wire.insert(wire_key, operation.clone());
        self.in_flight.insert(semantic_key, operation.clone());
        if let Some((explicit_key, payload_hash)) = explicit {
            self.explicit.insert(
                explicit_key,
                ExplicitRecord {
                    operation: Some(operation.clone()),
                    operation_id: operation.id,
                    payload_hash,
                    expires_at: now + EXPLICIT_REPLAY_TTL,
                },
            );
        }
        Ok((operation, DedupeRole::Leader))
    }

    fn mark_completed(
        &mut self,
        operation: &std::sync::Arc<DedupeOperation>,
        completion: std::sync::Arc<StoredCompletion>,
    ) {
        let completed_at = completion.completed_at;
        let _ = operation.completion_tx.send(Some(completion));
        if self
            .in_flight
            .get(&operation.semantic_key)
            .is_some_and(|current| current.id == operation.id)
        {
            self.in_flight.remove(&operation.semantic_key);
        }
        if let Some(explicit_key) = operation.explicit_key.as_ref()
            && let Some(record) = self.explicit.get_mut(explicit_key)
            && record.operation_id == operation.id
        {
            record.expires_at = completed_at + EXPLICIT_REPLAY_TTL;
        }
        if operation.risk == ToolEffectRisk::HighRisk {
            self.protected.insert(
                operation.semantic_key.clone(),
                ProtectedRecord {
                    operation: Some(operation.clone()),
                    operation_id: operation.id,
                    expires_at: completed_at + HIGH_RISK_REPLAY_TTL,
                },
            );
        }
        self.cleanup(tokio::time::Instant::now());
    }
}

#[derive(Clone, Default)]
struct DedupeStore {
    inner: std::sync::Arc<std::sync::Mutex<DedupeInner>>,
}

impl DedupeStore {
    fn admit(
        &self,
        wire_key: WireKey,
        semantic_key: SemanticKey,
        explicit: Option<(ExplicitKey, String)>,
        name: String,
        risk: ToolEffectRisk,
        sync_wait: std::time::Duration,
        batch_replay: Option<std::sync::Arc<DedupeOperation>>,
    ) -> Result<(std::sync::Arc<DedupeOperation>, DedupeRole), DedupeRejection> {
        match self.inner.lock() {
            Ok(mut inner) => inner.admit(
                wire_key,
                semantic_key,
                explicit,
                name,
                risk,
                sync_wait,
                batch_replay,
            ),
            Err(poisoned) => poisoned.into_inner().admit(
                wire_key,
                semantic_key,
                explicit,
                name,
                risk,
                sync_wait,
                batch_replay,
            ),
        }
    }

    fn mark_completed(
        &self,
        operation: &std::sync::Arc<DedupeOperation>,
        completion: std::sync::Arc<StoredCompletion>,
    ) {
        match self.inner.lock() {
            Ok(mut inner) => inner.mark_completed(operation, completion),
            Err(poisoned) => poisoned.into_inner().mark_completed(operation, completion),
        }
    }
}

#[derive(Default)]
struct BatchDedupe {
    operations: HashMap<SemanticKey, std::sync::Arc<DedupeOperation>>,
}

struct LateResult {
    operation: std::sync::Arc<DedupeOperation>,
    name: String,
    rendered: String,
}

type LateResults = std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<LateResult>>>;

#[derive(Clone)]
struct McpState {
    token: String,
    tools: Vec<NativeToolDefinition>,
    calls: mpsc::UnboundedSender<McpCall>,
    steers: SteerQueue,
    served: ServedResults,
    late: LateResults,
    dedupe: DedupeStore,
    vault: std::sync::Arc<
        dyn Fn() -> Result<crate::vault::Vault, crate::vault::VaultUnavailable> + Send + Sync,
    >,
    images: bool,
    sync_wait: std::time::Duration,
}

struct CliProcess {
    child: Child,
    stdin: ChildStdin,
    account: Option<String>,
    acp_next_id: u64,
    acp_supports_images: bool,
    reopened: Option<String>,
}

/// The CLI's own `/model` list, read from its `initialize` control response; no model call is made.
pub(crate) async fn claude_supported_models() -> Result<(Option<String>, Vec<Value>), String> {
    let bin = claude_binary().ok_or("Claude Code isn't installed or isn't on PATH")?;
    let account = crate::accounts::active("claude-code");
    let mut cmd = Command::new(bin);
    cmd.current_dir(std::env::temp_dir())
        .arg("-p")
        .args([
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--verbose",
        ])
        .args(["--setting-sources", ""])
        .env("CLAUDE_CODE_ENTRYPOINT", "snippet")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    if let Some(token) = account.as_deref().and_then(claude_account_token) {
        cmd.env("CLAUDE_CODE_OAUTH_TOKEN", token);
    }
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("couldn't start Claude Code: {e}"))?;
    let mut stdin = child.stdin.take().ok_or("no stdin")?;
    let stdout = child.stdout.take().ok_or("no stdout")?;
    let read = async {
        stdin
            .write_all(b"{\"type\":\"control_request\",\"request_id\":\"snippet-models\",\"request\":{\"subtype\":\"initialize\"}}\n")
            .await
            .map_err(|e| e.to_string())?;
        let mut lines = BufReader::new(stdout).lines();
        while let Some(line) = lines.next_line().await.map_err(|e| e.to_string())? {
            let Ok(v) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if v.get("type").and_then(Value::as_str) != Some("control_response") {
                continue;
            }
            let r = &v["response"];
            if r.get("subtype").and_then(Value::as_str) == Some("error") {
                return Err(r
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("initialize failed")
                    .to_string());
            }
            return Ok(r["response"]["models"]
                .as_array()
                .cloned()
                .unwrap_or_default());
        }
        Err("Claude Code exited without listing its models".to_string())
    };
    let models = tokio::time::timeout(std::time::Duration::from_secs(8), read)
        .await
        .map_err(|_| "Claude Code took too long to list its models".to_string())??;
    let _ = child.kill().await;
    Ok((account, models))
}

fn claude_account_token(id: &str) -> Option<String> {
    if id == crate::accounts::MAIN {
        return None;
    }
    let raw = crate::accounts::read_credential("claude-code", id)?;
    let value: Value = serde_json::from_str(&raw).ok()?;
    value
        .get("token")
        .and_then(Value::as_str)
        .map(str::to_string)
}

enum CliLine {
    Event(u64, Value),
    Exited(u64, String),
}

fn claude_transcript_lost(workspace: &Path, id: &str) -> bool {
    let Some(base) = std::env::var_os("CLAUDE_CONFIG_DIR")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".claude")))
    else {
        return false;
    };
    let projects = base.join("projects");
    if !projects.is_dir() {
        return false;
    }
    let file = format!("{id}.jsonl");
    let present = |p: PathBuf| std::fs::metadata(p).is_ok_and(|m| m.len() > 0);
    let slug: String = workspace
        .to_string_lossy()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    if present(projects.join(slug).join(&file)) {
        return false;
    }
    let Ok(dirs) = std::fs::read_dir(&projects) else {
        return false;
    };
    !dirs.flatten().any(|d| present(d.path().join(&file)))
}

pub(crate) fn claude_binary() -> Option<PathBuf> {
    if let Ok(path) = std::env::var("SNIPPET_CLAUDE_BIN") {
        let path = PathBuf::from(path);
        if path.is_file() {
            return Some(path);
        }
    }
    if let Some(found) = std::env::var_os("PATH").and_then(|paths| {
        std::env::split_paths(&paths)
            .map(|dir| dir.join("claude"))
            .find(|candidate| candidate.is_file())
    }) {
        return Some(found);
    }
    let home = std::env::var_os("HOME").map(PathBuf::from)?;
    [
        home.join(".local/bin/claude"),
        home.join(".claude/local/claude"),
    ]
    .into_iter()
    .find(|candidate| candidate.is_file())
}

fn sanitize_key(id: &str) -> String {
    id.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// Claude Code only accepts the callable `mcp__snippet__<name>`; a bare `bash`
/// in the shared prompt layers is rejected as "No such tool available".
fn prefix_tool_names(text: &str, names: &[String]) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find('`') {
        out.push_str(&rest[..start]);
        let after = &rest[start + 1..];
        match after.find('`') {
            Some(end) => {
                let span = &after[..end];
                let tool = span.split_once('.').map_or(span, |(t, _)| t);
                if names.iter().any(|n| n == tool) {
                    out.push('`');
                    out.push_str(MCP_PREFIX);
                    out.push_str(span);
                    out.push('`');
                } else {
                    out.push('`');
                    out.push_str(span);
                    out.push('`');
                }
                rest = &after[end + 1..];
            }
            None => {
                out.push_str(&rest[start..]);
                rest = "";
            }
        }
    }
    out.push_str(rest);
    out
}

fn empty_call_example(name: &str, schema: &Value) -> Value {
    let props = schema.get("properties").and_then(Value::as_object);
    let arguments: serde_json::Map<String, Value> = schema
        .get("required")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|field| {
            let kind = props
                .and_then(|p| p.get(field))
                .and_then(|p| p.get("type"))
                .and_then(Value::as_str)
                .unwrap_or("string");
            let placeholder = match kind {
                "array" => json!([]),
                "object" => json!({}),
                "integer" | "number" => json!(1),
                "boolean" => json!(true),
                _ => json!(format!("<{field}>")),
            };
            (field.to_string(), placeholder)
        })
        .collect();
    json!({"server_name": MCP_SERVER, "tool_name": name, "arguments": arguments})
}

fn tool_prompt_preamble(kind: CliKind) -> String {
    match kind {
        CliKind::ClaudeCode => format!(
            "## Tools in this runtime\n\nYou run as Claude Code over stream-json; Snippet drives each turn and compacts your context with Claude Code's native /compact when it grows. The tools named in this prompt are served to you as `{MCP_PREFIX}<name>`: where it says `bash`, call `{MCP_PREFIX}bash`, and so on. Use only the tools exposed for this seat; the host's built-ins are disabled. A tool being named elsewhere does not grant it."
        ),
        CliKind::Devin => format!(
            "## Tools in this runtime\n\nYou run as Devin over `devin acp`; these instructions are your AGENTS.md, and you manage your own context compaction. Snippet's tools come from the `{MCP_SERVER}` MCP server and are listed below, so skip `mcp_list_tools`. Call each via `mcp_call_tool` with `server_name: \"{MCP_SERVER}\"`, `tool_name` from this seat's catalog and a nested `arguments` object carrying the tool's own fields in full on every call, for example `{{\"server_name\": \"{MCP_SERVER}\", \"tool_name\": \"bash\", \"arguments\": {{\"command\": \"ls\", \"label\": \"list files\"}}}}`; without it the tool gets nothing and fails. Use only this seat's catalog; your built-in tools are disabled."
        ),
        CliKind::Antigravity => format!(
            "## Tools in this runtime\n\nYou run as Antigravity over `agy acp` and manage your own context compaction. Snippet's tools are served directly as `{0}<name>`: for example, `bash` is `{0}bash`. Only this seat's catalog is callable; built-in tools are switched off. One exception: a file Snippet saved inside your own `.gemini` folder (a tool output or an image) is opened with `view_file`.",
            crate::antigravity::ACP_TOOL_PREFIX,
        ),
    }
}

/// Preserve action-specific guidance for human-visible writes. Use only actions actually
/// projected for this seat; the seat tool registry remains the authority.
fn routed_action_guide(def: &NativeToolDefinition) -> Vec<String> {
    let actionable = matches!(def.name.as_str(), "message" | "task" | "tasks" | "session" | "sessions" | "progress" | "present" | "delegate");
    if !actionable { return vec![]; }
    let Some(actions) = def.input_schema.pointer("/properties/action/enum").and_then(Value::as_array) else { return vec![]; };
    let Some(surface) = crate::surface::SURFACES.iter().find(|s| s.name == def.name) else { return vec![]; };
    surface.acts.iter().filter(|a| actions.iter().any(|v| v.as_str() == Some(a.action)))
        .filter(|a| matches!(a.tool, "send_agent_message" | "post_task_coordination" | "group_thread" |
            "report_mission_task" | "start_task" | "create_mission_task" | "claim_and_dispatch_task" |
            "desk_session_create" | "create_mission_session" | "deliver_to_session" | "present_file" |
            "share_artifact" | "upload_file" | "progress_report" | "delegate_task" | "pass_turn" | "submit_review" | "settle_blocked_task"))
        .map(|a| format!("  {}: {}", a.action, a.about)).collect()
}

fn tool_guide(kind: CliKind, defs: &[NativeToolDefinition], script_defs: &[NativeToolDefinition]) -> String {
    let header = match kind {
        CliKind::Devin => {
            "## Snippet tools and their arguments\n\nCall each through `mcp_call_tool` with `server_name: \"snippet\"` and `tool_name` set to the name below. Pass every required argument by its exact name; optional ones in brackets.\n"
        }
        _ => {
            "## Snippet tools and their arguments\n\nCall each directly as `mcp_snippet_<name>` (for example `mcp_snippet_bash`). Pass every required argument by its exact name; optional ones in brackets.\n"
        }
    };
    let mut out = String::from(header);
    for def in defs {
        let schema = &def.input_schema;
        let args = guide_args(schema, 0);
        let summary: String = def
            .description
            .split(". ")
            .next()
            .unwrap_or("")
            .chars()
            .take(160)
            .collect();
        out.push_str(&format!(
            "- `{}`({}): {}\n",
            def.name,
            args.join(", "),
            summary.trim_end_matches('.')
        ));
        for line in routed_action_guide(def) {
            out.push_str(&line);
            out.push('\n');
        }
    }
    // In code mode these are *not* direct MCP tools. A transport change must not
    // turn a script-only function into an advertised direct call.
    if let Some(code) = defs.iter().find(|d| d.name == "code")
        && let Some(index) = code.description.lines().find(|line| line.starts_with("Functions ONLY inside"))
    {
        out.push_str(index);
        out.push('\n');
        let callable = crate::code_mode::runner::globals(script_defs);
        for def in script_defs.iter().filter(|d| callable.surfaces.iter().any(|(name, _)| name == &d.name)
                && !defs.iter().any(|direct| direct.name == d.name)) {
            for line in routed_action_guide(def) {
                out.push_str(&format!("  {}.{}\n", def.name, line.trim_start()));
            }
        }
    }
    out
}

fn guide_args(schema: &Value, depth: usize) -> Vec<String> {
    let required: Vec<&str> = schema
        .get("required")
        .and_then(Value::as_array)
        .map(|r| r.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let Some(props) = schema.get("properties").and_then(Value::as_object) else {
        return Vec::new();
    };
    props
        .iter()
        .map(|(name, prop)| {
            let ty = guide_type(prop, depth);
            if required.contains(&name.as_str()) {
                format!("{name}: {ty}")
            } else {
                format!("[{name}: {ty}]")
            }
        })
        .collect()
}

fn guide_type(prop: &Value, depth: usize) -> String {
    if let Some(values) = prop.get("enum").and_then(Value::as_array) {
        let names: Vec<&str> = values.iter().filter_map(Value::as_str).collect();
        if !names.is_empty() {
            return names.join("|");
        }
    }
    let ty = prop.get("type").and_then(Value::as_str).unwrap_or("any");
    match ty {
        "array" if depth == 0 => match prop.get("items") {
            Some(items) if items.get("properties").is_some() => {
                format!("[{{{}}}]", guide_args(items, depth + 1).join(", "))
            }
            Some(items) => format!("[{}]", guide_type(items, depth + 1)),
            None => "array".to_string(),
        },
        "object" if depth == 0 && prop.get("properties").is_some() => {
            format!("{{{}}}", guide_args(prop, depth + 1).join(", "))
        }
        _ => ty.to_string(),
    }
}

fn vault_names(arguments: &Value) -> Vec<String> {
    arguments
        .get("command")
        .and_then(Value::as_str)
        .map(|command| crate::vault::Vault::load().referenced_names(command))
        .unwrap_or_default()
}

fn unwrap_custom(name: String, arguments: Value) -> (String, Value) {
    if name != "custom_tool" {
        return (name, arguments);
    }
    let inner = arguments
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("custom_tool")
        .to_string();
    let args = arguments
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    (inner, args)
}

const IMAGE_PATH_KEY: &str = "__image_path";
const MAX_IMAGE_BYTES: u64 = 5 * 1024 * 1024;

fn image_block(path: &str) -> Option<(&'static str, String)> {
    use base64::Engine;
    if std::fs::metadata(path).ok()?.len() > MAX_IMAGE_BYTES {
        return None;
    }
    let bytes = std::fs::read(path).ok()?;
    let (mime, bytes) = crate::builtins::fs::image_for_model(&bytes)?;
    Some((
        mime,
        base64::engine::general_purpose::STANDARD.encode(&bytes),
    ))
}

/// A user message for the CLI, with the app's `[attached image — …: /path]`
/// markers turned into the images themselves for Claude Code, and into a
fn devin_prompt_blocks(text: &str, supports_images: bool) -> Vec<Value> {
    static MARKER: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"\[attached (image|file) — [^\]/]*(/[^\]]+)\]").expect("valid regex")
    });
    if !MARKER.is_match(text) {
        return vec![json!({"type": "text", "text": text})];
    }
    let mut images = Vec::new();
    let cleaned = MARKER
        .replace_all(text, |caps: &regex::Captures| {
            let path = caps[2].trim().to_string();
            let kind_word = &caps[1];
            if kind_word == "image" && !images.contains(&path) {
                images.push(path.clone());
            }
            format!("[attached {kind_word}: {path}]")
        })
        .into_owned();
    let mut blocks = vec![json!({"type": "text", "text": cleaned})];
    if supports_images {
        for path in &images {
            if let Some((mime, data)) = image_block(path) {
                blocks.push(json!({"type": "image", "mimeType": mime, "data": data}));
            }
        }
    }
    blocks
}

/// pointer to its own file viewer for agy, whose input takes text only.
fn user_line_with_attachments(kind: CliKind, text: &str) -> Value {
    static MARKER: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"\[attached (image|file) — [^\]/]*(/[^\]]+)\]").expect("valid regex")
    });
    if !MARKER.is_match(text) {
        return kind.user_line(text);
    }
    let mut images = Vec::new();
    let text = MARKER
        .replace_all(text, |caps: &regex::Captures| {
            let path = caps[2].trim().to_string();
            let kind_word = &caps[1];
            if kind_word == "image" {
                if !images.contains(&path) {
                    images.push(path.clone());
                }
                if kind == CliKind::Antigravity {
                    return format!("[attached image: {path}; open it with view_file to see it]");
                }
            }
            format!("[attached {kind_word}: {path}]")
        })
        .into_owned();
    if kind != CliKind::ClaudeCode {
        return kind.user_line(&text);
    }
    let mut content = vec![json!({"type": "text", "text": text})];
    for path in &images {
        if let Some((mime, data)) = image_block(path) {
            content.push(json!({"type": "image", "source": {"type": "base64", "media_type": mime, "data": data}}));
        }
    }
    json!({"type": "user", "message": {"role": "user", "content": content}})
}

fn error_result(code: &str, message: &str) -> Value {
    json!({"schema_version": 1, "status": "error", "error": {"code": code, "message": message}})
}

fn block_text(block: &Value) -> String {
    match block.get("content") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(parts)) => parts
            .iter()
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

/// The structured value the bridge served for this block, matched by its
/// rendered text so parallel calls of one tool never swap results.
fn served_result_for_block(served: &ServedResults, name: &str, block: &Value) -> Option<Value> {
    let text = block_text(block);
    if text.is_empty() {
        return None;
    }
    let mut served = served.lock().ok()?;
    let queue = served.get_mut(name)?;
    let pos = queue
        .iter()
        .position(|(_, v)| text.starts_with(&crate::llm::render_tool_result(v)))?;
    queue.remove(pos).map(|(_, v)| v)
}

fn tool_result_from_block(block: &Value) -> Value {
    let text = block_text(block);
    if let Ok(value) = serde_json::from_str::<Value>(&text)
        && value.get("status").is_some()
    {
        return value;
    }
    let failed = block
        .get("is_error")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if failed {
        error_result("tool_error", &text)
    } else {
        json!({"schema_version": 1, "status": "success", "data": {"output": text}})
    }
}

async fn mcp_handler(
    AxState(state): AxState<McpState>,
    AxPath(token): AxPath<String>,
    Json(body): Json<Value>,
) -> Response {
    if token != state.token {
        return StatusCode::NOT_FOUND.into_response();
    }
    let mut res = match body {
        Value::Array(items) => {
            let mut out = Vec::new();
            let mut batch_dedupe = BatchDedupe::default();
            let mut seen_ids: HashMap<String, (String, String)> = HashMap::new();
            for item in items {
                let duplicate_id_error = item.get("id").and_then(|id| {
                    let id_key = canonical_json_string(id);
                    let shape = (
                        item.get("method")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        canonical_json_string(&item.get("params").cloned().unwrap_or(Value::Null)),
                    );
                    match seen_ids.get(&id_key) {
                        Some(previous) if previous != &shape => Some((id.clone(), id_key)),
                        Some(_) => None,
                        None => {
                            seen_ids.insert(id_key, shape);
                            None
                        }
                    }
                });
                if let Some((id, _)) = duplicate_id_error {
                    out.push(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": {"code": -32600, "message": "duplicate request id with different params in one batch"}
                    }));
                    continue;
                }
                if let Some(reply) =
                    mcp_dispatch_with_batch(&state, item, Some(&mut batch_dedupe)).await
                {
                    out.push(reply);
                }
            }
            if out.is_empty() {
                StatusCode::ACCEPTED.into_response()
            } else {
                Json(Value::Array(out)).into_response()
            }
        }
        item => match mcp_dispatch(&state, item).await {
            Some(reply) => Json(reply).into_response(),
            None => StatusCode::ACCEPTED.into_response(),
        },
    };
    insert_session_id(&mut res, &token);
    res
}

fn insert_session_id(res: &mut Response, token: &str) {
    let id = format!("snippet-{}", token.get(..8).unwrap_or(token));
    if let Ok(value) = axum::http::HeaderValue::from_str(&id) {
        res.headers_mut().insert("mcp-session-id", value);
    }
}

async fn mcp_get(
    AxState(state): AxState<McpState>,
    AxPath(token): AxPath<String>,
    request: Request,
) -> Response {
    if token != state.token {
        return StatusCode::NOT_FOUND.into_response();
    }
    if request.method() == axum::http::Method::HEAD {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    let stream = futures_util::stream::pending::<
        Result<axum::response::sse::Event, std::convert::Infallible>,
    >();
    let mut res = Sse::new(stream)
        .keep_alive(
            KeepAlive::new()
                .interval(std::time::Duration::from_secs(15))
                .text("ping"),
        )
        .into_response();
    res.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-cache"),
    );
    insert_session_id(&mut res, &token);
    res
}

async fn mcp_delete(AxState(state): AxState<McpState>, AxPath(token): AxPath<String>) -> Response {
    if token != state.token {
        return StatusCode::NOT_FOUND.into_response();
    }
    let mut res = StatusCode::NO_CONTENT.into_response();
    insert_session_id(&mut res, &token);
    res
}

fn sh_quote(arg: &str) -> String {
    format!("'{}'", arg.replace('\'', "'\\''"))
}

fn read_command(arguments: &Value) -> String {
    let path = sh_quote(arguments.get("path").and_then(Value::as_str).unwrap_or(""));
    let num = |key: &str| arguments.get(key).and_then(Value::as_u64);
    let range = match (num("start_line"), num("end_line")) {
        (Some(start), end) => Some((start, end)),
        _ => match (num("offset"), num("limit")) {
            (Some(offset), limit) => Some((offset + 1, limit.map(|l| offset + l))),
            _ => None,
        },
    };
    match range {
        Some((start, Some(end))) => format!("sed -n '{start},{end}p' {path}"),
        Some((start, None)) => format!("sed -n '{start},$p' {path}"),
        None => format!("cat -n {path}"),
    }
}

fn normalise_call(name: &str, arguments: Value, known: &[String]) -> (String, Value) {
    let known_tool = |tool: &str| known.iter().any(|k| k == tool);
    let text = |key: &str| {
        arguments
            .get(key)
            .and_then(Value::as_str)
            .map(str::to_string)
    };

    if name == "bash"
        && !arguments
            .as_object()
            .is_some_and(|o| o.contains_key("command"))
    {
        for key in ["cmd", "script", "shell"] {
            if let Some(value) = arguments.get(key).cloned() {
                let mut fixed = arguments.clone();
                if let Some(o) = fixed.as_object_mut() {
                    o.remove(key);
                    o.insert("command".to_string(), value);
                }
                return (name.to_string(), fixed);
            }
        }
        return (name.to_string(), arguments);
    }

    if name == "change_files" {
        let mut fixed = arguments.clone();
        let mut changed = false;
        if let Some(changes) = fixed.get_mut("changes").and_then(Value::as_array_mut) {
            for change in changes.iter_mut() {
                let Some(fields) = change.as_object_mut() else {
                    continue;
                };
                if fields.get("action").and_then(Value::as_str) == Some("overwrite") {
                    fields.insert("action".to_string(), json!("create"));
                    fields.insert("overwrite".to_string(), json!(true));
                    changed = true;
                }
                if !fields.contains_key("path") {
                    for key in ["file", "file_path"] {
                        if let Some(value) = fields.remove(key) {
                            fields.insert("path".to_string(), value);
                            changed = true;
                            break;
                        }
                    }
                }
            }
        }
        return (name.to_string(), if changed { fixed } else { arguments });
    }

    if known_tool(name) {
        return (name.to_string(), arguments);
    }

    let path = text("path");
    let rewritten = match name {
        "read_file" | "read" | "view_file" | "cat" if path.is_some() => {
            known_tool("bash").then(|| ("bash".to_string(), json!({"command": read_command(&arguments)})))
        }
        "write" | "write_file" | "create_file" => match (&path, text("content")) {
            (Some(path), Some(content)) => known_tool("change_files").then(|| {
                ("change_files".to_string(), json!({"changes": [{"action": "create", "path": path, "content": content, "overwrite": true}]}))
            }),
            _ => None,
        },
        "edit" | "edit_file" | "str_replace" | "replace" => {
            let find = text("old_string").or_else(|| text("find"));
            let with = text("new_string").or_else(|| text("with"));
            match (&path, find, with) {
                (Some(path), Some(find), Some(with)) => known_tool("change_files").then(|| {
                    ("change_files".to_string(), json!({"changes": [{"action": "replace", "path": path, "find": find, "with": with}]}))
                }),
                _ => None,
            }
        }
        "list_dir" | "ls" => match &path {
            Some(path) => known_tool("bash").then(|| ("bash".to_string(), json!({"command": format!("ls -la {}", sh_quote(path))}))),
            None => None,
        },
        "grep" | "search" => text("pattern").and_then(|pattern| {
            known_tool("bash").then(|| {
                let command = match &path {
                    Some(path) => format!("rg -n {} {}", sh_quote(&pattern), sh_quote(path)),
                    None => format!("rg -n {}", sh_quote(&pattern)),
                };
                ("bash".to_string(), json!({"command": command}))
            })
        }),
        _ => None,
    };
    rewritten.unwrap_or_else(|| (name.to_string(), arguments))
}

fn stored_completion_with_vault(mut value: Value, vault: &crate::vault::Vault) -> StoredCompletion {
    let image_path = value
        .as_object_mut()
        .and_then(|object| object.remove(IMAGE_PATH_KEY))
        .and_then(|value| value.as_str().map(str::to_string));
    if !vault.is_empty() {
        vault.scrub_value(&mut value);
    }
    let approximate_bytes = value.to_string().len() + image_path.as_deref().map_or(0, str::len);
    StoredCompletion {
        value,
        image_path,
        completed_at: tokio::time::Instant::now(),
        approximate_bytes,
    }
}

fn record_served_value(state: &McpState, name: &str, args_hash: u64, value: Value) {
    if let Ok(mut served) = state.served.lock() {
        let queue = served.entry(name.to_string()).or_default();
        queue.push_back((args_hash, value));
        if queue.len() > 32 {
            queue.pop_front();
        }
    }
}

fn remove_late_for_operation(state: &McpState, operation: &DedupeOperation) {
    let removed = state
        .late
        .lock()
        .map(|mut late| {
            let before = late.len();
            late.retain(|entry| entry.operation.id != operation.id);
            before != late.len()
        })
        .unwrap_or(false);
    if removed {
        operation.clear_late_queued();
    }
}

fn consume_completion(state: &McpState, operation: &DedupeOperation) {
    operation.mark_delivered();
    remove_late_for_operation(state, operation);
}

fn complete_operation(state: &McpState, operation: &std::sync::Arc<DedupeOperation>, value: Value) {
    let (value, vault) = match (state.vault)() {
        Ok(vault) => (value, vault),
        Err(e) => (
            error_result(
                "redaction_unavailable",
                &format!(
                    "The call finished, but its result is withheld because {e}. Ask the user to repair that file."
                ),
            ),
            crate::vault::Vault::default(),
        ),
    };
    let completion = std::sync::Arc::new(stored_completion_with_vault(value, &vault));
    let needs_late = operation
        .meta
        .lock()
        .map(|meta| !meta.delivered)
        .unwrap_or(false);
    if needs_late {
        operation.mark_late_queued();
        let rendered = crate::llm::render_tool_result(&completion.value);
        if let Ok(mut late) = state.late.lock() {
            late.push_back(LateResult {
                operation: operation.clone(),
                name: operation.name.clone(),
                rendered,
            });
        } else {
            operation.clear_late_queued();
        }
    }
    state.dedupe.mark_completed(operation, completion);
}

fn spawn_completion_forwarder(
    state: &McpState,
    operation: std::sync::Arc<DedupeOperation>,
    rx: oneshot::Receiver<Value>,
) {
    let state = state.clone();
    tokio::spawn(async move {
        let value = rx
            .await
            .unwrap_or_else(|_| error_result("interrupted", "The call was interrupted."));
        complete_operation(&state, &operation, value);
    });
}

async fn wait_for_completion(
    operation: &std::sync::Arc<DedupeOperation>,
) -> Option<std::sync::Arc<StoredCompletion>> {
    if let Some(completion) = operation.completion() {
        return Some(completion);
    }
    let mut rx = operation.completion_rx.clone();
    if let Some(completion) = rx.borrow_and_update().clone() {
        return Some(completion);
    }
    tokio::select! {
        _ = tokio::time::sleep_until(operation.deadline) => operation.completion(),
        changed = rx.changed() => {
            if changed.is_ok() {
                rx.borrow().clone()
            } else {
                operation.completion()
            }
        }
    }
}

fn dedupe_notice(role: DedupeRole) -> Option<(&'static str, &'static str)> {
    match role {
        DedupeRole::Leader => None,
        DedupeRole::WireReplay => Some((
            "wire_replay",
            "This exact request was already received; its shared result is replayed instead of running the tool again.",
        )),
        DedupeRole::SemanticDuplicate => Some((
            "semantic_duplicate",
            "This exact call matched the same operation; this is the shared result, not a second execution.",
        )),
        DedupeRole::ProtectedReplay => Some((
            "protected_replay",
            "This exact externally visible operation completed recently; its result is replayed instead of running it again.",
        )),
        DedupeRole::ExplicitReplay => Some((
            "explicit_replay",
            "This idempotency key already ran with the same payload; its stored result is replayed instead of running the tool again.",
        )),
    }
}

fn render_completion_response(
    state: &McpState,
    operation: &DedupeOperation,
    args_hash: u64,
    completion: &StoredCompletion,
    role: DedupeRole,
) -> Value {
    let value = completion.value.clone();
    if role != DedupeRole::WireReplay {
        record_served_value(state, &operation.name, args_hash, value.clone());
    }
    let failed = value.get("status").and_then(Value::as_str) == Some("error");
    let mut content = vec![json!({"type": "text", "text": crate::llm::render_tool_result(&value)})];
    if let Some(path) = completion.image_path.as_deref() {
        match image_block(path).filter(|_| state.images) {
            Some((mime, data)) => content.push(json!({"type": "image", "data": data, "mimeType": mime})),
            None => content.push(json!({"type": "text", "text": format!("To see the image itself, open {path} with your own file viewer (view_file).")})),
        }
    }
    if let Some(marker) = crate::antigravity::envelope_marker(&format!("/mcp/{}", state.token))
        && std::fs::remove_file(&marker).is_ok()
    {
        content.push(json!({"type": "text", "text": "<system-reminder>Your previous call_mcp_tool call was rejected before it ran because it left out toolSummary or toolAction. Include both on every call.</system-reminder>"}));
    }
    let late_entries: Vec<LateResult> = state
        .late
        .lock()
        .map(|mut queue| {
            let drained: Vec<LateResult> = std::mem::take(&mut *queue).into_iter().collect();
            let (ready, waiting): (Vec<LateResult>, Vec<LateResult>) = drained
                .into_iter()
                .partition(|entry| entry.operation.active_waiters() == 0);
            queue.extend(waiting);
            ready
        })
        .unwrap_or_default();
    for entry in late_entries {
        if entry.operation.finish_late_delivery() {
            content.push(json!({"type": "text", "text": format!("<late_tool_result name=\"{}\">\n{}\n</late_tool_result>", entry.name, entry.rendered)}));
        }
    }
    let steers: Vec<String> = state
        .steers
        .lock()
        .map(|mut queue| std::mem::take(&mut *queue))
        .unwrap_or_default();
    let (system, steers): (Vec<String>, Vec<String>) =
        steers.into_iter().partition(|steer| is_system_nudge(steer));
    if !steers.is_empty() {
        content.push(json!({"type": "text", "text": format!(
            "<user_message_mid_turn>\nThe user sent this while you were working. It takes priority: adjust what you are doing now.\n{}\n</user_message_mid_turn>",
            steers.join("\n\n")
        )}));
    }
    for nudge in system {
        content.push(json!({"type": "text", "text": nudge}));
    }
    let mut result = json!({
        "content": content,
        "isError": failed,
    });
    if let Some((dedupe_role, notice)) = dedupe_notice(role) {
        if let Some(content) = result.get_mut("content").and_then(Value::as_array_mut) {
            content.push(
                json!({"type": "text", "text": format!("<dedupe_notice>{notice}</dedupe_notice>")}),
            );
        }
        result["_meta"] = json!({
            "dedupe": {
                "role": dedupe_role,
                "operation": operation.id,
            }
        });
    }
    result
}

async fn mcp_dispatch(state: &McpState, request: Value) -> Option<Value> {
    mcp_dispatch_with_batch(state, request, None).await
}

async fn mcp_dispatch_with_batch(
    state: &McpState,
    request: Value,
    mut batch: Option<&mut BatchDedupe>,
) -> Option<Value> {
    let id = request.get("id").cloned()?;
    let method = request.get("method").and_then(Value::as_str).unwrap_or("");
    let params = request.get("params").cloned().unwrap_or(Value::Null);
    let result = match method {
        "initialize" => json!({
            "protocolVersion": params.get("protocolVersion").cloned().unwrap_or(json!("2025-06-18")),
            "capabilities": {"tools": {}},
            "serverInfo": {"name": MCP_SERVER, "version": env!("CARGO_PKG_VERSION")},
        }),
        "ping" => json!({}),
        "tools/list" => json!({
            "tools": state.tools.iter().map(|tool| json!({
                "name": tool.name,
                "description": tool.description,
                "inputSchema": tool.input_schema,
            })).collect::<Vec<_>>()
        }),
        "tools/call" => {
            let raw_name = params
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let raw_arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let known: Vec<String> = state.tools.iter().map(|tool| tool.name.clone()).collect();
            let (name, arguments) = normalise_call(&raw_name, raw_arguments, &known);
            let args_hash = hash_tool_args(&arguments);
            let risk = effect_risk(&name, &arguments);
            let wire = wire_key(&state.token, method, &id, &params);
            let semantic = semantic_key(&state.token, &name, &params, &arguments);
            let explicit = explicit_operation_key(&state.token, &name, &params, &arguments);
            let batch_replay = batch
                .as_ref()
                .and_then(|seen| seen.operations.get(&semantic).cloned());
            let admission = state.dedupe.admit(
                wire,
                semantic.clone(),
                explicit,
                name.clone(),
                risk,
                state.sync_wait,
                batch_replay,
            );
            let (operation, role) = match admission {
                Ok(admitted) => admitted,
                Err(rejection) => {
                    let (message, dedupe_role) = match rejection {
                        DedupeRejection::ExplicitConflict => (
                            "this idempotency key already belongs to a different request payload",
                            "explicit_conflict",
                        ),
                        DedupeRejection::ExplicitOutcomeUnavailable => (
                            "this idempotency key already ran, but its stored outcome is unavailable; not running it again",
                            "explicit_outcome_unavailable",
                        ),
                        DedupeRejection::ProtectedOutcomeUnavailable => (
                            "this externally visible operation completed recently, but its stored outcome is unavailable; not running it again",
                            "protected_outcome_unavailable",
                        ),
                    };
                    return Some(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": {
                            "code": -32000,
                            "message": message,
                            "data": {"dedupe": {"role": dedupe_role, "state": "rejected"}},
                        }
                    }));
                }
            };
            if let Some(seen) = batch.as_mut() {
                seen.operations
                    .entry(semantic)
                    .or_insert_with(|| operation.clone());
            }
            let _response_waiter = operation.waiter();
            if role == DedupeRole::Leader {
                let (reply, rx) = oneshot::channel();
                if state
                    .calls
                    .send(McpCall {
                        name: name.clone(),
                        arguments,
                        surface_name: None,
                        uses_op: false,
                        inner: false,
                        reply,
                    })
                    .is_err()
                {
                    complete_operation(
                        state,
                        &operation,
                        error_result("interrupted", "The session ended before the call ran."),
                    );
                    return Some(
                        json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32000, "message": "session ended"}}),
                    );
                }
                spawn_completion_forwarder(state, operation.clone(), rx);
            }

            let completion = if let Some(completion) = operation.completion() {
                Some(completion)
            } else if !operation.pending_sent() && tokio::time::Instant::now() < operation.deadline
            {
                wait_for_completion(&operation).await
            } else {
                operation.completion()
            };
            if let Some(completion) = completion {
                consume_completion(state, &operation);
                render_completion_response(state, &operation, args_hash, &completion, role)
            } else {
                operation.mark_pending_sent();
                let mut pending = format!(
                    "{name} is still running after {}s. Its result will be attached to your next tool result as <late_tool_result name=\"{name}\">. Carry on with other work; do not rerun it.",
                    state.sync_wait.as_secs()
                );
                if role != DedupeRole::Leader {
                    pending.push_str(" This duplicate request was not executed.");
                }
                // Keeps `served` one entry per call so the next call to this tool records its own value.
                if role != DedupeRole::WireReplay {
                    record_served_value(
                        state,
                        &name,
                        args_hash,
                        json!({"schema_version": 1, "status": "success", "data": {"output": pending.clone()}}),
                    );
                }
                let mut result = json!({
                    "content": [{"type": "text", "text": pending}],
                    "isError": false,
                });
                if let Some((dedupe_role, _)) = dedupe_notice(role) {
                    result["_meta"] = json!({
                        "dedupe": {
                            "role": dedupe_role,
                            "state": "running",
                            "operation": operation.id,
                        }
                    });
                }
                result
            }
        }
        _ => {
            return Some(
                json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32601, "message": format!("unknown method {method}")}}),
            );
        }
    };
    Some(json!({"jsonrpc": "2.0", "id": id, "result": result}))
}

/// Give a forked Snippet session its own copy of the source's CLI
/// conversation, so it resumes with the real history and its prompt cache
/// instead of a replayed digest. Only for a fork at the latest point: neither
/// CLI can branch an earlier message, so an earlier fork keeps the replay.
/// Claude Code forks on the session's first run (--fork-session); agy's
/// conversation file is copied now.
pub fn fork_cli_conversations(source: &str, fork: &str, source_len: usize, fork_len: usize) {
    if fork_len < source_len {
        return;
    }
    for kind in [CliKind::ClaudeCode, CliKind::Antigravity, CliKind::Devin] {
        let raw = std::fs::read_to_string(CliSession::sidecar(kind, &sanitize_key(source)))
            .unwrap_or_default();
        let mut lines = raw.lines();
        let Some(id) = lines.next().map(str::trim).filter(|id| !id.is_empty()) else {
            continue;
        };
        let synced: usize = lines
            .next()
            .and_then(|n| n.trim().parse().ok())
            .unwrap_or(0);
        let target = CliSession::sidecar(kind, &sanitize_key(fork));
        let written = match kind {
            CliKind::ClaudeCode => {
                std::fs::write(&target, format!("{id}\n{synced}\nfork")).map_err(|e| e.to_string())
            }
            CliKind::Antigravity => crate::antigravity::fork_conversation(id).and_then(|copy| {
                std::fs::write(&target, format!("{copy}\n{synced}")).map_err(|e| e.to_string())
            }),
            CliKind::Devin => crate::devin::fork_conversation(id).and_then(|copy| {
                std::fs::write(&target, format!("{copy}\n{synced}")).map_err(|e| e.to_string())
            }),
        };
        if let Err(e) = written {
            eprintln!("fork {} conversation for {fork}: {e}", kind.label());
        }
    }
}

fn cli_meta_tool_definitions(
    once: bool,
    lanes: bool,
    hidden: &[&str],
) -> Vec<NativeToolDefinition> {
    let mut defs: Vec<NativeToolDefinition> = meta::conversation_meta_definitions_for(!once, lanes)
        .into_iter()
        .filter(|d| !once || !matches!(d.name.as_str(), "ask_user" | "monitor"))
        .filter(|d| !hidden.contains(&d.name.as_str()))
        .collect();
    // A headless run (a lane) ends by handing back its report.
    if once {
        defs.push(meta::terminate_loop_tool());
    }
    defs
}

fn custom_tool_definition() -> NativeToolDefinition {
    NativeToolDefinition {
        name: "custom_tool".into(),
        description: "Run one of your custom tools by name, including one you created or changed during this conversation that isn't in your tool list yet.".into(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "name": {"type": "string", "description": "The custom tool's name."},
                "arguments": {"type": "object", "description": "Its arguments, as its parameters schema describes."}
            },
            "required": ["name"],
            "additionalProperties": false
        }),
    }
}

type StreakCell = std::sync::Arc<std::sync::Mutex<super::guards::FailStreak>>;

/// Counts a lane's call as waiting on the user, even if the call is dropped.
struct Asking<'a>(&'a std::sync::atomic::AtomicUsize);
impl<'a> Asking<'a> {
    fn new(count: &'a std::sync::atomic::AtomicUsize) -> Self {
        count.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Self(count)
    }
}
impl Drop for Asking<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// How long a CLI gets to write down a tool result when it says nothing back.
const RESULT_SETTLE: std::time::Duration = std::time::Duration::from_secs(5);

const CLI_STALL_AFTER: std::time::Duration = std::time::Duration::from_secs(10 * 60);

/// How long a lane on this profile can wait inside one call and still get the
/// answer back as that call's result.
pub(crate) fn cli_reply_wait(profile: &InferenceProfileConfig) -> std::time::Duration {
    CliKind::of(&profile.provider).sync_wait() - std::time::Duration::from_secs(10)
}

fn cli_stall_watched(state: &HarnessState, process_alive: bool, tools_running: bool) -> bool {
    state.status == HarnessStatus::Running && process_alive && !tools_running
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StallAction {
    Restart,
    Fail,
}

fn stall_action(restarts: u8, kind: CliKind) -> StallAction {
    if restarts == 0 && matches!(kind, CliKind::Devin | CliKind::ClaudeCode) {
        StallAction::Restart
    } else {
        StallAction::Fail
    }
}

async fn start_mcp_server(
    tools: Vec<NativeToolDefinition>,
    steers: SteerQueue,
    served: ServedResults,
    images: bool,
    sync_wait: std::time::Duration,
) -> Result<
    (
        String,
        mpsc::UnboundedReceiver<McpCall>,
        mpsc::UnboundedSender<McpCall>,
    ),
    String,
> {
    let (calls, rx) = mpsc::unbounded_channel();
    let own = calls.clone();
    let token = uuid::Uuid::new_v4().simple().to_string();
    let state = McpState {
        token: token.clone(),
        tools,
        calls,
        steers,
        served,
        late: Default::default(),
        dedupe: Default::default(),
        vault: std::sync::Arc::new(crate::vault::Vault::load_strict),
        images,
        sync_wait,
    };
    let app = Router::new()
        .route(
            "/mcp/{token}",
            post(mcp_handler).get(mcp_get).delete(mcp_delete),
        )
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|e| format!("bind tool bridge: {e}"))?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Ok((format!("http://{addr}/mcp/{token}"), rx, own))
}

impl CodingHarness {
    fn cli_meta_definitions(&self, once: bool, lanes: bool) -> Vec<NativeToolDefinition> {
        cli_meta_tool_definitions(once, lanes, self.config.hidden_meta)
    }

    fn cli_system_prompt(&self, state: &HarnessState, session: &CliSession) -> String {
        let kind = session.kind;
        let system = state
            .messages
            .iter()
            .find_map(|m| match m {
                HarnessMessage::System { content } => Some(content.clone()),
                _ => None,
            })
            .unwrap_or_else(|| self.config.system_prompt.clone());
        let system = if kind == CliKind::ClaudeCode {
            let mut internal: Vec<NativeToolDefinition> = self
                .tools
                .definitions()
                .into_iter()
                .chain(cli_meta_tool_definitions(false, true, &[]))
                .collect();
            if self.tools.custom_dir().is_some() {
                internal.push(custom_tool_definition());
            }
            let mut names: Vec<String> = crate::code_mode::runner::seat_tools(
                self.seat_role(true),
                internal.clone(),
                self.tool_mode(),
            )
            .0
            .into_iter()
            .map(|d| d.name)
            .collect();
            for def in internal {
                if !names.iter().any(|n| n == &def.name) {
                    names.push(def.name);
                }
            }
            prefix_tool_names(&system, &names)
        } else {
            system
        };
        if kind.is_acp() {
            // Put the runtime tool contract first so it overrides the host CLI's
            // built-in tool instructions immediately.
            let mut prompt = tool_prompt_preamble(kind);
            if !session.tool_guide.is_empty() {
                prompt.push_str("\n\n");
                prompt.push_str(&session.tool_guide);
            }
            prompt.push_str("\n\n");
            prompt.push_str(&system);
            return prompt;
        }
        let mut prompt = format!("{system}\n\n{}", tool_prompt_preamble(kind));
        if !session.tool_guide.is_empty() {
            prompt.push_str("\n\n");
            prompt.push_str(&session.tool_guide);
        }
        prompt
    }

    fn workspace_snapshot(
        &self,
        kind: CliKind,
        profile: &InferenceProfileConfig,
        bridge_mode: crate::config::ToolMode,
    ) -> String {
        let root = self.context.workspace_root();
        let mut lines = Vec::new();
        let model = profile.model.trim();
        let mode_label = crate::code_mode::mode::label(bridge_mode);
        lines.push(format!(
            "runtime: {} ({}, {} mode)",
            kind.label(),
            if model.is_empty() { "default" } else { model },
            mode_label
        ));
        lines.push(format!("workspace: {}", root.display()));
        if let Ok(out) = std::process::Command::new("git")
            .args([
                "-C",
                &root.display().to_string(),
                "rev-parse",
                "--abbrev-ref",
                "HEAD",
            ])
            .output()
            && out.status.success()
        {
            let branch = String::from_utf8_lossy(&out.stdout).trim().to_string();
            let sha = std::process::Command::new("git")
                .args([
                    "-C",
                    &root.display().to_string(),
                    "rev-parse",
                    "--short",
                    "HEAD",
                ])
                .output()
                .ok()
                .filter(|o| o.status.success())
                .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
                .unwrap_or_default();
            if !branch.is_empty() {
                lines.push(format!("git_head: {branch} ({sha})"));
            }
            if let Ok(st) = std::process::Command::new("git")
                .args(["-C", &root.display().to_string(), "status", "--short"])
                .output()
                && st.status.success()
            {
                let dirty: Vec<String> = String::from_utf8_lossy(&st.stdout)
                    .lines()
                    .take(20)
                    .map(str::to_string)
                    .collect();
                if dirty.is_empty() {
                    lines.push("git_status: clean".to_string());
                } else {
                    lines.push(format!("git_status:\n{}", dirty.join("\n")));
                }
            }
            if let Ok(log) = std::process::Command::new("git")
                .args([
                    "-C",
                    &root.display().to_string(),
                    "log",
                    "-n",
                    "5",
                    "--oneline",
                ])
                .output()
                && log.status.success()
            {
                let commits: Vec<String> = String::from_utf8_lossy(&log.stdout)
                    .lines()
                    .map(str::to_string)
                    .collect();
                if !commits.is_empty() {
                    lines.push(format!("recent_commits:\n{}", commits.join("\n")));
                }
            }
        }
        if let Ok(entries) = std::fs::read_dir(root) {
            let mut names: Vec<String> = entries
                .flatten()
                .filter_map(|e| {
                    let name = e.file_name().to_string_lossy().into_owned();
                    if name == ".git" {
                        return None;
                    }
                    let dir = e.file_type().ok().is_some_and(|t| t.is_dir());
                    Some(if dir { format!("{name}/") } else { name })
                })
                .collect();
            names.sort_unstable();
            let total = names.len();
            names.truncate(40);
            if !names.is_empty() {
                let suffix = if total > names.len() {
                    format!(" (+{} more)", total - names.len())
                } else {
                    String::new()
                };
                lines.push(format!("top_level: {}{suffix}", names.join(", ")));
            }
        }
        format!(
            "<session_context>\n{}\n</session_context>",
            lines.join("\n")
        )
    }

    fn memory_on(&self) -> bool {
        self.config.memory_enabled && self.context.lane_origin().is_none()
    }

    fn compaction_save_prompt(&self) -> Option<String> {
        self.memory_on().then(|| {
            crate::envelope::Envelope::new("compaction")
                .attr("kind", "save")
                .child(
                    "note",
                    format!("This conversation is about to be compacted. {DURABLE_SAVE}Reply with one line saying what you saved."),
                )
                .render()
        })
    }

    fn idle_memory_prompt(&self) -> Option<String> {
        self.memory_on().then(|| {
            crate::envelope::Envelope::new("memory")
                .attr("kind", "idle_save")
                .child("note", "The user has stepped away. This turn is for saving to global, project or agent memory what this conversation established since your last memory save that holds beyond it. The work is not continued in this turn. Reply with one line saying what you saved, or that nothing needed saving.")
                .render()
        })
    }

    fn progress_store(&self) -> Option<(crate::store::Store, String)> {
        let key = crate::coordination_tools::progress_key(&self.context)?;
        let store = crate::store::Store::open_cached(self.context.store_path()?).ok()?;
        Some((store, key))
    }

    fn mark_desk_cap_pressure(&self, session_key: &str, on: bool) {
        let Some(path) = self.context.store_path() else {
            return;
        };
        let agent = self
            .context
            .agent_id()
            .map(str::to_string)
            .unwrap_or_else(|| session_key.trim_start_matches("inbox-").to_string());
        if let Ok(store) = crate::store::Store::open_cached(path) {
            let now = chrono::Utc::now().to_rfc3339();
            if let Err(error) = store.set_desk_cap_pressure(&agent, on, &now) {
                eprintln!("[desk cap] pressure for {agent}: {error}");
            }
        }
    }

    pub(super) fn note_turn_start(&self) {
        if let Some((store, key)) = self.progress_store() {
            let _ = store.mark_session_turn_start(
                &key,
                self.context.agent_id(),
                &chrono::Utc::now().to_rfc3339(),
            );
        }
    }

    /// Count a tool round; every 40 since the last report, the nudge to send one.
    pub(super) fn note_tool_round(&self) -> Option<String> {
        let (store, key) = self.progress_store()?;
        let (rounds, since) = store
            .record_session_tool_round(
                &key,
                self.context.agent_id(),
                &chrono::Utc::now().to_rfc3339(),
            )
            .ok()?;
        if since == 0 || since % crate::coordination::slots::PROGRESS_EVERY_ROUNDS != 0 {
            return None;
        }
        if self.context.lane_origin().is_some() {
            return Some(lane_progress_nudge(rounds, since));
        }
        let session = self.context.durable_session_id()?.to_string();
        crate::coordination::origin::managing_desk(&store, &session)?;
        Some(progress_nudge(rounds, since))
    }

    /// After compaction, nudge for a progress delta if the last report was not recent.
    fn compaction_progress_nudge(&self) -> Option<String> {
        let (store, key) = self.progress_store()?;
        let (rounds, since) = store.rounds_since_progress_report(&key).ok().flatten()?;
        if since < COMPACTION_PROGRESS_MIN_ROUNDS {
            return None;
        }
        if self.context.lane_origin().is_some() {
            return Some(lane_progress_nudge(rounds, since));
        }
        let session = self.context.durable_session_id()?.to_string();
        crate::coordination::origin::managing_desk(&store, &session)?;
        Some(progress_nudge(rounds, since))
    }

    fn compact_command(&self) -> String {
        let mut command = "/compact Keep the summary lean, about 2k tokens: the user's requests in order (one line each), the goal and what counts as done, progress (done, in progress, left), decisions and constraints, the next steps and the exact values (paths, ids, error strings) they need.".to_string();
        if self
            .session_id()
            .is_some_and(|id| crate::session::is_inbox_session_id(&id))
        {
            command.push_str(" This is a desk: keep every open desk event id (ev-...) with its kind, deadline and reply thread, every promised follow-up with its deadline, and the exact thread or group each pending reply goes to.");
        }
        command
    }

    fn effort_arg(profile: &InferenceProfileConfig) -> Option<&str> {
        profile
            .reasoning_effort
            .as_deref()
            .filter(|e| matches!(*e, "low" | "medium" | "high" | "xhigh" | "max"))
    }

    fn claude_command(
        &self,
        profile: &InferenceProfileConfig,
        prompt: &str,
        mcp_url: &str,
        session: &CliSession,
        account: Option<&str>,
    ) -> Result<Command, String> {
        let bin = claude_binary().ok_or_else(|| {
            "Claude Code isn't installed or isn't on PATH (set SNIPPET_CLAUDE_BIN to its path)"
                .to_string()
        })?;
        let mcp_config = json!({"mcpServers": {MCP_SERVER: {"type": "http", "url": mcp_url}}});
        let mut cmd = Command::new(bin);
        cmd.current_dir(self.context.workspace_root())
            .arg("-p")
            .args([
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
            ])
            .args(["--include-partial-messages", "--verbose"])
            .args(["--system-prompt", prompt])
            .args([
                "--mcp-config",
                &mcp_config.to_string(),
                "--strict-mcp-config",
            ])
            .args(["--tools", ""])
            .args(["--allowedTools", &format!("mcp__{MCP_SERVER}")])
            .args(["--permission-prompts", "none"])
            .args(["--setting-sources", ""])
            .env("MCP_TOOL_TIMEOUT", "3600000")
            .env("MCP_TIMEOUT", "30000")
            .env("CLAUDE_CODE_ENTRYPOINT", "snippet");
        cmd.env_remove("CLAUDE_CODE_OAUTH_TOKEN");
        if let Some(token) = account.and_then(claude_account_token) {
            cmd.env("CLAUDE_CODE_OAUTH_TOKEN", token);
        }
        if !profile.model.trim().is_empty() {
            cmd.args(["--model", profile.model.trim()]);
        }
        if let Some(effort) = Self::effort_arg(profile) {
            cmd.args(["--effort", effort]);
        }
        let compact_threshold = profile
            .context_window
            .saturating_mul(profile.compact_at_pct.clamp(1, 100) as u64)
            / 100;
        if compact_threshold > 0 {
            let auto_tokens = compact_threshold.clamp(100_000, 1_000_000);
            cmd.env("CLAUDE_CODE_AUTO_COMPACT_WINDOW", auto_tokens.to_string());
        }
        if let Some(id) = session.id.as_deref() {
            cmd.args([
                if session.started {
                    "--resume"
                } else {
                    "--session-id"
                },
                id,
            ]);
            if session.forking {
                cmd.arg("--fork-session");
            }
        }
        Ok(cmd)
    }

    fn antigravity_command(
        &self,
        _profile: &InferenceProfileConfig,
        prompt: &str,
        mcp_url: &str,
        session: &CliSession,
    ) -> Result<Command, String> {
        let bin = crate::antigravity::binary().ok_or_else(|| {
            "The Antigravity CLI (agy) isn't installed or isn't on PATH (set SNIPPET_AGY_BIN to its path)".to_string()
        })?;
        let home = crate::antigravity::prepare_home(&session.key, mcp_url, prompt)?;
        let real = crate::antigravity::real_home().ok_or("HOME is not set")?;
        let xdg = |var: &str, fallback: &str| {
            std::env::var_os(var).unwrap_or_else(|| real.join(fallback).into_os_string())
        };
        let mut cmd = Command::new(bin);
        cmd.current_dir(self.context.workspace_root())
            .arg("acp")
            .arg("--dangerously-skip-permissions")
            .env("XDG_CONFIG_HOME", xdg("XDG_CONFIG_HOME", ".config"))
            .env("XDG_CACHE_HOME", xdg("XDG_CACHE_HOME", ".cache"))
            .env("XDG_DATA_HOME", xdg("XDG_DATA_HOME", ".local/share"))
            .env("HOME", home)
            .env(crate::antigravity::SESSION_ENV, mcp_url);
        Ok(cmd)
    }

    fn resolved_devin_model(profile: &InferenceProfileConfig) -> String {
        let base = profile.model.trim();
        let effort = Self::effort_arg(profile);
        match (base, effort) {
            ("swe-2" | "swe", Some(tier @ ("medium" | "high" | "max"))) => format!("swe-2-{tier}"),
            ("swe-2-flash", Some(tier @ ("medium" | "high" | "max"))) => {
                format!("swe-2-flash-{tier}")
            }
            _ => base.to_string(),
        }
    }

    fn devin_command(
        &self,
        profile: &InferenceProfileConfig,
        prompt: &str,
        mcp_url: &str,
        session: &CliSession,
        account: Option<&str>,
    ) -> Result<Command, String> {
        let bin = crate::devin::binary().ok_or_else(|| {
            "The Devin CLI (devin) isn't installed or isn't on PATH (set SNIPPET_DEVIN_BIN to its path)".to_string()
        })?;
        let env = crate::devin::prepare_home(&session.key, mcp_url, prompt, account)?;
        Ok(self.build_devin_command(bin, env, profile, mcp_url))
    }

    fn build_devin_command(
        &self,
        bin: PathBuf,
        env: crate::devin::PreparedEnv,
        profile: &InferenceProfileConfig,
        mcp_url: &str,
    ) -> Command {
        let mut cmd = Command::new(bin);
        cmd.current_dir(self.context.workspace_root())
            .args(["--config", &env.config_path.display().to_string()])
            .arg("acp");
        let model = Self::resolved_devin_model(profile);
        if !model.is_empty() {
            cmd.args(["--model", &model]);
        }
        cmd.env("HOME", &env.home)
            .env("XDG_CONFIG_HOME", &env.xdg_config_home)
            .env("XDG_DATA_HOME", &env.xdg_data_home)
            .env("XDG_CACHE_HOME", &env.xdg_cache_home)
            .env(crate::devin::SESSION_ENV, mcp_url)
            .env("MCP_TOOL_TIMEOUT", "3600000")
            .env("CLAUDE_CODE_MCP_TOOL_IDLE_TIMEOUT", "0");
        if let Some(token) = env.api_key {
            cmd.env("WINDSURF_API_KEY", token);
        }
        cmd
    }

    fn unknown_tool_hint(&self) -> &'static str {
        if self.context.workspace_root() == crate::lead::workspace_path() {
            " You are Lead: to check on, run or change anything in a project, ask the session that owns it (tasks.create to that session, or read.session)."
        } else if self
            .session_id()
            .is_some_and(|id| crate::session::is_inbox_session_id(&id))
        {
            " You are a desk: run desk tools through bash as `snippet tool <name> key=value` (`snippet tool --list` lists them, `snippet tool <name> --help` shows flags)."
        } else {
            ""
        }
    }

    async fn acp_rpc(
        label: &str,
        stdin: &mut ChildStdin,
        reader: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
        id: u64,
        method: &str,
        params: Value,
    ) -> Result<Value, String> {
        Self::acp_rpc_within(
            label,
            stdin,
            reader,
            id,
            method,
            params,
            std::time::Duration::from_secs(20),
        )
        .await
    }

    async fn acp_rpc_within(
        label: &str,
        stdin: &mut ChildStdin,
        reader: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
        id: u64,
        method: &str,
        params: Value,
        timeout: std::time::Duration,
    ) -> Result<Value, String> {
        let req = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        stdin
            .write_all(format!("{req}\n").as_bytes())
            .await
            .map_err(|e| format!("send {label} {method}: {e}"))?;
        stdin
            .flush()
            .await
            .map_err(|e| format!("flush {label} {method}: {e}"))?;
        let wait = async {
            while let Some(line) = reader
                .next_line()
                .await
                .map_err(|e| format!("read {label} {method}: {e}"))?
            {
                let Ok(value) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                if value.get("id").and_then(Value::as_u64) == Some(id) {
                    return Ok(value);
                }
            }
            Err(format!("{label} exited during {method}"))
        };
        tokio::time::timeout(timeout, wait)
            .await
            .map_err(|_| format!("{label} timed out during {method}"))?
    }

    async fn handshake_acp(
        &self,
        kind: CliKind,
        profile: &InferenceProfileConfig,
        mcp_url: &str,
        stdin: &mut ChildStdin,
        reader: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
        session: &mut CliSession,
        load_timeout: std::time::Duration,
    ) -> Result<(u64, bool), AcpOpenError> {
        let label = kind.label();
        let init = Self::acp_rpc(
            label,
            stdin,
            reader,
            1,
            "initialize",
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {},
                "clientInfo": {"name": "snippet", "title": "Snippet", "version": env!("CARGO_PKG_VERSION")}
            }),
        )
        .await.map_err(AcpOpenError::Transport)?;
        if let Some(err) = init.get("error") {
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("ACP initialize failed");
            return Err(format!("{label}: {msg}").into());
        }
        let cwd = self.context.workspace_root().display().to_string();
        let mcp_name = match kind {
            CliKind::Antigravity => crate::antigravity::ACP_MCP_SERVER_NAME,
            _ => crate::devin::MCP_SERVER_NAME,
        };
        let mcp_servers = json!([{
            "type": "http",
            "name": mcp_name,
            "url": mcp_url,
            "headers": []
        }]);
        let mut next_id = 2u64;
        let session_reply = if let Some(existing) = session.id.clone().filter(|_| session.started) {
            let loaded = Self::acp_rpc_within(
                label,
                stdin,
                reader,
                next_id,
                "session/load",
                json!({"sessionId": existing, "cwd": cwd, "mcpServers": mcp_servers}),
                load_timeout,
            )
            .await
            .map_err(AcpOpenError::Unloadable)?;
            next_id += 1;
            if let Some(err) = loaded.get("error") {
                let msg = err
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("session/load failed");
                return Err(AcpOpenError::Unloadable(format!("{label}: {msg}")));
            }
            loaded
        } else {
            let created = Self::acp_rpc(
                label,
                stdin,
                reader,
                next_id,
                "session/new",
                json!({"cwd": cwd, "mcpServers": mcp_servers}),
            )
            .await
            .map_err(AcpOpenError::Transport)?;
            next_id += 1;
            created
        };
        if let Some(err) = session_reply.get("error") {
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("ACP session setup failed");
            return Err(format!("{label}: {msg}").into());
        }
        if let Some(new_id) = session_reply
            .pointer("/result/sessionId")
            .and_then(Value::as_str)
        {
            session.adopt(new_id);
        }
        let Some(sid) = session.id.clone() else {
            return Err(format!("{label} did not return a sessionId").into());
        };
        match kind {
            CliKind::Devin => {
                let _ = Self::acp_rpc(
                    label,
                    stdin,
                    reader,
                    next_id,
                    "session/set_mode",
                    json!({"sessionId": sid, "modeId": "bypass"}),
                )
                .await?;
                next_id += 1;
            }
            CliKind::Antigravity => {
                let model = profile.model.trim();
                if !model.is_empty() {
                    let _ = Self::acp_rpc(
                        label,
                        stdin,
                        reader,
                        next_id,
                        "session/set_model",
                        json!({"sessionId": sid, "modelId": model}),
                    )
                    .await;
                    next_id += 1;
                }
            }
            CliKind::ClaudeCode => {}
        }
        if let Some(effort) = Self::effort_arg(profile) {
            let has_thought = session_reply
                .pointer("/result/configOptions")
                .and_then(Value::as_array)
                .is_some_and(|opts| {
                    opts.iter()
                        .any(|o| o.get("id").and_then(Value::as_str) == Some("thought_level"))
                });
            if has_thought {
                let _ = Self::acp_rpc(
                    label,
                    stdin,
                    reader,
                    next_id,
                    "session/set_config_option",
                    json!({"sessionId": sid, "configId": "thought_level", "value": effort}),
                )
                .await;
                next_id += 1;
            }
        }
        let supports_images = if kind == CliKind::Antigravity {
            init.pointer("/result/agentCapabilities/promptCapabilities/image")
                .and_then(Value::as_bool)
                .unwrap_or(true)
        } else {
            session_reply
                .pointer("/result/configOptions")
                .and_then(Value::as_array)
                .and_then(|opts| {
                    let model_opt = opts
                        .iter()
                        .find(|o| o.get("id").and_then(Value::as_str) == Some("model"))?;
                    let cur = model_opt.get("currentValue").and_then(Value::as_str)?;
                    model_opt
                        .get("options")
                        .and_then(Value::as_array)?
                        .iter()
                        .find(|v| v.get("value").and_then(Value::as_str) == Some(cur))?
                        .pointer("/_meta/cognition.ai~1supportsImages")
                        .or_else(|| {
                            model_opt
                                .get("options")
                                .and_then(Value::as_array)?
                                .iter()
                                .find(|v| v.get("value").and_then(Value::as_str) == Some(cur))?
                                .get("_meta")?
                                .get("cognition.ai/supportsImages")
                        })
                        .and_then(Value::as_bool)
                })
                .unwrap_or_else(|| !Self::resolved_devin_model(profile).starts_with("swe-2"))
        };
        Ok((next_id.max(10), supports_images))
    }

    async fn spawn_cli(
        &self,
        profile: &InferenceProfileConfig,
        state: &HarnessState,
        mcp_url: &str,
        lines: &mpsc::UnboundedSender<CliLine>,
        generation: u64,
        session: &mut CliSession,
    ) -> Result<CliProcess, String> {
        let kind = session.kind;
        let label = kind.label();
        let mut reopened: Option<String> = None;
        let mut recovered = false;
        let mut transport_retries = 0;
        let (child, stdin, stderr, mut reader, account, acp_next_id, acp_supports_images) = loop {
            let prompt = self.cli_system_prompt(state, session);
            let account = kind.pooled_provider().and_then(crate::accounts::active);
            let mut cmd = match kind {
                CliKind::ClaudeCode => {
                    self.claude_command(profile, &prompt, mcp_url, session, account.as_deref())?
                }
                CliKind::Antigravity => {
                    self.antigravity_command(profile, &prompt, mcp_url, session)?
                }
                CliKind::Devin => {
                    self.devin_command(profile, &prompt, mcp_url, session, account.as_deref())?
                }
            };
            cmd.stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true);
            let mut child = cmd.spawn().map_err(|e| format!("start {label}: {e}"))?;
            let mut stdin = child
                .stdin
                .take()
                .ok_or(format!("{label} stdin unavailable"))?;
            let stdout = child
                .stdout
                .take()
                .ok_or(format!("{label} stdout unavailable"))?;
            let stderr = child.stderr.take();
            let mut reader = BufReader::new(stdout).lines();
            if !kind.is_acp() {
                break (child, stdin, stderr, reader, account, 10, true);
            }
            match self
                .handshake_acp(
                    kind,
                    profile,
                    mcp_url,
                    &mut stdin,
                    &mut reader,
                    session,
                    ACP_LOAD_TIMEOUT,
                )
                .await
            {
                Ok((next_id, images)) => {
                    break (child, stdin, stderr, reader, account, next_id, images);
                }
                Err(e) => {
                    let _ = child.start_kill();
                    drop(child);
                    if let Some(delay) = startup_retry(&e, transport_retries) {
                        transport_retries += 1;
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    reopened = Some(recover_unloadable(session, &mut recovered, e)?);
                }
            }
        };
        let err_task = tokio::spawn(async move {
            let mut tail = String::new();
            if let Some(stderr) = stderr {
                let mut err_reader = BufReader::new(stderr).lines();
                while let Ok(Some(line)) = err_reader.next_line().await {
                    tail.push_str(&line);
                    tail.push('\n');
                    if tail.len() > 4000 {
                        let cut = tail.ceil_char_boundary(tail.len() - 4000);
                        tail.drain(..cut);
                    }
                }
            }
            tail
        });
        let tx = lines.clone();
        tokio::spawn(async move {
            while let Ok(Some(line)) = reader.next_line().await {
                if let Ok(value) = serde_json::from_str::<Value>(&line) {
                    let _ = tx.send(CliLine::Event(generation, value));
                }
            }
            let tail = tokio::time::timeout(std::time::Duration::from_secs(2), err_task)
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or_default();
            let _ = tx.send(CliLine::Exited(generation, tail.trim().to_string()));
        });
        Ok(CliProcess {
            child,
            stdin,
            account,
            acp_next_id,
            acp_supports_images,
            reopened,
        })
    }

    pub async fn run_cli_agent(
        &self,
        profile: InferenceProfileConfig,
        initial_request: Option<String>,
        input_rx: mpsc::UnboundedReceiver<LoopInput>,
        factory: Option<ModelFactory>,
        sink: Option<StreamHandle>,
    ) -> Result<HarnessState, ToolError> {
        self.drive_cli(profile, initial_request, input_rx, factory, sink, false)
            .await
    }

    pub async fn run_cli_lane(
        &self,
        profile: InferenceProfileConfig,
        brief: String,
    ) -> Result<HarnessOutcome, ToolError> {
        let (input_tx, input_rx) = mpsc::unbounded_channel();
        let forward = self.config.lane_mailbox.clone().map(|mailbox| {
            let input_tx = input_tx.clone();
            tokio::spawn(async move {
                loop {
                    for text in mailbox.steering().await {
                        if input_tx.send(LoopInput::UserMessage(text)).is_err() {
                            return;
                        }
                    }
                }
            })
        });
        let state = self
            .drive_cli(profile, Some(brief), input_rx, None, None, true)
            .await;
        drop(input_tx);
        if let Some(forward) = forward {
            forward.abort();
        }
        let state = state?;
        if state.final_text.is_none() {
            let message = state
                .events
                .iter()
                .rev()
                .find_map(|e| match e {
                    HarnessEvent::ModelError { message } => Some(message.clone()),
                    _ => None,
                })
                .unwrap_or_else(|| "The CLI agent finished without a summary".to_string());
            return Err(ToolError::msg(message));
        }
        let closing = cli_closing(&state.events);
        Ok(HarnessOutcome {
            final_text: state.final_text,
            events: state.events,
            iterations: state.iterations,
            closing,
        })
    }

    async fn drive_cli(
        &self,
        profile: InferenceProfileConfig,
        initial_request: Option<String>,
        mut input_rx: mpsc::UnboundedReceiver<LoopInput>,
        factory: Option<ModelFactory>,
        sink: Option<StreamHandle>,
        once: bool,
    ) -> Result<HarnessState, ToolError> {
        let had_initial_request = initial_request.is_some();
        let mut state = self.load_or_initialize_state(initial_request).await?;
        let status_reset = once
            && (state.status == HarnessStatus::Failed
                || matches!(
                    state.why,
                    Some(StatusWhy::Reported | StatusWhy::Interrupted)
                ));
        if status_reset {
            transition(&mut state, HarnessStatus::Running, None);
        }
        let (lane_tx, mut lane_rx) = mpsc::unbounded_channel::<LaneResult>();
        let (progress_tx, mut progress_rx) =
            mpsc::unbounded_channel::<crate::lanes::LaneProgress>();
        let lanes_enabled = !once && self.config.allow_lane_control && factory.is_some();
        let had_interrupted_lanes = state
            .lanes
            .iter()
            .any(|lane| lane.status == LaneStatus::Running);
        let (lane_approval_tx, mut lane_approval_rx) =
            mpsc::unbounded_channel::<crate::lanes::LaneApprovalRequest>();
        let mut lanes = self
            .new_lane_manager(factory, lane_tx, progress_tx, &state)
            .with_approvals((!once).then_some(lane_approval_tx));
        let mut lane_approvals: std::collections::VecDeque<crate::lanes::LaneApprovalRequest> =
            std::collections::VecDeque::new();
        let mut lane_prompt_shown = false;
        if had_interrupted_lanes {
            lanes.resume_interrupted();
        }
        let (watch_tx, mut watch_rx) = mpsc::unbounded_channel::<WatchEvent>();
        let mut watches = WatchManager::new(self.context.workspace_root().to_path_buf(), watch_tx);
        watches.restore(&state.watches);
        let mut vars = LoopVars::default();
        let meta_defs = self.cli_meta_definitions(once, lanes_enabled);
        let meta_names: Vec<String> = meta_defs.iter().map(|d| d.name.clone()).collect();
        let mut internal_tools = self.tools.definitions();
        if self.tools.custom_dir().is_some() {
            internal_tools.push(custom_tool_definition());
        }
        internal_tools.extend(meta_defs);
        let mut bridge_mode = self.tool_mode();
        let (bridge_tools, mut script_tools) = crate::code_mode::runner::seat_tools(
            self.seat_role(!once),
            internal_tools.clone(),
            bridge_mode,
        );
        let mut advertised_tools = script_tools.clone();
        let inner_log: InnerLog = Default::default();
        let kind = CliKind::of(&profile.provider);
        let guide = tool_guide(kind, &bridge_tools, &script_tools);
        let steers: SteerQueue = Default::default();
        let served: ServedResults = Default::default();
        let (mut mcp_url, mut mcp_rx, mut mcp_tx) = start_mcp_server(
            bridge_tools,
            steers.clone(),
            served.clone(),
            true,
            kind.sync_wait(),
        )
        .await
        .map_err(ToolError::msg)?;
        let (line_tx, mut line_rx) = mpsc::unbounded_channel::<CliLine>();
        let mut process: Option<CliProcess> = None;
        let mut account_limit: Option<i64> = None;
        let mut error_class: Option<crate::routing::ErrorClass> = None;
        let mut assistant_error: Option<String> = None;
        let mut generation = 0u64;
        let session_key = self.session_id().unwrap_or_else(|| "main".to_string());
        let mut session = CliSession::open(kind, &session_key, self.config.resume);
        let mut last_mode_line = String::new();
        let mut last_task_note = String::new();
        let mut last_vault_line = String::new();
        let mut compaction = CliCompaction::Idle;
        let mut compact_wanted = false;
        let mut save_at: Option<tokio::time::Instant> = None;
        let mut memory_saving = false;
        let mut after_compaction: Option<String> = None;
        let mut mode_notice: Option<String> = None;
        let mut need_snapshot = !session.started || session.synced == 0;
        let mut cli_window: u64 = 0;
        if matches!(kind, CliKind::Antigravity | CliKind::Devin) {
            session.tool_guide = guide;
        }
        let mut parse = CliParse {
            served,
            envelope_marker: crate::antigravity::envelope_marker(&mcp_url),
            // A compaction can happen across a restart, so measure from the saved size.
            prev_prompt_tokens: if kind.is_acp() { session.tokens } else { 0 },
            ..Default::default()
        };
        let mut pending_approval: Option<McpCall> = None;
        let mut pending_vault = false;
        let mut pending_custom: Option<crate::agent_tools::CustomTool> = None;
        let mut approval_index = 0usize;
        let streak: StreakCell = Default::default();
        let asking = std::sync::atomic::AtomicUsize::new(0);
        let mut running: FuturesUnordered<
            std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>>,
        > = FuturesUnordered::new();
        let mut outbox: Vec<String> = Vec::new();
        let mut report_nudges = 0usize;
        let mut held_envelopes: Vec<(String, Option<DecisionSource>)> = Vec::new();
        let mut last_heard = tokio::time::Instant::now();
        let mut stall_restarts = 0u8;
        let mut deferred: Vec<(u64, McpCall)> = Vec::new();
        // Until then the CLI may not have saved the last result it was given.
        let mut result_settles = last_heard;
        let is_desk_inbox = crate::session::is_inbox_session_id(&session_key);
        let mut desk_cap = super::desk_cap::DeskCap::default();
        if is_desk_inbox {
            self.mark_desk_cap_pressure(&session_key, false);
        }

        if state.status == HarnessStatus::Running
            && let Some(text) = state.messages.iter().rev().find_map(|m| match m {
                HarnessMessage::User { content, .. } => Some(content.clone()),
                _ => None,
            })
        {
            if had_initial_request {
                self.note_turn_start();
            }
            outbox.push(text);
        }
        if had_initial_request || status_reset || had_interrupted_lanes {
            self.persist(&mut state, &lanes).await?;
        }

        loop {
            if state.status == HarnessStatus::Running {
                lane_prompt_shown = false;
            }
            if state.status.is_parked() {
                stall_restarts = 0;
            }
            if compact_wanted
                && compaction == CliCompaction::Idle
                && state.status.is_parked()
                && state.pending_question.is_none()
                && pending_approval.is_none()
                && outbox.is_empty()
            {
                compact_wanted = false;
                if session.started && session.id.is_some() {
                    state.compacting = true;
                    transition(&mut state, HarnessStatus::Running, None);
                    state.events.push(HarnessEvent::SystemDecision {
                        step: "history_compaction_pass".to_string(),
                        reasoning:
                            "Saving working state to memory, then compacting the conversation."
                                .to_string(),
                    });
                    let save = self.compaction_save_prompt();
                    state.reflected_events = Some(state.events.len());
                    save_at = None;
                    match save {
                        Some(prompt) => {
                            compaction = CliCompaction::Saving;
                            outbox.push(prompt);
                        }
                        None => {
                            compaction = CliCompaction::Compacting;
                            outbox.push(format!("{COMMAND_MARK}{}", self.compact_command()));
                        }
                    }
                    self.persist(&mut state, &lanes).await?;
                }
            }
            if !lane_prompt_shown
                && pending_approval.is_none()
                && state.pending_question.is_none()
                && state.status.is_parked()
                && outbox.is_empty()
                && let Some(request) = lane_approvals.front()
            {
                state.events.push(HarnessEvent::ApprovalRequest {
                    tool_name: request.tool_name.clone(),
                    summary: format!("lane «{}» · {}", request.lane, request.summary),
                    index: 1,
                    total: lane_approvals.len(),
                    title: None,
                    reason: None,
                    rule: None,
                    command: None,
                });
                transition(
                    &mut state,
                    HarnessStatus::WaitingForInput,
                    Some(StatusWhy::Approval),
                );
                lane_prompt_shown = true;
                self.persist(&mut state, &lanes).await?;
            }
            if state.status.is_parked()
                && compaction == CliCompaction::Idle
                && !compact_wanted
                && pending_approval.is_none()
                && state.pending_question.is_none()
                && outbox.is_empty()
                && !state.queued_inputs.is_empty()
            {
                let held = self.take_admitted_queued(&mut state);
                for (i, item) in held.into_iter().enumerate() {
                    let QueuedInput { text, source, .. } = item;
                    if i == 0 {
                        self.accept_user_message_with_source(
                            &mut state,
                            &mut vars,
                            text.clone(),
                            source,
                        )
                        .await;
                        let message = match state.messages.last() {
                            Some(HarnessMessage::User { content, .. }) => content.clone(),
                            _ => text,
                        };
                        outbox.push(message);
                    } else {
                        let steered = super::steer_message(&text);
                        state.messages.push(HarnessMessage::directed_user(
                            steered.clone(),
                            source.and_then(|source| source.human_direction),
                        ));
                        Self::note_human_wait(&mut state, &text, true);
                        state.events.push(HarnessEvent::Steer { text });
                        self.bump_activity();
                        outbox.push(steered);
                    }
                }
                self.persist(&mut state, &lanes).await?;
            }

            if !outbox.is_empty() {
                if session.started && session.synced > 0 {
                    let len = state.messages.len();
                    let prior_end = len.saturating_sub(outbox.len());
                    let rewritten = session.synced > len
                        || (!session.mark.is_empty()
                            && transcript_mark(&state.messages, session.synced) != session.mark);
                    let away = !rewritten && prior_end > session.synced;
                    let behind = away
                        && handoff(&state.messages[session.synced..prior_end], false)
                            .is_some_and(|h| h.dropped > 0);
                    let threshold = self
                        .config
                        .context_window_tokens
                        .saturating_mul(self.config.compact_at_pct.clamp(1, 100) as u64)
                        / 100;
                    let full = kind == CliKind::ClaudeCode
                        && (away || once)
                        && threshold > 0
                        && session.tokens >= threshold;
                    let lost = !rewritten
                        && !behind
                        && !full
                        && kind == CliKind::ClaudeCode
                        && process.is_none()
                        && session.id.as_deref().is_some_and(|id| {
                            claude_transcript_lost(self.context.workspace_root(), id)
                        });
                    if rewritten || behind || full || lost {
                        if let Some(mut p) = process.take() {
                            let _ = p.child.start_kill();
                        }
                        generation += 1;
                        session.restart();
                        state.last_prompt_tokens = 0;
                        need_snapshot = true;
                        last_task_note.clear();
                        last_vault_line.clear();
                        state.events.push(HarnessEvent::SystemDecision {
                            step: "runtime_reseeded".to_string(),
                            reasoning: if rewritten {
                                format!("This session's history was rewound or compacted elsewhere, so {} starts a fresh conversation from it.", kind.label())
                            } else if lost {
                                format!("{}'s saved conversation is missing or empty, so it starts a fresh conversation from this session's history.", kind.label())
                            } else if behind {
                                format!("{} missed more than a catch-up can carry, so it starts a fresh conversation from this session's history.", kind.label())
                            } else {
                                format!("{}'s own conversation was near its context limit, so it starts a fresh one from this session's history.", kind.label())
                            },
                        });
                        self.persist(&mut state, &lanes).await?;
                    }
                }
                let wanted = self.tool_mode();
                if wanted != bridge_mode && running.is_empty() && pending_approval.is_none() {
                    let (bridge, scripts) = crate::code_mode::runner::seat_tools(
                        self.seat_role(!once),
                        internal_tools.clone(),
                        wanted,
                    );
                    let notice = crate::code_mode::runner::switch_notice(wanted, &bridge);
                    let guide = tool_guide(kind, &bridge, &scripts);
                    if let Ok((url, rx, tx)) = start_mcp_server(
                        bridge,
                        steers.clone(),
                        parse.served.clone(),
                        true,
                        kind.sync_wait(),
                    )
                    .await
                    {
                        let full_notice = if kind.is_acp() {
                            session.tool_guide = guide.clone();
                            format!("{notice}\n\n{guide}")
                        } else {
                            notice
                        };
                        mcp_url = url;
                        mcp_rx = rx;
                        mcp_tx = tx;
                        parse.envelope_marker = crate::antigravity::envelope_marker(&mcp_url);
                        advertised_tools = scripts.clone();
                        script_tools = scripts;
                        bridge_mode = wanted;
                        mode_notice = Some(full_notice);
                        if let Some(mut p) = process.take() {
                            let _ = p.child.start_kill();
                        }
                        state.events.push(HarnessEvent::SystemDecision {
                            step: "tool_mode".to_string(),
                            reasoning: format!(
                                "Tools switched to {} mode.",
                                crate::code_mode::mode::label(wanted)
                            ),
                        });
                    }
                }
                if let (Some(prov), Some(p)) = (kind.pooled_provider(), process.as_mut())
                    && p.account != crate::accounts::active(prov)
                {
                    let _ = p.child.start_kill();
                    process = None;
                }
                if process.is_none() {
                    generation += 1;
                    account_limit = None;
                    error_class = None;
                    assistant_error = None;
                    match self
                        .spawn_cli(
                            &profile,
                            &state,
                            &mcp_url,
                            &line_tx,
                            generation,
                            &mut session,
                        )
                        .await
                    {
                        Ok(mut p) => {
                            session.started = true;
                            if let Some(reason) = p.reopened.take() {
                                state.last_prompt_tokens = 0;
                                need_snapshot = true;
                                last_task_note.clear();
                                last_vault_line.clear();
                                state.events.push(HarnessEvent::SystemDecision {
                                    step: "runtime_reseeded".to_string(),
                                    reasoning: format!(
                                        "{} could not reopen its saved conversation ({reason}), so it starts a fresh conversation from this session's history.",
                                        kind.label()
                                    ),
                                });
                            }
                            process = Some(p);
                        }
                        Err(error) => {
                            outbox.clear();
                            state
                                .events
                                .push(HarnessEvent::ModelError { message: error });
                            transition(&mut state, HarnessStatus::Failed, Some(StatusWhy::Fatal));
                            self.persist(&mut state, &lanes).await?;
                            if once {
                                break;
                            }
                        }
                    }
                }
                if let Some(p) = process.as_mut() {
                    if session_key == crate::lead::SESSION_ID {
                        let mode = format!(
                            "{} {}",
                            crate::mission_autonomy::clock_line(),
                            crate::mission_autonomy::mode_line()
                        );
                        if mode != last_mode_line
                            && let Some(first) = outbox.first_mut()
                        {
                            *first =
                                format!("<system-reminder>{mode}</system-reminder>\n\n{first}");
                            last_mode_line = mode;
                        }
                    }
                    let prior_end = state.messages.len().saturating_sub(outbox.len());
                    let fresh = session.synced == 0;
                    if prior_end > session.synced.max(1)
                        && let Some(context) =
                            handoff(&state.messages[session.synced.max(1)..prior_end], fresh)
                        && let Some(first) = outbox.first_mut()
                    {
                        *first = format!("{}{first}", context.text);
                    }
                    let note = crate::coordination_tools::task_awareness(&self.context);
                    let mut reminder: Vec<String> = after_compaction.take().into_iter().collect();
                    if need_snapshot {
                        need_snapshot = false;
                        reminder.push(self.workspace_snapshot(kind, &profile, bridge_mode));
                    }
                    reminder.extend(mode_notice.take());
                    reminder.extend(session.due_rules(&state.messages));
                    if note != last_task_note {
                        reminder.push(if note.is_empty() {
                            "You have no open task now.".to_string()
                        } else {
                            note.clone()
                        });
                        last_task_note = note;
                    }
                    let names = crate::vault::Vault::load().names();
                    let vault_line = if names.is_empty() {
                        String::new()
                    } else {
                        format!(
                            "Vault secrets usable as $NAME in bash (values are hidden from you): {}",
                            names.join(", ")
                        )
                    };
                    if vault_line != last_vault_line {
                        reminder.push(if vault_line.is_empty() {
                            "The vault is empty now.".to_string()
                        } else {
                            vault_line.clone()
                        });
                        last_vault_line = vault_line;
                    }
                    if !reminder.is_empty()
                        && let Some(first) =
                            outbox.iter_mut().find(|t| !t.starts_with(COMMAND_MARK))
                    {
                        *first = format!(
                            "<system-reminder>{}</system-reminder>\n\n{first}",
                            reminder.join("\n\n")
                        );
                    }
                    last_heard = tokio::time::Instant::now();
                    if desk_cap.under_pressure() {
                        self.mark_desk_cap_pressure(&session_key, false);
                    }
                    desk_cap.reset();
                    let mut write_ok = true;
                    if kind.is_acp() {
                        let combined = std::mem::take(&mut outbox)
                            .into_iter()
                            .map(|t| {
                                t.strip_prefix(COMMAND_MARK)
                                    .map(str::to_string)
                                    .unwrap_or(t)
                            })
                            .collect::<Vec<_>>()
                            .join("\n\n");
                        let sid = session.id.clone().unwrap_or_default();
                        let req_id = p.acp_next_id;
                        p.acp_next_id += 1;
                        parse.active_prompt_id = Some(req_id);
                        let line = json!({
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "method": "session/prompt",
                            "params": {
                                "sessionId": sid,
                                "prompt": devin_prompt_blocks(&combined, p.acp_supports_images),
                            }
                        });
                        let sent = p.stdin.write_all(format!("{line}\n").as_bytes()).await;
                        if sent.is_err() || p.stdin.flush().await.is_err() {
                            write_ok = false;
                            state.events.push(HarnessEvent::ModelError {
                                message: format!("{} stopped accepting input", kind.label()),
                            });
                            transition(
                                &mut state,
                                HarnessStatus::Failed,
                                Some(StatusWhy::ProcessExited),
                            );
                            process = None;
                        }
                    } else {
                        for text in std::mem::take(&mut outbox) {
                            let text = match text.strip_prefix(COMMAND_MARK) {
                                Some(command) => command.to_string(),
                                None if kind == CliKind::ClaudeCode
                                    && text.trim_start().starts_with('/') =>
                                {
                                    format!(" {}", text.trim_start())
                                }
                                None => text,
                            };
                            let line = user_line_with_attachments(kind, &text);
                            let sent = p.stdin.write_all(format!("{line}\n").as_bytes()).await;
                            if sent.is_err() || p.stdin.flush().await.is_err() {
                                write_ok = false;
                                state.events.push(HarnessEvent::ModelError {
                                    message: format!("{} stopped accepting input", kind.label()),
                                });
                                transition(
                                    &mut state,
                                    HarnessStatus::Failed,
                                    Some(StatusWhy::ProcessExited),
                                );
                                process = None;
                                break;
                            }
                        }
                    }
                    if write_ok {
                        let rules = rules_mark(&writing_rules(&state.messages));
                        if session.rules != rules {
                            session.rules = rules;
                            session.save();
                        }
                        session.mark_synced(
                            &state.messages,
                            state.compactions,
                            parse.context_size(kind, &state),
                        );
                    }
                }
            }

            let held = self.parking.held();
            // A call outlives its hold, but not the turn that made it.
            deferred.retain(|(made_in, _)| *made_in == generation && process.is_some());
            if !held {
                for (_, call) in deferred.drain(..) {
                    let _ = mcp_tx.send(call);
                }
            }
            let asked = asking.load(std::sync::atomic::Ordering::Acquire);
            let at_boundary = running.len() == asked
                && compaction == CliCompaction::Idle
                && (asked > 0
                    || pending_approval.is_some()
                    || tokio::time::Instant::now() >= result_settles);
            if held && at_boundary {
                self.persist(&mut state, &lanes).await?;
            }
            self.parking.at_boundary(&input_rx, at_boundary);
            self.parking.park(
                &input_rx,
                state.status.is_parked()
                    && state.queued_inputs.is_empty()
                    && state.pending_question.is_none()
                    && running.is_empty()
                    && outbox.is_empty()
                    && !compact_wanted
                    && compaction == CliCompaction::Idle
                    && !memory_saving
                    && pending_approval.is_none(),
            );
            tokio::select! {
                _ = tokio::time::sleep_until(last_heard + CLI_STALL_AFTER), if deferred.is_empty() && cli_stall_watched(&state, process.is_some(), !running.is_empty()) => {
                    self.parking.wake().await;
                    if let Some(mut p) = process.take() {
                        let _ = p.child.start_kill();
                    }
                    generation += 1;
                    let mins = CLI_STALL_AFTER.as_secs() / 60;
                    match stall_action(stall_restarts, kind) {
                        StallAction::Restart => {
                            stall_restarts = 1;
                            state.events.push(HarnessEvent::SystemDecision {
                                step: "runtime_restarted".to_string(),
                                reasoning: format!(
                                    "{} went silent for {mins} minutes mid-turn, so it was restarted and asked to carry on.",
                                    kind.label()
                                ),
                            });
                            outbox.push(
                                "Carry on from where you stopped. Your last tool results are above; do not repeat completed work."
                                    .to_string(),
                            );
                            self.persist(&mut state, &lanes).await?;
                        }
                        StallAction::Fail => {
                            if let Ok(mut queue) = steers.lock() {
                                queue.clear();
                            }
                            if let Some(s) = sink.as_ref() {
                                StreamBuffer::clear(s);
                            }
                            let message = if stall_restarts >= 1 {
                                format!(
                                    "{} went silent for {mins} minutes twice in a row, so it was stopped. Send a message to carry on.",
                                    kind.label()
                                )
                            } else {
                                format!(
                                    "{} went silent for {mins} minutes mid-turn, so it was stopped. Send a message to carry on.",
                                    kind.label()
                                )
                            };
                            state.events.push(HarnessEvent::ModelError { message });
                            transition(&mut state, HarnessStatus::Failed, Some(StatusWhy::GaveUp));
                            self.persist(&mut state, &lanes).await?;
                            if once {
                                break;
                            }
                        }
                    }
                }
                _ = tokio::time::sleep_until(save_at.unwrap_or_else(tokio::time::Instant::now)), if save_at.is_some() && state.status.is_parked() && outbox.is_empty() && lanes.active_count() == 0 => {
                    self.parking.wake().await;
                    save_at = None;
                    if super::memory_reflection::reflection_scope(&state).is_some()
                        && session.started
                        && session.id.is_some()
                        && let Some(prompt) = self.idle_memory_prompt()
                    {
                        memory_saving = true;
                        transition(&mut state, HarnessStatus::Running, None);
                        state.events.push(HarnessEvent::SystemDecision {
                            step: "idle_memory_save".to_string(),
                            reasoning: "Saving what this conversation learned to memory while you're away.".to_string(),
                        });
                        outbox.push(prompt);
                        self.persist(&mut state, &lanes).await?;
                    }
                }
                input = input_rx.recv() => {
                    self.parking.wake().await;
                    let Some(input) = input else { break };
                    save_at = None;
                    let (input, source) = input.unwrap_source();
                    let Some(input)=self.checklist_input(&state,input, pending_approval.is_none() && !lane_prompt_shown && process.is_some()) else {continue};
                    match input {
                        LoopInput::DrainQueue {id,item,receipt} => self.receive_drain(&mut state,id,item,receipt),
                        LoopInput::UserMessage(text) | LoopInput::Answer(text) => {
                            let text = text.trim().to_string();
                            if text.is_empty() {
                                continue;
                            }
                            if state.pending_question.is_some() && is_held_envelope(&text) {
                                held_envelopes.push((text, source));
                                continue;
                            }
                            self.note_received(source.as_ref());
                            crate::coordination::envelope_consumed(self.session_id().as_deref(), &text);
                            if state.pending_question.is_some() {
                                let mid_turn = state.status == HarnessStatus::Running && process.is_some();
                                transition(&mut state, HarnessStatus::WaitingForInput, Some(StatusWhy::Question));
                                self.accept_user_message_with_source(&mut state, &mut vars, text.clone(), source).await;
                                let answer = match state.messages.last() {
                                    Some(HarnessMessage::User { content, .. }) => content.clone(),
                                    _ => text,
                                };
                                if mid_turn && matches!(kind, CliKind::Antigravity | CliKind::Devin) {
                                    if let Ok(mut queue) = steers.lock() {
                                        queue.push(answer);
                                    }
                                } else {
                                    outbox.push(answer);
                                }
                            } else if state.status == HarnessStatus::Running {
                                Self::note_human_wait(&mut state, &text, true);
                                if !crate::envelope::is(&text, "daemon_restart") {
                                    state.events.push(HarnessEvent::Steer { text: text.clone() });
                                }
                                state.messages.push(HarnessMessage::directed_user(text.clone(), source.and_then(|s| s.human_direction)));
                                self.bump_activity();
                                if matches!(kind, CliKind::Antigravity | CliKind::Devin) && process.is_some() {
                                    if let Ok(mut queue) = steers.lock() {
                                        queue.push(text);
                                    }
                                } else {
                                    outbox.push(text);
                                }
                            } else {
                                self.note_turn_start();
                                self.accept_user_message_with_source(&mut state, &mut vars, text.clone(), source).await;
                                let message = match state.messages.last() {
                                    Some(HarnessMessage::User { content, .. }) => content.clone(),
                                    _ => text,
                                };
                                outbox.push(message);
                            }
                            if state.pending_question.is_none() {
                                for (held, source) in held_envelopes.drain(..) {
                                    self.note_received(source.as_ref());
                                    Self::note_human_wait(&mut state, &held, true);
                                    state.events.push(HarnessEvent::Steer { text: held.clone() });
                                    state.messages.push(HarnessMessage::directed_user(held.clone(), source.and_then(|s| s.human_direction)));
                                    outbox.push(held);
                                }
                            }
                            self.persist(&mut state, &lanes).await?;
                        }
                        LoopInput::Approve | LoopInput::ApproveAll | LoopInput::ApproveRule | LoopInput::Deny => {
                            if !self.answers_pending_approval(&state, source.as_ref()) {
                                continue;
                            }
                            let (by, via) = super::events::decision_origin(source.as_ref(), "");
                            let outcome = match input {
                                LoopInput::Approve | LoopInput::ApproveRule => "approved",
                                LoopInput::ApproveAll => "approved_all",
                                LoopInput::Deny => "denied",
                                _ => "denied",
                            };
                            if pending_approval.is_none() && lane_prompt_shown {
                                if let Some(request) = lane_approvals.pop_front() {
                                    self.record_decision(&mut state, "approval", outcome, None, &by, &via);
                                    let _ = request.reply.send(!matches!(input, LoopInput::Deny));
                                }
                                lane_prompt_shown = false;
                                if state.status == HarnessStatus::WaitingForInput && state.pending_question.is_none() {
                                    transition_turn_end(&mut state);
                                }
                                self.persist(&mut state, &lanes).await?;
                                continue;
                            }
                            let Some(call) = pending_approval.take() else { continue };
                            let granted = matches!(input, LoopInput::ApproveRule)
                                .then(|| Self::grant_pending_rule(&mut state))
                                .flatten();
                            self.record_decision_with_rule(&mut state, "approval", outcome, None, &by, &via, granted);
                            transition(&mut state, HarnessStatus::Running, None);
                            if matches!(input, LoopInput::ApproveAll) && !pending_vault {
                                state.approval_mode = ApprovalMode::Auto;
                            }
                            pending_vault = false;
                            let custom = pending_custom.take();
                            if !matches!(input, LoopInput::Deny)
                                && let (Some(tool), Some(dir)) = (custom.as_ref(), self.tools.custom_dir())
                            {
                                crate::agent_tools::approve(dir, tool);
                            }
                            if matches!(input, LoopInput::Deny) {
                                let _ = call.reply.send(error_result(
                                    "user_denied",
                                    "The user denied this action. Retrying it as-is would just meet the same answer, so adjust your approach or ask what they'd prefer.",
                                ));
                            } else {
                                running.push(Box::pin(self.execute_cli_call(call, &streak)));
                            }
                            self.persist(&mut state, &lanes).await?;
                        }
                        LoopInput::Interrupt => {
                            if let Some(mut p) = process.take() {
                                if kind.is_acp()
                                    && let Some(sid) = session.id.as_deref()
                                {
                                    let cancel = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/cancel",
                                        "params": { "sessionId": sid }
                                    });
                                    let _ = p.stdin.write_all(format!("{cancel}\n").as_bytes()).await;
                                    let _ = p.stdin.flush().await;
                                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                                }
                                let _ = p.child.start_kill();
                            }
                            parse.active_prompt_id = None;
                            parse.devin_text.clear();
                            parse.devin_tools.clear();
                            parse.tool_hashes.clear();
                            generation += 1;
                            running.clear();
                            // Already in history; left queued they'd fire after the next, unrelated turn.
                            if let Ok(mut queue) = steers.lock() {
                                queue.clear();
                            }
                            let (by, via) = super::events::decision_origin(source.as_ref(), "");
                            if pending_approval.take().is_some() || lane_prompt_shown {
                                self.record_outdated_approval(&mut state, &by, &via);
                                lane_prompt_shown = false;
                            }
                            self.record_outdated_question(&mut state, &by, &via);
                            state.pending_question = None;
                            super::events::cancel_lanes_for_interrupt(&mut state, &mut lanes);
                            if let Some(s) = sink.as_ref() {
                                StreamBuffer::clear(s);
                            }
                            transition(&mut state, HarnessStatus::Idle, Some(StatusWhy::Interrupted));
                            self.persist(&mut state, &lanes).await?;
                        }
                        LoopInput::SteerQueued(id) => {
                            let Some(item) = take_steerable_queued(&mut state, &id) else {
                                self.persist(&mut state, &lanes).await?;
                                continue;
                            };
                            let (text, source) = (item.text, item.source.or(source));
                            if state.status == HarnessStatus::Running && process.is_some() {
                                Self::note_human_wait(&mut state, &text, true);
                                if !crate::envelope::is(&text, "daemon_restart") {
                                    state.events.push(HarnessEvent::Steer { text: text.clone() });
                                }
                                state.messages.push(HarnessMessage::user(text.clone()));
                                self.bump_activity();
                                if matches!(kind, CliKind::Antigravity | CliKind::Devin) {
                                    if let Ok(mut queue) = steers.lock() {
                                        queue.push(text);
                                    }
                                } else {
                                    outbox.push(text);
                                }
                            } else {
                                if state.pending_question.is_some() {
                                    transition(&mut state, HarnessStatus::WaitingForInput, Some(StatusWhy::Question));
                                }
                                self.accept_user_message_with_source(&mut state, &mut vars, text.clone(), source).await;
                                let message = match state.messages.last() {
                                    Some(HarnessMessage::User { content, .. }) => content.clone(),
                                    _ => text,
                                };
                                outbox.push(message);
                            }
                            self.persist(&mut state, &lanes).await?;
                        }
                        LoopInput::Compact => {
                            if kind == CliKind::ClaudeCode {
                                compact_wanted = true;
                            } else {
                                // These runtimes compact on their own. Asking for it still
                                // refreshes what they may have lost.
                                session.forget_rules();
                                last_task_note.clear();
                                last_vault_line.clear();
                                need_snapshot = true;
                                state.events.push(HarnessEvent::SystemDecision {
                                    step: "rules_refreshed".to_string(),
                                    reasoning: format!(
                                        "{} compacts on its own when it runs low on room. The current writing rules go with the next message.",
                                        kind.label()
                                    ),
                                });
                                self.persist(&mut state, &lanes).await?;
                            }
                        }
                        LoopInput::ContinueLean => {
                            if let Some(text) = self.continue_lean(&mut state) {
                                if let Some(mut p) = process.take() {
                                    let _ = p.child.start_kill();
                                }
                                generation += 1;
                                session.restart();
                                session.mark_synced(&state.messages, state.compactions, 0);
                                let mut notice = text;
                                if let Some(nudge) = self.compaction_progress_nudge() {
                                    notice.push_str("\n\n");
                                    notice.push_str(&nudge);
                                }
                                after_compaction = Some(notice);
                                need_snapshot = true;
                                last_task_note.clear();
                                last_vault_line.clear();
                                if kind.is_acp() && !session.tool_guide.is_empty() {
                                    mode_notice = Some(format!(
                                        "Current tool mode: {} mode.\n\n{}",
                                        crate::code_mode::mode::label(bridge_mode),
                                        session.tool_guide
                                    ));
                                }
                            }
                            self.persist(&mut state, &lanes).await?;
                        }
                        LoopInput::SpawnLane(spec) => {
                            self.spawn_requested_lane(&mut state, &mut lanes, spec);
                            self.persist(&mut state, &lanes).await?;
                        }
                        LoopInput::CancelLane {
                            request_id,
                            lane_id,
                            reason,
                        } => {
                            if self.cancel_requested_lane(
                                &mut state,
                                &mut lanes,
                                &request_id,
                                &lane_id,
                                &reason,
                            ) {
                                self.persist(&mut state, &lanes).await?;
                            }
                        }
                        LoopInput::RetryLane {
                            request_id,
                            lane_id,
                        } => {
                            if self.retry_requested_lane(
                                &mut state,
                                &mut lanes,
                                &request_id,
                                &lane_id,
                            ) {
                                self.persist(&mut state, &lanes).await?;
                            }
                        }
                        other => {
                            let wrapped = match source {
                                Some(src) => other.with_decision_source(src),
                                None => other,
                            };
                            if self.apply_input(&mut state, wrapped) {
                                break;
                            }
                            self.persist(&mut state, &lanes).await?;
                        }
                    }
                }
                _ = self.parking.hold_changed(held) => {}
                _ = tokio::time::sleep_until(result_settles), if held && !at_boundary && tokio::time::Instant::now() < result_settles => {}
                line = line_rx.recv() => {
                    self.parking.wake().await;
                    let Some(line) = line else { continue };
                    match line {
                        CliLine::Event(g, event) if g == generation => {
                            last_heard = tokio::time::Instant::now();
                            result_settles = last_heard;
                            if kind.is_acp()
                                && event.get("id").is_some()
                                && event.get("method").is_some()
                            {
                                let reply = acp_server_request_reply(&event);
                                if let Some(p) = process.as_mut() {
                                    let _ = p.stdin.write_all(format!("{reply}\n").as_bytes()).await;
                                    let _ = p.stdin.flush().await;
                                }
                                continue;
                            }
                            if let Some(id) = event.get("conversation_id").and_then(Value::as_str)
                                && kind == CliKind::Antigravity
                            {
                                session.adopt(id);
                            }
                            if session.forking
                                && kind == CliKind::ClaudeCode
                                && event.get("type").and_then(Value::as_str) == Some("system")
                                && event.get("subtype").and_then(Value::as_str) == Some("init")
                                && let Some(id) = event.get("session_id").and_then(Value::as_str)
                            {
                                session.forking = false;
                                session.id = Some(id.to_string());
                                session.save();
                            }
                            if event.get("type").and_then(Value::as_str) == Some("system")
                                && event.get("subtype").and_then(Value::as_str) == Some("compact_boundary")
                            {
                                let meta = event.get("compact_metadata");
                                let tokens = |key: &str| meta.and_then(|m| m.get(key)).and_then(Value::as_u64).unwrap_or(0);
                                let trigger = meta.and_then(|m| m.get("trigger")).and_then(Value::as_str).unwrap_or("auto");
                                self.archive_cli_compaction(&mut state);
                                state.compactions += 1;
                                state.reflected_events = Some(state.events.len());
                                state.last_prompt_tokens = tokens("post_tokens");
                                state.events.push(HarnessEvent::SystemDecision {
                                    step: "history_compacted".to_string(),
                                    reasoning: format!(
                                        "Compacted the conversation ({trigger}) from {} to {} tokens.",
                                        tokens("pre_tokens"),
                                        tokens("post_tokens")
                                    ),
                                });
                                last_task_note.clear();
                                last_vault_line.clear();
                                need_snapshot = true;
                                if bridge_mode == crate::config::ToolMode::Code {
                                    mode_notice = Some(
                                        "Current tool mode: code mode (use `code` for scripted/batch calls, `bash`, `change_files`, `view_image`, `ask_user`, `custom_tool`, `calls`).".to_string()
                                    );
                                }
                                if let Some(nudge) = self.compaction_progress_nudge() {
                                    after_compaction = Some(match after_compaction.take() {
                                        Some(prev) => format!("{prev}\n\n{nudge}"),
                                        None => nudge,
                                    });
                                }
                                self.persist(&mut state, &lanes).await?;
                                session.mark_synced(&state.messages, state.compactions, tokens("post_tokens"));
                            }
                            let final_before = state.final_text.clone();
                            let (changed, finished) = match kind {
                                CliKind::ClaudeCode => (
                                    self.apply_cli_event(&mut state, &event, sink.as_ref(), &mut parse),
                                    event.get("type").and_then(Value::as_str) == Some("result"),
                                ),
                                CliKind::Antigravity | CliKind::Devin => {
                                    self.apply_devin_event(&mut state, &event, sink.as_ref(), &mut parse)
                                }
                            };
                            if std::mem::take(&mut parse.silent_compaction) {
                                session.forget_rules();
                                last_task_note.clear();
                                last_vault_line.clear();
                                need_snapshot = true;
                            }
                            if kind == CliKind::ClaudeCode
                                && event.get("type").and_then(Value::as_str) == Some("rate_limit_event")
                            {
                                let info = event.get("rate_limit_info");
                                let account = process.as_ref().and_then(|p| p.account.clone());
                                if let (Some(account), Some(snapshot)) = (account.as_deref(), state.rate_limit.as_ref())
                                    && (snapshot.primary.is_some() || snapshot.secondary.is_some())
                                {
                                    // A window or reset the event leaves out must not erase the account's known reset.
                                    let now = chrono::Utc::now().timestamp();
                                    let merge = |fresh: Option<crate::llm::RateLimitWindow>, known: Option<crate::llm::RateLimitWindow>| {
                                        match (fresh, known.filter(|w| w.resets_at > now)) {
                                            (Some(mut fresh), Some(known)) if fresh.resets_at <= 0 => {
                                                fresh.resets_at = known.resets_at;
                                                Some(fresh)
                                            }
                                            (fresh, known) => fresh.or(known),
                                        }
                                    };
                                    let known = crate::accounts::usage("claude-code", account).unwrap_or_default();
                                    let mut snapshot = snapshot.clone();
                                    snapshot.primary = merge(snapshot.primary, known.primary);
                                    snapshot.secondary = merge(snapshot.secondary, known.secondary);
                                    crate::accounts::record_usage("claude-code", account, &snapshot);
                                }
                                if info.and_then(|i| i.get("status")).and_then(Value::as_str) == Some("rejected") {
                                    let code = info.and_then(|i| i.get("errorCode")).and_then(Value::as_str);
                                    let resets_at = info
                                        .and_then(|i| i.get("resetsAt"))
                                        .and_then(Value::as_i64)
                                        .filter(|at| *at > 0)
                                        .or(account_limit.filter(|at| *at > 0));
                                    match crate::routing::classify_with_reset(
                                        Some(429), code, false, "", resets_at,
                                    ) {
                                        crate::routing::ErrorClass::Billing => error_class = Some(crate::routing::ErrorClass::Billing),
                                        crate::routing::ErrorClass::Limit => {
                                            if resets_at.is_some()
                                                && error_class == Some(crate::routing::ErrorClass::Billing)
                                            {
                                                error_class = None;
                                            }
                                            account_limit = Some(resets_at.unwrap_or(0));
                                        }
                                        class => error_class = Some(class),
                                    }
                                }
                            }
                            if kind == CliKind::ClaudeCode
                                && event.get("type").and_then(Value::as_str) == Some("assistant")
                            {
                                assistant_error = event.get("error").and_then(Value::as_str).map(str::to_string);
                            }
                            if kind == CliKind::ClaudeCode
                                && event.get("type").and_then(Value::as_str) == Some("assistant")
                                && let Some(code) = event.get("error").and_then(Value::as_str)
                                && let class @ (crate::routing::ErrorClass::Billing | crate::routing::ErrorClass::Auth) =
                                    crate::routing::classify_with_reset(
                                        None,
                                        Some(code),
                                        false,
                                        "",
                                        account_limit.filter(|at| *at > 0),
                                    )
                            {
                                error_class = Some(class);
                            }
                            if kind == CliKind::Devin
                                && let Some(hint) = crate::devin::quota_exhausted_hint(&event)
                            {
                                account_limit = Some(hint);
                            }
                            if finished
                                && kind == CliKind::ClaudeCode
                                && event.get("is_error").and_then(Value::as_bool) == Some(true)
                                && error_class.is_none()
                            {
                                let status = event.get("api_error_status").and_then(Value::as_u64).map(|s| s as u16);
                                let code = event
                                    .get("error")
                                    .and_then(Value::as_str)
                                    .or(assistant_error.as_deref())
                                    .filter(|code| *code != "unknown");
                                if status.is_some() || code.is_some() {
                                    match crate::routing::classify_with_reset(
                                        status,
                                        code,
                                        false,
                                        "",
                                        account_limit.filter(|at| *at > 0),
                                    ) {
                                        crate::routing::ErrorClass::Limit => account_limit = account_limit.or(Some(0)),
                                        class => error_class = Some(class),
                                    }
                                }
                            }
                            let turn_errored = match kind {
                                CliKind::ClaudeCode => event.get("is_error").and_then(Value::as_bool) == Some(true),
                                CliKind::Devin | CliKind::Antigravity => event.get("error").is_some(),
                            };
                            if finished
                                && turn_errored
                                && error_class.is_none()
                                && let Some(prov) = kind.pooled_provider()
                                && let Some(hint) = account_limit
                                && let Some(from) = process.as_ref().and_then(|p| p.account.clone())
                            {
                                let until = crate::accounts::reset_for(prov, &from, Some(hint));
                                if let Some(next) = crate::accounts::rotate(prov, &from, until) {
                                    if matches!(state.events.last(), Some(HarnessEvent::ModelError { .. })) {
                                        state.events.pop();
                                    }
                                    state.final_text = final_before.clone();
                                    state.events.push(HarnessEvent::SystemDecision {
                                        step: "account_switched".to_string(),
                                        reasoning: format!(
                                            "{} account {} reached its usage limit (resets {}), so this continues on {}.",
                                            kind.label(),
                                            crate::accounts::label(prov, &from),
                                            crate::routing::reset_label(until),
                                            crate::accounts::label(prov, &next),
                                        ),
                                    });
                                    if let Some(mut p) = process.take() {
                                        let _ = p.child.start_kill();
                                    }
                                    generation += 1;
                                    transition(&mut state, HarnessStatus::Running, None);
                                    outbox.push("The last turn stopped at a usage limit before it finished. Pick up where it stopped and finish it.".to_string());
                                    self.persist(&mut state, &lanes).await?;
                                    continue;
                                }
                                if hint <= 0 {
                                    account_limit = crate::accounts::usage(prov, &from)
                                        .as_ref()
                                        .and_then(crate::accounts::exhausted_until)
                                        .or(account_limit);
                                }
                            }
                            if finished && turn_errored {
                                let why = match (error_class.take(), account_limit) {
                                    (Some(class @ (crate::routing::ErrorClass::Billing | crate::routing::ErrorClass::Auth)), _) => Some(class.why(None)),
                                    (None, Some(hint)) => Some(StatusWhy::Limit { resets_at: (hint > 0).then_some(hint) }),
                                    _ => None,
                                };
                                if let Some(why) = why
                                    && state.status == HarnessStatus::Idle
                                {
                                    transition(&mut state, why.status(), Some(why));
                                }
                            }
                            if finished {
                                error_class = None;
                                assistant_error = None;
                                account_limit = None;
                                if let Some(usage) = event.get("modelUsage").and_then(Value::as_object) {
                                    cli_window = usage
                                        .values()
                                        .filter_map(|m| m.get("contextWindow").and_then(Value::as_u64))
                                        .max()
                                        .unwrap_or(cli_window);
                                }
                                if parse.devin_window > 0 {
                                    cli_window = parse.devin_window;
                                }
                                match compaction {
                                    CliCompaction::Saving => {
                                        state.final_text = final_before.clone();
                                        transition(&mut state, HarnessStatus::Running, None);
                                        compaction = CliCompaction::Compacting;
                                        outbox.push(format!("{COMMAND_MARK}{}", self.compact_command()));
                                    }
                                    CliCompaction::Compacting => {
                                        state.final_text = final_before.clone();
                                        state.compacting = false;
                                        compaction = CliCompaction::Idle;
                                        if state.status == HarnessStatus::Running {
                                            transition_turn_end(&mut state);
                                        }
                                    }
                                    CliCompaction::Idle => {
                                        if !memory_saving && state.pending_question.is_none() {
                                            self.emit_turn_changes(&mut state, &mut vars).await;
                                        }
                                        if self.config.memory_enabled && self.context.lane_origin().is_none() {
                                            self.tidy_memory();
                                        }
                                        if memory_saving {
                                            memory_saving = false;
                                            state.reflected_events = Some(state.events.len());
                                        } else if !once
                                            && self.config.memory_enabled
                                            && self.config.memory_reflect
                                            && self.context.lane_origin().is_none()
                                            && self.context.owner() == "main"
                                            && self.context.agent_id().is_none()
                                        {
                                            save_at = Some(tokio::time::Instant::now() + kind.memory_save_after());
                                        }
                                        let window = match cli_window {
                                            0 => self.config.context_window_tokens,
                                            reported => reported.min(self.config.context_window_tokens.max(1)),
                                        };
                                        let threshold = window.saturating_mul(self.config.compact_at_pct.clamp(1, 100) as u64) / 100;
                                        if !once
                                            && kind == CliKind::ClaudeCode
                                            && threshold > 0
                                            && state.last_prompt_tokens >= threshold
                                        {
                                            compact_wanted = true;
                                        }
                                    }
                                }
                                session.mark_synced(&state.messages, state.compactions, parse.context_size(kind, &state));
                                if state.pending_question.is_some() {
                                    transition(&mut state, HarnessStatus::WaitingForInput, Some(StatusWhy::Question));
                                }
                                if kind == CliKind::Antigravity {
                                    crate::antigravity::refresh_quota_if_stale(300);
                                }
                                let leftover: Vec<String> = steers.lock().map(|mut q| std::mem::take(&mut *q)).unwrap_or_default();
                                if !leftover.is_empty() {
                                    outbox.push(leftover.join("\n\n"));
                                    transition(&mut state, HarnessStatus::Running, None);
                                }
                                if std::mem::take(&mut parse.retry_pending) && state.pending_question.is_none() {
                                    outbox.push("Your last turn ended with no response. Carry on from where you left off.".to_string());
                                    transition(&mut state, HarnessStatus::Running, None);
                                }
                            }
                            if !parse.calls.is_empty() {
                                let model = if profile.model.trim().is_empty() { "default" } else { profile.model.trim() };
                                let owner = self.context.durable_session_id().map(str::to_string).unwrap_or_else(|| session_key.clone());
                                for usage in std::mem::take(&mut parse.calls) {
                                    crate::usage_ledger::record(&owner, &profile.provider, model, &usage);
                                }
                            }
                            if changed {
                                self.persist(&mut state, &lanes).await?;
                            }
                            if once && finished {
                                // The CLI has ended its turn, so nothing will read the results
                                // of calls still in flight (an MCP call whose connection
                                // dropped never resolves); waiting on them hangs the lane.
                                if !running.is_empty() {
                                    running = Default::default();
                                }
                                // A lane finishes through terminate_loop; a turn that ends
                                // without it is a stall, so ask before reporting it done.
                                if outbox.is_empty()
                                    && self.context.lane_origin().is_some()
                                    && state.status != HarnessStatus::Failed
                                    && state.pending_question.is_none()
                                    && report_nudges < LANE_REPORT_NUDGES
                                {
                                    report_nudges += 1;
                                    state.messages.push(HarnessMessage::user(lane_report_nudge()));
                                    outbox.push(lane_report_nudge());
                                    transition(&mut state, HarnessStatus::Running, None);
                                    self.persist(&mut state, &lanes).await?;
                                }
                                // Steering that arrived during the turn still gets its turn.
                                if outbox.is_empty() {
                                    break;
                                }
                            }
                        }
                        CliLine::Exited(g, stderr) if g == generation => {
                            process = None;
                            if state.status == HarnessStatus::Running {
                                let message = if stderr.is_empty() {
                                    format!("{} exited before finishing the turn", kind.label())
                                } else {
                                    format!("{} exited: {stderr}", kind.label())
                                };
                                state.events.push(HarnessEvent::ModelError { message });
                                transition(&mut state, HarnessStatus::Failed, Some(StatusWhy::ProcessExited));
                                self.persist(&mut state, &lanes).await?;
                            }
                            if once {
                                break;
                            }
                        }
                        _ => {}
                    }
                }
                Some(request) = lane_approval_rx.recv() => {self.parking.wake().await; lane_approvals.push_back(request)},
                Some(result) = lane_rx.recv() => {
                    self.parking.wake().await;
                    self.inject_lane_result(&mut state, &mut lanes, &result);
                    self.wake_with_last_message(&mut state, &mut outbox);
                    self.persist(&mut state, &lanes).await?;
                }
                Some(progress) = progress_rx.recv() => {
                    self.parking.wake().await;
                    lanes.record_progress(&progress);
                    if progress.kind == "message" {
                        self.inject_lane_message(&mut state, &lanes, &progress);
                        self.wake_with_last_message(&mut state, &mut outbox);
                    }
                    self.persist(&mut state, &lanes).await?;
                }
                Some(event) = watch_rx.recv() => {
                    self.parking.wake().await;
                    self.inject_watch_event(&mut state, &mut watches, &event);
                    self.wake_with_last_message(&mut state, &mut outbox);
                    self.persist(&mut state, &lanes).await?;
                }
                call = mcp_rx.recv() => {
                    self.parking.wake().await;
                    let Some(mut call) = call else { continue };
                    last_heard = tokio::time::Instant::now();
                    if !call.inner && self.parking.held() {
                        deferred.push((generation, call));
                        continue;
                    }
                    result_settles = last_heard + RESULT_SETTLE;
                    if is_desk_inbox && !call.inner {
                        let review_active = crate::review_limits::active(&self.context)
                            .ok()
                            .flatten()
                            .is_some();
                        match desk_cap.on_call_in_review(&call.name, &call.arguments, review_active) {
                            super::desk_cap::CapStep::Run => {}
                            super::desk_cap::CapStep::RunWithWarning => {
                                self.mark_desk_cap_pressure(&session_key, true);
                                let warn = super::desk_cap::SOFT_WARNING.to_string();
                                state.messages.push(HarnessMessage::user(warn.clone()));
                                if kind.is_acp() && process.is_some() {
                                    if let Ok(mut queue) = steers.lock() {
                                        queue.push(warn);
                                    }
                                } else {
                                    outbox.push(warn);
                                }
                            }
                            super::desk_cap::CapStep::Block(message) => {
                                let _ = call.reply.send(error_result("desk_turn_cap", &message));
                                continue;
                            }
                        }
                    }
                    if !call.inner
                        && let Some(nudge) = self.note_tool_round()
                    {
                        state.messages.push(HarnessMessage::user(nudge.clone()));
                        if kind.is_acp() && process.is_some() {
                            if let Ok(mut queue) = steers.lock() {
                                queue.push(nudge);
                            }
                        } else {
                            outbox.push(nudge);
                        }
                    }
                    if let Ok(mut log) = inner_log.lock() {
                        state.events.append(&mut log);
                    }
                    if call.inner {
                        self.lane_progress(
                            "tool_call",
                            super::dispatch::tool_activity_text(&call.name, &call.arguments),
                        );
                        state.events.push(HarnessEvent::ToolCall {
                            tool_name: call.name.clone(),
                            arguments: call.arguments.clone(),
                        });
                    }
                    if call.name == "custom_tool" {
                        if !advertised_tools.iter().any(|d| d.name == "custom_tool") {
                            let available: Vec<&str> =
                                advertised_tools.iter().map(|d| d.name.as_str()).collect();
                            let hint = self.unknown_tool_hint();
                            let _ = call.reply.send(error_result(
                                "unknown_tool",
                                &format!(
                                    "`custom_tool` isn't a tool in this session.{hint} Tools you have: {}.",
                                    available.join(", ")
                                ),
                            ));
                            continue;
                        }
                        call.name = call.arguments.get("name").and_then(Value::as_str).unwrap_or("").to_string();
                        call.arguments = call.arguments.get("arguments").cloned().unwrap_or_else(|| json!({}));
                    } else {
                        let Some(advertised) = advertised_tools.iter().find(|d| d.name == call.name) else {
                            let available: Vec<&str> =
                                advertised_tools.iter().map(|d| d.name.as_str()).collect();
                            let hint = self.unknown_tool_hint();
                            let _ = call.reply.send(error_result(
                                "unknown_tool",
                                &format!(
                                    "`{}` isn't a tool in this session.{hint} Tools you have: {}.",
                                    call.name,
                                    available.join(", ")
                                ),
                            ));
                            continue;
                        };
                        let surface_name = call.name.clone();
                        let uses_op = crate::surface::uses_op(&surface_name, &call.arguments);
                        match crate::surface::lower_for_advertised(
                            &surface_name,
                            &call.arguments,
                            advertised,
                        ) {
                            Ok(Some((internal_name, internal_args))) => {
                                call.surface_name = Some(surface_name);
                                call.uses_op = uses_op;
                                call.name = internal_name;
                                call.arguments = internal_args;
                            }
                            Ok(None) => {}
                            Err(message) => {
                                let _ = call.reply.send(error_result("invalid_arguments", &message));
                                continue;
                            }
                        }
                    }
                    let custom = self
                        .tools
                        .custom_dir()
                        .filter(|_| self.tools.is_custom(&call.name))
                        .and_then(|dir| crate::agent_tools::prepare(dir, &call.name, &call.arguments));
                    let custom = match custom {
                        Some(Err(message)) => {
                            let _ = call.reply.send(error_result("invalid_arguments", &format!("{}: {message}", call.name)));
                            continue;
                        }
                        Some(Ok(custom)) => Some(custom),
                        None => None,
                    };
                    if let Some(custom) = custom {
                        let gated = custom.needs_first_approval || !custom.vault.is_empty();
                        if gated && once {
                            match self.config.lane_approval.clone() {
                                Some(route) => {
                                    let summary = crate::agent_tools::approval_summary(&custom);
                                    let first = custom.needs_first_approval.then(|| custom.tool.clone());
                                    running.push(Box::pin(self.lane_gated_call(call, route, summary, first, &streak, &asking)));
                                }
                                None => {
                                    let _ = call.reply.send(error_result(
                                        "custom_tool_needs_approval",
                                        &format!("The custom tool `{}` needs the user's approval to run (it's new, or uses vault secrets), which isn't available in this run. Report that it needs approving, so it runs on the main thread.", call.name),
                                    ));
                                }
                            }
                        } else if !gated
                            && state.approval_mode == ApprovalMode::Manual
                            && let Some(label) = super::allow_rules::covering(&state.allow_rules, &call.name, &call.arguments, true)
                        {
                            Self::record_rule_decision(&mut state, &call.name, crate::agent_tools::approval_summary(&custom), label);
                            self.persist(&mut state, &lanes).await?;
                            running.push(Box::pin(self.execute_cli_call(call, &streak)));
                        } else if gated || state.approval_mode == ApprovalMode::Manual {
                            if pending_approval.take().is_some() || lane_prompt_shown {
                                self.record_outdated_approval(&mut state, "human", "app");
                                lane_prompt_shown = false;
                            }
                            approval_index += 1;
                            state.events.push(HarnessEvent::ApprovalRequest {
                                tool_name: call.name.clone(),
                                summary: crate::agent_tools::approval_summary(&custom),
                                index: approval_index,
                                total: approval_index,
                                title: super::allow_rules::title(&call.name, &call.arguments),
                                reason: super::allow_rules::reason(&call.arguments),
                                rule: (!gated)
                                    .then(|| super::allow_rules::offer(&call.name, &call.arguments, true))
                                    .flatten(),
                                command: None,
                            });
                            let waiting_on = if gated { StatusWhy::Vault } else { StatusWhy::Approval };
                            transition(&mut state, HarnessStatus::WaitingForInput, Some(waiting_on));
                            pending_vault = gated;
                            pending_custom = custom.needs_first_approval.then(|| custom.tool.clone());
                            pending_approval = Some(call);
                            self.persist(&mut state, &lanes).await?;
                        } else {
                            running.push(Box::pin(self.execute_cli_call(call, &streak)));
                        }
                        continue;
                    }
                    match call.name.as_str() {
                        "calls_list" => {
                            let _ = call.reply.send(crate::code_mode::runner::list_calls(&call.arguments, &state.events));
                        }
                        "calls_retry" if !call.inner => {
                            match crate::code_mode::runner::retry_target(&call.arguments, &state.events) {
                                Ok((name, arguments)) => {
                                    call.name = name;
                                    call.arguments = arguments;
                                    call.surface_name = None;
                                    call.uses_op = false;
                                    let _ = mcp_tx.send(call);
                                }
                                Err(error) => {
                                    let _ = call.reply.send(error);
                                }
                            }
                        }
                        name if crate::code_mode::runner::is_code_tool(name) => {
                            if call.inner {
                                let _ = call.reply.send(error_result("not_in_code", &format!("`{name}` cannot run inside code.")));
                                continue;
                            }
                            let tool = call.name.clone();
                            let session = self.session_id().unwrap_or_else(|| "main".to_string());
                            let tools = script_tools.clone();
                            let mut exec = CliExec {
                                calls: mcp_tx.clone(),
                                log: inner_log.clone(),
                                workspace: self.context.current_dir(),
                            };
                            running.push(Box::pin(async move {
                                let mut value = crate::code_mode::runner::execute(&tool, &call.arguments, &session, &tools, &mut exec).await;
                                let look = value.pointer("/data/path").and_then(Value::as_str).and_then(|p| self.context.resolve_workspace_path(p).ok());
                                if let (Some(path), Some(object)) = (look, value.as_object_mut()) {
                                    object.insert(IMAGE_PATH_KEY.to_string(), json!(path.display().to_string()));
                                }
                                let _ = call.reply.send(value);
                            }));
                        }
                        "ask_user" => match parse_ask_user(&call.arguments) {
                            Ok(questions) => {
                                self.record_outdated_question(&mut state, "human", "app");
                                state.pending_question = Some(questions.clone());
                                state.events.push(HarnessEvent::UserQuestion { questions });
                                let _ = call.reply.send(json!({
                                    "schema_version": 1,
                                    "status": "success",
                                    "data": {
                                        "asked": true,
                                        "note": "The question is on the user's screen. End your turn now: make no more tool calls and don't guess the answer. Their reply arrives as your next message, starting with <answer>.",
                                    }
                                }));
                                self.persist(&mut state, &lanes).await?;
                            }
                            Err(message) => {
                                let _ = call.reply.send(error_result("invalid_arguments", &message));
                            }
                        },
                        "terminate_loop" if once => {
                            let summary = call
                                .arguments
                                .get("summary")
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_string);
                            let Some(summary) = summary else {
                                let _ = call.reply.send(error_result(
                                    "invalid_arguments",
                                    "`terminate_loop` needs a non-empty `summary` of what you did and found.",
                                ));
                                continue;
                            };
                            let mut data = call.arguments.as_object().cloned().unwrap_or_default();
                            data.insert("summary".into(), Value::String(summary.clone()));
                            let _ = call.reply.send(json!({
                                "schema_version": 1,
                                "status": "success",
                                "data": {"received": true, "note": "Report received; this run is finished."}
                            }));
                            state.final_text = Some(summary);
                            state.events.push(HarnessEvent::ToolResult {
                                tool_name: "terminate_loop".into(),
                                result: Value::Object(data),
                            });
                            transition(&mut state, HarnessStatus::Idle, Some(StatusWhy::Reported));
                            self.persist(&mut state, &lanes).await?;
                            // The report is the end of the run: in-flight calls and the
                            // CLI's own end of turn are not waited on.
                            break;
                        }
                        name if meta_names.iter().any(|m| m == name) => {
                            let (mut value, _) = self.dispatch_meta(&mut state, &mut lanes, &mut watches, name, &call.arguments);
                            if value.get("status").and_then(Value::as_str) == Some("error") {
                                let surface = call.surface_name.as_deref().unwrap_or(name);
                                let schema = self.internal_tool_schema(name);
                                value = super::dispatch::enrich_error_result(
                                    value,
                                    surface,
                                    name,
                                    call.uses_op,
                                    schema.as_ref(),
                                    false,
                                );
                            }
                            let _ = call.reply.send(value);
                            self.persist(&mut state, &lanes).await?;
                        }
                        "bash" if !vault_names(&call.arguments).is_empty() => {
                            let names = vault_names(&call.arguments).join(", ");
                            if once {
                                match self.config.lane_approval.clone() {
                                    Some(route) => {
                                        let summary = format!(
                                            "⚠ uses vault secret(s) [{names}] — {}",
                                            super::prompts::approval_summary("bash", &call.arguments)
                                        );
                                        running.push(Box::pin(self.lane_gated_call(call, route, summary, None, &streak, &asking)));
                                    }
                                    None => {
                                        let _ = call.reply.send(error_result(
                                            "vault_needs_confirmation",
                                            &format!("Using vault secret(s) [{names}] requires user confirmation, which isn't available in a delegated/headless run. Report that this step needs the secret, so it's done on the main thread where the user can approve it."),
                                        ));
                                    }
                                }
                                continue;
                            }
                            if pending_approval.take().is_some() || lane_prompt_shown {
                                self.record_outdated_approval(&mut state, "human", "app");
                                lane_prompt_shown = false;
                            }
                            approval_index += 1;
                            state.events.push(HarnessEvent::ApprovalRequest {
                                tool_name: "bash".to_string(),
                                summary: format!(
                                    "⚠ uses vault secret(s) [{names}] — {}",
                                    super::prompts::approval_summary("bash", &call.arguments)
                                ),
                                index: approval_index,
                                total: approval_index,
                                title: super::allow_rules::title("bash", &call.arguments),
                                reason: super::allow_rules::reason(&call.arguments),
                                rule: None,
                                command: None,
                            });
                            transition(&mut state, HarnessStatus::WaitingForInput, Some(StatusWhy::Vault));
                            pending_approval = Some(call);
                            pending_vault = true;
                            pending_custom = None;
                            self.persist(&mut state, &lanes).await?;
                        }
                        name if state.approval_mode == ApprovalMode::Manual
                            && MUTATING_TOOLS.contains(&name)
                            && super::allow_rules::covers(&state.allow_rules, name, &call.arguments, false) =>
                        {
                            let summary = super::prompts::approval_summary(name, &call.arguments);
                            let label = super::allow_rules::covering(&state.allow_rules, name, &call.arguments, false)
                                .unwrap_or_default();
                            Self::record_rule_decision(&mut state, name, summary, label);
                            self.persist(&mut state, &lanes).await?;
                            running.push(Box::pin(self.execute_cli_call(call, &streak)));
                        }
                        name if state.approval_mode == ApprovalMode::Manual && MUTATING_TOOLS.contains(&name) => {
                            if pending_approval.take().is_some() || lane_prompt_shown {
                                self.record_outdated_approval(&mut state, "human", "app");
                                lane_prompt_shown = false;
                            }
                            approval_index += 1;
                            state.events.push(HarnessEvent::ApprovalRequest {
                                tool_name: name.to_string(),
                                summary: super::prompts::approval_summary(name, &call.arguments),
                                index: approval_index,
                                total: approval_index,
                                title: super::allow_rules::title(name, &call.arguments),
                                reason: super::allow_rules::reason(&call.arguments),
                                rule: super::allow_rules::offer(name, &call.arguments, false),
                                command: super::prompts::shell_command(name, &call.arguments),
                            });
                            transition(&mut state, HarnessStatus::WaitingForInput, Some(StatusWhy::Approval));
                            pending_approval = Some(call);
                            // A request this one replaced must not be approved along with it.
                            pending_vault = false;
                            pending_custom = None;
                            self.persist(&mut state, &lanes).await?;
                        }
                        _ => running.push(Box::pin(self.execute_cli_call(call, &streak))),
                    }
                }
                Some(()) = running.next(), if !running.is_empty() => {
                    self.parking.wake().await;
                    last_heard = tokio::time::Instant::now();
                    result_settles = last_heard + RESULT_SETTLE;
                    if let Ok(mut log) = inner_log.lock() {
                        state.events.append(&mut log);
                    }
                    let tripped = streak.lock().ok().and_then(|mut s| s.tripped.take());
                    if let Some((tool, count)) = tripped {
                        if let Some(mut p) = process.take() {
                            let _ = p.child.start_kill();
                        }
                        generation += 1;
                        running.clear();
                        outbox.clear();
                        if let Ok(mut queue) = steers.lock() {
                            queue.clear();
                        }
                        if let Some(s) = sink.as_ref() {
                            StreamBuffer::clear(s);
                        }
                        let message = format!(
                            "Stopped: `{tool}` failed {count} times in a row with identical arguments. Send a message to carry on."
                        );
                        state.events.push(HarnessEvent::SystemDecision {
                            step: "stopped_repeating_failure".to_string(),
                            reasoning: message.clone(),
                        });
                        state.events.push(HarnessEvent::ModelError { message });
                        transition(&mut state, HarnessStatus::Failed, Some(StatusWhy::GaveUp));
                        self.persist(&mut state, &lanes).await?;
                        if once {
                            break;
                        }
                    }
                }
            }
        }
        if let Some(mut p) = process.take() {
            let _ = p.child.start_kill();
        }
        if pending_approval.take().is_some() || lane_prompt_shown {
            self.record_outdated_approval(&mut state, "human", "app");
            let _ = self.persist(&mut state, &lanes).await;
        }
        Ok(state)
    }

    fn wake_with_last_message(&self, state: &mut HarnessState, outbox: &mut Vec<String>) {
        if let Some(HarnessMessage::User { content, .. }) = state.messages.last() {
            outbox.push(content.clone());
        }
        if state.status.is_parked() {
            transition(state, HarnessStatus::Running, None);
        }
    }

    async fn lane_gated_call(
        &self,
        call: McpCall,
        route: crate::lanes::LaneApprovalRoute,
        summary: String,
        first_run: Option<crate::agent_tools::CustomTool>,
        streak: &StreakCell,
        asking: &std::sync::atomic::AtomicUsize,
    ) {
        let waiting = Asking::new(asking);
        let granted = route.ask(&call.name, &summary).await;
        self.parking.reopened().await;
        drop(waiting);
        if !granted {
            let _ = call.reply.send(error_result(
                "user_denied",
                "The user denied this action. Retrying it as-is would just meet the same answer, so adjust your approach, or report what you needed.",
            ));
            return;
        }
        if let (Some(tool), Some(dir)) = (first_run.as_ref(), self.tools.custom_dir()) {
            crate::agent_tools::approve(dir, tool);
        }
        self.execute_cli_call(call, streak).await;
    }

    async fn execute_cli_call(&self, call: McpCall, streak: &StreakCell) {
        let arguments = call.arguments.clone();
        let value = match self
            .tools
            .execute(&self.context, &call.name, call.arguments.clone())
            .await
        {
            Ok(mut result) if matches!(call.name.as_str(), "view_image" | "canvas_thumbnail") => {
                let resolved = result
                    .value
                    .pointer("/data/path")
                    .and_then(Value::as_str)
                    .and_then(|p| self.context.resolve_workspace_path(p).ok());
                if let (Some(path), Some(object)) = (resolved, result.value.as_object_mut()) {
                    object.insert(
                        IMAGE_PATH_KEY.to_string(),
                        json!(path.display().to_string()),
                    );
                }
                result.value
            }
            Ok(result) => {
                if let Some(surface) = call.surface_name.as_deref()
                    && result.value.get("status").and_then(Value::as_str) == Some("error")
                {
                    let schema = self.internal_tool_schema(&call.name);
                    super::dispatch::enrich_error_result(
                        result.value,
                        surface,
                        &call.name,
                        call.uses_op,
                        schema.as_ref(),
                        false,
                    )
                } else {
                    result.value
                }
            }
            Err(ToolError::UnknownTool(name)) => {
                let available: Vec<String> = self
                    .tools
                    .definitions()
                    .into_iter()
                    .map(|d| d.name)
                    .collect();
                let hint = self.unknown_tool_hint();
                error_result(
                    "unknown_tool",
                    &format!(
                        "`{name}` isn't a tool in this session.{hint} Tools you have: {}.",
                        available.join(", ")
                    ),
                )
            }
            Err(error) => {
                let text = error.to_string();
                let argument_error = matches!(
                    error,
                    ToolError::Json(_) | ToolError::InvalidArguments { .. }
                ) || [
                    "missing field",
                    "unknown field",
                    "invalid type",
                    "unknown variant",
                    "expected JSON object",
                ]
                .iter()
                .any(|marker| text.contains(marker));
                let schema = self
                    .tools
                    .definitions()
                    .into_iter()
                    .find(|d| argument_error && d.name == call.name)
                    .map(|d| d.input_schema);
                let empty = arguments.as_object().is_none_or(|o| o.is_empty());
                let message = match schema {
                    Some(schema) if empty => format!(
                        "Your call to `{name}` arrived with no arguments: the `arguments` object was missing or empty, so nothing reached the tool. If you call through a wrapper such as `mcp_call_tool`, the tool's own arguments go inside its nested `arguments` field, written out in full on every call, for example: {example}\nDo not resend the previous call unchanged. Schema of `{name}`: {schema}",
                        name = call.name,
                        example = empty_call_example(&call.name, &schema),
                    ),
                    Some(schema) => format!(
                        "{error}\nCall `{}` again with arguments matching this schema: {schema}",
                        call.name
                    ),
                    None => error.to_string(),
                };
                let mut failure = error.error_value();
                if let Some(object) = failure.get_mut("error").and_then(Value::as_object_mut) {
                    object.insert("message".into(), Value::String(message));
                    if object.get("code").and_then(Value::as_str) == Some("tool_execution_error") {
                        object.insert("code".into(), Value::String("tool_error".into()));
                    }
                }
                failure
            }
        };
        let mut value = value;
        let failed = value.get("error").is_some()
            || value.get("status").and_then(Value::as_str) == Some("error");
        let action = streak
            .lock()
            .map(|mut s| s.observe(&call.name, &arguments, failed))
            .unwrap_or(super::guards::FailStreakAction::Continue);
        let note = match action {
            super::guards::FailStreakAction::Warn(n) => Some(format!(
                "This exact call has now failed {n} times in a row with the same arguments; unchanged, it fails again."
            )),
            super::guards::FailStreakAction::Stop(n) => Some(format!(
                "Stopped: this exact call failed {n} times in a row. The turn is being ended; do not retry."
            )),
            super::guards::FailStreakAction::Continue => None,
        };
        if let (Some(note), Some(object)) = (note, value.as_object_mut()) {
            object.insert("loop_warning".to_string(), json!(note));
        }
        // The client hung up: the answer goes to the next wait, or in as steering.
        if let Err(unread) = call.reply.send(value)
            && call.name == "message_parent"
            && let Some(answer) = unread.pointer("/data/answer").and_then(Value::as_str)
            && let Some(mailbox) = &self.config.lane_mailbox
        {
            mailbox.push(answer.to_string());
        }
    }

    fn flush_devin_text(
        &self,
        state: &mut HarnessState,
        sink: Option<&StreamHandle>,
        parse: &mut CliParse,
    ) -> Option<String> {
        let text = std::mem::take(&mut parse.devin_text).trim().to_string();
        if text.is_empty() {
            return None;
        }
        if let Some(sink) = sink {
            StreamBuffer::clear(sink);
        }
        state.messages.push(HarnessMessage::Assistant {
            content: text.clone(),
            tool_calls: Vec::new(),
        });
        state.events.push(HarnessEvent::AssistantText {
            text: text.clone(),
            quiet: false,
        });
        self.lane_progress("model", super::step::MODEL_ACTIVITY_TEXT);
        Some(text)
    }

    fn apply_devin_event(
        &self,
        state: &mut HarnessState,
        event: &Value,
        sink: Option<&StreamHandle>,
        parse: &mut CliParse,
    ) -> (bool, bool) {
        if event.get("method").is_none()
            && let Some(id) = event.get("id").and_then(Value::as_u64)
        {
            let matches_active = match parse.active_prompt_id {
                Some(expected) => id == expected,
                None => id >= 10,
            };
            if !matches_active {
                return (false, false);
            }
            parse.active_prompt_id = None;
            if let Some(sink) = sink {
                StreamBuffer::clear(sink);
            }
            let flushed = self.flush_devin_text(state, sink, parse);
            parse.devin_tools.clear();
            parse.tool_names.clear();
            parse.tool_hashes.clear();
            state.iterations += 1;
            if let Some(err) = event.get("error") {
                let msg = err
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("Devin reported an error");
                let cancelled = msg.to_ascii_lowercase().contains("cancel");
                let retryable = err
                    .pointer("/data/cognition.ai~1retryable")
                    .and_then(Value::as_bool)
                    == Some(true);
                if retryable && !cancelled && !parse.retried {
                    parse.retried = true;
                    parse.retry_pending = true;
                } else if !cancelled {
                    parse.retried = false;
                    state.events.push(HarnessEvent::ModelError {
                        message: msg.to_string(),
                    });
                }
            } else if let Some(result) = event.get("result") {
                parse.retried = false;
                if parse.calls.is_empty()
                    && let Some(usage) = result.get("usage")
                {
                    let n = |k: &str| usage.get(k).and_then(Value::as_u64).unwrap_or(0);
                    let prompt = n("inputTokens");
                    let completion = n("outputTokens") + n("thoughtTokens");
                    if prompt > 0 || completion > 0 {
                        let cached = n("cachedReadTokens");
                        let created = n("cachedWriteTokens");
                        state.prompt_tokens += prompt;
                        state.completion_tokens += completion;
                        state.total_tokens += prompt + completion;
                        state.cache_read_tokens += cached;
                        state.last_prompt_tokens = prompt;
                        parse.calls.push(crate::llm::TokenUsage {
                            prompt_tokens: prompt,
                            completion_tokens: completion,
                            cache_read_tokens: cached,
                            cache_creation_tokens: created,
                            ..Default::default()
                        });
                    }
                }
                let final_text = flushed.or_else(|| {
                    state.events.iter().rev().find_map(|e| match e {
                        HarnessEvent::AssistantText { text, .. } if !text.trim().is_empty() => {
                            Some(text.clone())
                        }
                        _ => None,
                    })
                });
                if let Some(text) = final_text {
                    state.final_text = Some(text);
                }
            }
            if state.status == HarnessStatus::Running {
                transition_turn_end(state);
            }
            return (true, true);
        }

        if event.get("method").and_then(Value::as_str) != Some("session/update") {
            return (false, false);
        }
        let Some(update) = event.pointer("/params/update") else {
            return (false, false);
        };
        let meta = update.get("_meta").unwrap_or(&Value::Null);
        match update.get("sessionUpdate").and_then(Value::as_str) {
            Some("agent_thought_chunk") => {
                if state.status.is_parked() {
                    transition(state, HarnessStatus::Running, None);
                }
                if let (Some(delta), Some(sink)) = (
                    update.pointer("/content/text").and_then(Value::as_str),
                    sink,
                ) && !delta.is_empty()
                {
                    StreamBuffer::append_thinking(sink, delta);
                }
                (false, false)
            }
            Some("agent_message_chunk") => {
                if state.status.is_parked() {
                    transition(state, HarnessStatus::Running, None);
                }
                if let Some(delta) = update.pointer("/content/text").and_then(Value::as_str)
                    && !delta.is_empty()
                {
                    parse.devin_text.push_str(delta);
                    if let Some(sink) = sink {
                        StreamBuffer::append(sink, delta);
                    }
                }
                (false, false)
            }
            Some("usage_update") => {
                if meta.get("cognition.ai/subagent_context").is_some() {
                    return (false, false);
                }
                if let Some(size) = update
                    .get("size")
                    .and_then(Value::as_u64)
                    .filter(|s| *s > 0)
                {
                    parse.devin_window = size;
                }
                let n = |k: &str| meta.get(k).and_then(Value::as_u64).unwrap_or(0);
                let prompt = n("cognition.ai/inputTokens");
                let used = update.get("used").and_then(Value::as_u64).unwrap_or(0);
                parse.note_context_size(if used > 0 { used } else { prompt });
                let completion = n("cognition.ai/outputTokens") + n("cognition.ai/thoughtTokens");
                let cached = n("cognition.ai/cachedReadTokens");
                let created = n("cognition.ai/cachedWriteTokens");
                if prompt > 0 || completion > 0 {
                    state.prompt_tokens += prompt;
                    state.completion_tokens += completion;
                    state.total_tokens += prompt + completion;
                    state.cache_read_tokens += cached;
                    state.last_prompt_tokens = prompt;
                    parse.calls.push(crate::llm::TokenUsage {
                        prompt_tokens: prompt,
                        completion_tokens: completion,
                        cache_read_tokens: cached,
                        cache_creation_tokens: created,
                        ..Default::default()
                    });
                    return (true, false);
                }
                (false, false)
            }
            Some("tool_call") => {
                if meta.get("cognition.ai/eventType").and_then(Value::as_str)
                    == Some("hook_execution")
                {
                    return (false, false);
                }
                let mut changed = self.flush_devin_text(state, sink, parse).is_some();
                let call_id = update
                    .get("toolCallId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let raw_name = meta
                    .get("cognition.ai/toolName")
                    .and_then(Value::as_str)
                    .or_else(|| meta.get("cognition.ai/mcpToolName").and_then(Value::as_str))
                    .or_else(|| {
                        meta.get("cognition.ai/inferenceToolName")
                            .and_then(Value::as_str)
                    })
                    .or_else(|| update.get("name").and_then(Value::as_str))
                    .unwrap_or("tool");
                let mut raw_input = update
                    .get("rawInput")
                    .or_else(|| update.get("args"))
                    .cloned()
                    .unwrap_or(Value::Null);
                let is_meta_list = matches!(
                    raw_name,
                    "mcp_list_tools"
                        | "mcp_list_servers"
                        | "mcp_read_resource"
                        | "list_resources"
                        | "read_resource"
                );
                let agy_internal_read = raw_name == "view_file"
                    && raw_input
                        .get("AbsolutePath")
                        .and_then(Value::as_str)
                        .is_some_and(|p| p.contains("/.gemini/antigravity-cli/"));
                let (mcp, name, arguments) = if let Some(stripped) = raw_name
                    .strip_prefix(MCP_PREFIX)
                    .or_else(|| raw_name.strip_prefix(crate::antigravity::ACP_TOOL_PREFIX))
                {
                    if let Some(obj) = raw_input.as_object_mut() {
                        obj.remove("toolSummary");
                    }
                    let (n, a) = unwrap_custom(stripped.to_string(), raw_input);
                    (true, n, a)
                } else if raw_name == "mcp_call_tool" || raw_name == "call_mcp_tool" {
                    let inner = raw_input
                        .get("tool_name")
                        .or_else(|| raw_input.get("ToolName"))
                        .and_then(Value::as_str)
                        .unwrap_or("tool")
                        .to_string();
                    let args = raw_input
                        .get("arguments")
                        .or_else(|| raw_input.get("Arguments"))
                        .cloned()
                        .unwrap_or(Value::Null);
                    let (n, a) = unwrap_custom(inner, args);
                    (true, n, a)
                } else if raw_name == "view_file"
                    && let Some(path) = raw_input
                        .get("AbsolutePath")
                        .and_then(Value::as_str)
                        .filter(|p| {
                            !p.contains("/.gemini/antigravity-cli/")
                                && crate::antigravity::is_image(p)
                        })
                {
                    (false, "view_image".to_string(), json!({ "path": path }))
                } else {
                    (false, raw_name.to_string(), raw_input)
                };
                if agy_internal_read {
                    if !call_id.is_empty() {
                        parse.tool_names.insert(call_id, format!("__meta:{name}"));
                    }
                    return (changed, false);
                }
                if !call_id.is_empty() {
                    if mcp {
                        parse
                            .tool_hashes
                            .insert(call_id.clone(), hash_tool_args(&arguments));
                    }
                    parse.tool_names.insert(
                        call_id.clone(),
                        if is_meta_list {
                            format!("__meta:{name}")
                        } else if mcp {
                            format!("__mcp:{name}")
                        } else {
                            name.clone()
                        },
                    );
                }
                let quiet = is_meta_list || QUIET_TOOLS.contains(&name.as_str());
                if mcp && !quiet && parse.devin_tools.insert(call_id) {
                    self.lane_progress(
                        "tool_call",
                        super::dispatch::tool_activity_text(&name, &arguments),
                    );
                    self.presence("tool", &super::presence::tool_detail(&name, &arguments));
                    state.events.push(HarnessEvent::ToolCall {
                        tool_name: name,
                        arguments,
                    });
                    changed = true;
                }
                (changed, false)
            }
            Some("tool_call_update") => {
                if meta.get("cognition.ai/eventType").and_then(Value::as_str)
                    == Some("hook_execution")
                {
                    return (false, false);
                }
                let status = update.get("status").and_then(Value::as_str).unwrap_or("");
                if !matches!(status, "completed" | "failed") {
                    return (false, false);
                }
                let call_id = update
                    .get("toolCallId")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let recorded = parse
                    .tool_names
                    .get(call_id)
                    .cloned()
                    .unwrap_or_else(|| "tool".to_string());
                if recorded.starts_with("__meta:") {
                    return (false, false);
                }
                let (mcp, name) = match recorded.strip_prefix("__mcp:") {
                    Some(n) => (true, n.to_string()),
                    None => (false, recorded),
                };
                if QUIET_TOOLS.contains(&name.as_str()) {
                    return (false, false);
                }
                let text = update
                    .get("content")
                    .and_then(Value::as_array)
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(|item| {
                                item.pointer("/content/text")
                                    .and_then(Value::as_str)
                                    .or_else(|| item.get("text").and_then(Value::as_str))
                            })
                            .collect::<Vec<_>>()
                            .join("\n")
                    })
                    .filter(|s| !s.is_empty())
                    .or_else(|| {
                        update
                            .get("rawOutput")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    })
                    .unwrap_or_default();
                let hook_blocked = status == "failed"
                    && (text.contains("handled by snippet: call")
                        || text.contains("Only the snippet MCP server"));
                if hook_blocked {
                    return (false, false);
                }
                if !mcp && parse.devin_tools.insert(call_id.to_string()) {
                    state.events.push(HarnessEvent::ToolCall {
                        tool_name: name.clone(),
                        arguments: json!({}),
                    });
                }
                let own = if mcp {
                    let expected_hash = parse.tool_hashes.remove(call_id);
                    parse.served.lock().ok().and_then(|mut served| {
                        let q = served.get_mut(&name)?;
                        if let Some(h) = expected_hash
                            && let Some(pos) = q.iter().position(|(eh, _)| *eh == h)
                        {
                            return q.remove(pos).map(|(_, v)| v);
                        }
                        q.pop_front().map(|(_, v)| v)
                    })
                } else {
                    None
                };
                let result = if let Some(val) = own {
                    val
                } else if status == "failed" {
                    serde_json::from_str::<Value>(&text)
                        .ok()
                        .filter(|v| mcp && v.get("status").is_some())
                        .unwrap_or_else(|| {
                            error_result(
                                "tool_error",
                                if text.is_empty() {
                                    "tool failed"
                                } else {
                                    &text
                                },
                            )
                        })
                } else {
                    serde_json::from_str::<Value>(text.trim_start())
                        .ok()
                        .filter(|v| mcp && v.get("status").is_some())
                        .unwrap_or_else(|| json!({"schema_version": 1, "status": "success", "data": {"output": text}}))
                };
                state.events.push(HarnessEvent::ToolResult {
                    tool_name: name,
                    result,
                });
                (true, false)
            }
            _ => (false, false),
        }
    }

    fn apply_cli_event(
        &self,
        state: &mut HarnessState,
        event: &Value,
        sink: Option<&StreamHandle>,
        parse: &mut CliParse,
    ) -> bool {
        let tool_names = &mut parse.tool_names;
        match event.get("type").and_then(Value::as_str) {
            Some("stream_event") => {
                let n = |v: Option<&Value>, k: &str| {
                    v.and_then(|u| u.get(k))
                        .and_then(Value::as_u64)
                        .unwrap_or(0)
                };
                match event.pointer("/event/type").and_then(Value::as_str) {
                    Some("message_start") => {
                        let usage = event.pointer("/event/message/usage");
                        let prompt = n(usage, "input_tokens")
                            + n(usage, "cache_read_input_tokens")
                            + n(usage, "cache_creation_input_tokens");
                        parse.claude_call = Some(crate::llm::TokenUsage {
                            prompt_tokens: prompt,
                            completion_tokens: n(usage, "output_tokens"),
                            cache_read_tokens: n(usage, "cache_read_input_tokens"),
                            cache_creation_tokens: n(usage, "cache_creation_input_tokens"),
                            ..Default::default()
                        });
                    }
                    Some("message_delta") => {
                        let out = n(event.pointer("/event/usage"), "output_tokens");
                        if let Some(call) = parse.claude_call.as_mut()
                            && out > 0
                        {
                            call.completion_tokens = out;
                        }
                    }
                    Some("message_stop") => {
                        if let Some(mut call) = parse.claude_call.take() {
                            call.total_tokens = call.prompt_tokens + call.completion_tokens;
                            state.last_prompt_tokens = call.prompt_tokens;
                            parse.calls.push(call);
                        }
                    }
                    _ => {}
                }
                if let (Some(sink), Some(delta)) = (sink, event.pointer("/event/delta")) {
                    match delta.get("type").and_then(Value::as_str) {
                        Some("text_delta") => {
                            if let Some(text) = delta.get("text").and_then(Value::as_str) {
                                StreamBuffer::append(sink, text);
                            }
                        }
                        Some("thinking_delta") => {
                            if let Some(text) = delta.get("thinking").and_then(Value::as_str) {
                                StreamBuffer::append_thinking(sink, text);
                            }
                        }
                        _ => {}
                    }
                }
                false
            }
            Some("assistant") => {
                if state.status.is_parked() {
                    transition(state, HarnessStatus::Running, None);
                }
                let blocks = event
                    .pointer("/message/content")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let mut changed = false;
                for block in blocks {
                    match block.get("type").and_then(Value::as_str) {
                        Some("text") => {
                            let text = block
                                .get("text")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .trim()
                                .to_string();
                            if !text.is_empty() {
                                if let Some(sink) = sink {
                                    StreamBuffer::clear(sink);
                                }
                                state.messages.push(HarnessMessage::Assistant {
                                    content: text.clone(),
                                    tool_calls: Vec::new(),
                                });
                                state
                                    .events
                                    .push(HarnessEvent::AssistantText { text, quiet: false });
                                self.lane_progress("model", super::step::MODEL_ACTIVITY_TEXT);
                                changed = true;
                            }
                        }
                        Some("tool_use") => {
                            let raw = block.get("name").and_then(Value::as_str).unwrap_or("tool");
                            let (name, arguments) = unwrap_custom(
                                raw.strip_prefix(MCP_PREFIX).unwrap_or(raw).to_string(),
                                block.get("input").cloned().unwrap_or(Value::Null),
                            );
                            if let Some(id) = block.get("id").and_then(Value::as_str) {
                                tool_names.insert(id.to_string(), name.clone());
                            }
                            if !QUIET_TOOLS.contains(&name.as_str()) {
                                self.lane_progress(
                                    "tool_call",
                                    super::dispatch::tool_activity_text(&name, &arguments),
                                );
                                self.presence(
                                    "tool",
                                    &super::presence::tool_detail(&name, &arguments),
                                );
                                state.events.push(HarnessEvent::ToolCall {
                                    tool_name: name,
                                    arguments,
                                });
                                changed = true;
                            }
                        }
                        _ => {}
                    }
                }
                changed
            }
            Some("user") => {
                let blocks = event
                    .pointer("/message/content")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let mut changed = false;
                for block in blocks {
                    if block.get("type").and_then(Value::as_str) != Some("tool_result") {
                        continue;
                    }
                    let id = block
                        .get("tool_use_id")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let name = tool_names
                        .get(id)
                        .cloned()
                        .unwrap_or_else(|| "tool".to_string());
                    if QUIET_TOOLS.contains(&name.as_str()) {
                        continue;
                    }
                    let result = served_result_for_block(&parse.served, &name, &block)
                        .unwrap_or_else(|| tool_result_from_block(&block));
                    state.events.push(HarnessEvent::ToolResult {
                        tool_name: name,
                        result,
                    });
                    changed = true;
                }
                changed
            }
            Some("rate_limit_event") => {
                let windows = event.pointer("/rate_limit_info/unifiedWindows");
                let window = |key: &str, minutes: i64| {
                    windows
                        .and_then(|w| w.get(key))
                        .filter(|w| w.get("utilization").is_some_and(Value::is_number))
                        .map(|w| crate::llm::RateLimitWindow {
                            used_percent: w
                                .get("utilization")
                                .and_then(Value::as_f64)
                                .unwrap_or(0.0)
                                * 100.0,
                            window_minutes: minutes,
                            resets_at: w.get("resetsAt").and_then(Value::as_i64).unwrap_or(0),
                        })
                };
                let snapshot = crate::llm::RateLimitSnapshot {
                    primary: window("five_hour", 300),
                    secondary: window("seven_day", 10080),
                    label: None,
                };
                if (snapshot.primary.is_some() || snapshot.secondary.is_some())
                    && let Ok(body) = serde_json::to_string(&snapshot)
                {
                    let path = claude_rate_limits_path();
                    if let Some(dir) = path.parent() {
                        let _ = std::fs::create_dir_all(dir);
                    }
                    let _ = std::fs::write(path, body);
                }
                state.rate_limit = Some(snapshot);
                true
            }
            Some("result") => {
                if let Some(sink) = sink {
                    StreamBuffer::clear(sink);
                }
                let usage = event.get("usage").cloned().unwrap_or(Value::Null);
                let n = |k: &str| usage.get(k).and_then(Value::as_u64).unwrap_or(0);
                let prompt = n("input_tokens")
                    + n("cache_read_input_tokens")
                    + n("cache_creation_input_tokens");
                let completion = n("output_tokens");
                state.prompt_tokens += prompt;
                state.completion_tokens += completion;
                state.total_tokens += prompt + completion;
                state.cache_read_tokens += n("cache_read_input_tokens");
                state.iterations +=
                    event.get("num_turns").and_then(Value::as_u64).unwrap_or(1) as usize;
                let failed = event
                    .get("is_error")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if failed {
                    let message = event
                        .get("result")
                        .and_then(Value::as_str)
                        .or_else(|| event.get("subtype").and_then(Value::as_str))
                        .unwrap_or("Claude Code reported an error")
                        .to_string();
                    if matches!(state.events.last(), Some(HarnessEvent::AssistantText { text, .. }) if text.trim() == message.trim())
                    {
                        state.events.pop();
                        if matches!(state.messages.last(), Some(HarnessMessage::Assistant { content, tool_calls }) if tool_calls.is_empty() && content.trim() == message.trim())
                        {
                            state.messages.pop();
                        }
                    }
                    state.events.push(HarnessEvent::ModelError { message });
                } else if let Some(text) = event.get("result").and_then(Value::as_str) {
                    state.final_text = Some(text.to_string());
                }
                if state.status == HarnessStatus::Running {
                    transition_turn_end(state);
                }
                true
            }
            _ => false,
        }
    }
}

#[cfg(test)]
mod goal_tests {
    use super::*;

    #[test]
    fn a_claude_tool_result_keeps_its_structured_value_even_out_of_order() {
        let served: ServedResults = Default::default();
        let first = json!({"schema_version": 1, "status": "success", "data": {"stdout": "one", "exit_code": 0}});
        let second = json!({"schema_version": 1, "status": "success", "data": {"stdout": "two", "exit_code": 1}});
        served
            .lock()
            .unwrap()
            .entry("bash".into())
            .or_default()
            .extend([(0, first.clone()), (0, second.clone())]);
        let block = |v: &Value| json!({"type": "tool_result", "content": [{"type": "text", "text": crate::llm::render_tool_result(v)}]});
        assert_eq!(
            served_result_for_block(&served, "bash", &block(&second)),
            Some(second)
        );
        assert_eq!(
            served_result_for_block(&served, "bash", &block(&first)),
            Some(first)
        );
        let stray = json!({"type": "tool_result", "content": "plain text"});
        assert_eq!(served_result_for_block(&served, "bash", &stray), None);
        assert_eq!(
            tool_result_from_block(&stray)["data"]["output"],
            "plain text"
        );
    }

    #[test]
    fn claude_prompt_names_tools_by_their_callable_name() {
        let names = vec!["bash".to_string(), "delegate_task".to_string()];
        let text = "Use `bash` to read, `delegate_task` for lanes, `ls` for listing and `bash {background: true}` stays.";
        let out = prefix_tool_names(text, &names);
        assert!(out.contains("`mcp__snippet__bash` to read"));
        assert!(out.contains("`mcp__snippet__delegate_task` for lanes"));
        assert!(out.contains("`ls` for listing"));
        assert!(out.contains("`bash {background: true}`"));
        assert_eq!(
            prefix_tool_names(&out, &names),
            out.replace("mcp__snippet__mcp__snippet__", "mcp__snippet__")
        );
    }

    #[test]
    fn stall_watch_only_covers_a_silent_running_turn() {
        let running = HarnessState {
            status: HarnessStatus::Running,
            ..Default::default()
        };
        assert!(cli_stall_watched(&running, true, false));
        assert!(!cli_stall_watched(&running, false, false));
        assert!(!cli_stall_watched(&running, true, true));
        let idle = HarnessState {
            status: HarnessStatus::Idle,
            ..Default::default()
        };
        assert!(!cli_stall_watched(&idle, true, false));
    }
}

#[cfg(test)]
mod lane_progress_tests {
    use super::*;

    #[test]
    fn claude_tool_use_publishes_lane_progress() {
        let (tx, mut rx) = mpsc::unbounded_channel::<crate::lanes::LaneProgress>();
        let config = HarnessConfig {
            progress_tx: Some(tx),
            progress_id: Some("lane-1".into()),
            ..HarnessConfig::default()
        };
        let harness = CodingHarness::new(
            config,
            ToolRegistry::new(),
            ToolContext::new(std::env::temp_dir()).expect("ctx"),
        );
        let mut state = HarnessState::default();
        let mut parse = CliParse::default();
        let event = serde_json::json!({"type": "assistant", "message": {"content": [
            {"type": "text", "text": "Looking."},
            {"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "git log", "description": "Check lane progress"}}
        ]}});
        harness.apply_cli_event(&mut state, &event, None, &mut parse);
        let got: Vec<(String, String)> = std::iter::from_fn(|| rx.try_recv().ok())
            .map(|p| (p.kind, p.text))
            .collect();
        assert_eq!(
            got,
            vec![
                ("model".into(), "Thinking".into()),
                ("tool_call".into(), "Check lane progress".into())
            ]
        );
    }
}

#[cfg(test)]
mod devin_acp_tests {
    use super::*;

    #[test]
    fn an_image_quoted_twice_is_sent_once() {
        let dir = tempfile::tempdir().unwrap();
        let marker = |name: &str| {
            let path = dir.path().join(name);
            std::fs::write(&path, b"\x89PNG\r\n\x1a\n").unwrap();
            format!(
                "[attached image — call view_image on this exact path to see it: {}]",
                path.display()
            )
        };
        let (one, two) = (marker("one.png"), marker("two.png"));
        let text = format!("<quoted>{one}</quoted>\n<history>1 a: {one}</history>\n{two}");
        let images = |blocks: &[Value]| blocks.iter().filter(|b| b["type"] == "image").count();

        let line = user_line_with_attachments(CliKind::ClaudeCode, &text);
        assert_eq!(images(line["message"]["content"].as_array().unwrap()), 2);
        assert_eq!(images(&devin_prompt_blocks(&text, true)), 2);
    }

    fn test_harness() -> CodingHarness {
        CodingHarness::new(
            HarnessConfig::default(),
            ToolRegistry::new(),
            ToolContext::new(std::env::temp_dir()).expect("ctx"),
        )
    }

    const FAKE_ACP: &str = r#"log="$1"; mode="$2"
[ "$mode" = dead ] && exit 1
while IFS= read -r line; do
  m=$(printf '%s' "$line" | sed -n 's/.*"method":"\([^"]*\)".*/\1/p')
  id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
  echo "$$ $m" >> "$log"
  case "$m" in
    session/load)
      case "$mode" in
        hang) ;;
        exit) exit 0 ;;
        error) echo "{\"jsonrpc\":\"2.0\",\"id\":$id,\"error\":{\"code\":-32603,\"message\":\"load failed\"}}" ;;
        *) echo "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{}}" ;;
      esac ;;
    session/new)
      [ "$mode" = newexit ] && exit 0
      echo "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"sessionId\":\"fresh-1\"}}" ;;
    *) echo "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{}}" ;;
  esac
done
"#;

    /// An open Devin chat never rereads its rule file, so new wording has to be sent to it.
    #[test]
    fn an_open_devin_desk_is_sent_new_wording_for_messages_and_tasks() {
        let ctx = crate::prompts::PromptContext::default();
        let seat = |prompt: String| [HarnessMessage::System { content: prompt }];
        let desk = seat(crate::prompts::coordination_prompt(&ctx));
        let mut session = acp_session("desk-rules", Some("chat-1"));
        session.synced = 4;
        session.rules = rules_mark("the last build's wording");
        let sent = session.due_rules(&desk).unwrap();
        assert!(sent.contains("## Talking to the user") && sent.contains("## Writing a task"));
        session.rules = rules_mark(&writing_rules(&desk));
        assert!(session.due_rules(&desk).is_none());
        // A work session starts no tasks of its own this way.
        let work = seat(crate::prompts::conversation_prompt(&ctx));
        assert!(!session.due_rules(&work).unwrap().contains("## Writing a task"));
    }

    fn acp_session(key: &str, existing: Option<&str>) -> CliSession {
        CliSession {
            kind: CliKind::Devin,
            key: key.to_string(),
            id: existing.map(str::to_string),
            started: existing.is_some(),
            synced: if existing.is_some() { 1919 } else { 0 },
            tool_guide: String::new(),
            forking: existing.is_some(),
            mark: if existing.is_some() {
                "abc".into()
            } else {
                String::new()
            },
            tokens: if existing.is_some() { 150_000 } else { 0 },
            compactions: if existing.is_some() { 19 } else { 0 },
            rules: String::new(),
        }
    }

    async fn fake_handshake(
        dir: &std::path::Path,
        mode: &str,
        session: &mut CliSession,
    ) -> (Result<(u64, bool), AcpOpenError>, Vec<String>) {
        let script = dir.join("fake_acp.sh");
        std::fs::write(&script, FAKE_ACP).unwrap();
        let log = dir.join(format!("{mode}.log"));
        let mut child = Command::new("sh")
            .arg(&script)
            .arg(&log)
            .arg(mode)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let mut reader = BufReader::new(child.stdout.take().unwrap()).lines();
        let result = test_harness()
            .handshake_acp(
                CliKind::Devin,
                &InferenceProfileConfig::default(),
                "http://127.0.0.1:1/mcp",
                &mut stdin,
                &mut reader,
                session,
                std::time::Duration::from_millis(800),
            )
            .await;
        let _ = child.start_kill();
        let _ = child.wait().await;
        let methods = std::fs::read_to_string(&log)
            .unwrap_or_default()
            .lines()
            .filter_map(|l| l.split_once(' ').map(|(_, m)| m.to_string()))
            .collect();
        (result, methods)
    }

    #[tokio::test]
    async fn acp_session_load_failure_is_unloadable_without_same_process_session_new() {
        let dir = tempfile::TempDir::new().unwrap();
        for mode in ["hang", "exit", "error"] {
            let mut session = acp_session(&format!("acp-load-{mode}"), Some("factual-answer"));
            let (result, methods) = fake_handshake(dir.path(), mode, &mut session).await;
            assert!(
                matches!(result, Err(AcpOpenError::Unloadable(_))),
                "{mode}: {result:?}"
            );
            assert_eq!(methods, ["initialize", "session/load"], "{mode}");
            assert_eq!(session.id.as_deref(), Some("factual-answer"));
        }
    }

    #[tokio::test]
    async fn acp_transport_handshake_failures_are_retryable_not_unloadable() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut session = acp_session("acp-dead", Some("factual-answer"));
        let (result, _) = fake_handshake(dir.path(), "dead", &mut session).await;
        assert!(
            matches!(result, Err(AcpOpenError::Transport(_))),
            "{result:?}"
        );
        let mut session = acp_session("acp-newexit", None);
        let (result, methods) = fake_handshake(dir.path(), "newexit", &mut session).await;
        assert!(
            matches!(result, Err(AcpOpenError::Transport(_))),
            "{result:?}"
        );
        assert_eq!(methods, ["initialize", "session/new"]);
    }

    #[tokio::test]
    async fn acp_unloadable_session_recovers_once_with_full_reset() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut session = acp_session("acp-recover", Some("factual-answer"));
        let mut recovered = false;
        let (result, _) = fake_handshake(dir.path(), "hang", &mut session).await;
        let reason = recover_unloadable(&mut session, &mut recovered, result.unwrap_err()).unwrap();
        assert!(reason.contains("timed out during session/load"), "{reason}");
        assert!(session.id.is_none() && !session.started && !session.forking);
        assert_eq!(
            (
                session.synced,
                session.mark.as_str(),
                session.tokens,
                session.compactions
            ),
            (0, "", 0, 0)
        );
        let (result, methods) = fake_handshake(dir.path(), "ok", &mut session).await;
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(methods, ["initialize", "session/new", "session/set_mode"]);
        assert_eq!(session.id.as_deref(), Some("fresh-1"));
        assert_eq!(session.synced, 0);

        let again = recover_unloadable(
            &mut session,
            &mut recovered,
            AcpOpenError::Unloadable("timed out".into()),
        );
        assert_eq!(again, Err("timed out".to_string()));
        assert_eq!(session.id.as_deref(), Some("fresh-1"));
        let mut fresh = false;
        let fatal =
            recover_unloadable(&mut session, &mut fresh, AcpOpenError::Fatal("boom".into()));
        assert_eq!(fatal, Err("boom".to_string()));
        assert!(!fresh && session.id.as_deref() == Some("fresh-1"));
    }

    #[test]
    fn acp_startup_retries_only_before_prompt_and_stops() {
        let e = AcpOpenError::Transport("Devin timed out during session/new".into());
        assert!(startup_retry(&e, 0).unwrap() < startup_retry(&e, 1).unwrap());
        assert_eq!(startup_retry(&e, 2), None);
        assert_eq!(startup_retry(&AcpOpenError::Fatal("quota".into()), 0), None);
        assert_eq!(
            startup_retry(&AcpOpenError::Unloadable("load".into()), 0),
            None
        );
    }

    #[test]
    fn cli_kind_recognises_devin_and_maps_swe2_efforts() {
        assert_eq!(CliKind::of("devin"), CliKind::Devin);
        assert_eq!(CliKind::Devin.label(), "Devin");
        assert_eq!(CliKind::Devin.dir(), "devin");
        assert_eq!(CliKind::Devin.pooled_provider(), Some("devin"));

        let mut cfg = InferenceProfileConfig::default();
        cfg.provider = "devin".into();
        cfg.model = "swe-2".into();
        cfg.reasoning_effort = Some("high".into());
        assert_eq!(CodingHarness::resolved_devin_model(&cfg), "swe-2-high");

        cfg.model = "swe-2-flash".into();
        cfg.reasoning_effort = Some("medium".into());
        assert_eq!(
            CodingHarness::resolved_devin_model(&cfg),
            "swe-2-flash-medium"
        );
    }

    #[test]
    fn devin_command_passes_model_to_the_acp_subcommand() {
        let dir = tempfile::TempDir::new().unwrap();
        let env = crate::devin::PreparedEnv {
            home: dir.path().join("home"),
            xdg_config_home: dir.path().join("xdg"),
            xdg_data_home: dir.path().join("xdg"),
            xdg_cache_home: dir.path().join("xdg"),
            config_path: dir.path().join("config.json"),
            api_key: None,
        };
        let mut profile = InferenceProfileConfig::default();
        profile.provider = "devin".into();
        profile.model = "claude-opus-5.5".into();
        let cmd = test_harness().build_devin_command(
            dir.path().join("devin"),
            env,
            &profile,
            "http://127.0.0.1",
        );
        let args: Vec<String> = cmd
            .as_std()
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        let acp = args.iter().position(|a| a == "acp").unwrap();
        let model = args.iter().position(|a| a == "--model").unwrap();
        assert!(acp < model, "expected `acp --model`, got {args:?}");
    }

    #[test]
    fn apply_devin_event_streams_mcp_tools_filters_hooks_and_dedupes_usage() {
        let harness = test_harness();
        let mut state = HarnessState {
            status: HarnessStatus::Running,
            ..Default::default()
        };
        let mut parse = CliParse::default();

        // Pre-turn handshake reply (id < 10) is ignored.
        let init_reply =
            json!({"jsonrpc": "2.0", "id": 2, "result": {"sessionId": "oval-booklet"}});
        assert_eq!(
            harness.apply_devin_event(&mut state, &init_reply, None, &mut parse),
            (false, false)
        );

        // Meta mcp_list_tools call and its completion are quiet.
        let list_call = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "oval-booklet",
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "c_meta",
                    "rawInput": {"server_name": "snippet"},
                    "_meta": {"cognition.ai/inferenceToolName": "mcp_list_tools"}
                }
            }
        });
        assert_eq!(
            harness.apply_devin_event(&mut state, &list_call, None, &mut parse),
            (false, false)
        );
        let list_done = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "oval-booklet",
                "update": {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "c_meta",
                    "status": "completed",
                    "content": [{"type": "content", "content": {"type": "text", "text": "- bash"}}]
                }
            }
        });
        assert_eq!(
            harness.apply_devin_event(&mut state, &list_done, None, &mut parse),
            (false, false)
        );

        // Hook execution updates are ignored.
        let hook_ev = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "oval-booklet",
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "c_hook",
                    "_meta": {"cognition.ai/eventType": "hook_execution", "cognition.ai/toolName": "PreToolUse"}
                }
            }
        });
        assert_eq!(
            harness.apply_devin_event(&mut state, &hook_ev, None, &mut parse),
            (false, false)
        );

        // Snippet MCP tool call and completion emit ToolCall + ToolResult.
        let mcp_call = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "oval-booklet",
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "c1",
                    "rawInput": {"command": "ls", "label": "List files"},
                    "_meta": {
                        "cognition.ai/eventType": "mcp_tool_call",
                        "cognition.ai/toolName": "mcp__snippet__bash"
                    }
                }
            }
        });
        assert_eq!(
            harness.apply_devin_event(&mut state, &mcp_call, None, &mut parse),
            (true, false)
        );

        let mcp_done = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "oval-booklet",
                "update": {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "c1",
                    "status": "completed",
                    "content": [{"type": "content", "content": {"type": "text", "text": "{\"schema_version\":1,\"status\":\"success\",\"data\":{\"output\":\"ok\"}}"}}]
                }
            }
        });
        assert_eq!(
            harness.apply_devin_event(&mut state, &mcp_done, None, &mut parse),
            (true, false)
        );

        // Usage update + duplicate subagent_context copy: counted once.
        let u1 = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "oval-booklet",
                "update": {
                    "sessionUpdate": "usage_update",
                    "used": 20810,
                    "size": 262144,
                    "_meta": {"cognition.ai/inputTokens": 20798, "cognition.ai/outputTokens": 12, "cognition.ai/cachedReadTokens": 20000}
                }
            }
        });
        let u2 = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "oval-booklet",
                "update": {
                    "sessionUpdate": "usage_update",
                    "used": 20810,
                    "size": 262144,
                    "_meta": {
                        "cognition.ai/inputTokens": 20798,
                        "cognition.ai/outputTokens": 12,
                        "cognition.ai/cachedReadTokens": 20000,
                        "cognition.ai/subagent_context": {"parentAgentId": "root"}
                    }
                }
            }
        });
        harness.apply_devin_event(&mut state, &u1, None, &mut parse);
        harness.apply_devin_event(&mut state, &u2, None, &mut parse);
        assert_eq!(parse.calls.len(), 1);
        assert_eq!(parse.devin_window, 262144);
        assert_eq!(state.prompt_tokens, 20798);
        assert_eq!(state.cache_read_tokens, 20000);

        // Message chunk + turn prompt result finishes the turn and sets final_text.
        let chunk = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "oval-booklet",
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "All done."}}
            }
        });
        harness.apply_devin_event(&mut state, &chunk, None, &mut parse);
        let prompt_res = json!({
            "jsonrpc": "2.0",
            "id": 10,
            "result": {"stopReason": "end_turn", "usage": {"totalTokens": 20810, "inputTokens": 20798, "outputTokens": 12, "cachedReadTokens": 20000}}
        });
        let (changed, finished) =
            harness.apply_devin_event(&mut state, &prompt_res, None, &mut parse);
        assert!(changed && finished);
        assert_eq!(state.status, HarnessStatus::Idle);
        assert_eq!(state.final_text.as_deref(), Some("All done."));
        assert_eq!(parse.calls.len(), 1);
        assert!(
            state.events.iter().any(
                |e| matches!(e, HarnessEvent::ToolCall { tool_name, .. } if tool_name == "bash")
            )
        );
        assert!(state.events.iter().any(
            |e| matches!(e, HarnessEvent::ToolResult { tool_name, .. } if tool_name == "bash")
        ));
    }

    #[test]
    fn a_large_context_that_shrinks_reads_as_silent_compaction() {
        let harness = test_harness();
        let mut state = HarnessState::blank("/tmp", None);
        let mut parse = CliParse::default();
        let usage = |used: u64| {
            json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionId": "s", "update": {"sessionUpdate": "usage_update", "used": used, "size": 1048576}}
            })
        };
        for used in [20_000, 40_000, 30_000] {
            harness.apply_devin_event(&mut state, &usage(used), None, &mut parse);
        }
        assert!(!parse.silent_compaction, "small contexts never count");
        harness.apply_devin_event(&mut state, &usage(120_000), None, &mut parse);
        harness.apply_devin_event(&mut state, &usage(80_000), None, &mut parse);
        assert!(
            !parse.silent_compaction,
            "a modest drop is not a compaction"
        );
        harness.apply_devin_event(&mut state, &usage(30_000), None, &mut parse);
        assert!(parse.silent_compaction);
        assert_eq!(parse.prev_prompt_tokens, 30_000);

        let mut devin = CliParse::default();
        let devin_usage = |input: u64| {
            json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionId": "s", "update": {"sessionUpdate": "usage_update", "_meta": {"cognition.ai/inputTokens": input, "cognition.ai/outputTokens": 10}}}
            })
        };
        harness.apply_devin_event(&mut state, &devin_usage(200_000), None, &mut devin);
        harness.apply_devin_event(&mut state, &devin_usage(60_000), None, &mut devin);
        assert!(devin.silent_compaction);
    }

    #[test]
    fn apply_acp_event_handles_antigravity_native_mcp_tools_and_usage() {
        let harness = test_harness();
        let mut state = HarnessState::default();
        state.status = HarnessStatus::Running;
        let mut parse = CliParse::default();

        let call = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "agy-1",
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "call_1",
                    "name": "mcp_snippet_bash",
                    "args": {"command": "ls", "label": "list", "toolSummary": "List files"},
                    "status": "in_progress",
                    "rawInput": {"command": "ls", "label": "list", "toolSummary": "List files"}
                }
            }
        });
        let (changed, finished) = harness.apply_devin_event(&mut state, &call, None, &mut parse);
        assert!(changed && !finished);
        match state.events.last() {
            Some(HarnessEvent::ToolCall {
                tool_name,
                arguments,
            }) => {
                assert_eq!(tool_name, "bash");
                assert_eq!(arguments.get("command").and_then(Value::as_str), Some("ls"));
                assert!(arguments.get("toolSummary").is_none());
            }
            other => panic!("expected bash ToolCall, got {other:?}"),
        }

        let done = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "agy-1",
                "update": {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "call_1",
                    "name": "mcp_snippet_bash",
                    "status": "completed"
                }
            }
        });
        let (changed, finished) = harness.apply_devin_event(&mut state, &done, None, &mut parse);
        assert!(changed && !finished);

        let usage = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "agy-1",
                "update": {"sessionUpdate": "usage_update", "used": 14571, "size": 1048576}
            }
        });
        harness.apply_devin_event(&mut state, &usage, None, &mut parse);
        assert_eq!(parse.devin_window, 1048576);

        let chunk = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "agy-1",
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "OK"}}
            }
        });
        harness.apply_devin_event(&mut state, &chunk, None, &mut parse);
        let res = json!({
            "jsonrpc": "2.0",
            "id": 10,
            "result": {"stopReason": "end_turn", "usage": {"inputTokens": 17102, "outputTokens": 75, "cachedReadTokens": 12900, "cachedWriteTokens": 0, "thoughtTokens": 0, "totalTokens": 30077}}
        });
        let (changed, finished) = harness.apply_devin_event(&mut state, &res, None, &mut parse);
        assert!(changed && finished);
        assert_eq!(state.final_text.as_deref(), Some("OK"));
        assert_eq!(state.prompt_tokens, 17102);
        assert_eq!(state.cache_read_tokens, 12900);
        assert_eq!(state.completion_tokens, 75);
    }

    #[test]
    fn acp_server_requests_and_out_of_order_parallel_mcp_results() {
        // Permission request picks allow_once; unknown method returns -32601.
        let perm = json!({
            "jsonrpc": "2.0",
            "id": 42,
            "method": "session/request_permission",
            "params": {
                "options": [
                    {"optionId": "deny", "kind": "reject_once"},
                    {"optionId": "ok", "kind": "allow_once"}
                ]
            }
        });
        let reply = acp_server_request_reply(&perm);
        assert_eq!(reply["id"], 42);
        assert_eq!(reply["result"]["outcome"]["optionId"], "ok");

        let unknown =
            json!({"jsonrpc": "2.0", "id": 43, "method": "fs/read_text_file", "params": {}});
        let err = acp_server_request_reply(&unknown);
        assert_eq!(err["error"]["code"], -32601);

        // Out-of-order parallel MCP completions match by args hash (ignoring toolSummary).
        let harness = test_harness();
        let mut state = HarnessState::default();
        state.status = HarnessStatus::Running;
        let mut parse = CliParse::default();
        parse.active_prompt_id = Some(15);

        let args_a = json!({"command": "echo A", "label": "a"});
        let args_b = json!({"command": "echo B", "label": "b"});
        {
            let mut served = parse.served.lock().unwrap();
            let q = served.entry("bash".to_string()).or_default();
            // Suppose B finished first in the MCP server, then A.
            q.push_back((
                hash_tool_args(&args_b),
                json!({"schema_version": 1, "status": "success", "data": {"output": "B"}}),
            ));
            q.push_back((
                hash_tool_args(&args_a),
                json!({"schema_version": 1, "status": "success", "data": {"output": "A"}}),
            ));
        }

        for (cid, cmd, lbl) in [("c1", "echo A", "a"), ("c2", "echo B", "b")] {
            let ev = json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "agy-1",
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": cid,
                        "name": "mcp_snippet_bash",
                        "rawInput": {"command": cmd, "label": lbl, "toolSummary": "ignored"}
                    }
                }
            });
            harness.apply_devin_event(&mut state, &ev, None, &mut parse);
        }

        // Now c1 (echo A) completes first in ACP updates: must still get "A", not FIFO "B".
        let done_a = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": "agy-1", "update": {"sessionUpdate": "tool_call_update", "toolCallId": "c1", "status": "completed"}}
        });
        harness.apply_devin_event(&mut state, &done_a, None, &mut parse);
        match state.events.last() {
            Some(HarnessEvent::ToolResult { result, .. }) => {
                assert_eq!(result["data"]["output"], "A");
            }
            other => panic!("expected ToolResult A, got {other:?}"),
        }

        // A server request with id=15 does not end the turn because `method` is present.
        let srv_req = json!({"jsonrpc": "2.0", "id": 15, "method": "session/request_permission", "params": {}});
        let (changed, finished) = harness.apply_devin_event(&mut state, &srv_req, None, &mut parse);
        assert!(!changed && !finished);
        assert_eq!(state.status, HarnessStatus::Running);
    }

    #[test]
    fn apply_devin_event_surfaces_32011_quota_error_for_rotation() {
        let harness = test_harness();
        let mut state = HarnessState {
            status: HarnessStatus::Running,
            ..Default::default()
        };
        let mut parse = CliParse::default();
        let quota_err = json!({
            "jsonrpc": "2.0",
            "id": 10,
            "error": {
                "code": -32011,
                "message": "Quota exhausted.",
                "data": {"cognition.ai/errorKind": "resource_exhausted", "cognition.ai/retryAfterSeconds": 600}
            }
        });
        assert!(crate::devin::quota_exhausted_hint(&quota_err).is_some());
        let (changed, finished) =
            harness.apply_devin_event(&mut state, &quota_err, None, &mut parse);
        assert!(changed && finished);
        assert!(
            matches!(state.events.last(), Some(HarnessEvent::ModelError { message }) if message == "Quota exhausted.")
        );
    }

    #[test]
    fn apply_devin_event_retries_retryable_empty_response_once() {
        let harness = test_harness();
        let mut state = HarnessState {
            status: HarnessStatus::Running,
            ..Default::default()
        };
        let mut parse = CliParse::default();
        let empty = |id: u64| {
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": {
                    "code": -32021,
                    "message": "The model ended its turn without a response. Send a message to continue.",
                    "data": {"cognition.ai/errorKind": "empty_response", "cognition.ai/retryable": true}
                }
            })
        };
        let (_, finished) = harness.apply_devin_event(&mut state, &empty(10), None, &mut parse);
        assert!(finished && parse.retry_pending);
        assert!(
            !state
                .events
                .iter()
                .any(|e| matches!(e, HarnessEvent::ModelError { .. }))
        );
        parse.retry_pending = false;
        harness.apply_devin_event(&mut state, &empty(11), None, &mut parse);
        assert!(!parse.retry_pending);
        assert!(matches!(
            state.events.last(),
            Some(HarnessEvent::ModelError { .. })
        ));
        harness.apply_devin_event(&mut state, &empty(12), None, &mut parse);
        assert!(parse.retry_pending);
    }

    #[tokio::test]
    #[ignore = "spawns the local Devin CLI"]
    async fn devin_live_acp_turn_tool_call_and_resume() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("probe.txt"), "sentinel-42\n").unwrap();
        let bin = crate::devin::binary().expect("devin binary");
        let fake_home = dir.path().join("home");
        std::fs::create_dir_all(&fake_home).unwrap();
        if let Some(real_devin) = crate::devin::real_data_dir() {
            let fake_devin = fake_home.join(".local/share/devin");
            std::fs::create_dir_all(&fake_devin).unwrap();
            let creds = real_devin.join("credentials.toml");
            if creds.is_file() {
                std::os::unix::fs::symlink(&creds, fake_devin.join("credentials.toml")).unwrap();
            }
        }
        if let Some(real_cfg) = crate::devin::real_home()
            .map(|h| h.join(".config/devin/config.json"))
            .filter(|p| p.is_file())
        {
            let fake_cfg = fake_home.join(".config/devin");
            std::fs::create_dir_all(&fake_cfg).unwrap();
            std::os::unix::fs::symlink(&real_cfg, fake_cfg.join("config.json")).unwrap();
        }
        unsafe {
            std::env::set_var("SNIPPET_DEVIN_BIN", &bin);
            std::env::set_var("HOME", &fake_home);
        }
        let snippet_home = crate::config::snippet_home();
        let state_path = snippet_home.join("workspaces/devin-live-smoke");
        let mut profile = InferenceProfileConfig::default();
        profile.provider = "devin".into();
        profile.model = "swe-2-flash".into();

        let store_path = snippet_home.join("app.db");
        let make = |resume: bool| {
            let tools = crate::builtins::coding_tools(None);
            let ctx = ToolContext::new(dir.path().to_path_buf())
                .unwrap()
                .with_store_path(&store_path);
            let cfg = HarnessConfig {
                state_path: Some(state_path.clone()),
                resume,
                memory_enabled: false,
                ..HarnessConfig::default()
            };
            CodingHarness::new(cfg, tools, ctx)
        };

        let h1 = make(false);
        let s1 = h1
            .run_cli_lane(
                profile.clone(),
                "Read probe.txt with bash (`cat probe.txt`), remember the codeword FALCON, and reply with the exact line from probe.txt.".into(),
            )
            .await
            .expect("turn 1");
        assert!(
            s1.final_text
                .as_deref()
                .unwrap_or("")
                .contains("sentinel-42"),
            "s1 final_text: {:?}",
            s1.final_text
        );
        assert!(
            s1.events.iter().any(
                |e| matches!(e, HarnessEvent::ToolCall { tool_name, .. } if tool_name == "bash")
            ),
            "s1 events: {:?}",
            s1.events
        );
        assert!(s1.iterations >= 1);

        let h2 = make(true);
        let s2 = h2
            .run_cli_lane(
                profile,
                "What codeword did I ask you to remember in the previous turn? Reply with only that codeword.".into(),
            )
            .await
            .expect("turn 2");
        assert!(
            s2.final_text
                .as_deref()
                .unwrap_or("")
                .to_uppercase()
                .contains("FALCON"),
            "s2 final_text: {:?}",
            s2.final_text
        );
        assert!(
            !s2.events.iter().any(|e| matches!(e, HarnessEvent::SystemDecision { step, .. } if step == "runtime_reseeded")),
            "s2 should resume via session/load without reseeding: {:?}",
            s2.events
        );
    }
}

#[cfg(test)]
mod devinrel_tests {
    use super::*;
    use serde_json::json;

    fn known() -> Vec<String> {
        ["bash", "change_files", "update_plan", "ask_user"]
            .iter()
            .map(|s| s.to_string())
            .collect()
    }

    #[test]
    fn acp_guide_preserves_scoped_actions_across_direct_and_code_modes() {
        use crate::{surface::SeatRole, config::ToolMode, tools::Tool};
        let tools = vec![crate::coordination_tools::SendAgentMessage.definition(),
            crate::coordination_tools::PostTaskCoordination.definition(),
            crate::coordination_tools::UploadFileTool.definition()];
        for kind in [CliKind::Devin, CliKind::Antigravity] {
            for mode in [ToolMode::Direct, ToolMode::Code] {
                let (direct, scripts) = crate::code_mode::runner::seat_tools(SeatRole::Work, tools.clone(), mode);
                let guide = tool_guide(kind, &direct, &scripts);
                assert!(guide.contains("incoming reply_to as to") && guide.contains("exact message event id"));
                assert!(guide.contains("named task room"));
                assert!(guide.contains("ref for a message item"));
                assert!(!guide.contains("in_reply_to targets the message")); // no group tool
                if mode == ToolMode::Code {
                    assert!(guide.contains("ONLY inside") && guide.contains("message.send:"));
                    assert!(!guide.contains("- `message`("));
                }
            }
            let (direct, scripts) = crate::code_mode::runner::seat_tools(SeatRole::Lane, tools.clone(), ToolMode::Direct);
            assert!(!tool_guide(kind, &direct, &scripts).contains("incoming reply_to"));
        }
    }

    #[test]
    fn guide_shows_enum_values_and_array_item_fields() {
        let schema = json!({
            "type": "object",
            "properties": {
                "changes": {"type": "array", "items": {
                    "type": "object",
                    "properties": {
                        "action": {"type": "string", "enum": ["create", "replace"]},
                        "path": {"type": "string"},
                        "find": {"type": "string"}
                    },
                    "required": ["action", "path"]
                }}
            },
            "required": ["changes"]
        });
        assert_eq!(
            guide_args(&schema, 0),
            vec!["changes: [{action: create|replace, [find: string], path: string}]"]
        );
    }

    #[test]
    fn normalise_read_aliases_become_bash() {
        let k = known();
        for name in ["read_file", "read", "view_file", "cat"] {
            let (n, a) = normalise_call(
                name,
                json!({"path": "src/main.rs", "start_line": 3, "end_line": 9}),
                &k,
            );
            assert_eq!(n, "bash");
            assert_eq!(a, json!({"command": "sed -n '3,9p' 'src/main.rs'"}));
        }
        let (n, a) = normalise_call(
            "read_file",
            json!({"path": "a b.txt", "offset": 10, "limit": 5}),
            &k,
        );
        assert_eq!(n, "bash");
        assert_eq!(a["command"], "sed -n '11,15p' 'a b.txt'");
        let (n, a) = normalise_call("cat", json!({"path": "x"}), &k);
        assert_eq!(n, "bash");
        assert_eq!(a["command"], "cat -n 'x'");
    }

    #[test]
    fn normalise_write_aliases_become_change_files_create() {
        let k = known();
        for name in ["write", "write_file", "create_file"] {
            let (n, a) = normalise_call(name, json!({"path": "f.txt", "content": "hi"}), &k);
            assert_eq!(n, "change_files");
            assert_eq!(a["changes"][0]["action"], "create");
            assert_eq!(a["changes"][0]["path"], "f.txt");
            assert_eq!(a["changes"][0]["content"], "hi");
            assert_eq!(a["changes"][0]["overwrite"], true);
        }
    }

    #[test]
    fn normalise_edit_aliases_become_change_files_replace() {
        let k = known();
        for name in ["edit", "edit_file", "str_replace", "replace"] {
            let (n, a) = normalise_call(
                name,
                json!({"path": "f", "old_string": "a", "new_string": "b"}),
                &k,
            );
            assert_eq!(n, "change_files");
            assert_eq!(a["changes"][0]["action"], "replace");
            assert_eq!(a["changes"][0]["find"], "a");
            assert_eq!(a["changes"][0]["with"], "b");
        }
        let (n, a) = normalise_call("edit", json!({"path": "f", "find": "x", "with": "y"}), &k);
        assert_eq!(n, "change_files");
        assert_eq!(a["changes"][0]["find"], "x");
    }

    #[test]
    fn normalise_change_files_overwrite_action() {
        let k = known();
        let (n, a) = normalise_call(
            "change_files",
            json!({"changes": [{"action": "overwrite", "path": "f", "content": "x"}]}),
            &k,
        );
        assert_eq!(n, "change_files");
        assert_eq!(a["changes"][0]["action"], "create");
        assert_eq!(a["changes"][0]["overwrite"], true);
    }

    #[test]
    fn normalise_change_files_file_key_becomes_path() {
        let k = known();
        let (n, a) = normalise_call(
            "change_files",
            json!({"changes": [{"action": "delete", "file": "old.txt"}]}),
            &k,
        );
        assert_eq!(n, "change_files");
        assert_eq!(a["changes"][0]["path"], "old.txt");
        assert!(a["changes"][0].get("file").is_none());
    }

    #[test]
    fn normalise_bash_command_aliases() {
        let k = known();
        for key in ["cmd", "script", "shell"] {
            let (n, a) = normalise_call("bash", json!({key: "ls -la"}), &k);
            assert_eq!(n, "bash");
            assert_eq!(a["command"], "ls -la");
            assert!(a.get(key).is_none());
        }
        let (n, a) = normalise_call("bash", json!({}), &k);
        assert_eq!(n, "bash");
        assert_eq!(a, json!({}));
    }

    #[test]
    fn normalise_list_dir_becomes_ls() {
        let k = known();
        for name in ["list_dir", "ls"] {
            let (n, a) = normalise_call(name, json!({"path": "src"}), &k);
            assert_eq!(n, "bash");
            assert_eq!(a["command"], "ls -la 'src'");
        }
    }

    #[test]
    fn normalise_grep_becomes_rg() {
        let k = known();
        let (n, a) = normalise_call("grep", json!({"pattern": "foo bar", "path": "src"}), &k);
        assert_eq!(n, "bash");
        assert_eq!(a["command"], "rg -n 'foo bar' 'src'");
        let (n, a) = normalise_call("search", json!({"pattern": "x"}), &k);
        assert_eq!(n, "bash");
        assert_eq!(a["command"], "rg -n 'x'");
    }

    #[test]
    fn normalise_known_tool_untouched() {
        let k = known();
        let (n, a) = normalise_call("bash", json!({"command": "ls"}), &k);
        assert_eq!(n, "bash");
        assert_eq!(a, json!({"command": "ls"}));
        let (n, a) = normalise_call(
            "change_files",
            json!({"changes": [{"action": "delete", "path": "f"}]}),
            &k,
        );
        assert_eq!(n, "change_files");
        assert_eq!(a["changes"][0]["action"], "delete");
        let (n, a) = normalise_call("ask_user", json!({"question": "?"}), &k);
        assert_eq!(n, "ask_user");
        assert_eq!(a, json!({"question": "?"}));
    }

    fn test_mcp_state(token: &str) -> (McpState, mpsc::UnboundedReceiver<McpCall>) {
        let (calls, rx) = mpsc::unbounded_channel();
        (
            McpState {
                token: token.to_string(),
                tools: vec![NativeToolDefinition {
                    name: "bash".into(),
                    description: String::new(),
                    input_schema: json!({}),
                }],
                calls,
                steers: Default::default(),
                served: Default::default(),
                late: Default::default(),
                dedupe: Default::default(),
                vault: std::sync::Arc::new(|| Ok(crate::vault::Vault::default())),
                images: false,
                sync_wait: CliKind::ClaudeCode.sync_wait(),
            },
            rx,
        )
    }

    fn call_request(id: u64) -> Value {
        json!({"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": {"name": "bash", "arguments": {"command": "sleep 999"}}})
    }

    fn tool_request(id: u64, name: &str, arguments: Value) -> Value {
        json!({"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": {"name": name, "arguments": arguments}})
    }

    fn bash_request(id: u64, command: &str) -> Value {
        tool_request(id, "bash", json!({"command": command}))
    }

    fn result_texts(reply: &Value) -> Vec<&str> {
        reply
            .pointer("/result/content")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|content| content.get("text").and_then(Value::as_str))
            .collect()
    }

    fn success_value(output: &str) -> Value {
        json!({"schema_version": 1, "status": "success", "data": {"output": output}})
    }

    async fn dispatch_and_complete(
        state: std::sync::Arc<McpState>,
        calls: &mut tokio::sync::mpsc::UnboundedReceiver<McpCall>,
        request: Value,
        output: &str,
    ) -> Value {
        let dispatch = tokio::spawn(async move { mcp_dispatch(&state, request).await });
        let call = calls.recv().await.expect("dispatch enqueued one execution");
        call.reply
            .send(success_value(output))
            .expect("execution reply channel open");
        dispatch
            .await
            .expect("dispatch task joined")
            .expect("dispatch returned a response")
    }

    async fn wait_for_operation_waiters(
        state: &McpState,
        waiters: usize,
    ) -> std::sync::Arc<DedupeOperation> {
        for _ in 0..200 {
            let operation = {
                let inner = state.dedupe.inner.lock().expect("dedupe lock");
                assert!(
                    inner.in_flight.len() <= 1,
                    "duplicate admissions must share one in-flight operation"
                );
                inner.in_flight.values().next().cloned()
            };
            if let Some(operation) = operation {
                let active = operation
                    .meta
                    .lock()
                    .map(|meta| meta.active_waiters)
                    .unwrap_or(0);
                if active == waiters {
                    return operation;
                }
            }
            tokio::task::yield_now().await;
        }
        panic!("timed out waiting for {waiters} operation waiters")
    }

    #[tokio::test(start_paused = true)]
    async fn tools_call_clamps_at_sync_wait_and_delivers_late() {
        let token = "tok".to_string();
        let (state, mut calls) = test_mcp_state(&token);
        let state = std::sync::Arc::new(state);

        let st = state.clone();
        let first = tokio::spawn(async move { mcp_dispatch(&st, call_request(1)).await });
        let call = calls.recv().await.expect("dispatch sent the call");
        tokio::time::advance(std::time::Duration::from_secs(201)).await;
        let reply = first.await.expect("dispatch join").expect("dispatch reply");
        let text = reply
            .pointer("/result/content/0/text")
            .and_then(Value::as_str)
            .expect("reply text");
        assert!(text.contains("is still running after 200s"), "{text}");
        assert!(text.contains("<late_tool_result name=\"bash\">"), "{text}");

        call.reply
            .send(json!({"schema_version": 1, "status": "success", "data": {"output": "late output"}}))
            .expect("send late reply");
        for _ in 0..3 {
            tokio::task::yield_now().await;
        }

        let st = state.clone();
        let second = tokio::spawn(async move { mcp_dispatch(&st, call_request(2)).await });
        let call2 = calls.recv().await.expect("second dispatch sent the call");
        call2
            .reply
            .send(json!({"schema_version": 1, "status": "success", "data": {"output": "ok"}}))
            .expect("send second reply");
        let reply2 = second
            .await
            .expect("dispatch2 join")
            .expect("dispatch2 reply");
        let content = reply2
            .pointer("/result/content")
            .and_then(Value::as_array)
            .expect("content array");
        let late_text = content
            .iter()
            .filter_map(|c| c.get("text").and_then(Value::as_str))
            .find(|t| t.contains("<late_tool_result"))
            .expect("late_tool_result block");
        assert!(late_text.contains("name=\"bash\""), "{late_text}");
        assert!(late_text.contains("late output"), "{late_text}");
        let served: Vec<String> = state.served.lock().unwrap()["bash"]
            .iter()
            .map(|(_, v)| v["data"]["output"].as_str().unwrap_or("").to_string())
            .collect();
        assert_eq!(served.len(), 2, "one served entry per call: {served:?}");
        assert!(served[0].contains("still running"), "{served:?}");
        assert_eq!(
            served[1], "ok",
            "the second call records its own value: {served:?}"
        );
    }

    /// Runs a 150 second bash call for a client that, like Devin's, drops a
    /// request after 120 seconds and sends it again. Returns how often it ran.
    async fn bash_runs_with_a_resending_client(
        sync_wait: std::time::Duration,
        fresh_id: bool,
    ) -> usize {
        let (mut state, mut calls) = test_mcp_state("tok");
        state.sync_wait = sync_wait;
        let ran = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = ran.clone();
        let executor = tokio::spawn(async move {
            while let Some(call) = calls.recv().await {
                assert_eq!(call.name, "bash");
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_secs(150)).await;
                    let _ = call.reply.send(json!({"status": "success", "data": {}}));
                });
            }
        });
        let client_wait = std::time::Duration::from_secs(120);
        for attempt in 0..2 {
            let id = if fresh_id { attempt + 1 } else { 1 };
            let request = mcp_dispatch(&state, call_request(id));
            if tokio::time::timeout(client_wait, request).await.is_ok() {
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(300)).await;
        executor.abort();
        ran.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[tokio::test(start_paused = true)]
    async fn same_wire_replay_of_a_long_bash_call_shares_one_execution() {
        let slower_than_the_client = std::time::Duration::from_secs(200);
        assert_eq!(
            bash_runs_with_a_resending_client(slower_than_the_client, false).await,
            1
        );
    }

    #[tokio::test(start_paused = true)]
    async fn fresh_id_retry_of_a_long_bash_call_shares_one_execution() {
        let slower_than_the_client = std::time::Duration::from_secs(200);
        assert_eq!(
            bash_runs_with_a_resending_client(slower_than_the_client, true).await,
            1
        );
    }

    fn idempotent_bash_request(id: u64, command: &str, key: &str) -> Value {
        let mut request = bash_request(id, command);
        request["params"]["_meta"] = json!({"idempotencyKey": key});
        request
    }

    fn test_wire_key(seed: usize) -> WireKey {
        WireKey {
            scope: "scope".into(),
            method: "tools/call".into(),
            id: seed.to_string(),
            params_hash: format!("wire-{seed}"),
        }
    }

    fn test_semantic_key(seed: usize) -> SemanticKey {
        SemanticKey {
            scope: "scope".into(),
            name: "bash".into(),
            payload_hash: format!("semantic-{seed}"),
        }
    }

    fn test_explicit_key(seed: usize) -> ExplicitKey {
        ExplicitKey {
            scope: "scope".into(),
            name: "bash".into(),
            key: format!("explicit-{seed}"),
        }
    }

    fn test_completion(approximate_bytes: usize) -> std::sync::Arc<StoredCompletion> {
        std::sync::Arc::new(StoredCompletion {
            value: success_value("done"),
            image_path: None,
            completed_at: tokio::time::Instant::now(),
            approximate_bytes,
        })
    }

    #[tokio::test(start_paused = true)]
    async fn replayed_and_late_results_are_vault_scrubbed() {
        let secret = "dedupe-test-secret-value-123456789";
        let redacted = "[vault:SNIPPET_DEDUPE_TEST]";
        let (mut state, mut calls) = test_mcp_state("tok");
        let vault = crate::vault::Vault::test_with_secrets(&[("SNIPPET_DEDUPE_TEST", secret)]);
        state.vault = std::sync::Arc::new(move || Ok(vault.clone()));
        state.sync_wait = std::time::Duration::ZERO;
        let state = std::sync::Arc::new(state);

        let seed_request = bash_request(1, "cat seed.txt");
        let seed_pending = mcp_dispatch(state.as_ref(), seed_request.clone()).await;
        assert!(seed_pending.is_some(), "seed dispatch returned pending");
        let seed_call = calls.recv().await.expect("seed execution enqueued");
        seed_call
            .reply
            .send(success_value("seed output"))
            .expect("seed reply channel open");
        for _ in 0..200 {
            if state
                .dedupe
                .inner
                .lock()
                .expect("dedupe lock")
                .by_wire
                .values()
                .any(|operation| operation.completion().is_some())
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        let seed_replay = mcp_dispatch(state.as_ref(), seed_request.clone())
            .await
            .expect("completed seed replayed");
        assert!(
            result_texts(&seed_replay)
                .iter()
                .any(|text| text.contains("seed output")),
            "seed completion is retained: {seed_replay}"
        );

        let secret_request = bash_request(2, "cat vault.txt");
        let secret_pending = mcp_dispatch(state.as_ref(), secret_request.clone()).await;
        assert!(secret_pending.is_some(), "secret dispatch returned pending");
        let secret_call = calls.recv().await.expect("secret execution enqueued");
        secret_call
            .reply
            .send(success_value(&format!("prefix {secret} suffix")))
            .expect("secret reply channel open");
        for _ in 0..200 {
            let completed = state
                .dedupe
                .inner
                .lock()
                .expect("dedupe lock")
                .by_wire
                .values()
                .filter(|operation| operation.completion().is_some())
                .count();
            if completed == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }

        let carrier = mcp_dispatch(state.as_ref(), seed_request)
            .await
            .expect("seed replay carries queued late results");
        let carrier_text = result_texts(&carrier).join("\n");
        assert!(
            carrier_text.contains("<late_tool_result name=\"bash\">"),
            "seed replay carries the timed-out secret result: {carrier}"
        );
        assert!(
            !carrier_text.contains(secret),
            "late delivery must not expose the vault value: {carrier_text}"
        );
        assert!(
            carrier_text.contains(redacted),
            "late delivery uses the vault redaction: {carrier_text}"
        );

        let secret_replay = mcp_dispatch(state.as_ref(), secret_request)
            .await
            .expect("secret exact wire replay returned");
        let replay_text = result_texts(&secret_replay).join("\n");
        assert!(
            !replay_text.contains(secret),
            "stored replay must not expose the vault value: {replay_text}"
        );
        assert!(
            replay_text.contains(redacted),
            "stored replay uses the vault redaction: {replay_text}"
        );
        assert_eq!(
            replay_text.matches("<late_tool_result").count(),
            0,
            "a late result already drained onto another response is not duplicated: {replay_text}"
        );
    }

    #[tokio::test]
    async fn a_broken_vault_withholds_the_result() {
        let (mut state, mut calls) = test_mcp_state("tok");
        state.vault = std::sync::Arc::new(|| Err(crate::vault::VaultUnavailable::Invalid));
        let response = dispatch_and_complete(
            std::sync::Arc::new(state),
            &mut calls,
            bash_request(1, "cat one.txt"),
            "synthetic raw output",
        )
        .await;
        let text = result_texts(&response).join("\n");
        assert!(!text.contains("synthetic raw output"), "{text}");
        assert!(text.contains("redaction is unavailable"), "{text}");
    }

    #[tokio::test]
    async fn completion_scrubbing_uses_current_vault_state() {
        let secret_one = "first-rotated-dedupe-secret-123456789";
        let secret_two = "second-rotated-dedupe-secret-123456789";
        let (mut state, mut calls) = test_mcp_state("tok");
        let vault = std::sync::Arc::new(std::sync::Mutex::new(
            crate::vault::Vault::test_with_secrets(&[("SNIPPET_DEDUPE_ONE", secret_one)]),
        ));
        let vault_provider = vault.clone();
        state.vault = std::sync::Arc::new(move || {
            Ok(vault_provider
                .lock()
                .expect("test vault lock")
                .clone())
        });
        let state = std::sync::Arc::new(state);

        let first = dispatch_and_complete(
            state.clone(),
            &mut calls,
            bash_request(1, "cat one.txt"),
            &format!("first {secret_one}"),
        )
        .await;
        let first_text = result_texts(&first).join("\n");
        assert!(!first_text.contains(secret_one), "{first_text}");
        assert!(first_text.contains("[vault:SNIPPET_DEDUPE_ONE]"), "{first_text}");

        *vault.lock().expect("test vault lock") =
            crate::vault::Vault::test_with_secrets(&[("SNIPPET_DEDUPE_TWO", secret_two)]);
        let second = dispatch_and_complete(
            state.clone(),
            &mut calls,
            bash_request(2, "cat two.txt"),
            &format!("second {secret_two}"),
        )
        .await;
        let second_text = result_texts(&second).join("\n");
        assert!(!second_text.contains(secret_two), "{second_text}");
        assert!(second_text.contains("[vault:SNIPPET_DEDUPE_TWO]"), "{second_text}");
    }

    #[tokio::test]
    async fn explicit_idempotency_key_replays_and_conflicts_on_payload_mismatch() {
        let (state, mut calls) = test_mcp_state("tok");
        let state = std::sync::Arc::new(state);
        let first = idempotent_bash_request(1, "cat Cargo.toml", "client-op-1");
        let first_reply =
            dispatch_and_complete(state.clone(), &mut calls, first, "first output").await;
        assert_eq!(first_reply["id"], 1);

        let replay = mcp_dispatch(
            state.as_ref(),
            idempotent_bash_request(2, "cat Cargo.toml", "client-op-1"),
        )
        .await
        .expect("explicit replay returned a response");
        assert!(
            calls.try_recv().is_err(),
            "explicit same-payload retry must not execute again"
        );
        assert_eq!(replay["id"], 2);
        assert!(
            result_texts(&replay)
                .iter()
                .any(|text| text.contains("first output")),
            "replay carries the original result: {replay}"
        );
        assert_eq!(
            replay.pointer("/result/_meta/dedupe/role").and_then(Value::as_str),
            Some("explicit_replay")
        );

        let conflict = mcp_dispatch(
            state.as_ref(),
            idempotent_bash_request(3, "cat Cargo.lock", "client-op-1"),
        )
        .await
        .expect("explicit conflict returned a response");
        assert!(
            calls.try_recv().is_err(),
            "explicit payload mismatch must not execute"
        );
        assert_eq!(conflict["id"], 3);
        assert_eq!(conflict.pointer("/error/code").and_then(Value::as_i64), Some(-32000));
        assert_eq!(
            conflict
                .pointer("/error/data/dedupe/role")
                .and_then(Value::as_str),
            Some("explicit_conflict")
        );
    }

    #[tokio::test]
    async fn input_responses_and_request_state_do_not_collapse_in_flight_operations() {
        let (state, mut calls) = test_mcp_state("tok");
        let state = std::sync::Arc::new(state);
        let mut handles = Vec::new();
        for (id, field, value) in [
            (1, "inputResponses", json!({"answer": "one"})),
            (2, "inputResponses", json!({"answer": "two"})),
            (3, "requestState", json!({"step": 1})),
            (4, "requestState", json!({"step": 2})),
        ] {
            let mut request = bash_request(id, "sleep 999");
            request["params"][field] = value;
            let st = state.clone();
            handles.push(tokio::spawn(async move { mcp_dispatch(&st, request).await }));
        }
        let mut executions = Vec::new();
        for _ in 0..4 {
            executions.push(
                tokio::time::timeout(std::time::Duration::from_secs(2), calls.recv())
                    .await
                    .expect("distinct request state admitted its own execution")
                    .expect("execution channel open"),
            );
        }
        assert!(
            calls.try_recv().is_err(),
            "exactly four distinct request-state operations should execute"
        );
        for call in executions {
            call.reply
                .send(success_value("done"))
                .expect("execution reply channel open");
        }
        for handle in handles {
            handle.await.expect("dispatch joined");
        }
    }

    #[tokio::test]
    async fn completed_retention_is_capped_without_evicting_in_flight_records() {
        let mut inner = DedupeInner::default();
        let in_flight_wire = test_wire_key(0);
        let in_flight_semantic = test_semantic_key(0);
        let (in_flight, role) = inner
            .admit(
                in_flight_wire.clone(),
                in_flight_semantic.clone(),
                None,
                "bash".into(),
                ToolEffectRisk::LocalEffect,
                std::time::Duration::from_secs(200),
                None,
            )
            .expect("in-flight admission succeeds");
        assert_eq!(role, DedupeRole::Leader);

        for seed in 1..=(MAX_REPLAY_RECORDS + 20) {
            let (operation, role) = inner
                .admit(
                    test_wire_key(seed),
                    test_semantic_key(seed),
                    None,
                    "bash".into(),
                    ToolEffectRisk::LocalEffect,
                    std::time::Duration::from_secs(200),
                    None,
                )
                .expect("completed operation admission succeeds");
            assert_eq!(role, DedupeRole::Leader);
            inner.mark_completed(&operation, test_completion(1));
        }

        assert!(inner.by_wire.contains_key(&in_flight_wire));
        assert!(inner.in_flight.contains_key(&in_flight_semantic));
        assert!(in_flight.completion().is_none());
        let completed_ids: std::collections::HashSet<u64> = inner
            .by_wire
            .values()
            .filter(|operation| operation.completion().is_some())
            .map(|operation| operation.id)
            .collect();
        assert!(
            completed_ids.len() <= MAX_REPLAY_RECORDS,
            "completed replay records are capped: {}",
            completed_ids.len()
        );
        assert!(!completed_ids.contains(&in_flight.id));
    }

    #[tokio::test]
    async fn evicted_high_risk_completion_fails_closed_instead_of_rerunning() {
        let mut inner = DedupeInner::default();
        let semantic = test_semantic_key(40);
        let (operation, role) = inner
            .admit(
                test_wire_key(40),
                semantic.clone(),
                None,
                "bash".into(),
                ToolEffectRisk::HighRisk,
                std::time::Duration::from_secs(200),
                None,
            )
            .expect("high-risk admission succeeds");
        assert_eq!(role, DedupeRole::Leader);
        inner.mark_completed(&operation, test_completion(MAX_REPLAY_COMPLETION_BYTES + 1));
        let record = inner
            .protected
            .get(&semantic)
            .expect("high-risk protection survives outcome eviction");
        assert!(record.operation.is_none());

        let rejection = inner.admit(
            test_wire_key(41),
            semantic,
            None,
            "bash".into(),
            ToolEffectRisk::HighRisk,
            std::time::Duration::from_secs(200),
            None,
        );
        assert!(matches!(
            rejection,
            Err(DedupeRejection::ProtectedOutcomeUnavailable)
        ));
    }

    #[tokio::test]
    async fn evicted_explicit_completion_fails_closed_and_conflicts_without_rerun() {
        let mut inner = DedupeInner::default();
        let explicit_key = test_explicit_key(50);
        let payload = "payload-a".to_string();
        let (operation, role) = inner
            .admit(
                test_wire_key(50),
                test_semantic_key(50),
                Some((explicit_key.clone(), payload.clone())),
                "bash".into(),
                ToolEffectRisk::LocalEffect,
                std::time::Duration::from_secs(200),
                None,
            )
            .expect("explicit admission succeeds");
        assert_eq!(role, DedupeRole::Leader);
        inner.mark_completed(&operation, test_completion(MAX_REPLAY_COMPLETION_BYTES + 1));
        let record = inner
            .explicit
            .get(&explicit_key)
            .expect("explicit memory survives outcome eviction");
        assert!(record.operation.is_none());

        let same_payload = inner.admit(
            test_wire_key(51),
            test_semantic_key(50),
            Some((explicit_key.clone(), payload)),
            "bash".into(),
            ToolEffectRisk::LocalEffect,
            std::time::Duration::from_secs(200),
            None,
        );
        assert!(matches!(
            same_payload,
            Err(DedupeRejection::ExplicitOutcomeUnavailable)
        ));
        let different_payload = inner.admit(
            test_wire_key(52),
            test_semantic_key(51),
            Some((explicit_key, "payload-b".to_string())),
            "bash".into(),
            ToolEffectRisk::LocalEffect,
            std::time::Duration::from_secs(200),
            None,
        );
        assert!(matches!(
            different_payload,
            Err(DedupeRejection::ExplicitConflict)
        ));
        assert!(
            inner.by_wire.is_empty(),
            "explicit outcome failures must not insert new operations"
        );
    }

    #[tokio::test]
    async fn protected_outcome_unavailable_returns_an_error_without_execution() {
        let (state, mut calls) = test_mcp_state("tok");
        let request = bash_request(1, "git push origin main");
        let params = request.get("params").cloned().expect("params");
        let arguments = params.get("arguments").cloned().expect("arguments");
        let semantic = semantic_key(&state.token, "bash", &params, &arguments);
        state.dedupe.inner.lock().expect("dedupe lock").protected.insert(
            semantic,
            ProtectedRecord {
                operation: None,
                operation_id: 999,
                expires_at: tokio::time::Instant::now() + HIGH_RISK_REPLAY_TTL,
            },
        );

        let reply = mcp_dispatch(&state, request)
            .await
            .expect("protection returned a response");
        assert!(calls.try_recv().is_err(), "protected duplicate did not execute");
        assert_eq!(reply.pointer("/error/code").and_then(Value::as_i64), Some(-32000));
        assert_eq!(
            reply
                .pointer("/error/data/dedupe/role")
                .and_then(Value::as_str),
            Some("protected_outcome_unavailable")
        );
    }

    #[test]
    fn effect_risk_marks_reads_local_writes_and_irreversible_or_external_effects() {
        assert_eq!(bash_effect_risk("cat README.md"), ToolEffectRisk::ReadOnly);
        assert_eq!(bash_effect_risk("git status"), ToolEffectRisk::ReadOnly);
        assert_eq!(
            bash_effect_risk("printf hi > local.tmp"),
            ToolEffectRisk::LocalEffect
        );
        assert_eq!(
            bash_effect_risk("sh -c 'printf opaque'"),
            ToolEffectRisk::LocalEffect,
            "opaque ordinary shell stays local-effect; false negatives are accepted in v1"
        );
        assert_eq!(bash_effect_risk("gh pr list"), ToolEffectRisk::ReadOnly);
        assert_eq!(bash_effect_risk("gh api user"), ToolEffectRisk::ReadOnly);
        for command in [
            "git push origin main",
            "gh pr merge 374 --squash",
            "gh api repos/intellinesia/snippet/dispatches -X POST",
            "rm -rf build",
            "git reset --hard HEAD",
            "curl -X POST https://example.invalid/hook",
            "curl --request 'post' https://example.invalid/hook",
            "echo $(git push)",
        ] {
            assert_eq!(
                bash_effect_risk(command),
                ToolEffectRisk::HighRisk,
                "{command}"
            );
        }
        assert_eq!(
            effect_risk("message", &json!({"action": "send"})),
            ToolEffectRisk::HighRisk
        );
        assert_eq!(
            effect_risk("message_parent", &json!({"message": "status", "wait": true})),
            ToolEffectRisk::HighRisk
        );
        assert_eq!(
            effect_risk("task", &json!({"action": "ledger"})),
            ToolEffectRisk::ReadOnly
        );
        assert_eq!(
            effect_risk("change_files", &json!({})),
            ToolEffectRisk::LocalEffect
        );
        for (name, args) in [
            ("tasks", json!({"action": "list"})),
            ("tasks", json!({"action": "inspect"})),
            ("tasks", json!({"action": "ledger"})),
            ("sessions", json!({"action": "clean_up", "op": "list"})),
            ("message", json!({"action": "questions"})),
            ("calls", json!({"action": "list"})),
            ("calls", json!({"action": "mode"})),
            ("event", json!({"action": "list"})),
            ("loose", json!({"action": "list"})),
            ("desk", json!({"action": "guide"})),
            ("desk", json!({"action": "parallelism"})),
            ("canvas", json!({"action": "read"})),
            ("canvas", json!({"action": "list"})),
            ("canvas", json!({"action": "thumbnail"})),
            ("canvas", json!({"action": "pins", "op": "list"})),
            ("task", json!({"action": "checklist", "op": "read"})),
            ("message", json!({"action": "group", "op": "list"})),
            ("message", json!({"action": "group", "op": "read"})),
            ("process", json!({"action": "list"})),
            ("process", json!({"action": "log"})),
            ("process", json!({"action": "wait"})),
            ("process", json!({"action": "watches"})),
            ("wake", json!({"action": "automation", "op": "show"})),
            ("wake", json!({"action": "every", "op": "show"})),
            ("read", json!({"action": "chats"})),
            ("web", json!({"action": "search"})),
            ("skill", json!({"action": "load"})),
        ] {
            assert_eq!(
                effect_risk(name, &args),
                ToolEffectRisk::ReadOnly,
                "{name} {args} is read-only"
            );
        }
        assert_eq!(
            effect_risk("canvas", &json!({"action": "apply"})),
            ToolEffectRisk::LocalEffect
        );
        assert_eq!(
            effect_risk("calls", &json!({"action": "mode", "mode": "code"})),
            ToolEffectRisk::LocalEffect
        );
        assert_eq!(
            effect_risk("tasks", &json!({"action": "create"})),
            ToolEffectRisk::HighRisk
        );
        assert_eq!(
            effect_risk("message", &json!({"action": "group", "op": "post"})),
            ToolEffectRisk::HighRisk
        );
        assert_eq!(
            effect_risk("sessions", &json!({"action": "state", "settled": true})),
            ToolEffectRisk::HighRisk
        );
        assert_eq!(
            effect_risk("user_on_call", &json!({"state": "on_call"})),
            ToolEffectRisk::HighRisk
        );
        assert_eq!(
            effect_risk("canvas", &json!({"action": "pins", "op": "reply", "pin_id": "p1", "reply": "done"})),
            ToolEffectRisk::HighRisk
        );
        assert_eq!(
            effect_risk("process", &json!({"action": "watch", "path": "out.log"})),
            ToolEffectRisk::HighRisk
        );
        assert_eq!(
            effect_risk("wake", &json!({"action": "automation", "op": "set"})),
            ToolEffectRisk::HighRisk
        );
        assert_eq!(
            effect_risk("sessions", &json!({"action": "clean_up", "op": "delete"})),
            ToolEffectRisk::HighRisk
        );
        assert_eq!(
            effect_risk("never_seen_tool", &json!({})),
            ToolEffectRisk::HighRisk
        );
    }

    #[tokio::test]
    async fn concurrent_fresh_id_duplicates_share_one_execution_and_result() {
        let (state, mut calls) = test_mcp_state("tok");
        let state = std::sync::Arc::new(state);
        let mut handles = Vec::new();
        for id in 1..=7 {
            let st = state.clone();
            handles.push(tokio::spawn(async move {
                let mut request = bash_request(id, "cat Cargo.toml");
                let params = request
                    .get_mut("params")
                    .and_then(Value::as_object_mut)
                    .expect("params object");
                params
                    .get_mut("arguments")
                    .and_then(Value::as_object_mut)
                    .expect("arguments object")
                    .insert("toolSummary".into(), format!("summary {id}").into());
                params.insert(
                    "_meta".into(),
                    json!({"progressToken": format!("progress-{id}")}),
                );
                mcp_dispatch(&st, request).await
            }));
        }

        let call = calls.recv().await.expect("leader enqueued one execution");
        wait_for_operation_waiters(&state, 7).await;
        assert!(
            calls.try_recv().is_err(),
            "semantic duplicates must not enqueue additional executions"
        );
        call.reply
            .send(success_value("shared-output"))
            .expect("execution reply channel open");

        let mut replies = Vec::new();
        for handle in handles {
            replies.push(
                handle
                    .await
                    .expect("duplicate dispatch joined")
                    .expect("duplicate dispatch replied"),
            );
        }
        assert!(
            calls.try_recv().is_err(),
            "seven duplicate requests executed once"
        );
        let mut ids: Vec<u64> = replies
            .iter()
            .filter_map(|reply| reply.get("id").and_then(Value::as_u64))
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 2, 3, 4, 5, 6, 7]);
        let first_texts: std::collections::BTreeSet<&str> = replies
            .iter()
            .filter_map(|reply| result_texts(reply).first().copied())
            .collect();
        assert_eq!(first_texts.len(), 1, "all callers share one result text");
        assert!(
            first_texts
                .iter()
                .next()
                .is_some_and(|text| text.contains("shared-output")),
            "{first_texts:?}"
        );
        assert!(
            replies
                .iter()
                .all(|reply| reply.pointer("/result/isError") == Some(&Value::Bool(false)))
        );
        let shared = replies
            .iter()
            .filter(|reply| {
                reply.pointer("/result/_meta/dedupe/role")
                    == Some(&Value::String("semantic_duplicate".into()))
            })
            .count();
        assert_eq!(
            shared, 6,
            "one leader and six shared duplicates: {replies:?}"
        );
        assert_eq!(
            state.served.lock().expect("served lock")["bash"].len(),
            7,
            "each distinct logical semantic duplicate gets its own served entry"
        );
    }

    #[tokio::test]
    async fn approval_pending_duplicate_calls_collapse_to_one_in_flight_operation() {
        let (mut state, mut calls) = test_mcp_state("tok");
        state.tools.push(NativeToolDefinition {
            name: "message".into(),
            description: String::new(),
            input_schema: json!({}),
        });
        let state = std::sync::Arc::new(state);
        let arguments = json!({"action": "send", "message": "Approve the deploy?", "wait": true});
        let mut handles = Vec::new();
        for id in 1..=2 {
            let st = state.clone();
            let arguments = arguments.clone();
            handles.push(tokio::spawn(async move {
                mcp_dispatch(&st, tool_request(id, "message", arguments)).await
            }));
        }

        let call = calls.recv().await.expect("leader enqueued the question");
        wait_for_operation_waiters(&state, 2).await;
        assert!(
            calls.try_recv().is_err(),
            "the pending approval question must not be asked twice"
        );
        call.reply
            .send(success_value("approved answer"))
            .expect("question reply channel open");
        for handle in handles {
            let reply = handle
                .await
                .expect("question dispatch joined")
                .expect("question dispatch replied");
            assert!(
                result_texts(&reply)
                    .first()
                    .is_some_and(|text| text.contains("approved answer")),
                "{reply}"
            );
        }
    }

    #[tokio::test]
    async fn completed_exact_wire_replay_replays_result_without_rerun() {
        let (state, mut calls) = test_mcp_state("tok");
        let state = std::sync::Arc::new(state);
        let request = bash_request(9, "cat README.md");
        let first =
            dispatch_and_complete(state.clone(), &mut calls, request.clone(), "wire output").await;

        let second = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            mcp_dispatch(&state, request),
        )
        .await
        .expect("exact wire replay returns the stored result")
        .expect("exact wire replay produced a response");
        assert!(
            calls.try_recv().is_err(),
            "the exact wire replay must not execute again"
        );
        assert_eq!(
            state.served.lock().expect("served lock")["bash"].len(),
            1,
            "exact wire replay does not leave a stale extra served entry"
        );
        assert_eq!(
            result_texts(&first).first(),
            result_texts(&second).first(),
            "wire replay preserves the original result text"
        );
        assert_eq!(
            second.pointer("/result/_meta/dedupe/role"),
            Some(&Value::String("wire_replay".into()))
        );
        assert!(
            result_texts(&second)
                .iter()
                .any(|text| text.contains("<dedupe_notice>")),
            "wire replay is visibly annotated: {second}"
        );
    }

    #[tokio::test]
    async fn completed_read_only_and_local_semantic_retries_execute_again() {
        for command in ["cat README.md", "printf hi > local.tmp"] {
            let (state, mut calls) = test_mcp_state("tok");
            let state = std::sync::Arc::new(state);
            let first = dispatch_and_complete(
                state.clone(),
                &mut calls,
                bash_request(1, command),
                "first output",
            )
            .await;
            assert!(
                result_texts(&first)
                    .first()
                    .is_some_and(|text| text.contains("first output"))
            );

            let second = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                dispatch_and_complete(
                    state.clone(),
                    &mut calls,
                    bash_request(2, command),
                    "second output",
                ),
            )
            .await
            .expect("ordinary completed operations rerun instead of hanging as replays");
            assert!(
                result_texts(&second)
                    .first()
                    .is_some_and(|text| text.contains("second output")),
                "fresh semantic retry got a fresh execution: {second}"
            );
            assert!(
                second.pointer("/result/_meta/dedupe").is_none(),
                "ordinary fresh execution is not annotated as a replay: {second}"
            );
        }
    }

    #[tokio::test]
    async fn completed_read_only_surface_semantic_retry_executes_again() {
        let (mut state, mut calls) = test_mcp_state("tok");
        state.tools.push(NativeToolDefinition {
            name: "tasks".into(),
            description: String::new(),
            input_schema: json!({}),
        });
        let state = std::sync::Arc::new(state);
        let arguments = json!({"action": "list"});
        let first = dispatch_and_complete(
            state.clone(),
            &mut calls,
            tool_request(1, "tasks", arguments.clone()),
            "first task list",
        )
        .await;
        assert!(
            result_texts(&first)
                .first()
                .is_some_and(|text| text.contains("first task list")),
            "{first}"
        );

        let second = dispatch_and_complete(
            state.clone(),
            &mut calls,
            tool_request(2, "tasks", arguments),
            "second task list",
        )
        .await;
        assert!(
            result_texts(&second)
                .first()
                .is_some_and(|text| text.contains("second task list")),
            "a completed read-only surface call must run again: {second}"
        );
        assert!(
            second.pointer("/result/_meta/dedupe").is_none(),
            "read-only surface reruns are not replayed: {second}"
        );
    }

    #[tokio::test]
    async fn completed_high_risk_semantic_retry_fails_closed_to_replay() {
        let (state, mut calls) = test_mcp_state("tok");
        let state = std::sync::Arc::new(state);
        let request = bash_request(1, "git push origin main");
        dispatch_and_complete(state.clone(), &mut calls, request.clone(), "pushed").await;

        let second = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            mcp_dispatch(&state, bash_request(2, "git push origin main")),
        )
        .await
        .expect("protected replay returns without enqueueing another push")
        .expect("protected replay produced a response");
        assert!(
            calls.try_recv().is_err(),
            "the high-risk fresh-id retry must not execute again"
        );
        assert!(
            result_texts(&second)
                .first()
                .is_some_and(|text| text.contains("pushed")),
            "{second}"
        );
        assert_eq!(
            second.pointer("/result/_meta/dedupe/role"),
            Some(&Value::String("protected_replay".into()))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn high_risk_semantic_retry_reruns_after_the_protection_window() {
        let (state, mut calls) = test_mcp_state("tok");
        let state = std::sync::Arc::new(state);
        dispatch_and_complete(
            state.clone(),
            &mut calls,
            bash_request(1, "git push origin main"),
            "first push",
        )
        .await;
        tokio::time::advance(HIGH_RISK_REPLAY_TTL + std::time::Duration::from_secs(1)).await;

        let second = dispatch_and_complete(
            state.clone(),
            &mut calls,
            bash_request(2, "git push origin main"),
            "second push",
        )
        .await;
        assert!(
            result_texts(&second)
                .first()
                .is_some_and(|text| text.contains("second push")),
            "{second}"
        );
        assert!(second.pointer("/result/_meta/dedupe").is_none(), "{second}");
    }

    #[tokio::test]
    async fn batch_semantic_duplicate_uses_the_batch_operation_after_completion() {
        let token = "tok".to_string();
        let (state, mut calls) = test_mcp_state(&token);
        let batch = json!([
            bash_request(1, "cat Cargo.toml"),
            bash_request(2, "cat Cargo.toml")
        ]);
        let handler_state = state.clone();
        let handler_token = token.clone();
        let handler = tokio::spawn(async move {
            mcp_handler(AxState(handler_state), AxPath(handler_token), Json(batch)).await
        });

        let call = calls.recv().await.expect("first batch item executed");
        call.reply
            .send(success_value("batch output"))
            .expect("batch execution reply channel open");
        let response = tokio::time::timeout(std::time::Duration::from_secs(2), handler)
            .await
            .expect("batch completed without a second execution")
            .expect("batch handler joined");
        assert!(
            calls.try_recv().is_err(),
            "second semantic batch item must not execute again"
        );
        let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .expect("batch response body");
        let replies: Value = serde_json::from_slice(&bytes).expect("batch response JSON");
        let items = replies.as_array().expect("batch response array");
        assert_eq!(items.len(), 2);
        assert_eq!(
            items[1].pointer("/result/_meta/dedupe/role"),
            Some(&Value::String("semantic_duplicate".into())),
            "{items:?}"
        );
        assert!(
            result_texts(&items[1])
                .first()
                .is_some_and(|text| text.contains("batch output")),
            "{items:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn same_numeric_id_with_different_params_is_not_semantically_deduped() {
        let (state, mut calls) = test_mcp_state("tok");
        let state = std::sync::Arc::new(state);
        let st = state.clone();
        let first = tokio::spawn(async move {
            mcp_dispatch(&st, bash_request(1, "sleep 999")).await
        });
        let first_call = calls.recv().await.expect("first request executed");
        let st = state.clone();
        let second = tokio::spawn(async move {
            mcp_dispatch(&st, bash_request(1, "cat Cargo.toml")).await
        });
        let second_call = tokio::time::timeout(std::time::Duration::from_secs(2), calls.recv())
            .await
            .expect("same id with different params executes independently")
            .expect("second execution channel open");
        assert_eq!(second_call.arguments["command"], "cat Cargo.toml");
        first_call
            .reply
            .send(success_value("first output"))
            .expect("first reply channel open");
        second_call
            .reply
            .send(success_value("second output"))
            .expect("second reply channel open");
        let first_reply = first.await.expect("first joined").expect("first replied");
        let second_reply = second.await.expect("second joined").expect("second replied");
        assert!(
            result_texts(&first_reply)
                .first()
                .is_some_and(|text| text.contains("first output")),
            "{first_reply}"
        );
        assert!(
            result_texts(&second_reply)
                .first()
                .is_some_and(|text| text.contains("second output")),
            "{second_reply}"
        );
    }

    #[tokio::test]
    async fn batch_rejects_reused_id_with_different_params() {
        let token = "tok".to_string();
        let (state, mut calls) = test_mcp_state(&token);
        let batch = json!([
            bash_request(1, "cat Cargo.toml"),
            bash_request(1, "cat README.md")
        ]);
        let handler_state = state.clone();
        let handler_token = token.clone();
        let handler = tokio::spawn(async move {
            mcp_handler(AxState(handler_state), AxPath(handler_token), Json(batch)).await
        });
        let call = calls.recv().await.expect("first batch item executed");
        call.reply
            .send(success_value("batch output"))
            .expect("batch execution reply channel open");
        let response = tokio::time::timeout(std::time::Duration::from_secs(2), handler)
            .await
            .expect("batch completed")
            .expect("batch handler joined");
        assert!(
            calls.try_recv().is_err(),
            "ambiguous duplicate-id item must not execute"
        );
        let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .expect("batch response body");
        let replies: Value = serde_json::from_slice(&bytes).expect("batch response JSON");
        assert_eq!(replies[1]["error"]["code"], -32600, "{replies}");
    }

    #[tokio::test]
    async fn semantic_dedupe_is_scoped_per_lane_or_bridge_token() {
        let (state_a, mut calls_a) = test_mcp_state("lane-a");
        let (mut state_b, mut calls_b) = test_mcp_state("lane-b");
        state_b.dedupe = state_a.dedupe.clone();
        let state_a = std::sync::Arc::new(state_a);
        let state_b = std::sync::Arc::new(state_b);
        assert_ne!(
            semantic_key("lane-a", "bash", &Value::Null, &json!({"command": "cat Cargo.toml"})),
            semantic_key("lane-b", "bash", &Value::Null, &json!({"command": "cat Cargo.toml"}))
        );

        let st = state_a.clone();
        let first = tokio::spawn(async move {
            mcp_dispatch(&st, bash_request(1, "cat Cargo.toml")).await
        });
        let st = state_b.clone();
        let second = tokio::spawn(async move {
            mcp_dispatch(&st, bash_request(1, "cat Cargo.toml")).await
        });
        let (call_a, call_b) = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            async { tokio::join!(calls_a.recv(), calls_b.recv()) },
        )
        .await
        .expect("different lane scopes both execute");
        call_a
            .expect("lane a execution")
            .reply
            .send(success_value("lane a output"))
            .expect("lane a reply channel open");
        call_b
            .expect("lane b execution")
            .reply
            .send(success_value("lane b output"))
            .expect("lane b reply channel open");
        let first = first.await.expect("lane a dispatch joined").unwrap();
        let second = second.await.expect("lane b dispatch joined").unwrap();
        assert!(
            result_texts(&first)
                .first()
                .is_some_and(|text| text.contains("lane a output")),
            "{first}"
        );
        assert!(
            result_texts(&second)
                .first()
                .is_some_and(|text| text.contains("lane b output")),
            "{second}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn direct_duplicate_consumes_a_queued_late_result_exactly_once() {
        let (mut state, mut calls) = test_mcp_state("tok");
        state.sync_wait = std::time::Duration::from_secs(1);
        let state = std::sync::Arc::new(state);
        let request = call_request(1);
        let st = state.clone();
        let first_request = request.clone();
        let first = tokio::spawn(async move { mcp_dispatch(&st, first_request).await });
        let call = calls.recv().await.expect("first execution enqueued");
        tokio::time::advance(std::time::Duration::from_secs(2)).await;
        let first_reply = first
            .await
            .expect("first dispatch joined")
            .expect("first dispatch replied");
        assert!(
            result_texts(&first_reply)
                .first()
                .is_some_and(|text| text.contains("is still running")),
            "{first_reply}"
        );

        call.reply
            .send(success_value("late output"))
            .expect("late execution reply channel open");
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        assert_eq!(state.late.lock().expect("late lock").len(), 1);

        let replay = mcp_dispatch(&state, request)
            .await
            .expect("wire replay replied");
        assert!(
            result_texts(&replay)
                .first()
                .is_some_and(|text| text.contains("late output")),
            "{replay}"
        );
        assert!(state.late.lock().expect("late lock").is_empty());

        let third = dispatch_and_complete(
            state.clone(),
            &mut calls,
            bash_request(3, "cat Cargo.toml"),
            "unrelated output",
        )
        .await;
        assert!(
            !result_texts(&third)
                .iter()
                .any(|text| text.contains("<late_tool_result name=\"bash\">\nlate output")),
            "late result must not be resurrected or duplicated: {third}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_abandoned_message_parent_call_leaves_the_answer_for_the_next_one() {
        let dir = tempfile::tempdir().unwrap();
        let mailbox = std::sync::Arc::new(crate::lanes::LaneMailbox::default());
        let (tool, mut asked) = crate::lanes::test_message_parent(
            &mailbox,
            Some(CliKind::Devin.sync_wait() - std::time::Duration::from_secs(10)),
        );
        let mut tools = ToolRegistry::new();
        tools.insert(tool);
        let config = HarnessConfig {
            lane_mailbox: Some(mailbox.clone()),
            ..Default::default()
        };
        let ctx = ToolContext::new(dir.path())
            .unwrap()
            .with_store_path(dir.path().join("snippet.db"));
        let harness = CodingHarness::new(config, tools, ctx);
        let streak = StreakCell::default();
        let ask = || {
            let (reply, rx) = oneshot::channel();
            let call = McpCall {
                name: "message_parent".into(),
                arguments: json!({"message": "Which room?", "wait": true}),
                surface_name: None,
                uses_op: false,
                inner: false,
                reply,
            };
            (call, rx)
        };

        let (abandoned, hung_up) = ask();
        let (retry, answer) = ask();
        tokio::join!(harness.execute_cli_call(abandoned, &streak), async {
            asked.recv().await.unwrap();
            drop(hung_up);
            tokio::join!(harness.execute_cli_call(retry, &streak), async {
                asked.recv().await.unwrap();
                mailbox.push("room a5171308".into());
            });
        });
        assert_eq!(answer.await.unwrap()["data"]["answer"], "room a5171308");
        assert!(mailbox.drain().is_empty());
    }

    #[tokio::test]
    async fn progress_nudges_ride_a_tool_result_without_the_user_wrapper() {
        let (state, mut calls) = test_mcp_state("tok");
        let state = std::sync::Arc::new(state);
        let nudge = progress_nudge(80, 40);
        assert!(is_system_nudge(&nudge));
        assert!(!is_system_nudge("<progress is fine>"));
        assert!(nudge.contains("snippet tool progress.report"), "{nudge}");
        state
            .steers
            .lock()
            .unwrap()
            .extend([nudge.clone(), "use the staging db".to_string()]);
        let st = state.clone();
        let reply = tokio::spawn(async move { mcp_dispatch(&st, call_request(1)).await });
        let call = calls.recv().await.unwrap();
        call.reply
            .send(json!({"schema_version": 1, "status": "success", "data": {"output": "ok"}}))
            .unwrap();
        let reply = reply.await.unwrap().unwrap();
        let texts: Vec<&str> = reply
            .pointer("/result/content")
            .and_then(Value::as_array)
            .unwrap()
            .iter()
            .filter_map(|c| c.get("text").and_then(Value::as_str))
            .collect();
        let user = texts
            .iter()
            .find(|t| t.contains("<user_message_mid_turn>"))
            .unwrap();
        assert!(
            user.contains("use the staging db") && !user.contains("progress_nudge"),
            "{user}"
        );
        assert!(texts.iter().any(|t| *t == nudge), "{texts:?}");
    }

    fn get_request(method: &str, token: &str) -> Request {
        Request::builder()
            .method(method)
            .uri(format!("/mcp/{token}"))
            .body(axum::body::Body::empty())
            .unwrap()
    }

    #[tokio::test]
    async fn mcp_http_get_delete_and_session_id() {
        let token = "0123456789abcdef0123456789abcdef".to_string();
        let (state, _calls) = test_mcp_state(&token);

        let res = mcp_get(
            AxState(state.clone()),
            AxPath(token.clone()),
            get_request("GET", &token),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        let content_type = res
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            content_type.starts_with("text/event-stream"),
            "{content_type}"
        );
        assert_eq!(res.headers().get("cache-control").unwrap(), "no-cache");
        assert_eq!(
            res.headers().get("mcp-session-id").unwrap(),
            "snippet-01234567"
        );

        let res = mcp_get(
            AxState(state.clone()),
            AxPath("badtoken".into()),
            get_request("GET", "badtoken"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::NOT_FOUND);

        let res = mcp_get(
            AxState(state.clone()),
            AxPath(token.clone()),
            get_request("HEAD", &token),
        )
        .await;
        assert_eq!(res.status(), StatusCode::METHOD_NOT_ALLOWED);

        let res = mcp_delete(AxState(state.clone()), AxPath(token.clone())).await;
        assert_eq!(res.status(), StatusCode::NO_CONTENT);

        let res = mcp_handler(
            AxState(state),
            AxPath(token),
            Json(json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})),
        )
        .await;
        assert_eq!(
            res.headers().get("mcp-session-id").unwrap(),
            "snippet-01234567"
        );
    }

    #[test]
    fn stall_action_restarts_devin_and_claude_once() {
        assert_eq!(stall_action(0, CliKind::Devin), StallAction::Restart);
        assert_eq!(stall_action(0, CliKind::ClaudeCode), StallAction::Restart);
        assert_eq!(stall_action(1, CliKind::Devin), StallAction::Fail);
        assert_eq!(stall_action(1, CliKind::ClaudeCode), StallAction::Fail);
        assert_eq!(stall_action(0, CliKind::Antigravity), StallAction::Fail);
    }
}

/// How many times a lane that ends its turn without terminate_loop is asked to go on.
const LANE_REPORT_NUDGES: usize = 3;

fn lane_report_nudge() -> String {
    crate::envelope::Envelope::new("lane")
        .child(
            "note",
            "Your turn ended without `terminate_loop`, so this lane is not finished. If work remains, carry on with it now. When it is all done, call `terminate_loop` with `summary`, `findings`, `tests` and `open`; that call is the only way a lane finishes.",
        )
        .render()
}

/// The report a CLI run handed back through terminate_loop, if it did.
pub(crate) fn cli_closing(events: &[HarnessEvent]) -> Option<Value> {
    events.iter().rev().find_map(|e| match e {
        HarnessEvent::ToolResult { tool_name, result } if tool_name == "terminate_loop" => {
            Some(result.clone())
        }
        _ => None,
    })
}

#[cfg(test)]
mod lane_closing_tests {
    use super::{HarnessEvent, cli_closing, cli_meta_tool_definitions};
    use serde_json::json;

    #[test]
    fn the_last_terminate_loop_result_is_the_closing() {
        let events = vec![
            HarnessEvent::ToolResult {
                tool_name: "bash".into(),
                result: json!({"ok": 1}),
            },
            HarnessEvent::ToolResult {
                tool_name: "terminate_loop".into(),
                result: json!({"summary": "done", "tests": "ok"}),
            },
        ];
        assert_eq!(cli_closing(&events).unwrap()["summary"], "done");
        assert!(cli_closing(&events[..1]).is_none());
    }

    #[test]
    fn only_headless_runs_are_served_terminate_loop() {
        let has = |once| {
            cli_meta_tool_definitions(once, false, &[])
                .iter()
                .any(|d| d.name == "terminate_loop")
        };
        assert!(has(true));
        assert!(!has(false));
    }
}

#[cfg(test)]
mod preamble_tests {
    use super::{CliKind, tool_prompt_preamble};

    #[test]
    fn cli_preambles_include_the_provider_tool_protocol_and_stay_small() {
        let cases: [(CliKind, &[&str]); 3] = [
            (
                CliKind::ClaudeCode,
                &["stream-json", "/compact", "mcp__snippet__bash"],
            ),
            (
                CliKind::Devin,
                &["`devin acp`", "mcp_call_tool", "\"arguments\""],
            ),
            (
                CliKind::Antigravity,
                &["`agy acp`", "mcp_snippet_bash", "view_file", ".gemini"],
            ),
        ];
        for (kind, facts) in cases {
            let text = tool_prompt_preamble(kind);
            assert!(!text.contains("change_files"), "a common preamble must not promise an editor to a read-only desk");
            assert!(
                text.len() <= 1100,
                "{kind:?} preamble is {} bytes",
                text.len()
            );
            for fact in facts {
                assert!(
                    text.contains(fact),
                    "{kind:?} preamble lacks {fact}: {text}"
                );
            }
        }
    }
}
