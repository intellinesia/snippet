use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::time::sleep;

use crate::inline::{extract_inline_tool_submissions, looks_like_inline_tool_submission};
use crate::lanes::{LaneManager, LaneRecord, LaneResult, LaneStatus, ModelFactory};
use crate::llm::{
    AgentModel, GeneratedToolCall, HarnessMessage, NativeToolDefinition, StreamBuffer, StreamHandle,
};
use crate::meta::{self, parse_ask_user, parse_delegate_brief};
use crate::prompts::coding_system_prompt;
use crate::shell_guard::{ShellVerdict, classify_shell_command};
use crate::signals::RuntimeSignal;
use crate::tools::{ToolContext, ToolError, ToolRegistry};
use crate::watches::{WatchEvent, WatchManager, WatchRecord};

/// Consecutive tool-call turns with no real work before the run is wrapped up.
const MAX_UNPRODUCTIVE_TURNS: usize = 10;

/// Consecutive plan-only turns before raising a `PlanOnly` nudge.
const PLAN_LOOP_AT: usize = 3;
/// Tool-call turns without a plan update, while steps are unfinished, before a
/// reminder to bring the plan up to date.
const PLAN_STALE_AFTER: u64 = 10;
/// Reads of the same unchanged file in one request before a reminder.
const REPEATED_READ_AT: usize = 3;
/// Consecutive tool-call turns without a word before asking for a progress note.
const SILENT_RUN_AT: usize = 5;
/// File-change calls with nothing run in between before asking for a check.
const UNVERIFIED_EDITS_AT: usize = 4;
/// Whole-file rewrites of the same path in one request before a reminder.
const REWRITE_AT: usize = 3;

/// A single-turn tool batch this large raises `BatchBackpressure`.
const LARGE_TOOL_BATCH: usize = 10;

/// Read-only tools whose exact-duplicate re-call within a request is wasteful
/// spinning (the result is already in history). A write to memory clears it.

/// Tools that change the workspace: manual approval gates them, and a
/// successful one invalidates the dedup set.
const MUTATING_TOOLS: [&str; 2] = ["change_files", "bash"];

#[derive(Debug, Clone)]
pub struct HarnessConfig {
    /// Runaway backstop for the one-shot / lane loop (the interactive loop is
    /// unbounded). High so deep, many-step work is never cut short — it only trips
    /// on a genuine runaway.
    pub runtime_backstop_iterations: usize,
    pub system_prompt: String,
    pub state_path: Option<PathBuf>,
    pub resume: bool,
    /// Consecutive model-call failures tolerated before giving up. `0` fails on
    /// the first error (used by one-shot tests).
    pub max_consecutive_recovery: usize,
    pub recovery_base_ms: u64,
    pub recovery_max_ms: u64,
    /// Exa API key, propagated to delegated lanes so their tool set matches the
    /// main agent's (web_search enabled only when set).
    pub exa_api_key: Option<String>,
    /// Configured model context window for this run; used by compaction gates.
    pub context_window_tokens: u64,
    /// Full history rewrite (agentic table) when prompt usage hits this % of window.
    pub compact_at_pct: u8,
    /// Start fresh runs in manual approval mode (bash + file edits wait for y/n).
    pub manual_approval: bool,
    /// Inject the `<memory>` block (each scope's path and MEMORY.md) into the
    /// system prefix each session.
    pub memory_enabled: bool,
    /// Run the reflection pass after a request that did real work (main session only).
    pub memory_reflect: bool,
    /// Optional live progress sink used by delegated lanes. Progress is operational
    /// status only (tool names/paths, never prompts) and is not user-addressable.
    pub progress_tx: Option<mpsc::UnboundedSender<crate::lanes::LaneProgress>>,
    pub progress_id: Option<String>,
    /// Lead coordinates durable sessions rather than spawning lanes.
    pub allow_lane_control: bool,
    pub lane_approval: Option<crate::lanes::LaneApprovalRoute>,
    pub lane_mailbox: Option<std::sync::Arc<crate::lanes::LaneMailbox>>,
    pub session_title: Option<String>,
    /// Inference profile this session runs on; lanes without their own inherit it.
    pub profile: Option<String>,
    pub hidden_meta: &'static [&'static str],
    pub seat_role: crate::surface::SeatRole,
    /// Fixed tool mode; None follows the session, agent and universal switches.
    pub tool_mode: Option<crate::config::ToolMode>,
}

impl Default for HarnessConfig {
    fn default() -> Self {
        Self {
            runtime_backstop_iterations: 1000,
            system_prompt: coding_system_prompt(),
            state_path: None,
            resume: false,
            max_consecutive_recovery: 3,
            recovery_base_ms: 1_000,
            recovery_max_ms: 30_000,
            exa_api_key: None,
            context_window_tokens: 128_000,
            compact_at_pct: 90,
            manual_approval: false,
            memory_enabled: true,
            memory_reflect: true,
            progress_tx: None,
            progress_id: None,
            allow_lane_control: true,
            lane_approval: None,
            lane_mailbox: None,
            session_title: None,
            profile: None,
            hidden_meta: &[],
            seat_role: crate::surface::SeatRole::Work,
            tool_mode: None,
        }
    }
}

/// One file in a [`HarnessEvent::TurnChanges`]: path relative to the workspace.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FileChange {
    pub path: String,
    pub add: u64,
    pub del: u64,
    /// added, deleted or renamed; absent for a changed file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    /// A renamed file's old path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HarnessEvent {
    /// What the turn that just ended changed in the workspace. UI-only: never sent to the model.
    TurnChanges {
        files: Vec<FileChange>,
        total_files: usize,
        add: u64,
        del: u64,
        /// The rest of the files, past the first few in `files`, so the app can
        /// list them all. Older apps read `files` only.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        more: Vec<FileChange>,
        /// The snapshots the turn is counted between, for one file's diff.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        to: Option<String>,
    },
    UserInput {
        text: String,
    },
    /// A mid-run user message injected while the agent was working (steering).
    Steer {
        text: String,
    },
    AssistantText {
        text: String,
        /// Set by the daemon on a voice turn that produced no speak call.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        quiet: bool,
    },
    /// The agent replaced its visible plan.
    PlanUpdated {
        steps: Vec<PlanStep>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        explanation: Option<String>,
    },
    /// A direct message between this session and an agent.
    ///
    /// Recorded in BOTH directions so the transcript shows the exchange: what
    /// this session sent out, and what came back. Without the outbound record a
    /// reply would appear from nowhere with no indication of what was asked.
    AgentMessage {
        /// The agent on the other side.
        agent_id: String,
        body: String,
        /// True when this session sent it; false when the agent replied.
        outbound: bool,
    },
    /// Someone other than this session dispatched a task, recorded here so the
    /// coordinator's transcript shows what was sent out on its behalf.
    ///
    /// A NOTICE, never a wake: the work is already routed to a worker, so waking
    /// Lead would spend a turn on something that needs no decision.
    TaskDispatched {
        task_id: String,
        title: String,
        /// The session the work was routed to.
        session_id: String,
        /// Who dispatched it — `human` for a user filing work directly.
        by: String,
    },
    ProfileSwitched {
        from: String,
        to: String,
        resets_at: i64,
    },
    LimitReached {
        profile: String,
        resets_at: i64,
        options: Vec<String>,
    },
    LimitWait {
        profile: String,
        resets_at: i64,
    },
    /// The agent presented a file to the user (an openable card in the UIs).
    FilePresented {
        path: String,
        caption: Option<String>,
    },
    /// The agent presented an artifact: a new one, or a new version of one.
    ArtifactPresented {
        id: String,
        version: u32,
        title: String,
        artifact_kind: String,
        caption: Option<String>,
        path: String,
        /// "inline" previews it in the conversation, "card" keeps it a row.
        /// None leaves the choice to the client's default for the kind.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        display: Option<String>,
    },
    /// A runtime-injected correction after recoverable failures.
    SystemDecision {
        step: String,
        reasoning: String,
    },
    ModelError {
        message: String,
    },
    /// The agent asked the user a question and the turn is paused.
    UserQuestion {
        questions: Value,
    },
    /// In manual mode, a mutating tool is awaiting approval. `index`/`total` track
    /// position within a batch of tool calls so the UI can show "action 2 of 3".
    ApprovalRequest {
        tool_name: String,
        summary: String,
        index: usize,
        total: usize,
        /// Short headline: bash's `label`, else the call's `title` argument.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        /// Why the agent needs this, from the call's `reason` argument.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        /// The session allow-rule `approve_rule` would grant.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rule: Option<allow_rules::AllowRule>,
        /// The exact command, only when this is an ordinary shell approval.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        command: Option<String>,
    },
    /// Record of how an approval or question request was resolved.
    Decision {
        request: String,
        request_id: String,
        outcome: String,
        #[serde(default)]
        answer: Option<String>,
        #[serde(default)]
        tool_name: Option<String>,
        #[serde(default)]
        summary: Option<String>,
        by: String,
        via: String,
        at: i64,
        /// Label of the allow-rule granted with, or that auto-approved, the call.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rule: Option<String>,
    },
    /// A delegated lane was started.
    LaneSpawned {
        id: String,
        title: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_of: Option<String>,
    },
    LaneCancelled {
        id: String,
        title: String,
        reason: String,
    },
    /// A delegated lane reported back.
    LaneCompleted {
        id: String,
        title: String,
        status: LaneStatus,
        summary: Option<String>,
    },
    ToolCall {
        tool_name: String,
        arguments: Value,
    },
    ToolResult {
        tool_name: String,
        result: Value,
    },
    InvalidToolCall {
        tool_name: String,
        error: String,
    },
    /// Session ownership passed from one agent to another.
    SessionHandoff {
        /// Stays the same from request to switch; empty on older events.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        id: String,
        from: String,
        to: String,
        note: String,
        by: String,
        at: i64,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        pending: bool,
    },
    /// An event kind this build no longer produces (e.g. the retired `note`),
    /// read from an older session and ignored.
    #[serde(other)]
    Retired,
}

/// One step of the agent's visible plan.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PlanStep {
    pub step: String,
    pub status: PlanStatus,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PlanStatus {
    Pending,
    InProgress,
    Done,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HarnessOutcome {
    pub final_text: Option<String>,
    pub events: Vec<HarnessEvent>,
    pub iterations: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closing: Option<Value>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum HarnessStatus {
    /// No active turn; `HarnessState::why` says how the last one ended.
    #[default]
    #[serde(alias = "completed", alias = "interrupted")]
    Idle,
    Running,
    /// Paused on a question, approval or vault prompt.
    WaitingForInput,
    /// Stays failed until the next input.
    Failed,
}

/// Whether mutating tools (writes / shell) run freely or require per-call approval.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalMode {
    /// Mutating tools run without prompting (current behavior).
    #[default]
    Auto,
    /// Each mutating tool call pauses for the user's approval.
    Manual,
}

/// A user's decision on a pending approval, delivered to the in-flight step.
#[derive(Debug, Clone, Copy)]
pub enum ApprovalDecision {
    Approve,
    /// Approve this call and switch to Auto for the rest of the run.
    ApproveAll,
    /// Approve this call and grant the request's allow-rule for the session.
    ApproveRule,
    Deny,
}

/// A human message the session owes an answer to; cleared once the human is told something.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HumanWait {
    pub thread_id: String,
    pub since: String,
    #[serde(default)]
    pub steered: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct QueuedInput {
    pub id: String,
    pub text: String,
    /// Who sent it, kept only for a message a restart drain turned into a queue entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<DecisionSource>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct HarnessState {
    pub version: u32,
    pub status: HarnessStatus,
    pub created_at: String,
    pub updated_at: String,
    /// Absolute workspace folder this session runs in (for the serve daemon's
    /// device-wide session list). Empty on states from before this field existed.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub workspace: String,
    /// The session title. For a new session this is seeded from its first request;
    /// renaming replaces it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,

    /// True while a history-compaction pass is running (manual or auto). Surfaced
    /// so the UI can show a distinct "Compacting…" state instead of a generic
    /// "Running" — compaction can take a while and otherwise looks like a normal turn.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub compacting: bool,
    /// When the current running turn began (RFC3339). Cleared when not running
    /// so attached UIs can tick elapsed from the event, not from widget mount.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_started_at: Option<String>,
    /// When the current compaction pass began (RFC3339). Cleared when idle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compacting_started_at: Option<String>,
    /// Omitted on the attach wire (clients render from `events` + live stream).
    /// Default so snapshot/delta frames that strip LLM history still deserialize.
    #[serde(default)]
    pub messages: Vec<HarnessMessage>,
    /// Present on full snapshots; deltas send `new_events` instead and omit this.
    #[serde(default)]
    pub events: Vec<HarnessEvent>,
    pub iterations: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub final_text: Option<String>,
    /// Background delegated lanes (snapshot for display + resume).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lanes: Vec<LaneRecord>,
    /// Active file watches (`monitor` meta-tool) — snapshot for display + resume.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub watches: Vec<WatchRecord>,
    /// The currently pending `ask_user` question set, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_question: Option<Value>,
    /// Auto (run mutating tools freely) vs Manual (per-call approval).
    #[serde(default)]
    pub approval_mode: ApprovalMode,
    /// Allow-rules granted with `approve_rule`; in Manual mode a call they
    /// cover runs without asking. Survive mode switches.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow_rules: Vec<allow_rules::AllowRule>,
    /// Cumulative model token usage for this session (across all turns).
    #[serde(default)]
    pub total_tokens: u64,
    /// Cumulative prompt (input) tokens sent to the model this session.
    #[serde(default)]
    pub prompt_tokens: u64,
    /// Cumulative completion (output) tokens received this session.
    #[serde(default)]
    pub completion_tokens: u64,
    /// Prompt tokens of the most recent request (current context fill).
    #[serde(default)]
    pub last_prompt_tokens: u64,
    /// Cumulative prompt tokens served from the provider's cache this session.
    #[serde(default)]
    pub cache_read_tokens: u64,
    /// Working-tree checkpoints taken before each turn (newest last), for `/rewind`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checkpoints: Vec<CheckpointRecord>,
    /// Latest ChatGPT-subscription rate-limit usage, for the footer (None otherwise).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_limit: Option<crate::llm::RateLimitSnapshot>,
    /// The model's context window in tokens, for the usage gauge (0 = unknown).
    #[serde(default)]
    pub context_window: u64,
    /// Messages typed while a run is in progress — held until the turn ends
    /// (idle / interrupted), then submitted as the next turn. Shared across
    /// TUI and app clients so every attach sees the same queue. Always serialized
    /// (even empty) so a flush clears every attached client instead of leaving
    /// a stale hold list.
    #[serde(default)]
    pub queued_inputs: Vec<QueuedInput>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub human_waiting: Vec<HumanWait>,
    /// The agent's current plan, kept with `update_plan` and shown to the user
    /// as a checklist.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub plan: Vec<PlanStep>,
    /// Completed history compactions. Checkpoints record it so a rewind can
    /// tell whether their message position still exists.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub compactions: u64,
    /// Event count when memory was last curated (a reflection or a
    /// compaction), so the next reflection covers everything after it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reflected_events: Option<usize>,
    /// Set by the few writers that rewrite history in place — compaction,
    /// checkpoint rewind, interrupt rollback, tool-payload pruning. Those are the
    /// only cases where the append-only store cannot be appended to, so the flag
    /// is what lets a persist be an append the rest of the time. Never
    /// serialized: it describes the pending write, not the session.
    #[serde(skip)]
    pub history_rewritten: bool,
    /// Set only when existing events change or disappear (checkpoint rewind).
    /// Compaction and interrupt repair leave earlier events intact, so they
    /// must not force a full rewrite of the event log.
    #[serde(skip)]
    pub events_rewritten: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub why: Option<StatusWhy>,
    #[serde(skip)]
    pub transitions: Vec<StatusChange>,
    /// Queued texts taken away unsent, whose items the next save releases.
    #[serde(skip)]
    pub(crate) unsent: Vec<String>,
    /// Held updates shown by messages not yet saved; receipted when they are.
    #[serde(skip)]
    pub unsaved_updates: Vec<String>,
}

impl HarnessState {
    /// Idle persisted conversation with no turns — used when Lead
    /// opens a new chat so it can dispatch into it.
    pub fn blank(workspace: impl Into<String>, title: Option<String>) -> Self {
        let now = Utc::now().to_rfc3339();
        Self {
            version: 1,
            status: HarnessStatus::Idle,
            created_at: now.clone(),
            updated_at: now,
            workspace: workspace.into(),
            title,
            ..Self::default()
        }
    }

    pub(crate) fn drop_queued(&mut self) {
        let dropped = self.queued_inputs.drain(..).map(|item| item.text);
        self.unsent.extend(dropped);
    }

    /// Truncate events/messages/checkpoints to a checkpoint boundary.
    /// Returns the checkpoint label on success.
    pub fn apply_checkpoint_rewind(&mut self, checkpoint_id: &str) -> Result<String, String> {
        let cp = self
            .checkpoints
            .iter()
            .find(|c| c.id == checkpoint_id || c.id.starts_with(checkpoint_id))
            .cloned()
            .ok_or_else(|| format!("checkpoint not found: {checkpoint_id}"))?;
        let event_index = cp.event_index.min(self.events.len());
        self.events.truncate(event_index);
        if cp.compactions == self.compactions {
            let keep_system = usize::from(matches!(
                self.messages.first(),
                Some(HarnessMessage::System { .. })
            ));
            let message_index = cp.message_index.min(self.messages.len()).max(keep_system);
            self.messages.truncate(message_index);
        } else {
            self.messages.push(HarnessMessage::System {
                content: crate::envelope::Envelope::new("rewind")
                    .attr("message", &cp.label)
                    .child(
                        "note",
                        "The user rewound this session to before the message named in `message`. \
                         Everything after that point was undone, including file changes. Your \
                         context summary still describes some of that later work: treat it as \
                         not having happened.",
                    )
                    .render(),
            });
        }
        // A rewind moves history backwards, which an append-only store cannot
        // express — mark the pending write as a full replace.
        self.history_rewritten = true;
        self.events_rewritten = true;
        self.checkpoints.retain(|c| c.event_index <= event_index);
        self.final_text = None;
        self.pending_question = None;
        self.compacting = false;
        self.compacting_started_at = None;
        self.turn_started_at = None;
        self.drop_queued();
        transition(self, HarnessStatus::Idle, Some(StatusWhy::Interrupted));
        Ok(cp.label)
    }

    /// Return the original request for model-context features without making it
    /// part of the session metadata or public wire model.
    pub fn initial_request(&self) -> Option<&str> {
        self.messages.iter().find_map(|message| match message {
            HarnessMessage::User { content, .. } => Some(content.as_str()),
            _ => None,
        })
    }
}

fn normalize_state_title(state: &mut HarnessState) {
    let title_is_empty = state
        .title
        .as_deref()
        .map(str::trim)
        .is_none_or(|t| t.is_empty() || (t.starts_with('[') && t.contains("]\n")));
    if title_is_empty
        && let Some(request) = state
            .initial_request()
            .filter(|text| !text.trim().is_empty())
    {
        let label: String = crate::session::request_label(request)
            .chars()
            .take(120)
            .collect();
        if !label.trim().is_empty() {
            state.title = Some(label);
        }
    }
}

/// A working-tree snapshot the user can rewind to (a commit in the shadow repo).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CheckpointRecord {
    /// Shadow-repo commit id.
    pub id: String,
    /// The user prompt this checkpoint was taken before (truncated).
    pub label: String,
    pub created_at: String,
    /// Event count when checkpoint was taken — for truncating history on rewind.
    #[serde(default)]
    pub event_index: usize,
    /// Message count when checkpoint was taken — for truncating conversation on rewind.
    #[serde(default)]
    pub message_index: usize,
    /// `HarnessState::compactions` when the checkpoint was taken.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub compactions: u64,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// Inputs the interactive driver receives from its UI (or, headless, over the
/// wire — hence `Serialize`/`Deserialize`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum LoopInput {
    /// A new user message or a mid-run steer.
    UserMessage(String),
    /// An answer to a pending `ask_user` question.
    Answer(String),
    /// Request a manual history compaction pass.
    Compact,
    /// Park this session as intentionally waiting on an external obligation.
    Wait {
        on: String,
        until: String,
    },
    /// Archive the history and continue from a handover (the cache has lapsed).
    ContinueLean,
    /// Approve / deny the currently pending mutating tool call (manual mode).
    Approve,
    /// Approve the pending call and switch to Auto for the rest of the run.
    ApproveAll,
    /// Approve the pending call and grant its allow-rule for the session.
    ApproveRule,
    Deny,
    /// Switch between Auto and Manual (approval) mode.
    SetMode(ApprovalMode),
    /// Hold a message until the current run ends (idle / interrupted). Shown on
    /// every attached client. Does not steer the in-flight turn.
    Queue(QueuedInput),
    #[serde(skip)]
    DrainQueue {
        id: String,
        item: QueuedInput,
        receipt: std::sync::Arc<()>,
    },
    /// Drop one held message by its stable ID.
    Unqueue(String),
    /// Send one held message now as a mid-run steer and remove it by ID.
    SteerQueued(String),
    /// Drop every held message (`queued_inputs`) and anything buffered mid-step.
    DropQueued,
    /// Rename the session (user-set title override).
    SetTitle(String),
    /// Cancel the run.
    Interrupt,
    /// Record an event WITHOUT starting a turn.
    ///
    /// For information addressed to the session that the session's agent must not
    /// be made to act on: a reply from another agent, or the record of a message
    /// this session sent out. `UserMessage` would wake the agent and spend a turn
    /// on a notice — this records it and leaves the loop parked.
    Notice(HarnessEvent),
    /// Rewind to a checkpoint — truncate events and checkpoints to that point.
    Rewind {
        checkpoint: String,
    },
    /// Start a lane on the session's behalf (the daemon starting a task review).
    SpawnLane(LaneSpawn),
    /// Stop a running or paused lane on the user's behalf; answered via `lanes::complete_control`.
    CancelLane {
        request_id: String,
        lane_id: String,
        reason: String,
    },
    /// Retry a failed or cancelled lane; answered via `lanes::complete_control`.
    RetryLane {
        request_id: String,
        lane_id: String,
    },
    /// Internal wrapper carrying who sent an input and through which surface.
    #[serde(skip)]
    Sourced {
        input: Box<LoopInput>,
        by: String,
        via: String,
        human_direction: Option<String>,
        request_id: Option<String>,
        receipt: Option<crate::admission::Receipt>,
    },
}

const RULE_VIA: &str = "rule";

impl HarnessEvent {
    /// Whether this settles the `request` (approval or question) shown before
    /// it. A call an allow-rule covers can run while another waits, and its
    /// decision answers nothing that was asked.
    pub(crate) fn settles(&self, request: &str) -> bool {
        matches!(self, HarnessEvent::Decision { request: r, via, .. } if r == request && via != RULE_VIA)
    }
}

/// Index of the approval request still waiting for an answer in `events`.
pub(crate) fn pending_approval_index(events: &[HarnessEvent]) -> Option<usize> {
    let at = events
        .iter()
        .rposition(|e| matches!(e, HarnessEvent::ApprovalRequest { .. }))?;
    (!events[at + 1..].iter().any(|e| e.settles("approval"))).then_some(at)
}

/// Who resolved an approval or question, and from which surface.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionSource {
    pub by: String,
    pub via: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) human_direction: Option<String>,
    /// The approval this decision was made for; `None` answers whichever is waiting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) request_id: Option<String>,
    /// The client's claim on this input, settled once the input is saved.
    #[serde(skip)]
    pub(crate) receipt: Option<crate::admission::Receipt>,
}

impl LoopInput {
    pub fn with_source(self, by: impl Into<String>, via: impl Into<String>) -> Self {
        match self {
            LoopInput::Sourced { .. } => self,
            other => LoopInput::Sourced {
                input: Box::new(other),
                by: by.into(),
                via: via.into(),
                human_direction: None,
                request_id: None,
                receipt: None,
            },
        }
    }

    /// Pasted `<items>` blocks as literal words, so they cannot pass for the message's own.
    pub(crate) fn with_item_blocks_quoted(mut self) -> Self {
        let mut input = &mut self;
        while let LoopInput::Sourced { input: inner, .. } = input {
            input = inner;
        }
        let text = match input {
            LoopInput::UserMessage(text)
            | LoopInput::Answer(text)
            | LoopInput::Notice(HarnessEvent::UserInput { text } | HarnessEvent::Steer { text }) => {
                text
            }
            LoopInput::Queue(item) => &mut item.text,
            _ => return self,
        };
        if text.contains("<items ") {
            *text = crate::items::quote_item_blocks(text);
        }
        self
    }

    pub(crate) fn with_receipt(self, receipt: crate::admission::Receipt) -> Self {
        let (input, source) = self.unwrap_source();
        input.with_decision_source(DecisionSource {
            receipt: Some(receipt),
            ..source.unwrap_or_default()
        })
    }

    pub(crate) fn with_request_id(self, id: Option<String>) -> Self {
        let (input, source) = self.unwrap_source();
        match source {
            Some(source) => input.with_decision_source(DecisionSource {
                request_id: id,
                ..source
            }),
            None => input,
        }
    }

    /// Only call at a verified human ingress, with the original text rather than its envelope.
    pub(crate) fn with_human_direction(self, via: impl Into<String>, text: String) -> Self {
        self.with_decision_source(DecisionSource {
            by: "human".into(),
            via: via.into(),
            human_direction: Some(text),
            request_id: None,
            receipt: None,
        })
    }

    /// Attributing text for a later summary must not turn its containing
    /// envelope or batch into a human answer or approval.
    pub(crate) fn with_compaction_direction(self, text: String) -> Self {
        self.with_decision_source(DecisionSource {
            by: String::new(),
            via: String::new(),
            human_direction: Some(text),
            request_id: None,
            receipt: None,
        })
    }

    pub(crate) fn with_decision_source(self, source: DecisionSource) -> Self {
        match self {
            LoopInput::Sourced { .. } => self,
            other => LoopInput::Sourced {
                input: Box::new(other),
                by: source.by,
                via: source.via,
                human_direction: source.human_direction,
                request_id: source.request_id,
                receipt: source.receipt,
            },
        }
    }

    pub fn unwrap_source(self) -> (LoopInput, Option<DecisionSource>) {
        match self {
            LoopInput::Sourced {
                input,
                by,
                via,
                human_direction,
                request_id,
                receipt,
            } => {
                let (inner, nested) = input.unwrap_source();
                (
                    inner,
                    nested.or(Some(DecisionSource {
                        by,
                        via,
                        human_direction,
                        request_id,
                        receipt,
                    })),
                )
            }
            other => (other, None),
        }
    }

    pub fn inner(&self) -> &LoopInput {
        match self {
            LoopInput::Sourced { input, .. } => input.inner(),
            other => other,
        }
    }
}

/// What the daemon asks the session to delegate.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LaneSpawn {
    pub title: String,
    pub brief: String,
    pub read_only: bool,
    pub agent: Option<String>,
    pub profile: Option<String>,
    #[serde(default)]
    pub paths: Vec<String>,
}

// --- Runtime corrections ---

#[derive(Debug, Clone, Copy)]
enum RuntimeCorrectionKind {
    LlmRequestFailed,
}

impl RuntimeCorrectionKind {
    fn step(self) -> &'static str {
        match self {
            Self::LlmRequestFailed => "llm_request_failed",
        }
    }

    fn reasoning(self) -> &'static str {
        match self {
            Self::LlmRequestFailed => {
                "The previous model request failed repeatedly before a valid response was produced. \
                 Retry the same turn with the existing context; if it keeps failing, simplify the \
                 next step."
            }
        }
    }
}

enum RecoveryAction {
    Retry,
    GiveUp,
}

// --- Per-turn driver bookkeeping ---

#[derive(Default)]
struct LoopVars {
    /// Signals raised this turn, delivered in the next turn's reminder.
    pending_signals: Vec<RuntimeSignal>,
    /// Signature of the previous turn's tool calls, for loop detection.
    last_tool_signature: Option<String>,
    /// How many turns the same tool-call signature has repeated.
    repeated_tool_count: usize,
    /// Recent tool-call signatures (windowed), to catch a repeated call even when
    /// other calls are interleaved between the repeats.
    recent_tool_signatures: std::collections::VecDeque<String>,
    /// Consecutive shell-discipline nudges, for escalation.
    shell_nudge_count: usize,
    /// Consecutive plan-only turns (plan updates with no real work).
    consecutive_plan_count: usize,
    /// Tool-call turns since the plan was last updated.
    turns_since_plan: u64,
    /// Files read this request: content fingerprint and how many times it was
    /// read unchanged, to catch re-reading the same file.
    file_reads: std::collections::HashMap<std::path::PathBuf, (u64, usize)>,
    /// Consecutive tool-call turns without any text from the model.
    silent_turns: usize,
    /// Whole-file rewrites (`create` with `overwrite`) per path this request.
    rewrites: std::collections::HashMap<String, usize>,
    /// Successful file-change calls since the last command that wasn't a read.
    edits_since_check: usize,
    /// Consecutive tool-call turns that did no real work (plan-only / unknown tools).
    unproductive_turns: usize,
    /// Consecutive turns in which EVERY executed tool call failed — the approach
    /// isn't working; escalates to a re-think-or-ask-for-help nudge.
    consecutive_failed_turns: usize,
    /// What the model was last told about each section of volatile state, so a
    /// reminder carries only what changed.
    reminded: std::collections::HashMap<&'static str, String>,
    /// `HarnessState::compactions` when `reminded` was last valid; compaction
    /// drops the old reminders from history, so everything is told again.
    reminded_compactions: u64,
    /// Tool mode active on the previous step, to emit a switch notice when it changes.
    last_tool_mode: Option<crate::config::ToolMode>,
    /// Output fingerprint of each bash command run during this request, so an
    /// identical rerun returns a short notice instead of the same output again.
    bash_outputs: std::collections::HashMap<String, u64>,
    /// Empty completions (no reply at all) re-prompted
    /// this response cycle. Capped so we ask for an answer without looping forever.
    /// Reset on a new user message.
    empty_reply_reprompts: usize,
    /// Turns spent on the CURRENT request (a soft budget surfaced each turn so the
    /// agent converges instead of sprawling). Reset on a new user request.
    turns_this_request: u64,
    /// Whether the context-capacity split nudge has been emitted this request.
    capacity_nudged: bool,
    /// Consecutive failed edits on the same file.
    consecutive_failed_edits: usize,
    /// Path of the file whose edit recently failed.
    last_failed_edit_path: Option<String>,
    /// Workspace snapshot for the current request, still being taken off the
    /// runtime. Finished before any tool runs so a rewind restores the files
    /// exactly as they were when the request arrived.
    pending_checkpoint: Option<PendingCheckpoint>,
    /// A user request began a turn that has not yet reported its changes.
    turn_open: bool,
    /// Snapshot id the open turn started from, once known.
    turn_start: Option<String>,
}

struct PendingCheckpoint {
    snapshot: futures_util::future::BoxFuture<
        'static,
        Result<Result<String, String>, tokio::task::JoinError>,
    >,
    /// The snapshot's result once awaited, so it can be awaited only once.
    resolved: Option<Result<String, String>>,
    label: String,
    created_at: String,
    event_index: usize,
    message_index: usize,
    compactions: u64,
}

/// What a single model step resolved to.
enum StepResult {
    Continue,
    TurnEnded {
        kind: TurnEndKind,
        final_text: Option<String>,
        closing: Option<Value>,
    },
    /// The model request failed. `retryable` is false for fatal errors
    /// (auth/permission/not-found/bad-request) so the loop gives up at once
    /// instead of re-running the whole step and flooding the transcript.
    ModelError {
        message: String,
        retryable: bool,
        class: crate::routing::ErrorClass,
    },
}

#[derive(Debug, Clone, Copy)]
enum TurnEndKind {
    Complete,
    Ask,
}

/// Outcome of dispatching one meta tool.
enum MetaControl {
    Continue,
    EndTurn {
        kind: TurnEndKind,
        final_text: Option<String>,
    },
}

pub(crate) mod parking;
pub struct CodingHarness {
    pub(crate) parking: parking::Parking,
    pub(super) config: HarnessConfig,
    pub(super) tools: ToolRegistry,
    pub(super) context: ToolContext,
    /// Ordinals already durable, so a persist can append the tail instead of
    /// rewriting the transcript.
    pub(super) written_messages: std::sync::atomic::AtomicUsize,
    pub(super) written_events: std::sync::atomic::AtomicUsize,
    presence: std::sync::Mutex<presence::Presence>,
    /// Client messages now in the state, whose claims the next save settles.
    received: std::sync::Mutex<Vec<crate::admission::Receipt>>,
}

pub mod allow_rules;
mod cli_agent;
pub(crate) use cli_agent::{claude_binary, claude_supported_models, cli_reply_wait};
mod compactor;
pub(crate) mod desk_cap;
mod dispatch;
mod events;
mod guards;
mod lean;
mod live_context;
mod memory_reflection;
mod meta_tools;
mod persistence;
pub mod presence;
pub(crate) use events::record_lane_cancellation;
pub(crate) use persistence::ensure_snippet_gitignored;
pub(crate) mod prompts;
mod runner;
pub mod state;
mod step;
mod transcript;

pub use cli_agent::{CliAgentModel, claude_rate_limits, cli_agent_status, fork_cli_conversations};
use guards::*;
use live_context::*;
use prompts::*;
pub use state::*;
use transcript::*;

pub(crate) use transcript::{notice_text, summary_envelope, tool_result_envelope};

#[cfg(test)]
mod tests;

pub(crate) fn is_held_envelope(text: &str) -> bool {
    if is_daemon_envelope(text) {
        return true;
    }
    let first = text.lines().next().unwrap_or("");
    if !first.starts_with("<ambient_turn") {
        return false;
    }
    let matched = first
        .split("matched=\"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(0.0);
    matched < 0.7
}

pub(crate) fn is_daemon_envelope(text: &str) -> bool {
    let first = text.lines().next().unwrap_or("").trim();
    if first.starts_with("<ambient_resume>")
        || first.starts_with("<ambient_context_alert")
        || first.starts_with("<ambient_check_in")
    {
        return true;
    }
    crate::envelope::kind(first).is_some_and(|tag| !matches!(tag, "ambient_turn" | "items"))
}
