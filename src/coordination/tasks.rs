use rusqlite::{OptionalExtension, params};

use super::leases::MINT_LEASE_TOKEN;
use super::{Store, StoreError};

/// An upsert that keeps an already-held lease keeps its token.
const HELD: &str = "(task_agents.status = 'active' AND task_agents.removed_at IS NULL
     AND task_agents.lease_token IS NOT NULL)";

/// Lifecycle of a task on the board.
///
/// This is the ONE task vocabulary. It used to be two — the board spoke
/// `todo/in_progress/blocked/done/cancelled` while a parallel JSON store spoke
/// `pending/…/failed` — so a task's state depended on which store you asked.
/// The union is what a task actually goes through: `Todo` is filed-but-unstarted
/// (the dispatcher's queue), and `Failed` is how a worker reports a hard stop,
/// which the board previously had no way to express.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Todo,
    InProgress,
    Blocked,
    /// Reported done, waiting on a reviewer's verdict.
    InReview,
    Done,
    Failed,
    Cancelled,
}

impl TaskStatus {
    /// Terminal states are finished: nothing dispatches them and nothing
    /// reopens them implicitly. `Blocked` is NOT terminal — it is waiting.
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Done | Self::Failed | Self::Cancelled)
    }

    /// Whether a blocker in this state lets its dependants start. A cancelled
    /// blocker is gone, so waiting on it is pointless; a failed one may be retried.
    pub fn releases_dependants(&self) -> bool {
        matches!(self, Self::Done | Self::Cancelled)
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Todo => "todo",
            Self::InProgress => "in_progress",
            Self::Blocked => "blocked",
            Self::InReview => "in_review",
            Self::Done => "done",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

impl std::fmt::Display for TaskStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// How two tasks relate. `Blocks` is an ordering constraint the scheduler must
/// respect; `RelatesTo` is context a reader should see. Kept as one table with a
/// discriminator so the board can draw both without inferring intent from which
/// table a row happens to live in.
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskLinkKind {
    Blocks,
    RelatesTo,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct Task {
    pub id: String,
    pub title: String,
    pub description: String,
    #[serde(default)]
    pub plan: String,
    pub status: TaskStatus,
    /// Higher sorts first within a status column. 0 is the default.
    pub priority: i64,
    pub created_by_kind: String,
    pub created_by_id: String,
    pub created_at: String,
    pub updated_at: String,
    pub completed_at: Option<String>,
    /// The board thread that IS this task's message room.
    pub thread_id: String,
    // ---- dispatch state (folded in from the retired JSON store) ----
    /// The durable session this task is routed to. Empty until dispatched.
    pub session_id: String,
    /// Structured briefing for the successor, when the task was handed off.
    pub handoff: Option<TaskHandoff>,
    /// How the envelope should be delivered to the target session.
    pub handoff_mode: HandoffMode,
    /// The session allowed to report this task's outcome. Set at dispatch time,
    /// so `report_mission_task` is only honoured for the bound caller.
    pub reporting_session: Option<String>,
    /// Consecutive failed dispatch attempts; reset on successful delivery. At
    /// the ceiling the task parks as Blocked instead of spinning the loop.
    pub dispatch_failures: u32,
    /// Terminal outcome, when a worker reported one.
    pub result: Option<TaskResult>,
    /// Pending / undelivered notification markers for Lead.
    pub notifications: Vec<NotificationMarker>,
    /// Workspace paths this task writes to. Held only while `InProgress`, so a
    /// blocked or retried task keeps its claim without locking anyone out.
    pub owned_paths: Vec<std::path::PathBuf>,
    /// Inference profile the target session should run on, when the dispatcher
    /// named one. A model is bound when a session's loop starts, so this is
    /// applied at dispatch — restarting a running session, not waiting for one.
    /// `None` leaves the session on whatever it already has.
    pub profile: Option<String>,
    /// The working plan the session doing the task keeps with `update_plan`,
    /// mirrored here so the board shows how far along it is.
    #[serde(default)]
    pub work_plan: Vec<WorkStep>,
    /// The task filed to replace this one when it was cancelled and refiled.
    #[serde(default)]
    pub superseded_by: Option<String>,
    /// When the task last moved: a plan change, a room post, a ledger update or
    /// tool activity in its session. The stall check reads this, not `updated_at`.
    #[serde(default)]
    pub last_progress_at: Option<String>,
    /// How long the work should take, in minutes; the stall threshold scales with it.
    #[serde(default)]
    pub expected_minutes: Option<u32>,
    /// Why a `Blocked` task is blocked; cleared whenever it leaves `Blocked`.
    #[serde(default)]
    pub blocked_reason: Option<BlockedReason>,
    /// The progress stamp of the quiet spell a stall notice was raised for.
    #[serde(default)]
    pub stalled_spell: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BlockedReason {
    WorkerReport,
    SessionFailed {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        class: Option<String>,
    },
    Limit {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        resets_at: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        profile: Option<String>,
    },
    DispatchFailed,
    Dependency,
    Paths,
    Paused,
    Manual,
}

#[derive(Clone, Copy, PartialEq)]
enum TransitionGrant<'a> {
    Normal,
    Cancel {
        worker: Option<&'a str>,
        sender: &'a str,
        body: &'a str,
        superseded_by: Option<&'a str>,
    },
    ReopenCancelled,
    Report {
        session: Option<&'a str>,
        revision: Option<u64>,
        done: bool,
    },
    Hold {
        session: Option<&'a str>,
        revision: Option<u64>,
        report: &'a super::PendingReport,
        supersede: bool,
        start_clock: bool,
    },
    Verdict {
        human: bool,
        revision: Option<u64>,
    },
    Changes {
        human: bool,
        inspected: &'a super::TaskState,
        findings: &'a [String],
    },
}

impl TransitionGrant<'_> {
    fn prepare_report(
        self,
        tx: &rusqlite::Connection,
        task: &Task,
        now: &str,
    ) -> Result<bool, StoreError> {
        let id = task.id.as_str();
        let from = &task.status;
        // The session may have lost its assignment or its desk may have
        // edited the scope since tool invocation. Check both under the
        // same writer transaction as the report (also when re-reporting).
        if let TransitionGrant::Report {
            session, revision, ..
        }
        | TransitionGrant::Hold {
            session, revision, ..
        } = self
        {
            let mut state = super::task_state::read_state(tx, id)?
                .unwrap_or_else(|| super::TaskState::seeded(task));
            if state.checklist.revision != 0 {
                let Some(session) = session else {
                    return Err(StoreError::InvalidInput(
                        "A lane cannot report its parent session's checklist.".into(),
                    ));
                };
                if !super::checklist::responsible_session_on(tx, id)?.is_some_and(|assigned| {
                    assigned == crate::conversations::canonical_session_id(session)
                }) {
                    return Err(StoreError::InvalidInput(
                        "Only the currently assigned work session can report this checklist."
                            .into(),
                    ));
                }
                if matches!(self, TransitionGrant::Report { .. }) && from == &TaskStatus::InReview {
                    return Err(StoreError::ChecklistConflict(
                        "This checklist report is already with its verifier. Ask the verifier to send it back before changing the outcome.".into(),
                    ));
                }
                if matches!(
                    self,
                    TransitionGrant::Report { done: true, .. } | TransitionGrant::Hold { .. }
                ) {
                    state.checklist.check_completion(revision)?;
                }
            }
            if let TransitionGrant::Hold {
                report,
                supersede,
                start_clock,
                ..
            } = self
            {
                if from.is_terminal() || (from == &TaskStatus::InReview) != supersede {
                    return Err(StoreError::InvalidInput(
                        "Task changed before review; reread the task and report again.".into(),
                    ));
                }
                if supersede && !state.checklist.untouched() {
                    if state.pending_report.as_ref() == Some(report)
                        && state.held_checklist_revision == revision
                    {
                        return Ok(false); // Idempotent retry: don't change the review clock or notify twice.
                    }
                    return Err(StoreError::ChecklistConflict(
                        "This checklist report is already with its verifier. Ask the verifier to send it back before replacing evidence.".into(),
                    ));
                }
                state.pending_report = Some(report.clone());
                state.held_checklist_revision =
                    (state.checklist.revision != 0).then_some(state.checklist.revision);
                if supersede {
                    state.review_rounds += 1;
                }
                state.review_started_at = if start_clock {
                    now.to_owned()
                } else {
                    String::new()
                };
                state.review_escalated = false;
                state.review_nudges = 0;
                state.review_findings.clear();
                state.updated_at = now.to_owned();
                super::task_state::write_state(tx, &state)?;
            }
        }
        if let TransitionGrant::Changes {
            human,
            inspected,
            findings,
        } = self
        {
            let mut state = super::task_state::read_state(tx, id)?
                .unwrap_or_else(|| super::TaskState::seeded(task));
            if !human && state.requires_human_verdict() {
                return Err(StoreError::HumanReviewRequired(id.to_owned()));
            }
            if state.checklist.revision != 0 {
                if from != &TaskStatus::InReview
                    || state.pending_report.is_none()
                    || state.pending_report != inspected.pending_report
                    || state.held_checklist_revision != inspected.held_checklist_revision
                {
                    return Err(StoreError::InvalidInput(
                        "The report changed. Read the current report before reviewing.".into(),
                    ));
                }
                state
                    .checklist
                    .check_completion(inspected.held_checklist_revision)?;
            }
            state.review_rounds += 1;
            state.review_findings = findings.to_vec();
            state.pending_report = None;
            state.held_checklist_revision = None;
            state.review_started_at.clear();
            state.review_nudges = 0;
            state.updated_at = now.to_owned();
            super::task_state::write_state(tx, &state)?;
        }
        Ok(true)
    }

    fn guard_status(
        self,
        tx: &rusqlite::Connection,
        from: TaskStatus,
        task: &Task,
        now: &str,
    ) -> Result<(), StoreError> {
        let id = task.id.as_str();
        if from != TaskStatus::InReview
            && task.status == TaskStatus::InReview
            && !matches!(self, TransitionGrant::Hold { .. })
            && super::task_state::read_state(tx, id)?.is_some_and(|s| s.checklist.revision != 0)
        {
            return Err(StoreError::InvalidInput(
                "Submit the assigned session’s checklist report before review.".into(),
            ));
        }
        // An old review card must never approve a replacement after changes
        // are requested or completed work reopens, even if item text is unchanged.
        if (from == TaskStatus::InReview && task.status != from && task.status != TaskStatus::Done
            || from == TaskStatus::Done && !task.status.is_terminal())
            && let Some(mut state) = super::task_state::read_state(tx, id)?
            && !state.checklist.untouched()
        {
            state.checklist.revision += 1;
            state.pending_report = None;
            state.held_checklist_revision = None;
            state.updated_at = now.to_owned();
            super::task_state::write_state(tx, &state)?;
        }
        // Check the persisted gate in the same transaction as the status write:
        // neither a stale report nor an alternative board/status tool can complete it.
        if from != TaskStatus::Done && task.status == TaskStatus::Done {
            let state = super::task_state::read_state(tx, id)?;
            if let Some(mut state) = state {
                let human = matches!(self, TransitionGrant::Verdict { human: true, .. });
                if !human && state.requires_human_verdict() {
                    return Err(StoreError::HumanReviewRequired(id.to_owned()));
                }
                if let TransitionGrant::Verdict { revision, .. } = self {
                    let same_report = state
                        .pending_report
                        .as_ref()
                        .zip(task.result.as_ref())
                        .is_some_and(|(pending, result)| {
                            pending.summary == result.summary
                                && pending
                                    .artifacts
                                    .iter()
                                    .map(std::path::Path::new)
                                    .eq(result.artifacts.iter().map(|p| p.as_path()))
                        });
                    if !same_report
                        || state.held_checklist_revision != revision
                        || state.checklist.revision != 0 && from != TaskStatus::InReview
                    {
                        return Err(StoreError::InvalidInput(
                            "The report changed. Read the current report before reviewing.".into(),
                        ));
                    }
                    state.checklist.check_completion(revision)?;
                    state.pending_report = None;
                    state.held_checklist_revision = None;
                    state.review_findings.clear();
                    state.updated_at = now.to_owned();
                    super::task_state::write_state(tx, &state)?;
                } else if !matches!(self, TransitionGrant::Report { done: true, .. }) {
                    state.checklist.check_completion(None)?;
                }
            } else if matches!(self, TransitionGrant::Verdict { .. }) {
                return Err(StoreError::InvalidInput(
                    "There is no current report to review.".into(),
                ));
            }
        }
        Ok(())
    }
}

/// One allowed status move: from any of `from`, to `to`, by `actor`.
pub struct TaskMove<'a> {
    pub from: &'a [TaskStatus],
    pub to: TaskStatus,
    pub actor: &'a str,
    pub reason: Option<BlockedReason>,
}

impl<'a> TaskMove<'a> {
    pub fn new(from: &'a [TaskStatus], to: TaskStatus, actor: &'a str) -> Self {
        Self {
            from,
            to,
            actor,
            reason: None,
        }
    }

    pub fn because(mut self, reason: BlockedReason) -> Self {
        self.reason = Some(reason);
        self
    }
}

pub const ALL_STATUSES: &[TaskStatus] = &[
    TaskStatus::Todo,
    TaskStatus::InProgress,
    TaskStatus::Blocked,
    TaskStatus::InReview,
    TaskStatus::Done,
    TaskStatus::Failed,
    TaskStatus::Cancelled,
];

pub const OPEN_STATUSES: &[TaskStatus] = &[
    TaskStatus::Todo,
    TaskStatus::InProgress,
    TaskStatus::Blocked,
    TaskStatus::InReview,
];

/// One step of a task's working plan.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct WorkStep {
    pub step: String,
    pub status: String,
}

/// Structured handoff information passed into a task.
///
/// The briefing a task carries into the session that will do it. This is the
/// dispatched task carries.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct TaskHandoff {
    pub description: String,
    pub paths: Vec<std::path::PathBuf>,
    pub context: std::collections::BTreeMap<String, String>,
}

/// How a dispatched task should be delivered to its target session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoffMode {
    /// The target session already holds the relevant context.
    #[default]
    Resume,
    /// The target lacks context; the handoff description is the full briefing.
    Fresh,
}

impl HandoffMode {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "resume" => Some(Self::Resume),
            "fresh" => Some(Self::Fresh),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Resume => "resume",
            Self::Fresh => "fresh",
        }
    }
}

/// Terminal outcome reported by the worker that ran the task.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct TaskResult {
    pub summary: String,
    pub artifacts: Vec<std::path::PathBuf>,
    pub authoritative: bool,
}

/// A notification marker attached to a task, for Lead to read.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct NotificationMarker {
    pub target: String,
    pub kind: String,
    pub message: String,
    pub delivered: bool,
    /// Set once the outcome was mirrored to the task's origin chat, so the
    /// result card posts exactly once per marker.
    #[serde(default)]
    pub origin_reported: bool,
}

/// Marker for a task-room blocker told to the task's owner.
pub const BLOCKER: &str = "blocker";
/// Marker for a blocker handed to Lead because its owner could not act or did not.
pub const BLOCKER_ESCALATED: &str = "blocker_escalated";

/// A room blocker and a blocked report with the same words this close together
/// are one blocker.
const SAME_BLOCKER_SECS: i64 = 120;

/// Why a task's owner cannot act on a blocker now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerUnable {
    /// Its desk takes no messages, so only Lead is told.
    Away(&'static str),
    /// Its desk gets the blocker when its usage limit resets.
    Limited,
}

/// The board message a blocker marker carries.
pub fn blocker_event_id(message: &str) -> Option<&str> {
    message
        .strip_prefix("[msg:")?
        .split_once(']')
        .map(|(id, _)| id)
}

/// Why an open task is where it is, derived for the board so a reader does not
/// have to piece it together from notifications.
#[derive(Debug, Clone, Default, serde::Serialize, PartialEq, Eq)]
pub struct TaskSubStatus {
    /// `working`, `in_review`, `queued`, `offered`, `offer_stuck`, `awaiting_paths`,
    /// `awaiting_dependency(<id>)`, `awaiting_agent`, `stalled`, `dispatch_failed`
    /// or `blocked`; `None` once the task is finished.
    pub status_reason: Option<String>,
    /// Blockers that have not released this task yet.
    pub waiting_on: Vec<String>,
    /// The step the worker's plan is on.
    pub current_step: Option<String>,
    /// Minutes without progress, while the task is stalled.
    pub stalled_minutes: Option<i64>,
    /// Who holds the session lease, with the fencing token.
    pub lease: Option<super::leases::Lease>,
    /// The latest handover: `{id, from, to, state: pending|acked, ...}`.
    pub handover: Option<serde_json::Value>,
}

pub const STALL_FLOOR_MINUTES: i64 = 20;
/// A worker waiting on a question is escalated sooner than a silent one.
pub const WAITING_ESCALATE_MINUTES: i64 = 10;

fn now_stamp() -> String {
    chrono::Utc::now().to_rfc3339()
}

/// The timestamp the stall clock runs from.
pub const BLOCKED_SURFACE_HOURS: i64 = 12;

pub fn progress_stamp(task: &Task) -> &str {
    task.last_progress_at.as_deref().unwrap_or(&task.updated_at)
}

pub fn stall_threshold_minutes(task: &Task) -> i64 {
    STALL_FLOOR_MINUTES.max(2 * i64::from(task.expected_minutes.unwrap_or(0)))
}

fn minutes_since(stamp: &str, now: chrono::DateTime<chrono::Utc>) -> i64 {
    chrono::DateTime::parse_from_rfc3339(stamp)
        .map(|t| (now - t.with_timezone(&chrono::Utc)).num_minutes())
        .unwrap_or(0)
}

/// How long an in-progress task has gone without progress, once that passes
/// the threshold (`waiting` lowers it for a worker paused on a question).
pub fn stalled_minutes(
    task: &Task,
    now: chrono::DateTime<chrono::Utc>,
    waiting: bool,
) -> Option<i64> {
    if task.status != TaskStatus::InProgress {
        return None;
    }
    let limit = if waiting {
        WAITING_ESCALATE_MINUTES
    } else {
        stall_threshold_minutes(task)
    };
    let age = minutes_since(progress_stamp(task), now);
    (age >= limit).then_some(age)
}

/// Whether a stall notice was already raised for the current quiet spell. New
/// progress moves the stamp, which retires it without clearing anything.
pub fn stall_marker_for_current_spell(task: &Task) -> bool {
    let stamp = progress_stamp(task);
    task.stalled_spell.as_deref() == Some(stamp)
        || task
            .notifications
            .iter()
            .any(|n| n.kind == "stalled" && n.message.contains(stamp))
}

/// Pure, so the rules are testable. `path_owners` are other in-progress tasks
/// holding this one's paths.
pub fn board_reason(
    task: &Task,
    roster: &[TaskAgent],
    waiting_on: &[String],
    path_owners: &[String],
) -> Option<String> {
    if task.status.is_terminal() {
        return None;
    }
    if let Some(first) = waiting_on.first() {
        return Some(format!("awaiting_dependency({first})"));
    }
    let noted = |kind: &str| task.notifications.iter().any(|n| n.kind == kind);
    let current: Vec<&TaskAgent> = roster.iter().filter(|m| m.removed_at.is_none()).collect();
    let reason = match task.status {
        TaskStatus::InReview => "in_review",
        TaskStatus::InProgress
            if stall_marker_for_current_spell(task)
                || stalled_minutes(task, chrono::Utc::now(), false).is_some() =>
        {
            "stalled"
        }
        TaskStatus::InProgress => "working",
        TaskStatus::Blocked
            if task.dispatch_failures > 0
                || task.blocked_reason == Some(BlockedReason::DispatchFailed) =>
        {
            "dispatch_failed"
        }
        TaskStatus::Blocked => "blocked",
        _ if !path_owners.is_empty() => "awaiting_paths",
        _ if task
            .notifications
            .iter()
            .any(|n| n.message.contains("is not taking work")) =>
        {
            "awaiting_agent"
        }
        _ if current.iter().any(|m| m.status == "active") => "queued",
        _ if noted("offer_stuck") || noted("offer_unclaimed") => "offer_stuck",
        _ if current.iter().any(|m| m.status == "offered") => "offered",
        _ => "queued",
    };
    Some(reason.to_string())
}

/// `(done, total)` steps in a task's mirrored working plan.
pub fn plan_counts(task: &Task) -> (usize, usize) {
    let done = task.work_plan.iter().filter(|s| s.status == "done").count();
    (done, task.work_plan.len())
}

/// The first unfinished step of a worker's plan.
pub fn current_step(task: &Task) -> Option<String> {
    task.work_plan
        .iter()
        .find(|s| s.status == "in_progress")
        .or_else(|| {
            task.work_plan
                .iter()
                .find(|s| s.status != "done" && s.status != "completed")
        })
        .map(|s| s.step.clone())
}

pub fn offer_marker(agent_id: &str) -> String {
    format!("offer:{agent_id}")
}

/// Create a task's initial dispatch state in one value, so a caller cannot
/// forget `handoff_mode` and leave delivery semantics unset.
impl Task {
    /// Who receives notifications for this task: the agent desk that created it,
    /// or Lead when Lead or a human created it.
    pub fn notification_target(&self) -> String {
        let id = self.created_by_id.trim();
        if self.created_by_kind == "agent" && !id.is_empty() {
            id.to_string()
        } else {
            "lead".to_string()
        }
    }

    /// Hand one blocker to Lead, once however often it is retried.
    fn escalate_blocker(&mut self, event_id: &str, why: &str, body: &str) -> bool {
        if self.blocker_escalated(event_id) {
            return false;
        }
        let owner = self.notification_target();
        self.notifications.push(NotificationMarker {
            target: crate::lead::SESSION_ID.into(),
            kind: BLOCKER_ESCALATED.into(),
            message: format!(
                "[msg:{event_id}] You have this blocker only because its owner, {owner}, {why}. The task is still {owner}'s.\n{body}"
            ),
            delivered: false,
            origin_reported: false,
        });
        true
    }

    pub(crate) fn blocker_escalated(&self, event_id: &str) -> bool {
        self.notifications
            .iter()
            .any(|n| n.kind == BLOCKER_ESCALATED && blocker_event_id(&n.message) == Some(event_id))
    }

    /// Queue a notice for the task's owner unless the same one is already on the
    /// task, so a condition that persists across ticks is reported once.
    pub fn notify_once(&mut self, kind: &str, message: &str) {
        if self
            .notifications
            .iter()
            .any(|n| n.kind == kind && n.message == message)
        {
            return;
        }
        let target = self.notification_target();
        self.notifications.push(NotificationMarker {
            target,
            kind: kind.into(),
            message: message.into(),
            delivered: false,
            origin_reported: false,
        });
    }

    /// The message room for a task, derived from its id so the two can never
    /// drift. Every participant on the task — agents and the human — reads and
    /// posts to exactly this thread.
    pub fn thread_for(id: &str) -> String {
        format!("task:{id}")
    }

    /// The live work session bound to this open task, when there is one to
    /// interrupt or notify. Lead itself is never treated as a lane-holding worker.
    pub fn bound_worker_session(&self) -> Option<String> {
        if self.status.is_terminal() {
            return None;
        }
        let session = self.reporting_session.clone().or_else(|| {
            (self.status == TaskStatus::InProgress && !self.session_id.is_empty())
                .then(|| self.session_id.clone())
        })?;
        (!crate::lead::is_session_id(&session)).then_some(session)
    }

    /// A task as the human files it: unstarted and owned by nobody yet, but
    /// already pointed at the session that should do the work.
    ///
    /// The target session is REQUIRED. A task with no session can never be
    /// dispatched — the loop claims it, finds no destination, and parks it as
    /// Blocked after the failure ceiling — so accepting one would file dead
    /// weight instead of work. Constructed here rather than at each call site so
    /// a new field's default is decided once, next to the type it belongs to.
    pub fn filed_by_human(
        id: String,
        title: String,
        description: String,
        session_id: String,
        priority: i64,
        now: String,
    ) -> Self {
        Self {
            thread_id: Self::thread_for(&id),
            id,
            title,
            description,
            plan: String::new(),
            work_plan: Vec::new(),
            status: TaskStatus::Todo,
            priority,
            created_by_kind: "human".into(),
            created_by_id: "local".into(),
            created_at: now.clone(),
            updated_at: now,
            completed_at: None,
            session_id,
            handoff: None,
            // A human's description IS the briefing: the target session holds no
            // prior context about work someone just thought of, so the envelope
            // must be self-contained.
            handoff_mode: HandoffMode::Fresh,
            reporting_session: None,
            dispatch_failures: 0,
            result: None,
            notifications: Vec::new(),
            owned_paths: Vec::new(),
            profile: None,
            superseded_by: None,
            last_progress_at: None,
            expected_minutes: None,
            blocked_reason: None,
            stalled_spell: None,
        }
    }

    /// A task routed to a session by Lead or an agent tool. Unlike a
    /// human filing, this carries the target session, owned paths, and delivery
    /// semantics from the moment it exists.
    #[allow(clippy::too_many_arguments)]
    pub fn dispatched_to(
        id: String,
        session_id: String,
        title: String,
        description: String,
        owned_paths: Vec<std::path::PathBuf>,
        handoff_mode: HandoffMode,
        created_by_kind: &str,
        created_by_id: &str,
        now: String,
    ) -> Self {
        Self {
            thread_id: Self::thread_for(&id),
            id,
            title,
            description,
            plan: String::new(),
            work_plan: Vec::new(),
            status: TaskStatus::Todo,
            priority: 0,
            created_by_kind: created_by_kind.to_string(),
            created_by_id: created_by_id.to_string(),
            created_at: now.clone(),
            updated_at: now,
            completed_at: None,
            session_id,
            handoff: None,
            handoff_mode,
            reporting_session: None,
            dispatch_failures: 0,
            result: None,
            notifications: Vec::new(),
            owned_paths,
            profile: None,
            superseded_by: None,
            last_progress_at: None,
            expected_minutes: None,
            blocked_reason: None,
            stalled_spell: None,
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct TaskLink {
    pub from_task_id: String,
    pub to_task_id: String,
    pub kind: TaskLinkKind,
    pub created_at: String,
}

/// One agent's membership on a task. `removed_at` is set instead of deleting the
/// row: the roster changes as Lead learns more about the work, and
/// "who worked on this" has to outlive the assignment.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct TaskAgent {
    pub task_id: String,
    pub agent_id: String,
    #[serde(default)]
    pub work_session_id: Option<String>,
    #[serde(default)]
    pub scope: String,
    #[serde(default = "pending_task_agent_status")]
    pub status: String,
    pub role: String,
    pub added_at: String,
    pub removed_at: Option<String>,
}

fn pending_task_agent_status() -> String {
    "pending".into()
}

/// Optional narrowing for a task page. Applied in SQL, so a filtered page is
/// still filled to `limit` — filtering after paging would return short pages.
#[derive(Debug, Clone, Default)]
pub struct TaskFilter<'a> {
    pub status: Option<TaskStatus>,
    pub agent_id: Option<&'a str>,
}

fn status_text(status: &TaskStatus) -> String {
    serde_json::to_string(status)
        .unwrap()
        .trim_matches('"')
        .to_string()
}

fn link_text(kind: &TaskLinkKind) -> String {
    serde_json::to_string(kind)
        .unwrap()
        .trim_matches('"')
        .to_string()
}

fn parse_status(value: String, column: usize) -> Result<TaskStatus, rusqlite::Error> {
    serde_json::from_str(&format!("\"{value}\"")).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(column, rusqlite::types::Type::Text, Box::new(e))
    })
}

fn parse_link_kind(value: String, column: usize) -> Result<TaskLinkKind, rusqlite::Error> {
    serde_json::from_str(&format!("\"{value}\"")).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(column, rusqlite::types::Type::Text, Box::new(e))
    })
}

/// Decode an optional JSON column. `NULL` is `None`; a malformed payload is a
/// conversion error rather than a silent default, so a corrupted row surfaces
/// instead of reading as "no handoff".
fn decode_optional_json<T: serde::de::DeserializeOwned>(
    raw: Option<String>,
    column: usize,
) -> Result<Option<T>, rusqlite::Error> {
    match raw {
        None => Ok(None),
        // Decode as `Option<T>`, not `T`: a written `None` is the JSON literal
        // `null`, and deserializing that into `T` is an error rather than `None`.
        Some(text) => serde_json::from_str::<Option<T>>(&text).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(
                column,
                rusqlite::types::Type::Text,
                Box::new(e),
            )
        }),
    }
}

/// Decode a NOT NULL JSON column that has a default, so a row written before the
/// column existed still reads as an empty collection.
fn decode_json_vec<T: serde::de::DeserializeOwned>(
    raw: String,
    column: usize,
) -> Result<Vec<T>, rusqlite::Error> {
    serde_json::from_str(&raw).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(column, rusqlite::types::Type::Text, Box::new(e))
    })
}

pub(super) fn task_from_row(row: &rusqlite::Row<'_>) -> Result<Task, rusqlite::Error> {
    Ok(Task {
        id: row.get(0)?,
        title: row.get(1)?,
        description: row.get(2)?,
        status: parse_status(row.get(3)?, 3)?,
        priority: row.get(4)?,
        created_by_kind: row.get(5)?,
        created_by_id: row.get(6)?,
        created_at: row.get(7)?,
        updated_at: row.get(8)?,
        completed_at: row.get(9)?,
        thread_id: row.get(10)?,
        session_id: row.get(11)?,
        handoff: decode_optional_json(row.get(12)?, 12)?,
        handoff_mode: HandoffMode::parse(&row.get::<_, String>(13)?).unwrap_or_default(),
        reporting_session: row.get(14)?,
        dispatch_failures: row.get::<_, i64>(15)? as u32,
        result: decode_optional_json(row.get(16)?, 16)?,
        notifications: decode_json_vec(row.get(17)?, 17)?,
        owned_paths: decode_json_vec(row.get(18)?, 18)?,
        profile: row.get(19)?,
        plan: row.get(20)?,
        work_plan: decode_json_vec(row.get(21)?, 21)?,
        superseded_by: row.get(22)?,
        last_progress_at: row.get(23)?,
        expected_minutes: row.get::<_, Option<i64>>(24)?.map(|m| m.max(0) as u32),
        blocked_reason: row
            .get::<_, Option<String>>(25)?
            .and_then(|raw| serde_json::from_str(&raw).ok()),
        stalled_spell: row.get(26)?,
    })
}

pub(super) fn task_agent_from_row(row: &rusqlite::Row<'_>) -> Result<TaskAgent, rusqlite::Error> {
    Ok(TaskAgent {
        task_id: row.get(0)?,
        agent_id: row.get(1)?,
        work_session_id: row.get(2)?,
        scope: row.get(3)?,
        status: row.get(4)?,
        role: row.get(5)?,
        added_at: row.get(6)?,
        removed_at: row.get(7)?,
    })
}

pub(super) const TASK_COLUMNS: &str = "id, title, description, status, priority, created_by_kind,
     created_by_id, created_at, updated_at, completed_at, thread_id, session_id,
     handoff_json, handoff_mode, reporting_session, dispatch_failures, result_json,
     notifications_json, owned_paths_json, profile, plan, work_plan_json, superseded_by,
     last_progress_at, expected_minutes, blocked_reason, stalled_spell";

/// Persist every mutable column of a task. Takes the connection so it composes
/// into the read-modify-write transaction in `update_task_in` — a separate
/// connection would break the isolation that transaction exists to provide.
///
/// `created_at` and `created_by_*` are deliberately absent: a task's origin is
/// history, not state, and a rewrite must not be able to change it.
fn write_task(conn: &rusqlite::Connection, task: &Task) -> Result<(), rusqlite::Error> {
    conn.execute(
        "UPDATE tasks SET
            title = ?2,
            description = ?3,
            status = ?4,
            priority = ?5,
            updated_at = ?6,
            completed_at = ?7,
            session_id = ?8,
            handoff_json = ?9,
            handoff_mode = ?10,
            reporting_session = ?11,
            dispatch_failures = ?12,
            result_json = ?13,
            notifications_json = ?14,
            owned_paths_json = ?15,
            profile = ?16,
            plan = ?17,
            superseded_by = ?18,
            last_progress_at = ?19,
            expected_minutes = ?20,
            blocked_reason = ?21,
            stalled_spell = ?22
         WHERE id = ?1",
        params![
            task.id,
            task.title,
            task.description,
            status_text(&task.status),
            task.priority,
            task.updated_at,
            task.completed_at,
            task.session_id,
            serde_json::to_string(&task.handoff).unwrap_or_else(|_| "null".into()),
            task.handoff_mode.as_str(),
            task.reporting_session,
            task.dispatch_failures,
            serde_json::to_string(&task.result).unwrap_or_else(|_| "null".into()),
            serde_json::to_string(&task.notifications).unwrap_or_else(|_| "[]".into()),
            serde_json::to_string(&task.owned_paths).unwrap_or_else(|_| "[]".into()),
            task.profile,
            task.plan,
            task.superseded_by,
            task.last_progress_at,
            task.expected_minutes,
            blocked_reason_text(task),
            task.stalled_spell,
        ],
    )?;
    Ok(())
}

fn blocked_reason_text(task: &Task) -> Option<String> {
    task.blocked_reason
        .as_ref()
        .and_then(|r| serde_json::to_string(r).ok())
}

fn limit_resume_key(task_id: &str) -> String {
    format!("limit-resume:{task_id}")
}

fn write_limit_resume_due(conn: &rusqlite::Connection, task: &Task) -> rusqlite::Result<()> {
    if task.session_id.is_empty() {
        return Ok(());
    }
    let Some(BlockedReason::Limit {
        resets_at: Some(reset),
        profile,
    }) = &task.blocked_reason
    else {
        return Ok(());
    };
    let payload = serde_json::json!({
        "profile": profile,
        "resume_attempts": 0,
    });
    conn.execute(
        "INSERT INTO due_rows (key, kind, owner, subject, due_at, payload_json, created_at)
         VALUES (?1, 'limit_resume', ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(key) DO UPDATE SET
           owner=excluded.owner,
           subject=excluded.subject,
           due_at=excluded.due_at,
           done_at=NULL,
           claimed_until=NULL,
           payload_json=excluded.payload_json,
           created_at=excluded.created_at",
        params![
            limit_resume_key(&task.id),
            task.session_id,
            task.id,
            super::due::stamp_for_unix(*reset),
            payload.to_string(),
            task.updated_at,
        ],
    )?;
    Ok(())
}

fn clear_limit_resume_due(conn: &rusqlite::Connection, task_id: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM due_rows WHERE key = ?1",
        [limit_resume_key(task_id)],
    )?;
    Ok(())
}

/// Return the conflicting work, not just a busy bit: the desk may append a
/// related request to its existing task instead. At dispatch, rows left in an
/// older database's queue must be allowed to drain. A dependency-blocked task
/// that has never run is in that queue, not the incumbent worker.
pub(super) fn session_conflict_on(
    conn: &rusqlite::Connection,
    task_id: &str,
    session: &str,
    include_queue: bool,
) -> rusqlite::Result<Option<StoreError>> {
    session_conflict_except_on(conn, task_id, session, include_queue, None)
}

// A never-started, still-unassigned dependency follower reserves its future
// slot against unrelated tasks, not against the one task it must wait for.
fn session_conflict_except_on(
    conn: &rusqlite::Connection,
    task_id: &str,
    session: &str,
    include_queue: bool,
    predecessor: Option<&str>,
) -> rusqlite::Result<Option<StoreError>> {
    if session.is_empty() {
        return Ok(None);
    }
    conn.query_row(
        "SELECT id, status FROM tasks t
         WHERE id <> ?1 AND (?4 IS NULL OR id <> ?4)
           AND (session_id=?2 OR reporting_session=?2 OR id IN (
             SELECT task_id FROM task_agents WHERE work_session_id=?2 AND removed_at IS NULL
                 AND status IN ('active','waiting','pending','offered')))
           AND status IN ('todo','in_progress','blocked','in_review')
           AND NOT (status='blocked' AND reporting_session IS NULL
                AND coalesce(json_extract(blocked_reason,'$.kind'),'')='dependency'
                AND EXISTS (SELECT 1 FROM task_links l WHERE l.from_task_id=?1
                    AND l.to_task_id=t.id AND l.kind='blocks')
                AND NOT EXISTS (SELECT 1 FROM task_agents a WHERE a.task_id=t.id
                    AND a.removed_at IS NULL AND (a.status='active' OR a.work_session_id IS NOT NULL))
                AND NOT EXISTS (SELECT 1 FROM task_transitions tt WHERE tt.task_id=t.id
                    AND tt.to_status='in_progress'))
           AND (?3 OR status IN ('in_progress','in_review')
                OR (status='blocked' AND EXISTS (
                    SELECT 1 FROM task_transitions tt WHERE tt.task_id=t.id AND tt.to_status='in_progress')))
         ORDER BY CASE status WHEN 'in_progress' THEN 0 WHEN 'in_review' THEN 1
                       WHEN 'blocked' THEN 2 ELSE 3 END, created_at, id LIMIT 1",
        params![task_id, session, include_queue, predecessor],
        |r| Ok(StoreError::SessionAssigned {
            session: session.to_owned(), task_id: r.get(0)?, status: r.get(1)?,
        }),
    ).optional()
}

/// The transaction belongs to the caller so turn accounting and the reporter
/// can move in the same commit as the fenced roster lease.
pub(super) fn transfer_lease_on(
    conn: &rusqlite::Connection,
    task_id: &str,
    from_agent_id: &str,
    to_agent_id: &str,
    now: &str,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE task_agents SET status = 'waiting'
         WHERE task_id = ?1 AND agent_id = ?2 AND removed_at IS NULL",
        params![task_id, from_agent_id],
    )?;
    conn.execute(
        "UPDATE task_agents SET status = 'waiting'
         WHERE task_id = ?1 AND agent_id <> ?2 AND status = 'offered' AND removed_at IS NULL",
        params![task_id, to_agent_id],
    )?;
    let updated = conn.execute(
        &format!(
            "UPDATE task_agents SET
                 lease_token = CASE WHEN status = 'active' AND lease_token IS NOT NULL
                               THEN lease_token ELSE {MINT_LEASE_TOKEN} END,
                 lease_at = CASE WHEN status = 'active' AND lease_token IS NOT NULL
                            THEN lease_at ELSE ?3 END,
                 status = 'active'
             WHERE task_id = ?1 AND agent_id = ?2 AND removed_at IS NULL"
        ),
        params![task_id, to_agent_id, now],
    )?;
    if updated == 0 {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    Ok(())
}

impl Store {
    /// Create a task AND its message room in one transaction.
    ///
    /// The thread row is written here with `scope = 'task'` and the task id as
    /// `subject_id`, so a task room is distinguishable from the shared room. The
    /// `INSERT OR IGNORE` in `append_event` then no-ops on it, which is why that
    /// path needs no special case.
    pub fn create_task(&self, task: &Task) -> Result<(), StoreError> {
        self.create_task_with_agents(task, &[])
    }

    pub fn create_task_with_agents(
        &self,
        task: &Task,
        agents: &[TaskAgent],
    ) -> Result<(), StoreError> {
        self.create_task_with_contract(task, agents, &Default::default())
    }

    pub(crate) fn create_task_with_contract(
        &self,
        task: &Task,
        agents: &[TaskAgent],
        checklist: &super::checklist::TaskChecklist,
    ) -> Result<(), StoreError> {
        self.create_task_inner(task, agents, checklist, None)
    }

    /// A worker may leave one dependency-blocked follow-up for the same
    /// session. It has no reporting binding or active seat until the previous
    /// work finishes and this ticket goes through the normal claim flow.
    pub(crate) fn create_deferred_task_follow_up(
        &self,
        task: &Task,
        agents: &[TaskAgent],
        checklist: &super::checklist::TaskChecklist,
        predecessor: &str,
    ) -> Result<(), StoreError> {
        self.create_task_inner(task, agents, checklist, Some(predecessor))
    }

    fn create_task_inner(
        &self,
        task: &Task,
        agents: &[TaskAgent],
        checklist: &super::checklist::TaskChecklist,
        predecessor: Option<&str>,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
            if let Some(prior) = predecessor {
                let released = tx.query_row(
                    "SELECT status IN ('done','cancelled') FROM tasks WHERE id=?1", [prior],
                    |r| r.get::<_, bool>(0),
                ).optional()?.unwrap_or(false);
                let same_worker = super::checklist::responsible_session_on(&tx, prior)?
                    .is_some_and(|id| id == crate::conversations::canonical_session_id(&task.session_id));
                if prior == task.id || task.status != TaskStatus::Blocked
                    || task.blocked_reason != Some(BlockedReason::Dependency)
                    || task.reporting_session.is_some()
                    || agents.iter().any(|a| a.status == "active" || a.work_session_id.is_some())
                    || !(released || same_worker) {
                    return Ok(Err(StoreError::InvalidInput(
                        "The session no longer holds that predecessor. Check its current task before filing the follow-up.".into(),
                    )));
                }
            }
            if !task.status.is_terminal() {
                for session in std::iter::once(task.session_id.as_str()).chain(
                    task.reporting_session.as_deref().filter(|s| *s != task.session_id),
                ).chain(agents.iter().filter(|a| a.removed_at.is_none() &&
                    matches!(a.status.as_str(), "active" | "waiting" | "pending" | "offered"))
                    .filter_map(|a| a.work_session_id.as_deref())) {
                    if let Some(conflict) = session_conflict_except_on(&tx, &task.id, session, true, predecessor)? {
                        return Ok(Err(conflict));
                    }
                }
            }
            tx.execute(
                "INSERT INTO tasks (id, title, description, status, priority,
                    created_by_kind, created_by_id, created_at, updated_at,
                    completed_at, thread_id, session_id, handoff_json, handoff_mode,
                    reporting_session, dispatch_failures, result_json,
                    notifications_json, owned_paths_json, profile, plan, superseded_by,
                    last_progress_at, expected_minutes, blocked_reason, stalled_spell, source)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27)",
                params![
                    task.id,
                    task.title,
                    task.description,
                    status_text(&task.status),
                    task.priority,
                    task.created_by_kind,
                    task.created_by_id,
                    task.created_at,
                    task.updated_at,
                    task.completed_at,
                    task.thread_id,
                    task.session_id,
                    serde_json::to_string(&task.handoff).unwrap_or_else(|_| "null".into()),
                    task.handoff_mode.as_str(),
                    task.reporting_session,
                    task.dispatch_failures,
                    serde_json::to_string(&task.result).unwrap_or_else(|_| "null".into()),
                    serde_json::to_string(&task.notifications).unwrap_or_else(|_| "[]".into()),
                    serde_json::to_string(&task.owned_paths).unwrap_or_else(|_| "[]".into()),
                    task.profile,
                    task.plan,
                    task.superseded_by,
                    task.last_progress_at,
                    task.expected_minutes,
                    blocked_reason_text(task),
                    task.stalled_spell,
                    crate::review_limits::source(),
                ],
            )?;
            tx.execute(
                "INSERT OR IGNORE INTO board_threads
                 (id, scope, subject_id, title, created_at)
                 VALUES (?1, 'task', ?2, ?3, ?4)",
                params![task.thread_id, task.id, task.title, task.created_at],
            )?;
            // The creator is a participant from the start, so the room has an
            // audience the moment it exists.
            tx.execute(
                "INSERT OR REPLACE INTO board_participants (thread_id, actor_id, actor_kind)
                 VALUES (?1, ?2, ?3)",
                params![task.thread_id, task.created_by_id, task.created_by_kind],
            )?;
            for agent in agents {
                tx.execute(
                    &format!(
                        "INSERT INTO task_agents
                         (task_id, agent_id, role, work_session_id, scope, status, added_at, removed_at,
                          lease_token, lease_at)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8,
                          CASE WHEN ?6 = 'active' AND ?8 IS NULL THEN {MINT_LEASE_TOKEN} END,
                          CASE WHEN ?6 = 'active' AND ?8 IS NULL THEN ?7 END)"
                    ),
                    params![
                        task.id,
                        agent.agent_id,
                        agent.role,
                        agent.work_session_id,
                        agent.scope,
                        agent.status,
                        agent.added_at,
                        agent.removed_at,
                    ],
                )?;
                tx.execute(
                    "INSERT OR REPLACE INTO board_participants (thread_id, actor_id, actor_kind)
                     VALUES (?1, ?2, 'agent')",
                    params![task.thread_id, agent.agent_id],
                )?;
            }
            super::checklist::seed(&tx, task, checklist)?;
            if let Some(prior) = predecessor {
                tx.execute(
                    "INSERT INTO task_links (from_task_id,to_task_id,kind,created_at)
                     VALUES (?1,?2,'blocks',?3)",
                    params![prior,task.id,task.created_at],
                )?;
            }
            tx.commit()?;
            Ok(Ok(()))
        })?
    }

    pub fn get_task(&self, id: &str) -> Result<Option<Task>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt =
                conn.prepare(&format!("SELECT {TASK_COLUMNS} FROM tasks WHERE id = ?1"))?;
            stmt.query_row(params![id], task_from_row).optional()
        })
    }

    /// Every task matching a filter, in board order.
    ///
    /// The dispatcher's whole queue is `list_tasks(None, Some(Todo))`, and the
    /// session view is `list_tasks(Some(id), None)` — the two reads that used to
    /// walk a directory of JSON files.
    pub fn list_tasks(
        &self,
        session_id: Option<&str>,
        status: Option<&TaskStatus>,
    ) -> Result<Vec<Task>, StoreError> {
        let status = status.map(status_text);
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {TASK_COLUMNS} FROM tasks
                 WHERE (?1 IS NULL OR session_id = ?1)
                   AND (?2 IS NULL OR status = ?2)
                 ORDER BY priority DESC, created_at, id"
            ))?;
            let rows = stmt.query_map(params![session_id, status], task_from_row)?;
            rows.collect()
        })
    }

    /// When the task's worker took it on: its latest claim event, or creation.
    pub fn task_accepted_at(&self, task: &Task) -> String {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT MAX(created_at) FROM board_events
                 WHERE thread_id = ?1 AND event_type = 'task.dispatched'",
                params![task.thread_id],
                |row| row.get::<_, Option<String>>(0),
            )
        })
        .ok()
        .flatten()
        .unwrap_or_else(|| task.created_at.clone())
    }

    /// Read-modify-write one task in a single transaction, stamping `updated_at`.
    ///
    /// This is the ONE mutation path. The dispatcher, the REST handlers and the
    /// worker tool calls all funnel through it, so a concurrent notification or
    /// report can never be lost to a stale read — which is what the process-wide
    /// file lock existed to prevent when the store was JSON files.
    pub fn update_task_in(
        &self,
        id: &str,
        now: &str,
        f: impl FnOnce(&mut Task),
    ) -> Result<Task, StoreError> {
        self.update_task_by(id, now, "unattributed", f)
    }

    /// The single owner of task status moves: applies `mv` only when the task
    /// is in one of `mv.from`, then runs `f` on the moved task. Returns the
    /// task, the status it was in, and whether it moved.
    pub fn transition_task(
        &self,
        id: &str,
        now: &str,
        mv: TaskMove<'_>,
        f: impl FnOnce(&mut Task),
    ) -> Result<(Task, TaskStatus, bool), StoreError> {
        self.transition_task_inner(id, now, mv, TransitionGrant::Normal, f)
    }

    fn transition_task_inner(
        &self,
        id: &str,
        now: &str,
        mv: TaskMove<'_>,
        grant: TransitionGrant<'_>,
        f: impl FnOnce(&mut Task),
    ) -> Result<(Task, TaskStatus, bool), StoreError> {
        let mut was = None;
        let mut moved = false;
        let (task, _) = self.update_task_by_inner(id, now, mv.actor, grant, None, |task| {
            was = Some(task.status.clone());
            if !mv.from.contains(&task.status) {
                return;
            }
            moved = true;
            task.status = mv.to.clone();
            task.blocked_reason = mv.reason.clone();
            f(task);
        })?;
        let was = was.unwrap_or_else(|| task.status.clone());
        Ok((task, was, moved))
    }

    /// A status write that cannot be one fixed move; still recorded with `actor`.
    pub fn update_task_by(
        &self,
        id: &str,
        now: &str,
        actor: &str,
        f: impl FnOnce(&mut Task),
    ) -> Result<Task, StoreError> {
        self.update_task_by_inner(id, now, actor, TransitionGrant::Normal, None, f)
            .map(|(task, _)| task)
    }

    /// Snapshot the attempt at the same commit that binds the reporting session.
    pub(crate) fn update_task_by_with_attempt(
        &self,
        id: &str,
        now: &str,
        actor: &str,
        f: impl FnOnce(&mut Task),
    ) -> Result<(Task, i64), StoreError> {
        self.update_task_by_inner(id, now, actor, TransitionGrant::Normal, None, f)
    }

    /// Do not let an old dispatch mutate a newly claimed attempt.
    pub(crate) fn update_task_for_attempt(
        &self,
        id: &str,
        attempt: i64,
        now: &str,
        actor: &str,
        f: impl FnOnce(&mut Task),
    ) -> Result<Task, StoreError> {
        self.update_task_by_inner(id, now, actor, TransitionGrant::Normal, Some(attempt), f)
            .map(|(task, _)| task)
    }

    fn update_task_by_inner(
        &self,
        id: &str,
        now: &str,
        actor: &str,
        grant: TransitionGrant<'_>,
        expected_attempt: Option<i64>,
        f: impl FnOnce(&mut Task),
    ) -> Result<(Task, i64), StoreError> {
        self.with_connection(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
            let mut task: Task = tx
                .query_row(
                    &format!("SELECT {TASK_COLUMNS} FROM tasks WHERE id = ?1"),
                    params![id],
                    task_from_row,
                )
                .optional()?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            let mut attempt: i64 = tx.query_row(
                "SELECT COALESCE(MAX(rowid),0) FROM task_transitions WHERE task_id=?1",
                [id], |r| r.get(0),
            )?;
            if let Some(expected) = expected_attempt && (attempt != expected || task.status != TaskStatus::InProgress) {
                return Ok(Ok((task, attempt)));
            }
            if let TransitionGrant::Cancel { worker, .. } = grant
                && !task.status.is_terminal() && task.bound_worker_session().as_deref() != worker
            {
                return Ok(Err(StoreError::InvalidInput("Worker changed. Inspect the task before cancelling.".into())));
            }
            let previous_target = task.session_id.clone();
            let previous_worker = task.reporting_session.clone();
            let from = task.status.clone();
            match grant.prepare_report(&tx, &task, now) {
                Err(e) => return Ok(Err(e)),
                Ok(false) => return Ok(Ok((task, attempt))),
                Ok(true) => {}
            }
            f(&mut task);
            if let Err(e) = grant.guard_status(&tx, from.clone(), &task, now) { return Ok(Err(e)); }
            if from == TaskStatus::Cancelled && task.status != from && grant != TransitionGrant::ReopenCancelled {
                return Ok(Err(StoreError::AlreadyTerminal { id: id.to_owned(), status: from.to_string() }));
            }
            if from != TaskStatus::InProgress && task.status == TaskStatus::InProgress {
                task.last_progress_at = Some(now.to_string());
            }
            if task.status != TaskStatus::Blocked {
                task.blocked_reason = None;
            }
            if !task.status.is_terminal() {
                let rebinding = from.is_terminal() || previous_target != task.session_id;
                let acquiring = task.status == TaskStatus::InProgress
                    && (from != TaskStatus::InProgress || previous_worker != task.reporting_session);
                let new_reporter = previous_worker != task.reporting_session && task.reporting_session.is_some();
                if rebinding || acquiring || new_reporter {
                    for session in std::iter::once(task.session_id.as_str()).chain(
                        task.reporting_session.as_deref().filter(|s| *s != task.session_id),
                    ) {
                        if let Some(conflict) = session_conflict_on(&tx, id, session, rebinding ||
                            (new_reporter && session != task.session_id))? {
                            return Ok(Err(conflict));
                        }
                    }
                }
            }
            task.updated_at = now.to_string();
            write_task(&tx, &task)?;
            if from != task.status {
                if from == TaskStatus::Blocked {
                    clear_limit_resume_due(&tx, id)?;
                }
                if task.status == TaskStatus::Blocked {
                    write_limit_resume_due(&tx, &task)?;
                }
                if task.status == TaskStatus::Cancelled {
                    // Keep the notice visible as history, but retire any queued work brief.
                    tx.execute(
                        "UPDATE message_deliveries SET skipped_at=?2,retry_at=NULL
                         WHERE recipient_kind='session' AND delivered_at IS NULL AND skipped_at IS NULL
                           AND EXISTS (
                             SELECT 1 FROM board_events e
                              WHERE e.event_id=message_deliveries.event_id
                                AND e.event_type='direct_message.sent'
                                AND json_extract(e.payload_json,'$.notice')='task_brief'
                                AND json_extract(e.payload_json,'$.notice_task')=?1
                           )",
                        params![id, now],
                    )?;
                }
                // The status trigger creates a generic reminder; a known reset is a better deadline.
                if let Some(BlockedReason::Limit {
                    resets_at: Some(reset),
                    ..
                }) = &task.blocked_reason
                {
                    tx.execute(
                        "UPDATE due_rows SET due_at=coalesce(strftime('%Y-%m-%dT%H:%M:%S',?1,'unixepoch'),due_at) WHERE key='blocked:'||?2",
                        params![reset, task.id],
                    )?;
                }
                tx.execute(
                    "INSERT INTO task_transitions (task_id, from_status, to_status, actor, reason_json, at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        task.id,
                        status_text(&from),
                        status_text(&task.status),
                        actor,
                        blocked_reason_text(&task),
                        now
                    ],
                )?;
                attempt = tx.last_insert_rowid();
                // A committed cancellation must not lose its worker notice on retry.
                if let TransitionGrant::Cancel { worker: Some(session), sender, body, .. } = grant {
                    let from = ("agent", sender);
                    let to = ("session", session);
                    let mut extra = serde_json::Map::new();
                    extra.insert("notice".into(), "task_cancelled".into());
                    extra.insert("notice_task".into(), id.into());
                    super::direct::append_attention_direct_tx(
                        &tx, from, to, &super::direct::direct_thread_id(from, to), body,
                        &uuid::Uuid::new_v4().to_string(),
                        &format!("task_cancelled:{id}:{session}:{now}"), now, extra,
                    )?;
                }
                if from == TaskStatus::Blocked && task.status == TaskStatus::InProgress {
                    super::checklist_notice::enqueue_resumed(&tx, &task, now)?;
                }
            }
            tx.commit()?;
            Ok(Ok((task, attempt)))
        })?
    }

    /// Atomically claim a `Todo` task for dispatch: flips it to `InProgress`
    /// exactly once, binding the reporting session.
    ///
    /// The load/check/write runs in one transaction, so concurrent dispatchers
    /// (the loop and a REST path) race through it and only one wins. Returning
    /// the task unchanged when it is already claimed lets the loser exit without
    /// delivering a second envelope.
    pub fn claim_task_for_dispatch(&self, id: &str, now: &str) -> Result<Task, StoreError> {
        self.claim_task_for_dispatch_with_attempt(id, now)
            .map(|(task, _)| task)
    }

    pub(crate) fn claim_task_for_dispatch_with_attempt(
        &self,
        id: &str,
        now: &str,
    ) -> Result<(Task, Option<i64>), StoreError> {
        let mut claimed = false;
        let result = self.update_task_by_with_attempt(id, now, "dispatch", |task| {
            if task.status == TaskStatus::Todo {
                claimed = true;
                task.status = TaskStatus::InProgress;
                task.reporting_session = Some(task.session_id.clone());
            }
        });
        match result {
            // Existing queues drain one at a time; this isn't a failed attempt
            // and must not notify anybody or consume the task's retry budget.
            Err(StoreError::SessionAssigned { .. }) => self
                .get_task(id)?
                .map(|task| (task, None))
                .ok_or_else(|| rusqlite::Error::QueryReturnedNoRows.into()),
            other => other.map(|(task, attempt)| (task, claimed.then_some(attempt))),
        }
    }

    /// Check both the attempt and the particular durable delivery, if any.
    /// Old untagged notices may still run provided they were never cancelled.
    pub(crate) fn task_delivery_owner(
        &self,
        task_id: &str,
        attempt: Option<i64>,
        brief: Option<(&str, &str)>,
    ) -> Result<Option<String>, StoreError> {
        self.with_read_connection(|conn| {
            Self::task_delivery_owner_on(conn, task_id, attempt, brief)
        })
    }

    /// Serialize the last check + mailbox send with cancellation on another
    /// Store handle. `admit` is only a synchronous in-memory send, never I/O.
    pub(crate) fn admit_task_delivery<T>(
        &self,
        task_id: &str,
        attempt: Option<i64>,
        brief: Option<(&str, &str)>,
        session: &str,
        admit: impl FnOnce() -> T,
    ) -> Result<Option<T>, StoreError> {
        self.with_connection(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let owner = Self::task_delivery_owner_on(&tx, task_id, attempt, brief)?;
            let admitted = owner
                .is_some_and(|bound| {
                    crate::conversations::canonical_session_id(&bound)
                        == crate::conversations::canonical_session_id(session)
                })
                .then(admit);
            tx.commit()?;
            Ok(admitted)
        })
    }

    fn task_delivery_owner_on(
        conn: &rusqlite::Connection,
        task_id: &str,
        attempt: Option<i64>,
        brief: Option<(&str, &str)>,
    ) -> rusqlite::Result<Option<String>> {
        if let Some((event, session)) = brief {
            let checklist: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM board_events WHERE event_id=?1 AND json_extract(payload_json,'$.notice')=?2)",
                params![event, super::checklist_notice::TAG], |r| r.get(0),
            )?;
            if checklist {
                return Ok(super::checklist_notice::is_current(conn, session, event)?
                    .then(|| session.to_owned()));
            }
        }
        let (event, recipient) = brief.unzip();
        conn.query_row(
                "SELECT reporting_session FROM tasks
                 WHERE id=?1 AND status='in_progress' AND reporting_session IS NOT NULL
                   AND ((?2 IS NOT NULL AND ?2=(
                        SELECT COALESCE(MAX(rowid),0) FROM task_transitions WHERE task_id=?1))
                     OR (?2 IS NULL AND NOT EXISTS(
                        SELECT 1 FROM task_transitions WHERE task_id=?1 AND to_status='cancelled')))
                   AND (?3 IS NULL OR NOT EXISTS(
                        SELECT 1 FROM message_deliveries WHERE event_id=?3 AND recipient_kind='session'
                           AND recipient_id=?4 AND (skipped_at IS NOT NULL OR delivered_at IS NOT NULL)))",
                params![task_id, attempt, event, recipient], |r| r.get(0),
        ).optional()
    }

    /// Move a task to a terminal status with its result.
    ///
    /// Refuses a non-terminal status and refuses to overwrite an already-terminal
    /// task, so a second completion cannot flip a `Done` task to `Failed` or
    /// replace its result.
    pub fn complete_task(
        &self,
        id: &str,
        status: TaskStatus,
        result: TaskResult,
        now: &str,
    ) -> Result<Task, StoreError> {
        self.complete_with_grant(id, status, result, now, TransitionGrant::Normal)
    }

    pub(crate) fn cancel_with_notice(
        &self,
        before: &Task,
        result: TaskResult,
        sender: &str,
        body: &str,
        superseded_by: Option<&str>,
        now: &str,
    ) -> Result<Task, StoreError> {
        self.complete_with_grant(
            &before.id,
            TaskStatus::Cancelled,
            result,
            now,
            TransitionGrant::Cancel {
                worker: before.bound_worker_session().as_deref(),
                sender,
                body,
                superseded_by,
            },
        )
    }

    /// Hold (or replace) the report and move its task together; a rejected
    /// stale report must never overwrite the current verifier's evidence.
    pub(crate) fn hold_task_report(
        &self,
        id: &str,
        now: &str,
        session: Option<&str>,
        revision: Option<u64>,
        report: &super::PendingReport,
        supersede: bool,
        start_clock: bool,
        mark: impl FnOnce(&mut Task),
    ) -> Result<(Task, bool), StoreError> {
        let grant = TransitionGrant::Hold {
            session,
            revision,
            report,
            supersede,
            start_clock,
        };
        let mut changed = false;
        self.update_task_by_inner(id, now, "review", grant, None, |task| {
            changed = true;
            task.status = TaskStatus::InReview;
            mark(task);
        })
        .map(|(task, _)| (task, changed))
    }

    pub(crate) fn return_review_to_worker(
        &self,
        id: &str,
        now: &str,
        worker: String,
        human: bool,
        inspected: &super::TaskState,
        findings: &[String],
    ) -> Result<Task, StoreError> {
        self.update_task_by_inner(
            id,
            now,
            "review",
            TransitionGrant::Changes {
                human,
                inspected,
                findings,
            },
            None,
            |task| {
                task.status = TaskStatus::InProgress;
                task.reporting_session = Some(worker);
            },
        )
        .map(|(task, _)| task)
    }

    pub(crate) fn complete_reported_task(
        &self,
        id: &str,
        status: TaskStatus,
        result: TaskResult,
        now: &str,
        session: Option<&str>,
        revision: Option<u64>,
    ) -> Result<Task, StoreError> {
        let done = status == TaskStatus::Done;
        self.complete_with_grant(
            id,
            status,
            result,
            now,
            TransitionGrant::Report {
                session,
                revision,
                done,
            },
        )
    }

    /// Queue a task-room blocker for the task's owner, and for Lead when the owner
    /// cannot act. Keyed by the post, so a replay queues nothing. Returns whether
    /// the owner has something new to hear.
    pub(crate) fn queue_blocker(
        &self,
        id: &str,
        event: &super::types::CoordinationEvent,
        unable: Option<OwnerUnable>,
        now: &str,
    ) -> Result<bool, StoreError> {
        let body = event.payload["body"].as_str().unwrap_or_default().trim();
        let mut queued = false;
        self.update_task_in(id, now, |task| {
            let reported = task.status == TaskStatus::Blocked
                && task
                    .notifications
                    .iter()
                    .rev()
                    .find(|n| n.kind == "blocked")
                    .is_some_and(|n| n.message.trim() == body);
            if !reported && !matches!(unable, Some(OwnerUnable::Away(_))) {
                let before = task.notifications.len();
                task.notify_once(BLOCKER, &format!("[msg:{}] {body}", event.event_id));
                queued = task.notifications.len() > before;
            }
            let why = match unable {
                Some(OwnerUnable::Away(why)) => why,
                Some(OwnerUnable::Limited) => "is out of usage for now",
                None => return,
            };
            task.escalate_blocker(&event.event_id, why, body);
        })?;
        Ok(queued)
    }

    /// Give Lead each room blocker its owner has left unsettled since `cutoff`,
    /// once. A deferred one counts from when it was due back.
    pub(crate) fn escalate_ignored_blockers(
        &self,
        cutoff: &str,
        now: &str,
    ) -> Result<Vec<String>, StoreError> {
        let cutoff = super::desk_inbox::normalize_ts(cutoff)?;
        let ignored = self.with_connection(|conn| {
            conn.prepare(
                "SELECT json_extract(payload_json, '$.task_id'), json_extract(payload_json, '$.message_id')
                 FROM desk_inbox
                 WHERE kind = 'task_report' AND resolved_at IS NULL
                   AND json_extract(payload_json, '$.kind') = ?1
                   AND json_extract(payload_json, '$.message_id') IS NOT NULL
                   AND COALESCE(deadline_at, created_at) <= ?2",
            )?
            .query_map(params![BLOCKER, cutoff], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let mut escalated = Vec::new();
        for (task_id, event_id) in ignored {
            // Read before writing: an unsettled row comes up on every sweep.
            let due = self
                .get_task(&task_id)?
                .is_some_and(|t| !t.status.is_terminal() && !t.blocker_escalated(&event_id));
            let Some(event) = self.event_by_id(&event_id)?.filter(|_| due) else {
                continue;
            };
            let body = event.payload["body"].as_str().unwrap_or_default().trim();
            self.update_task_in(&task_id, now, |t| {
                if t.escalate_blocker(&event_id, "has not acted on it", body) {
                    escalated.push(event_id.clone());
                }
            })?;
        }
        Ok(escalated)
    }

    /// The room post that already carried this report's words, if one just did.
    fn recent_blocker_post(
        &self,
        id: &str,
        summary: &str,
        now: &str,
    ) -> Result<Option<String>, StoreError> {
        let posts = self.with_connection(|conn| {
            conn.prepare(
                "SELECT e.event_id, e.created_at, json_extract(e.payload_json, '$.body')
                 FROM board_events e JOIN tasks t ON t.thread_id = e.thread_id
                 WHERE t.id = ?1 AND json_extract(e.payload_json, '$.kind') = 'blocker'
                 ORDER BY e.sequence DESC LIMIT 4",
            )?
            .query_map([id], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let at = |ts: &str| chrono::DateTime::parse_from_rfc3339(ts).ok();
        Ok(posts
            .into_iter()
            .find(|(_, posted, body)| {
                body.as_deref().map(str::trim) == Some(summary.trim())
                    && at(now)
                        .zip(at(posted))
                        .is_some_and(|(now, at)| (now - at).num_seconds() <= SAME_BLOCKER_SECS)
            })
            .map(|(event_id, ..)| event_id))
    }

    pub(crate) fn block_reported_task(
        &self,
        id: &str,
        now: &str,
        session: Option<&str>,
        summary: String,
    ) -> Result<Task, StoreError> {
        let post = self.recent_blocker_post(id, &summary, now)?;
        self.update_task_by_inner(
            id,
            now,
            "report",
            TransitionGrant::Report {
                session,
                revision: None,
                done: false,
            },
            None,
            |task| {
                task.status = TaskStatus::Blocked;
                task.blocked_reason = Some(BlockedReason::WorkerReport);
                let told = post.is_some_and(|post| {
                    task.notifications.iter().any(|n| {
                        n.kind == BLOCKER && blocker_event_id(&n.message) == Some(post.as_str())
                    })
                });
                task.notifications.push(NotificationMarker {
                    target: task.notification_target(),
                    kind: "blocked".into(),
                    message: summary,
                    delivered: told,
                    origin_reported: false,
                });
            },
        )
        .map(|(task, _)| task)
    }

    /// Explicit verdict on the very report the verifier inspected. Human
    /// authority is supplied only by the existing authenticated verdict route.
    pub(crate) fn complete_reviewed_task(
        &self,
        id: &str,
        result: TaskResult,
        now: &str,
        human: bool,
        revision: Option<u64>,
    ) -> Result<Task, StoreError> {
        self.complete_with_grant(
            id,
            TaskStatus::Done,
            result,
            now,
            TransitionGrant::Verdict { human, revision },
        )
    }

    fn complete_with_grant(
        &self,
        id: &str,
        status: TaskStatus,
        result: TaskResult,
        now: &str,
        grant: TransitionGrant<'_>,
    ) -> Result<Task, StoreError> {
        if !status.is_terminal() {
            return Err(StoreError::NotTerminal(format!("{status:?}")));
        }
        let kind = match status {
            TaskStatus::Done => "done",
            TaskStatus::Failed => "failed",
            TaskStatus::Cancelled => "cancelled",
            _ => "info",
        };
        let from = if matches!(grant, TransitionGrant::Verdict { human: true, .. }) {
            &[TaskStatus::InReview][..]
        } else {
            OPEN_STATUSES
        };
        let mv = TaskMove::new(from, status.clone(), "complete");
        let (task, was, moved) = self.transition_task_inner(id, now, mv, grant, |task| {
            task.completed_at = Some(now.to_string());
            task.result = Some(result.clone());
            if let TransitionGrant::Cancel {
                superseded_by: Some(next),
                ..
            } = grant
            {
                task.superseded_by = Some(next.to_owned());
            }
            task.owned_paths.clear();
            task.reporting_session = None;
            let target = task.notification_target();
            task.notifications.push(NotificationMarker {
                target,
                kind: kind.into(),
                message: result.summary.clone(),
                delivered: false,
                origin_reported: false,
            });
        })?;
        if !moved {
            return Err(StoreError::AlreadyTerminal {
                id: id.to_string(),
                status: format!("{was:?}"),
            });
        }
        let done = task.status == TaskStatus::Done;
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE task_agents SET status = CASE
                     WHEN status = 'active' AND ?2 THEN 'done'
                     WHEN status = 'offered' AND ?2 THEN 'done'
                     ELSE 'withdrawn' END
                 WHERE task_id = ?1 AND removed_at IS NULL
                   AND status IN ('offered', 'pending', 'waiting', 'active')",
                params![id, done],
            )?;
            Ok(())
        })?;
        Ok(task)
    }

    /// Reopen a done task in the session that did it: back to in progress with
    /// that session bound to report again. The caller records the revision.
    pub fn reopen_for_revision(&self, id: &str, now: &str) -> Result<Task, StoreError> {
        let mv = TaskMove::new(&[TaskStatus::Done], TaskStatus::InProgress, "reopen");
        let (task, was, moved) = self.transition_task(id, now, mv, |task| {
            task.completed_at = None;
            task.result = None;
            task.reporting_session = Some(task.session_id.clone());
        })?;
        if !moved {
            return Err(StoreError::NotRevisable {
                id: id.to_string(),
                status: was.to_string(),
            });
        }
        Ok(task)
    }

    /// Re-queue unfinished work so dispatch delivers it again: blocked, failed,
    /// or in progress with a worker that went quiet. Refuses done and cancelled
    /// work, which only a person reopens ([`Self::move_task`]), and work whose
    /// worker session is still running or waiting on a question.
    pub fn retry_task(&self, id: &str, now: &str) -> Result<Task, StoreError> {
        self.requeue(id, now, false)
    }

    fn requeue(&self, id: &str, now: &str, reopen: bool) -> Result<Task, StoreError> {
        if let Some(task) = self.get_task(id)?
            && task.status == TaskStatus::InProgress
            && let Some(session) = task.reporting_session.as_deref()
            && (self
                .get_session_row(session)?
                .is_some_and(|row| matches!(row.status.as_str(), "running" | "waiting_for_input"))
                || self.session_has_running_lanes(session)?
                || self.session_has_watches(session)?)
        {
            return Err(StoreError::WorkerBusy {
                id: id.to_string(),
                session: session.to_string(),
            });
        }
        let from: &[TaskStatus] = if reopen {
            ALL_STATUSES
        } else {
            &[
                TaskStatus::Todo,
                TaskStatus::InProgress,
                TaskStatus::Blocked,
                TaskStatus::InReview,
                TaskStatus::Failed,
            ]
        };
        let mv = TaskMove::new(
            from,
            TaskStatus::Todo,
            if reopen { "move" } else { "retry" },
        );
        let (task, was, moved) = self.transition_task_inner(
            id,
            now,
            mv,
            if reopen {
                TransitionGrant::ReopenCancelled
            } else {
                TransitionGrant::Normal
            },
            |task| {
                task.dispatch_failures = 0;
                task.reporting_session = None;
                task.completed_at = None;
                task.result = None;
                task.notifications.retain(|n| {
                    !matches!(
                        n.kind.as_str(),
                        "stalled" | "offer_stuck" | "offer_unclaimed" | "not_started"
                    ) && !n.target.starts_with("offer:")
                });
            },
        )?;
        if !moved {
            return Err(StoreError::NotRetryable {
                id: id.to_string(),
                status: was.to_string(),
            });
        }
        self.with_connection(|conn| {
            conn.execute(
                "DELETE FROM task_links WHERE to_task_id = ?1 AND kind = 'blocks'
                   AND from_task_id IN (SELECT id FROM tasks WHERE status = 'cancelled')",
                params![id],
            )?;
            conn.execute(
                "UPDATE task_agents SET status = 'offered'
                 WHERE task_id = ?1 AND status = 'withdrawn' AND removed_at IS NULL",
                params![id],
            )?;
            Ok(())
        })?;
        Ok(task)
    }

    /// Move a task by hand, keeping the lifecycle's rules: a terminal move is a
    /// completion with `note` as its result, `Todo` re-queues (reopening
    /// finished work), and `InProgress` is refused — only a dispatch claim
    /// starts work, because only a claim binds the session allowed to report.
    pub fn move_task(
        &self,
        id: &str,
        status: TaskStatus,
        note: &str,
        now: &str,
    ) -> Result<Task, StoreError> {
        match status {
            TaskStatus::Todo => self.requeue(id, now, true),
            TaskStatus::InProgress | TaskStatus::InReview => Err(StoreError::InvalidTransition {
                id: id.to_string(),
                status: status.to_string(),
            }),
            TaskStatus::Blocked => {
                let mv = TaskMove::new(OPEN_STATUSES, TaskStatus::Blocked, "move")
                    .because(BlockedReason::Manual);
                let (task, was, moved) = self.transition_task(id, now, mv, |task| {
                    task.reporting_session = None;
                })?;
                if !moved {
                    return Err(StoreError::AlreadyTerminal {
                        id: id.to_string(),
                        status: was.to_string(),
                    });
                }
                Ok(task)
            }
            terminal => self.complete_task(
                id,
                terminal,
                TaskResult {
                    summary: note.to_string(),
                    artifacts: Vec::new(),
                    authoritative: true,
                },
                now,
            ),
        }
    }

    /// Record the working plan of the session doing a task. Written apart
    /// from `update_task_in` so it leaves `updated_at` alone: a plan update is
    /// progress, not a change on the board, and must not start a round. The
    /// first plan for a task also leaves a notification for Lead.
    /// Returns whether this was the first plan.
    pub fn set_task_work_plan(
        &self,
        task_id: &str,
        steps: &[WorkStep],
    ) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let current: Option<(String, String)> = tx
                .query_row(
                    "SELECT work_plan_json, notifications_json FROM tasks WHERE id = ?1",
                    params![task_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let Some((existing, notifications)) = current else {
                return Ok(false);
            };
            let first = existing.trim().is_empty() || existing.trim() == "[]";
            let plan = serde_json::to_string(steps).unwrap_or_else(|_| "[]".into());
            if first && !steps.is_empty() {
                let mut markers: Vec<NotificationMarker> =
                    serde_json::from_str(&notifications).unwrap_or_default();
                let summary = steps
                    .iter()
                    .map(|s| format!("[{}] {}", s.status, s.step))
                    .collect::<Vec<_>>()
                    .join("\n");
                markers.push(NotificationMarker {
                    target: "lead".into(),
                    kind: "plan".into(),
                    message: summary,
                    delivered: false,
                    origin_reported: false,
                });
                tx.execute(
                    "UPDATE tasks SET work_plan_json = ?2, notifications_json = ?3, last_progress_at = ?4 WHERE id = ?1",
                    params![task_id, plan, serde_json::to_string(&markers).unwrap_or_else(|_| "[]".into()), now_stamp()],
                )?;
            } else if existing != plan {
                tx.execute(
                    "UPDATE tasks SET work_plan_json = ?2, last_progress_at = ?3 WHERE id = ?1",
                    params![task_id, plan, now_stamp()],
                )?;
            }
            tx.commit()?;
            Ok(first && !steps.is_empty())
        })
    }

    /// Return every task blocked on its dependencies whose dependencies are all
    /// done or cancelled back to `Todo`, so the dispatch loop can pick them up.
    /// Returns the ids re-queued. A failed dependency still holds its dependants
    /// until retried.
    ///
    /// Any other block (limit, failed session, dispatch ceiling, manual, worker
    /// report) waits for its own exit; releasing it here would spin the loop.
    pub fn unblock_ready_tasks(&self, now: &str) -> Result<Vec<String>, StoreError> {
        let blocked = self.list_tasks(None, Some(&TaskStatus::Blocked))?;
        let mut unblocked = Vec::new();
        for task in blocked {
            if task.blocked_reason != Some(BlockedReason::Dependency) {
                continue;
            }
            let blockers = self.blockers_of(&task.id)?;
            if blockers.is_empty() {
                continue;
            }
            let all_released = blockers.iter().all(|id| {
                self.get_task(id)
                    .ok()
                    .flatten()
                    .is_some_and(|other| other.status.releases_dependants())
            });
            if !all_released {
                continue;
            }
            let mv = TaskMove::new(&[TaskStatus::Blocked], TaskStatus::Todo, "dependency");
            let (_, _, moved) = self.transition_task(&task.id, now, mv, |_| {})?;
            if moved {
                unblocked.push(task.id);
            }
        }
        Ok(unblocked)
    }

    /// The desk answerable for a blocked task: a seat still on it, else the agent that filed it.
    pub fn blocked_task_owner(&self, task: &Task) -> Result<Option<String>, StoreError> {
        let members = self
            .list_task_agents(&task.id)?
            .into_iter()
            .filter(|m| m.removed_at.is_none())
            .collect::<Vec<_>>();
        let seated = members
            .iter()
            .find(|m| m.status == "active")
            .or_else(|| members.iter().find(|m| m.role == "implementer"))
            .or_else(|| members.first())
            .map(|m| m.agent_id.clone());
        Ok(seated.or_else(|| {
            (task.created_by_kind == "agent" && !task.created_by_id.trim().is_empty())
                .then(|| task.created_by_id.clone())
        }))
    }

    /// Other in-progress tasks that already own any of `candidate_paths`.
    ///
    /// Only `InProgress` counts as ownership: a blocked or finished task has
    /// released its paths, so re-dispatching into them is safe.
    pub fn task_path_conflicts(
        &self,
        candidate_task_id: &str,
        candidate_paths: &[std::path::PathBuf],
    ) -> Result<Vec<(String, std::path::PathBuf)>, StoreError> {
        let active = self.list_tasks(None, Some(&TaskStatus::InProgress))?;
        let mut conflicts = Vec::new();
        for task in active {
            if task.id == candidate_task_id {
                continue;
            }
            for path in candidate_paths {
                // Nested either way is a conflict: owning `src/` covers `src/a.rs`.
                if task
                    .owned_paths
                    .iter()
                    .any(|owned| owned.starts_with(path) || path.starts_with(owned))
                {
                    conflicts.push((task.id.clone(), path.clone()));
                }
            }
        }
        Ok(conflicts)
    }

    /// Tasks in board order: status column order is left to the caller, but
    /// within it the highest priority wins and ties break oldest-first so a
    /// stable queue does not reshuffle between reads.
    ///
    /// `after` is the previous page's last `(priority, created_at, id)`. The
    /// cursor carries every sort key: without the priority, a page after a
    /// high-priority row skipped every older row of lower priority.
    pub fn list_tasks_page(
        &self,
        filter: &TaskFilter<'_>,
        after: Option<(i64, &str, &str)>,
        limit: u32,
    ) -> Result<Vec<Task>, StoreError> {
        let (after_priority, after_created, after_id) = match after {
            Some((priority, created, id)) => (Some(priority), Some(created), Some(id)),
            None => (None, None, None),
        };
        let status = filter.status.as_ref().map(status_text);
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {TASK_COLUMNS} FROM tasks
                 WHERE (?1 IS NULL OR priority < ?1
                        OR (priority = ?1 AND (created_at, id) > (?2, ?3)))
                   AND (?4 IS NULL OR status = ?4)
                   AND (?5 IS NULL OR EXISTS (
                        SELECT 1 FROM task_agents ta
                        WHERE ta.task_id = tasks.id
                          AND ta.agent_id = ?5
                          AND ta.removed_at IS NULL))
                 ORDER BY priority DESC, created_at, id
                 LIMIT ?6"
            ))?;
            let rows = stmt.query_map(
                params![
                    after_priority,
                    after_created,
                    after_id,
                    status,
                    filter.agent_id,
                    limit
                ],
                task_from_row,
            )?;
            rows.collect()
        })
    }

    /// Tasks most recently updated first, paged by offset.
    pub fn list_tasks_recent(
        &self,
        filter: &TaskFilter<'_>,
        offset: u32,
        limit: u32,
    ) -> Result<Vec<Task>, StoreError> {
        let status = filter.status.as_ref().map(status_text);
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {TASK_COLUMNS} FROM tasks
                 WHERE (?1 IS NULL OR status = ?1)
                   AND (?2 IS NULL OR EXISTS (
                        SELECT 1 FROM task_agents ta
                        WHERE ta.task_id = tasks.id
                          AND ta.agent_id = ?2
                          AND ta.removed_at IS NULL))
                 ORDER BY updated_at DESC, id DESC
                 LIMIT ?3 OFFSET ?4"
            ))?;
            let rows = stmt.query_map(
                params![status, filter.agent_id, limit, offset],
                task_from_row,
            )?;
            rows.collect()
        })
    }

    /// Non-terminal tasks, or those `agent_id` is seated on, in board order.
    pub fn list_open_tasks(&self, agent_id: Option<&str>) -> Result<Vec<Task>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {TASK_COLUMNS} FROM tasks
                 WHERE status IN ('todo', 'in_progress', 'blocked', 'in_review')
                   AND (?1 IS NULL OR EXISTS (
                        SELECT 1 FROM task_agents ta
                        WHERE ta.task_id = tasks.id
                          AND ta.agent_id = ?1
                          AND ta.removed_at IS NULL))
                 ORDER BY priority DESC, created_at, id"
            ))?;
            let rows = stmt.query_map(params![agent_id], task_from_row)?;
            rows.collect()
        })
    }

    /// Task counts per agent and status. Open work counts whatever its age;
    /// finished work counts only when it changed at or after `finished_since`.
    pub fn agent_task_counts(
        &self,
        finished_since: &str,
    ) -> Result<Vec<(String, String, u64)>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT ta.agent_id, t.status, COUNT(*)
                 FROM task_agents ta
                 JOIN tasks t ON t.id = ta.task_id
                 WHERE ta.removed_at IS NULL
                   AND (t.status IN ('todo', 'in_progress', 'blocked')
                        OR t.updated_at >= ?1)
                 GROUP BY ta.agent_id, t.status",
            )?;
            let rows = stmt.query_map(params![finished_since], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get::<_, i64>(2)? as u64))
            })?;
            rows.collect()
        })
    }

    /// Patch the mutable fields. `None` leaves a field untouched, so a caller can
    /// change one thing without having to read-modify-write the whole row.
    pub fn update_task(
        &self,
        id: &str,
        title: Option<&str>,
        description: Option<&str>,
        priority: Option<i64>,
        now: &str,
    ) -> Result<bool, StoreError> {
        self.update_task_full(id, title, description, None, priority, now)
    }

    pub fn update_task_full(
        &self,
        id: &str,
        title: Option<&str>,
        description: Option<&str>,
        plan: Option<&str>,
        priority: Option<i64>,
        now: &str,
    ) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            Ok(conn.execute(
                "UPDATE tasks SET
                    title = COALESCE(?2, title),
                    description = COALESCE(?3, description),
                    plan = COALESCE(?4, plan),
                    priority = COALESCE(?5, priority),
                    updated_at = ?6
                 WHERE id = ?1",
                params![id, title, description, plan, priority, now],
            )? == 1)
        })
    }

    /// Record an edge. A `blocks` edge that would close a cycle (including a
    /// task blocking itself) is refused: every task on the cycle would wait on
    /// another forever.
    pub fn link_tasks(&self, link: &TaskLink) -> Result<(), StoreError> {
        if link.kind == TaskLinkKind::Blocks
            && self.blocks_path(&link.to_task_id, &link.from_task_id)?
        {
            return Err(StoreError::DependencyCycle {
                from: link.from_task_id.clone(),
                to: link.to_task_id.clone(),
            });
        }
        self.with_connection(|conn| {
            conn.execute(
                "INSERT OR IGNORE INTO task_links (from_task_id, to_task_id, kind, created_at)
                 VALUES (?1, ?2, ?3, ?4)",
                params![
                    link.from_task_id,
                    link.to_task_id,
                    link_text(&link.kind),
                    link.created_at
                ],
            )?;
            Ok(())
        })
    }

    /// Whether `to` is reachable from `from` along `blocks` edges (or is it).
    fn blocks_path(&self, from: &str, to: &str) -> Result<bool, StoreError> {
        let mut stack = vec![from.to_string()];
        let mut seen = std::collections::HashSet::new();
        while let Some(id) = stack.pop() {
            if id == to {
                return Ok(true);
            }
            if !seen.insert(id.clone()) {
                continue;
            }
            self.with_connection(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT to_task_id FROM task_links WHERE from_task_id = ?1 AND kind = 'blocks'",
                )?;
                let next = stmt.query_map(params![id], |row| row.get::<_, String>(0))?;
                for id in next {
                    stack.push(id?);
                }
                Ok(())
            })?;
        }
        Ok(false)
    }

    pub fn unlink_tasks(
        &self,
        from_task_id: &str,
        to_task_id: &str,
        kind: &TaskLinkKind,
    ) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            Ok(conn.execute(
                "DELETE FROM task_links
                 WHERE from_task_id = ?1 AND to_task_id = ?2 AND kind = ?3",
                params![from_task_id, to_task_id, link_text(kind)],
            )? == 1)
        })
    }

    /// Every edge touching the task, in BOTH directions.
    ///
    /// An incoming `blocks` edge is as important as an outgoing one — it is what
    /// tells a reader this task is waiting on something. Returning only outgoing
    /// edges would render a blocked task as unblocked.
    pub fn task_links(&self, task_id: &str) -> Result<Vec<TaskLink>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT from_task_id, to_task_id, kind, created_at
                 FROM task_links
                 WHERE from_task_id = ?1 OR to_task_id = ?1
                 ORDER BY created_at, from_task_id, to_task_id",
            )?;
            let rows = stmt.query_map(params![task_id], |row| {
                Ok(TaskLink {
                    from_task_id: row.get(0)?,
                    to_task_id: row.get(1)?,
                    kind: parse_link_kind(row.get(2)?, 2)?,
                    created_at: row.get(3)?,
                })
            })?;
            rows.collect()
        })
    }

    /// Tasks this one is blocked BY — the reverse of the stored edge.
    ///
    /// Stored as `A blocks B` and read as "B is blocked by A", so the query
    /// follows `to_task_id` and identifies the blockers by `from_task_id`.
    pub fn blockers_of(&self, task_id: &str) -> Result<Vec<String>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT from_task_id FROM task_links
                 WHERE to_task_id = ?1 AND kind = 'blocks'
                 ORDER BY created_at, from_task_id",
            )?;
            let rows = stmt.query_map(params![task_id], |row| row.get::<_, String>(0))?;
            rows.collect()
        })
    }

    /// The derived board fields for one task: why it waits, on what, and the
    /// step its worker is on.
    pub fn board_sub_status(&self, task: &Task) -> TaskSubStatus {
        if task.status.is_terminal() {
            return TaskSubStatus {
                current_step: current_step(task),
                ..Default::default()
            };
        }
        let waiting_on: Vec<String> = self
            .blockers_of(&task.id)
            .unwrap_or_default()
            .into_iter()
            .filter(|id| {
                !self
                    .get_task(id)
                    .ok()
                    .flatten()
                    .is_some_and(|t| t.status.releases_dependants())
            })
            .collect();
        let path_owners: Vec<String> =
            if task.status == TaskStatus::Todo && !task.owned_paths.is_empty() {
                self.task_path_conflicts(&task.id, &task.owned_paths)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|(owner, _)| owner)
                    .collect()
            } else {
                Vec::new()
            };
        let roster = self.list_task_agents(&task.id).unwrap_or_default();
        TaskSubStatus {
            status_reason: board_reason(task, &roster, &waiting_on, &path_owners),
            waiting_on,
            current_step: current_step(task),
            stalled_minutes: stalled_minutes(task, chrono::Utc::now(), false).or_else(|| {
                stall_marker_for_current_spell(task)
                    .then(|| minutes_since(progress_stamp(task), chrono::Utc::now()))
            }),
            lease: self.lease_of(&task.id).ok().flatten(),
            handover: self
                .latest_handoff(&task.id)
                .ok()
                .flatten()
                .map(|h| h.view()),
        }
    }

    /// Add an agent to the task and its message room.
    ///
    /// Re-adding an agent who was removed REVIVES the row rather than inserting a
    /// second one, so the primary key stays meaningful and a re-join does not
    /// lose the original `added_at`.
    pub fn add_task_agent(
        &self,
        task_id: &str,
        agent_id: &str,
        role: &str,
        now: &str,
    ) -> Result<(), StoreError> {
        self.add_task_agent_full(task_id, agent_id, role, None, "", "pending", now)
    }

    pub fn add_task_agent_full(
        &self,
        task_id: &str,
        agent_id: &str,
        role: &str,
        work_session_id: Option<&str>,
        scope: &str,
        status: &str,
        now: &str,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
            let thread: Option<String> = tx
                .query_row(
                    "SELECT thread_id FROM tasks WHERE id = ?1",
                    params![task_id],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(thread_id) = thread else {
                return Err(rusqlite::Error::QueryReturnedNoRows);
            };
            if matches!(status, "active" | "waiting" | "pending" | "offered") {
                // An upsert without an explicit session retains the old seat, including
                // when reviving a released member after that session was reused.
                let retained: Option<String> = if work_session_id.is_none() {
                    tx.query_row("SELECT work_session_id FROM task_agents WHERE task_id=?1 AND agent_id=?2",
                        params![task_id, agent_id], |r| r.get(0)).optional()?.flatten()
                } else { None };
                if let Some(session) = work_session_id.or(retained.as_deref())
                    && let Some(conflict) = session_conflict_on(&tx, task_id, session, true)? {
                    return Ok(Err(conflict));
                }
            }
            // One agent holds the lease: seating an active member demotes the
            // current one in the same transaction.
            if status == "active" {
                tx.execute(
                    "UPDATE task_agents SET status = 'waiting'
                     WHERE task_id = ?1 AND agent_id <> ?2 AND status IN ('active', 'offered')",
                    params![task_id, agent_id],
                )?;
            }
            tx.execute(
                &format!(
                    "INSERT INTO task_agents (task_id, agent_id, role, work_session_id, scope, status, added_at, removed_at,
                                              lease_token, lease_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL,
                             CASE WHEN ?6 = 'active' THEN {MINT_LEASE_TOKEN} END,
                             CASE WHEN ?6 = 'active' THEN ?7 END)
                     ON CONFLICT(task_id, agent_id) DO UPDATE SET
                         role = excluded.role,
                         work_session_id = COALESCE(excluded.work_session_id, task_agents.work_session_id),
                         scope = CASE WHEN excluded.scope <> '' THEN excluded.scope ELSE task_agents.scope END,
                         lease_token = CASE WHEN {HELD} OR excluded.status <> 'active'
                                       THEN task_agents.lease_token ELSE excluded.lease_token END,
                         lease_at = CASE WHEN {HELD} OR excluded.status <> 'active'
                                    THEN task_agents.lease_at ELSE excluded.lease_at END,
                         status = excluded.status,
                         removed_at = NULL"
                ),
                params![task_id, agent_id, role, work_session_id, scope, status, now],
            )?;
            // Membership on the task IS membership in its room: an agent on the
            // task can always read and post to it.
            tx.execute(
                "INSERT OR REPLACE INTO board_participants (thread_id, actor_id, actor_kind)
                 VALUES (?1, ?2, 'agent')",
                params![thread_id, agent_id],
            )?;
            tx.commit()?;
            Ok(Ok(()))
        })?
    }

    /// Transfer the active work session lease on a task from one agent to another.
    /// Exactly one agent is "active" on a session at a time; others are "waiting".
    pub fn transfer_task_session_lease(
        &self,
        task_id: &str,
        from_agent_id: &str,
        to_agent_id: &str,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
            let target: Option<String> = tx.query_row(
                "SELECT work_session_id FROM task_agents WHERE task_id=?1 AND agent_id=?2 AND removed_at IS NULL",
                params![task_id,to_agent_id], |r| r.get(0),
            ).optional()?.flatten();
            if let Some(session) = target.as_deref() &&
                let Some(conflict) = session_conflict_on(&tx,task_id,session,true)? {
                return Ok(Err(conflict));
            }
            let now=chrono::Utc::now().to_rfc3339();
            transfer_lease_on(&tx,task_id,from_agent_id,to_agent_id,&now)?;
            if let Some(session) = target {
                tx.execute("UPDATE tasks SET reporting_session=?2,updated_at=?3 WHERE id=?1 AND status='in_progress'",
                    params![task_id,session,now])?;
            }
            tx.commit()?;
            Ok(Ok(()))
        })?
    }

    /// Open (non-terminal) tasks an agent is on, most recently updated first.
    pub fn open_tasks_of_agent(&self, agent_id: &str, limit: u32) -> Result<Vec<Task>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {TASK_COLUMNS} FROM tasks
                 WHERE status IN ('todo', 'in_progress', 'blocked', 'in_review')
                   AND EXISTS (
                        SELECT 1 FROM task_agents ta
                        WHERE ta.task_id = tasks.id AND ta.agent_id = ?1
                          AND ta.removed_at IS NULL
                          AND ta.status NOT IN ('done', 'withdrawn', 'released'))
                 ORDER BY updated_at DESC, id DESC
                 LIMIT ?2"
            ))?;
            let rows = stmt.query_map(params![agent_id, limit], task_from_row)?;
            rows.collect()
        })
    }

    /// The open task whose work session is `session_id`.
    pub fn open_task_of_session(&self, session_id: &str) -> Result<Option<Task>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {TASK_COLUMNS} FROM tasks
                 WHERE session_id = ?1 AND status IN ('todo', 'in_progress', 'blocked', 'in_review')
                 ORDER BY CASE status WHEN 'in_progress' THEN 0 WHEN 'in_review' THEN 1
                          WHEN 'blocked' THEN 2 ELSE 3 END, updated_at DESC, id DESC LIMIT 1"
            ))?;
            stmt.query_row(params![session_id], task_from_row)
                .optional()
        })
    }

    pub fn get_task_by_thread(&self, thread_id: &str) -> Result<Option<Task>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {TASK_COLUMNS} FROM tasks WHERE thread_id = ?1"
            ))?;
            stmt.query_row(params![thread_id], task_from_row).optional()
        })
    }

    pub fn set_task_requester(&self, task_id: &str, reply_to: &str) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "INSERT INTO task_requesters (task_id, reply_to) VALUES (?1, ?2)
                 ON CONFLICT(task_id) DO UPDATE SET reply_to = excluded.reply_to",
                params![task_id, reply_to],
            )?;
            Ok(())
        })
    }

    pub fn task_requester(&self, task_id: &str) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT reply_to FROM task_requesters WHERE task_id = ?1",
                params![task_id],
                |row| row.get(0),
            )
            .optional()
        })
    }

    /// Whether a board thread exists at all.
    pub fn thread_exists(&self, thread_id: &str) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM board_threads WHERE id = ?1)",
                params![thread_id],
                |row| row.get(0),
            )
        })
    }

    pub fn list_thread_participants(
        &self,
        thread_id: &str,
    ) -> Result<Vec<(String, String)>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT actor_id, actor_kind FROM board_participants
                 WHERE thread_id = ?1
                 ORDER BY actor_id",
            )?;
            let rows = stmt.query_map(params![thread_id], |row| Ok((row.get(0)?, row.get(1)?)))?;
            rows.collect()
        })
    }

    pub fn remove_task_agent(
        &self,
        task_id: &str,
        agent_id: &str,
        now: &str,
    ) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let removed = tx.execute(
                "UPDATE task_agents SET removed_at = ?3
                 WHERE task_id = ?1 AND agent_id = ?2 AND removed_at IS NULL",
                params![task_id, agent_id, now],
            )? == 1;
            // Leaving the task is leaving its room: a removed agent is no longer
            // woken by it or able to post to it.
            tx.execute(
                "DELETE FROM board_participants
                 WHERE thread_id = (SELECT thread_id FROM tasks WHERE id = ?1) AND actor_id = ?2",
                params![task_id, agent_id],
            )?;
            tx.commit()?;
            Ok(removed)
        })
    }

    /// The seat `agent_id` holds in `session_id`, if it holds one.
    pub fn seat_of(
        &self,
        agent_id: &str,
        session_id: &str,
    ) -> Result<Option<TaskAgent>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT task_id, agent_id, work_session_id, scope, status, role, added_at, removed_at
                 FROM task_agents
                 WHERE agent_id = ?1 AND work_session_id = ?2 AND removed_at IS NULL
                 ORDER BY added_at DESC LIMIT 1",
                params![agent_id, session_id],
                task_agent_from_row,
            )
            .optional()
        })
    }

    /// Every seat that is not finished or removed, across all tasks.
    pub fn live_task_seats(&self) -> Result<Vec<TaskAgent>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT task_id, agent_id, work_session_id, scope, status, role, added_at, removed_at
                 FROM task_agents
                 WHERE removed_at IS NULL
                   AND status NOT IN ('done', 'withdrawn', 'released')
                 ORDER BY task_id, added_at",
            )?;
            let rows = stmt.query_map([], task_agent_from_row)?;
            rows.collect()
        })
    }

    /// Mark one seat `released`: it no longer holds the turn. `false` when the
    /// seat was already finished or removed.
    pub fn release_task_agent_seat(
        &self,
        task_id: &str,
        agent_id: &str,
    ) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            Ok(conn.execute(
                "UPDATE task_agents SET status = 'released'
                 WHERE task_id = ?1 AND agent_id = ?2 AND removed_at IS NULL
                   AND status NOT IN ('done', 'withdrawn', 'released')",
                params![task_id, agent_id],
            )? == 1)
        })
    }

    /// Park the seat holding the turn: the user took the session back. `false`
    /// when the agent is not the active member.
    pub fn park_task_agent_seat(&self, task_id: &str, agent_id: &str) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            Ok(conn.execute(
                "UPDATE task_agents SET status = 'parked'
                 WHERE task_id = ?1 AND agent_id = ?2 AND removed_at IS NULL
                   AND status = 'active'",
                params![task_id, agent_id],
            )? == 1)
        })
    }

    /// The task roster, active members first.
    ///
    /// Includes removed members so the UI can show who worked on it; `removed_at`
    /// is how a caller tells them apart.
    pub fn list_task_agents(&self, task_id: &str) -> Result<Vec<TaskAgent>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT task_id, agent_id, work_session_id, scope, status, role, added_at, removed_at
                 FROM task_agents
                 WHERE task_id = ?1
                 ORDER BY (removed_at IS NULL) DESC, added_at",
            )?;
            let rows = stmt.query_map(params![task_id], |row| {
                Ok(TaskAgent {
                    task_id: row.get(0)?,
                    agent_id: row.get(1)?,
                    work_session_id: row.get(2)?,
                    scope: row.get(3)?,
                    status: row.get(4)?,
                    role: row.get(5)?,
                    added_at: row.get(6)?,
                    removed_at: row.get(7)?,
                })
            })?;
            rows.collect()
        })
    }

    /// Record that a task moved. Leaves `updated_at` alone: progress is not a
    /// change on the board and must not start a round.
    pub fn touch_task_progress(&self, task_id: &str, now: &str) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE tasks SET last_progress_at = ?2 WHERE id = ?1 AND status = 'in_progress'",
                params![task_id, now],
            )?;
            Ok(())
        })
    }

    /// Add paths a task has written to its owned set, so path conflicts see them.
    /// Leaves `updated_at` alone.
    pub fn add_owned_paths(
        &self,
        task_id: &str,
        paths: &[std::path::PathBuf],
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            let raw: Option<String> = conn
                .query_row(
                    "SELECT owned_paths_json FROM tasks WHERE id = ?1 AND status = 'in_progress'",
                    params![task_id],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(raw) = raw else { return Ok(()) };
            let mut owned: Vec<std::path::PathBuf> = serde_json::from_str(&raw).unwrap_or_default();
            let before = owned.len();
            for path in paths {
                if !owned.iter().any(|o| path.starts_with(o)) {
                    owned.push(path.clone());
                }
            }
            if owned.len() != before {
                conn.execute(
                    "UPDATE tasks SET owned_paths_json = ?2 WHERE id = ?1",
                    params![
                        task_id,
                        serde_json::to_string(&owned).unwrap_or_else(|_| "[]".into())
                    ],
                )?;
            }
            Ok(())
        })
    }

    /// Record activity in a worker session against the task it is reporting for.
    pub fn touch_session_progress(&self, session_id: &str, now: &str) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE tasks SET last_progress_at = ?2
                 WHERE session_id = ?1 AND reporting_session = ?1 AND status = 'in_progress'",
                params![session_id, now],
            )?;
            Ok(())
        })
    }

    /// Park the work a failed session was doing, so it can be retried or
    /// reassigned instead of sitting InProgress forever.
    ///
    /// A dispatched worker session that dies without calling
    /// `report_mission_task` leaves its task looking active. This is the one
    /// place that notices, so the board does not quietly accumulate work that
    /// nothing is doing. The notification marker is deliberately left
    /// undelivered: it is what surfaces the failure to Lead.
    /// Whether `session_id` reported a task (to done, review, blocked or failed)
    /// at or after `since`: such a turn ended with its report, not a stop.
    pub fn reported_since(&self, session_id: &str, since: &str) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM task_transitions tt JOIN tasks t ON t.id = tt.task_id
                 WHERE tt.at >= ?2 AND tt.actor IN ('complete', 'report', 'review')
                   AND (t.session_id = ?1 OR EXISTS(SELECT 1 FROM task_agents ta
                        WHERE ta.task_id = t.id AND ta.work_session_id = ?1)))",
                params![session_id, since],
                |r| r.get(0),
            )
        })
    }

    /// Tasks a usage limit blocked resume when their session runs again.
    pub fn resume_limit_blocked(&self, session_id: &str, now: &str) -> Result<usize, StoreError> {
        let mut resumed = 0;
        for task in self.list_tasks(Some(session_id), Some(&TaskStatus::Blocked))? {
            if !matches!(task.blocked_reason, Some(BlockedReason::Limit { .. })) {
                continue;
            }
            let mv = TaskMove::new(&[TaskStatus::Blocked], TaskStatus::InProgress, "system");
            let (_, _, moved) = self.transition_task(&task.id, now, mv, |t| {
                t.reporting_session = Some(session_id.to_string());
            })?;
            resumed += usize::from(moved);
        }
        Ok(resumed)
    }

    pub fn block_tasks_for_session(
        &self,
        session_id: &str,
        detail: &str,
        reason: BlockedReason,
        now: &str,
    ) -> Result<usize, StoreError> {
        if session_id.is_empty() {
            return Ok(0);
        }
        let stopped = match &reason {
            BlockedReason::Limit { .. } => "worker session hit a usage limit".to_string(),
            BlockedReason::SessionFailed { class: Some(class) } => {
                format!("worker session failed ({class})")
            }
            _ => "worker session failed".to_string(),
        };
        let message = if detail.trim().is_empty() {
            format!("{stopped} without reporting; retry or reassign")
        } else {
            format!("{stopped}: {detail}")
        };
        let tasks = self.list_tasks(Some(session_id), Some(&TaskStatus::InProgress))?;
        let mut parked = 0usize;
        for task in tasks {
            // Only the task this session was actually reporting for. A session id
            // reused across tasks must not park work someone else is doing.
            if task.reporting_session.as_deref() != Some(session_id) {
                continue;
            }
            let id = task.id.clone();
            let mv = TaskMove::new(&[TaskStatus::InProgress], TaskStatus::Blocked, "system")
                .because(reason.clone());
            if self
                .transition_task(&id, now, mv, |t| {
                    t.reporting_session = None;
                    let target = t.notification_target();
                    t.notifications.push(NotificationMarker {
                        target,
                        kind: "blocked".into(),
                        message: message.clone(),
                        delivered: false,
                        origin_reported: false,
                    });
                })
                .is_ok()
            {
                parked += 1;
            }
        }
        Ok(parked)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(id: &str) -> Task {
        Task::filed_by_human(
            id.into(),
            format!("Task {id}"),
            "do the thing".into(),
            format!("s-{id}"),
            0,
            "2026-01-01T00:00:00Z".into(),
        )
    }

    fn db() -> Store {
        Store::open_in_memory().unwrap()
    }

    #[test]
    fn limit_blocks_schedule_one_reset_resume_until_the_work_resumes() {
        let db = db();
        let session = "worker-limit";
        let mut t = task("limited-resume");
        t.session_id = session.into();
        t.status = TaskStatus::InProgress;
        t.reporting_session = Some(session.into());
        db.create_task(&t).unwrap();
        let reset = chrono::DateTime::parse_from_rfc3339("2026-01-01T02:00:00Z")
            .unwrap()
            .timestamp();
        let reason = BlockedReason::Limit {
            resets_at: Some(reset),
            profile: Some("opus-test".into()),
        };
        assert_eq!(
            db.block_tasks_for_session(session, "limited", reason.clone(), t.updated_at.as_str())
                .unwrap(),
            1
        );
        let rows = db.due_rows("limit_resume", "9999", 10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].key, "limit-resume:limited-resume");
        assert_eq!(rows[0].owner, session);
        assert_eq!(rows[0].subject, "limited-resume");
        assert_eq!(rows[0].due_at, "2026-01-01T02:00:00");
        assert_eq!(rows[0].payload["profile"], "opus-test");
        assert_eq!(rows[0].payload["resume_attempts"], 0);
        assert_eq!(
            db.resume_limit_blocked(session, "2026-01-01T01:00:00Z")
                .unwrap(),
            1
        );
        assert!(db.due_rows("limit_resume", "9999", 10).unwrap().is_empty());
        assert_eq!(
            db.block_tasks_for_session(session, "limited again", reason, "2026-01-01T01:01:00Z")
                .unwrap(),
            1
        );
        let rows = db.due_rows("limit_resume", "9999", 10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].payload["resume_attempts"], 0);
        assert_eq!(rows[0].created_at, "2026-01-01T01:01:00Z");
    }

    #[test]
    fn reopening_the_store_backfills_a_lost_limit_resume_wake() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snippet.db");
        let session = "worker-reopen";
        let reset = chrono::DateTime::parse_from_rfc3339("2026-01-01T02:00:00Z")
            .unwrap()
            .timestamp();
        {
            let db = Store::open(&path).unwrap();
            let mut t = task("limited-reopen");
            t.session_id = session.into();
            t.status = TaskStatus::InProgress;
            t.reporting_session = Some(session.into());
            db.create_task(&t).unwrap();
            assert_eq!(
                db.block_tasks_for_session(
                    session,
                    "limited",
                    BlockedReason::Limit {
                        resets_at: Some(reset),
                        profile: Some("opus-reopen".into()),
                    },
                    "2026-01-01T01:00:00Z",
                )
                .unwrap(),
                1
            );
            db.with_connection(|conn| {
                conn.execute("DELETE FROM due_rows WHERE kind='limit_resume'", [])
                    .map(|_| ())
            })
            .unwrap();
        }

        let reopened = Store::open(&path).unwrap();
        let rows = reopened.due_rows("limit_resume", "9999", 10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].key, "limit-resume:limited-reopen");
        assert_eq!(rows[0].owner, session);
        assert_eq!(rows[0].due_at, "2026-01-01T02:00:00");
        assert_eq!(rows[0].payload["profile"], "opus-reopen");
        assert_eq!(rows[0].payload["resume_attempts"], 0);
    }

    #[test]
    fn an_idle_session_has_no_limit_resume_wake() {
        let db = db();
        assert_eq!(
            db.block_tasks_for_session(
                "idle-worker",
                "limited",
                BlockedReason::Limit {
                    resets_at: Some(1),
                    profile: Some("opus-test".into()),
                },
                "2026-01-01T00:00:00Z",
            )
            .unwrap(),
            0
        );
        assert!(db.due_rows("limit_resume", "9999", 10).unwrap().is_empty());
    }

    /// A task's profile must survive both write paths.
    ///
    /// The column is written by two separate statements (`create_task`'s INSERT
    /// and `write_task`'s UPDATE) and read by a third. A column added to only one
    /// of them round-trips as `None`, which would silently drop the model the
    /// dispatcher chose — the task would run on the session's existing model with
    /// nothing reported.
    // Two independently opened handles model two desks on one SQLite file.
    #[test]
    fn session_assignment_is_exclusive_until_terminal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("check.db");
        let one = Store::open(&path).unwrap();
        let two = Store::open(&path).unwrap();
        let gate = std::sync::Barrier::new(2);
        let make = |id: &str| {
            let mut t = task(id);
            t.session_id = "worker".into();
            t
        };
        let (a, b) = std::thread::scope(|threads| {
            let a = threads.spawn(|| {
                gate.wait();
                one.create_task(&make("a"))
            });
            let b = threads.spawn(|| {
                gate.wait();
                two.create_task(&make("b"))
            });
            (a.join().unwrap(), b.join().unwrap())
        });
        let (id, later, refused) = match (a, b) {
            (Ok(()), Err(err)) => ("a", "b", err),
            (Err(err), Ok(())) => ("b", "a", err),
            other => panic!("expected exactly one reservation: {other:?}"),
        };
        assert!(
            matches!(refused, StoreError::SessionAssigned { ref task_id, .. } if task_id == id)
        );
        assert!(one.get_task(later).unwrap().is_none());
        let now = "2026-01-02T00:00:00Z";
        one.claim_task_for_dispatch(id, now).unwrap();
        one.move_task(id, TaskStatus::Blocked, "needs input", now)
            .unwrap();
        assert!(
            two.create_task(&make(later)).is_err(),
            "blocked is not finished"
        );
        one.move_task(id, TaskStatus::Done, "verified", now)
            .unwrap();
        two.create_task(&make(later)).unwrap();
        assert!(
            one.reopen_for_revision(id, now).is_err(),
            "an old ticket cannot steal the session from its successor"
        );
        assert_eq!(one.get_task(id).unwrap().unwrap().status, TaskStatus::Done);
    }

    #[test]
    fn a_live_collaborator_session_is_not_a_free_target_for_another_task() {
        let db = db();
        db.create_task(&task("first")).unwrap();
        db.create_task(&task("later")).unwrap();
        let now = "2026-01-02T00:00:00Z";
        agent(&db, "worker");
        db.add_task_agent_full(
            "first",
            "worker",
            "collaborator",
            Some("seat"),
            "",
            "waiting",
            now,
        )
        .unwrap();
        db.add_task_agent("later", "worker", "implementer", now)
            .unwrap();
        assert!(matches!(db.set_member_session("later", "worker", "seat"),
                    Err(StoreError::SessionAssigned { ref task_id, .. }) if task_id=="first"));
        assert!(matches!(
            db.update_task_in("later", now, |t| t.session_id = "seat".into()),
            Err(StoreError::SessionAssigned { .. })
        ));
        assert_eq!(db.get_task("later").unwrap().unwrap().session_id, "s-later");
        db.move_task("first", TaskStatus::Cancelled, "stop", now)
            .unwrap();
        db.set_member_session("later", "worker", "seat").unwrap();
    }

    #[test]
    fn a_rejected_live_turn_pass_preserves_holder_reporter_and_turn() {
        let db = db();
        let now = "2026-01-02T00:00:00Z";
        for id in ["one", "two"] {
            db.create_task(&task(id)).unwrap();
        }
        let t = db.claim_task_for_dispatch("one", now).unwrap();
        for id in ["a", "b"] {
            agent(&db, id);
        }
        db.add_task_agent_full(
            "one",
            "a",
            "implementer",
            Some(&t.session_id),
            "",
            "active",
            now,
        )
        .unwrap();
        db.add_task_agent_full(
            "one",
            "b",
            "collaborator",
            Some("seat-b"),
            "",
            "waiting",
            now,
        )
        .unwrap();
        let old_turn = db.open_turn("one", "a", &t.session_id, "", now).unwrap();
        let lease = db.current_lease("one").unwrap().unwrap();
        // A pre-upgrade task already targeted the other member's conversation.
        db.with_connection(|c| {
            c.execute("UPDATE tasks SET session_id='seat-b' WHERE id='two'", [])
        })
        .unwrap();
        let h = super::super::handoffs::Handover {
            id: "h".into(),
            task_id: "one".into(),
            from_agent: "a".into(),
            to_agent: "b".into(),
            done: "ready".into(),
            next: "review".into(),
            risks: String::new(),
            files: vec![],
            created_at: now.into(),
            acked_at: None,
        };
        assert!(
            crate::members::pass_turn(&db, &t, "b", &h, now)
                .err()
                .unwrap()
                .contains("two")
        );
        assert_eq!(db.current_lease("one").unwrap().unwrap(), lease);
        assert_eq!(db.open_turn_of("one").unwrap().unwrap().id, old_turn);
        assert!(db.latest_handoff("one").unwrap().is_none());
        assert_eq!(
            db.get_task("one").unwrap().unwrap().reporting_session,
            t.reporting_session
        );
        db.move_task("two", TaskStatus::Cancelled, "release", now)
            .unwrap();
        let passed = crate::members::pass_turn(&db, &t, "b", &h, now).unwrap();
        assert_eq!(passed.session, "seat-b");
        assert_eq!(db.current_lease("one").unwrap().unwrap().agent_id, "b");
        assert_eq!(
            db.open_turn_of("one").unwrap().unwrap().session_id,
            "seat-b"
        );
        assert_eq!(
            db.get_task("one")
                .unwrap()
                .unwrap()
                .reporting_session
                .as_deref(),
            Some("seat-b")
        );
        assert!(
            db.latest_handoff("one")
                .unwrap()
                .unwrap()
                .acked_at
                .is_some()
        );
    }

    #[test]
    fn checklist_blocker_and_failure_can_only_be_reported_by_the_new_turn_holder() {
        let db = db();
        let now = "2026-01-02T00:00:00Z";
        let task = task("tracked");
        db.create_task(&task).unwrap();
        let task = db.claim_task_for_dispatch(&task.id, now).unwrap();
        db.modify_task_state(&task.id, now, |state| {
            state.checklist =
                super::super::checklist::TaskChecklist::new(&["Ship the fix".into()], now).unwrap();
        })
        .unwrap();
        for agent_id in ["a", "b"] {
            agent(&db, agent_id);
        }
        db.add_task_agent_full(
            &task.id,
            "a",
            "implementer",
            Some(&task.session_id),
            "",
            "active",
            now,
        )
        .unwrap();
        db.add_task_agent_full(
            &task.id,
            "b",
            "collaborator",
            Some("seat-b"),
            "",
            "waiting",
            now,
        )
        .unwrap();
        db.open_turn(&task.id, "a", &task.session_id, "", now)
            .unwrap();
        let handover = super::super::handoffs::Handover {
            id: "report-handoff".into(),
            task_id: task.id.clone(),
            from_agent: "a".into(),
            to_agent: "b".into(),
            done: "Found the cause".into(),
            next: "Apply the fix".into(),
            risks: String::new(),
            files: vec![],
            created_at: now.into(),
            acked_at: None,
        };
        let passed = crate::members::pass_turn(&db, &task, "b", &handover, now).unwrap();
        let successor_task = db.get_task(&task.id).unwrap().unwrap();
        let successor_lease = db.current_lease(&task.id).unwrap().unwrap();

        let block =
            |session| db.block_reported_task(&task.id, now, Some(session), "No test device".into());
        let fail = |session| {
            db.complete_reported_task(
                &task.id,
                TaskStatus::Failed,
                TaskResult::default(),
                now,
                Some(session),
                None,
            )
        };
        // These calls start at the transactional write, modelling a worker that
        // already passed its old preflight just before the handoff committed.
        for late in [block(&task.session_id), fail(&task.session_id)] {
            assert!(
                matches!(late, Err(StoreError::InvalidInput(ref s)) if s.contains("currently assigned work session"))
            );
        }
        assert_eq!(db.get_task(&task.id).unwrap().unwrap(), successor_task);
        assert_eq!(
            db.current_lease(&task.id).unwrap().unwrap(),
            successor_lease
        );

        let blocked = block(&passed.session).unwrap();
        assert_eq!(blocked.status, TaskStatus::Blocked);
        assert_eq!(blocked.blocked_reason, Some(BlockedReason::WorkerReport));
        assert_eq!(fail(&passed.session).unwrap().status, TaskStatus::Failed);
        let checklist = db.task_state(&task.id).unwrap().unwrap().checklist;
        assert_eq!(
            checklist.items[0].status,
            super::super::checklist::ChecklistStatus::Pending
        );
    }

    #[test]
    fn deferred_follow_up_reserves_the_slot_without_locking_out_a_returning_handoff() {
        let db = db();
        let now = "2026-01-02T00:00:00Z";
        let first = task("first");
        db.create_task(&first).unwrap();
        let first = db.claim_task_for_dispatch(&first.id, now).unwrap();
        for id in ["a", "b"] {
            agent(&db, id);
        }
        db.add_task_agent_full("first", "a", "implementer", Some(&first.session_id), "", "active", now).unwrap();
        db.add_task_agent_full("first", "b", "collaborator", Some("seat-b"), "", "waiting", now).unwrap();
        db.open_turn("first", "a", &first.session_id, "", now).unwrap();

        let mut next = task("next");
        next.session_id = first.session_id.clone();
        next.status = TaskStatus::Blocked;
        next.blocked_reason = Some(BlockedReason::Dependency);
        db.create_deferred_task_follow_up(&next, &[], &Default::default(), "first").unwrap();
        let pass = |from: &str, to: &str| crate::members::pass_turn(
            &db,
            &db.get_task("first").unwrap().unwrap(),
            to,
            &super::super::handoffs::Handover {
                id: format!("handoff-{from}"),
                task_id: "first".into(),
                from_agent: from.into(),
                to_agent: to.into(),
                done: "checks".into(),
                next: "continue".into(),
                risks: String::new(),
                files: vec![],
                created_at: now.into(),
                acked_at: None,
            },
            now,
        );

        assert_eq!(pass("a", "b").unwrap().session, "seat-b");
        assert_eq!(db.claim_task_for_dispatch("next", now).unwrap().status, TaskStatus::Blocked);
        let mut unrelated = task("unrelated");
        unrelated.session_id = first.session_id.clone();
        assert!(matches!(db.create_task(&unrelated), Err(StoreError::SessionAssigned { .. })));
        assert_eq!(pass("b", "a").unwrap().session, first.session_id);
        assert_eq!(db.get_task("first").unwrap().unwrap().reporting_session.as_deref(),
                   Some(first.session_id.as_str()));
        assert_eq!(db.current_lease("first").unwrap().unwrap().agent_id, "a");
        assert_eq!(db.open_turn_of("first").unwrap().unwrap().session_id, first.session_id);

        db.complete_task("first", TaskStatus::Done, TaskResult::default(), now).unwrap();
        assert_eq!(db.unblock_ready_tasks(now).unwrap(), vec!["next"]);
        assert!(matches!(db.create_task(&unrelated),
                    Err(StoreError::SessionAssigned { ref task_id, .. }) if task_id == "next"));
        assert_eq!(db.claim_task_for_dispatch("next", now).unwrap().reporting_session,
                   Some(first.session_id));
    }

    #[test]
    fn legacy_queued_tasks_wait_for_the_current_sessions_verdict() {
        let db = db();
        let now = "2026-01-02T00:00:00Z";
        db.create_task(&task("first")).unwrap();
        db.create_task(&task("later")).unwrap();
        // Simulate pre-upgrade rows. Never delete or move such work silently.
        db.with_connection(|c| {
            c.execute("UPDATE tasks SET session_id='s-first' WHERE id='later'", [])
        })
        .unwrap();
        assert!(
            db.claim_task_for_dispatch_with_attempt("first", now)
                .unwrap()
                .1
                .is_some()
        );
        db.update_task_in("first", now, |t| t.status = TaskStatus::InReview)
            .unwrap();
        let (t, attempt) = db
            .claim_task_for_dispatch_with_attempt("later", now)
            .unwrap();
        assert_eq!(t.status, TaskStatus::Todo);
        assert!(attempt.is_none());
        assert_eq!(
            db.open_task_of_session("s-first").unwrap().unwrap().id,
            "first"
        );
        db.move_task("first", TaskStatus::Done, "accepted", now)
            .unwrap();
        assert!(
            db.claim_task_for_dispatch_with_attempt("later", now)
                .unwrap()
                .1
                .is_some()
        );
    }

    #[test]
    fn a_tasks_profile_survives_create_and_update() {
        let db = db();

        // Absent by default: an ordinary task must not acquire a model.
        let plain = task("t-plain");
        assert_eq!(plain.profile, None);
        db.create_task(&plain).unwrap();
        assert_eq!(
            db.get_task("t-plain").unwrap().unwrap().profile,
            None,
            "a task filed without a profile must stay model-agnostic"
        );

        // Set at creation.
        let mut routed = task("t-routed");
        routed.profile = Some("xai".into());
        db.create_task(&routed).unwrap();
        assert_eq!(
            db.get_task("t-routed").unwrap().unwrap().profile.as_deref(),
            Some("xai"),
            "the INSERT must carry the profile"
        );

        // And preserved across an unrelated update, which rewrites every column.
        let updated = db
            .update_task_in("t-routed", "2026-01-02T00:00:00Z", |t| {
                t.title = "renamed".into();
            })
            .unwrap();
        assert_eq!(updated.profile.as_deref(), Some("xai"));
        assert_eq!(
            db.get_task("t-routed").unwrap().unwrap().profile.as_deref(),
            Some("xai"),
            "the UPDATE must carry the profile, not clear it"
        );
    }

    #[test]
    fn creating_a_task_creates_its_message_room() {
        let db = db();
        db.create_task(&task("t1")).unwrap();

        let thread: String = db
            .with_connection(|conn| {
                conn.query_row(
                    "SELECT scope || '|' || COALESCE(subject_id,'') FROM board_threads
                     WHERE id = ?1",
                    params![Task::thread_for("t1")],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(thread, "task|t1", "the room must be scoped to the task");

        // The creator is a participant, so the room has an audience immediately.
        let participants: i64 = db
            .with_connection(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM board_participants WHERE thread_id = ?1",
                    params![Task::thread_for("t1")],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(participants, 1);
    }

    #[test]
    fn a_task_room_survives_an_event_append() {
        // `append_event` also INSERT OR IGNOREs the thread row with scope
        // 'system'. This proves the task's own metadata is not overwritten.
        let db = db();
        db.create_task(&task("t1")).unwrap();
        db.append_event(&crate::coordination::types::CoordinationEvent {
            event_id: "e1".into(),
            thread_id: Task::thread_for("t1"),
            partition_key: format!("thread:{}", Task::thread_for("t1")),
            sequence: 0,
            event_type: "message.posted".into(),
            actor_kind: "human".into(),
            actor_id: "local".into(),
            payload_version: 1,
            payload: serde_json::json!({"body": "hello"}),
            causation_id: None,
            correlation_id: None,
            idempotency_key: "k1".into(),
            created_at: "2026-01-01T00:00:01Z".into(),
        })
        .unwrap();

        let scope: String = db
            .with_connection(|conn| {
                conn.query_row(
                    "SELECT scope FROM board_threads WHERE id = ?1",
                    params![Task::thread_for("t1")],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(scope, "task", "appending must not reset the room's scope");
    }

    #[test]
    fn blockers_are_read_from_the_reverse_edge() {
        let db = db();
        db.create_task(&task("a")).unwrap();
        db.create_task(&task("b")).unwrap();
        db.link_tasks(&TaskLink {
            from_task_id: "a".into(),
            to_task_id: "b".into(),
            kind: TaskLinkKind::Blocks,
            created_at: "2026-01-01T00:00:00Z".into(),
        })
        .unwrap();

        // "a blocks b" means b is blocked BY a.
        assert_eq!(db.blockers_of("b").unwrap(), vec!["a".to_string()]);
        assert!(db.blockers_of("a").unwrap().is_empty());
        // Both directions are visible from either end.
        assert_eq!(db.task_links("a").unwrap().len(), 1);
        assert_eq!(db.task_links("b").unwrap().len(), 1);
    }

    #[test]
    fn re_adding_an_agent_revives_the_roster_row() {
        let db = db();
        db.create_task(&task("t1")).unwrap();
        db.create_agent(&crate::coordination::types::Agent {
            id: "a1".into(),
            display_name: "Ada".into(),
            handle: "ada".into(),
            kind: crate::coordination::types::AgentKind::Worker,
            status: crate::coordination::types::AgentStatus::Active,
            capabilities: vec![],
        })
        .unwrap();

        db.add_task_agent("t1", "a1", "implementer", "2026-01-01T00:00:00Z")
            .unwrap();
        db.remove_task_agent("t1", "a1", "2026-01-01T00:01:00Z")
            .unwrap();
        assert_eq!(
            db.list_task_agents("t1").unwrap()[0].removed_at.is_some(),
            true
        );

        db.add_task_agent("t1", "a1", "reviewer", "2026-01-01T00:02:00Z")
            .unwrap();
        let roster = db.list_task_agents("t1").unwrap();
        assert_eq!(roster.len(), 1, "a re-join must revive, not duplicate");
        assert_eq!(roster[0].role, "reviewer");
        assert_eq!(roster[0].removed_at, None);
    }

    #[test]
    fn moving_by_hand_keeps_the_lifecycle_rules() {
        let db = db();
        db.create_task(&task("t1")).unwrap();

        let done = db
            .move_task("t1", TaskStatus::Done, "shipped", "2026-01-02T00:00:00Z")
            .unwrap();
        assert_eq!(done.completed_at.as_deref(), Some("2026-01-02T00:00:00Z"));
        assert_eq!(done.result.unwrap().summary, "shipped");

        assert!(matches!(
            db.move_task("t1", TaskStatus::InProgress, "", "2026-01-03T00:00:00Z"),
            Err(StoreError::InvalidTransition { .. })
        ));
        assert!(matches!(
            db.move_task("t1", TaskStatus::Blocked, "", "2026-01-03T00:00:00Z"),
            Err(StoreError::AlreadyTerminal { .. })
        ));

        let reopened = db
            .move_task("t1", TaskStatus::Todo, "", "2026-01-03T00:00:00Z")
            .unwrap();
        assert_eq!(reopened.status, TaskStatus::Todo);
        assert_eq!(reopened.completed_at, None, "no stale completion time");
        assert_eq!(reopened.result, None);
    }

    #[test]
    fn progress_signals_stamp_the_stall_clock_without_touching_updated_at() {
        let db = db();
        db.create_task(&task("t1")).unwrap();
        assert_eq!(db.get_task("t1").unwrap().unwrap().last_progress_at, None);
        db.claim_task_for_dispatch("t1", "2026-01-01T00:00:01Z")
            .unwrap();
        let get = || db.get_task("t1").unwrap().unwrap();
        assert_eq!(
            get().last_progress_at.as_deref(),
            Some("2026-01-01T00:00:01Z"),
            "claiming starts the clock"
        );

        db.set_task_work_plan(
            "t1",
            &[WorkStep {
                step: "a".into(),
                status: "pending".into(),
            }],
        )
        .unwrap();
        let after_plan = get().last_progress_at.unwrap();
        assert_ne!(after_plan, "2026-01-01T00:00:01Z");
        db.touch_session_progress("s-t1", "2030-01-01T00:00:00Z")
            .unwrap();
        assert_eq!(
            get().last_progress_at.as_deref(),
            Some("2030-01-01T00:00:00Z")
        );
        db.set_task_work_plan(
            "t1",
            &[WorkStep {
                step: "a".into(),
                status: "pending".into(),
            }],
        )
        .unwrap();
        assert_eq!(
            get().last_progress_at.as_deref(),
            Some("2030-01-01T00:00:00Z"),
            "an unchanged plan is not progress"
        );
        db.touch_session_progress("other", "2031-01-01T00:00:00Z")
            .unwrap();
        assert_eq!(
            get().last_progress_at.as_deref(),
            Some("2030-01-01T00:00:00Z")
        );
        assert_eq!(get().updated_at, "2026-01-01T00:00:01Z");

        let post = |actor: &str, key: &str| crate::coordination::types::CoordinationEvent {
            event_id: key.into(),
            thread_id: Task::thread_for("t1"),
            partition_key: format!("thread:{}", Task::thread_for("t1")),
            sequence: 0,
            event_type: "message.posted".into(),
            actor_kind: actor.into(),
            actor_id: "a".into(),
            payload_version: 1,
            payload: serde_json::json!({"body": "x"}),
            causation_id: None,
            correlation_id: None,
            idempotency_key: key.into(),
            created_at: "2032-01-01T00:00:00Z".into(),
        };
        db.append_event(&post("human", "k1")).unwrap();
        assert_eq!(
            get().last_progress_at.as_deref(),
            Some("2030-01-01T00:00:00Z"),
            "a human post is not worker progress"
        );
        db.append_event(&post("agent", "k2")).unwrap();
        assert_eq!(
            get().last_progress_at.as_deref(),
            Some("2032-01-01T00:00:00Z")
        );
    }

    #[test]
    fn written_files_become_owned_paths_without_widening_what_is_covered() {
        let db = db();
        db.create_task(&task("t1")).unwrap();
        db.add_owned_paths("t1", &["/w/a.rs".into()]).unwrap();
        assert!(
            db.get_task("t1").unwrap().unwrap().owned_paths.is_empty(),
            "only in-progress work owns paths"
        );
        db.claim_task_for_dispatch("t1", "2026-01-01T00:00:01Z")
            .unwrap();
        db.add_owned_paths(
            "t1",
            &["/w/src".into(), "/w/src/b.rs".into(), "/w/a.rs".into()],
        )
        .unwrap();
        let owned = db.get_task("t1").unwrap().unwrap().owned_paths;
        assert_eq!(
            owned,
            vec![std::path::PathBuf::from("/w/src"), "/w/a.rs".into()]
        );
        let mut other = task("t2");
        other.session_id = "s2".into();
        db.create_task(&other).unwrap();
        assert_eq!(
            db.task_path_conflicts("t2", &["/w/src/c.rs".into()])
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn retry_takes_back_stuck_work_but_not_finished_work() {
        let db = db();
        db.create_task(&task("t1")).unwrap();
        db.claim_task_for_dispatch("t1", "2026-01-01T00:00:01Z")
            .unwrap();

        let retried = db.retry_task("t1", "2026-01-01T00:00:04Z").unwrap();
        assert_eq!(retried.status, TaskStatus::Todo);
        assert!(retried.notifications.iter().all(|n| n.kind != "stalled"));

        db.move_task(
            "t1",
            TaskStatus::Cancelled,
            "dropped",
            "2026-01-01T00:00:05Z",
        )
        .unwrap();
        assert!(matches!(
            db.retry_task("t1", "2026-01-01T00:00:06Z"),
            Err(StoreError::NotRetryable { .. })
        ));
    }

    #[test]
    fn cancelled_tombstone_blocks_stale_dispatch_and_report_until_manual_reopen() {
        let db = db();
        let now = "2026-01-01T00:00:01Z";
        db.create_task(&task("dropped")).unwrap();
        db.create_task(&task("untouched")).unwrap();
        db.claim_task_for_dispatch("dropped", now).unwrap();
        for id in ["dropped", "untouched"] {
            db.send_task_notice(("agent", "desk"), "worker", id, "task_brief", "work", now)
                .unwrap();
        }
        db.move_task("dropped", TaskStatus::Cancelled, "scope changed", now)
            .unwrap();
        for (actor, state) in [
            ("dispatch", TaskStatus::Todo),
            ("report", TaskStatus::Blocked),
            ("claim", TaskStatus::InProgress),
        ] {
            assert!(matches!(
                db.update_task_by("dropped", now, actor, |t| t.status = state),
                Err(StoreError::AlreadyTerminal { .. })
            ));
        }
        let dropped = db.get_task("dropped").unwrap().unwrap();
        assert_eq!(dropped.status, TaskStatus::Cancelled);
        assert!(dropped.reporting_session.is_none());
        assert_eq!(dropped.result.unwrap().summary, "scope changed");
        assert_eq!(
            db.get_task("untouched").unwrap().unwrap().status,
            TaskStatus::Todo
        );
        assert_eq!(
            db.move_task("dropped", TaskStatus::Todo, "explicitly reopened", now)
                .unwrap()
                .status,
            TaskStatus::Todo
        );
        let briefs: Vec<_> = db
            .list_pending_direct_deliveries(10, now)
            .unwrap()
            .into_iter()
            .filter(|p| p.recipient_kind == "session")
            .map(|p| p.event.payload["notice_task"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(briefs, ["untouched"]);
    }

    fn blocks(db: &Store, from: &str, to: &str) {
        db.link_tasks(&TaskLink {
            from_task_id: from.into(),
            to_task_id: to.into(),
            kind: TaskLinkKind::Blocks,
            created_at: "2026-01-01T00:00:00Z".into(),
        })
        .unwrap();
    }

    fn agent(db: &Store, id: &str) {
        db.create_agent(&crate::coordination::types::Agent {
            id: id.into(),
            display_name: id.into(),
            handle: id.into(),
            kind: crate::coordination::types::AgentKind::Worker,
            status: crate::coordination::types::AgentStatus::Active,
            capabilities: vec![],
        })
        .unwrap();
    }

    #[test]
    fn a_cancelled_blocker_releases_its_waiter_but_a_failed_one_holds() {
        let db = db();
        for id in ["cancelled", "failed", "after-cancel", "after-fail"] {
            let mut t = task(id);
            if id.starts_with("after") {
                t.status = TaskStatus::Blocked;
                t.blocked_reason = Some(BlockedReason::Dependency);
            }
            db.create_task(&t).unwrap();
        }
        blocks(&db, "cancelled", "after-cancel");
        blocks(&db, "failed", "after-fail");
        db.move_task(
            "cancelled",
            TaskStatus::Cancelled,
            "dropped",
            "2026-01-01T00:00:01Z",
        )
        .unwrap();
        db.move_task(
            "failed",
            TaskStatus::Failed,
            "broke",
            "2026-01-01T00:00:01Z",
        )
        .unwrap();

        assert_eq!(
            db.unblock_ready_tasks("2026-01-01T00:00:02Z").unwrap(),
            vec!["after-cancel".to_string()]
        );
        assert_eq!(
            db.get_task("after-fail").unwrap().unwrap().status,
            TaskStatus::Blocked
        );
    }

    #[test]
    fn only_dependency_blocks_release_when_dependencies_finish() {
        let db = db();
        db.create_task(&task("dep")).unwrap();
        let reasons = [
            ("waits", BlockedReason::Dependency),
            (
                "limited",
                BlockedReason::Limit {
                    resets_at: Some(1),
                    profile: None,
                },
            ),
            ("crashed", BlockedReason::SessionFailed { class: None }),
            ("parked", BlockedReason::DispatchFailed),
            ("held", BlockedReason::Manual),
        ];
        for (id, reason) in &reasons {
            let mut t = task(id);
            t.status = TaskStatus::Blocked;
            t.blocked_reason = Some(reason.clone());
            db.create_task(&t).unwrap();
            blocks(&db, "dep", id);
        }
        db.move_task("dep", TaskStatus::Done, "shipped", "2026-01-01T00:00:01Z")
            .unwrap();

        assert_eq!(
            db.unblock_ready_tasks("2026-01-01T00:00:02Z").unwrap(),
            vec!["waits".to_string()]
        );
        for (id, reason) in &reasons[1..] {
            let t = db.get_task(id).unwrap().unwrap();
            assert_eq!(t.status, TaskStatus::Blocked, "{id}");
            assert_eq!(t.blocked_reason.as_ref(), Some(reason), "{id}");
        }
    }

    #[test]
    fn retry_drops_cancelled_blockers_and_reoffers_a_withdrawn_worker() {
        let db = db();
        agent(&db, "a1");
        db.create_task(&task("gone")).unwrap();
        db.create_task(&task("kept")).unwrap();
        db.create_task(&task("waiter")).unwrap();
        db.add_task_agent_full(
            "waiter",
            "a1",
            "implementer",
            None,
            "",
            "offered",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        blocks(&db, "gone", "waiter");
        blocks(&db, "kept", "waiter");
        db.move_task(
            "gone",
            TaskStatus::Cancelled,
            "dropped",
            "2026-01-01T00:00:01Z",
        )
        .unwrap();
        db.move_task(
            "waiter",
            TaskStatus::Failed,
            "broke",
            "2026-01-01T00:00:02Z",
        )
        .unwrap();
        assert_eq!(
            db.list_task_agents("waiter").unwrap()[0].status,
            "withdrawn"
        );

        db.retry_task("waiter", "2026-01-01T00:00:03Z").unwrap();
        assert_eq!(db.blockers_of("waiter").unwrap(), vec!["kept".to_string()]);
        assert_eq!(db.list_task_agents("waiter").unwrap()[0].status, "offered");
    }

    #[test]
    fn finishing_settles_every_member_and_releases_the_lease() {
        for (status, active, rest) in [
            (TaskStatus::Done, "done", "done"),
            (TaskStatus::Cancelled, "withdrawn", "withdrawn"),
        ] {
            let db = db();
            for a in ["a1", "a2", "a3"] {
                agent(&db, a);
            }
            db.create_task(&task("t")).unwrap();
            db.add_task_agent_full(
                "t",
                "a1",
                "implementer",
                None,
                "",
                "active",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
            db.add_task_agent_full(
                "t",
                "a2",
                "reviewer",
                None,
                "",
                "waiting",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
            db.add_task_agent_full(
                "t",
                "a3",
                "reviewer",
                None,
                "",
                "pending",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
            assert!(db.lease_of("t").unwrap().is_some());
            db.move_task("t", status, "x", "2026-01-01T00:00:02Z")
                .unwrap();
            let roster = db.list_task_agents("t").unwrap();
            assert_eq!(
                roster.iter().find(|m| m.agent_id == "a1").unwrap().status,
                active
            );
            assert!(
                roster
                    .iter()
                    .filter(|m| m.agent_id != "a1")
                    .all(|m| m.status == "withdrawn"),
                "{rest}"
            );
            assert!(db.lease_of("t").unwrap().is_none());
        }
    }

    #[test]
    #[ignore = "replay probe: HYG_REPLAY_DB=<copy of a live db>"]
    fn replay_complete_task_on_a_db_copy() {
        let db = Store::open(std::env::var("HYG_REPLAY_DB").unwrap()).unwrap();
        agent(&db, "hyg-probe");
        db.create_task(&task("hyg-probe-task")).unwrap();
        db.add_task_agent_full(
            "hyg-probe-task",
            "hyg-probe",
            "implementer",
            None,
            "",
            "active",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        assert!(db.lease_of("hyg-probe-task").unwrap().is_some());
        db.move_task(
            "hyg-probe-task",
            TaskStatus::Done,
            "x",
            "2026-01-01T00:00:02Z",
        )
        .unwrap();
        assert_eq!(
            db.list_task_agents("hyg-probe-task").unwrap()[0].status,
            "done"
        );
        assert!(db.lease_of("hyg-probe-task").unwrap().is_none());
    }

    #[test]
    fn finishing_settles_an_unclaimed_offer() {
        let db = db();
        agent(&db, "a1");
        agent(&db, "a2");
        db.create_task(&task("t1")).unwrap();
        db.add_task_agent_full(
            "t1",
            "a1",
            "implementer",
            None,
            "",
            "offered",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        db.add_task_agent_full(
            "t1",
            "a2",
            "reviewer",
            None,
            "",
            "waiting",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        db.move_task("t1", TaskStatus::Done, "shipped", "2026-01-01T00:00:01Z")
            .unwrap();
        let roster = db.list_task_agents("t1").unwrap();
        let status = |id: &str| {
            roster
                .iter()
                .find(|m| m.agent_id == id)
                .unwrap()
                .status
                .clone()
        };
        assert_eq!(status("a1"), "done");
        assert_eq!(status("a2"), "withdrawn");
    }

    #[test]
    fn superseded_by_survives_create_and_update() {
        let db = db();
        let mut t = task("old");
        t.superseded_by = Some("seed".into());
        db.create_task(&t).unwrap();
        assert_eq!(
            db.get_task("old")
                .unwrap()
                .unwrap()
                .superseded_by
                .as_deref(),
            Some("seed")
        );
        db.update_task_in("old", "2026-01-01T00:00:01Z", |t| {
            t.superseded_by = Some("new".into())
        })
        .unwrap();
        assert_eq!(
            db.get_task("old")
                .unwrap()
                .unwrap()
                .superseded_by
                .as_deref(),
            Some("new")
        );
    }

    #[test]
    fn board_reason_names_why_a_task_waits() {
        let member = |status: &str| TaskAgent {
            task_id: "t".into(),
            agent_id: "a1".into(),
            work_session_id: None,
            scope: String::new(),
            status: status.into(),
            role: "implementer".into(),
            added_at: String::new(),
            removed_at: None,
        };
        let mut t = task("t");
        assert_eq!(
            board_reason(&t, &[member("offered")], &[], &[]).as_deref(),
            Some("offered")
        );
        assert_eq!(
            board_reason(&t, &[member("active")], &[], &["owner".into()]).as_deref(),
            Some("awaiting_paths")
        );
        assert_eq!(
            board_reason(&t, &[], &["dep".into()], &[]).as_deref(),
            Some("awaiting_dependency(dep)")
        );
        t.notify_once("offer_unclaimed", "no answer");
        assert_eq!(
            board_reason(&t, &[member("offered")], &[], &[]).as_deref(),
            Some("offer_stuck")
        );
        t.notifications.clear();
        t.notify_once(
            "blocked",
            "agent a1 is not taking work; activate it or move the lease",
        );
        assert_eq!(
            board_reason(&t, &[member("active")], &[], &[]).as_deref(),
            Some("awaiting_agent")
        );
        t.status = TaskStatus::InProgress;
        t.last_progress_at = Some(chrono::Utc::now().to_rfc3339());
        assert_eq!(
            board_reason(&t, &[member("active")], &[], &[]).as_deref(),
            Some("working")
        );
        t.last_progress_at = Some(chrono::Utc::now().to_rfc3339());
        assert_eq!(board_reason(&t, &[], &[], &[]).as_deref(), Some("working"));
        t.last_progress_at =
            Some((chrono::Utc::now() - chrono::Duration::minutes(25)).to_rfc3339());
        assert_eq!(board_reason(&t, &[], &[], &[]).as_deref(), Some("stalled"));
        t.status = TaskStatus::Blocked;
        t.dispatch_failures = 3;
        assert_eq!(
            board_reason(&t, &[], &[], &[]).as_deref(),
            Some("dispatch_failed")
        );
        t.status = TaskStatus::Done;
        assert_eq!(board_reason(&t, &[], &[], &[]), None);

        t.work_plan = vec![
            WorkStep {
                step: "read".into(),
                status: "done".into(),
            },
            WorkStep {
                step: "build".into(),
                status: "pending".into(),
            },
        ];
        assert_eq!(current_step(&t).as_deref(), Some("build"));
    }

    /// The cursor carries every sort key; without the priority, the page after
    /// a high-priority row skipped older rows of lower priority.
    #[test]
    fn pages_follow_board_order_without_skipping() {
        let db = db();
        for (id, created, priority) in [
            ("t1", "2026-01-01T00:00:01Z", 0),
            ("t2", "2026-01-01T00:00:02Z", 5),
            ("t3", "2026-01-01T00:00:03Z", 0),
        ] {
            let mut t = task(id);
            t.created_at = created.into();
            t.priority = priority;
            db.create_task(&t).unwrap();
        }
        let mut seen = Vec::new();
        let mut after: Option<(i64, String, String)> = None;
        loop {
            let page = db
                .list_tasks_page(
                    &TaskFilter::default(),
                    after.as_ref().map(|(p, c, i)| (*p, c.as_str(), i.as_str())),
                    1,
                )
                .unwrap();
            let Some(last) = page.last() else { break };
            after = Some((last.priority, last.created_at.clone(), last.id.clone()));
            seen.extend(page.into_iter().map(|t| t.id));
        }
        assert_eq!(seen, ["t2", "t1", "t3"]);
    }

    #[test]
    fn recent_pages_newest_update_first() {
        let db = db();
        for (id, updated) in [
            ("t1", "2026-01-01T00:00:03Z"),
            ("t2", "2026-01-01T00:00:01Z"),
            ("t3", "2026-01-01T00:00:02Z"),
        ] {
            let mut t = task(id);
            t.updated_at = updated.into();
            db.create_task(&t).unwrap();
        }
        let ids = |offset| -> Vec<String> {
            db.list_tasks_recent(&TaskFilter::default(), offset, 2)
                .unwrap()
                .into_iter()
                .map(|t| t.id)
                .collect()
        };
        assert_eq!(ids(0), ["t1", "t3"]);
        assert_eq!(ids(2), ["t2"]);
    }

    #[test]
    fn dependency_cycles_are_refused() {
        let db = db();
        for id in ["a", "b", "c"] {
            db.create_task(&task(id)).unwrap();
        }
        let blocks = |from: &str, to: &str| {
            db.link_tasks(&TaskLink {
                from_task_id: from.into(),
                to_task_id: to.into(),
                kind: TaskLinkKind::Blocks,
                created_at: "2026-01-01T00:00:00Z".into(),
            })
        };
        blocks("a", "b").unwrap();
        blocks("b", "c").unwrap();
        assert!(matches!(
            blocks("c", "a"),
            Err(StoreError::DependencyCycle { .. })
        ));
        assert!(matches!(
            blocks("a", "a"),
            Err(StoreError::DependencyCycle { .. })
        ));
    }

    #[test]
    fn a_removed_agent_leaves_the_room() {
        let db = db();
        db.create_task(&task("t1")).unwrap();
        db.create_agent(&crate::coordination::types::Agent {
            id: "a1".into(),
            display_name: "Ada".into(),
            handle: "ada".into(),
            kind: crate::coordination::types::AgentKind::Worker,
            status: crate::coordination::types::AgentStatus::Active,
            capabilities: vec![],
        })
        .unwrap();
        db.add_task_agent("t1", "a1", "implementer", "2026-01-01T00:00:00Z")
            .unwrap();
        db.remove_task_agent("t1", "a1", "2026-01-01T00:01:00Z")
            .unwrap();
        let members = db
            .list_thread_participants(&Task::thread_for("t1"))
            .unwrap();
        assert!(members.iter().all(|(id, _)| id != "a1"));
    }

    #[test]
    fn nested_paths_conflict() {
        let db = db();
        let mut owner = task("owner");
        owner.status = TaskStatus::InProgress;
        owner.owned_paths = vec!["/w/src".into()];
        db.create_task(&owner).unwrap();

        let inside = db
            .task_path_conflicts("other", &["/w/src/a.rs".into()])
            .unwrap();
        assert_eq!(inside.len(), 1);
        let around = db.task_path_conflicts("other", &["/w".into()]).unwrap();
        assert_eq!(around.len(), 1);
        let sibling = db
            .task_path_conflicts("other", &["/w/srcx".into()])
            .unwrap();
        assert!(sibling.is_empty(), "a shared name prefix is not nesting");
    }

    #[test]
    fn a_filtered_page_is_still_full() {
        let db = db();
        for i in 0..6 {
            let mut t = task(&format!("t{i}"));
            t.status = if i % 2 == 0 {
                TaskStatus::Todo
            } else {
                TaskStatus::Blocked
            };
            db.create_task(&t).unwrap();
        }
        // Filtering in SQL must fill the page; post-pagination filtering would
        // return 3 and look like the end of the list.
        let todos = db
            .list_tasks_page(
                &TaskFilter {
                    status: Some(TaskStatus::Todo),
                    ..Default::default()
                },
                None,
                10,
            )
            .unwrap();
        assert_eq!(todos.len(), 3);
        assert!(todos.iter().all(|t| t.status == TaskStatus::Todo));
    }

    #[test]
    fn task_session_lease_and_thread_participants() {
        let db = db();
        let t = task("t1");
        db.create_task(&t).unwrap();
        db.create_agent(&crate::coordination::types::Agent {
            id: "a1".into(),
            display_name: "Agent 1".into(),
            handle: "agent1".into(),
            kind: crate::coordination::types::AgentKind::Worker,
            status: crate::coordination::types::AgentStatus::Active,
            capabilities: vec![],
        })
        .unwrap();
        db.create_agent(&crate::coordination::types::Agent {
            id: "a2".into(),
            display_name: "Agent 2".into(),
            handle: "agent2".into(),
            kind: crate::coordination::types::AgentKind::Worker,
            status: crate::coordination::types::AgentStatus::Active,
            capabilities: vec![],
        })
        .unwrap();

        db.add_task_agent_full(
            "t1",
            "a1",
            "implementer",
            Some("session-1"),
            "backend migration",
            "active",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();

        db.add_task_agent_full(
            "t1",
            "a2",
            "reviewer",
            Some("session-1"),
            "code review",
            "waiting",
            "2026-01-01T00:00:01Z",
        )
        .unwrap();

        let participants = db.list_thread_participants(&t.thread_id).unwrap();
        assert!(
            participants
                .iter()
                .any(|(id, kind)| id == "a1" && kind == "agent")
        );
        assert!(
            participants
                .iter()
                .any(|(id, kind)| id == "a2" && kind == "agent")
        );

        let found_task = db.get_task_by_thread(&t.thread_id).unwrap().unwrap();
        assert_eq!(found_task.id, "t1");

        // Transfer lease from a1 to a2
        db.transfer_task_session_lease("t1", "a1", "a2").unwrap();

        let roster = db.list_task_agents("t1").unwrap();
        let a1 = roster.iter().find(|a| a.agent_id == "a1").unwrap();
        let a2 = roster.iter().find(|a| a.agent_id == "a2").unwrap();
        assert_eq!(a1.status, "waiting");
        assert_eq!(a2.status, "active");
    }

    #[test]
    fn list_open_tasks_filters_terminal_and_agent_in_sql() {
        let db = Store::open_in_memory().unwrap();
        for id in ["a1", "a2"] {
            db.create_agent(&crate::coordination::types::Agent {
                id: id.into(),
                display_name: id.into(),
                handle: id.into(),
                kind: crate::coordination::types::AgentKind::Worker,
                status: crate::coordination::types::AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        }
        let make = |id: &str, status: TaskStatus| {
            let mut t = Task::filed_by_human(
                id.into(),
                id.into(),
                "d".into(),
                format!("s-{id}"),
                0,
                "2026-01-01T00:00:00Z".into(),
            );
            t.status = status;
            db.create_task(&t).unwrap();
        };
        make("open-a1", TaskStatus::InProgress);
        make("done-a1", TaskStatus::Done);
        make("open-a2", TaskStatus::Blocked);
        db.add_task_agent_full(
            "open-a1",
            "a1",
            "impl",
            None,
            "",
            "active",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        db.add_task_agent_full(
            "done-a1",
            "a1",
            "impl",
            None,
            "",
            "active",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        db.add_task_agent_full(
            "open-a2",
            "a2",
            "impl",
            None,
            "",
            "active",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();

        let a1_open: Vec<_> = db
            .list_open_tasks(Some("a1"))
            .unwrap()
            .into_iter()
            .map(|t| t.id)
            .collect();
        assert_eq!(a1_open, vec!["open-a1"]);

        let all_open: Vec<_> = db
            .list_open_tasks(None)
            .unwrap()
            .into_iter()
            .map(|t| t.id)
            .collect();
        assert_eq!(all_open, vec!["open-a1", "open-a2"]);
    }

    #[test]
    fn open_tasks_of_agent_excludes_done_withdrawn_and_released_seats() {
        let db = Store::open_in_memory().unwrap();
        db.create_agent(&crate::coordination::types::Agent {
            id: "a1".into(),
            display_name: "Agent 1".into(),
            handle: "agent1".into(),
            kind: crate::coordination::types::AgentKind::Worker,
            status: crate::coordination::types::AgentStatus::Active,
            capabilities: vec![],
        })
        .unwrap();
        for (id, seat_status) in [
            ("t-active", "active"),
            ("t-waiting", "waiting"),
            ("t-done", "done"),
            ("t-withdrawn", "withdrawn"),
            ("t-released", "released"),
        ] {
            let mut task = Task::filed_by_human(
                id.into(),
                format!("Task {id}"),
                "desc".into(),
                format!("s-{id}"),
                0,
                "2026-01-01T00:00:00Z".into(),
            );
            task.status = TaskStatus::InProgress;
            db.create_task(&task).unwrap();
            db.add_task_agent_full(
                id,
                "a1",
                "implementer",
                Some(&format!("seat-{id}")),
                "",
                seat_status,
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        }
        let open: Vec<String> = db
            .open_tasks_of_agent("a1", 8)
            .unwrap()
            .into_iter()
            .map(|t| t.id)
            .collect();
        assert_eq!(open, vec!["t-waiting".to_string(), "t-active".to_string()]);
    }
}
