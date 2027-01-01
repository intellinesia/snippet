//! SQLite-backed coordination control plane.
//!
//! This module is the agent-facing half of the store: the agent directory,
//! the board, tasks, and direct messages. The connection handle and schema live
//! in [`crate::store`], which is the general-purpose database for the whole
//! device — sessions and conversations use the same handle without being
//! coordination concepts.

mod agents;
mod asks;
pub mod attention;
pub(crate) mod blockers;
pub mod board;
pub(crate) mod catch_up;
pub mod checklist;
pub(crate) mod checklist_notice;
mod consumed;
pub mod direct;
mod events;
pub mod groups;
pub mod handoffs;
pub mod last_message;
pub(crate) mod lead_digest;
pub mod typed;
pub use last_message::LastMessage;
pub mod desk_fallbacks;
pub mod desk_inbox;
pub mod due;
pub mod followups;
pub mod loose_ends;
pub mod turns;
pub use turns::SessionMember;
mod identity;
pub mod leases;
pub mod obligations;
pub mod origin;
pub mod reach;
pub mod schema;
pub mod slots;
mod task_state;
mod tasks;
pub(crate) mod timers;
pub mod types;
pub mod unread;
pub mod unsend;

pub use crate::store::{Store, StoreError};
pub use agents::AgentRemoval;
pub use blockers::{BLOCKER, BLOCKER_ESCALATED};
pub use board::{
    ALL_AGENTS, BoardEntry, BoardEntryKind, BoardGroup, BoardGrouping, BoardQuery, NewBoardEntry,
};
pub use consumed::envelope_consumed;
pub use direct::{
    DirectThreadSummary, InboxEntry, InboxKind, InboxQuery, LOCAL_HUMAN_ID, OwedReply,
    PendingDirectMessage, actor_ref, direct_thread_id,
};
pub use groups::{
    GROUP_ROUND_ACK_SECONDS, GroupMember, GroupReceipt, GroupReceiptState, GroupReceipts,
    GroupRole, GroupRound, GroupSummary, HumanReceipt,
};
pub use identity::{AgentHome, IdentityError};
pub use task_state::{Decision, PendingReport, StatePatch, TaskState, VerifyMethod, VerifyMode};
pub use tasks::{
    ALL_STATUSES, BlockedReason, HandoffMode, NotificationMarker, OPEN_STATUSES, Task, TaskAgent,
    TaskFilter, TaskHandoff, TaskLink, TaskLinkKind, TaskMove, TaskResult, TaskStatus,
    TaskSubStatus, WorkStep, offer_marker, plan_counts, progress_stamp,
    stall_marker_for_current_spell, stall_threshold_minutes, stalled_minutes,
};

/// The built-in general coding agent. Lead dispatches to it unless a
/// user names another agent, so the id is a fixed constant rather than something
/// each creator picks — "the default worker" has to be a stable address.
pub const SNIPPET_AGENT_ID: &str = "snippet";

/// Directory holding durable agent homes, derived from the Lead root so
/// every caller (daemon, tools, tests with an injected root) agrees on the path.
/// `agents_root(parent_of(~/.snippet/lead))` == `~/.snippet/agents`.
pub fn agents_root(lead_root: &std::path::Path) -> std::path::PathBuf {
    lead_root
        .parent()
        .map(|home| home.join("agents"))
        .unwrap_or_else(|| crate::config::snippet_home().join("agents"))
}
