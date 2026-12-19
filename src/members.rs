//! Seating agents on a task and passing the turn between them.
//!
//! Each member works from its own conversation (its identity, model, memory and
//! cache) in the task's one worktree, and they meet in the task's room. Only the
//! member holding the turn changes files.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::{Command, Stdio};

use crate::coordination::handoffs::Handover;
use crate::coordination::{Task, TaskAgent};
use crate::store::Store;

/// Above this many dirty paths a snapshot stops hashing and notes the paths only.
const MAX_HASHED_PATHS: usize = 5000;

#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Snapshot {
    pub head: String,
    pub files: BTreeMap<String, String>,
}

fn git(workspace: &Path, args: &[&str]) -> Option<String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(workspace)
        .args(args)
        .stderr(Stdio::null())
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

/// What the worktree holds beyond HEAD. Hashes are taken so an edit to a file that
/// was already dirty still counts, which a plain `git status` can't show.
pub fn snapshot(workspace: &Path) -> Snapshot {
    let Some(head) = git(workspace, &["rev-parse", "HEAD"]) else {
        return Snapshot::default();
    };
    let status = git(workspace, &["status", "--porcelain=v1", "-z", "-uall"]).unwrap_or_default();
    let mut paths: Vec<String> = Vec::new();
    let mut parts = status.split('\0').filter(|p| !p.is_empty());
    while let Some(entry) = parts.next() {
        let Some(path) = entry.get(3..) else { continue };
        if entry.starts_with('R') || entry.starts_with('C') {
            let _ = parts.next();
        }
        if !path.starts_with(".snippet/") {
            paths.push(path.to_string());
        }
    }
    let mut files = BTreeMap::new();
    let hashable = paths.len() <= MAX_HASHED_PATHS;
    for path in paths {
        let full = workspace.join(&path);
        let hash = if !full.exists() {
            "deleted".to_string()
        } else if hashable && full.is_file() {
            git(workspace, &["hash-object", "--", &path])
                .map(|h| h.trim().to_string())
                .unwrap_or_default()
        } else {
            "dirty".to_string()
        };
        files.insert(path, hash);
    }
    Snapshot {
        head: head.trim().to_string(),
        files,
    }
}

pub fn task_workspace(store: &Store, task: &Task) -> Option<std::path::PathBuf> {
    // A task may name its session by its `.json` state path.
    [
        Some(task.session_id.as_str()),
        task.reporting_session.as_deref(),
    ]
    .into_iter()
    .flatten()
    .flat_map(|id| [id, id.strip_suffix(".json").unwrap_or(id)])
    .find_map(|id| store.get_session_row(id).ok().flatten())
    .map(|row| std::path::PathBuf::from(row.workspace))
    .filter(|p| !p.as_os_str().is_empty())
}

/// The conversation holding the turn on a task.
pub fn working_session(store: &Store, task: &Task) -> String {
    store
        .list_task_agents(&task.id)
        .unwrap_or_default()
        .into_iter()
        .find(|m| m.status == "active" && m.removed_at.is_none())
        .and_then(|m| m.work_session_id)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| task.session_id.clone())
}

/// Who's in the room, for a member being woken. Empty until a task has seats.
pub fn room_line(roster: &[TaskAgent]) -> String {
    let live: Vec<&TaskAgent> = roster.iter().filter(|m| m.removed_at.is_none()).collect();
    if !live
        .iter()
        .any(|m| m.work_session_id.as_deref().is_some_and(|s| !s.is_empty()))
    {
        return String::new();
    }
    let members: Vec<String> = live
        .iter()
        .map(|m| {
            if m.status == "active" {
                format!("{} ({}, holds the turn)", m.agent_id, m.role)
            } else {
                format!("{} ({})", m.agent_id, m.role)
            }
        })
        .collect();
    format!("members: {}", members.join("; "))
}

/// Starts the record of who changed what. Called when work is dispatched, so the
/// first member's changes are measured from there rather than from a commit
/// that may already have uncommitted work on top of it.
pub fn open_first_turn(store: &Store, task: &Task, workspace: &Path, now: &str) {
    if store
        .list_turns(&task.id)
        .map(|t| !t.is_empty())
        .unwrap_or(true)
    {
        return;
    }
    let holder = store
        .list_task_agents(&task.id)
        .unwrap_or_default()
        .into_iter()
        .find(|m| m.status == "active" && m.removed_at.is_none());
    let Some(holder) = holder else { return };
    let session = holder
        .work_session_id
        .as_deref()
        .unwrap_or(&task.session_id);
    if holder.work_session_id.is_none() {
        let _ = store.set_member_session(&task.id, &holder.agent_id, session);
    }
    let snap = serde_json::to_string(&snapshot(workspace)).unwrap_or_default();
    let _ = store.open_turn(&task.id, &holder.agent_id, session, &snap, now);
}

/// Files changed since the task was dispatched, not counting what was already
/// uncommitted then. `None` when the task has no record yet.
pub fn changed_since_dispatch(store: &Store, task: &Task, workspace: &Path) -> Option<Vec<String>> {
    let turns = store.list_turns(&task.id).ok()?;
    if turns.is_empty() {
        return None;
    }
    let mut files: Vec<String> = Vec::new();
    for turn in &turns {
        if turn.ended_at.is_some() {
            files.extend(turn.files.iter().cloned());
        } else {
            files.extend(attributed(store, turn, workspace).0);
        }
    }
    files.sort();
    files.dedup();
    Some(files)
}

/// What this turn's agent did, which a diff of the workspace alone can't say: other
/// people commit to the same checkout, and an agent may commit from a worktree it
/// made. A hash or path the agent merely saw proves nothing, as `git log` shows
/// everyone's. So a commit needs its subject in the agent's own call or git's
/// `[branch abc1234]` output, and an uncommitted edit needs its path in a call.
fn attributed(
    store: &Store,
    turn: &crate::coordination::turns::Turn,
    workspace: &Path,
) -> (Vec<String>, Vec<String>) {
    let from: Snapshot = serde_json::from_str(&turn.snapshot).unwrap_or_default();
    let seen = |needle: &str, calls_only: bool| {
        store
            .session_mentions(&turn.session_id, &turn.started_at, needle, calls_only)
            .unwrap_or(false)
    };
    let now = snapshot(workspace);
    let mut files: Vec<String> = from
        .files
        .keys()
        .chain(now.files.keys())
        .filter(|path| from.files.get(*path) != now.files.get(*path) && seen(path, true))
        .cloned()
        .collect();
    let mut commits: Vec<(String, String)> = Vec::new();
    if !from.head.is_empty() {
        let since = format!("--since={}", turn.started_at);
        let range = format!("{}..HEAD", from.head);
        let listed = git(workspace, &["worktree", "list", "--porcelain"]).unwrap_or_default();
        let checkouts = listed
            .lines()
            .filter_map(|l| l.strip_prefix("worktree "))
            .map(Path::new);
        for checkout in checkouts.chain(std::iter::once(workspace)) {
            let log = git(
                checkout,
                &[
                    "log",
                    "-n",
                    "200",
                    &since,
                    "--format=%H%x09%h%x09%s",
                    &range,
                ],
            )
            .unwrap_or_default();
            for line in log.lines() {
                let mut parts = line.splitn(3, '\t');
                let (Some(full), Some(short), Some(subject)) =
                    (parts.next(), parts.next(), parts.next())
                else {
                    continue;
                };
                if commits.iter().all(|(seen, _)| seen != full)
                    && (seen(subject, true) || seen(&format!("{short}] "), false))
                {
                    commits.push((full.to_string(), format!("{short} {subject}")));
                    let touched = git(checkout, &["show", "--name-only", "--format=", full])
                        .unwrap_or_default();
                    files.extend(
                        touched
                            .lines()
                            .filter(|l| !l.starts_with(".snippet/"))
                            .map(str::to_string),
                    );
                }
            }
        }
    }
    files.sort();
    files.dedup();
    (files, commits.into_iter().map(|(_, line)| line).collect())
}

/// Ends the open turn and records what it changed.
pub fn close_turn(
    store: &Store,
    task: &Task,
    workspace: &Path,
    now: &str,
) -> (Vec<String>, Vec<String>) {
    let Ok(Some(turn)) = store.open_turn_of(&task.id) else {
        return Default::default();
    };
    let (files, commits) = attributed(store, &turn, workspace);
    let _ = store.close_turn(turn.id, &files, &commits, now);
    (files, commits)
}

/// The member's own conversation on this task, created the first time it's needed.
pub fn seat(store: &Store, task: &Task, agent_id: &str, now: &str) -> Result<String, String> {
    let roster = store
        .list_task_agents(&task.id)
        .map_err(|e| e.to_string())?;
    let member = roster
        .iter()
        .find(|m| m.agent_id == agent_id && m.removed_at.is_none());
    if let Some(session) = member
        .and_then(|m| m.work_session_id.clone())
        .filter(|s| !s.is_empty())
    {
        return Ok(session);
    }
    if member.is_none() {
        store
            .add_task_agent_full(&task.id, agent_id, "collaborator", None, "", "waiting", now)
            .map_err(|e| e.to_string())?;
    }
    let workspace = task_workspace(store, task)
        .ok_or_else(|| format!("task `{}` has no workspace to seat anyone in", task.id))?;
    let title = format!("{} ({agent_id})", task.title);
    let info = crate::session::create_blank_session_in(
        store,
        &workspace,
        &title,
        true,
        crate::session::WorkspaceMode::Folder,
    )?;
    store
        .set_session_role(
            &info.id,
            crate::session::role_str(crate::session::SessionRole::Standard),
            Some(agent_id),
        )
        .map_err(|e| e.to_string())?;
    // Without an inherited profile the seat falls to the global default, which may be the very quota the task was pinned away from.
    let profile = task
        .profile
        .clone()
        // The owner agent's profile applies by precedence, so it is not copied
        // in as a pin; the seat would then stop following the agent's changes.
        .or_else(|| {
            if store.agent_profile(agent_id).ok().flatten().is_some() {
                return None;
            }
            store
                .get_session_row(&task.session_id)
                .ok()
                .flatten()
                .and_then(|row| row.profile)
        });
    if let Some(profile) = profile {
        let _ = store.set_session_profile(&info.id, Some(&profile));
    }
    store
        .set_member_session(&task.id, agent_id, &info.id)
        .map_err(|e| e.to_string())?;
    Ok(info.id)
}

/// The task's dispatched conversation is the holder's seat. Recorded the moment a
/// second member joins, which is when it first matters whose conversation it is.
pub fn seat_holder(store: &Store, task: &Task) -> Option<TaskAgent> {
    let holder = store
        .list_task_agents(&task.id)
        .ok()?
        .into_iter()
        .find(|m| m.status == "active" && m.removed_at.is_none())?;
    if holder.work_session_id.as_deref().is_none_or(str::is_empty) {
        store
            .set_member_session(&task.id, &holder.agent_id, &task.session_id)
            .ok()?;
    }
    Some(holder)
}

pub struct Passed {
    pub session: String,
    pub files: Vec<String>,
    pub commits: Vec<String>,
}

/// Moves the turn in one step: closes the holder's record, seats the next member,
/// moves the lease and points task reporting at the new holder's conversation.
pub fn pass_turn(
    store: &Store,
    task: &Task,
    to: &str,
    handover: &Handover,
    now: &str,
) -> Result<Passed, String> {
    if handover.task_id != task.id || handover.to_agent != to {
        return Err("Handover no longer matches its task or addressee.".into());
    }
    seat_holder(store, task);
    let lease = store
        .lease_of(&task.id)
        .map_err(|e| e.to_string())?
        .filter(|l| l.agent_id == handover.from_agent)
        .ok_or_else(|| "The outgoing agent no longer holds this task.".to_string())?;
    let session = seat(store, task, to, now)?;
    let workspace = task_workspace(store, task);
    let previous = store.open_turn_of(&task.id).map_err(|e| e.to_string())?;
    let (files, commits) = workspace
        .as_deref()
        .zip(previous.as_ref())
        .map(|(w, t)| attributed(store, t, w))
        .unwrap_or_default();
    let snap = workspace
        .as_deref()
        .map(|w| serde_json::to_string(&snapshot(w)).unwrap_or_default())
        .unwrap_or_default();
    store
        .commit_work_pass(
            handover,
            &session,
            lease.fencing_token,
            previous.map(|t| t.id),
            &files,
            &commits,
            &snap,
            now,
        )
        .map_err(|e| e.to_string())?;
    Ok(Passed {
        session,
        files,
        commits,
    })
}

/// Release one agent's seat on a task: the seat goes inactive, its open turn
/// closes. `false` when it held no live seat.
pub fn release_seat(store: &Store, task: &Task, agent_id: &str, now: &str) -> Result<bool, String> {
    if !store
        .release_task_agent_seat(&task.id, agent_id)
        .map_err(|e| e.to_string())?
    {
        return Ok(false);
    }
    close_open_turn_for(store, task, Some(agent_id), now);
    Ok(true)
}

/// The user took `session` back: every seat holding the turn from it is parked,
/// its open turn closes. Returns the parked tasks.
pub fn park_seats_in(store: &Store, session: &str, now: &str) -> Vec<String> {
    let mut parked = Vec::new();
    for seat in store.live_task_seats().unwrap_or_default() {
        if seat.status != "active" {
            continue;
        }
        let Ok(Some(task)) = store.get_task(&seat.task_id) else {
            continue;
        };
        let seat_session = seat
            .work_session_id
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&task.session_id);
        if task.status.is_terminal() || seat_session != session {
            continue;
        }
        if !store
            .park_task_agent_seat(&task.id, &seat.agent_id)
            .unwrap_or(false)
        {
            continue;
        }
        close_open_turn_for(store, &task, Some(&seat.agent_id), now);
        crate::review_tools::room_event(
            store,
            &task,
            "task.seat_parked",
            "user",
            "user",
            serde_json::json!({
                "body": format!("{}'s seat is parked: the user took over the session.", seat.agent_id),
                "task_id": task.id,
                "agent_id": seat.agent_id,
                "session": session,
            }),
            now,
        );
        parked.push(task.id.clone());
    }
    parked
}

/// Release every live seat on a task — for terminal work, where nothing should
/// still hold a turn, a lease or a seat. Returns how many seats moved.
pub fn release_all_seats(store: &Store, task: &Task, now: &str) -> usize {
    let mut released = 0;
    for member in store.list_task_agents(&task.id).unwrap_or_default() {
        if member.removed_at.is_some()
            || matches!(member.status.as_str(), "done" | "withdrawn" | "released")
        {
            continue;
        }
        if store
            .release_task_agent_seat(&task.id, &member.agent_id)
            .unwrap_or(false)
        {
            released += 1;
        }
    }
    close_open_turn_for(store, task, None, now);
    released
}

/// Close the task's open turn when it belongs to `agent` (any agent when `None`),
/// attributing changes when the workspace is still there.
fn close_open_turn_for(store: &Store, task: &Task, agent: Option<&str>, now: &str) {
    let Ok(Some(turn)) = store.open_turn_of(&task.id) else {
        return;
    };
    if agent.is_some_and(|a| turn.agent_id != a) {
        return;
    }
    match task_workspace(store, task) {
        Some(workspace) => {
            close_turn(store, task, &workspace, now);
        }
        None => {
            let _ = store.close_turn(turn.id, &[], &[], now);
        }
    }
}

/// The handover as the room reads it. Measured changes sit beside the claim so a
/// reader can tell what the member said from what actually moved.
pub fn handover_body(handover: &Handover, passed: &Passed) -> String {
    let mut body = format!(
        "{} passed the turn to {}.",
        handover.from_agent, handover.to_agent
    );

    // Use the fields the author supplied, without reflowing their Markdown.
    let mut section = |label: &str, text: &str| {
        if text.trim().is_empty() {
            return;
        }
        if text.contains('\n') {
            body.push_str(&format!("\n\n**{label}**\n\n{text}"));
        } else {
            body.push_str(&format!("\n\n**{label}:** {text}"));
        }
    };
    section("Next", &handover.next);
    section("Done", &handover.done);
    section("Risks", &handover.risks);
    section("Look at", &handover.files.join(", "));
    section(
        "Changed in that turn (measured)",
        &if passed.files.is_empty() {
            "nothing".to_string()
        } else {
            passed.files.join(", ")
        },
    );
    section("Commits", &passed.commits.join("; "));
    body.push_str(&format!(
        "\n\nIt is {}'s turn. When your part is done, task.pass to whoever goes next, or task.report if the work is finished.",
        handover.to_agent
    ));
    body
}
