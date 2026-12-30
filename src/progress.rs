//! Progress reports from a working session to its agent's inbox.
//!
//! The daemon only decides when one is due. The working session writes it,
//! because it already knows what it did and its cache is warm. The nudge rides
//! on a tool result rather than a reminder because CLI-backed sessions take
//! reminders only at the start of a message, and a result sits at the tail of
//! the transcript, so neither path disturbs the cached prefix.

use std::collections::{HashMap, VecDeque};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::coordination::unread::UnreadMode;
use crate::coordination::{
    BoardEntry, BoardEntryKind, BoardQuery, NewBoardEntry, SNIPPET_AGENT_ID, TaskStatus,
};
use crate::store::Store;
use crate::tools::ToolContext;
const REPORT_INTERVAL: Duration = Duration::from_secs(5 * 60);
const MIN_TOOL_CALLS: u32 = 20;
const RECENT_LABELS: usize = 6;
const LABEL_CHARS: usize = 80;
const INBOX_DIGEST_ROWS: usize = 6;
const INBOX_DIGEST_SCAN: u32 = 30;
const DIGEST_SUMMARY_CHARS: usize = 240;
const LEDGER_LOG_ROWS: u32 = 12;
const LEDGER_LOG_LINES: usize = 6;
const AUTOMATIC_PREFIX: &str = "Automatic, the session wrote no report:";

struct Clock {
    since: Instant,
    tool_calls: u32,
    nudged_at: Option<Instant>,
    recent: VecDeque<String>,
}

impl Clock {
    fn new(now: Instant) -> Self {
        Self {
            since: now,
            tool_calls: 0,
            nudged_at: None,
            recent: VecDeque::new(),
        }
    }

    fn note_call(&mut self, now: Instant) -> bool {
        self.tool_calls += 1;
        let due = self.tool_calls >= MIN_TOOL_CALLS
            && self
                .nudged_at
                .is_none_or(|at| now.duration_since(at) >= REPORT_INTERVAL);
        if due {
            self.nudged_at = Some(now);
        }
        due
    }
}

/// What a call says it's doing, for a report the session didn't write itself.
pub fn call_label(arguments: &Value) -> String {
    ["label", "toolSummary"]
        .iter()
        .find_map(|key| arguments.get(*key).and_then(Value::as_str))
        .unwrap_or_default()
        .chars()
        .take(LABEL_CHARS)
        .collect()
}

static CLOCKS: LazyLock<Mutex<HashMap<String, Clock>>> = LazyLock::new(Default::default);

fn reporting_session(ctx: &ToolContext) -> Option<&str> {
    if ctx.lane_origin().is_some() || ctx.is_lead() {
        return None;
    }
    ctx.durable_session_id()
        .filter(|id| !crate::session::is_inbox_session_id(id))
}

/// Counts one finished tool call; returns the note to attach when a report is due.
pub fn note_tool_call(ctx: &ToolContext, tool: &str, label: String) -> Option<String> {
    let session = reporting_session(ctx)?;
    let now = Instant::now();
    let mut clocks = CLOCKS.lock().unwrap_or_else(|e| e.into_inner());
    if tool == "update_plan" {
        clocks.insert(session.to_string(), Clock::new(now));
        return None;
    }
    let clock = clocks
        .entry(session.to_string())
        .or_insert_with(|| Clock::new(now));
    if clock.recent.len() == RECENT_LABELS {
        clock.recent.pop_front();
    }
    clock.recent.push_back(if label.is_empty() {
        tool.to_string()
    } else {
        label
    });
    let ignored = clock.nudged_at.is_some();
    if !clock.note_call(now) {
        return None;
    }
    // Some models pass over the note, and the inbox must still learn what happened.
    if ignored {
        let summary = format!(
            "{AUTOMATIC_PREFIX} {} tool calls over {} minutes. Recent: {}.",
            clock.tool_calls,
            now.duration_since(clock.since).as_secs() / 60,
            clock.recent.iter().cloned().collect::<Vec<_>>().join("; "),
        );
        clocks.insert(session.to_string(), Clock::new(now));
        drop(clocks);
        if let Err(error) = record_progress(ctx, session, &summary) {
            eprintln!("progress {session}: {error}");
        }
        return None;
    }
    Some(format!(
        "Progress report due: {} tool calls over {} minutes since your last one. Update your plan with `update_plan` (marking done steps with a `note`) so your board stays current.",
        clock.tool_calls,
        now.duration_since(clock.since).as_secs() / 60,
    ))
}

fn open_store(ctx: &ToolContext) -> Option<Store> {
    Store::open_cached(
        ctx.store_path()
            .unwrap_or_else(crate::store::default_db_path),
    )
    .ok()
}

/// The agent doing the work here and the task it counts towards. A plain
/// conversation has no bound agent and runs as `snippet`.
pub(crate) fn working_as(ctx: &ToolContext, session: &str) -> (String, Option<String>) {
    if let Some(member) =
        open_store(ctx).and_then(|db| db.member_by_session(session).ok().flatten())
    {
        return (member.agent_id, Some(member.task_id));
    }
    let task = open_store(ctx).and_then(|db| {
        let task = db
            .list_tasks(Some(session), Some(&TaskStatus::InProgress))
            .ok()?
            .into_iter()
            .find(|t| t.reporting_session.as_deref() == Some(session))?;
        let holder = db
            .list_task_agents(&task.id)
            .ok()?
            .into_iter()
            .find(|m| m.status == "active" && m.removed_at.is_none())
            .map(|m| m.agent_id);
        Some((holder, task.id))
    });
    let (holder, task_id) = task.map_or((None, None), |(holder, id)| (holder, Some(id)));
    let agent = holder
        .or_else(|| ctx.agent_id().map(str::to_string))
        .unwrap_or_else(|| SNIPPET_AGENT_ID.to_string());
    (agent, task_id)
}

fn record_progress(ctx: &ToolContext, session: &str, summary: &str) -> Result<String, String> {
    let (agent, task) = working_as(ctx, session);
    let workspace = ctx.workspace_root().display().to_string();
    let db = open_store(ctx).ok_or("open store failed")?;
    let now = chrono::Utc::now().to_rfc3339();
    db.record_board_entry(
        &agent,
        BoardEntryKind::Progress,
        &NewBoardEntry {
            session_id: Some(session),
            workspace: Some(&workspace),
            summary,
            correlation_id: task.as_deref(),
            created_at: &now,
        },
    )
    .map_err(|e| format!("record progress: {e}"))?;
    Ok(agent)
}

/// The written log lines a ledger reader gets, oldest first. Empty when none.
pub fn ledger_log(db: &Store, task_id: &str) -> String {
    let rows = db
        .task_log(task_id, None, LEDGER_LOG_ROWS)
        .unwrap_or_default();
    let mut lines: Vec<String> = rows
        .iter()
        .filter(|row| {
            row.kind == BoardEntryKind::Progress.as_str()
                && !row.summary.starts_with(AUTOMATIC_PREFIX)
        })
        .take(LEDGER_LOG_LINES)
        .map(|row| {
            format!(
                "- {} {}: {}",
                row.created_at.get(..16).unwrap_or(&row.created_at),
                row.agent_id,
                clip_summary(&row.summary),
            )
        })
        .collect();
    if lines.is_empty() {
        return String::new();
    }
    lines.reverse();
    format!(
        "\nprogress log so far (read.board with task_id for more):\n{}",
        lines.join("\n")
    )
}

fn clip_summary(summary: &str) -> String {
    let summary = summary.split_whitespace().collect::<Vec<_>>().join(" ");
    match summary.char_indices().nth(DIGEST_SUMMARY_CHARS) {
        Some((cut, _)) => format!("{}…", &summary[..cut]),
        None => summary,
    }
}

/// What an inbox reads about its agent's sessions, in its own tail reminder.
pub fn inbox_digest(db: &Store, agent: &str) -> String {
    let rows = db
        .read_board(agent, &BoardQuery::default(), INBOX_DIGEST_SCAN)
        .unwrap_or_default();
    let lines: Vec<String> = rows
        .iter()
        .filter(|row| {
            row.kind == BoardEntryKind::Progress.as_str()
                || row.kind == BoardEntryKind::Reported.as_str()
        })
        .take(INBOX_DIGEST_ROWS)
        .map(digest_line)
        .collect();
    if lines.is_empty() {
        return String::new();
    }
    format!(
        "What your sessions reported most recently (read.board for more):\n{}",
        lines.join("\n")
    )
}

fn digest_line(row: &BoardEntry) -> String {
    format!(
        "- {} {} in {}: {}",
        row.created_at.get(..16).unwrap_or(&row.created_at),
        row.kind,
        row.session_id.as_deref().unwrap_or("no session"),
        clip_summary(&row.summary),
    )
}

const DESK_STATE_EVENTS: u32 = 8;
const DESK_STATE_SESSIONS: u32 = 6;
const DESK_STATE_SUMMARY_CHARS: usize = 90;
pub const DESK_STATE_MAX_BYTES: usize = 1500;
/// On top of [`DESK_STATE_MAX_BYTES`], so a full `now:` block cannot drop it.
pub const UNREAD_MAX_BYTES: usize = 400;
const UNREAD_TITLE_CHARS: usize = 24;

/// Compact 1-line summary of running or recently active (last 24h, unsettled)
/// non-lane, non-inbox sessions. Leads keep the device-wide view; other desks
/// only see sessions they own.
fn recent_active_sessions(db: &Store, agent_id: &str) -> Vec<String> {
    let now_s = chrono::Utc::now().timestamp();
    let cutoff = now_s - 24 * 3600;
    let device_wide = agent_id == crate::lead::SESSION_ID
        || db
            .with_connection(|conn| {
                let mut stmt = conn
                    .prepare("SELECT lead_agent FROM group_meta WHERE lead_agent = ?1 LIMIT 1")?;
                stmt.exists(rusqlite::params![agent_id])
            })
            .unwrap_or(false);
    let scope = if device_wide { "" } else { agent_id };
    let rows: Vec<(String, String, String, String, String, Option<i64>, Option<String>)> = db
        .with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT id, COALESCE(NULLIF(title, ''), id), status, COALESCE(managed_by, 'human'),
                        COALESCE(workspace, ''), last_active, result_summary
                 FROM sessions
                 WHERE settled_at IS NULL
                   AND id NOT LIKE '%/lanes/%'
                   AND id NOT LIKE 'inbox-%'
                   AND id != 'lead'
                   AND (?2 = '' OR agent_id = ?2)
                   AND (status IN ('running', 'waiting_for_input') OR (last_active IS NOT NULL AND last_active >= ?1))
                 ORDER BY CASE WHEN status IN ('running', 'waiting_for_input') THEN 0 ELSE 1 END,
                          COALESCE(last_active, 0) DESC
                 LIMIT 6",
            )?;
            let out = stmt
                .query_map(rusqlite::params![cutoff, scope], |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(out)
        })
        .unwrap_or_default();

    rows.into_iter()
        .map(
            |(id, title, status, managed_by, workspace, last_active, summary)| {
                let ws_name = std::path::Path::new(&workspace)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("-");
                let state = if status == "idle" {
                    let mins = last_active.map(|la| (now_s - la).max(0) / 60).unwrap_or(0);
                    if mins >= 60 {
                        format!("idle {}h", mins / 60)
                    } else {
                        format!("idle {mins}m")
                    }
                } else {
                    status
                };
                let title_short: String = title.chars().take(42).collect();
                let note = summary
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|s| {
                        let clean: String = s.split_whitespace().collect::<Vec<_>>().join(" ");
                        let clipped: String = clean.chars().take(60).collect();
                        format!(": {clipped}")
                    })
                    .unwrap_or_default();
                format!("[{title_short}](session:{id}) [{state}, {managed_by}, ws:{ws_name}]{note}")
            },
        )
        .collect()
}

fn model_line(db: &Store, agent_id: &str) -> Option<String> {
    let config = std::fs::read_to_string(crate::config::default_config_path())
        .ok()
        .and_then(|raw| toml::from_str::<crate::config::SnippetConfig>(&raw).ok())?;
    let work = db
        .agent_profile(agent_id)
        .ok()
        .flatten()
        .or_else(|| config.active_setup.clone());
    let desk = db
        .agent_desk_profile(agent_id)
        .ok()
        .flatten()
        .or_else(|| work.clone())?;
    let model = config
        .setups
        .as_ref()
        .and_then(|s| s.get(&desk))
        .map(|p| p.model.trim().to_string())
        .filter(|m| !m.is_empty())
        .unwrap_or_else(|| "default".into());
    let tail = match work {
        Some(w) if w != desk => format!("; work sessions: {w}"),
        _ => String::new(),
    };
    Some(format!("  model: {desk} ({model}){tail}"))
}

/// The desk's live state for its reminder: open events, their deadlines and
/// the work sessions it is waiting on, capped so it fits every turn.
pub fn desk_state_render(db: &Store, agent_id: &str) -> String {
    desk_state_render_excluding(db, agent_id, &[])
}

/// Same as [`desk_state_render`], omitting events already listed in the
/// accompanying `<desk_events>` batch so a wake never prints an event twice.
pub fn desk_state_render_excluding(
    db: &Store,
    agent_id: &str,
    exclude_event_ids: &[&str],
) -> String {
    let events: Vec<_> = db
        .list_open_desk_events(agent_id, DESK_STATE_EVENTS)
        .unwrap_or_default()
        .into_iter()
        .filter(|e| !exclude_event_ids.contains(&e.id.as_str()))
        .collect();
    let sessions = db
        .desk_work_sessions(agent_id, DESK_STATE_SESSIONS)
        .unwrap_or_default();
    let recent = recent_active_sessions(db, agent_id);
    let asks = db
        .desk_questions_page(agent_id, Some(3), None, true)
        .unwrap_or_default();
    let unread = unread_lines(db, agent_id, exclude_event_ids);
    if events.is_empty()
        && sessions.is_empty()
        && recent.is_empty()
        && asks.is_empty()
        && unread.is_empty()
    {
        return String::new();
    }
    let mut lines = vec!["now:".to_string()];
    if let Ok((used, cap)) = crate::coordination_tools::slot_usage(db, agent_id) {
        let hint = if used >= cap { " (at cap)" } else { "" };
        lines.push(format!("  slots: {used}/{cap}{hint}"));
    }
    lines.extend(model_line(db, agent_id));
    if !asks.is_empty() {
        lines.push("  your open DM questions (message.questions for all):".into());
        for q in asks.iter().take(2) {
            let body = q.payload["body"]
                .as_str()
                .unwrap_or("")
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            lines.push(format!(
                "  - {}: {}",
                q.event_id,
                body.chars().take(72).collect::<String>()
            ));
        }
        lines.push("  If new evidence answers one or makes it moot, use message.withdraw. Otherwise leave it open; age is not an answer.".into());
    }
    if events.is_empty() {
        if exclude_event_ids.is_empty() {
            lines.push("  events: none open".to_string());
        }
    } else {
        let label = if exclude_event_ids.is_empty() {
            "  events (event.ack/noop/defer; re=<id> on a call acks it):"
        } else {
            "  other open events (event.ack/noop/defer; re=<id> on a call acks it):"
        };
        lines.push(label.to_string());
        for e in &events {
            let mut line = format!("  - {} {} p{}", e.id, e.kind, e.priority);
            if e.is_mention {
                line.push_str(" @");
            }
            if let Some(reply) = e.reply_thread.as_deref().or(e.thread_id.as_deref()) {
                line.push_str(&format!(" reply={reply}"));
            }
            if let Some(due) = e.deadline_at.as_deref() {
                line.push_str(&format!(" due={due}"));
            }
            let summary: String = e.summary.split_whitespace().collect::<Vec<_>>().join(" ");
            let summary = match summary.char_indices().nth(DESK_STATE_SUMMARY_CHARS) {
                Some((cut, _)) => format!("{}…", &summary[..cut]),
                None => summary,
            };
            line.push_str(&format!(": {summary}"));
            lines.push(line);
        }
        let mut deadlines: Vec<(&str, &str)> = events
            .iter()
            .filter_map(|e| e.deadline_at.as_deref().map(|d| (d, e.id.as_str())))
            .collect();
        deadlines.sort();
        if !deadlines.is_empty() {
            lines.push(format!(
                "  deadlines: {}",
                deadlines
                    .iter()
                    .map(|(d, id)| format!("{id}@{d}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
    }
    if !sessions.is_empty() {
        let now_ts = chrono::Utc::now().timestamp();
        lines.push("  work:".to_string());
        for s in &sessions {
            let quiet = chrono::DateTime::parse_from_rfc3339(&s.updated_at)
                .ok()
                .map(|dt| now_ts.saturating_sub(dt.timestamp()))
                .filter(|&secs| secs >= 24 * 3600)
                .map(|secs| format!(" quiet={}d", secs / (24 * 3600)))
                .unwrap_or_default();
            let ctx = db
                .context_used_pct(&s.session_id)
                .map(|pct| format!(" ctx={pct}%"))
                .unwrap_or_default();
            lines.push(format!(
                "  - session={} task={} reply={}{ctx}{quiet}",
                s.session_id,
                s.task_id,
                s.reply_thread.as_deref().unwrap_or("-")
            ));
        }
    }
    if !recent.is_empty() {
        lines.push(
            "  active_sessions (inspect unfamiliar recent ones with read.session):".to_string(),
        );
        for r in &recent {
            lines.push(format!("  - {r}"));
        }
    }
    let mut out = String::new();
    for line in lines {
        if out.len() + line.len() + 1 > DESK_STATE_MAX_BYTES - 5 {
            out.push_str("\n  …");
            break;
        }
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&line);
    }
    out.push_str(&unread);
    out
}

/// Groups with posts the agent was never shown: counts and names, never text.
/// `showing` are the desk rows in the steer going out now.
fn unread_lines(db: &Store, agent_id: &str, showing: &[&str]) -> String {
    match db.unread_mode(agent_id) {
        Ok(UnreadMode::On) => {}
        Ok(_) => return String::new(),
        Err(error) => {
            eprintln!("[unread] mode for {agent_id}: {error}");
            return String::new();
        }
    }
    let showing = showing.iter().map(|id| id.to_string()).collect();
    let mut groups = match db.group_unread(agent_id, &showing) {
        Ok(groups) => groups,
        Err(error) => {
            eprintln!("[unread] list for {agent_id}: {error}");
            return String::new();
        }
    };
    if groups.is_empty() {
        return String::new();
    }
    let at =
        |ts: &str| chrono::DateTime::parse_from_rfc3339(ts).map_or(i64::MAX, |t| t.timestamp());
    groups.sort_by_key(|g| (g.to_agent == 0, g.from_user == 0, at(&g.oldest_at)));
    let now = chrono::Utc::now().timestamp();
    let age = |ts: &str| match now.saturating_sub(at(ts)).max(0) / 60 {
        m @ 0..60 => format!("{m}m"),
        m @ 60..2880 => format!("{}h", m / 60),
        m => format!("{}d", m / 1440),
    };
    let more = |rest: &[crate::coordination::unread::GroupUnread]| {
        let posts: usize = rest.iter().map(|g| g.posts).sum();
        format!("\n  - other groups: {}, {posts} missed", rest.len())
    };
    let mut out =
        "\n  unread, awareness only (read.thread unread=true, then read.mark through=):".to_string();
    for (i, g) in groups.iter().enumerate() {
        let title: String = g
            .title
            .split(|c: char| c.is_whitespace() || c.is_control() || "<>[]".contains(c))
            .filter(|w| !w.is_empty())
            .collect::<Vec<_>>()
            .join(" ")
            .chars()
            .take(UNREAD_TITLE_CHARS)
            .collect();
        let mut line = format!(
            "\n  - {title} {}: {} missed #{}-{}",
            g.thread_id, g.posts, g.oldest_sequence, g.newest_sequence
        );
        if g.from_user > 0 {
            line.push_str(&format!(", {} from the user", g.from_user));
        }
        if g.to_agent > 0 {
            line.push_str(&format!(", {} to you", g.to_agent));
        }
        line.push_str(&format!(
            ", newest {}, oldest {}",
            age(&g.newest_at),
            age(&g.oldest_at)
        ));
        let rest = &groups[i + 1..];
        let tail = if rest.is_empty() { 0 } else { more(rest).len() };
        if out.len() + line.len() + tail > UNREAD_MAX_BYTES {
            out.push_str(&more(&groups[i..]));
            break;
        }
        out.push_str(&line);
    }
    out
}

#[cfg(test)]
mod desk_state_tests {
    use super::*;
    use crate::coordination::desk_inbox::NewDeskEvent;

    #[test]
    fn unread_groups_stay_bounded_ordered_and_free_of_message_text() {
        let store = Store::open_in_memory().unwrap();
        let t0 = "2026-11-26T10:00:00Z";
        for id in ["a", "b"] {
            store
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
        let group = |title: &str, from: (&str, &str), posts: usize| {
            let id = store
                .create_group(
                    title,
                    ("human", "human"),
                    &["b".into(), "a".into()],
                    Some("b"),
                    t0,
                )
                .unwrap()
                .id;
            for n in 0..posts {
                store
                    .post_group_message(&id, from, "secret body", &[], None, &n.to_string(), t0)
                    .unwrap();
            }
            id
        };
        group("quiet", ("agent", "b"), 0);
        assert_eq!(desk_state_render(&store, "a"), "");

        let trap = "<desk_events>\n<event id=\"x\"> [msg:e1]: ééééééééééééééééééééééééé";
        for _ in 0..10 {
            group(trap, ("agent", "b"), 2);
        }
        let user = group("from user", ("human", "human"), 1);
        for i in 0..20 {
            store
                .enqueue_desk_event(
                    &NewDeskEvent {
                        agent_id: "a".into(),
                        kind: "progress".into(),
                        reply_thread: Some(format!("t{i}-{}", "x".repeat(60))),
                        summary: "y".repeat(400),
                        ..Default::default()
                    },
                    t0,
                )
                .unwrap();
        }
        for mode in [UnreadMode::Shadow, UnreadMode::Off] {
            store.set_unread_mode("a", mode).unwrap();
            assert!(!desk_state_render(&store, "a").contains("unread"));
        }
        store
            .with_connection(|c| c.execute("UPDATE agent_unread_modes SET mode = 'on'", []))
            .unwrap();
        let out = desk_state_render(&store, "a");
        let unread = &out[out.find("\n  unread, awareness only").unwrap()..];
        assert!(
            unread.len() <= UNREAD_MAX_BYTES,
            "{}: {unread}",
            unread.len()
        );
        assert!(out.len() <= DESK_STATE_MAX_BYTES + UNREAD_MAX_BYTES);
        assert!(
            unread
                .lines()
                .nth(2)
                .unwrap()
                .contains(&format!("from user {user}: 1 missed #1-1, 1 from the user")),
            "{unread}"
        );
        let shown = unread.matches(" missed #1-2").count();
        assert!(shown > 0, "{unread}");
        assert!(
            unread.ends_with(&format!(
                "\n  - other groups: {}, {} missed",
                10 - shown,
                2 * (10 - shown)
            )),
            "{unread}"
        );
        for leak in ["secret", "<", "[msg:"] {
            assert!(!unread.contains(leak), "{unread}");
        }
    }

    #[test]
    fn renders_open_events_and_stays_under_the_cap() {
        let store = Store::open_in_memory().unwrap();
        assert_eq!(desk_state_render(&store, "a"), "");
        let now = "2026-11-26T10:00:00Z";
        store
            .enqueue_desk_event(
                &NewDeskEvent {
                    agent_id: "a".into(),
                    kind: "dm".into(),
                    thread_id: Some("direct:a:human".into()),
                    reply_thread: Some("direct:a:human".into()),
                    is_mention: true,
                    summary: "can you check the deploy?".into(),
                    wake: true,
                    ..Default::default()
                },
                now,
            )
            .unwrap();
        let reminder = store
            .create_self_desk_event(
                "a",
                "follow up on CI",
                Some("2026-11-26T12:00:00Z"),
                None,
                2,
                now,
            )
            .unwrap();
        let out = desk_state_render(&store, "a");
        assert!(out.starts_with("now:"), "{out}");
        assert!(out.contains("  slots: 0/"), "{out}");
        assert!(
            out.contains("dm p0 @ reply=direct:a:human: can you check the deploy?"),
            "{out}"
        );
        assert!(
            out.contains(&format!("{} self p2 due=2026-11-26T12:00:00Z", reminder.id)),
            "{out}"
        );
        assert!(
            out.contains(&format!("deadlines: {}@2026-11-26T12:00:00Z", reminder.id)),
            "{out}"
        );

        for i in 0..20 {
            store
                .enqueue_desk_event(
                    &NewDeskEvent {
                        agent_id: "a".into(),
                        kind: "progress".into(),
                        reply_thread: Some(format!(
                            "task-thread-with-a-long-name-{i}-{}",
                            "x".repeat(60)
                        )),
                        deadline_at: Some("2026-11-26T13:00:00Z".into()),
                        summary: "y".repeat(400),
                        wake: true,
                        ..Default::default()
                    },
                    now,
                )
                .unwrap();
        }
        let out = desk_state_render(&store, "a");
        assert!(out.len() <= DESK_STATE_MAX_BYTES, "{}", out.len());
        assert!(out.ends_with('…'), "{out}");
    }

    #[test]
    fn active_sessions_are_scoped_to_the_desk_agent() {
        let store = Store::open_in_memory().unwrap();
        let now = chrono::Utc::now().timestamp();
        for (id, agent) in [("sess-a", "a"), ("sess-b", "b")] {
            store
                .with_connection(|conn| {
                    conn.execute(
                        "INSERT INTO sessions (id, workspace_key, workspace, status, created_at, updated_at, agent_id, kind, managed_by, last_active, title)
                         VALUES (?1, 'wk', '/tmp/wk', 'idle', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', ?2, 'conversation', 'agent', ?3, ?1)",
                        rusqlite::params![id, agent, now],
                    )
                })
                .unwrap();
        }
        let state = desk_state_render(&store, "a");
        assert!(state.contains("active_sessions"), "{state}");
        assert!(state.contains("sess-a"), "{state}");
        assert!(!state.contains("sess-b"), "{state}");
        let lead = desk_state_render(&store, crate::lead::SESSION_ID);
        assert!(lead.contains("sess-a") && lead.contains("sess-b"), "{lead}");
    }
}
