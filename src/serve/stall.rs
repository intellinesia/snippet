//! Heartbeat stall check: flags in-progress work that has gone quiet, whatever
//! its session is doing.

use std::path::Path;

use chrono::{DateTime, Utc};

use crate::coordination::{
    TaskStatus, progress_stamp, stall_marker_for_current_spell, stalled_minutes,
};
use crate::store::Store;
use crate::watches::WatchRecord;

/// What the session behind a task is doing: its status and, if paused, the question.
#[derive(Default)]
pub(super) struct SessionProbe {
    pub status: String,
    pub why: Option<crate::harness::StatusWhy>,
    pub question: Option<String>,
    pub last_said: Option<String>,
    pub workspace: String,
    pub watches: Vec<WatchRecord>,
    pub lane_ids: Vec<String>,
}

pub(super) fn probe_session(session_id: &str) -> Option<SessionProbe> {
    if session_id.trim().is_empty() {
        return None;
    }
    let state = crate::session::state_path_for_id(session_id)
        .and_then(|p| crate::session::read_session_meta(&p))?;
    let question = (state.status == crate::harness::HarnessStatus::WaitingForInput)
        .then(|| {
            state
                .pending_question
                .as_ref()
                .map(super::autonomy::question_text)
        })
        .flatten();
    let last_said = (state.status == crate::harness::HarnessStatus::Idle)
        .then(|| last_assistant_text(session_id))
        .flatten();
    Some(SessionProbe {
        status: crate::session::status_str(state.status),
        why: state.why.clone(),
        question,
        last_said,
        workspace: state.workspace.clone(),
        watches: state.watches.clone(),
        lane_ids: state.lanes.iter().map(|lane| lane.id.clone()).collect(),
    })
}

fn active_declared_wait(why: &Option<crate::harness::StatusWhy>, now: DateTime<Utc>) -> bool {
    matches!(why, Some(crate::harness::StatusWhy::WaitingOn { on, until }) if
        on.as_deref().is_some_and(|subject| !subject.trim().is_empty())
            && until
                .as_deref()
                .and_then(|raw| chrono::DateTime::parse_from_rfc3339(raw).ok())
                .is_some_and(|at| at.with_timezone(&Utc) > now))
}

fn same_path(a: &Path, b: &Path) -> bool {
    a == b || match (a.canonicalize(), b.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

fn active_process_watch(session_id: &str, session: &SessionProbe) -> bool {
    if session.status != "idle" || session.watches.is_empty() || session.workspace.is_empty() {
        return false;
    }
    let workspace = Path::new(&session.workspace);
    let processes = crate::bg::list(workspace);
    session.watches.iter().any(|watch| {
        let watched = Path::new(&watch.path);
        processes.iter().any(|process| {
            process.running
                && process.session.as_deref().is_some_and(|owner| {
                    owner == session_id || session.lane_ids.iter().any(|lane| lane == owner)
                })
                && (same_path(watched, Path::new(&process.log))
                    || same_path(watched, &crate::bg::log_path(workspace, &process.id))
                    || same_path(watched, &crate::bg::err_path(workspace, &process.id)))
        })
    })
}

fn active_scheduled_watch_wait(
    store: &Store,
    session_id: &str,
    session: &SessionProbe,
    now: DateTime<Utc>,
) -> bool {
    if session.status != "idle" || session.watches.is_empty() {
        return false;
    }
    store
        .has_unstarted_followup_after(session_id, now.timestamp())
        .unwrap_or(false)
}

fn last_assistant_text(session_id: &str) -> Option<String> {
    let path = crate::session::state_path_for_id(session_id)?;
    let (events, _, _) = crate::session::read_session_event_page(&path, None, 12)?;
    events.into_iter().rev().find_map(|e| match e {
        crate::harness::HarnessEvent::AssistantText { text, .. } if !text.trim().is_empty() => {
            let text = text.trim();
            Some(match text.char_indices().nth(600) {
                Some((cut, _)) => format!("{}…", &text[..cut]),
                None => text.to_string(),
            })
        }
        _ => None,
    })
}

/// Deliver bounded owner checks for due Open Threads, then run gated attention
/// delivery. Returned events must be broadcast by the daemon caller.
#[cfg(test)]
pub(super) fn open_thread_sweep(
    store: &Store,
    now: DateTime<Utc>,
) -> Vec<crate::coordination::types::CoordinationEvent> {
    open_thread_sweep_broadcast(store, now, |_| {})
}

pub(super) fn open_thread_sweep_broadcast(
    store: &Store,
    now: DateTime<Utc>,
    mut broadcast: impl FnMut(crate::coordination::types::CoordinationEvent),
) -> Vec<crate::coordination::types::CoordinationEvent> {
    let stamp = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    match store.reconcile_open_thread_task_updates(&stamp, 100) {
        Ok(items) => {
            for item in items {
                super::loose_ends::emit_open_thread_event(&item);
            }
        }
        Err(error) => eprintln!("[open_threads] reconcile failed: {error}"),
    }
    let (quiet, on_call) = crate::mission_autonomy::quiet_and_call_at_in(store, now);
    let hold = quiet && !on_call;
    if !hold {
        match store.check_linked_open_thread_deadlines(&stamp, 100) {
            Ok(items) => items.iter().for_each(|item| item.emit_update()),
            Err(error) => eprintln!("[open_threads] linked deadline check failed: {error}"),
        }
    }
    let due = match store.due_open_threads(&stamp, 100) {
        Ok(due) => due,
        Err(error) => {
            eprintln!("[open_threads] due query failed: {error}");
            return Vec::new();
        }
    };
    // One wake an hour at most: everything a desk has due goes out together.
    let hour_ago = (now - chrono::Duration::minutes(60)).to_rfc3339();
    let mut waiting = std::collections::HashMap::new();
    for mut item in due {
        if item.phase == "checking" {
            match store.expire_open_thread_check(
                &item.id,
                item.check_inbox_id.as_deref().unwrap_or(""),
                &stamp,
            ) {
                Ok(Some(updated)) => updated.emit_update(),
                Ok(None) => {}
                Err(error) => eprintln!("[open_threads] expire {} failed: {error}", item.id),
            }
            continue;
        }
        if !item.action_requested
            && (hold
                || *waiting.entry(item.owner.clone()).or_insert_with(|| {
                    store
                        .follow_up_checked_since(&item.owner, &hour_ago)
                        .unwrap_or(false)
                }))
        {
            continue;
        }
        let event_id = format!("loose:{}:{}:{}", item.id, item.cycle, item.checks + 1);
        let evidence = store
            .owner_check_evidence(
                &item.owner,
                item.thread_id.as_deref(),
                item.origin_message.as_deref(),
            )
            .ok()
            .filter(|e| !e.is_empty())
            .map(|e| format!(" So far: {e}."))
            .unwrap_or_default();
        let summary = format!(
            "Follow-up {} is due a private check: {}.{evidence} Decide if it is done, needs a task or a later date, and record that with loose.update and the current version. Post only a result, a failure or a decision for the user.",
            item.id, item.title
        );
        let event = crate::coordination::desk_inbox::NewDeskEvent {
            agent_id: item.owner.clone(),
            kind: "loose_end".into(),
            thread_id: item.thread_id.clone(),
            reply_thread: item.thread_id.clone(),
            source_ref: Some(event_id.clone()),
            priority: 10,
            summary,
            payload: Some(
                serde_json::json!({"open_thread_id":item.id,"version":item.version+1,"cycle":item.cycle,"check":item.checks+1}),
            ),
            wake: true,
            ..Default::default()
        };
        let deadline =
            (now + chrono::Duration::hours(24)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        match store.issue_open_thread_check_with_event(
            &item.id,
            item.version,
            &event,
            &deadline,
            &stamp,
        ) {
            Ok(true) => {
                item.version += 1;
                item.emit_update();
            }
            Ok(false) => {}
            Err(error) => eprintln!("[open_threads] check {} failed: {error}", item.id),
        }
    }

    let autonomy = crate::mission_autonomy::load_from(store);
    let mut recovery = store.attention_posts_pending_notify().unwrap_or_default();
    let mut fresh = Vec::new();
    match store.dispatch_open_thread_attention(now, &autonomy.settings, on_call) {
        Ok(posts) => fresh = posts,
        Err(error) => eprintln!("[open_threads] attention dispatch failed: {error}"),
    }
    let review_day = now
        .with_timezone(&crate::mission_autonomy::offset_or_local(
            autonomy.settings.utc_offset_minutes,
        ))
        .date_naive()
        .to_string();
    if let Err(error) = store.sweep_loose_end_reviews(&stamp, &review_day) {
        eprintln!("[open_threads] daily review sweep failed: {error}");
    }
    let mut events = Vec::new();
    recovery.append(&mut fresh);
    for post in recovery {
        // Broadcast before notifying: a committed row still awaiting notify may
        // also have crashed between commit and broadcast, so recovery replays
        // the same event id rather than posting a replacement.
        broadcast(post.event.clone());
        if let Some(items) = post
            .event
            .payload
            .get("open_threads")
            .and_then(|ot| ot.get("items"))
            .and_then(serde_json::Value::as_array)
        {
            for item in items {
                crate::session::emit_device_event(serde_json::json!({
                    "kind": "open_thread",
                    "id": item.get("id"),
                    "version": item.get("version"),
                    "cycle": item.get("cycle"),
                }));
            }
        }
        events.push(post.event.clone());
        if let Err(error) =
            crate::coordination::attention::notify_attention_post_at(store, &post, now)
        {
            eprintln!("[open_threads] notify {} failed: {error}", post.post_key);
        }
    }
    events
}

/// Raise one `stalled` notice per quiet spell for every in-progress task with no
/// progress past its threshold. Returns the ids flagged.
pub(super) fn sweep(
    store: &Store,
    now: DateTime<Utc>,
    probe: impl Fn(&str) -> Option<SessionProbe>,
) -> Vec<String> {
    let mut flagged = Vec::new();
    for due in store
        .due_rows("heartbeat", &now.to_rfc3339(), u32::MAX)
        .unwrap_or_default()
    {
        let Ok(Some(task)) = store.get_task(&due.subject) else {
            continue;
        };
        if task.status != TaskStatus::InProgress {
            continue;
        }
        if task.last_progress_at.is_none() {
            let _ = store.touch_task_progress(&task.id, &task.updated_at);
            continue;
        }
        // After a pass_turn the main session is rightly quiet: watch the holder's.
        let watched = store
            .list_task_agents(&task.id)
            .unwrap_or_default()
            .into_iter()
            .find(|m| m.status == "active" && m.removed_at.is_none())
            .and_then(|m| m.work_session_id)
            .filter(|id| !id.trim().is_empty())
            .unwrap_or_else(|| task.session_id.clone());
        let session = probe(&watched);
        if session.as_ref().is_some_and(|s| {
            active_declared_wait(&s.why, now)
                || active_process_watch(&watched, s)
                || active_scheduled_watch_wait(store, &watched, s, now)
        }) {
            continue;
        }
        let question = session.as_ref().and_then(|s| s.question.clone());
        let idle = session.as_ref().is_some_and(|s| s.status == "idle");
        let Some(age) = stalled_minutes(&task, now, question.is_some() || idle) else {
            continue;
        };
        if stall_marker_for_current_spell(&task) {
            continue;
        }
        let stamp = progress_stamp(&task).to_string();
        if idle
            && question.is_none()
            && session
                .as_ref()
                .is_some_and(|s| matches!(s.why, None | Some(crate::harness::StatusWhy::TurnEnd)))
        {
            // Same one-per-quiet-spell clock as the existing desk notice. Do
            // not use a human question, rate limit, pause or failure as a wake.
            if let Err(e) = store.nudge_stalled_checklist(&task, &stamp, &now.to_rfc3339()) {
                eprintln!("[checklist] could not enqueue stalled-item notice: {e}");
                continue;
            }
        }
        let last_said = session.as_ref().and_then(|s| s.last_said.clone());
        let state = session
            .map(|s| match (s.status.as_str(), s.why) {
                ("failed", Some(why)) => format!("failed ({})", why_label(&why)),
                _ => s.status,
            })
            .unwrap_or_else(|| "missing".into());
        let detail = match (question, last_said) {
            (Some(q), _) => format!(
                "the worker is waiting on an answer:\n{q}\nsessions.answer (session_id {}) if you can settle it, otherwise ask the user.",
                task.session_id
            ),
            (None, Some(said)) => format!(
                "its session went idle without reporting; its last message was:\n{said}\nIf that asks for something, sessions.answer (session_id {}) if you can settle it, otherwise ask the user; if it just stopped, tasks.retry.",
                task.session_id
            ),
            (None, None) => format!(
                "its session is {state}; check it with read.session, then tasks.retry, answer it or cancel."
            ),
        };
        let message = format!("stalled {age} min: no progress since {stamp}; {detail}");
        if store
            .update_task_in(&task.id, &now.to_rfc3339(), |t| {
                t.stalled_spell = Some(stamp.clone());
                t.notify_once("stalled", &message)
            })
            .is_ok()
        {
            flagged.push(task.id);
        }
    }
    flagged
}

fn why_label(why: &crate::harness::StatusWhy) -> String {
    serde_json::to_value(why)
        .ok()
        .and_then(|v| v.get("kind").and_then(|k| k.as_str()).map(str::to_string))
        .unwrap_or_default()
}

const NOT_STARTED_FIRST_SECS: i64 = 120;
const NOT_STARTED_AGAIN_SECS: i64 = 600;

/// Accepted tasks whose brief never reached their session: tell the owner why at 2 and 10 min, re-deliver once to an idle session, never re-file.
pub(super) fn not_started_sweep(
    store: &Store,
    now: DateTime<Utc>,
    probe: impl Fn(&str) -> Option<SessionProbe>,
) -> Vec<String> {
    let mut flagged = Vec::new();
    for due in store
        .due_rows("not_started", &now.to_rfc3339(), u32::MAX)
        .unwrap_or_default()
    {
        let Ok(Some(task)) = store.get_task(&due.subject) else {
            continue;
        };
        if !matches!(
            task.status,
            TaskStatus::Todo | TaskStatus::InProgress | TaskStatus::Blocked
        ) || task.notifications.iter().any(|n| n.kind == "blocked")
        {
            continue;
        }
        let accepted = store
            .list_task_agents(&task.id)
            .unwrap_or_default()
            .iter()
            .any(|m| m.status == "active" && m.removed_at.is_none());
        if !accepted {
            continue;
        }
        let told = task
            .notifications
            .iter()
            .filter(|n| n.kind == "not_started")
            .count();
        let after = match told {
            0 => NOT_STARTED_FIRST_SECS,
            1 => NOT_STARTED_AGAIN_SECS,
            _ => continue,
        };
        let accepted_at = store.task_accepted_at(&task);
        let Ok(at) = DateTime::parse_from_rfc3339(&accepted_at) else {
            continue;
        };
        let waited = (now - at.with_timezone(&Utc)).num_seconds();
        if waited < after {
            continue;
        }
        if store
            .session_mentions(&task.session_id, &task.created_at, &task.id, false)
            .unwrap_or(false)
        {
            let _ = store.finish_due(&due.key, &now.to_rfc3339());
            continue;
        }
        let state = probe(&task.session_id)
            .map(|p| p.status)
            .unwrap_or_else(|| "missing".into());
        let sub = store.board_sub_status(&task);
        let session = format!("[session](session:{})", task.session_id);
        let mut redeliver = false;
        let why = if !sub.waiting_on.is_empty() {
            let on = sub
                .waiting_on
                .iter()
                .map(|id| match store.get_task(id).ok().flatten() {
                    Some(b) => format!("[{}](task:{}) ({})", b.title.trim(), b.id, b.status),
                    None => format!("task {id}"),
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "it waits on {on} and starts only when that finishes; if it does not really depend on it, cancel this one and start it in its own session"
            )
        } else if sub.status_reason.as_deref() == Some("awaiting_paths") {
            "another in-progress task holds its owned paths".to_string()
        } else if task.status == TaskStatus::InProgress && state == "idle" && told == 0 {
            redeliver = true;
            format!(
                "its brief never reached its {session}, which is idle; the daemon is delivering it again once"
            )
        } else {
            format!("its brief has not reached its {session}, which is {state}")
        };
        let minutes = waited / 60;
        let message = format!(
            "not started {minutes} min after it was accepted: {why}. Check with read.session, then keep waiting (event.noop), move the work to a free session, or cancel it; do not file a duplicate while this one is open."
        );
        if store
            .update_task_by(&task.id, &now.to_rfc3339(), "stall", |t| {
                if redeliver && t.status == TaskStatus::InProgress {
                    t.status = TaskStatus::Todo;
                    t.reporting_session = None;
                }
                t.notify_once("not_started", &message);
            })
            .is_ok()
        {
            flagged.push(task.id);
        }
    }
    flagged
}

/// Terminal tasks release every open seat, lease and turn, so
/// `task_turns.ended_at` is never left NULL for finished work. Returns the ids it touched.
pub(super) fn seat_sweep(store: &Store, now: DateTime<Utc>) -> Vec<String> {
    let stamp = now.to_rfc3339();
    let mut touched = Vec::new();
    for task in store.list_tasks(None, None).unwrap_or_default() {
        if !task.status.is_terminal() {
            continue;
        }
        let had_turn = store.open_turn_of(&task.id).ok().flatten().is_some();
        let seats = crate::members::release_all_seats(store, &task, &stamp);
        if seats > 0 || had_turn {
            touched.push(task.id.clone());
        }
    }
    touched
}

/// How long a session may sit waiting without a visible ask before its desk
/// hears, so a question still being written is not flagged.
const INVISIBLE_ASK_GRACE_SECS: i64 = 60;

/// Tell each desk, once per waiting spell, about a session of its parked on the
/// user with no question or approval the user can see. Returns the sessions newly flagged.
pub(super) fn invisible_ask_sweep(store: &Store, now: DateTime<Utc>) -> Vec<String> {
    let stamp = now.to_rfc3339();
    let mut flagged = Vec::new();
    for ask in super::agent_now::due_invisible_asks(store, &stamp) {
        let waited = DateTime::parse_from_rfc3339(&ask.updated_at)
            .map(|t| (now - t.with_timezone(&Utc)).num_seconds())
            .unwrap_or(i64::MAX);
        if waited < INVISIBLE_ASK_GRACE_SECS {
            continue;
        }
        let link = format!("[{}](session:{})", ask.title.trim(), ask.session_id);
        let event = crate::coordination::desk_inbox::NewDeskEvent {
            agent_id: ask.desk.clone(),
            kind: "invisible_ask".into(),
            reply_thread: Some("human".into()),
            source_ref: Some(format!("invisible-ask:{}:{}", ask.session_id, ask.mark)),
            priority: 15,
            summary: format!(
                "{link} is waiting for the user, but the user has no question or approval to see, so it would sit forever. Check it with read.session. If it needs the user, ask them yourself: message.send to human, kind question, with {link} verbatim. If it does not, tell it to carry on: message.send to session:{}. event.noop if it has already moved on.",
                ask.session_id
            ),
            payload: Some(serde_json::json!({
                "session": ask.session_id,
                "link": link,
                "event": "invisible_ask",
            })),
            wake: true,
            ..Default::default()
        };
        let told: bool = store
            .with_connection(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM desk_inbox WHERE agent_id = ?1 AND source_ref = ?2)",
                    rusqlite::params![event.agent_id, event.source_ref],
                    |r| r.get(0),
                )
            })
            .unwrap_or(true);
        if !told && store.enqueue_desk_event(&event, &stamp).is_ok() {
            flagged.push(ask.session_id);
        }
    }
    flagged
}

const OWED_AFTER_MINUTES: i64 = 20;

/// Hand Lead, once each, the room blockers their owner has not acted on. Returns
/// the posts handed over.
pub(super) fn ignored_blocker_sweep(store: &Store, now: DateTime<Utc>) -> Vec<String> {
    let cutoff = now - chrono::Duration::minutes(OWED_AFTER_MINUTES);
    store
        .escalate_ignored_blockers(&cutoff.to_rfc3339(), &now.to_rfc3339())
        .unwrap_or_else(|error| {
            eprintln!("[coordination] ignored blockers not escalated: {error}");
            Vec::new()
        })
}

/// Notices for questions and blockers that have waited past the threshold with no
/// reply on their thread: (recipient session, text). Each is marked as sent, so a
/// message is nagged at most twice, 20 minutes apart.
pub(super) fn owed_sweep(store: &Store, now: DateTime<Utc>) -> Vec<(String, String)> {
    let window = chrono::Duration::minutes(OWED_AFTER_MINUTES);
    let owed = store
        .due_replies(&(now - window).to_rfc3339(), &now.to_rfc3339())
        .unwrap_or_default();
    let mut notices = Vec::new();
    for row in owed {
        let waiting = DateTime::parse_from_rfc3339(&row.since)
            .map(|t| (now - t.with_timezone(&Utc)).num_minutes())
            .unwrap_or(OWED_AFTER_MINUTES);
        if store
            .mark_nagged(&row.event_id, &row.recipient, &now.to_rfc3339())
            .is_err()
        {
            continue;
        }
        // Reply to the original sender in this DM. An origin session on an
        // agent's message is context, not the actor on the owed thread.
        let to = match row.sender_kind.as_str() {
            "agent" => row.sender.clone(),
            "human" => "human".to_string(),
            "session" => format!("session:{}", row.sender),
            _ => continue,
        };
        let body: String = row.body.chars().take(400).collect();
        let notice = crate::envelope::Envelope::new("owed_reply")
            .attr("from", &row.sender)
            .attr("thread_id", &row.thread_id)
            .attr("event_id", &row.event_id)
            .attr("to", &to)
            .attr("waiting_minutes", waiting.to_string())
            .child(
                "note",
                "This question or blocker is still waiting. Answer with message.send: use the to address shown here and set reply_to to this event_id.",
            )
            .child("body", body)
            .render();
        notices.push((super::direct::recipient_session_id(&row.recipient), notice));
    }
    notices
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::Task;

    fn ask(store: &Store, from: &str, to: &str, kind: &str, key: &str, at: &str) -> String {
        let mut extra = serde_json::Map::new();
        extra.insert("kind".into(), kind.into());
        store
            .send_direct_message_typed(
                ("agent", from),
                ("agent", to),
                "b",
                key,
                at,
                None,
                None,
                None,
                extra,
            )
            .unwrap()
            .event_id
    }

    fn awaiting(store: &Store, event: &str) -> Option<String> {
        store
            .with_connection(|c| c.query_row("SELECT awaiting_reply FROM message_deliveries WHERE event_id = ?1 AND recipient_kind = 'agent' AND read_at IS NULL", [event], |r| r.get(0)))
            .unwrap()
    }

    #[test]
    fn open_thread_sweep_broadcasts_and_notifies_a_gated_attention_post() {
        let store = Store::open_in_memory().unwrap();
        store
            .create_agent(&crate::coordination::types::Agent {
                id: "snippet".into(),
                display_name: "snippet".into(),
                handle: "snippet".into(),
                kind: crate::coordination::types::AgentKind::Worker,
                status: crate::coordination::types::AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        let created = "2026-12-15T10:00:00Z";
        let origin = store
            .send_direct_message_typed(
                ("human", crate::coordination::LOCAL_HUMAN_ID),
                ("agent", "snippet"),
                "please follow up",
                "attention-origin",
                created,
                None,
                None,
                None,
                serde_json::Map::new(),
            )
            .unwrap();
        let item = store
            .track_open_thread(
                "snippet",
                "follow up",
                None,
                Some(&origin.event_id),
                Some(&origin.thread_id),
                created,
                "attention-item",
            )
            .unwrap();
        store
            .with_connection(|c| {
                c.execute(
                    "UPDATE open_threads SET state='open',phase='queued',queued_at=?2 WHERE id=?1",
                    rusqlite::params![item.id, created],
                )?;
                Ok(())
            })
            .unwrap();
        let mut autonomy = crate::mission_autonomy::AutonomyState::default();
        autonomy.settings.open_thread_posts = true;
        autonomy.settings.open_thread_post_agents = vec!["snippet".into()];
        autonomy.settings.quiet_start = None;
        autonomy.settings.quiet_end = None;
        crate::mission_autonomy::save_to(&store, &autonomy).unwrap();

        let now = DateTime::parse_from_rfc3339("2026-12-15T12:00:00Z")
            .unwrap()
            .to_utc();
        let mut broadcasted = Vec::new();
        let returned = open_thread_sweep_broadcast(&store, now, |event| {
            broadcasted.push(event.event_id.clone())
        });
        assert_eq!(returned.len(), 1);
        assert_eq!(broadcasted, vec![returned[0].event_id.clone()]);
        assert!(returned[0].payload.get("attention_post").is_some());
        assert!(store.attention_posts_pending_notify().unwrap().is_empty());
    }

    #[test]
    fn linked_follow_up_deadline_wakes_only_its_owner_once_and_preserves_review() {
        let store = Store::open_in_memory().unwrap();
        let at = |ts: &str| DateTime::parse_from_rfc3339(ts).unwrap().to_utc();
        let now = "2026-12-18T10:00:00Z";
        let due = "2026-12-18T11:00:00Z";
        let owner = "studio";
        let mut task = Task::filed_by_human(
            "t".into(),
            "approve the cut".into(),
            "d".into(),
            "studio-session".into(),
            0,
            now.into(),
        );
        task.status = TaskStatus::InReview;
        store.create_task(&task).unwrap();
        let tracked = store
            .track_open_thread_with_deadline(
                owner,
                "deliver the approved cut",
                None,
                None,
                None,
                now,
                "track",
                Some(due),
            )
            .unwrap();
        let linked = store
            .link_open_thread_task(&tracked.id, owner, tracked.version, &task.id, true, now)
            .unwrap()
            .unwrap();
        assert!(open_thread_sweep(&store, at("2026-12-18T10:59:59Z")).is_empty());
        assert!(
            store.list_open_threads(Some(owner), None).unwrap()[0]
                .check_inbox_id
                .is_none()
        );
        let mut updates = crate::session::subscribe_device_events();
        assert!(open_thread_sweep(&store, at(due)).is_empty());
        let current = store
            .list_open_threads(Some(owner), None)
            .unwrap()
            .pop()
            .unwrap();
        let mut received = Vec::new();
        while let Ok(event) = updates.try_recv() {
            if event["kind"] == "open_thread" && event["id"] == linked.id {
                received.push(event);
            }
        }
        assert_eq!(received.len(), 1);
        assert_eq!(received[0]["version"], current.version);
        assert!(received[0].get("title").is_none());
        let notice = current.check_inbox_id.as_ref().unwrap();
        let event = store.get_desk_event(owner, notice).unwrap().unwrap();
        assert!(event.wake);
        assert_eq!(event.payload["task_id"], task.id);
        assert_eq!(event.payload["deadline_at"], due);
        assert!(store.get_desk_event("other", notice).unwrap().is_none());
        assert_eq!(current.state, "tasked");
        assert!(
            store
                .update_open_thread(
                    &linked.id,
                    owner,
                    current.version,
                    Some("done"),
                    None,
                    None,
                    Some("time elapsed"),
                    owner,
                    "false-done",
                    due
                )
                .is_err()
        );
        store
            .resolve_desk_events(owner, std::slice::from_ref(notice), "noop", due)
            .unwrap();
        assert!(open_thread_sweep(&store, at("2026-12-19T12:00:00Z")).is_empty());
        let after = store
            .list_open_threads(Some(owner), None)
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(after.version, current.version);
        while let Ok(event) = updates.try_recv() {
            assert!(event["kind"] != "open_thread" || event["id"] != linked.id);
        }
        assert_eq!(after.chases, 0);
        assert_eq!(
            store.get_task(&task.id).unwrap().unwrap().status,
            TaskStatus::InReview
        );
    }

    #[test]
    fn follow_up_checks_share_one_wake_an_hour_and_wait_out_quiet_hours() {
        let store = Store::open_in_memory().unwrap();
        crate::mission_autonomy::save_to(
            &store,
            &crate::mission_autonomy::AutonomyState {
                settings: crate::mission_autonomy::AutonomySettings {
                    quiet_start: Some("22:00".into()),
                    quiet_end: Some("08:00".into()),
                    utc_offset_minutes: Some(0),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap();
        for (n, due) in ["02:00", "03:00", "08:20"].iter().enumerate() {
            store
                .track_open_thread_with_check(
                    "snippet",
                    &format!("chore {n}"),
                    None,
                    None,
                    None,
                    "2026-12-15T00:00:00Z",
                    &format!("k{n}"),
                    Some(&format!("2026-12-16T{due}:00Z")),
                )
                .unwrap();
        }
        let checks = |at: &str| {
            open_thread_sweep(&store, at.parse().unwrap());
            store
                .list_open_desk_events("snippet", 10)
                .unwrap()
                .into_iter()
                .filter(|e| e.kind == "loose_end")
                .count()
        };
        assert_eq!(checks("2026-12-16T04:00:00Z"), 0);
        assert_eq!(checks("2026-12-16T08:01:00Z"), 2);
        let batches = store.due_desk_batches("2026-12-16T08:01:00Z").unwrap();
        assert_eq!((batches.len(), batches[0].events.len()), (1, 2));
        assert_eq!(checks("2026-12-16T08:30:00Z"), 2);
        assert_eq!(checks("2026-12-16T09:02:00Z"), 3);
    }

    #[test]
    fn follow_ups_on_one_task_share_its_deadline_check() {
        let store = Store::open_in_memory().unwrap();
        let start = "2026-12-15T00:00:00Z";
        store
            .create_task(&Task::dispatched_to(
                "shared".into(),
                "sess".into(),
                "shared".into(),
                "brief".into(),
                vec![],
                crate::coordination::HandoffMode::Resume,
                "agent",
                "snippet",
                start.into(),
            ))
            .unwrap();
        let ids: Vec<String> = ["one", "two"]
            .iter()
            .map(|t| {
                store
                    .track_open_thread("snippet", t, None, None, None, start, t)
                    .unwrap()
                    .id
            })
            .collect();
        store
            .with_connection(|c| {
                c.execute(
                    "UPDATE open_threads SET state='tasked',phase='off',task_id='shared',deadline_at='2026-12-15T12:00:00Z'",
                    [],
                )
            })
            .unwrap();
        for at in ["2026-12-16T09:00:00Z", "2026-12-16T11:00:00Z"] {
            open_thread_sweep(&store, at.parse().unwrap());
        }
        let wakes = store.list_open_desk_events("snippet", 10).unwrap();
        assert_eq!(wakes.len(), 1);
        assert!(ids.iter().all(|id| wakes[0].summary.contains(id)));
    }

    #[test]
    fn open_thread_sweep_retries_are_bounded_and_only_legacy_checks_queue_attention() {
        let store = Store::open_in_memory().unwrap();
        let item = store
            .track_open_thread(
                "snippet",
                "check me",
                None,
                None,
                None,
                "2026-12-15T00:00:00Z",
                "ot-new",
            )
            .unwrap();
        let legacy = store
            .track_open_thread_with_check(
                "legacy-desk",
                "legacy check",
                None,
                None,
                None,
                "2026-12-15T00:00:00Z",
                "legacy",
                Some("2026-12-15T12:00:00Z"),
            )
            .unwrap();
        let mut now = DateTime::parse_from_rfc3339("2026-12-16T09:00:00Z")
            .unwrap()
            .to_utc();
        for ordinal in 1..=3 {
            open_thread_sweep(&store, now);
            let current = store
                .list_open_threads(Some("snippet"), Some("open"))
                .unwrap()
                .into_iter()
                .find(|x| x.id == item.id)
                .unwrap();
            assert_eq!(current.checks, ordinal);
            let id = current.check_inbox_id.as_ref().unwrap();
            let event = store.get_desk_event("snippet", id).unwrap().unwrap();
            assert_eq!(
                event.source_ref.as_deref(),
                Some(format!("loose:{}:{}:{}", item.id, item.cycle, ordinal).as_str())
            );
            now += chrono::Duration::hours(25);
            open_thread_sweep(&store, now);
            if ordinal < 3 {
                now += chrono::Duration::hours(24);
            }
        }
        open_thread_sweep(&store, now);
        let current = store
            .list_open_threads(Some("snippet"), Some("open"))
            .unwrap()
            .into_iter()
            .find(|x| x.id == item.id)
            .unwrap();
        assert_eq!(current.phase, "waiting_evidence");
        assert_eq!(current.checks, 3);
        assert_eq!(current.chases, 0);
        assert!(
            store
                .due_open_threads("2027-01-01T00:00:00Z", 100)
                .unwrap()
                .iter()
                .all(|r| r.id != item.id)
        );
        assert_eq!(
            store
                .list_open_threads(Some("legacy-desk"), None)
                .unwrap()
                .iter()
                .find(|r| r.id == legacy.id)
                .unwrap()
                .phase,
            "queued"
        );
    }

    #[test]
    fn question_and_blocker_are_owed_but_status_and_result_are_not() {
        let store = Store::open_in_memory().unwrap();
        let at = "2026-01-01T00:00:00+00:00";
        let q = ask(&store, "w", "mc", "question", "k1", at);
        let b = ask(&store, "w", "mc", "blocker", "k2", at);
        let s = ask(&store, "w", "mc", "status", "k3", at);
        let r = ask(&store, "w", "mc", "result", "k4", at);
        assert_eq!(awaiting(&store, &q).as_deref(), Some(at));
        assert_eq!(awaiting(&store, &b).as_deref(), Some(at));
        assert_eq!(awaiting(&store, &s), None);
        assert_eq!(awaiting(&store, &r), None);
    }

    #[test]
    fn only_a_targeted_answer_settles_what_is_owed() {
        let store = Store::open_in_memory().unwrap();
        let asked_at = "2026-01-01T00:00:00+00:00";
        let q = ask(&store, "w", "mc", "question", "k1", asked_at);
        let reply = |key, target| {
            let mut fields = serde_json::Map::new();
            crate::coordination::typed::apply_reply_and_reaction(&mut fields, target, None);
            store
                .send_direct_message_typed(
                    ("agent", "mc"),
                    ("agent", "w"),
                    "Here is the answer.",
                    key,
                    "2026-01-01T00:01:00+00:00",
                    None,
                    None,
                    None,
                    fields,
                )
                .unwrap()
        };
        reply("unquoted", None);
        assert_eq!(awaiting(&store, &q).as_deref(), Some(asked_at));
        reply("quoted", Some(&q));
        assert_eq!(awaiting(&store, &q), None);
        assert!(owed_sweep(&store, Utc::now()).is_empty());
    }

    #[test]
    fn the_sweep_nags_once_per_spell_and_at_most_twice() {
        let store = Store::open_in_memory().unwrap();
        let t0 = Utc::now() - chrono::Duration::minutes(30);
        ask(
            &store,
            "w",
            crate::lead::SESSION_ID,
            "question",
            "k1",
            &t0.to_rfc3339(),
        );
        let fresh = ask(
            &store,
            "w",
            crate::lead::SESSION_ID,
            "blocker",
            "k2",
            &Utc::now().to_rfc3339(),
        );
        let first = owed_sweep(&store, Utc::now());
        assert_eq!(first.len(), 1, "only the stale one");
        assert!(
            crate::envelope::is(&first[0].1, "owed_reply")
                && crate::envelope::attr(&first[0].1, "from").as_deref() == Some("w")
                && crate::envelope::attr(&first[0].1, "waiting_minutes").as_deref() == Some("30")
        );
        assert_eq!(first[0].0, crate::lead::SESSION_ID);
        assert!(
            owed_sweep(&store, Utc::now()).is_empty(),
            "not again within the spell"
        );
        assert_eq!(
            owed_sweep(&store, Utc::now() + chrono::Duration::minutes(25)).len(),
            2,
            "second nag, plus the now-stale one"
        );
        assert_eq!(
            owed_sweep(&store, Utc::now() + chrono::Duration::minutes(50)).len(),
            1,
            "the first is capped at two"
        );
        let _ = fresh;
    }

    fn running_task(store: &Store, id: &str, progress_minutes_ago: i64, expected: Option<u32>) {
        let t0 = (Utc::now() - chrono::Duration::hours(3)).to_rfc3339();
        let mut task = Task::filed_by_human(
            id.into(),
            id.into(),
            "d".into(),
            format!("s-{id}"),
            0,
            t0.clone(),
        );
        task.expected_minutes = expected;
        store.create_task(&task).unwrap();
        store.claim_task_for_dispatch(id, &t0).unwrap();
        let at = (Utc::now() - chrono::Duration::minutes(progress_minutes_ago)).to_rfc3339();
        store.touch_task_progress(id, &at).unwrap();
    }

    #[test]
    fn heartbeat_survives_restart_and_rearms_on_progress() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let db = Store::open(&path).unwrap();
        running_task(&db, "quiet", 12, None);
        drop(db);
        let db = Store::open(&path).unwrap();
        let now = Utc::now();
        assert!(sweep(&db, now, running).is_empty());
        assert_eq!(sweep(&db, now, idle), vec!["quiet"]);
        drop(db);
        let db = Store::open(&path).unwrap();
        assert!(db.due_rows("heartbeat", "9999", 1).unwrap().is_empty());
        db.touch_task_progress("quiet", &now.to_rfc3339()).unwrap();
        assert!(sweep(&db, now, idle).is_empty());
        assert_eq!(
            sweep(&db, now + chrono::Duration::minutes(11), idle),
            vec!["quiet"]
        );
    }

    fn idle(_: &str) -> Option<SessionProbe> {
        Some(SessionProbe {
            status: "idle".into(),
            why: None,
            question: None,
            last_said: None,
            ..Default::default()
        })
    }

    fn running(_: &str) -> Option<SessionProbe> {
        Some(SessionProbe {
            status: "running".into(),
            why: None,
            question: None,
            last_said: None,
            ..Default::default()
        })
    }

    #[test]
    fn an_idle_session_escalates_after_ten_minutes_with_its_last_message() {
        let store = Store::open_in_memory().unwrap();
        running_task(&store, "soon", 5, Some(90));
        running_task(&store, "parked", 12, Some(90));
        let said = |_: &str| {
            Some(SessionProbe {
                status: "idle".into(),
                why: None,
                question: None,
                last_said: Some("please log in".into()),
                ..Default::default()
            })
        };
        assert_eq!(sweep(&store, Utc::now(), said), vec!["parked".to_string()]);
        let task = store.get_task("parked").unwrap().unwrap();
        assert!(
            task.notifications
                .iter()
                .any(|n| n.kind == "stalled" && n.message.contains("please log in"))
        );
    }

    #[test]
    fn flags_after_max_of_floor_and_twice_expected_once_per_spell() {
        let store = Store::open_in_memory().unwrap();
        running_task(&store, "fresh", 5, None);
        running_task(&store, "quiet", 25, None);
        running_task(&store, "long", 25, Some(30));
        assert_eq!(
            sweep(&store, Utc::now(), running),
            vec!["quiet".to_string()]
        );
        assert!(
            sweep(&store, Utc::now(), running).is_empty(),
            "once per spell"
        );
        let task = store.get_task("quiet").unwrap().unwrap();
        assert!(
            task.notifications
                .iter()
                .any(|n| n.kind == "stalled" && n.message.contains("no progress since"))
        );
        assert_eq!(
            store.board_sub_status(&task).status_reason.as_deref(),
            Some("stalled")
        );
        assert!(
            store
                .board_sub_status(&task)
                .stalled_minutes
                .is_some_and(|m| m >= 25)
        );

        store
            .touch_task_progress("quiet", &Utc::now().to_rfc3339())
            .unwrap();
        let task = store.get_task("quiet").unwrap().unwrap();
        assert_eq!(
            store.board_sub_status(&task).status_reason.as_deref(),
            Some("working"),
            "progress retires the notice"
        );
    }

    #[test]
    fn a_waiting_worker_escalates_early_with_its_question() {
        let store = Store::open_in_memory().unwrap();
        running_task(&store, "ask", 12, None);
        let waiting = |_: &str| {
            Some(SessionProbe {
                status: "waiting_for_input".into(),
                why: None,
                question: Some("- which db?".into()),
                last_said: None,
                ..Default::default()
            })
        };
        assert_eq!(sweep(&store, Utc::now(), waiting), vec!["ask".to_string()]);
        let task = store.get_task("ask").unwrap().unwrap();
        assert!(
            task.notifications
                .iter()
                .any(|n| n.message.contains("which db?"))
        );
    }

    #[test]
    fn a_task_queued_behind_a_finished_one_is_not_flagged_by_the_stop() {
        let store = Store::open_in_memory().unwrap();
        running_task(&store, "first", 1, None);
        running_task(&store, "second", 1, None);
        store
            .complete_task(
                "first",
                TaskStatus::Done,
                crate::coordination::TaskResult {
                    summary: "ok".into(),
                    ..Default::default()
                },
                &Utc::now().to_rfc3339(),
            )
            .unwrap();
        assert!(sweep(&store, Utc::now(), idle).is_empty());
        assert!(
            store
                .get_task("second")
                .unwrap()
                .unwrap()
                .notifications
                .iter()
                .all(|n| n.kind != "stalled")
        );
    }

    #[test]
    fn legacy_rows_without_a_progress_stamp_are_backfilled_not_flagged() {
        let store = Store::open_in_memory().unwrap();
        running_task(&store, "old", 60, None);
        store
            .with_connection(|c| {
                Ok(c.execute(
                    "UPDATE tasks SET last_progress_at = NULL WHERE id = 'old'",
                    [],
                )?)
            })
            .unwrap();
        assert!(sweep(&store, Utc::now(), idle).is_empty());
        assert!(
            store
                .get_task("old")
                .unwrap()
                .unwrap()
                .last_progress_at
                .is_some()
        );
    }

    fn agent(store: &Store, id: &str) {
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

    fn accepted(
        store: &Store,
        id: &str,
        minutes_ago: i64,
        status: TaskStatus,
        seat: &str,
    ) -> String {
        let at = (Utc::now() - chrono::Duration::minutes(minutes_ago)).to_rfc3339();
        let mut task = Task::filed_by_human(
            id.into(),
            format!("T {id}"),
            "d".into(),
            format!("s-{id}"),
            0,
            at.clone(),
        );
        task.status = status;
        store.create_task(&task).unwrap();
        store
            .add_task_agent_full(id, "w", "implementer", None, "", seat, &at)
            .unwrap();
        at
    }

    fn wait_in(store: &Store, session: &str, desk: &str, minutes_ago: i64, ask: bool) {
        let at = (Utc::now() - chrono::Duration::minutes(minutes_ago)).to_rfc3339();
        let questions = serde_json::json!({"questions": [{"text": "Ship it?"}]});
        let scalar = if ask {
            serde_json::json!({"pending_question": questions})
        } else {
            serde_json::json!({})
        };
        store
            .save_session_scalar(
                session,
                "wk",
                "/tmp",
                Some("Worker"),
                "waiting_for_input",
                &scalar.to_string(),
                &at,
                &at,
            )
            .unwrap();
        store
            .set_session_role(session, "standard", Some(desk))
            .unwrap();
        let event = if ask {
            crate::harness::HarnessEvent::UserQuestion { questions }
        } else {
            crate::harness::HarnessEvent::AssistantText {
                text: "Shall I go on?".into(),
                quiet: false,
            }
        };
        store
            .append_conversation_events(session, &[event], &at)
            .unwrap();
    }

    #[test]
    fn an_invisible_ask_tells_its_desk_once_per_spell() {
        let store = Store::open_in_memory().unwrap();
        agent(&store, "w");
        wait_in(&store, "s-hidden", "w", 5, false);
        wait_in(&store, "s-asks", "w", 5, true);
        wait_in(&store, "s-fresh", "w", 0, false);
        let now = Utc::now();

        assert_eq!(
            invisible_ask_sweep(&store, now),
            vec!["s-hidden".to_string()]
        );
        assert!(invisible_ask_sweep(&store, now).is_empty());
        let open = store.list_open_desk_events("w", 10).unwrap();
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].kind, "invisible_ask");
        assert!(open[0].summary.contains("[Worker](session:s-hidden)"));

        store
            .resolve_desk_events("w", &[open[0].id.clone()], "noop", &now.to_rfc3339())
            .unwrap();
        assert!(invisible_ask_sweep(&store, now).is_empty());

        wait_in(&store, "s-hidden", "w", 3, false);
        assert_eq!(
            invisible_ask_sweep(&store, now),
            vec!["s-hidden".to_string()]
        );
    }

    #[test]
    fn seen_brief_survives_restart_and_history_pruning() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let db = Store::open(&path).unwrap();
        agent(&db, "w");
        accepted(&db, "started", 15, TaskStatus::InProgress, "active");
        let mut state = crate::harness::HarnessState::blank("/tmp", None);
        state.events.push(crate::harness::HarnessEvent::Steer {
            text: "started".into(),
        });
        db.import_session("s-started", "wk", &state, &Default::default())
            .unwrap();
        assert!(not_started_sweep(&db, Utc::now(), running).is_empty());
        db.with_connection(|c| c.execute_batch("DELETE FROM session_events"))
            .unwrap();
        drop(db);
        let db = Store::open(&path).unwrap();
        assert!(db.due_rows("not_started", "9999", 1).unwrap().is_empty());
        assert!(not_started_sweep(&db, Utc::now(), running).is_empty());
    }

    #[test]
    fn pending_ask_is_backfilled_and_not_replayed_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let db = Store::open(&path).unwrap();
        agent(&db, "w");
        wait_in(&db, "hidden", "w", 3, false);
        db.with_connection(|c| {
            c.execute_batch(
                "DROP TRIGGER due_invisible_ask;
            DROP TRIGGER due_invisible_ask_update; DROP TRIGGER due_invisible_ask_delete;
            DELETE FROM due_rows",
            )
        })
        .unwrap();
        drop(db);
        let db = Store::open(&path).unwrap();
        assert_eq!(invisible_ask_sweep(&db, Utc::now()), vec!["hidden"]);
        drop(db);
        let db = Store::open(&path).unwrap();
        assert!(invisible_ask_sweep(&db, Utc::now()).is_empty());
    }

    #[test]
    fn restart_keeps_the_second_nag_deadline_and_cap() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let db = Store::open(&path).unwrap();
        let now = Utc::now();
        let minutes = chrono::Duration::minutes;
        ask(
            &db,
            "w",
            "mc",
            "question",
            "q",
            &(now - minutes(30)).to_rfc3339(),
        );
        assert_eq!(owed_sweep(&db, now).len(), 1);
        drop(db);
        let db = Store::open(&path).unwrap();
        assert!(owed_sweep(&db, now + minutes(20)).is_empty());
        assert_eq!(owed_sweep(&db, now + minutes(21)).len(), 1);
        assert!(owed_sweep(&db, now + minutes(60)).is_empty());
    }

    fn not_started_notes(store: &Store, id: &str) -> Vec<String> {
        store
            .get_task(id)
            .unwrap()
            .unwrap()
            .notifications
            .into_iter()
            .filter(|n| n.kind == "not_started")
            .map(|n| n.message)
            .collect()
    }

    #[test]
    fn an_accepted_task_that_never_got_its_brief_is_flagged_twice_then_left_alone() {
        let store = Store::open_in_memory().unwrap();
        agent(&store, "w");
        accepted(&store, "ns-fresh", 1, TaskStatus::Todo, "active");
        accepted(&store, "ns-queued", 3, TaskStatus::Todo, "active");
        accepted(&store, "ns-offered", 30, TaskStatus::Todo, "offered");
        accepted(&store, "ns-started", 30, TaskStatus::InProgress, "active");
        let mut state = crate::harness::HarnessState::blank("/tmp", None);
        state.events.push(crate::harness::HarnessEvent::Steer {
            text: "<lead_task task_id=\"ns-started\" title=\"T\">brief</lead_task>".into(),
        });
        store
            .import_session("s-ns-started", "wk", &state, &Default::default())
            .unwrap();

        let now = Utc::now();
        assert_eq!(
            not_started_sweep(&store, now, running),
            vec!["ns-queued".to_string()]
        );
        let notes = not_started_notes(&store, "ns-queued");
        assert!(
            notes[0].contains("not started 3 min") && notes[0].contains("which is running"),
            "{notes:?}"
        );
        assert!(notes[0].contains("do not file a duplicate"), "{notes:?}");
        assert!(
            not_started_sweep(&store, now, running).is_empty(),
            "once per stage"
        );

        let later = now + chrono::Duration::minutes(10);
        let mut second = not_started_sweep(&store, later, running);
        second.sort();
        assert_eq!(
            second,
            vec!["ns-fresh".to_string(), "ns-queued".to_string()]
        );
        assert!(
            not_started_sweep(&store, later + chrono::Duration::hours(1), running)
                .iter()
                .all(|id| id != "ns-queued")
        );
        assert_eq!(
            not_started_notes(&store, "ns-queued").len(),
            2,
            "at most two notices"
        );
        assert!(not_started_notes(&store, "ns-started").is_empty());
        assert!(not_started_notes(&store, "ns-offered").is_empty());
        assert_eq!(
            store.list_tasks(None, None).unwrap().len(),
            4,
            "nothing is re-filed"
        );
    }

    #[test]
    fn a_task_chained_behind_a_running_one_names_what_it_waits_on() {
        let store = Store::open_in_memory().unwrap();
        agent(&store, "w");
        let at = accepted(&store, "ns-busy", 0, TaskStatus::InProgress, "offered");
        accepted(&store, "ns-after", 5, TaskStatus::Blocked, "active");
        store
            .link_tasks(&crate::coordination::TaskLink {
                from_task_id: "ns-busy".into(),
                to_task_id: "ns-after".into(),
                kind: crate::coordination::TaskLinkKind::Blocks,
                created_at: at,
            })
            .unwrap();
        assert_eq!(
            not_started_sweep(&store, Utc::now(), running),
            vec!["ns-after".to_string()]
        );
        let notes = not_started_notes(&store, "ns-after");
        assert!(
            notes[0].contains("waits on [T ns-busy](task:ns-busy) (in_progress)"),
            "{notes:?}"
        );
        assert!(
            notes[0].contains("start it in its own session"),
            "{notes:?}"
        );
        assert_eq!(
            store.get_task("ns-after").unwrap().unwrap().status,
            TaskStatus::Blocked
        );
    }

    #[test]
    fn an_idle_session_that_never_got_its_brief_is_redelivered_once() {
        let store = Store::open_in_memory().unwrap();
        agent(&store, "w");
        let at = accepted(&store, "ns-lost", 3, TaskStatus::Todo, "active");
        store.claim_task_for_dispatch("ns-lost", &at).unwrap();
        assert_eq!(
            store.get_task("ns-lost").unwrap().unwrap().status,
            TaskStatus::InProgress
        );

        let now = Utc::now();
        assert_eq!(
            not_started_sweep(&store, now, idle),
            vec!["ns-lost".to_string()]
        );
        let task = store.get_task("ns-lost").unwrap().unwrap();
        assert_eq!(
            task.status,
            TaskStatus::Todo,
            "handed back to the dispatcher"
        );
        assert!(task.reporting_session.is_none());
        assert!(not_started_notes(&store, "ns-lost")[0].contains("delivering it again once"));

        store
            .claim_task_for_dispatch("ns-lost", &now.to_rfc3339())
            .unwrap();
        let later = now + chrono::Duration::minutes(11);
        assert_eq!(
            not_started_sweep(&store, later, idle),
            vec!["ns-lost".to_string()]
        );
        assert_eq!(
            store.get_task("ns-lost").unwrap().unwrap().status,
            TaskStatus::InProgress,
            "only the first notice re-delivers"
        );
        assert!(not_started_notes(&store, "ns-lost")[1].contains("which is idle"));
    }

    #[test]
    fn the_seat_sweep_releases_seats_turns_and_leases_of_terminal_tasks() {
        let store = Store::open_in_memory().unwrap();
        agent(&store, "w");
        let now = Utc::now().to_rfc3339();
        let mut task = Task::filed_by_human(
            "st1".into(),
            "t".into(),
            "d".into(),
            "sess-main".into(),
            0,
            now.clone(),
        );
        task.status = TaskStatus::Done;
        store.create_task(&task).unwrap();
        store
            .add_task_agent_full(
                "st1",
                "w",
                "implementer",
                Some("sess-w"),
                "",
                "active",
                &now,
            )
            .unwrap();
        store.open_turn("st1", "w", "sess-w", "{}", &now).unwrap();
        assert!(store.lease_of("st1").unwrap().is_some());
        assert_eq!(seat_sweep(&store, Utc::now()), vec!["st1".to_string()]);
        assert_eq!(store.list_task_agents("st1").unwrap()[0].status, "released");
        assert!(store.open_turn_of("st1").unwrap().is_none());
        assert!(store.lease_of("st1").unwrap().is_none());
        assert!(
            seat_sweep(&store, Utc::now()).is_empty(),
            "nothing left to do"
        );
    }

    #[test]
    fn a_takeover_parks_only_the_seat_in_that_session_once() {
        let store = Store::open_in_memory().unwrap();
        agent(&store, "w");
        agent(&store, "x");
        let now = Utc::now().to_rfc3339();
        for (id, agent_id, session) in [("pk1", "w", "sess-w"), ("pk2", "x", "sess-x")] {
            let mut task = Task::filed_by_human(
                id.into(),
                "t".into(),
                "d".into(),
                session.into(),
                0,
                now.clone(),
            );
            task.status = TaskStatus::InProgress;
            store.create_task(&task).unwrap();
            store
                .add_task_agent_full(
                    id,
                    agent_id,
                    "implementer",
                    Some(session),
                    "",
                    "active",
                    &now,
                )
                .unwrap();
            store.open_turn(id, agent_id, session, "{}", &now).unwrap();
        }
        assert_eq!(
            crate::members::park_seats_in(&store, "sess-w", &now),
            vec!["pk1".to_string()]
        );
        assert_eq!(store.list_task_agents("pk1").unwrap()[0].status, "parked");
        assert!(store.open_turn_of("pk1").unwrap().is_none());
        assert!(store.lease_of("pk1").unwrap().is_none());
        assert_eq!(store.list_task_agents("pk2").unwrap()[0].status, "active");
        assert!(store.lease_of("pk2").unwrap().is_some());
        let thread = store.get_task("pk1").unwrap().unwrap().thread_id;
        let events = store.events_for_thread(&thread, 0, 100).unwrap();
        assert!(events.iter().any(|e| e.event_type == "task.seat_parked"));
        assert!(crate::members::park_seats_in(&store, "sess-w", &now).is_empty());
        assert!(seat_sweep(&store, Utc::now()).is_empty());
    }

    fn recorded_process(
        workspace: &Path,
        id: &str,
        owner: Option<&str>,
        pid: u32,
    ) -> std::path::PathBuf {
        std::fs::create_dir_all(crate::bg::bg_dir(workspace)).unwrap();
        let log = crate::bg::log_path(workspace, id);
        std::fs::File::create(&log).unwrap();
        crate::bg::record(workspace, id, "build", None, pid, owner).unwrap();
        log
    }

    fn file_watch(path: &Path) -> WatchRecord {
        WatchRecord {
            id: "watch-1".into(),
            label: "build".into(),
            path: path.display().to_string(),
            filter: None,
            offset: 0,
            created_at: Utc::now().to_rfc3339(),
        }
    }

    fn probe_watching(workspace: &Path, path: &Path) -> impl Fn(&str) -> Option<SessionProbe> {
        let workspace = workspace.display().to_string();
        let watch = file_watch(path);
        move |_| {
            Some(SessionProbe {
                status: "idle".into(),
                workspace: workspace.clone(),
                watches: vec![watch.clone()],
                ..Default::default()
            })
        }
    }

    #[test]
    fn declared_waits_count_only_with_a_live_deadline() {
        let store = Store::open_in_memory().unwrap();
        for id in ["future", "expired", "missing", "invalid", "empty"] {
            running_task(&store, id, 25, None);
        }
        let now = Utc::now();
        let future = (now + chrono::Duration::hours(1)).to_rfc3339();
        let past = (now - chrono::Duration::hours(1)).to_rfc3339();
        let probe = move |session: &str| {
            let waiting = |until: Option<String>| {
                Some(crate::harness::StatusWhy::WaitingOn {
                    on: Some("CI".into()),
                    until,
                })
            };
            let why = match session {
                "s-future" => waiting(Some(future.clone())),
                "s-expired" => waiting(Some(past.clone())),
                "s-missing" => waiting(None),
                "s-invalid" => waiting(Some("soon".into())),
                "s-empty" => Some(crate::harness::StatusWhy::WaitingOn {
                    on: Some(" ".into()),
                    until: Some(future.clone()),
                }),
                _ => None,
            };
            Some(SessionProbe {
                status: "idle".into(),
                why,
                ..Default::default()
            })
        };
        let mut flagged = sweep(&store, now, probe);
        flagged.sort();
        assert_eq!(flagged, vec!["empty", "expired", "invalid", "missing"]);
        assert!(
            store
                .get_task("future")
                .unwrap()
                .unwrap()
                .notifications
                .iter()
                .all(|n| n.kind != "stalled")
        );
    }

    #[test]
    fn a_watch_on_a_live_owned_process_counts_as_aliveness() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open_in_memory().unwrap();
        running_task(&store, "watch", 25, None);
        let log = recorded_process(
            dir.path(),
            "build001",
            Some("s-watch"),
            std::process::id(),
        );
        assert!(
            sweep(&store, Utc::now(), probe_watching(dir.path(), &log)).is_empty(),
            "a live owned process behind the watch is aliveness"
        );
        let err = crate::bg::err_path(dir.path(), "build001");
        std::fs::File::create(&err).unwrap();
        assert!(sweep(&store, Utc::now(), probe_watching(dir.path(), &err)).is_empty());
    }

    #[test]
    fn a_lane_process_counts_as_owned_by_its_parent_session() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open_in_memory().unwrap();
        running_task(&store, "lane-watch", 25, None);
        let log = recorded_process(
            dir.path(),
            "lane0001",
            Some("lane-1"),
            std::process::id(),
        );
        let workspace = dir.path().display().to_string();
        let watch = file_watch(&log);
        let probe = move |_session: &str| {
            Some(SessionProbe {
                status: "idle".into(),
                workspace: workspace.clone(),
                watches: vec![watch.clone()],
                lane_ids: vec!["lane-1".into()],
                ..Default::default()
            })
        };
        assert!(sweep(&store, Utc::now(), probe).is_empty());
    }

    #[test]
    fn a_future_scheduled_wake_bounds_only_a_file_watch_wait() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open_in_memory().unwrap();
        for id in [
            "bounded-wake",
            "expired-wake",
            "wake-only",
            "watch-only",
            "attempted-wake",
        ] {
            running_task(&store, id, 25, None);
        }
        let now = Utc::now();
        let created = now.to_rfc3339();
        let future = (now + chrono::Duration::hours(1)).to_rfc3339();
        let past = (now - chrono::Duration::hours(1)).to_rfc3339();
        for (session, due) in [
            ("s-bounded-wake", future.clone()),
            ("s-expired-wake", past),
            ("s-wake-only", future.clone()),
            ("s-attempted-wake", future),
        ] {
            store
                .schedule_followup(session, None, &due, "check the external result", &created)
                .unwrap();
        }
        store
            .with_connection(|conn| {
                Ok(conn.execute(
                    "UPDATE wakes SET last_error = 'awaiting session receipt' WHERE session_id = 's-attempted-wake'",
                    [],
                )?)
            })
            .unwrap();
        let watched_file = dir.path().join("external.log");
        std::fs::write(&watched_file, "waiting\n").unwrap();
        let workspace = dir.path().display().to_string();
        let probe = move |session: &str| {
            let watches = if session == "s-wake-only" {
                Vec::new()
            } else {
                vec![file_watch(&watched_file)]
            };
            Some(SessionProbe {
                status: "idle".into(),
                workspace: workspace.clone(),
                watches,
                ..Default::default()
            })
        };
        let mut flagged = sweep(&store, now, probe);
        flagged.sort();
        assert_eq!(
            flagged,
            vec!["attempted-wake", "expired-wake", "wake-only", "watch-only"]
        );
        assert!(
            store
                .get_task("bounded-wake")
                .unwrap()
                .unwrap()
                .notifications
                .iter()
                .all(|n| n.kind != "stalled")
        );
    }

    #[test]
    fn watches_end_when_their_process_is_exited_or_unowned() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open_in_memory().unwrap();
        for id in ["exited", "foreign", "unowned", "plain"] {
            running_task(&store, id, 25, None);
        }
        let mut child = std::process::Command::new("sh")
            .arg("-c")
            .arg("exit 0")
            .spawn()
            .unwrap();
        let exited_pid = child.id();
        child.wait().unwrap();
        let exited = recorded_process(dir.path(), "exit0001", Some("s-exited"), exited_pid);
        let foreign = recorded_process(
            dir.path(),
            "foreign1",
            Some("another-session"),
            std::process::id(),
        );
        let unowned = recorded_process(dir.path(), "unown001", None, std::process::id());
        let plain = dir.path().join("external.log");
        std::fs::write(&plain, "waiting\n").unwrap();
        let workspace = dir.path().display().to_string();
        let probe = move |session: &str| {
            let path = match session {
                "s-exited" => &exited,
                "s-foreign" => &foreign,
                "s-unowned" => &unowned,
                "s-plain" => &plain,
                _ => &exited,
            };
            Some(SessionProbe {
                status: "idle".into(),
                workspace: workspace.clone(),
                watches: vec![file_watch(path)],
                ..Default::default()
            })
        };
        let mut flagged = sweep(&store, Utc::now(), probe);
        flagged.sort();
        assert_eq!(flagged, vec!["exited", "foreign", "plain", "unowned"]);
    }

    #[test]
    fn declared_wait_is_active_only_until_deadline() {
        let now = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let future = Some(crate::harness::StatusWhy::WaitingOn {
            on: Some("review".into()),
            until: Some("2026-01-01T01:00:00Z".into()),
        });
        assert!(active_declared_wait(&future, now));
        let past = Some(crate::harness::StatusWhy::WaitingOn {
            on: Some("review".into()),
            until: Some("2025-12-31T23:00:00Z".into()),
        });
        assert!(!active_declared_wait(&past, now));
        assert!(!active_declared_wait(
            &Some(crate::harness::StatusWhy::TurnEnd),
            now
        ));
        assert!(!active_declared_wait(
            &Some(crate::harness::StatusWhy::WaitingOn {
                on: Some("review".into()),
                until: None,
            }),
            now
        ));
        assert!(!active_declared_wait(
            &Some(crate::harness::StatusWhy::WaitingOn {
                on: Some("review".into()),
                until: Some("soon".into()),
            }),
            now
        ));
    }
}
