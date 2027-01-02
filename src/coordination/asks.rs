//! Whether the agent responsible for a user's message has dealt with it. The
//! nudge, delayed wakes, round failover and owner checks all read this one state.

use std::collections::HashMap;

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use super::types::CoordinationEvent;
use super::{Store, StoreError};

pub(crate) const ASK_NO_REPLY_MINUTES: i64 = 30;
const ASK_RESULT_MINUTES: i64 = 12 * 60;
const ASK_AFTER_TASK_MINUTES: i64 = 30;
const ASK_WINDOW_DAYS: i64 = 7;
const EXCERPT_CHARS: usize = 120;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AskState {
    Unseen,
    /// Someone replied. `promised` when they said it is still to come, or
    /// started a task: then settling the wake does not make it delivered.
    Engaged {
        since: String,
        promised: bool,
    },
    /// The agent asked the user something back.
    WaitingOnUser,
    Closed(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Answer,
    Status,
    Question,
    /// No stage given, so it may be an acknowledgement or the result.
    Plain,
}

#[derive(Debug, Clone)]
struct Line {
    id: String,
    actor: String,
    human: bool,
    at: String,
    reply_to: Option<String>,
    stage: Stage,
}

#[derive(Debug, Clone, Default)]
struct Responsible {
    owner: String,
    /// Who handed the round on: their earlier posts do not engage the assignee.
    handed_by: Option<String>,
}

#[derive(Debug, Clone)]
struct Ask {
    id: String,
    owner: String,
    handed_by: Option<String>,
    state: AskState,
}

impl Ask {
    fn engaged(&self) -> bool {
        matches!(self.state, AskState::Engaged { .. })
    }
}

fn fold(lines: &[Line], responsible: &HashMap<String, Responsible>) -> Vec<Ask> {
    let mut asks: Vec<Ask> = Vec::new();
    for line in lines {
        if line.human {
            let Some(who) = responsible.get(&line.id) else {
                continue;
            };
            // The user's next message to the same agent carries the question on.
            for ask in asks.iter_mut().filter(|a| {
                a.state == AskState::WaitingOnUser
                    && (a.owner == who.owner || line.reply_to.as_deref() == Some(a.id.as_str()))
            }) {
                ask.state = AskState::Closed("user_replied");
            }
            asks.push(Ask {
                id: line.id.clone(),
                owner: who.owner.clone(),
                handed_by: who.handed_by.clone(),
                state: AskState::Unseen,
            });
            continue;
        }
        let engaged = AskState::Engaged {
            since: line.at.clone(),
            promised: line.stage == Stage::Status,
        };
        let target = line
            .reply_to
            .as_deref()
            .and_then(|id| asks.iter().position(|a| a.id == id));
        if let Some(target) = target {
            if line.stage != Stage::Answer
                && asks[target].handed_by.as_deref() == Some(line.actor.as_str())
            {
                continue;
            }
            let state = match line.stage {
                Stage::Answer | Stage::Plain => AskState::Closed("answered"),
                Stage::Status => engaged,
                Stage::Question => AskState::WaitingOnUser,
            };
            // One reply to the last message of a burst covers the burst.
            for ask in asks[..target]
                .iter_mut()
                .filter(|a| a.state == AskState::Unseen && a.owner == line.actor)
            {
                ask.state = state.clone();
            }
            let ask = &mut asks[target];
            if !matches!(ask.state, AskState::Closed(_)) {
                // Whoever says they are on it owes the result.
                ask.owner = line.actor.clone();
                match &mut ask.state {
                    AskState::Engaged { promised, .. } if line.stage == Stage::Status => {
                        *promised = true;
                    }
                    current => *current = state,
                }
            }
            continue;
        }
        if line.reply_to.is_some() {
            continue;
        }
        let mine = |a: &Ask| a.owner == line.actor && a.handed_by.as_deref() != Some(&line.actor);
        let next = if line.stage == Stage::Question {
            AskState::WaitingOnUser
        } else {
            engaged
        };
        if asks.iter().any(|a| mine(a) && a.state == AskState::Unseen) {
            for ask in asks
                .iter_mut()
                .filter(|a| mine(a) && a.state == AskState::Unseen)
            {
                ask.state = next.clone();
            }
        } else {
            // A later post is the result only when it can belong to one ask.
            let owed: Vec<usize> = (0..asks.len())
                .filter(|i| mine(&asks[*i]) && asks[*i].engaged())
                .collect();
            if let [only] = owed[..]
                && matches!(line.stage, Stage::Answer | Stage::Plain)
            {
                asks[only].state = AskState::Closed("later_post");
            }
        }
    }
    asks
}

fn stage_of(payload: &Value) -> Stage {
    match payload["reply_stage"].as_str() {
        Some("status") => Stage::Status,
        Some("clarification") => Stage::Question,
        _ if payload.get("choices").is_some_and(|c| !c.is_null()) => Stage::Question,
        Some("answer") => Stage::Answer,
        _ => Stage::Plain,
    }
}

fn thread_lines(conn: &Connection, thread: &str, from: i64) -> rusqlite::Result<Vec<Line>> {
    conn.prepare_cached(
        "SELECT event_id,actor_kind,actor_id,created_at,payload_json FROM board_events
         WHERE thread_id=?1 AND sequence>=?2 AND event_type='group_message'
           AND actor_kind IN ('human','agent')
           AND json_extract(payload_json,'$.unsent') IS NULL
           AND json_extract(payload_json,'$.reaction') IS NULL
           AND json_extract(payload_json,'$.notice') IS NULL
           AND json_extract(payload_json,'$.attention_post') IS NULL
         ORDER BY sequence",
    )?
    .query_map(params![thread, from], |r| {
        let payload: Value = serde_json::from_str(&r.get::<_, String>(4)?).unwrap_or_default();
        Ok(Line {
            id: r.get(0)?,
            human: r.get::<_, String>(1)? == "human",
            actor: r.get(2)?,
            at: r.get(3)?,
            reply_to: payload["in_reply_to"].as_str().map(str::to_string),
            stage: stage_of(&payload),
        })
    })?
    .collect()
}

/// The round lead while the message heads a round, else whoever it was sent to.
fn responsible(conn: &Connection, message: &str) -> rusqlite::Result<Option<Responsible>> {
    let round = conn
        .prepare_cached(
            "SELECT lead_agent,assigned_by FROM group_rounds WHERE latest_event_id=?1
             ORDER BY opened_at DESC LIMIT 1",
        )?
        .query_row([message], |r| {
            Ok(Responsible {
                owner: r.get(0)?,
                handed_by: r.get(1)?,
            })
        })
        .optional()?;
    if round.is_some() {
        return Ok(round);
    }
    conn.prepare_cached(
        "SELECT recipient_id FROM message_deliveries
         WHERE event_id=?1 AND recipient_kind='group' ORDER BY rowid LIMIT 1",
    )?
    .query_row([message], |r| {
        Ok(Responsible {
            owner: r.get(0)?,
            handed_by: None,
        })
    })
    .optional()
}

fn thread_asks(conn: &Connection, thread: &str, from: i64) -> rusqlite::Result<Vec<Ask>> {
    let lines = thread_lines(conn, thread, from)?;
    let mut who = HashMap::new();
    for line in lines.iter().filter(|l| l.human) {
        if let Some(r) = responsible(conn, &line.id)? {
            who.insert(line.id.clone(), r);
        }
    }
    let mut asks = fold(&lines, &who);
    for ask in &mut asks {
        if let AskState::Engaged { promised, .. } = &mut ask.state
            && !*promised
        {
            *promised = linked_task(conn, &ask.id)?.is_some();
        }
        if let Some(reason) = settled_elsewhere(conn, ask)? {
            ask.state = AskState::Closed(reason);
        } else if ask.state == AskState::Unseen
            && let Some(task) = linked_task(conn, &ask.id)?
        {
            ask.owner = task.owner;
            ask.state = AskState::Engaged {
                since: task.created_at,
                promised: true,
            };
        }
    }
    Ok(asks)
}

/// How each user message from `first` on stands, in words a late reader can act
/// on. Reads from the ask window before `first`: an earlier ask that is still
/// open decides whether a later post answered this one.
pub(super) fn standing(
    conn: &Connection,
    thread: &str,
    first: i64,
) -> rusqlite::Result<HashMap<String, String>> {
    let at: String = conn.query_row(
        "SELECT created_at FROM board_events WHERE thread_id=?1 AND sequence=?2",
        params![thread, first],
        |r| r.get(0),
    )?;
    let from: i64 = conn.query_row(
        "SELECT COALESCE(MIN(sequence),?2) FROM board_events
         WHERE thread_id=?1 AND sequence<=?2 AND event_type='group_message'
           AND actor_kind='human' AND created_at>=?3",
        params![thread, first, plus(&at, -ASK_WINDOW_DAYS * 24 * 60)],
        |r| r.get(0),
    )?;
    Ok(thread_asks(conn, thread, from)?
        .into_iter()
        .map(|ask| {
            let text = match ask.state {
                AskState::Unseen => format!("unanswered, with {}", ask.owner),
                AskState::Engaged { .. } => format!("being handled by {}", ask.owner),
                AskState::WaitingOnUser => format!("{} asked the user back", ask.owner),
                AskState::Closed("answered" | "later_post") => {
                    format!("answered by {}", ask.owner)
                }
                AskState::Closed(_) => format!("settled, with {}", ask.owner),
            };
            (ask.id, text)
        })
        .collect())
}

/// Outcomes that are not posts: a follow-up took over, the lead released the
/// round, or the owner settled its own wake.
fn settled_elsewhere(conn: &Connection, ask: &Ask) -> rusqlite::Result<Option<&'static str>> {
    if matches!(ask.state, AskState::Closed(_)) {
        return Ok(None);
    }
    let yes = |sql: &str| -> rusqlite::Result<bool> {
        conn.prepare_cached(&format!("SELECT EXISTS({sql})"))?
            .query_row(params![ask.id, ask.owner], |r| r.get(0))
    };
    const WAKE: &str = "SELECT 1 FROM loose_origins lo JOIN desk_inbox di ON di.id=lo.inbox_id
        WHERE lo.message_id=?1 AND di.resolved_at IS NOT NULL
          AND (di.agent_id=?2 OR (lo.eligible=1 AND di.settled_via='message.group'))";
    if yes("SELECT 1 FROM open_threads WHERE origin_message=?1 AND kind='thread' AND ?2=?2")? {
        return Ok(Some("tracked"));
    }
    if yes(
        "SELECT 1 FROM group_rounds WHERE latest_event_id=?1 AND lead_agent=?2 AND status='released'",
    )? {
        return Ok(Some("released"));
    }
    if matches!(
        ask.state,
        AskState::Engaged {
            promised: false,
            ..
        }
    ) && yes(&format!(
        "{WAKE} AND di.resolution IN ('ack','noop') AND COALESCE(di.settled_via,'')<>'task.start'"
    ))? {
        return Ok(Some("settled_by_post"));
    }
    if yes(
        "SELECT 1 FROM desk_inbox WHERE agent_id=?2 AND source_ref='unanswered:'||?1 AND resolution='noop'",
    )? {
        return Ok(Some("owner_noop"));
    }
    // The owner read it and chose to say nothing.
    if ask.state == AskState::Unseen && yes(&format!("{WAKE} AND di.resolution='noop'"))? {
        let (thread, sequence): (String, i64) = conn.query_row(
            "SELECT thread_id,sequence FROM board_events WHERE event_id=?1",
            [&ask.id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if super::catch_up::has_read(conn, &ask.owner, &thread, sequence)? {
            return Ok(Some("read"));
        }
    }
    if ask.state == AskState::Unseen
        && yes(&format!(
            "{WAKE} AND di.resolution IN ('noop','ack') AND EXISTS(SELECT 1 FROM board_events e
               WHERE e.thread_id=lo.thread_id AND e.actor_kind='agent' AND e.actor_id=?2
                 AND json_extract(e.payload_json,'$.reaction') IS NOT NULL
                 AND json_extract(e.payload_json,'$.in_reply_to')=?1)"
        ))?
    {
        return Ok(Some("reacted"));
    }
    Ok(None)
}

/// The recorded (message, thread) a task serves, if this desk can still see it.
pub(super) fn task_origin(
    conn: &Connection,
    desk: &str,
    task: &str,
) -> rusqlite::Result<Option<(String, String)>> {
    let found: Option<(String, String)> = conn
        .query_row(
            "SELECT e.event_id,e.thread_id FROM tasks t JOIN board_events e ON e.event_id=t.origin_message
             WHERE t.id=?1",
            [task],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((message, thread)) = found else {
        return Ok(None);
    };
    let problem = super::attention::human_origin_problem(conn, desk, &message, &thread)?;
    Ok(problem.is_none().then_some((message, thread)))
}

struct LinkedTask {
    owner: String,
    created_at: String,
    status: String,
    title: String,
    moved_at: String,
    has_file: bool,
}

fn linked_task(conn: &Connection, message: &str) -> rusqlite::Result<Option<LinkedTask>> {
    conn.prepare_cached(
        "SELECT created_by_id,created_at,status,title,
                COALESCE(completed_at,last_progress_at,updated_at),
                COALESCE(result_json,'') LIKE '%\"artifact:%'
         FROM tasks WHERE origin_message=?1 OR id IN (
             SELECT settled_link FROM desk_inbox WHERE source_ref=?1 AND settled_via='task.start')
         ORDER BY created_at DESC LIMIT 1",
    )?
    .query_row([message], |r| {
        Ok(LinkedTask {
            owner: r.get(0)?,
            created_at: r.get(1)?,
            status: r.get(2)?,
            title: r.get(3)?,
            moved_at: r.get(4)?,
            has_file: r.get(5)?,
        })
    })
    .optional()
}

/// One user message that still needs something from its owner.
pub(super) struct OwedAsk {
    pub message: String,
    pub thread: String,
    pub owner: String,
    pub title: String,
    pub reason: &'static str,
    pub due_at: String,
    pub spell: String,
}

#[derive(Default)]
pub(super) struct AskLedger {
    pub owed: Vec<OwedAsk>,
    pub closed: HashMap<String, &'static str>,
}

fn owed(
    conn: &Connection,
    message: &str,
    thread: &str,
    owner: &str,
    asked_at: &str,
    state: &AskState,
) -> rusqlite::Result<Option<OwedAsk>> {
    let (reason, due_at, spell) = match state {
        AskState::Unseen => (
            "no_reply",
            plus(asked_at, ASK_NO_REPLY_MINUTES),
            format!("unseen:{owner}"),
        ),
        AskState::Engaged { since, .. } => match linked_task(conn, message)? {
            Some(task) if matches!(task.status.as_str(), "done" | "failed" | "cancelled") => (
                if task.has_file {
                    "file_not_sent"
                } else {
                    "no_result"
                },
                plus(&task.moved_at, ASK_AFTER_TASK_MINUTES),
                format!("task:{}:{}", task.status, task.moved_at),
            ),
            Some(task) => (
                "no_result",
                plus(&task.moved_at, ASK_RESULT_MINUTES),
                format!("task:{}", task.moved_at),
            ),
            None => (
                "no_result",
                plus(since, ASK_RESULT_MINUTES),
                format!("engaged:{owner}:{since}"),
            ),
        },
        AskState::WaitingOnUser | AskState::Closed(_) => return Ok(None),
    };
    Ok(Some(OwedAsk {
        title: excerpt(conn, message)?,
        message: message.into(),
        thread: thread.into(),
        owner: owner.into(),
        reason,
        due_at,
        spell,
    }))
}

fn plus(stamp: &str, minutes: i64) -> String {
    super::obligations::plus_minutes(stamp, minutes)
}

fn clip(text: &str, max: usize) -> String {
    let clean = text.split_whitespace().collect::<Vec<_>>().join(" ");
    match clean.char_indices().nth(max) {
        Some((cut, _)) => format!("{}…", &clean[..cut]),
        None => clean,
    }
}

fn excerpt(conn: &Connection, message: &str) -> rusqlite::Result<String> {
    let body: Option<String> = conn
        .query_row(
            "SELECT json_extract(payload_json,'$.body') FROM board_events WHERE event_id=?1",
            [message],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    Ok(clip(&body.unwrap_or_default(), EXCERPT_CHARS))
}

/// Every user message in the window that is still owed something. Messages from
/// before the first run are left alone, so an upgrade raises nothing old.
pub(super) fn ledger(conn: &Connection, now: &str) -> rusqlite::Result<AskLedger> {
    let mut out = AskLedger::default();
    let since: String = conn.query_row(
        "INSERT INTO control_settings(id,notification_policy,asks_since) VALUES(1,?1,?2)
         ON CONFLICT(id) DO UPDATE SET asks_since=COALESCE(asks_since,excluded.asks_since)
         RETURNING asks_since",
        params![
            crate::lead::ControlSettings::default().notification_policy,
            now
        ],
        |r| r.get(0),
    )?;
    let from = since.max(plus(now, -ASK_WINDOW_DAYS * 24 * 60));
    let threads: Vec<(String, i64)> = conn
        .prepare_cached(
            "SELECT e.thread_id,MIN(e.sequence) FROM board_threads t
             JOIN board_events e ON e.thread_id=t.id
             WHERE t.scope='group' AND e.event_type='group_message' AND e.actor_kind='human'
               AND e.created_at>=?1
               AND NOT EXISTS(SELECT 1 FROM group_meta m WHERE m.thread_id=t.id AND m.archived_at IS NOT NULL)
             GROUP BY e.thread_id",
        )?
        .query_map([&from], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (thread, first) in threads {
        for ask in thread_asks(conn, &thread, first)? {
            if let AskState::Closed(reason) = ask.state {
                out.closed.insert(ask.id, reason);
                continue;
            }
            let asked_at: String = conn.query_row(
                "SELECT created_at FROM board_events WHERE event_id=?1",
                [&ask.id],
                |r| r.get(0),
            )?;
            if ask.state == AskState::Unseen && plus(&asked_at, 10).as_str() > now {
                continue;
            }
            out.owed.extend(owed(
                conn, &ask.id, &thread, &ask.owner, &asked_at, &ask.state,
            )?);
        }
    }
    Ok(out)
}

/// What the owner needs to judge a check without going to look it up.
pub(super) fn evidence(
    conn: &Connection,
    owner: &str,
    thread: Option<&str>,
    origin: Option<&str>,
) -> rusqlite::Result<String> {
    let mut parts = Vec::new();
    if let Some(origin) = origin
        && let Some(task) = linked_task(conn, origin)?
    {
        parts.push(format!(
            "task “{}” is {}",
            clip(&task.title, 60),
            task.status
        ));
    }
    if let (Some(thread), Some(origin)) = (thread, origin) {
        let last: Option<(String, Option<String>)> = conn
            .query_row(
                "SELECT created_at,json_extract(payload_json,'$.body') FROM board_events
                 WHERE thread_id=?1 AND actor_kind='agent' AND actor_id=?2
                   AND sequence>(SELECT sequence FROM board_events WHERE event_id=?3)
                   AND json_extract(payload_json,'$.reaction') IS NULL
                   AND json_extract(payload_json,'$.unsent') IS NULL
                 ORDER BY sequence DESC LIMIT 1",
                params![thread, owner, origin],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        parts.push(match last {
            Some((at, body)) => format!(
                "your last post there, {}: “{}”",
                plus(&at, 0),
                clip(&body.unwrap_or_default(), 100)
            ),
            None => "you have not posted there since".into(),
        });
    }
    Ok(parts.join("; "))
}

impl Store {
    /// The responsible agent took this message on in any form, or it needs
    /// nothing more. An unrelated agent's post does not count.
    pub fn group_post_engaged(&self, event: &CoordinationEvent) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            Ok(thread_asks(conn, &event.thread_id, event.sequence as i64)?
                .into_iter()
                .find(|a| a.id == event.event_id)
                .is_some_and(|a| a.state != AskState::Unseen))
        })
    }

    pub(crate) fn owner_check_evidence(
        &self,
        owner: &str,
        thread: Option<&str>,
        origin: Option<&str>,
    ) -> Result<String, StoreError> {
        self.with_connection(|conn| evidence(conn, owner, thread, origin))
    }

    /// The one user message these events are about, when a post that settles
    /// them can only be the answer to it.
    pub(crate) fn settling_reply_target(
        &self,
        desk: &str,
        events: &[String],
        thread: &str,
    ) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            let Some(origin) = sole_origin(conn, desk, events)? else {
                return Ok(None);
            };
            let open: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM board_events e WHERE e.event_id=?1 AND e.thread_id=?2
                   AND e.actor_kind='human' AND json_extract(e.payload_json,'$.unsent') IS NULL
                   AND NOT EXISTS(SELECT 1 FROM group_replies r WHERE r.post_event_id=?1 AND r.agent_id=?3))",
                params![origin, thread, desk],
                |r| r.get(0),
            )?;
            Ok(open.then_some(origin))
        })
    }

    /// Whether these events include a private owner check, and whether one of
    /// those checks has no user message behind it.
    pub(crate) fn owner_checks_among(
        &self,
        desk: &str,
        events: &[String],
    ) -> Result<(bool, bool), StoreError> {
        self.with_connection(|conn| {
            let (mut any, mut internal) = (false, false);
            for event in events {
                if conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM desk_inbox WHERE id=?1 AND agent_id=?2 AND kind IN ('loose_end','obligation'))",
                    params![event, desk],
                    |r| r.get(0),
                )? {
                    any = true;
                    internal |= event_origins(conn, desk, event)?.is_empty();
                }
            }
            Ok((any, internal))
        })
    }

    /// Link a task to the user message its start settled.
    pub(crate) fn set_task_origin_from_events(
        &self,
        task: &str,
        desk: &str,
        events: &[String],
    ) -> Result<bool, StoreError> {
        match self.with_connection(|conn| sole_origin(conn, desk, events))? {
            Some(message) => self.set_task_origin(task, desk, &message),
            None => Ok(false),
        }
    }

    /// The user message behind the desk's current wake, when there is exactly
    /// one and nothing else in the wake could have started the work.
    pub(crate) fn wake_origin(&self, desk: &str) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            let ids: Vec<String> = conn
                .prepare_cached(
                    "SELECT id FROM desk_inbox WHERE agent_id=?1 AND wake=1 AND presented_at=(
                       SELECT MAX(presented_at) FROM desk_inbox WHERE agent_id=?1 AND wake=1)",
                )?
                .query_map([desk], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            for id in &ids {
                if event_origins(conn, desk, id)?.is_empty() {
                    return Ok(None);
                }
            }
            sole_origin(conn, desk, &ids)
        })
    }

    /// A finished task that carries on serves the message that reopened it.
    pub(crate) fn clear_task_origin(&self, task: &str) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute("UPDATE tasks SET origin_message=NULL WHERE id=?1", [task])
                .map(|_| ())
        })
    }

    /// Record the user message a task serves. The first recorded origin stands.
    pub fn set_task_origin(
        &self,
        task: &str,
        desk: &str,
        message: &str,
    ) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            let thread: Option<String> = conn
                .query_row(
                    "SELECT thread_id FROM board_events WHERE event_id=?1 AND actor_kind='human'",
                    [message],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(thread) = thread else {
                return Ok(false);
            };
            if super::attention::human_origin_problem(conn, desk, message, &thread)?.is_some() {
                return Ok(false);
            }
            conn.execute(
                "UPDATE tasks SET origin_message=?2 WHERE id=?1 AND origin_message IS NULL",
                params![task, message],
            )
            .map(|n| n == 1)
        })
    }
}

/// Whether the desk has replied, in any form, to every user message this chat
/// event stands for. False for other events.
pub(super) fn taken_up(conn: &Connection, inbox: &str) -> rusqlite::Result<bool> {
    let Some((desk, dm)) = conn
        .prepare_cached("SELECT agent_id,kind='dm' FROM desk_inbox WHERE id=?1 AND kind IN ('dm','group')")?
        .query_row([inbox], |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)))
        .optional()?
    else {
        return Ok(false);
    };
    let asked = event_origins(conn, &desk, inbox)?;
    for message in &asked {
        let (thread, sequence): (String, i64) = conn.query_row(
            "SELECT thread_id,sequence FROM board_events WHERE event_id=?1",
            [message],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let replied = if dm {
            conn.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM board_events WHERE thread_id=?1 AND sequence>?2
                   AND event_type='direct_message.sent' AND actor_kind='agent' AND actor_id=?3
                   AND json_extract(payload_json,'$.auto') IS NULL
                   AND json_extract(payload_json,'$.reaction') IS NULL
                   AND json_extract(payload_json,'$.unsent') IS NULL
                   AND COALESCE(json_extract(payload_json,'$.system'),0)=0)",
            )?
            .query_row(params![thread, sequence, desk], |r| r.get(0))?
        } else {
            state_of(conn, &thread, sequence, message)?.is_some_and(|s| s != AskState::Unseen)
        };
        if !replied {
            return Ok(false);
        }
    }
    Ok(!asked.is_empty())
}

fn state_of(
    conn: &Connection,
    thread: &str,
    sequence: i64,
    message: &str,
) -> rusqlite::Result<Option<AskState>> {
    let asks = thread_asks(conn, thread, sequence)?;
    Ok(asks.into_iter().find(|a| a.id == message).map(|a| a.state))
}

/// The desk asked the user back, so its events for those messages are done: the
/// user's answer is a new one.
pub(super) fn settle_asked_back(
    conn: &Connection,
    desk: &str,
    target: &str,
    now: &str,
) -> rusqlite::Result<()> {
    let open: Vec<String> = conn
        .prepare_cached(
            "SELECT d.id FROM desk_inbox d JOIN loose_origins o ON o.inbox_id=d.id
             WHERE o.message_id=?1 AND d.agent_id=?2 AND d.kind IN ('group','round')
               AND d.delivered_at IS NOT NULL AND d.resolved_at IS NULL",
        )?
        .query_map([target, desk], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    for id in open {
        let mut waiting = true;
        for message in event_origins(conn, desk, &id)? {
            let (thread, sequence): (String, i64) = conn.query_row(
                "SELECT thread_id,sequence FROM board_events WHERE event_id=?1",
                [&message],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            waiting &= matches!(
                state_of(conn, &thread, sequence, &message)?,
                Some(AskState::WaitingOnUser | AskState::Closed(_))
            );
        }
        if waiting {
            conn.execute(
                "UPDATE desk_inbox SET resolved_at=?2,resolution='ack',settled_via='message.group',updated_at=?2
                 WHERE id=?1",
                params![id, now],
            )?;
        }
    }
    Ok(())
}

fn sole_origin(
    conn: &Connection,
    desk: &str,
    events: &[String],
) -> rusqlite::Result<Option<String>> {
    let mut found: Vec<String> = Vec::new();
    for event in events {
        found.extend(event_origins(conn, desk, event)?);
    }
    found.sort();
    found.dedup();
    Ok((found.len() == 1).then(|| found.remove(0)))
}

/// The user messages one desk event stands for.
fn event_origins(conn: &Connection, desk: &str, event: &str) -> rusqlite::Result<Vec<String>> {
    let row: Option<(String, String)> = conn
        .query_row(
            "SELECT kind,payload_json FROM desk_inbox WHERE id=?1 AND agent_id=?2",
            params![event, desk],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((kind, payload)) = row else {
        return Ok(vec![]);
    };
    let payload: Value = serde_json::from_str(&payload).unwrap_or_default();
    let list = |sql: &str, key: &str| -> rusqlite::Result<Vec<String>> {
        conn.prepare_cached(sql)?
            .query_map([key], |r| r.get(0))?
            .collect()
    };
    match kind.as_str() {
        "dm" | "group" | "round" => list(
            "SELECT lo.message_id FROM loose_origins lo JOIN board_events e ON e.event_id=lo.message_id
             WHERE lo.inbox_id=?1 AND lo.eligible=1 AND e.actor_kind='human'",
            event,
        ),
        "task_report" => list(
            "SELECT origin_message FROM tasks WHERE id=?1 AND origin_message IS NOT NULL
               AND status IN ('done','failed','cancelled')",
            payload["task_id"].as_str().unwrap_or_default(),
        ),
        "loose_end" => list(
            "SELECT origin_message FROM open_threads WHERE id=?1 AND origin_message IS NOT NULL",
            payload["open_thread_id"].as_str().unwrap_or_default(),
        ),
        "obligation" => Ok(payload["messages"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|m| m.as_str().map(str::to_string))
            .collect()),
        _ => Ok(vec![]),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(id: &str) -> Line {
        Line {
            id: id.into(),
            actor: "human".into(),
            human: true,
            at: "t0".into(),
            reply_to: None,
            stage: Stage::Plain,
        }
    }

    fn agent(actor: &str, reply_to: Option<&str>, stage: Stage) -> Line {
        Line {
            id: format!("{actor}-post"),
            actor: actor.into(),
            human: false,
            at: "t1".into(),
            reply_to: reply_to.map(str::to_string),
            stage,
        }
    }

    fn states(lines: &[Line]) -> Vec<AskState> {
        let who = lines
            .iter()
            .filter(|l| l.human)
            .map(|l| {
                (
                    l.id.clone(),
                    Responsible {
                        owner: "a".into(),
                        handed_by: None,
                    },
                )
            })
            .collect();
        fold(lines, &who).into_iter().map(|a| a.state).collect()
    }

    fn engaged(promised: bool) -> AskState {
        AskState::Engaged {
            since: "t1".into(),
            promised,
        }
    }

    fn on_it() -> AskState {
        engaged(true)
    }

    #[test]
    fn only_the_responsible_agent_or_an_exact_reply_engages_an_ask() {
        assert_eq!(
            states(&[user("p"), agent("b", None, Stage::Plain)]),
            [AskState::Unseen]
        );
        assert_eq!(
            states(&[user("p"), agent("a", None, Stage::Plain)]),
            [engaged(false)]
        );
        assert_eq!(
            states(&[user("p"), agent("b", Some("p"), Stage::Answer)]),
            [AskState::Closed("answered")]
        );
    }

    #[test]
    fn an_acknowledged_ask_closes_when_the_result_is_posted() {
        let ack = agent("a", Some("p"), Stage::Status);
        assert_eq!(states(&[user("p"), ack.clone()]), [on_it()]);
        assert_eq!(
            states(&[user("p"), ack.clone(), agent("a", None, Stage::Plain)]),
            [AskState::Closed("later_post")]
        );
        assert_eq!(
            states(&[user("p"), ack, agent("b", None, Stage::Plain)]),
            [on_it()]
        );
    }

    #[test]
    fn an_unthreaded_result_never_guesses_between_two_owed_asks() {
        let lines = [
            user("p"),
            agent("a", Some("p"), Stage::Status),
            user("q"),
            agent("a", Some("q"), Stage::Status),
            agent("a", None, Stage::Plain),
        ];
        assert_eq!(states(&lines), [on_it(), on_it()]);
    }

    #[test]
    fn one_reply_covers_a_burst_but_not_an_older_promise() {
        let burst = [user("p"), user("q"), agent("a", Some("q"), Stage::Answer)];
        assert_eq!(
            states(&burst),
            [AskState::Closed("answered"), AskState::Closed("answered")]
        );
        let promised = [
            user("p"),
            agent("a", Some("p"), Stage::Status),
            user("q"),
            agent("a", Some("q"), Stage::Answer),
        ];
        assert_eq!(states(&promised), [on_it(), AskState::Closed("answered")]);
    }

    #[test]
    fn a_question_back_waits_on_the_user_until_they_reply() {
        let asked = [user("p"), agent("a", Some("p"), Stage::Question)];
        assert_eq!(states(&asked), [AskState::WaitingOnUser]);
        let mut replied = asked.to_vec();
        replied.push(user("q"));
        assert_eq!(
            states(&replied),
            [AskState::Closed("user_replied"), AskState::Unseen]
        );
    }

    #[test]
    fn handing_a_round_on_does_not_count_as_the_assignee_engaging() {
        let who = HashMap::from([(
            "p".to_string(),
            Responsible {
                owner: "b".into(),
                handed_by: Some("a".into()),
            },
        )]);
        let lines = [user("p"), agent("a", Some("p"), Stage::Status)];
        assert_eq!(fold(&lines, &who)[0].state, AskState::Unseen);
    }
}
