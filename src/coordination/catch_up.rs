//! What was said in a chat since an agent last saw it. A reply written without
//! it goes back to its writer once, with the new messages. The next one always
//! goes out, and its receipt carries whatever came in meanwhile.

use rusqlite::{Connection, OptionalExtension, params};

use super::direct::{EVENT_COLUMNS_QUALIFIED, event_from_row};
use super::types::CoordinationEvent;
use super::{Store, StoreError};
use crate::tools::ActionableError;

/// How long a handed-back reply lets the next one through.
const REWRITE_SECS: i64 = 30 * 60;
const SHOWN_POSTS: usize = 6;
const POST_CHARS: usize = 600;
const TAIL_CHARS: usize = 240;

/// The chat a reply answers in, and the session writing it.
pub(crate) struct Gate {
    pub session: String,
    pub agent: String,
    pub thread: String,
    /// The message it names, which its writer has read.
    pub answering: Option<String>,
    /// Hand the reply back when something is new. Otherwise only report it.
    pub hold: bool,
    /// How to send this reply later, kept while it is handed back.
    pub reply: Option<serde_json::Value>,
    /// Filled for a reply that went out past messages its writer had not seen.
    pub missed: Option<String>,
}

impl Gate {
    /// Whether the agent's own read receipts speak for this session.
    fn reads_for_agent(&self) -> bool {
        self.session == crate::lead::SESSION_ID
            || self.session == crate::session::inbox_session_id(&self.agent)
    }
}

pub(crate) fn ensure(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS chat_seen (
             session TEXT NOT NULL, thread TEXT NOT NULL,
             through INTEGER NOT NULL DEFAULT 0, held_at INTEGER,
             held INTEGER NOT NULL DEFAULT 0,
             reply TEXT, cut_off INTEGER NOT NULL DEFAULT 0,
             PRIMARY KEY(session, thread)
         );",
    )
}

const SPOKEN: &str = "e.event_type IN ('group_message','direct_message.sent')
    AND json_extract(e.payload_json,'$.reaction') IS NULL
    AND json_extract(e.payload_json,'$.unsent') IS NULL
    AND json_extract(e.payload_json,'$.auto') IS NULL
    AND json_extract(e.payload_json,'$.notice') IS NULL
    AND json_extract(e.payload_json,'$.attention_post') IS NULL
    AND COALESCE(json_extract(e.payload_json,'$.system'),0)=0";

/// Messages by others that this session has not been shown, oldest first. The
/// agent's own last message there bounds how far back it looks.
fn unseen(conn: &Connection, gate: &Gate) -> rusqlite::Result<Vec<CoordinationEvent>> {
    conn.prepare_cached(&format!(
        "SELECT {EVENT_COLUMNS_QUALIFIED} FROM board_events e
         WHERE e.thread_id=?1 AND {SPOKEN} AND e.actor_id<>?2
           AND e.sequence > MAX(
             COALESCE((SELECT through FROM chat_seen WHERE session=?3 AND thread=?1),0),
             COALESCE((SELECT MAX(e.sequence) FROM board_events e
                       WHERE e.thread_id=?1 AND e.actor_kind='agent' AND e.actor_id=?2 AND {SPOKEN}),0))
           AND NOT (?4 AND EXISTS(SELECT 1 FROM message_deliveries d WHERE d.event_id=e.event_id
                 AND d.recipient_id=?2 AND d.read_at IS NOT NULL))
           AND e.event_id IS NOT ?5
         ORDER BY e.sequence"
    ))?
    .query_map(
        params![
            gate.thread,
            gate.agent,
            gate.session,
            gate.reads_for_agent(),
            gate.answering
        ],
        event_from_row,
    )?
    .collect()
}

fn line(event: &CoordinationEvent, me: &str, max: usize) -> String {
    let who = match event.actor_kind.as_str() {
        "human" => "the user",
        _ if event.actor_id == me => "you",
        _ => event.actor_id.as_str(),
    };
    let body = event.payload["body"].as_str().unwrap_or_default();
    let body = crate::items::visible_words(&crate::attachments::model_audio(body));
    format!(
        "- {who} [msg:{}]: {}",
        event.event_id,
        crate::attachments::clip(&body, max, "…")
    )
}

fn listed(new: &[CoordinationEvent], gate: &Gate) -> String {
    let older = new.len().saturating_sub(SHOWN_POSTS);
    let mut lines: Vec<String> = new[older..]
        .iter()
        .map(|e| line(e, &gate.agent, POST_CHARS))
        .collect();
    if older > 0 {
        lines.insert(0, format!("- {older} earlier: read.thread has them"));
    }
    lines.join("\n")
}

fn seen_through(conn: &Connection, session: &str, thread: &str, at: u64) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO chat_seen(session,thread,through) VALUES(?1,?2,?3)
         ON CONFLICT(session,thread) DO UPDATE SET through=MAX(through,excluded.through)",
        params![session, thread, at],
    )
    .map(drop)
}

/// Run inside the transaction that saves the reply, so of two agents answering
/// at once the second sees the first. Returns what to hand back, if anything.
pub(crate) fn check(conn: &Connection, gate: &mut Gate) -> rusqlite::Result<Option<StoreError>> {
    let new = unseen(conn, gate)?;
    let now = chrono::Utc::now().timestamp();
    let waiting: Option<i64> = conn
        .query_row(
            "SELECT held_at FROM chat_seen WHERE session=?1 AND thread=?2",
            params![gate.session, gate.thread],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    let again = waiting.is_some_and(|at| (0..REWRITE_SECS).contains(&(now - at)));
    let hold = gate.hold && !again && !new.is_empty();
    if let Some(last) = new.last() {
        seen_through(conn, &gate.session, &gate.thread, last.sequence)?;
    }
    conn.execute(
        "UPDATE chat_seen SET held_at=?3, held=held+?4, reply=?5, cut_off=0
         WHERE session=?1 AND thread=?2",
        params![
            gate.session,
            gate.thread,
            hold.then_some(now),
            hold,
            gate.reply.take().filter(|_| hold).map(|r| r.to_string())
        ],
    )?;
    if new.is_empty() {
        return Ok(None);
    }
    let listed = listed(&new, gate);
    if !hold {
        gate.missed = Some(listed);
        return Ok(None);
    }
    Ok(Some(StoreError::Refused(Box::new(ActionableError::new(
        "chat_moved_on",
        format!(
            "Not sent yet: this was said here since you last looked.\n{listed}\nDoes yours still follow on? Send it as it is, change it, or leave it if it's been covered. Your next message here goes out either way."
        ),
    )))))
}

/// What a turn's end means for a reply handed back in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TurnEnd {
    /// The agent finished without it, so it chose to leave it.
    Finished,
    /// A limit or an error stopped the agent before it could choose.
    CutOff,
}

impl TurnEnd {
    /// None while the turn can still go on: paused, or stopped by a restart.
    pub(crate) fn of(status: &str, why: Option<&crate::harness::StatusWhy>) -> Option<Self> {
        use crate::harness::StatusWhy as W;
        match (status, why) {
            ("failed", _) | (_, Some(W::Limit { .. } | W::Stale)) => Some(Self::CutOff),
            (_, Some(W::Restarted)) => None,
            ("idle", _) => Some(Self::Finished),
            _ => None,
        }
    }
}

impl Store {
    /// On startup: whoever was handed a reply back may not remember it.
    pub(crate) fn note_held_replies_cut_off(&self) -> Result<Vec<String>, StoreError> {
        self.with_connection(|conn| {
            conn.execute("UPDATE chat_seen SET cut_off=1 WHERE reply IS NOT NULL", [])?;
            conn.prepare("SELECT DISTINCT session FROM chat_seen WHERE cut_off=1")?
                .query_map([], |r| r.get(0))?
                .collect()
        })
    }

    /// The agent answered here in another way.
    pub(crate) fn drop_held_reply(&self, session: &str, thread: &str) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE chat_seen SET reply=NULL, held_at=NULL, cut_off=0 WHERE session=?1 AND thread=?2",
                params![session, thread],
            )
            .map(drop)
        })
    }

    /// Send the original of every reply the agent was cut off from sending again.
    pub(crate) fn settle_held_replies(&self, session: &str, end: TurnEnd) {
        let held = self.with_connection(|conn| {
            conn.prepare_cached(
                "SELECT thread,reply,cut_off FROM chat_seen WHERE session=?1 AND reply IS NOT NULL",
            )?
            .query_map([session], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, bool>(2)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
        });
        for (thread, reply, cut_off) in held.unwrap_or_else(|error| {
            eprintln!("[catch up] held replies of {session}: {error}");
            Vec::new()
        }) {
            if cut_off || end == TurnEnd::CutOff {
                match self.send_held_reply(&reply) {
                    Ok(event) => crate::session::emit_device_event(serde_json::json!({
                        "kind": "coordination_event",
                        "event": event,
                    })),
                    // It can't be sent any more, as when the ask has its answer.
                    Err(StoreError::Refused(refusal)) => {
                        eprintln!("[catch up] held reply of {session}: {}", refusal.message)
                    }
                    Err(error) => {
                        eprintln!("[catch up] held reply of {session} not sent: {error}");
                        continue;
                    }
                }
            }
            if let Err(error) = self.drop_held_reply(session, &thread) {
                eprintln!("[catch up] clear held reply of {session}: {error}");
            }
        }
    }

    /// The saved key makes a second send of the same reply a no-op.
    fn send_held_reply(&self, reply: &str) -> Result<CoordinationEvent, StoreError> {
        let reply: serde_json::Value = serde_json::from_str(reply).unwrap_or_default();
        let text = |key: &str| reply[key].as_str().unwrap_or_default();
        let maybe = |key: &str| reply[key].as_str();
        let extra = reply["extra"].as_object().cloned();
        let now = chrono::Utc::now().to_rfc3339();
        if let Some(thread) = maybe("group") {
            let mentions: Vec<String> =
                serde_json::from_value(reply["mentions"].clone()).unwrap_or_default();
            return self.post_group_message_ex(
                thread,
                (text("from_kind"), text("from")),
                text("body"),
                &mentions,
                maybe("in_reply_to"),
                text("key"),
                &now,
                extra.map(serde_json::Value::Object),
            );
        }
        self.send_direct_with_payload(
            (text("from_kind"), text("from")),
            (text("to_kind"), text("to")),
            text("body"),
            text("key"),
            &now,
            maybe("session"),
            maybe("lane"),
            maybe("task"),
            extra.unwrap_or_default(),
            None,
        )
        .map(|(event, _)| event)
    }

    /// The session's model was given the chat up to `through`.
    pub(crate) fn note_chat_seen(
        &self,
        session: &str,
        thread: &str,
        through: u64,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| seen_through(conn, session, thread, through))
    }

    /// A fixture's agent has read whatever this chat holds or will hold.
    #[cfg(test)]
    pub(crate) fn caught_up(&self, session: &str, thread: &str) {
        self.note_chat_seen(session, thread, u32::MAX.into()).unwrap();
    }

    /// The last few messages of a chat for a wake, without the ones it already
    /// carries, and the newest sequence they reach.
    pub(crate) fn chat_so_far(
        &self,
        agent: &str,
        thread: &str,
        carried: &str,
    ) -> Result<Option<(String, u64)>, StoreError> {
        let mut recent: Vec<CoordinationEvent> = self.with_connection(|conn| {
            conn.prepare_cached(&format!(
                "SELECT {EVENT_COLUMNS_QUALIFIED} FROM board_events e
                 WHERE e.thread_id=?1 AND {SPOKEN} ORDER BY e.sequence DESC LIMIT ?2"
            ))?
            .query_map(params![thread, 2 * SHOWN_POSTS as i64], event_from_row)?
            .collect()
        })?;
        let Some(through) = recent.first().map(|e| e.sequence) else {
            return Ok(None);
        };
        recent.retain(|e| !carried.contains(&format!("[msg:{}]", e.event_id)));
        recent.truncate(SHOWN_POSTS);
        recent.reverse();
        let lines: Vec<String> = recent.iter().map(|e| line(e, agent, TAIL_CHARS)).collect();
        Ok(Some((lines.join("\n"), through)))
    }

    /// Replies handed back per session because the chat had moved on.
    pub fn catch_up_totals(&self) -> Vec<(String, u64)> {
        self.with_connection(|conn| {
            conn.prepare(
                "SELECT session, SUM(held) FROM chat_seen GROUP BY session HAVING SUM(held)>0 ORDER BY 2 DESC, 1",
            )?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect()
        })
        .unwrap_or_default()
    }
}
