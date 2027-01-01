//! An agent reads a chat before it writes there, and proves it with the chat's
//! tip: one short hash that moves on whenever someone says something, like the
//! head of a branch. A post without the current tip comes back with what was
//! said, the tip, and the draft kept. After two in a row the next one goes out,
//! and its receipt carries what its writer missed.

use rusqlite::{Connection, OptionalExtension, params};
use sha2::{Digest, Sha256};

use super::direct::{EVENT_COLUMNS_QUALIFIED, event_from_row};
use super::types::CoordinationEvent;
use super::{Store, StoreError};
use crate::tools::ActionableError;

const REWRITE_SECS: i64 = 30 * 60;
const MAX_TRIES: i64 = 2;
const TIP_CHARS: usize = 7;
const POST_CHARS: usize = 600;
const LISTED_CHARS: usize = 6_000;
/// What a plain read holds: everything new, and enough before it to follow.
const NEW_BYTES: usize = 12_000;
const BEFORE_BYTES: usize = 3_000;
const LOOK_BACK: u32 = 200;

/// The chat a reply answers in, and the session writing it.
#[derive(Clone)]
pub(crate) struct Gate {
    pub session: String,
    /// Who the reply is from.
    pub me: String,
    pub thread: String,
    /// The tip the writer read.
    pub tip: Option<String>,
    /// Hand the reply back when the tip isn't current. Otherwise only report.
    pub hold: bool,
    /// How to send this reply later, kept while it is handed back.
    pub reply: Option<serde_json::Value>,
    /// Filled for a reply that went out past messages its writer had not seen.
    pub missed: Option<String>,
    /// The chat's tip once the reply is in it.
    pub next_tip: Option<String>,
}

pub(crate) fn ensure(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS chat_seen (
             session TEXT NOT NULL, thread TEXT NOT NULL,
             through INTEGER NOT NULL DEFAULT 0, held_at INTEGER,
             tries INTEGER NOT NULL DEFAULT 0, held INTEGER NOT NULL DEFAULT 0,
             reply TEXT, cut_off INTEGER NOT NULL DEFAULT 0,
             PRIMARY KEY(session, thread)
         );
         CREATE TABLE IF NOT EXISTS chat_tip_secret (
             id INTEGER PRIMARY KEY CHECK(id=1), secret TEXT NOT NULL
         );
         INSERT OR IGNORE INTO chat_tip_secret VALUES(1, lower(hex(randomblob(32))));",
    )
}

const SPOKEN: &str = "e.event_type IN ('group_message','direct_message.sent','message.posted')
    AND json_extract(e.payload_json,'$.reaction') IS NULL
    AND json_extract(e.payload_json,'$.unsent') IS NULL
    AND json_extract(e.payload_json,'$.auto') IS NULL
    AND json_extract(e.payload_json,'$.notice') IS NULL
    AND json_extract(e.payload_json,'$.attention_post') IS NULL
    AND COALESCE(json_extract(e.payload_json,'$.system'),0)=0";

fn tip_at(conn: &Connection, thread: &str, sequence: u64) -> rusqlite::Result<String> {
    let secret: String =
        conn.query_row("SELECT secret FROM chat_tip_secret", [], |r| r.get(0))?;
    let hash = Sha256::digest(format!("{secret}|{thread}|{sequence}"));
    Ok(format!("{hash:x}")[..TIP_CHARS].to_string())
}

/// The newest message that counts, or 0 in an empty chat.
fn head(conn: &Connection, thread: &str) -> rusqlite::Result<u64> {
    conn.prepare_cached(&format!(
        "SELECT COALESCE(MAX(e.sequence),0) FROM board_events e WHERE e.thread_id=?1 AND {SPOKEN}"
    ))?
    .query_row([thread], |r| r.get(0))
}

fn spoken_by_others(
    conn: &Connection,
    gate: &Gate,
    after: u64,
) -> rusqlite::Result<Vec<CoordinationEvent>> {
    conn.prepare_cached(&format!(
        "SELECT {EVENT_COLUMNS_QUALIFIED} FROM board_events e
         WHERE e.thread_id=?1 AND {SPOKEN} AND e.actor_id<>?2 AND e.sequence>?3
         ORDER BY e.sequence"
    ))?
    .query_map(params![gate.thread, gate.me, after], event_from_row)?
    .collect()
}

/// A tip stays good until someone else speaks: the agent's own posts don't spend it.
fn is_current(conn: &Connection, gate: &Gate) -> rusqlite::Result<bool> {
    let last_other: u64 = conn
        .prepare_cached(&format!(
            "SELECT COALESCE(MAX(e.sequence),0) FROM board_events e
             WHERE e.thread_id=?1 AND {SPOKEN} AND e.actor_id<>?2"
        ))?
        .query_row(params![gate.thread, gate.me], |r| r.get(0))?;
    #[cfg(test)]
    if conn.query_row("SELECT secret='off' FROM chat_tip_secret", [], |r| r.get(0))? {
        return Ok(true);
    }
    // There is nothing to read where nobody else has spoken.
    if last_other == 0 {
        return Ok(true);
    }
    let Some(tip) = gate.tip.as_deref().map(str::trim) else {
        return Ok(false);
    };
    let since: Vec<u64> = conn
        .prepare_cached(&format!(
            "SELECT e.sequence FROM board_events e
             WHERE e.thread_id=?1 AND {SPOKEN} AND e.sequence>=?2 ORDER BY e.sequence DESC"
        ))?
        .query_map(params![gate.thread, last_other], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    for sequence in since {
        if tip_at(conn, &gate.thread, sequence)?.eq_ignore_ascii_case(tip) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn listed(new: &[CoordinationEvent]) -> String {
    let (mut lines, mut used) = (Vec::new(), 0);
    for event in new.iter().rev() {
        let who = match event.actor_kind.as_str() {
            "human" => "the user",
            _ => event.actor_id.as_str(),
        };
        let body = event.payload["body"].as_str().unwrap_or_default();
        let body = crate::items::visible_words(&crate::attachments::model_audio(body));
        let line = format!(
            "- {who} [msg:{}]: {}",
            event.event_id,
            crate::attachments::clip(&body, POST_CHARS, "…")
        );
        used += line.len();
        if used > LISTED_CHARS && !lines.is_empty() {
            lines.push(format!(
                "- {} earlier; read.thread has them",
                new.len() - lines.len()
            ));
            break;
        }
        lines.push(line);
    }
    lines.reverse();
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
    let current = is_current(conn, gate)?;
    let row: Option<(u64, Option<i64>, i64)> = conn
        .query_row(
            "SELECT through,held_at,tries FROM chat_seen WHERE session=?1 AND thread=?2",
            params![gate.session, gate.thread],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let now = chrono::Utc::now().timestamp();
    let tries = match row {
        Some((_, Some(at), tries)) if (0..REWRITE_SECS).contains(&(now - at)) => tries,
        _ => 0,
    };
    let hold = !current && gate.hold && tries < MAX_TRIES;
    let new = match current {
        true => Vec::new(),
        false => spoken_by_others(conn, gate, row.map_or(0, |(through, ..)| through))?,
    };
    let head = head(conn, &gate.thread)?;
    seen_through(conn, &gate.session, &gate.thread, head)?;
    conn.execute(
        "UPDATE chat_seen SET held_at=?3, tries=?4, held=held+?5, reply=?6, cut_off=0
         WHERE session=?1 AND thread=?2",
        params![
            gate.session,
            gate.thread,
            hold.then_some(now),
            if hold { tries + 1 } else { 0 },
            hold,
            gate.reply.take().filter(|_| hold).map(|r| r.to_string())
        ],
    )?;
    let said = (!new.is_empty()).then(|| listed(&new));
    if !hold {
        gate.missed = said;
        return Ok(None);
    }
    let tip = tip_at(conn, &gate.thread, head)?;
    let said = match said {
        Some(said) => format!("You hadn't read this chat up to its tip. New since you last looked:\n{said}"),
        None => "Name the chat's tip. Nothing is new since you last looked.".into(),
    };
    Ok(Some(StoreError::Refused(Box::new(ActionableError::new(
        "chat_tip_needed",
        format!(
            "Not sent yet. {said}\nThe tip is now {tip}. Does your draft still follow on and add something? Send it as it is with tip={tip} and no body, send a changed one with tip={tip}, or leave it if it's been covered."
        ),
    )))))
}

/// The tip to write with next, now that the reply is in the chat.
pub(crate) fn sent(conn: &Connection, gate: &mut Gate) -> rusqlite::Result<()> {
    let head = head(conn, &gate.thread)?;
    seen_through(conn, &gate.session, &gate.thread, head)?;
    gate.next_tip = Some(tip_at(conn, &gate.thread, head)?);
    Ok(())
}

/// Whether this desk has read the chat as far as `sequence`.
pub(super) fn has_read(
    conn: &Connection,
    agent: &str,
    thread: &str,
    sequence: i64,
) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM chat_seen WHERE session=?1 AND thread=?2 AND through>=?3)",
    )?
    .query_row(
        params![crate::session::inbox_session_id(agent), thread, sequence],
        |r| r.get(0),
    )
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
    /// For tests about something else: every post counts as caught up.
    #[cfg(test)]
    pub(crate) fn without_tips(&self) {
        self.with_connection(|conn| conn.execute("UPDATE chat_tip_secret SET secret='off'", []))
            .unwrap();
    }

    /// The messages a plain read shows: all that is new to this session, and
    /// enough before it to follow, both bounded by size.
    pub(crate) fn chat_since_last_look(
        &self,
        session: &str,
        thread: &str,
    ) -> Result<Vec<CoordinationEvent>, StoreError> {
        let through: u64 = self.with_connection(|conn| {
            conn.query_row(
                "SELECT through FROM chat_seen WHERE session=?1 AND thread=?2",
                [session, thread],
                |r| r.get(0),
            )
            .optional()
            .map(Option::unwrap_or_default)
        })?;
        let recent = self.recent_events_for_thread(thread, LOOK_BACK)?;
        let (mut new, mut before, mut keep) = (0, 0, recent.len());
        for event in recent.iter().rev() {
            let size = event.payload["body"].as_str().map_or(0, str::len) + 200;
            let (used, room) = match event.sequence > through {
                true => (&mut new, NEW_BYTES),
                false => (&mut before, BEFORE_BYTES),
            };
            if *used > 0 && *used + size > room {
                break;
            }
            *used += size;
            keep -= 1;
        }
        Ok(recent[keep..].to_vec())
    }

    /// The chat's tip, for a read that reached its newest message (`through`).
    pub(crate) fn chat_tip(
        &self,
        session: &str,
        thread: &str,
        through: u64,
    ) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            let head = head(conn, thread)?;
            if head == 0 || through < head {
                return Ok(None);
            }
            seen_through(conn, session, thread, head)?;
            tip_at(conn, thread, head).map(Some)
        })
    }

    /// Append a room message, checked against the room's tip.
    pub(crate) fn append_event_checked(
        &self,
        event: &CoordinationEvent,
        mut gate: Option<&mut Gate>,
    ) -> Result<CoordinationEvent, StoreError> {
        self.with_connection_store(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            if let Some(gate) = &mut gate {
                gate.reply = Some(serde_json::json!({ "room": event }));
                if let Some(refusal) = check(&tx, gate)? {
                    tx.commit()?;
                    return Err(refusal);
                }
            }
            let saved = super::events::append_event_tx(&tx, event)?;
            if let Some(gate) = gate {
                sent(&tx, gate)?;
            }
            tx.commit()?;
            Ok(saved)
        })
    }

    /// Send the draft kept for this chat, as the agent asked.
    pub(crate) fn send_kept_draft(&self, gate: &mut Gate) -> Result<CoordinationEvent, StoreError> {
        let draft: Option<String> = self.with_connection(|conn| {
            conn.query_row(
                "SELECT reply FROM chat_seen WHERE session=?1 AND thread=?2",
                params![gate.session, gate.thread],
                |r| r.get(0),
            )
            .optional()
            .map(Option::flatten)
        })?;
        let draft = draft.ok_or_else(|| {
            StoreError::InvalidInput("no draft of yours is waiting in this chat; pass `body`".into())
        })?;
        let event = self.send_held_reply(&draft, Some(gate))?;
        crate::session::emit_device_event(serde_json::json!({
            "kind": "coordination_event",
            "event": event,
        }));
        Ok(event)
    }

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
                match self.send_held_reply(&reply, None) {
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
    fn send_held_reply(
        &self,
        reply: &str,
        gate: Option<&mut Gate>,
    ) -> Result<CoordinationEvent, StoreError> {
        let reply: serde_json::Value = serde_json::from_str(reply).unwrap_or_default();
        let text = |key: &str| reply[key].as_str().unwrap_or_default();
        let maybe = |key: &str| reply[key].as_str();
        let extra = reply["extra"].as_object().cloned();
        let now = chrono::Utc::now().to_rfc3339();
        if reply["room"].is_object() {
            let event: CoordinationEvent = serde_json::from_value(reply["room"].clone())
                .map_err(|e| StoreError::InvalidInput(format!("kept draft: {e}")))?;
            let saved = self.append_event_checked(&event, gate)?;
            crate::serve::queue_coordination_wake(self, saved.clone());
            return Ok(saved);
        }
        if let Some(thread) = maybe("group") {
            let mentions: Vec<String> =
                serde_json::from_value(reply["mentions"].clone()).unwrap_or_default();
            return self
                .post_group_message_with_outcome(
                thread,
                (text("from_kind"), text("from")),
                text("body"),
                &mentions,
                maybe("in_reply_to"),
                text("key"),
                &now,
                extra.map(serde_json::Value::Object),
                gate,
            )
            .map(|(event, _)| event);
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
            gate,
        )
        .map(|(event, _)| event)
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
