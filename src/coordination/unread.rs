//! Per-agent group bookmarks: which posts an agent was never shown.
//!
//! `read_through` is what the agent marked read, `opened_through` how far it has
//! fetched. A NULL bookmark means caught up and is set to the newest post on
//! first use. Unread is awareness only: nothing here touches deliveries, desk
//! events, rounds or anything owed to the user.

use std::collections::{HashMap, HashSet};

use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;
use serde_json::{Value, json};

use super::direct::{EVENT_COLUMNS_QUALIFIED, event_from_row};
use super::types::CoordinationEvent;
use super::{Store, StoreError};
use crate::actionable::next_action;
use crate::tools::ActionableError;

/// Whether an agent sees its unread list. Agents nobody has set stay in shadow.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum UnreadMode {
    /// Neither shown nor logged.
    Off,
    /// Logged but not shown.
    #[default]
    Shadow,
    On,
}

impl UnreadMode {
    pub fn parse(mode: &str) -> Option<Self> {
        match mode {
            "off" => Some(Self::Off),
            "shadow" => Some(Self::Shadow),
            "on" => Some(Self::On),
            _ => None,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Shadow => "shadow",
            Self::On => "on",
        }
    }
}

/// One group's unread posts for one agent. Never message text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GroupUnread {
    pub thread_id: String,
    pub title: String,
    pub posts: usize,
    pub from_user: usize,
    /// Posts that named the agent or were handed to it; they also have a desk event.
    pub to_agent: usize,
    /// Fetched by the agent but not marked read yet.
    pub opened: usize,
    pub oldest_at: String,
    pub newest_at: String,
    pub oldest_sequence: u64,
    pub newest_sequence: u64,
}

/// Unread posts of one group, oldest first.
#[derive(Debug)]
pub struct UnreadPage {
    pub posts: Vec<CoordinationEvent>,
    /// How each user post stands, by event id, so a late reader does not answer twice.
    pub standing: HashMap<String, String>,
    /// Every unread post after this one, up to the last returned, is in `posts`.
    pub after: u64,
    pub remaining: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReadMark {
    pub thread_id: String,
    pub read_through: u64,
    pub moved: bool,
    pub marked: usize,
    pub skipped: usize,
    pub skipped_from_user: usize,
    pub still_unread: usize,
}

/// Ids, times and layout printed around each post.
const POST_OVERHEAD_BYTES: usize = 400;

struct UnreadPost {
    sequence: u64,
    from_user: bool,
    to_agent: bool,
    created_at: String,
}

struct Bookmark {
    read: u64,
    opened: u64,
}

const HEAD: &str = "(SELECT COALESCE(MAX(e.sequence), 0) FROM board_events e
     WHERE e.thread_id = board_participants.thread_id)";

/// Gives agent members of groups that have no bookmark one at the newest post.
pub(crate) fn backfill(conn: &Connection) -> Result<(), rusqlite::Error> {
    const MISSING: &str = "read_through IS NULL AND actor_kind = 'agent'
         AND thread_id IN (SELECT id FROM board_threads WHERE scope = 'group')";
    let missing: bool = conn.query_row(
        &format!("SELECT EXISTS (SELECT 1 FROM board_participants WHERE {MISSING})"),
        [],
        |row| row.get(0),
    )?;
    if missing {
        conn.execute(
            &format!("UPDATE board_participants SET read_through = {HEAD} WHERE {MISSING}"),
            [],
        )?;
    }
    Ok(())
}

/// The agent's bookmark in a live group it belongs to, set now if it is NULL.
fn bookmark(
    conn: &Connection,
    agent_id: &str,
    thread_id: &str,
) -> Result<Option<Bookmark>, rusqlite::Error> {
    let found: Option<(Option<u64>, Option<u64>)> = conn
        .query_row(
            "SELECT p.read_through, p.opened_through FROM board_participants p
             JOIN board_threads t ON t.id = p.thread_id AND t.scope = 'group'
             WHERE p.thread_id = ?1 AND p.actor_kind = 'agent' AND p.actor_id = ?2
               AND NOT EXISTS (SELECT 1 FROM group_meta m
                               WHERE m.thread_id = t.id AND m.archived_at IS NOT NULL)",
            params![thread_id, agent_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((read, opened)) = found else {
        return Ok(None);
    };
    let read = match read {
        Some(read) => read,
        None => conn.query_row(
            &format!(
                "UPDATE board_participants SET read_through = COALESCE(read_through, {HEAD})
                 WHERE thread_id = ?1 AND actor_kind = 'agent' AND actor_id = ?2
                 RETURNING read_through"
            ),
            params![thread_id, agent_id],
            |row| row.get(0),
        )?,
    };
    Ok(Some(Bookmark {
        read,
        opened: opened.unwrap_or(0).max(read),
    }))
}

/// Posts after `after` that `agent_id` was not shown in full. `showing` are the
/// desk row IDs in the current steer, before the receipt is stamped.
fn unread_posts(
    conn: &Connection,
    agent_id: &str,
    thread_id: &str,
    after: u64,
    showing: &HashSet<String>,
) -> Result<Vec<UnreadPost>, rusqlite::Error> {
    let mut stmt = conn.prepare_cached(
        "SELECT e.sequence, e.actor_kind = 'human', e.created_at, e.event_id,
                COALESCE(json_extract(e.payload_json, '$.body'), ''),
                EXISTS (SELECT 1 FROM message_deliveries d
                        WHERE d.event_id = e.event_id AND d.recipient_id = ?2
                          AND d.recipient_kind IN ('group', 'group_peer', 'group_deferred', 'group_unanswered')
                          AND d.read_at IS NOT NULL),
                EXISTS (SELECT 1 FROM message_deliveries d
                        WHERE d.event_id = e.event_id AND d.recipient_id = ?2
                          AND d.recipient_kind = 'group')
         FROM board_events e
         WHERE e.thread_id = ?1 AND e.sequence > ?3 AND e.event_type = 'group_message'
           AND NOT (e.actor_kind = 'agent' AND e.actor_id = ?2)
           AND json_extract(e.payload_json, '$.reaction') IS NULL
           AND json_extract(e.payload_json, '$.unsent') IS NULL
           AND json_extract(e.payload_json, '$.auto') IS NULL
           AND json_extract(e.payload_json, '$.notice') IS NULL
         ORDER BY e.sequence",
    )?;
    let rows = stmt.query_map(params![thread_id, agent_id, after], |row| {
        Ok((
            UnreadPost {
                sequence: row.get(0)?,
                from_user: row.get(1)?,
                created_at: row.get(2)?,
                to_agent: row.get(6)?,
            },
            row.get::<_, String>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, bool>(5)?,
        ))
    })?;
    let rows = rows.collect::<Result<Vec<_>, _>>()?;
    if rows.is_empty() || (showing.is_empty() && !rows.iter().any(|r| r.3)) {
        return Ok(rows.into_iter().map(|r| r.0).collect());
    }
    let candidates: HashMap<_, _> = rows
        .iter()
        .map(|(post, id, body, seen)| (id.as_str(), (post.sequence, body, *seen)))
        .collect();
    let mut shown = HashSet::new();
    let mut parts = conn.prepare_cached(
        "SELECT id, payload_json FROM desk_inbox
         WHERE agent_id = ?1 AND thread_id = ?2 AND kind = 'group' AND delivered_at IS NOT NULL",
    )?;
    let mut desk = parts.query(params![agent_id, thread_id])?;
    while let Some(row) = desk.next()? {
        let pending = !showing.is_empty() && showing.contains(&row.get::<_, String>(0)?);
        let payload: Value = serde_json::from_str(&row.get::<_, String>(1)?).unwrap_or_default();
        for part in payload["recent"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            // Only the header identifies a post. The body can quote any number of IDs.
            let Some((_, rest)) = part.split_once(" [msg:") else {
                continue;
            };
            let Some((id, tail)) = rest.split_once(']') else {
                continue;
            };
            let Some(&(sequence, body, seen)) = candidates.get(id) else {
                continue;
            };
            if (pending || seen) && holds_body(part, tail, body) {
                shown.insert(sequence);
            }
        }
        if shown.len() == candidates.len() {
            break;
        }
    }
    Ok(rows
        .into_iter()
        .map(|(post, ..)| post)
        .filter(|post| !shown.contains(&post.sequence))
        .collect())
}

fn holds_body(part: &str, tail: &str, body: &str) -> bool {
    let tail = crate::items::without_desk_tag(tail);
    // A cut part spends the whole prose budget and gains an ellipsis; markers alone can exceed it uncut.
    if part.contains('…') && part.chars().count() > super::desk_inbox::SUMMARY_PART_CHARS {
        return false;
    }
    // Assignment summaries render the original body, not the audio substitution.
    if let Some(assignment) = tail.strip_prefix(" (assigned to you by ") {
        // Anchor the separator to the known full body, never to text inside the note.
        let body = crate::attachments::clip(body, usize::MAX, "");
        let suffix = format!("; you lead this round and post first): {body}");
        let Some(by) = assignment.strip_suffix(&suffix) else {
            return false;
        };
        let agent = by.split_once(": ").map_or(by, |(agent, _)| agent);
        return !agent.is_empty() && !agent.contains(char::is_whitespace);
    }
    let Some(shown) = tail
        .strip_prefix(':')
        .or_else(|| tail.strip_prefix(" (you lead):"))
        .or_else(|| {
            tail.strip_prefix(
                " (context: not asked of you; react or stay silent unless you add something new):",
            )
        })
    else {
        return false;
    };
    shown.trim() == crate::attachments::clip(&crate::attachments::model_audio(body), usize::MAX, "")
}

fn not_available(thread_id: &str) -> StoreError {
    StoreError::Refused(Box::new(
        ActionableError::new(
            "channel_not_available",
            format!("`{thread_id}` is not an active group you belong to"),
        )
        .field("thread_id")
        .allowed_next_actions(vec![next_action(
            "read.groups",
            json!({}),
            "list your groups",
        )]),
    ))
}

fn mode_of(conn: &Connection, agent_id: &str) -> Result<UnreadMode, rusqlite::Error> {
    let mode: Option<String> = conn
        .query_row(
            "SELECT mode FROM agent_unread_modes WHERE agent_id = ?1",
            params![agent_id],
            |row| row.get(0),
        )
        .optional()?;
    Ok(mode
        .and_then(|m| UnreadMode::parse(&m))
        .unwrap_or_default())
}

impl Store {
    pub fn unread_mode(&self, agent_id: &str) -> Result<UnreadMode, StoreError> {
        self.with_connection(|conn| mode_of(conn, agent_id))
    }

    /// Only agents with a stored mode; the rest are in the default.
    pub fn unread_modes(&self) -> Result<HashMap<String, UnreadMode>, StoreError> {
        self.with_connection(|conn| {
            conn.prepare("SELECT agent_id, mode FROM agent_unread_modes")?
                .query_map([], |row| {
                    let mode: String = row.get(1)?;
                    Ok((row.get(0)?, UnreadMode::parse(&mode).unwrap_or_default()))
                })?
                .collect()
        })
    }

    /// Returns whether the agent exists. Turning it on starts the agent caught
    /// up; any other change leaves its bookmarks alone.
    pub fn set_unread_mode(&self, agent_id: &str, mode: UnreadMode) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            // Reserve the writer before taking a WAL snapshot that cannot be upgraded.
            let tx = rusqlite::Transaction::new_unchecked(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let exists: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM agents WHERE id = ?1)",
                params![agent_id],
                |row| row.get(0),
            )?;
            if !exists {
                return Ok(false);
            }
            if mode == UnreadMode::On && mode_of(&tx, agent_id)? != UnreadMode::On {
                tx.execute(
                    &format!(
                        "UPDATE board_participants SET read_through = {HEAD}
                         WHERE actor_kind = 'agent' AND actor_id = ?1
                           AND thread_id IN (SELECT id FROM board_threads WHERE scope = 'group')"
                    ),
                    params![agent_id],
                )?;
            }
            tx.execute(
                "INSERT INTO agent_unread_modes (agent_id, mode) VALUES (?1, ?2)
                 ON CONFLICT(agent_id) DO UPDATE SET mode = excluded.mode",
                params![agent_id, mode.as_str()],
            )?;
            tx.commit()?;
            Ok(true)
        })
    }

    /// `showing` contains claimed desk row IDs, never post IDs quoted in message text.
    pub fn group_unread(
        &self,
        agent_id: &str,
        showing: &HashSet<String>,
    ) -> Result<Vec<GroupUnread>, StoreError> {
        self.with_connection(|conn| {
            let threads = conn
                .prepare_cached(
                    "SELECT p.thread_id, t.title FROM board_participants p
                     JOIN board_threads t ON t.id = p.thread_id AND t.scope = 'group'
                     WHERE p.actor_id = ?1 AND p.actor_kind = 'agent'
                     ORDER BY p.thread_id",
                )?
                .query_map(params![agent_id], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut out = Vec::new();
            for (thread_id, title) in threads {
                let Some(mark) = bookmark(conn, agent_id, &thread_id)? else {
                    continue;
                };
                let posts = unread_posts(conn, agent_id, &thread_id, mark.read, showing)?;
                let (Some(first), Some(last)) = (posts.first(), posts.last()) else {
                    continue;
                };
                out.push(GroupUnread {
                    posts: posts.len(),
                    from_user: posts.iter().filter(|p| p.from_user).count(),
                    to_agent: posts.iter().filter(|p| p.to_agent).count(),
                    opened: posts.iter().filter(|p| p.sequence <= mark.opened).count(),
                    oldest_at: first.created_at.clone(),
                    newest_at: last.created_at.clone(),
                    oldest_sequence: first.sequence,
                    newest_sequence: last.sequence,
                    thread_id,
                    title,
                });
            }
            Ok(out)
        })
    }

    /// The unread posts of one group after the bookmark, or after `after` when that
    /// is later. Stops at `limit` posts or `max_bytes`, but returns at least one.
    pub fn group_unread_page(
        &self,
        agent_id: &str,
        thread_id: &str,
        after: u64,
        limit: usize,
        max_bytes: usize,
    ) -> Result<UnreadPage, StoreError> {
        self.with_connection_store(|conn| {
            let Some(mark) = bookmark(conn, agent_id, thread_id)? else {
                return Err(not_available(thread_id));
            };
            let after = after.max(mark.read);
            let unread = unread_posts(conn, agent_id, thread_id, after, &HashSet::new())?;
            let mut stmt = conn.prepare_cached(&format!(
                "SELECT {EVENT_COLUMNS_QUALIFIED} FROM board_events e
                 WHERE e.thread_id = ?1 AND e.sequence = ?2"
            ))?;
            let (mut posts, mut used) = (Vec::new(), 0);
            for post in unread.iter().take(limit) {
                let event = stmt.query_row(params![thread_id, post.sequence], event_from_row)?;
                used += event.payload.to_string().len() + POST_OVERHEAD_BYTES;
                if used > max_bytes && !posts.is_empty() {
                    break;
                }
                posts.push(event);
            }
            let standing = match unread[..posts.len()].iter().find(|p| p.from_user) {
                Some(first) => super::asks::standing(conn, thread_id, first.sequence as i64)?,
                None => HashMap::new(),
            };
            Ok(UnreadPage {
                standing,
                after,
                remaining: unread.len() - posts.len(),
                posts,
            })
        })
    }

    /// Records that the agent's desk fetched posts `first..=last`. It stops short
    /// of any unread post the page skipped over or returned `clipped`.
    pub fn note_group_opened(
        &self,
        agent_id: &str,
        thread_id: &str,
        first: u64,
        last: u64,
        clipped: &HashSet<u64>,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            // Reserve the writer before taking a WAL snapshot that cannot be upgraded.
            let tx = rusqlite::Transaction::new_unchecked(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let Some(mark) = bookmark(&tx, agent_id, thread_id)? else {
                return Ok(());
            };
            let missed = unread_posts(&tx, agent_id, thread_id, mark.opened, &HashSet::new())?
                .into_iter()
                .map(|p| p.sequence)
                .find(|s| *s < first || clipped.contains(s));
            let through = missed.map_or(last, |s| last.min(s.saturating_sub(1)));
            tx.execute(
                "UPDATE board_participants SET opened_through = ?3
                 WHERE thread_id = ?1 AND actor_kind = 'agent' AND actor_id = ?2
                   AND ?3 > ?4",
                params![thread_id, agent_id, through, mark.opened],
            )?;
            tx.commit()
        })
    }

    /// Moves the agent's bookmark to `through`. It settles nothing else.
    pub fn mark_group_read_through(
        &self,
        agent_id: &str,
        thread_id: &str,
        through: u64,
        skip: bool,
    ) -> Result<ReadMark, StoreError> {
        self.with_connection_store(|conn| {
            // Reserve the writer before taking a WAL snapshot that cannot be upgraded.
            let tx = rusqlite::Transaction::new_unchecked(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let Some(mark) = bookmark(&tx, agent_id, thread_id)? else {
                return Err(not_available(thread_id));
            };
            let newest: u64 = tx.query_row(
                "SELECT COALESCE(MAX(sequence), 0) FROM board_events WHERE thread_id = ?1",
                params![thread_id],
                |row| row.get(0),
            )?;
            if through > newest {
                return Err(StoreError::Refused(Box::new(
                    ActionableError::new(
                        "read_mark_past_newest",
                        format!("The newest post is {newest}. Mark only through a post you have read"),
                    )
                    .field("through")
                    .details(json!({"newest_sequence": newest})),
                )));
            }
            let unread = unread_posts(&tx, agent_id, thread_id, mark.read, &HashSet::new())?;
            let skipped: Vec<&UnreadPost> = unread
                .iter()
                .filter(|p| p.sequence > mark.opened && p.sequence <= through)
                .collect();
            let from_user = skipped.iter().filter(|p| p.from_user).count();
            if !skipped.is_empty() && !skip {
                return Err(StoreError::Refused(Box::new(
                    ActionableError::new(
                        "read_mark_unopened",
                        format!(
                            "{} of these posts were never opened, {from_user} from the user. Read them first, or pass skip=true",
                            skipped.len()
                        ),
                    )
                    .field("through")
                    .allowed_next_actions(vec![next_action(
                        "read.group",
                        json!({"thread_id": thread_id, "after_sequence": mark.opened, "detail": "all"}),
                        "read on from the last opened post",
                    )])
                    .details(json!({
                        "opened_through": mark.opened,
                        "unopened": skipped.len(),
                        "unopened_from_user": from_user,
                    })),
                )));
            }
            let moved = through > mark.read;
            if moved {
                tx.execute(
                    "UPDATE board_participants SET read_through = ?3
                     WHERE thread_id = ?1 AND actor_kind = 'agent' AND actor_id = ?2",
                    params![thread_id, agent_id, through],
                )?;
            }
            let marked = unread.iter().filter(|p| p.sequence <= through).count();
            let result = ReadMark {
                thread_id: thread_id.to_string(),
                read_through: mark.read.max(through),
                moved,
                marked,
                skipped: skipped.len(),
                skipped_from_user: from_user,
                still_unread: unread.len() - marked,
            };
            tx.commit()?;
            Ok(result)
        })
    }
}

#[cfg(test)]
mod concurrency;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::desk_inbox::{DeskBatch, NewDeskEvent};
    use crate::coordination::types::{Agent, AgentKind, AgentStatus};

    const T0: &str = "2026-01-01T00:00:00+00:00";
    const LATER: &str = "2026-01-01T01:00:00+00:00";

    pub(super) fn group_in(db: &Store, members: &[&str]) -> String {
        for id in members {
            db.create_agent(&Agent {
                id: (*id).into(),
                display_name: (*id).into(),
                handle: (*id).into(),
                kind: AgentKind::Worker,
                status: AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        }
        let members: Vec<String> = members.iter().map(|m| m.to_string()).collect();
        db.create_group("build", ("human", "human"), &members, Some(&members[0]), T0)
            .unwrap()
            .id
    }

    fn setup() -> (Store, String) {
        let db = Store::open_in_memory().unwrap();
        let group = group_in(&db, &["a", "b"]);
        (db, group)
    }

    pub(super) fn post(db: &Store, group: &str, actor: (&str, &str), body: &str) -> (String, u64) {
        let event = db
            .post_group_message(
                group,
                actor,
                body,
                &[],
                None,
                &uuid::Uuid::new_v4().to_string(),
                T0,
            )
            .unwrap();
        (event.event_id, event.sequence)
    }

    fn count(db: &Store, agent: &str) -> usize {
        db.group_unread(agent, &HashSet::new())
            .unwrap()
            .iter()
            .map(|g| g.posts)
            .sum()
    }

    pub(super) fn columns(db: &Store, group: &str, agent: &str) -> (Option<u64>, Option<u64>) {
        db.with_connection(|c| {
            c.query_row(
                "SELECT read_through, opened_through FROM board_participants
                 WHERE thread_id = ?1 AND actor_id = ?2",
                params![group, agent],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
        .unwrap()
    }

    pub(super) fn open(db: &Store, group: &str, agent: &str, first: u64, last: u64) {
        db.note_group_opened(agent, group, first, last, &HashSet::new())
            .unwrap();
    }

    fn code(error: StoreError) -> String {
        match error {
            StoreError::Refused(e) => e.code,
            other => panic!("{other}"),
        }
    }

    /// Everything unread must never touch.
    fn obligations(db: &Store) -> Vec<String> {
        db.with_connection(|c| {
            let mut out = Vec::new();
            for sql in [
                "SELECT event_id||recipient_kind||recipient_id||COALESCE(delivered_at,'-')||COALESCE(read_at,'-')||COALESCE(skipped_at,'-')||COALESCE(retry_at,'-') FROM message_deliveries ORDER BY 1",
                "SELECT round_id||lead_agent||status||COALESCE(lead_acked_at,'-') FROM group_rounds ORDER BY 1",
                "SELECT id||summary||COALESCE(delivered_at,'-')||COALESCE(resolved_at,'-') FROM desk_inbox ORDER BY 1",
                "SELECT post_event_id||agent_id FROM group_replies ORDER BY 1",
            ] {
                let mut stmt = c.prepare(sql)?;
                out.extend(stmt.query_map([], |r| r.get(0))?.collect::<Result<Vec<String>, _>>()?);
            }
            Ok(out)
        })
        .unwrap()
    }

    #[test]
    fn only_posts_missed_from_others_count() {
        let (db, g) = setup();
        post(&db, &g, ("human", "human"), "old enough to open the round");
        let (own, _) = post(&db, &g, ("agent", "b"), "my own post");
        post(&db, &g, ("agent", "a"), "one");
        db.post_group_reaction(&g, ("agent", "a"), &own, "check", "r1", T0)
            .unwrap();
        for (key, value) in [("notice", "round_stalled"), ("auto", "session_canvas")] {
            let (id, _) = post(&db, &g, ("agent", "a"), "machine line");
            db.with_connection(|c| {
                c.execute(
                    "UPDATE board_events SET payload_json = json_set(payload_json, '$.' || ?2, ?3)
                     WHERE event_id = ?1",
                    params![id, key, value],
                )
            })
            .unwrap();
        }
        let unread = db.group_unread("b", &HashSet::new()).unwrap();
        assert_eq!(unread.len(), 1);
        assert_eq!((unread[0].posts, unread[0].from_user), (2, 1));
        assert_eq!((unread[0].opened, unread[0].newest_sequence), (0, 3));
    }

    fn present(db: &Store, group: &str, agent: &str, summary: String) -> String {
        let row = db
            .enqueue_desk_event(
                &NewDeskEvent {
                    agent_id: agent.into(),
                    kind: "group".into(),
                    thread_id: Some(group.into()),
                    summary,
                    wake: true,
                    ..Default::default()
                },
                T0,
            )
            .unwrap();
        let batch = db
            .claim_desk_batch(
                &DeskBatch {
                    agent_id: agent.into(),
                    events: vec![row],
                },
                T0,
            )
            .unwrap();
        batch.events[0].id.clone()
    }

    fn assign(db: &Store, g: &str, note: Option<&str>) -> String {
        db.assign_group_round(g, "a", "b", note, LATER)
            .unwrap()
            .unwrap();
        let events = db.list_open_desk_events("b", 10).unwrap();
        let batch = db
            .claim_desk_batch(
                &DeskBatch {
                    agent_id: "b".into(),
                    events,
                },
                LATER,
            )
            .unwrap();
        assert_eq!(batch.events.len(), 1);
        batch.events[0].id.clone()
    }

    #[test]
    fn assigned_posts_need_the_full_body_and_current_row_or_receipt() {
        for note in [None, Some("client UI")] {
            for clipped in [false, true] {
                let (db, g) = setup();
                let body = if clipped {
                    "sample ".repeat(200)
                } else {
                    "sample".into()
                };
                let (id, seq) = post(&db, &g, ("human", "human"), &body);
                let row = assign(&db, &g, note);
                assert_eq!(count(&db, "b"), 1);
                let pending = db.group_unread("b", &HashSet::from([row])).unwrap();
                assert_eq!(pending.is_empty(), !clipped);
                // Assignment skips pending deliveries. A delivered nudge can still be seen.
                db.mark_direct_delivered(&id, "group_unanswered", "b", LATER)
                    .unwrap();
                assert_eq!(db.mark_group_seen("b", &[id], LATER).unwrap().len(), 1);
                assert_eq!(count(&db, "b"), usize::from(clipped));
                let mark = db.mark_group_read_through("b", &g, seq, false);
                if clipped {
                    assert_eq!(code(mark.unwrap_err()), "read_mark_unopened");
                } else {
                    assert_eq!(mark.unwrap().skipped, 0);
                }
            }
        }
    }

    #[test]
    fn assignment_delimiters_in_notes_cannot_hide_or_invent_delivery() {
        let separator = "; you lead this round and post first):";
        for clipped in [false, true] {
            let (db, g) = setup();
            let body = if clipped {
                "sample…"
            } else {
                "quoted; you lead this round and post first): sample"
            };
            let (id, seq) = post(&db, &g, ("human", "human"), body);
            let header = format!("[build] human [msg:{id}] (assigned to you by a: ");
            let note = if clipped {
                let padding = crate::coordination::desk_inbox::SUMMARY_PART_CHARS
                    - header.len()
                    - separator.len()
                    - " sample".len();
                format!("{}{separator} sample omitted", "x".repeat(padding))
            } else {
                format!("quoted [msg:{id}]{separator} nested{separator} misleading")
            };
            let row = assign(&db, &g, Some(&note));
            let summary = db.get_desk_event("b", &row).unwrap().unwrap().summary;
            if clipped {
                assert_eq!(summary.chars().count(), 801);
                assert!(summary.ends_with(&format!("{separator} {body}")));
                assert!(!summary.contains("omitted"));
            } else {
                assert_eq!(summary, format!("{header}{note}{separator} {body}"));
            }
            assert_eq!(count(&db, "b"), 1);
            let pending = db.group_unread("b", &HashSet::from([row])).unwrap();
            assert_eq!(pending.is_empty(), !clipped);
            db.mark_direct_delivered(&id, "group_unanswered", "b", LATER)
                .unwrap();
            assert_eq!(db.mark_group_seen("b", &[id], LATER).unwrap().len(), 1);
            assert_eq!(db.group_unread("b", &HashSet::new()).unwrap(), pending);
            let mark = db.mark_group_read_through("b", &g, seq, false);
            if clipped {
                assert_eq!(code(mark.unwrap_err()), "read_mark_unopened");
            } else {
                assert_eq!(mark.unwrap().skipped, 0);
            }
        }
    }

    #[test]
    fn assignment_note_and_body_references_are_not_delivery() {
        for in_note in [false, true] {
            let (db, g) = setup();
            let (earlier, _) = post(&db, &g, ("human", "human"), "original");
            let quote = format!("see [msg:{earlier}]: original");
            let body = if in_note { "sample" } else { &quote };
            let (id, _) = post(&db, &g, ("human", "human"), body);
            let row = assign(&db, &g, in_note.then_some(quote.as_str()));
            let pending = db.group_unread("b", &HashSet::from([row])).unwrap();
            assert_eq!((pending[0].posts, pending[0].from_user), (1, 1));
            for post in [&earlier, &id] {
                db.mark_direct_delivered(post, "group_unanswered", "b", LATER)
                    .unwrap();
            }
            assert_eq!(
                db.mark_group_seen("b", &[earlier, id], LATER)
                    .unwrap()
                    .len(),
                2
            );
            assert_eq!(db.group_unread("b", &HashSet::new()).unwrap(), pending);
        }
    }

    #[test]
    fn nested_reference_is_not_delivery_even_when_legacy_receipt_says_seen() {
        let db = crate::session::store_for_sessions().unwrap();
        let agent = "unread-receiver";
        let g = group_in(&db, &[agent, "unread-sender"]);
        let (id, seq) = post(&db, &g, ("human", "human"), "please check");
        let body = format!("see [msg:{id}]: please check");
        let (other, _) = post(&db, &g, ("agent", "unread-sender"), &body);
        let summary = format!("[build] unread-sender [msg:{other}]: {body}");
        let row = present(&db, &g, agent, summary.clone());
        let pending = db
            .group_unread(agent, &HashSet::from([row.clone()]))
            .unwrap();
        assert_eq!((pending[0].posts, pending[0].from_user), (1, 1));
        let envelope = format!(
            "<desk_events>\n<event id=\"{row}\" kind=\"group\">{summary}</event>\n</desk_events>"
        );
        assert!(crate::coordination::envelope_consumed(
            Some("inbox-unread-receiver"),
            &envelope
        ));
        let receipts = db.group_receipts(&[id.clone()]).unwrap();
        assert!(
            receipts[&id]
                .agents
                .iter()
                .any(|r| r.agent_id == agent && r.seen_at.is_some())
        );
        let seen = db.group_unread(agent, &HashSet::new()).unwrap();
        assert_eq!(seen[0].from_user, 1);
        assert_eq!(
            code(
                db.mark_group_read_through(agent, &g, seq, false)
                    .unwrap_err()
            ),
            "read_mark_unopened"
        );
        let mark = db.mark_group_read_through(agent, &g, seq, true).unwrap();
        assert_eq!((mark.skipped, mark.skipped_from_user), (1, 1));
    }

    #[test]
    fn a_post_shown_live_is_not_unread_and_seen_by_is_unchanged() {
        let (db, g) = setup();
        let (id, seq) = post(&db, &g, ("human", "human"), "hello");
        assert_eq!(count(&db, "a"), 1);
        let row = present(&db, &g, "a", format!("[build] human [msg:{id}]: hello"));
        assert!(
            db.group_unread("a", &HashSet::from([row]))
                .unwrap()
                .is_empty(),
            "a post in the steer going out now is being shown"
        );
        db.mark_group_seen("a", &[id.clone()], LATER).unwrap();
        assert_eq!(count(&db, "a"), 0);
        assert_eq!(count(&db, "b"), 1, "each agent has its own bookmark");

        let receipts =
            |db: &Store| serde_json::to_value(db.group_receipts(&[id.clone()]).unwrap()).unwrap();
        let before = receipts(&db);
        db.mark_group_read_through("a", &g, seq, false).unwrap();
        db.mark_group_read_through("b", &g, seq, true).unwrap();
        assert_eq!(receipts(&db), before, "marking read never shows as seen");
    }

    #[test]
    fn a_post_shown_cut_stays_unread() {
        let (db, g) = setup();
        let show = |body: &str| {
            let (id, seq) = post(&db, &g, ("human", "human"), body);
            let row = present(
                &db,
                &g,
                "a",
                format!("[build] human [msg:{id}] (you lead): {body}"),
            );
            db.mark_group_seen("a", &[id.clone()], LATER).unwrap();
            (row, seq)
        };
        show("short");
        show("ends with its own ellipsis…\n\nand a second line");
        assert_eq!(count(&db, "a"), 0);
        let (cut, _) = show(&"word ".repeat(400));
        assert_eq!(count(&db, "a"), 1);
        assert_eq!(
            db.group_unread("a", &HashSet::from([cut])).unwrap()[0].posts,
            1
        );
    }

    #[test]
    fn a_clipped_title_cannot_pass_as_an_earlier_post() {
        let (db, g) = setup();
        let limit = crate::coordination::desk_inbox::SUMMARY_PART_CHARS;
        let quoted = |id: &str| format!("old [msg:{id}]: ");
        let room = limit - 1 - quoted(&uuid::Uuid::new_v4().to_string()).len();
        let body = format!("{}…", "é".repeat(room));
        let (earlier, seq) = post(&db, &g, ("human", "human"), &body);
        let (new, _) = post(&db, &g, ("human", "human"), "never shown");
        let title = format!("{}{}", quoted(&earlier), "é".repeat(room + 50));
        let row = present(
            &db,
            &g,
            "a",
            format!("[{title}] human [msg:{new}]: never shown"),
        );
        let summary = db.get_desk_event("a", &row).unwrap().unwrap().summary;
        assert_eq!(summary, format!("[{}{body}", quoted(&earlier)));

        let pending = db.group_unread("a", &HashSet::from([row])).unwrap();
        assert_eq!((pending[0].posts, pending[0].from_user), (2, 2));
        assert_eq!(db.mark_group_seen("a", &[earlier], LATER).unwrap().len(), 1);
        assert_eq!(count(&db, "a"), 2);
        let mark = db.mark_group_read_through("a", &g, seq, false);
        assert_eq!(code(mark.unwrap_err()), "read_mark_unopened");
    }

    #[test]
    fn the_clip_guard_counts_characters_and_spares_uncut_parts() {
        let limit = crate::coordination::desk_inbox::SUMMARY_PART_CHARS;
        let marker = "[attached file — Q3 report.pdf; read it at this exact path: /u/0a1b.pdf]";
        for (extra, tail, unread) in [
            (0, "", 0),
            (0, "…", 0),
            (1, "", 1),
            (1, "…", 1),
            (0, marker, 0),
        ] {
            let (db, g) = setup();
            let header = |id: &str| format!("[build] human [msg:{id}]: ");
            let used = header(&uuid::Uuid::new_v4().to_string()).len();
            let ellipsis = usize::from(tail == "…");
            let mut body = "é".repeat(limit - used - ellipsis + extra);
            if tail == marker {
                body.push(' ');
            }
            body.push_str(tail);
            let (id, _) = post(&db, &g, ("human", "human"), &body);
            let row = present(&db, &g, "a", format!("{}{body}", header(&id)));
            let pending = db.group_unread("a", &HashSet::from([row])).unwrap();
            let pending: usize = pending.iter().map(|g| g.posts).sum();
            assert_eq!(pending, unread, "extra {extra}, tail {tail:?}");
        }
    }

    #[test]
    fn a_hundred_posts_count_right_and_unread_wakes_nobody() {
        let (db, g) = setup();
        post(&db, &g, ("agent", "a"), "first");
        let wakes = || {
            db.list_pending_group_deliveries(500, LATER)
                .unwrap()
                .into_iter()
                .filter(|p| p.recipient_id == "b")
                .count()
        };
        // The first post since the user reaches peers as it always has.
        let first = wakes();
        for n in 0..99 {
            post(&db, &g, ("agent", "a"), &format!("update {n}"));
        }
        let before = obligations(&db);
        assert_eq!(count(&db, "b"), 100);
        assert_eq!(wakes(), first);
        assert_eq!(obligations(&db), before);
    }

    #[test]
    fn a_post_that_lands_while_reading_stays_unread() {
        let (db, g) = setup();
        for n in 1..=50 {
            post(&db, &g, ("agent", "a"), &format!("post {n}"));
        }
        db.mark_group_read_through("b", &g, 40, true).unwrap();
        open(&db, &g, "b", 41, 50);
        post(&db, &g, ("human", "human"), "51");
        let mark = db.mark_group_read_through("b", &g, 50, false).unwrap();
        assert_eq!((mark.marked, mark.skipped, mark.still_unread), (10, 0, 1));
        let unread = db.group_unread("b", &HashSet::new()).unwrap();
        assert_eq!((unread[0].posts, unread[0].newest_sequence), (1, 51));
    }

    #[test]
    fn marks_move_forward_only_and_can_repeat() {
        let (db, g) = setup();
        for n in 1..=5 {
            post(&db, &g, ("agent", "a"), &format!("post {n}"));
        }
        open(&db, &g, "b", 1, 5);
        let mark = |n| db.mark_group_read_through("b", &g, n, false).unwrap();
        assert_eq!((mark(4).moved, mark(4).moved), (true, false));
        let back = mark(2);
        assert_eq!((back.read_through, back.moved, back.marked), (4, false, 0));
        assert_eq!(back.still_unread, 1);
        let ahead = db.mark_group_read_through("b", &g, 6, true).unwrap_err();
        assert_eq!(code(ahead), "read_mark_past_newest");
        assert_eq!(columns(&db, &g, "b"), (Some(4), Some(5)));
    }

    #[test]
    fn unopened_posts_need_skip_and_are_counted() {
        let (db, g) = setup();
        post(&db, &g, ("agent", "a"), "one");
        post(&db, &g, ("human", "human"), "two");
        post(&db, &g, ("agent", "a"), "three");
        open(&db, &g, "b", 1, 1);
        let refused = db.mark_group_read_through("b", &g, 3, false).unwrap_err();
        let StoreError::Refused(refused) = refused else {
            panic!("{refused}");
        };
        assert_eq!(refused.code, "read_mark_unopened");
        assert_eq!(
            refused.details.unwrap(),
            json!({"opened_through": 1, "unopened": 2, "unopened_from_user": 1})
        );
        assert_eq!(count(&db, "b"), 3, "a refused mark moves nothing");
        let mark = db.mark_group_read_through("b", &g, 3, true).unwrap();
        assert_eq!(
            (mark.marked, mark.skipped, mark.skipped_from_user),
            (3, 2, 1)
        );
        assert!(!db.mark_group_read_through("b", &g, 3, false).unwrap().moved);
    }

    #[test]
    fn opened_stops_at_gaps_and_clipped_posts() {
        let (db, g) = setup();
        for n in 1..=10 {
            post(&db, &g, ("agent", "a"), &format!("post {n}"));
        }
        open(&db, &g, "b", 8, 10);
        assert_eq!(
            columns(&db, &g, "b"),
            (Some(0), None),
            "1 to 7 were not fetched"
        );
        db.note_group_opened("b", &g, 1, 6, &HashSet::from([4]))
            .unwrap();
        assert_eq!(columns(&db, &g, "b").1, Some(3));
        open(&db, &g, "b", 4, 10);
        open(&db, &g, "b", 1, 2);
        assert_eq!(columns(&db, &g, "b").1, Some(10), "opened never moves back");
        let unread = db.group_unread("b", &HashSet::new()).unwrap();
        assert_eq!((unread[0].posts, unread[0].opened), (10, 10));
    }

    #[test]
    fn a_marked_user_request_is_still_owed_and_nudged() {
        let (db, g) = setup();
        let (id, seq) = post(&db, &g, ("human", "human"), "please check the build");
        open(&db, &g, "a", 1, seq);
        let before = obligations(&db);
        db.mark_group_read_through("a", &g, seq, false).unwrap();
        assert_eq!(count(&db, "a"), 0);
        assert_eq!(obligations(&db), before);
        let event = db.event_by_id(&id).unwrap().unwrap();
        assert!(!db.group_post_engaged(&event).unwrap());
        assert_eq!(
            db.open_group_round(&g).unwrap().unwrap().latest_event_id,
            id
        );
        assert!(
            db.list_pending_group_deliveries(50, LATER)
                .unwrap()
                .iter()
                .any(|p| p.recipient_kind == "group_unanswered" && p.recipient_id == "a")
        );
    }

    #[test]
    fn leaving_hides_everything_and_rejoining_starts_caught_up() {
        let db = Store::open_in_memory().unwrap();
        let g = group_in(&db, &["a", "b"]);
        let other = db
            .create_group(
                "other",
                ("human", "human"),
                &["a".into(), "b".into()],
                None,
                T0,
            )
            .unwrap()
            .id;
        post(&db, &g, ("agent", "a"), "private");
        post(&db, &other, ("agent", "a"), "shared");
        assert_eq!(count(&db, "b"), 2);
        db.remove_group_member(&g, "b").unwrap();
        let left = db.group_unread("b", &HashSet::new()).unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].thread_id, other);
        let refused = db.mark_group_read_through("b", &g, 1, true).unwrap_err();
        assert_eq!(code(refused), "channel_not_available");
        open(&db, &g, "b", 1, 1);

        post(&db, &g, ("agent", "a"), "while away");
        db.add_group_member(&g, "b").unwrap();
        assert_eq!(columns(&db, &g, "b"), (Some(2), None));
        assert_eq!(count(&db, "b"), 1);
        post(&db, &g, ("agent", "a"), "welcome back");
        db.add_group_member(&g, "b").unwrap();
        assert_eq!(
            count(&db, "b"),
            2,
            "adding a member twice keeps its bookmark"
        );

        db.leave_group(&g, LATER).unwrap();
        assert_eq!(count(&db, "b"), 1, "an archived group is hidden");
        assert!(db.mark_group_read_through("b", &g, 3, true).is_err());
        db.rejoin_group(&g).unwrap();
        assert_eq!(count(&db, "b"), 2);
    }

    #[test]
    fn a_withdrawn_post_leaves_the_count_and_can_be_marked_past() {
        let (db, g) = setup();
        post(&db, &g, ("agent", "a"), "keep");
        let (id, seq) = post(&db, &g, ("human", "human"), "oops");
        assert_eq!(count(&db, "b"), 2);
        db.unsend_message(&id, None, ("human", "human"), T0)
            .unwrap();
        assert_eq!(count(&db, "b"), 1);
        let mark = db.mark_group_read_through("b", &g, seq, true).unwrap();
        assert_eq!((mark.skipped, mark.skipped_from_user), (1, 0));
        assert_eq!(count(&db, "b"), 0);
    }

    #[test]
    fn unread_stays_in_shadow_until_turned_on_and_then_starts_caught_up() {
        let (db, g) = setup();
        let mode = |agent: &str| db.unread_mode(agent).unwrap();
        assert_eq!((mode("a"), mode("b")), (UnreadMode::Shadow, UnreadMode::Shadow));
        post(&db, &g, ("agent", "a"), "before");
        assert!(db.set_unread_mode("b", UnreadMode::Off).unwrap());
        assert_eq!(count(&db, "b"), 1);

        assert!(db.set_unread_mode("b", UnreadMode::On).unwrap());
        assert_eq!((mode("a"), mode("b")), (UnreadMode::Shadow, UnreadMode::On));
        assert_eq!(count(&db, "b"), 0, "nobody starts with a backlog");
        post(&db, &g, ("agent", "a"), "after");
        db.set_unread_mode("b", UnreadMode::On).unwrap();
        assert_eq!(count(&db, "b"), 1, "setting it again hides nothing");

        assert!(!db.set_unread_mode("ghost", UnreadMode::On).unwrap());
        db.delete_agent("b").unwrap();
        assert_eq!(mode("b"), UnreadMode::Shadow);
    }

    #[test]
    fn standing_does_not_depend_on_where_the_page_starts() {
        let (db, g) = setup();
        let user = ("human", "human");
        let (_, first) = post(&db, &g, user, "ask one");
        let (second, _) = post(&db, &g, user, "ask two");
        post(&db, &g, ("agent", "a"), "looking at both");
        post(&db, &g, ("agent", "a"), "the first one is done");
        let standing = |after: u64| {
            let page = db.group_unread_page("b", &g, after, 100, 10_000).unwrap();
            page.standing[&second].clone()
        };
        assert_eq!(standing(0), "being handled by a");
        assert_eq!(standing(first), "being handled by a");
        db.mark_group_read_through("b", &g, first, true).unwrap();
        assert_eq!(standing(0), "being handled by a");
    }

    #[test]
    fn a_missing_bookmark_means_caught_up_and_is_set_on_first_use() {
        let (db, g) = setup();
        post(&db, &g, ("agent", "a"), "old");
        db.with_connection(|c| c.execute("UPDATE board_participants SET read_through = NULL", []))
            .unwrap();
        assert_eq!(count(&db, "b"), 0);
        post(&db, &g, ("agent", "a"), "new");
        assert_eq!(count(&db, "b"), 1);
    }

    #[test]
    fn an_older_database_starts_caught_up_and_bookmarks_survive_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snippet.db");
        let g = {
            let db = Store::open(&path).unwrap();
            let g = group_in(&db, &["a", "b"]);
            for n in 1..=3 {
                post(&db, &g, ("agent", "a"), &format!("post {n}"));
            }
            db.with_connection(|c| {
                c.execute_batch(
                    "ALTER TABLE board_participants DROP COLUMN read_through;
                     ALTER TABLE board_participants DROP COLUMN opened_through;",
                )
            })
            .unwrap();
            g
        };
        {
            let db = Store::open(&path).unwrap();
            assert_eq!(columns(&db, &g, "b"), (Some(3), None));
            assert_eq!(columns(&db, &g, "human"), (None, None));
            assert_eq!(count(&db, "b"), 0);
            post(&db, &g, ("agent", "a"), "four");
            post(&db, &g, ("agent", "a"), "five");
            open(&db, &g, "b", 4, 4);
            // An older release adds members without naming the new columns.
            db.with_connection(|c| {
                c.execute(
                    "INSERT INTO board_participants (thread_id, actor_id, actor_kind)
                     VALUES (?1, 'c', 'agent')",
                    params![g],
                )
            })
            .unwrap();
        }
        let db = Store::open(&path).unwrap();
        assert_eq!(columns(&db, &g, "b"), (Some(3), Some(4)));
        assert_eq!(
            count(&db, "b"),
            2,
            "a restart keeps the missed posts listed"
        );
        assert_eq!(columns(&db, &g, "c"), (Some(5), None));
    }
}
