//! Group threads: board threads with scope `group` where several agents and
//! the human talk with turn-taking.
//!
//! A post is an ordinary `group_message` board event. Who gets woken is
//! recorded in `message_deliveries` like a direct message: `group` rows are
//! the immediate wakes, `group_deferred` rows carry a `retry_at` ten seconds
//! out and are skipped at fire time once anyone has replied to the post
//! (`group_replies` is the claim ledger, one reply per agent per post), or
//! once any agent has posted in the thread since. Naming a member in the body
//! (id, handle, display name or nickname) wakes it like a mention; generic
//! words such as `snippet` count only as `@snippet`. Each human post opens or
//! joins a `group_rounds` row whose lead can fail over for that round only. An agent's first post after the latest human post also
//! reaches the other agents as a `group_peer` wake; later posts in that round
//! reach only whom they name, which bounds agents waking each other.

use rusqlite::{OptionalExtension, params};
use serde::Serialize;
use serde_json::json;

use super::direct::{EVENT_COLUMNS_QUALIFIED, PendingDirectMessage, actor_ref, event_from_row};
use super::types::CoordinationEvent;
use super::{Store, StoreError};
use crate::actionable::{next_action, simple_action};
use crate::tools::ActionableError;

/// How long a deferred group wake waits for someone else to answer first.
pub const GROUP_DEFER_SECONDS: i64 = 10;

/// How long a human's post may go unanswered before the lead is woken once
/// with an `[owed_reply]` nudge: the backstop when every member stays quiet.
pub const GROUP_UNANSWERED_SECONDS: i64 = 600;

/// Failed deliveries after which a group wake is given up on.
const MAX_GROUP_DELIVERY_ATTEMPTS: u32 = 12;

/// One participant of a group, in its wire form.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct GroupMember {
    pub kind: String,
    pub id: String,
}

/// A group thread as listed for a reader.
#[derive(Debug, Clone, Serialize)]
pub struct GroupSummary {
    pub id: String,
    pub title: String,
    pub members: Vec<GroupMember>,
    pub lead: Option<String>,
    pub created_at: String,
    pub last_event_at: Option<String>,
    /// Events the human has not read yet.
    pub unread: i64,
    pub last_message: Option<GroupLastMessage>,
    /// `active`, or `archived` once the human left: history stays readable
    /// and nobody can post until the human rejoins.
    pub status: &'static str,
    pub archived_at: Option<String>,
    /// Each agent member's declared scope in this group, by agent id.
    pub roles: Vec<GroupRole>,
}

/// One agent's one-line scope in a group: what it owns and answers there.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct GroupRole {
    pub agent_id: String,
    pub scope: String,
    pub set_by: String,
    pub updated_at: String,
}

/// Longest scope line a member may declare.
pub const GROUP_SCOPE_MAX_CHARS: usize = 160;

/// How long an assigned round keeps unmentioned human follow-ups with its
/// assignee.
pub const GROUP_ASSIGNED_STICKY_SECONDS: i64 = 1800;

/// The newest post in a group, for the list preview.
#[derive(Debug, Clone, Serialize)]
pub struct GroupLastMessage {
    pub from_kind: String,
    pub from_id: String,
    pub body: String,
    pub at: String,
}

/// Validation failures cross `with_connection` as `InvalidParameterName`
/// and are mapped back to [`StoreError::InvalidInput`] at the boundary.
/// Members named in `body` by id, handle or display name, as whole words.
/// An agent's message to the user without a "human," or "@human" it opens with.
pub(crate) fn without_human_opener(body: &str) -> std::borrow::Cow<'_, str> {
    let text = body.trim_start();
    let tagged = text.starts_with('@');
    let name = text.strip_prefix('@').unwrap_or(text);
    let rest = match name.get(..5) {
        Some(word) if word.eq_ignore_ascii_case("human") => &name[5..],
        _ => return body.into(),
    };
    let said = rest.trim_start_matches([',', ':']);
    let addressed = said.len() < rest.len() && (tagged || rest.starts_with(','));
    let said = said.trim_start();
    if said.is_empty() || !(addressed || tagged && rest.starts_with(char::is_whitespace)) {
        return body.into();
    }
    // Only a plain word gets its capital: a path, link or name keeps its own.
    let word = said.split_whitespace().next().unwrap_or_default();
    let word = word.trim_end_matches([',', '.', ':', ';', '?', '!']);
    if !word.chars().all(|c| c.is_lowercase() || c == '\'' || c == '\u{2019}') {
        return said.into();
    }
    let first = said.chars().next().map_or(0, char::len_utf8);
    format!("{}{}", said[..first].to_uppercase(), &said[first..]).into()
}

/// Whether an agent's post mentions the user: `human` in `mentions` (with or
/// without a leading @), or `@human` in the text.
pub(crate) fn mentions_human(body: &str, mentions: &[String]) -> bool {
    if mentions.iter().any(|m| {
        m.trim()
            .trim_start_matches('@')
            .eq_ignore_ascii_case("human")
    }) {
        return true;
    }
    let text = body.to_lowercase();
    text.match_indices("@human").any(|(at, m)| {
        let open = text[..at]
            .chars()
            .next_back()
            .is_none_or(|c| !(c.is_alphanumeric() || c == '_'));
        let close = text[at + m.len()..]
            .chars()
            .next()
            .is_none_or(|c| !(c.is_alphanumeric() || matches!(c, '_' | '-')));
        open && close
    })
}

/// Words that are also ordinary prose (the product name, the lead's role):
/// they name an agent only as an explicit `@word`.
const GENERIC_TERMS: &[&str] = &["snippet", "lead"];

#[cfg(test)]
pub(crate) fn named_in_body(body: &str, members: &[(String, String, String)]) -> Vec<String> {
    let terms: Vec<(String, Vec<String>)> = members
        .iter()
        .map(|(id, display, handle)| {
            (
                id.clone(),
                vec![id.clone(), handle.clone(), display.clone()],
            )
        })
        .collect();
    named_by_terms(body, &terms)
}

/// Members named in `body` by any of their terms (id, handle, display name,
/// nickname) as whole words; a generic or short term counts only as `@term`.
pub(crate) fn named_by_terms(body: &str, members: &[(String, Vec<String>)]) -> Vec<String> {
    let text = body.to_lowercase();
    let joined = |c: char| c.is_alphanumeric() || matches!(c, '-' | '_' | '/');
    let found = |term: &str| {
        let term = term.trim().trim_start_matches('@').to_lowercase();
        if term.is_empty() {
            return false;
        }
        let generic = term.chars().count() < 3 || GENERIC_TERMS.contains(&term.as_str());
        text.match_indices(&term).any(|(at, m)| {
            let mut before = text[..at].chars().rev();
            let mut after = text[at + m.len()..].chars();
            let open = match before.next() {
                Some('@') => before.next().is_none_or(|c| !joined(c) && c != '.'),
                _ if generic => false,
                Some(c) => !(joined(c) || c == '.'),
                None => true,
            };
            let close = match after.next() {
                Some('.') => !after.next().is_some_and(|c| c.is_alphanumeric()),
                Some(c) => !joined(c),
                None => true,
            };
            open && close
        })
    };
    members
        .iter()
        .filter(|(_, terms)| terms.iter().any(|t| found(t)))
        .map(|(id, _)| id.clone())
        .collect()
}

const SCOPE_STOPWORDS: &[&str] = &[
    "a", "about", "all", "also", "an", "and", "any", "are", "as", "at", "be", "but", "by", "can",
    "do", "does", "for", "from", "get", "has", "have", "how", "i", "if", "in", "into", "is", "it",
    "its", "just", "me", "my", "no", "not", "of", "on", "or", "our", "own", "please", "related",
    "so", "some", "stuff", "that", "the", "their", "them", "then", "there", "these", "they",
    "thing", "this", "those", "to", "too", "up", "us", "was", "we", "what", "when", "where",
    "which", "who", "why", "will", "with", "work", "would", "you", "your",
];

fn scope_stem(word: &str) -> String {
    let w = word.to_lowercase();
    let n = w.chars().count();
    if n > 4 && w.ends_with("ies") {
        return format!("{}y", &w[..w.len() - 3]);
    }
    if n > 4
        && ["ches", "shes", "sses", "xes", "zes"]
            .iter()
            .any(|s| w.ends_with(s))
    {
        return w[..w.len() - 2].to_string();
    }
    if n > 3 && w.ends_with('s') && !w.ends_with("ss") && !w.ends_with("us") && !w.ends_with("is") {
        return w[..w.len() - 1].to_string();
    }
    w
}

fn scope_terms(text: &str) -> std::collections::HashSet<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .map(str::to_lowercase)
        .filter(|w| w.chars().count() >= 2 && !w.chars().all(|c| c.is_ascii_digit()))
        .filter(|w| !SCOPE_STOPWORDS.contains(&w.as_str()))
        .map(|w| scope_stem(&w))
        .filter(|w| !SCOPE_STOPWORDS.contains(&w.as_str()))
        .collect()
}

/// The one member whose scope `body` matches by a term no other scope has;
/// None when nothing matches or several members do.
pub(crate) fn scope_owner(body: &str, scopes: &[(String, String)]) -> Option<String> {
    let sets: Vec<(&str, std::collections::HashSet<String>)> = scopes
        .iter()
        .map(|(agent, scope)| (agent.as_str(), scope_terms(scope)))
        .collect();
    let words = scope_terms(body);
    let mut owners = sets.iter().filter(|(agent, terms)| {
        terms.iter().any(|t| {
            words.contains(t)
                && !sets
                    .iter()
                    .any(|(other, o)| other != agent && o.contains(t))
        })
    });
    match (owners.next(), owners.next()) {
        (Some((agent, _)), None) => Some(agent.to_string()),
        _ => None,
    }
}

/// The member an unaddressed human post falls to by declared scope, if it is
/// unambiguous and that member is awake in the group.
fn scope_responder(
    conn: &rusqlite::Connection,
    thread_id: &str,
    agents: &[String],
    body: &str,
) -> Result<Option<String>, rusqlite::Error> {
    let scopes: Vec<(String, String)> = load_roles(conn, thread_id)?
        .into_iter()
        .filter(|r| agents.contains(&r.agent_id))
        .map(|r| (r.agent_id, r.scope))
        .collect();
    let Some(owner) = scope_owner(body, &scopes) else {
        return Ok(None);
    };
    Ok(Some(owner))
}

fn load_nicknames(
    conn: &rusqlite::Connection,
) -> Result<std::collections::HashMap<String, String>, rusqlite::Error> {
    let mut stmt = conn.prepare("SELECT agent_id, nickname FROM agent_nicknames")?;
    let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
    rows.collect()
}

fn invalid_input(message: String) -> rusqlite::Error {
    rusqlite::Error::InvalidParameterName(message)
}

fn group_store_result<T>(result: Result<T, StoreError>) -> Result<T, StoreError> {
    result.map_err(|error| match error {
        StoreError::Sqlite(rusqlite::Error::InvalidParameterName(message)) => {
            StoreError::InvalidInput(message)
        }
        other => other,
    })
}

fn reply_target_invalid(post_id: &str) -> StoreError {
    StoreError::Refused(Box::new(
        ActionableError::new(
            "group_reply_target_invalid",
            format!(
                "`{post_id}` is not a post in this group. Pass the event id of the group post you are answering"
            ),
        )
        .field("in_reply_to")
        .allowed_next_actions(vec![simple_action(
            "use_the_post_id",
            "Pass the event id of the group post you are answering. read.thread on this group lists them.",
        )])
        .details(json!({"in_reply_to": post_id})),
    ))
}

fn reply_exists(
    tx: &rusqlite::Transaction<'_>,
    thread_id: &str,
    agent: &str,
    post_id: &str,
) -> Result<StoreError, StoreError> {
    let (reply_id, sequence): (String, Option<i64>) = tx.query_row(
        "SELECT r.reply_event_id, e.sequence FROM group_replies r
         LEFT JOIN board_events e ON e.event_id = r.reply_event_id
         WHERE r.post_event_id = ?1 AND r.agent_id = ?2",
        params![post_id, agent],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let mut read = json!({"thread_id": thread_id});
    if let Some(sequence) = sequence {
        read["after_sequence"] = json!(sequence - 1);
        read["limit"] = json!(1);
    }
    Ok(StoreError::Refused(Box::new(
        ActionableError::new(
            "group_reply_exists",
            format!("{agent} already replied to this post. Nothing was posted. Read the earlier reply `{reply_id}`, then post again only if you have a distinct result."),
        )
        .field("in_reply_to")
        .allowed_next_actions(vec![
            next_action("read.thread", read, "read your earlier reply first"),
            simple_action(
                "send_only_a_distinct_result",
                "Post again only if you have a result the earlier reply does not contain. Never repeat the same answer in another form.",
            ),
        ])
        .details(json!({"in_reply_to": post_id, "reply_event_id": reply_id})),
    )))
}

fn group_from_row(
    conn: &rusqlite::Connection,
    row: &rusqlite::Row<'_>,
) -> Result<GroupSummary, rusqlite::Error> {
    let id: String = row.get(0)?;
    let archived_at: Option<String> = row.get(6)?;
    let members = conn
        .prepare(
            "SELECT actor_id, actor_kind FROM board_participants
             WHERE thread_id = ?1 ORDER BY actor_id",
        )?
        .query_map(params![id], |r| {
            Ok(GroupMember {
                kind: r.get(1)?,
                id: r.get(0)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let last_message = conn
        .query_row(
            "SELECT actor_kind, actor_id, payload_json, created_at FROM board_events
             WHERE thread_id = ?1 AND event_type = 'group_message'
               AND json_extract(payload_json, '$.reaction') IS NULL
               AND json_extract(payload_json, '$.unsent') IS NULL
             ORDER BY sequence DESC LIMIT 1",
            params![id],
            |r| {
                let payload: String = r.get(2)?;
                let body = serde_json::from_str::<serde_json::Value>(&payload)
                    .ok()
                    .and_then(|v| v.get("body").and_then(|b| b.as_str()).map(str::to_owned))
                    .unwrap_or_default();
                Ok(GroupLastMessage {
                    from_kind: r.get(0)?,
                    from_id: r.get(1)?,
                    body: crate::items::visible_words(&body),
                    at: r.get(3)?,
                })
            },
        )
        .optional()?;
    let roles = load_roles(conn, &id)?;
    Ok(GroupSummary {
        id,
        title: row.get(1)?,
        members,
        lead: row.get(2)?,
        created_at: row.get(3)?,
        last_event_at: row.get(4)?,
        unread: row.get(5)?,
        last_message,
        status: if archived_at.is_some() {
            "archived"
        } else {
            "active"
        },
        archived_at,
        roles,
    })
}

fn load_roles(
    conn: &rusqlite::Connection,
    thread_id: &str,
) -> Result<Vec<GroupRole>, rusqlite::Error> {
    conn.prepare(
        "SELECT agent_id, scope, set_by, updated_at FROM group_roles
         WHERE thread_id = ?1 ORDER BY agent_id",
    )?
    .query_map(params![thread_id], |r| {
        Ok(GroupRole {
            agent_id: r.get(0)?,
            scope: r.get(1)?,
            set_by: r.get(2)?,
            updated_at: r.get(3)?,
        })
    })?
    .collect()
}

/// A scope as stored: trimmed, one line, at most [`GROUP_SCOPE_MAX_CHARS`];
/// None clears it.
pub fn normalize_group_scope(scope: Option<&str>) -> Result<Option<String>, StoreError> {
    let Some(scope) = scope.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if scope.contains(['\n', '\r']) {
        return Err(StoreError::InvalidInput("a scope is one line".into()));
    }
    if scope.chars().count() > GROUP_SCOPE_MAX_CHARS {
        return Err(StoreError::InvalidInput(format!(
            "a scope is at most {GROUP_SCOPE_MAX_CHARS} characters"
        )));
    }
    Ok(Some(scope.to_string()))
}

const GROUP_COLUMNS: &str = "t.id, t.title,
        (SELECT lead_agent FROM group_meta m WHERE m.thread_id = t.id),
        t.created_at,
        (SELECT MAX(e.created_at) FROM board_events e WHERE e.thread_id = t.id),
        (SELECT COUNT(*) FROM message_deliveries d
          JOIN board_events e2 ON e2.event_id = d.event_id
          WHERE e2.thread_id = t.id
            AND d.recipient_kind = 'human' AND d.recipient_id = 'human'
            AND d.read_at IS NULL),
        (SELECT archived_at FROM group_meta m WHERE m.thread_id = t.id)";

fn refuse_if_archived(conn: &rusqlite::Connection, thread_id: &str) -> Result<(), rusqlite::Error> {
    let archived: Option<String> = conn
        .query_row(
            "SELECT archived_at FROM group_meta WHERE thread_id = ?1",
            params![thread_id],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    match archived {
        Some(_) => Err(invalid_input(
            "this group is archived because the user left it; nothing can be posted until they rejoin".into(),
        )),
        None => Ok(()),
    }
}

pub(crate) fn answer_group_round_on(
    conn: &rusqlite::Connection,
    thread_id: &str,
    agent_id: &str,
    now: &str,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE group_rounds SET lead_acked_at = ?2
         WHERE thread_id = ?1 AND status = 'open' AND lead_acked_at IS NULL",
        params![thread_id, now],
    )?;
    conn.execute(
        "UPDATE desk_inbox SET resolved_at = ?2, resolution = 'noop', updated_at = ?2
         WHERE kind = 'round' AND thread_id = ?1 AND agent_id != ?3
           AND resolved_at IS NULL AND presented_at IS NULL",
        params![thread_id, now, agent_id],
    )?;
    Ok(())
}

/// The lead a no-mention post goes to: the configured lead while it is still
/// a member, else the agent the human last addressed, else the first agent.
fn resolve_lead(
    conn: &rusqlite::Connection,
    thread_id: &str,
    agents: &[String],
) -> Result<Option<String>, rusqlite::Error> {
    let stored: Option<Option<String>> = conn
        .query_row(
            "SELECT lead_agent FROM group_meta WHERE thread_id = ?1",
            params![thread_id],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(Some(lead)) = stored
        && agents.iter().any(|a| a == &lead)
    {
        return Ok(Some(lead));
    }
    let mut stmt = conn.prepare(
        "SELECT payload_json FROM board_events
         WHERE thread_id = ?1 AND actor_kind = 'human' AND event_type = 'group_message'
         ORDER BY sequence DESC LIMIT 20",
    )?;
    let rows = stmt.query_map(params![thread_id], |row| row.get::<_, String>(0))?;
    for payload in rows {
        let payload: serde_json::Value = serde_json::from_str(&payload?).unwrap_or_default();
        let mut mentions = payload
            .get("mentions")
            .and_then(|m| m.as_array())
            .into_iter()
            .flatten()
            .filter_map(|m| m.as_str());
        if let Some(lead) = mentions.find(|m| agents.iter().any(|a| a.as_str() == *m)) {
            return Ok(Some(lead.to_string()));
        }
    }
    Ok(agents.first().cloned())
}

/// Who answers an unmentioned human post before the configured lead: the
/// agent whose post it replies to, else the assignee of a recent assigned
/// round. Returns the agent and, for an assigned round, who assigned it.
fn sticky_responder(
    conn: &rusqlite::Connection,
    thread_id: &str,
    agents: &[String],
    in_reply_to: Option<&str>,
    now: &str,
) -> Result<Option<(String, Option<String>)>, rusqlite::Error> {
    let available = |agent: &str| agents.iter().any(|a| a == agent);
    if let Some(post_id) = in_reply_to {
        let author: Option<(String, String)> = conn
            .query_row(
                "SELECT actor_kind, actor_id FROM board_events
                 WHERE event_id = ?1 AND thread_id = ?2",
                params![post_id, thread_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((kind, id)) = author
            && kind == "agent"
            && available(&id)
        {
            return Ok(Some((id, None)));
        }
    }
    let Some(round) = open_round(conn, thread_id)? else {
        return Ok(None);
    };
    let Some(by) = round.assigned_by.clone() else {
        return Ok(None);
    };
    let recent = match (
        chrono::DateTime::parse_from_rfc3339(&round.opened_at),
        chrono::DateTime::parse_from_rfc3339(now),
    ) {
        (Ok(opened), Ok(at)) => (at - opened).num_seconds() <= GROUP_ASSIGNED_STICKY_SECONDS,
        _ => false,
    };
    if recent && available(&round.lead_agent) {
        return Ok(Some((round.lead_agent, Some(by))));
    }
    Ok(None)
}

/// Transactional writer for a tagged attention post in a group. The human
/// delivery/history row is written in the caller's transaction; agent fan-out,
/// round open/answer, first-reply credit and owed-reply state are all absent
/// by construction.
#[allow(clippy::too_many_arguments)]
pub(crate) fn append_attention_group_tx(
    tx: &rusqlite::Transaction<'_>,
    thread_id: &str,
    actor: (&str, &str),
    body: &str,
    event_id: &str,
    idempotency_key: &str,
    created_at: &str,
    extra: serde_json::Map<String, serde_json::Value>,
) -> Result<CoordinationEvent, rusqlite::Error> {
    let scope: Option<String> = tx
        .query_row(
            "SELECT scope FROM board_threads WHERE id = ?1",
            params![thread_id],
            |row| row.get(0),
        )
        .optional()?;
    if scope.as_deref() != Some("group") {
        return Err(invalid_input(format!(
            "`{thread_id}` is not a group thread"
        )));
    }
    refuse_if_archived(tx, thread_id)?;
    for (kind, id) in [("agent", actor.1), ("human", "human")] {
        let member: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM board_participants
                 WHERE thread_id = ?1 AND actor_kind = ?2 AND actor_id = ?3",
                params![thread_id, kind, id],
                |row| row.get(0),
            )
            .optional()?;
        if member.is_none() {
            return Err(invalid_input(format!(
                "{kind}:{id} is not a member of this group"
            )));
        }
    }

    let mut payload = serde_json::json!({
        "body": body,
        "mentions": Vec::<String>::new(),
        "from_kind": actor.0,
        "from_id": actor.1,
    });
    if let Some(dst) = payload.as_object_mut() {
        dst.extend(extra);
    }
    let event = CoordinationEvent {
        event_id: event_id.to_string(),
        thread_id: thread_id.to_string(),
        partition_key: format!("thread:{thread_id}"),
        sequence: 0,
        event_type: "group_message".into(),
        actor_kind: actor.0.to_string(),
        actor_id: actor.1.to_string(),
        payload_version: 1,
        payload,
        causation_id: None,
        correlation_id: None,
        idempotency_key: idempotency_key.to_string(),
        created_at: created_at.to_string(),
    };
    let saved = super::events::append_event_tx(tx, &event)?;
    tx.execute(
        "INSERT OR IGNORE INTO message_deliveries
         (event_id, recipient_kind, recipient_id, recipient, queued_at, delivered_at)
         VALUES (?1, 'human', 'human', ?2, ?3, ?3)",
        params![saved.event_id, actor_ref("human", "human"), created_at],
    )?;
    Ok(saved)
}

impl Store {
    /// Create a group thread. The human is always a member; `members` are
    /// agent ids. Returns the new group.
    pub fn create_group(
        &self,
        title: &str,
        created_by: (&str, &str),
        members: &[String],
        lead: Option<&str>,
        created_at: &str,
    ) -> Result<GroupSummary, StoreError> {
        let thread_id = format!("group:{}", uuid::Uuid::new_v4());
        if let Some(lead) = lead
            && !members.iter().any(|m| m == lead)
        {
            return Err(StoreError::InvalidInput(format!(
                "lead `{lead}` is not one of the group's members"
            )));
        }
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "INSERT INTO board_threads (id, scope, subject_id, title, created_at)
                 VALUES (?1, 'group', NULL, ?2, ?3)",
                params![thread_id, title, created_at],
            )?;
            for member in members {
                tx.execute(
                    "INSERT OR IGNORE INTO board_participants (thread_id, actor_id, actor_kind, read_through)
                     VALUES (?1, ?2, 'agent', 0)",
                    params![thread_id, member],
                )?;
            }
            tx.execute(
                "INSERT OR IGNORE INTO board_participants (thread_id, actor_id, actor_kind)
                 VALUES (?1, 'human', 'human')",
                params![thread_id],
            )?;
            tx.execute(
                "INSERT INTO group_meta (thread_id, lead_agent, created_by, created_at)
                 VALUES (?1, ?2, ?3, ?4)",
                params![
                    thread_id,
                    lead,
                    actor_ref(created_by.0, created_by.1),
                    created_at
                ],
            )?;
            tx.commit()?;
            Ok(())
        })?;
        self.get_group(&thread_id)?.ok_or_else(|| {
            StoreError::InvalidInput(format!("group `{thread_id}` vanished during create"))
        })
    }

    /// Group threads, most recently created first; archived ones (the human
    /// left) only when `include_archived`.
    pub fn list_groups(&self, include_archived: bool) -> Result<Vec<GroupSummary>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {GROUP_COLUMNS} FROM board_threads t
                 WHERE t.scope = 'group'
                   AND (?1 OR NOT EXISTS (
                        SELECT 1 FROM group_meta m
                         WHERE m.thread_id = t.id AND m.archived_at IS NOT NULL))
                 ORDER BY t.created_at DESC"
            ))?;
            let rows =
                stmt.query_map(params![include_archived], |row| group_from_row(conn, row))?;
            rows.collect()
        })
    }

    /// One group thread, or `None` when the id is not a group.
    pub fn get_group(&self, thread_id: &str) -> Result<Option<GroupSummary>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {GROUP_COLUMNS} FROM board_threads t
                 WHERE t.id = ?1 AND t.scope = 'group'"
            ))?;
            let mut rows = stmt.query_map(params![thread_id], |row| group_from_row(conn, row))?;
            rows.next().transpose()
        })
    }

    /// Rename a group.
    pub fn set_group_title(&self, thread_id: &str, title: &str) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE board_threads SET title = ?2 WHERE id = ?1 AND scope = 'group'",
                params![thread_id, title],
            )?;
            Ok(())
        })
    }

    /// Set the group's lead agent. The lead must be an agent participant.
    pub fn set_group_lead(&self, thread_id: &str, agent_id: &str) -> Result<(), StoreError> {
        group_store_result(self.with_connection(|conn| {
            let member: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM board_participants
                     WHERE thread_id = ?1 AND actor_kind = 'agent' AND actor_id = ?2",
                    params![thread_id, agent_id],
                    |row| row.get(0),
                )
                .optional()?;
            if member.is_none() {
                return Err(invalid_input(format!(
                    "`{agent_id}` is not an agent in this group"
                )));
            }
            conn.execute(
                "UPDATE group_meta SET lead_agent = ?2 WHERE thread_id = ?1",
                params![thread_id, agent_id],
            )?;
            Ok(())
        }))
    }

    /// Set or clear (`scope` None or blank) an agent member's scope. Who may
    /// edit whose scope is the caller's check; this validates membership and
    /// the one-line shape.
    pub fn set_group_role(
        &self,
        thread_id: &str,
        agent_id: &str,
        scope: Option<&str>,
        set_by: &str,
        now: &str,
    ) -> Result<Option<GroupRole>, StoreError> {
        let scope = normalize_group_scope(scope)?;
        let now = ts(now)?;
        group_store_result(self.with_connection(|conn| {
            let member: bool = conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM board_participants
                 WHERE thread_id = ?1 AND actor_kind = 'agent' AND actor_id = ?2)",
                params![thread_id, agent_id],
                |row| row.get(0),
            )?;
            if !member {
                return Err(invalid_input(format!("`{agent_id}` is not an agent in this group")));
            }
            let Some(scope) = scope else {
                conn.execute(
                    "DELETE FROM group_roles WHERE thread_id = ?1 AND agent_id = ?2",
                    params![thread_id, agent_id],
                )?;
                return Ok(None);
            };
            conn.execute(
                "INSERT INTO group_roles (thread_id, agent_id, scope, set_by, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(thread_id, agent_id) DO UPDATE
                 SET scope = excluded.scope, set_by = excluded.set_by, updated_at = excluded.updated_at",
                params![thread_id, agent_id, scope, set_by, now],
            )?;
            Ok(Some(GroupRole {
                agent_id: agent_id.to_string(),
                scope,
                set_by: set_by.to_string(),
                updated_at: now,
            }))
        }))
    }

    /// One line naming each agent member, the group lead and declared scopes:
    /// `acra (lead): harness backend; snippet: client UI`. None for a
    /// non-group.
    pub fn group_roster_line(&self, thread_id: &str) -> Result<Option<String>, StoreError> {
        let Some(group) = self.get_group(thread_id)? else {
            return Ok(None);
        };
        let parts: Vec<String> = group
            .members
            .iter()
            .filter(|m| m.kind == "agent")
            .map(|m| {
                let lead = if group.lead.as_deref() == Some(m.id.as_str()) {
                    " (lead)"
                } else {
                    ""
                };
                match group.roles.iter().find(|r| r.agent_id == m.id) {
                    Some(role) => format!("{}{lead}: {}", m.id, role.scope),
                    None => format!("{}{lead}", m.id),
                }
            })
            .collect();
        Ok(Some(parts.join("; ")))
    }

    /// Add an agent to a group.
    pub fn add_group_member(&self, thread_id: &str, agent_id: &str) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "INSERT OR IGNORE INTO board_participants (thread_id, actor_id, actor_kind, read_through)
                 VALUES (?1, ?2, 'agent',
                         (SELECT COALESCE(MAX(sequence), 0) FROM board_events WHERE thread_id = ?1))",
                params![thread_id, agent_id],
            )?;
            Ok(())
        })
    }

    /// Remove an agent from a group. The human is never removable; removing
    /// the lead clears the lead so the default resolution takes over.
    pub fn remove_group_member(&self, thread_id: &str, agent_id: &str) -> Result<(), StoreError> {
        if agent_id == "human" {
            return Err(StoreError::InvalidInput(
                "the human is always a member of a group".into(),
            ));
        }
        self.with_connection(|conn| {
            conn.execute(
                "DELETE FROM board_participants
                 WHERE thread_id = ?1 AND actor_kind = 'agent' AND actor_id = ?2",
                params![thread_id, agent_id],
            )?;
            conn.execute(
                "UPDATE group_meta SET lead_agent = NULL
                 WHERE thread_id = ?1 AND lead_agent = ?2",
                params![thread_id, agent_id],
            )?;
            conn.execute(
                "DELETE FROM group_roles WHERE thread_id = ?1 AND agent_id = ?2",
                params![thread_id, agent_id],
            )?;
            Ok(())
        })
    }

    /// The human leaves: the group is archived with its history kept. Pending
    /// agent wakes, the open round and the group's open desk events are settled
    /// and the human's unread is cleared, so nothing about it surfaces again.
    /// Returns whether the group was active.
    pub fn leave_group(&self, thread_id: &str, now: &str) -> Result<bool, StoreError> {
        let now = ts(now)?;
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changed = tx.execute(
                "UPDATE group_meta SET archived_at = ?2
                 WHERE thread_id = ?1 AND archived_at IS NULL",
                params![thread_id, now],
            )?;
            if changed == 0 {
                return Ok(false);
            }
            tx.execute(
                "DELETE FROM board_participants WHERE thread_id = ?1 AND actor_kind = 'human'",
                params![thread_id],
            )?;
            tx.execute(
                "UPDATE message_deliveries SET delivered_at = ?2, skipped_at = ?2
                 WHERE delivered_at IS NULL
                   AND recipient_kind IN ('group', 'group_deferred', 'group_peer', 'group_unanswered')
                   AND event_id IN (SELECT event_id FROM board_events WHERE thread_id = ?1)",
                params![thread_id, now],
            )?;
            tx.execute(
                "UPDATE message_deliveries SET read_at = ?2
                 WHERE recipient_kind = 'human' AND read_at IS NULL
                   AND event_id IN (SELECT event_id FROM board_events WHERE thread_id = ?1)",
                params![thread_id, now],
            )?;
            tx.execute(
                "UPDATE group_rounds SET status = 'closed'
                 WHERE thread_id = ?1 AND status IN ('open', 'stalled')",
                params![thread_id],
            )?;
            tx.execute(
                "UPDATE desk_inbox SET resolved_at = ?2, resolution = 'noop', updated_at = ?2
                 WHERE kind = 'group' AND thread_id = ?1 AND resolved_at IS NULL",
                params![thread_id, now],
            )?;
            tx.commit()?;
            Ok(true)
        })
    }

    /// The human rejoins an archived group. Nothing skipped while it was
    /// archived is replayed. Returns whether the group was archived.
    pub fn rejoin_group(&self, thread_id: &str) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changed = tx.execute(
                "UPDATE group_meta SET archived_at = NULL
                 WHERE thread_id = ?1 AND archived_at IS NOT NULL",
                params![thread_id],
            )?;
            tx.execute(
                "INSERT OR IGNORE INTO board_participants (thread_id, actor_id, actor_kind)
                 VALUES (?1, 'human', 'human')",
                params![thread_id],
            )?;
            tx.commit()?;
            Ok(changed > 0)
        })
    }

    /// Delete a group with its posts and their pending wakes. Returns whether it existed.
    pub fn delete_group(&self, thread_id: &str) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            for table in ["message_deliveries", "group_replies"] {
                let column = if table == "group_replies" {
                    "post_event_id"
                } else {
                    "event_id"
                };
                tx.execute(
                    &format!(
                        "DELETE FROM {table} WHERE {column} IN
                         (SELECT event_id FROM board_events WHERE thread_id = ?1)"
                    ),
                    params![thread_id],
                )?;
            }
            let removed = tx.execute(
                "DELETE FROM board_threads WHERE id = ?1 AND scope = 'group'",
                params![thread_id],
            )?;
            tx.commit()?;
            Ok(removed > 0)
        })
    }

    /// Whether `(kind, id)` sits in the group's participant list.
    pub fn is_group_member(
        &self,
        thread_id: &str,
        kind: &str,
        id: &str,
    ) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM board_participants
                 WHERE thread_id = ?1 AND actor_kind = ?2 AND actor_id = ?3)",
                params![thread_id, kind, id],
                |row| row.get(0),
            )
        })
    }

    /// Post to a group thread and schedule its turn-taking wakes.
    ///
    /// Mentioned agents are queued for immediate delivery; with no mentions
    /// the lead is, unless the poster IS the lead. Every other agent gets a
    /// deferred wake [`GROUP_DEFER_SECONDS`] out, which the delivery loop
    /// drops once anyone has replied to the post. An agent reply
    /// (`in_reply_to`) claims its one reply per post here, so a second reply
    /// to the same post is refused before the event is written.
    #[allow(clippy::too_many_arguments)]
    pub fn post_group_message(
        &self,
        thread_id: &str,
        actor: (&str, &str),
        body: &str,
        mentions: &[String],
        in_reply_to: Option<&str>,
        idempotency_key: &str,
        created_at: &str,
    ) -> Result<CoordinationEvent, StoreError> {
        self.post_group_message_ex(
            thread_id,
            actor,
            body,
            mentions,
            in_reply_to,
            idempotency_key,
            created_at,
            None,
        )
    }

    /// Return whether this call wrote the event, so HTTP retries don't fan out twice.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn post_group_message_with_outcome(
        &self,
        thread_id: &str,
        actor: (&str, &str),
        body: &str,
        mentions: &[String],
        in_reply_to: Option<&str>,
        idempotency_key: &str,
        created_at: &str,
        extra: Option<serde_json::Value>,
        gate: Option<&mut super::catch_up::Gate>,
    ) -> Result<(CoordinationEvent, bool), StoreError> {
        self.post_group_message_inner(
            thread_id,
            actor,
            body,
            mentions,
            in_reply_to,
            idempotency_key,
            created_at,
            extra,
            true,
            gate,
        )
    }

    /// Return a committed HTTP send before opening attachments or transcribing
    /// again. The write transaction still deduplicates concurrent requests.
    pub(crate) fn human_group_post_for_key(
        &self,
        thread_id: &str,
        key: &str,
    ) -> Result<Option<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                &format!(
                    "SELECT {EVENT_COLUMNS_QUALIFIED} FROM board_events e
                     JOIN board_threads t ON t.id = e.thread_id AND t.scope = 'group'
                     JOIN board_participants p ON p.thread_id = e.thread_id
                         AND p.actor_kind = 'human' AND p.actor_id = 'human'
                     LEFT JOIN group_meta m ON m.thread_id = e.thread_id
                     WHERE e.thread_id = ?1 AND e.actor_id = 'human' AND e.idempotency_key = ?2
                       AND e.actor_kind = 'human' AND e.event_type = 'group_message'
                       AND m.archived_at IS NULL"
                ),
                params![thread_id, key],
                event_from_row,
            )
            .optional()
        })
    }

    /// [`Self::post_group_message`] carrying extra payload keys (approval,
    /// question, task_result, artifact cards) merged into the event payload.
    #[allow(clippy::too_many_arguments)]
    pub fn post_group_message_ex(
        &self,
        thread_id: &str,
        actor: (&str, &str),
        body: &str,
        mentions: &[String],
        in_reply_to: Option<&str>,
        idempotency_key: &str,
        created_at: &str,
        extra: Option<serde_json::Value>,
    ) -> Result<CoordinationEvent, StoreError> {
        self.post_group_message_with_outcome(
            thread_id,
            actor,
            body,
            mentions,
            in_reply_to,
            idempotency_key,
            created_at,
            extra,
            None,
        )
        .map(|(event, _)| event)
    }

    /// A card post that wakes nobody: the event lands on the thread with only
    /// the human delivery row, so the app renders it live without any agent
    /// turn. Used for approval/question/artifact mirrors.
    #[allow(clippy::too_many_arguments)]
    pub fn post_group_card(
        &self,
        thread_id: &str,
        actor: (&str, &str),
        body: &str,
        extra: Option<serde_json::Value>,
        idempotency_key: &str,
        created_at: &str,
    ) -> Result<CoordinationEvent, StoreError> {
        self.post_group_message_inner(
            thread_id,
            actor,
            body,
            &[],
            None,
            idempotency_key,
            created_at,
            extra,
            false,
            None,
        )
        .map(|(event, _)| event)
    }

    #[allow(clippy::too_many_arguments)]
    fn post_group_message_inner(
        &self,
        thread_id: &str,
        actor: (&str, &str),
        body: &str,
        mentions: &[String],
        in_reply_to: Option<&str>,
        idempotency_key: &str,
        created_at: &str,
        extra: Option<serde_json::Value>,
        wake_agents: bool,
        mut gate: Option<&mut super::catch_up::Gate>,
    ) -> Result<(CoordinationEvent, bool), StoreError> {
        if let Some(gate) = &mut gate {
            gate.reply = Some(serde_json::json!({
                "group": thread_id, "from_kind": actor.0, "from": actor.1, "body": body,
                "mentions": mentions, "in_reply_to": in_reply_to, "key": idempotency_key,
                "extra": extra,
            }));
        }
        let event_id = uuid::Uuid::new_v4().to_string();
        let after = |secs: i64| {
            chrono::DateTime::parse_from_rfc3339(created_at)
                .map(|at| (at + chrono::Duration::seconds(secs)).to_rfc3339())
                .unwrap_or_else(|_| created_at.to_string())
        };
        let defer_at = after(GROUP_DEFER_SECONDS);
        let nudge_at = after(GROUP_UNANSWERED_SECONDS);

        let mut stored: Vec<String> = mentions
            .iter()
            .filter(|m| {
                !m.trim()
                    .trim_start_matches('@')
                    .eq_ignore_ascii_case("human")
            })
            .cloned()
            .collect();
        if actor.0 == "agent" && mentions_human(body, mentions) {
            stored.push("human".into());
        }
        let body: &str = &match actor.0 {
            "agent" => without_human_opener(body),
            _ => body.into(),
        };
        let mut payload = serde_json::json!({
            "body": body,
            "mentions": stored,
            "from_kind": actor.0,
            "from_id": actor.1,
        });
        if let Some(post_id) = in_reply_to {
            payload["in_reply_to"] = serde_json::json!(post_id);
        }
        if let Some(extra) = extra
            && let (Some(dst), Some(src)) = (payload.as_object_mut(), extra.as_object())
        {
            for (key, value) in src {
                dst.insert(key.clone(), value.clone());
            }
        }
        let event = CoordinationEvent {
            event_id: event_id.clone(),
            thread_id: thread_id.to_string(),
            partition_key: format!("thread:{thread_id}"),
            sequence: 0,
            event_type: "group_message".into(),
            actor_kind: actor.0.to_string(),
            actor_id: actor.1.to_string(),
            payload_version: 1,
            payload,
            causation_id: None,
            correlation_id: None,
            idempotency_key: idempotency_key.to_string(),
            created_at: created_at.to_string(),
        };
        // Only a final, addressed message consumes the answer slot. Cards
        // and typed interim replies remain visible without silencing the owner.
        let final_reply = wake_agents
            && actor.0 == "agent"
            && in_reply_to.is_some()
            && matches!(
                event.payload.get("reply_stage").and_then(|v| v.as_str()),
                None | Some("answer")
            )
            && event.payload.get("choices").is_none();
        let stamp = ts(created_at)?;
        group_store_result(self.with_connection_store(|conn| {
            // Reserve the writer before taking a WAL snapshot that cannot be upgraded.
            let tx = rusqlite::Transaction::new_unchecked(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let scope: Option<String> = tx
                .query_row(
                    "SELECT scope FROM board_threads WHERE id = ?1",
                    params![thread_id],
                    |row| row.get(0),
                )
                .optional()?;
            if scope.as_deref() != Some("group") {
                return Err(invalid_input(format!(
                    "`{thread_id}` is not a group thread"
                ))
                .into());
            }
            refuse_if_archived(&tx, thread_id)?;
            let member: Option<i64> = tx
                .query_row(
                    "SELECT 1 FROM board_participants
                     WHERE thread_id = ?1 AND actor_kind = ?2 AND actor_id = ?3",
                    params![thread_id, actor.0, actor.1],
                    |row| row.get(0),
                )
                .optional()?;
            if member.is_none() {
                return Err(invalid_input(format!(
                    "{}:{} is not a member of this group",
                    actor.0, actor.1
                ))
                .into());
            }
            if let Some(existing) = tx.query_row(
                &format!("SELECT {EVENT_COLUMNS_QUALIFIED} FROM board_events e WHERE e.thread_id=?1 AND e.actor_id=?2 AND e.idempotency_key=?3"),
                params![thread_id, actor.1, idempotency_key], event_from_row,
            ).optional()? {
                return Ok((existing, false));
            }
            if let Some(gate) = &mut gate
                && let Some(moved_on) = super::catch_up::check(&tx, gate)?
            {
                tx.commit()?;
                return Err(moved_on);
            }
            if let Some(post_id) = in_reply_to {
                let kind: Option<String> = tx
                    .query_row(
                        "SELECT event_type FROM board_events
                         WHERE event_id = ?1 AND thread_id = ?2",
                        params![post_id, thread_id],
                        |row| row.get(0),
                    )
                    .optional()?;
                if kind.as_deref() != Some("group_message") {
                    return Err(reply_target_invalid(post_id));
                }
                if final_reply {
                    let claimed = tx.execute(
                        "INSERT OR IGNORE INTO group_replies
                         (post_event_id, agent_id, reply_event_id, claimed_at)
                         VALUES (?1, ?2, ?3, ?4)",
                        params![post_id, actor.1, event_id, created_at],
                    )?;
                    if claimed == 0 {
                        return Err(reply_exists(&tx, thread_id, actor.1, post_id)?);
                    }
                }
            }

            let agents: Vec<String> = tx
                .prepare(
                    "SELECT actor_id FROM board_participants
                     WHERE thread_id = ?1 AND actor_kind = 'agent' ORDER BY actor_id",
                )?
                .query_map(params![thread_id], |row| row.get(0))?
                .collect::<Result<Vec<_>, _>>()?;
            let poster_agent = (actor.0 == "agent").then_some(actor.1);
            let nicknames = load_nicknames(&tx)?;
            let everyone = mentions.iter().any(|m| m == "everyone");
            let mut mentioned: Vec<String> = Vec::new();
            if everyone {
                for agent in &agents {
                    if poster_agent != Some(agent.as_str()) {
                        mentioned.push(agent.clone());
                    }
                }
            } else {
                for mention in mentions {
                    let bare = mention.trim().trim_start_matches('@');
                    let resolved = agents.iter().find(|a| a.as_str() == bare).or_else(|| {
                        agents.iter().find(|a| {
                            nicknames
                                .get(a.as_str())
                                .is_some_and(|n| n.trim().eq_ignore_ascii_case(bare))
                        })
                    });
                    if let Some(agent) = resolved
                        && poster_agent != Some(agent.as_str())
                        && !mentioned.contains(agent)
                    {
                        mentioned.push(agent.clone());
                    }
                }
            }
            let names: Vec<(String, Vec<String>)> = {
                let mut stmt = tx.prepare(
                    "SELECT id, display_name, handle FROM agents WHERE id = ?1",
                )?;
                let mut out = Vec::new();
                for agent in &agents {
                    let mut terms: Vec<String> = match stmt
                        .query_row(params![agent], |r| {
                            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))
                        })
                        .optional()?
                    {
                        Some((id, display, handle)) => vec![id, handle, display],
                        None => Vec::new(),
                    };
                    if let Some(nick) = nicknames.get(agent) {
                        terms.push(nick.clone());
                    }
                    if !terms.is_empty() {
                        out.push((agent.clone(), terms));
                    }
                }
                out
            };
            for agent in named_by_terms(body, &names) {
                if poster_agent != Some(agent.as_str()) && !mentioned.contains(&agent) {
                    mentioned.push(agent);
                }
            }
            // An agent's first post in a round (since the latest human post)
            // reaches the other agents; later ones only whom they name, so
            // agents cannot keep waking each other.
            let peers: Vec<String> = match poster_agent {
                Some(poster) => {
                    let earlier: i64 = tx.query_row(
                        "SELECT COUNT(*) FROM board_events
                         WHERE thread_id = ?1 AND event_type = 'group_message'
                           AND actor_kind = 'agent' AND actor_id = ?2
                           AND json_extract(payload_json, '$.attention_post') IS NULL
                           AND sequence > COALESCE((
                               SELECT MAX(sequence) FROM board_events
                               WHERE thread_id = ?1 AND event_type = 'group_message'
                                 AND actor_kind = 'human'), 0)",
                        params![thread_id, poster],
                        |row| row.get(0),
                    )?;
                    if earlier == 0 {
                        agents
                            .iter()
                            .filter(|a| a.as_str() != poster && !mentioned.contains(a))
                            .cloned()
                            .collect()
                    } else {
                        Vec::new()
                    }
                }
                None => Vec::new(),
            };
            let configured = resolve_lead(&tx, thread_id, &agents)?;
            let sticky = if poster_agent.is_none() && mentioned.is_empty() {
                sticky_responder(&tx, thread_id, &agents, in_reply_to, created_at)?
            } else {
                None
            };
            let scoped = if actor.0 == "human" && mentioned.is_empty() && sticky.is_none() {
                scope_responder(&tx, thread_id, &agents, body)?
            } else {
                None
            };
            let (lead, carried_by) = match (sticky, scoped) {
                (Some((agent, by)), _) => (Some(agent), by),
                (None, Some(agent)) => (Some(agent), None),
                (None, None) => (configured, None),
            };
            let immediate: Vec<String> = if !mentioned.is_empty() || poster_agent.is_some() {
                mentioned
            } else {
                match lead.as_deref() {
                    Some(lead) if poster_agent != Some(lead) => vec![lead.to_string()],
                    _ => Vec::new(),
                }
            };
            let deferred: Vec<String> = agents
                .iter()
                .filter(|a| poster_agent.is_none() && !immediate.contains(a))
                .cloned()
                .collect();
            let round_lead = if actor.0 == "human" && wake_agents {
                match lead.as_deref() {
                    Some(lead) if immediate.iter().any(|a| a == lead) => {
                        Some((lead.to_string(), carried_by.clone()))
                    }
                    _ => immediate.first().cloned().map(|a| (a, None)),
                }
            } else {
                None
            };

            if wake_agents {
            for agent in &immediate {
                tx.execute(
                    "INSERT OR IGNORE INTO message_deliveries
                     (event_id, recipient_kind, recipient_id, recipient, queued_at)
                     VALUES (?1, 'group', ?2, ?3, ?4)",
                    params![event_id, agent, actor_ref("group", agent), created_at],
                )?;
            }
            for agent in &peers {
                tx.execute(
                    "INSERT OR IGNORE INTO message_deliveries
                     (event_id, recipient_kind, recipient_id, recipient, queued_at)
                     VALUES (?1, 'group_peer', ?2, ?3, ?4)",
                    params![event_id, agent, actor_ref("group_peer", agent), created_at],
                )?;
            }
            for agent in &deferred {
                tx.execute(
                    "INSERT OR IGNORE INTO message_deliveries
                     (event_id, recipient_kind, recipient_id, recipient, queued_at, retry_at)
                     VALUES (?1, 'group_deferred', ?2, ?3, ?4, ?5)",
                    params![event_id, agent, actor_ref("group_deferred", agent), created_at, defer_at],
                )?;
            }
            // The nudge goes to whoever owes the reply, not always the group lead.
            let owes = round_lead.as_ref().map(|(agent, _)| agent.as_str());
            if let (None, Some(lead)) = (poster_agent, owes.or(lead.as_deref())) {
                tx.execute(
                    "INSERT OR IGNORE INTO message_deliveries
                     (event_id, recipient_kind, recipient_id, recipient, queued_at, retry_at)
                     VALUES (?1, 'group_unanswered', ?2, ?3, ?4, ?5)",
                    params![event_id, lead, actor_ref("group_unanswered", lead), created_at, nudge_at],
                )?;
            }
            }
            let own_read = (actor.0 == "human").then_some(created_at);
            tx.execute(
                "INSERT OR IGNORE INTO message_deliveries
                 (event_id, recipient_kind, recipient_id, recipient, queued_at, delivered_at, read_at)
                 VALUES (?1, 'human', 'human', ?2, ?3, ?3, ?4)",
                params![event_id, actor_ref("human", "human"), created_at, own_read],
            )?;
            let saved = super::events::append_event_tx(&tx, &event)?;
            if let Some((lead, assigned_by)) = round_lead {
                open_group_round_tx(&tx,thread_id, &lead, assigned_by.as_deref(), &saved.event_id, &stamp)?;
            } else if let Some(target) = in_reply_to {
                if final_reply && open_round(&tx, thread_id)?.is_some_and(|round| round.latest_event_id == target) {
                    answer_group_round_on(&tx, thread_id, actor.1, &stamp)?;
                } else if wake_agents && actor.0 == "agent"
                    && matches!(event.payload["reply_stage"].as_str(), Some("status" | "clarification")) {
                    tx.execute("UPDATE group_rounds SET lead_acked_at=?3 WHERE thread_id=?1 AND lead_agent=?2
                        AND status='open' AND lead_acked_at IS NULL AND latest_event_id=?4",
                        params![thread_id,actor.1,stamp,target])?;
                }
                if actor.0 == "agent" && event.payload["reply_stage"] == "clarification" {
                    super::asks::settle_asked_back(&tx, actor.1, target, &stamp)?;
                }
            }
            if let Some(gate) = gate {
                super::catch_up::sent(&tx, gate)?;
            }
            tx.commit()?;
            Ok((saved, true))
        }))
    }

    /// React to a post in a group. The reaction is an event on the thread with
    /// no body, visible to everyone who reads it, and it wakes nobody: a group
    /// post is not an awaited question, so a reaction there only acknowledges.
    pub fn post_group_reaction(
        &self,
        thread_id: &str,
        actor: (&str, &str),
        target_event_id: &str,
        reaction: &str,
        idempotency_key: &str,
        created_at: &str,
    ) -> Result<CoordinationEvent, StoreError> {
        self.post_group_reaction_ex(
            thread_id,
            actor,
            target_event_id,
            reaction,
            false,
            idempotency_key,
            created_at,
        )
    }

    /// `removed` records taking a reaction back; readers fold events in order.
    pub fn post_group_reaction_ex(
        &self,
        thread_id: &str,
        actor: (&str, &str),
        target_event_id: &str,
        reaction: &str,
        removed: bool,
        idempotency_key: &str,
        created_at: &str,
    ) -> Result<CoordinationEvent, StoreError> {
        self.post_group_reaction_with_outcome(
            thread_id,
            actor,
            target_event_id,
            reaction,
            removed,
            idempotency_key,
            created_at,
            None,
        )
        .map(|(event, _)| event)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn post_group_reaction_with_outcome(
        &self,
        thread_id: &str,
        actor: (&str, &str),
        target_event_id: &str,
        reaction: &str,
        removed: bool,
        idempotency_key: &str,
        created_at: &str,
        request_fingerprint: Option<&str>,
    ) -> Result<(CoordinationEvent, bool), StoreError> {
        let reaction = reaction.trim();
        if reaction.is_empty() {
            return Err(StoreError::InvalidInput("`reaction` is required".into()));
        }
        let event_id = uuid::Uuid::new_v4().to_string();
        let mut payload = serde_json::json!({
                "body": "",
                "kind": "reaction",
                "reaction": reaction,
                "reply_to": target_event_id,
                "in_reply_to": target_event_id,
                "mentions": [],
                "from_kind": actor.0,
                "from_id": actor.1,
        });
        if removed {
            payload["removed"] = serde_json::json!(true);
        }
        if let Some(fingerprint) = request_fingerprint {
            payload["request_fingerprint"] = serde_json::json!(fingerprint);
        }
        let event = CoordinationEvent {
            event_id: event_id.clone(),
            thread_id: thread_id.to_string(),
            partition_key: format!("thread:{thread_id}"),
            sequence: 0,
            event_type: "group_message".into(),
            actor_kind: actor.0.to_string(),
            actor_id: actor.1.to_string(),
            payload_version: 1,
            payload,
            causation_id: None,
            correlation_id: None,
            idempotency_key: idempotency_key.to_string(),
            created_at: created_at.to_string(),
        };
        let stamp = if actor.0 == "agent" && !removed {
            Some(ts(created_at)?)
        } else {
            None
        };
        group_store_result(self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let scope: Option<String> = tx
                .query_row(
                    "SELECT scope FROM board_threads WHERE id = ?1",
                    params![thread_id],
                    |row| row.get(0),
                )
                .optional()?;
            if scope.as_deref() != Some("group") {
                return Err(invalid_input(format!(
                    "`{thread_id}` is not a group thread"
                )));
            }
            refuse_if_archived(&tx, thread_id)?;
            let member: Option<i64> = tx
                .query_row(
                    "SELECT 1 FROM board_participants
                     WHERE thread_id = ?1 AND actor_kind = ?2 AND actor_id = ?3",
                    params![thread_id, actor.0, actor.1],
                    |row| row.get(0),
                )
                .optional()?;
            if member.is_none() {
                return Err(invalid_input(format!(
                    "{}:{} is not a member of this group",
                    actor.0, actor.1
                )));
            }
            let target: Option<(String, Option<String>)> = tx
                .query_row(
                    "SELECT event_type, json_extract(payload_json, '$.reaction') FROM board_events
                     WHERE event_id = ?1 AND thread_id = ?2",
                    params![target_event_id, thread_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            if !matches!(target, Some((ref kind, None)) if kind == "group_message") {
                return Err(invalid_input(format!(
                    "`{target_event_id}` is not a post in this group"
                )));
            }
            let saved = super::events::append_event_tx(&tx, &event)?;
            if saved.event_id != event_id {
                return Ok((saved, false));
            }
            if actor.0 == "human" {
                tx.execute(
                    "INSERT OR IGNORE INTO message_deliveries
                     (event_id, recipient_kind, recipient_id, recipient, queued_at, delivered_at, read_at)
                     VALUES (?1, 'human', 'human', ?2, ?3, ?3, ?3)",
                    params![event_id, actor_ref("human", "human"), created_at],
                )?;
            }
            if let Some(stamp) = stamp {
                tx.execute(
                    "UPDATE group_rounds SET lead_acked_at = ?3
                     WHERE thread_id = ?1 AND lead_agent = ?2 AND status = 'open'
                       AND latest_event_id = ?4 AND lead_acked_at IS NULL",
                    params![thread_id, actor.1, stamp, target_event_id],
                )?;
            }
            tx.commit()?;
            Ok((saved, true))
        }))
    }

    /// Who leads the current round: the set lead, else the agent the human last
    /// addressed, else the first agent.
    pub fn group_round_lead(&self, thread_id: &str) -> Result<Option<String>, StoreError> {
        self.with_connection(|conn| {
            let agents: Vec<String> = conn
                .prepare(
                    "SELECT actor_id FROM board_participants
                     WHERE thread_id = ?1 AND actor_kind = 'agent' ORDER BY actor_id",
                )?
                .query_map(params![thread_id], |row| row.get(0))?
                .collect::<Result<Vec<_>, _>>()?;
            resolve_lead(conn, thread_id, &agents)
        })
    }

    /// Agents woken at once for `post_event_id` (the named ones, or the lead).
    pub fn group_immediate_recipients(
        &self,
        post_event_id: &str,
    ) -> Result<Vec<String>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT recipient_id FROM message_deliveries
                 WHERE event_id = ?1 AND recipient_kind = 'group' ORDER BY recipient_id",
            )?;
            let rows = stmt
                .query_map(params![post_event_id], |row| row.get(0))?
                .collect::<Result<Vec<String>, _>>()?;
            Ok(rows)
        })
    }

    /// Recover the latest current human request addressed to this desk from the
    /// stable origin map, not from a coalesced inbox body's most recent author.
    pub(crate) fn group_desk_human_origin(
        &self,
        inbox: &str,
        owner: &str,
        thread: &str,
    ) -> Result<Option<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                &format!(
                    "SELECT {EVENT_COLUMNS_QUALIFIED}
                 FROM loose_origins o
                 JOIN board_events e ON e.event_id=o.message_id AND e.thread_id=o.thread_id
                 JOIN message_deliveries d ON d.event_id=e.event_id AND d.recipient_id=o.owner
                    AND d.recipient_kind='group'
                 JOIN board_participants p ON p.thread_id=e.thread_id AND p.actor_id=o.owner
                    AND p.actor_kind='agent'
                 WHERE o.inbox_id=?1 AND o.owner=?2 AND o.thread_id=?3 AND o.eligible=1
                    AND e.actor_kind='human' AND e.actor_id='human' AND e.event_type='group_message'
                    AND json_extract(e.payload_json,'$.unsent') IS NULL
                    AND json_extract(e.payload_json,'$.reaction') IS NULL
                    AND NOT EXISTS (
                       SELECT 1 FROM group_meta m WHERE m.thread_id=e.thread_id
                         AND m.archived_at IS NOT NULL)
                 ORDER BY e.sequence DESC LIMIT 1"
                ),
                params![inbox, owner, thread],
                event_from_row,
            )
            .optional()
        })
    }

    /// Push one agent's deferred wake for a post to `retry_at`, while whoever
    /// was woken first is still working on it.
    pub fn postpone_group_delivery(
        &self,
        post_event_id: &str,
        agent_id: &str,
        retry_at: &str,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE message_deliveries SET retry_at = ?3
                 WHERE event_id = ?1 AND recipient_kind = 'group_deferred'
                   AND recipient_id = ?2 AND delivered_at IS NULL",
                params![post_event_id, agent_id, retry_at],
            )?;
            Ok(())
        })
    }

    /// Whether anyone has claimed a reply to `post_event_id`. The deferred
    /// wake checks this when it fires: one answer closes the window for all.
    pub fn group_has_replies(&self, post_event_id: &str) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM group_replies r JOIN board_events e
                    ON e.event_id = r.reply_event_id WHERE r.post_event_id = ?1
                    AND json_extract(e.payload_json, '$.unsent') IS NULL)",
                params![post_event_id],
                |row| row.get(0),
            )
        })
    }

    /// Replies claimed for a post so far, oldest first.
    pub fn group_post_replies(
        &self,
        post_event_id: &str,
    ) -> Result<Vec<CoordinationEvent>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {EVENT_COLUMNS_QUALIFIED} FROM group_replies r
                 JOIN board_events e ON e.event_id = r.reply_event_id
                 WHERE r.post_event_id = ?1 ORDER BY e.sequence"
            ))?;
            let rows = stmt.query_map(params![post_event_id], event_from_row)?;
            rows.collect()
        })
    }

    /// Group wakes due for delivery, oldest first: immediate `group` rows,
    /// `group_deferred` rows whose claim window has opened, and
    /// `group_unanswered` lead nudges whose grace period has run out.
    pub fn list_pending_group_deliveries(
        &self,
        limit: u32,
        now: &str,
    ) -> Result<Vec<PendingDirectMessage>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {EVENT_COLUMNS_QUALIFIED}, d.recipient_kind, d.recipient_id
                 FROM message_deliveries d
                 JOIN board_events e ON e.event_id = d.event_id
                 JOIN board_threads t ON t.id = e.thread_id AND t.scope = 'group'
                 WHERE d.recipient_kind IN ('group', 'group_deferred', 'group_peer', 'group_unanswered')
                   AND d.delivered_at IS NULL
                   AND d.attempts < ?2
                   AND CASE WHEN d.recipient_kind='group_unanswered' THEN EXISTS (
                       SELECT 1 FROM due_rows r WHERE r.key='unanswered:'||json_array(d.event_id,d.recipient)
                           AND r.done_at IS NULL AND r.due_at <= ?3)
                       ELSE (d.retry_at IS NULL OR d.retry_at <= ?3) END
                   AND NOT EXISTS (
                        SELECT 1 FROM agents a
                        WHERE a.id = d.recipient_id
                          AND a.status IN ('paused', 'disabled'))
                 ORDER BY e.created_at, e.sequence
                 LIMIT ?1"
            ))?;
            let rows = stmt.query_map(params![limit, MAX_GROUP_DELIVERY_ATTEMPTS, now], |row| {
                Ok(PendingDirectMessage {
                    event: event_from_row(row)?,
                    recipient_kind: row.get(13)?,
                    recipient_id: row.get(14)?,
                })
            })?;
            rows.collect()
        })
    }

    /// Mark the human's group deliveries read up to `up_to_sequence`.
    pub fn mark_group_read(
        &self,
        thread_id: &str,
        up_to_sequence: u64,
        at: &str,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE message_deliveries SET read_at = ?1
                 WHERE recipient_kind = 'human' AND recipient_id = 'human'
                   AND read_at IS NULL
                   AND event_id IN (SELECT event_id FROM board_events
                                    WHERE thread_id = ?2 AND sequence <= ?3)",
                params![at, thread_id, up_to_sequence],
            )?;
            Ok(())
        })
    }

    /// Close a group wake that never reached its agent: the post was answered
    /// first, the round was released, or the agent snoozed the group.
    pub fn mark_group_wake_skipped(
        &self,
        event_id: &str,
        recipient_kind: &str,
        recipient_id: &str,
        at: &str,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE message_deliveries
                 SET delivered_at = COALESCE(delivered_at, ?4), skipped_at = COALESCE(skipped_at, ?4)
                 WHERE event_id = ?1 AND recipient_kind = ?2 AND recipient_id = ?3
                   AND delivered_at IS NULL",
                params![event_id, recipient_kind, recipient_id, at],
            )?;
            Ok(())
        })
    }

    /// Record that `agent_id`'s model consumed the group posts `event_ids`.
    /// The first read wins; answers the `(event_id, thread_id)` pairs newly seen.
    pub fn mark_group_seen(
        &self,
        agent_id: &str,
        event_ids: &[String],
        at: &str,
    ) -> Result<Vec<(String, String)>, StoreError> {
        self.with_connection(|conn| {
            let mut seen = Vec::new();
            for event_id in event_ids {
                let changed = conn.execute(
                    "UPDATE message_deliveries SET read_at = ?3
                     WHERE event_id = ?1 AND recipient_id = ?2
                       AND read_at IS NULL AND skipped_at IS NULL
                       AND (recipient_kind IN ('group', 'group_peer', 'group_deferred')
                            OR (recipient_kind = 'group_unanswered' AND delivered_at IS NOT NULL))",
                    params![event_id, agent_id, at],
                )?;
                if changed == 0 {
                    continue;
                }
                let thread_id: String = conn.query_row(
                    "SELECT thread_id FROM board_events WHERE event_id = ?1",
                    params![event_id],
                    |row| row.get(0),
                )?;
                seen.push((event_id.clone(), thread_id));
            }
            Ok(seen)
        })
    }

    /// Per-recipient receipts for group posts, keyed by event id. Posts no one
    /// was woken for are absent.
    pub fn group_receipts(
        &self,
        event_ids: &[String],
    ) -> Result<std::collections::HashMap<String, GroupReceipts>, StoreError> {
        let mut found: std::collections::HashMap<String, GroupReceipts> =
            std::collections::HashMap::new();
        if event_ids.is_empty() {
            return Ok(found);
        }
        let rows = self.with_connection(|conn| {
            let marks = vec!["?"; event_ids.len()].join(",");
            let mut stmt = conn.prepare(&format!(
                "SELECT d.event_id, d.recipient_kind, d.recipient_id, d.queued_at,
                        d.delivered_at, d.read_at, d.skipped_at, e.actor_kind,
                        (SELECT reply.created_at FROM group_replies claim
                          JOIN board_events reply ON reply.event_id = claim.reply_event_id
                          WHERE claim.post_event_id = d.event_id
                            AND claim.agent_id = d.recipient_id
                            AND json_extract(reply.payload_json, '$.unsent') IS NULL)
                 FROM message_deliveries d
                 JOIN board_events e ON e.event_id = d.event_id
                 WHERE d.event_id IN ({marks})
                   AND d.recipient_kind IN ('group', 'group_peer', 'group_deferred',
                                            'group_unanswered', 'human')
                 ORDER BY d.event_id, d.recipient_id"
            ))?;
            let rows = stmt.query_map(rusqlite::params_from_iter(event_ids.iter()), |row| {
                Ok(ReceiptRow {
                    event_id: row.get(0)?,
                    kind: row.get(1)?,
                    agent_id: row.get(2)?,
                    queued_at: row.get(3)?,
                    delivered_at: row.get(4)?,
                    read_at: row.get(5)?,
                    skipped: row.get::<_, Option<String>>(6)?.is_some(),
                    author_kind: row.get(7)?,
                    replied_at: row.get(8)?,
                })
            })?;
            rows.collect::<Result<Vec<_>, _>>()
        })?;
        for row in rows {
            let receipts = found.entry(row.event_id.clone()).or_default();
            if row.kind == "human" {
                if row.author_kind != "human" {
                    receipts.human = Some(HumanReceipt {
                        delivered_at: row.delivered_at,
                        read_at: row.read_at,
                    });
                }
                continue;
            }
            if row.kind == "group_unanswered" && (row.delivered_at.is_none() || row.skipped) {
                continue;
            }
            let at = match receipts
                .agents
                .iter()
                .position(|r| r.agent_id == row.agent_id)
            {
                Some(at) => at,
                None => {
                    receipts.agents.push(GroupReceipt {
                        agent_id: row.agent_id.clone(),
                        state: GroupReceiptState::Skipped,
                        queued_at: row.queued_at.clone(),
                        delivered_at: None,
                        seen_at: None,
                        replied_at: row.replied_at.clone(),
                        pending: false,
                    });
                    receipts.agents.len() - 1
                }
            };
            let receipt = &mut receipts.agents[at];
            receipt.queued_at = receipt.queued_at.clone().min(row.queued_at);
            if !row.skipped {
                receipt.delivered_at =
                    earliest(receipt.delivered_at.take(), row.delivered_at.clone());
                receipt.pending |= row.delivered_at.is_none();
            }
            receipt.seen_at = earliest(receipt.seen_at.take(), row.read_at);
        }
        for receipts in found.values_mut() {
            for receipt in &mut receipts.agents {
                receipt.state = if receipt.replied_at.is_some() {
                    GroupReceiptState::Replied
                } else if receipt.seen_at.is_some() {
                    GroupReceiptState::Seen
                } else if receipt.delivered_at.is_some() {
                    GroupReceiptState::Delivered
                } else if receipt.pending {
                    GroupReceiptState::Queued
                } else {
                    GroupReceiptState::Skipped
                };
            }
        }
        found.retain(|_, r| !r.agents.is_empty() || r.human.is_some());
        Ok(found)
    }
}

fn earliest(a: Option<String>, b: Option<String>) -> Option<String> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

struct ReceiptRow {
    event_id: String,
    kind: String,
    agent_id: String,
    queued_at: String,
    delivered_at: Option<String>,
    read_at: Option<String>,
    skipped: bool,
    author_kind: String,
    replied_at: Option<String>,
}

/// Where a group post stands for one agent it was meant to reach.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GroupReceiptState {
    /// Scheduled; not handed to the agent yet.
    Queued,
    /// In the agent's inbox; its model has not read it.
    Delivered,
    /// The agent's model consumed the post.
    Seen,
    /// The agent posted in the group after this post.
    Replied,
    /// The wake closed without reaching the agent: answered first or snoozed.
    Skipped,
}

/// One agent's receipt for a group post.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct GroupReceipt {
    pub agent_id: String,
    pub state: GroupReceiptState,
    pub queued_at: String,
    pub delivered_at: Option<String>,
    pub seen_at: Option<String>,
    pub replied_at: Option<String>,
    #[serde(skip)]
    pending: bool,
}

/// The human's read state for a post an agent wrote.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct HumanReceipt {
    pub delivered_at: Option<String>,
    pub read_at: Option<String>,
}

/// Every receipt for one group post.
#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct GroupReceipts {
    pub agents: Vec<GroupReceipt>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub human: Option<HumanReceipt>,
}

/// How long a round's lead has to engage before the round fails over.
pub const GROUP_ROUND_ACK_SECONDS: i64 = 90;

/// One turn of a group conversation: the human's post (or burst of posts) and
/// the agent leading the answer. Failover moves only this row's lead; the
/// group's configured lead in `group_meta` never changes.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct GroupRound {
    pub round_id: String,
    pub thread_id: String,
    pub lead_agent: String,
    pub opened_at: String,
    pub latest_event_id: String,
    pub lead_acked_at: Option<String>,
    pub lead_decision: Option<String>,
    pub failover_count: i64,
    pub status: String,
    /// Who handed this round to its lead with `event.release assign=`; a
    /// stalled assigned round fails back to them first.
    pub assigned_by: Option<String>,
}

const ROUND_COLUMNS: &str = "round_id, thread_id, lead_agent, opened_at, latest_event_id, lead_acked_at, lead_decision, failover_count, status, assigned_by";

fn round_from_row(row: &rusqlite::Row<'_>) -> Result<GroupRound, rusqlite::Error> {
    Ok(GroupRound {
        round_id: row.get(0)?,
        thread_id: row.get(1)?,
        lead_agent: row.get(2)?,
        opened_at: row.get(3)?,
        latest_event_id: row.get(4)?,
        lead_acked_at: row.get(5)?,
        lead_decision: row.get(6)?,
        failover_count: row.get(7)?,
        status: row.get(8)?,
        assigned_by: row.get(9)?,
    })
}

fn open_round(
    conn: &rusqlite::Connection,
    thread_id: &str,
) -> Result<Option<GroupRound>, rusqlite::Error> {
    conn.query_row(
        &format!(
            "SELECT {ROUND_COLUMNS} FROM group_rounds
             WHERE thread_id = ?1 AND status = 'open'
             ORDER BY opened_at DESC LIMIT 1"
        ),
        params![thread_id],
        round_from_row,
    )
    .optional()
}

fn ts(at: &str) -> Result<String, StoreError> {
    super::desk_inbox::normalize_ts(at)
}

fn open_group_round_tx(
    tx: &rusqlite::Transaction<'_>,
    thread_id: &str,
    lead_agent: &str,
    assigned_by: Option<&str>,
    event_id: &str,
    now: &str,
) -> rusqlite::Result<GroupRound> {
    if let Some(round) = open_round(tx, thread_id)? {
        let answered: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM group_replies r JOIN board_events e
                       ON e.event_id = r.reply_event_id WHERE r.post_event_id = ?1
                       AND json_extract(e.payload_json, '$.unsent') IS NULL)",
            params![round.latest_event_id],
            |row| row.get(0),
        )?;
        // A new post can change owners by scope, explicit address or an
        // expired assignment. Extend only a burst still assigned the same way.
        // Routing a new ask never marks the older ask answered.
        if round.lead_acked_at.is_none()
            && !answered
            && round.lead_agent == lead_agent
            && round.assigned_by.as_deref() == assigned_by
        {
            tx.execute(
                "UPDATE group_rounds SET latest_event_id = ?2 WHERE round_id = ?1",
                params![round.round_id, event_id],
            )?;
            return Ok(GroupRound {
                latest_event_id: event_id.to_string(),
                ..round
            });
        }
        tx.execute(
            "UPDATE group_rounds SET status = 'closed' WHERE round_id = ?1",
            params![round.round_id],
        )?;
    }
    let raw = uuid::Uuid::new_v4().simple().to_string();
    let round = GroupRound {
        round_id: format!("round-{}", &raw[..12]),
        thread_id: thread_id.to_string(),
        lead_agent: lead_agent.to_string(),
        opened_at: now.to_string(),
        latest_event_id: event_id.to_string(),
        lead_acked_at: None,
        lead_decision: None,
        failover_count: 0,
        status: "open".into(),
        assigned_by: assigned_by.map(str::to_string),
    };
    tx.execute(
        "INSERT INTO group_rounds
                 (round_id, thread_id, lead_agent, opened_at, latest_event_id, status, assigned_by)
                 VALUES (?1, ?2, ?3, ?4, ?5, 'open', ?6)",
        params![
            round.round_id,
            round.thread_id,
            round.lead_agent,
            round.opened_at,
            round.latest_event_id,
            round.assigned_by
        ],
    )?;
    Ok(round)
}

impl Store {
    /// The thread's open round, if any.
    pub fn open_group_round(&self, thread_id: &str) -> Result<Option<GroupRound>, StoreError> {
        self.with_connection(|conn| open_round(conn, thread_id))
    }

    /// Fold a human post into the thread's open round while nobody has
    /// engaged with it yet (a burst is one round); otherwise close that round
    /// and open a new one led by `lead_agent`.
    pub fn open_or_coalesce_group_round(
        &self,
        thread_id: &str,
        lead_agent: &str,
        event_id: &str,
        now: &str,
    ) -> Result<GroupRound, StoreError> {
        self.open_or_coalesce_group_round_by(thread_id, lead_agent, None, event_id, now)
    }

    /// [`Self::open_or_coalesce_group_round`] for a round that carries an
    /// assignment forward: a follow-up routed to an assignee keeps who
    /// assigned it, so a stall still fails back to them.
    pub fn open_or_coalesce_group_round_by(
        &self,
        thread_id: &str,
        lead_agent: &str,
        assigned_by: Option<&str>,
        event_id: &str,
        now: &str,
    ) -> Result<GroupRound, StoreError> {
        let now = ts(now)?;
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let round =
                open_group_round_tx(&tx, thread_id, lead_agent, assigned_by, event_id, &now)?;
            tx.commit()?;
            Ok(round)
        })
    }

    /// The round lead engaged (posted or reacted): its failover clock stops.
    pub fn ack_group_round(
        &self,
        thread_id: &str,
        agent_id: &str,
        target: &str,
        now: &str,
    ) -> Result<bool, StoreError> {
        let now = ts(now)?;
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE group_rounds SET lead_acked_at = ?3
                 WHERE thread_id = ?1 AND lead_agent = ?2 AND status = 'open'
                   AND latest_event_id = ?4 AND lead_acked_at IS NULL",
                params![thread_id, agent_id, now, target],
            )
            .map(|n| n > 0)
        })
    }

    /// Any agent's post answers the open round: the failover clock stops and
    /// other desks' not-yet-seen handover orders for this thread are settled.
    pub fn answer_group_round(
        &self,
        thread_id: &str,
        agent_id: &str,
        now: &str,
    ) -> Result<(), StoreError> {
        let now = ts(now)?;
        self.with_connection(|conn| answer_group_round_on(conn, thread_id, agent_id, &now))
    }

    /// Whether the agent's desk has been shown this thread's posts since
    /// `since`: a lead mid-turn on the round is not passed over, even while a
    /// later post coalesced into its row waits to be presented again.
    pub fn desk_picked_up_group(
        &self,
        agent_id: &str,
        thread_id: &str,
        since: &str,
    ) -> Result<bool, StoreError> {
        let since = ts(since)?;
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM desk_inbox
                 WHERE agent_id = ?1 AND thread_id = ?2 AND kind IN ('group', 'round')
                   AND (presented_at >= ?3 OR delivered_at >= ?3))",
                params![agent_id, thread_id, since],
                |row| row.get(0),
            )
        })
    }

    /// Close the thread's open round on its lead's word, recording the
    /// decision. Fenced: only the current round lead releases. The round's
    /// pending owed-reply nudges are dropped, since the lead has settled it.
    pub fn release_group_round(
        &self,
        thread_id: &str,
        by_agent: &str,
        decision: Option<&str>,
        now: &str,
    ) -> Result<Option<GroupRound>, StoreError> {
        let now = ts(now)?;
        self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let Some(round) = open_round(&tx, thread_id)? else {
                return Ok(None);
            };
            let changed = tx.execute(
                "UPDATE group_rounds
                 SET status = 'released', lead_acked_at = COALESCE(lead_acked_at, ?3),
                     lead_decision = ?4
                 WHERE round_id = ?1 AND lead_agent = ?2 AND status = 'open'",
                params![round.round_id, by_agent, now, decision],
            )?;
            if changed == 0 {
                return Ok(None);
            }
            tx.execute(
                "UPDATE message_deliveries SET delivered_at = ?2, skipped_at = ?2
                 WHERE recipient_kind = 'group_unanswered' AND delivered_at IS NULL
                   AND event_id IN (SELECT event_id FROM board_events WHERE thread_id = ?1)",
                params![thread_id, now],
            )?;
            let released = tx.query_row(
                &format!("SELECT {ROUND_COLUMNS} FROM group_rounds WHERE round_id = ?1"),
                params![round.round_id],
                round_from_row,
            )?;
            tx.commit()?;
            Ok(Some(released))
        })
    }

    /// The round lead hands its open round to another agent member, fenced on
    /// `by_agent` still leading it. The assignee gets the round's owed answer
    /// (an asked desk event with `awaits_reply`, the owed-reply nudge, a fresh
    /// failover clock); the assigner's open events for the thread settle as
    /// `assigned` and it keeps one quiet note. None when `by_agent` does not
    /// lead the open round. Availability (limits, snoozes) is the caller's check.
    pub fn assign_group_round(
        &self,
        thread_id: &str,
        by_agent: &str,
        to_agent: &str,
        note: Option<&str>,
        now: &str,
    ) -> Result<Option<GroupRound>, StoreError> {
        if by_agent == to_agent {
            return Err(StoreError::InvalidInput(
                "you already lead this round".into(),
            ));
        }
        let now = ts(now)?;
        let nudge_at = chrono::DateTime::parse_from_rfc3339(&now)
            .map(|at| (at + chrono::Duration::seconds(GROUP_UNANSWERED_SECONDS)).to_rfc3339())
            .unwrap_or_else(|_| now.clone());
        let assigned = group_store_result(self.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let member: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM board_participants
                 WHERE thread_id = ?1 AND actor_kind = 'agent' AND actor_id = ?2)",
                params![thread_id, to_agent],
                |row| row.get(0),
            )?;
            if !member {
                return Err(invalid_input(format!("`{to_agent}` is not an agent in this group")));
            }
            let Some(round) = open_round(&tx, thread_id)? else {
                return Ok(None);
            };
            let changed = tx.execute(
                "UPDATE group_rounds
                 SET lead_agent = ?3, assigned_by = ?2, opened_at = ?4, lead_acked_at = NULL
                 WHERE round_id = ?1 AND lead_agent = ?2 AND status = 'open'",
                params![round.round_id, by_agent, to_agent, now],
            )?;
            if changed == 0 {
                return Ok(None);
            }
            const THREAD_POSTS: &str = "event_id IN (SELECT event_id FROM board_events WHERE thread_id = ?1)";
            tx.execute(
                &format!(
                    "INSERT OR IGNORE INTO message_deliveries
                     (event_id, recipient_kind, recipient_id, recipient, queued_at, retry_at)
                     SELECT event_id, 'group_unanswered', ?3, ?4, queued_at, ?5
                     FROM message_deliveries
                     WHERE recipient_kind = 'group_unanswered' AND recipient_id = ?2
                       AND delivered_at IS NULL AND {THREAD_POSTS}"
                ),
                params![
                    thread_id,
                    by_agent,
                    to_agent,
                    actor_ref("group_unanswered", to_agent),
                    nudge_at
                ],
            )?;
            tx.execute(
                &format!(
                    "UPDATE message_deliveries SET delivered_at = ?4, skipped_at = ?4
                     WHERE delivered_at IS NULL AND {THREAD_POSTS}
                       AND ((recipient_id = ?2 AND recipient_kind IN ('group', 'group_unanswered'))
                         OR (recipient_id = ?3 AND recipient_kind IN ('group', 'group_deferred', 'group_peer')))"
                ),
                params![thread_id, by_agent, to_agent, now],
            )?;
            tx.execute(
                "UPDATE desk_inbox SET resolved_at = ?3, resolution = 'assigned', updated_at = ?3
                 WHERE agent_id = ?2 AND thread_id = ?1 AND kind IN ('group', 'round')
                   AND resolved_at IS NULL",
                params![thread_id, by_agent, now],
            )?;
            let assigned = tx.query_row(
                &format!("SELECT {ROUND_COLUMNS} FROM group_rounds WHERE round_id = ?1"),
                params![round.round_id],
                round_from_row,
            )?;
            tx.commit()?;
            Ok(Some(assigned))
        }))?;
        let Some(round) = assigned else {
            return Ok(None);
        };
        let title = self
            .get_group(thread_id)?
            .map(|g| g.title.chars().take(40).collect::<String>())
            .unwrap_or_default();
        let post = self.event_by_id(&round.latest_event_id)?;
        let body = post
            .as_ref()
            .and_then(|p| {
                p.payload
                    .get("body")
                    .and_then(|b| b.as_str())
                    .map(str::to_owned)
            })
            .unwrap_or_default();
        let from = post
            .as_ref()
            .map(|p| {
                if p.actor_kind == "human" {
                    "human".to_string()
                } else {
                    p.actor_id.clone()
                }
            })
            .unwrap_or_else(|| "human".into());
        let mut payload = serde_json::json!({
            "event_id": round.latest_event_id,
            "group_id": thread_id,
            "round_id": round.round_id,
            "assigned_by": by_agent,
            "is_lead": true,
        });
        if post.as_ref().is_some_and(|p| p.actor_kind == "human") {
            payload["awaits_reply"] = serde_json::json!(true);
            payload["origin_message_id"] = serde_json::json!(round.latest_event_id);
            payload["open_thread_eligible"] = serde_json::json!(true);
        }
        self.enqueue_desk_event(
            &super::desk_inbox::NewDeskEvent {
                agent_id: to_agent.to_string(),
                kind: "group".into(),
                thread_id: Some(thread_id.to_string()),
                reply_thread: Some(thread_id.to_string()),
                source_ref: Some(round.latest_event_id.clone()),
                priority: 30,
                is_mention: true,
                summary: format!(
                    "[{title}] {from} [msg:{}] (assigned to you by {by_agent}{}; you lead this round and post first): {body}",
                    round.latest_event_id,
                    note.map(|n| format!(": {n}")).unwrap_or_default()
                ),
                payload: Some(payload),
                deadline_at: None,
                wake: true,
            },
            &now,
        )?;
        Ok(Some(round))
    }

    /// Hand one round to `next_lead`, only while `expected_lead` still holds
    /// it unacknowledged. The group's configured lead is left alone.
    pub fn failover_group_round(
        &self,
        round_id: &str,
        expected_lead: &str,
        next_lead: &str,
        now: &str,
    ) -> Result<bool, StoreError> {
        let now = ts(now)?;
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE group_rounds
                 SET lead_agent = ?3, opened_at = ?4, failover_count = failover_count + 1,
                     assigned_by = CASE WHEN assigned_by = ?3 THEN NULL ELSE assigned_by END
                 WHERE round_id = ?1 AND lead_agent = ?2 AND status = 'open'
                   AND lead_acked_at IS NULL",
                params![round_id, expected_lead, next_lead, now],
            )
            .map(|n| n > 0)
        })
    }

    /// Park a round nobody can take, so its one notice is posted once.
    pub fn stall_group_round(
        &self,
        round_id: &str,
        expected_lead: &str,
    ) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE group_rounds SET status = 'stalled'
                 WHERE round_id = ?1 AND lead_agent = ?2 AND status = 'open'
                   AND lead_acked_at IS NULL",
                params![round_id, expected_lead],
            )
            .map(|n| n > 0)
        })
    }

    /// Open rounds whose lead has not engaged yet, oldest first.
    pub fn list_unacked_group_rounds(&self) -> Result<Vec<GroupRound>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {ROUND_COLUMNS} FROM group_rounds
                 WHERE status = 'open' AND lead_acked_at IS NULL ORDER BY opened_at"
            ))?;
            let rows = stmt.query_map([], round_from_row)?;
            rows.collect()
        })
    }

    /// Only an exact answer discharges an ask. Whether to wake someone about it
    /// is [`Self::group_post_engaged`].
    pub fn group_post_answered(&self, event: &CoordinationEvent) -> Result<bool, StoreError> {
        self.group_has_replies(&event.event_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::types::{Agent, AgentKind, AgentStatus};

    #[test]
    fn human_mentions_by_field_or_text() {
        let none: Vec<String> = Vec::new();
        assert!(mentions_human("", &["human".into()]));
        assert!(mentions_human("", &["@Human".into()]));
        assert!(mentions_human("@human which one?", &none));
        assert!(mentions_human("Need you, @human.", &none));
        assert!(!mentions_human("", &["@boss".into()]));
        assert!(!mentions_human("@boss which one?", &none));
        assert!(!mentions_human("@humans assemble", &none));
        assert!(!mentions_human("mail me@human.com", &none));
        assert!(!mentions_human("the humanist view", &none));
    }

    #[test]
    fn a_post_loses_only_a_human_it_opens_with() {
        for (wrote, saved) in [
            ("human, one decision first", "One decision first"),
            ("@human which one?", "Which one?"),
            ("Human, `main` moved", "`main` moved"),
            ("@human: src/a.rs moved", "src/a.rs moved"),
            ("human review is due", "human review is due"),
            ("human: a label", "human: a label"),
            ("@humans assemble", "@humans assemble"),
            ("Needs human, not agent", "Needs human, not agent"),
            ("@human", "@human"),
        ] {
            assert_eq!(without_human_opener(wrote), saved);
        }
    }

    fn worker(id: &str) -> Agent {
        Agent {
            id: id.into(),
            display_name: id.into(),
            handle: id.into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        }
    }

    const T0: &str = "2026-01-01T00:00:00+00:00";
    const T1: &str = "2026-01-01T00:00:01+00:00";
    const T2: &str = "2026-01-01T00:00:20+00:00";

    fn three_agent_group() -> (Store, String) {
        let db = Store::open_in_memory().unwrap();
        for id in ["a", "b", "c"] {
            db.create_agent(&worker(id)).unwrap();
        }
        let group = db
            .create_group(
                "build",
                ("human", "human"),
                &["a".into(), "b".into(), "c".into()],
                None,
                T0,
            )
            .unwrap();
        (db, group.id)
    }

    fn pending(db: &Store, now: &str) -> Vec<PendingDirectMessage> {
        db.list_pending_group_deliveries(50, now).unwrap()
    }

    fn kinds(pending: &[PendingDirectMessage]) -> Vec<(String, String)> {
        pending
            .iter()
            .map(|p| (p.recipient_kind.clone(), p.recipient_id.clone()))
            .collect()
    }

    #[test]
    fn create_group_lists_members_lead_and_creator() {
        let (db, id) = three_agent_group();
        let group = db.get_group(&id).unwrap().unwrap();
        assert_eq!(group.title, "build");
        assert_eq!(group.lead, None);
        assert_eq!(group.members.len(), 4);
        assert!(
            group
                .members
                .iter()
                .any(|m| m.kind == "human" && m.id == "human")
        );
        assert!(db.is_group_member(&id, "agent", "a").unwrap());
        assert_eq!(db.list_groups(false).unwrap().len(), 1);
        assert!(db.get_group("direct:x").unwrap().is_none());
    }

    #[test]
    fn a_group_reaction_lands_on_the_thread_and_wakes_nobody() {
        let (db, id) = three_agent_group();
        let post = db
            .post_group_message(&id, ("agent", "a"), "shipped", &[], None, "k1", T0)
            .unwrap();
        let before = db.list_pending_group_deliveries(50, T2).unwrap().len();
        let reaction = db
            .post_group_reaction(
                &id,
                ("human", "human"),
                &post.event_id,
                "thumbs_up",
                "r1",
                T2,
            )
            .unwrap();
        assert_eq!(reaction.payload["reaction"], "thumbs_up");
        assert_eq!(reaction.payload["reply_to"], post.event_id);
        assert_eq!(reaction.payload["body"], "");
        assert_eq!(
            db.list_pending_group_deliveries(50, T2).unwrap().len(),
            before,
            "a reaction schedules no group wake"
        );
        let last = db.list_groups(false).unwrap()[0]
            .last_message
            .clone()
            .unwrap();
        assert_eq!(last.body, "shipped", "the preview skips reactions");
        let events = db.events_for_thread(&id, 0, 10).unwrap();
        assert_eq!(events.len(), 2, "the reaction is an event on the thread");

        let on_reaction =
            db.post_group_reaction(&id, ("agent", "b"), &reaction.event_id, "check", "r2", T2);
        assert!(
            on_reaction.is_err(),
            "reactions target posts, not other reactions"
        );
        let outsider =
            db.post_group_reaction(&id, ("agent", "ghost"), &post.event_id, "check", "r3", T2);
        assert!(outsider.is_err(), "only members react");
        let removed = db
            .post_group_reaction_ex(
                &id,
                ("human", "human"),
                &post.event_id,
                "thumbs_up",
                true,
                "r4",
                T2,
            )
            .unwrap();
        assert_eq!(removed.payload["removed"], true);
        assert!(reaction.payload.get("removed").is_none());
        assert_eq!(
            db.list_pending_group_deliveries(50, T2).unwrap().len(),
            before,
            "a removal wakes nobody either"
        );
    }

    #[test]
    fn list_groups_carries_the_newest_post() {
        let (db, id) = three_agent_group();
        assert!(db.list_groups(false).unwrap()[0].last_message.is_none());
        db.post_group_message(&id, ("human", "human"), "first", &[], None, "k1", T0)
            .unwrap();
        db.post_group_message(&id, ("agent", "a"), "second", &[], None, "k2", T2)
            .unwrap();
        let last = db.list_groups(false).unwrap()[0]
            .last_message
            .clone()
            .unwrap();
        assert_eq!((last.from_id.as_str(), last.body.as_str()), ("a", "second"));
    }

    #[test]
    fn delete_group_removes_posts_and_pending_wakes() {
        let (db, id) = three_agent_group();
        db.post_group_message(&id, ("human", "human"), "hi", &[], None, "k1", T0)
            .unwrap();
        assert!(!pending(&db, T2).is_empty());
        assert!(db.delete_group(&id).unwrap());
        assert!(db.get_group(&id).unwrap().is_none());
        assert!(pending(&db, T2).is_empty());
        assert!(!db.delete_group(&id).unwrap());
    }

    #[test]
    fn a_mention_wakes_only_the_mentioned_agent_immediately() {
        let (db, id) = three_agent_group();
        db.post_group_message(
            &id,
            ("human", "human"),
            "@b status?",
            &["b".into()],
            None,
            "k1",
            T0,
        )
        .unwrap();
        let now = pending(&db, T0);
        assert_eq!(kinds(&now), vec![("group".to_string(), "b".to_string())]);
        let later = pending(&db, T2);
        let mut all: Vec<_> = kinds(&later);
        all.sort();
        assert_eq!(
            all,
            vec![
                ("group".into(), "b".into()),
                ("group_deferred".into(), "a".into()),
                ("group_deferred".into(), "c".into()),
            ]
        );
    }

    #[test]
    fn the_round_lead_follows_whom_the_human_addressed() {
        let (db, id) = three_agent_group();
        assert_eq!(db.group_round_lead(&id).unwrap().as_deref(), Some("a"));
        db.post_group_message(
            &id,
            ("human", "human"),
            "@b hi",
            &["b".into()],
            None,
            "k1",
            T0,
        )
        .unwrap();
        assert_eq!(db.group_round_lead(&id).unwrap().as_deref(), Some("b"));
        db.set_group_lead(&id, "c").unwrap();
        assert_eq!(db.group_round_lead(&id).unwrap().as_deref(), Some("c"));
    }

    #[test]
    fn no_mention_wakes_the_lead_and_defers_the_rest() {
        let (db, id) = three_agent_group();
        db.post_group_message(&id, ("human", "human"), "hello", &[], None, "k1", T0)
            .unwrap();
        // No human has addressed anyone yet: the first agent participant leads.
        assert_eq!(
            kinds(&pending(&db, T0)),
            vec![("group".to_string(), "a".to_string())]
        );
        // The human addresses b; the next unmentioned post goes to b.
        db.post_group_message(
            &id,
            ("human", "human"),
            "@b hi",
            &["b".into()],
            None,
            "k2",
            T1,
        )
        .unwrap();
        let p3 = db
            .post_group_message(&id, ("human", "human"), "and?", &[], None, "k3", T1)
            .unwrap();
        let immediate: Vec<_> = pending(&db, T1)
            .into_iter()
            .filter(|p| p.recipient_kind == "group" && p.event.event_id == p3.event_id)
            .map(|p| p.recipient_id)
            .collect();
        assert_eq!(immediate, vec!["b".to_string()]);
    }

    #[test]
    fn an_unanswered_human_post_nudges_the_lead_after_the_grace_period() {
        let (db, id) = three_agent_group();
        let post = db
            .post_group_message(&id, ("human", "human"), "anyone?", &[], None, "k1", T0)
            .unwrap();
        let later = (chrono::DateTime::parse_from_rfc3339(T0).unwrap()
            + chrono::Duration::seconds(GROUP_UNANSWERED_SECONDS + 1))
        .to_rfc3339();
        let nudges = |at: &str| {
            pending(&db, at)
                .into_iter()
                .filter(|p| p.recipient_kind == "group_unanswered")
                .map(|p| (p.event.event_id.clone(), p.recipient_id))
                .collect::<Vec<_>>()
        };
        assert!(
            nudges(T1).is_empty(),
            "nudge must wait out the grace period"
        );
        assert_eq!(
            nudges(&later),
            vec![(post.event_id.clone(), "a".to_string())]
        );
        // An agent's own post never queues a nudge: agents must not wake each other forever.
        db.post_group_message(&id, ("agent", "b"), "fyi", &[], None, "k2", T0)
            .unwrap();
        assert_eq!(nudges(&later).len(), 1);
    }

    #[test]
    fn an_everyone_mention_wakes_every_agent_member() {
        let (db, id) = three_agent_group();
        db.post_group_message(
            &id,
            ("human", "human"),
            "@everyone ship it",
            &["everyone".into()],
            None,
            "k1",
            T0,
        )
        .unwrap();
        let mut immediate: Vec<_> = pending(&db, T0)
            .into_iter()
            .filter(|p| p.recipient_kind == "group")
            .map(|p| p.recipient_id)
            .collect();
        immediate.sort();
        assert_eq!(
            immediate,
            vec!["a".to_string(), "b".to_string(), "c".to_string()]
        );
        // Unknown ids are ignored, not an error.
        db.post_group_message(
            &id,
            ("human", "human"),
            "@ghost hi",
            &["ghost".into(), "b".into()],
            None,
            "k2",
            T1,
        )
        .unwrap();
    }

    #[test]
    fn an_agents_first_post_in_a_round_reaches_peers_then_only_named() {
        let (db, id) = three_agent_group();
        db.set_group_lead(&id, "b").unwrap();
        db.post_group_message(&id, ("agent", "a"), "taking this", &[], None, "k1", T0)
            .unwrap();
        assert_eq!(
            kinds(&pending(&db, T0)),
            vec![
                ("group_peer".into(), "b".into()),
                ("group_peer".into(), "c".into())
            ]
        );
        for p in pending(&db, T0) {
            db.mark_direct_delivered(&p.event.event_id, &p.recipient_kind, &p.recipient_id, T0)
                .unwrap();
        }
        db.post_group_message(
            &id,
            ("agent", "a"),
            "@c over to you",
            &["c".into()],
            None,
            "k2",
            T1,
        )
        .unwrap();
        assert_eq!(kinds(&pending(&db, T2)), vec![("group".into(), "c".into())]);
        db.post_group_message(
            &id,
            ("agent", "b"),
            "@b note to self",
            &["b".into()],
            None,
            "k3",
            T2,
        )
        .unwrap();
        let after = kinds(&pending(&db, T2));
        assert!(
            !after.iter().any(|(_, a)| a == "b"),
            "an agent never wakes itself: {after:?}"
        );
        assert!(
            after.contains(&("group_peer".into(), "a".into())),
            "{after:?}"
        );
    }

    #[test]
    fn receipts_follow_each_agent_from_queued_to_replied() {
        let (db, id) = three_agent_group();
        let post = db
            .post_group_message(&id, ("human", "human"), "status?", &[], None, "k1", T0)
            .unwrap();
        let state = |db: &Store, event: &str| -> Vec<(String, GroupReceiptState)> {
            let found = db.group_receipts(&[event.to_string()]).unwrap();
            found[event]
                .agents
                .iter()
                .map(|r| (r.agent_id.clone(), r.state))
                .collect()
        };
        use GroupReceiptState::*;
        assert_eq!(
            state(&db, &post.event_id),
            vec![
                ("a".into(), Queued),
                ("b".into(), Queued),
                ("c".into(), Queued)
            ]
        );
        let receipts = db.group_receipts(&[post.event_id.clone()]).unwrap();
        assert!(receipts[&post.event_id].human.is_none());

        db.mark_direct_delivered(&post.event_id, "group", "a", T1)
            .unwrap();
        let seen = db
            .mark_group_seen("a", &[post.event_id.clone()], T1)
            .unwrap();
        assert_eq!(seen, vec![(post.event_id.clone(), id.clone())]);
        assert!(
            db.mark_group_seen("a", &[post.event_id.clone()], T2)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            state(&db, &post.event_id),
            vec![
                ("a".into(), Seen),
                ("b".into(), Queued),
                ("c".into(), Queued)
            ]
        );

        let reply = db
            .post_group_message(
                &id,
                ("agent", "a"),
                "green",
                &[],
                Some(&post.event_id),
                "k2",
                T2,
            )
            .unwrap();
        db.mark_group_wake_skipped(&post.event_id, "group_deferred", "b", T2)
            .unwrap();
        db.mark_direct_delivered(&post.event_id, "group_deferred", "c", T2)
            .unwrap();
        let receipts = db.group_receipts(&[post.event_id.clone()]).unwrap();
        let a = &receipts[&post.event_id].agents[0];
        assert_eq!(
            (a.state, a.seen_at.as_deref(), a.replied_at.as_deref()),
            (Replied, Some(T1), Some(T2))
        );
        assert_eq!(
            state(&db, &post.event_id),
            vec![
                ("a".into(), Replied),
                ("b".into(), Skipped),
                ("c".into(), Delivered)
            ]
        );

        let human = |db: &Store| {
            db.group_receipts(&[reply.event_id.clone()]).unwrap()[&reply.event_id]
                .human
                .clone()
                .unwrap()
        };
        assert_eq!(human(&db).read_at, None);
        db.mark_group_read(&id, reply.sequence, T2).unwrap();
        assert_eq!(human(&db).read_at.as_deref(), Some(T2));
    }

    #[test]
    fn a_reply_claims_the_post_and_a_second_reply_is_refused() {
        let (db, id) = three_agent_group();
        let post = db
            .post_group_message(
                &id,
                ("human", "human"),
                "status?",
                &["a".into()],
                None,
                "k1",
                T0,
            )
            .unwrap();
        let reply = db
            .post_group_message(
                &id,
                ("agent", "a"),
                "done",
                &[],
                Some(&post.event_id),
                "k2",
                T1,
            )
            .unwrap();
        assert_eq!(reply.payload["in_reply_to"], post.event_id);
        assert!(db.group_has_replies(&post.event_id).unwrap());
        let second = db.post_group_message(
            &id,
            ("agent", "a"),
            "again",
            &[],
            Some(&post.event_id),
            "k3",
            T1,
        );
        let Err(StoreError::Refused(refusal)) = second else {
            panic!("one reply per agent per post: {second:?}");
        };
        assert_eq!(refusal.code, "group_reply_exists");
        assert_eq!(
            refusal.details.as_ref().unwrap()["reply_event_id"],
            reply.event_id
        );
        let posts = || {
            db.with_connection(|c| {
                c.query_row(
                    "SELECT COUNT(*) FROM board_events WHERE thread_id=?1 AND actor_id='a'",
                    params![id],
                    |r| r.get::<_, i64>(0),
                )
            })
            .unwrap()
        };
        assert_eq!(posts(), 1, "the refused answer is not posted");
        db.unsend_message(&reply.event_id, Some(&id), ("agent", "a"), T1)
            .unwrap();
        db.post_group_message(
            &id,
            ("agent", "a"),
            "corrected",
            &[],
            Some(&post.event_id),
            "k5",
            T1,
        )
        .unwrap();
        // A different agent may still reply to the same post.
        db.post_group_message(
            &id,
            ("agent", "b"),
            "same",
            &[],
            Some(&post.event_id),
            "k4",
            T1,
        )
        .unwrap();
    }

    #[test]
    fn replies_must_name_a_post_in_the_same_group() {
        let (db, id) = three_agent_group();
        let other = db
            .create_group("Other", ("human", "human"), &["b".into()], None, T0)
            .unwrap();
        let elsewhere = db
            .post_group_message(&other.id, ("human", "human"), "secret", &[], None, "o1", T0)
            .unwrap()
            .event_id;
        let refusal = |target: &str| {
            let err = db
                .post_group_message(&id, ("agent", "a"), "hi", &[], Some(target), "k1", T0)
                .unwrap_err();
            let StoreError::Refused(refusal) = err else {
                panic!("{err}");
            };
            assert_eq!(refusal.code, "group_reply_target_invalid");
            serde_json::to_string(&refusal)
                .unwrap()
                .replace(target, "ID")
        };
        assert_eq!(
            refusal("nope"),
            refusal(&elsewhere),
            "a post in another group looks the same as a missing one"
        );
        let err = db
            .post_group_message(&id, ("agent", "ghost"), "hi", &[], None, "k2", T0)
            .unwrap_err();
        assert!(matches!(err, StoreError::InvalidInput(_)), "{err}");
    }

    /// The spec's scripted scenario with a fake deliverer: pending rows are
    /// the wake list; delivery marks them done, and a deferred wake is
    /// skipped once the post has a reply.
    #[test]
    fn naming_a_member_in_the_body_counts_as_a_mention() {
        let m = vec![
            (
                "x-scout".to_string(),
                "X Scout".to_string(),
                "x_scout".to_string(),
            ),
            (
                "snippet".to_string(),
                "Snippet".to_string(),
                "snippet".to_string(),
            ),
        ];
        assert_eq!(
            named_in_body("`x-scout` can take triage", &m),
            vec!["x-scout"]
        );
        assert_eq!(named_in_body("Ask X Scout.", &m), vec!["x-scout"]);
        assert_eq!(named_in_body("@x_scout over to you", &m), vec!["x-scout"]);
        assert!(named_in_body("see ~/code/snippet-service and snippet.db", &m).is_empty());
        assert!(named_in_body("the x-scouting job", &m).is_empty());
    }

    #[test]
    fn scripted_three_agent_turn_taking() {
        let (db, id) = three_agent_group();
        let mut delivered: Vec<(String, String, String)> = Vec::new();
        fn deliver(db: &Store, now: &str, delivered: &mut Vec<(String, String, String)>) {
            for pending in pending(db, now) {
                {
                    delivered.push((
                        pending.event.event_id.clone(),
                        pending.recipient_kind.clone(),
                        pending.recipient_id.clone(),
                    ));
                }
                db.mark_direct_delivered(
                    &pending.event.event_id,
                    &pending.recipient_kind,
                    &pending.recipient_id,
                    now,
                )
                .unwrap();
            }
        }

        // The human asks b directly: only b is woken.
        let p1 = db
            .post_group_message(
                &id,
                ("human", "human"),
                "@b what is the build status",
                &["b".into()],
                None,
                "k1",
                T0,
            )
            .unwrap();
        deliver(&db, T0, &mut delivered);
        assert_eq!(
            delivered,
            vec![(p1.event_id.clone(), "group".into(), "b".into())]
        );

        // b answers the mention.
        db.post_group_message(
            &id,
            ("agent", "b"),
            "green",
            &[],
            Some(&p1.event_id),
            "k2",
            T1,
        )
        .unwrap();
        deliver(&db, T1, &mut delivered);

        // An unmentioned follow-up: the lead — b, last addressed — is woken;
        // a and c wait out the claim window.
        let p2 = db
            .post_group_message(
                &id,
                ("human", "human"),
                "and the tests?",
                &[],
                None,
                "k3",
                T2,
            )
            .unwrap();
        deliver(&db, T2, &mut delivered);
        assert!(
            delivered
                .iter()
                .any(|(e, k, a)| e == &p2.event_id && k == "group" && a == "b"),
            "the lead takes the unmentioned post: {delivered:?}"
        );

        // b replies inside the window; when it closes, a's and c's deferred
        // wakes find a reply and are skipped.
        db.post_group_message(
            &id,
            ("agent", "b"),
            "they pass",
            &[],
            Some(&p2.event_id),
            "k4",
            T2,
        )
        .unwrap();
        deliver(&db, "2026-01-01T00:00:31+00:00", &mut delivered);
        let mut deferred: Vec<&str> = delivered
            .iter()
            .filter(|(e, k, _)| e == &p2.event_id && k == "group_deferred")
            .map(|(_, _, a)| a.as_str())
            .collect();
        deferred.sort();
        assert_eq!(
            deferred,
            vec!["a", "c"],
            "a and c still get the follow-up, as context, once b replied: {delivered:?}"
        );
        assert_eq!(db.group_post_replies(&p2.event_id).unwrap().len(), 1);
    }
}

#[cfg(test)]
mod round_tests {
    use super::*;
    use crate::coordination::types::{Agent, AgentKind, AgentStatus};

    const T0: &str = "2026-01-01T00:00:00+00:00";
    const T1: &str = "2026-01-01T00:00:01+00:00";
    const T2: &str = "2026-01-01T00:00:02+00:00";

    fn agent(id: &str, display: &str) -> Agent {
        Agent {
            id: id.into(),
            display_name: display.into(),
            handle: id.into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        }
    }

    fn group(ids: &[(&str, &str)], lead: &str) -> (Store, String) {
        let db = Store::open_in_memory().unwrap();
        for (id, display) in ids {
            db.create_agent(&agent(id, display)).unwrap();
        }
        let members: Vec<String> = ids.iter().map(|(id, _)| id.to_string()).collect();
        let g = db
            .create_group("build", ("human", "human"), &members, Some(lead), T0)
            .unwrap();
        (db, g.id)
    }

    fn immediate(db: &Store, event_id: &str) -> Vec<String> {
        db.group_immediate_recipients(event_id).unwrap()
    }

    fn human(db: &Store, g: &str, body: &str, at: &str) -> CoordinationEvent {
        db.post_group_message(
            g,
            ("human", "human"),
            body,
            &[],
            None,
            &uuid::Uuid::new_v4().to_string(),
            at,
        )
        .unwrap()
    }

    fn pending_for(db: &Store, event_id: &str, kind: &str, agent: &str) -> PendingDirectMessage {
        db.list_pending_group_deliveries(100, "2999-01-01T00:00:00Z")
            .unwrap()
            .into_iter()
            .find(|p| {
                p.event.event_id == event_id && p.recipient_kind == kind && p.recipient_id == agent
            })
            .unwrap_or_else(|| panic!("no {kind} wake for {agent}"))
    }

    #[test]
    fn nicknames_route_mentions_and_bare_snippet_is_prose() {
        let (db, g) = group(
            &[
                ("mobile-design", "Mobile Design"),
                ("snippet", "Snippet"),
                ("x-scout", "X Scout"),
            ],
            "x-scout",
        );
        db.set_agent_nickname("mobile-design", Some("Sashy"))
            .unwrap();

        let p = human(&db, &g, "Sashy, can you redo the onboarding screen?", T0);
        assert_eq!(immediate(&db, &p.event_id), vec!["mobile-design"]);

        let p = db
            .post_group_message(
                &g,
                ("human", "human"),
                "thoughts?",
                &["@sashy".into()],
                None,
                "k-nick",
                T1,
            )
            .unwrap();
        assert_eq!(immediate(&db, &p.event_id), vec!["mobile-design"]);

        let p = human(&db, &g, "the snippet app crashes on launch", T1);
        assert_eq!(
            immediate(&db, &p.event_id),
            vec!["x-scout"],
            "bare snippet is the product"
        );

        let p = human(&db, &g, "@snippet please look at the crash", T2);
        assert_eq!(immediate(&db, &p.event_id), vec!["snippet"]);

        let terms = vec![(
            "snippet".to_string(),
            vec!["snippet".to_string(), "Snippet".to_string()],
        )];
        assert!(named_by_terms("Snippet is slow today.", &terms).is_empty());
        assert_eq!(named_by_terms("ask @Snippet.", &terms), vec!["snippet"]);
        assert!(named_by_terms("mail me@snippet.dev", &terms).is_empty());
    }

    #[test]
    fn unanswered_timer_survives_restart_and_clears_on_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let db = Store::open(&path).unwrap();
        for id in ["a", "b"] {
            db.create_agent(&agent(id, id)).unwrap();
        }
        let g = db
            .create_group(
                "build",
                ("human", "human"),
                &["a".into(), "b".into()],
                Some("a"),
                T0,
            )
            .unwrap();
        let post = human(&db, &g.id, "hello", T0);
        drop(db);
        let db = Store::open(&path).unwrap();
        assert!(db.due_rows("group_unanswered", T0, 1).unwrap().is_empty());
        let nudge = pending_for(&db, &post.event_id, "group_unanswered", "a");
        db.mark_direct_delivered(&post.event_id, &nudge.recipient_kind, "a", T2)
            .unwrap();
        assert!(
            db.due_rows("group_unanswered", "9999", 1)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn interim_and_unrelated_group_posts_leave_the_exact_answer_owed() {
        let (db, g) = group(&[("a", "a"), ("b", "b")], "a");
        let p1 = human(&db, &g, "first", T0);
        let p2 = human(&db, &g, "second", T1);
        db.post_group_reaction(&g, ("agent", "a"), &p2.event_id, "👍", "ack", T2)
            .unwrap();
        for stage in ["status", "clarification"] {
            db.post_group_message_ex(
                &g,
                ("agent", "a"),
                "arbitrary content",
                &[],
                Some(&p2.event_id),
                stage,
                T2,
                Some(serde_json::json!({"reply_stage":stage})),
            )
            .unwrap();
        }
        db.post_group_message(&g, ("agent", "b"), "unrelated", &[], None, "other", T2)
            .unwrap();
        assert!(!db.group_post_answered(&p1).unwrap());
        assert!(!db.group_post_answered(&p2).unwrap());
        let receipts = || {
            let rows = db.group_receipts(&[p1.event_id.clone(), p2.event_id.clone()])
                .unwrap();
            let replied = |post: &CoordinationEvent| {
                rows[&post.event_id]
                    .agents
                    .iter()
                    .filter(|receipt| receipt.state == GroupReceiptState::Replied)
                    .map(|receipt| receipt.agent_id.clone())
                    .collect::<Vec<_>>()
            };
            (replied(&p1), replied(&p2))
        };
        assert_eq!(receipts(), (vec![], vec![]));
        let send = |key| {
            db.post_group_message_ex(
                &g,
                ("agent", "a"),
                "result",
                &[],
                Some(&p2.event_id),
                key,
                T2,
                Some(serde_json::json!({"reply_stage":"answer"})),
            )
        };
        let saved = send("answer").unwrap();
        assert_eq!(send("answer").unwrap().event_id, saved.event_id);
        assert!(send("another-key").is_err());
        assert!(!db.group_post_answered(&p1).unwrap());
        assert!(db.group_post_answered(&p2).unwrap());
        assert_eq!(receipts(), (vec![], vec!["a".to_string()]));
    }

    #[test]
    fn leaving_archives_the_group_and_settles_everything_pending() {
        let (db, g) = group(&[("a", "a"), ("b", "b")], "a");
        human(&db, &g, "anyone?", T0);
        db.post_group_message(
            &g,
            ("agent", "b"),
            "unread for the human",
            &[],
            None,
            "kb",
            T0,
        )
        .unwrap();
        assert!(
            !db.list_pending_group_deliveries(100, "2099-01-01T00:00:00Z")
                .unwrap()
                .is_empty()
        );
        assert!(db.open_group_round(&g).unwrap().is_some());

        assert!(db.leave_group(&g, T1).unwrap());
        assert!(!db.leave_group(&g, T1).unwrap(), "leaving twice is a no-op");
        let left = db.get_group(&g).unwrap().unwrap();
        assert_eq!(left.status, "archived");
        assert_eq!(left.unread, 0);
        assert!(!left.members.iter().any(|m| m.kind == "human"));
        assert!(
            db.list_groups(false).unwrap().is_empty(),
            "archived groups are hidden by default"
        );
        assert_eq!(db.list_groups(true).unwrap()[0].status, "archived");
        assert!(
            db.list_pending_group_deliveries(100, "2099-01-01T00:00:00Z")
                .unwrap()
                .is_empty()
        );
        assert!(db.open_group_round(&g).unwrap().is_none());
        assert!(db.list_unacked_group_rounds().unwrap().is_empty());
        for actor in [("agent", "a"), ("human", "human")] {
            let refused = db.post_group_message(&g, actor, "still here?", &[], None, "kx", T2);
            assert!(matches!(refused, Err(StoreError::InvalidInput(m)) if m.contains("archived")));
        }

        assert!(db.rejoin_group(&g).unwrap());
        let back = db.get_group(&g).unwrap().unwrap();
        assert_eq!(back.status, "active");
        assert_eq!(db.list_groups(false).unwrap().len(), 1);
        assert!(back.members.iter().any(|m| m.kind == "human"));
        assert!(
            db.list_pending_group_deliveries(100, "2099-01-01T00:00:00Z")
                .unwrap()
                .is_empty(),
            "nothing replays on rejoin"
        );
        human(&db, &g, "back again", T2);
        assert!(
            !db.list_pending_group_deliveries(100, "2099-01-01T00:00:00Z")
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_burst_is_one_round_and_a_reply_starts_the_next() {
        let (db, g) = group(&[("a", "a"), ("b", "b")], "a");
        human(&db, &g, "one", T0);
        let p2 = human(&db, &g, "two", T1);
        let round = db.open_group_round(&g).unwrap().unwrap();
        assert_eq!(round.latest_event_id, p2.event_id);
        assert_eq!(db.list_unacked_group_rounds().unwrap().len(), 1);
        db.post_group_message(&g, ("agent", "a"), "done", &[], Some(&p2.event_id), "r", T2)
            .unwrap();
        assert!(
            db.list_unacked_group_rounds().unwrap().is_empty(),
            "the lead's post acks the round"
        );
        human(&db, &g, "three", T2);
        let next = db.open_group_round(&g).unwrap().unwrap();
        assert_ne!(next.round_id, round.round_id);
    }

    #[test]
    fn failover_moves_one_round_and_never_the_group_lead() {
        let (db, g) = group(&[("a", "a"), ("b", "b"), ("c", "c")], "a");
        human(&db, &g, "help", T0);
        let round = db.open_group_round(&g).unwrap().unwrap();
        assert_eq!(round.lead_agent, "a");

        assert!(
            !db.failover_group_round(&round.round_id, "b", "c", T1)
                .unwrap(),
            "fenced on the expected lead"
        );
        assert!(
            db.failover_group_round(&round.round_id, "a", "b", T1)
                .unwrap()
        );
        assert!(
            !db.failover_group_round(&round.round_id, "a", "c", T1)
                .unwrap(),
            "a stale failover loses"
        );
        let moved = db.open_group_round(&g).unwrap().unwrap();
        assert_eq!((moved.lead_agent.as_str(), moved.failover_count), ("b", 1));
        assert_eq!(
            db.get_group(&g).unwrap().unwrap().lead.as_deref(),
            Some("a")
        );

        assert!(
            db.release_group_round(&g, "a", None, T2).unwrap().is_none(),
            "only the round lead releases"
        );
        let released = db
            .release_group_round(&g, "b", Some("wait for CI"), T2)
            .unwrap()
            .unwrap();
        assert_eq!(released.status, "released");
        assert_eq!(released.lead_decision.as_deref(), Some("wait for CI"));
        assert!(
            !db.failover_group_round(&round.round_id, "b", "c", T2)
                .unwrap()
        );

        human(&db, &g, "next one", T2);
        assert_eq!(db.open_group_round(&g).unwrap().unwrap().lead_agent, "a");
        let stalled = db.open_group_round(&g).unwrap().unwrap();
        assert!(db.stall_group_round(&stalled.round_id, "a").unwrap());
        assert!(
            !db.stall_group_round(&stalled.round_id, "a").unwrap(),
            "one notice per round"
        );
    }

    #[test]
    fn a_post_after_a_presented_row_keeps_the_round_picked_up() {
        let (db, g) = group(&[("a", "A"), ("b", "B")], "a");
        human(&db, &g, "why is it slow?", T0);
        let round = db.open_group_round(&g).unwrap().unwrap();
        let row = |text: &str| crate::coordination::desk_inbox::NewDeskEvent {
            agent_id: "a".into(),
            kind: "group".into(),
            thread_id: Some(g.clone()),
            reply_thread: Some(g.clone()),
            summary: text.into(),
            wake: true,
            ..Default::default()
        };
        let first = db.enqueue_desk_event(&row("why is it slow?"), T0).unwrap();
        assert!(!db.desk_picked_up_group("a", &g, &round.opened_at).unwrap());
        db.mark_desk_events_presented(&[first.id.clone()], T1)
            .unwrap();
        human(&db, &g, "and the duplicates?", T2);
        let merged = db
            .enqueue_desk_event(&row("and the duplicates?"), T2)
            .unwrap();
        assert_ne!(merged.id, first.id, "the new post gets its own row");
        assert!(
            merged.presented_at.is_none(),
            "the new post still has to be presented"
        );
        assert!(
            db.desk_picked_up_group("a", &g, &round.opened_at).unwrap(),
            "the lead already working the round is not passed over"
        );
    }

    fn open_events(db: &Store, agent: &str) -> Vec<crate::coordination::desk_inbox::DeskEvent> {
        db.list_open_desk_events(agent, 50).unwrap()
    }

    fn undelivered(db: &Store, event_id: &str) -> Vec<(String, String)> {
        let mut rows: Vec<(String, String)> = db
            .list_pending_group_deliveries(100, "2999-01-01T00:00:00Z")
            .unwrap()
            .into_iter()
            .filter(|p| p.event.event_id == event_id)
            .map(|p| (p.recipient_kind, p.recipient_id))
            .collect();
        rows.sort();
        rows
    }

    fn agent_post(
        db: &Store,
        g: &str,
        who: &str,
        body: &str,
        reply_to: Option<&str>,
        at: &str,
    ) -> CoordinationEvent {
        db.post_group_message(
            g,
            ("agent", who),
            body,
            &[],
            reply_to,
            &uuid::Uuid::new_v4().to_string(),
            at,
        )
        .unwrap()
    }

    fn lead_desk_row(db: &Store, g: &str, post: &CoordinationEvent) {
        db.enqueue_desk_event(
            &crate::coordination::desk_inbox::NewDeskEvent {
                agent_id: "a".into(),
                kind: "group".into(),
                thread_id: Some(g.to_string()),
                reply_thread: Some(g.to_string()),
                source_ref: Some(post.event_id.clone()),
                priority: 30,
                summary: "client tab bug".into(),
                payload: Some(serde_json::json!({"event_id": post.event_id, "awaits_reply": true})),
                wake: true,
                ..Default::default()
            },
            T1,
        )
        .unwrap();
    }

    #[test]
    fn assignment_moves_the_round_and_the_owed_reply_to_the_assignee() {
        let (db, g) = group(&[("a", "A"), ("b", "B"), ("c", "C")], "a");
        let post = human(&db, &g, "the new tab button is broken", T0);
        lead_desk_row(&db, &g, &post);

        assert!(
            db.assign_group_round(&g, "b", "c", None, T1)
                .unwrap()
                .is_none(),
            "fenced on the round lead"
        );
        assert!(db.assign_group_round(&g, "a", "a", None, T1).is_err());
        let err = db
            .assign_group_round(&g, "a", "zed", None, T1)
            .unwrap_err()
            .to_string();
        assert!(err.contains("not an agent in this group"), "{err}");

        let round = db
            .assign_group_round(&g, "a", "b", Some("client UI"), T1)
            .unwrap()
            .unwrap();
        assert_eq!(round.lead_agent, "b");
        assert_eq!(round.assigned_by.as_deref(), Some("a"));
        assert!(
            round.lead_acked_at.is_none(),
            "the assignee gets a fresh failover clock"
        );
        assert!(
            db.assign_group_round(&g, "a", "c", None, T2)
                .unwrap()
                .is_none(),
            "a stale assignment loses"
        );
        assert_eq!(
            db.get_group(&g).unwrap().unwrap().lead.as_deref(),
            Some("a"),
            "the group lead is unchanged"
        );

        let a = open_events(&db, "a");
        assert!(
            a.is_empty(),
            "the assigner is not told of its own act: {a:?}"
        );

        let b = open_events(&db, "b");
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].kind, "group");
        assert!(b[0].wake && b[0].is_mention);
        assert_eq!(b[0].payload["awaits_reply"], true);
        assert_eq!(
            db.settling_reply_target("b", &[b[0].id.clone()], &g)
                .unwrap()
                .as_deref(),
            Some(post.event_id.as_str()),
            "the assignee's answer lands on the user's message"
        );
        assert!(
            b[0].summary.contains("assigned to you by a: client UI"),
            "{}",
            b[0].summary
        );

        assert_eq!(
            undelivered(&db, &post.event_id),
            [
                ("group_deferred".to_string(), "c".to_string()),
                ("group_unanswered".to_string(), "b".to_string()),
            ],
            "the nudge moved to b, b's deferred wake and a's nudge are gone"
        );
        let nudge = pending_for(&db, &post.event_id, "group_unanswered", "b");
        assert!(
            db.list_pending_group_deliveries(100, "2026-01-01T00:09:59Z")
                .unwrap()
                .iter()
                .all(|p| p.recipient_kind != "group_unanswered"),
            "the moved nudge waits a full grace period from the assignment"
        );
        assert_eq!(nudge.recipient_id, "b");
    }

    #[test]
    fn the_assignees_first_post_reaches_peers_as_context_and_later_ones_do_not() {
        let (db, g) = group(&[("a", "A"), ("b", "B"), ("c", "C")], "a");
        let ask = human(&db, &g, "client tab bug", T0);
        db.assign_group_round(&g, "a", "b", None, T1)
            .unwrap()
            .unwrap();

        let first = agent_post(
            &db,
            &g,
            "b",
            "the tab strip hides the button",
            Some(&ask.event_id),
            T2,
        );
        assert_eq!(
            undelivered(&db, &first.event_id),
            [
                ("group_peer".to_string(), "a".to_string()),
                ("group_peer".to_string(), "c".to_string())
            ],
            "peers including the lead see it as context, nobody owes a reply"
        );
        assert!(
            db.open_group_round(&g)
                .unwrap()
                .unwrap()
                .lead_acked_at
                .is_some()
        );
        let second = agent_post(
            &db,
            &g,
            "b",
            "fixed in the next build",
            None,
            "2026-01-01T00:00:03+00:00",
        );
        assert!(
            undelivered(&db, &second.event_id).is_empty(),
            "later posts wake only whom they name"
        );
    }

    #[test]
    fn follow_ups_stick_to_the_agent_replied_to_or_the_assignee() {
        let (db, g) = group(&[("a", "A"), ("b", "B"), ("c", "C")], "a");
        human(&db, &g, "client tab bug", T0);
        db.assign_group_round(&g, "a", "b", None, T1)
            .unwrap()
            .unwrap();
        let answer = agent_post(&db, &g, "b", "fixed", None, T2);

        let follow = human(
            &db,
            &g,
            "the new tab button showing is not relevant here",
            "2026-01-01T00:01:00+00:00",
        );
        assert_eq!(
            immediate(&db, &follow.event_id),
            ["b"],
            "an open assigned round keeps follow-ups"
        );
        let round = db.open_group_round(&g).unwrap().unwrap();
        assert_eq!(
            (round.lead_agent.as_str(), round.assigned_by.as_deref()),
            ("b", Some("a"))
        );
        assert_eq!(
            undelivered(&db, &follow.event_id)
                .iter()
                .filter(|(k, _)| k == "group_unanswered")
                .count(),
            1
        );
        pending_for(&db, &follow.event_id, "group_unanswered", "b");

        let named = db
            .post_group_message(
                &g,
                ("human", "human"),
                "@a what about the daemon?",
                &[],
                None,
                "k-a",
                "2026-01-01T00:01:10+00:00",
            )
            .unwrap();
        assert_eq!(
            immediate(&db, &named.event_id),
            ["a"],
            "an explicit mention overrides"
        );

        let c_post = agent_post(
            &db,
            &g,
            "c",
            "the API side is fine",
            None,
            "2026-01-01T00:01:20+00:00",
        );
        let reply = db
            .post_group_message(
                &g,
                ("human", "human"),
                "why?",
                &[],
                Some(&c_post.event_id),
                "k-r",
                "2026-01-01T00:01:30+00:00",
            )
            .unwrap();
        assert_eq!(
            immediate(&db, &reply.event_id),
            ["c"],
            "a reply goes to the agent it answers"
        );
        let reply_named = db
            .post_group_message(
                &g,
                ("human", "human"),
                "b, check this",
                &["b".into()],
                Some(&c_post.event_id),
                "k-rb",
                "2026-01-01T00:01:40+00:00",
            )
            .unwrap();
        assert_eq!(
            immediate(&db, &reply_named.event_id),
            ["b"],
            "a mention beats the replied-to author"
        );

        let human_post = human(&db, &g, "ok", "2026-01-01T00:01:50+00:00");
        let to_human = db
            .post_group_message(
                &g,
                ("human", "human"),
                "and this?",
                &[],
                Some(&human_post.event_id),
                "k-h",
                "2026-01-01T00:02:00+00:00",
            )
            .unwrap();
        assert_eq!(
            immediate(&db, &to_human.event_id),
            ["a"],
            "a reply to a human post falls through"
        );
        let _ = answer;
    }

    #[test]
    fn stale_assignments_fall_back_to_the_configured_lead() {
        let (db, g) = group(&[("a", "A"), ("b", "B")], "a");
        human(&db, &g, "client tab bug", T0);
        db.assign_group_round(&g, "a", "b", None, T1)
            .unwrap()
            .unwrap();
        agent_post(&db, &g, "b", "fixed", None, T2);
        let late = human(&db, &g, "new topic", "2026-01-01T00:31:00+00:00");
        assert_eq!(
            immediate(&db, &late.event_id),
            ["a"],
            "an old assignment no longer sticks"
        );
        assert!(
            db.open_group_round(&g)
                .unwrap()
                .unwrap()
                .assigned_by
                .is_none()
        );
    }

    #[test]
    fn failing_back_to_the_assigner_clears_the_assignment() {
        let (db, g) = group(&[("a", "A"), ("b", "B"), ("c", "C")], "a");
        human(&db, &g, "client tab bug", T0);
        let round = db
            .assign_group_round(&g, "a", "b", None, T1)
            .unwrap()
            .unwrap();
        assert!(
            db.failover_group_round(&round.round_id, "b", "c", T2)
                .unwrap()
        );
        assert_eq!(
            db.open_group_round(&g)
                .unwrap()
                .unwrap()
                .assigned_by
                .as_deref(),
            Some("a")
        );
        assert!(
            db.failover_group_round(&round.round_id, "c", "a", T2)
                .unwrap()
        );
        let back = db.open_group_round(&g).unwrap().unwrap();
        assert_eq!((back.lead_agent.as_str(), back.assigned_by), ("a", None));
    }

    #[test]
    fn scopes_are_one_line_per_member_and_render_in_the_roster() {
        let (db, g) = group(&[("a", "A"), ("b", "B"), ("c", "C")], "a");
        db.set_group_role(&g, "a", Some("  harness backend  "), "a", T0)
            .unwrap();
        db.set_group_role(&g, "b", Some("client UI"), "human", T0)
            .unwrap();
        assert!(
            db.set_group_role(&g, "b", Some("two\nlines"), "b", T0)
                .is_err()
        );
        assert!(
            db.set_group_role(
                &g,
                "b",
                Some(&"x".repeat(GROUP_SCOPE_MAX_CHARS + 1)),
                "b",
                T0
            )
            .is_err()
        );
        let err = db
            .set_group_role(&g, "zed", Some("x"), "human", T0)
            .unwrap_err()
            .to_string();
        assert!(err.contains("not an agent in this group"), "{err}");

        let summary = db.get_group(&g).unwrap().unwrap();
        assert_eq!(summary.roles.len(), 2);
        assert_eq!(summary.roles[0].scope, "harness backend");
        assert_eq!(summary.roles[1].set_by, "human");
        assert_eq!(
            db.group_roster_line(&g).unwrap().unwrap(),
            "a (lead): harness backend; b: client UI; c"
        );

        assert!(
            db.set_group_role(&g, "a", Some("  "), "a", T1)
                .unwrap()
                .is_none(),
            "blank clears"
        );
        db.remove_group_member(&g, "b").unwrap();
        assert!(db.get_group(&g).unwrap().unwrap().roles.is_empty());
        assert_eq!(db.group_roster_line(&g).unwrap().unwrap(), "a (lead); c");
    }

    fn scopes(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(a, s)| (a.to_string(), s.to_string()))
            .collect()
    }

    #[test]
    fn scope_owner_needs_one_member_with_a_unique_whole_term() {
        let roles = scopes(&[
            (
                "client",
                "Flutter client: desktop and mobile app, settings screen",
            ),
            (
                "harness",
                "harness backend: daemon routing, offers, wakes and compaction",
            ),
        ]);
        let owner = |body: &str| scope_owner(body, &roles);
        assert_eq!(
            owner("The MOBILE app crashes on launch").as_deref(),
            Some("client")
        );
        assert_eq!(
            owner("why did the daemon drop that offer?").as_deref(),
            Some("harness")
        );
        assert_eq!(
            owner("routes are wrong and the wake fired twice").as_deref(),
            Some("harness"),
            "plural to singular"
        );
        assert_eq!(
            owner("check the screens").as_deref(),
            Some("client"),
            "plural post, singular scope"
        );
        assert_eq!(
            owner("mobile routing is broken"),
            None,
            "two owners is a tie"
        );
        assert_eq!(owner("what is the weather like"), None);
        assert_eq!(
            owner("the immobile daemons"),
            Some("harness".into()),
            "immobile is not mobile"
        );
        assert_eq!(owner("an applet misbehaves"), None, "no substring matches");
        assert_eq!(owner("and the of with"), None, "stopwords never match");

        let shared = scopes(&[("a", "desktop app shell"), ("b", "desktop installer")]);
        assert_eq!(
            scope_owner("the desktop is slow", &shared),
            None,
            "a shared term identifies nobody"
        );
        assert_eq!(
            scope_owner("desktop installer fails", &shared).as_deref(),
            Some("b")
        );
        assert_eq!(scope_stem("libraries"), "library");
        assert_eq!(scope_stem("patches"), "patch");
        assert_eq!(scope_stem("status"), "status");
        assert_eq!(scope_stem("class"), "class");
    }

    fn scoped_group() -> (Store, String) {
        let (db, g) = group(
            &[("acra", "Acra"), ("lead", "Lead Desk"), ("ui", "UI")],
            "lead",
        );
        db.set_group_role(
            &g,
            "acra",
            Some("harness backend: daemon, routing and wakes"),
            "human",
            T0,
        )
        .unwrap();
        db.set_group_role(
            &g,
            "ui",
            Some("client: desktop and mobile app"),
            "human",
            T0,
        )
        .unwrap();
        db.set_group_role(&g, "lead", Some("coordination and planning"), "human", T0)
            .unwrap();
        (db, g)
    }

    #[test]
    fn switching_round_owner_does_not_answer_an_earlier_ask() {
        let (db, g) = scoped_group();
        let first = human(&db, &g, "The mobile app shows a blank tab", T1);
        let initial_round = db.open_group_round(&g).unwrap().unwrap();
        assert_eq!(initial_round.lead_agent, "ui");
        let second = human(&db, &g, "the daemon wakes are late", T2);
        let updated = db.open_group_round(&g).unwrap().unwrap();
        assert_ne!(updated.round_id, initial_round.round_id);
        assert_eq!(updated.lead_agent, "acra");
        assert_eq!(updated.latest_event_id, second.event_id);
        assert!(!db.group_post_answered(&first).unwrap());
        assert!(!db.group_post_answered(&second).unwrap());
    }

    #[test]
    fn an_unaddressed_post_goes_to_the_one_member_whose_scope_it_matches() {
        let (db, g) = scoped_group();
        let post = human(&db, &g, "The mobile app shows a blank tab", T1);
        assert_eq!(immediate(&db, &post.event_id), ["ui"]);
        let round = db.open_group_round(&g).unwrap().unwrap();
        assert_eq!(
            (round.lead_agent.as_str(), round.assigned_by.as_deref()),
            ("ui", None)
        );
        let mut rows = undelivered(&db, &post.event_id);
        rows.sort();
        assert_eq!(
            rows,
            [
                ("group".to_string(), "ui".to_string()),
                ("group_deferred".into(), "acra".into()),
                ("group_deferred".into(), "lead".into()),
                ("group_unanswered".into(), "ui".into()),
            ]
        );
        agent_post(&db, &g, "ui", "on it", None, T2);

        let harness = human(
            &db,
            &g,
            "the daemon wakes are late",
            "2026-01-01T00:01:00+00:00",
        );
        assert_eq!(immediate(&db, &harness.event_id), ["acra"]);
        assert_eq!(db.open_group_round(&g).unwrap().unwrap().lead_agent, "acra");
    }

    #[test]
    fn mentions_and_sticky_responders_beat_scope_and_ties_fall_back_to_the_lead() {
        let (db, g) = scoped_group();
        let named = db
            .post_group_message(
                &g,
                ("human", "human"),
                "@acra the mobile app is blank",
                &[],
                None,
                "k1",
                T1,
            )
            .unwrap();
        assert_eq!(
            immediate(&db, &named.event_id),
            ["acra"],
            "a mention beats scope"
        );

        let answer = agent_post(&db, &g, "acra", "looking", None, T2);
        let reply = db
            .post_group_message(
                &g,
                ("human", "human"),
                "is the mobile app fixed?",
                &[],
                Some(&answer.event_id),
                "k2",
                "2026-01-01T00:00:30+00:00",
            )
            .unwrap();
        assert_eq!(
            immediate(&db, &reply.event_id),
            ["acra"],
            "a sticky responder beats scope"
        );

        let tie = human(
            &db,
            &g,
            "mobile routing is broken",
            "2026-01-01T00:01:00+00:00",
        );
        assert_eq!(
            immediate(&db, &tie.event_id),
            ["lead"],
            "a tie goes to the configured lead"
        );
        let none = human(
            &db,
            &g,
            "any news on the weather?",
            "2026-01-01T00:01:10+00:00",
        );
        assert_eq!(
            immediate(&db, &none.event_id),
            ["lead"],
            "no match goes to the configured lead"
        );
        let sub = human(&db, &g, "an applet misbehaves", "2026-01-01T00:01:20+00:00");
        assert_eq!(
            immediate(&db, &sub.event_id),
            ["lead"],
            "a substring is no match"
        );
    }
}
