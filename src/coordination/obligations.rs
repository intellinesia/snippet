use std::collections::{HashMap, HashSet};

use chrono::Duration;
use rusqlite::{OptionalExtension, params};
use serde::Serialize;
use uuid::Uuid;

use super::loose_ends::norm;
use super::{Store, StoreError};

const CHECK_BATCH_MINUTES: i64 = 60;
const CHECK_WAIT_MINUTES: i64 = 120;
const CHECK_BATCH_ITEMS: usize = 10;

const TASK_OPEN_STATUSES: &str = "('todo','in_progress','blocked','in_review')";

#[derive(Debug, Clone, Serialize)]
pub struct Obligation {
    pub id: String,
    pub kind: String,
    pub reference: String,
    pub owner: String,
    pub title: String,
    pub thread_id: Option<String>,
    pub state: String,
    pub next_check_at: String,
    pub rung: i64,
    pub last_error: Option<String>,
    pub checks: i64,
    pub version: i64,
    pub cycle: i64,
    pub phase: String,
    pub settled_via: Option<String>,
    pub created_at: String,
    pub updated_at: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct ObligationSync {
    pub opened: u64,
    pub refreshed: u64,
    pub settled: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ObligationGaps {
    pub unprojected_tasks: u64,
    pub unprojected_owed_replies: u64,
    pub unprojected_questions: u64,
    pub unprojected_asks: u64,
    pub open_without_check_time: u64,
}

impl ObligationGaps {
    pub fn is_healthy(&self) -> bool {
        self.unprojected_tasks == 0
            && self.unprojected_owed_replies == 0
            && self.unprojected_questions == 0
            && self.unprojected_asks == 0
            && self.open_without_check_time == 0
    }
}

struct SourceItem {
    kind: &'static str,
    reference: String,
    owner: String,
    title: String,
    thread_id: Option<String>,
    next_check_at: String,
    spell: String,
    reason: Option<&'static str>,
}

#[derive(Default)]
struct Sources {
    items: Vec<SourceItem>,
    closed_asks: HashMap<String, &'static str>,
}

pub(super) fn plus_minutes(stamp: &str, minutes: i64) -> String {
    chrono::DateTime::parse_from_rfc3339(stamp.trim())
        .map(|v| {
            (v.to_utc() + Duration::minutes(minutes))
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        })
        .unwrap_or_default()
}

fn obligation_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Obligation> {
    Ok(Obligation {
        id: r.get(0)?,
        kind: r.get(1)?,
        reference: r.get(2)?,
        owner: r.get(3)?,
        title: r.get(4)?,
        thread_id: r.get(5)?,
        state: r.get(6)?,
        next_check_at: r.get(7)?,
        rung: r.get(8)?,
        last_error: r.get(9)?,
        checks: r.get(10)?,
        version: r.get(11)?,
        cycle: r.get(12)?,
        phase: r.get(13)?,
        settled_via: r.get(14)?,
        created_at: r.get(15)?,
        updated_at: r.get(16)?,
    })
}

const OBLIGATION_SELECT: &str = "SELECT id,kind,ref,owner,title,thread_id,state,next_check_at,rung,last_error,checks,version,cycle,phase,settled_via,created_at,updated_at FROM open_threads WHERE kind<>'thread' AND state='open'";

fn settle_reason(
    tx: &rusqlite::Transaction<'_>,
    kind: &str,
    reference: &str,
) -> rusqlite::Result<String> {
    Ok(match kind {
        "task" => {
            let status: Option<String> = tx
                .query_row("SELECT status FROM tasks WHERE id=?1", [reference], |r| {
                    r.get(0)
                })
                .optional()?;
            match status.as_deref() {
                Some(status) => format!("task_{status}"),
                None => "task_missing".to_string(),
            }
        }
        "owed_reply" => "replied".to_string(),
        "question" => {
            // Older builds may have projected a wait state with no visible card.
            let waiting: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sessions WHERE id=?1 AND status='waiting_for_input')",
                [reference],
                |r| r.get(0),
            )?;
            if waiting {
                "not_visible".to_string()
            } else {
                "answered".to_string()
            }
        }
        _ => "closed".to_string(),
    })
}

/// A settled or renewed ask leaves its check; the desk event closes with the last one.
fn retire_check(tx: &rusqlite::Transaction<'_>, id: &str, now: &str) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE desk_inbox SET resolved_at=?2,resolution='superseded',updated_at=?2
         WHERE kind='obligation' AND resolved_at IS NULL
           AND id=(SELECT check_inbox_id FROM open_threads WHERE id=?1)
           AND NOT EXISTS(SELECT 1 FROM open_threads o
                          WHERE o.check_inbox_id=desk_inbox.id AND o.id<>?1 AND o.state='open')",
        params![id, now],
    )?;
    Ok(())
}

impl Store {
    fn obligation_sources(&self, now: &str) -> Result<Sources, StoreError> {
        let (mut items, waiting, asks) = self.with_connection(|c| {
            let mut items = Vec::new();
            {
                let mut q = c.prepare(&format!(
                    "SELECT t.id,t.title,t.created_by_kind,t.created_by_id,t.thread_id,
                            COALESCE(t.last_progress_at,t.updated_at),
                            (SELECT ta.agent_id FROM task_agents ta
                              WHERE ta.task_id=t.id AND ta.status='active' AND ta.removed_at IS NULL
                              ORDER BY ta.added_at LIMIT 1)
                     FROM tasks t
                     WHERE t.status IN {TASK_OPEN_STATUSES}"
                ))?;
                let rows = q.query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, String>(5)?,
                        r.get::<_, Option<String>>(6)?,
                    ))
                })?;
                for row in rows {
                    let (id, title, by_kind, by_id, thread_id, base, seat) = row?;
                    let owner = match seat {
                        Some(agent) => agent,
                        None if by_kind == "agent" && !by_id.trim().is_empty() => by_id,
                        None => "lead".to_string(),
                    };
                    items.push(SourceItem {
                        kind: "task",
                        reference: id,
                        owner,
                        title,
                        thread_id: Some(thread_id),
                        next_check_at: plus_minutes(&base, 20),
                        spell: base,
                        reason: None,
                    });
                }
            }
            {
                let mut q = c.prepare(
                    "SELECT d.event_id,d.recipient_id,e.actor_id,e.thread_id,d.awaiting_reply
                     FROM message_deliveries d JOIN board_events e ON e.event_id=d.event_id
                     WHERE d.awaiting_reply IS NOT NULL AND d.recipient_kind='agent'",
                )?;
                let rows = q.query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                    ))
                })?;
                for row in rows {
                    let (event_id, recipient, actor, thread_id, awaiting) = row?;
                    items.push(SourceItem {
                        kind: "owed_reply",
                        reference: format!("{event_id}:{recipient}"),
                        owner: recipient,
                        title: format!("reply owed to {actor}"),
                        thread_id: Some(thread_id),
                        next_check_at: plus_minutes(&awaiting, 20),
                        spell: awaiting,
                        reason: None,
                    });
                }
            }
            let waiting = {
                let mut q = c.prepare(
                    "SELECT id,title,updated_at FROM sessions
                     WHERE status='waiting_for_input' AND settled_at IS NULL AND id NOT LIKE '%/lanes/%'",
                )?;
                let rows = q.query_map([], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, String>(2)?))
                })?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            };
            Ok((items, waiting, super::asks::ledger(c, now)?))
        })?;
        // Same visibility predicate as Agent Now. Do not hold the Store lock
        // while calling another Store reader (the in-memory store shares it).
        for (id, title, updated_at) in waiting {
            if let Some(ask) = self.current_attention(&id)? {
                let request_id = ask["id"].as_str().unwrap_or(&updated_at);
                let started_at = request_id
                    .split_once(':')
                    .map(|(_, ts)| ts)
                    .unwrap_or(&updated_at);
                items.push(SourceItem {
                    kind: "question",
                    reference: id.clone(),
                    owner: super::origin::user_attention(self, &id)
                        .is_none()
                        .then(|| super::origin::managing_desk(self, &id))
                        .flatten()
                        .unwrap_or_else(|| "human".to_string()),
                    title: title.filter(|t| !t.trim().is_empty()).unwrap_or(id),
                    thread_id: None,
                    next_check_at: plus_minutes(started_at, 10),
                    spell: request_id.to_string(),
                    reason: None,
                });
            }
        }
        items.extend(asks.owed.into_iter().map(|ask| SourceItem {
            kind: "ask",
            reference: ask.message,
            owner: ask.owner,
            title: ask.title,
            thread_id: Some(ask.thread),
            next_check_at: ask.due_at,
            spell: ask.spell,
            reason: Some(ask.reason),
        }));
        Ok(Sources {
            items,
            closed_asks: asks.closed,
        })
    }

    pub fn project_obligations(&self, now: &str) -> Result<ObligationSync, StoreError> {
        let now = norm(now)?;
        let Sources { items, closed_asks } = self.obligation_sources(&now)?;
        self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            // The owner looked at the check and says nothing is owed.
            tx.execute(
                "UPDATE open_threads SET state='dropped',settled_via='owner_noop',updated_at=?1
                 WHERE kind='ask' AND state='open' AND phase='sent'
                   AND check_inbox_id IN (SELECT id FROM desk_inbox WHERE kind='obligation' AND resolution='noop')",
                [&now],
            )?;
            let mut sync = ObligationSync::default();
            let mut live: HashSet<(&str, &str)> = HashSet::new();
            for item in &items {
                live.insert((item.kind, item.reference.as_str()));
                let existing: Option<(String, String, i64, Option<String>, String)> = tx
                    .query_row(
                        "SELECT id,state,cycle,chase_due_at,owner FROM open_threads WHERE kind=?1 AND ref=?2",
                        params![item.kind, item.reference],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                    )
                    .optional()?;
                match existing {
                    None => {
                        let id = format!("le-{}", Uuid::new_v4());
                        tx.execute(
                            "INSERT INTO open_threads(id,kind,ref,owner,title,thread_id,state,next_check_at,phase,chase_due_at,created_at,updated_at,detail) VALUES(?1,?2,?3,?4,?5,?6,'open',?7,'scheduled',?8,?9,?9,?10)",
                            params![
                                id,
                                item.kind,
                                item.reference,
                                item.owner,
                                item.title,
                                item.thread_id,
                                item.next_check_at,
                                item.spell,
                                now,
                                item.reason
                            ],
                        )?;
                        sync.opened += 1;
                    }
                    Some((id, state, _, stored_spell, owner)) if state == "open" => {
                        if stored_spell.as_deref() != Some(item.spell.as_str()) || owner != item.owner {
                            retire_check(&tx, &id, &now)?;
                            tx.execute(
                                "UPDATE open_threads SET owner=?2,title=?3,thread_id=?4,next_check_at=?5,phase='scheduled',rung=0,check_inbox_id=NULL,last_error=NULL,chase_due_at=?6,updated_at=?7,detail=?8,cycle=cycle+1,version=version+1 WHERE id=?1",
                                params![
                                    id,
                                    item.owner,
                                    item.title,
                                    item.thread_id,
                                    item.next_check_at,
                                    item.spell,
                                    now,
                                    item.reason
                                ],
                            )?;
                        } else {
                            tx.execute(
                                "UPDATE open_threads SET owner=?2,title=?3,thread_id=?4,updated_at=?5 WHERE id=?1",
                                params![id, item.owner, item.title, item.thread_id, now],
                            )?;
                        }
                        sync.refreshed += 1;
                    }
                    // Dropped by its owner: only a new development reopens it.
                    Some((_, state, _, stored_spell, _))
                        if state == "dropped"
                            && stored_spell.as_deref() == Some(item.spell.as_str()) => {}
                    Some((id, _, cycle, _, _)) => {
                        tx.execute(
                            "UPDATE open_threads SET owner=?2,title=?3,thread_id=?4,next_check_at=?5,updated_at=?6,state='open',phase='scheduled',rung=0,check_inbox_id=NULL,last_error=NULL,chase_due_at=?7,cycle=?8,detail=?9,settled_via=NULL,settled_link=NULL WHERE id=?1",
                            params![
                                id,
                                item.owner,
                                item.title,
                                item.thread_id,
                                item.next_check_at,
                                now,
                                item.spell,
                                cycle + 1,
                                item.reason
                            ],
                        )?;
                        sync.refreshed += 1;
                    }
                }
            }
            let orphans: Vec<(String, String, String)> = {
                let mut q = tx.prepare(
                    "SELECT id,kind,COALESCE(ref,'') FROM open_threads WHERE kind<>'thread' AND state='open'",
                )?;
                let rows = q.query_map([], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            };
            for (id, kind, reference) in orphans {
                if live.contains(&(kind.as_str(), reference.as_str())) {
                    continue;
                }
                let reason = match closed_asks.get(&reference) {
                    Some(reason) if kind == "ask" => reason.to_string(),
                    _ => settle_reason(&tx, &kind, &reference)?,
                };
                retire_check(&tx, &id, &now)?;
                tx.execute(
                    "UPDATE open_threads SET state='done',settled_via=?2,settled_link=NULL,updated_at=?3 WHERE id=?1",
                    params![id, reason, now],
                )?;
                sync.settled += 1;
            }
            tx.commit()?;
            Ok(sync)
        })
    }

    pub fn obligation_gaps(&self) -> Result<ObligationGaps, StoreError> {
        let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let items = self.obligation_sources(&now)?.items;
        self.with_connection(|c| {
            let mut gaps = ObligationGaps::default();
            for item in &items {
                let covered: bool = c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM open_threads WHERE kind=?1 AND ref=?2 AND state IN ('open','dropped'))",
                    params![item.kind, item.reference],
                    |r| r.get(0),
                )?;
                if covered {
                    continue;
                }
                match item.kind {
                    "task" => gaps.unprojected_tasks += 1,
                    "owed_reply" => gaps.unprojected_owed_replies += 1,
                    "ask" => gaps.unprojected_asks += 1,
                    _ => gaps.unprojected_questions += 1,
                }
            }
            gaps.open_without_check_time = c.query_row(
                "SELECT COUNT(*) FROM open_threads WHERE kind<>'thread' AND state='open' AND (next_check_at IS NULL OR next_check_at='')",
                [],
                |r| r.get(0),
            )?;
            Ok(gaps)
        })
    }

    pub fn list_obligations(
        &self,
        owner: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Obligation>, StoreError> {
        self.with_connection(|c| {
            let mut q = c.prepare(&format!(
                "{OBLIGATION_SELECT} AND (?1 IS NULL OR owner=?1) ORDER BY next_check_at,id LIMIT ?2"
            ))?;
            let rows = q.query_map(params![owner, limit.min(100) as i64], obligation_row)?;
            rows.collect::<Result<Vec<_>, _>>()
        })
    }

    pub fn obligation_phase_counts(&self) -> Result<Vec<(String, String, i64)>, StoreError> {
        self.with_connection(|c| {
            let mut q = c.prepare(
                "SELECT kind,phase,COUNT(*) FROM open_threads WHERE kind<>'thread' AND state='open' GROUP BY kind,phase",
            )?;
            let rows = q.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
            rows.collect::<Result<Vec<_>, _>>()
        })
    }

    /// Ask each desk once about every result it owes the user, in one event.
    /// Whatever is still open afterwards, or never got a reply, is missed and
    /// shows in the app. `hold` keeps new checks back during quiet hours.
    pub fn sweep_asks(&self, now: &str, hold: bool) -> Result<AskSweep, StoreError> {
        let now = norm(now)?;
        self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let due: Vec<DueAsk> = tx
                .prepare(
                    "SELECT o.id,o.ref,o.owner,o.title,o.thread_id,COALESCE(o.detail,''),o.phase,
                            d.delivered_at IS NOT NULL OR d.resolved_at IS NOT NULL,
                            CASE WHEN d.resolved_at IS NULL THEN d.deadline_at END
                     FROM open_threads o LEFT JOIN desk_inbox d ON d.id=o.check_inbox_id
                     WHERE o.kind='ask' AND o.state='open' AND o.phase IN ('scheduled','sent')
                       AND o.next_check_at<=?1 ORDER BY o.owner,o.next_check_at,o.id",
                )?
                .query_map([&now], |r| {
                    Ok(DueAsk {
                        id: r.get(0)?,
                        message: r.get(1)?,
                        owner: r.get(2)?,
                        title: r.get(3)?,
                        thread: r.get(4)?,
                        reason: r.get(5)?,
                        sent: r.get::<_, String>(6)? == "sent",
                        delivered: r.get(7)?,
                        deferred_to: r.get(8)?,
                    })
                })?
                .collect::<rusqlite::Result<_>>()?;
            let mut sweep = AskSweep::default();
            let mut batches: Vec<Vec<DueAsk>> = Vec::new();
            for ask in due {
                if ask.sent {
                    let later = match ask.deferred_to.as_deref() {
                        Some(at) if at > now.as_str() => Some(at),
                        _ if !ask.delivered => Some(now.as_str()),
                        _ => None,
                    };
                    if let Some(at) = later {
                        tx.execute(
                            "UPDATE open_threads SET next_check_at=?2,updated_at=?3 WHERE id=?1",
                            params![ask.id, plus_minutes(at, 10), now],
                        )?;
                        continue;
                    }
                }
                // The nudge already asked about a missing reply, and Lead has no desk.
                if ask.sent || ask.reason == "no_reply" || ask.owner == crate::lead::SESSION_ID {
                    tx.execute(
                        "UPDATE open_threads SET phase='digest',version=version+1,updated_at=?2 WHERE id=?1",
                        params![ask.id, now],
                    )?;
                    sweep.missed += 1;
                    continue;
                }
                match batches.last_mut() {
                    Some(batch) if batch[0].owner == ask.owner => batch.push(ask),
                    _ => batches.push(vec![ask]),
                }
            }
            if !hold {
                for mut batch in batches {
                    batch.truncate(CHECK_BATCH_ITEMS);
                    let recent: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM desk_inbox WHERE agent_id=?1 AND kind='obligation' AND created_at>?2)",
                        params![batch[0].owner, plus_minutes(&now, -CHECK_BATCH_MINUTES)],
                        |r| r.get(0),
                    )?;
                    if !recent {
                        issue_check(&tx, &batch, &now)?;
                        sweep.checks += 1;
                    }
                }
            }
            tx.commit()?;
            Ok(sweep)
        })
    }

    /// What slipped past its owner, one entry per user message, for the app.
    pub fn missed_items(
        &self,
        thread: Option<&str>,
        owner: Option<&str>,
    ) -> Result<Vec<MissedItem>, StoreError> {
        self.with_read_connection(|c| {
            let items: Vec<MissedItem> = c
                .prepare(&format!(
                    "SELECT id,kind,reason,title,owner,thread_id,origin,task_id,since FROM (
                       SELECT id,'follow_up' AS kind,'check_ignored' AS reason,title,owner,thread_id,
                              origin_message AS origin,task_id,updated_at AS since,0 AS rank
                       FROM open_threads WHERE {} AND origin_message IS NOT NULL
                         AND ((state='dormant' AND park_reason='owner_missed')
                              OR (state='open' AND phase='waiting_evidence'))
                       UNION ALL
                       SELECT id,'ask',COALESCE(detail,'no_result'),title,owner,thread_id,ref,NULL,updated_at,1
                       FROM open_threads WHERE kind='ask' AND state='open' AND phase='digest'
                       UNION ALL
                       SELECT t.id,'task','stalled',t.title,t.created_by_id,e.thread_id,t.origin_message,t.id,
                              COALESCE(t.last_progress_at,t.updated_at),2
                       FROM tasks t JOIN board_events e ON e.event_id=t.origin_message
                       WHERE (t.status='in_progress' AND t.stalled_spell=t.last_progress_at)
                          OR (t.status='blocked' AND COALESCE(json_extract(t.blocked_reason,'$.kind'),'')
                                NOT IN ('limit','dependency','paths','paused')))
                     WHERE (?1 IS NULL OR thread_id=?1) AND (?2 IS NULL OR owner=?2)
                     ORDER BY rank,since",
                    super::loose_ends::HUMAN_VISIBLE
                ))?
                .query_map(params![thread, owner], |r| {
                    Ok(MissedItem {
                        id: r.get(0)?,
                        kind: r.get(1)?,
                        reason: r.get(2)?,
                        title: r.get(3)?,
                        owner: r.get(4)?,
                        thread_id: r.get(5)?,
                        origin_message: r.get(6)?,
                        task_id: r.get(7)?,
                        since: r.get(8)?,
                    })
                })?
                .collect::<rusqlite::Result<_>>()?;
            let mut seen = HashSet::new();
            Ok(items
                .into_iter()
                .filter(|i| seen.insert(i.origin_message.clone()))
                .collect())
        })
    }
}

/// `checks` counts desk events, not the asks inside them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct AskSweep {
    pub checks: u64,
    pub missed: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MissedItem {
    pub id: String,
    pub kind: String,
    /// `no_reply|no_result|file_not_sent|stalled|check_ignored`.
    pub reason: String,
    pub title: String,
    pub owner: String,
    pub thread_id: Option<String>,
    pub origin_message: String,
    pub task_id: Option<String>,
    pub since: String,
}

struct DueAsk {
    id: String,
    message: String,
    owner: String,
    title: String,
    thread: Option<String>,
    reason: String,
    sent: bool,
    delivered: bool,
    deferred_to: Option<String>,
}

fn issue_check(
    tx: &rusqlite::Transaction<'_>,
    batch: &[DueAsk],
    now: &str,
) -> rusqlite::Result<()> {
    let mut summary = String::from(
        "The user may still be owed these. Reply to the message if you have the result, a failure or a decision for them. Otherwise start it (task.start message_id=) or set a date (loose.track message_id= check_in=). Post nothing about the check itself; event.noop if none of them needs anything.",
    );
    for ask in batch {
        let owed = match ask.reason.as_str() {
            "file_not_sent" => "the work finished but its file was not shared",
            _ => "no result yet",
        };
        let evidence = super::asks::evidence(
            tx,
            &ask.owner,
            ask.thread.as_deref(),
            Some(ask.message.as_str()),
        )?;
        summary.push_str(&format!(
            "\n- [msg:{}] in {}: “{}” ({owed}; {evidence})",
            ask.message,
            ask.thread.as_deref().unwrap_or("chat"),
            ask.title
        ));
    }
    let id = format!("de-{}", Uuid::new_v4());
    let messages: Vec<&str> = batch.iter().map(|a| a.message.as_str()).collect();
    let first = batch[0].thread.as_deref();
    let thread = batch
        .iter()
        .all(|a| a.thread.as_deref() == first)
        .then_some(first)
        .flatten();
    tx.execute(
        "INSERT INTO desk_inbox(id,agent_id,kind,thread_id,reply_thread,source_ref,priority,is_mention,summary,payload_json,wake,created_at,updated_at,attempts)
         VALUES(?1,?2,'obligation',?3,?3,?1,10,0,?4,?5,1,?6,?6,0)",
        params![
            id,
            batch[0].owner,
            thread,
            summary,
            serde_json::json!({ "messages": messages }).to_string(),
            now
        ],
    )?;
    for ask in batch {
        tx.execute(
            "UPDATE open_threads SET phase='sent',checks=checks+1,check_inbox_id=?2,next_check_at=?3,version=version+1,updated_at=?4 WHERE id=?1",
            params![ask.id, id, plus_minutes(now, CHECK_WAIT_MINUTES), now],
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::tasks::{HandoffMode, Task};
    use crate::coordination::types::{Agent, AgentKind, AgentStatus};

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

    fn exec(store: &Store, sql: &str, params: &[&dyn rusqlite::ToSql]) {
        store.with_connection(|c| c.execute(sql, params)).unwrap();
    }

    fn scalar<T: rusqlite::types::FromSql>(
        store: &Store,
        sql: &str,
        params: &[&dyn rusqlite::ToSql],
    ) -> T {
        store
            .with_connection(|c| c.query_row(sql, params, |r| r.get(0)))
            .unwrap()
    }

    fn add_visible_approval(store: &Store, session: &str, now: &str) {
        exec(
            store,
            "INSERT INTO session_events(session_id,ordinal,payload_json,created_at)
             VALUES(?1,1,json_object('kind','approval_request','summary','Run tests'),?2)",
            &[&session, &now],
        )
    }

    #[test]
    fn obligation_requires_a_visible_current_ask() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        exec(
            &store,
            "INSERT INTO sessions(id,workspace_key,workspace,title,status,created_at,updated_at)
             VALUES('visible','wk','/tmp','Run tests','waiting_for_input',?1,?1),
                   ('hidden','wk','/tmp','Hidden approval','waiting_for_input',?1,?1)",
            &[&now],
        );
        assert_eq!(store.project_obligations(now).unwrap().opened, 0);
        add_visible_approval(&store, "visible", now);
        let projected = store.project_obligations(now).unwrap();
        assert_eq!(projected.opened, 1);
        assert!(crate::serve::agent_now::visible_session_ask(&store, "hidden").is_none());
        assert!(crate::serve::agent_now::visible_session_ask(&store, "visible").is_some());
        let items = store.list_obligations(None, 10).unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].reference, "visible");
        assert_eq!(items[0].next_check_at, "2026-12-15T10:10:00Z");
        assert!(store.obligation_gaps().unwrap().is_healthy());

        exec(
            &store,
            "DELETE FROM session_events WHERE session_id='visible'",
            &[],
        );
        assert_eq!(store.project_obligations(now).unwrap().settled, 1);
        assert!(store.list_obligations(None, 10).unwrap().is_empty());
        let reason: String = scalar(
            &store,
            "SELECT settled_via FROM open_threads WHERE kind='question' AND ref='visible'",
            &[],
        );
        assert_eq!(reason, "not_visible");
    }

    #[test]
    fn projects_sources_and_settles_them() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let mut task = Task::dispatched_to(
            "task-1".into(),
            "sess-1".into(),
            "fix the thing".into(),
            "desc".into(),
            vec![],
            HandoffMode::Resume,
            "agent",
            "creator",
            now.into(),
        );
        task.last_progress_at = Some(now.into());
        store.create_task(&task).unwrap();
        store.create_agent(&worker("w1")).unwrap();
        store
            .add_task_agent_full("task-1", "w1", "implementer", None, "", "active", now)
            .unwrap();

        let mut extra = serde_json::Map::new();
        extra.insert("kind".into(), serde_json::json!("question"));
        let event = store
            .send_direct_message_typed(
                ("agent", "a"),
                ("agent", "b"),
                "still on it?",
                "owed-1",
                now,
                None,
                None,
                None,
                extra,
            )
            .unwrap();

        exec(
            &store,
            "INSERT INTO sessions(id,workspace_key,workspace,title,status,created_at,updated_at) VALUES('sess-q','wk','/tmp','Waiting on you','waiting_for_input',?1,?1)",
            &[&now],
        );
        add_visible_approval(&store, "sess-q", now);

        let sync = store.project_obligations(now).unwrap();
        assert_eq!(
            sync,
            ObligationSync {
                opened: 3,
                refreshed: 0,
                settled: 0
            }
        );
        assert!(store.obligation_gaps().unwrap().is_healthy());

        let items = store.list_obligations(None, 10).unwrap();
        assert_eq!(items.len(), 3);
        let task_row = items.iter().find(|i| i.kind == "task").unwrap();
        assert_eq!(task_row.reference, "task-1");
        assert_eq!(task_row.owner, "w1");
        assert_eq!(task_row.thread_id.as_deref(), Some("task:task-1"));
        assert_eq!(task_row.next_check_at, "2026-12-15T10:20:00Z");
        assert_eq!(task_row.state, "open");
        let reply = items.iter().find(|i| i.kind == "owed_reply").unwrap();
        assert_eq!(reply.reference, format!("{}:b", event.event_id));
        assert_eq!(reply.owner, "b");
        assert_eq!(reply.title, "reply owed to a");
        assert_eq!(reply.next_check_at, "2026-12-15T10:20:00Z");
        let question = items.iter().find(|i| i.kind == "question").unwrap();
        assert_eq!(question.reference, "sess-q");
        assert_eq!(question.owner, "human");
        assert_eq!(question.title, "Waiting on you");
        assert_eq!(question.next_check_at, "2026-12-15T10:10:00Z");

        let again = store.project_obligations(now).unwrap();
        assert_eq!(again.opened, 0);
        assert_eq!(again.refreshed, 3);
        assert_eq!(again.settled, 0);
        assert!(store.obligation_gaps().unwrap().is_healthy());

        exec(
            &store,
            "UPDATE tasks SET status='done',completed_at=?1 WHERE id='task-1'",
            &[&now],
        );
        exec(
            &store,
            "UPDATE message_deliveries SET awaiting_reply=NULL WHERE event_id=?1",
            &[&event.event_id],
        );
        exec(
            &store,
            "UPDATE sessions SET status='idle' WHERE id='sess-q'",
            &[],
        );

        let settled = store.project_obligations("2026-12-15T11:00:00Z").unwrap();
        assert_eq!(settled.settled, 3);
        assert!(store.list_obligations(None, 10).unwrap().is_empty());
        assert!(store.obligation_gaps().unwrap().is_healthy());
        for (kind, via) in [
            ("task", "task_done"),
            ("owed_reply", "replied"),
            ("question", "answered"),
        ] {
            let got: Option<String> = store
                .with_connection(|c| {
                    c.query_row(
                        "SELECT settled_via FROM open_threads WHERE kind=?1 AND state='done'",
                        [kind],
                        |r| r.get(0),
                    )
                    .optional()
                })
                .unwrap();
            assert_eq!(got.as_deref(), Some(via));
        }

        exec(
            &store,
            "UPDATE tasks SET status='todo',completed_at=NULL WHERE id='task-1'",
            &[],
        );
        let reopened = store.project_obligations(now).unwrap();
        assert_eq!(reopened.opened, 0);
        assert_eq!(reopened.refreshed, 1);
        let row = store
            .with_connection(|c| {
                c.query_row(
                    "SELECT state,cycle,settled_via FROM open_threads WHERE kind='task' AND ref='task-1'",
                    [],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, Option<String>>(2)?)),
                )
            })
            .unwrap();
        assert_eq!(row, ("open".to_string(), 2, None));
        assert!(store.obligation_gaps().unwrap().is_healthy());
    }

    #[test]
    fn thread_rows_are_invisible_to_obligations_and_vice_versa() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let thread = store
            .track_open_thread("acra", "a real thread", None, None, None, now, "k1")
            .unwrap();

        exec(
            &store,
            "INSERT INTO sessions(id,workspace_key,workspace,title,status,created_at,updated_at) VALUES('sess-q','wk','/tmp',NULL,'waiting_for_input',?1,?1)",
            &[&now],
        );
        add_visible_approval(&store, "sess-q", now);
        let sync = store.project_obligations(now).unwrap();
        assert_eq!(sync.opened, 1);
        assert!(store.obligation_gaps().unwrap().is_healthy());

        let obligations = store.list_obligations(None, 10).unwrap();
        assert_eq!(obligations.len(), 1);
        assert_eq!(obligations[0].kind, "question");
        assert_ne!(obligations[0].id, thread.id);

        let due = store.due_open_threads("2027-01-01T00:00:00Z", 100).unwrap();
        assert!(due.iter().all(|i| i.id == thread.id));
        let listed = store.list_open_threads(None, None).unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, thread.id);
        assert_eq!(listed[0].state, "open");

        let kind: String = scalar(
            &store,
            "SELECT kind FROM open_threads WHERE id=?1",
            &[&thread.id],
        );
        assert_eq!(kind, "thread");
        let untouched: i64 = scalar(
            &store,
            "SELECT version FROM open_threads WHERE id=?1",
            &[&thread.id],
        );
        assert_eq!(untouched, thread.version);

        exec(
            &store,
            "UPDATE sessions SET status='idle' WHERE id='sess-q'",
            &[],
        );
        let settled = store.project_obligations(now).unwrap();
        assert_eq!(settled.settled, 1);
        let listed = store.list_open_threads(None, None).unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, thread.id);
        assert!(store.obligation_gaps().unwrap().is_healthy());
    }

    struct Room {
        store: Store,
        id: String,
    }

    impl Room {
        fn new() -> Self {
            let store = Store::open_in_memory().unwrap();
            for id in ["a", "b"] {
                store.create_agent(&worker(id)).unwrap();
            }
            let id = store
                .create_group(
                    "build",
                    ("human", "human"),
                    &["a".into(), "b".into()],
                    Some("a"),
                    "2026-12-15T09:00:00Z",
                )
                .unwrap()
                .id;
            store.project_obligations("2026-12-15T09:00:00Z").unwrap();
            Self { store, id }
        }

        fn post(
            &self,
            actor: (&str, &str),
            body: &str,
            to: Option<(&str, &str)>,
            at: &str,
        ) -> String {
            self.store
                .post_group_message_ex(
                    &self.id,
                    actor,
                    body,
                    &[],
                    to.map(|(id, _)| id),
                    &format!("{}:{body}:{at}", actor.1),
                    at,
                    to.map(|(_, stage)| serde_json::json!({ "reply_stage": stage })),
                )
                .unwrap()
                .event_id
        }

        fn ask(&self, body: &str, at: &str) -> String {
            self.post(("human", "human"), body, None, at)
        }

        fn sweep(&self, at: &str) -> AskSweep {
            self.store.project_obligations(at).unwrap();
            self.store.sweep_asks(at, false).unwrap()
        }

        fn missed(&self) -> Vec<(String, String)> {
            self.store
                .missed_items(None, None)
                .unwrap()
                .into_iter()
                .map(|i| (i.origin_message, i.reason))
                .collect()
        }

        fn checks(&self) -> Vec<(String, String)> {
            self.store
                .with_connection(|c| {
                    c.prepare(
                        "SELECT agent_id,id FROM desk_inbox WHERE kind='obligation' ORDER BY rowid",
                    )?
                    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                    .collect()
                })
                .unwrap()
        }
    }

    const QUIET: AskSweep = AskSweep {
        checks: 0,
        missed: 0,
    };

    #[test]
    fn an_ask_nobody_takes_on_shows_as_missed_without_waking_lead() {
        let room = Room::new();
        let ask = room.ask("where is the build?", "2026-12-15T10:00:00Z");
        room.post(("agent", "b"), "unrelated", None, "2026-12-15T10:01:00Z");
        assert_eq!(room.sweep("2026-12-15T10:29:00Z"), QUIET);
        assert_eq!(room.sweep("2026-12-15T10:30:00Z").missed, 1);
        assert_eq!(room.missed(), [(ask.clone(), "no_reply".to_string())]);
        assert!(room.checks().is_empty());

        room.post(
            ("agent", "a"),
            "Here it is.",
            Some((&ask, "answer")),
            "2026-12-15T11:00:00Z",
        );
        room.sweep("2026-12-15T11:01:00Z");
        assert!(room.missed().is_empty());
    }

    #[test]
    fn owed_results_reach_the_owner_in_one_check_then_the_app() {
        let room = Room::new();
        let mut asks = Vec::new();
        for (n, at) in ["2026-12-15T10:00:00Z", "2026-12-15T10:05:00Z"]
            .iter()
            .enumerate()
        {
            let ask = room.ask(&format!("ask {n}"), at);
            room.post(("agent", "a"), "On it.", Some((&ask, "status")), at);
            asks.push(ask);
        }
        assert_eq!(room.sweep("2026-12-15T22:04:00Z").checks, 1);
        // The second falls due inside the hour and waits for the next batch.
        assert_eq!(room.sweep("2026-12-15T22:06:00Z"), QUIET);
        assert_eq!(room.sweep("2026-12-15T23:05:00Z").checks, 1);
        assert_eq!(
            room.checks()
                .iter()
                .map(|c| c.0.as_str())
                .collect::<Vec<_>>(),
            ["a", "a"]
        );

        // Not shown to the desk yet, so it cannot have been ignored.
        assert_eq!(room.sweep("2026-12-16T00:05:00Z"), QUIET);
        exec(
            &room.store,
            "UPDATE desk_inbox SET delivered_at=?1",
            &[&"2026-12-16T00:06:00Z"],
        );
        assert_eq!(room.sweep("2026-12-16T02:00:00Z").missed, 2);
        assert_eq!(room.missed().len(), 2);

        room.post(
            ("agent", "a"),
            "Done.",
            Some((&asks[0], "answer")),
            "2026-12-16T02:10:00Z",
        );
        room.sweep("2026-12-16T02:11:00Z");
        assert_eq!(room.missed(), [(asks[1].clone(), "no_result".to_string())]);
    }

    #[test]
    fn quiet_hours_hold_a_check_and_a_result_cancels_it() {
        let room = Room::new();
        let ask = room.ask("compare the two", "2026-12-15T10:00:00Z");
        room.post(
            ("agent", "a"),
            "On it.",
            Some((&ask, "status")),
            "2026-12-15T10:01:00Z",
        );
        let due = "2026-12-15T22:30:00Z";
        room.store.project_obligations(due).unwrap();
        assert_eq!(room.store.sweep_asks(due, true).unwrap(), QUIET);
        assert_eq!(room.sweep(due).checks, 1);
        room.post(
            ("agent", "a"),
            "The first is faster.",
            None,
            "2026-12-15T22:31:00Z",
        );
        room.sweep("2026-12-15T22:32:00Z");
        let open: i64 = scalar(
            &room.store,
            "SELECT COUNT(*) FROM desk_inbox WHERE kind='obligation' AND resolved_at IS NULL",
            &[],
        );
        assert_eq!(open, 0, "the result withdraws the pending check");
    }

    #[test]
    fn a_dismissed_check_stays_closed_until_something_new_happens() {
        let room = Room::new();
        let ask = room.ask("nice work", "2026-12-15T10:00:00Z");
        room.post(("agent", "a"), "Thanks.", None, "2026-12-15T10:01:00Z");
        assert_eq!(room.sweep("2026-12-15T22:30:00Z").checks, 1);
        let (_, check) = room.checks().remove(0);
        room.store
            .resolve_desk_events("a", &[check], "noop", "2026-12-15T22:31:00Z")
            .unwrap();
        for at in ["2026-12-15T22:32:00Z", "2026-12-16T12:00:00Z"] {
            assert_eq!(room.sweep(at), QUIET);
        }
        assert!(room.missed().is_empty(), "{ask}");
        assert_eq!(room.checks().len(), 1);
    }

    #[test]
    fn a_live_task_defers_the_check_and_its_unsent_file_is_named() {
        let room = Room::new();
        let ask = room.ask("send me the build", "2026-12-15T10:00:00Z");
        let mut task = Task::dispatched_to(
            "task-1".into(),
            "sess-1".into(),
            "Build".into(),
            "desc".into(),
            vec![],
            HandoffMode::Resume,
            "agent",
            "a",
            "2026-12-15T10:02:00Z".into(),
        );
        task.last_progress_at = Some("2026-12-15T20:00:00Z".into());
        room.store.create_task(&task).unwrap();
        assert!(room.store.set_task_origin("task-1", "a", &ask).unwrap());
        assert_eq!(room.sweep("2026-12-15T23:00:00Z"), QUIET);
        exec(
            &room.store,
            "UPDATE tasks SET status='done',completed_at='2026-12-15T23:10:00Z',
               result_json='{\"artifacts\":[\"artifact:s/apk@1\"]}' WHERE id='task-1'",
            &[],
        );
        assert_eq!(room.sweep("2026-12-15T23:41:00Z").checks, 1);
        let summary: String = scalar(
            &room.store,
            "SELECT summary FROM desk_inbox WHERE kind='obligation'",
            &[],
        );
        assert!(summary.contains("file was not shared"), "{summary}");
    }

    #[test]
    fn messages_from_before_the_first_run_are_left_alone() {
        let store = Store::open_in_memory().unwrap();
        store.create_agent(&worker("a")).unwrap();
        let at = "2026-12-14T10:00:00Z";
        let g = store
            .create_group("old", ("human", "human"), &["a".into()], Some("a"), at)
            .unwrap();
        store
            .post_group_message(&g.id, ("human", "human"), "old", &[], None, "old", at)
            .unwrap();
        for now in ["2026-12-15T10:00:00Z", "2026-12-15T12:00:00Z"] {
            assert_eq!(store.project_obligations(now).unwrap().opened, 0);
        }
    }
}
