//! Gated Open Thread attention delivery.
//!
//! This module is intentionally separate from `serve/attention.rs`: that file
//! coordinates ambient interruptions, while this one selects queued Open
//! Threads and commits their user-facing asks atomically.

use chrono::{DateTime, Duration, Utc};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};

use super::loose_ends::{OpenThread, SELECT, row};
use super::types::CoordinationEvent;
use super::{LOCAL_HUMAN_ID, Store, StoreError, direct_thread_id};
use crate::mission_autonomy::AutonomySettings;

pub const RUNG_FIRST: &str = "first";
pub const RUNG_REMINDER: &str = "reminder";
const MAX_ITEMS_PER_POST: usize = 5;
const MAX_POSTS_PER_DAY: i64 = 3;
const RETRY_ROUTE_AFTER_HOURS: i64 = 1;
const UNDELIVERABLE_AFTER_DAYS: i64 = 7;

#[cfg(test)]
thread_local! {
    static CRASH_BEFORE_COMMIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static CRASH_AFTER_COMMIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static CRASH_BEFORE_NOTIFY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static CRASH_AFTER_NOTIFY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
fn injected(flag: &std::cell::Cell<bool>) -> bool {
    flag.replace(false)
}

#[cfg(test)]
pub(crate) fn crash_before_commit_once() {
    CRASH_BEFORE_COMMIT.with(|flag| flag.set(true));
}

#[cfg(test)]
pub(crate) fn crash_after_commit_once() {
    CRASH_AFTER_COMMIT.with(|flag| flag.set(true));
}

#[cfg(test)]
pub(crate) fn crash_before_notify_once() {
    CRASH_BEFORE_NOTIFY.with(|flag| flag.set(true));
}

#[cfg(test)]
pub(crate) fn crash_after_notify_once() {
    CRASH_AFTER_NOTIFY.with(|flag| flag.set(true));
}

/// One committed attention post and the event it wrote. The post row is the
/// recovery boundary: after commit, notification may be retried, but the board
/// event is never posted again.
#[derive(Debug, Clone)]
pub struct AttentionPost {
    pub post_key: String,
    pub owner: String,
    pub thread_id: String,
    pub event: CoordinationEvent,
}

fn stamp(now: DateTime<Utc>) -> String {
    now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn owner_allowed(settings: &AutonomySettings, owner: &str) -> bool {
    settings
        .open_thread_post_agents
        .iter()
        .any(|allowed| allowed == "*" || allowed == owner)
}

fn local_day(settings: &AutonomySettings, now: DateTime<Utc>) -> String {
    now.with_timezone(&crate::mission_autonomy::offset_or_local(
        settings.utc_offset_minutes,
    ))
    .date_naive()
    .to_string()
}

fn clean_title(raw: &str) -> String {
    let clean = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    match clean.char_indices().nth(90) {
        Some((cut, _)) => format!("{}…", &clean[..cut]),
        None => clean,
    }
}

fn post_body(items: &[&OpenThread]) -> String {
    items
        .iter()
        .map(|item| {
            format!(
                "• {} [msg:{}]",
                clean_title(&item.title),
                item.origin_message.as_deref().unwrap_or("")
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn emit_item_change(id: &str, version: i64, cycle: i64) {
    crate::session::emit_device_event(json!({
        "kind": "open_thread",
        "id": id,
        "version": version,
        "cycle": cycle,
    }));
}

fn parse_time(raw: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw)
        .ok()
        .map(|at| at.with_timezone(&Utc))
}

fn insert_change_tx(
    tx: &rusqlite::Transaction<'_>,
    item: &OpenThread,
    version: i64,
    action: &str,
    now: &str,
    key: String,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,'system',?4,?5,?6)",
        params![item.id, version, item.cycle, action, now, key],
    )?;
    Ok(())
}

/// Why this candidate cannot currently be posted, or `None` when its exact
/// origin audience is still legal.
fn route_problem_tx(
    tx: &rusqlite::Transaction<'_>,
    item: &OpenThread,
) -> rusqlite::Result<Option<&'static str>> {
    let Some(origin) = item.origin_message.as_deref() else {
        return Ok(Some("originless"));
    };
    let Some(thread) = item.thread_id.as_deref() else {
        return Ok(Some("originless"));
    };
    human_origin_problem(tx, &item.owner, origin, thread)
}

/// Shared audience check for a desk carrying a question back to an original human conversation.
pub(super) fn human_origin_problem(
    tx: &rusqlite::Connection,
    owner: &str,
    origin: &str,
    thread: &str,
) -> rusqlite::Result<Option<&'static str>> {
    let origin_row: Option<(String, String)> = tx
        .query_row(
            "SELECT thread_id,payload_json FROM board_events WHERE event_id=?1",
            [origin],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((origin_thread, origin_payload)) = origin_row else {
        return Ok(Some("origin_missing"));
    };
    if origin_thread != thread {
        return Ok(Some("origin_thread_mismatch"));
    }
    let origin_payload: Value = serde_json::from_str(&origin_payload).unwrap_or_default();
    if super::unsend::is_unsent(&origin_payload) {
        return Ok(Some("origin_unsent"));
    }

    let scope: Option<String> = tx
        .query_row(
            "SELECT scope FROM board_threads WHERE id=?1",
            [thread],
            |r| r.get(0),
        )
        .optional()?;
    match scope.as_deref() {
        Some("direct") => {
            let expected = direct_thread_id(("agent", owner), ("human", LOCAL_HUMAN_ID));
            if thread != expected {
                return Ok(Some("dm_counterpart_invalid"));
            }
            for (kind, id) in [("agent", owner), ("human", LOCAL_HUMAN_ID)] {
                let present: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM board_participants WHERE thread_id=?1 AND actor_kind=?2 AND actor_id=?3)",
                    params![thread, kind, id],
                    |r| r.get(0),
                )?;
                if !present {
                    return Ok(Some("dm_counterpart_invalid"));
                }
            }
            Ok(None)
        }
        Some("group") => {
            let archived: Option<String> = tx
                .query_row(
                    "SELECT archived_at FROM group_meta WHERE thread_id=?1",
                    [thread],
                    |r| r.get(0),
                )
                .optional()?
                .flatten();
            if archived.is_some() {
                return Ok(Some("group_archived"));
            }
            for (kind, id) in [("agent", owner), ("human", "human")] {
                let present: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM board_participants WHERE thread_id=?1 AND actor_kind=?2 AND actor_id=?3)",
                    params![thread, kind, id],
                    |r| r.get(0),
                )?;
                if !present {
                    return Ok(Some(if kind == "agent" {
                        "owner_not_in_group"
                    } else {
                        "human_not_in_group"
                    }));
                }
            }
            Ok(None)
        }
        _ => Ok(Some("unsupported_thread")),
    }
}

fn mark_route_blocked_tx(
    tx: &rusqlite::Transaction<'_>,
    item: &OpenThread,
    problem: &str,
    now: DateTime<Utc>,
) -> rusqlite::Result<Option<(String, i64, i64)>> {
    let now_s = stamp(now);
    let queued_start = item
        .queued_at
        .as_deref()
        .and_then(parse_time)
        .unwrap_or(now);
    let new_version = item.version + 1;
    if now - queued_start >= Duration::days(UNDELIVERABLE_AFTER_DAYS) {
        let changed = tx.execute(
            "UPDATE open_threads SET state='dormant',phase='off',park_reason='undeliverable',
               next_attempt_at=NULL,version=?2,updated_at=?3
             WHERE id=?1 AND version=?4",
            params![item.id, new_version, now_s, item.version],
        )?;
        if changed == 1 {
            insert_change_tx(
                tx,
                item,
                new_version,
                "attention_undeliverable",
                &now_s,
                format!("attention-undeliverable:{}:{new_version}", item.id),
            )?;
            return Ok(Some((item.id.clone(), new_version, item.cycle)));
        }
        return Ok(None);
    }
    let retry = stamp(now + Duration::hours(RETRY_ROUTE_AFTER_HOURS));
    let phase = if item.state == "open" {
        "unroutable"
    } else {
        item.phase.as_str()
    };
    let changed = tx.execute(
        "UPDATE open_threads SET phase=?2,park_reason=?3,next_attempt_at=?4,version=?5,updated_at=?6
         WHERE id=?1 AND version=?7",
        params![
            item.id,
            phase,
            problem,
            retry,
            new_version,
            now_s,
            item.version
        ],
    )?;
    if changed == 1 {
        insert_change_tx(
            tx,
            item,
            new_version,
            "attention_route_blocked",
            &now_s,
            format!("attention-route-blocked:{}:{new_version}", item.id),
        )?;
        return Ok(Some((item.id.clone(), new_version, item.cycle)));
    }
    Ok(None)
}

fn rung_for_tx(
    tx: &rusqlite::Transaction<'_>,
    item: &OpenThread,
) -> rusqlite::Result<Option<&'static str>> {
    if item.chases >= 2 {
        return Ok(None);
    }
    let first_exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM attention_items WHERE kind='open_thread' AND item_id=?1 AND cycle=?2 AND rung=?3)",
        params![item.id, item.cycle, RUNG_FIRST],
        |r| r.get(0),
    )?;
    let reminder_exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM attention_items WHERE kind='open_thread' AND item_id=?1 AND cycle=?2 AND rung=?3)",
        params![item.id, item.cycle, RUNG_REMINDER],
        |r| r.get(0),
    )?;
    let open_queue = item.state == "open" && matches!(item.phase.as_str(), "queued" | "unroutable");
    let reminder_queue = item.state == "asked" && item.phase == "reminder_queued";
    if open_queue && !first_exists {
        return Ok(Some(RUNG_FIRST));
    }
    if (open_queue || reminder_queue) && first_exists && !reminder_exists {
        return Ok(Some(RUNG_REMINDER));
    }
    Ok(None)
}

fn candidate_matches(seed: &OpenThread, item: &OpenThread) -> bool {
    item.owner == seed.owner && item.thread_id == seed.thread_id
}

struct ValidItem {
    item: OpenThread,
    rung: &'static str,
    new_version: i64,
}

enum CommitOutcome {
    Posted(Box<AttentionPost>),
    Skipped,
}

#[allow(clippy::too_many_arguments)]
fn commit_post(
    store: &Store,
    seed: &OpenThread,
    batch: &[OpenThread],
    settings: &AutonomySettings,
    local_day: &str,
    now: DateTime<Utc>,
) -> Result<CommitOutcome, StoreError> {
    let now_s = stamp(now);
    let chase_due = stamp(now + Duration::hours(72));
    let mut route_changes = Vec::new();
    let outcome = store.with_connection(|conn| {
        let tx = conn.unchecked_transaction()?;
        let mut valid = Vec::new();
        for candidate in batch {
            let fresh: Option<OpenThread> = tx
                .query_row(
                    &format!("{SELECT} WHERE id=?1 AND kind='thread'"),
                    [&candidate.id],
                    row,
                )
                .optional()?;
            let Some(item) = fresh else { continue };
            if item.version != candidate.version
                || item.state != candidate.state
                || item.phase != candidate.phase
                || !owner_allowed(settings, &item.owner)
            {
                continue;
            }
            if item
                .next_attempt_at
                .as_deref()
                .is_some_and(|at| at > now_s.as_str())
            {
                continue;
            }
            let Some(rung) = rung_for_tx(&tx, &item)? else { continue };
            if let Some(problem) = route_problem_tx(&tx, &item)? {
                if let Some(change) = mark_route_blocked_tx(&tx, &item, problem, now)? {
                    route_changes.push(change);
                }
                continue;
            }
            valid.push(ValidItem {
                new_version: item.version + 1,
                item,
                rung,
            });
        }
        if valid.is_empty() {
            tx.commit()?;
            return Ok(CommitOutcome::Skipped);
        }

        let owner_posted: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM attention_posts WHERE local_day=?1 AND owner=?2)",
            params![local_day, seed.owner],
            |r| r.get(0),
        )?;
        if owner_posted {
            tx.commit()?;
            return Ok(CommitOutcome::Skipped);
        }
        let used_slots: Vec<i64> = {
            let mut q = tx.prepare("SELECT slot FROM attention_posts WHERE local_day=?1")?;
            q.query_map([local_day], |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?
        };
        let Some(slot) = (1..=MAX_POSTS_PER_DAY).find(|slot| !used_slots.contains(slot)) else {
            tx.commit()?;
            return Ok(CommitOutcome::Skipped);
        };

        let post_key = format!("open-thread:{local_day}:{slot}");
        let event_id = format!("attention-event:{local_day}:{slot}");
        let notify_key = format!("attention:{post_key}");
        let refs: Vec<&OpenThread> = valid.iter().map(|v| &v.item).collect();
        let body = post_body(&refs);
        let thread_id = seed.thread_id.clone().unwrap_or_default();
        let open_threads = valid
            .iter()
            .map(|v| {
                json!({
                    "id": v.item.id,
                    "cycle": v.item.cycle,
                    "version": v.new_version,
                    "origin_message": v.item.origin_message,
                    "title": clean_title(&v.item.title),
                    "thread_id": v.item.thread_id,
                })
            })
            .collect::<Vec<_>>();
        let mut extra = serde_json::Map::new();
        extra.insert("kind".into(), json!("attention_post"));
        extra.insert("attention_post".into(), json!(post_key));
        extra.insert(
            "open_threads".into(),
            json!({"v": 1, "items": open_threads}),
        );
        extra.insert(
            "loose_ids".into(),
            json!(valid.iter().map(|v| v.item.id.as_str()).collect::<Vec<_>>()),
        );
        extra.insert("notify_key".into(), json!(notify_key));
        extra.insert("channel".into(), json!("chat"));

        tx.execute(
            "INSERT INTO attention_posts(post_key,local_day,slot,owner,thread_id,status,event_id,created_at)
             VALUES(?1,?2,?3,?4,?5,'committed',?6,?7)",
            params![post_key, local_day, slot, seed.owner, thread_id, event_id, now_s],
        )?;
        for v in &valid {
            tx.execute(
                "INSERT INTO attention_items(post_key,kind,item_id,cycle,rung,posted_version)
                 VALUES(?1,'open_thread',?2,?3,?4,?5)",
                params![post_key, v.item.id, v.item.cycle, v.rung, v.new_version],
            )?;
        }

        let scope: Option<String> = tx
            .query_row(
                "SELECT scope FROM board_threads WHERE id=?1",
                [&thread_id],
                |r| r.get(0),
            )
            .optional()?;
        let event = match scope.as_deref() {
            Some("direct") => super::direct::append_attention_direct_tx(
                &tx,
                ("agent", &seed.owner),
                ("human", LOCAL_HUMAN_ID),
                &thread_id,
                &body,
                &event_id,
                &format!("attention:{post_key}"),
                &now_s,
                extra,
            )?,
            Some("group") => super::groups::append_attention_group_tx(
                &tx,
                &thread_id,
                ("agent", &seed.owner),
                &body,
                &event_id,
                &format!("attention:{post_key}"),
                &now_s,
                extra,
            )?,
            _ => return Err(rusqlite::Error::InvalidQuery),
        };

        for v in &valid {
            let chases = if v.rung == RUNG_FIRST { 1 } else { 2 };
            let changed = tx.execute(
                "UPDATE open_threads SET state='asked',phase='waiting',chases=?2,asked_message=?3,asked_at=?4,
                   chase_due_at=?5,queued_at=NULL,next_attempt_at=NULL,park_reason=NULL,version=?6,updated_at=?4
                 WHERE id=?1 AND version=?7 AND kind='thread'",
                params![
                    v.item.id,
                    chases,
                    event.event_id,
                    now_s,
                    chase_due,
                    v.new_version,
                    v.item.version
                ],
            )?;
            if changed != 1 {
                return Err(rusqlite::Error::QueryReturnedNoRows);
            }
            insert_change_tx(
                &tx,
                &v.item,
                v.new_version,
                if v.rung == RUNG_FIRST {
                    "attention_asked"
                } else {
                    "attention_reminder"
                },
                &now_s,
                format!("attention:{post_key}:{}:{}", v.item.id, v.rung),
            )?;
        }

        #[cfg(test)]
        if CRASH_BEFORE_COMMIT.with(injected) {
            return Err(rusqlite::Error::InvalidQuery);
        }
        tx.commit()?;
        #[cfg(test)]
        if CRASH_AFTER_COMMIT.with(injected) {
            return Err(rusqlite::Error::InvalidQuery);
        }
        Ok(CommitOutcome::Posted(Box::new(AttentionPost {
            post_key,
            owner: seed.owner.clone(),
            thread_id,
            event,
        })))
    })?;
    for (id, version, cycle) in route_changes {
        emit_item_change(&id, version, cycle);
    }
    Ok(outcome)
}

fn load_candidates(
    store: &Store,
    now_s: &str,
    local_day: &str,
    allowed: &[String],
    skipped: &std::collections::HashSet<String>,
) -> Result<Vec<OpenThread>, StoreError> {
    // Apply eligibility before the bounded read. Otherwise the same 100
    // disabled or already-served items can keep another owner out indefinitely.
    let allowed = json!(allowed).to_string();
    let skipped = json!(skipped).to_string();
    store.with_connection(|conn| {
        let mut q = conn.prepare(&format!(
            "{SELECT} WHERE kind='thread'
               AND ((state='open' AND phase IN ('queued','unroutable'))
                    OR (state='asked' AND phase='reminder_queued'))
               AND (next_attempt_at IS NULL OR next_attempt_at<=?1)
               AND EXISTS (SELECT 1 FROM json_each(?2)
                           WHERE value='*' OR value=open_threads.owner)
               AND NOT EXISTS (SELECT 1 FROM attention_posts p
                               WHERE p.local_day=?3 AND p.owner=open_threads.owner)
               AND NOT EXISTS (SELECT 1 FROM json_each(?4) WHERE value=open_threads.id)
               AND chases < 2
               AND NOT EXISTS (
                   SELECT 1 FROM attention_items i
                   WHERE i.kind='open_thread' AND i.item_id=open_threads.id
                     AND i.cycle=open_threads.cycle AND i.rung='reminder')
               AND (state='open' OR EXISTS (
                   SELECT 1 FROM attention_items i
                   WHERE i.kind='open_thread' AND i.item_id=open_threads.id
                     AND i.cycle=open_threads.cycle AND i.rung='first'))
             ORDER BY COALESCE(queued_at,next_attempt_at,next_check_at),id LIMIT 100"
        ))?;
        q.query_map(params![now_s, allowed, local_day, skipped], row)?
            .collect()
    })
}

fn advance_ladder(store: &Store, now: DateTime<Utc>) -> Result<(), StoreError> {
    let now_s = stamp(now);
    let due: Vec<OpenThread> = store.with_connection(|conn| {
        let mut q = conn.prepare(&format!(
            "{SELECT} WHERE kind='thread' AND state='asked' AND phase='waiting'
               AND chase_due_at IS NOT NULL AND chase_due_at<=?1 ORDER BY chase_due_at,id LIMIT 100"
        ))?;
        q.query_map([&now_s], row)?.collect()
    })?;
    for item in due {
        let mut committed_change = None;
        store.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let fresh: Option<OpenThread> = tx
                .query_row(
                    &format!("{SELECT} WHERE id=?1 AND kind='thread'"),
                    [&item.id],
                    row,
                )
                .optional()?;
            let Some(item) = fresh else {
                tx.commit()?;
                return Ok(());
            };
            if item.state != "asked" || item.phase != "waiting" {
                tx.commit()?;
                return Ok(());
            }
            let new_version = item.version + 1;
            if item.chases < 2 {
                let changed = tx.execute(
                    "UPDATE open_threads SET phase='reminder_queued',chase_due_at=NULL,queued_at=?2,next_attempt_at=?2,
                       version=?3,updated_at=?2
                     WHERE id=?1 AND version=?4",
                    params![item.id, now_s, new_version, item.version],
                )?;
                if changed == 1 {
                    insert_change_tx(
                        &tx,
                        &item,
                        new_version,
                        "attention_reminder_queued",
                        &now_s,
                        format!("attention-reminder-queue:{}:{new_version}", item.id),
                    )?;
                    committed_change = Some((item.id.clone(), new_version, item.cycle));
                }
            } else {
                let changed = tx.execute(
                    "UPDATE open_threads SET state='dormant',phase='off',park_reason='unanswered',
                       chase_due_at=NULL,next_attempt_at=NULL,version=?2,updated_at=?3
                     WHERE id=?1 AND version=?4",
                    params![item.id, new_version, now_s, item.version],
                )?;
                if changed == 1 {
                    insert_change_tx(
                        &tx,
                        &item,
                        new_version,
                        "attention_unanswered",
                        &now_s,
                        format!("attention-unanswered:{}:{new_version}", item.id),
                    )?;
                    committed_change = Some((item.id.clone(), new_version, item.cycle));
                }
            }
            tx.commit()
        })?;
        if let Some((id, version, cycle)) = committed_change {
            emit_item_change(&id, version, cycle);
        }
    }
    Ok(())
}

impl Store {
    /// Commit due Open Thread attention posts within the daily budget. The
    /// rollout is fail-closed: the boolean and the owner allowlist must both
    /// allow delivery, and quiet/on-call stops posting before selection.
    pub fn dispatch_open_thread_attention(
        &self,
        now: DateTime<Utc>,
        settings: &AutonomySettings,
        on_call: bool,
    ) -> Result<Vec<AttentionPost>, StoreError> {
        if !settings.open_thread_posts {
            return Ok(Vec::new());
        }
        let quiet = crate::mission_autonomy::quiet_at(
            settings.quiet_start.as_deref(),
            settings.quiet_end.as_deref(),
            crate::mission_autonomy::offset_or_local(settings.utc_offset_minutes),
            now,
        );
        if quiet || on_call {
            return Ok(Vec::new());
        }
        advance_ladder(self, now)?;
        let day = local_day(settings, now);
        let now_s = stamp(now);
        let existing_posts: i64 = self.with_connection(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM attention_posts WHERE local_day=?1",
                [&day],
                |r| r.get(0),
            )
        })?;
        let budget = (MAX_POSTS_PER_DAY - existing_posts).max(0) as usize;
        if budget == 0 {
            return Ok(Vec::new());
        }

        let mut posts = Vec::new();
        let mut skipped_seeds = std::collections::HashSet::new();
        while posts.len() < budget {
            let candidates = load_candidates(
                self,
                &now_s,
                &day,
                &settings.open_thread_post_agents,
                &skipped_seeds,
            )?;
            let Some(seed) = candidates.first().cloned() else {
                break;
            };
            let batch = candidates
                .iter()
                .filter(|item| candidate_matches(&seed, item))
                .take(MAX_ITEMS_PER_POST)
                .cloned()
                .collect::<Vec<_>>();
            match commit_post(self, &seed, &batch, settings, &day, now)? {
                CommitOutcome::Posted(post) => posts.push(*post),
                CommitOutcome::Skipped => {
                    skipped_seeds.insert(seed.id.clone());
                }
            }
        }
        Ok(posts)
    }

    /// Committed posts whose notification decision never recorded completion.
    pub fn attention_posts_pending_notify(&self) -> Result<Vec<AttentionPost>, StoreError> {
        let rows: Vec<(String, String, String, String)> = self.with_connection(|conn| {
            let mut q = conn.prepare(
                "SELECT post_key,owner,thread_id,event_id FROM attention_posts
                 WHERE status='committed' ORDER BY created_at,post_key LIMIT 20",
            )?;
            q.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
                .collect()
        })?;
        let mut out = Vec::new();
        for (post_key, owner, thread_id, event_id) in rows {
            if let Some(event) = self.event_by_id(&event_id)? {
                out.push(AttentionPost {
                    post_key,
                    owner,
                    thread_id,
                    event,
                });
            }
        }
        Ok(out)
    }

    pub fn mark_attention_post_notified(
        &self,
        post_key: &str,
        now: &str,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE attention_posts SET status='notified',sent_at=?2 WHERE post_key=?1 AND status='committed'",
                params![post_key, now],
            )?;
            Ok(())
        })
    }

    /// Open Thread asks that belong on the user's badge: one per asked item,
    /// only once its post is committed or notified. Unrelated messages do not
    /// clear these; a decision or binding transition changes the item state.
    pub fn open_thread_needs_you_count(&self, owner: &str) -> Result<u64, StoreError> {
        Ok(self.open_thread_needs_you(owner)?.len() as u64)
    }

    /// Item ID, actual attention post event ID, and its chat thread.
    pub(crate) fn open_thread_needs_you(
        &self,
        owner: &str,
    ) -> Result<Vec<(String, String, String)>, StoreError> {
        self.with_read_connection(|conn| {
            let mut q = conn.prepare(
                "SELECT DISTINCT ot.id, ap.event_id, ap.thread_id
                 FROM open_threads ot
                 JOIN attention_posts ap ON ap.event_id=ot.asked_message
                 JOIN board_events e ON e.event_id=ap.event_id
                 WHERE ot.kind='thread' AND ot.owner=?1 AND ot.state='asked'
                   AND ot.phase IN ('waiting','reminder_queued')
                   AND ot.action_requested=0
                   AND ap.status IN ('committed','notified')
                   AND json_extract(e.payload_json, '$.unsent') IS NULL
                   AND (ap.thread_id LIKE '%|human:local'
                        OR ap.thread_id LIKE 'direct:human:local|%'
                        OR EXISTS(SELECT 1 FROM board_participants bp
                            WHERE bp.thread_id=ap.thread_id AND bp.actor_kind='human'))
                 ORDER BY ot.asked_at DESC,ot.id",
            )?;
            q.query_map([owner], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect()
        })
    }
}

/// Send or hold the one push belonging to a committed post. The notify key is
/// deterministic, so a crash after emission but before the post is marked cannot
/// invent a second push identity; recovery uses the same key and never reposts.
pub fn notify_attention_post_at(
    store: &Store,
    post: &AttentionPost,
    now: DateTime<Utc>,
) -> Result<(), StoreError> {
    #[cfg(test)]
    if CRASH_BEFORE_NOTIFY.with(injected) {
        return Err(StoreError::InvalidInput(
            "injected crash before notify".into(),
        ));
    }
    let state = crate::mission_autonomy::load_from(store);
    let quiet = crate::mission_autonomy::quiet_at(
        state.settings.quiet_start.as_deref(),
        state.settings.quiet_end.as_deref(),
        crate::mission_autonomy::offset_or_local(state.settings.utc_offset_minutes),
        now,
    );
    let on_call = state
        .user_call
        .as_ref()
        .is_some_and(|call| call.until > now.timestamp());
    let body = post
        .event
        .payload
        .get("body")
        .and_then(Value::as_str)
        .unwrap_or("Open Threads need you");
    let title = format!("Open Threads from {}", post.owner);
    let key = format!("attention:{}", post.post_key);
    let reach = super::reach::load(store, &post.owner);
    let decision =
        super::reach::decide(&reach, super::reach::Kind::Question, quiet, on_call, false);
    let ping_kind = super::reach::Kind::Question.ping_kind(false);
    if decision.held.contains(&super::reach::Channel::Push) {
        let _ = crate::mission_autonomy::hold_ping_in(
            store,
            &post.owner,
            &title,
            body,
            ping_kind,
            Some(&key),
        );
    } else if decision.used.contains(&super::reach::Channel::Push) {
        let _ = crate::mission_autonomy::send_ping_in(
            store,
            &post.owner,
            &title,
            body,
            ping_kind,
            false,
            Some(&key),
        );
    }
    #[cfg(test)]
    if CRASH_AFTER_NOTIFY.with(injected) {
        return Err(StoreError::InvalidInput(
            "injected crash after notify before mark".into(),
        ));
    }
    store.mark_attention_post_notified(&post.post_key, &stamp(now))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::desk_inbox::NewDeskEvent;
    use crate::coordination::loose_ends::{DecideError, DecideOutcome, OpenThreadDecision};
    use crate::coordination::types::{Agent, AgentKind, AgentStatus};
    use crate::coordination::{HandoffMode, Task, TaskStatus};
    use crate::mission_autonomy::{AutonomyState, save_to};

    fn at(raw: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(raw).unwrap().to_utc()
    }

    fn settings(agents: &[&str]) -> AutonomySettings {
        AutonomySettings {
            open_thread_posts: true,
            open_thread_post_agents: agents.iter().map(|a| (*a).to_string()).collect(),
            quiet_start: None,
            quiet_end: None,
            ..Default::default()
        }
    }

    fn make_agent(store: &Store, id: &str) {
        if store.get_agent(id).unwrap().is_some() {
            return;
        }
        store
            .create_agent(&Agent {
                id: id.into(),
                display_name: id.into(),
                handle: id.into(),
                kind: AgentKind::Worker,
                status: AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
    }

    fn refresh(store: &Store, id: &str) -> OpenThread {
        store
            .with_connection(|c| {
                c.query_row(
                    &format!("{SELECT} WHERE id=?1 AND kind='thread'"),
                    [id],
                    row,
                )
            })
            .unwrap()
    }

    fn scalar_i64(store: &Store, sql: &str) -> i64 {
        store
            .with_connection(|c| c.query_row(sql, [], |r| r.get(0)))
            .unwrap()
    }

    fn queue_item(store: &Store, item_id: &str, queued_at: &str) {
        store
            .with_connection(|c| {
                c.execute(
                    "UPDATE open_threads SET state='open',phase='queued',queued_at=?2,next_attempt_at=NULL WHERE id=?1",
                    params![item_id, queued_at],
                )?;
                Ok(())
            })
            .unwrap();
    }

    fn dm_origin(store: &Store, owner: &str, key: &str, created: &str) -> (String, String) {
        make_agent(store, owner);
        let event = store
            .send_direct_message_typed(
                ("human", LOCAL_HUMAN_ID),
                ("agent", owner),
                "please follow up on this",
                key,
                created,
                None,
                None,
                None,
                serde_json::Map::new(),
            )
            .unwrap();
        (event.event_id.clone(), event.thread_id)
    }

    fn queued_dm_item(
        store: &Store,
        owner: &str,
        title: &str,
        key: &str,
        created: &str,
        queued_at: &str,
    ) -> OpenThread {
        let (origin, thread) = dm_origin(store, owner, &format!("origin-{key}"), created);
        let item = store
            .track_open_thread(
                owner,
                title,
                None,
                Some(&origin),
                Some(&thread),
                created,
                key,
            )
            .unwrap();
        queue_item(store, &item.id, queued_at);
        refresh(store, &item.id)
    }

    fn group_origin(
        store: &Store,
        owner: &str,
        title: &str,
        key: &str,
        created: &str,
    ) -> (String, String) {
        make_agent(store, owner);
        make_agent(store, &format!("{owner}-peer"));
        let group = store
            .create_group(
                title,
                ("human", "human"),
                &[owner.to_string(), format!("{owner}-peer")],
                Some(owner),
                created,
            )
            .unwrap();
        let event = store
            .post_group_message(
                &group.id,
                ("human", "human"),
                "please follow up on this",
                &[],
                None,
                key,
                created,
            )
            .unwrap();
        (event.event_id.clone(), group.id)
    }

    fn queued_group_item(
        store: &Store,
        owner: &str,
        group_title: &str,
        item_title: &str,
        key: &str,
        created: &str,
        queued_at: &str,
    ) -> (OpenThread, String) {
        let (origin, thread) =
            group_origin(store, owner, group_title, &format!("origin-{key}"), created);
        let item = store
            .track_open_thread(
                owner,
                item_title,
                None,
                Some(&origin),
                Some(&thread),
                created,
                key,
            )
            .unwrap();
        queue_item(store, &item.id, queued_at);
        (refresh(store, &item.id), thread)
    }

    #[test]
    fn dispatch_commits_direct_post_delivery_and_item_transition_atomically() {
        let store = Store::open_in_memory().unwrap();
        let created = "2026-12-15T10:00:00Z";
        let item = queued_dm_item(
            &store,
            "acra",
            "unsafe\n<title>\u{7}",
            "item-1",
            created,
            created,
        );
        let posts = store
            .dispatch_open_thread_attention(at("2026-12-15T12:00:00Z"), &settings(&["acra"]), false)
            .unwrap();
        assert_eq!(posts.len(), 1);
        let post = &posts[0];
        assert_eq!(post.owner, "acra");
        assert_eq!(post.event.payload["kind"], "attention_post");
        assert_eq!(post.event.payload["attention_post"], post.post_key);
        assert_eq!(
            post.event.payload["notify_key"],
            format!("attention:{}", post.post_key)
        );
        assert_eq!(post.event.payload["open_threads"]["v"], 1);
        let open_threads = post.event.payload["open_threads"]["items"]
            .as_array()
            .unwrap();
        assert_eq!(open_threads.len(), 1);
        assert_eq!(
            post.event.payload["loose_ids"],
            serde_json::json!([item.id])
        );
        assert_eq!(open_threads[0]["id"], item.id);
        assert_eq!(open_threads[0]["title"], "unsafe <title>");
        assert_eq!(
            open_threads[0]["origin_message"],
            item.origin_message.unwrap()
        );
        let body = post.event.payload["body"].as_str().unwrap();
        assert!(body.contains("unsafe <title>"), "{body}");
        assert!(!body.contains("\n\u{7}"));

        let after = refresh(&store, &item.id);
        assert_eq!(
            (after.state.as_str(), after.phase.as_str()),
            ("asked", "waiting")
        );
        assert_eq!(after.chases, 1);
        assert_eq!(
            after.asked_message.as_deref(),
            Some(post.event.event_id.as_str())
        );
        assert_eq!(after.asked_at.as_deref(), Some("2026-12-15T12:00:00Z"));
        assert_eq!(after.chase_due_at.as_deref(), Some("2026-12-18T12:00:00Z"));
        assert_eq!(open_threads[0]["version"].as_i64(), Some(after.version));

        let delivery_count = store
            .with_connection(|c| {
                c.query_row(
                    "SELECT COUNT(*) FROM message_deliveries WHERE event_id=?1",
                    [&post.event.event_id],
                    |r| r.get::<_, i64>(0),
                )
            })
            .unwrap();
        assert_eq!(delivery_count, 2); // human intent plus the sender's own copy
        let awaiting = store
            .with_connection(|c| {
                c.query_row(
                    "SELECT COUNT(*) FROM message_deliveries WHERE event_id=?1 AND awaiting_reply IS NOT NULL",
                    [&post.event.event_id],
                    |r| r.get::<_, i64>(0),
                )
            })
            .unwrap();
        assert_eq!(awaiting, 0);
        assert_eq!(
            scalar_i64(&store, "SELECT COUNT(*) FROM attention_posts"),
            1
        );
        assert_eq!(
            scalar_i64(&store, "SELECT COUNT(*) FROM attention_items"),
            1
        );
        assert_eq!(
            scalar_i64(
                &store,
                "SELECT COUNT(*) FROM loose_changes WHERE action='attention_asked'",
            ),
            1
        );
    }

    #[test]
    fn crash_before_and_after_commit_is_atomic_and_recovers_once() {
        let store = Store::open_in_memory().unwrap();
        let created = "2026-12-15T10:00:00Z";
        let item = queued_dm_item(&store, "acra", "atomic", "item-1", created, created);
        let settings = settings(&["acra"]);
        let now = at("2026-12-15T12:00:00Z");

        crash_before_commit_once();
        assert!(
            store
                .dispatch_open_thread_attention(now, &settings, false)
                .is_err()
        );
        assert_eq!(
            scalar_i64(&store, "SELECT COUNT(*) FROM attention_posts"),
            0
        );
        assert_eq!(
            scalar_i64(&store, "SELECT COUNT(*) FROM attention_items"),
            0
        );
        assert_eq!(
            scalar_i64(
                &store,
                "SELECT COUNT(*) FROM board_events WHERE json_extract(payload_json,'$.attention_post') IS NOT NULL",
            ),
            0
        );
        let unchanged = refresh(&store, &item.id);
        assert_eq!(
            (unchanged.state.as_str(), unchanged.phase.as_str()),
            ("open", "queued")
        );
        assert_eq!(unchanged.version, item.version);

        crash_after_commit_once();
        assert!(
            store
                .dispatch_open_thread_attention(now, &settings, false)
                .is_err()
        );
        assert_eq!(
            scalar_i64(&store, "SELECT COUNT(*) FROM attention_posts"),
            1
        );
        assert_eq!(
            scalar_i64(&store, "SELECT COUNT(*) FROM attention_items"),
            1
        );
        assert_eq!(
            scalar_i64(
                &store,
                "SELECT COUNT(*) FROM board_events WHERE json_extract(payload_json,'$.attention_post') IS NOT NULL",
            ),
            1
        );
        assert_eq!(store.attention_posts_pending_notify().unwrap().len(), 1);

        // A later dispatcher sees the committed budget/rung and never posts a replacement.
        assert!(
            store
                .dispatch_open_thread_attention(now, &settings, false)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            scalar_i64(&store, "SELECT COUNT(*) FROM attention_posts"),
            1
        );
        let pending = store.attention_posts_pending_notify().unwrap();
        assert_eq!(pending.len(), 1);

        let mut autonomy = AutonomyState::default();
        autonomy.settings.quiet_start = Some("00:00".into());
        autonomy.settings.quiet_end = Some("23:59".into());
        save_to(&store, &autonomy).unwrap();
        crash_before_notify_once();
        assert!(notify_attention_post_at(&store, &pending[0], now).is_err());
        assert!(
            crate::mission_autonomy::load_from(&store)
                .held_pings
                .is_empty()
        );
        crash_after_notify_once();
        assert!(notify_attention_post_at(&store, &pending[0], now).is_err());
        assert_eq!(
            crate::mission_autonomy::load_from(&store).held_pings.len(),
            1
        );
        assert!(notify_attention_post_at(&store, &pending[0], now).is_ok());
        let held = crate::mission_autonomy::load_from(&store).held_pings;
        assert_eq!(
            held.len(),
            1,
            "same source key must not duplicate a held push"
        );
        assert_eq!(
            held[0].source_key.as_deref(),
            Some(format!("attention:{}", pending[0].post_key).as_str())
        );
        assert!(store.attention_posts_pending_notify().unwrap().is_empty());
    }

    #[test]
    fn two_store_handles_see_one_committed_event_slot_rung_and_push_key() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snippet.db");
        let first = Store::open(&path).unwrap();
        let created = "2026-12-15T10:00:00Z";
        queued_dm_item(&first, "acra", "atomic", "item-1", created, created);
        let settings = settings(&["acra"]);
        crash_after_commit_once();
        assert!(
            first
                .dispatch_open_thread_attention(at("2026-12-15T12:00:00Z"), &settings, false)
                .is_err()
        );

        let second = Store::open(&path).unwrap();
        let pending = second.attention_posts_pending_notify().unwrap();
        assert_eq!(pending.len(), 1);
        let event_id = pending[0].event.event_id.clone();
        let key = format!("attention:{}", pending[0].post_key);
        let mut autonomy = AutonomyState::default();
        autonomy.settings.quiet_start = Some("00:00".into());
        autonomy.settings.quiet_end = Some("23:59".into());
        save_to(&second, &autonomy).unwrap();
        notify_attention_post_at(&second, &pending[0], at("2026-12-15T12:00:00Z")).unwrap();

        assert_eq!(
            scalar_i64(&first, "SELECT COUNT(*) FROM attention_posts"),
            1
        );
        assert_eq!(
            scalar_i64(&first, "SELECT COUNT(*) FROM attention_items"),
            1
        );
        assert_eq!(
            scalar_i64(
                &first,
                "SELECT COUNT(*) FROM board_events WHERE json_extract(payload_json,'$.attention_post') IS NOT NULL",
            ),
            1
        );
        assert_eq!(
            first
                .with_connection(|c| c.query_row(
                    "SELECT COUNT(DISTINCT json_extract(payload_json,'$.notify_key')) FROM board_events WHERE event_id=?1",
                    [&event_id],
                    |r| r.get::<_, i64>(0),
                ))
                .unwrap(),
            1
        );
        assert_eq!(
            crate::mission_autonomy::load_from(&first).held_pings[0]
                .source_key
                .as_deref(),
            Some(key.as_str())
        );
    }

    #[test]
    fn budget_allows_three_owners_and_same_owner_posts_only_oldest_thread() {
        let store = Store::open_in_memory().unwrap();
        let created = "2026-12-15T10:00:00Z";
        let mut items = Vec::new();
        for (index, owner) in ["a", "b", "c", "d"].iter().enumerate() {
            items.push((
                *owner,
                queued_dm_item(
                    &store,
                    owner,
                    &format!("owner {owner}"),
                    &format!("owner-{owner}"),
                    created,
                    &format!("2026-12-15T10:0{}:00Z", index),
                ),
            ));
        }
        let posts = store
            .dispatch_open_thread_attention(
                at("2026-12-15T12:00:00Z"),
                &settings(&["a", "b", "c", "d"]),
                false,
            )
            .unwrap();
        assert_eq!(posts.len(), 3);
        assert_eq!(
            posts.iter().map(|p| p.owner.as_str()).collect::<Vec<_>>(),
            vec!["a", "b", "c"]
        );
        let d = items
            .iter()
            .find(|(owner, _)| *owner == "d")
            .unwrap()
            .1
            .clone();
        assert_eq!(refresh(&store, &d.id).state, "open");

        let store = Store::open_in_memory().unwrap();
        let (older, older_thread) = queued_group_item(
            &store,
            "acra",
            "older group",
            "older item",
            "older-item",
            created,
            "2026-12-15T10:00:00Z",
        );
        let (newer, _newer_thread) = queued_group_item(
            &store,
            "acra",
            "newer group",
            "newer item",
            "newer-item",
            created,
            "2026-12-15T10:01:00Z",
        );
        let posts = store
            .dispatch_open_thread_attention(at("2026-12-15T12:00:00Z"), &settings(&["acra"]), false)
            .unwrap();
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0].thread_id, older_thread);
        assert_eq!(refresh(&store, &older.id).state, "asked");
        assert_eq!(refresh(&store, &newer.id).state, "open");
        assert!(
            store
                .dispatch_open_thread_attention(
                    at("2026-12-15T13:00:00Z"),
                    &settings(&["acra"]),
                    false
                )
                .unwrap()
                .is_empty(),
            "one owner receives at most one attention post per local day"
        );
        assert_eq!(refresh(&store, &newer.id).state, "open");
    }

    #[test]
    fn packs_at_most_five_same_owner_same_audience_items() {
        let store = Store::open_in_memory().unwrap();
        let created = "2026-12-15T10:00:00Z";
        make_agent(&store, "acra");
        make_agent(&store, "acra-peer");
        let group = store
            .create_group(
                "packed",
                ("human", "human"),
                &["acra".into(), "acra-peer".into()],
                Some("acra"),
                created,
            )
            .unwrap();
        let mut ids = Vec::new();
        for index in 0..6 {
            let origin = store
                .post_group_message(
                    &group.id,
                    ("human", "human"),
                    &format!("origin {index}"),
                    &[],
                    None,
                    &format!("origin-{index}"),
                    created,
                )
                .unwrap();
            let item = store
                .track_open_thread(
                    "acra",
                    &format!("item {index}"),
                    None,
                    Some(&origin.event_id),
                    Some(&group.id),
                    created,
                    &format!("item-{index}"),
                )
                .unwrap();
            queue_item(&store, &item.id, &format!("2026-12-15T10:0{index}:00Z"));
            ids.push(item.id);
        }
        let posts = store
            .dispatch_open_thread_attention(at("2026-12-15T12:00:00Z"), &settings(&["acra"]), false)
            .unwrap();
        assert_eq!(posts.len(), 1);
        let listed = posts[0].event.payload["open_threads"]["items"]
            .as_array()
            .unwrap();
        assert_eq!(listed.len(), 5);
        let states = ids
            .iter()
            .map(|id| refresh(&store, id).state)
            .collect::<Vec<_>>();
        assert_eq!(states.iter().filter(|s| *s == "asked").count(), 5);
        assert_eq!(states.iter().filter(|s| *s == "open").count(), 1);
    }

    #[test]
    fn quiet_start_end_on_call_gate_and_allowlist_are_fail_closed() {
        let store = Store::open_in_memory().unwrap();
        let created = "2026-12-15T10:00:00Z";
        for owner in ["a", "b", "c", "d", "e"] {
            queued_dm_item(
                &store,
                owner,
                owner,
                &format!("{owner}-item"),
                created,
                created,
            );
        }
        let mut quiet = settings(&["*"]);
        quiet.utc_offset_minutes = Some(0);
        quiet.quiet_start = Some("22:00".into());
        quiet.quiet_end = Some("08:00".into());
        assert_eq!(
            store
                .dispatch_open_thread_attention(at("2026-12-15T21:59:00Z"), &quiet, false)
                .unwrap()
                .len(),
            3
        );
        assert!(
            store
                .dispatch_open_thread_attention(at("2026-12-15T22:00:00Z"), &quiet, false)
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .dispatch_open_thread_attention(at("2026-12-16T07:59:00Z"), &quiet, false)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store
                .dispatch_open_thread_attention(at("2026-12-16T08:00:00Z"), &quiet, false)
                .unwrap()
                .len(),
            2
        );

        let fresh = Store::open_in_memory().unwrap();
        queued_dm_item(&fresh, "a", "a", "a-item", created, created);
        assert!(
            fresh
                .dispatch_open_thread_attention(at("2026-12-15T12:00:00Z"), &settings(&["*"]), true)
                .unwrap()
                .is_empty(),
            "on-call stops posting"
        );
        assert!(
            fresh
                .dispatch_open_thread_attention(
                    at("2026-12-15T12:00:00Z"),
                    &settings(&["other"]),
                    false
                )
                .unwrap()
                .is_empty(),
            "owner outside the allowlist is fail-closed"
        );
        let mut off = settings(&["*"]);
        off.open_thread_posts = false;
        assert!(
            fresh
                .dispatch_open_thread_attention(at("2026-12-15T12:00:00Z"), &off, false)
                .unwrap()
                .is_empty(),
            "the boolean gate is fail-closed"
        );
    }

    #[test]
    fn local_day_uses_the_users_offset_for_budget_keys() {
        let store = Store::open_in_memory().unwrap();
        let created = "2026-12-15T10:00:00Z";
        queued_dm_item(&store, "acra", "offset", "item-1", created, created);
        let mut settings = settings(&["acra"]);
        settings.utc_offset_minutes = Some(120);
        store
            .dispatch_open_thread_attention(at("2026-12-15T22:30:00Z"), &settings, false)
            .unwrap();
        let day: String = store
            .with_connection(|c| {
                c.query_row("SELECT local_day FROM attention_posts", [], |r| r.get(0))
            })
            .unwrap();
        assert_eq!(day, "2026-12-16");
    }

    #[test]
    fn two_seventy_two_hour_waits_send_one_reminder_then_go_dormant() {
        let store = Store::open_in_memory().unwrap();
        let created = "2026-12-15T10:00:00Z";
        let item = queued_dm_item(&store, "acra", "ladder", "item-1", created, created);
        let settings = settings(&["acra"]);
        let first_at = at("2026-12-15T12:00:00Z");
        let first = store
            .dispatch_open_thread_attention(first_at, &settings, false)
            .unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(store.open_thread_needs_you_count("acra").unwrap(), 1);

        let second_at = first_at + Duration::hours(73);
        advance_ladder(&store, second_at).unwrap();
        let queued = refresh(&store, &item.id);
        assert_eq!(queued.phase, "reminder_queued");
        assert_eq!(
            store.open_thread_needs_you_count("acra").unwrap(),
            1,
            "a reminder-queued item still counts only once"
        );
        let second = store
            .dispatch_open_thread_attention(second_at, &settings, false)
            .unwrap();
        assert_eq!(second.len(), 1);
        assert_ne!(second[0].event.event_id, first[0].event.event_id);
        let after_second = refresh(&store, &item.id);
        assert_eq!(
            (after_second.state.as_str(), after_second.phase.as_str()),
            ("asked", "waiting")
        );
        assert_eq!(after_second.chases, 2);
        assert_eq!(
            after_second.asked_message.as_deref(),
            Some(second[0].event.event_id.as_str())
        );
        assert_eq!(
            scalar_i64(
                &store,
                "SELECT COUNT(*) FROM attention_items WHERE rung='reminder'",
            ),
            1
        );
        assert_eq!(store.open_thread_needs_you_count("acra").unwrap(), 1);

        let dormant_at = second_at + Duration::hours(73);
        assert!(
            store
                .dispatch_open_thread_attention(dormant_at, &settings, false)
                .unwrap()
                .is_empty()
        );
        let dormant = refresh(&store, &item.id);
        assert_eq!(
            (dormant.state.as_str(), dormant.phase.as_str()),
            ("dormant", "off")
        );
        assert_eq!(dormant.park_reason.as_deref(), Some("unanswered"));
        assert_eq!(store.open_thread_needs_you_count("acra").unwrap(), 0);
        assert_eq!(
            scalar_i64(&store, "SELECT COUNT(*) FROM attention_posts"),
            2
        );
    }

    /// `ended` is how the linked task finished; `None` means its row is gone.
    fn assert_returned_thread_disposition(
        ended: Option<TaskStatus>,
        finish_before_link: bool,
        legacy: bool,
    ) {
        let store = Store::open_in_memory().unwrap();
        let created = "2026-12-15T10:00:00Z";
        let settings = settings(&["acra"]);
        let item = queued_dm_item(&store, "acra", "returned", "item-1", created, created);
        if legacy {
            // Simulate a migrated row with no user-facing deadline.
            store
                .with_connection(|c| {
                    c.execute(
                        "UPDATE open_threads SET deadline_at=NULL WHERE id=?1",
                        [&item.id],
                    )
                })
                .unwrap();
        }
        let first_at = at("2026-12-15T12:00:00Z");
        let second_at = first_at + Duration::hours(73);
        for ask_at in [first_at, second_at] {
            assert_eq!(
                store
                    .dispatch_open_thread_attention(ask_at, &settings, false)
                    .unwrap()
                    .len(),
                1
            );
        }
        store
            .with_connection(|c| {
                c.execute("UPDATE open_threads SET checks=3 WHERE id=?1", [&item.id])
            })
            .unwrap();
        let asked = refresh(&store, &item.id);
        assert_eq!((asked.state.as_str(), asked.chases), ("asked", 2));

        let linked_at = stamp(second_at + Duration::hours(1));
        store
            .create_task(&Task::dispatched_to(
                "linked".into(),
                "session-1".into(),
                "t".into(),
                "d".into(),
                vec![],
                HandoffMode::Resume,
                "agent",
                "acra",
                linked_at.clone(),
            ))
            .unwrap();
        let end_task = || match &ended {
            Some(status) => {
                store
                    .move_task("linked", status.clone(), "ended", &linked_at)
                    .unwrap();
            }
            None => {
                store
                    .with_connection(|c| c.execute("DELETE FROM tasks WHERE id='linked'", []))
                    .unwrap();
            }
        };
        if finish_before_link {
            end_task();
        }
        store
            .link_open_thread_task(&item.id, "acra", asked.version, "linked", false, &linked_at)
            .unwrap()
            .unwrap();
        if !finish_before_link {
            end_task();
            assert_eq!(
                store.reconcile_open_thread_tasks(&linked_at, 100).unwrap(),
                1
            );
        }

        let returned = refresh(&store, &item.id);
        assert_eq!(
            (returned.state.as_str(), returned.phase.as_str()),
            ("open", "scheduled")
        );
        assert_eq!(returned.cycle, asked.cycle + 1);
        assert_eq!(returned.checks, 3, "a return must not refill the checks");
        assert_eq!(returned.chases, 0);
        assert!(returned.asked_message.is_none());
        assert!(returned.asked_at.is_none());
        assert!(returned.chase_due_at.is_none());

        let due = store.due_open_threads(&linked_at, 10).unwrap().remove(0);
        let deadline = second_at + Duration::hours(25);
        let check = NewDeskEvent {
            agent_id: "acra".into(),
            kind: "loose_end".into(),
            payload: Some(json!({"open_thread_id": item.id})),
            ..Default::default()
        };
        assert!(
            store
                .issue_open_thread_check_with_event(
                    &item.id,
                    due.version,
                    &check,
                    &stamp(deadline),
                    &linked_at,
                )
                .unwrap()
        );
        let checking = refresh(&store, &item.id);
        let expired = store
            .expire_open_thread_check(
                &item.id,
                checking.check_inbox_id.as_deref().unwrap(),
                &stamp(deadline),
            )
            .unwrap()
            .unwrap();
        let posts = store
            .dispatch_open_thread_attention(deadline, &settings, false)
            .unwrap();
        if !legacy {
            assert_eq!(
                (expired.state.as_str(), expired.phase.as_str()),
                ("open", "waiting_evidence")
            );
            assert!(
                posts.is_empty(),
                "elapsed time must not ask the user to decide again"
            );
            assert_eq!(store.open_thread_needs_you_count("acra").unwrap(), 0);
            return;
        }
        assert_eq!(expired.phase, "queued");
        assert_eq!(
            posts.len(),
            1,
            "a returned thread must reach the user again"
        );
        let asked_again = refresh(&store, &item.id);
        assert_eq!(
            (asked_again.state.as_str(), asked_again.chases),
            ("asked", 1)
        );
        assert_eq!(
            asked_again.asked_message.as_deref(),
            Some(posts[0].event.event_id.as_str())
        );
        assert_eq!(store.open_thread_needs_you_count("acra").unwrap(), 1);
    }

    #[test]
    fn thread_returned_at_link_time_keeps_its_budget_and_deadline_policy() {
        for status in [TaskStatus::Done, TaskStatus::Failed, TaskStatus::Cancelled] {
            for legacy in [true, false] {
                assert_returned_thread_disposition(Some(status.clone()), true, legacy);
            }
        }
    }

    #[test]
    fn thread_returned_by_reconcile_keeps_its_budget_and_deadline_policy() {
        for ended in [
            Some(TaskStatus::Done),
            Some(TaskStatus::Failed),
            Some(TaskStatus::Cancelled),
            None,
        ] {
            for legacy in [true, false] {
                assert_returned_thread_disposition(ended.clone(), false, legacy);
            }
        }
    }

    fn enqueue_human_desk(
        store: &Store,
        owner: &str,
        event: &CoordinationEvent,
        kind: &str,
        target: Option<&str>,
        now: &str,
    ) -> crate::coordination::desk_inbox::DeskEvent {
        let mut payload = serde_json::json!({
            "event_id": event.event_id,
            "from": format!("{}:{}", event.actor_kind, event.actor_id),
            "thread_id": event.thread_id,
            "origin_message_id": event.event_id,
            "open_thread_eligible": true,
            "open_thread_owner": owner,
        });
        if kind == "group" {
            payload["group_id"] = serde_json::json!(event.thread_id);
            if let Some(target) = target {
                payload["in_reply_to"] = serde_json::json!(target);
            }
        } else if let Some(target) = target {
            payload["reply_to"] = serde_json::json!(target);
        }
        store
            .enqueue_desk_event(
                &NewDeskEvent {
                    agent_id: owner.into(),
                    kind: kind.into(),
                    thread_id: Some(event.thread_id.clone()),
                    reply_thread: Some(event.thread_id.clone()),
                    source_ref: Some(event.event_id.clone()),
                    priority: 30,
                    summary: format!("human [msg:{}]: reply", event.event_id),
                    payload: Some(payload),
                    wake: true,
                    ..Default::default()
                },
                now,
            )
            .unwrap()
    }

    #[test]
    fn direct_reply_binding_suspends_badge_and_unrelated_dm_does_not() {
        let store = Store::open_in_memory().unwrap();
        let created = "2026-12-15T10:00:00Z";
        let item = queued_dm_item(&store, "acra", "reply", "item-1", created, created);
        let post = store
            .dispatch_open_thread_attention(at("2026-12-15T12:00:00Z"), &settings(&["acra"]), false)
            .unwrap()
            .remove(0);
        assert_eq!(store.open_thread_needs_you_count("acra").unwrap(), 1);
        assert_eq!(
            crate::serve::agent_now::agent_presence_and_needs(&store, "acra").1,
            1,
            "the posted open thread contributes one badge need"
        );

        let unrelated = store
            .send_direct_message_typed(
                ("human", LOCAL_HUMAN_ID),
                ("agent", "acra"),
                "unrelated",
                "unrelated-reply",
                "2026-12-15T12:10:00Z",
                None,
                None,
                None,
                serde_json::Map::new(),
            )
            .unwrap();
        enqueue_human_desk(
            &store,
            "acra",
            &unrelated,
            "dm",
            None,
            "2026-12-15T12:10:00Z",
        );
        assert_eq!(store.open_thread_needs_you_count("acra").unwrap(), 1);

        let mut extra = serde_json::Map::new();
        extra.insert("reply_to".into(), post.event.event_id.clone().into());
        let reply = store
            .send_direct_message_typed(
                ("human", LOCAL_HUMAN_ID),
                ("agent", "acra"),
                "here is the answer",
                "bound-reply",
                "2026-12-15T12:20:00Z",
                None,
                None,
                None,
                extra,
            )
            .unwrap();
        let desk = enqueue_human_desk(
            &store,
            "acra",
            &reply,
            "dm",
            Some(&post.event.event_id),
            "2026-12-15T12:20:00Z",
        );
        assert_eq!(
            desk.payload["open_thread_ids"],
            serde_json::json!([item.id])
        );
        let after = refresh(&store, &item.id);
        assert_eq!(
            (after.state.as_str(), after.phase.as_str()),
            ("open", "scheduled")
        );
        assert_eq!(
            after.reply_message.as_deref(),
            Some(reply.event_id.as_str())
        );
        assert_eq!(after.deadline_at, item.deadline_at);
        assert_eq!(after.next_check_at, "2026-12-15T22:00:00Z"); // An answer does not postpone the promised check.
        assert!(after.asked_message.is_none());
        assert_eq!(store.open_thread_needs_you_count("acra").unwrap(), 0);
        assert_eq!(
            scalar_i64(
                &store,
                "SELECT COUNT(*) FROM loose_changes WHERE action='reply_bound'",
            ),
            1
        );
        assert!(
            store
                .dispatch_open_thread_attention(
                    at("2026-12-19T12:30:00Z"),
                    &settings(&["acra"]),
                    false
                )
                .unwrap()
                .is_empty(),
            "the original first-ask deadline must not queue a reminder after the reply"
        );
        assert_eq!(refresh(&store, &item.id).phase, "scheduled");
    }

    #[test]
    fn group_reply_binds_once_but_multi_item_posts_only_show_candidates() {
        let store = Store::open_in_memory().unwrap();
        let created = "2026-12-15T10:00:00Z";
        make_agent(&store, "acra");
        make_agent(&store, "acra-peer");
        let group = store
            .create_group(
                "binding",
                ("human", "human"),
                &["acra".into(), "acra-peer".into()],
                Some("acra"),
                created,
            )
            .unwrap();
        let mut items = Vec::new();
        for index in 0..2 {
            let origin = store
                .post_group_message(
                    &group.id,
                    ("human", "human"),
                    &format!("origin {index}"),
                    &[],
                    None,
                    &format!("origin-{index}"),
                    created,
                )
                .unwrap();
            let item = store
                .track_open_thread(
                    "acra",
                    &format!("item {index}"),
                    None,
                    Some(&origin.event_id),
                    Some(&group.id),
                    created,
                    &format!("item-{index}"),
                )
                .unwrap();
            queue_item(&store, &item.id, created);
            items.push(item);
        }
        let multi = store
            .dispatch_open_thread_attention(at("2026-12-15T12:00:00Z"), &settings(&["acra"]), false)
            .unwrap()
            .remove(0);
        let multi_reply = store
            .post_group_message(
                &group.id,
                ("human", "human"),
                "here is context for the asks",
                &[],
                Some(&multi.event.event_id),
                "multi-reply",
                "2026-12-15T12:10:00Z",
            )
            .unwrap();
        let desk = enqueue_human_desk(
            &store,
            "acra",
            &multi_reply,
            "group",
            Some(&multi.event.event_id),
            "2026-12-15T12:10:00Z",
        );
        let candidates = desk.payload["open_thread_candidates"].as_array().unwrap();
        assert_eq!(candidates.len(), 2);
        for item in &items {
            assert_eq!(refresh(&store, &item.id).state, "asked");
        }

        // A single-item group post is unambiguous; binding it is idempotent even
        // if the same human event is presented again while chat rows coalesce.
        let (single, single_thread) = queued_group_item(
            &store,
            "acra",
            "single group",
            "single item",
            "single-item",
            created,
            created,
        );
        let single_post = store
            .dispatch_open_thread_attention(at("2026-12-16T12:00:00Z"), &settings(&["acra"]), false)
            .unwrap()
            .remove(0);
        assert_eq!(single_post.thread_id, single_thread);
        let reply = store
            .post_group_message(
                &single_thread,
                ("human", "human"),
                "the answer",
                &[],
                Some(&single_post.event.event_id),
                "single-reply",
                "2026-12-16T12:10:00Z",
            )
            .unwrap();
        let first = enqueue_human_desk(
            &store,
            "acra",
            &reply,
            "group",
            Some(&single_post.event.event_id),
            "2026-12-16T12:10:00Z",
        );
        assert_eq!(
            first.payload["open_thread_ids"],
            serde_json::json!([single.id.clone()])
        );
        enqueue_human_desk(
            &store,
            "acra",
            &reply,
            "group",
            Some(&single_post.event.event_id),
            "2026-12-16T12:10:01Z",
        );
        assert_eq!(refresh(&store, &single.id).state, "open");
        let bound_for_single: i64 = store
            .with_connection(|c| {
                c.query_row(
                    "SELECT COUNT(*) FROM loose_changes WHERE action='reply_bound' AND item_id=?1",
                    [&single.id],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(bound_for_single, 1);
    }

    #[test]
    fn eligibility_before_limit_leaves_room_for_a_later_allowed_owner() {
        let store = Store::open_in_memory().unwrap();
        let before = "2026-12-15T09:00:00Z";
        let now = "2026-12-15T12:00:00Z";
        let prefs = settings(&["served", "eligible"]);
        // An earlier sweep (possibly in another process) filled one owner slot.
        queued_dm_item(&store, "served", "first", "first", before, before);
        let first = store
            .dispatch_open_thread_attention(at(now), &prefs, false)
            .unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].owner, "served");

        // Either set alone fills the entire former 100-row window.
        for (owner, n) in [("disabled", 100), ("served", 100)] {
            for i in 0..n {
                let key = format!("old-{owner}-{i}");
                queued_dm_item(&store, owner, &key, &key, before, before);
            }
        }
        let expected = queued_dm_item(&store, "eligible", "next", "next", before, now);
        let posts = store
            .dispatch_open_thread_attention(at(now), &prefs, false)
            .unwrap();
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0].owner, "eligible");
        assert_eq!(refresh(&store, &expected.id).state, "asked");
    }

    #[test]
    fn already_exhausted_candidates_dont_hide_a_new_thread_past_the_window() {
        let store = Store::open_in_memory().unwrap();
        let before = "2026-12-15T09:00:00Z";
        let now = "2026-12-15T12:00:00Z";
        for i in 0..100 {
            let key = format!("already-chased-{i}");
            let thread = queued_dm_item(&store, "owner", &key, &key, before, before);
            store
                .with_connection(|c| {
                    c.execute("UPDATE open_threads SET chases=2 WHERE id=?1", [thread.id])
                })
                .unwrap();
        }
        let expected = queued_dm_item(&store, "owner", "fresh", "fresh", before, now);
        let posts = store
            .dispatch_open_thread_attention(at(now), &settings(&["*"]), false)
            .unwrap();
        assert_eq!(posts.len(), 1);
        assert_eq!(refresh(&store, &expected.id).state, "asked");
    }

    #[test]
    fn blocked_origins_do_not_post_or_starve_a_later_valid_thread() {
        let store = Store::open_in_memory().unwrap();
        let created = "2026-12-15T10:00:00Z";
        make_agent(&store, "acra");
        let originless = store
            .track_open_thread("acra", "list only", None, None, None, created, "originless")
            .unwrap();
        queue_item(&store, &originless.id, "2026-12-15T10:00:00Z");
        let valid = queued_dm_item(
            &store,
            "acra",
            "valid",
            "valid-item",
            created,
            "2026-12-15T10:01:00Z",
        );
        let posts = store
            .dispatch_open_thread_attention(at("2026-12-15T12:00:00Z"), &settings(&["acra"]), false)
            .unwrap();
        assert_eq!(posts.len(), 1, "the later valid thread is not starved");
        let blocked = refresh(&store, &originless.id);
        assert_eq!(
            (blocked.state.as_str(), blocked.phase.as_str()),
            ("open", "unroutable")
        );
        assert_eq!(blocked.park_reason.as_deref(), Some("originless"));
        assert_eq!(
            blocked.next_attempt_at.as_deref(),
            Some("2026-12-15T13:00:00Z")
        );
        assert_eq!(refresh(&store, &valid.id).state, "asked");

        let store = Store::open_in_memory().unwrap();
        let unsent = queued_dm_item(&store, "acra", "unsent", "unsent-item", created, created);
        store
            .with_connection(|c| {
                c.execute(
                    "UPDATE board_events SET payload_json=json_set(payload_json,'$.unsent',json_object('at',?2)) WHERE event_id=?1",
                    params![unsent.origin_message, "2026-12-15T11:00:00Z"],
                )?;
                Ok(())
            })
            .unwrap();
        assert!(
            store
                .dispatch_open_thread_attention(
                    at("2026-12-15T12:00:00Z"),
                    &settings(&["acra"]),
                    false
                )
                .unwrap()
                .is_empty()
        );
        let blocked = refresh(&store, &unsent.id);
        assert_eq!(blocked.phase, "unroutable");
        assert_eq!(blocked.park_reason.as_deref(), Some("origin_unsent"));

        let store = Store::open_in_memory().unwrap();
        let (archived, thread) = queued_group_item(
            &store,
            "acra",
            "archived group",
            "archived item",
            "archived-item",
            created,
            created,
        );
        assert!(store.leave_group(&thread, "2026-12-15T11:00:00Z").unwrap());
        assert!(
            store
                .dispatch_open_thread_attention(
                    at("2026-12-15T12:00:00Z"),
                    &settings(&["acra"]),
                    false
                )
                .unwrap()
                .is_empty()
        );
        let blocked = refresh(&store, &archived.id);
        assert_eq!(blocked.phase, "unroutable");
        assert_eq!(blocked.park_reason.as_deref(), Some("group_archived"));
    }

    #[test]
    fn push_notification_follows_the_owners_reach_policy() {
        let store = Store::open_in_memory().unwrap();
        let created = "2026-12-15T10:00:00Z";
        queued_dm_item(&store, "acra", "push", "push-item", created, created);
        let post = store
            .dispatch_open_thread_attention(at("2026-12-15T12:00:00Z"), &settings(&["acra"]), false)
            .unwrap()
            .remove(0);
        notify_attention_post_at(&store, &post, at("2026-12-15T12:00:01Z")).unwrap();
        assert_eq!(crate::mission_autonomy::load_from(&store).pings_sent, 1);
        assert!(store.attention_posts_pending_notify().unwrap().is_empty());

        let store = Store::open_in_memory().unwrap();
        queued_dm_item(&store, "acra", "push", "push-item", created, created);
        let mut reach = super::super::reach::load(&store, "acra");
        reach
            .channels
            .get_mut(&super::super::reach::Channel::Push)
            .unwrap()
            .enabled = false;
        super::super::reach::save(&store, "acra", &reach).unwrap();
        let post = store
            .dispatch_open_thread_attention(at("2026-12-15T12:00:00Z"), &settings(&["acra"]), false)
            .unwrap()
            .remove(0);
        notify_attention_post_at(&store, &post, at("2026-12-15T12:00:01Z")).unwrap();
        let state = crate::mission_autonomy::load_from(&store);
        assert_eq!(state.pings_sent, 0);
        assert!(state.held_pings.is_empty());
        assert!(store.attention_posts_pending_notify().unwrap().is_empty());
    }

    #[test]
    fn typed_drop_is_not_bound_as_a_free_text_reply() {
        let store = Store::open_in_memory().unwrap();
        let created = "2026-12-15T10:00:00Z";
        let item = queued_dm_item(&store, "acra", "typed command", "item-1", created, created);
        let post = store
            .dispatch_open_thread_attention(at("2026-12-15T12:00:00Z"), &settings(&["acra"]), false)
            .unwrap()
            .remove(0);
        let mut extra = serde_json::Map::new();
        extra.insert("reply_to".into(), post.event.event_id.clone().into());
        let reply = store
            .send_direct_message_typed(
                ("human", LOCAL_HUMAN_ID),
                ("agent", "acra"),
                "Drop",
                "typed-drop",
                "2026-12-15T12:10:00Z",
                None,
                None,
                None,
                extra,
            )
            .unwrap();
        let desk = enqueue_human_desk(
            &store,
            "acra",
            &reply,
            "dm",
            Some(&post.event.event_id),
            "2026-12-15T12:10:00Z",
        );
        assert!(desk.payload.get("open_thread_ids").is_none());
        assert!(desk.payload.get("open_thread_candidates").is_none());
        assert_eq!(refresh(&store, &item.id).state, "asked");
        assert_eq!(store.open_thread_needs_you_count("acra").unwrap(), 1);

        let unrelated = store
            .send_direct_message_typed(
                ("human", LOCAL_HUMAN_ID),
                ("agent", "acra"),
                "unrelated follow-up",
                "unrelated-after-drop",
                "2026-12-15T12:11:00Z",
                None,
                None,
                None,
                serde_json::Map::new(),
            )
            .unwrap();
        enqueue_human_desk(
            &store,
            "acra",
            &unrelated,
            "dm",
            None,
            "2026-12-15T12:11:00Z",
        );
        assert_eq!(
            refresh(&store, &item.id).state,
            "asked",
            "an untargeted coalesced follow-up must not inherit Drop's reply target"
        );
    }

    #[test]
    fn group_attention_does_not_wake_agents_answer_rounds_or_create_owed_replies() {
        let store = Store::open_in_memory().unwrap();
        let created = "2026-12-15T10:00:00Z";
        let (_item, thread) =
            queued_group_item(&store, "acra", "rounds", "item", "item-1", created, created);
        let before = store.open_group_round(&thread).unwrap().unwrap();
        assert!(before.lead_acked_at.is_none());
        let post = store
            .dispatch_open_thread_attention(at("2026-12-15T12:00:00Z"), &settings(&["acra"]), false)
            .unwrap()
            .remove(0);
        let agent_wakes: i64 = store
            .with_connection(|c| {
                c.query_row(
                    "SELECT COUNT(*) FROM message_deliveries WHERE event_id=?1 AND recipient_kind IN ('group','group_peer','group_deferred','group_unanswered')",
                    [&post.event.event_id],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(agent_wakes, 0);
        let human_rows: i64 = store
            .with_connection(|c| {
                c.query_row(
                    "SELECT COUNT(*) FROM message_deliveries WHERE event_id=?1 AND recipient_kind='human'",
                    [&post.event.event_id],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(human_rows, 1);
        let round = store.open_group_round(&thread).unwrap().unwrap();
        assert!(
            round.lead_acked_at.is_none(),
            "attention must not answer the round"
        );
        assert!(!store.group_post_answered(&post.event).unwrap());
        assert_eq!(
            scalar_i64(
                &store,
                "SELECT COUNT(*) FROM message_deliveries WHERE event_id=(SELECT event_id FROM attention_posts LIMIT 1) AND awaiting_reply IS NOT NULL",
            ),
            0
        );
    }

    #[test]
    fn later_and_drop_clear_badges_and_stale_card_taps_conflict() {
        for action in ["later", "drop"] {
            let store = Store::open_in_memory().unwrap();
            let created = "2026-12-15T10:00:00Z";
            let item = queued_dm_item(
                &store,
                "acra",
                action,
                &format!("{action}-item"),
                created,
                created,
            );
            let post = store
                .dispatch_open_thread_attention(
                    at("2026-12-15T12:00:00Z"),
                    &settings(&["acra"]),
                    false,
                )
                .unwrap()
                .remove(0);
            let asked = refresh(&store, &item.id);
            assert_eq!(store.open_thread_needs_you_count("acra").unwrap(), 1);
            let posted_version: i64 = store
                .with_connection(|c| {
                    c.query_row(
                        "SELECT posted_version FROM attention_items WHERE item_id=?1 AND rung='first'",
                        [&item.id],
                        |r| r.get(0),
                    )
                })
                .unwrap();
            let decision = OpenThreadDecision {
                id: &item.id,
                action,
                version: asked.version,
                cycle: asked.cycle,
                asked_message: Some(post.event.event_id.as_str()),
                thread_id: asked.thread_id.as_deref(),
                posted_version: Some(posted_version),
                card: true,
                until: (action == "later").then_some("1d"),
                title: None,
                detail: None,
                reason: (action == "drop").then_some("not needed"),
                request_key: &format!("{action}-decision"),
                now: "2026-12-15T12:30:00Z",
            };
            let out = store.decide_open_thread(&decision).unwrap();
            assert!(matches!(out, DecideOutcome::Applied(_)));
            assert_eq!(store.open_thread_needs_you_count("acra").unwrap(), 0);
            let stale = store.decide_open_thread(&OpenThreadDecision {
                request_key: &format!("{action}-stale"),
                ..decision
            });
            assert!(matches!(stale, Err(DecideError::Conflict(_))));
            let after = refresh(&store, &item.id);
            if action == "later" {
                assert_eq!(
                    (after.state.as_str(), after.phase.as_str()),
                    ("open", "scheduled")
                );
                assert_eq!(after.cycle, asked.cycle + 1);
            } else {
                assert_eq!(
                    (after.state.as_str(), after.phase.as_str()),
                    ("dropped", "off")
                );
            }
        }
    }

    #[test]
    fn attention_posts_do_not_hide_an_older_real_desk_question() {
        let store = Store::open_in_memory().unwrap();
        let created = "2026-12-15T10:00:00Z";
        queued_dm_item(
            &store,
            "acra",
            "attention",
            "attention-item",
            created,
            created,
        );
        let mut extra = serde_json::Map::new();
        extra.insert("kind".into(), "question".into());
        store
            .send_direct_message_typed(
                ("agent", "acra"),
                ("human", LOCAL_HUMAN_ID),
                "real question?",
                "real-question",
                "2026-12-15T11:00:00Z",
                None,
                None,
                None,
                extra,
            )
            .unwrap();
        store
            .dispatch_open_thread_attention(at("2026-12-15T12:00:00Z"), &settings(&["acra"]), false)
            .unwrap();
        let ask = crate::serve::agent_now::open_desk_ask(&store, "acra").unwrap();
        assert_eq!(ask["text"], "real question?");
    }
}
