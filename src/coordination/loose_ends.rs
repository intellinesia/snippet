use super::{Store, StoreError};
use crate::actionable::{next_action, simple_action};
use crate::tools::ActionableError;
use chrono::{DateTime, Duration};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use uuid::Uuid;

pub(super) const HUMAN_VISIBLE: &str = "kind='thread' AND thread_id IS NOT NULL
     AND (thread_id LIKE '%|human:local' OR thread_id LIKE 'direct:human:local|%'
          OR EXISTS(SELECT 1 FROM board_participants bp WHERE bp.thread_id=open_threads.thread_id AND bp.actor_kind='human'))";
const LATEST_TEXT_LIMIT: usize = 280;
const DEFAULT_CHECK_HOURS: i64 = 12;
const STATES: &[&str] = &["open", "tasked", "asked", "done", "dropped", "dormant"];
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenThread {
    pub id: String,
    pub owner: String,
    pub title: String,
    pub origin_message: Option<String>,
    pub thread_id: Option<String>,
    pub state: String,
    pub next_check_at: String,
    /// Owner check by this instant, not the time at which work may start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at: Option<String>,
    /// An explicit wait, unlike a deadline or the scheduler's mutable watchdog.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_before: Option<String>,
    pub checks: u32,
    pub chases: u32,
    pub task_id: Option<String>,
    pub version: i64,
    pub cycle: i64,
    pub phase: String,
    pub snoozes: u32,
    pub check_event: Option<String>,
    pub check_inbox_id: Option<String>,
    pub check_version: Option<i64>,
    pub asked_message: Option<String>,
    pub chase_due_at: Option<String>,
    pub action_requested: bool,
    pub settled_via: Option<String>,
    pub settled_link: Option<String>,
    pub completion_note: Option<String>,
    pub queued_at: Option<String>,
    pub asked_at: Option<String>,
    pub reply_message: Option<String>,
    pub park_reason: Option<String>,
    pub next_attempt_at: Option<String>,
    #[serde(default)]
    pub require_artifact_delivery: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_artifact: Option<serde_json::Value>,
    #[serde(default)]
    pub task_fulfills: bool,
}

impl OpenThread {
    /// Clients refetch through their existing, scoped HTTP route.
    pub(crate) fn emit_update(&self) {
        crate::session::emit_device_event(serde_json::json!({
            "kind": "open_thread", "id": self.id, "version": self.version, "cycle": self.cycle,
        }));
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenThreadPage {
    pub items: Vec<OpenThread>,
    pub next_cursor: Option<String>,
}
pub(crate) fn norm(ts: &str) -> Result<String, StoreError> {
    DateTime::parse_from_rfc3339(ts.trim())
        .map(|v| {
            v.to_utc()
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        })
        .map_err(|_| StoreError::InvalidInput("timestamp must be RFC3339".into()))
}
pub(crate) fn row(r: &rusqlite::Row<'_>) -> rusqlite::Result<OpenThread> {
    Ok(OpenThread {
        id: r.get(0)?,
        owner: r.get(1)?,
        title: r.get(2)?,
        origin_message: r.get(3)?,
        thread_id: r.get(4)?,
        state: r.get(5)?,
        next_check_at: r.get(6)?,
        checks: r.get(7)?,
        chases: r.get(8)?,
        task_id: r.get(9)?,
        version: r.get(10)?,
        cycle: r.get(11)?,
        phase: r.get(12)?,
        snoozes: r.get(13)?,
        check_event: r.get(14)?,
        check_inbox_id: r.get(15)?,
        check_version: r.get(16)?,
        asked_message: r.get(17)?,
        chase_due_at: r.get(18)?,
        action_requested: r.get::<_, i64>(19)? != 0,
        settled_via: r.get(20)?,
        settled_link: r.get(21)?,
        completion_note: r.get(22)?,
        queued_at: r.get(23)?,
        asked_at: r.get(24)?,
        reply_message: r.get(25)?,
        park_reason: r.get(26)?,
        next_attempt_at: r.get(27)?,
        require_artifact_delivery: r.get(28)?,
        selected_artifact: r
            .get::<_, Option<String>>(29)?
            .and_then(|v| serde_json::from_str(&v).ok()),
        task_fulfills: r.get(30)?,
        deadline_at: r.get(31)?,
        not_before: r.get(32)?,
    })
}
pub(crate) const SELECT: &str = "SELECT id,owner,title,origin_message,thread_id,state,next_check_at,checks,chases,task_id,version,cycle,phase,snoozes,check_event,check_inbox_id,check_version,asked_message,chase_due_at,action_requested,settled_via,settled_link,completion_note,queued_at,asked_at,reply_message,park_reason,next_attempt_at,require_artifact_delivery,CASE WHEN json_extract(selected_artifact_json,'$.cycle')=cycle AND json_extract(selected_artifact_json,'$.owner')=owner THEN json_extract(selected_artifact_json,'$.output') END,task_fulfills,deadline_at,not_before FROM open_threads";

fn retire_open_thread_check_tx(
    tx: &rusqlite::Transaction<'_>,
    item: &OpenThread,
    now: &str,
) -> rusqlite::Result<()> {
    if let Some(row_id) = item.check_inbox_id.as_deref() {
        tx.execute(
            "UPDATE desk_inbox SET resolved_at=?2,resolution='superseded',updated_at=?2 WHERE id=?1 AND resolved_at IS NULL",
            params![row_id, now],
        )?;
    }
    Ok(())
}

/// Keep the current owner check bound to the edited item and its new version.
/// The same event remains outstanding and retains its existing deadline.
fn refresh_open_thread_check_tx(
    tx: &rusqlite::Transaction<'_>,
    old: &OpenThread,
    title: Option<&str>,
    now: &str,
) -> rusqlite::Result<()> {
    if old.phase != "checking" {
        return Ok(());
    }
    let Some(check_id) = old.check_inbox_id.as_deref() else {
        return Ok(());
    };
    let id = &old.id;
    let version = old.version + 1;
    let title_now = title.map(str::trim).unwrap_or(old.title.as_str());
    let summary = format!(
        "Open Thread {id} needs an owner check: {title_now}. Decide whether it is done, needs a task, or should be checked later. Use loose.update with the current version."
    );
    let updated = tx.execute(
        "UPDATE desk_inbox SET summary=?2,payload_json=json_set(
            CASE WHEN json_type(payload_json)='object' THEN payload_json ELSE '{}' END,
            '$.open_thread_id',?3,'$.version',?4),updated_at=?5
         WHERE id=?1 AND resolved_at IS NULL",
        params![check_id, summary, id, version, now],
    )?;
    if updated == 1 {
        tx.execute(
            "UPDATE open_threads SET check_version=?2 WHERE id=?1 AND kind='thread'",
            params![id, version],
        )?;
    }
    Ok(())
}

/// The result of trying to bind one human reply to the live Open Thread ask it
/// answered. Multi-item posts deliberately produce candidates only: free text
/// never chooses among several asks.
#[derive(Debug, Default)]
pub(crate) struct OpenThreadReplyBinding {
    pub bound: Vec<String>,
    pub candidates: Vec<String>,
    /// `(id, version, cycle)` for transitions committed by this binder. The
    /// caller emits the device refresh after its enclosing transaction commits.
    pub changed: Vec<(String, i64, i64)>,
}

/// Bind an eligible human reply to exactly one live ask, inside the caller's
/// desk-inbox transaction. The transition is deliberately narrow: the user has
/// replied, not chosen Do/Later/Drop, so the owner gets a fresh check within 12h or by its deadline
/// and no textual decision is inferred.
pub(crate) fn bind_open_thread_reply_tx(
    tx: &rusqlite::Transaction<'_>,
    agent_id: &str,
    reply_event_id: &str,
    reply_target: Option<&str>,
    now: &str,
) -> rusqlite::Result<OpenThreadReplyBinding> {
    let Some(target) = reply_target
        .map(str::trim)
        .filter(|target| !target.is_empty() && *target != "human")
    else {
        return Ok(OpenThreadReplyBinding::default());
    };
    let reply_payload: Option<String> = tx
        .query_row(
            "SELECT payload_json FROM board_events WHERE event_id=?1",
            [reply_event_id],
            |r| r.get(0),
        )
        .optional()?;
    let typed_decision = reply_payload
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|payload| {
            payload
                .get("body")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
        })
        .is_some_and(|body| {
            matches!(
                body.trim().to_ascii_lowercase().as_str(),
                "do" | "later" | "drop"
            )
        });
    if typed_decision {
        return Ok(OpenThreadReplyBinding::default());
    }
    let mut stmt = tx.prepare(&format!(
        "{SELECT} WHERE asked_message=?1 AND owner=?2 AND state='asked' AND kind='thread'"
    ))?;
    let matches = stmt
        .query_map(params![target, agent_id], row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if matches.len() != 1 {
        return Ok(OpenThreadReplyBinding {
            bound: Vec::new(),
            candidates: matches.into_iter().map(|item| item.id).collect(),
            changed: Vec::new(),
        });
    }
    let item = matches.into_iter().next().expect("one match");
    let base = DateTime::parse_from_rfc3339(now)
        .map_err(|_| rusqlite::Error::InvalidQuery)?
        .to_utc();
    let due = (base + Duration::hours(DEFAULT_CHECK_HOURS))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let new_version = item.version + 1;
    let changed = tx.execute(
        "UPDATE open_threads SET state='open',phase='scheduled',next_check_at=CASE WHEN deadline_at IS NULL THEN ?2 ELSE min(?2,max(deadline_at,?5)) END,not_before=NULL,reply_message=?3,
           asked_message=NULL,asked_at=NULL,chase_due_at=NULL,queued_at=NULL,next_attempt_at=NULL,park_reason=NULL,
           version=?4,updated_at=?5
         WHERE id=?1 AND version=?6 AND state='asked' AND asked_message=?7 AND kind='thread'",
        params![
            item.id,
            due,
            reply_event_id,
            new_version,
            now,
            item.version,
            target
        ],
    )?;
    if changed != 1 {
        return Ok(OpenThreadReplyBinding {
            bound: Vec::new(),
            candidates: vec![item.id],
            changed: Vec::new(),
        });
    }
    tx.execute(
        "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,'human','reply_bound',?4,?5)",
        params![
            item.id,
            new_version,
            item.cycle,
            now,
            format!("reply:{}:{reply_event_id}", item.id)
        ],
    )?;
    Ok(OpenThreadReplyBinding {
        bound: vec![item.id.clone()],
        candidates: Vec::new(),
        changed: vec![(item.id, new_version, item.cycle)],
    })
}

/// Only a fulfilment link may close its Open Thread; any other finish returns it to the owner.
enum LinkedTaskOutcome {
    Pending,
    Close {
        completion: Option<String>,
        note: String,
    },
    Return {
        note: String,
        action: &'static str,
    },
}

struct LinkedTaskState<'a> {
    status: &'a str,
    result_json: Option<&'a str>,
    scope: &'a str,
}

/// Scope text fulfilment reconciliation checks before letting a linked task close
/// a user-visible thread. This intentionally mirrors the scope-changing ledger
/// fields: constraints recorded as decisions are just as binding as the brief.
const LINKED_TASK_SCOPE_SQL: &str = concat!(
    "t.description || char(10) || ",
    "COALESCE(json_extract(ts.state_json,'$.brief'),'') || char(10) || ",
    "COALESCE(json_extract(ts.state_json,'$.audience'),'') || char(10) || ",
    "COALESCE(json_extract(ts.state_json,'$.definition_of_good'),'') || char(10) || ",
    "COALESCE(json_extract(ts.state_json,'$.deliverables'),'') || char(10) || ",
    "COALESCE(json_extract(ts.state_json,'$.open_questions'),'') || char(10) || ",
    "COALESCE(json_extract(ts.state_json,'$.decisions'),'')"
);

const LANDING_ACTIONS: &str = r"push(?:ing|ed)?|merge(?:ing|d)?|deploy(?:ing|ed|ment)?|land(?:ing|ed)?|ship(?:ping|ped)?|release(?:ing|d)?|publish(?:ing|ed)?|restart(?:ing|ed)?|production|shared[- ]main";

fn scope_prohibits_landing(scope: &str) -> bool {
    static NEGATED: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(&format!(
            r"(?i)\b(?:do(?:es|did)?\s+not|don['’]t|cannot|can['’]t|never|must\s+not|shall\s+not|should\s+not|may\s+not|will\s+not|won['’]t|not\s+(?:allowed|permitted|authorized)\s+to|refrain\s+from|without|no)\b[^.!?\n;]{{0,160}}\b(?:{})\b",
            LANDING_ACTIONS
        ))
        .expect("valid landing restriction regex")
    });
    static EXPLICIT: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(&format!(
            r"(?i)\b(?:prohibit(?:s|ed)?|forbid(?:s|den)?)\b[^.!?\n;]{{0,120}}\b(?:{})\b|\b(?:{})\b[^.!?\n;]{{0,80}}\b(?:is\s+|are\s+|was\s+|were\s+)?(?:prohibited|forbidden|not\s+allowed|off[- ]limits)\b",
            LANDING_ACTIONS, LANDING_ACTIONS
        ))
        .expect("valid explicit prohibition regex")
    });
    static PASSIVE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(
            r"(?i)\bnot\s+(?:be\s+)?(?:pushed|merged|deployed|landed|shipped|released|published|restarted)\b",
        )
        .expect("valid passive landing restriction regex")
    });
    let scope = scope.replace('’', "'");
    NEGATED.is_match(&scope) || EXPLICIT.is_match(&scope) || PASSIVE.is_match(&scope)
}

fn linked_task_outcome(
    item: &OpenThread,
    task_id: &str,
    fulfills: bool,
    task: Option<LinkedTaskState<'_>>,
    fallback_summary: &str,
) -> LinkedTaskOutcome {
    let Some(task) = task else {
        return LinkedTaskOutcome::Return {
            note: format!(
                "Open Thread {} returned to you because linked task {} is missing.",
                item.id, task_id
            ),
            action: "task_missing",
        };
    };
    let status = task.status;
    let summary = task.result_json.and_then(|raw| {
        serde_json::from_str::<serde_json::Value>(raw).ok()?["summary"]
            .as_str()
            .map(str::to_string)
    });
    match status {
        "done" if item.require_artifact_delivery => LinkedTaskOutcome::Return {
            note: format!(
                "The linked work finished. For request {}, select the artifact version with loose.update and attach it in the original chat.",
                item.id
            ),
            action: "artifact_delivery_pending",
        },
        "done" if fulfills && scope_prohibits_landing(task.scope) => LinkedTaskOutcome::Return {
            note: format!(
                "Linked task {} finished: {}. Its scope prohibits push, merge, deploy or production edits, so that report alone cannot fulfil Open Thread {}. It stays open awaiting landing, owner authorization, or explicit review.",
                task_id,
                summary.as_deref().unwrap_or(fallback_summary),
                item.id
            ),
            action: "landing_pending",
        },
        "done" if fulfills => LinkedTaskOutcome::Close {
            note: format!(
                "Open Thread {} finished with linked task {}: {}",
                item.id,
                task_id,
                summary.as_deref().unwrap_or(fallback_summary)
            ),
            completion: summary,
        },
        "done" => LinkedTaskOutcome::Return {
            note: format!(
                "Linked task {} finished: {}. It was linked to track, not fulfil, Open Thread {}, so the thread stays open; mark it done with a reason once its goal is met.",
                task_id,
                summary.as_deref().unwrap_or(fallback_summary),
                item.id
            ),
            action: "task_returned",
        },
        "failed" | "cancelled" => LinkedTaskOutcome::Return {
            note: format!(
                "Open Thread {} returned to you because linked task {} finished as {}.",
                item.id, task_id, status
            ),
            action: "task_reconciled",
        },
        _ => LinkedTaskOutcome::Pending,
    }
}

/// A returned thread starts a new cycle, and attention skips any thread with two chases.
fn reset_open_thread_ask_tx(tx: &rusqlite::Transaction<'_>, id: &str) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE open_threads SET chases=0,asked_message=NULL,asked_at=NULL,chase_due_at=NULL,reply_message=NULL,
           queued_at=NULL,next_attempt_at=NULL,park_reason=NULL
         WHERE id=?1 AND kind='thread'",
        [id],
    )?;
    Ok(())
}

fn insert_open_thread_note_tx(
    tx: &rusqlite::Transaction<'_>,
    item: &OpenThread,
    cycle: i64,
    source_suffix: &str,
    summary: String,
    now: &str,
) -> rusqlite::Result<()> {
    let inbox_id = format!("de-{}", Uuid::new_v4());
    let source = format!("loose-note:{}:{source_suffix}", item.id);
    let payload = serde_json::json!({"open_thread_id": item.id, "cycle": cycle});
    tx.execute(
        "INSERT INTO desk_inbox(id,agent_id,kind,thread_id,reply_thread,source_ref,priority,is_mention,summary,payload_json,deadline_at,wake,created_at,updated_at,attempts) VALUES(?1,?2,'loose_end_note',?3,?3,?4,0,0,?5,?6,NULL,0,?7,?7,0)",
        params![inbox_id, item.owner, item.thread_id, source, summary, payload.to_string(), now],
    )?;
    Ok(())
}

#[derive(Clone, Copy)]
enum InitialCheck {
    Deadline,
    LegacyCheck,
}
impl InitialCheck {
    fn hold(self, at: Option<&str>) -> Option<&str> {
        matches!(self, Self::LegacyCheck).then_some(at).flatten()
    }

    fn hash_part(self, at: Option<&str>) -> String {
        match (self, at) {
            (Self::Deadline, Some(at)) => format!("deadline:{at}"),
            (_, at) => at.unwrap_or_default().to_owned(),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn track_open_thread_origin_tx(
    tx: &rusqlite::Transaction<'_>,
    owner: &str,
    title: &str,
    detail: Option<&str>,
    message_id: &str,
    request_key: &str,
    now: &str,
    check_in: Option<&str>,
    timing: InitialCheck,
) -> rusqlite::Result<OpenThread> {
    let id = format!("le-{}", Uuid::new_v4());
    let default_due = (DateTime::parse_from_rfc3339(now)
        .map_err(|_| rusqlite::Error::InvalidQuery)?
        .to_utc()
        + Duration::hours(DEFAULT_CHECK_HOURS))
    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let origin: Option<(Option<String>, i64)> = tx
        .query_row(
            "SELECT thread_id,eligible FROM loose_origins WHERE message_id=?1 AND owner=?2",
            params![message_id, owner],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((thread, eligible)) = origin else {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    };
    if eligible == 0 {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let thread = thread.filter(|thread| !thread.is_empty());
    if let Some(thread) = thread.as_deref() {
        let visible: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM board_participants WHERE thread_id=?1 AND actor_id=?2 AND actor_kind='agent')",
            params![thread, owner],
            |r| r.get(0),
        )?;
        if !visible {
            return Err(rusqlite::Error::InvalidQuery);
        }
    }
    if let Some(existing) = tx
        .query_row(
            &format!("{SELECT} WHERE origin_message=?1 AND kind='thread'"),
            [message_id],
            row,
        )
        .optional()?
    {
        if existing.owner == owner {
            return Ok(existing);
        }
        return Err(rusqlite::Error::InvalidQuery);
    }
    let payload_hash = format!(
        "{:x}",
        sha2::Sha256::digest(
            format!(
                "{}\0{}\0{}\0{}",
                title.trim(),
                detail.unwrap_or(""),
                message_id,
                timing.hash_part(check_in)
            )
            .as_bytes(),
        )
    );
    let replay: Option<(String, String, String, Option<String>)> = tx
        .query_row(
            "SELECT item_id,actor,action,payload_hash FROM loose_changes WHERE request_key=?1",
            [request_key],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    if let Some((existing, actor, action, saved_hash)) = replay {
        let item: OpenThread = tx.query_row(
            &format!("{SELECT} WHERE id=?1 AND kind='thread'"),
            [existing],
            row,
        )?;
        if actor == owner
            && item.owner == owner
            && action == "track"
            && saved_hash.as_deref() == Some(payload_hash.as_str())
        {
            return Ok(item);
        }
        return Err(rusqlite::Error::InvalidQuery);
    }
    if let Some(due) = check_in
        && due <= now
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let due = check_in.unwrap_or(&default_due);
    let hold = timing.hold(check_in);
    let deadline = hold.is_none().then_some(due);
    let initial_snoozes = i64::from(hold.is_some());
    tx.execute(
        "INSERT INTO open_threads(id,owner,title,detail,origin_message,thread_id,state,next_check_at,snoozes,created_at,updated_at,source,deadline_at,not_before) VALUES(?1,?2,?3,?4,?5,?6,'open',?7,?8,?9,?9,?10,?11,?12)",
        params![id, owner, title.trim(), detail, message_id, thread, due, initial_snoozes, now, crate::review_limits::source(), deadline, hold],
    )?;
    tx.execute(
        "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key,payload_hash) VALUES(?1,1,1,?2,'track',?3,?4,?5)",
        params![id, owner, now, request_key, payload_hash],
    )?;
    tx.query_row(
        &format!("{SELECT} WHERE id=?1 AND kind='thread'"),
        [id],
        row,
    )
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct LooseReviewOutcome {
    pub id: String,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub open_thread_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

const REVIEW_MAX_CANDIDATES: usize = 20;
const REVIEW_EXCERPT_CHARS: usize = 80;
const REVIEW_CURSOR_HIGH: &str = "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz";

fn encode_review_cutoff(resolved_at: &str, id: &str) -> String {
    serde_json::json!({"resolved_at": resolved_at, "id": id}).to_string()
}

fn decode_review_cutoff(raw: &str) -> Option<(String, String)> {
    let value: serde_json::Value = serde_json::from_str(raw).ok()?;
    Some((
        value.get("resolved_at")?.as_str()?.to_string(),
        value.get("id")?.as_str()?.to_string(),
    ))
}

fn review_excerpt(payload: &serde_json::Value) -> String {
    let body = payload
        .get("body")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    let clean = body.split_whitespace().collect::<Vec<_>>().join(" ");
    match clean.char_indices().nth(REVIEW_EXCERPT_CHARS) {
        Some((cut, _)) => format!("{}…", &clean[..cut]),
        None => clean,
    }
}

fn review_candidate_filter_sql() -> &'static str {
    "lo.owner = ?1 AND lo.eligible = 1
     AND be.actor_kind = 'human'
     AND di.resolved_at IS NOT NULL
     AND COALESCE(di.resolution, 'ack') IN ('ack','noop')
     AND di.settled_link IS NULL
     AND json_extract(be.payload_json, '$.reaction') IS NULL
     AND NOT EXISTS(SELECT 1 FROM open_threads ot WHERE ot.origin_message = lo.message_id)
     AND NOT EXISTS(SELECT 1 FROM tasks t WHERE t.origin_message = lo.message_id)
     AND NOT EXISTS(SELECT 1 FROM open_threads ask WHERE ask.kind = 'ask' AND ask.ref = lo.message_id
       AND (ask.state = 'open' OR ask.settled_via IN ('answered','later_post','user_replied','released')))
     AND NOT EXISTS(SELECT 1 FROM group_replies r JOIN board_events re ON re.event_id = r.reply_event_id
       WHERE r.post_event_id = lo.message_id AND json_extract(re.payload_json, '$.unsent') IS NULL)
     AND NOT EXISTS(SELECT 1 FROM board_events re
       WHERE re.thread_id = be.thread_id AND re.sequence > be.sequence AND re.actor_kind = 'agent'
         AND json_extract(re.payload_json, '$.reply_to') = be.event_id
         AND json_extract(re.payload_json, '$.kind') = 'result')
     AND json_extract(be.payload_json, '$.unsent') IS NULL
     AND json_extract(be.payload_json, '$.answers') IS NULL
     AND json_extract(be.payload_json, '$.choice') IS NULL
     AND COALESCE(json_extract(be.payload_json, '$.auto'), '') <> 'answer'
     AND NOT EXISTS(
       SELECT 1 FROM open_threads chase
       WHERE chase.asked_message = json_extract(be.payload_json, '$.reply_to')
          OR chase.asked_message = json_extract(be.payload_json, '$.in_reply_to')
     )"
}

fn review_candidate_eligible_tx(
    tx: &rusqlite::Transaction<'_>,
    owner: &str,
    message_id: &str,
) -> rusqlite::Result<bool> {
    tx.query_row(
        &format!(
            "SELECT EXISTS(
               SELECT 1 FROM loose_origins lo
               JOIN desk_inbox di ON di.id = lo.inbox_id AND di.agent_id = lo.owner
               JOIN board_events be ON be.event_id = lo.message_id
               WHERE {} AND lo.message_id = ?2
             )",
            review_candidate_filter_sql()
        ),
        params![owner, message_id],
        |r| r.get(0),
    )
}

/// Resolve only human-authored, visible chat requests. A DM relayed from a
/// session is not a request in the DM; don't silently send to the wrong chat.
fn artifact_destination_tx(
    tx: &rusqlite::Transaction<'_>,
    item: &OpenThread,
) -> rusqlite::Result<Option<(String, &'static str, &'static str)>> {
    let (Some(thread), Some(origin)) = (item.thread_id.as_deref(), item.origin_message.as_deref())
    else {
        return Ok(None);
    };
    let scope: Option<String> = tx.query_row(
        "SELECT t.scope FROM board_threads t JOIN board_events e ON e.thread_id=t.id
         WHERE t.id=?1 AND e.event_id=?2 AND e.actor_kind='human'
           AND COALESCE(json_extract(e.payload_json,'$.unsent'),0)=0
           AND json_extract(e.payload_json,'$.reaction') IS NULL
           AND EXISTS(SELECT 1 FROM board_participants WHERE thread_id=t.id AND actor_kind='agent' AND actor_id=?3)
           AND EXISTS(SELECT 1 FROM board_participants WHERE thread_id=t.id AND actor_kind='human')
           AND NOT EXISTS(SELECT 1 FROM group_meta WHERE thread_id=t.id AND archived_at IS NOT NULL)
           AND (t.scope='group' OR json_extract(e.payload_json,'$.origin_session') IS NULL)",
        params![thread, origin, item.owner],
        |r| r.get(0),
    ).optional()?;
    Ok(match scope.as_deref() {
        Some("group") => Some((thread.to_owned(), "group_message", "human")),
        Some("direct")
            if thread
                == super::direct::direct_thread_id(
                    ("agent", &item.owner),
                    ("human", super::LOCAL_HUMAN_ID),
                ) =>
        {
            Some(("human".into(), "direct_message.sent", super::LOCAL_HUMAN_ID))
        }
        _ => None,
    })
}

/// A message closes a file request only when it attaches the chosen version, in
/// the chat that asked, from the request's owner. Linked and hidden items never do.
pub(super) fn settle_shown_file_tx(
    tx: &rusqlite::Transaction<'_>,
    event: &super::types::CoordinationEvent,
) -> rusqlite::Result<()> {
    if event.actor_kind != "agent"
        || !matches!(
            event.event_type.as_str(),
            "direct_message.sent" | "group_message"
        )
    {
        return Ok(());
    }
    let shown = crate::items::attached_artifacts(&event.payload["meta"]);
    if shown.is_empty() {
        return Ok(());
    }
    let open: Vec<OpenThread> = tx
        .prepare(&format!(
            "{SELECT} WHERE owner=?1 AND thread_id=?2 AND kind='thread'
             AND require_artifact_delivery=1 AND state IN ('open','asked','tasked')"
        ))?
        .query_map(params![event.actor_id, event.thread_id], row)?
        .collect::<Result<_, _>>()?;
    let mut owed = Vec::new();
    for item in open {
        if artifact_destination_tx(tx, &item)?
            .is_some_and(|(_, event_type, _)| event_type == event.event_type)
        {
            owed.push(item);
        }
    }
    let reply = ["in_reply_to", "reply_to"]
        .iter()
        .find_map(|field| event.payload[*field].as_str());
    let answers = |item: &&OpenThread| reply.is_some() && item.origin_message.as_deref() == reply;
    let matching: Vec<&OpenThread> = owed
        .iter()
        .filter(|item| {
            item.selected_artifact
                .as_ref()
                .is_some_and(|chosen| shown.contains(chosen))
        })
        .collect();
    // One file can be owed twice. Only a reply says which request this one answers.
    let request = match matching.iter().copied().find(answers) {
        Some(answered) => answered,
        None if matching.len() == 1 => matching[0],
        None => {
            let Some(waiting) = owed.iter().find(answers).or(owed.first()) else {
                return Ok(());
            };
            return Err(rusqlite::Error::ToSqlConversionFailure(Box::new(
                request_open(waiting, matching.len() > 1, &shown),
            )));
        }
    };
    let now = norm(&event.created_at)
        .map_err(|e| rusqlite::Error::InvalidParameterName(e.to_string()))?;
    settle_delivery_tx(tx, request, &event.event_type, &event.event_id, &now)
}

/// A file sent where one is owed must close the request, or the owner would think it had.
fn request_open(
    item: &OpenThread,
    owed_twice: bool,
    shown: &[serde_json::Value],
) -> ActionableError {
    let origin = item.origin_message.as_deref().unwrap_or_default();
    let (reason, next) = if owed_twice {
        (
            "more than one request waits for this file".to_string(),
            simple_action(
                "reply_to_the_request",
                "send it as a reply to the message that asked, so it closes that request",
            ),
        )
    } else {
        let reason = match &item.selected_artifact {
            None => "no version is chosen for it yet".to_string(),
            Some(chosen) => format!(
                "it waits for `{}` version {}, which this message does not attach",
                chosen["id"].as_str().unwrap_or_default(),
                chosen["version"]
            ),
        };
        let choose = serde_json::json!({
            "id": item.id, "version": item.version,
            "select_artifact": shown[0]["id"], "artifact_version": shown[0]["version"],
            "artifact_session": shown[0]["session"],
        });
        (
            reason,
            next_action(
                "loose.update",
                choose,
                "choose this version if it is the file they asked for, then send again",
            ),
        )
    };
    ActionableError::new(
        "request_open",
        format!(
            "request_open: file request `{}` in this chat would stay open: {reason}. Nothing was sent.",
            item.id
        ),
    )
    .field("meta")
    .retryable(false)
    .allowed_next_actions(vec![
        next,
        simple_action(
            "link_it_instead",
            "for a different file, link to the item in the words instead of attaching it",
        ),
    ])
    .details(serde_json::json!({
        "request_id": item.id, "request_version": item.version, "asked_in": origin,
        "chosen": item.selected_artifact, "attached": shown,
    }))
}

/// Close a file request with the message that shows its file.
fn settle_delivery_tx(
    tx: &rusqlite::Transaction<'_>,
    item: &OpenThread,
    event_type: &str,
    event_id: &str,
    now: &str,
) -> rusqlite::Result<()> {
    let (Some(thread_id), Some(origin)) =
        (item.thread_id.as_deref(), item.origin_message.as_deref())
    else {
        return Ok(());
    };
    tx.execute(
        "UPDATE message_deliveries SET awaiting_reply=NULL
         WHERE event_id=?1 AND recipient=?2",
        params![origin, super::direct::actor_ref("agent", &item.owner)],
    )?;
    if event_type == "group_message" {
        tx.execute(
            "INSERT OR IGNORE INTO group_replies(post_event_id,agent_id,reply_event_id,claimed_at)
             VALUES(?1,?2,?3,?4)",
            params![origin, item.owner, event_id, now],
        )?;
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM group_rounds WHERE thread_id=?1
             AND status='open' AND latest_event_id=?2)",
            params![thread_id, origin],
            |r| r.get::<_, bool>(0),
        )? {
            super::groups::answer_group_round_on(tx, thread_id, &item.owner, now)?;
        }
    }
    retire_open_thread_check_tx(tx, item, now)?;
    tx.execute(
        "UPDATE open_threads SET state='done',phase='off',settled_via='artifact_delivery',
         settled_link=?2,completion_note='Artifact posted in the original chat',version=version+1,
         check_event=NULL,check_inbox_id=NULL,check_version=NULL,updated_at=?3 WHERE id=?1",
        params![item.id, event_id, now],
    )?;
    tx.execute(
        "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key)
         VALUES(?1,?2,?3,?4,'artifact_delivery',?5,?6)",
        params![
            item.id,
            item.version + 1,
            item.cycle,
            item.owner,
            now,
            format!("artifact-delivery:{}:{}", item.id, item.cycle)
        ],
    )?;
    Ok(())
}

/// Only one-call binding needs a request version, but every link refresh needs integrity.
#[derive(Clone, Copy)]
pub(crate) struct ExactShare {
    pub request_version: Option<i64>,
    pub intact: Option<bool>,
}

impl ExactShare {
    fn check_binding(
        self,
        request_version: i64,
        item: &OpenThread,
        wanted: &serde_json::Value,
    ) -> Result<(), StoreError> {
        let refuse = |code: &str, field: &str, message: &str, next, details| {
            Err(StoreError::Refused(Box::new(
                ActionableError::new(code, message)
                    .field(field)
                    .allowed_next_actions(vec![next])
                    .details(details),
            )))
        };
        let bind = serde_json::json!({
            "id": item.id, "version": item.version, "select_artifact": wanted["id"],
            "artifact_version": wanted["version"], "artifact_session": wanted["session"],
        });
        if item.version != request_version {
            return refuse(
                "artifact_request_stale",
                "request_version",
                &format!(
                    "The request is at version {}, not {}. Read it again before sharing.",
                    item.version, request_version
                ),
                next_action(
                    "loose.list",
                    serde_json::json!({"detail":"compact"}),
                    "check what changed on the request",
                ),
                serde_json::json!({"expected": request_version, "actual": item.version}),
            );
        }
        if let Some(bound) = item
            .selected_artifact
            .as_ref()
            .filter(|bound| *bound != wanted)
        {
            return refuse(
                "artifact_request_bound_elsewhere",
                "artifact_id",
                &format!(
                    "The request is already bound to artifact:{}/{}@{}. Share that one, or bind this one with loose.update and then share it.",
                    bound["session"].as_str().unwrap_or_default(),
                    bound["id"].as_str().unwrap_or_default(),
                    bound["version"],
                ),
                next_action(
                    "loose.update",
                    bind,
                    "only if the bound file is no longer the right one",
                ),
                serde_json::json!({"bound": bound}),
            );
        }
        if self.intact.is_none() {
            return refuse(
                "artifact_version_unverifiable",
                "version",
                "This version was stored before content checks existed. Present it again and share the new version, or check it yourself, bind it with loose.update and share without request_version.",
                next_action(
                    "loose.update",
                    bind,
                    "bind this version after checking it yourself",
                ),
                serde_json::json!({"artifact": wanted}),
            );
        }
        self.require_intact(wanted)
    }

    fn require_intact(self, wanted: &serde_json::Value) -> Result<(), StoreError> {
        let (code, reason) = match self.intact {
            Some(true) => return Ok(()),
            Some(false) => (
                "artifact_version_changed",
                "The stored file no longer matches what was presented as this version.",
            ),
            None => (
                "artifact_version_unverifiable",
                "The stored version cannot be verified for link renewal.",
            ),
        };
        Err(StoreError::Refused(Box::new(
            ActionableError::new(
                code,
                format!("{reason} Present it again and share the new version."),
            )
            .field("version")
            .allowed_next_actions(vec![simple_action(
                "present_again",
                "a new version records the current content",
            )])
            .details(serde_json::json!({"artifact": wanted})),
        )))
    }
}

impl Store {
    /// The file request this message closed, if any.
    pub(crate) fn request_closed_by(&self, event_id: &str) -> Option<String> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT id FROM open_threads
                 WHERE settled_link=?1 AND settled_via='artifact_delivery'",
                [event_id],
                |r| r.get(0),
            )
            .optional()
        })
        .ok()
        .flatten()
    }

    /// Atomically record the user-visible artifact and finish its Open Thread.
    /// Use the regular chat event and receipt tables, not a second outbox. A
    /// commit is the delivery receipt (the record is visible on chat reload),
    /// not a claim that the recipient opened the file.
    pub(crate) fn deliver_open_thread_artifact(
        &self,
        id: &str,
        owner: &str,
        to: &str,
        body: &str,
        artifact: &serde_json::Value,
        exact: ExactShare,
        now: &str,
        readable: impl Fn(&serde_json::Value) -> bool,
    ) -> Result<(super::types::CoordinationEvent, bool, bool), StoreError> {
        let now = norm(now)?;
        self.with_connection_store(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
            let mut item: OpenThread = tx.query_row(
                &format!("{SELECT} WHERE id=?1 AND owner=?2 AND kind='thread' AND require_artifact_delivery=1"),
                params![id, owner],
                row,
            )?;
            let invalid = || rusqlite::Error::InvalidParameterName(
                "Use the request's original chat and the exact requested artifact".into(),
            );
            let Some((target, event_type, human)) = artifact_destination_tx(&tx, &item)? else {
                return Err(invalid().into());
            };
            if target != to {
                return Err(invalid().into());
            }
            let thread_id = item.thread_id.as_deref().ok_or_else(invalid)?;
            let origin = item.origin_message.as_deref().ok_or_else(invalid)?;
            let key = format!("artifact-delivery:{id}:{}", item.cycle);
            let replay = item.state == "done" && item.settled_via.as_deref() == Some("artifact_delivery");
            if !replay && !matches!(item.state.as_str(), "open" | "asked" | "tasked") {
                return Err(invalid().into());
            }
            let identity = serde_json::json!({"session":artifact["session"], "id":artifact["id"], "version":artifact["version"]});
            // An ordinary message already showed this file, so answer with it instead of posting twice.
            if replay
                && item.selected_artifact.as_ref() == Some(&identity)
                && let Some(link) = item.settled_link.as_deref()
                && let Some(shown) = tx
                    .query_row(
                        "SELECT event_id,thread_id,partition_key,sequence,event_type,actor_kind,actor_id,
                                payload_version,payload_json,causation_id,correlation_id,idempotency_key,created_at
                         FROM board_events WHERE event_id=?1 AND idempotency_key<>?2",
                        params![link, key],
                        super::events::event_from_row,
                    )
                    .optional()?
                && !super::unsend::is_unsent(&shown.payload)
            {
                return Ok((shown, true, false));
            }
            if let Some(version) = exact.request_version.filter(|_| !replay) {
                exact.check_binding(version, &item, &identity)?;
                if item.selected_artifact.is_none() {
                    // Same transaction as the post: a failed share leaves nothing bound.
                    tx.execute(
                        "UPDATE open_threads SET selected_artifact_json=?2,version=version+1,updated_at=?3 WHERE id=?1",
                        params![id, serde_json::json!({"owner":owner, "cycle":item.cycle, "output":identity}).to_string(), now],
                    )?;
                    item.version += 1;
                    tx.execute(
                        "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key)
                         VALUES(?1,?2,?3,?4,'select_artifact',?5,?6)",
                        params![id, item.version, item.cycle, owner, now, Uuid::new_v4().to_string()],
                    )?;
                    item.selected_artifact = Some(identity.clone());
                }
            }
            if !replay && item.selected_artifact.as_ref() != Some(&identity) {
                return Err(rusqlite::Error::InvalidParameterName(
                    "This request is bound to a different output, or no output has been selected. Select the intended version with loose.update before sharing.".into(),
                ).into());
            }
            let proposed = super::types::CoordinationEvent {
                event_id: Uuid::new_v4().to_string(),
                thread_id: thread_id.to_owned(),
                partition_key: format!("thread:{thread_id}"),
                sequence: 0,
                event_type: event_type.to_owned(),
                actor_kind: "agent".into(),
                actor_id: owner.into(),
                payload_version: 1,
                payload: if event_type == "group_message" {
                    serde_json::json!({"body": body, "artifact": artifact, "from_kind":"agent",
                        "from_id": owner, "mentions": [], "in_reply_to": origin, "reply_stage": "answer"})
                } else {
                    serde_json::json!({"body": body, "artifact": artifact,
                        "recipient": super::direct::actor_ref("human", human), "kind":"result",
                        "channel": "chat", "reply_to": origin})
                },
                causation_id: Some(origin.into()),
                correlation_id: None,
                idempotency_key: key.clone(),
                created_at: now.clone(),
            };
            let mut saved = super::events::append_event_tx(&tx, &proposed)?;
            let prior = &saved.payload["artifact"];
            if super::unsend::is_unsent(&saved.payload)
                || saved.event_type != event_type || saved.causation_id.as_deref() != Some(origin)
                || ["id", "session", "version"].iter().any(|&field| prior[field] != artifact[field])
            {
                return Err(invalid().into());
            }
            // This is an exact final result, not a new request. Commit its
            // claim alongside the artifact; retries repair the same card and
            // a failed/rolled-back share can never silence the original ask.
            if event_type == "group_message" {
                tx.execute(
                    "INSERT OR IGNORE INTO group_replies(post_event_id,agent_id,reply_event_id,claimed_at)
                     VALUES(?1,?2,?3,?4)", params![origin, owner, saved.event_id, now],
                )?;
            }
            if replay {
                if item.settled_link.as_deref() != Some(&saved.event_id) {
                    return Err(invalid().into());
                }
                let refreshed = !readable(&prior["url"]);
                if refreshed {
                    exact.require_intact(&identity)?;
                    if !readable(&artifact["url"]) {
                        return Err(rusqlite::Error::InvalidParameterName(
                            "Original file link has expired and could not be refreshed".into(),
                        ).into());
                    }
                    saved.payload["artifact"]["url"] = artifact["url"].clone();
                    tx.execute(
                        "UPDATE board_events SET payload_json=?2 WHERE event_id=?1",
                        params![saved.event_id, saved.payload.to_string()],
                    )?;
                }
                tx.commit()?;
                return Ok((saved, true, refreshed));
            }
            tx.execute(
                "INSERT OR IGNORE INTO message_deliveries
                 (event_id,recipient_kind,recipient_id,recipient,queued_at,delivered_at)
                 VALUES (?1,'human',?2,?3,?4,?4)",
                params![saved.event_id, human, super::direct::actor_ref("human", human), now],
            )?;
            let author_ref = super::direct::actor_ref("agent", owner);
            tx.execute(
                "INSERT OR IGNORE INTO message_deliveries
                 (event_id,recipient_kind,recipient_id,recipient,queued_at,delivered_at,read_at)
                 VALUES (?1,'agent',?2,?3,?4,?4,?4)",
                params![saved.event_id, owner, author_ref, now],
            )?;
            settle_delivery_tx(&tx, &item, event_type, &saved.event_id, &now)?;
            tx.commit()?;
            Ok((saved, false, false))
        })
    }
}

impl Store {
    pub fn track_open_thread(
        &self,
        owner: &str,
        title: &str,
        detail: Option<&str>,
        origin: Option<&str>,
        thread: Option<&str>,
        now: &str,
        key: &str,
    ) -> Result<OpenThread, StoreError> {
        self.track_open_thread_with_check(owner, title, detail, origin, thread, now, key, None)
    }

    pub fn track_open_thread_with_check(
        &self,
        owner: &str,
        title: &str,
        detail: Option<&str>,
        origin: Option<&str>,
        thread: Option<&str>,
        now: &str,
        key: &str,
        check_in: Option<&str>,
    ) -> Result<OpenThread, StoreError> {
        self.track_open_thread_timed(
            owner,
            title,
            detail,
            origin,
            thread,
            now,
            key,
            check_in,
            InitialCheck::LegacyCheck,
        )
    }

    pub fn track_open_thread_with_deadline(
        &self,
        owner: &str,
        title: &str,
        detail: Option<&str>,
        origin: Option<&str>,
        thread: Option<&str>,
        now: &str,
        key: &str,
        check_in: Option<&str>,
    ) -> Result<OpenThread, StoreError> {
        self.track_open_thread_timed(
            owner,
            title,
            detail,
            origin,
            thread,
            now,
            key,
            check_in,
            InitialCheck::Deadline,
        )
    }

    fn track_open_thread_timed(
        &self,
        owner: &str,
        title: &str,
        detail: Option<&str>,
        origin: Option<&str>,
        thread: Option<&str>,
        now: &str,
        key: &str,
        check_in: Option<&str>,
        timing: InitialCheck,
    ) -> Result<OpenThread, StoreError> {
        let now = norm(now)?;
        let check_in = check_in.map(norm).transpose()?;
        if title.trim().is_empty() || owner.trim().is_empty() || key.trim().is_empty() {
            return Err(StoreError::InvalidInput(
                "owner, title and request_key are required".into(),
            ));
        }
        let id = format!("le-{}", Uuid::new_v4());
        let default_due = norm(
            &(DateTime::parse_from_rfc3339(&now).unwrap().to_utc()
                + Duration::hours(DEFAULT_CHECK_HOURS))
            .to_rfc3339(),
        )?;
        self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let payload_hash = format!(
                "{:x}",
                sha2::Sha256::digest(
                    format!(
                        "{}\0{}\0{}\0{}",
                        title.trim(),
                        detail.unwrap_or(""),
                        origin.unwrap_or(""),
                        timing.hash_part(check_in.as_deref())
                    )
                    .as_bytes(),
                )
            );
            let replay: Option<(String, String, String, Option<String>)> = tx
                .query_row(
                    "SELECT item_id,actor,action,payload_hash FROM loose_changes WHERE request_key=?1",
                    [key],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()?;
            if let Some((existing, actor, action, saved_hash)) = replay {
                let item: OpenThread =
                    tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [existing], row)?;
                if actor == owner
                    && item.owner == owner
                    && action == "track"
                    && saved_hash.as_deref() == Some(payload_hash.as_str())
                {
                    tx.commit()?;
                    return Ok(item);
                }
                return Err(rusqlite::Error::InvalidQuery);
            }
            if let Some(origin) = origin {
                let old: Option<OpenThread> = tx
                    .query_row(&format!("{SELECT} WHERE origin_message=?1 AND kind='thread'"), [origin], row)
                    .optional()?;
                if let Some(item) = old {
                    if item.owner == owner {
                        tx.commit()?;
                        return Ok(item);
                    }
                    return Err(rusqlite::Error::InvalidQuery);
                }
            }
            if let Some(due) = check_in.as_deref() {
                if due <= now.as_str() {
                    return Err(rusqlite::Error::InvalidQuery);
                }
            }
            let due = check_in.clone().unwrap_or(default_due);
            let hold = timing.hold(check_in.as_deref());
            let deadline = hold.is_none().then_some(due.as_str());
            let initial_snoozes = i64::from(hold.is_some());
            tx.execute(
                "INSERT INTO open_threads(id,owner,title,detail,origin_message,thread_id,state,next_check_at,snoozes,created_at,updated_at,source,deadline_at,not_before) VALUES(?1,?2,?3,?4,?5,?6,'open',?7,?8,?9,?9,?10,?11,?12)",
                params![id, owner, title.trim(), detail, origin, thread, due, initial_snoozes, now, crate::review_limits::source(), deadline, hold],
            )?;
            tx.execute(
                "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key,payload_hash) VALUES(?1,1,1,?2,'track',?3,?4,?5)",
                params![id, owner, now, key, payload_hash],
            )?;
            let item = tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [id], row)?;
            tx.commit()?;
            Ok(item)
        })
        .map_err(|e| match e {
            StoreError::Sqlite(rusqlite::Error::InvalidQuery) => StoreError::InvalidInput(
                "origin or request_key conflicts with an existing Open Thread, or check_in is not in the future".into(),
            ),
            other => other,
        })
    }
    pub fn list_open_threads(
        &self,
        owner: Option<&str>,
        state: Option<&str>,
    ) -> Result<Vec<OpenThread>, StoreError> {
        if let Some(s) = state.filter(|s| !STATES.contains(s)) {
            return Err(StoreError::InvalidInput(format!("invalid state {s}")));
        }
        self.with_read_connection(|c|{let mut q=c.prepare(&format!("{SELECT} WHERE kind='thread' AND (?1 IS NULL OR owner=?1) AND (?2 IS NULL OR state=?2) ORDER BY next_check_at,id"))?;let rows=q.query_map(params![owner,state],row)?;rows.collect::<Result<Vec<_>,_>>()})
    }
    pub fn list_open_threads_page(
        &self,
        owner: &str,
        state: Option<&str>,
        thread_id: Option<&str>,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<OpenThreadPage, StoreError> {
        if let Some(s) = state.filter(|s| !STATES.contains(s)) {
            return Err(StoreError::InvalidInput(format!("invalid state {s}")));
        }
        if owner.trim().is_empty() {
            return Err(StoreError::InvalidInput("owner is required".into()));
        }
        let (cursor_at, cursor_id) = match cursor {
            Some(raw) => {
                let Some((at, id)) = raw.split_once('|') else {
                    return Err(StoreError::InvalidInput("invalid cursor".into()));
                };
                if id.is_empty() {
                    return Err(StoreError::InvalidInput("invalid cursor".into()));
                }
                (Some(norm(at)?), Some(id.to_string()))
            }
            None => (None, None),
        };
        let limit = limit.clamp(1, 100);
        self.with_read_connection(|c| {
            let mut q = c.prepare(&format!(
                "{SELECT} WHERE kind='thread' AND owner=?1 AND (?2 IS NULL OR state=?2) AND (?3 IS NULL OR thread_id=?3)
                   AND (?4 IS NULL OR next_check_at > ?4 OR (next_check_at = ?4 AND id > ?5))
                 ORDER BY next_check_at,id LIMIT ?6"
            ))?;
            let rows = q.query_map(
                params![
                    owner,
                    state,
                    thread_id,
                    cursor_at,
                    cursor_id,
                    limit as i64 + 1
                ],
                row,
            )?;
            let mut items = rows.collect::<Result<Vec<_>, _>>()?;
            let next_cursor = if items.len() > limit {
                items.truncate(limit);
                items.last()
                    .map(|item| format!("{}|{}", item.next_check_at, item.id))
            } else {
                None
            };
            Ok(OpenThreadPage { items, next_cursor })
        })
    }

    pub fn settle_desk_events_with_provenance(
        &self,
        agent: &str,
        ids: &[String],
        via: &str,
        link: Option<&str>,
        now: &str,
    ) -> Result<Vec<super::desk_inbox::DeskEvent>, StoreError> {
        let now = norm(now)?;
        let mut output = Vec::new();
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;for id in ids{let changed=tx.execute("UPDATE desk_inbox SET resolved_at=?3,resolution='ack',settled_via=?4,settled_link=?5,updated_at=?3 WHERE agent_id=?1 AND id=?2 AND resolved_at IS NULL",params![agent,id,now,via,link])?;if changed==1{let e:Option<super::desk_inbox::DeskEvent>=tx.query_row("SELECT id,agent_id,kind,thread_id,reply_thread,source_ref,priority,is_mention,summary,payload_json,deadline_at,wake,created_at,updated_at,delivered_at,presented_at,resolved_at,resolution,attempts FROM desk_inbox WHERE id=?1",[id],|r|{let payload:String=r.get(9)?;Ok(super::desk_inbox::DeskEvent{id:r.get(0)?,agent_id:r.get(1)?,kind:r.get(2)?,thread_id:r.get(3)?,reply_thread:r.get(4)?,source_ref:r.get(5)?,priority:r.get(6)?,is_mention:r.get::<_,i64>(7)?!=0,summary:r.get(8)?,payload:serde_json::from_str(&payload).unwrap_or_default(),deadline_at:r.get(10)?,wake:r.get::<_,i64>(11)?!=0,created_at:r.get(12)?,updated_at:r.get(13)?,delivered_at:r.get(14)?,presented_at:r.get(15)?,resolved_at:r.get(16)?,resolution:r.get(17)?,attempts:r.get(18)?})}).optional()?;if let Some(e)=e{output.push(e)}}}tx.commit()?;Ok(())})?;
        Ok(output)
    }
    pub fn update_open_thread(
        &self,
        id: &str,
        owner: &str,
        version: i64,
        state: Option<&str>,
        check_in: Option<&str>,
        task_id: Option<&str>,
        reason: Option<&str>,
        actor: &str,
        key: &str,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        if let Some(s) = state.filter(|s| !STATES.contains(s)) {
            return Err(StoreError::InvalidInput(format!("invalid state {s}")));
        }
        if state.is_some_and(|s| matches!(s, "done" | "dropped"))
            && reason.is_none_or(|r| r.trim().is_empty())
        {
            return Err(StoreError::InvalidInput(
                "done and dropped require reason".into(),
            ));
        }
        let due = check_in.map(norm).transpose()?;
        let now = norm(now)?;
        self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let old: Option<OpenThread> = tx
                .query_row(
                    &format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3 AND kind='thread'"),
                    params![id, owner, version],
                    row,
                )
                .optional()?;
            let Some(old) = old else {
                tx.commit()?;
                return Ok(None);
            };
            if state == Some("done") && old.require_artifact_delivery {
                return Err(rusqlite::Error::InvalidParameterName(
                    "This request stays open until you attach the selected artifact version in the original chat".into(),
                ));
            }
            if state == Some("done") && old.state == "tasked" && old.task_fulfills
                && tx.query_row("SELECT NOT EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND status='done')",
                    params![old.task_id], |r| r.get::<_,bool>(0))?
            {
                return Err(rusqlite::Error::InvalidParameterName(
                    "The fulfilling task must finish with any required review before closing this follow-up".into(),
                ));
            }
            if state == Some("done") && !matches!(old.state.as_str(), "open" | "asked" | "tasked") {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let state = state.unwrap_or(&old.state);
            let closing = matches!(state, "tasked" | "done" | "dropped" | "dormant");
            let phase = if closing {
                "off"
            } else if state == "open" {
                "scheduled"
            } else {
                old.phase.as_str()
            };
            let completion = (state == "done").then(|| reason.unwrap_or("done").to_string());
            let n = tx.execute(
                "UPDATE open_threads SET state=?4,next_check_at=COALESCE(?5,next_check_at),task_id=COALESCE(?6,task_id),version=version+1,
                   phase=?7,completion_note=COALESCE(?8,completion_note),
                   check_event=CASE WHEN ?9 THEN NULL ELSE check_event END,
                   check_inbox_id=CASE WHEN ?9 THEN NULL ELSE check_inbox_id END,
                   check_version=CASE WHEN ?9 THEN NULL ELSE check_version END,
                   updated_at=?10
                 WHERE id=?1 AND owner=?2 AND version=?3 AND kind='thread'",
                params![id, owner, version, state, due, task_id, phase, completion, closing, now],
            )?;
            if n != 1 {
                tx.commit()?;
                return Ok(None);
            }
            if closing {
                retire_open_thread_check_tx(&tx, &old, &now)?;
            }
            tx.execute(
                "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,?5,?6,?7)",
                params![
                    id,
                    version + 1,
                    old.cycle,
                    actor,
                    if state == old.state { "update" } else { state },
                    now,
                    key
                ],
            )?;
            let item = tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [id], row)?;
            tx.commit()?;
            Ok(Some(item))
        })
        .map_err(|e| match e {
            StoreError::Sqlite(rusqlite::Error::InvalidParameterName(message)) => {
                StoreError::InvalidInput(message)
            }
            StoreError::Sqlite(rusqlite::Error::InvalidQuery) => StoreError::InvalidInput(
                "only an open, asked or tasked Open Thread can be marked done".into(),
            ),
            other => other,
        })
    }
    pub fn edit_open_thread(
        &self,
        id: &str,
        owner: &str,
        version: i64,
        title: Option<&str>,
        detail: Option<&str>,
        key: &str,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        self.edit_open_thread_with_output(id, owner, version, title, detail, None, key, now)
    }

    pub(crate) fn edit_open_thread_with_output(
        &self,
        id: &str,
        owner: &str,
        version: i64,
        title: Option<&str>,
        detail: Option<&str>,
        output: Option<&serde_json::Value>,
        key: &str,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        let now = norm(now)?;
        if title.is_some_and(|t| t.trim().is_empty()) {
            return Err(StoreError::InvalidInput("title must not be empty".into()));
        }
        self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let old: Option<OpenThread> = tx
                .query_row(
                    &format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3 AND (state='open' OR (?4 AND require_artifact_delivery=1 AND state IN ('asked','tasked'))) AND kind='thread'"),
                    params![id, owner, version, output.is_some()],
                    row,
                )
                .optional()?;
            let Some(old) = old else {
                tx.commit()?;
                return Ok(None);
            };
            if output.is_some() && !old.require_artifact_delivery {
                return Err(rusqlite::Error::InvalidParameterName("not an artifact request".into()));
            }
            let binding = output.map(|o| serde_json::json!({"owner":owner, "cycle":old.cycle, "output":o}).to_string());
            let n = tx.execute(
                "UPDATE open_threads SET title=COALESCE(?4,title),detail=COALESCE(?5,detail),selected_artifact_json=COALESCE(?7,selected_artifact_json),version=version+1,updated_at=?6 WHERE id=?1 AND owner=?2 AND version=?3 AND kind='thread'",
                params![id, owner, version, title.map(str::trim), detail, now, binding],
            )?;
            if n != 1 {
                tx.commit()?;
                return Ok(None);
            }
            refresh_open_thread_check_tx(&tx, &old, title, &now)?;
            tx.execute(
                "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,?7,?5,?6)",
                params![id, version + 1, old.cycle, owner, now, key, if output.is_some() { "select_artifact" } else { "edit" }],
            )?;
            let out = tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [id], row)?;
            tx.commit()?;
            Ok(Some(out))
        })
        .map_err(|e| match e {
            StoreError::Sqlite(rusqlite::Error::InvalidParameterName(message)) => {
                StoreError::InvalidInput(message)
            }
            other => other,
        })
    }
    pub fn track_open_thread_origin_with_check(
        &self,
        owner: &str,
        title: &str,
        detail: Option<&str>,
        message_id: &str,
        request_key: &str,
        now: &str,
        check_in: Option<&str>,
    ) -> Result<OpenThread, StoreError> {
        self.track_open_thread_origin_with_delivery(
            owner,
            title,
            detail,
            message_id,
            request_key,
            now,
            check_in,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn track_open_thread_origin_with_delivery(
        &self,
        owner: &str,
        title: &str,
        detail: Option<&str>,
        message_id: &str,
        request_key: &str,
        now: &str,
        check_in: Option<&str>,
        require_artifact_delivery: bool,
    ) -> Result<OpenThread, StoreError> {
        self.track_open_thread_origin_timed(
            owner,
            title,
            detail,
            message_id,
            request_key,
            now,
            check_in,
            require_artifact_delivery,
            InitialCheck::LegacyCheck,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn track_open_thread_origin_with_deadline(
        &self,
        owner: &str,
        title: &str,
        detail: Option<&str>,
        message_id: &str,
        request_key: &str,
        now: &str,
        check_in: Option<&str>,
        require_artifact_delivery: bool,
    ) -> Result<OpenThread, StoreError> {
        self.track_open_thread_origin_timed(
            owner,
            title,
            detail,
            message_id,
            request_key,
            now,
            check_in,
            require_artifact_delivery,
            InitialCheck::Deadline,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn track_open_thread_origin_timed(
        &self,
        owner: &str,
        title: &str,
        detail: Option<&str>,
        message_id: &str,
        request_key: &str,
        now: &str,
        check_in: Option<&str>,
        require_artifact_delivery: bool,
        timing: InitialCheck,
    ) -> Result<OpenThread, StoreError> {
        let now = norm(now)?;
        let check_in = check_in.map(norm).transpose()?;
        if title.trim().is_empty() || owner.trim().is_empty() || request_key.trim().is_empty() {
            return Err(StoreError::InvalidInput(
                "owner, title and request_key are required".into(),
            ));
        }
        self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let item = track_open_thread_origin_tx(
                &tx,
                owner,
                title,
                detail,
                message_id,
                request_key,
                &now,
                check_in.as_deref(),
                timing,
            )?;
            let item = if require_artifact_delivery && !item.require_artifact_delivery {
                if !matches!(item.state.as_str(), "open" | "asked" | "tasked")
                    || artifact_destination_tx(&tx, &item)?.is_none()
                {
                    return Err(rusqlite::Error::InvalidParameterName(
                        "Artifact delivery requires an open request from a human group chat or direct chat".into(),
                    ));
                }
                tx.execute(
                    "UPDATE open_threads SET require_artifact_delivery=1 WHERE id=?1",
                    [&item.id],
                )?;
                tx.query_row(&format!("{SELECT} WHERE id=?1"), [&item.id], row)?
            } else {
                item
            };
            tx.commit()?;
            Ok(item)
        })
        .map_err(|e| match e {
            StoreError::Sqlite(rusqlite::Error::InvalidParameterName(message)) => {
                StoreError::InvalidInput(message)
            }
            StoreError::Sqlite(rusqlite::Error::InvalidQuery | rusqlite::Error::QueryReturnedNoRows) => {
                StoreError::InvalidInput(
                    "origin is unavailable, ineligible, already owned by another desk, or check_in is not in the future".into(),
                )
            }
            other => other,
        })
    }

    pub fn sweep_loose_end_reviews(
        &self,
        now: &str,
        local_day: &str,
    ) -> Result<Vec<String>, StoreError> {
        let now = norm(now)?;
        if local_day.trim().is_empty() {
            return Err(StoreError::InvalidInput("local_day is required".into()));
        }
        let now_dt = DateTime::parse_from_rfc3339(&now)
            .map_err(|_| StoreError::InvalidInput("timestamp must be RFC3339".into()))?
            .to_utc();
        let older_than = (now_dt - Duration::hours(48)).to_rfc3339();
        let oldest = (now_dt - Duration::days(7)).to_rfc3339();
        let owners = self.with_connection(|c| {
            let mut stmt = c.prepare("SELECT id FROM agents WHERE status = 'active' UNION SELECT owner FROM loose_origins ORDER BY 1")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let mut enqueued = Vec::new();
        for owner in owners {
            let created = self.with_connection(|c| {
                let tx = c.unchecked_transaction()?;
                let latest: Option<(String, String, String)> = tx
                    .query_row(
                        "SELECT local_day,cutoff,event_id FROM loose_reviews WHERE owner=?1 ORDER BY local_day DESC LIMIT 1",
                        [owner.as_str()],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .optional()?;
                let Some((latest_day, cutoff, _latest_event)) = latest else {
                    tx.execute(
                        "INSERT INTO loose_reviews(owner,local_day,cutoff,event_id,candidates_json) VALUES(?1,?2,?3,'','[]')",
                        params![owner, local_day, encode_review_cutoff(&now, REVIEW_CURSOR_HIGH)],
                    )?;
                    tx.commit()?;
                    return Ok(None);
                };
                if latest_day == local_day {
                    tx.commit()?;
                    return Ok(None);
                }
                let Some((start_ts, start_id)) = decode_review_cutoff(&cutoff) else {
                    return Err(rusqlite::Error::InvalidQuery);
                };
                tx.execute(
                    "UPDATE desk_inbox SET resolved_at=?2,resolution='expired',updated_at=?2
                     WHERE agent_id=?1 AND kind='loose_end_review' AND resolved_at IS NULL",
                    params![owner, now],
                )?;

                let mut stmt = tx.prepare(&format!(
                    "SELECT DISTINCT lo.message_id,be.created_at,be.payload_json
                     FROM loose_origins lo
                     JOIN desk_inbox di ON di.id = lo.inbox_id AND di.agent_id = lo.owner
                     JOIN board_events be ON be.event_id = lo.message_id
                     WHERE {}
                       AND (di.resolved_at > ?2 OR (di.resolved_at = ?2 AND lo.message_id > ?3))
                       AND di.resolved_at <= ?4 AND di.resolved_at >= ?5
                       AND NOT EXISTS(SELECT 1 FROM loose_reviews lr, json_each(lr.candidates_json) c
                         WHERE lr.owner = ?1 AND json_extract(c.value, '$.id') = lo.message_id)
                     ORDER BY be.created_at DESC,lo.message_id",
                    review_candidate_filter_sql()
                ))?;
                let rows = stmt
                    .query_map(params![owner, start_ts, start_id, now, oldest], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                drop(stmt);
                let mut candidates = Vec::new();
                let mut hidden = 0;
                for (message_id, asked_at, payload_raw) in rows {
                    let older = asked_at < older_than;
                    let shown = candidates
                        .iter()
                        .filter(|c: &&serde_json::Value| c["older"] == older)
                        .count();
                    if shown >= REVIEW_MAX_CANDIDATES {
                        hidden += 1;
                        continue;
                    }
                    let payload: serde_json::Value =
                        serde_json::from_str(&payload_raw).unwrap_or_default();
                    candidates.push(serde_json::json!({
                        "id": message_id,
                        "excerpt": review_excerpt(&payload),
                        "older": older,
                    }));
                }
                // Anything not listed keeps the cursor back; offered ones never return.
                let new_cutoff = if hidden > 0 {
                    encode_review_cutoff(&start_ts, &start_id)
                } else {
                    encode_review_cutoff(&now, REVIEW_CURSOR_HIGH)
                };
                let candidates_json = serde_json::to_string(&candidates)
                    .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                let mut event_id = String::new();
                if !candidates.is_empty() {
                    let raw = Uuid::new_v4().simple().to_string();
                    event_id = format!("ev-{}", &raw[..10]);
                    let count = candidates.len();
                    let mut summary = format!(
                        "Daily review: {count} user message{} closed with no clear answer. Check whether each was dealt with.",
                        if count == 1 { " was" } else { "s were" }
                    );
                    if hidden > 0 {
                        summary.push_str(&format!(" {hidden} more will follow tomorrow."));
                    }
                    let payload = serde_json::json!({
                        "review_id": event_id,
                        "local_day": local_day,
                        "candidates": candidates,
                    });
                    tx.execute(
                        "INSERT INTO desk_inbox(id,agent_id,kind,thread_id,reply_thread,source_ref,priority,is_mention,summary,payload_json,deadline_at,wake,created_at,updated_at,attempts)
                         VALUES(?1,?2,'loose_end_review',NULL,NULL,?3,5,0,?4,?5,NULL,1,?6,?6,0)",
                        params![
                            event_id,
                            owner,
                            format!("loose-review:{owner}:{local_day}"),
                            summary,
                            payload.to_string(),
                            now
                        ],
                    )?;
                }
                tx.execute(
                    "INSERT INTO loose_reviews(owner,local_day,cutoff,event_id,candidates_json) VALUES(?1,?2,?3,?4,?5)",
                    params![owner, local_day, new_cutoff, event_id, candidates_json],
                )?;
                tx.commit()?;
                Ok((!event_id.is_empty()).then_some(event_id))
            })?;
            if let Some(event_id) = created {
                enqueued.push(event_id);
            }
        }
        Ok(enqueued)
    }

    pub fn accept_loose_end_review(
        &self,
        owner: &str,
        review_id: &str,
        ids: &[String],
        now: &str,
    ) -> Result<Vec<LooseReviewOutcome>, StoreError> {
        let now = norm(now)?;
        if owner.trim().is_empty() || review_id.trim().is_empty() || ids.is_empty() {
            return Err(StoreError::InvalidInput(
                "owner, review_id and at least one id are required".into(),
            ));
        }
        let outcomes: Result<_, StoreError> = self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let review: Option<(String, String, Option<String>)> = tx
                .query_row(
                    "SELECT lr.owner,lr.candidates_json,di.resolved_at
                     FROM loose_reviews lr
                     JOIN desk_inbox di ON di.id = lr.event_id AND di.agent_id = lr.owner
                     WHERE lr.event_id=?1",
                    [review_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            let Some((review_owner, candidates_raw, resolved_at)) = review else {
                return Err(rusqlite::Error::InvalidQuery);
            };
            if review_owner != owner {
                return Err(rusqlite::Error::InvalidQuery);
            }
            if resolved_at.is_some() {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let offered_values: Vec<serde_json::Value> =
                serde_json::from_str(&candidates_raw).unwrap_or_default();
            let mut offered: std::collections::HashMap<String, String> =
                std::collections::HashMap::new();
            for candidate in offered_values {
                if let Some(id) = candidate.get("id").and_then(serde_json::Value::as_str) {
                    offered.insert(
                        id.to_string(),
                        candidate
                            .get("excerpt")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or_default()
                            .to_string(),
                    );
                }
            }
            let mut unique = Vec::new();
            for id in ids {
                let id = id.trim();
                if id.is_empty() {
                    continue;
                }
                if !unique.iter().any(|seen| seen == id) {
                    unique.push(id.to_string());
                }
            }
            if unique.is_empty()
                || unique.iter().any(|id| !offered.contains_key(id.as_str()))
            {
                return Err(rusqlite::Error::InvalidQuery);
            }

            let mut outcomes = Vec::new();
            let mut created = Vec::new();
            for message_id in unique {
                let existing: Option<(String, String)> = tx
                    .query_row(
                        "SELECT id,owner FROM open_threads WHERE origin_message=?1 AND kind='thread'",
                        [message_id.as_str()],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?;
                if let Some((item_id, item_owner)) = existing {
                    let (status, reason) = if item_owner == owner {
                        ("already_tracked", None)
                    } else {
                        ("unavailable", Some("already tracked by another desk".to_string()))
                    };
                    outcomes.push(LooseReviewOutcome {
                        id: message_id,
                        status: status.into(),
                        open_thread_id: Some(item_id),
                        reason,
                    });
                    continue;
                }
                if !review_candidate_eligible_tx(&tx, owner, &message_id)? {
                    outcomes.push(LooseReviewOutcome {
                        id: message_id,
                        status: "ineligible".into(),
                        open_thread_id: None,
                        reason: Some("origin no longer passes the review filters".into()),
                    });
                    continue;
                }
                let excerpt = offered.get(&message_id).cloned().unwrap_or_default();
                let title = if excerpt.trim().is_empty() {
                    format!("Review loose end {message_id}")
                } else {
                    excerpt
                };
                let request_key = format!("review:{review_id}:{message_id}");
                match track_open_thread_origin_tx(
                    &tx,
                    owner,
                    &title,
                    None,
                    &message_id,
                    &request_key,
                    &now,
                    None,
                    InitialCheck::Deadline,
                ) {
                    Ok(item) => {
                        outcomes.push(LooseReviewOutcome {
                            id: message_id,
                            status: "tracked".into(),
                            open_thread_id: Some(item.id.clone()),
                            reason: None,
                        });
                        created.push(item);
                    }
                    Err(rusqlite::Error::InvalidQuery | rusqlite::Error::QueryReturnedNoRows) => {
                        outcomes.push(LooseReviewOutcome {
                            id: message_id,
                            status: "unavailable".into(),
                            open_thread_id: None,
                            reason: Some("origin is unavailable or no longer eligible".into()),
                        })
                    }
                    Err(error) => return Err(error),
                }
            }
            let changed = tx.execute(
                "UPDATE desk_inbox SET resolved_at=?3,resolution='ack',settled_via='loose.track',settled_link=?4,updated_at=?3
                 WHERE agent_id=?1 AND id=?2 AND resolved_at IS NULL",
                params![owner, review_id, now, review_id],
            )?;
            if changed != 1 {
                return Err(rusqlite::Error::InvalidQuery);
            }
            tx.commit()?;
            Ok((outcomes, created))
        });
        outcomes.map(|(outcomes, created)| {
            for item in created {
                item.emit_update();
            }
            outcomes
        }).map_err(|error| match error {
            StoreError::Sqlite(rusqlite::Error::InvalidQuery) => StoreError::InvalidInput(
                "review is unknown, belongs to another desk, is already settled, or ids were not offered".into(),
            ),
            other => other,
        })
    }

    pub fn queue_open_thread_chase(
        &self,
        id: &str,
        owner: &str,
        version: i64,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        let now = norm(now)?;
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let old:Option<OpenThread>=tx.query_row(&format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3 AND state='open' AND phase='queued' AND asked_message IS NOT NULL AND kind='thread'"),params![id,owner,version],row).optional()?;let Some(old)=old else{tx.commit()?;return Ok(None)};
            let due=(DateTime::parse_from_rfc3339(&now).unwrap().to_utc()+Duration::hours(72)).to_rfc3339_opts(chrono::SecondsFormat::Secs,true);
            tx.execute("UPDATE open_threads SET phase='queued',chase_due_at=?2,version=version+1,updated_at=?3 WHERE id=?1 AND version=?4 AND kind='thread'",params![id,due,now,version])?;
            tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,'chase_queued',?5,?6)",params![id,version+1,old.cycle,owner,now,format!("queue-chase:{id}:{}",old.cycle)])?;
            let item=tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"),[id],row)?;tx.commit()?;Ok(Some(item))})
    }
    pub fn mark_open_thread_action_requested(
        &self,
        id: &str,
        owner: &str,
        version: i64,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        let now = norm(now)?;
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let old:Option<OpenThread>=tx.query_row(&format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3 AND state='open' AND phase='queued' AND kind='thread'"),params![id,owner,version],row).optional()?;let Some(old)=old else{tx.commit()?;return Ok(None)};tx.execute("UPDATE open_threads SET action_requested=1,phase='action_requested',chase_due_at=?2,version=version+1,updated_at=?3 WHERE id=?1 AND version=?4 AND kind='thread'",params![id,now,now,version])?;tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,'action_requested',?5,?6)",params![id,version+1,old.cycle,owner,now,format!("action-request:{id}:{}",old.cycle)])?;let item=tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"),[id],row)?;tx.commit()?;Ok(Some(item))})
    }
    pub fn issue_open_thread_check_with_event(
        &self,
        _id: &str,
        version: i64,
        event: &super::desk_inbox::NewDeskEvent,
        deadline: &str,
        now: &str,
    ) -> Result<bool, StoreError> {
        let deadline = norm(deadline)?;
        let now = norm(now)?;
        self.with_connection(|c| {
            let tx=c.unchecked_transaction()?;
            let id=event.payload.as_ref().and_then(|p|p.get("open_thread_id")).and_then(serde_json::Value::as_str).unwrap_or("");
            let old:Option<OpenThread>=tx.query_row(&format!("{SELECT} WHERE id=?1 AND version=?2 AND state='open' AND phase IN ('scheduled','action_requested') AND kind='thread'"),params![id,version],row).optional()?;
            let Some(old)=old else { tx.commit()?; return Ok(false) };
            let watchdog = old.deadline_at.as_deref()
                .filter(|at| now.as_str() < *at && *at < deadline.as_str())
                .unwrap_or(deadline.as_str());
            let ordinal=old.checks+1;
            let source=format!("loose:{}:{}:{}",old.id,old.cycle,ordinal);
            let inbox_id=format!("de-{}",Uuid::new_v4());
            let mut payload=event.payload.as_ref().cloned().unwrap_or_else(||serde_json::json!({}));
            payload["open_thread_id"]=serde_json::json!(id);
            payload["version"]=serde_json::json!(old.version+1);
            payload["check"]=serde_json::json!(ordinal);
            tx.execute("INSERT INTO desk_inbox(id,agent_id,kind,thread_id,reply_thread,source_ref,priority,is_mention,summary,payload_json,deadline_at,wake,created_at,updated_at,attempts) VALUES(?1,?2,'loose_end',?3,?3,?4,10,0,?5,?6,?7,1,?8,?8,0)",params![inbox_id,old.owner,old.thread_id,source,event.summary,payload.to_string(),event.deadline_at,now])?;
            let changed=tx.execute("UPDATE open_threads SET phase='checking',checks=?2,check_event=?3,check_inbox_id=?4,check_version=?5,next_check_at=?6,deadline_checked_at=CASE WHEN deadline_at <= ?7 THEN coalesce(deadline_checked_at,?7) ELSE deadline_checked_at END,version=version+1,updated_at=?7 WHERE id=?1 AND version=?8 AND state='open' AND phase IN ('scheduled','action_requested') AND kind='thread'",params![id,ordinal,source,inbox_id,old.version+1,watchdog,now,old.version])?;
            if changed!=1 { return Err(rusqlite::Error::QueryReturnedNoRows); }
            tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,'system','check_issued',?4,?5)",params![id,old.version+1,old.cycle,now,format!("check:{id}:{}:{ordinal}",old.cycle)])?;
            tx.commit()?;
            Ok(true)
        })
    }
    pub fn due_open_threads(&self, now: &str, limit: usize) -> Result<Vec<OpenThread>, StoreError> {
        let now = norm(now)?;
        self.with_connection(|c|{let mut q=c.prepare(&format!("{SELECT} WHERE kind='thread' AND state='open' AND ((phase IN ('scheduled','action_requested') AND next_check_at<=?1 AND (not_before IS NULL OR not_before<=?1)) OR (phase='checking' AND next_check_at<=?1 AND (check_event IS NOT NULL OR (check_inbox_id IS NULL AND check_version IS NULL)))) ORDER BY next_check_at,id LIMIT ?2"))?;let rows=q.query_map(params![now,limit.min(100) as i64],row)?;rows.collect::<Result<Vec<_>,_>>()})
    }
    pub(crate) fn follow_up_checked_since(
        &self,
        owner: &str,
        since: &str,
    ) -> Result<bool, StoreError> {
        let since = norm(since)?;
        self.with_connection(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM desk_inbox WHERE agent_id=?1 AND kind='loose_end'
                   AND source_ref LIKE 'loose:%' AND created_at>?2)",
                params![owner, since],
                |r| r.get(0),
            )
        })
    }
    /// Task reconciliation owns progress and completion. At the deadline, let
    /// the owning desk look once, without making a task, a human ask or a chase.
    /// Follow-ups waiting on the same task share that look.
    pub(crate) fn check_linked_open_thread_deadlines(
        &self,
        now: &str,
        limit: usize,
    ) -> Result<Vec<OpenThread>, StoreError> {
        let now = norm(now)?;
        self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let mut items = {
                let mut q = tx.prepare(&format!(
                    "{SELECT} INDEXED BY open_threads_link_deadline WHERE kind='thread' AND state='tasked' AND deadline_at IS NOT NULL
                       AND deadline_at<=?1 AND deadline_checked_at IS NULL
                       AND (not_before IS NULL OR not_before<=?1)
                       AND EXISTS (SELECT 1 FROM tasks t WHERE t.id=open_threads.task_id
                                   AND t.status NOT IN ('done','failed','cancelled'))
                     ORDER BY deadline_at,id LIMIT ?2"
                ))?;
                q.query_map(params![now, limit.min(100) as i64], row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?
            };
            let mut asked: std::collections::HashMap<(String, Option<String>), String> =
                std::collections::HashMap::new();
            let titles: Vec<_> = items
                .iter()
                .map(|i| (i.owner.clone(), i.task_id.clone(), format!("‘{}’ ({})", i.title, i.id)))
                .collect();
            for item in &mut items {
                let shared = asked.get(&(item.owner.clone(), item.task_id.clone())).cloned();
                let first = shared.is_none();
                let id = shared.unwrap_or_else(|| format!("de-{}", Uuid::new_v4()));
                asked.insert((item.owner.clone(), item.task_id.clone()), id.clone());
                let title = titles
                    .iter()
                    .filter(|(owner, task, _)| *owner == item.owner && *task == item.task_id)
                    .map(|(_, _, title)| title.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                let source = format!("loose-deadline:{}:{}", item.id, item.cycle);
                let version = item.version + 1;
                let payload = serde_json::json!({
                    "open_thread_id": item.id, "task_id": item.task_id,
                    "deadline_at": item.deadline_at, "cycle": item.cycle, "version": version,
                });
                let summary = format!(
                    "Check the linked task for {}. Its follow-up deadline has arrived. Keep any required review open; only contact the user if there is a new decision for them.",
                    title
                );
                if first {
                tx.execute(
                    "INSERT INTO desk_inbox(id,agent_id,kind,thread_id,reply_thread,source_ref,priority,is_mention,summary,payload_json,wake,created_at,updated_at)
                     VALUES(?1,?2,'loose_end',?3,?3,?4,10,0,?5,?6,1,?7,?7)",
                    params![id, item.owner, item.thread_id, source, summary, payload.to_string(), now],
                )?;
                }
                tx.execute(
                    "UPDATE open_threads SET deadline_checked_at=?3,check_inbox_id=?4,version=?5,updated_at=?3
                     WHERE id=?1 AND version=?2 AND state='tasked' AND deadline_checked_at IS NULL",
                    params![item.id, item.version, now, id, version],
                )?;
                tx.execute(
                    "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key)
                     VALUES(?1,?2,?3,'system','linked_deadline_check',?4,?5)",
                    params![item.id, version, item.cycle, now, source],
                )?;
                item.version = version;
                item.check_inbox_id = Some(id);
            }
            tx.commit()?;
            Ok(items)
        })
    }
    #[cfg(test)]
    pub fn reconcile_open_thread_tasks(
        &self,
        now: &str,
        limit: usize,
    ) -> Result<usize, StoreError> {
        Ok(self.reconcile_open_thread_task_updates(now, limit)?.len())
    }

    pub(crate) fn reconcile_open_thread_task_updates(
        &self,
        now: &str,
        limit: usize,
    ) -> Result<Vec<OpenThread>, StoreError> {
        let now = norm(now)?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let candidates = self.with_connection(|c| {
            let mut q = c.prepare(
                "SELECT ot.id,ot.task_id FROM open_threads ot
                   LEFT JOIN tasks t ON t.id=ot.task_id
                 WHERE ot.kind='thread' AND ot.task_id IS NOT NULL AND ot.state='tasked'
                   AND (t.id IS NULL OR t.status IN ('done','failed','cancelled'))
                 ORDER BY ot.id LIMIT ?1",
            )?;
            let rows = q.query_map([limit.min(100) as i64], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let mut changed = Vec::new();
        for (id, task_id) in candidates {
            let updated = self.with_connection(|c| {
                let tx = c.unchecked_transaction()?;
                let Some(item) = tx
                    .query_row(
                        &format!("{SELECT} WHERE id=?1 AND task_id=?2 AND state='tasked' AND kind='thread'"),
                        params![id, task_id],
                        row,
                    )
                    .optional()?
                else {
                    tx.commit()?;
                    return Ok(None);
                };
                let scope_query = format!(
                    "SELECT t.status,t.result_json,{LINKED_TASK_SCOPE_SQL}
                     FROM tasks t LEFT JOIN task_state ts ON ts.task_id=t.id WHERE t.id=?1"
                );
                let task_row: Option<(String, Option<String>, String)> = tx
                    .query_row(
                        &scope_query,
                        [task_id.as_str()],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .optional()?;
                let outcome = linked_task_outcome(
                    &item,
                    &task_id,
                    item.task_fulfills,
                    task_row.as_ref().map(|(status, result, scope)| LinkedTaskState {
                        status: status.as_str(),
                        result_json: result.as_deref(),
                        scope,
                    }),
                    "done",
                );
                let (state, detach, completion, note, action) = match outcome {
                    LinkedTaskOutcome::Pending => {
                        tx.commit()?;
                        return Ok(None);
                    }
                    LinkedTaskOutcome::Close { completion, note } => {
                        ("done", false, completion, note, "task_reconciled")
                    }
                    LinkedTaskOutcome::Return { note, action } => ("open", true, None, note, action),
                };
                let new_cycle = if detach { item.cycle + 1 } else { item.cycle };
                let next_check = if detach { now.as_str() } else { item.next_check_at.as_str() };
                let phase = if detach { "scheduled" } else { "off" };
                let rows = tx.execute(
                    "UPDATE open_threads SET state=?4,phase=?5,task_id=CASE WHEN ?6 THEN NULL ELSE task_id END,
                       task_fulfills=CASE WHEN ?6 THEN 0 ELSE task_fulfills END,completion_note=COALESCE(?7,completion_note),next_check_at=?8,cycle=?9,
                       check_event=NULL,check_inbox_id=NULL,check_version=NULL,version=version+1,updated_at=?10
                     WHERE id=?1 AND owner=?2 AND version=?3 AND task_id=?11 AND state='tasked' AND kind='thread'",
                    params![
                        item.id,
                        item.owner,
                        item.version,
                        state,
                        phase,
                        detach,
                        completion,
                        next_check,
                        new_cycle,
                        now,
                        task_id
                    ],
                )?;
                if rows != 1 {
                    tx.commit()?;
                    return Ok(None);
                }
                if detach {
                    reset_open_thread_ask_tx(&tx, &item.id)?;
                }
                retire_open_thread_check_tx(&tx, &item, &now)?;
                tx.execute(
                    "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,'system',?4,?5,?6)",
                    params![
                        item.id,
                        item.version + 1,
                        new_cycle,
                        action,
                        now,
                        format!("task-reconcile:{}:{}:{}", item.id, task_id, item.version)
                    ],
                )?;
                insert_open_thread_note_tx(
                    &tx,
                    &item,
                    new_cycle,
                    &format!("task:{task_id}:{}", item.version + 1),
                    note,
                    &now,
                )?;
                let updated = tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"),
                    [&item.id], row)?;
                tx.commit()?;
                Ok(Some(updated))
            })?;
            if let Some(updated) = updated {
                changed.push(updated);
            }
        }
        Ok(changed)
    }
    pub fn link_open_thread_task(
        &self,
        id: &str,
        owner: &str,
        version: i64,
        task_id: &str,
        fulfills: bool,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        let now = norm(now)?;
        self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let old: Option<OpenThread> = tx
                .query_row(
                    &format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3 AND kind='thread'"),
                    params![id, owner, version],
                    row,
                )
                .optional()?;
            let Some(old) = old else {
                tx.commit()?;
                return Ok(None);
            };
            if !matches!(old.state.as_str(), "open" | "asked" | "tasked") {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let scope_query = format!(
                "SELECT t.status,t.result_json,t.title,{LINKED_TASK_SCOPE_SQL}
                 FROM tasks t LEFT JOIN task_state ts ON ts.task_id=t.id WHERE t.id=?1"
            );
            let task_row: Option<(String, Option<String>, String, String)> = tx
                .query_row(
                    &scope_query,
                    [task_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()?;
            let Some((status, result_json, task_title, scope)) = task_row else {
                return Err(rusqlite::Error::QueryReturnedNoRows);
            };
            let outcome = linked_task_outcome(
                &old,
                task_id,
                fulfills,
                Some(LinkedTaskState {
                    status: status.as_str(),
                    result_json: result_json.as_deref(),
                    scope: &scope,
                }),
                &task_title,
            );
            let (state, linked_task, linked_fulfills, phase, next, cycle, completion, note, action) =
                match outcome {
                    LinkedTaskOutcome::Pending => (
                        "tasked", Some(task_id), fulfills, "off", old.next_check_at.clone(),
                        old.cycle, None, None, "task_link",
                    ),
                    LinkedTaskOutcome::Close { completion, note } => (
                        "done", Some(task_id), fulfills, "off", old.next_check_at.clone(),
                        old.cycle, completion, Some(note), "task_reconciled",
                    ),
                    LinkedTaskOutcome::Return { note, action } => (
                        "open", None, false, "scheduled", now.clone(),
                        old.cycle + 1, None, Some(note), action,
                    ),
                };
            let changed = tx.execute(
                "UPDATE open_threads SET state=?4,phase=?5,task_id=?6,task_fulfills=?7,next_check_at=?8,cycle=?9,
                   completion_note=COALESCE(?10,completion_note),check_event=NULL,check_inbox_id=NULL,check_version=NULL,
                   version=version+1,updated_at=?11
                 WHERE id=?1 AND owner=?2 AND version=?3 AND state IN ('open','asked','tasked') AND kind='thread'",
                params![
                    id,
                    owner,
                    version,
                    state,
                    phase,
                    linked_task,
                    linked_fulfills,
                    next,
                    cycle,
                    completion,
                    now
                ],
            )?;
            if changed != 1 {
                return Err(rusqlite::Error::QueryReturnedNoRows);
            }
            if state == "open" {
                reset_open_thread_ask_tx(&tx, id)?;
            }
            retire_open_thread_check_tx(&tx, &old, &now)?;
            tx.execute(
                "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,?5,?6,?7)",
                params![
                    id,
                    version + 1,
                    cycle,
                    owner,
                    action,
                    now,
                    format!("task-link:{id}:{task_id}:{version}")
                ],
            )?;
            if let Some(note) = note {
                insert_open_thread_note_tx(
                    &tx,
                    &old,
                    cycle,
                    &format!("link:{task_id}:{}", version + 1),
                    note,
                    &now,
                )?;
            }
            let item = tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [id], row)?;
            tx.commit()?;
            Ok(Some(item))
        })
        .map_err(|e| match e {
            StoreError::Sqlite(rusqlite::Error::InvalidQuery) => StoreError::InvalidInput(
                "only an open, asked or tasked Open Thread can be linked to a task".into(),
            ),
            StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows) => {
                StoreError::InvalidInput("task not found or Open Thread changed".into())
            }
            other => other,
        })
    }
    pub fn snooze_open_thread(
        &self,
        id: &str,
        owner: &str,
        version: i64,
        check_in: &str,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        let now = norm(now)?;
        let due = norm(check_in)?;
        if due <= now {
            return Err(StoreError::InvalidInput(
                "check_in must be in the future".into(),
            ));
        }
        self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let old = tx.query_row(
                &format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3 AND state='open' AND kind='thread'"),
                params![id, owner, version], row,
            ).optional()?;
            let Some(old) = old else { return Ok(None) };
            if old.snoozes >= 2 {
                return Err(rusqlite::Error::InvalidParameterName("Open Thread has reached the two-snooze limit".into()));
            }
            let deadline_seen: bool = tx.query_row("SELECT deadline_checked_at IS NOT NULL FROM open_threads WHERE id=?1", [id], |r| r.get(0))?;
            if !deadline_seen && old.deadline_at.as_deref().is_some_and(|at| at < due.as_str()) {
                return Err(rusqlite::Error::InvalidParameterName("Choose a check at or before the follow-up deadline".into()));
            }
            let changed = tx.execute(
                "UPDATE open_threads SET phase='scheduled',check_event=NULL,check_inbox_id=NULL,check_version=NULL,
                   next_check_at=?4,not_before=?4,snoozes=snoozes+1,version=version+1,updated_at=?5
                 WHERE id=?1 AND owner=?2 AND version=?3 AND kind='thread'",
                params![id, owner, version, due, now],
            )?;
            if changed != 1 { return Ok(None); }
            retire_open_thread_check_tx(&tx, &old, &now)?;
            tx.execute(
                "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key)
                 VALUES(?1,?2,?3,?4,'snooze',?5,?6)",
                params![id, version + 1, old.cycle, owner, now, format!("snooze:{id}:{version}")],
            )?;
            let out = tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [id], row)?;
            tx.commit()?;
            Ok(Some(out))
        }).map_err(|e| match e {
            StoreError::Sqlite(rusqlite::Error::InvalidParameterName(message)) => StoreError::InvalidInput(message),
            other => other,
        })
    }
    pub fn expire_open_thread_check(
        &self,
        id: &str,
        event_id: &str,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        let now = norm(now)?;
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let old:Option<OpenThread>=tx.query_row(&format!("{SELECT} WHERE id=?1 AND (check_inbox_id=?2 OR (?2='' AND check_event IS NULL AND check_inbox_id IS NULL AND check_version IS NULL)) AND state='open' AND phase='checking' AND next_check_at<=?3 AND kind='thread'"),params![id,event_id,now],row).optional()?;let Some(old)=old else{tx.commit()?;return Ok(None)};
            let exhausted = old.checks>=3;
            // Early owner checks may run out before a long deadline. Reserve one
            // final check at the deadline instead of parking the thread too soon.
            let final_due = if exhausted && old.deadline_at.is_some() && !old.action_requested {
                tx.query_row("SELECT deadline_at FROM open_threads WHERE id=?1 AND deadline_checked_at IS NULL", [id],
                    |r| r.get::<_,String>(0)).optional()?
            } else { None };
            let (state,phase,park) = if exhausted && old.action_requested {
                ("dormant", "off", Some("owner_missed"))
            } else if final_due.is_some() {
                ("open", "scheduled", None)
            } else if exhausted && old.deadline_at.is_some() {
                // A missed private review is not evidence that the human owes a decision.
                ("open", "waiting_evidence", None)
            } else if exhausted {
                ("open", "queued", None)
            } else {
                ("open", "scheduled", None)
            };
            let due=final_due.as_deref().unwrap_or(now.as_str()).max(now.as_str());
            let changed=tx.execute("UPDATE open_threads SET state=?2,phase=?3,park_reason=?4,queued_at=CASE WHEN ?3='queued' THEN ?5 ELSE NULL END,check_event=NULL,check_inbox_id=NULL,check_version=NULL,next_check_at=?6,version=version+1,updated_at=?7 WHERE id=?1 AND version=?8 AND kind='thread'",
                params![id,state,phase,park,due,due,now,old.version])?;
            if changed!=1{tx.commit()?;return Ok(None)}
            if let Some(row_id)=old.check_inbox_id.as_deref(){tx.execute("UPDATE desk_inbox SET resolved_at=?2,resolution='superseded',updated_at=?2 WHERE id=?1 AND resolved_at IS NULL",params![row_id,now])?;}
            tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,'system','check_expired',?4,?5)",params![id,old.version+1,old.cycle,now,format!("expire:{id}:{event_id}")])?;
            let item=tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"),[id],row)?;tx.commit()?;Ok(Some(item))})
    }
}

/// Actions the human may take on an Open Thread, computed server-side so the
/// client never encodes the state machine.
pub fn allowed_open_thread_actions(item: &OpenThread) -> Vec<&'static str> {
    match item.state.as_str() {
        "open" | "asked" => vec!["do", "later", "drop", "edit"],
        "tasked" => vec!["drop"],
        "dropped" | "dormant" => vec!["revive"],
        _ => vec![],
    }
}

#[derive(Debug)]
pub enum DecideError {
    NotFound,
    Conflict(Box<OpenThread>),
    Invalid(String),
}

impl From<StoreError> for DecideError {
    fn from(e: StoreError) -> Self {
        DecideError::Invalid(e.to_string())
    }
}

#[derive(Debug)]
pub enum DecideOutcome {
    Applied(OpenThread),
    Replayed(OpenThread),
}

/// One human decision against an Open Thread. `card` marks a decision tapped on
/// a chase post, which must prove it saw the exact ask that was posted.
pub struct OpenThreadDecision<'a> {
    pub id: &'a str,
    pub action: &'a str,
    pub version: i64,
    pub cycle: i64,
    pub asked_message: Option<&'a str>,
    pub thread_id: Option<&'a str>,
    pub posted_version: Option<i64>,
    pub card: bool,
    pub until: Option<&'a str>,
    pub title: Option<&'a str>,
    pub detail: Option<&'a str>,
    pub reason: Option<&'a str>,
    pub request_key: &'a str,
    pub now: &'a str,
}

fn decision_hash(d: &OpenThreadDecision<'_>) -> String {
    format!(
        "{:x}",
        sha2::Sha256::digest(
            format!(
                "{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}",
                d.action,
                d.id,
                d.version,
                d.cycle,
                d.asked_message.unwrap_or(""),
                d.thread_id.unwrap_or(""),
                d.posted_version.map(|v| v.to_string()).unwrap_or_default(),
                d.until.unwrap_or(""),
                d.title.unwrap_or(""),
                d.detail.unwrap_or(""),
                d.reason.unwrap_or(""),
            )
            .as_bytes(),
        )
    )
}

fn open_thread_visible_tx(
    tx: &rusqlite::Transaction<'_>,
    item: &OpenThread,
) -> rusqlite::Result<bool> {
    let Some(thread) = item.thread_id.as_deref() else {
        return Ok(false);
    };
    if thread.ends_with("|human:local") || thread.starts_with("direct:human:local|") {
        return Ok(true);
    }
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM board_participants WHERE thread_id=?1 AND actor_kind='human')",
        [thread],
        |r| r.get(0),
    )
}

fn parse_until(until: Option<&str>, now: &str) -> Result<String, DecideError> {
    let base = DateTime::parse_from_rfc3339(now)
        .map_err(|_| DecideError::Invalid("invalid clock".into()))?
        .to_utc();
    let due = match until.map(str::trim).filter(|u| !u.is_empty()) {
        None | Some("1d") => base + Duration::hours(24),
        Some("1w") => base + Duration::days(7),
        Some(raw) => DateTime::parse_from_rfc3339(raw)
            .map_err(|_| {
                DecideError::Invalid("until must be 1d, 1w or an RFC3339 timestamp".into())
            })?
            .to_utc(),
    };
    if due <= base {
        return Err(DecideError::Invalid("until must be in the future".into()));
    }
    Ok(due.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
}

impl Store {
    /// Apply a human decision (`do`, `later`, `drop`, `revive`, `edit`) to an
    /// Open Thread in one transaction: version/cycle/card identity checks,
    /// request-key idempotency, the state transition, stale check retirement
    /// and at most one owner FYI.
    pub fn decide_open_thread(
        &self,
        d: &OpenThreadDecision<'_>,
    ) -> Result<DecideOutcome, DecideError> {
        if !matches!(d.action, "do" | "later" | "drop" | "revive" | "edit") {
            return Err(DecideError::Invalid(format!("unknown action {}", d.action)));
        }
        if d.request_key.trim().is_empty() {
            return Err(DecideError::Invalid("request_key is required".into()));
        }
        let now = norm(d.now)?;
        let until = if d.action == "later" {
            Some(parse_until(d.until, &now)?)
        } else {
            None
        };
        let hash = decision_hash(d);
        match self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let replay: Option<(String, String, String, Option<String>)> = tx
                .query_row(
                    "SELECT item_id,actor,action,payload_hash FROM loose_changes WHERE request_key=?1",
                    [d.request_key],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()?;
            if let Some((item_id, actor, action, saved)) = replay {
                let item: OpenThread =
                    tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [item_id], row)?;
                if actor == "human"
                    && item.id == d.id
                    && action == d.action
                    && saved.as_deref() == Some(hash.as_str())
                {
                    tx.commit()?;
                    return Ok(Ok(DecideOutcome::Replayed(item)));
                }
                return Ok(Err(DecideError::Conflict(Box::new(item))));
            }
            let Some(old) = tx
                .query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [d.id], row)
                .optional()?
            else {
                return Ok(Err(DecideError::NotFound));
            };
            if !open_thread_visible_tx(&tx, &old)? {
                return Ok(Err(DecideError::NotFound));
            }
            if old.version != d.version || old.cycle != d.cycle {
                return Ok(Err(DecideError::Conflict(Box::new(old))));
            }
            if d.card {
                let ask_ok = d.asked_message.is_some()
                    && d.asked_message == old.asked_message.as_deref()
                    && d.thread_id.is_some()
                    && d.thread_id == old.thread_id.as_deref();
                let posted = tx
                    .query_row(
                        "SELECT posted_version FROM attention_items WHERE kind='open_thread' AND item_id=?1 AND cycle=?2 ORDER BY rowid DESC LIMIT 1",
                        params![old.id, old.cycle],
                        |r| r.get::<_, Option<i64>>(0),
                    )
                    .optional()?
                    .flatten();
                if !ask_ok || posted.is_none() || posted != d.posted_version {
                    return Ok(Err(DecideError::Conflict(Box::new(old))));
                }
            }
            if !allowed_open_thread_actions(&old).contains(&d.action) {
                return Ok(Err(DecideError::Invalid(format!(
                    "action {} is not allowed while the Open Thread is {}/{}",
                    d.action, old.state, old.phase
                ))));
            }
            if d.action == "drop" && d.reason.is_none_or(|r| r.trim().is_empty()) {
                return Ok(Err(DecideError::Invalid("drop requires a reason".into())));
            }
            if d.action == "edit" && d.title.is_none() && d.detail.is_none() {
                return Ok(Err(DecideError::Invalid("edit requires title or detail".into())));
            }
            if d.action == "edit" && d.title.is_some_and(|t| t.trim().is_empty()) {
                return Ok(Err(DecideError::Invalid("title must not be empty".into())));
            }
            if d.action == "revive" {
                if let Some(origin) = old.origin_message.as_deref() {
                    let eligible: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM loose_origins WHERE message_id=?1 AND owner=?2 AND eligible=1)",
                        params![origin, old.owner],
                        |r| r.get(0),
                    )?;
                    if !eligible {
                        return Ok(Err(DecideError::Invalid(
                            "origin is no longer eligible; this Open Thread cannot be revived".into(),
                        )));
                    }
                }
                if let Some(thread) = old.thread_id.as_deref()
                    && thread.starts_with("group:")
                {
                    let member: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM board_participants WHERE thread_id=?1 AND actor_id=?2 AND actor_kind='agent')",
                        params![thread, old.owner],
                        |r| r.get(0),
                    )?;
                    if !member {
                        return Ok(Err(DecideError::Invalid(
                            "the owner is no longer a member of the origin group".into(),
                        )));
                    }
                }
            }
            let (state, phase, cycle, next_check, action_requested, checks, snoozes, chases) =
                match d.action {
                    "do" => (
                        "open",
                        "action_requested",
                        old.cycle,
                        now.clone(),
                        1i64,
                        0i64,
                        old.snoozes as i64,
                        old.chases as i64,
                    ),
                    "later" => (
                        "open",
                        "scheduled",
                        old.cycle + 1,
                        until.clone().unwrap(),
                        0i64,
                        0i64,
                        0i64,
                        0i64,
                    ),
                    "drop" => ("dropped", "off", old.cycle, old.next_check_at.clone(), 0i64, old.checks as i64, old.snoozes as i64, old.chases as i64),
                    "revive" => ("open", "scheduled", old.cycle + 1, now.clone(), 0i64, 0i64, 0i64, 0i64),
                    _ => (old.state.as_str(), old.phase.as_str(), old.cycle, old.next_check_at.clone(), old.action_requested as i64, old.checks as i64, old.snoozes as i64, old.chases as i64),
                };
            let clear_ask = matches!(d.action, "do" | "later" | "drop" | "revive")
                || (d.action == "edit" && old.state == "asked");
            let edit_state = if d.action == "edit" && old.state == "asked" {
                "open"
            } else {
                state
            };
            let edit_phase = if d.action == "edit" && old.state == "asked" {
                "queued"
            } else {
                phase
            };
            let edit_cycle = if d.action == "edit" && old.state == "asked" {
                old.cycle + 1
            } else {
                cycle
            };
            let edit_next = if d.action == "edit" && old.state == "asked" {
                now.clone()
            } else {
                next_check
            };
            let keep_check = d.action == "edit" && old.state == "open" && old.phase == "checking";
            let new_version = old.version + 1;
            let n = tx.execute(
                "UPDATE open_threads SET state=?3,phase=?4,cycle=?5,next_check_at=?6,
                   deadline_at=CASE WHEN ?21='later' AND deadline_at IS NOT NULL THEN max(deadline_at,?6) WHEN ?21='revive' AND deadline_at IS NOT NULL THEN ?6 ELSE deadline_at END,
                   not_before=CASE WHEN ?21='later' THEN ?6 WHEN ?21 IN ('do','revive') THEN NULL ELSE not_before END,
                   deadline_checked_at=CASE WHEN ?21 IN ('later','revive') THEN NULL ELSE deadline_checked_at END,
                   action_requested=?7,checks=?8,snoozes=?9,chases=?10,
                   asked_message=CASE WHEN ?11 THEN NULL ELSE asked_message END,
                   asked_at=CASE WHEN ?11 THEN NULL ELSE asked_at END,
                   chase_due_at=CASE WHEN ?11 THEN NULL ELSE chase_due_at END,
                   reply_message=CASE WHEN ?11 THEN NULL ELSE reply_message END,
                   queued_at=CASE WHEN ?12='queued' THEN ?13 ELSE queued_at END,
                   park_reason=NULL,
                   completion_note=CASE WHEN ?3='dropped' THEN ?14 ELSE completion_note END,
                   title=COALESCE(?15,title),detail=COALESCE(?16,detail),
                   task_id=CASE WHEN ?19 THEN NULL ELSE task_id END,
                   task_fulfills=CASE WHEN ?19 THEN 0 ELSE task_fulfills END,
                   check_event=CASE WHEN ?20 THEN check_event END,
                   check_inbox_id=CASE WHEN ?20 THEN check_inbox_id END,
                   check_version=CASE WHEN ?20 THEN check_version END,
                   version=?17,updated_at=?18
                 WHERE id=?1 AND version=?2 AND kind='thread'",
                params![
                    d.id, old.version, edit_state, edit_phase, edit_cycle, edit_next,
                    action_requested, checks, snoozes, chases, clear_ask,
                    edit_phase, now, d.reason.map(str::trim),
                    d.title.map(str::trim), d.detail, new_version, now,
                    d.action == "revive", keep_check, d.action
                ],
            )?;
            if n != 1 {
                let fresh = tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [d.id], row)?;
                return Ok(Err(DecideError::Conflict(Box::new(fresh))));
            }
            if keep_check {
                refresh_open_thread_check_tx(&tx, &old, d.title, &now)?;
            } else {
                retire_open_thread_check_tx(&tx, &old, &now)?;
            }
            tx.execute(
                "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key,payload_hash) VALUES(?1,?2,?3,'human',?4,?5,?6,?7)",
                params![d.id, new_version, edit_cycle, d.action, now, d.request_key, hash],
            )?;
            if d.action == "drop" {
                let summary = format!(
                    "Open Thread {} was dropped by the user: {}",
                    old.id,
                    d.reason.unwrap_or("").trim()
                );
                insert_open_thread_note_tx(&tx, &old, old.cycle, &format!("drop:{}", new_version), summary, &now)?;
            }
            let item = tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [d.id], row)?;
            tx.commit()?;
            Ok(Ok(DecideOutcome::Applied(item)))
        }) {
            Ok(inner) => inner,
            Err(e) => Err(DecideError::Invalid(e.to_string())),
        }
    }

    /// Pass an Open Thread to another agent desk (`loose.update owner=`).
    /// Strict gates: caller is the current owner, item is `open` in a checkable
    /// phase, destination exists, and the origin kind permits the hand-off.
    pub fn pass_open_thread_owner(
        &self,
        id: &str,
        caller: &str,
        dest: &str,
        version: i64,
        key: &str,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        let now = norm(now)?;
        if dest.trim().is_empty() || dest == caller {
            return Err(StoreError::InvalidInput(
                "owner must name a different existing agent".into(),
            ));
        }
        self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let old: Option<OpenThread> = tx
                .query_row(
                    &format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3 AND kind='thread'"),
                    params![id, caller, version],
                    row,
                )
                .optional()?;
            let Some(old) = old else {
                tx.commit()?;
                return Ok(None);
            };
            if old.state != "open"
                || !matches!(old.phase.as_str(), "scheduled" | "checking" | "queued" | "waiting_evidence")
            {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let dest_exists: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM agents WHERE id=?1)",
                [dest],
                |r| r.get(0),
            )?;
            if !dest_exists {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let Some(_origin) = old.origin_message.as_deref() else {
                return Err(rusqlite::Error::InvalidQuery);
            };
            let Some(thread) = old.thread_id.as_deref() else {
                return Err(rusqlite::Error::InvalidQuery);
            };
            if thread.starts_with("group:") {
                let member: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM board_participants WHERE thread_id=?1 AND actor_id=?2 AND actor_kind='agent')",
                    params![thread, dest],
                    |r| r.get(0),
                )?;
                if !member {
                    return Err(rusqlite::Error::InvalidQuery);
                }
            } else if thread.starts_with("direct:") {
                let agents: Vec<String> = {
                    let mut q = tx.prepare(
                        "SELECT actor_id FROM board_participants WHERE thread_id=?1 AND actor_kind='agent'",
                    )?;
                    let rows = q.query_map([thread], |r| r.get(0))?;
                    rows.collect::<rusqlite::Result<Vec<_>>>()?
                };
                if !agents.iter().any(|a| a == dest) || dest == caller {
                    return Err(rusqlite::Error::InvalidQuery);
                }
            } else {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let new_version = old.version + 1;
            let new_cycle = old.cycle + 1;
            let n = tx.execute(
                "UPDATE open_threads SET owner=?4,cycle=?5,state='open',phase='scheduled',next_check_at=max(?6,coalesce(not_before,?6)),
                   checks=0,snoozes=0,chases=0,action_requested=0,
                   asked_message=NULL,asked_at=NULL,chase_due_at=NULL,reply_message=NULL,queued_at=NULL,park_reason=NULL,
                   check_event=NULL,check_inbox_id=NULL,check_version=NULL,version=?7,updated_at=?8
                 WHERE id=?1 AND owner=?2 AND version=?3 AND kind='thread'",
                params![id, caller, version, dest, new_cycle, now, new_version, now],
            )?;
            if n != 1 {
                tx.commit()?;
                return Ok(None);
            }
            retire_open_thread_check_tx(&tx, &old, &now)?;
            tx.execute(
                "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,'owner_pass',?5,?6)",
                params![id, new_version, new_cycle, caller, now, key],
            )?;
            let summary = format!(
                "Open Thread {} was passed to you by {}: {}. Check the current timing and use loose.update with the current version.",
                old.id, caller, old.title
            );
            let mut note_item = old.clone();
            note_item.owner = dest.to_string();
            insert_open_thread_note_tx(&tx, &note_item, new_cycle, &format!("pass:{}", new_version), summary, &now)?;
            let item = tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [id], row)?;
            tx.commit()?;
            Ok(Some(item))
        })
        .map_err(|e| match e {
            StoreError::Sqlite(rusqlite::Error::InvalidQuery) => StoreError::InvalidInput(
                "Open Thread cannot be passed: not owned, wrong state/phase, missing origin, or destination is not permitted".into(),
            ),
            other => other,
        })
    }

    /// Per-owner counts for the agent list: all `open` phases vs `asked`.
    pub fn open_thread_state_counts(&self) -> Result<Vec<(String, i64, i64)>, StoreError> {
        self.with_read_connection(|c| {
            let mut q = c.prepare(&format!(
                "SELECT owner, SUM(state='open') AS open_n, SUM(state='asked') AS asked_n FROM open_threads WHERE {HUMAN_VISIBLE} GROUP BY owner"
            ))?;
            let rows = q.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
    }

    /// `open` and `asked` totals over exactly the rows `list_open_threads_human`
    /// can return for the same thread and owner filters.
    pub fn open_thread_human_counts(
        &self,
        thread_id: Option<&str>,
        owner: Option<&str>,
    ) -> Result<(i64, i64), StoreError> {
        self.with_read_connection(|c| {
            c.query_row(
                &format!(
                    "SELECT COALESCE(SUM(state='open'),0), COALESCE(SUM(state='asked'),0) FROM open_threads
                     WHERE {HUMAN_VISIBLE} AND (?1 IS NULL OR thread_id=?1) AND (?2 IS NULL OR owner=?2)"
                ),
                params![thread_id, owner],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
    }

    /// Text of the newest of each item's origin, ask and reply messages.
    pub fn open_thread_latest_messages(
        &self,
        items: &[OpenThread],
    ) -> Result<std::collections::HashMap<String, serde_json::Value>, StoreError> {
        let ids: Vec<&str> = items
            .iter()
            .flat_map(|i| [&i.origin_message, &i.asked_message, &i.reply_message])
            .filter_map(|m| m.as_deref())
            .collect();
        if ids.is_empty() {
            return Ok(Default::default());
        }
        let found = self.with_read_connection(|c| {
            let marks = vec!["?"; ids.len()].join(",");
            let mut q = c.prepare(&format!(
                "SELECT event_id, actor_kind, actor_id, payload_json, created_at FROM board_events WHERE event_id IN ({marks})"
            ))?;
            let rows = q.query_map(rusqlite::params_from_iter(ids.iter()), |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    (
                        format!("{}:{}", r.get::<_, String>(1)?, r.get::<_, String>(2)?),
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                    ),
                ))
            })?;
            rows.collect::<rusqlite::Result<std::collections::HashMap<_, _>>>()
        })?;
        let mut out = std::collections::HashMap::new();
        for item in items {
            let newest = [
                &item.origin_message,
                &item.asked_message,
                &item.reply_message,
            ]
            .into_iter()
            .filter_map(|m| m.as_deref())
            .filter_map(|id| found.get(id).map(|e| (id, e)))
            .max_by(|a, b| a.1.2.cmp(&b.1.2));
            let Some((id, (from, payload, at))) = newest else {
                continue;
            };
            let body = serde_json::from_str::<serde_json::Value>(payload)
                .ok()
                .and_then(|p| p.get("body").and_then(|b| b.as_str()).map(str::to_string))
                .unwrap_or_default();
            let clipped = body.chars().count() > LATEST_TEXT_LIMIT;
            let text: String = body.chars().take(LATEST_TEXT_LIMIT).collect();
            out.insert(
                item.id.clone(),
                serde_json::json!({"id": id, "from": from, "at": at, "text": text, "clipped": clipped}),
            );
        }
        Ok(out)
    }

    /// Human-visible Open Threads for the `/loose-ends` list: items bound to a
    /// thread the person can see (a human DM or a group they belong to).
    /// Originless desk-only items are excluded.
    pub fn list_open_threads_human(
        &self,
        state: Option<&str>,
        thread_id: Option<&str>,
        owner: Option<&str>,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<OpenThreadPage, StoreError> {
        if let Some(s) = state.filter(|s| !STATES.contains(s)) {
            return Err(StoreError::InvalidInput(format!("invalid state {s}")));
        }
        let (cursor_at, cursor_id) = match cursor {
            Some(raw) => {
                let Some((at, id)) = raw.split_once('|') else {
                    return Err(StoreError::InvalidInput("invalid cursor".into()));
                };
                if id.is_empty() {
                    return Err(StoreError::InvalidInput("invalid cursor".into()));
                }
                (Some(norm(at)?), Some(id.to_string()))
            }
            None => (None, None),
        };
        let limit = limit.clamp(1, 100);
        self.with_read_connection(|c| {
            let mut q = c.prepare(&format!(
                "{SELECT} WHERE {HUMAN_VISIBLE}
                   AND (?1 IS NULL OR state=?1) AND (?2 IS NULL OR thread_id=?2) AND (?3 IS NULL OR owner=?3)
                   AND (?4 IS NULL OR next_check_at > ?4 OR (next_check_at = ?4 AND id > ?5))
                 ORDER BY next_check_at,id LIMIT ?6"
            ))?;
            let rows = q.query_map(
                params![state, thread_id, owner, cursor_at, cursor_id, limit as i64 + 1],
                row,
            )?;
            let mut items = rows.collect::<Result<Vec<_>, _>>()?;
            let next_cursor = if items.len() > limit {
                items.truncate(limit);
                items.last()
                    .map(|item| format!("{}|{}", item.next_check_at, item.id))
            } else {
                None
            };
            Ok(OpenThreadPage { items, next_cursor })
        })
    }

    /// Exact lookup through the same visibility constraint as the list.
    pub(crate) fn get_open_thread_human(
        &self,
        id: &str,
        state: Option<&str>,
        thread_id: Option<&str>,
        owner: Option<&str>,
    ) -> Result<Option<OpenThread>, StoreError> {
        if let Some(s) = state.filter(|s| !STATES.contains(s)) {
            return Err(StoreError::InvalidInput(format!("invalid state {s}")));
        }
        self.with_read_connection(|c| {
            c.query_row(
                &format!(
                    "{SELECT} WHERE {HUMAN_VISIBLE} AND id=?1
                       AND (?2 IS NULL OR state=?2) AND (?3 IS NULL OR thread_id=?3)
                       AND (?4 IS NULL OR owner=?4)"
                ),
                params![id, state, thread_id, owner],
                row,
            )
            .optional()
        })
    }

    /// Candidate owning desks for a human Track by origin `message_id`.
    /// Returns the single unambiguous owner, or the candidate list when the
    /// origin woke several agents (the caller turns that into a 400).
    pub fn resolve_open_thread_owner_candidates(
        &self,
        message_id: &str,
    ) -> Result<Vec<String>, StoreError> {
        self.with_connection(|c| {
            let mut q = c.prepare(
                "SELECT DISTINCT owner FROM loose_origins WHERE message_id=?1 AND eligible=1 ORDER BY owner",
            )?;
            let owners = q
                .query_map([message_id], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if owners.len() <= 1 {
                return Ok(owners);
            }
            let threads: Vec<String> = {
                let mut q = c.prepare(
                    "SELECT DISTINCT thread_id FROM loose_origins WHERE message_id=?1 AND eligible=1 AND thread_id IS NOT NULL",
                )?;
                q.query_map([message_id], |r| r.get(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
            };
            if threads.len() == 1
                && let Some(thread) = threads.first()
                && thread.starts_with("group:")
            {
                let lead: Option<String> = c
                    .query_row(
                        "SELECT lead_agent FROM group_meta WHERE thread_id=?1",
                        [thread],
                        |r| r.get(0),
                    )
                    .optional()?;
                if let Some(lead) = lead
                    && owners.contains(&lead)
                {
                    return Ok(vec![lead]);
                }
            }
            Ok(owners)
        })
    }

    /// Default Track title: the desk event summary that carried the origin,
    /// truncated to 80 chars.
    pub fn open_thread_origin_summary(
        &self,
        message_id: &str,
    ) -> Result<Option<String>, StoreError> {
        self.with_connection(|c| {
            c.query_row(
                "SELECT summary FROM desk_inbox WHERE id=(SELECT inbox_id FROM loose_origins WHERE message_id=?1 AND eligible=1 LIMIT 1)",
                [message_id],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .map(|o| {
                o.map(|s| {
                    let s = s.trim().to_string();
                    match s.char_indices().nth(80) {
                        Some((cut, _)) => s[..cut].to_string(),
                        None => s,
                    }
                })
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::types::{Agent, AgentKind, AgentStatus};
    use crate::coordination::{HandoffMode, Task, TaskStatus};
    #[test]
    fn open_thread_capture_is_idempotent_and_origin_is_global() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let first = store
            .track_open_thread(
                "acra",
                "follow up",
                None,
                Some("msg-1"),
                Some("dm:a"),
                now,
                "request-1",
            )
            .unwrap();
        let same = store
            .track_open_thread(
                "acra",
                "duplicate",
                None,
                Some("msg-1"),
                Some("dm:a"),
                now,
                "request-2",
            )
            .unwrap();
        assert_eq!(first.id, same.id);
        assert!(
            store
                .track_open_thread(
                    "other",
                    "duplicate",
                    None,
                    Some("msg-1"),
                    Some("dm:a"),
                    now,
                    "request-3"
                )
                .is_err()
        );
        assert_eq!(
            store
                .list_open_threads(Some("acra"), Some("open"))
                .unwrap()
                .len(),
            1
        );
    }
    #[test]
    fn human_counts_match_the_list_and_carry_latest_text() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let sent = store
            .send_direct_message_typed(
                ("human", "local"),
                ("agent", "acra"),
                "please chase the deploy",
                "k-origin",
                now,
                None,
                None,
                None,
                serde_json::Map::new(),
            )
            .unwrap();
        let visible = store
            .track_open_thread(
                "acra",
                "deploy",
                None,
                Some(&sent.event_id),
                Some(&sent.thread_id),
                now,
                "visible",
            )
            .unwrap();
        store
            .track_open_thread("acra", "desk only", None, None, None, now, "hidden")
            .unwrap();
        let page = store
            .list_open_threads_human(Some("open"), None, None, None, 50)
            .unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(store.open_thread_human_counts(None, None).unwrap(), (1, 0));
        assert_eq!(
            store.open_thread_state_counts().unwrap(),
            vec![("acra".to_string(), 1, 0)]
        );
        assert_eq!(
            store.open_thread_human_counts(None, Some("other")).unwrap(),
            (0, 0)
        );
        let latest = store.open_thread_latest_messages(&page.items).unwrap();
        let m = &latest[&visible.id];
        assert_eq!(m["text"], "please chase the deploy");
        assert_eq!(m["from"], "human:local");
        assert_eq!(m["id"], sent.event_id.as_str());
    }
    #[test]
    fn request_key_collision_does_not_disclose_another_owner_item() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let first = store
            .track_open_thread("a", "one", None, None, None, now, "same-key")
            .unwrap();
        assert!(
            store
                .track_open_thread("b", "one", None, None, None, now, "same-key")
                .is_err()
        );
        assert_eq!(store.list_open_threads(Some("b"), None).unwrap().len(), 0);
        assert_eq!(
            store.list_open_threads(Some("a"), None).unwrap()[0].id,
            first.id
        );
    }
    #[test]
    fn missing_or_failed_task_detaches_and_advances_cycle_once() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let mut task = Task::dispatched_to(
            "task-1".into(),
            "session-1".into(),
            "t".into(),
            "d".into(),
            vec![],
            HandoffMode::Resume,
            "agent",
            "a",
            now.into(),
        );
        task.status = TaskStatus::Failed;
        store.create_task(&task).unwrap();
        let item = store
            .track_open_thread("a", "linked", None, None, None, now, "linked-key")
            .unwrap();
        let linked = store
            .link_open_thread_task(&item.id, "a", item.version, "task-1", false, now)
            .unwrap()
            .unwrap();
        assert_eq!(linked.state, "open");
        assert!(linked.task_id.is_none());
        assert_eq!(linked.cycle, item.cycle + 1);
        assert_eq!(linked.next_check_at, now);
        assert_eq!(
            store
                .reconcile_open_thread_tasks("2026-12-16T00:00:00Z", 100)
                .unwrap(),
            0
        );
    }
    #[test]
    fn checks_have_deadline_and_expire_once() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let item = store
            .track_open_thread("acra", "check", None, None, None, now, "check-create")
            .unwrap();
        let event = super::super::desk_inbox::NewDeskEvent {
            agent_id: "acra".into(),
            kind: "loose_end".into(),
            thread_id: None,
            reply_thread: None,
            source_ref: None,
            priority: 10,
            is_mention: false,
            summary: "check".into(),
            payload: Some(serde_json::json!({"open_thread_id": item.id})),
            deadline_at: Some("2026-12-16T10:00:00Z".into()),
            wake: true,
        };
        assert!(
            store
                .issue_open_thread_check_with_event(
                    &item.id,
                    item.version,
                    &event,
                    "2026-12-16T10:00:00Z",
                    &item.next_check_at
                )
                .unwrap()
        );
        assert_eq!(
            store
                .due_open_threads("2026-12-16T09:59:59Z", 10)
                .unwrap()
                .len(),
            0
        );
        let issued = store
            .list_open_threads(Some("acra"), Some("open"))
            .unwrap()
            .into_iter()
            .find(|row| row.id == item.id)
            .unwrap();
        assert_eq!(issued.deadline_at, item.deadline_at);
        assert_ne!(issued.deadline_at.as_ref(), Some(&issued.next_check_at));
        let check_row_id = issued.check_inbox_id.as_deref().unwrap();
        let expired = store
            .expire_open_thread_check(&item.id, check_row_id, "2026-12-16T10:00:00Z")
            .unwrap()
            .unwrap();
        assert_eq!(expired.phase, "scheduled");
        assert_eq!(expired.checks, 1);
        assert_eq!(expired.next_check_at, "2026-12-16T10:00:00Z");
        assert!(
            store
                .expire_open_thread_check(&item.id, check_row_id, "2026-12-17T10:00:00Z")
                .unwrap()
                .is_none()
        );
    }
    #[test]
    fn reconcile_detaches_a_task_that_fails_after_linking() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let task = Task::dispatched_to(
            "task-race".into(),
            "session-1".into(),
            "t".into(),
            "d".into(),
            vec![],
            HandoffMode::Resume,
            "agent",
            "a",
            now.into(),
        );
        store.create_task(&task).unwrap();
        let item = store
            .track_open_thread("a", "race", None, None, None, now, "race-key")
            .unwrap();
        let linked = store
            .link_open_thread_task(&item.id, "a", item.version, "task-race", false, now)
            .unwrap()
            .unwrap();
        assert_eq!(linked.state, "tasked");
        assert_eq!(linked.task_id.as_deref(), Some("task-race"));
        store
            .with_connection(|c| {
                c.execute("UPDATE tasks SET status='failed' WHERE id='task-race'", [])?;
                Ok(())
            })
            .unwrap();
        assert_eq!(
            store
                .reconcile_open_thread_tasks("2026-12-16T00:00:00Z", 100)
                .unwrap(),
            1
        );
        let after = store.list_open_threads(Some("a"), None).unwrap().remove(0);
        assert_eq!(after.state, "open");
        assert!(after.task_id.is_none());
        assert_eq!(after.cycle, item.cycle + 1);
        assert_eq!(
            store
                .reconcile_open_thread_tasks("2026-12-16T00:00:00Z", 100)
                .unwrap(),
            0
        );
    }

    fn linked_task(store: &Store, id: &str, now: &str) {
        store
            .create_task(&Task::dispatched_to(
                id.into(),
                format!("session-{id}"),
                "t".into(),
                "d".into(),
                vec![],
                HandoffMode::Resume,
                "agent",
                "a",
                now.into(),
            ))
            .unwrap();
    }

    fn finish_task(store: &Store, id: &str, status: TaskStatus, summary: &str) {
        store
            .move_task(id, status, summary, "2026-12-18T09:00:00Z")
            .unwrap();
    }

    fn last_action(store: &Store, item_id: &str) -> String {
        store
            .with_connection(|c| {
                c.query_row(
                    "SELECT action FROM loose_changes WHERE item_id=?1 ORDER BY rowid DESC LIMIT 1",
                    [item_id],
                    |r| r.get(0),
                )
            })
            .unwrap()
    }

    fn human_decision<'a>(
        item: &'a OpenThread,
        action: &'a str,
        reason: Option<&'a str>,
        key: &'a str,
        now: &'a str,
    ) -> OpenThreadDecision<'a> {
        OpenThreadDecision {
            id: &item.id,
            action,
            version: item.version,
            cycle: item.cycle,
            asked_message: None,
            thread_id: None,
            posted_version: None,
            card: false,
            until: None,
            title: None,
            detail: None,
            reason,
            request_key: key,
            now,
        }
    }

    fn notes(store: &Store, item_id: &str) -> Vec<String> {
        store
            .with_connection(|c| {
                let mut q = c.prepare(
                    "SELECT summary FROM desk_inbox WHERE kind='loose_end_note' AND json_extract(payload_json,'$.open_thread_id')=?1",
                )?;
                q.query_map([item_id], |r| r.get(0))?.collect()
            })
            .unwrap()
    }

    #[test]
    fn deploy_start_task_returns_deploy_verified_thread_with_owner_check() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-18T20:09:39Z";
        let later = "2026-12-18T20:56:53Z";
        linked_task(&store, "deploy-start", now);
        let item = store
            .track_open_thread(
                "a",
                "Deploy and verify the guidance",
                None,
                None,
                None,
                now,
                "deploy",
            )
            .unwrap();
        let item = store
            .snooze_open_thread(&item.id, "a", item.version, "2026-12-18T22:00:00Z", now)
            .unwrap()
            .unwrap();
        let linked = store
            .link_open_thread_task(&item.id, "a", item.version, "deploy-start", false, now)
            .unwrap()
            .unwrap();
        assert_eq!(linked.state, "tasked");
        assert!(!linked.task_fulfills);
        finish_task(
            &store,
            "deploy-start",
            TaskStatus::Done,
            "Redeploy started; not verified",
        );
        assert_eq!(store.reconcile_open_thread_tasks(later, 100).unwrap(), 1);
        let after = store.list_open_threads(Some("a"), None).unwrap().remove(0);
        assert_eq!(after.state, "open");
        assert_eq!(after.phase, "scheduled");
        assert!(after.task_id.is_none());
        assert!(after.completion_note.is_none());
        assert_eq!(after.cycle, item.cycle + 1);
        assert_eq!(after.snoozes, 1);
        assert_eq!(after.deadline_at, item.deadline_at);
        assert!(
            store.due_open_threads(later, 10).unwrap().is_empty(),
            "the quiet task result is not an excuse to break the explicit snooze"
        );

        assert!(
            store
                .due_open_threads("2026-12-18T22:00:00Z", 10)
                .unwrap()
                .iter()
                .any(|due| due.id == item.id)
        );
        let notes = notes(&store, &item.id);
        assert_eq!(notes.len(), 1);
        assert!(notes[0].contains("Redeploy started; not verified"));
        assert!(notes[0].contains("stays open"));
        assert_eq!(last_action(&store, &item.id), "task_returned");
    }

    #[test]
    fn finished_verification_task_cannot_close_stop_tunnel_thread_on_link() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-18T21:14:39Z";
        linked_task(&store, "verify", now);
        finish_task(
            &store,
            "verify",
            TaskStatus::Done,
            "Verified redeploy and replaced the tunnel",
        );
        let item = store
            .track_open_thread(
                "a",
                "Stop the tunnel when debugging ends",
                None,
                None,
                None,
                now,
                "tunnel",
            )
            .unwrap();
        let linked = store
            .link_open_thread_task(&item.id, "a", item.version, "verify", false, now)
            .unwrap()
            .unwrap();
        assert_eq!(linked.state, "open");
        assert_eq!(linked.phase, "scheduled");
        assert!(linked.task_id.is_none());
        assert_eq!(linked.cycle, item.cycle + 1);
        assert!(
            store
                .due_open_threads(now, 10)
                .unwrap()
                .iter()
                .any(|due| due.id == item.id)
        );
        assert_eq!(notes(&store, &item.id).len(), 1);
    }

    #[test]
    fn fulfilment_link_closes_thread_and_can_replace_a_tracking_link() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-18T10:00:00Z";
        linked_task(&store, "observe", now);
        linked_task(&store, "fulfil", now);
        let item = store
            .track_open_thread("a", "Ship the fix", None, None, None, now, "ship")
            .unwrap();
        let tracked = store
            .link_open_thread_task(&item.id, "a", item.version, "observe", false, now)
            .unwrap()
            .unwrap();
        let linked = store
            .link_open_thread_task(&item.id, "a", tracked.version, "fulfil", true, now)
            .unwrap()
            .unwrap();
        assert_eq!(linked.state, "tasked");
        assert_eq!(linked.task_id.as_deref(), Some("fulfil"));
        assert!(linked.task_fulfills);
        finish_task(&store, "observe", TaskStatus::Done, "observed");
        assert_eq!(store.reconcile_open_thread_tasks(now, 100).unwrap(), 0);
        finish_task(&store, "fulfil", TaskStatus::Done, "Fix shipped");
        assert_eq!(store.reconcile_open_thread_tasks(now, 100).unwrap(), 1);
        let after = store.list_open_threads(Some("a"), None).unwrap().remove(0);
        assert_eq!(after.state, "done");
        assert_eq!(after.task_id.as_deref(), Some("fulfil"));
        assert_eq!(after.completion_note.as_deref(), Some("Fix shipped"));
        assert_eq!(store.reconcile_open_thread_tasks(now, 100).unwrap(), 0);
    }

    #[test]
    fn revived_thread_ignores_the_task_it_was_dropped_from() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-18T10:00:00Z";
        linked_task(&store, "old-work", now);
        let item = store
            .track_open_thread(
                "a",
                "Revive me",
                None,
                None,
                Some("direct:agent:a|human:local"),
                now,
                "revive",
            )
            .unwrap();
        let linked = store
            .link_open_thread_task(&item.id, "a", item.version, "old-work", true, now)
            .unwrap()
            .unwrap();
        let DecideOutcome::Applied(dropped) = store
            .decide_open_thread(&human_decision(
                &linked,
                "drop",
                Some("not now"),
                "drop",
                now,
            ))
            .unwrap()
        else {
            panic!("drop not applied");
        };
        assert_eq!(dropped.state, "dropped");
        let DecideOutcome::Applied(revived) = store
            .decide_open_thread(&human_decision(
                &dropped,
                "revive",
                None,
                "revive-decision",
                now,
            ))
            .unwrap()
        else {
            panic!("revive not applied");
        };
        assert_eq!(revived.state, "open");
        assert!(revived.task_id.is_none());
        assert!(!revived.task_fulfills);
        finish_task(&store, "old-work", TaskStatus::Done, "old work finished");
        assert_eq!(store.reconcile_open_thread_tasks(now, 100).unwrap(), 0);
        let after = store.list_open_threads(Some("a"), None).unwrap().remove(0);
        assert_eq!(after.state, "open");
        assert_eq!(after.version, revived.version);
    }

    #[test]
    fn linking_a_finished_task_keeps_snooze_budget_and_check_count() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-18T10:00:00Z";
        linked_task(&store, "already-done", now);
        finish_task(&store, "already-done", TaskStatus::Done, "finished earlier");
        let mut item = store
            .track_open_thread("a", "Snoozed twice", None, None, None, now, "snoozed")
            .unwrap();
        for until in ["2026-12-18T11:00:00Z", "2026-12-18T12:00:00Z"] {
            item = store
                .snooze_open_thread(&item.id, "a", item.version, until, now)
                .unwrap()
                .unwrap();
        }
        store
            .with_connection(|c| {
                c.execute("UPDATE open_threads SET checks=2 WHERE id=?1", [&item.id])?;
                Ok(())
            })
            .unwrap();
        let returned = store
            .link_open_thread_task(&item.id, "a", item.version, "already-done", false, now)
            .unwrap()
            .unwrap();
        assert_eq!(returned.state, "open");
        assert_eq!(returned.snoozes, 2);
        assert_eq!(returned.checks, 2);
        assert_eq!(returned.cycle, item.cycle + 1);
        assert_eq!(last_action(&store, &item.id), "task_returned");
        let cycle: i64 = store
            .with_connection(|c| {
                c.query_row(
                    "SELECT json_extract(payload_json,'$.cycle') FROM desk_inbox WHERE kind='loose_end_note' AND json_extract(payload_json,'$.open_thread_id')=?1",
                    [&item.id],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(cycle, returned.cycle);
        assert!(
            store
                .snooze_open_thread(&item.id, "a", returned.version, "2026-12-19T10:00:00Z", now)
                .is_err()
        );
    }

    #[test]
    fn fulfilment_link_returns_failed_or_cancelled_work() {
        for status in [TaskStatus::Failed, TaskStatus::Cancelled] {
            let store = Store::open_in_memory().unwrap();
            let now = "2026-12-18T10:00:00Z";
            linked_task(&store, "doomed", now);
            let item = store
                .track_open_thread("a", "Needs real work", None, None, None, now, "doomed")
                .unwrap();
            store
                .link_open_thread_task(&item.id, "a", item.version, "doomed", true, now)
                .unwrap()
                .unwrap();
            finish_task(&store, "doomed", status, "gave up");
            assert_eq!(store.reconcile_open_thread_tasks(now, 100).unwrap(), 1);
            let after = store.list_open_threads(Some("a"), None).unwrap().remove(0);
            assert_eq!(after.state, "open");
            assert!(after.task_id.is_none());
            assert!(!after.task_fulfills);
            assert!(after.completion_note.is_none());
            assert_eq!(last_action(&store, &item.id), "task_reconciled");
            assert!(
                store
                    .due_open_threads(now, 10)
                    .unwrap()
                    .iter()
                    .any(|due| due.id == item.id)
            );
        }
    }

    #[test]
    fn fulfilment_link_keeps_artifact_request_open_until_delivery() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-18T10:00:00Z";
        linked_task(&store, "build", now);
        let item = store
            .track_open_thread("a", "Send the APK", None, None, None, now, "apk")
            .unwrap();
        store
            .with_connection(|c| {
                c.execute(
                    "UPDATE open_threads SET require_artifact_delivery=1 WHERE id=?1",
                    [&item.id],
                )?;
                Ok(())
            })
            .unwrap();
        store
            .link_open_thread_task(&item.id, "a", item.version, "build", true, now)
            .unwrap()
            .unwrap();
        finish_task(&store, "build", TaskStatus::Done, "APK built");
        assert_eq!(store.reconcile_open_thread_tasks(now, 100).unwrap(), 1);
        let after = store.list_open_threads(Some("a"), None).unwrap().remove(0);
        assert_eq!(after.state, "open");
        assert!(after.task_id.is_none());
        assert_eq!(last_action(&store, &item.id), "artifact_delivery_pending");
        assert!(notes(&store, &item.id)[0].contains("attach it in the original chat"));
    }

    #[test]
    fn landing_restrictions_are_detected_only_when_scope_forbids_them() {
        for scope in [
            "Implement the fix. Do not merge, deploy, restart, or touch production.",
            "No push, merge, deploy, restart, production checkout, or shared-main edit.",
            "The scope prohibited push, merge and deploy.",
            "Work locally without merging or deploying.",
            "The branch must not be merged or deployed.",
            "This task is not allowed to merge or deploy.",
            "Refrain from pushing or merging until the owner reviews it.",
        ] {
            assert!(
                scope_prohibits_landing(scope),
                "missed restriction: {scope}"
            );
        }
        for scope in [
            "Implement the fix, merge it after approval, and deploy when asked.",
            "Report whether the patch merged and deployed.",
            "Investigate production behavior read-only and report back.",
        ] {
            assert!(!scope_prohibits_landing(scope), "false positive: {scope}");
        }
    }

    #[test]
    fn no_merge_fulfilment_returns_thread_for_landing_review() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-18T10:00:00Z";
        linked_task(&store, "local-only", now);
        store
            .with_connection(|c| {
                c.execute(
                    "UPDATE tasks SET description=?2 WHERE id=?1",
                    ("local-only", "Implement the fix locally. Do not merge, deploy, restart, or touch production."),
                )?;
                Ok(())
            })
            .unwrap();
        let item = store
            .track_open_thread("a", "Ship the fix", None, None, None, now, "ship-local")
            .unwrap();
        store
            .link_open_thread_task(&item.id, "a", item.version, "local-only", true, now)
            .unwrap()
            .unwrap();
        finish_task(
            &store,
            "local-only",
            TaskStatus::Done,
            "Fix committed locally",
        );
        assert_eq!(store.reconcile_open_thread_tasks(now, 100).unwrap(), 1);
        let after = store.list_open_threads(Some("a"), None).unwrap().remove(0);
        assert_eq!(after.state, "open");
        assert!(after.task_id.is_none());
        assert!(!after.task_fulfills);
        assert!(after.completion_note.is_none());
        assert_eq!(last_action(&store, &item.id), "landing_pending");
        let note = &notes(&store, &item.id)[0];
        assert!(note.contains("awaiting landing"), "{note}");
        assert!(note.contains("owner authorization"), "{note}");
        assert!(note.contains("explicit review"), "{note}");
    }

    #[test]
    fn ledger_decision_landing_restriction_holds_finished_fulfilment_for_review() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-18T10:00:00Z";
        linked_task(&store, "decision-local", now);
        store
            .patch_task_state(
                "decision-local",
                &crate::coordination::StatePatch {
                    add_decisions: vec![
                        "Do not merge, deploy, restart, or touch production.".into(),
                    ],
                    ..Default::default()
                },
                None,
                "lead",
                now,
            )
            .unwrap();
        let item = store
            .track_open_thread("a", "Ship the fix", None, None, None, now, "decision-local")
            .unwrap();
        store
            .link_open_thread_task(&item.id, "a", item.version, "decision-local", true, now)
            .unwrap()
            .unwrap();
        finish_task(
            &store,
            "decision-local",
            TaskStatus::Done,
            "Fix committed locally",
        );
        assert_eq!(store.reconcile_open_thread_tasks(now, 100).unwrap(), 1);
        let after = store.list_open_threads(Some("a"), None).unwrap().remove(0);
        assert_eq!(after.state, "open");
        assert!(after.task_id.is_none());
        assert!(!after.task_fulfills);
        assert!(after.completion_note.is_none());
        assert_eq!(last_action(&store, &item.id), "landing_pending");
        assert!(notes(&store, &item.id)[0].contains("awaiting landing"));
    }

    #[test]
    fn linking_finished_fulfilment_reads_landing_restriction_from_ledger_decision() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-18T10:00:00Z";
        linked_task(&store, "decision-link", now);
        store
            .patch_task_state(
                "decision-link",
                &crate::coordination::StatePatch {
                    add_decisions: vec!["No push, merge, deploy, or shared-main edit.".into()],
                    ..Default::default()
                },
                None,
                "lead",
                now,
            )
            .unwrap();
        finish_task(
            &store,
            "decision-link",
            TaskStatus::Done,
            "Fix committed locally",
        );
        let item = store
            .track_open_thread("a", "Ship the fix", None, None, None, now, "decision-link")
            .unwrap();
        let linked = store
            .link_open_thread_task(&item.id, "a", item.version, "decision-link", true, now)
            .unwrap()
            .unwrap();
        assert_eq!(linked.state, "open");
        assert!(linked.task_id.is_none());
        assert!(!linked.task_fulfills);
        assert!(linked.completion_note.is_none());
        assert_eq!(last_action(&store, &item.id), "landing_pending");
        assert!(notes(&store, &item.id)[0].contains("awaiting landing"));
    }

    #[test]
    fn linking_finished_no_merge_fulfilment_returns_thread_instead_of_closing() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-18T10:00:00Z";
        linked_task(&store, "already-local", now);
        store
            .patch_task_state(
                "already-local",
                &crate::coordination::StatePatch {
                    brief: Some("Implement the fix locally. No push, merge, deploy, restart, production checkout, or shared-main edit.".into()),
                    ..Default::default()
                },
                None,
                "test",
                now,
            )
            .unwrap();
        finish_task(
            &store,
            "already-local",
            TaskStatus::Done,
            "Fix committed locally",
        );
        let item = store
            .track_open_thread("a", "Ship the fix", None, None, None, now, "link-local")
            .unwrap();
        let linked = store
            .link_open_thread_task(&item.id, "a", item.version, "already-local", true, now)
            .unwrap()
            .unwrap();
        assert_eq!(linked.state, "open");
        assert!(linked.task_id.is_none());
        assert!(!linked.task_fulfills);
        assert!(linked.completion_note.is_none());
        assert_eq!(last_action(&store, &item.id), "landing_pending");
        assert!(notes(&store, &item.id)[0].contains("awaiting landing"));
    }

    #[test]
    fn link_without_declared_role_stays_open_and_owner_gets_a_check() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-18T10:00:00Z";
        linked_task(&store, "legacy", now);
        let item = store
            .track_open_thread("a", "Legacy link", None, None, None, now, "legacy")
            .unwrap();
        store
            .with_connection(|c| {
                c.execute(
                    "UPDATE open_threads SET state='tasked',phase='off',task_id='legacy' WHERE id=?1",
                    [&item.id],
                )?;
                Ok(())
            })
            .unwrap();
        finish_task(
            &store,
            "legacy",
            TaskStatus::Done,
            "something related finished",
        );
        assert_eq!(store.reconcile_open_thread_tasks(now, 100).unwrap(), 1);
        let after = store.list_open_threads(Some("a"), None).unwrap().remove(0);
        assert_eq!(after.state, "open");
        assert!(after.task_id.is_none());
        assert!(
            store
                .due_open_threads(now, 10)
                .unwrap()
                .iter()
                .any(|due| due.id == item.id)
        );
    }

    #[test]
    fn initial_check_in_is_atomic_and_replay_does_not_spend_snooze_budget() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        assert!(
            store
                .track_open_thread_with_check(
                    "a",
                    "bad",
                    None,
                    None,
                    None,
                    now,
                    "bad-key",
                    Some(now),
                )
                .is_err()
        );
        assert!(store.list_open_threads(Some("a"), None).unwrap().is_empty());
        let first = store
            .track_open_thread_with_check(
                "a",
                "later",
                None,
                None,
                None,
                now,
                "atomic-key",
                Some("2026-12-15T12:00:00Z"),
            )
            .unwrap();
        assert_eq!(first.next_check_at, "2026-12-15T12:00:00Z");
        assert_eq!(first.snoozes, 1);
        let replay = store
            .track_open_thread_with_check(
                "a",
                "later",
                None,
                None,
                None,
                now,
                "atomic-key",
                Some("2026-12-15T12:00:00Z"),
            )
            .unwrap();
        assert_eq!(replay.id, first.id);
        assert_eq!(replay.snoozes, 1);
    }

    #[test]
    fn list_page_uses_a_stable_cursor() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let mut ids = Vec::new();
        for (title, hour) in [("one", 11), ("two", 12), ("three", 13)] {
            ids.push(
                store
                    .track_open_thread_with_check(
                        "a",
                        title,
                        None,
                        None,
                        None,
                        now,
                        &format!("page-{title}"),
                        Some(&format!("2026-12-15T{hour}:00:00Z")),
                    )
                    .unwrap()
                    .id,
            );
        }
        let first = store
            .list_open_threads_page("a", None, None, None, 2)
            .unwrap();
        assert_eq!(first.items.len(), 2);
        let cursor = first.next_cursor.clone().unwrap();
        let second = store
            .list_open_threads_page("a", None, None, Some(&cursor), 2)
            .unwrap();
        assert_eq!(second.items.len(), 1);
        assert!(second.next_cursor.is_none());
        let seen: Vec<_> = first
            .items
            .iter()
            .chain(&second.items)
            .map(|item| item.id.clone())
            .collect();
        assert_eq!(seen, ids);
    }

    #[test]
    fn list_page_keyset_remains_stable_when_check_times_tie() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let same_check = "2026-12-15T12:00:00Z";
        let mut ids = Vec::new();
        for title in ["one", "two", "three"] {
            ids.push(
                store
                    .track_open_thread_with_check(
                        "a",
                        title,
                        None,
                        None,
                        None,
                        now,
                        &format!("tie-{title}"),
                        Some(same_check),
                    )
                    .unwrap()
                    .id,
            );
        }
        ids.sort();

        let first = store
            .list_open_threads_page("a", None, None, None, 1)
            .unwrap();
        assert_eq!(first.items.len(), 1);
        assert_eq!(first.items[0].id, ids[0]);
        let cursor = first.next_cursor.clone().unwrap();
        let second = store
            .list_open_threads_page("a", None, None, Some(&cursor), 1)
            .unwrap();
        assert_eq!(second.items.len(), 1);
        assert_eq!(second.items[0].id, ids[1]);
        let third = store
            .list_open_threads_page("a", None, None, second.next_cursor.as_deref(), 10)
            .unwrap();
        assert_eq!(third.items.len(), 1);
        assert_eq!(third.items[0].id, ids[2]);
        assert!(third.next_cursor.is_none());
        let seen: Vec<_> = first
            .items
            .iter()
            .chain(&second.items)
            .chain(&third.items)
            .map(|item| item.id.clone())
            .collect();
        assert_eq!(seen, ids);
    }

    #[test]
    fn human_list_reads_do_not_wait_for_a_store_write_turn() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("snippet.db")).unwrap();
        let item = store
            .track_open_thread(
                "a",
                "visible",
                None,
                None,
                Some("direct:agent:a|human:local"),
                "2026-12-15T10:00:00Z",
                "visible-key",
            )
            .unwrap();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let holder_store = store.clone();
        let item_id = item.id.clone();
        let holder = std::thread::spawn(move || {
            holder_store
                .with_connection(move |c| {
                    let tx = c.unchecked_transaction()?;
                    tx.execute(
                        "UPDATE open_threads SET updated_at='2026-12-15T10:00:01Z' WHERE id=?1",
                        [item_id],
                    )?;
                    entered_tx.send(()).unwrap();
                    let _ = release_rx.recv_timeout(std::time::Duration::from_secs(2));
                    drop(tx);
                    Ok(())
                })
                .unwrap();
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .unwrap();

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let reader_store = store.clone();
        let reader = std::thread::spawn(move || {
            let result = reader_store.list_open_threads_human(None, None, None, None, 10);
            done_tx
                .send(result.map(|page| page.items.len()).unwrap_or(0))
                .unwrap();
        });
        let items_while_locked = done_rx
            .recv_timeout(std::time::Duration::from_millis(500))
            .unwrap_or(0);
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        reader.join().unwrap();

        assert_eq!(items_while_locked, 1);
    }

    #[test]
    fn done_and_link_retire_the_exact_waking_check() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let event_for = |item_id: &str| super::super::desk_inbox::NewDeskEvent {
            agent_id: "a".into(),
            kind: "loose_end".into(),
            summary: "check".into(),
            payload: Some(serde_json::json!({"open_thread_id": item_id})),
            deadline_at: Some("2026-12-16T10:00:00Z".into()),
            wake: true,
            priority: 10,
            ..Default::default()
        };
        let done = store
            .track_open_thread("a", "done", None, None, None, now, "done-key")
            .unwrap();
        assert!(
            store
                .issue_open_thread_check_with_event(
                    &done.id,
                    done.version,
                    &event_for(&done.id),
                    "2026-12-16T10:00:00Z",
                    now,
                )
                .unwrap()
        );
        let checking = store
            .list_open_threads(Some("a"), None)
            .unwrap()
            .into_iter()
            .find(|item| item.id == done.id)
            .unwrap();
        let check_id = checking.check_inbox_id.clone().unwrap();
        let finished = store
            .update_open_thread(
                &done.id,
                "a",
                checking.version,
                Some("done"),
                None,
                None,
                Some("finished"),
                "a",
                "done-change",
                now,
            )
            .unwrap()
            .unwrap();
        assert_eq!(finished.state, "done");
        let row = store.get_desk_event("a", &check_id).unwrap().unwrap();
        assert!(row.resolved_at.is_some());
        assert_eq!(row.resolution.as_deref(), Some("superseded"));

        let task = Task::dispatched_to(
            "task-link-check".into(),
            "session-1".into(),
            "t".into(),
            "d".into(),
            vec![],
            HandoffMode::Resume,
            "agent",
            "a",
            now.into(),
        );
        store.create_task(&task).unwrap();
        let linked_item = store
            .track_open_thread("a", "link", None, None, None, now, "link-key")
            .unwrap();
        assert!(
            store
                .issue_open_thread_check_with_event(
                    &linked_item.id,
                    linked_item.version,
                    &event_for(&linked_item.id),
                    "2026-12-16T10:00:00Z",
                    now,
                )
                .unwrap()
        );
        let checking = store
            .list_open_threads(Some("a"), None)
            .unwrap()
            .into_iter()
            .find(|item| item.id == linked_item.id)
            .unwrap();
        let check_id = checking.check_inbox_id.clone().unwrap();
        let linked = store
            .link_open_thread_task(
                &linked_item.id,
                "a",
                checking.version,
                "task-link-check",
                false,
                now,
            )
            .unwrap()
            .unwrap();
        assert_eq!(linked.state, "tasked");
        let row = store.get_desk_event("a", &check_id).unwrap().unwrap();
        assert!(row.resolved_at.is_some());
        assert_eq!(row.resolution.as_deref(), Some("superseded"));
    }
    #[test]
    fn unsend_drops_origin_threads_and_retires_the_exact_waking_check() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let dm = store
            .send_direct_message(("agent", "a"), ("human", "local"), "origin", "dm-key", now)
            .unwrap();
        let item = store
            .track_open_thread(
                "a",
                "unsent origin",
                None,
                Some(&dm.event_id),
                Some(&dm.thread_id),
                now,
                "unsend-track",
            )
            .unwrap();
        let event = super::super::desk_inbox::NewDeskEvent {
            agent_id: "a".into(),
            kind: "loose_end".into(),
            summary: "check".into(),
            payload: Some(serde_json::json!({"open_thread_id": item.id})),
            deadline_at: Some("2026-12-16T10:00:00Z".into()),
            wake: true,
            priority: 10,
            ..Default::default()
        };
        assert!(
            store
                .issue_open_thread_check_with_event(
                    &item.id,
                    item.version,
                    &event,
                    "2026-12-16T10:00:00Z",
                    now,
                )
                .unwrap()
        );
        let checking = store
            .list_open_threads(Some("a"), None)
            .unwrap()
            .into_iter()
            .find(|row| row.id == item.id)
            .unwrap();
        let check_id = checking.check_inbox_id.clone().unwrap();
        store
            .unsend_message(&dm.event_id, Some(&dm.thread_id), ("agent", "a"), now)
            .unwrap();
        let after = store
            .list_open_threads(Some("a"), None)
            .unwrap()
            .into_iter()
            .find(|row| row.id == item.id)
            .unwrap();
        assert_eq!(after.state, "dropped");
        assert!(after.check_inbox_id.is_none());
        let row = store.get_desk_event("a", &check_id).unwrap().unwrap();
        assert!(row.resolved_at.is_some());
        assert_eq!(row.resolution.as_deref(), Some("superseded"));
    }
    #[test]
    fn done_cannot_overwrite_dropped_or_completed_terminal_state() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let dropped = store
            .track_open_thread("a", "drop first", None, None, None, now, "drop-guard")
            .unwrap();
        let dropped = store
            .update_open_thread(
                &dropped.id,
                "a",
                dropped.version,
                Some("dropped"),
                None,
                None,
                Some("not needed"),
                "a",
                "drop-change",
                now,
            )
            .unwrap()
            .unwrap();
        assert!(
            store
                .update_open_thread(
                    &dropped.id,
                    "a",
                    dropped.version,
                    Some("done"),
                    None,
                    None,
                    Some("late done"),
                    "a",
                    "late-done",
                    now,
                )
                .is_err()
        );
        let still = store
            .list_open_threads(Some("a"), None)
            .unwrap()
            .into_iter()
            .find(|row| row.id == dropped.id)
            .unwrap();
        assert_eq!(still.state, "dropped");

        let done = store
            .track_open_thread("a", "done first", None, None, None, now, "done-guard")
            .unwrap();
        let done = store
            .update_open_thread(
                &done.id,
                "a",
                done.version,
                Some("done"),
                None,
                None,
                Some("first outcome"),
                "a",
                "first-done",
                now,
            )
            .unwrap()
            .unwrap();
        assert!(
            store
                .update_open_thread(
                    &done.id,
                    "a",
                    done.version,
                    Some("done"),
                    None,
                    None,
                    Some("second outcome"),
                    "a",
                    "second-done",
                    now,
                )
                .is_err()
        );
        let still = store
            .list_open_threads(Some("a"), None)
            .unwrap()
            .into_iter()
            .find(|row| row.id == done.id)
            .unwrap();
        assert_eq!(still.state, "done");
        assert_eq!(still.completion_note.as_deref(), Some("first outcome"));
    }

    #[test]
    fn editing_a_checking_thread_refreshes_check_title_and_version() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let item = store
            .track_open_thread("a", "old title", None, None, None, now, "edit-check")
            .unwrap();
        let event = super::super::desk_inbox::NewDeskEvent {
            agent_id: "a".into(),
            kind: "loose_end".into(),
            summary: "old title".into(),
            payload: Some(serde_json::json!({"open_thread_id": item.id})),
            deadline_at: Some("2026-12-16T10:00:00Z".into()),
            wake: true,
            priority: 10,
            ..Default::default()
        };
        assert!(
            store
                .issue_open_thread_check_with_event(
                    &item.id,
                    item.version,
                    &event,
                    "2026-12-16T10:00:00Z",
                    now,
                )
                .unwrap()
        );
        let checking = store
            .list_open_threads(Some("a"), None)
            .unwrap()
            .into_iter()
            .find(|row| row.id == item.id)
            .unwrap();
        let check_id = checking.check_inbox_id.clone().unwrap();
        let edited = store
            .edit_open_thread(
                &item.id,
                "a",
                checking.version,
                Some("new title"),
                None,
                "edit-change",
                now,
            )
            .unwrap()
            .unwrap();
        let row = store.get_desk_event("a", &check_id).unwrap().unwrap();
        assert!(row.resolved_at.is_none());
        assert!(row.summary.contains("new title"));
        assert!(!row.summary.contains("old title"));
        assert_eq!(row.payload["version"].as_i64(), Some(edited.version));
        assert_eq!(edited.check_version, Some(edited.version));
    }

    #[test]
    fn human_edit_keeps_a_live_check_current_and_legacy_orphans_expire() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let deadline = "2026-12-16T10:00:00Z";
        let item = store
            .track_open_thread(
                "a",
                "old title",
                None,
                None,
                Some("direct:agent:a|human:local"),
                now,
                "human-edit-track",
            )
            .unwrap();
        let event = super::super::desk_inbox::NewDeskEvent {
            agent_id: "a".into(),
            kind: "loose_end".into(),
            summary: "old title".into(),
            payload: Some(serde_json::json!({"open_thread_id": item.id})),
            deadline_at: Some(deadline.into()),
            wake: true,
            ..Default::default()
        };
        assert!(
            store
                .issue_open_thread_check_with_event(&item.id, item.version, &event, deadline, now,)
                .unwrap()
        );
        let checking = store
            .get_open_thread_human(&item.id, None, None, None)
            .unwrap()
            .unwrap();
        let decision = OpenThreadDecision {
            title: Some("new title"),
            ..human_decision(&checking, "edit", None, "human-edit", now)
        };
        let DecideOutcome::Applied(edited) = store.decide_open_thread(&decision).unwrap() else {
            panic!("edit was not applied");
        };
        assert_eq!(edited.check_inbox_id, checking.check_inbox_id);
        assert_eq!(edited.check_version, Some(edited.version));
        let check = store
            .get_desk_event("a", edited.check_inbox_id.as_deref().unwrap())
            .unwrap()
            .unwrap();
        assert!(check.resolved_at.is_none());
        assert!(check.summary.contains("new title"));
        assert_eq!(check.payload["version"].as_i64(), Some(edited.version));
        assert!(store.due_open_threads(now, 10).unwrap().is_empty());

        // Reproduce the three missing refs created by the old human edit.
        store.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            retire_open_thread_check_tx(&tx, &edited, now)?;
            tx.execute("UPDATE open_threads SET check_event=NULL,check_inbox_id=NULL,check_version=NULL WHERE id=?1", [&item.id])?;
            tx.commit()
        }).unwrap();
        let due = store.due_open_threads(deadline, 10).unwrap();
        assert_eq!(due.len(), 1);
        let repaired = store
            .expire_open_thread_check(&due[0].id, "", deadline)
            .unwrap()
            .unwrap();
        assert_eq!(repaired.phase, "scheduled");
        assert_eq!(
            repaired.checks, 1,
            "recovery must not reset the finite check budget"
        );
        assert!(
            store
                .expire_open_thread_check(&due[0].id, "", deadline)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn queued_phase_does_not_start_the_attention_clock() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let item = store
            .track_open_thread("a", "queued", None, None, None, now, "chase-gate")
            .unwrap();
        store
            .with_connection(|c| {
                c.execute(
                    "UPDATE open_threads SET phase='queued',queued_at=?2 WHERE id=?1 AND kind='thread'",
                    params![item.id.as_str(), now],
                )?;
                Ok(())
            })
            .unwrap();
        let after = store
            .list_open_threads(Some("a"), None)
            .unwrap()
            .into_iter()
            .find(|row| row.id == item.id)
            .unwrap();
        assert!(after.chase_due_at.is_none());
        assert!(after.asked_at.is_none());
        assert_eq!(after.version, item.version);
        assert!(store.due_open_threads(now, 10).unwrap().is_empty());
    }
    fn decide(
        store: &Store,
        item: &OpenThread,
        action: &str,
        key: &str,
        now: &str,
    ) -> Result<DecideOutcome, DecideError> {
        store.decide_open_thread(&OpenThreadDecision {
            id: &item.id,
            action,
            version: item.version,
            cycle: item.cycle,
            asked_message: None,
            thread_id: None,
            posted_version: None,
            card: false,
            until: None,
            title: None,
            detail: None,
            reason: None,
            request_key: key,
            now,
        })
    }

    fn agent(id: &str) -> Agent {
        Agent {
            id: id.into(),
            display_name: id.into(),
            handle: id.into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        }
    }

    #[test]
    fn human_do_marks_action_requested_and_wakes_the_owner_check() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let item = store
            .track_open_thread("a", "ship it", None, None, None, now, "do-key")
            .unwrap();
        // originless items are desk-only: invisible to the human API
        assert!(matches!(
            decide(&store, &item, "do", "d1", now),
            Err(DecideError::NotFound)
        ));
        let visible = store
            .track_open_thread(
                "a",
                "visible",
                None,
                Some("msg-1"),
                Some("direct:agent:a|human:local"),
                now,
                "vis-key",
            )
            .unwrap();
        let out = decide(&store, &visible, "do", "d2", now).unwrap();
        let DecideOutcome::Applied(done) = out else {
            panic!("expected applied");
        };
        assert_eq!(done.state, "open");
        assert_eq!(done.phase, "action_requested");
        assert!(done.action_requested);
        assert_eq!(done.checks, 0);
        assert_eq!(done.next_check_at, now);
        assert!(
            store
                .due_open_threads(now, 10)
                .unwrap()
                .iter()
                .any(|i| i.id == visible.id)
        );
        // replay with the same key+payload returns the record, not a second change
        let replay = decide(&store, &visible, "do", "d2", now).unwrap();
        assert!(matches!(replay, DecideOutcome::Replayed(_)));
        // same key, different action conflicts
        assert!(matches!(
            decide(&store, &visible, "later", "d2", now),
            Err(DecideError::Conflict(_))
        ));
    }

    #[test]
    fn later_starts_a_new_cycle_and_drop_needs_a_reason() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let item = store
            .track_open_thread(
                "a",
                "later",
                None,
                Some("msg-2"),
                Some("direct:agent:a|human:local"),
                now,
                "lat-key",
            )
            .unwrap();
        let out = store
            .decide_open_thread(&OpenThreadDecision {
                id: &item.id,
                action: "later",
                version: item.version,
                cycle: item.cycle,
                asked_message: None,
                thread_id: None,
                posted_version: None,
                card: false,
                until: Some("1w"),
                title: None,
                detail: None,
                reason: None,
                request_key: "l1",
                now,
            })
            .unwrap();
        let DecideOutcome::Applied(done) = out else {
            panic!("expected applied");
        };
        assert_eq!(done.cycle, item.cycle + 1);
        assert_eq!(done.phase, "scheduled");
        assert_eq!(done.next_check_at, "2026-12-22T10:00:00Z");
        assert_eq!(
            done.not_before.as_deref(),
            Some(done.next_check_at.as_str())
        );
        assert_eq!(
            done.deadline_at.as_deref(),
            Some(done.next_check_at.as_str())
        );
        assert_eq!(done.checks, 0);
        assert!(matches!(
            decide(&store, &done, "drop", "x", now),
            Err(DecideError::Invalid(_))
        ));
        let dropped = store
            .decide_open_thread(&OpenThreadDecision {
                id: &done.id,
                action: "drop",
                version: done.version,
                cycle: done.cycle,
                asked_message: None,
                thread_id: None,
                posted_version: None,
                card: false,
                until: None,
                title: None,
                detail: None,
                reason: Some("no longer relevant"),
                request_key: "d1",
                now,
            })
            .unwrap();
        let DecideOutcome::Applied(dropped) = dropped else {
            panic!("expected applied");
        };
        assert_eq!(dropped.state, "dropped");
        assert_eq!(dropped.phase, "off");
        assert_eq!(
            dropped.completion_note.as_deref(),
            Some("no longer relevant")
        );
        store
            .with_connection(|c| {
                c.execute(
                    "INSERT INTO loose_origins(inbox_id,message_id,owner,thread_id,eligible) VALUES('inbox-1','msg-2','a','direct:agent:a|human:local',1)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        // revive re-opens with a new cycle and an immediate check
        let revived = store
            .decide_open_thread(&OpenThreadDecision {
                id: &dropped.id,
                action: "revive",
                version: dropped.version,
                cycle: dropped.cycle,
                asked_message: None,
                thread_id: None,
                posted_version: None,
                card: false,
                until: None,
                title: None,
                detail: None,
                reason: None,
                request_key: "r1",
                now,
            })
            .unwrap();
        let DecideOutcome::Applied(revived) = revived else {
            panic!("expected applied");
        };
        assert_eq!(revived.state, "open");
        assert_eq!(revived.cycle, dropped.cycle + 1);
        assert_eq!(revived.next_check_at, now);
    }

    #[test]
    fn card_decisions_require_the_posted_ask_identity() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let item = store
            .track_open_thread(
                "a",
                "card",
                None,
                Some("msg-3"),
                Some("direct:agent:a|human:local"),
                now,
                "card-key",
            )
            .unwrap();
        // no attention_items row exists yet (posts arrive in 2c): card taps conflict
        let out = store.decide_open_thread(&OpenThreadDecision {
            id: &item.id,
            action: "do",
            version: item.version,
            cycle: item.cycle,
            asked_message: None,
            thread_id: Some("direct:agent:a|human:local"),
            posted_version: Some(1),
            card: true,
            until: None,
            title: None,
            detail: None,
            reason: None,
            request_key: "c1",
            now,
        });
        assert!(matches!(out, Err(DecideError::Conflict(_))));
        // list-source decisions still work with just version+cycle
        assert!(matches!(
            decide(&store, &item, "do", "c2", now),
            Ok(DecideOutcome::Applied(_))
        ));
    }

    #[test]
    fn action_requested_check_exhaustion_parks_owner_missed() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let item = store
            .track_open_thread(
                "a",
                "doomed",
                None,
                Some("msg-4"),
                Some("direct:agent:a|human:local"),
                now,
                "doom-key",
            )
            .unwrap();
        let done = match decide(&store, &item, "do", "dd", now).unwrap() {
            DecideOutcome::Applied(item) => item,
            _ => panic!("expected applied"),
        };
        // simulate the third unanswered owner check
        store
            .with_connection(|c| {
                c.execute(
                    "UPDATE open_threads SET phase='checking',checks=3,check_inbox_id='de-x',next_check_at=?2 WHERE id=?1 AND kind='thread'",
                    params![done.id.as_str(), "2026-12-14T00:00:00Z"],
                )?;
                Ok(())
            })
            .unwrap();
        let expired = store
            .expire_open_thread_check(&done.id, "de-x", "2026-12-15T11:00:00Z")
            .unwrap()
            .unwrap();
        assert_eq!(expired.state, "dormant");
        assert_eq!(expired.phase, "off");
        assert_eq!(expired.park_reason.as_deref(), Some("owner_missed"));
    }

    #[test]
    fn owner_pass_moves_the_thread_to_a_permitted_destination() {
        let store = Store::open_in_memory().unwrap();
        store.create_agent(&agent("a")).unwrap();
        store.create_agent(&agent("b")).unwrap();
        let now = "2026-12-15T10:00:00Z";
        store
            .with_connection(|c| {
                c.execute(
                    "INSERT INTO board_threads(id,scope,subject_id,title,created_at) VALUES('direct:agent:a|agent:b','dm',NULL,'dm',?1)",
                    [now],
                )?;
                c.execute(
                    "INSERT INTO board_participants(thread_id,actor_id,actor_kind) VALUES('direct:agent:a|agent:b','a','agent'),('direct:agent:a|agent:b','b','agent')",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        let item = store
            .track_open_thread(
                "a",
                "pass me",
                None,
                Some("msg-5"),
                Some("direct:agent:a|agent:b"),
                now,
                "pass-key",
            )
            .unwrap();
        let passed = store
            .pass_open_thread_owner(&item.id, "a", "b", item.version, "p1", now)
            .unwrap()
            .unwrap();
        assert_eq!(passed.owner, "b");
        assert_eq!(passed.cycle, item.cycle + 1);
        assert_eq!(passed.phase, "scheduled");
        assert_eq!(passed.next_check_at, now);
        // stale version returns None; non-owner is refused
        assert!(
            store
                .pass_open_thread_owner(&item.id, "a", "b", item.version, "p2", now)
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .pass_open_thread_owner(&passed.id, "a", "b", passed.version, "p3", now)
                .unwrap()
                .is_none(),
            "non-owner pass is a no-op"
        );
        // originless items cannot leave the desk
        let desk_only = store
            .track_open_thread("a", "mine", None, None, None, now, "desk-key")
            .unwrap();
        assert!(
            store
                .pass_open_thread_owner(&desk_only.id, "a", "b", desk_only.version, "p4", now)
                .is_err()
        );
    }

    fn seed_review_candidate(
        store: &Store,
        owner: &str,
        message_id: &str,
        inbox_id: &str,
        resolved_at: &str,
        body: &str,
    ) {
        seed_review_candidate_with(
            store,
            owner,
            message_id,
            inbox_id,
            resolved_at,
            serde_json::json!({"body": body}),
            None,
        );
    }

    fn seed_review_candidate_with(
        store: &Store,
        owner: &str,
        message_id: &str,
        inbox_id: &str,
        resolved_at: &str,
        payload: serde_json::Value,
        settled_link: Option<&str>,
    ) {
        let thread = format!("dm:{owner}");
        store
            .append_event(&crate::coordination::types::CoordinationEvent {
                event_id: message_id.into(),
                thread_id: thread.clone(),
                partition_key: thread.clone(),
                sequence: 0,
                event_type: "message.posted".into(),
                actor_kind: "human".into(),
                actor_id: crate::coordination::LOCAL_HUMAN_ID.into(),
                payload_version: 1,
                payload,
                causation_id: None,
                correlation_id: None,
                idempotency_key: format!("idem-{message_id}"),
                created_at: resolved_at.into(),
            })
            .unwrap();
        store
            .with_connection(|c| {
                c.execute(
                    "INSERT OR IGNORE INTO board_participants(thread_id,actor_id,actor_kind) VALUES(?1,?2,'agent')",
                    params![thread, owner],
                )?;
                c.execute(
                    "INSERT INTO desk_inbox(id,agent_id,kind,thread_id,reply_thread,source_ref,priority,is_mention,summary,payload_json,deadline_at,wake,created_at,updated_at,delivered_at,presented_at,resolved_at,resolution,attempts,settled_via,settled_link)
                     VALUES(?1,?2,'dm',?3,?3,?4,30,0,'summary','{}',NULL,1,?5,?5,NULL,NULL,?5,'ack',0,'message.send',?6)",
                    params![inbox_id, owner, thread, message_id, resolved_at, settled_link],
                )?;
                c.execute(
                    "INSERT INTO loose_origins(inbox_id,message_id,owner,thread_id,eligible) VALUES(?1,?2,?3,?4,1)",
                    params![inbox_id, message_id, owner, thread],
                )?;
                Ok(())
            })
            .unwrap();
    }

    fn initialize_review_cursor(store: &Store, owner: &str) {
        store.upsert_agent(&agent(owner)).unwrap();
        let created = store
            .sweep_loose_end_reviews("2026-12-15T12:00:00Z", "2026-12-15")
            .unwrap();
        assert!(created.is_empty());
    }

    fn review_candidates(store: &Store, owner: &str, day: &str) -> Vec<serde_json::Value> {
        store
            .with_connection(|c| {
                let raw: String = c.query_row(
                    "SELECT candidates_json FROM loose_reviews WHERE owner=?1 AND local_day=?2",
                    params![owner, day],
                    |r| r.get(0),
                )?;
                Ok(serde_json::from_str(&raw).unwrap_or_default())
            })
            .unwrap()
    }

    #[test]
    fn daily_review_initializes_without_seeding_then_offers_one_row_per_day() {
        let store = Store::open_in_memory().unwrap();
        initialize_review_cursor(&store, "a");
        seed_review_candidate(
            &store,
            "a",
            "msg-pre",
            "in-pre",
            "2026-12-15T09:00:00Z",
            "historical miss",
        );
        assert!(
            store
                .sweep_loose_end_reviews("2026-12-15T13:00:00Z", "2026-12-15")
                .unwrap()
                .is_empty(),
            "the cursor initialization row already owns this local day"
        );
        seed_review_candidate(
            &store,
            "a",
            "msg-new",
            "in-new",
            "2026-12-15T12:00:01Z",
            "please remember to renew the passport",
        );
        let created = store
            .sweep_loose_end_reviews("2026-12-16T13:00:00Z", "2026-12-16")
            .unwrap();
        assert_eq!(created.len(), 1);
        let event = store.get_desk_event("a", &created[0]).unwrap().unwrap();
        assert_eq!(event.kind, "loose_end_review");
        assert!(event.wake);
        let candidates = review_candidates(&store, "a", "2026-12-16");
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0]["id"], "msg-new");
        assert_eq!(
            candidates[0]["excerpt"],
            "please remember to renew the passport"
        );
        assert!(
            store
                .sweep_loose_end_reviews("2026-12-16T14:00:00Z", "2026-12-16")
                .unwrap()
                .is_empty(),
            "a second sweep in the same local day must not duplicate the row"
        );
    }

    #[test]
    fn explicit_deadline_does_not_become_a_hold_or_spend_the_snooze_budget() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-18T10:00:00Z";
        let due = "2026-12-18T12:00:00Z";
        let item = store
            .track_open_thread_with_deadline("a", "verify", None, None, None, now, "key", Some(due))
            .unwrap();
        assert_eq!(item.deadline_at.as_deref(), Some(due));
        assert!(item.not_before.is_none());
        assert_eq!(item.snoozes, 0);
        assert!(
            store
                .track_open_thread_with_check(
                    "a",
                    "verify",
                    None,
                    None,
                    None,
                    now,
                    "key",
                    Some(due)
                )
                .is_err(),
            "a retry cannot reinterpret a deadline as a hold"
        );
        assert!(
            store
                .snooze_open_thread(&item.id, "a", item.version, "2026-12-18T13:00:00Z", now)
                .is_err()
        );
        let snoozed = store
            .snooze_open_thread(&item.id, "a", item.version, "2026-12-18T11:00:00Z", now)
            .unwrap()
            .unwrap();
        assert_eq!(snoozed.deadline_at, item.deadline_at);
        assert_eq!(snoozed.not_before.as_deref(), Some("2026-12-18T11:00:00Z"));
        assert!(store.due_open_threads(now, 10).unwrap().is_empty());
    }

    #[test]
    fn human_pause_inside_the_deadline_does_not_postpone_it_and_do_overrides_the_pause() {
        let store = Store::open_in_memory().unwrap();
        let start = "2026-12-18T10:00:00Z";
        let deadline = "2026-12-20T10:00:00Z";
        let resume = "2026-12-19T10:00:00Z";
        let item = store
            .track_open_thread_with_deadline(
                "a",
                "take a look",
                None,
                Some("m"),
                Some("direct:agent:a|human:local"),
                start,
                "key",
                Some(deadline),
            )
            .unwrap();
        let pause = OpenThreadDecision {
            until: Some(resume),
            ..human_decision(&item, "later", None, "pause", start)
        };
        let DecideOutcome::Applied(paused) = store.decide_open_thread(&pause).unwrap() else {
            panic!("pause not applied")
        };
        assert_eq!(paused.not_before.as_deref(), Some(resume));
        assert_eq!(paused.deadline_at, item.deadline_at);
        assert!(
            store
                .due_open_threads("2026-12-19T09:59:00Z", 10)
                .unwrap()
                .is_empty()
        );
        let DecideOutcome::Applied(ready) = decide(&store, &paused, "do", "now", start).unwrap()
        else {
            panic!("do not applied")
        };
        assert!(ready.not_before.is_none());
        assert_eq!(ready.deadline_at, item.deadline_at);
        assert_eq!(store.due_open_threads(start, 10).unwrap()[0].id, item.id);
    }

    #[test]
    fn migration_keeps_old_open_thread_check_times_without_inventing_deadlines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("continuity.db");
        let store = Store::open(&path).unwrap();
        let before = store
            .track_open_thread_with_check(
                "a",
                "not before noon",
                None,
                None,
                None,
                "2026-12-18T10:00:00Z",
                "old",
                Some("2026-12-18T12:00:00Z"),
            )
            .unwrap();
        drop(store);
        {
            let c = rusqlite::Connection::open(&path).unwrap();
            c.execute_batch(
                "DROP INDEX open_threads_early_review;
                DROP INDEX open_threads_link_deadline;
                ALTER TABLE open_threads DROP COLUMN deadline_at;
                ALTER TABLE open_threads DROP COLUMN not_before;
                ALTER TABLE open_threads DROP COLUMN deadline_checked_at;",
            )
            .unwrap();
        }
        let migrated = Store::open(&path).unwrap();
        let old = migrated
            .list_open_threads(Some("a"), Some("open"))
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(old.next_check_at, before.next_check_at);
        assert!(old.deadline_at.is_none() && old.not_before.is_none());
        assert!(
            migrated
                .due_open_threads("2026-12-18T11:59:59Z", 10)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            migrated
                .due_open_threads("2026-12-18T12:00:00Z", 10)
                .unwrap()[0]
                .id,
            old.id
        );
    }

    #[test]
    fn default_follow_up_is_twelve_hours_and_explicit_check_in_wins() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let plain = store
            .track_open_thread("a", "plain", None, None, None, now, "plain-key")
            .unwrap();
        assert_eq!(plain.next_check_at, "2026-12-15T22:00:00Z");
        assert_eq!(plain.snoozes, 0);
        let custom = store
            .track_open_thread_with_check(
                "a",
                "custom",
                None,
                None,
                None,
                now,
                "custom-key",
                Some("2026-12-17T10:00:00Z"),
            )
            .unwrap();
        assert_eq!(custom.next_check_at, "2026-12-17T10:00:00Z");
        seed_review_candidate(&store, "a", "msg-origin", "in-01", now, "follow up");
        let origin = store
            .track_open_thread_origin_with_check(
                "a",
                "origin",
                None,
                "msg-origin",
                "origin-key",
                now,
                None,
            )
            .unwrap();
        assert_eq!(origin.next_check_at, "2026-12-15T22:00:00Z");
        seed_review_candidate(&store, "a", "msg-custom", "in-02", now, "later");
        let origin_custom = store
            .track_open_thread_origin_with_check(
                "a",
                "origin custom",
                None,
                "msg-custom",
                "origin-custom-key",
                now,
                Some("2026-12-16T09:00:00Z"),
            )
            .unwrap();
        assert_eq!(origin_custom.next_check_at, "2026-12-16T09:00:00Z");
    }

    #[test]
    fn daily_review_filters_settled_origins_at_commit() {
        let store = Store::open_in_memory().unwrap();
        initialize_review_cursor(&store, "a");
        seed_review_candidate(
            &store,
            "a",
            "msg-valid",
            "in-01",
            "2026-12-15T12:00:01Z",
            "valid candidate",
        );
        seed_review_candidate_with(
            &store,
            "a",
            "msg-link",
            "in-02",
            "2026-12-15T12:00:02Z",
            serde_json::json!({"body":"already linked"}),
            Some("task-1"),
        );
        seed_review_candidate(
            &store,
            "a",
            "msg-owned",
            "in-03",
            "2026-12-15T12:00:03Z",
            "manually tracked",
        );
        store
            .track_open_thread_origin_with_check(
                "a",
                "manual",
                None,
                "msg-owned",
                "manual-key",
                "2026-12-15T13:00:00Z",
                None,
            )
            .unwrap();
        seed_review_candidate_with(
            &store,
            "a",
            "msg-choice",
            "in-04",
            "2026-12-15T12:00:04Z",
            serde_json::json!({"body":"yes","answers":{"q0":"yes"}}),
            None,
        );
        seed_review_candidate_with(
            &store,
            "a",
            "msg-redacted",
            "in-05",
            "2026-12-15T12:00:05Z",
            serde_json::json!({"body":"","unsent":{"at":"2026-12-15T12:00:05Z"}}),
            None,
        );
        store
            .with_connection(|c| {
                c.execute(
                    "INSERT INTO open_threads(id,owner,title,state,next_check_at,version,cycle,phase,asked_message,created_at,updated_at)
                     VALUES('le-chase','a','chase','asked','2026-12-16T12:00:00Z',1,1,'waiting','ask-1','2026-12-15T12:00:00Z','2026-12-15T12:00:00Z')",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        seed_review_candidate_with(
            &store,
            "a",
            "msg-chase-reply",
            "in-06",
            "2026-12-15T12:00:06Z",
            serde_json::json!({"body":"reply to the chase","reply_to":"ask-1"}),
            None,
        );
        let created = store
            .sweep_loose_end_reviews("2026-12-16T13:00:00Z", "2026-12-16")
            .unwrap();
        assert_eq!(created.len(), 1);
        let candidates = review_candidates(&store, "a", "2026-12-16");
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0]["id"], "msg-valid");
    }

    #[test]
    fn daily_review_carries_unoffered_remainder_and_expires_prior_event() {
        let store = Store::open_in_memory().unwrap();
        initialize_review_cursor(&store, "a");
        for index in 0..21 {
            seed_review_candidate(
                &store,
                "a",
                &format!("msg-{index:02}"),
                &format!("in-{index:02}"),
                "2026-12-15T12:00:01Z",
                &format!("candidate {index}"),
            );
        }
        let first = store
            .sweep_loose_end_reviews("2026-12-16T13:00:00Z", "2026-12-16")
            .unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(review_candidates(&store, "a", "2026-12-16").len(), 20);
        let second = store
            .sweep_loose_end_reviews("2026-12-17T13:00:00Z", "2026-12-17")
            .unwrap();
        assert_eq!(second.len(), 1);
        let remainder = review_candidates(&store, "a", "2026-12-17");
        assert_eq!(remainder.len(), 1);
        assert_eq!(remainder[0]["id"], "msg-20");
        let expired = store.get_desk_event("a", &first[0]).unwrap().unwrap();
        assert_eq!(expired.resolution.as_deref(), Some("expired"));
        assert!(expired.resolved_at.is_some());
    }

    #[test]
    fn review_acceptance_is_strict_atomic_per_id_and_settles_once() {
        let store = Store::open_in_memory().unwrap();
        initialize_review_cursor(&store, "a");
        seed_review_candidate(
            &store,
            "a",
            "msg-accept",
            "in-accept",
            "2026-12-15T12:00:01Z",
            "renew the passport",
        );
        seed_review_candidate(
            &store,
            "a",
            "msg-gone",
            "in-gone",
            "2026-12-15T12:00:02Z",
            "redact me later",
        );
        let review_id = store
            .sweep_loose_end_reviews("2026-12-16T13:00:00Z", "2026-12-16")
            .unwrap()[0]
            .clone();
        assert!(
            store
                .accept_loose_end_review(
                    "a",
                    &review_id,
                    &["not-offered".into()],
                    "2026-12-16T14:00:00Z",
                )
                .is_err(),
            "unoffered ids reject the whole acceptance"
        );
        assert!(
            store
                .get_desk_event("a", &review_id)
                .unwrap()
                .unwrap()
                .resolved_at
                .is_none()
        );
        assert!(store.list_open_threads(Some("a"), None).unwrap().is_empty());
        store
            .with_connection(|c| {
                c.execute(
                    "UPDATE board_events SET payload_json=json_set(payload_json,'$.unsent',json_object('at','2026-12-16T13:30:00Z')) WHERE event_id='msg-gone'",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        let outcomes = store
            .accept_loose_end_review(
                "a",
                &review_id,
                &["msg-accept".into(), "msg-gone".into()],
                "2026-12-16T14:00:00Z",
            )
            .unwrap();
        assert_eq!(outcomes.len(), 2);
        assert_eq!(outcomes[0].status, "tracked");
        assert_eq!(outcomes[1].status, "ineligible");
        let items = store.list_open_threads(Some("a"), None).unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].origin_message.as_deref(), Some("msg-accept"));
        assert_eq!(items[0].title, "renew the passport");
        let settled = store.get_desk_event("a", &review_id).unwrap().unwrap();
        assert!(settled.resolved_at.is_some());
        let settled_via: String = store
            .with_connection(|c| {
                c.query_row(
                    "SELECT settled_via FROM desk_inbox WHERE id=?1",
                    [review_id.as_str()],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(settled_via, "loose.track");
        assert!(
            store
                .accept_loose_end_review(
                    "a",
                    &review_id,
                    &["msg-accept".into()],
                    "2026-12-16T15:00:00Z",
                )
                .is_err(),
            "a settled review cannot be accepted twice"
        );
        assert_eq!(store.list_open_threads(Some("a"), None).unwrap().len(), 1);
    }
}
