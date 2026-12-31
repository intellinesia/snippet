//! A worker's blocker: told to the task's owner once, timed from when the owner
//! is shown it, and relayed to Lead only when the owner cannot act or did not.
//!
//! `BlockerRef` is the identity every notice of one blocker shares. A room post
//! is known by its event id; a blocked report with no post by an id of its own.

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use super::desk_inbox::{NewDeskEvent, insert_row, normalize_ts};
use super::tasks::{NotificationMarker, Task, TaskStatus};
use super::types::CoordinationEvent;
use super::{Store, StoreError};
use crate::conversations::canonical_session_id;
use crate::lead::SESSION_ID as LEAD;

/// Notice kind for a room blocker told to the task's owner.
pub const BLOCKER: &str = "blocker";
/// Notice kind for a blocker relayed to Lead.
pub const BLOCKER_ESCALATED: &str = "blocker_escalated";
/// Envelope Lead gets for one; its opening tag carries the receipt.
pub(crate) const RELAY_TAG: &str = "blocker_relay";
const BLOCKED_REPORT: &str = "blocked";

/// A session that posts a blocker and reports it in the same words this close
/// together said one thing twice.
const PAIR_SECS: i64 = 120;

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct BlockerRef {
    /// Receipt for this one notice.
    pub notice: String,
    /// The room post's event id, or the report's own `notice`.
    pub blocker: String,
    /// The post that repeated this report, when the report was recorded first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub post: Option<String>,
    /// The session that raised it.
    #[serde(default)]
    pub session: String,
    pub at: String,
    /// The worker also reported the task blocked on it.
    #[serde(default)]
    pub reported: bool,
    /// The room post itself went to Lead, so a relay would repeat it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub lead_told: bool,
}

impl BlockerRef {
    fn covers(&self, id: &str) -> bool {
        self.blocker == id || self.post.as_deref() == Some(id)
    }

    fn said_by(&self, session: &str, at: &str) -> bool {
        let time = |ts: &str| chrono::DateTime::parse_from_rfc3339(ts).ok();
        !session.is_empty()
            && self.session == session
            && time(&self.at)
                .zip(time(at))
                .is_some_and(|(a, b)| (a - b).num_seconds().abs() <= PAIR_SECS)
    }
}

/// An owner's open blocker row that is due and not yet relayed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OpenBlocker {
    pub row: String,
    pub owner: String,
    pub task_id: String,
    pub blocker: String,
    pub owner_status: Option<String>,
    pub deadline_at: Option<String>,
    pub presented_at: Option<String>,
}

/// A blocker post's words. Compared with the worker's report to join the two, so
/// its items are added where the notice is rendered.
fn post_text(event: &CoordinationEvent) -> String {
    let body = event.payload["body"].as_str().unwrap_or_default().trim();
    if body.is_empty() {
        "(no text; see the task room)".into()
    } else {
        body.into()
    }
}

fn post_message(event_id: &str, text: &str) -> String {
    format!("[msg:{event_id}] {text}")
}

/// A notice's words without the post id a desk replies to.
fn words(marker: &NotificationMarker) -> &str {
    match marker.blocker.as_ref() {
        Some(b) if marker.kind == BLOCKER => marker
            .message
            .strip_prefix(&post_message(&b.blocker, ""))
            .unwrap_or(&marker.message),
        _ => &marker.message,
    }
}

fn new_notice() -> String {
    uuid::Uuid::new_v4().to_string()
}

impl Task {
    /// Tell the owner of a room post, unless it already has it. True when queued.
    fn push_blocker_post(&mut self, event: &CoordinationEvent) -> bool {
        let id = event.event_id.as_str();
        if self
            .notifications
            .iter()
            .any(|n| n.blocker.as_ref().is_some_and(|b| b.covers(id)))
        {
            return false;
        }
        let session = event.payload["origin_session"]
            .as_str()
            .map(canonical_session_id)
            .unwrap_or_default();
        let text = post_text(event);
        if self.status == TaskStatus::Blocked
            && let Some(report) = self
                .notifications
                .iter_mut()
                .rev()
                .filter(|n| n.kind == BLOCKED_REPORT && n.message.trim() == text)
                .filter_map(|n| n.blocker.as_mut())
                .find(|b| {
                    b.blocker == b.notice
                        && b.post.is_none()
                        && b.said_by(&session, &event.created_at)
                })
        {
            report.post = Some(id.into());
            return false;
        }
        self.notifications.push(NotificationMarker {
            target: self.notification_target(),
            kind: BLOCKER.into(),
            message: post_message(id, &text),
            delivered: false,
            origin_reported: false,
            blocker: Some(BlockerRef {
                notice: new_notice(),
                blocker: id.into(),
                post: None,
                session,
                at: event.created_at.clone(),
                reported: false,
                lead_told: false,
            }),
        });
        true
    }

    /// Tell the owner of a blocked report, or join it to the post that said it.
    pub(super) fn push_blocked_report(
        &mut self,
        session: Option<&str>,
        summary: String,
        now: &str,
    ) {
        let session = session.map(canonical_session_id).unwrap_or_default();
        let post = self
            .notifications
            .iter_mut()
            .rev()
            .filter(|n| n.kind == BLOCKER && words(n).trim() == summary.trim())
            .filter_map(|n| n.blocker.as_mut())
            .find(|b| !b.reported && b.said_by(&session, now))
            .map(|b| {
                b.reported = true;
                b.blocker.clone()
            });
        let notice = new_notice();
        self.notifications.push(NotificationMarker {
            target: self.notification_target(),
            kind: BLOCKED_REPORT.into(),
            message: summary,
            delivered: post.is_some(),
            origin_reported: false,
            blocker: Some(BlockerRef {
                blocker: post.unwrap_or_else(|| notice.clone()),
                notice,
                post: None,
                session,
                at: now.into(),
                reported: true,
                lead_told: false,
            }),
        });
    }
}

fn markers_on(
    conn: &Connection,
    task_id: &str,
) -> rusqlite::Result<Option<Vec<NotificationMarker>>> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT notifications_json FROM tasks WHERE id = ?1",
            [task_id],
            |r| r.get(0),
        )
        .optional()?;
    raw.map(|raw| {
        serde_json::from_str(&raw).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
        })
    })
    .transpose()
}

fn write_markers(
    conn: &Connection,
    task_id: &str,
    markers: &[NotificationMarker],
    now: &str,
) -> rusqlite::Result<()> {
    let json = serde_json::to_string(markers)
        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
    conn.execute(
        "UPDATE tasks SET notifications_json = ?2, updated_at = ?3 WHERE id = ?1",
        params![task_id, json, now],
    )?;
    Ok(())
}

/// Whether the owner or the user has posted in the room since `raised`. The
/// owner and the worker are often one agent, so a seat's own posts don't count.
fn acted_since(
    conn: &Connection,
    task: &Task,
    owner: &str,
    raised: &BlockerRef,
) -> rusqlite::Result<bool> {
    let seats = conn
        .prepare(
            "SELECT work_session_id FROM task_agents
             WHERE task_id = ?1 AND removed_at IS NULL AND work_session_id IS NOT NULL",
        )?
        .query_map([&task.id], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let posts = conn
        .prepare(
            "SELECT actor_kind, json_extract(payload_json, '$.origin_session') FROM board_events
             WHERE thread_id = ?1 AND event_type IN ('message.posted', 'task.message')
               AND julianday(created_at) > julianday(?2)
               AND json_extract(payload_json, '$.reaction') IS NULL
               AND json_extract(payload_json, '$.unsent') IS NULL
               AND (actor_kind = 'human' OR (actor_kind = 'agent' AND actor_id = ?3))",
        )?
        .query_map(params![task.thread_id, raised.at, owner], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(posts.iter().any(|(kind, origin)| {
        kind == "human"
            || origin
                .as_deref()
                .map(canonical_session_id)
                .is_some_and(|o| {
                    o != raised.session && !seats.iter().any(|s| canonical_session_id(s) == o)
                })
    }))
}

/// Settle the Lead notice an input opens with, in the write that saves the input.
pub(crate) fn receipt_tx(
    conn: &Connection,
    session: &str,
    text: &str,
    now: &str,
) -> rusqlite::Result<()> {
    if session != LEAD || !crate::envelope::is(text, RELAY_TAG) {
        return Ok(());
    }
    let attr = |name| crate::envelope::attr(text, name);
    let Some((task_id, notice)) = attr("task_id").zip(attr("notice_id")) else {
        return Ok(());
    };
    let Some(mut markers) = markers_on(conn, &task_id)? else {
        return Ok(());
    };
    let Some(marker) = markers.iter_mut().find(|n| {
        !n.delivered && n.target == LEAD && n.blocker.as_ref().is_some_and(|b| b.notice == notice)
    }) else {
        return Ok(());
    };
    marker.delivered = true;
    write_markers(conn, &task_id, &markers, now)
}

impl Store {
    /// Queue a room blocker for the task's owner. Keyed by the post, so a replay
    /// queues nothing. Returns whether the owner has something new to hear.
    pub(crate) fn queue_blocker(
        &self,
        task_id: &str,
        event: &CoordinationEvent,
        now: &str,
    ) -> Result<bool, StoreError> {
        let mut queued = false;
        self.update_task_in(task_id, now, |task| queued = task.push_blocker_post(event))?;
        Ok(queued)
    }

    /// Hand a task notice to its desk: the row and the marker's receipt commit
    /// together, so a replay adds no second row. False when already handed over.
    pub(crate) fn deliver_desk_notice(
        &self,
        task_id: &str,
        marker: &NotificationMarker,
        event: &NewDeskEvent,
        now: &str,
    ) -> Result<bool, StoreError> {
        let at = normalize_ts(now)?;
        self.with_connection(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let Some(mut markers) = markers_on(&tx, task_id)? else {
                return Ok(false);
            };
            let Some(pending) = markers.iter_mut().find(|n| !n.delivered && **n == *marker) else {
                return Ok(false);
            };
            pending.delivered = true;
            insert_row(&tx, event, &at)?;
            write_markers(&tx, task_id, &markers, now)?;
            tx.commit()?;
            Ok(true)
        })
    }

    /// Only a human invitation grants a role. Lead's own posts cannot do that.
    pub(crate) fn lead_invited(&self, task: &Task) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM board_events e
                 WHERE e.thread_id = ?1 AND e.event_type IN ('message.posted', 'task.message')
                   AND e.actor_kind = 'human' AND json_type(e.payload_json, '$.to') = 'array'
                   AND EXISTS (SELECT 1 FROM json_each(e.payload_json, '$.to') WHERE value = ?2))",
                params![task.thread_id, LEAD],
                |r| r.get(0),
            )
        })
    }

    /// Record whether a blocker's own room post went to Lead.
    pub(crate) fn set_blocker_lead_told(
        &self,
        task_id: &str,
        event_id: &str,
        told: bool,
        now: &str,
    ) -> Result<(), StoreError> {
        self.update_task_in(task_id, now, |task| {
            for blocker in task.notifications.iter_mut().filter_map(|n| n.blocker.as_mut()) {
                if blocker.covers(event_id) {
                    blocker.lead_told = told;
                }
            }
        })
        .map(drop)
    }

    pub(crate) fn open_blockers(&self, now: &str) -> Result<Vec<OpenBlocker>, StoreError> {
        let now = normalize_ts(now)?;
        self.with_connection(|conn| {
            conn.prepare(
                "SELECT d.id, d.agent_id, json_extract(d.payload_json, '$.task_id'),
                        json_extract(d.payload_json, '$.blocker'), a.status, d.deadline_at, d.presented_at
                 FROM desk_inbox d LEFT JOIN agents a ON a.id = d.agent_id
                 WHERE d.kind = 'task_report' AND d.resolved_at IS NULL
                   AND json_extract(d.payload_json, '$.blocker') IS NOT NULL
                   AND (d.deadline_at IS NULL OR d.deadline_at <= ?1)
                   AND NOT EXISTS (
                        SELECT 1 FROM tasks t, json_each(t.notifications_json) n
                        WHERE t.id = json_extract(d.payload_json, '$.task_id')
                          AND json_extract(n.value, '$.kind') = ?2
                          AND json_extract(n.value, '$.blocker.blocker') = json_extract(d.payload_json, '$.blocker'))
                 ORDER BY d.created_at",
            )?
            .query_map(params![now, BLOCKER_ESCALATED], |r| {
                Ok(OpenBlocker {
                    row: r.get(0)?,
                    owner: r.get(1)?,
                    task_id: r.get(2)?,
                    blocker: r.get(3)?,
                    owner_status: r.get(4)?,
                    deadline_at: r.get(5)?,
                    presented_at: r.get(6)?,
                })
            })?
            .collect()
        })
    }

    /// Relay one blocker to Lead, once. Everything that could have settled it is
    /// checked again in the transaction that writes the relay.
    pub(crate) fn relay_blocker(
        &self,
        open: &OpenBlocker,
        why: &str,
        now: &str,
    ) -> Result<bool, StoreError> {
        self.with_connection(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let unchanged: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM desk_inbox WHERE id = ?1 AND resolved_at IS NULL
                   AND presented_at IS ?2 AND deadline_at IS ?3
                   AND (SELECT status FROM agents WHERE id = desk_inbox.agent_id) IS ?4)",
                params![open.row, open.presented_at, open.deadline_at, open.owner_status],
                |r| r.get(0),
            )?;
            let task = tx
                .query_row(
                    &format!(
                        "SELECT {} FROM tasks WHERE id = ?1",
                        super::tasks::TASK_COLUMNS
                    ),
                    [&open.task_id],
                    super::tasks::task_from_row,
                )
                .optional()?;
            let Some(mut task) = task.filter(|_| unchanged) else {
                return Ok(false);
            };
            let about = |n: &&NotificationMarker| {
                n.blocker
                    .as_ref()
                    .is_some_and(|b| b.blocker == open.blocker)
            };
            if task
                .notifications
                .iter()
                .filter(about)
                .any(|n| n.kind == BLOCKER_ESCALATED)
            {
                return Ok(false);
            }
            let Some((raised, text)) = task
                .notifications
                .iter()
                .find(about)
                .and_then(|n| Some((n.blocker.clone()?, words(n).to_string())))
            else {
                return Ok(false);
            };
            if task.status.is_terminal()
                || task.status == TaskStatus::InReview
                || (raised.reported && task.status != TaskStatus::Blocked)
                || task.notifications.iter().filter(about).any(|n| {
                    n.blocker.as_ref().is_some_and(|b| b.lead_told)
                })
                || acted_since(&tx, &task, &open.owner, &raised)?
            {
                return Ok(false);
            }
            task.notifications.push(NotificationMarker {
                target: LEAD.into(),
                kind: BLOCKER_ESCALATED.into(),
                message: format!("{} {why}.\n{text}", open.owner),
                delivered: false,
                origin_reported: false,
                blocker: Some(BlockerRef {
                    notice: new_notice(),
                    at: now.into(),
                    ..raised
                }),
            });
            write_markers(&tx, &task.id, &task.notifications, now)?;
            tx.commit()?;
            Ok(true)
        })
    }
}
