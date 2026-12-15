use std::collections::HashSet;

use chrono::Duration;
use rusqlite::{OptionalExtension, params};
use serde::Serialize;
use uuid::Uuid;

use super::loose_ends::norm;
use super::{Store, StoreError};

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
    pub open_without_check_time: u64,
}

impl ObligationGaps {
    pub fn is_healthy(&self) -> bool {
        self.unprojected_tasks == 0
            && self.unprojected_owed_replies == 0
            && self.unprojected_questions == 0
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
}

fn plus_minutes(stamp: &str, minutes: i64) -> String {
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
        "question" => "answered".to_string(),
        _ => "closed".to_string(),
    })
}

impl Store {
    fn obligation_sources(&self) -> Result<Vec<SourceItem>, StoreError> {
        self.with_connection(|c| {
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
                    });
                }
            }
            let has_sessions: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='sessions')",
                [],
                |r| r.get(0),
            )?;
            if has_sessions {
                let mut q = c.prepare(
                    "SELECT id,title,updated_at FROM sessions WHERE status='waiting_for_input'",
                )?;
                let rows = q.query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })?;
                for row in rows {
                    let (id, title, updated_at) = row?;
                    items.push(SourceItem {
                        kind: "question",
                        reference: id.clone(),
                        owner: "human".to_string(),
                        title: title.filter(|t| !t.trim().is_empty()).unwrap_or(id),
                        thread_id: None,
                        next_check_at: plus_minutes(&updated_at, 10),
                    });
                }
            }
            Ok(items)
        })
    }

    pub fn project_obligations(&self, now: &str) -> Result<ObligationSync, StoreError> {
        let now = norm(now)?;
        let items = self.obligation_sources()?;
        self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let mut sync = ObligationSync::default();
            let mut live: HashSet<(&str, &str)> = HashSet::new();
            for item in &items {
                live.insert((item.kind, item.reference.as_str()));
                let existing: Option<(String, String, i64)> = tx
                    .query_row(
                        "SELECT id,state,cycle FROM open_threads WHERE kind=?1 AND ref=?2",
                        params![item.kind, item.reference],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .optional()?;
                match existing {
                    None => {
                        let id = format!("le-{}", Uuid::new_v4());
                        tx.execute(
                            "INSERT INTO open_threads(id,kind,ref,owner,title,thread_id,state,next_check_at,phase,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,?6,'open',?7,'scheduled',?8,?8)",
                            params![
                                id,
                                item.kind,
                                item.reference,
                                item.owner,
                                item.title,
                                item.thread_id,
                                item.next_check_at,
                                now
                            ],
                        )?;
                        sync.opened += 1;
                    }
                    Some((id, state, _)) if state == "open" => {
                        tx.execute(
                            "UPDATE open_threads SET owner=?2,title=?3,thread_id=?4,next_check_at=?5,updated_at=?6 WHERE id=?1",
                            params![
                                id,
                                item.owner,
                                item.title,
                                item.thread_id,
                                item.next_check_at,
                                now
                            ],
                        )?;
                        sync.refreshed += 1;
                    }
                    Some((id, _, cycle)) => {
                        tx.execute(
                            "UPDATE open_threads SET owner=?2,title=?3,thread_id=?4,next_check_at=?5,updated_at=?6,state='open',phase='scheduled',cycle=?7,settled_via=NULL,settled_link=NULL WHERE id=?1",
                            params![
                                id,
                                item.owner,
                                item.title,
                                item.thread_id,
                                item.next_check_at,
                                now,
                                cycle + 1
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
                let reason = settle_reason(&tx, &kind, &reference)?;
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
        let items = self.obligation_sources()?;
        self.with_connection(|c| {
            let mut gaps = ObligationGaps::default();
            for item in &items {
                let covered: bool = c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM open_threads WHERE kind=?1 AND ref=?2 AND state='open')",
                    params![item.kind, item.reference],
                    |r| r.get(0),
                )?;
                if covered {
                    continue;
                }
                match item.kind {
                    "task" => gaps.unprojected_tasks += 1,
                    "owed_reply" => gaps.unprojected_owed_replies += 1,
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
}
