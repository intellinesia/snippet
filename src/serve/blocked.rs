//! Blocked tasks with nothing to wait on reach their owning desk, rarely and coalesced.

use super::stall::SessionProbe;
use crate::coordination::desk_inbox::NewDeskEvent;
use crate::coordination::due::DueRow;
use crate::coordination::{BlockedReason, Store, Task, TaskStatus};
use chrono::{DateTime, Duration, Utc};
use serde_json::json;
use std::collections::BTreeMap;

const MAX_BACKOFF_HOURS: i64 = 168;

fn next_due(now: DateTime<Utc>, nags: u32) -> String {
    let hours = (24i64 << nags.min(3)).min(MAX_BACKOFF_HOURS);
    (now + Duration::hours(hours))
        .format("%Y-%m-%dT%H:%M:%S")
        .to_string()
}

fn nags(due: &DueRow) -> u32 {
    due.payload
        .get("nags")
        .and_then(|n| n.as_u64())
        .unwrap_or(0) as u32
}

// Some blocks resolve themselves; only the rest need a desk's decision.
fn waits_on_something(store: &Store, task: &Task, now: DateTime<Utc>) -> bool {
    match &task.blocked_reason {
        Some(BlockedReason::Dependency | BlockedReason::Paths) => return true,
        Some(BlockedReason::Limit {
            resets_at: Some(at),
            ..
        }) if *at > now.timestamp() => return true,
        _ => {}
    }
    !store.blockers_of(&task.id).unwrap_or_default().is_empty()
}

pub(super) fn reason(task: &Task) -> String {
    match &task.blocked_reason {
        Some(BlockedReason::Limit {
            resets_at: Some(_), ..
        }) => "usage window ended, check scope before retrying".into(),
        Some(BlockedReason::SessionFailed { class: Some(c) }) => format!("session failed ({c})"),
        Some(other) => serde_json::to_value(other)
            .ok()
            .and_then(|v| {
                v.get("kind")
                    .and_then(|k| k.as_str())
                    .map(|k| k.replace('_', " "))
            })
            .unwrap_or_else(|| "blocked".into()),
        None if task.dispatch_failures > 0 => "dispatch retries exhausted".into(),
        None => "no reason recorded".into(),
    }
}

fn open_nudge(store: &Store, desk: &str, source: &str) -> bool {
    store
        .with_connection(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM desk_inbox WHERE agent_id=?1 AND source_ref=?2 AND resolved_at IS NULL)",
                [desk, source],
                |r| r.get::<_, bool>(0),
            )
        })
        .unwrap_or(true)
}

fn worker_asking(
    store: &Store,
    task: &Task,
    probe: &impl Fn(&str) -> Option<SessionProbe>,
) -> bool {
    let mut sessions = vec![task.session_id.clone()];
    sessions.extend(
        store
            .list_task_agents(&task.id)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|m| m.work_session_id),
    );
    sessions
        .iter()
        .any(|s| probe(s).is_some_and(|p| p.question.is_some()))
}

/// One digest per desk; an unsettled digest holds the next until the desk acts on it.
pub(super) fn blocked_sweep(
    store: &Store,
    now: DateTime<Utc>,
    probe: impl Fn(&str) -> Option<SessionProbe>,
) -> Vec<String> {
    let stamp = now.to_rfc3339();
    let mut by_desk: BTreeMap<String, Vec<(Task, DueRow)>> = BTreeMap::new();
    for due in store
        .due_rows("blocked_idle", &stamp, u32::MAX)
        .unwrap_or_default()
    {
        let task = match store.get_task(&due.subject) {
            Ok(Some(t)) if t.status == TaskStatus::Blocked => t,
            Ok(_) => {
                let _ = store.finish_due(&due.key, &stamp);
                continue;
            }
            Err(_) => continue,
        };
        let owner = store
            .blocked_task_owner(&task)
            .ok()
            .flatten()
            .filter(|a| store.get_agent(a).ok().flatten().is_some());
        let Some(desk) = owner else {
            let _ = store.finish_due(&due.key, &stamp);
            continue;
        };
        if waits_on_something(store, &task, now) || worker_asking(store, &task, &probe) {
            let _ = store.reschedule_due(&due.key, &next_due(now, 0), &due.payload);
            continue;
        }
        by_desk.entry(desk).or_default().push((task, due));
    }
    let mut surfaced = Vec::new();
    for (desk, rows) in by_desk {
        let source = format!("blocked-tasks:{desk}");
        if open_nudge(store, &desk, &source) {
            for (_, due) in &rows {
                let _ = store.reschedule_due(&due.key, &next_due(now, 0), &due.payload);
            }
            continue;
        }
        let lines: Vec<String> = rows
            .iter()
            .map(|(t, _)| format!("- [{}](task:{}): {}", t.title, t.id, reason(t)))
            .collect();
        let event = NewDeskEvent {
            agent_id: desk.clone(),
            kind: "blocked_tasks".into(),
            source_ref: Some(source),
            priority: 10,
            summary: format!(
                "Blocked with nothing to wait on:\n{}\nFor each, `task.settle task_id=<id> action=retry` runs it again, `action=cancel reason=...` closes it; or ask whoever can unblock it.",
                lines.join("\n")
            ),
            payload: Some(json!({"task_ids": rows.iter().map(|(t, _)| &t.id).collect::<Vec<_>>()})),
            wake: true,
            ..Default::default()
        };
        if store.enqueue_desk_event(&event, &stamp).is_err() {
            continue;
        }
        for (task, due) in rows {
            let n = nags(&due) + 1;
            let _ = store.reschedule_due(&due.key, &next_due(now, n), &json!({"nags": n}));
            surfaced.push(task.id);
        }
    }
    surfaced
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::types::{Agent, AgentKind, AgentStatus};
    use crate::coordination::{TaskLink, TaskLinkKind};

    fn at(hours: i64) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-12-16T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
            + Duration::hours(hours)
    }

    fn task(store: &Store, id: &str, status: TaskStatus, hour: i64) {
        let stamp = at(hour).to_rfc3339();
        let mut t = Task::filed_by_human(
            id.into(),
            format!("T {id}"),
            "d".into(),
            format!("s-{id}"),
            0,
            stamp.clone(),
        );
        t.status = status;
        store.create_task(&t).unwrap();
        store
            .add_task_agent_full(id, "a", "implementer", None, "", "parked", &stamp)
            .unwrap();
    }

    fn digests(store: &Store) -> Vec<String> {
        store
            .list_open_desk_events("a", 50)
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == "blocked_tasks")
            .map(|e| e.id)
            .collect()
    }

    #[test]
    fn reset_replaces_generic_deadline_and_resume_cancels_it() {
        let store = Store::open_in_memory().unwrap();
        for id in ["waiting", "resumed"] {
            let mut t = Task::filed_by_human(
                id.into(),
                id.into(),
                "d".into(),
                id.into(),
                0,
                at(0).to_rfc3339(),
            );
            t.status = TaskStatus::InProgress;
            t.reporting_session = Some(id.into());
            store.create_task(&t).unwrap();
            assert_eq!(
                store
                    .block_tasks_for_session(
                        id,
                        "limited",
                        BlockedReason::Limit {
                            resets_at: Some(at(2).timestamp()),
                            profile: None,
                        },
                        &at(0).to_rfc3339()
                    )
                    .unwrap(),
                1
            );
        }
        store
            .resume_limit_blocked("resumed", &at(1).to_rfc3339())
            .unwrap();
        let due = |h| {
            store
                .due_rows("blocked_idle", &at(h).to_rfc3339(), 10)
                .unwrap()
        };
        assert!(due(1).is_empty());
        assert_eq!(due(2).len(), 1);
        assert_eq!(due(2)[0].subject, "waiting");
    }

    #[test]
    fn stale_blockerless_tasks_reach_their_desk_once_and_coalesce() {
        let store = Store::open_in_memory().unwrap();
        store
            .create_agent(&Agent {
                id: "a".into(),
                display_name: "a".into(),
                handle: "a".into(),
                kind: AgentKind::Worker,
                status: AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        task(&store, "stale", TaskStatus::Blocked, 0);
        task(&store, "stale2", TaskStatus::Blocked, 0);
        task(&store, "fresh", TaskStatus::Blocked, 12);
        task(&store, "dep", TaskStatus::Blocked, 0);
        task(&store, "gate", TaskStatus::Todo, 0);
        task(&store, "done", TaskStatus::Done, 0);
        store
            .link_tasks(&TaskLink {
                from_task_id: "gate".into(),
                to_task_id: "dep".into(),
                kind: TaskLinkKind::Blocks,
                created_at: at(0).to_rfc3339(),
            })
            .unwrap();
        let none = |_: &str| None;

        assert!(blocked_sweep(&store, at(11), none).is_empty());
        assert_eq!(blocked_sweep(&store, at(13), none), ["stale", "stale2"]);
        let first = digests(&store);
        assert_eq!(first.len(), 1);
        let body = &store
            .get_desk_event("a", &first[0])
            .unwrap()
            .unwrap()
            .summary;
        assert!(
            body.contains("task:stale)")
                && !body.contains("task:fresh")
                && !body.contains("task:dep")
                && !body.contains("task:done"),
            "{body}"
        );

        assert!(
            blocked_sweep(&store, at(14), none).is_empty(),
            "not due again so soon"
        );
        assert!(
            blocked_sweep(&store, at(38), none).is_empty(),
            "open digest holds everything"
        );
        assert_eq!(digests(&store), first);

        store
            .resolve_desk_events("a", &first, "noop", &at(39).to_rfc3339())
            .unwrap();
        store
            .update_task_in("stale2", &at(39).to_rfc3339(), |t| {
                t.status = TaskStatus::Todo
            })
            .unwrap();
        let mut again = blocked_sweep(&store, at(63), none);
        again.sort();
        assert_eq!(again, ["fresh", "stale"]);
        assert_eq!(digests(&store).len(), 1);
        assert!(
            store
                .due_rows("blocked_idle", "9999", 10)
                .unwrap()
                .iter()
                .all(|d| d.subject != "stale2")
        );
    }

    #[test]
    fn a_pending_worker_question_holds_the_nudge() {
        let store = Store::open_in_memory().unwrap();
        store
            .create_agent(&Agent {
                id: "a".into(),
                display_name: "a".into(),
                handle: "a".into(),
                kind: AgentKind::Worker,
                status: AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        task(&store, "asks", TaskStatus::Blocked, 0);
        let asking = |_: &str| {
            Some(SessionProbe {
                status: "waiting_for_input".into(),
                why: None,
                question: Some("which?".into()),
                last_said: None,
                ..Default::default()
            })
        };
        assert!(blocked_sweep(&store, at(13), asking).is_empty());
        assert!(digests(&store).is_empty());
    }

    #[test]
    fn owner_prefers_the_implementer_over_earlier_crew() {
        let store = Store::open_in_memory().unwrap();
        for id in ["crew", "worker"] {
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
        let mut task = Task::filed_by_human(
            "t".into(),
            "T".into(),
            "d".into(),
            "s-t".into(),
            0,
            at(0).to_rfc3339(),
        );
        task.status = TaskStatus::Blocked;
        let member =
            |agent: &str, role: &str, status: &str, hour: i64| crate::coordination::TaskAgent {
                task_id: "t".into(),
                agent_id: agent.into(),
                work_session_id: None,
                scope: String::new(),
                status: status.into(),
                role: role.into(),
                added_at: at(hour).to_rfc3339(),
                removed_at: None,
            };
        store
            .create_task_with_agents(
                &task,
                &[
                    member("crew", "reviewer", "waiting", 0),
                    member("worker", "implementer", "parked", 1),
                ],
            )
            .unwrap();
        assert_eq!(
            store.blocked_task_owner(&task).unwrap().as_deref(),
            Some("worker")
        );
    }
}
