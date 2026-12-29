//! A desk's parallelism: how many work sessions it runs at once, and the per-session tool-round counters behind delta
//! progress reports and the stop filter.

use rusqlite::{OptionalExtension, params};
use serde_json::json;

use super::desk_inbox::{DeskEvent, NewDeskEvent, normalize_ts};
use super::{Store, StoreError};

pub const MAX_PARALLEL: u32 = 6;
pub const PROGRESS_EVERY_ROUNDS: u64 = 40;
pub const SLOTS_PAUSED_PRIORITY: i64 = 60;
pub const RESTART_INTERRUPTED_PRIORITY: i64 = 40;

/// A live work session the desk could pause, with what protects it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PauseCandidate {
    pub session_id: String,
    pub task_ids: Vec<String>,
    pub priority: i64,
    pub last_progress_at: String,
    pub in_review: bool,
    pub waiting_for_input: bool,
}

/// The excess over `new_cap`, lowest priority and stalest progress first;
/// work in review or waiting on the user is never chosen.
pub fn select_sessions_to_pause(
    candidates: &[PauseCandidate],
    active: u32,
    new_cap: u32,
) -> Vec<PauseCandidate> {
    let excess = active.saturating_sub(new_cap) as usize;
    if excess == 0 {
        return Vec::new();
    }
    let mut eligible: Vec<&PauseCandidate> = candidates
        .iter()
        .filter(|c| !c.in_review && !c.waiting_for_input)
        .collect();
    eligible.sort_by(|a, b| {
        a.priority
            .cmp(&b.priority)
            .then_with(|| a.last_progress_at.cmp(&b.last_progress_at))
            .then_with(|| a.session_id.cmp(&b.session_id))
    });
    eligible.into_iter().take(excess).cloned().collect()
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProviderChangeOutcome {
    pub parallelism: DeskParallelism,
    pub active: u32,
    pub paused: Vec<PauseCandidate>,
    pub event: Option<DeskEvent>,
}

/// An agent-managed work session a daemon restart stopped mid-task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestartInterrupted {
    pub session_id: String,
    pub agent_id: String,
    pub task_ids: Vec<String>,
    pub restart_ordinal: i64,
}

pub fn auto_parallel_cap(effective_window: u64) -> u32 {
    ((effective_window / 32_000).min(u32::MAX as u64) as u32).clamp(2, MAX_PARALLEL)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeskParallelism {
    pub max_parallel: u32,
    pub source: String,
    pub basis_profile: Option<String>,
    pub basis_window: Option<u64>,
}

pub(crate) fn mark_session_progress_reported_tx(
    conn: &rusqlite::Connection,
    session_id: &str,
    now: &str,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE session_progress SET last_reported_round = tool_rounds, updated_at = ?2 WHERE session_id = ?1",
        params![session_id, now],
    ).map(|_| ())
}

impl Store {
    /// A manual cap holds as set; an auto cap follows the current window.
    pub fn get_desk_parallelism(
        &self,
        agent_id: &str,
        default_window: u64,
    ) -> Result<DeskParallelism, StoreError> {
        let stored = self.with_connection(|conn| {
            conn.query_row(
                "SELECT max_parallel, source, basis_profile, basis_window FROM agent_desk_settings WHERE agent_id = ?1",
                params![agent_id],
                |r| {
                    Ok(DeskParallelism {
                        max_parallel: r.get::<_, i64>(0)?.clamp(1, MAX_PARALLEL as i64) as u32,
                        source: r.get(1)?,
                        basis_profile: r.get(2)?,
                        basis_window: r.get::<_, Option<i64>>(3)?.map(|w| w.max(0) as u64),
                    })
                },
            )
            .optional()
        })?;
        Ok(match stored {
            Some(manual) if manual.source == "manual" => manual,
            other => DeskParallelism {
                max_parallel: auto_parallel_cap(default_window),
                source: "auto".into(),
                basis_profile: other.and_then(|o| o.basis_profile),
                basis_window: Some(default_window),
            },
        })
    }

    pub fn set_desk_parallelism(
        &self,
        agent_id: &str,
        max_parallel: u32,
        source: &str,
        basis_profile: Option<&str>,
        basis_window: Option<u64>,
        now: &str,
    ) -> Result<DeskParallelism, StoreError> {
        if !(1..=MAX_PARALLEL).contains(&max_parallel) {
            return Err(StoreError::InvalidInput(format!(
                "max_parallel must be 1..={MAX_PARALLEL} (got {max_parallel})"
            )));
        }
        if !matches!(source, "auto" | "manual") {
            return Err(StoreError::InvalidInput(format!(
                "source must be auto or manual (got `{source}`)"
            )));
        }
        let now = normalize_ts(now)?;
        self.with_connection(|conn| {
            conn.execute(
                "INSERT INTO agent_desk_settings (agent_id, max_parallel, source, basis_profile, basis_window, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(agent_id) DO UPDATE SET max_parallel = ?2, source = ?3, basis_profile = ?4,
                     basis_window = ?5, updated_at = ?6",
                params![
                    agent_id,
                    max_parallel as i64,
                    source,
                    basis_profile,
                    basis_window.map(|w| w as i64),
                    now
                ],
            )
        })?;
        Ok(DeskParallelism {
            max_parallel,
            source: source.to_string(),
            basis_profile: basis_profile.map(str::to_string),
            basis_window,
        })
    }

    /// Distinct work sessions the agent has live: those carrying a task in
    /// progress whose session is still active (not idle/stopped or user-owned),
    /// and agent-managed sessions running now. Desks and Lead never count.
    pub fn count_active_slots(&self, agent_id: &str) -> Result<u32, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM (
                     SELECT COALESCE(NULLIF(ta.work_session_id, ''), t.session_id) AS sid
                     FROM task_agents ta
                     JOIN tasks t ON t.id = ta.task_id
                     LEFT JOIN sessions s ON s.id = COALESCE(NULLIF(ta.work_session_id, ''), t.session_id)
                     WHERE ta.agent_id = ?1 AND ta.removed_at IS NULL AND t.status = 'in_progress'
                       AND (s.id IS NULL OR (s.managed_by = 'agent' AND s.status IN ('running', 'waiting_for_input')))
                     UNION
                     SELECT s.id FROM sessions s
                     WHERE s.agent_id = ?1 AND s.status = 'running' AND s.managed_by = 'agent'
                       AND s.kind NOT IN ('inbox', 'lead')
                 ) WHERE sid IS NOT NULL AND sid != '' AND sid NOT LIKE 'inbox-%' AND sid != 'lead'",
                params![agent_id],
                |r| r.get::<_, i64>(0),
            )
            .map(|n| n.max(0) as u32)
        })
    }

    /// Count one tool round; returns the total and the rounds since the last report.
    pub fn record_session_tool_round(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        now: &str,
    ) -> Result<(u64, u64), StoreError> {
        let now = normalize_ts(now)?;
        self.with_connection(|conn| {
            conn.execute(
                "INSERT INTO session_progress (session_id, agent_id, tool_rounds, updated_at) VALUES (?1, ?2, 1, ?3)
                 ON CONFLICT(session_id) DO UPDATE SET tool_rounds = tool_rounds + 1,
                     agent_id = COALESCE(?2, agent_id), updated_at = ?3",
                params![session_id, agent_id, now],
            )?;
            conn.query_row(
                "SELECT tool_rounds, last_reported_round FROM session_progress WHERE session_id = ?1",
                params![session_id],
                |r| {
                    let rounds = r.get::<_, i64>(0)?.max(0) as u64;
                    let reported = r.get::<_, i64>(1)?.max(0) as u64;
                    Ok((rounds, rounds.saturating_sub(reported)))
                },
            )
        })
    }

    pub fn mark_session_turn_start(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        now: &str,
    ) -> Result<(), StoreError> {
        let now = normalize_ts(now)?;
        self.with_connection(|conn| {
            conn.execute(
                "INSERT INTO session_progress (session_id, agent_id, updated_at) VALUES (?1, ?2, ?3)
                 ON CONFLICT(session_id) DO UPDATE SET turn_start_round = tool_rounds,
                     agent_id = COALESCE(?2, agent_id), updated_at = ?3",
                params![session_id, agent_id, now],
            )
            .map(|_| ())
        })
    }

    /// Rounds since the current turn began; `None` for a session never counted.
    pub fn rounds_since_turn_start(&self, session_id: &str) -> Result<Option<u64>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT tool_rounds - turn_start_round FROM session_progress WHERE session_id = ?1",
                params![session_id],
                |r| r.get::<_, i64>(0).map(|n| n.max(0) as u64),
            )
            .optional()
        })
    }

    pub fn rounds_since_progress_report(
        &self,
        session_id: &str,
    ) -> Result<Option<(u64, u64)>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT tool_rounds, tool_rounds - last_reported_round FROM session_progress WHERE session_id = ?1",
                params![session_id],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?.max(0) as u64,
                        r.get::<_, i64>(1)?.max(0) as u64,
                    ))
                },
            )
            .optional()
        })
    }

    pub fn mark_session_progress_reported(
        &self,
        session_id: &str,
        now: &str,
    ) -> Result<(), StoreError> {
        let now = normalize_ts(now)?;
        self.with_connection(|conn| mark_session_progress_reported_tx(conn, session_id, &now))
    }
}

impl Store {
    /// The agent's live work sessions, one row each, with their tasks.
    pub fn pause_candidates(&self, agent_id: &str) -> Result<Vec<PauseCandidate>, StoreError> {
        type Row = (String, Option<String>, Option<String>, i64, String, String);
        let rows: Vec<Row> = self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT sid, task_id, task_status, priority, progress, session_status FROM (
                     SELECT COALESCE(NULLIF(ta.work_session_id, ''), t.session_id) AS sid, t.id AS task_id,
                            t.status AS task_status, t.priority AS priority,
                            COALESCE(t.last_progress_at, t.updated_at) AS progress,
                            COALESCE(s.status, '') AS session_status
                     FROM task_agents ta JOIN tasks t ON t.id = ta.task_id
                     LEFT JOIN sessions s ON s.id = COALESCE(NULLIF(ta.work_session_id, ''), t.session_id)
                     WHERE ta.agent_id = ?1 AND ta.removed_at IS NULL AND t.status IN ('in_progress', 'in_review')
                     UNION ALL
                     SELECT s.id, NULL, NULL, 0, s.updated_at, s.status FROM sessions s
                     WHERE s.agent_id = ?1 AND s.status IN ('running', 'waiting_for_input') AND s.managed_by = 'agent'
                       AND s.kind NOT IN ('inbox', 'lead')
                 ) WHERE sid IS NOT NULL AND sid != '' AND sid NOT LIKE 'inbox-%' AND sid != 'lead'",
            )?;
            stmt.query_map(params![agent_id], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let mut out: Vec<PauseCandidate> = Vec::new();
        for (sid, task_id, task_status, priority, progress, session_status) in rows {
            let index = match out.iter().position(|c| c.session_id == sid) {
                Some(i) => i,
                None => {
                    out.push(PauseCandidate {
                        session_id: sid,
                        task_ids: Vec::new(),
                        priority: i64::MIN,
                        last_progress_at: String::new(),
                        in_review: false,
                        waiting_for_input: false,
                    });
                    out.len() - 1
                }
            };
            let c = &mut out[index];
            if let Some(task) = task_id
                && !c.task_ids.contains(&task)
            {
                c.task_ids.push(task);
            }
            c.priority = c.priority.max(priority);
            if progress > c.last_progress_at {
                c.last_progress_at = progress;
            }
            c.in_review |= task_status.as_deref() == Some("in_review");
            c.waiting_for_input |= session_status == "waiting_for_input";
        }
        Ok(out)
    }

    /// A desk's provider changed: the cap returns to auto for the new window,
    /// and work over it is parked (tasks to blocked) behind a `slots_paused` event.
    pub fn apply_desk_provider_change(
        &self,
        agent_id: &str,
        from_profile: &str,
        to_profile: &str,
        window: u64,
        desk_only: bool,
        now: &str,
    ) -> Result<ProviderChangeOutcome, StoreError> {
        let now = normalize_ts(now)?;
        let cap = auto_parallel_cap(window);
        let parallelism = self.set_desk_parallelism(
            agent_id,
            cap,
            "auto",
            Some(to_profile).filter(|p| !p.is_empty()),
            Some(window),
            &now,
        )?;
        let active = self.count_active_slots(agent_id)?;
        let paused = if active > cap {
            select_sessions_to_pause(&self.pause_candidates(agent_id)?, active, cap)
        } else {
            Vec::new()
        };
        if paused.is_empty() {
            return Ok(ProviderChangeOutcome {
                parallelism,
                active,
                paused,
                event: None,
            });
        }
        let task_ids: Vec<String> = paused.iter().flat_map(|c| c.task_ids.clone()).collect();
        let session_ids: Vec<String> = paused.iter().map(|c| c.session_id.clone()).collect();
        for task in &task_ids {
            use super::tasks::{BlockedReason, TaskMove, TaskStatus};
            let mv = TaskMove::new(&[TaskStatus::InProgress], TaskStatus::Blocked, "system")
                .because(BlockedReason::Paused);
            self.transition_task(task, &now, mv, |_| {})?;
        }
        let reasoning = format!(
            "provider_change: {from_profile} -> {to_profile}, desk cap now {cap}; this session was paused to fit it"
        );
        for session in &session_ids {
            let event = crate::harness::HarnessEvent::SystemDecision {
                step: "slot_paused".into(),
                reasoning: reasoning.clone(),
            };
            let _ = self.append_conversation_events(session, &[event], &now);
        }
        let list = |ids: &[String]| {
            if ids.is_empty() {
                "none".to_string()
            } else {
                ids.join(",")
            }
        };
        let event = self.enqueue_desk_event(
            &NewDeskEvent {
                agent_id: agent_id.to_string(),
                kind: "slots_paused".into(),
                source_ref: Some(format!("provider_change:{now}")),
                priority: SLOTS_PAUSED_PRIORITY,
                summary: format!(
                    "provider {from_profile} -> {to_profile}: cap now {cap} ({active} active), paused tasks {} (sessions {}). Ack and requeue each with event.create once a slot frees.",
                    list(&task_ids),
                    list(&session_ids)
                ),
                payload: Some(json!({
                    "reason": "provider_change",
                    "from": from_profile,
                    "to": to_profile,
                    "cap": cap,
                    "active": active,
                    "desk_only": desk_only,
                    "task_ids": task_ids,
                    "session_ids": session_ids,
                })),
                wake: true,
                ..Default::default()
            },
            &now,
        )?;
        Ok(ProviderChangeOutcome {
            parallelism,
            active,
            paused,
            event: Some(event),
        })
    }

    /// Non-lane sessions a stopping daemon interrupted: either their final event
    /// is a recent `daemon_restart`, or their row was active within the cutoff
    /// window. Interrupted means mid-turn, waiting on an approval (the request
    /// died with the process) or with a lane running. A question is saved and
    /// needs nothing, unless its session also has a lane to bring back.
    pub fn restart_interrupted_resumable(
        &self,
        cutoff_iso: &str,
        cutoff_unix: i64,
    ) -> Result<Vec<String>, StoreError> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT s.id
                 FROM sessions s
                 LEFT JOIN session_events e ON e.session_id = s.id
                  AND e.ordinal = (SELECT MAX(ordinal) FROM session_events WHERE session_id = s.id)
                  LEFT JOIN (SELECT p.id, EXISTS (
                        SELECT 1 FROM json_each(p.state_json, '$.lanes') l
                        WHERE json_extract(l.value, '$.status') = 'running') AS has_lane
                      FROM sessions p WHERE json_valid(p.state_json)) k ON k.id = s.id
                 WHERE s.id NOT LIKE '%/lanes/%'
                   AND json_valid(s.state_json)
                   AND (k.has_lane
                        OR (json_extract(s.state_json, '$.pending_question') IS NULL
                            AND (s.status != 'waiting_for_input'
                                 OR json_extract(s.state_json, '$.why.kind') IN ('approval', 'vault'))))
                   AND (
                        (json_extract(e.payload_json, '$.kind') = 'system_decision'
                         AND json_extract(e.payload_json, '$.step') = 'daemon_restart'
                         AND e.created_at >= ?1)
                        OR ((s.status IN ('running', 'waiting_for_input') OR k.has_lane)
                            AND s.last_active >= ?2)
                   )
                 ORDER BY s.id",
            )?;
            stmt.query_map(params![cutoff_iso, cutoff_unix], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
    }

    /// Agent-managed work sessions whose last event is a `daemon_restart`
    /// notice and that still hold a task in progress.
    pub fn restart_interrupted_sessions(&self) -> Result<Vec<RestartInterrupted>, StoreError> {
        let stopped: Vec<(String, String, i64)> = self.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT s.id, s.agent_id, e.ordinal FROM sessions s
                 JOIN session_events e ON e.session_id = s.id
                  AND e.ordinal = (SELECT MAX(ordinal) FROM session_events WHERE session_id = s.id)
                 WHERE s.managed_by = 'agent' AND s.agent_id IS NOT NULL AND s.agent_id != ''
                   AND s.kind NOT IN ('inbox', 'lead') AND s.id NOT LIKE 'inbox-%' AND s.id != 'lead'
                   AND json_extract(e.payload_json, '$.kind') = 'system_decision'
                   AND json_extract(e.payload_json, '$.step') = 'daemon_restart'
                 ORDER BY s.id",
            )?;
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let mut out = Vec::new();
        for (session_id, agent_id, restart_ordinal) in stopped {
            let task_ids: Vec<String> = self.with_connection(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT DISTINCT t.id FROM tasks t
                     LEFT JOIN task_agents ta ON ta.task_id = t.id AND ta.removed_at IS NULL
                     WHERE t.status = 'in_progress' AND (t.session_id = ?1 OR ta.work_session_id = ?1)
                     ORDER BY t.id",
                )?;
                stmt.query_map(params![session_id], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })?;
            if !task_ids.is_empty() {
                out.push(RestartInterrupted {
                    session_id,
                    agent_id,
                    task_ids,
                    restart_ordinal,
                });
            }
        }
        Ok(out)
    }

    /// One `restart_interrupted` event per session and restart; `None` when
    /// this restart was already reported.
    pub fn enqueue_restart_interrupted(
        &self,
        hit: &RestartInterrupted,
        now: &str,
    ) -> Result<Option<DeskEvent>, StoreError> {
        let source = format!("restart:{}:{}", hit.session_id, hit.restart_ordinal);
        let seen = self.with_connection(|conn| {
            conn.query_row(
                "SELECT 1 FROM desk_inbox WHERE agent_id = ?1 AND source_ref = ?2 LIMIT 1",
                params![hit.agent_id, source],
                |_| Ok(()),
            )
            .optional()
        })?;
        if seen.is_some() {
            return Ok(None);
        }
        let tasks = hit.task_ids.join(",");
        self.enqueue_desk_event(
            &NewDeskEvent {
                agent_id: hit.agent_id.clone(),
                kind: "restart_interrupted".into(),
                source_ref: Some(source),
                priority: RESTART_INTERRUPTED_PRIORITY,
                summary: format!(
                    "session:{} was stopped by a Snippet restart mid-turn with tasks {tasks} in progress. Resume it (dm the session to continue) or re-dispatch the tasks.",
                    hit.session_id
                ),
                payload: Some(json!({
                    "session": hit.session_id,
                    "task_ids": hit.task_ids,
                    "restart_ordinal": hit.restart_ordinal,
                })),
                wake: true,
                ..Default::default()
            },
            now,
        )
        .map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T0: &str = "2026-11-26T10:00:00Z";

    fn at(minutes: i64) -> String {
        (chrono::DateTime::parse_from_rfc3339(T0).unwrap() + chrono::Duration::minutes(minutes))
            .with_timezone(&chrono::Utc)
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    }

    fn session(store: &Store, id: &str, agent: &str, status: &str, managed_by: &str) {
        store
            .with_connection(|conn| {
                conn.execute(
                    "INSERT INTO sessions (id, workspace_key, workspace, status, created_at, updated_at, agent_id, kind, managed_by)
                     VALUES (?1, 'wk', '/tmp/wk', ?3, ?4, ?4, ?2, 'conversation', ?5)",
                    params![id, agent, status, T0, managed_by],
                )
            })
            .unwrap();
    }

    fn agent(store: &Store, id: &str) {
        store
            .with_connection(|conn| {
                conn.execute(
                    "INSERT INTO agents (id, display_name, handle, kind, status, role, capabilities_json, created_at, updated_at)
                     VALUES (?1, ?1, ?1, 'agent', 'active', 'worker', '[]', ?2, ?2)",
                    params![id, T0],
                )
            })
            .unwrap();
    }

    fn task(
        store: &Store,
        id: &str,
        agent: &str,
        session: &str,
        status: &str,
        priority: i64,
        progress: &str,
    ) {
        store
            .with_connection(|conn| {
                conn.execute(
                    "INSERT INTO tasks (id, title, description, status, priority, created_by_kind, created_by_id,
                         created_at, updated_at, thread_id, session_id, last_progress_at)
                     VALUES (?1, ?1, '', ?2, ?3, 'agent', 'desk', ?4, ?4, ?5, ?6, ?7)",
                    params![id, status, priority, T0, format!("task:{id}"), session, progress],
                )?;
                conn.execute(
                    "INSERT INTO task_agents (task_id, agent_id, work_session_id, added_at) VALUES (?1, ?2, ?3, ?4)",
                    params![id, agent, session, T0],
                )
            })
            .unwrap();
    }

    fn task_status(store: &Store, id: &str) -> String {
        store
            .with_connection(|conn| {
                conn.query_row("SELECT status FROM tasks WHERE id = ?1", params![id], |r| {
                    r.get(0)
                })
            })
            .unwrap()
    }

    fn candidate(id: &str, priority: i64, progress: &str) -> PauseCandidate {
        PauseCandidate {
            session_id: id.into(),
            task_ids: vec![format!("t-{id}")],
            priority,
            last_progress_at: progress.into(),
            in_review: false,
            waiting_for_input: false,
        }
    }

    #[test]
    fn pause_selection_takes_the_excess_lowest_priority_and_stalest_first() {
        let review = PauseCandidate {
            in_review: true,
            ..candidate("review", -5, &at(0))
        };
        let waiting = PauseCandidate {
            waiting_for_input: true,
            ..candidate("waiting", -5, &at(0))
        };
        let all = vec![
            candidate("high", 5, &at(0)),
            candidate("low-fresh", 0, &at(9)),
            candidate("low-stale", 0, &at(1)),
            review,
            waiting,
            candidate("mid", 2, &at(0)),
        ];
        let ids = |picked: Vec<PauseCandidate>| -> Vec<String> {
            picked.into_iter().map(|c| c.session_id).collect()
        };
        assert_eq!(
            ids(select_sessions_to_pause(&all, 6, 3)),
            vec!["low-stale", "low-fresh", "mid"]
        );
        assert!(select_sessions_to_pause(&all, 3, 3).is_empty());
        assert!(select_sessions_to_pause(&all, 2, 3).is_empty());
        assert_eq!(
            ids(select_sessions_to_pause(&all, 6, 0)),
            vec!["low-stale", "low-fresh", "mid", "high"],
            "review and waiting work is never paused"
        );
    }

    fn crowded_desk(store: &Store) {
        agent(store, "a");
        for (sid, prio, minute) in [("s1", 3, 0), ("s2", 0, 5), ("s3", 0, 1), ("s4", 1, 0)] {
            session(store, sid, "a", "running", "agent");
            task(
                store,
                &format!("t{}", &sid[1..]),
                "a",
                sid,
                "in_progress",
                prio,
                &at(minute),
            );
        }
        session(store, "s5", "a", "waiting_for_input", "agent");
        task(store, "t5", "a", "s5", "in_progress", -9, &at(0));
        session(store, "s6", "a", "idle", "agent");
        task(store, "t6", "a", "s6", "in_review", -9, &at(0));
    }

    #[test]
    fn provider_change_resets_to_auto_and_pauses_the_excess() {
        let store = Store::open_in_memory().unwrap();
        crowded_desk(&store);
        store
            .set_desk_parallelism("a", 6, "manual", Some("big"), Some(1_000_000), T0)
            .unwrap();
        assert_eq!(store.count_active_slots("a").unwrap(), 5);

        let calm = store
            .apply_desk_provider_change("a", "big", "huge", 1_000_000, true, T0)
            .unwrap();
        assert_eq!(calm.parallelism.source, "auto");
        assert_eq!(calm.parallelism.max_parallel, 6);
        assert!(calm.paused.is_empty() && calm.event.is_none());
        assert!(store.list_open_desk_events("a", 10).unwrap().is_empty());

        let out = store
            .apply_desk_provider_change("a", "huge", "small", 64_000, true, &at(1))
            .unwrap();
        assert_eq!(
            (
                out.parallelism.max_parallel,
                out.parallelism.source.as_str(),
                out.parallelism.basis_profile.as_deref(),
                out.parallelism.basis_window
            ),
            (2, "auto", Some("small"), Some(64_000))
        );
        assert_eq!(out.active, 5);
        let paused: Vec<&str> = out.paused.iter().map(|c| c.session_id.as_str()).collect();
        assert_eq!(paused, vec!["s3", "s2", "s4"]);
        for (t, want) in [
            ("t1", "in_progress"),
            ("t2", "blocked"),
            ("t3", "blocked"),
            ("t4", "blocked"),
            ("t5", "in_progress"),
            ("t6", "in_review"),
        ] {
            assert_eq!(task_status(&store, t), want, "{t}");
        }
        let event = out.event.unwrap();
        assert_eq!(
            (event.kind.as_str(), event.priority, event.wake),
            ("slots_paused", 60, true)
        );
        assert_eq!(event.payload["task_ids"], json!(["t3", "t2", "t4"]));
        assert_eq!(event.payload["cap"], json!(2));
        assert!(event.summary.contains("huge -> small"), "{}", event.summary);
        let stored = store.get_desk_parallelism("a", 64_000).unwrap();
        assert_eq!(stored.source, "auto");
        let notes = store.load_conversation_events("s2").unwrap();
        assert!(matches!(
            notes.last(),
            Some(crate::harness::HarnessEvent::SystemDecision { step, .. }) if step == "slot_paused"
        ));
    }

    fn restart_note(store: &Store, session: &str, now: &str) {
        let event = crate::harness::HarnessEvent::SystemDecision {
            step: "daemon_restart".into(),
            reasoning: "restarted".into(),
        };
        store
            .append_conversation_events(session, &[event], now)
            .unwrap();
    }

    #[test]
    fn restart_continuation_reports_interrupted_agent_work_once_per_restart() {
        let store = Store::open_in_memory().unwrap();
        agent(&store, "a");
        session(&store, "r1", "a", "idle", "agent");
        task(&store, "t1", "a", "r1", "in_progress", 0, T0);
        session(&store, "r2", "a", "idle", "human");
        task(&store, "t2", "a", "r2", "in_progress", 0, T0);
        session(&store, "r3", "a", "idle", "agent");
        task(&store, "t3", "a", "r3", "done", 0, T0);
        session(&store, "r4", "a", "idle", "agent");
        task(&store, "t4", "a", "r4", "in_progress", 0, T0);
        for s in ["r1", "r2", "r3", "r4"] {
            restart_note(&store, s, T0);
        }
        store
            .append_conversation_events(
                "r4",
                &[crate::harness::HarnessEvent::SystemDecision {
                    step: "other".into(),
                    reasoning: "moved on".into(),
                }],
                &at(1),
            )
            .unwrap();

        let hits = store.restart_interrupted_sessions().unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(
            (hits[0].session_id.as_str(), hits[0].agent_id.as_str()),
            ("r1", "a")
        );
        assert_eq!(hits[0].task_ids, vec!["t1".to_string()]);

        let first = store
            .enqueue_restart_interrupted(&hits[0], &at(2))
            .unwrap()
            .unwrap();
        assert_eq!(
            (first.kind.as_str(), first.wake),
            ("restart_interrupted", true)
        );
        assert!(
            store
                .enqueue_restart_interrupted(&hits[0], &at(3))
                .unwrap()
                .is_none()
        );
        store
            .ack_desk_events("a", std::slice::from_ref(&first.id), &at(4))
            .unwrap();
        assert!(
            store
                .enqueue_restart_interrupted(&hits[0], &at(5))
                .unwrap()
                .is_none(),
            "acked stays deduped"
        );

        restart_note(&store, "r1", &at(6));
        let again = store.restart_interrupted_sessions().unwrap();
        assert!(
            store
                .enqueue_restart_interrupted(&again[0], &at(7))
                .unwrap()
                .is_some(),
            "a new restart reports again"
        );
    }

    #[test]
    fn a_restart_resumes_turns_lost_approvals_and_lane_parents() {
        let store = Store::open_in_memory().unwrap();
        agent(&store, "a");
        let question = json!({"questions": []});
        let lanes = json!([{"id": "l", "status": "running"}]);
        for (id, status, scalar) in [
            ("lead", "running", json!({})),
            ("turn", "running", json!({})),
            ("idle", "idle", json!({})),
            (
                "approval",
                "waiting_for_input",
                json!({"why": {"kind": "approval"}}),
            ),
            (
                "vault",
                "waiting_for_input",
                json!({"why": {"kind": "vault"}}),
            ),
            (
                "question",
                "waiting_for_input",
                json!({"why": {"kind": "question"}, "pending_question": question}),
            ),
            ("lanes", "idle", json!({"lanes": lanes})),
            (
                "asked",
                "waiting_for_input",
                json!({"pending_question": question, "lanes": lanes}),
            ),
            (
                "ended",
                "idle",
                json!({"lanes": [{"id": "l", "status": "completed"}]}),
            ),
            ("old", "running", json!({})),
            ("corrupt", "running", json!({})),
        ] {
            session(&store, id, "a", status, "human");
            let active = if id == "old" { 10 } else { 100 };
            store
                .with_connection(|conn| {
                    conn.execute(
                        "UPDATE sessions SET state_json=?2, last_active=?3 WHERE id=?1",
                        params![id, scalar.to_string(), active],
                    )
                })
                .unwrap();
        }
        store
            .with_connection(|conn| {
                conn.execute(
                    "UPDATE sessions SET state_json='{bad' WHERE id='corrupt'",
                    [],
                )
            })
            .unwrap();
        let resumed = store.restart_interrupted_resumable(T0, 50).unwrap();
        let expected = ["approval", "asked", "lanes", "lead", "turn", "vault"];
        assert_eq!(resumed, expected);

        restart_note(&store, "old", &at(1));
        restart_note(&store, "question", &at(1));
        let resumed = store.restart_interrupted_resumable(T0, 200).unwrap();
        assert_eq!(resumed, ["old"]);
    }

    #[test]
    fn auto_cap_scales_with_the_window() {
        assert_eq!(auto_parallel_cap(1_000_000), 6);
        assert_eq!(auto_parallel_cap(200_000), 6);
        assert_eq!(auto_parallel_cap(128_000), 4);
        assert_eq!(auto_parallel_cap(64_000), 2);
        assert_eq!(auto_parallel_cap(0), 2);
    }

    #[test]
    fn parallelism_defaults_to_auto_and_holds_a_manual_cap() {
        let store = Store::open_in_memory().unwrap();
        let auto = store.get_desk_parallelism("a", 128_000).unwrap();
        assert_eq!((auto.max_parallel, auto.source.as_str()), (4, "auto"));
        store
            .set_desk_parallelism("a", 3, "manual", None, None, T0)
            .unwrap();
        assert_eq!(
            store
                .get_desk_parallelism("a", 200_000)
                .unwrap()
                .max_parallel,
            3
        );
        store
            .set_desk_parallelism("a", 4, "auto", Some("opus"), Some(128_000), T0)
            .unwrap();
        let back = store.get_desk_parallelism("a", 200_000).unwrap();
        assert_eq!(
            (back.max_parallel, back.basis_profile.as_deref()),
            (6, Some("opus"))
        );
        assert!(
            store
                .set_desk_parallelism("a", 7, "manual", None, None, T0)
                .is_err()
        );
        assert!(
            store
                .set_desk_parallelism("a", 0, "manual", None, None, T0)
                .is_err()
        );
    }

    #[test]
    fn tool_rounds_count_since_the_report_and_the_turn() {
        let store = Store::open_in_memory().unwrap();
        assert_eq!(store.rounds_since_turn_start("s").unwrap(), None);
        store.mark_session_turn_start("s", Some("a"), T0).unwrap();
        let mut nudges = Vec::new();
        for _ in 0..85 {
            let (rounds, since) = store.record_session_tool_round("s", Some("a"), T0).unwrap();
            if since > 0 && since % PROGRESS_EVERY_ROUNDS == 0 {
                nudges.push(rounds);
            }
        }
        assert_eq!(nudges, vec![40, 80]);
        assert_eq!(store.rounds_since_turn_start("s").unwrap(), Some(85));

        store.mark_session_progress_reported("s", &at(1)).unwrap();
        let (_, since) = store.record_session_tool_round("s", None, &at(2)).unwrap();
        assert_eq!(since, 1, "a report restarts the count");

        store.mark_session_turn_start("s", None, &at(4)).unwrap();
        assert_eq!(store.rounds_since_turn_start("s").unwrap(), Some(0));
    }
}
