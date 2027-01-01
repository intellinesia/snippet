use rusqlite::{OptionalExtension, params};

use crate::store::{Store, StoreError};

pub const DAILY_SECS: i64 = 24 * 3600;
pub const MIN_REVIEW_GAP_SECS: i64 = 2 * 3600;
pub const WARM_CACHE_SECS: i64 = 10 * 60;
pub const REVIEW_SCORE_THRESHOLD: i64 = 6;
pub const REVIEW_DAY_CAP: i64 = 6;
pub const IDENTITY_BUDGET_BYTES: usize = 6 * 1024;
const MAX_REVIEW_ENVELOPE_BYTES: usize = 3 * 1024;
const MAX_SIGNAL_CHARS: usize = 180;
const MAX_SIGNAL_ROWS: i64 = 100;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReflectionMark {
    pub last_board_id: i64,
    pub last_at: i64,
    pub identity_commit: Option<String>,
    pub reviews_today: i64,
    pub day: String,
    pub last_plan_board_id: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoardLine {
    pub id: i64,
    pub kind: String,
    pub summary: String,
    pub session_id: Option<String>,
    pub correlation_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReviewSignal {
    pub key: String,
    pub weight: i64,
    pub text: String,
}

impl ReviewSignal {
    fn new(key: impl Into<String>, weight: i64, text: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            weight,
            text: text.into(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReviewInput {
    pub board_lines: Vec<BoardLine>,
    pub misses: Vec<ReviewSignal>,
    pub overdue: Vec<ReviewSignal>,
    pub jobs: Vec<BoardLine>,
    pub last_plan: Option<BoardLine>,
}

impl ReviewInput {
    pub fn score(&self) -> i64 {
        self.misses.iter().map(|s| s.weight).sum::<i64>()
            + self.overdue.iter().map(|s| s.weight).sum::<i64>()
            + self.jobs.len() as i64
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReviewDecision {
    Fire { daily_floor: bool },
    Defer,
}

pub fn ensure_schema(connection: &rusqlite::Connection) -> Result<(), rusqlite::Error> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS agent_reflections (
             agent_id TEXT PRIMARY KEY NOT NULL,
             last_board_id INTEGER NOT NULL DEFAULT 0,
             last_at INTEGER NOT NULL DEFAULT 0,
             identity_commit TEXT,
             reviews_today INTEGER NOT NULL DEFAULT 0,
             day TEXT NOT NULL DEFAULT '',
             last_plan_board_id INTEGER,
             active_review INTEGER,
             review_human_day TEXT,
             review_peer INTEGER NOT NULL DEFAULT 0,
             review_files INTEGER NOT NULL DEFAULT 0,
             review_chases INTEGER NOT NULL DEFAULT 0
         );
         CREATE TRIGGER IF NOT EXISTS review_finished AFTER UPDATE OF status ON sessions
         WHEN NEW.id LIKE 'inbox-%' AND NEW.status IN ('idle','failed','cancelled') AND OLD.status='running'
         BEGIN UPDATE agent_reflections SET active_review=NULL WHERE agent_id=substr(NEW.id,7) AND active_review IS NOT NULL; END;
         CREATE TRIGGER IF NOT EXISTS review_stall AFTER UPDATE OF stalled_spell ON tasks
         WHEN NEW.stalled_spell IS NOT NULL AND NEW.stalled_spell IS NOT OLD.stalled_spell
         BEGIN UPDATE tasks SET stall_entered_at=NEW.updated_at WHERE id=NEW.id; END;",
    )
}

fn rfc3339_secs(epoch: i64) -> String {
    chrono::DateTime::from_timestamp(epoch, 0)
        .unwrap_or_default()
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn parse_epoch(text: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|at| at.timestamp())
}

fn flat(text: &str, max: usize) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    match flat.char_indices().nth(max) {
        Some((cut, _)) => format!("{}…", &flat[..cut]),
        None => flat,
    }
}

fn dedupe(signals: Vec<ReviewSignal>) -> Vec<ReviewSignal> {
    let mut seen = std::collections::HashSet::new();
    signals
        .into_iter()
        .filter(|signal| seen.insert(signal.key.clone()))
        .collect()
}

fn signal_text(text: impl AsRef<str>) -> String {
    flat(text.as_ref(), MAX_SIGNAL_CHARS)
}

fn task_link(title: &str, id: &str) -> String {
    format!("[{}](task:{id})", flat(title, 80))
}

fn session_link(session: &str) -> String {
    format!("[session](session:{session})")
}

fn thread_link(label: &str, thread: &str) -> String {
    format!("[{label}](thread:{thread})")
}

impl Store {
    pub fn reflection_mark(&self, agent_id: &str) -> Result<Option<ReflectionMark>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT last_board_id, last_at, identity_commit, reviews_today, day, last_plan_board_id
                 FROM agent_reflections WHERE agent_id = ?1",
                params![agent_id],
                |row| {
                    Ok(ReflectionMark {
                        last_board_id: row.get(0)?,
                        last_at: row.get(1)?,
                        identity_commit: row.get(2)?,
                        reviews_today: row.get(3)?,
                        day: row.get(4)?,
                        last_plan_board_id: row.get(5)?,
                    })
                },
            )
            .optional()
        })
    }

    pub fn set_reflection_mark(
        &self,
        agent_id: &str,
        mark: &ReflectionMark,
    ) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            conn.execute(
                "INSERT INTO agent_reflections
                    (agent_id, last_board_id, last_at, identity_commit, reviews_today, day, last_plan_board_id)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(agent_id) DO UPDATE SET
                    last_board_id = excluded.last_board_id,
                    last_at = excluded.last_at,
                    identity_commit = excluded.identity_commit,
                    review_peer = CASE WHEN last_at=excluded.last_at THEN review_peer ELSE 0 END,
                    review_files = CASE WHEN last_at=excluded.last_at THEN review_files ELSE 0 END,
                    review_chases = CASE WHEN last_at=excluded.last_at THEN review_chases ELSE 0 END,
                    reviews_today = excluded.reviews_today,
                    day = excluded.day,
                    last_plan_board_id = excluded.last_plan_board_id",
                params![
                    agent_id,
                    mark.last_board_id,
                    mark.last_at,
                    mark.identity_commit,
                    mark.reviews_today,
                    mark.day,
                    mark.last_plan_board_id
                ],
            )?;
            Ok(())
        })
    }

    pub fn board_since(&self, agent_id: &str, after_id: i64) -> Result<Vec<BoardLine>, StoreError> {
        self.with_connection(|conn| {
            conn.prepare(
                "SELECT id, kind, summary, session_id, correlation_id
                 FROM agent_board WHERE agent_id = ?1 AND id > ?2 ORDER BY id",
            )?
            .query_map(params![agent_id, after_id], board_line)?
            .collect::<Result<_, _>>()
        })
    }

    fn board_line(&self, agent_id: &str, id: i64) -> Result<Option<BoardLine>, StoreError> {
        self.with_connection(|conn| {
            conn.query_row(
                "SELECT id, kind, summary, session_id, correlation_id
                 FROM agent_board WHERE agent_id = ?1 AND id = ?2",
                params![agent_id, id],
                board_line,
            )
            .optional()
        })
    }

    pub fn review_input(
        &self,
        agent_id: &str,
        mark: &ReflectionMark,
        now: i64,
    ) -> Result<ReviewInput, StoreError> {
        let board_lines = self.board_since(agent_id, mark.last_board_id)?;
        let jobs = board_lines
            .iter()
            .filter(|line| is_job_end(line))
            .cloned()
            .collect();
        let mut misses = self.review_task_misses(agent_id, mark.last_at, now)?;
        misses.extend(self.review_takeover_misses(agent_id, mark.last_at, now)?);
        misses.extend(self.review_fallback_misses(agent_id, mark.last_at, now)?);
        misses.extend(self.review_stall_misses(agent_id, mark.last_at, now)?);
        misses.extend(self.review_nagged_dm_misses(agent_id, mark.last_at, now)?);
        let mut overdue = self.review_overdue_threads(agent_id, mark.last_at, now)?;
        overdue.extend(self.review_overdue_wakes(agent_id, mark.last_at, now)?);
        let last_plan = match mark.last_plan_board_id {
            Some(id) => self.board_line(agent_id, id)?,
            None => None,
        };
        Ok(ReviewInput {
            board_lines,
            misses: dedupe(misses),
            overdue: dedupe(overdue),
            jobs,
            last_plan,
        })
    }

    fn review_task_misses(
        &self,
        agent_id: &str,
        since: i64,
        now: i64,
    ) -> Result<Vec<ReviewSignal>, StoreError> {
        self.with_connection(|conn| {
            conn.prepare(
                "SELECT t.id, t.title, tt.to_status, tt.actor, tt.at
                 FROM task_transitions tt JOIN tasks t ON t.id = tt.task_id
                 WHERE CAST(strftime('%s', tt.at) AS INTEGER) > ?1
                   AND CAST(strftime('%s', tt.at) AS INTEGER) <= ?2
                   AND ((t.created_by_kind = 'agent' AND t.created_by_id = ?3)
                     OR EXISTS(SELECT 1 FROM task_agents ta
                                WHERE ta.task_id = t.id AND ta.agent_id = ?3))
                   AND (tt.to_status IN ('failed', 'cancelled')
                     OR tt.actor = 'reopen'
                     OR (tt.from_status = 'done' AND tt.to_status NOT IN ('done', 'failed', 'cancelled')))
                 ORDER BY tt.at, t.id LIMIT ?4",
            )?
            .query_map(params![since, now, agent_id, MAX_SIGNAL_ROWS], |row| {
                let id: String = row.get(0)?;
                let title: String = row.get(1)?;
                let to: String = row.get(2)?;
                let actor: String = row.get(3)?;
                let at: String = row.get(4)?;
                let reopened =
                    actor == "reopen" || !matches!(to.as_str(), "failed" | "cancelled");
                let verb = if reopened {
                    "was reopened"
                } else {
                    match to.as_str() {
                        "failed" => "failed",
                        _ => "was cancelled",
                    }
                };
                Ok(ReviewSignal::new(
                    format!("task-transition:{id}:{to}:{at}"),
                    5,
                    signal_text(format!("{} {verb} ({at})", task_link(&title, &id))),
                ))
            })?
            .collect::<Result<_, _>>()
        })
    }

    fn review_takeover_misses(
        &self,
        agent_id: &str,
        since: i64,
        now: i64,
    ) -> Result<Vec<ReviewSignal>, StoreError> {
        self.with_connection(|conn| {
            let mut seated = conn.prepare(
                "SELECT COALESCE(json_extract(e.payload_json, '$.task_id'), ''),
                        COALESCE(json_extract(e.payload_json, '$.session'), ''),
                        COALESCE(t.title, ''), e.created_at
                 FROM board_events e LEFT JOIN tasks t
                   ON t.id = json_extract(e.payload_json, '$.task_id')
                 WHERE e.event_type = 'task.seat_parked'
                   AND json_extract(e.payload_json, '$.agent_id') = ?1
                   AND CAST(strftime('%s', e.created_at) AS INTEGER) > ?2
                   AND CAST(strftime('%s', e.created_at) AS INTEGER) <= ?3
                 ORDER BY e.created_at LIMIT ?4",
            )?;
            let mut seated_rows = seated
                .query_map(params![agent_id, since, now, MAX_SIGNAL_ROWS], |row| {
                    let task_id: String = row.get(0)?;
                    let session: String = row.get(1)?;
                    let title: String = row.get(2)?;
                    let at: String = row.get(3)?;
                    let task = if task_id.is_empty() {
                        "its task".to_string()
                    } else {
                        task_link(if title.is_empty() { &task_id } else { &title }, &task_id)
                    };
                    let text = if session.is_empty() {
                        format!("user took over the session; your seat on {task} was parked")
                    } else {
                        format!(
                            "user took over {}; your seat on {task} was parked",
                            session_link(&session)
                        )
                    };
                    Ok(ReviewSignal::new(
                        format!("takeover:{session}"),
                        5,
                        signal_text(format!("{text} ({at})")),
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;

            let mut desk = conn.prepare(
                "SELECT summary, COALESCE(json_extract(payload_json, '$.session'), ''), created_at
                 FROM desk_inbox
                 WHERE agent_id = ?1
                   AND json_extract(payload_json, '$.event') = 'user_takeover'
                   AND CAST(strftime('%s', created_at) AS INTEGER) > ?2
                   AND CAST(strftime('%s', created_at) AS INTEGER) <= ?3
                 ORDER BY created_at LIMIT ?4",
            )?;
            let desk_rows = desk
                .query_map(params![agent_id, since, now, MAX_SIGNAL_ROWS], |row| {
                    let summary: String = row.get(0)?;
                    let session: String = row.get(1)?;
                    let text = if session.is_empty() {
                        format!("user takeover: {summary}")
                    } else {
                        format!("user takeover on {}: {summary}", session_link(&session))
                    };
                    Ok(ReviewSignal::new(
                        format!("takeover:{session}"),
                        5,
                        signal_text(text),
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            seated_rows.extend(desk_rows);
            Ok(seated_rows)
        })
    }

    fn review_fallback_misses(
        &self,
        agent_id: &str,
        since: i64,
        now: i64,
    ) -> Result<Vec<ReviewSignal>, StoreError> {
        self.with_connection(|conn| {
            conn.prepare(
                "SELECT COALESCE(source_ref, id), kind, summary,
                        COALESCE(json_extract(payload_json, '$.session'), ''), resolved_at
                 FROM desk_inbox
                 WHERE agent_id = ?1 AND resolution = 'fallback' AND resolved_at IS NOT NULL
                   AND CAST(strftime('%s', resolved_at) AS INTEGER) > ?2
                   AND CAST(strftime('%s', resolved_at) AS INTEGER) <= ?3
                 ORDER BY resolved_at LIMIT ?4",
            )?
            .query_map(params![agent_id, since, now, MAX_SIGNAL_ROWS], |row| {
                let key: String = row.get(0)?;
                let kind: String = row.get(1)?;
                let summary: String = row.get(2)?;
                let session: String = row.get(3)?;
                let at: String = row.get(4)?;
                let where_ = if session.is_empty() {
                    String::new()
                } else {
                    format!(" on {}", session_link(&session))
                };
                Ok(ReviewSignal::new(
                    format!("fallback:{key}"),
                    3,
                    signal_text(format!(
                        "{kind} desk fallback fired{where_}: {summary} ({at})"
                    )),
                ))
            })?
            .collect::<Result<_, _>>()
        })
    }

    fn review_stall_misses(
        &self,
        agent_id: &str,
        since: i64,
        now: i64,
    ) -> Result<Vec<ReviewSignal>, StoreError> {
        self.with_connection(|conn| {
            conn.prepare(
                "SELECT id, title, COALESCE(stalled_spell, ''), updated_at
                 FROM tasks t
                 WHERE stalled_spell IS NOT NULL
                   AND CAST(strftime('%s', stall_entered_at) AS INTEGER) > ?1
                   AND CAST(strftime('%s', stall_entered_at) AS INTEGER) <= ?2
                   AND ((created_by_kind = 'agent' AND created_by_id = ?3)
                     OR EXISTS(SELECT 1 FROM task_agents ta
                                WHERE ta.task_id = t.id AND ta.agent_id = ?3))
                 ORDER BY updated_at LIMIT ?4",
            )?
            .query_map(params![since, now, agent_id, MAX_SIGNAL_ROWS], |row| {
                let id: String = row.get(0)?;
                let title: String = row.get(1)?;
                let stamp: String = row.get(2)?;
                Ok(ReviewSignal::new(
                    format!("stall:{id}:{stamp}"),
                    3,
                    signal_text(format!(
                        "{} entered a stall spell (no progress since {stamp})",
                        task_link(&title, &id)
                    )),
                ))
            })?
            .collect::<Result<_, _>>()
        })
    }

    fn review_nagged_dm_misses(
        &self,
        agent_id: &str,
        since: i64,
        now: i64,
    ) -> Result<Vec<ReviewSignal>, StoreError> {
        self.with_connection(|conn| {
            conn.prepare(
                "SELECT d.event_id, d.nagged_at, e.actor_kind, e.actor_id, e.thread_id,
                        COALESCE(json_extract(e.payload_json, '$.body'), '')
                 FROM message_deliveries d JOIN board_events e ON e.event_id = d.event_id
                 WHERE d.recipient_kind = 'agent' AND d.recipient_id = ?1
                   AND d.nag_count > 0 AND d.nagged_at IS NOT NULL
                   AND CAST(strftime('%s', d.nagged_at) AS INTEGER) > ?2
                   AND CAST(strftime('%s', d.nagged_at) AS INTEGER) <= ?3
                 ORDER BY d.nagged_at LIMIT ?4",
            )?
            .query_map(params![agent_id, since, now, MAX_SIGNAL_ROWS], |row| {
                let event: String = row.get(0)?;
                let actor_kind: String = row.get(2)?;
                let actor_id: String = row.get(3)?;
                let thread: String = row.get(4)?;
                let body: String = row.get(5)?;
                let from = format!("{actor_kind}:{actor_id}");
                let label = format!("DM from {from}");
                let linked = if thread.is_empty() {
                    label
                } else {
                    thread_link(&label, &thread)
                };
                let detail = if body.is_empty() {
                    String::new()
                } else {
                    format!(": {}", flat(&body, 80))
                };
                Ok(ReviewSignal::new(
                    format!("nagged-dm:{event}"),
                    3,
                    signal_text(format!("{linked} you owe was nagged{detail}")),
                ))
            })?
            .collect::<Result<_, _>>()
        })
    }

    fn review_overdue_threads(
        &self,
        agent_id: &str,
        since: i64,
        now: i64,
    ) -> Result<Vec<ReviewSignal>, StoreError> {
        self.with_connection(|conn| {
            conn.prepare(
                "SELECT id, title, COALESCE(thread_id, ''), next_check_at
                 FROM open_threads
                 WHERE owner = ?1 AND kind = 'thread' AND state = 'open'
                   AND CAST(strftime('%s', next_check_at) AS INTEGER) > ?2
                   AND CAST(strftime('%s', next_check_at) AS INTEGER) <= ?3
                 ORDER BY next_check_at LIMIT ?4",
            )?
            .query_map(params![agent_id, since, now, MAX_SIGNAL_ROWS], |row| {
                let id: String = row.get(0)?;
                let title: String = row.get(1)?;
                let thread: String = row.get(2)?;
                let at: String = row.get(3)?;
                let item = if thread.is_empty() {
                    format!("loose thread \"{}\"", flat(&title, 80))
                } else {
                    format!("loose thread {}", thread_link(&flat(&title, 80), &thread))
                };
                Ok(ReviewSignal::new(
                    format!("open-thread:{id}:{at}"),
                    2,
                    signal_text(format!("{item} check-in passed at {at}")),
                ))
            })?
            .collect::<Result<_, _>>()
        })
    }

    fn review_overdue_wakes(
        &self,
        agent_id: &str,
        since: i64,
        now: i64,
    ) -> Result<Vec<ReviewSignal>, StoreError> {
        let inbox = crate::session::inbox_session_id(agent_id);
        self.with_connection(|conn| {
            conn.prepare(
                "SELECT id, title, prompt, next_run_at
                 FROM wakes
                 WHERE kind = 'once' AND enabled = 1 AND last_run_at IS NULL
                   AND (owner = ?1 OR (owner IS NULL AND session_id = ?4))
                   AND next_run_at > ?2 AND next_run_at <= ?3
                 ORDER BY next_run_at LIMIT ?5",
            )?
            .query_map(
                params![agent_id, since, now, inbox, MAX_SIGNAL_ROWS],
                |row| {
                    let id: String = row.get(0)?;
                    let title: String = row.get(1)?;
                    let prompt: String = row.get(2)?;
                    let at: i64 = row.get(3)?;
                    let name = if title.trim().is_empty() {
                        prompt.lines().next().unwrap_or_default().to_string()
                    } else {
                        title
                    };
                    Ok(ReviewSignal::new(
                        format!("wake-once:{id}:{at}"),
                        2,
                        signal_text(format!(
                            "wake.once \"{}\" check-in passed at {}",
                            flat(&name, 80),
                            rfc3339_secs(at)
                        )),
                    ))
                },
            )?
            .collect::<Result<_, _>>()
        })
    }

    pub fn last_resolved_inbox_at(&self, agent_id: &str) -> Result<Option<i64>, StoreError> {
        self.with_connection(|conn| {
            let at: Option<String> = conn
                .query_row(
                    "SELECT resolved_at FROM desk_inbox
                     WHERE agent_id = ?1 AND resolved_at IS NOT NULL
                     ORDER BY resolved_at DESC LIMIT 1",
                    params![agent_id],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(at.as_deref().and_then(parse_epoch))
        })
    }
}

fn board_line(row: &rusqlite::Row<'_>) -> Result<BoardLine, rusqlite::Error> {
    Ok(BoardLine {
        id: row.get(0)?,
        kind: row.get(1)?,
        summary: row.get(2)?,
        session_id: row.get(3)?,
        correlation_id: row.get(4)?,
    })
}

pub fn is_job_end(line: &BoardLine) -> bool {
    line.kind == "reported"
        || (line.summary.starts_with("lane ")
            && [" completed:", " failed:"]
                .iter()
                .any(|w| line.summary.contains(w)))
}

pub fn day_key(now: i64) -> String {
    chrono::DateTime::from_timestamp(now, 0)
        .unwrap_or_default()
        .format("%Y-%m-%d")
        .to_string()
}

pub fn reviews_today_for(mark: &ReflectionMark, now: i64) -> i64 {
    if mark.day == day_key(now) {
        mark.reviews_today
    } else {
        0
    }
}

pub fn warm_cache(last_resolved_at: Option<i64>, now: i64) -> bool {
    last_resolved_at.is_some_and(|at| (0..=WARM_CACHE_SECS).contains(&(now - at)))
}

pub fn review_decision(
    score: i64,
    last_at: i64,
    now: i64,
    reviews_today: i64,
    warm: bool,
) -> ReviewDecision {
    if score <= 0 || reviews_today >= REVIEW_DAY_CAP {
        return ReviewDecision::Defer;
    }
    if now - last_at >= DAILY_SECS {
        return ReviewDecision::Fire { daily_floor: true };
    }
    if now - last_at >= MIN_REVIEW_GAP_SECS && score >= REVIEW_SCORE_THRESHOLD && warm {
        return ReviewDecision::Fire { daily_floor: false };
    }
    ReviewDecision::Defer
}

pub fn next_review_mark(mark: &ReflectionMark, lines: &[BoardLine], now: i64) -> ReflectionMark {
    let day = day_key(now);
    let reviews_today = if mark.day == day {
        mark.reviews_today
    } else {
        0
    } + 1;
    ReflectionMark {
        last_board_id: lines
            .last()
            .map(|line| line.id)
            .unwrap_or(mark.last_board_id),
        last_at: now,
        identity_commit: mark.identity_commit.clone(),
        reviews_today,
        day,
        last_plan_board_id: mark.last_plan_board_id,
    }
}

fn digest_line_limit(score: i64) -> usize {
    if score >= 24 {
        20
    } else if score >= 12 {
        14
    } else {
        8
    }
}

fn job_text(line: &BoardLine) -> String {
    // A report's last line names its task and status, which the clip must not cut.
    let report = line
        .correlation_id
        .as_deref()
        .and_then(|task| crate::coordination::board::split_report_footer(&line.summary, task));
    let summary = match report {
        Some((body, footer)) => format!("{} {}", flat(body, MAX_SIGNAL_CHARS), flat(footer, 120)),
        None => flat(&line.summary, MAX_SIGNAL_CHARS),
    };
    match line.session_id.as_deref().filter(|id| !id.is_empty()) {
        Some(session) => format!("[{}](session:{session}) #{}: {summary}", line.kind, line.id),
        None => format!("{} #{}: {summary}", line.kind, line.id),
    }
}

fn review_note(home: &std::path::Path) -> String {
    let home = home
        .to_str()
        .filter(|s| s.len() <= 120)
        .unwrap_or("your agent home");
    format!(
        "Review only. Compare the last plan with outcomes and identify missed moves. Read the board, sessions or tasks only as needed. Stop investigating once you have enough evidence. Commit lasting lessons to memory, skills or playbooks in {home}; edit identity only for a role change. Write 1-3 next moves via snippet tool progress.report summary='plan: ...'. Steer your managed sessions or ask peers via message.send (3 peer messages, never urgent). File up to 2 task.follow_up with a work session_id. Set up to 3 loose.track with deadline_at or wake.once combined. Only a question or blocker only the user can settle may go to human, once per day. Settle your own desk events when warranted and withdraw an ordinary DM question only with exact evidence. You may recover an idle or failed session you manage on its active task using task.session resume=true with profile and exactly one related delivered re event. Do not start new work. Stop after planning and steering."
    )
}

fn render_review(
    home: &std::path::Path,
    input: &ReviewInput,
    since: i64,
    review_id: i64,
    line_limit: usize,
) -> String {
    let score = input.score();
    enum Section {
        Miss,
        Overdue,
        Job,
    }
    let mut entries: Vec<(Section, String)> = Vec::new();
    entries.extend(
        input
            .misses
            .iter()
            .map(|signal| (Section::Miss, signal.text.clone())),
    );
    entries.extend(
        input
            .overdue
            .iter()
            .map(|signal| (Section::Overdue, signal.text.clone())),
    );
    entries.extend(input.jobs.iter().map(|line| (Section::Job, job_text(line))));
    entries.truncate(line_limit);

    let mut misses = String::new();
    let mut overdue = String::new();
    let mut jobs = String::new();
    for (section, text) in entries {
        let target = match section {
            Section::Miss => &mut misses,
            Section::Overdue => &mut overdue,
            Section::Job => &mut jobs,
        };
        target.push_str("  - ");
        target.push_str(&text);
        target.push('\n');
    }

    crate::envelope::Envelope::new("review")
        .attr("source", "self_review")
        .attr("review_id", review_id.to_string())
        .attr("score", score.to_string())
        .attr("since", rfc3339_secs(since))
        .attr("misses", input.misses.len().to_string())
        .attr("overdue", input.overdue.len().to_string())
        .attr("jobs", input.jobs.len().to_string())
        .child("misses", misses)
        .child("overdue", overdue)
        .child("jobs", jobs)
        .child_opt(
            "last_plan",
            input.last_plan.as_ref().map(|line| line.summary.as_str()),
        )
        .child("note", review_note(home))
        .render()
}

pub fn review_envelope(
    home: &std::path::Path,
    input: &ReviewInput,
    since: i64,
    review_id: i64,
) -> String {
    let max_lines = digest_line_limit(input.score());
    for lines in (0..=max_lines).rev() {
        let rendered = render_review(home, input, since, review_id, lines);
        if rendered.len() <= MAX_REVIEW_ENVELOPE_BYTES {
            return rendered;
        }
    }
    let mut bounded = input.clone();
    bounded.last_plan = None;
    render_review(
        std::path::Path::new("your agent home"),
        &bounded,
        since,
        review_id,
        0,
    )
}

pub fn identity_notice(agent_id: &str, commit: &str, subject: &str, size: usize) -> String {
    let over = if size > IDENTITY_BUDGET_BYTES {
        format!(
            " It is {:.1} KB, over the 6 KB budget.",
            size as f64 / 1024.0
        )
    } else {
        String::new()
    };
    format!(
        "I updated my identity ({commit}: {subject}).{over} `snippet agent revert {agent_id}` undoes it."
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::{BoardEntryKind, NewBoardEntry, Task};

    fn line(id: i64, kind: &str, summary: &str) -> BoardLine {
        BoardLine {
            id,
            kind: kind.into(),
            summary: summary.into(),
            session_id: None,
            correlation_id: None,
        }
    }

    fn mark(last_at: i64) -> ReflectionMark {
        ReflectionMark {
            last_board_id: 0,
            last_at,
            identity_commit: None,
            reviews_today: 0,
            day: String::new(),
            last_plan_board_id: None,
        }
    }

    fn ts(epoch: i64) -> String {
        rfc3339_secs(epoch)
    }

    #[test]
    fn reflection_schema_and_mark_roundtrip_carry_review_state() {
        let store = Store::open_in_memory().unwrap();
        let mut initial = mark(100);
        initial.reviews_today = 2;
        initial.day = day_key(100);
        initial.last_plan_board_id = Some(42);
        store.set_reflection_mark("a", &initial).unwrap();
        assert_eq!(store.reflection_mark("a").unwrap(), Some(initial));
        store
            .with_connection(|conn| {
                conn.prepare(
                    "SELECT reviews_today, day, last_plan_board_id FROM agent_reflections",
                )?
                .exists([])
            })
            .unwrap();
    }

    #[test]
    fn trigger_requires_score_gap_warmth_and_day_budget() {
        let last = 10_000;
        let warm = true;
        assert_eq!(
            review_decision(0, last, last + DAILY_SECS, 0, warm),
            ReviewDecision::Defer
        );
        assert_eq!(
            review_decision(6, last, last + MIN_REVIEW_GAP_SECS - 1, 0, warm),
            ReviewDecision::Defer
        );
        assert_eq!(
            review_decision(5, last, last + MIN_REVIEW_GAP_SECS, 0, warm),
            ReviewDecision::Defer
        );
        assert_eq!(
            review_decision(6, last, last + MIN_REVIEW_GAP_SECS, 0, false),
            ReviewDecision::Defer
        );
        assert_eq!(
            review_decision(6, last, last + MIN_REVIEW_GAP_SECS, 0, warm),
            ReviewDecision::Fire { daily_floor: false }
        );
        assert_eq!(
            review_decision(1, last, last + DAILY_SECS, 0, false),
            ReviewDecision::Fire { daily_floor: true }
        );
        assert_eq!(
            review_decision(12, last, last + DAILY_SECS, REVIEW_DAY_CAP, warm),
            ReviewDecision::Defer
        );
    }

    #[test]
    fn warm_cache_is_ten_minutes_after_a_resolved_desk_item() {
        assert!(warm_cache(Some(1_000), 1_000 + WARM_CACHE_SECS));
        assert!(!warm_cache(Some(1_000), 1_000 + WARM_CACHE_SECS + 1));
        assert!(!warm_cache(None, 1_000));
    }

    #[test]
    fn next_mark_counts_a_new_day_and_preserves_the_previous_plan() {
        let mut old = mark(100);
        old.reviews_today = 3;
        old.day = day_key(100);
        old.last_plan_board_id = Some(7);
        let same = next_review_mark(&old, &[line(9, "reported", "done")], 200);
        assert_eq!(same.last_board_id, 9);
        assert_eq!(same.reviews_today, 4);
        assert_eq!(same.last_plan_board_id, Some(7));
        let later = next_review_mark(&old, &[], 100 + DAILY_SECS);
        assert_eq!(later.reviews_today, 1);
        assert_eq!(later.last_board_id, old.last_board_id);
    }

    #[test]
    fn a_clipped_report_keeps_its_task_and_status() {
        let long = "x".repeat(400);
        for (body, ids) in [
            ("ok".to_string(), 1),
            ("x".repeat(164), 1),
            (long.clone(), 1),
            (format!("t-9 is fixed {long}"), 2),
        ] {
            let footer = crate::coordination::board::report_footer("t-9", "finished", "Fix\nit");
            let mut report = line(7, "reported", &format!("Done: {body}\n{footer}"));
            report.correlation_id = Some("t-9".into());
            let text = job_text(&report);
            assert!(text.ends_with(" Task: t-9 (finished): Fix it"), "{text}");
            assert_eq!(text.matches("t-9").count(), ids, "{text}");
        }
    }

    #[test]
    fn envelope_has_review_attribution_sections_plan_and_byte_cap() {
        let mut input = ReviewInput {
            misses: vec![ReviewSignal::new(
                "m1",
                5,
                "[Fix](task:t1) failed: ".to_string() + &"x".repeat(500),
            )],
            overdue: vec![ReviewSignal::new("o1", 2, "loose thread passed")],
            jobs: (1..30)
                .map(|id| line(id, "reported", &"job ".repeat(80)))
                .collect(),
            last_plan: Some(line(8, "plan", "plan: inspect the failed task")),
            ..Default::default()
        };
        input.board_lines = input.jobs.clone();
        let rendered = review_envelope(std::path::Path::new("/home/a"), &input, 100, 200);
        assert!(rendered.starts_with("<review "));
        assert!(rendered.contains("source=\"self_review\""));
        assert!(rendered.contains("review_id=\"200\""));
        assert!(rendered.contains("score=\"36\""));
        assert!(rendered.contains("<misses>"));
        assert!(rendered.contains("<overdue>"));
        assert!(rendered.contains("plan: inspect the failed task"));
        assert!(!rendered.contains(" reads."));
        assert_eq!(crate::envelope::attr(&rendered, "reads"), None);
        assert!(rendered.len() <= MAX_REVIEW_ENVELOPE_BYTES);
    }

    #[test]
    fn digest_line_limit_follows_the_score_bands() {
        assert_eq!(digest_line_limit(6), 8);
        assert_eq!(digest_line_limit(11), 8);
        assert_eq!(digest_line_limit(12), 14);
        assert_eq!(digest_line_limit(23), 14);
        assert_eq!(digest_line_limit(24), 20);
    }

    fn seed_thread(store: &Store, id: &str) {
        store
            .with_connection(|conn| {
                conn.execute(
                    "INSERT INTO board_threads (id, scope, subject_id, title, created_at)
                     VALUES (?1, 'direct', NULL, 'thread', '2026-01-01T00:00:00Z')",
                    params![id],
                )?;
                Ok(())
            })
            .unwrap();
    }

    fn seed_event(store: &Store, event: &str, thread: &str, kind: &str, payload: &str, at: i64) {
        seed_thread(store, thread);
        store
            .with_connection(|conn| {
                conn.execute(
                    "INSERT INTO board_events
                     (event_id, thread_id, partition_key, sequence, event_type, actor_kind, actor_id,
                      payload_version, payload_json, idempotency_key, created_at)
                     VALUES (?1, ?2, ?2, 1, ?3, 'agent', 'peer', 1, ?4, ?1, ?5)",
                    params![event, thread, kind, payload, ts(at)],
                )?;
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn review_input_scores_task_fallback_stall_overdue_wake_and_job_signals() {
        let store = Store::open_in_memory().unwrap();
        let since = 1_000;
        let now = 10_000;
        let task = Task::dispatched_to(
            "t1".into(),
            "sess-t1".into(),
            "Fix the flake".into(),
            "desc".into(),
            Vec::new(),
            crate::coordination::HandoffMode::Fresh,
            "agent",
            "a",
            ts(900),
        );
        store.create_task(&task).unwrap();
        store
            .with_connection(|conn| {
                conn.execute(
                    "INSERT INTO task_transitions (task_id, from_status, to_status, actor, at)
                     VALUES ('t1', 'in_progress', 'failed', 'complete', ?1)",
                    params![ts(2_000)],
                )?;
                conn.execute(
                    "UPDATE tasks SET stalled_spell = ?1, updated_at = ?2 WHERE id = 't1'",
                    params![ts(1_500), ts(2_500)],
                )?;
                conn.execute(
                    "INSERT INTO desk_inbox
                     (id, agent_id, kind, source_ref, priority, summary, payload_json, wake, created_at, updated_at, resolved_at, resolution)
                     VALUES ('d1', 'a', 'approval', 'ask:sess:1', 10, 'sess waits on approval', '{\"session\":\"sess-t1\"}', 0, ?1, ?1, ?2, 'fallback')",
                    params![ts(2_100), ts(3_000)],
                )?;
                conn.execute(
                    "INSERT INTO open_threads (id, owner, title, state, next_check_at, created_at)
                     VALUES ('ot1', 'a', 'Recheck the fix', 'open', ?1, ?2)",
                    params![ts(4_000), ts(900)],
                )?;
                conn.execute(
                    "INSERT INTO wakes
                     (id, kind, session_id, owner, title, prompt, next_run_at, created_at, updated_at)
                     VALUES ('w1', 'once', 'inbox-a', 'a', 'Check deploy', 'Check deploy', 5000, 900, 900)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        seed_event(
            &store,
            "ev-takeover",
            "thread-takeover",
            "task.seat_parked",
            r#"{"task_id":"t1","agent_id":"a","session":"sess-t1"}"#,
            3_500,
        );
        store
            .record_board_entry(
                "a",
                BoardEntryKind::Reported,
                &NewBoardEntry {
                    session_id: Some("sess-t1"),
                    workspace: None,
                    summary: "t1 — failed: red tests",
                    correlation_id: Some("t1"),
                    created_at: &ts(4_500),
                },
            )
            .unwrap();

        let input = store.review_input("a", &mark(since), now).unwrap();
        assert!(
            input
                .misses
                .iter()
                .any(|s| s.weight == 5 && s.text.contains("failed"))
        );
        assert!(
            input
                .misses
                .iter()
                .any(|s| s.weight == 5 && s.text.contains("user took over"))
        );
        assert!(
            input
                .misses
                .iter()
                .any(|s| s.weight == 3 && s.text.contains("fallback fired"))
        );
        assert!(
            input
                .misses
                .iter()
                .any(|s| s.weight == 3 && s.text.contains("stall spell"))
        );
        assert_eq!(input.overdue.len(), 2);
        assert_eq!(input.jobs.len(), 1);
        assert_eq!(input.score(), 5 + 5 + 3 + 3 + 2 + 2 + 1);
    }

    #[test]
    fn takeover_desk_event_does_not_double_count_a_parked_seat() {
        let store = Store::open_in_memory().unwrap();
        seed_event(
            &store,
            "ev-park",
            "thread-park",
            "task.seat_parked",
            r#"{"agent_id":"a","session":"sess-x"}"#,
            2_000,
        );
        store
            .with_connection(|conn| {
                conn.execute(
                    "INSERT INTO desk_inbox
                     (id, agent_id, kind, priority, summary, payload_json, wake, created_at, updated_at)
                     VALUES ('take1', 'a', 'session', 10, 'The user took over session sess-x', '{\"session\":\"sess-x\",\"event\":\"user_takeover\"}', 0, ?1, ?1)",
                    params![ts(2_000)],
                )?;
                Ok(())
            })
            .unwrap();
        let input = store.review_input("a", &mark(1_000), 3_000).unwrap();
        assert_eq!(input.misses.len(), 1);
        assert_eq!(input.score(), 5);
    }
}
