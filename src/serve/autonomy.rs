use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::time::Duration;

use serde_json::Value;

use super::Shared;
use crate::coordination::TaskStatus;
use crate::harness::{HarnessStatus, LoopInput};
use crate::lead::SESSION_ID;
use crate::mission_autonomy;

const TICK: Duration = Duration::from_secs(1);
const ROUND_EVERY: Duration = Duration::from_secs(5);
const STALL_SECS: i64 = 20 * 60;

fn spawn_quick_wake(daemon: Shared, w: crate::ambient::QuickWake) {
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(w.seconds)).await;
        if w.unless_user_speaks && crate::ambient::run_generation() != w.generation {
            eprintln!(
                "[ambient] quick wake ({}s) cancelled: user spoke first",
                w.seconds
            );
            return;
        }
        let mut retries = 0u8;
        while lead_busy() {
            if retries >= 6 {
                return;
            }
            retries += 1;
            tokio::time::sleep(Duration::from_secs(15)).await;
            if w.unless_user_speaks && crate::ambient::run_generation() != w.generation {
                return;
            }
        }
        let since = chrono::Utc::now().timestamp() - (w.seconds as i64 + 15);
        let recent: Vec<String> = daemon
            .store
            .with_connection(|c| {
                let mut stmt = c.prepare(
                    "SELECT COALESCE(verdict, 'unjudged'), COALESCE(intent, 'unjudged'), delivered, text
                     FROM ambient_events
                     WHERE status = 'done' AND text != '' AND created_at >= ?1
                     ORDER BY started_at ASC LIMIT 8",
                )?;
                let rows = stmt
                    .query_map([since], |r| {
                        let v: String = r.get(0)?;
                        let i: String = r.get(1)?;
                        let del: i64 = r.get(2)?;
                        let t: String = r.get(3)?;
                        Ok(format!(
                            "- [judged={v}/{i}, delivered={}] {}",
                            if del != 0 { "yes" } else { "no" },
                            super::ambient_watch::escape(&t.chars().take(180).collect::<String>())
                        ))
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(rows)
            })
            .unwrap_or_default();
        let mic = if recent.is_empty() {
            "No new speech was heard on the microphone during the wait.".to_string()
        } else {
            format!(
                "Recent microphone lines (including any filtered out by the classifier):\n{}",
                recent.join("\n")
            )
        };
        let envelope = format!(
            "<ambient_check_in waited_secs=\"{}\" note=\"{}\">{mic}</ambient_check_in>",
            w.seconds,
            super::ambient_watch::escape(&w.note)
        );
        let _ = deliver_to_lead(&daemon, envelope).await;
    });
}

pub(super) async fn deliver_answer(
    daemon: &Shared,
    queued: &mission_autonomy::QueuedAnswer,
) -> Result<(), String> {
    let input = LoopInput::Answer(queued.answer.clone()).with_source(queued.by.clone(), "agent");
    daemon.deliver(&queued.session_id, input).await.map(|_| ())
}

pub async fn autonomy_loop(daemon: Shared) {
    let mut last_round = std::time::Instant::now();
    loop {
        tokio::time::sleep(TICK).await;
        // Everything below takes work off a queue; leave it there through a restart seal.
        let Some(_pass) = daemon.queue_pass().await else {
            continue;
        };
        for w in crate::ambient::take_quick_wakes() {
            spawn_quick_wake(daemon.clone(), w);
        }
        for queued in mission_autonomy::take_answers() {
            if let Err(error) = deliver_answer(&daemon, &queued).await {
                eprintln!("[autonomy] answer for `{}`: {error}", queued.session_id);
                let still_asked = daemon
                    .store
                    .get_session_row(&queued.session_id)
                    .is_ok_and(|row| row.is_some_and(|row| row.status == "waiting_for_input"));
                if still_asked
                    && let Err(error) = mission_autonomy::queue_answer(
                        &queued.session_id,
                        &queued.answer,
                        &queued.by,
                    )
                {
                    eprintln!("[autonomy] could not requeue the answer: {error}");
                }
            }
        }
        if last_round.elapsed() < ROUND_EVERY {
            continue;
        }
        last_round = std::time::Instant::now();
        let state = mission_autonomy::load();
        if !state.settings.on {
            continue;
        }
        mission_autonomy::release_held_pings();
        if lead_busy() {
            continue;
        }
        let now = chrono::Utc::now().timestamp();
        // Only Lead-created (or human-created) tasks drive Lead's automated
        // wakes; desk-started tasks belong to their owning desk.
        let tasks: Vec<_> = daemon
            .store
            .list_tasks(None, None)
            .unwrap_or_default()
            .into_iter()
            .filter(|t| t.created_by_kind != "agent" || t.created_by_id == crate::lead::SESSION_ID)
            .collect();
        let digest = board_digest(&tasks);
        let due = mission_autonomy::take_due_followups(now);
        let decision = round_decision(RoundInputs {
            interval_due: mission_autonomy::next_round_at(&state).is_some_and(|at| now >= at),
            followups_due: !due.is_empty(),
            quiet: mission_autonomy::in_quiet_hours(&state.settings),
            board_changed: digest != state.last_digest,
            run_notes: !state.run_notes.is_empty(),
            first: state.last_round_at == 0,
        });
        match decision {
            Round::NotDue => continue,
            Round::Skip(reason) => {
                eprintln!("[autonomy] interval round skipped: {reason}");
                let _ = mission_autonomy::update(|s| s.last_round_at = now);
                continue;
            }
            Round::Fire => {}
        }
        let offers = pending_offers(&daemon, &tasks);
        let waiting = waiting_on(&daemon, &tasks);
        let envelope = round_envelope(&tasks, &state, &due, &offers, &waiting, now);
        let summary = round_summary(&tasks, &state, &due);
        let notes = mission_autonomy::update(|s| {
            s.last_round_at = now;
            s.last_digest = digest;
            s.last_round_summary = Some(summary);
            if !mission_autonomy::in_quiet_hours(&s.settings) {
                s.day_opened = mission_autonomy::user_now(&s.settings)
                    .format("%Y-%m-%d")
                    .to_string();
            }
            std::mem::take(&mut s.run_notes)
        })
        .unwrap_or_default();
        eprintln!("[autonomy] round fired");
        if deliver_to_lead(&daemon, envelope).await.is_err() {
            let _ = mission_autonomy::update(|s| {
                s.followups.extend(due);
                s.run_notes.splice(0..0, notes);
            });
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Round {
    Fire,
    NotDue,
    Skip(&'static str),
}

#[derive(Debug, Clone, Copy, Default)]
struct RoundInputs {
    interval_due: bool,
    followups_due: bool,
    quiet: bool,
    board_changed: bool,
    run_notes: bool,
    first: bool,
}

// Outside quiet hours the interval is honoured as set; task reports mark the
// board seen, so gating on a board change there left a still board with no wakes.
fn round_decision(i: RoundInputs) -> Round {
    if i.followups_due {
        return Round::Fire;
    }
    if !i.interval_due {
        return Round::NotDue;
    }
    let _ = i.quiet;
    if i.first || i.board_changed || i.run_notes {
        Round::Fire
    } else {
        Round::Skip("nothing changed")
    }
}

static MC_INPUTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static HEARD_AT: std::sync::Mutex<Option<std::time::Instant>> = std::sync::Mutex::new(None);

static LAST_RESUME: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(u64::MAX);

pub(super) fn lead_inputs() -> u64 {
    MC_INPUTS.load(std::sync::atomic::Ordering::SeqCst)
}

pub(super) fn note_input() {
    MC_INPUTS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
}

pub(super) fn note_heard() {
    *HEARD_AT.lock().unwrap() = Some(std::time::Instant::now());
    crate::ambient::note_hearing();
}

pub(super) fn heard_quiet() -> bool {
    HEARD_AT
        .lock()
        .unwrap()
        .is_none_or(|t| t.elapsed() >= std::time::Duration::from_millis(2500))
}

pub(super) fn last_resume_matches_inputs() -> bool {
    LAST_RESUME.load(std::sync::atomic::Ordering::SeqCst) == lead_inputs()
}

pub(super) fn mark_resume_delivered() {
    LAST_RESUME.store(lead_inputs(), std::sync::atomic::Ordering::SeqCst);
}

/// From the speech interrupt hook: resumes only while the cut reply is still unconsumed.
pub(super) fn resume_after_barge_in(daemon: Shared) {
    super::attention::arm_resume(&daemon, crate::ambient::run_generation(), true);
}

/// Failures are logged here; the result is for callers that record the delivery.
pub(super) async fn deliver_to_lead(daemon: &Shared, text: String) -> Result<(), ()> {
    note_input();
    super::attention::delivered(crate::ambient::run_generation());
    super::lead::wake_lead(daemon, text)
        .await
        .map_err(|error| eprintln!("[autonomy] message did not reach Lead: {error}"))
}

pub(super) async fn interrupt_lead(daemon: &Shared) -> bool {
    if !lead_busy() {
        return false;
    }
    daemon
        .deliver(SESSION_ID, LoopInput::Interrupt)
        .await
        .is_ok()
}

pub(super) fn lead_busy() -> bool {
    crate::session::read_session_meta(&crate::lead::session_state_path()).is_some_and(|s| {
        matches!(
            s.status,
            HarnessStatus::Running | HarnessStatus::WaitingForInput
        )
    })
}

fn board_digest(tasks: &[crate::coordination::Task]) -> String {
    let mut hasher = DefaultHasher::new();
    let mut rows: Vec<(&str, String, &str)> = tasks
        .iter()
        .map(|t| (t.id.as_str(), t.status.to_string(), t.updated_at.as_str()))
        .collect();
    rows.sort();
    rows.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

pub fn mark_board_seen(tasks: &[crate::coordination::Task]) {
    let digest = board_digest(tasks);
    let _ = mission_autonomy::update(|s| s.last_digest = digest);
}

fn secs_since(rfc3339: &str, now: i64) -> i64 {
    chrono::DateTime::parse_from_rfc3339(rfc3339)
        .map(|t| now - t.timestamp())
        .unwrap_or(0)
}

fn ago(secs: i64) -> String {
    match secs.max(0) {
        s if s < 3600 => format!("{}m ago", s / 60),
        s if s < 86400 => format!("{}h ago", s / 3600),
        s => format!("{}d ago", s / 86400),
    }
}

fn session_status(id: &str) -> Option<crate::harness::HarnessState> {
    if id.trim().is_empty() {
        return None;
    }
    crate::session::state_path_for_id(id).and_then(|p| crate::session::read_session_meta(&p))
}

pub(super) fn question_text(question: &Value) -> String {
    let mut lines = Vec::new();
    if let Some(context) = question
        .get("context")
        .and_then(Value::as_str)
        .filter(|c| !c.trim().is_empty())
    {
        lines.push(context.trim().to_string());
    }
    for q in question
        .get("questions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let text = q.get("text").and_then(Value::as_str).unwrap_or("").trim();
        let choices: Vec<&str> = q
            .pointer("/answer_kind/choices")
            .and_then(Value::as_array)
            .map(|c| {
                c.iter()
                    .filter_map(|c| c.get("label").and_then(Value::as_str))
                    .collect()
            })
            .unwrap_or_default();
        if choices.is_empty() {
            lines.push(format!("- {text}"));
        } else {
            lines.push(format!("- {text} (choices: {})", choices.join(" / ")));
        }
    }
    lines.join("\n")
}

fn pending_offers(
    daemon: &Shared,
    tasks: &[crate::coordination::Task],
) -> std::collections::HashMap<String, String> {
    tasks
        .iter()
        .filter(|t| t.status == TaskStatus::Todo)
        .filter_map(|t| {
            let roster = daemon.store.list_task_agents(&t.id).ok()?;
            let current: Vec<_> = roster.iter().filter(|m| m.removed_at.is_none()).collect();
            if current.iter().any(|m| m.status == "active") {
                return None;
            }
            current
                .iter()
                .find(|m| m.status == "offered")
                .map(|m| (t.id.clone(), m.agent_id.clone()))
        })
        .collect()
}

fn one_line(text: &str, max: usize) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.chars().count() > max {
        format!("{}…", flat.chars().take(max).collect::<String>())
    } else {
        flat
    }
}

/// Only Lead-owned active task sessions that are waiting for input.
/// Human-managed direct sessions and desk-owned sessions are never surfaced to Lead.
fn lead_waiting_sessions(tasks: &[crate::coordination::Task], now: i64) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    let mut waiting = Vec::new();
    for task in tasks {
        if task.status.is_terminal() || task.session_id.is_empty() {
            continue;
        }
        if !seen.insert(task.session_id.as_str()) {
            continue;
        }
        let Some(state) = session_status(&task.session_id) else {
            continue;
        };
        if state.status != HarnessStatus::WaitingForInput {
            continue;
        }
        let question = state
            .pending_question
            .as_ref()
            .map(question_text)
            .unwrap_or_default();
        let idle = secs_since(&task.updated_at, now);
        waiting.push(format!(
            "- {} · {} · waiting {} · asked: {}",
            task.title,
            task.session_id,
            ago(idle),
            one_line(&question, 220)
        ));
    }
    waiting
}

/// Blocked tasks that are only waiting on unfinished blockers, with the
/// blockers' titles: planned work that starts by itself, not stuck work.
fn waiting_on(
    daemon: &Shared,
    tasks: &[crate::coordination::Task],
) -> std::collections::HashMap<String, Vec<String>> {
    tasks
        .iter()
        .filter(|t| t.status == TaskStatus::Blocked)
        .filter_map(|t| {
            let titles: Vec<String> = daemon
                .store
                .blockers_of(&t.id)
                .unwrap_or_default()
                .iter()
                .filter_map(|id| tasks.iter().find(|other| &other.id == id))
                .filter(|other| other.status != TaskStatus::Done)
                .map(|other| other.title.clone())
                .collect();
            (!titles.is_empty()).then(|| (t.id.clone(), titles))
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn round_envelope(
    tasks: &[crate::coordination::Task],
    state: &mission_autonomy::AutonomyState,
    due: &[mission_autonomy::Followup],
    offers: &std::collections::HashMap<String, String>,
    waiting: &std::collections::HashMap<String, Vec<String>>,
    now: i64,
) -> String {
    let since = state.last_round_at;
    let mut out = String::new();
    let quiet_hours = mission_autonomy::in_quiet_hours(&state.settings);
    if !quiet_hours
        && state.day_opened
            != mission_autonomy::user_now(&state.settings)
                .format("%Y-%m-%d")
                .to_string()
    {
        out.push_str("\n## Start of the user's day\nYour first wake today. Open their day in a few lines, by speech or ping as well as here: what finished, what's stuck on them, what's out there worth their attention (deadlines, scout and recurring findings, an opening), and the two or three things you'd do today with your pick.\n");
    }

    let changed: Vec<String> = tasks
        .iter()
        .filter(|t| since == 0 || secs_since(&t.updated_at, now) < now - since)
        .take(20)
        .map(|t| format!("- {} · {} · {}", t.status, t.title, t.id))
        .collect();
    out.push_str("\n## Changed since last wake\n");
    out.push_str(if changed.is_empty() { "nothing" } else { "" });
    out.push_str(&changed.join("\n"));

    if !state.run_notes.is_empty() {
        out.push_str("\n\n## Scheduled runs that completed since last wake\nTheir output is in their own sessions; mention one only if it needs the user.\n");
        out.push_str(&state.run_notes.join("\n"));
    }

    let open: Vec<String> = tasks
        .iter()
        .filter(|t| !t.status.is_terminal())
        .map(|t| {
            let idle = secs_since(&t.updated_at, now);
            let session = session_status(&t.session_id);
            let note = match session.as_ref().map(|s| s.status) {
                _ if waiting.contains_key(&t.id) => {
                    format!("waiting on {}; starts by itself", waiting[&t.id].join(", "))
                }
                _ if offers.contains_key(&t.id) => {
                    format!(
                        "offered to {}, not claimed yet ({})",
                        offers[&t.id],
                        ago(idle)
                    )
                }
                Some(HarnessStatus::Running) => "worker running".to_string(),
                Some(HarnessStatus::WaitingForInput) => "worker waiting for input".to_string(),
                _ if t.status == TaskStatus::InProgress && idle > STALL_SECS => {
                    format!(
                        "no worker activity, last update {}; may be stalled",
                        ago(idle)
                    )
                }
                _ => format!("updated {}", ago(idle)),
            };
            format!("- {} · {} · {} · {}", t.status, t.title, t.id, note)
        })
        .collect();
    out.push_str("\n\n## Open work\n");
    out.push_str(if open.is_empty() { "none" } else { "" });
    out.push_str(&open.join("\n"));

    if !due.is_empty() {
        out.push_str("\n\n## Wake-ups due now\n");
        for f in due {
            out.push_str(&format!("- {}\n", f.note));
        }
    }
    let upcoming: Vec<&mission_autonomy::Followup> = state
        .followups
        .iter()
        .filter(|f| !due.iter().any(|d| d.id == f.id))
        .collect();
    if !upcoming.is_empty() {
        out.push_str("\n\n## Wake-ups scheduled\n");
        for f in upcoming.into_iter().take(10) {
            out.push_str(&format!(
                "- in {} min: {}\n",
                ((f.due_at - now) / 60).max(0),
                f.note
            ));
        }
    }

    let finished: Vec<String> = tasks
        .iter()
        .filter(|t| t.status == TaskStatus::Done && secs_since(&t.updated_at, now) < 2 * 86400)
        .take(8)
        .map(|t| {
            format!(
                "- {} · {} · finished {}",
                t.title,
                t.id,
                ago(secs_since(&t.updated_at, now))
            )
        })
        .collect();
    if !finished.is_empty() {
        out.push_str("\n\n## Finished in the last two days (any next step or follow-up due?)\n");
        out.push_str(&finished.join("\n"));
    }

    let waiting = lead_waiting_sessions(tasks, now);
    if !waiting.is_empty() {
        out.push_str("\n\n## Lead task sessions waiting on input\n");
        out.push_str(&waiting.join("\n"));
    }

    let brief = mission_autonomy::read_brief();
    out.push_str("\n\n## Your brief\n");
    out.push_str(&crate::prompts::lead_brief_context(&brief, true));
    crate::envelope::Envelope::new("automated_wake")
        .attr(
            "time",
            mission_autonomy::user_now(&state.settings)
                .format("%a %d %b %H:%M (UTC%:z, the user's time)")
                .to_string(),
        )
        .attr(
            "last_wake",
            if since == 0 {
                "never (automated wakes were just switched on)".to_string()
            } else {
                ago(now - since)
            },
        )
        .attr(
            "quiet_hours",
            if quiet_hours {
                "yes; non-urgent pings are held until morning"
            } else {
                ""
            },
        )
        .child("body", out)
        .child(
            "instructions",
            "Lead wake. No reply is expected. Running and waiting tasks report on their own.",
        )
        .render()
}

fn round_summary(
    tasks: &[crate::coordination::Task],
    state: &mission_autonomy::AutonomyState,
    due: &[mission_autonomy::Followup],
) -> String {
    let open = tasks.iter().filter(|t| !t.status.is_terminal()).count();
    let mut parts = vec![format!(
        "{open} open task{}",
        if open == 1 { "" } else { "s" }
    )];
    if !due.is_empty() {
        parts.push(format!(
            "{} wake-up{} due",
            due.len(),
            if due.len() == 1 { "" } else { "s" }
        ));
    }
    if state.last_round_at == 0 {
        parts.insert(0, "automated wakes switched on".to_string());
    }
    parts.join(" · ")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn due() -> RoundInputs {
        RoundInputs {
            interval_due: true,
            ..RoundInputs::default()
        }
    }

    #[test]
    fn interval_rounds_skip_when_nothing_changed() {
        assert_eq!(round_decision(due()), Round::Skip("nothing changed"));
    }

    #[test]
    fn quiet_hours_need_a_change_or_completed_runs() {
        let quiet = RoundInputs {
            quiet: true,
            ..due()
        };
        assert_eq!(round_decision(quiet), Round::Skip("nothing changed"));
        assert_eq!(
            round_decision(RoundInputs {
                board_changed: true,
                ..quiet
            }),
            Round::Fire
        );
        assert_eq!(
            round_decision(RoundInputs {
                run_notes: true,
                ..quiet
            }),
            Round::Fire
        );
        assert_eq!(
            round_decision(RoundInputs {
                first: true,
                ..quiet
            }),
            Round::Fire
        );
    }

    #[test]
    fn followups_fire_any_time_and_nothing_fires_before_the_interval() {
        let quiet_followup = RoundInputs {
            quiet: true,
            followups_due: true,
            ..RoundInputs::default()
        };
        assert_eq!(round_decision(quiet_followup), Round::Fire);
        assert_eq!(
            round_decision(RoundInputs {
                board_changed: true,
                ..RoundInputs::default()
            }),
            Round::NotDue
        );
    }
}
