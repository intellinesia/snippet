use std::path::PathBuf;

use chrono::{Local, NaiveTime, Timelike};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::store::Store;

pub const MIN_ROUND_MINUTES: u32 = 10;
const MAX_REMEMBERED_QUESTIONS: usize = 200;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AutonomySettings {
    #[serde(default)]
    pub on: bool,
    #[serde(default = "default_round_minutes")]
    pub round_minutes: u32,
    #[serde(default)]
    pub quiet_start: Option<String>,
    #[serde(default)]
    pub quiet_end: Option<String>,
    #[serde(default)]
    pub utc_offset_minutes: Option<i32>,
    #[serde(default)]
    pub open_thread_posts: bool,
    #[serde(default)]
    pub open_thread_post_agents: Vec<String>,
}

fn default_round_minutes() -> u32 {
    30
}

impl Default for AutonomySettings {
    fn default() -> Self {
        Self {
            on: false,
            round_minutes: default_round_minutes(),
            quiet_start: Some("22:00".into()),
            quiet_end: Some("08:00".into()),
            utc_offset_minutes: None,
            open_thread_posts: false,
            open_thread_post_agents: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Followup {
    pub id: String,
    pub due_at: i64,
    pub note: String,
    #[serde(default)]
    pub next_wake: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HeldPing {
    pub title: String,
    pub message: String,
    pub kind: String,
    pub at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct AutonomyState {
    #[serde(default)]
    pub settings: AutonomySettings,
    #[serde(default)]
    pub last_round_at: i64,
    #[serde(default)]
    pub last_round_summary: Option<String>,
    #[serde(default)]
    pub last_digest: String,
    #[serde(default)]
    pub followups: Vec<Followup>,
    #[serde(default)]
    pub held_pings: Vec<HeldPing>,
    #[serde(default)]
    pub asked_questions: Vec<String>,
    #[serde(default)]
    pub pings_sent: u32,
    #[serde(default)]
    pub answers: Vec<QueuedAnswer>,
    #[serde(default)]
    pub run_notes: Vec<String>,
    #[serde(default)]
    pub user_call: Option<UserCall>,
    #[serde(default)]
    pub day_opened: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct UserCall {
    pub about: String,
    pub since: i64,
    pub until: i64,
}

fn default_answer_by() -> String {
    crate::lead::SESSION_ID.to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct QueuedAnswer {
    pub session_id: String,
    pub answer: String,
    #[serde(default = "default_answer_by")]
    pub by: String,
}

pub fn queue_answer(session_id: &str, answer: &str, by: &str) -> Result<(), String> {
    queue_answer_in(&store()?, session_id, answer, by)
}

pub fn queue_answer_in(
    store: &Store,
    session_id: &str,
    answer: &str,
    by: &str,
) -> Result<(), String> {
    update_in(store, |state| {
        state.answers.push(QueuedAnswer {
            session_id: session_id.to_string(),
            answer: answer.to_string(),
            by: by.to_string(),
        })
    })
}

pub fn take_answers() -> Vec<QueuedAnswer> {
    if load().answers.is_empty() {
        return Vec::new();
    }
    update(|state| std::mem::take(&mut state.answers)).unwrap_or_default()
}

fn store() -> Result<Store, String> {
    Store::open_cached(crate::store::default_db_path()).map_err(|e| e.to_string())
}

pub fn load_from(store: &Store) -> AutonomyState {
    store
        .load_autonomy_json()
        .ok()
        .flatten()
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default()
}

pub fn save_to(store: &Store, state: &AutonomyState) -> Result<(), String> {
    let raw = serde_json::to_string(state).map_err(|e| e.to_string())?;
    store.save_autonomy_json(&raw).map_err(|e| e.to_string())
}

pub fn update_in<T>(store: &Store, f: impl FnOnce(&mut AutonomyState) -> T) -> Result<T, String> {
    let mut state = load_from(store);
    let out = f(&mut state);
    save_to(store, &state)?;
    Ok(out)
}

pub fn quiet_and_call_in(store: &Store) -> (bool, bool) {
    quiet_and_call_at_in(store, chrono::Utc::now())
}

/// Quiet/on-call state as it would be at `at`; sweep code passes its own clock
/// so tests and recovery do not silently use a different instant.
pub fn quiet_and_call_at_in(store: &Store, at: chrono::DateTime<chrono::Utc>) -> (bool, bool) {
    let state = load_from(store);
    let now = at.timestamp();
    let on_call = state.user_call.as_ref().is_some_and(|c| c.until > now);
    (
        quiet_at(
            state.settings.quiet_start.as_deref(),
            state.settings.quiet_end.as_deref(),
            offset_or_local(state.settings.utc_offset_minutes),
            at,
        ),
        on_call,
    )
}

pub fn load() -> AutonomyState {
    store().ok().map(|s| load_from(&s)).unwrap_or_default()
}

pub fn save(state: &AutonomyState) -> Result<(), String> {
    let s = store()?;
    save_to(&s, state)
}

pub fn update<T>(f: impl FnOnce(&mut AutonomyState) -> T) -> Result<T, String> {
    let s = store()?;
    update_in(&s, f)
}

pub fn is_on() -> bool {
    load().settings.on
}

pub fn user_call() -> Option<UserCall> {
    let now = chrono::Utc::now().timestamp();
    load().user_call.filter(|c| c.until > now)
}

pub fn set_user_call(call: Option<UserCall>) -> Result<(), String> {
    update(|state| state.user_call = call)
}

fn user_state_line() -> String {
    let now = chrono::Utc::now().timestamp();
    if let Some(call) = user_call() {
        let about = if call.about.is_empty() {
            String::new()
        } else {
            format!(" ({})", call.about)
        };
        return format!(
            " THE USER IS ON A CALL{about}, {} minutes in, held for {} more unless they say it ended (then ambient.on_call ended). Their speech reaches you only when they use your wake word, speak is off, and pings wait unless urgent. Hold new work for a worker until they ask for it.",
            (now - call.since) / 60,
            (call.until - now) / 60
        );
    }
    match crate::ambient::seconds_since_user_turn().filter(|s| *s < 300) {
        Some(secs) => format!(
            " A voice conversation is open (they last spoke {secs} seconds ago): they may still be thinking aloud, so talk it through and send work to a worker once they've asked for it."
        ),
        None => String::new(),
    }
}

pub fn brief_path() -> PathBuf {
    crate::config::snippet_home().join("lead").join("brief.md")
}

pub fn read_brief() -> String {
    std::fs::read_to_string(brief_path()).unwrap_or_default()
}

pub fn write_brief(content: &str) -> Result<(), String> {
    let path = brief_path();
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    }
    std::fs::write(path, content).map_err(|e| e.to_string())
}

fn parse_clock(value: Option<&str>) -> Option<NaiveTime> {
    NaiveTime::parse_from_str(value?.trim(), "%H:%M").ok()
}

pub fn valid_clock(value: &str) -> bool {
    parse_clock(Some(value)).is_some()
}

pub fn offset_or_local(minutes: Option<i32>) -> chrono::FixedOffset {
    minutes
        .and_then(|m| chrono::FixedOffset::east_opt(m * 60))
        .unwrap_or_else(|| *Local::now().offset())
}

pub fn user_now(settings: &AutonomySettings) -> chrono::DateTime<chrono::FixedOffset> {
    chrono::Utc::now().with_timezone(&offset_or_local(settings.utc_offset_minutes))
}

/// The user's UTC offset as set in Lead's settings, if any.
pub fn user_offset_minutes() -> Option<i32> {
    load().settings.utc_offset_minutes
}

pub fn in_quiet_hours(settings: &AutonomySettings) -> bool {
    quiet_at(
        settings.quiet_start.as_deref(),
        settings.quiet_end.as_deref(),
        offset_or_local(settings.utc_offset_minutes),
        chrono::Utc::now(),
    )
}

pub fn quiet_at(
    start: Option<&str>,
    end: Option<&str>,
    offset: chrono::FixedOffset,
    at: chrono::DateTime<chrono::Utc>,
) -> bool {
    let (Some(start), Some(end)) = (parse_clock(start), parse_clock(end)) else {
        return false;
    };
    let now = at.with_timezone(&offset).time();
    let now = NaiveTime::from_hms_opt(now.hour(), now.minute(), 0).unwrap_or(now);
    if start == end {
        false
    } else if start < end {
        now >= start && now < end
    } else {
        now >= start || now < end
    }
}

/// When the quiet window holding `at` ends; None when `at` is not in one.
pub fn quiet_ends_after(
    start: Option<&str>,
    end: Option<&str>,
    offset: chrono::FixedOffset,
    at: chrono::DateTime<chrono::Utc>,
) -> Option<chrono::DateTime<chrono::Utc>> {
    if !quiet_at(start, end, offset, at) {
        return None;
    }
    let end = parse_clock(end)?;
    let local = at.with_timezone(&offset);
    let mut day = local.date_naive();
    loop {
        let candidate = day.and_time(end).and_local_timezone(offset).single()?;
        if candidate > local {
            return Some(candidate.with_timezone(&chrono::Utc));
        }
        day = day.succ_opt()?;
    }
}

fn emit(
    title: &str,
    message: &str,
    kind: &str,
    urgent: bool,
    agent: &str,
    source_key: Option<&str>,
) {
    let mut event = json!({
        "kind": "ping",
        "session": crate::lead::SESSION_ID,
        "agent": agent,
        "channel": "push",
        "title": title,
        "message": message,
        "ping_kind": kind,
        "urgent": urgent || kind == "urgent",
    });
    if let Some(key) = source_key {
        event["source_key"] = json!(key);
    }
    crate::session::emit_device_event(event);
}

/// `source_key` ties a ping to the message it announces, so unsending that
/// message can withdraw it.
pub fn hold_ping_in(
    store: &Store,
    agent: &str,
    title: &str,
    message: &str,
    kind: &str,
    source_key: Option<&str>,
) -> Result<(), String> {
    let now = chrono::Utc::now().timestamp();
    update_in(store, |state| {
        if source_key.is_some_and(|key| {
            state
                .held_pings
                .iter()
                .any(|ping| ping.source_key.as_deref() == Some(key))
        }) {
            return;
        }
        state.held_pings.push(HeldPing {
            title: title.to_string(),
            message: message.to_string(),
            kind: kind.to_string(),
            at: now,
            agent: Some(agent.to_string()),
            source_key: source_key.map(str::to_string),
        });
    })
}

pub fn drop_held_pings_in(store: &Store, source_key: &str) {
    let _ = update_in(store, |state| {
        state
            .held_pings
            .retain(|p| p.source_key.as_deref() != Some(source_key));
    });
}

pub fn send_ping_in(
    store: &Store,
    agent: &str,
    title: &str,
    message: &str,
    kind: &str,
    urgent: bool,
    source_key: Option<&str>,
) -> Result<(), String> {
    update_in(store, |state| {
        state.pings_sent += 1;
    })?;
    emit(title, message, kind, urgent, agent, source_key);
    Ok(())
}

pub fn ping(title: &str, message: &str, kind: &str) -> Result<&'static str, String> {
    let s = store()?;
    let now = chrono::Utc::now().timestamp();
    let agent = crate::lead::SESSION_ID;
    update_in(&s, |state| {
        let call = state.user_call.as_ref().is_some_and(|c| c.until > now);
        if kind != "urgent" && (call || in_quiet_hours(&state.settings)) {
            state.held_pings.push(HeldPing {
                title: title.to_string(),
                message: message.to_string(),
                kind: kind.to_string(),
                at: now,
                agent: Some(agent.to_string()),
                source_key: None,
            });
            "held"
        } else {
            state.pings_sent += 1;
            emit(title, message, kind, kind == "urgent", agent, None);
            "sent"
        }
    })
}

pub fn release_held_pings() {
    let state = load();
    let call = state
        .user_call
        .as_ref()
        .is_some_and(|c| c.until > chrono::Utc::now().timestamp());
    if state.held_pings.is_empty() || call || in_quiet_hours(&state.settings) {
        return;
    }
    let held = update(|state| std::mem::take(&mut state.held_pings)).unwrap_or_default();
    match held.len() {
        0 => {}
        1 => {
            let agent = held[0].agent.as_deref().unwrap_or(crate::lead::SESSION_ID);
            emit(
                &held[0].title,
                &held[0].message,
                &held[0].kind,
                held[0].kind == "urgent",
                agent,
                held[0].source_key.as_deref(),
            );
        }
        n => {
            let lines: Vec<String> = held.iter().map(|p| format!("• {}", p.title)).collect();
            emit(
                &format!("{n} updates from overnight"),
                &lines.join("\n"),
                "update",
                false,
                crate::lead::SESSION_ID,
                None,
            );
        }
    }
}

pub fn schedule_followup(due_at: i64, note: &str, next_wake: bool) -> Result<Followup, String> {
    let followup = Followup {
        id: uuid::Uuid::new_v4().simple().to_string()[..8].to_string(),
        due_at,
        note: note.to_string(),
        next_wake,
    };
    let saved = followup.clone();
    update(move |state| {
        if next_wake {
            state.followups.retain(|f| !f.next_wake);
        }
        state.followups.push(followup);
        state.followups.sort_by_key(|f| f.due_at);
    })?;
    Ok(saved)
}

pub fn take_due_followups(now: i64) -> Vec<Followup> {
    let state = load();
    if !state.followups.iter().any(|f| f.due_at <= now) {
        return Vec::new();
    }
    update(|state| {
        let (due, later): (Vec<Followup>, Vec<Followup>) = std::mem::take(&mut state.followups)
            .into_iter()
            .partition(|f| f.due_at <= now);
        state.followups = later;
        due
    })
    .unwrap_or_default()
}

pub fn remember_question(key: &str) -> bool {
    update(|state| {
        if state.asked_questions.iter().any(|k| k == key) {
            return false;
        }
        state.asked_questions.push(key.to_string());
        if state.asked_questions.len() > MAX_REMEMBERED_QUESTIONS {
            let excess = state.asked_questions.len() - MAX_REMEMBERED_QUESTIONS;
            state.asked_questions.drain(..excess);
        }
        true
    })
    .unwrap_or(false)
}

pub fn clock_line() -> String {
    let now = user_now(&load().settings);
    format!(
        "For the user it's {}:xx on {} (UTC{}).",
        now.format("%H"),
        now.format("%a %d %b"),
        now.format("%:z")
    )
}

fn next_wake_status(state: &AutonomyState) -> String {
    let now = chrono::Utc::now().timestamp();
    match state
        .followups
        .iter()
        .filter(|f| f.next_wake)
        .min_by_key(|f| f.due_at)
    {
        Some(f) => {
            let at = chrono::DateTime::from_timestamp(f.due_at.max(now), 0)
                .map(|t| {
                    t.with_timezone(user_now(&state.settings).offset())
                        .format("%a %H:%M")
                        .to_string()
                })
                .unwrap_or_default();
            format!(
                " Your next wake-up is set for {at} (the user's time): {}.",
                f.note
            )
        }
        None => {
            " No wake-up of your own is set; reports, questions and board changes still wake you."
                .to_string()
        }
    }
}

pub fn mode_line() -> String {
    format!(
        "{}{}{} {COORDINATE}",
        mode_status(),
        user_state_line(),
        crate::ambient::prompt_line()
    )
}

pub fn base_mode_line() -> String {
    format!("{}{} {COORDINATE}", mode_status(), user_state_line())
}

const COORDINATE: &str = "You coordinate through sessions, tasks and agents; your bash is only for small read-only lookups (decoding a file, a quick df or git status), never for project work.";

fn mode_status() -> String {
    let state = load();
    let settings = &state.settings;
    if !settings.on {
        return "Automated wakes are off. The user is driving: answer them in your replies, use ask_user for a question, and act on what they ask and on the reports that arrive.".to_string();
    }
    let quiet = match (&settings.quiet_start, &settings.quiet_end) {
        (Some(start), Some(end)) => format!(
            ", quiet hours {start}–{end} in the user's time (UTC{}){}",
            user_now(settings).format("%:z"),
            if in_quiet_hours(settings) {
                ", in effect"
            } else {
                ""
            }
        ),
        _ => String::new(),
    };
    format!(
        "Automated wakes are on: you're woken every {} minutes{quiet} (in quiet hours only when something changed).{} The user may be away and doesn't watch this chat: reach them with message.push to keep working while they think, or ask_user when nothing worthwhile can move without their answer (it blocks you and your wakes until they reply). When they message you directly they are here, so answer in your reply as usual.",
        settings.round_minutes,
        next_wake_status(&state)
    )
}

pub fn next_round_at(state: &AutonomyState) -> Option<i64> {
    state.settings.on.then(|| {
        state.last_round_at + i64::from(state.settings.round_minutes.max(MIN_ROUND_MINUTES)) * 60
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn utc(h: u32, m: u32) -> chrono::DateTime<chrono::Utc> {
        chrono::Utc.with_ymd_and_hms(2026, 10, 31, h, m, 0).unwrap()
    }

    fn ist() -> chrono::FixedOffset {
        chrono::FixedOffset::east_opt(330 * 60).unwrap()
    }

    #[test]
    fn open_thread_attention_posts_default_off_with_no_allowlist() {
        let settings = AutonomySettings::default();
        assert!(!settings.open_thread_posts);
        assert!(settings.open_thread_post_agents.is_empty());
        let decoded: AutonomySettings = serde_json::from_str("{}").unwrap();
        assert!(!decoded.open_thread_posts);
        assert!(decoded.open_thread_post_agents.is_empty());
    }

    #[test]
    fn quiet_hours_are_read_in_the_users_offset() {
        let (s, e) = (Some("22:00"), Some("08:00"));
        assert!(quiet_at(s, e, ist(), utc(16, 30)), "22:00 IST");
        assert!(!quiet_at(s, e, ist(), utc(16, 29)), "21:59 IST");
        assert!(quiet_at(s, e, ist(), utc(2, 29)), "07:59 IST");
        assert!(!quiet_at(s, e, ist(), utc(2, 30)), "08:00 IST");
        assert!(!quiet_at(
            s,
            e,
            chrono::FixedOffset::east_opt(0).unwrap(),
            utc(16, 30)
        ));
        assert!(!quiet_at(Some("09:00"), Some("09:00"), ist(), utc(3, 30)));
        assert!(!quiet_at(None, e, ist(), utc(20, 0)));
    }

    #[test]
    fn quiet_window_end_rolls_to_the_next_morning() {
        let (s, e) = (Some("22:00"), Some("08:00"));
        let next_morning = chrono::Utc.with_ymd_and_hms(2026, 11, 1, 2, 30, 0).unwrap();
        assert_eq!(
            quiet_ends_after(s, e, ist(), utc(17, 0)),
            Some(next_morning)
        );
        assert_eq!(
            quiet_ends_after(s, e, ist(), utc(20, 0)),
            Some(next_morning)
        );
        assert_eq!(quiet_ends_after(s, e, ist(), utc(13, 0)), None);
        let same_day = chrono::Utc.with_ymd_and_hms(2026, 10, 31, 9, 0, 0).unwrap();
        assert_eq!(
            quiet_ends_after(Some("13:00"), Some("14:30"), ist(), utc(8, 0)),
            Some(same_day)
        );
    }
}
