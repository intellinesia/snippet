//! Free-space watchdog for the filesystem holding the data dir. Idle build
//! targets are reclaimed first, so Lead hears only about space that stays low.

use super::Shared;
use crate::build_cache::{self, Mode, Outcome, Survey};
use crate::coordination::types::CoordinationEvent;
use crate::store::Store;
use chrono::{DateTime, Utc};
use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub(super) const THREAD: &str = "system:disk";
const HYSTERESIS_PCT: f64 = 2.0;
const RATE_WINDOW_SECS: i64 = 3600;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Level {
    Ok,
    Low,
    Critical,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Space {
    pub total: u64,
    pub avail: u64,
}

impl Space {
    fn free_pct(&self) -> f64 {
        if self.total == 0 {
            100.0
        } else {
            self.avail as f64 * 100.0 / self.total as f64
        }
    }
}

pub(super) fn statvfs(path: &Path) -> Option<Space> {
    let (total, avail) = crate::scratch::fs_space(path)?;
    Some(Space { total, avail })
}

pub(super) fn min_free_pct() -> f64 {
    std::env::var("SNIPPET_DISK_MIN_FREE_PCT")
        .ok()
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|p| *p > 0.0 && *p < 100.0)
        .unwrap_or(10.0)
}

// Worsening is immediate; easing needs a margin so a level does not flap at the edge.
fn next_level(prev: Level, free_pct: f64, low_pct: f64) -> Level {
    let critical_pct = critical_water(low_pct);
    let raw = if free_pct < critical_pct {
        Level::Critical
    } else if free_pct < low_pct {
        Level::Low
    } else {
        Level::Ok
    };
    if raw >= prev {
        return raw;
    }
    match prev {
        Level::Critical if free_pct < critical_pct + HYSTERESIS_PCT => Level::Critical,
        Level::Low | Level::Critical if free_pct < low_pct + HYSTERESIS_PCT => Level::Low.max(raw),
        _ => raw,
    }
}

fn gib(bytes: f64) -> String {
    format!("{:.1} GiB", bytes / (1u64 << 30) as f64)
}

#[derive(Default)]
pub(super) struct Watch {
    level: Option<Level>,
    samples: VecDeque<(DateTime<Utc>, u64)>,
}

impl Watch {
    fn growth(&self, now: DateTime<Utc>, avail: u64) -> Option<String> {
        let (at, before) = *self.samples.front()?;
        let secs = (now - at).num_seconds();
        if secs < 300 || before <= avail {
            return None;
        }
        let per_hour = (before - avail) as f64 * 3600.0 / secs as f64;
        let hours = avail as f64 / per_hour;
        Some(format!(
            "losing {}/h over the last {} min; full in about {:.1} h",
            gib(per_hour),
            secs / 60,
            hours
        ))
    }

    /// Records a board event when the level worsens; returns its text once per level per day.
    pub(super) fn observe(
        &mut self,
        store: &Store,
        home: &Path,
        space: Space,
        now: DateTime<Utc>,
        low_pct: f64,
        builds: &str,
    ) -> Option<String> {
        self.samples.push_back((now, space.avail));
        while self
            .samples
            .front()
            .is_some_and(|(t, _)| (now - *t).num_seconds() > RATE_WINDOW_SECS)
        {
            self.samples.pop_front();
        }
        let prev = self.level.unwrap_or(Level::Ok);
        let level = next_level(prev, space.free_pct(), low_pct);
        self.level = Some(level);
        if level <= prev || level == Level::Ok {
            return None;
        }
        let label = if level == Level::Critical {
            "critical"
        } else {
            "low"
        };
        let mut body = format!(
            "Disk {label}: {} free of {} ({:.1}%) on the filesystem holding {}.",
            gib(space.avail as f64),
            gib(space.total as f64),
            space.free_pct(),
            home.display()
        );
        if let Some(g) = self.growth(now, space.avail) {
            body.push_str(&format!(" {g}."));
        }
        body.push(' ');
        body.push_str(if builds.is_empty() {
            "Usual hogs: cargo target dirs in agent worktrees and stale worktrees."
        } else {
            builds
        });
        let key = format!("disk:{label}:{}", now.format("%Y-%m-%d"));
        let id = uuid::Uuid::new_v4().to_string();
        let payload = serde_json::json!({"body": body, "level": label, "avail": space.avail, "total": space.total});
        let saved = store
            .append_event(&event(&id, "system.disk_low", payload, key, now))
            .ok()?;
        (saved.event_id == id).then_some(body)
    }
}

fn event(
    id: &str,
    kind: &str,
    payload: serde_json::Value,
    key: String,
    now: DateTime<Utc>,
) -> CoordinationEvent {
    CoordinationEvent {
        event_id: id.into(),
        thread_id: THREAD.into(),
        partition_key: format!("thread:{THREAD}"),
        sequence: 0,
        event_type: kind.into(),
        actor_kind: "system".into(),
        actor_id: "disk".into(),
        payload_version: 1,
        payload,
        causation_id: None,
        correlation_id: None,
        idempotency_key: key,
        created_at: now.to_rfc3339(),
    }
}

const PASS_EVERY_MINUTES: u64 = 10;
// Sessions a restart interrupted are still being resumed in the first minutes.
const SETTLE_MINUTES: u64 = 2;
// A slow pass carries on by itself; the alert does not wait for it.
const PASS_WAIT: Duration = Duration::from_secs(60);

fn critical_water(alert_pct: f64) -> f64 {
    alert_pct / 2.0
}

fn low_water(alert_pct: f64) -> f64 {
    build_cache::LOW_FREE_PCT.max(alert_pct)
}

fn pass_due(minute: u64, free_pct: f64, low_pct: f64) -> bool {
    minute >= SETTLE_MINUTES && (free_pct < low_pct || minute % PASS_EVERY_MINUTES == 0)
}

// Long enough for the settle time and a few tries, short enough that a stuck
// pass cannot silence the alert.
const ALERT_HOLD: Duration = Duration::from_secs(300);

/// What a pass over the build targets came to.
#[derive(Default)]
struct Pass {
    summary: String,
    /// It read the sessions and processes, so what it left really is in use.
    inspected: bool,
}

#[derive(Default)]
struct Monitor {
    watch: Watch,
    minute: u64,
    held_since: Option<Instant>,
}

impl Monitor {
    /// `builds` is the space where the targets are, `home` where the data is.
    async fn look(&mut self, d: &Shared, mode: Mode, home: Space, builds: Space) -> Pass {
        let minute = self.minute;
        self.minute += 1;
        if mode == Mode::Off {
            return Pass {
                inspected: true,
                ..Pass::default()
            };
        }
        let low_pct = low_water(min_free_pct());
        let free_pct = home.free_pct().min(builds.free_pct());
        if !pass_due(minute, free_pct, low_pct) || d.daemon_draining() {
            return Pass::default();
        }
        reclaim(d, mode, builds, low_pct).await
    }

    /// While space is low, wait for a pass that inspected the targets.
    fn may_alert(&mut self, low: bool, inspected: bool, now: Instant) -> bool {
        if !low || inspected {
            self.held_since = None;
            return true;
        }
        let since = *self.held_since.get_or_insert(now);
        now.duration_since(since) >= ALERT_HOLD
    }

    fn alert(
        &mut self,
        store: &Store,
        home: &Path,
        space: Space,
        pass: &Pass,
        now: (DateTime<Utc>, Instant),
    ) -> Option<String> {
        let low_pct = min_free_pct();
        if !self.may_alert(space.free_pct() < low_pct, pass.inspected, now.1) {
            return None;
        }
        self.watch
            .observe(store, home, space, now.0, low_pct, &pass.summary)
    }
}

const SURVEY_EVERY: Duration = Duration::from_secs(3600);

/// Looks at the targets no pass may remove. It runs beside the passes, so that
/// walking a large shared target cannot hold up an alert.
#[derive(Default)]
struct Surveyor {
    started: Option<Instant>,
    tmp: Option<Level>,
    latest: Arc<Mutex<Option<Survey>>>,
    job: Option<tokio::task::JoinHandle<()>>,
}

impl Surveyor {
    /// Hourly, and at once when a `/tmp` held in memory runs lower.
    fn due(&mut self, tmp: Option<Space>, low_pct: f64, now: Instant) -> bool {
        let prev = self.tmp.unwrap_or(Level::Ok);
        let level = tmp.map_or(Level::Ok, |s| next_level(prev, s.free_pct(), low_pct));
        self.tmp = Some(level);
        let due = level > prev
            || self
                .started
                .is_none_or(|at| now.duration_since(at) >= SURVEY_EVERY);
        if due {
            self.started = Some(now);
        }
        due
    }

    fn tick(&mut self, d: &Shared) {
        if self.job.as_ref().is_some_and(|job| !job.is_finished()) {
            return;
        }
        let tmp = build_cache::memory_tmp();
        if !self.due(tmp.and_then(statvfs), min_free_pct(), Instant::now()) {
            return;
        }
        let (d, latest) = (d.clone(), self.latest.clone());
        let level = self.tmp.unwrap_or(Level::Ok);
        self.job = Some(tokio::task::spawn_blocking(
            move || match build_cache::survey(&d.store, &crate::config::worktrees_root(), tmp) {
                Ok(found) => {
                    record_survey(&d.store, &found, level, Utc::now());
                    *latest.lock().unwrap_or_else(|e| e.into_inner()) = Some(found);
                }
                Err(why) => eprintln!("[build-cache] could not survey shared targets: {why}"),
            },
        ));
    }

    fn summary(&self, now: DateTime<Utc>) -> String {
        self.latest
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|found| found.summary(now.timestamp()))
            .unwrap_or_default()
    }
}

/// On the board once a day, and again that day if `/tmp` gets worse. Wakes no one.
fn record_survey(store: &Store, found: &Survey, tmp: Level, now: DateTime<Utc>) {
    let body = found.summary(now.timestamp());
    if body.is_empty() {
        return;
    }
    let targets: Vec<_> = found
        .shared
        .iter()
        .chain(found.tmp.iter().flat_map(|t| &t.targets))
        .map(|t| {
            serde_json::json!({
                "path": t.path, "owner": t.owner, "bytes": t.size, "written": t.written,
            })
        })
        .collect();
    let label = match tmp {
        Level::Ok => "daily",
        Level::Low => "tmp-low",
        Level::Critical => "tmp-critical",
    };
    let key = format!("build_cache_survey:{label}:{}", now.format("%Y-%m-%d"));
    let id = uuid::Uuid::new_v4().to_string();
    let payload = serde_json::json!({"body": body, "targets": targets});
    match store.append_event(&event(&id, "system.build_cache_survey", payload, key, now)) {
        Ok(saved) if saved.event_id == id => eprintln!("[build-cache] {body}"),
        Ok(_) => {}
        Err(e) => eprintln!("[build-cache] could not record the survey: {e}"),
    }
}

pub(crate) async fn watch_loop(d: Shared) {
    let home = crate::config::snippet_home();
    let mut monitor = Monitor::default();
    let mut surveyor = Surveyor::default();
    // Finish what a stopped daemon had already moved aside.
    tokio::task::spawn_blocking(|| {
        if let Ok(root) = crate::config::worktrees_root().canonicalize() {
            build_cache::recover(&root);
        }
    });
    let mut tick = tokio::time::interval(Duration::from_secs(60));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let Some(before) = statvfs(&home) else {
            continue;
        };
        let builds = statvfs(&crate::config::worktrees_root()).unwrap_or(before);
        let mode = Mode::from_env();
        let mut pass = monitor.look(&d, mode, before, builds).await;
        if mode != Mode::Off {
            surveyor.tick(&d);
            let elsewhere = surveyor.summary(Utc::now());
            pass.summary = format!("{} {elsewhere}", pass.summary).trim().to_string();
        }
        if let Some(_pass) = d.queue_pass().await
            && let Some(space) = statvfs(&home)
            && let Some(body) =
                monitor.alert(&d.store, &home, space, &pass, (Utc::now(), Instant::now()))
        {
            alert_lead(&d, &body).await;
        }
    }
}

static PASS_RUNNING: AtomicBool = AtomicBool::new(false);

struct Running;

impl Running {
    fn start() -> Option<Self> {
        (!PASS_RUNNING.swap(true, Ordering::AcqRel)).then_some(Self)
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        PASS_RUNNING.store(false, Ordering::Release);
    }
}

/// Run one pass and say what it did, for the alert.
async fn reclaim(d: &Shared, mode: Mode, before: Space, low_pct: f64) -> Pass {
    let still_running = || Pass {
        summary: "A pass over the build targets is still running.".into(),
        inspected: false,
    };
    let Some(running) = Running::start() else {
        return still_running();
    };
    let disk = build_cache::Disk {
        total: before.total,
        avail: before.avail,
        low_pct,
        critical_pct: critical_water(min_free_pct()),
    };
    let d = d.clone();
    let work = tokio::task::spawn_blocking(move || {
        let _running = running;
        let live = || super::admitted_sessions(&d);
        let Some(world) = build_cache::World::new(&d.store, &live) else {
            return Pass {
                inspected: true,
                ..Pass::default()
            };
        };
        build_cache::recover(&world.root);
        let outcome = build_cache::pass(&world, mode, &disk);
        record(&d.store, &world.root, mode, before, &outcome, Utc::now());
        Pass {
            summary: outcome.summary(mode),
            inspected: outcome.blind.is_none(),
        }
    });
    match tokio::time::timeout(PASS_WAIT, work).await {
        Ok(Ok(pass)) => pass,
        Ok(Err(e)) => {
            eprintln!("[build-cache] pass failed: {e}");
            Pass::default()
        }
        Err(_) => still_running(),
    }
}

/// One board event per pass that removed something. A report-only pass is
/// logged when its proposal changes, so a low disk does not repeat it each minute.
fn record(
    store: &Store,
    root: &Path,
    mode: Mode,
    before: Space,
    outcome: &Outcome,
    now: DateTime<Utc>,
) {
    static PROPOSED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
    let names: Vec<String> = outcome
        .reclaimed
        .iter()
        .map(|i| i.worktree.clone())
        .collect();
    if mode != Mode::On {
        let mut last = PROPOSED.lock().unwrap_or_else(|e| e.into_inner());
        if *last != names {
            eprintln!("[build-cache] {}", outcome.summary(mode));
            *last = names;
        }
        return;
    }
    if names.is_empty() {
        return;
    }
    let after = statvfs(root).map_or(before.avail, |s| s.avail);
    let body = format!(
        "{} Free space went from {} to {}.",
        outcome.summary(mode),
        gib(before.avail as f64),
        gib(after as f64)
    );
    eprintln!("[build-cache] {body}");
    let targets: Vec<_> = outcome
        .reclaimed
        .iter()
        .map(|i| {
            serde_json::json!({
                "worktree": i.worktree, "bytes": i.bytes,
                "idle_secs": i.idle_secs, "reason": i.why,
            })
        })
        .collect();
    let payload = serde_json::json!({
        "body": body, "reclaimed": targets,
        "avail_before": before.avail, "avail_after": after,
    });
    let id = uuid::Uuid::new_v4().to_string();
    let key = format!("build_cache:{id}");
    if let Err(e) = store.append_event(&event(
        &id,
        "system.build_cache_reclaimed",
        payload,
        key,
        now,
    )) {
        eprintln!("[build-cache] could not record the pass: {e}");
    }
}

async fn alert_lead(d: &Shared, body: &str) {
    let text = crate::envelope::Envelope::new("disk_alert")
        .child("summary", body)
        .child("instructions", "Free space is running out. Route cleanup to a desk (stale worktrees, cargo target dirs) or tell the user.")
        .render();
    if let Err(error) = super::lead::wake_lead(d, text).await {
        eprintln!("[disk] alert did not reach Lead: {error}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1 << 30;

    fn at(min: i64) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-12-17T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
            + chrono::Duration::minutes(min)
    }

    fn space(avail_gib: u64) -> Space {
        Space {
            total: 100 * GIB,
            avail: avail_gib * GIB,
        }
    }

    #[test]
    fn statvfs_reads_the_root_filesystem() {
        let s = statvfs(Path::new("/")).unwrap();
        assert!(s.total > 0 && s.avail <= s.total);
    }

    #[test]
    fn levels_worsen_at_once_and_ease_with_margin() {
        assert_eq!(next_level(Level::Ok, 11.0, 10.0), Level::Ok);
        assert_eq!(next_level(Level::Ok, 9.0, 10.0), Level::Low);
        assert_eq!(next_level(Level::Ok, 4.0, 10.0), Level::Critical);
        assert_eq!(next_level(Level::Low, 11.0, 10.0), Level::Low);
        assert_eq!(next_level(Level::Low, 12.5, 10.0), Level::Ok);
        assert_eq!(next_level(Level::Critical, 6.0, 10.0), Level::Critical);
        assert_eq!(next_level(Level::Critical, 8.0, 10.0), Level::Low);
    }

    #[test]
    fn alerts_once_per_worsening_with_growth_and_survive_restart() {
        let store = Store::open_in_memory().unwrap();
        let home = Path::new("/home/x/.snippet");
        let mut w = Watch::default();
        assert!(
            w.observe(&store, home, space(20), at(0), 10.0, "")
                .is_none()
        );
        let low = w.observe(&store, home, space(8), at(30), 10.0, "").unwrap();
        assert!(
            low.contains("Disk low") && low.contains("full in about"),
            "{low}"
        );
        assert!(
            w.observe(&store, home, space(7), at(31), 10.0, "")
                .is_none(),
            "same level stays quiet"
        );
        assert!(
            w.observe(&store, home, space(4), at(32), 10.0, "")
                .unwrap()
                .contains("critical")
        );

        let mut restarted = Watch::default();
        assert!(
            restarted
                .observe(&store, home, space(4), at(40), 10.0, "")
                .is_none(),
            "same day after restart"
        );
        assert_eq!(store.events_for_thread(THREAD, 0, 10).unwrap().len(), 2);
    }

    #[test]
    fn passes_wait_for_resumed_sessions_then_follow_the_clock_or_a_low_disk() {
        let low = low_water(10.0);
        assert_eq!((low, low_water(20.0)), (15.0, 20.0));
        assert!(!pass_due(0, 40.0, low) && !pass_due(1, 3.0, low));
        assert!(pass_due(2, 14.0, low) && pass_due(10, 40.0, low));
        assert!(!pass_due(11, 40.0, low));
    }

    #[test]
    fn a_survey_runs_hourly_and_at_once_when_tmp_runs_lower() {
        let mut s = Surveyor::default();
        let start = Instant::now();
        let mut due = |avail, min: u64| {
            s.due(
                Some(space(avail)),
                10.0,
                start + Duration::from_secs(60 * min),
            )
        };
        assert!(due(50, 0) && !due(50, 1));
        assert!(due(8, 2) && !due(8, 3), "low, told once");
        assert!(due(3, 4) && !due(3, 5), "critical");
        assert!(!due(50, 63) && due(50, 64));
    }

    #[test]
    fn a_survey_reaches_the_board_once_a_day_and_when_tmp_worsens() {
        let store = Store::open_in_memory().unwrap();
        let found = Survey {
            shared: vec![build_cache::Found {
                path: "/code/app/target".into(),
                owner: Some("cadence".into()),
                size: 63 * GIB,
                complete: true,
                written: at(-60).timestamp(),
            }],
            tmp: None,
        };
        record_survey(&store, &Survey::default(), Level::Ok, at(0));
        for min in [0, 60] {
            record_survey(&store, &found, Level::Ok, at(min));
        }
        record_survey(&store, &found, Level::Low, at(61));
        record_survey(&store, &found, Level::Ok, at(24 * 60));
        let events = store.events_for_thread(THREAD, 0, 10).unwrap();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].payload["targets"][0]["owner"], "cadence");
        let body = events[0].payload["body"].as_str().unwrap();
        assert!(
            body.contains("63.0 GiB (owner cadence, last written 1h00m ago)"),
            "{body}"
        );
    }

    #[test]
    fn a_pass_that_frees_enough_is_recorded_without_an_alert() {
        let store = Store::open_in_memory().unwrap();
        let outcome = Outcome {
            reclaimed: vec![build_cache::Item {
                worktree: "repo/a".into(),
                bytes: 12 * GIB,
                idle_secs: 7200,
                why: "low disk".into(),
            }],
            ..Outcome::default()
        };
        let root = Path::new("/");
        record(&store, root, Mode::Report, space(8), &outcome, at(0));
        assert!(store.events_for_thread(THREAD, 0, 10).unwrap().is_empty());

        record(&store, root, Mode::On, space(8), &outcome, at(0));
        let home = Path::new("/home/x/.snippet");
        let builds = outcome.summary(Mode::On);
        let mut w = Watch::default();
        assert!(
            w.observe(&store, home, space(20), at(0), 10.0, &builds)
                .is_none()
        );
        let events = store.events_for_thread(THREAD, 0, 10).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, "system.build_cache_reclaimed");
        assert_eq!(events[0].payload["reclaimed"][0]["worktree"], "repo/a");

        let still_low = w
            .observe(&store, home, space(9), at(1), 10.0, &builds)
            .unwrap();
        assert!(still_low.contains("Reclaimed 12.0 GiB"), "{still_low}");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn the_daemon_pass_removes_only_when_on_and_records_it() {
        let f = crate::build_cache::tests::Fixture::in_test_home("daemon01");
        let mut daemon = crate::serve::tests::test_daemon();
        daemon.store = f.store.clone();
        let d: Shared = std::sync::Arc::new(daemon);
        let target = f.worktree.join("target");

        let report = reclaim(&d, Mode::Report, space(4), 15.0).await.summary;
        assert!(report.contains("daemon01") && target.exists(), "{report}");
        let done = reclaim(&d, Mode::On, space(4), 15.0).await.summary;
        let events = d.store.events_for_thread(THREAD, 0, 10).unwrap();
        // A host may run a process of ours that no one may inspect.
        if done.contains("cannot be inspected") {
            assert!(target.exists() && events.is_empty());
        } else {
            assert!(!target.exists(), "{done}");
            assert_eq!(events.len(), 1);
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_low_disk_alert_waits_for_a_pass_that_could_look() {
        let f = crate::build_cache::tests::Fixture::in_test_home("daemon02");
        let mut daemon = crate::serve::tests::test_daemon();
        daemon.store = f.store.clone();
        let d: Shared = std::sync::Arc::new(daemon);
        let home = Path::new("/home/x/.snippet");
        let start = Instant::now();
        let clock = |min: u64| (at(min as i64), start + Duration::from_secs(60 * min));
        let mut m = Monitor::default();

        // Sessions are still being resumed: no pass, so no alert either.
        for min in 0..2 {
            let pass = m.look(&d, Mode::Report, space(8), space(8)).await;
            assert!(pass.summary.is_empty());
            assert_eq!(m.alert(&d.store, home, space(8), &pass, clock(min)), None);
        }
        // A pass that cannot see the live sessions has not looked.
        let busy = d.sessions.lock().await;
        let pass = m.look(&d, Mode::Report, space(8), space(8)).await;
        drop(busy);
        assert!(!pass.inspected && pass.summary.contains("live sessions are changing"));
        assert_eq!(m.alert(&d.store, home, space(8), &pass, clock(2)), None);
        assert!(d.store.events_for_thread(THREAD, 0, 10).unwrap().is_empty());

        // Just built, so only a critical disk would take it.
        let pass = m.look(&d, Mode::Report, space(8), space(4)).await;
        assert!(pass.summary.contains("daemon02"), "{}", pass.summary);
        // A host may run a process of ours that no one may inspect.
        if pass.inspected {
            let body = m.alert(&d.store, home, space(8), &pass, clock(3)).unwrap();
            assert!(body.contains("Could reclaim"), "{body}");
        }
    }

    #[test]
    fn a_stuck_pass_cannot_silence_the_alert() {
        let store = Store::open_in_memory().unwrap();
        let home = Path::new("/home/x/.snippet");
        let start = Instant::now();
        let stuck = Pass {
            summary: "still running".into(),
            inspected: false,
        };
        let mut m = Monitor::default();
        let mut alert = |m: &mut Monitor, avail, min: u64| {
            let clock = (at(min as i64), start + Duration::from_secs(60 * min));
            m.alert(&store, home, space(avail), &stuck, clock)
        };
        assert_eq!(alert(&mut m, 8, 0), None);
        assert_eq!(alert(&mut m, 20, 3), None, "space came back");
        for min in 4..9 {
            assert_eq!(alert(&mut m, 8, min), None, "minute {min}");
        }
        assert!(alert(&mut m, 8, 9).unwrap().contains("still running"));
        assert!(alert(&mut m, 4, 10).unwrap().contains("critical"));
    }

    #[tokio::test]
    async fn nothing_is_held_when_reclaim_is_off() {
        let d: Shared = std::sync::Arc::new(crate::serve::tests::test_daemon());
        let pass = Monitor::default()
            .look(&d, Mode::Off, space(8), space(8))
            .await;
        assert!(pass.inspected && pass.summary.is_empty());
    }
}
