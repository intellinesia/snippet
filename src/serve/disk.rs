//! Free-space watchdog for the filesystem holding the data dir: statvfs only, no scanning.

use crate::coordination::types::CoordinationEvent;
use crate::store::Store;
use chrono::{DateTime, Utc};
use std::collections::VecDeque;
use std::path::Path;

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
    use std::os::unix::ffi::OsStrExt;
    let c = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut s) } != 0 {
        return None;
    }
    let frsize = s.f_frsize as u64;
    Some(Space {
        total: s.f_blocks as u64 * frsize,
        avail: s.f_bavail as u64 * frsize,
    })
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
    let critical_pct = low_pct / 2.0;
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
        body.push_str(" Usual hogs: cargo target dirs in agent worktrees and stale worktrees.");
        let key = format!("disk:{label}:{}", now.format("%Y-%m-%d"));
        let id = uuid::Uuid::new_v4().to_string();
        let saved = store
            .append_event(&CoordinationEvent {
                event_id: id.clone(),
                thread_id: THREAD.into(),
                partition_key: format!("thread:{THREAD}"),
                sequence: 0,
                event_type: "system.disk_low".into(),
                actor_kind: "system".into(),
                actor_id: "disk".into(),
                payload_version: 1,
                payload: serde_json::json!({"body": body, "level": label, "avail": space.avail, "total": space.total}),
                causation_id: None,
                correlation_id: None,
                idempotency_key: key,
                created_at: now.to_rfc3339(),
            })
            .ok()?;
        (saved.event_id == id).then_some(body)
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
        assert!(w.observe(&store, home, space(20), at(0), 10.0).is_none());
        let low = w.observe(&store, home, space(8), at(30), 10.0).unwrap();
        assert!(
            low.contains("Disk low") && low.contains("full in about"),
            "{low}"
        );
        assert!(
            w.observe(&store, home, space(7), at(31), 10.0).is_none(),
            "same level stays quiet"
        );
        assert!(
            w.observe(&store, home, space(4), at(32), 10.0)
                .unwrap()
                .contains("critical")
        );

        let mut restarted = Watch::default();
        assert!(
            restarted
                .observe(&store, home, space(4), at(40), 10.0)
                .is_none(),
            "same day after restart"
        );
        assert_eq!(store.events_for_thread(THREAD, 0, 10).unwrap().len(), 2);
    }
}
