//! Reclaims idle Cargo targets in Snippet-made worktrees against a size budget.
//! Anything that cannot be read or proven idle is kept. Report-only unless
//! `SNIPPET_BUILD_REAP=on`.

mod checks;
mod reap;
mod survey;
#[cfg(all(test, target_os = "linux"))]
pub(crate) mod tests;

use crate::scratch::human_bytes;
use crate::store::Store;
use std::collections::HashSet;
use std::path::{Path, PathBuf};

pub use reap::{ShellPass, enter_shell, recover};
pub use survey::{Found, Survey, memory_tmp, survey};

pub const MODE_ENV: &str = "SNIPPET_BUILD_REAP";
pub const BUDGET_BYTES: u64 = 50 << 30;
pub const MAX_IDLE_SECS: i64 = 24 * 3600;
pub const LOW_FREE_PCT: f64 = 15.0;
/// A target used this recently is left warm for the next turn.
pub const GRACE_SECS: i64 = 30 * 60;
/// Stop this far above a line, so the next build does not cross it again.
pub const RECOVER_PCT: f64 = 2.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Off,
    Report,
    On,
}

impl Mode {
    pub fn from_env() -> Self {
        Self::parse(std::env::var(MODE_ENV).ok().as_deref())
    }

    // Only an exact `on` may delete; a typo must not.
    fn parse(value: Option<&str>) -> Self {
        match value.map(str::trim) {
            Some("on") => Self::On,
            Some("off") => Self::Off,
            _ => Self::Report,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Report => "report-only",
            Self::On => "on",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum State {
    Eligible,
    Kept(String),
}

#[derive(Debug, Clone)]
pub struct Target {
    pub worktree: PathBuf,
    /// `<repo>/<id>`.
    pub name: String,
    pub bytes: u64,
    /// Unix seconds.
    pub last_used: i64,
    pub open_task: bool,
    pub state: State,
}

impl Target {
    /// Why an idle target is still worth keeping, unless space is critical.
    fn warm(&self, now: i64) -> Option<&'static str> {
        if self.open_task {
            Some("idle, but its task is open")
        } else if now - self.last_used < GRACE_SECS {
            Some("idle, but used in the last half hour")
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    Critical,
    LowDisk,
    Age,
    Budget,
}

impl Reason {
    fn label(self) -> &'static str {
        match self {
            Self::Critical => "critically low disk",
            Self::LowDisk => "low disk",
            Self::Age => "idle for a day",
            Self::Budget => "over budget",
        }
    }
}

/// What a check may look at. The live and process views are supplied by the
/// caller because only the daemon can see its own sessions.
pub struct World<'a> {
    pub root: PathBuf,
    pub store: &'a Store,
    /// Live sessions that took input their stored row may not show yet.
    pub live: &'a dyn Fn() -> Result<HashSet<String>, String>,
    pub processes: &'a dyn Fn(&Path) -> Result<Vec<checks::ProcessUse>, String>,
    pub now: i64,
}

impl<'a> World<'a> {
    /// `None` when no worktree was ever made here.
    pub fn new(
        store: &'a Store,
        live: &'a dyn Fn() -> Result<HashSet<String>, String>,
    ) -> Option<Self> {
        Some(Self {
            root: crate::config::worktrees_root().canonicalize().ok()?,
            store,
            live,
            processes: &checks::processes,
            now: chrono::Utc::now().timestamp(),
        })
    }
}

/// Every build target in a Snippet-made worktree, with why it is kept, if it
/// is. The second value says why no target could be judged at all.
pub fn inventory(world: &World) -> (Vec<Target>, Option<String>) {
    let found = checks::worktrees_with_target(&world.root);
    if found.is_empty() {
        return (Vec::new(), None);
    }
    let view = checks::View::take(world);
    let targets = found
        .into_iter()
        .map(|worktree| {
            let size = checks::measure(&worktree.join("target"));
            let verdict = match (&view, size.complete) {
                (Err(why), _) => Err(why.clone()),
                (Ok(view), true) => checks::idle(world, view, &worktree),
                (Ok(view), false) => checks::idle(world, view, &worktree)
                    .and(Err("some of it could not be measured".into())),
            };
            let (state, open_task, used) = match verdict {
                Ok(quiet) => (State::Eligible, quiet.open_task, quiet.last_used),
                Err(why) => (State::Kept(why), false, 0),
            };
            Target {
                name: checks::name(&world.root, &worktree),
                worktree,
                bytes: size.bytes,
                last_used: size.newest.max(used).min(world.now),
                open_task,
                state,
            }
        })
        .collect();
    (targets, view.err())
}

/// The filesystem holding the targets, and the free-space lines to act on.
#[derive(Debug, Clone, Copy)]
pub struct Disk {
    pub total: u64,
    pub avail: u64,
    pub low_pct: f64,
    pub critical_pct: f64,
}

impl Disk {
    fn free_pct(&self, freed: u64) -> f64 {
        if self.total == 0 {
            100.0
        } else {
            (self.avail + freed) as f64 * 100.0 / self.total as f64
        }
    }

    /// Below `line` at the start, and not yet clear of it by the margin.
    fn short(&self, line: f64, freed: u64) -> bool {
        self.free_pct(0) < line && self.free_pct(freed) < line + RECOVER_PCT
    }
}

/// Offer eligible targets to `take`, in order, while there is a reason to. Only
/// what it says it took counts as freed. Kept targets count towards the budget
/// but are never offered; warm ones only while space is critical.
pub fn choose(
    targets: &[Target],
    disk: &Disk,
    now: i64,
    mut take: impl FnMut(usize, Reason) -> bool,
) {
    let mut order: Vec<usize> = (0..targets.len())
        .filter(|&i| targets[i].state == State::Eligible)
        .collect();
    order.sort_by_key(|&i| (targets[i].open_task, targets[i].last_used));
    let held: u64 = targets.iter().map(|t| t.bytes).sum();
    let mut freed = 0;
    for i in order {
        let target = &targets[i];
        let reason = if target.warm(now).is_some() {
            disk.short(disk.critical_pct, freed)
                .then_some(Reason::Critical)
        } else if disk.short(disk.low_pct, freed) {
            Some(Reason::LowDisk)
        } else if now - target.last_used >= MAX_IDLE_SECS {
            Some(Reason::Age)
        } else {
            (held - freed > BUDGET_BYTES).then_some(Reason::Budget)
        };
        if reason.is_some_and(|reason| take(i, reason)) {
            freed += target.bytes;
        }
    }
}

#[derive(Debug, Clone)]
pub struct Item {
    pub worktree: String,
    pub bytes: u64,
    pub idle_secs: i64,
    pub why: String,
}

impl Item {
    fn new(target: &Target, now: i64, why: String) -> Self {
        Self {
            worktree: target.name.clone(),
            bytes: target.bytes,
            idle_secs: (now - target.last_used).max(0),
            why,
        }
    }
}

#[derive(Debug, Default)]
pub struct Outcome {
    /// Removed, or in report mode what would have been.
    pub reclaimed: Vec<Item>,
    /// Still on disk, with the reason.
    pub kept: Vec<Item>,
    /// Why sessions or processes could not be read. Such a pass decided nothing.
    pub blind: Option<String>,
}

fn total(items: &[Item]) -> u64 {
    items.iter().map(|i| i.bytes).sum()
}

fn list(items: &[Item]) -> String {
    let shown: Vec<String> = items
        .iter()
        .take(5)
        .map(|i| format!("{} {} ({})", i.worktree, human_bytes(i.bytes), i.why))
        .collect();
    let more = items.len().saturating_sub(shown.len());
    let tail = if more > 0 {
        format!(", and {more} more")
    } else {
        String::new()
    };
    format!("{}{tail}", shown.join(", "))
}

impl Outcome {
    pub fn summary(&self, mode: Mode) -> String {
        let mut parts = Vec::new();
        if let Some(why) = &self.blind {
            parts.push(format!("Could not check the build targets: {why}."));
        }
        if !self.reclaimed.is_empty() {
            let verb = if mode == Mode::On {
                "Reclaimed"
            } else {
                "Report only, nothing removed. Could reclaim"
            };
            parts.push(format!(
                "{verb} {} from idle build targets: {}.",
                human_bytes(total(&self.reclaimed)),
                list(&self.reclaimed)
            ));
        }
        if !self.kept.is_empty() {
            parts.push(format!(
                "Build targets kept, {}: {}.",
                human_bytes(total(&self.kept)),
                list(&self.kept)
            ));
        }
        parts.join(" ")
    }
}

/// One pass. Blocking. Deletes only when `mode` is `On`.
pub fn pass(world: &World, mode: Mode, disk: &Disk) -> Outcome {
    let mut out = Outcome::default();
    if mode == Mode::Off {
        return out;
    }
    let (targets, blind) = inventory(world);
    out.blind = blind;
    let mut offered = HashSet::new();
    choose(&targets, disk, world.now, |i, reason| {
        offered.insert(i);
        let target = &targets[i];
        let result = match mode {
            Mode::On => reap::remove(world, &target.worktree),
            _ => Ok(()),
        };
        match result {
            Ok(()) => {
                out.reclaimed
                    .push(Item::new(target, world.now, reason.label().into()));
                true
            }
            Err(refusal) => {
                if refusal.blind {
                    out.blind = Some(refusal.why.clone());
                }
                out.kept.push(Item::new(target, world.now, refusal.why));
                false
            }
        }
    });
    for (i, target) in targets.iter().enumerate() {
        if offered.contains(&i) {
            continue;
        }
        let why = match &target.state {
            State::Eligible => target
                .warm(world.now)
                .unwrap_or("idle, space not needed")
                .to_string(),
            State::Kept(why) => why.clone(),
        };
        out.kept.push(Item::new(target, world.now, why));
    }
    out.kept.sort_by_key(|i| std::cmp::Reverse(i.bytes));
    out
}

/// For `snippet doctor`, which cannot see the daemon's memory or environment.
pub fn doctor_lines(store: &Store) -> Vec<String> {
    let live = || Ok(HashSet::new());
    let Some(world) = World::new(store, &live) else {
        return Vec::new();
    };
    let (mut targets, _) = inventory(&world);
    if targets.is_empty() {
        return Vec::new();
    }
    targets.sort_by_key(|t| std::cmp::Reverse(t.bytes));
    let used: u64 = targets.iter().map(|t| t.bytes).sum();
    let mut lines = vec![format!(
        "{} of {} budget, {MODE_ENV} here is {}",
        human_bytes(used),
        human_bytes(BUDGET_BYTES),
        Mode::from_env().label()
    )];
    for t in targets {
        let idle = (world.now - t.last_used).max(0);
        let state = match &t.state {
            State::Eligible => match t.warm(world.now) {
                Some(why) => format!("{why}: only if disk is critical"),
                None => "idle, can be reclaimed".to_string(),
            },
            State::Kept(why) => format!("kept: {why}"),
        };
        lines.push(format!(
            "{:<28} {:>10}  last used {}h{:02}m ago  {state}",
            t.name,
            human_bytes(t.bytes),
            idle / 3600,
            idle % 3600 / 60
        ));
    }
    lines
}

/// The report-only counterpart: targets no pass may remove.
pub fn doctor_survey_lines(store: &Store) -> Vec<String> {
    match survey(store, &crate::config::worktrees_root(), memory_tmp()) {
        Ok(found) => found.lines(chrono::Utc::now().timestamp()),
        Err(why) => vec![why],
    }
}
