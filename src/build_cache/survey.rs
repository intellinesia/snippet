//! Cargo targets no pass may remove: those in shared checkouts, and those in a
//! `/tmp` held in memory. They are measured and attributed, never touched.

use super::checks;
use crate::scratch::human_bytes;
use crate::store::Store;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct Found {
    pub path: PathBuf,
    /// Who ran the most recently active session there; `None` if no one did.
    pub owner: Option<String>,
    pub size: u64,
    pub complete: bool,
    /// Unix seconds.
    pub written: i64,
}

#[derive(Debug, Clone)]
pub struct Tmp {
    pub path: PathBuf,
    pub total: u64,
    pub avail: u64,
    pub targets: Vec<Found>,
}

#[derive(Debug, Clone, Default)]
pub struct Survey {
    pub shared: Vec<Found>,
    pub tmp: Option<Tmp>,
}

/// `/tmp`, when files in it take up memory.
pub fn memory_tmp() -> Option<&'static Path> {
    let tmp = Path::new("/tmp");
    in_memory(tmp).then_some(tmp)
}

#[cfg(target_os = "linux")]
fn in_memory(path: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let Ok(path) = std::ffi::CString::new(path.as_os_str().as_bytes()) else {
        return false;
    };
    let mut fs: libc::statfs = unsafe { std::mem::zeroed() };
    unsafe { libc::statfs(path.as_ptr(), &mut fs) == 0 && fs.f_type == libc::TMPFS_MAGIC }
}

#[cfg(not(target_os = "linux"))]
fn in_memory(_path: &Path) -> bool {
    false
}

struct Seat {
    dir: PathBuf,
    owner: String,
}

/// Where sessions worked, most recently active first.
fn seats(store: &Store) -> Result<Vec<Seat>, String> {
    let rows = store
        .with_read_connection(|conn| {
            conn.prepare(
                "SELECT workspace, agent_id FROM sessions
                 ORDER BY COALESCE(last_active, 0) DESC, id",
            )?
            .query_map([], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()
        })
        .map_err(|e| format!("sessions unreadable: {e}"))?;
    let mut known = BTreeSet::new();
    Ok(rows
        .into_iter()
        .filter(|(workspace, _)| known.insert(workspace.clone()))
        .filter_map(|(workspace, agent)| {
            Some(Seat {
                dir: Path::new(&workspace).canonicalize().ok()?,
                owner: agent.unwrap_or_else(|| "the user".into()),
            })
        })
        .collect())
}

// `mkdir target` before the first build leaves Cargo's tag out.
fn cargo_cache(dir: &Path) -> bool {
    dir.symlink_metadata().is_ok_and(|m| m.is_dir())
        && (checks::tagged(dir) || dir.join(".rustc_info.json").is_file())
}

/// `target` folders from a workspace up to the top of its git checkout.
fn checkout_targets(workspace: &Path) -> Vec<(PathBuf, PathBuf)> {
    let mut out = Vec::new();
    for dir in workspace.ancestors() {
        out.push(dir.join("target"));
        if dir.join(".git").exists() {
            return out
                .into_iter()
                .filter(|target| cargo_cache(target))
                .map(|target| (target, dir.to_path_buf()))
                .collect();
        }
    }
    Vec::new()
}

/// Cargo caches at the top of `tmp`, or one `target` below it.
fn loose_targets(tmp: &Path) -> Vec<(PathBuf, PathBuf)> {
    std::fs::read_dir(tmp)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .flat_map(|e| [(e.path(), e.path()), (e.path().join("target"), e.path())])
        .filter(|(target, _)| cargo_cache(target))
        .collect()
}

/// Blocking: it walks every target it finds. `root` is the reclaimer's own
/// folder, left to `inventory`.
pub fn survey(store: &Store, root: &Path, tmp: Option<&Path>) -> Result<Survey, String> {
    let root = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
    let tmp = tmp.and_then(|t| t.canonicalize().ok());
    let seats = seats(store)?;
    let measure = |places: BTreeSet<(PathBuf, PathBuf)>| {
        let mut found: Vec<Found> = places
            .into_iter()
            .map(|(path, home)| {
                let size = checks::measure(&path);
                let owner = seats.iter().find(|s| s.dir.starts_with(&home));
                Found {
                    owner: owner.map(|s| s.owner.clone()),
                    size: size.bytes,
                    complete: size.complete,
                    written: size.newest,
                    path,
                }
            })
            .collect();
        found.sort_by_key(|f| std::cmp::Reverse(f.size));
        found
    };
    let in_checkouts: BTreeSet<_> = seats
        .iter()
        .filter(|s| !s.dir.starts_with(&root))
        .flat_map(|s| checkout_targets(&s.dir))
        .collect();
    let (mut in_tmp, shared): (BTreeSet<_>, BTreeSet<_>) = in_checkouts
        .into_iter()
        .partition(|(path, _)| tmp.as_ref().is_some_and(|t| path.starts_with(t)));
    let tmp = tmp.and_then(|path| {
        let (total, avail) = crate::scratch::fs_space(&path)?;
        let known: BTreeSet<PathBuf> = in_tmp.iter().map(|(target, _)| target.clone()).collect();
        in_tmp.extend(
            loose_targets(&path)
                .into_iter()
                .filter(|(target, _)| !known.contains(target)),
        );
        Some(Tmp {
            targets: measure(std::mem::take(&mut in_tmp)),
            path,
            total,
            avail,
        })
    });
    Ok(Survey {
        shared: measure(shared),
        tmp,
    })
}

impl Found {
    fn line(&self, now: i64) -> String {
        let idle = (now - self.written).max(0);
        format!(
            "{} {}{} ({}, last written {}h{:02}m ago)",
            self.path.display(),
            if self.complete { "" } else { "at least " },
            human_bytes(self.size),
            match &self.owner {
                Some(owner) => format!("owner {owner}"),
                None => "owner unknown".into(),
            },
            idle / 3600,
            idle % 3600 / 60
        )
    }
}

impl Survey {
    pub fn lines(&self, now: i64) -> Vec<String> {
        let mut lines: Vec<String> = self.shared.iter().map(|f| f.line(now)).collect();
        if let Some(tmp) = &self.tmp {
            lines.push(format!(
                "{} is held in memory: {} free of {}",
                tmp.path.display(),
                human_bytes(tmp.avail),
                human_bytes(tmp.total)
            ));
            lines.extend(tmp.targets.iter().map(|f| f.line(now)));
        }
        lines
    }

    pub fn summary(&self, now: i64) -> String {
        let lines = self.lines(now);
        if lines.is_empty() {
            return String::new();
        }
        let more = lines.len().saturating_sub(8);
        let tail = if more > 0 {
            format!("; and {more} more")
        } else {
            String::new()
        };
        format!(
            "Not removable here, report only: {}{tail}.",
            lines[..lines.len() - more].join("; ")
        )
    }
}
