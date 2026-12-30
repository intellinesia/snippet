//! Removal: close the worktree's gate, prove it idle again, rename the target
//! out of the way, and only then delete.

use super::{World, checks};
use std::collections::{BTreeSet, HashMap};
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedRwLockReadGuard, RwLock};

const REAP_DIR: &str = ".reap";
const COLD_DIR: &str = "cold";
// A shell gives up waiting only after the reaper has given up removing.
const REAPER_HOLD: Duration = Duration::from_secs(5);
const SHELL_WAIT: Duration = Duration::from_secs(10);

fn gate(worktree: &Path) -> Arc<RwLock<()>> {
    static GATES: OnceLock<Mutex<HashMap<PathBuf, Arc<RwLock<()>>>>> = OnceLock::new();
    GATES
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .entry(worktree.to_path_buf())
        .or_default()
        .clone()
}

/// Held by a shell command from before it starts until it exits or is recorded
/// as a background process.
#[derive(Default)]
pub struct ShellPass {
    _gates: Vec<OwnedRwLockReadGuard<()>>,
    /// Told once, to the first command after a target was reclaimed.
    pub cold_note: Option<String>,
}

pub async fn enter_shell(dirs: &[&Path]) -> ShellPass {
    match crate::config::worktrees_root().canonicalize() {
        Ok(root) => enter(&root, dirs).await,
        Err(_) => ShellPass::default(),
    }
}

pub(super) async fn enter(root: &Path, dirs: &[&Path]) -> ShellPass {
    let worktrees: BTreeSet<PathBuf> = dirs
        .iter()
        .filter_map(|d| d.canonicalize().ok())
        .filter(|d| d.starts_with(root))
        .filter_map(|d| crate::session::linked_worktree_root(&d))
        .filter(|w| w.starts_with(root))
        .collect();
    let mut pass = ShellPass::default();
    for worktree in &worktrees {
        if let Ok(held) = tokio::time::timeout(SHELL_WAIT, gate(worktree).read_owned()).await {
            pass._gates.push(held);
        }
        pass.cold_note = pass.cold_note.or_else(|| take_cold_note(root, worktree));
    }
    pass
}

fn cold_marker(root: &Path, worktree: &Path) -> PathBuf {
    let key = checks::name(root, worktree).replace('/', "__");
    root.join(REAP_DIR).join(COLD_DIR).join(key)
}

fn take_cold_note(root: &Path, worktree: &Path) -> Option<String> {
    std::fs::remove_file(cold_marker(root, worktree)).ok()?;
    (!worktree.join("target").exists()).then(|| {
        "This worktree's idle Cargo target was reclaimed to save disk. The next build starts cold; the source is unchanged.".to_string()
    })
}

fn own_dir(path: &Path) -> Result<(), String> {
    match std::fs::DirBuilder::new().mode(0o700).create(path) {
        Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => {
            return Err(format!("cannot create {}: {e}", path.display()));
        }
        _ => {}
    }
    let meta = path
        .symlink_metadata()
        .map_err(|e| format!("{} unreadable: {e}", path.display()))?;
    if meta.is_dir() && meta.uid() == unsafe { libc::geteuid() } {
        Ok(())
    } else {
        Err(format!("{} is not our directory", path.display()))
    }
}

/// Why a target stayed.
#[derive(Debug)]
pub(super) struct Refusal {
    pub why: String,
    /// Sessions or processes could not be read, so nothing was decided.
    pub blind: bool,
}

impl From<String> for Refusal {
    fn from(why: String) -> Self {
        Self { why, blind: false }
    }
}

pub(super) fn remove(world: &World, worktree: &Path) -> Result<(), Refusal> {
    let trash = detach(world, worktree)?;
    delete(&world.root, &trash).map_err(|e| {
        eprintln!("[build-cache] {e}; it is retried on the next pass");
        format!("moved aside but not deleted yet: {e}").into()
    })
}

/// Move an idle target into the reap folder. Never waits: a busy gate, a held
/// lock or a failed check leaves it where it is.
pub(super) fn detach(world: &World, worktree: &Path) -> Result<PathBuf, Refusal> {
    let _gate = gate(worktree)
        .try_write_owned()
        .map_err(|_| "a shell command is running".to_string())?;
    let closed = Instant::now();
    let seen = checks::genuine(&world.root, worktree)?;
    let view = checks::View::take(world).map_err(|why| Refusal { why, blind: true })?;
    checks::unused(world, &view, worktree)?;
    let target = worktree.join("target");
    checks::no_checkout(&target)?;
    let _locks = checks::cargo_locks(&target)?;
    let reap = world.root.join(REAP_DIR);
    own_dir(&reap)?;
    let trash = reap.join(uuid::Uuid::new_v4().simple().to_string());
    if closed.elapsed() > REAPER_HOLD {
        return Err("checking it took too long".to_string().into());
    }
    std::fs::rename(&target, &trash).map_err(|e| format!("could not move it: {e}"))?;
    let same = trash
        .symlink_metadata()
        .is_ok_and(|m| m.is_dir() && (m.dev(), m.ino()) == (seen.dev(), seen.ino()));
    if !same {
        let _ = std::fs::rename(&trash, &target);
        return Err("it changed while being moved".to_string().into());
    }
    if own_dir(&reap.join(COLD_DIR)).is_ok() {
        let _ = std::fs::write(cold_marker(&world.root, worktree), b"");
    }
    Ok(trash)
}

fn generated(name: &str) -> bool {
    name.len() == 32 && name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// The only recursive delete here: a name this module made, in its own folder.
fn delete(root: &Path, trash: &Path) -> Result<(), String> {
    let ours = trash.parent() == Some(root.join(REAP_DIR).as_path())
        && trash
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(generated);
    if !ours {
        return Err(format!("refused to delete {}", trash.display()));
    }
    own_dir(&root.join(REAP_DIR))?;
    own_dir(trash)?;
    std::fs::remove_dir_all(trash).map_err(|e| format!("deleting {}: {e}", trash.display()))
}

/// Finish deletions a stopped daemon left behind, and drop notes for worktrees
/// that are gone.
pub fn recover(root: &Path) -> usize {
    let reap = root.join(REAP_DIR);
    if !reap.is_dir() || own_dir(&reap).is_err() {
        return 0;
    }
    let names = |dir: &Path| -> Vec<String> {
        std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|e| e.file_name().into_string().ok())
            .collect()
    };
    for key in names(&reap.join(COLD_DIR)) {
        let alive = key
            .rsplit_once("__")
            .is_some_and(|(repo, id)| root.join(repo).join(id).is_dir());
        if !alive {
            let _ = std::fs::remove_file(reap.join(COLD_DIR).join(key));
        }
    }
    names(&reap)
        .iter()
        .filter(|name| generated(name))
        .filter(|name| match delete(root, &reap.join(name)) {
            Ok(()) => true,
            Err(e) => {
                eprintln!("[build-cache] {e}");
                false
            }
        })
        .count()
}
