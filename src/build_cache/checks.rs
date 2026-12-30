//! Proof that a target is a Cargo cache nobody is using. Every `Err` means keep it.

use super::World;
use crate::store::Store;
use rusqlite::OptionalExtension;
use std::collections::{BTreeSet, HashSet};
use std::fs::{File, Metadata};
use std::io::{ErrorKind, Read};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

const CACHE_TAG: &str = "Signature: 8a477f597d28d172789f06886806bc55";
const CARGO_LOCKS: [&str; 3] = [".cargo-lock", ".cargo-build-lock", ".cargo-artifact-lock"];
const BUILD_TOOLS: [&str; 5] = [
    "cargo",
    "rustc",
    "rustdoc",
    "rust-analyzer",
    "clippy-driver",
];
// The kernel hides these from their own user. They never build.
#[cfg(target_os = "linux")]
const SESSION_DAEMONS: [&str; 4] = ["systemd", "(sd-pam)", "ssh-agent", "gpg-agent"];

pub fn name(root: &Path, worktree: &Path) -> String {
    worktree
        .strip_prefix(root)
        .unwrap_or(worktree)
        .display()
        .to_string()
}

/// `<root>/<repo>/<id>` directories holding a `target` entry.
pub fn worktrees_with_target(root: &Path) -> Vec<PathBuf> {
    let dirs = |dir: &Path| -> Vec<PathBuf> {
        std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .flatten()
            .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
            .filter(|e| !e.file_name().to_string_lossy().starts_with('.'))
            .map(|e| e.path())
            .collect()
    };
    let mut out: Vec<PathBuf> = dirs(root)
        .iter()
        .flat_map(|repo| dirs(repo))
        .filter(|wt| wt.join("target").symlink_metadata().is_ok())
        .collect();
    out.sort();
    out
}

#[derive(Debug, Default)]
pub struct Size {
    pub bytes: u64,
    pub newest: i64,
    pub complete: bool,
}

/// Allocated size without following links; hard links count once.
pub fn measure(target: &Path) -> Size {
    let mut size = Size {
        complete: true,
        ..Size::default()
    };
    let mut linked = HashSet::new();
    let mut stack = vec![target.to_path_buf()];
    let mut add = |size: &mut Size, meta: &Metadata| {
        size.newest = size.newest.max(meta.mtime());
        if meta.is_dir() || meta.nlink() < 2 || linked.insert((meta.dev(), meta.ino())) {
            size.bytes += meta.blocks() * 512;
        }
    };
    match target.symlink_metadata() {
        Ok(meta) => add(&mut size, &meta),
        Err(_) => size.complete = false,
    }
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            size.complete = false;
            continue;
        };
        for entry in entries {
            let Ok((entry, meta)) = entry.and_then(|e| e.metadata().map(|m| (e, m))) else {
                size.complete = false;
                continue;
            };
            add(&mut size, &meta);
            if meta.is_dir() {
                stack.push(entry.path());
            }
        }
    }
    size
}

struct Session {
    id: String,
    status: String,
    keep_awake: bool,
    workspace: PathBuf,
    resolved: Option<PathBuf>,
}

/// One reading of sessions and processes, shared by every target in a scan.
pub struct View {
    sessions: Vec<Session>,
    admitted: HashSet<String>,
    processes: Vec<ProcessUse>,
}

impl View {
    pub fn take(world: &World) -> Result<Self, String> {
        Ok(Self {
            admitted: (world.live)()?,
            sessions: sessions(world.store)?,
            processes: (world.processes)(&world.root)?,
        })
    }
}

fn sessions(store: &Store) -> Result<Vec<Session>, String> {
    let rows = store
        .with_read_connection(|conn| {
            let mut stmt =
                conn.prepare("SELECT id, status, keep_awake, workspace FROM sessions")?;
            let rows = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, bool>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })?;
            rows.collect::<Result<Vec<_>, _>>()
        })
        .map_err(|e| format!("sessions unreadable: {e}"))?;
    Ok(rows
        .into_iter()
        .map(|(id, status, keep_awake, workspace)| {
            let workspace = PathBuf::from(workspace);
            Session {
                id,
                status,
                keep_awake,
                resolved: workspace.canonicalize().ok(),
                workspace,
            }
        })
        .collect())
}

#[derive(Debug)]
pub struct Quiet {
    pub open_task: bool,
    pub last_used: i64,
}

/// Everything short of Cargo's own locks, then those, taken and let go.
pub fn idle(world: &World, view: &View, worktree: &Path) -> Result<Quiet, String> {
    genuine(&world.root, worktree)?;
    let quiet = unused(world, view, worktree)?;
    no_checkout(&worktree.join("target"))?;
    cargo_locks(&worktree.join("target"))?;
    Ok(quiet)
}

/// The target is a Cargo cache of our own in a Snippet-made worktree.
pub fn genuine(root: &Path, worktree: &Path) -> Result<Metadata, String> {
    let depth = worktree
        .strip_prefix(root)
        .map(|p| p.components().count())
        .unwrap_or(0);
    let canonical = worktree
        .canonicalize()
        .map_err(|e| format!("worktree unreadable: {e}"))?;
    if depth != 2 || canonical != worktree {
        return Err("not a Snippet-made worktree".into());
    }
    if !worktree.join(".git").is_file() || crate::session::worktree_origin(worktree).is_none() {
        return Err("not a linked git worktree".into());
    }
    let target = worktree.join("target");
    let meta = target
        .symlink_metadata()
        .map_err(|e| format!("target unreadable: {e}"))?;
    let root_meta = root
        .symlink_metadata()
        .map_err(|e| format!("worktrees folder unreadable: {e}"))?;
    if !meta.is_dir() {
        return Err("target is not a real directory".into());
    }
    if meta.uid() != unsafe { libc::geteuid() } {
        return Err("target belongs to another user".into());
    }
    if meta.dev() != root_meta.dev() {
        return Err("target is on another filesystem".into());
    }
    if !tagged(&target) {
        return Err("no Cargo cache tag".into());
    }
    let tracked = git(worktree, &["ls-files", "-z", "--", "target"])?;
    if !tracked.status.success() {
        return Err("git could not list tracked files".into());
    }
    if !tracked.stdout.is_empty() {
        return Err("target holds tracked files".into());
    }
    let ignored = git(worktree, &["check-ignore", "-q", "--", "target"])?;
    if !ignored.status.success() {
        return Err("target is not git-ignored".into());
    }
    Ok(meta)
}

/// Cargo marked this folder as its cache when it made it.
pub fn tagged(target: &Path) -> bool {
    let mut text = String::new();
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(target.join("CACHEDIR.TAG"))
        .and_then(|f| f.take(4096).read_to_string(&mut text))
        .is_ok_and(|_| text.starts_with(CACHE_TAG) && text.contains("cargo"))
}

/// Someone may have put a clone or worktree in the target. Its uncommitted
/// work could not be rebuilt, so any `.git` keeps the whole target.
pub fn no_checkout(target: &Path) -> Result<(), String> {
    let unreadable = |e: std::io::Error| format!("target unreadable: {e}");
    let mut stack = vec![target.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).map_err(unreadable)? {
            let entry = entry.map_err(unreadable)?;
            if entry.file_name() == ".git" {
                return Err(format!("it holds a git checkout at {}", dir.display()));
            }
            if entry.file_type().map_err(unreadable)?.is_dir() {
                stack.push(entry.path());
            }
        }
    }
    Ok(())
}

fn git(worktree: &Path, args: &[&str]) -> Result<std::process::Output, String> {
    Command::new("git")
        .arg("-C")
        .arg(worktree)
        .args(args)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .stdin(Stdio::null())
        .output()
        .map_err(|e| format!("git did not run: {e}"))
}

/// No session, background command or process is using the worktree's build.
pub fn unused(world: &World, view: &View, worktree: &Path) -> Result<Quiet, String> {
    let mut quiet = Quiet {
        open_task: false,
        last_used: 0,
    };
    let mut workspaces = BTreeSet::from([worktree.to_path_buf()]);
    for s in &view.sessions {
        let inside = s.workspace.starts_with(worktree)
            || s.resolved.as_ref().is_some_and(|p| p.starts_with(worktree));
        if !inside {
            continue;
        }
        workspaces.insert(s.resolved.clone().unwrap_or_else(|| s.workspace.clone()));
        if view.admitted.contains(&s.id) {
            return Err(format!("{}: taking new input", s.id));
        }
        session_quiet(world.store, s)?;
        let (open, last) = session_history(world.store, &s.id)
            .map_err(|e| format!("{}: history unreadable: {e}", s.id))?;
        quiet.open_task |= open;
        quiet.last_used = quiet.last_used.max(last);
    }
    for workspace in &workspaces {
        if let Some(id) = crate::bg::running_strict(workspace)? {
            return Err(format!("background command {id} is running"));
        }
    }
    let target = worktree.join("target");
    for p in &view.processes {
        if p.paths.iter().any(|path| path.starts_with(&target)) {
            return Err(format!("process {} ({}) is using it", p.pid, p.comm));
        }
        if p.cwd.as_ref().is_some_and(|c| c.starts_with(worktree))
            && BUILD_TOOLS.iter().any(|tool| p.comm.starts_with(tool))
        {
            return Err(format!("{} is running (process {})", p.comm, p.pid));
        }
    }
    Ok(quiet)
}

fn session_quiet(store: &Store, s: &Session) -> Result<(), String> {
    if s.keep_awake {
        return Err(format!("{}: kept awake", s.id));
    }
    let raw = store
        .with_read_connection(|conn| {
            conn.query_row(
                "SELECT state_json FROM sessions WHERE id = ?1",
                [&s.id],
                |r| r.get::<_, Option<String>>(0),
            )
            .optional()
        })
        .map_err(|e| format!("{}: state unreadable: {e}", s.id))?
        .flatten();
    if let Some(why) = crate::serve::session_blocker(&s.id, &s.status, raw.clone()) {
        return Err(why);
    }
    let state = crate::harness::state_from_scalar(&raw.unwrap_or_default(), vec![], vec![])
        .map_err(|e| format!("{}: {e}", s.id))?;
    let busy = if state.compacting {
        "compacting"
    } else if state.pending_question.is_some() {
        "waiting for an answer"
    } else if !state.queued_inputs.is_empty() {
        "holding queued messages"
    } else if !state.watches.is_empty() {
        "watching a file"
    } else {
        return Ok(());
    };
    Err(format!("{}: {busy}", s.id))
}

/// Whether the session has an unfinished task, and when it last did anything
/// or had a task closed.
fn session_history(store: &Store, id: &str) -> Result<(bool, i64), crate::store::StoreError> {
    let tasks = store.tasks_worked_in(id, None)?;
    let open = tasks.iter().any(|t| !t.status.is_terminal());
    let unix = |at: &str| {
        chrono::DateTime::parse_from_rfc3339(at)
            .ok()
            .map(|at| at.timestamp())
    };
    let closed = tasks
        .iter()
        .filter_map(|t| unix(t.completed_at.as_deref()?))
        .max();
    let (active, finished, moved) = store.with_read_connection(|conn| {
        conn.query_row(
            "SELECT last_active, finished_at,
                    (SELECT MAX(at) FROM session_transitions WHERE session_id = s.id)
             FROM sessions s WHERE id = ?1",
            [id],
            |r| {
                Ok((
                    r.get::<_, Option<i64>>(0)?,
                    r.get::<_, Option<i64>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            },
        )
    })?;
    let moved = moved.and_then(|at| unix(&at));
    let last = [active, finished, moved, closed]
        .into_iter()
        .flatten()
        .max();
    Ok((open, last.unwrap_or(0)))
}

/// Hold every Cargo lock in the target. Cargo frees them while a test binary
/// runs, so this is one check among several.
pub fn cargo_locks(target: &Path) -> Result<Vec<File>, String> {
    let mut held = Vec::new();
    let mut stack = vec![target.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries =
            std::fs::read_dir(&dir).map_err(|e| format!("Cargo locks unreadable: {e}"))?;
        for entry in entries {
            let entry = entry.map_err(|e| format!("Cargo locks unreadable: {e}"))?;
            let kind = entry
                .file_type()
                .map_err(|e| format!("Cargo locks unreadable: {e}"))?;
            let file_name = entry.file_name();
            let file_name = file_name.to_string_lossy();
            if kind.is_dir() {
                let inner = ["deps", "incremental", ".fingerprint", "build", "examples"];
                if !inner.contains(&file_name.as_ref()) {
                    stack.push(entry.path());
                }
            } else if CARGO_LOCKS.contains(&file_name.as_ref()) {
                let file = std::fs::OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                    .open(entry.path())
                    .map_err(|e| format!("Cargo lock unreadable: {e}"))?;
                if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
                    let e = std::io::Error::last_os_error();
                    return Err(match e.kind() {
                        ErrorKind::WouldBlock => "Cargo holds its lock".into(),
                        _ => format!("Cargo lock unavailable: {e}"),
                    });
                }
                held.push(file);
            }
        }
    }
    Ok(held)
}

#[derive(Debug, Clone)]
pub struct ProcessUse {
    pub pid: u32,
    pub comm: String,
    pub cwd: Option<PathBuf>,
    /// Working directory, executable, open and mapped files under the root.
    pub paths: Vec<PathBuf>,
}

/// Our processes that touch anything under `root`. Fails if one that could be
/// building cannot be inspected.
#[cfg(target_os = "linux")]
pub fn processes(root: &Path) -> Result<Vec<ProcessUse>, String> {
    let (seen, hidden) = scan_processes(root)?;
    match blocking_hidden(&hidden) {
        Some((pid, comm)) => Err(format!("process {pid} ({comm}) cannot be inspected")),
        None => Ok(seen),
    }
}

#[cfg(not(target_os = "linux"))]
pub fn processes(_root: &Path) -> Result<Vec<ProcessUse>, String> {
    Err("processes cannot be inspected on this system".into())
}

#[cfg(target_os = "linux")]
pub fn blocking_hidden(hidden: &[(u32, String)]) -> Option<&(u32, String)> {
    hidden
        .iter()
        .find(|(_, comm)| !SESSION_DAEMONS.contains(&comm.as_str()))
}

#[cfg(target_os = "linux")]
pub type Processes = (Vec<ProcessUse>, Vec<(u32, String)>);

#[cfg(target_os = "linux")]
pub fn scan_processes(root: &Path) -> Result<Processes, String> {
    scan_proc(Path::new("/proc"), root)
}

#[cfg(target_os = "linux")]
pub fn scan_proc(proc: &Path, root: &Path) -> Result<Processes, String> {
    let me = unsafe { libc::geteuid() };
    let mut seen = Vec::new();
    let mut hidden = Vec::new();
    for entry in std::fs::read_dir(proc).map_err(|e| format!("/proc unreadable: {e}"))? {
        let entry = entry.map_err(|e| format!("/proc unreadable: {e}"))?;
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|s| s.parse::<u32>().ok())
        else {
            continue;
        };
        let dir = entry.path();
        // A process that ends while we look is no longer using anything.
        let unreadable = |e: std::io::Error| format!("process {pid} unreadable: {e}");
        match dir.metadata() {
            Ok(meta) if meta.uid() == me => {}
            Ok(_) => continue,
            Err(e) if gone(&e) => continue,
            Err(e) => return Err(unreadable(e)),
        }
        let comm = match std::fs::read_to_string(dir.join("comm")) {
            Ok(comm) => comm.trim().to_string(),
            Err(e) if gone(&e) => continue,
            Err(e) => return Err(unreadable(e)),
        };
        match inspect(&dir, root) {
            Ok((cwd, paths)) => seen.push(ProcessUse {
                pid,
                comm,
                cwd,
                paths,
            }),
            Err(e) if gone(&e) => {}
            Err(e) if e.kind() == ErrorKind::PermissionDenied => hidden.push((pid, comm)),
            Err(e) => return Err(unreadable(e)),
        }
    }
    let own = std::process::id();
    if !seen.iter().any(|p| p.pid == own) && !hidden.iter().any(|(pid, _)| *pid == own) {
        return Err("the process list is incomplete".into());
    }
    Ok((seen, hidden))
}

#[cfg(target_os = "linux")]
fn gone(e: &std::io::Error) -> bool {
    e.kind() == ErrorKind::NotFound || e.raw_os_error() == Some(libc::ESRCH)
}

#[cfg(target_os = "linux")]
fn inspect(dir: &Path, root: &Path) -> std::io::Result<(Option<PathBuf>, Vec<PathBuf>)> {
    use std::os::unix::ffi::OsStrExt;
    let link = |path: PathBuf| match std::fs::read_link(path) {
        Ok(p) => Ok(Some(p)),
        Err(e) if gone(&e) => Ok(None),
        Err(e) => Err(e),
    };
    let cwd = link(dir.join("cwd"))?;
    let mut paths: Vec<PathBuf> = cwd.iter().cloned().collect();
    paths.extend(link(dir.join("exe"))?);
    for fd in std::fs::read_dir(dir.join("fd"))? {
        paths.extend(link(fd?.path())?);
    }
    for line in std::fs::read(dir.join("maps"))?.split(|b| *b == b'\n') {
        if let Some(at) = line.iter().position(|b| *b == b'/') {
            paths.push(PathBuf::from(std::ffi::OsStr::from_bytes(&line[at..])));
        }
    }
    paths.retain(|p| p.starts_with(root));
    paths.dedup();
    Ok((cwd, paths))
}
