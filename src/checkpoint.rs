//! Working-tree checkpoints via a private "shadow" git repository.
//!
//! The agent mutates the live workspace directly (file tools AND bash), so a
//! plain undo is hard. We keep a dedicated git dir under `scratch::shadow_root()`
//! (keyed by the workspace path) whose work-tree IS the workspace, and snapshot the whole
//! tree to a hidden commit before each turn. Restoring resets the work-tree to a
//! snapshot. The user's own `.git` (history, branch, index) is never touched —
//! git ignores the nested `.git`, and `.snippet/` is excluded — so this coexists
//! with their VCS and captures bash changes too (the gap edit-only checkpointers
//! miss). The shadow lives outside the project, so it never clutters the repo.

use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::process::Command;

/// The shadow git-dir lives under `scratch::shadow_root()` (not inside the project),
/// keyed by a stable hash of the workspace path so the same workspace always maps to
/// the same shadow across turns and restarts. The scratch sweep removes it once its
/// workspace is gone or it has sat idle past `scratch::SHADOW_IDLE_TTL`.
pub fn shadow_dir(workspace: &Path) -> PathBuf {
    let canon = std::fs::canonicalize(workspace).unwrap_or_else(|_| workspace.to_path_buf());
    let mut h = std::collections::hash_map::DefaultHasher::new();
    canon.hash(&mut h);
    let id = format!("{:016x}", h.finish());
    crate::scratch::shadow_root().join(format!("{id}.git"))
}

pub(crate) mod process;
pub(crate) use process::{cancel_session, shutdown, spawn};

pub(crate) fn validate_workspace(workspace: &Path) -> Result<PathBuf, String> {
    let state = crate::config::snippet_home();
    let home = std::env::home_dir().ok_or("cannot resolve home directory")?;
    validate_roots(workspace, &home, &state, &crate::scratch::shadow_root())
}

// The shadow root may not exist yet. Resolve every existing prefix, failing closed on broken links.
fn resolve_root(path: &Path) -> Result<PathBuf, String> {
    match path.canonicalize() {
        Ok(path) => Ok(path),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && path.symlink_metadata().is_err() => {
            let name = path.file_name().ok_or_else(|| e.to_string())?;
            Ok(resolve_root(path.parent().unwrap())?.join(name))
        }
        Err(e) => Err(format!("cannot resolve {}: {e}", path.display())),
    }
}

fn validate_roots(
    workspace: &Path,
    home: &Path,
    state: &Path,
    shadows: &Path,
) -> Result<PathBuf, String> {
    let root = workspace
        .canonicalize()
        .map_err(|e| format!("cannot resolve workspace {}: {e}", workspace.display()))?;
    let shadow = resolve_root(shadows)?;
    if !root.is_dir()
        || root.parent().is_none()
        || resolve_root(home)?.starts_with(&root)
        || resolve_root(state)?.starts_with(&root)
        || shadow.starts_with(&root)
        || root.starts_with(shadow)
    {
        return Err(format!(
            "unsafe workspace {}: choose a project folder separate from home, daemon and shadow roots",
            root.display()
        ));
    }
    Ok(root)
}

fn checked_shadow(workspace: &Path) -> Result<PathBuf, String> {
    let shadow = shadow_dir(workspace);
    if shadow.is_symlink() {
        return Err("refusing symlinked shadow repository".into());
    }
    Ok(shadow)
}

const OWNER_FILE: &str = "snippet-workspace";

/// Run a git command against the shadow repo (its own git-dir, work-tree = the
/// workspace).
fn git(workspace: &Path, args: &[&str]) -> Result<String, String> {
    let workspace = &validate_workspace(workspace)?;
    let output = process::run(
        Command::new("git")
            .args([
                "-c",
                "gc.autoDetach=false",
                "-c",
                "maintenance.autoDetach=false",
            ])
            .arg("--git-dir")
            .arg(checked_shadow(workspace)?)
            .arg("--work-tree")
            .arg(workspace)
            .args(args)
            .current_dir(workspace)
            .env("GIT_AUTHOR_NAME", "snippet")
            .env("GIT_AUTHOR_EMAIL", "snippet@local")
            .env("GIT_COMMITTER_NAME", "snippet")
            .env("GIT_COMMITTER_EMAIL", "snippet@local"),
    )?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).trim().to_string());
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

/// [git] without trimming the output, for `-z` and diff text.
fn git_raw(workspace: &Path, args: &[&str]) -> Result<String, String> {
    let workspace = &validate_workspace(workspace)?;
    let output = process::run(
        Command::new("git")
            .args([
                "-c",
                "gc.autoDetach=false",
                "-c",
                "maintenance.autoDetach=false",
            ])
            .arg("--git-dir")
            .arg(checked_shadow(workspace)?)
            .arg("--work-tree")
            .arg(workspace)
            .args(args)
            .current_dir(workspace),
    )?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).trim().to_string());
    }
    Ok(String::from_utf8_lossy(&output.stdout).to_string())
}

fn is_valid_oid(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Files changed, lines added and removed between checkpoint `from` and `to`, or
/// the current working tree when `to` is None.
pub fn shortstat(workspace: &Path, from: &str, to: Option<&str>) -> Option<(u64, u64, u64)> {
    if !is_valid_oid(from) || to.is_some_and(|t| !is_valid_oid(t)) {
        return None;
    }
    let mut args = vec!["diff", "--shortstat", from];
    if let Some(to) = to {
        args.push(to);
    }
    let out = git(workspace, &args).ok()?;
    let num = |word: &str| {
        out.split(',')
            .find(|p| p.contains(word))
            .and_then(|p| p.split_whitespace().next())
            .and_then(|n| n.parse::<u64>().ok())
            .unwrap_or(0)
    };
    Some((num("changed"), num("insertion"), num("deletion")))
}

/// Restrict a path to the owning user (0700). Best-effort, unix-only.
fn set_private(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700));
    }
    #[cfg(not(unix))]
    let _ = path;
}

pub fn git_available() -> bool {
    process::run(Command::new("git").arg("--version"))
        .map(|o| o.status.success())
        .unwrap_or(false)
}

/// Create the shadow repo on first use and exclude snippet's own dirs.
fn ensure_init(workspace: &Path) -> Result<(), String> {
    let shadow = checked_shadow(workspace)?;
    if shadow.exists()
        && !process::run(
            Command::new("git")
                .arg("--git-dir")
                .arg(&shadow)
                .args(["rev-parse", "--git-dir"])
                .current_dir(workspace),
        )?
        .status
        .success()
    {
        // This is private checkpoint state, never the user's repository. Remove a
        // stale/partial shadow so checkpointing can self-heal after corruption.
        std::fs::remove_dir_all(&shadow)
            .map_err(|error| format!("remove invalid shadow repository: {error}"))?;
    }
    if !shadow.exists() {
        if let Some(parent) = shadow.parent() {
            std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
            set_private(parent);
        }
        git(workspace, &["init", "-q"])?;
        // The shadow holds a full copy of the workspace tree; keep it unreadable to other local users.
        set_private(&shadow);
        // git already skips the nested `.git`; also keep snippet's scratch/shadow out.
        let exclude = shadow.join("info").join("exclude");
        let _ = std::fs::write(&exclude, ".snippet/\n");
    }
    // Keep the shadow repo small (idempotent; also upgrades pre-existing repos):
    // no reflogs to pin dropped snapshots, and `gc --auto` packs + prunes
    // unreachable objects promptly so disk stays bounded.
    let _ = git(workspace, &["config", "core.logAllRefUpdates", "false"]);
    let _ = git(workspace, &["config", "gc.auto", "128"]);
    let _ = git(workspace, &["config", "gc.pruneExpire", "now"]);
    let _ = git(workspace, &["config", "gc.reflogExpire", "now"]);
    let _ = git(workspace, &["config", "gc.reflogExpireUnreachable", "now"]);
    let canon = std::fs::canonicalize(workspace).unwrap_or_else(|_| workspace.to_path_buf());
    let _ = std::fs::write(
        shadow.join(OWNER_FILE),
        canon.as_os_str().as_encoded_bytes(),
    );
    Ok(())
}

fn ensure_room() -> Result<(), String> {
    crate::scratch::ensure_room(
        &crate::scratch::shadow_root(),
        0,
        crate::scratch::MIN_FREE_BYTES,
        crate::scratch::SHADOW_DIR_ENV,
    )
    .map_err(|e| format!("checkpoint storage low: {e}"))
}

fn last_activity(shadow: &Path, meta: &std::fs::Metadata) -> Option<std::time::SystemTime> {
    [
        "index",
        "HEAD",
        "packed-refs",
        OWNER_FILE,
        "refs/heads",
        "refs/snapshots",
    ]
    .iter()
    .filter_map(|p| {
        std::fs::metadata(shadow.join(p))
            .and_then(|m| m.modified())
            .ok()
    })
    .chain(meta.modified().ok())
    .max()
}

/// Remove shadow repos under `root` whose work is finished: the recorded workspace no
/// longer exists, the root is the pre-`~/.snippet` legacy location (nothing writes there
/// any more), or nothing has touched it for `SHADOW_IDLE_TTL`. Anything active within
/// `ORPHAN_GRACE` is kept, and a known workspace's shadow lock is held while deleting.
pub fn sweep_shadows(root: &Path, now: std::time::SystemTime, legacy: bool) -> usize {
    use crate::scratch::{ORPHAN_GRACE, SHADOW_IDLE_TTL};
    let mut removed = 0;
    for (shadow, meta) in crate::scratch::shadow_candidates(root) {
        let idle = |shadow: &Path, meta: &std::fs::Metadata| {
            last_activity(shadow, meta)
                .and_then(|t| now.duration_since(t).ok())
                .unwrap_or_default()
        };
        let owner = std::fs::read_to_string(shadow.join(OWNER_FILE))
            .ok()
            .map(PathBuf::from)
            .filter(|p| p.is_absolute());
        let ttl = match &owner {
            _ if legacy => ORPHAN_GRACE,
            Some(ws) if !ws.exists() => ORPHAN_GRACE,
            _ => SHADOW_IDLE_TTL,
        };
        if idle(&shadow, &meta) <= ttl {
            continue;
        }
        let lock = owner.as_deref().map(shadow_lock);
        let _guard = match &lock {
            Some(lock) => match lock.try_lock() {
                Ok(guard) => Some(guard),
                Err(std::sync::TryLockError::Poisoned(e)) => Some(e.into_inner()),
                Err(std::sync::TryLockError::WouldBlock) => continue,
            },
            None => None,
        };
        let Ok(meta) = std::fs::symlink_metadata(&shadow) else {
            continue;
        };
        if idle(&shadow, &meta) > ttl && std::fs::remove_dir_all(&shadow).is_ok() {
            removed += 1;
        }
    }
    removed
}

/// Snapshot with a diagnostic error so callers can record why checkpoint creation
/// was skipped. Keep `snapshot` as the quiet compatibility wrapper for restores.
pub fn snapshot_diagnostic(workspace: &Path, label: &str) -> Result<String, String> {
    let workspace = &validate_workspace(workspace)?;
    let lock = shadow_lock(workspace);
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    snapshot_unlocked(workspace, label)
}

fn shadow_lock(workspace: &Path) -> std::sync::Arc<std::sync::Mutex<()>> {
    type Locks = std::collections::HashMap<PathBuf, std::sync::Arc<std::sync::Mutex<()>>>;
    static LOCKS: std::sync::OnceLock<std::sync::Mutex<Locks>> = std::sync::OnceLock::new();
    let key = workspace
        .canonicalize()
        .unwrap_or_else(|_| workspace.to_path_buf());
    LOCKS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .entry(key)
        .or_default()
        .clone()
}

fn snapshot_unlocked(workspace: &Path, label: &str) -> Result<String, String> {
    if !git_available() {
        return Err("git is not available".to_string());
    }
    ensure_room()?;
    ensure_init(workspace).map_err(|e| format!("initialize shadow repo: {e}"))?;
    let tree = write_tree_unlocked(workspace)?;
    // Standalone commit (no parent chain) so a dropped snapshot becomes
    // unreachable and is freed by gc. Each snapshot is kept alive only by its own
    // `refs/snapshots/<id>` ref until `prune` removes it.
    let commit = git(workspace, &["commit-tree", &tree, "-m", label])
        .map_err(|e| format!("git commit-tree: {e}"))?;
    let refname = format!("refs/snapshots/{commit}");
    git(workspace, &["update-ref", &refname, &commit])
        .map_err(|e| format!("git update-ref: {e}"))?;
    // Stable handle to the most recent checkpoint so the agent can review its own
    // changes since the turn began: `git --git-dir=$SNIPPET_SHADOW_GIT
    // --work-tree=. diff checkpoint`. Kept across prunes (it points into `keep`).
    let _ = git(workspace, &["update-ref", "refs/heads/checkpoint", &commit]);
    Ok(commit)
}

/// `git add -A` aborts on a nested repository that has no commit yet, which would otherwise stop
/// every checkpoint in that workspace. Such directories are excluded from the shadow and the add retried.
fn add_all(workspace: &Path) -> Result<String, String> {
    let mut last = String::new();
    for _ in 0..8 {
        match git(workspace, &["add", "-A"]) {
            Ok(out) => return Ok(out),
            Err(error) => {
                let skipped = unborn_repos(&error);
                if skipped.is_empty() {
                    return Err(error);
                }
                let exclude = shadow_dir(workspace).join("info").join("exclude");
                let mut text = std::fs::read_to_string(&exclude).unwrap_or_default();
                for dir in skipped {
                    text.push_str(&format!("/{dir}\n"));
                }
                std::fs::write(&exclude, text).map_err(|e| e.to_string())?;
                last = error;
            }
        }
    }
    Err(last)
}

fn unborn_repos(stderr: &str) -> Vec<String> {
    stderr
        .lines()
        .filter(|line| line.contains("does not have a commit checked out"))
        .filter_map(|line| line.split('\'').nth(1))
        .map(|dir| dir.trim_end_matches('/').to_string())
        .filter(|dir| !dir.is_empty())
        .collect()
}

/// Stage the whole work-tree in the shadow index and write it as a tree object.
fn write_tree_unlocked(workspace: &Path) -> Result<String, String> {
    add_all(workspace).map_err(|e| format!("git add: {e}"))?;
    match git(workspace, &["write-tree"]) {
        Ok(tree) => Ok(tree),
        Err(first_error) => {
            // The shadow index can outlive workspace rewrites and retain an object
            // that was garbage-collected or replaced. Rebuild only this private
            // index; never touch the user's real `.git/index`.
            let index_path = shadow_dir(workspace).join("index");
            std::fs::remove_file(&index_path)
                .map_err(|e| format!("remove corrupt shadow index: {e}"))
                .and_then(|_| add_all(workspace))
                .and_then(|_| git(workspace, &["write-tree"]))
                .map_err(|recovery_error| {
                    format!("git write-tree: {first_error}; shadow-index recovery failed: {recovery_error}")
                })
        }
    }
}

/// A tree object of the current work-tree, with no commit and no ref, so nothing is left to prune.
pub fn tree_snapshot(workspace: &Path) -> Result<String, String> {
    let workspace = &validate_workspace(workspace)?;
    if !git_available() {
        return Err("git is not available".to_string());
    }
    let lock = shadow_lock(workspace);
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    ensure_room()?;
    ensure_init(workspace).map_err(|e| format!("initialize shadow repo: {e}"))?;
    write_tree_unlocked(workspace)
}

/// Per-file `(path, added, removed)` between two snapshots (commits or trees).
pub fn numstat(workspace: &Path, from: &str, to: &str) -> Option<Vec<(String, u64, u64)>> {
    let out = git(
        workspace,
        &[
            "-c",
            "core.quotepath=off",
            "diff",
            "--numstat",
            "--no-renames",
            from,
            to,
        ],
    )
    .ok()?;
    Some(parse_numstat(&out))
}

/// One file a turn changed, with renames found: `status` is git's letter (A added,
/// D deleted, R renamed, M changed…) and `from` the old path of a rename.
#[derive(Debug, Clone, PartialEq)]
pub struct TurnFile {
    pub path: String,
    pub add: u64,
    pub del: u64,
    pub status: char,
    pub from: Option<String>,
}

/// Every file changed between two snapshots, renames paired up.
pub fn turn_files(workspace: &Path, from: &str, to: &str) -> Option<Vec<TurnFile>> {
    if !is_valid_oid(from) || !is_valid_oid(to) {
        return None;
    }
    let base = ["-c", "core.quotepath=off", "diff", "-M", "-z"];
    let numstat = git_raw(workspace, &[&base[..], &["--numstat", from, to]].concat()).ok()?;
    let status = git_raw(
        workspace,
        &[&base[..], &["--name-status", from, to]].concat(),
    )
    .ok()?;
    Some(parse_turn_files(&numstat, &status))
}

/// `git diff -M -z --numstat` and `--name-status` together. A rename's numstat is
/// `add\tdel\t` then the old and new paths as their own fields.
pub fn parse_turn_files(numstat: &str, status: &str) -> Vec<TurnFile> {
    let mut letters = std::collections::HashMap::new();
    let mut fields = status.split('\0').filter(|f| !f.is_empty());
    while let Some(code) = fields.next() {
        let letter = code.chars().next().unwrap_or('M');
        let path = if matches!(letter, 'R' | 'C') {
            fields.next();
            fields.next()
        } else {
            fields.next()
        };
        if let Some(path) = path {
            letters.insert(path.to_string(), letter);
        }
    }
    let mut out = Vec::new();
    let mut fields = numstat.split('\0');
    while let Some(head) = fields.next() {
        let mut parts = head.splitn(3, '\t');
        let (Some(add), Some(del), Some(rest)) = (parts.next(), parts.next(), parts.next()) else {
            continue;
        };
        let (path, from) = if rest.is_empty() {
            let old = fields.next().unwrap_or_default().to_string();
            let new = fields.next().unwrap_or_default().to_string();
            (new, Some(old))
        } else {
            (rest.to_string(), None)
        };
        if path.is_empty() {
            continue;
        }
        let status = letters
            .get(&path)
            .copied()
            .unwrap_or(if from.is_some() { 'R' } else { 'M' });
        out.push(TurnFile {
            add: add.parse().unwrap_or(0),
            del: del.parse().unwrap_or(0),
            status,
            from,
            path,
        });
    }
    out
}

/// One file's changes between two snapshots, as a unified diff. Fails once the
/// snapshots have been cleaned away.
pub fn file_diff(
    workspace: &Path,
    from: &str,
    to: &str,
    path: &str,
    old: Option<&str>,
) -> Result<String, String> {
    if !is_valid_oid(from) || !is_valid_oid(to) {
        return Err("not a snapshot".to_string());
    }
    let mut args = vec!["-c", "core.quotepath=off", "diff", "-M", from, to, "--"];
    if let Some(old) = old.filter(|o| !o.is_empty()) {
        args.push(old);
    }
    args.push(path);
    git_raw(workspace, &args)
}

/// Parse `git diff --numstat` lines; binary files (`-`) count as a changed file with 0/0.
pub fn parse_numstat(text: &str) -> Vec<(String, u64, u64)> {
    text.lines()
        .filter_map(|line| {
            let mut parts = line.splitn(3, '\t');
            let add = parts.next()?;
            let del = parts.next()?;
            let path = parts.next()?.trim();
            (!path.is_empty()).then(|| {
                (
                    path.to_string(),
                    add.parse().unwrap_or(0),
                    del.parse().unwrap_or(0),
                )
            })
        })
        .collect()
}

/// At most `max` files, biggest change first, plus the totals over all files. `None` when empty.
pub fn summarize_numstat(
    mut entries: Vec<(String, u64, u64)>,
    max: usize,
) -> Option<(Vec<(String, u64, u64)>, usize, u64, u64)> {
    if entries.is_empty() {
        return None;
    }
    let total = entries.len();
    let add = entries.iter().map(|e| e.1).sum();
    let del = entries.iter().map(|e| e.2).sum();
    entries.sort_by(|a, b| (b.1 + b.2).cmp(&(a.1 + a.2)).then_with(|| a.0.cmp(&b.0)));
    entries.truncate(max);
    Some((entries, total, add, del))
}

/// Drop the snapshots in `dropped` and garbage-collect the shadow repo so disk
/// stays bounded, while making sure everything in `keep` stays reachable.
/// Deletion is by explicit id only: the shadow repo is shared by every session in
/// this workspace, so "delete whatever isn't in MY keep list" would destroy the
/// other sessions' rewind points. Best-effort (never errors).
pub fn prune(workspace: &Path, keep: &[String], dropped: &[String]) {
    let Ok(ref workspace) = validate_workspace(workspace) else {
        return;
    };
    if !git_available() || !shadow_dir(workspace).exists() {
        return;
    }
    let lock = shadow_lock(workspace);
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    // Ensure each retained checkpoint has its own ref — covers ids that were only
    // reachable via the old chain, so deleting the chain below won't lose them.
    for id in keep {
        let refname = format!("refs/snapshots/{id}");
        let _ = git(workspace, &["update-ref", &refname, id]);
    }
    // Delete refs only for the snapshots this session explicitly dropped.
    for id in dropped {
        if keep.iter().any(|k| k == id) {
            continue;
        }
        let refname = format!("refs/snapshots/{id}");
        let _ = git(workspace, &["update-ref", "-d", &refname]);
    }
    // Pack + prune now-unreachable objects (gc.auto/pruneExpire set in ensure_init).
    let _ = git(workspace, &["gc", "--auto", "--quiet"]);
}

/// Restore the work-tree to a checkpoint commit. Snapshots the current state first
/// so files created since the checkpoint are tracked and get removed cleanly, then
/// resets index + work-tree to the target tree.
pub fn restore(workspace: &Path, commit: &str) -> Result<(), String> {
    let workspace = &validate_workspace(workspace)?;
    if !git_available() {
        return Err("git is not available — checkpoints need git installed.".to_string());
    }
    let lock = shadow_lock(workspace);
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    ensure_init(workspace)?;
    let _ = snapshot_unlocked(workspace, "pre-restore safety snapshot");
    git(workspace, &["read-tree", "-u", "--reset", commit])?;
    Ok(())
}

#[cfg(test)]
mod workspace_tests {
    use super::*;

    #[test]
    fn reject_broad_and_nested_shadow_roots_but_allow_projects() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("home");
        let state = home.join(".snippet");
        let project = state.join("worktrees/app");
        let shadows = state.join("shadows");
        std::fs::create_dir_all(&project).unwrap();
        std::fs::create_dir_all(&shadows).unwrap();
        let check = |p: &Path| validate_roots(p, &home, &state, &shadows);
        for p in [tmp.path(), &home, &state, &shadows, &project.join("../..")] {
            assert!(check(p).is_err(), "{}", p.display());
        }
        assert_eq!(check(&project).unwrap(), project.canonicalize().unwrap());
        assert!(validate_roots(&project, &home, &state, &project.join("not/yet/created")).is_err());
        #[cfg(unix)]
        {
            let alias = tmp.path().join("state-link");
            std::os::unix::fs::symlink(&state, &alias).unwrap();
            assert!(check(&alias).is_err());
            let redirected = tmp.path().join("redirected");
            std::os::unix::fs::symlink(&project, &redirected).unwrap();
            assert!(validate_roots(&project, &home, &state, &redirected.join("shadows")).is_err());
        }
    }

    #[cfg(unix)]
    #[test]
    fn checkpoint_entry_points_reject_state_alias_before_git() {
        // Isolate HOME and PATH so a regression cannot index the machine or touch live shadows.
        if std::env::var_os("SNIPPET_CHECKPOINT_TEST_CHILD").is_none() {
            let tmp = tempfile::tempdir().unwrap();
            let state = tmp.path().join(".snippet");
            std::fs::create_dir(&state).unwrap();
            std::os::unix::fs::symlink(&state, tmp.path().join("alias")).unwrap();
            let status = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", std::thread::current().name().unwrap()])
                .env("SNIPPET_CHECKPOINT_TEST_CHILD", "1")
                .env("HOME", tmp.path())
                .env("PATH", tmp.path())
                .env_remove(crate::scratch::SHADOW_DIR_ENV)
                .status()
                .unwrap();
            assert!(status.success());
            assert!(!state.join("shadows").exists());
            return;
        }
        let alias = std::env::home_dir().unwrap().join("alias");
        for result in [
            snapshot_diagnostic(&alias, "unsafe"),
            tree_snapshot(&alias),
            restore(&alias, "abc").map(|_| String::new()),
        ] {
            assert!(result.unwrap_err().contains("unsafe workspace"));
        }
    }
}

#[cfg(test)]
mod numstat_tests {
    use super::*;

    #[test]
    fn parses_numstat_including_binary_and_spaces() {
        let out = "3\t1\tsrc/a.rs\n-\t-\timg/logo.png\n0\t7\tdir/with space.txt";
        assert_eq!(
            parse_numstat(out),
            vec![
                ("src/a.rs".to_string(), 3, 1),
                ("img/logo.png".to_string(), 0, 0),
                ("dir/with space.txt".to_string(), 0, 7),
            ]
        );
        assert!(parse_numstat("").is_empty());
    }

    #[test]
    fn tree_snapshots_diff_real_changes() {
        if !git_available() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.txt"), "one\n").unwrap();
        let start = tree_snapshot(dir.path()).unwrap();
        std::fs::write(dir.path().join("a.txt"), "one\ntwo\nthree\n").unwrap();
        std::fs::write(dir.path().join("new.txt"), "x\n").unwrap();
        let end = tree_snapshot(dir.path()).unwrap();
        let mut got = numstat(dir.path(), &start, &end).unwrap();
        got.sort();
        assert_eq!(
            got,
            vec![("a.txt".to_string(), 2, 0), ("new.txt".to_string(), 1, 0)]
        );
        assert!(numstat(dir.path(), &end, &end).unwrap().is_empty());
        let _ = std::fs::remove_dir_all(shadow_dir(dir.path()));
    }

    #[test]
    fn a_nested_repo_without_commits_does_not_stop_snapshots() {
        if !git_available() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.txt"), "one\n").unwrap();
        let nested = dir.path().join("fresh-repo");
        std::fs::create_dir(&nested).unwrap();
        std::fs::write(nested.join("x.txt"), "x\n").unwrap();
        assert!(
            Command::new("git")
                .arg("init")
                .arg("-q")
                .current_dir(&nested)
                .status()
                .unwrap()
                .success()
        );
        let first = snapshot_diagnostic(dir.path(), "first")
            .expect("snapshot survives an unborn nested repo");
        std::fs::write(dir.path().join("a.txt"), "one\ntwo\n").unwrap();
        let second = snapshot_diagnostic(dir.path(), "second").unwrap();
        let got = numstat(dir.path(), &first, &second).unwrap();
        assert_eq!(got, vec![("a.txt".to_string(), 1, 0)]);
        assert_eq!(
            unborn_repos("error: 'llm-rust/' does not have a commit checked out"),
            vec!["llm-rust"]
        );
        let _ = std::fs::remove_dir_all(shadow_dir(dir.path()));
    }

    #[test]
    fn summary_totals_cover_every_file() {
        let (top, total, add, del) = summarize_numstat(
            vec![("a".into(), 1, 1), ("b".into(), 5, 0), ("c".into(), 0, 3)],
            2,
        )
        .unwrap();
        assert_eq!(
            top.iter().map(|e| e.0.as_str()).collect::<Vec<_>>(),
            ["b", "c"]
        );
        assert_eq!((total, add, del), (3, 6, 4));
        assert!(summarize_numstat(vec![], 2).is_none());
    }
}

#[cfg(test)]
mod sweep_tests {
    use super::*;
    use std::time::{Duration, SystemTime};

    const HOUR: Duration = Duration::from_secs(3600);

    fn fake_shadow(root: &Path, id: &str, owner: Option<&Path>) -> PathBuf {
        let shadow = root.join(format!("{id}.git"));
        std::fs::create_dir_all(shadow.join("refs/snapshots")).unwrap();
        std::fs::write(shadow.join("index"), "x").unwrap();
        if let Some(owner) = owner {
            std::fs::write(
                shadow.join(OWNER_FILE),
                owner.as_os_str().as_encoded_bytes(),
            )
            .unwrap();
        }
        shadow
    }

    #[test]
    fn snapshot_records_its_workspace_owner() {
        if !git_available() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.txt"), "a").unwrap();
        tree_snapshot(dir.path()).unwrap();
        let shadow = shadow_dir(dir.path());
        assert!(shadow.starts_with(crate::scratch::shadow_root()));
        let owner = std::fs::read_to_string(shadow.join(OWNER_FILE)).unwrap();
        assert_eq!(
            Path::new(&owner),
            std::fs::canonicalize(dir.path()).unwrap()
        );
        let _ = std::fs::remove_dir_all(shadow);
    }

    #[test]
    fn sweep_removes_finished_and_idle_shadows_only() {
        let root = tempfile::tempdir().unwrap();
        let live_ws = tempfile::tempdir().unwrap();
        let gone_ws = root.path().join("deleted-workspace");
        let live = fake_shadow(root.path(), "aaaaaaaaaaaaaaaa", Some(live_ws.path()));
        let gone = fake_shadow(root.path(), "bbbbbbbbbbbbbbbb", Some(&gone_ws));
        let unowned = fake_shadow(root.path(), "cccccccccccccccc", None);
        let foreign = root.path().join("not-a-shadow.git");
        std::fs::create_dir(&foreign).unwrap();
        let link = root.path().join("dddddddddddddddd.git");
        std::os::unix::fs::symlink(&live, &link).unwrap();
        let now = SystemTime::now();

        assert_eq!(sweep_shadows(root.path(), now, false), 0);

        assert_eq!(sweep_shadows(root.path(), now + 2 * HOUR, false), 1);
        assert!(!gone.exists());
        assert!(live.exists() && unowned.exists());

        let later = now + crate::scratch::SHADOW_IDLE_TTL + HOUR;
        assert_eq!(sweep_shadows(root.path(), later, false), 2);
        assert!(!live.exists() && !unowned.exists());
        assert!(foreign.exists() && link.symlink_metadata().is_ok());
        assert!(live_ws.path().exists());
    }

    #[test]
    fn sweep_skips_a_shadow_whose_workspace_lock_is_held() {
        let root = tempfile::tempdir().unwrap();
        let gone_ws = root.path().join("held-workspace");
        let shadow = fake_shadow(root.path(), "eeeeeeeeeeeeeeee", Some(&gone_ws));
        let lock = shadow_lock(&gone_ws);
        let guard = lock.lock().unwrap();
        let later = SystemTime::now() + 2 * HOUR;
        assert_eq!(sweep_shadows(root.path(), later, false), 0);
        assert!(shadow.exists());
        drop(guard);
        assert_eq!(sweep_shadows(root.path(), later, false), 1);
    }

    #[test]
    fn legacy_root_shadows_go_after_the_grace_period() {
        let root = tempfile::tempdir().unwrap();
        let ws = tempfile::tempdir().unwrap();
        let shadow = fake_shadow(root.path(), "ffffffffffffffff", Some(ws.path()));
        let now = SystemTime::now();
        assert_eq!(sweep_shadows(root.path(), now, true), 0);
        assert_eq!(sweep_shadows(root.path(), now + 2 * HOUR, true), 1);
        assert!(!shadow.exists());
    }
}

#[cfg(test)]
mod turn_files_tests {
    use super::*;

    #[test]
    fn renames_pair_up_and_letters_say_added_and_deleted() {
        let numstat = "3\t1\tsrc/a.rs\x005\t0\tnew.rs\x000\t4\tgone.rs\x001\t1\t\x00old/name.rs\x00new/name.rs\x00-\t-\tlogo.png\x00";
        let status = "M\x00src/a.rs\x00A\x00new.rs\x00D\x00gone.rs\x00R097\x00old/name.rs\x00new/name.rs\x00A\x00logo.png\x00";
        let files = parse_turn_files(numstat, status);
        assert_eq!(files.len(), 5);
        assert_eq!((files[0].path.as_str(), files[0].status), ("src/a.rs", 'M'));
        assert_eq!(files[1].status, 'A');
        assert_eq!(files[2].status, 'D');
        assert_eq!(files[3].path, "new/name.rs");
        assert_eq!(files[3].from.as_deref(), Some("old/name.rs"));
        assert_eq!(files[3].status, 'R');
        assert_eq!(
            (files[4].add, files[4].del),
            (0, 0),
            "a binary file counts with no lines"
        );
    }

    #[test]
    fn a_turns_files_and_one_files_diff_come_from_the_snapshots() {
        if !git_available() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("keep.txt"), "one\n").unwrap();
        std::fs::write(dir.path().join("old.txt"), "a\nb\nc\nd\ne\n").unwrap();
        let start = tree_snapshot(dir.path()).unwrap();
        std::fs::write(dir.path().join("keep.txt"), "one\ntwo\n").unwrap();
        std::fs::rename(dir.path().join("old.txt"), dir.path().join("moved.txt")).unwrap();
        std::fs::write(dir.path().join("added.txt"), "x\n").unwrap();
        let end = tree_snapshot(dir.path()).unwrap();
        let mut files = turn_files(dir.path(), &start, &end).unwrap();
        files.sort_by(|a, b| a.path.cmp(&b.path));
        let summary: Vec<(String, char)> =
            files.iter().map(|f| (f.path.clone(), f.status)).collect();
        assert_eq!(
            summary,
            vec![
                ("added.txt".into(), 'A'),
                ("keep.txt".into(), 'M'),
                ("moved.txt".into(), 'R')
            ]
        );
        let diff = file_diff(dir.path(), &start, &end, "keep.txt", None).unwrap();
        assert!(diff.contains("+two"));
        assert!(file_diff(dir.path(), "--output=/tmp/x", &end, "keep.txt", None).is_err());
        let _ = std::fs::remove_dir_all(shadow_dir(dir.path()));
    }
}
