//! Daemon-owned scratch storage: checkpoint shadow repos and chat uploads.
//!
//! Both live under `~/.snippet` by default instead of the OS temp dir, which is
//! often a small tmpfs. `SNIPPET_SHADOW_DIR` and `SNIPPET_UPLOAD_DIR` override the
//! locations. Only names this module generates are ever swept.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

pub const SHADOW_DIR_ENV: &str = "SNIPPET_SHADOW_DIR";
pub const UPLOAD_DIR_ENV: &str = "SNIPPET_UPLOAD_DIR";
pub const MIN_FREE_BYTES: u64 = 512 * 1024 * 1024;
pub const UPLOAD_TTL: Duration = Duration::from_secs(7 * 24 * 3600);
pub const SHADOW_IDLE_TTL: Duration = Duration::from_secs(7 * 24 * 3600);
pub const ORPHAN_GRACE: Duration = Duration::from_secs(3600);

fn env_dir(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
}

pub fn shadow_root() -> PathBuf {
    env_dir(SHADOW_DIR_ENV).unwrap_or_else(|| crate::config::snippet_home().join("shadows"))
}

pub fn legacy_shadow_root() -> PathBuf {
    std::env::temp_dir().join("snippet-shadows")
}

pub fn upload_root() -> PathBuf {
    env_dir(UPLOAD_DIR_ENV).unwrap_or_else(|| crate::config::snippet_home().join("uploads"))
}

/// Primary upload root first, then the OS temp fallback; also every root a
/// stored upload path may legitimately sit under.
pub fn upload_roots() -> Vec<PathBuf> {
    dedup(vec![
        upload_root(),
        std::env::temp_dir().join("snippet-uploads"),
    ])
}

fn dedup(roots: Vec<PathBuf>) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = Vec::new();
    for root in roots {
        if !out.contains(&root) {
            out.push(root);
        }
    }
    out
}

/// `(total, available)` bytes of the filesystem holding `path` or its nearest existing ancestor.
pub fn fs_space(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::ffi::OsStrExt;
    let existing = path.ancestors().find(|p| p.exists())?;
    let c = std::ffi::CString::new(existing.as_os_str().as_bytes()).ok()?;
    let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut s) } != 0 {
        return None;
    }
    let frsize = s.f_frsize as u64;
    Some((s.f_blocks as u64 * frsize, s.f_bavail as u64 * frsize))
}

pub fn human_bytes(n: u64) -> String {
    const UNITS: [&str; 4] = ["B", "KiB", "MiB", "GiB"];
    let mut v = n as f64;
    let mut unit = 0;
    while v >= 1024.0 && unit < UNITS.len() - 1 {
        v /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{n} B")
    } else {
        format!("{v:.1} {}", UNITS[unit])
    }
}

pub fn is_no_space(error: &std::io::Error) -> bool {
    matches!(error.raw_os_error(), Some(libc::ENOSPC | libc::EDQUOT))
}

/// Fails with a clear message when the filesystem under `root` has less than `reserve` free.
pub fn ensure_room(root: &Path, need: u64, reserve: u64, env: &str) -> Result<(), String> {
    match fs_space(root) {
        Some((_, avail)) if avail < need.saturating_add(reserve) => Err(format!(
            "{} has only {} free (needs {} plus {} headroom); free disk space or set {env} to another directory",
            root.display(),
            human_bytes(avail),
            human_bytes(need),
            human_bytes(reserve),
        )),
        _ => Ok(()),
    }
}

/// Write a file that must not exist yet; on failure the partial file is removed.
pub fn write_new(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)?;
    let written = file.write_all(bytes).and_then(|_| file.sync_all());
    if written.is_err() {
        drop(file);
        let _ = std::fs::remove_file(path);
    }
    written
}

fn set_private_dir(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700));
}

#[derive(Debug)]
pub struct StoreError {
    pub no_space: bool,
    pub message: String,
}

pub fn store_upload(bytes: &[u8], ext: &str) -> Result<PathBuf, StoreError> {
    store_upload_in(&upload_roots(), bytes, ext, MIN_FREE_BYTES)
}

fn store_upload_in(
    roots: &[PathBuf],
    bytes: &[u8],
    ext: &str,
    reserve: u64,
) -> Result<PathBuf, StoreError> {
    let mut failures = Vec::new();
    let mut no_space = false;
    for (i, root) in roots.iter().enumerate() {
        match try_store(root, bytes, ext, reserve) {
            Ok(path) => {
                if i > 0 {
                    eprintln!(
                        "[snippet] upload stored in fallback {} ({})",
                        root.display(),
                        failures.join("; ")
                    );
                }
                return Ok(path);
            }
            Err((full, message)) => {
                no_space |= full;
                failures.push(message);
            }
        }
    }
    Err(StoreError {
        no_space,
        message: format!(
            "upload could not be stored: {}. Free disk space or set {UPLOAD_DIR_ENV} to a writable directory.",
            failures.join("; ")
        ),
    })
}

fn try_store(
    root: &Path,
    bytes: &[u8],
    ext: &str,
    reserve: u64,
) -> Result<PathBuf, (bool, String)> {
    let fail = |e: std::io::Error| (is_no_space(&e), format!("{}: {e}", root.display()));
    if !root.exists() {
        std::fs::create_dir_all(root).map_err(fail)?;
        set_private_dir(root);
    }
    ensure_room(root, bytes.len() as u64, reserve, UPLOAD_DIR_ENV).map_err(|m| (true, m))?;
    let path = root.join(format!("{}.{ext}", uuid::Uuid::new_v4().simple()));
    write_new(&path, bytes).map_err(fail)?;
    Ok(path)
}

pub(crate) fn is_upload_name(name: &str) -> bool {
    let Some((stem, ext)) = name.split_once('.') else {
        return false;
    };
    stem.len() == 32
        && stem.bytes().all(|b| b.is_ascii_hexdigit())
        && (1..=5).contains(&ext.len())
        && ext.bytes().all(|b| b.is_ascii_alphanumeric())
}

pub const MAX_UPLOAD_FILE_BYTES: usize = 1024 * 1024 * 1024;

pub(crate) fn upload_ext<'a>(name: Option<&'a str>, fallback: &'a str) -> &'a str {
    name.and_then(|name| Path::new(name).extension())
        .and_then(|ext| ext.to_str())
        .filter(|ext| {
            (1..=5).contains(&ext.len()) && ext.bytes().all(|b| b.is_ascii_alphanumeric())
        })
        .unwrap_or(fallback)
}

/// The name clients use for a stored upload, so a send never carries a path.
pub fn upload_ref(path: &Path) -> Option<String> {
    let name = path.file_name()?.to_str()?;
    (is_upload_name(name) && upload_roots().iter().any(|root| path == root.join(name)))
        .then(|| format!("upload:{name}"))
}

/// Open the upload behind a ref's name, refusing links and anything we did not store.
pub(crate) fn open_upload(name: &str) -> Option<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    if !is_upload_name(name) {
        return None;
    }
    upload_roots().iter().find_map(|root| {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(root.join(name))
            .ok()?;
        file.metadata().ok()?.is_file().then_some(file)
    })
}

fn owned_by_us(meta: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    meta.uid() == unsafe { libc::getuid() }
}

fn older_than(meta_time: Option<SystemTime>, now: SystemTime, ttl: Duration) -> bool {
    meta_time
        .and_then(|t| now.duration_since(t).ok())
        .is_some_and(|age| age > ttl)
}

/// Remove generated upload files under `root` not modified within `ttl`.
pub fn sweep_uploads(root: &Path, now: SystemTime, ttl: Duration) -> usize {
    let Ok(entries) = std::fs::read_dir(root) else {
        return 0;
    };
    let mut removed = 0;
    for entry in entries.flatten() {
        let Ok(meta) = std::fs::symlink_metadata(entry.path()) else {
            continue;
        };
        let name = entry.file_name();
        if meta.file_type().is_file()
            && owned_by_us(&meta)
            && name.to_str().is_some_and(is_upload_name)
            && older_than(meta.modified().ok(), now, ttl)
            && std::fs::remove_file(entry.path()).is_ok()
        {
            removed += 1;
        }
    }
    removed
}

pub fn is_shadow_name(name: &str) -> bool {
    name.strip_suffix(".git")
        .is_some_and(|id| id.len() == 16 && id.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// Shadow repos to remove under `root`: generated names owned by this user, never symlinks.
pub fn shadow_candidates(root: &Path) -> Vec<(PathBuf, std::fs::Metadata)> {
    let Ok(entries) = std::fs::read_dir(root) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter(|e| e.file_name().to_str().is_some_and(is_shadow_name))
        .filter_map(|e| {
            let meta = std::fs::symlink_metadata(e.path()).ok()?;
            (meta.file_type().is_dir() && owned_by_us(&meta)).then(|| (e.path(), meta))
        })
        .collect()
}

static SWEEPING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// One pass over every scratch root. Blocking; skipped if a pass is already running.
pub fn sweep_all() {
    use std::sync::atomic::Ordering;
    if SWEEPING.swap(true, Ordering::AcqRel) {
        return;
    }
    let now = SystemTime::now();
    crate::output_handles::sweep_expired();
    let primary = shadow_root();
    let mut shadows = crate::checkpoint::sweep_shadows(&primary, now, false);
    let legacy = legacy_shadow_root();
    if legacy != primary {
        shadows += crate::checkpoint::sweep_shadows(&legacy, now, true);
    }
    let uploads: usize = upload_roots()
        .iter()
        .map(|root| sweep_uploads(root, now, UPLOAD_TTL))
        .sum();
    if shadows + uploads > 0 {
        eprintln!("[snippet] scratch sweep removed {shadows} shadow repos, {uploads} uploads");
    }
    SWEEPING.store(false, Ordering::Release);
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: Duration = Duration::from_secs(24 * 3600);

    #[test]
    fn defaults_live_under_snippet_home() {
        if std::env::var_os(UPLOAD_DIR_ENV).is_none() {
            assert_eq!(upload_root(), crate::config::snippet_home().join("uploads"));
            assert_eq!(upload_roots()[0], upload_root());
        }
        if std::env::var_os(SHADOW_DIR_ENV).is_none() {
            assert_eq!(shadow_root(), crate::config::snippet_home().join("shadows"));
        }
    }

    #[test]
    fn upload_falls_back_when_primary_is_unwritable_and_reports_every_failure() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let locked = dir.path().join("locked");
        std::fs::create_dir(&locked).unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o500)).unwrap();
        let primary = locked.join("uploads");
        let fallback = dir.path().join("fallback");
        let roots = vec![primary.clone(), fallback.clone()];
        if std::fs::create_dir(&primary).is_ok() {
            return;
        }
        let path = store_upload_in(&roots, b"hello", "txt", 0).unwrap();
        assert!(path.starts_with(&fallback));
        assert_eq!(std::fs::read(&path).unwrap(), b"hello");

        let err = store_upload_in(&roots, b"hello", "txt", u64::MAX / 2).unwrap_err();
        assert!(err.no_space);
        assert!(
            err.message.contains(&primary.display().to_string()),
            "{}",
            err.message
        );
        assert!(
            err.message.contains(&fallback.display().to_string()),
            "{}",
            err.message
        );
        assert!(err.message.contains(UPLOAD_DIR_ENV));
        assert_eq!(std::fs::read_dir(&fallback).unwrap().count(), 1);
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    #[test]
    fn upload_sweep_removes_only_stale_generated_files() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let generated = store_upload_in(&[root.to_path_buf()], b"x", "png", 0).unwrap();
        let user = root.join("notes.txt");
        std::fs::write(&user, "mine").unwrap();
        let sub = root.join(format!("{}.dir", "a".repeat(32)));
        std::fs::create_dir(&sub).unwrap();
        let link = root.join(format!("{}.lnk", "b".repeat(32)));
        std::os::unix::fs::symlink(&user, &link).unwrap();

        assert_eq!(sweep_uploads(root, SystemTime::now(), UPLOAD_TTL), 0);
        assert!(generated.exists());

        let later = SystemTime::now() + UPLOAD_TTL + DAY;
        assert_eq!(sweep_uploads(root, later, UPLOAD_TTL), 1);
        assert!(!generated.exists());
        assert!(user.exists() && sub.exists() && link.symlink_metadata().is_ok());
    }

    #[test]
    fn write_new_never_overwrites() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a");
        std::fs::write(&path, "keep").unwrap();
        assert!(write_new(&path, b"new").is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "keep");
    }

    #[test]
    fn room_check_names_location_and_override() {
        let dir = tempfile::tempdir().unwrap();
        assert!(ensure_room(dir.path(), 1, 0, SHADOW_DIR_ENV).is_ok());
        let err = ensure_room(
            &dir.path().join("missing/child"),
            1,
            u64::MAX / 2,
            SHADOW_DIR_ENV,
        )
        .unwrap_err();
        assert!(
            err.contains(SHADOW_DIR_ENV) && err.contains("free"),
            "{err}"
        );
    }
}
