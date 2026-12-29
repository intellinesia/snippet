//! Immutable, expiring output objects for oversized tool results.
//!
//! The terminal preview of a large result is deliberately lossy. This module keeps the
//! bytes that were clipped as one immutable object long enough for the owning session
//! (or the parent of a lane) to read exact byte ranges without rerunning the command.
//! Objects are written only when a preview is clipped, so this does not add retention
//! for ordinary small outputs. Before this change the compatibility log was written
//! for every shell command and never expired; the handle store is stricter: objects
//! are private to the workspace owner, expire after a fixed TTL, and are evicted
//! oldest-first when the workspace cap is reached.
//!
//! Security tradeoff: shell bytes are stored exactly as the process wrote them. That
//! is required for trustworthy byte-range reads, but output can contain anything the
//! command printed, including a secret the command itself exposed. The harness still
//! applies its best-effort Vault scrubbing to tool results and range reads, but it
//! cannot rewrite these immutable bytes without making the handle dishonest. Retention is
//! therefore limited to clipped output, bounded in time and total size, and stored with
//! owner-only filesystem permissions. Session authorization is enforced at the
//! service/tool boundary; it is not a sandbox against shell commands running as the
//! same operating-system user, which already have filesystem access by design.
//! Operators who cannot accept any raw shell-output retention should treat this
//! feature as part of the existing shell log surface. Default bounds are 24 hours,
//! 64 MiB per object, 256 MiB retained per workspace, and 64 KiB per range read.
//! Reads expire immediately at TTL. Physical removal runs on daemon startup and
//! every ten minutes, not while offline. Moved or inaccessible stores require
//! operator cleanup. The private registry records canonical workspace paths only.

use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::tools::ToolContext;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;

pub const OUTPUT_TTL_SECS: i64 = 24 * 60 * 60;
pub const MAX_OUTPUT_OBJECT_BYTES: u64 = 64 * 1024 * 1024;
pub const MAX_OUTPUT_RETAINED_BYTES: u64 = 256 * 1024 * 1024;
pub const MAX_RANGE_BYTES: usize = 64 * 1024;

const SCHEMA_VERSION: u32 = 1;
const COMBINED_STREAM: &str = "combined";

/// Serializes retention accounting inside this process; Unix platforms also hold a
/// kernel lock file so separate Snippet processes cannot all pass the cap check
/// before any of them finishes writing.
static OUTPUT_WRITE_LOCK: Mutex<()> = Mutex::new(());

struct OutputWriteGuard {
    _process: std::sync::MutexGuard<'static, ()>,
    #[cfg(unix)]
    file: std::fs::File,
}

#[cfg(unix)]
impl Drop for OutputWriteGuard {
    fn drop(&mut self) {
        use std::os::unix::io::AsRawFd;
        let _ = unsafe { libc::flock(self.file.as_raw_fd(), libc::LOCK_UN) };
    }
}

fn output_lock(workspace: &Path, writing: bool) -> std::io::Result<OutputWriteGuard> {
    let process = OUTPUT_WRITE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    #[cfg(unix)]
    {
        use std::os::unix::{fs::OpenOptionsExt, io::AsRawFd};

        let root = output_root(workspace);
        if writing {
            std::fs::create_dir_all(&root)?;
            make_private_dir(&root);
        }
        let lock_path = root.join(".write.lock");
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(writing)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&lock_path)?;
        if writing {
            make_private(&lock_path, false);
        }
        let flags = if writing {
            libc::LOCK_EX
        } else {
            libc::LOCK_EX | libc::LOCK_NB
        };
        if unsafe { libc::flock(file.as_raw_fd(), flags) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(OutputWriteGuard {
            _process: process,
            file,
        })
    }
    #[cfg(not(unix))]
    {
        let _ = workspace;
        Ok(OutputWriteGuard { _process: process })
    }
}

#[derive(Clone, Debug)]
pub struct OutputLimits {
    pub ttl_secs: i64,
    pub max_object_bytes: u64,
    pub max_retained_bytes: u64,
}

impl Default for OutputLimits {
    fn default() -> Self {
        Self {
            ttl_secs: OUTPUT_TTL_SECS,
            max_object_bytes: MAX_OUTPUT_OBJECT_BYTES,
            max_retained_bytes: MAX_OUTPUT_RETAINED_BYTES,
        }
    }
}

#[derive(Debug, Error)]
pub enum OutputError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid output handle `{0}`")]
    InvalidHandle(String),
    #[error("output handle `{0}` was not found")]
    NotFound(String),
    #[error("output handle `{0}` expired")]
    Expired(String),
    #[error("output handle `{0}` is not available to this session")]
    Unauthorized(String),
    #[error("output handle `{handle}` has no stream `{stream}`")]
    UnknownStream { handle: String, stream: String },
    #[error("output handle `{0}` is missing or no longer matches its immutable metadata")]
    Modified(String),
    #[error("output object is too large to retain ({bytes} bytes; limit {limit} bytes)")]
    TooLarge { bytes: u64, limit: u64 },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct StreamMeta {
    pub byte_length: u64,
    pub object_offset: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line_count: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OutputMeta {
    pub schema_version: u32,
    pub id: String,
    pub kind: String,
    /// Primary creator scope. `readers` is the authorization list; owner is kept
    /// separately for diagnostics and future ownership decisions.
    pub owner: String,
    pub readers: Vec<String>,
    pub created_at: String,
    pub expires_at: String,
    pub ttl_seconds: i64,
    /// Sum of the semantic stream bytes (the `combined` pseudo-stream is not counted).
    pub byte_length: u64,
    /// Exact immutable object file length, including compatibility headers.
    pub object_bytes: u64,
    /// File name inside the handle directory. Never a path supplied by a caller.
    pub object_file: String,
    pub streams: BTreeMap<String, StreamMeta>,
    pub save_status: String,
    pub immutable: bool,
    #[serde(default)]
    pub source: Value,
}

#[derive(Debug)]
pub struct SavedOutput {
    pub meta: OutputMeta,
    pub path: PathBuf,
    pub relative_path: String,
}

impl SavedOutput {
    /// Public handle summary embedded in tool results. Offsets exposed to callers are
    /// stream-relative; object offsets stay internal so the on-disk envelope can change.
    pub fn summary(&self, preview: Option<Value>) -> Value {
        let streams: Vec<Value> = self
            .meta
            .streams
            .iter()
            .filter(|(name, _)| name.as_str() != COMBINED_STREAM)
            .map(|(name, meta)| {
                let mut stream = json!({
                    "name": name,
                    "byte_length": meta.byte_length,
                });
                if let Some(lines) = meta.line_count {
                    stream["line_count"] = json!(lines);
                }
                stream
            })
            .collect();
        let mut out = json!({
            "id": self.meta.id,
            "kind": self.meta.kind,
            "byte_length": self.meta.byte_length,
            "object_bytes": self.meta.object_bytes,
            "streams": streams,
            "created_at": self.meta.created_at,
            "expires_at": self.meta.expires_at,
            "ttl_seconds": self.meta.ttl_seconds,
            "save_status": self.meta.save_status,
            "write_complete": true,
            "immutable": true,
            "encoding": "raw-bytes",
            "retention": {
                "policy": "ttl_then_oldest_first_cap",
                "max_workspace_bytes": MAX_OUTPUT_RETAINED_BYTES,
            },
            "read": {
                "tool": "read_output",
                "max_bytes": MAX_RANGE_BYTES,
                "offsets": "stream-relative bytes",
            },
        });
        if let Some(preview) = preview {
            out["preview"] = preview;
        }
        out
    }
}

#[derive(Debug)]
pub struct RangeRead {
    pub handle: String,
    pub stream: String,
    pub offset: u64,
    pub end_offset: u64,
    pub stream_byte_length: u64,
    pub bytes: Vec<u8>,
    pub truncated: bool,
    /// `bytes` carries markers in place of vault values, so it is not byte-exact.
    pub redacted: bool,
    pub expires_at: String,
}

fn session_identity(session: &str) -> Option<String> {
    (!session.trim().is_empty()).then(|| format!("session:{session}"))
}

fn caller_identity(ctx: &ToolContext) -> Option<String> {
    match ctx.lane_origin() {
        Some((parent, lane)) if !parent.trim().is_empty() && !lane.trim().is_empty() => {
            Some(format!("lane:{}:{parent}:{lane}", parent.len()))
        }
        Some(_) => None,
        None => session_identity(crate::bg::session_key(ctx)),
    }
}

// Delegation grants the parent access to lane output, never the reverse.
pub fn stored_readers(ctx: &ToolContext) -> Vec<String> {
    let Some(caller) = caller_identity(ctx) else {
        return Vec::new();
    };
    let mut readers = vec![caller];
    if let Some((parent, _)) = ctx.lane_origin()
        && let Some(reader) = session_identity(parent)
    {
        readers.push(reader);
    }
    readers
}

pub fn output_root(workspace: &Path) -> PathBuf {
    workspace.join(".snippet").join("scratch").join("output")
}

fn valid_handle_id(id: &str) -> bool {
    id.strip_prefix("out_")
        .is_some_and(|suffix| suffix.len() == 16 && suffix.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn valid_object_file(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 120
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        && !name.starts_with('.')
}

fn private_file(path: &Path) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

fn make_private(path: &Path, readonly: bool) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = if readonly { 0o400 } else { 0o600 };
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode));
    }
}

fn make_private_dir(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700));
    }
}

fn tmp_path(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(format!(
        ".{}.tmp",
        &uuid::Uuid::new_v4().simple().to_string()[..8]
    ));
    path.with_file_name(name)
}

fn atomic_write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = tmp_path(path);
    let written = (|| {
        let mut file = private_file(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp, path)?;
        make_private(path, true);
        Ok(())
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    written
}

fn format_time(value: chrono::DateTime<chrono::Utc>) -> String {
    value.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
}

fn parse_time(value: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|t| t.with_timezone(&chrono::Utc))
}

fn expired(meta: &OutputMeta, now: chrono::DateTime<chrono::Utc>) -> bool {
    parse_time(&meta.expires_at).is_none_or(|expires| expires <= now)
}

fn immediate_dir_size(path: &Path) -> std::io::Result<u64> {
    let entries = match std::fs::read_dir(path) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error),
    };
    let mut total = 0u64;
    for entry in entries {
        let meta = entry?.metadata()?;
        if meta.is_file() {
            total = total.saturating_add(meta.len());
        }
    }
    Ok(total)
}

struct RetainedEntry {
    dir: PathBuf,
    bytes: u64,
    created_at: String,
    malformed: bool,
}

const META_LIMIT: u64 = 256 * 1024;

fn read_small(path: &Path, limit: u64) -> std::io::Result<Vec<u8>> {
    let meta = path.symlink_metadata()?;
    if !meta.is_file() || meta.len() > limit {
        return Err(std::io::ErrorKind::InvalidData.into());
    }
    let mut data = Vec::new();
    std::fs::File::open(path)?
        .take(limit)
        .read_to_end(&mut data)?;
    Ok(data)
}

fn registry() -> PathBuf {
    crate::config::snippet_home().join("output-stores")
}

fn registration_name(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}.json", Sha256::digest(bytes))
}

// Publish the pointer before any raw bytes so a restart cannot strand a partial save.
fn register_store(index: &Path, workspace: &Path) -> std::io::Result<()> {
    let workspace = workspace.canonicalize()?;
    let root = output_root(&workspace);
    if root.canonicalize()? != root {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    let bytes = serde_json::to_vec(&workspace)?;
    if bytes.len() as u64 > META_LIMIT {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    std::fs::create_dir_all(index)?;
    make_private_dir(index);
    let path = index.join(registration_name(&bytes));
    if read_small(&path, META_LIMIT).is_ok_and(|data| data == bytes) {
        return Ok(());
    }
    atomic_write_private(&path, &bytes)?;
    #[cfg(unix)]
    std::fs::File::open(index)?.sync_all()?;
    Ok(())
}

fn sweep_store(path: &Path, now: chrono::DateTime<chrono::Utc>) -> std::io::Result<()> {
    let bytes = read_small(path, META_LIMIT)?;
    if path.file_name() != Some(std::ffi::OsStr::new(&registration_name(&bytes))) {
        return Ok(());
    }
    let workspace: PathBuf = serde_json::from_slice(&bytes)?;
    let root = output_root(&workspace);
    if !root.try_exists()? {
        // Keep the pointer while a workspace volume is offline.
        return Ok(());
    }
    if root.canonicalize()? != root {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    let _guard = output_lock(&workspace, false)?;
    if scan_retained(&root, now, OUTPUT_TTL_SECS)?.is_empty() {
        std::fs::remove_file(path)?;
    }
    Ok(())
}

pub(crate) fn sweep_expired() {
    let now = chrono::Utc::now();
    let entries = match std::fs::read_dir(registry()) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return,
        Err(err) => {
            eprintln!("[snippet] output registry: {err}");
            return;
        }
    };
    for entry in entries.flatten() {
        if entry.path().extension().is_some_and(|ext| ext == "json")
            && let Err(err) = sweep_store(&entry.path(), now)
        {
            eprintln!("[snippet] output expiry sweep: {err}");
        }
    }
}

fn scan_retained(
    root: &Path,
    now: chrono::DateTime<chrono::Utc>,
    ttl_secs: i64,
) -> std::io::Result<Vec<RetainedEntry>> {
    let mut retained = Vec::new();
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(retained),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let entry = entry?;
        let dir = entry.path();
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let is_handle_dir = dir
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(valid_handle_id);
        if !is_handle_dir {
            continue;
        }
        let meta_path = dir.join("meta.json");
        let parsed = read_small(&meta_path, META_LIMIT)
            .ok()
            .and_then(|text| serde_json::from_slice::<OutputMeta>(&text).ok());
        if let Some(meta) = parsed {
            if expired(&meta, now) {
                std::fs::remove_dir_all(&dir)?;
                continue;
            }
            retained.push(RetainedEntry {
                bytes: meta.object_bytes.max(immediate_dir_size(&dir)?),
                created_at: meta.created_at,
                malformed: false,
                dir,
            });
        } else {
            // A partial or corrupt handle cannot be read. Keep it only inside the same
            // TTL window, then count it toward the cap and evict it before valid data.
            let modified = chrono::DateTime::<chrono::Utc>::from(entry.metadata()?.modified()?);
            if (now - modified).num_seconds() >= ttl_secs {
                std::fs::remove_dir_all(&dir)?;
                continue;
            }
            retained.push(RetainedEntry {
                bytes: immediate_dir_size(&dir)?,
                created_at: String::new(),
                malformed: true,
                dir,
            });
        }
    }
    Ok(retained)
}

/// Make room for `incoming` bytes. Failure to clean or evict is returned as a write
/// failure rather than allowing silently unbounded growth.
fn prepare_retention(
    workspace: &Path,
    incoming: u64,
    limits: &OutputLimits,
) -> Result<(), OutputError> {
    if incoming > limits.max_object_bytes {
        return Err(OutputError::TooLarge {
            bytes: incoming,
            limit: limits.max_object_bytes,
        });
    }
    let root = output_root(workspace);
    std::fs::create_dir_all(&root)?;
    make_private_dir(&root);
    register_store(&registry(), workspace)?;
    let now = chrono::Utc::now();
    let mut retained = scan_retained(&root, now, limits.ttl_secs)?;
    let mut total = retained
        .iter()
        .fold(0u64, |total, entry| total.saturating_add(entry.bytes));
    if total.saturating_add(incoming) <= limits.max_retained_bytes {
        return Ok(());
    }
    retained.sort_by(|a, b| {
        b.malformed
            .cmp(&a.malformed)
            .then_with(|| a.created_at.cmp(&b.created_at))
    });
    for entry in retained {
        if total.saturating_add(incoming) <= limits.max_retained_bytes {
            break;
        }
        std::fs::remove_dir_all(&entry.dir)?;
        total = total.saturating_sub(entry.bytes);
    }
    if total.saturating_add(incoming) > limits.max_retained_bytes {
        return Err(OutputError::TooLarge {
            bytes: incoming,
            limit: limits.max_retained_bytes,
        });
    }
    Ok(())
}

fn new_handle_dir(workspace: &Path) -> std::io::Result<(String, PathBuf)> {
    let root = output_root(workspace);
    for _ in 0..16 {
        let id = format!("out_{}", &uuid::Uuid::new_v4().simple().to_string()[..16]);
        let dir = root.join(&id);
        match std::fs::create_dir(&dir) {
            Ok(()) => {
                make_private_dir(&dir);
                return Ok((id, dir));
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "could not allocate an output handle id",
    ))
}

#[allow(clippy::too_many_arguments)]
fn finish_object(
    workspace: &Path,
    dir: &Path,
    id: String,
    kind: &str,
    readers: Vec<String>,
    byte_length: u64,
    object_bytes: u64,
    object_file: &str,
    streams: BTreeMap<String, StreamMeta>,
    source: Value,
    ttl_secs: i64,
) -> Result<SavedOutput, OutputError> {
    let now = chrono::Utc::now();
    let expires = now + chrono::Duration::seconds(ttl_secs);
    let owner = readers
        .first()
        .cloned()
        .unwrap_or_else(|| "unknown".to_string());
    let meta = OutputMeta {
        schema_version: SCHEMA_VERSION,
        id,
        kind: kind.to_string(),
        owner,
        readers,
        created_at: format_time(now),
        expires_at: format_time(expires),
        ttl_seconds: ttl_secs,
        byte_length,
        object_bytes,
        object_file: object_file.to_string(),
        streams,
        save_status: "saved".to_string(),
        immutable: true,
        source,
    };
    let meta_bytes = serde_json::to_vec_pretty(&meta)?;
    if meta_bytes.len() as u64 > META_LIMIT {
        return Err(std::io::Error::from(std::io::ErrorKind::InvalidData).into());
    }
    atomic_write_private(&dir.join("meta.json"), &meta_bytes)?;
    let path = dir.join(object_file);
    let relative_path = path
        .strip_prefix(workspace)
        .unwrap_or(&path)
        .display()
        .to_string();
    Ok(SavedOutput {
        meta,
        path,
        relative_path,
    })
}

fn cleanup_failed_handle(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

/// Store one already-rendered byte payload (used for oversized structured tool results).
pub fn store_bytes_output(
    workspace: &Path,
    readers: Vec<String>,
    kind: &str,
    stream_name: &str,
    bytes: &[u8],
    source: Value,
) -> Result<SavedOutput, OutputError> {
    let _guard = output_lock(workspace, true)?;
    store_bytes_output_with_limits(
        workspace,
        readers,
        kind,
        stream_name,
        bytes,
        source,
        &OutputLimits::default(),
    )
}

fn store_bytes_output_with_limits(
    workspace: &Path,
    readers: Vec<String>,
    kind: &str,
    stream_name: &str,
    bytes: &[u8],
    source: Value,
    limits: &OutputLimits,
) -> Result<SavedOutput, OutputError> {
    let object_bytes = bytes.len() as u64;
    prepare_retention(workspace, object_bytes, limits)?;
    let (id, dir) = new_handle_dir(workspace)?;
    let object_file = if kind == "tool_output" {
        "payload.json"
    } else {
        "payload.bin"
    };
    let result = (|| {
        atomic_write_private(&dir.join(object_file), bytes)?;
        let meta = StreamMeta {
            byte_length: object_bytes,
            object_offset: 0,
            line_count: None,
        };
        let mut streams = BTreeMap::new();
        streams.insert(stream_name.to_string(), meta.clone());
        streams.insert(COMBINED_STREAM.to_string(), meta);
        finish_object(
            workspace,
            &dir,
            id,
            kind,
            readers,
            object_bytes,
            object_bytes,
            object_file,
            streams,
            source,
            limits.ttl_secs,
        )
    })();
    if result.is_err() {
        cleanup_failed_handle(&dir);
    }
    result
}

fn copy_stream(writer: &mut impl Write, path: &Path) -> std::io::Result<u64> {
    let mut input = std::fs::File::open(path)?;
    std::io::copy(&mut input, writer)
}

/// Store shell stdout/stderr as one immutable compatibility log while recording exact
/// stream offsets. The log shape intentionally matches the historical `bash_*.log`
/// envelope, so existing clients and shell-based readers can keep using
/// `saved_output_path`; `read_output` uses the offsets for exact stream-relative reads.
#[allow(clippy::too_many_arguments)]
pub fn store_shell_output(
    workspace: &Path,
    readers: Vec<String>,
    label: Option<&str>,
    command: &str,
    exit_code: Option<i32>,
    success: bool,
    stdout_path: &Path,
    stderr_path: &Path,
    stdout_lines: u64,
    stderr_lines: u64,
) -> Result<SavedOutput, OutputError> {
    let _guard = output_lock(workspace, true)?;
    store_shell_output_with_limits(
        workspace,
        readers,
        label,
        command,
        exit_code,
        success,
        stdout_path,
        stderr_path,
        stdout_lines,
        stderr_lines,
        &OutputLimits::default(),
    )
}

#[allow(clippy::too_many_arguments)]
fn store_shell_output_with_limits(
    workspace: &Path,
    readers: Vec<String>,
    label: Option<&str>,
    command: &str,
    exit_code: Option<i32>,
    success: bool,
    stdout_path: &Path,
    stderr_path: &Path,
    stdout_lines: u64,
    stderr_lines: u64,
    limits: &OutputLimits,
) -> Result<SavedOutput, OutputError> {
    let stdout_len = std::fs::metadata(stdout_path)?.len();
    let stderr_len = std::fs::metadata(stderr_path)?.len();
    let prefix = format!(
        "=== LABEL ===\n{}\n\n=== COMMAND ===\n{}\n\n=== EXIT CODE: {} (success: {}) ===\n\n=== STDOUT ===\n",
        label.unwrap_or(""),
        command,
        exit_code.unwrap_or(-1),
        success,
    );
    let middle = "\n\n=== STDERR ===\n";
    let object_bytes = (prefix.len() as u64)
        .saturating_add(stdout_len)
        .saturating_add(middle.len() as u64)
        .saturating_add(stderr_len);
    prepare_retention(workspace, object_bytes, limits)?;
    let (id, dir) = new_handle_dir(workspace)?;
    let object_file = "combined.log";
    let result = (|| {
        let final_path = dir.join(object_file);
        let tmp = tmp_path(&final_path);
        let written = (|| -> std::io::Result<()> {
            let mut file = private_file(&tmp)?;
            file.write_all(prefix.as_bytes())?;
            let copied_stdout = copy_stream(&mut file, stdout_path)?;
            if copied_stdout != stdout_len {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "stdout capture changed while saving the output object",
                ));
            }
            file.write_all(middle.as_bytes())?;
            let copied_stderr = copy_stream(&mut file, stderr_path)?;
            if copied_stderr != stderr_len {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "stderr capture changed while saving the output object",
                ));
            }
            file.flush()?;
            file.sync_all()?;
            drop(file);
            std::fs::rename(&tmp, &final_path)?;
            make_private(&final_path, true);
            Ok(())
        })();
        if written.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        written?;

        let stdout_offset = prefix.len() as u64;
        let stderr_offset = stdout_offset + stdout_len + middle.len() as u64;
        let mut streams = BTreeMap::new();
        streams.insert(
            "stdout".to_string(),
            StreamMeta {
                byte_length: stdout_len,
                object_offset: stdout_offset,
                line_count: Some(stdout_lines),
            },
        );
        streams.insert(
            "stderr".to_string(),
            StreamMeta {
                byte_length: stderr_len,
                object_offset: stderr_offset,
                line_count: Some(stderr_lines),
            },
        );
        streams.insert(
            COMBINED_STREAM.to_string(),
            StreamMeta {
                byte_length: object_bytes,
                object_offset: 0,
                line_count: None,
            },
        );
        finish_object(
            workspace,
            &dir,
            id,
            "bash",
            readers,
            stdout_len.saturating_add(stderr_len),
            object_bytes,
            object_file,
            streams,
            json!({
                "exit_code": exit_code,
                "success": success,
            }),
            limits.ttl_secs,
        )
    })();
    if result.is_err() {
        cleanup_failed_handle(&dir);
    }
    result
}

fn load_meta(workspace: &Path, id: &str) -> Result<(OutputMeta, PathBuf), OutputError> {
    if !valid_handle_id(id) {
        return Err(OutputError::InvalidHandle(id.to_string()));
    }
    let dir = output_root(workspace).join(id);
    let meta_path = dir.join("meta.json");
    if !meta_path.is_file() {
        return Err(OutputError::NotFound(id.to_string()));
    }
    let text = read_small(&meta_path, META_LIMIT)?;
    let meta: OutputMeta = serde_json::from_slice(&text)?;
    if meta.schema_version != SCHEMA_VERSION
        || meta.id != id
        || !valid_object_file(&meta.object_file)
    {
        return Err(OutputError::Modified(id.to_string()));
    }
    Ok((meta, dir))
}

/// Read at most `max_bytes` (hard-capped at [`MAX_RANGE_BYTES`]) from a stream in an
/// immutable object, vault values redacted. Offsets count stored bytes, not redacted
/// ones. Memory use is proportional to the capped range, never the object.
pub fn read_range_redacted(
    ctx: &ToolContext,
    id: &str,
    stream: Option<&str>,
    offset: u64,
    max_bytes: usize,
    vault: &crate::vault::Vault,
) -> Result<RangeRead, OutputError> {
    let (meta, dir) = load_meta(ctx.workspace_root(), id)?;
    if !caller_identity(ctx).is_some_and(|id| meta.readers.contains(&id)) {
        return Err(OutputError::Unauthorized(id.to_string()));
    }
    if expired(&meta, chrono::Utc::now()) {
        let _ = std::fs::remove_dir_all(&dir);
        return Err(OutputError::Expired(id.to_string()));
    }
    let stream_name = stream
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| {
            if meta.streams.contains_key("stdout") {
                "stdout".to_string()
            } else {
                meta.streams
                    .keys()
                    .find(|name| name.as_str() != COMBINED_STREAM)
                    .cloned()
                    .unwrap_or_else(|| COMBINED_STREAM.to_string())
            }
        });
    let Some(stream_meta) = meta.streams.get(&stream_name) else {
        return Err(OutputError::UnknownStream {
            handle: id.to_string(),
            stream: stream_name,
        });
    };
    let object_path = dir.join(&meta.object_file);
    let actual_len = std::fs::metadata(&object_path)
        .map_err(|_| OutputError::Modified(id.to_string()))?
        .len();
    if actual_len != meta.object_bytes {
        return Err(OutputError::Modified(id.to_string()));
    }
    if stream_meta
        .object_offset
        .checked_add(stream_meta.byte_length)
        .is_none_or(|end| end > meta.object_bytes)
    {
        return Err(OutputError::Modified(id.to_string()));
    }

    let capped = max_bytes.clamp(1, MAX_RANGE_BYTES) as u64;
    if offset >= stream_meta.byte_length {
        return Ok(RangeRead {
            handle: id.to_string(),
            stream: stream_name,
            offset,
            end_offset: offset,
            stream_byte_length: stream_meta.byte_length,
            bytes: Vec::new(),
            truncated: false,
            redacted: false,
            expires_at: meta.expires_at,
        });
    }
    let available = stream_meta.byte_length - offset;
    let wanted = available.min(capped);
    let context = vault.context_len() as u64;
    let lead = offset.min(context);
    let tail = (available - wanted).min(context);
    let object_offset = stream_meta
        .object_offset
        .checked_add(offset - lead)
        .ok_or_else(|| OutputError::Modified(id.to_string()))?;
    let mut file = std::fs::File::open(&object_path)?;
    file.seek(SeekFrom::Start(object_offset))?;
    let mut window = Vec::with_capacity((lead + wanted + tail) as usize);
    file.take(lead + wanted + tail).read_to_end(&mut window)?;
    let start = (lead as usize).min(window.len());
    let end = ((lead + wanted) as usize).min(window.len());
    let end_offset = offset.saturating_add((end - start) as u64);
    let (bytes, redacted) = vault.redact_range(&window, start..end);
    Ok(RangeRead {
        handle: id.to_string(),
        stream: stream_name,
        offset,
        end_offset,
        stream_byte_length: stream_meta.byte_length,
        bytes,
        truncated: end_offset < stream_meta.byte_length,
        redacted,
        expires_at: meta.expires_at,
    })
}

#[cfg(test)]
pub(crate) fn read_range(
    ctx: &ToolContext,
    id: &str,
    stream: Option<&str>,
    offset: u64,
    max_bytes: usize,
) -> Result<RangeRead, OutputError> {
    let vault = crate::vault::Vault::default();
    read_range_redacted(ctx, id, stream, offset, max_bytes, &vault)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn readers() -> Vec<String> {
        vec!["session:main".to_string()]
    }

    #[test]
    fn byte_payload_range_reads_are_exact_and_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let mut payload = b"prefix-".to_vec();
        payload.extend_from_slice("é🙂".as_bytes());
        payload.extend_from_slice(&[0xff, 0xfe, b'x']);
        payload.extend_from_slice(b"-suffix");
        let saved = store_bytes_output(
            dir.path(),
            readers(),
            "tool_output",
            "payload",
            &payload,
            json!({"tool":"test"}),
        )
        .unwrap();
        assert_eq!(saved.meta.byte_length, payload.len() as u64);
        assert_eq!(saved.meta.save_status, "saved");

        let start = 7u64;
        let read = read_range(
            &ToolContext::new(dir.path()).unwrap(),
            &saved.meta.id,
            Some("payload"),
            start,
            5,
        )
        .unwrap();
        assert_eq!(read.bytes, &payload[start as usize..12]);
        assert_eq!(read.end_offset, 12);
        assert!(read.truncated);

        let end = read_range(
            &ToolContext::new(dir.path()).unwrap(),
            &saved.meta.id,
            Some("payload"),
            payload.len() as u64,
            5,
        )
        .unwrap();
        assert!(end.bytes.is_empty());
        assert!(!end.truncated);
        let beyond = read_range(
            &ToolContext::new(dir.path()).unwrap(),
            &saved.meta.id,
            Some("payload"),
            payload.len() as u64 + 100,
            5,
        )
        .unwrap();
        assert!(beyond.bytes.is_empty());
        let max_offset = read_range(
            &ToolContext::new(dir.path()).unwrap(),
            &saved.meta.id,
            Some("payload"),
            u64::MAX,
            5,
        )
        .unwrap();
        assert!(max_offset.bytes.is_empty());
        assert!(!max_offset.truncated);
    }

    #[test]
    fn lane_grants_are_one_way_and_parent_qualified() {
        let dir = tempfile::tempdir().unwrap();
        let parent = ToolContext::new(dir.path())
            .unwrap()
            .with_durable_session_id("parent");
        let lane = |session: &str, id: &str| parent.clone().with_lane_origin(session, id);
        let a = lane("parent", "lane-a");
        let b = lane("parent", "lane-b");
        let save = |ctx| {
            store_bytes_output(
                dir.path(),
                stored_readers(ctx),
                "tool_output",
                "payload",
                b"private",
                json!({}),
            )
            .unwrap()
            .meta
            .id
        };
        let child_output = save(&a);
        let parent_output = save(&parent);
        let read = |ctx: &ToolContext, id: &str| read_range(ctx, id, Some("payload"), 0, 7);
        for ctx in [&a, &parent] {
            assert_eq!(read(ctx, &child_output).unwrap().bytes, b"private");
        }
        for ctx in [
            &b,
            &lane("other", "lane-a"),
            &lane("parent", ""),
            &ToolContext::with_owner(dir.path(), "lane-a").unwrap(),
        ] {
            assert!(matches!(
                read(ctx, &child_output),
                Err(OutputError::Unauthorized(_))
            ));
        }
        assert!(matches!(
            read(&a, &parent_output),
            Err(OutputError::Unauthorized(_))
        ));
    }

    #[test]
    fn shell_object_preserves_the_legacy_log_envelope_and_stream_offsets() {
        let dir = tempfile::tempdir().unwrap();
        let stdout_path = dir.path().join("stdout.bin");
        let stderr_path = dir.path().join("stderr.bin");
        std::fs::write(&stdout_path, b"out-one\nout-two\n").unwrap();
        std::fs::write(&stderr_path, b"err-one\n").unwrap();
        let saved = store_shell_output(
            dir.path(),
            readers(),
            Some("label"),
            "echo hi",
            Some(0),
            true,
            &stdout_path,
            &stderr_path,
            2,
            1,
        )
        .unwrap();
        let object = std::fs::read(&saved.path).unwrap();
        let expected = b"=== LABEL ===\nlabel\n\n=== COMMAND ===\necho hi\n\n=== EXIT CODE: 0 (success: true) ===\n\n=== STDOUT ===\nout-one\nout-two\n\n\n=== STDERR ===\nerr-one\n";
        assert_eq!(object, expected);
        let stdout = &saved.meta.streams["stdout"];
        let stderr = &saved.meta.streams["stderr"];
        let stdout_start = stdout.object_offset as usize;
        let stderr_start = stderr.object_offset as usize;
        assert_eq!(
            &object[stdout_start..stdout_start + stdout.byte_length as usize],
            b"out-one\nout-two\n"
        );
        assert_eq!(
            &object[stderr_start..stderr_start + stderr.byte_length as usize],
            b"err-one\n"
        );
    }

    #[test]
    fn small_pages_cannot_be_joined_back_into_a_secret() {
        let secret = "synthetic-secret-1234";
        let vault = crate::vault::Vault::test_with_secrets(&[("KEY", secret), ("PIN", "q7#z")]);
        let dir = tempfile::tempdir().unwrap();
        let stdout_path = dir.path().join("stdout.bin");
        let stderr_path = dir.path().join("stderr.bin");
        let out_raw = [b"out \xff ", secret.as_bytes(), b" q7#z end\n"].concat();
        let err_raw = format!("err {secret}\n");
        std::fs::write(&stdout_path, &out_raw).unwrap();
        std::fs::write(&stderr_path, &err_raw).unwrap();
        let saved = store_shell_output(
            dir.path(),
            readers(),
            None,
            "x",
            Some(0),
            true,
            &stdout_path,
            &stderr_path,
            1,
            1,
        )
        .unwrap();
        let ctx = ToolContext::new(dir.path()).unwrap();
        for stream in ["stdout", "stderr", "combined"] {
            for page in [1usize, 3, 7, 13, 4096] {
                let mut joined = Vec::new();
                let mut offset = 0;
                loop {
                    let read = read_range_redacted(
                        &ctx,
                        &saved.meta.id,
                        Some(stream),
                        offset,
                        page,
                        &vault,
                    )
                    .unwrap();
                    joined.extend_from_slice(&read.bytes);
                    offset = read.end_offset;
                    if !read.truncated {
                        assert_eq!(offset, read.stream_byte_length);
                        break;
                    }
                }
                let text = String::from_utf8_lossy(&joined)
                    .replace("[vault:KEY]", "")
                    .replace("[vault:PIN]", "");
                let expected = match stream {
                    "stdout" => "out \u{fffd}   end\n".to_string(),
                    "stderr" => "err \n".to_string(),
                    _ => String::from_utf8_lossy(&std::fs::read(&saved.path).unwrap())
                        .replace(secret, "")
                        .replace("q7#z", ""),
                };
                assert_eq!(text, expected, "{stream} in pages of {page}");
            }
        }
    }

    #[test]
    fn retention_cap_evicts_oldest_and_oversized_writes_fail() {
        let dir = tempfile::tempdir().unwrap();
        let limits = OutputLimits {
            ttl_secs: 3600,
            max_object_bytes: 20,
            max_retained_bytes: 30,
        };
        let first = store_bytes_output_with_limits(
            dir.path(),
            readers(),
            "tool_output",
            "payload",
            b"1234567890",
            json!({}),
            &limits,
        )
        .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(2));
        store_bytes_output_with_limits(
            dir.path(),
            readers(),
            "tool_output",
            "payload",
            b"abcdefghij",
            json!({}),
            &limits,
        )
        .unwrap();
        store_bytes_output_with_limits(
            dir.path(),
            readers(),
            "tool_output",
            "payload",
            b"klmnopqrst",
            json!({}),
            &limits,
        )
        .unwrap();
        let error = read_range(
            &ToolContext::new(dir.path()).unwrap(),
            &first.meta.id,
            Some("payload"),
            0,
            1,
        )
        .unwrap_err();
        assert!(matches!(error, OutputError::NotFound(_)));

        let error = store_bytes_output_with_limits(
            dir.path(),
            readers(),
            "tool_output",
            "payload",
            b"this is too large for the object cap",
            json!({}),
            &limits,
        )
        .unwrap_err();
        assert!(matches!(error, OutputError::TooLarge { .. }));

        let foreign = output_root(dir.path()).join("not-an-output-handle");
        std::fs::create_dir_all(&foreign).unwrap();
        std::fs::write(foreign.join("keep.txt"), b"not service data").unwrap();
        store_bytes_output_with_limits(
            dir.path(),
            readers(),
            "tool_output",
            "payload",
            b"1234567890",
            json!({}),
            &limits,
        )
        .unwrap();
        assert!(foreign.join("keep.txt").is_file());
    }

    #[test]
    fn malformed_or_modified_objects_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let saved = store_bytes_output(
            dir.path(),
            readers(),
            "tool_output",
            "payload",
            b"abcdef",
            json!({}),
        )
        .unwrap();
        // Read-only permissions do not prevent the owner rewriting the file, so make
        // the mutation explicit with permissions first; the service must then refuse it.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&saved.path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        std::fs::write(&saved.path, b"abcdef!").unwrap();
        let error = read_range(
            &ToolContext::new(dir.path()).unwrap(),
            &saved.meta.id,
            Some("payload"),
            0,
            2,
        )
        .unwrap_err();
        assert!(matches!(error, OutputError::Modified(_)));
    }
    #[test]
    fn idle_store_is_reaped_from_durable_registration_without_reads() {
        let dir = tempfile::tempdir().unwrap();
        let saved = store_bytes_output(
            dir.path(),
            readers(),
            "tool_output",
            "payload",
            b"idle",
            json!({}),
        )
        .unwrap();
        let bytes = serde_json::to_vec(&dir.path().canonicalize().unwrap()).unwrap();
        let path = registry().join(registration_name(&bytes));
        let (_, partial) = new_handle_dir(dir.path()).unwrap();
        std::fs::write(partial.join("payload.bin"), b"partial").unwrap();
        std::fs::File::create(partial.join("meta.json"))
            .unwrap()
            .set_len(META_LIMIT + 1)
            .unwrap();
        let expires = parse_time(&saved.meta.expires_at).unwrap();
        let later =
            expires - chrono::Duration::seconds(OUTPUT_TTL_SECS) + chrono::Duration::minutes(5);
        std::fs::File::open(&partial)
            .unwrap()
            .set_modified(later.into())
            .unwrap();
        sweep_store(&path, expires - chrono::Duration::seconds(1)).unwrap();
        assert!(saved.path.exists());
        assert!(path.exists());
        sweep_store(&path, expires).unwrap();
        assert!(!saved.path.parent().unwrap().exists());
        assert!(partial.exists());
        sweep_store(&path, expires + chrono::Duration::minutes(10)).unwrap();
        assert!(!partial.exists());
        assert!(!path.exists());
    }

    #[test]
    fn expired_handles_are_refused_and_removed() {
        let dir = tempfile::tempdir().unwrap();
        let limits = OutputLimits {
            ttl_secs: 0,
            max_object_bytes: 1024,
            max_retained_bytes: 4096,
        };
        let saved = store_bytes_output_with_limits(
            dir.path(),
            readers(),
            "tool_output",
            "payload",
            b"expires",
            json!({}),
            &limits,
        )
        .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(2));
        let error = read_range(
            &ToolContext::new(dir.path()).unwrap(),
            &saved.meta.id,
            Some("payload"),
            0,
            2,
        )
        .unwrap_err();
        assert!(matches!(error, OutputError::Expired(_)));
        assert!(!saved.path.parent().unwrap().exists());
    }
}
