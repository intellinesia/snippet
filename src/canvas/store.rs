//! Persistent per-project canvas store: append-only op, comment and share logs, snapshots, and render cache.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;

use super::html::{self, IdGen};
use super::links::{CanvasLink, format_markdown_link, is_safe_component};
use super::model::{
    Author, Batch, BatchCommit, CANVAS_FORMAT_VERSION, CanvasError, CanvasSnapshot, CommentEvent,
    CommentRecord, CommentRequest, Frame, Op, Pin, PinStatus, PinsFile, Share, ShareEvent,
    ShareRecord, ShareScope,
};
use super::render::{
    ElementRect, FrameRenderer, MAX_RENDER_SCALE, MIN_RENDER_SCALE, RenderError, Rendered,
    StubRenderer,
};
use super::secrets;
use super::threads::{
    self, MAX_SHARES_PER_CANVAS, MAX_THREADS_PER_CANVAS, ShareEntry, apply_comment, apply_share,
};
use super::tokens;

pub const SNAPSHOT_INTERVAL: u64 = 50;
pub const THUMB_LINK_TTL_SECS: i64 = 6 * 60 * 60;
pub const MAX_FRAME_W: f32 = 4000.0;
pub const MAX_FRAME_H: f32 = 8000.0;
pub const MAX_BATCH_OPS: usize = 200;
pub const MAX_FRAMES_PER_CANVAS: usize = 500;
pub const MAX_PIN_TEXT_CHARS: usize = 4_000;
pub const MAX_LABEL_CHARS: usize = 256;
pub const MAX_COMMIT_LINKS: usize = 50;
pub const MAX_CACHE_ENTRIES: usize = 64;
pub const MAX_CACHE_ENTRIES_CAP: usize = 2048;
pub const MAX_CACHE_BYTES: u64 = 256 * 1024 * 1024;
pub const MAX_STORES_CACHED: usize = 64;
pub const RENDER_TIMEOUT: Duration = Duration::from_secs(15);
pub const RENDER_QUEUE_TIMEOUT: Duration = Duration::from_secs(60);
pub const HIT_TEST_TIMEOUT: Duration = Duration::from_secs(5);

const MAX_CONCURRENT_RENDERS: usize = 4;
const MIN_SCALE_MILLIS: u32 = 250;
const MAX_SCALE_MILLIS: u32 = 3000;

const OPS_FILE: &str = "ops.jsonl";
const META_FILE: &str = "meta.json";
const MAX_CANVASES_LISTED: usize = 200;
const MAX_CANVAS_TITLE_CHARS: usize = 120;
const PINS_FILE: &str = "pins.json";
const COMMENTS_FILE: &str = "comments.jsonl";
const SHARES_FILE: &str = "shares.jsonl";
const SNAPSHOTS_DIR: &str = "snapshots";
const CACHE_DIR: &str = "cache";

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum PinsOnDisk {
    Versioned(PinsFile),
    Legacy(Vec<Pin>),
}

fn check_format_version(found: u32) -> Result<(), CanvasError> {
    if found == 0 || found > CANVAS_FORMAT_VERSION {
        return Err(CanvasError::UnsupportedFormatVersion {
            found,
            supported: CANVAS_FORMAT_VERSION,
        });
    }
    Ok(())
}

pub fn canvases_root() -> PathBuf {
    crate::config::snippet_home().join("canvases")
}

/// Derive a stable per-project canvas id from a workspace path (shared across git worktrees).
pub fn canvas_id_for_workspace(workspace: &Path) -> String {
    let repo = crate::memory::MemoryRepo::project(workspace);
    let raw = repo.key.strip_prefix("project:").unwrap_or(&repo.key);
    if is_safe_component(raw) {
        raw.to_string()
    } else {
        "default".to_string()
    }
}

pub fn normalize_scale(scale: f32) -> Result<(f32, u32), CanvasError> {
    if !scale.is_finite() {
        return Err(CanvasError::InvalidArgument(format!(
            "scale must be a finite number between {MIN_RENDER_SCALE} and {MAX_RENDER_SCALE}"
        )));
    }
    let clamped = scale.clamp(MIN_RENDER_SCALE, MAX_RENDER_SCALE);
    let millis = (clamped * 1000.0).round() as u32;
    let millis = millis.clamp(MIN_SCALE_MILLIS, MAX_SCALE_MILLIS);
    Ok((millis as f32 / 1000.0, millis))
}

fn slug(text: &str) -> String {
    let mut out = String::new();
    for c in text.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase());
        } else if !out.ends_with('-') && !out.is_empty() {
            out.push('-');
        }
        if out.len() >= 32 {
            break;
        }
    }
    let out = out.trim_matches('-').to_string();
    if out.is_empty() {
        "frame".to_string()
    } else {
        out
    }
}

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), CanvasError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
    let write_res = (|| -> std::io::Result<()> {
        let mut f = OpenOptions::new().create_new(true).write(true).open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_data()?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(e.into());
    }
    if let Err(e) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(e.into());
    }
    Ok(())
}

fn clean_comment_text(text: &str, has_items: bool) -> Result<String, CanvasError> {
    let text = text.trim();
    if text.is_empty() && !has_items {
        return Err(CanvasError::InvalidArgument(
            "comment text cannot be empty".into(),
        ));
    }
    if text.chars().count() > MAX_PIN_TEXT_CHARS {
        return Err(CanvasError::InvalidArgument(format!(
            "comment text exceeds {MAX_PIN_TEXT_CHARS} characters"
        )));
    }
    secrets::check_text("comment text", text, &secrets::vault_scrubber()?)?;
    Ok(text.to_string())
}

fn append_jsonl<T: serde::Serialize>(
    root: &Path,
    file: &str,
    records: &[T],
) -> Result<(), CanvasError> {
    fs::create_dir_all(root)?;
    let mut buf = String::new();
    for rec in records {
        buf.push_str(&serde_json::to_string(rec)?);
        buf.push('\n');
    }
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(root.join(file))?;
    f.write_all(buf.as_bytes())?;
    f.flush()?;
    f.sync_data()?;
    Ok(())
}

fn read_jsonl<T: serde::de::DeserializeOwned>(path: &Path) -> Result<Vec<T>, CanvasError> {
    let raw = fs::read_to_string(path)?;
    let mut out = Vec::new();
    let lines: Vec<&str> = raw.lines().collect();
    for (i, line) in lines.iter().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        match serde_json::from_str(line) {
            Ok(v) => out.push(v),
            Err(_) if i + 1 == lines.len() && !raw.ends_with('\n') => break,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(out)
}

fn hmac_sha256(key: &[u8], message: &[u8]) -> Vec<u8> {
    let mut key_block = [0u8; 64];
    if key.len() > 64 {
        key_block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }
    let mut inner = Sha256::new();
    inner.update(key_block.map(|b| b ^ 0x36));
    inner.update(message);
    let mut outer = Sha256::new();
    outer.update(key_block.map(|b| b ^ 0x5c));
    outer.update(inner.finalize());
    outer.finalize().to_vec()
}

fn thumb_signature(secret: &str, scope: &str, exp: i64) -> String {
    hmac_sha256(
        secret.as_bytes(),
        format!("canvas-thumb:{scope}:{exp}").as_bytes(),
    )
    .iter()
    .take(16)
    .map(|b| format!("{b:02x}"))
    .collect()
}

/// Build a signed thumbnail URL under `/a/canvas/...` so chat cards can load it without the daemon token.
pub fn signed_thumb_path(
    secret: &str,
    canvas_id: &str,
    frame_id: &str,
    rev: u64,
    scale_millis: u32,
    ttl_secs: i64,
) -> String {
    let exp = chrono::Utc::now().timestamp() + ttl_secs;
    let scope = format!("{canvas_id}/{frame_id}/{rev}/{scale_millis}");
    let sig = thumb_signature(secret, &scope, exp);
    format!("/a/canvas/{exp}/{sig}/{scope}/thumb.png")
}

pub fn verify_signed_thumb(
    secret: &str,
    exp: i64,
    sig: &str,
    canvas_id: &str,
    frame_id: &str,
    rev: u64,
    scale_millis: u32,
) -> bool {
    if exp < chrono::Utc::now().timestamp() {
        return false;
    }
    if !is_safe_component(canvas_id)
        || !is_safe_component(frame_id)
        || !(MIN_SCALE_MILLIS..=MAX_SCALE_MILLIS).contains(&scale_millis)
    {
        return false;
    }
    let scope = format!("{canvas_id}/{frame_id}/{rev}/{scale_millis}");
    let expected = thumb_signature(secret, &scope, exp);
    expected.len() == sig.len()
        && expected
            .bytes()
            .zip(sig.bytes())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
}

#[derive(Debug)]
pub struct CanvasStore {
    root: PathBuf,
    canvas_id: String,
    rev: u64,
    frames: BTreeMap<String, Frame>,
    ops_log: Vec<Batch>,
    pins: Vec<Pin>,
    /// Client key to the fingerprint and thread of the send that used it.
    comment_requests: BTreeMap<String, (String, String)>,
    shares: Vec<ShareEntry>,
    meta: CanvasMeta,
    tokens: BTreeMap<String, String>,
}

/// Where a new comment thread is anchored; `rev` defaults to the frame's current rev.
#[derive(Debug, Clone)]
pub struct NewPin {
    pub frame_id: String,
    pub el_id: Option<String>,
    pub rev: Option<u64>,
    pub dx: f32,
    pub dy: f32,
    pub text: String,
}

/// What a signed-in send adds to a comment.
#[derive(Debug, Clone, Default)]
pub struct CommentExtras {
    pub request: Option<CommentRequest>,
    pub message_id: Option<String>,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct CanvasMeta {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub created_ts: i64,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct CanvasSummary {
    pub canvas_id: String,
    pub title: String,
    pub frames: usize,
    pub rev: u64,
    pub updated_at: i64,
    pub author: Option<String>,
    #[serde(skip)]
    pub thumb_frame: Option<(String, u64)>,
}

impl CanvasStore {
    pub fn open(
        base_root: impl Into<PathBuf>,
        canvas_id: impl Into<String>,
    ) -> Result<Self, CanvasError> {
        let canvas_id = canvas_id.into();
        if !is_safe_component(&canvas_id) {
            return Err(CanvasError::InvalidId(canvas_id));
        }
        let root = base_root.into().join(&canvas_id);
        let mut store = Self {
            root,
            canvas_id,
            rev: 0,
            frames: BTreeMap::new(),
            ops_log: Vec::new(),
            pins: Vec::new(),
            comment_requests: BTreeMap::new(),
            shares: Vec::new(),
            meta: CanvasMeta::default(),
            tokens: BTreeMap::new(),
        };
        if store.root.is_dir() {
            store.load_from_disk()?;
            if let Ok(bytes) = fs::read(store.root.join(META_FILE))
                && let Ok(meta) = serde_json::from_slice(&bytes)
            {
                store.meta = meta;
            }
        }
        Ok(store)
    }

    pub fn canvas_id(&self) -> &str {
        &self.canvas_id
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn rev(&self) -> u64 {
        self.rev
    }

    pub fn title(&self) -> String {
        self.meta
            .title
            .clone()
            .unwrap_or_else(|| self.canvas_id.clone())
    }

    pub fn summary(&self) -> CanvasSummary {
        CanvasSummary {
            canvas_id: self.canvas_id.clone(),
            title: self.title(),
            frames: self.frames.len(),
            rev: self.rev,
            updated_at: self
                .ops_log
                .last()
                .map(|b| b.ts)
                .unwrap_or(self.meta.created_ts),
            author: self.ops_log.last().map(|b| b.author.id.clone()),
            thumb_frame: self.frames.values().next().map(|f| (f.id.clone(), f.rev)),
        }
    }

    fn write_meta(&self) -> Result<(), CanvasError> {
        fs::create_dir_all(&self.root)?;
        fs::write(self.root.join(META_FILE), serde_json::to_vec(&self.meta)?)?;
        Ok(())
    }

    pub fn frames(&self) -> Vec<Frame> {
        self.frames.values().cloned().collect()
    }

    pub fn frame(&self, frame_id: &str) -> Option<Frame> {
        self.frames.get(frame_id).cloned()
    }

    /// Canvas token overrides on top of the Quiet defaults.
    pub fn token_overrides(&self) -> &BTreeMap<String, String> {
        &self.tokens
    }

    pub fn tokens(&self) -> BTreeMap<String, String> {
        tokens::effective(&self.tokens)
    }

    pub fn token_overrides_at_rev(&self, target_rev: u64) -> BTreeMap<String, String> {
        if target_rev >= self.rev {
            return self.tokens.clone();
        }
        let mut out = BTreeMap::new();
        for batch in self.ops_log.iter().take_while(|b| b.rev <= target_rev) {
            for op in &batch.ops {
                if let Op::SetTokens { tokens: set } = op {
                    Self::merge_tokens(&mut out, set);
                }
            }
        }
        out
    }

    fn merge_tokens(into: &mut BTreeMap<String, String>, set: &BTreeMap<String, Option<String>>) {
        for (name, value) in set {
            match value {
                Some(v) => into.insert(name.clone(), v.clone()),
                None => into.remove(name),
            };
        }
    }

    pub fn ops_since(&self, since_rev: u64) -> Vec<Batch> {
        self.ops_log
            .iter()
            .filter(|b| b.rev > since_rev)
            .cloned()
            .collect()
    }

    pub fn batch(&self, batch_id: &str) -> Option<Batch> {
        self.ops_log
            .iter()
            .find(|b| b.batch_id == batch_id)
            .cloned()
    }

    pub fn pins(&self, frame_id: Option<&str>, status: Option<PinStatus>) -> Vec<Pin> {
        self.pins
            .iter()
            .filter(|p| frame_id.is_none_or(|fid| p.frame_id == fid))
            .filter(|p| status.is_none_or(|st| p.status == st))
            .cloned()
            .collect()
    }

    pub fn pin(&self, pin_id: &str) -> Option<Pin> {
        self.pins.iter().find(|p| p.id == pin_id).cloned()
    }

    pub fn add_pin(
        &mut self,
        new: NewPin,
        author: Author,
        via_share: Option<String>,
    ) -> Result<Pin, CanvasError> {
        self.add_pin_with(new, author, via_share, CommentExtras::default())
    }

    pub(crate) fn comment_request(&self, key: &str) -> Option<&(String, String)> {
        self.comment_requests.get(key)
    }

    pub fn add_pin_with(
        &mut self,
        new: NewPin,
        author: Author,
        via_share: Option<String>,
        extras: CommentExtras,
    ) -> Result<Pin, CanvasError> {
        let NewPin {
            frame_id,
            el_id,
            rev,
            dx,
            dy,
            text,
        } = new;
        if !is_safe_component(&frame_id) {
            return Err(CanvasError::InvalidId(frame_id));
        }
        if let Some(ref el) = el_id
            && !is_safe_component(el)
        {
            return Err(CanvasError::InvalidId(el.clone()));
        }
        let Some(frame) = self.frames.get(&frame_id) else {
            return Err(CanvasError::FrameNotFound(frame_id));
        };
        let rev = match rev {
            None => frame.rev,
            Some(r) if r >= 1 && r <= self.rev => r,
            Some(r) => {
                return Err(CanvasError::InvalidArgument(format!(
                    "rev {r} is outside 1..={}",
                    self.rev
                )));
            }
        };
        if !dx.is_finite()
            || !dy.is_finite()
            || !(0.0..=1.0).contains(&dx)
            || !(0.0..=1.0).contains(&dy)
        {
            return Err(CanvasError::InvalidArgument(
                "dx and dy must be finite fractions in 0.0..=1.0".into(),
            ));
        }
        if self.pins.len() >= MAX_THREADS_PER_CANVAS {
            return Err(CanvasError::InvalidArgument(format!(
                "canvas has reached {MAX_THREADS_PER_CANVAS} comment threads"
            )));
        }
        let thread_id = format!("pin-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        let event = CommentEvent::Open {
            thread_id: thread_id.clone(),
            comment_id: threads::new_comment_id(),
            frame_id,
            el_id,
            rev,
            dx,
            dy,
            text: clean_comment_text(&text, extras.message_id.is_some())?,
            message_id: extras.message_id,
        };
        self.commit_comments(vec![event], &author, via_share, extras.request)?;
        Ok(self.pin(&thread_id).expect("thread just opened"))
    }

    pub fn reply_pin(
        &mut self,
        pin_id: &str,
        text: &str,
        author: Author,
        via_share: Option<String>,
    ) -> Result<Pin, CanvasError> {
        self.update_pin(
            pin_id,
            None,
            Some(text.to_string()),
            None,
            author,
            via_share,
        )
    }

    /// Append reply, root edit and status change for one thread as one atomic log write.
    pub fn update_pin(
        &mut self,
        pin_id: &str,
        status: Option<PinStatus>,
        reply: Option<String>,
        text: Option<String>,
        author: Author,
        via_share: Option<String>,
    ) -> Result<Pin, CanvasError> {
        let extras = CommentExtras::default();
        self.update_pin_with(pin_id, status, reply, text, author, via_share, extras)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn update_pin_with(
        &mut self,
        pin_id: &str,
        status: Option<PinStatus>,
        reply: Option<String>,
        text: Option<String>,
        author: Author,
        via_share: Option<String>,
        extras: CommentExtras,
    ) -> Result<Pin, CanvasError> {
        if !is_safe_component(pin_id) {
            return Err(CanvasError::InvalidId(pin_id.to_string()));
        }
        let Some(current) = self.pin(pin_id) else {
            return Err(CanvasError::PinNotFound(pin_id.to_string()));
        };
        let thread_id = pin_id.to_string();
        let mut events = Vec::new();
        if let Some(text) = text.filter(|t| !t.trim().is_empty()) {
            let text = clean_comment_text(&text, false)?;
            if text != current.text {
                events.push(CommentEvent::Edit {
                    thread_id: thread_id.clone(),
                    comment_id: current
                        .comments
                        .first()
                        .map(|c| c.id.clone())
                        .unwrap_or_default(),
                    text,
                });
            }
        }
        let has_items = extras.message_id.is_some();
        if let Some(reply) = reply.filter(|r| has_items || !r.trim().is_empty()) {
            events.push(CommentEvent::Reply {
                thread_id: thread_id.clone(),
                comment_id: threads::new_comment_id(),
                text: clean_comment_text(&reply, has_items)?,
                message_id: extras.message_id,
            });
        }
        match status {
            Some(PinStatus::Resolved) if current.status != PinStatus::Resolved => {
                events.push(CommentEvent::Resolve {
                    thread_id: thread_id.clone(),
                })
            }
            Some(PinStatus::Open) if current.status != PinStatus::Open => {
                events.push(CommentEvent::Reopen {
                    thread_id: thread_id.clone(),
                })
            }
            _ => {}
        }
        if !events.is_empty() {
            self.commit_comments(events, &author, via_share, extras.request)?;
        }
        Ok(self.pin(pin_id).expect("thread exists"))
    }

    fn commit_comments(
        &mut self,
        events: Vec<CommentEvent>,
        author: &Author,
        via_share: Option<String>,
        mut request: Option<CommentRequest>,
    ) -> Result<(), CanvasError> {
        let ts = chrono::Utc::now().timestamp();
        let records: Vec<CommentRecord> = events
            .into_iter()
            .map(|event| CommentRecord {
                format_version: CANVAS_FORMAT_VERSION,
                ts,
                author: author.clone(),
                via_share: via_share.clone(),
                request: request.take(),
                event,
            })
            .collect();
        let mut next = self.pins.clone();
        for rec in &records {
            apply_comment(&mut next, rec)?;
        }
        append_jsonl(&self.root, COMMENTS_FILE, &records)?;
        self.pins = next;
        records.iter().for_each(|rec| self.note_request(rec));
        Ok(())
    }

    fn note_request(&mut self, rec: &CommentRecord) {
        if let Some(CommentRequest { key, fingerprint }) = rec.request.clone() {
            let thread = rec.event.thread_id().to_string();
            self.comment_requests.insert(key, (fingerprint, thread));
        }
    }

    pub fn shares(&self) -> Vec<Share> {
        self.shares.iter().map(|e| e.share.clone()).collect()
    }

    /// Create a share link; the secret is returned once and only its hash is persisted.
    pub fn create_share(
        &mut self,
        scope: ShareScope,
        label: Option<String>,
        expires_in_secs: Option<i64>,
        author: Author,
    ) -> Result<(Share, String), CanvasError> {
        let now = chrono::Utc::now().timestamp();
        if self
            .shares
            .iter()
            .filter(|e| e.share.is_active(now))
            .count()
            >= MAX_SHARES_PER_CANVAS
        {
            return Err(CanvasError::InvalidArgument(format!(
                "canvas has reached {MAX_SHARES_PER_CANVAS} active share links; revoke one first"
            )));
        }
        let expires_ts = match expires_in_secs {
            None => None,
            Some(secs) if secs > 0 => Some(now.saturating_add(secs)),
            Some(_) => {
                return Err(CanvasError::InvalidArgument(
                    "expires_in_secs must be positive".into(),
                ));
            }
        };
        let label = label
            .map(|l| l.trim().chars().take(MAX_LABEL_CHARS).collect::<String>())
            .filter(|l| !l.is_empty());
        let secret = threads::new_share_secret();
        let share_id = format!("share-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        let rec = ShareRecord {
            format_version: CANVAS_FORMAT_VERSION,
            ts: now,
            author,
            event: ShareEvent::Create {
                share_id: share_id.clone(),
                scope,
                label,
                secret_sha256: threads::secret_hash(&secret),
                expires_ts,
            },
        };
        self.commit_share(rec)?;
        let share = self
            .shares
            .iter()
            .find(|e| e.share.id == share_id)
            .map(|e| e.share.clone())
            .expect("share just created");
        Ok((share, secret))
    }

    pub fn revoke_share(&mut self, share_id: &str, author: Author) -> Result<Share, CanvasError> {
        let Some(entry) = self.shares.iter().find(|e| e.share.id == share_id) else {
            return Err(CanvasError::ShareNotFound(share_id.to_string()));
        };
        if entry.share.revoked_ts.is_none() {
            self.commit_share(ShareRecord {
                format_version: CANVAS_FORMAT_VERSION,
                ts: chrono::Utc::now().timestamp(),
                author,
                event: ShareEvent::Revoke {
                    share_id: share_id.to_string(),
                },
            })?;
        }
        Ok(self
            .shares
            .iter()
            .find(|e| e.share.id == share_id)
            .map(|e| e.share.clone())
            .expect("share exists"))
    }

    /// The active share a link secret grants, if any.
    pub fn verify_share(&self, secret: &str) -> Option<Share> {
        let hash = threads::secret_hash(secret);
        let now = chrono::Utc::now().timestamp();
        let mut found = None;
        for entry in &self.shares {
            if threads::constant_time_eq(&entry.secret_sha256, &hash) && entry.share.is_active(now)
            {
                found = Some(entry.share.clone());
            }
        }
        found
    }

    fn commit_share(&mut self, rec: ShareRecord) -> Result<(), CanvasError> {
        let mut next = self.shares.clone();
        apply_share(&mut next, &rec)?;
        append_jsonl(&self.root, SHARES_FILE, std::slice::from_ref(&rec))?;
        self.shares = next;
        Ok(())
    }

    /// Atomically apply a batch of ops: if any op fails, nothing is mutated or persisted.
    pub fn apply_batch(
        &mut self,
        label: String,
        ops: Vec<Op>,
        author: Author,
        session: Option<String>,
    ) -> Result<BatchCommit, CanvasError> {
        self.commit_ops(label, ops, author, session, None)
    }

    /// Revert a previous batch by appending an inverse batch computed from its recorded inverses.
    /// History is never rewritten, so revert-of-revert works naturally.
    pub fn revert_batch(
        &mut self,
        target_batch_id: &str,
        author: Author,
        session: Option<String>,
    ) -> Result<BatchCommit, CanvasError> {
        let target = self
            .ops_log
            .iter()
            .find(|b| b.batch_id == target_batch_id)
            .cloned()
            .ok_or_else(|| CanvasError::BatchNotFound(target_batch_id.to_string()))?;
        if target.inverses.is_empty() {
            return Err(CanvasError::InvalidArgument(format!(
                "batch {target_batch_id} has no inverse ops"
            )));
        }
        let label = format!("Revert: {}", target.label);
        self.commit_ops(
            label,
            target.inverses,
            author,
            session,
            Some(target.batch_id),
        )
    }

    fn commit_ops(
        &mut self,
        label: String,
        ops: Vec<Op>,
        author: Author,
        session: Option<String>,
        reverts: Option<String>,
    ) -> Result<BatchCommit, CanvasError> {
        if ops.is_empty() {
            return Err(CanvasError::EmptyBatch);
        }
        if ops.len() > MAX_BATCH_OPS {
            return Err(CanvasError::InvalidArgument(format!(
                "batch has {} ops; maximum is {MAX_BATCH_OPS}",
                ops.len()
            )));
        }
        if label.chars().count() > MAX_LABEL_CHARS {
            return Err(CanvasError::InvalidArgument(format!(
                "batch label exceeds {MAX_LABEL_CHARS} characters"
            )));
        }
        let next_rev = self.rev + 1;
        let mut staging = self.frames.clone();
        let mut staging_tokens = self.tokens.clone();
        let mut id_gen = Self::seed_id_gen(&staging);
        let mut notes: Vec<String> = Vec::new();

        let mut concrete_ops = Vec::with_capacity(ops.len());
        let mut inverses = Vec::with_capacity(ops.len());
        let mut touched_frames: Vec<String> = Vec::new();
        let mut created_ids: Vec<String> = Vec::new();
        let mut seen_touched: HashSet<String> = HashSet::new();

        for op in ops {
            if let Op::SetTokens { tokens: set } = op {
                let (concrete, inverse) = Self::stage_tokens(&mut staging_tokens, set)?;
                for fid in staging.keys() {
                    if seen_touched.insert(fid.clone()) {
                        touched_frames.push(fid.clone());
                    }
                }
                concrete_ops.push(concrete);
                inverses.push(inverse);
                continue;
            }
            if reverts.is_none()
                && let Op::Dom { dom, .. } = &op
            {
                Self::check_dom_tokens(dom, &tokens::effective(&staging_tokens))?;
            }
            html::clear_dropped();
            let applied = Self::apply_single_op(&mut staging, op, next_rev, &mut id_gen);
            let dropped = html::take_dropped();
            if !dropped.is_empty() {
                return Err(CanvasError::Html(html::HtmlError::Unsupported(dropped)));
            }
            let (concrete, inverse, frame_id, new_ids) = applied?;
            if let Some(authored) = Self::authored_html(&concrete) {
                let literal = tokens::literal_color_count(authored);
                if literal > 0 {
                    notes.push(format!(
                        "frame `{frame_id}`: {literal} literal colour value(s); prefer var(--sn-*) tokens so theme edits apply everywhere"
                    ));
                }
            }
            if seen_touched.insert(frame_id.clone()) {
                touched_frames.push(frame_id);
            }
            created_ids.extend(new_ids);
            concrete_ops.push(concrete);
            inverses.push(inverse);
        }

        // Inverses must run in reverse order to undo the batch.
        inverses.reverse();
        secrets::check_batch(&label, &concrete_ops, &secrets::vault_scrubber()?)?;

        let batch = Batch {
            format_version: CANVAS_FORMAT_VERSION,
            rev: next_rev,
            batch_id: format!("b-{}", &uuid::Uuid::new_v4().to_string()[..12]),
            author,
            session,
            ts: chrono::Utc::now().timestamp(),
            label: label.clone(),
            ops: concrete_ops,
            inverses,
            reverts,
        };

        self.append_batch_to_log(&batch)?;
        self.rev = next_rev;
        self.frames = staging;
        self.tokens = staging_tokens;
        self.ops_log.push(batch.clone());

        if self.rev.is_multiple_of(SNAPSHOT_INTERVAL) {
            // Snapshot is a replay optimization; ops.jsonl is authoritative so a snapshot failure does not uncommit the batch.
            let _ = self.write_snapshot();
        }

        let links: Vec<String> = touched_frames
            .iter()
            .take(MAX_COMMIT_LINKS)
            .map(|fid| {
                let title = self
                    .frames
                    .get(fid)
                    .map(|f| f.title.as_str())
                    .unwrap_or(fid.as_str());
                let link = CanvasLink::new(&self.canvas_id, fid, None, Some(self.rev));
                format_markdown_link(title, &link)
            })
            .collect();

        Ok(BatchCommit {
            canvas_id: self.canvas_id.clone(),
            rev: self.rev,
            batch_id: batch.batch_id,
            label,
            frame_ids: touched_frames,
            created_ids,
            links,
            notes,
        })
    }

    fn stage_tokens(
        staging: &mut BTreeMap<String, String>,
        set: BTreeMap<String, Option<String>>,
    ) -> Result<(Op, Op), CanvasError> {
        if set.is_empty() {
            return Err(CanvasError::InvalidArgument(
                "set_tokens needs at least one token".into(),
            ));
        }
        let mut concrete = BTreeMap::new();
        let mut inverse = BTreeMap::new();
        for (raw, value) in set {
            let name = tokens::normalize_name(&raw)?;
            let value = value
                .map(|v| tokens::validate_value(&name, &v))
                .transpose()?;
            inverse
                .entry(name.clone())
                .or_insert_with(|| staging.get(&name).cloned());
            concrete.insert(name, value);
        }
        Self::merge_tokens(staging, &concrete);
        if tokens::effective(staging).len() > tokens::QUIET_TOKENS.len() + tokens::MAX_TOKENS {
            return Err(CanvasError::InvalidArgument(format!(
                "canvas allows at most {} custom tokens",
                tokens::MAX_TOKENS
            )));
        }
        Ok((
            Op::SetTokens { tokens: concrete },
            Op::SetTokens { tokens: inverse },
        ))
    }

    fn check_dom_tokens(
        dom: &html::DomOp,
        known: &BTreeMap<String, String>,
    ) -> Result<(), CanvasError> {
        let html::DomOp::Patch { attrs, style, .. } = dom else {
            return Ok(());
        };
        for (prop, value) in style {
            if let Some(v) = value {
                tokens::check_style_edit(prop, v, known)?;
            }
        }
        for (name, value) in attrs {
            if name.eq_ignore_ascii_case("style")
                && let Some(v) = value
            {
                for (prop, val) in tokens::declarations(v) {
                    tokens::check_style_edit(&prop, &val, known)?;
                }
            }
        }
        Ok(())
    }

    fn authored_html(op: &Op) -> Option<&str> {
        match op {
            Op::CreateFrame { html, .. } | Op::SetHtml { html, .. } => Some(html),
            Op::Dom {
                dom: html::DomOp::Insert { html, .. },
                ..
            } => Some(html),
            _ => None,
        }
    }

    fn seed_id_gen(frames: &BTreeMap<String, Frame>) -> IdGen {
        let mut existing = Vec::new();
        for frame in frames.values() {
            existing.extend(html::element_ids(&frame.html));
        }
        IdGen::new(&existing)
    }

    fn apply_single_op(
        frames: &mut BTreeMap<String, Frame>,
        op: Op,
        rev: u64,
        ids: &mut IdGen,
    ) -> Result<(Op, Op, String, Vec<String>), CanvasError> {
        match op {
            Op::CreateFrame {
                id,
                title,
                x,
                y,
                w,
                h,
                html: raw_html,
            } => {
                if !x.is_finite()
                    || !y.is_finite()
                    || !w.is_finite()
                    || !h.is_finite()
                    || !(1.0..=MAX_FRAME_W).contains(&w)
                    || !(1.0..=MAX_FRAME_H).contains(&h)
                {
                    return Err(CanvasError::InvalidArgument(format!(
                        "frame geometry must be finite with w in 1..={MAX_FRAME_W} and h in 1..={MAX_FRAME_H}"
                    )));
                }
                if title.chars().count() > MAX_LABEL_CHARS {
                    return Err(CanvasError::InvalidArgument(format!(
                        "frame title exceeds {MAX_LABEL_CHARS} characters"
                    )));
                }
                if frames.len() >= MAX_FRAMES_PER_CANVAS {
                    return Err(CanvasError::InvalidArgument(format!(
                        "canvas frame limit ({MAX_FRAMES_PER_CANVAS}) reached"
                    )));
                }
                let frame_id = match id {
                    Some(explicit) => {
                        if !is_safe_component(&explicit) {
                            return Err(CanvasError::InvalidId(explicit));
                        }
                        if frames.contains_key(&explicit) {
                            return Err(CanvasError::FrameExists(explicit));
                        }
                        explicit
                    }
                    None => {
                        let base = slug(&title);
                        let mut candidate = base.clone();
                        let mut n = 2usize;
                        while frames.contains_key(&candidate) {
                            candidate = format!("{base}-{n}");
                            n += 1;
                        }
                        candidate
                    }
                };
                let normalized = html::normalize(&raw_html, None, ids)?;
                let new_el_ids = html::element_ids(&normalized.html);
                let frame = Frame {
                    id: frame_id.clone(),
                    title: title.clone(),
                    x,
                    y,
                    w,
                    h,
                    html: normalized.html.clone(),
                    rev,
                };
                frames.insert(frame_id.clone(), frame);
                let concrete = Op::CreateFrame {
                    id: Some(frame_id.clone()),
                    title,
                    x,
                    y,
                    w,
                    h,
                    html: normalized.html,
                };
                let inverse = Op::DeleteFrame {
                    frame_id: frame_id.clone(),
                };
                let mut created = vec![frame_id.clone()];
                created.extend(new_el_ids);
                Ok((concrete, inverse, frame_id, created))
            }
            Op::SetHtml {
                frame_id,
                html: raw_html,
            } => {
                let frame = frames
                    .get_mut(&frame_id)
                    .ok_or_else(|| CanvasError::FrameNotFound(frame_id.clone()))?;
                let old_html = frame.html.clone();
                let before: HashSet<String> = html::element_ids(&old_html).into_iter().collect();
                let normalized = html::normalize(&raw_html, Some(&old_html), ids)?;
                let new_ids: Vec<String> = html::element_ids(&normalized.html)
                    .into_iter()
                    .filter(|id| !before.contains(id))
                    .collect();
                frame.html = normalized.html.clone();
                frame.rev = rev;
                let concrete = Op::SetHtml {
                    frame_id: frame_id.clone(),
                    html: normalized.html,
                };
                let inverse = Op::SetHtml {
                    frame_id: frame_id.clone(),
                    html: old_html,
                };
                Ok((concrete, inverse, frame_id, new_ids))
            }
            Op::Dom { frame_id, dom } => {
                let frame = frames
                    .get_mut(&frame_id)
                    .ok_or_else(|| CanvasError::FrameNotFound(frame_id.clone()))?;
                let before: HashSet<String> = html::element_ids(&frame.html).into_iter().collect();
                let (next_html, concrete_dom, inv_dom) =
                    html::apply_dom_op_with_concrete(&frame.html, &dom, ids)?;
                let new_ids: Vec<String> = html::element_ids(&next_html)
                    .into_iter()
                    .filter(|id| !before.contains(id))
                    .collect();
                frame.html = next_html;
                frame.rev = rev;
                let concrete = Op::Dom {
                    frame_id: frame_id.clone(),
                    dom: concrete_dom,
                };
                let inverse = Op::Dom {
                    frame_id: frame_id.clone(),
                    dom: inv_dom,
                };
                Ok((concrete, inverse, frame_id, new_ids))
            }
            Op::MoveFrame {
                frame_id,
                x,
                y,
                w,
                h,
                title,
            } => {
                if !x.is_finite()
                    || !y.is_finite()
                    || w.is_some_and(|v| !v.is_finite() || !(1.0..=MAX_FRAME_W).contains(&v))
                    || h.is_some_and(|v| !v.is_finite() || !(1.0..=MAX_FRAME_H).contains(&v))
                {
                    return Err(CanvasError::InvalidArgument(format!(
                        "frame geometry must be finite with w in 1..={MAX_FRAME_W} and h in 1..={MAX_FRAME_H}"
                    )));
                }
                if title
                    .as_ref()
                    .is_some_and(|t| t.chars().count() > MAX_LABEL_CHARS)
                {
                    return Err(CanvasError::InvalidArgument(format!(
                        "frame title exceeds {MAX_LABEL_CHARS} characters"
                    )));
                }
                let frame = frames
                    .get_mut(&frame_id)
                    .ok_or_else(|| CanvasError::FrameNotFound(frame_id.clone()))?;
                let inverse = Op::MoveFrame {
                    frame_id: frame_id.clone(),
                    x: frame.x,
                    y: frame.y,
                    w: Some(frame.w),
                    h: Some(frame.h),
                    title: Some(frame.title.clone()),
                };
                frame.x = x;
                frame.y = y;
                if let Some(w) = w {
                    frame.w = w;
                }
                if let Some(h) = h {
                    frame.h = h;
                }
                if let Some(ref title) = title {
                    frame.title = title.clone();
                }
                frame.rev = rev;
                let concrete = Op::MoveFrame {
                    frame_id: frame_id.clone(),
                    x,
                    y,
                    w,
                    h,
                    title,
                };
                Ok((concrete, inverse, frame_id, Vec::new()))
            }
            Op::DeleteFrame { frame_id } => {
                let old = frames
                    .remove(&frame_id)
                    .ok_or_else(|| CanvasError::FrameNotFound(frame_id.clone()))?;
                let concrete = Op::DeleteFrame {
                    frame_id: frame_id.clone(),
                };
                let inverse = Op::CreateFrame {
                    id: Some(old.id),
                    title: old.title,
                    x: old.x,
                    y: old.y,
                    w: old.w,
                    h: old.h,
                    html: old.html,
                };
                Ok((concrete, inverse, frame_id, Vec::new()))
            }
            Op::SetTokens { .. } => Err(CanvasError::InvalidArgument(
                "set_tokens is staged by the batch, not per frame".into(),
            )),
        }
    }

    fn replay_op_into(
        frames: &mut BTreeMap<String, Frame>,
        op: &Op,
        rev: u64,
        ids: &mut IdGen,
    ) -> Result<(), CanvasError> {
        match op {
            Op::CreateFrame {
                id,
                title,
                x,
                y,
                w,
                h,
                html,
            } => {
                let fid = id.clone().ok_or_else(|| {
                    CanvasError::InvalidArgument("replayed CreateFrame missing id".into())
                })?;
                frames.insert(
                    fid.clone(),
                    Frame {
                        id: fid,
                        title: title.clone(),
                        x: *x,
                        y: *y,
                        w: *w,
                        h: *h,
                        html: html.clone(),
                        rev,
                    },
                );
            }
            Op::SetHtml { frame_id, html } => {
                let frame = frames
                    .get_mut(frame_id)
                    .ok_or_else(|| CanvasError::FrameNotFound(frame_id.clone()))?;
                frame.html = html.clone();
                frame.rev = rev;
            }
            Op::Dom { frame_id, dom } => {
                let frame = frames
                    .get_mut(frame_id)
                    .ok_or_else(|| CanvasError::FrameNotFound(frame_id.clone()))?;
                let (next_html, _) = html::apply_dom_op(&frame.html, dom, ids)?;
                frame.html = next_html;
                frame.rev = rev;
            }
            Op::MoveFrame {
                frame_id,
                x,
                y,
                w,
                h,
                title,
            } => {
                let frame = frames
                    .get_mut(frame_id)
                    .ok_or_else(|| CanvasError::FrameNotFound(frame_id.clone()))?;
                frame.x = *x;
                frame.y = *y;
                if let Some(w) = w {
                    frame.w = *w;
                }
                if let Some(h) = h {
                    frame.h = *h;
                }
                if let Some(title) = title {
                    frame.title = title.clone();
                }
                frame.rev = rev;
            }
            Op::DeleteFrame { frame_id } => {
                frames.remove(frame_id);
            }
            Op::SetTokens { .. } => {}
        }
        Ok(())
    }

    fn append_batch_to_log(&self, batch: &Batch) -> Result<(), CanvasError> {
        fs::create_dir_all(&self.root)?;
        let path = self.root.join(OPS_FILE);
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        let line = serde_json::to_string(batch)?;
        writeln!(file, "{line}")?;
        file.flush()?;
        file.sync_data()?;
        Ok(())
    }

    fn write_snapshot(&self) -> Result<(), CanvasError> {
        let dir = self.root.join(SNAPSHOTS_DIR);
        fs::create_dir_all(&dir)?;
        let snap = CanvasSnapshot {
            format_version: CANVAS_FORMAT_VERSION,
            canvas_id: self.canvas_id.clone(),
            rev: self.rev,
            frames: self.frames.values().cloned().collect(),
            tokens: self.tokens.clone(),
        };
        let path = dir.join(format!("rev-{:08}.json", self.rev));
        let bytes = serde_json::to_vec_pretty(&snap)?;
        atomic_write(&path, &bytes)
    }

    fn load_latest_snapshot(&self) -> Result<Option<CanvasSnapshot>, CanvasError> {
        let dir = self.root.join(SNAPSHOTS_DIR);
        let Ok(entries) = fs::read_dir(&dir) else {
            return Ok(None);
        };
        let mut best: Option<(u64, PathBuf)> = None;
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if let Some(num) = name
                .strip_prefix("rev-")
                .and_then(|s| s.strip_suffix(".json"))
                .and_then(|s| s.parse::<u64>().ok())
                && best.as_ref().is_none_or(|(b, _)| num > *b)
            {
                best = Some((num, entry.path()));
            }
        }
        let Some((_, path)) = best else {
            return Ok(None);
        };
        let bytes = fs::read(path)?;
        let snap: CanvasSnapshot = serde_json::from_slice(&bytes)?;
        check_format_version(snap.format_version)?;
        Ok(Some(snap))
    }

    /// Seed `comments.jsonl` once from a pre-thread `pins.json`, which is then left untouched.
    fn migrate_legacy_pins(&mut self) -> Result<(), CanvasError> {
        let pins_path = self.root.join(PINS_FILE);
        if !pins_path.is_file() {
            return Ok(());
        }
        let bytes = fs::read(&pins_path)?;
        let legacy = match serde_json::from_slice::<PinsOnDisk>(&bytes)? {
            PinsOnDisk::Versioned(f) => {
                check_format_version(f.format_version)?;
                f.pins
            }
            PinsOnDisk::Legacy(pins) => pins,
        };
        let mut records = Vec::new();
        for pin in legacy {
            let rec = |ts: i64, author: Author, event: CommentEvent| CommentRecord {
                format_version: CANVAS_FORMAT_VERSION,
                ts,
                author,
                via_share: None,
                request: None,
                event,
            };
            let rev = self.frames.get(&pin.frame_id).map(|f| f.rev).unwrap_or(0);
            records.push(rec(
                pin.created_ts,
                pin.author.clone(),
                CommentEvent::Open {
                    thread_id: pin.id.clone(),
                    comment_id: format!("{}-c0", pin.id),
                    frame_id: pin.frame_id.clone(),
                    el_id: pin.el_id.clone(),
                    rev: if pin.rev > 0 { pin.rev } else { rev },
                    dx: pin.dx,
                    dy: pin.dy,
                    text: pin.text.clone(),
                    message_id: None,
                },
            ));
            if let Some(reply) = pin.reply.filter(|r| !r.trim().is_empty()) {
                records.push(rec(
                    pin.created_ts,
                    Author::agent("agent"),
                    CommentEvent::Reply {
                        thread_id: pin.id.clone(),
                        comment_id: format!("{}-c1", pin.id),
                        text: reply,
                        message_id: None,
                    },
                ));
            }
            if pin.status == PinStatus::Resolved {
                records.push(rec(
                    pin.created_ts,
                    Author::agent("agent"),
                    CommentEvent::Resolve {
                        thread_id: pin.id.clone(),
                    },
                ));
            }
        }
        let mut next = Vec::new();
        for r in &records {
            apply_comment(&mut next, r)?;
        }
        if !records.is_empty() {
            append_jsonl(&self.root, COMMENTS_FILE, &records)?;
        }
        self.pins = next;
        Ok(())
    }

    fn load_from_disk(&mut self) -> Result<(), CanvasError> {
        let ops_path = self.root.join(OPS_FILE);
        if ops_path.is_file() {
            let raw = fs::read_to_string(&ops_path)?;
            for line in raw.lines() {
                let line = line.trim();
                if line.is_empty() {
                    continue;
                }
                let batch: Batch = serde_json::from_str(line)?;
                check_format_version(batch.format_version)?;
                self.ops_log.push(batch);
            }
        }

        let mut base_rev = 0u64;
        if let Some(snap) = self.load_latest_snapshot()? {
            base_rev = snap.rev;
            self.rev = snap.rev;
            for frame in snap.frames {
                self.frames.insert(frame.id.clone(), frame);
            }
            self.tokens = snap.tokens;
        }

        for batch in &self.ops_log {
            if batch.rev <= base_rev {
                continue;
            }
            // Only seed IdGen when a batch contains Dom ops; CreateFrame/SetHtml/MoveFrame/DeleteFrame never use it.
            let mut id_gen = if batch.ops.iter().any(|op| matches!(op, Op::Dom { .. })) {
                Self::seed_id_gen(&self.frames)
            } else {
                IdGen::new(&[])
            };
            for op in &batch.ops {
                if let Op::SetTokens { tokens: set } = op {
                    Self::merge_tokens(&mut self.tokens, set);
                }
                Self::replay_op_into(&mut self.frames, op, batch.rev, &mut id_gen)?;
            }
            self.rev = batch.rev;
        }

        let comments_path = self.root.join(COMMENTS_FILE);
        if comments_path.is_file() {
            for rec in read_jsonl::<CommentRecord>(&comments_path)? {
                check_format_version(rec.format_version)?;
                apply_comment(&mut self.pins, &rec)?;
                self.note_request(&rec);
            }
        } else {
            self.migrate_legacy_pins()?;
        }
        let shares_path = self.root.join(SHARES_FILE);
        if shares_path.is_file() {
            for rec in read_jsonl::<ShareRecord>(&shares_path)? {
                check_format_version(rec.format_version)?;
                apply_share(&mut self.shares, &rec)?;
            }
        }
        Ok(())
    }

    fn op_touches_frame(op: &Op, frame_id: &str) -> bool {
        match op {
            Op::CreateFrame { id, .. } => id.as_deref() == Some(frame_id),
            Op::SetHtml { frame_id: fid, .. }
            | Op::Dom { frame_id: fid, .. }
            | Op::MoveFrame { frame_id: fid, .. }
            | Op::DeleteFrame { frame_id: fid } => fid == frame_id,
            Op::SetTokens { .. } => false,
        }
    }

    /// Reconstruct the frame state at a historical revision.
    pub fn frame_at_rev(
        &self,
        frame_id: &str,
        target_rev: u64,
    ) -> Result<Option<Frame>, CanvasError> {
        if !is_safe_component(frame_id) {
            return Err(CanvasError::InvalidId(frame_id.to_string()));
        }
        if target_rev >= self.rev {
            return Ok(self.frames.get(frame_id).cloned());
        }
        // If the frame exists now and has not changed since target_rev, its state at target_rev is identical.
        if let Some(cur) = self.frames.get(frame_id)
            && cur.rev <= target_rev
        {
            return Ok(Some(cur.clone()));
        }
        let mut frames = BTreeMap::new();
        for batch in &self.ops_log {
            if batch.rev > target_rev {
                break;
            }
            let has_dom = batch
                .ops
                .iter()
                .any(|op| matches!(op, Op::Dom { frame_id: fid, .. } if fid == frame_id));
            let mut ids = if has_dom {
                Self::seed_id_gen(&frames)
            } else {
                IdGen::new(&[])
            };
            for op in &batch.ops {
                if Self::op_touches_frame(op, frame_id) {
                    Self::replay_op_into(&mut frames, op, batch.rev, &mut ids)?;
                }
            }
        }
        Ok(frames.remove(frame_id))
    }

    pub fn cache_png_path(
        &self,
        frame_id: &str,
        rev: u64,
        theme: &str,
        scale_millis: u32,
    ) -> PathBuf {
        self.root
            .join(CACHE_DIR)
            .join(format!("{frame_id}-r{rev}-t{theme}-s{scale_millis}.png"))
    }

    pub fn cache_layout_path(
        &self,
        frame_id: &str,
        rev: u64,
        theme: &str,
        scale_millis: u32,
    ) -> PathBuf {
        self.root.join(CACHE_DIR).join(format!(
            "{frame_id}-r{rev}-t{theme}-s{scale_millis}.layout.json"
        ))
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CachedLayout {
    pub canvas_id: String,
    pub frame_id: String,
    pub rev: u64,
    pub width: u32,
    pub height: u32,
    pub scale: f32,
    pub layout: Vec<ElementRect>,
}

pub(crate) fn cache_entry_limit(frame_count: usize) -> usize {
    frame_count
        .saturating_mul(3)
        .clamp(MAX_CACHE_ENTRIES, MAX_CACHE_ENTRIES_CAP)
}

pub(crate) fn prune_cache_dir_with_limits(cache_dir: &Path, max_entries: usize, max_bytes: u64) {
    let Ok(entries) = fs::read_dir(cache_dir) else {
        return;
    };
    let mut pngs: Vec<(std::time::SystemTime, u64, PathBuf)> = Vec::new();
    let mut total_bytes: u64 = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) == Some("png") {
            let meta = entry.metadata().ok();
            let mtime = meta
                .as_ref()
                .and_then(|m| m.modified().ok())
                .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
            let png_bytes = meta.map(|m| m.len()).unwrap_or(0);
            let layout_bytes = fs::metadata(path.with_extension("layout.json"))
                .map(|m| m.len())
                .unwrap_or(0);
            let pair_bytes = png_bytes.saturating_add(layout_bytes);
            total_bytes = total_bytes.saturating_add(pair_bytes);
            pngs.push((mtime, pair_bytes, path));
        }
    }
    if pngs.len() <= max_entries && total_bytes <= max_bytes {
        return;
    }
    pngs.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.2.cmp(&b.2)));
    let mut remaining = pngs.len();
    for (_, pair_bytes, png_path) in pngs {
        if remaining <= max_entries && total_bytes <= max_bytes {
            break;
        }
        let _ = fs::remove_file(&png_path);
        let _ = fs::remove_file(png_path.with_extension("layout.json"));
        remaining -= 1;
        total_bytes = total_bytes.saturating_sub(pair_bytes);
    }
}

fn prune_cache_dir(cache_dir: &Path, frame_count: usize) {
    prune_cache_dir_with_limits(cache_dir, cache_entry_limit(frame_count), MAX_CACHE_BYTES);
}

fn sort_summaries(items: &mut [CanvasSummary]) {
    items.sort_by(|a, b| {
        b.updated_at
            .cmp(&a.updated_at)
            .then_with(|| a.canvas_id.cmp(&b.canvas_id))
    });
}

type RenderKey = (String, String, u64, String, u32);
type CachedRender = (PathBuf, Vec<u8>, CachedLayout);

#[derive(Clone)]
enum InFlightError {
    RenderTimeout,
    RenderOverloaded,
    RenderTooLarge,
    RenderParse(String),
    RenderLayout(String),
    RenderPaint(String),
    Other(String),
}

impl From<CanvasError> for InFlightError {
    fn from(err: CanvasError) -> Self {
        match err {
            CanvasError::Render(RenderError::Timeout) => Self::RenderTimeout,
            CanvasError::Render(RenderError::Overloaded) => Self::RenderOverloaded,
            CanvasError::Render(RenderError::TooLarge) => Self::RenderTooLarge,
            CanvasError::Render(RenderError::Parse(s)) => Self::RenderParse(s),
            CanvasError::Render(RenderError::Layout(s)) => Self::RenderLayout(s),
            CanvasError::Render(RenderError::Paint(s)) => Self::RenderPaint(s),
            other => Self::Other(other.to_string()),
        }
    }
}

impl From<InFlightError> for CanvasError {
    fn from(err: InFlightError) -> Self {
        match err {
            InFlightError::RenderTimeout => CanvasError::Render(RenderError::Timeout),
            InFlightError::RenderOverloaded => CanvasError::Render(RenderError::Overloaded),
            InFlightError::RenderTooLarge => CanvasError::Render(RenderError::TooLarge),
            InFlightError::RenderParse(s) => CanvasError::Render(RenderError::Parse(s)),
            InFlightError::RenderLayout(s) => CanvasError::Render(RenderError::Layout(s)),
            InFlightError::RenderPaint(s) => CanvasError::Render(RenderError::Paint(s)),
            InFlightError::Other(s) => CanvasError::Render(RenderError::Paint(s)),
        }
    }
}

type InFlightOutcome = Result<CachedRender, InFlightError>;
type InFlightMap = HashMap<RenderKey, tokio::sync::watch::Receiver<Option<InFlightOutcome>>>;

struct RenderPlan {
    key: RenderKey,
    canvas_id: String,
    frame: Frame,
    scale: f32,
    png_path: PathBuf,
    layout_path: PathBuf,
    cache_dir: PathBuf,
    frame_count: usize,
}

enum CacheLookup {
    Hit(CachedRender),
    Miss(RenderPlan),
}

struct InFlightGuard {
    svc: Arc<CanvasService>,
    key: RenderKey,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.svc
            .inflight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.key);
    }
}

/// Thread-safe multi-canvas service holding stores + the pluggable [`FrameRenderer`].
pub struct CanvasService {
    root: PathBuf,
    renderer: Arc<dyn FrameRenderer>,
    stores: Mutex<HashMap<String, Arc<Mutex<CanvasStore>>>>,
    render_semaphore: Arc<Semaphore>,
    inflight: Mutex<InFlightMap>,
}

impl CanvasService {
    pub fn new(root: PathBuf, renderer: Arc<dyn FrameRenderer>) -> Self {
        Self {
            root,
            renderer,
            stores: Mutex::new(HashMap::new()),
            render_semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_RENDERS)),
            inflight: Mutex::new(HashMap::new()),
        }
    }

    pub fn with_stub_renderer(root: PathBuf) -> Self {
        Self::new(root, Arc::new(StubRenderer))
    }

    pub fn default_instance() -> Arc<Self> {
        static DEFAULT: OnceLock<Arc<CanvasService>> = OnceLock::new();
        DEFAULT
            .get_or_init(|| {
                Arc::new(Self::new(
                    canvases_root(),
                    Arc::new(super::render::BlitzRenderer),
                ))
            })
            .clone()
    }

    /// Create an empty titled canvas with an artifact-style id: slug of the title plus a short random suffix.
    pub fn create_canvas(&self, title: &str) -> Result<CanvasSummary, CanvasError> {
        let title = title.trim();
        if title.is_empty() || title.chars().count() > MAX_CANVAS_TITLE_CHARS {
            return Err(CanvasError::InvalidArgument(format!(
                "canvas title must be 1..={MAX_CANVAS_TITLE_CHARS} characters"
            )));
        }
        let base = slug(title);
        let base = if base == "frame" && !title.to_ascii_lowercase().starts_with("frame") {
            "canvas".to_string()
        } else {
            base
        };
        for _ in 0..8 {
            let suffix = &uuid::Uuid::new_v4().simple().to_string()[..6];
            let id = format!("{base}-{suffix}");
            if self.root.join(&id).exists() {
                continue;
            }
            let store = self.store(&id)?;
            let mut s = store.lock().unwrap_or_else(|e| e.into_inner());
            s.meta = CanvasMeta {
                title: Some(title.to_string()),
                created_ts: chrono::Utc::now().timestamp(),
            };
            s.write_meta()?;
            return Ok(s.summary());
        }
        Err(CanvasError::InvalidArgument(
            "could not allocate a unique canvas id; retry".into(),
        ))
    }

    /// All canvases on disk, most recently updated first.
    pub fn list_canvases(&self) -> Result<Vec<CanvasSummary>, CanvasError> {
        let mut out = Vec::new();
        let entries = match fs::read_dir(&self.root) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(out),
            Err(e) => return Err(e.into()),
        };
        for entry in entries.flatten().take(MAX_CANVASES_LISTED * 4) {
            if !entry.path().is_dir() {
                continue;
            }
            let Some(id) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            if !is_safe_component(&id) {
                continue;
            }
            let Ok(store) = self.store(&id) else { continue };
            let s = store.lock().unwrap_or_else(|e| e.into_inner());
            out.push(s.summary());
        }
        sort_summaries(&mut out);
        out.truncate(MAX_CANVASES_LISTED);
        Ok(out)
    }

    pub fn exists(&self, canvas_id: &str) -> bool {
        is_safe_component(canvas_id) && self.root.join(canvas_id).is_dir()
    }

    pub fn renderer(&self) -> &Arc<dyn FrameRenderer> {
        &self.renderer
    }

    pub fn store(&self, canvas_id: &str) -> Result<Arc<Mutex<CanvasStore>>, CanvasError> {
        if !is_safe_component(canvas_id) {
            return Err(CanvasError::InvalidId(canvas_id.to_string()));
        }
        let mut map = self.stores.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = map.get(canvas_id) {
            return Ok(existing.clone());
        }
        if map.len() >= MAX_STORES_CACHED {
            // Evict idle unreferenced stores so typos or many canvases never grow memory unboundedly.
            map.retain(|_, arc| Arc::strong_count(arc) > 1);
        }
        let opened = Arc::new(Mutex::new(CanvasStore::open(&self.root, canvas_id)?));
        map.insert(canvas_id.to_string(), opened.clone());
        Ok(opened)
    }

    fn read_cached_render(png_path: &Path, layout_path: &Path) -> Option<CachedRender> {
        if png_path.is_file()
            && layout_path.is_file()
            && let Ok(png) = fs::read(png_path)
            && let Ok(layout_bytes) = fs::read(layout_path)
            && let Ok(cached_layout) = serde_json::from_slice::<CachedLayout>(&layout_bytes)
        {
            return Some((png_path.to_path_buf(), png, cached_layout));
        }
        None
    }

    fn resolve_and_check_cache(
        &self,
        canvas_id: &str,
        frame_id: &str,
        requested_rev: Option<u64>,
        scale: f32,
    ) -> Result<CacheLookup, CanvasError> {
        if !is_safe_component(frame_id) {
            return Err(CanvasError::InvalidId(frame_id.to_string()));
        }
        let (scale, scale_millis) = normalize_scale(scale)?;
        let store_arc = self.store(canvas_id)?;
        let (frame, theme, png_path, layout_path, cache_dir, frame_count) = {
            let store = store_arc.lock().unwrap_or_else(|e| e.into_inner());
            let frame = match requested_rev {
                Some(rev) => store.frame_at_rev(frame_id, rev)?,
                None => store.frame(frame_id),
            }
            .ok_or_else(|| CanvasError::FrameNotFound(frame_id.to_string()))?;
            let overrides = store.token_overrides_at_rev(requested_rev.unwrap_or(u64::MAX));
            let theme = tokens::fingerprint(&overrides);
            let cache_rev = frame.rev;
            let png_path = store.cache_png_path(&frame.id, cache_rev, &theme, scale_millis);
            let layout_path = store.cache_layout_path(&frame.id, cache_rev, &theme, scale_millis);
            let cache_dir = store.root().join(CACHE_DIR);
            let frame_count = store.frames.len();
            let mut frame = frame;
            frame.html = tokens::render_html(&overrides, &frame.html);
            (frame, theme, png_path, layout_path, cache_dir, frame_count)
        };

        if let Some(hit) = Self::read_cached_render(&png_path, &layout_path) {
            return Ok(CacheLookup::Hit(hit));
        }

        let key = (
            canvas_id.to_string(),
            frame.id.clone(),
            frame.rev,
            theme,
            scale_millis,
        );
        Ok(CacheLookup::Miss(RenderPlan {
            key,
            canvas_id: canvas_id.to_string(),
            frame,
            scale,
            png_path,
            layout_path,
            cache_dir,
            frame_count,
        }))
    }

    fn execute_render_plan(&self, plan: RenderPlan) -> Result<CachedRender, CanvasError> {
        if let Some(hit) = Self::read_cached_render(&plan.png_path, &plan.layout_path) {
            return Ok(hit);
        }
        let width = plan.frame.w.round().max(1.0) as u32;
        let height = plan.frame.h.round().max(1.0) as u32;
        let rendered: Rendered =
            self.renderer
                .render(&plan.frame.html, width, height, plan.scale)?;
        let cached_layout = CachedLayout {
            canvas_id: plan.canvas_id,
            frame_id: plan.frame.id,
            rev: plan.frame.rev,
            width: rendered.width,
            height: rendered.height,
            scale: plan.scale,
            layout: rendered.layout,
        };
        atomic_write(&plan.png_path, &rendered.png)?;
        atomic_write(&plan.layout_path, &serde_json::to_vec(&cached_layout)?)?;
        prune_cache_dir(&plan.cache_dir, plan.frame_count);
        Ok((plan.png_path, rendered.png, cached_layout))
    }

    /// Render (or fetch from disk cache) a frame's PNG thumbnail and layout map, keyed by (frame, rev, scale).
    pub fn render_frame_cached(
        &self,
        canvas_id: &str,
        frame_id: &str,
        requested_rev: Option<u64>,
        scale: f32,
    ) -> Result<(PathBuf, Vec<u8>, CachedLayout), CanvasError> {
        match self.resolve_and_check_cache(canvas_id, frame_id, requested_rev, scale)? {
            CacheLookup::Hit(hit) => Ok(hit),
            CacheLookup::Miss(plan) => self.execute_render_plan(plan),
        }
    }

    /// Async wrapper for [`Self::render_frame_cached`]:
    /// - Cache hits bypass the render semaphore completely.
    /// - Duplicate in-flight renders for the same `(canvas, frame, rev, scale)` coalesce into one render.
    /// - Queue wait uses [`RENDER_QUEUE_TIMEOUT`] (returning [`RenderError::Overloaded`]), separate from `timeout` for the render itself.
    pub async fn render_frame_cached_async(
        self: &Arc<Self>,
        canvas_id: String,
        frame_id: String,
        requested_rev: Option<u64>,
        scale: f32,
        timeout: Duration,
    ) -> Result<(PathBuf, Vec<u8>, CachedLayout), CanvasError> {
        self.render_frame_cached_async_with_queue_timeout(
            canvas_id,
            frame_id,
            requested_rev,
            scale,
            timeout,
            RENDER_QUEUE_TIMEOUT,
        )
        .await
    }

    pub(crate) async fn render_frame_cached_async_with_queue_timeout(
        self: &Arc<Self>,
        canvas_id: String,
        frame_id: String,
        requested_rev: Option<u64>,
        scale: f32,
        render_timeout: Duration,
        queue_timeout: Duration,
    ) -> Result<(PathBuf, Vec<u8>, CachedLayout), CanvasError> {
        let svc = self.clone();
        let lookup = tokio::task::spawn_blocking(move || {
            svc.resolve_and_check_cache(&canvas_id, &frame_id, requested_rev, scale)
        })
        .await
        .map_err(|e| {
            CanvasError::Render(RenderError::Paint(format!("cache lookup failed: {e}")))
        })??;

        let plan = match lookup {
            CacheLookup::Hit(hit) => return Ok(hit),
            CacheLookup::Miss(plan) => plan,
        };

        let key = plan.key.clone();
        let mut rx = {
            let mut map = self.inflight.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = map.get(&key) {
                existing.clone()
            } else {
                let (tx, rx) = tokio::sync::watch::channel(None);
                map.insert(key.clone(), rx.clone());
                let svc = self.clone();
                // Detached task so cancelling one coalesced caller does not abort other waiters.
                tokio::spawn(async move {
                    let _guard = InFlightGuard {
                        svc: svc.clone(),
                        key,
                    };
                    let outcome: InFlightOutcome = match tokio::time::timeout(
                        queue_timeout,
                        svc.render_semaphore.clone().acquire_owned(),
                    )
                    .await
                    {
                        Err(_) => Err(InFlightError::RenderOverloaded),
                        Ok(Err(_)) => Err(InFlightError::RenderPaint("renderer closed".into())),
                        Ok(Ok(permit)) => {
                            let svc_inner = svc.clone();
                            let handle = tokio::task::spawn_blocking(move || {
                                let _permit = permit;
                                svc_inner.execute_render_plan(plan)
                            });
                            match tokio::time::timeout(render_timeout, handle).await {
                                Err(_) => Err(InFlightError::RenderTimeout),
                                Ok(Err(e)) => Err(InFlightError::RenderPaint(format!(
                                    "render task failed: {e}"
                                ))),
                                Ok(Ok(res)) => res.map_err(InFlightError::from),
                            }
                        }
                    };
                    drop(_guard);
                    let _ = tx.send(Some(outcome));
                });
                rx
            }
        };

        let guard = rx
            .wait_for(|v| v.is_some())
            .await
            .map_err(|_| CanvasError::Render(RenderError::Paint("render worker dropped".into())))?;
        match guard.as_ref().cloned() {
            Some(Ok(rendered)) => Ok(rendered),
            Some(Err(e)) => Err(e.into()),
            None => Err(CanvasError::Render(RenderError::Paint(
                "empty render outcome".into(),
            ))),
        }
    }

    #[cfg(test)]
    pub(crate) fn render_semaphore(&self) -> &Arc<Semaphore> {
        &self.render_semaphore
    }

    pub fn hit_test(
        &self,
        canvas_id: &str,
        frame_id: &str,
        x: f32,
        y: f32,
    ) -> Result<Option<String>, CanvasError> {
        if !is_safe_component(frame_id) {
            return Err(CanvasError::InvalidId(frame_id.to_string()));
        }
        if !x.is_finite() || !y.is_finite() {
            return Err(CanvasError::InvalidArgument(
                "hit_test coordinates x and y must be finite".into(),
            ));
        }
        let store_arc = self.store(canvas_id)?;
        let (frame, overrides) = {
            let store = store_arc.lock().unwrap_or_else(|e| e.into_inner());
            let frame = store
                .frame(frame_id)
                .ok_or_else(|| CanvasError::FrameNotFound(frame_id.to_string()))?;
            (frame, store.tokens.clone())
        };
        let width = frame.w.round().max(1.0) as u32;
        let html = tokens::render_html(&overrides, &frame.html);
        Ok(self.renderer.hit_test(&html, width, x, y))
    }

    /// Async wrapper for [`Self::hit_test`] running on a blocking thread with separate queue wait and execution timeout.
    pub async fn hit_test_async(
        self: &Arc<Self>,
        canvas_id: String,
        frame_id: String,
        x: f32,
        y: f32,
        timeout: Duration,
    ) -> Result<Option<String>, CanvasError> {
        let permit = tokio::time::timeout(
            RENDER_QUEUE_TIMEOUT,
            self.render_semaphore.clone().acquire_owned(),
        )
        .await
        .map_err(|_| CanvasError::Render(RenderError::Overloaded))?
        .map_err(|_| CanvasError::Render(RenderError::Paint("renderer closed".into())))?;
        let svc = self.clone();
        let handle = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            svc.hit_test(&canvas_id, &frame_id, x, y)
        });
        tokio::time::timeout(timeout, handle)
            .await
            .map_err(|_| CanvasError::Render(RenderError::Timeout))?
            .map_err(|e| {
                CanvasError::Render(RenderError::Paint(format!("hit_test task failed: {e}")))
            })?
    }
}

/// Emit the device-wide `/events` websocket notification for a committed canvas batch.
pub fn emit_canvas_rev_event(commit: &BatchCommit) {
    crate::session::emit_device_event(serde_json::json!({
        "type": "canvas_rev",
        "canvas_id": commit.canvas_id,
        "rev": commit.rev,
        "frame_ids": commit.frame_ids,
        "batch_id": commit.batch_id,
        "label": commit.label,
    }));
}
