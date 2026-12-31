//! Artifacts: deliverables the agent keeps iterating on, stored per session
//! with their versions so the user can view the latest and step back.
//!
//! ```text
//! ~/.snippet/artifacts/<session dir>/<id>/manifest.json
//! ~/.snippet/artifacts/<session dir>/<id>/v<N>/<entry and its files>
//! ```
//!
//! A version is a copy of the presented file, or of the presented folder. A
//! folder without an `index.html` is a collection and gets a generated index
//! page. Pages are served from signed `/a/...` links that never carry the
//! daemon token, under a CSP sandbox that gives each page an opaque origin.

use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const KEEP_VERSIONS: usize = 10;
const MANIFEST: &str = "manifest.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Version {
    pub n: u32,
    pub created_at: i64,
    pub entry: String,
    pub hash: String,
    pub source: String,
    /// What was stored, as opposed to `hash`, which describes the source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stored_hash: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Artifact {
    pub id: String,
    pub title: String,
    pub kind: String,
    #[serde(default)]
    pub caption: Option<String>,
    pub versions: Vec<Version>,
}

impl Artifact {
    pub fn latest(&self) -> Option<&Version> {
        self.versions.last()
    }
}

pub struct Presented {
    pub artifact: Artifact,
    pub version: u32,
    pub unchanged: bool,
    /// Local files the page references that were copied in beside it.
    pub bundled: Vec<String>,
    /// References that can't load from the artifact, with why.
    pub broken: Vec<String>,
}

const BUNDLE_FILE_MAX: u64 = 80 * 1024 * 1024;
const BUNDLE_TOTAL_MAX: u64 = 200 * 1024 * 1024;

/// Local files an HTML or SVG page refers to by relative path, resolved
/// against the page's folder: what must travel with the page for it to load
/// from the artifact server. Returns (relative path, absolute path) pairs for
/// files that exist and the reasons the rest can't be bundled.
fn page_dependencies(page: &Path) -> (Vec<(String, PathBuf)>, Vec<String>) {
    let ext = page
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase);
    if !matches!(ext.as_deref(), Some("html" | "htm" | "svg")) {
        return (Vec::new(), Vec::new());
    }
    let Ok(text) = fs::read_to_string(page) else {
        return (Vec::new(), Vec::new());
    };
    let Some(folder) = page.parent() else {
        return (Vec::new(), Vec::new());
    };
    let attr =
        regex::Regex::new(r#"(?i)\b(?:src|href|poster|data|xlink:href)\s*=\s*["']([^"']+)["']"#)
            .unwrap();
    let css = regex::Regex::new(r#"(?i)url\(\s*["']?([^"')]+)["']?\s*\)"#).unwrap();
    let srcset = regex::Regex::new(r#"(?i)\bsrcset\s*=\s*["']([^"']+)["']"#).unwrap();
    let mut refs: Vec<String> = Vec::new();
    for c in attr.captures_iter(&text).chain(css.captures_iter(&text)) {
        refs.push(c[1].trim().to_string());
    }
    for c in srcset.captures_iter(&text) {
        for part in c[1].split(',') {
            if let Some(url) = part.split_whitespace().next() {
                refs.push(url.to_string());
            }
        }
    }
    let mut found = Vec::new();
    let mut broken = Vec::new();
    for raw in refs {
        let lower = raw.to_ascii_lowercase();
        if raw.is_empty()
            || raw.starts_with('#')
            || raw.starts_with("//")
            || raw.contains("${")
            || [
                "http:",
                "https:",
                "data:",
                "blob:",
                "mailto:",
                "tel:",
                "javascript:",
                "about:",
            ]
            .iter()
            .any(|p| lower.starts_with(p))
        {
            continue;
        }
        let path = raw.split(['?', '#']).next().unwrap_or("").to_string();
        let path = path.replace("%20", " ");
        if path.is_empty() {
            continue;
        }
        if lower.starts_with("file:") || path.starts_with('/') {
            let note = format!(
                "{raw}: an absolute path can't load from the artifact; reference it relative to the page"
            );
            if !broken.contains(&note) {
                broken.push(note);
            }
            continue;
        }
        if path.split('/').any(|seg| seg == "..") {
            let note = format!(
                "{raw}: outside the page's folder; move it beside the page or present the folder"
            );
            if !broken.contains(&note) {
                broken.push(note);
            }
            continue;
        }
        let abs = folder.join(&path);
        if abs.is_file() {
            if !found.iter().any(|(r, _): &(String, PathBuf)| r == &path) {
                found.push((path, abs));
            }
        } else if !abs.exists() {
            let note = format!("{raw}: not found next to the page");
            if !broken.contains(&note) {
                broken.push(note);
            }
        }
    }
    (found, broken)
}

pub fn root() -> PathBuf {
    crate::config::snippet_home().join("artifacts")
}

pub fn session_dir_name(session: &str) -> String {
    crate::memory::session_dir_name(session)
}

fn session_dir(session: &str) -> PathBuf {
    root().join(session_dir_name(session))
}

fn safe_component(s: &str) -> bool {
    !s.is_empty()
        && s != "."
        && s != ".."
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '~'))
}

pub fn version_dir(session_dir: &str, id: &str, n: u32) -> Option<PathBuf> {
    (safe_component(session_dir) && safe_component(id))
        .then(|| root().join(session_dir).join(id).join(format!("v{n}")))
}

fn load(dir: &Path) -> Option<Artifact> {
    serde_json::from_str(&fs::read_to_string(dir.join(MANIFEST)).ok()?).ok()
}

fn save(dir: &Path, artifact: &Artifact) -> Result<(), String> {
    let text = serde_json::to_string_pretty(artifact).map_err(|e| e.to_string())?;
    let mut tmp =
        tempfile::NamedTempFile::new_in(dir).map_err(|e| format!("stage manifest: {e}"))?;
    std::io::Write::write_all(&mut tmp, text.as_bytes())
        .map_err(|e| format!("write manifest: {e}"))?;
    tmp.persist(dir.join(MANIFEST))
        .map_err(|e| format!("publish manifest: {e}"))?;
    Ok(())
}

pub fn list(session: &str) -> Vec<Artifact> {
    let Ok(entries) = fs::read_dir(session_dir(session)) else {
        return Vec::new();
    };
    let mut out: Vec<Artifact> = entries.flatten().filter_map(|e| load(&e.path())).collect();
    out.sort_by_key(|a| std::cmp::Reverse(a.latest().map(|v| v.created_at).unwrap_or(0)));
    out
}

/// Every artifact across all sessions as (session id, artifact), newest first.
pub fn list_all() -> Vec<(String, Artifact)> {
    let Ok(sessions) = fs::read_dir(root()) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for dir in sessions.flatten().take(2000) {
        let Some(name) = dir.file_name().to_str().map(str::to_string) else {
            continue;
        };
        let session = name.replace('~', "/");
        let Ok(entries) = fs::read_dir(dir.path()) else {
            continue;
        };
        out.extend(
            entries
                .flatten()
                .filter_map(|e| load(&e.path()))
                .map(|a| (session.clone(), a)),
        );
    }
    out.sort_by_key(|(_, a)| std::cmp::Reverse(a.latest().map(|v| v.created_at).unwrap_or(0)));
    out
}

const FIND_UNIQUE_SESSION_CAP: usize = 2000;

/// Resolve a bare artifact id across sessions only when it matches one document.
pub fn find_unique_by_id(id: &str) -> Option<(String, Artifact)> {
    if id.is_empty() || id == "." || id == ".." || id.contains('/') || id.contains('\\') {
        return None;
    }
    let Ok(sessions) = fs::read_dir(root()) else {
        return None;
    };
    let mut found = None;
    for (seen, dir) in sessions.flatten().enumerate() {
        // Treat cap exhaustion as ambiguous rather than returning a partial match.
        if seen >= FIND_UNIQUE_SESSION_CAP {
            return None;
        }
        let Some(name) = dir.file_name().to_str().map(str::to_string) else {
            continue;
        };
        let Some(artifact) = load(&dir.path().join(id)) else {
            continue;
        };
        if found.is_some() {
            return None;
        }
        found = Some((name.replace('~', "/"), artifact));
    }
    found
}

pub fn markdown_link(session: &str, title: &str, id: &str, version: u32) -> String {
    let label: String = title
        .chars()
        .map(|c| match c {
            '[' | ']' => ' ',
            c => c,
        })
        .collect();
    format!("[{}](artifact:{session}/{id}@{version})", label.trim())
}

pub fn get(session: &str, id: &str) -> Option<Artifact> {
    safe_component(id)
        .then(|| load(&session_dir(session).join(id)))
        .flatten()
}

pub fn delete_session(session: &str) {
    let _ = fs::remove_dir_all(session_dir(session));
}

fn slug(text: &str) -> String {
    let mut out = String::new();
    for c in text.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase());
        } else if !out.ends_with('-') && !out.is_empty() {
            out.push('-');
        }
        if out.len() >= 40 {
            break;
        }
    }
    let out = out.trim_matches('-').to_string();
    if out.is_empty() {
        "artifact".to_string()
    } else {
        out
    }
}

pub fn kind_of(path: &Path) -> &'static str {
    if path.is_dir() {
        return if path.join("index.html").is_file() {
            "html"
        } else {
            "collection"
        };
    }
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    match ext.as_str() {
        "html" | "htm" => "html",
        "md" | "markdown" | "mdx" => "markdown",
        "svg" => "svg",
        "png" | "jpg" | "jpeg" | "gif" | "webp" => "image",
        "csv" | "tsv" => "csv",
        "pdf" => "pdf",
        "wav" | "mp3" | "ogg" => "audio",
        "json" | "yaml" | "yml" | "toml" | "rs" | "dart" | "py" | "js" | "ts" | "tsx" | "go"
        | "sh" | "sql" | "txt" | "diff" | "patch" => "code",
        _ => "file",
    }
}

fn hash_path(path: &Path) -> Result<String, String> {
    let mut hasher = Sha256::new();
    if path.is_dir() {
        let mut files = Vec::new();
        collect(path, path, &mut files);
        files.sort();
        for rel in files {
            hasher.update(rel.as_bytes());
            hasher.update(fs::read(path.join(&rel)).map_err(|e| format!("read {rel}: {e}"))?);
        }
    } else {
        fs::File::open(path)
            .and_then(|mut file| std::io::copy(&mut file, &mut hasher))
            .map_err(|e| format!("read {}: {e}", path.display()))?;
    }
    Ok(hasher
        .finalize()
        .iter()
        .take(12)
        .map(|b| format!("{b:02x}"))
        .collect())
}

/// Every file in a version folder, with none of the source filters `collect`
/// applies: bundled page files can sit in folders it skips. None when anything
/// is unreadable or is not a plain file or folder, such as a symlink.
fn stored_hash(dir: &Path) -> Option<String> {
    fn walk(dir: &Path, files: &mut Vec<PathBuf>) -> Option<()> {
        if !fs::symlink_metadata(dir).ok()?.is_dir() {
            return None;
        }
        for entry in fs::read_dir(dir).ok()? {
            let entry = entry.ok()?;
            let kind = entry.file_type().ok()?;
            if kind.is_dir() {
                walk(&entry.path(), files)?;
            } else if kind.is_file() {
                files.push(entry.path());
            } else {
                return None;
            }
        }
        Some(())
    }
    let mut files = Vec::new();
    walk(dir, &mut files)?;
    files.sort();
    let mut hasher = Sha256::new();
    for path in files {
        let name = path.strip_prefix(dir).ok()?.as_os_str().as_encoded_bytes();
        let mut file = fs::File::open(&path).ok()?;
        hasher.update((name.len() as u64).to_le_bytes());
        hasher.update(name);
        let size = std::io::copy(&mut file, &mut hasher).ok()?;
        hasher.update(size.to_le_bytes());
    }
    Some(
        hasher
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect(),
    )
}

/// Whether a version still holds what was presented. None when it was stored
/// before `stored_hash` existed and its files cannot be checked.
pub fn version_intact(session: &str, id: &str, version: &Version) -> Option<bool> {
    let dir = version_dir(&session_dir_name(session), id, version.n)?;
    match &version.stored_hash {
        Some(stored) => Some(stored_hash(&dir).as_ref() == Some(stored)),
        None => {
            // The legacy source hash can vouch only for a single plain file.
            if !fs::symlink_metadata(&dir).ok()?.is_dir() {
                return None;
            }
            let mut entries = fs::read_dir(dir).ok()?;
            let entry = entries.next()?.ok()?;
            if entry.file_name() != version.entry.as_str()
                || !entry.file_type().ok()?.is_file()
                || entries.next().is_some()
            {
                return None;
            }
            (hash_path(&entry.path()).ok()? == version.hash).then_some(true)
        }
    }
}

fn collect(base: &Path, dir: &Path, out: &mut Vec<String>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if ft.is_symlink() {
            continue;
        }
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with('.') || name == "node_modules" || name == "target" {
            continue;
        }
        if ft.is_dir() {
            collect(base, &path, out);
        } else if let Ok(rel) = path.strip_prefix(base) {
            out.push(rel.to_string_lossy().to_string());
        }
    }
}

fn copy_into(source: &Path, dest: &Path) -> Result<(), String> {
    let mut files = Vec::new();
    collect(source, source, &mut files);
    for rel in files {
        let to = dest.join(&rel);
        if let Some(parent) = to.parent() {
            fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        fs::copy(source.join(&rel), &to).map_err(|e| format!("copy {rel}: {e}"))?;
    }
    Ok(())
}

/// Store `source` as a new version of an artifact: a new one titled `title`,
/// or the next version of `id`. Content identical to the latest version adds
/// nothing.
pub fn present(
    session: &str,
    source: &Path,
    title: Option<&str>,
    id: Option<&str>,
    caption: Option<String>,
) -> Result<Presented, String> {
    let base = session_dir(session);
    // Serialise name selection and manifest updates across presenters in this session.
    fs::create_dir_all(&base).map_err(|e| format!("create artifact store: {e}"))?;
    let store = fs::File::open(&base).map_err(|e| format!("open artifact store: {e}"))?;
    store
        .lock()
        .map_err(|e| format!("lock artifact store: {e}"))?;
    let mut artifact = match id {
        Some(id) => get(session, id).ok_or_else(|| {
            format!("no artifact `{id}` in this session; leave out artifact_id to create a new one")
        })?,
        None => {
            let stem = source
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("artifact");
            let title = title
                .map(str::trim)
                .filter(|t| !t.is_empty())
                .unwrap_or(stem);
            let mut id = slug(title);
            let mut n = 2;
            while base.join(&id).exists() {
                id = format!("{}-{n}", slug(title));
                n += 1;
            }
            Artifact {
                id,
                title: title.to_string(),
                kind: kind_of(source).to_string(),
                caption: None,
                versions: Vec::new(),
            }
        }
    };
    if let Some(title) = title.map(str::trim).filter(|t| !t.is_empty()) {
        artifact.title = title.to_string();
    }
    if caption.is_some() {
        artifact.caption = caption;
    }
    let (deps, mut broken) = if source.is_dir() {
        (Vec::new(), Vec::new())
    } else {
        page_dependencies(source)
    };
    let hash = {
        let base_hash = hash_path(source)?;
        if deps.is_empty() {
            base_hash
        } else {
            let mut hasher = Sha256::new();
            hasher.update(base_hash.as_bytes());
            for (rel, abs) in &deps {
                hasher.update(rel.as_bytes());
                if let Ok(meta) = fs::metadata(abs) {
                    hasher.update(meta.len().to_le_bytes());
                    if let Ok(modified) = meta.modified()
                        && let Ok(since) = modified.duration_since(std::time::UNIX_EPOCH)
                    {
                        hasher.update(since.as_nanos().to_le_bytes());
                    }
                }
            }
            hasher
                .finalize()
                .iter()
                .take(12)
                .map(|b| format!("{b:02x}"))
                .collect()
        }
    };
    // A damaged or uncheckable copy is stored again, so the caller gets one that holds.
    if let Some(last) = artifact
        .latest()
        .filter(|v| v.hash == hash && version_intact(session, &artifact.id, v) == Some(true))
    {
        let version = last.n;
        return Ok(Presented {
            artifact,
            version,
            unchanged: true,
            bundled: Vec::new(),
            broken,
        });
    }
    let mut bundled = Vec::new();
    let dir = base.join(&artifact.id);
    if id.is_none() {
        fs::create_dir(&dir).map_err(|e| format!("create artifact: {e}"))?;
    }
    let mut n = artifact.latest().map_or(0, |v| v.n);
    let dest = loop {
        n = n.checked_add(1).ok_or("no artifact versions left")?;
        let dest = dir.join(format!("v{n}"));
        match fs::create_dir(&dest) {
            Ok(()) => break dest,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(format!("reserve artifact version: {e}")),
        }
    };
    let entry = if source.is_dir() {
        copy_into(source, &dest)?;
        if !dest.join("index.html").is_file() {
            fs::write(
                dest.join("index.html"),
                collection_index(&artifact.title, &dest),
            )
            .map_err(|e| format!("write index: {e}"))?;
        }
        "index.html".to_string()
    } else {
        let name = source
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("file")
            .to_string();
        fs::copy(source, dest.join(&name)).map_err(|e| format!("copy: {e}"))?;
        let mut total = 0u64;
        for (rel, abs) in &deps {
            let len = fs::metadata(abs).map(|m| m.len()).unwrap_or(0);
            if len > BUNDLE_FILE_MAX || total + len > BUNDLE_TOTAL_MAX {
                broken.push(format!(
                    "{rel}: too large to bundle ({} MB); link it from the web or make it smaller",
                    len / (1024 * 1024)
                ));
                continue;
            }
            let target = dest.join(rel);
            if let Some(parent) = target.parent() {
                let _ = fs::create_dir_all(parent);
            }
            match fs::copy(abs, &target) {
                Ok(_) => {
                    total += len;
                    bundled.push(rel.clone());
                }
                Err(e) => broken.push(format!("{rel}: couldn't copy ({e})")),
            }
        }
        name
    };
    artifact.kind = kind_of(source).to_string();
    artifact.versions.push(Version {
        n,
        created_at: chrono::Utc::now().timestamp(),
        stored_hash: Some(stored_hash(&dest).ok_or("could not verify stored artifact files")?),
        entry,
        hash,
        source: source.display().to_string(),
    });
    let excess = artifact.versions.len().saturating_sub(KEEP_VERSIONS);
    let expired: Vec<_> = artifact.versions.drain(..excess).collect();
    save(&dir, &artifact)?;
    for old in expired {
        let _ = fs::remove_dir_all(dir.join(format!("v{}", old.n)));
    }
    let kept: Vec<u32> = artifact.versions.iter().map(|v| v.n).collect();
    crate::page_still::prune(&dir, &kept);
    if artifact.kind == "html" {
        crate::page_still::ensure(&dir, &dir.join(format!("v{n}")), &entry_of(&artifact, n), n);
    }
    Ok(Presented {
        artifact,
        version: n,
        unchanged: false,
        bundled,
        broken,
    })
}

fn escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn collection_index(title: &str, dir: &Path) -> String {
    let mut files = Vec::new();
    collect(dir, dir, &mut files);
    files.sort();
    let mut images = String::new();
    let mut others = String::new();
    for rel in &files {
        let href = rel
            .split('/')
            .map(|p| {
                p.replace('%', "%25")
                    .replace(' ', "%20")
                    .replace('#', "%23")
                    .replace('?', "%3F")
            })
            .collect::<Vec<_>>()
            .join("/");
        let name = escape(rel);
        let image = matches!(
            Path::new(rel)
                .extension()
                .and_then(|e| e.to_str())
                .map(str::to_ascii_lowercase)
                .as_deref(),
            Some("png" | "jpg" | "jpeg" | "gif" | "webp" | "svg")
        );
        if image {
            images.push_str(&format!(
                "<a class=\"tile\" href=\"{href}\"><img src=\"{href}\" alt=\"{name}\" loading=\"lazy\"><span>{name}</span></a>"
            ));
        } else {
            others.push_str(&format!("<li><a href=\"{href}\">{name}</a></li>"));
        }
    }
    let title = escape(title);
    format!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\
<title>{title}</title><style>\
:root{{color-scheme:light dark;--bg:#fff;--fg:#1a1a1a;--muted:#6b6b6b;--line:#e6e6e6}}\
@media (prefers-color-scheme:dark){{:root{{--bg:#121110;--fg:#ece9e4;--muted:#8f8a83;--line:#2a2826}}}}\
body{{margin:0;padding:24px 16px;background:var(--bg);color:var(--fg);font:15px/1.5 system-ui,sans-serif}}\
h1{{font-size:20px;margin:0 0 4px}}p{{color:var(--muted);margin:0 0 20px}}\
.grid{{display:grid;grid-template-columns:repeat(auto-fill,minmax(160px,1fr));gap:12px}}\
.tile{{display:block;color:inherit;text-decoration:none;border:1px solid var(--line);border-radius:10px;overflow:hidden}}\
.tile img{{display:block;width:100%;aspect-ratio:1;object-fit:cover;background:var(--line)}}\
.tile span{{display:block;padding:6px 8px;font-size:12px;color:var(--muted);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}}\
ul{{padding-left:18px}}a{{color:inherit}}</style></head><body>\
<h1>{title}</h1><p>{} files</p><div class=\"grid\">{images}</div><ul>{others}</ul></body></html>",
        files.len()
    )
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

fn signature(secret: &str, scope: &str, exp: i64) -> String {
    hmac_sha256(
        secret.as_bytes(),
        format!("artifact:{scope}:{exp}").as_bytes(),
    )
    .iter()
    .take(16)
    .map(|b| format!("{b:02x}"))
    .collect()
}

/// A link to one version's entry, valid for `ttl_secs`: `/a/<exp>/<sig>/<session dir>/<id>/v<n>/<entry>`.
pub fn signed_path(
    secret: &str,
    session: &str,
    id: &str,
    version: &Version,
    ttl_secs: i64,
) -> String {
    let exp = chrono::Utc::now().timestamp() + ttl_secs;
    let scope = format!("{}/{id}/v{}", session_dir_name(session), version.n);
    let entry = version
        .entry
        .split('/')
        .map(|p| {
            p.replace('%', "%25")
                .replace(' ', "%20")
                .replace('#', "%23")
                .replace('?', "%3F")
        })
        .collect::<Vec<_>>()
        .join("/");
    format!(
        "/a/{exp}/{}/{scope}/{entry}",
        signature(secret, &scope, exp)
    )
}

/// Resolve a signed link's remainder (`<session dir>/<id>/v<n>/<file>`) to a
/// file on disk, or None when the signature, expiry or path doesn't hold.
pub fn resolve_signed(secret: &str, exp: i64, sig: &str, rest: &str) -> Option<PathBuf> {
    if exp < chrono::Utc::now().timestamp() {
        return None;
    }
    let mut parts = rest.splitn(4, '/');
    let session_dir = parts.next()?;
    let id = parts.next()?;
    let version = parts.next()?;
    let file = parts.next().unwrap_or("index.html");
    let n: u32 = version.strip_prefix('v')?.parse().ok()?;
    let scope = format!("{session_dir}/{id}/v{n}");
    let expected = signature(secret, &scope, exp);
    if expected.len() != sig.len()
        || expected
            .bytes()
            .zip(sig.bytes())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            != 0
    {
        return None;
    }
    let dir = version_dir(session_dir, id, n)?;
    if file
        .split('/')
        .any(|p| p.is_empty() || p == ".." || p == "." || p.starts_with('.'))
    {
        return None;
    }
    let path = dir.join(file);
    let path = if path.is_dir() {
        path.join("index.html")
    } else {
        path
    };
    let canonical = path.canonicalize().ok()?;
    canonical
        .starts_with(dir.canonicalize().ok()?)
        .then_some(canonical)
}

fn entry_of(artifact: &Artifact, n: u32) -> String {
    artifact
        .versions
        .iter()
        .find(|v| v.n == n)
        .map(|v| v.entry.clone())
        .unwrap_or_else(|| "index.html".into())
}

/// A web page version's still, as a signed link, when one has been taken:
/// `/a-still/<exp>/<sig>/<session dir>/<id>/v<n>`. When there is none yet,
/// this starts taking it, so a later look finds it.
pub fn still_link(
    secret: &str,
    session: &str,
    artifact: &Artifact,
    version: &Version,
    ttl_secs: i64,
) -> Option<String> {
    if artifact.kind != "html" {
        return None;
    }
    let dir = session_dir(session).join(&artifact.id);
    if crate::page_still::still_path(&dir, version.n).is_none() {
        crate::page_still::ensure(
            &dir,
            &dir.join(format!("v{}", version.n)),
            &version.entry,
            version.n,
        );
        return None;
    }
    let exp = chrono::Utc::now().timestamp() + ttl_secs;
    let scope = format!(
        "{}/{}/v{}",
        session_dir_name(session),
        artifact.id,
        version.n
    );
    Some(format!(
        "/a-still/{exp}/{}/{scope}",
        signature(secret, &format!("still/{scope}"), exp)
    ))
}

/// Resolve a signed still link's remainder (`<session dir>/<id>/v<n>`) to
/// the stored picture, or None when the signature, expiry or path doesn't hold.
pub fn resolve_still(secret: &str, exp: i64, sig: &str, rest: &str) -> Option<PathBuf> {
    if exp < chrono::Utc::now().timestamp() {
        return None;
    }
    let mut parts = rest.splitn(3, '/');
    let session_dir = parts.next()?;
    let id = parts.next()?;
    let n: u32 = parts.next()?.strip_prefix('v')?.parse().ok()?;
    let scope = format!("{session_dir}/{id}/v{n}");
    let expected = signature(secret, &format!("still/{scope}"), exp);
    if expected.len() != sig.len()
        || expected
            .bytes()
            .zip(sig.bytes())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            != 0
    {
        return None;
    }
    let dir = version_dir(session_dir, id, n)?;
    crate::page_still::still_path(dir.parent()?, n)
}

pub fn content_type(path: &Path) -> &'static str {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase()
        .as_str()
    {
        "html" | "htm" => "text/html; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "json" => "application/json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "pdf" => "application/pdf",
        "woff2" => "font/woff2",
        "woff" => "font/woff",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "ogg" => "audio/ogg",
        "md" | "markdown" | "txt" | "csv" | "tsv" | "rs" | "py" | "ts" | "dart" | "go" | "sh"
        | "toml" | "yaml" | "yml" | "sql" | "diff" | "patch" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

/// The policy every artifact page is served under: a sandbox without
/// same-origin, so the page runs in an opaque origin and can't reach the
/// daemon's API, plus a short list of CDNs for scripts, styles and fonts.
pub const CSP: &str = "sandbox allow-scripts allow-popups allow-forms allow-modals allow-downloads; \
default-src 'self' 'unsafe-inline' data: blob: https://cdnjs.cloudflare.com https://cdn.jsdelivr.net https://unpkg.com https://fonts.googleapis.com https://fonts.gstatic.com; \
img-src 'self' data: blob: https:; connect-src 'self'; frame-ancestors *";

/// Zip `sources` (files, or folders kept as folders) into a temporary file
/// for download, returning its path. Zips older than an hour are cleared.
pub fn zip_to_temp(name: &str, sources: &[PathBuf]) -> Result<PathBuf, String> {
    use std::io::Write;
    let dir = crate::config::snippet_home().join("tmp").join("zips");
    fs::create_dir_all(&dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
    if let Ok(entries) = fs::read_dir(&dir) {
        let hour_ago = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
        for entry in entries.flatten() {
            if entry
                .metadata()
                .and_then(|m| m.modified())
                .is_ok_and(|t| t < hour_ago)
            {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
    let stem = slug(name.trim_end_matches(".zip"));
    let out = dir.join(format!(
        "{stem}-{}.zip",
        chrono::Utc::now().timestamp_millis()
    ));
    let file = fs::File::create(&out).map_err(|e| format!("create zip: {e}"))?;
    let mut zip = zip::ZipWriter::new(file);
    let options = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    let mut used = std::collections::HashSet::new();
    let mut add =
        |zip: &mut zip::ZipWriter<fs::File>, entry: String, path: &Path| -> Result<(), String> {
            let mut entry = entry;
            let mut n = 2;
            while !used.insert(entry.clone()) {
                entry = match entry.rsplit_once('.') {
                    Some((base, ext)) if !base.is_empty() => format!("{base}-{n}.{ext}"),
                    _ => format!("{entry}-{n}"),
                };
                n += 1;
            }
            zip.start_file(entry, options).map_err(|e| e.to_string())?;
            zip.write_all(&fs::read(path).map_err(|e| format!("read {}: {e}", path.display()))?)
                .map_err(|e| e.to_string())
        };
    for source in sources {
        let base = source
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("file")
            .to_string();
        if source.is_dir() {
            let mut files = Vec::new();
            collect(source, source, &mut files);
            files.sort();
            for rel in files {
                add(&mut zip, format!("{base}/{rel}"), &source.join(&rel))?;
            }
        } else if source.is_file() {
            add(&mut zip, base, source)?;
        }
    }
    zip.finish().map_err(|e| format!("finish zip: {e}"))?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn legacy_page_requires_only_the_original_plain_entry() {
        let session = uuid::Uuid::new_v4().to_string();
        let tmp = tempfile::tempdir().unwrap();
        let page = tmp.path().join("page.html");
        fs::write(&page, r#"<script src="missing.js"></script>"#).unwrap();
        let mut artifact = present(&session, &page, None, None, None).unwrap().artifact;
        let dir = session_dir(&session).join(&artifact.id);
        artifact.versions[0].stored_hash = None;
        save(&dir, &artifact).unwrap();
        let check = || version_intact(&session, &artifact.id, &artifact.versions[0]);
        let again = || present(&session, &page, None, Some(&artifact.id), None).unwrap();
        assert_eq!(check(), Some(true));
        assert!(again().unchanged);
        let extra = dir.join("v1/missing.js");
        fs::write(&extra, "added").unwrap();
        assert_eq!(check(), None);
        fs::remove_file(extra).unwrap();
        let entry = dir.join("v1/page.html");
        fs::remove_file(&entry).unwrap();
        symlink(&page, &entry).unwrap();
        assert_eq!(check(), None);
        assert_eq!(again().version, 2);
        assert!(again().unchanged);
        delete_session(&session);
    }

    #[test]
    fn concurrent_versions_skip_leftovers_and_publish_distinct_checked_copies() {
        let session = uuid::Uuid::new_v4().to_string();
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("first");
        fs::write(&source, "first").unwrap();
        let id = present(&session, &source, None, None, None)
            .unwrap()
            .artifact
            .id;
        let dir = session_dir(&session).join(&id);
        fs::create_dir(dir.join("v2")).unwrap();
        symlink(&source, dir.join("v2/extra")).unwrap();
        symlink(tmp.path(), dir.join("v3")).unwrap();
        let start = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            for i in 0..4 {
                let file = tmp.path().join(i.to_string());
                fs::write(&file, i.to_string()).unwrap();
                let (start, session, id) = (&start, &session, &id);
                scope.spawn(move || {
                    start.wait();
                    let made = present(session, &file, None, Some(id), None).unwrap();
                    assert!(!made.unchanged);
                    assert_eq!(made.artifact.latest().unwrap().entry, i.to_string());
                });
            }
        });
        let artifact = get(&session, &id).unwrap();
        assert_eq!(
            artifact.versions.iter().map(|v| v.n).collect::<Vec<_>>(),
            [1, 4, 5, 6, 7]
        );
        for v in &artifact.versions {
            assert!(v.stored_hash.is_some());
            assert_eq!(version_intact(&session, &id, v), Some(true));
            let copy = dir.join(format!("v{}", v.n)).join(&v.entry);
            assert_eq!(fs::read_to_string(copy).unwrap(), v.entry);
        }
        assert_eq!(fs::read_dir(dir.join("v2")).unwrap().count(), 1);
        assert_eq!(fs::read_link(dir.join("v2/extra")).unwrap(), source);
        assert_eq!(fs::read_link(dir.join("v3")).unwrap(), tmp.path());
        delete_session(&session);
    }

    #[test]
    fn a_still_link_needs_its_own_signature_and_time() {
        let scope = "sess/page/v2";
        let exp = chrono::Utc::now().timestamp() + 60;
        let page_sig = signature("k", scope, exp);
        let still_sig = signature("k", &format!("still/{scope}"), exp);
        // A page link's signature doesn't open its still, nor the other way.
        assert_ne!(page_sig, still_sig);
        assert!(resolve_still("k", exp, &page_sig, scope).is_none());
        assert!(resolve_still("k", exp - 120, &still_sig, scope).is_none());
        assert!(resolve_still("other", exp, &still_sig, scope).is_none());
        assert!(resolve_still("k", exp, &still_sig, "sess/../v2").is_none());
    }
}
