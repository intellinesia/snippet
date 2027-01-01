//! Secret vault — named secrets the agent can USE but never SEE.
//!
//! The design keeps every secret on the harness side of the line:
//! - Values live in `~/.snippet/vault.json` (mode 0600), managed via the
//!   `snippet vault` CLI and the serve API — never through the conversation.
//! - The model only ever learns NAMES (listed in the live context). It writes
//!   `$NAME` in a bash command; the referenced values are injected as env vars
//!   into the child process at spawn — the command string never contains them.
//! - Every tool result is scrubbed at the harness choke point before it enters
//!   the conversation: each secret value is replaced with `[vault:NAME]`, so
//!   even `echo $NAME` comes back redacted (as do accidental leaks in logs,
//!   files read back, or process output).
//!
//! Honest limit: scrubbing catches values verbatim. An actively adversarial
//! script can still exfiltrate via transformation (base64 etc.) — this guards
//! against accidental context leaks, not a malicious agent with shell access.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde_json::Value;

/// True when the shell would expand vault secret `name`: `$NAME` or `${NAME}` /
/// `${NAME:…}`. A bare identifier or a substring is not a use.
fn references_shell_var(command: &str, name: &str) -> bool {
    if name.is_empty() {
        return false;
    }
    let h = command.as_bytes();
    let n = name.as_bytes();
    let ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut from = 0;
    while let Some(rel) = command[from..].find(name) {
        let s = from + rel;
        let e = s + n.len();
        if s >= 1 && h[s - 1] == b'$' {
            let left_ok = s == 1 || !ident(h[s - 2]);
            let right_ok = e == h.len() || !ident(h[e]);
            if left_ok && right_ok {
                return true;
            }
        } else if s >= 2 && h[s - 1] == b'{' && h[s - 2] == b'$' {
            // `${NAME}` or `${NAME:-default}` / `${NAME:1:2}`
            if e < h.len() && (h[e] == b'}' || h[e] == b':') {
                return true;
            }
        }
        from = s + 1;
    }
    false
}

pub fn vault_path() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".snippet")
        .join("vault.json")
}

/// Minimum secret length we scrub/inject. Anything shorter would shred normal
/// text with false-positive redactions (and isn't much of a secret).
const MIN_SECRET_LEN: usize = 4;

/// The vault and its private policy metadata are off-limits to agent file tools.
/// (Defense in depth: even if read some other way, the output scrubber redacts
/// the values, whole or fragmented.)
pub fn is_protected_path(path: &std::path::Path) -> bool {
    let vault = vault_path();
    let canon = |p: &std::path::Path| p.canonicalize().unwrap_or_else(|_| p.to_path_buf());
    let target = canon(path);
    if target == canon(&vault) {
        return true;
    }
    [
        "vault.lock",
        "vault-rules.sqlite3",
        "vault-rules.sqlite3-journal",
        "vault-rules.sqlite3-wal",
        "vault-rules.sqlite3-shm",
    ]
    .iter()
    .any(|name| target == canon(&vault.with_file_name(name)))
}

/// Seed length for partial-value detection: any verbatim fragment of a secret
/// at least this long is redacted. Shorter overlaps are indistinguishable from
/// ordinary text (a 5-char coincidence is noise, not a leak) — 8 keeps false
/// positives near zero for token-shaped secrets while making fragment
/// exfiltration useless.
const PARTIAL_SEED: usize = 8;

/// Every span of `tb` that matches a run of `vb` at least PARTIAL_SEED bytes
/// long. Seeds on 8-grams of the value, then extends each hit maximally in both
/// directions so a long fragment is ONE span.
fn partial_spans(tb: &[u8], vb: &[u8]) -> Vec<(usize, usize)> {
    use std::collections::HashMap;
    let n = tb.len();
    let mut spans = Vec::new();
    if n < PARTIAL_SEED || vb.len() < PARTIAL_SEED {
        return spans;
    }
    let mut seeds: HashMap<&[u8], Vec<usize>> = HashMap::new();
    for i in 0..=vb.len() - PARTIAL_SEED {
        seeds.entry(&vb[i..i + PARTIAL_SEED]).or_default().push(i);
    }
    let mut i = 0;
    while i + PARTIAL_SEED <= n {
        if let Some(offsets) = seeds.get(&tb[i..i + PARTIAL_SEED]) {
            // Extend the best alignment as far as the bytes keep matching.
            let mut best: Option<(usize, usize)> = None;
            for &off in offsets {
                let (mut s_t, mut s_v) = (i, off);
                while s_t > 0 && s_v > 0 && tb[s_t - 1] == vb[s_v - 1] {
                    s_t -= 1;
                    s_v -= 1;
                }
                let (mut e_t, mut e_v) = (i + PARTIAL_SEED, off + PARTIAL_SEED);
                while e_t < n && e_v < vb.len() && tb[e_t] == vb[e_v] {
                    e_t += 1;
                    e_v += 1;
                }
                if best.is_none_or(|(bs, be)| e_t - s_t > be - bs) {
                    best = Some((s_t, e_t));
                }
            }
            if let Some((s, e)) = best {
                spans.push((s, e));
                i = e;
                continue;
            }
        }
        i += 1;
    }
    spans
}

/// Redact every partial match of `value` in `text`.
fn scrub_partials(text: &str, value: &str, marker: &str) -> String {
    let tb = text.as_bytes();
    let n = tb.len();
    let spans = partial_spans(tb, value.as_bytes());
    if spans.is_empty() {
        return text.to_string();
    }
    let mut redact = vec![false; n];
    for (s, e) in spans {
        redact[s..e].fill(true);
    }
    // Rebuild: each contiguous redacted run collapses to one marker.
    let mut out: Vec<u8> = Vec::with_capacity(n);
    let mut j = 0;
    while j < n {
        if redact[j] {
            out.extend_from_slice(marker.as_bytes());
            while j < n && redact[j] {
                j += 1;
            }
        } else {
            out.push(tb[j]);
            j += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Carries no parser detail: serde errors can quote a secret value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum VaultUnavailable {
    #[error("secret redaction is unavailable: the vault file (~/.snippet/vault.json) could not be read")]
    Unreadable,
    #[error("secret redaction is unavailable: the vault file (~/.snippet/vault.json) is not valid")]
    Invalid,
    /// One of [`HARNESS_FILES`]; the vault itself is fine.
    #[error(
        "secret redaction is unavailable: ~/.snippet/{0} could not be read, is not valid, repeats a key, or has a credential-like name that holds something other than text"
    )]
    Credentials(&'static str),
}

/// `None` only when there really is no vault file.
fn read_vault_file(path: &std::path::Path) -> Result<Option<Vec<u8>>, VaultUnavailable> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        // A dangling symlink also reads as NotFound, but a vault was configured.
        Err(e)
            if e.kind() == std::io::ErrorKind::NotFound
                && matches!(path.symlink_metadata(), Err(e) if e.kind() == std::io::ErrorKind::NotFound) =>
        {
            Ok(None)
        }
        Err(_) => Err(VaultUnavailable::Unreadable),
    }
}

fn parse_secrets(bytes: Option<&[u8]>) -> Result<BTreeMap<String, String>, VaultUnavailable> {
    bytes.map_or_else(
        || Ok(BTreeMap::new()),
        |b| {
            serde_json::from_slice(b)
                .and_then(|UniqueKeys(value)| serde_json::from_value(value))
                .map_err(|_| VaultUnavailable::Invalid)
        },
    )
}

#[derive(Debug, Default, Clone)]
pub struct Vault {
    secrets: BTreeMap<String, String>,
    policy_generations: BTreeMap<String, String>,
    /// Snippet's own credentials (the daemon token, provider keys, sign-in
    /// tokens), read from its config files. Scrubbed from everything the model
    /// sees like vault values, but never injected into commands: a script that
    /// needs one reads it from its file at run time.
    harness: Vec<(String, String)>,
}

#[cfg(test)]
impl Vault {
    pub(crate) fn test_with_secrets(secrets: &[(&str, &str)]) -> Self {
        let mut vault = Self::default();
        for (name, value) in secrets {
            vault.secrets.insert((*name).to_string(), (*value).to_string());
        }
        vault
    }
}

// Keep vault.json a flat JSON string map even on downgrade. A version marker
// and a bounded non-secret generation map live in legal trailing whitespace;
// older writers and formatters drop it, which invalidates previews, not secrets.
const POLICY_MARKER: &[u8] = b"\t \t\t ";
const MAX_POLICY_TRAILER: usize = 1024 * 1024;

fn read_policy_generations(bytes: &[u8]) -> BTreeMap<String, String> {
    let Some(tail) = bytes
        .rsplit(|b| *b == b'\n')
        .next()
        .and_then(|line| line.strip_prefix(POLICY_MARKER))
        .filter(|line| line.len() <= MAX_POLICY_TRAILER && line.len() % 8 == 0)
    else {
        return BTreeMap::new();
    };
    let data: Option<Vec<u8>> = tail
        .chunks_exact(8)
        .map(|chunk| {
            chunk.iter().try_fold(0, |bits, b| match b {
                b' ' => Some(bits << 1),
                b'\t' => Some((bits << 1) | 1),
                _ => None,
            })
        })
        .collect();
    let Some(mut generations) = data
        .as_deref()
        .and_then(|json| serde_json::from_slice::<BTreeMap<String, String>>(json).ok())
    else {
        return BTreeMap::new();
    };
    generations.retain(|name, id| Vault::valid_name(name) && uuid::Uuid::parse_str(id).is_ok());
    generations
}

fn append_policy_generations(
    body: &mut Vec<u8>,
    generations: &BTreeMap<String, String>,
) -> Result<(), String> {
    if generations.is_empty() {
        return Ok(());
    }
    let data = serde_json::to_vec(generations).map_err(|e| e.to_string())?;
    if data.len() > MAX_POLICY_TRAILER / 8 {
        return Err("Too many Vault rule documents.".into());
    }
    body.push(b'\n');
    body.extend_from_slice(POLICY_MARKER);
    for byte in data {
        for bit in (0..8).rev() {
            body.push(if byte & (1 << bit) == 0 { b' ' } else { b'\t' });
        }
    }
    Ok(())
}

// A stable advisory lock serializes CLI/daemon updates, including lazy metadata
// migration. Locking vault.json itself would stop working after atomic rename.
fn lock_vault() -> Result<std::fs::File, String> {
    let path = vault_path().with_file_name("vault.lock");
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(path).map_err(|e| e.to_string())?;
    file.lock().map_err(|e| e.to_string())?;
    Ok(file)
}

const HARNESS_FILES: [&str; 6] = [
    "serve.json",
    "serve.json.bak",
    "serve.token",
    "config.toml",
    "xai_auth.json",
    "chatgpt_auth.json",
];

fn sensitive_key(key: &str) -> bool {
    let k = key.to_ascii_lowercase();
    k == "token"
        || k.ends_with("api_key")
        || k.ends_with("_token")
        || k.ends_with("secret")
        || k.ends_with("password")
}

/// JSON or TOML with repeated keys refused: `Value` keeps only the last one,
/// which would hide a credential held by the first.
struct UniqueKeys(Value);

impl<'de> serde::Deserialize<'de> for UniqueKeys {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(UniqueKeysVisitor)
    }
}

struct UniqueKeysVisitor;

impl<'de> serde::de::Visitor<'de> for UniqueKeysVisitor {
    type Value = UniqueKeys;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a value without repeated keys")
    }

    fn visit_bool<E>(self, v: bool) -> Result<UniqueKeys, E> {
        Ok(UniqueKeys(v.into()))
    }

    fn visit_i64<E>(self, v: i64) -> Result<UniqueKeys, E> {
        Ok(UniqueKeys(v.into()))
    }

    fn visit_u64<E>(self, v: u64) -> Result<UniqueKeys, E> {
        Ok(UniqueKeys(v.into()))
    }

    fn visit_f64<E>(self, v: f64) -> Result<UniqueKeys, E> {
        Ok(UniqueKeys(v.into()))
    }

    fn visit_str<E>(self, v: &str) -> Result<UniqueKeys, E> {
        Ok(UniqueKeys(v.into()))
    }

    fn visit_unit<E>(self) -> Result<UniqueKeys, E> {
        Ok(UniqueKeys(Value::Null))
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<UniqueKeys, A::Error> {
        let mut items = Vec::new();
        while let Some(UniqueKeys(item)) = seq.next_element()? {
            items.push(item);
        }
        Ok(UniqueKeys(Value::Array(items)))
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<UniqueKeys, A::Error> {
        let mut out = serde_json::Map::new();
        while let Some((key, UniqueKeys(value))) = map.next_entry::<String, _>()? {
            if out.insert(key, value).is_some() {
                return Err(serde::de::Error::custom("repeated key"));
            }
        }
        Ok(UniqueKeys(Value::Object(out)))
    }
}

/// Collects the text under every credential key. `None` when such a key holds
/// anything else, since the secret could be anywhere inside it.
fn collect_credentials(value: &Value, path: &str, out: &mut Vec<(String, String)>) -> Option<()> {
    match value {
        Value::Object(map) => {
            for (k, v) in map {
                let p = if path.is_empty() {
                    k.clone()
                } else {
                    format!("{path}.{k}")
                };
                match v {
                    Value::String(s) if sensitive_key(k) => out.push((p, s.clone())),
                    Value::Null => {}
                    _ if sensitive_key(k) => return None,
                    _ => collect_credentials(v, &p, out)?,
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_credentials(item, path, out)?;
            }
        }
        _ => {}
    }
    Some(())
}

/// Every credential in one of Snippet's own files, or `None` when the file
/// can't be understood and so may hold some we don't know about.
fn file_credentials(name: &str, bytes: &[u8]) -> Option<Vec<(String, String)>> {
    let text = std::str::from_utf8(bytes).ok()?;
    if name == "serve.token" {
        let token = text.trim();
        if token.len() < 16 || token.contains(char::is_whitespace) {
            return None;
        }
        return Some(vec![("value".to_string(), token.to_string())]);
    }
    let UniqueKeys(value) = if name.ends_with(".toml") {
        // Generic traversal alone accepts documents the runtime cannot load.
        crate::config::SnippetConfig::parse_runtime(text).ok()?;
        toml::from_str(text).ok()?
    } else {
        if matches!(name, "serve.json" | "serve.json.bak") {
            let info: crate::serve::sidecar::DaemonInfo = serde_json::from_str(text).ok()?;
            if info.token.trim().len() < PARTIAL_SEED || info.token.contains(char::is_whitespace) {
                return None;
            }
        }
        serde_json::from_str(text).ok()?
    };
    let mut found = Vec::new();
    collect_credentials(value.is_object().then_some(&value)?, "", &mut found)?;
    Some(found)
}

type HarnessFile = (&'static str, Result<Option<Vec<u8>>, VaultUnavailable>);

/// The credentials in Snippet's own config files, named for the redaction
/// marker (`[secret:serve.json token]`), and the first file that is present but
/// unusable. Values shorter than a real secret are skipped so ordinary text
/// isn't shredded.
fn harness_secrets(files: &[HarnessFile]) -> (Vec<(String, String)>, Option<VaultUnavailable>) {
    let mut out = Vec::new();
    let mut fault = None;
    for (name, read) in files {
        let found = match read {
            Ok(None) => continue,
            Ok(Some(bytes)) => file_credentials(name, bytes),
            Err(_) => None,
        };
        let Some(found) = found else {
            fault.get_or_insert(VaultUnavailable::Credentials(name));
            continue;
        };
        for (key, value) in found {
            if value.len() >= PARTIAL_SEED
                && !out.iter().any(|(_, v): &(String, String)| *v == value)
            {
                out.push((format!("{name} {key}"), value));
            }
        }
    }
    (out, fault)
}

impl Vault {
    /// Skips whatever is broken, so never redact with this; use [`Vault::load_strict`].
    pub fn load() -> Self {
        Self::load_parts().0
    }

    /// A missing file → no secrets; a broken vault or credential file is an error, so
    /// callers withhold output.
    pub fn load_strict() -> Result<Self, VaultUnavailable> {
        match Self::load_parts() {
            (vault, None) => Ok(vault),
            (_, Some(fault)) => Err(fault),
        }
    }

    /// For listing and editing the vault, which a broken credential file doesn't affect.
    pub fn load_editable() -> Result<Self, VaultUnavailable> {
        match Self::load_parts() {
            (vault, None | Some(VaultUnavailable::Credentials(_))) => Ok(vault),
            (_, Some(fault)) => Err(fault),
        }
    }

    fn load_parts() -> (Self, Option<VaultUnavailable>) {
        // Keyed on the file's bytes, not its mtime: a secret changed to a
        // same-length value within one timestamp tick must never be served
        // stale, or scrubbing would miss the new value. The file is small, so
        // reading it is cheap; only the parse is skipped.
        type Cached = (Vec<u8>, Vault, Option<VaultUnavailable>);
        static CACHE: std::sync::Mutex<Option<Cached>> = std::sync::Mutex::new(None);
        let read = read_vault_file(&vault_path());
        let mut fault = read.as_ref().err().copied();
        let file = read.ok().flatten();
        let secrets = parse_secrets(file.as_deref()).unwrap_or_else(|e| {
            fault = Some(e);
            BTreeMap::new()
        });
        let bytes = file.unwrap_or_default();
        let home = crate::config::snippet_home();
        let files = HARNESS_FILES.map(|name| (name, read_vault_file(&home.join(name))));
        let mut key = bytes.clone();
        for (_, read) in &files {
            let (state, b): (u8, &[u8]) = match read {
                Ok(None) => (0, &[]),
                Ok(Some(b)) => (1, b),
                Err(_) => (2, &[]),
            };
            key.push(state);
            key.extend_from_slice(&(b.len() as u64).to_le_bytes());
            key.extend_from_slice(b);
        }
        let mut cache = CACHE.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((cached, vault, harness_fault)) = cache.as_ref()
            && *cached == key
        {
            return (vault.clone(), fault.or(*harness_fault));
        }
        let mut policy_generations = read_policy_generations(&bytes);
        policy_generations.retain(|name, _| secrets.contains_key(name));
        let (harness, harness_fault) = harness_secrets(&files);
        let vault = Self {
            secrets,
            policy_generations,
            harness,
        };
        *cache = Some((key, vault.clone(), harness_fault));
        (vault, fault.or(harness_fault))
    }

    pub fn is_empty(&self) -> bool {
        self.secrets.is_empty() && self.harness.is_empty()
    }

    pub fn names(&self) -> Vec<String> {
        self.secrets.keys().cloned().collect()
    }

    /// Valid secret name = valid env var name, uppercase convention.
    pub fn valid_name(name: &str) -> bool {
        !name.is_empty()
            && name
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_uppercase() || c == '_')
            && name
                .chars()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
    }

    pub fn set(&mut self, name: &str, value: &str) -> Result<(), String> {
        if !Self::valid_name(name) {
            return Err(format!(
                "invalid name `{name}` — use an env-var style name (A-Z, 0-9, _; e.g. STRIPE_KEY)"
            ));
        }
        if value.trim().len() < MIN_SECRET_LEN {
            return Err(format!("value too short (min {MIN_SECRET_LEN} chars)"));
        }
        let lock = lock_vault()?;
        // Saving over a vault we could not read would destroy its other secrets.
        let mut next = Self::load_editable().map_err(|e| e.to_string())?;
        let previous = next.policy_generations.remove(name);
        next.secrets
            .insert(name.to_string(), value.trim().to_string());
        next.save()?;
        *self = next;
        drop(lock);
        if let Some(old) = previous {
            crate::vault_rules::forget_retired(name, &old);
        }
        Ok(())
    }

    pub fn remove(&mut self, name: &str) -> Result<bool, String> {
        let lock = lock_vault()?;
        let mut next = Self::load_editable().map_err(|e| e.to_string())?;
        if next.secrets.remove(name).is_none() {
            return Ok(false);
        }
        let previous = next.policy_generations.remove(name);
        next.save()?;
        *self = next;
        drop(lock);
        if let Some(old) = previous {
            crate::vault_rules::forget_retired(name, &old);
        }
        Ok(true)
    }

    pub(crate) fn policy_generation(&self, name: &str) -> Option<&str> {
        self.policy_generations.get(name).map(String::as_str)
    }

    pub(crate) fn ensure_policy_generation(name: &str) -> Result<Option<String>, String> {
        let _lock = lock_vault()?;
        let mut fresh = Self::load_editable().map_err(|e| e.to_string())?;
        if !fresh.secrets.contains_key(name) {
            return Ok(None);
        }
        if let Some(id) = fresh.policy_generation(name) {
            return Ok(Some(id.to_string()));
        }
        // Never fall back to a stable name-only scope for a legacy secret. A
        // downgraded writer may have changed this name since last opening it.
        let id = uuid::Uuid::new_v4().to_string();
        fresh
            .policy_generations
            .insert(name.to_string(), id.clone());
        fresh.save()?;
        Ok(Some(id))
    }

    /// Resolve exactly one generation, atomically with the caller's authorization
    /// transaction. An old verdict can never select a rotated credential.
    pub(crate) fn with_current_secret<T>(
        name: &str,
        generation: &str,
        f: impl FnOnce(&str) -> Option<T>,
    ) -> Option<T> {
        let _guard = lock_vault().ok()?;
        let current = Self::load();
        if current.policy_generation(name) != Some(generation) {
            return None;
        }
        f(current.secrets.get(name)?)
    }

    fn save(&self) -> Result<(), String> {
        use std::io::Write;
        let path = vault_path();
        let dir = path.parent().unwrap_or_else(|| std::path::Path::new("."));
        std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
        let mut body = serde_json::to_vec_pretty(&self.secrets).map_err(|e| e.to_string())?;
        append_policy_generations(&mut body, &self.policy_generations)?;
        let tmp = dir.join(format!(
            ".vault.{}.{}.tmp",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let write_res = (|| -> std::io::Result<()> {
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
            }
            f.write_all(&body)?;
            f.sync_all()?;
            Ok(())
        })();
        if let Err(e) = write_res {
            let _ = std::fs::remove_file(&tmp);
            return Err(e.to_string());
        }
        if let Err(e) = std::fs::rename(&tmp, &path) {
            let _ = std::fs::remove_file(&tmp);
            return Err(e.to_string());
        }
        Ok(())
    }

    /// Env vars to inject for a shell command: only the secrets it references, so
    /// an unrelated script doesn't get the whole vault in its environment. A
    /// reference is the secret NAME appearing as an identifier token — this
    /// catches every access form, not just `$NAME`: `${NAME}`, Python
    /// `os.environ['NAME']`, Node `process.env.NAME`, a sourced `.env`, etc.
    pub fn env_for_command(&self, command: &str) -> Vec<(String, String)> {
        self.secrets
            .iter()
            .filter(|(name, _)| references_shell_var(command, name))
            .map(|(n, v)| (n.clone(), v.clone()))
            .collect()
    }

    /// Names of secrets a command would expand as a *shell* parameter — `$NAME`
    /// or `${NAME}` / `${NAME:…}`. Bare identifiers (`os.environ['NAME']`,
    /// comments, `echo NAME`) do not count: that was flooding approval prompts
    /// for ordinary commands that merely mentioned a similar word.
    pub fn referenced_names(&self, command: &str) -> Vec<String> {
        self.secrets
            .keys()
            .filter(|name| references_shell_var(command, name))
            .cloned()
            .collect()
    }

    /// Every (marker, form) to look for, longest form first.
    fn forms(&self) -> Vec<(String, String)> {
        let mut entries: Vec<(String, String)> = Vec::new();
        let named = self
            .secrets
            .iter()
            .map(|(name, value)| (format!("[vault:{name}]"), value))
            .chain(
                self.harness
                    .iter()
                    .map(|(name, value)| (format!("[secret:{name}]"), value)),
            );
        for (marker, value) in named {
            if value.len() < MIN_SECRET_LEN {
                continue;
            }
            // The raw value AND its JSON-escaped on-disk form: `cat`-ing a JSON
            // file emits the escaped bytes, so both representations are caught.
            entries.push((marker.clone(), value.clone()));
            if let Ok(json) = serde_json::to_string(value) {
                let escaped = json.trim_matches('"').to_string();
                if escaped != *value && escaped.len() >= MIN_SECRET_LEN {
                    entries.push((marker, escaped));
                }
            }
        }
        // Whole values first, longest first, so one secret's fragments can't
        // chew into another that shares a run with it (JWTs share headers).
        entries.sort_by(|a, b| b.1.len().cmp(&a.1.len()));
        entries
    }

    /// Bytes [`Vault::redact_range`] needs on each side to see edge-crossing secrets whole.
    pub fn context_len(&self) -> usize {
        self.forms().first().map_or(0, |(_, form)| form.len())
    }

    /// Redact `window[range]`, matching on the whole window so small pages can't be joined into a secret.
    pub fn redact_range(&self, window: &[u8], range: std::ops::Range<usize>) -> (Vec<u8>, bool) {
        let forms = self.forms();
        let mut owner: Vec<Option<usize>> = vec![None; window.len()];
        let mut mark = |s: usize, e: usize, id: usize| {
            for slot in &mut owner[s..e] {
                slot.get_or_insert(id);
            }
        };
        for (id, (_, form)) in forms.iter().enumerate() {
            for (at, candidate) in window.windows(form.len()).enumerate() {
                if candidate == form.as_bytes() {
                    mark(at, at + form.len(), id);
                }
            }
        }
        for (id, (_, form)) in forms.iter().enumerate() {
            for (s, e) in partial_spans(window, form.as_bytes()) {
                mark(s, e, id);
            }
        }
        let mut out = Vec::with_capacity(range.len());
        let mut redacted = false;
        let mut previous = None;
        for i in range {
            match owner[i] {
                None => out.push(window[i]),
                Some(id) if previous != Some(id) => {
                    out.extend_from_slice(forms[id].0.as_bytes());
                    redacted = true;
                }
                Some(_) => {}
            }
            previous = owner[i];
        }
        (out, redacted)
    }

    /// Replace every occurrence of every secret value — whole OR partial — with
    /// `[vault:NAME]`. Partial matters: `cut -c1-12 vault.json`, `${KEY:0:10}`,
    /// `head -c`, hexdump-adjacent tricks all emit fragments, and leaking a
    /// secret 8 chars at a time is still leaking it.
    pub fn scrub_str(&self, text: &str) -> String {
        let entries = self.forms();
        let mut out = text.to_string();
        for (marker, form) in &entries {
            if out.contains(form.as_str()) {
                out = out.replace(form.as_str(), marker);
            }
        }
        for (marker, form) in &entries {
            if form.len() >= PARTIAL_SEED {
                out = scrub_partials(&out, form, marker);
            }
        }
        out
    }

    /// Recursively scrub every string inside a JSON value (tool results).
    pub fn scrub_value(&self, value: &mut Value) {
        if self.secrets.is_empty() && self.harness.is_empty() {
            return;
        }
        match value {
            Value::String(s) => {
                let scrubbed = self.scrub_str(s);
                if scrubbed != *s {
                    *s = scrubbed;
                }
            }
            Value::Array(items) => {
                for item in items {
                    self.scrub_value(item);
                }
            }
            Value::Object(map) => {
                for (_, v) in map.iter_mut() {
                    self.scrub_value(v);
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_missing_vault_file_means_no_secrets() {
        let dir = tempfile::tempdir().unwrap();
        let load = |name: &str| {
            read_vault_file(&dir.path().join(name)).and_then(|b| parse_secrets(b.as_deref()))
        };
        assert_eq!(load("missing.json"), Ok(BTreeMap::new()));

        for (name, body) in [
            ("empty.json", ""),
            ("truncated.json", "{\"KEY\": \"synthetic-va"),
            ("wrong_shape.json", "{\"KEY\": 12345678}"),
        ] {
            std::fs::write(dir.path().join(name), body).unwrap();
            assert_eq!(load(name), Err(VaultUnavailable::Invalid), "{name}");
        }

        // A directory is unreadable for every user, including root in CI.
        std::fs::create_dir(dir.path().join("dir.json")).unwrap();
        assert_eq!(load("dir.json"), Err(VaultUnavailable::Unreadable));
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink("nowhere", dir.path().join("dangling.json")).unwrap();
            assert_eq!(load("dangling.json"), Err(VaultUnavailable::Unreadable));
        }
    }

    #[test]
    fn redact_range_keeps_other_bytes_exact() {
        let vault = Vault::test_with_secrets(&[("KEY", "synthetic-secret-1234")]);
        let window = [&[0xff, 0x00], b"synthetic-secret-1234".as_slice(), &[0xfe]].concat();
        let (out, redacted) = vault.redact_range(&window, 0..window.len());
        assert!(redacted);
        assert_eq!(out, [&[0xff, 0x00], b"[vault:KEY]".as_slice(), &[0xfe]].concat());

        let binary: Vec<u8> = (0..=255).collect();
        assert_eq!(vault.redact_range(&binary, 3..200), (binary[3..200].to_vec(), false));
    }

    #[test]
    fn shell_var_requires_dollar() {
        assert!(references_shell_var("echo $HELLO", "HELLO"));
        assert!(references_shell_var("echo ${HELLO}", "HELLO"));
        assert!(references_shell_var("echo ${HELLO:-x}", "HELLO"));
        assert!(!references_shell_var("echo 'hello'", "HELLO"));
        assert!(!references_shell_var("echo hello", "HELLO"));
        assert!(!references_shell_var("echo HELLO", "HELLO"));
        assert!(!references_shell_var("echo $HELLOT", "HELLO"));
        assert!(!references_shell_var("echo $XHELLO", "HELLO"));
    }
}

#[cfg(test)]
mod policy_format_tests {
    use super::*;

    #[test]
    fn policy_trailer_is_backward_compatible_and_invalid_data_fails_closed() {
        let legacy = BTreeMap::from([("EXAMPLE_KEY".to_owned(), "synthetic-value".to_owned())]);
        let old = serde_json::to_vec_pretty(&legacy).unwrap();
        assert!(read_policy_generations(&old).is_empty());
        assert!(read_policy_generations(b"").is_empty());

        let scopes = BTreeMap::from([("EXAMPLE_KEY".to_owned(), uuid::Uuid::new_v4().to_string())]);
        let mut versioned = old.clone();
        append_policy_generations(&mut versioned, &scopes).unwrap();
        assert_eq!(read_policy_generations(&versioned), scopes);
        assert_eq!(
            serde_json::from_slice::<BTreeMap<String, String>>(&versioned).unwrap(),
            legacy
        );

        versioned.pop();
        assert!(read_policy_generations(&versioned).is_empty());
        assert_eq!(
            serde_json::from_slice::<BTreeMap<String, String>>(&versioned).unwrap(),
            legacy
        );
        versioned.truncate(old.len());
        versioned.push(b'\n');
        versioned.extend_from_slice(POLICY_MARKER);
        versioned.extend_from_slice(b"        "); // decoded byte is not a JSON object
        assert!(read_policy_generations(&versioned).is_empty());
        assert_eq!(
            serde_json::from_slice::<BTreeMap<String, String>>(&versioned).unwrap(),
            legacy
        );
    }
}
