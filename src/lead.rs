//! Lead's home, its one session id, and the control settings.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::store::Store;

// ---------------------------------------------------------------------------
// Store configuration
// ---------------------------------------------------------------------------

/// Stable daemon session id for the single Lead conversation.
pub const SESSION_ID: &str = "lead";

/// Resolve the root data directory for lead.
///
/// `~/.snippet/lead` under the user's `HOME`, or an explicit override
/// (useful for tests).
fn data_root(override_path: Option<&Path>) -> PathBuf {
    if let Some(p) = override_path {
        return p.to_path_buf();
    }
    crate::config::snippet_home().join("lead")
}

/// Workspace the Lead agent runs in — the dedicated home, never a
/// project folder.
pub fn workspace_path() -> PathBuf {
    LeadStore::default_root(None)
}

/// The one conversation file. Open always resumes this; it is never minted
/// under a project `conversations/` directory.
pub fn awaiting_user() -> bool {
    crate::session::read_session_meta(&session_state_path()).is_some_and(|state| {
        state.status == crate::harness::HarnessStatus::WaitingForInput
            && state.pending_question.is_some()
    })
}

pub fn session_state_path() -> PathBuf {
    workspace_path().join("session.json")
}

pub fn is_session_id(id: &str) -> bool {
    let id = id.trim();
    id == SESSION_ID || id == "lead/session.json"
}

// ---------------------------------------------------------------------------
// Store handle (thin; mutations serialise on the process-wide lock)
// ---------------------------------------------------------------------------

/// A thin wrapper providing interior-mutability-safe access to a store rooted
/// at a specific path.  Only serialises writes; reads are plain filesystem ops.
#[derive(Debug, Clone)]
pub struct LeadStore {
    root: PathBuf,
}

impl LeadStore {
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Convenience: data-root from env with optional override.
    pub fn default_root(override_path: Option<&Path>) -> PathBuf {
        data_root(override_path)
    }
}

/// Ensure the dedicated Lead home exists (workspace + store).
pub fn ensure_home() -> Result<PathBuf, String> {
    let root = workspace_path();
    std::fs::create_dir_all(&root).map_err(|e| format!("create lead home: {e}"))?;
    Ok(root)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // -- LeadStore ----------------------------------------------

    #[test]
    fn store_default_root_is_under_snippet_home() {
        let path = LeadStore::default_root(None);
        assert!(path.to_string_lossy().contains("lead"));
        assert_eq!(path, crate::config::snippet_home().join("lead"));
        assert!(!path.starts_with("/tmp/.snippet"));
    }

    #[test]
    fn dedicated_home_is_one_session() {
        assert_eq!(SESSION_ID, "lead");
        assert!(is_session_id(SESSION_ID));
        assert!(is_session_id("lead/session.json"));
        assert!(!is_session_id("gmata-backend-abc/conversations/x.json"));
        assert!(!is_session_id("foo/custom.json"));
        let home = workspace_path();
        assert_eq!(session_state_path(), home.join("session.json"));
        assert!(home.ends_with("lead"));
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlSettings {
    #[serde(default)]
    pub lead_session_id: Option<String>,
    #[serde(default = "default_notification_policy")]
    pub notification_policy: String,
    #[serde(default)]
    pub obligation_chase: bool,
}

fn default_notification_policy() -> String {
    "lead_only".to_string()
}

impl Default for ControlSettings {
    fn default() -> Self {
        Self {
            lead_session_id: None,
            notification_policy: default_notification_policy(),
            obligation_chase: false,
        }
    }
}

pub fn load_settings(root: &Path) -> ControlSettings {
    Store::open_cached(crate::app_store::app_db_path(root))
        .and_then(|store| store.load_control_settings())
        .unwrap_or_default()
}

pub fn save_settings(root: &Path, settings: &ControlSettings) -> Result<(), String> {
    Store::open_cached(crate::app_store::app_db_path(root))
        .map_err(|e| e.to_string())?
        .save_control_settings(settings)
        .map_err(|e| e.to_string())
}

pub fn set_lead_session(root: &Path, session_id: &str) -> Result<ControlSettings, String> {
    let mut settings = load_settings(root);
    settings.lead_session_id = Some(session_id.to_string());
    save_settings(root, &settings)?;
    Ok(settings)
}
