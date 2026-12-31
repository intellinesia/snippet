//! Pinned artifact and canvas sources for message items.
//!
//! A message item never widens access to its source. The checks here use the
//! service's existing ownership rules instead of creating grants: artifacts are
//! readable by the local human, by their owning session, and by an agent that
//! owns or is seated in that session. Canvases have no per-canvas ACL today —
//! the canvas tools already read any well-formed canvas id — so any local
//! coordination participant passes the source check. Share-link secrets and
//! signed URLs deliberately play no part in either check.

use std::fs;
use std::path::{Component, Path, PathBuf};

use serde_json::{Value, json};

use super::Refusal;
use crate::coordination::Store;

fn unavailable(message: String) -> Refusal {
    Refusal::new("source_unavailable", message)
}

fn malformed(message: String) -> Refusal {
    Refusal::new("invalid_reference", message)
}

#[derive(Debug, PartialEq, Eq)]
struct ArtifactRef {
    session: String,
    id: String,
    version: Option<u32>,
}

fn artifact_component(s: &str) -> bool {
    !s.is_empty()
        && s != "."
        && s != ".."
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '~'))
}

fn valid_session(s: &str) -> bool {
    !s.is_empty()
        && !s.contains('\\')
        && s.split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
}

fn parse_artifact_ref(raw: &str) -> Result<ArtifactRef, String> {
    let body = raw
        .trim()
        .strip_prefix("artifact:")
        .ok_or_else(|| "artifact reference must start with artifact:".to_string())?;
    let (path, version) = match body.rsplit_once('@') {
        // Only a numeric final suffix is a version delimiter. Session ids are
        // workspace-shaped and may themselves contain `@`; a non-numeric suffix
        // stays in the path and is then rejected if it makes the artifact id invalid.
        Some((path, raw_version)) if raw_version.bytes().all(|b| b.is_ascii_digit()) => {
            let version = raw_version
                .parse::<u32>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| format!("invalid artifact version `{raw_version}`"))?;
            (path, Some(version))
        }
        _ => (body, None),
    };
    let Some((session, id)) = path.rsplit_once('/') else {
        return Err("artifact reference must be artifact:<session>/<id>[@<version>]".into());
    };
    if !valid_session(session) {
        return Err(format!("invalid artifact session `{session}`"));
    }
    if !artifact_component(id) {
        return Err(format!("invalid artifact id `{id}`"));
    }
    Ok(ArtifactRef {
        session: session.to_string(),
        id: id.to_string(),
        version,
    })
}

fn safe_relative_path(raw: &str) -> Option<PathBuf> {
    let path = Path::new(raw);
    (!raw.is_empty()
        && !path.is_absolute()
        && path
            .components()
            .all(|part| matches!(part, Component::Normal(_))))
    .then(|| path.to_path_buf())
}

fn stored_size(path: &Path) -> Option<u64> {
    let meta = fs::symlink_metadata(path).ok()?;
    if meta.is_file() {
        return Some(meta.len());
    }
    if !meta.is_dir() {
        return None;
    }
    let mut total = 0u64;
    let mut stack = vec![path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(dir).ok()? {
            let entry = entry.ok()?;
            let meta = entry.metadata().ok()?;
            if meta.is_dir() {
                stack.push(entry.path());
            } else if meta.is_file() {
                total = total.checked_add(meta.len())?;
            } else {
                return None;
            }
        }
    }
    Some(total)
}

fn artifact_version(
    reference: &ArtifactRef,
) -> Result<(crate::artifacts::Artifact, crate::artifacts::Version), String> {
    let artifact = crate::artifacts::get(&reference.session, &reference.id)
        .ok_or_else(|| format!("artifact `{}` is unavailable", reference.id))?;
    let version = match reference.version {
        Some(n) => artifact
            .versions
            .iter()
            .find(|version| version.n == n)
            .cloned()
            .ok_or_else(|| format!("artifact `{}` has no version {n}", reference.id))?,
        None => artifact
            .latest()
            .cloned()
            .ok_or_else(|| format!("artifact `{}` has no versions", reference.id))?,
    };
    Ok((artifact, version))
}

fn artifact_entry_path(
    reference: &ArtifactRef,
    version: &crate::artifacts::Version,
) -> Result<(PathBuf, PathBuf), String> {
    let session_dir = crate::artifacts::session_dir_name(&reference.session);
    let dir = crate::artifacts::version_dir(&session_dir, &reference.id, version.n)
        .ok_or_else(|| format!("artifact `{}` has an invalid stored path", reference.id))?;
    if !dir.is_dir() {
        return Err(format!(
            "artifact `{}` version {} is no longer stored",
            reference.id, version.n
        ));
    }
    if version.stored_hash.is_some()
        && crate::artifacts::version_intact(&reference.session, &reference.id, version)
            != Some(true)
    {
        return Err(format!(
            "artifact `{}` version {} no longer matches its stored content",
            reference.id, version.n
        ));
    }
    let entry = safe_relative_path(&version.entry)
        .ok_or_else(|| format!("artifact `{}` has an invalid entry path", reference.id))?;
    let path = dir.join(entry);
    if !fs::symlink_metadata(&path).is_ok_and(|meta| meta.is_file()) {
        return Err(format!(
            "artifact `{}` version {} entry is unavailable",
            reference.id, version.n
        ));
    }
    Ok((dir, path))
}

pub(super) fn artifact_identity(pinned: &str) -> Option<Value> {
    let parsed = parse_artifact_ref(pinned).ok()?;
    Some(json!({"session": parsed.session, "id": parsed.id, "version": parsed.version?}))
}

fn artifact_ref_text(reference: &ArtifactRef, version: u32) -> String {
    format!(
        "artifact:{}/{}@{}",
        reference.session, reference.id, version
    )
}

/// Whoever can read a session can read its artifacts and the items sent to it.
pub(super) fn can_read_session(store: &Store, reader: (&str, &str), session: &str) -> bool {
    if reader == ("human", crate::coordination::LOCAL_HUMAN_ID) {
        return true;
    }
    match reader.0 {
        "session" => {
            reader.1 == session
                || store
                    .get_session_row(reader.1)
                    .ok()
                    .flatten()
                    .and_then(|row| row.agent_id)
                    .is_some_and(|agent| can_read_session(store, ("agent", &agent), session))
        }
        "agent" => {
            let owns = store
                .get_session_row(session)
                .ok()
                .flatten()
                .is_some_and(|row| {
                    crate::session::owner_agent_id_for(&row.id, row.agent_id.as_deref()) == reader.1
                });
            let manages = crate::coordination::origin::managing_desk(store, session).as_deref()
                == Some(reader.1);
            let seated = store.seat_of(reader.1, session).ok().flatten().is_some();
            owns || manages || seated
        }
        _ => false,
    }
}

/// Canvases are project documents in the current service: `canvas.read`
/// accepts any explicit canvas id and there is no ACL table to consult. The
/// check is therefore limited to local coordination actors, and intentionally
/// does not treat share links as grants.
pub(super) fn can_read_canvas(reader: (&str, &str)) -> bool {
    match reader {
        ("human", id) => id == crate::coordination::LOCAL_HUMAN_ID,
        ("agent", _) | ("session", _) => true,
        _ => false,
    }
}

fn ensure_audience(
    audience: &[(String, String)],
    source: &str,
    mut allowed: impl FnMut(&str, &str) -> bool,
) -> Result<(), Refusal> {
    if audience.is_empty() {
        return Err(unavailable(format!("{source} source has no audience")));
    }
    for (kind, id) in audience {
        if !allowed(kind, id) {
            return Err(Refusal::new(
                "source_not_shared",
                format!("{source} source is not readable by {kind}:{id}"),
            ));
        }
    }
    Ok(())
}

fn pin_artifact(
    store: &Store,
    audience: &[(String, String)],
    raw: &str,
) -> Result<(String, String, u64), Refusal> {
    let reference = parse_artifact_ref(raw).map_err(malformed)?;
    // Access first, so a refusal never tells an outsider which versions exist.
    ensure_audience(audience, "artifact", |kind, id| {
        can_read_session(store, (kind, id), &reference.session)
    })?;
    let (artifact, version) = artifact_version(&reference).map_err(unavailable)?;
    let (dir, _) = artifact_entry_path(&reference, &version).map_err(unavailable)?;
    let size = stored_size(&dir).ok_or_else(|| {
        unavailable(format!(
            "artifact `{}` stored size is unavailable",
            reference.id
        ))
    })?;
    Ok((
        artifact_ref_text(&reference, version.n),
        artifact.title,
        size,
    ))
}

fn open_canvas_store(canvas_id: &str) -> Result<crate::canvas::CanvasStore, String> {
    if !crate::canvas::links::is_safe_component(canvas_id) {
        return Err(format!("invalid canvas id `{canvas_id}`"));
    }
    let root = crate::canvas::canvases_root();
    if !root.join(canvas_id).is_dir() {
        return Err(format!("canvas `{canvas_id}` is unavailable"));
    }
    crate::canvas::CanvasStore::open(root, canvas_id)
        .map_err(|e| format!("canvas `{canvas_id}` is unavailable: {e}"))
}

fn pinned_canvas_frame(
    link: &crate::canvas::CanvasLink,
    rev: u64,
) -> Result<(crate::canvas::CanvasStore, crate::canvas::Frame), String> {
    let store = open_canvas_store(&link.canvas_id)?;
    if rev == 0 || rev > store.rev() {
        return Err(format!("canvas `{}` has no revision {rev}", link.canvas_id));
    }
    let frame = store
        .frame_at_rev(&link.frame_id, rev)
        .map_err(|e| {
            format!(
                "canvas `{}` revision {rev} is unavailable: {e}",
                link.canvas_id
            )
        })?
        .ok_or_else(|| {
            format!(
                "canvas `{}` frame `{}` is unavailable at revision {rev}",
                link.canvas_id, link.frame_id
            )
        })?;
    Ok((store, frame))
}

fn pin_canvas(audience: &[(String, String)], raw: &str) -> Result<(String, String, u64), Refusal> {
    let mut link = crate::canvas::parse_canvas_ref(raw).map_err(|e| malformed(e.to_string()))?;
    ensure_audience(audience, "canvas", |kind, id| can_read_canvas((kind, id)))?;
    let probe = open_canvas_store(&link.canvas_id).map_err(unavailable)?;
    let rev = link.rev.unwrap_or_else(|| probe.rev());
    let (_, frame) = pinned_canvas_frame(&link, rev).map_err(unavailable)?;
    link.rev = Some(rev);
    Ok((link.to_ref(), frame.title, frame.html.len() as u64))
}

/// Pin an artifact or canvas reference to the exact stored version/revision.
///
/// `audience` is the message's full participant list, sender included, as
/// `(kind, id)` tuples. Every member must already be allowed to read the
/// source; pinning creates no grant. The returned triple is the canonical
/// pinned reference, the source title, and the immutable source size in bytes.
pub fn pin(
    store: &Store,
    audience: &[(String, String)],
    reference: &str,
) -> Result<(String, String, u64), Refusal> {
    let reference = reference.trim();
    if reference.starts_with("artifact:") {
        pin_artifact(store, audience, reference)
    } else if reference.starts_with("canvas:") {
        pin_canvas(audience, reference)
    } else {
        Err(malformed(
            "reference must start with artifact: or canvas:".into(),
        ))
    }
}

fn open_artifact(store: &Store, reader: (&str, &str), pinned: &str) -> Option<Value> {
    let parsed = parse_artifact_ref(pinned).ok()?;
    let requested = parsed.version?;
    if !can_read_session(store, reader, &parsed.session) {
        return None;
    }
    let (artifact, version) = artifact_version(&parsed).ok()?;
    if version.n != requested {
        return None;
    }
    let (dir, entry_path) = artifact_entry_path(&parsed, &version).ok()?;
    let size = stored_size(&dir)?;
    let pinned = artifact_ref_text(&parsed, version.n);
    Some(json!({
        "kind": "artifact",
        "ref": pinned,
        "session": parsed.session,
        "id": artifact.id,
        "title": artifact.title,
        "artifact_kind": artifact.kind,
        "version": version.n,
        "created_at": version.created_at,
        "entry": version.entry,
        "path": entry_path.display().to_string(),
        "size": size,
        "hash": version.hash,
        "stored_hash": version.stored_hash,
    }))
}

fn open_canvas(reader: (&str, &str), pinned: &str) -> Option<Value> {
    let link = crate::canvas::parse_canvas_ref(pinned).ok()?;
    let rev = link.rev?;
    if !can_read_canvas(reader) {
        return None;
    }
    let (store, frame) = pinned_canvas_frame(&link, rev).ok()?;
    let size = frame.html.len() as u64;
    Some(json!({
        "kind": "canvas",
        "ref": link.to_ref(),
        "canvas_id": link.canvas_id,
        "canvas_title": store.title(),
        "frame_id": frame.id,
        "el_id": link.el_id,
        "rev": rev,
        "frame_rev": frame.rev,
        "title": frame.title,
        "x": frame.x,
        "y": frame.y,
        "w": frame.w,
        "h": frame.h,
        "html": frame.html,
        "size": size,
    }))
}

/// Open the exact pinned artifact version or canvas revision for `reader`.
///
/// `None` means unavailable or not allowed, deliberately without distinguishing
/// those cases. An unpinned reference is not accepted here: reopening must
/// never silently move to a newer version. Artifact responses carry the stored
/// entry's local `path`; canvas responses carry the exact frame `html`.
pub fn open(store: &Store, reader: (&str, &str), pinned: &str) -> Option<Value> {
    let pinned = pinned.trim();
    if pinned.starts_with("artifact:") {
        open_artifact(store, reader, pinned)
    } else if pinned.starts_with("canvas:") {
        open_canvas(reader, pinned)
    } else {
        None
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    fn human() -> (String, String) {
        (
            "human".to_string(),
            crate::coordination::LOCAL_HUMAN_ID.to_string(),
        )
    }

    fn actor(kind: &str, id: &str) -> (String, String) {
        (kind.to_string(), id.to_string())
    }

    fn session_row(id: &str) -> crate::conversations::SessionRow {
        crate::conversations::SessionRow {
            id: id.to_string(),
            workspace_key: "key".into(),
            workspace: "/tmp".into(),
            title: None,
            status: "idle".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            last_active: None,
            profile: None,
            role: "standard".into(),
            agent_id: None,
            kind: "conversation".into(),
            settled_at: None,
            keep_awake: false,
            resume_mode: "ask".into(),
            last_changes: None,
            total_changes: None,
            user_seen_at: None,
            finished_at: None,
            result_summary: None,
            pending_handoff: None,
            managed_by: "human".into(),
            taken_over: false,
        }
    }

    pub(crate) fn bind_session(store: &Store, id: &str, agent: &str) {
        store
            .create_conversation(&session_row(id), &[], "[]")
            .unwrap();
        store.set_session_role(id, "standard", Some(agent)).unwrap();
    }

    fn seat_agent(store: &Store, session: &str, agent: &str) {
        store
            .create_agent(&crate::coordination::types::Agent {
                id: agent.into(),
                display_name: agent.into(),
                handle: agent.into(),
                kind: crate::coordination::types::AgentKind::Worker,
                status: crate::coordination::types::AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        let now = "2026-01-01T00:00:00Z".to_string();
        let task = crate::coordination::Task::dispatched_to(
            format!("task-{agent}"),
            session.to_string(),
            "Task".into(),
            "scope".into(),
            vec![],
            crate::coordination::HandoffMode::Resume,
            "human",
            "human",
            now.clone(),
        );
        store.create_task(&task).unwrap();
        store
            .add_task_agent(&task.id, agent, "worker", &now)
            .unwrap();
        store.set_member_session(&task.id, agent, session).unwrap();
    }

    fn artifact_fixture() -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let unique = uuid::Uuid::new_v4().simple().to_string();
        let session = format!("s{unique}/worker");
        let file = dir.path().join("report.txt");
        fs::write(&file, "first").unwrap();
        crate::artifacts::present(&session, &file, Some("Report"), None, None).unwrap();
        fs::write(&file, "second version").unwrap();
        crate::artifacts::present(&session, &file, Some("Report"), Some("report"), None).unwrap();
        (dir, session)
    }

    #[test]
    fn artifact_pin_uses_latest_and_open_reopens_exact_versions() {
        let store = Store::open_in_memory().unwrap();
        let (_tmp, session) = artifact_fixture();
        let audience = [human()];

        let (pinned, title, size) =
            pin(&store, &audience, &format!("artifact:{session}/report")).unwrap();
        assert_eq!(pinned, format!("artifact:{session}/report@2"));
        assert_eq!(title, "Report");
        assert_eq!(size, "second version".len() as u64);

        let opened = open(
            &store,
            ("human", crate::coordination::LOCAL_HUMAN_ID),
            &pinned,
        )
        .expect("human opens pinned artifact");
        assert_eq!(opened["kind"], json!("artifact"));
        assert_eq!(opened["ref"], json!(pinned.as_str()));
        assert_eq!(opened["session"], json!(session.as_str()));
        assert_eq!(opened["id"], json!("report"));
        assert_eq!(opened["title"], json!("Report"));
        assert_eq!(opened["artifact_kind"], json!("code"));
        assert_eq!(opened["version"], json!(2));
        assert_eq!(opened["entry"], json!("report.txt"));
        assert_eq!(opened["size"], json!("second version".len() as u64));
        let path = opened["path"].as_str().unwrap();
        assert_eq!(fs::read_to_string(path).unwrap(), "second version");

        let first = format!("artifact:{session}/report@1");
        let (canonical, _, first_size) = pin(&store, &audience, &first).unwrap();
        assert_eq!(canonical, first);
        assert_eq!(first_size, "first".len() as u64);
        let opened = open(
            &store,
            ("human", crate::coordination::LOCAL_HUMAN_ID),
            &canonical,
        )
        .expect("human opens first artifact version");
        assert_eq!(opened["version"], json!(1));
        assert_eq!(
            fs::read_to_string(opened["path"].as_str().unwrap()).unwrap(),
            "first"
        );
    }

    #[test]
    fn artifact_access_is_owner_session_or_human_and_never_widened() {
        let store = Store::open_in_memory().unwrap();
        let (_tmp, session) = artifact_fixture();
        bind_session(&store, &session, "maker");
        let reference = format!("artifact:{session}/report");

        pin(&store, &[actor("agent", "maker"), human()], &reference)
            .expect("owner and human may receive the artifact");
        pin(&store, &[actor("session", &session), human()], &reference)
            .expect("owning session and human may receive the artifact");
        seat_agent(&store, &session, "seated");
        pin(&store, &[actor("agent", "seated"), human()], &reference)
            .expect("an agent seated in the source session may receive the artifact");
        let err = pin(&store, &[actor("agent", "intruder"), human()], &reference).unwrap_err();
        assert!(err.message.contains("agent:intruder"), "{err}");

        let pinned = format!("artifact:{session}/report@2");
        assert!(open(&store, ("agent", "maker"), &pinned).is_some());
        assert!(open(&store, ("session", &session), &pinned).is_some());
        assert!(open(&store, ("agent", "seated"), &pinned).is_some());
        assert!(open(&store, ("agent", "intruder"), &pinned).is_none());
    }

    #[test]
    fn artifact_tampered_version_is_unavailable() {
        let store = Store::open_in_memory().unwrap();
        let (_tmp, session) = artifact_fixture();
        let pinned = format!("artifact:{session}/report@2");
        let opened = open(
            &store,
            ("human", crate::coordination::LOCAL_HUMAN_ID),
            &pinned,
        )
        .expect("artifact opens before tampering");
        fs::write(opened["path"].as_str().unwrap(), "tampered").unwrap();

        assert!(
            open(
                &store,
                ("human", crate::coordination::LOCAL_HUMAN_ID),
                &pinned
            )
            .is_none()
        );
        assert!(pin(&store, &[human()], &pinned).is_err());
    }

    #[test]
    fn artifact_open_requires_the_pinned_version() {
        let store = Store::open_in_memory().unwrap();
        let (_tmp, session) = artifact_fixture();
        assert!(
            open(
                &store,
                ("human", crate::coordination::LOCAL_HUMAN_ID),
                &format!("artifact:{session}/report"),
            )
            .is_none(),
            "an unpinned reference must not float to the latest artifact version"
        );
        assert!(
            open(
                &store,
                ("human", crate::coordination::LOCAL_HUMAN_ID),
                &format!("artifact:{session}/report@99"),
            )
            .is_none()
        );
    }

    fn canvas_fixture() -> (String, crate::canvas::CanvasStore) {
        let id = format!("c{}", uuid::Uuid::new_v4().simple());
        let root = crate::canvas::canvases_root();
        fs::create_dir_all(&root).unwrap();
        let mut canvas = crate::canvas::CanvasStore::open(&root, &id).unwrap();
        canvas
            .apply_batch(
                "create".into(),
                vec![crate::canvas::Op::CreateFrame {
                    id: Some("frame".into()),
                    title: "Frame".into(),
                    x: 0.0,
                    y: 0.0,
                    w: 100.0,
                    h: 100.0,
                    html: "<div>first</div>".into(),
                }],
                crate::canvas::Author::agent("maker"),
                None,
            )
            .unwrap();
        canvas
            .apply_batch(
                "update".into(),
                vec![crate::canvas::Op::SetHtml {
                    frame_id: "frame".into(),
                    html: "<div>second</div>".into(),
                }],
                crate::canvas::Author::agent("maker"),
                None,
            )
            .unwrap();
        (id, canvas)
    }

    #[test]
    fn canvas_pin_uses_current_revision_and_open_reopens_exact_html() {
        let store = Store::open_in_memory().unwrap();
        let (canvas_id, _) = canvas_fixture();
        let reference = format!("canvas:{canvas_id}/frame");
        let (pinned, title, size) = pin(&store, &[human()], &reference).unwrap();
        assert_eq!(pinned, format!("canvas:{canvas_id}/frame@2"));
        assert_eq!(title, "Frame");
        let opened = open(
            &store,
            ("human", crate::coordination::LOCAL_HUMAN_ID),
            &pinned,
        )
        .expect("human opens pinned canvas frame");
        assert_eq!(opened["kind"], json!("canvas"));
        assert_eq!(opened["ref"], json!(pinned.as_str()));
        assert_eq!(opened["canvas_id"], json!(canvas_id.as_str()));
        assert_eq!(opened["frame_id"], json!("frame"));
        assert_eq!(opened["el_id"], json!(null));
        assert_eq!(opened["rev"], json!(2));
        assert_eq!(opened["frame_rev"], json!(2));
        assert_eq!(opened["title"], json!("Frame"));
        let html = opened["html"].as_str().unwrap();
        assert!(html.contains("second"), "{html}");
        assert_eq!(opened["size"], json!(html.len()));
        assert_eq!(size, html.len() as u64);

        let first = format!("canvas:{canvas_id}/frame@1");
        let opened = open(&store, ("agent", "any-local-agent"), &first)
            .expect("local agent opens exact historical canvas frame");
        assert!(opened["html"].as_str().unwrap().contains("first"));
        assert_eq!(opened["rev"], json!(1));
        assert_eq!(opened["frame_rev"], json!(1));
    }

    #[test]
    fn canvas_open_requires_pinned_revision_and_local_actor() {
        let store = Store::open_in_memory().unwrap();
        let (canvas_id, _) = canvas_fixture();
        assert!(
            open(
                &store,
                ("human", crate::coordination::LOCAL_HUMAN_ID),
                &format!("canvas:{canvas_id}/frame"),
            )
            .is_none(),
            "an unpinned reference must not float to the latest canvas revision"
        );
        assert!(
            open(
                &store,
                ("room", "somewhere"),
                &format!("canvas:{canvas_id}/frame@2"),
            )
            .is_none()
        );
        let err = pin(
            &store,
            &[actor("room", "somewhere")],
            &format!("canvas:{canvas_id}/frame"),
        )
        .unwrap_err();
        assert!(err.message.contains("room:somewhere"), "{err}");
    }

    #[test]
    fn malformed_or_missing_sources_are_refused() {
        let store = Store::open_in_memory().unwrap();
        for reference in [
            "file:report.txt",
            "artifact:",
            "artifact:missing-piece",
            "artifact:s/report@x",
            "artifact:s/report@0",
            "canvas:only-one",
            "canvas:missing/frame",
        ] {
            assert!(
                pin(&store, &[human()], reference).is_err(),
                "accepted {reference}"
            );
        }
        assert!(pin(&store, &[], "artifact:s/report@1").is_err());
    }
}
