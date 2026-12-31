//! Universal reference resolution for inline chat chips.
//!
//! Contract:
//! - `POST /references/resolve {"refs": [string]}` (1..=100) -> `{"results": [Resolved]}`, one per input, same order.
//! - `GET /references/resolve?ref=<ref>` -> one `Resolved`.
//! - Accepted forms: `canvas:<canvas>[/<frame>[/<el>]][@rev]`, `artifact:<canvas>[@rev]`,
//!   `artifact:<session>/<id>[@rev]`, `task:<id>` (also `task:task:<id>`), `session:<id>`, `agent:<id>`,
//!   `thread:<thread id>[#<message id>]`, and the same as `snippet://<scheme>/<body>`. Bodies may be percent-encoded.
//! - `Resolved = {ref, kind, canonical, status, title, archived, target, error}`.
//!   `status` is `ok`, `unavailable` (missing, deleted or not visible to the user, deliberately indistinguishable)
//!   or `invalid` (malformed or unsupported). `target` is null unless `ok`; `title` is null unless `ok` and non-empty.
//!   `error = {code: malformed_ref | unsupported_scheme | not_found | internal, message}` unless `ok`.
//! - `canonical` keeps canvas and artifact revision pins and message anchors.
//! - Direct threads resolve only when the user is a participant; inbox and lane sessions never resolve.

use std::cell::OnceCell;

use axum::Json;
use axum::Router;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{Shared, api_error};
use crate::artifacts::Artifact;
use crate::canvas::CanvasService;
use crate::canvas::links::is_safe_component;
use crate::coordination::{DirectThreadSummary, LOCAL_HUMAN_ID};
use crate::store::Store;

pub const MAX_BATCH: usize = 100;
const MAX_ID_LEN: usize = 512;

pub fn router() -> Router<Shared> {
    Router::new().route("/references/resolve", get(resolve_one).post(resolve_batch))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RefKind {
    Canvas,
    Artifact,
    Task,
    Session,
    Agent,
    Thread,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Parsed {
    Canvas {
        canvas_id: String,
        frame_id: Option<String>,
        el_id: Option<String>,
        rev: Option<u64>,
    },
    Artifact {
        body: String,
        rev: Option<u64>,
    },
    Task(String),
    Session(String),
    Agent(String),
    Thread {
        thread_id: String,
        message_id: Option<String>,
    },
}

impl Parsed {
    pub fn kind(&self) -> RefKind {
        match self {
            Self::Canvas { .. } => RefKind::Canvas,
            Self::Artifact { .. } => RefKind::Artifact,
            Self::Task(_) => RefKind::Task,
            Self::Session(_) => RefKind::Session,
            Self::Agent(_) => RefKind::Agent,
            Self::Thread { .. } => RefKind::Thread,
        }
    }

    pub fn canonical(&self) -> String {
        let rev = |r: &Option<u64>| r.map(|r| format!("@{r}")).unwrap_or_default();
        match self {
            Self::Canvas {
                canvas_id,
                frame_id,
                el_id,
                rev: r,
            } => {
                let mut path = canvas_id.clone();
                for part in [frame_id, el_id].into_iter().flatten() {
                    path.push('/');
                    path.push_str(part);
                }
                format!("canvas:{path}{}", rev(r))
            }
            Self::Artifact { body, rev: r } => format!("artifact:{body}{}", rev(r)),
            Self::Task(id) => format!("task:{id}"),
            Self::Session(id) => format!("session:{id}"),
            Self::Agent(id) => format!("agent:{id}"),
            Self::Thread {
                thread_id,
                message_id,
            } => match message_id {
                Some(m) => format!("thread:{thread_id}#{m}"),
                None => format!("thread:{thread_id}"),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ParseError {
    pub kind: Option<RefKind>,
    pub code: &'static str,
    pub message: &'static str,
}

fn malformed(kind: Option<RefKind>, message: &'static str) -> ParseError {
    ParseError {
        kind,
        code: "malformed_ref",
        message,
    }
}

fn decode(s: &str) -> String {
    urlencoding::decode(s).map_or_else(|_| s.to_string(), |c| c.into_owned())
}

fn split_rev(body: &str, kind: RefKind) -> Result<(&str, Option<u64>), ParseError> {
    match body.rsplit_once('@') {
        Some((path, r)) => r
            .parse::<u64>()
            .ok()
            .filter(|_| r.bytes().all(|b| b.is_ascii_digit()))
            .map(|r| (path, Some(r)))
            .ok_or_else(|| malformed(Some(kind), "revision must be @<digits>")),
        None => Ok((body, None)),
    }
}

fn is_simple_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn is_session_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_ID_LEN
        && s.split('/').all(|p| {
            !p.is_empty()
                && p != "."
                && p != ".."
                && p.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~'))
        })
}

fn is_thread_part(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_ID_LEN
        && s.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b':' | b'_' | b'|' | b'.' | b'@' | b'-')
        })
}

pub fn parse_ref(raw: &str) -> Result<Parsed, ParseError> {
    let raw = raw.trim();
    let normalized;
    let raw = match raw.strip_prefix("snippet://") {
        Some(rest) => match rest.split_once('/') {
            Some((scheme, body)) => {
                normalized = format!("{scheme}:{body}");
                normalized.as_str()
            }
            None => return Err(malformed(None, "expected snippet://<kind>/<id>")),
        },
        None => raw,
    };
    if raw.is_empty() || raw.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(malformed(None, "reference is empty or contains whitespace"));
    }
    let Some((scheme, body)) = raw.split_once(':').filter(|(s, _)| !s.is_empty()) else {
        return Err(malformed(None, "expected <kind>:<id>"));
    };
    let kind = match scheme {
        "canvas" => RefKind::Canvas,
        "artifact" => RefKind::Artifact,
        "task" => RefKind::Task,
        "session" => RefKind::Session,
        "agent" => RefKind::Agent,
        "thread" => RefKind::Thread,
        _ => {
            return Err(ParseError {
                kind: None,
                code: "unsupported_scheme",
                message: "kind must be canvas, artifact, task, session, agent or thread",
            });
        }
    };
    if body.is_empty() {
        return Err(malformed(Some(kind), "id is empty"));
    }
    let k = Some(kind);
    match kind {
        RefKind::Canvas => {
            let (path, rev) = split_rev(body, kind)?;
            let parts: Vec<String> = path.split('/').map(decode).collect();
            if parts.len() > 3 || !parts.iter().all(|p| is_safe_component(p)) {
                return Err(malformed(
                    k,
                    "expected canvas:<canvas>[/<frame>[/<el>]][@rev]",
                ));
            }
            let mut parts = parts.into_iter();
            Ok(Parsed::Canvas {
                canvas_id: parts.next().unwrap_or_default(),
                frame_id: parts.next(),
                el_id: parts.next(),
                rev,
            })
        }
        RefKind::Artifact => {
            let (path, rev) = split_rev(body, kind)?;
            let ok = if path.contains('/') {
                is_session_id(path)
            } else {
                is_safe_component(path)
            };
            if !ok {
                return Err(malformed(
                    k,
                    "expected artifact:<canvas> or artifact:<session>/<id>",
                ));
            }
            Ok(Parsed::Artifact {
                body: path.to_string(),
                rev,
            })
        }
        RefKind::Task => {
            let id = decode(body);
            let id = id.strip_prefix("task:").unwrap_or(&id);
            if !is_simple_id(id) {
                return Err(malformed(k, "task id has invalid characters"));
            }
            Ok(Parsed::Task(id.to_string()))
        }
        RefKind::Session => {
            let id = decode(body);
            if !is_session_id(&id) {
                return Err(malformed(k, "session id has invalid characters"));
            }
            Ok(Parsed::Session(id))
        }
        RefKind::Agent => {
            let id = decode(body);
            if !is_simple_id(&id) || id.len() > 64 {
                return Err(malformed(k, "agent id has invalid characters"));
            }
            Ok(Parsed::Agent(id))
        }
        RefKind::Thread => {
            let body = decode(body);
            let (thread_id, message_id) = match body.split_once('#') {
                Some((t, m)) => (t.to_string(), Some(m.to_string())),
                None => (body, None),
            };
            if !is_thread_part(&thread_id)
                || message_id.as_deref().is_some_and(|m| !is_thread_part(m))
            {
                return Err(malformed(k, "expected thread:<thread id>[#<message id>]"));
            }
            Ok(Parsed::Thread {
                thread_id,
                message_id,
            })
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct RefError {
    pub code: &'static str,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Resolved {
    #[serde(rename = "ref")]
    pub input: String,
    pub kind: Option<RefKind>,
    pub canonical: Option<String>,
    pub status: &'static str,
    pub title: Option<String>,
    pub archived: bool,
    pub target: Option<Value>,
    pub error: Option<RefError>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SessionMeta {
    pub id: String,
    pub title: String,
    pub folder: String,
    pub status: String,
    pub settled: bool,
    pub agent_id: Option<String>,
    pub task_id: Option<String>,
    pub branch: Option<String>,
    pub managed_by: String,
}

impl From<crate::session::SessionInfo> for SessionMeta {
    fn from(s: crate::session::SessionInfo) -> Self {
        Self {
            id: s.id,
            title: s.title,
            folder: s.folder,
            status: s.status,
            settled: s.settled,
            agent_id: s.agent_id,
            task_id: s.task_id,
            branch: s.branch,
            managed_by: s.managed_by,
        }
    }
}

struct Found {
    title: String,
    archived: bool,
    target: Value,
}

enum Lookup {
    Found(Found),
    NotFound,
    Internal(String),
}

pub struct Sources<'a> {
    pub store: &'a Store,
    pub canvas: &'a CanvasService,
    pub artifact: &'a dyn Fn(&str, &str) -> Option<Artifact>,
    pub artifact_by_id: &'a dyn Fn(&str) -> Option<(String, Artifact)>,
    pub sessions: &'a dyn Fn() -> Vec<SessionMeta>,
}

pub struct Resolver<'a> {
    src: Sources<'a>,
    sessions: OnceCell<Vec<SessionMeta>>,
    directs: OnceCell<Result<Vec<DirectThreadSummary>, String>>,
}

impl<'a> Resolver<'a> {
    pub fn new(src: Sources<'a>) -> Self {
        Self {
            src,
            sessions: OnceCell::new(),
            directs: OnceCell::new(),
        }
    }

    pub fn resolve(&self, raw: &str) -> Resolved {
        let parsed = match parse_ref(raw) {
            Ok(p) => p,
            Err(e) => {
                return Resolved {
                    input: raw.to_string(),
                    kind: e.kind,
                    canonical: None,
                    status: "invalid",
                    title: None,
                    archived: false,
                    target: None,
                    error: Some(RefError {
                        code: e.code,
                        message: e.message.to_string(),
                    }),
                };
            }
        };
        let mut out = Resolved {
            input: raw.to_string(),
            kind: Some(parsed.kind()),
            canonical: Some(parsed.canonical()),
            status: "unavailable",
            title: None,
            archived: false,
            target: None,
            error: None,
        };
        match self.lookup(&parsed) {
            Lookup::Found(f) => {
                out.status = "ok";
                out.title = Some(f.title.trim().to_string()).filter(|t| !t.is_empty());
                out.archived = f.archived;
                out.target = Some(f.target);
            }
            Lookup::NotFound => {
                out.error = Some(RefError {
                    code: "not_found",
                    message: "not found or not available".into(),
                });
            }
            Lookup::Internal(e) => {
                out.error = Some(RefError {
                    code: "internal",
                    message: e,
                });
            }
        }
        out
    }

    fn lookup(&self, p: &Parsed) -> Lookup {
        match p {
            Parsed::Canvas {
                canvas_id,
                frame_id,
                el_id,
                rev,
            } => self.canvas(canvas_id, frame_id.as_deref(), el_id.as_deref(), *rev),
            Parsed::Artifact { body, rev } => match body.rsplit_once('/') {
                Some((session, id)) => self.document(session, id, *rev),
                None => match self.canvas(body, None, None, *rev) {
                    Lookup::Found(mut f) => {
                        f.target["artifact_kind"] = json!("canvas");
                        Lookup::Found(f)
                    }
                    Lookup::NotFound => match (self.src.artifact_by_id)(body) {
                        Some((session, a)) => self.document_entry(&session, &a, *rev),
                        None => Lookup::NotFound,
                    },
                    other => other,
                },
            },
            Parsed::Task(id) => self.task(id),
            Parsed::Session(id) => self.session(id),
            Parsed::Agent(id) => self.agent(id),
            Parsed::Thread {
                thread_id,
                message_id,
            } => self.thread(thread_id, message_id.as_deref()),
        }
    }

    fn canvas(
        &self,
        canvas_id: &str,
        frame_id: Option<&str>,
        el_id: Option<&str>,
        rev: Option<u64>,
    ) -> Lookup {
        if !self.src.canvas.exists(canvas_id) {
            return Lookup::NotFound;
        }
        let store = match self.src.canvas.store(canvas_id) {
            Ok(s) => s,
            Err(e) => return Lookup::Internal(e.to_string()),
        };
        let s = store.lock().unwrap_or_else(|e| e.into_inner());
        let summary = s.summary();
        if rev.is_some_and(|r| r > summary.rev) {
            return Lookup::NotFound;
        }
        let frame = match frame_id {
            None => None,
            Some(fid) => {
                let found = match rev {
                    Some(r) => s.frame_at_rev(fid, r),
                    None => Ok(s.frame(fid)),
                };
                match found {
                    Ok(Some(f)) => Some(f),
                    Ok(None) => return Lookup::NotFound,
                    Err(e) => return Lookup::Internal(e.to_string()),
                }
            }
        };
        let title = frame
            .as_ref()
            .map(|f| f.title.clone())
            .filter(|t| !t.trim().is_empty())
            .unwrap_or_else(|| summary.title.clone());
        Lookup::Found(Found {
            title,
            archived: false,
            target: json!({
                "canvas_id": canvas_id,
                "canvas_title": summary.title,
                "frame_id": frame.as_ref().map(|f| f.id.clone()),
                "el_id": el_id,
                "rev": rev,
                "latest_rev": summary.rev,
            }),
        })
    }

    fn document(&self, session: &str, id: &str, rev: Option<u64>) -> Lookup {
        let Some(a) = (self.src.artifact)(session, id) else {
            return Lookup::NotFound;
        };
        self.document_entry(session, &a, rev)
    }

    fn document_entry(&self, session: &str, a: &Artifact, rev: Option<u64>) -> Lookup {
        let latest = a.latest().map(|v| v.n as u64).unwrap_or(0);
        if rev.is_some_and(|r| r == 0 || r > latest) {
            return Lookup::NotFound;
        }
        let rev_available = rev.is_none_or(|r| a.versions.iter().any(|v| v.n as u64 == r));
        Lookup::Found(Found {
            title: a.title.clone(),
            archived: false,
            target: json!({
                "artifact_kind": "document",
                "session_id": session,
                "artifact_id": a.id,
                "subkind": a.kind,
                "rev": rev,
                "latest_rev": latest,
                "rev_available": rev_available,
            }),
        })
    }

    fn task(&self, id: &str) -> Lookup {
        match self.src.store.get_task(id) {
            Ok(Some(t)) => Lookup::Found(Found {
                title: t.title.clone(),
                archived: false,
                target: json!({
                    "task_id": t.id,
                    "status": t.status,
                    "thread_id": t.thread_id,
                    "session_id": (!t.session_id.is_empty()).then_some(&t.session_id),
                }),
            }),
            Ok(None) => Lookup::NotFound,
            Err(e) => Lookup::Internal(e.to_string()),
        }
    }

    fn session(&self, id: &str) -> Lookup {
        if crate::session::is_inbox_session_id(id) || crate::session::is_lane_session_id(id) {
            return Lookup::NotFound;
        }
        let sessions = self.sessions.get_or_init(|| (self.src.sessions)());
        let Some(s) = sessions.iter().find(|s| s.id == id) else {
            return Lookup::NotFound;
        };
        Lookup::Found(Found {
            title: s.title.clone(),
            archived: s.settled,
            target: json!({
                "session_id": s.id,
                "status": s.status,
                "folder": s.folder,
                "branch": s.branch,
                "agent_id": s.agent_id,
                "task_id": s.task_id,
                "managed_by": s.managed_by,
                "settled": s.settled,
            }),
        })
    }

    fn agent(&self, id: &str) -> Lookup {
        match self.src.store.get_agent(id) {
            Ok(Some(a)) => Lookup::Found(Found {
                title: a.display_name.clone(),
                archived: false,
                target: json!({
                    "agent_id": a.id,
                    "handle": a.handle,
                    "agent_kind": a.kind,
                    "status": a.status,
                }),
            }),
            Ok(None) => Lookup::NotFound,
            Err(e) => Lookup::Internal(e.to_string()),
        }
    }

    fn thread(&self, thread_id: &str, message_id: Option<&str>) -> Lookup {
        let found = if let Some(task_id) = thread_id.strip_prefix("task:") {
            match self.task(task_id) {
                Lookup::Found(f) => Lookup::Found(Found {
                    title: f.title,
                    archived: false,
                    target: json!({
                        "thread_id": thread_id,
                        "thread_kind": "task",
                        "task_id": task_id,
                        "status": f.target["status"],
                    }),
                }),
                other => other,
            }
        } else if thread_id.starts_with("group:") {
            match self.src.store.get_group(thread_id) {
                Ok(Some(g)) => Lookup::Found(Found {
                    title: g.title.clone(),
                    archived: g.archived_at.is_some(),
                    target: json!({
                        "thread_id": g.id,
                        "thread_kind": "group",
                        "group_id": g.id,
                        "status": g.status,
                    }),
                }),
                Ok(None) => Lookup::NotFound,
                Err(e) => Lookup::Internal(e.to_string()),
            }
        } else if thread_id.starts_with("direct:") {
            let directs = self.directs.get_or_init(|| {
                self.src
                    .store
                    .list_direct_threads("human", LOCAL_HUMAN_ID)
                    .map_err(|e| e.to_string())
            });
            match directs {
                Ok(list) => match list.iter().find(|t| t.thread_id == thread_id) {
                    Some(t) => {
                        let peer_name = (t.peer_kind == "agent")
                            .then(|| self.src.store.get_agent(&t.peer_id).ok().flatten())
                            .flatten()
                            .map(|a| a.display_name);
                        let title = peer_name.unwrap_or_else(|| t.title.clone());
                        Lookup::Found(Found {
                            title,
                            archived: false,
                            target: json!({
                                "thread_id": t.thread_id,
                                "thread_kind": "direct",
                                "peer_kind": t.peer_kind,
                                "peer_id": t.peer_id,
                            }),
                        })
                    }
                    None => Lookup::NotFound,
                },
                Err(e) => Lookup::Internal(e.clone()),
            }
        } else {
            Lookup::NotFound
        };
        let Some(mid) = message_id else {
            return found;
        };
        let mut f = match found {
            Lookup::Found(f) => f,
            other => return other,
        };
        match self.src.store.event_by_id(mid) {
            Ok(Some(e)) if e.thread_id == thread_id => {
                f.target["message_id"] = json!(e.event_id);
                f.target["sequence"] = json!(e.sequence);
                Lookup::Found(f)
            }
            Ok(_) => Lookup::NotFound,
            Err(e) => Lookup::Internal(e.to_string()),
        }
    }
}

fn resolve_all(d: &Shared, refs: &[String]) -> Vec<Resolved> {
    let artifact = |session: &str, id: &str| crate::artifacts::get(session, id);
    let artifact_by_id = |id: &str| crate::artifacts::find_unique_by_id(id);
    let sessions = || {
        crate::session::list_device_sessions()
            .into_iter()
            .map(SessionMeta::from)
            .collect()
    };
    let resolver = Resolver::new(Sources {
        store: &d.store,
        canvas: &d.canvas,
        artifact: &artifact,
        artifact_by_id: &artifact_by_id,
        sessions: &sessions,
    });
    refs.iter().map(|r| resolver.resolve(r)).collect()
}

async fn run(d: Shared, refs: Vec<String>) -> Result<Vec<Resolved>, Response> {
    tokio::task::spawn_blocking(move || resolve_all(&d, &refs))
        .await
        .map_err(|e| api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
}

#[derive(Deserialize)]
pub struct OneQuery {
    #[serde(rename = "ref")]
    reference: String,
}

async fn resolve_one(State(d): State<Shared>, Query(q): Query<OneQuery>) -> Response {
    match run(d, vec![q.reference]).await {
        Ok(mut r) => Json(r.remove(0)).into_response(),
        Err(e) => e,
    }
}

#[derive(Deserialize)]
pub struct BatchReq {
    refs: Vec<String>,
}

async fn resolve_batch(State(d): State<Shared>, Json(req): Json<BatchReq>) -> Response {
    if req.refs.is_empty() || req.refs.len() > MAX_BATCH {
        return api_error(
            StatusCode::BAD_REQUEST,
            format!("refs must hold 1..={MAX_BATCH} references"),
        );
    }
    match run(d, req.refs).await {
        Ok(results) => Json(json!({ "results": results })).into_response(),
        Err(e) => e,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::artifacts::Version;
    use crate::canvas::{Author, Op};
    use crate::coordination::Task;
    use crate::coordination::types::{Agent, AgentKind, AgentStatus};

    const TS: &str = "2026-12-01T00:00:00Z";

    struct Fixture {
        _dir: tempfile::TempDir,
        store: Store,
        canvas: CanvasService,
        canvas_id: String,
        group_id: String,
        archived_group_id: String,
        human_dm: String,
        human_dm_event: String,
        peer_dm: String,
        peer_dm_event: String,
    }

    fn agent(id: &str, name: &str) -> Agent {
        Agent {
            id: id.into(),
            display_name: name.into(),
            handle: id.into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        }
    }

    fn op(v: Value) -> Op {
        serde_json::from_value(v).unwrap()
    }

    fn fixture() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open_in_memory().unwrap();
        store.create_agent(&agent("acra", "Acra")).unwrap();
        store.create_agent(&agent("duke", "Duke")).unwrap();
        store
            .create_task(&Task::filed_by_human(
                "t-123abc".into(),
                "Ship resolver".into(),
                "d".into(),
                "s1/conversations/c1".into(),
                0,
                TS.into(),
            ))
            .unwrap();
        let group = store
            .create_group(
                "Design crew",
                ("human", LOCAL_HUMAN_ID),
                &["acra".into()],
                None,
                TS,
            )
            .unwrap();
        let archived = store
            .create_group(
                "Old crew",
                ("human", LOCAL_HUMAN_ID),
                &["duke".into()],
                None,
                TS,
            )
            .unwrap();
        store.leave_group(&archived.id, TS).unwrap();
        let human_msg = store
            .send_direct_message(("agent", "acra"), ("human", LOCAL_HUMAN_ID), "hi", "k1", TS)
            .unwrap();
        let peer_msg = store
            .send_direct_message(("agent", "acra"), ("agent", "duke"), "secret", "k2", TS)
            .unwrap();

        let canvas = CanvasService::with_stub_renderer(dir.path().join("canvases"));
        let summary = canvas.create_canvas("Q4 board").unwrap();
        {
            let store = canvas.store(&summary.canvas_id).unwrap();
            let mut s = store.lock().unwrap();
            s.apply_batch(
                "hero".into(),
                vec![op(json!({"op": "create_frame", "id": "hero", "title": "Hero v1", "html": "<div data-cv-id=\"a\">x</div>"}))],
                Author::user("u"),
                None,
            )
            .unwrap();
            s.apply_batch(
                "gone".into(),
                vec![op(json!({"op": "create_frame", "id": "gone", "title": "Gone", "html": "<div data-cv-id=\"b\">y</div>"}))],
                Author::user("u"),
                None,
            )
            .unwrap();
            s.apply_batch(
                "delete".into(),
                vec![op(json!({"op": "delete_frame", "frame_id": "gone"}))],
                Author::user("u"),
                None,
            )
            .unwrap();
        }
        Fixture {
            _dir: dir,
            store,
            canvas,
            canvas_id: summary.canvas_id,
            group_id: group.id,
            archived_group_id: archived.id,
            human_dm: human_msg.thread_id,
            human_dm_event: human_msg.event_id,
            peer_dm: peer_msg.thread_id,
            peer_dm_event: peer_msg.event_id,
        }
    }

    fn artifacts(session: &str, id: &str) -> Option<Artifact> {
        (session == "s1/conversations/c1" && id == "report").then(|| Artifact {
            id: "report".into(),
            title: "Weekly report".into(),
            kind: "markdown".into(),
            caption: None,
            versions: (3..=5)
                .map(|n| Version {
                    n,
                    created_at: n as i64,
                    entry: "index.md".into(),
                    hash: String::new(),
                    source: "agent".into(),
                    stored_hash: None,
                })
                .collect(),
        })
    }

    fn sessions() -> Vec<SessionMeta> {
        vec![SessionMeta {
            id: "s1/conversations/c1".into(),
            title: "Fix the parser".into(),
            folder: "/w".into(),
            status: "idle".into(),
            settled: true,
            agent_id: None,
            task_id: Some("t-123abc".into()),
            branch: Some("main".into()),
            managed_by: "human".into(),
        }]
    }

    fn artifact_by_id(id: &str) -> Option<(String, Artifact)> {
        (id == "report")
            .then(|| artifacts("s1/conversations/c1", id).map(|a| ("s1/conversations/c1".into(), a)))
            .flatten()
    }

    fn resolve(f: &Fixture, refs: &[&str]) -> Vec<Resolved> {
        let r = Resolver::new(Sources {
            store: &f.store,
            canvas: &f.canvas,
            artifact: &artifacts,
            artifact_by_id: &artifact_by_id,
            sessions: &sessions,
        });
        refs.iter().map(|x| r.resolve(x)).collect()
    }

    fn one(f: &Fixture, raw: &str) -> Resolved {
        resolve(f, &[raw]).remove(0)
    }

    fn assert_unavailable(r: &Resolved) {
        assert_eq!(r.status, "unavailable", "{r:?}");
        assert_eq!(r.title, None);
        assert_eq!(r.target, None);
        assert!(!r.archived);
        assert_eq!(r.error.as_ref().unwrap().code, "not_found");
        assert_eq!(
            r.error.as_ref().unwrap().message,
            "not found or not available"
        );
    }

    #[test]
    fn canvas_refs_resolve_and_keep_revision_pins() {
        let f = fixture();
        let c = &f.canvas_id;
        let r = one(&f, &format!("canvas:{c}/hero@1"));
        assert_eq!(r.status, "ok");
        assert_eq!(r.kind, Some(RefKind::Canvas));
        assert_eq!(
            r.canonical.as_deref(),
            Some(format!("canvas:{c}/hero@1").as_str())
        );
        assert_eq!(r.title.as_deref(), Some("Hero v1"));
        let t = r.target.unwrap();
        assert_eq!(t["rev"], 1);
        assert_eq!(t["latest_rev"], 3);
        assert_eq!(t["frame_id"], "hero");

        let r = one(&f, &format!("canvas:{c}"));
        assert_eq!(r.title.as_deref(), Some("Q4 board"));
        assert_eq!(r.target.unwrap()["frame_id"], Value::Null);

        let r = one(&f, &format!("snippet://canvas/{c}/hero/btn%2D1@2"));
        assert_eq!(
            r.canonical.as_deref(),
            Some(format!("canvas:{c}/hero/btn-1@2").as_str())
        );
        assert_eq!(r.target.unwrap()["el_id"], "btn-1");

        let r = one(&f, &format!("canvas:{c}/gone@2"));
        assert_eq!(
            r.status, "ok",
            "a pinned revision still shows a later-deleted frame"
        );
        assert_unavailable(&one(&f, &format!("canvas:{c}/gone")));
        assert_unavailable(&one(&f, &format!("canvas:{c}/hero@99")));
        assert_unavailable(&one(&f, "canvas:no-such-canvas/hero"));
        assert!(
            !f.canvas.exists("no-such-canvas"),
            "lookup must not create a canvas"
        );
    }

    #[test]
    fn artifact_refs_cover_documents_and_canvases() {
        let f = fixture();
        let r = one(&f, "artifact:s1/conversations/c1/report@4");
        assert_eq!(r.status, "ok");
        assert_eq!(
            r.canonical.as_deref(),
            Some("artifact:s1/conversations/c1/report@4")
        );
        assert_eq!(r.title.as_deref(), Some("Weekly report"));
        let t = r.target.unwrap();
        assert_eq!(t["artifact_kind"], "document");
        assert_eq!(t["session_id"], "s1/conversations/c1");
        assert_eq!(t["latest_rev"], 5);
        assert_eq!(t["rev_available"], true);

        let pruned = one(&f, "artifact:s1/conversations/c1/report@2")
            .target
            .unwrap();
        assert_eq!(pruned["rev_available"], false);
        assert_unavailable(&one(&f, "artifact:s1/conversations/c1/report@6"));
        assert_unavailable(&one(&f, "artifact:s1/conversations/c1/deleted"));

        let bare = one(&f, "artifact:report");
        assert_eq!(bare.status, "ok");
        assert_eq!(bare.target.unwrap()["artifact_kind"], "document");
        let bare_pinned = one(&f, "artifact:report@4");
        assert_eq!(bare_pinned.status, "ok");
        assert_eq!(bare_pinned.target.unwrap()["rev"], 4);
        assert_unavailable(&one(&f, "artifact:missing-doc"));

        let r = one(&f, &format!("artifact:{}@2", f.canvas_id));
        assert_eq!(r.status, "ok");
        assert_eq!(r.kind, Some(RefKind::Artifact));
        assert_eq!(
            r.canonical.as_deref(),
            Some(format!("artifact:{}@2", f.canvas_id).as_str())
        );
        assert_eq!(r.target.unwrap()["artifact_kind"], "canvas");
    }

    #[test]
    fn task_session_and_agent_refs() {
        let f = fixture();
        let r = one(&f, "task:t-123abc");
        assert_eq!(
            (r.status, r.title.as_deref()),
            ("ok", Some("Ship resolver"))
        );
        assert_eq!(r.target.unwrap()["status"], "todo");
        assert_eq!(
            one(&f, "task:task:t-123abc").canonical.as_deref(),
            Some("task:t-123abc")
        );
        assert_unavailable(&one(&f, "task:t-missing1"));

        let r = one(&f, "session:s1/conversations/c1");
        assert_eq!(
            (r.status, r.title.as_deref()),
            ("ok", Some("Fix the parser"))
        );
        assert!(r.archived, "a settled session is archived");
        assert_eq!(r.target.unwrap()["task_id"], "t-123abc");
        assert_eq!(one(&f, "session:s1%2Fconversations%2Fc1").status, "ok");
        assert_unavailable(&one(&f, "session:s9/conversations/c9"));
        assert_unavailable(&one(&f, "session:inbox-acra"));
        assert_unavailable(&one(&f, "session:s1/conversations/c1/lanes/lane-ab12"));

        let r = one(&f, "agent:acra");
        assert_eq!((r.status, r.title.as_deref()), ("ok", Some("Acra")));
        assert_eq!(r.target.unwrap()["agent_kind"], "worker");
        assert_unavailable(&one(&f, "agent:deleted-agent"));
    }

    #[test]
    fn thread_refs_respect_user_visibility() {
        let f = fixture();
        let r = one(&f, "thread:task:t-123abc");
        assert_eq!(
            (r.status, r.title.as_deref()),
            ("ok", Some("Ship resolver"))
        );
        assert_eq!(r.target.unwrap()["thread_kind"], "task");

        let r = one(&f, &format!("thread:{}", f.group_id));
        assert_eq!(
            (r.status, r.title.as_deref(), r.archived),
            ("ok", Some("Design crew"), false)
        );
        let r = one(&f, &format!("thread:{}", f.archived_group_id));
        assert_eq!((r.status, r.archived), ("ok", true));
        assert_eq!(r.target.unwrap()["status"], "archived");

        let r = one(&f, &format!("thread:{}", f.human_dm));
        assert_eq!((r.status, r.title.as_deref()), ("ok", Some("Acra")));
        let t = r.target.unwrap();
        assert_eq!(
            (t["thread_kind"].as_str(), t["peer_id"].as_str()),
            (Some("direct"), Some("acra"))
        );
        let anchored = one(&f, &format!("thread:{}#{}", f.human_dm, f.human_dm_event));
        assert_eq!(
            anchored.canonical,
            Some(format!("thread:{}#{}", f.human_dm, f.human_dm_event))
        );
        assert_eq!(
            anchored.target.unwrap()["message_id"],
            f.human_dm_event.as_str()
        );

        let hidden = one(&f, &format!("thread:{}", f.peer_dm));
        let missing = one(&f, "thread:direct:agent:x|agent:y");
        assert_unavailable(&hidden);
        assert_unavailable(&missing);
        assert_eq!(
            hidden.error, missing.error,
            "invisible and missing must look identical"
        );
        assert_unavailable(&one(
            &f,
            &format!("thread:{}#{}", f.human_dm, f.peer_dm_event),
        ));
        assert_unavailable(&one(
            &f,
            &format!("thread:{}#{}", f.peer_dm, f.peer_dm_event),
        ));
        assert_unavailable(&one(&f, "thread:group:nope"));
        assert_unavailable(&one(&f, "thread:task:t-missing1"));
    }

    #[test]
    fn malformed_and_unsupported_refs_are_invalid() {
        let f = fixture();
        for (raw, kind, code) in [
            ("", None, "malformed_ref"),
            ("task", None, "malformed_ref"),
            ("task:", Some(RefKind::Task), "malformed_ref"),
            ("task:has space", None, "malformed_ref"),
            ("https://example.com", None, "unsupported_scheme"),
            ("file:/etc/passwd", None, "unsupported_scheme"),
            ("canvas:a/b/c/d", Some(RefKind::Canvas), "malformed_ref"),
            ("canvas:a/..", Some(RefKind::Canvas), "malformed_ref"),
            ("canvas:a/b@x", Some(RefKind::Canvas), "malformed_ref"),
            ("artifact:../etc", Some(RefKind::Artifact), "malformed_ref"),
            ("agent:bad/id", Some(RefKind::Agent), "malformed_ref"),
            ("session:a/../b", Some(RefKind::Session), "malformed_ref"),
            ("thread:a b", None, "malformed_ref"),
            ("snippet://task", None, "malformed_ref"),
        ] {
            let r = one(&f, raw);
            assert_eq!(r.status, "invalid", "{raw}");
            assert_eq!(r.kind, kind, "{raw}");
            assert_eq!(r.error.unwrap().code, code, "{raw}");
            assert_eq!(
                (r.canonical, r.title, r.target),
                (None, None, None),
                "{raw}"
            );
        }
    }

    #[test]
    fn batch_keeps_order_and_mixes_outcomes() {
        let f = fixture();
        let peer = format!("thread:{}", f.peer_dm);
        let rs = resolve(
            &f,
            &["agent:duke", "nope:x", &peer, "task:t-123abc", "agent:duke"],
        );
        let got: Vec<_> = rs.iter().map(|r| (r.input.as_str(), r.status)).collect();
        assert_eq!(
            got,
            [
                ("agent:duke", "ok"),
                ("nope:x", "invalid"),
                (peer.as_str(), "unavailable"),
                ("task:t-123abc", "ok"),
                ("agent:duke", "ok"),
            ]
        );
        let v = serde_json::to_value(&rs[0]).unwrap();
        assert_eq!(v["ref"], "agent:duke");
        assert_eq!(v["kind"], "agent");
        assert_eq!(v["error"], Value::Null);
    }
    #[tokio::test]
    async fn route_validates_batch_and_requires_token() {
        use axum::body::Body;
        use axum::http::{Request, header};
        use tower::ServiceExt;

        let dir = tempfile::tempdir().unwrap();
        let d: Shared = std::sync::Arc::new(crate::serve::Daemon {
            config: std::sync::Mutex::new(crate::config::SnippetConfig::default()),
            config_path: dir.path().join("config.toml"),
            token: "test-secret".into(),
            hostname: "test".into(),
            sessions: tokio::sync::Mutex::new(std::collections::HashMap::new()),
            shells: crate::term::SessionTerms::new(dir.path().to_path_buf()),
            git_write: tokio::sync::Mutex::new(()),
            seen_nonces: std::sync::Mutex::new(std::collections::HashMap::new()),
            queue_hidden: std::sync::Mutex::new(std::collections::HashMap::new()),
            queue_revision: std::sync::atomic::AtomicU64::new(0),
            drain: crate::serve::DrainControl::default(),
            lead_root: dir.path().join("lead"),
            store: Store::open_in_memory().unwrap(),
            coordination_events: tokio::sync::broadcast::channel(16).0,
            recurring_root: dir.path().join("recurring"),
            canvas: std::sync::Arc::new(CanvasService::with_stub_renderer(
                dir.path().join("canvases"),
            )),
        });
        d.store.create_agent(&agent("acra", "Acra")).unwrap();
        let app = router()
            .layer(axum::middleware::from_fn_with_state(
                d.clone(),
                crate::serve::require_token,
            ))
            .with_state(d);
        let post = |body: Value, token: &str| {
            Request::post(format!("/references/resolve{token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap()
        };
        let call = |req: Request<Body>| {
            let app = app.clone();
            async move {
                let resp = app.oneshot(req).await.unwrap();
                let status = resp.status();
                let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
                    .await
                    .unwrap();
                (
                    status,
                    serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null),
                )
            }
        };

        let (st, _) = call(post(json!({"refs": ["agent:acra"]}), "")).await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);
        let (st, v) = call(post(json!({"refs": []}), "?token=test-secret")).await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert!(v["error"].as_str().unwrap().contains("1..=100"));
        let many: Vec<String> = (0..=MAX_BATCH).map(|i| format!("agent:a{i}")).collect();
        let (st, _) = call(post(json!({ "refs": many }), "?token=test-secret")).await;
        assert_eq!(st, StatusCode::BAD_REQUEST);

        let (st, v) = call(post(
            json!({"refs": ["agent:acra", "bogus"]}),
            "?token=test-secret",
        ))
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(v["results"][0]["status"], "ok");
        assert_eq!(v["results"][0]["title"], "Acra");
        assert_eq!(v["results"][1]["status"], "invalid");

        let get = Request::get("/references/resolve?token=test-secret&ref=agent%3Agone")
            .body(Body::empty())
            .unwrap();
        let (st, v) = call(get).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(v["status"], "unavailable");
        assert_eq!(v["error"]["code"], "not_found");
    }
}
