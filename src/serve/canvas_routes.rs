//! HTTP routes for the agent-first canvas backend.

use std::path::PathBuf;

use axum::extract::{Path as AxPath, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;

use super::{Shared, api_error};
use crate::canvas::tools::pin_view;
use crate::canvas::{
    Author, CanvasError, HIT_TEST_TIMEOUT, NewPin, Op, PinStatus, RENDER_TIMEOUT, RenderError,
    THUMB_LINK_TTL_SECS, canvas_id_for_workspace, emit_canvas_rev_event, links::is_safe_component,
    normalize_scale, parse_canvas_ref, signed_thumb_path, verify_signed_thumb,
};

pub fn router() -> Router<Shared> {
    Router::new()
        .route("/canvas", get(get_canvas))
        .route("/canvases", get(list_canvases).post(create_canvas))
        .route("/canvas/frames/{id}", get(get_frame))
        .route("/canvas/frames/{id}/thumb.png", get(get_frame_thumb))
        .route("/canvas/frames/{id}/layout.json", get(get_frame_layout))
        .route("/canvas/ops", get(get_ops))
        .route("/canvas/batch", post(post_batch))
        .route("/canvas/revert", post(post_revert))
        .route(
            "/canvas/pins",
            get(list_pins).post(create_pin).patch(patch_pin_body),
        )
        .route("/canvas/pins/{id}", patch(patch_pin_by_id))
        .route("/canvas/pins/{id}/replies", post(post_pin_reply))
        .route("/canvas/pins/{id}/promote", post(post_pin_promote))
        .route("/canvas/hit", post(post_hit))
        .route("/canvas/link", get(resolve_link))
        .route(
            "/a/canvas/{exp}/{sig}/{canvas_id}/{frame_id}/{rev}/{scale_millis}/thumb.png",
            get(serve_signed_thumb),
        )
        .merge(super::canvas_share_routes::router())
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct IdQuery {
    #[serde(default)]
    pub(super) canvas_id: Option<String>,
    #[serde(default)]
    pub(super) workspace: Option<String>,
}

pub(super) fn resolve_body_canvas_id(
    d: &Shared,
    body_canvas: Option<&str>,
    body_workspace: Option<&str>,
    q: &IdQuery,
) -> String {
    let non_empty = |v: Option<&str>| v.map(str::trim).filter(|s| !s.is_empty()).is_some();
    let canvas = if non_empty(body_canvas) {
        body_canvas
    } else {
        q.canvas_id.as_deref()
    };
    let workspace = if non_empty(body_workspace) {
        body_workspace
    } else {
        q.workspace.as_deref()
    };
    resolve_canvas_id(d, canvas, workspace)
}

pub(super) fn resolve_canvas_id(
    d: &Shared,
    canvas_id: Option<&str>,
    workspace: Option<&str>,
) -> String {
    if let Some(cid) = canvas_id.map(str::trim).filter(|s| !s.is_empty()) {
        return cid.to_string();
    }
    if let Some(ws) = workspace.map(str::trim).filter(|s| !s.is_empty()) {
        return canvas_id_for_workspace(&PathBuf::from(ws));
    }
    let default_ws = d
        .config
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .workspace
        .clone();
    canvas_id_for_workspace(&default_ws)
}

pub(super) fn canvas_error_response(err: CanvasError) -> Response {
    if matches!(err, CanvasError::Render(RenderError::Overloaded)) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, "2")],
            Json(json!({ "error": err.to_string() })),
        )
            .into_response();
    }
    let status = match &err {
        CanvasError::FrameNotFound(_)
        | CanvasError::BatchNotFound(_)
        | CanvasError::PinNotFound(_)
        | CanvasError::CommentNotFound(_)
        | CanvasError::ShareNotFound(_) => StatusCode::NOT_FOUND,
        CanvasError::Html(crate::canvas::html::HtmlError::TooLarge(_))
        | CanvasError::Render(RenderError::TooLarge) => StatusCode::PAYLOAD_TOO_LARGE,
        CanvasError::InvalidId(_)
        | CanvasError::EmptyBatch
        | CanvasError::InvalidArgument(_)
        | CanvasError::Html(_) => StatusCode::BAD_REQUEST,
        CanvasError::SecretRejected(_) => StatusCode::UNPROCESSABLE_ENTITY,
        CanvasError::FrameExists(_) => StatusCode::CONFLICT,
        CanvasError::Render(RenderError::Timeout) => StatusCode::GATEWAY_TIMEOUT,
        CanvasError::Render(_)
        | CanvasError::UnsupportedFormatVersion { .. }
        | CanvasError::Io(_)
        | CanvasError::Serde(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    api_error(status, err.to_string())
}

async fn list_canvases(State(d): State<Shared>) -> Response {
    let canvas = d.canvas.clone();
    match tokio::task::spawn_blocking(move || canvas.list_canvases()).await {
        Ok(Ok(list)) => Json(list).into_response(),
        Ok(Err(e)) => canvas_error_response(e),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct CreateCanvasReq {
    title: String,
}

async fn create_canvas(State(d): State<Shared>, Json(req): Json<CreateCanvasReq>) -> Response {
    let canvas = d.canvas.clone();
    match tokio::task::spawn_blocking(move || canvas.create_canvas(&req.title)).await {
        Ok(Ok(c)) => Json(json!({ "canvas_id": c.canvas_id, "title": c.title })).into_response(),
        Ok(Err(e)) => canvas_error_response(e),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize, Default)]
struct CanvasQuery {
    canvas_id: Option<String>,
    workspace: Option<String>,
    lite: Option<String>,
}

fn is_lite(flag: Option<&str>) -> bool {
    matches!(
        flag.map(str::trim).map(str::to_ascii_lowercase).as_deref(),
        Some("1" | "true" | "yes")
    )
}

#[derive(serde::Serialize)]
pub(super) struct FrameLite {
    id: String,
    title: String,
    x: f32,
    y: f32,
    w: f32,
    h: f32,
    rev: u64,
}

impl From<crate::canvas::Frame> for FrameLite {
    fn from(f: crate::canvas::Frame) -> Self {
        Self {
            id: f.id,
            title: f.title,
            x: f.x,
            y: f.y,
            w: f.w,
            h: f.h,
            rev: f.rev,
        }
    }
}

async fn get_canvas(State(d): State<Shared>, Query(q): Query<CanvasQuery>) -> Response {
    let cid = resolve_canvas_id(&d, q.canvas_id.as_deref(), q.workspace.as_deref());
    let lite = is_lite(q.lite.as_deref());
    let canvas = d.canvas.clone();
    let res = tokio::task::spawn_blocking(move || {
        let store = canvas.store(&cid)?;
        let s = store.lock().unwrap_or_else(|e| e.into_inner());
        let frames = if lite {
            let lite_frames: Vec<FrameLite> = s.frames().into_iter().map(FrameLite::from).collect();
            json!(lite_frames)
        } else {
            json!(s.frames())
        };
        Ok::<_, CanvasError>(json!({
            "canvas_id": s.canvas_id(),
            "rev": s.rev(),
            "frames": frames,
            "tokens": s.tokens(),
            "tokens_css": crate::canvas::tokens::root_css(s.token_overrides()),
        }))
    })
    .await;
    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => canvas_error_response(e),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn get_frame(
    State(d): State<Shared>,
    AxPath(id): AxPath<String>,
    Query(q): Query<CanvasQuery>,
) -> Response {
    if !is_safe_component(&id) {
        return canvas_error_response(CanvasError::InvalidId(id));
    }
    let cid = resolve_canvas_id(&d, q.canvas_id.as_deref(), q.workspace.as_deref());
    let lite = is_lite(q.lite.as_deref());
    let canvas = d.canvas.clone();
    let res = tokio::task::spawn_blocking(move || {
        let store = canvas.store(&cid)?;
        let s = store.lock().unwrap_or_else(|e| e.into_inner());
        match s.frame(&id) {
            Some(frame) => {
                let frame_val = if lite {
                    json!(FrameLite::from(frame))
                } else {
                    json!(frame)
                };
                Ok(json!({ "canvas_id": s.canvas_id(), "frame": frame_val }))
            }
            None => Err(CanvasError::FrameNotFound(id)),
        }
    })
    .await;
    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => canvas_error_response(e),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize, Default)]
struct OpsQuery {
    since: Option<u64>,
    canvas_id: Option<String>,
    workspace: Option<String>,
}

async fn get_ops(State(d): State<Shared>, Query(q): Query<OpsQuery>) -> Response {
    let cid = resolve_canvas_id(&d, q.canvas_id.as_deref(), q.workspace.as_deref());
    let since = q.since.unwrap_or(0);
    let canvas = d.canvas.clone();
    let res = tokio::task::spawn_blocking(move || {
        let store = canvas.store(&cid)?;
        let s = store.lock().unwrap_or_else(|e| e.into_inner());
        Ok::<_, CanvasError>(json!({
            "canvas_id": s.canvas_id(),
            "rev": s.rev(),
            "ops": s.ops_since(since),
        }))
    })
    .await;
    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => canvas_error_response(e),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct BatchReq {
    label: String,
    ops: Vec<Op>,
    #[serde(default)]
    canvas_id: Option<String>,
    #[serde(default)]
    workspace: Option<String>,
    #[serde(default)]
    author: Option<Author>,
    #[serde(default)]
    session: Option<String>,
}

async fn post_batch(
    State(d): State<Shared>,
    Query(iq): Query<IdQuery>,
    Json(req): Json<BatchReq>,
) -> Response {
    let cid = resolve_body_canvas_id(&d, req.canvas_id.as_deref(), req.workspace.as_deref(), &iq);
    let author = req.author.unwrap_or_else(|| Author::user("user"));
    let canvas = d.canvas.clone();
    let res = tokio::task::spawn_blocking(move || {
        let store = canvas.store(&cid)?;
        let mut s = store.lock().unwrap_or_else(|e| e.into_inner());
        s.apply_batch(req.label, req.ops, author, req.session)
    })
    .await;
    match res {
        Ok(Ok(commit)) => {
            emit_canvas_rev_event(&commit);
            Json(json!({
                "canvas_id": commit.canvas_id,
                "rev": commit.rev,
                "batch_id": commit.batch_id,
                "created_ids": commit.created_ids,
                "links": commit.links,
            }))
            .into_response()
        }
        Ok(Err(e)) => canvas_error_response(e),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct RevertReq {
    batch_id: String,
    #[serde(default)]
    canvas_id: Option<String>,
    #[serde(default)]
    workspace: Option<String>,
    #[serde(default)]
    author: Option<Author>,
    #[serde(default)]
    session: Option<String>,
}

async fn post_revert(
    State(d): State<Shared>,
    Query(iq): Query<IdQuery>,
    Json(req): Json<RevertReq>,
) -> Response {
    let cid = resolve_body_canvas_id(&d, req.canvas_id.as_deref(), req.workspace.as_deref(), &iq);
    let author = req.author.unwrap_or_else(|| Author::user("user"));
    let target_id = req.batch_id.clone();
    let canvas = d.canvas.clone();
    let res = tokio::task::spawn_blocking(move || {
        let store = canvas.store(&cid)?;
        let mut s = store.lock().unwrap_or_else(|e| e.into_inner());
        s.revert_batch(&req.batch_id, author, req.session)
    })
    .await;
    match res {
        Ok(Ok(commit)) => {
            emit_canvas_rev_event(&commit);
            Json(json!({
                "canvas_id": commit.canvas_id,
                "rev": commit.rev,
                "batch_id": commit.batch_id,
                "reverted_batch_id": target_id,
                "created_ids": commit.created_ids,
                "links": commit.links,
            }))
            .into_response()
        }
        Ok(Err(e)) => canvas_error_response(e),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

pub(super) fn pins_json(canvas_id: &str, pins: &[crate::canvas::Pin]) -> Vec<serde_json::Value> {
    pins.iter().map(|p| pin_view(canvas_id, p)).collect()
}

#[derive(Deserialize, Default)]
struct PinsQuery {
    frame_id: Option<String>,
    status: Option<PinStatus>,
    canvas_id: Option<String>,
    workspace: Option<String>,
}

async fn list_pins(State(d): State<Shared>, Query(q): Query<PinsQuery>) -> Response {
    if let Some(ref fid) = q.frame_id
        && !is_safe_component(fid)
    {
        return canvas_error_response(CanvasError::InvalidId(fid.clone()));
    }
    let cid = resolve_canvas_id(&d, q.canvas_id.as_deref(), q.workspace.as_deref());
    let canvas = d.canvas.clone();
    let res = tokio::task::spawn_blocking(move || {
        let store = canvas.store(&cid)?;
        let s = store.lock().unwrap_or_else(|e| e.into_inner());
        Ok::<_, CanvasError>(json!({
            "canvas_id": s.canvas_id(),
            "pins": pins_json(s.canvas_id(), &s.pins(q.frame_id.as_deref(), q.status)),
        }))
    })
    .await;
    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => canvas_error_response(e),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct CreatePinReq {
    frame_id: String,
    #[serde(default)]
    el_id: Option<String>,
    #[serde(default)]
    rev: Option<u64>,
    dx: f32,
    dy: f32,
    text: String,
    #[serde(default)]
    author: Option<Author>,
    #[serde(default)]
    canvas_id: Option<String>,
    #[serde(default)]
    workspace: Option<String>,
}

pub(super) async fn run_pin_op<F>(d: &Shared, cid: String, status: StatusCode, f: F) -> Response
where
    F: FnOnce(&mut crate::canvas::CanvasStore) -> Result<crate::canvas::Pin, CanvasError>
        + Send
        + 'static,
{
    let canvas = d.canvas.clone();
    let res = tokio::task::spawn_blocking(move || {
        let store = canvas.store(&cid)?;
        let mut s = store.lock().unwrap_or_else(|e| e.into_inner());
        let pin = f(&mut s)?;
        Ok::<_, CanvasError>(pin_view(s.canvas_id(), &pin))
    })
    .await;
    match res {
        Ok(Ok(pin)) => (status, Json(json!({ "pin": pin }))).into_response(),
        Ok(Err(e)) => canvas_error_response(e),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn create_pin(
    State(d): State<Shared>,
    Query(iq): Query<IdQuery>,
    Json(req): Json<CreatePinReq>,
) -> Response {
    let cid = resolve_body_canvas_id(&d, req.canvas_id.as_deref(), req.workspace.as_deref(), &iq);
    let author = req.author.unwrap_or_else(|| Author::user("user"));
    let new = NewPin {
        frame_id: req.frame_id,
        el_id: req.el_id,
        rev: req.rev,
        dx: req.dx,
        dy: req.dy,
        text: req.text,
    };
    run_pin_op(&d, cid, StatusCode::CREATED, move |s| {
        s.add_pin(new, author, None)
    })
    .await
}

#[derive(Deserialize)]
struct PatchPinReq {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    status: Option<PinStatus>,
    #[serde(default)]
    reply: Option<String>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    author: Option<Author>,
    #[serde(default)]
    canvas_id: Option<String>,
    #[serde(default)]
    workspace: Option<String>,
}

async fn patch_pin_body(
    State(d): State<Shared>,
    Query(iq): Query<IdQuery>,
    Json(req): Json<PatchPinReq>,
) -> Response {
    let Some(id) = req.id.clone().filter(|s| !s.is_empty()) else {
        return api_error(StatusCode::BAD_REQUEST, "missing pin id");
    };
    patch_pin_inner(d, id, req, iq).await
}

async fn patch_pin_by_id(
    State(d): State<Shared>,
    AxPath(id): AxPath<String>,
    Query(iq): Query<IdQuery>,
    Json(req): Json<PatchPinReq>,
) -> Response {
    patch_pin_inner(d, id, req, iq).await
}

async fn patch_pin_inner(d: Shared, id: String, req: PatchPinReq, iq: IdQuery) -> Response {
    let cid = resolve_body_canvas_id(&d, req.canvas_id.as_deref(), req.workspace.as_deref(), &iq);
    let author = req.author.unwrap_or_else(|| Author::user("user"));
    run_pin_op(&d, cid, StatusCode::OK, move |s| {
        s.update_pin(&id, req.status, req.reply, req.text, author, None)
    })
    .await
}

#[derive(Deserialize)]
struct ReplyReq {
    text: String,
    #[serde(default)]
    author: Option<Author>,
    #[serde(default)]
    canvas_id: Option<String>,
    #[serde(default)]
    workspace: Option<String>,
}

async fn post_pin_reply(
    State(d): State<Shared>,
    AxPath(id): AxPath<String>,
    Query(iq): Query<IdQuery>,
    Json(req): Json<ReplyReq>,
) -> Response {
    let cid = resolve_body_canvas_id(&d, req.canvas_id.as_deref(), req.workspace.as_deref(), &iq);
    let author = req.author.unwrap_or_else(|| Author::user("user"));
    run_pin_op(&d, cid, StatusCode::CREATED, move |s| {
        if req.text.trim().is_empty() {
            return Err(CanvasError::InvalidArgument(
                "comment text cannot be empty".into(),
            ));
        }
        s.reply_pin(&id, &req.text, author, None)
    })
    .await
}

#[derive(Deserialize)]
struct PromoteReq {
    to_kind: String,
    to_id: String,
    #[serde(default)]
    note: Option<String>,
    #[serde(default)]
    canvas_id: Option<String>,
    #[serde(default)]
    workspace: Option<String>,
}

fn author_label(a: &Author) -> String {
    match a.kind {
        crate::canvas::AuthorKind::User => "user".to_string(),
        crate::canvas::AuthorKind::Agent => format!("agent {}", a.id),
        crate::canvas::AuthorKind::Guest => format!("guest {}", a.id),
    }
}

/// The instruction an agent receives for a thread: anchor link, the thread verbatim, how to close it.
fn instruction_body(
    canvas_id: &str,
    frame_title: &str,
    pin: &crate::canvas::Pin,
    note: Option<&str>,
) -> String {
    let link = crate::canvas::CanvasLink::new(
        canvas_id,
        &pin.frame_id,
        pin.el_id.clone(),
        (pin.rev > 0).then_some(pin.rev),
    );
    let mut body = format!(
        "Act on this canvas comment: {}\n<canvas_thread canvas_id=\"{canvas_id}\" pin_id=\"{}\" status=\"{}\">\n",
        crate::canvas::format_markdown_link(frame_title, &link),
        pin.id,
        match pin.status {
            PinStatus::Open => "open",
            PinStatus::Resolved => "resolved",
        },
    );
    for c in &pin.comments {
        body.push_str(&format!("{}: {}\n", author_label(&c.author), c.text));
    }
    body.push_str("</canvas_thread>\n");
    if let Some(note) = note.map(str::trim).filter(|n| !n.is_empty()) {
        body.push_str(&format!("Note: {note}\n"));
    }
    body.push_str(&format!(
        "When done, reply on the thread and resolve it with canvas_pins (canvas_id `{canvas_id}`, pin_id `{}`).",
        pin.id
    ));
    body
}

/// POST /canvas/pins/{id}/promote: hand a thread to an agent's desk or a session as a direct
/// message from the user. The recipient owns what happens next; the thread records the hand-off.
async fn post_pin_promote(
    State(d): State<Shared>,
    AxPath(id): AxPath<String>,
    Query(iq): Query<IdQuery>,
    Json(req): Json<PromoteReq>,
) -> Response {
    if !is_safe_component(&id) {
        return canvas_error_response(CanvasError::InvalidId(id));
    }
    let to_kind = req.to_kind.trim().to_string();
    let to_id = req.to_id.trim().to_string();
    if to_kind != "agent" && to_kind != "session" {
        return api_error(StatusCode::BAD_REQUEST, "to_kind must be agent or session");
    }
    if to_id.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "to_id is required");
    }
    let cid = resolve_body_canvas_id(&d, req.canvas_id.as_deref(), req.workspace.as_deref(), &iq);
    let canvas = d.canvas.clone();
    let lookup_cid = cid.clone();
    let lookup_id = id.clone();
    let found = tokio::task::spawn_blocking(move || {
        let store = canvas.store(&lookup_cid)?;
        let s = store.lock().unwrap_or_else(|e| e.into_inner());
        let pin = s
            .pin(&lookup_id)
            .ok_or_else(|| CanvasError::PinNotFound(lookup_id.clone()))?;
        let title = s
            .frame(&pin.frame_id)
            .map(|f| f.title)
            .unwrap_or_else(|| pin.frame_id.clone());
        Ok::<_, CanvasError>((s.canvas_id().to_string(), title, pin))
    })
    .await;
    let (canvas_id, title, pin) = match found {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => return canvas_error_response(e),
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let body = instruction_body(&canvas_id, &title, &pin, req.note.as_deref());
    let last_comment = pin.comments.last().map(|c| c.id.as_str()).unwrap_or("");
    let send: super::direct::DirectSendReq = match serde_json::from_value(json!({
        "from_kind": "human",
        "from_id": crate::coordination::LOCAL_HUMAN_ID,
        "to_kind": to_kind,
        "to_id": to_id,
        "body": body,
        "idempotency_key": format!("canvas-promote:{canvas_id}:{}:{last_comment}:{to_kind}:{to_id}", pin.id),
    })) {
        Ok(v) => v,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let sent = super::direct::direct_send_message(State(d.clone()), Json(send)).await;
    if sent.status() != StatusCode::ACCEPTED {
        return sent;
    }
    let bytes = match axum::body::to_bytes(sent.into_body(), 4 * 1024 * 1024).await {
        Ok(b) => b,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let message: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
    let message_id = message["event_id"].as_str().map(str::to_string);
    let res = run_pin_op(&d, cid, StatusCode::OK, move |s| {
        s.record_instruction(&id, &to_kind, &to_id, message_id, Author::user("user"))
    })
    .await;
    if res.status() != StatusCode::OK {
        return res;
    }
    let bytes = match axum::body::to_bytes(res.into_body(), 4 * 1024 * 1024).await {
        Ok(b) => b,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let mut out: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
    out["message"] = message;
    (StatusCode::ACCEPTED, Json(out)).into_response()
}

#[derive(Deserialize, Default)]
struct RenderQuery {
    scale: Option<f32>,
    rev: Option<u64>,
    canvas_id: Option<String>,
    workspace: Option<String>,
}

pub(super) fn png_response(bytes: Vec<u8>) -> Response {
    (
        [
            (header::CONTENT_TYPE, "image/png"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::REFERRER_POLICY, "no-referrer"),
            (header::CACHE_CONTROL, "private, max-age=300"),
        ],
        bytes,
    )
        .into_response()
}

async fn get_frame_thumb(
    State(d): State<Shared>,
    AxPath(id): AxPath<String>,
    Query(q): Query<RenderQuery>,
) -> Response {
    if !is_safe_component(&id) {
        return canvas_error_response(CanvasError::InvalidId(id));
    }
    let cid = resolve_canvas_id(&d, q.canvas_id.as_deref(), q.workspace.as_deref());
    let scale = q.scale.unwrap_or(1.0);
    match d
        .canvas
        .render_frame_cached_async(cid, id, q.rev, scale, RENDER_TIMEOUT)
        .await
    {
        Ok((_, png, _)) => png_response(png),
        Err(e) => canvas_error_response(e),
    }
}

async fn get_frame_layout(
    State(d): State<Shared>,
    AxPath(id): AxPath<String>,
    Query(q): Query<RenderQuery>,
) -> Response {
    if !is_safe_component(&id) {
        return canvas_error_response(CanvasError::InvalidId(id));
    }
    let cid = resolve_canvas_id(&d, q.canvas_id.as_deref(), q.workspace.as_deref());
    let scale = q.scale.unwrap_or(1.0);
    match d
        .canvas
        .render_frame_cached_async(cid, id, q.rev, scale, RENDER_TIMEOUT)
        .await
    {
        Ok((_, _, layout)) => Json(layout).into_response(),
        Err(e) => canvas_error_response(e),
    }
}

async fn serve_signed_thumb(
    State(d): State<Shared>,
    AxPath((exp, sig, canvas_id, frame_id, rev, scale_millis)): AxPath<(
        i64,
        String,
        String,
        String,
        u64,
        u32,
    )>,
) -> Response {
    if !verify_signed_thumb(
        &d.token,
        exp,
        &sig,
        &canvas_id,
        &frame_id,
        rev,
        scale_millis,
    ) {
        return api_error(StatusCode::NOT_FOUND, "not found");
    }
    let scale = scale_millis as f32 / 1000.0;
    match d
        .canvas
        .render_frame_cached_async(canvas_id, frame_id, Some(rev), scale, RENDER_TIMEOUT)
        .await
    {
        Ok((_, png, _)) => png_response(png),
        Err(e) => canvas_error_response(e),
    }
}

#[derive(Deserialize)]
struct HitReq {
    frame_id: String,
    x: f32,
    y: f32,
    #[serde(default)]
    canvas_id: Option<String>,
    #[serde(default)]
    workspace: Option<String>,
}

async fn post_hit(
    State(d): State<Shared>,
    Query(iq): Query<IdQuery>,
    Json(req): Json<HitReq>,
) -> Response {
    if !is_safe_component(&req.frame_id) {
        return canvas_error_response(CanvasError::InvalidId(req.frame_id));
    }
    let cid = resolve_body_canvas_id(&d, req.canvas_id.as_deref(), req.workspace.as_deref(), &iq);
    match d
        .canvas
        .hit_test_async(cid, req.frame_id, req.x, req.y, HIT_TEST_TIMEOUT)
        .await
    {
        Ok(el_id) => Json(json!({ "el_id": el_id })).into_response(),
        Err(e) => canvas_error_response(e),
    }
}

#[derive(Deserialize)]
struct LinkQuery {
    #[serde(rename = "ref")]
    reference: String,
    #[serde(default)]
    scale: Option<f32>,
}

async fn resolve_link(State(d): State<Shared>, Query(q): Query<LinkQuery>) -> Response {
    let parsed = match parse_canvas_ref(&q.reference) {
        Ok(link) => link,
        Err(e) => return api_error(StatusCode::BAD_REQUEST, e.to_string()),
    };
    let (_, scale_millis) = match normalize_scale(q.scale.unwrap_or(1.0)) {
        Ok(s) => s,
        Err(e) => return canvas_error_response(e),
    };
    let canvas = d.canvas.clone();
    let cid = parsed.canvas_id.clone();
    let fid = parsed.frame_id.clone();
    let rev = parsed.rev;
    let frame = match tokio::task::spawn_blocking(move || {
        let store = canvas.store(&cid)?;
        let s = store.lock().unwrap_or_else(|e| e.into_inner());
        let found = match rev {
            Some(r) => s.frame_at_rev(&fid, r)?,
            None => s.frame(&fid),
        };
        found.ok_or(CanvasError::FrameNotFound(fid))
    })
    .await
    {
        Ok(Ok(f)) => f,
        Ok(Err(e)) => return canvas_error_response(e),
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let thumb_url = signed_thumb_path(
        &d.token,
        &parsed.canvas_id,
        &frame.id,
        frame.rev,
        scale_millis,
        THUMB_LINK_TTL_SECS,
    );
    Json(json!({
        "title": frame.title,
        "canvas_id": parsed.canvas_id,
        "frame_id": frame.id,
        "el_id": parsed.el_id,
        "rev": frame.rev,
        "thumb_url": thumb_url,
    }))
    .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    fn test_app(dir: &std::path::Path) -> Router {
        test_app_with_daemon(dir).0
    }

    fn test_app_with_daemon(dir: &std::path::Path) -> (Router, Shared) {
        let store = crate::store::Store::open_in_memory().unwrap();
        let d: Shared = std::sync::Arc::new(crate::serve::Daemon {
            config: std::sync::Mutex::new(crate::config::SnippetConfig::default()),
            config_path: dir.join("config.toml"),
            token: "test-secret".into(),
            hostname: "test".into(),
            sessions: tokio::sync::Mutex::new(std::collections::HashMap::new()),
            shells: crate::term::SessionTerms::new(dir.to_path_buf()),
            git_write: tokio::sync::Mutex::new(()),
            seen_nonces: std::sync::Mutex::new(std::collections::HashMap::new()),
            queue_hidden: std::sync::Mutex::new(std::collections::HashMap::new()),
            queue_revision: std::sync::atomic::AtomicU64::new(0),
            lead_root: dir.join("lead"),
            store,
            coordination_events: tokio::sync::broadcast::channel(16).0,
            recurring_root: dir.join("recurring"),
            canvas: std::sync::Arc::new(crate::canvas::CanvasService::with_stub_renderer(
                dir.join("canvases"),
            )),
        });
        let app = Router::new()
            .merge(crate::serve::artifact_routes::router())
            .merge(router())
            .layer(axum::middleware::from_fn_with_state(
                d.clone(),
                crate::serve::require_token,
            ))
            .with_state(d.clone());
        (app, d)
    }

    #[tokio::test]
    async fn rest_batch_thumb_layout_pins_link_and_signed_thumb() {
        let dir = tempfile::tempdir().unwrap();
        let app = test_app(dir.path());

        // Unauthed /canvas is rejected.
        let unauthed = app
            .clone()
            .oneshot(Request::get("/canvas").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(unauthed.status(), StatusCode::UNAUTHORIZED);

        // Create frame via POST /canvas/batch.
        let batch_body = json!({
            "canvas_id": "demo",
            "label": "initial hero",
            "ops": [{
                "op": "create_frame",
                "id": "hero",
                "title": "Hero",
                "x": 0.0,
                "y": 0.0,
                "w": 320.0,
                "h": 200.0,
                "html": "<div data-cv-id=\"root\">Hello</div>"
            }]
        });
        let resp = app
            .clone()
            .oneshot(
                Request::post("/canvas/batch?token=test-secret")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(batch_body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let val: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(val["rev"], 1);
        let batch_id = val["batch_id"].as_str().unwrap().to_string();

        // GET /canvas/link returns a signed thumb_url that loads WITHOUT the daemon token.
        let resp = app
            .clone()
            .oneshot(
                Request::get("/canvas/link?token=test-secret&ref=canvas:demo/hero@1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let link_json: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(link_json["title"], "Hero");
        let thumb_url = link_json["thumb_url"].as_str().unwrap();
        assert!(thumb_url.starts_with("/a/canvas/"));

        let thumb_resp = app
            .clone()
            .oneshot(Request::get(thumb_url).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(thumb_resp.status(), StatusCode::OK);
        let png = axum::body::to_bytes(thumb_resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        assert!(png.starts_with(&[137, 80, 78, 71, 13, 10, 26, 10]));

        // GET layout.json matches dimensions.
        let layout_resp = app
            .clone()
            .oneshot(
                Request::get(
                    "/canvas/frames/hero/layout.json?token=test-secret&canvas_id=demo&scale=0.5",
                )
                .body(Body::empty())
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(layout_resp.status(), StatusCode::OK);
        let layout_json: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(layout_resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(layout_json["width"], 160);
        assert_eq!(layout_json["height"], 100);

        // Pins create + patch + list.
        let pin_resp = app
            .clone()
            .oneshot(
                Request::post("/canvas/pins?token=test-secret")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "canvas_id": "demo",
                            "frame_id": "hero",
                            "el_id": "root",
                            "dx": 0.5,
                            "dy": 0.25,
                            "text": "Tighten spacing"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(pin_resp.status(), StatusCode::CREATED);
        let pin_json: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(pin_resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        let pin_id = pin_json["pin"]["id"].as_str().unwrap();

        let patch_resp = app
            .clone()
            .oneshot(
                Request::patch(format!("/canvas/pins/{pin_id}?token=test-secret"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "canvas_id": "demo",
                            "status": "resolved",
                            "reply": "Done"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(patch_resp.status(), StatusCode::OK);

        // POST /canvas/hit returns null el_id on StubRenderer.
        let hit_resp = app
            .clone()
            .oneshot(
                Request::post("/canvas/hit?token=test-secret")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({"canvas_id": "demo", "frame_id": "hero", "x": 10.0, "y": 10.0})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(hit_resp.status(), StatusCode::OK);

        // POST /canvas/revert reverts batch 1.
        let rev_resp = app
            .clone()
            .oneshot(
                Request::post("/canvas/revert?token=test-secret")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({"canvas_id": "demo", "batch_id": batch_id}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rev_resp.status(), StatusCode::OK);

        // Auth check across every /canvas/* endpoint (all must require token).
        for (method, path) in [
            ("GET", "/canvas/frames/hero"),
            ("GET", "/canvas/frames/hero/thumb.png"),
            ("GET", "/canvas/frames/hero/layout.json"),
            ("GET", "/canvas/ops"),
            ("POST", "/canvas/batch"),
            ("POST", "/canvas/revert"),
            ("GET", "/canvas/pins"),
            ("POST", "/canvas/pins"),
            ("PATCH", "/canvas/pins"),
            ("PATCH", "/canvas/pins/pin-1"),
            ("POST", "/canvas/hit"),
            ("GET", "/canvas/link?ref=canvas:demo/hero"),
        ] {
            let req = Request::builder()
                .method(method)
                .uri(path)
                .body(Body::empty())
                .unwrap();
            let r = app.clone().oneshot(req).await.unwrap();
            assert_eq!(
                r.status(),
                StatusCode::UNAUTHORIZED,
                "{method} {path} lacked auth"
            );
        }

        // Path traversal / unsafe ids rejected with 400.
        let bad_id = app
            .clone()
            .oneshot(
                Request::get("/canvas/frames/..secret?token=test-secret&canvas_id=demo")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad_id.status(), StatusCode::BAD_REQUEST);

        // Signed thumb tampered scale/rev/path or expired -> 404.
        let tampered_scale = thumb_url.replace("/1000/", "/500/");
        let r = app
            .clone()
            .oneshot(Request::get(&tampered_scale).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::NOT_FOUND);

        let expired_url = signed_thumb_path("test-secret", "demo", "hero", 1, 1000, -10);
        let r = app
            .clone()
            .oneshot(Request::get(&expired_url).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::NOT_FOUND);

        // Queue saturation maps to 503 Service Unavailable with Retry-After header.
        let overloaded = canvas_error_response(CanvasError::Render(RenderError::Overloaded));
        assert_eq!(overloaded.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(overloaded.headers().get(header::RETRY_AFTER).is_some());
    }

    #[tokio::test]
    async fn canvas_lite_snapshot_omits_html_and_is_much_smaller() {
        let dir = tempfile::tempdir().unwrap();
        let app = test_app(dir.path());
        let big_html = format!(
            "<div data-cv-id=\"r\">{}</div>",
            "hello world ".repeat(2000)
        );
        let batch_body = json!({
            "canvas_id": "big",
            "label": "seed big frame",
            "ops": [{
                "op": "create_frame",
                "id": "screen-1",
                "title": "Screen 1",
                "x": 10.0,
                "y": 20.0,
                "w": 390.0,
                "h": 844.0,
                "html": big_html
            }]
        });
        let resp = app
            .clone()
            .oneshot(
                Request::post("/canvas/batch?token=test-secret")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(batch_body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let full_resp = app
            .clone()
            .oneshot(
                Request::get("/canvas?token=test-secret&canvas_id=big")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(full_resp.status(), StatusCode::OK);
        let full_bytes = axum::body::to_bytes(full_resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let full_json: serde_json::Value = serde_json::from_slice(&full_bytes).unwrap();
        assert!(full_json["frames"][0]["html"].is_string());

        let lite_resp = app
            .clone()
            .oneshot(
                Request::get("/canvas?token=test-secret&canvas_id=big&lite=1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(lite_resp.status(), StatusCode::OK);
        let lite_bytes = axum::body::to_bytes(lite_resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let lite_json: serde_json::Value = serde_json::from_slice(&lite_bytes).unwrap();
        let frame = &lite_json["frames"][0];
        assert!(frame.get("html").is_none());
        assert_eq!(frame["id"], "screen-1");
        assert_eq!(frame["title"], "Screen 1");
        assert_eq!(frame["x"], 10.0);
        assert_eq!(frame["y"], 20.0);
        assert_eq!(frame["w"], 390.0);
        assert_eq!(frame["h"], 844.0);
        assert_eq!(frame["rev"], 1);
        assert!(
            lite_bytes.len() * 10 < full_bytes.len(),
            "lite ({}) should be much smaller than full ({})",
            lite_bytes.len(),
            full_bytes.len()
        );

        let lite_frame_resp = app
            .clone()
            .oneshot(
                Request::get("/canvas/frames/screen-1?token=test-secret&canvas_id=big&lite=1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(lite_frame_resp.status(), StatusCode::OK);
        let lite_frame_bytes = axum::body::to_bytes(lite_frame_resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let lite_frame_json: serde_json::Value = serde_json::from_slice(&lite_frame_bytes).unwrap();
        assert!(lite_frame_json["frame"].get("html").is_none());
        assert_eq!(lite_frame_json["frame"]["id"], "screen-1");
    }

    async fn post_json(
        app: &Router,
        uri: &str,
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        let resp = app
            .clone()
            .oneshot(
                Request::post(uri)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or(json!({})))
    }

    #[tokio::test]
    async fn mutating_routes_resolve_canvas_id_body_then_query_then_default() {
        let dir = tempfile::tempdir().unwrap();
        let app = test_app(dir.path());
        for (cid, fid) in [("qa", "fa"), ("qb", "fb")] {
            let (st, _) = post_json(
                &app,
                "/canvas/batch?token=test-secret",
                json!({"canvas_id": cid, "label": "x", "ops": [{
                    "op": "create_frame", "id": fid, "title": fid,
                    "x": 0.0, "y": 0.0, "w": 100.0, "h": 100.0,
                    "html": "<div data-cv-id=\"root\">x</div>"
                }]}),
            )
            .await;
            assert_eq!(st, StatusCode::OK);
        }
        let pin = |fid: &str| json!({"frame_id": fid, "el_id": "root", "dx": 0.5, "dy": 0.5, "text": "t"});

        let (st, v) = post_json(
            &app,
            "/canvas/pins?token=test-secret&canvas_id=qa",
            pin("fa"),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED, "{v}");

        let (st, _) = post_json(
            &app,
            "/canvas/pins?token=test-secret&canvas_id=qa",
            pin("fb"),
        )
        .await;
        assert_eq!(st, StatusCode::NOT_FOUND);

        let mut body = pin("fb");
        body["canvas_id"] = json!("qb");
        let (st, v) = post_json(&app, "/canvas/pins?token=test-secret&canvas_id=qa", body).await;
        assert_eq!(st, StatusCode::CREATED, "{v}");

        let (st, _) = post_json(&app, "/canvas/pins?token=test-secret", pin("fa")).await;
        assert_eq!(st, StatusCode::NOT_FOUND);

        let (st, v) = post_json(
            &app,
            "/canvas/batch?token=test-secret&canvas_id=qb",
            json!({"label": "y", "ops": [{"op": "move_frame", "frame_id": "fb", "x": 5.0, "y": 5.0}]}),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{v}");
    }

    async fn get_json(app: &Router, uri: &str) -> (StatusCode, serde_json::Value) {
        let resp = app
            .clone()
            .oneshot(Request::get(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or(json!({})))
    }

    #[tokio::test]
    async fn share_scopes_threads_and_promote_to_agent() {
        let dir = tempfile::tempdir().unwrap();
        let (app, d) = test_app_with_daemon(dir.path());
        let frame = json!({"canvas_id": "sh", "label": "f", "ops": [{"op": "create_frame", "id": "hero", "title": "Hero", "html": "<div data-cv-id=\"root\">x</div>"}]});
        let (st, _) = post_json(&app, "/canvas/batch?token=test-secret", frame).await;
        assert_eq!(st, StatusCode::OK);

        let (st, view) = post_json(
            &app,
            "/canvas/shares?token=test-secret",
            json!({"canvas_id": "sh", "scope": "view"}),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED, "{view}");
        let view_path = view["path"].as_str().unwrap().to_string();
        let (_, comment) = post_json(
            &app,
            "/canvas/shares?token=test-secret",
            json!({"canvas_id": "sh", "scope": "comment", "label": "client"}),
        )
        .await;
        let comment_path = comment["path"].as_str().unwrap().to_string();
        let secret = comment_path.rsplit('/').next().unwrap();
        let on_disk = std::fs::read_to_string(dir.path().join("canvases/sh/shares.jsonl")).unwrap();
        assert!(!on_disk.contains(secret), "secret must never be persisted");

        let (st, snap) = get_json(&app, &view_path).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(snap["scope"], "view");
        assert_eq!(snap["frames"][0]["id"], "hero");
        let pin = json!({"frame_id": "hero", "el_id": "root", "dx": 0.5, "dy": 0.5, "text": "Bigger CTA", "name": "Dana"});
        let (st, _) = post_json(&app, &format!("{view_path}/pins"), pin.clone()).await;
        assert_eq!(st, StatusCode::FORBIDDEN);
        let (st, opened) = post_json(&app, &format!("{comment_path}/pins"), pin).await;
        assert_eq!(st, StatusCode::CREATED, "{opened}");
        assert_eq!(
            opened["pin"]["author"],
            json!({"kind": "guest", "id": "Dana"})
        );
        assert_eq!(opened["pin"]["rev"], 1);
        assert_eq!(opened["pin"]["link"], "canvas:sh/hero/root@1");
        let pin_id = opened["pin"]["id"].as_str().unwrap().to_string();
        let (st, replied) = post_json(
            &app,
            &format!("/canvas/pins/{pin_id}/replies?token=test-secret&canvas_id=sh"),
            json!({"text": "On it", "author": {"kind": "agent", "id": "snippet"}}),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        assert_eq!(replied["pin"]["comments"].as_array().unwrap().len(), 2);
        assert_eq!(replied["pin"]["reply"], "On it");

        let (st, _) = get_json(&app, &format!("{comment_path}x")).await;
        assert_eq!(st, StatusCode::NOT_FOUND);
        let share_id = comment["share"]["id"].as_str().unwrap();
        let resp = app
            .clone()
            .oneshot(
                Request::delete(format!(
                    "/canvas/shares/{share_id}?token=test-secret&canvas_id=sh"
                ))
                .body(Body::empty())
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let (st, _) = get_json(&app, &format!("{comment_path}/pins")).await;
        assert_eq!(st, StatusCode::NOT_FOUND);
        let (st, _) = get_json(&app, "/canvas/shares?canvas_id=sh").await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);

        d.store
            .create_agent(&crate::coordination::types::Agent {
                id: "designer".into(),
                display_name: "Designer".into(),
                handle: "designer".into(),
                kind: crate::coordination::types::AgentKind::Worker,
                status: crate::coordination::types::AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
        let promote_uri = format!("/canvas/pins/{pin_id}/promote?token=test-secret&canvas_id=sh");
        let req = json!({"to_kind": "agent", "to_id": "designer", "note": "ship today"});
        let (st, promoted) = post_json(&app, &promote_uri, req.clone()).await;
        assert_eq!(st, StatusCode::ACCEPTED, "{promoted}");
        let body = promoted["message"]["payload"]["body"].as_str().unwrap();
        assert!(body.contains("[Hero](canvas:sh/hero/root@1)"), "{body}");
        assert!(body.contains("guest Dana: Bigger CTA") && body.contains("Note: ship today"));
        let (_, again) = post_json(&app, &promote_uri, req).await;
        assert_eq!(again["pin"]["instructions"].as_array().unwrap().len(), 1);
        let (st, _) = post_json(
            &app,
            &promote_uri,
            json!({"to_kind": "agent", "to_id": "nobody"}),
        )
        .await;
        assert_eq!(st, StatusCode::NOT_FOUND);
    }
}
