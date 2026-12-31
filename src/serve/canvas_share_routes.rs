//! Canvas share links: owner routes to mint and revoke, and token-free `/a/canvas-share/...` routes
//! scoped to what the link grants (view, or view plus commenting).

use axum::extract::{Path as AxPath, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;

use super::canvas_routes::{
    FrameLite, IdQuery, canvas_error_response, png_response, resolve_body_canvas_id,
    resolve_canvas_id,
};
use super::{Shared, api_error};
use crate::canvas::comments::public_pin;
use crate::canvas::threads::guest_author;
use crate::canvas::tools::pin_view;
use crate::canvas::{
    Author, CanvasError, NewPin, PinStatus, RENDER_TIMEOUT, Share, ShareScope,
    links::is_safe_component,
};

pub fn router() -> Router<Shared> {
    Router::new()
        .route("/canvas/shares", get(list_shares).post(create_share))
        .route("/canvas/shares/{id}", delete(revoke_share))
        .route("/a/canvas-share/{canvas_id}/{secret}", get(shared_canvas))
        .route(
            "/a/canvas-share/{canvas_id}/{secret}/frames/{frame_id}/thumb.png",
            get(shared_thumb),
        )
        .route(
            "/a/canvas-share/{canvas_id}/{secret}/frames/{frame_id}/layout.json",
            get(shared_layout),
        )
        .route(
            "/a/canvas-share/{canvas_id}/{secret}/pins",
            get(shared_pins).post(shared_create_pin),
        )
        .route(
            "/a/canvas-share/{canvas_id}/{secret}/pins/{id}/replies",
            post(shared_reply),
        )
}

fn share_path(canvas_id: &str, secret: &str) -> String {
    format!("/a/canvas-share/{canvas_id}/{secret}")
}

async fn list_shares(State(d): State<Shared>, Query(q): Query<IdQuery>) -> Response {
    let cid = resolve_canvas_id(&d, q.canvas_id.as_deref(), q.workspace.as_deref());
    let canvas = d.canvas.clone();
    let res = tokio::task::spawn_blocking(move || {
        let store = canvas.store(&cid)?;
        let s = store.lock().unwrap_or_else(|e| e.into_inner());
        Ok::<_, CanvasError>(json!({ "canvas_id": s.canvas_id(), "shares": s.shares() }))
    })
    .await;
    match res {
        Ok(Ok(v)) => Json(v).into_response(),
        Ok(Err(e)) => canvas_error_response(e),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct CreateShareReq {
    scope: ShareScope,
    #[serde(default)]
    label: Option<String>,
    #[serde(default)]
    expires_in_secs: Option<i64>,
    #[serde(default)]
    author: Option<Author>,
    #[serde(default)]
    canvas_id: Option<String>,
    #[serde(default)]
    workspace: Option<String>,
}

/// POST /canvas/shares: the response is the only place the link secret ever appears.
async fn create_share(
    State(d): State<Shared>,
    Query(iq): Query<IdQuery>,
    Json(req): Json<CreateShareReq>,
) -> Response {
    let cid = resolve_body_canvas_id(&d, req.canvas_id.as_deref(), req.workspace.as_deref(), &iq);
    let author = req.author.unwrap_or_else(|| Author::user("user"));
    let canvas = d.canvas.clone();
    let res = tokio::task::spawn_blocking(move || {
        if !canvas.exists(&cid) {
            return Err(CanvasError::InvalidArgument(format!(
                "canvas `{cid}` does not exist"
            )));
        }
        let store = canvas.store(&cid)?;
        let mut s = store.lock().unwrap_or_else(|e| e.into_inner());
        let (share, secret) = s.create_share(req.scope, req.label, req.expires_in_secs, author)?;
        Ok(json!({
            "canvas_id": s.canvas_id(),
            "share": share,
            "path": share_path(s.canvas_id(), &secret),
        }))
    })
    .await;
    match res {
        Ok(Ok(v)) => (StatusCode::CREATED, Json(v)).into_response(),
        Ok(Err(e)) => canvas_error_response(e),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn revoke_share(
    State(d): State<Shared>,
    AxPath(id): AxPath<String>,
    Query(iq): Query<IdQuery>,
) -> Response {
    if !is_safe_component(&id) {
        return canvas_error_response(CanvasError::InvalidId(id));
    }
    let cid = resolve_canvas_id(&d, iq.canvas_id.as_deref(), iq.workspace.as_deref());
    let canvas = d.canvas.clone();
    let res = tokio::task::spawn_blocking(move || {
        let store = canvas.store(&cid)?;
        let mut s = store.lock().unwrap_or_else(|e| e.into_inner());
        s.revoke_share(&id, Author::user("user"))
    })
    .await;
    match res {
        Ok(Ok(share)) => Json(json!({ "share": share })).into_response(),
        Ok(Err(e)) => canvas_error_response(e),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

fn not_found() -> Response {
    api_error(StatusCode::NOT_FOUND, "not found")
}

/// The share a link grants, or a uniform 404 so ids, revocation and expiry never leak.
async fn authorize(
    d: &Shared,
    canvas_id: &str,
    secret: &str,
    need_comment: bool,
) -> Result<Share, Response> {
    if !is_safe_component(canvas_id) || secret.len() != 64 {
        return Err(not_found());
    }
    let canvas = d.canvas.clone();
    let cid = canvas_id.to_string();
    let secret = secret.to_string();
    let share = tokio::task::spawn_blocking(move || {
        if !canvas.exists(&cid) {
            return None;
        }
        let store = canvas.store(&cid).ok()?;
        let s = store.lock().unwrap_or_else(|e| e.into_inner());
        s.verify_share(&secret)
    })
    .await
    .ok()
    .flatten()
    .ok_or_else(not_found)?;
    if need_comment && !share.scope.allows_comment() {
        return Err(api_error(
            StatusCode::FORBIDDEN,
            "this share link is view-only",
        ));
    }
    Ok(share)
}

/// Everything a link shows of a comment goes through here, so items never reach a guest.
fn pins_json(canvas_id: &str, pins: Vec<crate::canvas::Pin>) -> Vec<serde_json::Value> {
    pins.into_iter()
        .map(|pin| pin_view(canvas_id, &public_pin(pin)))
        .collect()
}

async fn run_pin_op<F>(d: &Shared, cid: String, status: StatusCode, f: F) -> Response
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
        Ok::<_, CanvasError>(pin_view(s.canvas_id(), &public_pin(pin)))
    })
    .await;
    match res {
        Ok(Ok(pin)) => (status, Json(json!({ "pin": pin }))).into_response(),
        Ok(Err(e)) => canvas_error_response(e),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize, Default)]
struct SharedCanvasQuery {
    lite: Option<String>,
}

async fn shared_canvas(
    State(d): State<Shared>,
    AxPath((canvas_id, secret)): AxPath<(String, String)>,
    Query(q): Query<SharedCanvasQuery>,
) -> Response {
    let share = match authorize(&d, &canvas_id, &secret, false).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    let lite = matches!(q.lite.as_deref(), Some("1" | "true" | "yes"));
    let canvas = d.canvas.clone();
    let res = tokio::task::spawn_blocking(move || {
        let store = canvas.store(&canvas_id)?;
        let s = store.lock().unwrap_or_else(|e| e.into_inner());
        let frames = if lite {
            json!(
                s.frames()
                    .into_iter()
                    .map(FrameLite::from)
                    .collect::<Vec<_>>()
            )
        } else {
            json!(s.frames())
        };
        Ok::<_, CanvasError>(json!({
            "canvas_id": s.canvas_id(),
            "title": s.title(),
            "rev": s.rev(),
            "scope": share.scope,
            "frames": frames,
            "pins": pins_json(s.canvas_id(), s.pins(None, None)),
        }))
    })
    .await;
    match res {
        Ok(Ok(v)) => Json(v).into_response(),
        Ok(Err(e)) => canvas_error_response(e),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize, Default)]
struct SharedRenderQuery {
    scale: Option<f32>,
    rev: Option<u64>,
}

async fn shared_thumb(
    State(d): State<Shared>,
    AxPath((canvas_id, secret, frame_id)): AxPath<(String, String, String)>,
    Query(q): Query<SharedRenderQuery>,
) -> Response {
    if let Err(r) = authorize(&d, &canvas_id, &secret, false).await {
        return r;
    }
    if !is_safe_component(&frame_id) {
        return canvas_error_response(CanvasError::InvalidId(frame_id));
    }
    match d
        .canvas
        .render_frame_cached_async(
            canvas_id,
            frame_id,
            q.rev,
            q.scale.unwrap_or(1.0),
            RENDER_TIMEOUT,
        )
        .await
    {
        Ok((_, png, _)) => png_response(png),
        Err(e) => canvas_error_response(e),
    }
}

async fn shared_layout(
    State(d): State<Shared>,
    AxPath((canvas_id, secret, frame_id)): AxPath<(String, String, String)>,
    Query(q): Query<SharedRenderQuery>,
) -> Response {
    if let Err(r) = authorize(&d, &canvas_id, &secret, false).await {
        return r;
    }
    if !is_safe_component(&frame_id) {
        return canvas_error_response(CanvasError::InvalidId(frame_id));
    }
    match d
        .canvas
        .render_frame_cached_async(
            canvas_id,
            frame_id,
            q.rev,
            q.scale.unwrap_or(1.0),
            RENDER_TIMEOUT,
        )
        .await
    {
        Ok((_, _, layout)) => Json(layout).into_response(),
        Err(e) => canvas_error_response(e),
    }
}

#[derive(Deserialize, Default)]
struct SharedPinsQuery {
    frame_id: Option<String>,
    status: Option<PinStatus>,
}

async fn shared_pins(
    State(d): State<Shared>,
    AxPath((canvas_id, secret)): AxPath<(String, String)>,
    Query(q): Query<SharedPinsQuery>,
) -> Response {
    if let Err(r) = authorize(&d, &canvas_id, &secret, false).await {
        return r;
    }
    let canvas = d.canvas.clone();
    let res = tokio::task::spawn_blocking(move || {
        let store = canvas.store(&canvas_id)?;
        let s = store.lock().unwrap_or_else(|e| e.into_inner());
        Ok::<_, CanvasError>(json!({
            "canvas_id": s.canvas_id(),
            "pins": pins_json(s.canvas_id(), s.pins(q.frame_id.as_deref(), q.status)),
        }))
    })
    .await;
    match res {
        Ok(Ok(v)) => Json(v).into_response(),
        Ok(Err(e)) => canvas_error_response(e),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct SharedPinReq {
    frame_id: String,
    #[serde(default)]
    el_id: Option<String>,
    #[serde(default)]
    rev: Option<u64>,
    dx: f32,
    dy: f32,
    text: String,
    #[serde(default)]
    meta: serde_json::Value,
    #[serde(default)]
    name: Option<String>,
}

async fn shared_create_pin(
    State(d): State<Shared>,
    AxPath((canvas_id, secret)): AxPath<(String, String)>,
    Json(req): Json<SharedPinReq>,
) -> Response {
    let share = match authorize(&d, &canvas_id, &secret, true).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    if let Err(refused) = super::refuse_items(&req.meta) {
        return refused;
    }
    let author = guest_author(req.name.as_deref());
    let new = NewPin {
        frame_id: req.frame_id,
        el_id: req.el_id,
        rev: req.rev,
        dx: req.dx,
        dy: req.dy,
        text: req.text,
    };
    run_pin_op(&d, canvas_id, StatusCode::CREATED, move |s| {
        s.add_pin(new, author, Some(share.id))
    })
    .await
}

#[derive(Deserialize)]
struct SharedReplyReq {
    text: String,
    #[serde(default)]
    meta: serde_json::Value,
    #[serde(default)]
    name: Option<String>,
}

async fn shared_reply(
    State(d): State<Shared>,
    AxPath((canvas_id, secret, id)): AxPath<(String, String, String)>,
    Json(req): Json<SharedReplyReq>,
) -> Response {
    let share = match authorize(&d, &canvas_id, &secret, true).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    if let Err(refused) = super::refuse_items(&req.meta) {
        return refused;
    }
    let author = guest_author(req.name.as_deref());
    run_pin_op(&d, canvas_id, StatusCode::CREATED, move |s| {
        if req.text.trim().is_empty() {
            return Err(CanvasError::InvalidArgument(
                "comment text cannot be empty".into(),
            ));
        }
        s.reply_pin(&id, &req.text, author, Some(share.id))
    })
    .await
}
