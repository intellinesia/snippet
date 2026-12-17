//! `/loose-ends` — the human-facing Open Threads API (PR2a).
//!
//! List and decisions only: no dispatcher, no chase posts. Every mutation goes
//! through `Store::decide_open_thread` / `track_open_thread_origin_with_check`,
//! so version+cycle(+card) identity and request-key idempotency are enforced in
//! one place. The caller is the person: the daemon token gates the route and
//! the actor recorded on every change is `human`.

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};

use super::{Shared, api_error};
use crate::coordination::loose_ends::{
    DecideError, DecideOutcome, OpenThread, OpenThreadDecision, allowed_open_thread_actions,
};

pub fn router() -> Router<Shared> {
    Router::new()
        .route("/loose-ends", get(list_loose_ends).post(track_loose_end))
        .route("/loose-ends/{id}", post(decide_loose_end))
}

#[derive(Deserialize)]
struct ListQuery {
    #[serde(default)]
    owner: Option<String>,
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

fn item_json(item: &OpenThread) -> Value {
    let mut v = serde_json::to_value(item).unwrap_or_default();
    if let Some(map) = v.as_object_mut() {
        map.insert(
            "allowed".into(),
            json!(allowed_open_thread_actions(item)),
        );
    }
    v
}

fn emit_open_thread_event(item: &OpenThread) {
    crate::session::emit_device_event(json!({
        "kind": "open_thread",
        "id": item.id,
        "version": item.version,
        "cycle": item.cycle,
    }));
}

async fn list_loose_ends(State(d): State<Shared>, Query(q): Query<ListQuery>) -> Response {
    let limit = q.limit.unwrap_or(50);
    let result = d.store.list_open_threads_human(
        q.state.as_deref(),
        q.thread_id.as_deref(),
        q.owner.as_deref(),
        q.cursor.as_deref(),
        limit,
    );
    match result {
        Ok(page) => {
            let counts = d
                .store
                .open_thread_human_counts(q.thread_id.as_deref(), q.owner.as_deref())
                .unwrap_or_default();
            let latest = d
                .store
                .open_thread_latest_messages(&page.items)
                .unwrap_or_default();
            let items: Vec<Value> = page
                .items
                .iter()
                .map(|item| {
                    let mut v = item_json(item);
                    if let (Some(map), Some(m)) = (v.as_object_mut(), latest.get(&item.id)) {
                        map.insert("latest_message".into(), m.clone());
                    }
                    v
                })
                .collect();
            Json(json!({
                "items": items,
                "next_cursor": page.next_cursor,
                "counts": {"open": counts.0, "asked": counts.1},
            }))
            .into_response()
        }
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

#[derive(Deserialize)]
struct TrackReq {
    message_id: String,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    owner: Option<String>,
    #[serde(default)]
    request_key: Option<String>,
}

async fn track_loose_end(State(d): State<Shared>, Json(req): Json<TrackReq>) -> Response {
    let message_id = req.message_id.trim();
    if message_id.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "message_id is required");
    }
    let candidates = match d.store.resolve_open_thread_owner_candidates(message_id) {
        Ok(c) => c,
        Err(e) => return api_error(StatusCode::BAD_REQUEST, e.to_string()),
    };
    let owner = match req.owner.as_deref().map(str::trim).filter(|o| !o.is_empty()) {
        Some(owner) => {
            if !candidates.iter().any(|c| c == owner) {
                return api_error(
                    StatusCode::BAD_REQUEST,
                    format!("owner `{owner}` is not a candidate for this message: {candidates:?}"),
                );
            }
            owner.to_string()
        }
        None => match candidates.as_slice() {
            [owner] => owner.clone(),
            [] => {
                return api_error(
                    StatusCode::BAD_REQUEST,
                    "message_id has no eligible Open Thread origin",
                );
            }
            _ => {
                return api_error(
                    StatusCode::BAD_REQUEST,
                    format!("message_id is ambiguous; pass owner from {candidates:?}"),
                );
            }
        },
    };
    let title = req
        .title
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(str::to_string)
        .or_else(|| {
            d.store
                .open_thread_origin_summary(message_id)
                .ok()
                .flatten()
                .filter(|t| !t.is_empty())
        })
        .unwrap_or_else(|| "Open Thread".to_string());
    let key = req
        .request_key
        .as_deref()
        .map(str::trim)
        .filter(|k| !k.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let now = chrono::Utc::now().to_rfc3339();
    match d.store.track_open_thread_origin_with_check(
        &owner,
        &title,
        None,
        message_id,
        &key,
        &now,
        None,
    ) {
        Ok(item) => {
            emit_open_thread_event(&item);
            (StatusCode::OK, Json(item_json(&item))).into_response()
        }
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

#[derive(Deserialize)]
struct DecideReq {
    action: String,
    version: i64,
    cycle: i64,
    request_key: String,
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    asked_message: Option<String>,
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    posted_version: Option<i64>,
    #[serde(default)]
    until: Option<String>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    detail: Option<String>,
    #[serde(default)]
    reason: Option<String>,
}

async fn decide_loose_end(
    State(d): State<Shared>,
    Path(id): Path<String>,
    Json(req): Json<DecideReq>,
) -> Response {
    let card = req.source.as_deref() == Some("card");
    let decision = OpenThreadDecision {
        id: &id,
        action: req.action.trim(),
        version: req.version,
        cycle: req.cycle,
        asked_message: req.asked_message.as_deref(),
        thread_id: req.thread_id.as_deref(),
        posted_version: req.posted_version,
        card,
        until: req.until.as_deref(),
        title: req.title.as_deref(),
        detail: req.detail.as_deref(),
        reason: req.reason.as_deref(),
        request_key: req.request_key.trim(),
        now: &chrono::Utc::now().to_rfc3339(),
    };
    match d.store.decide_open_thread(&decision) {
        Ok(DecideOutcome::Applied(item)) | Ok(DecideOutcome::Replayed(item)) => {
            emit_open_thread_event(&item);
            (StatusCode::OK, Json(item_json(&item))).into_response()
        }
        Err(DecideError::NotFound) => {
            api_error(StatusCode::NOT_FOUND, "no such visible Open Thread")
        }
        Err(DecideError::Conflict(item)) => (
            StatusCode::CONFLICT,
            Json(json!({"error": "stale or mismatched decision identity", "item": item_json(item.as_ref())})),
        )
            .into_response(),
        Err(DecideError::Invalid(message)) => api_error(StatusCode::BAD_REQUEST, message),
    }
}
