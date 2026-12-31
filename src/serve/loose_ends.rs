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
    DecideError, DecideOutcome, OpenThread, OpenThreadDecision, OpenThreadPage,
    allowed_open_thread_actions,
};
use crate::coordination::{BlockedReason, Task, TaskStatus};
use crate::store::Store;

pub fn router() -> Router<Shared> {
    Router::new()
        .route("/loose-ends", get(list_loose_ends).post(track_loose_end))
        .route("/loose-ends/{id}", post(decide_loose_end))
}

#[derive(Deserialize)]
struct ListQuery {
    id: Option<String>,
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

fn item_json(store: &Store, item: &OpenThread, task: Option<&Task>) -> Value {
    let mut v = serde_json::to_value(item).unwrap_or_default();
    if let Some(map) = v.as_object_mut() {
        map.insert("allowed".into(), json!(allowed_open_thread_actions(item)));
        let asked_thread = item
            .asked_message
            .as_deref()
            .and_then(|event| store.event_by_id(event).ok().flatten())
            .map(|event| event.thread_id);
        if let Some(thread) = asked_thread {
            map.insert("asked_thread".into(), json!(thread));
        }
        if let Some(task) = task {
            map.insert("task_status".into(), json!(task.status));
            if task.status == TaskStatus::Blocked {
                let report = task
                    .notifications
                    .iter()
                    .rev()
                    .find(|n| n.kind == "blocked")
                    .filter(|n| !n.message.trim().is_empty())
                    .filter(|_| {
                        matches!(
                            task.blocked_reason,
                            Some(BlockedReason::WorkerReport) | None
                        )
                    })
                    .map(|n| n.message.clone());
                let detail = report.unwrap_or_else(|| match task.blocked_reason.as_ref() {
                    Some(BlockedReason::Limit {
                        resets_at: Some(at),
                        ..
                    }) if *at > chrono::Utc::now().timestamp() => {
                        "Waiting for the usage limit to reset".into()
                    }
                    Some(BlockedReason::Dependency) => "Waiting on another task".into(),
                    Some(BlockedReason::Paths) => {
                        "Waiting for another task to release its files".into()
                    }
                    _ => super::blocked::reason(task),
                });
                let one_line = detail.split_whitespace().collect::<Vec<_>>().join(" ");
                let mut chars = one_line.chars();
                let mut clipped: String = chars.by_ref().take(280).collect();
                if chars.next().is_some() {
                    clipped.push('…');
                }
                map.insert("task_blocker".into(), json!(clipped));
            }
        }
    }
    v
}

fn single_item_json(store: &Store, item: &OpenThread) -> Value {
    let task = item
        .task_id
        .as_deref()
        .filter(|_| item.state == "tasked")
        .and_then(|id| store.get_task(id).ok().flatten());
    item_json(store, item, task.as_ref())
}

pub(super) fn emit_open_thread_event(item: &OpenThread) {
    item.emit_update();
}

async fn list_loose_ends(State(d): State<Shared>, Query(q): Query<ListQuery>) -> Response {
    let limit = q.limit.unwrap_or(50);
    let result = if let Some(id) = q.id.as_deref() {
        d.store
            .get_open_thread_human(
                id,
                q.state.as_deref(),
                q.thread_id.as_deref(),
                q.owner.as_deref(),
            )
            .map(|item| OpenThreadPage {
                items: item.into_iter().collect(),
                next_cursor: None,
            })
    } else {
        d.store.list_open_threads_human(
            q.state.as_deref(),
            q.thread_id.as_deref(),
            q.owner.as_deref(),
            q.cursor.as_deref(),
            limit,
        )
    };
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
            // Several related follow-ups often share one task. Read it just once.
            let mut linked_tasks = std::collections::HashMap::new();
            let items: Vec<Value> = page
                .items
                .iter()
                .map(|item| {
                    let task = if let Some(id) =
                        item.task_id.as_deref().filter(|_| item.state == "tasked")
                    {
                        linked_tasks
                            .entry(id)
                            .or_insert_with(|| d.store.get_task(id).ok().flatten())
                            .as_ref()
                    } else {
                        None
                    };
                    let mut v = item_json(&d.store, item, task);
                    if let (Some(map), Some(m)) = (v.as_object_mut(), latest.get(&item.id)) {
                        map.insert("latest_message".into(), m.clone());
                    }
                    v
                })
                .collect();
            let missed = d
                .store
                .missed_items(q.thread_id.as_deref(), q.owner.as_deref())
                .unwrap_or_default();
            Json(json!({
                "items": items,
                "next_cursor": page.next_cursor,
                "counts": {"open": counts.0, "asked": counts.1, "missed": missed.len()},
                "missed": missed,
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
    let owner = match req
        .owner
        .as_deref()
        .map(str::trim)
        .filter(|o| !o.is_empty())
    {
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
    match d
        .store
        .track_open_thread_origin_with_check(&owner, &title, None, message_id, &key, &now, None)
    {
        Ok(item) => {
            emit_open_thread_event(&item);
            (StatusCode::OK, Json(single_item_json(&d.store, &item))).into_response()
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
            (StatusCode::OK, Json(single_item_json(&d.store, &item))).into_response()
        }
        Err(DecideError::NotFound) => {
            api_error(StatusCode::NOT_FOUND, "no such visible Open Thread")
        }
        Err(DecideError::Conflict(item)) => (
            StatusCode::CONFLICT,
            Json(json!({"error": "stale or mismatched decision identity", "item": single_item_json(&d.store, item.as_ref())})),
        )
            .into_response(),
        Err(DecideError::Invalid(message)) => api_error(StatusCode::BAD_REQUEST, message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::NotificationMarker;

    #[test]
    fn a_tasked_item_exposes_the_linked_worker_blocker() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let mut task = Task::filed_by_human(
            "linked-task".into(),
            "Mobile polish".into(),
            "Apply polish".into(),
            "session".into(),
            0,
            now.into(),
        );
        task.status = TaskStatus::Blocked;
        task.blocked_reason = Some(BlockedReason::WorkerReport);
        task.notifications.push(NotificationMarker {
            target: "a".into(),
            kind: "blocked".into(),
            message: "Waiting for the test phone".into(),
            delivered: true,
            origin_reported: false,
            blocker: None,
        });
        store.create_task(&task).unwrap();
        let item = store
            .track_open_thread(
                "a",
                "Confirm on device",
                None,
                None,
                Some("direct:agent:a|human:local"),
                now,
                "link-test",
            )
            .unwrap();
        let item = store
            .link_open_thread_task(&item.id, "a", item.version, &task.id, true, now)
            .unwrap()
            .unwrap();
        let value = item_json(&store, &item, Some(&task));
        assert_eq!(value["state"], "tasked");
        assert_eq!(value["task_status"], "blocked");
        assert_eq!(value["task_blocker"], "Waiting for the test phone");
        assert!(value.get("notifications").is_none());
    }
}
