//! Message items over the real routes: send, retry, open, forward and unsend.

use super::tests::test_daemon;
use super::*;
use crate::coordination::types::{Agent, AgentKind, AgentStatus, CoordinationEvent};
use base64::Engine;
use serde_json::{Value, json};
use tower::ServiceExt;

const NOW: &str = "2026-01-01T00:00:00Z";

fn daemon(agents: &[&str]) -> Shared {
    let mut daemon = test_daemon();
    daemon.token = "test-token".into();
    for id in agents {
        daemon
            .store
            .create_agent(&Agent {
                id: (*id).into(),
                display_name: (*id).into(),
                handle: (*id).into(),
                kind: AgentKind::Worker,
                status: AgentStatus::Active,
                capabilities: vec![],
            })
            .unwrap();
    }
    Arc::new(daemon)
}

async fn call(d: &Shared, method: &str, uri: &str, body: Value) -> (StatusCode, Value) {
    let request = axum::http::Request::builder()
        .method(method)
        .uri(format!("{uri}?token=test-token"))
        .header("content-type", "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .unwrap();
    let response = daemon_router(d).oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    let body = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!(String::from_utf8_lossy(&bytes).into_owned()));
    (status, body)
}

async fn upload(d: &Shared, name: &str, bytes: &[u8]) -> (String, PathBuf) {
    let data = base64::engine::general_purpose::STANDARD.encode(bytes);
    let (status, body) = call(
        d,
        "POST",
        "/fs/upload",
        json!({"data_base64": data, "name": name}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    (
        body["ref"].as_str().unwrap().to_string(),
        PathBuf::from(body["path"].as_str().unwrap()),
    )
}

fn dm(key: &str, body: &str, meta: Value) -> Value {
    json!({
        "from_kind": "human", "from_id": "local", "to_kind": "agent", "to_id": "a",
        "body": body, "idempotency_key": key, "meta": meta,
    })
}

async fn send(d: &Shared, request: Value) -> (StatusCode, Value) {
    call(d, "POST", "/coordination/direct/messages", request).await
}

async fn open(d: &Shared, event: &Value, id: &str) -> (StatusCode, Value) {
    let uri = format!(
        "/coordination/messages/{}/items/{id}",
        event["event_id"].as_str().unwrap()
    );
    call(d, "GET", &uri, Value::Null).await
}

fn claimed(d: &Shared, event: &Value) -> i64 {
    d.store
        .with_connection(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM item_files WHERE event_id = ?1",
                [event["event_id"].as_str().unwrap()],
                |row| row.get(0),
            )
        })
        .unwrap()
}

fn artifact(session: &str) -> String {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("report.txt");
    std::fs::write(&file, "first").unwrap();
    crate::artifacts::present(session, &file, Some("Report"), None, None)
        .unwrap()
        .artifact
        .id
}

#[tokio::test]
async fn a_direct_send_keeps_its_items_and_replays_after_the_upload_is_gone() {
    let d = daemon(&["a"]);
    let (reference, path) = upload(&d, "rows.csv", b"id,phone\n1,\n").await;
    assert!(reference.starts_with("upload:") && !reference.contains('/'));
    let request = dm(
        "press-1",
        "See [the rows](meta:rows).",
        json!([
            {"id": "rows", "ref": reference, "title": "rows.csv"},
            {"id": "how", "md": "Compared with the source."},
            {"id": "copy", "ref": reference, "attach": true, "extra": {"x": "1"}},
        ]),
    );
    let (status, sent) = send(&d, request.clone()).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{sent}");
    let meta = &sent["payload"]["meta"];
    assert_eq!(meta[0]["kind"], "file");
    assert_eq!(meta[0]["size"], 12);
    assert_eq!(meta[0]["attach"], false);
    assert_eq!(meta[1]["kind"], "note");
    assert_eq!(meta[1]["title"], "how");
    assert_eq!(meta[2]["extra"], json!({"x": "1"}));
    assert!(!sent.to_string().contains("Compared with the source"));
    let tiles = sent["payload"]["attachments"].as_array().unwrap();
    assert_eq!(tiles.len(), 1, "only the attached item gets a tile");
    assert_eq!(claimed(&d, &sent), 3);

    std::fs::remove_file(path).unwrap();
    let (status, again) = send(&d, request.clone()).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{again}");
    assert_eq!(again["event_id"], sent["event_id"]);
    assert_eq!(again["payload"], sent["payload"]);

    for changed in [
        dm("press-1", "Other words", json!([])),
        dm(
            "press-1",
            "See [the rows](meta:rows).",
            json!([{"id": "rows", "md": "swapped"}]),
        ),
    ] {
        let (status, body) = send(&d, changed).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"], "idempotency_conflict");
    }

    let (status, file) = open(&d, &sent, "ROWS").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(file["item"], meta[0]);
    assert_eq!(file["file"]["name"], "rows.csv");
    let kept = std::fs::read(file["file"]["path"].as_str().unwrap()).unwrap();
    assert_eq!(kept, b"id,phone\n1,\n");
    let (_, note) = open(&d, &sent, "how").await;
    assert_eq!(note["md"], "Compared with the source.");
    let (status, missing) = open(&d, &sent, "nope").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(missing["error"], "item_unavailable");
}

#[tokio::test]
async fn attachments_replay_after_deletion_and_old_messages_have_nothing_to_compare() {
    let d = daemon(&["a"]);
    let (_, path) = upload(&d, "old.txt", b"old").await;
    let mut request = dm("legacy", "look", json!([]));
    request["attachments"] = json!([{"path": path}]);
    let (status, sent) = send(&d, request.clone()).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{sent}");
    assert_eq!(
        sent["payload"]["attachments"][0]["name"],
        path.file_name().unwrap().to_str().unwrap()
    );
    assert!(sent["payload"].get("meta").is_none());
    std::fs::remove_file(&path).unwrap();
    assert_eq!(send(&d, request).await.1["event_id"], sent["event_id"]);

    let saved = d
        .store
        .send_direct_message(("human", "local"), ("agent", "a"), "before", "old-key", NOW)
        .unwrap();
    let (status, replayed) = send(&d, dm("old-key", "anything", json!([]))).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(replayed["event_id"], json!(saved.event_id));
    assert_eq!(replayed["payload"], saved.payload);
}

#[tokio::test]
async fn a_refused_send_names_the_item_and_saves_nothing() {
    let d = daemon(&["a"]);
    let (reference, path) = upload(&d, "one.txt", b"one").await;
    let gone = format!("upload:{:032x}.txt", 7);
    let cases = [
        (
            json!([{"id": "f", "ref": format!("upload:{}", path.display()), "attach": true}]),
            "invalid_reference",
            "f",
        ),
        (
            json!([{"id": "f", "ref": "canvas:board", "attach": true}]),
            "invalid_reference",
            "f",
        ),
        (
            json!([{"id": "f", "ref": gone, "attach": true}]),
            "source_unavailable",
            "f",
        ),
        (
            json!([{"id": "c", "ref": "canvas:missing-board/frame", "attach": true}]),
            "source_unavailable",
            "c",
        ),
        (
            json!([{"id": "v", "md": "words", "voice_note": true}]),
            "invalid_voice_note",
            "v",
        ),
        (
            json!([{"id": "v", "ref": reference, "voice_note": true}]),
            "invalid_voice_note",
            "v",
        ),
        (
            json!([{"id": "x", "md": "[y](meta:y)", "attach": true}, {"id": "y", "md": "[x](meta:x)"}]),
            "circular_items",
            "x",
        ),
    ];
    for (n, (meta, code, item)) in cases.into_iter().enumerate() {
        let (status, body) = send(&d, dm(&format!("bad-{n}"), "words", meta)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"], code, "{body}");
        assert_eq!(body["item"].as_str().unwrap_or_default(), item, "{body}");
        assert!(!body["message"].as_str().unwrap().is_empty());
    }
    let hidden = json!([{"id": "h", "md": "hidden"}]);
    let (status, body) = send(&d, dm("blank", " \n", hidden)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], "nothing_visible");
    let unknown = json!([{"id": "f", "ref": reference, "attach": true, "path": "/etc/passwd"}]);
    assert_eq!(
        send(&d, dm("unknown", "words", unknown)).await.0,
        StatusCode::UNPROCESSABLE_ENTITY
    );
    let thread = crate::coordination::direct_thread_id(("human", "local"), ("agent", "a"));
    assert!(
        d.store
            .recent_direct_thread_events(&thread, 5)
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn words_with_a_hidden_note_send_and_the_note_opens() {
    let d = daemon(&["a"]);
    let (status, sent) = send(&d, dm("h", "Done.", json!([{"id": "how", "md": "why"}]))).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{sent}");
    assert_eq!(sent["payload"]["body"], "Done.");
    assert_eq!(sent["payload"]["meta"][0]["attach"], false);
    assert!(sent["payload"].get("attachments").is_none());
    assert_eq!(open(&d, &sent, "how").await.1["md"], "why");
}

#[tokio::test]
async fn places_that_cannot_keep_items_refuse_them() {
    let d = daemon(&["a"]);
    let meta = json!([{"id": "n", "md": "note"}]);
    let pin = json!({"frame_id": "f", "dx": 0.0, "dy": 0.0, "text": "x"});
    for (method, uri, mut request) in [
        ("POST", "/session/handoff", json!({"session": "s", "to_agent": "a"})),
        ("POST", "/canvas/pins", pin),
        ("PATCH", "/canvas/pins", json!({"id": "p", "reply": "x"})),
        ("POST", "/canvas/pins/p/replies", json!({"text": "x"})),
    ] {
        request["meta"] = json!([]);
        let (_, body) = call(&d, method, uri, request.clone()).await;
        assert_ne!(body["error"], "items_unsupported", "{uri}");
        request["meta"] = meta.clone();
        let (status, body) = call(&d, method, uri, request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        assert_eq!(body["error"], "items_unsupported", "{uri}");
    }
}

#[tokio::test]
async fn eight_attached_items_are_accepted_and_nine_are_refused() {
    let d = daemon(&["a"]);
    let (reference, _) = upload(&d, "same.txt", b"same").await;
    let items = |count: usize| {
        (0..count)
            .map(|n| json!({"id": format!("i{n}"), "ref": reference, "attach": true}))
            .collect::<Vec<_>>()
    };
    let (status, sent) = send(&d, dm("eight", "", json!(items(8)))).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{sent}");
    assert_eq!(sent["payload"]["meta"].as_array().unwrap().len(), 8);
    let (status, body) = send(&d, dm("nine", "", json!(items(9)))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], "too_many_items");
}

#[tokio::test]
async fn a_send_whose_file_vanishes_before_saving_leaves_no_message() {
    let d = daemon(&["a"]);
    let missing = format!("sha256:{:064x}.txt", 9);
    let meta = json!([{"id": "f", "kind": "file", "ref": missing, "title": "f", "size": 1, "attach": false}]);
    let mut extra = serde_json::Map::new();
    extra.insert("meta".into(), meta);
    let sent = d.store.send_direct_with_payload(
        ("human", "local"),
        ("agent", "a"),
        "[f](meta:f)",
        "crash",
        NOW,
        None,
        None,
        None,
        extra,
    );
    assert!(sent.is_err());
    let rows: i64 = d
        .store
        .with_connection(|conn| {
            conn.query_row(
                "SELECT (SELECT COUNT(*) FROM board_events) + (SELECT COUNT(*) FROM message_deliveries)",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(rows, 0);
}

#[tokio::test]
async fn only_the_thread_can_open_an_item_and_unsend_closes_it() {
    let d = daemon(&["a", "b"]);
    let meta = json!([{"id": "n", "md": "note"}]);
    let (_, sent) = send(&d, dm("k", "[n](meta:n)", meta)).await;
    let id = sent["event_id"].as_str().unwrap();
    assert!(crate::items::read(&d.store, ("agent", "a"), id, "n").is_some());
    assert!(crate::items::read(&d.store, ("agent", "b"), id, "n").is_none());
    assert!(crate::items::read(&d.store, ("session", "a"), id, "n").is_none());

    d.store
        .unsend_message(
            id,
            None,
            ("human", "human"),
            &chrono::Utc::now().to_rfc3339(),
        )
        .unwrap();
    assert_eq!(claimed(&d, &sent), 0);
    assert_eq!(open(&d, &sent, "n").await.0, StatusCode::NOT_FOUND);
    let stored = d.store.event_by_id(id).unwrap().unwrap();
    assert!(stored.payload.get("meta").is_none());
}

#[tokio::test]
async fn a_group_shares_an_artifact_only_with_readers_who_can_open_it() {
    let d = daemon(&["maker", "other"]);
    let session = format!("s{}/worker", uuid::Uuid::new_v4().simple());
    let id = artifact(&session);
    crate::items::bind_session(&d.store, &session, "maker");
    let group = |members: &[&str]| {
        let members: Vec<String> = members.iter().map(|m| m.to_string()).collect();
        d.store
            .create_group("G", ("human", "human"), &members, None, NOW)
            .unwrap()
            .id
    };
    let post = json!({
        "body": "See [it](meta:src)", "idempotency_key": "g1",
        "meta": [{"id": "src", "ref": format!("artifact:{session}/{id}")}],
    });
    let uri = format!("/groups/{}/post", group(&["maker"]));
    let (status, sent) = call(&d, "POST", &uri, post.clone()).await;
    assert_eq!(status, StatusCode::OK, "{sent}");
    let pinned = format!("artifact:{session}/{id}@1");
    assert_eq!(sent["payload"]["meta"][0]["ref"], json!(pinned));
    let (_, opened) = open(&d, &sent, "src").await;
    assert_eq!(opened["source"]["version"], 1);
    let (_, again) = call(&d, "POST", &uri, post.clone()).await;
    assert_eq!(again["event_id"], sent["event_id"]);
    let mut changed = post.clone();
    changed["meta"][0]["title"] = json!("Renamed");
    let (status, body) = call(&d, "POST", &uri, changed).await;
    assert_eq!(
        (status, &body["error"]),
        (StatusCode::CONFLICT, &json!("idempotency_conflict"))
    );

    let uri = format!("/groups/{}/post", group(&["maker", "other"]));
    let (status, body) = call(&d, "POST", &uri, post).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], "source_not_shared");
    assert_eq!(body["item"], "src");
    assert!(body["message"].as_str().unwrap().contains("agent:other"));
}

#[tokio::test]
async fn pressing_twice_makes_one_task_note_and_removal_closes_its_items() {
    let d = daemon(&["a"]);
    let task = crate::coordination::Task::dispatched_to(
        "t1".into(),
        "work".into(),
        "Task".into(),
        "scope".into(),
        vec![],
        crate::coordination::HandoffMode::Resume,
        "human",
        "human",
        NOW.into(),
    );
    d.store.create_task(&task).unwrap();
    d.store.add_task_agent("t1", "a", "worker", NOW).unwrap();
    let thread = d.store.get_task("t1").unwrap().unwrap().thread_id;
    let uri = format!("/coordination/threads/{thread}/messages");
    let (reference, path) = upload(&d, "log.txt", b"log").await;
    let note = json!({
        "body": "Read [the log](meta:log)", "idempotency_key": "note-1",
        "meta": [{"id": "log", "ref": reference}],
    });
    let (status, sent) = call(&d, "POST", &uri, note.clone()).await;
    assert_eq!(status, StatusCode::OK, "{sent}");
    std::fs::remove_file(path).unwrap();
    let (status, again) = call(&d, "POST", &uri, note.clone()).await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again["event_id"], sent["event_id"]);
    let mut changed = note;
    changed["body"] = json!("Read [something](meta:log)");
    assert_eq!(
        call(&d, "POST", &uri, changed).await.0,
        StatusCode::CONFLICT
    );

    let id = sent["event_id"].as_str().unwrap();
    assert!(crate::items::read(&d.store, ("agent", "a"), id, "log").is_some());
    d.store.remove_task_agent("t1", "a", NOW).unwrap();
    assert!(crate::items::read(&d.store, ("agent", "a"), id, "log").is_none());
    assert_eq!(open(&d, &sent, "log").await.0, StatusCode::OK);
}

#[tokio::test]
async fn a_forward_carries_words_and_attached_items_that_outlive_the_original() {
    let d = daemon(&["a", "b"]);
    let (reference, _) = upload(&d, "keep.txt", b"keep").await;
    let meta = json!([
        {"id": "tile", "ref": reference, "attach": true},
        {"id": "secret", "md": "hidden words"},
    ]);
    let (_, sent) = send(&d, dm("f", "See [the file](meta:tile).", meta)).await;
    let original: CoordinationEvent = serde_json::from_value(sent.clone()).unwrap();
    let audience = [
        ("agent".to_string(), "a".to_string()),
        ("agent".into(), "b".into()),
    ];
    let items = crate::items::forwarded(&d.store, &audience, &original).unwrap();
    assert_eq!(items.as_array().unwrap().len(), 1);
    let mut extra = serde_json::Map::new();
    extra.insert("meta".into(), items);
    let (copy, _) = d
        .store
        .send_direct_with_payload(
            ("agent", "a"),
            ("agent", "b"),
            "fyi",
            "fwd",
            NOW,
            None,
            None,
            None,
            extra,
        )
        .unwrap();
    d.store
        .unsend_message(
            &original.event_id,
            None,
            ("human", "human"),
            &chrono::Utc::now().to_rfc3339(),
        )
        .unwrap();
    let opened = crate::items::read(&d.store, ("agent", "b"), &copy.event_id, "tile").unwrap();
    assert_eq!(opened["file"]["size"], 4);
    assert!(crate::items::read(&d.store, ("agent", "b"), &copy.event_id, "secret").is_none());
}

#[test]
fn a_desk_row_names_items_without_hiding_that_its_words_were_shown() {
    let payload = json!({"meta": [{"id": "rows"}, {"id": "how"}]});
    let tag = crate::items::desk_tag(&payload);
    assert_eq!(tag, " (items rows,how; read.item opens one)");
    assert_eq!(
        crate::items::without_desk_tag(&format!("{tag}: words")),
        ": words"
    );
    assert_eq!(crate::items::without_desk_tag(": words"), ": words");
    assert_eq!(crate::items::desk_tag(&json!({})), "");
}
