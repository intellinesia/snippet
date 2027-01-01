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
        .uri(format!(
            "{uri}{}token=test-token",
            if uri.contains('?') { '&' } else { '?' }
        ))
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
async fn attached_files_reach_every_chat_in_order_with_their_names_and_kinds() {
    let d = daemon(&["a"]);
    let group = d
        .store
        .create_group("build", ("human", "human"), &["a".into()], None, NOW)
        .unwrap()
        .id;
    let (report, _) = upload(&d, "report.pdf", b"%PDF").await;
    let (image, _) = upload(&d, "screen.png", b"png").await;
    let meta = json!([
        {"id": "a", "ref": report, "title": "Q3 report.pdf", "attach": true},
        {"id": "b", "ref": image, "title": "screen.png", "attach": true},
    ]);
    let post = json!({"body": "", "meta": meta});
    for (uri, request) in [
        (
            "/coordination/direct/messages".into(),
            dm("files", "", meta),
        ),
        (format!("/groups/{group}/post"), post.clone()),
        ("/coordination/threads/t/messages".into(), post),
    ] {
        let (status, sent) = call(&d, "POST", &uri, request).await;
        assert!(status.is_success(), "{uri}: {sent}");
        let files = &sent["payload"]["attachments"];
        assert_eq!(files[0]["name"], "Q3 report.pdf", "{uri}");
        assert_eq!(files[0]["mime"], "application/pdf");
        assert_eq!(files[1]["kind"], "image");
        let body = sent["payload"]["body"].as_str().unwrap();
        assert!(body.contains("screen.png; call view_image"), "{body}");
    }
}

#[tokio::test]
async fn files_from_an_app_that_was_not_updated_are_refused_everywhere() {
    let d = daemon(&["a"]);
    let group = d
        .store
        .create_group("build", ("human", "human"), &["a".into()], None, NOW)
        .unwrap()
        .id;
    let thread = crate::coordination::direct_thread_id(("human", "local"), ("agent", "a"));
    let (_, path) = upload(&d, "old.txt", b"old").await;
    let mut direct = dm("old", "look", json!([]));
    direct["attachments"] = json!([{"path": path}]);
    let post = json!({"body": "look", "attachments": [{"path": path}]});
    for (uri, thread, request) in [
        ("/coordination/direct/messages".into(), &thread, direct),
        (format!("/groups/{group}/post"), &group, post.clone()),
        (
            "/coordination/threads/t/messages".into(),
            &"t".to_string(),
            post,
        ),
    ] {
        let (status, refused) = call(&d, "POST", &uri, request.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        assert_eq!(refused["error"], APP_OUTDATED);
        assert!(d.store.events_for_thread(thread, 0, 10).unwrap().is_empty());

        // Older apps send an empty list with plain words.
        let mut words = request;
        words["attachments"] = json!([]);
        let (status, sent) = call(&d, "POST", &uri, words).await;
        assert!(status.is_success(), "{uri}: {sent}");
    }
}

#[tokio::test]
async fn a_file_send_accepted_before_the_update_replays_and_a_changed_one_conflicts() {
    let d = daemon(&["a"]);
    let group = d
        .store
        .create_group("build", ("human", "human"), &["a".into()], None, NOW)
        .unwrap()
        .id;
    let (_, path) = upload(&d, "old.txt", b"old").await;
    let body = format!("look\n\n[attached file: {}]", path.display());
    let direct_saved = d
        .store
        .send_direct_message(("human", "local"), ("agent", "a"), &body, "old", NOW)
        .unwrap();
    let group_saved = d
        .store
        .post_group_message_with_outcome(
            &group,
            ("human", "human"),
            &body,
            &[],
            None,
            "group-post:old",
            NOW,
            Some(json!({"request_fingerprint": "from the earlier daemon"})),
        )
        .unwrap()
        .0;
    let mut note_saved = direct_saved.clone();
    note_saved.event_id = "note".into();
    note_saved.sequence = 0;
    note_saved.partition_key = "thread:t".into();
    note_saved.thread_id = "t".into();
    note_saved.event_type = "message.posted".into();
    note_saved.actor_id = "human".into();
    note_saved.payload = json!({"body": body, "thread_id": "t"});
    let note_saved = d.store.append_event(&note_saved).unwrap();
    std::fs::remove_file(&path).unwrap();

    let files = json!([{"path": path}]);
    let post = |key: &str| json!({"body": "look", "idempotency_key": key});
    for (uri, thread, saved, request) in [
        (
            "/coordination/direct/messages".to_string(),
            direct_saved.thread_id.clone(),
            direct_saved,
            dm("old", "look", json!([])),
        ),
        (
            format!("/groups/{group}/post"),
            group,
            group_saved,
            post("old"),
        ),
        (
            "/coordination/threads/t/messages".into(),
            "t".into(),
            note_saved,
            post("old"),
        ),
    ] {
        let count = || d.store.events_for_thread(&thread, 0, 50).unwrap().len();
        let before = count();
        let mut retry = request.clone();
        retry["attachments"] = files.clone();
        let (status, replayed) = call(&d, "POST", &uri, retry.clone()).await;
        assert!(status.is_success(), "{uri}: {replayed}");
        assert_eq!(replayed["event_id"], json!(saved.event_id), "{uri}");

        // Only a message this daemon saved can tell that the files were added later.
        let mut words = request;
        words["idempotency_key"] = json!("new");
        let (status, sent) = call(&d, "POST", &uri, words).await;
        assert!(status.is_success(), "{uri}: {sent}");
        retry["idempotency_key"] = json!("new");
        let (status, refused) = call(&d, "POST", &uri, retry).await;
        assert_eq!(status, StatusCode::CONFLICT, "{uri}: {refused}");
        assert_eq!(refused["error"], "idempotency_conflict");
        assert_eq!(count(), before + 1, "{uri}");
    }
}

// Chats with an agent transcribe audio, so a task thread stands in for them.
#[tokio::test]
async fn a_recorded_voice_note_is_told_apart_from_a_picked_recording() {
    let d = daemon(&[]);
    let (take, _) = upload(&d, "take.m4a", b"aud").await;
    let post = json!({"body": "", "meta": [
        {"id": "a", "ref": take, "title": "Take", "attach": true, "voice_note": true},
        {"id": "b", "ref": take, "title": "Song.m4a", "attach": true},
    ]});
    let (status, sent) = call(&d, "POST", "/coordination/threads/t/messages", post).await;
    assert_eq!(status, StatusCode::OK, "{sent}");
    let files = &sent["payload"]["attachments"];
    assert_eq!(files[0]["voice_note"], true);
    assert!(files[1].get("voice_note").is_none());
    let body = sent["payload"]["body"].as_str().unwrap();
    assert!(body.contains("Take.m4a; recorded voice note: "), "{body}");
    assert!(body.contains("Song.m4a; read it at this exact path: "));
}

#[tokio::test]
async fn a_message_saved_before_fingerprints_replays() {
    let d = daemon(&["a"]);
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

async fn frame(d: &Shared) {
    let ops =
        json!([{"op": "create_frame", "id": "hero", "title": "Hero", "html": "<div>x</div>"}]);
    let batch = json!({"canvas_id": "sh", "label": "f", "ops": ops});
    let (status, body) = call(d, "POST", "/canvas/batch", batch).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

fn comment(text: &str, meta: Value) -> Value {
    json!({"canvas_id": "sh", "frame_id": "hero", "dx": 0.5, "dy": 0.5, "text": text, "meta": meta})
}

async fn share(d: &Shared) -> String {
    let request = json!({"canvas_id": "sh", "scope": "comment"});
    let (_, made) = call(d, "POST", "/canvas/shares", request).await;
    made["path"].as_str().unwrap().to_string()
}

async fn open_comment(d: &Shared, comment: &Value, id: &str) -> (StatusCode, Value) {
    let event = json!({"event_id": comment["message_id"]});
    open(d, &event, id).await
}

fn kept(d: &Shared) -> i64 {
    d.store
        .with_connection(|conn| {
            conn.query_row("SELECT COUNT(*) FROM item_messages", [], |row| row.get(0))
        })
        .unwrap()
}

#[tokio::test]
async fn a_share_link_shows_the_words_of_a_comment_and_no_sign_of_its_items() {
    let d = daemon(&["a"]);
    frame(&d).await;
    let link = share(&d).await;
    let (file, path) = upload(&d, "secret-plan.txt", b"file words").await;
    let meta = json!([
        {"id": "n", "md": "hidden words", "title": "Hidden title"},
        {"id": "f", "ref": file, "attach": true},
    ]);
    let (status, made) = call(
        &d,
        "POST",
        "/canvas/pins",
        comment("see [this](meta:n)", meta),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{made}");
    let root = made["pin"]["comments"][0].clone();
    assert_eq!(root["text"], "see [this](meta:n)");
    assert_eq!(root["meta"].as_array().unwrap().len(), 2);
    let pin = made["pin"]["id"].as_str().unwrap();
    let only_file =
        json!({"canvas_id": "sh", "text": "", "meta": [{"id": "g", "ref": file, "attach": true}]});
    let replies = format!("/canvas/pins/{pin}/replies");
    let (status, body) = call(&d, "POST", &format!("{replies}?canvas_id=sh"), only_file).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    // The signed-in reader opens both.
    let (status, note) = open_comment(&d, &root, "n").await;
    assert_eq!(status, StatusCode::OK, "{note}");
    assert!(note.to_string().contains("hidden words"));
    assert_eq!(open_comment(&d, &root, "f").await.0, StatusCode::OK);

    let guest_reply = json!({"text": "ok", "name": "Dana"});
    let mut shown = vec![
        call(&d, "GET", &link, Value::Null).await,
        call(&d, "GET", &format!("{link}/pins"), Value::Null).await,
        call(
            &d,
            "POST",
            &format!("{link}/pins/{pin}/replies"),
            guest_reply,
        )
        .await,
    ];
    shown.push(
        call(
            &d,
            "POST",
            &format!("{link}/pins"),
            comment("mine", json!([])),
        )
        .await,
    );
    let message_id = root["message_id"].as_str().unwrap();
    for (status, body) in &shown {
        assert!(status.is_success(), "{body}");
        let text = body.to_string();
        for private in [
            "hidden words",
            "Hidden title",
            "secret-plan",
            "meta",
            "sha256:",
            message_id,
            path.to_str().unwrap(),
        ] {
            assert!(!text.contains(private), "{private} in {text}");
        }
    }
    assert_eq!(shown[1].1["pins"][0]["text"], "see this");
    assert_eq!(shown[1].1["pins"][0]["comments"][1]["text"], "");

    // The link opens no item, with or without its secret, and cannot send one.
    let uri = format!("/coordination/messages/{message_id}/items/n");
    for uri in [
        uri.clone(),
        format!("{link}{uri}"),
        format!("{link}/items/n"),
    ] {
        let request = axum::http::Request::get(&uri)
            .body(axum::body::Body::empty())
            .unwrap();
        let status = daemon_router(&d).oneshot(request).await.unwrap().status();
        assert!(status.is_client_error(), "{uri}: {status}");
    }
    let note = json!([{"id": "n", "md": "note"}]);
    for (uri, request) in [
        (format!("{link}/pins"), comment("x", note.clone())),
        (
            format!("{link}/pins/{pin}/replies"),
            json!({"text": "x", "meta": note}),
        ),
    ] {
        let (status, body) = call(&d, "POST", &uri, request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"], "items_unsupported");
    }
}

#[tokio::test]
async fn a_repeated_comment_is_saved_once_even_after_a_restart() {
    let d = daemon(&["a"]);
    frame(&d).await;
    let (file, path) = upload(&d, "a.txt", b"one").await;
    let mut request = comment("x", json!([{"id": "f", "ref": file, "attach": true}]));
    request["idempotency_key"] = json!("k");
    let (status, first) = call(&d, "POST", "/canvas/pins", request.clone()).await;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    std::fs::remove_file(path).unwrap();
    let (_, again) = call(&d, "POST", "/canvas/pins", request.clone()).await;
    assert_eq!(again, first);

    let mut changed = request.clone();
    changed["text"] = json!("y");
    let (status, body) = call(&d, "POST", "/canvas/pins", changed).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "idempotency_conflict");

    let root = d
        .canvas
        .store("sh")
        .unwrap()
        .lock()
        .unwrap()
        .root()
        .parent()
        .unwrap()
        .to_path_buf();
    let reopened = crate::canvas::CanvasStore::open(root, "sh").unwrap();
    let (_, thread) = reopened.comment_request("k").unwrap();
    assert_eq!(first["pin"]["id"], json!(thread));
    assert_eq!(reopened.pins(None, None).len(), 1);
    assert_eq!(kept(&d), 1);
}

#[tokio::test]
async fn a_comment_cut_off_before_the_canvas_saved_it_lets_go_of_its_items() {
    let d = daemon(&["a"]);
    frame(&d).await;
    let note = json!([{"id": "n", "md": "note", "attach": true}]);
    let (_, sent) = call(&d, "POST", "/canvas/pins", comment("x", note)).await;
    let shown = &sent["pin"]["comments"][0];
    let place = format!("{}sh", crate::items::CANVAS_PLACE);
    crate::items::replace_message(&d.store, "cm-cut", &place, &shown["meta"]).unwrap();
    crate::items::replace_message(&d.store, "sm-other", "s1", &shown["meta"]).unwrap();
    assert_eq!(kept(&d), 3);

    let release = |before: &str| {
        crate::canvas::comments::release_unsaved(&d.store, &d.canvas, before);
        kept(&d)
    };
    assert_eq!(release("2000-01-01T00:00:00+00:00"), 3);
    assert_eq!(release(&chrono::Utc::now().to_rfc3339()), 2);
    assert_eq!(open_comment(&d, shown, "n").await.0, StatusCode::OK);
}

#[tokio::test]
async fn a_refused_comment_saves_nothing_and_an_edit_keeps_its_items() {
    let d = daemon(&["a"]);
    frame(&d).await;
    let note = json!([{"id": "n", "md": "note"}]);
    let (file, _) = upload(&d, "voice.m4a", b"sound").await;
    let voice = json!([{"id": "v", "ref": file, "attach": true, "voice_note": true}]);
    for (request, code) in [
        (comment("", note.clone()), "nothing_visible"),
        (comment("[x](meta:gone)", note.clone()), "missing_item"),
        (comment("x", voice), "invalid_voice_note"),
    ] {
        let (status, body) = call(&d, "POST", "/canvas/pins", request).await;
        assert!(status.is_client_error(), "{body}");
        assert_eq!(body["error"], code, "{body}");
    }
    let mut astray = comment("x", note.clone());
    astray["frame_id"] = json!("nowhere");
    assert!(
        call(&d, "POST", "/canvas/pins", astray)
            .await
            .0
            .is_client_error()
    );
    assert_eq!(kept(&d), 0);

    let (_, made) = call(
        &d,
        "POST",
        "/canvas/pins",
        comment("[x](meta:n)", note.clone()),
    )
    .await;
    let edit = |more: Value| {
        let mut request = json!({"canvas_id": "sh", "id": made["pin"]["id"]});
        request
            .as_object_mut()
            .unwrap()
            .extend(more.as_object().unwrap().clone());
        request
    };
    let (_, body) = call(
        &d,
        "PATCH",
        "/canvas/pins",
        edit(json!({"text": "z", "meta": note})),
    )
    .await;
    assert_eq!(body["error"], "invalid_meta");
    let (_, body) = call(
        &d,
        "PATCH",
        "/canvas/pins",
        edit(json!({"text": "[z](meta:q)"})),
    )
    .await;
    assert_eq!(body["error"], "missing_item");
    let (status, body) = call(
        &d,
        "PATCH",
        "/canvas/pins",
        edit(json!({"text": "[z](meta:n)"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["pin"]["comments"][0]["meta"],
        made["pin"]["comments"][0]["meta"]
    );
}

#[tokio::test]
async fn a_comment_pins_its_sources_for_everyone_on_the_canvas() {
    let d = daemon(&["a", "b"]);
    frame(&d).await;
    let session = format!("s-{}", uuid::Uuid::new_v4().simple());
    crate::items::bind_session(&d.store, &session, "a");
    let made = artifact(&session);
    let meta = json!([{"id": "r", "ref": format!("artifact:{session}/{made}"), "attach": true}]);
    let (status, body) = call(&d, "POST", "/canvas/pins", comment("x", meta)).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let root = &body["pin"]["comments"][0];
    let pinned = root["meta"][0]["ref"].as_str().unwrap();
    assert!(pinned.ends_with("@1"), "{pinned}");
    let id = root["message_id"].as_str().unwrap();
    assert!(crate::items::read(&d.store, ("agent", "a"), id, "r").is_some());
    assert!(crate::items::read(&d.store, ("agent", "b"), id, "r").is_some());

    // Opening it in a comment does not let b send it on by its ref.
    let mut from_b = comment("x", json!([{"id": "r", "ref": pinned, "attach": true}]));
    from_b["author"] = json!({"kind": "agent", "id": "b"});
    let (status, body) = call(&d, "POST", "/canvas/pins", from_b).await;
    assert!(status.is_client_error(), "{body}");
    assert_eq!(body["error"], "source_not_shared");
}

#[test]
fn an_old_comment_line_reads_as_it_did() {
    let line = r#"{"format_version":1,"ts":1,"author":{"kind":"user","id":"user"},"event":"reply","thread_id":"p","comment_id":"c","text":"[x](meta:n)"}"#;
    let record: crate::canvas::CommentRecord = serde_json::from_str(line).unwrap();
    let again: Value = serde_json::to_value(&record).unwrap();
    assert_eq!(again, serde_json::from_str::<Value>(line).unwrap());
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
async fn a_group_post_shares_one_artifact_version_until_it_is_unsent() {
    let d = daemon(&["maker", "other", "outsider"]);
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
    let (status, sent) = call(&d, "POST", &uri, post).await;
    assert_eq!(status, StatusCode::OK, "{sent}");
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("report.txt");
    std::fs::write(&file, "second").unwrap();
    crate::artifacts::present(&session, &file, None, Some(&id), None).unwrap();
    let event = sent["event_id"].as_str().unwrap();
    let opens = |agent| crate::items::read(&d.store, ("agent", agent), event, "src");
    for agent in ["maker", "other"] {
        assert_eq!(opens(agent).unwrap()["source"]["ref"], json!(pinned));
    }
    assert!(opens("outsider").is_none());
    d.store
        .unsend_message(
            event,
            None,
            ("human", "human"),
            &chrono::Utc::now().to_rfc3339(),
        )
        .unwrap();
    assert!(opens("other").is_none());
    assert_eq!(open(&d, &sent, "src").await.0, StatusCode::NOT_FOUND);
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
    let sender = [("agent".to_string(), "a".to_string())];
    let items = crate::items::forwarded(&d.store, &sender, &original).unwrap();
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
