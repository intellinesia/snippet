use super::*;
use serde_json::json;

#[test]
fn durable_notification_journal_deduplicates_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("notifications.db");
    let first;
    {
        let store = crate::store::Store::open(&path).unwrap();
        first = store
            .append_notification_event(
                json!({"kind":"task.message", "source_key":"source-1"}),
                86400,
            )
            .unwrap();
        let duplicate = store
            .append_notification_event(
                json!({"kind":"task.message", "source_key":"source-1"}),
                86400,
            )
            .unwrap();
        assert_eq!(first, duplicate);
        assert!(uuid::Uuid::parse_str(first["notification_id"].as_str().unwrap()).is_ok());
    }
    let store = crate::store::Store::open(&path).unwrap();
    assert_eq!(
        store.notification_events_since(0, 501).unwrap(),
        vec![first.clone()]
    );
    let next = store
        .append_notification_event(json!({"kind":"done"}), 86400)
        .unwrap();
    assert!(next["event_id"].as_u64() > first["event_id"].as_u64());
}

#[test]
fn notification_policy_pagination_expiry_and_legacy_filtering() {
    let mut settings = crate::lead::ControlSettings::default();
    settings.notification_policy = "all_sessions".into();
    let future = chrono::Utc::now().timestamp() + 100;
    let row = |id, expiry| json!({"event_id":id,"notification_id":"uuid","expires_at":expiry,"destination":{"type":"session","id":"worker"}});
    let rows = vec![
        json!({"event_id":1,"notify":true}),
        row(2, 0),
        row(3, future),
        row(4, future),
    ];
    let page = notification_page(rows.clone(), &settings, 0, 1);
    assert_eq!(page["next_cursor"], 3);
    assert_eq!(page["has_more"], true);
    assert_eq!(page["events"].as_array().unwrap().len(), 1);
    settings.notification_policy = "none".into();
    let page = notification_page(rows.clone(), &settings, 0, 1);
    assert_eq!(page["next_cursor"], 4);
    assert_eq!(page["has_more"], false);
    assert!(page["events"].as_array().unwrap().is_empty());
    settings.notification_policy = "lead_only".into();
    assert!(!notification_allowed(&settings, &rows[2]));
    settings.lead_session_id = Some("worker".into());
    assert!(notification_allowed(&settings, &rows[2]));
}

#[test]
fn actionable_candidates_do_not_include_ui_only_events() {
    for kind in ["running", "term", "models", "activity"] {
        assert!(notification_candidate(&json!({"kind":kind,"session":"s"})).is_none());
    }
    for kind in ["waiting", "done", "error", "idle"] {
        let candidate =
            notification_candidate(&json!({"kind":kind,"session":"s","notify":true})).unwrap();
        assert_eq!(candidate["destination"], json!({"type":"session","id":"s"}));
        assert!(candidate.get("notify").is_none());
    }
    let direct = notification_candidate(&json!({"kind":"coordination_event","event":{"event_type":"direct_message.sent","event_id":"source","thread_id":"thread","payload":{"recipient":"session:s","body":"question"}}})).unwrap();
    assert_eq!(direct["destination"], json!({"type":"session","id":"s"}));
    assert_eq!(direct["thread_id"], "thread");
    assert_eq!(
        direct["payload"],
        json!({"recipient":"session:s","body":"question"})
    );
    assert_eq!(direct["source_key"], "source");
    assert!(notification_candidate(&json!({"kind":"coordination_event","event":{"event_type":"direct_message.sent","thread_id":"thread","payload":{"recipient":"human:local"}}})).is_none());
    let mention = notification_candidate(&json!({"kind":"coordination_event","event":{"event_type":"group_message","event_id":"g1","thread_id":"group:x","payload":{"from_kind":"agent","from_id":"scout","body":"@human pick one","mentions":["human"]}}})).unwrap();
    assert_eq!(mention["kind"], "group_mention");
    assert_eq!(
        mention["destination"],
        json!({"type":"conversation","id":"group:x"})
    );
    assert_eq!(mention["title"], "scout mentioned you");
    assert!(notification_allowed(
        &crate::lead::ControlSettings::default(),
        &mention
    ));
    for payload in [
        json!({"from_kind":"agent","from_id":"scout","body":"hi","mentions":["lead"]}),
        json!({"from_kind":"human","from_id":"human","body":"hi","mentions":["human"]}),
    ] {
        assert!(notification_candidate(&json!({"kind":"coordination_event","event":{"event_type":"group_message","event_id":"g2","thread_id":"group:x","payload":payload}})).is_none());
    }
    let task = notification_candidate(&json!({"kind":"coordination_event","event":{"event_type":"task.message","event_id":"source","correlation_id":"task","payload":{"body":"help"}}})).unwrap();
    assert_eq!(task["destination"]["type"], "task");
    for event_type in ["direct_message.read", "direct_message.delivered"] {
        assert!(
            notification_candidate(&json!({"kind":"coordination_event","event":{"event_type":event_type,"event_id":"e","thread_id":"t"}})).is_none(),
            "{event_type} must not become a notification"
        );
    }
}

#[test]
fn finished_notifications_skip_inbox_sessions_and_their_lanes() {
    for session in ["inbox-growth-advisor", "inbox-growth-advisor/lanes/lane-3"] {
        for kind in ["done", "idle"] {
            assert!(
                notification_candidate(&json!({"kind": kind, "session": session})).is_none(),
                "{session} {kind}"
            );
        }
    }
    assert!(
        notification_candidate(&json!({"kind": "idle", "session": "project-1/conversations/abc"}))
            .is_some()
    );
}

#[test]
fn finished_notifications_skip_project_lanes() {
    let lane = "project-1/conversations/abc/lanes/lane-355";
    for kind in ["done", "idle"] {
        assert!(
            notification_candidate(&json!({"kind": kind, "session": lane})).is_none(),
            "{kind}"
        );
    }
}

#[test]
fn unsend_frames_never_notify_and_revoked_rows_leave_replay() {
    let unsent = json!({"kind": "coordination_event", "event": {
        "event_id": "e1", "thread_id": "group:g", "event_type": "group_message",
        "payload": {"body": "", "from_kind": "agent", "from_id": "a", "mentions": ["human"],
                    "unsent": {"at": "t", "by_kind": "agent", "by_id": "a"}}}});
    assert!(notification_candidate(&unsent).is_none());
    assert!(notification_candidate(&json!({"kind": "message_unsent", "event_id": "e1"})).is_none());
    assert!(
        notification_candidate(&json!({"kind": "notification_revoked", "notification_ids": ["n"]}))
            .is_none()
    );

    let store = crate::store::Store::open_in_memory().unwrap();
    let mut settings = crate::lead::ControlSettings::default();
    settings.notification_policy = "all_sessions".into();
    let shown = store
        .append_notification_event(
            json!({"kind": "group_mention", "body": "secret", "source_key": "e1",
            "destination": {"type": "conversation", "id": "group:g"}}),
            86400,
        )
        .unwrap();
    let before = notification_page_from_store(&store, &settings, 0, 10).unwrap();
    assert_eq!(before["events"].as_array().unwrap().len(), 1);
    store
        .with_connection(|conn| {
            conn.execute(
                "UPDATE notification_journal SET payload_json = json_set(json_remove(payload_json, '$.body'), '$.revoked_at', 1)",
                [],
            )
        })
        .unwrap();
    for page in [
        notification_page_from_store(&store, &settings, 0, 10).unwrap(),
        notification_tuple_page(&store, &settings, 0, 0, 10).unwrap(),
    ] {
        assert!(page["events"].as_array().unwrap().is_empty());
        assert_eq!(page["revoked"], json!([shown["notification_id"]]));
        assert!(!page.to_string().contains("secret"));
    }
}
