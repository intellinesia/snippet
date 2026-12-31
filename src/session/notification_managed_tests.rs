use super::*;
use crate::coordination::types::{Agent, AgentKind, AgentStatus};
use crate::harness::{HarnessEvent, HarnessState, HarnessStatus};
use crate::store::Store;
use serde_json::json;

fn store() -> Store {
    let store = Store::open_in_memory().unwrap();
    let mut settings = crate::lead::ControlSettings::default();
    settings.notification_policy = "all_sessions".into();
    store.save_control_settings(&settings).unwrap();
    store
        .create_agent(&Agent {
            id: "a".into(),
            display_name: "Scout".into(),
            handle: "a".into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        })
        .unwrap();
    store
}

fn session(store: &Store, id: &str, managed_by: &str, wait: Option<HarnessEvent>) {
    let mut state = HarnessState::blank("/tmp", None);
    if let Some(event) = wait {
        state.status = HarnessStatus::WaitingForInput;
        if let HarnessEvent::UserQuestion { questions } = &event {
            state.pending_question = Some(questions.clone());
        }
        state.events.push(event);
    }
    let extras = crate::conversations::SessionExtras {
        agent_id: Some("a".into()),
        ..Default::default()
    };
    store.import_session(id, "wk", &state, &extras).unwrap();
    store.set_session_managed_by(id, managed_by).unwrap();
}

fn question() -> HarnessEvent {
    HarnessEvent::UserQuestion {
        questions: json!({"questions": [
            {"id": "q0", "text": "Which colour?", "answer_kind": {"kind": "free_text"}}
        ]}),
    }
}

fn approval() -> HarnessEvent {
    HarnessEvent::ApprovalRequest {
        tool_name: "bash".into(),
        summary: "action".into(),
        index: 1,
        total: 1,
        title: None,
        reason: None,
        rule: None,
        command: None,
    }
}

fn alerts(store: &Store, session: &str, kind: &str) -> usize {
    let (events, mut receiver) = broadcast::channel(8);
    emit_device_event_with_store(
        json!({"kind": kind, "session": session}),
        Some(store),
        &events,
    );
    let mut alerts = 0;
    let mut raw = 0;
    while let Ok(frame) = receiver.try_recv() {
        if frame["kind"] == "notification" {
            alerts += 1;
        } else {
            raw += 1;
        }
    }
    assert_eq!(raw, 1, "clients still refresh on {kind}");
    alerts
}

fn replayed(store: &Store) -> (usize, usize) {
    let settings = store.load_control_settings().unwrap();
    let count = |page: serde_json::Value| page["events"].as_array().unwrap().len();
    (
        count(notification_page_from_store(store, &settings, 0, 100).unwrap()),
        count(notification_tuple_page(store, &settings, 0, 0, 100).unwrap()),
    )
}

#[test]
fn only_an_approval_from_an_agent_managed_session_alerts_the_user() {
    let store = store();
    session(&store, "idle", "agent", None);
    session(&store, "asks", "agent", Some(question()));
    session(&store, "approves", "agent", Some(approval()));
    session(&store, "mine", "human", Some(question()));
    session(&store, "idle/lanes/lane-1", "human", None);
    for kind in ["idle", "done", "error"] {
        assert_eq!(alerts(&store, "idle", kind), 0, "{kind}");
        assert_eq!(alerts(&store, "idle/lanes/lane-1", kind), 0, "lane {kind}");
    }
    assert_eq!(alerts(&store, "asks", "waiting"), 0);
    assert_eq!(replayed(&store), (0, 0));
    assert_eq!(alerts(&store, "approves", "waiting"), 1);
    assert_eq!(alerts(&store, "mine", "waiting"), 1);
    assert_eq!(replayed(&store), (2, 2));
}

#[test]
fn ownership_decides_live_alerts_and_the_replay_of_old_rows() {
    let store = store();
    session(&store, "s1", "human", None);
    assert_eq!(alerts(&store, "s1", "idle"), 1);
    assert_eq!(replayed(&store), (1, 1));
    store.set_session_managed_by("s1", "agent").unwrap();
    assert_eq!(replayed(&store), (0, 0));
    assert_eq!(alerts(&store, "s1", "error"), 0);
    store.set_session_managed_by("s1", "human").unwrap();
    assert_eq!(alerts(&store, "s1", "error"), 1);
}

#[test]
fn a_desk_taking_over_silences_only_a_session_a_desk_already_ran() {
    let store = store();
    let take = |id: &str| store.take_over_session(id).unwrap();
    session(&store, "mine", "human", Some(question()));
    take("mine");
    take("mine");
    for kind in ["waiting", "error", "done"] {
        assert_eq!(alerts(&store, "mine", kind), 1, "{kind}");
    }
    assert_eq!(replayed(&store), (3, 3));
    assert!(crate::coordination::origin::user_attention(&store, "mine").is_some());
    let mail = json!({
        "kind": "direct_message.sent",
        "destination": {"type": "session", "id": "mine"},
    });
    assert!(!crate::coordination::origin::notifies_user(&store, &mail));

    session(&store, "desks", "agent", None);
    store.set_session_managed_by("desks", "human").unwrap();
    assert_eq!(alerts(&store, "desks", "error"), 1);
    take("desks");
    assert_eq!(alerts(&store, "desks", "error"), 0);

    // Rows from before the column was added.
    session(&store, "old", "agent", None);
    store
        .with_connection(|c| {
            c.execute(
                "UPDATE sessions SET desk_started = NULL WHERE id = 'old'",
                [],
            )
        })
        .unwrap();
    assert_eq!(alerts(&store, "old", "error"), 0);
}

#[test]
fn a_session_with_no_working_desk_still_alerts() {
    let store = store();
    session(&store, "s1", "agent", None);
    store
        .with_connection(|c| c.execute("UPDATE agents SET status='disabled' WHERE id='a'", []))
        .unwrap();
    assert_eq!(alerts(&store, "s1", "error"), 1);
}
