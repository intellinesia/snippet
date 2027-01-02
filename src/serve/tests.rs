use super::*;

pub(super) fn test_daemon() -> Daemon {
    Daemon {
        config: std::sync::Mutex::new(SnippetConfig::default()),
        config_path: PathBuf::new(),
        token: String::new(),
        hostname: String::from("test"),
        sessions: Mutex::new(HashMap::new()),
        shells: crate::term::SessionTerms::new(global_shell_cwd()),
        git_write: Mutex::new(()),
        admission_owner: uuid::Uuid::new_v4().to_string(),
        queue_hidden: std::sync::Mutex::new(HashMap::new()),
        queue_revision: AtomicU64::new(0),
        drain: DrainControl::default(),
        lead_root: crate::test_dirs::fixture_dir(),
        store: crate::store::Store::open_in_memory().unwrap(),
        coordination_events: tokio::sync::broadcast::channel(256).0,
        recurring_root: crate::test_dirs::fixture_dir(),
        canvas: std::sync::Arc::new(crate::canvas::CanvasService::with_stub_renderer(
            crate::test_dirs::fixture_dir(),
        )),
    }
}

#[tokio::test]
async fn guarded_brief_acknowledges_stale_but_retries_store_failure() {
    let daemon = test_daemon();
    let input = || LoopInput::UserMessage("test brief".into());
    assert_eq!(
        daemon
            .deliver_guarded(
                "not-a-session",
                input(),
                Some(TaskDeliveryGuard {
                    task_id: "no-longer-active",
                    attempt: Some(1),
                    brief: None
                })
            )
            .await
            .unwrap(),
        DeliveryOutcome::Stale,
    );
    daemon
        .store
        .with_connection(|c| c.execute_batch("ALTER TABLE tasks RENAME TO unavailable_tasks"))
        .unwrap();
    assert!(
        daemon
            .deliver_guarded(
                "not-a-session",
                input(),
                Some(TaskDeliveryGuard {
                    task_id: "no-longer-active",
                    attempt: Some(1),
                    brief: None
                })
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn actionable_api_errors_keep_legacy_text_and_machine_fields() {
    let error = serde_json::json!({
        "code":"task_stale_revision",
        "message":"read it again",
        "field":"expected_version",
        "retryable":false,
        "allowed_next_actions":[{"tool":"task.ledger","arguments":{"task_id":"t"},"reason":"read current version"}],
        "correlation_id":"err-test",
    });
    let response = actionable_api_error(StatusCode::CONFLICT, &error);
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let bytes = axum::body::to_bytes(response.into_body(), 16_384)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["error"], "read it again");
    assert_eq!(body["code"], "task_stale_revision");
    assert_eq!(body["field"], "expected_version");
    assert_eq!(body["correlation_id"], "err-test");
    assert_eq!(body["allowed_next_actions"][0]["tool"], "task.ledger");

    let detail = crate::serve::sidecar::error_detail(&body.to_string());
    assert!(detail.contains("read it again"));
    assert!(detail.contains("code=task_stale_revision"));
    assert!(detail.contains("field=expected_version"));
    assert!(detail.contains("task.ledger"));
}

#[test]
fn session_event_page_returns_bounded_backward_cursor() {
    let events = vec![
        crate::harness::HarnessEvent::UserInput { text: "one".into() },
        crate::harness::HarnessEvent::AssistantText {
            text: "two".into(),
            quiet: false,
        },
        crate::harness::HarnessEvent::UserInput {
            text: "three".into(),
        },
    ];
    assert_eq!(session_event_page(&events, None, None), (0, 3, false));
    assert_eq!(session_event_page(&events, Some(3), Some(2)), (1, 3, true));
    assert_eq!(
        session_event_page(&events, Some(1), Some(50)),
        (0, 1, false)
    );
    assert_eq!(
        session_event_page(&events, Some(999), Some(0)),
        (2, 3, true)
    );
}

#[test]
fn a_restart_takes_over_only_a_message_the_session_never_saved() {
    use crate::admission::{Admission, Receipt};
    let store = crate::store::Store::open_in_memory().unwrap();
    let start = || {
        let mut daemon = test_daemon();
        daemon.store = store.clone();
        daemon
    };
    let admit = |d: &Daemon, nonce: &str, words: &str, recoverable| {
        d.admit_request("session", Some(nonce), Some(words), recoverable, None)
            .unwrap()
    };
    let first = start();
    for nonce in ["saved", "lost"] {
        assert_eq!(admit(&first, nonce, "a", true), Admission::New);
        assert_eq!(admit(&first, nonce, "a", true), Admission::Replay);
        assert_eq!(admit(&first, nonce, "b", true), Admission::Conflict);
    }
    assert_eq!(admit(&first, "approval", "", false), Admission::New);
    let receipt = Receipt {
        session: "session".into(),
        nonce: "saved".into(),
    };
    store.settle_requests(&[receipt]).unwrap();

    let restarted = start();
    assert_eq!(admit(&restarted, "saved", "a", true), Admission::Replay);
    assert_eq!(admit(&restarted, "approval", "", false), Admission::Replay);
    // A refused change must not use up the real retry.
    assert_eq!(admit(&restarted, "lost", "b", true), Admission::Conflict);
    assert_eq!(admit(&restarted, "lost", "a", true), Admission::New);
    assert_eq!(admit(&restarted, "lost", "a", true), Admission::Replay);
}

#[test]
fn pending_claims_outlive_the_replay_window() {
    use crate::admission::Admission;
    let mut d = test_daemon();
    d.store = crate::store::Store::open_in_memory().unwrap();
    let admit = |nonce: &str, words: &str, pending| {
        d.admit_request("session", Some(nonce), Some(words), pending, None)
            .unwrap()
    };
    assert_eq!(admit("pending", "first", true), Admission::New);
    for n in 0..513 {
        assert_eq!(admit(&n.to_string(), "saved", false), Admission::New);
    }
    assert_eq!(admit("pending", "changed", true), Admission::Conflict);
    assert_eq!(admit("pending", "first", true), Admission::Replay);
}

// -- Coordination route handlers -----------------------------------------
// These drive the real axum handlers (with their extractors) so auth,
// validation, and store wiring are covered, not just the DB beneath them.

fn authed_daemon() -> Shared {
    let mut daemon = test_daemon();
    daemon.token = "test-token".into();
    Arc::new(daemon)
}

fn create_agent_req(id: &str) -> AgentReq {
    AgentReq {
        id: id.into(),
        display_name: "Web Research Specialist".into(),
        handle: format!("handle-{id}"),
        kind: crate::coordination::types::AgentKind::Worker,
        status: crate::coordination::types::AgentStatus::Active,
        capabilities: vec!["web_search".into()],
        profile: None,
        nickname: None,
        character: None,
    }
}

fn agents_query() -> AgentsQuery {
    AgentsQuery {
        after_name: None,
        after_id: None,
        limit: default_agent_page_limit(),
    }
}

#[tokio::test]
async fn every_route_but_the_open_ones_needs_the_token() {
    use tower::ServiceExt;
    let d = authed_daemon();
    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/agents", get(|| async { "ok" }))
        .layer(axum::middleware::from_fn_with_state(
            d.clone(),
            require_token,
        ))
        .with_state(d);
    let status = |uri: &'static str| {
        let app = app.clone();
        async move {
            app.oneshot(
                axum::http::Request::get(uri)
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status()
        }
    };
    assert_eq!(status("/health").await, StatusCode::OK);
    assert_eq!(status("/agents").await, StatusCode::UNAUTHORIZED);
    assert_eq!(
        status("/agents?token=wrong").await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(status("/agents?token=test-token").await, StatusCode::OK);
}

#[tokio::test]
async fn agents_route_requires_id_and_handle() {
    let d = authed_daemon();
    let mut req = create_agent_req("researcher");
    req.handle = "  ".into();
    let response = create_agent(State(d), Json(req)).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn agents_route_creates_then_lists() {
    let d = authed_daemon();
    let created = create_agent(State(d.clone()), Json(create_agent_req("researcher"))).await;
    assert_eq!(created.status(), StatusCode::CREATED);

    // A duplicate id is a conflict, not a silent overwrite.
    let duplicate = create_agent(State(d.clone()), Json(create_agent_req("researcher"))).await;
    assert_eq!(duplicate.status(), StatusCode::CONFLICT);

    let listed = list_agents(State(d), Query(agents_query())).await;
    assert_eq!(listed.status(), StatusCode::OK);
}

#[tokio::test]
async fn message_route_requires_a_body() {
    let d = authed_daemon();
    let response = coordination::post_message(
        State(d),
        axum::extract::Path("t1".to_string()),
        Json(coordination::CoordinationMessageReq {
            attachments: Default::default(),
            meta: Vec::new(),
            to: Vec::new(),
            body: "   ".into(),
            idempotency_key: None,
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

/// A human post must wake Lead (that is what makes the board
/// interactive); Lead's own reply must not, or it would loop.
#[test]
fn board_posts_wake_lead_except_its_own() {
    assert!(coordination::should_wake_lead("human"));
    assert!(coordination::should_wake_lead("rust-pr-reviewer"));
    assert!(!coordination::should_wake_lead(crate::lead::SESSION_ID));
}

#[test]
fn board_message_envelope_carries_sender_thread_and_reply_rule() {
    let event = crate::coordination::types::CoordinationEvent {
        event_id: "e1".into(),
        thread_id: coordination::COORDINATION_THREAD.into(),
        partition_key: format!("thread:{}", coordination::COORDINATION_THREAD),
        sequence: 7,
        event_type: "message.posted".into(),
        actor_kind: "human".into(),
        actor_id: "human".into(),
        payload_version: 1,
        payload: serde_json::json!({"body": "please investigate X"}),
        causation_id: None,
        correlation_id: None,
        idempotency_key: "k".into(),
        created_at: "2020-01-01T00:00:00Z".into(),
    };
    let envelope = coordination::board_message_envelope(&event, &[]);
    assert!(crate::envelope::is(&envelope, "coordination_board_message"));
    assert_eq!(
        crate::envelope::attr(&envelope, "thread_id").as_deref(),
        Some("system")
    );
    assert_eq!(
        crate::envelope::attr(&envelope, "from_id").as_deref(),
        Some("human")
    );
    assert_eq!(
        crate::envelope::attr(&envelope, "from_kind").as_deref(),
        Some("human")
    );
    assert_eq!(
        crate::envelope::child(&envelope, "body").as_deref(),
        Some("please investigate X")
    );
    // The reply contract is what stops a silent no-op.
    assert!(envelope.contains("message.send to the sender"));
    assert!(envelope.ends_with("</coordination_board_message>"));
}

/// The body is last so a client can read everything up to the closing tag as
/// the message; this pins that ordering so it can't silently regress.
#[test]
fn board_message_body_is_the_final_field_before_the_closing_tag() {
    let event = crate::coordination::types::CoordinationEvent {
        event_id: "e2".into(),
        thread_id: coordination::COORDINATION_THREAD.into(),
        partition_key: format!("thread:{}", coordination::COORDINATION_THREAD),
        sequence: 8,
        event_type: "message.posted".into(),
        actor_kind: "human".into(),
        actor_id: "human".into(),
        payload_version: 1,
        payload: serde_json::json!({"body": "line one\nline two"}),
        causation_id: None,
        correlation_id: None,
        idempotency_key: "k2".into(),
        created_at: "2020-01-01T00:00:00Z".into(),
    };
    let envelope = coordination::board_message_envelope(&event, &[]);
    assert_eq!(
        crate::envelope::child(&envelope, "body").as_deref(),
        Some("line one\nline two")
    );
    assert!(
        envelope
            .trim_end()
            .ends_with("</body>\n</coordination_board_message>")
    );
}

/// The wake must read as a group room: recent messages are included, and the
/// digest can't be confused with the new message or the field layout.
#[test]
fn room_wake_carries_the_ledger_but_a_ledger_update_carries_only_its_delta() {
    let mut event = crate::coordination::types::CoordinationEvent {
        event_id: "e1".into(),
        thread_id: "task:t1".into(),
        partition_key: "thread:task:t1".into(),
        sequence: 3,
        event_type: "message.posted".into(),
        actor_kind: "agent".into(),
        actor_id: "reviewer".into(),
        payload_version: 1,
        payload: serde_json::json!({"body": "looks odd"}),
        causation_id: None,
        correlation_id: None,
        idempotency_key: "k".into(),
        created_at: "2020-01-01T00:00:00Z".into(),
    };
    let task = crate::coordination::Task::filed_by_human(
        "t1".into(),
        "T".into(),
        "d".into(),
        "s".into(),
        0,
        "2020-01-01T00:00:00Z".into(),
    );
    let ledger = "ledger v4 current step: tests";
    let wake =
        coordination::board_message_envelope_with_task(&event, &[], Some(&task), Some(ledger));
    assert!(wake.contains("ledger v4"), "{wake}");
    event.event_type = "task.state_updated".into();
    let delta =
        coordination::board_message_envelope_with_task(&event, &[], Some(&task), Some(ledger));
    assert!(!delta.contains("ledger v4"), "{delta}");
}

#[tokio::test]
async fn desk_limits_follow_assigned_profiles_not_the_global_default() {
    let d = test_daemon();
    let agent = "desk-limit-source";
    let id = crate::session::inbox_session_id(agent);
    let profile = "desk-limit-default";
    let until = chrono::Utc::now().timestamp() + 600;
    d.config.lock().unwrap().active_setup = Some(profile.into());
    crate::routing::mark_limited(profile, until);

    assert_eq!(routing_routes::profile_of(&d, &id).await, profile);
    assert!(!routing_routes::is_desk_profile_limited(&d, agent).await);

    let (mut live, _rx) = dummy_live_session(PathBuf::new());
    live.profile = Some(profile.into());
    d.sessions.lock().await.insert(id.clone(), live);
    assert_eq!(
        routing_routes::desk_limited_until(&d, agent).await,
        Some(until)
    );
    d.sessions.lock().await.remove(&id).unwrap().join.abort();

    insert_test_session(
        &d,
        &id,
        &d.lead_root,
        "idle",
        "standard",
        "conversation",
        None,
    );
    d.store.set_session_profile(&id, Some(profile)).unwrap();
    assert_eq!(
        routing_routes::desk_limited_until(&d, agent).await,
        Some(until)
    );
}

pub(super) fn dummy_live_session(
    state_path: PathBuf,
) -> (LiveSession, tokio::sync::mpsc::UnboundedReceiver<LoopInput>) {
    let (input_tx, receiver) = tokio::sync::mpsc::unbounded_channel();
    let join = tokio::spawn(async {
        std::future::pending::<()>().await;
        Ok::<crate::harness::HarnessState, String>(crate::harness::HarnessState::default())
    });
    (
        live_from_handle(
            crate::session::SessionHandle {
                parking: Default::default(),
                input_tx,
                join,
                state_path,
                stream: None,
            },
            None,
        ),
        receiver,
    )
}

fn persist_running_session(session: &str, workspace: &Path) -> PathBuf {
    // The canonical test store is process-shared; serialize its first open so
    // concurrent scope tests cannot race the initial migration.
    static STORE_OPEN: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _open = STORE_OPEN.lock().unwrap();
    let state_path = crate::session::state_path_for_id(session).unwrap();
    let state = crate::harness::HarnessState {
        status: crate::harness::HarnessStatus::Running,
        workspace: workspace.display().to_string(),
        created_at: "2026-01-01T00:00:00Z".into(),
        updated_at: "2026-01-01T00:00:00Z".into(),
        ..crate::harness::HarnessState::default()
    };
    crate::session::write_session_state(&state_path, &state).unwrap();
    state_path
}

#[tokio::test]
async fn lead_emergency_stop_does_not_require_or_take_task_ownership() {
    let d = owner_daemon(crate::coordination::types::AgentStatus::Active);
    let mut task = queued_task(&uuid::Uuid::new_v4().to_string(), &[]);
    task.created_by_id = "rook".into();
    task.status = crate::coordination::TaskStatus::InProgress;
    task.reporting_session = Some(task.session_id.clone());
    d.store.create_task(&task).unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let path = persist_running_session(&task.session_id, workspace.path());
    let (live, mut rx) = dummy_live_session(path.clone());
    d.sessions.lock().await.insert(task.session_id.clone(), live);
    let outcome = session_routes::interrupt_existing_session(
        &d,
        &task.session_id,
        &path,
        Some("unsafe operation"),
        Some("lead"),
        None,
    )
    .await;
    assert_eq!(outcome["stopped"], true);
    assert!(matches!(rx.try_recv(), Ok(LoopInput::Interrupt)));
    let after = d.store.get_task(&task.id).unwrap().unwrap();
    assert_eq!(after.status, task.status);
    assert_eq!(after.notification_target(), "rook");
}

fn scoped_task_event(
    task: &crate::coordination::Task,
    scope_changed: bool,
) -> crate::coordination::types::CoordinationEvent {
    crate::coordination::types::CoordinationEvent {
        event_id: uuid::Uuid::new_v4().to_string(),
        thread_id: task.thread_id.clone(),
        partition_key: format!("thread:{}", task.thread_id),
        sequence: 1,
        event_type: "task.state_updated".into(),
        actor_kind: "agent".into(),
        actor_id: crate::lead::SESSION_ID.into(),
        payload_version: 1,
        payload: serde_json::json!({
            "body": if scope_changed { "brief is now: mobile only" } else { "current step is now: tests" },
            "task_id": task.id,
            "version": 2,
            "scope_changed": scope_changed,
        }),
        causation_id: None,
        correlation_id: Some(task.id.clone()),
        idempotency_key: uuid::Uuid::new_v4().to_string(),
        created_at: "2026-01-01T00:00:01Z".into(),
    }
}

type TestLoopInputs = tokio::sync::mpsc::UnboundedReceiver<LoopInput>;

async fn running_bound_worker(
    d: &Shared,
    workspace: &Path,
) -> (crate::coordination::Task, TestLoopInputs) {
    let unique = uuid::Uuid::new_v4().to_string().replace('-', "");
    let session = format!("scopeworker{unique}");
    let state_path = persist_running_session(&session, workspace);
    let (live, inputs) = dummy_live_session(state_path);
    d.sessions.lock().await.insert(session.clone(), live);

    let mut task = crate::coordination::Task::dispatched_to(
        format!("scope-task-{unique}"),
        session.clone(),
        "scoped work".into(),
        "original scope".into(),
        Vec::new(),
        crate::coordination::HandoffMode::Resume,
        "agent",
        crate::lead::SESSION_ID,
        "2026-01-01T00:00:00Z".into(),
    );
    task.status = crate::coordination::TaskStatus::InProgress;
    task.reporting_session = Some(session);
    d.store.create_task(&task).unwrap();
    (task, inputs)
}

async fn expect_scope_interruption(inputs: &mut TestLoopInputs) -> String {
    let first = tokio::time::timeout(Duration::from_secs(1), inputs.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(first, LoopInput::Interrupt),
        "scope edit first interrupts active work"
    );
    let second = tokio::time::timeout(Duration::from_secs(1), inputs.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            second,
            LoopInput::Notice(crate::harness::HarnessEvent::SystemDecision { .. })
        ),
        "the interrupt carries its scope-change reason"
    );
    let third = tokio::time::timeout(Duration::from_secs(1), inputs.recv())
        .await
        .unwrap()
        .unwrap();
    let LoopInput::UserMessage(wake) = third else {
        panic!("scope edit must re-wake the worker for revalidation")
    };
    wake
}

/// The enforcement chain itself: a marked scope edit interrupts active work and
/// then re-wakes the same worker with revalidation instructions; a progress-only
/// ledger event takes neither action.
#[tokio::test]
async fn scope_updates_interrupt_and_revalidate_worker_but_progress_updates_do_not() {
    let workspace = tempfile::tempdir().unwrap();
    let d = Arc::new(test_daemon());
    let (task, mut inputs) = running_bound_worker(&d, workspace.path()).await;

    coordination::wake_coordination_thread_participants(&d, &scoped_task_event(&task, true)).await;
    let wake = expect_scope_interruption(&mut inputs).await;
    assert!(wake.contains("<task_scope_updated"), "{wake}");
    assert!(
        wake.contains("revalidate the plan against the updated scope"),
        "{wake}"
    );
    assert!(wake.contains("brief is now: mobile only"), "{wake}");

    coordination::wake_coordination_thread_participants(&d, &scoped_task_event(&task, false)).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(75), inputs.recv())
            .await
            .is_err(),
        "progress-only ledger updates remain ordinary wakes and do not interrupt"
    );
}

#[tokio::test]
async fn http_patch_scope_update_interrupts_worker_when_its_wake_is_processed() {
    let workspace = tempfile::tempdir().unwrap();
    let d = Arc::new(test_daemon());
    let (task, mut inputs) = running_bound_worker(&d, workspace.path()).await;
    let response = coordination::update_task(
        State(d.clone()),
        axum::extract::Path(task.id.clone()),
        Json(coordination::CoordinationTaskPatch {
            title: None,
            description: Some("mobile only now".into()),
            plan: None,
            priority: None,
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let event = d
        .store
        .recent_events_for_thread(&task.thread_id, 1)
        .unwrap()
        .into_iter()
        .next()
        .expect("HTTP PATCH records the scope update");
    assert_eq!(event.event_type, "task.updated");

    coordination::wake_coordination_thread_participants(&d, &event).await;
    let wake = expect_scope_interruption(&mut inputs).await;
    assert!(wake.contains("mobile only now"), "{wake}");
    assert!(wake.contains("<current_task_description>"), "{wake}");
}

#[tokio::test]
async fn task_patch_marks_only_real_description_scope_changes() {
    let d = authed_daemon();
    let task = crate::coordination::Task::filed_by_human(
        "patch-scope".into(),
        "T".into(),
        "original scope".into(),
        "worker".into(),
        0,
        "2020-01-01T00:00:00Z".into(),
    );
    d.store.create_task(&task).unwrap();
    let req =
        |description: Option<&str>, title: Option<&str>| coordination::CoordinationTaskPatch {
            title: title.map(str::to_string),
            description: description.map(str::to_string),
            plan: None,
            priority: None,
        };
    let response = coordination::update_task(
        State(d.clone()),
        axum::extract::Path("patch-scope".to_string()),
        Json(req(Some("mobile only now"), None)),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let events = d
        .store
        .recent_events_for_thread("task:patch-scope", 10)
        .unwrap();
    assert_eq!(
        events.len(),
        1,
        "a real description edit posts one scope event"
    );
    assert_eq!(events[0].event_type, "task.updated");
    assert_eq!(events[0].payload["scope_changed"], true);

    for patch in [
        req(Some("mobile only now"), None),
        req(None, Some("new title")),
    ] {
        let response = coordination::update_task(
            State(d.clone()),
            axum::extract::Path("patch-scope".to_string()),
            Json(patch),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
    }
    let events = d
        .store
        .recent_events_for_thread("task:patch-scope", 10)
        .unwrap();
    assert_eq!(
        events.len(),
        1,
        "an unchanged description or a title-only edit stays wake-only"
    );
}

#[test]
fn the_task_api_exposes_ledger_acceptance_verify_mode_review_and_revision_additively() {
    let store = crate::store::Store::open_in_memory().unwrap();
    let mut task = crate::coordination::Task::filed_by_human(
        "api1".into(),
        "T".into(),
        "d".into(),
        "s".into(),
        0,
        "2020-01-01T00:00:00Z".into(),
    );
    store.create_task(&task).unwrap();
    let plain = coordination::task_with_sub_status(&store, &task);
    assert_eq!(
        (
            plain["in_review"].clone(),
            plain["revision"].clone(),
            plain["ledger"].clone()
        ),
        (false.into(), 0.into(), serde_json::Value::Null)
    );
    assert_eq!(plain["status"], "todo", "existing fields stay");
    let patch: crate::coordination::StatePatch =
        serde_json::from_value(serde_json::json!({"verify_mode": "reviewer"})).unwrap();
    store
        .patch_task_state("api1", &patch, None, "lead", "2020-01-02T00:00:00Z")
        .unwrap();
    task = store
        .update_task_in("api1", "2020-01-03T00:00:00Z", |t| {
            t.status = crate::coordination::TaskStatus::InReview
        })
        .unwrap();
    let view = coordination::task_with_sub_status(&store, &task);
    assert_eq!(view["status"], "in_review");
    assert_eq!(view["status_reason"], "in_review");
    assert_eq!(
        (view["in_review"].clone(), view["verify_mode"].clone()),
        (true.into(), "reviewer".into())
    );
    assert_eq!(view["review"]["rounds"], 0);
    assert_eq!(view["ledger"]["version"], 2);
}

#[test]
fn board_message_envelope_includes_bounded_history() {
    let prior = |seq: u64, who: &str, body: &str| crate::coordination::types::CoordinationEvent {
        event_id: format!("e{seq}"),
        thread_id: coordination::COORDINATION_THREAD.into(),
        partition_key: format!("thread:{}", coordination::COORDINATION_THREAD),
        sequence: seq,
        event_type: "message.posted".into(),
        actor_kind: "agent".into(),
        actor_id: who.into(),
        payload_version: 1,
        payload: serde_json::json!({"body": body}),
        causation_id: None,
        correlation_id: None,
        idempotency_key: format!("k{seq}"),
        created_at: "2020-01-01T00:00:00Z".into(),
    };
    let current = prior(5, "human", "what is the status?");
    let history = [
        prior(3, "lead", "started the review"),
        prior(4, "reviewer", "found two issues"),
    ];

    let envelope = coordination::board_message_envelope(&current, &history);
    // Both prior turns appear, attributed.
    assert!(envelope.contains("lead: started the review"));
    assert!(envelope.contains("reviewer: found two issues"));
    assert_eq!(
        crate::envelope::child_attrs(&envelope, "history")
            .iter()
            .find(|(k, _)| k == "messages")
            .map(|(_, v)| v.as_str()),
        Some("2")
    );
    // The new message is still the final body, and history precedes it.
    let body_at = envelope.find("<body>what is the status?").unwrap();
    let history_at = envelope.find("<history").unwrap();
    assert!(history_at < body_at);
    // A multi-line prior body is collapsed so it can't break the layout.
    let wrapped =
        coordination::board_message_envelope(&current, &[prior(1, "a", "line one\nline two")]);
    assert!(wrapped.contains("a: line one line two"));
}

/// With no history the room is honestly reported as just starting.
#[test]
fn board_message_envelope_marks_an_empty_room() {
    let event = crate::coordination::types::CoordinationEvent {
        event_id: "e1".into(),
        thread_id: coordination::COORDINATION_THREAD.into(),
        partition_key: format!("thread:{}", coordination::COORDINATION_THREAD),
        sequence: 1,
        event_type: "message.posted".into(),
        actor_kind: "human".into(),
        actor_id: "human".into(),
        payload_version: 1,
        payload: serde_json::json!({"body": "first ever message"}),
        causation_id: None,
        correlation_id: None,
        idempotency_key: "k".into(),
        created_at: "2020-01-01T00:00:00Z".into(),
    };
    let envelope = coordination::board_message_envelope(&event, &[]);
    assert_eq!(
        crate::envelope::child(&envelope, "history").as_deref(),
        Some("(start of the room)")
    );
}

#[tokio::test]
async fn message_route_publishes_to_the_live_event_feed() {
    let d = authed_daemon();
    // The websocket handler forwards everything from this broadcast channel,
    // so receiving here proves a posted event reaches live subscribers.
    let mut feed = d.coordination_events.subscribe();

    coordination::post_message(
        State(d.clone()),
        axum::extract::Path("live".to_string()),
        Json(coordination::CoordinationMessageReq {
            attachments: Default::default(),
            meta: Vec::new(),
            to: Vec::new(),
            body: "hello live".into(),
            idempotency_key: None,
        }),
    )
    .await;

    let event = tokio::time::timeout(std::time::Duration::from_secs(2), feed.recv())
        .await
        .expect("event delivered to live subscribers")
        .expect("channel open");
    assert_eq!(event.thread_id, "live");
    assert_eq!(event.payload["body"], "hello live");
}

#[tokio::test]
async fn message_route_posts_and_replays_by_cursor() {
    let d = authed_daemon();
    for body in ["first", "second"] {
        let posted = coordination::post_message(
            State(d.clone()),
            axum::extract::Path("t1".to_string()),
            Json(coordination::CoordinationMessageReq {
                attachments: Default::default(),
                meta: Vec::new(),
                to: Vec::new(),
                body: body.into(),
                idempotency_key: None,
            }),
        )
        .await;
        assert_eq!(posted.status(), StatusCode::OK);
    }

    // Full replay returns both; a cursor past the first returns only the tail.
    let all = d.store.events_for_thread("t1", 0, 10).unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].sequence, 1);
    assert_eq!(all[1].sequence, 2);
    let tail = d.store.events_for_thread("t1", 1, 10).unwrap();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].sequence, 2);
}

// -- Board wake routing and dispatch waits --------------------------------

fn board_event(
    event_type: &str,
    actor: (&str, &str),
    payload: serde_json::Value,
) -> crate::coordination::types::CoordinationEvent {
    crate::coordination::types::CoordinationEvent {
        event_id: uuid::Uuid::new_v4().to_string(),
        thread_id: "task:t1".into(),
        partition_key: "thread:task:t1".into(),
        sequence: 1,
        event_type: event_type.into(),
        actor_kind: actor.0.into(),
        actor_id: actor.1.into(),
        payload_version: 1,
        payload,
        causation_id: None,
        correlation_id: None,
        idempotency_key: uuid::Uuid::new_v4().to_string(),
        created_at: "2026-01-01T00:00:00Z".into(),
    }
}

fn member(agent_id: &str, status: &str) -> crate::coordination::TaskAgent {
    crate::coordination::TaskAgent {
        task_id: "t1".into(),
        agent_id: agent_id.into(),
        work_session_id: None,
        scope: String::new(),
        status: status.into(),
        role: "implementer".into(),
        added_at: "2026-01-01T00:00:00Z".into(),
        removed_at: None,
    }
}

fn room() -> Vec<(String, String)> {
    vec![
        ("lead".into(), "agent".into()),
        ("snippet".into(), "agent".into()),
        ("reviewer".into(), "agent".into()),
    ]
}

fn sessions(targets: &[coordination::WakeTarget]) -> Vec<&str> {
    targets.iter().map(|t| t.session.as_str()).collect()
}

/// A worker session posting to its own task room must not be handed its own
/// message back: the default worker's active seat resolves to that session.
#[test]
fn a_post_never_wakes_the_session_it_came_from() {
    let event = board_event(
        "message.posted",
        ("session", "work-1"),
        serde_json::json!({"body": "progress", "origin_session": "work-1"}),
    );
    let roster = [member("snippet", "active"), member("reviewer", "waiting")];
    let targets = coordination::wake_targets(
        &event,
        &[],
        &room(),
        &roster,
        Some("work-1"),
        &[],
        None,
        None,
        None,
    );
    assert_eq!(sessions(&targets), ["lead", "inbox-reviewer"]);
}

#[test]
fn an_agents_desk_reaches_its_own_work_session_but_the_session_never_wakes_itself() {
    let mut worker = member("snippet", "active");
    worker.work_session_id = Some("work-1".into());
    let roster = [worker];
    let from_desk = board_event(
        "message.posted",
        ("agent", "snippet"),
        serde_json::json!({"body": "the user found a crash", "origin_session": "inbox-snippet"}),
    );
    let targets = coordination::wake_targets(
        &from_desk,
        &[],
        &room(),
        &roster,
        Some("work-1"),
        &[],
        None,
        None,
        None,
    );
    assert_eq!(sessions(&targets), ["work-1"]);
    let from_work = board_event(
        "message.posted",
        ("agent", "snippet"),
        serde_json::json!({"body": "progress", "origin_session": "work-1"}),
    );
    let targets = coordination::wake_targets(
        &from_work,
        &[],
        &room(),
        &roster,
        Some("work-1"),
        &[],
        None,
        None,
        None,
    );
    assert!(!sessions(&targets).contains(&"work-1"));
}

#[test]
fn the_users_post_on_a_task_reaches_every_agent_on_it_and_an_agents_only_the_holder() {
    let seat = |id: &str, status: &str, session: &str| {
        let mut m = member(id, status);
        m.work_session_id = Some(session.into());
        m
    };
    let mut gone = seat("finn", "waiting", "finn-1");
    gone.removed_at = Some("2026-01-02T00:00:00Z".into());
    let mut people = room();
    people.extend([
        ("finn".into(), "agent".into()),
        ("juno".into(), "agent".into()),
        ("local".into(), "human".into()),
    ]);
    let wakes = |roster: &[crate::coordination::TaskAgent],
                 people: &[(String, String)],
                 actor: (&str, &str),
                 to: &[&str],
                 owner: Option<&str>| {
        let event = board_event(
            "message.posted",
            actor,
            serde_json::json!({"body": "how is it going?", "to": to}),
        );
        coordination::wake_targets(
            &event, &[], people, roster, Some("work-1"), &[], None, None, owner,
        )
        .into_iter()
        .map(|t| t.session)
        .collect::<Vec<_>>()
    };
    let user = ("human", "local");
    // Juno was added and has no session of its own yet.
    let roster = [
        seat("snippet", "active", "work-1"),
        seat("reviewer", "waiting", "review-1"),
        member("juno", "pending"),
        gone.clone(),
    ];
    assert_eq!(
        wakes(&roster, &people, user, &[], Some("rook")),
        ["work-1", "review-1", "inbox-juno"]
    );
    assert_eq!(
        wakes(&roster, &people, user, &["reviewer"], Some("rook")),
        ["review-1"],
        "an installed app can still name one"
    );
    assert_eq!(
        wakes(&roster, &people, ("agent", "reviewer"), &[], Some("rook")),
        ["work-1"]
    );
    // Nobody has the turn once it's finished; those who did the work still hear it.
    let over = [
        seat("snippet", "done", "work-1"),
        seat("reviewer", "done", "review-1"),
    ];
    assert_eq!(
        wakes(&over, &room(), user, &[], Some("rook")),
        ["work-1", "review-1"]
    );
    // With nobody on it, the task's owner hears it, so a note is never lost.
    let nobody = [("local".to_string(), "human".to_string())];
    assert_eq!(wakes(&[], &nobody, user, &[], Some("rook")), ["inbox-rook"]);
    assert_eq!(wakes(&[], &[], user, &[], Some("rook")), ["inbox-rook"]);
    assert_eq!(wakes(&[], &nobody, user, &[], None), ["lead"]);
}

#[test]
fn the_users_post_says_who_answers_and_that_the_rest_stay_quiet() {
    let task = queued_task("t1", &[]);
    let note = |to: &[&str]| {
        let event = board_event(
            "message.posted",
            ("human", "local"),
            serde_json::json!({"body": "hi", "to": to}),
        );
        coordination::board_message_envelope_with_task(&event, &[], Some(&task), None)
    };
    assert!(note(&[]).contains("end your turn without posting"));
    assert!(note(&["reviewer"]).contains("the user wrote this to you"));
}

#[test]
fn a_long_agent_exchange_stops_waking_until_a_human_posts() {
    let roster = [member("snippet", "active"), member("reviewer", "waiting")];
    let mut history: Vec<_> = (0..coordination::MAX_AGENT_CHAIN - 1)
        .map(|i| {
            let who = if i % 2 == 0 { "reviewer" } else { "snippet" };
            board_event(
                "message.posted",
                ("agent", who),
                serde_json::json!({"body": "ok"}),
            )
        })
        .collect();
    let event = board_event(
        "message.posted",
        ("agent", "reviewer"),
        serde_json::json!({"body": "ok"}),
    );
    assert!(
        coordination::wake_targets(
            &event,
            &history,
            &room(),
            &roster,
            Some("work-1"),
            &[],
            None,
            None,
            None
        )
        .is_empty()
    );

    let result_event = board_event(
        "message.posted",
        ("session", "work-1"),
        serde_json::json!({"body": "delivered", "kind": "result", "origin_session": "work-1"}),
    );
    assert!(
        !coordination::wake_targets(
            &result_event,
            &history,
            &room(),
            &roster,
            Some("work-1"),
            &[],
            None,
            None,
            None
        )
        .is_empty(),
        "result posts always wake Lead even after a long exchange"
    );

    history.push(board_event(
        "message.posted",
        ("agent", "lead"),
        serde_json::json!({"body": "next revision"}),
    ));
    assert!(
        !coordination::wake_targets(
            &event,
            &history,
            &room(),
            &roster,
            Some("work-1"),
            &[],
            None,
            None,
            None
        )
        .is_empty(),
        "a post from Lead re-arms the room just like a human post"
    );
}

/// The guard re-arms on the room's own last human post, not on a human
/// speaking anywhere else.
#[test]
fn only_this_rooms_human_post_rearms_the_chain_guard() {
    let roster = [member("snippet", "active"), member("reviewer", "waiting")];
    let history: Vec<_> = (0..coordination::MAX_AGENT_CHAIN)
        .map(|i| {
            let who = if i % 2 == 0 { "reviewer" } else { "snippet" };
            board_event(
                "message.posted",
                ("agent", who),
                serde_json::json!({"body": "ok"}),
            )
        })
        .collect();
    let event = board_event(
        "message.posted",
        ("agent", "reviewer"),
        serde_json::json!({"body": "ok"}),
    );
    let wakes = |human_at| {
        coordination::wake_targets(
            &event,
            &history,
            &room(),
            &roster,
            Some("work-1"),
            &[],
            human_at,
            None,
            None,
        )
    };
    assert!(wakes(None).is_empty());
    assert!(
        wakes(Some("2025-12-31T23:59:59Z")).is_empty(),
        "a post before the chain doesn't re-arm it"
    );
    assert!(
        !wakes(Some("2026-01-01T00:00:00Z")).is_empty(),
        "a post at the chain's start does"
    );
}

#[test]
fn a_lease_transfer_wakes_only_the_incoming_agent() {
    let event = board_event(
        "task.lease_transferred",
        ("agent", "snippet"),
        serde_json::json!({"body": "yours", "to_agent_id": "reviewer"}),
    );
    let roster = [member("snippet", "waiting"), member("reviewer", "active")];
    let targets = coordination::wake_targets(
        &event,
        &[],
        &room(),
        &roster,
        Some("work-1"),
        &[],
        None,
        None,
        None,
    );
    assert_eq!(sessions(&targets), ["work-1"]);
}

/// A blocker posted by `work-1` in the room of a task `owner` owns.
fn blocker_post(
    d: &Daemon,
    owner: &str,
    body: &str,
) -> crate::coordination::types::CoordinationEvent {
    if d.store.get_task("t1").unwrap().is_none() {
        let mut task = queued_task("t1", &[]);
        task.created_by_id = owner.into();
        task.status = crate::coordination::TaskStatus::InProgress;
        task.thread_id = "task:t1".into();
        d.store.create_task(&task).unwrap();
    }
    let mut event = board_event(
        "message.posted",
        ("agent", "snippet"),
        serde_json::json!({"body": body, "kind": "blocker", "origin_session": "work-1"}),
    );
    event.created_at = chrono::Utc::now().to_rfc3339();
    event.sequence = 0;
    d.store.append_event(&event).unwrap()
}

fn owner_daemon(status: crate::coordination::types::AgentStatus) -> Shared {
    let d = Arc::new(test_daemon());
    for id in ["snippet", "rook"] {
        d.store
            .create_agent(&crate::coordination::types::Agent {
                id: id.into(),
                display_name: id.into(),
                handle: id.into(),
                kind: crate::coordination::types::AgentKind::Worker,
                status: status.clone(),
                capabilities: vec![],
            })
            .unwrap();
    }
    d
}

/// Task notices as `(kind, target, still to deliver)`.
fn notices(d: &Daemon) -> Vec<(String, String, bool)> {
    let task = d.store.get_task("t1").unwrap().unwrap();
    task.notifications
        .into_iter()
        .map(|n| (n.kind, n.target, !n.delivered))
        .collect()
}

fn waking_rows(d: &Daemon, agent: &str) -> Vec<crate::coordination::desk_inbox::DeskEvent> {
    d.store
        .due_desk_batches(&chrono::Utc::now().to_rfc3339())
        .unwrap()
        .into_iter()
        .filter(|b| b.agent_id == agent)
        .flat_map(|b| b.events)
        .collect()
}

#[test]
fn a_room_blocker_naming_lead_reaches_it_only_where_the_user_brought_it_in() {
    let mut worker = member("snippet", "active");
    worker.work_session_id = Some("work-1".into());
    let mut reviewer = member("reviewer", "waiting");
    reviewer.work_session_id = Some("review-1".into());
    let roster = [worker, reviewer];
    let wakes = |participants: &[(String, String)], to: &[&str], owner: &str, invited: bool| {
        let event = board_event(
            "message.posted",
            ("agent", "snippet"),
            serde_json::json!({"body": "stuck", "kind": "blocker", "to": to, "origin_session": "work-1"}),
        );
        let targets = coordination::wake_targets(
            &event,
            &[],
            participants,
            &roster,
            Some("work-1"),
            &[],
            None,
            Some(owner),
            Some(owner).filter(|o| *o != "lead" && !invited),
        );
        targets.into_iter().map(|t| t.session).collect::<Vec<_>>()
    };
    let system = [("daemon".to_string(), "system".to_string())];
    for participants in [&room()[..], &system, &[]] {
        assert!(wakes(participants, &[], "snippet", false).is_empty());
        assert!(wakes(participants, &["lead"], "snippet", false).is_empty());
        assert_eq!(wakes(participants, &["lead"], "snippet", true), ["lead"]);
        assert!(
            wakes(participants, &["lead"], "lead", true).is_empty(),
            "its task notice reaches it"
        );
    }
    assert_eq!(
        wakes(&room(), &["reviewer"], "snippet", false),
        ["review-1"]
    );
}

#[tokio::test]
async fn a_blocker_wakes_the_owning_desk_once_even_when_it_is_the_workers_own() {
    use crate::coordination::types::AgentStatus;
    for owner in ["snippet", "rook"] {
        let d = owner_daemon(AgentStatus::Active);
        let post = blocker_post(&d, owner, "need the device");
        d.store
            .queue_room_wake(&post.event_id, &post.thread_id, &post.created_at)
            .unwrap();
        coordination::drain_room_wakes(&d).await;
        for _ in 0..2 {
            coordination::tell_owner_of_blocker(&d, &post)
                .await
                .unwrap();
            lead::deliver_lead_reports(&d).await;
        }
        assert_eq!(notices(&d), [("blocker".into(), owner.into(), false)]);
        let rows = waking_rows(&d, owner);
        assert_eq!(rows.len(), 1);
        assert!(
            rows[0].summary.contains("need the device"),
            "{}",
            rows[0].summary
        );
        assert_eq!(rows[0].payload["blocker"], serde_json::json!(post.event_id));
    }
}

#[tokio::test]
async fn a_desk_is_not_told_its_own_blocker() {
    let d = owner_daemon(crate::coordination::types::AgentStatus::Active);
    let mut post = blocker_post(&d, "snippet", "waiting on the user");
    post.payload["origin_session"] = "inbox-snippet".into();
    coordination::tell_owner_of_blocker(&d, &post)
        .await
        .unwrap();
    assert!(notices(&d).is_empty());
}

fn report_blocked(d: &Daemon, session: &str, words: &str) {
    let now = chrono::Utc::now().to_rfc3339();
    d.store
        .update_task_in("t1", &now, |t| t.reporting_session = Some(session.into()))
        .unwrap();
    d.store
        .block_reported_task("t1", &now, Some(session), words.into())
        .unwrap();
}

/// A post in t1's room, `minutes` from now.
fn room_post(d: &Daemon, actor: (&str, &str), payload: serde_json::Value, minutes: i64) {
    let mut event = board_event("message.posted", actor, payload);
    event.event_id = uuid::Uuid::new_v4().to_string();
    event.idempotency_key = event.event_id.clone();
    event.thread_id = "task:t1".into();
    event.partition_key = "thread:task:t1".into();
    event.sequence = 0;
    event.created_at = (chrono::Utc::now() + chrono::Duration::minutes(minutes)).to_rfc3339();
    d.store.append_event(&event).unwrap();
}

async fn route(d: &Shared, post: &crate::coordination::types::CoordinationEvent) {
    coordination::tell_owner_of_blocker(d, post).await.unwrap();
    lead::deliver_lead_reports(d).await;
}

fn show_rows(d: &Daemon, owner: &str, at: chrono::DateTime<chrono::Utc>) {
    let ids: Vec<String> = d
        .store
        .list_open_desk_events(owner, 50)
        .unwrap()
        .into_iter()
        .map(|e| e.id)
        .collect();
    d.store
        .mark_desk_events_presented(&ids, &at.to_rfc3339())
        .unwrap();
}

/// Relays made `minutes` from now by a daemon that has been up for a day.
async fn relays(d: &Daemon, minutes: i64) -> Vec<String> {
    let now = chrono::Utc::now();
    let at = now + chrono::Duration::minutes(minutes);
    coordination::relay_stuck_blockers(d, now - chrono::Duration::days(1), at).await
}

#[tokio::test]
async fn a_post_and_its_report_share_one_row_and_timer_in_either_order() {
    use crate::coordination::types::AgentStatus;
    for report_first in [false, true] {
        for delivered_between in [false, true] {
            let d = owner_daemon(AgentStatus::Active);
            let post = blocker_post(&d, "rook", "no signing key");
            if report_first {
                report_blocked(&d, "work-1", "no signing key");
            } else {
                coordination::tell_owner_of_blocker(&d, &post)
                    .await
                    .unwrap();
            }
            if delivered_between {
                lead::deliver_lead_reports(&d).await;
            }
            if report_first {
                coordination::tell_owner_of_blocker(&d, &post)
                    .await
                    .unwrap();
            } else {
                report_blocked(&d, "work-1", "no signing key");
            }
            route(&d, &post).await;
            let case = format!("report first {report_first}, between {delivered_between}");
            assert_eq!(waking_rows(&d, "rook").len(), 1, "{case}");
            show_rows(&d, "rook", chrono::Utc::now());
            assert_eq!(relays(&d, 25).await.len(), 1, "{case}");
            assert!(relays(&d, 60).await.is_empty(), "{case}");
        }
    }
}

#[tokio::test]
async fn blockers_with_the_same_words_stay_apart() {
    let d = owner_daemon(crate::coordination::types::AgentStatus::Active);
    let first = blocker_post(&d, "rook", "no access");
    let again = blocker_post(&d, "rook", "no access");
    route(&d, &first).await;
    route(&d, &again).await;
    assert_eq!(
        waking_rows(&d, "rook").len(),
        2,
        "two posts are two blockers"
    );
    report_blocked(&d, "work-2", "no access");
    lead::deliver_lead_reports(&d).await;
    assert_eq!(waking_rows(&d, "rook").len(), 3, "another session's report");

    let d = owner_daemon(crate::coordination::types::AgentStatus::Active);
    let mut old = blocker_post(&d, "rook", "no access");
    old.created_at = (chrono::Utc::now() - chrono::Duration::minutes(5)).to_rfc3339();
    route(&d, &old).await;
    report_blocked(&d, "work-1", "no access");
    lead::deliver_lead_reports(&d).await;
    assert_eq!(waking_rows(&d, "rook").len(), 2, "said again later");
}

#[tokio::test]
async fn an_absent_owner_has_its_blocker_relayed_and_still_gets_it_back() {
    use crate::coordination::types::AgentStatus;
    for (status, owner) in [
        (AgentStatus::Paused, "rook"),
        (AgentStatus::Disabled, "rook"),
        (AgentStatus::Active, "gone"),
    ] {
        let d = owner_daemon(status);
        let post = blocker_post(&d, owner, "stuck");
        route(&d, &post).await;
        direct::present_desk_batches(&d, &chrono::Utc::now().to_rfc3339()).await;
        assert_eq!(relays(&d, 0).await, [post.event_id.clone()]);
        assert!(relays(&d, 60).await.is_empty());
        let rows = d.store.list_open_desk_events(owner, 9).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].presented_at, None, "still due when it is back");
    }
    let d = owner_daemon(AgentStatus::Draining);
    let post = blocker_post(&d, "rook", "stuck");
    route(&d, &post).await;
    assert!(
        relays(&d, 10).await.is_empty(),
        "a draining desk still works"
    );
}

#[tokio::test]
async fn only_a_long_usage_limit_is_relayed() {
    for (minutes, relayed) in [(10, 0), (90, 1)] {
        let d = owner_daemon(crate::coordination::types::AgentStatus::Active);
        let profile = format!("blocker-owner-limited-{minutes}");
        crate::routing::mark_limited(&profile, chrono::Utc::now().timestamp() + minutes * 60);
        let desk = crate::session::inbox_session_id("rook");
        insert_test_session(
            &d,
            &desk,
            &d.lead_root,
            "idle",
            "standard",
            "conversation",
            None,
        );
        d.store.set_session_profile(&desk, Some(&profile)).unwrap();
        let post = blocker_post(&d, "rook", "stuck");
        route(&d, &post).await;
        assert_eq!(relays(&d, 0).await.len(), relayed, "{minutes}");
    }
}

#[tokio::test]
async fn the_wait_counts_from_when_the_owner_is_shown_it() {
    let d = owner_daemon(crate::coordination::types::AgentStatus::Active);
    let post = blocker_post(&d, "rook", "which region?");
    route(&d, &post).await;
    let now = chrono::Utc::now();
    let later = |minutes| now + chrono::Duration::minutes(minutes);
    assert!(relays(&d, 45).await.is_empty(), "not shown yet");
    assert!(
        coordination::relay_stuck_blockers(&d, later(600), later(601))
            .await
            .is_empty(),
        "nobody was shown anything while the daemon was down"
    );
    show_rows(&d, "rook", later(50));
    assert!(relays(&d, 65).await.is_empty());
    assert!(
        coordination::relay_stuck_blockers(&d, later(600), later(601))
            .await
            .is_empty(),
        "shown just before the downtime"
    );
    let row = d.store.list_open_desk_events("rook", 9).unwrap().remove(0);
    d.store
        .defer_desk_event(
            "rook",
            &row.id,
            &later(120).to_rfc3339(),
            &later(66).to_rfc3339(),
        )
        .unwrap();
    assert!(relays(&d, 119).await.is_empty(), "deferring is acting");
    show_rows(&d, "rook", later(121));
    assert!(relays(&d, 139).await.is_empty());
    assert_eq!(relays(&d, 142).await, [post.event_id]);
}

#[tokio::test]
async fn age_alone_cannot_escalate_an_unseen_blocker() {
    let d = owner_daemon(crate::coordination::types::AgentStatus::Active);
    let post = blocker_post(&d, "rook", "stuck");
    route(&d, &post).await;
    assert!(relays(&d, 1440).await.is_empty());
}

#[tokio::test]
async fn an_owner_that_acted_is_never_relayed() {
    use crate::coordination::TaskStatus;
    let desk = serde_json::json!({"body": "use eu-west", "origin_session": "inbox-snippet"});
    let own = serde_json::json!({"body": "still stuck", "origin_session": "work-1"});
    for (case, relayed) in [
        ("desk posts", 0),
        ("user posts", 0),
        ("worker posts", 1),
        ("worker reacts as desk", 1),
        ("acked", 0),
        ("done", 0),
        ("in review", 0),
        ("retried", 0),
    ] {
        let d = owner_daemon(crate::coordination::types::AgentStatus::Active);
        let post = blocker_post(&d, "snippet", "which region?");
        route(&d, &post).await;
        show_rows(&d, "snippet", chrono::Utc::now());
        let now = chrono::Utc::now().to_rfc3339();
        match case {
            "desk posts" => room_post(&d, ("agent", "snippet"), desk.clone(), 5),
            "user posts" => room_post(&d, ("human", "human"), serde_json::json!({"body": "eu"}), 5),
            "worker posts" => room_post(&d, ("agent", "snippet"), own.clone(), 5),
            "worker reacts as desk" => {
                let mut eyes = desk.clone();
                eyes["reaction"] = "eyes".into();
                room_post(&d, ("agent", "snippet"), eyes, 5)
            }
            "acked" => {
                let row = d
                    .store
                    .list_open_desk_events("snippet", 9)
                    .unwrap()
                    .remove(0);
                d.store.ack_desk_events("snippet", &[row.id], &now).unwrap();
            }
            "done" | "in review" => {
                let to = if case == "done" {
                    TaskStatus::Done
                } else {
                    TaskStatus::InReview
                };
                let raw = d.store.with_connection(|c| {
                    c.execute(
                        "UPDATE tasks SET status = ?1 WHERE id = 't1'",
                        [to.to_string()],
                    )
                });
                assert_eq!(raw.unwrap(), 1);
            }
            _ => {
                report_blocked(&d, "work-1", "which region?");
                d.store.retry_task("t1", &now).unwrap();
            }
        }
        assert_eq!(relays(&d, 25).await.len(), relayed, "{case}");
    }
}

#[tokio::test]
async fn a_blocker_settled_after_the_sweep_read_it_is_not_relayed() {
    let d = owner_daemon(crate::coordination::types::AgentStatus::Active);
    let post = blocker_post(&d, "rook", "stuck");
    route(&d, &post).await;
    show_rows(&d, "rook", chrono::Utc::now());
    let now = chrono::Utc::now().to_rfc3339();
    let open = d.store.open_blockers(&now).unwrap().remove(0);
    let later = (chrono::Utc::now() + chrono::Duration::hours(2)).to_rfc3339();
    d.store
        .defer_desk_event("rook", &open.row, &later, &now)
        .unwrap();
    assert!(!d.store.relay_blocker(&open, "is late", &now).unwrap());
    d.store
        .ack_desk_events("rook", &[open.row.clone()], &now)
        .unwrap();
    assert!(!d.store.relay_blocker(&open, "is late", &now).unwrap());
}

#[tokio::test]
async fn a_desk_returning_before_relay_commit_keeps_its_blocker_local() {
    use crate::coordination::types::AgentStatus;
    let d = owner_daemon(AgentStatus::Paused);
    let post = blocker_post(&d, "rook", "stuck");
    route(&d, &post).await;
    let now = chrono::Utc::now().to_rfc3339();
    let open = d.store.open_blockers(&now).unwrap().remove(0);
    d.store.set_agent_status("rook", &AgentStatus::Active).unwrap();
    assert!(!d.store.relay_blocker(&open, "is paused", &now).unwrap());
    assert_eq!(waking_rows(&d, "rook").len(), 1);
}

#[tokio::test]
async fn a_replayed_notice_adds_no_row_and_reopens_nothing() {
    let d = owner_daemon(crate::coordination::types::AgentStatus::Active);
    let post = blocker_post(&d, "rook", "stuck");
    coordination::tell_owner_of_blocker(&d, &post)
        .await
        .unwrap();
    let stale = d.store.get_task("t1").unwrap().unwrap();
    lead::deliver_lead_reports(&d).await;
    show_rows(&d, "rook", chrono::Utc::now());
    let now = chrono::Utc::now().to_rfc3339();
    let row = d.store.list_open_desk_events("rook", 9).unwrap().remove(0);
    d.store.ack_desk_events("rook", &[row.id], &now).unwrap();

    // A pass that read the task before the first one committed.
    let event = crate::coordination::desk_inbox::NewDeskEvent {
        agent_id: "rook".into(),
        kind: "task_report".into(),
        summary: "stuck".into(),
        wake: true,
        ..Default::default()
    };
    assert!(
        !d.store
            .deliver_desk_notice("t1", &stale.notifications[0], &event, &now)
            .unwrap()
    );
    route(&d, &post).await;
    assert!(d.store.list_open_desk_events("rook", 9).unwrap().is_empty());
    assert!(relays(&d, 120).await.is_empty());
}

#[tokio::test]
async fn a_relay_is_minimal_and_survives_a_lead_loop_that_never_saved_it() {
    let d = owner_daemon(crate::coordination::types::AgentStatus::Paused);
    let post = blocker_post(&d, "rook", "stuck on <signing>");
    route(&d, &post).await;
    assert_eq!(relays(&d, 0).await.len(), 1);
    let taken = |rx: &mut tokio::sync::mpsc::UnboundedReceiver<LoopInput>| {
        let mut texts = Vec::new();
        while let Ok(input) = rx.try_recv() {
            if let LoopInput::UserMessage(text) = input.unwrap_source().0 {
                texts.push(text);
            }
        }
        texts
    };
    let mut first = direct::tests::fake_session(&d, crate::lead::SESSION_ID).await;
    lead::deliver_lead_reports(&d).await;
    lead::deliver_lead_reports(&d).await;
    let sent = taken(&mut first);
    assert_eq!(sent.len(), 1, "in flight, so not sent twice");
    let text = &sent[0];
    assert!(text.starts_with("<blocker_relay "), "{text}");
    assert!(text.contains("rook is paused") && text.contains("&lt;signing&gt;"));
    assert!(
        !text.contains("<artifacts") && !text.contains("tasks.update"),
        "{text}"
    );

    let mut second = direct::tests::fake_session(&d, crate::lead::SESSION_ID).await;
    lead::deliver_lead_reports(&d).await;
    assert_eq!(
        taken(&mut second),
        sent,
        "lost with its loop, sent to the next"
    );
    let undelivered = |d: &Daemon| notices(d).iter().filter(|n| n.2).count();
    assert_eq!(undelivered(&d), 1);
    let saved = |session: &str| {
        d.store
            .with_connection(|c| {
                crate::coordination::blockers::receipt_tx(c, session, text, "2026-01-01T00:00:00Z")
            })
            .unwrap()
    };
    saved("work-1");
    assert_eq!(undelivered(&d), 1, "only Lead's own session settles it");
    saved(crate::lead::SESSION_ID);
    assert_eq!(undelivered(&d), 0);
    let mut third = direct::tests::fake_session(&d, crate::lead::SESSION_ID).await;
    lead::deliver_lead_reports(&d).await;
    assert!(taken(&mut third).is_empty());
}

#[tokio::test]
async fn a_report_alone_has_the_same_fallback_as_a_post() {
    let d = owner_daemon(crate::coordination::types::AgentStatus::Active);
    blocker_post(&d, "rook", "unrouted");
    report_blocked(&d, "work-1", "no device");
    lead::deliver_lead_reports(&d).await;
    assert_eq!(waking_rows(&d, "rook").len(), 1);
    show_rows(&d, "rook", chrono::Utc::now());
    assert!(relays(&d, 15).await.is_empty());
    assert_eq!(relays(&d, 25).await.len(), 1);
}

#[tokio::test]
async fn naming_lead_reaches_the_owner_until_the_user_brings_lead_in() {
    let mut worker = member("snippet", "active");
    worker.work_session_id = Some("work-1".into());
    let ask = board_event(
        "message.posted",
        ("agent", "snippet"),
        serde_json::json!({"body": "which?", "kind": "question", "to": ["lead"], "origin_session": "work-1"}),
    );
    let targets = |out| {
        coordination::wake_targets(
            &ask,
            &[],
            &room(),
            &[worker.clone()],
            Some("work-1"),
            &[],
            None,
            None,
            out,
        )
    };
    assert_eq!(sessions(&targets(Some("rook"))), ["inbox-rook"]);
    assert_eq!(sessions(&targets(None)), ["lead"]);

    let d = owner_daemon(crate::coordination::types::AgentStatus::Active);
    let post = blocker_post(&d, "rook", "stuck");
    let invited = |d: &Daemon| {
        let task = d.store.get_task("t1").unwrap().unwrap();
        d.store.lead_invited(&task).unwrap()
    };
    room_post(
        &d,
        ("agent", "snippet"),
        serde_json::json!({"body": "x", "to": ["lead"]}),
        0,
    );
    assert!(!invited(&d), "an agent can't bring Lead in");
    route(&d, &post).await;
    show_rows(&d, "rook", chrono::Utc::now());
    assert_eq!(relays(&d, 61).await.len(), 1);
    room_post(
        &d,
        ("agent", "lead"),
        serde_json::json!({"body": "passing on"}),
        90,
    );
    assert!(!invited(&d), "a relay is not an invitation");
    room_post(
        &d,
        ("human", "human"),
        serde_json::json!({"body": "help", "to": ["lead"]}),
        95,
    );
    assert!(invited(&d));
}

#[tokio::test]
async fn a_stuck_blocker_is_relayed_unless_its_own_post_went_to_lead() {
    use crate::coordination::types::AgentStatus;
    for invited in [false, true] {
        for named in [false, true] {
            for (status, shown, minutes) in [
                (AgentStatus::Paused, false, 0),
                (AgentStatus::Active, true, 25),
            ] {
                let d = owner_daemon(status.clone());
                let mut lead_rx = direct::tests::fake_session(&d, crate::lead::SESSION_ID).await;
                let setup = blocker_post(&d, "rook", "setup");
                if invited {
                    room_post(
                        &d,
                        ("human", "human"),
                        serde_json::json!({"body": "help", "to": ["lead"]}),
                        -1,
                    );
                }
                let mut post = setup.clone();
                post.event_id = uuid::Uuid::new_v4().to_string();
                post.idempotency_key = post.event_id.clone();
                post.sequence = 0;
                post.payload["body"] = "stuck".into();
                if named {
                    post.payload["to"] = serde_json::json!(["lead"]);
                }
                let post = d.store.append_event(&post).unwrap();
                route(&d, &post).await;
                coordination::wake_coordination_thread_participants(&d, &post).await;
                let case = format!("invited {invited}, named {named}, owner {status:?}");
                let direct = invited && named;
                if direct {
                    tokio::time::timeout(std::time::Duration::from_secs(5), lead_rx.recv())
                        .await
                        .expect(&case);
                } else {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    assert!(lead_rx.try_recv().is_err(), "{case}");
                }
                if shown {
                    assert!(relays(&d, 0).await.is_empty(), "owner still has it: {case}");
                    show_rows(&d, "rook", chrono::Utc::now());
                }
                let expected: &[String] = if direct { &[] } else { &[post.event_id.clone()] };
                assert_eq!(relays(&d, minutes).await, expected, "{case}");
                assert!(relays(&d, 60).await.is_empty(), "once only: {case}");
                let rows = d.store.list_open_desk_events("rook", 9).unwrap();
                assert_eq!(rows.len(), 1, "{case}");
                assert_eq!(rows[0].payload["blocker"], serde_json::json!(post.event_id), "{case}");
            }
        }
    }
}

/// A blocker in t1's room carrying `count` readable notes.
fn blocker_with_items(d: &Daemon, body: &str, count: usize) -> crate::coordination::types::CoordinationEvent {
    let mut post = blocker_post(d, "rook", "setup");
    let notes: Vec<_> = (0..count)
        .map(|n| crate::items::Input {
            id: format!("{:a<30}{n}", "note"),
            md: Some(format!("log {n}")),
            title: Some(format!("Build log {n}")),
            ..Default::default()
        })
        .collect();
    let (_, meta) = crate::items::prepare(&d.store, &[], body, &notes).unwrap();
    post.event_id = uuid::Uuid::new_v4().to_string();
    post.idempotency_key = post.event_id.clone();
    post.sequence = 0;
    post.payload["body"] = body.into();
    post.payload["meta"] = meta;
    d.store.append_event(&post).unwrap()
}

#[tokio::test]
async fn blocker_notices_and_relays_list_the_items_a_post_carries() {
    use crate::coordination::types::AgentStatus;
    for report_first in [false, true] {
        for words in ["no signing key".to_string(), "long ".repeat(400).trim().to_string()] {
            let d = owner_daemon(AgentStatus::Active);
            let mut lead_rx = direct::tests::fake_session(&d, crate::lead::SESSION_ID).await;
            let post = blocker_with_items(&d, &words, 8);
            if report_first {
                report_blocked(&d, "work-1", &words);
                route(&d, &post).await;
            } else {
                route(&d, &post).await;
                report_blocked(&d, "work-1", &words);
                lead::deliver_lead_reports(&d).await;
            }
            let case = format!("report first {report_first}, {} chars", words.len());
            let rows = waking_rows(&d, "rook");
            assert_eq!(rows.len(), 1, "items do not split a post from its report: {case}");
            let row = &rows[0].summary;
            assert!(row.contains(&format!("[msg:{}]", post.event_id)), "{case}: {row}");
            assert!(row.contains("7; read.item opens one)"), "{case}: {row}");
            assert!(row.contains(&words[..14]) && row.contains("</task_report>"), "{case}: {row}");

            show_rows(&d, "rook", chrono::Utc::now());
            assert_eq!(relays(&d, 25).await.len(), 1, "{case}");
            lead::deliver_lead_reports(&d).await;
            let relay = match lead_rx.try_recv().expect(&case) {
                LoopInput::UserMessage(text) => text,
                LoopInput::Queue(item) => item.text,
                _ => panic!("{case}"),
            };
            assert!(relay.contains(&format!("read.item event_id={} ", post.event_id)), "{relay}");
            assert!(relay.contains("Build log 0") && relay.contains("Build log 7"), "{relay}");

            let id = post.payload["meta"][0]["id"].as_str().unwrap();
            let opens = |agent| crate::items::read(&d.store, ("agent", agent), &post.event_id, id);
            assert!(opens("rook").is_some(), "the owning desk can open what it is told of");
            assert!(opens("lead").is_some());
            assert!(opens("outsider").is_none(), "nobody else gains access");
        }
    }
    let d = owner_daemon(AgentStatus::Active);
    let post = blocker_post(&d, "rook", "stuck");
    route(&d, &post).await;
    assert!(!waking_rows(&d, "rook")[0].summary.contains("read.item"));
}

#[tokio::test]
async fn a_named_blocker_lead_could_not_be_sent_is_still_relayed() {
    let d = owner_daemon(crate::coordination::types::AgentStatus::Paused);
    let post = blocker_post(&d, "rook", "stuck");
    route(&d, &post).await;
    let told = |told| {
        d.store
            .set_blocker_lead_told("t1", &post.event_id, told, &post.created_at)
            .unwrap()
    };
    told(true);
    assert!(relays(&d, 0).await.is_empty());
    told(false);
    assert_eq!(relays(&d, 0).await, [post.event_id.clone()]);
}

#[tokio::test]
async fn lead_still_hears_blockers_on_tasks_it_or_the_user_filed() {
    for (kind, id) in [("agent", "lead"), ("human", "local")] {
        let d = owner_daemon(crate::coordination::types::AgentStatus::Active);
        let mut task = queued_task("t1", &[]);
        (task.created_by_kind, task.created_by_id) = (kind.into(), id.into());
        task.thread_id = "task:t1".into();
        d.store.create_task(&task).unwrap();
        let post = blocker_post(&d, id, "stuck");
        coordination::tell_owner_of_blocker(&d, &post)
            .await
            .unwrap();
        assert_eq!(notices(&d), [("blocker".into(), "lead".into(), true)]);
    }
}

/// Reports and worker messages reach Lead as task notifications,
/// so the room post must not wake it a second time.
#[test]
fn notified_events_do_not_wake_lead_twice() {
    let event = board_event(
        "task.reported",
        ("agent", "snippet"),
        serde_json::json!({"body": "done"}),
    );
    let roster = [member("snippet", "active"), member("reviewer", "waiting")];
    let targets = coordination::wake_targets(
        &event,
        &[],
        &room(),
        &roster,
        Some("work-1"),
        &[],
        None,
        None,
        None,
    );
    assert_eq!(sessions(&targets), ["inbox-reviewer"]);
}

#[test]
fn removed_members_and_quiet_events_wake_no_one() {
    let event = board_event(
        "message.posted",
        ("agent", "snippet"),
        serde_json::json!({"body": "hi"}),
    );
    let mut gone = member("reviewer", "waiting");
    gone.removed_at = Some("2026-01-02T00:00:00Z".into());
    let roster = [member("snippet", "active"), gone];
    let targets = coordination::wake_targets(
        &event,
        &[],
        &room(),
        &roster,
        Some("work-1"),
        &[],
        None,
        None,
        None,
    );
    assert_eq!(sessions(&targets), ["lead"]);

    let assigned = board_event(
        "task.agent_assigned",
        ("agent", "lead"),
        serde_json::json!({}),
    );
    assert!(
        coordination::wake_targets(
            &assigned,
            &[],
            &room(),
            &roster,
            Some("work-1"),
            &[],
            None,
            None,
            None
        )
        .is_empty()
    );
}

fn queued_task(id: &str, paths: &[&str]) -> crate::coordination::Task {
    crate::coordination::Task::dispatched_to(
        id.into(),
        format!("work-{id}"),
        id.into(),
        "do it".into(),
        paths.iter().map(PathBuf::from).collect(),
        crate::coordination::HandoffMode::Resume,
        "agent",
        "lead",
        "2026-01-01T00:00:00Z".into(),
    )
}

/// Waiting on another task's paths keeps the task queued, reports it once,
/// and writes no `blocks` edge that could outlive the conflict.
#[tokio::test]
async fn a_path_conflict_waits_in_the_queue_without_a_dependency() {
    let d = test_daemon();
    let mut owner = queued_task("owner", &["/w/src"]);
    owner.status = crate::coordination::TaskStatus::InProgress;
    d.store.create_task(&owner).unwrap();
    d.store
        .create_task(&queued_task("waiter", &["/w/src"]))
        .unwrap();

    for _ in 0..3 {
        let task = lead::dispatch_mission_task(&d, "waiter").await.unwrap();
        assert_eq!(task.status, crate::coordination::TaskStatus::Todo);
    }
    let waiter = d.store.get_task("waiter").unwrap().unwrap();
    assert!(
        waiter.notifications.is_empty(),
        "path-queued task stays Todo without waking Lead"
    );
    assert!(d.store.blockers_of("waiter").unwrap().is_empty());
}

/// A failed dependency parks its dependent once. It used to re-queue it every
/// tick, where dispatch blocked it again and messaged Lead.
#[tokio::test]
async fn a_failed_dependency_parks_its_dependent_once() {
    let d = test_daemon();
    d.store
        .create_task(&queued_task("first", &["/w/a"]))
        .unwrap();
    d.store
        .create_task(&queued_task("second", &["/w/b"]))
        .unwrap();
    d.store
        .link_tasks(&crate::coordination::TaskLink {
            from_task_id: "first".into(),
            to_task_id: "second".into(),
            kind: crate::coordination::TaskLinkKind::Blocks,
            created_at: "2026-01-01T00:00:00Z".into(),
        })
        .unwrap();
    d.store
        .complete_task(
            "first",
            crate::coordination::TaskStatus::Failed,
            crate::coordination::TaskResult::default(),
            "2026-01-01T00:00:01Z",
        )
        .unwrap();

    let parked = lead::dispatch_mission_task(&d, "second").await.unwrap();
    assert_eq!(parked.status, crate::coordination::TaskStatus::Blocked);
    assert!(parked.notifications[0].message.contains("first is failed"));
    assert!(
        d.store
            .unblock_ready_tasks("2026-01-01T00:00:02Z")
            .unwrap()
            .is_empty()
    );
}

/// A cancelled dependency no longer parks its dependent; the dependent is
/// told the blocker was cancelled instead of waiting forever.
#[tokio::test]
async fn a_cancelled_dependency_releases_its_dependent() {
    let d = test_daemon();
    d.store
        .create_task(&queued_task("first", &["/w/a"]))
        .unwrap();
    d.store
        .create_task(&queued_task("second", &["/w/b"]))
        .unwrap();
    d.store
        .link_tasks(&crate::coordination::TaskLink {
            from_task_id: "first".into(),
            to_task_id: "second".into(),
            kind: crate::coordination::TaskLinkKind::Blocks,
            created_at: "2026-01-01T00:00:00Z".into(),
        })
        .unwrap();
    d.store
        .move_task(
            "first",
            crate::coordination::TaskStatus::Cancelled,
            "user dropped it",
            "2026-01-01T00:00:01Z",
        )
        .unwrap();

    // Past the dependency check, it fails only on the unknown test session.
    let _ = lead::dispatch_mission_task(&d, "second").await;
    let second = d.store.get_task("second").unwrap().unwrap();
    assert!(
        second
            .notifications
            .iter()
            .all(|n| !n.message.contains("dependency"))
    );
    let line = lead::input_line(&d.store.get_task("first").unwrap().unwrap());
    assert!(line.contains("blocker first cancelled"), "{line}");
    assert!(line.contains("user dropped it"));
}

/// The HTTP task shape carries the board's derived fields additively.
#[test]
fn the_task_api_adds_the_derived_board_fields() {
    let d = test_daemon();
    d.store
        .create_task(&queued_task("first", &["/w/a"]))
        .unwrap();
    let mut second = queued_task("second", &["/w/b"]);
    second.status = crate::coordination::TaskStatus::Blocked;
    d.store.create_task(&second).unwrap();
    d.store
        .link_tasks(&crate::coordination::TaskLink {
            from_task_id: "first".into(),
            to_task_id: "second".into(),
            kind: crate::coordination::TaskLinkKind::Blocks,
            created_at: "2026-01-01T00:00:00Z".into(),
        })
        .unwrap();
    let view =
        coordination::task_with_sub_status(&d.store, &d.store.get_task("second").unwrap().unwrap());
    assert_eq!(view["status_reason"], "awaiting_dependency(first)");
    assert_eq!(view["waiting_on"], serde_json::json!(["first"]));
    assert_eq!(view["status"], "blocked");
    assert!(view.get("current_step").is_some());
}

/// An agent taking the lease on a session it does not own carries its
/// identity in the handoff; the session's own agent needs none.
#[test]
fn identity_overlay_is_only_for_a_foreign_agent() {
    let d = test_daemon();
    let home = crate::coordination::AgentHome::new(
        crate::coordination::agents_root(&d.lead_root),
        "reviewer",
    )
    .unwrap();
    home.write_identity("# Reviewer\n\nChecks every change twice.")
        .unwrap();

    let overlay = coordination::identity_overlay(&d, "reviewer", "unowned-session");
    assert!(crate::envelope::is(&overlay, "agent_identity"));
    assert!(overlay.contains("Checks every change twice."));
    assert!(coordination::identity_overlay(&d, "snippet", "unowned-session").is_empty());
}

/// A task a desk started itself is already claimed on its roster, so the
/// offer loop (`await_claim`) can never send it a `[task_offer]` — not even
/// in the window between filing and dispatch.
#[tokio::test]
async fn a_self_started_task_is_never_offered_back() {
    use crate::tools::Tool as _;
    let mut d = test_daemon();
    let dir = tempfile::tempdir().unwrap();
    d.store = crate::store::Store::open(dir.path().join("snippet.db")).unwrap();
    d.store
        .create_agent(&crate::coordination::types::Agent {
            id: "desk-agent".into(),
            display_name: "Desk".into(),
            handle: "desk-agent".into(),
            kind: crate::coordination::types::AgentKind::Worker,
            status: crate::coordination::types::AgentStatus::Active,
            capabilities: vec![],
        })
        .unwrap();
    let folder = tempfile::tempdir().unwrap();
    let session = crate::session::create_blank_session(
        folder.path(),
        "Warm",
        true,
        crate::session::WorkspaceMode::Folder,
    )
    .unwrap();
    // The tool files under its own lead root, so the daemon's
    // dispatch stops at the unknown session AFTER await_claim has run —
    // exactly where an offer would have been sent.
    let tool_root = tempfile::tempdir().unwrap();
    let ctx = crate::tools::ToolContext::new(dir.path())
        .unwrap()
        .with_durable_session_id(crate::session::inbox_session_id("desk-agent"))
        .with_store_path(dir.path().join("snippet.db"))
        .with_agent_id("desk-agent")
        .with_lead_root(tool_root.path());
    let res = crate::mission_tools::StartTask
        .execute(
            &ctx,
            serde_json::json!({
                "title": "desk task",
                "description": "brief",
                "session": session.id,
            }),
        )
        .await
        .unwrap();
    let task_id = res.value["data"]["task_id"].as_str().unwrap().to_string();

    let _ = lead::dispatch_mission_task(&d, &task_id).await;

    let thread = crate::coordination::direct_thread_id(("agent", "lead"), ("agent", "desk-agent"));
    let offers = |events: &[crate::coordination::types::CoordinationEvent]| {
        events
            .iter()
            .filter(|e| {
                e.payload["body"]
                    .as_str()
                    .is_some_and(|b| b.contains("<task_offer "))
            })
            .count()
    };
    let events = d.store.direct_thread_events(&thread, 0, 50).unwrap();
    assert_eq!(offers(&events), 0, "the desk was offered its own task");

    // Contrast: a task filed the old way (offered roster) IS offered back.
    let routed_folder = tempfile::tempdir().unwrap();
    let routed_session = crate::session::create_blank_session(
        routed_folder.path(),
        "Routed work",
        true,
        crate::session::WorkspaceMode::Folder,
    )
    .unwrap();
    let lead_ctx = crate::tools::ToolContext::lead(dir.path())
        .unwrap()
        .with_store_path(dir.path().join("snippet.db"))
        .with_lead_root(tool_root.path());
    let filed = crate::mission_tools::create_task_value(
        &lead_ctx,
        serde_json::json!({
            "title": "routed task",
            "description": "brief",
            "session": routed_session.id,
            "agent_id": "desk-agent",
        }),
    )
    .await
    .unwrap();
    let other_id = filed["task"]["id"].as_str().unwrap().to_string();
    let _ = lead::dispatch_mission_task(&d, &other_id).await;
    let events = d.store.direct_thread_events(&thread, 0, 50).unwrap();
    assert_eq!(offers(&events), 1, "an offered task still gets its offer");
    assert!(events.iter().any(|e| {
        e.payload["body"]
            .as_str()
            .is_some_and(|b| b.contains("<task_offer ") && b.contains(&other_id))
    }));
}

/// A blocked self-start waits as blocked; once its blocker finishes it is
/// todo again with the desk's seat still `active`, so dispatch starts it
/// under the desk's agent with no offer round trip.
#[tokio::test]
async fn a_blocked_self_started_task_starts_without_an_offer() {
    use crate::tools::Tool as _;
    let mut d = test_daemon();
    let dir = tempfile::tempdir().unwrap();
    d.store = crate::store::Store::open(dir.path().join("snippet.db")).unwrap();
    d.store
        .create_agent(&crate::coordination::types::Agent {
            id: "desk-agent".into(),
            display_name: "Desk".into(),
            handle: "desk-agent".into(),
            kind: crate::coordination::types::AgentKind::Worker,
            status: crate::coordination::types::AgentStatus::Active,
            capabilities: vec![],
        })
        .unwrap();
    let folder = tempfile::tempdir().unwrap();
    let session = crate::session::create_blank_session(
        folder.path(),
        "Warm",
        true,
        crate::session::WorkspaceMode::Folder,
    )
    .unwrap();
    let blocker = crate::coordination::Task::dispatched_to(
        "blk".into(),
        "blocker-work".into(),
        "blocker".into(),
        "d".into(),
        vec![],
        crate::coordination::HandoffMode::Resume,
        "agent",
        "lead",
        "2026-01-01T00:00:00Z".into(),
    );
    d.store.create_task(&blocker).unwrap();
    let tool_root = tempfile::tempdir().unwrap();
    let ctx = crate::tools::ToolContext::new(dir.path())
        .unwrap()
        .with_durable_session_id(crate::session::inbox_session_id("desk-agent"))
        .with_store_path(dir.path().join("snippet.db"))
        .with_agent_id("desk-agent")
        .with_lead_root(tool_root.path());
    let res = crate::mission_tools::StartTask
        .execute(
            &ctx,
            serde_json::json!({
                "title": "blocked desk task",
                "description": "brief",
                "session": session.id,
                "blocked_by": ["blk"],
            }),
        )
        .await
        .unwrap();
    let task_id = res.value["data"]["task_id"].as_str().unwrap().to_string();
    assert_eq!(
        d.store.get_task(&task_id).unwrap().unwrap().status,
        crate::coordination::TaskStatus::Blocked
    );

    d.store
        .complete_task(
            "blk",
            crate::coordination::TaskStatus::Done,
            crate::coordination::TaskResult::default(),
            "2026-01-01T00:00:01Z",
        )
        .unwrap();
    assert_eq!(
        d.store.unblock_ready_tasks("2026-01-01T00:00:02Z").unwrap(),
        vec![task_id.clone()]
    );

    let _ = lead::dispatch_mission_task(&d, &task_id).await;

    let thread = crate::coordination::direct_thread_id(("agent", "lead"), ("agent", "desk-agent"));
    let events = d.store.direct_thread_events(&thread, 0, 50).unwrap();
    assert!(
        events.iter().all(|e| {
            !e.payload["body"]
                .as_str()
                .is_some_and(|b| b.contains("<task_offer "))
        }),
        "a blocked self-start was offered back to its desk"
    );
    let task = d.store.get_task(&task_id).unwrap().unwrap();
    assert_eq!(task.status, crate::coordination::TaskStatus::Todo);
    assert_eq!(
        d.store.list_task_agents(&task_id).unwrap()[0].status,
        "active"
    );
}

/// A task whose worker is paused waits in the queue, reported once.
#[tokio::test]
async fn a_paused_worker_holds_its_task_in_the_queue() {
    let d = test_daemon();
    d.store
        .create_agent(&crate::coordination::types::Agent {
            id: "reviewer".into(),
            display_name: "Reviewer".into(),
            handle: "reviewer".into(),
            kind: crate::coordination::types::AgentKind::Worker,
            status: crate::coordination::types::AgentStatus::Paused,
            capabilities: vec![],
        })
        .unwrap();
    d.store.create_task(&queued_task("t1", &["/w/a"])).unwrap();
    d.store
        .add_task_agent_full(
            "t1",
            "reviewer",
            "reviewer",
            None,
            "",
            "active",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
    for _ in 0..2 {
        let task = lead::dispatch_mission_task(&d, "t1").await.unwrap();
        assert_eq!(task.status, crate::coordination::TaskStatus::Todo);
    }
    let task = d.store.get_task("t1").unwrap().unwrap();
    assert_eq!(task.notifications.len(), 1);
    assert!(
        task.notifications[0]
            .message
            .contains("reviewer is not taking work")
    );
}

// -- Coordination visibility routes -------------------------------------

#[test]
fn a_separate_desk_profile_moves_only_the_desk() {
    use crate::coordination::types::{Agent, AgentKind, AgentStatus};
    let d = test_daemon();
    *d.config.lock().unwrap() = toml::from_str(
            "[setups.work]\nprovider = \"openai\"\nmodel = \"a\"\napi_key = \"\"\n[setups.desk]\nprovider = \"openai\"\nmodel = \"b\"\napi_key = \"\"\n",
        )
        .unwrap();
    d.store
        .create_agent(&Agent {
            id: "builder".into(),
            display_name: "Builder".into(),
            handle: "builder".into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        })
        .unwrap();
    assert!(
        !d.store
            .set_agent_desk_profile("ghost", Some("desk"))
            .unwrap()
    );
    d.store.set_agent_profile("builder", Some("work")).unwrap();
    assert_eq!(d.routed_profile("inbox-builder").as_deref(), Some("work"));

    d.store
        .set_agent_desk_profile("builder", Some("desk"))
        .unwrap();
    assert_eq!(d.routed_profile("inbox-builder").as_deref(), Some("desk"));
    assert_eq!(d.agent_profile("builder").as_deref(), Some("work"));

    d.store
        .set_agent_desk_profile("builder", Some("gone"))
        .unwrap();
    assert_eq!(d.routed_profile("inbox-builder").as_deref(), Some("work"));

    d.store.set_agent_desk_profile("builder", None).unwrap();
    assert_eq!(d.store.agent_desk_profile("builder").unwrap(), None);
    assert_eq!(d.routed_profile("inbox-builder").as_deref(), Some("work"));
}

#[tokio::test]
async fn agent_listing_hides_removed_profiles_and_reports_leads_running_one() {
    let dir = tempfile::tempdir().unwrap();
    let mut daemon = test_daemon();
    daemon.config_path = dir.path().join("config.toml");
    let d = Arc::new(daemon);
    let config: SnippetConfig = toml::from_str(
        "[setups.work]\nprovider = \"openai\"\nmodel = \"a\"\napi_key = \"\"\n[setups.old]\nprovider = \"openai\"\nmodel = \"b\"\napi_key = \"\"\n",
    )
    .unwrap();
    crate::config::save_config(&config, &d.config_path).unwrap();
    *d.config.lock().unwrap() = config;
    for id in ["lead", "builder"] {
        create_agent(State(d.clone()), Json(create_agent_req(id))).await;
    }
    d.store.set_agent_profile("lead", Some("gone")).unwrap();
    d.store.set_agent_profile("builder", Some("old")).unwrap();
    d.store
        .set_agent_desk_profile("builder", Some("old"))
        .unwrap();
    let (mut live, _rx) = dummy_live_session(PathBuf::new());
    live.profile = Some("work".into());
    d.sessions
        .lock()
        .await
        .insert(crate::lead::SESSION_ID.into(), live);

    let list = || async {
        let response = list_agents(State(d.clone()), Query(agents_query())).await;
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&body).unwrap();
        rows.into_iter()
            .map(|row| (row["id"].as_str().unwrap().to_string(), row))
            .collect::<HashMap<_, _>>()
    };
    let rows = list().await;
    assert!(rows["lead"].get("profile").is_none());
    assert_eq!(rows["lead"]["desk_profile"], "work");
    assert_eq!(rows["builder"]["profile"], "old");
    assert_eq!(rows["builder"]["desk_model"], "old");

    let query = axum::http::Uri::from_static("/config/profile?name=old");
    let removed =
        config_routes::delete_profile(State(d.clone()), Query::try_from_uri(&query).unwrap()).await;
    assert_eq!(removed.status(), StatusCode::OK);
    assert_eq!(d.store.agent_profile("builder").unwrap(), None);
    assert_eq!(d.store.agent_desk_profile("builder").unwrap(), None);
    assert_eq!(
        d.store.agent_profile("lead").unwrap().as_deref(),
        Some("gone")
    );
}

#[tokio::test]
async fn lead_reports_the_profile_it_runs_on_or_would_start_with() {
    let d = Arc::new(test_daemon());
    *d.config.lock().unwrap() = toml::from_str(
        "[routing]\nlead = [\"work\"]\n[setups.work]\nprovider = \"openai\"\nmodel = \"a\"\napi_key = \"\"\n",
    )
    .unwrap();
    let lead = crate::lead::SESSION_ID;
    let reported = || async { d.desk_profiles().await.get(lead).cloned() };
    insert_test_session(&d, lead, &d.lead_root, "idle", "lead", "conversation", None);
    d.store.set_session_profile(lead, Some("gone")).unwrap();
    assert_eq!(reported().await.as_deref(), Some("work"));

    let (live, _rx) = dummy_live_session(PathBuf::new());
    d.sessions.lock().await.insert(lead.into(), live);
    assert_eq!(reported().await, None, "running on the default model");
    d.sessions.lock().await.remove(lead).unwrap().join.abort();

    for requested in [None, Some("gone".to_string())] {
        super::lead::open_lead(&d, requested).await.unwrap();
        let live = d.sessions.lock().await.remove(lead).unwrap();
        live.join.abort();
        assert_eq!(live.profile.as_deref(), Some("work"));
    }
}

#[tokio::test]
async fn a_session_settles_when_its_workspace_was_deleted_but_not_when_it_is_unusable() {
    use settle_routes::{SettleOutcome, settle_session};
    let d = Arc::new(test_daemon());
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("file");
    std::fs::write(&file, "").unwrap();
    for (id, workspace, settles) in [
        (
            "settle-gone/conversations/one",
            dir.path().join("gone"),
            true,
        ),
        ("settle-file/conversations/one", file, false),
    ] {
        persist_running_session(id, &workspace);
        let store = crate::session::store_for_sessions().unwrap();
        store
            .park_session_row(id, &crate::harness::StatusWhy::Stale, None, None)
            .unwrap();
        let outcome = settle_session(&d, id).await;
        assert_eq!(
            matches!(outcome, SettleOutcome::Settled(_)),
            settles,
            "{id}"
        );
        assert_eq!(
            matches!(outcome, SettleOutcome::Failed(_)),
            !settles,
            "{id}"
        );
        let row = store.get_session_row(id).unwrap().unwrap();
        assert_eq!(row.settled_at.is_some(), settles, "{id}");
    }
}

#[tokio::test]
async fn session_list_names_a_start_profile_only_for_a_stopped_session() {
    let d = Arc::new(test_daemon());
    *d.config.lock().unwrap() =
        toml::from_str("[setups.work]\nprovider = \"openai\"\nmodel = \"a\"\napi_key = \"\"\n")
            .unwrap();
    lead::register_builtin_agents(&d);
    d.store.set_agent_profile("snippet", Some("work")).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let id = "list-live-profile/conversations/one";
    let state_path = persist_running_session(id, dir.path());
    let listed = || async {
        let query = ListQuery {
            folder: Some(dir.path().display().to_string()),
            limit: None,
        };
        let response = list_sessions(State(d.clone()), Query(query)).await;
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&body).unwrap();
        rows.into_iter().find(|row| row["id"] == id).unwrap()["profile"].clone()
    };
    assert_eq!(listed().await, "work");
    let (live, _rx) = dummy_live_session(state_path);
    d.sessions.lock().await.insert(id.into(), live);
    assert!(listed().await.is_null(), "it runs on the default model");
}

#[tokio::test]
async fn a_cold_session_row_says_why_it_stopped() {
    use crate::harness::StatusWhy;
    let d = owner_daemon(crate::coordination::types::AgentStatus::Active);
    let store = crate::session::store_for_sessions().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let limit = StatusWhy::Limit {
        resets_at: Some(1_234_567_890),
    };
    let cases = [
        ("limit", Some(limit.clone())),
        ("limit-open", Some(StatusWhy::Limit { resets_at: None })),
        ("billing", Some(StatusWhy::Billing)),
        ("reported", Some(StatusWhy::Reported)),
        ("question", Some(StatusWhy::Question)),
        ("none", None),
    ];
    let id = |name: &str| format!("list-why/conversations/{name}");
    for (name, why) in &cases {
        persist_running_session(&id(name), dir.path());
        if let Some(why) = why {
            assert!(store.park_session_row(&id(name), why, None, None).unwrap());
        }
    }
    store
        .set_session_last_active(&id("none"), chrono::Utc::now().timestamp())
        .unwrap();
    for (name, status, state_json) in [
        ("leftover", "running", r#"{"why":{"kind":"limit"}}"#),
        ("unknown", "idle", r#"{"why":{"kind":"from_the_future"}}"#),
        ("broken", "idle", "not json"),
    ] {
        persist_running_session(&id(name), dir.path());
        store
            .with_connection(|c| {
                c.execute(
                    "UPDATE sessions SET status = ?2, state_json = ?3, last_active = ?4 WHERE id = ?1",
                    rusqlite::params![id(name), status, state_json, chrono::Utc::now().timestamp()],
                )
            })
            .unwrap();
    }
    let query = ListQuery {
        folder: Some(dir.path().display().to_string()),
        limit: None,
    };
    let response = list_sessions(State(d.clone()), Query(query)).await;
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&body).unwrap();
    let row = |name: &str| rows.iter().find(|row| row["id"] == id(name)).unwrap();
    for (name, why) in &cases {
        let expected = why.as_ref().map(|why| serde_json::to_value(why).unwrap());
        assert_eq!(row(name).get("why"), expected.as_ref(), "{name}");
    }
    assert_eq!(
        row("limit")["why"],
        serde_json::json!({"kind": "limit", "resets_at": 1_234_567_890})
    );
    for name in ["leftover", "unknown", "broken"] {
        assert!(row(name).get("why").is_none(), "{name}");
    }
}

fn task_in_review(store: &crate::store::Store, id: &str) {
    let mut task = crate::coordination::Task::filed_by_human(
        id.into(),
        "T".into(),
        "d".into(),
        format!("session-{id}"),
        0,
        "2026-01-01T00:00:00Z".into(),
    );
    task.status = crate::coordination::TaskStatus::InProgress;
    task.reporting_session = Some(format!("session-{id}"));
    store.create_task(&task).unwrap();
    store
        .update_task_in(id, "t", |t| {
            t.status = crate::coordination::TaskStatus::InReview
        })
        .unwrap();
    store
        .modify_task_state(id, "t", |s| {
            s.pending_report = Some(crate::coordination::PendingReport {
                summary: "done it".into(),
                artifacts: vec![],
            });
        })
        .unwrap();
}

#[tokio::test]
async fn tracked_verdict_needs_the_checklist_version_actually_displayed() {
    use crate::coordination::{
        TaskStatus, VerifyMode,
        checklist::{ChecklistStatus, TaskChecklist},
    };
    let d = authed_daemon();
    task_in_review(&d.store, "tracked");
    d.store
        .modify_task_state("tracked", "t", |s| {
            s.verify_mode = Some(VerifyMode::User);
            s.checklist = TaskChecklist::new(&["Receipt".into()], "t").unwrap();
            s.checklist.items[0].status = ChecklistStatus::Done;
            s.checklist.revision = 3;
            s.held_checklist_revision = Some(3);
        })
        .unwrap();
    let send = |verdict: &str, revision: Option<u64>| {
        coordination::task_verdict(
            State(d.clone()),
            axum::extract::Path("tracked".to_string()),
            Json(coordination::TaskVerdictReq {
                verdict: verdict.to_owned(),
                checklist_revision: revision,
                findings: vec!["review".into()],
            }),
        )
    };
    for verdict in ["approve", "waive", "changes"] {
        for rev in [None, Some(1)] {
            assert_eq!(send(verdict, rev).await.status(), StatusCode::CONFLICT);
            assert_eq!(
                d.store.get_task("tracked").unwrap().unwrap().status,
                TaskStatus::InReview
            );
        }
    }
    assert_eq!(send("approve", Some(3)).await.status(), StatusCode::OK);
}

#[tokio::test]
async fn verdict_route_approves_a_task_in_review_and_conflicts_otherwise() {
    let d = authed_daemon();
    task_in_review(&d.store, "vt1");
    task_in_review(&d.store, "vt2");

    for id in ["vt1", "vt2"] {
        d.store
            .modify_task_state(id, "t", |s| {
                s.verify_mode = Some(crate::coordination::VerifyMode::User)
            })
            .unwrap();
    }
    let bad = coordination::task_verdict(
        State(d.clone()),
        axum::extract::Path("vt1".to_string()),
        Json(coordination::TaskVerdictReq {
            checklist_revision: None,
            verdict: "maybe".into(),
            findings: vec![],
        }),
    )
    .await;
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);

    let no_findings = coordination::task_verdict(
        State(d.clone()),
        axum::extract::Path("vt2".to_string()),
        Json(coordination::TaskVerdictReq {
            checklist_revision: None,
            verdict: "changes".into(),
            findings: vec![],
        }),
    )
    .await;
    assert_eq!(no_findings.status(), StatusCode::BAD_REQUEST);

    let sent_back = coordination::task_verdict(
        State(d.clone()),
        axum::extract::Path("vt2".to_string()),
        Json(coordination::TaskVerdictReq {
            checklist_revision: None,
            verdict: "changes".into(),
            findings: vec!["src/a.rs:1 fix it".into()],
        }),
    )
    .await;
    assert_eq!(sent_back.status(), StatusCode::OK);
    assert_eq!(
        d.store.get_task("vt2").unwrap().unwrap().status,
        crate::coordination::TaskStatus::InProgress
    );

    let approved = coordination::task_verdict(
        State(d.clone()),
        axum::extract::Path("vt1".to_string()),
        Json(coordination::TaskVerdictReq {
            checklist_revision: None,
            verdict: "approve".into(),
            findings: vec![],
        }),
    )
    .await;
    assert_eq!(approved.status(), StatusCode::OK);
    let done = d.store.get_task("vt1").unwrap().unwrap();
    assert_eq!(done.status, crate::coordination::TaskStatus::Done);
    assert_eq!(done.result.unwrap().summary, "done it");

    let conflict = coordination::task_verdict(
        State(d.clone()),
        axum::extract::Path("vt1".to_string()),
        Json(coordination::TaskVerdictReq {
            checklist_revision: None,
            verdict: "approve".into(),
            findings: vec![],
        }),
    )
    .await;
    assert_eq!(conflict.status(), StatusCode::CONFLICT);

    // No standing waiver: it only accepts a finished report already held for this human.
    let waive = |id: &str| {
        coordination::task_verdict(
            State(d.clone()),
            axum::extract::Path(id.to_owned()),
            Json(coordination::TaskVerdictReq {
                checklist_revision: None,
                verdict: "waive".into(),
                findings: vec![],
            }),
        )
    };
    assert_eq!(waive("vt2").await.status(), StatusCode::CONFLICT);
    task_in_review(&d.store, "vt3");
    d.store
        .modify_task_state("vt3", "t", |s| {
            s.verify_mode = Some(crate::coordination::VerifyMode::User)
        })
        .unwrap();
    assert_eq!(waive("vt3").await.status(), StatusCode::OK);
    let revised =
        crate::review_tools::revise_task(&d.store, "vt3", "New scope", "lead", "t").unwrap();
    assert_eq!(
        crate::review_tools::gate_done(&d.store, &revised, "t").unwrap(),
        Some(crate::coordination::VerifyMode::User)
    );

    let missing = coordination::task_verdict(
        State(d),
        axum::extract::Path("nope".to_string()),
        Json(coordination::TaskVerdictReq {
            checklist_revision: None,
            verdict: "approve".into(),
            findings: vec![],
        }),
    )
    .await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn release_route_ends_the_turn_lease_and_seat() {
    let d = authed_daemon();
    let now = chrono::Utc::now().to_rfc3339();
    d.store
        .create_agent(&crate::coordination::types::Agent {
            id: "w".into(),
            display_name: "w".into(),
            handle: "w".into(),
            kind: crate::coordination::types::AgentKind::Worker,
            status: crate::coordination::types::AgentStatus::Active,
            capabilities: vec![],
        })
        .unwrap();
    let mut task = crate::coordination::Task::filed_by_human(
        "rt1".into(),
        "T".into(),
        "d".into(),
        "sess-main".into(),
        0,
        now.clone(),
    );
    task.status = crate::coordination::TaskStatus::InProgress;
    d.store.create_task(&task).unwrap();
    d.store
        .add_task_agent_full(
            "rt1",
            "w",
            "implementer",
            Some("sess-w"),
            "",
            "active",
            &now,
        )
        .unwrap();
    d.store.open_turn("rt1", "w", "sess-w", "{}", &now).unwrap();
    assert!(d.store.lease_of("rt1").unwrap().is_some());

    let missing = agent_routes::release_agent_session(
        State(d.clone()),
        axum::extract::Path(("w".to_string(), "other-session".to_string())),
    )
    .await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);

    let released = agent_routes::release_agent_session(
        State(d.clone()),
        axum::extract::Path(("w".to_string(), "sess-w".to_string())),
    )
    .await;
    assert_eq!(released.status(), StatusCode::OK);
    assert_eq!(
        d.store.list_task_agents("rt1").unwrap()[0].status,
        "released"
    );
    assert!(d.store.open_turn_of("rt1").unwrap().is_none());
    assert!(d.store.lease_of("rt1").unwrap().is_none());
    let events = d.store.events_for_thread(&task.thread_id, 0, 100).unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.event_type == "task.seat_released" && e.actor_id == "user"),
        "{events:?}"
    );

    let again = agent_routes::release_agent_session(
        State(d),
        axum::extract::Path(("w".to_string(), "sess-w".to_string())),
    )
    .await;
    assert_eq!(again.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn agent_character_route_validates_and_resolves_defaults() {
    use axum::body::to_bytes;

    let d = authed_daemon();
    let mc = create_agent(State(d.clone()), Json(create_agent_req("lead"))).await;
    assert_eq!(mc.status(), StatusCode::CREATED);
    let snip = create_agent(State(d.clone()), Json(create_agent_req("snippet"))).await;
    assert_eq!(snip.status(), StatusCode::CREATED);

    let mut custom_req = create_agent_req("custom-char");
    custom_req.character = Some("07".into());
    let custom = create_agent(State(d.clone()), Json(custom_req)).await;
    assert_eq!(custom.status(), StatusCode::CREATED);

    let mut new_req = create_agent_req("new-char");
    new_req.character = Some("47".into());
    let new = create_agent(State(d.clone()), Json(new_req)).await;
    assert_eq!(new.status(), StatusCode::CREATED);

    let mut invalid_req = create_agent_req("bad-char");
    invalid_req.character = Some("59".into());
    let invalid_create = create_agent(State(d.clone()), Json(invalid_req)).await;
    assert_eq!(invalid_create.status(), StatusCode::BAD_REQUEST);

    let list_resp = list_agents(State(d.clone()), Query(agents_query())).await;
    assert_eq!(list_resp.status(), StatusCode::OK);
    let bytes = to_bytes(list_resp.into_body(), 1024 * 1024).await.unwrap();
    let list: Vec<serde_json::Value> = serde_json::from_slice(&bytes).unwrap();
    let by_id: HashMap<String, String> = list
        .iter()
        .map(|v| {
            (
                v["id"].as_str().unwrap().to_string(),
                v["character"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(by_id.get("lead").map(String::as_str), Some("14"));
    assert_eq!(by_id.get("snippet").map(String::as_str), Some("01"));
    assert_eq!(by_id.get("custom-char").map(String::as_str), Some("07"));
    assert_eq!(by_id.get("new-char").map(String::as_str), Some("47"));
    for id in 47..=58 {
        let id = format!("{id:02}");
        assert_eq!(
            agent_routes::normalize_agent_character(Some(&id)),
            Ok(Some(id.clone()))
        );
    }

    // Invalid character values are rejected.
    for bad in ["00", "59", "1", "abc", "-1"] {
        let resp = set_agent_character(
            State(d.clone()),
            axum::extract::Path("snippet".into()),
            Json(AgentCharacterReq {
                character: Some(bad.into()),
            }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "bad={bad}");
    }

    // Valid update overrides default, null clears back to default.
    let updated = set_agent_character(
        State(d.clone()),
        axum::extract::Path("snippet".into()),
        Json(AgentCharacterReq {
            character: Some("58".into()),
        }),
    )
    .await;
    assert_eq!(updated.status(), StatusCode::OK);

    let list_resp = list_agents(State(d.clone()), Query(agents_query())).await;
    let bytes = to_bytes(list_resp.into_body(), 1024 * 1024).await.unwrap();
    let list: Vec<serde_json::Value> = serde_json::from_slice(&bytes).unwrap();
    let snippet_char = list
        .iter()
        .find(|v| v["id"] == "snippet")
        .and_then(|v| v["character"].as_str())
        .unwrap();
    assert_eq!(snippet_char, "58");

    let cleared = set_agent_character(
        State(d.clone()),
        axum::extract::Path("snippet".into()),
        Json(AgentCharacterReq { character: None }),
    )
    .await;
    assert_eq!(cleared.status(), StatusCode::OK);

    let list_resp = list_agents(State(d.clone()), Query(agents_query())).await;
    let bytes = to_bytes(list_resp.into_body(), 1024 * 1024).await.unwrap();
    let list: Vec<serde_json::Value> = serde_json::from_slice(&bytes).unwrap();
    let snippet_char = list
        .iter()
        .find(|v| v["id"] == "snippet")
        .and_then(|v| v["character"].as_str())
        .unwrap();
    assert_eq!(snippet_char, "01");

    // Unknown agent returns 404.
    let missing = set_agent_character(
        State(d.clone()),
        axum::extract::Path("no-such-agent".into()),
        Json(AgentCharacterReq {
            character: Some("01".into()),
        }),
    )
    .await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);

    // Deterministic default hash stays in 01..36.
    let h = agent_routes::default_agent_character("some-arbitrary-agent");
    assert_eq!(h.len(), 2);
    let n: u8 = h.parse().unwrap();
    assert!((1..=36).contains(&n));
    assert_eq!(
        h,
        agent_routes::default_agent_character("some-arbitrary-agent")
    );
}

fn handoff_test_daemon() -> (Shared, tempfile::TempDir) {
    let ws = tempfile::tempdir().unwrap();
    let d = authed_daemon();
    *d.config.lock().unwrap() = toml::from_str(
        "[setups.p_default]\nprovider = \"openai\"\nmodel = \"m0\"\napi_key = \"\"\n\
         [setups.p_snippet]\nprovider = \"openai\"\nmodel = \"m1\"\napi_key = \"\"\n\
         [setups.p_rook]\nprovider = \"openai\"\nmodel = \"m2\"\napi_key = \"\"\n\
         [setups.p_rook2]\nprovider = \"openai\"\nmodel = \"m2b\"\napi_key = \"\"\n\
         [setups.p_pin]\nprovider = \"openai\"\nmodel = \"m3\"\napi_key = \"\"\n\
         [setups.p_task]\nprovider = \"openai\"\nmodel = \"m4\"\napi_key = \"\"\n",
    )
    .unwrap();
    lead::register_builtin_agents(&d);
    for (id, status) in [
        ("rook", crate::coordination::types::AgentStatus::Active),
        ("sage", crate::coordination::types::AgentStatus::Active),
        ("paused", crate::coordination::types::AgentStatus::Paused),
    ] {
        d.store
            .create_agent(&crate::coordination::types::Agent {
                id: id.into(),
                display_name: id.into(),
                handle: id.into(),
                kind: crate::coordination::types::AgentKind::Worker,
                status,
                capabilities: vec![],
            })
            .unwrap();
    }
    (d, ws)
}

fn insert_test_session(
    d: &Daemon,
    id: &str,
    workspace: &Path,
    status: &str,
    role: &str,
    kind: &str,
    agent_id: Option<&str>,
) {
    d.store
        .create_conversation(
            &crate::conversations::SessionRow {
                id: id.into(),
                workspace_key: "wk".into(),
                workspace: workspace.display().to_string(),
                title: Some("Test".into()),
                status: status.into(),
                created_at: "2026-01-01T00:00:00Z".into(),
                updated_at: "2026-01-01T00:00:00Z".into(),
                last_active: Some(10),
                profile: None,
                role: role.into(),
                agent_id: agent_id.map(str::to_string),
                kind: kind.into(),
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
                why: None,
            },
            &[],
            "[]",
        )
        .unwrap();
    d.store.set_session_role(id, role, agent_id).unwrap();
    if kind != "conversation" {
        d.store
            .with_connection(|c| {
                c.execute(
                    "UPDATE sessions SET kind = ?2 WHERE id = ?1",
                    rusqlite::params![id, kind],
                )
            })
            .unwrap();
    }
}

fn assert_listed_matches(d: &Daemon, sp: &std::path::Path) {
    let row = crate::session::all_device_sessions_in(&d.store)
        .into_iter()
        .find(|s| s.id == "s-prec")
        .unwrap();
    assert_eq!(
        d.listed_profile(&row, &d.in_progress_task_profiles()),
        d.resume_profile("s-prec", sp)
    );
}

#[test]
fn profile_precedence_task_over_pin_over_agent_over_default() {
    let (d, ws) = handoff_test_daemon();
    insert_test_session(
        &d,
        "s-prec",
        ws.path(),
        "idle",
        "standard",
        "conversation",
        None,
    );
    let sp = state_path_for_id("s-prec").unwrap();

    // 4. Default (no task, no pin, no agent profile).
    assert_eq!(d.resume_profile("s-prec", &sp), None);
    assert_listed_matches(&d, &sp);

    // 3. Owner agent profile ("snippet" by default, then "rook").
    d.store
        .set_agent_profile("snippet", Some("p_snippet"))
        .unwrap();
    assert_eq!(
        d.resume_profile("s-prec", &sp).as_deref(),
        Some("p_snippet")
    );
    assert_listed_matches(&d, &sp);
    d.store
        .set_session_role("s-prec", "standard", Some("rook"))
        .unwrap();
    d.store.set_agent_profile("rook", Some("p_rook")).unwrap();
    assert_eq!(d.resume_profile("s-prec", &sp).as_deref(), Some("p_rook"));
    assert_listed_matches(&d, &sp);

    // 2. Session pin overrides owner agent profile.
    d.store
        .set_session_profile("s-prec", Some("p_pin"))
        .unwrap();
    assert_eq!(d.resume_profile("s-prec", &sp).as_deref(), Some("p_pin"));
    assert_listed_matches(&d, &sp);

    // 1. In-progress task overrides session pin; a task without its own profile
    // keeps the pin rather than the worker agent's profile.
    let mut unpinned = crate::coordination::Task::dispatched_to(
        "t-agent".into(),
        "s-prec".into(),
        "Task".into(),
        "scope".into(),
        vec![],
        crate::coordination::HandoffMode::Resume,
        "human",
        "human",
        "2026-01-01T00:00:00Z".into(),
    );
    unpinned.status = crate::coordination::TaskStatus::InProgress;
    d.store.create_task(&unpinned).unwrap();
    d.store
        .add_task_agent_full(
            "t-agent",
            "rook",
            "implementer",
            None,
            "",
            "active",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
    assert_eq!(d.task_profile(&unpinned).as_deref(), Some("p_pin"));
    assert_eq!(d.resume_profile("s-prec", &sp).as_deref(), Some("p_pin"));
    assert_listed_matches(&d, &sp);
    d.store
        .update_task_in("t-agent", "2026-01-01T00:01:00Z", |t| {
            t.profile = Some("p_task".into())
        })
        .unwrap();
    assert_eq!(d.resume_profile("s-prec", &sp).as_deref(), Some("p_task"));
    assert_listed_matches(&d, &sp);
}

#[tokio::test]
async fn open_session_uses_owner_profile_without_pinning_unless_explicit() {
    let (d, ws) = handoff_test_daemon();
    d.store
        .set_agent_profile("snippet", Some("p_snippet"))
        .unwrap();

    let resp = open_session(
        State(d.clone()),
        Json(OpenReq {
            folder: ws.path().display().to_string(),
            resume: false,
            profile: None,
            new_conversation: true,
            workspace: crate::session::WorkspaceMode::Folder,
        }),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value =
        serde_json::from_slice(&axum::body::to_bytes(resp.into_body(), 16384).await.unwrap())
            .unwrap();
    let id = body["id"].as_str().unwrap().to_string();
    {
        let mut sessions = d.sessions.lock().await;
        let live = sessions.remove(&id).unwrap();
        assert_eq!(live.profile.as_deref(), Some("p_snippet"));
        live.join.abort();
    }
    assert_eq!(
        d.store
            .get_session_row(&id)
            .unwrap()
            .and_then(|r| r.profile),
        None
    );
}

#[tokio::test]
async fn handoff_applies_keeps_pin_clears_back_to_snippet_and_persists_event() {
    let (d, ws) = handoff_test_daemon();
    d.store.set_agent_profile("rook", Some("p_rook")).unwrap();
    insert_test_session(
        &d,
        "s-hand",
        ws.path(),
        "idle",
        "standard",
        "conversation",
        None,
    );
    let mut rx = subscribe_device_events();

    // Unpinned hand-off to rook moves owner and adopts rook's profile.
    let resp = handoff::handoff_route(
        State(d.clone()),
        Json(
            serde_json::from_value(serde_json::json!({
                "session": "s-hand",
                "to_agent": "rook",
                "note": "take over security audit"
            }))
            .unwrap(),
        ),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value =
        serde_json::from_slice(&axum::body::to_bytes(resp.into_body(), 16384).await.unwrap())
            .unwrap();
    assert!(body["id"].as_str().unwrap().starts_with("ho-"));
    assert_eq!(
        body,
        serde_json::json!({
            "id": body["id"],
            "session": "s-hand",
            "from": "snippet",
            "to": "rook",
            "pending": false
        })
    );

    let row = d.store.get_session_row("s-hand").unwrap().unwrap();
    assert_eq!(row.agent_id.as_deref(), Some("rook"));
    {
        let sessions = d.sessions.lock().await;
        assert_eq!(sessions["s-hand"].profile.as_deref(), Some("p_rook"));
    }
    let events = d.store.load_conversation_events("s-hand").unwrap();
    assert!(matches!(
        events.last(),
        Some(HarnessEvent::SessionHandoff {
            from,
            to,
            note,
            by,
            pending: false,
            ..
        }) if from == "snippet" && to == "rook" && note == "take over security audit" && by == "human"
    ));

    let mut saw_device_event = false;
    while let Ok(ev) = rx.try_recv() {
        if ev.get("kind").and_then(|k| k.as_str()) == Some("session_handoff")
            && ev.get("session").and_then(|s| s.as_str()) == Some("s-hand")
        {
            assert!(
                ev.get("status")
                    .and_then(|s| s.as_str())
                    .is_some_and(|s| !s.is_empty())
            );
            saw_device_event = true;
        }
    }
    assert!(saw_device_event, "expected session_handoff device event");

    // Pin stays on hand-off even when moving to an agent with a different (or no) profile.
    d.store
        .set_session_profile("s-hand", Some("p_pin"))
        .unwrap();
    let out = handoff::hand_off_session(&d, "s-hand", "sage", "review", "human", Default::default())
        .await
        .unwrap();
    assert!(!out.pending);
    {
        let sessions = d.sessions.lock().await;
        assert_eq!(sessions["s-hand"].profile.as_deref(), Some("p_pin"));
    }
    assert_eq!(
        d.store
            .get_session_row("s-hand")
            .unwrap()
            .unwrap()
            .profile
            .as_deref(),
        Some("p_pin")
    );

    // Handing back to "snippet" writes agent_id = None.
    handoff::hand_off_session(&d, "s-hand", "snippet", "", "human", Default::default())
        .await
        .unwrap();
    assert_eq!(
        d.store.get_session_row("s-hand").unwrap().unwrap().agent_id,
        None
    );
    if let Some(live) = d.sessions.lock().await.remove("s-hand") {
        live.join.abort();
    }
}

#[tokio::test]
async fn handoff_refuses_invalid_targets_and_oversized_notes() {
    let (d, ws) = handoff_test_daemon();
    insert_test_session(
        &d,
        "s-ref",
        ws.path(),
        "idle",
        "standard",
        "conversation",
        None,
    );
    insert_test_session(
        &d,
        crate::lead::SESSION_ID,
        ws.path(),
        "idle",
        "lead",
        "lead",
        None,
    );
    insert_test_session(
        &d,
        "inbox-rook",
        ws.path(),
        "idle",
        "coordination",
        "inbox",
        Some("rook"),
    );
    insert_test_session(
        &d,
        "coord-1",
        ws.path(),
        "idle",
        "coordination",
        "conversation",
        Some("rook"),
    );

    // Refuses MC, desk, coordination session.
    for target in [crate::lead::SESSION_ID, "inbox-rook", "coord-1"] {
        assert!(
            handoff::hand_off_session(&d, target, "sage", "hi", "human", Default::default())
                .await
                .is_err(),
            "{target} must be refused"
        );
    }
    // Refuses unknown, inactive, non-worker, same-owner, and >4000-char notes.
    assert!(
        handoff::hand_off_session(&d, "s-ref", "ghost", "hi", "human", Default::default())
            .await
            .is_err()
    );
    assert!(
        handoff::hand_off_session(&d, "s-ref", "paused", "hi", "human", Default::default())
            .await
            .is_err()
    );
    assert!(
        handoff::hand_off_session(&d, "s-ref", crate::lead::SESSION_ID, "hi", "human", Default::default())
            .await
            .is_err()
    );
    assert!(
        handoff::hand_off_session(&d, "s-ref", "snippet", "hi", "human", Default::default())
            .await
            .is_err()
    );
    let long_note = "a".repeat(4001);
    assert!(
        handoff::hand_off_session(&d, "s-ref", "rook", &long_note, "human", Default::default())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn handoff_goes_pending_while_busy_replaces_and_applies_at_idle() {
    let (d, ws) = handoff_test_daemon();
    d.store.set_agent_profile("rook", Some("p_rook")).unwrap();
    insert_test_session(
        &d,
        "s-pend",
        ws.path(),
        "running",
        "standard",
        "conversation",
        None,
    );

    let first = handoff::hand_off_session(&d, "s-pend", "rook", "first", "human", Default::default())
        .await
        .unwrap();
    assert!(first.pending);
    let second = handoff::hand_off_session(&d, "s-pend", "sage", "newer", "human", Default::default())
        .await
        .unwrap();
    assert!(second.pending);

    let events = d.store.load_conversation_events("s-pend").unwrap();
    assert_eq!(events.len(), 2);
    assert!(matches!(
        &events[1],
        HarnessEvent::SessionHandoff { to, pending: true, .. } if to == "sage"
    ));

    // Still waiting_for_input does not apply yet.
    d.store
        .with_connection(|c| {
            c.execute(
                "UPDATE sessions SET status = 'waiting_for_input' WHERE id = 's-pend'",
                [],
            )
        })
        .unwrap();
    handoff::apply_pending_handoff(&d, "s-pend", None).await;
    assert!(
        d.store
            .get_session_row("s-pend")
            .unwrap()
            .unwrap()
            .pending_handoff
            .is_some()
    );

    // Idle under a restart seal: the hand-off stays queued for the sweep.
    let idle = crate::harness::HarnessState::blank(ws.path().display().to_string(), None);
    d.store
        .with_connection(|c| {
            c.execute(
                "UPDATE sessions SET status = 'idle', state_json = ?1 WHERE id = 's-pend'",
                [crate::harness::scalar_json(&idle).unwrap()],
            )
        })
        .unwrap();
    let lease = d.advance_drain(None, "test", "deploy", 60).await.unwrap();
    assert!(d.daemon_draining());
    handoff::apply_pending_handoff(&d, "s-pend", None).await;
    let waiting = d.store.get_session_row("s-pend").unwrap().unwrap();
    assert!(waiting.pending_handoff.is_some());
    assert_ne!(waiting.agent_id.as_deref(), Some("sage"));
    assert!(d.release_daemon_drain(&lease.id).await);
    handoff::sweep_pending(&d).await;

    let row = d.store.get_session_row("s-pend").unwrap().unwrap();
    assert_eq!(row.pending_handoff, None);
    assert_eq!(row.agent_id.as_deref(), Some("sage"));
    let events = d.store.load_conversation_events("s-pend").unwrap();
    assert!(matches!(
        events.last(),
        Some(HarnessEvent::SessionHandoff { to, note, pending: false, .. }) if to == "sage" && note == "newer"
    ));
    if let Some(live) = d.sessions.lock().await.remove("s-pend") {
        live.join.abort();
    }
}

#[tokio::test]
async fn unpinned_live_session_follows_agent_profile_change() {
    let (d, ws) = handoff_test_daemon();
    d.store.set_agent_profile("rook", Some("p_rook")).unwrap();
    insert_test_session(
        &d,
        "s-unpinned",
        ws.path(),
        "idle",
        "standard",
        "conversation",
        Some("rook"),
    );
    insert_test_session(
        &d,
        "s-pinned",
        ws.path(),
        "idle",
        "standard",
        "conversation",
        Some("rook"),
    );
    d.store
        .set_session_profile("s-pinned", Some("p_pin"))
        .unwrap();

    d.run_session_on_profile("s-unpinned", "p_rook", false)
        .await
        .unwrap();
    d.run_session_on_profile("s-pinned", "p_pin", false)
        .await
        .unwrap();

    d.store.set_agent_profile("rook", Some("p_rook2")).unwrap();
    d.follow_agent_profile("rook", false);

    // Wait briefly for the spawned follow_agent_profile task to switch the unpinned session.
    let mut switched = false;
    for _ in 0..30 {
        {
            let sessions = d.sessions.lock().await;
            if sessions
                .get("s-unpinned")
                .and_then(|s| s.profile.as_deref())
                == Some("p_rook2")
            {
                switched = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(switched, "unpinned session should follow agent profile");

    let mut sessions = d.sessions.lock().await;
    assert_eq!(sessions["s-pinned"].profile.as_deref(), Some("p_pin"));
    for id in ["s-unpinned", "s-pinned"] {
        if let Some(live) = sessions.remove(id) {
            live.join.abort();
        }
    }
}

#[tokio::test]
async fn seen_route_clears_came_back_and_404s_unknown() {
    let (d, ws) = handoff_test_daemon();
    insert_test_session(
        &d,
        "s-seen",
        ws.path(),
        "idle",
        "standard",
        "conversation",
        None,
    );
    d.store
        .set_session_finished("s-seen", 1000, Some("All done"))
        .unwrap();
    let row = d.store.get_session_row("s-seen").unwrap().unwrap();
    assert!(crate::session::compute_came_back(
        &row.id,
        row.managed_by == "agent",
        &row.status,
        row.finished_at,
        row.user_seen_at
    ));

    let resp = session_routes::seen_session(
        State(d.clone()),
        Json(serde_json::from_value(serde_json::json!({ "session": "s-seen" })).unwrap()),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let row = d.store.get_session_row("s-seen").unwrap().unwrap();
    assert!(!crate::session::compute_came_back(
        &row.id,
        row.managed_by == "agent",
        &row.status,
        row.finished_at,
        row.user_seen_at
    ));

    let missing = session_routes::seen_session(
        State(d),
        Json(serde_json::from_value(serde_json::json!({ "session": "missing" })).unwrap()),
    )
    .await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn task_detail_api_tracks_the_assigned_sessions_checklist() {
    use crate::coordination::checklist::{Actor, Change, ChecklistStatus, TaskChecklist};
    use crate::coordination::{Task, TaskStatus};
    use axum::body::{Body, to_bytes};
    use tower::ServiceExt;

    async fn read_task(app: Router, id: &str) -> serde_json::Value {
        let response = app
            .oneshot(
                axum::http::Request::get(format!("/coordination/tasks/{id}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        serde_json::from_slice(&to_bytes(response.into_body(), 32_768).await.unwrap()).unwrap()
    }

    const NOW: &str = "2026-12-01T14:30:00Z";
    let d = Arc::new(test_daemon());
    let app = super::coordination::router().with_state(d.clone());
    let legacy = Task::filed_by_human(
        "legacy".into(),
        "Older task".into(),
        "".into(),
        "other-session".into(),
        0,
        NOW.into(),
    );
    d.store.create_task(&legacy).unwrap();
    assert!(
        read_task(app.clone(), "legacy")
            .await
            .get("checklist")
            .is_none()
    );

    let mut task = Task::filed_by_human(
        "contract".into(),
        "Polish reply UI".into(),
        "".into(),
        "worker-one".into(),
        0,
        NOW.into(),
    );
    task.created_by_kind = "agent".into();
    task.created_by_id = "desk-one".into();
    task.status = TaskStatus::InProgress;
    task.reporting_session = Some("worker-one".into());
    let list = TaskChecklist::new(&["Reply fits at large text size".into()], NOW).unwrap();
    d.store
        .create_task_with_contract(&task, &[], &list)
        .unwrap();
    let opened = read_task(app.clone(), "contract").await;
    let first = &opened["checklist"]["items"][0];
    let item = first["id"].as_str().unwrap().to_owned();
    assert_eq!(first["status"], "pending");
    assert_eq!(first["removed"], false);

    let (progress, event) = d
        .store
        .checklist_call(
            &task.id,
            Actor::Session("worker-one"),
            Some(list.revision),
            Some(Change::Progress {
                id: item.clone(),
                status: ChecklistStatus::InProgress,
                note: None,
            }),
            NOW,
        )
        .unwrap();
    let event = event.unwrap();
    assert_eq!(event.event_type, "task.checklist_updated");
    assert_eq!(event.payload["task_id"], task.id);
    assert_eq!(
        read_task(app.clone(), "contract").await["checklist"]["items"][0]["status"],
        "in_progress"
    );

    let (expanded, _) = d
        .store
        .checklist_call(
            &task.id,
            Actor::Desk("desk-one"),
            Some(progress.revision),
            Some(Change::Add("Verify the same layout on desktop".into())),
            NOW,
        )
        .unwrap();
    let (done, _) = d
        .store
        .checklist_call(
            &task.id,
            Actor::Session("worker-one"),
            Some(expanded.revision),
            Some(Change::Progress {
                id: item.clone(),
                status: ChecklistStatus::Done,
                note: Some("Phone widget test passed".into()),
            }),
            NOW,
        )
        .unwrap();
    let updated = read_task(app, "contract").await;
    assert_eq!(updated["checklist"]["revision"], done.revision);
    assert_eq!(updated["checklist"]["items"][0]["id"], item);
    assert_eq!(updated["checklist"]["items"][0]["status"], "done");
    assert_eq!(
        updated["checklist"]["items"][0]["note"],
        "Phone widget test passed"
    );
    assert_eq!(updated["checklist"]["items"][1]["status"], "pending");
    assert_eq!(updated["status"], "in_progress");
}

#[tokio::test]
async fn a_handoff_keeps_its_items_through_retry_replacement_and_switch() {
    use crate::harness::HarnessEvent;
    let (d, ws) = handoff_test_daemon();
    insert_test_session(
        &d,
        "s-items",
        ws.path(),
        "running",
        "standard",
        "conversation",
        None,
    );
    let extras = |key: &str, items: serde_json::Value| handoff::HandoffExtras {
        items: serde_json::from_value(items).unwrap(),
        key: Some(key.into()),
    };
    let hand = async |to: &str, note: &str, extras| {
        handoff::hand_off_session(&d, "s-items", to, note, "human", extras).await
    };
    let how = |words: &str| serde_json::json!([{"id": "how", "md": words}]);
    let first = hand("rook", "see [it](meta:how)", extras("k1", how("one")))
        .await
        .unwrap();
    let again = hand("rook", "see [it](meta:how)", extras("k1", how("one")))
        .await
        .unwrap();
    assert_eq!(first, again);
    assert!(matches!(
        hand("rook", "see [it](meta:how)", extras("k1", how("changed"))).await,
        Err(handoff::HandoffError::Conflict)
    ));
    assert!(matches!(
        hand("rook", "", extras("k2", how("hidden alone"))).await,
        Err(handoff::HandoffError::Items(_))
    ));

    let source = format!("s{}", uuid::Uuid::new_v4().simple());
    let file = ws.path().join("report.txt");
    std::fs::write(&file, "first").unwrap();
    crate::artifacts::present(&source, &file, None, None, None).unwrap();
    let two = serde_json::json!([
        {"id": "how", "md": "two"},
        {"id": "src", "ref": format!("artifact:{source}/report"), "attach": true},
    ]);
    let refused = handoff::hand_off_session(
        &d,
        "s-items",
        "sage",
        "newer",
        "rook",
        extras("k4", two.clone()),
    )
    .await;
    assert!(
        matches!(&refused, Err(handoff::HandoffError::Items(r)) if r.code == "source_not_shared"),
        "{refused:?}"
    );
    let second = hand("sage", "newer", extras("k3", two.clone())).await.unwrap();
    assert_ne!(second.id, first.id);
    let late = hand("rook", "see [it](meta:how)", extras("k1", how("one")))
        .await
        .unwrap();
    assert!(!late.pending, "a late retry cannot undo the replacement");
    let md = |reader, id: &str| {
        crate::items::read(&d.store, reader, id, "how").map(|item| item["md"].clone())
    };
    let human = ("human", crate::coordination::LOCAL_HUMAN_ID);
    assert_eq!(md(human, &first.id), Some("one".into()));
    assert_eq!(md(("agent", "sage"), &second.id), None);

    let idle = crate::harness::HarnessState::blank(ws.path().display().to_string(), None);
    d.store
        .with_connection(|c| {
            c.execute(
                "UPDATE sessions SET status = 'idle', state_json = ?1 WHERE id = 's-items'",
                [crate::harness::scalar_json(&idle).unwrap()],
            )
        })
        .unwrap();
    handoff::apply_pending_handoff(&d, "s-items", None).await;
    assert_eq!(md(("agent", "sage"), &second.id), Some("two".into()));
    let opens = |agent| crate::items::read(&d.store, ("agent", agent), &second.id, "src").is_some();
    assert!(opens("sage"), "the new owner opens an artifact from elsewhere");
    assert!(!opens("rook"));
    let after = hand("sage", "newer", extras("k3", two)).await.unwrap();
    assert!(!after.pending);

    let events = d.store.load_conversation_events("s-items").unwrap();
    let ids: Vec<&str> = events
        .iter()
        .filter_map(|event| match event {
            HarnessEvent::SessionHandoff { id, .. } => Some(id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(ids, [&first.id, &second.id, &second.id]);
    let mut page = session_routes::wire_events(&events);
    crate::items::show_items(&d.store, "s-items", page.as_array_mut().unwrap());
    let shown: Vec<_> = page
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["kind"] == "session_handoff")
        .map(|entry| entry["message_id"].clone())
        .collect();
    assert_eq!(shown, ids);
    let told = handoff::listed_items(&d.store, "s-items", &second.id, "human", "newer").unwrap();
    assert!(told.starts_with(&format!("read.item event_id={}", second.id)));
    if let Some(live) = d.sessions.lock().await.remove("s-items") {
        live.join.abort();
    }
}
