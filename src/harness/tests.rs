use super::*;

#[tokio::test]
async fn session_snapshot_rolls_back_at_both_receipt_crash_windows() {
    use crate::admission::{Admission, Receipt, Request};
    for failure in [
        "INSERT ON session_events",
        "UPDATE OF pending ON request_nonces",
    ] {
        for with_items in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("store.db");
            let start = || {
                CodingHarness::new(
                    HarnessConfig {
                        state_path: Some(dir.path().join("state.json")),
                        memory_enabled: false,
                        ..HarnessConfig::default()
                    },
                    ToolRegistry::new(),
                    ToolContext::new(dir.path())
                        .unwrap()
                        .with_store_path(path.clone()),
                )
            };
            let harness = start();
            let session = harness.session_id().unwrap();
            let store = harness.store().unwrap();
            let mut state = HarnessState::blank(dir.path().display().to_string(), None);
            harness.persist_state(&mut state).await.unwrap();
            let before = store.load_session_scalar(&session).unwrap().unwrap();
            let meta = json!([]);
            let admit = |store: &crate::store::Store, owner: &str, fingerprint: &str| {
                let (id, text) = crate::items::address_message("equal words", &meta);
                let request = Request {
                    session: &session,
                    nonce: Some("n"),
                    fingerprint: Some(fingerprint),
                    owner,
                };
                let result = store
                    .admit_request(
                        &request,
                        true,
                        with_items.then_some((id.as_str(), &meta)),
                        1,
                    )
                    .unwrap();
                (
                    result,
                    if with_items {
                        text
                    } else {
                        "equal words".to_string()
                    },
                )
            };
            let apply = |h: &CodingHarness, state: &mut HarnessState, text| {
                h.apply_input(
                    state,
                    LoopInput::UserMessage(text).with_receipt(Receipt {
                        session: session.clone(),
                        nonce: "n".into(),
                    }),
                );
            };
            let (result, text) = admit(&store, "old", "same");
            assert_eq!(result, Admission::New);
            apply(&harness, &mut state, text);
            state.title = Some("uncommitted".into());
            store.with_connection(|c| c.execute_batch(&format!("CREATE TRIGGER crash BEFORE {failure} BEGIN SELECT RAISE(ABORT, 'crash window'); END;"))).unwrap();
            assert!(
                harness
                    .persist_state(&mut state)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("crash window")
            );
            drop(harness);
            drop(store);
            let harness = start();
            let store = harness.store().unwrap();
            store
                .with_connection(|c| c.execute_batch("DROP TRIGGER crash"))
                .unwrap();
            assert_eq!(
                store.load_session_scalar(&session).unwrap().unwrap(),
                before
            );
            let mut state = harness.load_from_store().await.unwrap().unwrap();
            assert!(state.events.is_empty() && state.messages.is_empty());
            assert_eq!(admit(&store, "new", "different").0, Admission::Conflict);
            let (result, text) = admit(&store, "new", "same");
            assert_eq!(result, Admission::New);
            apply(&harness, &mut state, text);
            harness.persist_state(&mut state).await.unwrap();
            drop(harness);
            drop(store);
            let store = crate::store::Store::open(&path).unwrap();
            assert_eq!(admit(&store, "third", "same").0, Admission::Replay);
            assert_eq!(admit(&store, "third", "different").0, Admission::Conflict);
            for table in ["session_events", "session_messages"] {
                let rows: (i64, i64) = store
                    .with_connection(|c| {
                        c.query_row(
                            &format!(
                                "SELECT count(*), max(ordinal) FROM {table} WHERE session_id=?1"
                            ),
                            [&session],
                            |r| Ok((r.get(0)?, r.get(1)?)),
                        )
                    })
                    .unwrap();
                assert_eq!(rows, (1, 0));
            }
        }
    }
}

/// Held updates are receipted by the save that holds the message showing them, or not at all.
#[tokio::test]
async fn a_failed_save_keeps_leads_updates_held_until_one_succeeds() {
    use crate::admission::{Admission, Receipt, Request};
    let lead = crate::lead::SESSION_ID;
    for failure in [
        "INSERT ON session_messages",
        "INSERT ON session_events",
        "INSERT ON message_deliveries",
        "UPDATE OF pending ON request_nonces",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.db");
        let start = || {
            CodingHarness::new(
                HarnessConfig {
                    state_path: Some(dir.path().join("state.json")),
                    memory_enabled: false,
                    ..HarnessConfig::default()
                },
                ToolRegistry::new(),
                ToolContext::new(dir.path())
                    .unwrap()
                    .with_store_path(path.clone())
                    .with_durable_session_id(lead),
            )
        };
        let harness = start();
        let store = harness.store().unwrap();
        let mut state = HarnessState::blank(dir.path().display().to_string(), None);
        harness.persist_state(&mut state).await.unwrap();
        let extra = serde_json::Map::from_iter([("kind".to_string(), json!("status"))]);
        let update = store
            .send_direct_message_typed(
                ("agent", "a"),
                ("agent", lead),
                "built one",
                "k",
                "2026-01-01T00:00:00Z",
                None,
                None,
                None,
                extra,
            )
            .unwrap();
        let send = async |h: &CodingHarness, state: &mut HarnessState, nonce: &str| {
            let request = Request {
                session: lead,
                nonce: Some(nonce),
                fingerprint: Some("same"),
                owner: "daemon",
            };
            let claimed = h.store().unwrap().admit_request(&request, true, None, 1);
            assert_eq!(claimed.unwrap(), Admission::New);
            let receipt = Receipt {
                session: lead.into(),
                nonce: nonce.into(),
            };
            let input = LoopInput::UserMessage("hello".into()).with_receipt(receipt);
            let (_, source) = input.unwrap_source();
            h.note_received(source.as_ref());
            let mut vars = LoopVars::default();
            h.accept_user_message_with_source(state, &mut vars, "hello".into(), source)
                .await;
        };
        let shown = |state: &HarnessState| -> usize {
            let texts = state.messages.iter().map(|m| match m {
                HarnessMessage::User { content, .. } => content.matches(">built one<").count(),
                _ => 0,
            });
            texts.sum()
        };
        let held = || store.held_lead_updates(50).unwrap().len();

        send(&harness, &mut state, "n1").await;
        assert_eq!(shown(&state), 1);
        store.with_connection(|c| c.execute_batch(&format!("CREATE TRIGGER crash BEFORE {failure} BEGIN SELECT RAISE(ABORT, 'crash window'); END;"))).unwrap();
        let error = harness.persist_state(&mut state).await.unwrap_err();
        assert!(error.to_string().contains("crash window"), "{failure}");
        assert_eq!(held(), 1, "{failure}");
        assert!(store.load_conversation_messages(lead).unwrap().is_empty());
        store
            .with_connection(|c| c.execute_batch("DROP TRIGGER crash"))
            .unwrap();

        // The message was lost with the process, so the next turn shows the update again.
        let harness = start();
        let mut state = harness.load_from_store().await.unwrap().unwrap();
        send(&harness, &mut state, "n2").await;
        assert_eq!(shown(&state), 1, "{failure}");
        harness.persist_state(&mut state).await.unwrap();
        assert_eq!(held(), 0, "{failure}");
        assert!(state.unsaved_updates.is_empty());
        let read = || {
            let marks = store.direct_deliveries(&[update.event_id.clone()]).unwrap();
            marks[&update.event_id].1.clone()
        };
        let first_read = read();
        assert!(first_read.is_some());

        // A restart after the good save shows it no more, and its receipt does not move.
        let harness = start();
        let mut state = harness.load_from_store().await.unwrap().unwrap();
        send(&harness, &mut state, "n3").await;
        harness.persist_state(&mut state).await.unwrap();
        assert_eq!(shown(&state), 1, "{failure}");
        assert_eq!(read(), first_read);
    }
}

/// A message counts as received once it is saved, whether it was used, queued or held.
#[tokio::test]
async fn a_client_message_is_settled_by_the_save_that_holds_it() {
    use crate::admission::{Admission, Receipt, Request};
    let dir = tempfile::tempdir().unwrap();
    let harness = CodingHarness::new(
        HarnessConfig {
            state_path: Some(dir.path().join("state.json")),
            memory_enabled: false,
            ..HarnessConfig::default()
        },
        ToolRegistry::new(),
        ToolContext::new(dir.path())
            .unwrap()
            .with_store_path(dir.path().join("store.db")),
    );
    let store = harness.store().unwrap();
    let mut state = HarnessState::blank(dir.path().display().to_string(), None);
    let claim = |nonce: &str| {
        let request = Request {
            session: "s1",
            nonce: Some(nonce),
            fingerprint: None,
            owner: &uuid::Uuid::new_v4().to_string(),
        };
        store.admit_request(&request, true, None, 1).unwrap()
    };
    let queued = |id: &str| {
        LoopInput::Queue(QueuedInput {
            id: id.into(),
            text: id.into(),
            source: None,
        })
    };
    let receipt = |nonce: &str| Receipt {
        session: "s1".into(),
        nonce: nonce.into(),
    };
    for (nonce, input) in [
        ("steer", LoopInput::UserMessage("words".into())),
        ("queue", queued("q1")),
    ] {
        assert_eq!(claim(nonce), Admission::New);
        let input = input.with_receipt(receipt(nonce));
        assert_eq!(claim(nonce), Admission::New, "not saved yet");
        harness.apply_input(&mut state, input);
        harness.persist_state(&mut state).await.unwrap();
        assert_eq!(claim(nonce), Admission::Replay);
    }
    assert!(state.queued_inputs[0].source.is_none());

    assert_eq!(claim("held"), Admission::New);
    let held = crate::drain::HeldInput::of(&queued("q2").with_receipt(receipt("held")));
    assert!(held.source.is_none());
    store
        .enqueue_drain_start("s1", &held, "2026-12-31T00:00:00Z")
        .unwrap();
    assert_eq!(claim("held"), Admission::Replay);
}

#[tokio::test]
async fn resume_disarms_the_old_approval_without_dequeueing_a_self_wake() {
    let dir = tempfile::tempdir().unwrap();
    let harness = CodingHarness::new(
        HarnessConfig {
            state_path: Some(dir.path().join("state.json")),
            memory_enabled: false,
            ..HarnessConfig::default()
        },
        ToolRegistry::new(),
        ToolContext::new(dir.path())
            .unwrap()
            .with_store_path(dir.path().join("store.db")),
    );
    let mut state = HarnessState::blank(dir.path().display().to_string(), None);
    state.status = HarnessStatus::WaitingForInput;
    state.why = Some(StatusWhy::Approval);
    state.events.push(HarnessEvent::ApprovalRequest {
        tool_name: "bash".into(),
        summary: "fixture".into(),
        index: 1,
        total: 1,
        title: None,
        reason: None,
        rule: None,
        command: None,
    });
    state.queued_inputs.push(QueuedInput {
        id: "wake:test".into(),
        text: "<wake wake_id=\"test\"/>".into(),
        source: None,
    });
    let mut question_state = state.clone();
    question_state.why = Some(StatusWhy::Question);
    question_state.pending_question = Some(serde_json::json!({"questions": []}));
    let state = harness
        .resume_loaded_state(state, "fixture".into(), None)
        .await
        .unwrap();
    assert_eq!(state.status, HarnessStatus::Idle);
    assert_eq!(state.why, Some(StatusWhy::Restarted));
    assert!(!CodingHarness::has_pending_approval_event(&state));
    assert_eq!(state.queued_inputs.len(), 1);
    let stored = harness.store().unwrap();
    let row = stored
        .get_session_row(&harness.session_id().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(row.status, "idle");
    let state = harness
        .resume_loaded_state(question_state, "fixture".into(), None)
        .await
        .unwrap();
    assert_eq!(state.status, HarnessStatus::WaitingForInput);
    assert_eq!(state.why, Some(StatusWhy::Question));
    assert!(state.pending_question.is_some());
    assert_eq!(state.queued_inputs.len(), 1);
}

#[tokio::test]
async fn tool_persistence_updates_store_without_activity_signal() {
    let dir = tempfile::tempdir().unwrap();
    let harness = CodingHarness::new(
        HarnessConfig {
            state_path: Some(dir.path().join("state.json")),
            memory_enabled: false,
            ..HarnessConfig::default()
        },
        ToolRegistry::new(),
        ToolContext::new(dir.path())
            .unwrap()
            .with_store_path(dir.path().join("store.db")),
    );
    let mut events = crate::session::subscribe_device_events();
    let mut state = harness
        .load_or_initialize_state(Some("test".into()))
        .await
        .unwrap();
    let id = harness.session_id().unwrap();
    let store = harness.store().unwrap();
    store.set_session_last_active(&id, 123).unwrap();
    let before = state.updated_at.clone();
    state.events.push(HarnessEvent::ToolResult {
        tool_name: "bash".into(),
        result: serde_json::json!({"stdout": "ok"}),
    });
    harness.persist_state(&mut state).await.unwrap();
    let row = store.get_session_row(&id).unwrap().unwrap();
    assert_eq!(row.status, "running");
    assert_eq!(row.updated_at, state.updated_at);
    assert_ne!(state.updated_at, before);
    assert_eq!(row.last_active, Some(123));
    assert_eq!(store.load_conversation_events(&id).unwrap(), state.events);
    crate::harness::state::transition(
        &mut state,
        HarnessStatus::Idle,
        Some(crate::harness::state::StatusWhy::Reported),
    );
    harness.persist_state(&mut state).await.unwrap();
    let mut kinds = Vec::new();
    while let Ok(event) = events.try_recv() {
        if event["session"] == id {
            kinds.push(event["kind"].as_str().unwrap().to_string());
        }
    }
    assert_eq!(kinds, ["running", "done"]);
    assert_eq!(store.get_session_row(&id).unwrap().unwrap().status, "idle");
    let moves = store.session_transitions(&id, 10).unwrap();
    assert_eq!(moves.last().map(|m| m.1.as_str()), Some("idle"));
}

#[tokio::test]
async fn turn_end_persists_the_cleared_human_wait() {
    let dir = tempfile::tempdir().unwrap();
    let harness = CodingHarness::new(
        HarnessConfig {
            state_path: Some(dir.path().join("state.json")),
            memory_enabled: false,
            ..HarnessConfig::default()
        },
        ToolRegistry::new(),
        ToolContext::new(dir.path())
            .unwrap()
            .with_store_path(dir.path().join("store.db")),
    );
    let mut state = harness
        .load_or_initialize_state(Some("test".into()))
        .await
        .unwrap();
    let id = harness.session_id().unwrap();
    let store = harness.store().unwrap();
    state.status = HarnessStatus::Running;
    harness.persist_state(&mut state).await.unwrap();

    state.human_waiting.push(HumanWait {
        thread_id: "direct:agent:a|human:local".into(),
        since: "s".into(),
        steered: true,
    });
    state.events.push(HarnessEvent::AssistantText {
        text: "Done.".into(),
        quiet: false,
    });
    state.status = HarnessStatus::Idle;
    harness.persist_state(&mut state).await.unwrap();

    assert!(state.human_waiting.is_empty(), "the relay clears the wait");
    let scalar = store.load_session_scalar(&id).unwrap().unwrap();
    let saved = crate::harness::state_from_scalar(&scalar, Vec::new(), Vec::new()).unwrap();
    assert!(
        saved.human_waiting.is_empty(),
        "the persisted state must not keep a wait the turn already answered"
    );
}

#[test]
fn transitions_record_once_and_legacy_statuses_read_as_idle_with_why() {
    use crate::harness::state::{StatusWhy, transition};
    let mut state = HarnessState::default();
    assert!(transition(&mut state, HarnessStatus::Running, None));
    assert!(!transition(&mut state, HarnessStatus::Running, None));
    assert!(transition(
        &mut state,
        HarnessStatus::Failed,
        Some(StatusWhy::GaveUp)
    ));
    assert_eq!(state.transitions.len(), 2);
    assert_eq!(state.transitions[1].from, HarnessStatus::Running);
    let mut scalar = serde_json::to_value(&state).unwrap();
    scalar["status"] = "completed".into();
    scalar.as_object_mut().unwrap().remove("why");
    let loaded =
        crate::harness::state_from_scalar(&scalar.to_string(), Vec::new(), Vec::new()).unwrap();
    assert_eq!(loaded.status, HarnessStatus::Idle);
    assert_eq!(loaded.why, Some(StatusWhy::Reported));
    assert!(loaded.transitions.is_empty());
}

#[cfg(test)]
mod assistant_dedup_tests {
    use super::*;
    use crate::llm::ToolCallRecord;

    fn empty_state() -> HarnessState {
        HarnessState {
            version: 1,
            status: HarnessStatus::Idle,
            why: None,
            transitions: Vec::new(),
            unsent: Vec::new(),
            unsaved_updates: Vec::new(),
            created_at: "t".into(),
            updated_at: "t".into(),
            workspace: "/tmp".into(),
            title: None,
            compacting: false,
            turn_started_at: None,
            compacting_started_at: None,
            watches: Vec::new(),
            messages: Vec::new(),
            events: Vec::new(),
            iterations: 0,
            final_text: None,
            lanes: Vec::new(),
            pending_question: None,
            approval_mode: ApprovalMode::Auto,
            allow_rules: Vec::new(),
            total_tokens: 0,
            prompt_tokens: 0,
            completion_tokens: 0,
            last_prompt_tokens: 0,
            cache_read_tokens: 0,
            checkpoints: Vec::new(),
            rate_limit: None,
            context_window: 10_000,
            queued_inputs: Vec::new(),
            human_waiting: Vec::new(),
            plan: Vec::new(),
            history_rewritten: false,
            events_rewritten: false,
            compactions: 0,
            reflected_events: None,
        }
    }

    #[test]
    fn state_without_human_waiting_loads_and_round_trips() {
        let mut state = empty_state();
        let json = serde_json::to_value(&state).unwrap();
        assert!(json.get("human_waiting").is_none());
        let loaded: HarnessState = serde_json::from_value(json).unwrap();
        assert!(loaded.human_waiting.is_empty());
        state.human_waiting.push(HumanWait {
            thread_id: "t".into(),
            since: "s".into(),
            steered: true,
        });
        let back: HarnessState =
            serde_json::from_value(serde_json::to_value(&state).unwrap()).unwrap();
        assert_eq!(back.human_waiting, state.human_waiting);
    }

    fn assistant_texts(state: &HarnessState) -> Vec<&str> {
        state
            .events
            .iter()
            .filter_map(|e| match e {
                HarnessEvent::AssistantText { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn restated_status_is_not_shown_twice() {
        let mut state = empty_state();
        let first = "I'll inspect the hydrate path, keep loading until the first snapshot, then format worker reports.";
        // Narration (with tool calls) goes through the redundancy filter.
        let calls = || {
            Some(vec![ToolCallRecord {
                id: "c".into(),
                name: "read_file".into(),
                arguments: json!({}),
                signature: None,
                origin_model: None,
            }])
        };
        record_assistant_text(&mut state, first.into(), calls());
        record_assistant_text(
            &mut state,
            "I'll inspect the hydrate path, keep loading until the first snapshot.".into(),
            calls(),
        );
        record_assistant_text(
            &mut state,
            "I'll keep going on the MC chat: hide the terminal, make the list row distinct, add a dispatched-task list.".into(),
            calls(),
        );
        record_assistant_text(
            &mut state,
            "I'll keep going on the MC chat: distinct list row, hide terminal, dispatched-task list, and tool/handoff rows that only expand when they have something to show.".into(),
            calls(),
        );
        record_assistant_text(&mut state, "Fresh direction now.".into(), calls());
        assert_eq!(
            assistant_texts(&state),
            vec![
                first,
                "I'll keep going on the MC chat: hide the terminal, make the list row distinct, add a dispatched-task list.",
                "Fresh direction now.",
            ]
        );
        // The model keeps its own words in its history even when the UI skips
        // a near-duplicate; only the visible event is deduplicated.
        assert_eq!(state.messages.len(), 5);
        let empty = state
            .messages
            .iter()
            .filter_map(|m| match m {
                HarnessMessage::Assistant { content, .. } => Some(content.is_empty()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(empty, vec![false; 5]);
    }

    #[test]
    fn terminal_text_always_records_even_if_near_duplicate() {
        // A turn-final reply (no tool calls) is the actual answer — it must
        // land in events and messages even when it repeats prior narration.
        let mut state = empty_state();
        let calls = || {
            Some(vec![ToolCallRecord {
                id: "c".into(),
                name: "bash".into(),
                arguments: json!({}),
                signature: None,
                origin_model: None,
            }])
        };
        record_assistant_text(
            &mut state,
            "Scheduled goal finished: nightly review complete.".into(),
            calls(),
        );
        // Terminal reply, near-duplicate of the narration above.
        record_assistant_text(
            &mut state,
            "Scheduled goal finished: nightly review complete.".into(),
            None,
        );
        assert_eq!(
            assistant_texts(&state),
            vec![
                "Scheduled goal finished: nightly review complete.",
                "Scheduled goal finished: nightly review complete.",
            ]
        );
        assert_eq!(state.messages.len(), 2);
        match &state.messages[1] {
            HarnessMessage::Assistant {
                content,
                tool_calls,
            } => {
                assert_eq!(content, "Scheduled goal finished: nightly review complete.");
                assert!(tool_calls.is_empty());
            }
            other => panic!("expected terminal assistant turn, got {other:?}"),
        }
    }

    #[test]
    fn redundant_prose_still_stores_tool_calls() {
        let mut state = empty_state();
        record_assistant_text(&mut state, "Checking the hydrate path now.".into(), None);
        record_assistant_text(
            &mut state,
            "Checking the hydrate path now.".into(),
            Some(vec![ToolCallRecord {
                id: "c1".into(),
                name: "list_sessions".into(),
                arguments: json!({}),
                signature: None,
                origin_model: None,
            }]),
        );
        assert_eq!(
            assistant_texts(&state),
            vec!["Checking the hydrate path now."]
        );
        match &state.messages[1] {
            HarnessMessage::Assistant {
                content,
                tool_calls,
            } => {
                assert_eq!(content, "Checking the hydrate path now.");
                assert_eq!(tool_calls.len(), 1);
                assert_eq!(tool_calls[0].name, "list_sessions");
            }
            other => panic!("expected assistant tool turn, got {other:?}"),
        }
    }
}

#[cfg(test)]
mod notice_tests {
    use super::*;

    fn harness() -> CodingHarness {
        CodingHarness::new(
            HarnessConfig::default(),
            ToolRegistry::new(),
            ToolContext::new(std::env::temp_dir()).expect("ctx"),
        )
    }

    fn dispatched(body: &str) -> HarnessEvent {
        HarnessEvent::TaskDispatched {
            task_id: "t1".into(),
            title: body.into(),
            session_id: "s1".into(),
            by: "You".into(),
        }
    }

    /// A notice also enters the model's context, so a resumed loop knows what
    /// happened while it was not looking.
    #[test]
    fn a_recorded_notice_enters_the_transcript_and_the_context() {
        let harness = harness();
        let mut state = HarnessState::blank("/tmp", None);

        harness.record_notice(&mut state, dispatched("do the thing"));

        assert_eq!(state.events.len(), 1);
        assert_eq!(state.messages.len(), 1);
        match &state.messages[0] {
            HarnessMessage::User { content, .. } => {
                assert_eq!(
                    crate::envelope::attr(content, "by").as_deref(),
                    Some("You"),
                    "got {content:?}"
                );
                assert!(content.contains("do the thing"), "got {content:?}");
                assert!(
                    content.contains("Do not dispatch it again"),
                    "a resumed loop must know not to re-dispatch: {content:?}"
                );
            }
            other => panic!("expected a user notice, got {other:?}"),
        }
    }

    #[test]
    fn unanswered_tool_events_are_repaired_with_interrupted_status() {
        let mut events = vec![
            HarnessEvent::AssistantText {
                text: "Running a shell command to check status".to_string(),
                quiet: false,
            },
            HarnessEvent::ToolCall {
                tool_name: "bash".to_string(),
                arguments: serde_json::json!({"command": "sleep 10"}),
            },
        ];

        repair_unanswered_tool_events(&mut events, 0);

        assert_eq!(events.len(), 3);
        assert!(matches!(
            &events[0],
            HarnessEvent::AssistantText { text, .. } if text == "Running a shell command to check status"
        ));
        assert!(matches!(
            &events[1],
            HarnessEvent::ToolCall { tool_name, .. } if tool_name == "bash"
        ));
        match &events[2] {
            HarnessEvent::ToolResult { tool_name, result } => {
                assert_eq!(tool_name, "bash");
                assert_eq!(result.get("status").and_then(|v| v.as_str()), Some("error"));
                let err_code = result
                    .get("error")
                    .and_then(|e| e.get("code"))
                    .and_then(|c| c.as_str());
                assert_eq!(err_code, Some("interrupted"));
            }
            other => panic!("expected ToolResult, got {other:?}"),
        }

        // Running repair again should be a no-op since it's now answered.
        repair_unanswered_tool_events(&mut events, 0);
        assert_eq!(events.len(), 3);
    }

    #[test]
    fn already_answered_tool_events_are_not_duplicated() {
        let mut events = vec![
            HarnessEvent::ToolCall {
                tool_name: "read_file".to_string(),
                arguments: serde_json::json!({"path": "file.txt"}),
            },
            HarnessEvent::ToolResult {
                tool_name: "read_file".to_string(),
                result: serde_json::json!({"status": "ok"}),
            },
            HarnessEvent::ToolCall {
                tool_name: "bash".to_string(),
                arguments: serde_json::json!({"command": "cargo test"}),
            },
        ];

        repair_unanswered_tool_events(&mut events, 0);

        // read_file was already answered; only bash should receive a synthetic result.
        assert_eq!(events.len(), 4);
        match &events[3] {
            HarnessEvent::ToolResult { tool_name, result } => {
                assert_eq!(tool_name, "bash");
                assert_eq!(
                    result
                        .get("error")
                        .and_then(|e| e.get("code"))
                        .and_then(|c| c.as_str()),
                    Some("interrupted")
                );
            }
            other => panic!("expected ToolResult for bash, got {other:?}"),
        }
    }
}

#[cfg(test)]
mod dedup_and_stuck_edit_tests {
    use super::*;

    #[test]
    fn test_mutating_tool_set() {
        assert!(MUTATING_TOOLS.contains(&"change_files"));
        assert!(MUTATING_TOOLS.contains(&"bash"));
    }

    #[test]
    fn test_stuck_edit_signal_rendering() {
        let signal = RuntimeSignal::StuckEdit {
            path: "src/main.rs".to_string(),
            count: 2,
        };
        let rendered = signal.message();
        assert!(rendered.contains("Your changes to `src/main.rs` have failed 2 times in a row"));
        assert!(rendered.contains("rg -n"));
    }

    #[test]
    fn test_tool_context_is_file_unchanged() {
        let temp = tempfile::tempdir().unwrap();
        let ctx = ToolContext::new(temp.path()).unwrap();
        let file_path = temp.path().join("code.rs");

        // Untracked file
        std::fs::write(&file_path, "fn main() {}\n").unwrap();
        assert!(!ctx.is_file_unchanged(&file_path));

        // Marked read
        ctx.mark_read(&file_path);
        assert!(ctx.is_file_unchanged(&file_path));

        // Modified externally / by shell
        std::fs::write(&file_path, "fn main() { println!(\"modified\"); }\n").unwrap();
        assert!(!ctx.is_file_unchanged(&file_path));

        // Marked change
        ctx.record_change(&file_path);
        assert!(ctx.is_file_unchanged(&file_path));
    }
}

#[cfg(test)]
mod empty_reply_tests {
    use super::*;

    fn input(text: &str) -> HarnessEvent {
        HarnessEvent::UserInput { text: text.into() }
    }

    fn speak(status: &str) -> HarnessEvent {
        HarnessEvent::ToolResult {
            tool_name: "speak".into(),
            result: serde_json::json!({"schema_version": 1, "status": status}),
        }
    }

    #[test]
    fn silent_lead_ambient_turn_is_not_reprompted() {
        let events = [input(
            "<ambient_turn mode=\"active\" ids=\"x\" parts=\"1\">Okay.</ambient_turn>",
        )];
        assert!(!empty_turn_needs_reply(&events, true));
        let board = [input(
            "<coordination_board_message thread_id=\"task:1\">\n<body>claimed</body>\n</coordination_board_message>",
        )];
        assert!(!empty_turn_needs_reply(&board, true));
        let steered = [HarnessEvent::Steer {
            text: steer_message("<mission_task_report task_id=\"1\"/>"),
        }];
        assert!(!empty_turn_needs_reply(&steered, true));
    }

    #[test]
    fn a_successful_speak_counts_as_a_reply() {
        let events = [input("can you check the build?"), speak("success")];
        assert!(!empty_turn_needs_reply(&events, true));
        let failed = [input("can you check the build?"), speak("error")];
        assert!(empty_turn_needs_reply(&failed, true));
        let stale = [speak("success"), input("and the tests?")];
        assert!(empty_turn_needs_reply(&stale, true));
    }

    #[test]
    fn a_normal_chat_empty_turn_still_reprompts() {
        let typed = [input("what changed?")];
        assert!(empty_turn_needs_reply(&typed, false));
        assert!(empty_turn_needs_reply(&typed, true));
        let ambient_elsewhere = [
            input("<ambient_turn mode=\"active\">Okay.</ambient_turn>"),
            speak("success"),
        ];
        assert!(empty_turn_needs_reply(&ambient_elsewhere, false));
        let replied = [
            input("what changed?"),
            HarnessEvent::AssistantText {
                text: "Nothing.".into(),
                quiet: false,
            },
        ];
        assert!(!empty_turn_needs_reply(&replied, false));
    }
}

#[cfg(test)]
mod presence_event_tests {
    use super::*;
    use crate::llm::ModelOutput;

    struct Scripted(std::collections::VecDeque<ModelOutput>);

    #[async_trait::async_trait]
    impl AgentModel for Scripted {
        async fn generate(
            &mut self,
            _messages: &[HarnessMessage],
            _tools: &[NativeToolDefinition],
            _force_tool: bool,
            _sink: Option<StreamHandle>,
        ) -> Result<ModelOutput, ToolError> {
            Ok(self.0.pop_front().expect("scripted model ran out"))
        }
    }

    #[tokio::test]
    async fn tool_run_publishes_presence_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let harness = CodingHarness::new(
            HarnessConfig {
                state_path: Some(dir.path().join("state.json")),
                memory_enabled: false,
                ..HarnessConfig::default()
            },
            ToolRegistry::new(),
            ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(dir.path().join("store.db")),
        );
        let id = harness.session_id().unwrap();
        let mut events = crate::session::subscribe_device_events();
        let mut model = Scripted(
            [
                ModelOutput {
                    calls: vec![GeneratedToolCall {
                        tool_name: "bash".into(),
                        arguments: json!({"command": "ls -la"}),
                        id: Some("c1".into()),
                        origin_model: None,
                        signature: None,
                    }],
                    ..Default::default()
                },
                ModelOutput {
                    content_text: Some("done".into()),
                    ..Default::default()
                },
            ]
            .into(),
        );
        let (tx, rx) = mpsc::unbounded_channel();
        let mut seen = Vec::new();
        let watch = async {
            while let Ok(event) = events.recv().await {
                if event["session"] == id && event["kind"] == "agent_presence" {
                    let state = event["state"].as_str().unwrap().to_string();
                    if state == "tool" {
                        assert_eq!(event["detail"], "ls");
                    }
                    let done = state == "idle";
                    seen.push(state);
                    if done {
                        break;
                    }
                }
            }
            drop(tx);
        };
        let run = harness.run_interactive(&mut model, Some("list files".into()), rx, None, None);
        let (ran, _) =
            tokio::time::timeout(Duration::from_secs(20), async { tokio::join!(run, watch) })
                .await
                .expect("run finished");
        ran.unwrap();
        assert_eq!(seen, ["thinking", "tool", "thinking", "typing", "idle"]);
    }
}

#[cfg(test)]
mod steer_and_interrupt_tests {
    use super::*;
    use crate::llm::ModelOutput;
    use crate::tools::{Tool, ToolError, ToolResult};
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};
    use tokio::sync::Notify;

    struct ScriptedModel {
        outputs: Mutex<VecDeque<ModelOutput>>,
        seen_messages: Arc<Mutex<Vec<Vec<HarnessMessage>>>>,
    }

    #[async_trait::async_trait]
    impl AgentModel for ScriptedModel {
        async fn generate(
            &mut self,
            messages: &[HarnessMessage],
            _tools: &[NativeToolDefinition],
            _force_tool: bool,
            _sink: Option<StreamHandle>,
        ) -> Result<ModelOutput, ToolError> {
            self.seen_messages.lock().unwrap().push(messages.to_vec());
            Ok(self
                .outputs
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| ModelOutput {
                    content_text: Some("done".into()),
                    ..ModelOutput::default()
                }))
        }
    }

    struct GateTool {
        name: &'static str,
        started: Arc<Notify>,
        release: Option<Arc<Notify>>,
    }

    #[async_trait::async_trait]
    impl Tool for GateTool {
        fn definition(&self) -> NativeToolDefinition {
            NativeToolDefinition {
                name: self.name.into(),
                description: "test gate tool".into(),
                input_schema: serde_json::json!({"type": "object", "properties": {}}),
            }
        }

        async fn execute(
            &self,
            _ctx: &ToolContext,
            _arguments: serde_json::Value,
        ) -> Result<ToolResult, ToolError> {
            self.started.notify_one();
            match &self.release {
                Some(release) => {
                    release.notified().await;
                    Ok(ToolResult::success(serde_json::json!({"ok": true})))
                }
                None => {
                    std::future::pending::<()>().await;
                    unreachable!()
                }
            }
        }
    }

    fn tool_call_output(name: &str, id: &str) -> ModelOutput {
        ModelOutput {
            calls: vec![GeneratedToolCall {
                tool_name: name.into(),
                arguments: serde_json::json!({}),
                id: Some(id.into()),
                signature: None,
                origin_model: None,
            }],
            ..ModelOutput::default()
        }
    }

    fn text_output(text: &str) -> ModelOutput {
        ModelOutput {
            content_text: Some(text.into()),
            ..ModelOutput::default()
        }
    }

    async fn wait_for_idle_final(store: &crate::store::Store, session_id: &str) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(row) = store.get_session_row(session_id).ok().flatten()
                    && row.status == "idle"
                {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("session reached idle");
    }

    #[tokio::test]
    async fn timed_self_wakes_behind_manual_approval_admit_once_and_skip_cancelled() {
        let dir = tempfile::tempdir().unwrap();
        let mut tools = ToolRegistry::new();
        tools.insert(GateTool {
            name: "bash",
            started: Arc::new(Notify::new()),
            release: None,
        });
        let harness = Arc::new(CodingHarness::new(
            HarnessConfig {
                state_path: Some(dir.path().join("state.json")),
                memory_enabled: false,
                manual_approval: true,
                ..HarnessConfig::default()
            },
            tools,
            ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(dir.path().join("store.db")),
        ));
        let session = harness.session_id().unwrap();
        let store = harness.store().unwrap();
        let now = "2026-12-18T12:00:00Z";
        let stage = |note| {
            let f = store
                .schedule_followup(&session, None, now, note, now)
                .unwrap();
            assert!(store.attempt_followup(&f.id, now, || Ok(())).unwrap());
            QueuedInput {
                id: format!("wake:{}", f.id),
                text: crate::envelope::Envelope::new("wake")
                    .attr("wake_id", &f.id)
                    .child("wake_note", note)
                    .render(),
                source: None,
            }
        };
        let cancelled = stage("must not run");
        let valid = stage("check once");
        let cancelled_id = crate::coordination::followups::wake_id(&cancelled.text).unwrap();
        let valid_id = crate::coordination::followups::wake_id(&valid.text).unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut model = ScriptedModel {
            outputs: Mutex::new(VecDeque::from([
                tool_call_output("bash", "c1"),
                text_output("First turn completed."),
                text_output("Wake handled."),
            ])),
            seen_messages: seen.clone(),
        };
        let (tx, rx) = mpsc::unbounded_channel();
        let run = tokio::spawn(async move {
            harness
                .run_interactive(&mut model, Some("ask me to approve".into()), rx, None, None)
                .await
                .unwrap()
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if store
                    .get_session_row(&session)
                    .unwrap()
                    .is_some_and(|row| row.status == "waiting_for_input")
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("approval remains open");
        for item in [cancelled.clone(), valid.clone(), valid.clone()] {
            tx.send(LoopInput::Queue(item)).unwrap();
        }
        assert!(store.cancel_followup(&session, &cancelled_id).unwrap());
        assert!(store.followup_receivable(&session, &valid_id).unwrap());
        tx.send(LoopInput::Deny).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if !store.followup_receivable(&session, &valid_id).unwrap() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the valid wake got a durable receipt");
        wait_for_idle_final(&store, &session).await;
        drop(tx);
        let state = run.await.unwrap();
        let wake_events = state
            .events
            .iter()
            .filter_map(|event| match event {
                HarnessEvent::UserInput { text } | HarnessEvent::Steer { text }
                    if crate::envelope::is(text, "wake") =>
                {
                    Some(text.as_str())
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(wake_events, [valid.text.as_str()]);
        let calls = seen.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert!(
            !calls[1].iter().any(
                |m| matches!(m, HarnessMessage::User { content, .. } if content == &valid.text)
            )
        );
        assert!(
            calls[2].iter().any(
                |m| matches!(m, HarnessMessage::User { content, .. } if content == &valid.text)
            )
        );
    }

    #[tokio::test]
    async fn amended_checklist_reaches_the_working_model_before_its_next_step_once() {
        use crate::coordination::{
            HandoffMode, Task,
            checklist::{Actor, Change},
            checklist_notice,
        };
        let dir = tempfile::tempdir().unwrap();
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mut tools = ToolRegistry::new();
        tools.insert(GateTool {
            name: "bash",
            started: started.clone(),
            release: Some(release.clone()),
        });
        let harness = Arc::new(CodingHarness::new(
            HarnessConfig {
                state_path: Some(dir.path().join("state.json")),
                memory_enabled: false,
                ..HarnessConfig::default()
            },
            tools,
            ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(dir.path().join("store.db")),
        ));
        let session = harness.session_id().unwrap();
        let store = harness.store().unwrap();
        let now = "2026-12-01T00:00:00Z";
        let task = Task::dispatched_to(
            "t".into(),
            session.clone(),
            "Build".into(),
            "Change".into(),
            vec![],
            HandoffMode::Resume,
            "agent",
            "desk",
            now.into(),
        );
        store.create_task(&task).unwrap();
        store.claim_task_for_dispatch(&task.id, now).unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut model = ScriptedModel {
            outputs: Mutex::new(VecDeque::from([
                tool_call_output("bash", "c1"),
                text_output("Revision handled."),
            ])),
            seen_messages: seen.clone(),
        };
        let (tx, rx) = mpsc::unbounded_channel();
        let join = tokio::spawn(async move {
            harness
                .run_interactive(&mut model, Some("start work".into()), rx, None, None)
                .await
                .unwrap()
        });
        started.notified().await;
        let (list, _) = store
            .checklist_call(
                &task.id,
                Actor::Desk("desk"),
                Some(0),
                Some(Change::Add("Use the staging branch".into())),
                now,
            )
            .unwrap();
        let event = store
            .list_pending_direct_deliveries(10, "9999")
            .unwrap()
            .into_iter()
            .find(|p| p.event.payload["notice"] == checklist_notice::TAG)
            .unwrap()
            .event;
        let envelope = checklist_notice::envelope(
            &task.id,
            &event.event_id,
            list.revision,
            event.payload["body"].as_str().unwrap(),
            &list.brief(),
            false,
        );
        let item = QueuedInput {
            id: format!("checklist:{}", event.event_id),
            text: envelope.clone(),
            source: None,
        };
        // A redelivery selected before the first durable receipt must not create
        // another turn or allow a worker to miss the changed scope mid-run.
        tx.send(LoopInput::Queue(item.clone())).unwrap();
        tx.send(LoopInput::Queue(item)).unwrap();
        tokio::task::yield_now().await;
        release.notify_one();
        wait_for_idle_final(&store, &session).await;
        drop(tx);
        let state = join.await.unwrap();
        assert!(
            !store
                .checklist_notice_current(&session, &event.event_id)
                .unwrap()
        );
        assert_eq!(
            state
                .events
                .iter()
                .filter(|e| matches!(e,HarnessEvent::Steer{text} if text==&envelope))
                .count(),
            1
        );
        let calls = seen.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert!(calls[1].iter().any(|m|matches!(m,HarnessMessage::User{content,..} if content.contains("Use the staging branch"))));
    }

    #[tokio::test]
    async fn mid_tool_user_message_steers_before_next_model_call() {
        let dir = tempfile::tempdir().unwrap();
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mut tools = ToolRegistry::new();
        tools.insert(GateTool {
            name: "bash",
            started: started.clone(),
            release: Some(release.clone()),
        });
        let harness = Arc::new(CodingHarness::new(
            HarnessConfig {
                state_path: Some(dir.path().join("state.json")),
                memory_enabled: false,
                ..HarnessConfig::default()
            },
            tools,
            ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(dir.path().join("store.db")),
        ));
        let session_id = harness.session_id().unwrap();
        let store = harness.store().unwrap();

        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut model = ScriptedModel {
            outputs: Mutex::new(VecDeque::from([
                tool_call_output("bash", "c1"),
                text_output("Switched to sqlite."),
            ])),
            seen_messages: seen.clone(),
        };
        let (tx, rx) = mpsc::unbounded_channel();
        let run_harness = harness.clone();
        let join = tokio::spawn(async move {
            run_harness
                .run_interactive(&mut model, Some("start migration".into()), rx, None, None)
                .await
                .unwrap()
        });

        started.notified().await;
        tx.send(LoopInput::UserMessage("use sqlite instead".into()))
            .unwrap();
        tokio::task::yield_now().await;
        release.notify_one();

        wait_for_idle_final(&store, &session_id).await;
        drop(tx);
        let state = join.await.unwrap();

        let steer_pos = state
            .events
            .iter()
            .position(|e| matches!(e, HarnessEvent::Steer { text } if text == "use sqlite instead"))
            .expect("HarnessEvent::Steer recorded");
        let final_pos = state
            .events
            .iter()
            .position(|e| matches!(e, HarnessEvent::AssistantText { text, .. } if text == "Switched to sqlite."))
            .expect("final reply recorded");
        assert!(steer_pos < final_pos, "steer precedes second model reply");

        let calls = seen.lock().unwrap();
        assert_eq!(calls.len(), 2, "two model calls expected");
        assert!(
            calls[1].iter().any(|m| matches!(
                m,
                HarnessMessage::User { content, .. } if content == &steer_message("use sqlite instead")
            )),
            "second model call saw steered User message: {:?}",
            calls[1]
        );
    }

    #[tokio::test]
    async fn colleague_envelope_mid_tool_steers_without_user_framing_and_leaves_no_queue() {
        let dir = tempfile::tempdir().unwrap();
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mut tools = ToolRegistry::new();
        tools.insert(GateTool {
            name: "bash",
            started: started.clone(),
            release: Some(release.clone()),
        });
        let harness = Arc::new(CodingHarness::new(
            HarnessConfig {
                state_path: Some(dir.path().join("state.json")),
                memory_enabled: false,
                ..HarnessConfig::default()
            },
            tools,
            ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(dir.path().join("store.db")),
        ));
        let session_id = harness.session_id().unwrap();
        let store = harness.store().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut model = ScriptedModel {
            outputs: Mutex::new(VecDeque::from([
                tool_call_output("bash", "c1"),
                text_output("Noted."),
            ])),
            seen_messages: seen.clone(),
        };
        let (tx, rx) = mpsc::unbounded_channel();
        let run_harness = harness.clone();
        let join = tokio::spawn(async move {
            run_harness
                .run_interactive(&mut model, Some("start migration".into()), rx, None, None)
                .await
                .unwrap()
        });

        let envelope = "<direct_message from=\"agent:peer\">\n<note>steer: a colleague wrote while you were working; weigh it at your very next step and reply only if it needs one.</note>\n<body>status update</body>\n</direct_message>";
        started.notified().await;
        tx.send(LoopInput::UserMessage(envelope.into())).unwrap();
        tokio::task::yield_now().await;
        release.notify_one();

        wait_for_idle_final(&store, &session_id).await;
        drop(tx);
        let state = join.await.unwrap();

        assert!(state.queued_inputs.is_empty());
        assert!(
            state
                .events
                .iter()
                .any(|e| matches!(e, HarnessEvent::Steer { text } if text == envelope))
        );
        let calls = seen.lock().unwrap();
        assert_eq!(calls.len(), 2, "the envelope landed within one step");
        assert!(
            calls[1].iter().any(|m| matches!(
                m,
                HarnessMessage::User { content, .. }
                    if content == envelope && !content.contains("The user sent this")
            )),
            "{:?}",
            calls[1]
        );
    }

    #[tokio::test]
    async fn interrupt_then_user_message_ends_step_and_runs_message_next() {
        let dir = tempfile::tempdir().unwrap();
        let started = Arc::new(Notify::new());
        let mut tools = ToolRegistry::new();
        tools.insert(GateTool {
            name: "bash",
            started: started.clone(),
            release: None,
        });
        let harness = Arc::new(CodingHarness::new(
            HarnessConfig {
                state_path: Some(dir.path().join("state.json")),
                memory_enabled: false,
                ..HarnessConfig::default()
            },
            tools,
            ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(dir.path().join("store.db")),
        ));
        let session_id = harness.session_id().unwrap();
        let store = harness.store().unwrap();

        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut model = ScriptedModel {
            outputs: Mutex::new(VecDeque::from([
                tool_call_output("bash", "c1"),
                text_output("Stopped at hang; deploy not started."),
            ])),
            seen_messages: seen.clone(),
        };
        let (tx, rx) = mpsc::unbounded_channel();
        let run_harness = harness.clone();
        let join = tokio::spawn(async move {
            run_harness
                .run_interactive(&mut model, Some("deploy staging".into()), rx, None, None)
                .await
                .unwrap()
        });

        started.notified().await;
        tx.send(LoopInput::Interrupt).unwrap();
        tx.send(LoopInput::UserMessage("stop: hold the deploy".into()))
            .unwrap();

        wait_for_idle_final(&store, &session_id).await;
        drop(tx);
        let state = join.await.unwrap();

        assert!(
            state.events.iter().any(|e| matches!(
                e,
                HarnessEvent::SystemDecision { step, .. } if step == "interrupted"
            )),
            "running step was interrupted: {:?}",
            state.events
        );
        assert!(
            state.events.iter().any(|e| matches!(
                e,
                HarnessEvent::UserInput { text } if text == "stop: hold the deploy"
            )),
            "follow-up message became the next UserInput: {:?}",
            state.events
        );

        let calls = seen.lock().unwrap();
        assert_eq!(calls.len(), 2, "two model calls expected");
        assert!(
            calls[1].iter().any(|m| matches!(
                m,
                HarnessMessage::User { content, .. } if content == "stop: hold the deploy"
            )),
            "second model call received stop message as next input: {:?}",
            calls[1]
        );
    }

    #[tokio::test]
    async fn held_updates_reach_lead_once_in_its_next_turn_across_steers_and_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("store.db");
        let store = crate::store::Store::open(&db).unwrap();
        let lead = crate::lead::SESSION_ID;
        let tell = |key: &str| {
            let extra = serde_json::Map::from_iter([("kind".to_string(), json!("status"))]);
            store
                .send_direct_message_typed(
                    ("agent", "a"),
                    ("agent", lead),
                    key,
                    key,
                    "2026-01-01T00:00:00Z",
                    None,
                    None,
                    None,
                    extra,
                )
                .unwrap()
        };
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let run = |outputs: Vec<ModelOutput>, request: Option<&str>| {
            let mut tools = ToolRegistry::new();
            tools.insert(GateTool {
                name: "bash",
                started: started.clone(),
                release: Some(release.clone()),
            });
            let harness = CodingHarness::new(
                HarnessConfig {
                    state_path: Some(dir.path().join("state.json")),
                    memory_enabled: false,
                    resume: true,
                    ..HarnessConfig::default()
                },
                tools,
                ToolContext::new(dir.path())
                    .unwrap()
                    .with_store_path(&db)
                    .with_durable_session_id(lead),
            );
            let mut model = ScriptedModel {
                outputs: Mutex::new(outputs.into()),
                seen_messages: seen.clone(),
            };
            let request = request.map(str::to_string);
            let (tx, rx) = mpsc::unbounded_channel();
            let join = tokio::spawn(async move {
                harness
                    .run_interactive(&mut model, request, rx, None, None)
                    .await
                    .unwrap()
            });
            (tx, join)
        };
        let times = |call: usize, body: &str| -> usize {
            seen.lock().unwrap()[call]
                .iter()
                .map(|m| match m {
                    HarnessMessage::User { content, .. } => {
                        content.matches(&format!(">{body}<")).count()
                    }
                    _ => 0,
                })
                .sum()
        };

        let first = tell("built one");
        tell("built two");
        let (tx, join) = run(
            vec![
                tool_call_output("bash", "c1"),
                text_output("ok"),
                text_output("ok"),
            ],
            Some("hello"),
        );
        started.notified().await;
        assert_eq!(times(0, "built one") + times(0, "built two"), 2);
        assert_eq!(seen.lock().unwrap()[0].iter().filter(|m| matches!(m, HarnessMessage::User { content, .. } if content.contains("<status_digest"))).count(), 1);
        assert!(store.held_lead_updates(50).unwrap().is_empty());
        let marks = store.direct_deliveries(&[first.event_id.clone()]).unwrap();
        assert!(marks[&first.event_id].0.is_some() && marks[&first.event_id].1.is_some());

        tell("built mid turn");
        tx.send(LoopInput::UserMessage("also this".into())).unwrap();
        release.notify_one();
        wait_for_idle_final(&store, lead).await;
        assert_eq!(times(1, "built mid turn"), 0);
        assert_eq!(store.held_lead_updates(50).unwrap().len(), 1);
        tx.send(LoopInput::UserMessage("next".into())).unwrap();
        while seen.lock().unwrap().len() < 3 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(times(2, "built mid turn"), 1);
        assert_eq!(times(2, "built one"), 1);
        wait_for_idle_final(&store, lead).await;
        drop(tx);
        let state = join.await.unwrap();
        assert!(state.events.iter().all(
            |e| !matches!(e, HarnessEvent::UserInput { text } if text.contains("status_digest"))
        ));

        tell("built while down");
        let (tx, join) = run(vec![text_output("ok")], None);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(
            seen.lock().unwrap().len(),
            3,
            "a held update starts no turn"
        );
        drop(tx);
        join.await.unwrap();
        let (tx, join) = run(vec![text_output("ok")], Some("after restart"));
        while seen.lock().unwrap().len() < 4 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        for body in [
            "built one",
            "built two",
            "built mid turn",
            "built while down",
        ] {
            assert_eq!(times(3, body), 1, "{body}");
        }
        assert!(store.held_lead_updates(50).unwrap().is_empty());
        drop(tx);
        join.await.unwrap();
    }
}

#[cfg(test)]
mod allow_rule_flow_tests {
    use super::*;
    use crate::llm::ModelOutput;
    use crate::tools::{Tool, ToolResult};
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    struct Scripted(VecDeque<ModelOutput>);

    #[async_trait::async_trait]
    impl AgentModel for Scripted {
        async fn generate(
            &mut self,
            _messages: &[HarnessMessage],
            _tools: &[NativeToolDefinition],
            _force_tool: bool,
            _sink: Option<StreamHandle>,
        ) -> Result<ModelOutput, ToolError> {
            Ok(self.0.pop_front().unwrap_or_else(|| ModelOutput {
                content_text: Some("done".into()),
                ..ModelOutput::default()
            }))
        }
    }

    /// Stands in for bash: records each command instead of running it.
    struct FakeBash(Arc<Mutex<Vec<String>>>);

    #[async_trait::async_trait]
    impl Tool for FakeBash {
        fn definition(&self) -> NativeToolDefinition {
            NativeToolDefinition {
                name: "bash".into(),
                description: "fake bash".into(),
                input_schema: json!({"type": "object", "properties": {}}),
            }
        }

        async fn execute(
            &self,
            _ctx: &ToolContext,
            arguments: Value,
        ) -> Result<ToolResult, ToolError> {
            let command = arguments["command"].as_str().unwrap_or("").to_string();
            self.0.lock().unwrap().push(command);
            Ok(ToolResult::success(json!({"ok": true})))
        }
    }

    fn bash_turn(command: &str, id: &str) -> [ModelOutput; 2] {
        [
            ModelOutput {
                calls: vec![GeneratedToolCall {
                    tool_name: "bash".into(),
                    arguments: json!({"command": command, "label": "Push the branch", "reason": "So CI runs on it."}),
                    id: Some(id.into()),
                    origin_model: None,
                    signature: None,
                }],
                ..ModelOutput::default()
            },
            ModelOutput {
                content_text: Some(format!("{id} done")),
                ..ModelOutput::default()
            },
        ]
    }

    async fn wait_status(store: &crate::store::Store, id: &str, status: &str) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if store
                    .get_session_row(id)
                    .ok()
                    .flatten()
                    .is_some_and(|row| row.status == status)
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("session reached {status}"));
    }

    async fn wait_ran(ran: &Arc<Mutex<Vec<String>>>, n: usize) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while ran.lock().unwrap().len() < n {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("tool ran");
    }

    #[tokio::test]
    async fn approve_rule_grants_and_later_calls_skip_the_prompt() {
        let dir = tempfile::tempdir().unwrap();
        let ran = Arc::new(Mutex::new(Vec::new()));
        let mut tools = ToolRegistry::new();
        tools.insert(FakeBash(ran.clone()));
        let harness = Arc::new(CodingHarness::new(
            HarnessConfig {
                state_path: Some(dir.path().join("state.json")),
                memory_enabled: false,
                manual_approval: true,
                ..HarnessConfig::default()
            },
            tools,
            ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(dir.path().join("store.db")),
        ));
        let id = harness.session_id().unwrap();
        let store = harness.store().unwrap();
        let mut script = VecDeque::new();
        script.extend(bash_turn("git push", "c1"));
        script.extend(bash_turn("git push origin main", "c2"));
        script.extend(bash_turn("git push && rm -rf x", "c3"));
        let mut model = Scripted(script);
        let (tx, rx) = mpsc::unbounded_channel();
        let run_harness = harness.clone();
        let join = tokio::spawn(async move {
            run_harness
                .run_interactive(&mut model, Some("push it".into()), rx, None, None)
                .await
                .unwrap()
        });

        wait_status(&store, &id, "waiting_for_input").await;
        tx.send(LoopInput::ApproveRule).unwrap();
        wait_ran(&ran, 1).await;
        wait_status(&store, &id, "idle").await;

        tx.send(LoopInput::UserMessage("push again".into()))
            .unwrap();
        wait_ran(&ran, 2).await;
        wait_status(&store, &id, "idle").await;

        tx.send(LoopInput::UserMessage("push and clean".into()))
            .unwrap();
        wait_status(&store, &id, "waiting_for_input").await;
        tx.send(LoopInput::Deny).unwrap();
        wait_status(&store, &id, "idle").await;
        drop(tx);
        let state = join.await.unwrap();

        assert_eq!(*ran.lock().unwrap(), ["git push", "git push origin main"]);
        assert_eq!(
            state.allow_rules,
            [allow_rules::AllowRule {
                id: "bash:git push".into(),
                label: "pushes".into()
            }]
        );
        let requests: Vec<_> = state
            .events
            .iter()
            .filter_map(|e| match e {
                HarnessEvent::ApprovalRequest {
                    summary,
                    title,
                    reason,
                    rule,
                    ..
                } => Some((summary.clone(), title.clone(), reason.clone(), rule.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(
            requests.len(),
            2,
            "the second push did not ask: {requests:?}"
        );
        assert_eq!(requests[0].1.as_deref(), Some("Push the branch"));
        assert_eq!(requests[0].2.as_deref(), Some("So CI runs on it."));
        assert_eq!(
            requests[0].3.as_ref().map(|r| r.id.as_str()),
            Some("bash:git push")
        );
        assert_eq!(
            requests[1].3.as_ref().map(|r| r.id.as_str()),
            Some("bash:git push,rm")
        );
        let decisions: Vec<_> = state
            .events
            .iter()
            .filter_map(|e| match e {
                HarnessEvent::Decision {
                    outcome,
                    by,
                    via,
                    rule,
                    summary,
                    request_id,
                    ..
                } => Some((
                    outcome.as_str(),
                    by.as_str(),
                    via.as_str(),
                    rule.as_deref(),
                    summary.as_deref(),
                    request_id.as_str(),
                )),
                _ => None,
            })
            .collect();
        assert_eq!(decisions.len(), 3, "{decisions:?}");
        assert_eq!(decisions[0].0, "approved");
        assert_eq!(decisions[0].1, "human");
        assert_eq!(decisions[0].3, Some("pushes"));
        assert_eq!(
            decisions[1],
            (
                "approved",
                "rule",
                "rule",
                Some("pushes"),
                Some("git push origin main"),
                ""
            )
        );
        assert_eq!(decisions[2].0, "denied");
        assert_eq!(decisions[2].3, None);
        // The rule-approved call left no attention behind.
        let rule_pos = state
            .events
            .iter()
            .position(|e| matches!(e, HarnessEvent::Decision { by, .. } if by == "rule"))
            .unwrap();
        let prev_request = state.events[..rule_pos]
            .iter()
            .rposition(|e| matches!(e, HarnessEvent::ApprovalRequest { .. }))
            .unwrap();
        assert!(
            state.events[prev_request + 1..rule_pos]
                .iter()
                .any(|e| matches!(e, HarnessEvent::Decision { by, .. } if by == "human")),
            "the only request before the rule decision was answered by the user"
        );
    }

    #[tokio::test]
    async fn a_decision_that_names_a_request_settles_only_that_request() {
        let dir = tempfile::tempdir().unwrap();
        let ran = Arc::new(Mutex::new(Vec::new()));
        let mut tools = ToolRegistry::new();
        tools.insert(FakeBash(ran.clone()));
        let harness = Arc::new(CodingHarness::new(
            HarnessConfig {
                state_path: Some(dir.path().join("state.json")),
                memory_enabled: false,
                manual_approval: true,
                ..HarnessConfig::default()
            },
            tools,
            ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(dir.path().join("store.db")),
        ));
        let id = harness.session_id().unwrap();
        let store = harness.store().unwrap();
        let mut script = VecDeque::new();
        for (i, command) in ["one", "two", "three", "four"].into_iter().enumerate() {
            let [call, done] = bash_turn(command, &format!("c{i}"));
            script.push_back(call);
            if i == 3 {
                script.push_back(done);
            }
        }
        let mut model = Scripted(script);
        let (tx, rx) = mpsc::unbounded_channel();
        let run_harness = harness.clone();
        let join = tokio::spawn(async move {
            run_harness
                .run_interactive(&mut model, Some("go".into()), rx, None, None)
                .await
                .unwrap()
        });
        let waiting = async |not: &str| {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let Some(at) = store.current_attention(&id).unwrap()
                        && at["id"] != not
                    {
                        return at["id"].as_str().unwrap().to_string();
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("an approval is waiting")
        };
        let named = |input: LoopInput, id: &str| {
            input
                .with_source("human", "notification")
                .with_request_id(Some(id.into()))
        };

        let first = waiting("").await;
        tx.send(named(LoopInput::Approve, &first)).unwrap();
        // Accepted while the first is live, applied once the second waits.
        tx.send(named(LoopInput::Deny, &first)).unwrap();
        let second = waiting(&first).await;
        for input in [LoopInput::Approve, LoopInput::ApproveRule, LoopInput::Deny] {
            tx.send(named(input, &first)).unwrap();
        }
        tx.send(named(LoopInput::Approve, "")).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(waiting("").await, second);
        assert_eq!(*ran.lock().unwrap(), ["one"]);

        tx.send(named(LoopInput::ApproveRule, &second)).unwrap();
        let third = waiting(&second).await;
        tx.send(LoopInput::Approve).unwrap();
        let fourth = waiting(&third).await;
        tx.send(named(LoopInput::Deny, &fourth)).unwrap();
        wait_status(&store, &id, "idle").await;
        drop(tx);
        let state = join.await.unwrap();

        assert_eq!(*ran.lock().unwrap(), ["one", "two", "three"]);
        let decisions: Vec<_> = state
            .events
            .iter()
            .filter_map(|e| match e {
                HarnessEvent::Decision {
                    outcome,
                    request_id,
                    ..
                } => Some((outcome.as_str(), request_id.as_str())),
                _ => None,
            })
            .collect();
        assert_eq!(
            decisions,
            [
                ("approved", first.as_str()),
                ("approved", second.as_str()),
                ("approved", third.as_str()),
                ("denied", fourth.as_str()),
            ]
        );
    }

    #[tokio::test]
    async fn a_desk_approves_only_the_exact_shell_request_it_names() {
        use crate::mission_tools::shell_approval;
        let dir = tempfile::tempdir().unwrap();
        let custom = dir.path().join("tools");
        std::fs::create_dir(&custom).unwrap();
        std::fs::write(
            custom.join("fresh.json"),
            json!({"name": "fresh", "description": "new", "command": "echo fresh"}).to_string(),
        )
        .unwrap();
        let ran = Arc::new(Mutex::new(Vec::new()));
        let mut tools = ToolRegistry::new();
        tools.insert(FakeBash(ran.clone()));
        let harness = Arc::new(CodingHarness::new(
            HarnessConfig {
                state_path: Some(dir.path().join("state.json")),
                memory_enabled: false,
                manual_approval: true,
                ..HarnessConfig::default()
            },
            tools.with_custom_dir(Some(custom.clone())),
            ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(dir.path().join("store.db")),
        ));
        let id = harness.session_id().unwrap();
        let store = harness.store().unwrap();
        let [one, _] = bash_turn("echo a\nrm b", "c1");
        let [two, _] = bash_turn("two", "c2");
        let [mut fresh, done] = bash_turn("echo fresh", "c3");
        fresh.calls[0].tool_name = "fresh".into();
        fresh.calls[0].arguments = json!({});
        let [ask, asked] = bash_turn("two", "c4");
        let mut model = Scripted([one, two, fresh, done, ask, asked].into());
        let (tx, rx) = mpsc::unbounded_channel();
        let run_harness = harness.clone();
        let join = tokio::spawn(async move {
            run_harness
                .run_interactive(&mut model, None, rx, None, None)
                .await
                .unwrap()
        });
        let waiting = async |not: &str| {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let Some(request) = store.current_attention_request(&id).unwrap()
                        && request.id != not
                    {
                        return request.id;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("an approval is waiting")
        };
        let answer = |at: &str, command: &str| shell_approval(&store, &id, at, command, "scout");

        assert!(
            answer("0:x", "two")
                .unwrap_err()
                .contains("no shell approval")
        );
        tx.send(LoopInput::UserMessage("go".into())).unwrap();
        let first = waiting("").await;
        assert!(answer(&first, "two").is_err());
        assert!(answer(&first, "echo a rm b").is_err(), "newlines matter");
        let approve = || answer(&first, "echo a\nrm b").unwrap();
        let late = approve();
        tx.send(approve()).unwrap();
        let second = waiting(&first).await;
        assert!(answer(&first, "two").unwrap_err().contains("no longer"));
        // Built while the first waited, delivered once the second does.
        tx.send(late).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(waiting("").await, second);
        assert_eq!(*ran.lock().unwrap(), ["echo a\nrm b"]);

        tx.send(answer(&second, "two").unwrap()).unwrap();
        let third = waiting(&second).await;
        assert!(
            answer(&third, "echo fresh")
                .unwrap_err()
                .contains("only the user")
        );
        assert!(!custom.join(".approved.json").exists());
        tx.send(LoopInput::Deny).unwrap();
        wait_status(&store, &id, "idle").await;
        assert!(answer(&third, "two").is_err());

        // An approval already used, or refused, leaves nothing behind for the same command.
        tx.send(LoopInput::UserMessage("again".into())).unwrap();
        let fourth = waiting(&third).await;
        assert_ne!(fourth, second);
        tx.send(LoopInput::Deny).unwrap();
        wait_status(&store, &id, "idle").await;
        drop(tx);
        let state = join.await.unwrap();
        assert_eq!(*ran.lock().unwrap(), ["echo a\nrm b", "two"]);
        assert!(state.events.iter().any(|e| matches!(
            e,
            HarnessEvent::Decision { by, via, outcome, .. }
                if by == "scout" && via == "desk" && outcome == "approved"
        )));
    }

    const FAKE_CLAUDE: &str = r#"#!/usr/bin/env python3
import json, sys, threading, time, urllib.request
config = json.loads(sys.argv[sys.argv.index("--mcp-config") + 1])
url = next(iter(config["mcpServers"].values()))["url"]
def emit(kind, **event):
    print(json.dumps({"type": kind, **event}), flush=True)
def call(name, arguments):
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": name, "arguments": arguments}}
    request = urllib.request.Request(url, json.dumps(body).encode(), {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream"})
    try:
        urllib.request.urlopen(request).read()
    except Exception:
        pass
sys.stdin.readline()
emit("system", subtype="init", session_id="fake")
threading.Thread(target=call, args=("custom_tool", {"name": "fresh", "arguments": {}}), daemon=True).start()
time.sleep(1)
call("bash", {"command": "echo plain", "label": "plain"})
call("bash", {"command": "echo $DESK_TEST_KEY", "label": "secret"})
emit("result", subtype="success", result="done", is_error=False)
sys.stdin.read()
"#;

    /// Vault and the CLI binary are found through the environment, which
    /// parallel tests share, so this runs itself again in its own process.
    #[test]
    fn a_desk_shell_approval_never_covers_a_new_tool_or_vault_in_a_cli_loop() {
        use crate::mission_tools::shell_approval;
        const NESTED: &str = "SNIPPET_TEST_DESK_APPROVAL";
        let dir = tempfile::tempdir().unwrap();
        if std::env::var_os(NESTED).is_none() {
            use std::os::unix::fs::PermissionsExt;
            let bin = dir.path().join("claude");
            std::fs::write(&bin, FAKE_CLAUDE).unwrap();
            std::fs::set_permissions(&bin, PermissionsExt::from_mode(0o755)).unwrap();
            let run = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "a_desk_shell_approval_never_covers_a_new_tool_or_vault_in_a_cli_loop",
                    "--nocapture",
                ])
                .env("HOME", dir.path())
                .env("SNIPPET_CLAUDE_BIN", &bin)
                .env(NESTED, "1")
                .output()
                .unwrap();
            let text = String::from_utf8_lossy(&run.stdout);
            let errors = String::from_utf8_lossy(&run.stderr);
            assert!(run.status.success(), "{text}\n{errors}");
            assert!(text.contains("1 passed"), "{text}");
            return;
        }
        crate::vault::Vault::load()
            .set("DESK_TEST_KEY", "synthetic-value")
            .unwrap();
        let custom = dir.path().join("tools");
        std::fs::create_dir(&custom).unwrap();
        std::fs::write(
            custom.join("fresh.json"),
            json!({"name": "fresh", "description": "new", "command": "echo fresh"}).to_string(),
        )
        .unwrap();
        let ran = Arc::new(Mutex::new(Vec::new()));
        let mut tools = ToolRegistry::new();
        tools.insert(FakeBash(ran.clone()));
        let harness = Arc::new(CodingHarness::new(
            HarnessConfig {
                state_path: Some(dir.path().join("state.json")),
                memory_enabled: false,
                manual_approval: true,
                ..HarnessConfig::default()
            },
            tools.with_custom_dir(Some(custom.clone())),
            ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(dir.path().join("store.db")),
        ));
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let id = harness.session_id().unwrap();
            let store = harness.store().unwrap();
            let (tx, rx) = mpsc::unbounded_channel();
            let run_harness = harness.clone();
            let join = tokio::spawn(async move {
                let profile = crate::config::InferenceProfileConfig {
                    provider: "claude-code".into(),
                    ..Default::default()
                };
                run_harness
                    .run_cli_agent(profile, Some("go".into()), rx, None, None)
                    .await
            });
            let waiting = async |not: &str| {
                tokio::time::timeout(Duration::from_secs(20), async {
                    loop {
                        if let Some(request) = store.current_attention_request(&id).unwrap()
                            && request.id != not
                        {
                            return request.id;
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("an approval is waiting")
            };
            let answer =
                |at: &str, command: &str| shell_approval(&store, &id, at, command, "scout");

            let fresh = waiting("").await;
            assert!(
                answer(&fresh, "echo fresh")
                    .unwrap_err()
                    .contains("only the user")
            );
            // The desk takes over with the first prompt already up, so only the one replacing it is news.
            store.set_session_managed_by(&id, "agent").unwrap();
            let relayed = || {
                let row = store.get_session_row(&id).unwrap().unwrap();
                let desk = crate::session::owner_agent_id_for(&row.id, row.agent_id.as_deref());
                let thread =
                    crate::coordination::direct_thread_id(("agent", &desk), ("session", &id));
                store
                    .recent_direct_thread_events(&thread, 50)
                    .unwrap()
                    .into_iter()
                    .filter(|e| e.payload["auto"] == "session_stopped")
                    .map(|e| e.payload)
                    .collect::<Vec<_>>()
            };
            let plain = waiting(&fresh).await;
            assert!(answer(&fresh, "echo plain").is_err());
            tokio::time::timeout(Duration::from_secs(5), async {
                while relayed().is_empty() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the desk is told of the prompt that replaced the first");
            let told = relayed();
            assert_eq!(told.len(), 1);
            assert_eq!(told[0]["shell_approval"]["approval_id"], plain);
            assert_eq!(told[0]["shell_approval"]["allow_next_shell"], "echo plain");
            assert_eq!(told[0]["wake"], false);
            let body = told[0]["body"].as_str().unwrap();
            assert!(body.contains("It replaced an earlier approval"), "{body}");
            tx.send(answer(&plain, "echo plain").unwrap()).unwrap();
            wait_ran(&ran, 1).await;
            assert!(
                !custom.join(".approved.json").exists(),
                "the new tool it replaced stays unapproved"
            );
            let secret = waiting(&plain).await;
            assert_eq!(
                relayed()
                    .iter()
                    .filter(|p| p["shell_approval"]["approval_id"] == plain.as_str())
                    .count(),
                1,
                "told once"
            );
            assert!(
                answer(&secret, "echo $DESK_TEST_KEY")
                    .unwrap_err()
                    .contains("only the user")
            );
            tx.send(LoopInput::Deny).unwrap();
            wait_status(&store, &id, "idle").await;
            assert_eq!(*ran.lock().unwrap(), ["echo plain"]);
            drop(tx);
            join.abort();
        });
    }

    const LIMITED_CLAUDE: &str = r#"#!/usr/bin/env python3
import json, sys
def emit(kind, **event):
    print(json.dumps({"type": kind, **event}), flush=True)
def fail(status, code, text):
    emit("assistant", error=code, message={"role": "assistant", "content": [{"type": "text", "text": text}]})
    emit("result", subtype="success", is_error=True, api_error_status=status, result=text)
emit("system", subtype="init", session_id="fake")
for line in sys.stdin:
    if "turn:event" in line:
        emit("rate_limit_event", rate_limit_info={"status": "rejected", "resetsAt": 4102444800,
            "unifiedWindows": {"five_hour": {"utilization": 1.0, "resetsAt": 4102444800}}})
        fail(429, "rate_limit", "You've hit your 5-hour limit")
    elif "turn:hang" in line:
        emit("assistant", error="rate_limit", message={"role": "assistant", "content": [{"type": "text", "text": "limit seen"}]})
    elif "turn:unexplained" in line:
        emit("result", subtype="error_during_execution", is_error=True)
    elif "turn:reset-then-sparse" in line:
        emit("rate_limit_event", rate_limit_info={"status": "rejected", "resetsAt": 4102444800})
        emit("rate_limit_event", rate_limit_info={"status": "rejected", "resetsAt": None,
            "unifiedWindows": {"five_hour": None, "seven_day": None}})
        fail(429, "rate_limit", "You've hit your 5-hour limit")
    elif "turn:partial" in line:
        emit("rate_limit_event", rate_limit_info={"status": "rejected",
            "unifiedWindows": {"five_hour": None, "seven_day": {"utilization": 0.4, "resetsAt": 4102448400}}})
        fail(429, "rate_limit", "You've hit your 5-hour limit")
    elif "turn:null-reset" in line:
        emit("rate_limit_event", rate_limit_info={"status": "rejected",
            "unifiedWindows": {"five_hour": {"utilization": 1.0, "resetsAt": None}}})
        fail(429, "rate_limit", "You've hit your 5-hour limit")
    elif "turn:sparse" in line:
        emit("rate_limit_event", rate_limit_info={"status": "rejected"})
        fail(429, "rate_limit", "You've hit your 5-hour limit")
    elif "turn:rejected-overload" in line:
        emit("rate_limit_event", rate_limit_info={"status": "rejected", "resetsAt": 4102444800})
        fail(529, "server_error", "Overloaded")
    elif "turn:rejected-billing" in line:
        emit("rate_limit_event", rate_limit_info={"status": "rejected", "resetsAt": 4102444800})
        fail(None, "billing_error", "Credit balance is too low")
    elif "turn:code-only" in line:
        fail(None, "rate_limit", "You've hit your 5-hour limit")
    elif "turn:code-auth" in line:
        fail(None, "authentication_failed", "Please run /login")
    elif "turn:recovered" in line:
        emit("assistant", error="rate_limit", message={"role": "assistant", "content": []})
        emit("assistant", message={"role": "assistant", "content": [{"type": "text", "text": "Back"}]})
        emit("result", subtype="error_during_execution", is_error=True)
    elif "turn:bare" in line:
        fail(429, "rate_limit", "You've hit your 5-hour limit")
    elif "turn:overloaded" in line:
        fail(529, "server_error", "Overloaded")
    elif "turn:billing" in line:
        fail(400, "billing_error", "Credit balance is too low")
    elif "turn:auth" in line:
        fail(401, "authentication_failed", "Please run /login")
    else:
        emit("result", subtype="success", is_error=False, result="done")
"#;

    /// The account pool lives under HOME, so this runs itself again in its own process.
    #[test]
    fn a_claude_limit_with_no_other_account_keeps_its_reason_and_reset() {
        const NESTED: &str = "SNIPPET_TEST_CLAUDE_LIMIT";
        let dir = tempfile::tempdir().unwrap();
        if std::env::var_os(NESTED).is_none() {
            use std::os::unix::fs::PermissionsExt;
            let bin = dir.path().join("claude");
            std::fs::write(&bin, LIMITED_CLAUDE).unwrap();
            std::fs::set_permissions(&bin, PermissionsExt::from_mode(0o755)).unwrap();
            std::fs::create_dir(dir.path().join(".claude")).unwrap();
            std::fs::write(dir.path().join(".claude/.credentials.json"), "{}").unwrap();
            let run = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "a_claude_limit_with_no_other_account_keeps_its_reason_and_reset",
                    "--nocapture",
                ])
                .env("HOME", dir.path())
                .env("SNIPPET_CLAUDE_BIN", &bin)
                .env(NESTED, "1")
                .output()
                .unwrap();
            let text = String::from_utf8_lossy(&run.stdout);
            let errors = String::from_utf8_lossy(&run.stderr);
            assert!(run.status.success(), "{text}\n{errors}");
            assert!(text.contains("1 passed"), "{text}");
            return;
        }
        assert_eq!(
            crate::accounts::active("claude-code").as_deref(),
            Some(crate::accounts::MAIN)
        );
        let harness = Arc::new(CodingHarness::new(
            HarnessConfig {
                state_path: Some(dir.path().join("state.json")),
                memory_enabled: false,
                ..HarnessConfig::default()
            },
            ToolRegistry::new(),
            ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(dir.path().join("store.db")),
        ));
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let id = harness.session_id().unwrap();
            let store = harness.store().unwrap();
            let (tx, rx) = mpsc::unbounded_channel();
            let run_harness = harness.clone();
            let join = tokio::spawn(async move {
                let profile = crate::config::InferenceProfileConfig {
                    provider: "claude-code".into(),
                    ..Default::default()
                };
                run_harness
                    .run_cli_agent(profile, None, rx, None, None)
                    .await
            });
            let limit = StatusWhy::Limit {
                resets_at: Some(4_102_444_800),
            };
            let why = || store.get_session_row(&id).unwrap().and_then(|row| row.why);
            let reaches = async |expected: &StatusWhy| {
                tokio::time::timeout(Duration::from_secs(20), async {
                    while why().as_ref() != Some(expected) {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .is_ok()
            };
            tx.send(LoopInput::UserMessage("turn:hang".into())).unwrap();
            tokio::time::timeout(Duration::from_secs(20), async {
                while !store.load_conversation_events(&id).unwrap().iter().any(
                    |e| matches!(e, HarnessEvent::AssistantText { text, .. } if text == "limit seen"),
                ) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the limit is seen before the interrupt");
            tx.send(LoopInput::Interrupt).unwrap();
            assert!(reaches(&StatusWhy::Interrupted).await);

            let mut missed = Vec::new();
            for (turn, expected) in [
                ("turn:unexplained", StatusWhy::TurnEnd),
                ("turn:reset-then-sparse", limit.clone()),
                ("turn:fine", StatusWhy::TurnEnd),
                ("turn:event", limit.clone()),
                ("turn:overloaded", StatusWhy::TurnEnd),
                ("turn:bare", limit.clone()),
                ("turn:billing", StatusWhy::Billing),
                ("turn:sparse", limit.clone()),
                ("turn:rejected-overload", StatusWhy::TurnEnd),
                ("turn:code-only", limit.clone()),
                ("turn:rejected-billing", StatusWhy::Billing),
                ("turn:recovered", StatusWhy::TurnEnd),
                ("turn:code-auth", StatusWhy::Auth),
                ("turn:partial", limit.clone()),
                ("turn:fine", StatusWhy::TurnEnd),
                ("turn:null-reset", limit.clone()),
                ("turn:auth", StatusWhy::Auth),
            ] {
                tx.send(LoopInput::UserMessage(turn.into())).unwrap();
                if !reaches(&expected).await {
                    missed.push(format!("{turn}: {:?}", why()));
                }
                if turn == "turn:unexplained"
                    && let Some(until) = crate::accounts::list("claude-code")[0].limited_until
                {
                    missed.push(format!("{turn}: account limited until {until}"));
                }
            }
            assert!(missed.is_empty(), "{missed:#?}");
            drop(tx);
            join.abort();
        });
    }

    #[tokio::test]
    async fn surface_dispatch_lowers_rejects_hidden_aliases_and_appends_internal_schema() {
        let dir = tempfile::tempdir().unwrap();
        let mut tools = ToolRegistry::new();
        tools.insert(crate::builtins::ManageProcessTool);
        let harness = CodingHarness::new(
            HarnessConfig {
                state_path: Some(dir.path().join("state.json")),
                memory_enabled: false,
                ..HarnessConfig::default()
            },
            tools,
            ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(dir.path().join("store.db")),
        );
        let defs = harness.definitions_for(true, false);
        assert!(defs.iter().any(|d| d.name == "process"));
        assert!(!defs.iter().any(|d| d.name == "manage_process"));

        let mut state = HarnessState::blank(&dir.path().display().to_string(), None);
        let (lane_tx, _) = mpsc::unbounded_channel();
        let (progress_tx, _) = mpsc::unbounded_channel();
        let mut lanes = LaneManager::new(
            None,
            dir.path().to_path_buf(),
            dir.path().join("lanes"),
            lane_tx,
            progress_tx,
            None,
        );
        let (watch_tx, _) = mpsc::unbounded_channel();
        let mut watches = WatchManager::new(dir.path().to_path_buf(), watch_tx);
        let mut vars = LoopVars::default();
        let (_tx, mut approval_rx) = mpsc::unbounded_channel();

        let calls = vec![
            GeneratedToolCall {
                tool_name: "process".into(),
                arguments: json!({"action": "list"}),
                id: Some("c1".into()),
                signature: None,
                origin_model: None,
            },
            GeneratedToolCall {
                tool_name: "manage_process".into(),
                arguments: json!({"action": "list"}),
                id: Some("c2".into()),
                signature: None,
                origin_model: None,
            },
            GeneratedToolCall {
                tool_name: "process".into(),
                arguments: json!({"action": "kill"}),
                id: Some("c3".into()),
                signature: None,
                origin_model: None,
            },
        ];

        let _ = harness
            .run_tool_calls(
                &mut state,
                &mut lanes,
                &mut watches,
                &mut vars,
                true,
                None,
                &mut approval_rx,
                calls,
                &defs,
            )
            .await
            .ok()
            .expect("tool calls completed");

        let results: Vec<(&str, &Value)> = state
            .messages
            .iter()
            .filter_map(|m| match m {
                HarnessMessage::ToolResult {
                    tool_name, content, ..
                } => Some((tool_name.as_str(), content)),
                _ => None,
            })
            .collect();
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].0, "process");
        assert_eq!(results[0].1["status"], "success");
        assert_eq!(results[1].0, "manage_process");
        assert_eq!(results[1].1["error"]["code"], "unknown_tool");
        assert_eq!(results[2].0, "process");
        assert_eq!(results[2].1["status"], "error");
        let err_msg = results[2].1["error"]["message"].as_str().unwrap();
        assert!(
            err_msg.contains("Call `process` again") && !err_msg.contains("manage_process"),
            "expected surface terms in argument error, got: {err_msg}"
        );
    }
}

#[cfg(test)]
mod code_mode_tests {
    use super::*;
    use crate::llm::ModelOutput;

    struct Scripted(
        std::collections::VecDeque<ModelOutput>,
        Vec<Vec<HarnessMessage>>,
    );

    #[async_trait::async_trait]
    impl AgentModel for Scripted {
        async fn generate(
            &mut self,
            messages: &[HarnessMessage],
            _tools: &[NativeToolDefinition],
            _force_tool: bool,
            _sink: Option<StreamHandle>,
        ) -> Result<ModelOutput, ToolError> {
            self.1.push(messages.to_vec());
            Ok(self.0.pop_front().expect("scripted model ran out"))
        }

        fn supports_images(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn a_script_runs_tools_through_dispatch_and_returns_only_its_value() {
        let dir = tempfile::tempdir().unwrap();
        let harness = CodingHarness::new(
            HarnessConfig {
                state_path: Some(dir.path().join("state.json")),
                memory_enabled: false,
                tool_mode: Some(crate::config::ToolMode::Code),
                ..HarnessConfig::default()
            },
            crate::session::work_tool_registry(None, None),
            ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(dir.path().join("store.db")),
        );
        let code = "const a = await bash({command: 'echo one'}); const b = await bash({command: 'echo two'}); return [a.data.stdout.trim(), b.data.stdout.trim()];";
        let mut model = Scripted(
            [
                ModelOutput {
                    calls: vec![GeneratedToolCall {
                        tool_name: "code".into(),
                        arguments: json!({"action": "run", "code": code}),
                        id: Some("c1".into()),
                        origin_model: None,
                        signature: None,
                    }],
                    ..Default::default()
                },
                ModelOutput {
                    content_text: Some("done".into()),
                    ..Default::default()
                },
            ]
            .into(),
            Vec::new(),
        );
        let id = harness.session_id().unwrap();
        let mut presence = crate::session::subscribe_device_events();
        let (tx, rx) = mpsc::unbounded_channel();
        let watch = async {
            while let Ok(event) = presence.recv().await {
                if event["session"] == id
                    && event["kind"] == "agent_presence"
                    && event["state"] == "idle"
                {
                    break;
                }
            }
            drop(tx);
        };
        let run = harness.run_interactive(&mut model, Some("run it".into()), rx, None, None);
        let (ran, _) =
            tokio::time::timeout(Duration::from_secs(30), async { tokio::join!(run, watch) })
                .await
                .expect("run finished");
        ran.unwrap();
        let seen = model.1.last().unwrap();
        let results: Vec<&Value> = seen
            .iter()
            .filter_map(|m| match m {
                HarnessMessage::ToolResult { content, .. } => Some(content),
                _ => None,
            })
            .collect();
        assert_eq!(results.len(), 1, "{results:?}");
        assert_eq!(results[0]["data"]["status"], "completed", "{}", results[0]);
        assert_eq!(results[0]["data"]["result"], json!(["one", "two"]));
        let events = harness
            .store()
            .unwrap()
            .load_conversation_events(&id)
            .unwrap();
        let calls: Vec<&str> = events
            .iter()
            .filter_map(|e| match e {
                HarnessEvent::ToolCall { tool_name, .. } => Some(tool_name.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(calls, ["code", "bash", "bash"]);
    }

    #[tokio::test]
    async fn a_script_can_pause_on_an_image_the_model_then_sees() {
        let dir = tempfile::tempdir().unwrap();
        image::RgbImage::from_pixel(8, 8, image::Rgb([200, 30, 30]))
            .save(dir.path().join("shot.png"))
            .unwrap();
        let harness = CodingHarness::new(
            HarnessConfig {
                state_path: Some(dir.path().join("state.json")),
                memory_enabled: false,
                tool_mode: Some(crate::config::ToolMode::Code),
                ..HarnessConfig::default()
            },
            crate::session::work_tool_registry(None, None),
            ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(dir.path().join("store.db")),
        );
        let mut model = Scripted(
            [
                ModelOutput {
                    calls: vec![GeneratedToolCall {
                        tool_name: "code".into(),
                        arguments: json!({"action": "run", "code": "const v = await view_image({path: 'shot.png'}); return v.data.path;"}),
                        id: Some("c1".into()),
                        origin_model: None,
                        signature: None,
                    }],
                    ..Default::default()
                },
                ModelOutput {
                    content_text: Some("red".into()),
                    ..Default::default()
                },
            ]
            .into(),
            Vec::new(),
        );
        let id = harness.session_id().unwrap();
        let mut presence = crate::session::subscribe_device_events();
        let (tx, rx) = mpsc::unbounded_channel();
        let watch = async {
            while let Ok(event) = presence.recv().await {
                if event["session"] == id
                    && event["kind"] == "agent_presence"
                    && event["state"] == "idle"
                {
                    break;
                }
            }
            drop(tx);
        };
        let run = harness.run_interactive(&mut model, Some("look".into()), rx, None, None);
        let (ran, _) =
            tokio::time::timeout(Duration::from_secs(30), async { tokio::join!(run, watch) })
                .await
                .expect("run finished");
        ran.unwrap();
        let seen = model.1.last().unwrap();
        let shown = seen.iter().any(|m| matches!(m, HarnessMessage::ToolResult { tool_name, content, .. }
            if tool_name == "code" && content["data"]["status"] == "paused" && content.pointer("/data/image_base64").is_some()));
        assert!(shown, "{seen:?}");
    }

    #[tokio::test]
    async fn code_mode_exposes_direct_bash_and_change_files_and_runs_fs_helpers_in_workspace() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("widget.dart"), "final s = '${count}';\n").unwrap();
        let harness = CodingHarness::new(
            HarnessConfig {
                state_path: Some(dir.path().join("state.json")),
                memory_enabled: false,
                tool_mode: Some(crate::config::ToolMode::Code),
                ..HarnessConfig::default()
            },
            crate::session::work_tool_registry(None, None),
            ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(dir.path().join("store.db")),
        );
        let defs = harness.definitions_for(true, false);
        assert!(defs.iter().any(|d| d.name == "code"));
        assert!(defs.iter().any(|d| d.name == "bash"));
        assert!(defs.iter().any(|d| d.name == "change_files"));

        let code = "await fs.replace('widget.dart', \"${count}\", \"${count + 1}\"); return await fs.read('widget.dart');";
        let mut model = Scripted(
            [
                ModelOutput {
                    calls: vec![GeneratedToolCall {
                        tool_name: "code".into(),
                        arguments: json!({"action": "run", "code": code}),
                        id: Some("c1".into()),
                        origin_model: None,
                        signature: None,
                    }],
                    ..Default::default()
                },
                ModelOutput {
                    content_text: Some("done".into()),
                    ..Default::default()
                },
            ]
            .into(),
            Vec::new(),
        );
        let id = harness.session_id().unwrap();
        let mut presence = crate::session::subscribe_device_events();
        let (tx, rx) = mpsc::unbounded_channel();
        let watch = async {
            while let Ok(event) = presence.recv().await {
                if event["session"] == id
                    && event["kind"] == "agent_presence"
                    && event["state"] == "idle"
                {
                    break;
                }
            }
            drop(tx);
        };
        let run = harness.run_interactive(&mut model, Some("edit".into()), rx, None, None);
        let (ran, _) =
            tokio::time::timeout(Duration::from_secs(30), async { tokio::join!(run, watch) })
                .await
                .expect("run finished");
        ran.unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("widget.dart")).unwrap(),
            "final s = '${count + 1}';\n"
        );
    }
}
