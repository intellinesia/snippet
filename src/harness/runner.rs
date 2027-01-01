use super::*;

impl CodingHarness {
    pub fn new(config: HarnessConfig, tools: ToolRegistry, context: ToolContext) -> Self {
        Self {
            config,
            tools,
            context,
            written_messages: std::sync::atomic::AtomicUsize::new(0),
            written_events: std::sync::atomic::AtomicUsize::new(0),
            parking: Default::default(),
            presence: Default::default(),
            received: Default::default(),
        }
    }

    /// One-shot run: drive the agent until it ends a turn (via `complete`), then
    /// return the outcome. Delegation is disabled (no model factory). Used by the
    /// library, by tests, and by each background lane.
    pub async fn run(
        &self,
        model: &mut dyn AgentModel,
        initial_request: impl Into<String>,
    ) -> Result<HarnessOutcome, ToolError> {
        let mut state = self
            .load_or_initialize_state(Some(initial_request.into()))
            .await?;
        self.compact_history_if_needed(model, &mut state).await?;
        if state.status == HarnessStatus::Idle && state.why == Some(StatusWhy::Reported) {
            return Ok(HarnessOutcome {
                final_text: state.final_text,
                events: state.events,
                iterations: state.iterations,
                closing: None,
            });
        }

        // Lanes are inert without a factory; this channel is never driven here.
        let (lane_tx, _lane_rx) = mpsc::unbounded_channel::<LaneResult>();
        let (progress_tx, _progress_rx) = mpsc::unbounded_channel::<crate::lanes::LaneProgress>();
        let mut lanes = self.new_lane_manager(None, lane_tx, progress_tx, &state);
        // Watches are likewise inert on the one-shot path (nothing selects on the
        // channel) — present only so the meta-tool dispatch signature is uniform.
        let (watch_tx, _watch_rx) = mpsc::unbounded_channel::<WatchEvent>();
        let mut watches = WatchManager::new(self.context.workspace_root().to_path_buf(), watch_tx);
        let mut vars = LoopVars::default();
        let mut consecutive_errors = 0usize;

        let start = state.iterations + 1;
        // One-shot / lane runs are always Auto — force it so a resumed/forced Manual
        // state can't block forever on an approval channel that's never driven here.
        state.approval_mode = ApprovalMode::Auto;
        let (_approval_tx, mut approval_rx) =
            mpsc::unbounded_channel::<(ApprovalDecision, Option<DecisionSource>)>();
        for iteration in start..=self.config.runtime_backstop_iterations {
            state.iterations = iteration;
            loop {
                if let Some(mailbox) = &self.config.lane_mailbox {
                    for text in mailbox.drain() {
                        state.messages.push(HarnessMessage::user(text.clone()));
                        state.events.push(HarnessEvent::Steer { text });
                    }
                }
                self.persist(&mut state, &lanes).await?;
                if self.parking.rest(|| self.has_steering()).await {
                    break;
                }
            }

            match self
                .step(
                    model,
                    &mut state,
                    &mut lanes,
                    &mut watches,
                    &mut vars,
                    false,
                    None,
                    &mut approval_rx,
                )
                .await
            {
                StepResult::Continue => {
                    consecutive_errors = 0;
                }
                StepResult::TurnEnded {
                    final_text,
                    closing,
                    ..
                } => {
                    transition(&mut state, HarnessStatus::Idle, Some(StatusWhy::Reported));
                    state.final_text = final_text.clone();
                    self.persist(&mut state, &lanes).await?;
                    return Ok(HarnessOutcome {
                        final_text,
                        events: state.events,
                        iterations: iteration,
                        closing,
                    });
                }
                StepResult::ModelError {
                    message,
                    retryable,
                    class,
                } => {
                    state.events.push(HarnessEvent::ModelError {
                        message: message.clone(),
                    });
                    let recoverable = retryable && class == crate::routing::ErrorClass::Transient;
                    let action = if recoverable {
                        self.recover(&mut state, &mut consecutive_errors).await
                    } else {
                        RecoveryAction::GiveUp
                    };
                    match action {
                        RecoveryAction::Retry => {
                            self.persist(&mut state, &lanes).await?;
                            continue;
                        }
                        RecoveryAction::GiveUp => {
                            let why = class.why(None);
                            transition(&mut state, why.status(), Some(why));
                            self.persist(&mut state, &lanes).await?;
                            return Err(ToolError::msg(message));
                        }
                    }
                }
            }
        }

        transition(&mut state, HarnessStatus::Failed, Some(StatusWhy::GaveUp));
        self.persist(&mut state, &lanes).await?;
        Err(ToolError::msg(format!(
            "harness reached runtime backstop after {} iterations",
            self.config.runtime_backstop_iterations
        )))
    }

    /// Resident conversation run: a long-lived loop that processes turns, accepts
    /// mid-run steering, delegates background lanes, and folds lane reports back in.
    /// Returns the final state when the input channel closes or the user interrupts.
    pub async fn run_interactive(
        &self,
        model: &mut dyn AgentModel,
        initial_request: Option<String>,
        mut input_rx: mpsc::UnboundedReceiver<LoopInput>,
        factory: Option<ModelFactory>,
        sink: Option<StreamHandle>,
    ) -> Result<HarnessState, ToolError> {
        let (lane_tx, mut lane_rx) = mpsc::unbounded_channel::<LaneResult>();
        let (progress_tx, mut progress_rx) =
            mpsc::unbounded_channel::<crate::lanes::LaneProgress>();
        let had_initial_request = initial_request.is_some();
        let mut state = self.load_or_initialize_state(initial_request).await?;
        self.compact_history_if_needed(model, &mut state).await?;
        let had_interrupted_lanes = state
            .lanes
            .iter()
            .any(|lane| lane.status == LaneStatus::Running);
        let (lane_approval_tx, mut lane_approval_rx) =
            mpsc::unbounded_channel::<crate::lanes::LaneApprovalRequest>();
        let mut lanes = self
            .new_lane_manager(factory, lane_tx, progress_tx, &state)
            .with_approvals(Some(lane_approval_tx));
        let mut lane_approvals: std::collections::VecDeque<crate::lanes::LaneApprovalRequest> =
            std::collections::VecDeque::new();
        let mut lane_prompt_shown = false;
        // Child tasks do not survive a process restart, but each lane's harness
        // state does. Relaunch every lane that was persisted as running from its
        // last saved boundary and wake the parent so it can track the resumed work.
        if had_interrupted_lanes {
            lanes.resume_interrupted();
            transition(&mut state, HarnessStatus::Running, None);
        }
        // File watches (`monitor` meta-tool): re-arm any persisted from the state
        // so a daemon/TUI restart resumes tailing where it left off.
        let (watch_tx, mut watch_rx) = mpsc::unbounded_channel::<WatchEvent>();
        let mut watches = WatchManager::new(self.context.workspace_root().to_path_buf(), watch_tx);
        watches.restore(&state.watches);
        let mut vars = LoopVars::default();
        let mut consecutive_errors = 0usize;
        // Inputs that arrived while a step was running (the interrupt race consumes
        // input_rx, so non-interrupt messages are parked here until the next turn).
        let mut pending_inputs: Vec<LoopInput> = Vec::new();
        if had_initial_request || had_interrupted_lanes || state.history_rewritten {
            self.persist(&mut state, &lanes).await?;
        }

        loop {
            match state.status {
                HarnessStatus::Running => {}
                HarnessStatus::WaitingForInput => self.presence("waiting", "user"),
                _ => self.presence("idle", ""),
            }
            // Apply any input buffered during a step. A message that arrived mid- or
            // post-turn wakes the loop so the next step addresses it. Moving this
            // before the idle-queue flush ensures mid-run queued messages land in
            // state.queued_inputs and auto-fire immediately when the turn ends.
            if !pending_inputs.is_empty() {
                let prior_status = state.status;
                let prior_why = state.why.clone();
                let was_running = prior_status == HarnessStatus::Running;
                let mut had_user_msg = false;
                let mut wants_compact = false;
                // Mode/title/goal tweaks must hit disk so attach clients refresh —
                // without this, a lone SetMode while parked never persisted and
                // the desktop chip stayed stale until some later event.
                let mut needs_persist = false;
                let mut woke = false;
                for input in std::mem::take(&mut pending_inputs) {
                    let (inner, source) = input.unwrap_source();
                    self.note_received(source.as_ref());
                    let Some(inner) =
                        self.checklist_input(&state, inner, was_running && !lane_prompt_shown)
                    else {
                        continue;
                    };
                    match inner {
                        LoopInput::DrainQueue { id, item, receipt } => {
                            self.receive_drain(&mut state, id, item, receipt)
                        }
                        // Buffered /compact must actually run — `apply_input`
                        // treated it as a no-op, silently swallowing the request.
                        LoopInput::Compact => wants_compact = true,
                        LoopInput::SpawnLane(spec) => {
                            self.spawn_requested_lane(&mut state, &mut lanes, spec);
                            needs_persist = true;
                        }
                        LoopInput::CancelLane {
                            request_id,
                            lane_id,
                            reason,
                        } => {
                            needs_persist |= self.cancel_requested_lane(
                                &mut state,
                                &mut lanes,
                                &request_id,
                                &lane_id,
                                &reason,
                            );
                        }
                        LoopInput::RetryLane {
                            request_id,
                            lane_id,
                        } => {
                            needs_persist |= self.retry_requested_lane(
                                &mut state,
                                &mut lanes,
                                &request_id,
                                &lane_id,
                            );
                        }
                        other @ (LoopInput::Queue(_)
                        | LoopInput::Unqueue(_)
                        | LoopInput::DropQueued) => {
                            needs_persist = true;
                            self.apply_input(&mut state, other);
                        }
                        LoopInput::SteerQueued(id) => {
                            if let Some(item) = take_steerable_queued(&mut state, &id) {
                                let (text, source) = (item.text, item.source.or(source));
                                had_user_msg = true;
                                if was_running {
                                    state
                                        .messages
                                        .push(HarnessMessage::user(steer_message(&text)));
                                    Self::note_human_wait(&mut state, &text, true);
                                    state.events.push(HarnessEvent::Steer { text });
                                    self.bump_activity();
                                } else {
                                    self.accept_user_message_with_source(
                                        &mut state, &mut vars, text, source,
                                    )
                                    .await;
                                    consecutive_errors = 0;
                                }
                            } else {
                                needs_persist = true;
                            }
                        }
                        LoopInput::UserMessage(text) | LoopInput::Answer(text) => {
                            let text = text.trim().to_string();
                            if text.is_empty() {
                                continue;
                            }
                            let hold = !was_running
                                && state.status == HarnessStatus::WaitingForInput
                                && state.pending_question.is_some()
                                && is_held_envelope(&text);
                            had_user_msg |= !hold;
                            if !hold {
                                crate::coordination::envelope_consumed(
                                    self.session_id().as_deref(),
                                    &text,
                                );
                            }
                            if was_running {
                                // Mid-run steer: the step continues; fold it in.
                                state
                                    .messages
                                    .push(HarnessMessage::user(steer_message(&text)));
                                Self::note_human_wait(&mut state, &text, true);
                                state.events.push(HarnessEvent::Steer { text });
                                self.bump_activity();
                            } else if hold {
                                state.queued_inputs.push(QueuedInput {
                                    id: uuid::Uuid::new_v4().simple().to_string(),
                                    text,
                                    source: None,
                                });
                                needs_persist = true;
                            } else {
                                // The step ENDED while this was queued: it's the
                                // next real request (or the answer to the question
                                // that ended the turn), not a steer — take the full
                                // new-request path (checkpoint, budget/dedup reset,
                                // pending-question clearing).
                                self.accept_user_message_with_source(
                                    &mut state, &mut vars, text, source,
                                )
                                .await;
                                consecutive_errors = 0;
                            }
                        }
                        other => {
                            if matches!(
                                other,
                                LoopInput::SetMode(_)
                                    | LoopInput::SetTitle(_)
                                    | LoopInput::Notice(_)
                            ) {
                                needs_persist = true;
                            }
                            let wrapped = match source {
                                Some(src) => other.with_decision_source(src),
                                None => other,
                            };
                            self.apply_input(&mut state, wrapped);
                            woke |= !was_running && state.status == HarnessStatus::Running;
                        }
                    }
                }
                if had_user_msg {
                    vars.empty_reply_reprompts = 0;
                }
                if wants_compact {
                    self.run_manual_compaction(model, &mut state, &lanes)
                        .await?;
                }
                if had_user_msg || was_running || woke {
                    transition(&mut state, HarnessStatus::Running, None);
                    // Running path persists below; still flush meta now so a
                    // mid-run /mode flip reaches clients before the next step ends.
                    if needs_persist {
                        self.persist(&mut state, &lanes).await?;
                    }
                } else if wants_compact || needs_persist {
                    // Compaction ran while parked — return to the parked status
                    // rather than waking the model with nothing new.
                    transition(&mut state, prior_status, prior_why);
                    self.persist(&mut state, &lanes).await?;
                }
            }

            // Held messages (typed while a run was in flight) fire as the next
            // turn once we're idle — never into waiting_for_input, where they'd
            // answer the agent's own question.
            if state.status.is_parked()
                && state.pending_question.is_none()
                && !state.queued_inputs.is_empty()
            {
                let held = self.take_admitted_queued(&mut state);
                for (i, item) in held.into_iter().enumerate() {
                    let QueuedInput { text, source, .. } = item;
                    if i == 0 {
                        self.accept_user_message_with_source(&mut state, &mut vars, text, source)
                            .await;
                        consecutive_errors = 0;
                    } else {
                        state.messages.push(HarnessMessage::directed_user(
                            steer_message(&text),
                            source.and_then(|source| source.human_direction),
                        ));
                        Self::note_human_wait(&mut state, &text, true);
                        state.events.push(HarnessEvent::Steer { text });
                        self.bump_activity();
                    }
                }
                self.persist(&mut state, &lanes).await?;
            }

            if state.status == HarnessStatus::Running {
                if lane_prompt_shown {
                    self.record_outdated_approval(&mut state, "human", "app");
                    lane_prompt_shown = false;
                }
                if !model.is_configured() {
                    state.events.push(HarnessEvent::ModelError {
                        message:
                            "No API key configured for this model. Add one in the model settings (app: Models · TUI: /model) before sending."
                                .to_string(),
                    });
                    transition_turn_end(&mut state);
                    self.persist(&mut state, &lanes).await?;
                    continue;
                }
                let (interrupted, wants_compact) = self.drain_pending(
                    &mut state,
                    &mut lanes,
                    &mut watches,
                    &mut input_rx,
                    &mut lane_rx,
                    &mut progress_rx,
                    &mut watch_rx,
                    &mut pending_inputs,
                );
                if interrupted {
                    self.park_interrupted(&mut state, &mut lanes, &mut vars)
                        .await?;
                    continue;
                }
                if wants_compact {
                    self.run_manual_compaction(model, &mut state, &lanes)
                        .await?;
                }

                state.iterations += 1;
                self.persist(&mut state, &lanes).await?;
                self.parking.note_unsaved(false);
                if !self.parking.rest(|| !input_rx.is_empty()).await {
                    continue;
                }

                // Compact before the next model call when the last prompt exceeded the
                // budget — not just once at startup.
                self.compact_history_if_needed(model, &mut state).await?;

                // Race the step against the input channel so an interrupt cancels
                // the in-flight model call immediately — otherwise the loop only
                // notices the interrupt at the next iteration, after waiting out the
                // whole HTTP request and its retry backoff. Non-interrupt messages
                // that land mid-step are buffered and applied at the next loop top.
                // Non-interrupt messages that land mid-step are buffered and applied at the
                // next loop top. The marks anchor where this step began so we can identify
                // events and tool calls produced by the in-flight turn on interrupt.
                let _msg_mark = state.messages.len();
                let evt_mark = state.events.len();
                // Bridge approvals from the input channel to the in-flight step: while
                // a mutating tool waits (manual mode), Approve/Deny arrive here and are
                // forwarded to the step over this channel; interrupt still cancels.
                let (approval_tx, mut approval_rx) =
                    mpsc::unbounded_channel::<(ApprovalDecision, Option<DecisionSource>)>();
                let mut interrupted_by: Option<DecisionSource> = None;
                let mut unread_saved = false;
                let outcome = {
                    let step_fut = self.step(
                        model,
                        &mut state,
                        &mut lanes,
                        &mut watches,
                        &mut vars,
                        true,
                        sink.as_ref(),
                        &mut approval_rx,
                    );
                    tokio::pin!(step_fut);
                    loop {
                        tokio::select! {
                            result = &mut step_fut => break Some(result),
                            msg = input_rx.recv() => match msg.map(LoopInput::unwrap_source) {
                                Some((LoopInput::Interrupt, source)) => {
                                    interrupted_by = source;
                                    break None;
                                }
                                None => break None,
                                Some((LoopInput::Approve, source)) => {
                                    let _ = approval_tx.send((ApprovalDecision::Approve, source));
                                }
                                Some((LoopInput::ApproveAll, source)) => {
                                    let _ = approval_tx.send((ApprovalDecision::ApproveAll, source));
                                }
                                Some((LoopInput::ApproveRule, source)) => {
                                    let _ = approval_tx.send((ApprovalDecision::ApproveRule, source));
                                }
                                Some((LoopInput::Deny, source)) => {
                                    let _ = approval_tx.send((ApprovalDecision::Deny, source));
                                }
                                // Queue/unqueue/drop land after this step — `state`
                                // is borrowed by the in-flight tool/model call.
                                Some((other, source)) => {
                                    pending_inputs.push(match source {
                                        Some(src) => other.with_decision_source(src),
                                        None => other,
                                    });
                                    self.parking.note_unsaved(true);
                                }
                            },
                            _ = self.parking.hold_changed(false), if !unread_saved && !pending_inputs.is_empty() => {
                                self.save_unread(&mut pending_inputs);
                                unread_saved = true;
                            }
                            Some(request) = lane_approval_rx.recv() => lane_approvals.push_back(request),
                        }
                    }
                };

                let Some(result) = outcome else {
                    // Drain any remaining inputs buffered right before/with the interrupt
                    while let Ok(msg) = input_rx.try_recv() {
                        if !matches!(msg.inner(), LoopInput::Interrupt) {
                            pending_inputs.push(msg);
                        }
                    }
                    // Interrupted mid-step: clear the live stream sink, then close any
                    // unanswered tool calls with an interrupted result so assistant text
                    // and tool invocation records are preserved without breaking message pairing.
                    if let Some(sink) = sink.as_ref() {
                        StreamBuffer::clear(sink);
                    }
                    if let Some((ids, _)) = voice_turn_ids(&state.messages) {
                        crate::ambient::record_outcome(&ids, "interrupted");
                    }
                    let (by, via) = super::events::decision_origin(interrupted_by.as_ref(), "");
                    self.record_outdated_approval(&mut state, &by, &via);
                    repair_unanswered_tool_events(&mut state.events, evt_mark);
                    repair_unanswered_tool_calls(&mut state.messages);
                    trim_spoken_calls(&mut state, evt_mark);
                    state.history_rewritten = true;
                    self.park_interrupted(&mut state, &mut lanes, &mut vars)
                        .await?;
                    continue;
                };

                match result {
                    StepResult::Continue => {
                        consecutive_errors = 0;
                        // Step already persists after model text / each tool;
                        // flush again so end-of-step bookkeeping is on disk
                        // before the next model call.
                        self.persist(&mut state, &lanes).await?;
                    }
                    StepResult::TurnEnded {
                        kind, final_text, ..
                    } => {
                        consecutive_errors = 0;
                        state.final_text = final_text;
                        match kind {
                            TurnEndKind::Ask => transition(
                                &mut state,
                                HarnessStatus::WaitingForInput,
                                Some(StatusWhy::Question),
                            ),
                            TurnEndKind::Complete => transition_turn_end(&mut state),
                        };
                        match state.status {
                            HarnessStatus::WaitingForInput => self.presence("waiting", "user"),
                            _ => self.presence("idle", ""),
                        }
                        if matches!(kind, TurnEndKind::Complete) {
                            self.emit_turn_changes(&mut state, &mut vars).await;
                        }
                        self.persist(&mut state, &lanes).await?;
                        if self.config.memory_enabled && self.context.lane_origin().is_none() {
                            self.tidy_memory();
                        }
                        let voice_turn = state
                            .messages
                            .iter()
                            .rev()
                            .find_map(|m| match m {
                                HarnessMessage::User { content, .. } => {
                                    Some(content.contains("<ambient_turn"))
                                }
                                _ => None,
                            })
                            .unwrap_or(false);
                        if voice_turn {
                            if let Some((ids, outcome)) =
                                classify_voice_turn(&state.messages, &mut state.events)
                            {
                                crate::ambient::record_outcome(&ids, outcome);
                                if outcome != "spoken" {
                                    self.persist(&mut state, &lanes).await?;
                                }
                            }
                            crate::ambient::release_hold();
                        }
                        if matches!(kind, TurnEndKind::Complete)
                            && !voice_turn
                            && self.config.memory_enabled
                            && self.config.memory_reflect
                            && self.context.owner() == "main"
                            && self.context.agent_id().is_none()
                        {
                            match self.reflect_on_request(model, &state).await {
                                Ok(true) => {
                                    state.reflected_events = Some(state.events.len());
                                    self.persist(&mut state, &lanes).await?;
                                }
                                Ok(false) => {}
                                Err(e) => self.debug_log(&format!(
                                    "memory reflection failed (non-fatal): {e}"
                                )),
                            }
                        }
                    }
                    StepResult::ModelError { message, class, .. } => {
                        state.events.push(HarnessEvent::ModelError { message });
                        // A limit pauses the session (and any goal) rather than failing it.
                        if class == crate::routing::ErrorClass::Limit {
                            let resets = state
                                .rate_limit
                                .as_ref()
                                .map(|r| crate::routing::reset_from(Some(r)));
                            transition(&mut state, HarnessStatus::Idle, Some(class.why(resets)));
                            self.persist(&mut state, &lanes).await?;
                            continue;
                        }
                        if class != crate::routing::ErrorClass::Transient {
                            transition(&mut state, HarnessStatus::Failed, Some(class.why(None)));
                            self.persist(&mut state, &lanes).await?;
                            break;
                        }
                        // Race the recovery backoff against the input channel so
                        // Esc cancels during the wait instead of after it.
                        let action = {
                            let recover_fut = self.recover(&mut state, &mut consecutive_errors);
                            tokio::pin!(recover_fut);
                            loop {
                                tokio::select! {
                                    a = &mut recover_fut => break Some(a),
                                    msg = input_rx.recv() => match msg {
                                        None => break None,
                                        Some(m) if matches!(m.inner(), LoopInput::Interrupt) => break None,
                                        Some(other) => pending_inputs.push(other),
                                    }
                                }
                            }
                        };
                        match action {
                            None => {
                                while let Ok(msg) = input_rx.try_recv() {
                                    if !matches!(msg.inner(), LoopInput::Interrupt) {
                                        pending_inputs.push(msg);
                                    }
                                }
                                self.park_interrupted(&mut state, &mut lanes, &mut vars)
                                    .await?;
                                continue;
                            }
                            Some(RecoveryAction::Retry) => {
                                self.persist(&mut state, &lanes).await?;
                            }
                            Some(RecoveryAction::GiveUp) => {
                                transition(
                                    &mut state,
                                    HarnessStatus::Failed,
                                    Some(StatusWhy::GaveUp),
                                );
                                self.persist(&mut state, &lanes).await?;
                                break;
                            }
                        }
                    }
                }
            } else {
                // Idle or WaitingForInput. When a goal is Active and we're Idle (not
                // blocked on a question), DRIVE the loop forward instead of waiting —
                // but a queued real input or a lane report is handled first (biased).
                if !lane_prompt_shown
                    && state.pending_question.is_none()
                    && let Some(request) = lane_approvals.front()
                {
                    state.events.push(HarnessEvent::ApprovalRequest {
                        tool_name: request.tool_name.clone(),
                        summary: format!("lane «{}» · {}", request.lane, request.summary),
                        index: 1,
                        total: lane_approvals.len(),
                        title: None,
                        reason: None,
                        rule: None,
                        command: None,
                    });
                    transition(
                        &mut state,
                        HarnessStatus::WaitingForInput,
                        Some(StatusWhy::Approval),
                    );
                    self.presence("waiting", "user");
                    lane_prompt_shown = true;
                    self.persist(&mut state, &lanes).await?;
                }
                self.parking.note_unsaved(false);
                self.parking.at_boundary(&input_rx, true);
                self.parking.park(
                    &input_rx,
                    state.status.is_parked()
                        && state.queued_inputs.is_empty()
                        && state.pending_question.is_none(),
                );
                tokio::select! {
                    biased;
                    input = input_rx.recv() => { self.parking.wake().await; match input.map(LoopInput::unwrap_source) {
                        Some((LoopInput::UserMessage(text) | LoopInput::Answer(text), source)) => {
                            self.note_received(source.as_ref());
                            let text = text.trim().to_string();
                            if text.is_empty() {
                                continue;
                            }
                            if state.status == HarnessStatus::WaitingForInput
                                && state.pending_question.is_some()
                                && is_held_envelope(&text)
                            {
                                state.queued_inputs.push(QueuedInput {
                                    id: uuid::Uuid::new_v4().simple().to_string(),
                                    text,
                                    source: None,
                                });
                                self.persist(&mut state, &lanes).await?;
                                continue;
                            }
                            if lane_prompt_shown {
                                let (by, via) = super::events::decision_origin(source.as_ref(), &text);
                                self.record_outdated_approval(&mut state, &by, &via);
                                lane_prompt_shown = false;
                            }
                            crate::coordination::envelope_consumed(self.session_id().as_deref(), &text);
                            self.accept_user_message_with_source(&mut state, &mut vars, text, source).await;
                            consecutive_errors = 0;
                            self.persist(&mut state, &lanes).await?;
                        }
                        Some((LoopInput::Notice(event), _)) => {
                            self.record_notice(&mut state, event);
                            self.persist(&mut state, &lanes).await?;
                        }
                        Some((LoopInput::ContinueLean, _)) => {
                            self.continue_lean(&mut state);
                            self.persist(&mut state, &lanes).await?;
                        }
                        Some((LoopInput::Compact, source)) => {
                            let (by, via) = super::events::decision_origin(source.as_ref(), "");
                            if lane_prompt_shown {
                                self.record_outdated_approval(&mut state, &by, &via);
                                lane_prompt_shown = false;
                            }
                            self.record_outdated_question(&mut state, &by, &via);
                            let (prior_status, prior_why) = (state.status, state.why.clone());
                            self.run_manual_compaction(model, &mut state, &lanes).await?;
                            state.pending_question = None;
                            if prior_status.is_parked() {
                                transition(&mut state, prior_status, prior_why);
                            } else {
                                transition(&mut state, HarnessStatus::Idle, Some(StatusWhy::Interrupted));
                            }
                            self.persist(&mut state, &lanes).await?;
                        }
                        Some((LoopInput::Wait { on, until }, _)) => {
                            transition(
                                &mut state,
                                HarnessStatus::Idle,
                                Some(StatusWhy::WaitingOn {
                                    on: Some(on),
                                    until: Some(until),
                                }),
                            );
                            self.persist(&mut state, &lanes).await?;
                        }
                        Some((LoopInput::SetMode(mode), _)) => {
                            state.approval_mode = mode;
                            self.persist(&mut state, &lanes).await?;
                        }
                        Some((LoopInput::SetTitle(title), _)) => {
                            let t = title.trim();
                            state.title = if t.is_empty() { None } else { Some(t.to_string()) };
                            self.persist(&mut state, &lanes).await?;
                        }
                        Some((LoopInput::Rewind { checkpoint }, source)) => {
                            let (by, via) = super::events::decision_origin(source.as_ref(), "");
                            if lane_prompt_shown {
                                self.record_outdated_approval(&mut state, &by, &via);
                                lane_prompt_shown = false;
                            }
                            self.record_outdated_question(&mut state, &by, &via);
                            match state.apply_checkpoint_rewind(&checkpoint) {
                                Ok(_) => self.persist(&mut state, &lanes).await?,
                                Err(_) => {
                                    // Unknown checkpoint id — leave state unchanged.
                                }
                            }
                        }
                        // Idle: the only thing to approve is a lane's request.
                        // Lane prompts offer no rule, so approve_rule is a plain approve.
                        Some((decision @ (LoopInput::Approve | LoopInput::ApproveAll | LoopInput::ApproveRule | LoopInput::Deny), source)) => {
                            if lane_prompt_shown
                                && self.answers_pending_approval(&state, source.as_ref())
                                && let Some(request) = lane_approvals.pop_front()
                            {
                                let (by, via) = super::events::decision_origin(source.as_ref(), "");
                                let outcome = match decision {
                                    LoopInput::Approve | LoopInput::ApproveRule => "approved",
                                    LoopInput::ApproveAll => "approved_all",
                                    LoopInput::Deny => "denied",
                                    _ => "denied",
                                };
                                self.record_decision(&mut state, "approval", outcome, None, &by, &via);
                                let _ = request.reply.send(!matches!(decision, LoopInput::Deny));
                                lane_prompt_shown = false;
                                if state.status == HarnessStatus::WaitingForInput && state.pending_question.is_none() {
                                    transition_turn_end(&mut state);
                                }
                                self.persist(&mut state, &lanes).await?;
                            }
                        }
                        Some((LoopInput::DrainQueue {id,item,receipt}, _)) => self.receive_drain(&mut state,id,item,receipt),
                        Some((LoopInput::Queue(item), source)) => {
                            self.note_received(source.as_ref());
                            queue_held(&mut state, item);
                            self.persist(&mut state, &lanes).await?;
                        }
                        Some((LoopInput::Unqueue(id), _)) => {
                            take_queued(&mut state, &id);
                            self.persist(&mut state, &lanes).await?;
                        }
                        Some((LoopInput::SteerQueued(id), source)) => {
                            if let Some(item) = take_steerable_queued(&mut state, &id) {
                                let (text, source) = (item.text, item.source.or(source));
                                if lane_prompt_shown {
                                    let (by, via) = super::events::decision_origin(source.as_ref(), &text);
                                    self.record_outdated_approval(&mut state, &by, &via);
                                    lane_prompt_shown = false;
                                }
                                self.accept_user_message_with_source(&mut state, &mut vars, text, source).await;
                                consecutive_errors = 0;
                            }
                            self.persist(&mut state, &lanes).await?;
                        }
                        Some((LoopInput::DropQueued, _)) => {
                            if !state.queued_inputs.is_empty() {
                                state.drop_queued();
                                self.persist(&mut state, &lanes).await?;
                            }
                        }
                        Some((LoopInput::Interrupt, source)) => {
                            let (by, via) = super::events::decision_origin(source.as_ref(), "");
                            if lane_prompt_shown {
                                self.record_outdated_approval(&mut state, &by, &via);
                                lane_prompt_shown = false;
                            }
                            self.record_outdated_question(&mut state, &by, &via);
                            self.park_interrupted(&mut state, &mut lanes, &mut vars).await?;
                        }
                        Some((LoopInput::SpawnLane(spec), _)) => {
                            self.spawn_requested_lane(&mut state, &mut lanes, spec);
                            self.persist(&mut state, &lanes).await?;
                        }
                        Some((LoopInput::Sourced { .. }, _)) => unreachable!("unwrapped above"),
                        Some((LoopInput::CancelLane {
                            request_id,
                            lane_id,
                            reason,
                        }, _)) => {
                            if self.cancel_requested_lane(
                                &mut state,
                                &mut lanes,
                                &request_id,
                                &lane_id,
                                &reason,
                            ) {
                                self.persist(&mut state, &lanes).await?;
                            }
                        }
                        Some((LoopInput::RetryLane {
                            request_id,
                            lane_id,
                        }, _)) => {
                            if self.retry_requested_lane(
                                &mut state,
                                &mut lanes,
                                &request_id,
                                &lane_id,
                            ) {
                                self.persist(&mut state, &lanes).await?;
                            }
                        }
                        None => {
                            if !state.status.is_parked() {
                                transition(&mut state, HarnessStatus::Idle, Some(StatusWhy::Interrupted));
                            }
                            self.persist(&mut state, &lanes).await?;
                            break;
                        }
                    }},
                    Some(request) = lane_approval_rx.recv() => {self.parking.wake().await; lane_approvals.push_back(request)},
                    Some(result) = lane_rx.recv() => {
                    self.parking.wake().await;
                        self.inject_lane_result(&mut state, &mut lanes, &result);
                        // A lane reporting in while idle is new information to act on.
                        if state.status.is_parked() {
                            transition(&mut state, HarnessStatus::Running, None);
                        }
                        self.persist(&mut state, &lanes).await?;
                    }
                    Some(progress) = progress_rx.recv() => {
                    self.parking.wake().await;
                        lanes.record_progress(&progress);
                        if progress.kind == "message" {
                            self.inject_lane_message(&mut state, &lanes, &progress);
                            if state.status.is_parked() {
                                transition(&mut state, HarnessStatus::Running, None);
                            }
                        }
                        self.persist(&mut state, &lanes).await?;
                    }
                    Some(event) = watch_rx.recv() => {
                    self.parking.wake().await;
                        // A watched file grew (and matched its filter) while idle —
                        // wake the agent with the appended text.
                        self.inject_watch_event(&mut state, &mut watches, &event);
                        if state.status.is_parked() {
                            transition(&mut state, HarnessStatus::Running, None);
                        }
                        consecutive_errors = 0;
                        self.persist(&mut state, &lanes).await?;
                    }
                }
            }
        }

        self.presence("idle", "");
        Ok(state)
    }
}

impl CodingHarness {
    pub(super) async fn recover(
        &self,
        state: &mut HarnessState,
        consecutive_errors: &mut usize,
    ) -> RecoveryAction {
        *consecutive_errors += 1;
        let max = self.config.max_consecutive_recovery;
        if *consecutive_errors > max {
            return RecoveryAction::GiveUp;
        }
        if max > 0 && *consecutive_errors == max {
            // Last chance: inject a runtime correction, then let the loop retry.
            let correction = RuntimeCorrectionKind::LlmRequestFailed;
            state.events.push(HarnessEvent::SystemDecision {
                step: correction.step().to_string(),
                reasoning: correction.reasoning().to_string(),
            });
            state.messages.push(HarnessMessage::System {
                content: correction.reasoning().to_string(),
            });
            return RecoveryAction::Retry;
        }
        sleep(backoff_delay(
            *consecutive_errors,
            self.config.recovery_base_ms,
            self.config.recovery_max_ms,
        ))
        .await;
        RecoveryAction::Retry
    }

    /// Append a line to `<state_dir>/debug.log` for tracing model/loop behaviour.
    /// No-op when no state path is configured.
    pub(super) fn lane_progress(&self, kind: &str, text: impl Into<String>) {
        let (Some(tx), Some(id)) = (&self.config.progress_tx, &self.config.progress_id) else {
            return;
        };
        let _ = tx.send(crate::lanes::LaneProgress {
            id: id.clone(),
            kind: kind.to_string(),
            text: text.into(),
        });
    }

    pub(super) fn debug_log(&self, line: &str) {
        let Some(path) = self.config.state_path.as_ref() else {
            return;
        };
        let Some(dir) = path.parent() else {
            return;
        };
        let log_path = dir.join("debug.log");
        let stamp = Utc::now().format("%H:%M:%S%.3f");
        if let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
        {
            use std::io::Write;
            let _ = writeln!(file, "{stamp} {line}");
        }
    }
}

pub(super) fn backoff_delay(attempt: usize, base_ms: u64, max_ms: u64) -> Duration {
    let shift = (attempt.saturating_sub(1)).min(7) as u32;
    let delay = base_ms
        .max(1)
        .saturating_mul(1u64 << shift)
        .min(max_ms.max(1));
    Duration::from_millis(delay)
}

impl CodingHarness {
    async fn park_interrupted(
        &self,
        state: &mut HarnessState,
        lanes: &mut LaneManager,
        vars: &mut LoopVars,
    ) -> Result<(), ToolError> {
        vars.pending_checkpoint = None;
        vars.turn_start = None;
        vars.turn_open = false;
        state.pending_question = None;
        super::events::cancel_lanes_for_interrupt(state, lanes);
        transition(state, HarnessStatus::Idle, Some(StatusWhy::Interrupted));
        state.events.push(HarnessEvent::SystemDecision {
            step: "interrupted".to_string(),
            reasoning: "User interrupted the run.".to_string(),
        });
        self.persist(state, lanes).await?;
        Ok(())
    }
}

fn is_speak_tool(name: &str) -> bool {
    name == "speak" || name.ends_with("__speak")
}

fn trim_spoken_calls(state: &mut HarnessState, evt_mark: usize) {
    for message in state.messages.iter_mut().rev() {
        match message {
            HarnessMessage::User { .. } => break,
            HarnessMessage::Assistant { tool_calls, .. } => {
                for call in tool_calls.iter_mut().filter(|c| is_speak_tool(&c.name)) {
                    if let Some((heard, note)) = call
                        .arguments
                        .get("text")
                        .and_then(|t| t.as_str())
                        .and_then(crate::speech::cut_view)
                    {
                        call.arguments["text"] = serde_json::Value::String(heard);
                        call.arguments["cut_off_by_user"] = serde_json::Value::String(note.into());
                    }
                }
            }
            _ => {}
        }
    }
    let from = evt_mark.min(state.events.len());
    for event in state.events[from..].iter_mut() {
        if let HarnessEvent::ToolCall {
            tool_name,
            arguments,
        } = event
            && is_speak_tool(tool_name)
            && let Some((heard, note)) = arguments
                .get("text")
                .and_then(|t| t.as_str())
                .and_then(crate::speech::cut_view)
        {
            arguments["text"] = serde_json::Value::String(heard);
            arguments["cut_off_by_user"] = serde_json::Value::String(note.into());
        }
    }
}

/// Ids of the latest user message when it is an ambient turn (resumes carry none).
fn voice_turn_ids(messages: &[HarnessMessage]) -> Option<(Vec<String>, bool)> {
    let content = messages.iter().rev().find_map(|m| match m {
        HarnessMessage::User { content, .. } => Some(content),
        _ => None,
    })?;
    let turn = content.contains("<ambient_turn");
    if !turn && !content.contains("<ambient_resume") {
        return None;
    }
    let ids = content
        .find(" ids=\"")
        .map(|i| &content[i + 6..])
        .and_then(|rest| rest.split('"').next())
        .map(|v| {
            v.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    Some((ids, turn))
}

/// Outcome of a delivered voice turn; marks its closing assistant text quiet when nothing was spoken.
fn classify_voice_turn(
    messages: &[HarnessMessage],
    events: &mut [HarnessEvent],
) -> Option<(Vec<String>, &'static str)> {
    let (ids, turn) = voice_turn_ids(messages)?;
    if !turn {
        return None;
    }
    let spoke = messages
        .iter()
        .rev()
        .take_while(|m| !matches!(m, HarnessMessage::User { .. }))
        .any(|m| matches!(m, HarnessMessage::Assistant { tool_calls, .. } if tool_calls.iter().any(|c| is_speak_tool(&c.name))));
    if spoke {
        return Some((ids, "spoken"));
    }
    let last = events
        .iter_mut()
        .rev()
        .take_while(|e| !matches!(e, HarnessEvent::UserInput { .. }))
        .find_map(|e| match e {
            HarnessEvent::AssistantText { text, quiet } if !text.trim().is_empty() => Some(quiet),
            _ => None,
        });
    match last {
        Some(quiet) => {
            *quiet = true;
            Some((ids, "typed"))
        }
        None => Some((ids, "quiet")),
    }
}

#[cfg(test)]
mod outcome_tests {
    use super::*;
    use crate::llm::ToolCallRecord;

    fn user() -> HarnessMessage {
        HarnessMessage::User {
            human_direction: None,
            content: "<ambient_turn mode=\"active\" ids=\"x,y\" parts=\"2\">hi</ambient_turn>"
                .into(),
        }
    }

    fn text(s: &str) -> HarnessEvent {
        HarnessEvent::AssistantText {
            text: s.into(),
            quiet: false,
        }
    }

    fn quiet_flags(events: &[HarnessEvent]) -> Vec<bool> {
        events
            .iter()
            .filter_map(|e| {
                if let HarnessEvent::AssistantText { quiet, .. } = e {
                    Some(*quiet)
                } else {
                    None
                }
            })
            .collect()
    }

    #[test]
    fn outcomes_spoken_typed_quiet() {
        let speak = HarnessMessage::Assistant {
            content: String::new(),
            tool_calls: vec![ToolCallRecord {
                id: "1".into(),
                name: "speak".into(),
                arguments: serde_json::json!({"text": "hi"}),
                signature: None,
                origin_model: None,
            }],
        };
        let mut events = vec![HarnessEvent::UserInput { text: "t".into() }, text("done")];
        let (ids, outcome) = classify_voice_turn(&[user(), speak], &mut events).unwrap();
        assert_eq!(
            (ids, outcome),
            (vec!["x".to_string(), "y".to_string()], "spoken")
        );
        assert_eq!(quiet_flags(&events), vec![false]);

        let reply = HarnessMessage::Assistant {
            content: "no reply needed".into(),
            tool_calls: vec![],
        };
        let mut events = vec![
            HarnessEvent::UserInput { text: "t".into() },
            text("no reply needed"),
        ];
        assert_eq!(
            classify_voice_turn(&[user(), reply.clone()], &mut events)
                .unwrap()
                .1,
            "typed"
        );
        assert_eq!(quiet_flags(&events), vec![true]);

        let mut events = vec![HarnessEvent::UserInput { text: "t".into() }];
        assert_eq!(
            classify_voice_turn(&[user()], &mut events).unwrap().1,
            "quiet"
        );

        let typed = [HarnessMessage::user("hello".into()), reply];
        assert!(classify_voice_turn(&typed, &mut []).is_none());
    }

    #[tokio::test]
    async fn park_interrupted_cancels_running_lanes_and_requires_scope_revalidation() {
        let dir = tempfile::tempdir().unwrap();
        let harness = CodingHarness::new(
            HarnessConfig {
                memory_enabled: false,
                ..HarnessConfig::default()
            },
            ToolRegistry::new(),
            ToolContext::new(dir.path()).unwrap(),
        );
        let lane: LaneRecord = serde_json::from_value(serde_json::json!({
            "id": "lane-scope",
            "title": "implementation slice",
            "status": "running",
            "started_at": "2026-12-20T00:00:00Z"
        }))
        .unwrap();
        let (lane_tx, _lane_rx) = mpsc::unbounded_channel();
        let (progress_tx, _progress_rx) = mpsc::unbounded_channel();
        let mut lanes = LaneManager::new(
            None,
            dir.path().to_path_buf(),
            dir.path().join("lanes"),
            lane_tx,
            progress_tx,
            None,
        )
        .with_records(vec![lane]);
        let mut state = HarnessState::default();

        harness
            .park_interrupted(&mut state, &mut lanes, &mut LoopVars::default())
            .await
            .unwrap();

        assert_eq!(lanes.records()[0].status, LaneStatus::Cancelled);
        assert!(state.events.iter().any(|event| matches!(
            event,
            HarnessEvent::LaneCancelled { id, reason, .. }
                if id == "lane-scope" && reason.contains("revalidate scope before resuming")
        )));
        assert!(state.messages.iter().any(|message| matches!(
            message,
            HarnessMessage::User { content, .. }
                if content.contains("<lane_report")
                    && content.contains("lane-scope")
                    && content.to_lowercase().contains("revalidate the current scope")
        )));
    }

    #[test]
    fn quiet_is_omitted_from_json_when_false() {
        assert_eq!(serde_json::to_value(text("a")).unwrap().get("quiet"), None);
        let q = HarnessEvent::AssistantText {
            text: "a".into(),
            quiet: true,
        };
        assert_eq!(serde_json::to_value(q).unwrap()["quiet"], true);
    }
}
