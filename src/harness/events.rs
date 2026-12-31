use super::*;

impl CodingHarness {
    pub(super) fn note_human_wait(state: &mut HarnessState, text: &str, steered: bool) {
        if let Some(thread_id) = crate::serve::human_dm_thread(text) {
            state.human_waiting.push(HumanWait {
                thread_id,
                since: Utc::now().to_rfc3339(),
                steered,
            });
        }
    }

    pub(super) async fn accept_user_message_with_source(
        &self,
        state: &mut HarnessState,
        vars: &mut LoopVars,
        text: String,
        source: Option<DecisionSource>,
    ) {
        if !crate::envelope::is(&text, "daemon_restart") && state.pending_question.is_none() {
            crate::review_limits::accept(&self.context, &text, source.as_ref());
        }
        if text.contains("<ambient_turn") {
            crate::ambient::mark_last("loop_accept");
        }
        let answering =
            state.status == HarnessStatus::WaitingForInput && state.pending_question.is_some();
        if answering {
            let (outcome, answer) = parse_question_answer(&text);
            let (by, via) = decision_origin(source.as_ref(), &text);
            self.record_decision(state, "question", &outcome, answer, &by, &via);
        }
        // Snapshot the workspace before acting on a NEW request, so the whole turn
        // (direct edits + any lane changes + bash) can be rewound. An answer
        // continues a turn already checkpointed.
        if !answering {
            // First real request seeds the session title (app sessions open
            // empty, so title starts blank).
            if state
                .title
                .as_deref()
                .map(str::trim)
                .is_none_or(str::is_empty)
            {
                let label: String = crate::session::request_label(&text)
                    .chars()
                    .take(120)
                    .collect();
                state.title = Some(label).filter(|t| !t.trim().is_empty());
            }
            self.finish_checkpoint(state, vars).await;
            self.begin_checkpoint(state, vars, &text);
            // Fresh request: prior-turn loop/failure state belongs to the past run,
            // and the first step restates the current state.
            vars.bash_outputs.clear();
            if !text.contains("<ambient_turn") {
                vars.reminded.clear();
            }
            vars.file_reads.clear();
            vars.silent_turns = 0;
            vars.edits_since_check = 0;
            vars.rewrites.clear();
            vars.turns_this_request = 0;
            vars.capacity_nudged = false;
            vars.consecutive_failed_turns = 0;
        }
        state.pending_question = None;
        let content = if answering {
            crate::envelope::Envelope::new("answer")
                .child("body", &text)
                .render()
        } else {
            self.with_lead_digest(&mut state.unsaved_updates, &text)
        };
        state.messages.push(HarnessMessage::User {
            content,
            human_direction: source.and_then(|source| source.human_direction),
        });
        Self::note_human_wait(state, &text, false);
        // Shutdown already logged a visible `daemon_restart` decision; keep
        // the resume envelope in model messages without duplicating it in UI.
        if !crate::envelope::is(&text, "daemon_restart") {
            state.events.push(HarnessEvent::UserInput { text });
        }
        transition(state, HarnessStatus::Running, None);
        vars.empty_reply_reprompts = 0;
        self.bump_activity();
    }

    pub(super) fn record_decision(
        &self,
        state: &mut HarnessState,
        request: &str,
        outcome: &str,
        answer: Option<String>,
        by: &str,
        via: &str,
    ) {
        self.record_decision_with_rule(state, request, outcome, answer, by, via, None);
    }

    /// [`Self::record_decision`], naming the allow-rule granted with it.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn record_decision_with_rule(
        &self,
        state: &mut HarnessState,
        request: &str,
        outcome: &str,
        answer: Option<String>,
        by: &str,
        via: &str,
        rule: Option<String>,
    ) {
        let event_kind = if request == "question" {
            "user_question"
        } else {
            "approval_request"
        };
        let request_pos = state.events.iter().rposition(|event| match event {
            HarnessEvent::UserQuestion { .. } => request == "question",
            HarnessEvent::ApprovalRequest { .. } => request == "approval",
            _ => false,
        });
        if let Some(pos) = request_pos
            && state.events[pos + 1..]
                .iter()
                .any(|event| event.settles(request))
        {
            return;
        }
        let db_meta = self.store().zip(self.session_id()).and_then(|(store, id)| {
            store
                .latest_attention_request_meta(&id, event_kind)
                .ok()
                .flatten()
        });
        let request_id = db_meta
            .as_ref()
            .map(|(id, _)| id.clone())
            .unwrap_or_default();
        if !request_id.is_empty()
            && state.events.iter().any(|event| {
                matches!(
                    event,
                    HarnessEvent::Decision {
                        request: r,
                        request_id: rid,
                        ..
                    } if r == request && rid == &request_id
                )
            })
        {
            return;
        }
        let (tool_name, summary) = if request == "approval" {
            let from_state = state.events.iter().rev().find_map(|event| match event {
                HarnessEvent::ApprovalRequest {
                    tool_name, summary, ..
                } => Some((Some(tool_name.clone()), Some(summary.clone()))),
                _ => None,
            });
            from_state.unwrap_or_else(|| {
                let payload = db_meta.as_ref().map(|(_, p)| p);
                (
                    payload
                        .and_then(|p| p.get("tool_name"))
                        .and_then(|v| v.as_str())
                        .map(str::to_string),
                    payload
                        .and_then(|p| p.get("summary"))
                        .and_then(|v| v.as_str())
                        .map(str::to_string),
                )
            })
        } else {
            (None, None)
        };
        state.events.push(HarnessEvent::Decision {
            request: request.to_string(),
            request_id,
            outcome: outcome.to_string(),
            answer,
            tool_name,
            summary: summary.map(|s| super::prompts::decided_summary(&s)),
            by: by.to_string(),
            via: via.to_string(),
            at: Utc::now().timestamp(),
            rule,
        });
    }

    /// A call that an allow-rule approved without asking: a Decision with no
    /// request before it, so no card, attention row or notification.
    pub(super) fn record_rule_decision(
        state: &mut HarnessState,
        tool_name: &str,
        summary: String,
        rule: String,
    ) {
        state.events.push(HarnessEvent::Decision {
            request: "approval".into(),
            request_id: String::new(),
            outcome: "approved".into(),
            answer: None,
            tool_name: Some(tool_name.to_string()),
            summary: Some(super::prompts::decided_summary(&summary)),
            by: "rule".into(),
            via: RULE_VIA.into(),
            at: Utc::now().timestamp(),
            rule: Some(rule),
        });
    }

    /// The allow-rule offered by the pending approval request, if any.
    pub(super) fn pending_request_rule(
        state: &HarnessState,
    ) -> Option<super::allow_rules::AllowRule> {
        if !Self::has_pending_approval_event(state) {
            return None;
        }
        state.events.iter().rev().find_map(|e| match e {
            HarnessEvent::ApprovalRequest { rule, .. } => Some(rule.clone()),
            _ => None,
        })?
    }

    /// Grant the pending request's rule (approve_rule) and return its label
    /// for the Decision; None when the request offered no rule.
    pub(super) fn grant_pending_rule(state: &mut HarnessState) -> Option<String> {
        let rule = Self::pending_request_rule(state)?;
        let label = rule.label.clone();
        super::allow_rules::grant(&mut state.allow_rules, rule);
        Some(label)
    }

    pub(super) fn has_pending_approval_event(state: &HarnessState) -> bool {
        pending_approval_index(&state.events).is_some()
    }

    /// Whether a decision may settle the approval waiting now. One that names a
    /// request settles only that request; checked where decisions are applied
    /// because the waiting request can change while a decision is in flight.
    pub(super) fn answers_pending_approval(
        &self,
        state: &HarnessState,
        source: Option<&DecisionSource>,
    ) -> bool {
        let Some(wanted) = source.and_then(|source| source.request_id.as_deref()) else {
            return true;
        };
        let current = self.pending_approval_id(state);
        if current.as_deref() == Some(wanted) {
            return true;
        }
        eprintln!(
            "[approval] {}: dropped a decision for {wanted:?}; waiting now: {}",
            self.session_id().unwrap_or_default(),
            current.as_deref().unwrap_or("none")
        );
        false
    }

    fn pending_approval_id(&self, state: &HarnessState) -> Option<String> {
        let at = pending_approval_index(&state.events)?;
        let stamp = self
            .store()?
            .event_stamps(&self.session_id()?, at, at + 1)
            .ok()?
            .pop()??;
        Some(format!("{at}:{stamp}"))
    }

    pub(super) fn record_outdated_approval(&self, state: &mut HarnessState, by: &str, via: &str) {
        if Self::has_pending_approval_event(state) {
            self.record_decision(state, "approval", "outdated", None, by, via);
        }
    }

    pub(super) fn record_outdated_question(&self, state: &mut HarnessState, by: &str, via: &str) {
        if state.pending_question.is_some() {
            self.record_decision(state, "question", "outdated", None, by, via);
        }
    }

    /// Run a user-requested compaction pass now, surfacing the compaction UI
    /// (Running + the pass event). Leaves `state.status` Running; callers decide
    /// what follows and persist it.
    pub(super) async fn run_manual_compaction(
        &self,
        model: &mut dyn AgentModel,
        state: &mut HarnessState,
        lanes: &LaneManager,
    ) -> Result<(), ToolError> {
        let before_len = state.messages.len();
        transition(state, HarnessStatus::Running, None);
        state.compacting = true;
        self.persist(state, lanes).await?;
        let result = self.compact_history_agentic(model, state, true).await;
        state.compacting = false;
        result?;
        if state.messages.len() >= before_len {
            state.events.push(HarnessEvent::SystemDecision {
                step: "history_compaction_skipped".to_string(),
                reasoning: "Manual compaction ran, but there was no additional older history left to shrink beyond the preserved recent tail.".to_string(),
            });
        }
        Ok(())
    }

    /// Attachments in the messages the user sent since the model last spoke.
    /// Clients mark them with `[attached image — …: /path]` and
    /// `[attached file — …: /path]`; the marker becomes a plain description
    /// (`[attached image: /path]`) so it reads as the user's material rather than
    /// an instruction, and each image is opened on the model's behalf with a
    /// `view_image` call right after, so the model sees it with the message.
    pub(super) async fn expand_attachments(&self, state: &mut HarnessState) {
        static MARKER: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
            regex::Regex::new(r"\[attached (image|file) — [^\]/]*(/[^\]]+)\]").expect("valid regex")
        });
        let tail_start = state
            .messages
            .iter()
            .rposition(|m| matches!(m, HarnessMessage::Assistant { .. }))
            .map_or(0, |i| i + 1);
        let mut images = Vec::new();
        for message in &mut state.messages[tail_start..] {
            let HarnessMessage::User { content, .. } = message else {
                continue;
            };
            if !MARKER.is_match(content) {
                continue;
            }
            *content = MARKER
                .replace_all(content, |caps: &regex::Captures| {
                    let path = caps[2].trim();
                    if &caps[1] == "image" && !images.iter().any(|p| p == path) {
                        images.push(path.to_string());
                    }
                    format!("[attached {}: {path}]", &caps[1])
                })
                .into_owned();
        }
        if images.is_empty() || !self.tools.contains("view_image") {
            return;
        }
        let calls: Vec<crate::llm::ToolCallRecord> = images
            .iter()
            .enumerate()
            .map(|(i, path)| crate::llm::ToolCallRecord {
                id: format!("attachment_{}_{i}", state.iterations),
                name: "view_image".to_string(),
                arguments: json!({ "path": path }),
                signature: None,
                origin_model: None,
            })
            .collect();
        state.messages.push(HarnessMessage::Assistant {
            content: String::new(),
            tool_calls: calls.clone(),
        });
        for call in calls {
            let content = match self
                .tools
                .execute(&self.context, "view_image", call.arguments)
                .await
            {
                Ok(result) => result.value,
                Err(error) => json!({
                    "schema_version": 1,
                    "status": "error",
                    "error": { "code": "tool_execution_error", "message": error.to_string() },
                }),
            };
            state.messages.push(HarnessMessage::ToolResult {
                tool_call_id: call.id,
                tool_name: "view_image".to_string(),
                content,
            });
        }
    }

    /// Stamp base64 image bytes onto vision tool results so the model can SEE the
    /// image (`view_image` results, which carry `/data/mime` and a path). Done per-turn on
    /// the cloned request only (never persisted).
    pub(super) fn inline_images(&self, messages: &mut [HarnessMessage], supports_images: bool) {
        use base64::{Engine, engine::general_purpose::STANDARD};
        // Skip absurdly large images so a request can't balloon unboundedly.
        const MAX_IMAGE_BYTES: usize = 5 * 1024 * 1024;
        // Inlined images cost their image tokens again on EVERY subsequent turn,
        // so a long session that read a few screenshots pays for all of them
        // forever. Age out by TURN, not by count: everything the model read in
        // the last few assistant turns stays visible (a 10-screenshot batch is
        // still fully visible while it's being worked on); older results carry a
        // note instead — the model re-reads if it truly needs one back.
        const IMAGE_TURN_WINDOW: usize = 3;
        // Safety cap across the inlined set so one batch can't balloon a request.
        const MAX_TOTAL_IMAGE_BYTES: usize = 24 * 1024 * 1024;

        let is_vision_result =
            |tool_name: &str| matches!(tool_name, "view_image" | "canvas_thumbnail" | "code");

        let mut assistant_turns = 0usize;
        let mut cutoff = 0usize;
        for (i, m) in messages.iter().enumerate().rev() {
            if matches!(m, HarnessMessage::Assistant { .. }) {
                assistant_turns += 1;
                if assistant_turns >= IMAGE_TURN_WINDOW {
                    cutoff = i;
                    break;
                }
            }
        }
        // Budget pass, newest first, so when a batch exceeds the total cap it's
        // the OLDEST images that drop to notes.
        let mut allowed: std::collections::HashSet<usize> = std::collections::HashSet::new();
        let mut total_inlined = 0usize;
        for (index, message) in messages.iter().enumerate().rev() {
            let HarnessMessage::ToolResult {
                tool_name, content, ..
            } = message
            else {
                continue;
            };
            if !is_vision_result(tool_name) || index < cutoff {
                continue;
            }
            let Some(path) = content.pointer("/data/path").and_then(Value::as_str) else {
                continue;
            };
            let Ok(resolved) = self.context.resolve_workspace_path(path) else {
                continue;
            };
            let Ok(len) = std::fs::metadata(&resolved).map(|m| m.len() as usize) else {
                continue;
            };
            if len == 0 || len > MAX_IMAGE_BYTES || total_inlined + len > MAX_TOTAL_IMAGE_BYTES {
                continue;
            }
            total_inlined += len;
            allowed.insert(index);
        }
        for (index, message) in messages.iter_mut().enumerate() {
            let HarnessMessage::ToolResult {
                tool_name, content, ..
            } = message
            else {
                continue;
            };
            if !is_vision_result(tool_name) {
                continue;
            }
            let Some(path) = content
                .pointer("/data/path")
                .and_then(Value::as_str)
                .map(str::to_string)
            else {
                continue;
            };
            // Text-only model: never inline image bytes (it 400s and poisons every
            // later turn). Leave a note so the model knows an image was read.
            if !supports_images {
                if let Some(data) = content.get_mut("data").and_then(Value::as_object_mut) {
                    data.insert(
                        "image_note".to_string(),
                        Value::String(format!(
                            "[image at {path} not shown: the current model is text-only]"
                        )),
                    );
                }
                continue;
            }
            // Aged out of the inline window (or over the total budget): note
            // instead of bytes.
            if !allowed.contains(&index) {
                if let Some(data) = content.get_mut("data").and_then(Value::as_object_mut) {
                    data.insert(
                        "image_note".to_string(),
                        Value::String(format!(
                            "[image at {path} was shown in an earlier turn; call view_image again if you need to see it now]"
                        )),
                    );
                }
                continue;
            }
            let Ok(resolved) = self.context.resolve_workspace_path(&path) else {
                continue;
            };
            let Ok(bytes) = std::fs::read(&resolved) else {
                continue;
            };
            if bytes.is_empty() || bytes.len() > MAX_IMAGE_BYTES {
                continue;
            }
            let Some((mime, bytes)) = crate::builtins::fs::image_for_model(&bytes) else {
                continue;
            };
            let encoded = STANDARD.encode(&bytes);
            if let Some(data) = content.get_mut("data").and_then(Value::as_object_mut) {
                data.insert("image_base64".to_string(), Value::String(encoded));
                data.insert("mime".to_string(), Value::String(mime.to_string()));
            }
        }
    }

    /// Snapshot the workspace before a turn so the user can `/rewind` to it.
    /// Best-effort — a failure (no git, etc.) is skipped, never blocking the turn.
    pub(super) fn begin_checkpoint(&self, state: &HarnessState, vars: &mut LoopVars, prompt: &str) {
        let label: String = prompt.chars().take(80).collect();
        let workspace = self.context.workspace_root().to_path_buf();
        let snap_label = label.clone();
        let snapshot = crate::checkpoint::spawn(self.session_id(), move || {
            crate::checkpoint::snapshot_diagnostic(&workspace, &snap_label)
        });
        // A message landing mid-turn must not move the turn's start, or earlier edits go uncounted.
        if !vars.turn_open {
            vars.turn_start = None;
        }
        vars.turn_open = true;
        vars.pending_checkpoint = Some(PendingCheckpoint {
            snapshot,
            resolved: None,
            label,
            created_at: chrono::Utc::now().to_rfc3339(),
            event_index: state.events.len(),
            message_index: state.messages.len(),
            compactions: state.compactions,
        });
    }

    /// At the end of a turn, record what it changed in the workspace as a `turn_changes` event and
    /// on the session row. Best-effort: any failure, or no change, records nothing.
    pub(super) async fn emit_turn_changes(&self, state: &mut HarnessState, vars: &mut LoopVars) {
        if !std::mem::take(&mut vars.turn_open) {
            return;
        }
        let start = match vars.turn_start.take() {
            Some(id) => Some(id),
            None => match vars.pending_checkpoint.as_mut() {
                Some(p) => {
                    if p.resolved.is_none() {
                        p.resolved = Some(match (&mut p.snapshot).await {
                            Ok(result) => result,
                            Err(error) => Err(error.to_string()),
                        });
                    }
                    p.resolved.as_ref().and_then(|r| r.as_ref().ok().cloned())
                }
                None => None,
            },
        };
        let Some(start) = start else { return };
        let workspace = self.context.workspace_root().to_path_buf();
        let work = crate::checkpoint::spawn(self.session_id(), move || {
            let end = crate::checkpoint::tree_snapshot(&workspace).ok()?;
            let files = crate::checkpoint::turn_files(&workspace, &start, &end)?;
            Some((files, start, end))
        });
        let Ok(Ok(Some((files, start, end)))) =
            tokio::time::timeout(std::time::Duration::from_secs(15), work).await
        else {
            return;
        };
        let Some(event) = turn_files_event(files, Some(start), Some(end)) else {
            return;
        };
        if let (
            HarnessEvent::TurnChanges {
                total_files,
                add,
                del,
                ..
            },
            Some(store),
            Some(id),
        ) = (&event, self.store(), self.session_id())
        {
            let _ = store.record_turn_changes(&id, *total_files as u64, *add, *del);
        }
        state.events.push(event);
    }

    pub(super) async fn finish_checkpoint(&self, state: &mut HarnessState, vars: &mut LoopVars) {
        let Some(pending) = vars.pending_checkpoint.take() else {
            return;
        };
        let workspace = self.context.workspace_root().to_path_buf();
        let result = match pending.resolved {
            Some(result) => Ok(result),
            None => pending.snapshot.await,
        };
        let id = match result {
            Ok(Ok(id)) => id,
            Ok(Err(error)) => {
                self.debug_log(&format!(
                    "checkpoint skipped: workspace={} label={:?} error={error}",
                    workspace.display(),
                    pending.label
                ));
                return;
            }
            Err(error) => {
                self.debug_log(&format!(
                    "checkpoint skipped: workspace={} label={:?} snapshot task failed: {error}",
                    workspace.display(),
                    pending.label
                ));
                return;
            }
        };
        if vars.turn_open {
            vars.turn_start.get_or_insert_with(|| id.clone());
        } else {
            vars.turn_start = Some(id.clone());
        }
        state.checkpoints.push(CheckpointRecord {
            id,
            label: pending.label,
            created_at: pending.created_at,
            event_index: pending.event_index,
            message_index: pending.message_index,
            compactions: pending.compactions,
        });
        // Cap retained records so a long session doesn't bloat persisted state.
        const MAX_CHECKPOINTS: usize = 8;
        let len = state.checkpoints.len();
        if len <= MAX_CHECKPOINTS {
            return;
        }
        let dropped: Vec<String> = state
            .checkpoints
            .drain(..len - MAX_CHECKPOINTS)
            .map(|c| c.id)
            .collect();
        // Drop ONLY this session's aged-out snapshots: the shadow repo is shared
        // by every session in the workspace. Runs in the background; the shadow
        // lock keeps it from overlapping the next snapshot.
        let keep: Vec<String> = state.checkpoints.iter().map(|c| c.id.clone()).collect();
        tokio::spawn(crate::checkpoint::spawn(self.session_id(), move || {
            crate::checkpoint::prune(&workspace, &keep, &dropped)
        }));
    }

    pub(super) fn new_lane_manager(
        &self,
        factory: Option<ModelFactory>,
        lane_tx: mpsc::UnboundedSender<LaneResult>,
        progress_tx: mpsc::UnboundedSender<crate::lanes::LaneProgress>,
        state: &HarnessState,
    ) -> LaneManager {
        let lane_root = self
            .config
            .state_path
            .as_ref()
            .map(|path| path.with_extension("").join("lanes"))
            .unwrap_or_else(|| self.context.workspace_root().join(".snippet/lanes"));
        LaneManager::new(
            factory,
            self.context.workspace_root().to_path_buf(),
            lane_root,
            lane_tx,
            progress_tx,
            self.config.exa_api_key.clone(),
        )
        .with_records(state.lanes.clone())
        .with_parent(self.context.clone())
        .with_parent_profile(self.config.profile.clone())
        .with_parking(self.parking.clone())
    }

    /// A lane's unread steering is in memory only, so it is no place to stop.
    pub(super) fn has_steering(&self) -> bool {
        self.config
            .lane_mailbox
            .as_ref()
            .is_some_and(|mailbox| mailbox.has_steering())
    }

    /// A running lane wrote to this agent mid-work.
    pub(super) fn inject_lane_message(
        &self,
        state: &mut HarnessState,
        lanes: &LaneManager,
        progress: &crate::lanes::LaneProgress,
    ) {
        let title = lanes
            .records()
            .iter()
            .find(|r| r.id == progress.id)
            .map(|r| r.title.clone())
            .unwrap_or_else(|| progress.id.clone());
        state.messages.push(HarnessMessage::User {
            human_direction: None,
            content: crate::envelope::Envelope::new("lane_message")
                .attr("lane", &progress.id)
                .attr("subject", &title)
                .child(
                    "note",
                    format!(
                        "a lane sent a status delta or question while working. Reply with delegate.run lane_id={id} only if it asked a question or needs steering; otherwise note it and carry on.",
                        id = progress.id
                    ),
                )
                .child("body", progress.text.trim())
                .render(),
        });
        state.events.push(HarnessEvent::AgentMessage {
            agent_id: format!("lane «{title}»"),
            body: progress.text.trim().to_string(),
            outbound: false,
        });
    }

    /// Non-blocking drain of steers + lane reports between iterations. Returns
    /// `(interrupted, wants_compact)` — a `/compact` seen here must be run by the
    /// caller (`apply_input` can't do it; it has no model access).
    pub(super) fn drain_pending(
        &self,
        state: &mut HarnessState,
        lanes: &mut LaneManager,
        watches: &mut WatchManager,
        input_rx: &mut mpsc::UnboundedReceiver<LoopInput>,
        lane_rx: &mut mpsc::UnboundedReceiver<LaneResult>,
        progress_rx: &mut mpsc::UnboundedReceiver<crate::lanes::LaneProgress>,
        watch_rx: &mut mpsc::UnboundedReceiver<WatchEvent>,
        after_interrupt: &mut Vec<LoopInput>,
    ) -> (bool, bool) {
        let mut interrupted = false;
        let mut wants_compact = false;
        while let Ok(input) = input_rx.try_recv() {
            if interrupted {
                if !matches!(input.inner(), LoopInput::Interrupt) {
                    after_interrupt.push(input);
                }
                continue;
            }
            if matches!(input.inner(), LoopInput::Compact) {
                wants_compact = true;
                continue;
            }
            if let LoopInput::SpawnLane(spec) = input.inner() {
                self.spawn_requested_lane(state, lanes, spec.clone());
                continue;
            }
            if let LoopInput::CancelLane {
                request_id,
                lane_id,
                reason,
            } = input
            {
                self.cancel_requested_lane(state, lanes, &request_id, &lane_id, &reason);
                continue;
            }
            if let LoopInput::RetryLane {
                request_id,
                lane_id,
            } = input
            {
                self.retry_requested_lane(state, lanes, &request_id, &lane_id);
                continue;
            }
            interrupted |= self.apply_input(state, input);
        }
        while let Ok(result) = lane_rx.try_recv() {
            self.inject_lane_result(state, lanes, &result);
        }
        while let Ok(progress) = progress_rx.try_recv() {
            lanes.record_progress(&progress);
            if progress.kind == "message" {
                self.inject_lane_message(state, lanes, &progress);
            }
        }
        while let Ok(event) = watch_rx.try_recv() {
            self.inject_watch_event(state, watches, &event);
        }
        (interrupted, wants_compact)
    }

    /// Start a lane the daemon asked for. No turn is started; the lane's report
    /// arrives like any other.
    pub(super) fn spawn_requested_lane(
        &self,
        state: &mut HarnessState,
        lanes: &mut LaneManager,
        spec: super::LaneSpawn,
    ) {
        match lanes.spawn_scoped(
            &spec.title,
            &spec.brief,
            spec.read_only,
            spec.agent.clone(),
            spec.profile.clone(),
            spec.paths.clone(),
        ) {
            Ok(id) => state.events.push(HarnessEvent::LaneSpawned {
                id,
                title: spec.title,
                retry_of: None,
            }),
            Err(error) => {
                lanes.reject_spawn(spec, &error);
            }
        }
    }

    pub(super) fn cancel_requested_lane(
        &self,
        state: &mut HarnessState,
        lanes: &mut LaneManager,
        request_id: &str,
        lane_id: &str,
        reason: &str,
    ) -> bool {
        let res = lanes.cancel(lane_id, reason).map(|title| {
            state.events.push(HarnessEvent::LaneCancelled {
                id: lane_id.to_string(),
                title: title.clone(),
                reason: reason.to_string(),
            });
            title
        });
        let ok = res.is_ok();
        crate::lanes::complete_control(request_id, res);
        ok
    }

    pub(super) fn retry_requested_lane(
        &self,
        state: &mut HarnessState,
        lanes: &mut LaneManager,
        request_id: &str,
        lane_id: &str,
    ) -> bool {
        let res = lanes.retry(lane_id).map(|(new_id, title)| {
            state.events.push(HarnessEvent::LaneSpawned {
                id: new_id.clone(),
                title,
                retry_of: Some(lane_id.to_string()),
            });
            new_id
        });
        let ok = res.is_ok();
        crate::lanes::complete_control(request_id, res);
        ok
    }

    /// Record an event addressed to this session WITHOUT starting a turn.
    ///
    /// The event lands in the transcript and in the model's context, so the
    /// session's agent knows the exchange happened when it next runs — but the
    /// loop stays parked, because a notice is information, not a request.
    pub(super) fn record_notice(&self, state: &mut HarnessState, event: HarnessEvent) {
        if let Some(text) = notice_text(&event) {
            state.messages.push(HarnessMessage::user(text));
        }
        state.events.push(event);
    }

    /// Apply one queued input while a run is active: a message/answer becomes a
    /// a mid-run user message, an interrupt returns `true`. Shared by the between-iteration
    /// drain and the buffered-input drain.
    pub(super) fn apply_input(&self, state: &mut HarnessState, input: LoopInput) -> bool {
        let (input, source) = input.unwrap_source();
        self.note_received(source.as_ref());
        match input {
            LoopInput::Notice(event) => {
                self.record_notice(state, event);
                false
            }
            LoopInput::UserMessage(text) | LoopInput::Answer(text) => {
                let text = text.trim().to_string();
                if !text.is_empty() {
                    if state.pending_question.is_some() {
                        let (outcome, answer) = parse_question_answer(&text);
                        let (by, via) = decision_origin(source.as_ref(), &text);
                        self.record_decision(state, "question", &outcome, answer, &by, &via);
                        state.pending_question = None;
                    }
                    crate::coordination::envelope_consumed(self.session_id().as_deref(), &text);
                    state.messages.push(HarnessMessage::directed_user(
                        steer_message(&text),
                        source.and_then(|source| source.human_direction),
                    ));
                    state.events.push(HarnessEvent::Steer { text });
                    self.bump_activity();
                }
                false
            }
            LoopInput::ContinueLean => {
                self.continue_lean(state);
                false
            }
            LoopInput::Compact => {
                // Manual compaction is handled directly by the outer interactive loop;
                // it should not inject a steer or schedule another model turn.
                false
            }
            LoopInput::Wait { on, until } => {
                transition(
                    state,
                    HarnessStatus::Idle,
                    Some(StatusWhy::WaitingOn {
                        on: Some(on),
                        until: Some(until),
                    }),
                );
                false
            }
            LoopInput::SetMode(mode) => {
                state.approval_mode = mode;
                false
            }
            LoopInput::Queue(item) => {
                queue_held(state, item);
                false
            }
            LoopInput::Unqueue(id) => {
                take_queued(state, &id);
                false
            }
            LoopInput::SteerQueued(id) => {
                if let Some(QueuedInput { text, .. }) = take_steerable_queued(state, &id) {
                    state
                        .messages
                        .push(HarnessMessage::user(steer_message(&text)));
                    state.events.push(HarnessEvent::Steer { text });
                    self.bump_activity();
                }
                false
            }
            LoopInput::DropQueued => {
                state.drop_queued();
                false
            }
            LoopInput::SetTitle(title) => {
                let t = title.trim();
                state.title = if t.is_empty() {
                    None
                } else {
                    Some(t.to_string())
                };
                false
            }
            // Approve/Deny are only meaningful while a tool call is awaiting approval
            // inside a step; arriving here (between turns) they're stray no-ops.
            LoopInput::Approve
            | LoopInput::ApproveAll
            | LoopInput::ApproveRule
            | LoopInput::Deny => false,
            LoopInput::Rewind { checkpoint } => {
                let (by, via) = decision_origin(source.as_ref(), "");
                self.record_outdated_question(state, &by, &via);
                let _ = state.apply_checkpoint_rewind(&checkpoint);
                false
            }
            // Spawned by `drain_pending`, which holds the lane manager.
            LoopInput::DrainQueue { .. } | LoopInput::SpawnLane(_) | LoopInput::Sourced { .. } => {
                false
            }
            LoopInput::CancelLane { request_id, .. } | LoopInput::RetryLane { request_id, .. } => {
                crate::lanes::complete_control(
                    &request_id,
                    Err("lane control unavailable in this context".to_string()),
                );
                false
            }
            LoopInput::Interrupt => true,
        }
    }

    /// Start (or replace) an autonomous goal and prompt the agent toward it now.

    /// Fold a file-watch wake into history: advance the persisted tail offset and
    /// inject a `<file_watch>` envelope carrying the appended text, mirroring how
    /// lane reports arrive. The follow-up id is demoted to an internal handle so
    /// the agent speaks of the watch by subject, never "watch-1".
    pub(super) fn inject_watch_event(
        &self,
        state: &mut HarnessState,
        watches: &mut WatchManager,
        event: &WatchEvent,
    ) {
        watches.advance_offset(&event.id, event.new_offset);
        state.watches = watches.records().to_vec();
        let skipped_note = if event.skipped > 0 {
            format!(
                "\n(…{} earlier bytes of this burst omitted; read the file for the full text)",
                event.skipped
            )
        } else {
            String::new()
        };
        // Watched files can carry vault secrets too (a process logging its env) —
        // scrub the appended text like any tool result.
        let appended = match crate::vault::Vault::load_strict() {
            Ok(vault) => vault.scrub_str(event.appended.trim_end()),
            Err(e) => format!("[appended text withheld: {e}]"),
        };
        state.messages.push(HarnessMessage::User {
            human_direction: None,
            content: crate::envelope::Envelope::new("file_watch")
                .attr("subject", &event.label)
                .attr("path", &event.path)
                .attr("follow_up_id", &event.id)
                .child("appended", format!("{skipped_note}\n{appended}"))
                .child(
                    "orchestration",
                    "This watch stays until removed.",
                )
                .child(
                    "note",
                    "follow_up_id is an internal handle for process.unwatch; to the user, call this work by its subject",
                )
                .render(),
        });
        let preview: String = appended.trim().chars().take(120).collect();
        state.events.push(HarnessEvent::SystemDecision {
            step: "file_watch".to_string(),
            reasoning: format!("\"{}\": {} grew: {preview}", event.label, event.path),
        });
    }

    pub(super) fn inject_lane_result(
        &self,
        state: &mut HarnessState,
        lanes: &mut LaneManager,
        result: &LaneResult,
    ) {
        if !lanes.record_result(result) {
            return;
        }
        let outstanding = lanes.active_count();
        state.messages.push(HarnessMessage::user(render_lane_report(
            result,
            outstanding,
        )));
        state.events.push(HarnessEvent::LaneCompleted {
            id: result.id.clone(),
            title: result.title.clone(),
            status: result.status,
            summary: result.summary.clone(),
        });
    }
}

pub(crate) fn cancel_lanes_for_interrupt(state: &mut HarnessState, lanes: &mut LaneManager) {
    let reason = crate::lanes::PARENT_INTERRUPT_REASON;
    for result in lanes.cancel_running(reason) {
        record_lane_cancellation(state, &result, reason);
    }
}

pub(crate) fn record_lane_cancellation(
    state: &mut HarnessState,
    result: &LaneResult,
    reason: &str,
) {
    state.events.push(HarnessEvent::LaneCancelled {
        id: result.id.clone(),
        title: result.title.clone(),
        reason: reason.to_string(),
    });
    state
        .messages
        .push(HarnessMessage::user(render_lane_report(result, 0)));
}

pub(crate) fn render_lane_report(result: &LaneResult, outstanding: usize) -> String {
    let status = match result.status {
        LaneStatus::Completed => "completed",
        LaneStatus::Failed => "failed",
        LaneStatus::Paused => "paused",
        LaneStatus::Cancelled => "cancelled",
        LaneStatus::Running => "running",
    };
    let mut envelope = crate::envelope::Envelope::new("lane_report")
        .attr("lane", &result.id)
        .attr("subject", &result.title)
        .attr("status", status);

    match result.status {
        LaneStatus::Completed => {
            if let Some(s) = &result.structured {
                envelope = envelope.child("summary", s.summary.trim());
                if !s.findings.is_empty() {
                    let findings = s
                        .findings
                        .iter()
                        .map(|f| format!("- {} ({})", f.claim, f.location))
                        .collect::<Vec<_>>()
                        .join("\n");
                    envelope = envelope.child("findings", findings);
                }
                envelope = envelope
                    .child_opt("changed", s.changed.as_deref().map(str::trim))
                    .child_opt("tests", s.tests.as_deref().map(str::trim))
                    .child_opt("open", s.open.as_deref().map(str::trim))
                    .child_opt(
                        "unverified_citations",
                        s.unverified_citations.as_deref().map(str::trim),
                    );
            } else {
                let raw = result
                    .report
                    .as_deref()
                    .or(result.summary.as_deref())
                    .map(str::trim)
                    .filter(|v| !v.is_empty())
                    .unwrap_or("completed");
                const PROSE_CAP: usize = 1500;
                let summary = if raw.chars().count() > PROSE_CAP {
                    format!(
                        "{} (clipped; full text on the lane record)",
                        crate::lanes::clip_at_boundary(raw, PROSE_CAP)
                    )
                } else {
                    raw.to_string()
                };
                envelope = envelope.child("summary", summary);
            }
        }
        LaneStatus::Failed => {
            let err = result.error.as_deref().unwrap_or("unknown error");
            envelope = envelope.child(
                "failed",
                format!(
                    "{err}. Follow up this lane (`delegate.run` with `lane_id=\"{}\"`) with a narrower or corrected brief, or handle the slice yourself; do not drop it.",
                    result.id
                ),
            );
        }
        LaneStatus::Paused => {
            let err = result.error.as_deref().unwrap_or("hit the lane time limit");
            envelope = envelope.child(
                "paused",
                format!(
                    "{err}. Context and partial work are saved; revalidate the current scope, then continue it (`delegate.run` with `lane_id=\"{}\"`), take the slice over, or `delegate.cancel` it.",
                    result.id
                ),
            );
        }
        LaneStatus::Cancelled => {
            let err = result.error.as_deref().unwrap_or("cancelled");
            envelope = envelope.child(
                "cancelled",
                format!(
                    "{err}. Revalidate the current scope before resuming it (`delegate.run` with `lane_id=\"{}\"`); otherwise leave it cancelled.",
                    result.id
                ),
            );
        }
        LaneStatus::Running => {}
    }

    let cue = if outstanding > 0 {
        format!("{outstanding} lane(s) still out.")
    } else if matches!(
        result.status,
        LaneStatus::Failed | LaneStatus::Paused | LaneStatus::Cancelled
    ) {
        "No lane still out.".to_string()
    } else {
        "All lanes reported.".to_string()
    };
    envelope.child("note", cue).render()
}

/// The `turn_changes` event for a turn's per-file numstat, or `None` when nothing changed.
#[cfg(test)]
pub(super) fn turn_changes_event(entries: Vec<(String, u64, u64)>) -> Option<HarnessEvent> {
    let files = entries
        .into_iter()
        .map(|(path, add, del)| crate::checkpoint::TurnFile {
            path,
            add,
            del,
            status: 'M',
            from: None,
        })
        .collect();
    turn_files_event(files, None, None)
}

/// The `turn_changes` event: the biggest few files in `files`, which every app
/// shows, and the rest in `more` (to a limit), so a newer app can list them all.
pub(super) fn turn_files_event(
    mut entries: Vec<crate::checkpoint::TurnFile>,
    from: Option<String>,
    to: Option<String>,
) -> Option<HarnessEvent> {
    const MAX_FILES: usize = 12;
    const MAX_LISTED: usize = 2000;
    if entries.is_empty() {
        return None;
    }
    let total_files = entries.len();
    let add = entries.iter().map(|e| e.add).sum();
    let del = entries.iter().map(|e| e.del).sum();
    entries.sort_by(|a, b| {
        (b.add + b.del)
            .cmp(&(a.add + a.del))
            .then_with(|| a.path.cmp(&b.path))
    });
    entries.truncate(MAX_LISTED);
    let mut all: Vec<FileChange> = entries
        .into_iter()
        .map(|e| FileChange {
            status: match e.status {
                'A' => Some("added".to_string()),
                'D' => Some("deleted".to_string()),
                'R' => Some("renamed".to_string()),
                _ => None,
            },
            from: e.from,
            path: e.path,
            add: e.add,
            del: e.del,
        })
        .collect();
    let more = all.split_off(all.len().min(MAX_FILES));
    Some(HarnessEvent::TurnChanges {
        files: all,
        total_files,
        add,
        del,
        more,
        from,
        to,
    })
}

pub(super) fn decision_origin(source: Option<&DecisionSource>, text: &str) -> (String, String) {
    if let Some(src) = source.filter(|src| !src.by.is_empty()) {
        return (src.by.clone(), src.via.clone());
    }
    if text.contains("<ambient_turn") {
        return ("human".to_string(), "voice".to_string());
    }
    ("human".to_string(), "app".to_string())
}

#[cfg(test)]
#[test]
fn compaction_attribution_does_not_override_decision_origin() {
    let body = "<desk_events>mixed input</desk_events>";
    let (input, source) = LoopInput::UserMessage(body.to_string())
        .with_compaction_direction("One saved group post".into())
        .unwrap_source();
    assert!(matches!(input, LoopInput::UserMessage(text) if text == body));
    assert_eq!(
        decision_origin(source.as_ref(), body),
        decision_origin(None, body)
    );
    assert_eq!(
        source.and_then(|s| s.human_direction).as_deref(),
        Some("One saved group post")
    );
}

fn extract_ambient_text(raw: &str) -> Option<String> {
    let start = raw.find("<ambient_turn")?;
    let open_end = raw[start..].find('>')? + start + 1;
    let close = raw[open_end..].find("</ambient_turn>")? + open_end;
    let mut inner = raw[open_end..close].to_string();
    for tag in ["context", "recent_speech"] {
        let open_tag = format!("<{tag}>");
        let close_tag = format!("</{tag}>");
        while let Some(a) = inner.find(&open_tag) {
            if let Some(b) = inner[a..].find(&close_tag) {
                inner.replace_range(a..a + b + close_tag.len(), "");
            } else {
                break;
            }
        }
    }
    let decoded = inner
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&");
    Some(decoded.trim().to_string())
}

fn extract_direct_body(raw: &str) -> Option<String> {
    if !crate::envelope::is(raw, "direct_message") {
        return None;
    }
    crate::envelope::child(raw, "body").map(|b| b.trim().to_string())
}

pub(super) fn parse_question_answer(raw: &str) -> (String, Option<String>) {
    let text = extract_ambient_text(raw)
        .or_else(|| extract_direct_body(raw))
        .unwrap_or_else(|| raw.trim().to_string());
    if text.is_empty() {
        return ("answered".to_string(), None);
    }
    let mut parts = Vec::new();
    let mut all_skipped = true;
    for block in text.split("\n\n") {
        let block = block.trim();
        if block.is_empty() {
            continue;
        }
        let chosen = if let Some(idx) = block.find("\n→ ") {
            block[idx + "\n→ ".len()..].trim()
        } else if let Some(rest) = block.strip_prefix("→ ") {
            rest.trim()
        } else {
            block
        };
        if chosen.is_empty() {
            continue;
        }
        if chosen == "user skipped the question" {
            parts.push("Skipped".to_string());
        } else {
            all_skipped = false;
            parts.push(chosen.to_string());
        }
    }
    if parts.is_empty() {
        return ("answered".to_string(), None);
    }
    if all_skipped {
        ("skipped".to_string(), None)
    } else {
        ("answered".to_string(), Some(parts.join(", ")))
    }
}

#[cfg(test)]
mod turn_changes_tests {
    use super::*;

    #[test]
    fn event_only_when_something_changed_biggest_first_capped() {
        assert!(turn_changes_event(Vec::new()).is_none());
        let mut entries: Vec<(String, u64, u64)> =
            (0..15).map(|i| (format!("f{i:02}.rs"), i, 0)).collect();
        entries.push(("big.rs".into(), 100, 40));
        let Some(HarnessEvent::TurnChanges {
            files,
            total_files,
            add,
            del,
            more,
            ..
        }) = turn_changes_event(entries)
        else {
            panic!("expected an event");
        };
        assert_eq!(files.len(), 12);
        assert_eq!(more.len(), 4, "the rest are listed apart");
        assert_eq!(
            files[0],
            FileChange {
                path: "big.rs".into(),
                add: 100,
                del: 40,
                status: None,
                from: None,
            }
        );
        assert_eq!(total_files, 16);
        assert_eq!((add, del), (100 + (0..15).sum::<u64>(), 40));
    }

    fn harness_in(dir: &std::path::Path) -> CodingHarness {
        CodingHarness::new(
            HarnessConfig::default(),
            ToolRegistry::new(),
            ToolContext::new(dir.to_path_buf()).expect("ctx"),
        )
    }

    #[tokio::test]
    async fn emitting_touches_events_only_never_the_model_context() {
        if !crate::checkpoint::git_available() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.txt"), "one\n").unwrap();
        let harness = harness_in(dir.path());
        let mut state = HarnessState::blank(&dir.path().display().to_string(), None);
        let mut vars = LoopVars::default();
        vars.turn_open = true;
        vars.turn_start = Some(crate::checkpoint::tree_snapshot(dir.path()).unwrap());
        std::fs::write(dir.path().join("a.txt"), "one\ntwo\n").unwrap();

        harness.emit_turn_changes(&mut state, &mut vars).await;
        assert!(matches!(
            state.events.last(),
            Some(HarnessEvent::TurnChanges { .. })
        ));
        assert!(
            state.messages.is_empty(),
            "context is built from messages only"
        );

        // The turn is closed: a second call with nothing open emits nothing.
        let before = state.events.len();
        harness.emit_turn_changes(&mut state, &mut vars).await;
        assert_eq!(state.events.len(), before);

        // Nothing changed in a new turn: no event.
        vars.turn_open = true;
        vars.turn_start = Some(crate::checkpoint::tree_snapshot(dir.path()).unwrap());
        harness.emit_turn_changes(&mut state, &mut vars).await;
        assert_eq!(state.events.len(), before);
        let _ = std::fs::remove_dir_all(crate::checkpoint::shadow_dir(dir.path()));
    }

    #[test]
    fn event_serialises_as_turn_changes() {
        let e = turn_changes_event(vec![("a.rs".into(), 1, 2)]).unwrap();
        let v = serde_json::to_value(&e).unwrap();
        assert_eq!(
            v,
            serde_json::json!({"kind":"turn_changes","files":[{"path":"a.rs","add":1,"del":2}],"total_files":1,"add":1,"del":2})
        );
    }
}

#[cfg(test)]
mod lane_report_tests {
    use super::*;
    use crate::lanes::{LaneFinding, LaneStructuredReport};
    use crate::llm::ModelOutput;

    struct SingleCallModel(Option<ModelOutput>);

    #[async_trait::async_trait]
    impl AgentModel for SingleCallModel {
        async fn generate(
            &mut self,
            _messages: &[HarnessMessage],
            _tools: &[NativeToolDefinition],
            _force_tool: bool,
            _sink: Option<StreamHandle>,
        ) -> Result<ModelOutput, ToolError> {
            Ok(self.0.take().expect("called once"))
        }
    }

    #[tokio::test]
    async fn terminate_loop_with_and_without_structured_fields() {
        let dir = tempfile::tempdir().unwrap();
        let harness = CodingHarness::new(
            HarnessConfig {
                memory_enabled: false,
                ..HarnessConfig::default()
            },
            ToolRegistry::new(),
            ToolContext::new(dir.path()).unwrap(),
        );

        let mut structured_model = SingleCallModel(Some(ModelOutput {
            calls: vec![GeneratedToolCall {
                tool_name: "terminate_loop".into(),
                arguments: json!({
                    "summary": "Wired compact lane reports.",
                    "findings": [
                        {"claim": "Added structured fields", "where": "src/meta.rs:163"},
                        {"claim": "Rendered compact envelope", "where": "src/harness/events.rs:826"}
                    ],
                    "tests": "cargo test --lib lanes:: passed",
                    "open": "TUI untouched"
                }),
                id: Some("c1".into()),
                origin_model: None,
                signature: None,
            }],
            ..Default::default()
        }));
        let out = harness
            .run(&mut structured_model, "do work")
            .await
            .expect("run succeeded");
        assert_eq!(
            out.final_text.as_deref(),
            Some("Wired compact lane reports.")
        );
        let closing = out.closing.expect("closing structure captured");
        assert_eq!(closing["summary"], "Wired compact lane reports.");
        assert_eq!(closing["findings"].as_array().unwrap().len(), 2);
        assert_eq!(closing["tests"], "cargo test --lib lanes:: passed");
        assert_eq!(closing["open"], "TUI untouched");

        let mut plain_model = SingleCallModel(Some(ModelOutput {
            calls: vec![GeneratedToolCall {
                tool_name: "terminate_loop".into(),
                arguments: json!({
                    "summary": "Plain summary only."
                }),
                id: Some("c2".into()),
                origin_model: None,
                signature: None,
            }],
            ..Default::default()
        }));
        let plain_out = harness
            .run(&mut plain_model, "do plain work")
            .await
            .expect("plain run succeeded");
        assert_eq!(plain_out.final_text.as_deref(), Some("Plain summary only."));
        assert_eq!(
            plain_out.closing,
            Some(json!({"summary": "Plain summary only."}))
        );
    }

    #[test]
    fn envelope_renderer_completed_structured_clipped_and_recovery_states() {
        let completed = LaneResult {
            id: "lane-3".into(),
            title: "lane report".into(),
            status: LaneStatus::Completed,
            summary: Some("Implemented compact lane reports.".into()),
            report: Some("Full report body".into()),
            error: None,
            structured: Some(LaneStructuredReport {
                summary: "Implemented compact lane reports.".into(),
                findings: vec![
                    LaneFinding {
                        claim: "Added findings schema".into(),
                        location: "src/meta.rs:163".into(),
                    },
                    LaneFinding {
                        claim: "Updated envelope format".into(),
                        location: "src/harness/events.rs:999".into(),
                    },
                ],
                changed: Some(
                    "3 files (+45/-12): src/lanes.rs (+30/-8), src/harness/events.rs (+10/-4), src/meta.rs (+5/-0)"
                        .into(),
                ),
                tests: Some("3 targeted suites passed".into()),
                open: None,
                unverified_citations: Some("src/harness/events.rs:999 (file has 950 lines)".into()),
                clipped: false,
            }),
        };
        let rendered = render_lane_report(&completed, 0);
        use crate::envelope::{attr, child, is};
        assert!(is(&rendered, "lane_report"));
        assert_eq!(attr(&rendered, "lane").as_deref(), Some("lane-3"));
        assert_eq!(attr(&rendered, "subject").as_deref(), Some("lane report"));
        assert_eq!(attr(&rendered, "status").as_deref(), Some("completed"));
        assert_eq!(
            child(&rendered, "summary").as_deref(),
            Some("Implemented compact lane reports.")
        );
        assert_eq!(
            child(&rendered, "findings").as_deref(),
            Some(
                "- Added findings schema (src/meta.rs:163)\n- Updated envelope format (src/harness/events.rs:999)"
            )
        );
        assert_eq!(
            child(&rendered, "tests").as_deref(),
            Some("3 targeted suites passed")
        );
        assert_eq!(
            child(&rendered, "unverified_citations").as_deref(),
            Some("src/harness/events.rs:999 (file has 950 lines)")
        );
        assert_eq!(
            child(&rendered, "note").as_deref(),
            Some("All lanes reported.")
        );

        let long_prose = "x".repeat(1800);
        let prose_outcome = crate::harness::HarnessOutcome {
            final_text: Some(long_prose.clone()),
            events: Vec::new(),
            iterations: 1,
            closing: None,
        };
        let prose_structured = crate::lanes::build_structured_report(
            &prose_outcome,
            Some("1 files (+2/-1): src/lib.rs (+2/-1)".into()),
        );
        let prose_result = LaneResult {
            id: "lane-4".into(),
            title: "cli lane".into(),
            status: LaneStatus::Completed,
            summary: Some(prose_structured.summary.clone()),
            report: Some(long_prose),
            error: None,
            structured: Some(prose_structured),
        };
        let rendered_prose = render_lane_report(&prose_result, 2);
        assert_eq!(
            crate::envelope::child(&rendered_prose, "summary").unwrap(),
            format!(
                "{} (clipped; full text on the lane record)",
                "x".repeat(1500)
            )
        );
        assert_eq!(
            crate::envelope::child(&rendered_prose, "changed").as_deref(),
            Some("1 files (+2/-1): src/lib.rs (+2/-1)")
        );
        assert_eq!(
            crate::envelope::child(&rendered_prose, "note").as_deref(),
            Some("2 lane(s) still out.")
        );

        let failed = render_lane_report(
            &LaneResult {
                id: "lane-5".into(),
                title: "broken slice".into(),
                status: LaneStatus::Failed,
                summary: None,
                report: None,
                error: Some("compile error".into()),
                structured: None,
            },
            1,
        );
        assert_eq!(
            crate::envelope::attr(&failed, "lane").as_deref(),
            Some("lane-5")
        );
        assert_eq!(
            crate::envelope::attr(&failed, "status").as_deref(),
            Some("failed")
        );
        assert!(
            crate::envelope::child(&failed, "failed")
                .unwrap()
                .starts_with("compile error.")
        );
        assert!(failed.contains("delegate.run"));

        let paused = render_lane_report(
            &LaneResult {
                id: "lane-6".into(),
                title: "slow slice".into(),
                status: LaneStatus::Paused,
                summary: None,
                report: None,
                error: Some("timed out".into()),
                structured: None,
            },
            0,
        );
        assert_eq!(
            crate::envelope::attr(&paused, "status").as_deref(),
            Some("paused")
        );
        assert!(
            crate::envelope::child(&paused, "paused")
                .unwrap()
                .starts_with("timed out.")
        );
        assert!(paused.contains("delegate.cancel"));
        assert!(paused.contains("revalidate the current scope"));

        let cancelled = render_lane_report(
            &LaneResult {
                id: "lane-7".into(),
                title: "stale slice".into(),
                status: LaneStatus::Cancelled,
                summary: None,
                report: None,
                error: Some("cancelled by parent".into()),
                structured: None,
            },
            0,
        );
        assert_eq!(
            crate::envelope::attr(&cancelled, "status").as_deref(),
            Some("cancelled")
        );
        assert!(cancelled.contains("Revalidate the current scope before resuming"));
    }

    #[test]
    fn typical_completed_lane_envelope_is_under_1400_bytes() {
        let summary = "a".repeat(400);
        let findings = vec![
            LaneFinding {
                claim: "Replaced change_files argument scan with git numstat across the lane write scope so bash and direct file mutations are measured.".into(),
                location: "src/lanes.rs:1480".into(),
            },
            LaneFinding {
                claim: "Added structured findings, tests, and open fields to terminate_loop and passed them out on HarnessOutcome.".into(),
                location: "src/harness/dispatch.rs:481".into(),
            },
            LaneFinding {
                claim: "Switched inject_lane_result to render the compact lane_report envelope without follow_up_id comments or verified boilerplate.".into(),
                location: "src/harness/events.rs:826".into(),
            },
        ];
        let changed = "3 files (+142/-68): src/lanes.rs (+95/-42), src/harness/events.rs (+32/-20), src/meta.rs (+15/-6)";
        let tests = "cargo test --lib lanes::, harness::, meta:: (all passed)";

        let legacy_closing = format!(
            "{summary}\n\nFindings:\n- {} ({})\n- {} ({})\n- {} ({})\n\nTests: {tests}\n\n\
             Detailed walkthrough of every file inspected and changed during the run:\n\
             1. In `src/lanes.rs:1255-1554`, inspected `run_lane_once`, `verify_grounding`, and `summarize_lane_outcome`.\n\
             2. In `src/harness/events.rs:826-900`, inspected `inject_lane_result` and the orchestration cue.\n\
             3. In `src/meta.rs:163-183` and `src/harness/dispatch.rs:481-516`, inspected `terminate_loop`.",
            findings[0].claim,
            findings[0].location,
            findings[1].claim,
            findings[1].location,
            findings[2].claim,
            findings[2].location,
        );
        let after_envelope = render_lane_report(
            &LaneResult {
                id: "lane-7".into(),
                title: "lane report".into(),
                status: LaneStatus::Completed,
                summary: Some(summary.clone()),
                report: Some(legacy_closing),
                error: None,
                structured: Some(LaneStructuredReport {
                    summary,
                    findings,
                    changed: Some(changed.into()),
                    tests: Some(tests.into()),
                    open: None,
                    unverified_citations: None,
                    clipped: false,
                }),
            },
            0,
        );

        assert!(
            after_envelope.len() < 1400,
            "expected under 1400 bytes, got {}",
            after_envelope.len()
        );
    }

    #[test]
    fn failed_lane_footer_cue_and_prose_citation_boundary_clip() {
        let failed_last = render_lane_report(
            &LaneResult {
                id: "lane-8".into(),
                title: "broken slice".into(),
                status: LaneStatus::Failed,
                summary: None,
                report: None,
                error: Some("compile error".into()),
                structured: None,
            },
            0,
        );
        assert!(failed_last.contains("No lane still out."), "{failed_last}");
        assert!(!failed_last.contains("All lanes reported"), "{failed_last}");

        let citation = "src/a.rs:1234";
        let prose = format!("{} {} trailing text", "w".repeat(1492), citation);
        let clipped_prose = render_lane_report(
            &LaneResult {
                id: "lane-9".into(),
                title: "prose".into(),
                status: LaneStatus::Completed,
                summary: None,
                report: Some(prose),
                error: None,
                structured: None,
            },
            0,
        );
        assert!(clipped_prose.contains("(clipped; full text on the lane record)"));
        assert!(!clipped_prose.contains("src/a.rs:12 "), "{clipped_prose}");
        assert!(
            clipped_prose.contains(citation) || !clipped_prose.contains("src/a.rs"),
            "{clipped_prose}"
        );

        let no_changed = render_lane_report(
            &LaneResult {
                id: "lane-10".into(),
                title: "ro check".into(),
                status: LaneStatus::Completed,
                summary: Some("Inspected dirty workspace.".into()),
                report: None,
                error: None,
                structured: Some(LaneStructuredReport {
                    summary: "Inspected dirty workspace.".into(),
                    changed: None,
                    ..Default::default()
                }),
            },
            0,
        );
        assert!(!no_changed.contains("changed:"), "{no_changed}");
    }
}

#[cfg(test)]
mod d1_decision_record_harness_tests {
    use super::*;

    #[test]
    fn parse_question_answer_extracts_labels_skips_and_ambient_turns() {
        assert_eq!(
            parse_question_answer("Which color?\n→ Blue"),
            ("answered".into(), Some("Blue".into()))
        );
        assert_eq!(
            parse_question_answer("Q1\n→ Blue\n\nQ2\n→ Fast"),
            ("answered".into(), Some("Blue, Fast".into()))
        );
        assert_eq!(
            parse_question_answer("Q1\n→ user skipped the question"),
            ("skipped".into(), None)
        );
        assert_eq!(
            parse_question_answer(
                "<ambient_turn mode=\"active\"><context>earlier</context>Blue</ambient_turn>"
            ),
            ("answered".into(), Some("Blue".into()))
        );
    }

    #[tokio::test]
    async fn accept_user_message_with_source_records_question_decision_and_request_id() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("store.db");
        let store = crate::store::Store::open(&db_path).unwrap();
        let initial_state = HarnessState::blank(dir.path().to_str().unwrap(), None);
        store
            .import_session(
                "s1",
                "wk",
                &initial_state,
                &crate::conversations::SessionExtras::default(),
            )
            .unwrap();
        let questions = json!({
            "questions": [{"id": "q1", "text": "Which target?"}]
        });
        store
            .append_conversation_events(
                "s1",
                &[HarnessEvent::UserQuestion {
                    questions: questions.clone(),
                }],
                "2026-11-16T00:01:00Z",
            )
            .unwrap();

        let ctx = ToolContext::new(dir.path())
            .unwrap()
            .with_store_path(&db_path)
            .with_durable_session_id("s1");
        let harness = CodingHarness::new(
            HarnessConfig {
                memory_enabled: false,
                ..HarnessConfig::default()
            },
            ToolRegistry::new(),
            ctx,
        );
        let mut state = HarnessState::blank(dir.path().to_str().unwrap(), None);
        state.status = HarnessStatus::WaitingForInput;
        state.pending_question = Some(questions.clone());
        state.events.push(HarnessEvent::UserQuestion { questions });

        let mut vars = LoopVars::default();
        harness
            .accept_user_message_with_source(
                &mut state,
                &mut vars,
                "Which target?\n→ Staging".to_string(),
                Some(DecisionSource {
                    by: "lead".into(),
                    via: "agent".into(),
                    human_direction: None,
                    request_id: None,
                    receipt: None,
                }),
            )
            .await;

        let decision = state
            .events
            .iter()
            .find_map(|e| match e {
                HarnessEvent::Decision {
                    request,
                    request_id,
                    outcome,
                    answer,
                    by,
                    via,
                    ..
                } => Some((
                    request.clone(),
                    request_id.clone(),
                    outcome.clone(),
                    answer.clone(),
                    by.clone(),
                    via.clone(),
                )),
                _ => None,
            })
            .expect("decision event recorded");
        assert_eq!(decision.0, "question");
        assert_eq!(decision.1, "0:2026-11-16T00:01:00Z");
        assert_eq!(decision.2, "answered");
        assert_eq!(decision.3.as_deref(), Some("Staging"));
        assert_eq!(decision.4, "lead");
        assert_eq!(decision.5, "agent");
    }

    #[test]
    fn a_covered_call_does_not_answer_the_approval_waiting_beside_it() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("store.db");
        let store = crate::store::Store::open(&db_path).unwrap();
        let rule = crate::harness::allow_rules::AllowRule {
            id: "bash:git push".into(),
            label: "pushes".into(),
        };
        let mut state = HarnessState::blank(dir.path().to_str().unwrap(), None);
        state.updated_at = "2026-12-23T16:00:00Z".into();
        state.events.push(HarnessEvent::ApprovalRequest {
            tool_name: "bash".into(),
            summary: "git push".into(),
            index: 1,
            total: 1,
            title: None,
            reason: None,
            rule: Some(rule.clone()),
            command: None,
        });
        store
            .import_session("s1", "wk", &state, &Default::default())
            .unwrap();
        let harness = CodingHarness::new(
            HarnessConfig {
                memory_enabled: false,
                ..HarnessConfig::default()
            },
            ToolRegistry::new(),
            ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(&db_path)
                .with_durable_session_id("s1"),
        );
        CodingHarness::record_rule_decision(
            &mut state,
            "bash",
            "cargo test".into(),
            "tests".into(),
        );

        let answers = |state: &HarnessState, id: Option<&str>| {
            let source = DecisionSource {
                by: "human".into(),
                via: "app".into(),
                human_direction: None,
                request_id: id.map(str::to_string),
                receipt: None,
            };
            harness.answers_pending_approval(state, Some(&source))
        };
        let waiting = "0:2026-12-23T16:00:00Z";
        assert!(answers(&state, Some(waiting)));
        assert!(answers(&state, None));
        assert!(!answers(&state, Some("0:2026-12-23T15:00:00Z")));

        let granted = CodingHarness::grant_pending_rule(&mut state);
        assert_eq!(state.allow_rules, [rule]);
        harness.record_decision_with_rule(
            &mut state, "approval", "approved", None, "human", "app", granted,
        );
        let Some(HarnessEvent::Decision {
            request_id,
            summary,
            by,
            rule,
            ..
        }) = state.events.last()
        else {
            panic!("the user's decision is recorded");
        };
        assert_eq!(request_id, waiting);
        assert_eq!(summary.as_deref(), Some("git push"));
        assert_eq!((by.as_str(), rule.as_deref()), ("human", Some("pushes")));
        assert!(!answers(&state, Some(waiting)));
    }

    #[test]
    fn record_outdated_approval_deduplicates_and_copies_request_fields() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("store.db");
        let store = crate::store::Store::open(&db_path).unwrap();
        let initial_state = HarnessState::blank(dir.path().to_str().unwrap(), None);
        store
            .import_session(
                "s1",
                "wk",
                &initial_state,
                &crate::conversations::SessionExtras::default(),
            )
            .unwrap();
        let req = HarnessEvent::ApprovalRequest {
            tool_name: "bash".into(),
            summary: "git push --force-with-lease".into(),
            index: 1,
            total: 1,
            title: None,
            reason: None,
            rule: None,
            command: None,
        };
        store
            .append_conversation_events("s1", &[req.clone()], "2026-11-16T00:02:00Z")
            .unwrap();

        let ctx = ToolContext::new(dir.path())
            .unwrap()
            .with_store_path(&db_path)
            .with_durable_session_id("s1");
        let harness = CodingHarness::new(
            HarnessConfig {
                memory_enabled: false,
                ..HarnessConfig::default()
            },
            ToolRegistry::new(),
            ctx,
        );
        let mut state = HarnessState::blank(dir.path().to_str().unwrap(), None);
        state.events.push(req);

        harness.record_outdated_approval(&mut state, "human", "app");
        harness.record_outdated_approval(&mut state, "human", "app");
        let decisions: Vec<_> = state
            .events
            .iter()
            .filter(|e| matches!(e, HarnessEvent::Decision { .. }))
            .collect();
        assert_eq!(decisions.len(), 1);
        match decisions[0] {
            HarnessEvent::Decision {
                request,
                request_id,
                outcome,
                answer,
                tool_name,
                summary,
                by,
                via,
                ..
            } => {
                assert_eq!(request, "approval");
                assert_eq!(request_id, "0:2026-11-16T00:02:00Z");
                assert_eq!(outcome, "outdated");
                assert_eq!(answer, &None);
                assert_eq!(tool_name.as_deref(), Some("bash"));
                assert_eq!(summary.as_deref(), Some("git push --force-with-lease"));
                assert_eq!(by, "human");
                assert_eq!(via, "app");
            }
            _ => unreachable!(),
        }
    }
}

#[cfg(test)]
mod attachment_expansion_tests {
    use super::*;

    #[tokio::test]
    async fn repeated_image_marker_expands_to_one_view_image_call() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("repeated.png");
        std::fs::write(&path, b"\x89PNG\r\n\x1a\n").unwrap();
        let harness = CodingHarness::new(
            HarnessConfig::default(),
            crate::builtins::coding_tools(None),
            ToolContext::new(dir.path()).expect("ctx"),
        );
        let mut state = HarnessState::blank(dir.path().to_str().unwrap(), None);
        let marker = format!(
            "[attached image — call view_image on this exact path to see it: {}]",
            path.display()
        );
        state.messages.push(HarnessMessage::User {
            content: format!("first {marker}\nsecond {marker}"),
            human_direction: None,
        });

        harness.expand_attachments(&mut state).await;

        let calls: Vec<_> = state
            .messages
            .iter()
            .filter_map(|message| match message {
                HarnessMessage::Assistant { tool_calls, .. } => Some(tool_calls),
                _ => None,
            })
            .flatten()
            .filter(|call| call.name == "view_image")
            .collect();
        assert_eq!(calls.len(), 1, "{:?}", state.messages);
        let results = state
            .messages
            .iter()
            .filter(|message| matches!(message, HarnessMessage::ToolResult { tool_name, .. } if tool_name == "view_image"))
            .count();
        assert_eq!(results, 1, "{:?}", state.messages);
        let content = state
            .messages
            .iter()
            .find_map(|message| match message {
                HarnessMessage::User { content, .. } => Some(content.as_str()),
                _ => None,
            })
            .unwrap();
        assert_eq!(content.matches("[attached image:").count(), 2, "{content}");
    }
}
