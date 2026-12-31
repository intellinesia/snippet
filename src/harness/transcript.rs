use super::*;

/// The transcript line a recorded event contributes, if any.
///
/// A `Notice` is stored as BOTH an event and a message: the event is what the
/// UIs render, the message is what the model sees next turn. Returning `None`
/// means the event is UI-only and must not enter the model's context.
///
/// Public so a notice recorded into a DORMANT session (no running loop) produces
/// exactly the same transcript entry as one delivered to a live loop.
pub(crate) fn notice_text(event: &HarnessEvent) -> Option<String> {
    match event {
        HarnessEvent::AgentMessage {
            agent_id,
            body,
            outbound,
        } if agent_id == "ambient mode" && !*outbound => Some(
            crate::envelope::Envelope::new("ambient_mode")
                .child("body", body)
                .child(
                    "note",
                    "Context only: no reply needed.",
                )
                .render(),
        ),
        HarnessEvent::AgentMessage {
            agent_id,
            body,
            outbound,
        } if agent_id == "voice classifier" && !*outbound => Some(
            crate::envelope::Envelope::new("heard")
                .attr("source", "voice classifier")
                .child("body", body)
                .child(
                    "note",
                    "Context only: the user did not address you, and no reply or speech is expected.",
                )
                .render(),
        ),
        HarnessEvent::AgentMessage {
            agent_id,
            body,
            outbound,
        } if agent_id == "room digest" && !*outbound => Some(
            crate::envelope::Envelope::new("room_digest")
                .child("body", body)
                .child(
                    "note",
                    "Context only: what was said around the user while they were not talking to you; no reply or speech is expected. Items marked remember carry their event ids as source.",
                )
                .render(),
        ),
        HarnessEvent::AgentMessage {
            agent_id,
            body,
            outbound,
        } => Some(
            crate::envelope::Envelope::new(if *outbound { "sent_to" } else { "reply_from" })
                .attr("agent", agent_id)
                .child("body", body)
                .render(),
        ),
        HarnessEvent::TaskDispatched {
            task_id,
            title,
            session_id,
            by,
        } => Some(
            crate::envelope::Envelope::new("dispatched_by")
                .attr("by", by)
                .attr("title", title)
                .attr("task_id", task_id)
                .attr("session_id", session_id)
                .child(
                    "note",
                    "Informational: this work is already routed to a worker and will report back on its own. Do not dispatch it again.",
                )
                .render(),
        ),
        _ => None,
    }
}

/// A history summary as a provider sends it; content that is already an envelope goes through as is.
pub(crate) fn summary_envelope(kind: &str, content: &str) -> String {
    if crate::envelope::kind(content).is_some() {
        return content.to_string();
    }
    crate::envelope::Envelope::new("summary")
        .attr("kind", kind)
        .child("body", content)
        .render()
}

/// A tool result replayed as plain user text when its call is no longer in the history.
pub(crate) fn tool_result_envelope(tool: &str, output: &str) -> String {
    crate::envelope::Envelope::new("tool_result")
        .attr("tool", tool)
        .child("output", output)
        .render()
}

pub(super) fn queue_held(state: &mut HarnessState, item: QueuedInput) {
    let text = item.text.trim().to_string();
    if !text.is_empty()
        && !state
            .queued_inputs
            .iter()
            .any(|queued| queued.id == item.id)
    {
        state.queued_inputs.push(QueuedInput { text, ..item });
    }
}

pub(super) fn take_queued(state: &mut HarnessState, id: &str) -> Option<String> {
    let i = state.queued_inputs.iter().position(|item| item.id == id)?;
    let text = state.queued_inputs.remove(i).text;
    state.unsent.push(text.clone());
    Some(text)
}

/// A timed wake shouldn't be turned into an answer or bypass a tool approval,
/// including if an attached client tries to steer a queued copy explicitly.
pub(super) fn take_steerable_queued(state: &mut HarnessState, id: &str) -> Option<QueuedInput> {
    let i = state.queued_inputs.iter().position(|item| item.id == id)?;
    if crate::coordination::followups::wake_id(&state.queued_inputs[i].text).is_some()
        || checklist_id(&state.queued_inputs[i]).is_some()
    {
        return None;
    }
    Some(state.queued_inputs.remove(i))
}

impl HarnessState {
    /// Hide internal scheduled wake staging from the editable chat queue.
    /// Call on a presentation copy only: the persisted entries arrange delivery.
    pub(crate) fn hide_scheduled_wake_queue_entries(&mut self) {
        self.queued_inputs.retain(|item| {
            checklist_id(item).is_none()
                && !item.id.strip_prefix("wake:").is_some_and(|id| {
                    crate::coordination::followups::wake_id(&item.text).as_deref() == Some(id)
                })
        });
    }
}

fn checklist_id(item: &QueuedInput) -> Option<String> {
    let id = item.id.strip_prefix("checklist:")?;
    (crate::coordination::checklist_notice::id(&item.text).as_deref() == Some(id))
        .then(|| id.to_owned())
}

impl CodingHarness {
    fn checklist_pending(&self, id: &str) -> bool {
        self.store()
            .zip(self.session_id())
            .is_some_and(|(store, session)| {
                store
                    .checklist_notice_current(&session, id)
                    .unwrap_or(false)
            })
    }
    /// A live work session can use a changed contract at its next safe step.
    /// A held question or approval instead leaves it in the ordinary durable queue.
    pub(super) fn checklist_input(
        &self,
        state: &HarnessState,
        input: LoopInput,
        safe_to_steer: bool,
    ) -> Option<LoopInput> {
        let LoopInput::Queue(item) = &input else {
            return Some(input);
        };
        let Some(id) = checklist_id(item) else {
            return Some(input);
        };
        if !self.checklist_pending(&id) {
            return None;
        }
        if safe_to_steer
            && state.status == HarnessStatus::Running
            && state.pending_question.is_none()
        {
            if state.events.iter().rev().take(128).any(|event| matches!(event,HarnessEvent::Steer{text}|HarnessEvent::UserInput{text} if crate::coordination::checklist_notice::id(text).as_ref()==Some(&id))) {
                return None;
            }
            return Some(LoopInput::UserMessage(item.text.clone()));
        }
        Some(input)
    }

    /// Recheck the wake at the receiving turn, not when the transport enqueues
    /// it. Approval waits, restart, cancellation and a stale retry can all
    /// intervene. Normal queued text and pre-receipt legacy wakes are unchanged.
    pub(super) fn take_admitted_queued(&self, state: &mut HarnessState) -> Vec<QueuedInput> {
        use crate::coordination::followups::wake_id;

        let mut seen = std::collections::HashSet::new();
        std::mem::take(&mut state.queued_inputs)
            .into_iter()
            .filter(|item| {
                if let Some(id) = checklist_id(item) {
                    return seen.insert(format!("checklist:{id}")) && self.checklist_pending(&id);
                }
                let Some(id) = wake_id(&item.text) else {
                    return true;
                };
                if !seen.insert(id.clone()) {
                    return false;
                }
                self.store()
                    .zip(self.session_id())
                    .is_some_and(|(store, session)| {
                        // A transient Store error is retryable: the sender has
                        // not received a receipt, so it will try again.
                        store.followup_receivable(&session, &id).unwrap_or(false)
                    })
            })
            .collect()
    }
}

/// Insert synthetic error results for assistant tool calls that never received
/// one. Every unanswered `tool_call_id` gets a stub result appended right after
/// the contiguous result run that follows its assistant message, preserving the
/// call/result pairing strict providers require.
pub(super) fn repair_unanswered_tool_calls(messages: &mut Vec<HarnessMessage>) {
    let answered: std::collections::HashSet<String> = messages
        .iter()
        .filter_map(|m| match m {
            HarnessMessage::ToolResult { tool_call_id, .. } => Some(tool_call_id.clone()),
            _ => None,
        })
        .collect();
    let mut i = 0;
    while i < messages.len() {
        let missing: Vec<(String, String)> = match &messages[i] {
            HarnessMessage::Assistant { tool_calls, .. } => tool_calls
                .iter()
                .filter(|c| !c.id.is_empty() && !answered.contains(&c.id))
                .map(|c| (c.id.clone(), c.name.clone()))
                .collect(),
            _ => Vec::new(),
        };
        // Insertion point: after the results that did land for this turn.
        let mut j = i + 1;
        while j < messages.len() && matches!(messages[j], HarnessMessage::ToolResult { .. }) {
            j += 1;
        }
        for (id, name) in missing.into_iter().rev() {
            messages.insert(
                j,
                HarnessMessage::ToolResult {
                    tool_call_id: id,
                    tool_name: name,
                    content: json!({
                        "schema_version": 1,
                        "status": "error",
                        "error": {
                            "code": "interrupted",
                            "message": "This tool call was interrupted before it produced a result (the process stopped mid-run). Re-run it if the work is still needed.",
                        }
                    }),
                },
            );
        }
        i = j;
    }
}

/// Insert synthetic error results for tool call events that never received one
/// (e.g. interrupted mid-run or crashed). Every unanswered `ToolCall` gets a
/// stub `ToolResult` appended to preserve the pairing and ensure the transcript
/// record and failure reason remain visible in the UI.
pub(super) fn repair_unanswered_tool_events(events: &mut Vec<HarnessEvent>, from_index: usize) {
    let from_index = from_index.min(events.len());
    let mut pending_tools: Vec<String> = Vec::new();
    for event in &events[from_index..] {
        match event {
            HarnessEvent::ToolCall { tool_name, .. } => {
                pending_tools.push(tool_name.clone());
            }
            HarnessEvent::ToolResult { tool_name, .. } => {
                if let Some(pos) = pending_tools.iter().rposition(|n| n == tool_name) {
                    pending_tools.remove(pos);
                }
            }
            HarnessEvent::InvalidToolCall { tool_name, .. } => {
                if let Some(pos) = pending_tools.iter().rposition(|n| n == tool_name) {
                    pending_tools.remove(pos);
                }
            }
            _ => {}
        }
    }
    for tool_name in pending_tools {
        events.push(HarnessEvent::ToolResult {
            tool_name,
            result: json!({
                "schema_version": 1,
                "status": "error",
                "error": {
                    "code": "interrupted",
                    "message": "This tool call was interrupted before it produced a result (the process stopped mid-run). Re-run it if the work is still needed.",
                }
            }),
        });
    }
}

/// A real tool name is a short, clean identifier. Names with spaces, backticks,
/// dots, or other punctuation come from prose mis-parsed as tool markup.
pub(super) fn is_plausible_tool_name(name: &str) -> bool {
    let name = name.trim();
    !name.is_empty()
        && name.len() <= 40
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

pub(super) fn dbg_short(text: &str) -> String {
    let one_line = text.replace('\n', "\\n");
    one_line.chars().take(160).collect()
}

pub(super) fn tool_error(message: impl Into<String>) -> Value {
    json!({
        "schema_version": 1,
        "status": "error",
        "error": {"code": "invalid_tool_call", "message": message.into()},
    })
}

/// Whether the agent has produced a user-visible reply (`AssistantText`) since the
/// most recent user message — i.e. it actually answered, not just took notes / ran
/// tools. Scans events newest-first, stopping at the last user input.
pub(super) fn replied_since_last_user(events: &[HarnessEvent]) -> bool {
    for e in events.iter().rev() {
        match e {
            HarnessEvent::UserInput { .. } | HarnessEvent::Steer { .. } => return false,
            HarnessEvent::AssistantText { .. } => return true,
            _ => {}
        }
    }
    false
}

/// Like [`replied_since_last_user`], but a successful `speak` also counts: the
/// user heard the answer, so an empty chat line after it is not a missed reply.
pub(super) fn answered_since_last_user(events: &[HarnessEvent]) -> bool {
    for e in events.iter().rev() {
        match e {
            HarnessEvent::UserInput { .. } | HarnessEvent::Steer { .. } => return false,
            HarnessEvent::AssistantText { .. } => return true,
            HarnessEvent::ToolResult { tool_name, result }
                if tool_name == "speak"
                    && result.get("status").and_then(Value::as_str) == Some("success") =>
            {
                return true;
            }
            _ => {}
        }
    }
    false
}

const SILENT_OK_INPUTS: &[&str] = &[
    "ambient_mode",
    "heard",
    "recording",
    "dispatched_by",
    "coordination_board_message",
    "task_plan",
    "task_offer",
    "mission_task_report",
    "automated_wake",
    "worker_question",
    "recurring_run_report",
    "agent_wake_report",
    "direct_message",
    "agent_reply",
];

/// Whether the latest input is an ambient line or a daemon envelope, where
/// Lead ending its turn without text is often the right answer.
pub(super) fn last_input_allows_silence(events: &[HarnessEvent]) -> bool {
    let Some(text) = events.iter().rev().find_map(|e| match e {
        HarnessEvent::UserInput { text } | HarnessEvent::Steer { text } => Some(text.as_str()),
        _ => None,
    }) else {
        return false;
    };
    let text = text.trim_start();
    let text = text
        .strip_prefix(steer_message("").trim_end())
        .map(str::trim_start)
        .unwrap_or(text);
    text.starts_with("<ambient_")
        || text.starts_with("<call_ended")
        || crate::envelope::kind(text).is_some_and(|tag| SILENT_OK_INPUTS.contains(&tag))
}

/// Whether an empty final turn should be re-prompted for a reply. Mission
/// Control may legitimately stay silent after speaking or on an ambient line or
/// envelope; every other conversation still owes the user visible text.
pub(super) fn empty_turn_needs_reply(events: &[HarnessEvent], lead: bool) -> bool {
    if replied_since_last_user(events) {
        return false;
    }
    !(lead && (answered_since_last_user(events) || last_input_allows_silence(events)))
}

/// Record an assistant turn. Near-duplicate *narration* (text accompanying
/// tool calls) is dropped before it enters `events` or `messages` so clients
/// and the on-disk session never see repeated working-aloud status. Turn-final
/// text (no tool calls) is the actual reply and always records — filtering it
/// made legitimate messages vanish from history and clients. Tool-call turns
/// still persist (empty content when redundant) so pairing stays valid.
/// A message the user sent while the agent was working, as the model sees it.
pub(super) fn steer_message(text: &str) -> String {
    if !text.is_empty() && crate::harness::is_daemon_envelope(text) {
        return text.to_string();
    }
    format!("(The user sent this while you were working.)\n{text}")
}

pub(super) fn record_assistant_text(
    state: &mut HarnessState,
    text: String,
    tool_calls: Option<Vec<crate::llm::ToolCallRecord>>,
) {
    let narrating = tool_calls.as_ref().is_some_and(|c| !c.is_empty());
    let redundant = narrating && assistant_text_is_redundant(&text, &state.events);
    let content = text.trim().to_string();
    let calls = tool_calls.unwrap_or_default();
    if !content.is_empty() || !calls.is_empty() {
        state.messages.push(HarnessMessage::Assistant {
            content,
            tool_calls: calls,
        });
    }
    if !redundant && !text.trim().is_empty() {
        state
            .events
            .push(HarnessEvent::AssistantText { text, quiet: false });
    }
}

pub(super) fn normalize_assistant_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut prev_space = false;
    for c in text.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase());
            prev_space = false;
        } else if !prev_space {
            out.push(' ');
            prev_space = true;
        }
    }
    out.trim().to_string()
}

pub(super) fn assistant_text_is_redundant(text: &str, events: &[HarnessEvent]) -> bool {
    let next = normalize_assistant_text(text);
    if next.is_empty() {
        return false;
    }
    let recent: Vec<&str> = events
        .iter()
        .rev()
        .filter_map(|e| match e {
            HarnessEvent::AssistantText { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .take(3)
        .collect();
    for prior in recent {
        let prev = normalize_assistant_text(prior);
        if prev.is_empty() {
            continue;
        }
        if next == prev {
            return true;
        }
        if next.chars().count() >= 24 && prev.contains(&next) {
            return true;
        }
        if prev.chars().count() >= 24 && next.contains(&prev) {
            return true;
        }
        if token_overlap(&next, &prev) >= 0.80 {
            return true;
        }
    }
    false
}

pub(super) fn token_overlap(a: &str, b: &str) -> f64 {
    let as_set: HashSet<&str> = a.split(' ').filter(|w| w.len() > 2).collect();
    let bs_set: HashSet<&str> = b.split(' ').filter(|w| w.len() > 2).collect();
    if as_set.is_empty() || bs_set.is_empty() {
        return 0.0;
    }
    let shared = as_set.intersection(&bs_set).count();
    let denom = as_set.len().min(bs_set.len());
    shared as f64 / denom as f64
}

pub(super) fn normalize_tool_aliases(calls: &mut [GeneratedToolCall]) {
    for call in calls {
        if call.tool_name == "execute_command" {
            call.tool_name = "bash".to_string();
        }
    }
}
