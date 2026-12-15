use super::*;

pub fn scalar_json(state: &HarnessState) -> Result<String, String> {
    let mut probe = state.clone();
    probe.messages = Vec::new();
    probe.events = Vec::new();
    serde_json::to_string(&probe).map_err(|e| format!("serialize session scalar: {e}"))
}

pub fn scalar_json_in_place(state: &mut HarnessState) -> Result<String, String> {
    let messages = std::mem::take(&mut state.messages);
    let events = std::mem::take(&mut state.events);
    let encoded = serde_json::to_string(&*state);
    state.messages = messages;
    state.events = events;
    encoded.map_err(|e| format!("serialize session scalar: {e}"))
}

/// Rebuild a session from its stored scalar plus the logs loaded from their
/// tables.
pub fn state_from_scalar(
    scalar: &str,
    messages: Vec<HarnessMessage>,
    events: Vec<HarnessEvent>,
) -> Result<HarnessState, String> {
    let raw: Value =
        serde_json::from_str(scalar).map_err(|e| format!("deserialize session scalar: {e}"))?;
    let legacy = match raw.get("status").and_then(Value::as_str) {
        Some("completed") => Some(StatusWhy::Reported),
        Some("interrupted") => Some(StatusWhy::Interrupted),
        _ => None,
    };
    let mut state: HarnessState =
        serde_json::from_value(raw).map_err(|e| format!("deserialize session scalar: {e}"))?;
    if state.why.is_none() {
        state.why = legacy;
    }
    state.messages = messages;
    state.events = events;
    state.history_rewritten = false;
    Ok(state)
}

/// Why a session left `running`; the status it implies is fixed per variant.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StatusWhy {
    Question,
    Approval,
    Vault,
    TurnEnd,
    Reported,
    Interrupted,
    Limit {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        resets_at: Option<i64>,
    },
    Restarted,
    Stale,
    WaitingOn {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        on: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        until: Option<String>,
    },
    Billing,
    Auth,
    Fatal,
    GaveUp,
    ProcessExited,
}

impl StatusWhy {
    pub fn status(&self) -> HarnessStatus {
        match self {
            Self::Question | Self::Approval | Self::Vault => HarnessStatus::WaitingForInput,
            Self::TurnEnd
            | Self::Reported
            | Self::Interrupted
            | Self::Limit { .. }
            | Self::Restarted
            | Self::Stale
            | Self::WaitingOn { .. } => HarnessStatus::Idle,
            Self::Billing | Self::Auth | Self::Fatal | Self::GaveUp | Self::ProcessExited => {
                HarnessStatus::Failed
            }
        }
    }
}

/// One status change, written to `session_transitions` on the next save.
#[derive(Debug, Clone, PartialEq)]
pub struct StatusChange {
    pub from: HarnessStatus,
    pub to: HarnessStatus,
    pub why: Option<StatusWhy>,
    pub at: String,
}

impl HarnessStatus {
    /// Not running and not waiting on anyone: ready for the next input.
    pub fn is_parked(self) -> bool {
        matches!(self, HarnessStatus::Idle | HarnessStatus::Failed)
    }
}

/// Complete a turn unless the session has already declared an intentional wait
/// during that turn. The wait is the more specific terminal state.
pub fn transition_turn_end(state: &mut HarnessState) -> bool {
    if matches!(state.why, Some(StatusWhy::WaitingOn { .. })) {
        return false;
    }
    transition(state, HarnessStatus::Idle, Some(StatusWhy::TurnEnd))
}

/// The only writer of `HarnessState::status`. `why` must belong to `to`
/// (none for `running`); a mismatch is a bug and is dropped from the record.
pub fn transition(state: &mut HarnessState, to: HarnessStatus, why: Option<StatusWhy>) -> bool {
    let valid = match (&why, to) {
        (None, HarnessStatus::Running) => true,
        (Some(w), to) => w.status() == to,
        (None, _) => false,
    };
    debug_assert!(valid, "status {to:?} with why {why:?}");
    let why = if valid { why } else { None };
    if state.status == to && state.why == why {
        return false;
    }
    state.transitions.push(StatusChange {
        from: state.status,
        to,
        why: why.clone(),
        at: Utc::now().to_rfc3339(),
    });
    state.status = to;
    state.why = why;
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn waiting_on_transition_records_subject_and_deadline() {
        let mut state = HarnessState::blank("/tmp", None);
        assert!(transition(
            &mut state,
            HarnessStatus::Idle,
            Some(StatusWhy::WaitingOn {
                on: Some("review".into()),
                until: Some("2026-01-01T01:00:00Z".into()),
            })
        ));
        assert_eq!(state.status, HarnessStatus::Idle);
        assert!(matches!(
            state.why,
            Some(StatusWhy::WaitingOn {
                on: Some(ref on),
                until: Some(ref until),
            }) if on == "review" && until == "2026-01-01T01:00:00Z"
        ));
        let change = state.transitions.last().unwrap();
        assert_eq!(change.to, HarnessStatus::Idle);
    }
}
