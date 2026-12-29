use super::*;
use crate::harness::parking::Seal;

// --- daemon drain/admission lease -------------------------------------------

const DEFAULT_DRAIN_TIMEOUT_SECS: u64 = 600;
const MAX_DRAIN_TIMEOUT_SECS: u64 = 3600;
const DRAIN_POLL: std::time::Duration = std::time::Duration::from_secs(5);

#[derive(Debug, Clone)]
pub(crate) struct DrainLease {
    seal: Arc<Seal>,
    sealed: bool,
    pub(crate) id: String,
    pub(crate) owner: String,
    pub(crate) reason: String,
    pub(crate) started_at: chrono::DateTime<chrono::Utc>,
    pub(crate) deadline_at: chrono::DateTime<chrono::Utc>,
}

impl DrainLease {
    fn expired(&self) -> bool {
        !self.seal.active()
    }

    /// A ready scan is only actionable while there is enough lease left for the
    /// restart to begin before admission reopens. The margin is capped for long
    /// deploy leases and scaled down for the short leases used in tests.
    fn restart_commit_margin(&self) -> chrono::Duration {
        ((self.deadline_at - self.started_at) / 2).min(chrono::Duration::seconds(30))
    }

    fn can_commit_restart(&self) -> bool {
        self.deadline_at - chrono::Utc::now() > self.restart_commit_margin()
    }

    fn view(&self) -> serde_json::Value {
        let remaining = (self.deadline_at - chrono::Utc::now()).num_seconds().max(0);
        let margin = self.restart_commit_margin();
        serde_json::json!({
            "id": self.id,
            "owner": self.owner,
            "sealed": self.sealed,
            "committed": self.seal.committed.load(Ordering::Acquire),
            "reason": self.reason,
            "started_at": self.started_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            "deadline_at": self.deadline_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            "remaining_secs": remaining,
            "restart_commit_margin_secs": margin.num_seconds(),
            "restart_commit_before": (self.deadline_at - margin).to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        })
    }
}

/// The daemon-wide admission lease. It is deliberately process-local: its job is
/// to close the pre-restart admission race in the process that is about to be
/// replaced. Work accepted while it is active is durable in `drain_starts`.
#[derive(Default)]
pub(crate) struct DrainControl {
    lease: std::sync::Mutex<Option<DrainLease>>,
    flushing: tokio::sync::Mutex<HashMap<String, std::sync::Weak<()>>>,
    pub(super) restores: Arc<std::sync::atomic::AtomicUsize>,
    poisoned: std::sync::atomic::AtomicBool,
}

pub(crate) enum DrainBegin {
    Acquired(DrainLease),
    Busy(DrainLease),
}

impl DrainControl {
    pub(crate) fn begin(
        &self,
        lease_id: Option<String>,
        owner: &str,
        reason: &str,
        timeout_secs: u64,
    ) -> Result<DrainBegin, String> {
        let mut guard = self.lease.lock().map_err(|_| {
            self.poisoned.store(true, Ordering::Release);
            "drain lease lock poisoned".to_string()
        })?;
        if let Some(current) = guard.as_ref() {
            if current.expired() {
                *guard = None;
            } else if lease_id.as_deref() == Some(current.id.as_str()) {
                return Ok(DrainBegin::Acquired(current.clone()));
            } else {
                return Ok(DrainBegin::Busy(current.clone()));
            }
        }
        let now = chrono::Utc::now();
        let deadline_at =
            now + chrono::Duration::seconds(timeout_secs.clamp(1, MAX_DRAIN_TIMEOUT_SECS) as i64);
        let lease = DrainLease {
            sealed: false,
            seal: Arc::new(Seal {
                deadline: deadline_at,
                committed: Default::default(),
                released: Default::default(),
            }),
            id: lease_id.unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string()),
            owner: owner.trim().to_string(),
            reason: reason.trim().to_string(),
            started_at: now,
            deadline_at,
        };
        *guard = Some(lease.clone());
        Ok(DrainBegin::Acquired(lease))
    }

    pub(crate) fn active(&self) -> Option<DrainLease> {
        let mut guard = match self.lease.lock() {
            Ok(guard) => guard,
            Err(_) => {
                self.poisoned.store(true, Ordering::Release);
                return None;
            }
        };
        if guard.as_ref().is_some_and(DrainLease::expired) {
            *guard = None;
        }
        guard.clone()
    }

    pub(crate) fn admission_closed(&self) -> bool {
        self.poisoned.load(Ordering::Acquire) || self.active().is_some()
    }

    pub(crate) fn release(&self, lease_id: &str) -> Result<bool, String> {
        let mut guard = self.lease.lock().map_err(|_| {
            self.poisoned.store(true, Ordering::Release);
            "drain lease lock poisoned".to_string()
        })?;
        if let Some(lease) = guard.as_ref()
            && lease.id == lease_id
            && !lease.seal.committed.load(Ordering::Acquire)
        {
            lease.seal.released.store(true, Ordering::Release);
            *guard = None;
            return Ok(true);
        }
        Ok(false)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct DrainBusySession {
    id: String,
    status: String,
    reason: String,
    protected: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct DrainStateError {
    id: Option<String>,
    error: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RestartScan {
    pub(crate) busy: Vec<DrainBusySession>,
    pub(crate) errors: Vec<DrainStateError>,
    pub(crate) scanned_sessions: usize,
}

impl RestartScan {
    fn idle(&self) -> bool {
        self.busy.is_empty() && self.errors.is_empty()
    }
}

fn scan_error(id: Option<String>, error: impl Into<String>) -> DrainStateError {
    DrainStateError {
        id,
        error: error.into(),
    }
}

fn inspect_lane_states(id: &str, state: &serde_json::Value, scan: &mut RestartScan) {
    let Some(lanes) = state.get("lanes") else {
        return;
    };
    let Some(lanes) = lanes.as_array() else {
        scan.errors.push(scan_error(
            Some(id.to_string()),
            "state_json.lanes is not an array",
        ));
        return;
    };
    for (index, lane) in lanes.iter().enumerate() {
        let lane_id = lane
            .get("id")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("unknown");
        let Some(status) = lane.get("status").and_then(serde_json::Value::as_str) else {
            scan.errors.push(scan_error(
                Some(id.to_string()),
                format!("lane {lane_id} at index {index} has no readable status"),
            ));
            continue;
        };
        match status {
            "running" | "paused" => scan.busy.push(DrainBusySession {
                id: format!("{id}/lanes/{lane_id}"),
                status: status.to_string(),
                reason: "embedded lane is still active".to_string(),
                protected: true,
            }),
            "completed" | "failed" | "cancelled" => {}
            unknown => scan.errors.push(scan_error(
                Some(id.to_string()),
                format!("lane {lane_id} has unknown status `{unknown}`"),
            )),
        }
    }
}

fn inspect_restart_row(
    id: String,
    row_status: String,
    state_json: Option<String>,
    scan: &mut RestartScan,
) {
    let mut parsed = None;
    if let Some(raw) = state_json.as_deref() {
        match serde_json::from_str::<serde_json::Value>(raw) {
            Ok(value) if value.is_object() => {
                if let Err(error) = crate::harness::state_from_scalar(raw, vec![], vec![]) {
                    scan.errors.push(scan_error(Some(id.clone()), error));
                }
                inspect_lane_states(&id, &value, scan);
                parsed = Some(value);
            }
            Ok(_) => scan.errors.push(scan_error(
                Some(id.clone()),
                "state_json is valid JSON but not an object",
            )),
            Err(error) => scan.errors.push(scan_error(
                Some(id.clone()),
                format!("state_json is corrupt: {error}"),
            )),
        }
    } else {
        scan.errors
            .push(scan_error(Some(id.clone()), "state_json is missing"));
    }

    if let Some(state) = parsed.as_ref() {
        let raw_scalar_status = state
            .get("status")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        let scalar_status = raw_scalar_status.as_str();
        let normalized_scalar = scalar_status.and_then(|status| match status {
            "running" => Some("running"),
            "waiting_for_input" => Some("waiting_for_input"),
            "failed" => Some("failed"),
            "idle" | "completed" | "interrupted" => Some("idle"),
            _ => None,
        });
        let normalized_row = match row_status.as_str() {
            "running" => Some("running"),
            "waiting_for_input" => Some("waiting_for_input"),
            "failed" => Some("failed"),
            "idle" | "completed" | "interrupted" | "stopped" => Some("idle"),
            _ => None,
        };
        match (normalized_scalar, normalized_row) {
            (Some(scalar), Some(row)) if scalar != row => scan.errors.push(scan_error(
                Some(id.clone()),
                format!(
                    "session row status `{row_status}` disagrees with scalar status `{scalar}`"
                ),
            )),
            (None, _) => scan.errors.push(scan_error(
                Some(id.clone()),
                "state_json.status is missing or unknown",
            )),
            _ => {}
        }
    }

    match row_status.as_str() {
        "running" => scan.busy.push(DrainBusySession {
            id,
            status: row_status,
            reason: "session is mid-turn".to_string(),
            protected: true,
        }),
        "waiting_for_input" => {
            let kind = parsed.as_ref().and_then(|state| {
                state
                    .get("why")
                    .and_then(|why| why.get("kind"))
                    .and_then(serde_json::Value::as_str)
            });
            match kind {
                Some("question") => {
                    if !parsed
                        .as_ref()
                        .and_then(|s| s.get("pending_question"))
                        .is_some_and(|q| crate::meta::parse_ask_user(q).is_ok())
                    {
                        scan.errors
                            .push(scan_error(Some(id.clone()), "invalid pending_question"));
                    }
                    scan.busy.push(DrainBusySession {
                        id,
                        status: row_status,
                        reason: "session is waiting on a question".into(),
                        protected: true,
                    });
                }
                Some(kind @ ("approval" | "vault")) => scan.busy.push(DrainBusySession {
                    id,
                    status: row_status,
                    reason: format!("session is waiting on a protected {kind} decision"),
                    protected: true,
                }),
                Some(other) => scan.errors.push(scan_error(
                    Some(id),
                    format!("waiting session has unknown why.kind `{other}`"),
                )),
                None => scan.errors.push(scan_error(
                    Some(id),
                    "waiting session has no readable why.kind",
                )),
            }
        }
        // Current and legacy terminal/parked row spellings. They cannot be
        // mid-turn, but their scalar state was still validated above.
        "idle" | "failed" | "completed" | "interrupted" | "stopped" => {}
        unknown => scan.errors.push(scan_error(
            Some(id),
            format!("unknown session status `{unknown}`"),
        )),
    }
}

async fn scan_restart_state(daemon: &Daemon) -> Result<RestartScan, crate::store::StoreError> {
    let sessions = daemon.sessions.lock().await;
    scan_locked(daemon, &sessions)
}

fn scan_locked(
    daemon: &Daemon,
    sessions: &HashMap<String, LiveSession>,
) -> Result<RestartScan, crate::store::StoreError> {
    let rows = daemon.store.with_read_connection(|conn| {
        let mut stmt = conn.prepare("SELECT id, status, state_json FROM sessions")?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?;
        rows.collect::<Result<Vec<_>, _>>()
    })?;
    let mut scan = RestartScan {
        scanned_sessions: rows.len(),
        ..RestartScan::default()
    };
    if daemon.drain.restores.load(Ordering::Acquire) != 0 {
        scan.errors
            .push(scan_error(None, "checkpoint restore in progress"));
    }
    for (id, live) in sessions {
        if live.join.is_finished() {
            continue;
        }
        if !rows.iter().any(|(row, _, _)| row == id) {
            scan.errors.push(scan_error(
                Some(id.clone()),
                "live session missing durable row",
            ));
        }
        if !live.parking.check(None) {
            scan.busy.push(DrainBusySession {
                id: id.clone(),
                status: "admitted".into(),
                reason: "receiver has not yet acknowledged a parked boundary".into(),
                protected: true,
            });
        }
    }
    for (id, status, state_json) in rows {
        inspect_restart_row(id, status, state_json, &mut scan);
    }
    Ok(scan)
}

// The caller holds sessions across the scan, the receiver barriers and commitment.
fn seal_locked(
    daemon: &Daemon,
    sessions: &HashMap<String, LiveSession>,
    expected: &DrainLease,
    commit: bool,
) -> bool {
    let Ok(mut guard) = daemon.drain.lease.lock() else {
        return false;
    };
    let Some(current) = guard.as_mut() else {
        return false;
    };
    if !Arc::ptr_eq(&current.seal, &expected.seal)
        || !current.can_commit_restart()
        || current.seal.committed.load(Ordering::Acquire)
    {
        return false;
    }
    if !current.sealed {
        for live in sessions.values().filter(|live| !live.join.is_finished()) {
            if !live.parking.check(Some(&current.seal)) {
                // Do not leave a partial barrier behind on a concurrent autonomous wake.
                for live in sessions.values() {
                    live.parking.unseal();
                }
                return false;
            }
        }
        current.sealed = true;
    }
    if !current.can_commit_restart() {
        return false;
    }
    if commit {
        current.seal.committed.store(true, Ordering::Release);
    }
    true
}

#[derive(Debug)]
enum DrainWait {
    Ready,
    NotReady(RestartScan),
}

async fn wait_for_drain_ready_with(
    daemon: &Shared,
    timeout: std::time::Duration,
    poll: std::time::Duration,
) -> DrainWait {
    let started = std::time::Instant::now();
    loop {
        match scan_restart_state(daemon).await {
            Ok(scan) if scan.idle() => return DrainWait::Ready,
            Ok(scan) => {
                if started.elapsed() >= timeout {
                    return DrainWait::NotReady(scan);
                }
            }
            Err(error) => {
                return DrainWait::NotReady(RestartScan {
                    errors: vec![scan_error(
                        None,
                        format!("session store unreadable: {error}"),
                    )],
                    ..RestartScan::default()
                });
            }
        }
        tokio::time::sleep(poll).await;
    }
}

/// Close admission, wait for protected work to finish, and return true only
/// when the authoritative scan is cleanly idle. The lease stays active on the
/// ready path because the caller is expected to restart immediately; on every
/// other path it is released so ordinary work can resume.
async fn drain_for_restart_with(
    daemon: &Shared,
    owner: &str,
    timeout: std::time::Duration,
    poll: std::time::Duration,
) -> bool {
    let lease = match daemon
        .begin_daemon_drain(None, owner, "restart", timeout.as_secs().max(1))
        .await
    {
        Ok(lease) => lease,
        Err(error) => {
            eprintln!("[restart] could not acquire drain lease for {owner}: {error}");
            return false;
        }
    };
    let started = std::time::Instant::now();
    let ready = match wait_for_drain_ready_with(daemon, timeout, poll).await {
        DrainWait::Ready if lease.can_commit_restart() => {
            let sessions = daemon.sessions.lock().await;
            scan_locked(daemon, &sessions).is_ok_and(|scan| scan.idle())
                && daemon.store.count_pending_drain_starts().is_ok()
                && started.elapsed() < timeout
                && seal_locked(daemon, &sessions, &lease, true)
        }
        DrainWait::Ready => {
            eprintln!(
                "[restart] drain for {owner} became ready too close to lease expiry; not restarting"
            );
            false
        }
        DrainWait::NotReady(scan) => {
            eprintln!(
                "[restart] drain for {owner} failed closed: busy={} errors={}",
                scan.busy.len(),
                scan.errors.len()
            );
            false
        }
    };
    if !ready {
        let _admission = daemon.sessions.lock().await;
        if daemon
            .drain
            .active()
            .is_some_and(|l| Arc::ptr_eq(&l.seal, &lease.seal))
        {
            let _ = daemon.drain.release(&lease.id);
        }
    }
    ready
}

async fn drain_for_restart(daemon: &Shared, owner: &str) -> bool {
    drain_for_restart_with(
        daemon,
        owner,
        std::time::Duration::from_secs(DEFAULT_DRAIN_TIMEOUT_SECS),
        DRAIN_POLL,
    )
    .await
}

// --- drain admission policy ---------------------------------------------------

fn waiting_kind(state: &crate::harness::HarnessState) -> Option<&'static str> {
    if state.status != crate::harness::HarnessStatus::WaitingForInput {
        return None;
    }
    match state.why.as_ref() {
        Some(crate::harness::StatusWhy::Question) => Some("question"),
        Some(crate::harness::StatusWhy::Approval) => Some("approval"),
        Some(crate::harness::StatusWhy::Vault) => Some("vault"),
        _ => None,
    }
}

fn held_input_payload(
    input: &LoopInput,
    guard: Option<TaskDeliveryGuard<'_>>,
) -> Result<crate::drain::HeldInput, String> {
    let (inner, source) = input.clone().unwrap_source();
    if matches!(
        inner,
        LoopInput::Approve | LoopInput::ApproveAll | LoopInput::ApproveRule | LoopInput::Deny
    ) {
        return Err(
            "approval decisions are never drain-held: they would be unsafe against a future prompt"
                .to_string(),
        );
    }
    let source = source.map(|source| crate::drain::HeldDecisionSource {
        by: source.by,
        via: source.via,
        human_direction: source.human_direction,
        request_id: source.request_id,
    });
    let guard = guard.map(|guard| crate::drain::HeldTaskGuard {
        task_id: guard.task_id.to_string(),
        attempt: guard.attempt,
        brief_event: guard.brief.map(|(event, _)| event.to_string()),
        brief_recipient: guard.brief.map(|(_, recipient)| recipient.to_string()),
    });
    serde_json::to_string(&inner).map_err(|error| error.to_string())?;
    Ok(crate::drain::HeldInput {
        input: inner,
        source,
        guard,
    })
}

fn protected_input_passes(
    id: &str,
    input: &LoopInput,
    has_task_guard: bool,
    target_live: bool,
) -> Result<bool, String> {
    match input.inner() {
        // These cannot start a turn. Interrupt and queue removal actively help
        // the drain converge; Notice is explicitly non-waking.
        LoopInput::Interrupt
        | LoopInput::Unqueue(_)
        | LoopInput::DropQueued
        | LoopInput::Notice(_) => return Ok(target_live),
        LoopInput::Approve | LoopInput::ApproveAll | LoopInput::ApproveRule | LoopInput::Deny => {
            let Some(path) = state_path_for_id(id) else {
                return Err(format!("cannot locate session `{id}` during drain"));
            };
            let Some(state) = read_session_meta(&path) else {
                return Err(format!("cannot read session `{id}` metadata during drain"));
            };
            return match waiting_kind(&state) {
                Some("approval" | "vault") if target_live => Ok(true),
                Some("approval" | "vault") => Err(format!(
                    "session `{id}` has a protected approval/vault wait but no live receiver"
                )),
                Some(other) => Err(format!(
                    "session `{id}` is waiting on {other}, not an approval/vault decision"
                )),
                None => Err(format!(
                    "session `{id}` has no protected approval/vault wait"
                )),
            };
        }
        LoopInput::Answer(_) => {
            let Some(path) = state_path_for_id(id) else {
                return Err(format!("cannot locate session `{id}` during drain"));
            };
            let Some(state) = read_session_meta(&path) else {
                return Err(format!("cannot read session `{id}` metadata during drain"));
            };
            return match waiting_kind(&state) {
                Some("question") if state.pending_question.is_some() && target_live => Ok(true),
                Some("approval" | "vault") if target_live => Ok(true),
                Some("question" | "approval" | "vault") => Err(format!(
                    "session `{id}` has a protected input wait but no live receiver"
                )),
                Some(other) => Err(format!(
                    "session `{id}` is waiting on {other}, not a question"
                )),
                None => Err(format!(
                    "session `{id}` has no protected question/approval wait"
                )),
            };
        }
        LoopInput::UserMessage(_) if !has_task_guard => {
            let Some(path) = state_path_for_id(id) else {
                return Err(format!("cannot locate session `{id}` during drain"));
            };
            let Some(state) = read_session_meta(&path) else {
                return Err(format!("cannot read session `{id}` metadata during drain"));
            };
            // A user message to a running session is a steer of the protected
            // turn already in flight. To a live pending question it is also the
            // answer path the harness already uses (`UserMessage` and `Answer`
            // share it), not a new start. Holding either shape as a queued item
            // would strand it behind the very question it was meant to answer.
            if state.status == crate::harness::HarnessStatus::WaitingForInput
                && state.why == Some(crate::harness::StatusWhy::Question)
                && state.pending_question.is_some()
            {
                return if target_live {
                    Ok(true)
                } else {
                    Err(format!(
                        "session `{id}` has a pending question but no live receiver during drain"
                    ))
                };
            }
            return Ok(target_live && state.status == crate::harness::HarnessStatus::Running);
        }
        _ => {}
    }
    Ok(false)
}

impl Daemon {
    /// Drain admission decision. MUST be called while `self.sessions` is locked:
    /// lease acquisition takes the same mutex, so this check cannot interleave
    /// with the final restart check. The policy is explicit:
    ///
    /// - steers/cancels/decisions belonging to an already-running or protected
    ///   waiting turn pass;
    /// - ordinary messages, queued messages, lane/task starts and controls that
    ///   can wake work are durably held in `drain_starts`;
    /// - approval decisions that do not match a live protected wait fail closed
    ///   instead of being replayed against an unrelated future prompt;
    /// - unreadable/unknown session state fails closed.
    pub(super) fn admit_input_for_drain_locked(
        &self,
        id: &str,
        input: &LoopInput,
        guard: Option<TaskDeliveryGuard<'_>>,
        target_live: bool,
    ) -> Result<Option<DeliveryOutcome>, String> {
        if !self.daemon_draining() {
            return Ok(None);
        }
        // A cancel addressed to a session with no live receiver is already
        // satisfied: acknowledge it without resurrecting the loop or replaying
        // it against unrelated post-restart work. Queue mutations cannot be
        // applied safely without the live writer, so they fail closed rather
        // than becoming destructive future replays.
        if matches!(input.inner(), LoopInput::Interrupt) && !target_live {
            return Ok(Some(DeliveryOutcome::Stale));
        }
        if matches!(input.inner(), LoopInput::Unqueue(_) | LoopInput::DropQueued) && !target_live {
            return Err(format!(
                "session `{id}` has no live writer for a queue mutation during drain"
            ));
        }
        let sealed = self.drain.active().is_some_and(|lease| lease.sealed);
        if !sealed && protected_input_passes(id, input, guard.is_some(), target_live)? {
            return Ok(None);
        }
        if !matches!(
            input.inner(),
            LoopInput::UserMessage(_) | LoopInput::Queue(_)
        ) {
            return Err("session control unavailable during drain; retry after release".into());
        }
        let payload = held_input_payload(input, guard)?;
        let now = chrono::Utc::now().to_rfc3339();
        let drain_id = self
            .store
            .enqueue_drain_start(id, &payload, &now)
            .map_err(|error| format!("durable drain hold failed for `{id}`: {error}"))?;
        eprintln!("[drain] held input {drain_id} for session `{id}`");
        Ok(Some(DeliveryOutcome::Held))
    }
}

// --- drain-held start flushing ------------------------------------------------

fn restore_held_input(held: crate::drain::HeldInput, drain_id: &str) -> LoopInput {
    let input = match held.input {
        // A held answer or message is new work, never a steer into whatever turn
        // happens to be running after the restart. Queueing preserves that order;
        // the harness fires it once when the target becomes idle.
        LoopInput::UserMessage(text) | LoopInput::Answer(text) => {
            LoopInput::Queue(crate::harness::QueuedInput {
                id: format!("{}{drain_id}", crate::drain::DRAIN_QUEUE_PREFIX),
                text,
            })
        }
        other => other,
    };
    match held.source {
        Some(source) => input.with_decision_source(crate::harness::DecisionSource {
            by: source.by,
            via: source.via,
            human_direction: source.human_direction,
            request_id: source.request_id,
        }),
        None => input,
    }
}

/// Atomically admit to the durable queue only if there is still no live writer.
/// The sessions mutex stays held across the SQLite transaction: every daemon
/// process-start path inserts under the same mutex, so a writer cannot appear
/// between the liveness check and the commit and then overwrite the queued fact
/// from stale in-memory state.
async fn admit_queue_if_not_live(
    daemon: &Daemon,
    drain_id: &str,
    session_id: &str,
    item: &crate::harness::QueuedInput,
    now: &str,
) -> Result<bool, crate::store::StoreError> {
    let sessions = daemon.sessions.lock().await;
    let live = sessions
        .get(session_id)
        .is_some_and(|session| !session.join.is_finished() && !session.input_tx.is_closed());
    if live || daemon.daemon_draining() {
        return Ok(false);
    }
    daemon
        .store
        .admit_drain_start_to_session_queue(drain_id, session_id, item, now)
}

/// Flush durable starts after the lease ends (normally in the fresh process
/// after a restart). Unguarded text for a non-live session is admitted to that
/// session's durable queue and marked complete in ONE SQLite transaction. That
/// is the exact-once core: a crash either leaves both facts absent or both
/// present, never a duplicated start. Guarded task deliveries still go through
/// `admit_task_delivery`, because their ownership/cancellation transaction is
/// part of the delivery contract.
pub(crate) async fn flush_drain_starts(daemon: &Shared, limit: usize) -> usize {
    if daemon.daemon_draining() {
        return 0;
    }
    let mut inflight = daemon.drain.flushing.lock().await;
    inflight.retain(|_, receipt| receipt.strong_count() > 0);
    let rows = match daemon.store.pending_drain_starts(limit + inflight.len()) {
        Ok(rows) => rows,
        Err(error) => {
            eprintln!("[drain] pending starts unreadable: {error}");
            return 0;
        }
    };
    let mut flushed = 0;
    for row in rows {
        if inflight.contains_key(&row.id) {
            continue;
        }
        let now = chrono::Utc::now().to_rfc3339();
        let held = match serde_json::from_str::<crate::drain::HeldInput>(&row.payload_json) {
            Ok(held) => held,
            Err(error) => {
                let _ = daemon.store.fail_drain_start(
                    &row.id,
                    &format!("held input payload is corrupt: {error}"),
                    &now,
                );
                continue;
            }
        };
        let input = restore_held_input(held.clone(), &row.id);
        let guard = held.guard.as_ref().map(|guard| TaskDeliveryGuard {
            task_id: guard.task_id.as_str(),
            attempt: guard.attempt,
            brief: match (
                guard.brief_event.as_deref(),
                guard.brief_recipient.as_deref(),
            ) {
                (Some(event), Some(recipient)) => Some((event, recipient)),
                _ => None,
            },
        });

        let can_queue_atomically = guard.is_none() && matches!(input.inner(), LoopInput::Queue(_));
        if can_queue_atomically {
            let LoopInput::Queue(item) = input.inner() else {
                unreachable!();
            };
            match admit_queue_if_not_live(daemon, &row.id, &row.session_id, item, &now).await {
                Ok(true) => {
                    // Start the parked loop best-effort. If startup itself is not
                    // possible yet, the durable queue entry remains and a later
                    // ordinary open/resume consumes it exactly once.
                    let _ = daemon.ensure_live(&row.session_id).await;
                    flushed += 1;
                    continue;
                }
                Ok(false) => {
                    // A live writer already exists; use its input channel below.
                }
                Err(error) => {
                    let _ = daemon.store.fail_drain_start(
                        &row.id,
                        &format!("atomic queue admission failed closed: {error}"),
                        &now,
                    );
                    continue;
                }
            }
        }

        let LoopInput::Queue(item) = input.inner() else {
            let _ =
                daemon
                    .store
                    .fail_drain_start(&row.id, "control cannot be replayed safely", &now);
            continue;
        };
        let receipt = Arc::new(());
        inflight.insert(row.id.clone(), Arc::downgrade(&receipt));
        let delivery = LoopInput::DrainQueue {
            id: row.id.clone(),
            item: item.clone(),
            receipt,
        };
        match daemon
            .deliver_drain_replay(&row.session_id, delivery, guard)
            .await
        {
            Ok(DeliveryOutcome::Delivered) => flushed += 1,
            Ok(DeliveryOutcome::Stale) => {
                let _ = daemon
                    .store
                    .fail_drain_start(&row.id, "stale task guard", &now);
            }
            Ok(DeliveryOutcome::Held) => {
                // Another drain was acquired concurrently. Leave the row pending;
                // it will flush when that lease ends too.
            }
            Err(error) => {
                let _ = daemon.store.fail_drain_start(
                    &row.id,
                    &format!("resume delivery failed closed: {error}"),
                    &now,
                );
            }
        }
    }
    flushed
}

/// Restart/lease-release continuation for drain-held starts. The loop is cheap
/// when the table is empty and, most importantly, runs again in the fresh
/// daemon after the process that accepted the start has exited.
pub(crate) async fn drain_start_flush_loop(daemon: Shared) {
    loop {
        if !daemon.daemon_draining() {
            let _ = flush_drain_starts(&daemon, 64).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
}

/// model so edits (image support, model swap, new profile) apply immediately.
/// A running turn is never interrupted — a busy session stays queued and is
/// rebuilt the moment it goes idle (its model is only used at the next turn
/// anyway, so nothing is lost by waiting).
pub(crate) async fn config_watch_loop(daemon: Shared) {
    use std::collections::HashSet;
    use std::time::Duration;

    let path = daemon.config_path.clone();
    let mut last_mtime = tokio::fs::metadata(&path)
        .await
        .ok()
        .and_then(|m| m.modified().ok());
    let mut pending: HashSet<String> = HashSet::new();

    loop {
        tokio::time::sleep(Duration::from_secs(2)).await;

        if let Ok(meta) = tokio::fs::metadata(&path).await
            && let Ok(mtime) = meta.modified()
            && Some(mtime) != last_mtime
        {
            last_mtime = Some(mtime);
            daemon.reload_config().await;
            let ids: Vec<String> = daemon.sessions.lock().await.keys().cloned().collect();
            eprintln!(
                "config.toml changed — reloaded; rebuilding {} live session model(s)",
                ids.len()
            );
            pending.extend(ids);
        }

        if pending.is_empty() {
            continue;
        }
        let mut done = Vec::new();
        for id in pending.iter() {
            match daemon.rebuild_session_model(id).await {
                RebuildOutcome::Rebuilt | RebuildOutcome::Gone => done.push(id.clone()),
                RebuildOutcome::Busy => {} // retry next tick
            }
        }
        for id in done {
            pending.remove(&id);
        }
    }
}

/// Keep worktree sessions' diff totals current: every row once at start, then whatever is running
/// or was active in the last few minutes, so a turn's edits and a finished turn both show up.
pub(crate) async fn worktree_totals_loop(daemon: Shared) {
    use std::time::Duration;

    let mut active_since = None;
    loop {
        let d = daemon.clone();
        let _ = tokio::task::spawn_blocking(move || {
            crate::session_stats::refresh_worktree_totals(&d.store, active_since);
        })
        .await;
        tokio::time::sleep(Duration::from_secs(20)).await;
        active_since = Some(chrono::Utc::now().timestamp() - 300);
    }
}

// --- machine-readable drain/build contracts ----------------------------------

fn drain_counts(store: &crate::store::Store) -> serde_json::Value {
    match (
        store.count_pending_drain_starts(),
        store.count_failed_drain_starts(),
        store.drain_start_statuses(20),
    ) {
        (Ok(pending), Ok(failed), Ok(recent)) => serde_json::json!({
            "pending": pending,
            "failed": failed,
            "recent": recent,
            "readable": true,
        }),
        (pending, failed, recent) => serde_json::json!({
            "readable": false,
            "error": pending
                .err()
                .or_else(|| failed.err())
                .or_else(|| recent.err())
                .map(|error| error.to_string()),
        }),
    }
}

/// Machine-readable drain and restart readiness. `safe_to_restart` is true only
/// while a lease is actively holding admission AND the authoritative scan has
/// no busy work or unreadable/unknown state. That conjunction is deliberate: a
/// scan by itself still has the old check/act race.
pub(crate) async fn drain_status_json(daemon: &Daemon) -> serde_json::Value {
    let sessions = daemon.sessions.lock().await;
    let scan = scan_locked(daemon, &sessions);
    // Read the lease after the scan: if it expired while the authoritative
    // scan was running, admission is open again and must not be reported held.
    let lease = daemon.drain.active();
    let admission_closed = daemon.daemon_draining();
    let scan_json = match &scan {
        Ok(scan) => serde_json::json!({
            "readable": true,
            "scanned_sessions": scan.scanned_sessions,
            "busy": scan.busy,
            "errors": scan.errors,
        }),
        Err(error) => serde_json::json!({
            "readable": false,
            "busy": [],
            "errors": [{"id": null, "error": error.to_string()}],
        }),
    };
    let held = drain_counts(&daemon.store);
    let safe = held["readable"] == true
        && scan.as_ref().is_ok_and(RestartScan::idle)
        && lease
            .as_ref()
            .is_some_and(|l| seal_locked(daemon, &sessions, l, false));
    let lease = daemon.drain.active();
    serde_json::json!({
        "draining": admission_closed,
        "admission": if admission_closed { "held" } else { "open" },
        "lease": lease.as_ref().map(DrainLease::view),
        "scan": scan_json,
        "held_starts": held,
        "safe_to_restart": safe && lease.as_ref().is_some_and(DrainLease::can_commit_restart),
    })
}

#[derive(Deserialize)]
pub(crate) struct DrainBeginRequest {
    lease_id: Option<String>,
    owner: Option<String>,
    timeout_secs: Option<u64>,
    reason: Option<String>,
}

pub(crate) async fn drain_status(State(daemon): State<Shared>) -> Response {
    Json(drain_status_json(&daemon).await).into_response()
}

pub(crate) async fn begin_drain(
    State(daemon): State<Shared>,
    Json(req): Json<DrainBeginRequest>,
) -> Response {
    let owner = req
        .owner
        .as_deref()
        .map(str::trim)
        .filter(|owner| !owner.is_empty())
        .unwrap_or("api")
        .to_string();
    let reason = req
        .reason
        .as_deref()
        .map(str::trim)
        .filter(|reason| !reason.is_empty())
        .unwrap_or("deploy")
        .to_string();
    let timeout = req.timeout_secs.unwrap_or(DEFAULT_DRAIN_TIMEOUT_SECS);
    if timeout > MAX_DRAIN_TIMEOUT_SECS {
        return api_error(
            StatusCode::BAD_REQUEST,
            format!("drain timeout exceeds {MAX_DRAIN_TIMEOUT_SECS}s"),
        );
    }
    match daemon
        .begin_daemon_drain(req.lease_id, &owner, &reason, timeout)
        .await
    {
        Ok(lease) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "acquired": true,
                "lease": lease.view(),
                "status": drain_status_json(&daemon).await,
            })),
        )
            .into_response(),
        Err(error) => (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "acquired": false,
                "error": error,
                "status": drain_status_json(&daemon).await,
            })),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
pub(crate) struct DrainReleaseRequest {
    lease_id: String,
}

pub(crate) async fn release_drain(
    State(daemon): State<Shared>,
    Json(req): Json<DrainReleaseRequest>,
) -> Response {
    if daemon.release_daemon_drain(&req.lease_id).await {
        let flushing = daemon.clone();
        tokio::spawn(async move {
            flush_drain_starts(&flushing, 64).await;
        });
        (
            StatusCode::OK,
            Json(serde_json::json!({
                "released": true,
                "status": drain_status_json(&daemon).await,
            })),
        )
            .into_response()
    } else {
        (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "released": false,
                "error": "no active drain lease with that id",
                "status": drain_status_json(&daemon).await,
            })),
        )
            .into_response()
    }
}

fn sha256_file(path: &std::path::Path) -> Result<String, String> {
    use sha2::Digest;
    let bytes = std::fs::read(path).map_err(|error| error.to_string())?;
    Ok(format!("{:x}", sha2::Sha256::digest(bytes)))
}

/// Verify what is actually running after a restart. `path_sha256` hashes the
/// current filesystem entry while `running_sha256` reads `/proc/self/exe` (the
/// inode this process is executing), so a deploy can compare the two even when
/// the old binary was replaced underneath the previous process.
pub(crate) async fn build_info() -> Response {
    let exe_path = resolve_exe_path();
    let path_sha256 = exe_path.as_ref().and_then(|path| sha256_file(path).ok());
    #[cfg(target_os = "linux")]
    let (running_path, running_sha256) = {
        static RUNNING_SHA256: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
        let running = std::fs::read_link("/proc/self/exe")
            .ok()
            .map(|path| path.display().to_string());
        let hash = RUNNING_SHA256
            .get_or_init(|| sha256_file(std::path::Path::new("/proc/self/exe")).ok())
            .clone();
        (running, hash)
    };
    #[cfg(not(target_os = "linux"))]
    let (running_path, running_sha256) = (
        exe_path.as_ref().map(|path| path.display().to_string()),
        path_sha256.clone(),
    );
    Json(serde_json::json!({
        "version": env!("CARGO_PKG_VERSION"),
        "pid": std::process::id(),
        "exe_path": exe_path.as_ref().map(|path| path.display().to_string()),
        "running_path": running_path,
        "path_sha256": path_sha256,
        "running_sha256": running_sha256,
        "running_matches_path": match (&path_sha256, &running_sha256) {
            (Some(path), Some(running)) => Some(path == running),
            _ => None,
        },
        "target": {
            "os": std::env::consts::OS,
            "arch": std::env::consts::ARCH,
        }
    }))
    .into_response()
}

/// Result of an attempt to rebuild a live session's model from the current config.
pub(crate) enum RebuildOutcome {
    Rebuilt,
    Busy, // mid-turn — try again once idle
    Gone, // session no longer live; nothing to do
}

/// Periodic self-update loop for the daemon. On a new release: replace the
/// binary, wait for sessions to be idle, then hand off to the service manager.
pub(crate) async fn self_update_loop(daemon: Shared, supervised: bool) {
    use std::time::Duration;
    const CHECK_EVERY: Duration = Duration::from_secs(30 * 60);
    let client = reqwest::Client::new();
    // The version already staged on disk THIS run. Without a supervisor the
    // running process keeps its old CARGO_PKG_VERSION, so `is_newer` would stay
    // true and we'd re-download the same release every cycle — this guards it.
    let mut staged: Option<String> = None;
    loop {
        tokio::time::sleep(CHECK_EVERY).await;
        if crate::update::disabled() {
            continue;
        }
        let Some(latest) = crate::update::latest_version(&client).await else {
            continue;
        };
        if !crate::update::is_newer(&latest) || staged.as_deref() == Some(latest.as_str()) {
            continue;
        }
        if crate::update::download_and_replace(&client, &latest)
            .await
            .is_err()
        {
            continue;
        }
        // Close admission before the final scan. If protected work does not
        // finish or any state is unreadable/unknown, this update attempt fails
        // closed and a later cycle retries; the process is not restarted on a
        // timeout anymore.
        if !drain_for_restart(&daemon, "self-update").await {
            continue;
        }
        #[allow(unused_assignments)]
        {
            staged = Some(latest);
        }
        if supervised {
            trigger_restart();
        } else {
            self_restart_process();
        }
        return;
    }
}

/// Resolve the real filesystem path of the running binary, bypassing
/// `/proc/self/exe` which keeps the old inode after `mv`.
fn resolve_exe_path() -> Option<std::path::PathBuf> {
    // Linux appends ` (deleted)` to the exe link after an atomic replace. The
    // deployment contract needs the current directory entry at that same path
    // (the replacement), while `running_sha256` still reads /proc/self/exe.
    fn current_directory_entry(path: std::path::PathBuf) -> std::path::PathBuf {
        let text = path.display().to_string();
        let Some(stripped) = text.strip_suffix(" (deleted)") else {
            return path;
        };
        let stripped = std::path::PathBuf::from(stripped);
        if stripped.exists() { stripped } else { path }
    }

    #[cfg(target_os = "linux")]
    {
        if let Ok(exe) = std::env::current_exe() {
            let exe = current_directory_entry(exe);
            if exe.exists() {
                return Some(exe);
            }
        }
        let link = std::fs::read_link("/proc/self/exe").ok()?;
        return Some(current_directory_entry(link));
    }
    #[cfg(not(target_os = "linux"))]
    {
        std::env::current_exe().ok()
    }
}

/// Watch the on-disk binary for external replacement (manual `cp` + `mv`).
/// When the inode or mtime of the exe path differs from what we were started
/// with, the binary has been swapped — restart to pick it up.
pub(crate) async fn binary_watch_loop(daemon: Shared, supervised: bool) {
    use std::time::Duration;
    const CHECK_EVERY: Duration = Duration::from_secs(30);
    let exe = match resolve_exe_path() {
        Some(p) => p,
        None => return,
    };
    let initial_meta = match std::fs::metadata(&exe) {
        Ok(m) => Some((inode_from_meta(&m), mtime_from_meta(&m))),
        Err(_) => None,
    };
    let (initial_inode, initial_mtime) = match initial_meta {
        Some(v) => v,
        None => return,
    };
    loop {
        tokio::time::sleep(CHECK_EVERY).await;
        let meta = match std::fs::metadata(&exe) {
            Ok(m) => m,
            Err(_) => continue,
        };
        let cur_inode = inode_from_meta(&meta);
        let cur_mtime = mtime_from_meta(&meta);
        if cur_inode != initial_inode || cur_mtime != initial_mtime {
            if !drain_for_restart(&daemon, "binary-watch").await {
                continue;
            }
            if supervised {
                trigger_restart();
            } else {
                self_restart_process();
            }
            return;
        }
    }
}

#[cfg(unix)]
fn inode_from_meta(m: &std::fs::Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    m.ino()
}
#[cfg(not(unix))]
fn inode_from_meta(_m: &std::fs::Metadata) -> u64 {
    0
}

#[cfg(unix)]
fn mtime_from_meta(m: &std::fs::Metadata) -> i64 {
    use std::os::unix::fs::MetadataExt;
    m.mtime()
}
#[cfg(not(unix))]
fn mtime_from_meta(_m: &std::fs::Metadata) -> i64 {
    0
}

/// Replace the current process with a fresh execution of itself. On Unix this
/// uses `exec()` so the PID, env vars (including `__SNIPPET_SERVE_WORKER`), and
/// file descriptors are preserved — the new binary picks up exactly where we
/// left off.
fn self_restart_process() {
    use std::os::unix::process::CommandExt;
    let exe = match resolve_exe_path() {
        Some(p) => p,
        None => return,
    };
    let args: Vec<String> = std::env::args().skip(1).collect();
    // exec() replaces us in-place; it only returns on failure.
    let err = std::process::Command::new(&exe).args(&args).exec();
    eprintln!("failed to exec restart: {err}");
}

/// Ask the OS service manager to restart this daemon (systemd --user on Linux,
/// launchd on macOS) so it comes back on the freshly-installed binary.
fn trigger_restart() {
    #[cfg(target_os = "linux")]
    {
        let _ = std::process::Command::new("systemctl")
            .args(["--user", "restart", "snippet-serve.service"])
            .spawn();
    }
    #[cfg(target_os = "macos")]
    {
        if let Some(uid) = current_uid() {
            let _ = std::process::Command::new("launchctl")
                .args(["kickstart", "-k", &format!("gui/{uid}/{SERVICE_LABEL}")])
                .spawn();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::harness::{HarnessState, HarnessStatus, StatusWhy};
    use crate::serve::tests::{dummy_live_session, test_daemon};

    fn unique(prefix: &str) -> String {
        format!("{}-{}", prefix, uuid::Uuid::new_v4().simple())
    }

    fn state(status: HarnessStatus, why: Option<StatusWhy>) -> HarnessState {
        HarnessState {
            status,
            why,
            workspace: "/tmp".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            ..HarnessState::default()
        }
    }

    fn save_row(daemon: &Daemon, id: &str, state: &HarnessState) {
        let scalar = crate::harness::scalar_json(state).unwrap();
        daemon
            .store
            .save_session_scalar(
                id,
                "drain-test-workspace",
                &state.workspace,
                state.title.as_deref(),
                &crate::session::status_str(state.status),
                &scalar,
                &state.created_at,
                &state.updated_at,
            )
            .unwrap();
    }

    fn publish_metadata(id: &str, state: &HarnessState) -> std::path::PathBuf {
        let path = crate::session::state_path_for_id(id).unwrap();
        crate::session::write_session_state(&path, state).unwrap();
        path
    }

    fn lane(status: crate::lanes::LaneStatus) -> crate::lanes::LaneRecord {
        crate::lanes::LaneRecord {
            id: "lane-hidden".into(),
            title: "hidden lane".into(),
            status,
            handoff: None,
            summary: None,
            report: None,
            structured: None,
            error: None,
            started_at: "2026-01-01T00:00:00Z".into(),
            finished_at: None,
            activity: None,
            activity_kind: None,
            activity_at: None,
            activity_log: Vec::new(),
            read_only: false,
            agent: None,
            profile: None,
            transcript: None,
            paths: Vec::new(),
        }
    }

    #[tokio::test]
    async fn scan_sees_hidden_running_rows_and_embedded_lanes() {
        let daemon = Arc::new(test_daemon());
        let hidden = unique("drain-hidden-running");
        save_row(&daemon, &hidden, &state(HarnessStatus::Running, None));

        let lane_host = unique("drain-lane-host");
        let mut host = state(HarnessStatus::Idle, Some(StatusWhy::TurnEnd));
        host.lanes.push(lane(crate::lanes::LaneStatus::Running));
        save_row(&daemon, &lane_host, &host);

        let scan = scan_restart_state(&daemon).await.unwrap();
        assert!(scan.busy.iter().any(|busy| busy.id == hidden));
        assert!(
            scan.busy
                .iter()
                .any(|busy| busy.id == format!("{lane_host}/lanes/lane-hidden"))
        );
        assert!(scan.errors.is_empty());
        assert!(!scan.idle());
    }

    #[tokio::test]
    async fn scan_protects_approval_and_vault_waits_and_plain_questions() {
        let daemon = Arc::new(test_daemon());
        let approval = unique("drain-approval");
        let vault = unique("drain-vault");
        let question = unique("drain-question");
        save_row(
            &daemon,
            &approval,
            &state(HarnessStatus::WaitingForInput, Some(StatusWhy::Approval)),
        );
        save_row(
            &daemon,
            &vault,
            &state(HarnessStatus::WaitingForInput, Some(StatusWhy::Vault)),
        );
        let mut question_state = state(HarnessStatus::WaitingForInput, Some(StatusWhy::Question));
        question_state.pending_question = Some(
            serde_json::json!({"questions":[{"text":"Continue?","answer_kind":{"kind":"yes_no"}}]}),
        );
        save_row(&daemon, &question, &question_state);

        let scan = scan_restart_state(&daemon).await.unwrap();
        assert!(scan.busy.iter().any(|busy| busy.id == approval));
        assert!(scan.busy.iter().any(|busy| busy.id == vault));
        assert!(scan.busy.iter().any(|busy| busy.id == question));
        assert!(scan.errors.is_empty());
    }

    #[tokio::test]
    async fn corrupt_or_unknown_state_fails_the_scan_closed() {
        let daemon = Arc::new(test_daemon());
        let corrupt = unique("drain-corrupt");
        let unknown = unique("drain-unknown");
        let mismatched = unique("drain-mismatched");
        save_row(&daemon, &corrupt, &state(HarnessStatus::Idle, None));
        save_row(&daemon, &unknown, &state(HarnessStatus::Idle, None));
        save_row(&daemon, &mismatched, &state(HarnessStatus::Idle, None));
        daemon
            .store
            .with_connection(|conn| {
                conn.execute(
                    "UPDATE sessions SET state_json='not json' WHERE id=?1",
                    [&corrupt],
                )?;
                conn.execute(
                    "UPDATE sessions SET status='mystery' WHERE id=?1",
                    [&unknown],
                )?;
                conn.execute(
                    "UPDATE sessions SET state_json=json_set(state_json,'$.status','running') WHERE id=?1",
                    [&mismatched],
                )?;
                Ok(())
            })
            .unwrap();

        let scan = scan_restart_state(&daemon).await.unwrap();
        assert!(
            scan.errors
                .iter()
                .any(|error| error.id.as_deref() == Some(corrupt.as_str()))
        );
        assert!(
            scan.errors
                .iter()
                .any(|error| error.id.as_deref() == Some(unknown.as_str()))
        );
        assert!(
            scan.errors
                .iter()
                .any(|error| error.id.as_deref() == Some(mismatched.as_str()))
        );
        assert!(!scan.idle());
    }

    #[tokio::test]
    async fn unreadable_session_store_fails_closed() {
        let daemon = Arc::new(test_daemon());
        daemon
            .store
            .with_connection(|conn| {
                conn.execute_batch("ALTER TABLE sessions RENAME TO unavailable_sessions")
            })
            .unwrap();
        assert!(scan_restart_state(&daemon).await.is_err());
        let outcome = wait_for_drain_ready_with(
            &daemon,
            std::time::Duration::from_millis(5),
            std::time::Duration::from_millis(1),
        )
        .await;
        assert!(matches!(outcome, DrainWait::NotReady(_)));
    }

    #[tokio::test]
    async fn drain_timeout_fails_closed_and_releases_admission() {
        let daemon = Arc::new(test_daemon());
        let running = unique("drain-timeout-running");
        save_row(&daemon, &running, &state(HarnessStatus::Running, None));

        assert!(
            !drain_for_restart_with(
                &daemon,
                "test",
                std::time::Duration::from_millis(20),
                std::time::Duration::from_millis(2),
            )
            .await
        );
        assert!(!daemon.daemon_draining());
    }

    #[tokio::test]
    async fn unacknowledged_admitted_start_is_hidden_work() {
        let daemon = Arc::new(test_daemon());
        let id = unique("drain-admitted");
        let session_state = state(HarnessStatus::Idle, Some(StatusWhy::TurnEnd));
        save_row(&daemon, &id, &session_state);
        let state_path = crate::session::state_path_for_id(&id).unwrap();
        let (live, rx) = dummy_live_session(state_path);
        live.parking.park(&rx, true);
        live.parking
            .send(&live.input_tx, LoopInput::UserMessage("accepted".into()))
            .unwrap();
        daemon.sessions.lock().await.insert(id.clone(), live);
        let mut newer = session_state;
        newer.updated_at = "2099-01-01T00:00:00Z".into();
        save_row(&daemon, &id, &newer);

        let scan = scan_restart_state(&daemon).await.unwrap();
        assert!(
            scan.busy
                .iter()
                .any(|busy| { busy.id == id && busy.reason.contains("not yet acknowledged") })
        );
    }

    #[tokio::test]
    async fn no_drain_preserves_normal_live_delivery() {
        let daemon = test_daemon();
        let id = unique("drain-open-delivery");
        let state_path = crate::session::state_path_for_id(&id).unwrap();
        let (live, mut rx) = dummy_live_session(state_path);
        daemon.sessions.lock().await.insert(id.clone(), live);

        let outcome = daemon
            .deliver_guarded(&id, LoopInput::UserMessage("ordinary work".into()), None)
            .await
            .unwrap();
        assert_eq!(outcome, DeliveryOutcome::Delivered);
        assert!(matches!(
            rx.try_recv().unwrap().inner(),
            LoopInput::UserMessage(text) if text == "ordinary work"
        ));
    }

    #[tokio::test]
    async fn start_arriving_after_admission_close_is_held_then_resumes_once() {
        let daemon = Arc::new(test_daemon());
        let id = unique("drain-race");
        let workspace = tempfile::tempdir().unwrap();
        let mut session_state = state(HarnessStatus::Idle, Some(StatusWhy::TurnEnd));
        session_state.workspace = workspace.path().display().to_string();
        save_row(&daemon, &id, &session_state);
        let state_path = publish_metadata(&id, &session_state);
        let (live, mut rx) = dummy_live_session(state_path);
        daemon.sessions.lock().await.insert(id.clone(), live);

        let lease = daemon
            .begin_daemon_drain(None, "test", "deploy", 60)
            .await
            .unwrap();
        // This is the old final-check/swap interleaving: admission is already
        // closed, so the input must not reach the live loop even though the
        // restart scan has not run again.
        let outcome = daemon
            .deliver_guarded(&id, LoopInput::UserMessage("late start".into()), None)
            .await
            .unwrap();
        assert_eq!(outcome, DeliveryOutcome::Held);
        assert!(rx.try_recv().is_err());
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 1);

        assert!(daemon.release_daemon_drain(&lease.id).await);
        let (a, b) = tokio::join!(
            flush_drain_starts(&daemon, 8),
            flush_drain_starts(&daemon, 8)
        );
        assert_eq!(a + b, 1);
        let first = rx.try_recv().unwrap();
        let LoopInput::DrainQueue {
            id: drain_id, item, ..
        } = &first
        else {
            panic!("no durable receipt")
        };
        assert_eq!(item.text, "late start");
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 1);
        assert_eq!(flush_drain_starts(&daemon, 8).await, 0);
        assert!(
            daemon
                .store
                .admit_drain_start_to_session_queue(drain_id, &id, item, "now")
                .unwrap()
        );
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 0);
        assert_eq!(flush_drain_starts(&daemon, 8).await, 0);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn protected_approval_vault_and_question_inputs_pass_during_drain() {
        let daemon = Arc::new(test_daemon());
        daemon
            .begin_daemon_drain(None, "test", "deploy", 60)
            .await
            .unwrap();

        let cases = [
            ("approval", StatusWhy::Approval, false),
            ("vault", StatusWhy::Vault, false),
            ("question", StatusWhy::Question, true),
        ];
        for (label, why, needs_question) in cases {
            let id = unique(&format!("drain-pass-{label}"));
            let workspace = tempfile::tempdir().unwrap();
            let mut session_state = state(HarnessStatus::WaitingForInput, Some(why));
            session_state.workspace = workspace.path().display().to_string();
            if needs_question {
                session_state.pending_question = Some(
                    serde_json::json!({"questions":[{"text":"Continue?","answer_kind":{"kind":"yes_no"}}]}),
                );
            }
            save_row(&daemon, &id, &session_state);
            let state_path = publish_metadata(&id, &session_state);
            let (live, mut rx) = dummy_live_session(state_path);
            daemon.sessions.lock().await.insert(id.clone(), live);
            let input = if needs_question {
                LoopInput::Answer("answer".into())
            } else if label == "approval" {
                LoopInput::Approve
            } else {
                LoopInput::Answer("vault secret".into())
            };
            let outcome = daemon.deliver_guarded(&id, input, None).await.unwrap();
            assert_eq!(outcome, DeliveryOutcome::Delivered, "{label}");
            assert!(rx.try_recv().is_ok(), "{label}");
            if needs_question {
                let outcome = daemon
                    .deliver_guarded(&id, LoopInput::UserMessage("plain reply".into()), None)
                    .await
                    .unwrap();
                assert_eq!(outcome, DeliveryOutcome::Delivered);
                assert!(rx.try_recv().is_ok());
            }
        }

        let scan = scan_restart_state(&daemon).await.unwrap();
        assert!(
            scan.busy
                .iter()
                .any(|busy| busy.reason.contains("approval"))
        );
        assert!(scan.busy.iter().any(|busy| busy.reason.contains("vault")));
        assert!(scan.busy.iter().any(|busy| busy.id.contains("question")));
    }

    #[tokio::test]
    async fn mismatched_approval_fails_closed_instead_of_becoming_a_future_replay() {
        let daemon = Arc::new(test_daemon());
        let id = unique("drain-stale-approval");
        let workspace = tempfile::tempdir().unwrap();
        let mut session_state = state(HarnessStatus::WaitingForInput, Some(StatusWhy::Question));
        session_state.workspace = workspace.path().display().to_string();
        session_state.pending_question = Some(
            serde_json::json!({"questions":[{"text":"Continue?","answer_kind":{"kind":"yes_no"}}]}),
        );
        let state_path = publish_metadata(&id, &session_state);
        let (live, mut rx) = dummy_live_session(state_path);
        daemon.sessions.lock().await.insert(id.clone(), live);
        daemon
            .begin_daemon_drain(None, "test", "deploy", 60)
            .await
            .unwrap();

        assert!(
            daemon
                .deliver_guarded(&id, LoopInput::Approve, None)
                .await
                .is_err()
        );
        assert!(rx.try_recv().is_err());
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 0);
    }

    #[tokio::test]
    async fn non_live_text_start_enters_durable_queue_exactly_once() {
        let daemon = Arc::new(test_daemon());
        let id = unique("drain-exactly-once");
        save_row(
            &daemon,
            &id,
            &state(HarnessStatus::Idle, Some(StatusWhy::TurnEnd)),
        );
        let held = crate::drain::HeldInput {
            input: LoopInput::UserMessage("resume me once".into()),
            source: None,
            guard: None,
        };
        let now = chrono::Utc::now().to_rfc3339();
        let drain_id = daemon.store.enqueue_drain_start(&id, &held, &now).unwrap();

        assert_eq!(flush_drain_starts(&daemon, 4).await, 1);
        assert_eq!(flush_drain_starts(&daemon, 4).await, 0);
        let scalar = daemon.store.load_session_scalar(&id).unwrap().unwrap();
        let scalar: serde_json::Value = serde_json::from_str(&scalar).unwrap();
        let queued = scalar["queued_inputs"].as_array().unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!(
            queued[0]["id"].as_str().unwrap(),
            format!("{}{drain_id}", crate::drain::DRAIN_QUEUE_PREFIX)
        );
        assert_eq!(queued[0]["text"].as_str().unwrap(), "resume me once");
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 0);
    }

    #[tokio::test]
    async fn atomic_replay_rechecks_drain_under_the_admission_mutex() {
        let daemon = Arc::new(test_daemon());
        let id = unique("drain-atomic-renewed-lease");
        save_row(
            &daemon,
            &id,
            &state(HarnessStatus::Idle, Some(StatusWhy::TurnEnd)),
        );
        let lease = daemon
            .begin_daemon_drain(None, "test", "deploy", 60)
            .await
            .unwrap();
        let item = crate::harness::QueuedInput {
            id: format!("{}renewed", crate::drain::DRAIN_QUEUE_PREFIX),
            text: "wait for the newer drain".into(),
        };
        let now = chrono::Utc::now().to_rfc3339();

        let drain_id = daemon
            .store
            .enqueue_drain_start(
                &id,
                &held_input_payload(&LoopInput::Queue(item.clone()), None).unwrap(),
                &now,
            )
            .unwrap();
        assert!(
            !admit_queue_if_not_live(&daemon, &drain_id, &id, &item, &now)
                .await
                .unwrap()
        );
        assert!(daemon.release_daemon_drain(&lease.id).await);
        assert!(
            admit_queue_if_not_live(&daemon, &drain_id, &id, &item, &now)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn corrupt_target_state_marks_atomic_resume_failed_closed() {
        let daemon = Arc::new(test_daemon());
        let id = unique("drain-corrupt-resume");
        save_row(&daemon, &id, &state(HarnessStatus::Idle, None));
        daemon
            .store
            .with_connection(|conn| {
                conn.execute("UPDATE sessions SET state_json='{}bad' WHERE id=?1", [&id])
                    .map(|_| ())
            })
            .unwrap();
        let held = crate::drain::HeldInput {
            input: LoopInput::UserMessage("do not replay corruptly".into()),
            source: None,
            guard: None,
        };
        let now = chrono::Utc::now().to_rfc3339();
        daemon.store.enqueue_drain_start(&id, &held, &now).unwrap();

        assert_eq!(flush_drain_starts(&daemon, 4).await, 0);
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 0);
        assert_eq!(daemon.store.count_failed_drain_starts().unwrap(), 1);
    }

    #[tokio::test]
    async fn drain_status_requires_lease_and_clean_scan() {
        let daemon = Arc::new(test_daemon());
        let open = drain_status_json(&daemon).await;
        assert_eq!(open["admission"].as_str().unwrap(), "open");
        assert_eq!(open["safe_to_restart"].as_bool().unwrap(), false);

        let lease = daemon
            .begin_daemon_drain(None, "test", "deploy", 60)
            .await
            .unwrap();
        let draining = drain_status_json(&daemon).await;
        assert_eq!(draining["admission"].as_str().unwrap(), "held");
        assert_eq!(draining["safe_to_restart"].as_bool().unwrap(), true);
        assert_eq!(draining["lease"]["id"].as_str().unwrap(), lease.id);

        assert!(daemon.release_daemon_drain(&lease.id).await);
        let released = drain_status_json(&daemon).await;
        assert_eq!(released["admission"].as_str().unwrap(), "open");
        assert_eq!(released["safe_to_restart"].as_bool().unwrap(), false);
    }

    #[tokio::test]
    async fn drain_replay_under_a_new_lease_stays_one_pending_row() {
        let daemon = test_daemon();
        daemon
            .begin_daemon_drain(None, "test", "deploy", 60)
            .await
            .unwrap();
        let input = LoopInput::Queue(crate::harness::QueuedInput {
            id: format!("{}original", crate::drain::DRAIN_QUEUE_PREFIX),
            text: "already durable".into(),
        });
        let outcome = daemon
            .deliver_drain_replay("missing-target", input, None)
            .await
            .unwrap();
        assert_eq!(outcome, DeliveryOutcome::Held);
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 0);
    }

    #[tokio::test]
    async fn non_live_controls_do_not_resurrect_or_become_destructive_replays() {
        let daemon = test_daemon();
        let id = unique("drain-control-target");
        save_row(
            &daemon,
            &id,
            &state(HarnessStatus::Idle, Some(StatusWhy::TurnEnd)),
        );
        daemon
            .begin_daemon_drain(None, "test", "deploy", 60)
            .await
            .unwrap();

        let outcome = daemon
            .deliver_guarded(&id, LoopInput::Interrupt, None)
            .await
            .unwrap();
        assert_eq!(outcome, DeliveryOutcome::Stale);
        assert!(
            daemon
                .deliver_guarded(&id, LoopInput::DropQueued, None)
                .await
                .is_err()
        );
        assert!(!daemon.sessions.lock().await.contains_key(&id));
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 0);
    }

    #[tokio::test]
    async fn build_info_is_machine_readable_and_identifies_running_binary() {
        let response = build_info().await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["version"].as_str().unwrap(), env!("CARGO_PKG_VERSION"));
        assert!(json["pid"].as_u64().unwrap() > 0);
        assert_eq!(json["target"]["os"].as_str().unwrap(), std::env::consts::OS);
        assert_eq!(json["running_sha256"].as_str().unwrap().len(), 64);
        #[cfg(target_os = "linux")]
        assert_eq!(json["running_matches_path"].as_bool(), Some(true));
    }
    #[tokio::test]
    async fn authenticated_restart_routes() {
        use tower::ServiceExt;
        let mut daemon = test_daemon();
        daemon.token = "route-test".into();
        let app = daemon_router(&Arc::new(daemon));
        let request = |method: &str, path: &str, body: String| {
            app.clone().oneshot(
                axum::http::Request::builder()
                    .method(method)
                    .uri(path)
                    .header("Content-Type", "application/json")
                    .body(axum::body::Body::from(body))
                    .unwrap(),
            )
        };
        for (method, path) in [
            ("GET", "/build"),
            ("GET", "/drain"),
            ("POST", "/drain"),
            ("POST", "/drain/release"),
        ] {
            assert_eq!(
                request(method, path, "{}".into()).await.unwrap().status(),
                StatusCode::UNAUTHORIZED
            );
        }
        async fn json(response: Response) -> serde_json::Value {
            assert_eq!(response.status(), StatusCode::OK);
            serde_json::from_slice(
                &axum::body::to_bytes(response.into_body(), 65536)
                    .await
                    .unwrap(),
            )
            .unwrap()
        }
        let lease = json(
            request("POST", "/drain?token=route-test", "{}".into())
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(lease["acquired"], true);
        let status = json(
            request("GET", "/drain?token=route-test", String::new())
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(status["lease"]["sealed"], true);
        assert_eq!(status["safe_to_restart"], true);
        let body = serde_json::json!({"lease_id":lease["lease"]["id"]}).to_string();
        let released = json(
            request("POST", "/drain/release?token=route-test", body)
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(released["status"]["admission"], "open");
        let build = json(
            request("GET", "/build?token=route-test", String::new())
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(build["pid"], std::process::id());
    }

    #[tokio::test]
    async fn releasing_and_replacing_internal_lease_cannot_authorise_restart() {
        use std::time::Duration;
        let daemon = Arc::new(test_daemon());
        save_row(&daemon, "busy", &state(HarnessStatus::Running, None));
        let d = daemon.clone();
        let waiter = tokio::spawn(async move {
            drain_for_restart_with(
                &d,
                "binary-watch",
                Duration::from_secs(3),
                Duration::from_millis(5),
            )
            .await
        });
        tokio::task::yield_now().await;
        let lease = daemon.drain.active().unwrap();
        assert!(daemon.release_daemon_drain(&lease.id).await);
        let replacement = daemon
            .begin_daemon_drain(Some(lease.id), "external", "deploy", 60)
            .await
            .unwrap();
        save_row(&daemon, "busy", &state(HarnessStatus::Idle, None));
        assert!(!waiter.await.unwrap());
        assert!(daemon.release_daemon_drain(&replacement.id).await);
        assert!(
            drain_for_restart_with(
                &daemon,
                "self-update",
                Duration::from_secs(3),
                Duration::from_millis(1)
            )
            .await
        );
        let committed = daemon.drain.active().unwrap();
        assert!(!daemon.release_daemon_drain(&committed.id).await);
        assert!(committed.seal.committed.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn passive_receiver_must_park_and_cannot_wake_through_seal() {
        let daemon = Arc::new(test_daemon());
        let id = unique("passive");
        let (live, rx) = dummy_live_session(PathBuf::new());
        let parking = live.parking.clone();
        daemon.sessions.lock().await.insert(id.clone(), live);
        let lease = daemon
            .begin_daemon_drain(None, "test", "deploy", 60)
            .await
            .unwrap();
        assert!(!scan_restart_state(&daemon).await.unwrap().errors.is_empty());
        save_row(&daemon, &id, &state(HarnessStatus::Idle, None));
        assert_eq!(drain_status_json(&daemon).await["safe_to_restart"], false);
        parking.park(&rx, true);
        assert_eq!(drain_status_json(&daemon).await["safe_to_restart"], true);
        let wake = tokio::spawn(async move { parking.wake().await });
        tokio::task::yield_now().await;
        assert!(!wake.is_finished());
        assert!(
            daemon
                .deliver_guarded(&id, LoopInput::Answer("late".into()), None)
                .await
                .is_err()
        );
        assert_eq!(
            daemon
                .deliver_guarded(&id, LoopInput::UserMessage("new".into()), None)
                .await
                .unwrap(),
            DeliveryOutcome::Held
        );
        assert!(rx.is_empty());
        assert!(daemon.release_daemon_drain(&lease.id).await);
        tokio::time::timeout(std::time::Duration::from_secs(2), wake)
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn invalid_question_and_empty_idle_scalar_are_not_recoverable() {
        let mut q = state(HarnessStatus::WaitingForInput, Some(StatusWhy::Question));
        q.pending_question = Some(serde_json::json!(false));
        for (status, scalar) in [
            ("idle", "{}".into()),
            (
                "waiting_for_input",
                crate::harness::scalar_json(&q).unwrap(),
            ),
        ] {
            let mut scan = RestartScan::default();
            inspect_restart_row("bad".into(), status.into(), Some(scalar), &mut scan);
            assert!(!scan.errors.is_empty());
        }
    }

    #[tokio::test]
    async fn replay_survives_receiver_loss_and_consumed_id_cannot_reappear() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("crash.db");
        let mut d = test_daemon();
        d.store = crate::store::Store::open(&path).unwrap();
        let d = Arc::new(d);
        let id = unique("crash");
        let idle = state(HarnessStatus::Idle, None);
        save_row(&d, &id, &idle);
        let (live, mut rx) = dummy_live_session(PathBuf::new());
        d.sessions.lock().await.insert(id.clone(), live);
        let payload = held_input_payload(&LoopInput::UserMessage("once".into()), None).unwrap();
        let row = d.store.enqueue_drain_start(&id, &payload, "now").unwrap();
        assert_eq!(flush_drain_starts(&d, 8).await, 1);
        let LoopInput::DrainQueue { item, .. } = rx.try_recv().unwrap() else {
            panic!()
        };
        drop(rx);
        drop(d);
        let mut fresh = test_daemon();
        fresh.store = crate::store::Store::open(&path).unwrap();
        assert_eq!(fresh.store.count_pending_drain_starts().unwrap(), 1);
        assert!(
            fresh
                .store
                .admit_drain_start_to_session_queue(&row, &id, &item, "now")
                .unwrap()
        );
        save_row(&fresh, &id, &idle);
        drop(fresh);
        let db = crate::store::Store::open(&path).unwrap();
        assert!(
            !db.admit_drain_start_to_session_queue(&row, &id, &item, "now")
                .unwrap()
        );
        assert_eq!(db.count_pending_drain_starts().unwrap(), 0);
        assert!(
            !db.load_session_scalar(&id)
                .unwrap()
                .unwrap()
                .contains(&item.id)
        );
    }
}
