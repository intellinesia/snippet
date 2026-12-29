use super::*;
use crate::harness::parking::Seal;

// --- daemon drain/admission lease -------------------------------------------

const DEFAULT_DRAIN_TIMEOUT_SECS: u64 = 600;
const MAX_DRAIN_TIMEOUT_SECS: u64 = 3600;
const DRAIN_POLL: std::time::Duration = std::time::Duration::from_secs(5);
/// How long a seal may hold admission closed while its owner starts the restart.
const SEAL_WINDOW: std::time::Duration = std::time::Duration::from_secs(60);
/// A restart must begin with at least this much of the seal left.
const RESTART_MARGIN: chrono::Duration = chrono::Duration::seconds(30);
/// systemd's default stop timeout: past it, an accepted restart is not happening.
const EXIT_BOUND: std::time::Duration = std::time::Duration::from_secs(90);
/// Backstop for a committed seal whose owner never got to reopen it.
const COMMITTED_WINDOW: std::time::Duration = std::time::Duration::from_secs(120);

/// One claim on the next restart. It WAITS with admission open for as long as
/// work or a human answer is outstanding, and SEALS (closes admission) only in
/// the critical section that found nothing in flight.
#[derive(Debug, Clone)]
pub(crate) struct DrainLease {
    seal: Option<Arc<Seal>>,
    pub(crate) id: String,
    pub(crate) owner: String,
    pub(crate) reason: String,
    pub(crate) started_at: chrono::DateTime<chrono::Utc>,
    pub(crate) deadline_at: chrono::DateTime<chrono::Utc>,
}

impl DrainLease {
    fn expired(&self) -> bool {
        match &self.seal {
            Some(seal) => !seal.active(),
            None => chrono::Utc::now() >= self.deadline_at,
        }
    }

    fn restart_may_begin(&self) -> bool {
        self.seal.as_ref().is_some_and(|seal| {
            seal.active() && chrono::Utc::now() < seal.deadline() - RESTART_MARGIN
        })
    }

    fn view(&self) -> serde_json::Value {
        let stamp = |at: chrono::DateTime<chrono::Utc>| {
            at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        };
        let deadline = self
            .seal
            .as_ref()
            .map_or(self.deadline_at, |s| s.deadline());
        serde_json::json!({
            "id": self.id,
            "owner": self.owner,
            "sealed": self.seal.is_some(),
            "committed": self.seal.as_ref().is_some_and(|seal| seal.committed()),
            "reason": self.reason,
            "started_at": stamp(self.started_at),
            "deadline_at": stamp(deadline),
            "remaining_secs": (deadline - chrono::Utc::now()).num_seconds().max(0),
            "restart_commit_before": self.seal.as_ref().map(|s| stamp(s.deadline() - RESTART_MARGIN)),
        })
    }
}

/// The daemon-wide restart lease. It is deliberately process-local: its job is
/// to close the pre-restart admission race in the process that is about to be
/// replaced. Work accepted while it is sealed is durable in `drain_starts`.
#[derive(Default)]
pub(crate) struct DrainControl {
    lease: std::sync::Mutex<Option<DrainLease>>,
    flushing: tokio::sync::Mutex<HashMap<String, std::sync::Weak<()>>>,
    pub(super) restores: Arc<std::sync::atomic::AtomicUsize>,
}

impl DrainControl {
    /// The lease slot with an expired lease already cleared.
    fn slot(&self) -> std::sync::MutexGuard<'_, Option<DrainLease>> {
        let mut slot = self.lease.lock().unwrap_or_else(|e| e.into_inner());
        if slot.as_ref().is_some_and(DrainLease::expired) {
            *slot = None;
        }
        slot
    }

    /// Take the lease, or return the caller's own; `Err` is another owner's.
    fn begin(
        &self,
        lease_id: Option<String>,
        owner: &str,
        reason: &str,
        timeout_secs: u64,
    ) -> Result<DrainLease, DrainLease> {
        let mut slot = self.slot();
        if let Some(current) = slot.as_ref() {
            return if lease_id.as_deref() == Some(current.id.as_str()) {
                Ok(current.clone())
            } else {
                Err(current.clone())
            };
        }
        let now = chrono::Utc::now();
        let lease = DrainLease {
            seal: None,
            id: lease_id.unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string()),
            owner: owner.trim().to_string(),
            reason: reason.trim().to_string(),
            started_at: now,
            deadline_at: now
                + chrono::Duration::seconds(timeout_secs.clamp(1, MAX_DRAIN_TIMEOUT_SECS) as i64),
        };
        *slot = Some(lease.clone());
        Ok(lease)
    }

    pub(crate) fn active(&self) -> Option<DrainLease> {
        self.slot().clone()
    }

    pub(crate) fn admission_closed(&self) -> bool {
        self.slot()
            .as_ref()
            .is_some_and(|lease| lease.seal.is_some())
    }

    /// An outside release, by lease id. A committed restart is not theirs to undo.
    pub(crate) fn release(&self, lease_id: &str) -> bool {
        let mut slot = self.slot();
        let Some(lease) = slot.as_ref().filter(|lease| lease.id == lease_id) else {
            return false;
        };
        if let Some(seal) = &lease.seal {
            if seal.committed() {
                return false;
            }
            seal.release();
        }
        *slot = None;
        true
    }

    /// Undo exactly this seal. A newer lease in the slot is left alone.
    fn reopen(&self, seal: &Arc<Seal>) {
        let mut slot = self.slot();
        seal.release();
        if slot
            .as_ref()
            .and_then(|lease| lease.seal.as_ref())
            .is_some_and(|current| Arc::ptr_eq(current, seal))
        {
            *slot = None;
        }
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

    fn blockers(&self) -> String {
        let busy = self.busy.iter().map(|b| format!("{}: {}", b.id, b.reason));
        let errors = self
            .errors
            .iter()
            .map(|e| format!("{}: {}", e.id.as_deref().unwrap_or("daemon"), e.error));
        let all: Vec<String> = busy.chain(errors).collect();
        let more = all.len().saturating_sub(3);
        let shown = all[..all.len() - more].join("; ");
        if more == 0 {
            shown
        } else {
            format!("{shown}; and {more} more")
        }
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

#[cfg(test)]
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

/// Close admission for `lease` if nothing is in flight. The caller holds
/// `sessions` across the scan, every receiver barrier and the lease update, so
/// no input can be admitted between "idle" and "closed".
fn seal_if_idle(
    daemon: &Daemon,
    sessions: &HashMap<String, LiveSession>,
    lease: &DrainLease,
) -> Result<Arc<Seal>, String> {
    if let Some(seal) = &lease.seal {
        return Ok(seal.clone());
    }
    let scan =
        scan_locked(daemon, sessions).map_err(|e| format!("session store unreadable: {e}"))?;
    if !scan.idle() {
        return Err(scan.blockers());
    }
    daemon
        .store
        .count_pending_drain_starts()
        .map_err(|e| format!("held starts unreadable: {e}"))?;
    let seal = Arc::new(Seal::new(SEAL_WINDOW));
    for (id, live) in sessions.iter().filter(|(_, live)| !live.join.is_finished()) {
        if !live.parking.check(Some(&seal)) {
            // Receivers already sealed only hold this seal, so releasing it frees them.
            seal.release();
            return Err(format!("{id}: woke while sealing"));
        }
    }
    match daemon.drain.slot().as_mut() {
        Some(current) if current.id == lease.id && current.seal.is_none() => {
            current.seal = Some(seal.clone());
            Ok(seal)
        }
        _ => {
            seal.release();
            Err("the drain lease ended while sealing".into())
        }
    }
}

/// The one owner of a committed seal. If the process is still here when this
/// drops, for whatever reason, the restart failed and admission reopens.
struct RestartCommit {
    daemon: Shared,
    seal: Arc<Seal>,
}

impl Drop for RestartCommit {
    fn drop(&mut self) {
        self.daemon.drain.reopen(&self.seal);
    }
}

/// Scan, seal and commit in one critical section, so an internal restart never
/// holds admission closed while it waits.
async fn try_commit_restart(daemon: &Shared, owner: &str) -> Result<RestartCommit, String> {
    // The full scan decodes every session under the sessions lock; skip it while a turn runs.
    let in_flight = daemon
        .store
        .with_read_connection(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM sessions WHERE status IN ('running', 'waiting_for_input')",
                [],
                |row| row.get::<_, i64>(0),
            )
        })
        .map_err(|e| format!("session store unreadable: {e}"))?;
    if in_flight > 0 {
        return Err(format!(
            "{in_flight} session(s) working or waiting on the user"
        ));
    }
    let sessions = daemon.sessions.lock().await;
    let lease = daemon
        .drain
        .begin(None, owner, "restart", DEFAULT_DRAIN_TIMEOUT_SECS)
        .map_err(|held| format!("`{}` holds the drain lease", held.owner))?;
    match seal_if_idle(daemon, &sessions, &lease) {
        Ok(seal) => {
            seal.commit(COMMITTED_WINDOW);
            Ok(RestartCommit {
                daemon: daemon.clone(),
                seal,
            })
        }
        Err(blocked) => {
            daemon.drain.release(&lease.id);
            Err(blocked)
        }
    }
}

/// Wait for an idle instant with admission open, then run `restart`. A restart
/// that works never returns; the result says why this process is still here.
async fn restart_when_idle<F, Fut>(
    daemon: &Shared,
    owner: &str,
    wait: std::time::Duration,
    poll: std::time::Duration,
    restart: F,
) -> String
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = String>,
{
    let started = std::time::Instant::now();
    loop {
        match try_commit_restart(daemon, owner).await {
            Ok(commit) => {
                let why = restart().await;
                drop(commit);
                return why;
            }
            Err(blocked) if started.elapsed() >= wait => {
                return format!("still blocked by {blocked}");
            }
            Err(_) => tokio::time::sleep(poll).await,
        }
    }
}

// --- drain admission policy ---------------------------------------------------

fn held_input_payload(
    input: &LoopInput,
    guard: Option<TaskDeliveryGuard<'_>>,
) -> crate::drain::HeldInput {
    let (input, source) = input.clone().unwrap_source();
    crate::drain::HeldInput {
        input,
        source,
        guard: guard.map(|guard| crate::drain::HeldTaskGuard {
            task_id: guard.task_id.to_string(),
            attempt: guard.attempt,
            brief_event: guard.brief.map(|(event, _)| event.to_string()),
            brief_recipient: guard.brief.map(|(_, recipient)| recipient.to_string()),
        }),
    }
}

impl Daemon {
    /// Take or keep a drain lease and seal it if nothing is in flight. Calling
    /// again with the same id is how a deployer waits: admission stays open
    /// until the call that finds the daemon idle.
    pub(crate) async fn advance_drain(
        &self,
        lease_id: Option<String>,
        owner: &str,
        reason: &str,
        timeout_secs: u64,
    ) -> Result<DrainLease, String> {
        let sessions = self.sessions.lock().await;
        let lease = self
            .drain
            .begin(lease_id, owner, reason, timeout_secs)
            .map_err(|held| {
                format!(
                    "drain lease `{}` is already active for `{}`",
                    held.id, held.owner
                )
            })?;
        let _ = seal_if_idle(self, &sessions, &lease);
        Ok(self.drain.active().unwrap_or(lease))
    }

    pub(crate) async fn release_daemon_drain(&self, lease_id: &str) -> bool {
        let _admission = self.sessions.lock().await;
        self.drain.release(lease_id)
    }

    pub(crate) fn daemon_draining(&self) -> bool {
        self.drain.admission_closed()
    }

    /// The sessions lock, taken once admission is open. For state changes that
    /// are neither held nor refused: a sealed receiver would lose them.
    pub(crate) async fn unsealed_sessions(
        &self,
    ) -> tokio::sync::MutexGuard<'_, HashMap<String, LiveSession>> {
        loop {
            let sessions = self.sessions.lock().await;
            if !self.daemon_draining() {
                return sessions;
            }
            drop(sessions);
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }

    /// Drain admission decision. MUST be called while `self.sessions` is locked:
    /// sealing takes the same mutex, so this check cannot interleave with the
    /// final restart scan. A seal only exists while every receiver is parked and
    /// nobody is being waited on, so there is no turn, question or approval an
    /// input could belong to: text is held as new work, and anything else is
    /// refused before the caller records it.
    pub(super) fn admit_input_for_drain_locked(
        &self,
        id: &str,
        input: &LoopInput,
        guard: Option<TaskDeliveryGuard<'_>>,
    ) -> Result<Option<DeliveryOutcome>, String> {
        if !self.daemon_draining() {
            return Ok(None);
        }
        match input.inner() {
            LoopInput::Interrupt => return Ok(Some(DeliveryOutcome::Stale)),
            LoopInput::UserMessage(_) | LoopInput::Queue(_) => {}
            _ => return Err("snippet is restarting; try again in a moment".into()),
        }
        if self
            .store
            .get_session_row(id)
            .map_err(|e| e.to_string())?
            .is_none()
        {
            return Err(format!("cannot locate session `{id}`"));
        }
        let drain_id = self
            .store
            .enqueue_drain_start(
                id,
                &held_input_payload(input, guard),
                &chrono::Utc::now().to_rfc3339(),
            )
            .map_err(|error| format!("durable drain hold failed for `{id}`: {error}"))?;
        eprintln!("[drain] held input {drain_id} for session `{id}`");
        Ok(Some(DeliveryOutcome::Held))
    }
}

// --- drain-held start flushing ------------------------------------------------

/// A held input as the queue entry it replays as: new work that fires once when
/// the target is idle, never a steer into whatever runs after the restart.
fn restore_held_input(
    held: crate::drain::HeldInput,
    drain_id: &str,
) -> Option<crate::harness::QueuedInput> {
    match held.input {
        LoopInput::UserMessage(text) | LoopInput::Answer(text) => {
            Some(crate::harness::QueuedInput {
                id: format!("{}{drain_id}", crate::drain::DRAIN_QUEUE_PREFIX),
                text,
                source: held.source,
            })
        }
        LoopInput::Queue(mut item) => {
            item.source = item.source.or(held.source);
            Some(item)
        }
        _ => None,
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
        let Some(item) = restore_held_input(held.clone(), &row.id) else {
            let _ =
                daemon
                    .store
                    .fail_drain_start(&row.id, "control cannot be replayed safely", &now);
            continue;
        };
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

        if guard.is_none() {
            match admit_queue_if_not_live(daemon, &row.id, &row.session_id, &item, &now).await {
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

        let receipt = Arc::new(());
        inflight.insert(row.id.clone(), Arc::downgrade(&receipt));
        let delivery = LoopInput::DrainQueue {
            id: row.id.clone(),
            item,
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

/// Machine-readable drain and restart readiness; reading it changes nothing.
/// `safe_to_restart` is true only while a seal holds admission closed with
/// enough time left to restart, since a clean scan alone has a check/act race.
pub(crate) async fn drain_status_json(daemon: &Daemon) -> serde_json::Value {
    let sessions = daemon.sessions.lock().await;
    let scan = scan_locked(daemon, &sessions);
    // Read the lease after the scan: a seal that lapsed meanwhile is not held.
    let lease = daemon.drain.active();
    let sealed = lease.as_ref().is_some_and(|lease| lease.seal.is_some());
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
        && lease.as_ref().is_some_and(DrainLease::restart_may_begin);
    serde_json::json!({
        "draining": lease.is_some(),
        "admission": if sealed { "held" } else { "open" },
        "lease": lease.as_ref().map(DrainLease::view),
        "scan": scan_json,
        "held_starts": held,
        "safe_to_restart": safe,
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

/// POST /drain: take a lease, or continue one by sending its `lease_id`. Repeat
/// until `safe_to_restart`; admission stays open until then, and the restart
/// must begin before `restart_commit_before` or the seal lapses.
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
        .advance_drain(req.lease_id, &owner, &reason, timeout)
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

/// Periodic self-update: on a new release, replace the binary on disk.
/// `binary_watch_loop` sees the replacement and owns the restart.
pub(crate) async fn self_update_loop() {
    const CHECK_EVERY: std::time::Duration = std::time::Duration::from_secs(30 * 60);
    let client = reqwest::Client::new();
    // This process keeps its old version until it restarts, so `is_newer` alone
    // would download the same release every cycle.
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
            .is_ok()
        {
            staged = Some(latest);
        }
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

fn restart_backoff(failures: u32) -> std::time::Duration {
    std::time::Duration::from_secs(30 << failures.min(4)).min(std::time::Duration::from_secs(300))
}

/// Watch the on-disk binary for replacement (self-update, or a manual `cp` +
/// `mv`). When the inode or mtime of the exe path differs from what we were
/// started with, the binary has been swapped, so restart to pick it up.
pub(crate) async fn binary_watch_loop(daemon: Shared, supervised: bool) {
    const CHECK_EVERY: std::time::Duration = std::time::Duration::from_secs(30);
    let Some(exe) = resolve_exe_path() else {
        return;
    };
    let stamp = || {
        std::fs::metadata(&exe)
            .ok()
            .map(|m| (inode_from_meta(&m), mtime_from_meta(&m)))
    };
    let Some(initial) = stamp() else {
        return;
    };
    let mut tried = initial;
    let mut failures = 0;
    let mut not_before = std::time::Instant::now();
    loop {
        tokio::time::sleep(CHECK_EVERY).await;
        let Some(current) = stamp().filter(|current| *current != initial) else {
            continue;
        };
        if current != tried {
            tried = current;
            failures = 0;
        } else if std::time::Instant::now() < not_before {
            continue;
        }
        let why = restart_when_idle(
            &daemon,
            "binary-watch",
            std::time::Duration::from_secs(DEFAULT_DRAIN_TIMEOUT_SECS),
            DRAIN_POLL,
            || async {
                if supervised {
                    restart_by_service_manager().await
                } else {
                    let args: Vec<String> = std::env::args().skip(1).collect();
                    exec_binary(&exe, &args)
                }
            },
        )
        .await;
        failures += 1;
        not_before = std::time::Instant::now() + restart_backoff(failures);
        eprintln!("[restart] new binary not picked up, attempt {failures}: {why}");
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

/// Replace the current process with a fresh execution of `exe`. `exec()` keeps
/// the PID, env vars (including `__SNIPPET_SERVE_WORKER`) and file descriptors,
/// and returns only on failure.
fn exec_binary(exe: &Path, args: &[String]) -> String {
    use std::os::unix::process::CommandExt;
    let error = std::process::Command::new(exe).args(args).exec();
    // `exec` resets SIGPIPE to its fatal default first; this process lives on.
    unsafe { libc::signal(libc::SIGPIPE, libc::SIG_IGN) };
    format!("could not exec {}: {error}", exe.display())
}

/// Ask the OS service manager to restart this daemon (systemd --user on Linux,
/// launchd on macOS) so it comes back on the freshly-installed binary.
async fn restart_by_service_manager() -> String {
    #[cfg(target_os = "linux")]
    {
        let mut command = tokio::process::Command::new("systemctl");
        command.args(["--user", "restart", "snippet-serve.service"]);
        outlive_restart(command, EXIT_BOUND).await
    }
    #[cfg(target_os = "macos")]
    {
        let Some(uid) = current_uid() else {
            return "could not resolve the user id for launchctl".into();
        };
        let mut command = tokio::process::Command::new("launchctl");
        command.args(["kickstart", "-k", &format!("gui/{uid}/{SERVICE_LABEL}")]);
        outlive_restart(command, EXIT_BOUND).await
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    "no supported service manager".into()
}

/// Run a restart command that should end this process, and return why it did
/// not: at once if the request failed, or after `bound` if it was accepted.
async fn outlive_restart(
    mut command: tokio::process::Command,
    bound: std::time::Duration,
) -> String {
    let deadline = tokio::time::Instant::now() + bound;
    match tokio::time::timeout_at(deadline, command.status()).await {
        Ok(Err(error)) => return format!("could not ask the service manager: {error}"),
        Ok(Ok(status)) if status.code().is_some_and(|code| code != 0) => {
            return format!("the service manager refused the restart ({status})");
        }
        // Accepted, still pending, or killed by a signal along with this service.
        _ => tokio::time::sleep_until(deadline).await,
    }
    format!(
        "still running {}s after the restart request",
        bound.as_secs()
    )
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
            .advance_drain(None, "test", "deploy", 60)
            .await
            .unwrap();
        let item = crate::harness::QueuedInput {
            id: format!("{}renewed", crate::drain::DRAIN_QUEUE_PREFIX),
            text: "wait for the newer drain".into(),
            source: None,
        };
        let now = chrono::Utc::now().to_rfc3339();

        let drain_id = daemon
            .store
            .enqueue_drain_start(
                &id,
                &held_input_payload(&LoopInput::Queue(item.clone()), None),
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
    async fn drain_replay_under_a_new_lease_stays_one_pending_row() {
        let daemon = test_daemon();
        daemon
            .advance_drain(None, "test", "deploy", 60)
            .await
            .unwrap();
        let input = LoopInput::Queue(crate::harness::QueuedInput {
            id: format!("{}original", crate::drain::DRAIN_QUEUE_PREFIX),
            text: "already durable".into(),
            source: None,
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
            .advance_drain(None, "test", "deploy", 60)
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
        let payload = held_input_payload(&LoopInput::UserMessage("once".into()), None);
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

    const QUICK: std::time::Duration = std::time::Duration::from_millis(5);

    fn asking() -> HarnessState {
        let mut asking = state(HarnessStatus::WaitingForInput, Some(StatusWhy::Question));
        asking.pending_question = Some(
            serde_json::json!({"questions":[{"text":"Continue?","answer_kind":{"kind":"yes_no"}}]}),
        );
        asking
    }

    async fn seal(daemon: &Daemon) -> DrainLease {
        let lease = daemon
            .advance_drain(None, "test", "deploy", 60)
            .await
            .unwrap();
        assert!(lease.seal.is_some());
        lease
    }

    /// A live, parked session whose workspace exists.
    async fn parked(
        daemon: &Daemon,
        prefix: &str,
    ) -> (
        String,
        tokio::sync::mpsc::UnboundedReceiver<LoopInput>,
        crate::harness::parking::Parking,
    ) {
        let id = unique(prefix);
        let idle = state(HarnessStatus::Idle, Some(StatusWhy::TurnEnd));
        save_row(daemon, &id, &idle);
        let (live, rx) = dummy_live_session(publish_metadata(&id, &idle));
        live.parking.park(&rx, true);
        let parking = live.parking.clone();
        daemon.sessions.lock().await.insert(id.clone(), live);
        (id, rx, parking)
    }

    #[tokio::test]
    async fn unreadable_session_store_never_restarts_or_closes_admission() {
        let daemon = Arc::new(test_daemon());
        daemon
            .store
            .with_connection(|conn| {
                conn.execute_batch("ALTER TABLE sessions RENAME TO unavailable_sessions")
            })
            .unwrap();
        assert!(scan_restart_state(&daemon).await.is_err());
        let why = restart_when_idle(&daemon, "test", QUICK, QUICK, || async {
            panic!("restarted on an unreadable store")
        })
        .await;
        assert!(why.contains("unreadable"), "{why}");
        assert!(!daemon.daemon_draining());
        let lease = daemon
            .advance_drain(None, "test", "deploy", 60)
            .await
            .unwrap();
        assert!(lease.seal.is_none());
    }

    #[tokio::test]
    async fn work_and_human_waits_block_a_restart_with_admission_open() {
        for blocker in [
            state(HarnessStatus::Running, None),
            state(HarnessStatus::WaitingForInput, Some(StatusWhy::Approval)),
            asking(),
        ] {
            let daemon = Arc::new(test_daemon());
            save_row(&daemon, "blocker", &blocker);
            let (id, mut rx, parking) = parked(&daemon, "drain-open").await;
            let lease = daemon
                .advance_drain(None, "deployer", "deploy", 60)
                .await
                .unwrap();
            assert!(lease.seal.is_none());
            let status = drain_status_json(&daemon).await;
            assert_eq!(status["draining"], true);
            assert_eq!(status["admission"], "open");
            assert_eq!(status["safe_to_restart"], false);
            assert_eq!(
                daemon
                    .deliver(&id, LoopInput::UserMessage("still open".into()))
                    .await,
                Ok(DeliveryOutcome::Delivered)
            );
            assert!(rx.try_recv().is_ok());
            parking.park(&rx, true);
            assert!(daemon.release_daemon_drain(&lease.id).await);

            let waiter = tokio::spawn({
                let daemon = daemon.clone();
                async move {
                    restart_when_idle(
                        &daemon,
                        "binary-watch",
                        std::time::Duration::from_millis(150),
                        QUICK,
                        || async { panic!("restarted over a blocker") },
                    )
                    .await
                }
            });
            while !waiter.is_finished() {
                assert!(!daemon.daemon_draining());
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            assert!(waiter.await.unwrap().contains("still blocked"));

            // The same lease id seals once the blocker is gone.
            let waiting = daemon
                .advance_drain(Some("mine".into()), "deployer", "deploy", 60)
                .await
                .unwrap();
            assert!(waiting.seal.is_none());
            save_row(&daemon, "blocker", &state(HarnessStatus::Idle, None));
            let sealed = daemon
                .advance_drain(Some("mine".into()), "deployer", "deploy", 60)
                .await
                .unwrap();
            assert!(sealed.seal.is_some());
            let status = drain_status_json(&daemon).await;
            assert_eq!(status["admission"], "held");
            assert_eq!(status["safe_to_restart"], true);
            assert!(status["lease"]["restart_commit_before"].is_string());
        }
    }

    #[tokio::test]
    async fn failed_exec_after_commit_reopens_admission_and_can_retry() {
        let daemon = Arc::new(test_daemon());
        let (id, mut rx, _) = parked(&daemon, "drain-exec").await;
        let dir = tempfile::tempdir().unwrap();
        let broken = dir.path().join("snippet");
        std::fs::write(&broken, "not a program").unwrap();
        for _ in 0..2 {
            let why = restart_when_idle(&daemon, "binary-watch", QUICK, QUICK, || async {
                let lease = daemon.drain.active().unwrap();
                assert!(lease.seal.as_ref().unwrap().committed());
                assert!(!daemon.release_daemon_drain(&lease.id).await);
                assert_eq!(
                    daemon
                        .deliver(&id, LoopInput::UserMessage("during exec".into()))
                        .await,
                    Ok(DeliveryOutcome::Held)
                );
                exec_binary(&broken, &[])
            })
            .await;
            assert!(why.contains("could not exec"), "{why}");
            assert!(!daemon.daemon_draining());
            assert!(daemon.drain.active().is_none());
        }
        assert_eq!(flush_drain_starts(&daemon, 8).await, 2);
        assert!(matches!(
            rx.try_recv().unwrap(),
            LoopInput::DrainQueue { item, .. } if item.text == "during exec"
        ));
        // A Rust process ignores SIGPIPE; a failed exec must not leave it fatal.
        let previous = unsafe { libc::signal(libc::SIGPIPE, libc::SIG_IGN) };
        assert_eq!(previous, libc::SIG_IGN);
    }

    #[tokio::test]
    async fn a_service_manager_that_fails_or_does_nothing_is_reported() {
        let bound = std::time::Duration::from_millis(80);
        let run = |program: &str| outlive_restart(tokio::process::Command::new(program), bound);
        assert!(run("/no/such/systemctl").await.contains("could not ask"));
        assert!(run("false").await.contains("refused"));
        let started = std::time::Instant::now();
        assert!(run("true").await.contains("still running"));
        assert!(started.elapsed() >= bound);
        let mut hung = tokio::process::Command::new("sleep");
        hung.arg("5").kill_on_drop(true);
        assert!(outlive_restart(hung, bound).await.contains("still running"));
        assert!(started.elapsed() < std::time::Duration::from_secs(4));
    }

    #[tokio::test]
    async fn a_stale_commit_cannot_reopen_a_newer_seal() {
        let daemon = Arc::new(test_daemon());
        let stale = try_commit_restart(&daemon, "self").await.unwrap();
        assert!(try_commit_restart(&daemon, "other").await.is_err());
        // The deadline backstop: the owner is gone and its seal lapses.
        stale.seal.commit(std::time::Duration::ZERO);
        assert!(!daemon.daemon_draining());
        let newer = seal(&daemon).await;
        drop(stale);
        assert!(daemon.daemon_draining());
        assert_eq!(daemon.drain.active().unwrap().id, newer.id);

        // An aborted restart task reopens too.
        assert!(daemon.release_daemon_drain(&newer.id).await);
        let task = tokio::spawn({
            let daemon = daemon.clone();
            async move { restart_when_idle(&daemon, "self", QUICK, QUICK, std::future::pending).await }
        });
        while !daemon.daemon_draining() {
            tokio::task::yield_now().await;
        }
        task.abort();
        let _ = task.await;
        assert!(!daemon.daemon_draining());
    }

    #[test]
    fn restart_retries_back_off_to_a_ceiling() {
        let secs: Vec<u64> = (0..7).map(|n| restart_backoff(n).as_secs()).collect();
        assert_eq!(secs, [30, 60, 120, 240, 300, 300, 300]);
    }

    #[tokio::test]
    async fn start_racing_the_seal_is_held_then_resumes_once() {
        let daemon = Arc::new(test_daemon());
        let (id, mut rx, _) = parked(&daemon, "drain-race").await;
        let lease = seal(&daemon).await;
        assert_eq!(
            daemon
                .deliver(&id, LoopInput::UserMessage("late start".into()))
                .await,
            Ok(DeliveryOutcome::Held)
        );
        assert!(rx.try_recv().is_err());
        assert_eq!(flush_drain_starts(&daemon, 8).await, 0);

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
    async fn a_sealed_daemon_refuses_what_it_cannot_hold() {
        let daemon = Arc::new(test_daemon());
        let (id, rx, _) = parked(&daemon, "drain-refuse").await;
        seal(&daemon).await;
        for input in [
            LoopInput::Answer("late".into()),
            LoopInput::Approve,
            LoopInput::Compact,
            LoopInput::DropQueued,
        ] {
            assert!(daemon.deliver(&id, input).await.is_err());
        }
        assert!(
            daemon
                .deliver("no-such-session", LoopInput::UserMessage("lost?".into()))
                .await
                .is_err()
        );
        assert!(rx.is_empty());
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 0);
        let compact = daemon_router(&daemon);
        let response = tower::ServiceExt::oneshot(
            compact,
            axum::http::Request::post("/session/compact?token=")
                .header("Content-Type", "application/json")
                .body(axum::body::Body::from(
                    serde_json::json!({"session": id}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn answer_without_a_receiver_is_delivered_or_refused_never_lost() {
        let daemon = Arc::new(test_daemon());
        let answer = async |id: &str| {
            let body = serde_json::json!({
                "session": id, "question_event_id": "q1", "text": "yes, continue",
            });
            tower::ServiceExt::oneshot(
                daemon_router(&daemon),
                axum::http::Request::post("/coordination/direct/answer?token=")
                    .header("Content-Type", "application/json")
                    .body(axum::body::Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status()
        };
        let recorded = || {
            daemon
                .store
                .with_connection(|conn| {
                    conn.query_row(
                        "SELECT COUNT(*) FROM board_events
                         WHERE json_extract(payload_json, '$.auto') = 'answer'",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                })
                .unwrap()
        };

        // Refused while sealed: nothing is recorded, so the user can send it again.
        let sealed = unique("inbox-drain-answer-sealed");
        let lease = seal(&daemon).await;
        save_row(&daemon, &sealed, &asking());
        publish_metadata(&sealed, &asking());
        assert_eq!(answer(&sealed).await, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(recorded(), 0);
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 0);
        assert!(daemon.release_daemon_drain(&lease.id).await);

        // Refused because the session cannot be revived.
        let gone = unique("inbox-drain-answer-gone");
        let mut unavailable = asking();
        unavailable.workspace = "/no/such/workspace".into();
        save_row(&daemon, &gone, &unavailable);
        publish_metadata(&gone, &unavailable);
        assert_eq!(answer(&gone).await, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(recorded(), 0);

        // A waiting question keeps a deployer's lease open, so it is delivered.
        let waiting = unique("inbox-drain-answer-waiting");
        let workspace = tempfile::tempdir().unwrap();
        let mut asked = asking();
        asked.workspace = workspace.path().display().to_string();
        save_row(&daemon, &waiting, &asked);
        publish_metadata(&waiting, &asked);
        let lease = daemon
            .advance_drain(None, "deployer", "deploy", 60)
            .await
            .unwrap();
        assert!(lease.seal.is_none());
        assert_eq!(answer(&waiting).await, StatusCode::OK);
        assert_eq!(recorded(), 1);
        assert!(daemon.sessions.lock().await.contains_key(&waiting));
        let store = crate::store::Store::open_cached(crate::store::default_db_path()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                let (events, _) = store.load_conversation_events_from(&waiting, 0).unwrap();
                if events.iter().any(|event| {
                    matches!(event, crate::harness::HarnessEvent::Decision { request, .. } if request == "question")
                }) {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the revived session took the answer");
    }

    #[tokio::test]
    async fn passive_receiver_must_park_and_cannot_wake_through_seal() {
        let daemon = Arc::new(test_daemon());
        let id = unique("passive");
        let (live, rx) = dummy_live_session(PathBuf::new());
        let parking = live.parking.clone();
        daemon.sessions.lock().await.insert(id.clone(), live);
        assert!(!scan_restart_state(&daemon).await.unwrap().errors.is_empty());
        save_row(&daemon, &id, &state(HarnessStatus::Idle, None));
        assert!(try_commit_restart(&daemon, "test").await.is_err());
        assert!(!daemon.daemon_draining());

        // Reading the status never seals.
        parking.park(&rx, true);
        assert_eq!(drain_status_json(&daemon).await["safe_to_restart"], false);
        assert!(!daemon.daemon_draining());

        let lease = seal(&daemon).await;
        let wake = tokio::spawn(async move { parking.wake().await });
        tokio::task::yield_now().await;
        assert!(!wake.is_finished());
        assert!(rx.is_empty());
        assert!(daemon.release_daemon_drain(&lease.id).await);
        tokio::time::timeout(std::time::Duration::from_secs(2), wake)
            .await
            .unwrap()
            .unwrap();
    }

    struct Replies(Arc<std::sync::Mutex<Vec<Vec<crate::llm::HarnessMessage>>>>);

    #[async_trait::async_trait]
    impl crate::llm::AgentModel for Replies {
        async fn generate(
            &mut self,
            messages: &[crate::llm::HarnessMessage],
            _tools: &[crate::llm::NativeToolDefinition],
            _force_tool: bool,
            _sink: Option<crate::llm::StreamHandle>,
        ) -> Result<crate::llm::ModelOutput, crate::tools::ToolError> {
            self.0.lock().unwrap().push(messages.to_vec());
            Ok(crate::llm::ModelOutput {
                content_text: Some("done".into()),
                ..Default::default()
            })
        }
    }

    #[tokio::test]
    async fn a_real_loop_parks_seals_and_wakes_with_the_human_source() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("store.db");
        let mut daemon = test_daemon();
        daemon.store = crate::store::Store::open(&db).unwrap();
        let daemon = Arc::new(daemon);
        let mut harness = crate::harness::CodingHarness::new(
            crate::harness::HarnessConfig {
                state_path: Some(dir.path().join("state.json")),
                memory_enabled: false,
                ..Default::default()
            },
            crate::tools::ToolRegistry::new(),
            crate::tools::ToolContext::new(dir.path())
                .unwrap()
                .with_store_path(db),
        );
        let id = crate::session::session_id_for_state_path(&dir.path().join("state.json"));
        let parking = crate::harness::parking::Parking::default();
        harness.parking = parking.clone();
        let (input_tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut model = Replies(seen.clone());
        let join = tokio::spawn(async move {
            harness
                .run_interactive(&mut model, Some("first".into()), rx, None, None)
                .await
                .map_err(|e| e.to_string())
        });
        daemon.sessions.lock().await.insert(
            id.clone(),
            live_from_handle(
                crate::session::SessionHandle {
                    parking,
                    input_tx,
                    join,
                    state_path: dir.path().join("state.json"),
                    stream: None,
                },
                None,
            ),
        );
        let turns = || seen.lock().unwrap().len();
        let lease = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                let lease = daemon
                    .advance_drain(Some("deploy".into()), "deployer", "deploy", 60)
                    .await
                    .unwrap();
                if lease.seal.is_some() {
                    return lease;
                }
                tokio::time::sleep(QUICK).await;
            }
        })
        .await
        .expect("the finished turn parked");
        assert_eq!(turns(), 1);

        let message = LoopInput::UserMessage("<message>ship it</message>".into())
            .with_human_direction("app", "ship it".into());
        assert_eq!(
            daemon.deliver(&id, message).await,
            Ok(DeliveryOutcome::Held)
        );
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert_eq!(turns(), 1);

        assert!(daemon.release_daemon_drain(&lease.id).await);
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            while turns() < 2 {
                flush_drain_starts(&daemon, 8).await;
                tokio::time::sleep(QUICK).await;
            }
        })
        .await
        .expect("the held message ran");
        assert!(seen.lock().unwrap()[1].iter().any(|message| matches!(
            message,
            crate::llm::HarnessMessage::User { content, human_direction }
                if content.contains("ship it") && human_direction.as_deref() == Some("ship it")
        )));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        flush_drain_starts(&daemon, 8).await;
        assert_eq!(turns(), 2);
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 0);
    }

    #[tokio::test]
    async fn source_survives_replay_into_a_dormant_session() {
        let daemon = Arc::new(test_daemon());
        let id = unique("drain-source");
        save_row(&daemon, &id, &state(HarnessStatus::Idle, None));
        let lease = seal(&daemon).await;
        let message = LoopInput::UserMessage("envelope".into())
            .with_human_direction("app", "the words typed".into());
        assert_eq!(
            daemon.deliver(&id, message).await,
            Ok(DeliveryOutcome::Held)
        );
        assert!(daemon.release_daemon_drain(&lease.id).await);
        assert_eq!(flush_drain_starts(&daemon, 8).await, 1);
        let scalar = daemon.store.load_session_scalar(&id).unwrap().unwrap();
        let saved = crate::harness::state_from_scalar(&scalar, vec![], vec![]).unwrap();
        let source = saved.queued_inputs[0].source.as_ref().unwrap();
        assert_eq!(source.by, "human");
        assert_eq!(source.via, "app");
        assert_eq!(source.human_direction.as_deref(), Some("the words typed"));
    }
}
