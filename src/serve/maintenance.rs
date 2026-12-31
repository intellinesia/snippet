use super::*;
use crate::harness::parking::Seal;

// --- daemon drain/admission lease -------------------------------------------

/// How long a wanted restart waits for an idle moment before it holds the work
/// still running. Turns can keep a busy daemon from ever being idle.
const IDLE_WAIT: std::time::Duration = std::time::Duration::from_secs(15 * 60);
/// How long held work gets to reach a tool boundary before the restart cuts it.
/// All but about one tool call in a thousand finish well inside this.
const HOLD_WAIT: std::time::Duration = std::time::Duration::from_secs(5 * 60);
/// A lease that is not sealed lapses this long after its owner last asked, and
/// any hold with it, so an owner that dies cannot keep others out.
const KEEPALIVE: std::time::Duration = std::time::Duration::from_secs(60);
/// A restart nobody has asked about for this long is no longer wanted.
const WANTED_GAP: chrono::Duration = chrono::Duration::minutes(5);
/// Long enough to cover the whole wait, so a lease does not end before it.
const DEFAULT_DRAIN_TIMEOUT_SECS: u64 = 1800;
const MAX_DRAIN_TIMEOUT_SECS: u64 = 3600;
const DRAIN_POLL: std::time::Duration = std::time::Duration::from_secs(5);
/// Sessions stand still during a hold, so look more often.
const HOLD_POLL: std::time::Duration = std::time::Duration::from_millis(500);
/// How long a seal may hold admission closed while its owner starts the restart.
const SEAL_WINDOW: std::time::Duration = std::time::Duration::from_secs(60);
/// A restart must begin with at least this much of the seal left.
const RESTART_MARGIN: chrono::Duration = chrono::Duration::seconds(30);
/// systemd's default stop timeout: past it, an accepted restart is not happening.
const EXIT_BOUND: std::time::Duration = std::time::Duration::from_secs(90);
/// Backstop for a committed seal whose owner never got to reopen it.
const COMMITTED_WINDOW: std::time::Duration = std::time::Duration::from_secs(120);
/// How long one sealing attempt waits for queue passes already under way.
const PASS_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// One claim on the next restart. It WAITS with admission open for an idle
/// moment, up to `IDLE_WAIT`. Then it HOLDS: admission closes and every session
/// stops at its next tool boundary, up to `HOLD_WAIT`. It SEALS as soon as
/// nothing is in flight, or whatever is in flight once both waits are over.
#[derive(Debug, Clone)]
pub(crate) struct DrainLease {
    seal: Option<Arc<Seal>>,
    hold: Option<Arc<Seal>>,
    /// What the seal did not wait for, so the restart interrupts it.
    cutting: Vec<String>,
    pub(crate) id: String,
    pub(crate) owner: String,
    pub(crate) reason: String,
    pub(crate) started_at: chrono::DateTime<chrono::Utc>,
    pub(crate) deadline_at: chrono::DateTime<chrono::Utc>,
    asked_at: chrono::DateTime<chrono::Utc>,
}

impl DrainLease {
    /// When this lease ends if its owner does nothing more. Its own timeout only
    /// limits the wait for idle: ending a hold early would cost it its progress.
    fn lapses_at(&self) -> chrono::DateTime<chrono::Utc> {
        match (&self.seal, &self.hold) {
            (Some(window), _) | (None, Some(window)) => window.deadline(),
            _ => self.deadline_at.min(self.asked_at + KEEPALIVE),
        }
    }

    fn expired(&self) -> bool {
        match self.seal.as_ref().or(self.hold.as_ref()) {
            Some(window) => !window.active(),
            None => chrono::Utc::now() >= self.lapses_at(),
        }
    }

    fn holding(&self) -> bool {
        self.hold.as_ref().is_some_and(|hold| hold.active())
    }

    fn end(&self) {
        for window in self.seal.iter().chain(&self.hold) {
            window.release();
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
        let deadline = self.lapses_at();
        serde_json::json!({
            "id": self.id,
            "owner": self.owner,
            "sealed": self.seal.is_some(),
            "holding": self.holding(),
            "cutting": self.cutting,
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
    /// Read by a step that takes work off its own durable queue, written by a
    /// seal. Lock order: passes, then sessions, then the lease.
    passes: tokio::sync::RwLock<()>,
    pending: std::sync::Mutex<Option<PendingRestart>>,
    wanted: std::sync::Mutex<Option<Wanted>>,
    flushing: tokio::sync::Mutex<HashMap<String, std::sync::Weak<()>>>,
    pub(super) restores: Arc<std::sync::atomic::AtomicUsize>,
}

/// The daemon's own wait for a restart, so its blocker is visible.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct PendingRestart {
    owner: String,
    since: String,
    blocked_by: String,
}

/// Since when a restart has been wanted, by whoever asked first. Leases come and
/// go; the bound counts from here, so taking another one never postpones it.
#[derive(Debug, Clone, Copy, Default)]
struct Wanted {
    since: chrono::DateTime<chrono::Utc>,
    asked: chrono::DateTime<chrono::Utc>,
    /// When opening the hold was first tried. It counts only until one opens.
    tried: Option<chrono::DateTime<chrono::Utc>>,
    /// When the current hold opened: every hold gets its own `HOLD_WAIT`.
    opened: Option<chrono::DateTime<chrono::Utc>>,
    /// A hold ended without a restart, so sessions already paid for one.
    hold_lost: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    WaitForIdle,
    Hold,
    Cut,
}

impl DrainControl {
    fn wanted_slot(&self) -> std::sync::MutexGuard<'_, Option<Wanted>> {
        self.wanted.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// How far a wanted restart may go now. Asking is what keeps it wanted.
    fn next_step(&self) -> Step {
        let now = chrono::Utc::now();
        let mut slot = self.wanted_slot();
        let mut wanted = slot
            .filter(|wanted| now - wanted.asked < WANTED_GAP)
            .unwrap_or(Wanted {
                since: now,
                ..Wanted::default()
            });
        wanted.asked = now;
        let step = if now < wanted.since + IDLE_WAIT {
            Step::WaitForIdle
        } else {
            let holding_since = wanted.opened.unwrap_or(*wanted.tried.get_or_insert(now));
            if now < holding_since + HOLD_WAIT {
                Step::Hold
            } else {
                Step::Cut
            }
        };
        *slot = Some(wanted);
        step
    }

    fn hold_opened(&self) {
        if let Some(wanted) = self.wanted_slot().as_mut() {
            wanted.opened = Some(chrono::Utc::now());
        }
    }

    /// The hold ended early and the sessions moved on, so the next one starts
    /// its five minutes afresh.
    fn hold_lost(&self) {
        if let Some(wanted) = self.wanted_slot().as_mut() {
            wanted.tried = None;
            wanted.opened = None;
            wanted.hold_lost = true;
        }
    }

    /// The attempt is over: a later one gives running work the full wait again.
    fn restart_over(&self) {
        self.wanted_slot().take();
    }

    /// When a wanted restart stops waiting for idle, and when it stops waiting.
    /// The second is an estimate until the hold has opened.
    fn bounds(&self) -> Option<serde_json::Value> {
        let Wanted { since, opened, .. } = (*self.wanted_slot())?;
        let holds_at = since + IDLE_WAIT;
        let held_from = opened.unwrap_or(holds_at.max(chrono::Utc::now()));
        let stamp = |at: chrono::DateTime<chrono::Utc>| {
            at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        };
        Some(serde_json::json!({
            "wanted_since": stamp(since),
            "holds_at": stamp(holds_at),
            "restarts_by": stamp(held_from + HOLD_WAIT),
        }))
    }

    async fn passes_settled(&self) -> Result<tokio::sync::RwLockWriteGuard<'_, ()>, String> {
        tokio::time::timeout(PASS_WAIT, self.passes.write())
            .await
            .map_err(|_| "a queued delivery is still being handed over".to_string())
    }

    fn pending_slot(&self) -> std::sync::MutexGuard<'_, Option<PendingRestart>> {
        self.pending.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn note_pending(&self, owner: &str, blocked_by: &str) {
        let mut slot = self.pending_slot();
        let since = match slot.take() {
            Some(pending) if pending.owner == owner => pending.since,
            _ => chrono::Utc::now().to_rfc3339(),
        };
        *slot = Some(PendingRestart {
            owner: owner.to_string(),
            since,
            blocked_by: blocked_by.to_string(),
        });
    }

    /// The lease slot with an expired lease already cleared.
    fn slot(&self) -> std::sync::MutexGuard<'_, Option<DrainLease>> {
        let mut slot = self.lease.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(lapsed) = slot.take_if(|lease| lease.expired()) {
            lapsed.end();
            // Only the daemon commits, so any other seal here is a deployer that
            // never restarted. That must not cost a waiting binary its clock.
            let deployers = lapsed.seal.as_ref().is_some_and(|seal| !seal.committed());
            let over = lapsed.seal.is_some() && !(deployers && self.pending_slot().is_some());
            if over {
                self.restart_over();
            } else if lapsed.hold.is_some() {
                self.hold_lost();
            }
        }
        slot
    }

    /// Take the lease, or keep the caller's own by asking again. `Err` names
    /// whoever the restart belongs to instead.
    fn begin(
        &self,
        lease_id: Option<String>,
        owner: &str,
        reason: &str,
        timeout_secs: u64,
    ) -> Result<DrainLease, String> {
        let mut slot = self.slot();
        let now = chrono::Utc::now();
        if let Some(current) = slot.as_mut() {
            if lease_id.as_deref() != Some(current.id.as_str()) {
                return Err(format!(
                    "drain lease `{}` is already active for `{}`",
                    current.id, current.owner
                ));
            }
            current.asked_at = now;
            if let Some(hold) = &current.hold {
                hold.extend(KEEPALIVE);
            }
            return Ok(current.clone());
        }
        // Otherwise holds taken and dropped in turn could postpone it forever.
        if self.wanted_slot().is_some_and(|wanted| wanted.hold_lost)
            && let Some(pending) = self.pending_slot().as_ref()
            && pending.owner != owner
        {
            return Err(format!(
                "`{}` is finishing this restart after a dropped hold",
                pending.owner
            ));
        }
        let lease = DrainLease {
            seal: None,
            hold: None,
            cutting: Vec::new(),
            id: lease_id.unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string()),
            owner: owner.trim().to_string(),
            reason: reason.trim().to_string(),
            started_at: now,
            deadline_at: now
                + chrono::Duration::seconds(timeout_secs.clamp(1, MAX_DRAIN_TIMEOUT_SECS) as i64),
            asked_at: now,
        };
        *slot = Some(lease.clone());
        Ok(lease)
    }

    pub(crate) fn active(&self) -> Option<DrainLease> {
        self.slot().clone()
    }

    /// This lease as it is now. A copy from before an await may be out of date.
    fn current(&self, lease_id: &str) -> Result<DrainLease, String> {
        self.active()
            .filter(|lease| lease.id == lease_id)
            .ok_or_else(|| "the drain lease ended".to_string())
    }

    pub(crate) fn admission_closed(&self) -> bool {
        self.slot()
            .as_ref()
            .is_some_and(|lease| lease.seal.is_some() || lease.holding())
    }

    /// Admission is closed, but a session can still be stopped.
    fn only_holding(&self) -> bool {
        self.slot()
            .as_ref()
            .is_some_and(|lease| lease.seal.is_none() && lease.holding())
    }

    /// An outside release, by lease id. A committed restart is not theirs to undo.
    pub(crate) fn release(&self, lease_id: &str) -> bool {
        let mut slot = self.slot();
        let Some(lease) = slot.as_ref().filter(|lease| lease.id == lease_id) else {
            return false;
        };
        if lease.seal.as_ref().is_some_and(|seal| seal.committed()) {
            return false;
        }
        lease.end();
        let held = lease.hold.is_some();
        *slot = None;
        // A new binary on disk still wants its restart.
        if self.pending_slot().is_none() {
            self.restart_over();
        } else if held {
            self.hold_lost();
        }
        true
    }

    /// Undo exactly this seal. A newer lease in the slot is left alone.
    fn reopen(&self, seal: &Arc<Seal>) {
        let mut slot = self.slot();
        seal.release();
        if let Some(lease) = slot.take_if(|lease| {
            let current = lease.seal.as_ref();
            current.is_some_and(|current| Arc::ptr_eq(current, seal))
        }) {
            lease.end();
            self.restart_over();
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
            "running" => scan.busy.push(DrainBusySession {
                id: format!("{id}/lanes/{lane_id}"),
                status: status.to_string(),
                reason: "embedded lane is still active".to_string(),
                protected: true,
            }),
            // A paused lane hit its time limit: it has ended, and its record is saved.
            "paused" | "completed" | "failed" | "cancelled" => {}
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

/// Why a stored session is not provably idle, by the same rules as a restart.
pub(crate) fn session_blocker(
    id: &str,
    status: &str,
    state_json: Option<String>,
) -> Option<String> {
    let mut scan = RestartScan::default();
    inspect_restart_row(id.into(), status.into(), state_json, &mut scan);
    (!scan.idle()).then(|| scan.blockers())
}

/// Live sessions that hold input their stored row may not show yet. Never waits.
pub(crate) fn admitted_sessions(
    daemon: &Daemon,
) -> Result<std::collections::HashSet<String>, String> {
    if daemon.drain.restores.load(Ordering::Acquire) != 0 {
        return Err("checkpoint restore in progress".into());
    }
    let sessions = daemon
        .sessions
        .try_lock()
        .map_err(|_| "live sessions are changing".to_string())?;
    Ok(sessions
        .iter()
        .filter(|(_, live)| !live.join.is_finished() && !live.parking.check(None))
        .map(|(id, _)| id.clone())
        .collect())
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
    lease_id: &str,
) -> Result<Arc<Seal>, String> {
    if let Some(seal) = daemon.drain.current(lease_id)?.seal {
        return Ok(seal);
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
        Some(current) if current.id == lease_id && current.seal.is_none() => {
            current.seal = Some(seal.clone());
            Ok(seal)
        }
        _ => {
            seal.release();
            Err("the drain lease ended while sealing".into())
        }
    }
}

/// Hold every session at its next tool boundary and seal once all of them are
/// there. A hold closes admission, so it opens only between queue passes, like a
/// seal. The final cut waits for nothing: no hung tool, broken row or stuck lock
/// may postpone a restart past its bound.
async fn hold_and_seal(daemon: &Daemon, lease_id: &str) -> Result<Arc<Seal>, String> {
    let passes = daemon.drain.passes_settled().await;
    // A lane reads its mailbox on a timer; let it see what the last pass left.
    tokio::time::sleep(crate::harness::parking::RECHECK * 2).await;
    let sessions = daemon.sessions_soon().await;
    // Asked only now, so a hold that opened during the waits keeps its time.
    let cut = daemon.drain.next_step() == Step::Cut;

    let mut blocked: Vec<String> = passes.as_ref().err().cloned().into_iter().collect();
    blocked.extend(sessions.as_ref().err().cloned());
    let mut slot = daemon.drain.slot();
    let Some(lease) = slot.as_mut().filter(|lease| lease.id == lease_id) else {
        return Err("the drain lease ended".into());
    };
    if let Some(seal) = &lease.seal {
        return Ok(seal.clone());
    }
    let hold = match &lease.hold {
        Some(hold) => hold.clone(),
        None if cut || blocked.is_empty() => {
            daemon.drain.hold_opened();
            let hold = Arc::new(Seal::new(KEEPALIVE));
            lease.hold = Some(hold.clone());
            hold
        }
        None => return Err(blocked.join("; ")),
    };
    if daemon.drain.restores.load(Ordering::Acquire) != 0 {
        blocked.push("checkpoint restore in progress".into());
    }
    let live: Vec<_> = sessions
        .iter()
        .flat_map(|sessions| sessions.iter())
        .filter(|(_, live)| !live.join.is_finished())
        .collect();
    for (_, live) in &live {
        live.parking.hold(&hold);
    }
    let seal = Arc::new(Seal::new(SEAL_WINDOW));
    if cut || blocked.is_empty() {
        for (id, live) in &live {
            if !live.parking.stop(&seal, cut) {
                blocked.push(format!("{id}: finishing a tool or a model reply"));
            }
        }
    }
    if !cut && !blocked.is_empty() {
        seal.release();
        return Err(blocked.join("; "));
    }
    lease.seal = Some(seal.clone());
    lease.cutting = blocked;
    Ok(seal)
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
    let _passes = daemon.drain.passes_settled().await?;
    let sessions = daemon.sessions_soon().await?;
    let lease = daemon
        .drain
        .begin(None, owner, "restart", DEFAULT_DRAIN_TIMEOUT_SECS)?;
    match seal_if_idle(daemon, &sessions, &lease.id) {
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

/// The bounded half of a restart: hold the sessions, then commit.
async fn hold_and_commit(
    daemon: &Shared,
    lease_id: &str,
    owner: &str,
) -> Result<RestartCommit, String> {
    daemon.drain.begin(
        Some(lease_id.to_string()),
        owner,
        "restart",
        DEFAULT_DRAIN_TIMEOUT_SECS,
    )?;
    let seal = hold_and_seal(daemon, lease_id).await?;
    seal.commit(COMMITTED_WINDOW);
    if let Some(lease) = daemon.drain.active().filter(|l| !l.cutting.is_empty()) {
        eprintln!("[restart] interrupting {}", lease.cutting.join("; "));
    }
    Ok(RestartCommit {
        daemon: daemon.clone(),
        seal,
    })
}

/// Restart at an idle moment if there is one, else within the bound. A restart
/// that works never returns: `Some` is why it failed, `None` that it stopped
/// being `wanted`.
async fn restart_within_bound<F, Fut>(
    daemon: &Shared,
    owner: &str,
    poll: std::time::Duration,
    wanted: impl Fn() -> bool,
    restart: F,
) -> Option<String>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = String>,
{
    let lease_id = uuid::Uuid::new_v4().simple().to_string();
    loop {
        if !wanted() {
            daemon.drain.pending_slot().take();
            daemon.drain.release(&lease_id);
            if daemon.drain.active().is_none() {
                daemon.drain.restart_over();
            }
            return None;
        }
        let step = daemon.drain.next_step();
        let attempt = match step {
            Step::WaitForIdle => try_commit_restart(daemon, owner).await,
            _ => hold_and_commit(daemon, &lease_id, owner).await,
        };
        match attempt {
            Ok(commit) => {
                let why = restart().await;
                drop(commit);
                daemon.drain.pending_slot().take();
                daemon.drain.note_pending(owner, &why);
                return Some(why);
            }
            Err(blocked) => {
                daemon.drain.note_pending(owner, &blocked);
                let pause = if step == Step::WaitForIdle {
                    poll
                } else {
                    poll.min(HOLD_POLL)
                };
                tokio::time::sleep(pause).await;
            }
        }
    }
}

// --- drain admission policy ---------------------------------------------------

impl Daemon {
    /// Take or keep a drain lease and move it as far as the wait so far allows.
    /// Calling again with the same id is how a deployer waits, and the calls are
    /// what carry the lease: it lapses if they stop.
    pub(crate) async fn advance_drain(
        &self,
        lease_id: Option<String>,
        owner: &str,
        reason: &str,
        timeout_secs: u64,
    ) -> Result<DrainLease, String> {
        let lease = self.drain.begin(lease_id, owner, reason, timeout_secs)?;
        match self.drain.next_step() {
            Step::WaitForIdle => {
                let passes = self.drain.passes_settled().await;
                if passes.is_ok()
                    && let Ok(sessions) = self.sessions_soon().await
                {
                    let _ = seal_if_idle(self, &sessions, &lease.id);
                }
            }
            Step::Hold | Step::Cut => {
                let _ = hold_and_seal(self, &lease.id).await;
            }
        }
        self.drain.current(&lease.id)
    }

    /// The sessions lock, unless something is stuck holding it.
    async fn sessions_soon(
        &self,
    ) -> Result<tokio::sync::MutexGuard<'_, HashMap<String, LiveSession>>, String> {
        tokio::time::timeout(PASS_WAIT, self.sessions.lock())
            .await
            .map_err(|_| "a session is still being opened or closed".to_string())
    }

    pub(crate) async fn release_daemon_drain(&self, lease_id: &str) -> bool {
        let _admission = self.sessions.lock().await;
        self.drain.release(lease_id)
    }

    pub(crate) fn daemon_draining(&self) -> bool {
        self.drain.admission_closed()
    }

    /// Every step that takes work off its own durable queue holds a pass while
    /// it does. `None` while sealed: the work stays queued, untouched. No seal
    /// can land while a pass is held, so a step never sees a refusal, or a
    /// drain-held second copy, halfway through. Never nest passes.
    pub(crate) async fn queue_pass(&self) -> Option<tokio::sync::RwLockReadGuard<'_, ()>> {
        let pass = self.drain.passes.read().await;
        (!self.daemon_draining()).then_some(pass)
    }

    /// `queue_pass` for a one-off step that no loop would try again.
    pub(crate) async fn next_queue_pass(&self) -> tokio::sync::RwLockReadGuard<'_, ()> {
        loop {
            if let Some(pass) = self.queue_pass().await {
                return pass;
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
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
    /// final restart scan. Text is held as new work. What belongs to this very
    /// moment, such as an answer or an approval, is refused before the caller
    /// records it, except that a held session can still be stopped. Task
    /// deliveries have their own queue and run under a `queue_pass`, so one
    /// arriving here is refused too.
    pub(super) fn admit_input_for_drain_locked(
        &self,
        id: &str,
        input: &LoopInput,
        queued_elsewhere: bool,
        live: bool,
    ) -> Result<Option<DeliveryOutcome>, String> {
        if !self.daemon_draining() {
            return Ok(None);
        }
        const RETRY: &str = "snippet is restarting; try again in a few minutes";
        match input.inner() {
            LoopInput::Interrupt if live && self.drain.only_holding() => return Ok(None),
            LoopInput::Interrupt => return Ok(Some(DeliveryOutcome::Stale)),
            LoopInput::UserMessage(_) | LoopInput::Queue(_) if !queued_elsewhere => {}
            _ => return Err(RETRY.into()),
        }
        let row = self.store.get_session_row(id).map_err(|e| e.to_string())?;
        let Some(row) = row else {
            return Err(format!("cannot locate session `{id}`"));
        };
        // Held as new work, a reply would wait behind the question it answers.
        if row.status == "waiting_for_input"
            && matches!(input.inner(), LoopInput::UserMessage(text) if !crate::harness::is_held_envelope(text))
            && state_path_for_id(id)
                .and_then(|path| read_session_meta(&path))
                .is_some_and(|state| state.pending_question.is_some())
        {
            return Err(RETRY.into());
        }
        let drain_id = self
            .store
            .enqueue_drain_start(
                id,
                &crate::drain::HeldInput::of(input),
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

const MAX_REPLAY_ATTEMPTS: u32 = 10;

fn replay_backoff(attempts: u32) -> chrono::Duration {
    chrono::Duration::seconds((1i64 << attempts.min(6)).min(60))
}

/// Record a replay that did not happen. The input was accepted, so an error
/// is retried for a few minutes before it is final, and a final one is told to
/// the user rather than left in a table.
fn replay_failed(daemon: &Daemon, row: &crate::drain::DrainStartRow, error: &str, last: bool) {
    let now = chrono::Utc::now();
    let stamp = now.to_rfc3339();
    eprintln!(
        "[drain] replay {} for `{}`: {error}",
        row.id, row.session_id
    );
    if !last && row.attempts + 1 < MAX_REPLAY_ATTEMPTS {
        let retry_at = (now + replay_backoff(row.attempts)).to_rfc3339();
        let _ = daemon
            .store
            .retry_drain_start(&row.id, error, &retry_at, &stamp);
        return;
    }
    if daemon
        .store
        .fail_drain_start(&row.id, error, &stamp)
        .is_err()
    {
        return;
    }
    crate::coordination::reach::reach(
        &daemon.store,
        crate::lead::SESSION_ID,
        crate::coordination::reach::Kind::Blocker,
        "Message not delivered",
        &format!(
            "A message accepted while Snippet was restarting did not reach [this session](session:{}): {error}. Please send it again.",
            row.session_id
        ),
        false,
        None,
        None,
    );
}

/// Flush durable starts after the lease ends (normally in the fresh process
/// after a restart). Text for a non-live session is admitted to that session's
/// durable queue and marked complete in ONE SQLite transaction. That is the
/// exact-once core: a crash either leaves both facts absent or both present,
/// never a duplicated start.
pub(crate) async fn flush_drain_starts(daemon: &Shared, limit: usize) -> usize {
    let mut inflight = daemon.drain.flushing.lock().await;
    let Some(_pass) = daemon.queue_pass().await else {
        return 0;
    };
    inflight.retain(|_, receipt| receipt.strong_count() > 0);
    let rows = match daemon.store.pending_drain_starts(limit + inflight.len()) {
        Ok(rows) => rows,
        Err(error) => {
            eprintln!("[drain] pending starts unreadable: {error}");
            return 0;
        }
    };
    let mut flushed = 0;
    // A session's later inputs wait behind one that is being retried.
    let mut waiting = std::collections::HashSet::new();
    for row in rows {
        if inflight.contains_key(&row.id) || waiting.contains(&row.session_id) {
            continue;
        }
        let now = chrono::Utc::now();
        if row
            .retry_at
            .as_deref()
            .and_then(|at| chrono::DateTime::parse_from_rfc3339(at).ok())
            .is_some_and(|at| at > now)
        {
            waiting.insert(row.session_id);
            continue;
        }
        let item = serde_json::from_str::<crate::drain::HeldInput>(&row.payload_json)
            .map_err(|error| format!("the held input is unreadable: {error}"))
            .and_then(|held| {
                restore_held_input(held, &row.id)
                    .ok_or_else(|| "a control cannot be replayed safely".to_string())
            });
        let item = match item {
            Ok(item) => item,
            Err(error) => {
                replay_failed(daemon, &row, &error, true);
                continue;
            }
        };
        match admit_queue_if_not_live(daemon, &row.id, &row.session_id, &item, &now.to_rfc3339())
            .await
        {
            Ok(true) => {
                // Start the parked loop best-effort. If startup itself is not
                // possible yet, the durable queue entry remains and a later
                // ordinary open/resume consumes it exactly once.
                let _ = daemon.ensure_live(&row.session_id).await;
                flushed += 1;
                continue;
            }
            // A live writer already exists; use its input channel below.
            Ok(false) => {}
            Err(error) => {
                replay_failed(daemon, &row, &error.to_string(), false);
                waiting.insert(row.session_id);
                continue;
            }
        }

        let receipt = Arc::new(());
        let delivery = LoopInput::DrainQueue {
            id: row.id.clone(),
            item,
            receipt: receipt.clone(),
        };
        match daemon.deliver(&row.session_id, delivery).await {
            Ok(_) => {
                inflight.insert(row.id, Arc::downgrade(&receipt));
                flushed += 1;
            }
            Err(error) => {
                replay_failed(daemon, &row, &error, false);
                waiting.insert(row.session_id);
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
        let _ = flush_drain_starts(&daemon, 64).await;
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
/// It is the whole answer: past the bound a seal no longer needs a clean scan,
/// and `lease.cutting` names what it did not wait for.
pub(crate) async fn drain_status_json(daemon: &Daemon) -> serde_json::Value {
    let scan = match daemon.sessions_soon().await {
        Ok(sessions) => scan_locked(daemon, &sessions).map_err(|error| error.to_string()),
        Err(stuck) => Err(stuck),
    };
    // Read the lease after the scan: a seal that lapsed meanwhile is not held.
    let lease = daemon.drain.active();
    let closed = lease
        .as_ref()
        .is_some_and(|lease| lease.seal.is_some() || lease.holding());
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
            "errors": [{"id": null, "error": error}],
        }),
    };
    let held = drain_counts(&daemon.store);
    let safe = lease.as_ref().is_some_and(DrainLease::restart_may_begin);
    serde_json::json!({
        "draining": lease.is_some(),
        "admission": if closed { "held" } else { "open" },
        "lease": lease.as_ref().map(DrainLease::view),
        "scan": scan_json,
        "held_starts": held,
        "pending_restart": *daemon.drain.pending_slot(),
        "bounds": daemon.drain.bounds(),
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
/// every few seconds until `safe_to_restart`: a lease lapses 60 seconds after
/// its last call. `bounds.restarts_by` is when to expect it at the latest. The restart must begin before `restart_commit_before`
/// or the seal lapses and the wait starts over.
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
            daemon.drain.pending_slot().take();
            continue;
        };
        if current != tried {
            tried = current;
            failures = 0;
        } else if std::time::Instant::now() < not_before {
            continue;
        }
        let outcome = restart_within_bound(
            &daemon,
            "binary-watch",
            DRAIN_POLL,
            || stamp().is_some_and(|current| current != initial),
            || async {
                if supervised {
                    restart_by_service_manager().await
                } else {
                    keep_resumable(&daemon).await;
                    let args: Vec<String> = std::env::args().skip(1).collect();
                    exec_binary(&exe, &args)
                }
            },
        )
        .await;
        if let Some(why) = outcome {
            failures += 1;
            not_before = std::time::Instant::now() + restart_backoff(failures);
            eprintln!("[restart] new binary not picked up, attempt {failures}: {why}");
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

/// `exec` skips the shutdown that marks cut sessions for resuming. The next
/// process goes by recent activity instead, and a long hold looks like none.
async fn keep_resumable(daemon: &Daemon) {
    let Ok(sessions) = daemon.sessions_soon().await else {
        return;
    };
    let now = chrono::Utc::now().timestamp();
    for (id, _) in sessions.iter().filter(|(_, live)| !live.join.is_finished()) {
        let _ = daemon.store.set_session_last_active(id, now);
    }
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
        // Parallel tests can race the shared store's first open.
        for _ in 0..50 {
            if crate::session::write_session_state(&path, state).is_ok() {
                return path;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        panic!("the shared session store never opened");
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
            receipt: None,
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
                &crate::drain::HeldInput::of(&LoopInput::Queue(item.clone())),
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
    async fn a_failing_replay_is_retried_in_order_then_reported() {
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
            receipt: None,
        };
        let now = chrono::Utc::now().to_rfc3339();
        let first = daemon.store.enqueue_drain_start(&id, &held, &now).unwrap();
        let later = chrono::Utc::now().to_rfc3339();
        daemon
            .store
            .enqueue_drain_start(&id, &held, &later)
            .unwrap();
        let due_now = || {
            daemon
                .store
                .with_connection(|conn| conn.execute("UPDATE drain_starts SET retry_at=NULL", []))
                .unwrap()
        };

        // Neither the backoff nor the row behind it counts as an attempt.
        assert_eq!(flush_drain_starts(&daemon, 4).await, 0);
        assert_eq!(flush_drain_starts(&daemon, 4).await, 0);
        let rows = daemon.store.pending_drain_starts(4).unwrap();
        let attempts: Vec<_> = rows
            .iter()
            .map(|r| (r.id == first, r.attempts, r.retry_at.is_some()))
            .collect();
        assert_eq!(attempts, [(true, 1, true), (false, 0, false)]);
        let status = drain_status_json(&daemon).await;
        assert!(status["held_starts"]["recent"][1]["state_reason"].is_string());

        // Repaired in time: both arrive, in order.
        save_row(&daemon, &id, &state(HarnessStatus::Idle, None));
        due_now();
        assert_eq!(flush_drain_starts(&daemon, 4).await, 2);
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 0);

        // Never repaired: final, and the user is told.
        daemon
            .store
            .with_connection(|conn| {
                conn.execute("UPDATE sessions SET state_json='{}bad' WHERE id=?1", [&id])
            })
            .unwrap();
        daemon.store.enqueue_drain_start(&id, &held, &now).unwrap();
        for _ in 0..MAX_REPLAY_ATTEMPTS {
            assert_eq!(daemon.store.count_failed_drain_starts().unwrap(), 0);
            due_now();
            flush_drain_starts(&daemon, 4).await;
        }
        assert_eq!(daemon.store.count_failed_drain_starts().unwrap(), 1);
        let told: i64 = daemon
            .store
            .with_connection(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM board_events
                     WHERE json_extract(payload_json,'$.body') LIKE '%Please send it again%'",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(told, 1);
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
        let payload = crate::drain::HeldInput::of(&LoopInput::UserMessage("once".into()));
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
        let why = try_commit_restart(&daemon, "test").await.err().unwrap();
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

            // A binary that is put back ends the wait instead of restarting.
            let polls = std::sync::atomic::AtomicUsize::new(0);
            let gone = restart_within_bound(
                &daemon,
                "binary-watch",
                QUICK,
                || {
                    assert!(!daemon.daemon_draining());
                    let pending = daemon.drain.pending_slot().clone();
                    let polls = polls.fetch_add(1, Ordering::AcqRel);
                    assert_eq!(pending.is_some(), polls > 0);
                    polls < 5
                },
                || async { panic!("restarted over a blocker") },
            )
            .await;
            assert_eq!(gone, None);
            assert!(daemon.drain.pending_slot().is_none());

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
            let why = restart_within_bound(
                &daemon,
                "binary-watch",
                QUICK,
                || true,
                || async {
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
                },
            )
            .await
            .unwrap();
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
            async move {
                restart_within_bound(&daemon, "self", QUICK, || true, std::future::pending).await
            }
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

    const STAMP: &str = "2026-01-01T00:00:00Z";
    /// Longer than the 500ms dispatch tick, so a real loop has gone round.
    const LOOP_PASS: std::time::Duration = std::time::Duration::from_millis(900);

    fn texts(rx: &mut tokio::sync::mpsc::UnboundedReceiver<LoopInput>) -> Vec<String> {
        std::iter::from_fn(|| rx.try_recv().ok())
            .map(|input| match input.unwrap_source().0 {
                LoopInput::UserMessage(text) => text,
                LoopInput::Queue(item) | LoopInput::DrainQueue { item, .. } => item.text,
                other => panic!("unexpected input {other:?}"),
            })
            .collect()
    }

    async fn until(what: &str, mut done: impl FnMut() -> bool) {
        for _ in 0..2000 {
            if done() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for {what}");
    }

    fn task_for(
        daemon: &Daemon,
        session: &str,
        profile: Option<&str>,
    ) -> crate::coordination::Task {
        let mut task = crate::coordination::Task::dispatched_to(
            unique("task"),
            session.into(),
            "Work".into(),
            "do the work".into(),
            Vec::new(),
            crate::coordination::HandoffMode::Resume,
            "lead",
            "lead",
            STAMP.into(),
        );
        task.profile = profile.map(str::to_string);
        daemon.store.create_task(&task).unwrap();
        task
    }

    #[tokio::test]
    async fn a_seal_waits_for_a_queue_pass_and_closes_the_next_one() {
        let daemon = Arc::new(test_daemon());
        let pass = daemon.queue_pass().await.unwrap();
        let waiting = daemon
            .advance_drain(Some("mine".into()), "test", "deploy", 60)
            .await
            .unwrap();
        assert!(waiting.seal.is_none());
        let blocked = try_commit_restart(&daemon, "self").await.err().unwrap();
        assert!(blocked.contains("handed over"), "{blocked}");

        // One that finishes in time is waited for rather than polled around.
        let sealing = tokio::spawn({
            let daemon = daemon.clone();
            async move {
                daemon
                    .advance_drain(Some("mine".into()), "test", "deploy", 60)
                    .await
            }
        });
        tokio::time::sleep(QUICK).await;
        assert!(!daemon.daemon_draining());
        drop(pass);
        assert!(sealing.await.unwrap().unwrap().seal.is_some());
        assert!(daemon.queue_pass().await.is_none());

        let next = tokio::spawn({
            let daemon = daemon.clone();
            async move { drop(daemon.next_queue_pass().await) }
        });
        tokio::time::sleep(QUICK).await;
        assert!(!next.is_finished());
        assert!(daemon.release_daemon_drain("mine").await);
        next.await.unwrap();
    }

    #[tokio::test]
    async fn a_task_brief_sent_under_a_seal_reaches_the_worker_once() {
        let daemon = Arc::new(test_daemon());
        let (id, mut rx, _) = parked(&daemon, "drain-brief").await;
        let task = task_for(&daemon, &id, None);
        let (_, attempt) = daemon
            .store
            .claim_task_for_dispatch_with_attempt(&task.id, STAMP)
            .unwrap();
        let lease = seal(&daemon).await;
        daemon
            .store
            .send_task_brief(
                ("agent", "a"),
                &id,
                &task.id,
                attempt.unwrap(),
                "the brief",
                STAMP,
            )
            .unwrap();
        let receipt = || {
            daemon
                .store
                .with_connection(|conn| {
                    conn.query_row(
                        "SELECT delivered_at IS NOT NULL, attempts FROM message_deliveries
                         WHERE recipient_kind = 'session'",
                        [],
                        |row| Ok((row.get::<_, bool>(0)?, row.get::<_, i64>(1)?)),
                    )
                })
                .unwrap()
        };
        let dispatch = tokio::spawn(crate::serve::direct::direct_dispatch_loop(daemon.clone()));
        tokio::time::sleep(LOOP_PASS).await;
        assert_eq!(receipt(), (false, 0));
        assert!(rx.is_empty());
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 0);

        assert!(daemon.release_daemon_drain(&lease.id).await);
        until("the brief", || receipt().0).await;
        tokio::time::sleep(LOOP_PASS).await;
        dispatch.abort();
        assert_eq!(flush_drain_starts(&daemon, 8).await, 0);
        assert_eq!(texts(&mut rx), ["the brief"]);
    }

    #[tokio::test]
    async fn a_seal_never_counts_against_a_queued_task() {
        let daemon = Arc::new(test_daemon());
        daemon.config.lock().unwrap().setups =
            Some([("fast".to_string(), Default::default())].into());
        let (id, mut rx, _) = parked(&daemon, "drain-dispatch").await;
        // The live session has no profile, so dispatching needs a switch.
        let task = task_for(&daemon, &id, Some("fast"));
        let lease = seal(&daemon).await;
        let dispatch = tokio::spawn(crate::serve::lead::dispatch_loop(daemon.clone()));
        tokio::time::sleep(LOOP_PASS).await;
        for _ in 0..6 {
            crate::serve::lead::dispatch_mission_task(&daemon, &task.id)
                .await
                .unwrap();
        }
        let queued = daemon.store.get_task(&task.id).unwrap().unwrap();
        assert_eq!(queued.status, crate::coordination::TaskStatus::Todo);
        assert_eq!(queued.dispatch_failures, 0);
        assert!(queued.notifications.is_empty());
        assert!(rx.is_empty());

        daemon.sessions.lock().await.get_mut(&id).unwrap().profile = Some("fast".into());
        assert!(daemon.release_daemon_drain(&lease.id).await);
        until("the dispatch", || !rx.is_empty()).await;
        dispatch.abort();
        assert_eq!(flush_drain_starts(&daemon, 8).await, 0);
        let sent = texts(&mut rx);
        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains(&task.id), "{}", sent[0]);
    }

    #[tokio::test]
    async fn desk_events_under_a_seal_arrive_once_after_the_restart() {
        let daemon = Arc::new(test_daemon());
        let agent = unique("desk");
        daemon
            .store
            .upsert_agent(&crate::coordination::types::Agent {
                id: agent.clone(),
                display_name: agent.clone(),
                handle: agent.clone(),
                kind: crate::coordination::types::AgentKind::Worker,
                status: crate::coordination::types::AgentStatus::Active,
                capabilities: Vec::new(),
            })
            .unwrap();
        let desk = crate::session::inbox_session_id(&agent);
        let idle = state(HarnessStatus::Idle, Some(StatusWhy::TurnEnd));
        save_row(&daemon, &desk, &idle);
        let (live, mut rx) = dummy_live_session(publish_metadata(&desk, &idle));
        live.parking.park(&rx, true);
        daemon.sessions.lock().await.insert(desk, live);
        let lease = seal(&daemon).await;
        daemon
            .store
            .enqueue_desk_event(
                &crate::coordination::desk_inbox::NewDeskEvent {
                    agent_id: agent,
                    kind: "question".into(),
                    wake: true,
                    summary: "Pick the target".into(),
                    payload: Some(serde_json::json!({"awaits_reply": true})),
                    ..Default::default()
                },
                STAMP,
            )
            .unwrap();
        let due = tokio::spawn(crate::serve::due::due_loop(daemon.clone()));
        tokio::time::sleep(LOOP_PASS).await;
        assert!(rx.is_empty());
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 0);

        // What a fresh process does before its loops start.
        assert_eq!(daemon.store.requeue_inflight_desk_events().unwrap(), 0);
        assert!(daemon.release_daemon_drain(&lease.id).await);
        until("the desk event", || !rx.is_empty()).await;
        tokio::time::sleep(LOOP_PASS * 2).await;
        due.abort();
        assert_eq!(flush_drain_starts(&daemon, 8).await, 0);
        let sent = texts(&mut rx);
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert!(sent[0].contains("Pick the target"));
    }

    #[tokio::test]
    async fn wakes_and_limit_resumes_stay_in_their_own_queue_under_a_seal() {
        let daemon = Arc::new(test_daemon());
        let (id, mut rx, _) = parked(&daemon, "drain-queues").await;
        let now = chrono::Utc::now();
        let stamp = now.to_rfc3339();
        daemon
            .store
            .schedule_followup(&id, None, &stamp, "check the deploy", &stamp)
            .unwrap();
        let task = task_for(&daemon, &id, None);
        daemon
            .store
            .claim_task_for_dispatch(&task.id, &stamp)
            .unwrap();
        daemon
            .store
            .block_tasks_for_session(
                &id,
                "limited",
                crate::coordination::BlockedReason::Limit {
                    resets_at: Some(now.timestamp() - 600),
                    profile: Some("fast".into()),
                },
                &stamp,
            )
            .unwrap();
        let limit_rows = || {
            daemon
                .store
                .with_connection(|conn| {
                    conn.query_row(
                        "SELECT group_concat(due_at || payload_json) FROM due_rows
                         WHERE claimed_until IS NULL AND done_at IS NULL",
                        [],
                        |row| row.get::<_, Option<String>>(0),
                    )
                })
                .unwrap()
        };
        let before = limit_rows();
        assert!(before.is_some());
        let lease = seal(&daemon).await;
        crate::serve::followups::deliver_due(&daemon).await;
        crate::serve::limit_resume::sweep(&daemon, now + chrono::Duration::hours(1)).await;
        assert!(rx.is_empty());
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 0);
        assert_eq!(limit_rows(), before);

        assert!(daemon.release_daemon_drain(&lease.id).await);
        crate::serve::followups::deliver_due(&daemon).await;
        crate::serve::followups::deliver_due(&daemon).await;
        let sent = texts(&mut rx);
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert!(sent[0].contains("check the deploy"));
    }

    #[tokio::test]
    async fn a_guarded_task_delivery_is_refused_rather_than_held() {
        let daemon = Arc::new(test_daemon());
        let (id, rx, _) = parked(&daemon, "drain-guarded").await;
        let task = task_for(&daemon, &id, None);
        let (_, attempt) = daemon
            .store
            .claim_task_for_dispatch_with_attempt(&task.id, STAMP)
            .unwrap();
        seal(&daemon).await;
        let guard = TaskDeliveryGuard {
            task_id: &task.id,
            attempt,
            brief: None,
        };
        assert!(
            daemon
                .deliver_guarded(&id, LoopInput::UserMessage("work".into()), Some(guard))
                .await
                .is_err()
        );
        assert!(rx.is_empty());
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 0);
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

    /// Pretend the restart was first wanted this long ago, and that a hold has
    /// been tried, without opening, ever since the wait for idle ended.
    fn wanted_for(daemon: &Daemon, waited: std::time::Duration) {
        let asked = chrono::Utc::now();
        let since = asked - waited;
        *daemon.drain.wanted_slot() = Some(Wanted {
            since,
            asked,
            tried: (waited > IDLE_WAIT).then(|| since + IDLE_WAIT),
            ..Wanted::default()
        });
    }

    /// Pretend the lease's owner has not been heard from for a keepalive.
    fn owner_dies(daemon: &Daemon) {
        let mut slot = daemon.drain.lease.lock().unwrap();
        let lease = slot.as_mut().unwrap();
        lease.asked_at -= KEEPALIVE;
        if let Some(hold) = &lease.hold {
            hold.commit(std::time::Duration::ZERO);
        }
    }

    async fn advance(daemon: &Daemon) -> DrainLease {
        daemon
            .advance_drain(Some("mine".into()), "deployer", "deploy", 1800)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn nothing_postpones_a_restart_past_its_bound() {
        let mut paused = state(HarnessStatus::Idle, None);
        paused.lanes.push(lane(crate::lanes::LaneStatus::Paused));
        let daemon = Arc::new(test_daemon());
        save_row(&daemon, "paused-lane", &paused);
        assert!(try_commit_restart(&daemon, "test").await.is_ok());

        let daemon = Arc::new(test_daemon());
        save_row(&daemon, "running", &state(HarnessStatus::Running, None));
        save_row(&daemon, "asking", &asking());
        save_row(&daemon, "corrupt", &state(HarnessStatus::Idle, None));
        daemon
            .store
            .with_connection(|conn| {
                conn.execute(
                    "UPDATE sessions SET state_json='bad' WHERE id='corrupt'",
                    [],
                )
            })
            .unwrap();
        let (hung, _rx, parking) = parked(&daemon, "bound-hung").await;
        parking.wake().await;
        daemon.drain.restores.fetch_add(1, Ordering::AcqRel);
        let _delivering = daemon.queue_pass().await.unwrap();
        let _stuck = daemon.sessions.lock().await;

        wanted_for(&daemon, IDLE_WAIT);
        let waiting = advance(&daemon).await;
        assert!(waiting.seal.is_none() && !daemon.daemon_draining());
        wanted_for(&daemon, IDLE_WAIT + HOLD_WAIT);
        drop(_stuck);
        let lease = advance(&daemon).await;
        assert!(lease.restart_may_begin());
        assert!(lease.cutting.iter().any(|cut| cut.contains(&hung)));
        assert!(daemon.release_daemon_drain("mine").await);

        let _stuck = daemon.sessions.lock().await;
        wanted_for(&daemon, IDLE_WAIT + HOLD_WAIT);
        let restarted = restart_within_bound(
            &daemon,
            "binary-watch",
            QUICK,
            || true,
            || async { "restarted".into() },
        )
        .await;
        assert_eq!(restarted.as_deref(), Some("restarted"));
        // It is still here, so the restart failed: open up and wait afresh.
        assert!(!daemon.daemon_draining());
        assert_eq!(daemon.drain.next_step(), Step::WaitForIdle);
    }

    #[tokio::test]
    async fn a_hold_waits_for_the_tool_and_undoes_itself() {
        let daemon = Arc::new(test_daemon());
        let (id, mut rx, parking) = parked(&daemon, "hold-tool").await;
        let lane = parking.lane();
        parking.wake().await;
        wanted_for(&daemon, IDLE_WAIT);
        let lease = advance(&daemon).await;
        assert!(lease.seal.is_none() && lease.holding());
        assert!(parking.held() && lane.held() && parking.lane().held());
        let status = drain_status_json(&daemon).await;
        assert_eq!(status["admission"], "held");
        assert_eq!(status["lease"]["holding"], true);
        assert!(status["bounds"]["restarts_by"].is_string());

        // Text is kept, an approval is refused, and Stop still works.
        let text = LoopInput::UserMessage("later".into());
        assert_eq!(daemon.deliver(&id, text).await, Ok(DeliveryOutcome::Held));
        assert!(daemon.deliver(&id, LoopInput::Approve).await.is_err());
        assert_eq!(
            daemon.deliver(&id, LoopInput::Interrupt).await,
            Ok(DeliveryOutcome::Delivered)
        );
        assert!(matches!(rx.try_recv().unwrap(), LoopInput::Interrupt));

        // The session is ready, its lane is not.
        parking.at_boundary(&rx, true);
        assert!(advance(&daemon).await.seal.is_none());
        let (_lane_tx, lane_rx) = tokio::sync::mpsc::unbounded_channel();
        lane.at_boundary(&lane_rx, true);
        let lease = advance(&daemon).await;
        assert!(lease.seal.is_some() && lease.cutting.is_empty());

        assert!(daemon.release_daemon_drain("mine").await);
        assert!(!parking.held() && !lane.held() && !daemon.daemon_draining());
        assert_eq!(daemon.drain.next_step(), Step::WaitForIdle);
    }

    #[tokio::test]
    async fn new_leases_do_not_restart_the_clock_and_an_abandoned_hold_lapses() {
        let daemon = Arc::new(test_daemon());
        let (_, _rx, parking) = parked(&daemon, "hold-abandoned").await;
        parking.wake().await;
        advance(&daemon).await;
        wanted_for(&daemon, IDLE_WAIT);
        owner_dies(&daemon);
        let another = || daemon.advance_drain(Some("other".into()), "other", "deploy", 1);
        let lease = another().await.unwrap();
        assert!(lease.holding() && parking.held());
        // Its timeout limits the wait for idle, not a hold it keeps asking for.
        daemon
            .drain
            .lease
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .deadline_at = chrono::Utc::now();
        let opened = daemon.drain.wanted_slot().unwrap().opened;
        assert!(another().await.unwrap().holding());
        assert_eq!(daemon.drain.wanted_slot().unwrap().opened, opened);

        owner_dies(&daemon);
        assert!(!parking.held() && !daemon.daemon_draining());
        daemon.drain.wanted_slot().as_mut().unwrap().asked -= WANTED_GAP;
        assert_eq!(daemon.drain.next_step(), Step::WaitForIdle);

        // Giving up a hold does not reset the wait of a new binary, and only
        // the binary's own restart may hold the sessions again.
        wanted_for(&daemon, IDLE_WAIT);
        daemon.drain.note_pending("binary-watch", "busy");
        let lease = another().await.unwrap();
        assert!(lease.holding());
        assert!(daemon.release_daemon_drain(&lease.id).await);
        assert_eq!(daemon.drain.next_step(), Step::Hold);
        assert!(another().await.unwrap_err().contains("binary-watch"));
        assert!(
            hold_and_commit(&daemon, "watch", "binary-watch")
                .await
                .is_err()
        );
        assert!(parking.held());
    }

    #[tokio::test]
    async fn a_dead_deployer_neither_blocks_a_restart_nor_costs_its_hold() {
        let daemon = Arc::new(test_daemon());
        let (_, rx, parking) = parked(&daemon, "dead-deployer").await;
        parking.wake().await;
        daemon
            .advance_drain(None, "deployer", "deploy", 3600)
            .await
            .unwrap();
        let watch = || hold_and_commit(&daemon, "watch", "binary-watch");
        assert!(watch().await.err().unwrap().contains("deployer"));

        // Wanted long past the bound, but nobody has held the sessions yet.
        wanted_for(&daemon, IDLE_WAIT);
        daemon.drain.wanted_slot().as_mut().unwrap().since -= HOLD_WAIT * 3;
        owner_dies(&daemon);
        assert!(watch().await.is_err());
        let lease = daemon.drain.active().unwrap();
        assert!(lease.owner == "binary-watch" && lease.holding() && parking.held());

        // A hold that opened late still runs for its own five minutes.
        let open_for = |time: std::time::Duration| {
            let mut slot = daemon.drain.wanted_slot();
            let wanted = slot.as_mut().unwrap();
            wanted.tried = Some(chrono::Utc::now() - HOLD_WAIT * 2);
            wanted.opened = Some(chrono::Utc::now() - time);
        };
        open_for(HOLD_WAIT - std::time::Duration::from_secs(30));
        assert!(watch().await.is_err());
        open_for(HOLD_WAIT);
        drop(watch().await.unwrap());

        // One that reaches a boundary in time is not cut.
        wanted_for(&daemon, IDLE_WAIT);
        assert!(watch().await.is_err());
        parking.at_boundary(&rx, true);
        let commit = watch().await.unwrap();
        assert!(daemon.drain.active().unwrap().cutting.is_empty());
        drop(commit);
    }

    #[tokio::test]
    async fn a_deployer_that_seals_and_never_restarts_keeps_the_clock_running() {
        let lapse = |daemon: &Daemon| {
            let slot = daemon.drain.lease.lock().unwrap();
            let seal = slot.as_ref().unwrap().seal.as_ref().unwrap();
            seal.deadline_in(std::time::Duration::ZERO);
        };
        for waited in [std::time::Duration::from_secs(60), IDLE_WAIT] {
            let daemon = Arc::new(test_daemon());
            let (_, _rx, parking) = parked(&daemon, "sealed-deployer").await;
            wanted_for(&daemon, waited);
            let since = daemon.drain.wanted_slot().unwrap().since;
            daemon.drain.note_pending("binary-watch", "busy");
            assert!(advance(&daemon).await.seal.is_some());
            lapse(&daemon);
            assert!(!daemon.daemon_draining());
            assert_eq!(daemon.drain.wanted_slot().unwrap().since, since);

            // Having held the sessions once, it does not get to do so again.
            let again = daemon
                .advance_drain(Some("mine".into()), "deployer", "deploy", 1800)
                .await;
            assert_eq!(again.is_err(), waited == IDLE_WAIT, "{again:?}");
            if waited == IDLE_WAIT {
                parking.wake().await;
                assert!(
                    hold_and_commit(&daemon, "watch", "binary-watch")
                        .await
                        .is_err()
                );
                let lease = daemon.drain.active().unwrap();
                assert!(lease.owner == "binary-watch" && lease.holding());
            }
        }

        // With nothing else waiting, or for the daemon's own attempt, it is over.
        let daemon = Arc::new(test_daemon());
        wanted_for(&daemon, IDLE_WAIT);
        assert!(advance(&daemon).await.seal.is_some());
        lapse(&daemon);
        assert!(!daemon.daemon_draining());
        assert_eq!(daemon.drain.next_step(), Step::WaitForIdle);
        wanted_for(&daemon, IDLE_WAIT);
        daemon.drain.note_pending("binary-watch", "busy");
        let own = hold_and_commit(&daemon, "watch", "binary-watch")
            .await
            .unwrap();
        lapse(&daemon);
        assert!(!daemon.daemon_draining());
        assert_eq!(daemon.drain.next_step(), Step::WaitForIdle);
        drop(own);
    }

    #[tokio::test]
    async fn a_hold_opens_only_after_a_queue_step_has_finished() {
        let daemon = Arc::new(test_daemon());
        let agent = unique("desk");
        daemon
            .store
            .upsert_agent(&crate::coordination::types::Agent {
                id: agent.clone(),
                display_name: agent.clone(),
                handle: agent.clone(),
                kind: crate::coordination::types::AgentKind::Worker,
                status: crate::coordination::types::AgentStatus::Active,
                capabilities: Vec::new(),
            })
            .unwrap();
        let desk = crate::session::inbox_session_id(&agent);
        let idle = state(HarnessStatus::Idle, Some(StatusWhy::TurnEnd));
        save_row(&daemon, &desk, &idle);
        let (live, mut rx) = dummy_live_session(publish_metadata(&desk, &idle));
        daemon.sessions.lock().await.insert(desk, live);
        daemon
            .store
            .enqueue_desk_event(
                &crate::coordination::desk_inbox::NewDeskEvent {
                    agent_id: agent,
                    kind: "question".into(),
                    wake: true,
                    summary: "Pick the target".into(),
                    payload: Some(serde_json::json!({"awaits_reply": true})),
                    ..Default::default()
                },
                STAMP,
            )
            .unwrap();

        // The real step stops on the sessions lock, inside its pass.
        let sessions = daemon.sessions.lock().await;
        let due = tokio::spawn(crate::serve::due::due_loop(daemon.clone()));
        until("the queue pass", || {
            daemon.drain.passes.try_write().is_err()
        })
        .await;
        wanted_for(&daemon, IDLE_WAIT);
        let holding = tokio::spawn({
            let daemon = daemon.clone();
            async move { advance(&daemon).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(!daemon.daemon_draining());
        drop(sessions);
        assert!(holding.await.unwrap().holding());
        due.abort();

        assert_eq!(texts(&mut rx).len(), 1);
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 0);
        assert!(daemon.queue_pass().await.is_none());
    }

    #[tokio::test]
    async fn overlapping_calls_share_one_seal() {
        for waited in [std::time::Duration::ZERO, IDLE_WAIT] {
            let daemon = Arc::new(test_daemon());
            let (_, mut rx, parking) = parked(&daemon, "overlap").await;
            wanted_for(&daemon, waited);
            let pass = daemon.queue_pass().await.unwrap();
            let calls = [(); 2].map(|()| {
                let daemon = daemon.clone();
                tokio::spawn(async move { advance(&daemon).await })
            });
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            drop(pass);
            for call in calls {
                assert!(call.await.unwrap().restart_may_begin());
            }
            let (tx, _other) = tokio::sync::mpsc::unbounded_channel();
            assert!(parking.send(&tx, LoopInput::Interrupt).is_err());
            assert!(rx.try_recv().is_err());
        }
    }

    #[tokio::test]
    async fn a_reply_to_an_open_question_is_refused_during_a_hold() {
        let daemon = Arc::new(test_daemon());
        let (id, rx, parking) = parked(&daemon, "hold-question").await;
        save_row(&daemon, &id, &asking());
        publish_metadata(&id, &asking());
        parking.park(&rx, false);
        parking.at_boundary(&rx, true);
        wanted_for(&daemon, IDLE_WAIT);
        assert!(advance(&daemon).await.seal.is_some());
        let reply = LoopInput::UserMessage("yes".into());
        assert!(daemon.deliver(&id, reply).await.is_err());
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 0);
    }

    type Loop = tokio::task::JoinHandle<Result<HarnessState, String>>;

    /// A real loop in `dir` with the coding tools, registered with the daemon.
    async fn live_loop<Fut>(
        dir: &Path,
        run: impl FnOnce(
            crate::harness::CodingHarness,
            tokio::sync::mpsc::UnboundedReceiver<LoopInput>,
        ) -> Fut,
    ) -> (Arc<Daemon>, String)
    where
        Fut: Future<Output = Result<HarnessState, crate::tools::ToolError>> + Send + 'static,
    {
        let db = dir.join("store.db");
        let mut daemon = test_daemon();
        daemon.store = crate::store::Store::open(&db).unwrap();
        let state_path = dir.join("state.json");
        let mut harness = crate::harness::CodingHarness::new(
            crate::harness::HarnessConfig {
                state_path: Some(state_path.clone()),
                memory_enabled: false,
                ..Default::default()
            },
            crate::builtins::coding_tools(None),
            crate::tools::ToolContext::new(dir)
                .unwrap()
                .with_store_path(db),
        );
        let parking = crate::harness::parking::Parking::default();
        harness.parking = parking.clone();
        let (input_tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let running = run(harness, rx);
        let join: Loop = tokio::spawn(async move { running.await.map_err(|e| e.to_string()) });
        let id = crate::session::session_id_for_state_path(&state_path);
        let handle = crate::session::SessionHandle {
            parking,
            input_tx,
            join,
            state_path,
            stream: None,
        };
        let daemon = Arc::new(daemon);
        let live = live_from_handle(handle, None);
        daemon.sessions.lock().await.insert(id.clone(), live);
        (daemon, id)
    }

    /// Runs `one` slowly, then `two`, then answers.
    struct TwoTools(usize);

    #[async_trait::async_trait]
    impl crate::llm::AgentModel for TwoTools {
        async fn generate(
            &mut self,
            _messages: &[crate::llm::HarnessMessage],
            _tools: &[crate::llm::NativeToolDefinition],
            _force_tool: bool,
            _sink: Option<crate::llm::StreamHandle>,
        ) -> Result<crate::llm::ModelOutput, crate::tools::ToolError> {
            self.0 += 1;
            if self.0 > 1 {
                return Ok(crate::llm::ModelOutput {
                    content_text: Some("done".into()),
                    ..Default::default()
                });
            }
            let call = |id: &str, command: &str| {
                serde_json::from_value(serde_json::json!({
                    "tool_name": "bash", "id": id,
                    "arguments": {"command": command, "label": id},
                }))
                .unwrap()
            };
            Ok(crate::llm::ModelOutput {
                calls: vec![
                    call("one", "touch began; sleep 2; echo one >> log"),
                    call("two", "echo two >> log"),
                ],
                ..Default::default()
            })
        }
    }

    /// The first tool finishes, the second waits, and the failed restart lets
    /// it run: neither is cut, lost or repeated.
    async fn hold_between_tools(daemon: &Arc<Daemon>, dir: &Path) {
        let log = || std::fs::read_to_string(dir.join("log")).unwrap_or_default();
        until("the first tool to start", || dir.join("began").exists()).await;
        wanted_for(daemon, IDLE_WAIT);
        assert!(advance(daemon).await.seal.is_none());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while advance(daemon).await.seal.is_none() {
            assert!(std::time::Instant::now() < deadline, "never sealed");
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(log(), "one\n");
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(log(), "one\n", "a tool started under the seal");
        assert!(daemon.release_daemon_drain("mine").await);
        until("the second tool", || log() == "one\ntwo\n").await;
    }

    #[tokio::test]
    async fn a_native_loop_stops_between_tools_and_saves_unread_text() {
        let dir = tempfile::tempdir().unwrap();
        let (daemon, id) = live_loop(dir.path(), |harness, rx| async move {
            harness
                .run_interactive(&mut TwoTools(0), Some("go".into()), rx, None, None)
                .await
        })
        .await;
        until("the first tool to start", || {
            dir.path().join("began").exists()
        })
        .await;
        let steer = LoopInput::UserMessage("and tidy up".into());
        assert_eq!(
            daemon.deliver(&id, steer).await,
            Ok(DeliveryOutcome::Delivered)
        );
        hold_between_tools(&daemon, dir.path()).await;
        assert_eq!(daemon.store.count_pending_drain_starts().unwrap(), 1);
    }

    const FAKE_CLAUDE: &str = r#"#!/usr/bin/env python3
import json, sys, urllib.request
config = json.loads(sys.argv[sys.argv.index("--mcp-config") + 1])
url = next(iter(config["mcpServers"].values()))["url"]
def emit(kind, **event):
    print(json.dumps({"type": kind, **event}), flush=True)
def bash(name, command):
    call = {"type": "tool_use", "id": name, "name": "mcp__snippet__bash",
            "input": {"command": command, "label": name}}
    emit("assistant", message={"content": [call]})
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": "bash", "arguments": call["input"]}}
    request = urllib.request.Request(url, json.dumps(body).encode(), {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream"})
    urllib.request.urlopen(request).read()
    emit("user", message={"content": [
        {"type": "tool_result", "tool_use_id": name, "content": "ok"}]})
sys.stdin.readline()
emit("system", subtype="init", session_id="fake")
bash("one", "touch began; sleep 2; echo one >> log")
bash("two", "echo two >> log")
emit("result", subtype="success", result="done", is_error=False)
sys.stdin.read()
"#;

    /// The binary is found through the environment, which parallel tests share,
    /// so this runs itself again in a process of its own.
    #[test]
    fn a_cli_loop_stops_between_tools() {
        const BIN: &str = "SNIPPET_CLAUDE_BIN";
        const NESTED: &str = "SNIPPET_TEST_FAKE_CLAUDE";
        let dir = tempfile::tempdir().unwrap();
        if std::env::var_os(NESTED).is_none() {
            use std::os::unix::fs::PermissionsExt;
            let bin = dir.path().join("claude");
            std::fs::write(&bin, FAKE_CLAUDE).unwrap();
            std::fs::set_permissions(&bin, PermissionsExt::from_mode(0o755)).unwrap();
            let run = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["a_cli_loop_stops_between_tools", "--nocapture"])
                .env("HOME", dir.path())
                .env(BIN, &bin)
                .env(NESTED, "1")
                .output()
                .unwrap();
            let text = String::from_utf8_lossy(&run.stdout);
            let errors = String::from_utf8_lossy(&run.stderr);
            assert!(run.status.success(), "{text}\n{errors}");
            assert!(text.contains("1 passed"), "{text}");
            return;
        }
        let cli_loop = |dir: PathBuf| async move {
            live_loop(&dir, |harness, rx| async move {
                let profile = crate::config::InferenceProfileConfig {
                    provider: "claude-code".into(),
                    ..Default::default()
                };
                harness
                    .run_cli_agent(profile, Some("go".into()), rx, None, None)
                    .await
            })
            .await
        };
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let (daemon, id) = cli_loop(dir.path().into()).await;
            hold_between_tools(&daemon, dir.path()).await;
            until("the turn to end", || {
                let row = daemon.store.get_session_row(&id).unwrap();
                row.is_some_and(|row| row.status == "idle")
            })
            .await;

            // Stopped during a hold, the waiting tool never runs.
            let dir = tempfile::tempdir().unwrap();
            let (daemon, id) = cli_loop(dir.path().into()).await;
            let log = || std::fs::read_to_string(dir.path().join("log")).unwrap_or_default();
            until("the first tool to start", || {
                dir.path().join("began").exists()
            })
            .await;
            wanted_for(&daemon, IDLE_WAIT);
            advance(&daemon).await;
            until("the first tool", || log() == "one\n").await;
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            assert_eq!(
                daemon.deliver(&id, LoopInput::Interrupt).await,
                Ok(DeliveryOutcome::Delivered)
            );
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            assert!(daemon.release_daemon_drain("mine").await);
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            assert_eq!(log(), "one\n");
        });
    }
}
