use super::LoopInput;
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, AtomicI64, Ordering},
};

/// One closing of admission. It always has a deadline, so no owner can leave the
/// daemon shut: committing only moves the deadline and blocks an outside release.
#[derive(Debug)]
pub(crate) struct Seal {
    deadline_ms: AtomicI64,
    committed: AtomicBool,
    released: AtomicBool,
}
impl Seal {
    pub fn new(window: std::time::Duration) -> Self {
        Self {
            deadline_ms: AtomicI64::new(Self::after(window)),
            committed: AtomicBool::new(false),
            released: AtomicBool::new(false),
        }
    }
    fn after(window: std::time::Duration) -> i64 {
        chrono::Utc::now().timestamp_millis() + window.as_millis() as i64
    }
    pub fn deadline(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from_timestamp_millis(self.deadline_ms.load(Ordering::Acquire))
            .unwrap_or_default()
    }
    pub fn active(&self) -> bool {
        !self.released.load(Ordering::Acquire) && chrono::Utc::now() < self.deadline()
    }
    pub fn committed(&self) -> bool {
        self.committed.load(Ordering::Acquire)
    }
    pub fn commit(&self, exit_within: std::time::Duration) {
        self.deadline_ms
            .store(Self::after(exit_within), Ordering::Release);
        self.committed.store(true, Ordering::Release);
    }
    #[cfg(test)]
    pub fn deadline_in(&self, window: std::time::Duration) {
        self.deadline_ms
            .store(Self::after(window), Ordering::Release);
    }
    /// Keep the window open for at least this much longer.
    pub fn extend(&self, window: std::time::Duration) {
        self.deadline_ms
            .fetch_max(Self::after(window), Ordering::AcqRel);
    }
    pub fn release(&self) {
        self.released.store(true, Ordering::Release);
    }
}

#[derive(Default)]
struct Receiver {
    /// At an empty idle select: nothing to lose, nothing to resume.
    parked: bool,
    /// Mid-turn, but saved and with no tool running.
    at_boundary: bool,
    /// Input taken off the channel that only this process knows about.
    unsaved: bool,
    seal: Weak<Seal>,
    hold: Weak<Seal>,
    lanes: Vec<Weak<Shared>>,
}

impl Receiver {
    fn sealed(&self) -> bool {
        self.seal.upgrade().is_some_and(|s| s.active())
    }
    fn held(&self) -> bool {
        self.hold.upgrade().is_some_and(|h| h.active())
    }
}

#[derive(Default)]
struct Shared {
    receiver: Mutex<Receiver>,
    hold_set: tokio::sync::Notify,
}

pub(crate) const RECHECK: std::time::Duration = std::time::Duration::from_millis(100);

/// Startup and every event stay busy until the receiver reaches an empty idle select.
#[derive(Clone, Default)]
pub(crate) struct Parking(Arc<Shared>);
impl Parking {
    fn receiver(&self) -> std::sync::MutexGuard<'_, Receiver> {
        self.0.receiver.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn lanes(&self) -> Vec<Parking> {
        let mut receiver = self.receiver();
        receiver.lanes.retain(|lane| lane.strong_count() > 0);
        let lanes = receiver.lanes.iter().filter_map(Weak::upgrade);
        lanes.map(Parking).collect()
    }
    /// The parking of a lane under this session: it is held and sealed with it.
    pub fn lane(&self) -> Parking {
        let mut receiver = self.receiver();
        let lane = Parking(Arc::new(Shared {
            receiver: Mutex::new(Receiver {
                seal: receiver.seal.clone(),
                hold: receiver.hold.clone(),
                ..Receiver::default()
            }),
            ..Shared::default()
        }));
        receiver.lanes.push(Arc::downgrade(&lane.0));
        lane
    }
    pub fn send(
        &self,
        tx: &tokio::sync::mpsc::UnboundedSender<LoopInput>,
        input: LoopInput,
    ) -> Result<(), String> {
        let mut receiver = self.receiver();
        let stop = matches!(input.inner(), LoopInput::Interrupt);
        if receiver.sealed() || (receiver.held() && !stop) {
            return Err("receiver sealed for restart".into());
        }
        tx.send(input).map_err(|_| "session closed")?;
        receiver.parked = false;
        receiver.at_boundary = false;
        Ok(())
    }
    pub fn park(&self, rx: &tokio::sync::mpsc::UnboundedReceiver<LoopInput>, idle: bool) {
        self.receiver().parked = idle && rx.is_empty();
    }
    /// Declare that a restart now would lose nothing but model output.
    pub fn at_boundary(&self, rx: &tokio::sync::mpsc::UnboundedReceiver<LoopInput>, safe: bool) {
        self.receiver().at_boundary = safe && rx.is_empty();
    }
    pub fn note_unsaved(&self, unsaved: bool) {
        self.receiver().unsaved = unsaved;
    }
    pub fn check(&self, seal: Option<&Arc<Seal>>) -> bool {
        let mut receiver = self.receiver();
        if !receiver.parked {
            return false;
        }
        if let Some(seal) = seal {
            receiver.seal = Arc::downgrade(seal);
        }
        true
    }
    /// Ask this session and its lanes to start no more tools.
    pub fn hold(&self, hold: &Arc<Seal>) {
        self.receiver().hold = Arc::downgrade(hold);
        self.0.hold_set.notify_one();
        for lane in self.lanes() {
            lane.hold(hold);
        }
    }
    pub fn held(&self) -> bool {
        self.receiver().held()
    }
    /// Resolves when `held` stops being the answer to `held()`.
    pub async fn hold_changed(&self, held: bool) {
        while self.held() == held {
            if held {
                tokio::time::sleep(RECHECK).await;
            } else {
                self.0.hold_set.notified().await;
            }
        }
    }
    /// Seal a held session wherever it can stop, or wherever it is if `cut`.
    /// False when it, or one of its lanes, is still in the middle of something.
    pub fn stop(&self, seal: &Arc<Seal>, cut: bool) -> bool {
        let stopped = {
            let mut receiver = self.receiver();
            let safe = receiver.parked || (receiver.at_boundary && !receiver.unsaved);
            if safe || cut {
                receiver.seal = Arc::downgrade(seal);
            }
            safe
        };
        self.lanes()
            .iter()
            .fold(stopped, |all, lane| lane.stop(seal, cut) && all)
    }
    pub async fn wake(&self) {
        self.leave(|receiver| !receiver.sealed()).await;
    }
    /// Stay at a boundary while a restart is close. False if `input` turned up
    /// first and has to be saved before stopping again.
    pub async fn rest(&self, input: impl Fn() -> bool) -> bool {
        loop {
            {
                let mut receiver = self.receiver();
                if !receiver.sealed() {
                    let over = !receiver.held();
                    if over || receiver.unsaved || input() {
                        receiver.at_boundary = false;
                        return over;
                    }
                }
                receiver.at_boundary = !receiver.unsaved;
            }
            tokio::time::sleep(RECHECK).await;
        }
    }
    /// Wait for the user's word: a boundary for as long as `answer` takes, and
    /// no way past one that a restart has already claimed.
    pub async fn waiting<T>(&self, answer: impl Future<Output = T>) -> T {
        tokio::pin!(answer);
        loop {
            self.receiver().at_boundary = true;
            tokio::select! {
                answer = &mut answer => {
                    self.reopened().await;
                    return answer;
                }
                _ = tokio::time::sleep(RECHECK) => {}
            }
        }
    }
    /// Pass only when no restart is close, and count as busy from then on.
    pub async fn reopened(&self) {
        self.leave(|receiver| !receiver.sealed() && !receiver.held())
            .await;
    }
    async fn leave(&self, open: impl Fn(&Receiver) -> bool) {
        loop {
            {
                let mut receiver = self.receiver();
                if open(&receiver) {
                    receiver.parked = false;
                    receiver.at_boundary = false;
                    return;
                }
            }
            tokio::time::sleep(RECHECK).await;
        }
    }
}

impl super::CodingHarness {
    pub(super) fn receive_drain(
        &self,
        state: &mut super::HarnessState,
        id: String,
        item: super::QueuedInput,
        _receipt: Arc<()>,
    ) {
        let Some((store, session)) = self.store().zip(self.session_id()) else {
            return;
        };
        match store.admit_drain_start_to_session_queue(
            &id,
            &session,
            &item,
            &chrono::Utc::now().to_rfc3339(),
        ) {
            Ok(true) => super::transcript::queue_held(state, item),
            Ok(false) => (),
            Err(e) => eprintln!("[drain] receiver could not commit {id}: {e}"),
        }
    }

    /// Text that arrived mid-step lives only in memory. Before a restart may
    /// cut the step, move it to the store, to run as new work afterwards.
    pub(super) fn save_unread(&self, pending: &mut Vec<LoopInput>) {
        let Some((store, session)) = self.store().zip(self.session_id()) else {
            return;
        };
        pending.retain(|input| {
            let text = matches!(
                input.inner(),
                LoopInput::UserMessage(_) | LoopInput::Answer(_) | LoopInput::Queue(_)
            );
            !text
                || store
                    .enqueue_drain_start(
                        &session,
                        &crate::drain::HeldInput::of(input),
                        &chrono::Utc::now().to_rfc3339(),
                    )
                    .inspect_err(|e| eprintln!("[drain] unread input for `{session}`: {e}"))
                    .is_err()
        });
        self.parking.note_unsaved(!pending.is_empty());
    }
}
