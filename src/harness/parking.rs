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
    pub fn release(&self) {
        self.released.store(true, Ordering::Release);
    }
}

#[derive(Default)]
struct Receiver {
    parked: bool,
    seal: Weak<Seal>,
}

/// Startup and every event stay busy until the receiver reaches an empty idle select.
#[derive(Clone, Default)]
pub(crate) struct Parking(Arc<Mutex<Receiver>>);
impl Parking {
    pub fn send(
        &self,
        tx: &tokio::sync::mpsc::UnboundedSender<LoopInput>,
        input: LoopInput,
    ) -> Result<(), String> {
        let mut receiver = self.0.lock().map_err(|_| "receiver poisoned")?;
        if receiver.seal.upgrade().is_some_and(|s| s.active()) {
            return Err("receiver sealed for restart".into());
        }
        tx.send(input).map_err(|_| "session closed")?;
        receiver.parked = false;
        Ok(())
    }
    pub fn park(&self, rx: &tokio::sync::mpsc::UnboundedReceiver<LoopInput>, idle: bool) {
        let mut receiver = self.0.lock().unwrap();
        receiver.parked = idle && rx.is_empty();
    }
    pub fn check(&self, seal: Option<&Arc<Seal>>) -> bool {
        let Ok(mut receiver) = self.0.lock() else {
            return false;
        };
        if !receiver.parked {
            return false;
        }
        if let Some(seal) = seal {
            receiver.seal = Arc::downgrade(seal);
        }
        true
    }
    pub async fn wake(&self) {
        loop {
            {
                let mut receiver = self.0.lock().unwrap();
                if !receiver.seal.upgrade().is_some_and(|s| s.active()) {
                    receiver.parked = false;
                    return;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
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
}
