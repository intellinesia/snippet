use super::LoopInput;
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, Ordering},
};

#[derive(Debug)]
pub(crate) struct Seal {
    pub deadline: chrono::DateTime<chrono::Utc>,
    pub committed: AtomicBool,
    pub released: AtomicBool,
}
impl Seal {
    pub fn active(&self) -> bool {
        self.committed.load(Ordering::Acquire)
            || (!self.released.load(Ordering::Acquire) && chrono::Utc::now() < self.deadline)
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
    pub fn unseal(&self) {
        if let Ok(mut r) = self.0.lock() {
            r.seal = Weak::new();
        }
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
