//! Policy for a single Duplex persona's provider connection, independent of
//! provider billing, mic capture, playback, and the room's speaking floor.
//!
//! The caller supplies elapsed time from one monotonic clock. On a stop status
//! it must revoke forwarding/playback and close the transport; the clock keeps
//! charging local usage until that transport actually disconnects. This is a
//! wall-clock connection budget, not a provider price or metered-usage estimate.

use std::time::Duration;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DuplexMode {
    Passive,
    Active,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Availability {
    Ready,
    Idle,
    Capped,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BudgetError {
    InvalidLimit,
    ClockMovedBackwards,
    AlreadyConnected,
    NotConnected,
    Idle,
    Capped,
    CapNotReached,
}

pub(crate) struct DuplexBudget {
    mode: DuplexMode,
    allowance: Duration,
    idle_after: Duration,
    used: Duration,
    connected_at: Option<Duration>,
    last_activity: Duration,
    last_observed: Duration,
}

impl DuplexBudget {
    pub(crate) fn new(
        mode: DuplexMode,
        allowance: Duration,
        idle_after: Duration,
        now: Duration,
    ) -> Result<Self, BudgetError> {
        if allowance.is_zero() || idle_after.is_zero() {
            return Err(BudgetError::InvalidLimit);
        }
        Ok(Self {
            mode,
            allowance,
            idle_after,
            used: Duration::ZERO,
            connected_at: None,
            last_activity: now,
            last_observed: now,
        })
    }

    fn check_clock(&self, now: Duration) -> Result<(), BudgetError> {
        if now < self.last_observed {
            return Err(BudgetError::ClockMovedBackwards);
        }
        Ok(())
    }

    fn observe(&mut self, now: Duration) -> Result<(), BudgetError> {
        self.check_clock(now)?;
        self.last_observed = now;
        Ok(())
    }

    pub(crate) fn usage(&self, now: Duration) -> Result<Duration, BudgetError> {
        self.check_clock(now)?;
        let current = self
            .connected_at
            .map_or(Duration::ZERO, |start| now - start);
        Ok(self.used.saturating_add(current))
    }

    pub(crate) fn availability(&self, now: Duration) -> Result<Availability, BudgetError> {
        if self.usage(now)? >= self.allowance {
            return Ok(Availability::Capped);
        }
        if now - self.last_activity >= self.idle_after {
            return Ok(Availability::Idle);
        }
        Ok(Availability::Ready)
    }

    /// Poll at or before this absolute deadline when connected. Both caps can
    /// be exceeded if the transport fails to close; record the actual close time.
    pub(crate) fn stop_by(&self) -> Option<Duration> {
        self.connected_at.map(|start| {
            let cap = start.saturating_add(self.allowance.saturating_sub(self.used));
            cap.min(self.last_activity.saturating_add(self.idle_after))
        })
    }

    /// Relevant local activity (e.g. fresh user speech), not a retry, keepalive,
    /// or provider callback. An idle connection must still be closed before reuse.
    pub(crate) fn note_activity(&mut self, now: Duration) -> Result<(), BudgetError> {
        self.observe(now)?;
        match self.availability(now)? {
            Availability::Capped => return Err(BudgetError::Capped),
            Availability::Idle if self.connected_at.is_some() => return Err(BudgetError::Idle),
            _ => {}
        }
        self.last_activity = now;
        Ok(())
    }

    /// Call when opening the provider transport is authorized; include dialing
    /// and shutdown conservatively until the controller reports disconnection.
    pub(crate) fn connect(&mut self, now: Duration) -> Result<(), BudgetError> {
        self.observe(now)?;
        if self.connected_at.is_some() {
            return Err(BudgetError::AlreadyConnected);
        }
        match self.availability(now)? {
            Availability::Ready => self.connected_at = Some(now),
            Availability::Idle => return Err(BudgetError::Idle),
            Availability::Capped => return Err(BudgetError::Capped),
        }
        Ok(())
    }

    pub(crate) fn disconnect(&mut self, now: Duration) -> Result<Duration, BudgetError> {
        self.observe(now)?;
        let start = self.connected_at.take().ok_or(BudgetError::NotConnected)?;
        self.used = self.used.saturating_add(now - start);
        Ok(self.used)
    }

    /// Caller must verify explicit prospective approval. Reauthorization is
    /// only allowed after reaching the prior cap and closing the old transport.
    /// Neither reconnects nor late usage reports reset accounting.
    pub(crate) fn authorize_more(
        &mut self,
        additional: Duration,
        now: Duration,
    ) -> Result<(), BudgetError> {
        self.observe(now)?;
        if self.connected_at.is_some() {
            return Err(BudgetError::AlreadyConnected);
        }
        if self.used < self.allowance {
            return Err(BudgetError::CapNotReached);
        }
        if additional.is_zero() {
            return Err(BudgetError::InvalidLimit);
        }
        self.allowance = self
            .used
            .checked_add(additional)
            .ok_or(BudgetError::InvalidLimit)?;
        Ok(())
    }

    pub(crate) fn can_listen(&self, now: Duration) -> bool {
        self.connected_at.is_some() && self.availability(now) == Ok(Availability::Ready)
    }

    /// Active is only eligible for a floor, not automatically granted one.
    pub(crate) fn can_speak(&self, now: Duration) -> bool {
        self.mode == DuplexMode::Active && self.can_listen(now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(seconds: u64) -> Duration {
        Duration::from_secs(seconds)
    }

    #[test]
    fn both_modes_can_listen_but_passive_never_speaks() {
        for mode in [DuplexMode::Passive, DuplexMode::Active] {
            let mut budget = DuplexBudget::new(mode, s(10), s(5), s(0)).unwrap();
            assert!(!budget.can_listen(s(0)));
            budget.connect(s(0)).unwrap();
            assert!(budget.can_listen(s(1)));
            assert_eq!(budget.can_speak(s(1)), mode == DuplexMode::Active);
            assert!(!budget.can_speak(s(5)));
        }
    }

    #[test]
    fn connected_time_accumulates_and_offline_time_is_not_charged() {
        let mut budget = DuplexBudget::new(DuplexMode::Active, s(12), s(5), s(0)).unwrap();
        assert_eq!(
            budget.authorize_more(s(2), s(0)),
            Err(BudgetError::CapNotReached)
        );
        budget.connect(s(0)).unwrap();
        budget.note_activity(s(4)).unwrap();
        assert_eq!(budget.disconnect(s(7)), Ok(s(7)));
        assert_eq!(budget.connect(s(30)), Err(BudgetError::Idle));
        budget.note_activity(s(30)).unwrap();
        budget.connect(s(30)).unwrap();
        assert_eq!(budget.stop_by(), Some(s(35)));
        assert_eq!(budget.usage(s(34)), Ok(s(11)));
        assert_eq!(budget.availability(s(35)), Ok(Availability::Capped));
        assert!(!budget.can_listen(s(35)));
        assert_eq!(
            budget.authorize_more(s(6), s(35)),
            Err(BudgetError::AlreadyConnected)
        );
        assert_eq!(budget.disconnect(s(38)), Ok(s(15)));
        assert_eq!(budget.note_activity(s(39)), Err(BudgetError::Capped));
        assert_eq!(budget.connect(s(39)), Err(BudgetError::Capped));
        budget.authorize_more(s(6), s(40)).unwrap();
        assert_eq!(budget.usage(s(40)), Ok(s(15)));
        assert_eq!(budget.connect(s(40)), Err(BudgetError::Idle));
        budget.note_activity(s(41)).unwrap();
        budget.connect(s(41)).unwrap();
        budget.note_activity(s(44)).unwrap();
        assert_eq!(budget.stop_by(), Some(s(47)));
        assert_eq!(budget.availability(s(47)), Ok(Availability::Capped));
    }

    #[test]
    fn idle_connection_cannot_be_extended_by_late_activity() {
        let mut budget = DuplexBudget::new(DuplexMode::Passive, s(30), s(3), s(0)).unwrap();
        budget.connect(s(1)).unwrap();
        assert_eq!(budget.stop_by(), Some(s(3)));
        assert_eq!(budget.note_activity(s(3)), Err(BudgetError::Idle));
        assert!(!budget.can_listen(s(3)));
        assert_eq!(budget.disconnect(s(4)), Ok(s(3)));
        assert_eq!(
            budget.note_activity(s(3)),
            Err(BudgetError::ClockMovedBackwards)
        );
        budget.note_activity(s(4)).unwrap();
        budget.connect(s(4)).unwrap();
        assert!(budget.can_listen(s(4)));
    }
}
