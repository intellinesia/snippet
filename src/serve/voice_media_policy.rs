//! The provider budget and speaking floor are independent predicates. This
//! layer checks both immediately before forwarding or committed playback.
use std::collections::BTreeMap;
use std::time::Duration;

use super::voice_duplex_budget::{BudgetError, DuplexBudget, DuplexMode};
use super::voice_floor::{FloorError, InputPermit, PlaybackPermit, Role, VoiceFloor};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Denied {
    Floor(FloorError),
    Budget(BudgetError),
    PersonaMissing,
    SilentOrUnavailable,
}

pub(super) struct Grant {
    speaker: String,
    floor: PlaybackPermit,
}

#[derive(Default)]
pub(super) struct MediaPolicy {
    floor: VoiceFloor,
    personas: BTreeMap<String, DuplexBudget>,
}

impl MediaPolicy {
    pub(super) fn join_human(&mut self, id: &str) -> Result<InputPermit, Denied> {
        self.floor
            .join(id, Role::Human, true)
            .map_err(Denied::Floor)?;
        self.floor.input_permit(id).map_err(Denied::Floor)
    }

    pub(super) fn join_persona(
        &mut self,
        id: &str,
        mode: DuplexMode,
        allowance: Duration,
        idle_after: Duration,
        now: Duration,
    ) -> Result<(), Denied> {
        let budget = DuplexBudget::new(mode, allowance, idle_after, now).map_err(Denied::Budget)?;
        self.floor
            .join(id, Role::Persona, true)
            .map_err(Denied::Floor)?;
        self.personas.insert(id.into(), budget);
        Ok(())
    }

    fn provider_budget(&mut self, id: &str) -> Result<&mut DuplexBudget, Denied> {
        self.personas.get_mut(id).ok_or(Denied::PersonaMissing)
    }

    pub(super) fn connect_provider(&mut self, id: &str, now: Duration) -> Result<(), Denied> {
        self.provider_budget(id)?
            .connect(now)
            .map_err(Denied::Budget)
    }

    pub(super) fn disconnect_provider(
        &mut self,
        id: &str,
        now: Duration,
    ) -> Result<Duration, Denied> {
        // Renew the persona's transport generation and invalidate its playback
        // grant before any future reconnect can make the budget eligible again.
        self.floor.reset_transport(id).map_err(Denied::Floor)?;
        self.provider_budget(id)?
            .disconnect(now)
            .map_err(Denied::Budget)
    }

    pub(super) fn note_provider_activity(&mut self, id: &str, now: Duration) -> Result<(), Denied> {
        self.provider_budget(id)?
            .note_activity(now)
            .map_err(Denied::Budget)
    }

    pub(super) fn provider_stop_by(&self, id: &str) -> Option<Duration> {
        self.personas.get(id).and_then(DuplexBudget::stop_by)
    }

    pub(super) fn human_speaking(&mut self, permit: &InputPermit, speaking: bool) -> bool {
        self.floor.human_speaking(permit, speaking)
    }

    pub(super) fn mute_human(&mut self, id: &str) -> Result<(), Denied> {
        self.floor.set_muted(id, true).map_err(Denied::Floor)
    }

    pub(super) fn human_audience(&self, permit: &InputPermit, now: Duration) -> Vec<String> {
        self.filter_listeners(self.floor.human_listeners(permit), now)
    }

    /// Called only after an affirmative attention-policy decision. Model audio
    /// alone can never create a grant.
    pub(super) fn grant(&mut self, speaker: &str, now: Duration) -> Result<Grant, Denied> {
        if !self
            .personas
            .get(speaker)
            .ok_or(Denied::PersonaMissing)?
            .can_speak(now)
        {
            return Err(Denied::SilentOrUnavailable);
        }
        let floor = self.floor.grant(speaker).map_err(Denied::Floor)?;
        Ok(Grant {
            speaker: speaker.into(),
            floor,
        })
    }

    pub(super) fn can_play(&self, grant: &Grant, now: Duration) -> bool {
        self.personas
            .get(&grant.speaker)
            .is_some_and(|b| b.can_speak(now))
            && self.floor.can_play(&grant.floor)
    }

    /// Follow only frames the client has actually played. Do not forward
    /// generated audio that was queued and then cut off by a human.
    pub(super) fn played_audience(&self, grant: &Grant, now: Duration) -> Vec<String> {
        if !self.can_play(grant, now) {
            return vec![];
        }
        self.filter_listeners(self.floor.played_listeners(&grant.floor), now)
    }

    fn filter_listeners(&self, mut ids: Vec<String>, now: Duration) -> Vec<String> {
        ids.retain(|id| self.personas.get(id).is_none_or(|b| b.can_listen(now)));
        ids
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(seconds: u64) -> Duration {
        Duration::from_secs(seconds)
    }

    #[test]
    fn passive_hears_both_sides_but_never_gets_the_floor() {
        let mut room = MediaPolicy::default();
        let human = room.join_human("human").unwrap();
        for (id, mode) in [
            ("listener", DuplexMode::Passive),
            ("lead", DuplexMode::Active),
        ] {
            room.join_persona(id, mode, s(10), s(5), s(0)).unwrap();
            room.connect_provider(id, s(0)).unwrap();
        }
        assert_eq!(room.human_audience(&human, s(1)), ["lead", "listener"]);
        assert!(matches!(
            room.grant("listener", s(1)),
            Err(Denied::SilentOrUnavailable)
        ));
        let grant = room.grant("lead", s(1)).unwrap();
        assert_eq!(room.played_audience(&grant, s(1)), ["human", "listener"]);
        assert!(room.human_speaking(&human, true));
        assert!(!room.can_play(&grant, s(2)));
        assert!(room.played_audience(&grant, s(2)).is_empty());
        room.mute_human("human").unwrap();
        assert!(room.human_audience(&human, s(2)).is_empty());
    }

    #[test]
    fn reconnect_does_not_restore_playback_for_an_old_connection() {
        let mut room = MediaPolicy::default();
        room.join_persona("lead", DuplexMode::Active, s(10), s(7), s(0))
            .unwrap();
        room.connect_provider("lead", s(0)).unwrap();
        let old = room.grant("lead", s(1)).unwrap();
        assert_eq!(room.provider_stop_by("lead"), Some(s(7)));
        assert_eq!(room.disconnect_provider("lead", s(2)), Ok(s(2)));
        room.note_provider_activity("lead", s(3)).unwrap();
        room.connect_provider("lead", s(3)).unwrap();
        assert!(!room.can_play(&old, s(4)));
        let new = room.grant("lead", s(4)).unwrap();
        assert!(room.can_play(&new, s(4)));
    }

    #[test]
    fn budget_revokes_media_eligibility_even_before_socket_closes() {
        let mut room = MediaPolicy::default();
        let human = room.join_human("human").unwrap();
        room.join_persona("lead", DuplexMode::Active, s(3), s(10), s(0))
            .unwrap();
        room.connect_provider("lead", s(0)).unwrap();
        let grant = room.grant("lead", s(1)).unwrap();
        assert!(room.can_play(&grant, s(2)));
        assert!(!room.can_play(&grant, s(3)));
        assert!(room.human_audience(&human, s(3)).is_empty());
        assert!(room.played_audience(&grant, s(3)).is_empty());
    }
}
