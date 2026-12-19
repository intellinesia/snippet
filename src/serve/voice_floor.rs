//! In-memory media authority for a single voice room.
//!
//! The authenticated room controller owns this state and maps opaque transport
//! credentials to participants. Neither provider events nor clients may grant
//! themselves a speaking floor. Check authority again at the playback/mixing
//! boundary; receiving a packet is not proof that it was heard.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_ROOM: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Role {
    Human,
    Persona,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FloorError {
    AlreadyJoined,
    NotJoined,
    WrongRole,
    Muted,
    HumanSpeaking,
    FloorTaken,
}

/// Identifies the current input generation of a joined participant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct InputPermit {
    room: u64,
    participant: String,
    generation: u64,
}

/// Identifies one grant, not a permanent permission to speak.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PlaybackPermit {
    room: u64,
    participant: String,
    generation: u64,
}

struct Participant {
    role: Role,
    muted: bool,
    listening: bool,
    generation: u64,
}

pub(crate) struct VoiceFloor {
    room: u64,
    generation: u64,
    participants: BTreeMap<String, Participant>,
    talking_humans: BTreeSet<String>,
    speaker: Option<PlaybackPermit>,
}

impl Default for VoiceFloor {
    fn default() -> Self {
        // Retain compatibility with Rust versions where this method still has
        // its original name.
        #[allow(deprecated)]
        let room = NEXT_ROOM
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                next.checked_add(1)
            })
            .expect("voice room generation exhausted");
        Self {
            room,
            generation: 0,
            participants: BTreeMap::new(),
            talking_humans: BTreeSet::new(),
            speaker: None,
        }
    }
}

impl VoiceFloor {
    fn next_generation(&mut self) -> u64 {
        self.generation = self
            .generation
            .checked_add(1)
            .expect("voice media generation exhausted");
        self.generation
    }

    /// Call only after membership and consent checks. Joining grants neither
    /// a playback floor nor permission to disclose audio beyond the room.
    pub(crate) fn join(
        &mut self,
        id: impl Into<String>,
        role: Role,
        listening: bool,
    ) -> Result<InputPermit, FloorError> {
        let id = id.into();
        if self.participants.contains_key(&id) {
            return Err(FloorError::AlreadyJoined);
        }
        let generation = self.next_generation();
        self.participants.insert(
            id.clone(),
            Participant {
                role,
                muted: false,
                listening,
                generation,
            },
        );
        self.input_permit(&id)
    }

    pub(crate) fn leave(&mut self, id: &str) {
        self.participants.remove(id);
        self.talking_humans.remove(id);
        self.revoke_if_speaker(id);
    }

    /// Mute applies to outbound sound. Listening is independent.
    /// Both transitions rotate the input generation to reject late packets.
    pub(crate) fn set_muted(&mut self, id: &str, muted: bool) -> Result<(), FloorError> {
        let participant = self.participants.get(id).ok_or(FloorError::NotJoined)?;
        if participant.muted != muted {
            let generation = self.next_generation();
            let participant = self.participants.get_mut(id).ok_or(FloorError::NotJoined)?;
            participant.muted = muted;
            participant.generation = generation;
            self.talking_humans.remove(id);
            self.revoke_if_speaker(id);
        }
        Ok(())
    }

    pub(crate) fn set_listening(&mut self, id: &str, listening: bool) -> Result<(), FloorError> {
        self.participants
            .get_mut(id)
            .ok_or(FloorError::NotJoined)?
            .listening = listening;
        Ok(())
    }

    /// Reset on transport/device takeover even if the participant ID is stable.
    pub(crate) fn reset_transport(&mut self, id: &str) -> Result<(), FloorError> {
        if !self.participants.contains_key(id) {
            return Err(FloorError::NotJoined);
        }
        let generation = self.next_generation();
        self.participants
            .get_mut(id)
            .ok_or(FloorError::NotJoined)?
            .generation = generation;
        self.talking_humans.remove(id);
        self.revoke_if_speaker(id);
        Ok(())
    }

    pub(crate) fn input_permit(&self, id: &str) -> Result<InputPermit, FloorError> {
        let participant = self.participants.get(id).ok_or(FloorError::NotJoined)?;
        if participant.muted {
            return Err(FloorError::Muted);
        }
        Ok(InputPermit {
            room: self.room,
            participant: id.to_string(),
            generation: participant.generation,
        })
    }

    fn valid_human_input(&self, permit: &InputPermit) -> bool {
        permit.room == self.room
            && self
                .participants
                .get(&permit.participant)
                .is_some_and(|participant| {
                    participant.role == Role::Human
                        && !participant.muted
                        && participant.generation == permit.generation
                })
    }

    /// Invalidate the agent grant on speech onset. End events only clear the
    /// matching current human stream and don't automatically restore the floor.
    pub(crate) fn human_speaking(&mut self, permit: &InputPermit, speaking: bool) -> bool {
        if !self.valid_human_input(permit) {
            return false;
        }
        if speaking {
            self.talking_humans.insert(permit.participant.clone());
            self.speaker = None;
        } else {
            self.talking_humans.remove(&permit.participant);
        }
        true
    }

    pub(crate) fn grant(&mut self, id: &str) -> Result<PlaybackPermit, FloorError> {
        self.check_grant(id)?;
        if self.speaker.is_some() {
            return Err(FloorError::FloorTaken);
        }
        Ok(self.issue_grant(id))
    }

    /// Explicit controller handoff. Invalidates buffered audio from the old grant,
    /// including a prior grant to this same persona.
    pub(crate) fn switch_to(&mut self, id: &str) -> Result<PlaybackPermit, FloorError> {
        self.check_grant(id)?;
        Ok(self.issue_grant(id))
    }

    fn check_grant(&self, id: &str) -> Result<(), FloorError> {
        let participant = self.participants.get(id).ok_or(FloorError::NotJoined)?;
        if participant.role != Role::Persona {
            return Err(FloorError::WrongRole);
        }
        if participant.muted {
            return Err(FloorError::Muted);
        }
        if !self.talking_humans.is_empty() {
            return Err(FloorError::HumanSpeaking);
        }
        Ok(())
    }

    fn issue_grant(&mut self, id: &str) -> PlaybackPermit {
        let permit = PlaybackPermit {
            room: self.room,
            participant: id.to_string(),
            generation: self.next_generation(),
        };
        self.speaker = Some(permit.clone());
        permit
    }

    pub(crate) fn revoke(&mut self) {
        self.speaker = None;
    }

    fn revoke_if_speaker(&mut self, id: &str) {
        if self
            .speaker
            .as_ref()
            .is_some_and(|permit| permit.participant == id)
        {
            self.revoke();
        }
    }

    pub(crate) fn can_play(&self, permit: &PlaybackPermit) -> bool {
        self.speaker.as_ref() == Some(permit) && self.talking_humans.is_empty()
    }

    /// List current recipients of human speech. A persona does not need the
    /// speaking floor to hear a joined human.
    pub(crate) fn human_listeners(&self, permit: &InputPermit) -> Vec<String> {
        if !self.valid_human_input(permit) {
            return Vec::new();
        }
        self.listeners_except(&permit.participant)
    }

    /// Invoke only at committed playout, not on receipt of provider audio.
    /// Return no recipients for revoked audio, and never loop the source back.
    pub(crate) fn played_listeners(&self, permit: &PlaybackPermit) -> Vec<String> {
        if !self.can_play(permit) {
            return Vec::new();
        }
        self.listeners_except(&permit.participant)
    }

    fn listeners_except(&self, source: &str) -> Vec<String> {
        self.participants
            .iter()
            .filter(|(id, participant)| id.as_str() != source && participant.listening)
            .map(|(id, _)| id.clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn group() -> (VoiceFloor, InputPermit, InputPermit) {
        let mut room = VoiceFloor::default();
        let alex = room.join("alex", Role::Human, true).unwrap();
        let jamie = room.join("jamie", Role::Human, true).unwrap();
        room.join("lead", Role::Persona, true).unwrap();
        room.join("reviewer", Role::Persona, true).unwrap();
        (room, alex, jamie)
    }

    #[test]
    fn one_persona_speaks_but_all_joined_listeners_hear_without_self_echo() {
        let (mut room, alex, _) = group();
        assert_eq!(room.human_listeners(&alex), ["jamie", "lead", "reviewer"]);
        let lead = room.grant("lead").unwrap();
        assert_eq!(room.grant("reviewer"), Err(FloorError::FloorTaken));
        assert_eq!(room.played_listeners(&lead), ["alex", "jamie", "reviewer"]);
        room.set_listening("reviewer", false).unwrap();
        assert_eq!(room.played_listeners(&lead), ["alex", "jamie"]);
    }

    #[test]
    fn any_human_can_interrupt_and_overlapping_humans_block_new_grants() {
        let (mut room, alex, jamie) = group();
        let lead = room.grant("lead").unwrap();
        assert!(room.human_speaking(&alex, true));
        assert!(room.human_speaking(&jamie, true));
        assert!(!room.can_play(&lead));
        assert!(room.played_listeners(&lead).is_empty());
        assert!(room.human_speaking(&alex, false));
        assert_eq!(room.grant("reviewer"), Err(FloorError::HumanSpeaking));
        assert!(room.human_speaking(&jamie, false));
        assert!(room.grant("reviewer").is_ok());
        assert!(!room.can_play(&lead));
    }

    #[test]
    fn mute_leave_switch_and_takeover_invalidate_queued_media() {
        let (mut room, alex, _) = group();
        let lead = room.grant("lead").unwrap();
        let reviewer = room.switch_to("reviewer").unwrap();
        assert!(!room.can_play(&lead));
        assert!(room.can_play(&reviewer));
        room.set_muted("reviewer", true).unwrap();
        room.set_muted("reviewer", false).unwrap();
        assert!(!room.can_play(&reviewer));
        let newer = room.grant("reviewer").unwrap();
        room.leave("reviewer");
        assert!(!room.can_play(&newer));
        room.join("reviewer", Role::Persona, true).unwrap();
        assert!(!room.can_play(&newer));

        room.set_muted("alex", true).unwrap();
        room.set_muted("alex", false).unwrap();
        assert!(room.human_listeners(&alex).is_empty());
        let fresh = room.input_permit("alex").unwrap();
        assert!(!room.human_listeners(&fresh).is_empty());
        room.reset_transport("alex").unwrap();
        assert!(!room.human_speaking(&fresh, true));
        room.leave("alex");
        room.join("alex", Role::Human, true).unwrap();
        assert!(room.human_listeners(&fresh).is_empty());
    }

    #[test]
    fn permits_are_room_scoped_and_cannot_be_reused() {
        let (mut first, first_human, _) = group();
        let (mut second, _, _) = group();
        let first_voice = first.grant("lead").unwrap();
        let second_voice = second.grant("lead").unwrap();
        assert!(!second.can_play(&first_voice));
        assert!(second.human_listeners(&first_human).is_empty());
        second.revoke();
        assert!(!second.can_play(&second_voice));
        let replacement = second.grant("lead").unwrap();
        assert!(second.can_play(&replacement));
        assert!(!second.can_play(&second_voice));
    }
}
