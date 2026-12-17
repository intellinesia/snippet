//! Call records, transcript access, and audio recording are separate grants.
//! The room controller must supply authenticated actors, human presence, and
//! monotonically assigned capture sequences. This module never stores media.

use std::collections::BTreeSet;

/// The only call metadata the desk needs in its ordinary history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CallRecordRef {
    pub(super) call_id: String,
}

/// The controller resolves this identity from authentication, not from speech.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Reader {
    Human(String),
    Desk(String),
}

#[derive(Debug, Default)]
pub(super) enum TranscriptAccess {
    /// The default, including for Ambient observations.
    #[default]
    NotRetained,
    /// An explicit ACL for this record only, not an inherited group ACL.
    Retained {
        readers: BTreeSet<Reader>,
    },
    Deleted,
}

impl TranscriptAccess {
    pub(super) fn can_read(&self, actor: &Reader) -> bool {
        matches!(self, Self::Retained { readers } if readers.contains(actor))
    }

    /// Delete only the transcript authorization here. Actual deletion of the
    /// transcript and derivatives belongs to the call store.
    pub(super) fn mark_deleted(&mut self) {
        *self = Self::Deleted;
    }
}

/// Gives every proposal a unique identity within this room policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ConsentRequest {
    room_id: u128,
    generation: u64,
    request: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ConsentError {
    NoHumanParticipants,
    NotParticipant,
    StaleRequest,
    AlreadyRecording,
    SequenceExhausted,
}

#[derive(Debug, Default)]
enum Recording {
    #[default]
    Off,
    Waiting {
        request: ConsentRequest,
        approvals: BTreeSet<String>,
    },
    On {
        request: ConsentRequest,
        /// Frames captured on or before this sequence may never be persisted.
        exclusive_cutoff: u64,
    },
}

/// One instance per room, held by its authoritative controller.
#[derive(Debug)]
pub(super) struct RecordingPolicy {
    room_id: u128,
    generation: u64,
    human_roster: BTreeSet<String>,
    roster_valid: bool,
    next_request: u64,
    recording: Recording,
}

impl RecordingPolicy {
    /// Use the unique room UUID as a u128. A replacement room must not
    /// reuse a prior room's ID or inherit its grants.
    pub(super) fn new(room_id: u128) -> Self {
        Self {
            room_id,
            generation: 0,
            human_roster: BTreeSet::new(),
            roster_valid: false,
            next_request: 0,
            recording: Recording::Off,
        }
    }

    /// The room controller must advance the generation for each human
    /// join/leave or capture-authority change. Old snapshots never restore
    /// authority. A roster change without advancing the clock fails closed.
    pub(super) fn sync_roster(&mut self, generation: u64, humans: BTreeSet<String>) -> bool {
        if generation < self.generation {
            return false;
        }
        if generation == self.generation {
            if humans != self.human_roster {
                self.revoke();
                self.roster_valid = false;
                return false;
            }
            return self.roster_valid;
        }
        self.recording = Recording::Off;
        self.generation = generation;
        self.human_roster = humans;
        self.roster_valid = true;
        true
    }

    /// A persona may request consent, but cannot approve on a human's behalf.
    /// Concurrent requests share one pending request and its approvals.
    pub(super) fn request(&mut self) -> Result<ConsentRequest, ConsentError> {
        if !self.roster_valid || self.human_roster.is_empty() {
            return Err(ConsentError::NoHumanParticipants);
        }
        match &self.recording {
            Recording::Waiting { request, .. } => return Ok(*request),
            Recording::On { .. } => return Err(ConsentError::AlreadyRecording),
            Recording::Off => {}
        }
        self.next_request = self
            .next_request
            .checked_add(1)
            .ok_or(ConsentError::SequenceExhausted)?;
        let request = ConsentRequest {
            room_id: self.room_id,
            generation: self.generation,
            request: self.next_request,
        };
        self.recording = Recording::Waiting {
            request,
            approvals: BTreeSet::new(),
        };
        Ok(request)
    }

    /// `current_capture_sequence` must be sampled from the room controller at
    /// the final approval, including any locally buffered pre-roll frames.
    pub(super) fn approve(
        &mut self,
        request: ConsentRequest,
        actor: &Reader,
        current_capture_sequence: u64,
    ) -> Result<bool, ConsentError> {
        let Reader::Human(actor) = actor else {
            return Err(ConsentError::NotParticipant);
        };
        if !self.human_roster.contains(actor) {
            return Err(ConsentError::NotParticipant);
        }
        let Recording::Waiting {
            request: pending,
            approvals,
        } = &mut self.recording
        else {
            return Err(ConsentError::StaleRequest);
        };
        if *pending != request {
            return Err(ConsentError::StaleRequest);
        }
        approvals.insert(actor.to_owned());
        if approvals.len() != self.human_roster.len() {
            return Ok(false);
        }
        self.recording = Recording::On {
            request,
            exclusive_cutoff: current_capture_sequence,
        };
        Ok(true)
    }

    /// A decline, manual stop, or authority loss discards the entire grant.
    /// The controller enforces who may call this and cuts the writer off.
    pub(super) fn revoke(&mut self) {
        self.recording = Recording::Off;
    }

    /// Check immediately before each write, not only when opening the writer.
    pub(super) fn permits_audio(
        &self,
        request: ConsentRequest,
        capture_generation: u64,
        capture_sequence: u64,
    ) -> bool {
        matches!(
            self.recording,
            Recording::On { request: active, exclusive_cutoff }
                if request == active && capture_generation == active.generation
                    && capture_sequence > exclusive_cutoff
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roster(ids: &[&str]) -> BTreeSet<String> {
        ids.iter().map(|id| (*id).to_owned()).collect()
    }

    fn human(id: &str) -> Reader {
        Reader::Human(id.into())
    }

    #[test]
    fn room_metadata_does_not_grant_transcript_access() {
        let call = CallRecordRef {
            call_id: "call-1".into(),
        };
        let lead = Reader::Desk("lead".into());
        let user = Reader::Human("user".into());
        assert_eq!(call.call_id, "call-1");
        assert!(!TranscriptAccess::default().can_read(&lead));
        let mut transcript = TranscriptAccess::Retained {
            readers: BTreeSet::from([lead.clone()]),
        };
        assert!(transcript.can_read(&lead));
        assert!(!transcript.can_read(&user));
        assert!(!transcript.can_read(&Reader::Desk("other".into())));
        transcript.mark_deleted();
        assert!(!transcript.can_read(&lead));
    }

    #[test]
    fn unanimous_human_approval_is_prospective_and_single_use() {
        let mut policy = RecordingPolicy::new(1);
        assert_eq!(policy.request(), Err(ConsentError::NoHumanParticipants));
        assert!(policy.sync_roster(1, roster(&["alice", "bob"])));
        let request = policy.request().unwrap();
        assert!(!policy.permits_audio(request, 1, 100));
        assert_eq!(
            policy.approve(request, &Reader::Desk("alice".into()), 5),
            Err(ConsentError::NotParticipant)
        );
        assert_eq!(policy.approve(request, &human("alice"), 8), Ok(false));
        assert_eq!(policy.approve(request, &human("alice"), 10), Ok(false));
        assert_eq!(policy.request(), Ok(request));
        assert_eq!(policy.approve(request, &human("bob"), 19), Ok(true));
        assert!(!policy.permits_audio(request, 1, 18));
        assert!(!policy.permits_audio(request, 1, 19));
        assert!(policy.permits_audio(request, 1, 20));
        assert!(!policy.permits_audio(request, 0, 21));
        assert_eq!(
            policy.approve(request, &human("bob"), 20),
            Err(ConsentError::StaleRequest)
        );
    }

    #[test]
    fn roster_generation_and_manual_stop_invalidate_old_authority() {
        let mut policy = RecordingPolicy::new(1);
        policy.sync_roster(1, roster(&["alice"]));
        let first = policy.request().unwrap();
        assert_eq!(policy.approve(first, &human("alice"), 2), Ok(true));
        policy.sync_roster(1, roster(&["alice"]));
        assert!(policy.permits_audio(first, 1, 3));
        assert!(!policy.sync_roster(1, roster(&["alice", "bob"])));
        assert!(!policy.sync_roster(1, roster(&["alice"])));
        assert_eq!(policy.request(), Err(ConsentError::NoHumanParticipants));
        assert!(policy.sync_roster(2, roster(&["alice", "bob"])));
        assert!(!policy.permits_audio(first, 1, 4));
        let second = policy.request().unwrap();
        assert_eq!(policy.approve(second, &human("alice"), 5), Ok(false));
        policy.sync_roster(3, roster(&["alice", "bob"]));
        assert!(!policy.sync_roster(1, roster(&["alice"])));
        assert_eq!(
            policy.approve(second, &human("bob"), 6),
            Err(ConsentError::StaleRequest)
        );
        let third = policy.request().unwrap();
        assert_eq!(policy.approve(third, &human("alice"), 7), Ok(false));
        assert_eq!(policy.approve(third, &human("bob"), 8), Ok(true));
        policy.revoke();
        assert!(!policy.permits_audio(third, 3, 9));
        assert_ne!(policy.request().unwrap(), third);
    }

    #[test]
    fn consent_requests_cannot_cross_rooms() {
        let mut a = RecordingPolicy::new(1);
        let mut b = RecordingPolicy::new(2);
        a.sync_roster(1, roster(&["alice"]));
        b.sync_roster(1, roster(&["alice"]));
        let a_request = a.request().unwrap();
        let b_request = b.request().unwrap();
        assert_eq!(
            b.approve(a_request, &human("alice"), 2),
            Err(ConsentError::StaleRequest)
        );
        assert_eq!(b.approve(b_request, &human("alice"), 2), Ok(true));
        assert!(!b.permits_audio(a_request, 1, 3));
    }
}
