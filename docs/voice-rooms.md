# Snippet voice rooms: Duplex 1 first

Direct, group, and Ambient all belong in the first integration release. The
current patch adds a disabled-by-default, foreground Passive Ambient input
prototype alongside the room control plane. It does not enable Active audio,
group media, desk handoffs, or recording. It is not a voice release.

## Product rules

- Direct: one human speaks with one voice persona, not its desk.
- Group: every joined persona can listen and propose to speak. Only one persona
  may play audio at a time; humans can always interrupt. Feed other personas
  only audio actually played, never their own audio or discarded replies.
- Ambient: a selected persona listens for permitted speech without a wake word,
  and may ignore, take a note, or request permission to record. Its logical
  lifetime is not tied to a paid provider socket.
- Passive/active is a separate control. Both can use live input and transient
  interpretation. Passive cannot get a playback permit; Active is eligible,
  but still has to earn the floor. Ambient defaults to passive; direct/group
  default to active.
- Desk sessions receive explicit handoffs and a call reference, never a raw
  transcript by default. Retained transcripts, retrieval ACLs, and recording
  consent are separate. Consent cannot authorize audio captured before approval.

## Provider and spending

Pin the first implementation to `gemini-live-duplex-1` on the Live
Interactions WebSocket, with provider storage disabled. No older Gemini model,
  GPT Live, STT/TTS fallback, or implicit provider switching in this release.
  The GPT provider enum is reserved on the wire but is not advertised or
  accepted by the current daemon.

Google does not document a Duplex generation-off setting for passive listening.
  Ask the model to remain silent but enforce that locally. Silencing playback is
  not a cost control by itself. Measure connected time
  including dialing and shutdown, across reconnects, per persona. During idle,
  do not send synthetic silence indefinitely to preserve a paid socket. Stop the
  socket when the idle deadline or hard allowance is reached. A new speech
  onset can wake an armed room if it still has an allowance; buffer only a small,
  consented pre-roll in memory while connecting. Measure clipped starts and
  accidental session churn before setting timeout defaults. During a short
  live turn, the documented silence frames may be necessary to maintain Duplex
  inference; account for them in the same cap. Show degraded status rather than
  silently reverting to a second protocol.
  [Google Live Interactions guide](https://aistudio.google.com/docs/live-api/live-interactions.md)

## Code boundaries and gates

1. **Current:** authenticated /voice/v1 control routes; typed Flutter client;
   room/floor/consent/budget policies; tested Duplex handshake/PCM code.
   `SNIPPET_VOICE_ROOMS=1` enables room metadata. To enable the experimental
   Passive input endpoint as well, start the daemon with
   `SNIPPET_VOICE_PASSIVE_INPUT=1` and set `SNIPPET_GEMINI_API_KEY` in the
   daemon environment using a secret manager. Do not put the key in Flutter,
   chat, the command history, or the repository. Restart the daemon after
   changing the startup environment. `passive_input_ready` advertises this
   explicit opt-in; global `media_ready` stays false. Only an open Passive
   Ambient room can accept the authenticated microphone socket. The capture
   lease is exclusive. Closing the room revokes it and the app must stop its
   local capture on socket end. No provider model audio, raw transcripts,
   or PCM recordings are returned or persisted by this feature.
2. **Media:** expand the prototype to authenticated, expiring per-participant media attachments.
   Connect the socket to a single Rust room actor with bounded queues and
   generation-aware input/output checks. Apply the idle/budget deadline even
   when no frames arrive. Hard stop atomically invalidates authority and drops
   the transport; then add the client capture/playback flow. Avoid persisting
   capture files or replaying pending audio across room or machine changes.
   Prove actual Duplex setup, barge-in and cleanup with synthetic sound before
   attempting a real mic.
3. **Concurrent vertical slices:** direct calls get an approved desk handoff;
   group calls get real human media and played-audio fanout to joined personas;
   Ambient gets the intent classifier, persona actions, and live but silent
   passive mode. All three must work before rollout. An explicit classifier
   decision and a room grant are required before an Active persona is audible.
4. **Records:** wire scoped call references and optional transcript lookup,
   recording approval bound to the human roster, content deletion, and
   idempotent desk handoffs. Keep provider transcripts transient until a
   retention policy explicitly permits save.
5. **Release:** run all three wired flows with Duplex on real devices; test mute,
   leave, privacy revocation, human barge-in, agent-group turn taking, silence
   cost, cold start, caps, and reconnect. Add GPT Live independently only when
   its actual voice behavior can satisfy the same room contract.

No GitHub pushes, live provider calls, mic sessions, or deployments are required
to run the current tests. The prototype must be verified with authorized hardware
and provider credentials before being treated as working in production.


## Legacy Ambient removal in this branch

The old Ambient PCM WebSocket, lease, streaming STT listener, segment upload and
automatic transcription replay are removed. The old capture entry points do not
fallback when Duplex is unavailable. The daemon does not restart unfinished
legacy capture jobs or send their contents to Lead on startup.

The archive and manual voice notes are separate: keep existing recorded files and
historical rows, allow authorized archive reads/deletion and retention changes,
and keep transcription for deliberately attached voice notes. This change does
not delete those records or migrate them into new desk conversations.

The semantic classifier is still part of the replacement design, but it is not
the old microphone pipeline. Feed it transient Duplex observations to decide
whether to ignore, take a note, hand off, or ask for recording approval. It is
not yet wired to the foreground Passive transport. Active and group media and
new recording capture are also not wired; these draft changes are for testing,
not production parity.
