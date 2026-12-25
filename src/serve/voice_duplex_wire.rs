//! Gemini Live Interactions (Duplex 1) wire and server-side WebSocket.
//! See https://aistudio.google.com/docs/live-api/live-interactions.md.
//! The caller owns consent, spending limits, playout authority, and real-time pacing.
//! Never keep this socket alive with synthetic silence after the room has gone idle.

use std::time::Duration;

use super::voice_duplex_budget::DuplexMode;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{
        Message, client::IntoClientRequest, http::HeaderValue, protocol::WebSocketConfig,
    },
};

pub(super) const MODEL: &str = "gemini-live-duplex-1";
pub(super) const ENDPOINT: &str =
    "wss://generativelanguage.googleapis.com/v1beta/interactions/live";
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(12);
const SEND_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_WIRE_BYTES: usize = 256 * 1024;
const MAX_INPUT_PCM: usize = 16_000; // 500ms mono PCM16 at 16kHz.
const MAX_OUTPUT_PCM: usize = 96_000; // Bound any single provider delta to 2s.
const MAX_TRANSCRIPT: usize = 8 * 1024;
pub(super) const MAX_PROPOSAL_NOTE: usize = 240;
pub(super) const PROPOSAL_TOOL: &str = "propose_observation";

#[derive(Debug, PartialEq, Eq)]
pub(super) struct ProposalCall {
    pub(super) id: String,
    name: String,
    pub(super) note: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Event {
    Created,
    Audio {
        stream_id: String,
        pcm: Vec<u8>,
    },
    AudioStopped(String),
    Transcript {
        from_user: bool,
        final_text: bool,
        text: String,
    },
    Idle,
    Proposal(ProposalCall),
    Reconnect,
    Closed,
    ProviderError,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Error {
    Configuration,
    Transport,
    Timeout,
    InvalidFrame,
    InvalidAudio,
    NotReady,
    ProviderRejected,
}

fn create(instructions: &str, mode: DuplexMode, proposals: bool) -> Value {
    // Duplex does not expose an output-off switch. Minimize unwanted generation
    // on a best-effort basis; MediaPolicy, not this prompt, enforces silence.
    let boundary = match mode {
        DuplexMode::Passive => {
            "This is a passive listening session. Do not speak, acknowledge, narrate, or read thoughts aloud. Remain silent even if directly addressed."
        }
        DuplexMode::Active => {
            "This is an active voice session. Be concise and speak only when it is useful and your turn."
        }
    };
    let instructions = format!("{instructions}\n\n{boundary}");
    let mut value = json!({
        "event_type":"interaction.create",
        "model":MODEL,
        "store":false,
        "system_instruction":instructions,
        "generation_config":{"audio_config":{"input_stream":"audio/pcm;rate=16000"}},
    });
    if proposals && mode == DuplexMode::Passive {
        value["tools"] = json!([{
            "type": "function",
            "name": PROPOSAL_TOOL,
            "description": "Silently propose one short paraphrased note about a clear, useful commitment, deadline, or decision. This only previews a draft and takes no action.",
            "parameters": {
                "type": "object",
                "properties": {
                    "note": {"type": "string", "description": "One sentence, at most 240 characters. Omit private details and quotes."}
                },
                "required": ["note"]
            }
        }]);
    }
    value
}

fn proposal_call(v: &Value) -> Option<ProposalCall> {
    let id = v.get("call_id")?.as_str()?;
    let name = v.get("name")?.as_str()?;
    // Provider call IDs are opaque. Bound them without assuming a prefix or
    // excluding punctuation such as base64 padding.
    let identifier =
        |s: &str| !s.is_empty() && s.len() <= 256 && s.bytes().all(|c| c.is_ascii_graphic());
    if !identifier(id) || !identifier(name) {
        return None;
    }
    let note = (name == PROPOSAL_TOOL)
        .then(|| v.get("arguments")?.as_object())
        .flatten()
        .filter(|object| object.len() == 1)
        .and_then(|object| object.get("note")?.as_str())
        .filter(|text| text.len() <= MAX_PROPOSAL_NOTE * 4)
        .map(str::trim)
        .filter(|text| {
            !text.is_empty()
                && text.chars().count() <= MAX_PROPOSAL_NOTE
                && !text.chars().any(|c| {
                    c.is_control() || matches!(c, '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
                })
        })
        .map(str::to_owned);
    Some(ProposalCall {
        id: id.into(),
        name: name.into(),
        note,
    })
}

fn proposal_result(call: &ProposalCall) -> Value {
    // No conversation data or authority goes into provider results. The Live
    // Interactions API uses an object, not a text conversation turn.
    let (error, message) = if call.note.is_some() {
        (
            false,
            "Processed silently for preview only. No action taken.",
        )
    } else {
        (true, "Invalid proposal. No action taken.")
    };
    json!({
        "event_type": "function_result",
        "call_id": call.id,
        "name": call.name,
        "is_error": error,
        "result": {"status": message}
    })
}

fn append_pcm(pcm: &[u8]) -> Result<Value, Error> {
    validate_pcm(pcm, MAX_INPUT_PCM)?;
    Ok(json!({"event_type":"input.audio.append","data":STANDARD.encode(pcm)}))
}

fn validate_pcm(pcm: &[u8], max: usize) -> Result<(), Error> {
    if pcm.is_empty() || !pcm.len().is_multiple_of(2) || pcm.len() > max {
        return Err(Error::InvalidAudio);
    }
    Ok(())
}

fn decode(text: &str, mode: DuplexMode) -> Result<Option<Event>, Error> {
    if text.len() > MAX_WIRE_BYTES {
        return Err(Error::InvalidFrame);
    }
    let v: Value = serde_json::from_str(text).map_err(|_| Error::InvalidFrame)?;
    let stream = || {
        v.get("stream_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty() && s.len() <= 128)
            .map(str::to_owned)
            .ok_or(Error::InvalidFrame)
    };
    let kind = v.get("event_type").and_then(Value::as_str);
    // Duplex can generate audio even when instructed not to. Passive must not
    // decode, buffer, or forward it, or mistake its transcription for room speech.
    if mode == DuplexMode::Passive
        && (matches!(
            kind,
            Some("output.audio.start" | "output.audio.append" | "output.audio.stop")
        ) || (kind == Some("output.transcript.delta")
            && v.get("source").and_then(Value::as_str) != Some("user")))
    {
        return Ok(None);
    }
    let event = match kind {
        Some("interaction.created") => {
            if !v
                .get("interaction_id")
                .and_then(Value::as_str)
                .is_some_and(|id| !id.is_empty())
            {
                return Err(Error::InvalidFrame);
            }
            Event::Created
        }
        Some("output.audio.append") => {
            if v.get("mime_type")
                .and_then(Value::as_str)
                .is_some_and(|mime| !matches!(mime, "audio/pcm" | "audio/pcm;rate=24000"))
            {
                return Err(Error::InvalidAudio);
            }
            let data = v
                .get("data")
                .and_then(Value::as_str)
                .ok_or(Error::InvalidAudio)?;
            if data.len() > MAX_OUTPUT_PCM.div_ceil(3) * 4 {
                return Err(Error::InvalidAudio);
            }
            let pcm = STANDARD.decode(data).map_err(|_| Error::InvalidAudio)?;
            validate_pcm(&pcm, MAX_OUTPUT_PCM)?;
            Event::Audio {
                stream_id: stream()?,
                pcm,
            }
        }
        Some("output.audio.stop") => Event::AudioStopped(stream()?),
        Some("output.transcript.delta") => {
            let Some(source @ ("user" | "model")) = v.get("source").and_then(Value::as_str) else {
                return Ok(None);
            };
            let Some(kind @ ("interim" | "final")) =
                v.get("transcription_type").and_then(Value::as_str)
            else {
                return Ok(None);
            };
            let Some(text) = v
                .get("text")
                .and_then(Value::as_str)
                .filter(|s| s.len() <= MAX_TRANSCRIPT)
            else {
                return Ok(None);
            };
            Event::Transcript {
                from_user: source == "user",
                final_text: kind == "final",
                text: text.into(),
            }
        }
        Some("function_call") if mode == DuplexMode::Passive => {
            let Some(call) = proposal_call(&v) else {
                return Ok(None);
            };
            Event::Proposal(call)
        }
        Some("interaction.status_update") => match v.get("status").and_then(Value::as_str) {
            Some("idle") => Event::Idle,
            Some("failed") => Event::ProviderError,
            Some("completed" | "cancelled") => Event::Closed,
            _ => return Ok(None),
        },
        Some("interaction.requires_reconnection") => Event::Reconnect,
        Some("interaction.completed" | "interaction.cancelled") => Event::Closed,
        Some("error") => Event::ProviderError,
        // Duplex intentionally does not emit output.interrupted. Unknown events imply no grant.
        _ => return Ok(None),
    };
    Ok(Some(event))
}

/// Not exposed to the app until a room controller can enforce input and output
/// permits for every frame. No implicit reconnect or buffered replay.
pub(super) struct DuplexSocket<S = MaybeTlsStream<TcpStream>> {
    ws: WebSocketStream<S>,
    mode: DuplexMode,
    proposals: bool,
}

impl DuplexSocket {
    pub(super) async fn connect(
        api_key: &str,
        instructions: &str,
        mode: DuplexMode,
        proposals: bool,
        endpoint: &str,
    ) -> Result<Self, Error> {
        if api_key.trim().is_empty() || instructions.len() > 16 * 1024 {
            return Err(Error::Configuration);
        }
        let mut request = endpoint
            .into_client_request()
            .map_err(|_| Error::Configuration)?;
        let mut key = HeaderValue::from_str(api_key).map_err(|_| Error::Configuration)?;
        key.set_sensitive(true);
        request.headers_mut().insert("x-goog-api-key", key);
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_WIRE_BYTES))
            .max_frame_size(Some(MAX_WIRE_BYTES));
        let (ws, _) = timeout(
            HANDSHAKE_TIMEOUT,
            connect_async_with_config(request, Some(config), false),
        )
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(|_| Error::Transport)?;
        Self::start(ws, instructions, mode, proposals).await
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> DuplexSocket<S> {
    async fn start(
        ws: WebSocketStream<S>,
        instructions: &str,
        mode: DuplexMode,
        proposals: bool,
    ) -> Result<Self, Error> {
        let mut socket = Self {
            ws,
            mode,
            proposals,
        };
        socket
            .send_message(create(instructions, mode, proposals))
            .await?;
        let event = timeout(HANDSHAKE_TIMEOUT, socket.next_event())
            .await
            .map_err(|_| Error::Timeout)??;
        match event {
            Event::Created => Ok(socket),
            Event::ProviderError | Event::Closed => Err(Error::ProviderRejected),
            _ => Err(Error::NotReady),
        }
    }

    async fn send_message(&mut self, value: Value) -> Result<(), Error> {
        timeout(
            SEND_TIMEOUT,
            self.ws.send(Message::Text(value.to_string().into())),
        )
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(|_| Error::Transport)
    }

    pub(super) async fn send_pcm(&mut self, pcm: &[u8]) -> Result<(), Error> {
        self.send_message(append_pcm(pcm)?).await
    }

    pub(super) async fn acknowledge_proposal(&mut self, call: &ProposalCall) -> Result<(), Error> {
        self.send_message(proposal_result(call)).await
    }

    pub(super) async fn next_event(&mut self) -> Result<Event, Error> {
        while let Some(message) = self.ws.next().await {
            match message.map_err(|_| Error::Transport)? {
                Message::Text(text) => {
                    if let Some(event) = decode(&text, self.mode)? {
                        if self.proposals || !matches!(event, Event::Proposal(_)) {
                            return Ok(event);
                        }
                    }
                }
                Message::Close(_) => return Ok(Event::Closed),
                _ => {}
            }
            // Don't let a flood of ignored frames hold the room actor's poll.
            tokio::task::yield_now().await;
        }
        Ok(Event::Closed)
    }

    /// Stop accepting capture before calling this. On timeout or error the socket
    /// is still dropped. A privacy revoke can instead drop it immediately.
    pub(super) async fn complete(mut self) -> Result<(), Error> {
        self.send_message(json!({"event_type":"interaction.complete"}))
            .await?;
        timeout(SEND_TIMEOUT, async {
            loop {
                match self.next_event().await? {
                    Event::Closed => return Ok(()),
                    Event::ProviderError => return Err(Error::ProviderRejected),
                    _ => {}
                }
            }
        })
        .await
        .map_err(|_| Error::Timeout)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn socket_creates_sends_reads_and_completes_against_a_fake_provider() {
        use tokio_tungstenite::tungstenite::protocol::Role;
        let (client, server) = tokio::io::duplex(4096);
        let client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let mut server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let fake = tokio::spawn(async move {
            let start = server.next().await.unwrap().unwrap();
            let start: Value = serde_json::from_str(start.to_text().unwrap()).unwrap();
            assert_eq!(start["model"], MODEL);
            assert_eq!(start["store"], false);
            server
                .send(Message::Text(
                    json!({
                        "event_type": "interaction.created", "interaction_id": "fixture"
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
            let input = server.next().await.unwrap().unwrap();
            let input: Value = serde_json::from_str(input.to_text().unwrap()).unwrap();
            assert_eq!(
                input,
                json!({"event_type":"input.audio.append","data":"AAABAA=="})
            );
            server
                .send(Message::Text(
                    json!({
                        "event_type":"output.audio.append","stream_id":"s1","data":"AAABAA=="
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
            let close = server.next().await.unwrap().unwrap();
            let close: Value = serde_json::from_str(close.to_text().unwrap()).unwrap();
            assert_eq!(close["event_type"], "interaction.complete");
            server
                .send(Message::Text(
                    json!({
                        "event_type":"interaction.completed"
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
        });
        let mut socket = DuplexSocket::start(client, "Speak briefly.", DuplexMode::Active, false)
            .await
            .unwrap();
        socket.send_pcm(&[0, 0, 1, 0]).await.unwrap();
        assert_eq!(
            socket.next_event().await,
            Ok(Event::Audio {
                stream_id: "s1".into(),
                pcm: vec![0, 0, 1, 0]
            })
        );
        socket.complete().await.unwrap();
        fake.await.unwrap();
    }

    #[test]
    fn selects_duplex_and_disables_provider_storage() {
        let start = create("Brief.", DuplexMode::Passive, false);
        assert!(
            start["system_instruction"]
                .as_str()
                .unwrap()
                .contains("Do not speak")
        );
        assert!(start.get("response_modalities").is_none());
        assert_eq!(start["store"], false);
        assert_eq!(start["model"], MODEL);
        assert_eq!(
            append_pcm(&[0, 0, 1, 0]),
            Ok(json!({
                "event_type":"input.audio.append","data":"AAABAA=="
            }))
        );
        assert_eq!(append_pcm(&[0]), Err(Error::InvalidAudio));
        assert_eq!(
            append_pcm(&vec![0; MAX_INPUT_PCM + 2]),
            Err(Error::InvalidAudio)
        );
    }

    #[test]
    fn preserves_stream_ordering_without_inventing_interrupted_event() {
        assert_eq!(
            decode(
                r#"{"event_type":"interaction.created","interaction_id":"abc"}"#,
                DuplexMode::Active
            ),
            Ok(Some(Event::Created))
        );
        assert_eq!(
            decode(
                r#"{"event_type":"output.audio.append","stream_id":"a","mime_type":"audio/pcm;rate=24000","data":"AAABAA=="}"#,
                DuplexMode::Active
            ),
            Ok(Some(Event::Audio {
                stream_id: "a".into(),
                pcm: vec![0, 0, 1, 0]
            }))
        );
        assert_eq!(
            decode(
                r#"{"event_type":"output.audio.stop","stream_id":"a"}"#,
                DuplexMode::Active
            ),
            Ok(Some(Event::AudioStopped("a".into())))
        );
        assert_eq!(
            decode(
                r#"{"event_type":"interaction.status_update","status":"idle"}"#,
                DuplexMode::Active
            ),
            Ok(Some(Event::Idle))
        );
        assert_eq!(
            decode(r#"{"event_type":"output.interrupted"}"#, DuplexMode::Active),
            Ok(None)
        );
    }

    #[test]
    fn passive_discards_model_audio_and_captions_but_keeps_user_speech() {
        let mode = DuplexMode::Passive;
        let audio = r#"{"event_type":"output.audio.append","stream_id":"a","data":"AAABAA=="}"#;
        let model = r#"{"event_type":"output.transcript.delta","source":"model","transcription_type":"final","text":"not played"}"#;
        let user = r#"{"event_type":"output.transcript.delta","source":"user","transcription_type":"final","text":"a note"}"#;
        assert_eq!(decode(audio, mode), Ok(None));
        assert_eq!(decode(model, mode), Ok(None));
        assert_eq!(
            decode(user, mode),
            Ok(Some(Event::Transcript {
                from_user: true,
                final_text: true,
                text: "a note".into(),
            }))
        );
    }

    #[test]
    fn transient_transcript_is_distinct_from_audio_and_can_be_discarded() {
        let v = r#"{"event_type":"output.transcript.delta","source":"user","transcription_type":"final","text":"a note"}"#;
        assert_eq!(
            decode(v, DuplexMode::Active),
            Ok(Some(Event::Transcript {
                from_user: true,
                final_text: true,
                text: "a note".into()
            }))
        );
        assert_eq!(
            decode(
                r#"{"event_type":"interaction.requires_reconnection"}"#,
                DuplexMode::Active
            ),
            Ok(Some(Event::Reconnect))
        );
    }
}
