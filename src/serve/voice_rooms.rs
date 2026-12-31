//! Opt-in control plane for direct, group and Ambient voice rooms.
//! Passive Ambient input is separately opt-in. No recording or active playout.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::ws::{Message, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use uuid::Uuid;

use super::{Shared, api_error};

const MAX_ROOMS: usize = 256;
const OPEN_IDLE_LIMIT: Duration = Duration::from_secs(30 * 60);
// A lost room-create response must not block a fresh Passive attempt for half an hour.
const PASSIVE_ATTACH_TTL: Duration = Duration::from_secs(30);
const CLOSED_LIMIT: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Mode {
    Direct,
    Group,
    Ambient,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Provider {
    GeminiLive,
    GptLive,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum SpeechMode {
    Passive,
    Active,
}

impl SpeechMode {
    fn default_for(mode: Mode) -> Self {
        match mode {
            Mode::Ambient => Self::Passive,
            Mode::Direct | Mode::Group => Self::Active,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenRequest {
    mode: Mode,
    provider: Provider,
    speech_mode: Option<SpeechMode>,
    target_agent: Option<String>,
    group_id: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum RoomState {
    Open,
    Closed,
}

#[derive(Debug, Clone, Serialize)]
struct RoomView {
    id: String,
    mode: Mode,
    provider: Provider,
    speech_mode: SpeechMode,
    target_agent: Option<String>,
    group_id: Option<String>,
    state: RoomState,
    media_ready: bool,
}

struct Entry {
    view: RoomView,
    updated_at: Instant,
    input_revoke: Option<watch::Sender<bool>>,
}

#[derive(Default)]
struct Registry {
    entries: HashMap<String, Entry>,
}

#[derive(Clone)]
struct Control {
    enabled: bool,
    /// Passive input was asked for at startup, whether or not a key was found.
    passive_input: bool,
    passive_api_key: Option<Arc<str>>,
    passive_proposals: bool,
    registry: Arc<Mutex<Registry>>,
}

#[derive(Serialize)]
struct Capabilities {
    enabled: bool,
    media_ready: bool,
    passive_input_ready: bool,
    passive_proposals_ready: bool,
    /// Why passive input is off, for a client that has to say so.
    passive_input_reason: Option<&'static str>,
    modes: [Mode; 3],
    providers: [Provider; 1],
    gemini_model: &'static str,
}

type Failure = (StatusCode, &'static str);

pub(super) fn router() -> Router<Shared> {
    let enabled = std::env::var("SNIPPET_VOICE_ROOMS").as_deref() == Ok("1");
    let passive_input =
        enabled && std::env::var("SNIPPET_VOICE_PASSIVE_INPUT").as_deref() == Ok("1");
    let passive_api_key = passive_input
        .then(|| std::env::var("SNIPPET_GEMINI_API_KEY").ok())
        .flatten()
        .filter(|key| !key.trim().is_empty())
        .map(|key| Arc::<str>::from(key.trim()));
    let passive_proposals = std::env::var("SNIPPET_VOICE_PASSIVE_PROPOSALS").as_deref() == Ok("1");
    router_with_config(enabled, passive_input, passive_api_key, passive_proposals)
}

#[cfg(test)]
fn router_with_flag(enabled: bool) -> Router<Shared> {
    router_with_config(enabled, false, None, false)
}

fn router_with_config(
    enabled: bool,
    passive_input: bool,
    passive_api_key: Option<Arc<str>>,
    passive_proposals: bool,
) -> Router<Shared> {
    Router::new()
        .route("/voice/v1/capabilities", get(capabilities))
        .route("/voice/v1/rooms", post(open_room))
        .route("/voice/v1/rooms/{id}", get(get_room))
        .route("/voice/v1/rooms/{id}/close", post(close_room))
        .route("/voice/v1/rooms/{id}/passive-audio", get(passive_audio))
        .layer(Extension(Control {
            enabled,
            passive_input,
            passive_api_key,
            passive_proposals,
            registry: Default::default(),
        }))
}

async fn capabilities(Extension(control): Extension<Control>) -> Json<Capabilities> {
    Json(Capabilities {
        enabled: control.enabled,
        media_ready: false,
        passive_input_ready: control.enabled && control.passive_api_key.is_some(),
        passive_proposals_ready: control.enabled
            && control.passive_api_key.is_some()
            && control.passive_proposals,
        passive_input_reason: if !control.enabled || !control.passive_input {
            Some("off")
        } else if control.passive_api_key.is_none() {
            Some("needs_key")
        } else {
            None
        },
        modes: [Mode::Direct, Mode::Group, Mode::Ambient],
        providers: [Provider::GeminiLive],
        gemini_model: super::voice_duplex_wire::MODEL,
    })
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
}

impl OpenRequest {
    fn validate_shape(&self) -> Result<(), Failure> {
        let target = self.target_agent.as_deref();
        let group = self.group_id.as_deref();
        let valid = match self.mode {
            Mode::Direct | Mode::Ambient => group.is_none() && target.is_some_and(valid_id),
            Mode::Group => {
                target.is_none()
                    && group.is_some_and(|id| {
                        id.strip_prefix("group:")
                            .is_some_and(|id| Uuid::parse_str(id).is_ok())
                    })
            }
        };
        if !valid {
            return Err((
                StatusCode::BAD_REQUEST,
                "direct and ambient require target_agent; group requires group_id",
            ));
        }
        Ok(())
    }
}

fn group_available(d: &Shared, id: &str) -> Result<(), Failure> {
    match d.store.get_group(id) {
        Ok(Some(group)) if group.archived_at.is_none() => Ok(()),
        Ok(_) => Err((StatusCode::NOT_FOUND, "group is not available")),
        Err(_) => Err((StatusCode::INTERNAL_SERVER_ERROR, "could not check group")),
    }
}

fn scope_available(
    d: &Shared,
    target_agent: Option<&str>,
    group_id: Option<&str>,
) -> Result<(), Failure> {
    if let Some(id) = group_id {
        return group_available(d, id);
    }
    if let Some(id) = target_agent {
        if id == crate::lead::SESSION_ID {
            return Ok(());
        }
        return match d.store.get_agent(id) {
            Ok(Some(_)) => Ok(()),
            Ok(None) => Err((StatusCode::NOT_FOUND, "agent is not available")),
            Err(_) => Err((StatusCode::INTERNAL_SERVER_ERROR, "could not check agent")),
        };
    }
    Err((StatusCode::BAD_REQUEST, "room has no scope"))
}

impl Registry {
    fn prune(&mut self, now: Instant) {
        self.entries.retain(|_, entry| {
            let limit = match entry.view.state {
                RoomState::Open
                    if allows_passive_input(&entry.view) && entry.input_revoke.is_none() =>
                {
                    PASSIVE_ATTACH_TTL
                }
                RoomState::Open => OPEN_IDLE_LIMIT,
                RoomState::Closed => CLOSED_LIMIT,
            };
            entry.input_revoke.is_some() || now.saturating_duration_since(entry.updated_at) < limit
        });
    }

    fn open(&mut self, request: OpenRequest, now: Instant) -> Result<RoomView, Failure> {
        self.prune(now);
        if self.entries.values().any(|entry| {
            let view = &entry.view;
            (view.state == RoomState::Open || entry.input_revoke.is_some())
                && match request.mode {
                    Mode::Group => view.group_id == request.group_id,
                    Mode::Ambient => view.mode == Mode::Ambient,
                    Mode::Direct => false,
                }
        }) {
            return Err((StatusCode::CONFLICT, "a room of this scope is already open"));
        }
        if self.entries.len() >= MAX_ROOMS {
            return Err((StatusCode::TOO_MANY_REQUESTS, "voice room limit reached"));
        }
        let view = RoomView {
            id: Uuid::new_v4().to_string(),
            mode: request.mode,
            provider: request.provider,
            speech_mode: request
                .speech_mode
                .unwrap_or_else(|| SpeechMode::default_for(request.mode)),
            target_agent: request.target_agent,
            group_id: request.group_id,
            state: RoomState::Open,
            media_ready: false,
        };
        self.entries.insert(
            view.id.clone(),
            Entry {
                view: view.clone(),
                updated_at: now,
                input_revoke: None,
            },
        );
        Ok(view)
    }

    fn read(&mut self, id: &str, now: Instant) -> Option<RoomView> {
        self.prune(now);
        self.entries.get(id).map(|entry| entry.view.clone())
    }

    fn close(&mut self, id: &str, now: Instant) -> Option<RoomView> {
        self.prune(now);
        let entry = self.entries.get_mut(id)?;
        if entry.view.state == RoomState::Open {
            entry.view.state = RoomState::Closed;
            entry.updated_at = now;
            if let Some(revoke) = &entry.input_revoke {
                revoke.send_replace(true);
            }
        }
        Some(entry.view.clone())
    }
}

impl Registry {
    fn attach_passive(&mut self, id: &str, now: Instant) -> Result<watch::Receiver<bool>, Failure> {
        self.prune(now);
        let entry = self
            .entries
            .get_mut(id)
            .ok_or((StatusCode::NOT_FOUND, "no such voice room"))?;
        if !allows_passive_input(&entry.view) {
            return Err((
                StatusCode::CONFLICT,
                "room does not accept Passive Ambient input",
            ));
        }
        if entry.input_revoke.is_some() {
            return Err((StatusCode::CONFLICT, "an input is already attached"));
        }
        let (revoke, rx) = watch::channel(false);
        entry.input_revoke = Some(revoke);
        Ok(rx)
    }
}

fn allows_passive_input(room: &RoomView) -> bool {
    room.state == RoomState::Open
        && room.mode == Mode::Ambient
        && room.speech_mode == SpeechMode::Passive
        && room.provider == Provider::GeminiLive
}

struct InputLease {
    registry: Arc<Mutex<Registry>>,
    room_id: String,
}

impl Drop for InputLease {
    fn drop(&mut self) {
        if let Ok(mut registry) = self.registry.lock() {
            registry.close(&self.room_id, Instant::now());
            if let Some(entry) = registry.entries.get_mut(&self.room_id) {
                entry.input_revoke = None;
            }
        }
    }
}

async fn passive_audio(
    State(d): State<Shared>,
    Extension(control): Extension<Control>,
    Path(id): Path<String>,
    ws: WebSocketUpgrade,
) -> Response {
    if !control.enabled {
        return api_error(StatusCode::NOT_FOUND, "voice rooms are disabled");
    }
    let Some(api_key) = control.passive_api_key.clone() else {
        return api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Passive input is not configured",
        );
    };
    let Some(view) = control.registry.lock().unwrap().read(&id, Instant::now()) else {
        return api_error(StatusCode::NOT_FOUND, "no such voice room");
    };
    if !allows_passive_input(&view) {
        return api_error(
            StatusCode::CONFLICT,
            "room does not accept Passive Ambient input",
        );
    }
    if let Err((status, message)) =
        scope_available(&d, view.target_agent.as_deref(), view.group_id.as_deref())
    {
        return api_error(status, message);
    }
    ws.max_frame_size(3200)
        .max_message_size(3200)
        .on_upgrade(move |mut socket| async move {
            let attached = control
                .registry
                .lock()
                .unwrap()
                .attach_passive(&id, Instant::now());
            let Ok(revoked) = attached else {
                let end = serde_json::json!({"type":"ended", "reason":"input_unavailable"});
                let _ = tokio::time::timeout(
                    Duration::from_secs(1),
                    socket.send(Message::Text(end.to_string().into())),
                )
                .await;
                return;
            };
            let _lease = InputLease {
                registry: control.registry.clone(),
                room_id: id.clone(),
            };
            let scope = async {
                // Recheck immediately after upgrade, then periodically so an
                // agent removed while listening cannot retain the mic lease.
                let mut ticker = tokio::time::interval(Duration::from_secs(3));
                loop {
                    ticker.tick().await;
                    if scope_available(&d, view.target_agent.as_deref(), None).is_err() {
                        control.registry.lock().unwrap().close(&id, Instant::now());
                        break;
                    }
                }
            };
            // On scope loss, let the actor observe revocation, drop its
            // provider, and send the same safe ended status as explicit stop.
            let actor = super::voice_passive_input::run(
                socket,
                api_key,
                revoked,
                control.passive_proposals,
            );
            tokio::pin!(actor);
            tokio::select! {
                biased;
                _ = scope => { actor.await; }
                _ = &mut actor => {}
            }
        })
}

async fn open_room(
    State(d): State<Shared>,
    Extension(control): Extension<Control>,
    Json(request): Json<OpenRequest>,
) -> Response {
    if !control.enabled {
        return api_error(StatusCode::NOT_FOUND, "voice rooms are disabled");
    }
    if request.provider != Provider::GeminiLive {
        return api_error(
            StatusCode::NOT_IMPLEMENTED,
            "only Gemini Live Duplex 1 is planned for the first voice room integration",
        );
    }
    if let Err((status, message)) = request.validate_shape().and_then(|()| {
        scope_available(
            &d,
            request.target_agent.as_deref(),
            request.group_id.as_deref(),
        )
    }) {
        return api_error(status, message);
    }
    match control
        .registry
        .lock()
        .unwrap()
        .open(request, Instant::now())
    {
        Ok(view) => (StatusCode::CREATED, Json(view)).into_response(),
        Err((status, message)) => api_error(status, message),
    }
}

async fn get_room(
    State(d): State<Shared>,
    Extension(control): Extension<Control>,
    Path(id): Path<String>,
) -> Response {
    room_by_id(d, control, &id, false)
}

async fn close_room(
    State(d): State<Shared>,
    Extension(control): Extension<Control>,
    Path(id): Path<String>,
) -> Response {
    room_by_id(d, control, &id, true)
}

fn room_by_id(d: Shared, control: Control, id: &str, close: bool) -> Response {
    if !control.enabled {
        return api_error(StatusCode::NOT_FOUND, "voice rooms are disabled");
    }
    let now = Instant::now();
    let view = control.registry.lock().unwrap().read(id, now);
    let Some(view) = view else {
        return api_error(StatusCode::NOT_FOUND, "no such voice room");
    };
    if let Err((status, message)) =
        scope_available(&d, view.target_agent.as_deref(), view.group_id.as_deref())
    {
        if status == StatusCode::NOT_FOUND {
            control.registry.lock().unwrap().close(id, now);
        }
        return api_error(status, message);
    }
    if close {
        let closed = control.registry.lock().unwrap().close(id, now);
        return match closed {
            Some(view) => Json(view).into_response(),
            None => api_error(StatusCode::NOT_FOUND, "no such voice room"),
        };
    }
    Json(view).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(mode: Mode, provider: Provider) -> OpenRequest {
        OpenRequest {
            mode,
            provider,
            speech_mode: None,
            target_agent: (mode != Mode::Group).then(|| "builder".into()),
            group_id: (mode == Mode::Group).then(|| format!("group:{}", Uuid::nil())),
        }
    }

    async fn request(
        app: &Router,
        method: &str,
        uri: &str,
        body: &str,
    ) -> (StatusCode, serde_json::Value) {
        use axum::body::{Body, to_bytes};
        use axum::http::Request;
        use tower::ServiceExt;

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_owned()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let (parts, body) = response.into_parts();
        let bytes = to_bytes(body, 4096).await.unwrap();
        let json = serde_json::from_slice(&bytes).unwrap_or_default();
        (parts.status, json)
    }

    #[tokio::test]
    async fn http_contract_is_authenticated_disabled_by_default_and_metadata_only() {
        use std::sync::Arc;

        let mut daemon = super::super::tests::test_daemon();
        daemon.token = "fixture-token".into();
        let group = daemon
            .store
            .create_group(
                "Voice fixture",
                ("human", "user"),
                &["lead".into()],
                Some("lead"),
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        let daemon = Arc::new(daemon);
        let app = |enabled| {
            router_with_flag(enabled)
                .layer(axum::middleware::from_fn_with_state(
                    daemon.clone(),
                    super::super::require_token,
                ))
                .with_state(daemon.clone())
        };
        let capabilities_url = "/voice/v1/capabilities?token=fixture-token";
        let rooms_url = "/voice/v1/rooms?token=fixture-token";
        let (status, disabled_caps) = request(&app(false), "GET", capabilities_url, "").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(disabled_caps["enabled"], false);
        assert_eq!(disabled_caps["media_ready"], false);
        assert_eq!(disabled_caps["passive_input_ready"], false);
        assert_eq!(disabled_caps["passive_proposals_ready"], false);
        assert_eq!(disabled_caps["gemini_model"], "gemini-live-duplex-1");
        let body = serde_json::json!({"mode":"group","provider":"gemini_live","group_id":group.id})
            .to_string();
        assert_eq!(
            request(&app(false), "POST", rooms_url, &body).await.0,
            StatusCode::NOT_FOUND
        );
        let enabled_app = app(true);
        assert_eq!(
            request(&enabled_app, "POST", "/voice/v1/rooms", &body)
                .await
                .0,
            StatusCode::UNAUTHORIZED
        );
        let (status, room) = request(&enabled_app, "POST", rooms_url, &body).await;
        assert_eq!(status, StatusCode::CREATED, "{room:?}");
        assert_eq!(room["media_ready"], false);
        assert_eq!(room["state"], "open");
        assert_eq!(room["speech_mode"], "active");
        let room_id = room["id"].as_str().unwrap();
        let get_url = format!("/voice/v1/rooms/{room_id}?token=fixture-token");
        let close_url = format!("/voice/v1/rooms/{room_id}/close?token=fixture-token");
        assert_eq!(request(&enabled_app, "GET", &get_url, "").await.1, room);
        assert_eq!(
            request(&enabled_app, "POST", &close_url, "").await.1["state"],
            "closed"
        );
        assert_eq!(
            request(&enabled_app, "POST", &close_url, "").await.1["state"],
            "closed"
        );
    }

    #[tokio::test]
    async fn proposal_capability_requires_usable_passive_configuration_and_separate_opt_in() {
        let daemon = Arc::new(super::super::tests::test_daemon());
        for (enabled, input, key, proposals, expected, reason) in [
            (false, true, true, true, false, Some("off")),
            (true, false, false, true, false, Some("off")),
            (true, true, false, true, false, Some("needs_key")),
            (true, true, true, false, false, None),
            (true, true, true, true, true, None),
        ] {
            let app = router_with_config(
                enabled,
                input,
                key.then(|| Arc::from("not-a-provider-key")),
                proposals,
            )
            .with_state(daemon.clone());
            let (_, caps) = request(&app, "GET", "/voice/v1/capabilities", "").await;
            assert_eq!(caps["passive_proposals_ready"], expected);
            assert_eq!(caps["passive_input_reason"].as_str(), reason);
        }
    }

    #[test]
    fn all_six_combinations_are_metadata_only() {
        for mode in [Mode::Direct, Mode::Group, Mode::Ambient] {
            for provider in [Provider::GeminiLive, Provider::GptLive] {
                let now = Instant::now();
                let mut registry = Registry::default();
                let request = req(mode, provider);
                assert!(request.validate_shape().is_ok());
                let room = registry.open(request, now).unwrap();
                assert_eq!((room.mode, room.provider), (mode, provider));
                assert!(!room.media_ready);
                assert_eq!(room.speech_mode, SpeechMode::default_for(mode));
                assert_eq!(registry.read(&room.id, now).unwrap().state, RoomState::Open);
                assert_eq!(
                    registry.close(&room.id, now).unwrap().state,
                    RoomState::Closed
                );
                assert_eq!(
                    registry.close(&room.id, now).unwrap().state,
                    RoomState::Closed
                );
                assert!(registry.read(&room.id, now + CLOSED_LIMIT).is_none());
            }
        }
    }

    #[tokio::test]
    async fn localhost_passive_socket_accepts_silence_and_stops_on_authenticated_close() {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::Message as ClientMessage;

        let mut daemon = super::super::tests::test_daemon();
        daemon.token = "fixture-token".into();
        let daemon = Arc::new(daemon);
        let app = router_with_config(true, true, Some(Arc::from("not-a-provider-key")), false)
            .layer(axum::middleware::from_fn_with_state(
                daemon.clone(),
                super::super::require_token,
            ))
            .with_state(daemon);
        let (status, room) = request(&app, "POST", "/voice/v1/rooms?token=fixture-token",
            r#"{"mode":"ambient","provider":"gemini_live","speech_mode":"passive","target_agent":"lead"}"#).await;
        assert_eq!(status, StatusCode::CREATED, "{room:?}");
        let id = room["id"].as_str().unwrap();
        let addr = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = addr.local_addr().unwrap().port();
        let router = app.clone();
        let running = tokio::spawn(async move { axum::serve(addr, router).await.unwrap() });
        let url =
            format!("ws://127.0.0.1:{port}/voice/v1/rooms/{id}/passive-audio?token=fixture-token");
        let (mut socket, _) = tokio::time::timeout(
            Duration::from_secs(2),
            tokio_tungstenite::connect_async(&url),
        )
        .await
        .unwrap()
        .unwrap();

        async fn next_status<S>(
            socket: &mut tokio_tungstenite::WebSocketStream<S>,
        ) -> serde_json::Value
        where
            S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
        {
            let frame = tokio::time::timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            serde_json::from_str(frame.to_text().unwrap()).unwrap()
        }

        assert_eq!(next_status(&mut socket).await["type"], "ready");
        // Digital silence is below the activity gate. No paid provider is contacted.
        socket
            .send(ClientMessage::Binary(vec![0; 1280].into()))
            .await
            .unwrap();
        let close = format!("/voice/v1/rooms/{id}/close?token=fixture-token");
        assert_eq!(request(&app, "POST", &close, "").await.1["state"], "closed");
        let ended = next_status(&mut socket).await;
        assert_eq!(ended["type"], "ended");
        assert_eq!(ended["reason"], "revoked");
        running.abort();
    }

    #[test]
    fn passive_input_is_exclusive_revocable_and_cannot_reattach_after_stop() {
        let mut registry = Registry::default();
        let now = Instant::now();
        let direct = registry
            .open(req(Mode::Direct, Provider::GeminiLive), now)
            .unwrap();
        assert!(registry.attach_passive(&direct.id, now).is_err());
        let ambient = registry
            .open(req(Mode::Ambient, Provider::GeminiLive), now)
            .unwrap();
        let revoked = registry.attach_passive(&ambient.id, now).unwrap();
        assert!(!*revoked.borrow());
        assert!(registry.attach_passive(&ambient.id, now).is_err());
        registry.close(&ambient.id, now).unwrap();
        assert!(*revoked.borrow());
        assert!(registry.attach_passive(&ambient.id, now).is_err());
        assert!(
            registry
                .open(req(Mode::Ambient, Provider::GeminiLive), now)
                .is_err()
        );
        let registry = Arc::new(Mutex::new(registry));
        drop(InputLease {
            registry: registry.clone(),
            room_id: ambient.id,
        });
        assert!(
            registry
                .lock()
                .unwrap()
                .open(req(Mode::Ambient, Provider::GeminiLive), now)
                .is_ok()
        );
    }

    #[test]
    fn abandoned_passive_room_releases_only_its_unattached_slot() {
        let mut registry = Registry::default();
        let now = Instant::now();
        let request = || req(Mode::Ambient, Provider::GeminiLive);
        let old = registry.open(request(), now).unwrap();
        let direct = registry
            .open(req(Mode::Direct, Provider::GeminiLive), now)
            .unwrap();
        let group = registry
            .open(req(Mode::Group, Provider::GeminiLive), now)
            .unwrap();
        assert!(
            registry
                .open(
                    request(),
                    now + PASSIVE_ATTACH_TTL - Duration::from_millis(1)
                )
                .is_err()
        );
        let now = now + PASSIVE_ATTACH_TTL;
        let fresh = registry.open(request(), now).unwrap();
        assert!(registry.attach_passive(&old.id, now).is_err());
        assert!(registry.read(&direct.id, now).is_some());
        assert!(registry.read(&group.id, now).is_some());
        let revoke = registry.attach_passive(&fresh.id, now).unwrap();
        assert!(registry.read(&fresh.id, now + OPEN_IDLE_LIMIT).is_some());
        assert!(!*revoke.borrow());
        assert!(registry.open(request(), now + OPEN_IDLE_LIMIT).is_err());
    }

    #[test]
    fn group_and_ambient_have_one_open_room_per_scope() {
        let mut registry = Registry::default();
        let now = Instant::now();
        for mode in [Mode::Group, Mode::Ambient] {
            registry.open(req(mode, Provider::GeminiLive), now).unwrap();
            assert_eq!(
                registry
                    .open(req(mode, Provider::GptLive), now)
                    .unwrap_err()
                    .0,
                StatusCode::CONFLICT
            );
            assert!(
                registry
                    .open(req(mode, Provider::GptLive), now + OPEN_IDLE_LIMIT)
                    .is_ok()
            );
        }
    }

    #[test]
    fn different_modes_cannot_accidentally_use_another_modes_target() {
        let mut group = req(Mode::Group, Provider::GeminiLive);
        group.target_agent = Some("builder".into());
        assert!(group.validate_shape().is_err());
        let mut direct = req(Mode::Direct, Provider::GptLive);
        direct.target_agent = Some("../other".into());
        assert!(direct.validate_shape().is_err());
    }
}
