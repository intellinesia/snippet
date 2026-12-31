use super::api_error;
use super::*;

#[derive(Deserialize)]
pub(crate) struct ProfileReq {
    pub(crate) name: Option<String>,
    pub(crate) provider: String,
    #[serde(default)]
    pub(crate) base_url: Option<String>,
    pub(crate) model: String,
    #[serde(default)]
    pub(crate) api_key: Option<String>,
    #[serde(default)]
    pub(crate) reasoning_effort: Option<String>,
    #[serde(default)]
    pub(crate) supports_images: Option<bool>,
    #[serde(default)]
    pub(crate) context_window: Option<u64>,
    #[serde(default)]
    pub(crate) compact_at_pct: Option<u8>,
    #[serde(default)]
    pub(crate) stream: Option<bool>,
    #[serde(default)]
    pub(crate) x_search: Option<bool>,
    #[serde(default)]
    pub(crate) set_active: bool,
}

// PUT /config/profile — add/update an API-key provider profile; persists to disk.
// An omitted/blank api_key keeps any existing key (so editing doesn't wipe it).
pub(crate) async fn put_profile(State(d): State<Shared>, Json(req): Json<ProfileReq>) -> Response {
    if req.provider.trim().is_empty() || req.model.trim().is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "provider and model are required");
    }
    // Reject providers `SnippetConfig::load` won't accept — persisting one works
    // in-memory but bricks the next daemon/TUI startup on the config re-parse.
    if !crate::config::provider_supported(&req.provider) {
        return api_error(
            StatusCode::BAD_REQUEST,
            format!(
                "unsupported provider `{}`; expected one of {}",
                req.provider,
                crate::config::SUPPORTED_PROVIDERS.join(", ")
            ),
        );
    }
    d.reload_config().await; // modify the current on-disk config, not a stale copy
    let result = {
        let mut c = d.config.lock().unwrap();
        let name = req
            .name
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| c.unique_profile_key(&req.provider));
        // Start from the existing profile so an edit only changes what the
        // request states — rebuilding from defaults silently wiped hand-tuned
        // fields (user_agent, temperature, retries, cache_prompt, …).
        let mut mc = c
            .setups
            .as_ref()
            .and_then(|m| m.get(&name))
            .cloned()
            .unwrap_or_default();
        mc.provider = req.provider.clone();
        mc.model = req.model.clone();
        if let Some(url) = req.base_url.clone().filter(|s| !s.trim().is_empty()) {
            mc.base_url = url;
        } else if mc.base_url.trim().is_empty() {
            mc.base_url = InferenceProfileConfig::default().base_url;
        }
        // An omitted/blank api_key keeps the existing one (editing doesn't wipe it).
        if let Some(key) = req.api_key.clone().filter(|s| !s.is_empty()) {
            mc.api_key = key;
        }
        // For the optional fields: an explicit value wins; omitted keeps current.
        if let Some(effort) = req.reasoning_effort.clone() {
            mc.reasoning_effort = Some(effort).filter(|s| !s.is_empty());
        }
        if let Some(images) = req.supports_images {
            mc.supports_images = images;
        }
        if let Some(ctx) = req.context_window.filter(|&n| n > 0) {
            mc.context_window = ctx;
        }
        if let Some(pct) = req.compact_at_pct.filter(|p| (10..=100).contains(p)) {
            mc.compact_at_pct = pct;
        }
        if let Some(stream) = req.stream {
            mc.stream = stream;
        }
        if let Some(x_search) = req.x_search {
            mc.x_search = x_search;
        }
        c.upsert_profile(&name, mc);
        if req.set_active {
            c.activate(&name);
        }
        save_config(&c, &d.config_path).map(|_| name)
    };
    match result {
        Ok(name) => {
            notify_models(None);
            Json(serde_json::json!({ "name": name })).into_response()
        }
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

#[derive(Deserialize)]
pub(crate) struct VaultSetReq {
    name: String,
    value: String,
}

// GET /vault — secret NAMES only; values never leave the daemon.
// POST /xai/login — begin the xAI device-code flow and poll for approval in the
// background (saving the token on success). Returns the code + URL for the app to
// show; the app then polls /xai/status until signed_in flips true.
pub(crate) async fn xai_login() -> Response {
    match crate::xai_auth::begin_device_code_login().await {
        Ok(device) => {
            let poll = device.clone();
            tokio::spawn(async move {
                if let Ok(tokens) = crate::xai_auth::poll_for_tokens(poll).await {
                    let _ = crate::xai_auth::save_blocking(&tokens);
                }
            });
            Json(serde_json::json!({
                "user_code": device.user_code,
                "verification_uri": device.verification_uri,
                "expires_in": device.expires_in_s,
            }))
            .into_response()
        }
        Err(e) => api_error(StatusCode::BAD_GATEWAY, e),
    }
}

// GET /xai/status — whether an xAI subscription token is stored.
pub(crate) async fn xai_status() -> Response {
    Json(serde_json::json!({ "signed_in": crate::xai_auth::is_signed_in() })).into_response()
}

// POST /xai/logout — drop the stored xAI token.
pub(crate) async fn xai_logout() -> Response {
    match crate::xai_auth::logout_blocking() {
        Ok(()) => Json(serde_json::json!({ "signed_in": false })).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

// POST /chatgpt/login — begin the ChatGPT device-code flow; poll + save in the
// background. Returns the code + URL for the app to show.
pub(crate) async fn chatgpt_login() -> Response {
    match crate::chatgpt_auth::begin_device_code_login().await {
        Ok(device) => {
            let user_code = device.user_code.clone();
            let url = device.verification_url.clone();
            tokio::spawn(async move {
                if let Ok(tokens) = crate::chatgpt_auth::complete_device_code_login(device).await {
                    let _ = crate::chatgpt_auth::save_blocking(&tokens);
                }
            });
            Json(serde_json::json!({
                "user_code": user_code,
                "verification_uri": url,
            }))
            .into_response()
        }
        Err(e) => api_error(StatusCode::BAD_GATEWAY, e),
    }
}

// GET /chatgpt/status — whether a ChatGPT subscription token is stored.
pub(crate) async fn chatgpt_status() -> Response {
    Json(serde_json::json!({ "signed_in": crate::chatgpt_auth::is_signed_in() })).into_response()
}

#[derive(serde::Deserialize)]
pub(crate) struct ReasoningQuery {
    provider: String,
    #[serde(default)]
    model: String,
}

// GET /reasoning — the reasoning controls a provider + model really has.
pub(crate) async fn reasoning_spec(Query(q): Query<ReasoningQuery>) -> Response {
    Json(crate::reasoning::spec(&q.provider, &q.model)).into_response()
}

#[derive(serde::Deserialize)]
pub(crate) struct CliAgentQuery {
    provider: String,
}

// GET /cli-agent/status — whether a CLI-backed provider is installed and signed in here.
pub(crate) async fn cli_agent_status(Query(q): Query<CliAgentQuery>) -> Response {
    if !matches!(q.provider.as_str(), "claude-code" | "antigravity" | "devin") {
        return api_error(StatusCode::BAD_REQUEST, "not a CLI-backed provider");
    }
    Json(crate::harness::cli_agent_status(&q.provider).await).into_response()
}

// POST /chatgpt/logout — drop the stored ChatGPT token.
pub(crate) async fn chatgpt_logout() -> Response {
    match crate::chatgpt_auth::logout_blocking() {
        Ok(()) => Json(serde_json::json!({ "signed_in": false })).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

pub(crate) async fn vault_list() -> Response {
    Json(serde_json::json!({ "names": crate::vault::Vault::load().names() })).into_response()
}

// PUT /vault — store a secret (from the app's vault screen; TLS/tunnel carries it).
pub(crate) async fn vault_set(Json(req): Json<VaultSetReq>) -> Response {
    let mut vault = crate::vault::Vault::load();
    match vault.set(&req.name, &req.value) {
        Ok(()) => Json(serde_json::json!({ "stored": req.name })).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e),
    }
}

#[derive(Deserialize)]
pub(crate) struct VaultNameQ {
    name: String,
}

// DELETE /vault?name= — remove a secret.
pub(crate) async fn vault_delete(Query(q): Query<VaultNameQ>) -> Response {
    let mut vault = crate::vault::Vault::load();
    match vault.remove(&q.name) {
        Ok(true) => Json(serde_json::json!({ "removed": q.name })).into_response(),
        Ok(false) => api_error(StatusCode::NOT_FOUND, "no such secret"),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

#[derive(Deserialize)]
pub(crate) struct ProviderModelsReq {
    /// Existing profile to list models for; its stored key/base URL are used.
    #[serde(default)]
    name: Option<String>,
    /// Ad-hoc lookup for a profile being created in an editor (not yet saved).
    /// `api_key` falls back to the named profile's stored key when empty.
    #[serde(default)]
    provider: Option<String>,
    #[serde(default)]
    base_url: Option<String>,
    #[serde(default)]
    api_key: Option<String>,
}

// POST /provider/models — query the provider's own models API (key stays
// server-side) and return a normalized catalog: real model IDs plus whatever
// capabilities the provider reports (effort tiers on Anthropic, reasoning
// support on OpenRouter, context windows where available).
pub(crate) async fn provider_models(
    State(d): State<Shared>,
    Json(req): Json<ProviderModelsReq>,
) -> Response {
    d.reload_config().await;
    let mut cfg = {
        let c = d.config.lock().unwrap();
        let stored = req
            .name
            .as_deref()
            .and_then(|n| c.setups.as_ref().and_then(|m| m.get(n)).cloned());
        match stored {
            Some(m) => m,
            None if req.provider.is_some() => crate::config::InferenceProfileConfig {
                provider: req.provider.clone().unwrap_or_default(),
                ..Default::default()
            },
            None => return api_error(StatusCode::NOT_FOUND, "no such profile"),
        }
    };
    // Editor-supplied overrides win over the stored profile's values.
    if let Some(p) = req.provider {
        cfg.provider = p;
    }
    if let Some(b) = req.base_url
        && !b.trim().is_empty()
    {
        cfg.base_url = b;
    }
    if let Some(k) = req.api_key
        && !k.trim().is_empty()
    {
        cfg.api_key = k;
    }
    match crate::catalog::fetch_models(&cfg).await {
        Ok(models) => Json(serde_json::json!({ "models": models })).into_response(),
        Err(e) => api_error(StatusCode::BAD_GATEWAY, e),
    }
}

#[derive(Deserialize)]
pub(crate) struct RoutingReq {
    route: String,
    profiles: Vec<String>,
}

pub(crate) async fn set_routing(State(d): State<Shared>, Json(req): Json<RoutingReq>) -> Response {
    let Some(route) = crate::routing::Route::parse(&req.route) else {
        return api_error(StatusCode::BAD_REQUEST, "unknown route");
    };
    d.reload_config().await;
    let result = {
        let mut c = d.config.lock().unwrap();
        let mut profiles: Vec<String> = Vec::new();
        for name in req
            .profiles
            .into_iter()
            .map(|n| n.trim().to_string())
            .filter(|n| !n.is_empty())
        {
            if !c.setups.as_ref().is_some_and(|m| m.contains_key(&name)) {
                return api_error(StatusCode::NOT_FOUND, format!("no such profile `{name}`"));
            }
            if !profiles.contains(&name) {
                profiles.push(name);
            }
        }
        if route == crate::routing::Route::Lanes {
            c.delegate_setup = profiles.first().cloned();
        }
        c.routing.set(route, profiles.clone());
        save_config(&c, &d.config_path).map(|_| profiles)
    };
    match result {
        Ok(profiles) => {
            notify_models(None);
            Json(serde_json::json!({ "route": route.key(), "profiles": profiles })).into_response()
        }
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

#[derive(Deserialize)]
pub(crate) struct KeepTaskProfileReq {
    on: bool,
}

pub(crate) async fn set_keep_task_profile(
    State(d): State<Shared>,
    Json(req): Json<KeepTaskProfileReq>,
) -> Response {
    d.reload_config().await;
    let result = {
        let mut c = d.config.lock().unwrap();
        c.keep_task_profile = req.on;
        save_config(&c, &d.config_path)
    };
    match result {
        Ok(_) => Json(serde_json::json!({ "keep_task_profile": req.on })).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

#[derive(Deserialize)]
pub(crate) struct ManualApprovalReq {
    on: bool,
}

// POST /config/manual_approval — the global approval mode, applied to every live session.
pub(crate) async fn set_manual_approval(
    State(d): State<Shared>,
    Json(req): Json<ManualApprovalReq>,
) -> Response {
    d.reload_config().await;
    let result = {
        let mut c = d.config.lock().unwrap();
        c.manual_approval = req.on;
        save_config(&c, &d.config_path)
    };
    if let Err(e) = result {
        return api_error(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    let mode = if req.on {
        crate::harness::ApprovalMode::Manual
    } else {
        crate::harness::ApprovalMode::Auto
    };
    d.broadcast_mode(mode).await;
    Json(serde_json::json!({ "manual_approval": req.on })).into_response()
}

#[derive(Deserialize)]
pub(crate) struct DeleteProfileQuery {
    name: String,
}

// DELETE /config/profile?name= — remove a profile (active falls back to first left).
pub(crate) async fn delete_profile(
    State(d): State<Shared>,
    Query(q): Query<DeleteProfileQuery>,
) -> Response {
    d.reload_config().await; // start from current disk state so we don't resurrect TUI-deleted profiles
    let result = {
        let mut c = d.config.lock().unwrap();
        c.remove_profile(&q.name);
        save_config(&c, &d.config_path)
    };
    match result {
        Ok(_) => {
            if let Err(error) = d.store.clear_profile_pins(&q.name) {
                eprintln!("[agents] clear pins to `{}`: {error}", q.name);
            }
            notify_models(None);
            Json(serde_json::json!({ "removed": q.name })).into_response()
        }
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

#[derive(Deserialize)]
pub(crate) struct SessionModelReq {
    session: String,
    profile: String,
}

// POST /session/model {session, profile} — pin one conversation to a profile.
// Rebuilds its loop on the chosen model, resuming from disk, and persists the
// choice so it survives a daemon restart.
pub(crate) async fn set_session_model(
    State(d): State<Shared>,
    Json(req): Json<SessionModelReq>,
) -> Response {
    if super::is_agent_desk(&req.session) {
        return api_error(
            StatusCode::BAD_REQUEST,
            "A desk runs on its agent's profile; change the agent's profile instead.",
        );
    }
    // One implementation, shared with dispatch: both need the same
    // resolve → abort → restart-on-new-model sequence, and a second copy would
    // be free to drift on the role-aware details. The DIFFERENCE is persistence:
    // this route is the user pinning the chat's model, so `true`.
    match d
        .run_session_on_profile(&req.session, &req.profile, true)
        .await
    {
        Ok(()) => {
            notify_models(Some(&req.session));
            Json(serde_json::json!({ "session": req.session, "profile": req.profile }))
                .into_response()
        }
        Err(error) => api_error(StatusCode::NOT_FOUND, error),
    }
}

pub(crate) fn notify_models(session: Option<&str>) {
    crate::session::emit_device_event(match session {
        Some(id) => serde_json::json!({ "kind": "models", "session": id }),
        None => serde_json::json!({ "kind": "models" }),
    });
}

#[derive(Serialize)]
pub(crate) struct VoiceView {
    enabled: bool,
    max_seconds: u32,
    min_seconds: u32,
    max_seconds_limit: u32,
    /// Whether a transcription key is saved. The key itself is never returned.
    transcription_key_set: bool,
}

impl VoiceView {
    pub(crate) fn of(c: &crate::config::SnippetConfig) -> Self {
        Self {
            enabled: c.voice.enabled,
            max_seconds: c.voice.max_seconds,
            min_seconds: crate::config::VOICE_MIN_SECONDS,
            max_seconds_limit: crate::config::VOICE_MAX_SECONDS,
            transcription_key_set: c
                .assemblyai_api_key
                .as_deref()
                .is_some_and(|k| !k.trim().is_empty()),
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct VoiceReq {
    enabled: Option<bool>,
    max_seconds: Option<u32>,
    /// The AssemblyAI key voice notes are transcribed with. Omitted leaves the
    /// saved key alone; blank clears it.
    transcription_api_key: Option<String>,
}

pub(crate) async fn set_voice(
    State(d): State<Shared>,
    payload: Result<Json<VoiceReq>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let Ok(Json(req)) = payload else {
        // JSON rejection diagnostics may include a submitted key. Never echo them.
        return api_error(StatusCode::BAD_REQUEST, "Invalid voice settings.");
    };
    let key = req.transcription_api_key.as_deref().map(str::trim);
    if key.is_some_and(|k| {
        !k.is_empty()
            && !((8..=1024).contains(&k.len()) && k.bytes().all(|b| b.is_ascii_graphic()))
    }) {
        return api_error(StatusCode::BAD_REQUEST, "That key doesn't look right.");
    }
    d.reload_config().await;
    let result = {
        let mut c = d.config.lock().unwrap();
        let mut voice = c.voice.clone();
        if let Some(v) = req.enabled {
            voice.enabled = v;
        }
        if let Some(v) = req.max_seconds {
            voice.max_seconds = v;
        }
        match voice.normalized() {
            Err(e) => Err((StatusCode::BAD_REQUEST, e)),
            Ok(voice) => {
                let mut next = c.clone();
                next.voice = voice;
                if let Some(key) = key {
                    next.assemblyai_api_key = (!key.is_empty()).then(|| key.to_owned());
                }
                save_config(&next, &d.config_path)
                    .map(|_| {
                        *c = next;
                        VoiceView::of(&c)
                    })
                    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))
            }
        }
    };
    match result {
        Ok(view) => Json(view).into_response(),
        Err((code, e)) => api_error(code, e),
    }
}

#[derive(Serialize)]
struct ClassifierSettingsView {
    jev_key_set: bool,
    gemini_key_set: bool,
}

impl ClassifierSettingsView {
    fn from(c: &SnippetConfig) -> Self {
        Self {
            jev_key_set: c.jev_classifier_key().is_some(),
            gemini_key_set: c.gemini_classifier_key().is_some(),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClassifierSettingsReq {
    jev_api_key: Option<String>,
    gemini_api_key: Option<String>,
}

async fn classifier_settings(State(d): State<Shared>) -> Response {
    d.reload_config().await;
    Json(ClassifierSettingsView::from(&d.config.lock().unwrap())).into_response()
}

async fn set_classifier_settings(
    State(d): State<Shared>,
    payload: Result<Json<ClassifierSettingsReq>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let Ok(Json(req)) = payload else {
        // JSON rejection diagnostics may include submitted values. Never echo them.
        return api_error(StatusCode::BAD_REQUEST, "Invalid classifier settings.");
    };
    let valid = |v: &Option<String>| {
        v.as_deref().is_none_or(|key| {
            let key = key.trim();
            key.is_empty() || ((8..=1024).contains(&key.len()) && key.bytes().all(|b| b.is_ascii_graphic()))
        })
    };
    if !valid(&req.jev_api_key) || !valid(&req.gemini_api_key) {
        return api_error(StatusCode::BAD_REQUEST, "Invalid classifier key.");
    }

    d.reload_config().await;
    let mut current = d.config.lock().unwrap();
    let mut next = current.clone();
    // Omitted (or null) is unchanged; an explicit blank clears the saved key.
    let key_value = |value: Option<String>, previous: Option<String>| match value {
        Some(key) => (!key.trim().is_empty()).then(|| key.trim().to_owned()),
        None => previous,
    };
    if let Some(key) = req.jev_api_key {
        if next.ambient.watcher_jev_enabled.is_none() {
            // Resolve legacy Voice consent *before* accepting a newly shared key.
            next.ambient.watcher_jev_enabled = Some(current.voice_jev_enabled());
        }
        next.write_jev_classifier_key(key_value(Some(key), None));
    }
    next.gemini_classifier_api_key =
        key_value(req.gemini_api_key, next.gemini_classifier_api_key);
    if next.classifier_jev_api_key != current.classifier_jev_api_key
        || next.typesafe_api_key != current.typesafe_api_key
        || next.gemini_classifier_api_key != current.gemini_classifier_api_key
        || next.ambient.watcher_jev_enabled != current.ambient.watcher_jev_enabled
    {
        if save_config(&next, &d.config_path).is_err() {
            // Config parse or disk errors may contain contents or paths.
            return api_error(StatusCode::INTERNAL_SERVER_ERROR, "Could not save classifier settings.");
        }
        *current = next;
    }
    Json(ClassifierSettingsView::from(&current)).into_response()
}

pub(super) fn classifier_router() -> axum::Router<Shared> {
    axum::Router::new().route(
        "/settings/classifier",
        get(classifier_settings)
            .put(set_classifier_settings)
            .layer(axum::extract::DefaultBodyLimit::max(4096)),
    )
}

#[derive(Serialize)]
pub(crate) struct WebSearchView {
    key_set: bool,
}

impl WebSearchView {
    pub(crate) fn of(c: &crate::config::SnippetConfig) -> Self {
        Self {
            key_set: c
                .exa_api_key
                .as_deref()
                .is_some_and(|k| !k.trim().is_empty()),
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct WebSearchReq {
    api_key: String,
}

pub(crate) async fn set_web_search(
    State(d): State<Shared>,
    Json(req): Json<WebSearchReq>,
) -> Response {
    d.reload_config().await;
    let result = {
        let mut c = d.config.lock().unwrap();
        let key = req.api_key.trim().to_string();
        c.exa_api_key = (!key.is_empty()).then_some(key);
        save_config(&c, &d.config_path).map(|_| WebSearchView::of(&c))
    };
    match result {
        Ok(view) => Json(view).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

#[derive(Deserialize)]
pub(crate) struct ToolModeReq {
    #[serde(default)]
    session: Option<String>,
    #[serde(default)]
    mode: Option<String>,
}

// POST /config/tool_mode {mode}: everyone's default. POST /session/tool_mode {session, mode}: one session.
// `mode` is direct, code, or inherit/omitted to clear. Applies from each session's next turn.
pub(crate) async fn set_universal_tool_mode(Json(req): Json<ToolModeReq>) -> Response {
    match crate::code_mode::mode::set("all", "", req.mode.as_deref()) {
        Ok(()) => Json(serde_json::json!({"tool_mode": crate::code_mode::mode::universal()}))
            .into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e),
    }
}

pub(crate) async fn set_session_tool_mode(Json(req): Json<ToolModeReq>) -> Response {
    let Some(session) = req
        .session
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return api_error(StatusCode::BAD_REQUEST, "session is required");
    };
    let row = crate::session::store_for_sessions()
        .and_then(|s| s.get_session_row(session).ok().flatten());
    let Some(row) = row else {
        return api_error(StatusCode::NOT_FOUND, "no such session");
    };
    if let Err(e) = crate::code_mode::mode::set("session", &row.id, req.mode.as_deref()) {
        return api_error(StatusCode::BAD_REQUEST, e);
    }
    let agent = row.agent_id.clone();
    let (mode, from) = crate::code_mode::mode::resolve(Some(&row.id), agent.as_deref());
    Json(serde_json::json!({"session": row.id, "tool_mode": crate::code_mode::mode::label(mode), "set_by": from})).into_response()
}

#[derive(Deserialize)]
pub(crate) struct ToolModeQuery {
    session: String,
}

// GET /session/tool_mode?session=: the mode in force and which switch set it.
pub(crate) async fn get_session_tool_mode(
    axum::extract::Query(q): axum::extract::Query<ToolModeQuery>,
) -> Response {
    let row = crate::session::store_for_sessions()
        .and_then(|s| s.get_session_row(&q.session).ok().flatten());
    let Some(row) = row else {
        return api_error(StatusCode::NOT_FOUND, "no such session");
    };
    let (mode, from) = crate::code_mode::mode::resolve(Some(&row.id), row.agent_id.as_deref());
    Json(serde_json::json!({"session": row.id, "tool_mode": crate::code_mode::mode::label(mode), "set_by": from})).into_response()
}

#[cfg(test)]
mod voice_tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use tower::ServiceExt;

    #[tokio::test]
    async fn the_transcription_key_is_saved_cleared_and_never_returned() {
        let dir = tempfile::tempdir().unwrap();
        let mut daemon = super::super::tests::test_daemon();
        daemon.config_path = dir.path().join("config.toml");
        save_config(&daemon.config.lock().unwrap(), &daemon.config_path).unwrap();
        let d = std::sync::Arc::new(daemon);
        let app = axum::Router::new()
            .route("/config/voice", axum::routing::post(set_voice))
            .with_state(d.clone());
        let call = |body: &str| {
            let app = app.clone();
            let body = body.to_owned();
            async move {
                let response = app
                    .oneshot(
                        Request::post("/config/voice")
                            .header("content-type", "application/json")
                            .body(Body::from(body))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let status = response.status();
                let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
                (status, String::from_utf8(bytes.to_vec()).unwrap())
            }
        };
        let saved = || d.config.lock().unwrap().assemblyai_api_key.clone();

        let (status, body) = call(r#"{"transcription_api_key":" synthetic-key "}"#).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(body.contains(r#""transcription_key_set":true"#), "{body}");
        assert!(!body.contains("synthetic-key"));
        assert_eq!(saved().as_deref(), Some("synthetic-key"));

        // An older app sends no key, which leaves the saved one alone.
        let (_, body) = call(r#"{"max_seconds":120}"#).await;
        assert!(body.contains(r#""transcription_key_set":true"#), "{body}");

        for bad in [
            r#"{"transcription_api_key":"has space"}"#,
            r#"{"transcription_api_key":["synthetic-list"]}"#,
        ] {
            let (status, body) = call(bad).await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert!(!body.contains("synthetic-list"), "{body}");
        }
        assert_eq!(saved().as_deref(), Some("synthetic-key"));

        let (_, body) = call(r#"{"transcription_api_key":""}"#).await;
        assert!(body.contains(r#""transcription_key_set":false"#), "{body}");
        assert_eq!(saved(), None);
    }
}
