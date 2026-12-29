use super::api_error;
use super::*;
use crate::harness::HarnessEvent;
use crate::routing::{self, LimitHit, Route};

fn route_for(id: &str) -> Option<Route> {
    if id == crate::lead::SESSION_ID {
        Some(Route::Lead)
    } else if crate::session::is_inbox_session_id(id) {
        Some(Route::Inbox)
    } else {
        None
    }
}

fn pinned_desk_profile(d: &Daemon, id: &str) -> Option<String> {
    if !crate::session::is_inbox_session_id(id) {
        return None;
    }
    let agent = id.strip_prefix("inbox-")?;
    let pinned = d
        .store
        .agent_desk_profile(agent)
        .ok()
        .flatten()
        .filter(|p| !p.trim().is_empty())?;
    let cfg = d.config.lock().unwrap();
    let valid = match cfg.setups.as_ref() {
        Some(setups) if !setups.is_empty() => setups.contains_key(&pinned),
        _ => true,
    };
    valid.then_some(pinned)
}

/// Where a limited session moves next; a desk pinned to a profile stays on it.
fn reroute_target(
    cfg: &crate::config::SnippetConfig,
    id: &str,
    pinned: Option<&str>,
    profile: &str,
) -> Option<String> {
    if pinned.is_some() {
        return None;
    }
    route_for(id).and_then(|route| routing::next_after(cfg, route, profile))
}

/// Whether the profile the agent's desk runs on is in a usage-limit window, so
/// desk batches wait instead of failing into it.
pub(crate) async fn is_desk_profile_limited(d: &Daemon, agent_id: &str) -> bool {
    desk_limited_until(d, agent_id).await.is_some()
}

pub(crate) async fn desk_limited_until(d: &Daemon, agent_id: &str) -> Option<i64> {
    let id = crate::session::inbox_session_id(agent_id);
    let choice = profile_choice(d, &id).await;
    // An unassigned desk can still route around a limited global default.
    if choice.source == ProfileSource::Fallback || choice.name.is_empty() {
        return None;
    }
    routing::limited_until(&choice.name)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProfileSource {
    DeskPin,
    Live,
    SessionPin,
    Fallback,
}

pub(crate) struct ProfileChoice {
    pub(crate) name: String,
    /// Where the name came from. Live state is the profile actually running now;
    /// a session pin is durable only with its write stamp; the global fallback is
    /// just a default and must not erase the profile recorded on a durable wake.
    pub(crate) source: ProfileSource,
    /// Write stamp for a database session pin, used to tell a post-limit choice
    /// apart from a pin that already existed while a task profile ran instead.
    pub(crate) written_at: Option<String>,
}

pub(crate) async fn profile_choice(d: &Daemon, id: &str) -> ProfileChoice {
    if let Some(pinned) = pinned_desk_profile(d, id) {
        return ProfileChoice {
            name: pinned,
            source: ProfileSource::DeskPin,
            written_at: None,
        };
    }
    let live = d
        .sessions
        .lock()
        .await
        .get(id)
        .and_then(|s| s.profile.clone());
    if let Some(live) = live {
        return ProfileChoice {
            name: live,
            source: ProfileSource::Live,
            written_at: None,
        };
    }
    let persisted = d
        .store
        .get_session_row(id)
        .ok()
        .flatten()
        .and_then(|row| row.profile)
        .map(|profile| profile.trim().to_string())
        .filter(|profile| !profile.is_empty());
    if let Some(persisted) = persisted {
        return ProfileChoice {
            name: persisted,
            source: ProfileSource::SessionPin,
            written_at: d.store.session_profile_set_at(id).ok().flatten(),
        };
    }
    if let Some(persisted) =
        crate::session::state_path_for_id(id).and_then(|p| crate::session::read_session_profile(&p))
    {
        return ProfileChoice {
            name: persisted,
            source: ProfileSource::SessionPin,
            written_at: None,
        };
    }
    ProfileChoice {
        name: d
            .config
            .lock()
            .unwrap()
            .active_setup
            .clone()
            .unwrap_or_default(),
        source: ProfileSource::Fallback,
        written_at: None,
    }
}

pub(crate) async fn profile_of(d: &Daemon, id: &str) -> String {
    profile_choice(d, id).await.name
}

async fn send_input(d: &Daemon, id: &str, text: String) {
    let sessions = d.sessions.lock().await;
    if let Some(live) = sessions.get(id).filter(|s| !s.join.is_finished()) {
        let input = LoopInput::UserMessage(text);
        if d.daemon_draining() {
            let _ = d.store.enqueue_drain_start(
                id,
                &crate::drain::HeldInput {
                    input,
                    guard: None,
                    source: None,
                },
                &chrono::Utc::now().to_rfc3339(),
            );
        } else {
            let _ = live.parking.send(&live.input_tx, input);
        }
    }
}

async fn continue_on(
    d: &Shared,
    id: &str,
    from: &str,
    to: &str,
    resets_at: i64,
) -> Result<(), String> {
    d.run_session_on_profile(id, to, true).await?;
    record_notice(
        d,
        id,
        HarnessEvent::ProfileSwitched {
            from: from.to_string(),
            to: to.to_string(),
            resets_at,
        },
    )
    .await;
    send_input(
        d,
        id,
        crate::envelope::Envelope::new("routing")
            .attr("kind", "switched")
            .attr("from", &from)
            .attr("to", &to)
            .child("note", format!("{from} hit its usage limit, so this session now runs on {to}. The last turn stopped unfinished."))
            .render(),
    )
    .await;
    if crate::session::is_inbox_session_id(id)
        && let Some(agent) = id.strip_prefix("inbox-")
    {
        d.on_desk_provider_changed(agent, from, to, true);
    }
    Ok(())
}

pub(crate) async fn handle_limit_hit(d: &Shared, hit: &LimitHit) {
    let id = hit.session_id.as_str();
    if crate::session::is_lane_session_id(id) || !d.store.has_conversation(id).unwrap_or(false) {
        return;
    }
    let profile = profile_of(d, id).await;
    let pinned = pinned_desk_profile(d, id);
    let already_limited = routing::limited_until(&profile).is_some();
    routing::mark_limited(&profile, hit.resets_at);
    if pinned.is_some() && already_limited {
        return;
    }
    let resets_at = routing::limited_until(&profile).unwrap_or(hit.resets_at);
    let cfg = d.config.lock().unwrap().clone();
    let next = reroute_target(&cfg, id, pinned.as_deref(), &profile);
    if let Some(next) = next {
        if let Err(e) = continue_on(d, id, &profile, &next, resets_at).await {
            eprintln!("routing {id}: could not switch to {next}: {e}");
        } else {
            return;
        }
    }
    let options = if route_for(id).is_some() {
        Vec::new()
    } else {
        routing::alternatives(&cfg, &profile)
    };
    if let Ok(Some(member)) = d.store.member_by_session(id) {
        let message = format!(
            "`{}` can't run: its conversation {id} hit the limit on profile `{profile}`. It will miss anything sent to it until that session has a working profile.",
            member.agent_id
        );
        let now = chrono::Utc::now().to_rfc3339();
        let _ = d.store.update_task_in(&member.task_id, &now, |t| {
            t.notify_once("member_stopped", &message)
        });
    }
    let now = chrono::Utc::now().to_rfc3339();
    let parked = match d.store.block_tasks_for_session(
        id,
        &format!(
            "profile `{profile}` is limited until {}",
            routing::reset_label(resets_at)
        ),
        crate::coordination::BlockedReason::Limit {
            resets_at: Some(resets_at),
            profile: Some(profile.clone()),
        },
        &now,
    ) {
        Ok(parked) => parked,
        Err(error) => {
            eprintln!("routing {id}: could not park limited task work: {error}");
            0
        }
    };
    if parked == 0
        && let Err(error) =
            super::limit_resume::write_session_limit_resume(&d.store, id, &profile, resets_at, &now)
    {
        eprintln!("routing {id}: could not schedule session limit resume: {error}");
    }
    record_notice(
        d,
        id,
        HarnessEvent::LimitReached {
            profile,
            resets_at,
            options,
        },
    )
    .await;
}

pub(crate) async fn routing_loop(
    d: Shared,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<LimitHit>,
) {
    while let Some(hit) = rx.recv().await {
        handle_limit_hit(&d, &hit).await;
    }
}

#[derive(Deserialize)]
pub(crate) struct LimitReq {
    session: String,
    action: String,
    #[serde(default)]
    profile: Option<String>,
}

pub(crate) async fn resolve_limit(State(d): State<Shared>, Json(req): Json<LimitReq>) -> Response {
    let id = req.session.as_str();
    let current = profile_of(&d, id).await;
    let resets_at = routing::limited_until(&current).unwrap_or(0);
    match req.action.as_str() {
        "switch" => {
            let Some(to) = req.profile.filter(|p| !p.trim().is_empty()) else {
                return api_error(StatusCode::BAD_REQUEST, "profile required");
            };
            match continue_on(&d, id, &current, &to, resets_at).await {
                Ok(()) => Json(serde_json::json!({ "profile": to })).into_response(),
                Err(e) => api_error(StatusCode::BAD_REQUEST, e),
            }
        }
        "wait" => {
            let until = resets_at.max(chrono::Utc::now().timestamp() + 60);
            record_notice(
                &d,
                id,
                HarnessEvent::LimitWait {
                    profile: current.clone(),
                    resets_at: until,
                },
            )
            .await;
            let d2 = d.clone();
            let session = id.to_string();
            tokio::spawn(async move {
                let wait = (until - chrono::Utc::now().timestamp()).max(0) as u64;
                tokio::time::sleep(std::time::Duration::from_secs(wait + 5)).await;
                if super::limit_resume::has_pending(&d2.store, &session)
                    || super::limit_resume::session_running(&d2.store, &session)
                    || profile_of(&d2, &session).await != current
                {
                    return;
                }
                if let Err(error) =
                    super::limit_resume::send_reset(&d2, &session, &current, until, None).await
                {
                    eprintln!("routing {session}: could not resume after limit reset: {error}");
                }
            });
            Json(serde_json::json!({ "resets_at": until })).into_response()
        }
        _ => api_error(StatusCode::BAD_REQUEST, "action must be switch or wait"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn daemon() -> Shared {
        std::sync::Arc::new(Daemon {
            config: std::sync::Mutex::new(crate::config::SnippetConfig::default()),
            config_path: std::path::PathBuf::new(),
            token: String::new(),
            hostname: "test".into(),
            sessions: tokio::sync::Mutex::new(std::collections::HashMap::new()),
            shells: crate::term::SessionTerms::new(std::env::temp_dir()),
            git_write: tokio::sync::Mutex::new(()),
            seen_nonces: std::sync::Mutex::new(std::collections::HashMap::new()),
            queue_hidden: std::sync::Mutex::new(std::collections::HashMap::new()),
            queue_revision: std::sync::atomic::AtomicU64::new(0),
            drain: crate::serve::DrainControl::default(),
            lead_root: tempfile::tempdir().expect("tempdir").keep(),
            store: crate::store::Store::open_in_memory().unwrap(),
            coordination_events: tokio::sync::broadcast::channel(16).0,
            recurring_root: tempfile::tempdir().expect("tempdir").keep(),
            canvas: std::sync::Arc::new(crate::canvas::CanvasService::with_stub_renderer(
                tempfile::tempdir().expect("tempdir").keep(),
            )),
        })
    }

    fn agent(id: &str) -> crate::coordination::types::Agent {
        use crate::coordination::types::{Agent, AgentKind, AgentStatus};
        Agent {
            id: id.into(),
            display_name: id.into(),
            handle: id.into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        }
    }

    fn config_with_inbox_route(names: &[&str]) -> crate::config::SnippetConfig {
        let mut cfg = crate::config::SnippetConfig::default();
        let mut setups = std::collections::HashMap::new();
        for name in names {
            let profile: crate::config::InferenceProfileConfig =
                serde_json::from_value(serde_json::json!({"api_key": "k", "model": "m"})).unwrap();
            setups.insert(name.to_string(), profile);
        }
        cfg.setups = Some(setups.into_iter().collect());
        cfg.routing.inbox = names.iter().map(|n| n.to_string()).collect();
        cfg
    }

    #[tokio::test]
    async fn a_pinned_desk_keeps_its_profile_when_limited() {
        let d = daemon();
        d.store.create_agent(&agent("pinned-desk")).unwrap();
        let cfg = config_with_inbox_route(&["pin-route-a", "pin-route-b"]);
        let id = "inbox-pinned-desk";
        assert_eq!(pinned_desk_profile(&d, id), None);
        assert_eq!(
            reroute_target(&cfg, id, None, "pin-route-a").as_deref(),
            Some("pin-route-b")
        );
        d.store
            .set_agent_desk_profile("pinned-desk", Some("pin-route-a"))
            .unwrap();
        let pinned = pinned_desk_profile(&d, id);
        assert_eq!(pinned.as_deref(), Some("pin-route-a"));
        assert_eq!(profile_of(&d, id).await, "pin-route-a");
        assert_eq!(
            reroute_target(&cfg, id, pinned.as_deref(), "pin-route-a"),
            None
        );
        assert_eq!(pinned_desk_profile(&d, "work-session"), None);
    }

    #[tokio::test]
    async fn desk_batches_hold_while_the_pinned_profile_is_limited() {
        let d = daemon();
        d.store.create_agent(&agent("held-desk")).unwrap();
        d.store
            .set_agent_desk_profile("held-desk", Some("held-desk-profile"))
            .unwrap();
        assert!(!is_desk_profile_limited(&d, "held-desk").await);
        routing::mark_limited("held-desk-profile", chrono::Utc::now().timestamp() + 600);
        assert!(is_desk_profile_limited(&d, "held-desk").await);
    }
}
