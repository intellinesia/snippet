use super::api_error;
use super::*;

// Compatibility views for the historical Ambient archive. None of these
// settings represents current Duplex state or may arm a microphone.
fn archive_settings(
    devices: Vec<serde_json::Value>,
    voiceprints: &[crate::voiceprint::VoiceprintSample],
) -> serde_json::Value {
    serde_json::json!({
        "capture_available": false,
        "enabled": false,
        "mode": "passive",
        "effective_mode": "passive",
        "state": "unavailable",
        "key_set": false,
        "devices": devices,
        "listening_id": null,
        "listening_device": null,
        "conversation": null,
        "voiceprints": voiceprints.iter().map(|vp| serde_json::json!({
            "id": vp.id,
            "label": vp.label,
            "created_at": vp.created_at,
            "model": if vp.model.is_empty() { "legacy" } else { vp.model.as_str() },
            "current": vp.model == crate::voiceprint::NEURAL_MODEL,
        })).collect::<Vec<_>>(),
        "voiceprint_model": crate::voiceprint::NEURAL_MODEL,
    })
}

fn settings_view(d: &Daemon) -> serde_json::Value {
    let since = (chrono::Utc::now() - chrono::Duration::minutes(10)).timestamp();
    let devices = d
        .store
        .with_connection(|c| {
            let mut stmt = c.prepare(
                "SELECT device, MAX(created_at) FROM ambient_events
                 WHERE created_at >= ?1 GROUP BY device ORDER BY MAX(created_at) DESC",
            )?;
            let rows = stmt
                .query_map([since], |r| {
                    Ok(serde_json::json!({
                        "device": r.get::<_, String>(0)?,
                        "last_seen": r.get::<_, i64>(1)?,
                    }))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .unwrap_or_default();
    let config = d.config.lock().unwrap();
    archive_settings(devices, &config.ambient.voiceprints)
}

pub(crate) async fn get_settings(State(d): State<Shared>) -> Response {
    Json(settings_view(&d)).into_response()
}

#[derive(Deserialize)]
pub(crate) struct ListQuery {
    from: Option<String>,
    to: Option<String>,
    q: Option<String>,
    limit: Option<usize>,
    all: Option<bool>,
}

fn audio_dir() -> PathBuf {
    crate::config::snippet_home().join("ambient").join("audio")
}

pub(super) fn audio_path(id: &str) -> PathBuf {
    audio_dir().join(format!("{id}.wav"))
}

fn event_json(row: &rusqlite::Row) -> rusqlite::Result<serde_json::Value> {
    Ok(serde_json::json!({
        "id": row.get::<_, String>(0)?,
        "device": row.get::<_, String>(1)?,
        "started_at": row.get::<_, String>(2)?,
        "duration_ms": row.get::<_, i64>(3)?,
        "status": row.get::<_, String>(4)?,
        "text": row.get::<_, String>(5)?,
        "error": row.get::<_, Option<String>>(6)?,
        "verdict": row.get::<_, Option<String>>(7)?,
        "addressed": row.get::<_, Option<f64>>(8)?,
        "kept": row.get::<_, i64>(9)? != 0,
        "intent": row.get::<_, Option<String>>(10)?,
        "stage": row.get::<_, Option<String>>(11)?,
        "outcome": row.get::<_, Option<String>>(12)?,
    }))
}

const COLUMNS: &str = "e.id, e.device, e.started_at, e.duration_ms, e.status, e.text, e.error, e.verdict, e.addressed, e.kept, e.intent, e.stage, e.outcome";

pub(super) fn mark(id: &str, stage: &str) {
    crate::ambient::mark(id, stage);
}

#[derive(Deserialize)]
pub(crate) struct DeleteVoiceprintQuery {
    #[serde(default)]
    id: Option<String>,
}

pub(crate) async fn delete_voiceprint(
    State(d): State<Shared>,
    Query(q): Query<DeleteVoiceprintQuery>,
) -> Response {
    d.reload_config().await;
    let save_res = {
        let mut c = d.config.lock().unwrap();
        if let Some(id) = q.id.as_deref().filter(|s| !s.trim().is_empty()) {
            for vp in c.ambient.voiceprints.iter().filter(|vp| vp.id == id) {
                crate::voiceprint::delete_audio(&vp.audio_path);
            }
            c.ambient.voiceprints.retain(|vp| vp.id != id);
        } else {
            for vp in &c.ambient.voiceprints {
                crate::voiceprint::delete_audio(&vp.audio_path);
            }
            c.ambient.voiceprints.clear();
            crate::voiceprint::clear_adaptive();
        }
        crate::config::save_config(&c, &d.config_path)
    };
    if let Err(e) = save_res {
        return api_error(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(settings_view(&d)).into_response()
}

pub(crate) async fn list(State(d): State<Shared>, Query(q): Query<ListQuery>) -> Response {
    let limit = q.limit.unwrap_or(100).clamp(1, 500) as i64;
    let search =
        q.q.as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| {
                s.split_whitespace()
                    .map(|w| format!("\"{}\"", w.replace('"', "")))
                    .collect::<Vec<_>>()
                    .join(" ")
            });
    let from = q.from.clone().unwrap_or_default();
    let to = q.to.clone().unwrap_or_default();
    let rows = d.store.with_connection(|c| {
        let mut sql = format!("SELECT {COLUMNS} FROM ambient_events e");
        if search.is_some() {
            sql.push_str(" JOIN ambient_events_fts f ON f.rowid = e.rowid");
        }
        sql.push_str(" WHERE (?1 = '' OR e.started_at >= ?1) AND (?2 = '' OR e.started_at <= ?2)");
        if search.is_some() {
            sql.push_str(" AND ambient_events_fts MATCH ?4");
        }
        if !q.all.unwrap_or(false) {
            sql.push_str(" AND e.kept = 1");
        }
        sql.push_str(" ORDER BY e.started_at DESC LIMIT ?3");
        let mut stmt = c.prepare(&sql)?;
        let rows = match &search {
            Some(s) => stmt
                .query_map(rusqlite::params![from, to, limit, s], event_json)?
                .collect::<Result<Vec<_>, _>>()?,
            None => stmt
                .query_map(rusqlite::params![from, to, limit], event_json)?
                .collect::<Result<Vec<_>, _>>()?,
        };
        Ok(rows)
    });
    match rows {
        Ok(events) => Json(serde_json::json!({ "events": events })).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}")),
    }
}

fn tuning_view(device: &str) -> serde_json::Value {
    let tuning = crate::ambient_tuning::current(device);
    let (set_by, reason) =
        if tuning.profile == crate::ambient_tuning::Profile::Alone && tuning.expires_at.is_none() {
            (None, None)
        } else {
            crate::ambient_tuning::origin(device)
                .map(|(b, r)| (Some(b), Some(r)))
                .unwrap_or((None, None))
        };
    serde_json::json!({ "tuning": tuning, "set_by": set_by, "reason": reason })
}

/// GET /ambient/tuning: historical daemon-level profile, not live Duplex state.
pub(crate) async fn get_tuning() -> Response {
    Json(tuning_view("")).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archive_settings_report_unavailable_and_omit_sensitive_voiceprint_fields() {
        let sample = crate::voiceprint::VoiceprintSample {
            id: "sample-id".into(),
            label: "Example".into(),
            created_at: 42,
            model: String::new(),
            audio_path: Some("private.wav".into()),
            vector: vec![0.1, 0.2],
        };
        let response = archive_settings(
            vec![serde_json::json!({"device": "desktop", "last_seen": 21})],
            &[sample],
        );
        assert_eq!(response["enabled"], false);
        assert_eq!(response["capture_available"], false);
        assert_eq!(response["state"], "unavailable");
        assert!(response["listening_id"].is_null());
        assert!(response["conversation"].is_null());
        assert_eq!(response["devices"][0]["device"], "desktop");
        assert_eq!(response["voiceprints"][0]["id"], "sample-id");
        assert_eq!(response["voiceprints"][0]["model"], "legacy");
        assert!(response["voiceprints"][0].get("audio_path").is_none());
        assert!(response["voiceprints"][0].get("vector").is_none());
    }
}
