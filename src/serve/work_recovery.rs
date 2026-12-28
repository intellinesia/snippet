use super::{Daemon, live_from_handle};
use std::{
    collections::HashSet,
    sync::{LazyLock, Mutex},
};

use crate::{
    coordination::{TaskStatus, desk_inbox::DeskEvent},
    envelope::Envelope,
    store::Store,
};

static IN_FLIGHT: LazyLock<Mutex<HashSet<(String, String)>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

struct InFlight((String, String));

impl InFlight {
    fn claim(session: &str, event: &str) -> Result<Self, String> {
        let mut active = IN_FLIGHT
            .lock()
            .map_err(|_| "recovery registry unavailable")?;
        if active.iter().any(|(s, e)| s == session || e == event) {
            return Err("recovery already in flight; retry with the same re=".into());
        }
        let key = (session.to_owned(), event.to_owned());
        active.insert(key.clone());
        Ok(Self(key))
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if let Ok(mut active) = IN_FLIGHT.lock() {
            active.remove(&self.0);
        }
    }
}

// An exact task-room event or structured evidence from the stored source,
// never a task/session name in the event's free-form summary.
fn review_wake_matches(
    store: &Store,
    wake: &DeskEvent,
    task_id: &str,
    task_thread: &str,
    session: &str,
) -> Result<bool, String> {
    if !wake.wake || crate::coordination::desk_inbox::is_relay_kind(&wake.kind) {
        return Ok(false);
    }
    let event_task = wake.payload["task_id"].as_str();
    let event_session = wake.payload["session_id"].as_str();
    if event_task.is_some_and(|id| id != task_id) || event_session.is_some_and(|id| id != session) {
        return Ok(false);
    }
    if wake.thread_id.as_deref() == Some(task_thread)
        || (wake.kind == "task_report"
            && event_task == Some(task_id)
            && event_session == Some(session))
    {
        return Ok(true);
    }
    let Some(source_ref) = wake.source_ref.as_deref() else {
        return Ok(false);
    };
    let source = store.event_by_id(source_ref).map_err(|e| e.to_string())?;
    Ok(source.is_some_and(|e| {
        wake.thread_id.as_deref() == Some(e.thread_id.as_str())
            && !crate::coordination::unsend::is_unsent(&e.payload)
            && e.payload["reaction"].as_str().is_none()
            && ((e.actor_kind == "session" && e.actor_id == session)
                || (e.actor_kind == "human" && e.payload["about_task"].as_str() == Some(task_id)))
    }))
}

// A recovery receipt starts with the escaped event attribute. Ignore the
// profile (including for old receipts) so a changed model cannot replay it.
fn started(store: &Store, session: &str, event: &str) -> Result<bool, String> {
    let tag = Envelope::new("desk_recovery").attr("event", event).render();
    let prefix = tag.strip_suffix("/>").expect("empty envelope ends with />");
    store
        .with_connection(|db| {
            db.query_row(
                "SELECT EXISTS(SELECT 1 FROM session_events WHERE session_id=?1
         AND json_extract(payload_json,'$.kind')='user_input'
         AND (instr(json_extract(payload_json,'$.text'),?2 || ' ') = 1
              OR instr(json_extract(payload_json,'$.text'),?2 || '>') = 1))",
                [session, prefix],
                |r| r.get(0),
            )
        })
        .map_err(|e| e.to_string())
}

impl Daemon {
    pub(crate) async fn recover_work(
        &self,
        desk: &str,
        session: &str,
        profile: &str,
        event: &str,
    ) -> Result<&'static str, String> {
        let review = crate::review_limits::source().is_some();
        let _in_flight = InFlight::claim(session, event)?;
        self.reload_config().await;
        let (sp, folder) = self.load_session_workspace_in(session)?;
        let cfg = {
            let c = self.config.lock().unwrap();
            let mut w = c.for_workspace(folder);
            w.model = c
                .setups
                .as_ref()
                .and_then(|m| m.get(profile))
                .cloned()
                .ok_or_else(|| format!("no such profile {profile}"))?;
            w.active_setup = Some(profile.to_owned());
            w
        };
        let request=Envelope::new("desk_recovery").attr("event",event).attr("profile",profile)
            .child("note","Resume the current task from the last checkpoint. Preserve existing work and check completed actions before repeating them.").render();
        let task;
        {
            let mut sessions = self.sessions.lock().await;
            crate::mission_tools::desk_managed_session(&self.store, desk, session)?;
            let wake = self
                .store
                .get_desk_event(desk, event)
                .map_err(|e| e.to_string())?
                .ok_or("unknown desk event")?;
            if !review && started(&self.store, session, event)? {
                return Ok("already_started");
            }
            task = self
                .store
                .open_task_of_session(session)
                .map_err(|e| e.to_string())?
                .filter(|t| t.status == TaskStatus::InProgress)
                .ok_or("no active task")?;
            if review {
                if !review_wake_matches(&self.store, &wake, &task.id, &task.thread_id, session)? {
                    return Err(
                        "review recovery requires an event for this task and session".into(),
                    );
                }
                if started(&self.store, session, event)? {
                    return Ok("already_started");
                }
            }
            if wake.resolved_at.is_some() || wake.delivered_at.is_none() {
                return Err("event is not open and delivered".into());
            }
            let holder = self
                .store
                .list_task_agents(&task.id)
                .map_err(|e| e.to_string())?
                .into_iter()
                .find(|m| m.status == "active" && m.removed_at.is_none());
            if holder.is_none_or(|m| {
                m.agent_id != desk
                    || m.work_session_id
                        .as_deref()
                        .is_some_and(|s| !s.is_empty() && s != session)
            }) {
                return Err("desk does not hold this task turn".into());
            }
            let row = self
                .store
                .get_session_row(session)
                .map_err(|e| e.to_string())?
                .ok_or("missing session")?;
            if !matches!(row.status.as_str(), "idle" | "failed")
                || row.settled_at.is_some()
                || row.kind == "inbox"
                || row.role == "lead"
            {
                return Err("recovery requires an idle or failed work session".into());
            }
            if self.daemon_draining() {
                return Err("daemon is draining; recovery start held and retryable".into());
            }
            if let Some(old) = sessions.remove(session) {
                old.join.abort();
            }
            let admission_ns = crate::serve::maintenance::timestamp_ns(chrono::Utc::now());
            let handle = self
                .start_role_aware(&cfg, sp.clone(), Some(request.clone()))
                .await;
            let live = live_from_handle(handle, Some(profile.to_owned()));
            live.last_start_admission_ns
                .store(admission_ns, std::sync::atomic::Ordering::Release);
            sessions.insert(session.to_owned(), live);
        }
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            if started(&self.store, session, event)? {
                self.store
                    .update_task_by(&task.id, &chrono::Utc::now().to_rfc3339(), desk, |t| {
                        if t.status == TaskStatus::InProgress && t.session_id == session {
                            t.profile = Some(profile.to_owned());
                        }
                    })
                    .map_err(|e| e.to_string())?;
                crate::session::write_session_profile_in(&self.store, &sp, profile);
                return Ok("started");
            }
        }
        Err("start unconfirmed; event left open, retry with the same re=".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::desk_inbox::NewDeskEvent;
    use serde_json::json;

    const AT: &str = "2026-12-20T10:00:00Z";

    #[test]
    fn review_recovery_accepts_exact_task_evidence_and_rejects_lookalikes() {
        let db = Store::open_in_memory().unwrap();
        let enqueue = |kind: &str, thread: &str, payload: serde_json::Value| {
            db.enqueue_desk_event(
                &NewDeskEvent {
                    agent_id: "scout".into(),
                    kind: kind.into(),
                    thread_id: Some(thread.into()),
                    summary: "Task t work session s reportedly stopped".into(),
                    payload: Some(payload),
                    wake: true,
                    ..Default::default()
                },
                AT,
            )
            .unwrap()
        };
        let matches =
            |event: &DeskEvent| review_wake_matches(&db, event, "t", "task-room", "s").unwrap();
        assert!(matches(&enqueue(
            "task_report",
            "task-room",
            json!({"task_id":"t","session_id":"s"})
        )));
        assert!(matches(&enqueue(
            "task_report",
            "other-room",
            json!({"task_id":"t","session_id":"s"})
        )));
        assert!(!matches(&enqueue("dm", "other-room", json!({}))));
        assert!(!matches(&enqueue(
            "task_report",
            "task-room",
            json!({"task_id":"other","session_id":"s"})
        )));
        assert!(!matches(&enqueue(
            "task_report",
            "task-room",
            json!({"task_id":"t","session_id":"other"})
        )));
        assert!(!matches(&enqueue("approval", "task-room", json!({}))));
    }

    #[test]
    fn recovery_receipt_and_in_flight_claim_are_profile_independent() {
        let db = Store::open_in_memory().unwrap();
        let session = "review-recovery-receipt-s";
        let event = "ev-review-recovery-receipt";
        db.import_session(
            session,
            "wk",
            &crate::harness::HarnessState::blank("/tmp", None),
            &crate::conversations::SessionExtras::default(),
        )
        .unwrap();
        let first = InFlight::claim(session, event).unwrap();
        assert!(InFlight::claim("another-session", event).is_err());
        assert!(InFlight::claim(session, "another-event").is_err());
        drop(first);
        assert!(!started(&db, session, event).unwrap());
        // Old builds put profile after the event attribute in this durable input.
        let request = Envelope::new("desk_recovery")
            .attr("event", event)
            .attr("profile", "previous-profile")
            .child("note", "Recover existing work.")
            .render();
        db.with_connection(|c| c.execute(
            "INSERT INTO session_events(session_id,ordinal,payload_json,created_at) VALUES(?1,1,?2,?3)",
            rusqlite::params![session,json!({"kind":"user_input","text":request}).to_string(),AT],
        )).unwrap();
        assert!(started(&db, session, event).unwrap());
        assert!(!started(&db, session, "ev-review").unwrap());
        assert!(!started(&db, "another-session", event).unwrap());
    }
}
