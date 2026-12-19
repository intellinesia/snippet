use super::{Daemon, live_from_handle};
use crate::{coordination::TaskStatus, envelope::Envelope, store::Store};

// resume_loaded_state persists this exact input with Running, before model I/O.
fn started(store: &Store, session: &str, request: &str) -> Result<bool, String> {
    store.with_connection(|db| db.query_row(
        "SELECT EXISTS(SELECT 1 FROM session_events WHERE session_id=?1 AND json_extract(payload_json,'$.kind')='user_input' AND json_extract(payload_json,'$.text')=?2)",
        [session, request], |r| r.get(0))).map_err(|e| e.to_string())
}

impl Daemon {
    pub(crate) async fn recover_work(
        &self,
        desk: &str,
        session: &str,
        profile: &str,
        event: &str,
    ) -> Result<&'static str, String> {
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
            if started(&self.store, session, &request)? {
                return Ok("already_started");
            }
            if wake.resolved_at.is_some() || wake.delivered_at.is_none() {
                return Err("event is not open and delivered".into());
            }
            task = self
                .store
                .open_task_of_session(session)
                .map_err(|e| e.to_string())?
                .filter(|t| t.status == TaskStatus::InProgress)
                .ok_or("no active task")?;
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
            if let Some(old) = sessions.remove(session) {
                old.join.abort();
            }
            let handle = self
                .start_role_aware(&cfg, sp.clone(), Some(request.clone()))
                .await;
            sessions.insert(
                session.to_owned(),
                live_from_handle(handle, Some(profile.to_owned())),
            );
        }
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            if started(&self.store, session, &request)? {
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
