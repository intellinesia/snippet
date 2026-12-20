//! Timed follow-ups share one clock. Present the desk batch before its fallback.

use super::{Shared, blocked, direct, disk, stall};
use std::time::Duration;

const DESK_FALLBACK_TICKS: u64 = 15;

pub(crate) async fn due_loop(d: Shared) {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut sweeps = 0u64;
    let mut disk_watch = disk::Watch::default();
    let home = crate::config::snippet_home();
    loop {
        tick.tick().await;
        let at = chrono::Utc::now();
        let now = at.to_rfc3339();
        direct::present_desk_batches(&d, &now).await;
        if sweeps % 5 == 0 {
            super::limit_resume::sweep(&d, at).await;
        }
        if sweeps % DESK_FALLBACK_TICKS == 0 {
            direct::run_desk_fallbacks(&d.store, &now, |f| {
                direct::fallback_still_pending(&d.store, f)
            });
        }
        if sweeps % 600 == 0 {
            blocked::blocked_sweep(&d.store, at, stall::probe_session);
        }
        if sweeps % 60 == 0
            && let Some(space) = disk::statvfs(&home)
            && let Some(body) = disk_watch.observe(&d.store, &home, space, at, disk::min_free_pct())
        {
            alert_lead(&d, &body).await;
        }
        if sweeps % 600 == 0 {
            tokio::task::spawn_blocking(crate::scratch::sweep_all);
        }
        if sweeps % 30 == 0 {
            stall::not_started_sweep(&d.store, at, stall::probe_session);
        }
        if sweeps % 60 == 0
            && !crate::mission_autonomy::in_quiet_hours(&crate::mission_autonomy::load().settings)
        {
            stall::invisible_ask_sweep(&d.store, at);
        }
        if sweeps % 2 == 0 {
            for (session, notice) in legacy_chases(&d.store, at, stall::probe_session) {
                d.deliver(&session, crate::harness::LoopInput::UserMessage(notice))
                    .await;
            }
        }
        sweeps += 1;
    }
}

/// The optional obligation ladder owns both task and owed-reply chases when
/// enabled. The legacy clock must not spend another wake for the same debt.
fn legacy_chases(
    store: &crate::store::Store,
    at: chrono::DateTime<chrono::Utc>,
    probe: impl Fn(&str) -> Option<stall::SessionProbe>,
) -> Vec<(String, String)> {
    if store
        .load_control_settings()
        .is_ok_and(|s| s.obligation_chase)
    {
        return Vec::new();
    }
    stall::sweep(store, at, probe);
    stall::owed_sweep(store, at)
}

async fn alert_lead(d: &Shared, body: &str) {
    let text = crate::envelope::Envelope::new("disk_alert")
        .child("summary", body)
        .child("instructions", "Free space is running out. Route cleanup to a desk (stale worktrees, cargo target dirs) or tell the user.")
        .render();
    if super::lead::open_lead(d, None).await.is_ok() {
        d.deliver_wake(
            crate::lead::SESSION_ID,
            crate::harness::LoopInput::UserMessage(text),
        )
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Store;

    #[test]
    fn owed_reply_has_one_waking_path_in_either_mode() {
        for obligation_chase in [false, true] {
            let store = Store::open_in_memory().unwrap();
            store
                .save_control_settings(&crate::lead::ControlSettings {
                    obligation_chase,
                    ..Default::default()
                })
                .unwrap();
            let asked = "2026-12-15T10:00:00Z";
            let at = "2026-12-15T10:21:00Z";
            let mut extra = serde_json::Map::new();
            extra.insert("kind".into(), "question".into());
            let question = store
                .send_direct_message_typed(
                    ("agent", "asker"),
                    ("agent", "answerer"),
                    "Did the artifact arrive?",
                    "ask",
                    asked,
                    None,
                    None,
                    None,
                    extra,
                )
                .unwrap();
            let notices = legacy_chases(&store, at.parse().unwrap(), |_| None);
            assert_eq!(notices.len(), if obligation_chase { 0 } else { 1 });
            // The production Lead loop always projects but only advances the
            // obligation ladder in chase mode.
            store.project_obligations(at).unwrap();
            if obligation_chase {
                assert_eq!(store.obligation_sweep(at, 100).unwrap().sent, 1);
                assert_eq!(store.obligation_sweep(at, 100).unwrap().sent, 0);
                let batches = store.due_desk_batches(at).unwrap();
                let notices: Vec<_> = batches
                    .iter()
                    .flat_map(|b| &b.events)
                    .filter(|e| e.kind == "obligation")
                    .collect();
                assert_eq!(notices.len(), 1);
                let wake = notices[0];
                assert!(wake.wake);
                assert_eq!(wake.agent_id, "answerer");
                assert_eq!(
                    wake.reply_thread.as_deref(),
                    Some(question.thread_id.as_str())
                );
            } else {
                assert!(legacy_chases(&store, at.parse().unwrap(), |_| None).is_empty());
            }
            let desk_wakes: i64 = store
                .with_connection(|c| {
                    c.query_row(
                "SELECT COUNT(*) FROM desk_inbox WHERE kind='obligation' AND agent_id='answerer'",
                [], |r| r.get(0),
            )
                })
                .unwrap();
            assert_eq!(desk_wakes, if obligation_chase { 1 } else { 0 });
        }
    }
}
