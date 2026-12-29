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
            && let Some(_pass) = d.queue_pass().await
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
            stall::sweep(&d.store, at, stall::probe_session);
            // The sweep records each nudge before it is sent.
            if let Some(_pass) = d.queue_pass().await {
                for (session, notice) in stall::owed_sweep(&d.store, at) {
                    d.deliver_or_log(&session, crate::harness::LoopInput::UserMessage(notice))
                        .await;
                }
            }
        }
        if sweeps % 30 == 0 {
            super::handoff::sweep_pending(&d).await;
        }
        sweeps += 1;
    }
}

async fn alert_lead(d: &Shared, body: &str) {
    let text = crate::envelope::Envelope::new("disk_alert")
        .child("summary", body)
        .child("instructions", "Free space is running out. Route cleanup to a desk (stale worktrees, cargo target dirs) or tell the user.")
        .render();
    if let Err(error) = super::lead::wake_lead(d, text).await {
        eprintln!("[disk] alert did not reach Lead: {error}");
    }
}
