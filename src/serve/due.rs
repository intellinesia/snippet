//! Timed follow-ups share one clock. Present the desk batch before its fallback.

use super::{Shared, direct};
use std::time::Duration;

const DESK_FALLBACK_TICKS: u64 = 15;

pub(crate) async fn due_loop(d: Shared) {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut sweeps = 0u64;
    loop {
        tick.tick().await;
        let now = chrono::Utc::now().to_rfc3339();
        direct::present_desk_batches(&d, &now).await;
        if sweeps % DESK_FALLBACK_TICKS == 0 {
            direct::run_desk_fallbacks(&d.store, &now, direct::fallback_still_pending);
        }
        sweeps += 1;
    }
}
