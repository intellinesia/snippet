//! Experimental passive mic uplink. No playout, transcripts, or durable audio.
//! The route authenticates and owns the revocable room/device lease.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket};
use futures_util::{SinkExt, StreamExt, stream::SplitStream};
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, sleep_until, timeout, timeout_at};

use super::voice_duplex_budget::{Availability, BudgetError, DuplexBudget, DuplexMode};
use super::voice_duplex_wire::{DuplexSocket, Event};

const MIN_BYTES: usize = 640; // 20 ms PCM16 mono at 16 kHz.
const MAX_BYTES: usize = 3_200; // 100 ms.
const BYTES_PER_SEC: f64 = 32_000.0;
const BURST_BYTES: f64 = 8_000.0;
const MAX_FRAME_AGE: Duration = Duration::from_millis(250);
const COLD_START_LIMIT: Duration = Duration::from_secs(3);
const COLD_START_BYTES: usize = 16_000; // At most 500ms of consented opening audio.
const CONNECTED_LIMIT: Duration = Duration::from_secs(5 * 60);
const FRONTEND_LIMIT: Duration = Duration::from_secs(30 * 60);
const IDLE_LIMIT: Duration = Duration::from_secs(8);
const STATUS_SEND_LIMIT: Duration = Duration::from_millis(500);

struct Frame {
    bytes: axum::body::Bytes,
    arrived: Instant,
    activity: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    Stopped,
    Revoked,
    FrontendClosed,
    InvalidInput,
    RateLimited,
    ProviderUnavailable,
    BudgetExhausted,
    SessionExpired,
}

impl End {
    fn code(self) -> &'static str {
        match self {
            Self::Stopped => "stopped",
            Self::Revoked => "revoked",
            Self::FrontendClosed => "frontend_closed",
            Self::InvalidInput => "invalid_input",
            Self::RateLimited => "rate_limited",
            Self::ProviderUnavailable => "provider_unavailable",
            Self::BudgetExhausted => "budget_exhausted",
            Self::SessionExpired => "session_expired",
        }
    }
}

fn valid_frame(bytes: &[u8]) -> bool {
    (MIN_BYTES..=MAX_BYTES).contains(&bytes.len()) && bytes.len().is_multiple_of(2)
}

/// Energy gate only. Do not use it as VAD, speaker identity, or consent.
fn has_activity(bytes: &[u8]) -> bool {
    if !valid_frame(bytes) {
        return false;
    }
    let samples = bytes.len() / 2;
    let above = bytes
        .chunks_exact(2)
        .filter(|chunk| i16::from_le_bytes([chunk[0], chunk[1]]).unsigned_abs() >= 660)
        .count();
    // A single click/impulse must not open a billable connection.
    above * 8 >= samples
}

struct Pacer {
    last: Instant,
    credit: f64,
}

impl Pacer {
    fn new(now: Instant) -> Self {
        Self {
            last: now,
            credit: BURST_BYTES,
        }
    }

    fn accept(&mut self, now: Instant, bytes: usize) -> bool {
        let elapsed = now.saturating_duration_since(self.last);
        self.last = now;
        self.credit = (self.credit + elapsed.as_secs_f64() * BYTES_PER_SEC).min(BURST_BYTES);
        if self.credit < bytes as f64 {
            return false;
        }
        self.credit -= bytes as f64;
        true
    }
}

pub(super) async fn run(socket: WebSocket, api_key: Arc<str>, mut revoked: watch::Receiver<bool>) {
    let started = Instant::now();
    let (mut tx, rx) = socket.split();
    let (frame_tx, frame_rx) = mpsc::channel(8);
    let ready = Message::Text(json!({"type":"ready"}).to_string().into());
    let end = tokio::select! {
        biased;
        _ = wait_for_revoke(&mut revoked) => End::Revoked,
        _ = sleep_until(started + FRONTEND_LIMIT) => End::SessionExpired,
        end = async {
            match timeout(STATUS_SEND_LIMIT, tx.send(ready)).await {
                Ok(Ok(())) => {},
                _ => return End::FrontendClosed,
            }
            // Dropping either side drops all pending audio, upstream connects,
            // and provider sockets. Frontend cancellation is never queued
            // behind mic frames or a blocked upstream send.
            tokio::select! {
                biased;
                end = read_input(rx, frame_tx, started) => end,
                end = send_upstream(frame_rx, &api_key, started) => end,
            }
        } => end,
    };
    if end != End::FrontendClosed {
        let ended = Message::Text(
            json!({"type":"ended","reason":end.code()})
                .to_string()
                .into(),
        );
        let _ = timeout(STATUS_SEND_LIMIT, tx.send(ended)).await;
    }
}

async fn wait_for_revoke(revoked: &mut watch::Receiver<bool>) {
    loop {
        let stopped = *revoked.borrow_and_update();
        if stopped || revoked.changed().await.is_err() {
            return;
        }
    }
}

async fn read_input(
    mut rx: SplitStream<WebSocket>,
    tx: mpsc::Sender<Frame>,
    started: Instant,
) -> End {
    let mut pace = Pacer::new(started);
    while let Some(Ok(message)) = rx.next().await {
        match message {
            Message::Binary(bytes) => {
                if !valid_frame(&bytes) {
                    return End::InvalidInput;
                }
                let arrived = Instant::now();
                if !pace.accept(arrived, bytes.len()) {
                    return End::RateLimited;
                }
                let activity = has_activity(&bytes);
                // Keep a bounded, volatile queue during network stalls. Never
                // wait here, because this task also detects the client's close.
                let _ = tx.try_send(Frame {
                    bytes,
                    arrived,
                    activity,
                });
            }
            Message::Text(text) => {
                if text.len() <= 128
                    && serde_json::from_str::<Value>(&text)
                        .ok()
                        .and_then(|value| value.get("type").map(|v| v == "stop"))
                        == Some(true)
                {
                    return End::Stopped;
                }
                return End::InvalidInput;
            }
            Message::Close(_) => return End::FrontendClosed,
            _ => {}
        }
        tokio::task::yield_now().await;
    }
    End::FrontendClosed
}

async fn send_upstream(mut frames: mpsc::Receiver<Frame>, api_key: &str, started: Instant) -> End {
    let Ok(mut budget) = DuplexBudget::new(
        DuplexMode::Passive,
        CONNECTED_LIMIT,
        IDLE_LIMIT,
        started.elapsed(),
    ) else {
        return End::ProviderUnavailable;
    };
    // Not a provider session until a fresh frame indicates actual activity.
    let mut provider: Option<DuplexSocket> = None;
    let mut not_before = started;
    loop {
        let now = started.elapsed();
        let Ok(available) = budget.availability(now) else {
            return End::ProviderUnavailable;
        };
        if available == Availability::Capped {
            return End::BudgetExhausted;
        }
        if provider.is_some() && available == Availability::Idle {
            provider = None;
            not_before = Instant::now();
            if budget.disconnect(started.elapsed()).is_err() {
                return End::ProviderUnavailable;
            }
            continue;
        }
        let frame = if let Some(socket) = provider.as_mut() {
            let Some(deadline) = budget.stop_by().map(|value| started + value) else {
                return End::ProviderUnavailable;
            };
            tokio::select! {
                biased;
                _ = sleep_until(deadline) => continue,
                event = socket.next_event() => {
                    match event {
                        Ok(Event::Reconnect) => {
                            // Do not reopen for provider events. Drop this transport
                            // and wait for fresh local activity.
                            provider = None;
                            not_before = Instant::now();
                            if budget.disconnect(started.elapsed()).is_err() {
                                return End::ProviderUnavailable;
                            }
                        }
                        Ok(Event::Closed | Event::ProviderError) | Err(_) =>
                            return End::ProviderUnavailable,
                        Ok(_) => {}
                    }
                    continue;
                },
                frame = frames.recv() => frame,
            }
        } else {
            frames.recv().await
        };
        let Some(frame) = frame else {
            return End::FrontendClosed;
        };
        if frame.arrived < not_before || frame.arrived.elapsed() >= MAX_FRAME_AGE {
            continue;
        }
        if frame.activity {
            match budget.note_activity(started.elapsed()) {
                Ok(()) => {}
                Err(BudgetError::Capped) => return End::BudgetExhausted,
                Err(BudgetError::Idle) => continue,
                Err(_) => return End::ProviderUnavailable,
            }
        }
        if provider.is_none() {
            if !frame.activity {
                continue;
            }
            if budget.connect(started.elapsed()).is_err() {
                return End::ProviderUnavailable;
            }
            let Some(deadline) = budget.stop_by().map(|value| started + value) else {
                return End::ProviderUnavailable;
            };
            // Buffer only the opening utterance of this authorized dial. The
            // outer select drops it on revoke, stop, or frontend disconnect.
            let cold_deadline = deadline.min(frame.arrived + COLD_START_LIMIT);
            let mut buffered_bytes = frame.bytes.len();
            let mut opening = vec![frame.bytes];
            let dial = DuplexSocket::connect(
                api_key,
                "Listen passively. Do not act, speak or summarize.",
                DuplexMode::Passive,
            );
            tokio::pin!(dial);
            let mut socket = loop {
                tokio::select! {
                    biased;
                    _ = sleep_until(cold_deadline) => {
                        if budget.usage(started.elapsed()).is_ok_and(|elapsed| elapsed >= CONNECTED_LIMIT) {
                            return End::BudgetExhausted;
                        }
                        return End::ProviderUnavailable;
                    },
                    result = &mut dial => match result {
                        Ok(socket) => break socket,
                        Err(_) => return End::ProviderUnavailable,
                    },
                    next = frames.recv() => {
                        let Some(next) = next else { return End::FrontendClosed; };
                        if next.arrived.elapsed() < MAX_FRAME_AGE
                            && buffered_bytes + next.bytes.len() <= COLD_START_BYTES
                        {
                            buffered_bytes += next.bytes.len();
                            opening.push(next.bytes);
                        }
                    },
                }
            };
            for chunk in opening {
                // The opening is kept within a separate, hard cold-start
                // window rather than the normal live-frame TTL.
                // Never flush this buffer to any later connection.
                if Instant::now() >= cold_deadline || !budget.can_listen(started.elapsed()) {
                    return End::ProviderUnavailable;
                }
                match timeout_at(cold_deadline, socket.send_pcm(&chunk)).await {
                    Ok(Ok(())) => {}
                    _ => return End::ProviderUnavailable,
                }
            }
            provider = Some(socket);
            continue;
        }
        // The ordinary live path never sends stale audio.
        if frame.arrived.elapsed() >= MAX_FRAME_AGE || !budget.can_listen(started.elapsed()) {
            continue;
        }
        let (Some(socket), Some(deadline)) = (
            provider.as_mut(),
            budget.stop_by().map(|value| started + value),
        ) else {
            return End::ProviderUnavailable;
        };
        let deadline = deadline.min(frame.arrived + MAX_FRAME_AGE);
        if Instant::now() >= deadline {
            continue;
        }
        match timeout_at(deadline, socket.send_pcm(&frame.bytes)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => return End::ProviderUnavailable,
            Err(_) => {
                // A cancelled send may have partially written a frame. Drop the
                // connection; never reuse it after a frame or policy expiry.
                provider = None;
                not_before = Instant::now();
                if budget.disconnect(started.elapsed()).is_err() {
                    return End::ProviderUnavailable;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn energy_gate_rejects_silence_impulses_and_malformed_pcm() {
        let mut frame = vec![0u8; MIN_BYTES];
        assert!(!has_activity(&frame));
        frame[..2].copy_from_slice(&i16::MIN.to_le_bytes());
        assert!(!has_activity(&frame));
        for sample in frame.chunks_exact_mut(2).take(40) {
            sample.copy_from_slice(&(-1000i16).to_le_bytes());
        }
        assert!(has_activity(&frame));
        frame.push(255);
        assert!(!has_activity(&frame));
        assert!(!valid_frame(&[0; 638]));
        assert!(!valid_frame(&[0; 3202]));
    }

    #[test]
    fn pacing_has_a_bounded_burst_and_replenishes_at_recording_rate() {
        let now = Instant::now();
        let mut pace = Pacer::new(now);
        assert!(pace.accept(now, MAX_BYTES));
        assert!(pace.accept(now, MAX_BYTES));
        assert!(!pace.accept(now, MAX_BYTES));
        assert!(pace.accept(now + Duration::from_millis(100), MAX_BYTES));
    }
}
