use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::config::SnippetConfig;
use crate::llm::RateLimitSnapshot;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Route {
    Memory,
    Lead,
    Inbox,
    Lanes,
}

impl Route {
    pub const ALL: [Route; 4] = [Route::Memory, Route::Lead, Route::Inbox, Route::Lanes];

    pub fn key(self) -> &'static str {
        match self {
            Route::Memory => "memory",
            Route::Lead => "lead",
            Route::Inbox => "inbox",
            Route::Lanes => "lanes",
        }
    }

    pub fn parse(key: &str) -> Option<Route> {
        Route::ALL.into_iter().find(|r| r.key() == key)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RoutingConfig {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub memory: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lead: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inbox: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lanes: Vec<String>,
}

impl RoutingConfig {
    pub fn is_empty(&self) -> bool {
        Route::ALL.iter().all(|r| self.get(*r).is_empty())
    }

    pub fn get(&self, route: Route) -> &[String] {
        match route {
            Route::Memory => &self.memory,
            Route::Lead => &self.lead,
            Route::Inbox => &self.inbox,
            Route::Lanes => &self.lanes,
        }
    }

    pub fn set(&mut self, route: Route, profiles: Vec<String>) {
        let slot = match route {
            Route::Memory => &mut self.memory,
            Route::Lead => &mut self.lead,
            Route::Inbox => &mut self.inbox,
            Route::Lanes => &mut self.lanes,
        };
        *slot = profiles;
    }
}

pub fn configured(cfg: &SnippetConfig, route: Route) -> Vec<String> {
    let mut names: Vec<String> = cfg.routing.get(route).to_vec();
    if names.is_empty() && route == Route::Lanes {
        names.extend(cfg.delegate_setup.clone());
    }
    let exists = |n: &String| cfg.setups.as_ref().is_some_and(|s| s.contains_key(n));
    let mut seen = Vec::new();
    for n in names {
        if exists(&n) && !seen.contains(&n) {
            seen.push(n);
        }
    }
    seen
}

pub fn candidates(cfg: &SnippetConfig, route: Route) -> Vec<String> {
    configured(cfg, route)
        .into_iter()
        .filter(|n| limited_until(n).is_none())
        .collect()
}

pub fn next_after(cfg: &SnippetConfig, route: Route, current: &str) -> Option<String> {
    let all = configured(cfg, route);
    if all.is_empty() {
        return None;
    }
    let start = all
        .iter()
        .position(|n| n == current)
        .map(|i| i + 1)
        .unwrap_or(0);
    all.iter()
        .cycle()
        .skip(start)
        .take(all.len())
        .find(|n| n.as_str() != current && limited_until(n).is_none())
        .cloned()
}

pub fn alternatives(cfg: &SnippetConfig, current: &str) -> Vec<String> {
    cfg.setups
        .as_ref()
        .map(|s| {
            s.keys()
                .filter(|n| n.as_str() != current && limited_until(n).is_none())
                .cloned()
                .collect()
        })
        .unwrap_or_default()
}

fn limited() -> &'static Mutex<HashMap<String, i64>> {
    static LIMITED: OnceLock<Mutex<HashMap<String, i64>>> = OnceLock::new();
    LIMITED.get_or_init(Default::default)
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

pub fn mark_limited(profile: &str, until: i64) {
    if profile.is_empty() {
        return;
    }
    let until = until.max(now() + 60);
    let mut map = limited().lock().unwrap();
    let slot = map.entry(profile.to_string()).or_insert(until);
    *slot = (*slot).max(until);
}

pub fn limited_until(profile: &str) -> Option<i64> {
    let mut map = limited().lock().unwrap();
    match map.get(profile).copied() {
        Some(until) if until > now() => Some(until),
        Some(_) => {
            map.remove(profile);
            None
        }
        None => None,
    }
}

pub fn limited_now() -> HashMap<String, i64> {
    let now = now();
    let mut map = limited().lock().unwrap();
    map.retain(|_, until| *until > now);
    map.clone()
}

pub fn limit_in(
    result: &Result<crate::harness::HarnessOutcome, crate::tools::ToolError>,
) -> Option<String> {
    let message = match result {
        Err(e) => e.to_string(),
        Ok(outcome) => match outcome.events.last() {
            Some(crate::harness::HarnessEvent::ModelError { message }) => message.clone(),
            _ => return None,
        },
    };
    is_limit_error(&message).then_some(message)
}

pub fn reset_label(at: i64) -> String {
    chrono::DateTime::from_timestamp(at, 0)
        .map(|t| t.with_timezone(&chrono::Local).format("%H:%M").to_string())
        .unwrap_or_else(|| "soon".to_string())
}

/// What a failed model request means for the session: a limit pauses it,
/// billing and auth walls fail it until someone acts, transient errors retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    Limit,
    Billing,
    Auth,
    Transient,
    Fatal,
}

const BILLING_CODES: &[&str] = &[
    "insufficient_quota",
    "credits_required",
    "model_requires_usage_credits",
    "billing_hard_limit_reached",
    "billing_not_active",
    "payment_required",
    "billing_error",
];

const AUTH_CODES: &[&str] = &[
    "authentication_failed",
    "authentication_error",
    "permission_error",
    "invalid_api_key",
];

const LIMIT_CODES: &[&str] = &[
    "rate_limit_exceeded",
    "rate_limit_error",
    "rate_limit",
    "resource_exhausted",
];

// Quota/credit codes are ambiguous without a reset: the same code can mean a
// hard billing wall or the end of a usage window. A provider-supplied reset
// disambiguates those, but it must never soften an explicit payment wall.
const RESETTABLE_QUOTA_CODES: &[&str] = &[
    "insufficient_quota",
    "credits_required",
    "model_requires_usage_credits",
];

fn classify(status: Option<u16>, code: Option<&str>, retryable: bool, message: &str) -> ErrorClass {
    let code = code.map(str::to_ascii_lowercase);
    let code = code.as_deref();
    if status == Some(402) || code.is_some_and(|c| BILLING_CODES.contains(&c)) {
        return ErrorClass::Billing;
    }
    if code.is_some_and(|c| AUTH_CODES.contains(&c)) {
        return ErrorClass::Auth;
    }
    match status {
        Some(429) => ErrorClass::Limit,
        Some(401 | 403) => ErrorClass::Auth,
        Some(_) if retryable => ErrorClass::Transient,
        Some(_) => ErrorClass::Fatal,
        None if code.is_some_and(|c| LIMIT_CODES.contains(&c)) => ErrorClass::Limit,
        None if is_limit_error(message) => ErrorClass::Limit,
        None if retryable => ErrorClass::Transient,
        None => ErrorClass::Fatal,
    }
}

pub fn classify_with_reset(
    status: Option<u16>,
    code: Option<&str>,
    retryable: bool,
    message: &str,
    resets_at: Option<i64>,
) -> ErrorClass {
    let resettable_quota = resets_at.is_some_and(|at| at > 0)
        && status != Some(402)
        && code
            .map(str::to_ascii_lowercase)
            .is_some_and(|c| RESETTABLE_QUOTA_CODES.contains(&c.as_str()));
    if resettable_quota {
        return ErrorClass::Limit;
    }
    classify(status, code, retryable, message)
}

impl ErrorClass {
    pub fn why(self, resets_at: Option<i64>) -> crate::harness::StatusWhy {
        use crate::harness::StatusWhy;
        match self {
            Self::Limit => StatusWhy::Limit { resets_at },
            Self::Billing => StatusWhy::Billing,
            Self::Auth => StatusWhy::Auth,
            Self::Transient => StatusWhy::GaveUp,
            Self::Fatal => StatusWhy::Fatal,
        }
    }
}

pub fn is_limit_error(message: &str) -> bool {
    let m = message.to_ascii_lowercase();
    if m.contains("context") && !m.contains("rate") && !m.contains("usage") {
        return false;
    }
    m.starts_with("rate limited")
        || m.contains("rate limit")
        || m.contains("rate_limit")
        || m.contains("usage limit")
        || (m.contains("hit your") && m.contains("limit"))
        || m.contains("limit reached")
        || m.contains("too many requests")
        || m.contains("resource_exhausted")
        || m.contains("resource exhausted")
        || m.contains("quota")
        || m.contains(" 429")
        || m.starts_with("429")
}

const SHORT_WINDOW_MINUTES: i64 = 300;
const UNKNOWN_RESET_SECS: i64 = 300;

pub fn reset_from(snapshot: Option<&RateLimitSnapshot>) -> i64 {
    // No structured reset: re-probe soon rather than lock the profile for an hour on a short throttle.
    let fallback = now() + UNKNOWN_RESET_SECS;
    let Some(snap) = snapshot else {
        return fallback;
    };
    let windows: Vec<_> = [snap.primary.as_ref(), snap.secondary.as_ref()]
        .into_iter()
        .flatten()
        .filter(|w| w.resets_at > now())
        .collect();
    windows
        .iter()
        .filter(|w| w.used_percent >= 95.0)
        .map(|w| w.resets_at)
        .max()
        .or_else(|| {
            windows
                .iter()
                .filter(|w| w.window_minutes <= SHORT_WINDOW_MINUTES)
                .map(|w| w.resets_at)
                .min()
        })
        .unwrap_or(fallback)
}

#[derive(Debug, Clone)]
pub struct LimitHit {
    pub session_id: String,
    pub message: String,
    pub resets_at: i64,
}

fn sender() -> &'static OnceLock<mpsc::UnboundedSender<LimitHit>> {
    static TX: OnceLock<mpsc::UnboundedSender<LimitHit>> = OnceLock::new();
    &TX
}

pub fn subscribe() -> Option<mpsc::UnboundedReceiver<LimitHit>> {
    let (tx, rx) = mpsc::unbounded_channel();
    sender().set(tx).ok().map(|_| rx)
}

pub fn report(hit: LimitHit) {
    if let Some(tx) = sender().get() {
        let _ = tx.send(hit);
    }
}

#[cfg(test)]
mod tests {
    use super::{ErrorClass, classify};

    #[test]
    fn classify_reads_status_and_code_before_prose() {
        assert_eq!(
            classify(Some(429), Some("credits_required"), false, ""),
            ErrorClass::Billing
        );
        assert_eq!(
            classify(Some(429), Some("insufficient_quota"), false, ""),
            ErrorClass::Billing
        );
        assert_eq!(classify(Some(402), None, false, ""), ErrorClass::Billing);
        assert_eq!(
            classify(Some(429), Some("rate_limit"), false, ""),
            ErrorClass::Limit
        );
        assert_eq!(
            classify(Some(403), None, false, "out of credits"),
            ErrorClass::Auth
        );
        assert_eq!(
            classify(None, Some("billing_error"), false, ""),
            ErrorClass::Billing
        );
        assert_eq!(
            classify(None, Some("RESOURCE_EXHAUSTED"), true, ""),
            ErrorClass::Limit
        );
        assert_eq!(
            classify(Some(503), None, true, "rate limit"),
            ErrorClass::Transient
        );
        assert_eq!(classify(Some(400), None, false, ""), ErrorClass::Fatal);
        assert_eq!(
            classify(None, None, false, "You've hit your session limit"),
            ErrorClass::Limit
        );
    }

    #[test]
    fn resettable_credit_and_quota_limits_do_not_open_billing_walls() {
        use super::classify_with_reset;

        for code in [
            "credits_required",
            "insufficient_quota",
            "model_requires_usage_credits",
        ] {
            assert_eq!(
                classify_with_reset(Some(429), Some(code), false, "", Some(1_800_000_000)),
                ErrorClass::Limit,
                "{code} with a reset is a usage window"
            );
            assert_eq!(
                classify_with_reset(Some(429), Some(code), false, "", None),
                ErrorClass::Billing,
                "{code} without a reset remains a billing stop"
            );
        }
        assert_eq!(
            classify_with_reset(
                Some(429),
                Some("billing_hard_limit_reached"),
                false,
                "",
                Some(1_800_000_000)
            ),
            ErrorClass::Billing
        );
        assert_eq!(
            classify_with_reset(
                Some(402),
                Some("credits_required"),
                false,
                "",
                Some(1_800_000_000)
            ),
            ErrorClass::Billing
        );
    }
}
