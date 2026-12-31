//! Secret guard for canvas history: ops are append-only and permanent, so secret values never enter them.

use std::sync::OnceLock;

use regex::Regex;

use super::html::DomOp;
use super::model::{CanvasError, Op};

struct Pattern {
    kind: &'static str,
    re: Regex,
    needs_mixed: bool,
}

fn patterns() -> &'static [Pattern] {
    static P: OnceLock<Vec<Pattern>> = OnceLock::new();
    P.get_or_init(|| {
        let p = |kind, re: &str, needs_mixed| Pattern {
            kind,
            re: Regex::new(re).expect("valid secret regex"),
            needs_mixed,
        };
        vec![
            p("a private key block", r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----", false),
            p("an AWS access key id", r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b", false),
            p("a GitHub token", r"\b(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{22,})", false),
            p("a Slack token", r"\bxox[abposr]-[A-Za-z0-9-]{10,}", false),
            p("an API secret key", r"\b(?:sk|rk)[-_](?:live_|test_|ant-|proj-)?[A-Za-z0-9_-]{20,}", true),
            p("a Google API key", r"\bAIza[0-9A-Za-z_-]{35}\b", false),
            p(
                "a JSON web token",
                r"\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}",
                false,
            ),
            p("a bearer token", r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{20,}", true),
            p(
                "a credential in a URL query",
                r#"(?i)[?&](?:access_token|refresh_token|token|api_key|apikey|key|secret|client_secret|signature|sig|password|auth)=[^&\s"'<>\[]{8,}"#,
                true,
            ),
            p(
                "credentials in a URL",
                r#"(?i)\b[a-z][a-z0-9+.-]*://[^/\s:@"'<>]+:[^/\s@"'<>\[]{3,}@"#,
                false,
            ),
            p(
                "a password or key assignment",
                r#"(?i)\b(?:password|passwd|secret|api[_-]?key|client[_-]?secret|access[_-]?token|private[_-]?key)\b"?\s*[:=]\s*["']?[^\s"'<>\[&]{8,}"#,
                true,
            ),
        ]
    })
}

fn mixed(s: &str) -> bool {
    s.bytes().any(|b| b.is_ascii_digit()) && s.bytes().any(|b| b.is_ascii_alphabetic())
}

fn marker_count(text: &str, marker: &str) -> usize {
    text.matches(marker).count()
}

/// The vault marker newly introduced by scrubbing, if any: `[vault:NAME]` or `[secret:NAME]`.
fn vault_hit(text: &str, scrubbed: &str) -> Option<String> {
    if scrubbed == text {
        return None;
    }
    for prefix in ["[vault:", "[secret:"] {
        let mut rest = scrubbed;
        while let Some(i) = rest.find(prefix) {
            let tail = &rest[i..];
            if let Some(end) = tail.find(']') {
                let marker = &tail[..=end];
                if marker_count(scrubbed, marker) > marker_count(text, marker) {
                    return Some(marker.to_string());
                }
                rest = &tail[end + 1..];
            } else {
                break;
            }
        }
    }
    Some("a stored secret".to_string())
}

/// Reject text carrying a known vault value or a secret-shaped string; the error names the place, never the value.
pub fn check_text(
    place: &str,
    text: &str,
    scrub: &dyn Fn(&str) -> String,
) -> Result<(), CanvasError> {
    if text.is_empty() {
        return Ok(());
    }
    if let Some(marker) = vault_hit(text, &scrub(text)) {
        return Err(CanvasError::SecretRejected(format!(
            "{place} contains the value of {marker}; write the placeholder {marker} or leave it out"
        )));
    }
    for pat in patterns() {
        let hit = pat
            .re
            .find_iter(text)
            .any(|m| !pat.needs_mixed || mixed(m.as_str()));
        if hit {
            return Err(CanvasError::SecretRejected(format!(
                "{place} looks like it contains {}; canvas history is permanent, so use a `[vault:NAME]` placeholder or a masked value such as `sk-…last4`",
                pat.kind
            )));
        }
    }
    Ok(())
}

fn op_texts(op: &Op) -> (String, Vec<&str>) {
    match op {
        Op::CreateFrame {
            title, html, id, ..
        } => (
            format!("create_frame `{}`", id.as_deref().unwrap_or(title)),
            vec![title.as_str(), html.as_str()],
        ),
        Op::SetHtml { frame_id, html } => (format!("set_html `{frame_id}`"), vec![html.as_str()]),
        Op::Dom { frame_id, dom } => {
            let place = format!("dom `{frame_id}`");
            let texts = match dom {
                DomOp::Patch {
                    attrs, style, text, ..
                } => attrs
                    .iter()
                    .chain(style.iter())
                    .filter_map(|(_, v)| v.as_deref())
                    .chain(text.as_deref())
                    .collect(),
                DomOp::Insert { html, .. } => vec![html.as_str()],
                DomOp::Remove { .. } | DomOp::Move { .. } => Vec::new(),
            };
            (place, texts)
        }
        Op::MoveFrame {
            frame_id, title, ..
        } => (
            format!("move_frame `{frame_id}`"),
            title.as_deref().into_iter().collect(),
        ),
        Op::DeleteFrame { frame_id } => (format!("delete_frame `{frame_id}`"), Vec::new()),
        Op::SetTokens { tokens } => (
            "set_tokens".to_string(),
            tokens.values().filter_map(|v| v.as_deref()).collect(),
        ),
    }
}

/// Check the label and every stored string of a batch's concrete ops before they are appended.
pub fn check_batch(
    label: &str,
    ops: &[Op],
    scrub: &dyn Fn(&str) -> String,
) -> Result<(), CanvasError> {
    check_text("batch label", label, scrub)?;
    for (i, op) in ops.iter().enumerate() {
        let (place, texts) = op_texts(op);
        for text in texts {
            check_text(&format!("op {} ({place})", i + 1), text, scrub)?;
        }
    }
    Ok(())
}

/// Scrubber backed by the live vault and Snippet's own credentials.
pub fn vault_scrubber() -> Result<impl Fn(&str) -> String, CanvasError> {
    let vault = crate::vault::Vault::load_strict()
        .map_err(|e| CanvasError::SecretRejected(format!("text cannot be checked because {e}")))?;
    Ok(move |s: &str| vault.scrub_str(s))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn none(s: &str) -> String {
        s.to_string()
    }

    #[test]
    fn secret_shapes_and_vault_values_are_rejected_without_echoing() {
        let fake_key = format!("sk-ant-{}", "a1B2c3D4e5F6g7H8i9J0k1L2");
        for bad in [
            format!("<p>key {fake_key}</p>"),
            "-----BEGIN RSA PRIVATE KEY-----".to_string(),
            format!("AKIA{}", "ABCDEFGHIJKLMNOP"),
            "https://api.example.com/v1?token=abc123def456ghi".to_string(),
            "postgres://admin:hunter22@db.internal/app".to_string(),
            "Authorization: Bearer abcdef0123456789abcdef0123".to_string(),
            "api_key = 9f8e7d6c5b4a3210".to_string(),
        ] {
            let err = check_text("op 1 (set_html `hero`)", &bad, &none).unwrap_err();
            let msg = err.to_string();
            assert!(msg.contains("set_html `hero`"), "{msg}");
            assert!(
                !msg.contains(&fake_key) && !msg.contains("hunter22"),
                "{msg}"
            );
        }
        for ok in [
            "<p>API key: [vault:MERCURY_KEY]</p>",
            "<p>Password: ••••••••</p>",
            "<p>sk-…a1B2</p>",
            "<a href=\"https://example.com/docs?page=billing\">Docs</a>",
            "<p>Token usage dashboard for skeleton screens</p>",
            "<p>Bearer tokens are rotated daily</p>",
        ] {
            assert!(check_text("x", ok, &none).is_ok(), "{ok}");
        }

        let scrub = |s: &str| s.replace("zq-real-value", "[vault:SHOP_KEY]");
        let err = check_text("op 2 (dom `card`)", "<b>zq-real-value</b>", &scrub).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("[vault:SHOP_KEY]") && !msg.contains("zq-real-value"),
            "{msg}"
        );
        assert!(check_text("x", "<b>[vault:SHOP_KEY]</b>", &scrub).is_ok());
    }
}
