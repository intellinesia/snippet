//! Canvas-level design tokens: Quiet defaults, per-canvas overrides, and style-edit validation.

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};

use super::model::CanvasError;

pub const MAX_TOKENS: usize = 64;
const MAX_TOKEN_NAME: usize = 48;
const MAX_TOKEN_VALUE: usize = 200;

pub const QUIET_TOKENS: &[(&str, &str)] = &[
    ("--sn-bg", "#121110"),
    ("--sn-surface", "#1B1917"),
    ("--sn-surface-2", "#221F1B"),
    ("--sn-surface-3", "#2A2621"),
    ("--sn-text", "#EDE7DD"),
    ("--sn-text-2", "#CFC8BC"),
    ("--sn-muted", "#A39C90"),
    ("--sn-faint", "#7A7368"),
    ("--sn-border", "#242120"),
    ("--sn-border-strong", "#302C27"),
    ("--sn-accent", "#9DB0FF"),
    ("--sn-accent-text", "#10142A"),
    ("--sn-accent-bg", "rgba(157, 176, 255, 0.13)"),
    ("--sn-ok", "#7FB88F"),
    ("--sn-warn", "#D4923C"),
    ("--sn-danger", "#E5745F"),
    ("--sn-ok-bg", "rgba(127, 184, 143, 0.13)"),
    ("--sn-warn-bg", "rgba(212, 146, 60, 0.13)"),
    ("--sn-danger-bg", "rgba(229, 116, 95, 0.13)"),
    ("--sn-radius", "12px"),
    ("--sn-radius-sm", "8px"),
    ("--sn-font", "Geist, system-ui, sans-serif"),
    ("--sn-mono", "'JetBrains Mono', ui-monospace, monospace"),
    ("--sn-fs-sm", "13px"),
    ("--sn-fs", "14px"),
    ("--sn-fs-lg", "17px"),
    ("--sn-fs-xl", "22px"),
    ("--sn-space-1", "4px"),
    ("--sn-space-2", "8px"),
    ("--sn-space-3", "12px"),
    ("--sn-space-4", "16px"),
    ("--sn-space-5", "24px"),
    ("--sn-space-6", "32px"),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenKind {
    Color,
    Length,
    Number,
    Font,
}

fn quiet_default(name: &str) -> Option<&'static str> {
    QUIET_TOKENS
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, v)| *v)
}

pub fn normalize_name(raw: &str) -> Result<String, CanvasError> {
    let trimmed = raw.trim();
    let bare = trimmed.strip_prefix("--").unwrap_or(trimmed);
    let ok = !bare.is_empty()
        && bare.len() <= MAX_TOKEN_NAME
        && bare.as_bytes()[0].is_ascii_lowercase()
        && bare
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if !ok {
        return Err(CanvasError::InvalidArgument(format!(
            "token name `{raw}` must be `--` plus 1..={MAX_TOKEN_NAME} lowercase letters, digits or '-', starting with a letter"
        )));
    }
    Ok(format!("--{bare}"))
}

fn is_hex_color(v: &str) -> bool {
    v.strip_prefix('#').is_some_and(|h| {
        matches!(h.len(), 3 | 4 | 6 | 8) && h.bytes().all(|b| b.is_ascii_hexdigit())
    })
}

fn is_color_fn(v: &str) -> bool {
    let lower = v.to_ascii_lowercase();
    ["rgb(", "rgba(", "hsl(", "hsla("].iter().any(|p| {
        lower.strip_prefix(p).is_some_and(|rest| {
            rest.strip_suffix(')').is_some_and(|inner| {
                !inner.is_empty()
                    && inner.bytes().all(|b| {
                        b.is_ascii_digit() || matches!(b, b' ' | b',' | b'.' | b'%' | b'/')
                    })
            })
        })
    })
}

fn is_number(v: &str) -> bool {
    let v = v.strip_prefix('-').unwrap_or(v);
    !v.is_empty()
        && v.bytes().filter(|b| *b == b'.').count() <= 1
        && v.bytes().all(|b| b.is_ascii_digit() || b == b'.')
        && v.bytes().any(|b| b.is_ascii_digit())
}

fn split_unit(v: &str) -> Option<(&str, &str)> {
    let idx = v.find(|c: char| c.is_ascii_alphabetic() || c == '%')?;
    let (num, unit) = v.split_at(idx);
    is_number(num).then_some((num, unit))
}

fn is_length(v: &str) -> bool {
    if v == "0" {
        return true;
    }
    split_unit(v).is_some_and(|(_, unit)| matches!(unit, "px" | "rem" | "em" | "%" | "vh" | "vw"))
}

fn is_font_stack(v: &str) -> bool {
    v.split(',').all(|family| {
        let f = family.trim();
        let inner = f
            .strip_prefix('\'')
            .and_then(|s| s.strip_suffix('\''))
            .or_else(|| f.strip_prefix('"').and_then(|s| s.strip_suffix('"')))
            .unwrap_or(f);
        !inner.is_empty()
            && inner
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b' ' | b'-' | b'_'))
    })
}

pub fn classify(value: &str) -> Option<TokenKind> {
    let v = value.trim();
    if v.eq_ignore_ascii_case("transparent") || is_hex_color(v) || is_color_fn(v) {
        Some(TokenKind::Color)
    } else if is_number(v) {
        Some(TokenKind::Number)
    } else if is_length(v) {
        Some(TokenKind::Length)
    } else if is_font_stack(v) {
        Some(TokenKind::Font)
    } else {
        None
    }
}

/// Validate one token value; Quiet tokens keep their kind so a theme edit cannot turn a colour into a font.
pub fn validate_value(name: &str, value: &str) -> Result<String, CanvasError> {
    let v = value.trim();
    if v.is_empty() || v.len() > MAX_TOKEN_VALUE {
        return Err(CanvasError::InvalidArgument(format!(
            "token `{name}` value must be 1..={MAX_TOKEN_VALUE} characters"
        )));
    }
    let kind = classify(v).ok_or_else(|| {
        CanvasError::InvalidArgument(format!(
            "token `{name}` value must be a colour (#hex, rgb(), hsl(), transparent), a length (px, rem, em, %, vh, vw), a number, or a font stack"
        ))
    })?;
    if let Some(default) = quiet_default(name) {
        let want = classify(default);
        let compatible = want == Some(kind)
            || (want == Some(TokenKind::Length) && kind == TokenKind::Number && v == "0");
        if !compatible {
            return Err(CanvasError::InvalidArgument(format!(
                "Quiet token `{name}` must stay a {} (default `{default}`)",
                kind_label(want)
            )));
        }
    }
    Ok(v.to_string())
}

fn kind_label(kind: Option<TokenKind>) -> &'static str {
    match kind {
        Some(TokenKind::Color) => "colour",
        Some(TokenKind::Length) => "length",
        Some(TokenKind::Number) => "number",
        Some(TokenKind::Font) => "font stack",
        None => "value",
    }
}

/// Quiet defaults overlaid with the canvas overrides.
pub fn effective(overrides: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut out: BTreeMap<String, String> = QUIET_TOKENS
        .iter()
        .map(|(n, v)| (n.to_string(), v.to_string()))
        .collect();
    for (n, v) in overrides {
        out.insert(n.clone(), v.clone());
    }
    out
}

pub fn root_css(overrides: &BTreeMap<String, String>) -> String {
    let mut css = String::from(":root{");
    for (n, v) in effective(overrides) {
        css.push_str(&n);
        css.push(':');
        css.push_str(&v);
        css.push(';');
    }
    css.push('}');
    css
}

/// Frame HTML as rendered: the token stylesheet first so frame CSS can still override locally.
pub fn render_html(overrides: &BTreeMap<String, String>, frame_html: &str) -> String {
    format!("<style>{}</style>{frame_html}", root_css(overrides))
}

pub fn fingerprint(overrides: &BTreeMap<String, String>) -> String {
    let digest = Sha256::digest(root_css(overrides).as_bytes());
    digest[..4].iter().map(|b| format!("{b:02x}")).collect()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Governed {
    Color,
    Font,
    Radius,
    Space,
    Shadow,
    Border,
}

fn governed(prop: &str) -> Option<Governed> {
    let p = prop.trim().to_ascii_lowercase();
    let p = p.as_str();
    Some(match p {
        "color"
        | "background"
        | "background-color"
        | "border-color"
        | "outline-color"
        | "fill"
        | "stroke"
        | "text-decoration-color"
        | "column-rule-color" => Governed::Color,
        "font-family" => Governed::Font,
        "box-shadow" | "text-shadow" => Governed::Shadow,
        "border" | "border-top" | "border-right" | "border-bottom" | "border-left" | "outline" => {
            Governed::Border
        }
        "gap" | "row-gap" | "column-gap" => Governed::Space,
        _ if p.starts_with("border-") && p.ends_with("-color") => Governed::Color,
        _ if p.starts_with("border-") && p.ends_with("radius") => Governed::Radius,
        _ if p.starts_with("padding") || p.starts_with("margin") => Governed::Space,
        _ => return None,
    })
}

const GLOBAL_KEYWORDS: &[&str] = &["inherit", "initial", "unset", "revert"];
const BORDER_STYLES: &[&str] = &[
    "none", "solid", "dashed", "dotted", "double", "hidden", "groove", "ridge", "inset", "outset",
];

fn components(value: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut depth = 0i32;
    let mut start = None;
    for (i, c) in value.char_indices() {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            _ => {}
        }
        if c.is_whitespace() && depth == 0 {
            if let Some(s) = start.take() {
                out.push(&value[s..i]);
            }
        } else if start.is_none() {
            start = Some(i);
        }
    }
    if let Some(s) = start {
        out.push(&value[s..]);
    }
    out
}

fn var_ref(component: &str) -> Option<&str> {
    let inner = component.strip_prefix("var(")?.strip_suffix(')')?;
    Some(inner.split(',').next().unwrap_or(inner).trim())
}

fn suggestions(known: &BTreeMap<String, String>, kind: TokenKind) -> String {
    let names: Vec<&str> = known
        .iter()
        .filter(|(_, v)| classify(v) == Some(kind))
        .map(|(n, _)| n.as_str())
        .take(8)
        .collect();
    names.join(", ")
}

/// Targeted style edits must use canvas tokens for colour, type, radius, shadow and spacing.
pub fn check_style_edit(
    prop: &str,
    value: &str,
    known: &BTreeMap<String, String>,
) -> Result<(), CanvasError> {
    let v = value.trim().trim_end_matches("!important").trim();
    for comp in components(v) {
        if let Some(name) = var_ref(comp)
            && !known.contains_key(name)
        {
            return Err(CanvasError::InvalidArgument(format!(
                "style `{prop}` references unknown token `{name}`; define it with a set_tokens op first"
            )));
        }
    }
    let Some(kind) = governed(prop) else {
        return Ok(());
    };
    let lower = v.to_ascii_lowercase();
    if GLOBAL_KEYWORDS.contains(&lower.as_str()) {
        return Ok(());
    }
    let parts = components(v);
    let ok = match kind {
        Governed::Color => {
            parts.len() == 1
                && (var_ref(parts[0]).is_some()
                    || matches!(lower.as_str(), "transparent" | "currentcolor" | "none"))
        }
        Governed::Font => parts.len() == 1 && var_ref(parts[0]).is_some(),
        Governed::Shadow => lower == "none" || (parts.len() == 1 && var_ref(parts[0]).is_some()),
        Governed::Radius => parts.iter().all(|c| {
            var_ref(c).is_some() || *c == "0" || (c.ends_with('%') && is_number(&c[..c.len() - 1]))
        }),
        Governed::Space => parts.iter().all(|c| {
            var_ref(c).is_some()
                || *c == "0"
                || *c == "auto"
                || c.strip_suffix("px")
                    .and_then(|n| n.strip_prefix('-').or(Some(n)))
                    .and_then(|n| n.parse::<u32>().ok())
                    .is_some_and(|n| n % 4 == 0)
        }),
        Governed::Border => parts.iter().all(|c| {
            var_ref(c).is_some()
                || BORDER_STYLES.contains(&c.to_ascii_lowercase().as_str())
                || split_unit(c).is_some_and(|(_, u)| u == "px")
                || *c == "0"
        }),
    };
    if ok {
        return Ok(());
    }
    let hint = match kind {
        Governed::Color => format!(
            "use var(--token), e.g. {}",
            suggestions(known, TokenKind::Color)
        ),
        Governed::Font => format!(
            "use var(--token), e.g. {}",
            suggestions(known, TokenKind::Font)
        ),
        Governed::Shadow => "Quiet has no shadows: use `none` or a token".to_string(),
        Governed::Radius => {
            "use var(--sn-radius), var(--sn-radius-sm), 0 or a percentage".to_string()
        }
        Governed::Space => "use var(--sn-space-N), 0, auto or px in steps of 4".to_string(),
        Governed::Border => {
            "use a px width, a border style and var(--token) for the colour".to_string()
        }
    };
    Err(CanvasError::InvalidArgument(format!(
        "style `{prop}: {v}` is not a canvas token; {hint}, or add a token with set_tokens"
    )))
}

/// Declarations of an inline `style` attribute value, for token checks on attribute patches.
pub fn declarations(style: &str) -> Vec<(String, String)> {
    style
        .split(';')
        .filter_map(|decl| {
            let (p, v) = decl.split_once(':')?;
            let p = p.trim();
            (!p.is_empty()).then(|| (p.to_string(), v.trim().to_string()))
        })
        .collect()
}

/// Count literal colour values in authored HTML so commits can steer toward tokens without blocking.
pub fn literal_color_count(html: &str) -> usize {
    static RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let re = RE.get_or_init(|| {
        regex::Regex::new(r"(?i)(?:[:\s,(]#[0-9a-f]{3,8}\b|\b(?:rgba?|hsla?)\()")
            .expect("valid regex")
    });
    let mut count = 0;
    let mut in_style = false;
    for chunk in html.split_inclusive(['<', '>']) {
        let lower = chunk.to_ascii_lowercase();
        if lower.starts_with("style") {
            in_style = true;
        } else if lower.starts_with("/style") {
            in_style = false;
        }
        if in_style || lower.contains("style=") {
            count += re.find_iter(chunk).count();
        }
    }
    count
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_values_and_style_edits_follow_quiet_rules() {
        assert_eq!(normalize_name("brand").unwrap(), "--brand");
        assert!(normalize_name("--Bad").is_err());
        assert!(normalize_name("--a;b").is_err());
        assert!(validate_value("--brand", "#ff0055").is_ok());
        assert!(validate_value("--brand", "url(http://e.com)").is_err());
        assert!(validate_value("--brand", "red;}body{").is_err());
        assert!(validate_value("--sn-accent", "14px").is_err());
        assert!(validate_value("--sn-radius", "10px").is_ok());
        assert!(validate_value("--sn-font", "Inter, 'Helvetica Neue', sans-serif").is_ok());

        let mut overrides = BTreeMap::new();
        overrides.insert("--brand".to_string(), "#ff0055".to_string());
        let known = effective(&overrides);
        for (prop, value) in [
            ("color", "var(--sn-text)"),
            ("background", "var(--brand)"),
            ("border", "1px solid var(--sn-border)"),
            ("padding", "var(--sn-space-2) 12px"),
            ("margin", "0 auto -8px"),
            ("border-radius", "var(--sn-radius)"),
            ("box-shadow", "none"),
            ("width", "317px"),
            ("color", "inherit"),
        ] {
            assert!(
                check_style_edit(prop, value, &known).is_ok(),
                "{prop}: {value}"
            );
        }
        for (prop, value) in [
            ("color", "#fff"),
            ("background", "linear-gradient(red, blue)"),
            ("border-top-color", "red"),
            ("border", "1px solid #333"),
            ("padding", "7px"),
            ("font-family", "Comic Sans MS"),
            ("box-shadow", "0 2px 4px black"),
            ("color", "var(--missing)"),
            ("width", "var(--missing)"),
        ] {
            assert!(
                check_style_edit(prop, value, &known).is_err(),
                "{prop}: {value}"
            );
        }

        assert_eq!(
            literal_color_count(
                r#"<div style="color:#fff;background:rgb(1,2,3)">#123 text</div><style>.a{border:1px solid #abc}</style>"#
            ),
            3
        );
        assert!(render_html(&overrides, "<p>x</p>").starts_with("<style>:root{"));
        assert_ne!(fingerprint(&overrides), fingerprint(&BTreeMap::new()));
    }
}
