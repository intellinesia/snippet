use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const MAX_PER_MESSAGE: usize = 1;
const CLIP_MAX_MARKERS: usize = 8;
const MARKER_MAX_BYTES: usize = 1_024;

#[derive(Debug, Clone, Deserialize)]
pub struct AttachmentInput {
    pub path: String,
    #[serde(default)]
    pub name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Attachment {
    pub path: String,
    pub name: String,
    pub kind: String,
    pub mime: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
}

static MARKER: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    regex::Regex::new(r"\[attached (image|file)(?: — ([^\]/]*?))?:?\s*(/[^\]]+)\]")
        .expect("valid regex")
});

fn extension(path: &str) -> String {
    Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase()
}

fn mime_for(path: &str) -> &'static str {
    match extension(path).as_str() {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "heic" => "image/heic",
        "bmp" => "image/bmp",
        "svg" => "image/svg+xml",
        "aac" => "audio/aac",
        "flac" => "audio/flac",
        "m4a" => "audio/mp4",
        "mp3" => "audio/mpeg",
        "oga" | "ogg" | "opus" => "audio/ogg",
        "wav" => "audio/wav",
        "webm" => "audio/webm",
        "pdf" => "application/pdf",
        "json" => "application/json",
        "zip" => "application/zip",
        "md" => "text/markdown",
        "csv" => "text/csv",
        "html" | "htm" => "text/html",
        "txt" | "log" | "rs" | "dart" | "py" | "js" | "ts" | "toml" | "yaml" | "yml" => {
            "text/plain"
        }
        "mp4" => "video/mp4",
        "mov" => "video/quicktime",
        _ => "application/octet-stream",
    }
}

fn describe(path: &str, name: Option<&str>, image_marker: bool) -> Attachment {
    let mime = mime_for(path);
    let kind = if mime.starts_with("audio/") {
        "audio"
    } else if image_marker || mime.starts_with("image/") && mime != "image/svg+xml" {
        "image"
    } else {
        "file"
    };
    let name = name
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .map(str::to_string)
        .or_else(|| {
            Path::new(path)
                .file_name()
                .and_then(|n| n.to_str())
                .map(str::to_string)
        })
        .unwrap_or_else(|| path.to_string());
    Attachment {
        path: path.to_string(),
        name,
        kind: kind.to_string(),
        mime: mime.to_string(),
        size: std::fs::metadata(path)
            .ok()
            .filter(|m| m.is_file())
            .map(|m| m.len()),
    }
}

fn clean_name(name: &str) -> String {
    name.chars()
        .map(|c| {
            if matches!(c, ']' | '[' | '/' | ':' | ';' | '\n' | '\r') {
                ' '
            } else {
                c
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn marker(attachment: &Attachment) -> String {
    let file_name = Path::new(&attachment.path)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    let name = clean_name(&attachment.name);
    let label = if name.is_empty() || name == file_name {
        String::new()
    } else {
        format!("{name}; ")
    };
    if attachment.kind == "image" {
        format!(
            "[attached image — {label}call view_image on this exact path to see it: {}]",
            attachment.path
        )
    } else {
        format!(
            "[attached file — {label}read it at this exact path: {}]",
            attachment.path
        )
    }
}

pub fn parse(text: &str) -> Vec<Attachment> {
    if !text.contains("[attached ") {
        return Vec::new();
    }
    MARKER
        .captures_iter(text)
        .map(|caps| {
            let name = caps
                .get(2)
                .and_then(|d| d.as_str().split_once("; "))
                .map(|(name, _)| name);
            describe(caps[3].trim(), name, &caps[1] == "image")
        })
        .collect()
}

pub fn resolve(inputs: &[AttachmentInput]) -> Result<Vec<Attachment>, String> {
    if inputs.len() > MAX_PER_MESSAGE {
        return Err(format!("at most {MAX_PER_MESSAGE} attachment per message"));
    }
    inputs
        .iter()
        .map(|input| {
            let path = input.path.trim();
            if !Path::new(path).is_absolute() {
                return Err(format!("attachment path must be absolute: {path}"));
            }
            if !Path::new(path).is_file() {
                return Err(format!("attachment not found: {path}"));
            }
            Ok(describe(path, input.name.as_deref(), false))
        })
        .collect()
}

pub fn with_markers(body: &str, attachments: &[Attachment]) -> String {
    let mut out = body.trim().to_string();
    for attachment in attachments {
        if parse(&out).iter().any(|a| a.path == attachment.path) {
            continue;
        }
        if !out.is_empty() {
            out.push_str("\n\n");
        }
        out.push_str(&marker(attachment));
    }
    out
}

/// `text` on one line with at most `max` characters of prose, `ellipsis` marking
/// a cut. Markers stay whole and in place outside that budget, because a cut
/// marker is no longer an attachment; past these limits they count as prose.
pub fn clip(text: &str, max: usize, ellipsis: &str) -> String {
    fn prose(text: &str, left: &mut usize, ellipsis: &str) -> String {
        let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
        let Some((cut, _)) = flat.char_indices().nth(*left) else {
            *left -= flat.chars().count();
            return flat;
        };
        *left = 0;
        let mut kept = &flat[..cut];
        // An unclosed marker would swallow the next whole one when parsed.
        if let Some(open) = kept.rfind("[attached ")
            && !kept[open..].contains(']')
        {
            kept = kept[..open].trim_end();
        }
        format!("{kept}{ellipsis}")
    }
    let (mut parts, mut left, mut at) = (Vec::new(), max, 0);
    let markers = MARKER
        .find_iter(text)
        .filter(|m| m.len() <= MARKER_MAX_BYTES)
        .take(CLIP_MAX_MARKERS);
    for marker in markers {
        parts.push(prose(&text[at..marker.start()], &mut left, ellipsis));
        parts.push(marker.as_str().to_string());
        at = marker.end();
    }
    parts.push(prose(&text[at..], &mut left, ellipsis));
    parts.retain(|part| !part.is_empty());
    parts.join(" ")
}

pub fn stamp(payload: &mut Value) {
    let Some(map) = payload.as_object_mut() else {
        return;
    };
    if map.contains_key("attachments") {
        return;
    }
    let found = map
        .get("body")
        .and_then(Value::as_str)
        .map(parse)
        .unwrap_or_default();
    if !found.is_empty() {
        map.insert("attachments".into(), serde_json::json!(found));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clip_bounds_prose_and_keeps_markers_whole() {
        let file = "[attached file — Q3 report.pdf; read it at this exact path: /u/a  b.pdf]";
        let image = "[attached image — call view_image on this exact path to see it: /u/c.png]";
        let long = "é".repeat(1600);

        assert_eq!(clip("one\n\n two", 1500, "…"), "one two");
        assert_eq!(clip(&long, 1500, ""), "é".repeat(1500));
        assert_eq!(clip(file, 10, "…"), file);
        assert_eq!(
            clip(&format!("see\n{image}\nthen {long}\n\n{file}"), 1500, "…"),
            format!("see {image} then {}… {file}", "é".repeat(1492))
        );
        let kept = parse(&clip(&format!("{long}\n\n{file}"), 1500, ""));
        assert_eq!(kept, parse(file));
        assert_eq!(kept[0].name, "Q3 report.pdf");
    }

    #[test]
    fn clip_stays_bounded_when_markers_are_huge_or_many() {
        let file = "[attached file — read it at this exact path: /u/b.pdf]";
        let huge = format!(
            "[attached file — read it at this exact path: /{}]",
            "a".repeat(50_000)
        );
        assert_eq!(
            clip(&format!("see {huge}\n{file}"), 800, "…"),
            format!("see… {file}")
        );

        let many: String = (0..500)
            .map(|i| format!("[attached file — read it at this exact path: /u/{i}.pdf]\n"))
            .collect();
        let kept = clip(&many, 100, "…");
        assert!(kept.len() < 800, "{}", kept.len());
        let paths: Vec<String> = parse(&kept).into_iter().map(|a| a.path).collect();
        assert_eq!(paths.len(), CLIP_MAX_MARKERS + 1);
        assert_eq!(paths[0], "/u/0.pdf");
    }

    #[test]
    fn send_and_read_round_trip() {
        let dir = std::env::temp_dir().join(format!("attach-rt-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let image = dir.join("0a1b.png");
        std::fs::write(&image, b"png").unwrap();
        let input = AttachmentInput {
            path: image.to_string_lossy().into_owned(),
            name: Some("Screen: shot [1].png".into()),
        };
        let resolved = resolve(&[input.clone()]).unwrap();
        let body = with_markers("look", &resolved);
        assert!(body.starts_with("look\n\n[attached image — Screen shot 1 .png; call view_image"));
        assert_eq!(with_markers(&body, &resolved), body);
        let read = parse(&body);
        assert_eq!(read.len(), 1);
        assert_eq!(read[0].path, input.path);
        assert_eq!(read[0].name, "Screen shot 1 .png");
        assert_eq!((read[0].kind.as_str(), read[0].size), ("image", Some(3)));

        let audio = dir.join("note.m4a");
        std::fs::write(&audio, b"aud").unwrap();
        let legacy = format!(
            "[attached file — read it at this exact path: {}]",
            audio.display()
        );
        let mut payload = serde_json::json!({ "body": legacy });
        stamp(&mut payload);
        assert_eq!(payload["attachments"][0]["kind"], "audio");
        assert_eq!(payload["attachments"][0]["name"], "note.m4a");

        let two = [input.clone(), input];
        assert!(resolve(&two).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
