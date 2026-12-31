use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;

const CLIP_MAX_MARKERS: usize = 8;
// Bound file lookups by the number of markers a clipped forward can preserve.
pub const MAX_PER_MESSAGE: usize = CLIP_MAX_MARKERS;
const MARKER_MAX_BYTES: usize = 1_024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttachmentInput {
    pub path: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub voice_note: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Attachment {
    pub path: String,
    pub name: String,
    pub kind: String,
    pub mime: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub voice_note: bool,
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
        voice_note: false,
        size: std::fs::metadata(path)
            .ok()
            .filter(|m| m.is_file())
            .map(|m| m.len()),
    }
}

pub(crate) fn clean_name(name: &str) -> String {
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
    } else if attachment.voice_note && attachment.kind == "audio" {
        format!(
            "[attached file — {label}recorded voice note: {}]",
            attachment.path
        )
    } else {
        format!(
            "[attached file — {label}read it at this exact path: {}]",
            attachment.path
        )
    }
}

fn recorded_marker(description: Option<&str>) -> bool {
    description
        .and_then(|s| s.rsplit("; ").next())
        .is_some_and(|s| s.trim().trim_end_matches(':') == "recorded voice note")
}

fn valid_marker(candidate: &str) -> bool {
    MARKER
        .captures(candidate)
        .and_then(|caps| caps.get(0))
        .is_some_and(|m| m.as_str() == candidate)
}

fn marker_spans(text: &str) -> Vec<(usize, usize)> {
    let mut spans = Vec::new();
    let mut cursor = 0;
    while cursor < text.len() {
        let Some(open) = text[cursor..].find("[attached ").map(|i| cursor + i) else {
            break;
        };
        let after_open = open + "[attached ".len();
        let Some(close) = text[after_open..].find(']').map(|i| after_open + i + 1) else {
            break;
        };
        let openings = text[open..close]
            .match_indices("[attached ")
            .map(|(i, _)| open + i)
            .collect::<Vec<_>>();
        if let Some(start) = openings
            .into_iter()
            .rev()
            .find(|start| valid_marker(&text[*start..close]))
        {
            spans.push((start, close));
        }
        cursor = close;
    }
    spans
}

pub fn parse(text: &str) -> Vec<Attachment> {
    if !text.contains("[attached ") {
        return Vec::new();
    }
    marker_spans(text)
        .into_iter()
        .filter_map(|(start, end)| {
            let marker = &text[start..end];
            let caps = MARKER.captures(marker)?;
            let name = caps
                .get(2)
                .and_then(|d| d.as_str().split_once("; "))
                .map(|(name, _)| name);
            let mut attachment = describe(caps[3].trim(), name, &caps[1] == "image");
            attachment.voice_note =
                attachment.kind == "audio" && recorded_marker(caps.get(2).map(|m| m.as_str()));
            Some(attachment)
        })
        .collect()
}

/// The words of a message and the files it names. A client may repeat a send with its
/// `attachments` already written into the text as markers, and both forms read the same.
pub(crate) fn words_and_paths(
    text: &str,
    attachments: &Value,
) -> (String, std::collections::BTreeSet<String>) {
    let mut words = String::new();
    let mut from = 0;
    for (start, end) in marker_spans(text) {
        words.push_str(&text[from..start]);
        from = end;
    }
    words.push_str(&text[from..]);
    let named = attachments.as_array().into_iter().flatten();
    let paths = named
        .filter_map(|file| file["path"].as_str())
        .map(|path| path.trim().to_string())
        .chain(parse(text).into_iter().map(|file| file.path))
        .collect();
    (words.trim().to_string(), paths)
}

pub fn resolve(inputs: &[AttachmentInput]) -> Result<Vec<Attachment>, String> {
    if inputs.len() > MAX_PER_MESSAGE {
        return Err(format!("at most {MAX_PER_MESSAGE} attachments per message"));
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
            let mut file = describe(path, input.name.as_deref(), false);
            if input.voice_note && file.kind != "audio" {
                return Err("a recorded voice note must be an audio attachment".into());
            }
            file.voice_note = input.voice_note;
            Ok(file)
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

// A recording and its matching transcript describe a single attachment.
// The stored wire format stays unchanged for history, playback and forwarding.
pub struct AudioView<'a> {
    caption: &'a str,
    marker: &'a str,
    origin: &'static str,
    transcript: Option<&'a str>,
    recorded: bool,
    tail: &'a str,
}

pub fn audio_view(body: &str) -> Option<AudioView<'_>> {
    if !body.contains("[attached file") {
        return None;
    }
    let (marker, path, recorded) = body.lines().find_map(|line| {
        let line = line.trim();
        let caps = MARKER.captures(line)?;
        if caps.get(0)?.as_str() != line || &caps[1] != "file" {
            return None;
        }
        let path = caps.get(3)?.as_str().trim();
        if !mime_for(path).starts_with("audio/") {
            return None;
        }
        let recorded = recorded_marker(caps.get(2).map(|m| m.as_str()));
        Some((line, path, recorded))
    })?;
    let (caption, tail) = body.split_once(marker)?;
    let tail = tail.trim();
    let header = format!("[Audio transcript for {path}]");
    let transcript = tail
        .split_once('\n')
        .filter(|(line, _)| line.trim_end_matches('\r') == header)
        .map(|(_, text)| text.trim());
    Some(AudioView {
        caption: caption.trim(),
        marker,
        origin: if recorded {
            "Voice note"
        } else {
            "Audio attachment"
        },
        transcript,
        recorded,
        tail,
    })
}

impl AudioView<'_> {
    pub fn excerpt(&self) -> String {
        match self.transcript {
            Some("") | Some("(no speech detected)") => {
                format!("{}: no speech detected", self.origin)
            }
            Some(words) => format!("{} transcript: {words}", self.origin),
            None => format!("{} (no matching transcript included)", self.origin),
        }
    }
}

pub fn model_audio(body: &str) -> std::borrow::Cow<'_, str> {
    use std::borrow::Cow;
    let Some(a) = audio_view(body) else {
        return Cow::Borrowed(body);
    };
    if a.transcript.is_none() && (!a.recorded || !a.tail.is_empty()) {
        return Cow::Borrowed(body);
    }
    let mut out = String::new();
    if !a.caption.is_empty() {
        out.push_str(a.caption);
        out.push_str("\n\n");
    }
    out.push_str(&a.excerpt());
    out.push_str(if a.transcript.is_some() {
        "\nSource of this transcript: "
    } else {
        "\nSource: "
    });
    out.push_str(a.marker);
    Cow::Owned(out)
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
        let kept = &flat[..cut];
        format!("{kept}{ellipsis}")
    }
    let (mut parts, mut left, mut at) = (Vec::new(), max, 0);
    let markers = marker_spans(text)
        .into_iter()
        .filter(|span| span.1 - span.0 <= MARKER_MAX_BYTES)
        .take(CLIP_MAX_MARKERS);
    for (start, end) in markers {
        parts.push(prose(&text[at..start], &mut left, ellipsis));
        parts.push(text[start..end].to_string());
        at = end;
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
        let flattened = format!("see {huge}")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let prefix = flattened.chars().take(800).collect::<String>();
        assert_eq!(prefix.chars().count(), 800);
        assert_eq!(
            clip(&format!("see {huge}\n{file}"), 800, "…"),
            format!("{prefix}… {file}")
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
    fn unclosed_marker_text_does_not_swallow_a_later_real_marker() {
        let huge = format!(
            "[attached file — read it at this exact path: /{}]",
            "h".repeat(1_100)
        );
        let real = "[attached file — read it at this exact path: /u/real.pdf]";
        let clipped = clip(&format!("{huge}\n{real}"), 100, "…");

        assert!(clipped.contains("/hhh"), "{clipped}");
        assert!(clipped.contains(real), "{clipped}");
        let parsed = parse(&clipped);
        assert_eq!(parsed.len(), 1, "{parsed:?}");
        assert_eq!(parsed[0].path, "/u/real.pdf");
    }

    #[test]
    fn marker_like_text_inside_a_valid_path_keeps_the_outer_marker() {
        let marker = "[attached file: /tmp/[attached notes/file.pdf]";

        assert_eq!(clip(marker, 10, "…"), marker);
        let parsed = parse(marker);
        assert_eq!(parsed.len(), 1, "{parsed:?}");
        assert_eq!(parsed[0].path, "/tmp/[attached notes/file.pdf");
    }

    #[test]
    fn only_the_matching_transcript_is_spoken_content() {
        let raw = "[attached file — read it at this exact path: /upload/music.m4a]";
        let legacy =
            format!("caption\n{raw}\n\n[Audio transcript for /upload/music.m4a]\nSome words");
        let shown = model_audio(&legacy);
        assert!(shown.starts_with(
            "caption\n\nAudio attachment transcript: Some words\nSource of this transcript:"
        ));
        assert_eq!(shown.matches("Some words").count(), 1);
        assert_eq!(shown.matches(raw).count(), 1);
        let other = legacy.replace(
            "transcript for /upload/music",
            "transcript for /upload/other",
        );
        assert_eq!(model_audio(&other), other);
        let silence = legacy.replace("Some words", "(no speech detected)");
        assert!(model_audio(&silence).contains("Audio attachment: no speech detected"));
        let unavailable = format!("{raw}\n\n[Audio transcription unavailable: disabled]");
        assert_eq!(model_audio(&unavailable), unavailable);
        let note = "[attached file — recorded voice note: /upload/recorded.m4a]";
        assert!(model_audio(note).contains("no matching transcript included"));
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
            voice_note: false,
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

        let recorded: AttachmentInput = serde_json::from_value(serde_json::json!({
            "path": audio, "name":"take.m4a", "voice_note":true
        }))
        .unwrap();
        let row = with_markers("", &resolve(&[recorded]).unwrap());
        assert!(row.contains("recorded voice note"), "{row}");
        let mut sent = serde_json::json!({"body": row});
        stamp(&mut sent);
        assert_eq!(sent["attachments"][0]["voice_note"], true);
        assert!(payload["attachments"][0].get("voice_note").is_none());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn multiple_files_resolve_and_round_trip_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let report = dir.path().join("report.pdf");
        let image = dir.path().join("screen.png");
        let note = dir.path().join("note.m4a");
        std::fs::write(&report, b"%PDF").unwrap();
        std::fs::write(&image, b"png").unwrap();
        std::fs::write(&note, b"aud").unwrap();
        let inputs = vec![
            AttachmentInput {
                path: report.to_string_lossy().into_owned(),
                name: Some("Q3 report.pdf".into()),
                voice_note: false,
            },
            AttachmentInput {
                path: image.to_string_lossy().into_owned(),
                name: None,
                voice_note: false,
            },
            AttachmentInput {
                path: note.to_string_lossy().into_owned(),
                name: Some("Take".into()),
                voice_note: true,
            },
        ];

        let resolved = resolve(&inputs).unwrap();
        assert_eq!(resolved.len(), 3);
        assert_eq!(resolved[0].kind, "file");
        assert_eq!(resolved[0].size, Some(4));
        assert_eq!(resolved[1].kind, "image");
        assert_eq!(resolved[1].name, "screen.png");
        assert_eq!(resolved[2].kind, "audio");
        assert!(resolved[2].voice_note);

        let body = with_markers("look", &resolved);
        let report_at = body.find(&resolved[0].path).unwrap();
        let image_at = body.find(&resolved[1].path).unwrap();
        let note_at = body.find(&resolved[2].path).unwrap();
        assert!(report_at < image_at && image_at < note_at, "{body}");
        assert!(body.contains("Take; recorded voice note"), "{body}");
        assert_eq!(parse(&body), resolved);
        assert_eq!(with_markers(&body, &resolved), body);

        let mut payload = serde_json::json!({"body": body});
        stamp(&mut payload);
        assert_eq!(payload["attachments"].as_array().unwrap().len(), 3);
        assert_eq!(payload["attachments"][0]["name"], "Q3 report.pdf");
        assert_eq!(payload["attachments"][1]["mime"], "image/png");
        assert_eq!(payload["attachments"][2]["voice_note"], true);
    }

    #[test]
    fn per_file_validation_and_the_operational_count_cap_still_apply() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("one.pdf");
        std::fs::write(&file, b"%PDF").unwrap();
        let input = || AttachmentInput {
            path: file.to_string_lossy().into_owned(),
            name: None,
            voice_note: false,
        };

        let at_cap: Vec<_> = (0..MAX_PER_MESSAGE)
            .map(|i| {
                let path = dir.path().join(format!("{i}.pdf"));
                std::fs::write(&path, b"%PDF").unwrap();
                AttachmentInput {
                    path: path.to_string_lossy().into_owned(),
                    ..input()
                }
            })
            .collect();
        let resolved = resolve(&at_cap).unwrap();
        assert_eq!(resolved.len(), MAX_PER_MESSAGE);
        let body = with_markers(&"x".repeat(1600), &resolved);
        assert_eq!(parse(&clip(&body, 1500, "")), resolved);
        let too_many = vec![input(); MAX_PER_MESSAGE + 1];
        assert_eq!(
            resolve(&too_many).unwrap_err(),
            format!("at most {MAX_PER_MESSAGE} attachments per message")
        );
        assert!(
            resolve(&[AttachmentInput {
                path: "relative.pdf".into(),
                name: None,
                voice_note: false,
            }])
            .unwrap_err()
            .contains("attachment path must be absolute")
        );
        assert!(
            resolve(&[
                input(),
                AttachmentInput {
                    path: dir
                        .path()
                        .join("missing.pdf")
                        .to_string_lossy()
                        .into_owned(),
                    name: None,
                    voice_note: false,
                }
            ])
            .unwrap_err()
            .contains("attachment not found")
        );
        assert_eq!(
            resolve(&[AttachmentInput {
                voice_note: true,
                ..input()
            }])
            .unwrap_err(),
            "a recorded voice note must be an audio attachment"
        );

        let duplicate = resolve(&[input(), input()]).unwrap();
        let body = with_markers("", &duplicate);
        assert_eq!(body.matches("[attached file").count(), 1, "{body}");
    }
}
