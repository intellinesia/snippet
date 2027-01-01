use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;

const CLIP_MAX_MARKERS: usize = 8;
// Bound file lookups by the number of markers a clipped forward can preserve.
pub const MAX_PER_MESSAGE: usize = CLIP_MAX_MARKERS;
const MARKER_MAX_BYTES: usize = 1_024;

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

/// The name for the file at `path` when it is given a title. Apps save and open a file by its
/// name, so the title keeps the file's own ending: `v1.2` for an APK is `v1.2.apk`.
pub(crate) fn file_name(title: &str, path: &str) -> String {
    // Two spellings of one type.
    const SAME: [(&str, &str); 5] = [
        ("jpg", "jpeg"),
        ("htm", "html"),
        ("yml", "yaml"),
        ("tif", "tiff"),
        ("mpg", "mpeg"),
    ];
    let title = title.trim();
    let (real, shown) = (extension(path), extension(title));
    // An upload whose own ending was missing or unusual is stored as `bin`.
    if title.is_empty()
        || real.is_empty()
        || real == "bin"
        || real == shown
        || SAME.contains(&(&real, &shown))
        || SAME.contains(&(&shown, &real))
    {
        return title.to_string();
    }
    let room = crate::items::MAX_TITLE_CHARS - real.len() - 1;
    let title: String = title.chars().take(room).collect();
    format!("{}.{real}", title.trim_end_matches(['.', ' ']))
}

/// Correct the file names of a saved message as it is read: older ones lost their endings.
pub(crate) fn name_files(payload: &mut Value) {
    let files = payload.get_mut("attachments").and_then(Value::as_array_mut);
    for file in files.into_iter().flatten() {
        if let (Some(name), Some(path)) = (file["name"].as_str(), file["path"].as_str()) {
            file["name"] = file_name(name, path).into();
        }
    }
    if let Some(meta) = payload.get_mut("meta") {
        crate::items::name_files(meta);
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
        .map(|n| file_name(n, path))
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

// Transcript rendering needs the same boundaries without looking up files on disk.
pub(crate) fn line_markers(line: &str) -> impl Iterator<Item = regex::Captures<'_>> {
    marker_spans(line)
        .into_iter()
        .filter_map(move |(start, end)| MARKER.captures(&line[start..end]))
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

/// A file already stored at `path`, shown as `name`.
pub fn stored(path: &str, name: &str, voice_note: bool) -> Result<Attachment, String> {
    if !Path::new(path).is_file() {
        return Err(format!("attachment not found: {path}"));
    }
    let mut file = describe(path, Some(name), false);
    if voice_note && file.kind != "audio" {
        return Err("a recorded voice note must be an audio attachment".into());
    }
    file.voice_note = voice_note;
    Ok(file)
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

/// `text` on one line, at most `max` characters once escaped, markers included.
/// A marker that does not fit is left out whole.
pub fn fit(text: &str, max: usize, escape: fn(&str) -> String) -> String {
    let cost = |text: &str| escape(text).chars().count();
    // Folding spaces can complete a marker, so fold before looking for them.
    let text = &text.split_whitespace().collect::<Vec<_>>().join(" ");
    let whole = clip(text, usize::MAX, "");
    if cost(&whole) <= max {
        return whole;
    }
    // `clip` puts a space after a marker, so an ellipsis there takes two.
    let cut = |out: &str| {
        let out = out.trim_end();
        format!("{out}{}…", if out.ends_with(']') { " " } else { "" })
    };
    let (mut out, mut left, mut at) = (String::new(), max.saturating_sub(2), 0);
    let end = (text.len(), text.len());
    for (start, close) in marker_spans(text).into_iter().chain([end]) {
        for word in text[at..start].split_whitespace() {
            let gap = usize::from(!out.is_empty());
            if gap + cost(word) > left {
                if gap >= left {
                    return cut(&out);
                }
                out.push_str(&" "[..gap]);
                left -= gap;
                for c in word.chars() {
                    let Some(rest) = left.checked_sub(cost(c.encode_utf8(&mut [0; 4]))) else {
                        break;
                    };
                    left = rest;
                    out.push(c);
                }
                return cut(&out);
            }
            out.push_str(&" "[..gap]);
            out.push_str(word);
            left -= gap + cost(word);
        }
        let marker = &text[start..close];
        let gap = usize::from(!out.is_empty());
        if !marker.is_empty() && gap + cost(marker) <= left {
            out.push_str(&" "[..gap]);
            out.push_str(marker);
            left -= gap + cost(marker);
        }
        at = close;
    }
    cut(&out)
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
    fn a_title_keeps_the_ending_of_its_file() {
        for (title, file, name) in [
            ("Android app", "0a.apk", "Android app.apk"),
            ("Android app.APK", "0a.apk", "Android app.APK"),
            ("Build v1.2", "0a.apk", "Build v1.2.apk"),
            ("Ready...", "0a.pdf", "Ready.pdf"),
            ("holiday.jpeg", "0a.jpg", "holiday.jpeg"),
            ("backup.tar", "0a.gz", "backup.tar.gz"),
            ("Makefile", "0a.bin", "Makefile"),
        ] {
            assert_eq!(file_name(title, file), name);
        }
        let mut saved = serde_json::json!({
            "body": "",
            "attachments": [{"name": "Android app", "path": "/f/0a.apk"}],
            "meta": [
                {"kind": "file", "ref": "sha256:0a.apk", "title": "Android app"},
                {"kind": "note", "ref": "sha256:0b.md", "title": "Build details"},
            ],
        });
        name_files(&mut saved);
        assert_eq!(saved["attachments"][0]["name"], "Android app.apk");
        assert_eq!(saved["meta"][0]["title"], "Android app.apk");
        assert_eq!(saved["meta"][1]["title"], "Build details");
    }

    #[test]
    fn stored_files_read_back_from_their_markers() {
        let dir = tempfile::tempdir().unwrap();
        let file = |name: &str, bytes: &[u8]| {
            let path = dir.path().join(name);
            std::fs::write(&path, bytes).unwrap();
            path.to_string_lossy().into_owned()
        };
        let (report, image) = (file("0a.pdf", b"%PDF"), file("0b.png", b"png"));
        let audio = file("0c.m4a", b"aud");
        let files = [
            stored(&report, "Q3 report.pdf", false).unwrap(),
            stored(&image, "0b.png", false).unwrap(),
            stored(&audio, "Take", true).unwrap(),
        ];
        let kinds = files.each_ref().map(|f| (f.kind.as_str(), f.size));
        assert_eq!(
            kinds,
            [("file", Some(4)), ("image", Some(3)), ("audio", Some(3))]
        );
        let body = files.each_ref().map(marker).join("\n\n");
        assert!(body.contains("Take.m4a; recorded voice note"), "{body}");
        assert_eq!(parse(&body), files);
        let long = format!("{}\n\n{body}", "x".repeat(1600));
        assert_eq!(parse(&clip(&long, 1500, "")), files);

        let mut payload = serde_json::json!({ "body": body });
        stamp(&mut payload);
        assert_eq!(payload["attachments"], serde_json::json!(files));
        assert!(payload["attachments"][0].get("voice_note").is_none());

        let odd = stored(&image, "Screen: shot [1].png", false).unwrap();
        assert_eq!(parse(&marker(&odd))[0].name, "Screen shot 1 .png");
        assert!(stored(&report, "a", true).unwrap_err().contains("audio"));
        let gone = dir.path().join("gone.pdf");
        assert!(stored(&gone.to_string_lossy(), "a", false).is_err());
    }
}
