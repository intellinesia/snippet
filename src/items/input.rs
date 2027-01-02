use std::collections::{BTreeMap, HashMap, HashSet};

use serde::{Deserialize, Serialize};

pub const MAX_ITEMS: usize = 8;
pub const MAX_NOTE_BYTES: usize = 32 * 1024;
pub const MAX_EXTRA_BYTES: usize = 1024;
pub const MAX_ID_BYTES: usize = 32;
pub const MAX_TITLE_CHARS: usize = 200;

/// Why a send was refused: a stable code for the app, and words for a person.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Refusal {
    #[serde(rename = "error")]
    pub code: &'static str,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub item: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<usize>,
}

impl Refusal {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            item: None,
            line: None,
        }
    }

    pub fn item(mut self, id: &str) -> Self {
        self.item = (!id.is_empty()).then(|| id.to_string());
        self
    }

    fn line(mut self, line: Option<usize>) -> Self {
        self.line = line;
        self
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(line) = self.line {
            write!(f, "line {line}: ")?;
        }
        write!(f, "{}: ", self.code)?;
        if let Some(item) = &self.item {
            write!(f, "item `{item}`: ")?;
        }
        f.write_str(&self.message)
    }
}

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Input {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default, rename = "ref")]
    pub reference: Option<String>,
    #[serde(default)]
    pub md: Option<String>,
    #[serde(default)]
    pub attach: bool,
    #[serde(default)]
    pub extra: BTreeMap<String, String>,
    #[serde(default)]
    pub voice_note: bool,
}

pub fn normalize(body: &str, items: &mut [Input]) -> Result<(), Refusal> {
    normalize_impl(body, items, None)
}

pub fn visible_words(text: &str) -> String {
    let matches = meta_links(text);
    if matches.is_empty() {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0;
    for link in matches {
        out.push_str(&text[cursor..link.start]);
        out.push_str(&text[link.label_start..link.label_end]);
        cursor = link.end;
    }
    out.push_str(&text[cursor..]);
    out
}

pub fn links(text: &str) -> Vec<String> {
    meta_links(text)
        .into_iter()
        .map(|link| {
            text[link.target_start..link.target_end]
                .strip_prefix("meta:")
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

/// Give items whose id is already `taken` a new one, in their links too. Returns the words.
pub(super) fn rename_clashes(words: &str, items: &mut [Input], taken: &[Input]) -> String {
    let mut used: HashSet<String> = taken
        .iter()
        .chain(items.iter())
        .map(|item| item.id.clone())
        .collect();
    let mut renamed = HashMap::new();
    for item in items.iter_mut() {
        if !taken.iter().any(|t| t.id == item.id) {
            continue;
        }
        let stem = &item.id[..item.id.len().min(MAX_ID_BYTES - 4)];
        let id = (2..)
            .map(|n| format!("{stem}-{n}"))
            .find(|id| !used.contains(id))
            .expect("numbers don't run out");
        used.insert(id.clone());
        renamed.insert(std::mem::replace(&mut item.id, id.clone()), id);
    }
    if renamed.is_empty() {
        return words.to_string();
    }
    let relink = |text: &str| {
        let mut out = String::with_capacity(text.len());
        let mut cursor = 0;
        for link in meta_links(text) {
            let target = text[link.target_start..link.target_end]
                .trim_start_matches("meta:")
                .to_ascii_lowercase();
            if let Some(id) = renamed.get(&target) {
                out.push_str(&text[cursor..link.target_start]);
                out.push_str(&format!("meta:{id}"));
                cursor = link.target_end;
            }
        }
        out.push_str(&text[cursor..]);
        out
    };
    for item in items.iter_mut() {
        item.md = item.md.as_deref().map(relink);
    }
    relink(words)
}

/// The words an agent wrote, and the items it put beside them as tags.
pub fn parse_tags(body: &str) -> Result<(String, Vec<Input>), Refusal> {
    let (body, mut items, lines) = extract_tags(body)?;
    normalize_impl(&body, &mut items, Some(&lines))?;
    Ok((body, items))
}

#[allow(dead_code)]
#[derive(Default, Clone, Debug)]
pub struct TagStream {
    seen: String,
    emitted: usize,
}

#[allow(dead_code)]
impl TagStream {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, chunk: &str) -> String {
        self.seen.push_str(chunk);
        let visible = stream_visible(&self.seen, false);
        let start = self.emitted.min(visible.len());
        self.emitted = visible.len();
        visible.get(start..).unwrap_or_default().to_string()
    }

    pub fn finish(self) -> String {
        let visible = stream_visible(&self.seen, true);
        visible.get(self.emitted..).unwrap_or_default().to_string()
    }
}

fn normalize_impl(body: &str, items: &mut [Input], lines: Option<&[usize]>) -> Result<(), Refusal> {
    if items.len() > MAX_ITEMS {
        return Err(Refusal::new(
            "too_many_items",
            format!(
                "{} items supplied; at most {MAX_ITEMS} are allowed",
                items.len()
            ),
        ));
    }

    let mut seen = HashSet::new();
    for index in 0..items.len() {
        let item = &mut items[index];
        item.id = item.id.to_ascii_lowercase();
        if item.id.is_empty() {
            return Err(item_error(
                lines,
                index,
                &item.id,
                "missing_id",
                "id is required",
            ));
        }
        if item.id.len() > MAX_ID_BYTES
            || !item
                .id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
        {
            return Err(item_error(
                lines,
                index,
                &item.id,
                "invalid_id",
                "id must be 1 to 32 characters from a-z, 0-9, underscore or hyphen",
            ));
        }
        if !seen.insert(item.id.clone()) {
            return Err(item_error(
                lines,
                index,
                &item.id,
                "duplicate_id",
                "the same id is used twice",
            ));
        }
        if item
            .title
            .as_deref()
            .is_some_and(|title| title.chars().count() > MAX_TITLE_CHARS)
        {
            return Err(item_error(
                lines,
                index,
                &item.id,
                "title_too_long",
                "title is over 200 characters",
            ));
        }
        if item.voice_note {
            item.attach = true;
        }

        match (&item.reference, &item.md) {
            (Some(_), Some(_)) => {
                return Err(item_error(
                    lines,
                    index,
                    &item.id,
                    "conflicting_sources",
                    "use either ref or Markdown, not both",
                ));
            }
            (None, None) => {
                return Err(item_error(
                    lines,
                    index,
                    &item.id,
                    "missing_source",
                    "use exactly one source: ref or Markdown",
                ));
            }
            (Some(reference), None) => {
                if !valid_reference(reference) {
                    return Err(item_error(
                        lines,
                        index,
                        &item.id,
                        "invalid_reference",
                        "ref must be upload:<ref from /fs/upload>, artifact:<session>/<id>[@version] or canvas:<canvas>/<frame>[/<el>][@rev]",
                    ));
                }
            }
            (None, Some(markdown)) => {
                if markdown.trim().is_empty() {
                    return Err(item_error(
                        lines,
                        index,
                        &item.id,
                        "missing_source",
                        "Markdown item text is empty",
                    ));
                }
                if markdown.len() > MAX_NOTE_BYTES {
                    return Err(item_error(
                        lines,
                        index,
                        &item.id,
                        "note_too_large",
                        "Markdown item text is over 32 KiB",
                    ));
                }
            }
        }

        let extra_bytes: usize = item
            .extra
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum();
        if extra_bytes > MAX_EXTRA_BYTES {
            return Err(item_error(
                lines,
                index,
                &item.id,
                "extra_too_large",
                "extra attributes are over 1 KiB for one item",
            ));
        }
    }

    let ids: HashMap<String, usize> = items
        .iter()
        .enumerate()
        .map(|(index, item)| (item.id.clone(), index))
        .collect();
    let body_links: Vec<(String, usize)> = meta_links(body)
        .into_iter()
        .map(|link| {
            (
                body[link.target_start..link.target_end]
                    .strip_prefix("meta:")
                    .unwrap_or_default()
                    .to_ascii_lowercase(),
                link.start,
            )
        })
        .collect();
    for (target, start) in &body_links {
        if !ids.contains_key(target) {
            return Err(Refusal::new(
                "missing_item",
                format!("the words link to missing item `{target}`"),
            )
            .item(target)
            .line(Some(line_number(body, *start))));
        }
    }

    let mut graph = vec![Vec::new(); items.len()];
    for (index, item) in items.iter().enumerate() {
        let Some(markdown) = &item.md else {
            continue;
        };
        for target in links(markdown) {
            let target = target.to_ascii_lowercase();
            let Some(&target_index) = ids.get(&target) else {
                return Err(item_error(
                    lines,
                    index,
                    &item.id,
                    "missing_item",
                    &format!("Markdown links to missing item `{target}`"),
                ));
            };
            graph[index].push(target_index);
        }
    }
    if let Some(cycle) = find_cycle(&graph) {
        let first = cycle[0];
        let names = cycle
            .iter()
            .chain(std::iter::once(&first))
            .map(|&index| items[index].id.as_str())
            .collect::<Vec<_>>()
            .join(" -> ");
        return Err(item_error(
            lines,
            first,
            &items[first].id,
            "circular_items",
            &format!("item links form a circle: {names}"),
        ));
    }

    if !items.is_empty()
        && !items.iter().any(|item| item.attach)
        && visible_words(body).trim().is_empty()
    {
        return Err(Refusal::new(
            "nothing_visible",
            "write some words or attach an item",
        ));
    }
    Ok(())
}

fn item_error(
    lines: Option<&[usize]>,
    index: usize,
    id: &str,
    code: &'static str,
    reason: &str,
) -> Refusal {
    Refusal::new(code, reason)
        .item(id)
        .line(lines.and_then(|lines| lines.get(index)).copied())
}

fn valid_reference(reference: &str) -> bool {
    let Some((kind, body)) = reference.split_once(':') else {
        return false;
    };
    if body.is_empty() || body.bytes().any(|b| b.is_ascii_whitespace() || b < 0x20) {
        return false;
    }
    match kind {
        "upload" => crate::scratch::is_upload_name(body),
        "artifact" | "canvas" => {
            let Some((path, _)) = split_revision(body) else {
                return false;
            };
            let parts: Vec<&str> = path.split('/').collect();
            if parts.len() < 2 || (kind == "canvas" && parts.len() > 3) {
                return false;
            }
            parts.iter().all(|part| safe_component(part))
        }
        _ => false,
    }
}

fn split_revision(body: &str) -> Option<(&str, Option<u64>)> {
    match body.rsplit_once('@') {
        Some((path, revision)) => {
            if revision.is_empty() || !revision.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            revision
                .parse::<u64>()
                .ok()
                .map(|revision| (path, Some(revision)))
        }
        None => Some((body, None)),
    }
}

fn safe_component(part: &str) -> bool {
    !part.is_empty()
        && part.len() <= 128
        && part != "."
        && part != ".."
        && !part.contains("..")
        && part
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~'))
}

fn find_cycle(graph: &[Vec<usize>]) -> Option<Vec<usize>> {
    fn visit(
        node: usize,
        graph: &[Vec<usize>],
        state: &mut [u8],
        path: &mut Vec<usize>,
    ) -> Option<Vec<usize>> {
        state[node] = 1;
        path.push(node);
        for &next in &graph[node] {
            if state[next] == 1 {
                let start = path.iter().position(|&node| node == next)?;
                return Some(path[start..].to_vec());
            }
            if state[next] == 0
                && let Some(cycle) = visit(next, graph, state, path)
            {
                return Some(cycle);
            }
        }
        path.pop();
        state[node] = 2;
        None
    }

    let mut state = vec![0; graph.len()];
    let mut path = Vec::new();
    for node in 0..graph.len() {
        if state[node] == 0
            && let Some(cycle) = visit(node, graph, &mut state, &mut path)
        {
            return Some(cycle);
        }
    }
    None
}

#[derive(Debug)]
struct MetaLink {
    start: usize,
    end: usize,
    label_start: usize,
    label_end: usize,
    target_start: usize,
    target_end: usize,
}

fn meta_links(text: &str) -> Vec<MetaLink> {
    let bytes = text.as_bytes();
    let brackets = Brackets::scan(bytes);
    if brackets.labels.is_empty() {
        return Vec::new();
    }
    let mask = code_mask(text);
    let mut out = Vec::new();
    let mut cursor = 0;
    for &(start, label_end) in &brackets.labels {
        if start < cursor || mask[start] || image_link_start(bytes, start) {
            continue;
        }
        let Some(link) = parse_inline_link(bytes, start, label_end, &brackets) else {
            continue;
        };
        cursor = link.end;
        if text[link.target_start..link.target_end].starts_with("meta:") {
            out.push(link);
        }
    }
    out
}

fn image_link_start(bytes: &[u8], pos: usize) -> bool {
    pos > 0 && bytes[pos - 1] == b'!' && !backslash_escaped(bytes, pos - 1)
}

/// Found in one pass, so an unmatched bracket never rescans the rest of the text.
struct Brackets {
    /// `[` and its `]` for each label followed by `(`, in order of `[`.
    labels: Vec<(usize, usize)>,
    parens: Vec<usize>,
    angles: Vec<usize>,
}

impl Brackets {
    fn scan(bytes: &[u8]) -> Self {
        let mut labels = Vec::new();
        let mut parens = Vec::new();
        let mut angles = Vec::new();
        let mut open = Vec::new();
        let mut escaped = false;
        for (pos, &byte) in bytes.iter().enumerate() {
            // A backslash does not escape the `>` that ends a `<target>`.
            if byte == b'>' {
                angles.push(pos);
            }
            if escaped {
                escaped = false;
                continue;
            }
            match byte {
                b'\\' => escaped = true,
                b'[' => open.push(pos),
                b']' => {
                    if let Some(start) = open.pop()
                        && bytes.get(pos + 1) == Some(&b'(')
                    {
                        labels.push((start, pos));
                    }
                }
                b')' => parens.push(pos),
                _ => {}
            }
        }
        labels.sort_unstable();
        Self {
            labels,
            parens,
            angles,
        }
    }
}

fn first_from(positions: &[usize], from: usize) -> Option<usize> {
    positions
        .get(positions.partition_point(|&pos| pos < from))
        .copied()
}

fn parse_inline_link(
    bytes: &[u8],
    start: usize,
    label_end: usize,
    brackets: &Brackets,
) -> Option<MetaLink> {
    let target_from = label_end + 2;
    let close = first_from(&brackets.parens, target_from)?;
    let (target_start, target_end) = link_target(bytes, target_from, close, &brackets.angles)?;
    Some(MetaLink {
        start,
        end: close + 1,
        label_start: start + 1,
        label_end,
        target_start,
        target_end,
    })
}

fn link_target(
    bytes: &[u8],
    mut start: usize,
    end: usize,
    angles: &[usize],
) -> Option<(usize, usize)> {
    while start < end && bytes[start].is_ascii_whitespace() {
        start += 1;
    }
    if start >= end {
        return None;
    }
    if bytes[start] == b'<' {
        let close = first_from(angles, start + 1)?;
        return (close < end && close > start + 1).then_some((start + 1, close));
    }
    let mut target_end = start;
    while target_end < end && !bytes[target_end].is_ascii_whitespace() {
        target_end += 1;
    }
    (target_end > start).then_some((start, target_end))
}

fn code_mask(text: &str) -> Vec<bool> {
    let bytes = text.as_bytes();
    let mut mask = vec![false; bytes.len()];
    let mut fence: Option<(u8, usize)> = None;
    let mut offset = 0;
    for line in text.split_inclusive('\n') {
        let end = offset + line.len();
        let content = line
            .strip_suffix('\n')
            .unwrap_or(line)
            .strip_suffix('\r')
            .unwrap_or_else(|| line.strip_suffix('\n').unwrap_or(line));
        let marker = fence_marker(content);
        if let Some((open_char, open_len)) = fence {
            mark_range(&mut mask, offset, end);
            if let Some((marker_char, marker_len, after_marker)) = marker
                && marker_char == open_char
                && marker_len >= open_len
                && content.as_bytes()[after_marker..]
                    .iter()
                    .all(|b| b.is_ascii_whitespace())
            {
                fence = None;
            }
        } else if let Some((marker_char, marker_len, _)) = marker {
            mark_range(&mut mask, offset, end);
            fence = Some((marker_char, marker_len));
        } else if content.starts_with("    ") || content.starts_with('\t') {
            mark_range(&mut mask, offset, end);
        }
        offset = end;
    }

    let mut open: Option<(usize, usize)> = None;
    let mut pos = 0;
    while pos < bytes.len() {
        if bytes[pos] == b'`' && !mask[pos] {
            let run_start = pos;
            while pos < bytes.len() && bytes[pos] == b'`' {
                pos += 1;
            }
            let run = pos - run_start;
            if let Some((start, len)) = open {
                if run == len {
                    mark_range(&mut mask, start, pos);
                    open = None;
                }
            } else if !backslash_escaped(bytes, run_start) {
                open = Some((run_start, run));
            }
        } else {
            pos += 1;
        }
    }
    mask
}

fn fence_marker(line: &str) -> Option<(u8, usize, usize)> {
    let bytes = line.as_bytes();
    let mut pos = 0;
    while pos < bytes.len() && bytes[pos] == b' ' && pos < 4 {
        pos += 1;
    }
    if pos > 3 || pos >= bytes.len() || !matches!(bytes[pos], b'`' | b'~') {
        return None;
    }
    let marker = bytes[pos];
    let start = pos;
    while pos < bytes.len() && bytes[pos] == marker {
        pos += 1;
    }
    let len = pos - start;
    (len >= 3).then_some((marker, len, pos))
}

fn mark_range(mask: &mut [bool], start: usize, end: usize) {
    for marked in &mut mask[start..end] {
        *marked = true;
    }
}

fn backslash_escaped(bytes: &[u8], pos: usize) -> bool {
    let mut slashes = 0;
    let mut cursor = pos;
    while cursor > 0 && bytes[cursor - 1] == b'\\' {
        slashes += 1;
        cursor -= 1;
    }
    slashes % 2 == 1
}

fn extract_tags(text: &str) -> Result<(String, Vec<Input>, Vec<usize>), Refusal> {
    let mask = code_mask(text);
    let mut body = String::with_capacity(text.len());
    let mut items = Vec::new();
    let mut lines = Vec::new();
    let mut cursor = 0;
    let mut pos = 0;
    let mut line = 1;
    while pos < text.len() {
        if !mask[pos] && line_meta_open_at(text, pos) {
            body.push_str(&text[cursor..pos]);
            // Counted from the last tag, so many tags stay linear.
            line += line_number(&text[cursor..], pos - cursor) - 1;
            let (item, end) = parse_item_tag(text, pos, line, &mask)?;
            items.push(item);
            lines.push(line);
            line += line_number(&text[pos..], end - pos) - 1;
            cursor = end;
            pos = end;
        } else {
            pos += 1;
        }
    }
    body.push_str(&text[cursor..]);
    match misplaced_tag(text, &body) {
        Some(refusal) => Err(refusal),
        None => Ok((body, items, lines)),
    }
}

/// An item tag left in the words would be sent as text, and its note would be lost.
/// HTML such as `<meta charset=utf-8>` has no `id` or `ref`, and code is left alone.
fn misplaced_tag(text: &str, body: &str) -> Option<Refusal> {
    let mask = code_mask(body);
    let pos = (0..body.len()).find(|&pos| {
        !mask[pos]
            && (closing_end_at(body, pos).is_some()
                || meta_open_at(body, pos)
                    && parse_opening(body, pos, 1).is_ok_and(|opening| {
                        ["id", "ref"]
                            .iter()
                            .any(|name| opening.attributes.contains_key(*name))
                    }))
    })?;
    let rest = &body[pos..];
    let shown = &rest[..rest.find(['>', '\n']).map_or(rest.len(), |end| end + 1)];
    let line = text
        .find(shown)
        .map_or(1, |at| line_number(text, at));
    Some(Refusal {
        line: Some(line),
        ..Refusal::new(
            "misplaced_tag",
            "a `<meta>` tag only works at the very start of its own line, with its `</meta>` after the note. Take away any indent, bullet or words before it, or put it in backticks to show it as text",
        )
    })
}

fn parse_item_tag(
    text: &str,
    start: usize,
    line: usize,
    mask: &[bool],
) -> Result<(Input, usize), Refusal> {
    let opening = parse_opening(text, start, line)?;
    let mut item = input_from_attributes(opening.attributes, line)?;
    if opening.self_closing {
        return Ok((item, opening.end));
    }

    if item.reference.is_some() {
        return match scan_closing(text, opening.end, mask, true) {
            CloseScan::Closed {
                content_end,
                close_end,
            } => {
                let markdown = &text[opening.end..content_end];
                if !markdown.trim().is_empty() {
                    item.md = Some(markdown.to_string());
                }
                Ok((item, close_end))
            }
            CloseScan::Opening(_) | CloseScan::End => Ok((item, opening.end)),
        };
    }

    match scan_closing(text, opening.end, mask, false) {
        CloseScan::Closed {
            content_end,
            close_end,
        } => {
            item.md = Some(text[opening.end..content_end].to_string());
            Ok((item, close_end))
        }
        CloseScan::Opening(nested) => Err(tag_error(
            line_number(text, nested),
            "nested_meta",
            Some(&item.id),
            "a meta tag cannot appear inside another item",
        )),
        CloseScan::End => Err(tag_error(
            line,
            "unclosed_markdown",
            Some(&item.id),
            "Markdown is never closed",
        )),
    }
}

struct Opening {
    end: usize,
    self_closing: bool,
    attributes: BTreeMap<String, Option<String>>,
}

fn parse_opening(text: &str, start: usize, line: usize) -> Result<Opening, Refusal> {
    let bytes = text.as_bytes();
    let mut quote = None;
    let mut pos = start + 5;
    let mut last_nonspace = None;
    while pos < bytes.len() {
        let byte = bytes[pos];
        if let Some(active) = quote {
            if byte == active {
                quote = None;
            }
        } else {
            match byte {
                b'\'' | b'"' => quote = Some(byte),
                b'>' => {
                    let self_closing = last_nonspace.is_some_and(|at| {
                        bytes[at] == b'/'
                            && bytes[at + 1..pos].iter().all(|b| b.is_ascii_whitespace())
                    });
                    let attributes_end = if self_closing {
                        last_nonspace.unwrap_or(pos)
                    } else {
                        pos
                    };
                    let source = &text[start + 5..attributes_end];
                    let attributes = parse_attributes(source)
                        .map_err(|(code, reason)| tag_error(line, code, None, &reason))?;
                    return Ok(Opening {
                        end: pos + 1,
                        self_closing,
                        attributes,
                    });
                }
                _ => {
                    if !byte.is_ascii_whitespace() {
                        last_nonspace = Some(pos);
                    }
                }
            }
        }
        pos += 1;
    }
    Err(tag_error(
        line,
        "unclosed_tag",
        None,
        "the meta tag never reaches `>`",
    ))
}

fn parse_attributes(
    source: &str,
) -> Result<BTreeMap<String, Option<String>>, (&'static str, String)> {
    let bytes = source.as_bytes();
    let mut attributes = BTreeMap::new();
    let mut pos = 0;
    while pos < bytes.len() {
        while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
            pos += 1;
        }
        if pos == bytes.len() {
            break;
        }
        if bytes[pos] == b'/' {
            return Err((
                "bad_attribute",
                "a stray `/` appears in the tag".to_string(),
            ));
        }
        let name_start = pos;
        while pos < bytes.len()
            && !bytes[pos].is_ascii_whitespace()
            && !matches!(bytes[pos], b'=' | b'/')
        {
            pos += 1;
        }
        if pos == name_start {
            return Err(("bad_attribute", "an attribute name is empty".to_string()));
        }
        let name = source[name_start..pos].to_ascii_lowercase();
        while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
            pos += 1;
        }
        let mut value = None;
        if pos < bytes.len() && bytes[pos] == b'=' {
            pos += 1;
            while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
                pos += 1;
            }
            if pos == bytes.len() {
                return Err(("bad_attribute", format!("attribute `{name}` has no value")));
            }
            if matches!(bytes[pos], b'\'' | b'"') {
                let quote = bytes[pos];
                pos += 1;
                let value_start = pos;
                while pos < bytes.len() && bytes[pos] != quote {
                    pos += 1;
                }
                if pos == bytes.len() {
                    return Err((
                        "bad_attribute",
                        format!("attribute `{name}` has an unclosed quote"),
                    ));
                }
                value = Some(source[value_start..pos].to_string());
                pos += 1;
                if pos < bytes.len() && !bytes[pos].is_ascii_whitespace() {
                    return Err((
                        "bad_attribute",
                        format!("attribute `{name}` is not separated from the next attribute"),
                    ));
                }
            } else {
                let value_start = pos;
                while pos < bytes.len() && !bytes[pos].is_ascii_whitespace() {
                    pos += 1;
                }
                value = Some(source[value_start..pos].to_string());
            }
        }
        if attributes.insert(name.clone(), value).is_some() {
            return Err((
                "duplicate_attribute",
                format!("attribute `{name}` appears twice"),
            ));
        }
    }
    Ok(attributes)
}

fn input_from_attributes(
    mut attributes: BTreeMap<String, Option<String>>,
    line: usize,
) -> Result<Input, Refusal> {
    let id = attributes.remove("id").flatten().unwrap_or_default();
    if id.is_empty() {
        return Err(tag_error(
            line,
            "missing_id",
            None,
            "id is required; this also catches an ordinary HTML meta tag",
        ));
    }
    let title = attributes.remove("title").flatten();
    let reference = attributes.remove("ref").flatten();
    let attach = match attributes.remove("attach") {
        None => false,
        Some(None) => true,
        Some(Some(value)) if value.eq_ignore_ascii_case("true") => true,
        Some(Some(value)) if value.eq_ignore_ascii_case("yes") => true,
        Some(Some(value)) if value == "1" => true,
        Some(Some(value)) if value.eq_ignore_ascii_case("false") => false,
        Some(Some(value)) if value.eq_ignore_ascii_case("no") => false,
        Some(Some(value)) if value == "0" => false,
        Some(Some(value)) => {
            return Err(tag_error(
                line,
                "bad_attach",
                Some(&id),
                &format!("attach value `{value}` is ambiguous"),
            ));
        }
    };
    let extra = attributes
        .into_iter()
        .map(|(key, value)| (key, value.unwrap_or_default()))
        .collect();
    Ok(Input {
        id,
        title,
        reference,
        md: None,
        attach,
        extra,
        voice_note: false,
    })
}

enum CloseScan {
    Closed {
        content_end: usize,
        close_end: usize,
    },
    Opening(usize),
    End,
}

fn scan_closing(text: &str, from: usize, mask: &[bool], line_openings_only: bool) -> CloseScan {
    let mut pos = from;
    while pos < text.len() {
        if !mask[pos] {
            if let Some(close_end) = closing_end_at(text, pos) {
                return CloseScan::Closed {
                    content_end: pos,
                    close_end,
                };
            }
            let opening = if line_openings_only {
                line_meta_open_at(text, pos)
            } else {
                meta_open_at(text, pos)
            };
            if opening {
                return CloseScan::Opening(pos);
            }
        }
        pos += 1;
    }
    CloseScan::End
}

fn closing_end_at(text: &str, pos: usize) -> Option<usize> {
    if !ascii_starts_with(text, pos, "</meta") {
        return None;
    }
    let bytes = text.as_bytes();
    let mut end = pos + 6;
    while end < bytes.len() && bytes[end].is_ascii_whitespace() {
        end += 1;
    }
    (bytes.get(end) == Some(&b'>')).then_some(end + 1)
}

fn line_meta_open_at(text: &str, pos: usize) -> bool {
    (pos == 0 || text.as_bytes().get(pos.wrapping_sub(1)) == Some(&b'\n'))
        && meta_open_at(text, pos)
}

fn meta_open_at(text: &str, pos: usize) -> bool {
    if !ascii_starts_with(text, pos, "<meta") {
        return false;
    }
    match text.as_bytes().get(pos + 5) {
        Some(byte) => byte.is_ascii_whitespace() || matches!(byte, b'/' | b'>'),
        None => false,
    }
}

fn ascii_starts_with(text: &str, pos: usize, prefix: &str) -> bool {
    let bytes = text.as_bytes();
    let prefix = prefix.as_bytes();
    bytes.len() >= pos + prefix.len()
        && bytes[pos..pos + prefix.len()]
            .iter()
            .zip(prefix)
            .all(|(a, b)| a.to_ascii_lowercase() == *b)
}

fn line_number(text: &str, pos: usize) -> usize {
    text[..pos].bytes().filter(|byte| *byte == b'\n').count() + 1
}

fn tag_error(line: usize, code: &'static str, id: Option<&str>, reason: &str) -> Refusal {
    Refusal::new(code, reason)
        .item(id.unwrap_or_default())
        .line(Some(line))
}

struct TagShell {
    open_end: usize,
    self_closing: bool,
    has_ref: bool,
}

fn tag_shell(text: &str, start: usize) -> Option<TagShell> {
    let bytes = text.as_bytes();
    let mut quote = None;
    let mut pos = start + 5;
    let mut last_nonspace = None;
    while pos < bytes.len() {
        let byte = bytes[pos];
        if let Some(active) = quote {
            if byte == active {
                quote = None;
            }
        } else {
            match byte {
                b'\'' | b'"' => quote = Some(byte),
                b'>' => {
                    let self_closing = last_nonspace.is_some_and(|at| {
                        bytes[at] == b'/'
                            && bytes[at + 1..pos].iter().all(|b| b.is_ascii_whitespace())
                    });
                    let attributes_end = if self_closing {
                        last_nonspace.unwrap_or(pos)
                    } else {
                        pos
                    };
                    let has_ref = parse_attributes(&text[start + 5..attributes_end])
                        .map(|attributes| attributes.contains_key("ref"))
                        .unwrap_or(false);
                    return Some(TagShell {
                        open_end: pos + 1,
                        self_closing,
                        has_ref,
                    });
                }
                _ => {
                    if !byte.is_ascii_whitespace() {
                        last_nonspace = Some(pos);
                    }
                }
            }
        }
        pos += 1;
    }
    None
}

/// A reply while it is being written: an item tag stays hidden from its first letter.
pub(crate) fn streaming_words(text: &str) -> String {
    if text.contains('<') {
        stream_visible(text, false)
    } else {
        text.to_string()
    }
}

fn stream_visible(text: &str, finish: bool) -> String {
    let mask = code_mask(text);
    let mut out = String::with_capacity(text.len());
    let mut pos = 0;
    while pos < text.len() {
        if !mask[pos] && line_meta_open_at(text, pos) {
            let Some(shell) = tag_shell(text, pos) else {
                break;
            };
            if shell.self_closing {
                pos = shell.open_end;
                continue;
            }
            match scan_closing(text, shell.open_end, &mask, true) {
                CloseScan::Closed { close_end, .. } => {
                    pos = close_end;
                    continue;
                }
                CloseScan::Opening(_) if shell.has_ref => {
                    pos = shell.open_end;
                    continue;
                }
                CloseScan::End if finish && shell.has_ref => {
                    pos = shell.open_end;
                    continue;
                }
                _ => break,
            }
        }
        if !finish && !mask[pos] && partial_meta_open_at(text, pos) {
            break;
        }
        let Some(ch) = text[pos..].chars().next() else {
            break;
        };
        out.push(ch);
        pos += ch.len_utf8();
    }
    out
}

fn partial_meta_open_at(text: &str, pos: usize) -> bool {
    if !(pos == 0 || text.as_bytes().get(pos.wrapping_sub(1)) == Some(&b'\n'))
        || text.as_bytes().get(pos) != Some(&b'<')
    {
        return false;
    }
    let rest = &text[pos..];
    if rest.len() > 5 {
        return false;
    }
    let mut candidate = String::with_capacity(rest.len());
    for ch in rest.chars() {
        candidate.push(ch.to_ascii_lowercase());
    }
    "<meta".starts_with(&candidate)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ref_item(id: &str, reference: &str) -> Input {
        Input {
            id: id.to_string(),
            reference: Some(reference.to_string()),
            ..Input::default()
        }
    }

    fn note_item(id: &str, markdown: &str) -> Input {
        Input {
            id: id.to_string(),
            md: Some(markdown.to_string()),
            ..Input::default()
        }
    }

    fn parse_one(tag: &str) -> Result<Input, Refusal> {
        let body = format!("[open](meta:item)\n{tag}");
        let (_, items) = parse_tags(&body)?;
        assert_eq!(items.len(), 1);
        Ok(items.into_iter().next().unwrap())
    }

    #[test]
    fn strict_input_deserializes_contract_shape() {
        let input: Input = serde_json::from_value(json!({
            "id": "ROWS",
            "title": "Rows",
            "ref": "upload:0000000000000000000000000000002a.png",
            "attach": true,
            "extra": {"origin": "test"},
            "voice_note": true
        }))
        .unwrap();
        assert_eq!(input.id, "ROWS");
        assert_eq!(
            input.reference.as_deref(),
            Some("upload:0000000000000000000000000000002a.png")
        );
        assert!(input.attach);
        assert_eq!(input.extra["origin"], "test");
        assert!(input.voice_note);
        assert!(serde_json::from_value::<Input>(json!({"id":"x", "unexpected": 1})).is_err());
    }

    #[test]
    fn normalize_accepts_words_only_and_visible_items() {
        normalize("words only", &mut []).unwrap();

        let mut attached = vec![ref_item(
            "file",
            "upload:00000000000000000000000000000001.png",
        )];
        attached[0].attach = true;
        normalize("", &mut attached).unwrap();

        let mut linked = vec![ref_item(
            "file",
            "upload:00000000000000000000000000000001.png",
        )];
        normalize("See [the file](meta:file).", &mut linked).unwrap();

        let mut twice = vec![ref_item(
            "file",
            "upload:00000000000000000000000000000001.png",
        )];
        normalize("[one](meta:file) [two](meta:file)", &mut twice).unwrap();
    }

    #[test]
    fn a_hidden_item_needs_words_beside_it() {
        let mut hidden = vec![ref_item(
            "file",
            "upload:00000000000000000000000000000001.png",
        )];
        normalize("words with no reference", &mut hidden).unwrap();
        let error = normalize(" \n", &mut hidden).unwrap_err().to_string();
        assert!(error.starts_with("nothing_visible"), "{error}");
    }

    #[test]
    fn normalize_lowercases_ids_and_voice_note_forces_attach() {
        let mut items = vec![ref_item(
            "ROWS",
            "upload:00000000000000000000000000000001.png",
        )];
        items[0].voice_note = true;
        normalize("[audio](meta:rows)", &mut items).unwrap();
        assert_eq!(items[0].id, "rows");
        assert!(items[0].attach);
    }

    #[test]
    fn normalize_enforces_ids_sources_and_item_limit() {
        for id in ["", "A!", "too_longabcdefghijklmnopqrstuvwxyz"] {
            let mut items = vec![ref_item(id, "upload:00000000000000000000000000000001.png")];
            assert!(normalize("[x](meta:x)", &mut items).is_err());
        }

        let mut duplicate = vec![
            ref_item("one", "upload:00000000000000000000000000000001.png"),
            ref_item("ONE", "upload:00000000000000000000000000000002.png"),
        ];
        duplicate[0].attach = true;
        let error = normalize("", &mut duplicate).unwrap_err().to_string();
        assert!(error.contains("duplicate_id"), "{error}");

        let mut neither = vec![Input {
            id: "x".to_string(),
            ..Input::default()
        }];
        let error = normalize("[x](meta:x)", &mut neither)
            .unwrap_err()
            .to_string();
        assert!(error.contains("missing_source"), "{error}");

        let mut both = vec![Input {
            id: "x".to_string(),
            reference: Some("upload:00000000000000000000000000000001.png".to_string()),
            md: Some("note".to_string()),
            ..Input::default()
        }];
        let error = normalize("[x](meta:x)", &mut both).unwrap_err().to_string();
        assert!(error.contains("conflicting_sources"), "{error}");

        let mut eight = (0..MAX_ITEMS)
            .map(|n| {
                let mut item = ref_item(
                    &format!("i{n}"),
                    "upload:00000000000000000000000000000001.png",
                );
                item.attach = true;
                item
            })
            .collect::<Vec<_>>();
        normalize("", &mut eight).unwrap();
        let mut nine = eight.clone();
        nine.push(ref_item(
            "i9",
            "upload:00000000000000000000000000000001.png",
        ));
        let error = normalize("", &mut nine).unwrap_err().to_string();
        assert!(error.starts_with("too_many_items"), "{error}");
    }

    #[test]
    fn normalize_enforces_note_extra_and_reference_limits() {
        let exact = "x".repeat(MAX_NOTE_BYTES);
        let mut items = vec![note_item("note", &exact)];
        normalize("[n](meta:note)", &mut items).unwrap();

        let too_large = "x".repeat(MAX_NOTE_BYTES + 1);
        let mut items = vec![note_item("note", &too_large)];
        let error = normalize("[n](meta:note)", &mut items)
            .unwrap_err()
            .to_string();
        assert!(error.contains("note_too_large"), "{error}");

        let mut items = vec![ref_item(
            "file",
            "upload:00000000000000000000000000000001.png",
        )];
        items[0].attach = true;
        items[0]
            .extra
            .insert("k".to_string(), "x".repeat(MAX_EXTRA_BYTES - 1));
        normalize("", &mut items).unwrap();
        items[0].extra.insert("more".to_string(), "x".to_string());
        let error = normalize("", &mut items).unwrap_err().to_string();
        assert!(error.contains("extra_too_large"), "{error}");

        for reference in [
            "upload:0000000000000000000000000000002a.png",
            "artifact:lab/run/import@3",
            "canvas:project/hero",
            "canvas:project/hero/button@7",
        ] {
            let mut items = vec![ref_item("file", reference)];
            items[0].attach = true;
            normalize("", &mut items)
                .unwrap_or_else(|error| panic!("{reference} should be valid: {error}"));
        }
        for reference in [
            "http://example.test/x",
            "upload:",
            "upload:u42",
            "upload:/home/me/.snippet/uploads/0000000000000000000000000000002a.png",
            "artifact:report",
            "artifact:a/b@x",
            "canvas:project",
            "canvas:project@3",
            "canvas:a/b/c/d",
        ] {
            let mut items = vec![ref_item("file", reference)];
            items[0].attach = true;
            assert!(normalize("", &mut items).is_err(), "{reference}");
        }
    }

    #[test]
    fn normalize_checks_missing_links_and_cycles() {
        let mut missing = vec![ref_item(
            "file",
            "upload:00000000000000000000000000000001.png",
        )];
        missing[0].attach = true;
        let error = normalize("[x](meta:absent)", &mut missing)
            .unwrap_err()
            .to_string();
        assert!(error.contains("missing_item"), "{error}");

        let mut cycle = vec![
            note_item("a", "See [b](meta:b)."),
            note_item("b", "See [a](meta:a)."),
        ];
        let error = normalize("[a](meta:a)", &mut cycle)
            .unwrap_err()
            .to_string();
        assert!(error.contains("circular_items"), "{error}");

        let mut chain = vec![
            note_item("a", "See [b](meta:b)."),
            note_item("b", "details"),
        ];
        normalize("[a](meta:a)", &mut chain).unwrap();
    }

    #[test]
    fn markdown_links_ignore_code_and_plain_text() {
        let text = "See [rows](meta:rows). ` [code](meta:code) ` meta:plain /tmp/meta:path";
        assert_eq!(links(text), vec!["rows"]);

        let fenced = "```\n[x](meta:fenced)\n```\n[yes](meta:yes)";
        assert_eq!(links(fenced), vec!["yes"]);

        let indented = "    [x](meta:indented)\n[yes](meta:yes)";
        assert_eq!(links(indented), vec!["yes"]);

        assert_eq!(links("[one](meta:a) [two](meta:a)"), vec!["a", "a"]);
        assert_eq!(links("[web](https://example.test)"), Vec::<String>::new());
    }

    #[test]
    fn visible_words_turns_only_meta_links_into_labels() {
        assert_eq!(
            visible_words("See [the 12 rows](meta:rows) and [the web](https://example.test)."),
            "See the 12 rows and [the web](https://example.test)."
        );
        let code = "`[code](meta:code)`\n```\n[fenced](meta:fenced)\n```";
        assert_eq!(visible_words(code), code);
        assert_eq!(
            visible_words("plain meta:id /path/meta:id"),
            "plain meta:id /path/meta:id"
        );
    }

    #[test]
    fn tags_accept_capitalization_order_spacing_quotes_and_line_breaks() {
        let item = parse_one(
            "<META\n  ATTACH=YES\n  data-note = 'kept text'\n  REF = upload:0000000000000000000000000000002a.png\n  ID = 'ITEM'\n/>",
        )
        .unwrap();
        assert_eq!(item.id, "item");
        assert_eq!(
            item.reference.as_deref(),
            Some("upload:0000000000000000000000000000002a.png")
        );
        assert!(item.attach);
        assert_eq!(item.extra["data-note"], "kept text");
    }

    #[test]
    fn tags_accept_self_closing_explicit_close_and_open_ref() {
        for tag in [
            "<meta id=item ref=upload:0000000000000000000000000000002a.png />",
            "<meta id=item ref=upload:0000000000000000000000000000002a.png></meta>",
            "<meta id=item ref=upload:0000000000000000000000000000002a.png>",
        ] {
            let item = parse_one(tag).unwrap_or_else(|error| panic!("{tag}: {error}"));
            assert_eq!(
                item.reference.as_deref(),
                Some("upload:0000000000000000000000000000002a.png")
            );
            assert_eq!(item.md, None);
        }

        let item =
            parse_one("<meta id=item ref=upload:0000000000000000000000000000002a.png/>").unwrap();
        assert_eq!(
            item.reference.as_deref(),
            Some("upload:0000000000000000000000000000002a.png")
        );
    }

    #[test]
    fn tags_accept_attach_spellings_and_extra_attributes() {
        for spelling in ["attach", "attach=true", "attach=yes", "attach=1"] {
            let item = parse_one(&format!(
                "<meta id=item ref=upload:00000000000000000000000000000001.png {spelling}>"
            ))
            .unwrap();
            assert!(item.attach, "{spelling}");
        }
        for spelling in ["", "attach=false", "attach=no", "attach=0"] {
            let tag = format!(
                "<meta id=item ref=upload:00000000000000000000000000000001.png {spelling}>"
            );
            let item = parse_one(&tag).unwrap();
            assert!(!item.attach, "{spelling}");
        }
        let item = parse_one(
            "<meta id=item ref=upload:00000000000000000000000000000001.png bare x-test='abc'>",
        )
        .unwrap();
        assert_eq!(item.extra["bare"], "");
        assert_eq!(item.extra["x-test"], "abc");
    }

    #[test]
    fn tags_parse_markdown_items_and_cut_tags_from_body() {
        let source = "12 rows failed. See [the rows](meta:rows).\n\n<meta id=rows ref=upload:0000000000000000000000000000002a.png />\n<meta id=how title='How I checked'>Compared with [the source](meta:src).</meta>\n<META ref=artifact:lab/run/import@3 id=src attach>";
        let (body, items) = parse_tags(source).unwrap();
        assert_eq!(body, "12 rows failed. See [the rows](meta:rows).\n\n\n\n");
        assert!(!body.contains("<meta"));
        assert_eq!(items.len(), 3);
        assert_eq!(items[1].title.as_deref(), Some("How I checked"));
        assert_eq!(
            items[1].md.as_deref(),
            Some("Compared with [the source](meta:src).")
        );
        assert!(items[2].attach);
    }

    #[test]
    fn tags_refuse_missing_or_duplicate_ids_with_line_numbers() {
        let error = parse_tags("words\n\n<meta charset=utf-8>")
            .unwrap_err()
            .to_string();
        assert!(error.contains("line 3"), "{error}");
        assert!(error.contains("missing_id"), "{error}");

        let error = parse_tags("[x](meta:a)\n<meta id=a ref=upload:00000000000000000000000000000001.png>\n<meta id=A ref=upload:00000000000000000000000000000002.png>")
            .unwrap_err().to_string();
        assert!(error.contains("duplicate_id"), "{error}");
        assert!(error.contains("line 3"), "{error}");
    }

    #[test]
    fn tags_refuse_source_ambiguity_and_bad_attributes() {
        let both = parse_tags(
            "[x](meta:a)\n<meta id=a ref=upload:00000000000000000000000000000001.png>note</meta>",
        )
        .unwrap_err()
        .to_string();
        assert!(both.contains("conflicting_sources"), "{both}");

        let neither = parse_tags("[x](meta:a)\n<meta id=a></meta>")
            .unwrap_err()
            .to_string();
        assert!(neither.contains("missing_source"), "{neither}");

        let duplicate = parse_tags(
            "[x](meta:a)\n<meta id=a id=b ref=upload:00000000000000000000000000000001.png>",
        )
        .unwrap_err()
        .to_string();
        assert!(duplicate.contains("duplicate_attribute"), "{duplicate}");

        let attach =
            parse_tags("[x](meta:a)\n<meta id=a ref=upload:00000000000000000000000000000001.png attach=perhaps>").unwrap_err().to_string();
        assert!(attach.contains("bad_attach"), "{attach}");
    }

    #[test]
    fn tags_refuse_unclosed_markdown_and_nested_tags() {
        let unclosed = parse_tags("[x](meta:a)\n<meta id=a>note")
            .unwrap_err()
            .to_string();
        assert!(unclosed.contains("unclosed_markdown"), "{unclosed}");

        let nested = parse_tags("[x](meta:a)\n<meta id=a>one\n<meta id=b ref=upload:00000000000000000000000000000001.png>\n</meta>")
            .unwrap_err().to_string();
        assert!(nested.contains("nested_meta"), "{nested}");
    }

    #[test]
    fn tags_in_code_are_never_read_as_tags() {
        let fenced = "before\n```\n<meta charset=utf-8>\n```\nafter";
        let (body, items) = parse_tags(fenced).unwrap();
        assert_eq!(body, fenced);
        assert!(items.is_empty());

        let inline = "before `code\n<meta charset=utf-8>\nmore` after";
        let (body, items) = parse_tags(inline).unwrap();
        assert_eq!(body, inline);
        assert!(items.is_empty());
    }

    #[test]
    fn tags_refuse_missing_links_and_hidden_only_after_extraction() {
        let missing = parse_tags(
            "[x](meta:missing)\n<meta id=a ref=upload:00000000000000000000000000000001.png attach>",
        )
        .unwrap_err()
        .to_string();
        assert!(missing.contains("missing_item"), "{missing}");

        let hidden =
            parse_tags("\n<meta id=a ref=upload:00000000000000000000000000000001.png>")
                .unwrap_err()
                .to_string();
        assert!(hidden.starts_with("nothing_visible"), "{hidden}");
    }

    #[test]
    fn stream_holds_split_tags_and_never_shows_tag_text() {
        let chunks = ["See this\n<me", "ta id=a ref=up", "load:u1 /", ">\nafter"];
        let mut stream = TagStream::new();
        let mut shown = String::new();
        for chunk in chunks {
            let out = stream.push(chunk);
            assert!(!out.contains("<meta"), "{out}");
            shown.push_str(&out);
        }
        shown.push_str(&stream.finish());
        assert_eq!(shown, "See this\n\nafter");
    }

    #[test]
    fn stream_holds_note_contents_until_the_close() {
        let mut stream = TagStream::new();
        let mut shown = String::new();
        for chunk in ["before\n<meta id=a>hid", "den</met", "a>\nafter"] {
            shown.push_str(&stream.push(chunk));
        }
        shown.push_str(&stream.finish());
        assert_eq!(shown, "before\n\nafter");
    }

    #[test]
    fn unmatched_brackets_keep_later_links() {
        for (text, visible, targets) in [
            ("[[[ [a](meta:a)", "[[[ a", &["a"][..]),
            ("]] [a](meta:a) [", "]] a [", &["a"]),
            ("[a [b](meta:b)", "[a b", &["b"]),
            ("[a [b](x)](meta:a)", "a [b](x)", &["a"]),
            ("[[b](meta:b)]( )", "[b]( )", &["b"]),
            ("[a](<meta:a [b](meta:b)", "[a](<meta:a b", &["b"]),
            (r"[a](<meta:a\>)", r"a", &[r"a\"]),
            (r"[a\](meta:x) [b](meta:b)", r"[a\](meta:x) b", &["b"]),
            (
                r"\[a](meta:a) [b\]](meta:b\))",
                r"\[a](meta:a) b\]",
                &[r"b\)"],
            ),
            (
                "![a](meta:a) [b](https://x) [c](meta:c",
                "![a](meta:a) [b](https://x) [c](meta:c",
                &[],
            ),
            ("`[` [a](meta:a) `]`", "`[` a `]`", &["a"]),
        ] {
            assert_eq!(visible_words(text), visible, "{text}");
            assert_eq!(links(text), targets, "{text}");
        }
        let error = normalize("[[[\n[a](meta:gone)", &mut []).unwrap_err();
        assert_eq!((error.code, error.line), ("missing_item", Some(2)));
    }

    #[test]
    fn pathological_text_is_scanned_in_bounded_time() {
        const SIZE: usize = 512 * 1024;
        let started = std::time::Instant::now();
        for unit in ["[", "[a](", "[a](<", "[]", "\\[", "![", "[`"] {
            let text = unit.repeat(SIZE / unit.len());
            assert_eq!(visible_words(&text), text, "{unit}");
            // The closing `)` gives every `[a](<` a target to look for.
            assert_eq!(
                links(&format!("{text} )\n[a](meta:a)")).last().unwrap(),
                "a"
            );
        }
        let nested = format!("{}{}", "[".repeat(SIZE / 4), "](<)".repeat(SIZE / 4));
        assert!(links(&nested).is_empty());

        let tag = "<meta id=a ref=x>\n";
        let error = parse_tags(&tag.repeat(SIZE / tag.len())).unwrap_err();
        assert_eq!(error.code, "too_many_items");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(20),
            "{:?}",
            started.elapsed()
        );
    }
}
