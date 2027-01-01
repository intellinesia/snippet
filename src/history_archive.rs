use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::{Read, Write};

use crate::llm::HarnessMessage;
use crate::store::{Store, StoreError};

/// Ensure SQLite archive and FTS5 tables are created.
pub fn ensure_schema(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS session_history_archive (
            archive_id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL,
            ordinal INTEGER NOT NULL,
            role TEXT NOT NULL,
            tool_name TEXT,
            summary TEXT NOT NULL,
            affected_paths TEXT NOT NULL,
            status TEXT NOT NULL,
            payload_compressed BLOB NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_sha_session ON session_history_archive(session_id, ordinal);

        CREATE VIRTUAL TABLE IF NOT EXISTS session_history_fts USING fts5(
            archive_id UNINDEXED,
            session_id UNINDEXED,
            tool_name,
            summary,
            affected_paths,
            searchable_text,
            tokenize = 'unicode61'
        );",
    )
}

pub fn compress_payload(data: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(data)?;
    encoder.finish()
}

pub fn decompress_payload(compressed: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    let mut decoder = GzDecoder::new(compressed);
    let mut out = Vec::new();
    decoder.read_to_end(&mut out)?;
    Ok(out)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArchivedTurnSummary {
    pub archive_id: i64,
    pub ordinal: usize,
    pub role: String,
    pub tool_name: Option<String>,
    pub summary: String,
    pub affected_paths: String,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArchivedTurnDetail {
    pub archive_id: i64,
    pub session_id: String,
    pub ordinal: i64,
    pub role: String,
    pub tool_name: Option<String>,
    pub summary: String,
    pub affected_paths: String,
    pub status: String,
    pub created_at: String,
    pub payload: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistorySearchResult {
    pub archive_id: i64,
    pub role: String,
    pub tool_name: Option<String>,
    pub summary: String,
    pub affected_paths: String,
    pub status: String,
    pub snippet: String,
}

/// Archive a sequence of messages into SQLite and FTS5 index, returning the
/// summary records used to generate micro-pointers.
pub fn archive_messages(
    store: &Store,
    session_id: &str,
    messages: &[HarnessMessage],
    now: &str,
) -> Result<Vec<ArchivedTurnSummary>, StoreError> {
    store.with_connection(|conn| {
        let tx = conn.unchecked_transaction()?;
        let start_ordinal: i64 = tx.query_row(
            "SELECT COALESCE(MAX(ordinal) + 1, 0) FROM session_history_archive WHERE session_id = ?1",
            params![session_id],
            |row| row.get(0),
        )?;
        let mut summaries = Vec::with_capacity(messages.len());

        let archivable = messages.iter().filter(|m| {
            !matches!(m, HarnessMessage::System { .. } | HarnessMessage::Summary { .. })
        });
        for (idx, msg) in archivable.enumerate() {
            let ordinal = start_ordinal + idx as i64;
            let (role, tool_name, summary, affected_paths, status, searchable_text) =
                extract_message_metadata(msg);

            let raw_json = serde_json::to_vec(msg).map_err(|e| {
                rusqlite::Error::ToSqlConversionFailure(Box::new(e))
            })?;
            let compressed = compress_payload(&raw_json).map_err(|e| {
                rusqlite::Error::ToSqlConversionFailure(Box::new(e))
            })?;

            tx.execute(
                "INSERT INTO session_history_archive (
                    session_id, ordinal, role, tool_name, summary, affected_paths, status, payload_compressed, created_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    session_id,
                    ordinal,
                    role,
                    tool_name,
                    summary,
                    affected_paths,
                    status,
                    compressed,
                    now
                ],
            )?;

            let archive_id = tx.last_insert_rowid();

            // Insert into full text search index
            tx.execute(
                "INSERT INTO session_history_fts (
                    archive_id, session_id, tool_name, summary, affected_paths, searchable_text
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    archive_id,
                    session_id,
                    tool_name.as_deref().unwrap_or(""),
                    &summary,
                    &affected_paths,
                    &searchable_text
                ],
            )?;

            summaries.push(ArchivedTurnSummary {
                archive_id,
                ordinal: ordinal as usize,
                role,
                tool_name,
                summary,
                affected_paths,
                status,
            });
        }

        tx.commit()?;
        Ok(summaries)
    })
}

/// Retrieve and hydrate the unabridged turn payload by archive_id.
pub fn recall_turn(
    store: &Store,
    session_id: &str,
    archive_id: i64,
) -> Result<Option<ArchivedTurnDetail>, StoreError> {
    store.with_connection(|conn| {
        let mut stmt = conn.prepare(
            "SELECT archive_id, session_id, ordinal, role, tool_name, summary, affected_paths, status, created_at, payload_compressed
             FROM session_history_archive
             WHERE archive_id = ?1 AND session_id = ?2",
        )?;

        let row = stmt.query_row(params![archive_id, session_id], |row| {
            let archive_id: i64 = row.get(0)?;
            let session_id: String = row.get(1)?;
            let ordinal: i64 = row.get(2)?;
            let role: String = row.get(3)?;
            let tool_name: Option<String> = row.get(4)?;
            let summary: String = row.get(5)?;
            let affected_paths: String = row.get(6)?;
            let status: String = row.get(7)?;
            let created_at: String = row.get(8)?;
            let compressed: Vec<u8> = row.get(9)?;
            Ok((
                archive_id,
                session_id,
                ordinal,
                role,
                tool_name,
                summary,
                affected_paths,
                status,
                created_at,
                compressed,
            ))
        }).optional()?;

        let Some((
            archive_id,
            session_id,
            ordinal,
            role,
            tool_name,
            summary,
            affected_paths,
            status,
            created_at,
            compressed,
        )) = row else {
            return Ok(None);
        };

        let raw = decompress_payload(&compressed).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Blob, Box::new(e))
        })?;
        let payload: Value = serde_json::from_slice(&raw).unwrap_or(Value::Null);

        Ok(Some(ArchivedTurnDetail {
            archive_id,
            session_id,
            ordinal,
            role,
            tool_name,
            summary,
            affected_paths,
            status,
            created_at,
            payload,
        }))
    })
}

/// Retrieve and hydrate multiple turns by IDs.
pub fn recall_turns(
    store: &Store,
    session_id: &str,
    archive_ids: &[i64],
) -> Result<Vec<ArchivedTurnDetail>, StoreError> {
    let mut turns = Vec::with_capacity(archive_ids.len());
    for &id in archive_ids {
        if let Some(turn) = recall_turn(store, session_id, id)? {
            turns.push(turn);
        }
    }
    Ok(turns)
}

/// Retrieve and hydrate a contiguous range of turns [from_id..=to_id].
pub fn recall_turn_range(
    store: &Store,
    session_id: &str,
    from_id: i64,
    to_id: i64,
    limit: usize,
) -> Result<Vec<ArchivedTurnDetail>, StoreError> {
    store.with_connection(|conn| {
        let mut stmt = conn.prepare(
            "SELECT archive_id, session_id, ordinal, role, tool_name, summary, affected_paths, status, created_at, payload_compressed
             FROM session_history_archive
             WHERE session_id = ?1 AND archive_id >= ?2 AND archive_id <= ?3
             ORDER BY archive_id ASC
             LIMIT ?4",
        )?;

        let rows = stmt.query_map(params![session_id, from_id, to_id, limit as i64], |row| {
            let archive_id: i64 = row.get(0)?;
            let session_id: String = row.get(1)?;
            let ordinal: i64 = row.get(2)?;
            let role: String = row.get(3)?;
            let tool_name: Option<String> = row.get(4)?;
            let summary: String = row.get(5)?;
            let affected_paths: String = row.get(6)?;
            let status: String = row.get(7)?;
            let created_at: String = row.get(8)?;
            let compressed: Vec<u8> = row.get(9)?;
            Ok((
                archive_id,
                session_id,
                ordinal,
                role,
                tool_name,
                summary,
                affected_paths,
                status,
                created_at,
                compressed,
            ))
        })?;

        let mut results = Vec::new();
        for r in rows {
            let (
                archive_id,
                session_id,
                ordinal,
                role,
                tool_name,
                summary,
                affected_paths,
                status,
                created_at,
                compressed,
            ) = r?;
            let raw = decompress_payload(&compressed).map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Blob, Box::new(e))
            })?;
            let payload: Value = serde_json::from_slice(&raw).unwrap_or(Value::Null);
            results.push(ArchivedTurnDetail {
                archive_id,
                session_id,
                ordinal,
                role,
                tool_name,
                summary,
                affected_paths,
                status,
                created_at,
                payload,
            });
        }
        Ok(results)
    })
}

/// Search conversation history using SQLite FTS5 (BM25 ranking).
pub fn search_history(
    store: &Store,
    session_id: &str,
    query: &str,
    limit: usize,
) -> Result<Vec<HistorySearchResult>, StoreError> {
    let sanitized_query = sanitize_fts5_query(query);
    if sanitized_query.is_empty() {
        return Ok(Vec::new());
    }

    store.with_connection(|conn| {
        let mut stmt = conn.prepare(
            "SELECT a.archive_id, a.role, a.tool_name, a.summary, a.affected_paths, a.status,
                    snippet(session_history_fts, 5, '', '', '…', 16) AS snip
             FROM session_history_fts f
             JOIN session_history_archive a ON a.archive_id = f.archive_id
             WHERE session_history_fts MATCH ?1 AND f.session_id = ?2
             ORDER BY rank
             LIMIT ?3",
        )?;

        let rows = stmt.query_map(params![sanitized_query, session_id, limit as i64], |row| {
            Ok(HistorySearchResult {
                archive_id: row.get(0)?,
                role: row.get(1)?,
                tool_name: row.get(2)?,
                summary: row.get(3)?,
                affected_paths: row.get(4)?,
                status: row.get(5)?,
                snippet: row.get(6)?,
            })
        })?;

        let mut results = Vec::new();
        for r in rows {
            results.push(r?);
        }
        Ok(results)
    })
}

/// One archived message as plain text: a `#id` heading, then the message.
pub fn render_turn(turn: &ArchivedTurnDetail) -> String {
    let heading = match &turn.tool_name {
        Some(tool) if turn.role == "tool" => format!("#{} tool: {tool}", turn.archive_id),
        _ => format!("#{} {}", turn.archive_id, turn.role),
    };
    let body = match serde_json::from_value::<HarnessMessage>(turn.payload.clone()) {
        Ok(HarnessMessage::User { content, .. }) => content,
        Ok(HarnessMessage::Assistant {
            content,
            tool_calls,
        }) => {
            let mut text = content.trim_end().to_string();
            for call in tool_calls {
                if !text.is_empty() {
                    text.push('\n');
                }
                text.push_str(&format!("→ {} {}", call.name, call.arguments));
            }
            text
        }
        Ok(HarnessMessage::ToolResult { content, .. }) => crate::llm::render_tool_result(&content),
        Ok(HarnessMessage::System { content }) | Ok(HarnessMessage::Summary { content, .. }) => {
            content
        }
        Err(_) => turn.summary.clone(),
    };
    format!("{heading}\n{}\n", body.trim_end())
}

#[derive(Debug, Clone)]
pub struct EventHit {
    pub ordinal: i64,
    pub kind: String,
    pub created_at: String,
    pub text: String,
}

const SEARCHABLE_KINDS: [&str; 5] = [
    "user_input",
    "assistant_text",
    "tool_call",
    "tool_result",
    "system_decision",
];

/// Only a block the daemon wrote is cut. Its text is escaped, so it never holds a
/// raw `<` or `>`, and inside tool JSON its quotes and newlines carry backslashes.
fn without_items_envelope(text: &str) -> String {
    static BLOCK: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(
            r#"<items(?: message=\\*"sm-[0-9a-f-]{36}\\*")?>(?:\s|\\+n)*read\.item event_id=[^<>]*</items>"#,
        )
        .expect("valid regex")
    });
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0;
    for block in BLOCK.find_iter(text) {
        out.push_str(&text[cursor..block.start()]);
        cursor = block.end();
        if out.ends_with('\n') && text[cursor..].starts_with('\n') {
            cursor += 1;
        }
    }
    out.push_str(&text[cursor..]);
    out
}

fn visible_index_words(text: &str) -> String {
    static DESK_TAG: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(\[msg:[^\]]+\]) \(items [a-z0-9_,-]+; read\.item opens one\)")
            .expect("valid regex")
    });
    let text = without_items_envelope(text);
    crate::items::visible_words(&DESK_TAG.replace_all(&text, "$1"))
}

fn event_text(kind: &str, payload: &Value) -> String {
    let field = |k: &str| {
        payload
            .get(k)
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string()
    };
    let raw = match kind {
        "tool_call" => format!(
            "{} {}",
            field("tool_name"),
            payload
                .get("arguments")
                .map(Value::to_string)
                .unwrap_or_default()
        ),
        "tool_result" => format!(
            "{} {}",
            field("tool_name"),
            payload
                .get("result")
                .map(Value::to_string)
                .unwrap_or_default()
        ),
        "system_decision" => format!("{}: {}", field("step"), field("reasoning")),
        _ => field("text"),
    };
    visible_index_words(&raw)
}

fn clip_text(text: &str, max: usize) -> String {
    match text.char_indices().nth(max) {
        Some((cut, _)) => format!("{}…", &text[..cut]),
        None => text.to_string(),
    }
}

fn hit_snippet(text: &str, words: &[String]) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let lower = flat.to_lowercase();
    let at = words
        .iter()
        .filter_map(|w| lower.find(w.as_str()))
        .min()
        .unwrap_or(0);
    let starts: Vec<usize> = flat
        .char_indices()
        .map(|(i, _)| i)
        .take_while(|&i| i <= at)
        .collect();
    let from = starts
        .get(starts.len().saturating_sub(60))
        .copied()
        .unwrap_or(0);
    let piece = clip_text(&flat[from..], 220);
    if from > 0 {
        format!("…{piece}")
    } else {
        piece
    }
}

fn like_pattern(word: &str) -> String {
    let escaped = word
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_");
    format!("%{escaped}%")
}

pub fn search_events(
    store: &Store,
    session_id: &str,
    query: &str,
    limit: usize,
) -> Result<Vec<EventHit>, StoreError> {
    let words: Vec<String> = query
        .split_whitespace()
        .map(str::to_lowercase)
        .filter(|w| !w.is_empty())
        .collect();
    if words.is_empty() {
        return Ok(Vec::new());
    }
    let kinds = SEARCHABLE_KINDS
        .iter()
        .map(|k| format!("'{k}'"))
        .collect::<Vec<_>>()
        .join(",");
    let mut sql = format!(
        "SELECT ordinal, COALESCE(json_extract(payload_json, '$.kind'), ''), created_at, payload_json
         FROM session_events
         WHERE session_id = ?1 AND json_extract(payload_json, '$.kind') IN ({kinds})"
    );
    for i in 0..words.len() {
        sql.push_str(&format!(
            " AND lower(payload_json) LIKE ?{} ESCAPE '\\'",
            i + 2
        ));
    }
    sql.push_str(
        " ORDER BY json_extract(payload_json, '$.kind') NOT IN ('user_input', 'assistant_text'), ordinal DESC LIMIT 500",
    );
    let mut binds: Vec<String> = vec![session_id.to_string()];
    binds.extend(words.iter().map(|w| like_pattern(w)));
    let rows: Vec<(i64, String, String, String)> = store.with_connection(|conn| {
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(binds.iter()), |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })?;
        rows.collect()
    })?;
    let mut hits = Vec::new();
    for (ordinal, kind, created_at, raw) in rows {
        let payload: Value = serde_json::from_str(&raw).unwrap_or(Value::Null);
        let text = event_text(&kind, &payload);
        let lower = text.to_lowercase();
        if !words.iter().all(|w| lower.contains(w.as_str())) {
            continue;
        }
        hits.push(EventHit {
            ordinal,
            kind,
            created_at,
            text: hit_snippet(&text, &words),
        });
        if hits.len() >= limit {
            break;
        }
    }
    Ok(hits)
}

pub fn recall_events(
    store: &Store,
    session_id: &str,
    from: i64,
    to: i64,
    limit: usize,
) -> Result<Vec<EventHit>, StoreError> {
    let rows: Vec<(i64, String, String, String)> = store.with_connection(|conn| {
        let mut stmt = conn.prepare(
            "SELECT ordinal, COALESCE(json_extract(payload_json, '$.kind'), ''), created_at, payload_json
             FROM session_events
             WHERE session_id = ?1 AND ordinal >= ?2 AND ordinal <= ?3
             ORDER BY ordinal",
        )?;
        let rows = stmt.query_map(params![session_id, from, to], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })?;
        rows.collect()
    })?;
    Ok(rows
        .into_iter()
        .filter(|(_, kind, _, _)| SEARCHABLE_KINDS.contains(&kind.as_str()))
        .take(limit)
        .map(|(ordinal, kind, created_at, raw)| {
            let payload: Value = serde_json::from_str(&raw).unwrap_or(Value::Null);
            let max = if kind == "tool_result" { 1_500 } else { 8_000 };
            EventHit {
                ordinal,
                created_at,
                text: clip_text(event_text(&kind, &payload).trim(), max),
                kind,
            }
        })
        .collect())
}

pub fn render_event(hit: &EventHit) -> String {
    let when = hit
        .created_at
        .get(..16)
        .unwrap_or(&hit.created_at)
        .replace('T', " ");
    format!(
        "e{}  {}  {when}\n{}\n",
        hit.ordinal,
        hit.kind,
        hit.text.trim_end()
    )
}

pub const HISTORY_NOTE: &str = "`snippet history search <words>` searches this session's full log, messages first and newest first (`--session <id>` for another session); `snippet history show <id>...` or `--from <id> --to <id>` prints messages in full (bash).";

/// Format the ultra-dense IBM-style micro-pointer manifest.
/// Produces ~12-15 tokens per turn instead of thousands of tokens of lossy text.
pub fn render_micro_pointers(goal: &str, turns: &[ArchivedTurnSummary]) -> String {
    let goal = goal
        .trim()
        .lines()
        .next()
        .unwrap_or("")
        .chars()
        .take(120)
        .collect::<String>();
    let mut rows = String::new();
    for turn in turns {
        let tool_or_role = turn.tool_name.as_deref().unwrap_or(&turn.role);
        let safe_sum = turn.summary.replace('|', "/").replace('\n', " ");
        let safe_paths = turn.affected_paths.replace('|', "/");
        rows.push_str(&format!(
            "#{id}|{tool}|{summary}|{paths}|{status}\n",
            id = turn.archive_id,
            tool = tool_or_role,
            summary = safe_sum,
            paths = safe_paths,
            status = turn.status
        ));
    }
    crate::envelope::Envelope::new("archived_history")
        .child("initial_goal", goal)
        .child_with(
            "turns",
            &[("columns", "#id|tool|summary|paths|status")],
            rows,
        )
        .child("note", HISTORY_NOTE)
        .render()
}

fn sanitize_fts5_query(raw: &str) -> String {
    // Keep alphanumeric and common word chars, strip FTS5 operators like *, ^, :, NEAR
    let tokens: Vec<String> = raw
        .split_whitespace()
        .filter_map(|w| {
            let cleaned: String = w
                .chars()
                .filter(|c| c.is_alphanumeric() || *c == '_' || *c == '-')
                .collect();
            if cleaned.is_empty() {
                None
            } else {
                Some(format!("\"{cleaned}\""))
            }
        })
        .collect();
    tokens.join(" ")
}

fn extract_message_metadata(
    msg: &HarnessMessage,
) -> (String, Option<String>, String, String, String, String) {
    match msg {
        HarnessMessage::User { content, .. } => {
            let visible = visible_index_words(content);
            let first_line = visible.lines().next().unwrap_or("").trim();
            let summary = if first_line.chars().count() > 80 {
                first_line.chars().take(80).collect::<String>() + "…"
            } else {
                first_line.to_string()
            };
            (
                "user".to_string(),
                None,
                summary,
                String::new(),
                "ok".to_string(),
                visible,
            )
        }
        HarnessMessage::Assistant {
            content,
            tool_calls,
        } => {
            if tool_calls.is_empty() {
                let visible = visible_index_words(content);
                let first_line = visible.lines().next().unwrap_or("").trim();
                let summary = if first_line.chars().count() > 80 {
                    first_line.chars().take(80).collect::<String>() + "…"
                } else {
                    first_line.to_string()
                };
                (
                    "assistant".to_string(),
                    None,
                    summary,
                    String::new(),
                    "ok".to_string(),
                    visible,
                )
            } else {
                let tool_names = tool_calls
                    .iter()
                    .map(|tc| crate::surface::resolve(&tc.name, &tc.arguments))
                    .collect::<Vec<_>>()
                    .join(",");
                let paths = tool_calls
                    .iter()
                    .flat_map(|tc| {
                        let mut found: Vec<&str> = tc
                            .arguments
                            .get("path")
                            .and_then(Value::as_str)
                            .into_iter()
                            .collect();
                        if let Some(changes) = tc.arguments.get("changes").and_then(Value::as_array)
                        {
                            found.extend(
                                changes
                                    .iter()
                                    .filter_map(|c| c.get("path").and_then(Value::as_str)),
                            );
                        }
                        found
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                let summary = if let Some(first_tc) = tool_calls.first() {
                    if first_tc.name == "bash" {
                        if let Some(lbl) = first_tc
                            .arguments
                            .get("label")
                            .and_then(Value::as_str)
                            .filter(|s| !s.trim().is_empty())
                        {
                            let trimmed = lbl.trim();
                            if trimmed.chars().count() > 80 {
                                trimmed.chars().take(80).collect::<String>() + "…"
                            } else {
                                trimmed.to_string()
                            }
                        } else if let Some(cmd) =
                            first_tc.arguments.get("command").and_then(Value::as_str)
                        {
                            let c = cmd
                                .lines()
                                .next()
                                .unwrap_or("")
                                .chars()
                                .take(50)
                                .collect::<String>();
                            format!("run: {c}")
                        } else {
                            "run bash".to_string()
                        }
                    } else if let Some(cmd) =
                        first_tc.arguments.get("command").and_then(Value::as_str)
                    {
                        let c = cmd
                            .lines()
                            .next()
                            .unwrap_or("")
                            .chars()
                            .take(60)
                            .collect::<String>();
                        format!("run: {c}")
                    } else if let Some(p) = first_tc.arguments.get("path").and_then(Value::as_str) {
                        format!("{}: {p}", first_tc.name)
                    } else {
                        format!("invoked {}", first_tc.name)
                    }
                } else {
                    "assistant tool calls".to_string()
                };
                let summary = visible_index_words(&summary);
                let mut searchable = content.clone();
                for tc in tool_calls {
                    searchable.push(' ');
                    searchable.push_str(&tc.name);
                    searchable.push(' ');
                    searchable.push_str(&tc.arguments.to_string());
                }
                (
                    "assistant".to_string(),
                    Some(tool_names),
                    summary,
                    paths,
                    "ok".to_string(),
                    visible_index_words(&searchable),
                )
            }
        }
        HarnessMessage::ToolResult {
            tool_name, content, ..
        } => {
            let data = content.get("data").unwrap_or(content);
            let paths = if let Some(p) = data.get("path").and_then(Value::as_str) {
                p.to_string()
            } else if let Some(p) = data.get("saved_output_path").and_then(Value::as_str) {
                p.to_string()
            } else {
                String::new()
            };

            let status = if let Some(exit) = data.get("exit_code").and_then(Value::as_i64) {
                if exit == 0 {
                    "ok".to_string()
                } else {
                    format!("exit {exit}")
                }
            } else if content.get("status").and_then(Value::as_str) == Some("error") {
                "error".to_string()
            } else {
                "ok".to_string()
            };

            let clip = |text: &str, max: usize| {
                let first = text.lines().next().unwrap_or("").trim();
                if first.chars().count() > max || text.trim().lines().count() > 1 {
                    first.chars().take(max).collect::<String>() + "…"
                } else {
                    first.to_string()
                }
            };
            let summary = if status == "error" {
                let message = content
                    .pointer("/error/message")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                format!("{tool_name} failed: {}", clip(message, 70))
            } else {
                match tool_name.as_str() {
                    "bash" => match data
                        .get("label")
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty())
                    {
                        Some(label) => clip(label, 80),
                        None => format!(
                            "bash: {}",
                            clip(
                                data.get("command").and_then(Value::as_str).unwrap_or(""),
                                45
                            )
                        ),
                    },
                    "change_files" => clip(
                        data.get("summary")
                            .and_then(Value::as_str)
                            .unwrap_or("changed files"),
                        80,
                    ),
                    "view_image" => format!("viewed {paths}"),
                    _ => format!("{tool_name} completed"),
                }
            };

            let summary = visible_index_words(&summary);
            let searchable = visible_index_words(&content.to_string());
            (
                "tool".to_string(),
                Some(tool_name.clone()),
                summary,
                paths,
                status,
                searchable,
            )
        }
        HarnessMessage::Summary { kind, content, .. } => (
            "summary".to_string(),
            Some(kind.clone()),
            format!("summary ({kind})"),
            String::new(),
            "ok".to_string(),
            content.clone(),
        ),
        HarnessMessage::System { content } => (
            "system".to_string(),
            None,
            "system prompt".to_string(),
            String::new(),
            "ok".to_string(),
            content.clone(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn compress_and_decompress_roundtrip() {
        let original =
            b"Lorem ipsum dolor sit amet, consectetur adipiscing elit. Exact error code E0308!";
        let compressed = compress_payload(original).expect("compress");
        assert!(compressed.len() > 0);
        let decompressed = decompress_payload(&compressed).expect("decompress");
        assert_eq!(decompressed, original);
    }

    #[test]
    fn archive_recall_and_fts_search() {
        let store = Store::open_in_memory().expect("open store");
        let messages = vec![
            HarnessMessage::user("Please fix compiler error E0308 in auth.rs".to_string()),
            HarnessMessage::ToolResult {
                tool_call_id: "call_1".to_string(),
                tool_name: "bash".to_string(),
                content: json!({
                    "command": "cargo check",
                    "exit_code": 1,
                    "stderr": "error[E0308]: mismatched types in src/auth.rs:42"
                }),
            },
            HarnessMessage::ToolResult {
                tool_call_id: "call_2".to_string(),
                tool_name: "change_files".to_string(),
                content: json!({
                    "status": "success",
                    "data": {"summary": "edited src/auth.rs (+1 -1)"}
                }),
            },
            HarnessMessage::ToolResult {
                tool_call_id: "call_3".to_string(),
                tool_name: "bash".to_string(),
                content: json!({
                    "command": "cargo test --test auth_tests",
                    "label": "Run auth unit tests",
                    "exit_code": 0,
                    "stdout": "test result: ok."
                }),
            },
        ];

        let summaries = archive_messages(&store, "session-1", &messages, "2026-09-25T16:00:00Z")
            .expect("archive messages");
        assert_eq!(summaries.len(), 4);

        // Verify micro-pointer output: old unlabeled bash falls back to command, labeled bash uses label
        let manifest = render_micro_pointers("Fix error E0308", &summaries);
        assert!(crate::envelope::is(&manifest, "archived_history"));
        assert!(manifest.contains("#1|user|Please fix compiler error E0308 in auth.rs||ok"));
        assert!(manifest.contains("#2|bash|bash: cargo check||exit 1"));
        assert!(manifest.contains("#3|change_files|edited src/auth.rs (+1 -1)||ok"));
        assert!(manifest.contains("#4|bash|Run auth unit tests||ok"));

        // Recall turn 2
        let turn2 = recall_turn(&store, "session-1", summaries[1].archive_id)
            .expect("recall")
            .expect("found turn 2");
        assert_eq!(turn2.tool_name.as_deref(), Some("bash"));
        assert_eq!(turn2.payload["content"]["command"], "cargo check");
        assert_eq!(turn2.status, "exit 1");

        // FTS search for exact error code E0308
        let results = search_history(&store, "session-1", "E0308", 5).expect("search");
        assert!(!results.is_empty());
        assert!(
            results
                .iter()
                .any(|r| r.archive_id == summaries[0].archive_id)
        );
        assert!(
            results
                .iter()
                .any(|r| r.archive_id == summaries[1].archive_id)
        );

        // Batch recall
        let batch = recall_turns(
            &store,
            "session-1",
            &[summaries[0].archive_id, summaries[2].archive_id],
        )
        .expect("batch recall");
        assert_eq!(batch.len(), 2);
        assert_eq!(batch[0].archive_id, summaries[0].archive_id);
        assert_eq!(batch[1].archive_id, summaries[2].archive_id);

        // Range recall
        let range = recall_turn_range(
            &store,
            "session-1",
            summaries[0].archive_id,
            summaries[2].archive_id,
            10,
        )
        .expect("range recall");
        assert_eq!(range.len(), 3);
        assert_eq!(range[0].archive_id, summaries[0].archive_id);
        assert_eq!(range[1].archive_id, summaries[1].archive_id);
        assert_eq!(range[2].archive_id, summaries[2].archive_id);
    }

    #[test]
    fn history_fts_indexes_visible_words_without_item_metadata() {
        let store = Store::open_in_memory().expect("open store");
        let incoming = crate::envelope::Envelope::new("direct_message")
            .child(
                "items",
                "read.item event_id=e1 id=<id>\nrows \"Rows\" file 10B hiddenitem",
            )
            .child("body", "See [the rows](meta:rows) before merging.")
            .render();
        let messages = vec![HarnessMessage::user(incoming.clone())];
        let summaries =
            archive_messages(&store, "session-items", &messages, "2026-01-01T00:00:00Z")
                .expect("archive messages");

        assert!(
            search_history(&store, "session-items", "hiddenitem", 5)
                .expect("search hidden")
                .is_empty()
        );
        assert!(
            search_history(&store, "session-items", "meta:rows", 5)
                .expect("search meta ref")
                .is_empty()
        );
        let hits =
            search_history(&store, "session-items", "rows merging", 5).expect("search visible");
        assert_eq!(hits.len(), 1);
        assert!(
            !hits[0].snippet.contains("meta:rows"),
            "{}",
            hits[0].snippet
        );
        assert!(
            !hits[0].snippet.contains("hiddenitem"),
            "{}",
            hits[0].snippet
        );

        let recalled = recall_turn(&store, "session-items", summaries[0].archive_id)
            .expect("recall")
            .expect("archived turn");
        let stored = recalled.payload["content"].as_str().unwrap();
        assert!(stored.contains("meta:rows"), "{stored}");
        assert!(stored.contains("<items>"), "{stored}");
    }

    #[test]
    fn event_search_matches_visible_words_without_item_metadata() {
        let store = Store::open_in_memory().expect("open store");
        let session = "session-event-items";
        store
            .import_session(
                session,
                "wk",
                &crate::harness::HarnessState::blank("/tmp", None),
                &crate::conversations::SessionExtras::default(),
            )
            .expect("import session");
        let incoming = crate::envelope::Envelope::new("direct_message")
            .child(
                "items",
                "read.item event_id=e1 id=<id>\nrows \"Rows\" file 10B hiddenitem",
            )
            .child("body", "See [the rows](meta:rows) before merging.")
            .render();
        store
            .with_connection(|conn| {
                conn.execute(
                    "INSERT INTO session_events(session_id,ordinal,payload_json,created_at) VALUES(?1,1,?2,?3)",
                    rusqlite::params![
                        session,
                        json!({"kind":"user_input","text":incoming}).to_string(),
                        "2026-01-01T00:00:00Z"
                    ],
                )?;
                conn.execute(
                    "INSERT INTO session_events(session_id,ordinal,payload_json,created_at) VALUES(?1,2,?2,?3)",
                    rusqlite::params![
                        session,
                        json!({"kind":"assistant_text","text":"Done. See [the rows](meta:rows)."}).to_string(),
                        "2026-01-01T00:01:00Z"
                    ],
                )?;
                Ok(())
            })
            .expect("insert events");

        assert!(
            search_events(&store, session, "hiddenitem", 5)
                .expect("search hidden")
                .is_empty()
        );
        assert!(
            search_events(&store, session, "meta:rows", 5)
                .expect("search meta ref")
                .is_empty()
        );
        let hits = search_events(&store, session, "rows", 5).expect("search visible");
        assert!(!hits.is_empty());
        assert!(
            hits.iter()
                .all(|hit| !hit.text.contains("meta:rows") && !hit.text.contains("hiddenitem")),
            "{hits:?}"
        );
    }

    #[test]
    fn only_a_complete_items_block_is_left_out_of_the_index() {
        let id = "sm-0d45cc01-3d5b-40e7-b980-f2d2b4ca611c";
        let listed = "read.item event_id=e1 id=<id> opens one.\nrows \"a > b\" file 10B linked";
        let session = crate::envelope::Envelope::new("items")
            .attr("message", id)
            .text(listed)
            .render();
        let child = crate::envelope::Envelope::new("direct_message")
            .child("items", listed)
            .child("body", "after")
            .render();
        assert_eq!(
            visible_index_words(&format!("before\n\n{session}\nafter")),
            "before\n\nafter"
        );
        assert_eq!(
            visible_index_words(&child),
            "<direct_message>\n<body>after</body>\n</direct_message>"
        );
        let in_tool = json!({"text": format!("before\n\n{session} after")}).to_string();
        assert_eq!(
            visible_index_words(&in_tool),
            json!({"text": "before\n\n after"}).to_string()
        );

        for kept in [
            "before <items",
            "before <items message=\"after",
            "before <items> after",
            "before <items/> after",
            "before <items kind='x'>mine</items> after",
            "before <items message=\"sm-1\">read.item event_id=e1</items> after",
            "before <items>read.item event_id=e1 after",
            "before <items>read.item event_id=e1 <b>after</b></items>",
            "before </items> after",
        ] {
            assert_eq!(visible_index_words(kept), kept);
            assert_eq!(
                visible_index_words(&format!("{kept}\n\n{session}")),
                format!("{kept}\n\n")
            );
        }
    }

    #[test]
    fn text_around_a_broken_items_block_stays_searchable() {
        let store = Store::open_in_memory().expect("open store");
        let broken = "alpha <items message=\"sm-1\">\nread.item event_id=e1 omega";
        let messages = vec![
            HarnessMessage::user(broken.to_string()),
            HarnessMessage::ToolResult {
                tool_call_id: "c1".into(),
                tool_name: "bash".into(),
                content: json!({"data": {"stdout": broken, "tail": "zulu"}}),
            },
        ];
        let turns = archive_messages(&store, "broken", &messages, "2026-01-01T00:00:00Z")
            .expect("archive messages");
        for (query, found) in [("alpha", 2), ("omega", 2), ("zulu", 1)] {
            let hits = search_history(&store, "broken", query, 5).expect("search");
            assert_eq!(hits.len(), found, "{query}");
        }
        let stored = recall_turn(&store, "broken", turns[0].archive_id)
            .expect("recall")
            .expect("archived turn");
        assert_eq!(stored.payload["content"], broken);
    }
}
