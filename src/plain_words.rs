//! A check on what an agent is about to say to the user. Codes belong in a note, so a
//! message showing one goes back to its writer once. The next one in that chat always goes
//! out: the user must never miss a message over its wording.

use std::sync::LazyLock;

use regex::Regex;
use rusqlite::{OptionalExtension, params};

use crate::store::Store;

/// A writer that comes back after this is writing something new.
const REWRITE_SECS: i64 = 30 * 60;

fn regex(pattern: &str) -> Regex {
    Regex::new(pattern).expect("valid regex")
}

static FENCE: LazyLock<Regex> =
    LazyLock::new(|| regex(r"(?ms)^[ \t]*```.*?^[ \t]*```[ \t]*$|^[ \t]*~~~.*?^[ \t]*~~~[ \t]*$"));
static QUOTE: LazyLock<Regex> = LazyLock::new(|| regex(r"(?m)^[ \t]*>.*$"));
static LINK: LazyLock<Regex> = LazyLock::new(|| regex(r"\[([^\]\n]*)\]\([^)\n]*\)"));
static URL: LazyLock<Regex> = LazyLock::new(|| regex(r"\b[a-z][a-z0-9+.-]*://\S+"));
static ASKED: LazyLock<Regex> = LazyLock::new(|| {
    regex(
        r"(?i)\b(?:hash(?:es)?|sha|commits?|branch(?:es)?|paths?|(?:which|what) files?|where(?:'s| is| are) (?:the|that|it)|ids?|uuid|test (?:counts?|results?)|how many|logs?)\b",
    )
});
static KINDS: LazyLock<Vec<(&str, Regex)>> = LazyLock::new(|| {
    [
        (
            "id",
            r"\b(?:[a-z]{2,4}-)?[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\b|\bev-[0-9a-f]{6,}\b",
        ),
        (
            "branch",
            r"\borigin/[\w.-]*\w|\b(?:snippet|feat|fix|perf|agent)/[A-Za-z][\w.]*(?:-[\w.-]*\w)\b|\b(?:snippet|agent)/[0-9a-f]{8}\b",
        ),
        ("hash", r"\b[0-9a-f]{7,64}\b"),
        (
            "test count",
            r"(?i)\b\d+/\d+ (?:[\w-]+ ){0,2}(?:tests?|checks)\b|\b\d[\d,]* (?:tests? )?(?:passed|ignored)\b|\b\d[\d,]+ (?:[\w-]+ )?tests\b",
        ),
        (
            "file path",
            r"(?:~|\.{1,2})?/?(?:[\w.-]+/)+[\w-][\w.-]*\.(?:rs|dart|py|js|mjs|ts|tsx|jsx|md|json|toml|ya?ml|sh|sql|html|css|kt|swift|go|java|c|cc|cpp|h|lock|log|txt|csv|png|jpe?g|svg|pdf|apk|zip)\b(?::\d+(?:-\d+)?)?|/(?:tmp|home|Users|var|private)/[\w./-]+",
        ),
    ]
    .into_iter()
    .map(|(kind, pattern)| (kind, regex(pattern)))
    .collect()
});

/// What the user reads without opening or copying anything.
fn visible(body: &str) -> String {
    let text = FENCE.replace_all(body, "\n");
    let text = QUOTE.replace_all(&text, "");
    let text = LINK.replace_all(&text, "$1");
    URL.replace_all(&text, " ").into_owned()
}

/// A word-like run of hex is a hash only with both letters and digits, standing alone.
fn is_hash(text: &str, start: usize, end: usize) -> bool {
    let found = &text[start..end];
    let joins = |c: char| c.is_alphanumeric() || matches!(c, '-' | '_' | '/' | '@' | '.');
    found.bytes().any(|b| b.is_ascii_digit())
        && found.bytes().any(|b| b.is_ascii_lowercase())
        && !text[..start].chars().next_back().is_some_and(joins)
        && !text[end..]
            .chars()
            .next()
            .is_some_and(|c| c.is_alphanumeric() || matches!(c, '-' | '_'))
}

fn is_path(text: &str, start: usize, found: &str) -> bool {
    // `example.com/page.html` is an address and `Node.js/Next.js` is prose.
    let first = found.split('/').next().unwrap_or_default();
    let address = first.trim_start_matches('.').contains('.');
    !address
        && !text[..start]
            .chars()
            .next_back()
            .is_some_and(|c| c.is_alphanumeric() || matches!(c, '/' | ':' | '_' | '.' | '-'))
}

/// Codes showing in the words, as `(kind, text)`.
pub fn codes(body: &str) -> Vec<(&'static str, String)> {
    let mut text = visible(body);
    let mut out = Vec::new();
    for (kind, pattern) in KINDS.iter() {
        let found: Vec<std::ops::Range<usize>> = pattern
            .find_iter(&text)
            .filter(|m| match *kind {
                "hash" => is_hash(&text, m.start(), m.end()),
                "file path" => is_path(&text, m.start(), m.as_str()),
                _ => !text[..m.start()].ends_with('/'),
            })
            .map(|m| m.range())
            .collect();
        out.extend(found.iter().map(|at| (*kind, text[at.clone()].to_string())));
        for at in found.into_iter().rev() {
            text.replace_range(at, " ");
        }
    }
    out
}

/// Whether the user's own message wants the codes, or gave them first.
fn wanted(asked: &str, code: &str) -> bool {
    ASKED.is_match(asked) || asked.to_lowercase().contains(&code.to_lowercase())
}

pub fn ensure(connection: &rusqlite::Connection) -> rusqlite::Result<()> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS message_checks (
             writer TEXT NOT NULL, chat TEXT NOT NULL, handed_back_at INTEGER,
             handed_back INTEGER NOT NULL DEFAULT 0, sent_anyway INTEGER NOT NULL DEFAULT 0,
             PRIMARY KEY(writer, chat)
         );",
    )
}

/// Hand a message that shows codes back to its writer, once per chat. `asked` is what the
/// user last said there. Any failure lets the message go.
pub fn check(
    store: &Store,
    writer: &str,
    chat: &str,
    body: &str,
    asked: &str,
) -> Result<(), String> {
    let found: Vec<_> = codes(body)
        .into_iter()
        .filter(|(_, code)| !wanted(asked, code))
        .collect();
    let now = chrono::Utc::now().timestamp();
    let hand_back = store
        .with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let waiting: Option<i64> = tx
                .query_row(
                    "SELECT handed_back_at FROM message_checks WHERE writer = ?1 AND chat = ?2",
                    [writer, chat],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            let rewritten = waiting.is_some_and(|at| (0..REWRITE_SECS).contains(&(now - at)));
            let hand_back = !found.is_empty() && !rewritten;
            if !found.is_empty() {
                tx.execute(
                    "INSERT INTO message_checks(writer, chat, handed_back_at, handed_back, sent_anyway)
                     VALUES(?1, ?2, ?3, ?4, 1 - ?4)
                     ON CONFLICT(writer, chat) DO UPDATE SET handed_back_at = ?3,
                         handed_back = handed_back + ?4, sent_anyway = sent_anyway + 1 - ?4",
                    params![writer, chat, hand_back.then_some(now), hand_back],
                )?;
            } else if waiting.is_some() {
                tx.execute(
                    "UPDATE message_checks SET handed_back_at = NULL WHERE writer = ?1 AND chat = ?2",
                    [writer, chat],
                )?;
            }
            tx.commit()?;
            Ok(hand_back)
        })
        .unwrap_or_else(|error| {
            eprintln!("[plain-words] check skipped: {error}");
            false
        });
    if !hand_back {
        return Ok(());
    }
    let mut shown: Vec<String> = Vec::new();
    for (kind, code) in &found {
        let code: String = code.chars().take(40).collect();
        let line = format!("{kind} `{code}`");
        if !shown.contains(&line) && shown.len() < 4 {
            shown.push(line);
        }
    }
    Err(format!(
        "Not sent yet: the words show {}. Read it once as someone who wasn't there for the work, say what it means for them, and put the exact text in a note on its own line: <meta id=details title=\"Details\" attach>Markdown</meta>. If they asked for it or have to type it, send it again as it is; your next message here goes out either way.",
        shown.join(", ")
    ))
}

/// Whether the writer's last message here was handed back, so the next one must go out.
pub fn handed_back(store: &Store, writer: &str, chat: &str) -> bool {
    let since = chrono::Utc::now().timestamp() - REWRITE_SECS;
    store
        .with_connection(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM message_checks
                 WHERE writer = ?1 AND chat = ?2 AND handed_back_at > ?3)",
                params![writer, chat, since],
                |row| row.get(0),
            )
        })
        .unwrap_or(false)
}

/// How often messages came back, and how often codes still went out.
pub fn totals(store: &Store) -> Vec<(String, u64, u64)> {
    store
        .with_connection(|conn| {
            conn.prepare(
                "SELECT writer, SUM(handed_back), SUM(sent_anyway) FROM message_checks
                 GROUP BY writer ORDER BY 2 DESC, 1",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect()
        })
        .unwrap_or_default()
}
