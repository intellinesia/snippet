//! Items sent into a session. A transcript position can be reused after a rewind,
//! so each message gets its own id, carried in the text as an `<items>` block.

use std::sync::LazyLock;

use regex::Regex;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use super::{Input, Refusal, list, sources, stored_files, stored_path, visible_words};
use crate::coordination::Store;

/// Canvases share the place column with sessions, whose ids never hold a colon.
pub(crate) const CANVAS_PLACE: &str = "canvas:";

static BLOCK: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"\s*<items message="(sm-[0-9a-f-]{36})">[^<]*</items>"#).expect("valid regex")
});

fn unsaved(error: impl std::fmt::Display) -> Refusal {
    Refusal::new(
        "item_not_saved",
        format!("items could not be saved: {error}"),
    )
}

pub(crate) fn record_message(
    conn: &Connection,
    id: &str,
    session: &str,
    meta: &Value,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO item_messages(id, meta, created_at) VALUES(?1, ?2, ?3)",
        params![id, meta.to_string(), chrono::Utc::now().to_rfc3339()],
    )?;
    conn.execute(
        "INSERT INTO item_message_places(message_id, session_id) VALUES(?1, ?2)",
        params![id, crate::conversations::canonical_session_id(session)],
    )?;
    for (item, name) in stored_files(meta) {
        if !stored_path(name).is_some_and(|path| path.is_file()) {
            return Err(rusqlite::Error::InvalidParameterName(format!(
                "item `{item}` file is unavailable"
            )));
        }
        conn.execute(
            "INSERT INTO item_message_files(message_id, item_id, filename) VALUES(?1, ?2, ?3)",
            params![id, item, name],
        )?;
    }
    Ok(())
}

// Quote the reserved opening on ingress, including literal copies of the escape itself.
pub(crate) fn quote_item_blocks(text: &str) -> String {
    text.replace("<items literal=", "<items literal=literal=")
        .replace("<items message=", "<items literal=message=")
}

fn typed_words(text: &str) -> String {
    text.replace("<items literal=", "<items ")
}

/// An id for one session message and the text to deliver, which carries it.
pub(crate) fn address_message(body: &str, meta: &Value) -> (String, String) {
    let id = format!("sm-{}", uuid::Uuid::new_v4());
    let summary = list(&id, true, body, meta).unwrap_or_default();
    let block = crate::envelope::Envelope::new("items")
        .attr("message", &id)
        .text(summary)
        .render();
    let text = if body.is_empty() {
        block
    } else {
        format!("{}\n\n{block}", quote_item_blocks(body))
    };
    (id, text)
}

/// Let go of the items of queued texts that were taken away before they were sent.
/// A text can hold a pasted copy of a live message's block, so what the session still
/// shows is kept.
pub(crate) fn release_unsent(store: &Store, session: &str, texts: &[String]) {
    let session = crate::conversations::canonical_session_id(session);
    for text in texts {
        let Some(id) = BLOCK
            .captures_iter(text)
            .last()
            .map(|block| block[1].to_string())
        else {
            continue;
        };
        let released = store.with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            if !crate::admission::holds_message(&tx, &session, &id)? {
                tx.execute(
                    "DELETE FROM item_message_places WHERE message_id = ?1 AND session_id = ?2",
                    [&id, &session],
                )?;
                tx.execute(
                    "DELETE FROM item_messages WHERE id = ?1
                     AND NOT EXISTS (SELECT 1 FROM item_message_places WHERE message_id = ?1)",
                    [&id],
                )?;
            }
            tx.commit()
        });
        if let Err(error) = released {
            eprintln!("[items] `{id}` was not released: {error}");
        }
    }
}

/// Keep the items of a canvas comment, replacing what an interrupted send with this id left.
pub(crate) fn replace_message(
    store: &Store,
    id: &str,
    place: &str,
    meta: &Value,
) -> Result<(), Refusal> {
    store
        .with_connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute("DELETE FROM item_messages WHERE id = ?1", [id])?;
            record_message(&tx, id, place, meta)?;
            tx.commit()
        })
        .map_err(unsaved)
}

/// Edited words may only link to items the message already has.
pub(crate) fn check_links(words: &str, meta: &Value) -> Result<(), Refusal> {
    let known = |id: &str| {
        meta.as_array()
            .into_iter()
            .flatten()
            .filter_map(|item| item["id"].as_str())
            .any(|item| item.eq_ignore_ascii_case(id))
    };
    match super::input::links(words).into_iter().find(|id| !known(id)) {
        Some(id) => Err(Refusal::new(
            "missing_item",
            "the words link to an item this comment does not have",
        )
        .item(&id)),
        None => Ok(()),
    }
}

/// Take back a message that was never delivered.
pub(crate) fn forget_message(store: &Store, id: &str) {
    let gone =
        store.with_connection(|conn| conn.execute("DELETE FROM item_messages WHERE id = ?1", [id]));
    if let Err(error) = gone {
        eprintln!("[items] `{id}` was not removed: {error}");
    }
}

/// A session text as people read it, without the block or item links.
pub(crate) fn session_words(text: &str) -> String {
    visible_words(&typed_words(&BLOCK.replace_all(text, "")))
}

/// The items kept for `id` in `session`.
pub(crate) fn meta_in(store: &Store, session: &str, id: &str) -> Option<Value> {
    let session = crate::conversations::canonical_session_id(session);
    let meta: String = store
        .with_connection(|conn| {
            conn.query_row(
                "SELECT m.meta FROM item_messages m JOIN item_message_places p ON p.message_id = m.id
                 WHERE m.id = ?1 AND p.session_id = ?2",
                [id, &session],
                |row| row.get(0),
            )
            .optional()
        })
        .ok()??;
    saved_items(&meta)
}

fn saved_items(meta: &str) -> Option<Value> {
    let mut meta = serde_json::from_str(meta).ok()?;
    super::name_files(&mut meta);
    Some(meta)
}

/// A reply typed in a session keeps its tags in the transcript, where its writer reads
/// them back. What it carries is kept under an id made from the reply itself.
fn reply_items(text: &str) -> Option<(String, String, Vec<Input>)> {
    if !text.contains("<meta") {
        return None;
    }
    let (words, items) = super::parse_tags(text).ok()?;
    if items.is_empty() {
        return None;
    }
    use sha2::{Digest, Sha256};
    let hash = Sha256::digest(text.trim().as_bytes());
    let id = uuid::Uuid::from_slice(&hash[..16]).ok()?;
    Some((format!("sm-{id}"), words.trim().to_string(), items))
}

/// Pin the items of a typed reply, once per session.
pub(crate) fn keep_reply(store: &Store, sender: &[(String, String)], session: &str, text: &str) {
    let Some((id, words, items)) = reply_items(text) else {
        return;
    };
    if meta_in(store, session, &id).is_some() {
        return;
    }
    let canonical = crate::conversations::canonical_session_id(session);
    let kept = super::prepare(store, sender, &words, &items).and_then(|(_, meta)| {
        store
            .with_connection(|conn| {
                let tx = conn.unchecked_transaction()?;
                // Another session, such as the one this was forked from, can hold the same reply.
                let known = tx.execute(
                    "INSERT OR IGNORE INTO item_message_places(message_id, session_id)
                     SELECT id, ?2 FROM item_messages WHERE id = ?1",
                    [&id, &canonical],
                )?;
                if known == 0 {
                    record_message(&tx, &id, &canonical, &meta)?;
                }
                tx.commit()
            })
            .map_err(unsaved)
    });
    if let Err(error) = kept {
        eprintln!("[items] a typed reply's items were not kept: {error}");
    }
}

/// A typed reply without its tags, for a preview or a notification.
pub(crate) fn reply_words(text: &str) -> String {
    reply_items(text).map_or_else(|| text.to_string(), |(_, words, _)| visible_words(&words))
}

/// A typed reply for a reader that can't open items: each note stands under the words.
pub(crate) fn reply_text(text: &str, meta: Option<&Value>) -> String {
    match reply_items(text) {
        Some((_, words, items)) => full_text(&words, &items, meta),
        None => text.to_string(),
    }
}

/// Words with each of their items written out under them.
pub(super) fn full_text(words: &str, items: &[Input], meta: Option<&Value>) -> String {
    let linked = super::input::links(words);
    let mut out = visible_words(words);
    for item in items {
        if !item.attach && !linked.iter().any(|id| id.eq_ignore_ascii_case(&item.id)) {
            continue;
        }
        let kept = meta
            .and_then(Value::as_array)
            .and_then(|kept| kept.iter().find(|k| k["id"] == item.id));
        let title = kept
            .and_then(|k| k["title"].as_str())
            .or(item.title.as_deref())
            .unwrap_or(&item.id)
            .replace(['[', ']', '\n'], " ");
        let shown = match (&item.md, kept.and_then(|k| k["ref"].as_str())) {
            (Some(note), _) => format!("**{title}**\n\n{}", visible_words(note.trim())),
            (None, Some(reference)) => match reference.strip_prefix("sha256:") {
                Some(name) => stored_path(name)
                    .map(|path| {
                        format!(
                            "[{title}]({})",
                            path.display().to_string().replace(' ', "%20")
                        )
                    })
                    .unwrap_or_else(|| format!("{title} (no longer available)")),
                None => format!("[{title}]({reference})"),
            },
            (None, None) => format!("{title} (no longer available)"),
        };
        if !out.is_empty() {
            out.push_str("\n\n");
        }
        out.push_str(&shown);
    }
    out
}

/// Show each entry's items as `message_id` and `meta` instead of the agent's block.
pub(crate) fn show_items<'a>(
    store: &Store,
    session: &str,
    entries: impl IntoIterator<Item = &'a mut Value>,
) {
    for entry in entries {
        if entry["kind"] == "assistant_text" {
            let reply = entry["text"]
                .as_str()
                .and_then(|text| Some((text.to_string(), reply_items(text)?)));
            if let Some((text, (id, words, _))) = reply {
                // A fork shows a reply it never wrote, so it keeps its own hold on the notes.
                let sender = [("session".to_string(), session.to_string())];
                keep_reply(store, &sender, session, &text);
                let meta = meta_in(store, session, &id);
                entry["text"] = json!(reply_text(&text, meta.as_ref()));
                if let Some(meta) = meta {
                    // `text` holds everything for an app that can't open items yet.
                    entry["words"] = json!(words);
                    entry["message_id"] = json!(id);
                    entry["meta"] = meta;
                }
            }
            continue;
        }
        let Some(text) = entry["text"]
            .as_str()
            .filter(|_| matches!(entry["kind"].as_str(), None | Some("user_input" | "steer")))
        else {
            if let Some(id) = entry["id"]
                .as_str()
                .filter(|_| entry["kind"] == "session_handoff")
                && let Some(meta) = meta_in(store, session, id)
            {
                entry["message_id"] = json!(id);
                entry["meta"] = meta;
            }
            continue;
        };
        // Never fall back to an earlier quoted id when the current message is unavailable.
        let own = BLOCK.captures_iter(text).last().and_then(|block| {
            let id = block[1].to_string();
            Some((block.get(0)?.range(), meta_in(store, session, &id)?, id))
        });
        if let Some((block, meta, id)) = own {
            let words = [&text[..block.start], &text[block.end..]].concat();
            entry["text"] = json!(typed_words(&words));
            entry["message_id"] = json!(id);
            entry["meta"] = meta;
        } else if text.contains("<items literal=") {
            entry["text"] = json!(typed_words(text));
        }
    }
}

/// A fork holds the same messages, so it keeps their items after the original is deleted.
pub(crate) fn share_with_fork(
    store: &Store,
    from: &str,
    to: &str,
    transcript: &str,
    handoffs: &[String],
) -> Result<(), crate::store::StoreError> {
    static ID: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"<items message=\\*"(sm-[0-9a-f-]{36})"#).expect("valid regex")
    });
    let held = ID
        .captures_iter(transcript)
        .filter_map(|found| found.get(1).map(|id| id.as_str()))
        .chain(handoffs.iter().map(String::as_str));
    store.with_connection(|conn| {
        let tx = conn.unchecked_transaction()?;
        for id in held {
            tx.execute(
                "INSERT OR IGNORE INTO item_message_places(message_id, session_id)
                 SELECT message_id, ?1 FROM item_message_places WHERE message_id = ?2 AND session_id = ?3",
                params![to, id, from],
            )?;
        }
        tx.commit()
    })
}

/// Items kept for canvas comments since before a time, as `(message, canvas)`.
pub(crate) fn canvas_messages(store: &Store, saved_before: &str) -> Vec<(String, String)> {
    let found = store.with_connection(|conn| {
        conn.prepare(
            "SELECT m.id, substr(p.session_id, ?2) FROM item_messages m
             JOIN item_message_places p ON p.message_id = m.id
             WHERE substr(p.session_id, 1, ?2 - 1) = ?1 AND m.created_at < ?3",
        )?
        .query_map(
            params![CANVAS_PLACE, CANVAS_PLACE.len() + 1, saved_before],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?
        .collect()
    });
    found.unwrap_or_default()
}

/// Called with the session row, so a deleted session leaves no claimed files.
pub(crate) fn drop_session(conn: &Connection, session: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM item_message_places WHERE session_id = ?1",
        [session],
    )?;
    conn.execute(
        "DELETE FROM item_messages
         WHERE NOT EXISTS (SELECT 1 FROM item_message_places WHERE message_id = id)",
        [],
    )?;
    Ok(())
}

/// The items of a session message, for a reader who can open that session.
pub(super) fn readable(store: &Store, reader: (&str, &str), id: &str) -> Option<Value> {
    let (meta, places): (String, Vec<String>) = store
        .with_connection(|conn| {
            let Some(meta) = conn
                .query_row(
                    "SELECT meta FROM item_messages WHERE id = ?1",
                    [id],
                    |row| row.get(0),
                )
                .optional()?
            else {
                return Ok(None);
            };
            let places = conn
                .prepare("SELECT session_id FROM item_message_places WHERE message_id = ?1")?
                .query_map([id], |row| row.get(0))?
                .collect::<Result<_, _>>()?;
            Ok(Some((meta, places)))
        })
        .ok()??;
    places
        .iter()
        .any(|place| {
            if place.starts_with(CANVAS_PLACE) {
                sources::can_read_canvas(reader)
            } else if let Some(task) = place.strip_prefix(super::brief::TASK_PLACE) {
                super::brief::can_read(store, reader, task)
            } else {
                sources::can_read_session(store, reader, place)
            }
        })
        .then(|| saved_items(&meta))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::harness::{HarnessEvent, HarnessState};
    use crate::llm::HarnessMessage;

    fn save_message(
        store: &Store,
        session: &str,
        body: &str,
        meta: &Value,
    ) -> Result<(String, String), Refusal> {
        let (id, text) = address_message(body, meta);
        replace_message(store, &id, session, meta)?;
        Ok((id, text))
    }

    fn note(store: &Store, session: &str, words: &str) -> (String, String) {
        let mut items = vec![serde_json::from_value(json!({"id": "n", "md": words})).unwrap()];
        crate::items::normalize("see", &mut items).unwrap();
        let sender = [("session".to_string(), session.to_string())];
        let (body, meta) = crate::items::prepare(store, &sender, "see", &items).unwrap();
        save_message(store, session, &body, &meta).unwrap()
    }

    fn files(store: &Store) -> i64 {
        store
            .with_connection(|conn| {
                conn.query_row("SELECT COUNT(*) FROM item_message_files", [], |row| {
                    row.get(0)
                })
            })
            .unwrap()
    }

    #[test]
    fn only_readers_of_the_session_open_its_items() {
        let store = Store::open_in_memory().unwrap();
        crate::items::bind_session(&store, "s1", "maker");
        crate::items::bind_session(&store, "s2", "other");
        let (id, text) = note(&store, "s1", "words");
        let read = |reader| crate::items::read(&store, reader, &id, "n").is_some();
        assert!(read(("human", crate::coordination::LOCAL_HUMAN_ID)));
        assert!(read(("session", "s1")));
        assert!(read(("agent", "maker")));
        assert!(!read(("agent", "other")));
        assert!(!read(("session", "s2")));

        // The session was sent an artifact of another one, so its readers open that version only.
        let source = format!("s{}", uuid::Uuid::new_v4().simple());
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("report.txt");
        std::fs::write(&file, "first").unwrap();
        crate::artifacts::present(&source, &file, None, None, None).unwrap();
        let item = json!({"id": "r", "ref": format!("artifact:{source}/report"), "attach": true});
        let items = [serde_json::from_value(item).unwrap()];
        let human = [("human".to_string(), "local".to_string())];
        let (body, meta) = crate::items::prepare(&store, &human, "see", &items).unwrap();
        let (sent, _) = save_message(&store, "s1", &body, &meta).unwrap();
        let opens = |reader| crate::items::read(&store, reader, &sent, "r").is_some();
        assert!(opens(("agent", "maker")) && opens(("session", "s1")));
        assert!(!opens(("agent", "other")) && !opens(("session", "s2")));

        let mut elsewhere = json!([{"kind": "user_input", "text": text}]);
        let before = elsewhere.clone();
        show_items(&store, "s2", elsewhere.as_array_mut().unwrap());
        assert_eq!(elsewhere, before, "a copied block opens nothing elsewhere");
    }

    #[test]
    fn each_queued_message_and_a_pasted_block_keep_their_own_items() {
        let store = Store::open_in_memory().unwrap();
        let (first, one) = note(&store, "s1", "one");
        let (second, two) = note(&store, "s1", "two");
        let mut queued = json!([{"id": "q1", "text": one}, {"id": "q2", "text": two}]);
        show_items(&store, "s1", queued.as_array_mut().unwrap());
        for (entry, id) in [(&queued[0], &first), (&queued[1], &second)] {
            assert_eq!(entry["text"], "see");
            assert_eq!(entry["message_id"], json!(id));
            assert_eq!(entry["meta"], meta_in(&store, "s1", id).unwrap());
        }
        assert_ne!(queued[0]["meta"], queued[1]["meta"]);

        // Words can hold a copied block. The service adds its own last, and only that one is hidden.
        let (_, foreign) = note(&store, "s2", "theirs");
        for pasted in [&foreign, &one, &foreign.replace("</items>", "")] {
            let (own, text) = save_message(&store, "s1", pasted, &queued[0]["meta"]).unwrap();
            let mut entry = json!([{"kind": "user_input", "text": text}]);
            show_items(&store, "s1", entry.as_array_mut().unwrap());
            assert_eq!(entry[0]["message_id"], json!(own));
            assert_eq!(entry[0]["text"], json!(pasted.trim_end()));
        }
    }

    #[test]
    fn a_queued_text_taken_away_lets_go_of_its_own_items_only() {
        let store = Store::open_in_memory().unwrap();
        let (live, shown) = note(&store, "s1", "live");
        let (gone, dropped) = note(&store, "s1", "gone");
        let (held, queued) = note(&store, "s1", "held");
        let mut state = HarnessState::blank("/tmp", None);
        state.events = vec![HarnessEvent::UserInput {
            text: shown.clone(),
        }];
        state.queued_inputs = vec![crate::harness::QueuedInput {
            id: "q".into(),
            text: queued.clone(),
            source: None,
        }];
        let extras = crate::conversations::SessionExtras::default();
        store.import_session("s1", "wk", &state, &extras).unwrap();
        // The first text only quotes a live message, and the last is still queued.
        release_unsent(&store, "s1", &[shown, dropped, queued, "plain".into()]);
        assert!(meta_in(&store, "s1", &live).is_some());
        assert!(meta_in(&store, "s1", &gone).is_none());
        assert!(meta_in(&store, "s1", &held).is_some());
        assert_eq!(files(&store), 2);
    }

    #[test]
    fn a_new_process_frees_the_items_of_a_message_that_was_never_saved() {
        let store = Store::open_in_memory().unwrap();
        let meta = |words: &str| {
            let (id, _) = note(&store, "s1", words);
            let meta = meta_in(&store, "s1", &id).unwrap();
            forget_message(&store, &id);
            meta
        };
        let claim = |nonce: &str, owner: &str| {
            let (id, text) = address_message("see", &meta(nonce));
            let request = crate::admission::Request {
                session: "s1",
                nonce: Some(nonce),
                fingerprint: Some("same"),
                owner,
            };
            let admission = store
                .admit_request(&request, true, Some((&id, &meta(nonce))), 100)
                .unwrap();
            (admission, id, text)
        };
        let (_, lost, _) = claim("lost", "first");
        // This one was saved, and the process stopped before it could say so.
        let (_, saved, text) = claim("saved", "first");
        let mut state = HarnessState::blank("/tmp", None);
        state.events = vec![HarnessEvent::UserInput { text }];
        let (_, partial, text) = claim("partial", "first");
        state.messages.push(HarnessMessage::user(text));
        let extras = crate::conversations::SessionExtras::default();
        store.import_session("s1", "wk", &state, &extras).unwrap();
        assert_eq!(
            claim("partial", "new").0,
            crate::admission::Admission::Replay
        );

        store.release_lost_items("first").unwrap();
        assert!(
            meta_in(&store, "s1", &lost).is_some(),
            "sent by this process"
        );
        store.release_lost_items("new").unwrap();
        assert!(meta_in(&store, "s1", &lost).is_none());
        assert!(meta_in(&store, "s1", &saved).is_some());
        assert!(meta_in(&store, "s1", &partial).is_some());
        assert_eq!(claim("saved", "new").0, crate::admission::Admission::Replay);
        assert_eq!(claim("lost", "new").0, crate::admission::Admission::New);
    }

    #[test]
    fn an_id_outlives_a_rewind_and_a_fork_outlives_the_original() {
        let store = Store::open_in_memory().unwrap();
        crate::items::bind_session(&store, "conversations/one", "maker");
        let (first, kept) = note(&store, "conversations/one", "first");
        let (second, dropped) = note(&store, "conversations/one", "second");
        let state = HarnessState {
            workspace: "/tmp".into(),
            messages: vec![HarnessMessage::user(kept.clone())],
            events: vec![
                HarnessEvent::UserInput { text: kept },
                HarnessEvent::UserInput { text: dropped },
            ],
            ..Default::default()
        };
        let point = crate::session::ForkPoint {
            event_end: 1,
            message_end: 1,
        };
        let source = crate::config::workspaces_root().join("conversations/one");
        let fork =
            crate::session::write_forked_conversation_in(&store, &source, &state, point).unwrap();

        // A message after a rewind takes the old place in the transcript, not the old id.
        let (third, _) = note(&store, "conversations/one", "third");
        assert!(third != second && third != first);
        let human = ("human", crate::coordination::LOCAL_HUMAN_ID);
        let md =
            |id: &str| crate::items::read(&store, human, id, "n").map(|item| item["md"].clone());
        assert_eq!(md(&second), Some(json!("second")));

        assert!(meta_in(&store, &fork.id, &first).is_some());
        assert!(meta_in(&store, &fork.id, &second).is_none());
        store.delete_conversation("conversations/one").unwrap();
        assert_eq!(md(&first), Some(json!("first")));
        assert_eq!(md(&second), None);
        assert_eq!(files(&store), 1);
        store.delete_conversation(&fork.id).unwrap();
        assert_eq!(files(&store), 0);
    }
}
