//! A task's brief, written as a chat message: words, with notes and files beside them.
//! The task keeps the text as it was written, so its agent gets every note in full. What
//! people see is read from it here.

use rusqlite::params;
use serde_json::{Value, json};

use super::{Input, Refusal, input, list, prepare, session, visible_words};
use crate::coordination::{LOCAL_HUMAN_ID, Store, Task};

/// Tasks share the place column with sessions, whose ids never hold a colon.
pub(super) const TASK_PLACE: &str = "task:";

/// What is put onto a brief later. Each addition is a message of its own.
const ADDED: [&str; 2] = ["\n\nAdded later: ", "\n\nFrom your desk ("];

struct Brief {
    words: String,
    items: Vec<Input>,
    /// An addition whose tags could not be read: it stays in the words as written.
    refused: Option<Refusal>,
}

fn additions(text: &str) -> Vec<&str> {
    let mut starts: Vec<usize> = ADDED
        .iter()
        .flat_map(|mark| text.match_indices(mark).map(|(at, _)| at))
        .chain([0, text.len()])
        .collect();
    starts.sort_unstable();
    starts.dedup();
    starts.windows(2).map(|w| &text[w[0]..w[1]]).collect()
}

fn parse(text: &str) -> Brief {
    let mut out = Brief {
        words: String::new(),
        items: Vec::new(),
        refused: None,
    };
    if !text.contains("<meta") {
        out.words = text.to_string();
        return out;
    }
    if let Ok((words, items)) = input::parse_tags(text) {
        return Brief {
            words,
            items,
            refused: None,
        };
    }
    for part in additions(text) {
        match input::parse_tags(part) {
            Ok((words, mut items)) => {
                let words = input::rename_clashes(&words, &mut items, &out.items);
                // A removed tag leaves its blank lines behind.
                out.words.truncate(out.words.trim_end().len());
                out.words.push_str(words.trim_end());
                out.items.append(&mut items);
            }
            Err(refusal) => {
                out.words.push_str(part);
                out.refused = Some(refusal);
            }
        }
    }
    out
}

/// A brief or an addition to one as plain words, for a line or a notification.
pub(crate) fn brief_words(text: &str) -> String {
    visible_words(parse(text).words.trim())
}

/// A brief for the agent doing the work: every note whole under its title, hidden ones too,
/// without the tags, which an envelope would escape. A file keeps its ref; [`brief_files`]
/// says how to open it.
pub(crate) fn brief_text(text: &str) -> String {
    let brief = parse(text);
    if brief.items.is_empty() {
        return text.to_string();
    }
    let mut out = visible_words(brief.words.trim());
    for item in &brief.items {
        let title = item.title.as_deref().unwrap_or(&item.id);
        let held = match (&item.md, &item.reference) {
            (Some(note), _) => format!("\n\n{}", visible_words(note.trim())),
            (None, source) => format!(" {}", source.as_deref().unwrap_or_default()),
        };
        out.push_str(&format!("\n\n**{title}**{held}"));
    }
    out
}

fn message_id(task: &str, text: &str) -> String {
    use sha2::{Digest, Sha256};
    let hash = Sha256::digest(format!("{task}\n{text}").as_bytes());
    let id = uuid::Uuid::from_slice(&hash[..16]).expect("a hash holds 16 bytes");
    format!("sm-{id}")
}

/// The items kept for this task before its brief changed.
fn kept_before(store: &Store, place: &str) -> Vec<Value> {
    store
        .with_connection(|conn| {
            conn.prepare(
                "SELECT m.meta FROM item_messages m
                 JOIN item_message_places p ON p.message_id = m.id WHERE p.session_id = ?1",
            )?
            .query_map([place], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()
        })
        .unwrap_or_default()
        .iter()
        .filter_map(|meta| serde_json::from_str::<Vec<Value>>(meta).ok())
        .flatten()
        .collect()
}

/// Pin what a brief carries. Nothing here stops the task: what can't be kept is returned
/// as words for whoever wrote it, and the text keeps it either way.
pub(crate) fn keep_brief(
    store: &Store,
    sender: &[(String, String)],
    task: &str,
    text: &str,
) -> Option<String> {
    let brief = parse(text);
    let mut trouble: Vec<String> = brief.refused.iter().map(Refusal::to_string).collect();
    if !brief.items.is_empty() {
        let id = message_id(task, text);
        let place = format!("{TASK_PLACE}{task}");
        if session::meta_in(store, &place, &id).is_none() {
            let before = kept_before(store, &place);
            let kept = |item: &Input| before.iter().find(|old| old["id"] == item.id).cloned();
            let mut meta = Vec::new();
            for item in &brief.items {
                let same = kept(item).filter(|old| {
                    // An artifact stays on the version the brief first showed.
                    item.reference.as_deref().is_some_and(|source| {
                        old["ref"]
                            .as_str()
                            .is_some_and(|pinned| pinned.starts_with(&format!("{source}@")))
                    })
                });
                match same.map_or_else(
                    || prepare(store, sender, "", std::slice::from_ref(item)).map(|(_, m)| m[0].clone()),
                    Ok,
                ) {
                    Ok(pinned) => meta.push(pinned),
                    // An upload is removed after a while; the copy made for the task is not.
                    Err(refusal) => match kept(item).filter(|_| item.md.is_none()) {
                        Some(old) => meta.push(old),
                        None => trouble.push(refusal.to_string()),
                    },
                }
            }
            let saved = store.with_connection(|conn| {
                let tx = conn.unchecked_transaction()?;
                tx.execute(
                    "DELETE FROM item_messages WHERE id IN (
                         SELECT message_id FROM item_message_places WHERE session_id = ?1)",
                    params![place],
                )?;
                session::record_message(&tx, &id, &place, &Value::Array(meta))?;
                tx.commit()
            });
            if let Err(error) = saved {
                trouble.push(format!("attachments were not saved: {error}"));
            }
        }
    }
    (!trouble.is_empty()).then(|| trouble.join("; "))
}

fn kept(store: &Store, task: &Task) -> Option<(Brief, String, Value)> {
    let brief = parse(&task.description);
    if brief.items.is_empty() {
        return None;
    }
    let id = message_id(&task.id, &task.description);
    let place = format!("{TASK_PLACE}{}", task.id);
    let meta = session::meta_in(store, &place, &id).or_else(|| {
        let sender = [
            (task.created_by_kind.clone(), task.created_by_id.clone()),
            ("session".to_string(), task.session_id.clone()),
        ];
        if let Some(trouble) = keep_brief(store, &sender, &task.id, &task.description) {
            eprintln!("[items] brief of task {}: {trouble}", task.id);
        }
        session::meta_in(store, &place, &id)
    });
    Some((brief, id, meta.unwrap_or_else(|| json!([]))))
}

/// Show the brief of a task on its way to an app. `description` holds all of it for an app
/// that can't open attachments on a task yet; `brief` is the message with its items.
pub(crate) fn show_brief(store: &Store, task: &Task, view: &mut Value) {
    let Some((brief, id, meta)) = kept(store, task) else {
        return;
    };
    let words = brief.words.trim();
    view["description"] = json!(session::full_text(words, &brief.items, Some(&meta)));
    view["brief"] = json!({ "words": words, "message_id": id, "meta": meta });
}

/// The brief as [`show_brief`] gives it to an app that can't open items.
pub(crate) fn shown_description(store: &Store, task: &Task) -> String {
    match kept(store, task) {
        Some((brief, _, meta)) => session::full_text(brief.words.trim(), &brief.items, Some(&meta)),
        None => task.description.clone(),
    }
}

/// How an agent opens what a message points to. Its notes already stand in the text.
pub(crate) fn files(message: &str, words: &str, meta: &Value) -> Option<String> {
    let files = meta.as_array()?.iter().filter(|item| item["kind"] != "note");
    list(message, false, words, &files.cloned().collect())
}

pub(crate) fn brief_files(store: &Store, task: &Task) -> Option<String> {
    let (brief, id, meta) = kept(store, task)?;
    files(&id, &brief.words, &meta)
}

pub(super) fn can_read(store: &Store, reader: (&str, &str), task: &str) -> bool {
    reader == ("human", LOCAL_HUMAN_ID)
        || reader == ("agent", crate::lead::SESSION_ID)
        || super::in_task(store, reader, &Task::thread_for(task)).unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    const HUMAN: (&str, &str) = ("human", LOCAL_HUMAN_ID);

    fn task(store: &Store, description: &str) -> Task {
        let task = Task::filed_by_human(
            "t1".into(),
            "Title".into(),
            description.into(),
            "s1".into(),
            0,
            "2026-01-01T00:00:00Z".into(),
        );
        store.create_task(&task).unwrap();
        task
    }

    fn shown(store: &Store, task: &Task) -> Value {
        let mut view = json!({ "description": task.description });
        show_brief(store, task, &mut view);
        view
    }

    /// The user gets a chat message with notes to open, an older app gets all of it as text,
    /// and a follow-up that reuses an id loses neither note.
    #[test]
    fn a_brief_is_shown_as_a_message_with_its_notes() {
        let store = Store::open_in_memory().unwrap();
        let mut task = task(
            &store,
            "You get a build. See [how](meta:details).\n\n<meta id=details title=\"Build details\" attach>\nUse 1a2b.\n</meta>",
        );
        let first = shown(&store, &task);
        assert_eq!(first["brief"]["words"], "You get a build. See [how](meta:details).");
        assert_eq!(
            first["description"],
            "You get a build. See how.\n\n**Build details**\n\nUse 1a2b."
        );

        task.description
            .push_str("\n\nAdded later: Also the [tablet](meta:details).\n\n<meta id=details title=Tablet attach>\nUse 3c4d.\n</meta>");
        let view = shown(&store, &task);
        let brief = &view["brief"];
        assert_eq!(
            brief["words"],
            "You get a build. See [how](meta:details).\n\nAdded later: Also the [tablet](meta:details-2)."
        );
        let id = brief["message_id"].as_str().unwrap();
        for (item, md) in [("details", "Use 1a2b."), ("details-2", "Use 3c4d.")] {
            let note = super::super::read(&store, HUMAN, id, item).unwrap();
            assert_eq!(note["md"].as_str().unwrap().trim(), md);
        }
        assert!(super::super::read(&store, ("agent", "stranger"), id, "details").is_none());
        // The agent's text holds every note, so it has no file to open.
        assert_eq!(
            brief_text(&task.description),
            "You get a build. See how.\n\nAdded later: Also the tablet.\n\n**Build details**\n\nUse 1a2b.\n\n**Tablet**\n\nUse 3c4d."
        );
        assert_eq!(brief_files(&store, &task), None);
    }

    /// A bad tag never costs words: the text stays whole and the rest still shows.
    #[test]
    fn a_tag_that_cannot_be_read_stays_in_the_words() {
        let store = Store::open_in_memory().unwrap();
        let bad = "Fix it.\n\n<meta id=a title=A attach>\nnever closed";
        let mut task = task(&store, bad);
        assert!(keep_brief(&store, &[], "t1", bad).is_some());
        assert_eq!(shown(&store, &task), json!({ "description": bad }));
        task.description
            .push_str("\n\nAdded later: And this.\n\n<meta id=b title=B attach>\nNote b.\n</meta>");
        let view = shown(&store, &task);
        assert!(view["brief"]["words"].as_str().unwrap().contains("never closed"));
        assert_eq!(view["brief"]["meta"].as_array().unwrap().len(), 1);
    }
}
