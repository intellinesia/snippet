//! Sending canvas comments that can carry items. The log holds the words and an
//! id; the items stay in the main store, so nothing public can print them.

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::model::{Author, AuthorKind, CanvasError, Comment, CommentRequest, Pin, PinStatus};
use super::store::{CanvasService, CommentExtras, NewPin};
use crate::items::{Input, Refusal};
use crate::store::Store;

#[derive(Debug)]
pub enum CommentRefusal {
    Canvas(CanvasError),
    Items(Refusal),
    /// The key already belongs to a different comment.
    Conflict,
}

impl From<CanvasError> for CommentRefusal {
    fn from(error: CanvasError) -> Self {
        Self::Canvas(error)
    }
}

impl std::fmt::Display for CommentRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Canvas(error) => error.fmt(f),
            Self::Items(refusal) => refusal.fmt(f),
            Self::Conflict => f.write_str("idempotency_conflict: this key sent something else"),
        }
    }
}

pub enum CommentAction {
    Open(NewPin),
    Update {
        pin_id: String,
        status: Option<PinStatus>,
        reply: Option<String>,
        /// New words for the first comment.
        text: Option<String>,
    },
}

/// Who items kept with a canvas belong to, beside session ids in the same table.
fn place(canvas_id: &str) -> String {
    format!("{}{canvas_id}", crate::items::CANVAS_PLACE)
}

fn identity(action: &CommentAction, author: &Author, items: &[Input]) -> String {
    let action = match action {
        CommentAction::Open(new) => json!([
            "open",
            new.frame_id,
            new.el_id,
            new.rev,
            new.dx,
            new.dy,
            new.text.trim()
        ]),
        CommentAction::Update {
            pin_id,
            status,
            reply,
            text,
        } => json!(["update", pin_id, status, reply, text]),
    };
    let content = json!([action, author, items]).to_string();
    format!("{:x}", Sha256::digest(content.as_bytes()))
}

/// The comment an earlier send with this key made, or `None` for a new key.
fn earlier(
    store: &super::store::CanvasStore,
    request: Option<&CommentRequest>,
) -> Result<Option<Pin>, CommentRefusal> {
    let Some(request) = request else {
        return Ok(None);
    };
    match store.comment_request(&request.key) {
        None => Ok(None),
        Some((fingerprint, thread)) if *fingerprint == request.fingerprint => Ok(store.pin(thread)),
        Some(_) => Err(CommentRefusal::Conflict),
    }
}

fn root_comment(store: &super::store::CanvasStore, pin_id: &str) -> Option<Comment> {
    store.pin(pin_id)?.comments.into_iter().next()
}

/// Save one comment, reply, edit or status change. `sender` is the agent or
/// session that sends it, or `None` for the user.
pub fn send(
    db: &Store,
    canvas: &CanvasService,
    canvas_id: &str,
    mut action: CommentAction,
    author: Author,
    sender: Option<(String, String)>,
    key: Option<String>,
    mut items: Vec<Input>,
) -> Result<Pin, CommentRefusal> {
    let request = key
        .filter(|key| !key.trim().is_empty())
        .map(|key| CommentRequest {
            fingerprint: identity(&action, &author, &items),
            key,
        });
    let store = canvas.store(canvas_id)?;
    let lock = || store.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(pin) = earlier(&lock(), request.as_ref())? {
        return Ok(pin);
    }

    let words = match &action {
        CommentAction::Open(new) => Some(new.text.as_str()),
        CommentAction::Update { reply, .. } => reply.as_deref(),
    }
    .map(str::trim)
    .unwrap_or_default()
    .to_string();
    if !words.is_empty() || !items.is_empty() {
        crate::items::normalize(&words, &mut items).map_err(CommentRefusal::Items)?;
    }
    if let CommentAction::Update {
        pin_id,
        text: Some(text),
        ..
    } = &action
        && let Some(root) = root_comment(&lock(), pin_id)
    {
        let kept = root
            .message_id
            .and_then(|id| crate::items::meta_in(db, &place(canvas_id), &id))
            .unwrap_or_default();
        crate::items::check_links(text, &kept).map_err(CommentRefusal::Items)?;
    }
    let meta = if items.is_empty() {
        None
    } else {
        if let Some(item) = items.iter().find(|item| item.voice_note) {
            // Nothing transcribes a comment.
            return Err(CommentRefusal::Items(
                Refusal::new(
                    "invalid_voice_note",
                    "a canvas comment cannot carry a voice note; write the comment instead",
                )
                .item(&item.id),
            ));
        }
        let scrub = super::secrets::vault_scrubber()?;
        for text in items
            .iter()
            .flat_map(|item| [&item.md, &item.title])
            .flatten()
        {
            super::secrets::check_text("item", text, &scrub)?;
        }
        let sender = sender.unwrap_or_else(|| {
            (
                "human".to_string(),
                crate::coordination::LOCAL_HUMAN_ID.to_string(),
            )
        });
        // The marker in the returned body names a local path, which a share link would show.
        let (_, meta) =
            crate::items::prepare(db, &[sender], &words, &items).map_err(CommentRefusal::Items)?;
        Some(meta)
    };
    match &mut action {
        CommentAction::Open(new) => new.text = words,
        CommentAction::Update { reply, .. } if meta.is_some() => *reply = Some(words),
        CommentAction::Update { .. } => {}
    }

    let mut store = lock();
    if let Some(pin) = earlier(&store, request.as_ref())? {
        return Ok(pin);
    }
    let message_id = meta
        .map(|meta| {
            // One key gives one id, so a retry after a crash takes over what the first try left.
            let unique = match &request {
                Some(request) => format!(
                    "{:x}",
                    Sha256::digest(format!("{canvas_id}\n{}", request.key).as_bytes())
                )[..32]
                    .to_string(),
                None => uuid::Uuid::new_v4().simple().to_string(),
            };
            let id = format!("cm-{unique}");
            crate::items::replace_message(db, &id, &place(canvas_id), &meta)
                .map(|()| id)
                .map_err(CommentRefusal::Items)
        })
        .transpose()?;
    let extras = CommentExtras {
        request,
        message_id: message_id.clone(),
    };
    let saved = match action {
        CommentAction::Open(new) => store.add_pin_with(new, author, None, extras),
        CommentAction::Update {
            pin_id,
            status,
            reply,
            text,
        } => store.update_pin_with(&pin_id, status, reply, text, author, None, extras),
    };
    if saved.is_err()
        && let Some(id) = &message_id
    {
        crate::items::forget_message(db, id);
    }
    Ok(saved?)
}

/// Let go of items whose comment never reached the canvas log. A retry stores them again.
pub(crate) fn release_unsaved(db: &Store, canvas: &CanvasService, saved_before: &str) {
    for (id, canvas_id) in crate::items::canvas_messages(db, saved_before) {
        if !canvas.exists(&canvas_id) {
            continue;
        }
        let Ok(store) = canvas.store(&canvas_id) else {
            continue;
        };
        // Held across the removal, so a retry cannot save the comment in between.
        let store = store.lock().unwrap_or_else(|e| e.into_inner());
        let shown = store
            .pins(None, None)
            .iter()
            .flat_map(|pin| &pin.comments)
            .any(|comment| comment.message_id.as_deref() == Some(&id));
        if !shown {
            crate::items::forget_message(db, &id);
        }
    }
}

/// A comment thread for signed-in readers: `meta` beside each comment with items.
pub fn with_items(db: &Store, canvas_id: &str, pin: &mut Value) {
    each_item_list(db, canvas_id, pin, |comment, meta| comment["meta"] = meta);
}

/// A comment thread for an agent: what each comment carries and how to open it.
pub fn with_item_lists(db: &Store, canvas_id: &str, pin: &mut Value) {
    each_item_list(db, canvas_id, pin, |comment, meta| {
        let id = comment["message_id"].as_str().unwrap_or_default();
        let from_user = comment["author"]["kind"] == json!(AuthorKind::User);
        let words = comment["text"].as_str().unwrap_or_default();
        comment["items"] = json!(crate::items::list(id, from_user, words, &meta));
    });
}

fn each_item_list(
    db: &Store,
    canvas_id: &str,
    pin: &mut Value,
    mut show: impl FnMut(&mut Value, Value),
) {
    for comment in pin["comments"].as_array_mut().into_iter().flatten() {
        if let Some(id) = comment["message_id"].as_str()
            && let Some(meta) = crate::items::meta_in(db, &place(canvas_id), id)
        {
            show(comment, meta);
        }
    }
}

/// A comment thread as a share link shows it: the words, with no sign of items.
pub fn public_pin(mut pin: Pin) -> Pin {
    for comment in &mut pin.comments {
        if comment.message_id.take().is_some() {
            comment.text = crate::items::visible_words(&comment.text);
        }
    }
    super::threads::refresh_reply(&mut pin);
    pin
}
