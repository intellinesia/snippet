//! Replay of the append-only comment and share logs into thread and share state.

use sha2::{Digest, Sha256};

use super::model::{
    Author, CanvasError, Comment, CommentEvent, CommentRecord, Instruction, Pin, PinStatus, Share,
    ShareEvent, ShareRecord,
};

pub const MAX_THREADS_PER_CANVAS: usize = 2_000;
pub const MAX_COMMENTS_PER_THREAD: usize = 500;
pub const MAX_SHARES_PER_CANVAS: usize = 100;
pub const MAX_GUEST_NAME_CHARS: usize = 64;

#[derive(Debug, Clone)]
pub(crate) struct ShareEntry {
    pub share: Share,
    pub secret_sha256: String,
}

pub(crate) fn new_comment_id() -> String {
    format!("c-{}", &uuid::Uuid::new_v4().simple().to_string()[..10])
}

pub(crate) fn new_share_secret() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

pub(crate) fn secret_hash(secret: &str) -> String {
    Sha256::digest(secret.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

pub(crate) fn constant_time_eq(a: &str, b: &str) -> bool {
    a.len() == b.len()
        && a.bytes()
            .zip(b.bytes())
            .fold(0u8, |acc, (x, y)| acc | (x ^ y))
            == 0
}

/// Guest display name from a share link: trimmed, control-free and bounded, or `guest`.
pub fn guest_author(name: Option<&str>) -> Author {
    let cleaned: String = name
        .unwrap_or_default()
        .chars()
        .filter(|c| !c.is_control())
        .take(MAX_GUEST_NAME_CHARS)
        .collect();
    let cleaned = cleaned.trim();
    Author::guest(if cleaned.is_empty() { "guest" } else { cleaned })
}

fn thread_mut<'a>(threads: &'a mut [Pin], id: &str) -> Result<&'a mut Pin, CanvasError> {
    threads
        .iter_mut()
        .find(|p| p.id == id)
        .ok_or_else(|| CanvasError::PinNotFound(id.to_string()))
}

pub(crate) fn refresh_reply(pin: &mut Pin) {
    pin.reply = pin.comments.iter().skip(1).last().map(|c| c.text.clone());
    if let Some(root) = pin.comments.first() {
        pin.text = root.text.clone();
    }
}

pub(crate) fn apply_comment(
    threads: &mut Vec<Pin>,
    rec: &CommentRecord,
) -> Result<(), CanvasError> {
    match &rec.event {
        CommentEvent::Open {
            thread_id,
            comment_id,
            frame_id,
            el_id,
            rev,
            dx,
            dy,
            text,
            message_id,
        } => {
            if threads.iter().any(|p| &p.id == thread_id) {
                return Err(CanvasError::InvalidArgument(format!(
                    "thread `{thread_id}` already exists"
                )));
            }
            threads.push(Pin {
                id: thread_id.clone(),
                frame_id: frame_id.clone(),
                el_id: el_id.clone(),
                rev: *rev,
                dx: *dx,
                dy: *dy,
                text: text.clone(),
                author: rec.author.clone(),
                status: PinStatus::Open,
                reply: None,
                created_ts: rec.ts,
                updated_ts: rec.ts,
                comments: vec![Comment {
                    id: comment_id.clone(),
                    author: rec.author.clone(),
                    text: text.clone(),
                    ts: rec.ts,
                    edited_ts: None,
                    via_share: rec.via_share.clone(),
                    message_id: message_id.clone(),
                }],
                resolved_by: None,
                resolved_ts: None,
                instructions: Vec::new(),
            });
        }
        CommentEvent::Reply {
            thread_id,
            comment_id,
            text,
            message_id,
        } => {
            let pin = thread_mut(threads, thread_id)?;
            if pin.comments.len() >= MAX_COMMENTS_PER_THREAD {
                return Err(CanvasError::InvalidArgument(format!(
                    "thread `{thread_id}` has reached {MAX_COMMENTS_PER_THREAD} comments"
                )));
            }
            pin.comments.push(Comment {
                id: comment_id.clone(),
                author: rec.author.clone(),
                text: text.clone(),
                ts: rec.ts,
                edited_ts: None,
                via_share: rec.via_share.clone(),
                message_id: message_id.clone(),
            });
            pin.updated_ts = rec.ts;
            refresh_reply(pin);
        }
        CommentEvent::Edit {
            thread_id,
            comment_id,
            text,
        } => {
            let pin = thread_mut(threads, thread_id)?;
            let comment = pin
                .comments
                .iter_mut()
                .find(|c| &c.id == comment_id)
                .ok_or_else(|| CanvasError::CommentNotFound(comment_id.clone()))?;
            comment.text = text.clone();
            comment.edited_ts = Some(rec.ts);
            pin.updated_ts = rec.ts;
            refresh_reply(pin);
        }
        CommentEvent::Resolve { thread_id } => {
            let pin = thread_mut(threads, thread_id)?;
            pin.status = PinStatus::Resolved;
            pin.resolved_by = Some(rec.author.clone());
            pin.resolved_ts = Some(rec.ts);
            pin.updated_ts = rec.ts;
        }
        CommentEvent::Reopen { thread_id } => {
            let pin = thread_mut(threads, thread_id)?;
            pin.status = PinStatus::Open;
            pin.resolved_by = None;
            pin.resolved_ts = None;
            pin.updated_ts = rec.ts;
        }
        CommentEvent::Promote {
            thread_id,
            to_kind,
            to_id,
            message_id,
        } => {
            let pin = thread_mut(threads, thread_id)?;
            pin.instructions.push(Instruction {
                to_kind: to_kind.clone(),
                to_id: to_id.clone(),
                message_id: message_id.clone(),
                author: rec.author.clone(),
                ts: rec.ts,
            });
            pin.updated_ts = rec.ts;
        }
    }
    Ok(())
}

pub(crate) fn apply_share(
    shares: &mut Vec<ShareEntry>,
    rec: &ShareRecord,
) -> Result<(), CanvasError> {
    match &rec.event {
        ShareEvent::Create {
            share_id,
            scope,
            label,
            secret_sha256,
            expires_ts,
        } => {
            if shares.iter().any(|s| &s.share.id == share_id) {
                return Err(CanvasError::InvalidArgument(format!(
                    "share `{share_id}` already exists"
                )));
            }
            shares.push(ShareEntry {
                share: Share {
                    id: share_id.clone(),
                    scope: *scope,
                    label: label.clone(),
                    created_by: rec.author.clone(),
                    created_ts: rec.ts,
                    expires_ts: *expires_ts,
                    revoked_ts: None,
                },
                secret_sha256: secret_sha256.clone(),
            });
        }
        ShareEvent::Revoke { share_id } => {
            let entry = shares
                .iter_mut()
                .find(|s| &s.share.id == share_id)
                .ok_or_else(|| CanvasError::ShareNotFound(share_id.clone()))?;
            entry.share.revoked_ts.get_or_insert(rec.ts);
        }
    }
    Ok(())
}
