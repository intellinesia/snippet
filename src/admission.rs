//! Whether a client's request is new, a repeat, or a changed repeat.
//!
//! A message is claimed before it reaches the session, which then holds it in memory
//! until its next save. The claim stays pending until that save, so a retry after a
//! crash can take over a message the session never kept.

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde_json::Value;

use crate::store::{Store, StoreError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Admission {
    New,
    /// The same request was accepted before.
    Replay,
    /// The id was accepted with other content.
    Conflict,
}

/// Names one pending claim, so whoever saves the message can settle it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Receipt {
    pub(crate) session: String,
    pub(crate) nonce: String,
}

pub(crate) struct Request<'a> {
    pub(crate) session: &'a str,
    /// `None` is a client that never retries.
    pub(crate) nonce: Option<&'a str>,
    pub(crate) fingerprint: Option<&'a str>,
    /// Claimed by this process, so the message may still be on its way.
    pub(crate) owner: &'a str,
}

/// What an earlier claim makes of this request; `None` means it may be claimed.
fn earlier(conn: &Connection, request: &Request<'_>) -> rusqlite::Result<Option<Admission>> {
    let Some(nonce) = request.nonce else {
        return Ok(None);
    };
    let row: Option<(Option<String>, bool, Option<String>, bool)> = conn
        .query_row(
            "SELECT fingerprint, pending, message_id, owner IS ?3 FROM request_nonces
             WHERE session_id = ?1 AND nonce = ?2",
            params![request.session, nonce, request.owner],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    let Some((fingerprint, pending, message, ours)) = row else {
        return Ok(None);
    };
    if fingerprint.is_some() && fingerprint.as_deref() != request.fingerprint {
        return Ok(Some(Admission::Conflict));
    }
    let lost = pending
        && !ours
        && match message {
            Some(id) => !holds_message(conn, request.session, &id)?,
            None => true,
        };
    Ok((!lost).then_some(Admission::Replay))
}

/// Whether the saved session shows or still queues the message with this id.
pub(crate) fn holds_message(conn: &Connection, session: &str, id: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sessions WHERE id = ?1 AND instr(state_json, ?2))
             OR EXISTS(SELECT 1 FROM drain_starts
                       WHERE session_id = ?1 AND state = 'pending' AND instr(payload_json, ?2))
             OR EXISTS(SELECT 1 FROM session_messages
                       WHERE session_id = ?1 AND instr(payload_json, ?2))
             OR EXISTS(SELECT 1 FROM session_events
                       WHERE session_id = ?1 AND instr(payload_json, ?2))",
        params![crate::conversations::canonical_session_id(session), id],
        |row| row.get(0),
    )
}

/// The message is saved, so its claim can no longer be taken over.
pub(crate) fn settle(conn: &Connection, receipt: &Receipt) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE request_nonces SET pending = 0, message_id = NULL, owner = NULL
         WHERE session_id = ?1 AND nonce = ?2",
        params![receipt.session, receipt.nonce],
    )?;
    Ok(())
}

impl Store {
    pub(crate) fn earlier_request(
        &self,
        request: &Request<'_>,
    ) -> Result<Option<Admission>, StoreError> {
        self.with_connection(|conn| earlier(conn, request))
    }

    /// Claim a request and keep its items together, so neither is left without the other.
    /// A `recoverable` claim stays pending until the session has saved the message.
    pub(crate) fn admit_request(
        &self,
        request: &Request<'_>,
        recoverable: bool,
        items: Option<(&str, &Value)>,
        now: i64,
    ) -> Result<Admission, StoreError> {
        self.with_connection(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            if let Some(admission) = earlier(&tx, request)? {
                return Ok(admission);
            }
            if let Some(nonce) = request.nonce {
                forget(&tx, request.session, nonce)?;
                crate::conversations::claim_nonce(
                    &tx,
                    request.session,
                    nonce,
                    now,
                    request.fingerprint,
                )?;
                if recoverable {
                    tx.execute(
                        "UPDATE request_nonces SET pending = 1, message_id = ?3, owner = ?4
                         WHERE session_id = ?1 AND nonce = ?2",
                        params![
                            request.session,
                            nonce,
                            items.map(|(id, _)| id),
                            request.owner
                        ],
                    )?;
                }
            }
            if let Some((id, meta)) = items {
                crate::items::record_message(&tx, id, request.session, meta)?;
            }
            tx.commit()?;
            Ok(Admission::New)
        })
    }

    /// Give back a request the session did not take, so a resend works.
    pub(crate) fn release_request(&self, session: &str, nonce: &str) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            forget(&tx, session, nonce)?;
            tx.commit()
        })
    }

    #[cfg(test)]
    pub(crate) fn settle_requests(&self, receipts: &[Receipt]) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            for receipt in receipts {
                settle(&tx, receipt)?;
            }
            tx.commit()
        })
    }

    /// Let go of the items of messages an earlier process claimed and never saved. The
    /// claim itself stays pending: a late retry stores its items again.
    pub(crate) fn release_lost_items(&self, current_owner: &str) -> Result<(), StoreError> {
        self.with_connection(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let claims: Vec<(String, String, String)> = tx
                .prepare(
                    "SELECT session_id, nonce, message_id FROM request_nonces
                     WHERE pending = 1 AND message_id IS NOT NULL AND owner IS NOT ?1",
                )?
                .query_map([current_owner], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })?
                .collect::<Result<_, _>>()?;
            for (session, nonce, message) in claims {
                if holds_message(&tx, &session, &message)? {
                    settle(&tx, &Receipt { session, nonce })?;
                    continue;
                }
                tx.execute("DELETE FROM item_messages WHERE id = ?1", [&message])?;
                tx.execute(
                    "UPDATE request_nonces SET message_id = NULL
                     WHERE session_id = ?1 AND nonce = ?2",
                    params![session, nonce],
                )?;
            }
            tx.commit()
        })
    }
}

fn forget(conn: &Connection, session: &str, nonce: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM item_messages WHERE id IN (
             SELECT message_id FROM request_nonces
             WHERE session_id = ?1 AND nonce = ?2 AND pending = 1)",
        params![session, nonce],
    )?;
    conn.execute(
        "DELETE FROM request_nonces WHERE session_id = ?1 AND nonce = ?2",
        params![session, nonce],
    )?;
    Ok(())
}
