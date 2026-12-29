//! Delivers due `wake.once` rows as a `<wake>` envelope to the session that
//! set them, opening an idle desk or work session first.

use crate::harness::{LoopInput, QueuedInput};
use tokio::sync::mpsc::UnboundedSender;

use super::Shared;
use crate::coordination::followups::Followup;

pub fn wake_envelope(f: &Followup) -> String {
    crate::envelope::Envelope::new("wake")
        .attr("wake_id", &f.id)
        .attr("set", &f.created_at)
        .child(
            "note",
            format!("You asked to be woken now (set {}).", f.created_at),
        )
        .child("wake_note", &f.note)
        .child("instructions", "wake.once sets another wake.")
        .render()
}

async fn prepare(
    d: &Shared,
    f: &Followup,
) -> Result<(UnboundedSender<LoopInput>, LoopInput), String> {
    if crate::session::is_inbox_session_id(&f.session_id)
        && let Some(agent) = f.owner.as_deref()
    {
        super::direct::ensure_agent_inbox(d, agent).await?;
    }
    let Some((tx, path, _stream)) = d.ensure_live(&f.session_id).await else {
        return Err(format!("session `{}` could not be opened", f.session_id));
    };
    if crate::session::read_session_meta(&path).is_some_and(|s| {
        s.queued_inputs.iter().any(|item| {
            crate::coordination::followups::wake_id(&item.text).as_deref() == Some(f.id.as_str())
        })
    }) {
        return Err("wake held behind a pending question".into());
    }
    // A scheduled self-wake is the next turn, not a steer (or an answer).
    // Reuse the session queue so a question or approval keeps its authority.
    Ok((
        tx,
        LoopInput::Queue(QueuedInput {
            id: format!("wake:{}", f.id),
            text: wake_envelope(f),
            source: None,
        }),
    ))
}

/// Delivers every `once` wake that is due; called from the recurring tick loop.
pub(super) async fn deliver_due(d: &Shared) {
    let now = crate::coordination::followups::now_rfc3339();
    let due = match d.store.due_followups(&now, 20) {
        Ok(due) => due,
        Err(error) => {
            eprintln!("[followups] due query failed: {error}");
            return;
        }
    };
    for f in due {
        let Some(_pass) = d.queue_pass().await else {
            return;
        };
        let prepared = prepare(d, &f).await;
        let at = crate::coordination::followups::now_rfc3339();
        let sessions = d.sessions.lock().await;
        let mut accepted = false;
        match d.store.attempt_followup(&f.id, &at, || {
            let (tx, input) = prepared?;
            let live = sessions
                .get(&f.session_id)
                .filter(|l| l.input_tx.same_channel(&tx))
                .ok_or("session replaced")?;
            live.parking
                .send(&tx, input)
                .map_err(|_| "session stopped before accepting wake".to_owned())?;
            accepted = true;
            Ok(())
        }) {
            Ok(true) if accepted => crate::session::wake_settled(&f.session_id),
            Ok(_) => (),
            Err(e) => eprintln!("[followups] {} not acknowledged: {e}", f.id),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn due_self_wake_enters_the_queue_instead_of_interrupting_approval() {
        let d = std::sync::Arc::new(super::super::tests::test_daemon());
        let id = "wake-with-pending-approval";
        let now = crate::coordination::followups::now_rfc3339();
        d.store
            .save_session_scalar(
                id,
                "wk",
                "/tmp",
                None,
                "waiting_for_input",
                "{}",
                &now,
                &now,
            )
            .unwrap();
        let f = d
            .store
            .schedule_followup(id, None, &now, "check the deploy", &now)
            .unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let join = tokio::spawn(std::future::pending());
        let abort = join.abort_handle();
        d.sessions.lock().await.insert(
            id.into(),
            crate::serve::LiveSession {
                input_tx: tx,
                join,
                state_path: std::path::PathBuf::new(),
                profile: None,
                stream: std::sync::Arc::new(std::sync::Mutex::new(
                    crate::llm::StreamBuffer::default(),
                )),
                parking: Default::default(),
                terms: crate::term::SessionTerms::new(std::env::temp_dir()),
            },
        );
        deliver_due(&d).await;
        let Ok(LoopInput::Queue(item)) = rx.try_recv() else {
            panic!("a timed wake must not enter as a steer, answer, or interrupt");
        };
        assert_eq!(item.id, format!("wake:{}", f.id));
        assert_eq!(
            crate::coordination::followups::wake_id(&item.text).as_deref(),
            Some(f.id.as_str())
        );
        assert!(d.store.followup_receivable(id, &f.id).unwrap());
        deliver_due(&d).await;
        assert!(rx.try_recv().is_err());
        abort.abort();
    }

    #[test]
    fn the_envelope_carries_the_note() {
        let f = Followup {
            id: "f".into(),
            session_id: "inbox-a".into(),
            owner: Some("a".into()),
            due_at: "2026-11-14T10:30:00Z".into(),
            note: "check CI on #150".into(),
            created_at: "2026-11-14T10:00:00Z".into(),
        };
        let e = wake_envelope(&f);
        assert!(crate::envelope::is(&e, "wake"));
        assert_eq!(
            crate::envelope::child(&e, "wake_note").as_deref(),
            Some("check CI on #150")
        );
    }
}
