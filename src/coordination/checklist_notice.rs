//! Desk checklist edits use the existing session mailbox. An edit and its
//! outbox row commit together; only a persisted session input acknowledges it.
use super::{Store, StoreError, Task, TaskStatus, checklist::responsible_session_on, direct};
use crate::envelope::Envelope;
use rusqlite::{Connection, OptionalExtension, Transaction, params};

pub(crate) const TAG: &str = "task_checklist_changed";
pub(crate) fn id(text: &str) -> Option<String> {
    (crate::envelope::is(text, TAG))
        .then(|| crate::envelope::attr(text, "event_id"))
        .flatten()
        .filter(|s| !s.is_empty())
}

pub(crate) fn enqueue_change(
    tx: &Transaction<'_>,
    task: &Task,
    revision: u64,
    change: &str,
    now: &str,
) -> rusqlite::Result<()> {
    enqueue(tx, task, revision, change, None, now)
}
/// Unlike a fresh dispatch, a limit reset resumes the same session without
/// another task envelope. Restore the current contract once for that attempt.
pub(super) fn enqueue_resumed(
    tx: &Transaction<'_>,
    task: &Task,
    now: &str,
) -> rusqlite::Result<()> {
    let Some(state) = super::task_state::read_state(tx, &task.id)? else {
        return Ok(());
    };
    if state.checklist.untouched() {
        return Ok(());
    }
    let mut stmt = tx.prepare(
        "SELECT json_extract(payload_json,'$.body') FROM board_events
         WHERE thread_id=?1 AND event_type='task.checklist_updated' AND actor_kind='agent'
         ORDER BY sequence DESC LIMIT 3",
    )?;
    let mut edits = stmt
        .query_map([&task.thread_id], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    edits.reverse();
    let mut change = "The task resumed. Use its current checklist.".to_owned();
    for edit in edits {
        change.push('\n');
        change.push_str(&edit);
    }
    enqueue(tx, task, state.checklist.revision, &change, None, now)
}

fn enqueue(
    tx: &Transaction<'_>,
    task: &Task,
    revision: u64,
    change: &str,
    stall: Option<&str>,
    now: &str,
) -> rusqlite::Result<()> {
    if task.status != TaskStatus::InProgress {
        return Ok(());
    }
    let Some(session) = responsible_session_on(tx, &task.id)? else {
        return Ok(());
    };
    let attempt: i64 = tx.query_row(
        "SELECT coalesce(max(rowid),0) FROM task_transitions WHERE task_id=?1",
        [&task.id],
        |r| r.get(0),
    )?;
    let sender = (task.created_by_kind.as_str(), task.created_by_id.as_str());
    let recipient = ("session", session.as_str());
    let key = match stall {
        Some(stamp) => format!("checklist-stalled:{}:{revision}:{stamp}", task.id),
        None => format!("checklist:{}:{attempt}:{revision}", task.id),
    };
    let extra = serde_json::json!({"checklist_stall_stamp":stall,"notice":TAG,"notice_task":task.id,"notice_revision":revision,"notice_attempt":attempt,"system":true});
    direct::append_attention_direct_tx(
        tx,
        sender,
        recipient,
        &direct::direct_thread_id(sender, recipient),
        change,
        &uuid::Uuid::new_v4().to_string(),
        &key,
        now,
        extra.as_object().unwrap().clone(),
    )?;
    Ok(())
}

pub(crate) fn is_current(conn: &Connection, session: &str, event: &str) -> rusqlite::Result<bool> {
    let task:Option<String>=conn.query_row(
        "SELECT t.id FROM message_deliveries d JOIN board_events e USING(event_id)
        JOIN tasks t ON t.id=json_extract(e.payload_json,'$.notice_task')
        WHERE d.event_id=?1 AND d.recipient_kind='session' AND d.recipient_id=?2
          AND d.delivered_at IS NULL AND d.skipped_at IS NULL AND t.status='in_progress'
          AND (json_extract(e.payload_json,'$.checklist_stall_stamp') IS NULL
               OR json_extract(e.payload_json,'$.checklist_stall_stamp')=coalesce(t.last_progress_at,t.updated_at))
          AND e.event_type='direct_message.sent' AND json_extract(e.payload_json,'$.notice')=?3
          AND json_extract(e.payload_json,'$.notice_attempt')=(SELECT coalesce(max(rowid),0) FROM task_transitions WHERE task_id=t.id)",
        params![event,session,TAG],|r|r.get(0)).optional()?;
    match task {
        Some(task) => Ok(responsible_session_on(conn, &task)?.as_deref() == Some(session)),
        None => Ok(false),
    }
}

impl Store {
    /// Ask the session that stopped without reporting to report, once per quiet
    /// spell. One that only has blocked items left has already said why.
    pub(crate) fn ask_for_report(
        &self,
        task: &Task,
        stamp: &str,
        now: &str,
    ) -> Result<(), StoreError> {
        self.with_connection(|c|{
            let tx=Transaction::new_unchecked(c,rusqlite::TransactionBehavior::Immediate)?;
            let unchanged:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND status='in_progress' AND coalesce(last_progress_at,updated_at)=?2)",
                params![task.id,stamp],|r|r.get(0))?;
            if unchanged {
                use super::checklist::ChecklistStatus::{Blocked,Done};
                let list=super::task_state::read_state(&tx,&task.id)?.map(|s|s.checklist).unwrap_or_default();
                let open=list.items.iter().any(|i|!i.removed && !matches!(i.status,Blocked|Done));
                let blocked=list.items.iter().any(|i|!i.removed && i.status==Blocked);
                if open || !blocked {
                    enqueue(&tx,task,list.revision,"You stopped, and this task is still open.",Some(stamp),now)?;
                }
            }
            tx.commit()
        })
    }
    /// Never start work while the session explicitly waits or its desk is paused.
    /// Keep such changes pending without burning ordinary failed-delivery retries.
    pub(crate) fn stage_checklist_notice(
        &self,
        session: &str,
        event: &str,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StoreError> {
        self.with_connection(|conn|{
            let tx=Transaction::new_unchecked(conn,rusqlite::TransactionBehavior::Immediate)?;
            if !is_current(&tx,session,event)? {
                tx.execute("UPDATE message_deliveries SET skipped_at=?3,retry_at=NULL WHERE event_id=?1 AND recipient_kind='session' AND recipient_id=?2 AND delivered_at IS NULL AND skipped_at IS NULL",params![event,session,now.to_rfc3339()])?;
                tx.commit()?;return Ok(false);
            }
            let held:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sessions s LEFT JOIN agents a ON a.id=s.agent_id
                WHERE s.id=?1 AND (s.status IN ('waiting_for_input','failed') OR s.settled_at IS NOT NULL OR a.status IN ('paused','disabled')
                OR json_extract(s.state_json,'$.why.kind') IN ('limit','interrupted','billing','auth','approval','vault','question')
                OR (json_extract(s.state_json,'$.why.kind')='waiting_on' AND
                    coalesce(julianday(json_extract(s.state_json,'$.why.until'))>julianday(?2),1))))",
                params![session,now.to_rfc3339()],|r|r.get(0))?;
            let claimed=tx.execute("UPDATE message_deliveries SET retry_at=?4 WHERE event_id=?1 AND recipient_kind='session' AND recipient_id=?2 AND (retry_at IS NULL OR retry_at<=?3) AND delivered_at IS NULL AND skipped_at IS NULL",params![event,session,now.to_rfc3339(),(now+chrono::Duration::seconds(15)).to_rfc3339()])?;
            tx.commit()?;Ok(!held && claimed==1)
        })
    }
    pub(crate) fn checklist_notice_current(
        &self,
        session: &str,
        event: &str,
    ) -> Result<bool, StoreError> {
        self.with_read_connection(|c| is_current(c, session, event))
    }
}

pub(crate) fn receipt_tx(
    conn: &Connection,
    session: &str,
    text: &str,
    now: &str,
) -> rusqlite::Result<()> {
    if let Some(event) = id(text) {
        conn.execute("UPDATE message_deliveries SET delivered_at=?3,read_at=coalesce(read_at,?3),retry_at=NULL,last_error=NULL WHERE event_id=?1 AND recipient_kind='session' AND recipient_id=?2 AND delivered_at IS NULL AND skipped_at IS NULL AND EXISTS(SELECT 1 FROM board_events e WHERE e.event_id=?1 AND json_extract(e.payload_json,'$.notice')=?4)",params![event,session,now,TAG])?;
    }
    Ok(())
}

pub(crate) fn envelope(
    task: &str,
    event: &str,
    revision: u64,
    change: &str,
    current: &str,
    stalled: bool,
) -> String {
    let note = if stalled {
        "Carry on with what is left. Finished or stuck? Say so with task.report, so whoever waits on it hears. This reminder isn't a human answer or approval."
    } else {
        "Use the current checklist, not superseded scope. Report progress with task.checklist. This update isn't a human answer or approval."
    };
    Envelope::new(TAG)
        .attr("task_id", task)
        .attr("event_id", event)
        .attr("changed_at_revision", revision.to_string())
        .child("change", change)
        .child("current_checklist", current)
        .child("note", note)
        .render()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::{
        HandoffMode,
        checklist::{Actor, Change},
    };
    use crate::harness::HarnessEvent;
    const T: &str = "2026-12-01T00:00:00+00:00";
    fn active(store: &Store) -> Task {
        let t = Task::dispatched_to(
            "t".into(),
            "worker".into(),
            "Contract".into(),
            "work".into(),
            vec![],
            HandoffMode::Resume,
            "agent",
            "desk",
            T.into(),
        );
        store.create_task(&t).unwrap();
        store.claim_task_for_dispatch("t", T).unwrap()
    }
    fn add(store: &Store, v: u64, text: &str) -> u64 {
        store
            .checklist_call(
                "t",
                Actor::Desk("desk"),
                Some(v),
                Some(Change::Add(text.into())),
                T,
            )
            .unwrap()
            .0
            .revision
    }
    fn notice(store: &Store, now: &str) -> Vec<super::super::PendingDirectMessage> {
        store
            .list_pending_direct_deliveries(25, now)
            .unwrap()
            .into_iter()
            .filter(|d| d.event.payload["notice"] == TAG)
            .collect()
    }

    #[test]
    fn checklist_change_survives_restart_waits_for_the_worker_and_receipts_once() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("test.db");
        let store = Store::open(&path).unwrap();
        let task = active(&store);
        for who in ["worker", "other"] {
            store
                .save_session_scalar(who, "wk", "/tmp", None, "idle", "{}", T, T)
                .unwrap();
        }
        let rev = add(&store, 0, "Ship <preview>");
        let initial = notice(&store, T);
        assert_eq!(initial.len(), 1);
        assert_eq!(initial[0].recipient_id, "worker");
        let e = initial[0].event.clone();
        assert_eq!(e.payload["notice_revision"], rev);
        store
            .with_connection(|c| {
                let tx = c.unchecked_transaction()?;
                enqueue_change(&tx, &task, rev, "repeated", T)?;
                tx.commit()
            })
            .unwrap();
        assert_eq!(
            notice(&store, T).len(),
            1,
            "the same committed amendment has one destination"
        );
        let at = chrono::DateTime::parse_from_rfc3339(T).unwrap().to_utc();
        store
            .save_session_scalar(
                "worker",
                "wk",
                "/tmp",
                None,
                "waiting_for_input",
                r#"{"why":{"kind":"approval"}}"#,
                T,
                T,
            )
            .unwrap();
        assert!(
            !store
                .stage_checklist_notice("worker", &e.event_id, at)
                .unwrap(),
            "no invented approval"
        );
        drop(store);
        let store = Store::open(&path).unwrap();
        let t1 = at + chrono::Duration::seconds(16);
        assert_eq!(notice(&store, &t1.to_rfc3339()).len(), 1);
        // A prior report leaves the live session idle, not manually parked.
        store
            .save_session_scalar(
                "worker",
                "wk",
                "/tmp",
                None,
                "idle",
                r#"{"why":{"kind":"reported"}}"#,
                T,
                T,
            )
            .unwrap();
        assert!(
            store
                .stage_checklist_notice("worker", &e.event_id, t1)
                .unwrap()
        );
        assert!(
            !store
                .stage_checklist_notice("worker", &e.event_id, t1)
                .unwrap(),
            "one claim per delivery attempt"
        );
        let list = store.task_checklist("t").unwrap().brief();
        let input = envelope(
            "t",
            &e.event_id,
            rev,
            e.payload["body"].as_str().unwrap(),
            &list,
            false,
        );
        assert!(input.contains("&lt;preview&gt;") && input.contains("pending"));
        // Crash after the message reaches the mailbox, before it is persisted.
        drop(store);
        let store = Store::open(path).unwrap();
        let t2 = t1 + chrono::Duration::seconds(16);
        assert!(
            store
                .stage_checklist_notice("worker", &e.event_id, t2)
                .unwrap()
        );
        store
            .append_conversation_events(
                "other",
                &[HarnessEvent::UserInput {
                    text: input.clone(),
                }],
                T,
            )
            .unwrap();
        assert!(
            store
                .checklist_notice_current("worker", &e.event_id)
                .unwrap()
        );
        store
            .append_conversation_events("worker", &[HarnessEvent::Steer { text: input }], T)
            .unwrap();
        assert!(
            !store
                .checklist_notice_current("worker", &e.event_id)
                .unwrap()
        );
        assert!(notice(&store, "9999").is_empty());
    }

    #[test]
    fn declared_wait_defers_the_amendment_until_its_deadline() {
        let store = Store::open_in_memory().unwrap();
        active(&store);
        add(&store, 0, "Finish the review");
        let event = notice(&store, T).remove(0).event.event_id;
        let start = chrono::DateTime::parse_from_rfc3339(T).unwrap().to_utc();
        store
            .save_session_scalar(
                "worker",
                "wk",
                "/tmp",
                None,
                "idle",
                r#"{"why":{"kind":"waiting_on","on":"CI","until":"2026-12-01T00:00:30Z"}}"#,
                T,
                T,
            )
            .unwrap();
        assert!(
            !store
                .stage_checklist_notice("worker", &event, start)
                .unwrap()
        );
        assert!(
            store
                .stage_checklist_notice("worker", &event, start + chrono::Duration::seconds(31))
                .unwrap()
        );
    }

    #[test]
    fn reassignment_and_cancellation_fence_selected_checklist_updates() {
        let s = Store::open_in_memory().unwrap();
        active(&s);
        add(&s, 0, "original");
        let original = notice(&s, T).remove(0);
        s.update_task_in("t", T, |t| t.reporting_session = Some("replacement".into()))
            .unwrap();
        assert!(
            !s.checklist_notice_current("worker", &original.event.event_id)
                .unwrap()
        );
        add(&s, 1, "new");
        let new = notice(&s, T)
            .into_iter()
            .find(|p| p.recipient_id == "replacement")
            .unwrap();
        assert!(
            s.checklist_notice_current("replacement", &new.event.event_id)
                .unwrap()
        );
        s.move_task("t", TaskStatus::Cancelled, "cancel", T)
            .unwrap();
        assert!(
            !s.checklist_notice_current("replacement", &new.event.event_id)
                .unwrap()
        );
    }

    #[test]
    fn blocked_edits_stay_quiet_and_resume_restores_latest_scope() {
        use super::super::BlockedReason;
        let s = Store::open_in_memory().unwrap();
        active(&s);
        s.update_task_in("t", T, |t| {
            t.status = TaskStatus::Blocked;
            t.blocked_reason = Some(BlockedReason::Limit {
                resets_at: None,
                profile: None,
            });
        })
        .unwrap();
        add(&s, 0, "On resume check the build");
        assert!(notice(&s, T).is_empty());
        assert_eq!(s.resume_limit_blocked("worker", T).unwrap(), 1);
        let pending = notice(&s, T);
        assert_eq!(pending.len(), 1);
        assert!(
            pending[0].event.payload["body"]
                .as_str()
                .unwrap()
                .contains("On resume check the build")
        );
    }
}
