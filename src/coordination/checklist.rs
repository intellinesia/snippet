//! Task outcomes belong to the creating desk. The work session owns progress,
//! not scope. All mutations compare the revision while holding the SQLite write lock.
use super::task_state::{read_state, write_state};
use super::tasks::{TASK_COLUMNS, task_from_row};
use super::types::CoordinationEvent;
use super::{Store, StoreError, Task, TaskState, TaskStatus};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::json;

const MAX_ITEMS: usize = 64;
const MAX_TEXT: usize = 400;
const MAX_NOTE: usize = 1000;

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChecklistStatus {
    #[default]
    Pending,
    InProgress,
    Blocked,
    Done,
}
impl ChecklistStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::InProgress => "in_progress",
            Self::Blocked => "blocked",
            Self::Done => "done",
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChecklistItem {
    pub id: String,
    pub text: String,
    pub status: ChecklistStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub updated_at: String,
    pub removed: bool,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TaskChecklist {
    pub revision: u64,
    pub items: Vec<ChecklistItem>,
}

fn invalid(msg: impl Into<String>) -> StoreError {
    StoreError::InvalidInput(msg.into())
}
fn clean(text: &str, field: &str, max: usize) -> Result<String, StoreError> {
    let value = text.trim();
    if value.is_empty() || value.chars().count() > max {
        return Err(invalid(format!("{field} must be 1–{max} characters")));
    }
    Ok(value.to_owned())
}
fn new_item(text: String, now: &str) -> ChecklistItem {
    ChecklistItem {
        id: uuid::Uuid::new_v4().to_string(),
        text,
        status: ChecklistStatus::Pending,
        note: None,
        updated_at: now.into(),
        removed: false,
    }
}
impl TaskChecklist {
    pub fn untouched(&self) -> bool {
        self.revision == 0
    }
    pub fn new(lines: &[String], now: &str) -> Result<Self, StoreError> {
        if lines.len() > MAX_ITEMS {
            return Err(invalid(format!("at most {MAX_ITEMS} checklist items")));
        }
        let mut out = Self::default();
        for line in lines {
            let text = clean(line, "checklist item", MAX_TEXT)?;
            if out.items.iter().any(|i| i.text == text) {
                return Err(invalid("duplicate checklist item"));
            }
            out.items.push(new_item(text, now));
        }
        if !out.items.is_empty() {
            out.revision = 1;
        }
        Ok(out)
    }
    pub fn brief(&self) -> String {
        if self.untouched() {
            return String::new();
        }
        let rows = self
            .items
            .iter()
            .filter(|i| !i.removed)
            .take(12)
            .map(|i| {
                format!(
                    "{} [{}] {}",
                    i.id,
                    i.status.as_str(),
                    i.text.chars().take(140).collect::<String>()
                )
            })
            .collect::<Vec<_>>();
        let count = self.items.iter().filter(|i| !i.removed).count();
        let more = if count > rows.len() {
            format!("\n{} more in task.checklist", count - rows.len())
        } else {
            String::new()
        };
        format!(
            "Checklist v{} ({} active):\n{}{}",
            self.revision,
            count,
            rows.join("\n"),
            more
        )
    }
    pub fn check_completion(&self, expected: Option<u64>) -> Result<(), StoreError> {
        if self.untouched() {
            return Ok(());
        }
        let remaining = self
            .items
            .iter()
            .filter(|i| !i.removed && i.status != ChecklistStatus::Done)
            .map(|i| format!("{}: {} ({})", i.id, i.text, i.status.as_str()))
            .collect::<Vec<_>>();
        if expected != Some(self.revision) || !remaining.is_empty() {
            let details = if remaining.is_empty() {
                String::new()
            } else {
                format!(
                    " Still open: {}.",
                    remaining
                        .iter()
                        .take(5)
                        .cloned()
                        .collect::<Vec<_>>()
                        .join("; ")
                )
            };
            return Err(StoreError::ChecklistConflict(format!(
                "Checklist v{}: read task.checklist, complete its required items, and report with checklist_revision={}.{}",
                self.revision, self.revision, details
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Actor<'a> {
    Desk(&'a str),
    Session(&'a str),
}
impl<'a> Actor<'a> {
    fn identity(self) -> (&'static str, &'a str) {
        match self {
            Self::Desk(id) => ("agent", id),
            Self::Session(id) => ("session", id),
        }
    }
    fn allowed(self, conn: &rusqlite::Connection, task: &Task) -> rusqlite::Result<bool> {
        Ok(match self {
            Self::Desk(id) => task.created_by_kind == "agent" && task.created_by_id == id,
            Self::Session(id) => responsible_session_on(conn, &task.id)?
                .is_some_and(|r| r == crate::conversations::canonical_session_id(id)),
        })
    }
}
/// Resolve the current bound worker, not any collaborator or an old target.
/// A parked seat or a partially completed transfer is not a delivery address.
pub(crate) fn responsible_session_on(
    conn: &rusqlite::Connection,
    task_id: &str,
) -> rusqlite::Result<Option<String>> {
    let row: Option<(Option<String>, String)> = conn
        .query_row(
            "SELECT reporting_session,status FROM tasks WHERE id=?1",
            [task_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((bound, status)) = row else {
        return Ok(None);
    };
    if !matches!(status.as_str(), "in_progress" | "in_review" | "blocked") {
        return Ok(None);
    }
    let Some(bound) = bound.filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let canonical = crate::conversations::canonical_session_id(&bound);
    let seat:Option<Option<String>>=conn.query_row("SELECT work_session_id FROM task_agents WHERE task_id=?1 AND removed_at IS NULL AND status='active' ORDER BY added_at,agent_id LIMIT 1",
        [task_id],|r|r.get(0)).optional()?;
    if let Some(Some(holder))=seat.as_ref() {
        if !holder.is_empty() && crate::conversations::canonical_session_id(holder)!=canonical {return Ok(None)}
    } else if seat.is_none() && conn.query_row("SELECT EXISTS(SELECT 1 FROM task_agents WHERE task_id=?1 AND status='parked' AND removed_at IS NULL)",[task_id],|r|r.get::<_,bool>(0))?{return Ok(None)}
    Ok(Some(canonical))
}
pub(crate) enum Change {
    Add(String),
    Edit {
        id: String,
        text: String,
        cosmetic: bool,
    },
    Remove(String),
    Progress {
        id: String,
        status: ChecklistStatus,
        note: Option<String>,
    },
}

fn apply(
    list: &mut TaskChecklist,
    change: Change,
    now: &str,
) -> Result<Option<String>, StoreError> {
    let (id, op) = match change {
        Change::Add(text) => {
            let text = clean(&text, "item", MAX_TEXT)?;
            if list.items.iter().filter(|i| !i.removed).count() >= MAX_ITEMS {
                return Err(invalid("too many active checklist items"));
            }
            // All removals remain in the task activity. Bound the denormalized detail
            // projection without imposing a lifetime limit on desk scope changes.
            if list.items.iter().filter(|i| i.removed).count() > MAX_ITEMS {
                if let Some(pos) = list.items.iter().position(|i| i.removed) {
                    list.items.remove(pos);
                }
            }
            if list.items.iter().any(|i| !i.removed && i.text == text) {
                return Err(invalid("item already exists; read task.checklist"));
            }
            let item = new_item(text, now);
            let delta = format!("Added {}: {}", item.id, item.text);
            list.items.push(item);
            return Ok(Some(delta));
        }
        op @ Change::Edit { .. } | op @ Change::Remove(_) | op @ Change::Progress { .. } => {
            let id = match &op {
                Change::Edit { id, .. } | Change::Progress { id, .. } | Change::Remove(id) => {
                    id.clone()
                }
                _ => unreachable!(),
            };
            (id, op)
        }
    };
    let i = list
        .items
        .iter_mut()
        .find(|i| i.id == id && !i.removed)
        .ok_or_else(|| invalid("no active checklist item with that ID"))?;
    let delta = match op {
        Change::Edit { text, cosmetic, .. } => {
            let text = clean(&text, "item", MAX_TEXT)?;
            if text == i.text {
                return Ok(None);
            }
            let previous = std::mem::replace(&mut i.text, text);
            if !cosmetic {
                i.status = ChecklistStatus::Pending;
                i.note = None;
            }
            format!(
                "Edited {}: {} → {} ({}).",
                i.id,
                previous,
                i.text,
                i.status.as_str()
            )
        }
        Change::Remove(_) => {
            i.removed = true;
            format!("Removed {}: {}", i.id, i.text)
        }
        Change::Progress { status, note, .. } => {
            let note = note
                .as_deref()
                .map(|n| clean(n, "note", MAX_NOTE))
                .transpose()?;
            if i.status == status && (note.is_none() || note == i.note) {
                return Ok(None);
            }
            let from = i.status;
            i.status = status;
            if from != status || note.is_some() {
                i.note = note;
            }
            format!(
                "{}: {} ({} → {})",
                i.id,
                i.text,
                from.as_str(),
                status.as_str()
            )
        }
        _ => unreachable!(),
    };
    i.updated_at = now.into();
    Ok(Some(delta))
}

pub(super) fn seed(
    tx: &rusqlite::Transaction<'_>,
    task: &Task,
    checklist: &TaskChecklist,
) -> rusqlite::Result<()> {
    if !checklist.untouched() {
        let mut state = TaskState::seeded(task);
        state.checklist = checklist.clone();
        write_state(tx, &state)?;
    }
    Ok(())
}

impl Store {
    pub fn task_checklist(&self, id: &str) -> Result<TaskChecklist, StoreError> {
        Ok(self
            .peek_task_state(id)?
            .map(|s| s.checklist)
            .unwrap_or_default())
    }
    pub(crate) fn checklist_call(
        &self,
        id: &str,
        actor: Actor<'_>,
        expected: Option<u64>,
        change: Option<Change>,
        now: &str,
    ) -> Result<(TaskChecklist, Option<CoordinationEvent>), StoreError> {
        self.checklist_call_inner(id, actor, expected, change, None, now)
    }

    /// Only a commitment the creating desk set in this exact task room is
    /// clear enough to add automatically. Never infer this from a shared DM.
    /// Settle that exact event in the same commit as the amendment and notice.
    pub(crate) fn append_overflow_commitment(
        &self,
        task_id: &str,
        desk: &str,
        event_id: &str,
        now: &str,
    ) -> Result<(TaskChecklist, Option<CoordinationEvent>), StoreError> {
        let now = super::desk_inbox::normalize_ts(now)?;
        self.checklist_call_inner(task_id, Actor::Desk(desk), None, None, Some(event_id), &now)
    }

    fn checklist_call_inner(
        &self,
        id: &str,
        actor: Actor<'_>,
        expected: Option<u64>,
        change: Option<Change>,
        overflow_event: Option<&str>,
        now: &str,
    ) -> Result<(TaskChecklist, Option<CoordinationEvent>), StoreError> {
        self.with_connection(|conn|{
            let tx=rusqlite::Transaction::new_unchecked(conn,rusqlite::TransactionBehavior::Immediate)?;
            let Some(mut task)=tx.query_row(&format!("SELECT {TASK_COLUMNS} FROM tasks WHERE id=?1"),[id],task_from_row).optional()? else{return Ok(Err(invalid("unknown task")))};
            if !actor.allowed(&tx,&task)?{return Ok(Err(invalid("checklist is available only to the creating desk and the assigned session")))}
            let mut state=read_state(&tx,id)?.unwrap_or_else(||TaskState::seeded(&task));
            let (expected, change) = if let Some(event_id) = overflow_event {
                let Actor::Desk(desk) = actor else { return Ok(Err(invalid("only the creating desk may route a commitment"))); };
                if !matches!(task.status, TaskStatus::Todo | TaskStatus::InProgress) {
                    return Ok(Err(invalid("task is no longer accepting automatic follow-ups")));
                }
                let commitment: Option<String> = tx.query_row(
                    "SELECT summary FROM desk_inbox WHERE id=?1 AND agent_id=?2 AND kind='self'
                       AND thread_id=?3 AND resolved_at IS NULL
                       AND EXISTS(SELECT 1 FROM task_agents WHERE task_id=?4 AND agent_id=?2
                           AND status='active' AND removed_at IS NULL AND role!='reviewer')",
                    params![event_id,desk,task.thread_id,id], |r| r.get(0),
                ).optional()?;
                let Some(commitment) = commitment else {
                    return Ok(Err(invalid("only your open commitment in this task room can be added automatically")));
                };
                (Some(state.checklist.revision), Some(Change::Add(commitment)))
            } else {
                (expected, change)
            };
            let Some(change)=change else{return Ok(Ok((state.checklist,None)))};
            let desk=matches!(actor,Actor::Desk(_));let progress=matches!(change,Change::Progress{..});
            if desk==progress {return Ok(Err(invalid("only the creating desk changes checklist scope; only the assigned session marks progress")))}
            if task.status.is_terminal()||progress&&!matches!(task.status,TaskStatus::InProgress|TaskStatus::Blocked) {
                return Ok(Err(invalid("task is not open for this checklist change")))
            }
            if expected!=Some(state.checklist.revision){return Ok(Err(StoreError::ChecklistConflict(format!("Checklist changed: current revision is {}. Read task.checklist before retrying.",state.checklist.revision))))}
            let body=match apply(&mut state.checklist,change,now){Ok(Some(b))=>b,Ok(None)=>return Ok(Ok((state.checklist,None))),Err(e)=>return Ok(Err(e))};
            state.checklist.revision+=1;
            let rev=state.checklist.revision;let(kind,by)=actor.identity();
            if task.status==TaskStatus::InReview {
                state.pending_report=None;state.review_started_at.clear();state.review_findings.clear();state.review_nudges=0;state.review_escalated=false;
                state.held_checklist_revision=None;
                task.status=TaskStatus::InProgress;task.reporting_session.get_or_insert_with(||task.session_id.clone());
                task.notifications.retain(|n|n.delivered||!matches!(n.kind.as_str(),"in_review"|"report_superseded"|"review_escalated"|"review_due"));
                tx.execute("UPDATE tasks SET status='in_progress', reporting_session=?2, notifications_json=?3 WHERE id=?1",params![id,task.reporting_session,serde_json::to_string(&task.notifications).expect("serializable markers")])?;
                tx.execute("INSERT INTO task_transitions(task_id,from_status,to_status,actor,at) VALUES(?1,'in_review','in_progress',?2,?3)",params![id,by,now])?;
            }
            state.updated_at=now.into();write_state(&tx,&state)?;
            tx.execute("UPDATE tasks SET updated_at=?2,last_progress_at=CASE WHEN status='in_progress' THEN ?2 ELSE last_progress_at END WHERE id=?1",params![id,now])?;
            let event=super::events::append_event_tx(&tx,&CoordinationEvent{
                event_id:uuid::Uuid::new_v4().to_string(),thread_id:task.thread_id.clone(),partition_key:format!("thread:{}",task.thread_id),sequence:0,
                event_type:"task.checklist_updated".into(),actor_kind:kind.into(),actor_id:by.into(),payload_version:1,
                payload:json!({"body":body,"task_id":id,"checklist_revision":rev}),causation_id:None,correlation_id:Some(id.into()),
                idempotency_key:format!("checklist:{id}:{rev}"),created_at:now.into(),
            })?;
            if desk{super::checklist_notice::enqueue_change(&tx,&task,rev,&body,now)?;}
            if let Some(event_id) = overflow_event {
                tx.execute(
                    "UPDATE desk_inbox SET resolved_at=?3, resolution='ack', updated_at=?3,
                       settled_via='task_checklist', settled_link=?4 WHERE id=?1 AND agent_id=?2",
                    params![event_id,by,now,format!("task:{id}")],
                )?;
            }
            tx.commit()?;Ok(Ok((state.checklist,Some(event))))
        })?
    }
}
