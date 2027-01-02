//! Dotted task.checklist is one tool with two disjoint capabilities.
//! Derive the seat from runtime context, never caller-provided identity.
use crate::{
    coordination::checklist::{Actor, Change, ChecklistStatus},
    llm::NativeToolDefinition,
    tools::{Tool, ToolContext, ToolError, ToolResult},
};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Value, json};

pub(crate) fn is_creator_desk(ctx: &ToolContext, desk: &str) -> bool {
    ctx.lane_origin().is_none()
        && !ctx.is_lead()
        && ctx.durable_session_id().is_some_and(|s| {
            crate::session::is_inbox_session_id(s) && s.strip_prefix("inbox-") == Some(desk)
        })
        && ctx.agent_id().is_none_or(|id| id == desk)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Args {
    task_id: String,
    #[serde(default)]
    action: Action,
    expected_revision: Option<u64>,
    item_id: Option<String>,
    text: Option<String>,
    status: Option<ChecklistStatus>,
    note: Option<String>,
    #[serde(default)]
    cosmetic: bool,
}
#[derive(Deserialize, Default)]
#[serde(rename_all = "snake_case")]
enum Action {
    #[default]
    Read,
    Add,
    Edit,
    Remove,
    Progress,
}
pub struct TaskChecklistTool;
#[async_trait]
impl Tool for TaskChecklistTool {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition{
        name:"task_checklist".into(),description:"Read task outcomes; the creating desk adds/edits/removes scope and the bound session marks progress. Mutations need the revision read; edit reopens unless cosmetic. The user reads steps and notes, so write them as you'd say them in chat; a blocked note says what is needed.".into(),
        input_schema:json!({"type":"object","additionalProperties":false,"required":["task_id"],"properties":{
            "task_id":{"type":"string"},"action":{"type":"string","enum":["read","add","edit","remove","progress"]},"expected_revision":{"type":"integer","minimum":0},
            "item_id":{"type":"string"},"text":{"type":"string"},"cosmetic":{"type":"boolean"},"status":{"type":"string","enum":["in_progress","blocked","done"]},"note":{"type":"string"}
        }})
    }
    }
    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: Args = serde_json::from_value(arguments)?;
        let sid = ctx
            .durable_session_id()
            .ok_or_else(|| ToolError::msg("checklists require a durable desk or work session"))?;
        if ctx.lane_origin().is_some()
            || crate::session::is_lane_session_id(sid)
            || ctx.is_lead()
            || crate::lead::is_session_id(sid)
        {
            return Err(ToolError::msg(
                "checklists belong to the creating desk and its assigned work session",
            ));
        }
        let actor = if let Some(desk) = sid.strip_prefix("inbox-") {
            if !is_creator_desk(ctx, desk) {
                return Err(ToolError::msg("desk identity mismatch"));
            }
            Actor::Desk(desk)
        } else {
            Actor::Session(sid)
        };
        let item = || {
            args.item_id
                .clone()
                .ok_or_else(|| ToolError::msg("item_id required"))
        };
        let text = || {
            args.text
                .clone()
                .ok_or_else(|| ToolError::msg("item text required"))
        };
        let change = match args.action {
            Action::Read => None,
            Action::Add => Some(Change::Add(text()?)),
            Action::Edit => Some(Change::Edit {
                id: item()?,
                text: text()?,
                cosmetic: args.cosmetic,
            }),
            Action::Remove => Some(Change::Remove(item()?)),
            Action::Progress => {
                let status = args
                    .status
                    .ok_or_else(|| ToolError::msg("status required"))?;
                if status == ChecklistStatus::Pending {
                    return Err(ToolError::msg("use in_progress, blocked, or done"));
                }
                Some(Change::Progress {
                    id: item()?,
                    status,
                    note: args.note,
                })
            }
        };
        let db = ctx.store().map_err(|error| {
            ToolError::actionable(crate::actionable::store_error(
                error,
                "open store for task checklist",
                Some(json!({"task_id": args.task_id})),
            ))
        })?;
        let task_id = args.task_id.trim().trim_start_matches("task:").to_string();
        let (list, event) = db
            .checklist_call(
                &task_id,
                actor,
                args.expected_revision,
                change,
                &chrono::Utc::now().to_rfc3339(),
            )
            .map_err(|error| {
                ToolError::actionable(crate::actionable::store_error(
                    error,
                    "task checklist mutation",
                    Some(json!({"task_id": task_id, "expected_revision": args.expected_revision})),
                ))
            })?;
        if let Some(event) = event {
            crate::session::emit_device_event(json!({"kind":"coordination_event","event":event}));
        }
        Ok(ToolResult::success(json!({"checklist":list})))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::{Task, TaskStatus};
    use crate::store::Store;
    fn seeded(path: &std::path::Path) -> Store {
        let store = Store::open(path).unwrap();
        let mut task = Task::filed_by_human(
            "ticket".into(),
            "Package".into(),
            "Deliver.".into(),
            "work".into(),
            0,
            "t0".into(),
        );
        task.created_by_kind = "agent".into();
        task.created_by_id = "maker".into();
        task.reporting_session = Some("work".into());
        task.status = TaskStatus::InProgress;
        store
            .create_task_with_contract(
                &task,
                &[],
                &crate::coordination::checklist::TaskChecklist::new(
                    &["Build artifact".into()],
                    "t0",
                )
                .unwrap(),
            )
            .unwrap();
        store
    }
    #[tokio::test]
    async fn desk_controls_scope_assigned_session_controls_progress_across_restart() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("snippet.db");
        let store = seeded(&path);
        let ctx = |sid: &str, who: &str| {
            ToolContext::new(temp.path())
                .unwrap()
                .with_durable_session_id(sid)
                .with_agent_id(who)
                .with_store_path(&path)
        };
        let desk = ctx("inbox-maker", "maker");
        let other = ctx("inbox-other", "other");
        let work = ctx("work.json", "maker");
        let tool = TaskChecklistTool;
        let id = store.task_checklist("ticket").unwrap().items[0].id.clone();
        let progress = json!({"task_id":"ticket","action":"progress","expected_revision":1,"item_id":id,"status":"done","note":"artifact attached"});
        assert!(tool.execute(&desk, progress.clone()).await.is_err());
        assert!(
            tool.execute(&ctx("elsewhere", "maker"), progress.clone())
                .await
                .is_err()
        );
        tool.execute(&work, progress).await.unwrap();
        let edit = json!({"task_id":"ticket","action":"edit","expected_revision":2,"item_id":id,"text":"Build the signed artifact"});
        assert!(tool.execute(&work, edit.clone()).await.is_err());
        assert!(tool.execute(&other, edit.clone()).await.is_err());
        assert!(
            tool.execute(&ctx("inbox-other", "maker"), edit.clone())
                .await
                .is_err()
        );
        tool.execute(&desk, edit.clone()).await.unwrap();
        assert!(
            tool.execute(&desk, edit).await.is_err(),
            "a retry never adds a duplicate revision/wake"
        );
        let again = Store::open(&path).unwrap();
        let list = again.task_checklist("ticket").unwrap();
        assert_eq!(list.revision, 3);
        assert_eq!(list.items[0].id, id);
        assert_eq!(list.items[0].status, ChecklistStatus::Pending);
        assert!(list.items[0].note.is_none());
        tool.execute(&work,json!({"task_id":"ticket","action":"progress","expected_revision":3,"item_id":id,"status":"done"})).await.unwrap();
        tool.execute(&desk,json!({"task_id":"ticket","action":"edit","expected_revision":4,"item_id":id,"text":"Build signed artifact","cosmetic":true})).await.unwrap();
        assert_eq!(
            again.task_checklist("ticket").unwrap().items[0].status,
            ChecklistStatus::Done
        );
        tool.execute(
            &desk,
            json!({"task_id":"ticket","action":"remove","expected_revision":5,"item_id":id}),
        )
        .await
        .unwrap();
        let list = again.task_checklist("ticket").unwrap();
        assert!(list.items[0].removed);
        assert_eq!(list.items[0].id, id);
        assert!(list.check_completion(Some(6)).is_ok());
        assert!(list.check_completion(Some(5)).is_err());
        let count = again
            .with_connection(|c| {
                c.query_row(
                    "SELECT count(*) FROM board_events WHERE event_type='task.checklist_updated'",
                    [],
                    |r| r.get::<_, i64>(0),
                )
            })
            .unwrap();
        assert_eq!(count, 5, "actual changes only");
    }
    #[test]
    fn concurrent_desk_writes_have_one_winner_and_preserve_the_contract() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("snippet.db");
        let a = seeded(&path);
        let b = Store::open(&path).unwrap();
        let gate = std::sync::Arc::new(std::sync::Barrier::new(2));
        let jobs = [a, b]
            .into_iter()
            .enumerate()
            .map(|(n, db)| {
                let gate = gate.clone();
                std::thread::spawn(move || {
                    gate.wait();
                    db.checklist_call(
                        "ticket",
                        Actor::Desk("maker"),
                        Some(1),
                        Some(Change::Add(format!("extra {n}"))),
                        "now",
                    )
                    .is_ok()
                })
            })
            .collect::<Vec<_>>();
        let wins = jobs
            .into_iter()
            .map(|j| j.join().unwrap())
            .filter(|v| *v)
            .count();
        assert_eq!(wins, 1);
        let db = Store::open(&path).unwrap();
        assert_eq!(db.task_checklist("ticket").unwrap().items.len(), 2);
    }
}
