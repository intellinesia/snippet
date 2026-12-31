use crate::{
    store::Store,
    tools::{ToolContext, ToolError, ToolResult},
};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};

tokio::task_local! {pub static REVIEW: i64;}
fn err(e: crate::store::StoreError) -> ToolError {
    ToolError::msg(e.to_string())
}
fn desk(ctx: &ToolContext) -> Option<&str> {
    let agent = ctx.agent_id()?;
    (ctx.lane_origin().is_none()
        && ctx.durable_session_id()? == crate::session::inbox_session_id(agent))
    .then_some(agent)
}
// The daemon source, never model text, opens a review turn.
pub fn accept(ctx: &ToolContext, text: &str, source: Option<&crate::harness::DecisionSource>) {
    let Some(agent) = desk(ctx) else { return };
    let id = source
        .filter(|s| s.via == "self_review" && s.by == "daemon")
        .and_then(|_| crate::envelope::attr(text, "review_id"))
        .and_then(|s| s.parse::<i64>().ok());
    if let Err(e)=ctx.store().and_then(|db|db.with_connection(|c|c.execute("UPDATE agent_reflections SET active_review=?2 WHERE agent_id=?1 AND (?2 IS NULL OR last_at=?2) AND active_review IS NOT ?2",params![agent,id]))) {eprintln!("[review] accept {agent}: {e}")}
}
pub fn active(ctx: &ToolContext) -> Result<Option<(Store, &str, i64)>, ToolError> {
    let Some(agent) = desk(ctx) else {
        return Ok(None);
    };
    let db = ctx.store().map_err(err)?;
    let id=db.with_connection(|c|c.query_row("SELECT active_review FROM agent_reflections WHERE agent_id=?1 AND active_review IS NOT NULL",[agent],|r|r.get(0)).optional()).map_err(err)?;
    Ok(id.map(|id| (db, agent, id)))
}
pub fn reserve(db: &Store, agent: &str, id: i64, name: &str, a: &Value) -> Result<(), String> {
    let text = |key: &str| a[key].as_str().unwrap_or_default().trim();
    let (field, limit) = match name {
        "send_agent_message" => {
            if text("urgency") == "urgent"
                || text("kind") == "interrupt"
                || !text("reaction").is_empty()
            {
                return Err("No urgent messages or reactions during review".into());
            }
            match crate::coordination_tools::bare_address(text("to")) {
                "human" | "local" => {
                    if !matches!(text("kind"), "question" | "blocker") {
                        return Err("Only a question or blocker may reach the user; put it in the plan instead".into());
                    }
                    let n=db.with_connection(|c|c.execute("UPDATE agent_reflections SET review_human_day=date('now') WHERE agent_id=?1 AND active_review=?2 AND review_human_day IS NOT date('now')",params![agent,id])).map_err(|e|e.to_string())?;
                    return if n == 1 {
                        Ok(())
                    } else {
                        Err("One user message per day; put it in the plan instead".into())
                    };
                }
                to if to.starts_with("session:") => {
                    if crate::coordination::origin::managing_desk(db, to[8..].trim()).as_deref()
                        != Some(agent)
                    {
                        return Err("Only steer sessions you manage".into());
                    }
                    return Ok(());
                }
                to if to.contains(':') => return Err("Use an agent or a managed session".into()),
                _ => ("review_peer", 3),
            }
        }
        "steer_session" => {
            // Only the recovery route. In particular, a review cannot change a
            // profile alone, hand off work, or grant additional shell authority.
            if a.as_object().is_some_and(|o| o.len() == 4)
                && a["resume"].as_bool() == Some(true)
                && ["session_id", "profile", "recovery_event"]
                    .iter()
                    .all(|key| !text(key).is_empty())
            {
                return Ok(());
            }
            return Err(
                "Review can only resume existing work with profile and one related re event".into(),
            );
        }
        "desk_event_ack" => {
            for event in crate::coordination_tools::parse_event_ids(
                a.get("ids").or_else(|| a.get("id")).unwrap_or(&Value::Null),
            ) {
                settlement_target(db, agent, &event)?;
            }
            return Ok(());
        }
        "desk_event_defer" => {
            // At the ordinary desk cap, defer can start new work through the
            // overflow policy. A review may only do an ordinary scoped defer.
            if db.desk_cap_pressure(agent).map_err(|e| e.to_string())? {
                return Err("Review cannot defer through desk overflow".into());
            }
            return Ok(());
        }
        "file_follow_up_task" => ("review_files", 2),
        "schedule_wake"
            if a["in_seconds"].is_null() && a["in_minutes"].is_null() && a["cancel"].is_null() =>
        {
            return Ok(());
        }
        "loose_track"
            if !text("review_id").is_empty()
                || (text("check_in").is_empty() == text("deadline_at").is_empty()) =>
        {
            return Err("Review follow-ups need either deadline_at or check_in".into());
        }
        "schedule_wake" | "loose_track" => ("review_chases", 3),
        "progress_report"
        | "bash"
        | "change_files"
        | "view_image"
        | "view_task_board"
        | "desk_guide"
        | "loose_list"
        | "desk_event_list"
        | "web_search"
        | "web_read"
        | "desk_questions"
        | "withdraw_desk_question"
        | "desk_event_noop"
        | "context_limit" => return Ok(()),
        n if n.starts_with("read_") || n.starts_with("list_") || n.starts_with("inspect_") => {
            return Ok(());
        }
        _ => return Err("A review plans and steers only; put work in the plan instead".into()),
    };
    let n=db.with_connection(|c|c.execute(&format!("UPDATE agent_reflections SET {field}={field}+1 WHERE agent_id=?1 AND active_review=?2 AND {field}<?3"),params![agent,id,limit])).map_err(|e|e.to_string())?;
    if n == 1 {
        Ok(())
    } else {
        Err(format!(
            "Review limit ({limit}) reached; put it in the plan instead"
        ))
    }
}
// An ack finishes the question/approval fallback. Review may quietly noop
// these events, but must never ack them as if a human reply had been routed.
pub(crate) fn settlement_target(db: &Store, agent: &str, event: &str) -> Result<(), String> {
    let row = db.get_desk_event(agent, event).map_err(|e| e.to_string())?;
    if row.is_some_and(|e| crate::coordination::desk_inbox::is_relay_kind(&e.kind)) {
        return Err("Review cannot acknowledge a pending question or approval; use noop to leave its fallback intact".into());
    }
    Ok(())
}

pub fn plan(ctx: &ToolContext, id: i64, summary: &str) -> Result<ToolResult, ToolError> {
    let agent = desk(ctx).ok_or_else(|| ToolError::msg("desk only"))?;
    let summary = summary.trim();
    if !summary.starts_with("plan:")
        || summary[5..].trim().is_empty()
        || summary.len() > 400
        || summary.contains('\n')
    {
        return Err(ToolError::msg("Use one short plan: line up to 400 bytes"));
    }
    let entry = ctx.store().map_err(err)?.with_connection(|c| {
        let tx = c.unchecked_transaction()?;
        let entry: i64 = tx.query_row(
            "INSERT INTO agent_board(agent_id,kind,session_id,summary,created_at,source)
             VALUES (?1,'plan',?2,?3,?4,'self_review') RETURNING id",
            params![agent,ctx.durable_session_id(),summary,chrono::Utc::now().to_rfc3339()],
            |r| r.get(0),
        )?;
        if tx.execute(
            "UPDATE agent_reflections SET last_plan_board_id=?3 WHERE agent_id=?1 AND active_review=?2",
            params![agent,id,entry],
        )? != 1 { return Err(rusqlite::Error::QueryReturnedNoRows); }
        tx.commit()?;
        Ok(entry)
    }).map_err(err)?;
    Ok(ToolResult::success(
        json!({"board_entry":entry,"agent":agent}),
    ))
}
pub fn source() -> Option<&'static str> {
    REVIEW.try_with(|_| "self_review").ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn only_daemon_review_turns_can_plan_and_spend_durable_limits() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = ToolContext::new(dir.path())
            .unwrap()
            .with_store_path(dir.path().join("db"))
            .with_durable_session_id("inbox-a")
            .with_agent_id("a");
        let db = ctx.store().unwrap();
        db.with_connection(|c| {
            c.execute_batch("INSERT INTO agent_reflections(agent_id,last_at) VALUES('a',100)")
        })
        .unwrap();
        let text = r#"<review review_id="100" source="self_review"></review>"#;
        accept(&ctx, text, None);
        assert!(active(&ctx).unwrap().is_none());
        let source = crate::harness::DecisionSource {
            by: "daemon".into(),
            via: "self_review".into(),
            human_direction: None,
            request_id: None,
            receipt: None,
        };
        accept(&ctx, text, Some(&source));
        let mut tools = crate::session::coordination_tool_registry(None);
        tools.insert(crate::coordination_tools::ProgressReportTool);
        assert!(tools.execute(&ctx, "start_task", json!({})).await.is_err());
        let result = tools
            .execute(
                &ctx,
                "progress_report",
                json!({"summary":"plan: check build"}),
            )
            .await
            .unwrap();
        assert_eq!(result.value["source"], "self_review");
        let mark = db.reflection_mark("a").unwrap().unwrap();
        assert_eq!(
            db.review_input("a", &mark, 200)
                .unwrap()
                .last_plan
                .unwrap()
                .summary,
            "plan: check build"
        );
        let wake = tools
            .execute(
                &ctx,
                "schedule_wake",
                json!({"in_minutes":20,"note":"check"}),
            )
            .await
            .unwrap();
        let id = wake.value["data"]["id"].as_str().unwrap();
        assert_eq!(
            db.with_connection(|c| c.query_row(
                "SELECT source FROM wakes WHERE id=?1",
                [id],
                |r| r.get::<_, String>(0)
            ))
            .unwrap(),
            "self_review"
        );
        let send = |a| reserve(&db, "a", 100, "send_agent_message", &a);
        assert!(send(json!({"to":"human","kind":"note"})).is_err());
        assert!(send(json!({"to":"peer","urgency":"urgent"})).is_err());
        send(json!({"to":"human:local","kind":"question"})).unwrap();
        for _ in 0..3 {
            send(json!({"to":"peer"})).unwrap();
        }
        for schedule in [json!({"deadline_at":"later"}), json!({"check_in":"later"})] {
            reserve(&db, "a", 100, "loose_track", &schedule).unwrap();
            reserve(&db, "a", 100, "file_follow_up_task", &json!({})).unwrap();
        }
        let reopened = Store::open(dir.path().join("db")).unwrap();
        for (name, args) in [
            ("send_agent_message", json!({"to":"local","kind":"blocker"})),
            ("send_agent_message", json!({"to":"peer"})),
            ("file_follow_up_task", json!({})),
            ("schedule_wake", json!({"in_minutes":2})),
        ] {
            assert!(reserve(&reopened, "a", 100, name, &args).is_err());
        }
        db.with_connection(|c| {
            c.execute_batch(
                "INSERT INTO sessions(id,workspace_key,workspace,status,created_at,updated_at)
             VALUES('inbox-a','wk','/tmp','running','t','t');
             UPDATE sessions SET status='idle' WHERE id='inbox-a';",
            )
        })
        .unwrap();
        assert!(active(&ctx).unwrap().is_none());
        accept(&ctx, text, Some(&source));
        accept(&ctx, "ordinary", None);
        assert!(active(&ctx).unwrap().is_none());
        assert!(
            tools
                .execute(&ctx, "progress_report", json!({"summary":"plan: nope"}))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn review_registry_reads_resumes_and_settles_only_within_scope() {
        use crate::coordination::desk_inbox::NewDeskEvent;
        let dir = tempfile::tempdir().unwrap();
        let ctx = ToolContext::new(dir.path())
            .unwrap()
            .with_store_path(dir.path().join("db"))
            .with_durable_session_id("inbox-review-scout")
            .with_agent_id("review-scout");
        let db = ctx.store().unwrap();
        db.with_connection(|c| {
            c.execute_batch(
                "INSERT INTO agent_reflections(agent_id,last_at) VALUES('review-scout',100)",
            )
        })
        .unwrap();
        let source = crate::harness::DecisionSource {
            by: "daemon".into(),
            via: "self_review".into(),
            human_direction: None,
            request_id: None,
            receipt: None,
        };
        accept(&ctx, r#"<review review_id="100"/>"#, Some(&source));
        let tools = crate::session::coordination_tool_registry(None);
        // Each read is a real registry execution; there is no review read quota.
        for _ in 0..11 {
            assert!(
                tools
                    .execute(&ctx, "desk_questions", json!({}))
                    .await
                    .is_ok()
            );
        }
        let enqueue = |agent: &str, kind: &str| {
            db.enqueue_desk_event(
                &NewDeskEvent {
                    agent_id: agent.into(),
                    kind: kind.into(),
                    summary: "review event".into(),
                    wake: true,
                    ..Default::default()
                },
                "2026-12-20T10:00:00Z",
            )
            .unwrap()
            .id
        };
        let owned = enqueue("review-scout", "task_report");
        let other = enqueue("review-peer", "task_report");
        let relay = enqueue("review-scout", "approval");
        let later = enqueue("review-scout", "self");
        assert!(
            tools
                .execute(&ctx, "desk_event_defer", json!({"id":later,"in_minutes":5}))
                .await
                .is_ok()
        );
        assert!(
            db.get_desk_event("review-scout", &later)
                .unwrap()
                .unwrap()
                .resolved_at
                .is_none()
        );
        assert!(
            tools
                .execute(&ctx, "desk_event_ack", json!({"ids":[owned,other]}))
                .await
                .is_ok()
        );
        assert!(
            db.get_desk_event("review-scout", &owned)
                .unwrap()
                .unwrap()
                .resolved_at
                .is_some()
        );
        assert!(
            db.get_desk_event("review-peer", &other)
                .unwrap()
                .unwrap()
                .resolved_at
                .is_none()
        );
        assert!(
            tools
                .execute(&ctx, "desk_event_ack", json!({"id":relay}))
                .await
                .is_err()
        );
        assert!(
            db.get_desk_event("review-scout", &relay)
                .unwrap()
                .unwrap()
                .resolved_at
                .is_none()
        );
        assert!(
            tools
                .execute(&ctx, "desk_event_noop", json!({"id":relay}))
                .await
                .is_ok()
        );
        assert!(
            tools
                .execute(
                    &ctx,
                    "withdraw_desk_question",
                    json!({
                        "id":"unknown","evidence":"message:nope","quote":"no","reason":"not needed"
                    })
                )
                .await
                .is_err()
        );

        let ask = |agent: &str, key: &str| {
            db.send_direct_message_typed(
                ("agent", agent),
                ("human", crate::coordination::LOCAL_HUMAN_ID),
                "Which format should I use?",
                key,
                "2026-12-20T10:01:00Z",
                None,
                None,
                None,
                serde_json::Map::from_iter([("kind".into(), json!("question"))]),
            )
            .unwrap()
        };
        let obsolete = ask("review-scout", "format-ask");
        let unrelated = ask("review-peer", "other-desk-ask");
        let correction = db
            .send_direct_message_typed(
                ("human", crate::coordination::LOCAL_HUMAN_ID),
                ("agent", "review-scout"),
                "We no longer need a video.",
                "format-correction",
                "2026-12-20T10:02:00Z",
                None,
                None,
                None,
                Default::default(),
            )
            .unwrap();
        let close_args = |id: &str| {
            json!({
                "id":id, "evidence":format!("message:{}", correction.event_id),
                "quote":"We no longer need a video.", "reason":"The video was dropped."
            })
        };
        assert!(
            tools
                .execute(
                    &ctx,
                    "withdraw_desk_question",
                    close_args(&unrelated.event_id)
                )
                .await
                .is_err()
        );
        let result = tools
            .execute(
                &ctx,
                "withdraw_desk_question",
                close_args(&obsolete.event_id),
            )
            .await
            .unwrap();
        assert_eq!(result.value["data"]["status"], "withdrawn");
        assert!(
            db.latest_open_desk_question("review-scout")
                .unwrap()
                .is_none()
        );
        assert!(
            db.latest_open_desk_question("review-peer")
                .unwrap()
                .is_some()
        );

        let args = json!({"session_id":"other-session","resume":true,"profile":"some-profile","recovery_event":owned});
        let within_review = tools
            .execute(&ctx, "steer_session", args.clone())
            .await
            .unwrap_err();
        assert!(within_review.to_string().contains("unknown session"));
        for (key, value) in [
            ("resume", json!(false)),
            ("recovery_event", json!("")),
            ("to_agent", json!("other")),
            ("tool_mode", json!("direct")),
            ("allow_next_shell", json!("ls")),
        ] {
            let mut invalid = args.clone();
            invalid[key] = value;
            let err = tools
                .execute(&ctx, "steer_session", invalid)
                .await
                .unwrap_err();
            assert!(
                err.to_string()
                    .contains("Review can only resume existing work")
            );
        }
    }
}
