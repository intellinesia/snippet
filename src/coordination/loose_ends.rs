use super::{Store, StoreError};
use chrono::{DateTime, Duration};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use uuid::Uuid;

const STATES: &[&str] = &["open", "tasked", "asked", "done", "dropped", "dormant"];
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenThread {
    pub id: String,
    pub owner: String,
    pub title: String,
    pub origin_message: Option<String>,
    pub thread_id: Option<String>,
    pub state: String,
    pub next_check_at: String,
    pub checks: u32,
    pub chases: u32,
    pub task_id: Option<String>,
    pub version: i64,
    pub cycle: i64,
    pub phase: String,
    pub snoozes: u32,
    pub check_event: Option<String>,
    pub check_inbox_id: Option<String>,
    pub check_version: Option<i64>,
    pub asked_message: Option<String>,
    pub chase_due_at: Option<String>,
    pub action_requested: bool,
    pub settled_via: Option<String>,
    pub settled_link: Option<String>,
    pub completion_note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenThreadPage {
    pub items: Vec<OpenThread>,
    pub next_cursor: Option<String>,
}
pub(crate) fn norm(ts: &str) -> Result<String, StoreError> {
    DateTime::parse_from_rfc3339(ts.trim())
        .map(|v| {
            v.to_utc()
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        })
        .map_err(|_| StoreError::InvalidInput("timestamp must be RFC3339".into()))
}
fn row(r: &rusqlite::Row<'_>) -> rusqlite::Result<OpenThread> {
    Ok(OpenThread {
        id: r.get(0)?,
        owner: r.get(1)?,
        title: r.get(2)?,
        origin_message: r.get(3)?,
        thread_id: r.get(4)?,
        state: r.get(5)?,
        next_check_at: r.get(6)?,
        checks: r.get(7)?,
        chases: r.get(8)?,
        task_id: r.get(9)?,
        version: r.get(10)?,
        cycle: r.get(11)?,
        phase: r.get(12)?,
        snoozes: r.get(13)?,
        check_event: r.get(14)?,
        check_inbox_id: r.get(15)?,
        check_version: r.get(16)?,
        asked_message: r.get(17)?,
        chase_due_at: r.get(18)?,
        action_requested: r.get::<_, i64>(19)? != 0,
        settled_via: r.get(20)?,
        settled_link: r.get(21)?,
        completion_note: r.get(22)?,
    })
}
const SELECT: &str = "SELECT id,owner,title,origin_message,thread_id,state,next_check_at,checks,chases,task_id,version,cycle,phase,snoozes,check_event,check_inbox_id,check_version,asked_message,chase_due_at,action_requested,settled_via,settled_link,completion_note FROM open_threads";

fn retire_open_thread_check_tx(
    tx: &rusqlite::Transaction<'_>,
    item: &OpenThread,
    now: &str,
) -> rusqlite::Result<()> {
    if let Some(row_id) = item.check_inbox_id.as_deref() {
        tx.execute(
            "UPDATE desk_inbox SET resolved_at=?2,resolution='superseded',updated_at=?2 WHERE id=?1 AND resolved_at IS NULL",
            params![row_id, now],
        )?;
    }
    Ok(())
}

fn insert_open_thread_note_tx(
    tx: &rusqlite::Transaction<'_>,
    item: &OpenThread,
    source_suffix: &str,
    summary: String,
    now: &str,
) -> rusqlite::Result<()> {
    let inbox_id = format!("de-{}", Uuid::new_v4());
    let source = format!("loose-note:{}:{source_suffix}", item.id);
    let payload = serde_json::json!({"open_thread_id": item.id, "cycle": item.cycle});
    tx.execute(
        "INSERT INTO desk_inbox(id,agent_id,kind,thread_id,reply_thread,source_ref,priority,is_mention,summary,payload_json,deadline_at,wake,created_at,updated_at,attempts) VALUES(?1,?2,'loose_end_note',?3,?3,?4,0,0,?5,?6,NULL,0,?7,?7,0)",
        params![inbox_id, item.owner, item.thread_id, source, summary, payload.to_string(), now],
    )?;
    Ok(())
}

impl Store {
    pub fn track_open_thread(
        &self,
        owner: &str,
        title: &str,
        detail: Option<&str>,
        origin: Option<&str>,
        thread: Option<&str>,
        now: &str,
        key: &str,
    ) -> Result<OpenThread, StoreError> {
        self.track_open_thread_with_check(owner, title, detail, origin, thread, now, key, None)
    }

    pub fn track_open_thread_with_check(
        &self,
        owner: &str,
        title: &str,
        detail: Option<&str>,
        origin: Option<&str>,
        thread: Option<&str>,
        now: &str,
        key: &str,
        check_in: Option<&str>,
    ) -> Result<OpenThread, StoreError> {
        let now = norm(now)?;
        let check_in = check_in.map(norm).transpose()?;
        if title.trim().is_empty() || owner.trim().is_empty() || key.trim().is_empty() {
            return Err(StoreError::InvalidInput(
                "owner, title and request_key are required".into(),
            ));
        }
        let id = format!("le-{}", Uuid::new_v4());
        let default_due = norm(
            &(DateTime::parse_from_rfc3339(&now).unwrap().to_utc() + Duration::hours(24))
                .to_rfc3339(),
        )?;
        self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let payload_hash = format!(
                "{:x}",
                sha2::Sha256::digest(
                    format!(
                        "{}\0{}\0{}\0{}",
                        title.trim(),
                        detail.unwrap_or(""),
                        origin.unwrap_or(""),
                        check_in.as_deref().unwrap_or("")
                    )
                    .as_bytes(),
                )
            );
            let replay: Option<(String, String, String, Option<String>)> = tx
                .query_row(
                    "SELECT item_id,actor,action,payload_hash FROM loose_changes WHERE request_key=?1",
                    [key],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()?;
            if let Some((existing, actor, action, saved_hash)) = replay {
                let item: OpenThread =
                    tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [existing], row)?;
                if actor == owner
                    && item.owner == owner
                    && action == "track"
                    && saved_hash.as_deref() == Some(payload_hash.as_str())
                {
                    tx.commit()?;
                    return Ok(item);
                }
                return Err(rusqlite::Error::InvalidQuery);
            }
            if let Some(origin) = origin {
                let old: Option<OpenThread> = tx
                    .query_row(&format!("{SELECT} WHERE origin_message=?1 AND kind='thread'"), [origin], row)
                    .optional()?;
                if let Some(item) = old {
                    if item.owner == owner {
                        tx.commit()?;
                        return Ok(item);
                    }
                    return Err(rusqlite::Error::InvalidQuery);
                }
            }
            if let Some(due) = check_in.as_deref() {
                if due <= now.as_str() {
                    return Err(rusqlite::Error::InvalidQuery);
                }
            }
            let due = check_in.clone().unwrap_or(default_due);
            let initial_snoozes = i64::from(check_in.is_some());
            tx.execute(
                "INSERT INTO open_threads(id,owner,title,detail,origin_message,thread_id,state,next_check_at,snoozes,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,?6,'open',?7,?8,?9,?9)",
                params![id, owner, title.trim(), detail, origin, thread, due, initial_snoozes, now],
            )?;
            tx.execute(
                "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key,payload_hash) VALUES(?1,1,1,?2,'track',?3,?4,?5)",
                params![id, owner, now, key, payload_hash],
            )?;
            let item = tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [id], row)?;
            tx.commit()?;
            Ok(item)
        })
        .map_err(|e| match e {
            StoreError::Sqlite(rusqlite::Error::InvalidQuery) => StoreError::InvalidInput(
                "origin or request_key conflicts with an existing Open Thread, or check_in is not in the future".into(),
            ),
            other => other,
        })
    }
    pub fn list_open_threads(
        &self,
        owner: Option<&str>,
        state: Option<&str>,
    ) -> Result<Vec<OpenThread>, StoreError> {
        if let Some(s) = state.filter(|s| !STATES.contains(s)) {
            return Err(StoreError::InvalidInput(format!("invalid state {s}")));
        }
        self.with_connection(|c|{let mut q=c.prepare(&format!("{SELECT} WHERE kind='thread' AND (?1 IS NULL OR owner=?1) AND (?2 IS NULL OR state=?2) ORDER BY next_check_at,id"))?;let rows=q.query_map(params![owner,state],row)?;rows.collect::<Result<Vec<_>,_>>()})
    }
    pub fn list_open_threads_page(
        &self,
        owner: &str,
        state: Option<&str>,
        thread_id: Option<&str>,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<OpenThreadPage, StoreError> {
        if let Some(s) = state.filter(|s| !STATES.contains(s)) {
            return Err(StoreError::InvalidInput(format!("invalid state {s}")));
        }
        if owner.trim().is_empty() {
            return Err(StoreError::InvalidInput("owner is required".into()));
        }
        let (cursor_at, cursor_id) = match cursor {
            Some(raw) => {
                let Some((at, id)) = raw.split_once('|') else {
                    return Err(StoreError::InvalidInput("invalid cursor".into()));
                };
                if id.is_empty() {
                    return Err(StoreError::InvalidInput("invalid cursor".into()));
                }
                (Some(norm(at)?), Some(id.to_string()))
            }
            None => (None, None),
        };
        let limit = limit.clamp(1, 100);
        self.with_connection(|c| {
            let mut q = c.prepare(&format!(
                "{SELECT} WHERE kind='thread' AND owner=?1 AND (?2 IS NULL OR state=?2) AND (?3 IS NULL OR thread_id=?3)
                   AND (?4 IS NULL OR next_check_at > ?4 OR (next_check_at = ?4 AND id > ?5))
                 ORDER BY next_check_at,id LIMIT ?6"
            ))?;
            let rows = q.query_map(
                params![
                    owner,
                    state,
                    thread_id,
                    cursor_at,
                    cursor_id,
                    limit as i64 + 1
                ],
                row,
            )?;
            let mut items = rows.collect::<Result<Vec<_>, _>>()?;
            let next_cursor = if items.len() > limit {
                items.truncate(limit);
                items.last()
                    .map(|item| format!("{}|{}", item.next_check_at, item.id))
            } else {
                None
            };
            Ok(OpenThreadPage { items, next_cursor })
        })
    }

    pub fn settle_desk_events_with_provenance(
        &self,
        agent: &str,
        ids: &[String],
        via: &str,
        link: Option<&str>,
        now: &str,
    ) -> Result<Vec<super::desk_inbox::DeskEvent>, StoreError> {
        let now = norm(now)?;
        let mut output = Vec::new();
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;for id in ids{let changed=tx.execute("UPDATE desk_inbox SET resolved_at=?3,resolution='ack',settled_via=?4,settled_link=?5,updated_at=?3 WHERE agent_id=?1 AND id=?2 AND resolved_at IS NULL",params![agent,id,now,via,link])?;if changed==1{let e:Option<super::desk_inbox::DeskEvent>=tx.query_row("SELECT id,agent_id,kind,thread_id,reply_thread,source_ref,priority,is_mention,summary,payload_json,deadline_at,wake,created_at,updated_at,delivered_at,presented_at,resolved_at,resolution,attempts FROM desk_inbox WHERE id=?1",[id],|r|{let payload:String=r.get(9)?;Ok(super::desk_inbox::DeskEvent{id:r.get(0)?,agent_id:r.get(1)?,kind:r.get(2)?,thread_id:r.get(3)?,reply_thread:r.get(4)?,source_ref:r.get(5)?,priority:r.get(6)?,is_mention:r.get::<_,i64>(7)?!=0,summary:r.get(8)?,payload:serde_json::from_str(&payload).unwrap_or_default(),deadline_at:r.get(10)?,wake:r.get::<_,i64>(11)?!=0,created_at:r.get(12)?,updated_at:r.get(13)?,delivered_at:r.get(14)?,presented_at:r.get(15)?,resolved_at:r.get(16)?,resolution:r.get(17)?,attempts:r.get(18)?})}).optional()?;if let Some(e)=e{output.push(e)}}}tx.commit()?;Ok(())})?;
        Ok(output)
    }
    pub fn update_open_thread(
        &self,
        id: &str,
        owner: &str,
        version: i64,
        state: Option<&str>,
        check_in: Option<&str>,
        task_id: Option<&str>,
        reason: Option<&str>,
        actor: &str,
        key: &str,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        if let Some(s) = state.filter(|s| !STATES.contains(s)) {
            return Err(StoreError::InvalidInput(format!("invalid state {s}")));
        }
        if state.is_some_and(|s| matches!(s, "done" | "dropped"))
            && reason.is_none_or(|r| r.trim().is_empty())
        {
            return Err(StoreError::InvalidInput(
                "done and dropped require reason".into(),
            ));
        }
        let due = check_in.map(norm).transpose()?;
        let now = norm(now)?;
        self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let old: Option<OpenThread> = tx
                .query_row(
                    &format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3 AND kind='thread'"),
                    params![id, owner, version],
                    row,
                )
                .optional()?;
            let Some(old) = old else {
                tx.commit()?;
                return Ok(None);
            };
            if state == Some("done") && !matches!(old.state.as_str(), "open" | "asked" | "tasked") {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let state = state.unwrap_or(&old.state);
            let closing = matches!(state, "tasked" | "done" | "dropped" | "dormant");
            let phase = if closing {
                "off"
            } else if state == "open" {
                "scheduled"
            } else {
                old.phase.as_str()
            };
            let completion = (state == "done").then(|| reason.unwrap_or("done").to_string());
            let n = tx.execute(
                "UPDATE open_threads SET state=?4,next_check_at=COALESCE(?5,next_check_at),task_id=COALESCE(?6,task_id),version=version+1,
                   phase=?7,completion_note=COALESCE(?8,completion_note),
                   check_event=CASE WHEN ?9 THEN NULL ELSE check_event END,
                   check_inbox_id=CASE WHEN ?9 THEN NULL ELSE check_inbox_id END,
                   check_version=CASE WHEN ?9 THEN NULL ELSE check_version END,
                   updated_at=?10
                 WHERE id=?1 AND owner=?2 AND version=?3 AND kind='thread'",
                params![id, owner, version, state, due, task_id, phase, completion, closing, now],
            )?;
            if n != 1 {
                tx.commit()?;
                return Ok(None);
            }
            if closing {
                retire_open_thread_check_tx(&tx, &old, &now)?;
            }
            tx.execute(
                "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,?5,?6,?7)",
                params![
                    id,
                    version + 1,
                    old.cycle,
                    actor,
                    if state == old.state { "update" } else { state },
                    now,
                    key
                ],
            )?;
            let item = tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [id], row)?;
            tx.commit()?;
            Ok(Some(item))
        })
        .map_err(|e| match e {
            StoreError::Sqlite(rusqlite::Error::InvalidQuery) => StoreError::InvalidInput(
                "only an open, asked or tasked Open Thread can be marked done".into(),
            ),
            other => other,
        })
    }
    pub fn edit_open_thread(
        &self,
        id: &str,
        owner: &str,
        version: i64,
        title: Option<&str>,
        detail: Option<&str>,
        key: &str,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        let now = norm(now)?;
        if title.is_some_and(|t| t.trim().is_empty()) {
            return Err(StoreError::InvalidInput("title must not be empty".into()));
        }
        self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let old: Option<OpenThread> = tx
                .query_row(
                    &format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3 AND state='open' AND kind='thread'"),
                    params![id, owner, version],
                    row,
                )
                .optional()?;
            let Some(old) = old else {
                tx.commit()?;
                return Ok(None);
            };
            let n = tx.execute(
                "UPDATE open_threads SET title=COALESCE(?4,title),detail=COALESCE(?5,detail),version=version+1,updated_at=?6 WHERE id=?1 AND owner=?2 AND version=?3 AND kind='thread'",
                params![id, owner, version, title.map(str::trim), detail, now],
            )?;
            if n != 1 {
                tx.commit()?;
                return Ok(None);
            }
            if let Some(check_id) = old.check_inbox_id.as_deref() {
                let current: Option<String> = tx
                    .query_row(
                        "SELECT payload_json FROM desk_inbox WHERE id=?1 AND resolved_at IS NULL",
                        [check_id],
                        |r| r.get(0),
                    )
                    .optional()?;
                if let Some(payload_json) = current {
                    let mut payload = serde_json::from_str::<serde_json::Value>(&payload_json)
                        .unwrap_or_else(|_| serde_json::json!({}));
                    if !payload.is_object() {
                        payload = serde_json::json!({});
                    }
                    payload["open_thread_id"] = serde_json::json!(id);
                    payload["version"] = serde_json::json!(version + 1);
                    let title_now = title.unwrap_or(old.title.as_str());
                    let summary = format!(
                        "Open Thread {} needs an owner check: {}. Decide whether it is done, needs a task, or should be checked later. Use loose.update with the current version.",
                        id, title_now
                    );
                    let updated = tx.execute(
                        "UPDATE desk_inbox SET summary=?2,payload_json=?3,updated_at=?4 WHERE id=?1 AND resolved_at IS NULL",
                        params![check_id, summary, payload.to_string(), now],
                    )?;
                    if updated == 1 {
                        tx.execute(
                            "UPDATE open_threads SET check_version=?2 WHERE id=?1 AND kind='thread'",
                            params![id, version + 1],
                        )?;
                    }
                }
            }
            tx.execute(
                "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,'edit',?5,?6)",
                params![id, version + 1, old.cycle, owner, now, key],
            )?;
            let out = tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [id], row)?;
            tx.commit()?;
            Ok(Some(out))
        })
    }
    pub fn track_open_thread_origin(
        &self,
        owner: &str,
        title: &str,
        detail: Option<&str>,
        message_id: &str,
        request_key: &str,
        now: &str,
    ) -> Result<OpenThread, StoreError> {
        self.track_open_thread_origin_with_check(
            owner,
            title,
            detail,
            message_id,
            request_key,
            now,
            None,
        )
    }

    pub fn track_open_thread_origin_with_check(
        &self,
        owner: &str,
        title: &str,
        detail: Option<&str>,
        message_id: &str,
        request_key: &str,
        now: &str,
        check_in: Option<&str>,
    ) -> Result<OpenThread, StoreError> {
        let now = norm(now)?;
        let check_in = check_in.map(norm).transpose()?;
        if title.trim().is_empty() || owner.trim().is_empty() || request_key.trim().is_empty() {
            return Err(StoreError::InvalidInput(
                "owner, title and request_key are required".into(),
            ));
        }
        let id = format!("le-{}", Uuid::new_v4());
        let default_due = norm(
            &(DateTime::parse_from_rfc3339(&now).unwrap().to_utc() + Duration::hours(24))
                .to_rfc3339(),
        )?;
        self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let origin: Option<(Option<String>, i64)> = tx
                .query_row(
                    "SELECT thread_id,eligible FROM loose_origins WHERE message_id=?1 AND owner=?2",
                    params![message_id, owner],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let Some((thread, eligible)) = origin else {
                return Err(rusqlite::Error::QueryReturnedNoRows);
            };
            if eligible == 0 {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let thread = thread.filter(|thread| !thread.is_empty());
            if let Some(thread) = thread.as_deref() {
                let visible: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM board_participants WHERE thread_id=?1 AND actor_id=?2 AND actor_kind='agent')",
                    params![thread, owner],
                    |r| r.get(0),
                )?;
                if !visible {
                    return Err(rusqlite::Error::InvalidQuery);
                }
            }
            if let Some(existing) = tx
                .query_row(&format!("{SELECT} WHERE origin_message=?1 AND kind='thread'"), [message_id], row)
                .optional()?
            {
                if existing.owner == owner {
                    tx.commit()?;
                    return Ok(existing);
                }
                return Err(rusqlite::Error::InvalidQuery);
            }
            let payload_hash = format!(
                "{:x}",
                sha2::Sha256::digest(
                    format!(
                        "{}\0{}\0{}\0{}",
                        title.trim(),
                        detail.unwrap_or(""),
                        message_id,
                        check_in.as_deref().unwrap_or("")
                    )
                    .as_bytes(),
                )
            );
            let replay: Option<(String, String, String, Option<String>)> = tx
                .query_row(
                    "SELECT item_id,actor,action,payload_hash FROM loose_changes WHERE request_key=?1",
                    [request_key],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()?;
            if let Some((existing, actor, action, saved_hash)) = replay {
                let item: OpenThread =
                    tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [existing], row)?;
                if actor == owner
                    && item.owner == owner
                    && action == "track"
                    && saved_hash.as_deref() == Some(payload_hash.as_str())
                {
                    tx.commit()?;
                    return Ok(item);
                }
                return Err(rusqlite::Error::InvalidQuery);
            }
            if let Some(due) = check_in.as_deref() {
                if due <= now.as_str() {
                    return Err(rusqlite::Error::InvalidQuery);
                }
            }
            let due = check_in.clone().unwrap_or(default_due);
            let initial_snoozes = i64::from(check_in.is_some());
            tx.execute(
                "INSERT INTO open_threads(id,owner,title,detail,origin_message,thread_id,state,next_check_at,snoozes,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,?6,'open',?7,?8,?9,?9)",
                params![id, owner, title.trim(), detail, message_id, thread, due, initial_snoozes, now],
            )?;
            tx.execute(
                "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key,payload_hash) VALUES(?1,1,1,?2,'track',?3,?4,?5)",
                params![id, owner, now, request_key, payload_hash],
            )?;
            let item = tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [id], row)?;
            tx.commit()?;
            Ok(item)
        })
        .map_err(|e| match e {
            StoreError::Sqlite(rusqlite::Error::InvalidQuery | rusqlite::Error::QueryReturnedNoRows) => {
                StoreError::InvalidInput(
                    "origin is unavailable, ineligible, already owned by another desk, or check_in is not in the future".into(),
                )
            }
            other => other,
        })
    }
    pub fn begin_tool_intent(
        &self,
        request_key: &str,
        agent: &str,
        ids: &[String],
        tool: &str,
        destination: Option<&str>,
        now: &str,
    ) -> Result<(), StoreError> {
        let now = norm(now)?;
        let encoded =
            serde_json::to_string(ids).map_err(|e| StoreError::InvalidInput(e.to_string()))?;
        self.with_connection(|c|{c.execute("INSERT INTO tool_intents(request_key,agent_id,inbox_ids,exec_name,destination,status,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,'pending',?6,?6) ON CONFLICT(request_key) DO NOTHING",params![request_key,agent,encoded,tool,destination,now])?;Ok(())})
    }
    pub fn finish_tool_intent(
        &self,
        key: &str,
        status: &str,
        result: &str,
        now: &str,
    ) -> Result<(), StoreError> {
        let now = norm(now)?;
        self.with_connection(|c|{c.execute("UPDATE tool_intents SET status=?2,result_json=?3,updated_at=?4 WHERE request_key=?1",params![key,status,result,now])?;Ok(())})
    }
    pub fn queue_open_thread_chase(
        &self,
        id: &str,
        owner: &str,
        version: i64,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        let now = norm(now)?;
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let old:Option<OpenThread>=tx.query_row(&format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3 AND state='open' AND phase='queued' AND asked_message IS NOT NULL AND kind='thread'"),params![id,owner,version],row).optional()?;let Some(old)=old else{tx.commit()?;return Ok(None)};
            let due=(DateTime::parse_from_rfc3339(&now).unwrap().to_utc()+Duration::hours(72)).to_rfc3339_opts(chrono::SecondsFormat::Secs,true);
            tx.execute("UPDATE open_threads SET phase='queued',chase_due_at=?2,version=version+1,updated_at=?3 WHERE id=?1 AND version=?4 AND kind='thread'",params![id,due,now,version])?;
            tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,'chase_queued',?5,?6)",params![id,version+1,old.cycle,owner,now,format!("queue-chase:{id}:{}",old.cycle)])?;
            let item=tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"),[id],row)?;tx.commit()?;Ok(Some(item))})
    }
    pub fn mark_open_thread_action_requested(
        &self,
        id: &str,
        owner: &str,
        version: i64,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        let now = norm(now)?;
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let old:Option<OpenThread>=tx.query_row(&format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3 AND state='open' AND phase='queued' AND kind='thread'"),params![id,owner,version],row).optional()?;let Some(old)=old else{tx.commit()?;return Ok(None)};tx.execute("UPDATE open_threads SET action_requested=1,phase='action_requested',chase_due_at=?2,version=version+1,updated_at=?3 WHERE id=?1 AND version=?4 AND kind='thread'",params![id,now,now,version])?;tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,'action_requested',?5,?6)",params![id,version+1,old.cycle,owner,now,format!("action-request:{id}:{}",old.cycle)])?;let item=tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"),[id],row)?;tx.commit()?;Ok(Some(item))})
    }
    pub fn issue_open_thread_check_with_event(
        &self,
        _id: &str,
        version: i64,
        event: &super::desk_inbox::NewDeskEvent,
        deadline: &str,
        now: &str,
    ) -> Result<bool, StoreError> {
        let deadline = norm(deadline)?;
        let now = norm(now)?;
        self.with_connection(|c| {
            let tx=c.unchecked_transaction()?;
            let id=event.payload.as_ref().and_then(|p|p.get("open_thread_id")).and_then(serde_json::Value::as_str).unwrap_or("");
            let old:Option<OpenThread>=tx.query_row(&format!("{SELECT} WHERE id=?1 AND version=?2 AND state='open' AND phase='scheduled' AND kind='thread'"),params![id,version],row).optional()?;
            let Some(old)=old else { tx.commit()?; return Ok(false) };
            let ordinal=old.checks+1;
            let source=format!("loose:{}:{}:{}",old.id,old.cycle,ordinal);
            let inbox_id=format!("de-{}",Uuid::new_v4());
            let mut payload=event.payload.as_ref().cloned().unwrap_or_else(||serde_json::json!({}));
            payload["open_thread_id"]=serde_json::json!(id);
            payload["version"]=serde_json::json!(old.version+1);
            payload["check"]=serde_json::json!(ordinal);
            tx.execute("INSERT INTO desk_inbox(id,agent_id,kind,thread_id,reply_thread,source_ref,priority,is_mention,summary,payload_json,deadline_at,wake,created_at,updated_at,attempts) VALUES(?1,?2,'loose_end',?3,?3,?4,10,0,?5,?6,?7,1,?8,?8,0)",params![inbox_id,old.owner,old.thread_id,source,event.summary,payload.to_string(),event.deadline_at,now])?;
            let changed=tx.execute("UPDATE open_threads SET phase='checking',checks=?2,check_event=?3,check_inbox_id=?4,check_version=?5,next_check_at=?6,version=version+1,updated_at=?7 WHERE id=?1 AND version=?8 AND state='open' AND phase='scheduled' AND kind='thread'",params![id,ordinal,source,inbox_id,old.version+1,deadline,now,old.version])?;
            if changed!=1 { return Err(rusqlite::Error::QueryReturnedNoRows); }
            tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,'system','check_issued',?4,?5)",params![id,old.version+1,old.cycle,now,format!("check:{id}:{}:{ordinal}",old.cycle)])?;
            tx.commit()?;
            Ok(true)
        })
    }
    pub fn due_open_threads(&self, now: &str, limit: usize) -> Result<Vec<OpenThread>, StoreError> {
        let now = norm(now)?;
        self.with_connection(|c|{let mut q=c.prepare(&format!("{SELECT} WHERE kind='thread' AND state='open' AND ((phase='scheduled' AND next_check_at<=?1) OR (phase='checking' AND check_event IS NOT NULL AND next_check_at<=?1)) ORDER BY next_check_at,id LIMIT ?2"))?;let rows=q.query_map(params![now,limit.min(100) as i64],row)?;rows.collect::<Result<Vec<_>,_>>()})
    }
    pub fn issue_open_thread_check(
        &self,
        id: &str,
        version: i64,
        event_id: &str,
        deadline: &str,
        now: &str,
    ) -> Result<bool, StoreError> {
        let deadline = norm(deadline)?;
        let now = norm(now)?;
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let changed=tx.execute("UPDATE open_threads SET phase='checking',checks=checks+1,check_event=?3,next_check_at=?4,version=version+1,updated_at=?5 WHERE id=?1 AND version=?2 AND state='open' AND phase='scheduled' AND kind='thread'",params![id,version,event_id,deadline,now])?;if changed==1{tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) SELECT id,version,cycle,owner,'check_issued',?2,?3 FROM open_threads WHERE id=?1 AND kind='thread'",params![id,now,format!("check:{id}:{event_id}")])?;}tx.commit()?;Ok(changed==1)})
    }
    pub fn reconcile_open_thread_tasks(
        &self,
        now: &str,
        limit: usize,
    ) -> Result<usize, StoreError> {
        let now = norm(now)?;
        if limit == 0 {
            return Ok(0);
        }
        let candidates = self.with_connection(|c| {
            let mut q = c.prepare(
                "SELECT ot.id,ot.task_id FROM open_threads ot
                   LEFT JOIN tasks t ON t.id=ot.task_id
                 WHERE ot.kind='thread' AND ot.task_id IS NOT NULL
                   AND ot.state NOT IN ('done','dropped','dormant')
                   AND (t.id IS NULL OR t.status IN ('done','failed','cancelled'))
                 ORDER BY ot.id LIMIT ?1",
            )?;
            let rows = q.query_map([limit.min(100) as i64], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let mut changed = 0;
        for (id, task_id) in candidates {
            let did_change = self.with_connection(|c| {
                let tx = c.unchecked_transaction()?;
                let Some(item) = tx
                    .query_row(
                        &format!("{SELECT} WHERE id=?1 AND task_id=?2 AND state NOT IN ('done','dropped','dormant') AND kind='thread'"),
                        params![id, task_id],
                        row,
                    )
                    .optional()?
                else {
                    tx.commit()?;
                    return Ok(false);
                };
                let task_row: Option<(String, Option<String>)> = tx
                    .query_row(
                        "SELECT status,result_json FROM tasks WHERE id=?1",
                        [task_id.as_str()],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?;
                let summary = task_row.as_ref().and_then(|(_, result)| {
                    result.as_deref().and_then(|raw| {
                        serde_json::from_str::<serde_json::Value>(raw).ok()?["summary"]
                            .as_str()
                            .map(str::to_string)
                    })
                });
                let (state, detach, completion, note, action) = match task_row.as_ref().map(|(status, _)| status.as_str()) {
                    Some("done") => (
                        "done",
                        false,
                        summary.clone(),
                        Some(format!(
                            "Open Thread {} finished with linked task {}: {}",
                            item.id,
                            task_id,
                            summary.clone().unwrap_or_else(|| "done".into())
                        )),
                        "task_reconciled",
                    ),
                    Some(status @ ("failed" | "cancelled")) => (
                        "open",
                        true,
                        None,
                        Some(format!(
                            "Open Thread {} returned to you because linked task {} finished as {}.",
                            item.id, task_id, status
                        )),
                        "task_reconciled",
                    ),
                    None => (
                        "open",
                        true,
                        None,
                        Some(format!(
                            "Open Thread {} returned to you because linked task {} is missing.",
                            item.id, task_id
                        )),
                        "task_missing",
                    ),
                    _ => {
                        tx.commit()?;
                        return Ok(false);
                    }
                };
                let new_cycle = if detach { item.cycle + 1 } else { item.cycle };
                let next_check = if detach { now.as_str() } else { item.next_check_at.as_str() };
                let phase = if detach { "scheduled" } else { "off" };
                let rows = tx.execute(
                    "UPDATE open_threads SET state=?4,phase=?5,task_id=CASE WHEN ?6 THEN NULL ELSE task_id END,
                       completion_note=COALESCE(?7,completion_note),next_check_at=?8,cycle=?9,
                       checks=CASE WHEN ?6 THEN 0 ELSE checks END,snoozes=CASE WHEN ?6 THEN 0 ELSE snoozes END,
                       check_event=NULL,check_inbox_id=NULL,check_version=NULL,version=version+1,updated_at=?10
                     WHERE id=?1 AND owner=?2 AND version=?3 AND task_id=?11 AND state NOT IN ('done','dropped','dormant') AND kind='thread'",
                    params![
                        item.id,
                        item.owner,
                        item.version,
                        state,
                        phase,
                        detach,
                        completion,
                        next_check,
                        new_cycle,
                        now,
                        task_id
                    ],
                )?;
                if rows != 1 {
                    tx.commit()?;
                    return Ok(false);
                }
                retire_open_thread_check_tx(&tx, &item, &now)?;
                tx.execute(
                    "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,'system',?4,?5,?6)",
                    params![
                        item.id,
                        item.version + 1,
                        new_cycle,
                        action,
                        now,
                        format!("task-reconcile:{}:{}:{}", item.id, task_id, item.version)
                    ],
                )?;
                if let Some(note) = note {
                    insert_open_thread_note_tx(
                        &tx,
                        &item,
                        &format!("task:{task_id}:{}", item.version + 1),
                        note,
                        &now,
                    )?;
                }
                tx.commit()?;
                Ok(true)
            })?;
            if did_change {
                changed += 1;
            }
        }
        Ok(changed)
    }
    pub fn link_open_thread_task(
        &self,
        id: &str,
        owner: &str,
        version: i64,
        task_id: &str,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        let now = norm(now)?;
        self.with_connection(|c| {
            let tx = c.unchecked_transaction()?;
            let old: Option<OpenThread> = tx
                .query_row(
                    &format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3 AND kind='thread'"),
                    params![id, owner, version],
                    row,
                )
                .optional()?;
            let Some(old) = old else {
                tx.commit()?;
                return Ok(None);
            };
            if !matches!(old.state.as_str(), "open" | "asked") {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let task_row: Option<(String, Option<String>, String)> = tx
                .query_row(
                    "SELECT status,result_json,title FROM tasks WHERE id=?1",
                    [task_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            let Some((status, result_json, task_title)) = task_row else {
                return Err(rusqlite::Error::QueryReturnedNoRows);
            };
            let summary = result_json.as_deref().and_then(|raw| {
                serde_json::from_str::<serde_json::Value>(raw).ok()?["summary"]
                    .as_str()
                    .map(str::to_string)
            });
            let (state, linked_task, phase, next, cycle, checks, snoozes, completion, note) =
                match status.as_str() {
                    "done" => (
                        "done",
                        Some(task_id),
                        "off",
                        old.next_check_at.clone(),
                        old.cycle,
                        old.checks,
                        old.snoozes,
                        summary.clone(),
                        Some(format!(
                            "Open Thread {} finished with linked task {}: {}",
                            old.id,
                            task_id,
                            summary.unwrap_or_else(|| task_title.clone())
                        )),
                    ),
                    "failed" | "cancelled" => (
                        "open",
                        None,
                        "scheduled",
                        now.clone(),
                        old.cycle + 1,
                        0,
                        0,
                        None,
                        Some(format!(
                            "Open Thread {} returned to you because linked task {} finished as {}.",
                            old.id, task_id, status
                        )),
                    ),
                    _ => (
                        "tasked",
                        Some(task_id),
                        "off",
                        old.next_check_at.clone(),
                        old.cycle,
                        old.checks,
                        old.snoozes,
                        None,
                        None,
                    ),
                };
            let changed = tx.execute(
                "UPDATE open_threads SET state=?4,phase=?5,task_id=?6,next_check_at=?7,cycle=?8,checks=?9,snoozes=?10,
                   completion_note=COALESCE(?11,completion_note),check_event=NULL,check_inbox_id=NULL,check_version=NULL,
                   version=version+1,updated_at=?12
                 WHERE id=?1 AND owner=?2 AND version=?3 AND state IN ('open','asked') AND kind='thread'",
                params![
                    id,
                    owner,
                    version,
                    state,
                    phase,
                    linked_task,
                    next,
                    cycle,
                    checks,
                    snoozes,
                    completion,
                    now
                ],
            )?;
            if changed != 1 {
                return Err(rusqlite::Error::QueryReturnedNoRows);
            }
            retire_open_thread_check_tx(&tx, &old, &now)?;
            tx.execute(
                "INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,'task_link',?5,?6)",
                params![
                    id,
                    version + 1,
                    cycle,
                    owner,
                    now,
                    format!("task-link:{id}:{task_id}:{version}")
                ],
            )?;
            if let Some(note) = note {
                insert_open_thread_note_tx(
                    &tx,
                    &old,
                    &format!("link:{task_id}:{}", version + 1),
                    note,
                    &now,
                )?;
            }
            let item = tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"), [id], row)?;
            tx.commit()?;
            Ok(Some(item))
        })
        .map_err(|e| match e {
            StoreError::Sqlite(rusqlite::Error::InvalidQuery) => StoreError::InvalidInput(
                "only an open or asked Open Thread can be linked to a task".into(),
            ),
            StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows) => {
                StoreError::InvalidInput("task not found or Open Thread changed".into())
            }
            other => other,
        })
    }
    pub fn snooze_open_thread(
        &self,
        id: &str,
        owner: &str,
        version: i64,
        check_in: &str,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        let now = norm(now)?;
        let due = norm(check_in)?;
        if due <= now {
            return Err(StoreError::InvalidInput(
                "check_in must be in the future".into(),
            ));
        }
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let old:Option<OpenThread>=tx.query_row(&format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3 AND state='open' AND kind='thread'"),params![id,owner,version],row).optional()?;let Some(old)=old else{tx.commit()?;return Ok(None)};if old.snoozes>=2{return Err(rusqlite::Error::InvalidQuery)}let changed=tx.execute("UPDATE open_threads SET phase='scheduled',check_event=NULL,check_inbox_id=NULL,check_version=NULL,next_check_at=?4,snoozes=snoozes+1,version=version+1,updated_at=?5 WHERE id=?1 AND owner=?2 AND version=?3 AND kind='thread'",params![id,owner,version,due,now])?;if changed!=1{tx.commit()?;return Ok(None)}if let Some(event)=old.check_inbox_id.as_deref(){tx.execute("UPDATE desk_inbox SET resolved_at=?2,resolution='superseded',updated_at=?2 WHERE id=?1 AND resolved_at IS NULL",params![event,now])?;}tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,'snooze',?5,?6)",params![id,version+1,old.cycle,owner,now,format!("snooze:{id}:{version}")])?;let out=tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"),[id],row)?;tx.commit()?;Ok(Some(out))}).map_err(|e|match e{StoreError::Sqlite(rusqlite::Error::InvalidQuery)=>StoreError::InvalidInput("Open Thread has reached the two-snooze limit".into()),other=>other})
    }
    pub fn expire_open_thread_check(
        &self,
        id: &str,
        event_id: &str,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        let now = norm(now)?;
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let old:Option<OpenThread>=tx.query_row(&format!("{SELECT} WHERE id=?1 AND check_inbox_id=?2 AND state='open' AND phase='checking' AND next_check_at<=?3 AND kind='thread'"),params![id,event_id,now],row).optional()?;let Some(old)=old else{tx.commit()?;return Ok(None)};let phase=if old.checks>=3{"queued"}else{"scheduled"};let due=now.clone();let changed=tx.execute("UPDATE open_threads SET phase=?2,check_event=NULL,check_inbox_id=NULL,check_version=NULL,next_check_at=?3,version=version+1,updated_at=?4 WHERE id=?1 AND version=?5 AND kind='thread'",params![id,phase,due,now,old.version])?;if changed!=1{tx.commit()?;return Ok(None)}if let Some(row_id)=old.check_inbox_id.as_deref(){tx.execute("UPDATE desk_inbox SET resolved_at=?2,resolution='superseded',updated_at=?2 WHERE id=?1 AND resolved_at IS NULL",params![row_id,now])?;}tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,'system','check_expired',?4,?5)",params![id,old.version+1,old.cycle,now,format!("expire:{id}:{event_id}")])?;let item=tx.query_row(&format!("{SELECT} WHERE id=?1 AND kind='thread'"),[id],row)?;tx.commit()?;Ok(Some(item))})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordination::{HandoffMode, Task, TaskStatus};
    #[test]
    fn open_thread_capture_is_idempotent_and_origin_is_global() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let first = store
            .track_open_thread(
                "acra",
                "follow up",
                None,
                Some("msg-1"),
                Some("dm:a"),
                now,
                "request-1",
            )
            .unwrap();
        let same = store
            .track_open_thread(
                "acra",
                "duplicate",
                None,
                Some("msg-1"),
                Some("dm:a"),
                now,
                "request-2",
            )
            .unwrap();
        assert_eq!(first.id, same.id);
        assert!(
            store
                .track_open_thread(
                    "other",
                    "duplicate",
                    None,
                    Some("msg-1"),
                    Some("dm:a"),
                    now,
                    "request-3"
                )
                .is_err()
        );
        assert_eq!(
            store
                .list_open_threads(Some("acra"), Some("open"))
                .unwrap()
                .len(),
            1
        );
    }
    #[test]
    fn request_key_collision_does_not_disclose_another_owner_item() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let first = store
            .track_open_thread("a", "one", None, None, None, now, "same-key")
            .unwrap();
        assert!(
            store
                .track_open_thread("b", "one", None, None, None, now, "same-key")
                .is_err()
        );
        assert_eq!(store.list_open_threads(Some("b"), None).unwrap().len(), 0);
        assert_eq!(
            store.list_open_threads(Some("a"), None).unwrap()[0].id,
            first.id
        );
    }
    #[test]
    fn missing_or_failed_task_detaches_and_advances_cycle_once() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let mut task = Task::dispatched_to(
            "task-1".into(),
            "session-1".into(),
            "t".into(),
            "d".into(),
            vec![],
            HandoffMode::Resume,
            "agent",
            "a",
            now.into(),
        );
        task.status = TaskStatus::Failed;
        store.create_task(&task).unwrap();
        let item = store
            .track_open_thread("a", "linked", None, None, None, now, "linked-key")
            .unwrap();
        let linked = store
            .link_open_thread_task(&item.id, "a", item.version, "task-1", now)
            .unwrap()
            .unwrap();
        assert_eq!(linked.state, "open");
        assert!(linked.task_id.is_none());
        assert_eq!(linked.cycle, item.cycle + 1);
        assert_eq!(linked.next_check_at, now);
        assert_eq!(
            store
                .reconcile_open_thread_tasks("2026-12-16T00:00:00Z", 100)
                .unwrap(),
            0
        );
    }
    #[test]
    fn checks_have_deadline_and_expire_once() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let item = store
            .track_open_thread("acra", "check", None, None, None, now, "check-create")
            .unwrap();
        let event = super::super::desk_inbox::NewDeskEvent {
            agent_id: "acra".into(),
            kind: "loose_end".into(),
            thread_id: None,
            reply_thread: None,
            source_ref: None,
            priority: 10,
            is_mention: false,
            summary: "check".into(),
            payload: Some(serde_json::json!({"open_thread_id": item.id})),
            deadline_at: Some("2026-12-16T10:00:00Z".into()),
            wake: true,
        };
        assert!(
            store
                .issue_open_thread_check_with_event(
                    &item.id,
                    item.version,
                    &event,
                    "2026-12-16T10:00:00Z",
                    now
                )
                .unwrap()
        );
        assert_eq!(
            store
                .due_open_threads("2026-12-16T09:59:59Z", 10)
                .unwrap()
                .len(),
            0
        );
        let issued = store
            .list_open_threads(Some("acra"), Some("open"))
            .unwrap()
            .into_iter()
            .find(|row| row.id == item.id)
            .unwrap();
        let check_row_id = issued.check_inbox_id.as_deref().unwrap();
        let expired = store
            .expire_open_thread_check(&item.id, check_row_id, "2026-12-16T10:00:00Z")
            .unwrap()
            .unwrap();
        assert_eq!(expired.phase, "scheduled");
        assert_eq!(expired.checks, 1);
        assert_eq!(expired.next_check_at, "2026-12-16T10:00:00Z");
        assert!(
            store
                .expire_open_thread_check(&item.id, check_row_id, "2026-12-17T10:00:00Z")
                .unwrap()
                .is_none()
        );
    }
    #[test]
    fn reconcile_detaches_a_task_that_fails_after_linking() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let task = Task::dispatched_to(
            "task-race".into(),
            "session-1".into(),
            "t".into(),
            "d".into(),
            vec![],
            HandoffMode::Resume,
            "agent",
            "a",
            now.into(),
        );
        store.create_task(&task).unwrap();
        let item = store
            .track_open_thread("a", "race", None, None, None, now, "race-key")
            .unwrap();
        let linked = store
            .link_open_thread_task(&item.id, "a", item.version, "task-race", now)
            .unwrap()
            .unwrap();
        assert_eq!(linked.state, "tasked");
        assert_eq!(linked.task_id.as_deref(), Some("task-race"));
        store
            .with_connection(|c| {
                c.execute("UPDATE tasks SET status='failed' WHERE id='task-race'", [])?;
                Ok(())
            })
            .unwrap();
        assert_eq!(
            store
                .reconcile_open_thread_tasks("2026-12-16T00:00:00Z", 100)
                .unwrap(),
            1
        );
        let after = store.list_open_threads(Some("a"), None).unwrap().remove(0);
        assert_eq!(after.state, "open");
        assert!(after.task_id.is_none());
        assert_eq!(after.cycle, item.cycle + 1);
        assert_eq!(
            store
                .reconcile_open_thread_tasks("2026-12-16T00:00:00Z", 100)
                .unwrap(),
            0
        );
    }

    #[test]
    fn initial_check_in_is_atomic_and_replay_does_not_spend_snooze_budget() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        assert!(
            store
                .track_open_thread_with_check(
                    "a",
                    "bad",
                    None,
                    None,
                    None,
                    now,
                    "bad-key",
                    Some(now),
                )
                .is_err()
        );
        assert!(store.list_open_threads(Some("a"), None).unwrap().is_empty());
        let first = store
            .track_open_thread_with_check(
                "a",
                "later",
                None,
                None,
                None,
                now,
                "atomic-key",
                Some("2026-12-15T12:00:00Z"),
            )
            .unwrap();
        assert_eq!(first.next_check_at, "2026-12-15T12:00:00Z");
        assert_eq!(first.snoozes, 1);
        let replay = store
            .track_open_thread_with_check(
                "a",
                "later",
                None,
                None,
                None,
                now,
                "atomic-key",
                Some("2026-12-15T12:00:00Z"),
            )
            .unwrap();
        assert_eq!(replay.id, first.id);
        assert_eq!(replay.snoozes, 1);
    }

    #[test]
    fn list_page_uses_a_stable_cursor() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let mut ids = Vec::new();
        for (title, hour) in [("one", 11), ("two", 12), ("three", 13)] {
            ids.push(
                store
                    .track_open_thread_with_check(
                        "a",
                        title,
                        None,
                        None,
                        None,
                        now,
                        &format!("page-{title}"),
                        Some(&format!("2026-12-15T{hour}:00:00Z")),
                    )
                    .unwrap()
                    .id,
            );
        }
        let first = store
            .list_open_threads_page("a", None, None, None, 2)
            .unwrap();
        assert_eq!(first.items.len(), 2);
        let cursor = first.next_cursor.clone().unwrap();
        let second = store
            .list_open_threads_page("a", None, None, Some(&cursor), 2)
            .unwrap();
        assert_eq!(second.items.len(), 1);
        assert!(second.next_cursor.is_none());
        let seen: Vec<_> = first
            .items
            .iter()
            .chain(&second.items)
            .map(|item| item.id.clone())
            .collect();
        assert_eq!(seen, ids);
    }

    #[test]
    fn done_and_link_retire_the_exact_waking_check() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let event_for = |item_id: &str| super::super::desk_inbox::NewDeskEvent {
            agent_id: "a".into(),
            kind: "loose_end".into(),
            summary: "check".into(),
            payload: Some(serde_json::json!({"open_thread_id": item_id})),
            deadline_at: Some("2026-12-16T10:00:00Z".into()),
            wake: true,
            priority: 10,
            ..Default::default()
        };
        let done = store
            .track_open_thread("a", "done", None, None, None, now, "done-key")
            .unwrap();
        assert!(
            store
                .issue_open_thread_check_with_event(
                    &done.id,
                    done.version,
                    &event_for(&done.id),
                    "2026-12-16T10:00:00Z",
                    now,
                )
                .unwrap()
        );
        let checking = store
            .list_open_threads(Some("a"), None)
            .unwrap()
            .into_iter()
            .find(|item| item.id == done.id)
            .unwrap();
        let check_id = checking.check_inbox_id.clone().unwrap();
        let finished = store
            .update_open_thread(
                &done.id,
                "a",
                checking.version,
                Some("done"),
                None,
                None,
                Some("finished"),
                "a",
                "done-change",
                now,
            )
            .unwrap()
            .unwrap();
        assert_eq!(finished.state, "done");
        let row = store.get_desk_event("a", &check_id).unwrap().unwrap();
        assert!(row.resolved_at.is_some());
        assert_eq!(row.resolution.as_deref(), Some("superseded"));

        let task = Task::dispatched_to(
            "task-link-check".into(),
            "session-1".into(),
            "t".into(),
            "d".into(),
            vec![],
            HandoffMode::Resume,
            "agent",
            "a",
            now.into(),
        );
        store.create_task(&task).unwrap();
        let linked_item = store
            .track_open_thread("a", "link", None, None, None, now, "link-key")
            .unwrap();
        assert!(
            store
                .issue_open_thread_check_with_event(
                    &linked_item.id,
                    linked_item.version,
                    &event_for(&linked_item.id),
                    "2026-12-16T10:00:00Z",
                    now,
                )
                .unwrap()
        );
        let checking = store
            .list_open_threads(Some("a"), None)
            .unwrap()
            .into_iter()
            .find(|item| item.id == linked_item.id)
            .unwrap();
        let check_id = checking.check_inbox_id.clone().unwrap();
        let linked = store
            .link_open_thread_task(
                &linked_item.id,
                "a",
                checking.version,
                "task-link-check",
                now,
            )
            .unwrap()
            .unwrap();
        assert_eq!(linked.state, "tasked");
        let row = store.get_desk_event("a", &check_id).unwrap().unwrap();
        assert!(row.resolved_at.is_some());
        assert_eq!(row.resolution.as_deref(), Some("superseded"));
    }
    #[test]
    fn unsend_drops_origin_threads_and_retires_the_exact_waking_check() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let dm = store
            .send_direct_message(("agent", "a"), ("human", "local"), "origin", "dm-key", now)
            .unwrap();
        let item = store
            .track_open_thread(
                "a",
                "unsent origin",
                None,
                Some(&dm.event_id),
                Some(&dm.thread_id),
                now,
                "unsend-track",
            )
            .unwrap();
        let event = super::super::desk_inbox::NewDeskEvent {
            agent_id: "a".into(),
            kind: "loose_end".into(),
            summary: "check".into(),
            payload: Some(serde_json::json!({"open_thread_id": item.id})),
            deadline_at: Some("2026-12-16T10:00:00Z".into()),
            wake: true,
            priority: 10,
            ..Default::default()
        };
        assert!(
            store
                .issue_open_thread_check_with_event(
                    &item.id,
                    item.version,
                    &event,
                    "2026-12-16T10:00:00Z",
                    now,
                )
                .unwrap()
        );
        let checking = store
            .list_open_threads(Some("a"), None)
            .unwrap()
            .into_iter()
            .find(|row| row.id == item.id)
            .unwrap();
        let check_id = checking.check_inbox_id.clone().unwrap();
        store
            .unsend_message(&dm.event_id, Some(&dm.thread_id), ("agent", "a"), now)
            .unwrap();
        let after = store
            .list_open_threads(Some("a"), None)
            .unwrap()
            .into_iter()
            .find(|row| row.id == item.id)
            .unwrap();
        assert_eq!(after.state, "dropped");
        assert!(after.check_inbox_id.is_none());
        let row = store.get_desk_event("a", &check_id).unwrap().unwrap();
        assert!(row.resolved_at.is_some());
        assert_eq!(row.resolution.as_deref(), Some("superseded"));
    }
    #[test]
    fn done_cannot_overwrite_dropped_or_completed_terminal_state() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let dropped = store
            .track_open_thread("a", "drop first", None, None, None, now, "drop-guard")
            .unwrap();
        let dropped = store
            .update_open_thread(
                &dropped.id,
                "a",
                dropped.version,
                Some("dropped"),
                None,
                None,
                Some("not needed"),
                "a",
                "drop-change",
                now,
            )
            .unwrap()
            .unwrap();
        assert!(
            store
                .update_open_thread(
                    &dropped.id,
                    "a",
                    dropped.version,
                    Some("done"),
                    None,
                    None,
                    Some("late done"),
                    "a",
                    "late-done",
                    now,
                )
                .is_err()
        );
        let still = store
            .list_open_threads(Some("a"), None)
            .unwrap()
            .into_iter()
            .find(|row| row.id == dropped.id)
            .unwrap();
        assert_eq!(still.state, "dropped");

        let done = store
            .track_open_thread("a", "done first", None, None, None, now, "done-guard")
            .unwrap();
        let done = store
            .update_open_thread(
                &done.id,
                "a",
                done.version,
                Some("done"),
                None,
                None,
                Some("first outcome"),
                "a",
                "first-done",
                now,
            )
            .unwrap()
            .unwrap();
        assert!(
            store
                .update_open_thread(
                    &done.id,
                    "a",
                    done.version,
                    Some("done"),
                    None,
                    None,
                    Some("second outcome"),
                    "a",
                    "second-done",
                    now,
                )
                .is_err()
        );
        let still = store
            .list_open_threads(Some("a"), None)
            .unwrap()
            .into_iter()
            .find(|row| row.id == done.id)
            .unwrap();
        assert_eq!(still.state, "done");
        assert_eq!(still.completion_note.as_deref(), Some("first outcome"));
    }

    #[test]
    fn editing_a_checking_thread_refreshes_check_title_and_version() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let item = store
            .track_open_thread("a", "old title", None, None, None, now, "edit-check")
            .unwrap();
        let event = super::super::desk_inbox::NewDeskEvent {
            agent_id: "a".into(),
            kind: "loose_end".into(),
            summary: "old title".into(),
            payload: Some(serde_json::json!({"open_thread_id": item.id})),
            deadline_at: Some("2026-12-16T10:00:00Z".into()),
            wake: true,
            priority: 10,
            ..Default::default()
        };
        assert!(
            store
                .issue_open_thread_check_with_event(
                    &item.id,
                    item.version,
                    &event,
                    "2026-12-16T10:00:00Z",
                    now,
                )
                .unwrap()
        );
        let checking = store
            .list_open_threads(Some("a"), None)
            .unwrap()
            .into_iter()
            .find(|row| row.id == item.id)
            .unwrap();
        let check_id = checking.check_inbox_id.clone().unwrap();
        let edited = store
            .edit_open_thread(
                &item.id,
                "a",
                checking.version,
                Some("new title"),
                None,
                "edit-change",
                now,
            )
            .unwrap()
            .unwrap();
        let row = store.get_desk_event("a", &check_id).unwrap().unwrap();
        assert!(row.resolved_at.is_none());
        assert!(row.summary.contains("new title"));
        assert!(!row.summary.contains("old title"));
        assert_eq!(row.payload["version"].as_i64(), Some(edited.version));
        assert_eq!(edited.check_version, Some(edited.version));
    }

    #[test]
    fn unposted_chase_does_not_start_the_seventy_two_hour_clock() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let item = store
            .track_open_thread("a", "queued", None, None, None, now, "chase-gate")
            .unwrap();
        store
            .with_connection(|c| {
                c.execute(
                    "UPDATE open_threads SET phase='queued' WHERE id=?1",
                    [item.id.as_str()],
                )?;
                Ok(())
            })
            .unwrap();
        assert!(
            store
                .queue_open_thread_chase(&item.id, "a", item.version, now)
                .unwrap()
                .is_none()
        );
        let after = store
            .list_open_threads(Some("a"), None)
            .unwrap()
            .into_iter()
            .find(|row| row.id == item.id)
            .unwrap();
        assert!(after.chase_due_at.is_none());
        assert_eq!(after.version, item.version);
    }
}
