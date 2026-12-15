use super::{Store, StoreError};
use chrono::{DateTime, Duration};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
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
    pub asked_message: Option<String>,
    pub chase_due_at: Option<String>,
    pub action_requested: bool,
    pub settled_via: Option<String>,
    pub settled_link: Option<String>,
}
fn norm(ts: &str) -> Result<String, StoreError> {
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
        asked_message: r.get(15)?,
        chase_due_at: r.get(16)?,
        action_requested: r.get::<_, i64>(17)? != 0,
        settled_via: r.get(18)?,
        settled_link: r.get(19)?,
    })
}
const SELECT: &str = "SELECT id,owner,title,origin_message,thread_id,state,next_check_at,checks,chases,task_id,version,cycle,phase,snoozes,check_event,asked_message,chase_due_at,action_requested,settled_via,settled_link FROM open_threads";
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
        let now = norm(now)?;
        if title.trim().is_empty() || owner.trim().is_empty() || key.trim().is_empty() {
            return Err(StoreError::InvalidInput(
                "owner, title and request_key are required".into(),
            ));
        }
        if let Some(existing) = self.with_connection(|c| {
            c.query_row(
                "SELECT item_id FROM loose_changes WHERE request_key=?1",
                [key],
                |r| r.get::<_, String>(0),
            )
            .optional()
        })? {
            return self.with_connection(|c| {
                c.query_row(&format!("{SELECT} WHERE id=?1"), [existing], row)
                    .map_err(Into::into)
            });
        }
        let id = format!("le-{}", Uuid::new_v4());
        let due = norm(
            &(DateTime::parse_from_rfc3339(&now).unwrap().to_utc() + Duration::hours(24))
                .to_rfc3339(),
        )?;
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let old:Option<OpenThread>=tx.query_row(&format!("{SELECT} WHERE origin_message=?1"),[origin],row).optional()?;
   if let Some(item)=old{if item.owner==owner{tx.commit()?;return Ok(item)}return Err(rusqlite::Error::InvalidQuery)}
   tx.execute("INSERT INTO open_threads(id,owner,title,detail,origin_message,thread_id,state,next_check_at,created_at) VALUES(?1,?2,?3,?4,?5,?6,'open',?7,?8)",params![id,owner,title.trim(),detail,origin,thread,due,now])?;
   tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,1,1,?2,'track',?3,?4)",params![id,owner,now,key])?;
   let item=tx.query_row(&format!("{SELECT} WHERE id=?1"),[id],row)?;tx.commit()?;Ok(item)
  }).map_err(|e|match e{StoreError::Sqlite(rusqlite::Error::InvalidQuery)=>StoreError::InvalidInput("origin is already tracked by another owner; pass the existing Open Thread instead".into()),other=>other})
    }
    pub fn list_open_threads(
        &self,
        owner: Option<&str>,
        state: Option<&str>,
    ) -> Result<Vec<OpenThread>, StoreError> {
        if let Some(s) = state.filter(|s| !STATES.contains(s)) {
            return Err(StoreError::InvalidInput(format!("invalid state {s}")));
        }
        self.with_connection(|c|{let mut q=c.prepare(&format!("{SELECT} WHERE (?1 IS NULL OR owner=?1) AND (?2 IS NULL OR state=?2) ORDER BY next_check_at,id"))?;let rows=q.query_map(params![owner,state],row)?;rows.collect::<Result<Vec<_>,_>>()})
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
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let old:Option<OpenThread>=tx.query_row(&format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3"),params![id,owner,version],row).optional()?;let Some(old)=old else{tx.commit()?;return Ok(None)};let state=state.unwrap_or(&old.state);
   let n=tx.execute("UPDATE open_threads SET state=?4,next_check_at=COALESCE(?5,next_check_at),task_id=COALESCE(?6,task_id),version=version+1,phase=CASE WHEN ?4='open' THEN 'scheduled' ELSE phase END,updated_at=?7 WHERE id=?1 AND owner=?2 AND version=?3",params![id,owner,version,state,due,task_id,now])?;if n!=1{tx.commit()?;return Ok(None)}
   tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![id,version+1,old.cycle,actor,reason.unwrap_or("update"),now,key])?;let item=tx.query_row(&format!("{SELECT} WHERE id=?1"),[id],row)?;tx.commit()?;Ok(Some(item))})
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
        let now = norm(now)?;
        let origin=self.with_connection(|c|c.query_row("SELECT thread_id,eligible FROM loose_origins WHERE message_id=?1 AND owner=?2 ORDER BY eligible DESC LIMIT 1",params![message_id,owner],|r|Ok((r.get::<_,Option<String>>(0)?.unwrap_or_default(),r.get::<_,i64>(1)?))).optional())?.ok_or_else(||StoreError::InvalidInput("message origin is not known to this desk".into()))?;
        if origin.1 == 0 {
            return Err(StoreError::InvalidInput(
                "message is not an eligible human origin".into(),
            ));
        }
        if origin.0.is_empty() {
            return Err(StoreError::InvalidInput(
                "origin thread is unavailable".into(),
            ));
        }
        let visible = if origin.0.starts_with("direct:") {
            self.with_connection(|c|c.query_row("SELECT EXISTS(SELECT 1 FROM board_participants WHERE thread_id=?1 AND actor_id=?2 AND actor_kind='agent')",params![origin.0,owner],|r|r.get::<_,bool>(0)))?
        } else {
            self.is_group_member(&origin.0, "agent", owner)?
        };
        if !visible {
            return Err(StoreError::InvalidInput(
                "origin is not visible to this desk".into(),
            ));
        }
        self.track_open_thread(
            owner,
            title,
            detail,
            Some(message_id),
            Some(&origin.0),
            &now,
            request_key,
        )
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
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let old:Option<OpenThread>=tx.query_row(&format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3 AND state='open' AND phase='queued'"),params![id,owner,version],row).optional()?;let Some(old)=old else{tx.commit()?;return Ok(None)};
            let due=(DateTime::parse_from_rfc3339(&now).unwrap().to_utc()+Duration::hours(72)).to_rfc3339_opts(chrono::SecondsFormat::Secs,true);
            tx.execute("UPDATE open_threads SET phase='queued',chase_due_at=?2,version=version+1,updated_at=?3 WHERE id=?1 AND version=?4",params![id,due,now,version])?;
            tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,'chase_queued',?5,?6)",params![id,version+1,old.cycle,owner,now,format!("queue-chase:{id}:{}",old.cycle)])?;
            let item=tx.query_row(&format!("{SELECT} WHERE id=?1"),[id],row)?;tx.commit()?;Ok(Some(item))})
    }
    pub fn mark_open_thread_action_requested(
        &self,
        id: &str,
        owner: &str,
        version: i64,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        let now = norm(now)?;
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let old:Option<OpenThread>=tx.query_row(&format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3 AND state='open' AND phase='queued'"),params![id,owner,version],row).optional()?;let Some(old)=old else{tx.commit()?;return Ok(None)};tx.execute("UPDATE open_threads SET action_requested=1,phase='action_requested',chase_due_at=?2,version=version+1,updated_at=?3 WHERE id=?1 AND version=?4",params![id,now,now,version])?;tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,'action_requested',?5,?6)",params![id,version+1,old.cycle,owner,now,format!("action-request:{id}:{}",old.cycle)])?;let item=tx.query_row(&format!("{SELECT} WHERE id=?1"),[id],row)?;tx.commit()?;Ok(Some(item))})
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
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let event_id=event.source_ref.as_deref().ok_or(rusqlite::Error::InvalidQuery)?;
      let exists:Option<i64>=tx.query_row("SELECT version FROM open_threads WHERE id=?1 AND version=?2 AND state='open' AND phase='scheduled'",params![event.payload.as_ref().and_then(|p|p.get("open_thread_id")).and_then(serde_json::Value::as_str).unwrap_or(""),version],|r|r.get(0)).optional()?;
      if exists.is_none(){tx.commit()?;return Ok(false)}
      let id=event.payload.as_ref().and_then(|p|p.get("open_thread_id")).and_then(serde_json::Value::as_str).unwrap_or("");
      let existing:Option<String>=tx.query_row("SELECT id FROM desk_inbox WHERE agent_id=?1 AND source_ref=?2 AND kind LIKE 'loose_%'",params![event.agent_id,event_id],|r|r.get(0)).optional()?;
      let _desk_id=if let Some(id)=existing{id}else{let id=format!("de-{}",Uuid::new_v4());tx.execute("INSERT INTO desk_inbox(id,agent_id,kind,thread_id,reply_thread,source_ref,priority,is_mention,summary,payload_json,deadline_at,wake,created_at,updated_at,attempts) VALUES(?1,?2,?3,?4,?5,?6,?7,0,?8,?9,?10,1,?11,?11,0)",params![id,event.agent_id,event.kind,event.thread_id,event.reply_thread,event_id,event.priority,event.summary,event.payload.as_ref().unwrap_or(&serde_json::Value::Null).to_string(),event.deadline_at,now])?;id};
      let changed=tx.execute("UPDATE open_threads SET phase='checking',checks=checks+1,check_event=?3,next_check_at=?4,version=version+1,updated_at=?5 WHERE id=?1 AND version=?2 AND state='open' AND phase='scheduled'",params![id,version,event_id,deadline,now])?;
      if changed==1{tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) SELECT id,version,cycle,owner,'check_issued',?2,?3 FROM open_threads WHERE id=?1",params![id,now,format!("check:{id}:{event_id}")])?;}
      tx.commit()?;Ok(changed==1)})
    }
    pub fn due_open_threads(&self, now: &str, limit: usize) -> Result<Vec<OpenThread>, StoreError> {
        let now = norm(now)?;
        self.with_connection(|c|{let mut q=c.prepare(&format!("{SELECT} WHERE state='open' AND ((phase='scheduled' AND next_check_at<=?1) OR (phase='checking' AND check_event IS NOT NULL AND next_check_at<=?1)) ORDER BY next_check_at,id LIMIT ?2"))?;let rows=q.query_map(params![now,limit.min(100) as i64],row)?;rows.collect::<Result<Vec<_>,_>>()})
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
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let changed=tx.execute("UPDATE open_threads SET phase='checking',checks=checks+1,check_event=?3,next_check_at=?4,version=version+1,updated_at=?5 WHERE id=?1 AND version=?2 AND state='open' AND phase='scheduled'",params![id,version,event_id,deadline,now])?;if changed==1{tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) SELECT id,version,cycle,owner,'check_issued',?2,?3 FROM open_threads WHERE id=?1",params![id,now,format!("check:{id}:{event_id}")])?;}tx.commit()?;Ok(changed==1)})
    }
    pub fn reconcile_open_thread_tasks(
        &self,
        now: &str,
        limit: usize,
    ) -> Result<usize, StoreError> {
        let now = norm(now)?;
        let ids=self.with_connection(|c|{let mut q=c.prepare("SELECT id,task_id FROM open_threads WHERE task_id IS NOT NULL AND state NOT IN ('done','dropped','dormant') ORDER BY id LIMIT ?1")?;let rows=q.query_map([limit.min(100) as i64],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)))?;rows.collect::<Result<Vec<_>,_>>()})?;
        let mut changed = 0;
        for (id, task_id) in ids {
            if let Some(task) = self.get_task(&task_id)? {
                let state = match task.status {
                    super::TaskStatus::Done => Some("done"),
                    super::TaskStatus::Failed | super::TaskStatus::Cancelled => Some("open"),
                    _ => None,
                };
                if let Some(state) = state {
                    let item = self
                        .list_open_threads(None, None)?
                        .into_iter()
                        .find(|i| i.id == id);
                    if let Some(item) = item {
                        let due = (state == "open").then_some(now.as_str());
                        if self
                            .update_open_thread(
                                &id,
                                &item.owner,
                                item.version,
                                Some(state),
                                due,
                                None,
                                Some("task_reconciled"),
                                "system",
                                &format!("task-reconcile:{id}:{}", task.status.as_str()),
                                &now,
                            )?
                            .is_some()
                        {
                            changed += 1;
                        }
                    }
                }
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
        let status = self
            .get_task(task_id)?
            .ok_or_else(|| StoreError::InvalidInput("task not found".into()))?;
        let state = match status.status {
            super::TaskStatus::Done => "done",
            super::TaskStatus::Failed | super::TaskStatus::Cancelled => "open",
            _ => "tasked",
        };
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let old:Option<OpenThread>=tx.query_row(&format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3"),params![id,owner,version],row).optional()?;let Some(old)=old else{tx.commit()?;return Ok(None)};let next=if state=="open"{now.clone()}else{old.next_check_at.clone()};tx.execute("UPDATE open_threads SET state=?4,phase=CASE WHEN ?4='open' THEN 'scheduled' ELSE 'off' END,task_id=?5,next_check_at=?6,check_event=NULL,version=version+1,updated_at=?7 WHERE id=?1 AND owner=?2 AND version=?3",params![id,owner,version,state,task_id,next,now])?;tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,'task_link',?5,?6)",params![id,version+1,old.cycle,owner,now,format!("task-link:{id}:{task_id}:{version}")])?;let item=tx.query_row(&format!("{SELECT} WHERE id=?1"),[id],row)?;tx.commit()?;Ok(Some(item))})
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
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let old:Option<OpenThread>=tx.query_row(&format!("{SELECT} WHERE id=?1 AND owner=?2 AND version=?3 AND state='open'"),params![id,owner,version],row).optional()?;let Some(old)=old else{tx.commit()?;return Ok(None)};if old.snoozes>=2{return Err(rusqlite::Error::InvalidQuery)}tx.execute("UPDATE open_threads SET phase='scheduled',check_event=NULL,next_check_at=?4,snoozes=snoozes+1,version=version+1,updated_at=?5 WHERE id=?1 AND owner=?2 AND version=?3",params![id,owner,version,due,now])?;if let Some(event)=old.check_event.as_deref(){tx.execute("UPDATE desk_inbox SET resolved_at=?2,resolution='superseded',updated_at=?2 WHERE id=?1 AND resolved_at IS NULL",params![event,now])?;}tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,?4,'snooze',?5,?6)",params![id,version+1,old.cycle,owner,now,format!("snooze:{id}:{version}")])?;let out=tx.query_row(&format!("{SELECT} WHERE id=?1"),[id],row)?;tx.commit()?;Ok(Some(out))}).map_err(|e|match e{StoreError::Sqlite(rusqlite::Error::InvalidQuery)=>StoreError::InvalidInput("Open Thread has reached the two-snooze limit".into()),other=>other})
    }
    pub fn expire_open_thread_check(
        &self,
        id: &str,
        event_id: &str,
        now: &str,
    ) -> Result<Option<OpenThread>, StoreError> {
        let now = norm(now)?;
        self.with_connection(|c|{let tx=c.unchecked_transaction()?;let old:Option<OpenThread>=tx.query_row(&format!("{SELECT} WHERE id=?1 AND check_event=?2 AND state='open' AND phase='checking' AND next_check_at<=?3"),params![id,event_id,now],row).optional()?;let Some(old)=old else{tx.commit()?;return Ok(None)};let phase=if old.checks>=3{"queued"}else{"scheduled"};let due=if phase=="queued"{now.clone()}else{(DateTime::parse_from_rfc3339(&now).unwrap().to_utc()+Duration::hours(24)).to_rfc3339_opts(chrono::SecondsFormat::Secs,true)};tx.execute("UPDATE open_threads SET phase=?2,check_event=NULL,next_check_at=?3,version=version+1,updated_at=?4 WHERE id=?1 AND version=?5",params![id,phase,due,now,old.version])?;tx.execute("UPDATE desk_inbox SET resolved_at=?2,resolution='superseded' WHERE id=?1 AND resolved_at IS NULL",params![event_id,now])?;tx.execute("INSERT INTO loose_changes(item_id,version,cycle,actor,action,at,request_key) VALUES(?1,?2,?3,'system','check_expired',?4,?5)",params![id,old.version+1,old.cycle,now,format!("expire:{id}:{event_id}")])?;let item=tx.query_row(&format!("{SELECT} WHERE id=?1"),[id],row)?;tx.commit()?;Ok(Some(item))})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
    fn checks_have_deadline_and_expire_once() {
        let store = Store::open_in_memory().unwrap();
        let now = "2026-12-15T10:00:00Z";
        let item = store
            .track_open_thread("acra", "check", None, None, None, now, "check-create")
            .unwrap();
        assert!(
            store
                .issue_open_thread_check(
                    &item.id,
                    item.version,
                    "event-1",
                    "2026-12-16T10:00:00Z",
                    now
                )
                .unwrap()
        );
        assert!(
            !store
                .issue_open_thread_check(
                    &item.id,
                    item.version,
                    "event-1",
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
        let expired = store
            .expire_open_thread_check(&item.id, "event-1", "2026-12-16T10:00:00Z")
            .unwrap()
            .unwrap();
        assert_eq!(expired.phase, "scheduled");
        assert_eq!(expired.checks, 1);
        assert!(
            store
                .expire_open_thread_check(&item.id, "event-1", "2026-12-17T10:00:00Z")
                .unwrap()
                .is_none()
        );
    }
}
