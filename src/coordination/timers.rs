//! Project source changes in the same transaction, including writes from other processes.
use rusqlite::Connection;

pub(crate) fn install(conn: &Connection) -> rusqlite::Result<()> {
    let tx = conn.unchecked_transaction()?;
    project(&tx, "not_started", "tasks", "status, notifications_json", "id",
        "SELECT 'start:'||id, 'not_started', session_id, id,
            coalesce(strftime('%Y-%m-%dT%H:%M:%S', coalesce((SELECT max(created_at) FROM board_events
                WHERE thread_id=t.thread_id AND event_type='task.dispatched'), created_at),
                CASE WHEN nags=0 THEN '+120 seconds' ELSE '+600 seconds' END),''), created_at
         FROM (SELECT *, (SELECT count(*) FROM json_each(notifications_json)
                 WHERE value->>'kind'='not_started') AS nags FROM tasks WHERE @filter) t
         WHERE status IN ('todo','in_progress','blocked') AND nags<2
           AND NOT EXISTS (SELECT 1 FROM json_each(notifications_json) WHERE value->>'kind'='blocked')")?;
    tx.execute_batch(
        "CREATE TRIGGER IF NOT EXISTS due_dispatch AFTER INSERT ON board_events
        WHEN NEW.event_type='task.dispatched' BEGIN
        UPDATE due_rows SET due_at=coalesce(strftime('%Y-%m-%dT%H:%M:%S', NEW.created_at,
            CASE WHEN EXISTS (SELECT 1 FROM tasks t, json_each(t.notifications_json) n
                WHERE t.id=due_rows.subject AND n.value->>'kind'='not_started')
                THEN '+600 seconds' ELSE '+120 seconds' END),'')
        WHERE key IN (SELECT 'start:'||id FROM tasks WHERE thread_id=NEW.thread_id)
          AND done_at IS NULL; END;",
    )?;
    project(
        &tx,
        "invisible_ask",
        "sessions",
        "status, settled_at, updated_at",
        "id",
        "SELECT 'ask:'||id, 'invisible_ask', coalesce(agent_id,''), id,
            coalesce(strftime('%Y-%m-%dT%H:%M:%S',updated_at,'+60 seconds'),''), updated_at
         FROM sessions WHERE @filter AND status='waiting_for_input' AND settled_at IS NULL
            AND id NOT LIKE '%/lanes/%'",
    )?;
    project(&tx, "owed_reply", "message_deliveries", "awaiting_reply, nagged_at, nag_count", "event_id,recipient",
        "SELECT 'owed:'||json_array(event_id,recipient), 'owed_reply', recipient_id,event_id,
            coalesce(strftime('%Y-%m-%dT%H:%M:%S',coalesce(nagged_at,awaiting_reply),'+20 minutes'),''), queued_at
         FROM message_deliveries WHERE @filter AND recipient_kind='agent'
            AND awaiting_reply IS NOT NULL AND nag_count<2")?;
    // Idle or waiting sessions can escalate earlier than a running worker.
    let first = super::tasks::WAITING_ESCALATE_MINUTES.min(super::tasks::STALL_FLOOR_MINUTES);
    project(&tx, "heartbeat", "tasks", "status, last_progress_at, stalled_spell", "id",
        &format!("SELECT 'heartbeat:'||id, 'heartbeat', session_id, id,
            coalesce(strftime('%Y-%m-%dT%H:%M:%S',last_progress_at,'+{first} minutes'),''), created_at
         FROM tasks WHERE @filter AND status='in_progress'
           AND (last_progress_at IS NULL OR stalled_spell IS NOT last_progress_at)"))?;
    project(&tx,"group_unanswered","message_deliveries","delivered_at, retry_at, recipient, recipient_id", "event_id,recipient",
        "SELECT 'unanswered:'||json_array(event_id,recipient), 'group_unanswered',recipient_id,event_id,
             coalesce(retry_at,''),queued_at FROM message_deliveries WHERE @filter
             AND recipient_kind='group_unanswered' AND delivered_at IS NULL")?;
    blocked_idle(&tx)?;
    backfill_limit_resume(&tx)?;
    tx.commit()
}

fn backfill_limit_resume(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "INSERT OR IGNORE INTO due_rows(key,kind,owner,subject,due_at,payload_json,created_at)
         SELECT 'limit-resume:'||id, 'limit_resume', session_id, id,
             coalesce(strftime('%Y-%m-%dT%H:%M:%S', json_extract(blocked_reason,'$.resets_at'), 'unixepoch'), updated_at),
             CASE WHEN json_extract(blocked_reason,'$.profile') IS NULL
                  THEN json_object('resume_attempts',0)
                  ELSE json_object('profile',json_extract(blocked_reason,'$.profile'),'resume_attempts',0)
             END,
             updated_at
         FROM tasks
         WHERE status='blocked'
           AND session_id <> ''
           AND json_extract(blocked_reason,'$.kind')='limit'
           AND json_extract(blocked_reason,'$.resets_at') IS NOT NULL",
    )
}

// Due from entering blocked, not from later writes; a status change restarts the clock.
fn blocked_idle(conn: &Connection) -> rusqlite::Result<()> {
    if conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' AND name='due_blocked_idle')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(());
    }
    let after = super::tasks::BLOCKED_SURFACE_HOURS;
    let row = |id: &str, since: &str| {
        format!(
            "'blocked:'||{id}, 'blocked_idle', '', {id},
            coalesce(strftime('%Y-%m-%dT%H:%M:%S', {since}, '+{after} hours'), ''), {since}"
        )
    };
    let insert = "INSERT INTO due_rows(key,kind,owner,subject,due_at,created_at)";
    let since = "coalesce((SELECT max(at) FROM task_transitions WHERE task_id=t.id AND to_status='blocked'), t.updated_at)";
    conn.execute_batch(&format!(
        "
        CREATE TRIGGER due_blocked_idle AFTER INSERT ON tasks WHEN NEW.status='blocked' BEGIN
            {insert} VALUES({new}) ON CONFLICT(key) DO NOTHING; END;
        CREATE TRIGGER due_blocked_idle_update AFTER UPDATE OF status ON tasks
        WHEN OLD.status IS NOT NEW.status BEGIN
            DELETE FROM due_rows WHERE key='blocked:'||OLD.id;
            {insert} SELECT {new} WHERE NEW.status='blocked'; END;
        CREATE TRIGGER due_blocked_idle_delete AFTER DELETE ON tasks BEGIN
            DELETE FROM due_rows WHERE key='blocked:'||OLD.id; END;
        {insert} SELECT {seed} FROM tasks t WHERE t.status='blocked' ON CONFLICT(key) DO NOTHING;",
        new = row("NEW.id", "NEW.updated_at"),
        seed = row("t.id", since)
    ))
}

// Only the first installation scans old rows. A completed key survives source rewrites.
fn project(
    conn: &Connection,
    kind: &str,
    table: &str,
    columns: &str,
    ids: &str,
    select: &str,
) -> rusqlite::Result<()> {
    let name = format!("due_{kind}");
    if conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' AND name=?1)",
        [&name],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(());
    }
    let filter = ids
        .split(',')
        .map(|id| format!("{id}=NEW.{id}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let insert = "INSERT INTO due_rows(key,kind,owner,subject,due_at,created_at)";
    let seed = select.replace("@filter", "1");
    let single = select.replace("@filter", &filter);
    let key = match kind {
        "not_started" => "'start:'||OLD.id",
        "invisible_ask" => "'ask:'||OLD.id",
        "owed_reply" => "'owed:'||json_array(OLD.event_id,OLD.recipient)",
        "heartbeat" => "'heartbeat:'||OLD.id",
        "group_unanswered" => "'unanswered:'||json_array(OLD.event_id,OLD.recipient)",
        _ => unreachable!(),
    };
    let remove = format!("DELETE FROM due_rows WHERE key={key} AND done_at IS NULL;");
    let write = format!("{insert} {single} ON CONFLICT(key) DO NOTHING;");
    conn.execute_batch(&format!("
        CREATE TRIGGER {name} AFTER INSERT ON {table} BEGIN {write} END;
        CREATE TRIGGER {name}_update AFTER UPDATE OF {columns} ON {table} BEGIN {remove} {write} END;
        CREATE TRIGGER {name}_delete AFTER DELETE ON {table} BEGIN {remove} END;
        {insert} {seed} ON CONFLICT(key) DO NOTHING;"))
}
