//! Schema for the coordination control plane.
//!
//! The DDL lives with the domain it describes rather than in [`crate::store`].
//! That module owns the CONNECTION and runs each domain's `ensure` in order; it
//! deliberately does not own the table definitions, because a table's shape is a
//! fact about its subsystem, and centralising the SQL there made the store look
//! like it was the coordination plane's private database.
//!
//! Every statement is `IF NOT EXISTS`, so opening an existing database is a no-op.

use rusqlite::Connection;

pub fn ensure(connection: &Connection) -> Result<(), rusqlite::Error> {
    connection.execute_batch(
        r#"CREATE TABLE IF NOT EXISTS agent_profiles (
             agent_id TEXT PRIMARY KEY NOT NULL,
             profile TEXT NOT NULL
         );

         CREATE TABLE IF NOT EXISTS agent_desk_profiles (
             agent_id TEXT PRIMARY KEY NOT NULL,
             profile TEXT NOT NULL
         );

         CREATE TABLE IF NOT EXISTS agent_context_limits (
             agent_id TEXT PRIMARY KEY NOT NULL,
             max_context_tokens INTEGER NOT NULL
         );

         CREATE TABLE IF NOT EXISTS tool_modes (
             scope TEXT NOT NULL,
             id TEXT NOT NULL,
             mode TEXT NOT NULL,
             PRIMARY KEY (scope, id)
         );
         DROP TABLE IF EXISTS agent_tool_modes;

         CREATE TABLE IF NOT EXISTS agent_nicknames (
             agent_id TEXT PRIMARY KEY NOT NULL,
             nickname TEXT NOT NULL
         );

         DROP TABLE IF EXISTS agent_last_message;
         CREATE TABLE IF NOT EXISTS agent_last_dm (
             agent_id TEXT PRIMARY KEY NOT NULL,
             text TEXT NOT NULL,
             at_ms INTEGER NOT NULL,
             from_side TEXT NOT NULL
         );

         CREATE TABLE IF NOT EXISTS agent_colors (
             agent_id TEXT PRIMARY KEY NOT NULL,
             color TEXT NOT NULL
         );

         CREATE TABLE IF NOT EXISTS agent_shapes (
             agent_id TEXT PRIMARY KEY NOT NULL,
             shape TEXT NOT NULL
         );

         CREATE TABLE IF NOT EXISTS agent_characters (
             agent_id TEXT PRIMARY KEY NOT NULL,
             character TEXT NOT NULL
         );

         CREATE TABLE IF NOT EXISTS agent_channels (
             agent_id TEXT NOT NULL,
             channel TEXT NOT NULL,
             enabled INTEGER NOT NULL DEFAULT 1,
             quiet_hours INTEGER NOT NULL DEFAULT 1,
             PRIMARY KEY (agent_id, channel)
         );

         CREATE TABLE IF NOT EXISTS agent_reach_policy (
             agent_id TEXT NOT NULL,
             kind TEXT NOT NULL,
             channels TEXT NOT NULL,
             PRIMARY KEY (agent_id, kind)
         );

         CREATE TABLE IF NOT EXISTS agents (
             id TEXT PRIMARY KEY NOT NULL,
             display_name TEXT NOT NULL,
             handle TEXT NOT NULL UNIQUE,
             kind TEXT NOT NULL,
             status TEXT NOT NULL,
             role TEXT NOT NULL,
             capabilities_json TEXT NOT NULL,
             created_at TEXT NOT NULL,
             updated_at TEXT NOT NULL,
             last_heartbeat_at TEXT
         );


         CREATE TABLE IF NOT EXISTS board_threads (
             id TEXT PRIMARY KEY NOT NULL,
             scope TEXT NOT NULL,
             subject_id TEXT,
             title TEXT NOT NULL,
             created_at TEXT NOT NULL,
             archived_at TEXT
         );

         CREATE TABLE IF NOT EXISTS board_participants (
             thread_id TEXT NOT NULL REFERENCES board_threads(id) ON DELETE CASCADE,
             actor_id TEXT NOT NULL,
             actor_kind TEXT NOT NULL,
             PRIMARY KEY (thread_id, actor_id)
         );
         CREATE INDEX IF NOT EXISTS board_participants_actor
             ON board_participants(actor_id, actor_kind, thread_id);

         CREATE TABLE IF NOT EXISTS board_events (
             event_id TEXT PRIMARY KEY NOT NULL,
             thread_id TEXT NOT NULL REFERENCES board_threads(id) ON DELETE CASCADE,
             partition_key TEXT NOT NULL,
             sequence INTEGER NOT NULL,
             event_type TEXT NOT NULL,
             actor_kind TEXT NOT NULL,
             actor_id TEXT NOT NULL,
             payload_version INTEGER NOT NULL,
             payload_json TEXT NOT NULL,
             causation_id TEXT,
             correlation_id TEXT,
             idempotency_key TEXT NOT NULL,
             created_at TEXT NOT NULL,
             UNIQUE (partition_key, sequence),
             UNIQUE (thread_id, actor_id, idempotency_key)
         );
         CREATE INDEX IF NOT EXISTS board_events_thread_sequence
             ON board_events(thread_id, sequence);

         -- The task board. A task is the unit of work; each task owns one board
         -- thread (its message room) so the agents on that task can talk without
         -- a global room every participant has to read.
         CREATE TABLE IF NOT EXISTS tasks (
             id TEXT PRIMARY KEY NOT NULL,
             title TEXT NOT NULL,
             description TEXT NOT NULL,
             status TEXT NOT NULL,
             priority INTEGER NOT NULL DEFAULT 0,
             created_by_kind TEXT NOT NULL,
             created_by_id TEXT NOT NULL,
             created_at TEXT NOT NULL,
             updated_at TEXT NOT NULL,
             completed_at TEXT,
             -- The board thread that IS this task's message room. Derived from
             -- the id so it can never drift from the task it belongs to.
             thread_id TEXT NOT NULL,
             -- Dispatch state. This used to live in a parallel JSON store that
             -- duplicated the board; one task store means the board and the
             -- dispatcher read and write the same row. The *_json columns hold
             -- the same shapes the JSON record serialized.
             session_id TEXT NOT NULL DEFAULT '',
             handoff_json TEXT,
             handoff_mode TEXT NOT NULL DEFAULT 'resume',
             reporting_session TEXT,
             dispatch_failures INTEGER NOT NULL DEFAULT 0,
             result_json TEXT,
             notifications_json TEXT NOT NULL DEFAULT '[]',
             owned_paths_json TEXT NOT NULL DEFAULT '[]',
             -- Inference profile the target session should run on. Set by the
             -- dispatcher; NULL leaves the session's own model alone.
             profile TEXT,
             plan TEXT NOT NULL DEFAULT '',
             work_plan_json TEXT NOT NULL DEFAULT '[]',
             superseded_by TEXT,
             goal_id TEXT,
             last_progress_at TEXT,
             expected_minutes INTEGER,
             -- The chat the task reports back to (`group:<id>` or a
             -- `direct:<thread>` id), captured at claim time. NULL keeps the
             -- old behaviour: nothing mirrors into a chat.
             origin_thread TEXT,
             -- The last approval/question attention id already mirrored to
             -- origin_thread, so each request posts once.
             origin_attention TEXT,
             -- The board event carrying that mirrored card, so its outcome can
             -- be stamped without a payload scan.
             origin_attention_event TEXT,
             blocked_reason TEXT,
             stalled_spell TEXT
         );
         CREATE INDEX IF NOT EXISTS tasks_status_priority
             ON tasks(status, priority DESC, created_at);
         CREATE INDEX IF NOT EXISTS tasks_thread
             ON tasks(thread_id);

         CREATE TABLE IF NOT EXISTS task_transitions (
             task_id TEXT NOT NULL,
             from_status TEXT NOT NULL,
             to_status TEXT NOT NULL,
             actor TEXT NOT NULL,
             reason_json TEXT,
             at TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS task_transitions_task
             ON task_transitions(task_id, at);

         -- A goal is the user's whole outcome; tasks link to it by goal_id.
         CREATE TABLE IF NOT EXISTS goals (
             id TEXT PRIMARY KEY NOT NULL,
             title TEXT NOT NULL,
             outcome TEXT NOT NULL,
             acceptance_json TEXT NOT NULL DEFAULT '[]',
             status TEXT NOT NULL DEFAULT 'open',
             requester TEXT NOT NULL DEFAULT '',
             created_at TEXT NOT NULL,
             closed_at TEXT,
             plan_json TEXT NOT NULL DEFAULT '{}'
         );

         -- The task ledger: one versioned record per task. The body is JSON so a
         -- new ledger field is additive; `version` is the optimistic-lock token.
         CREATE TABLE IF NOT EXISTS task_state (
             task_id TEXT PRIMARY KEY NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
             version INTEGER NOT NULL,
             state_json TEXT NOT NULL,
             updated_at TEXT NOT NULL
         );

         -- Directed edges between tasks. `kind` distinguishes a blocks edge (an
         -- ordering constraint) from a relates_to edge (context), so the board
         -- can draw both without inferring intent.
         CREATE TABLE IF NOT EXISTS task_links (
             from_task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
             to_task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
             kind TEXT NOT NULL,
             created_at TEXT NOT NULL,
             PRIMARY KEY (from_task_id, to_task_id, kind)
         );
         CREATE INDEX IF NOT EXISTS task_links_to ON task_links(to_task_id, kind);
         -- One row per holder of a task's session lease; the token only grows.
         CREATE TABLE IF NOT EXISTS session_leases (
             lease_id INTEGER PRIMARY KEY AUTOINCREMENT,
             task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
             session_id TEXT NOT NULL,
             agent_id TEXT NOT NULL,
             fencing_token INTEGER NOT NULL,
             acquired_at TEXT NOT NULL,
             released_at TEXT,
             release_reason TEXT
         );
         CREATE UNIQUE INDEX IF NOT EXISTS session_leases_open
             ON session_leases(task_id) WHERE released_at IS NULL;
         CREATE TABLE IF NOT EXISTS task_turns (
             id INTEGER PRIMARY KEY AUTOINCREMENT,
             task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
             agent_id TEXT NOT NULL,
             session_id TEXT NOT NULL,
             started_at TEXT NOT NULL,
             ended_at TEXT,
             snapshot TEXT NOT NULL DEFAULT '',
             files_json TEXT NOT NULL DEFAULT '[]',
             commits_json TEXT NOT NULL DEFAULT '[]'
         );
         CREATE INDEX IF NOT EXISTS task_turns_task ON task_turns(task_id, id);
         -- A handover is acknowledged by the incoming agent before the lease moves.
         CREATE TABLE IF NOT EXISTS handoffs (
             id TEXT PRIMARY KEY NOT NULL,
             task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
             from_agent TEXT NOT NULL,
             to_agent TEXT NOT NULL,
             done TEXT NOT NULL,
             next TEXT NOT NULL,
             risks TEXT NOT NULL DEFAULT '',
             files_json TEXT NOT NULL DEFAULT '[]',
             created_at TEXT NOT NULL,
             acked_at TEXT,
             escalated_at TEXT
         );
         CREATE INDEX IF NOT EXISTS handoffs_task ON handoffs(task_id, created_at);
         CREATE TABLE IF NOT EXISTS task_requesters (
             task_id TEXT PRIMARY KEY NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
             reply_to TEXT NOT NULL
         );

         -- Which agents are on a task, and what they own. Kept as a membership
         -- row with a removal timestamp rather than a hard delete: the record of
         -- who worked on a task outlives the assignment, and the roster is
         -- expected to change as Lead learns more about the work.
         CREATE TABLE IF NOT EXISTS task_agents (
             task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
             agent_id TEXT NOT NULL REFERENCES agents(id),
             role TEXT NOT NULL DEFAULT '',
             work_session_id TEXT,
             scope TEXT NOT NULL DEFAULT '',
             status TEXT NOT NULL DEFAULT 'pending',
             added_at TEXT NOT NULL,
             removed_at TEXT,
             PRIMARY KEY (task_id, agent_id)
         );
         CREATE INDEX IF NOT EXISTS task_agents_agent
             ON task_agents(agent_id, removed_at);

         -- Per-recipient delivery state for direct messages. A direct thread is a
         -- board thread with scope 'direct'; this table is what makes delivery
         -- durable, so a message accepted before a restart is still delivered
         -- after it, and a reconnect cannot deliver the same message twice.
         CREATE TABLE IF NOT EXISTS message_deliveries (
             event_id TEXT NOT NULL,
             recipient_kind TEXT NOT NULL,
             recipient_id TEXT NOT NULL,
             recipient TEXT NOT NULL,
             queued_at TEXT NOT NULL,
             delivered_at TEXT,
             read_at TEXT,
             attempts INTEGER NOT NULL DEFAULT 0,
             last_error TEXT,
             -- When a failed delivery may be tried again; NULL means now.
             retry_at TEXT,
             -- Set on a question or blocker until the recipient replies on the thread.
             awaiting_reply TEXT,
             nagged_at TEXT,
             nag_count INTEGER NOT NULL DEFAULT 0,
             -- A group wake closed without reaching the agent (moot or snoozed).
             skipped_at TEXT,
             PRIMARY KEY (event_id, recipient)
         );
         CREATE INDEX IF NOT EXISTS message_deliveries_pending
             ON message_deliveries(recipient, delivered_at);

         -- Per-agent coordination memory. Each agent records what it dispatched,
         -- what came back, and what it learned, so recall ("have I done this
         -- before, and how did it go") is a query rather than a re-read of every
         -- transcript. This is MEMORY, not status: a task's authoritative state
         -- lives in `tasks`.
         CREATE TABLE IF NOT EXISTS agent_board (
             id INTEGER PRIMARY KEY AUTOINCREMENT,
             agent_id TEXT NOT NULL,
             kind TEXT NOT NULL,
             session_id TEXT,
             workspace TEXT,
             summary TEXT NOT NULL,
             -- Links a dispatch to its later report.
             correlation_id TEXT,
             created_at TEXT NOT NULL,
             folder TEXT
         );
         CREATE INDEX IF NOT EXISTS agent_board_agent_created
             ON agent_board(agent_id, created_at DESC);
         CREATE INDEX IF NOT EXISTS agent_board_agent_workspace
             ON agent_board(agent_id, workspace);
         CREATE INDEX IF NOT EXISTS tasks_goal ON tasks(goal_id);
         CREATE INDEX IF NOT EXISTS task_agents_session ON task_agents(work_session_id);

         -- Group threads: board threads with scope 'group'. The meta row holds
         -- the lead agent; replies are claimed per post so one agent answers a
         -- post at most once.
         CREATE TABLE IF NOT EXISTS group_meta (
             thread_id TEXT PRIMARY KEY REFERENCES board_threads(id) ON DELETE CASCADE,
             lead_agent TEXT,
             created_by TEXT NOT NULL,
             created_at TEXT NOT NULL,
             archived_at TEXT
         );
         CREATE TABLE IF NOT EXISTS group_replies (
             post_event_id TEXT NOT NULL,
             agent_id TEXT NOT NULL,
             reply_event_id TEXT NOT NULL,
             claimed_at TEXT NOT NULL,
             PRIMARY KEY (post_event_id, agent_id)
         );

         -- Agent watches: shell scripts the daemon runs for an owner; new
         -- output wakes the owner's desk with a [watch] envelope.
         CREATE TABLE IF NOT EXISTS agent_watches (
             id TEXT PRIMARY KEY,
             owner TEXT NOT NULL,
             name TEXT NOT NULL,
             mode TEXT NOT NULL,
             script_path TEXT NOT NULL,
             interval_secs INTEGER NOT NULL DEFAULT 300,
             filter TEXT,
             max_wakes_per_day INTEGER NOT NULL DEFAULT 48,
             quiet_start TEXT,
             quiet_end TEXT,
             enabled INTEGER NOT NULL DEFAULT 1,
             status TEXT NOT NULL DEFAULT 'idle',
             last_error TEXT,
             last_run_at TEXT,
             last_fired_at TEXT,
             last_output TEXT,
             pending TEXT,
             consecutive_failures INTEGER NOT NULL DEFAULT 0,
             created_at TEXT NOT NULL,
             updated_at TEXT NOT NULL,
             UNIQUE(owner, name)
         );
         CREATE TABLE IF NOT EXISTS agent_watch_events (
             id INTEGER PRIMARY KEY AUTOINCREMENT,
             watch_id TEXT NOT NULL REFERENCES agent_watches(id) ON DELETE CASCADE,
             kind TEXT NOT NULL,
             at TEXT NOT NULL,
             excerpt TEXT
         );
         CREATE INDEX IF NOT EXISTS agent_watch_events_by_watch
             ON agent_watch_events(watch_id, at);
         CREATE TABLE IF NOT EXISTS session_followups (
             id TEXT PRIMARY KEY,
             session_id TEXT NOT NULL,
             owner TEXT,
             due_at TEXT NOT NULL,
             note TEXT NOT NULL,
             created_at TEXT NOT NULL,
             delivered_at TEXT,
             error TEXT
         );
         CREATE INDEX IF NOT EXISTS session_followups_due
             ON session_followups(delivered_at, due_at);
         CREATE TABLE IF NOT EXISTS desk_fallbacks (
             key TEXT PRIMARY KEY,
             desk TEXT NOT NULL,
             session_id TEXT NOT NULL,
             what TEXT NOT NULL,
             event_index INTEGER NOT NULL,
             body TEXT NOT NULL,
             extra_json TEXT NOT NULL,
             created_at TEXT NOT NULL,
             due_at TEXT NOT NULL,
             done_at TEXT
         );
         CREATE INDEX IF NOT EXISTS desk_fallbacks_due
             ON desk_fallbacks(done_at, due_at);
         CREATE TABLE IF NOT EXISTS desk_inbox (
             id TEXT PRIMARY KEY,
             agent_id TEXT NOT NULL,
             kind TEXT NOT NULL,
             thread_id TEXT,
             reply_thread TEXT,
             source_ref TEXT,
             priority INTEGER NOT NULL DEFAULT 0,
             is_mention INTEGER NOT NULL DEFAULT 0,
             summary TEXT NOT NULL,
             payload_json TEXT NOT NULL DEFAULT '{}',
             deadline_at TEXT,
             wake INTEGER NOT NULL DEFAULT 1,
             created_at TEXT NOT NULL,
             updated_at TEXT NOT NULL,
             delivered_at TEXT,
             presented_at TEXT,
             resolved_at TEXT,
             resolution TEXT,
             attempts INTEGER NOT NULL DEFAULT 0,
             settled_via TEXT,
             settled_link TEXT
         );
         CREATE INDEX IF NOT EXISTS desk_inbox_open
             ON desk_inbox(agent_id, resolved_at);
         CREATE INDEX IF NOT EXISTS desk_inbox_thread
             ON desk_inbox(agent_id, thread_id, resolved_at);
         CREATE INDEX IF NOT EXISTS desk_inbox_source
             ON desk_inbox(agent_id, source_ref);
         CREATE INDEX IF NOT EXISTS desk_inbox_pending
             ON desk_inbox(resolved_at, presented_at, created_at);
         CREATE TABLE IF NOT EXISTS open_threads (
             id TEXT PRIMARY KEY NOT NULL,
             owner TEXT NOT NULL,
             title TEXT NOT NULL,
             origin_message TEXT,
             thread_id TEXT,
             state TEXT NOT NULL CHECK(state IN ('open','tasked','asked','done','dropped','dormant')),
             next_check_at TEXT NOT NULL,
             checks INTEGER NOT NULL DEFAULT 0,
             chases INTEGER NOT NULL DEFAULT 0,
             task_id TEXT,
             settled_via TEXT,
             settled_link TEXT,
             version INTEGER NOT NULL DEFAULT 1,
             cycle INTEGER NOT NULL DEFAULT 1,
             phase TEXT NOT NULL DEFAULT 'scheduled',
             snoozes INTEGER NOT NULL DEFAULT 0,
             check_event TEXT,
             check_inbox_id TEXT,
             check_version INTEGER,
             asked_message TEXT,
             chase_due_at TEXT,
             action_requested INTEGER NOT NULL DEFAULT 0,
             queued_at TEXT,
             asked_at TEXT,
             reply_message TEXT,
             park_reason TEXT,
             next_attempt_at TEXT,
             detail TEXT,
             completion_note TEXT,
             kind TEXT NOT NULL DEFAULT 'thread',
             ref TEXT,
             rung INTEGER NOT NULL DEFAULT 0,
             last_error TEXT,
             created_at TEXT NOT NULL,
             updated_at TEXT
         );
         CREATE UNIQUE INDEX IF NOT EXISTS open_threads_origin ON open_threads(origin_message) WHERE origin_message IS NOT NULL;
         CREATE UNIQUE INDEX IF NOT EXISTS open_threads_kind_ref ON open_threads(kind, ref) WHERE kind <> 'thread';
         CREATE INDEX IF NOT EXISTS open_threads_due ON open_threads(state, next_check_at);
         CREATE INDEX IF NOT EXISTS open_threads_task ON open_threads(task_id);
         CREATE INDEX IF NOT EXISTS open_threads_owner_state ON open_threads(owner,state);
         CREATE INDEX IF NOT EXISTS open_threads_asked ON open_threads(asked_message);
         CREATE INDEX IF NOT EXISTS open_threads_state_phase_next ON open_threads(state,phase,next_attempt_at,id);
         CREATE INDEX IF NOT EXISTS open_threads_state_chase ON open_threads(state,chase_due_at,id);
         CREATE TABLE IF NOT EXISTS tool_intents (
             request_key TEXT PRIMARY KEY, agent_id TEXT NOT NULL, inbox_ids TEXT NOT NULL,
             exec_name TEXT NOT NULL, destination TEXT, status TEXT NOT NULL,
             result_json TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS loose_changes (
             item_id TEXT NOT NULL, version INTEGER NOT NULL, cycle INTEGER NOT NULL,
             actor TEXT NOT NULL, action TEXT NOT NULL, at TEXT NOT NULL,
             request_key TEXT NOT NULL UNIQUE, payload_hash TEXT, PRIMARY KEY(item_id,version)
         );
         CREATE TABLE IF NOT EXISTS loose_origins (
             inbox_id TEXT NOT NULL, message_id TEXT NOT NULL, owner TEXT NOT NULL,
             thread_id TEXT, eligible INTEGER NOT NULL, PRIMARY KEY(inbox_id,message_id)
         );
         CREATE TABLE IF NOT EXISTS loose_reviews (
             owner TEXT NOT NULL, local_day TEXT NOT NULL, cutoff TEXT NOT NULL,
             event_id TEXT NOT NULL, candidates_json TEXT NOT NULL,
             PRIMARY KEY(owner,local_day)
         );
         CREATE INDEX IF NOT EXISTS loose_origins_owner
             ON loose_origins(owner,inbox_id,message_id);
         CREATE INDEX IF NOT EXISTS loose_reviews_event ON loose_reviews(event_id);
         CREATE TABLE IF NOT EXISTS attention_posts (
             post_key TEXT PRIMARY KEY, local_day TEXT NOT NULL, slot INTEGER NOT NULL CHECK(slot BETWEEN 1 AND 3),
             owner TEXT NOT NULL, thread_id TEXT NOT NULL, status TEXT NOT NULL,
             event_id TEXT UNIQUE, created_at TEXT NOT NULL, sent_at TEXT,
             UNIQUE(local_day,owner), UNIQUE(local_day,slot)
         );
         CREATE TABLE IF NOT EXISTS attention_items (
             post_key TEXT NOT NULL, kind TEXT NOT NULL, item_id TEXT NOT NULL,
             cycle INTEGER NOT NULL, rung TEXT NOT NULL, posted_version INTEGER,
             PRIMARY KEY(post_key,kind,item_id), UNIQUE(kind,item_id,cycle,rung)
         );
         CREATE UNIQUE INDEX IF NOT EXISTS desk_inbox_open_thread_source
             ON desk_inbox(agent_id,source_ref) WHERE source_ref IS NOT NULL AND kind LIKE 'loose_%';

         CREATE TABLE IF NOT EXISTS group_rounds (
             round_id TEXT PRIMARY KEY,
             thread_id TEXT NOT NULL,
             lead_agent TEXT NOT NULL,
             opened_at TEXT NOT NULL,
             latest_event_id TEXT NOT NULL,
             lead_acked_at TEXT,
             lead_decision TEXT,
             failover_count INTEGER NOT NULL DEFAULT 0,
             status TEXT NOT NULL DEFAULT 'open',
             assigned_by TEXT
         );
         CREATE TABLE IF NOT EXISTS group_roles (
             thread_id TEXT NOT NULL REFERENCES board_threads(id) ON DELETE CASCADE,
             agent_id TEXT NOT NULL,
             scope TEXT NOT NULL,
             set_by TEXT NOT NULL,
             updated_at TEXT NOT NULL,
             PRIMARY KEY (thread_id, agent_id)
         );
         CREATE INDEX IF NOT EXISTS group_rounds_thread_status
             ON group_rounds(thread_id, status);
         CREATE TABLE IF NOT EXISTS group_snoozes (
             agent_id TEXT NOT NULL,
             thread_id TEXT NOT NULL,
             until_at TEXT,
             created_at TEXT NOT NULL,
             PRIMARY KEY (agent_id, thread_id)
         );
         CREATE TABLE IF NOT EXISTS agent_desk_settings (
             agent_id TEXT PRIMARY KEY,
             max_parallel INTEGER NOT NULL,
             source TEXT NOT NULL DEFAULT 'auto',
             basis_profile TEXT,
             basis_window INTEGER,
             updated_at TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS desk_overflow (
             agent_id TEXT PRIMARY KEY,
             policy TEXT NOT NULL DEFAULT 'defer',
             cap_pressure_at TEXT,
             updated_at TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS slot_claims (
             id TEXT PRIMARY KEY,
             agent_id TEXT NOT NULL,
             requested_for TEXT,
             status TEXT NOT NULL DEFAULT 'waiting',
             granted_at TEXT,
             expires_at TEXT,
             consumed_at TEXT,
             created_at TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS slot_claims_agent_status
             ON slot_claims(agent_id, status, created_at);
         CREATE TABLE IF NOT EXISTS session_progress (
             session_id TEXT PRIMARY KEY,
             agent_id TEXT,
             tool_rounds INTEGER NOT NULL DEFAULT 0,
             last_reported_round INTEGER NOT NULL DEFAULT 0,
             turn_start_round INTEGER NOT NULL DEFAULT 0,
             updated_at TEXT NOT NULL
         );
"#,
    )
}
