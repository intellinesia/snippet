use std::collections::{BTreeMap, HashMap};

use serde_json::{Map, Value, json};

use crate::llm::NativeToolDefinition;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeatRole {
    Work,
    Desk,
    Lane,
    Lead,
}

pub struct Act {
    pub action: &'static str,
    pub tool: &'static str,
    pub fixed: Option<&'static str>,
    pub op: bool,
    pub compat: bool,
    pub about: &'static str,
}

pub struct Surface {
    pub name: &'static str,
    pub intro: &'static str,
    pub acts: &'static [Act],
}

const fn act(action: &'static str, tool: &'static str, about: &'static str) -> Act {
    Act {
        action,
        tool,
        fixed: None,
        op: false,
        compat: false,
        about,
    }
}

const fn compat(action: &'static str, tool: &'static str, about: &'static str) -> Act {
    Act {
        action,
        tool,
        fixed: None,
        op: false,
        compat: true,
        about,
    }
}

const fn fixed(
    action: &'static str,
    tool: &'static str,
    value: &'static str,
    about: &'static str,
) -> Act {
    Act {
        action,
        tool,
        fixed: Some(value),
        op: false,
        compat: false,
        about,
    }
}

const fn op(action: &'static str, tool: &'static str, about: &'static str) -> Act {
    Act {
        action,
        tool,
        fixed: None,
        op: true,
        compat: false,
        about,
    }
}

const WEB: Surface = Surface {
    name: "web",
    intro: "Search the web or read a URL.",
    acts: &[
        act(
            "search",
            "web_search",
            "search the web for current facts, docs, errors and releases.",
        ),
        act(
            "read",
            "web_read",
            "fetch the full text of one URL, usually a search result.",
        ),
    ],
};

const PROCESS: Surface = Surface {
    name: "process",
    intro: "Processes and file watches.",
    acts: &[
        fixed(
            "list",
            "manage_process",
            "list",
            "running processes; all includes other sessions.",
        ),
        fixed(
            "log",
            "manage_process",
            "log",
            "tail a process log.",
        ),
        fixed(
            "wait",
            "manage_process",
            "wait",
            "wait for exit or a log match, with timeout; don't sleep.",
        ),
        fixed(
            "kill",
            "manage_process",
            "kill",
            "stop a process.",
        ),
        fixed(
            "watch",
            "monitor",
            "add",
            "wake on new file text matching filter ([file_watch]).",
        ),
        fixed(
            "unwatch",
            "monitor",
            "remove",
            "remove a watch by id, path or label.",
        ),
        fixed("watches", "monitor", "list", "list watches."),
    ],
};

const PRESENT: Surface = Surface {
    name: "present",
    intro: "Show here or prepare a message item.",
    acts: &[
        act(
            "show",
            "present_file",
            "show a file in this session; title creates an artifact, artifact_id adds a version.",
        ),
        act(
            "share",
            "share_artifact",
            "send a standalone card. For a message with items, start a body line with each meta tag.",
        ),
        act(
            "upload",
            "upload_file",
            "store a local file, unsent -> ref for a message item, a tag starting its own line: <meta id=f ref=REF attach>.",
        ),
    ],
};

const CANVAS: Surface = Surface {
    name: "canvas",
    intro: "Blitz HTML canvas: max 4000x8000px, scale .25–3. CSS block/inline/flex/grid, abs/rel, borders/radii, shadows, gradients, transforms. Inline SVG: text needs fill/font-family; no foreignObject or external <use>. Raster data:image/* only. No JS, external URLs, filters, animation, sticky, subgrid or non-Latin (emoji OK). Avoid select, input placeholder, text-overflow:ellipsis, background-clip:text. Frame bg: full-height div. set_html keeps data-cv-id.",
    acts: &[
        act(
            "read",
            "canvas_read",
            "read frames or ops.",
        ),
        act(
            "apply",
            "canvas_apply",
            "atomic ops -> rev, created_ids, canvas: links.",
        ),
        act(
            "thumbnail",
            "canvas_thumbnail",
            "render frame PNG into context; scale .25–3.",
        ),
        act(
            "create",
            "canvas_create",
            "create a titled canvas -> canvas_id.",
        ),
        act(
            "list",
            "canvas_list",
            "list canvases (id, title, frames, rev, updated_at).",
        ),
        op(
            "pins",
            "canvas_pins",
            "list, reply to or resolve pins.",
        ),
    ],
};

const DELEGATE: Surface = Surface {
    name: "delegate",
    intro: "Background lanes and their profiles.",
    acts: &[
        act(
            "run",
            "delegate_task",
            "brief a new lane or message one by lane_id.",
        ),
        act(
            "cancel",
            "cancel_delegated_task",
            "stop a lane and retake its scope.",
        ),
        act(
            "profiles",
            "list_profiles",
            "list lane inference profiles.",
        ),
    ],
};

const SKILL: Surface = Surface {
    name: "skill",
    intro: "Search or load Agent Skills.",
    acts: &[
        act(
            "search",
            "search_skills",
            "find an installed skill (playbook) for a procedure.",
        ),
        act("load", "skill", "load a skill's full instructions by name."),
    ],
};

const MESSAGE: Surface = Surface {
    name: "message",
    intro: "Chat and push alerts.",
    acts: &[
        act(
            "send",
            "send_agent_message",
            "DM: copy incoming reply_to as to; reply_to is the exact message event id.",
        ),
        act(
            "task",
            "post_task_coordination",
            "Post to the named task room; to names who acts. Not a verdict.",
        ),
        op(
            "group",
            "group_thread",
            "Threaded post: exact in_reply_to and reply_stage (status, clarification, answer).",
        ),
        act(
            "unsend",
            "unsend_message",
            "Unsend your post within 30 min; no notice.",
        ),
        act("questions", "desk_questions", "your open DM questions, oldest first."),
        act("withdraw", "withdraw_desk_question", "withdraw a resolved DM ask; never grants consent."),
        act("push", "ping_user", "Phone notification."),
    ],
};

const READ: Surface = Surface {
    name: "read",
    intro: "Read chats and work.",
    acts: &[
        act(
            "chats",
            "chats",
            "recent chats with unread counts.",
        ),
        act(
            "thread",
            "read_chat",
            "Chat by thread_id; read.agent takes a peer.",
        ),
        act(
            "item",
            "read_item",
            "open one item that came with a message.",
        ),
        act(
            "agent",
            "read_agent_thread",
            "DM with an agent or human.",
        ),
        act(
            "room",
            "read_coordination_thread",
            "room messages.",
        ),
        act("inbox", "read_agent_inbox", "an agent's inbox items."),
        act(
            "board",
            "read_coordination_board",
            "Recent board entries.",
        ),
        fixed("groups", "group_thread", "list", "your groups."),
        fixed(
            "group",
            "group_thread",
            "read",
            "newest group posts.",
        ),
        act("mark", "mark_channel_read", "bookmark a group."),
        act(
            "session",
            "inspect_session",
            "session state and activity.",
        ),
        act("sessions", "list_sessions", "Recent sessions; use next_offset to page."),
    ],
};

const TASK: Surface = Surface {
    name: "task",
    intro: "Inspect and manage tasks.",
    acts: &[
        op("checklist", "task_checklist", "read or update agreed outcomes at the current revision."),
        act(
            "report",
            "report_mission_task",
            "Report done, blocked or failed on your task, with evidence.",
        ),
        act(
            "ledger",
            "task_ledger",
            "read ledger and version.",
        ),
        act(
            "update",
            "update_task_state",
            "patch ledger using its expected_version.",
        ),
        act(
            "pass",
            "pass_turn",
            "Pass the turn with done, next, risks.",
        ),
        act(
            "invite",
            "invite_task_agent",
            "invite a specialist with a full brief.",
        ),
        act(
            "review",
            "submit_review",
            "Assigned verdict only; requester gives human verdict.",
        ),
        act(
            "answer",
            "answer_session",
            "answer a session's pending question for the user.",
        ),
        act(
            "session",
            "steer_session",
            "steer a managed session: model, hand-off.",
        ),
        act(
            "follow_up",
            "file_follow_up_task",
            "file a follow-up that starts after yours.",
        ),
        act(
            "hand_off",
            "hand_off_session",
            "hand the whole session to another agent.",
        ),
        act(
            "inspect",
            "inspect_task",
            "Task status, brief and result.",
        ),
        act(
            "list",
            "view_task_board",
            "every open task and those finished in the last day.",
        ),
        act(
            "claim",
            "claim_and_dispatch_task",
            "claim an offered task and dispatch it to a work session.",
        ),
        act(
            "decline",
            "decline_task",
            "decline an offered task with a reason.",
        ),
        act("start", "start_task", "start scoped work with a ticket brief, not a chat reply; keep the returned task and session ids."),
        fixed(
            "cancel",
            "settle_blocked_task",
            "cancel",
            "cancel an open task you own (task_id, reason).",
        ),
        fixed(
            "retry",
            "settle_blocked_task",
            "retry",
            "requeue blocked work you own.",
        ),
        compat(
            "settle",
            "settle_blocked_task",
            "compat alias for retry/cancel.",
        ),
    ],
};

const CODE: Surface = Surface {
    name: "code",
    intro: "Run a script that calls your tools: many steps (or concurrent Promise.all batches) in one round trip, and only what it returns comes back. Call bash, change_files and view_image directly for single steps, file edits, or standalone image views; use code for multi-step chains, loops, parallel batches, or filtering large output.",
    acts: &[
        act("run", "code_run", "run JavaScript that calls your tools."),
        act(
            "resume",
            "code_resume",
            "continue a paused run with your answer, or rerun it with edited code.",
        ),
        act(
            "describe",
            "code_describe",
            "one tool's signature as a TypeScript declaration.",
        ),
    ],
};

const CALLS: Surface = Surface {
    name: "calls",
    intro: "Direct (default): one visible result per call. Code: scripts can batch calls and pause for input. Session mode overrides agent mode.",
    acts: &[
        act("list", "calls_list", "recent calls with ids, newest first."),
        act(
            "retry",
            "calls_retry",
            "retry a call with edited arguments.",
        ),
        act(
            "mode",
            "tool_mode",
            "show/set direct or code next turn, for this session or all yours.",
        ),
    ],
};

const WAKE: Surface = Surface {
    name: "wake",
    intro: "One-off or scheduled wakes.",
    acts: &[
        act(
            "once",
            "schedule_wake",
            "wake this seat with a note, in seconds or minutes.",
        ),
        op(
            "every",
            "wake_schedule",
            "recurring wake with a brief.",
        ),
        op(
            "automation",
            "automated_wakes",
            "Lead's own heartbeat interval and quiet hours.",
        ),
    ],
};

const LOOSE: Surface = Surface {
    name: "loose",
    intro: "Desk Open Threads.",
    acts: &[
        act("track", "loose_track", "track a thread."),
        act("list", "loose_list", "list threads."),
        act("update", "loose_update", "update a thread."),
    ],
};

const EVENT: Surface = Surface {
    name: "event",
    intro: "Your desk events: what you were told and have not settled yet.",
    acts: &[
        act(
            "list",
            "desk_event_list",
            "open events, most pressing first.",
        ),
        act(
            "ack",
            "desk_event_ack",
            "mark events handled (ids); re=<id> on any call does it on success.",
        ),
        act(
            "noop",
            "desk_event_noop",
            "close events that need nothing (ids, bulk).",
        ),
        act(
            "defer",
            "desk_event_defer",
            "present an event again later (id, deadline, in_minutes or in_seconds).",
        ),
        act(
            "create",
            "desk_event_create",
            "open an event for yourself with an optional deadline and thread_id.",
        ),
        act(
            "hidden",
            "desk_event_hidden",
            "a private event for a group member's desk only (thread_id, to, summary); never posted.",
        ),
        act(
            "release",
            "desk_event_release",
            "release the group round you lead (thread_id, wake_agents, decision), or hand it to the member who owns it (assign).",
        ),
    ],
};

const GROUP: Surface = Surface {
    name: "group",
    intro: "Your standing in group threads.",
    acts: &[
        act(
            "role",
            "group_role",
            "set or clear your one-line scope in a group (thread_id, scope); the group lead may set agent=.",
        ),
    ],
};

const DESK: Surface = Surface {
    name: "desk",
    intro: "Your desk's own settings and handbook.",
    acts: &[
        act(
            "parallelism",
            "desk_parallelism",
            "slots used/cap; max_parallel (1 to 6) pins the cap, auto: true resets it.",
        ),
        act(
            "overflow",
            "desk_overflow",
            "what a second defer past the soft turn limit does (policy: answer, defer, delegate or lead).",
        ),
        act(
            "guide",
            "desk_guide",
            "the desk handbook by topic; no topic lists them.",
        ),
    ],
};

const SESSION: Surface = Surface {
    name: "session",
    intro: "Work sessions your desk manages.",
    acts: &[
        act(
            "create",
            "desk_session_create",
            "open an idle work session (workspace, profile, tool_mode).",
        ),
        act(
            "stop",
            "desk_session_stop",
            "stop a running managed session.",
        ),
        act(
            "delete",
            "desk_session_delete",
            "delete an idle managed session with no open task.",
        ),
    ],
};

const PROGRESS: Surface = Surface {
    name: "progress",
    intro: "Delta updates on the board of the desk that manages this session.",
    acts: &[act(
        "report",
        "progress_report",
        "quiet progress or a finding that changes the owning desk's plan; neither closes the task.",
    )],
};

const TASKS: Surface = Surface {
    name: "tasks",
    intro: "Create, assign, update, inspect, review, or report mission tasks.",
    acts: &[
        act(
            "create",
            "create_mission_task",
            "file a ticket with outcome, scope and verification; copy requester reply_to when supplied.",
        ),
        act(
            "update",
            "update_mission_task",
            "change a task's brief, status, plan or fields.",
        ),
        act("list", "list_mission_tasks", "list mission tasks."),
        act("cancel", "cancel_mission_task", "cancel a task."),
        act(
            "retry",
            "retry_mission_task",
            "retry a failed or stuck task.",
        ),
        act(
            "assign",
            "assign_task_agent",
            "add or change an agent on a task.",
        ),
        act(
            "transfer",
            "transfer_mission_task_lease",
            "move a task's lease to another session.",
        ),
        act(
            "inspect",
            "inspect_task",
            "Task status, brief and result.",
        ),
        act("ledger", "task_ledger", "read a task's shared ledger."),
        act(
            "review",
            "submit_review",
            "Assigned verdict only; requester gives human verdict.",
        ),
        act(
            "report",
            "report_mission_task",
            "report a task outcome against its exact task id; give evidence, not a chat acknowledgement.",
        ),
    ],
};

const SESSIONS: Surface = Surface {
    name: "sessions",
    intro: "Create, message, stop, inspect, clean up, or answer worker sessions.",
    acts: &[
        act(
            "create",
            "create_mission_session",
            "open a new work session.",
        ),
        act(
            "deliver",
            "deliver_to_session",
            "dispatch work to the named session, not chat: supply task_id for queued work; otherwise this files a task. Check the receipt.",
        ),
        act("stop", "stop_session", "stop a session's run."),
        act("state", "session_state", "a session's live state."),
        op(
            "clean_up",
            "clean_up_sessions",
            "list or delete finished sessions.",
        ),
        act(
            "answer",
            "answer_worker",
            "answer a worker's pending question.",
        ),
    ],
};

const AMBIENT: Surface = Surface {
    name: "ambient",
    intro: "Control ambient listening, room state, expectations, tuning, and recordings.",
    acts: &[
        act("mode", "ambient_mode", "switch ambient listening mode."),
        op("room", "ambient_room", "room state."),
        act("search", "ambient_search", "search what was heard."),
        act(
            "expect",
            "ambient_expect",
            "tell the listener what to expect next.",
        ),
        act(
            "feedback",
            "ambient_feedback",
            "record feedback on an ambient reply.",
        ),
        op("tune", "ambient_tune", "tune listener settings."),
        act("on_call", "user_on_call", "whether the user is on a call."),
        act("wait", "wait_for_user", "wait for the user to speak."),
        op("recordings", "recordings", "list or manage recordings."),
        op("policy", "recording_policy", "recording policy."),
    ],
};

pub const SURFACES: &[&Surface] = &[
    &WEB, &PROCESS, &PRESENT, &CANVAS, &DELEGATE, &SKILL, &MESSAGE, &READ, &TASK, &WAKE, &EVENT,
    &GROUP, &DESK, &SESSION, &PROGRESS, &TASKS, &SESSIONS, &AMBIENT, &CODE, &CALLS, &LOOSE,
];

fn keep_for(role: SeatRole) -> &'static [&'static str] {
    match role {
        SeatRole::Work => &[
            "bash",
            "change_files",
            "view_image",
            "read_output",
            "ask_user",
            "custom_tool",
        ],
        SeatRole::Desk => &["bash", "view_image", "read_output"],
        SeatRole::Lane => &[
            "bash",
            "change_files",
            "view_image",
            "read_output",
            "message_parent",
            "terminate_loop",
            "submit_review",
            "custom_tool",
        ],
        SeatRole::Lead => &[
            "bash",
            "view_image",
            "read_output",
            "ask_user",
            "speak",
            "update_brief",
        ],
    }
}

fn surfaces_for(role: SeatRole) -> &'static [&'static Surface] {
    match role {
        SeatRole::Work => &[
            &PROCESS, &WEB, &PRESENT, &CANVAS, &DELEGATE, &MESSAGE, &READ, &SKILL, &TASK, &WAKE,
            &CODE, &CALLS, &LOOSE, &PROGRESS,
        ],
        SeatRole::Desk => &[],
        SeatRole::Lane => &[&PROCESS, &WEB, &CANVAS, &SKILL],
        SeatRole::Lead => &[
            &WEB, &PRESENT, &MESSAGE, &READ, &AMBIENT, &TASKS, &SESSIONS, &WAKE, &CODE, &CALLS,
            &LOOSE,
        ],
    }
}

fn find_surface(name: &str) -> Option<&'static Surface> {
    SURFACES.iter().copied().find(|s| s.name == name)
}

pub fn is_surface(name: &str) -> bool {
    find_surface(name).is_some()
}

/// The action whose description line lists `action`'s fields (acts sharing a
/// tool list them once), and whether `action` takes `op`.
pub fn fields_listed_under(name: &str, action: &str) -> Option<(&'static str, bool)> {
    let surface = find_surface(name)?;
    let act = surface.acts.iter().find(|a| a.action == action)?;
    let first = surface.acts.iter().find(|a| a.tool == act.tool)?;
    Some((first.action, act.op))
}

pub fn uses_op(name: &str, args: &Value) -> bool {
    let Some(surface) = find_surface(name) else {
        return false;
    };
    let Some(action) = args.get("action").and_then(Value::as_str) else {
        return false;
    };
    surface
        .acts
        .iter()
        .find(|a| a.action == action)
        .is_some_and(|a| a.op)
}

pub fn lower(name: &str, args: &Value) -> Result<Option<(String, Value)>, String> {
    let Some(surface) = find_surface(name) else {
        return Ok(None);
    };
    let valid: Vec<&str> = surface.acts.iter().map(|a| a.action).collect();
    let Some(map) = args.as_object() else {
        return Err(format!(
            "`{name}` expects a JSON object with `action` (one of: {}).",
            valid.join(", ")
        ));
    };
    let action = match map.get("action").and_then(Value::as_str) {
        Some(a) => a,
        None if name == "code" => {
            if map.contains_key("run_id") {
                "resume"
            } else if map.contains_key("code") {
                "run"
            } else if map.contains_key("name") {
                "describe"
            } else {
                return Err(format!(
                    "`{name}` requires `action` (one of: {}).",
                    valid.join(", ")
                ));
            }
        }
        None => {
            return Err(format!(
                "`{name}` requires `action` (one of: {}).",
                valid.join(", ")
            ));
        }
    };
    let Some(act) = surface.acts.iter().find(|a| a.action == action) else {
        return Err(format!(
            "`{name}` action must be one of: {} (got `{action}`).",
            valid.join(", ")
        ));
    };
    let mut lowered = map.clone();
    lowered.remove("action");
    if let Some(fixed_action) = act.fixed {
        lowered.insert(
            "action".to_string(),
            Value::String(fixed_action.to_string()),
        );
    } else if act.op {
        if let Some(op_val) = lowered.remove("op") {
            lowered.insert("action".to_string(), op_val);
        }
    }
    Ok(Some((act.tool.to_string(), Value::Object(lowered))))
}

pub fn lower_for_advertised(
    name: &str,
    args: &Value,
    advertised: &NativeToolDefinition,
) -> Result<Option<(String, Value)>, String> {
    if !is_surface(name) {
        return Ok(None);
    }
    let allowed: Vec<&str> = advertised
        .input_schema
        .pointer("/properties/action/enum")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let Some(map) = args.as_object() else {
        return Err(format!(
            "`{name}` expects a JSON object with `action` (one of: {}).",
            allowed.join(", ")
        ));
    };
    let action = match map.get("action").and_then(Value::as_str) {
        Some(a) => a,
        None if name == "code" => {
            if map.contains_key("run_id") {
                "resume"
            } else if map.contains_key("code") {
                "run"
            } else if map.contains_key("name") {
                "describe"
            } else {
                return Err(format!(
                    "`{name}` requires `action` (one of: {}).",
                    allowed.join(", ")
                ));
            }
        }
        None => {
            return Err(format!(
                "`{name}` requires `action` (one of: {}).",
                allowed.join(", ")
            ));
        }
    };
    if !allowed.is_empty() && !allowed.contains(&action) {
        return Err(format!(
            "`{name}` action must be one of: {} (got `{action}`).",
            allowed.join(", ")
        ));
    }
    lower(name, args)
}

pub fn resolve(name: &str, args: &Value) -> String {
    match lower(name, args) {
        Ok(Some((internal, _))) => internal,
        _ => name.to_string(),
    }
}

/// Resolve a dotted CLI tool name like `message.send` or `task.start` into
/// `(internal_tool_name, lowered_args)` using the surface tables.
pub fn lower_dotted(name: &str, args: &Value) -> Result<Option<(String, Value)>, String> {
    let Some((surface, action)) = name.split_once('.') else {
        return Ok(None);
    };
    let Some(surface_def) = find_surface(surface) else {
        return Ok(None);
    };
    let mut map = match args {
        Value::Object(m) => m.clone(),
        Value::Null => serde_json::Map::new(),
        _ => return Err(format!("`{name}` expects a JSON object for arguments")),
    };
    // Dotted op-bearing tools (e.g. `message.group`) show `action` in `--help`;
    // accept `action=<op>` as an alias for `op=<op>` before lowering the surface.
    if uses_op(surface, &serde_json::json!({ "action": action }))
        && !map.contains_key("op")
        && let Some(caller_op) = map.remove("action")
    {
        map.insert("op".to_string(), caller_op);
    }
    let caller_action = map.remove("action");
    map.insert("action".to_string(), Value::String(action.to_string()));
    let lowered = lower(surface, &Value::Object(map))?;
    let Some((internal, mut args)) = lowered else {
        return Ok(None);
    };
    if let Some(value) = caller_action
        && let Some(act) = surface_def.acts.iter().find(|a| a.action == action)
        && act.fixed.is_none()
        && !act.op
        && let Some(obj) = args.as_object_mut()
    {
        obj.insert("action".to_string(), value);
    }
    Ok(Some((internal, args)))
}

/// Dotted surface.action definitions for Desk's CLI-backed tools (`snippet tool`).
pub fn desk_cli_definitions(internal: &[NativeToolDefinition]) -> Vec<NativeToolDefinition> {
    const DESK_CLI_SURFACES: &[&Surface] = &[
        &MESSAGE, &READ, &TASK, &WAKE, &EVENT, &GROUP, &DESK, &SESSION, &PRESENT, &WEB,
        &LOOSE,
    ];
    let by_name: HashMap<&str, &NativeToolDefinition> =
        internal.iter().map(|d| (d.name.as_str(), d)).collect();
    let mut out = Vec::new();
    let mut seen_internal: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for surface in DESK_CLI_SURFACES {
        for act in surface.acts {
            if act.compat {
                seen_internal.insert(act.tool);
                continue;
            }
            let Some(def) = by_name.get(act.tool) else {
                continue;
            };
            seen_internal.insert(act.tool);
            let mut d = (*def).clone();
            d.name = format!("{}.{}", surface.name, act.action);
            if act.fixed.is_some()
                && let Some(object) = d.input_schema.as_object_mut()
            {
                if let Some(required) = object.get_mut("required").and_then(Value::as_array_mut) {
                    required.retain(|field| field.as_str() != Some("action"));
                }
                if let Some(properties) =
                    object.get_mut("properties").and_then(Value::as_object_mut)
                    && let Some(action) = properties.get_mut("action")
                {
                    action["description"] = json!(
                        "optional compatibility input; the dotted action already fixes this value"
                    );
                }
            }
            out.push(d);
        }
    }
    for def in internal {
        if matches!(
            def.name.as_str(),
            "bash" | "change_files" | "view_image" | "read_output"
        )
            || seen_internal.contains(def.name.as_str())
        {
            continue;
        }
        out.push(def.clone());
    }
    out
}

pub fn advertise(
    role: SeatRole,
    mut internal: Vec<NativeToolDefinition>,
) -> Vec<NativeToolDefinition> {
    if role != SeatRole::Desk
        && let Some(send) = internal.iter_mut().find(|d| d.name == "send_agent_message")
        && let Some(props) = send.input_schema.get_mut("properties").and_then(Value::as_object_mut)
    {
        props.remove("question_task");
        if let Some(reply_to) = props.get_mut("reply_to") {
            reply_to["description"] = json!(crate::coordination_tools::REACTION_TARGET);
        }
    }
    // Only a desk has unread channels.
    if role != SeatRole::Desk
        && let Some(read) = internal.iter_mut().find(|d| d.name == "read_chat")
        && let Some(props) = read
            .input_schema
            .get_mut("properties")
            .and_then(Value::as_object_mut)
    {
        props.remove("unread");
    }
    let by_name: HashMap<&str, &NativeToolDefinition> =
        internal.iter().map(|d| (d.name.as_str(), d)).collect();
    let mut out = Vec::new();
    for keep in keep_for(role) {
        if let Some(def) = by_name.get(keep) {
            out.push((*def).clone());
        }
    }
    for surface in surfaces_for(role) {
        let active: Vec<(&Act, &NativeToolDefinition)> = surface
            .acts
            .iter()
            .filter(|act| !act.compat)
            .filter_map(|act| by_name.get(act.tool).map(|def| (act, *def)))
            .collect();
        if active.is_empty() {
            continue;
        }
        out.push(build_surface_definition(surface, &active));
    }
    out
}

/// `group_thread` serves both reading and posting; each surface shows only what its actions use.
fn unused_group_field(surface: &str, act: &Act, field: &str) -> bool {
    if act.tool != "group_thread" {
        return false;
    }
    match (surface, act.fixed) {
        ("message", _) => matches!(field, "after_sequence" | "limit" | "detail"),
        (_, Some("list")) => true,
        (_, Some("read")) => !matches!(field, "thread_id" | "after_sequence" | "limit" | "detail"),
        _ => false,
    }
}

fn build_surface_definition(
    surface: &Surface,
    active: &[(&Act, &NativeToolDefinition)],
) -> NativeToolDefinition {
    let actions: Vec<Value> = active
        .iter()
        .map(|(a, _)| Value::String(a.action.to_string()))
        .collect();
    let mut props: BTreeMap<String, Value> = BTreeMap::new();
    let mut any_op = false;
    let mut listed: Vec<(&str, Vec<String>)> = Vec::new();
    let mut lines = Vec::with_capacity(active.len() + 1);
    lines.push(surface.intro.to_string());

    for (act, def) in active {
        if act.op {
            any_op = true;
        }
        let required: Vec<&str> = def
            .input_schema
            .get("required")
            .and_then(Value::as_array)
            .map(|r| r.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        let internal_props = def
            .input_schema
            .get("properties")
            .and_then(Value::as_object);

        let mut field_names: Vec<String> = Vec::new();
        if let Some(map) = internal_props {
            for (k, v) in map {
                if k == "action" || k == "op" || unused_group_field(surface.name, act, k) {
                    continue;
                }
                let mut prop_def = v.clone();
                match props.get_mut(k) {
                    None => {
                        props.insert(k.clone(), prop_def);
                    }
                    Some(existing) => {
                        merge_property_collision(existing, &mut prop_def);
                    }
                }
                if required.contains(&k.as_str()) {
                    field_names.push(format!("{k}*"));
                } else {
                    field_names.push(k.clone());
                }
            }
        }
        field_names.sort_by(|a, b| {
            let a_req = a.ends_with('*');
            let b_req = b.ends_with('*');
            b_req.cmp(&a_req).then_with(|| a.cmp(b))
        });

        let summary = act.about;
        let op_note = if act.op {
            let ops = op_values(surface.name, act.action, internal_props);
            if ops.is_empty() {
                String::new()
            } else {
                format!(" (op: {})", ops.join("|"))
            }
        } else {
            String::new()
        };
        let fields = (act.tool, field_names);
        let repeat = listed.contains(&fields);
        let field_names = &fields.1;
        let fields_note = if field_names.is_empty() || repeat {
            String::new()
        } else {
            format!(" Fields: {}.", field_names.join(", "))
        };
        lines.push(format!("- {}: {summary}{op_note}{fields_note}", act.action));
        listed.push(fields);
    }

    let mut schema_props = Map::new();
    schema_props.insert(
        "action".to_string(),
        json!({ "type": "string", "enum": actions }),
    );
    if any_op {
        schema_props.insert("op".to_string(), json!({ "type": "string" }));
    }
    for (k, v) in props {
        schema_props.insert(k, v);
    }

    NativeToolDefinition {
        name: surface.name.to_string(),
        description: lines.join("\n"),
        input_schema: json!({
            "type": "object",
            "properties": schema_props,
            "required": ["action"],
        }),
    }
}

fn op_values(
    surface: &str,
    action: &str,
    internal_props: Option<&Map<String, Value>>,
) -> Vec<String> {
    if surface == "message" && action == "group" {
        return ["create", "post", "set_lead", "add_member"]
            .iter()
            .map(|s| (*s).to_string())
            .collect();
    }
    internal_props
        .and_then(|p| p.get("action"))
        .and_then(|a| a.get("enum"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn shared_schema_key(key: &str) -> bool {
    matches!(
        key,
        "description"
            | "title"
            | "default"
            | "deprecated"
            | "readOnly"
            | "writeOnly"
            | "example"
            | "examples"
            | "enum"
            | "nullable"
            | "$comment"
    )
}

fn typed_schema_branch(schema: &Map<String, Value>, type_name: &str) -> Value {
    let mut branch = Map::new();
    branch.insert("type".to_string(), json!(type_name));
    for (key, value) in schema {
        if key != "type" && !shared_schema_key(key) {
            branch.insert(key.clone(), value.clone());
        }
    }
    Value::Object(branch)
}

fn merge_property_collision(existing: &mut Value, incoming: &mut Value) {
    let (Some(ex), Some(inc)) = (existing.as_object_mut(), incoming.as_object()) else {
        return;
    };
    if ex.get("enum") != inc.get("enum") {
        ex.remove("enum");
    }
    // Preserve compatibility when two merged actions disagree on a field's scalar type (e.g. ambient.id).
    let ex_type = ex.get("type").and_then(Value::as_str).map(str::to_string);
    let inc_type = inc.get("type").and_then(Value::as_str).map(str::to_string);
    if let (Some(t1), Some(t2)) = (ex_type, inc_type)
        && t1 != t2
    {
        let existing_branch = typed_schema_branch(ex, &t1);
        let incoming_branch = typed_schema_branch(inc, &t2);
        let type_detail_keys: Vec<String> = ex
            .keys()
            .filter(|key| *key != "type" && !shared_schema_key(key))
            .cloned()
            .collect();
        ex.remove("type");
        for key in type_detail_keys {
            ex.remove(&key);
        }
        ex.insert(
            "anyOf".to_string(),
            json!([existing_branch, incoming_branch]),
        );
    } else if ex.get("anyOf").is_some()
        && let Some(t2) = inc.get("type").and_then(Value::as_str)
    {
        let incoming_branch = typed_schema_branch(inc, t2);
        let Some(any_of) = ex.get_mut("anyOf").and_then(Value::as_array_mut) else {
            return;
        };
        if !any_of
            .iter()
            .any(|v| v.get("type").and_then(Value::as_str) == Some(t2))
        {
            any_of.push(incoming_branch);
        }
    }
}

pub fn looks_like_argument_error(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    [
        "missing field",
        "missing required",
        "unknown field",
        "invalid type",
        "unknown variant",
        "expected json object",
        "requires ",
        "is required",
        "must be ",
        "needs ",
    ]
    .iter()
    .any(|marker| lower.contains(marker))
}

pub fn format_argument_error(
    error_text: &str,
    surface_name: &str,
    internal_name: &str,
    uses_op_field: bool,
    internal_schema: Option<&Value>,
) -> String {
    let Some(schema) = internal_schema else {
        return error_text.to_string();
    };
    let act = find_surface(surface_name)
        .filter(|_| surface_name != internal_name)
        .and_then(|s| s.acts.iter().find(|a| a.tool == internal_name));
    let call = match act {
        Some(act) => format!("Call `{surface_name}` again with action `{}`", act.action),
        None => format!("Call `{surface_name}` again"),
    };
    let fixed = act.is_some_and(|a| a.fixed.is_some());
    let required: Vec<&str> = schema
        .get("required")
        .and_then(Value::as_array)
        .map(|r| r.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let mut lines = Vec::new();
    if let Some(props) = schema.get("properties").and_then(Value::as_object) {
        for (name, prop) in props {
            let shown = match name.as_str() {
                "action" if fixed => continue,
                "action" if uses_op_field => "op",
                other => other,
            };
            let kind = prop
                .get("enum")
                .and_then(Value::as_array)
                .map(|e| {
                    e.iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .or_else(|| prop.get("type").and_then(Value::as_str).map(str::to_string))
                .unwrap_or_else(|| "any".to_string());
            let need = if required.contains(&name.as_str()) {
                ", required"
            } else {
                ""
            };
            let about = prop
                .get("description")
                .and_then(Value::as_str)
                .map(|d| format!(": {d}"))
                .unwrap_or_default();
            lines.push(format!("- `{shown}` ({kind}{need}){about}"));
        }
    }
    if lines.is_empty() {
        return format!("{error_text}\n{call}; it takes no fields.");
    }
    format!(
        "{error_text}\n{call} and these fields:\n{}",
        lines.join("\n")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lower_handles_plain_fixed_op_and_unknown_action() {
        assert_eq!(lower("bash", &json!({"command": "ls"})).unwrap(), None);

        let (tool, args) = lower("web", &json!({"action": "search", "query": "rust"}))
            .unwrap()
            .unwrap();
        assert_eq!(tool, "web_search");
        assert_eq!(args, json!({"query": "rust"}));

        let (tool, args) = lower("process", &json!({"action": "watch", "path": "/tmp/a"}))
            .unwrap()
            .unwrap();
        assert_eq!(tool, "monitor");
        assert_eq!(args, json!({"action": "add", "path": "/tmp/a"}));

        let (tool, args) = lower("wake", &json!({"action": "every", "op": "show"}))
            .unwrap()
            .unwrap();
        assert_eq!(tool, "wake_schedule");
        assert_eq!(args, json!({"action": "show"}));

        let err = lower("web", &json!({"action": "bogus"})).unwrap_err();
        assert!(err.contains("search"));
        assert!(err.contains("read"));

        assert_eq!(resolve("web", &json!({"action": "read"})), "web_read");
        assert_eq!(resolve("bash", &json!({})), "bash");

        let (tool, args) = lower_dotted("read.item", &json!({"event_id": "event-1", "id": "rows"}))
            .unwrap()
            .unwrap();
        assert_eq!(tool, "read_item");
        assert_eq!(args, json!({"event_id": "event-1", "id": "rows"}));
    }

    #[test]
    fn advertise_handles_property_collisions_and_keeps_descriptions() {
        let long_desc = "a".repeat(200);
        let defs = vec![
            NativeToolDefinition {
                name: "ambient_room".into(),
                description: "Room state. Second sentence.".into(),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "action": {"type": "string", "enum": ["get", "drop"]},
                        "id": {"type": "integer", "description": long_desc},
                    },
                    "required": ["action"],
                }),
            },
            NativeToolDefinition {
                name: "recordings".into(),
                description: "Manage recordings.".into(),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "action": {"type": "string", "enum": ["list", "delete"]},
                        "id": {"type": "string"},
                    },
                    "required": ["action"],
                }),
            },
        ];
        let adv = advertise(SeatRole::Lead, defs);
        assert_eq!(adv.len(), 1);
        let amb = &adv[0];
        assert_eq!(amb.name, "ambient");
        let id_prop = &amb.input_schema["properties"]["id"];
        assert!(id_prop.get("type").is_none());
        assert_eq!(
            id_prop["anyOf"],
            json!([{"type": "integer"}, {"type": "string"}])
        );
        assert_eq!(id_prop["description"].as_str().unwrap(), long_desc);
        assert!(amb.description.contains("(op: get|drop)"));
        assert!(amb.description.contains("(op: list|delete)"));
    }

    #[test]
    fn message_to_collision_preserves_array_items_through_repeated_merges() {
        let defs = vec![
            NativeToolDefinition {
                name: "send_agent_message".into(),
                description: "Send a message.".into(),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "to": {"type": "string", "description": "one recipient"},
                    },
                    "required": ["to"],
                }),
            },
            NativeToolDefinition {
                name: "post_task_coordination".into(),
                description: "Post to a task room.".into(),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "to": {
                            "type": "array",
                            "items": {"type": "string"},
                            "description": "recipients needing action"
                        },
                    },
                }),
            },
        ];

        let adv = advertise(SeatRole::Work, defs);
        let message = adv.iter().find(|d| d.name == "message").unwrap();
        let to = &message.input_schema["properties"]["to"];
        assert!(to.get("type").is_none());
        assert_eq!(to["description"], json!("one recipient"));
        assert_eq!(
            to["anyOf"],
            json!([
                {"type": "string"},
                {"type": "array", "items": {"type": "string"}}
            ])
        );

        let mut merged = to.clone();
        let mut object_collision = json!({
            "type": "object",
            "properties": {"agent": {"type": "string"}},
            "required": ["agent"]
        });
        merge_property_collision(&mut merged, &mut object_collision);
        assert_eq!(
            merged["anyOf"],
            json!([
                {"type": "string"},
                {"type": "array", "items": {"type": "string"}},
                {
                    "type": "object",
                    "properties": {"agent": {"type": "string"}},
                    "required": ["agent"]
                }
            ])
        );

        let production = advertise(
            SeatRole::Work,
            crate::session::work_tool_registry(None, None).definitions(),
        );
        let production_to = &production
            .iter()
            .find(|d| d.name == "message")
            .unwrap()
            .input_schema["properties"]["to"];
        assert!(
            production_to["anyOf"].as_array().unwrap().iter().any(
                |branch| branch["type"] == json!("array")
                    && branch["items"]["type"] == json!("string")
            ),
            "production message schema lost array item details: {production_to}"
        );
    }

    #[test]
    fn read_item_is_advertised_with_its_schema() {
        let production = advertise(
            SeatRole::Work,
            crate::session::work_tool_registry(None, None).definitions(),
        );
        let read = production
            .iter()
            .find(|definition| definition.name == "read")
            .expect("read surface");
        let actions: Vec<&str> = read.input_schema["properties"]["action"]["enum"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(actions.contains(&"item"), "read actions: {actions:?}");
        let properties = &read.input_schema["properties"];
        assert_eq!(properties["event_id"]["type"], "string");
        assert!(properties["id"].is_object());
        assert!(read.description.contains("item: open one item"));

        let desk_cli =
            desk_cli_definitions(&crate::session::coordination_tool_registry(None).definitions());
        let dotted = desk_cli
            .iter()
            .find(|definition| definition.name == "read.item")
            .expect("desk read.item schema");
        assert_eq!(dotted.input_schema["required"], json!(["event_id", "id"]));
        assert!(
            !dotted.input_schema["properties"]
                .as_object()
                .unwrap()
                .contains_key("reader")
        );
    }

    #[test]
    fn advertised_sets_and_byte_totals_match_spec() {
        let key = Some("k".to_string());
        let sizes = |defs: &[NativeToolDefinition]| -> (Vec<String>, usize) {
            let names = defs.iter().map(|d| d.name.clone()).collect();
            let bytes = defs.iter().map(crate::lanes::definition_byte_size).sum();
            (names, bytes)
        };

        let (work_defs, _) = crate::lanes::role_tool_definitions("work", None).unwrap();
        let (work_names, work_bytes) = sizes(&work_defs);
        println!(
            "Work native ({}): {work_bytes} bytes -> {:?}",
            work_names.len(),
            work_names
        );

        let mut cli_internal = crate::session::work_tool_registry(key.clone(), None).definitions();
        cli_internal.extend(crate::meta::conversation_meta_definitions_for(true, true));
        cli_internal.push(NativeToolDefinition {
            name: "custom_tool".into(),
            description: "Run one of your custom tools by name, including one you created or changed during this conversation that isn't in your tool list yet.".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "name": {"type": "string", "description": "The custom tool's name."},
                    "arguments": {"type": "object", "description": "Its arguments, as its parameters schema describes."}
                },
                "required": ["name"],
                "additionalProperties": false
            }),
        });
        let cli_defs = advertise(SeatRole::Work, cli_internal);
        let (cli_names, cli_bytes) = sizes(&cli_defs);
        println!(
            "Work CLI bridge ({}): {cli_bytes} bytes -> {:?}",
            cli_names.len(),
            cli_names
        );

        let (desk_defs, _) = crate::lanes::role_tool_definitions("desk", None).unwrap();
        let (desk_names, desk_bytes) = sizes(&desk_defs);
        println!(
            "Desk ({}): {desk_bytes} bytes -> {:?}",
            desk_names.len(),
            desk_names
        );

        let (lane_defs, _) = crate::lanes::role_tool_definitions("lane", None).unwrap();
        let (lane_names, lane_bytes) = sizes(&lane_defs);
        println!(
            "Lane ({}): {lane_bytes} bytes -> {:?}",
            lane_names.len(),
            lane_names
        );

        let (lead_defs, _) = crate::lanes::role_tool_definitions("lead", None).unwrap();
        let (lead_names, lead_bytes) = sizes(&lead_defs);
        println!(
            "MC ({}): {lead_bytes} bytes -> {:?}",
            lead_names.len(),
            lead_names
        );

        assert_eq!(desk_names.len(), 3);
        let desk_cli_defs = desk_cli_definitions(
            &crate::session::coordination_tool_registry(key.clone()).definitions(),
        );
        for dotted in ["task.cancel", "task.retry"] {
            let def = desk_cli_defs
                .iter()
                .find(|def| def.name == dotted)
                .unwrap_or_else(|| panic!("{dotted} missing"));
            let required = def.input_schema["required"].as_array().unwrap();
            assert!(
                !required.iter().any(|field| field == "action"),
                "{dotted} still requires action: {required:?}"
            );
        }
        let settle_only = vec![NativeToolDefinition {
            name: "settle_blocked_task".into(),
            description: "settle".into(),
            input_schema: json!({"type":"object","properties":{"task_id":{"type":"string"},"action":{"type":"string"},"reason":{"type":"string"}},"required":["task_id","action"]}),
        }];
        let task_surfaces = advertise(SeatRole::Work, settle_only);
        let task_surface = task_surfaces
            .iter()
            .find(|def| def.name == "task")
            .expect("task surface");
        let task_actions: Vec<&str> = task_surface.input_schema["properties"]["action"]["enum"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(task_actions.contains(&"cancel"));
        assert!(task_actions.contains(&"retry"));
        assert!(!task_actions.contains(&"settle"));

        let desk_cli: Vec<String> = desk_cli_defs.into_iter().map(|d| d.name).collect();
        assert!(!desk_cli.iter().any(|name| name == "task.settle"));
        assert!(!desk_cli.iter().any(|name| name == "settle_blocked_task"));
        for name in [
            "desk.parallelism",
            "desk.guide",
            "session.create",
            "session.stop",
            "session.delete",
            "list_profiles",
        ] {
            assert!(
                desk_cli.iter().any(|n| n == name),
                "{name} missing from {desk_cli:?}"
            );
        }
        assert!(!desk_cli.iter().any(|n| n.starts_with("progress")));
        let (internal, args) = lower_dotted("progress.report", &json!({"summary": "s"}))
            .unwrap()
            .unwrap();
        assert_eq!(
            (internal.as_str(), args),
            ("progress_report", json!({"summary": "s"}))
        );
        let (settle_internal, settle_args) =
            lower_dotted("task.settle", &json!({"task_id": "t1", "action": "retry"}))
                .unwrap()
                .unwrap();
        assert_eq!(settle_internal, "settle_blocked_task");
        assert_eq!(settle_args, json!({"task_id": "t1", "action": "retry"}));
        let (_, settle_args) = lower_dotted(
            "task.settle",
            &json!({"task_id": "t1", "action": "cancel", "reason": "obsolete"}),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            settle_args,
            json!({"task_id": "t1", "action": "cancel", "reason": "obsolete"})
        );
        let (cancel_internal, cancel_args) = lower_dotted(
            "task.cancel",
            &json!({"task_id": "t1", "action": "retry", "reason": "obsolete"}),
        )
        .unwrap()
        .unwrap();
        assert_eq!(cancel_internal, "settle_blocked_task");
        assert_eq!(
            cancel_args,
            json!({"task_id": "t1", "action": "cancel", "reason": "obsolete"})
        );
        let (retry_internal, retry_args) =
            lower_dotted("task.retry", &json!({"task_id": "t1", "action": "cancel"}))
                .unwrap()
                .unwrap();
        assert_eq!(retry_internal, "settle_blocked_task");
        assert_eq!(retry_args, json!({"task_id": "t1", "action": "retry"}));
        assert_eq!(lead_names.len(), 16);
        assert!(cli_names.iter().any(|n| n == "custom_tool"));
        assert!(!cli_names.iter().any(|n| n == "complete_goal"));
        assert!(!cli_names.iter().any(|n| n == "update_plan"));
        for hidden in [
            "record_coordination_note",
            "list_coordination_agents",
            "register_agent",
            "context_limit",
            "reach_policy",
            "set_session_title",
            "report_progress",
        ] {
            for names in [
                &work_names,
                &cli_names,
                &desk_names,
                &lane_names,
                &lead_names,
            ] {
                assert!(
                    !names.iter().any(|n| n == hidden),
                    "{hidden} leaked into {names:?}"
                );
            }
        }
    }
}
