//! Conversation-agent meta tools.
//!
//! These are advertised to the top-level conversation agent and intercepted by
//! the harness loop *before* the generic [`crate::tools::ToolRegistry`], because
//! they steer the loop itself (end a turn, pause for input, spawn a lane) rather
//! than just producing a value. Delegated lanes never see them.

use serde_json::{Value, json};

use crate::llm::NativeToolDefinition;

/// Names the harness loop must intercept instead of dispatching to the registry.
pub const META_TOOL_NAMES: [&str; 5] = [
    "ask_user",
    "delegate_task",
    "cancel_delegated_task",
    "monitor",
    "present_file",
];

pub fn is_meta_tool(name: &str) -> bool {
    META_TOOL_NAMES.contains(&name)
}

pub fn definition_for(name: &str) -> Option<NativeToolDefinition> {
    match name {
        "ask_user" => Some(ask_user_tool()),
        "delegate_task" => Some(delegate_task_tool()),
        "cancel_delegated_task" => Some(cancel_delegated_task_tool()),
        "monitor" => Some(monitor_tool()),
        "present_file" => Some(present_file_tool()),
        "terminate_loop" => Some(terminate_loop_tool()),
        _ => None,
    }
}

pub fn conversation_meta_definitions_for(
    _goal_active: bool,
    allow_lane_control: bool,
) -> Vec<NativeToolDefinition> {
    let mut tools = vec![ask_user_tool(), monitor_tool(), present_file_tool()];
    if allow_lane_control {
        tools.push(delegate_task_tool());
        tools.push(cancel_delegated_task_tool());
    }
    tools
}

fn cancel_delegated_task_tool() -> NativeToolDefinition {
    NativeToolDefinition {
        name: "cancel_delegated_task".to_string(),
        description: "Stop one running or paused delegated task and reclaim its scope before doing that work yourself. Takes the lane_id and a reason. The lane's partial workspace changes are preserved.".to_string(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "lane_id": {"type": "string", "description": "ID of the running delegated task to stop."},
                "reason": {"type": "string", "description": "Why the parent is reclaiming this delegated scope."}
            },
            "required": ["lane_id", "reason"],
            "additionalProperties": false,
        }),
    }
}

fn present_file_tool() -> NativeToolDefinition {
    NativeToolDefinition {
        name: "present_file".to_string(),
        description: "Present a file in this session. Give a deliverable a readable title to create an artifact. To deliver it to a different chat, share it there. Re-present with its `artifact_id` to add a version. Markdown, CSV and images are inline by default; HTML is a card. HTML artifacts must be self-contained (inline CSS/JS; libraries from cdnjs or jsdelivr). Present a folder to send a collection. Presenting does not end your turn."
            .to_string(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "Workspace-relative or absolute path."},
                "caption": {"type": "string", "description": "One-line caption."},
                "title": {"type": "string", "description": "Reader-facing name, not a build identifier."},
                "artifact_id": {"type": "string", "description": "Existing artifact id to version."},
                "display": {"type": "string", "enum": ["inline", "card"], "description": "Artifact display style; defaults by kind."}
            },
            "required": ["path"]
        }),
    }
}

fn monitor_tool() -> NativeToolDefinition {
    NativeToolDefinition {
        name: "monitor".to_string(),
        description: "Watch a file for appended text. Add the watch, then end your turn; matches arrive as [file_watch]. Set a regex filter, ideally a completion sentinel, and remove the watch when done."
            .to_string(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["add", "remove", "list"],
                    "description": "remove selects by watch_id, path or label."
                },
                "path": {
                    "type": "string",
                    "description": "Absolute or workspace-relative path; may be created later."
                },
                "label": {
                    "type": "string",
                    "description": "Short subject shown to the user."
                },
                "filter": {
                    "type": "string",
                    "description": "Regex for appended text, preferably a completion sentinel."
                },
                "watch_id": {
                    "type": "string",
                    "description": "Id from add or [file_watch]."
                }
            },
            "required": []
        }),
    }
}

/// Explicit completion tool for HEADLESS runs (delegated lanes, one-shot
/// `run()`) — not advertised to the user-facing conversation agent. A lane ends
/// by calling this with a deliberate `summary` (the structured handoff folded
/// back into the parent), so its report is never just "whatever the last prose
/// happened to be". Replying with no tool calls also ends a run as a fallback.
pub fn terminate_loop_tool() -> NativeToolDefinition {
    NativeToolDefinition {
        name: "terminate_loop".to_string(),
        description: "End your run and hand back a structured report of what you did and found. \
            Finish your actual work first, then call `terminate_loop`."
            .to_string(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "summary": {
                    "type": "string",
                    "description": "Outcome in one to three sentences, under 600 characters; details go in `findings`."
                },
                "findings": {
                    "type": "array",
                    "description": "Findings or changes, each under 200 characters with a file:line or file:line-line location.",
                    "items": {
                        "type": "object",
                        "properties": {
                            "claim": {
                                "type": "string",
                                "description": "What was found or changed, under 200 characters."
                            },
                            "where": {
                                "type": "string",
                                "description": "Exact location as file:line or file:line-line."
                            }
                        },
                        "required": ["claim", "where"],
                        "additionalProperties": false
                    }
                },
                "tests": {
                    "type": "string",
                    "description": "What ran and the result, under 300 characters."
                },
                "open": {
                    "type": "string",
                    "description": "What could not be verified or was left out, under 300 characters."
                }
            },
            "required": ["summary"],
            "additionalProperties": false,
        }),
    }
}

fn ask_user_tool() -> NativeToolDefinition {
    NativeToolDefinition {
        name: "ask_user".to_string(),
        description: "Ask only when context, tools and sensible defaults cannot settle it. This pauses your turn until answered. Use `confirm` before irreversible actions. For multiple questions, give each a short `header`; label and describe choices, marking your pick `recommended`."
            .to_string(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "questions": {
                    "type": "array",
                    "minItems": 1,
                    "description": "Questions shown together.",
                    "items": {
                        "type": "object",
                        "properties": {
                            "id": {"type": "string", "description": "Optional disambiguator."},
                            "text": {"type": "string", "description": "User-facing question."},
                            "header": {"type": "string", "description": "1–2 words for multi-question prompts."},
                            "answer_kind": {
                                "type": "object",
                                "properties": {
                                    "kind": {
                                        "type": "string",
                                        "enum": ["free_text", "single_choice", "multi_choice", "yes_no", "confirm"],
                                        "description": "Answer shape."
                                    },
                                    "choices": {
                                        "type": "array",
                                        "description": "Choice options, most likely first.",
                                        "items": {
                                            "type": "object",
                                            "properties": {
                                                "value": {"type": "string"},
                                                "label": {"type": "string", "description": "A few words."},
                                                "description": {"type": "string", "description": "One line on meaning or cost."},
                                                "recommended": {"type": "boolean", "description": "Shown first and preselected; at most one for single_choice."}
                                            },
                                            "required": ["value", "label"]
                                        }
                                    },
                                    "confirm_label": {"type": "string", "description": "Confirm action label."},
                                    "cancel_label": {"type": "string", "description": "Cancel action label."}
                                },
                                "required": ["kind"]
                            }
                        },
                        "required": ["text", "answer_kind"]
                    }
                },
                "context": {
                    "type": "string",
                    "description": "Optional paragraph above questions explaining why."
                }
            },
            "required": ["questions"],
            "additionalProperties": false,
        }),
    }
}

fn delegate_task_tool() -> NativeToolDefinition {
    NativeToolDefinition {
        name: "delegate_task".to_string(),
        description: "Delegate independent work to a background lane. State scope and deliverable; end your turn when only waiting remains. Use `lane_id` to message a running lane or continue a finished one."
            .to_string(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "title": {
                    "type": "string",
                    "description": "User-facing 2–5 word label (e.g. 'audit auth flow'); required for a new lane."
                },
                "description": {
                    "type": "string",
                    "description": "Scope, exclusions and concrete output (file or finding); ~80 chars min. With lane_id: message of any length."
                },
                "lane_id": {
                    "type": "string",
                    "description": "Send description to a running lane, or resume a finished lane with its context."
                },
                "review_of": {
                    "type": "string",
                    "description": "Review this finished lane read_only, with its report and changed files."
                },
                "access": {
                    "type": "string",
                    "enum": ["full", "read_only"],
                    "description": "read_only removes edit tools for investigations/reviews; default full."
                },
                "paths": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Files/dirs a full-access lane may edit. Other edits and overlap with active lanes are refused."
                },
                "profile": {
                    "type": "string",
                    "description": "From delegate.profiles; defaults to yours."
                }
            },
            "required": ["description"],
            "additionalProperties": false,
        }),
    }
}

// --- Validation ---

const MIN_DELEGATE_DESCRIPTION_CHARS: usize = 40;

#[derive(Debug)]
pub struct DelegateBrief {
    pub title: String,
    pub description: String,
    /// Continue this existing lane with `description` as a follow-up.
    pub lane_id: Option<String>,
    /// Review a finished lane's work in a new read-only lane.
    pub review_of: Option<String>,
    /// Strip the lane's file-mutation tools (investigation lanes).
    pub read_only: bool,
    /// Optional inference profile name.
    pub profile: Option<String>,
    /// Paths a writing lane will change; edits outside them are refused.
    pub paths: Vec<String>,
}

/// Validate a `delegate_task` payload: the brief must state both a scope
/// boundary and an expected deliverable, so the lane can't drift.
/// Returns a user-correctable message on failure (fed back to the
/// model as a tool error so it self-corrects next turn).
pub fn parse_delegate_brief(arguments: &Value) -> Result<DelegateBrief, String> {
    let lane_id = arguments
        .get("lane_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let review_of = arguments
        .get("review_of")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if review_of.is_some() && lane_id.is_some() {
        return Err("review_of starts a new lane; omit lane_id".to_string());
    }
    let profile = arguments
        .get("profile")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let read_only = match arguments
        .get("access")
        .and_then(Value::as_str)
        .map(str::trim)
    {
        None | Some("") | Some("full") => false,
        Some("read_only") => true,
        Some(other) => {
            return Err(format!(
                "delegate.run `access` must be `full` or `read_only`, not `{other}`."
            ));
        }
    };
    let title = arguments
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_string();
    // A follow-up reuses the existing lane's title; a new lane needs one.
    if title.is_empty() && lane_id.is_none() {
        return Err(
            "delegate.run requires a non-empty `title` (or a `lane_id` to follow up).".to_string(),
        );
    }

    let description = arguments
        .get("description")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_string();
    // Length-check the collapsed form but DELIVER the original text: collapsing
    // all whitespace destroyed the brief's structure (lists, code blocks,
    // paragraphs) before the lane ever saw it.
    let collapsed_len = description
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .count();
    if lane_id.is_some() && description.is_empty() {
        return Err(
            "delegate.run with a lane_id needs a description: the message for that lane."
                .to_string(),
        );
    }
    if lane_id.is_none() && collapsed_len < MIN_DELEGATE_DESCRIPTION_CHARS {
        return Err(format!(
            "delegate.run needs a brief describing what the lane should do and what it should \
             produce (at least {MIN_DELEGATE_DESCRIPTION_CHARS} characters, a sentence or two)."
        ));
    }

    Ok(DelegateBrief {
        title,
        description,
        lane_id,
        review_of,
        read_only,
        profile,
        paths: arguments
            .get("paths")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|p| {
                p.as_str()
                    .map(str::trim)
                    .filter(|p| !p.is_empty())
                    .map(str::to_string)
            })
            .collect(),
    })
}

/// Validate an `ask_user` payload: at least one question, unique ids, non-empty
/// text, and `single_choice` carries choices. Returns the rendered question set
/// (as JSON) on success.
pub fn parse_ask_user(arguments: &Value) -> Result<Value, String> {
    let questions = arguments
        .get("questions")
        .and_then(Value::as_array)
        .filter(|q| !q.is_empty())
        .ok_or_else(|| "ask_user requires a non-empty `questions` array.".to_string())?;

    let mut seen = std::collections::BTreeSet::new();
    let mut out: Vec<Value> = Vec::with_capacity(questions.len());
    for (i, question) in questions.iter().enumerate() {
        // `id` is OPTIONAL — it only exists to key answers when several questions
        // are asked together. When the model omits it (the common single-question
        // case), default to the index so it never has to invent ceremony ids.
        let id = question
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("q{i}"));
        if !seen.insert(id.clone()) {
            return Err(format!("ask_user: duplicate question id `{id}`."));
        }
        if question
            .get("text")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .is_none()
        {
            return Err(format!("ask_user: question `{id}` needs non-empty `text`."));
        }
        let kind = question
            .get("answer_kind")
            .and_then(|k| k.get("kind"))
            .and_then(Value::as_str)
            .ok_or_else(|| format!("ask_user: question `{id}` needs `answer_kind.kind`."))?;
        const KINDS: [&str; 5] = [
            "free_text",
            "single_choice",
            "multi_choice",
            "yes_no",
            "confirm",
        ];
        if !KINDS.contains(&kind) {
            return Err(format!(
                "ask_user: question `{id}` has unknown answer kind `{kind}`; use one of {}.",
                KINDS.join(", ")
            ));
        }
        if kind == "single_choice" || kind == "multi_choice" {
            let has_choices = question
                .get("answer_kind")
                .and_then(|k| k.get("choices"))
                .and_then(Value::as_array)
                .map(|c| !c.is_empty())
                .unwrap_or(false);
            if !has_choices {
                return Err(format!(
                    "ask_user: question `{id}` is {kind} and requires non-empty `choices`."
                ));
            }
        }
        // Emit with the effective id filled in, so clients always have one to key by.
        let mut q = question.clone();
        if let Some(obj) = q.as_object_mut() {
            obj.insert("id".to_string(), Value::String(id));
            // A header is a tab label: keep it short whatever the model sent.
            if let Some(h) = obj.get("header").and_then(Value::as_str) {
                let h: String = h.trim().chars().take(16).collect();
                if h.is_empty() {
                    obj.remove("header");
                } else {
                    obj.insert("header".to_string(), Value::String(h));
                }
            }
        }
        out.push(q);
    }

    Ok(json!({
        "questions": out,
        "context": arguments.get("context").cloned().unwrap_or(Value::Null),
    }))
}

/// Everything a question card shows the user.
pub(crate) fn question_words(rendered: &Value) -> String {
    let mut out: Vec<&str> = rendered["context"].as_str().into_iter().collect();
    for question in rendered["questions"].as_array().into_iter().flatten() {
        out.extend(question["text"].as_str());
        for choice in question["answer_kind"]["choices"]
            .as_array()
            .into_iter()
            .flatten()
        {
            out.extend(
                ["label", "description"]
                    .iter()
                    .filter_map(|key| choice[*key].as_str()),
            );
        }
    }
    out.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ask_user_accepts_multi_choice_and_trims_headers() {
        let parsed = parse_ask_user(&json!({
            "questions": [
                {"text": "Which targets?", "header": "   Build targets for release   ",
                 "answer_kind": {"kind": "multi_choice", "choices": [
                     {"value": "android", "label": "Android", "recommended": true},
                     {"value": "macos", "label": "macOS"}]}},
                {"text": "Ship now?", "header": "  ", "answer_kind": {"kind": "yes_no"}}
            ]
        }))
        .expect("valid");
        let qs = parsed["questions"].as_array().unwrap();
        assert_eq!(qs[0]["header"], "Build targets fo");
        assert!(qs[1].get("header").is_none());
    }

    #[test]
    fn ask_user_rejects_multi_choice_without_choices_and_unknown_kinds() {
        let err = parse_ask_user(&json!({"questions": [
            {"text": "Pick", "answer_kind": {"kind": "multi_choice"}}]}))
        .unwrap_err();
        assert!(err.contains("multi_choice"));
        let err = parse_ask_user(&json!({"questions": [
            {"text": "Pick", "answer_kind": {"kind": "slider"}}]}))
        .unwrap_err();
        assert!(err.contains("unknown answer kind"));
    }

    #[test]
    fn test_parse_delegate_brief_defaults() {
        let payload = json!({
            "title": "refactor handlers",
            "description": "Refactor route handlers to use the shared error type and return structured responses."
        });
        let brief = parse_delegate_brief(&payload).expect("should parse");
        assert_eq!(brief.title, "refactor handlers");
        assert_eq!(brief.read_only, false);
        assert_eq!(brief.profile, None);
    }

    #[test]
    fn test_parse_delegate_brief_with_profile() {
        let payload = json!({
            "title": "explore dependencies",
            "description": "Examine Cargo.toml and lockfile to map dependency tree versions and vulnerabilities.",
            "profile": "claude-haiku"
        });
        let brief = parse_delegate_brief(&payload).expect("should parse");
        assert_eq!(brief.profile.as_deref(), Some("claude-haiku"));
    }

    #[test]
    fn terminate_loop_schema_includes_structured_fields() {
        let def = terminate_loop_tool();
        let props = def.input_schema["properties"].as_object().unwrap();
        assert!(props.contains_key("summary"));
        assert!(props.contains_key("findings"));
        assert!(props.contains_key("tests"));
        assert!(props.contains_key("open"));
        assert_eq!(def.input_schema["required"], json!(["summary"]));
    }

    #[test]
    fn parse_delegate_brief_rejects_review_of_with_lane_id() {
        let err = parse_delegate_brief(&json!({
            "title": "review auth",
            "description": "Verify the auth changes and edge-case handling against the spec.",
            "lane_id": "lane-1",
            "review_of": "lane-1"
        }))
        .unwrap_err();
        assert!(
            err.contains("review_of starts a new lane; omit lane_id"),
            "{err}"
        );

        let ok = parse_delegate_brief(&json!({
            "title": "review auth",
            "description": "Verify the auth changes and edge-case handling against the spec.",
            "review_of": "  lane-1  "
        }))
        .expect("valid review_of");
        assert_eq!(ok.review_of.as_deref(), Some("lane-1"));
    }
}
