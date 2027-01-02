//! System-prompt composition.
//!
//! A stable execution/conversation core is always present. Capability- and
//! environment-specific guidance (git worktree, skills, vault, memory)
//! is appended only when it applies, so an absent capability costs no tokens.

pub const HARNESS_CORE: &str = include_str!("../prompts/harness_core.md");
/// How every seat that talks to the user writes. Sent again when a runtime may have lost it.
pub const WRITING_LAYER: &str = include_str!("../prompts/writing_layer.md");
pub const CODING_AGENT_LAYER: &str = include_str!("../prompts/coding_agent_layer.md");
pub const WORK_SESSION_LAYER: &str = include_str!("../prompts/work_session_layer.md");
pub const LEAD_LAYER: &str = include_str!("../prompts/lead_layer.md");
pub const DESK_LAYER: &str = include_str!("../prompts/desk_layer.md");
/// How a desk words a task. Sent again like [`WRITING_LAYER`].
pub const TASK_WRITING_LAYER: &str = include_str!("../prompts/task_writing_layer.md");
pub const DESK_GUIDE: &str = include_str!("../prompts/desk_guide.md");

/// Runtime reply guidance also reaches desks and Lead resuming with an older startup prompt.
pub(crate) const CHAT_REPLY: &str = "Write it from where they're standing, the way you'd text a friend: what's true for them, what could catch them out, what you need from them and which way you'd go. Answer everything they asked, in words they'd use. How you got there goes in an attached note, unless they asked. Don't repeat what this chat already has, or your last message's shape.";
pub(crate) const REPORT_REPLY: &str = "Worker reports are private input, not chat drafts. Check the original chat first; a file shown in a worker session isn't delivered. If the requester needs news, tell them in your own words, from their ask and not the report: what happened, where it stands and any catch that matters. Proof goes in an attached note, or stays on the task.";

pub(crate) const TICKET_TITLE: &str = "The result in the user's own words, short and searchable.";
pub(crate) const TICKET_TEXT: &str = "A chat message to the user: what they wanted and what they'll have, in a sentence or three. Scope, exact requirements, paths, links and how to verify go in attached `<meta>` notes, each once.";
pub(crate) const HANDOFF_TEXT: &str = "Next action and current state first. Include what is open, evidence and exact constraints. Group longer briefs and keep source links.";
pub const LANE_LAYER: &str = include_str!("../prompts/lane_layer.md");
pub const GIT_WORKTREE_LAYER: &str = include_str!("../prompts/git_worktree_layer.md");
pub const MEMORY_GUIDANCE_LAYER: &str = include_str!("../prompts/memory_layer.md");
pub const MEMORY_WRITE_LAYER: &str = include_str!("../prompts/memory_write_layer.md");
pub const SKILLS_LAYER: &str = include_str!("../prompts/skills_layer.md");
pub const VAULT_LAYER: &str = include_str!("../prompts/vault_layer.md");
pub const VISION_LAYER: &str = include_str!("../prompts/vision_layer.md");
pub const NO_VISION_LAYER: &str = include_str!("../prompts/no_vision_layer.md");

pub fn desk_guide_topics() -> Vec<&'static str> {
    DESK_GUIDE
        .lines()
        .filter_map(|l| l.strip_prefix("## "))
        .map(str::trim)
        .collect()
}

pub fn desk_guide_section(topic: &str) -> Option<&'static str> {
    let topic = topic.trim().trim_start_matches('#').trim();
    let heading = format!("## {topic}");
    let start = DESK_GUIDE
        .match_indices(&heading)
        .map(|(i, _)| i)
        .find(|&i| {
            (i == 0 || DESK_GUIDE[..i].ends_with('\n'))
                && DESK_GUIDE[i + heading.len()..]
                    .chars()
                    .next()
                    .is_none_or(|c| c == '\n')
        })?;
    let rest = &DESK_GUIDE[start..];
    let end = rest[heading.len()..]
        .find("\n## ")
        .map(|i| i + heading.len() + 1)
        .unwrap_or(rest.len());
    Some(rest[..end].trim_end())
}

/// Capability/environment facts that decide which optional layers render.
/// These are a session-start snapshot, so the assembled prompt stays stable
/// across a session's turns (prompt-cache friendly).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PromptContext {
    /// The session workspace is a linked git worktree (not the main checkout).
    pub worktree: bool,
    /// Per-workspace memory is enabled; the index/patterns/rules block is
    /// appended separately at session start.
    pub memory: bool,
    /// This session may write durable memory (main session, not read-only lanes).
    pub memory_writable: bool,
    /// At least one skill is installed.
    pub skills: bool,
    /// The vault holds at least one secret.
    pub vault: bool,
    /// The session's `managed_by` is `agent`: an agent leads it, not the user.
    pub agent_managed: bool,
    /// The session's model accepts image input.
    pub images: bool,
}

impl PromptContext {
    /// Detect the capability/environment snapshot for `workspace`. Memory
    /// enablement is supplied by the caller (it owns that fact); skills and
    /// vault are probed here.
    pub fn detect(workspace: &std::path::Path, memory: bool, memory_writable: bool) -> Self {
        Self {
            worktree: crate::session::workspace_is_worktree(workspace),
            memory,
            memory_writable: memory && memory_writable,
            skills: !crate::skills::discover().is_empty(),
            vault: !crate::vault::Vault::load().is_empty(),
            agent_managed: false,
            images: false,
        }
    }

    fn conditional_layers(&self) -> Vec<String> {
        let mut layers = Vec::new();
        if self.worktree {
            layers.push(GIT_WORKTREE_LAYER.trim().to_string());
        }
        if self.skills {
            let mut names: Vec<String> = crate::skills::discover()
                .into_iter()
                .map(|s| s.name)
                .collect();
            names.sort();
            names.dedup();
            if names.is_empty() {
                layers.push(SKILLS_LAYER.trim().to_string());
            } else {
                let shown: Vec<&str> = names.iter().take(24).map(String::as_str).collect();
                layers.push(format!(
                    "{}\n\nInstalled skills: {}",
                    SKILLS_LAYER.trim(),
                    shown.join(", ")
                ));
            }
        }
        if self.vault {
            layers.push(VAULT_LAYER.trim().to_string());
        }
        layers.push(
            if self.images {
                VISION_LAYER.trim()
            } else {
                NO_VISION_LAYER.trim()
            }
            .to_string(),
        );
        if self.memory {
            layers.push(MEMORY_GUIDANCE_LAYER.trim().to_string());
        }
        if self.memory && self.memory_writable {
            layers.push(MEMORY_WRITE_LAYER.trim().to_string());
        }
        layers
    }
}

pub fn coding_prompt(context: &PromptContext) -> String {
    let mut parts = vec![
        CODING_AGENT_LAYER.trim().to_string(),
        HARNESS_CORE.trim().to_string(),
        WRITING_LAYER.trim().to_string(),
    ];
    parts.extend(context.conditional_layers());
    parts.join("\n\n")
}

const HUMAN_MANAGED_LINE: &str =
    "The user leads this session; your desk keeps track but does not drive it.";
const AGENT_MANAGED_LINE: &str = "This is work you took on at your desk, toward its objective. If the user steps in and messages this session directly, ownership transfers to them.";

fn work_session_layer(context: &PromptContext) -> String {
    let line = if context.agent_managed {
        AGENT_MANAGED_LINE
    } else {
        HUMAN_MANAGED_LINE
    };
    WORK_SESSION_LAYER.trim().replace("{managed_line}", line)
}

pub fn conversation_prompt(context: &PromptContext) -> String {
    let mut parts = vec![
        CODING_AGENT_LAYER.trim().to_string(),
        HARNESS_CORE.trim().to_string(),
        WRITING_LAYER.trim().to_string(),
    ];
    parts.extend(context.conditional_layers());
    parts.push(work_session_layer(context));
    parts.join("\n\n")
}

/// Base execution prompt with no optional capabilities — used by tests and any
/// caller that has not computed a `PromptContext`.
pub fn coding_system_prompt() -> String {
    coding_prompt(&PromptContext::default())
}

/// The prompt for an agent's desk: the harness core, how to write, and the desk layer only.
///
/// No [`CODING_AGENT_LAYER`] (it claims a full shell and filesystem the desk
/// does not have) and no workspace memory or vault layers.
pub fn coordination_prompt(_context: &PromptContext) -> String {
    [
        HARNESS_CORE.trim(),
        WRITING_LAYER.trim(),
        DESK_LAYER.trim(),
        TASK_WRITING_LAYER.trim(),
    ]
    .join("\n\n")
}

/// Budget only optional file contents, never the seat's tool/permission rules or user messages.
/// The two dynamic allocations add up across prompt composition; memory reseeds use the same
/// limits. Source references always survive. Budgets are bytes, not characters or model tokens.
pub(crate) fn dynamic_limits(role: crate::surface::SeatRole) -> (usize, usize) {
    use crate::surface::SeatRole::*;
    // Identity (or Lead brief), memory block
    match role {
        Lane => (1_200, 3_200),
        Work => (2_400, 6_000),
        Desk => (3_200, 5_000),
        Lead => (3_200, 5_000),
    }
}

/// Omit incomplete lines, not half a constraint (including in a multibyte character).
pub(crate) fn excerpt(text: &str, bytes: usize) -> &str {
    if text.len() <= bytes { return text; }
    let end = text.as_bytes()[..bytes].iter().rposition(|b| *b == b'\n').unwrap_or(0);
    text[..end].trim_end()
}

/// Use a short shell-readable path when it really is relative to HOME. Never invent a
/// stock path for an alternate workspace. If a locator *itself* exceeds the excerpt
/// budget, retaining the exact locator takes precedence over truncating an address.
pub(crate) fn prompt_path(path: &std::path::Path) -> String {
    if let Some(home) = std::env::var_os("HOME").filter(|h| !h.is_empty())
        && let Ok(relative) = path.strip_prefix(std::path::Path::new(&home))
    {
        return format!("~/{}", relative.display());
    }
    path.display().to_string()
}

fn identity_context(agent_id: &str, body: &str, role: crate::surface::SeatRole, source: Option<&std::path::Path>) -> String {
    let body = body.trim();
    let (limit, _) = dynamic_limits(role);
    if body.len() <= limit { return body.to_owned(); }
    let path = source.map(std::path::Path::to_owned).unwrap_or_else(||
        crate::coordination::agents_root(&crate::config::snippet_home().join("lead"))
            .join(agent_id).join("identity.md"));
    let reference = format!("Identity preview only. Read the full role and preferences at {} with a read-only file lookup before applying them.", prompt_path(&path));
    format!("{reference}\n\n{}", excerpt(body, limit.saturating_sub(reference.len() + 2)))
}

/// Live lease handoffs use the exact same budget as a session started with this identity.
pub(crate) fn work_identity_at(home: &crate::coordination::AgentHome) -> Result<String, crate::coordination::IdentityError> {
    Ok(identity_context(home.agent_id(), &home.read_identity()?, crate::surface::SeatRole::Work, Some(&home.identity_path())))
}

pub(crate) fn lead_brief_context(brief: &str, wake: bool) -> String {
    use sha2::{Digest, Sha256};
    let brief = brief.trim();
    if brief.is_empty() {
        return if wake { "No standing brief yet.".into() } else { String::new() };
    }
    // An immutable reference per content revision works across process restarts and resumed CLI
    // sessions. No "already seen" cache that could hide a changed brief from a live seat.
    let hash = format!("{:x}", Sha256::digest(brief.as_bytes()));
    let revision = format!("Standing brief revision {}.", &hash[..16]);
    if wake {
        return format!("{revision} If you haven't read this revision, read `update_brief` without content before acting.");
    }
    let (budget, _) = dynamic_limits(crate::surface::SeatRole::Lead);
    if brief.len() + revision.len() + 2 <= budget {
        return format!("{revision}\n\n{brief}");
    }
    let note = format!("{revision} Preview only; read `update_brief` without content before acting on priorities or replacing the brief.");
    format!("{note}\n\n{}", excerpt(brief, budget.saturating_sub(note.len() + 2)))
}

pub fn lead_system_prompt() -> String {
    // Orchestrator only. Do not stack CODING_AGENT_LAYER — its
    // identities ("full filesystem", "own the task end to end") made Mission
    // Control advertise as a general engineer and skip list_sessions.
    let brief = lead_brief_context(&crate::mission_autonomy::read_brief(), false);
    if brief.trim().is_empty() {
        [HARNESS_CORE.trim(), WRITING_LAYER.trim(), LEAD_LAYER.trim()].join("\n\n")
    } else {
        format!(
            "{}\n\n{}\n\n{}\n\n## Your brief (as of this session's start)\n\n{}",
            HARNESS_CORE.trim(),
            WRITING_LAYER.trim(),
            LEAD_LAYER.trim(),
            brief.trim()
        )
    }
}

/// The normal shared session contract plus a bounded researched identity.
/// The role overlay changes judgment and specialization, not the session's
/// execution, safety, or conversation rules.
pub struct SpecializedAgentPromptContext<'a> {
    pub agent_id: &'a str,
    pub identity: &'a str,
    pub identity_path: Option<&'a std::path::Path>,
    pub context: &'a PromptContext,
}

/// Introduce an agent without giving a delegated lane its desk's duties.
fn identity_overlay(agent_id: &str, identity: &str, reflect: bool) -> String {
    let reflection = if reflect {
        "\n\n## Improving yourself\n\nJudge how the playbook held up. Where memory writes are enabled, keep what changes future work in the agent's playbook. Put role-changing lessons in your report for your desk to weigh; if it changes your identity, the user and Lead are told."
    } else {
        ""
    };
    format!(
        "## Your identity: {agent_id}\n\nThis sets your expertise, judgment and voice. Your seat's rules still govern how you work and finish.\n\n{identity}{reflection}\n",
        identity = identity.trim(),
    )
}

/// A delegated lane's prompt: the execution contract and the lane layer,
/// without the harness core, plus the assigned agent's identity.
pub fn lane_prompt(context: &PromptContext, identity: Option<(&str, &str)>) -> String {
    let mut parts = vec![CODING_AGENT_LAYER.trim().to_string()];
    parts.extend(context.conditional_layers());
    parts.push(LANE_LAYER.trim().to_string());
    let base = parts.join("\n\n");
    match identity {
        Some((agent_id, body)) => format!(
            "{base}\n\n{}",
            identity_overlay(
                agent_id,
                &identity_context(agent_id, body, crate::surface::SeatRole::Lane, None),
                false,
            )
        ),
        None => base,
    }
}

pub fn specialized_agent_system_prompt(context: SpecializedAgentPromptContext<'_>) -> String {
    format!(
        "{base}\n\n{overlay}",
        base = conversation_prompt(context.context),
        overlay = identity_overlay(
            context.agent_id,
            &identity_context(context.agent_id, context.identity, crate::surface::SeatRole::Work, context.identity_path),
            true,
        ),
    )
}

/// The prompt for an agent's coordination session: the restricted coordination
/// contract plus the agent's own identity.
///
/// Uses [`coordination_prompt`] rather than the conversation prompt so the
/// session is not told it has bash and full filesystem access it was never
/// given.
pub fn specialized_coordination_prompt(context: SpecializedAgentPromptContext<'_>) -> String {
    format!(
        "{base}\n\n{overlay}",
        base = coordination_prompt(context.context),
        overlay = identity_overlay(
            context.agent_id,
            &identity_context(context.agent_id, context.identity, crate::surface::SeatRole::Desk, context.identity_path),
            true,
        ),
    )
}

#[cfg(test)]
mod seat_layer_tests {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};

    const HARNESS_CORE_MAX_BYTES: usize = 5_300;
    const DESK_LAYER_MAX_BYTES: usize = 7_000;
    const TASK_WRITING_LAYER_MAX_BYTES: usize = 1_300;
    const WORK_SESSION_LAYER_MAX_BYTES: usize = 4_400;
    const LANE_LAYER_MAX_BYTES: usize = 1_900;
    const LEAD_LAYER_MAX_BYTES: usize = 7_000;

    #[test]
    fn live_identity_preview_points_to_its_actual_agent_home() {
        let tmp = tempfile::tempdir().unwrap();
        let home = crate::coordination::AgentHome::new(tmp.path(), "builder").unwrap();
        std::fs::create_dir_all(home.root()).unwrap();
        let body = "Preference from the custom home.\n".repeat(900);
        std::fs::write(home.identity_path(), &body).unwrap();
        let preview = work_identity_at(&home).unwrap();
        assert!(preview.contains(&prompt_path(&home.identity_path())));
        assert!(preview.contains("Preference from the custom home."));
        assert_eq!(home.read_identity().unwrap(), body);
    }

    #[test]
    fn long_sources_do_not_displace_role_rules_and_resumed_wakes_identify_changes() {
        let body = format!("Preference: concise updates.\n{}TAIL", "words 🦀\n".repeat(10_000));
        for role in [crate::surface::SeatRole::Desk, crate::surface::SeatRole::Work, crate::surface::SeatRole::Lane] {
            let preview = identity_context("builder", &body, role, None);
            assert!(preview.len() <= dynamic_limits(role).0);
            assert!(preview.contains("builder/identity.md") && preview.contains("Preference: concise updates."));
            assert!(!preview.contains("TAIL"));
        }
        let seed = lead_brief_context(&body, false);
        let wake = lead_brief_context(&body, true);
        assert!(seed.len() <= dynamic_limits(crate::surface::SeatRole::Lead).0);
        assert!(seed.starts_with(wake.split_once(". ").unwrap().0));
        assert!(wake.len() < 220 && !wake.contains("Preference:"));
        let edited = body.replace("TAIL", "changed");
        assert_ne!(wake, lead_brief_context(&edited, true)); // edit outside preview survives
        assert!(lead_brief_context(&edited, false).contains(lead_brief_context(&edited, true).split_once('.').unwrap().0));
        assert_eq!(excerpt("🦀x", 2), "");
    }

    #[test]
    fn every_seat_prompt_includes_harness_core_exactly_once() {
        let ctx = PromptContext::default();
        let identity = "Finds primary sources.";
        let seat = || SpecializedAgentPromptContext {
            agent_id: "researcher",
            identity,
            identity_path: None,
            context: &ctx,
        };
        let specialized_work = specialized_agent_system_prompt(seat());
        let specialized_desk = specialized_coordination_prompt(seat());
        for prompt in [&specialized_work, &specialized_desk] {
            assert_eq!(
                prompt.matches(identity).count(),
                1,
                "seat includes its identity once"
            );
        }
        let heading = "## The harness you live in";
        for (name, prompt) in [
            ("coding_system_prompt", coding_system_prompt()),
            ("conversation_prompt", conversation_prompt(&ctx)),
            ("coordination_prompt", coordination_prompt(&ctx)),
            ("lead_system_prompt", lead_system_prompt()),
            ("specialized_agent_system_prompt", specialized_work),
            ("specialized_coordination_prompt", specialized_desk),
        ] {
            let count = prompt.matches(heading).count();
            assert_eq!(
                count, 1,
                "{name} expected `{heading}` once, found {count} times"
            );
        }
    }

    #[test]
    fn specialized_lane_keeps_expertise_without_memory_write_or_desk_reflection() {
        let ctx = PromptContext {
            memory: true,
            memory_writable: false,
            ..PromptContext::default()
        };
        let identity = "Finds primary sources.";
        let prompt = lane_prompt(&ctx, Some(("researcher", identity)));
        assert_eq!(prompt.matches(identity).count(), 1);
        assert!(prompt.contains(MEMORY_GUIDANCE_LAYER.trim()));
        assert!(!prompt.contains(MEMORY_WRITE_LAYER.trim()));
        assert!(!prompt.contains("## Improving yourself"));
        assert!(prompt.contains("message_parent"));
    }

    #[test]
    fn layer_sizes_stay_within_budget() {
        assert!(
            HARNESS_CORE.len() < HARNESS_CORE_MAX_BYTES,
            "HARNESS_CORE is {} bytes (limit {HARNESS_CORE_MAX_BYTES})",
            HARNESS_CORE.len()
        );
        for (name, body, limit) in [
            ("DESK_LAYER", DESK_LAYER, DESK_LAYER_MAX_BYTES),
            (
                "TASK_WRITING_LAYER",
                TASK_WRITING_LAYER,
                TASK_WRITING_LAYER_MAX_BYTES,
            ),
            (
                "WORK_SESSION_LAYER",
                WORK_SESSION_LAYER,
                WORK_SESSION_LAYER_MAX_BYTES,
            ),
            ("LANE_LAYER", LANE_LAYER, LANE_LAYER_MAX_BYTES),
            ("LEAD_LAYER", LEAD_LAYER, LEAD_LAYER_MAX_BYTES),
        ] {
            assert!(
                body.len() < limit,
                "{name} is {} bytes (limit {limit})",
                body.len()
            );
        }
    }

    const DESK_GUIDE_MAX_BYTES: usize = 9_000;

    #[test]
    fn desk_guide_fits_and_covers_every_topic_the_desk_layer_names() {
        assert!(
            DESK_GUIDE.len() <= DESK_GUIDE_MAX_BYTES,
            "desk_guide.md is {} bytes (limit {DESK_GUIDE_MAX_BYTES})",
            DESK_GUIDE.len()
        );
        let named: Vec<&str> = DESK_LAYER
            .split_once("topics: ")
            .expect("desk_layer.md names the desk.guide topics")
            .1
            .split_once('.')
            .unwrap()
            .0
            .split(',')
            .map(str::trim)
            .collect();
        let topics = desk_guide_topics();
        assert_eq!(
            topics,
            [
                "loop",
                "threads",
                "drafting",
                "orchestration",
                "parallelism",
                "learning"
            ]
        );
        for topic in &named {
            let section = desk_guide_section(topic)
                .unwrap_or_else(|| panic!("desk_guide.md has no `## {topic}`"));
            assert!(section.starts_with(&format!("## {topic}\n")), "{section}");
            assert!(
                !section[3..].contains("\n## "),
                "{topic} runs into the next topic"
            );
        }
        assert_eq!(named.len(), topics.len());
        assert!(
            desk_guide_section("parallelism")
                .unwrap()
                .contains("desk.parallelism")
        );
        assert!(desk_guide_section("nope").is_none());
    }

    #[test]
    fn user_facing_tool_schemas_include_the_bounded_post_guidance() {
        use crate::coordination_tools::{self as ct, POST_BODY};
        use crate::tools::Tool;
        assert!(
            !POST_BODY.trim().is_empty() && POST_BODY.len() < 240,
            "POST_BODY is {} bytes",
            POST_BODY.len()
        );
        for def in [
            ct::SendAgentMessage.definition(),
            ct::GroupThread.definition(),
            ct::PostTaskCoordination.definition(),
            ct::PostCoordinationMessage.definition(),
        ] {
            let body = def.input_schema["properties"]["body"]["description"]
                .as_str()
                .unwrap_or_default();
            assert!(
                body.contains(POST_BODY),
                "`{}` body lacks the post shape",
                def.name
            );
        }
    }

    #[test]
    fn prompt_layers_never_use_em_dashes() {
        let ctx = PromptContext {
            memory: true,
            memory_writable: true,
            ..PromptContext::default()
        };
        for (name, body) in [
            ("HARNESS_CORE", HARNESS_CORE.to_string()),
            ("DESK_GUIDE", DESK_GUIDE.to_string()),
            ("coding_system_prompt", coding_system_prompt()),
            ("conversation_prompt", conversation_prompt(&ctx)),
            ("coordination_prompt", coordination_prompt(&ctx)),
            ("LEAD_LAYER", LEAD_LAYER.to_string()),
            ("lane_prompt", lane_prompt(&ctx, None)),
            ("GIT_WORKTREE_LAYER", GIT_WORKTREE_LAYER.to_string()),
            ("SKILLS_LAYER", SKILLS_LAYER.to_string()),
            ("VAULT_LAYER", VAULT_LAYER.to_string()),
            ("VISION_LAYER", VISION_LAYER.to_string()),
            ("NO_VISION_LAYER", NO_VISION_LAYER.to_string()),
        ] {
            assert!(!body.contains('\u{2014}'), "{name} contains an em dash");
        }
        assert!(HARNESS_CORE.contains("em dashes"));
        assert!(LANE_LAYER.contains("em dashes"));
        for role in ["work", "lead", "desk", "lane"] {
            let (defs, _) = crate::lanes::role_tool_definitions(role, None)
                .unwrap_or_else(|| panic!("missing role_tool_definitions for {role}"));
            for d in defs {
                let text = format!("{} {}", d.description, d.input_schema);
                assert!(
                    !text.contains('\u{2014}'),
                    "{role} tool `{}` contains an em dash",
                    d.name
                );
            }
        }
        let key = Some("k".to_string());
        let mut work = crate::session::work_tool_registry(key.clone(), None).definitions();
        work.extend(crate::meta::conversation_meta_definitions_for(false, true));
        let mut lead = crate::session::lead_tool_registry(key).definitions();
        lead.extend(crate::meta::conversation_meta_definitions_for(false, false));
        let code_mode = [
            (crate::surface::SeatRole::Work, work),
            (crate::surface::SeatRole::Lead, lead),
        ]
        .into_iter()
        .flat_map(|(role, defs)| {
            crate::code_mode::runner::seat_tools(role, defs, crate::config::ToolMode::Code).0
        });
        for d in code_mode.chain(crate::harness::prompts::summarizer_tools()) {
            let text = format!("{} {}", d.description, d.input_schema);
            assert!(
                !text.contains('\u{2014}'),
                "tool `{}` contains an em dash",
                d.name
            );
        }
    }

    #[test]
    fn backticked_tool_names_in_prompts_are_known_or_allowlisted() {
        let mut role_tools: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();
        let mut all_known: BTreeSet<String> = BTreeSet::new();
        for role in ["work", "lead", "desk", "lane"] {
            let (defs, _) = crate::lanes::role_tool_definitions(role, None)
                .unwrap_or_else(|| panic!("missing role_tool_definitions for {role}"));
            let mut names: BTreeSet<String> = BTreeSet::new();
            for d in defs {
                if let Some(actions) = d
                    .input_schema
                    .pointer("/properties/action/enum")
                    .and_then(serde_json::Value::as_array)
                {
                    for a in actions.iter().filter_map(serde_json::Value::as_str) {
                        names.insert(format!("{}.{a}", d.name));
                    }
                }
                names.insert(d.name);
            }
            if role == "desk" {
                let cli_defs = crate::surface::desk_cli_definitions(
                    &crate::session::coordination_tool_registry(Some("k".into())).definitions(),
                );
                for d in cli_defs {
                    if let Some((surf, _)) = d.name.split_once('.') {
                        names.insert(surf.to_string());
                    }
                    names.insert(d.name);
                }
            }
            all_known.extend(names.iter().cloned());
            role_tools.insert(role, names);
        }
        for name in crate::meta::META_TOOL_NAMES {
            all_known.insert(name.to_string());
        }

        // Non-tool snake_case parameters, enums, fields, reactions, and agent ids.
        let arg_allow: BTreeSet<&str> = [
            "agent_id",
            "allow_next_shell",
            "approval_id",
            "artifact_id",
            "blocked_by",
            "continuation_of",
            "handoff_mode",
            "heard_none",
            "in_minutes",
            "in_progress",
            "in_reply_to",
            "in_review",
            "include_hidden",
            "interrupted_reply",
            "keep_awake",
            "lane_id",
            "lead",
            "next_step",
            "other_party",
            "played_audio",
            "read_only",
            "reply_in",
            "reply_to",
            "review_escalated",
            "review_of",
            "room_limit",
            "set_rule",
            "snooze_days",
            "task_id",
            "thumbs_up",
            "updated_at",
            "verify_mode",
            "wake",
            "waiting_on",
            "wake_at",
        ]
        .into_iter()
        .collect();

        let shared_core = [
            "process.watch",
            "update_plan",
            "task.follow_up",
            "task.pass",
            "task.invite",
            "wake.once",
            "wake.every",
        ];
        let exemptions_for = |role: &str| -> BTreeSet<&'static str> {
            let extra: &[&'static str] = match role {
                "work" => &["terminate_loop"],
                "desk" => &["ask_user", "present.show"],
                "lane" => &[
                    "present.show",
                    "read.chats",
                    "read.thread",
                    "message.post",
                    "message.send",
                ],
                _ => &[],
            };
            shared_core.iter().chain(extra).copied().collect()
        };

        let default_ctx = PromptContext::default();
        let has_skills = !crate::skills::discover().is_empty();
        let work_full_ctx = PromptContext {
            worktree: true,
            memory: true,
            memory_writable: true,
            skills: has_skills,
            vault: true,
            agent_managed: false,
            images: true,
        };
        let lane_full_ctx = PromptContext {
            memory_writable: false,
            ..work_full_ctx
        };

        let seats = [
            ("work", "coding_system_prompt", coding_system_prompt()),
            (
                "work",
                "conversation_prompt",
                conversation_prompt(&default_ctx),
            ),
            (
                "work",
                "conversation_prompt(all_caps)",
                conversation_prompt(&work_full_ctx),
            ),
            (
                "desk",
                "coordination_prompt",
                coordination_prompt(&default_ctx),
            ),
            ("lead", "lead_system_prompt", lead_system_prompt()),
            ("lane", "lane_prompt", lane_prompt(&default_ctx, None)),
            (
                "lane",
                "lane_prompt(all_caps)",
                lane_prompt(&lane_full_ctx, None),
            ),
        ];

        let mut unknown = Vec::new();
        for (role, label, text) in seats {
            let tools = &role_tools[role];
            let exempt = exemptions_for(role);
            let mut parts = text.split('`');
            let _ = parts.next();
            while let Some(span) = parts.next() {
                if parts.next().is_none() {
                    break;
                }
                let dotted = span
                    .split_once('.')
                    .is_some_and(|(t, _)| crate::surface::is_surface(t));
                let looks_like_tool = dotted
                    || (span.contains('_')
                        && !span.is_empty()
                        && span.bytes().all(|b| matches!(b, b'a'..=b'z' | b'_')))
                    || all_known.contains(span);
                if looks_like_tool
                    && !tools.contains(span)
                    && !arg_allow.contains(span)
                    && !exempt.contains(span)
                {
                    unknown.push(format!("{label} ({role}): `{span}`"));
                }
            }
        }
        assert!(
            unknown.is_empty(),
            "seat prompts name tools absent from that seat's tool set: {unknown:?}"
        );
    }
}
