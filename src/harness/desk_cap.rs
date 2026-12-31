use serde_json::Value;

pub(super) const SOFT_CAP: u32 = 20;
pub(super) const HARD_CAP: u32 = 25;
pub(super) const WRAPUP_BUDGET: u32 = 5;

pub(super) const WRAPUP_TOOLS: &[&str] = &[
    "message.send",
    "message.group",
    "message.task",
    "event.ack",
    "event.noop",
    "event.defer",
    "event.release",
    "event.hidden",
    "session.create",
    "task.start",
    "task.claim",
    "task.decline",
    "task.answer",
    "task.cancel",
    "task.retry",
    "task.update",
    "present.share",
    "present.upload",
];

pub(super) const SOFT_WARNING: &str = "<system-reminder>Desk turn soft limit reached (20 rounds). Route every open event now: answer it (re=<id>), delegate it (`session.create` + `task.start`), `event.defer` it, or hand a group round on (`event.release assign=`). Reads and investigation are refused from here; only `snippet tool` coordination calls run. Recover idle work with `snippet tool task.session session_id=... profile=... resume=true re=...`. Each parallel call counts; chain commands in one bash. A second defer of the same event under this limit follows your `desk.overflow` policy. Batch the calls and end your turn.</system-reminder>";

#[derive(Debug, PartialEq, Eq)]
pub(super) enum CapStep {
    Run,
    RunWithWarning,
    Block(String),
}

#[derive(Debug, Default)]
pub(super) struct DeskCap {
    rounds: u32,
    wrapups: u32,
    review_reports: u32,
}

impl DeskCap {
    pub(super) fn reset(&mut self) {
        *self = Self::default();
    }

    pub(super) fn under_pressure(&self) -> bool {
        self.rounds >= SOFT_CAP
    }

    #[cfg(test)]
    pub(super) fn on_call(&mut self, tool_name: &str, args: &Value) -> CapStep {
        self.on_call_in_review(tool_name, args, false)
    }

    pub(super) fn on_call_in_review(
        &mut self,
        tool_name: &str,
        args: &Value,
        review_active: bool,
    ) -> CapStep {
        self.rounds = self.rounds.saturating_add(1);
        let review_escape =
            review_active && self.review_reports == 0 && is_review_plan_command(tool_name, args);
        if review_escape {
            self.review_reports += 1;
        }
        if self.rounds == SOFT_CAP {
            return CapStep::RunWithWarning;
        }
        if self.rounds < SOFT_CAP {
            return CapStep::Run;
        }
        let wrapup = is_wrapup_command(tool_name, args);
        if self.rounds <= HARD_CAP {
            return if wrapup || review_escape {
                CapStep::Run
            } else {
                CapStep::Block(route_now_message())
            };
        }
        if review_escape {
            return CapStep::Run;
        }
        if !wrapup {
            return CapStep::Block(blocked_message(WRAPUP_BUDGET.saturating_sub(self.wrapups)));
        }
        if self.wrapups >= WRAPUP_BUDGET {
            return CapStep::Block(blocked_message(0));
        }
        self.wrapups += 1;
        CapStep::Run
    }
}

fn route_now_message() -> String {
    format!(
        "Route now: past the desk soft limit ({SOFT_CAP} rounds) reads and investigation are refused. Answer, delegate (`session.create` + `task.start`), `event.defer` or `event.release assign=`, calling `bash` with only `snippet tool <name> key=value ...` commands, then end your turn. During a daemon self-review, one bounded `snippet tool progress.report summary='plan: ...'` remains allowed."
    )
}

fn blocked_message(left: u32) -> String {
    if left == 0 {
        return format!(
            "Desk turn cap reached ({HARD_CAP} tool rounds) and all {WRAPUP_BUDGET} wrap-up calls are used. End this turn now; open events come back next turn. During a daemon self-review, one bounded `snippet tool progress.report summary='plan: ...'` still runs."
        );
    }
    format!(
        "Desk turn cap reached ({HARD_CAP} tool rounds). Investigation is blocked; end this turn now. To wrap up ({left} calls left), call `bash` with only `snippet tool <name> key=value ...` commands, chained with `&&` or `;` if needed, and nothing else: no reads, pipes, redirects, `$(...)` or other programs. <name> is one of: {}, or task.session session_id=... profile=... [resume=true re=...]. During a daemon self-review, one bounded `snippet tool progress.report summary='plan: ...'` still runs.",
        WRAPUP_TOOLS.join(", ")
    )
}

fn is_review_plan_command(tool_name: &str, args: &Value) -> bool {
    if tool_name != "bash" {
        return false;
    }
    let Some(cmd) = args.get("command").and_then(Value::as_str) else {
        return false;
    };
    let Some(commands) = split_commands(cmd) else {
        return false;
    };
    commands.len() == 1 && is_review_plan_words(&commands[0])
}

fn is_review_plan_words(words: &[String]) -> bool {
    let [program, tool, name, summary] = words else {
        return false;
    };
    if !(program == "snippet" || program.ends_with("/snippet"))
        || tool != "tool"
        || name != "progress.report"
    {
        return false;
    }
    let Some(summary) = summary.strip_prefix("summary=") else {
        return false;
    };
    let summary = summary.trim();
    summary.starts_with("plan:")
        && !summary[5..].trim().is_empty()
        && summary.len() <= 400
        && !summary.contains('\n')
}

pub(super) fn is_wrapup_command(tool_name: &str, args: &Value) -> bool {
    if tool_name != "bash" {
        return false;
    }
    let Some(cmd) = args.get("command").and_then(Value::as_str) else {
        return false;
    };
    let Some(commands) = split_commands(cmd) else {
        return false;
    };
    !commands.is_empty() && commands.iter().all(|words| is_wrapup_words(words))
}

fn is_wrapup_words(words: &[String]) -> bool {
    let [program, tool, name, ..] = words else {
        return false;
    };
    (program == "snippet" || program.ends_with("/snippet"))
        && tool == "tool"
        && (WRAPUP_TOOLS.contains(&name.as_str())
            || (name == "task.session" && profile_only(&words[3..])))
}

fn profile_only(args: &[String]) -> bool {
    let mut seen = std::collections::HashSet::new();
    for arg in args {
        let Some((key, value)) = arg.split_once('=') else {
            return false;
        };
        if !seen.insert(key)
            || value.is_empty()
            || !matches!(key, "session_id" | "profile" | "resume" | "re" | "note")
            || (key == "resume" && value != "true")
            || !value
                .chars()
                .all(|c| c.is_alphanumeric() || "_./,:- ".contains(c))
        {
            return false;
        }
    }
    seen.contains("session_id")
        && seen.contains("profile")
        && (!seen.contains("resume") || seen.contains("re"))
}

// Check every command, not words inside a quoted task brief. This is a workflow guard, not a sandbox.
pub(crate) fn desk_command(cmd: &str) -> bool {
    split_commands(cmd).is_some_and(|commands| {
        !commands.is_empty()
            && commands.iter().all(|words| match words[0].as_str() {
                "snippet" => words.get(1).is_some_and(|s| s == "tool"),
                "cat" | "head" | "tail" | "ls" | "pwd" | "wc" | "date" | "stat" | "grep" | "rg" => {
                    !words.iter().any(|s| {
                        s.starts_with("--pre")
                            || s.starts_with("--follow")
                            || s == "-f"
                            || s.starts_with("--set")
                    })
                }
                _ => false,
            })
    })
}

fn split_commands(cmd: &str) -> Option<Vec<Vec<String>>> {
    let mut commands = Vec::new();
    let mut words: Vec<String> = Vec::new();
    let mut word = String::new();
    let mut in_word = false;
    let mut chars = cmd.chars().peekable();
    let end_word = |words: &mut Vec<String>, word: &mut String, in_word: &mut bool| {
        if *in_word {
            words.push(std::mem::take(word));
            *in_word = false;
        }
    };
    while let Some(c) = chars.next() {
        match c {
            ' ' | '\t' | '\r' => end_word(&mut words, &mut word, &mut in_word),
            '\n' | ';' => {
                end_word(&mut words, &mut word, &mut in_word);
                if !words.is_empty() {
                    commands.push(std::mem::take(&mut words));
                }
            }
            '&' => {
                if chars.next_if_eq(&'&').is_none() {
                    return None;
                }
                end_word(&mut words, &mut word, &mut in_word);
                if words.is_empty() {
                    return None;
                }
                commands.push(std::mem::take(&mut words));
            }
            '|' | '<' | '>' | '`' | '(' | ')' => return None,
            '$' if chars.peek() == Some(&'(') => return None,
            '#' if !in_word => while chars.next_if(|&n| n != '\n').is_some() {},
            '\\' => match chars.next() {
                Some('\n') => {}
                Some(n) => {
                    word.push(n);
                    in_word = true;
                }
                None => return None,
            },
            '\'' => {
                in_word = true;
                loop {
                    match chars.next()? {
                        '\'' => break,
                        n => word.push(n),
                    }
                }
            }
            '"' => {
                in_word = true;
                loop {
                    match chars.next()? {
                        '"' => break,
                        '`' => return None,
                        '$' if chars.peek() == Some(&'(') => return None,
                        '\\' => word.push(chars.next()?),
                        n => word.push(n),
                    }
                }
            }
            n => {
                word.push(n);
                in_word = true;
            }
        }
    }
    end_word(&mut words, &mut word, &mut in_word);
    if !words.is_empty() {
        commands.push(words);
    }
    Some(commands)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn desk_routes_builds_instead_of_running_them() {
        assert!(desk_command(
            "snippet tool task.start description='cargo build && git push' && cat memory.md"
        ));
        for cmd in [
            "cargo build",
            "snippet tool read.board; ~/flutter/bin/flutter build apk",
            "cat a > b",
            "snippet tool message.send body=\"$(git push)\"",
            "ssh mac",
            "tail -f file",
        ] {
            assert!(!desk_command(cmd), "{cmd}");
        }
    }

    fn bash(cmd: &str) -> Value {
        json!({"command": cmd})
    }

    #[test]
    fn recovery_does_not_open_other_session_controls() {
        let base = "snippet tool task.session session_id=s/c profile=gpt-astra";
        for suffix in [
            "",
            " note='Move model.' re=ev-a",
            " resume=true re=ev-a,ev-b",
        ] {
            assert_eq!(
                past_cap().on_call("bash", &bash(&format!("{base}{suffix}"))),
                CapStep::Run
            );
        }
        for suffix in [
            "resume=true",
            "allow_next_shell=ls",
            "approval_id=1:x",
            "to_agent=b",
            "tool_mode=code",
            "profile=x",
            "note=$extra",
            "--allow-next-shell",
        ] {
            assert!(!is_wrapup_command(
                "bash",
                &bash(&format!("{base} {suffix}"))
            ));
        }
    }

    #[test]
    fn a_desk_past_its_cap_can_still_store_a_file_and_send_it() {
        let cmd = "snippet tool present.upload path=/tmp/a.txt title=A && snippet tool message.send to=human body=Done";
        assert_eq!(past_cap().on_call("bash", &bash(cmd)), CapStep::Run);
    }

    fn past_cap() -> DeskCap {
        let mut cap = DeskCap::default();
        for round in 1..=HARD_CAP {
            let cmd = if round <= SOFT_CAP {
                "rg foo"
            } else {
                "snippet tool event.noop ids=e0"
            };
            assert!(!matches!(
                cap.on_call("bash", &bash(cmd)),
                CapStep::Block(_)
            ));
        }
        cap
    }

    #[test]
    fn final_messages_pass_the_cap_and_investigation_does_not() {
        let mut cap = past_cap();
        for cmd in [
            "cat notes.md",
            "rg -n cap src",
            "snippet tool read.thread thread_id=t1",
            "snippet tool message.send to=human text=hi && cat x",
            "snippet tool message.send to=human text=hi; ls",
            "snippet tool message.send to=human text=hi | tee log",
            "snippet tool message.send to=human text=\"$(cat x)\"",
            "snippet tool message.send to=human text=`cat x`",
            "snippet tool message.send to=human text=hi > out",
            "snippet tool message.send to=human text=hi & cat x",
            "snippet tool message.send to=human text='unterminated",
        ] {
            assert!(
                matches!(cap.on_call("bash", &bash(cmd)), CapStep::Block(_)),
                "{cmd}"
            );
        }
        assert!(matches!(
            cap.on_call("view_image", &json!({"path": "a.png"})),
            CapStep::Block(_)
        ));
        for cmd in [
            "snippet tool message.group thread_id=g1 text=\"Done && shipped; see PR | notes\"",
            "snippet tool message.send to=human text='It is $(fine) here' re=e1",
            "snippet tool event.ack ids=e1 && snippet tool event.noop ids=e2,e3",
            "snippet tool event.release thread_id=g1 assign=acra",
            "/home/snippet/.cargo/bin/snippet tool message.send to=human text=\"line one\nline two\"",
        ] {
            assert_eq!(cap.on_call("bash", &bash(cmd)), CapStep::Run, "{cmd}");
        }
        assert!(matches!(
            cap.on_call(
                "bash",
                &bash("snippet tool message.send to=human text=late")
            ),
            CapStep::Block(_)
        ));
    }

    #[test]
    fn blocked_calls_do_not_spend_the_wrapup_budget() {
        let mut cap = past_cap();
        for _ in 0..20 {
            assert!(matches!(
                cap.on_call("bash", &bash("cat x")),
                CapStep::Block(_)
            ));
        }
        assert_eq!(
            cap.on_call(
                "bash",
                &bash("snippet tool message.group thread_id=g1 text=done")
            ),
            CapStep::Run
        );
        cap.reset();
        for _ in 1..SOFT_CAP {
            assert_eq!(cap.on_call("bash", &bash("cat x")), CapStep::Run);
        }
        assert!(!cap.under_pressure());
        assert_eq!(cap.on_call("bash", &bash("cat x")), CapStep::RunWithWarning);
        assert!(cap.under_pressure());
    }

    #[test]
    fn self_review_plan_escapes_the_cap_once_without_opening_investigation() {
        let plan = "snippet tool progress.report summary='plan: verify the fix and file follow-up'";
        let mut cap = past_cap();
        for _ in 0..WRAPUP_BUDGET {
            assert_eq!(
                cap.on_call("bash", &bash("snippet tool event.noop ids=e4")),
                CapStep::Run
            );
        }
        assert!(matches!(
            cap.on_call("bash", &bash("snippet tool event.noop ids=e5")),
            CapStep::Block(_)
        ));
        assert!(matches!(
            cap.on_call_in_review("bash", &bash(plan), false),
            CapStep::Block(_)
        ));
        assert_eq!(
            cap.on_call_in_review("bash", &bash(plan), true),
            CapStep::Run
        );
        assert!(matches!(
            cap.on_call_in_review("bash", &bash(plan), true),
            CapStep::Block(_)
        ));
        assert!(matches!(
            cap.on_call_in_review("bash", &bash("rg -n review src"), true),
            CapStep::Block(_)
        ));

        let mut cap = DeskCap::default();
        for _ in 1..SOFT_CAP {
            cap.on_call_in_review("bash", &bash("cat notes"), true);
        }
        assert_eq!(
            cap.on_call_in_review("bash", &bash(plan), true),
            CapStep::RunWithWarning
        );
        assert!(matches!(
            cap.on_call_in_review("bash", &bash(plan), true),
            CapStep::Block(_)
        ));
        assert!(matches!(
            cap.on_call_in_review("bash", &bash("cat more-notes"), true),
            CapStep::Block(_)
        ));
    }

    #[test]
    fn review_escape_requires_the_bounded_plan_shape() {
        let mut cap = past_cap();
        for cmd in [
            "snippet tool progress.report summary='ordinary progress'",
            "snippet tool progress.report summary='plan:'",
            "snippet tool progress.report summary='plan: ok' extra=yes",
            "snippet tool progress.report summary='plan: ok' && cat notes",
        ] {
            assert!(
                matches!(
                    cap.on_call_in_review("bash", &bash(cmd), true),
                    CapStep::Block(_),
                ),
                "{cmd}"
            );
        }
    }

    #[test]
    fn past_the_soft_cap_only_routing_calls_run_until_the_hard_cap() {
        let mut cap = DeskCap::default();
        for _ in 1..SOFT_CAP {
            cap.on_call("bash", &bash("rg foo"));
        }
        assert_eq!(
            cap.on_call("bash", &bash("rg foo")),
            CapStep::RunWithWarning
        );
        match cap.on_call("bash", &bash("snippet tool read.thread thread_id=t1")) {
            CapStep::Block(m) => assert!(m.starts_with("Route now"), "{m}"),
            other => panic!("{other:?}"),
        }
        for cmd in [
            "snippet tool event.defer id=e1 in_minutes=30",
            "snippet tool session.create workspace=~/app title=x && snippet tool task.start session=s1 title=x re=e2",
            "snippet tool event.release thread_id=g1 assign=acra",
            "snippet tool message.send to=human body=done re=e3",
        ] {
            assert_eq!(cap.on_call("bash", &bash(cmd)), CapStep::Run, "{cmd}");
        }
        assert_eq!(cap.rounds, HARD_CAP);
        for _ in 0..WRAPUP_BUDGET {
            assert_eq!(
                cap.on_call("bash", &bash("snippet tool event.noop ids=e4")),
                CapStep::Run
            );
        }
        match cap.on_call("bash", &bash("snippet tool event.noop ids=e5")) {
            CapStep::Block(m) => assert!(m.contains("all 5 wrap-up calls are used"), "{m}"),
            other => panic!("{other:?}"),
        }
    }
}
