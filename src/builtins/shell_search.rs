use super::*;
use crate::llm::NativeToolDefinition;
use crate::tools::{Tool, ToolContext, ToolError, ToolResult};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Value, json};
use std::process::Stdio;
use tokio::process::Command;

/// Stays under the 200s MCP wait, so a long call always moves to the background with its id.
const FOREGROUND_CAP_SECS: u64 = 170;

pub struct BashTool;

#[derive(Debug, Deserialize)]
struct BashArgs {
    command: String,
    #[serde(default)]
    label: Option<String>,
    #[serde(default)]
    timeout_seconds: Option<u64>,
    #[serde(default)]
    max_lines: Option<usize>,
    #[serde(default = "default_max_bytes")]
    max_bytes: usize,
    /// Run detached (long-lived servers/watchers): returns immediately, output goes
    /// to a log file, and it's tracked in the live background-process list.
    #[serde(default)]
    background: bool,
}

fn default_max_bytes() -> usize {
    20000
}

#[async_trait]
impl Tool for BashTool {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "bash".to_string(),
            description:
                "Run shell commands in the workspace. Limit output with `max_lines` or `max_bytes`. Use `background=true` for long-lived processes, then manage them with `process`. Drive interactive apps with follow-up calls."
                    .to_string(),
            input_schema: object_schema(
                json!({
                    "command": {"type": "string"},
                    "label": {"type": "string", "description": "Command label."},
                    "timeout_seconds": {"type": "integer", "minimum": 1, "maximum": 1800, "description": "Seconds to wait (max 170), then it backgrounds with an id."},
                    "max_lines": {"type": "integer", "minimum": 1, "description": "Maximum output lines."},
                    "max_bytes": {"type": "integer", "minimum": 1, "default": 20000, "description": "Maximum output bytes."},
                    "background": {"type": "boolean", "default": false, "description": "Run detached."},
                    "reason": {"type": "string", "description": REASON_DESCRIPTION}
                }),
                &["command", "label"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let mut build =
            crate::build_cache::enter_shell(&[ctx.workspace_root(), &ctx.current_dir()]).await;
        let note = build.cold_note.take();
        let mut result = self.run(ctx, arguments, build).await?;
        if let Some(note) = note {
            result.value["data"]["build_cache"] = json!(note);
        }
        Ok(result)
    }
}

impl BashTool {
    async fn run(
        &self,
        ctx: &ToolContext,
        arguments: Value,
        build: crate::build_cache::ShellPass,
    ) -> Result<ToolResult, ToolError> {
        let args: BashArgs = expect_object("bash", arguments)?;
        if ctx
            .durable_session_id()
            .as_deref()
            .is_some_and(crate::session::is_inbox_session_id)
            && (args.background || !crate::harness::desk_cap::desk_command(&args.command))
        {
            return Err(ToolError::policy(
                "Desk shell: use snippet tool or simple read-only lookups. Delegate project work with session.create and task.start. Use quoted key=value arguments, no pipes or redirects. Inside single quotes type an apostrophe as ’, since ' ends the quote.",
                "Skipped: this kind of command runs in a work session, not on the desk.",
            ));
        }
        // Vault secrets referenced as $NAME are injected into the CHILD env only —
        // the command string and the result never carry values (results are also
        // scrubbed at the harness choke point).
        let vault_env = crate::vault::Vault::load().env_for_command(&args.command);

        let label = args
            .label
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        if args.background {
            let id = crate::bg::new_id();
            let log_path = crate::bg::log_path(ctx.workspace_root(), &id);
            std::fs::create_dir_all(crate::bg::bg_dir(ctx.workspace_root()))
                .map_err(|e| ToolError::msg(format!("background dir: {e}")))?;
            let log = std::fs::File::create(&log_path)
                .map_err(|e| ToolError::msg(format!("background log: {e}")))?;
            let log_err = log.try_clone().map_err(|e| ToolError::msg(e.to_string()))?;
            // Detached: redirect to the log; keep running across tool calls. A
            // detached task awaits it only to record its exit status (the process
            // itself isn't blocked on us).
            let mut child = Command::new("sh")
                .arg("-lc")
                .arg(format!("{PATH_PRELUDE}{}", args.command))
                .current_dir(ctx.current_dir())
                .env(
                    "SNIPPET_SHADOW_GIT",
                    crate::checkpoint::shadow_dir(ctx.workspace_root()),
                )
                .envs(agent_env(ctx))
                .envs(vault_env)
                .stdin(Stdio::null())
                .stdout(Stdio::from(log))
                .stderr(Stdio::from(log_err))
                .spawn()?;
            let pid = child.id().unwrap_or(0);
            // An unrecorded command keeps its pass until it exits.
            let unrecorded = crate::bg::record(
                ctx.workspace_root(),
                &id,
                &args.command,
                label,
                pid,
                Some(crate::bg::session_key(ctx)),
            )
            .is_err()
            .then_some(build);
            let status_path = crate::bg::status_path(ctx.workspace_root(), &id);
            tokio::spawn(async move {
                let _build = unrecorded;
                let code = match child.wait().await {
                    Ok(s) => s
                        .code()
                        .map(|c| c.to_string())
                        .unwrap_or_else(|| "signal".to_string()),
                    Err(_) => "?".to_string(),
                };
                let _ = std::fs::write(status_path, code);
            });
            let mut res = json!({
                "background": true,
                "id": id,
                "pid": pid,
                "log": log_path.display().to_string(),
                "note": "started in the background and still running. Use `process` (list, log, wait, kill) to inspect logs or terminate it, or tail the log file directly. It appears in your [background_processes] list.",
            });
            if let Some(lbl) = label {
                res["label"] = json!(lbl);
            }
            return Ok(ToolResult::success(res));
        }

        let start_dir = ctx.current_dir();
        let pwd_file = std::env::temp_dir().join(format!(
            "snippet-pwd-{}",
            &uuid::Uuid::new_v4().to_string()[..12]
        ));
        let script = format!(
            "{PATH_PRELUDE}__snippet_pwd_file='{}'; trap 'pwd > \"$__snippet_pwd_file\"' EXIT\n{}",
            pwd_file.display(),
            args.command
        );
        let id = crate::bg::new_id();
        let out_path = crate::bg::log_path(ctx.workspace_root(), &id);
        let err_path = crate::bg::err_path(ctx.workspace_root(), &id);
        std::fs::create_dir_all(crate::bg::bg_dir(ctx.workspace_root()))
            .map_err(|e| ToolError::msg(format!("output dir: {e}")))?;
        let mut capture = Capture {
            paths: vec![out_path.clone(), err_path.clone(), pwd_file.clone()],
            keep: false,
        };
        let out_file = std::fs::File::create(&out_path)
            .map_err(|e| ToolError::msg(format!("output file: {e}")))?;
        let err_file = std::fs::File::create(&err_path)
            .map_err(|e| ToolError::msg(format!("output file: {e}")))?;
        let mut child = Command::new("sh")
            .arg("-lc")
            .arg(&script)
            .current_dir(&start_dir)
            .kill_on_drop(true)
            // The shadow checkpoint repo's git-dir, so the agent can review its own
            // changes: `git --git-dir=$SNIPPET_SHADOW_GIT --work-tree=. diff checkpoint`.
            .env(
                "SNIPPET_SHADOW_GIT",
                crate::checkpoint::shadow_dir(ctx.workspace_root()),
            )
            .envs(agent_env(ctx))
            .envs(vault_env)
            .stdin(Stdio::null())
            .stdout(Stdio::from(out_file))
            .stderr(Stdio::from(err_file))
            .spawn()?;
        let timeout = std::time::Duration::from_secs(
            args.timeout_seconds.unwrap_or(120).min(FOREGROUND_CAP_SECS),
        );
        let status = match tokio::time::timeout(timeout, child.wait()).await {
            Ok(status) => status?,
            Err(_) => {
                capture.keep = true;
                let pid = child.id().unwrap_or(0);
                let unrecorded = crate::bg::record(
                    ctx.workspace_root(),
                    &id,
                    &args.command,
                    label,
                    pid,
                    Some(crate::bg::session_key(ctx)),
                )
                .is_err()
                .then_some(build);
                let status_path = crate::bg::status_path(ctx.workspace_root(), &id);
                tokio::spawn(async move {
                    let _build = unrecorded;
                    let code = match child.wait().await {
                        Ok(s) => s
                            .code()
                            .map(|c| c.to_string())
                            .unwrap_or_else(|| "signal".to_string()),
                        Err(_) => "?".to_string(),
                    };
                    let _ = std::fs::write(status_path, code);
                    let _ = std::fs::remove_file(&pwd_file);
                });
                let so_far = crate::bg::tail_log(ctx.workspace_root(), &id, 20)
                    .map(|(t, _)| t)
                    .unwrap_or_default();
                let mut res = json!({
                    "background": true,
                    "id": id,
                    "pid": pid,
                    "log": out_path.display().to_string(),
                    "moved_after_secs": timeout.as_secs(),
                    "note": format!(
                        "still running after {}s, so it was moved to the background instead of being stopped. It keeps running and appears in your [background_processes] list, which reports its exit status when it finishes. process.log (id {id}) reads new output and process.kill stops it; a rerun would start a second copy.",
                        timeout.as_secs()
                    ),
                });
                if !so_far.trim().is_empty() {
                    res["output_so_far"] = json!(so_far);
                }
                if let Some(lbl) = label {
                    res["label"] = json!(lbl);
                }
                return Ok(ToolResult::success(res));
            }
        };
        let end_dir = std::fs::read_to_string(&pwd_file)
            .ok()
            .map(|s| std::path::PathBuf::from(s.trim()))
            .filter(|p| p.is_dir());

        let stdout_stats = stream_stats(&out_path)?;
        let stderr_stats = stream_stats(&err_path)?;
        let total_lines = stdout_stats.lines + stderr_stats.lines;
        let total_bytes = stdout_stats.bytes + stderr_stats.bytes;

        const MAX_BASH_BYTES: usize = 512 * 1024;
        let byte_budget = args.max_bytes.clamp(4000, MAX_BASH_BYTES);
        let stderr_budget = stderr_stats.bytes.min((byte_budget / 4) as u64) as usize;
        let stdout_budget = byte_budget.saturating_sub(stderr_budget);
        let line_ceiling = args.max_lines.unwrap_or(400).max(1) as u64;
        let stdout_would_truncate =
            stdout_stats.lines > line_ceiling || stdout_stats.bytes > stdout_budget as u64;
        let stderr_would_truncate =
            stderr_stats.lines > line_ceiling || stderr_stats.bytes > stderr_budget as u64;
        let should_save = stdout_would_truncate || stderr_would_truncate;

        let exit_code = status.code();
        let mut saved_output = None;
        let mut output_save_error = None;
        if should_save {
            match crate::output_handles::store_shell_output(
                ctx.workspace_root(),
                crate::output_handles::stored_readers(ctx),
                label,
                &args.command,
                exit_code,
                status.success(),
                &out_path,
                &err_path,
                stdout_stats.lines,
                stderr_stats.lines,
            ) {
                Ok(saved) => saved_output = Some(saved),
                Err(error) => output_save_error = Some(error.to_string()),
            }
        }

        let log_ref = saved_output
            .as_ref()
            .map(|saved| saved.relative_path.as_str());
        let stdout_preview = preview_stream(
            &out_path,
            stdout_stats,
            args.max_lines,
            stdout_budget,
            log_ref,
        )?;
        let stderr_preview = preview_stream(
            &err_path,
            stderr_stats,
            args.max_lines,
            stderr_budget,
            log_ref,
        )?;
        let is_truncated = stdout_preview.truncated || stderr_preview.truncated;
        // The immutable object has either been fully written or honestly reported as
        // failed at this point; temporary capture files are no longer needed.
        drop(capture);
        if let Some(dir) = end_dir.as_ref() {
            ctx.set_current_dir(dir.clone());
        }

        let mut value = json!({
            "exit_code": exit_code,
            "stdout": stdout_preview.display,
        });
        if !stderr_preview.display.trim().is_empty() {
            value["stderr"] = json!(stderr_preview.display);
        }
        if let Some(lbl) = label {
            value["label"] = json!(lbl);
        }
        if let Some(dir) = end_dir.filter(|d| *d != start_dir) {
            value["cwd"] = json!(dir.display().to_string());
        }

        if is_truncated {
            value["truncated"] = json!(true);
            value["total_lines"] = json!(total_lines);
            value["total_bytes"] = json!(total_bytes);
            if let Some(saved) = saved_output.as_ref() {
                let rel_log_path = saved.relative_path.clone();
                value["saved_output_path"] = json!(rel_log_path);
                let preview = json!({
                    "stdout": stream_preview_metadata(&stdout_preview),
                    "stderr": stream_preview_metadata(&stderr_preview),
                    "range_note": "ranges and resume_offset are stream-relative bytes already visible in this clipped result",
                });
                value["output_handle"] = saved.summary(Some(preview));
                value["output_save"] = json!({
                    "status": "saved",
                    "expires_at": saved.meta.expires_at,
                    "write_complete": true,
                });
                value["hint"] = json!(format!(
                    "Output exceeded display limit; full output ({total_lines} lines, {total_bytes} bytes) saved to `{rel_log_path}` as immutable output handle `{}` until `{}`. Use `read_output` with that handle, stream `stdout` or `stderr`, `offset` and `max_bytes` for byte ranges without rerunning; existing shell readers can use `sed -n`, `rg`, `head` or `tail` on the compatibility log.",
                    saved.meta.id, saved.meta.expires_at
                ));
            } else {
                let error = output_save_error
                    .unwrap_or_else(|| "output did not require retention".to_string());
                value["output_save"] = json!({
                    "status": "failed",
                    "write_complete": false,
                    "error": error,
                });
                value["hint"] = json!(format!(
                    "Output exceeded display limit ({total_lines} lines, {total_bytes} bytes), but saving the full output failed: {error}. No saved output path or output handle is available; narrow the command output or filters."
                ));
            }
        }

        Ok(ToolResult::success(value))
    }
}

struct Capture {
    paths: Vec<std::path::PathBuf>,
    keep: bool,
}

impl Drop for Capture {
    fn drop(&mut self) {
        if !self.keep {
            for p in &self.paths {
                let _ = std::fs::remove_file(p);
            }
        }
    }
}

/// Environment every agent shell gets: the session id `snippet history` is
/// scoped to, and the folder of the running snippet binary so its subcommands
/// resolve to the same version as the daemon.
fn agent_env(ctx: &ToolContext) -> Vec<(String, String)> {
    let mut env = Vec::new();
    if let Some(id) = ctx.durable_session_id() {
        env.push(("SNIPPET_SESSION_ID".to_string(), id.to_string()));
    }
    if let Some(dir) = std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|d| d.to_path_buf()))
    {
        env.push(("SNIPPET_BIN_DIR".to_string(), dir.display().to_string()));
    }
    env
}

/// Prepended to every command. `sh -l` sources the login profile, which may
/// reset PATH, so the snippet binary is put first after that has run.
const PATH_PRELUDE: &str =
    "[ -n \"$SNIPPET_BIN_DIR\" ] && export PATH=\"$SNIPPET_BIN_DIR:$PATH\"\n";

#[derive(Clone, Copy)]
struct StreamStats {
    bytes: u64,
    lines: u64,
}

struct StreamPreview {
    display: String,
    truncated: bool,
    head_bytes: u64,
    tail_offset: u64,
    tail_bytes: u64,
}

fn stream_stats(path: &std::path::Path) -> std::io::Result<StreamStats> {
    use std::io::BufRead;
    let file = std::fs::File::open(path)?;
    let mut reader = std::io::BufReader::new(file);
    let mut bytes = 0u64;
    let mut newlines = 0u64;
    let mut last = None;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            break;
        }
        bytes = bytes.saturating_add(available.len() as u64);
        newlines =
            newlines.saturating_add(available.iter().filter(|byte| **byte == b'\n').count() as u64);
        last = available.last().copied();
        let consumed = available.len();
        reader.consume(consumed);
    }
    let lines = if bytes == 0 {
        0
    } else {
        newlines + u64::from(last != Some(b'\n'))
    };
    Ok(StreamStats { bytes, lines })
}

fn byte_line_count(bytes: &[u8]) -> u64 {
    if bytes.is_empty() {
        return 0;
    }
    let newlines = bytes.iter().filter(|byte| **byte == b'\n').count() as u64;
    newlines + u64::from(bytes.last() != Some(&b'\n'))
}

fn read_head_lines(
    path: &std::path::Path,
    line_count: u64,
    max_bytes: usize,
) -> std::io::Result<Vec<u8>> {
    use std::io::BufRead;
    if line_count == 0 || max_bytes == 0 {
        return Ok(Vec::new());
    }
    let file = std::fs::File::open(path)?;
    let mut reader = std::io::BufReader::new(file);
    let mut out = Vec::with_capacity(max_bytes.min(64 * 1024));
    let mut lines = 0u64;
    while out.len() < max_bytes {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            break;
        }
        let remaining = max_bytes - out.len();
        let scan_len = available.len().min(remaining);
        let newline = available[..scan_len].iter().position(|byte| *byte == b'\n');
        let take = newline.map(|pos| pos + 1).unwrap_or(scan_len);
        out.extend_from_slice(&available[..take]);
        let had_newline = newline.is_some();
        reader.consume(take);
        if had_newline {
            lines += 1;
            if lines >= line_count {
                break;
            }
        }
    }
    Ok(out)
}

fn read_tail_lines(
    path: &std::path::Path,
    line_count: u64,
    max_bytes: usize,
    stream_bytes: u64,
) -> std::io::Result<(u64, Vec<u8>)> {
    use std::io::{Read, Seek, SeekFrom};
    if line_count == 0 || max_bytes == 0 || stream_bytes == 0 {
        return Ok((stream_bytes, Vec::new()));
    }
    let start = stream_bytes.saturating_sub(max_bytes as u64);
    let mut file = std::fs::File::open(path)?;
    file.seek(SeekFrom::Start(start))?;
    let mut buf = Vec::with_capacity((stream_bytes - start) as usize);
    file.read_to_end(&mut buf)?;
    let mut offset = start;

    // Keep the last logical lines when enough line boundaries are present in this
    // bounded tail window. If a single line is larger than the window, the byte tail
    // is still shown (matching the old size-based clip behavior).
    let mut starts = vec![0usize];
    for (index, byte) in buf.iter().enumerate() {
        if *byte == b'\n' && index + 1 < buf.len() {
            starts.push(index + 1);
        }
    }
    if starts.len() as u64 > line_count {
        let skip = starts[starts.len() - line_count as usize];
        buf = buf.split_off(skip);
        offset = offset.saturating_add(skip as u64);
    }
    Ok((offset, buf))
}

fn preview_stream(
    path: &std::path::Path,
    stats: StreamStats,
    max_lines: Option<usize>,
    max_bytes: usize,
    log_ref: Option<&str>,
) -> std::io::Result<StreamPreview> {
    let line_ceiling = max_lines.unwrap_or(400).max(1);
    if stats.lines <= line_ceiling as u64 && stats.bytes <= max_bytes as u64 {
        let bytes = read_head_lines(path, stats.lines, max_bytes)?;
        if bytes.len() as u64 == stats.bytes {
            return Ok(StreamPreview {
                display: String::from_utf8_lossy(&bytes).into_owned(),
                truncated: false,
                head_bytes: stats.bytes,
                tail_offset: stats.bytes,
                tail_bytes: 0,
            });
        }
    }

    // Keep head and tail lines so the start of the command and ending errors are both visible.
    let half = (line_ceiling / 2).max(10) as u64;
    let head_count = half.min(stats.lines);
    let tail_count = half.min(stats.lines.saturating_sub(head_count));
    let half_bytes = (max_bytes / 2).max(1);
    let head = read_head_lines(path, head_count, half_bytes)?;
    let (tail_offset, tail) = read_tail_lines(path, tail_count, half_bytes, stats.bytes)?;
    let shown_lines = byte_line_count(&head).saturating_add(byte_line_count(&tail));
    let omitted = stats.lines.saturating_sub(shown_lines);

    let marker = match (omitted > 0, log_ref) {
        (true, Some(log_ref)) => format!(
            "\n\n… <truncated {omitted} lines; full output ({} lines, {} bytes) saved to {log_ref}> …\n\n",
            stats.lines, stats.bytes
        ),
        (true, None) => format!(
            "\n\n… <truncated {omitted} lines; full output ({} lines, {} bytes) unavailable> …\n\n",
            stats.lines, stats.bytes
        ),
        (false, Some(log_ref)) => {
            format!("\n\n… <truncated to size limit; full output saved to {log_ref}> …\n\n")
        }
        (false, None) => {
            "\n\n… <truncated to size limit; full output unavailable> …\n\n".to_string()
        }
    };
    let mut raw = Vec::with_capacity(head.len() + marker.len() + tail.len());
    raw.extend_from_slice(&head);
    raw.extend_from_slice(marker.as_bytes());
    raw.extend_from_slice(&tail);
    Ok(StreamPreview {
        display: String::from_utf8_lossy(&raw).into_owned(),
        truncated: true,
        head_bytes: head.len() as u64,
        tail_offset,
        tail_bytes: tail.len() as u64,
    })
}

fn stream_preview_metadata(preview: &StreamPreview) -> Value {
    let mut ranges = Vec::new();
    if preview.head_bytes > 0 {
        ranges.push(json!({
            "offset": 0,
            "byte_length": preview.head_bytes,
        }));
    }
    if preview.tail_bytes > 0 {
        ranges.push(json!({
            "offset": preview.tail_offset,
            "byte_length": preview.tail_bytes,
        }));
    }
    json!({
        "truncated": preview.truncated,
        "ranges": ranges,
        "resume_offset": preview.head_bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builtins::ReadOutputTool;

    fn find_after(haystack: &[u8], needle: &[u8], start: usize) -> Option<usize> {
        haystack
            .get(start..)?
            .windows(needle.len())
            .position(|window| window == needle)
            .map(|pos| start + pos)
    }

    #[tokio::test]
    async fn large_mixed_utf8_output_gets_handle_and_middle_range_is_exact() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = ToolContext::new(dir.path()).unwrap();
        let command = r#"i=0
while [ $i -lt 700 ]; do
  if [ $i -eq 350 ]; then printf 'stdout-MIDDLE-SENTINEL-é🙂\n'; fi
  printf 'stdout-%03d-é🙂-xxxxxxxxxxxxxxxx\n' "$i"
  printf 'stderr-%03d-é🙂-xxxxxxxxxxxxxxxx\n' "$i" >&2
  i=$((i+1))
done"#;
        let result = BashTool
            .execute(
                &ctx,
                json!({"command": command, "label": "mixed large output", "max_bytes": 12000, "max_lines": 50}),
            )
            .await
            .unwrap();
        assert_eq!(result.value["status"], "success", "{}", result.value);
        let data = &result.value["data"];
        assert_eq!(data["truncated"], true);
        assert!(data["stdout"].as_str().unwrap().contains("<truncated"));
        assert!(data.get("stderr").is_some(), "{data}");
        let saved_rel = data["saved_output_path"].as_str().unwrap();
        let object = std::fs::read(dir.path().join(saved_rel)).unwrap();
        let handle = data["output_handle"].clone();
        let handle_id = handle["id"].as_str().unwrap().to_string();
        assert!(handle_id.starts_with("out_"));
        assert_eq!(handle["save_status"], "saved");
        assert!(handle["expires_at"].as_str().unwrap().len() > 10);
        let streams = handle["streams"].as_array().unwrap();
        let stdout_meta = streams
            .iter()
            .find(|stream| stream["name"] == "stdout")
            .unwrap();
        let stderr_meta = streams
            .iter()
            .find(|stream| stream["name"] == "stderr")
            .unwrap();
        assert!(stdout_meta["byte_length"].as_u64().unwrap() > 12_000);
        assert!(stderr_meta["byte_length"].as_u64().unwrap() > 1_000);
        assert!(
            handle["preview"]["stdout"]["ranges"]
                .as_array()
                .unwrap()
                .len()
                >= 2,
            "{handle}"
        );

        let meta_text = std::fs::read_to_string(
            dir.path()
                .join(".snippet/scratch/output")
                .join(&handle_id)
                .join("meta.json"),
        )
        .unwrap();
        let meta: Value = serde_json::from_str(&meta_text).unwrap();
        let stdout_object_offset =
            meta["streams"]["stdout"]["object_offset"].as_u64().unwrap() as usize;
        let needle = "stdout-MIDDLE-SENTINEL-é🙂\n".as_bytes();
        let object_pos = find_after(&object, needle, stdout_object_offset).unwrap();
        let stream_pos = object_pos - stdout_object_offset;
        let range_offset = stream_pos.saturating_sub(12) as u64;

        let read = ReadOutputTool
            .execute(
                &ctx,
                json!({
                    "handle": handle_id,
                    "stream": "stdout",
                    "offset": range_offset,
                    "max_bytes": 160,
                    "encoding": "base64",
                }),
            )
            .await
            .unwrap();
        let read_data = &read.value["data"];
        assert_eq!(read_data["offset"], range_offset);
        assert_eq!(read_data["stream"], "stdout");
        use base64::Engine;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(read_data["bytes_base64"].as_str().unwrap())
            .unwrap();
        assert!(
            bytes.windows(needle.len()).any(|window| window == needle),
            "middle sentinel missing from range: {}",
            String::from_utf8_lossy(&bytes)
        );
        let object_start = stdout_object_offset + range_offset as usize;
        assert_eq!(
            bytes,
            object[object_start..object_start + bytes.len()].to_vec(),
            "range bytes must exactly match the immutable object"
        );

        let stderr_read = ReadOutputTool
            .execute(
                &ctx,
                json!({
                    "handle": handle_id,
                    "stream": "stderr",
                    "offset": 0,
                    "max_bytes": 48,
                    "encoding": "base64",
                }),
            )
            .await
            .unwrap();
        let stderr_bytes = base64::engine::general_purpose::STANDARD
            .decode(stderr_read.value["data"]["bytes_base64"].as_str().unwrap())
            .unwrap();
        assert!(
            stderr_bytes.starts_with(b"stderr-000"),
            "unexpected stderr prefix: {}",
            String::from_utf8_lossy(&stderr_bytes)
        );
    }

    #[tokio::test]
    async fn failed_output_object_write_is_not_advertised() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = ToolContext::new(dir.path()).unwrap();
        let command = r#"mkdir -p .snippet/scratch
rm -rf .snippet/scratch/output
printf blocked > .snippet/scratch/output
i=0
while [ $i -lt 240 ]; do
  printf 'line-%03d-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\n' "$i"
  i=$((i+1))
done"#;
        let result = BashTool
            .execute(&ctx, json!({"command": command, "max_bytes": 4000}))
            .await
            .unwrap();
        let data = &result.value["data"];
        assert_eq!(data["exit_code"], 0);
        assert_eq!(data["truncated"], true);
        assert!(data.get("saved_output_path").is_none(), "{data}");
        assert!(data.get("output_handle").is_none(), "{data}");
        assert_eq!(data["output_save"]["status"], "failed");
        assert_eq!(data["output_save"]["write_complete"], false);
        let hint = data["hint"].as_str().unwrap();
        assert!(hint.contains("saving the full output failed"), "{hint}");
        assert!(!hint.contains("saved to `"), "{hint}");
    }

    #[tokio::test]
    async fn clipped_output_gets_ranges_while_boundary_output_stays_unretained() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = ToolContext::new(dir.path()).unwrap();
        let clipped = BashTool
            .execute(
                &ctx,
                json!({
                    "command": "i=0; while [ $i -lt 30 ]; do echo line-$i; i=$((i+1)); done",
                    "max_lines": 6,
                    "max_bytes": 20000,
                }),
            )
            .await
            .unwrap();
        let data = &clipped.value["data"];
        assert_eq!(data["truncated"], true);
        assert!(data.get("output_handle").is_some(), "{data}");
        assert!(
            data["output_handle"]["preview"]["stdout"]["ranges"][0]["offset"]
                .as_u64()
                .unwrap()
                == 0
        );

        let boundary = BashTool
            .execute(
                &ctx,
                json!({"command": "printf 'abc'", "max_lines": 6, "max_bytes": 20000}),
            )
            .await
            .unwrap();
        let small = &boundary.value["data"];
        assert_eq!(small["stdout"], "abc");
        assert!(small.get("truncated").is_none(), "{small}");
        assert!(small.get("output_handle").is_none(), "{small}");
        assert!(small.get("saved_output_path").is_none(), "{small}");

        let exact = BashTool
            .execute(
                &ctx,
                json!({"command": "head -c 4000 /dev/zero | tr '\\0' 'a'", "max_lines": 6, "max_bytes": 4000}),
            )
            .await
            .unwrap();
        let exact_data = &exact.value["data"];
        assert_eq!(exact_data["stdout"].as_str().unwrap().len(), 4000);
        assert!(exact_data.get("truncated").is_none(), "{exact_data}");
        assert!(exact_data.get("output_handle").is_none(), "{exact_data}");

        let over = BashTool
            .execute(
                &ctx,
                json!({"command": "head -c 4001 /dev/zero | tr '\\0' 'a'", "max_lines": 6, "max_bytes": 4000}),
            )
            .await
            .unwrap();
        let over_data = &over.value["data"];
        assert_eq!(over_data["truncated"], true);
        assert!(over_data.get("output_handle").is_some(), "{over_data}");
    }
}
