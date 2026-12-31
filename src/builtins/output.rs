use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Value, json};

use super::{expect_object, object_schema};
use crate::llm::NativeToolDefinition;
use crate::output_handles::{MAX_RANGE_BYTES, read_range_redacted};
use crate::tools::{Tool, ToolContext, ToolError, ToolResult};

pub struct ReadOutputTool;

#[derive(Debug, Deserialize)]
struct ReadOutputArgs {
    /// Stable handle returned in an `output_handle` summary.
    #[serde(alias = "id")]
    handle: String,
    /// `stdout` or `stderr` for shell output; `payload` for a structured tool result.
    /// `combined` is also available for the exact immutable compatibility object.
    #[serde(default)]
    stream: Option<String>,
    #[serde(default)]
    offset: u64,
    #[serde(default = "default_range_bytes")]
    max_bytes: usize,
    #[serde(default = "default_encoding")]
    encoding: String,
}

fn default_range_bytes() -> usize {
    8192
}

fn default_encoding() -> String {
    "text".to_string()
}

#[async_trait]
impl Tool for ReadOutputTool {
    fn definition(&self) -> NativeToolDefinition {
        NativeToolDefinition {
            name: "read_output".to_string(),
            description: "Read a byte range from an immutable output handle (`output_handle` in clipped results). Offsets are stream-relative bytes. Reads are session-authorized and memory-bounded, never rerun the producer, and are not live streaming. Handles expire or may be evicted. Vault values are redacted."
                .to_string(),
            input_schema: object_schema(
                json!({
                    "handle": {"type": "string", "description": "Output handle id."},
                    "stream": {"type": "string", "description": "stdout/stderr, payload, or combined; defaults to stdout or payload."},
                    "offset": {"type": "integer", "minimum": 0, "default": 0, "description": "Stream-relative byte offset."},
                    "max_bytes": {"type": "integer", "minimum": 1, "maximum": MAX_RANGE_BYTES, "default": 8192, "description": "Range size cap."},
                    "encoding": {"type": "string", "enum": ["text", "base64"], "default": "text", "description": "text is UTF-8 lossy; base64 is exact."}
                }),
                &["handle"],
            ),
        }
    }

    async fn execute(&self, ctx: &ToolContext, arguments: Value) -> Result<ToolResult, ToolError> {
        let args: ReadOutputArgs = expect_object("read_output", arguments)?;
        let encoding = args.encoding.trim().to_ascii_lowercase();
        if encoding != "text" && encoding != "base64" {
            return Err(ToolError::msg(format!(
                "invalid encoding `{encoding}`; expected `text` or `base64`"
            )));
        }
        // Redact before encoding: later scrubbing cannot see a value inside base64.
        let vault = crate::vault::Vault::load_strict()
            .map_err(|error| ToolError::msg(error.to_string()))?;
        let read = read_range_redacted(
            ctx,
            args.handle.trim(),
            args.stream.as_deref(),
            args.offset,
            args.max_bytes,
            &vault,
        )
        .map_err(|error| ToolError::msg(error.to_string()))?;
        let mut data = json!({
            "handle": read.handle,
            "stream": read.stream,
            "offset": read.offset,
            "end_offset": read.end_offset,
            "stream_byte_length": read.stream_byte_length,
            "returned_bytes": read.end_offset - read.offset,
            "truncated": read.truncated,
            "next_offset": if read.truncated { Value::from(read.end_offset) } else { Value::Null },
            "expires_at": read.expires_at,
            "encoding": encoding,
        });
        if read.redacted {
            data["redacted"] = json!(true);
        }
        if encoding == "base64" {
            use base64::Engine;
            data["bytes_base64"] =
                json!(base64::engine::general_purpose::STANDARD.encode(&read.bytes));
        } else {
            let valid_utf8 = std::str::from_utf8(&read.bytes).is_ok();
            data["text"] = json!(String::from_utf8_lossy(&read.bytes).into_owned());
            data["lossy"] = json!(!valid_utf8);
        }
        Ok(ToolResult::success(data))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::output_handles::store_bytes_output;

    #[tokio::test]
    async fn text_reads_report_utf8_boundaries_and_base64_preserves_exact_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = ToolContext::new(dir.path()).unwrap();
        let payload = [b"ab".as_slice(), "é".as_bytes(), &[0xff, b'z']].concat();
        let saved = store_bytes_output(
            dir.path(),
            vec!["session:main".to_string()],
            "tool_output",
            "payload",
            &payload,
            json!({"tool":"test"}),
        )
        .unwrap();

        let split = ReadOutputTool
            .execute(
                &ctx,
                json!({"handle": saved.meta.id, "stream": "payload", "offset": 1, "max_bytes": 2}),
            )
            .await
            .unwrap();
        assert_eq!(split.value["data"]["lossy"], true);
        assert!(
            split.value["data"]["text"]
                .as_str()
                .unwrap()
                .contains('\u{fffd}')
        );

        let aligned = ReadOutputTool
            .execute(
                &ctx,
                json!({"handle": saved.meta.id, "stream": "payload", "offset": 2, "max_bytes": 2}),
            )
            .await
            .unwrap();
        assert_eq!(aligned.value["data"]["lossy"], false);
        assert_eq!(aligned.value["data"]["text"], "é");

        let exact = ReadOutputTool
            .execute(
                &ctx,
                json!({"handle": saved.meta.id, "stream": "payload", "offset": 0, "max_bytes": 64, "encoding": "base64"}),
            )
            .await
            .unwrap();
        use base64::Engine;
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(exact.value["data"]["bytes_base64"].as_str().unwrap())
            .unwrap();
        assert_eq!(decoded, payload);

        let end = ReadOutputTool
            .execute(
                &ctx,
                json!({"handle": saved.meta.id, "stream": "payload", "offset": decoded.len() as u64, "max_bytes": 10}),
            )
            .await
            .unwrap();
        assert_eq!(end.value["data"]["returned_bytes"], 0);
        assert_eq!(end.value["data"]["truncated"], false);
    }

    #[tokio::test]
    async fn other_sessions_cannot_read_the_handle() {
        let dir = tempfile::tempdir().unwrap();
        let saved = store_bytes_output(
            dir.path(),
            vec!["session:main".to_string()],
            "tool_output",
            "payload",
            b"private",
            json!({}),
        )
        .unwrap();
        let other = ToolContext::with_owner(dir.path(), "other-session").unwrap();
        let error = ReadOutputTool
            .execute(
                &other,
                json!({"handle": saved.meta.id, "stream": "payload", "offset": 0, "max_bytes": 4}),
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("not available to this session"));
    }
    #[tokio::test]
    async fn same_workspace_sessions_with_distinct_durable_ids_are_isolated() {
        let dir = tempfile::tempdir().unwrap();
        let first_ctx = ToolContext::new(dir.path())
            .unwrap()
            .with_durable_session_id("session-one");
        let saved = store_bytes_output(
            dir.path(),
            crate::output_handles::stored_readers(&first_ctx),
            "tool_output",
            "payload",
            b"session bytes",
            json!({}),
        )
        .unwrap();
        let first = ReadOutputTool
            .execute(
                &first_ctx,
                json!({"handle": saved.meta.id, "stream": "payload", "offset": 0, "max_bytes": 7}),
            )
            .await
            .unwrap();
        assert_eq!(first.value["data"]["text"], "session");

        let second_ctx = ToolContext::new(dir.path())
            .unwrap()
            .with_durable_session_id("session-two");
        let error = ReadOutputTool
            .execute(
                &second_ctx,
                json!({"handle": saved.meta.id, "stream": "payload", "offset": 0, "max_bytes": 7}),
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("not available to this session"));
    }
}
