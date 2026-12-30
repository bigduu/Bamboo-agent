use async_trait::async_trait;
use bamboo_agent_core::{Tool, ToolClass, ToolCtx, ToolError, ToolOutcome, ToolResult};
use serde::Deserialize;
use std::fmt::Write as _;
use std::path::Path;

mod streamed;
pub use streamed::PreparedRead;

use super::parameter_schema;
use super::read_tracker::{self, MAX_TRACKED_FILE_SIZE};

const BLOCKED_DEVICE_PATHS: &[&str] = &[
    "/dev/zero",
    "/dev/random",
    "/dev/urandom",
    "/dev/full",
    "/dev/stdin",
    "/dev/tty",
    "/dev/console",
    "/dev/stdout",
    "/dev/stderr",
    "/dev/fd/0",
    "/dev/fd/1",
    "/dev/fd/2",
];

/// Path-free failure text shared with the offline tool-error classifier.
pub const MISSING_PATH_MESSAGE: &str = "read_path_missing: Path not found. Do not guess or retry unchanged. Use existing evidence if sufficient. For a required check, confirm the exact authorized path first or report the gap.";

// Only classify errors opening the requested target. A disappearing directory
// entry does not imply that the directory itself is missing.
fn target_error(operation: &str, error: std::io::Error) -> ToolError {
    if error.kind() == std::io::ErrorKind::NotFound {
        ToolError::Execution(MISSING_PATH_MESSAGE.into())
    } else {
        ToolError::Execution(format!("Failed to read {operation}: {error}"))
    }
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[schemars(deny_unknown_fields)]
struct ReadArgs {
    /// The absolute path to the file or directory to read
    file_path: String,
    /// The line offset to start reading from. Omit when you want the full file or directory listing.
    #[serde(default)]
    #[schemars(
        schema_with = "parameter_schema::number",
        skip_serializing_if = "Option::is_none"
    )]
    offset: Option<usize>,
    /// The maximum number of lines or directory entries to read. Omit for the full result when safe.
    #[serde(default)]
    #[schemars(
        schema_with = "parameter_schema::number",
        skip_serializing_if = "Option::is_none"
    )]
    limit: Option<usize>,
}

pub struct ReadTool;

impl ReadTool {
    pub fn new() -> Self {
        Self
    }

    fn is_blocked_device_path(path: &Path) -> bool {
        let display = path.to_string_lossy();
        if BLOCKED_DEVICE_PATHS
            .iter()
            .any(|blocked| display == *blocked)
        {
            return true;
        }

        display.starts_with("/proc/")
            && (display.ends_with("/fd/0")
                || display.ends_with("/fd/1")
                || display.ends_with("/fd/2"))
    }
}

impl Default for ReadTool {
    fn default() -> Self {
        Self::new()
    }
}

fn slice_bounds(total: usize, offset: usize, limit: Option<usize>) -> (usize, usize) {
    let start = offset.min(total);
    let end = limit
        .map(|value| start.saturating_add(value).min(total))
        .unwrap_or(total);
    (start, end)
}

fn continuation_hint(
    noun: &str,
    start: usize,
    end: usize,
    total: usize,
    limit: Option<usize>,
) -> Option<String> {
    if end >= total {
        return None;
    }

    let shown = end.saturating_sub(start);
    let limit_fragment = match limit {
        Some(value) => format!(", limit={value}"),
        None => String::new(),
    };

    if shown == 0 {
        return Some(format!(
            "[TRUNCATED] No {noun} returned. Continue with offset={end}{limit_fragment}"
        ));
    }

    Some(format!(
        "[TRUNCATED] Showing {noun} {first}-{end} of {total}. Continue with offset={end}{limit_fragment}",
        first = start + 1
    ))
}

fn render_file_with_line_numbers(content: &str, offset: usize, limit: Option<usize>) -> String {
    let mut rendered = String::new();
    let mut total = 0;
    for (index, line) in content.lines().enumerate() {
        total = index + 1;
        if index >= offset && limit.is_none_or(|limit| index - offset < limit) {
            if !rendered.is_empty() {
                rendered.push('\n');
            }
            write!(rendered, "{:>6}\t{line}", index + 1).expect("writing to a String succeeds");
        }
    }

    let (start, end) = slice_bounds(total, offset, limit);
    if let Some(hint) = continuation_hint("lines", start, end, total, limit) {
        if !rendered.is_empty() {
            rendered.push('\n');
        }
        rendered.push_str(&hint);
    }

    rendered
}

fn render_directory_entries(entries: &[String], offset: usize, limit: Option<usize>) -> String {
    let (start, end) = slice_bounds(entries.len(), offset, limit);
    let mut rendered = entries[start..end]
        .iter()
        .enumerate()
        .map(|(idx, entry)| format!("{:>6}\t{}", start + idx + 1, entry))
        .collect::<Vec<_>>()
        .join("\n");

    if let Some(hint) = continuation_hint("entries", start, end, entries.len(), limit) {
        if !rendered.is_empty() {
            rendered.push('\n');
        }
        rendered.push_str(&hint);
    }

    rendered
}

#[async_trait]
impl Tool for ReadTool {
    fn name(&self) -> &str {
        "Read"
    }

    fn description(&self) -> &str {
        "Read a local file or directory with line-numbered output (supports offset/limit). Use this before Edit/Write on existing files. Safe for text files and directories; binary files are omitted and blocking device paths are rejected."
    }

    fn classify(&self, _args: &serde_json::Value) -> ToolClass {
        ToolClass::READONLY_PARALLEL
    }

    fn parameters_schema(&self) -> serde_json::Value {
        parameter_schema::for_arguments::<ReadArgs>()
    }

    async fn invoke(
        &self,
        args: serde_json::Value,
        ctx: ToolCtx,
    ) -> Result<ToolOutcome, ToolError> {
        let parsed: ReadArgs = serde_json::from_value(args)
            .map_err(|e| ToolError::InvalidArguments(format!("Invalid Read args: {}", e)))?;

        let path = Path::new(parsed.file_path.trim());
        if !path.is_absolute() {
            return Err(ToolError::InvalidArguments(
                "file_path must be an absolute path".to_string(),
            ));
        }
        if Self::is_blocked_device_path(path) {
            return Err(ToolError::InvalidArguments(format!(
                "Refusing to read blocking or unbounded device path: {}",
                path.display()
            )));
        }

        let metadata = tokio::fs::metadata(path)
            .await
            .map_err(|e| target_error("path", e))?;

        if metadata.is_dir() {
            let mut dir = tokio::fs::read_dir(path)
                .await
                .map_err(|e| target_error("directory", e))?;
            let mut entries = Vec::new();
            while let Some(entry) = dir
                .next_entry()
                .await
                .map_err(|e| ToolError::Execution(format!("Failed to iterate directory: {}", e)))?
            {
                let mut name = entry.file_name().to_string_lossy().to_string();
                if entry
                    .file_type()
                    .await
                    .map_err(|e| ToolError::Execution(format!("Failed to inspect entry: {}", e)))?
                    .is_dir()
                {
                    name.push('/');
                }
                entries.push(name);
            }
            entries.sort();

            let rendered =
                render_directory_entries(&entries, parsed.offset.unwrap_or(0), parsed.limit);
            return Ok(ToolOutcome::Completed(ToolResult {
                success: true,
                result: rendered,
                display_preference: Some("Collapsible".to_string()),
                images: Vec::new(),
            }));
        }

        if metadata.len() > MAX_TRACKED_FILE_SIZE {
            return Err(ToolError::Execution(format!(
                "File is {} bytes, which exceeds the maximum readable size of {} bytes ({} MB). \
                 Use Grep to search within this file instead.",
                metadata.len(),
                MAX_TRACKED_FILE_SIZE,
                MAX_TRACKED_FILE_SIZE / 1024 / 1024
            )));
        }

        let stable = read_tracker::stable_read(parsed.file_path.trim())
            .await
            .map_err(|e| target_error("stable file", e))?;

        if stable.bytes().len() as u64 > MAX_TRACKED_FILE_SIZE {
            return Err(ToolError::Execution(format!(
                "File is {} bytes, which exceeds the maximum readable size of {} bytes ({} MB). \
                 Use Grep to search within this file instead.",
                stable.bytes().len(),
                MAX_TRACKED_FILE_SIZE,
                MAX_TRACKED_FILE_SIZE / 1024 / 1024
            )));
        }

        if let Some(session_id) = ctx.session_id() {
            read_tracker::mark_stable_read(session_id, parsed.file_path.trim(), &stable).await;
        }

        Ok(ToolOutcome::Completed(render_read(&parsed, stable.bytes())))
    }
}

fn render_read(parsed: &ReadArgs, bytes: &[u8]) -> ToolResult {
    if bytes.contains(&0) {
        return ToolResult {
            success: true,
            result: "[Binary file omitted]".to_string(),
            display_preference: Some("Collapsible".to_string()),
            images: Vec::new(),
        };
    }

    let content = String::from_utf8_lossy(bytes);
    let rendered =
        render_file_with_line_numbers(&content, parsed.offset.unwrap_or(0), parsed.limit);

    ToolResult {
        success: true,
        result: rendered,
        display_preference: Some("Collapsible".to_string()),
        images: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::WriteTool;
    use serde_json::json;

    #[test]
    fn only_missing_targets_get_path_recovery() {
        use std::io::{Error, ErrorKind};
        for operation in ["path", "stable file", "directory"] {
            let error = target_error(operation, Error::new(ErrorKind::NotFound, "private"));
            assert!(
                matches!(error, ToolError::Execution(message) if message == MISSING_PATH_MESSAGE)
            );
            let denied = Error::new(ErrorKind::PermissionDenied, "not found");
            let error = target_error(operation, denied);
            assert!(
                matches!(error, ToolError::Execution(message) if message == format!("Failed to read {operation}: not found"))
            );
        }
    }

    #[tokio::test]
    async fn missing_read_requires_new_evidence_without_probing_a_similar_file() {
        use bamboo_agent_core::{ToolCall, ToolExecutionContext, ToolExecutor};
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("private_124.txt");
        let existing = dir.path().join("private_123.txt");
        tokio::fs::write(&existing, "sibling contents")
            .await
            .unwrap();
        let executor = crate::BuiltinToolExecutor::new();
        let session = "missing-read";
        for name in ["Read", "default::Read", "read_file"] {
            let call = ToolCall {
                id: name.into(),
                tool_type: "function".into(),
                function: bamboo_domain::FunctionCall {
                    name: name.into(),
                    arguments: json!({"file_path":missing}).to_string(),
                },
            };
            let ctx = ToolExecutionContext {
                session_id: Some(session),
                ..ToolExecutionContext::none(&call.id)
            };
            let error = executor.execute_with_context(&call, ctx).await.unwrap_err();
            let ToolError::Execution(message) = error else {
                panic!("expected a failed Read, got {error}");
            };
            assert!(message.starts_with("read_path_missing:"), "{message}");
            assert!(message.contains("exact") && message.contains("guess"));
            assert!(!message.contains("private_") && !message.contains("sibling"));
        }
        assert!(!missing.exists());
        for path in [&missing, &existing] {
            assert!(!read_tracker::has_read(session, path.to_str().unwrap()).await);
        }
    }

    #[test]
    fn read_args_preserve_optional_defaults_and_unknown_fields() {
        for args in [
            json!({"file_path": "/tmp/read.txt"}),
            json!({
                "file_path": "/tmp/read.txt",
                "offset": null,
                "limit": null,
                "unknown": true
            }),
        ] {
            let parsed: ReadArgs = serde_json::from_value(args).unwrap();
            assert_eq!(parsed.file_path, "/tmp/read.txt");
            assert_eq!(parsed.offset, None);
            assert_eq!(parsed.limit, None);
        }
    }

    #[test]
    fn read_args_preserve_invalid_argument_rejection() {
        for field in ["offset", "limit"] {
            for invalid in [json!(-1), json!(1.5), json!("1"), json!(true)] {
                let mut args = json!({"file_path": "/tmp/read.txt"});
                args[field] = invalid;
                assert!(serde_json::from_value::<ReadArgs>(args).is_err());
            }
        }
        for args in [json!({}), json!({"file_path": null})] {
            assert!(serde_json::from_value::<ReadArgs>(args).is_err());
        }
    }

    #[tokio::test]
    async fn binary_read_still_marks_file_as_read_for_session_write_gate() {
        let file = tempfile::NamedTempFile::new().unwrap();
        tokio::fs::write(file.path(), vec![0_u8, 1, 2, 3])
            .await
            .unwrap();
        let file_path = file.path().to_string_lossy().to_string();
        let make_ctx = || ToolCtx {
            executing_caller: None,
            executing_supervisor: None,
            session_id: Some(std::sync::Arc::from("session_binary_read")),
            tool_call_id: std::sync::Arc::from("call_1"),
            event_tx: None,
            available_tool_schemas: std::sync::Arc::from(Vec::new()),
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            async_completion_sink: None,
            bash_completion_sink: None,
        };

        let read_tool = ReadTool::new();
        let read_out = read_tool
            .invoke(json!({ "file_path": file_path }), make_ctx())
            .await
            .unwrap();
        let ToolOutcome::Completed(read_result) = read_out else {
            panic!("expected Completed")
        };
        assert!(read_result.success);
        assert!(read_result.result.contains("Binary file omitted"));

        let write_tool = WriteTool::new();
        let write_out = write_tool
            .invoke(
                json!({
                    "file_path": file.path(),
                    "content": "now text"
                }),
                make_ctx(),
            )
            .await
            .unwrap();
        let ToolOutcome::Completed(write_result) = write_out else {
            panic!("expected Completed")
        };
        assert!(write_result.success);
    }

    #[tokio::test]
    async fn read_directory_supports_offset_limit_and_marks_subdirs() {
        let dir = tempfile::tempdir().unwrap();
        tokio::fs::create_dir_all(dir.path().join("b-dir"))
            .await
            .unwrap();
        tokio::fs::write(dir.path().join("a.txt"), "a")
            .await
            .unwrap();
        tokio::fs::write(dir.path().join("c.txt"), "c")
            .await
            .unwrap();

        let tool = ReadTool::new();
        let out = tool
            .invoke(
                json!({
                    "file_path": dir.path(),
                    "offset": 1,
                    "limit": 1
                }),
                ToolCtx::none("t"),
            )
            .await
            .unwrap();
        let ToolOutcome::Completed(result) = out else {
            panic!("expected Completed")
        };

        assert!(result.success);
        assert!(result.result.contains("b-dir/"));
        assert!(result.result.contains("TRUNCATED"));
    }

    #[tokio::test]
    async fn read_file_adds_continuation_hint_when_truncated() {
        let file = tempfile::NamedTempFile::new().unwrap();
        tokio::fs::write(file.path(), "l1\nl2\nl3\n").await.unwrap();

        let tool = ReadTool::new();
        let out = tool
            .invoke(
                json!({
                    "file_path": file.path(),
                    "offset": 0,
                    "limit": 1
                }),
                ToolCtx::none("t"),
            )
            .await
            .unwrap();
        let ToolOutcome::Completed(result) = out else {
            panic!("expected Completed")
        };

        assert!(result.success);
        assert!(result.result.contains("l1"));
        assert!(result.result.contains("Continue with offset=1"));
    }

    #[test]
    fn numbered_file_page_preserves_blank_lines_and_zero_limit() {
        let content = "a\r\n\r\nβ\n";
        assert_eq!(
            render_file_with_line_numbers(content, 1, Some(1)),
            "     2\t\n[TRUNCATED] Showing lines 2-2 of 3. Continue with offset=2, limit=1"
        );
        assert_eq!(
            render_file_with_line_numbers(content, 1, Some(0)),
            "[TRUNCATED] No lines returned. Continue with offset=1, limit=0"
        );
        assert_eq!(render_file_with_line_numbers(content, usize::MAX, None), "");
    }

    #[tokio::test]
    async fn read_rejects_blocking_device_paths() {
        let tool = ReadTool::new();
        let result = tool
            .invoke(
                json!({
                    "file_path": "/dev/stdin"
                }),
                ToolCtx::none("t"),
            )
            .await;

        let error = result.expect_err("device path should be rejected");
        assert!(matches!(error, ToolError::InvalidArguments(_)));
        assert!(error
            .to_string()
            .contains("Refusing to read blocking or unbounded device path"));
    }
}
