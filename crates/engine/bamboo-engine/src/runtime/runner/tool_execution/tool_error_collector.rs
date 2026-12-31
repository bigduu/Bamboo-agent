//! Collects tool execution errors (both hard errors and soft failures) into a
//! JSONL file for offline analysis and tool improvement.
//!
//! The file is written to `${BAMBOO_DATA_DIR}/tool_errors.jsonl`, one JSON
//! record per line. It is designed for append-only, fire-and-forget writes so
//! that it never blocks or fails the main agent loop.

mod signature;

use chrono::Utc;
use serde::Serialize;
use std::path::PathBuf;
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;

/// Classifies the severity of a tool error.
#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ToolErrorKind {
    /// The tool executor threw an error (NotFound / Execution / InvalidArgs).
    Hard,
    /// The tool executed but returned `ToolResult { success: false, .. }`.
    Soft,
}

/// A single error record to be persisted.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct ToolErrorRecord {
    /// ISO-8601 timestamp
    pub ts: String,
    /// Session that triggered the error
    pub session_id: String,
    /// Agent loop round number
    pub round: usize,
    /// Name of the tool that failed
    pub tool_name: String,
    /// Tool call ID (correlates with ToolStart / ToolError events)
    pub tool_call_id: String,
    /// Truncated preview of arguments (max 512 chars)
    pub args_preview: String,
    /// Hard error vs soft failure
    pub error_kind: ToolErrorKind,
    /// Static grouping label for offline analysis alongside tool_name and error_kind.
    pub error_signature: &'static str,
    /// The error / failure message
    pub error_message: String,
    /// First 512 chars of the tool result (only for soft failures)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result_snippet: Option<String>,
}

/// Maximum characters to keep for argument previews and result snippets.
const PREVIEW_MAX_CHARS: usize = 512;

fn truncate(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_string()
    } else {
        let truncated: String = s.chars().take(max).collect();
        format!("{truncated}...")
    }
}

fn error_preview(canonical: &str, value: &str) -> String {
    if bamboo_tools::executor::private_tool_arguments(canonical) {
        // A failure can quote both a request and a result. Keep its signature
        // and correlation fields while omitting both payloads.
        "[redacted]".to_string()
    } else {
        truncate(value, PREVIEW_MAX_CHARS)
    }
}

/// Returns the path `${BAMBOO_DATA_DIR}/tool_errors.jsonl`.
fn error_log_path() -> PathBuf {
    bamboo_config::paths::bamboo_dir().join("tool_errors.jsonl")
}

/// Append a tool error record to the JSONL file.
///
/// This is fire-and-forget: if the write fails, it only logs a tracing warning
/// and never propagates the error back to the caller.
pub(crate) async fn append_tool_error(record: ToolErrorRecord) {
    append_tool_error_to_path(record, error_log_path()).await;
}

pub(super) async fn record_hard_error(
    session_id: &str,
    round: usize,
    call: &bamboo_agent_core::tools::ToolCall,
    error: &str,
    data_dir: Option<&std::path::Path>,
) {
    let record = hard_error_record(
        session_id,
        round,
        &call.function.name,
        &call.id,
        &call.function.arguments,
        error,
    );
    let path = data_dir.map_or_else(error_log_path, |dir| dir.join("tool_errors.jsonl"));
    append_tool_error_to_path(record, path).await;
}

async fn append_tool_error_to_path(record: ToolErrorRecord, path: PathBuf) {
    let line = match serde_json::to_string(&record) {
        Ok(json) => format!("{json}\n"),
        Err(e) => {
            tracing::warn!("Failed to serialize tool error record: {e}");
            return;
        }
    };

    match OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .await
    {
        Ok(mut file) => {
            if let Err(e) = file.write_all(line.as_bytes()).await {
                tracing::warn!(
                    "Failed to write tool error record to {}: {e}",
                    path.display()
                );
            }
            // write_all may only hand bytes to Tokio's blocking filesystem
            // worker. A completed Agent must not leave this write outstanding.
            if let Err(e) = file.flush().await {
                tracing::warn!("Failed to flush tool error log {}: {e}", path.display());
            }
        }
        Err(e) => {
            tracing::warn!("Failed to open tool error log {}: {e}", path.display());
        }
    }
}

/// Convenience builder for a hard error record.
pub(crate) fn hard_error_record(
    session_id: &str,
    round: usize,
    tool_name: &str,
    tool_call_id: &str,
    arguments: &str,
    error_message: &str,
) -> ToolErrorRecord {
    let canonical = bamboo_domain::canonical_tool_name(tool_name).to_ascii_lowercase();
    let error_signature = signature::classify(&canonical, ToolErrorKind::Hard, error_message);
    ToolErrorRecord {
        ts: Utc::now().to_rfc3339(),
        session_id: session_id.to_string(),
        round,
        tool_name: tool_name.to_string(),
        tool_call_id: tool_call_id.to_string(),
        args_preview: if error_signature == "read_path_missing" {
            "[redacted]".into()
        } else {
            error_preview(&canonical, arguments)
        },
        error_kind: ToolErrorKind::Hard,
        error_signature,
        error_message: error_preview(&canonical, error_message),
        result_snippet: None,
    }
}

/// Convenience builder for a soft failure record.
pub(crate) fn soft_failure_record(
    session_id: &str,
    round: usize,
    tool_name: &str,
    tool_call_id: &str,
    arguments: &str,
    result_text: &str,
) -> ToolErrorRecord {
    let canonical = bamboo_domain::canonical_tool_name(tool_name).to_ascii_lowercase();
    ToolErrorRecord {
        ts: Utc::now().to_rfc3339(),
        session_id: session_id.to_string(),
        round,
        tool_name: tool_name.to_string(),
        tool_call_id: tool_call_id.to_string(),
        args_preview: error_preview(&canonical, arguments),
        error_kind: ToolErrorKind::Soft,
        error_signature: signature::classify(&canonical, ToolErrorKind::Soft, result_text),
        error_message: error_preview(&canonical, result_text),
        result_snippet: Some(error_preview(&canonical, result_text)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn missing_read_signature_redacts_the_path_and_requires_a_hard_read_failure() {
        use bamboo_agent_core::{ToolCall, ToolExecutor};
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("private-name");
        let call = ToolCall {
            id: "missing".into(),
            tool_type: "function".into(),
            function: bamboo_domain::FunctionCall {
                name: "default::read_file".into(),
                arguments: serde_json::json!({"path":missing}).to_string(),
            },
        };
        let failure = bamboo_tools::BuiltinToolExecutor::new()
            .execute(&call)
            .await
            .unwrap_err()
            .to_string();
        record_hard_error("s", 1, &call, &failure, Some(dir.path())).await;
        let row = tokio::fs::read_to_string(dir.path().join("tool_errors.jsonl"))
            .await
            .unwrap();
        let record: serde_json::Value = serde_json::from_str(&row).unwrap();
        assert_eq!(record["error_signature"], "read_path_missing");
        assert_eq!(record["args_preview"], "[redacted]");
        assert!(!row.contains("private-name"));
        for record in [
            hard_error_record("s", 2, "Write", "call", "{}", &failure),
            soft_failure_record("s", 2, "Read", "call", "{}", &failure),
            hard_error_record(
                "s",
                2,
                "Read",
                "call",
                "{}",
                "Execution failed: permission denied",
            ),
        ] {
            assert_eq!(record.error_signature, "execution");
        }
    }

    #[test]
    fn signatures_are_scoped_to_tools_and_bounded_receipts() {
        for (tool, message, label) in [
            (
                "default::Edit",
                "Execution failed: old_string not found in target file",
                "edit_no_match",
            ),
            (
                "Write",
                "Execution failed: Target file changed after last Read; PRIVATE",
                "snapshot_changed",
            ),
            (
                "write_stdin",
                "Execution failed: Exec session not found or not owned: PRIVATE",
                "exec_session_unavailable",
            ),
            (
                "Bash",
                "Execution failed: browser runtime busy",
                "execution",
            ),
            ("Bash", "Tool not found: PRIVATE", "tool_not_found"),
        ] {
            let record = hard_error_record("session", 2, tool, "call", "{}", message);
            assert_eq!(record.error_signature, label);
            assert_eq!(record.error_message, message);
        }

        let conflict = r#"{"accepted":false,"reason":"target_run_changed"}"#;
        let oversized = format!("{conflict}{}", " ".repeat(8192));
        for (tool, result, label) in [
            (
                "default::SESSION_COORDINATION",
                conflict,
                "peer_run_conflict",
            ),
            ("session_coordination", oversized.as_str(), "soft_failure"),
            ("session_message", conflict, "soft_failure"),
            (
                "Task",
                "Invalid arguments: Cannot revise Task plan: PRIVATE",
                "task_replan_rejected",
            ),
        ] {
            let record = soft_failure_record("session", 2, tool, "call", "{}", result);
            assert_eq!(record.error_signature, label);
        }
    }

    #[tokio::test]
    async fn signatures_separate_private_failures_without_exporting_dynamic_values() {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("tool_errors.jsonl");
        let cases = [
            (
                "session_message",
                "Execution failed: peer target is unavailable",
                "peer_unavailable",
            ),
            (
                "default::SESSION_MESSAGE",
                "Execution failed: scoped_session_send_read_only: PRIVATE",
                "peer_read_only",
            ),
            (
                "session_coordination",
                "Invalid arguments: scoped_session_send_target_reference_required: PRIVATE",
                "peer_target_reference_required",
            ),
            (
                "session_message",
                "Execution failed: scoped_session_send_PRIVATE: detail",
                "execution",
            ),
            (
                "browser",
                "Execution failed: browser runtime unavailable: PRIVATE",
                "browser_unavailable",
            ),
            (
                "default::BROWSER_EVAL",
                "Execution failed: browser page changed; refresh state and retry",
                "browser_page_changed",
            ),
            (
                "BROWSER",
                "Invalid arguments: browser requires nonempty PRIVATE",
                "invalid_arguments",
            ),
            (
                "browser",
                "Execution failed: PRIVATE browser runtime busy",
                "execution",
            ),
            ("browser", "PRIVATE: browser runtime busy", "hard_failure"),
        ];
        let soft = [
            (
                r#"{"accepted":false,"action":"steer","conflict":{"reason":"run_changed","expected_run_id":"PRIVATE"}}"#,
                "peer_run_conflict",
            ),
            (
                r#"{"accepted":true,"activation_error":"receiver_activation_ineligible","message_id":"PRIVATE"}"#,
                "peer_activation_ineligible",
            ),
            (
                r#"{"activation_error":"PRIVATE","code":"PRIVATE"}"#,
                "soft_failure",
            ),
            (
                r#"{"accepted":false,"action":"steer","conflict":{"reason":"PRIVATE"}}"#,
                "soft_failure",
            ),
            ("{PRIVATE", "soft_failure"),
        ];
        for (tool, error, _) in cases {
            append_tool_error_to_path(
                hard_error_record("session", 1, tool, "call", "PRIVATE", error),
                path.clone(),
            )
            .await;
        }
        for (result, _) in soft {
            append_tool_error_to_path(
                soft_failure_record(
                    "session",
                    1,
                    "default::session_message",
                    "call",
                    "PRIVATE",
                    result,
                ),
                path.clone(),
            )
            .await;
        }
        let log = tokio::fs::read_to_string(path).await.unwrap();
        assert!(!log.contains("PRIVATE"));
        let actual: Vec<_> = log
            .lines()
            .map(|line| {
                let record: serde_json::Value = serde_json::from_str(line).unwrap();
                assert_eq!(record["error_message"], "[redacted]");
                record["error_signature"].clone()
            })
            .collect();
        let expected: Vec<_> = cases
            .iter()
            .map(|(_, _, label)| *label)
            .chain(soft.iter().map(|(_, label)| *label))
            .collect();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn shared_brief_errors_keep_correlation_but_omit_arguments_and_result_text() {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("tool_errors.jsonl");
        let input = r#"{"message":"test","shared_brief":{"title":"sensitive-title","text":"sensitive-body"}}"#;
        let names = [
            "SubAgent",
            "default::sub_agent",
            "teamAgent",
            "default::read_assignment_brief",
        ];
        for name in names {
            for record in [
                hard_error_record("owner", 1, name, "request", input, "sensitive-failure"),
                soft_failure_record("owner", 1, name, "request", input, "sensitive-result"),
            ] {
                append_tool_error_to_path(record, path.clone()).await;
            }
        }
        let logged = tokio::fs::read_to_string(path).await.unwrap();
        assert!(!logged.contains("sensitive-"));
        assert_eq!(logged.lines().count(), 2 * names.len());
        for (i, line) in logged.lines().enumerate() {
            let entry: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(entry["tool_name"], names[i / 2]);
            assert_eq!(entry["session_id"], "owner");
            assert_eq!(entry["tool_call_id"], "request");
            assert_eq!(entry["args_preview"], "[redacted]");
            assert_eq!(entry["error_message"], "[redacted]");
            if i % 2 == 1 {
                assert_eq!(entry["result_snippet"], "[redacted]");
            }
        }
    }

    #[tokio::test]
    async fn peer_hard_and_soft_error_jsonl_redacts_message_and_routing() {
        let home = tempfile::tempdir().expect("isolated collector directory");
        let path = home.path().join("tool_errors.jsonl");
        let body = "synthetic-peer-private-body";
        let target = "synthetic-peer-private-target";
        let reply_to = "synthetic-peer-private-reply";
        let operation = "synthetic-peer-private-operation";
        let failure = format!("synthetic-peer-private-failure {body} {target}");
        let cases = [
            ("session_message", "send", false),
            ("session_message", "reply", false),
            ("SESSION_MESSAGE", "send", false),
            ("default::session_message", "reply", false),
            ("default::SESSION_MESSAGE", "send", true),
            ("session_message", "reply", true),
            (bamboo_domain::SESSION_COORDINATION_TOOL_NAME, "send", false),
        ];
        for (tool_name, action, malformed) in cases {
            let mut arguments = serde_json::json!({
                "action": action,
                "operation_id": operation,
                "message": body,
            });
            if action == "send" {
                arguments["target_session_id"] = target.into();
            } else {
                arguments["reply_to"] = reply_to.into();
            }
            let mut arguments = arguments.to_string();
            if malformed {
                arguments.pop();
                assert!(serde_json::from_str::<serde_json::Value>(&arguments).is_err());
            }
            for record in [
                hard_error_record(
                    "collector-session",
                    3,
                    tool_name,
                    "collector-call",
                    &arguments,
                    &failure,
                ),
                soft_failure_record(
                    "collector-session",
                    3,
                    tool_name,
                    "collector-call",
                    &arguments,
                    &failure,
                ),
            ] {
                append_tool_error_to_path(record, path.clone()).await;
            }
        }

        let serialized = tokio::fs::read_to_string(&path)
            .await
            .expect("actual JSONL records");
        for sentinel in [
            body,
            target,
            reply_to,
            operation,
            "synthetic-peer-private-failure",
        ] {
            assert!(
                !serialized.contains(sentinel),
                "collector persisted private marker {sentinel}"
            );
        }
        let records: Vec<serde_json::Value> = serialized
            .lines()
            .map(|line| serde_json::from_str(line).expect("serialized collector record"))
            .collect();
        assert_eq!(records.len(), cases.len() * 2);
        for (index, record) in records.iter().enumerate() {
            assert_eq!(record["session_id"], "collector-session");
            assert_eq!(record["round"], 3);
            assert_eq!(record["tool_name"], cases[index / 2].0);
            assert_eq!(record["tool_call_id"], "collector-call");
            chrono::DateTime::parse_from_rfc3339(record["ts"].as_str().expect("record timestamp"))
                .expect("existing timestamp format");
            assert_eq!(record["args_preview"], "[redacted]");
            assert_eq!(record["error_message"], "[redacted]");
            if index % 2 == 0 {
                assert_eq!(record["error_kind"], "hard");
                assert!(record.get("result_snippet").is_none());
            } else {
                assert_eq!(record["error_kind"], "soft");
                assert_eq!(record["result_snippet"], "[redacted]");
            }
        }
    }

    #[tokio::test]
    async fn ordinary_and_browser_error_jsonl_keep_existing_policy() {
        let home = tempfile::tempdir().expect("isolated collector directory");
        let path = home.path().join("tool_errors.jsonl");
        let arguments = "界".repeat(PREVIEW_MAX_CHARS + 1);
        let expected_preview = format!("{}...", "界".repeat(PREVIEW_MAX_CHARS));
        for record in [
            hard_error_record("session", 2, "Bash", "call", &arguments, "ordinary failure"),
            soft_failure_record("session", 2, "Bash", "call", &arguments, "ordinary failure"),
        ] {
            append_tool_error_to_path(record, path.clone()).await;
        }
        for tool_name in ["browser", "BROWSER", "default::browser_eval"] {
            for record in [
                hard_error_record(
                    "session",
                    2,
                    tool_name,
                    "call",
                    "private browser input",
                    "private browser error",
                ),
                soft_failure_record(
                    "session",
                    2,
                    tool_name,
                    "call",
                    "private browser input",
                    "private browser result",
                ),
            ] {
                append_tool_error_to_path(record, path.clone()).await;
            }
        }
        let serialized = tokio::fs::read_to_string(&path)
            .await
            .expect("actual JSONL records");
        assert!(!serialized.contains("private browser"));
        let records: Vec<serde_json::Value> = serialized
            .lines()
            .map(|line| serde_json::from_str(line).expect("serialized collector record"))
            .collect();
        assert_eq!(records.len(), 8);
        for (index, record) in records.iter().enumerate() {
            assert_eq!(
                record["error_kind"],
                if index % 2 == 0 { "hard" } else { "soft" }
            );
            if index < 2 {
                assert_eq!(record["args_preview"], expected_preview);
                assert_eq!(record["error_message"], "ordinary failure");
                assert_eq!(
                    record
                        .get("result_snippet")
                        .and_then(serde_json::Value::as_str),
                    (index == 1).then_some("ordinary failure")
                );
            } else {
                assert_eq!(record["args_preview"], "[redacted]");
                assert_eq!(record["error_message"], "[redacted]");
                assert_eq!(
                    record
                        .get("result_snippet")
                        .and_then(serde_json::Value::as_str),
                    (index % 2 == 1).then_some("[redacted]")
                );
            }
        }
    }

    #[test]
    fn browser_hard_and_soft_errors_keep_metadata_without_input_or_result_text() {
        for (tool_name, args) in [
            ("browser", r#"{"action":"type","text":"private input"}"#),
            (
                "browser_eval",
                r#"{"code":"private source","expected_url":"https://example.com/?token=private-query"}"#,
            ),
            (
                "default::browser_eval",
                r#"{"code":"private source","expected_url":"https://example.com/?token=private-query"}"#,
            ),
        ] {
            let hard = hard_error_record("session", 3, tool_name, "call", args, "private failure");
            let soft = soft_failure_record("session", 3, tool_name, "call", args, "private result");
            assert_eq!(soft.result_snippet.as_deref(), Some("[redacted]"));
            for record in [hard, soft] {
                let serialized = serde_json::to_string(&record).expect("JSON record");
                assert_eq!(record.tool_name, tool_name);
                assert_eq!(record.tool_call_id, "call");
                assert_eq!(record.args_preview, "[redacted]");
                assert_eq!(record.error_message, "[redacted]");
                assert!(!serialized.contains("private"));
            }
        }
        let ordinary = soft_failure_record("session", 3, "Bash", "call", "echo ok", "failed");
        assert_eq!(ordinary.args_preview, "echo ok");
        assert_eq!(ordinary.error_message, "failed");
        assert_eq!(ordinary.result_snippet.as_deref(), Some("failed"));
    }
}
