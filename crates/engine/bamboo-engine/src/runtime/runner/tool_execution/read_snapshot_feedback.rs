//! Explain a missing live file snapshot using retained history. A historical
//! result informs the message only. Read, Edit and Write own file validation.

use std::collections::HashMap;

use bamboo_agent_core::{Message, Role, ToolCall, ToolError, ToolExecutor};
use bamboo_tools::tools::read_tracker;
use serde_json::Value;

const RECENT_ROWS: usize = 256;
const MAX_READ_ARGUMENT_BYTES: usize = 16 * 1024;

fn file_path(args: &Value) -> Option<&str> {
    args.get("file_path")
        .or_else(|| args.get("path"))?
        .as_str()
        .map(str::trim)
        .filter(|path| !path.is_empty())
}

fn matching_read(call: &ToolCall, target: &str) -> bool {
    let name = call
        .function
        .name
        .strip_prefix("default::")
        .unwrap_or(&call.function.name);
    matches!(name, "Read" | "read_file")
        && call.function.arguments.len() <= MAX_READ_ARGUMENT_BYTES
        && serde_json::from_str::<Value>(&call.function.arguments)
            .is_ok_and(|args| file_path(&args) == Some(target))
}

fn recorded_read<'a>(messages: &'a [Message], target: &str) -> Option<&'a str> {
    let mut results = HashMap::new();
    for message in messages.iter().rev().take(RECENT_ROWS) {
        if message.role == Role::Tool {
            if let Some(id) = message.tool_call_id.as_deref().filter(|id| !id.is_empty()) {
                // Duplicated outcome IDs are ambiguous, including duplicates
                // with conflicting statuses.
                results
                    .entry(id)
                    .and_modify(|ok| *ok = false)
                    .or_insert(message.tool_success == Some(true));
            }
            continue;
        }
        if message.role == Role::Assistant && !results.is_empty() {
            if let Some(calls) = message
                .tool_calls
                .as_deref()
                .filter(|c| c.len() <= RECENT_ROWS)
            {
                if let Some(call) = calls.iter().find(|call| {
                    results.get(call.id.as_str()) == Some(&true)
                        && matching_read(call, target)
                        && calls
                            .iter()
                            .filter(|other| other.id == call.id)
                            .take(2)
                            .count()
                            == 1
                }) {
                    return Some(&call.function.name);
                }
            }
        }
        results.clear();
    }
    None
}

pub(super) fn explain_missing_snapshot(
    error: &mut String,
    execution_name: &str,
    input: &Value,
    tools: &dyn ToolExecutor,
    messages: &[Message],
) {
    let expected = match execution_name {
        "Edit" => read_tracker::missing_snapshot_error(),
        "Write" => read_tracker::missing_overwrite_snapshot_error(),
        _ => return,
    };
    if *error != expected.to_string()
        || !tools
            .exact_tool_owner(execution_name)
            .is_some_and(|owner| owner.local_tool_is_native_builtin(execution_name))
    {
        return;
    }
    if let Some(name) = file_path(input).and_then(|path| recorded_read(messages, path)) {
        *error = ToolError::Execution(format!(
            "Session history records a successful {name} for this path. Without a live snapshot, this worker cannot verify the file's current contents. Call Read again in this session before retrying {execution_name}."
        )).to_string();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::tools::FunctionCall;
    use serde_json::json;

    fn read(id: &str, name: &str, path: &str) -> ToolCall {
        ToolCall {
            id: id.into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: name.into(),
                arguments: json!({"path":path}).to_string(),
            },
        }
    }

    #[test]
    fn history_requires_unambiguous_success_for_the_same_read_path() {
        let target = "/project/notes";
        let call = read("a", "default::read_file", target);
        let request = Message::assistant("", Some(vec![call.clone(), read("b", "Read", "/other")]));
        let success = Message::tool_result("a", "partial file view");
        let other = Message::tool_result("b", "other");
        assert_eq!(
            recorded_read(&[request.clone(), other.clone(), success.clone()], target),
            Some("default::read_file")
        );
        for history in [
            vec![request.clone(), other],
            vec![
                request.clone(),
                Message::tool_result_with_status("a", "failure", false),
            ],
            vec![request.clone(), Message::user("new turn"), success.clone()],
            vec![request.clone(), success.clone(), success.clone()],
            vec![
                Message::assistant("", Some(vec![call.clone(), call])),
                success.clone(),
            ],
            vec![
                Message::assistant("", Some(vec![read("a", "plugin::Read", target)])),
                success.clone(),
            ],
            vec![
                Message::assistant("", Some(vec![read("a", "Read", "/different")])),
                success.clone(),
            ],
        ] {
            assert_eq!(recorded_read(&history, target), None);
        }
        let mut old = vec![request, success];
        old.extend((0..RECENT_ROWS).map(|_| Message::user("later")));
        assert_eq!(recorded_read(&old, target), None);
    }
}
