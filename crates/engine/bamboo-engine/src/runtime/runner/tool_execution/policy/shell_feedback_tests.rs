use super::super::per_call::ToolExecutionOutcome;
use super::*;
use bamboo_agent_core::Tool;
use bamboo_tools::tools::ExecCommandTool;

fn call(id: &str, name: &str, args: serde_json::Value) -> ToolCall {
    ToolCall::function(id.to_owned(), name.to_owned(), args.to_string())
}

fn check(guard: &ToolPolicyGuard, call: &ToolCall) -> Result<(), String> {
    guard
        .check_before_execution_for_name(call, 0, Some("exec_command"))
        .map_err(ToolPolicyPrecheckViolation::into_message)
}

fn record(guard: &mut ToolPolicyGuard, call: &ToolCall, result: Result<ToolResult, String>) {
    guard.observe_execution_outcome(
        call,
        &ToolExecutionOutcome::without_post_hook(result),
        Some("exec_command"),
    );
}

#[test]
fn command_guidance_precedes_the_batch() {
    let description = ExecCommandTool::new().description().to_owned();
    for phrase in ["Grep", "no matches", "nonzero", "same round"] {
        assert!(description.contains(phrase), "missing {phrase}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn file_misses_are_observable_and_leave_the_byte_count_runnable() {
    use bamboo_agent_core::ToolCtx;
    use bamboo_tools::GrepTool;
    use serde_json::json;
    use std::sync::Arc;

    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(tmp.path().join("colors.txt"), b"blue\n").unwrap();
    let owner: Arc<str> = format!("absence-{}", uuid::Uuid::new_v4()).into();
    bamboo_agent_core::workspace_state::publish_resolved_workspace(
        &owner,
        tmp.path().canonicalize().unwrap(),
    );
    let context = |id: &str| {
        let mut ctx = ToolCtx::none(id);
        ctx.session_id = Some(owner.clone());
        ctx
    };

    let exec = ExecCommandTool::new();
    let count_args = json!({"cmd":"wc -c < colors.txt"});
    let count = call("count", "exec_command", count_args.clone());
    let mut raw = ToolPolicyGuard::new(80, 3);
    let mut files = ToolPolicyGuard::new(80, 3);
    for pattern in ["red", "green", "pink"] {
        let args = json!({"cmd": format!("grep -F {pattern} < colors.txt")});
        let id = format!("raw-{pattern}");
        let search = call(&id, "default::exec_command", args.clone());
        check(&raw, &search).unwrap();
        let result = exec
            .invoke(args, context(&id))
            .await
            .unwrap()
            .into_tool_result();
        let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
        assert!(result.success);
        assert_eq!(payload["status"], "completed");
        assert_eq!(payload["exit_code"], 1);
        record(&mut raw, &search, Ok(result));

        let args = json!({"pattern": pattern, "path": "colors.txt"});
        let search = call(pattern, "Grep", args.clone());
        files
            .check_before_execution_for_name(&search, 0, Some("Grep"))
            .unwrap();
        let result = GrepTool::new()
            .invoke(args, context(pattern))
            .await
            .unwrap()
            .into_tool_result();
        assert!(result.success);
        assert!(result.result.is_empty(), "{:?}", result.result);
        files.observe_execution_outcome(
            &search,
            &ToolExecutionOutcome::without_post_hook(Ok(result)),
            Some("Grep"),
        );
    }
    check(&files, &count).unwrap();
    let result = exec
        .invoke(count_args, context("count"))
        .await
        .unwrap()
        .into_tool_result();
    let payload: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(payload["exit_code"], 0);
    assert_eq!(payload["output"].as_str().unwrap().trim(), "5");
    let message = check(&raw, &count).unwrap_err();
    for phrase in [
        "3 consecutive failures",
        "exit code 1",
        "did not start",
        "next round",
        "Grep",
    ] {
        assert!(message.contains(phrase), "{message}");
    }
}

#[test]
fn shell_feedback_tracks_the_last_counted_cause_until_success_or_a_new_round() {
    use serde_json::json;
    let terminal = |status: &str, exit: Option<i64>| {
        Ok(ToolResult::text(
            true,
            json!({"status":status, "exit_code":exit, "output":""}).to_string(),
        ))
    };
    let alias = call(
        "miss",
        "default::exec_command",
        json!({"cmd":"test -f absent"}),
    );
    let next = call("count", "exec_command", json!({"cmd":"wc -c"}));
    let mut guard = ToolPolicyGuard::new(80, 3);
    for (failure, cause) in [
        (terminal("completed", Some(1)), "exit code 1"),
        (terminal("completed", Some(2)), "exit code 2"),
        (terminal("completed", Some(7)), "exit code 7"),
        (terminal("killed", None), "unsuccessful process"),
        (Err("synthetic fault".to_string()), "executor error"),
    ] {
        guard.begin_round(80, 3);
        check(&guard, &alias).unwrap();
        for _ in 0..2 {
            record(&mut guard, &alias, terminal("completed", Some(7)));
        }
        record(&mut guard, &alias, terminal("completed", Some(0)));
        for _ in 0..2 {
            check(&guard, &alias).unwrap();
            record(&mut guard, &alias, failure.clone());
        }
        record(&mut guard, &alias, terminal("running", None));
        check(&guard, &alias).unwrap();
        record(&mut guard, &alias, failure);
        let message = check(&guard, &next).unwrap_err();
        assert!(message.contains(cause), "{message}");
        assert!(message.contains("did not start") && message.contains("next round"));
        assert!(!message.contains("synthetic fault"));
        // A second skipped call must still see the same last executed failure.
        guard.observe_execution_outcome(
            &next,
            &ToolExecutionOutcome::rejected_before_dispatch(message.clone()),
            Some("exec_command"),
        );
        assert_eq!(check(&guard, &alias).unwrap_err(), message);
        let other = call("other", "vendor::exec_command", json!({}));
        assert!(guard
            .check_before_execution_for_name(&other, 0, Some("vendor::exec_command"))
            .is_ok());
    }
    guard.begin_round(80, 3);
    check(&guard, &next).unwrap();
}
