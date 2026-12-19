//! Test Auto at actual shell dispatch with a minimal process environment.
//! Native project confinement is tested independently by project_shell.rs.
#![cfg(unix)]

use bamboo_agent_core::{FunctionCall, ToolCall, ToolError, ToolExecutionContext, ToolExecutor};
use bamboo_tools::{
    permission::{ConfigPermissionChecker, PermissionConfig, PermissionRule, PermissionType},
    BuiltinToolExecutor,
};
use std::{fs, process::Command, sync::Arc};

#[tokio::test]
async fn auto_shell_rechecks_explicit_denial_before_a_second_effect() {
    const CHILD: &str = "BAMBOO_TEST_AUTO_SHELL";
    if std::env::var_os(CHILD).is_none() {
        let home = tempfile::tempdir().unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "auto_shell_rechecks_explicit_denial_before_a_second_effect",
            ])
            .current_dir(home.path())
            .env_clear()
            .env(CHILD, "1")
            .env("HOME", home.path())
            .env("TMPDIR", home.path())
            .env("PATH", "/usr/bin:/bin")
            .env("BAMBOO_PLUGIN_OFFLINE", "1")
            .env("RUST_MIN_STACK", "16777216")
            .output()
            .unwrap();
        assert!(output.status.success(), "isolated Auto shell probe failed");
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        return;
    }

    const OWNER: &str = "auto-shell";
    const COMMAND: &str = "printf x >> effects.txt";
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().canonicalize().unwrap();
    let marker = project.join("effects.txt");
    let policy = Arc::new(PermissionConfig::new());
    policy.register_session_workspace(OWNER, project.to_str().unwrap());
    bamboo_agent_core::workspace_state::set_workspace(OWNER, project.clone());
    let tools = BuiltinToolExecutor::new_with_permissions(Arc::new(ConfigPermissionChecker::new(
        policy.clone(),
    )));
    let mut call = ToolCall {
        id: "first".into(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: "exec_command".into(),
            arguments: serde_json::json!({"cmd":COMMAND,"workdir":project,"yield_time_ms":15000})
                .to_string(),
        },
    };
    async fn execute(
        tools: &BuiltinToolExecutor,
        call: &ToolCall,
    ) -> Result<bamboo_agent_core::ToolResult, ToolError> {
        let mut ctx = ToolExecutionContext::none(&call.id);
        ctx.session_id = Some(OWNER);
        ctx.auto_approve_permissions = true;
        tools.execute_with_context(call, ctx).await
    }
    let allowed = execute(&tools, &call).await.unwrap();
    assert!(allowed.success);
    let completed: serde_json::Value = serde_json::from_str(&allowed.result).unwrap();
    assert_eq!(completed["exit_code"], 0);
    assert_eq!(fs::read(&marker).unwrap(), b"x");

    policy.add_rule(PermissionRule::new(
        PermissionType::ExecuteCommand,
        COMMAND,
        false,
    ));
    call.id = "second".into();
    assert!(matches!(
        execute(&tools, &call).await,
        Err(ToolError::Execution(message)) if message.contains("explicit policy")
    ));
    assert_eq!(fs::read(marker).unwrap(), b"x");
}
