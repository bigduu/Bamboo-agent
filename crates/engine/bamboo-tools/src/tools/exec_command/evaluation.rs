//! Trust boundary for disposable, dedicated evaluation processes. The operator
//! supplies the executable, the worker and its mounts. No local fallback.
use bamboo_agent_core::tools::{FrameworkSessionToolKind, HostFrameworkSessionTool, ToolExecutor};
use bamboo_domain::{Session, SessionCallerReference};
use std::path::Path;
use std::sync::Arc;
use tokio::process::Command;

const LAUNCHER: &str = "BAMBOO_EVALUATION_SHELL";

pub fn enabled() -> bool {
    std::env::var_os(LAUNCHER).is_some()
}

/// The additional read port is never inferred from a similarly named tool.
/// Both the Host proof and the executor's current exact owner must agree.
pub fn current_reader(tools: &dyn ToolExecutor) -> Option<HostFrameworkSessionTool> {
    let kind = FrameworkSessionToolKind::CurrentHistory;
    let name = kind.execution_name();
    let proof = tools.framework_session_tool_for_exact(name)?;
    (proof.kind() == kind
        && proof.is_current()
        && Arc::ptr_eq(&proof.instance(), &tools.tool_instance_for_exact(name)?))
    .then_some(proof)
}

pub fn admits_history(session: &Session) -> bool {
    SessionCallerReference::from(session).is_ordinary_root()
        && !session.is_project_manager_session()
        && session.supervisor_management.is_none()
        && !session.root_orchestration_only
        && session
            .allows_model_tool_execution(FrameworkSessionToolKind::CurrentHistory.execution_name())
        && super::ExecCommandScope::current().is_some_and(|scope| scope.owns_live_root(&session.id))
}

pub fn permits(tools: &dyn ToolExecutor, name: &str) -> bool {
    if name == FrameworkSessionToolKind::CurrentHistory.execution_name() {
        return current_reader(tools).is_some();
    }
    matches!(name, "exec_command" | "write_stdin")
        && tools
            .exact_tool_owner(name)
            .is_some_and(|owner| owner.local_tool_is_native_builtin(name))
}

pub(crate) fn launcher(cwd: Option<&Path>, command: &str) -> Result<Command, String> {
    let path = std::env::var_os(LAUNCHER).ok_or("Missing evaluation shell")?;
    prepare(Path::new(&path), cwd, command)
}

fn prepare(path: &Path, cwd: Option<&Path>, command: &str) -> Result<Command, String> {
    if !cfg!(target_os = "linux") || !path.is_absolute() || !path.is_file() {
        return Err("Evaluation requires an absolute trusted Linux launcher".into());
    }
    let cwd = cwd
        .filter(|p| p.is_absolute())
        .ok_or("Missing evaluation working directory")?;
    // Pass the untrusted script and cwd as data. Never source a startup file
    // or resolve an interpreter in the model-controlled working directory.
    let mut cmd = Command::new(path);
    cmd.current_dir("/")
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .arg(cwd)
        .arg(command);
    Ok(cmd)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn current_history_must_belong_to_the_live_ordinary_root() {
        let mut s = Session::new("active", "model");
        let scope = Arc::new(super::super::ExecCommandScope::headless(&s.id));
        assert!(!admits_history(&s));
        scope
            .scope(async {
                assert!(admits_history(&s));
                assert!(!admits_history(&Session::new("peer", "model")));
                s.root_orchestration_only = true;
                assert!(!admits_history(&s));
            })
            .await;
    }

    #[test]
    fn evaluation_exposes_only_native_command_pair() {
        let tools = crate::BuiltinToolExecutor::new();
        for name in ["exec_command", "write_stdin"] {
            assert!(permits(&tools, name));
        }
        for name in [
            "session_history",
            "session_history_current",
            "vendor::session_history_current",
            "Read",
            "Write",
            "SubAgent",
            "vendor::exec_command",
            "Bash",
            "exec_command ",
        ] {
            assert!(!permits(&tools, name));
        }
        assert!(prepare(Path::new("bash"), Some(Path::new("/")), "echo hi").is_err());
        assert!(prepare(
            Path::new("/no/such/launcher"),
            Some(Path::new("/")),
            "echo hi"
        )
        .is_err());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn evaluation_forwards_data_without_shell_or_host_environment() {
        let script = "echo $(exit 1); touch /never";
        let cwd = Some(Path::new("/not/a/local/directory"));
        let output = prepare(Path::new("/bin/echo"), cwd, script)
            .unwrap()
            .output()
            .await
            .unwrap();
        assert!(output.status.success());
        assert_eq!(
            output.stdout,
            format!("/not/a/local/directory {script}\n").as_bytes()
        );
        let mut cmd = prepare(Path::new("/bin/sh"), Some(Path::new("/")), script).unwrap();
        assert_eq!(cmd.as_std().get_current_dir(), Some(Path::new("/")));
        assert_eq!(cmd.as_std().get_envs().count(), 1);
        assert!(prepare(Path::new("/bin/sh"), None, script).is_err());
    }
}
