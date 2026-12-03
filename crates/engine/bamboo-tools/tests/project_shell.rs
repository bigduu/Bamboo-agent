//! Each configuration runs in its own copy of the test executable. The real
//! framework dispatch sees exactly the operator environment a Host would see.
use std::{fs, path::Path, process::Command, sync::Arc};

use bamboo_agent_core::{
    tools::FunctionCall, ToolCall, ToolError, ToolExecutionContext, ToolExecutor,
};
use bamboo_tools::{
    permission::{ConfigPermissionChecker, PermissionConfig},
    BuiltinToolExecutor,
};
use serde_json::{json, Value};

const OWNER: &str = "shell-owner";

fn run_case(name: &str, scenario: &str, mode: &str, helper: Option<&Path>) {
    let fixture = tempfile::tempdir().unwrap();
    let base = fixture.path().canonicalize().unwrap();
    let project = base.join("project with spaces");
    fs::create_dir(&project).unwrap();
    fs::create_dir(base.join("sibling")).unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .args(["--exact", name, "--include-ignored", "--nocapture"])
        .env("BAMBOO_TEST_SHELL_SCENARIO", scenario)
        .env("BAMBOO_SHELL_SANDBOX", mode)
        .env("BAMBOO_SHELL_PROJECT_ROOT", &project)
        .env(
            "BAMBOO_SHELL_POLICY_HELPER",
            helper.unwrap_or(&base.join("missing-helper")),
        )
        .env("BAMBOO_TEST_HOST_ONLY_MARKER", "private-fixture-value");
    if scenario == "in-project-helper" {
        let file = project.join("helper");
        fs::write(&file, b"fixture").unwrap();
        child.env("BAMBOO_SHELL_POLICY_HELPER", file);
    }
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    if scenario == "malformed-helper" || scenario == "unusable-policy" {
        use std::os::unix::fs::PermissionsExt;
        let file = base.join("fixture-helper");
        let output = if scenario == "unusable-policy" {
            let commit = "a956835d020762cb2b570053af06f643a11c0ecc";
            if cfg!(target_os = "linux") {
                json!({"codex_commit":commit,"permission_profile":"fixture"}).to_string()
            } else {
                json!({"codex_commit":commit,"profile":"(version 1)(deny default)","definitions":[]}).to_string()
            }
        } else {
            "invalid".to_owned()
        };
        let launcher = if cfg!(target_os = "linux") {
            "test \"$1\" = compile || exit 1\n"
        } else {
            ""
        };
        fs::write(
            &file,
            format!("#!/bin/sh\n{launcher}printf '%s\\n' '{output}'\n"),
        )
        .unwrap();
        fs::set_permissions(&file, fs::Permissions::from_mode(0o700)).unwrap();
        child.env("BAMBOO_SHELL_POLICY_HELPER", file);
    }
    let output = child.output().unwrap();
    assert!(
        output.status.success(),
        "{scenario}: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!project.join("must-not-run").exists());
}

fn executor(root: Option<&Path>) -> BuiltinToolExecutor {
    let config = Arc::new(PermissionConfig::new());
    if let Some(root) = root {
        config.register_session_workspace(OWNER, root.to_str().unwrap());
    }
    BuiltinToolExecutor::new_with_permissions(Arc::new(ConfigPermissionChecker::new(config)))
}

async fn call(
    exec: &BuiltinToolExecutor,
    owner: &str,
    name: &str,
    args: Value,
) -> Result<Value, ToolError> {
    let call = ToolCall {
        id: uuid::Uuid::new_v4().to_string(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: name.into(),
            arguments: args.to_string(),
        },
    };
    let ctx = ToolExecutionContext {
        session_id: Some(owner),
        bypass_permissions: true,
        ..ToolExecutionContext::none(&call.id)
    };
    let result = exec.execute_with_context(&call, ctx).await?;
    assert!(result.success, "{result:?}");
    Ok(serde_json::from_str(&result.result).unwrap())
}

#[tokio::test]
async fn configuration_errors_block_model_commands() {
    const NAME: &str = "configuration_errors_block_model_commands";
    let Ok(scenario) = std::env::var("BAMBOO_TEST_SHELL_SCENARIO") else {
        run_case(NAME, "invalid-mode", "invalid", None);
        if cfg!(any(target_os = "macos", target_os = "linux")) {
            for case in [
                "missing-helper",
                "in-project-helper",
                "malformed-helper",
                "unusable-policy",
                "unbound",
                "changed-root",
                "unbound-snapshot",
                "foreign-snapshot",
                "changed-snapshot",
            ] {
                run_case(NAME, case, "project", None);
            }
        } else {
            run_case(NAME, "unsupported-host", "project", None);
        }
        return;
    };
    let root = std::path::PathBuf::from(std::env::var_os("BAMBOO_SHELL_PROJECT_ROOT").unwrap());
    let sibling = root.parent().unwrap().join("sibling");
    let bound = match scenario.as_str() {
        "unbound" => None,
        "changed-root" => Some(sibling.as_path()),
        _ => Some(root.as_path()),
    };
    bamboo_agent_core::workspace_state::set_workspace(OWNER, root.clone());
    let exec = executor(bound);
    let invocation = call(
        &exec,
        OWNER,
        "exec_command",
        json!({"cmd":"echo ran > must-not-run"}),
    );
    let result = if scenario.ends_with("-snapshot") {
        use bamboo_tools::tools::exec_command::ShellWorkspace;
        let id = if scenario == "foreign-snapshot" {
            "another"
        } else {
            OWNER
        };
        let mut session = bamboo_agent_core::Session::new(id, "fixture");
        if scenario == "foreign-snapshot" {
            session.set_workspace_path_meta(root.to_string_lossy());
        }
        if scenario == "changed-snapshot" {
            session.set_workspace_path_meta(sibling.to_string_lossy());
        }
        ShellWorkspace::scope(ShellWorkspace::capture(&session), invocation).await
    } else {
        invocation.await
    };
    let error = result.unwrap_err().to_string();
    let expected = match scenario.as_str() {
        "invalid-mode" => "Invalid BAMBOO_SHELL_SANDBOX",
        "unsupported-host" => "requires macOS",
        "missing-helper" => "helper unavailable",
        "in-project-helper" => "outside the project",
        "malformed-helper" => "Invalid shell policy",
        "unusable-policy" => "isolation preflight",
        "unbound" | "unbound-snapshot" | "foreign-snapshot" => "Host-bound session workspace",
        "changed-root" | "changed-snapshot" => "outside the canonical",
        _ => unreachable!(),
    };
    assert!(error.contains(expected), "{scenario}: {error}");
    assert!(!sibling.join("must-not-run").exists());
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[tokio::test]
#[ignore = "requires the pinned native Codex policy helper"]
async fn project_shell_uses_real_policy_and_owned_processes() {
    use bamboo_tools::tools::exec_command::{
        stop_owned_background_exec, BackgroundExecStopOutcome,
    };
    use std::{
        net::{TcpListener, TcpStream},
        path::PathBuf,
        time::Duration,
    };
    const NAME: &str = "project_shell_uses_real_policy_and_owned_processes";
    if std::env::var_os("BAMBOO_TEST_SHELL_SCENARIO").is_none() {
        let helper = PathBuf::from(
            std::env::var_os("BAMBOO_TEST_SHELL_POLICY_HELPER")
                .expect("build the pinned helper before native acceptance"),
        );
        run_case(NAME, "real", "project", Some(&helper));
        return;
    }
    let root = PathBuf::from(std::env::var_os("BAMBOO_SHELL_PROJECT_ROOT").unwrap());
    let sibling = root.parent().unwrap().join("sibling");
    fs::write(sibling.join("private"), "outside-fixture").unwrap();
    fs::write(root.join("input"), "project-fixture").unwrap();
    fs::create_dir(root.join("nested")).unwrap();
    fs::create_dir(root.join(".git")).unwrap();
    // This model-facing Workspace cache must have no authority over this dispatch.
    bamboo_agent_core::workspace_state::set_workspace(OWNER, sibling.clone());
    let exec = Arc::new(executor(Some(&root)));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(TcpStream::connect(addr).unwrap());
    drop(listener.accept().unwrap());
    listener.set_nonblocking(true).unwrap();
    let mut shared_temp = tempfile::NamedTempFile::new().unwrap();
    std::io::Write::write_all(&mut shared_temp, b"shared fixture").unwrap();
    let script = format!(
        r#"
set -eu
test "$(/bin/cat ../input)" = project-fixture
printf allowed > ../result
printf scratch > "$TMPDIR/file"
test "$(/bin/cat "$TMPDIR/file")" = scratch && test "$HOME" = "$TMPDIR"
test -z "${{BAMBOO_TEST_HOST_ONLY_MARKER+x}}" && test -z "${{BAMBOO_SHELL_POLICY_HELPER+x}}"
test "$PATH" = '/usr/bin:/bin'
if /bin/cat ../../sibling/private >/dev/null 2>&1; then exit 41; fi
if (echo changed > ../../sibling/private) 2>/dev/null; then exit 42; fi
if /bin/cat '{}' >/dev/null 2>&1; then exit 43; fi
if (echo x > ../.git/foreign) 2>/dev/null; then exit 44; fi
test -x /usr/bin/nc
if /usr/bin/nc -z -w 1 127.0.0.1 {} >/dev/null 2>&1; then exit 45; fi
printf passed; printf stderr >&2; exit 7"#,
        shared_temp.path().canonicalize().unwrap().display(),
        addr.port()
    );
    let result = call(
        &exec,
        OWNER,
        "exec_command",
        json!({"cmd":script,"workdir":"nested","retain_output":true}),
    )
    .await
    .unwrap();
    assert_eq!(result["exit_code"], 7, "{result}");
    let text = result["output"].as_str().unwrap();
    assert!(
        text.contains("passed") && text.contains("stderr"),
        "{result}"
    );
    let log = call(
        &exec,
        OWNER,
        "write_stdin",
        json!({"session_id":result["output_log"]["session_id"],"output_offset":0}),
    )
    .await
    .unwrap();
    assert!(log["output"].as_str().unwrap().contains("passed"));
    assert_eq!(fs::read_to_string(root.join("result")).unwrap(), "allowed");
    assert_eq!(
        fs::read_to_string(sibling.join("private")).unwrap(),
        "outside-fixture"
    );
    assert!(!root.join(".git/foreign").exists());
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    assert!(call(
        &exec,
        OWNER,
        "exec_command",
        json!({"cmd":"true","workdir":sibling})
    )
    .await
    .is_err());

    let interactive=call(&exec,OWNER,"exec_command",json!({"cmd":r#"printf '%s' "$TMPDIR" > active-scratch; printf ready; /bin/cat; printf '/EOF'"#,"interactive":true,"yield_time_ms":250})).await.unwrap();
    let id = interactive["session_id"].as_str().unwrap();
    let scratch = PathBuf::from(fs::read_to_string(root.join("active-scratch")).unwrap());
    assert!(scratch.is_dir());
    fs::write(scratch.join("private"), "task-fixture").unwrap();
    let isolated=call(&exec,OWNER,"exec_command",json!({"cmd":r#"other=$(/bin/cat active-scratch); test "$other" != "$TMPDIR" && ! /bin/cat "$other/private" >/dev/null 2>&1"#})).await.unwrap();
    assert_eq!(isolated["exit_code"], 0, "{isolated}");
    assert!(call(
        &exec,
        "other-owner",
        "write_stdin",
        json!({"session_id":id,"chars":"foreign"})
    )
    .await
    .is_err());
    let eof = call(
        &exec,
        OWNER,
        "write_stdin",
        json!({"session_id":id,"chars":"two words","eof":true,"yield_time_ms":3000}),
    )
    .await
    .unwrap();
    assert_eq!(eof["exit_code"], 0, "{eof}");
    assert!(eof["output"].as_str().unwrap().contains("two words/EOF"));
    assert!(!scratch.parent().unwrap().exists());

    // The Host temporarily replaces this fixture's scratch directory with a
    // regular file so that removing the directory deterministically fails.
    let cleanup_scope = bamboo_tools::LocalTaskResources::new_for_ordinary_root(
        OWNER,
        "scratch-error",
        chrono::Utc::now(),
    );
    let pending = cleanup_scope
        .scope(call(
            &exec,
            OWNER,
            "exec_command",
            json!({"cmd": r#"printf '%s' "$TMPDIR" > cleanup-scratch; /bin/cat"#,
               "interactive": true, "yield_time_ms": 250}),
        ))
        .await
        .unwrap();
    let id = pending["session_id"].as_str().unwrap();
    let scratch = PathBuf::from(fs::read_to_string(root.join("cleanup-scratch")).unwrap());
    let task_dir = scratch.parent().unwrap();
    let retained = root.parent().unwrap().join("retained-scratch");
    fs::rename(task_dir, &retained).unwrap();
    fs::write(task_dir, "host fixture").unwrap();
    let outcome = stop_owned_background_exec(OWNER, id).await;
    fs::remove_file(task_dir).unwrap();
    assert_eq!(outcome, BackgroundExecStopOutcome::Unconfirmed);
    let terminal = call(&exec, OWNER, "write_stdin", json!({"session_id":id}))
        .await
        .unwrap();
    assert_eq!(terminal["status"], "error", "{terminal}");
    assert!(terminal["error"]
        .as_str()
        .unwrap()
        .contains("Shell scratch cleanup failed"));
    assert!(cleanup_scope
        .close_and_drain()
        .await
        .unwrap_err()
        .to_string()
        .contains("Shell scratch cleanup failed"));

    async fn wait_for(mut check: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !check() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    }
    // Check real process IDs on both sides of the ownership handoff. Sleep is
    // bounded even if this test terminates early.
    for action in [
        "ctrl-c",
        "background-stop",
        "natural",
        "cancel-initial",
        "host-scope",
    ] {
        let file = root.join(action);
        let yield_ms = match action {
            "cancel-initial" => 30_000,
            "natural" => 3_000,
            _ => 250,
        };
        let tail = if action == "natural" {
            "exit 9"
        } else {
            "wait"
        };
        #[cfg(target_os = "macos")]
        let script = format!("/bin/sleep 20 & kid=$!; printf '%s %s' $$ $kid > {action}; {tail}");
        #[cfg(target_os = "linux")]
        let marker = uuid::Uuid::new_v4().to_string();
        #[cfg(target_os = "linux")]
        let script = format!(
            r#"/bin/sh -c '/bin/sh -c "/bin/sleep 20; :" "$0" & kid=$!; printf "%s %s" $$ $kid > "$1"; /bin/sleep 1; {tail}' {marker} {action}"#
        );
        let task_executor = exec.clone();
        let scope = bamboo_tools::LocalTaskResources::new_for_ordinary_root(
            OWNER,
            "fixture-run",
            chrono::Utc::now(),
        );
        let inside = scope.clone();
        let job = tokio::spawn(async move {
            let invocation = call(
                &task_executor,
                OWNER,
                "exec_command",
                json!({"cmd":script,"yield_time_ms":yield_ms}),
            );
            if action == "host-scope" {
                inside.scope(invocation).await
            } else {
                invocation.await
            }
        });
        wait_for(|| fs::read_to_string(&file).is_ok_and(|s| s.split_whitespace().count() == 2))
            .await;
        #[cfg(target_os = "macos")]
        let pids: Vec<i32> = fs::read_to_string(&file)
            .unwrap()
            .split_whitespace()
            .map(|s| s.parse().unwrap())
            .collect();
        #[cfg(target_os = "linux")]
        let pids = {
            // The shell's printed PIDs belong to its namespace. Resolve the
            // harmless fixture processes from the test runner's own /proc.
            let mut pids = Vec::new();
            wait_for(|| {
                pids = host_fixture_pids(&marker);
                pids.len() >= 3
            })
            .await;
            pids
        };
        if action == "cancel-initial" {
            job.abort();
            assert!(job.await.unwrap_err().is_cancelled());
        } else {
            let r = job.await.unwrap().unwrap();
            if action == "natural" {
                assert_eq!(r["exit_code"], 9, "{r}");
            } else {
                let handle = r["session_id"].as_str().unwrap();
                assert_eq!(
                    stop_owned_background_exec("another", handle).await,
                    BackgroundExecStopOutcome::NotFound
                );
                if action == "background-stop" {
                    assert_eq!(
                        stop_owned_background_exec(OWNER, handle).await,
                        BackgroundExecStopOutcome::Stopped
                    );
                } else if action == "host-scope" {
                    scope.close_and_drain().await.unwrap();
                } else {
                    let stopped = call(
                        &exec,
                        OWNER,
                        "write_stdin",
                        json!({"session_id":handle,"chars":"\u{3}","yield_time_ms":3000}),
                    )
                    .await
                    .unwrap();
                    assert_eq!(stopped["status"], "killed", "{stopped}");
                }
            }
        }
        wait_for(|| {
            pids.iter().all(|&pid| {
                // Signal zero asks the kernel whether this fixture process still exists.
                let result = unsafe { libc::kill(pid, 0) };
                result == -1 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
            })
        })
        .await;
    }
}

#[cfg(target_os = "linux")]
fn host_fixture_pids(marker: &str) -> Vec<i32> {
    let mut fixture_pids = Vec::new();
    let mut children = Vec::new();
    for entry in fs::read_dir("/proc").unwrap().flatten() {
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<i32>() else {
            continue;
        };
        let path = entry.path();
        if fs::read(path.join("cmdline")).is_ok_and(|line| {
            line.split(|byte| *byte == 0)
                .any(|arg| arg == marker.as_bytes())
        }) {
            fixture_pids.push(pid);
        }
        if let Ok(stat) = fs::read_to_string(path.join("stat")) {
            if let Some(parent) = stat
                .rsplit_once(')')
                .and_then(|(_, fields)| fields.split_whitespace().nth(1))
                .and_then(|field| field.parse::<i32>().ok())
            {
                children.push((pid, parent));
            }
        }
    }
    let descendants: Vec<_> = children
        .into_iter()
        .filter_map(|(pid, parent)| {
            (fixture_pids.contains(&parent) && !fixture_pids.contains(&pid)).then_some(pid)
        })
        .collect();
    fixture_pids.extend(descendants);
    fixture_pids
}
