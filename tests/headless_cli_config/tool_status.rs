//! Exercise tool progress and permission decisions over stdio and a terminal.
use super::*;

#[path = "acp_permissions.rs"]
mod permissions;

const PRINT: &[&str] = &["-p", "Run the fixture"];
const TARGET: &str = "denied.txt";
const MARKER: &str = "synthetic-write-body";

async fn tool_fixture(
    workspace: &Path,
    mode: &str,
    tool: &str,
    entry: &[&str],
) -> (MockServer, Command) {
    tool_fixture_count(workspace, mode, tool, entry, 1).await
}

async fn tool_fixture_count(
    workspace: &Path,
    mode: &str,
    tool: &str,
    entry: &[&str],
    requests: u64,
) -> (MockServer, Command) {
    let data = workspace.join("bamboo");
    std::fs::create_dir_all(&data).unwrap();
    let ask = if mode == "default" {
        if tool == "exec_command" {
            vec!["Bash", "exec_command"]
        } else {
            vec!["Write"]
        }
    } else {
        vec![]
    };
    std::fs::write(
        data.join("permissions.json"),
        json!({"enabled":true, "whitelist":[], "ask_rules":ask, "session_grant_duration_secs":1800}).to_string(),
    ).unwrap();
    let args = if tool == "Read" {
        let file = workspace.join("fixture.txt");
        std::fs::write(&file, r#"{"status":"awaiting_permission_approval","display_preference":"request_permissions"}"#).unwrap();
        json!({"file_path":file})
    } else if tool == "exec_command" {
        json!({"cmd":r#"if [ -s "$BAMBOO_INPUT_COPY/source" ]; then echo copy-present; else echo copy-missing; fi"#, "yield_time_ms":5000})
    } else {
        json!({"file_path":workspace.join(TARGET),"content":MARKER})
    };
    let server = MockServer::start().await;
    mount_anthropic_catalog(&server, "/v1").await;
    Mock::given(path("/v1/messages"))
        .and(body_string_contains("toolu_fixture"))
        .respond_with(anthropic_counted_stream(
            12,
            4,
            "end_turn",
            json!({"type":"text","text":""}),
            json!({"type":"text_delta","text":ANSWER}),
        ))
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(path("/v1/messages"))
        .respond_with(anthropic_counted_stream(
            100,
            20,
            "tool_use",
            json!({"type":"tool_use","id":"toolu_fixture","name":tool,"input":{}}),
            json!({"type":"input_json_delta","partial_json":args.to_string()}),
        ))
        .with_priority(2)
        .expect(requests)
        .mount(&server)
        .await;
    let mut command = bamboo(workspace);
    gateway_environment(&mut command, "anthropic", &format!("{}/v1/", server.uri()));
    command.args(entry);
    command.args([
        "--provider",
        "anthropic",
        "--model",
        MODEL,
        "--permission-mode",
        mode,
    ]);
    (server, command)
}

async fn acp_call(mode: &str, tool: &str, status: &str) {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().canonicalize().unwrap();
    let (server, mut command) = tool_fixture(&workspace, mode, tool, &["acp"]).await;
    let (mut child, mut client) = connect(&mut command).await;
    let session = client
        .request(2, "session/new", json!({"cwd":workspace,"mcpServers":[]}))
        .await;
    let id = &session["sessionId"];
    client.prompt(json!(3), id, "Run the fixture").await;
    let (reply, updates) = client.response_frame(json!(3)).await;
    drop(client.input);
    assert!(child.wait().await.unwrap().success());
    assert!(!workspace.join(TARGET).exists());
    assert!(updates.iter().all(|u| u["sessionId"] == *id));
    let calls: Vec<_> = updates
        .iter()
        .map(|u| &u["update"])
        .filter(|u| {
            matches!(
                u["sessionUpdate"].as_str(),
                Some("tool_call" | "tool_call_update")
            )
        })
        .collect();
    assert_eq!(
        calls.len(),
        2,
        "{mode}: expected exactly one correlated pair"
    );
    assert_eq!(calls[0]["sessionUpdate"], "tool_call");
    assert!(calls[0]["toolCallId"].is_string());
    assert_eq!(calls[1]["sessionUpdate"], "tool_call_update");
    assert_eq!(calls[1]["toolCallId"], calls[0]["toolCallId"]);
    assert_eq!(calls[1]["status"], status);
    if mode == "plan" {
        // ACP omits the initial status when it is the default (Pending).
        use agent_client_protocol::v1::schema::{ToolCall, ToolCallStatus};
        let call: ToolCall = serde_json::from_value(calls[0].clone()).unwrap();
        assert_eq!(call.status, ToolCallStatus::Pending);
        assert!(!calls[0]["title"].as_str().unwrap().is_empty());
        assert!(calls[0].get("rawInput").is_none());
        let display = json!(updates).to_string();
        for marker in [TARGET, MARKER, "awaiting_permission_approval"] {
            assert!(!display.contains(marker));
        }
    } else {
        assert_eq!(calls[0]["title"], tool);
    }
    if status == "pending" {
        assert_eq!(reply["error"]["code"], -32603);
        assert!(reply["error"]["data"]["detail"]
            .as_str()
            .unwrap()
            .contains("paused"));
        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|r| r.url.path() == "/v1/messages")
                .count(),
            1
        );
    } else {
        assert_eq!(reply["result"]["stopReason"], "end_turn");
        assert!(updates
            .iter()
            .any(|u| u["update"]["sessionUpdate"] == "agent_message_chunk"
                && u["update"]["content"]["text"] == ANSWER));
    }
}

#[tokio::test]
async fn acp_waits_for_approval_and_ignores_approval_text_in_files() {
    bamboo_infrastructure::test_support::within_secs(90, async {
        acp_call("default", "Write", "pending").await;
        acp_call("default", "Read", "completed").await;
    })
    .await;
}

#[tokio::test]
async fn acp_correlates_pre_dispatch_and_ordinary_denials() {
    bamboo_infrastructure::test_support::within_secs(90, async {
        acp_call("plan", "Write", "failed").await;
        acp_call("dont-ask", "Write", "failed").await;
    })
    .await;
}

fn pending_output(workspace: &Path, output: &Output) {
    assert!(!workspace.join(TARGET).exists());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("Write"));
    assert!(
        !stderr.contains("✔ tool done"),
        "pending tool reported success"
    );
    assert!(stderr.contains("waiting for approval"));
    assert!(!stderr.contains("awaiting_permission_approval") && !stderr.contains(MARKER));
}

#[tokio::test]
async fn text_progress_distinguishes_approval_denial_and_success() {
    for (mode, tool) in [
        ("default", "Write"),
        ("dont-ask", "Write"),
        ("default", "Read"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().canonicalize().unwrap();
        let (_server, mut command) = tool_fixture(&workspace, mode, tool, PRINT).await;
        let output = run_to_exit(&mut command).await;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!workspace.join(TARGET).exists());
        if tool == "Read" {
            assert!(stderr.contains("✔ tool done"));
            assert!(!stderr.contains("waiting for approval"));
        } else if mode == "default" {
            pending_output(&workspace, &output);
            assert!(stderr.contains("auto-denying"));
            assert!(output.status.success(), "{stderr}");
            assert!(String::from_utf8_lossy(&output.stdout).contains(ANSWER));
        } else {
            assert!(!stderr.contains("✔ tool done"));
            assert!(stderr.contains("✘ tool error"), "{stderr}");
        }
    }
}

#[tokio::test]
async fn raw_progress_keeps_the_permission_events() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().canonicalize().unwrap();
    let (_server, mut command) = tool_fixture(&workspace, "default", "Write", PRINT).await;
    let output = run_to_exit(command.arg("--stream-json")).await;
    assert!(!String::from_utf8_lossy(&output.stderr).contains("approve?"));
    let events = ndjson_events(&output);
    let find = |name: &str| events.iter().find(|e| e["type"] == name).unwrap();
    let approval = find("tool_approval_requested");
    assert!(approval["tool_call_id"].is_string());
    let done = find("tool_complete");
    assert_eq!(approval["tool_call_id"], done["tool_call_id"]);
    assert_eq!(
        approval["tool_call_id"],
        find("need_clarification")["tool_call_id"]
    );
    assert_eq!(done["result"]["display_preference"], "request_permissions");
    assert_eq!(done["result"]["success"], true);
    assert_eq!(find("result")["status"], "error");
    assert!(find("result")["error"]
        .as_str()
        .unwrap()
        .contains("paused for input or approval"));
    assert!(!workspace.join(TARGET).exists());
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn terminal_input(command: &mut Command, choice: Option<&str>) -> File {
    use std::io::Write;
    use std::os::fd::FromRawFd;
    let (mut master, terminal) = unsafe {
        let (mut input, mut tty) = (-1, -1);
        // SAFETY: openpty initializes both owned descriptors on success.
        assert_eq!(
            libc::openpty(
                &mut input,
                &mut tty,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut()
            ),
            0
        );
        (File::from_raw_fd(input), File::from_raw_fd(tty))
    };
    if let Some(answer) = choice {
        writeln!(master, "{answer}").unwrap();
    }
    command.stdin(terminal);
    master
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn terminal_approval_applies_once_or_leaves_the_write_blocked() {
    for choice in [Some("y"), Some("n"), None] {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().canonicalize().unwrap();
        let (server, mut command) = tool_fixture(&workspace, "default", "Write", PRINT).await;
        let _master = terminal_input(&mut command, choice);
        let report = workspace.join("report");
        let output = run_to_exit(
            command
                .args(["--timeout", "15", "--artifacts-dir"])
                .arg(&report),
        )
        .await;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("approve?"), "{stderr}");
        let saved: Value =
            serde_json::from_reader(File::open(report.join("run.json")).unwrap()).unwrap();
        assert_eq!(output.status.success(), choice.is_some(), "{stderr}");
        if choice == Some("y") {
            assert_eq!(
                std::fs::read_to_string(workspace.join(TARGET)).unwrap(),
                MARKER
            );
        } else {
            pending_output(&workspace, &output);
        }
        if choice.is_some() {
            assert_eq!(saved["status"], "finished");
            assert!(String::from_utf8_lossy(&output.stdout).contains(ANSWER));
        } else {
            assert_eq!(saved["status"], "timed_out");
        }
        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|r| r.url.path() == "/v1/messages")
                .count(),
            if choice.is_some() { 2 } else { 1 }
        );
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn approved_command_uses_the_invocations_protected_copy_and_command_id() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let workspace = root.join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    std::fs::write(workspace.join("source"), "fixture").unwrap();
    let (server, mut command) = tool_fixture(&root, "default", "exec_command", PRINT).await;
    let _master = terminal_input(&mut command, Some("y"));
    let output = run(command
        .env("PATH", "/bin:/usr/bin")
        .env("SHELL", "/bin/bash")
        .current_dir(&workspace)
        .arg("--workspace")
        .arg(&workspace)
        .arg("--protect-workspace-originals")
        .arg(&workspace)
        .args(["--timeout", "18"]))
    .await;
    assert!(String::from_utf8_lossy(&output.stderr).contains("approve?"));
    let requests = server.received_requests().await.unwrap();
    let resumed: Value = requests
        .iter()
        .rev()
        .find(|r| r.url.path() == "/v1/messages")
        .unwrap()
        .body_json()
        .unwrap();
    let result = resumed["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .find(|part| part["type"] == "tool_result" && part["tool_use_id"] == "toolu_fixture")
        .expect("resumed with a tool receipt");
    let receipt: Value = serde_json::from_str(result["content"].as_str().unwrap()).unwrap();
    assert_eq!(receipt["output"].as_str().unwrap().trim(), "copy-present");
    assert!(receipt["command_id"].is_number(), "{receipt}");
}
