use super::*;

fn assert_startup_error(output: &Output, flag: &str, message: &str) {
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(message),
        "{output:?}"
    );
    if flag.is_empty() {
        assert!(output.stdout.is_empty());
    } else {
        // No session_started event, including in streaming mode.
        let result = single_json_result(output);
        assert_eq!(result["status"], "error");
        assert_eq!(result.get("session_id"), Some(&Value::Null));
        assert_eq!(result.get("result"), Some(&Value::Null));
        assert_eq!(result["usage"], terminal_usage(0, 0));
        assert!(result["error"].as_str().unwrap().contains(message));
    }
}

#[tokio::test]
async fn blank_prompts_never_reach_the_provider_or_a_saved_session() {
    let dir = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    mount_anthropic_catalog(&server, "/v1").await;
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(anthropic_stream())
        .mount(&server)
        .await;
    let launch = || {
        let mut command = bamboo(dir.path());
        gateway_environment(&mut command, "anthropic", &format!("{}/v1", server.uri()));
        command.args(["-m", "anthropic:fixture-model", "--timeout", "15"]);
        command
    };

    let input = dir.path().join("stdin.txt");
    let text = "  first line\n\tsecond line  ";
    for prompt in [text, "-"] {
        let mut command = launch();
        if prompt == "-" {
            std::fs::write(&input, text).unwrap();
            command.stdin(File::open(&input).unwrap());
        }
        let output = run(command.args(["-p", prompt, "--json", "--permission-mode", "auto"])).await;
        let result = single_json_result(&output);
        assert_eq!(result["result"], ANSWER);
        let id = result["session_id"].as_str().unwrap();
        let store = bamboo_storage::SessionStoreV2::for_test(dir.path().join("bamboo")).await;
        let saved = store.expect_session(id).await;
        let expected = if prompt == "-" { text.trim() } else { text };
        assert!(saved.messages.iter().any(|m| m.content == expected));
    }

    let store = bamboo_storage::SessionStoreV2::for_test(dir.path().join("bamboo")).await;
    let sessions = store.list_index_entries().await;
    let id = &sessions[0].id;
    let before = store.expect_session(id).await;
    let requests = server.received_requests().await.unwrap().len();
    std::fs::write(&input, " \t\n").unwrap();
    for flag in ["--json", "--stream-json", ""] {
        for prompt in ["", " \t", "-"] {
            let mut command = launch();
            if !flag.is_empty() {
                command.arg(flag);
            }
            if prompt == "-" {
                command.stdin(File::open(&input).unwrap());
            } else if !prompt.is_empty() {
                command.args(["-s", id]);
            }
            let output = run_to_exit(command.args(["-p", prompt])).await;
            assert_startup_error(&output, flag, "empty prompt");
        }
    }
    assert_eq!(server.received_requests().await.unwrap().len(), requests);
    let store = bamboo_storage::SessionStoreV2::for_test(dir.path().join("bamboo")).await;
    assert_eq!(store.list_index_entries().await.len(), sessions.len());
    let after = store.expect_session(id).await;
    assert_eq!(
        serde_json::to_value(after).unwrap(),
        serde_json::to_value(before).unwrap()
    );
}

#[tokio::test]
async fn missing_default_provider_fails_before_session_setup() {
    for flag in ["--json", "--stream-json", ""] {
        let dir = tempfile::tempdir().unwrap();
        let artifacts = dir.path().join("artifacts");
        let mut command = bamboo(dir.path());
        if !flag.is_empty() {
            command.arg(flag);
        }
        let output = run_to_exit(
            command
                .args(["-p", "test", "--timeout", "6", "--artifacts-dir"])
                .arg(&artifacts),
        )
        .await;
        assert_startup_error(&output, flag, "bamboo init");
        let report: Value =
            serde_json::from_slice(&std::fs::read(artifacts.join("run.json")).unwrap()).unwrap();
        assert_eq!(report["failure"]["kind"], "model_resolution_error");
        assert!(report["session_id"].is_null());
        assert!(report["run_id"].is_null());
        assert!(report["first_model_activity"].is_null());
        let store = bamboo_storage::SessionStoreV2::for_test(dir.path().join("bamboo")).await;
        assert!(store.list_index_entries().await.is_empty());
    }
}

#[tokio::test]
async fn permission_help_matches_validation_and_explains_saved_pauses() {
    let dir = tempfile::tempdir().unwrap();
    let output = run(bamboo(dir.path()).arg("--help")).await;
    let help = String::from_utf8(output.stdout)
        .unwrap()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let bad =
        run_to_exit(bamboo(dir.path()).args(["-p", "test", "--permission-mode", "bad", "--json"]))
            .await;
    let modes = "default | plan | accept-edits | dont-ask | bypass | auto";
    assert_startup_error(&bad, "--json", modes);
    assert!(help.contains(modes), "{help}");
    for phrase in [
        "Forced approvals can still prompt in dont-ask and bypass modes",
        "terminal",
        "non-TTY",
        "session_id",
        "run paused for input or approval in the saved session",
    ] {
        assert!(help.contains(phrase), "{phrase}");
    }
    assert!(!help.contains("stalls at the first"));
    assert!(!help.contains("Use `bypass` to let"));
}

fn deadline_command(root: &Path, server: &MockServer, prompt: &str, flag: &str) -> Command {
    let mut command = bamboo(root);
    gateway_environment(&mut command, "anthropic", &format!("{}/v1", server.uri()));
    command.args(["-p", prompt, "-m", "anthropic:fixture-model", flag]);
    command
}

async fn assert_deadline_before_inference(command: &mut Command, server: &MockServer) {
    let output = tokio::time::timeout(
        Duration::from_secs(15),
        command.args(["--deadline", "1"]).output(),
    )
    .await
    .expect("the command must exit without the writer closing")
    .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let result = single_json_result(&output);
    assert_eq!(result["status"], "error");
    assert_eq!(result["termination"], "timed_out");
    assert!(result["error"].as_str().unwrap().contains("deadline"));
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn command_deadline_includes_stdin_without_eof() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let (reader, mut writer) = std::io::pipe().unwrap();
    writeln!(writer, "a complete line").unwrap();
    let mut command = deadline_command(dir.path(), &server, "-", "--json");
    assert_deadline_before_inference(command.stdin(reader), &server).await;
    drop(writer);
}

#[cfg(unix)]
#[tokio::test]
async fn command_deadline_includes_blocked_host_startup() {
    let dir = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    // Force a synchronous configuration read to wait indefinitely, even
    // when every network dependency and local cache would otherwise be fast.
    let data = dir.path().join("bamboo");
    std::fs::create_dir(&data).unwrap();
    let fifo = data.join("config.json");
    assert!(Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .await
        .unwrap()
        .success());
    let writer = File::options().read(true).write(true).open(fifo).unwrap();
    let mut command = deadline_command(dir.path(), &server, "hello", "--stream-json");
    assert_deadline_before_inference(&mut command, &server).await;
    drop(writer);
}

#[tokio::test]
async fn command_deadline_accepts_stdin_with_eof() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    mount_anthropic_catalog(&server, "/v1").await;
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(anthropic_stream())
        .expect(1..)
        .mount(&server)
        .await;
    let (reader, mut writer) = std::io::pipe().unwrap();
    writeln!(writer, "hello").unwrap();
    drop(writer);
    let mut command = deadline_command(dir.path(), &server, "-", "--json");
    let output = run(command.stdin(reader).args(["--deadline", "25"])).await;
    let result = single_json_result(&output);
    assert_eq!(result["termination"], "finished");
    assert_eq!(result["result"], ANSWER);
}
