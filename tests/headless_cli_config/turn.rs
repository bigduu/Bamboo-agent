//! Compare terminal results across separate invocations sharing one saved Root.
use super::*;

const FLAGS: [&str; 2] = ["--json", "--stream-json"];

fn launch(workspace: &Path, server: &MockServer, prompt: &str) -> Command {
    let mut command = bamboo(workspace);
    gateway_environment(&mut command, "anthropic", &format!("{}/v1/", server.uri()));
    command.args([
        "-p",
        prompt,
        "--provider",
        "anthropic",
        "--model",
        MODEL,
        "--timeout",
        "20",
    ]);
    command
}

async fn sequence(responses: impl IntoIterator<Item = ResponseTemplate>) -> MockServer {
    let server = MockServer::start().await;
    mount_anthropic_catalog(&server, "/v1").await;
    for response in responses {
        Mock::given(path("/v1/messages"))
            .and(method("POST"))
            .respond_with(response)
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
    }
    server
}

fn call(id: &str, tool: &str, input: Value) -> ResponseTemplate {
    anthropic_counted_stream(
        12,
        4,
        "tool_use",
        json!({"type":"tool_use","id":id,"name":tool,"input":{}}),
        json!({"type":"input_json_delta","partial_json":input.to_string()}),
    )
}

fn check_run(result: &Value, events: Option<&[Value]>, dir: &Path, status: &str) {
    let report: Value = serde_json::from_reader(File::open(dir.join("run.json")).unwrap()).unwrap();
    assert_eq!(report["status"], status);
    assert_eq!(result["termination"], status, "{result}");
    assert_eq!(result["run_id"], report["run_id"]);
    assert!(result["run_id"].is_string());
    if let Some(events) = events {
        let start = events
            .iter()
            .find(|e| e["type"] == "execution_started")
            .unwrap();
        assert_eq!(result["run_id"], start["run_id"]);
    }
}

#[tokio::test]
async fn pre_token_failure_does_not_repeat_a_saved_answer() {
    for flag in ["--json", "--stream-json", ""] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let failure = json!({
            "type": "error",
            "error": {"type":"authentication_error", "message":"timed out"}
        });
        let server = sequence([
            anthropic_stream(),
            ResponseTemplate::new(401).set_body_json(failure),
            anthropic_stream(),
        ])
        .await;
        let first = single_json_result(&run(launch(root, &server, "first").arg("--json")).await);
        let id = first["session_id"].as_str().unwrap();
        assert_eq!(first["result"], ANSWER);
        let report = root.join("failure");
        let mut next = launch(root, &server, "second");
        next.args(["-s", id, "--artifacts-dir"]).arg(&report);
        if !flag.is_empty() {
            next.arg(flag);
        }
        let failed = run_to_exit(&mut next).await;
        assert_eq!(failed.status.code(), Some(1));
        let third = single_json_result(
            &run(launch(root, &server, "third").args(["-s", id, "--json"])).await,
        );
        assert_eq!(third["result"], ANSWER);
        let requests = server.received_requests().await.unwrap();
        let history = requests
            .iter()
            .rfind(|r| r.url.path() == "/v1/messages")
            .unwrap()
            .body_json::<Value>()
            .unwrap();
        assert!(history["messages"].to_string().contains(ANSWER));
        assert!(
            !String::from_utf8_lossy(&failed.stdout).contains(ANSWER),
            "{flag}: {}",
            String::from_utf8_lossy(&failed.stdout)
        );
        if !flag.is_empty() {
            let (result, events) = machine_result(&failed, flag);
            assert_eq!(result["status"], "error");
            assert!(result["error"].is_string());
            assert_eq!(result.get("result"), Some(&Value::Null));
            assert_ne!(result["run_id"], first["run_id"]);
            check_run(&result, events.as_deref(), &report, "error");
        }
    }
}

#[tokio::test]
async fn same_answer_distinguishes_denied_write_from_success() {
    for flag in FLAGS {
        for (mode, failed) in [("dont-ask", 1), ("default", 0)] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().canonicalize().unwrap();
            let file = root.join("only-in-fixture.txt");
            let server = sequence([
                call(
                    "write-fixture",
                    "Write",
                    json!({"file_path":file,"content":"synthetic"}),
                ),
                anthropic_stream(),
                anthropic_stream(),
            ])
            .await;
            let output = run(launch(&root, &server, "Write the fixture").args([
                "--permission-mode",
                mode,
                flag,
            ]))
            .await;
            let (reply, events) = machine_result(&output, flag);
            assert_eq!(file.exists(), failed == 0);
            assert_eq!(reply["result"], ANSWER);
            assert_eq!(reply["tool_call_count"], 1);
            assert_eq!(reply["pending_tool_calls"], 0);
            assert_eq!(reply["failed_tool_calls"], failed, "{reply}");
            assert_eq!(reply["termination"], "finished");
            assert!(reply["run_id"].is_string());
            if let Some(events) = events {
                assert_eq!(
                    events.iter().filter(|e| e["type"] == "tool_error").count(),
                    failed
                );
            }
            let id = reply["session_id"].as_str().unwrap();
            let (next, _) = machine_result(
                &run(launch(&root, &server, "Next").args(["-s", id, flag])).await,
                flag,
            );
            assert_eq!(next["failed_tool_calls"], 0);
            assert_eq!(next["tool_call_count"], 0);
            assert_ne!(next["run_id"], reply["run_id"]);
        }
    }
}

#[tokio::test]
async fn tool_recovery_preserves_failure_count_and_successful_termination() {
    for flag in FLAGS {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let file = root.join("available.txt");
        std::fs::write(&file, "ok").unwrap();
        let server = sequence([
            call(
                "missing",
                "Read",
                json!({"file_path":root.join("missing.txt")}),
            ),
            call("retry", "Read", json!({"file_path":file})),
            anthropic_stream(),
        ])
        .await;
        let report = root.join("success");
        let output = run(launch(&root, &server, "Read the fixture")
            .args([flag, "--artifacts-dir"])
            .arg(&report))
        .await;
        let (reply, events) = machine_result(&output, flag);
        assert_eq!(reply["status"], "finished");
        assert_eq!(reply["tool_call_count"], 2);
        assert_eq!(reply["pending_tool_calls"], 0);
        assert_eq!(reply["failed_tool_calls"], 1, "{reply}");
        check_run(&reply, events.as_deref(), &report, "finished");
    }
}

#[tokio::test]
async fn saved_approval_blocks_new_prompts_before_any_mutation() {
    for flag in FLAGS {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let file = root.join("pending.txt");
        let data = root.join("bamboo");
        std::fs::create_dir(&data).unwrap();
        std::fs::write(data.join("permissions.json"),
            json!({"enabled":true,"whitelist":[],"ask_rules":["Write"],"session_grant_duration_secs":1800}).to_string()).unwrap();
        let server = sequence([call(
            "ask-write",
            "Write",
            json!({"file_path":file,"content":"synthetic"}),
        )])
        .await;
        Mock::given(path("/v1/messages"))
            .respond_with(anthropic_stream())
            .with_priority(8)
            .mount(&server)
            .await;
        let report = root.join("ask");
        let first = run_to_exit(
            launch(&root, &server, "Ask before writing")
                .args([flag, "--permission-mode", "default", "--artifacts-dir"])
                .arg(&report),
        )
        .await;
        assert_eq!(first.status.code(), Some(1));
        let (paused, events) = machine_result(&first, flag);
        let id = paused["session_id"].as_str().unwrap();
        use bamboo_domain::{SessionInboxLimits, SessionInboxPort};
        let store = bamboo_storage::SessionStoreV2::shared_for_test(data).await;
        let inbox =
            bamboo_storage::FileSessionInbox::new(store.clone(), SessionInboxLimits::default());
        let checkpoint = inbox.inspect(id).await.unwrap();
        let before = store.expect_session(id).await;
        assert!(before.pending_question.is_some());
        let second_report = root.join("blocked");
        let second = run_to_exit(
            launch(&root, &server, "Unrelated new input")
                .args([
                    "-s",
                    id,
                    flag,
                    "--permission-mode",
                    "auto",
                    "--artifacts-dir",
                ])
                .arg(&second_report),
        )
        .await;
        assert_eq!(second.status.code(), Some(1));
        let (blocked, later) = machine_result(&second, flag);
        assert!(!file.exists());
        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|r| r.url.path() == "/v1/messages")
                .count(),
            1,
            "{blocked}"
        );
        assert_eq!(blocked["session_id"], id);
        assert_eq!(blocked["termination"], "paused");
        assert_eq!(blocked.get("run_id"), Some(&Value::Null));
        assert_eq!(blocked.get("result"), Some(&Value::Null));
        assert_eq!(blocked["usage"], terminal_usage(0, 0));
        assert!(later.is_none_or(|events| events.is_empty()));
        let saved: Value =
            serde_json::from_reader(File::open(second_report.join("run.json")).unwrap()).unwrap();
        assert_eq!(saved["status"], "paused");
        assert!(saved["run_id"].is_null());
        assert!(!second_report.join("trajectory.json").exists());
        let unchanged = inbox.inspect(id).await.unwrap();
        assert_eq!(unchanged.generation, checkpoint.generation);
        assert_eq!(unchanged.pending, checkpoint.pending);
        let after = store.expect_session(id).await;
        assert_eq!(before.pending_question, after.pending_question);
        assert_eq!(
            before.runtime_permission_mode(),
            after.runtime_permission_mode()
        );
        assert_eq!(before.messages.len(), after.messages.len());
        assert_eq!(paused["tool_call_count"], 1);
        assert_eq!(paused["pending_tool_calls"], 1);
        assert_eq!(paused["failed_tool_calls"], 0);
        check_run(&paused, events.as_deref(), &report, "paused");
    }
}

// A real open stream makes the interruption independent of provider errors.
#[cfg(unix)]
#[tokio::test]
async fn cancelled_turn_preserves_current_partial_reply() {
    interrupted("--stream-json", "cancelled", "--timeout").await;
}

#[tokio::test]
async fn deadline_preserves_current_partial_reply() {
    interrupted("--json", "timed_out", "--timeout").await;
}

#[tokio::test]
async fn command_deadline_preserves_current_partial_reply() {
    interrupted("--stream-json", "timed_out", "--deadline").await;
}

async fn interrupted(flag: &str, status: &str, clock: &str) {
    use actix_web::{web, App, HttpResponse, HttpServer};
    use futures::StreamExt;
    #[cfg(unix)]
    use tokio::io::{AsyncBufReadExt, BufReader};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let report = root.join("interrupted");
    let initial = sequence([anthropic_stream()]).await;
    let first = single_json_result(&run(launch(root, &initial, "first").arg("--json")).await);
    drop(initial);
    let id = first["session_id"].as_str().unwrap();

    let server = HttpServer::new(|| {
        App::new()
            .route(
                "/v1/models",
                web::get().to(|| async {
                    web::Json(json!({"data":[{"id":MODEL,"max_tokens":MESSAGES_OUTPUT_LIMIT}]}))
                }),
            )
            .route(
                "/v1/messages",
                web::post().to(|| async {
                    let body = anthropic_counted_body(
                        12,
                        1,
                        "end_turn",
                        json!({"type":"text","text":""}),
                        json!({"type":"text_delta","text":"current partial"}),
                    );
                    let (prefix, _) = body.split_once("event: message_delta").unwrap();
                    let chunk =
                        Ok::<_, std::io::Error>(web::Bytes::copy_from_slice(prefix.as_bytes()));
                    HttpResponse::Ok()
                        .content_type("text/event-stream")
                        .streaming(futures::stream::iter([chunk]).chain(futures::stream::pending()))
                }),
            )
    })
    .workers(1)
    .disable_signals()
    .bind(("127.0.0.1", 0))
    .unwrap();
    let endpoint = format!("http://{}/v1/", server.addrs()[0]);
    let server = server.run();
    let handle = server.handle();
    let task = tokio::spawn(server);
    let mut command = bamboo(root);
    gateway_environment(&mut command, "anthropic", &endpoint);
    command
        .args([
            "-p",
            "continue",
            "-s",
            id,
            "--provider",
            "anthropic",
            "--model",
            MODEL,
            flag,
            "--artifacts-dir",
        ])
        .arg(&report);
    let seconds = if clock == "--deadline" { "12" } else { "5" };
    #[cfg(unix)]
    let output = if status == "cancelled" {
        let mut child = command
            .args(["--timeout", "25"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(35), async {
            let mut reader = BufReader::new(child.stdout.take().unwrap());
            let mut line = String::new();
            let mut stdout = Vec::new();
            while reader.read_line(&mut line).await.unwrap() != 0 {
                let event: Value = serde_json::from_str(&line).unwrap();
                stdout.extend_from_slice(line.as_bytes());
                line.clear();
                if event["type"] == "token" && event["content"] == "current partial" {
                    let pid = child.id().unwrap().to_string();
                    assert!(Command::new("kill")
                        .args(["-INT", &pid])
                        .status()
                        .await
                        .unwrap()
                        .success());
                }
            }
            let mut output = child.wait_with_output().await.unwrap();
            output.stdout = stdout;
            output
        })
        .await
        .unwrap()
    } else {
        run_to_exit(command.args([clock, seconds])).await
    };
    #[cfg(not(unix))]
    let output = run_to_exit(command.args([clock, seconds])).await;
    assert_eq!(output.status.code(), Some(1));
    let (reply, events) = machine_result(&output, flag);
    assert_eq!(reply["result"], "current partial", "{reply}");
    handle.stop(false).await;
    task.await.unwrap().unwrap();
    check_run(&reply, events.as_deref(), &report, status);
}
