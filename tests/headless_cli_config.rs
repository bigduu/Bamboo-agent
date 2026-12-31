//! Exercise CLI setup and output against the real binary and loopback provider APIs.

use std::fs::File;
use std::path::Path;
use std::process::{Output, Stdio};
use std::time::Duration;

use bamboo_agent_core::{storage::Storage, Message, Session};
use bamboo_domain::{AgentRuntimeState, AgentStatusState};
use serde_json::{json, Value};
use tokio::process::Command;
use wiremock::matchers::{
    body_partial_json, body_string_contains, header, method, path, query_param,
};
use wiremock::{Mock, MockServer, ResponseTemplate};

const MODEL: &str = "fixture-model";
const KEY: &str = "synthetic-api-key";
const ANSWER: &str = "Fixture answer";
const REASONING: &str = "fixture private thought";
const ENCRYPTION_KEY: [u8; 32] = [0xc1; 32];
const MESSAGES_OUTPUT_LIMIT: u32 = 4096;

fn gateway_environment(command: &mut Command, provider: &str, endpoint: &str) {
    let prefix = format!("BAMBOO_{}", provider.to_ascii_uppercase());
    command
        .env(format!("{prefix}_BASE_URL"), endpoint)
        .env(format!("{prefix}_API_KEY"), KEY)
        .env(format!("{prefix}_MODEL"), MODEL);
}

fn bamboo(directory: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_bamboo"));
    command
        .current_dir(directory)
        .env_clear()
        .env("BAMBOO_PLUGIN_OFFLINE", "1")
        .env("HOME", directory)
        .env("USERPROFILE", directory)
        .env("BAMBOO_DATA_DIR", directory.join("bamboo"))
        .env("BAMBOO_JIANDU_DATA_DIR", directory.join("jiandu"))
        .env("BAMBOO_CONFIG_ENCRYPTION_KEY", hex::encode(ENCRYPTION_KEY))
        .env("RUST_LOG", "error")
        .stdin(Stdio::null())
        .kill_on_drop(true);
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        command.env("SystemRoot", root);
    }
    command
}

async fn run(command: &mut Command) -> Output {
    let output = run_to_exit(command).await;
    assert!(
        output.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

async fn run_to_exit(command: &mut Command) -> Output {
    tokio::time::timeout(Duration::from_secs(35), command.output())
        .await
        .expect("Bamboo must exit")
        .expect("launch the Bamboo binary")
}

fn assert_redacted_confirmation(output: &Output, expected: &str, secret: &str) {
    let stdout = std::str::from_utf8(&output.stdout).unwrap();
    let stderr = std::str::from_utf8(&output.stderr).unwrap();
    assert!(stdout.contains(expected), "{stdout}");
    let trimmed = secret.trim();
    let prefix: String = trimmed.chars().take(3).collect();
    let suffix: String = trimmed
        .chars()
        .rev()
        .take(2)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    for text in [trimmed, &prefix, &suffix] {
        assert!(!stdout.contains(text), "credential fragment in stdout");
        assert!(!stderr.contains(text), "credential fragment in stderr");
    }
    assert!(
        !stdout.contains(" chars)") && !stderr.contains(" chars)"),
        "credential length must not be disclosed"
    );
}

#[tokio::test]
async fn setup_confirmations_fully_redact_short_long_unicode_and_trimmed_credentials() {
    for secret in [
        "X!7",
        "Z!7-synthetic-credential-body-J!",
        "密钥甲合成凭据终末",
        " \tT!9-synthetic-credential-body-W! \n",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let output = run(bamboo(dir.path()).args([
            "init",
            "--non-interactive",
            "--provider",
            "openai",
            "--api-key",
            secret,
            "--model",
            MODEL,
        ]))
        .await;
        assert_redacted_confirmation(&output, "api_key  = [redacted] (stored encrypted)", secret);
        assert!(std::str::from_utf8(&output.stdout)
            .unwrap()
            .contains("provider = openai"));
        assert!(dir.path().join("bamboo/credentials.json").is_file());

        for key in [
            "providers.anthropic.api_key",
            "providers.bodhi.api_key",
            "provider_instances.fixture.api_key",
            "notifications.ntfy.token",
            "notifications.bark.device_key",
        ] {
            for dry_run in [true, false] {
                let dir = tempfile::tempdir().unwrap();
                let data = dir.path().join("bamboo");
                std::fs::create_dir(&data).unwrap();
                let initial = br#"{"provider_instances":{"fixture":{"provider_type":"openai","model":"fixture-model"}}}"#;
                std::fs::write(data.join("config.json"), initial).unwrap();
                let mut command = bamboo(dir.path());
                command.args(["config", "set", key, secret]);
                if dry_run {
                    command.arg("--dry-run");
                }
                let output = run(&mut command).await;
                assert_redacted_confirmation(&output, &format!("{key} = [redacted]"), secret);
                if dry_run {
                    assert_eq!(std::fs::read(data.join("config.json")).unwrap(), initial);
                    // Reading the existing legacy provider configuration uses
                    // its ordinary migration/read locks even without a write.
                    // No credential or configuration document may be created.
                    let files: std::collections::BTreeSet<_> = std::fs::read_dir(&data)
                        .unwrap()
                        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                        .collect();
                    assert_eq!(
                        files,
                        [
                            "config.json",
                            "providers.json.lock",
                            ".config-credential-migration.lock",
                        ]
                        .map(str::to_owned)
                        .into()
                    );
                    assert!(std::str::from_utf8(&output.stdout)
                        .unwrap()
                        .contains("No changes written"));
                } else {
                    assert!(data.join("credentials.json").is_file());
                    for name in ["config.json", "providers.json", "credentials.json"] {
                        if let Ok(bytes) = std::fs::read_to_string(data.join(name)) {
                            assert!(!bytes.contains(secret.trim()), "plaintext stored in {name}");
                        }
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn setup_redaction_preserves_empty_credential_rejection_and_nonsecret_feedback() {
    let dir = tempfile::tempdir().unwrap();
    for secret in ["", " \t\n"] {
        let output = run_to_exit(bamboo(dir.path()).args([
            "init",
            "--non-interactive",
            "--provider",
            "openai",
            "--api-key",
            secret,
            "--model",
            MODEL,
        ]))
        .await;
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("must not be empty"));
        for dry_run in [true, false] {
            let mut command = bamboo(dir.path());
            command.args(["config", "set", "providers.openai.api_key", secret]);
            if dry_run {
                command.arg("--dry-run");
            }
            assert!(!run_to_exit(&mut command).await.status.success());
        }
    }
    let output = run_to_exit(bamboo(dir.path()).args([
        "init",
        "--non-interactive",
        "--provider",
        "openai",
        "--model",
        MODEL,
    ]))
    .await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("--api-key is required"));
    assert!(!dir.path().join("bamboo/config.json").exists());
    let output = run(bamboo(dir.path()).args(["config", "set", "server.port", "19876"])).await;
    assert!(String::from_utf8_lossy(&output.stdout).contains("server.port = 19876"));
}

fn stream(body: String) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_raw(body, "text/event-stream")
}

fn openai_stream() -> ResponseTemplate {
    let thinking = json!({
        "choices": [{"index":0,"delta":{"reasoning_content":REASONING},"finish_reason":null}]
    });
    let answer = json!({
        "choices": [{"index":0,"delta":{"content":ANSWER},"finish_reason":"stop"}]
    });
    stream(format!(
        "data: {thinking}\n\ndata: {answer}\n\ndata: [DONE]\n\n"
    ))
}

fn anthropic_stream() -> ResponseTemplate {
    let events = [
        (
            "content_block_start",
            json!({"index":0,"content_block":{"type":"text","text":""}}),
        ),
        (
            "content_block_delta",
            json!({"index":0,"delta":{"type":"text_delta","text":ANSWER}}),
        ),
        ("content_block_stop", json!({"index":0})),
        (
            "message_delta",
            json!({"delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":4}}),
        ),
        ("message_stop", json!({})),
    ];
    stream(
        events
            .into_iter()
            .map(|(name, body)| format!("event: {name}\ndata: {body}\n\n"))
            .collect(),
    )
}

async fn mount_anthropic_catalog(server: &MockServer, base_path: &str) {
    Mock::given(method("GET"))
        .and(path(format!("{base_path}/models")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [{"id": MODEL, "max_tokens": MESSAGES_OUTPUT_LIMIT}]
        })))
        .expect(1..)
        .mount(server)
        .await;
}

fn ndjson_events(output: &Output) -> Vec<Value> {
    let events: Vec<Value> = std::str::from_utf8(&output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "result")
            .count(),
        1,
        "stdout: {:?}, stderr: {}",
        events,
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(events.last().unwrap()["type"], "result");
    events
}

fn single_json_result(output: &Output) -> Value {
    let result: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
        panic!(
            "expected one JSON object: {error}\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    });
    assert_eq!(result["type"], "result");
    result
}

fn machine_result(output: &Output, output_flag: &str) -> (Value, Option<Vec<Value>>) {
    if output_flag == "--json" {
        return (single_json_result(output), None);
    }
    let mut events = ndjson_events(output);
    let result = events.pop().unwrap();
    (result, Some(events))
}

fn terminal_usage(input: u64, output: u64) -> Value {
    json!({"input_tokens": input, "output_tokens": output, "total_tokens": input + output})
}

fn anthropic_counted_stream(
    input: u64,
    output: u64,
    reason: &str,
    block: Value,
    delta: Value,
) -> ResponseTemplate {
    stream(anthropic_counted_body(input, output, reason, block, delta))
}

fn anthropic_counted_body(
    input: u64,
    output: u64,
    reason: &str,
    block: Value,
    delta: Value,
) -> String {
    let events = [
        (
            "message_start",
            json!({"message":{
                "id":"msg_fixture","type":"message","role":"assistant","model":MODEL,"content":[],
                "usage":{"input_tokens":input,"output_tokens":0,
                    "cache_creation_input_tokens":0,"cache_read_input_tokens":0}
            }}),
        ),
        (
            "content_block_start",
            json!({"index":0,"content_block":block}),
        ),
        ("content_block_delta", json!({"index":0,"delta":delta})),
        ("content_block_stop", json!({"index":0})),
        (
            "message_delta",
            json!({"delta":{"stop_reason":reason},"usage":{"output_tokens":output}}),
        ),
        ("message_stop", json!({})),
    ];
    events
        .into_iter()
        .map(|(name, data)| format!("event: {name}\ndata: {data}\n\n"))
        .collect()
}

#[tokio::test]
async fn headless_result_distinguishes_truncated_text_and_counts_only_this_prompts_tools() {
    for flag in ["--json", "--stream-json"] {
        let dir = tempfile::tempdir().unwrap();
        let server = MockServer::start().await;
        let file = dir.path().join("example.txt");
        std::fs::write(&file, "tool result from the first round").unwrap();
        let endpoint = format!("{}/v1/", server.uri());
        let text = "I will call the tool now.";
        let call = json!({"tool_calls":[{
            "index":0, "id":"read-once", "type":"function",
            "function":{"name":"Read","arguments":json!({"file_path":file}).to_string()}
        }]});
        for (delta, reason) in [
            (call, "tool_calls"),
            (json!({"content":text}), "length"),
            (json!({"content":text}), "stop"),
        ] {
            let chunk = json!({"choices":[{"index":0,"delta":delta,"finish_reason":null}]});
            let end = json!({"choices":[{"index":0,"delta":{},"finish_reason":reason}]});
            Mock::given(path("/v1/chat/completions"))
                .and(method("POST"))
                .respond_with(stream(format!(
                    "data: {chunk}\n\ndata: {end}\n\ndata: [DONE]\n\n"
                )))
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
        }
        let launch = || {
            let mut command = bamboo(dir.path());
            gateway_environment(&mut command, "openai", &endpoint);
            command.args(["--provider", "openai", "--timeout", "20", flag]);
            command
        };
        let (cut, _) = machine_result(&run(launch().args(["-p", "Read the fixture"])).await, flag);
        let requests = server.received_requests().await.unwrap();
        assert!(
            requests
                .iter()
                .any(|r| String::from_utf8_lossy(&r.body)
                    .contains("tool result from the first round"))
        );
        assert_eq!(cut["status"], "finished");
        assert_eq!(cut["result"], text);
        assert_eq!(cut["finish_reason"], "length");
        assert_eq!(cut["truncated"], true);
        assert_eq!(cut["tool_call_count"], 1);
        assert_eq!(cut["pending_tool_calls"], 0);
        assert_eq!(cut["final_round_tool_call_count"], 0);

        let id = cut["session_id"].as_str().unwrap();
        let (done, _) = machine_result(
            &run(launch().args(["-s", id, "-p", "Answer again"])).await,
            flag,
        );
        assert_eq!(done["status"], "finished");
        assert_eq!(done["result"], text);
        assert_eq!(done["finish_reason"], "stop");
        assert_eq!(done["truncated"], false);
        assert_eq!(done["tool_call_count"], 0);
        assert_eq!(done["pending_tool_calls"], 0);
        assert_eq!(done["final_round_tool_call_count"], 0);
    }
}

#[tokio::test]
async fn headless_resume_checkpoints_each_activated_turn_once_through_the_root_inbox() {
    let dir = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let endpoint = format!("{}/v1/", server.uri());
    let data = dir.path().join("bamboo");
    std::fs::create_dir(&data).unwrap();
    let alternate = "alternate-fixture";
    std::fs::write(
        data.join("config.json"),
        json!({
            "memory": {"auto_dream_enabled": false},
            "default_provider_instance": "openai",
            "provider_instances": {"openai": {
                "provider_type": "openai", "api_key_from_env": true,
                "base_url": endpoint, "model": MODEL, "runtime_models": [MODEL, alternate]
            }},
        })
        .to_string(),
    )
    .unwrap();
    Mock::given(path("/v1/chat/completions"))
        .and(method("POST"))
        .respond_with(openai_stream())
        .mount(&server)
        .await;
    let launch = || {
        let mut command = bamboo(dir.path());
        gateway_environment(&mut command, "openai", &endpoint);
        command
            .env("BAMBOO_PROVIDER", "openai")
            .args(["--timeout", "20"]);
        command
    };
    let prompts = [
        "First fixture turn",
        "Second fixture turn",
        "Third fixture turn",
    ];
    let first = single_json_result(&run(launch().args(["-p", prompts[0], "--json"])).await);
    let id = first["session_id"].as_str().unwrap();
    let store = bamboo_storage::SessionStoreV2::for_test(data).await;
    let before = store.expect_session(id).await;
    assert!(store.root_actor_input_required(&before).await.unwrap());
    // Invalid flags must leave no queued work or settings for the next process.
    for flag in ["--skill-mode", "--reasoning-effort"] {
        let rejected = run_to_exit(launch().args([
            "-p",
            "Rejected fixture turn",
            "-s",
            id,
            "--json",
            flag,
            "bad_value",
            "--model",
            alternate,
            "--permission-mode",
            "auto",
        ]))
        .await;
        assert!(!rejected.status.success());
        let error = single_json_result(&rejected);
        assert!(error["error"]
            .as_str()
            .unwrap()
            .contains(&format!("invalid {flag}")));
    }
    let unchanged = store.expect_session(id).await;
    assert_eq!(unchanged.model_ref, before.model_ref);
    assert_eq!(
        unchanged
            .agent_runtime_state
            .as_ref()
            .unwrap()
            .effective_permission_mode(),
        before
            .agent_runtime_state
            .as_ref()
            .unwrap()
            .effective_permission_mode()
    );
    let second =
        single_json_result(&run(launch().args(["-p", prompts[1], "-s", id, "--json"])).await);
    let third = run(launch().args([
        "-p",
        prompts[2],
        "-s",
        id,
        "--stream-json",
        "--provider",
        "openai",
        "--model",
        alternate,
        "--permission-mode",
        "auto",
    ]))
    .await;
    let events = ndjson_events(&third);
    assert_eq!(events[0]["resumed"], true);
    for result in [&first, &second, events.last().unwrap()] {
        assert_eq!(result["session_id"], id);
        assert_eq!(result["status"], "finished");
        assert_eq!(result["result"], ANSWER);
    }

    let requests = server.received_requests().await.unwrap();
    let turns = requests
        .iter()
        .filter(|r| r.url.path() == "/v1/chat/completions")
        .map(|r| r.body_json::<Value>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(turns.len(), 3);
    for (index, turn) in turns.iter().enumerate() {
        assert_eq!(turn["model"], if index == 2 { alternate } else { MODEL });
        let history = turn["messages"].to_string();
        assert!(!history.contains("Rejected fixture turn"));
        for prompt in &prompts[..=index] {
            assert_eq!(history.matches(prompt).count(), 1, "turn {index}: {prompt}");
        }
        assert_eq!(history.matches(ANSWER).count(), index);
    }
    let saved = store.expect_session(id).await;
    assert_eq!(saved.model, alternate);
    assert_eq!(
        saved
            .agent_runtime_state
            .as_ref()
            .unwrap()
            .effective_permission_mode(),
        bamboo_domain::SessionPermissionMode::Auto
    );
    let inbox = saved.session_inbox_admission().unwrap();
    for prompt in &prompts[1..] {
        let mut messages = saved.messages.iter().filter(|m| m.content == *prompt);
        let message = messages.next().expect("resumed user turn");
        assert!(messages.next().is_none());
        assert!(inbox.receipt_for(&message.id).is_some());
    }
}

#[tokio::test]
async fn headless_stream_result_reports_usage_on_success_and_output_limit_after_resume() {
    check_headless_result_usage("--stream-json").await;
}

#[tokio::test]
async fn headless_json_reports_one_result_with_usage_on_success_and_runtime_error() {
    check_headless_result_usage("--json").await;
}

async fn check_headless_result_usage(output_flag: &str) {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("bamboo");
    std::fs::create_dir(&data).unwrap();
    std::fs::write(
        data.join("config.json"),
        r#"{"memory":{"auto_dream_enabled":false}}"#,
    )
    .unwrap();
    let server = MockServer::start().await;
    mount_anthropic_catalog(&server, "/initial/v1").await;
    mount_anthropic_catalog(&server, "/resume/v1").await;
    let file = dir.path().join("fixture.txt");
    std::fs::write(&file, "Fixture content").unwrap();
    let tool_input = json!({"file_path": file}).to_string();
    Mock::given(path("/initial/v1/messages"))
        .respond_with(anthropic_counted_stream(
            101,
            17,
            "tool_use",
            json!({"type":"tool_use","id":"toolu_fixture_read","name":"Read","input":{}}),
            json!({"type":"input_json_delta","partial_json":tool_input}),
        ))
        .with_priority(2)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/initial/v1/messages"))
        .and(body_string_contains("toolu_fixture_read"))
        .respond_with(anthropic_counted_stream(
            211,
            29,
            "end_turn",
            json!({"type":"text","text":""}),
            json!({"type":"text_delta","text":ANSWER}),
        ))
        .with_priority(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/resume/v1/messages"))
        .respond_with(anthropic_counted_stream(
            43,
            13,
            "max_tokens",
            json!({"type":"thinking","thinking":"","signature":""}),
            json!({"type":"thinking_delta","thinking":REASONING}),
        ))
        .expect(1..)
        .mount(&server)
        .await;

    let mut initial = bamboo(dir.path());
    gateway_environment(
        &mut initial,
        "anthropic",
        &format!("{}/initial/v1/", server.uri()),
    );
    let prompt = dir.path().join("prompt.txt");
    std::fs::write(&prompt, "Read fixture.txt and answer.\n").unwrap();
    let output = run(initial
        .args([
            "-p",
            "-",
            output_flag,
            "--provider",
            "anthropic",
            "--permission-mode",
            "auto",
            "--timeout",
            "15",
        ])
        .stdin(File::open(&prompt).unwrap()))
    .await;
    let (result, events) = machine_result(&output, output_flag);
    if let Some(events) = events {
        assert_eq!(events[0]["type"], "session_started");
        assert_eq!(events[0]["session_id"], result["session_id"]);
        assert!(events.iter().any(|event| event["type"] == "tool_complete"));
    }
    assert!(result["session_id"].as_str().is_some());
    assert_eq!(result["status"], "finished");
    assert_eq!(result["result"], ANSWER);
    assert!(result["error"].is_null());
    assert_eq!(result["usage"], terminal_usage(312, 46));
    assert_eq!(result["finish_reason"], "end_turn");
    assert_eq!(result["truncated"], false);
    assert_eq!(result["tool_call_count"], 1);
    assert_eq!(result["pending_tool_calls"], 0);

    // A saved legacy session can have usage from a previous turn without an
    // Actor activation. Its counters must not carry into the next execution.
    let session_id = uuid::Uuid::new_v4().to_string();
    let mut session = Session::new(&session_id, MODEL);
    session.title_generated = true;
    session.add_message(Message::user("Previous prompt"));
    session.add_message(Message::assistant("Previous answer", None));
    let mut previous = AgentRuntimeState::new(&session_id);
    previous.status = AgentStatusState::Completed;
    previous.round.last_round_id = Some("previous-round".into());
    previous.round.total_prompt_tokens = 312;
    previous.round.total_completion_tokens = 46;
    session.agent_runtime_state = Some(previous);
    bamboo_storage::SessionStoreV2::for_test(data)
        .await
        .save_session(&session)
        .await
        .unwrap();

    let mut resume = bamboo(dir.path());
    gateway_environment(
        &mut resume,
        "anthropic",
        &format!("{}/resume/v1/", server.uri()),
    );
    let output = run_to_exit(resume.args([
        "-p",
        "Continue with a new answer.",
        "-s",
        &session_id,
        output_flag,
        "--provider",
        "anthropic",
        "--timeout",
        "15",
    ]))
    .await;
    assert_eq!(output.status.code(), Some(1));
    let (result, events) = machine_result(&output, output_flag);
    if let Some(events) = events {
        assert_eq!(events[0]["type"], "session_started", "{events:#?}");
        assert_eq!(events[0]["resumed"], true);
        assert_eq!(events[0]["session_id"], result["session_id"]);
    }
    assert_eq!(result["session_id"], session_id);
    assert_eq!(result["status"], "error");
    assert_eq!(result["finish_reason"], "max_tokens");
    assert_eq!(result["truncated"], true);
    assert_eq!(result["tool_call_count"], 0);
    assert!(result["error"]
        .as_str()
        .unwrap()
        .contains("output token limit"));
    let attempts = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|request| request.url.path() == "/resume/v1/messages")
        .count() as u64;
    assert!(attempts > 0);
    assert_eq!(
        result["usage"],
        terminal_usage(43 * attempts, 13 * attempts)
    );
}

#[tokio::test]
async fn headless_machine_startup_errors_emit_one_result_without_a_session() {
    let dir = tempfile::tempdir().unwrap();
    for (args, error_text, exit_code) in [
        (
            ["-p", "prompt", "--timeout", "0"].as_slice(),
            "invalid --timeout",
            1,
        ),
        (["-p", "-"].as_slice(), "empty prompt on stdin", 1),
        (
            ["-p", "prompt", "--log-level", "bogus"].as_slice(),
            "invalid --log-level",
            2,
        ),
    ] {
        for output_flag in ["--stream-json", "--json"] {
            let output = run_to_exit(bamboo(dir.path()).arg(output_flag).args(args)).await;
            assert_eq!(output.status.code(), Some(exit_code));
            let result = single_json_result(&output);
            assert_eq!(result["status"], "error");
            assert_eq!(result["termination"], "error");
            assert!(result["session_id"].is_null());
            assert!(result["result"].is_null());
            assert!(result["error"].as_str().unwrap().contains(error_text));
            assert_eq!(result["usage"], terminal_usage(0, 0));
            for field in [
                "finish_reason",
                "truncated",
                "tool_call_count",
                "pending_tool_calls",
                "failed_tool_calls",
                "run_id",
                "final_round_tool_call_count",
            ] {
                assert_eq!(result.get(field), Some(&Value::Null));
            }
            assert!(String::from_utf8_lossy(&output.stderr).contains(error_text));
        }
    }
}

#[tokio::test]
async fn headless_machine_execute_rejection_returns_the_session_result() {
    let dir = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&server)
        .await;
    let data = dir.path().join("bamboo");
    std::fs::create_dir(&data).unwrap();
    std::fs::write(
        data.join("config.json"),
        json!({
            "default_provider_instance": "fixture",
            "provider_instances": {"fixture": {
                "provider_type": "anthropic",
                "api_key": KEY,
                "base_url": format!("{}/v1/", server.uri()),
            }},
        })
        .to_string(),
    )
    .unwrap();
    for output_flag in ["--stream-json", "--json"] {
        let output = run_to_exit(bamboo(dir.path()).args(["-p", "prompt", output_flag])).await;
        assert_eq!(output.status.code(), Some(1));
        let (result, events) = machine_result(&output, output_flag);
        if let Some(events) = events {
            assert_eq!(events.len(), 1);
            assert_eq!(events[0]["type"], "session_started");
            assert_eq!(events[0]["session_id"], result["session_id"]);
        }
        assert!(result["session_id"].as_str().is_some());
        assert_eq!(result["status"], "error");
        assert!(result["error"]
            .as_str()
            .unwrap()
            .starts_with("execute rejected: HTTP 400"));
        assert_eq!(result["termination"], "error");
        assert_eq!(result.get("run_id"), Some(&Value::Null));
        assert_eq!(result["usage"], terminal_usage(0, 0));
    }
}

#[tokio::test]
async fn headless_json_requires_a_prompt_and_rejects_conflicting_flags() {
    let dir = tempfile::tempdir().unwrap();
    let output = run_to_exit(bamboo(dir.path()).arg("--json")).await;
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("--prompt"));

    for (flag, diagnostic_flag) in [
        ("--stream-json", "--stream-json"),
        ("--raw", "--stream-json"),
        ("--echo", "--echo"),
    ] {
        let output = run_to_exit(bamboo(dir.path()).args(["-p", "prompt", "--json", flag])).await;
        assert_eq!(output.status.code(), Some(2));
        assert!(output.stdout.is_empty());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("--json") && stderr.contains(diagnostic_flag),
            "{stderr}"
        );
    }

    let output = run_to_exit(bamboo(dir.path()).args(["-p", "prompt", "--json", "config"])).await;
    assert_eq!(output.status.code(), Some(2));
    let result = single_json_result(&output);
    assert_eq!(result["status"], "error");
    assert_eq!(result["error"], "--json requires a headless -p run");
    assert!(result["session_id"].is_null());
    assert_eq!(result["usage"], terminal_usage(0, 0));
}

#[tokio::test]
async fn headless_configures_each_supported_protocol_from_environment_alone() {
    struct Gateway {
        provider: &'static str,
        base_path: &'static str,
        request: Mock,
    }
    let gateways = [
        Gateway {
            provider: "openai",
            base_path: "/gateway/v1",
            request: Mock::given(path("/gateway/v1/chat/completions"))
                .and(header("authorization", format!("Bearer {KEY}").as_str()))
                .and(body_partial_json(json!({"model": MODEL})))
                .respond_with(openai_stream()),
        },
        Gateway {
            provider: "anthropic",
            base_path: "/gateway/v1",
            request: Mock::given(path("/gateway/v1/messages"))
                .and(header("x-api-key", KEY))
                .and(body_partial_json(json!({
                    "model": MODEL, "max_tokens": MESSAGES_OUTPUT_LIMIT
                })))
                .respond_with(anthropic_stream()),
        },
        Gateway {
            provider: "gemini",
            base_path: "/gateway/v1beta",
            request: Mock::given(path(format!("/gateway/v1beta/models/{MODEL}:streamGenerateContent")))
                .and(query_param("alt", "sse"))
                .and(header("x-goog-api-key", KEY))
                .respond_with(stream(format!(
                    "data: {}\n\n",
                    json!({"candidates":[{"content":{"parts":[{"text":ANSWER}]},"finishReason":"STOP"}]})
                ))),
        },
    ];

    for gateway in gateways {
        let dir = tempfile::tempdir().unwrap();
        let server = MockServer::start().await;
        if gateway.provider == "anthropic" {
            mount_anthropic_catalog(&server, gateway.base_path).await;
        }
        gateway.request.expect(1..).mount(&server).await;
        let endpoint = format!("{}{}/", server.uri(), gateway.base_path);
        let prompt = dir.path().join("prompt.txt");
        std::fs::write(&prompt, "Give a concise answer.\n").unwrap();
        let mut command = bamboo(dir.path());
        gateway_environment(&mut command, gateway.provider, &endpoint);
        command
            .args(["-p", "-", "--timeout", "15"])
            .stdin(File::open(&prompt).unwrap());
        if gateway.provider == "gemini" {
            command.env("BAMBOO_PROVIDER", "gemini");
        } else {
            command.args(["--provider", gateway.provider]);
        }
        assert!(!dir.path().join("bamboo/config.json").exists());
        let output = run(&mut command).await;
        assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), ANSWER);
        if gateway.provider == "openai" {
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(stderr.contains("[thinking: "), "{stderr}");
            assert!(!stderr.contains(REASONING), "{stderr}");
            let output = run(command
                .arg("--stream-json")
                .stdin(File::open(&prompt).unwrap()))
            .await;
            let events: Vec<Value> = String::from_utf8(output.stdout)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(events[0]["type"], "session_started");
            assert!(events.iter().any(|event| {
                event["type"] == "reasoning_token" && event["content"] == REASONING
            }));
            assert_eq!(events.last().unwrap()["result"], ANSWER);
            assert!(!String::from_utf8_lossy(&output.stderr).contains("[thinking: "));
        }
        let saved =
            bamboo_config::Config::from_data_dir_without_env(Some(dir.path().join("bamboo")));
        assert!(saved.provider_instances.values().all(|instance| {
            instance.base_url.is_none() && instance.model.is_none() && instance.api_key.is_empty()
        }));
        assert!(!saved
            .to_compatibility_value()
            .unwrap()
            .to_string()
            .contains("/gateway/"));
    }
}

#[tokio::test]
async fn doctor_accepts_runtime_credentials_and_model_without_a_config_file() {
    let dir = tempfile::tempdir().unwrap();
    let mut command = bamboo(dir.path());
    gateway_environment(&mut command, "gemini", "http://127.0.0.1:1/v1beta");
    let output = run(command
        .env("BAMBOO_PROVIDER", "gemini")
        .env("BAMBOO_PORT", "0")
        .arg("doctor"))
    .await;
    assert!(String::from_utf8_lossy(&output.stdout).contains("default model = fixture-model"));
}

#[tokio::test]
async fn invalid_env_endpoint_is_redacted_and_prevents_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(openai_stream())
        .expect(0)
        .mount(&server)
        .await;
    let data = dir.path().join("bamboo");
    std::fs::create_dir(&data).unwrap();
    std::fs::write(
        data.join("config.json"),
        json!({
            "default_provider_instance": "openai",
            "provider_instances": {"openai": {
                "provider_type": "openai", "api_key_from_env": true,
                "base_url": server.uri(), "model": MODEL,
            }},
        })
        .to_string(),
    )
    .unwrap();
    let secret = "fixture-url-secret";
    let endpoint = format!("http://gateway-user:{secret}@127.0.0.1:1/v1");
    let mut inspect = bamboo(dir.path());
    gateway_environment(&mut inspect, "openai", &endpoint);
    let output = run(inspect.arg("config")).await;
    assert!(!String::from_utf8_lossy(&output.stdout).contains(secret));
    assert!(!String::from_utf8_lossy(&output.stderr).contains(secret));

    let mut command = bamboo(dir.path());
    gateway_environment(&mut command, "openai", &endpoint);
    let output = run_to_exit(command.env("RUST_LOG", "warn").args([
        "-p",
        "Give a concise answer.",
        "--provider",
        "openai",
        "--timeout",
        "15",
    ]))
    .await;
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("BAMBOO_OPENAI_BASE_URL"));
    assert!(!stderr.contains(secret));
    assert!(!String::from_utf8_lossy(&output.stdout).contains(secret));
}

#[tokio::test]
async fn fresh_openai_init_uses_astra_responses_across_a_tool_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let endpoint = format!("{}/v1", server.uri());
    let init = [
        "init",
        "--non-interactive",
        "--provider",
        "openai",
        "--api-key",
        KEY,
    ];
    let custom = run_to_exit(
        bamboo(dir.path())
            .args(init)
            .args(["--base-url", &endpoint]),
    )
    .await;
    assert!(!custom.status.success());
    assert!(String::from_utf8_lossy(&custom.stderr).contains("--model"));

    run(bamboo(dir.path()).args(init)).await;
    // Redirect the saved account to a loopback server without supplying a model.
    run(bamboo(dir.path())
        .args(init)
        .args(["--force", "--base-url", &endpoint]))
    .await;
    let file = dir.path().join("fixture.txt");
    std::fs::write(&file, "Astra fixture content").unwrap();
    let call = json!({"type":"response.completed","response":{"id":"resp_read","output":[{
        "type":"function_call", "id":"fc_read", "call_id":"call_read", "name":"Read",
        "arguments":json!({"file_path":file}).to_string()
    }]}});
    let request = || {
        Mock::given(method("POST"))
            .and(path("/v1/responses"))
            .and(body_partial_json(
                json!({"model":"gpt-6.3-astra", "stream":true, "store":false}),
            ))
    };
    request()
        .respond_with(stream(format!(
            "event: response.completed\ndata: {call}\n\n"
        )))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    let delta = json!({"type":"response.output_text.delta","delta":ANSWER});
    let done = json!({"type":"response.completed","response":{"id":"resp_fixture"}});
    request()
        .and(body_string_contains("function_call_output"))
        .and(body_string_contains("call_read"))
        .and(body_string_contains("Astra fixture content"))
        .respond_with(stream(format!(
            "event: response.output_text.delta\ndata: {delta}\n\nevent: response.completed\ndata: {done}\n\n"
        )))
        .expect(1)
        .mount(&server)
        .await;
    let output = run(bamboo(dir.path()).args([
        "-p",
        "Read fixture.txt and answer.",
        "--permission-mode",
        "auto",
        "--timeout",
        "15",
    ]))
    .await;
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), ANSWER);
    let requests = server.received_requests().await.unwrap();
    assert!(requests
        .iter()
        .filter(|r| r.method == "POST")
        .all(|r| r.url.path() == "/v1/responses"));
}

#[tokio::test]
async fn init_saves_an_endpoint_and_model_for_the_next_headless_run() {
    let _key = bamboo_config::encryption::set_test_encryption_key(ENCRYPTION_KEY);
    let dir = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let endpoint = format!("{}/custom/v1", server.uri());
    Mock::given(method("POST"))
        .and(path("/custom/v1/chat/completions"))
        .and(header("authorization", format!("Bearer {KEY}").as_str()))
        .and(body_partial_json(json!({"model": MODEL})))
        .respond_with(openai_stream())
        .expect(1..)
        .mount(&server)
        .await;
    run(bamboo(dir.path())
        .env("BAMBOO_OPENAI_MODEL", "runtime-override")
        .env("BAMBOO_OPENAI_BASE_URL", "http://127.0.0.1:1")
        .args([
            "init",
            "--non-interactive",
            "--provider",
            "openai",
            "--api-key",
            KEY,
            "--base-url",
            &endpoint,
            "--model",
            MODEL,
        ]))
    .await;
    let output =
        run(bamboo(dir.path()).args(["-p", "Give a concise answer.", "--timeout", "15"])).await;
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), ANSWER);
    let data_dir = dir.path().join("bamboo");
    let prior = bamboo_config::Config::from_data_dir_without_env(Some(data_dir.clone()));
    let reference = prior.provider_instances["openai"]
        .credential_ref
        .as_ref()
        .unwrap();
    let store = bamboo_config::CredentialStore::open(&data_dir);
    store.clear(reference, store.revision().unwrap()).unwrap();
    assert!(!store.status(reference).unwrap().configured);
    let updated = format!("{}/updated/v1", server.uri());
    Mock::given(method("POST"))
        .and(path("/updated/v1/chat/completions"))
        .and(header("authorization", format!("Bearer {KEY}").as_str()))
        .and(body_partial_json(json!({"model": "updated-model"})))
        .respond_with(openai_stream())
        .expect(1..)
        .mount(&server)
        .await;
    run(bamboo(dir.path()).args([
        "init",
        "--non-interactive",
        "--force",
        "--provider",
        "openai",
        "--api-key",
        KEY,
        "--base-url",
        &updated,
        "--model",
        "updated-model",
    ]))
    .await;
    let output =
        run(bamboo(dir.path()).args(["-p", "Give a concise answer.", "--timeout", "15"])).await;
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), ANSWER);
    let saved = bamboo_config::Config::from_data_dir_without_env(Some(data_dir));
    let instance = &saved.provider_instances["openai"];
    assert_eq!(instance.base_url.as_deref(), Some(updated.as_str()));
    assert_eq!(instance.model.as_deref(), Some("updated-model"));
    assert!(instance.credential_ref.is_some());
    assert_eq!(instance.api_key, KEY);
    assert!(!saved
        .to_compatibility_value()
        .unwrap()
        .to_string()
        .contains(KEY));
}

#[tokio::test]
async fn a_saved_bodhi_gateway_can_be_selected_by_instance_and_model() {
    let dir = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/proxy/openai/v1/chat/completions"))
        .and(header("authorization", format!("Bearer {KEY}").as_str()))
        .and(body_partial_json(json!({"model": MODEL})))
        .respond_with(openai_stream())
        .expect(1..)
        .mount(&server)
        .await;
    let data = dir.path().join("bamboo");
    std::fs::create_dir(&data).unwrap();
    std::fs::write(
        data.join("config.json"),
        json!({
            "default_provider_instance":"relay",
            "provider_instances":{"relay":{
                "provider_type":"bodhi","base_url":server.uri(),"target_provider":"openai",
                "api_key":KEY,"model":"saved-default","runtime_models":["saved-default",MODEL],
            }},
        })
        .to_string(),
    )
    .unwrap();
    let output = run(bamboo(dir.path()).args([
        "-p",
        "Give a concise answer.",
        "--model",
        "relay:fixture-model",
        "--timeout",
        "15",
    ]))
    .await;
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), ANSWER);
}

#[tokio::test]
async fn init_keeps_all_accounts_in_a_legacy_hybrid_config() {
    let _key = bamboo_config::encryption::set_test_encryption_key(ENCRYPTION_KEY);
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("bamboo");
    std::fs::create_dir(&data_dir).unwrap();
    std::fs::write(
        data_dir.join("config.json"),
        json!({
            "provider": "openai",
            "providers": {
                "openai": {"api_key": "fixture-openai", "model": "previous-openai", "base_url": "http://127.0.0.1:1/openai"},
                "anthropic": {"api_key": "fixture-anthropic", "model": "previous-anthropic"},
            },
            "provider_instances": {
                "work": {"provider_type": "openai", "api_key": "fixture-work", "model": "previous-work"},
            },
        }).to_string(),
    ).unwrap();
    run(bamboo(dir.path()).args([
        "init",
        "--non-interactive",
        "--provider",
        "gemini",
        "--api-key",
        KEY,
        "--model",
        MODEL,
    ]))
    .await;
    let saved = bamboo_config::Config::from_data_dir_without_env(Some(data_dir));
    assert_eq!(saved.effective_default_provider(), "gemini");
    for (id, model, key) in [
        ("openai", "previous-openai", "fixture-openai"),
        ("anthropic", "previous-anthropic", "fixture-anthropic"),
        ("work", "previous-work", "fixture-work"),
        ("gemini", MODEL, KEY),
    ] {
        let account = &saved.provider_instances[id];
        assert_eq!(account.model.as_deref(), Some(model), "{id}");
        assert_eq!(account.api_key, key, "{id}");
        assert!(account.credential_ref.is_some(), "{id}");
    }
    assert_eq!(
        saved.provider_instances["openai"].base_url.as_deref(),
        Some("http://127.0.0.1:1/openai"),
    );
}

#[path = "headless_cli_config/acp.rs"]
mod acp;

#[path = "headless_cli_config/session_output.rs"]
mod session_output;

#[path = "headless_cli_config/startup.rs"]
mod startup;

#[path = "headless_cli_config/stdout.rs"]
mod stdout;

#[path = "headless_cli_config/turn.rs"]
mod turn;

#[path = "headless_cli_config/respond.rs"]
mod respond;

#[path = "headless_cli_config/submission.rs"]
mod submission;

#[path = "headless_cli_config/stop.rs"]
mod stop;
