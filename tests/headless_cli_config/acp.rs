use super::*;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{ChildStdin, ChildStdout};

#[path = "acp_isolation.rs"]
mod isolation;
#[path = "tool_status.rs"]
mod tool_status;

struct Client {
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
}

impl Client {
    async fn send(&mut self, mut frame: Value) {
        frame["jsonrpc"] = json!("2.0");
        let mut line = serde_json::to_vec(&frame).unwrap();
        line.push(b'\n');
        self.input.write_all(&line).await.unwrap();
    }

    async fn response(&mut self, id: Value) -> (Value, Vec<Value>) {
        let (frame, updates) = self.response_frame(id).await;
        assert!(
            frame.get("error").is_none(),
            "ACP error {:?}",
            frame["error"]["code"]
        );
        (frame["result"].clone(), updates)
    }

    async fn response_frame(&mut self, id: Value) -> (Value, Vec<Value>) {
        let mut updates = Vec::new();
        loop {
            let line = self.output.next_line().await.unwrap().expect("ACP reply");
            let frame: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(frame["jsonrpc"], "2.0");
            if frame["method"] == "session/update" {
                updates.push(frame["params"].clone());
                continue;
            }
            assert_eq!(frame["id"], id);
            return (frame, updates);
        }
    }

    async fn request(&mut self, id: i64, method: &str, params: Value) -> Value {
        self.send(json!({"id":id, "method":method, "params":params}))
            .await;
        self.response(json!(id)).await.0
    }

    async fn rejection(&mut self, id: i64, method: &str, params: Value) -> Value {
        self.send(json!({"id":id, "method":method, "params":params}))
            .await;
        let (frame, updates) = self.response_frame(json!(id)).await;
        assert!(updates.is_empty(), "{method}");
        assert!(frame.get("result").is_none(), "{method}");
        frame["error"].clone()
    }

    async fn prompt(&mut self, id: Value, session: &Value, text: &str) {
        self.send(json!({"id":id,"method":"session/prompt","params":{
            "sessionId":session, "prompt":[{"type":"text","text":text}]
        }}))
        .await;
    }
}

async fn start_client(
    workspace: &Path,
    server: &MockServer,
    artifacts: &Path,
) -> (tokio::process::Child, Client) {
    let mut command = bamboo(workspace);
    gateway_environment(&mut command, "anthropic", &format!("{}/v1/", server.uri()));
    connect(
        command
            .args([
                "acp",
                "--provider",
                "anthropic",
                "--model",
                MODEL,
                "--artifacts-dir",
            ])
            .arg(artifacts),
    )
    .await
}

async fn connect(command: &mut Command) -> (tokio::process::Child, Client) {
    let mut process = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut client = Client {
        input: process.stdin.take().unwrap(),
        output: BufReader::new(process.stdout.take().unwrap()).lines(),
    };
    let init = client
        .request(
            1,
            "initialize",
            json!({"protocolVersion":1,"clientCapabilities":{}}),
        )
        .await;
    assert_eq!(init["protocolVersion"], 1);
    (process, client)
}

#[tokio::test]
async fn acp_v1_distinguishes_unavailable_sessions_from_invalid_params() {
    tokio::time::timeout(Duration::from_secs(90), unavailable_sessions())
        .await
        .expect("ACP session errors over stdio");
}

async fn unavailable_sessions() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().canonicalize().unwrap();
    let artifacts = workspace.join("artifacts");
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[{"id":MODEL}]})))
        .mount(&server)
        .await;
    let params = json!({"cwd":workspace, "mcpServers":[]});

    // Even a real ID issued in the same workspace expires on disconnect.
    let (mut first, mut original) = start_client(&workspace, &server, &artifacts).await;
    let previous = original.request(2, "session/new", params.clone()).await;
    let stale = previous["sessionId"].as_str().unwrap();
    drop(original.input);
    assert!(first.wait().await.unwrap().success());

    let (mut process, mut client) = start_client(&workspace, &server, &artifacts).await;
    let live = client.request(2, "session/new", params).await;
    assert_ne!(live["sessionId"], stale);
    // Startup can create its own records. Compare the same live connection
    // immediately before and after the rejected requests.
    let store = bamboo_storage::SessionStoreV2::for_test(workspace.join("bamboo")).await;
    let snapshot = || async {
        let mut sessions = std::collections::BTreeMap::new();
        for entry in store.list_index_entries().await {
            let saved = store.expect_session(&entry.id).await;
            sessions.insert(entry.id, serde_json::to_value(saved).unwrap());
        }
        sessions
    };
    let before = snapshot().await;
    let mut id = 3;
    for handle in ["never-issued", stale] {
        for (method, params) in [
            (
                "session/prompt",
                json!({"sessionId":handle,"prompt":[{"type":"text","text":"Do not dispatch"}]}),
            ),
            (
                "session/set_config_option",
                json!({"sessionId":handle,"configId":"model","value":MODEL}),
            ),
        ] {
            let error = client.rejection(id, method, params).await;
            assert_eq!(error["code"], -32002, "{method}");
            assert_eq!(error["data"], json!({"sessionId":handle}));
            id += 1;
        }
    }
    let current = &live["sessionId"];
    for (method, params, code) in [
        (
            "session/prompt",
            json!({"sessionId":current,"prompt":[]}),
            -32602,
        ),
        (
            "session/set_config_option",
            json!({"sessionId":current,"configId":"model","value":"not-configured"}),
            -32602,
        ),
        (
            "session/prompt",
            json!({"sessionId":current,"prompt":false}),
            -32602,
        ),
        ("session/unsupported", json!({"sessionId":stale}), -32601),
    ] {
        let error = client.rejection(id, method, params).await;
        assert_eq!(error["code"], code, "{method}");
        id += 1;
    }
    assert!(
        snapshot().await == before,
        "a rejection changed session storage"
    );
    let selected = client
        .request(
            id,
            "session/set_config_option",
            json!({
                "sessionId":current,"configId":"model","value":MODEL
            }),
        )
        .await;
    assert_eq!(selected["configOptions"], live["configOptions"]);
    drop(client.input);
    assert!(process.wait().await.unwrap().success());
    assert!(client.output.next_line().await.unwrap().is_none());
    assert!(server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .all(|request| request.method == "GET" && request.url.path() == "/v1/models"));
}

#[tokio::test]
async fn acp_prompt_results_separate_session_totals_and_report_only_the_final_stop() {
    tokio::time::timeout(Duration::from_secs(90), prompt_results())
        .await
        .expect("ACP prompts must finish");
}

async fn prompt_results() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().canonicalize().unwrap();
    let server = MockServer::start().await;
    mount_anthropic_catalog(&server, "/v1").await;
    let calls = AtomicUsize::new(0);
    Mock::given(path("/v1/messages"))
        .respond_with(move |_: &wiremock::Request| {
            let reason = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                "max_tokens"
            } else {
                "end_turn"
            };
            anthropic_counted_stream(
                12,
                1,
                reason,
                json!({"type":"text","text":""}),
                json!({"type":"text_delta","text":"one"}),
            )
        })
        .expect(3)
        .mount(&server)
        .await;

    let (mut process, mut client) =
        start_client(&workspace, &server, &workspace.join("artifacts")).await;
    let params = json!({"cwd":workspace,"mcpServers":[]});
    let a = client.request(2, "session/new", params.clone()).await;
    let b = client.request(3, "session/new", params).await;
    let mut replies = Vec::new();
    for (id, session, count) in [(4, &a, 1), (5, &b, 1), (6, &a, 2)] {
        let session = &session["sessionId"];
        client
            .prompt(json!(id), session, "Write two numbers in words.")
            .await;
        let (reply, updates) = client.response(json!(id)).await;
        assert!(updates.iter().all(|entry| entry["sessionId"] == *session));
        let text: Vec<_> = updates
            .iter()
            .map(|entry| &entry["update"])
            .filter(|update| update["sessionUpdate"] == "agent_message_chunk")
            .map(|update| update["content"]["text"].as_str().unwrap())
            .collect();
        assert_eq!(text, ["one"]);
        assert_eq!(reply["usage"]["totalTokens"], 13 * count);
        assert_eq!(reply["usage"]["inputTokens"], 12 * count);
        assert_eq!(reply["usage"]["outputTokens"], count);
        replies.push(reply);
    }
    drop(client.input);
    assert!(process.wait().await.unwrap().success());
    assert!(client.output.next_line().await.unwrap().is_none());
    assert!(workspace.join("bamboo/sessions-index.sqlite3").is_file());
    assert_eq!(replies[0]["stopReason"], "max_tokens");
    for reply in &replies[1..] {
        assert_eq!(reply["stopReason"], "end_turn");
    }
    for reply in replies {
        assert_eq!(
            reply["_meta"]["bamboo/turnUsage"],
            json!({
                "totalTokens":13, "inputTokens":12, "outputTokens":1
            })
        );
    }
}

#[tokio::test]
async fn acp_v1_stdio_streams_usage_and_cancels_held_prompts() {
    tokio::time::timeout(Duration::from_secs(90), exercise_stdio())
        .await
        .expect("ACP client and local provider must finish");
}

async fn exercise_stdio() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().canonicalize().unwrap();
    let artifacts = workspace.join("artifacts");
    let file = workspace.join("fixture.txt");
    std::fs::write(&file, "Fixture content").unwrap();
    let server = MockServer::start().await;
    mount_anthropic_catalog(&server, "/v1").await;
    let (started, mut requests) = tokio::sync::mpsc::unbounded_channel();
    Mock::given(path("/v1/messages"))
        .and(body_string_contains("held ACP turn"))
        .respond_with(move |_: &wiremock::Request| {
            let _ = started.send(());
            anthropic_stream().set_delay(Duration::from_secs(120))
        })
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(path("/v1/messages"))
        .and(body_string_contains("toolu_acp_read"))
        .respond_with(anthropic_counted_stream(
            211,
            29,
            "end_turn",
            json!({"type":"text","text":""}),
            json!({"type":"text_delta","text":ANSWER}),
        ))
        .with_priority(2)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/v1/messages"))
        .respond_with(anthropic_counted_stream(
            101,
            17,
            "tool_use",
            json!({"type":"tool_use","id":"toolu_acp_read","name":"Read","input":{}}),
            json!({"type":"input_json_delta","partial_json":json!({"file_path":file}).to_string()}),
        ))
        .with_priority(3)
        .expect(1)
        .mount(&server)
        .await;

    let (mut process, mut client) = start_client(&workspace, &server, &artifacts).await;
    let params = json!({"cwd":workspace, "mcpServers":[]});
    let session = client.request(2, "session/new", params.clone()).await;
    let id = &session["sessionId"];
    assert!(id.is_string());
    assert_eq!(session["configOptions"][0]["currentValue"], MODEL);
    let selected = client
        .request(
            3,
            "session/set_config_option",
            json!({"sessionId":id,"configId":"model","value":MODEL}),
        )
        .await;
    assert_eq!(selected["configOptions"], session["configOptions"]);
    client
        .prompt(json!(4), id, "Read fixture.txt and answer.")
        .await;
    let (reply, updates) = client.response(json!(4)).await;
    assert_eq!(reply["stopReason"], "end_turn");
    assert_eq!(reply["usage"]["inputTokens"], 312);
    assert_eq!(reply["usage"]["outputTokens"], 46);
    assert_eq!(reply["usage"]["totalTokens"], 358);
    assert_eq!(reply["_meta"]["bamboo/turnUsage"], reply["usage"]);
    assert!(updates.iter().all(|entry| entry["sessionId"] == *id));
    let update = |kind| {
        &updates
            .iter()
            .find(|entry| entry["update"]["sessionUpdate"] == kind)
            .unwrap()["update"]
    };
    let tool = update("tool_call");
    let result = update("tool_call_update");
    assert!(tool["toolCallId"].is_string());
    assert_eq!(result["toolCallId"], tool["toolCallId"]);
    assert_eq!(result["status"], "completed");
    assert_eq!(update("agent_message_chunk")["content"]["text"], ANSWER);

    // Only cancel after the local provider has observed the active turn.
    for (n, request_id) in [json!(5), json!("six"), json!(7)].into_iter().enumerate() {
        let session = client
            .request(10 + n as i64, "session/new", params.clone())
            .await;
        let session_id = &session["sessionId"];
        client
            .prompt(request_id.clone(), session_id, "held ACP turn")
            .await;
        requests.recv().await.unwrap();
        match n {
            0 => {
                client
                    .send(json!({"method":"session/cancel","params":{"sessionId":session_id}}))
                    .await
            }
            1 => {
                client
                    .send(json!({"method":"$/cancel_request","params":{"requestId":request_id}}))
                    .await
            }
            _ => break,
        }
        assert_eq!(
            client.response(request_id).await.0["stopReason"],
            "cancelled"
        );
    }
    drop(client.input);
    assert!(process.wait().await.unwrap().success());

    let trace = std::fs::read_dir(artifacts)
        .unwrap()
        .map(|file| file.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "jsonl"))
        .expect("ACP diagnostic trace");
    let records: Vec<Value> = std::fs::read_to_string(trace)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let count = |stage: &str, outcome: &str| {
        records
            .iter()
            .filter(|row| row["stage"] == stage && row["outcome"] == outcome)
            .count()
    };
    assert_eq!(count("initialize", "succeeded"), 1);
    assert_eq!(count("model_selection", "succeeded"), 1);
    assert_eq!(count("prompt_admission", "succeeded"), 4);
    assert_eq!(count("prompt_execution", "succeeded"), 1);
    assert_eq!(count("prompt_execution", "cancelled"), 3);
    assert_eq!(count("connection", "succeeded"), 1);
}
