#[path = "headless_stream_disconnect/protocol_resets.rs"]
mod protocol_resets;

use super::*;
use bamboo_llm::providers::openai::OpenAIProvider;
use bamboo_tools::tools::exec_command::ExecCommandScope;
use std::time::Duration;

const PRIVATE: &str = "discarded-private-fragment";
const LOST: &str = "gateway: connection lost mid-reply (unexpected EOF)";

fn sse(frames: &[serde_json::Value]) -> ResponseTemplate {
    let body = frames
        .iter()
        .map(|frame| match frame["type"].as_str() {
            Some(event) => format!("event: {event}\ndata: {frame}\n\n"),
            None => format!("data: {frame}\n\n"),
        })
        .collect::<String>();
    ResponseTemplate::new(200)
        .insert_header("content-type", "text/event-stream")
        .set_body_string(body)
}

fn delta(fields: serde_json::Value) -> serde_json::Value {
    serde_json::json!({"choices":[{"index":0,"delta":fields}]})
}

fn lost() -> serde_json::Value {
    serde_json::json!({"error":{"message":LOST}})
}

fn client(server: &MockServer) -> Arc<OpenAIProvider> {
    Arc::new(
        OpenAIProvider::new("synthetic-key")
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap()),
    )
}

#[tokio::test]
async fn replacement_503_cannot_restart_http_or_outer_retries() {
    use bamboo_llm::retry::UpstreamRetry;
    use serde_json::json;
    for policy in [UpstreamRetry::Bounded, UpstreamRetry::UntilCancelled] {
        let server = MockServer::start().await;
        let count = AtomicUsize::new(0);
        Mock::given(method("POST"))
            .respond_with(move |_: &wiremock::Request| match count.fetch_add(1, Ordering::SeqCst) {
                0 => sse(&[delta(json!({"reasoning_content":PRIVATE})), lost()]),
                1 => ResponseTemplate::new(503).insert_header("Retry-After", "0"),
                _ => sse(&[json!({"choices":[{"index":0,"delta":{"content":"unexpected third send"},"finish_reason":"stop"}]})]),
            })
            .mount(&server).await;
        let (_temp, agent, storage) = build_direct_execute_agent(client(&server), None, None).await;
        let mut session = Session::new("failed-replacement", "test-model");
        session.add_message(Message::user("only one input"));
        storage.save_session(&session).await.unwrap();
        let (tx, _rx) = mpsc::channel(256);
        let scope = Arc::new(ExecCommandScope::headless(&session.id));
        let (log, capture) = capture_child_log();
        let result = bamboo_infrastructure::test_support::within_secs(
            10,
            scope.scope(agent.execute_with_upstream_retry(
                &mut session,
                direct_request(tx, CancellationToken::new()),
                policy,
            )),
        )
        .await;
        drop(capture);
        retry_summary(&std::fs::read_to_string(log.path()).unwrap(), 1, 0, 1);
        assert_eq!(generation_requests(&server).await.len(), 2, "{policy:?}");
        assert!(
            matches!(result, Err(AgentError::LLMNonRetryable(_))),
            "{result:?}"
        );
        let saved = storage.expect_session(&session.id).await;
        assert!(!serde_json::to_string(&saved.messages)
            .unwrap()
            .contains(PRIVATE));
    }
}

struct OneDrop(AtomicUsize, ResponseTemplate);
impl Respond for OneDrop {
    fn respond(&self, _: &wiremock::Request) -> ResponseTemplate {
        use serde_json::json;
        match self.0.fetch_add(1, Ordering::SeqCst) {
            0 => sse(&[
                json!({"choices":[{"index":0, "finish_reason":"tool_calls","delta":{
                    "tool_calls":[{"id":"mid-loop-call","type":"function","index":0,"function":{"name":"Read","arguments":"{}"}}]
                }}]}),
            ]),
            1 => self.1.clone(),
            _ => sse(&[
                json!({"choices":[{"index":0,"delta":{"content":"recovered"},"finish_reason":"stop"}]}),
            ]),
        }
    }
}

#[tokio::test]
async fn resumes_only_inference_and_preserves_completed_tool_once() {
    use serde_json::json;
    let interrupted = sse(&[
        delta(json!({"role":"assistant","content":"","tool_calls":[]})),
        delta(json!({"reasoning_content":PRIVATE})),
        json!({"choices":[],"usage":{"prompt_tokens":57,"completion_tokens":7}}),
        json!({"error":{"type":"upstream_error","message":LOST,"status":502}}),
    ]);
    assert_one_retry(interrupted, true, 1).await;
}

#[tokio::test]
async fn ordinary_chat_retries_disconnect_before_first_delta() {
    assert_one_retry(sse(&[lost()]), false, 0).await;
}

const RESET: &str = "mux: connection lost mid-reply (read tcp 127.0.0.1:51284->192.0.2.1:443: read: connection reset by peer)";
const READ_TIMEOUT: &str =
    "mux: connection lost mid-reply (read tcp 127.0.0.1:54321->192.0.2.1:443: operation timed out)";

#[tokio::test]
async fn ordinary_chat_retries_tcp_read_failures_before_first_delta() {
    for message in [
        RESET,
        READ_TIMEOUT,
        "connection lost mid-reply (read tcp [::1]:54321->[2001:db8::1]:443: operation timed out)",
    ] {
        let frame = serde_json::json!({"error":{"message":message,"type":"upstream_error"}});
        assert_one_retry(sse(&[frame]), false, 0).await;
    }
}

#[tokio::test]
async fn ordinary_chat_retries_unexecuted_tool_fragments_with_or_without_reasoning() {
    use serde_json::json;
    for reasoning in [true, false] {
        let mut frames = Vec::new();
        if reasoning {
            frames.push(delta(json!({"reasoning_content":PRIVATE})));
        }
        frames.extend([
            delta(
                json!({"tool_calls":[{"index":0,"id":"discarded-call","type":"function",
                "function":{"name":"Read","arguments":"{"}}]}),
            ),
            delta(json!({"tool_calls":[{"index":0,"function":{"arguments":"\"file_path\":"}}]})),
            json!({"error":{"message":"mux: connection lost mid-reply (unexpected EOF)"}}),
        ]);
        assert_one_retry(sse(&frames), false, usize::from(reasoning)).await;
    }
}

async fn assert_one_retry(interrupted: ResponseTemplate, headless: bool, expected_pulses: usize) {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(OneDrop(AtomicUsize::new(0), interrupted))
        .mount(&server)
        .await;
    let tools = Arc::new(CountingTool(AtomicUsize::new(0)));
    let (_temp, agent, storage) =
        build_direct_execute_agent(client(&server), None, Some(tools.clone())).await;
    let mut session = Session::new("stream-resume", "test-model");
    session.add_message(Message::user("one original input"));
    storage.save_session(&session).await.unwrap();
    let (tx, mut rx) = mpsc::channel(256);
    let scope = headless.then(|| Arc::new(ExecCommandScope::headless(&session.id)));
    let (log, capture) = capture_child_log();
    let execute = agent.execute(&mut session, direct_request(tx, CancellationToken::new()));
    bamboo_infrastructure::test_support::within_secs(10, async {
        match scope {
            Some(scope) => scope.scope(execute).await,
            None => execute.await,
        }
    })
    .await
    .unwrap();
    drop(capture);
    retry_summary(&std::fs::read_to_string(log.path()).unwrap(), 1, 1, 0);
    let requests = generation_requests(&server).await;
    assert_eq!(requests.len(), 3);
    assert_eq!(tools.0.load(Ordering::SeqCst), 1);
    for request in &requests[1..] {
        let body = String::from_utf8_lossy(&request.body);
        assert_eq!(body.matches("one original input").count(), 1);
        assert_eq!(body.matches("mid-loop tool result").count(), 1);
        assert!(!body.contains(PRIVATE));
        assert!(!body.contains("discarded-call"));
    }
    let mut pulses = 0;
    let mut answer = String::new();
    while let Ok(event) = rx.try_recv() {
        if let AgentEvent::Token { content } = &event {
            answer.push_str(content);
        }
        if let AgentEvent::ReasoningToken { content } = &event {
            assert!(content.is_empty());
            pulses += 1;
        }
        assert!(!matches!(
            event,
            AgentEvent::VisibleMessageDiscard { .. } | AgentEvent::Error { .. }
        ));
    }
    assert_eq!(pulses, expected_pulses);
    assert_eq!(answer, "recovered");
    let saved = storage.expect_session(&session.id).await;
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|m| m.content == "one original input")
            .count(),
        1
    );
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|m| m.tool_call_id.as_deref() == Some("mid-loop-call"))
            .count(),
        1
    );
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|m| m.content == "recovered")
            .count(),
        1
    );
    let history = serde_json::to_string(&saved.messages).unwrap();
    assert!(!history.contains(PRIVATE));
    assert!(!history.contains("discarded-call"));
}

#[tokio::test]
async fn rejects_visible_text_unsafe_frames_other_owners_and_spent_retries() {
    use serde_json::json;
    for (case, expected) in [
        ("text", 1),
        ("chat_text", 1),
        ("answer_auth", 1),
        ("answer_conflict", 1),
        ("answer_unrelated", 1),
        ("timeout_after_text", 1),
        ("timeout_twice", 2),
        ("timeout_bad_peer", 1),
        ("timeout_wrong_operation", 1),
        ("tool", 2),
        ("legacy", 1),
        ("invalid_type", 1),
        ("invalid_code", 1),
        ("invalid_prefix", 1),
        ("typed_conflict", 1),
        ("typed_unrelated", 1),
        ("unknown_type", 1),
        ("extra_choice", 1),
        ("metadata", 1),
        ("other", 1),
        ("unrelated", 1),
        ("deadline", 1),
        ("tokens", 1),
        ("connector", 2),
        ("twice", 2),
    ] {
        let server = MockServer::start().await;
        let mut frames = vec![delta(json!({"reasoning_content":PRIVATE}))];
        let visible = matches!(
            case,
            "text"
                | "chat_text"
                | "timeout_after_text"
                | "answer_auth"
                | "answer_conflict"
                | "answer_unrelated"
        );
        match case {
            "metadata" => frames.push(delta(json!({"reasoning_signature":"opaque"}))),
            "extra_choice" => frames.push(json!({"choices":[
                {"index":0,"delta":{}},
                {"index":1,"delta":{"content":"second"}}
            ]})),
            _ if visible => frames.push(delta(json!({"content":"visible partial"}))),
            "tool" => frames.push(delta(json!({"tool_calls":[{"index":0,"id":"partial","type":"function","function":{"name":"Read","arguments":"{"}}]}))),
            "legacy" => frames.push(delta(json!({"function_call":{"name":"Read","arguments":"{}"}}))),
            _ => {}
        }
        frames.push(match case {
            "timeout_after_text" | "timeout_twice" => json!({"error":{"message":READ_TIMEOUT}}),
            "timeout_bad_peer" => json!({"error":{"message":READ_TIMEOUT.replace("192.0.2.1:443","unknown")}}),
            "timeout_wrong_operation" => json!({"error":{"message":READ_TIMEOUT.replace("read tcp","write tcp")}}),
            "typed_conflict" | "answer_conflict" => json!({"error":{"message":LOST,"type":"upstream_error","code":"invalid_request_error"}}),
            "typed_unrelated" => json!({"error":{"message":format!("Request included {LOST}"),"type":"upstream_error"}}),
            "unknown_type" => json!({"error":{"message":LOST,"type":"unknown_private_value"}}),
            "unrelated" | "answer_unrelated" => {
                json!({"error":{"message":format!("invalid_request_error: input contains {LOST}")}})
            }
            "invalid_type" => json!({"error":{"message":LOST,"type":"invalid_request_error"}}),
            "invalid_code" | "answer_auth" => json!({"error":{"message":LOST,"code":"authentication_error"}}),
            "invalid_prefix" => {
                json!({"error":{"message":"auth: connection lost mid-reply (unexpected EOF)"}})
            }
            _ => lost(),
        });
        let first = std::sync::atomic::AtomicBool::new(case == "connector");
        Mock::given(method("POST"))
            .respond_with(move |_: &wiremock::Request| {
                if first.swap(false, Ordering::SeqCst) {
                    ResponseTemplate::new(503).insert_header("Retry-After", "0")
                } else {
                    sse(&frames)
                }
            })
            .mount(&server)
            .await;
        let tools = Arc::new(CountingTool(AtomicUsize::new(0)));
        let (_temp, agent, storage) =
            build_direct_execute_agent(client(&server), None, Some(tools.clone())).await;
        let mut session = Session::new(case, "test-model");
        session.add_message(Message::user("only one input"));
        storage.save_session(&session).await.unwrap();
        let (tx, _rx) = mpsc::channel(256);
        let owner = if case == "other" {
            "another-session"
        } else {
            &session.id
        };
        let scope = Arc::new(ExecCommandScope::headless(owner));
        let deadline = (case == "deadline")
            .then(|| crate::runtime::config::RunDeadline::new(Duration::from_millis(100)));
        let mut request = direct_request(tx, CancellationToken::new());
        if case == "tokens" {
            request.run_budget = Some(bamboo_config::RunBudgetConfig {
                max_total_tokens: Some(1),
                ..Default::default()
            });
        }
        let logs = (visible || case == "connector").then(capture_child_log);
        let execute = agent.execute_with_inputs_and_upstream_retry(
            &mut session,
            request,
            None,
            bamboo_llm::retry::UpstreamRetry::Bounded,
            deadline,
        );
        let result = if matches!(case, "chat_text" | "timeout_after_text") {
            execute.await
        } else {
            scope.scope(execute).await
        };
        if let Some((log, capture)) = logs {
            drop(capture);
            let log = std::fs::read_to_string(log.path()).unwrap();
            if case == "connector" {
                // A 503 retry reached 200 headers, then the body failed.
                retry_summary(&log, 1, 0, 0);
            } else {
                let mut denials = log.lines().filter_map(|line| {
                    line.split_once("headless_stream_disconnect: denied ")
                        .map(|(_, fields)| fields)
                });
                let denial = denials.next();
                if matches!(case, "text" | "chat_text" | "timeout_after_text") {
                    let budget = denial
                        .and_then(|fields| {
                            fields.strip_prefix(
                                "reason=answer managed_requests=1 connector_remaining_ms=",
                            )
                        })
                        .and_then(|ms| ms.parse::<u64>().ok());
                    assert!(
                        budget.is_some_and(|ms| Duration::from_millis(ms)
                            <= bamboo_llm::retry::initial_request_limits().total_budget),
                        "{case}: {denial:?}"
                    );
                } else {
                    assert!(denial.is_none(), "{case}: {denial:?}");
                }
                assert!(denials.next().is_none(), "{case}");
            }
        }
        assert!(result.is_err(), "{case}");
        assert_eq!(generation_requests(&server).await.len(), expected, "{case}");
        assert_eq!(tools.0.load(Ordering::SeqCst), 0);
        let saved = storage.expect_session(&session.id).await;
        if !matches!(case, "deadline" | "tokens") {
            let interrupted = saved
                .messages
                .iter()
                .filter(|m| {
                    m.metadata
                        .as_ref()
                        .is_some_and(|v| v["interrupted"] == true)
                })
                .collect::<Vec<_>>();
            assert_eq!(interrupted.len(), 1, "{case}");
            assert!(interrupted[0].tool_calls.is_none());
            if visible {
                assert_eq!(interrupted[0].content, "visible partial", "{case}");
            }
        }
    }
}

#[tokio::test]
async fn keepalive_only_chat_uses_one_reserved_send_without_replaying_the_turn() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider = Arc::new(
        OpenAIProvider::new("synthetic-key")
            .with_base_url(format!("http://{}", listener.local_addr().unwrap()))
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap()),
    );
    let mut config = bamboo_llm::Config::default();
    config.stream_timeout.first_semantic_timeout_secs = 1;
    let (_temp, agent, storage) =
        build_direct_execute_agent_with_config(provider, None, None, config).await;
    let mut session = Session::new("private-watchdog", "test-model");
    session.add_message(Message::user("one original input"));
    storage.save_session(&session).await.unwrap();
    let scope = Arc::new(ExecCommandScope::headless(&session.id));
    let (tx, _rx) = mpsc::channel(128);
    let serve = async {
        let mut posts = 0;
        while posts < 2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buf = [0; 4096];
            loop {
                let n = socket.read(&mut buf).await.unwrap();
                assert!(n > 0);
                request.extend_from_slice(&buf[..n]);
                if let Some(i) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&request[..i]).to_ascii_lowercase();
                    if head.starts_with("get ") {
                        break;
                    }
                    let size: usize = head
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length:"))
                        .unwrap()
                        .trim()
                        .parse()
                        .unwrap();
                    if request.len() >= i + 4 + size {
                        break;
                    }
                }
            }
            if request.starts_with(b"GET ") {
                socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"data\":[]}").await.unwrap();
                continue;
            }
            posts += 1;
            let request = String::from_utf8_lossy(&request);
            assert_eq!(request.matches("one original input").count(), 1);
            assert_eq!(request.contains("Host inference recovery"), posts == 2);
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n").await.unwrap();
            if posts == 1 {
                // No EOF. Only the first semantic watchdog can release this stream.
                loop {
                    tokio::select! {
                        n = socket.read(&mut buf) => if n.unwrap_or_default() == 0 { break; },
                        _ = tokio::time::sleep(Duration::from_millis(50)) => {
                            if socket.write_all(b": ping\n\n").await.is_err() { break; }
                        }
                    }
                }
            } else {
                socket.write_all(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"recovered once\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n").await.unwrap();
            }
        }
    };
    let execute = scope.scope(agent.execute_with_inputs_and_upstream_retry(
        &mut session,
        direct_request(tx, CancellationToken::new()),
        None,
        bamboo_llm::retry::UpstreamRetry::Bounded,
        Some(crate::runtime::config::RunDeadline::new(
            Duration::from_secs(60),
        )),
    ));
    let (result, ()) = bamboo_infrastructure::test_support::within_secs(15, async {
        tokio::join!(execute, serve)
    })
    .await;
    result.unwrap();
    let saved = storage.expect_session(&session.id).await;
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|m| m.content == "recovered once")
            .count(),
        1
    );
    assert!(!saved
        .messages
        .iter()
        .any(|m| m.content.contains("Host inference recovery")));
}

#[tokio::test]
async fn headless_alternative_observation_preserves_exact_streamed_and_stored_answer() {
    use bamboo_agent_core::{workspace_state, Tool, ToolCtx};
    use bamboo_tools::tools::{exec_command::OutputRecovery, ExecCommandTool};
    use serde_json::json;

    const ANSWER: &str = r#"{"status":"incomplete"}"#;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(sse(&[
            delta(json!({"content":ANSWER})),
            json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}),
        ]))
        .mount(&server)
        .await;
    let (_temp, agent, storage) = build_direct_execute_agent(client(&server), None, None).await;
    let mut session = Session::new("pending-condition", "test-model");
    let workspace = tempfile::tempdir().unwrap();
    let vault = tempfile::tempdir().unwrap();
    let root = workspace.path().canonicalize().unwrap();
    workspace_state::publish_resolved_workspace(&session.id, root.clone());
    std::fs::write(root.join("source.txt"), "partial").unwrap();
    session.add_message(Message::user("Check whether the source is complete."));
    storage.save_session(&session).await.unwrap();
    let scope = Arc::new(ExecCommandScope::headless(&session.id));
    scope.enable_output_recovery(
        OutputRecovery::begin(
            &vault.path().canonicalize().unwrap(),
            std::slice::from_ref(&root),
            &[],
            None,
            &session.id,
        )
        .unwrap(),
    );
    let mut ctx = ToolCtx::none("capture");
    ctx.session_id = Some(Arc::from(session.id.as_str()));
    let command = json!({"cmd":"cat source.txt", "workdir":root,
        "assumption":{"expected":"complete","alternative":"partial"}});
    scope
        .scope(ExecCommandTool::new().invoke(command, ctx))
        .await
        .unwrap();
    let (tx, mut rx) = mpsc::channel(256);
    bamboo_infrastructure::test_support::within_secs(
        10,
        scope.scope(agent.execute(&mut session, direct_request(tx, CancellationToken::new()))),
    )
    .await
    .unwrap();
    assert_eq!(generation_requests(&server).await.len(), 1);
    let saved = storage.expect_session(&session.id).await;
    assert_eq!(scope.assumption_summary()["alternative"], 1);
    let answer = saved.messages.last().unwrap();
    assert_eq!(answer.content, ANSWER);
    let mut streamed = String::new();
    let mut visible = Vec::new();
    while let Ok(event) = rx.try_recv() {
        match event {
            AgentEvent::Token { content } => streamed.push_str(&content),
            AgentEvent::VisibleMessageStart { message_id, .. } => visible.push(message_id),
            _ => {}
        }
    }
    assert_eq!(streamed, ANSWER);
    assert_eq!(visible, std::slice::from_ref(&answer.id));
}
