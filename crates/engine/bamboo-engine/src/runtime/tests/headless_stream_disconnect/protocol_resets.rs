use super::*;
use serde_json::{json, Value};

#[derive(Debug, Clone, Copy)]
enum Protocol {
    Responses,
    Messages,
    Gemini,
    ProxyChat,
    ProxyMessages,
    ProxyGemini,
}

use Protocol::*;

#[derive(Debug, Clone, Copy)]
enum Outcome {
    Recovered,
    RecoveredAfterRead,
    Interrupted,
    Exhausted,
}

use Outcome::*;

async fn check(protocol: Protocol, frames: &[Value], outcome: Outcome) {
    let server = MockServer::start().await;
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let proxy = |target: &str| -> Arc<dyn LLMProvider> {
        Arc::new(
            bamboo_llm::providers::BodhiProvider::new("fixture-key")
                .with_client(http.clone())
                .with_base_url(server.uri())
                .with_target_provider(target),
        )
    };
    let (path, provider, success): (_, Arc<dyn LLMProvider>, _) = match protocol {
        Responses => (
            "/responses",
            Arc::new(
                OpenAIProvider::new("fixture-key")
                    .with_client(http.clone())
                    .with_base_url(server.uri())
                    .with_responses_only_models(vec!["test-model".into()]),
            ),
            sse(&[
                json!({"type":"response.output_text.delta","delta":"recovered"}),
                json!({"type":"response.completed","response":{"id":"resp_success","status":"completed"}}),
            ]),
        ),
        ProxyChat => (
            "/proxy/openai/v1/chat/completions",
            proxy("openai"),
            sse(&[
                json!({"choices":[{"index":0,"delta":{"content":"recovered"},"finish_reason":"stop"}]}),
            ]),
        ),
        Messages | ProxyMessages => (
            "/messages",
            if matches!(protocol, ProxyMessages) {
                proxy("anthropic")
            } else {
                Arc::new(
                    AnthropicProvider::new("fixture-key")
                        .with_client(http.clone())
                        .with_base_url(server.uri())
                        .with_max_tokens(8000),
                )
            },
            sse(&[
                json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
                json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"recovered"}}),
                json!({"type":"content_block_stop","index":0}),
                json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
                json!({"type":"message_stop"}),
            ]),
        ),
        Gemini | ProxyGemini => (
            "/models/test-model:streamGenerateContent",
            if matches!(protocol, ProxyGemini) {
                proxy("gemini")
            } else {
                Arc::new(
                    bamboo_llm::GeminiProvider::new("fixture-key")
                        .with_client(http.clone())
                        .with_base_url(server.uri()),
                )
            },
            sse(&[
                json!({"candidates":[{"content":{"parts":[{"text":"recovered"}]},"finishReason":"STOP"}]}),
            ]),
        ),
    };

    let after_read = usize::from(matches!(outcome, RecoveredAfterRead));
    let failed = sse(frames);
    let count = AtomicUsize::new(0);
    Mock::given(method("POST"))
        .respond_with(move |_: &wiremock::Request| {
            let send = count.fetch_add(1, Ordering::SeqCst);
            if send < after_read {
                sse(&[json!({"type":"response.completed","response":{"output":[{
                    "type":"function_call","id":"fc_1","call_id":"mid-loop-call","name":"Read","arguments":"{}"
                }]}})])
            } else if send == after_read || matches!(outcome, Exhausted) {
                failed.clone()
            } else {
                success.clone()
            }
        })
        .mount(&server)
        .await;
    let tools = Arc::new(CountingTool(AtomicUsize::new(0)));
    let (_temp, agent, storage) =
        build_direct_execute_agent(provider, None, Some(tools.clone())).await;
    let mut session = Session::new(
        format!("protocol-reset-{protocol:?}-{outcome:?}"),
        "test-model",
    );
    session.add_message(Message::user("one original input"));
    storage.save_session(&session).await.unwrap();
    let (tx, mut rx) = mpsc::channel(256);
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        agent.execute(&mut session, direct_request(tx, CancellationToken::new())),
    )
    .await
    .unwrap();
    let requests = generation_requests(&server).await;
    let expected = match outcome {
        Interrupted => 1,
        Exhausted | Recovered => 2,
        RecoveredAfterRead => 3,
    };
    assert_eq!(
        requests.len(),
        expected,
        "{protocol:?} {frames:?} {result:?}"
    );
    assert!(requests.iter().all(|r| r.url.path().ends_with(path)));
    assert_eq!(tools.0.load(Ordering::SeqCst), after_read);
    let saved = storage.load_session(&session.id).await.unwrap().unwrap();
    if matches!(outcome, Interrupted | Exhausted) {
        assert!(result.is_err(), "{protocol:?} {frames:?}");
        let interrupted: Vec<_> = saved
            .messages
            .iter()
            .filter(|m| {
                m.metadata
                    .as_ref()
                    .is_some_and(|v| v["interrupted"] == true)
            })
            .collect();
        if frames.iter().any(|f| f["delta"] == "visible partial") {
            assert_eq!(interrupted.len(), 1);
            assert_eq!(interrupted[0].content, "visible partial");
        } else {
            assert!(interrupted.is_empty(), "{protocol:?} {frames:?}");
        }
        return;
    }
    result.unwrap();
    for request in &requests[after_read..] {
        let body = String::from_utf8_lossy(&request.body);
        assert_eq!(body.matches("one original input").count(), 1);
        assert_eq!(body.matches("mid-loop tool result").count(), after_read);
        assert!(!body.contains(PRIVATE));
        assert!(!body.contains("resp_lost"));
    }
    let mut answer = String::new();
    while let Ok(event) = rx.try_recv() {
        match event {
            AgentEvent::ReasoningToken { content } => assert!(content.is_empty()),
            AgentEvent::Token { content } => answer.push_str(&content),
            AgentEvent::Error { .. } | AgentEvent::VisibleMessageDiscard { .. } => {
                panic!("{event:?}")
            }
            _ => {}
        }
    }
    assert_eq!(answer, "recovered");
    let results = saved
        .messages
        .iter()
        .filter(|m| m.tool_call_id.as_deref() == Some("mid-loop-call"));
    assert_eq!(results.count(), after_read);
    assert!(!serde_json::to_string(&saved.messages)
        .unwrap()
        .contains(PRIVATE));
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|m| m.content == "recovered")
            .count(),
        1
    );
}

fn created() -> Value {
    json!({"type":"response.created","response":{"id":"resp_lost","status":"in_progress","output":[]}})
}

fn failed(error: Value) -> Value {
    json!({"type":"response.failed","response":{"id":"resp_lost","status":"failed","error":error}})
}

#[tokio::test]
async fn responses_retries_before_first_output() {
    check(
        Responses,
        &[json!({"type":"error","code":"server_error","message":RESET,"param":null})],
        Recovered,
    )
    .await;
    check(
        Responses,
        &[created(), failed(json!({"message":RESET}))],
        Recovered,
    )
    .await;
}

#[tokio::test]
async fn responses_retries_after_reasoning_without_repeating_a_tool() {
    check(Responses, &[
        created(),
        json!({"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning","summary":[]},"output_index":0}),
        json!({"type":"response.reasoning_summary_text.delta","item_id":"rs_1","delta":PRIVATE}),
        failed(json!({"code":"server_error","message":RESET})),
    ], RecoveredAfterRead).await;
}

#[tokio::test]
async fn responses_stops_after_text_provider_action_auth_or_second_reset() {
    let reset = failed(json!({"message":RESET}));
    for frame in [
        json!({"type":"response.output_text.delta","delta":"visible partial"}),
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"web_search_call","id":"ws_1","status":"in_progress"}}),
    ] {
        check(Responses, &[created(), frame, reset.clone()], Interrupted).await;
    }
    check(
        Responses,
        &[
            created(),
            failed(json!({"code":"authentication_error","message":RESET})),
        ],
        Interrupted,
    )
    .await;
    for failure in [
        json!({"type":"response.failed","response":{"status":"failed","status_code":401,"error":{"message":RESET}}}),
        json!({"type":"response.in_progress","response":{"status":"cancelled","error":{"message":RESET}}}),
        json!({"type":"response.failed","response":{"status":"failed","output":[{"type":"web_search_call"}],"error":{"message":RESET}}}),
    ] {
        check(Responses, &[created(), failure], Interrupted).await;
    }
    check(Responses, &[created(), reset], Exhausted).await;
}

#[tokio::test]
async fn messages_recovers_after_private_thinking() {
    check(Messages, &[
        json!({"type":"message_start","message":{"id":"msg_1","usage":{"input_tokens":31,"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":PRIVATE}}),
        json!({"type":"error","error":{"type":"api_error","message":RESET}}),
    ], Recovered).await;
}

#[tokio::test]
async fn gemini_recovers_after_private_thinking() {
    check(Gemini, &[
        json!({"error":{},"candidates":[{"content":{"role":"model","parts":[{"thought":true,"text":PRIVATE}]}}]}),
        json!({"error":{"code":503,"status":"UNAVAILABLE","message":RESET}}),
    ], Recovered).await;
}

#[tokio::test]
async fn bodhi_proxies_recover_opening_disconnects() {
    for protocol in [ProxyChat, ProxyMessages, ProxyGemini] {
        check(
            protocol,
            &[json!({"type":"error","error":{"type":"api_error","message":RESET}})],
            Recovered,
        )
        .await;
    }
}
