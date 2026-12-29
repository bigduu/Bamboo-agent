use super::*;

use std::{pin::Pin, task::Poll, time::Duration};

use actix_web::{
    body::{BoxBody, MessageBody},
    http::header::HeaderMap,
};
use bamboo_engine::external_agents::actor_adapter::CodexRunTokenAuthority as _;
use futures::StreamExt;

const READ_RESULT: &str = "NATIVE_READ_RESULT_ONLY";
const TOOL_CALL_ID: &str = "anthropic-native-tool";

enum Reply {
    Text,
    Read(PathBuf),
    Failure,
    AskWrite(PathBuf),
}

struct MessagesProvider {
    reply: Reply,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    calls: AtomicU64,
}

impl MessagesProvider {
    fn new(reply: Reply) -> Arc<Self> {
        Arc::new(Self {
            reply,
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            calls: AtomicU64::new(0),
        })
    }
}

fn tool_call(name: &str, arguments: Value) -> LLMChunk {
    LLMChunk::ToolCalls(vec![bamboo_agent_core::tools::ToolCall {
        id: TOOL_CALL_ID.into(),
        tool_type: "function".into(),
        function: bamboo_agent_core::tools::FunctionCall {
            name: name.into(),
            arguments: arguments.to_string(),
        },
    }])
}

fn measured(input: u64, output: u64) -> LLMChunk {
    LLMChunk::ProviderUsage {
        input_tokens: Some(input),
        output_tokens: Some(output),
        total_tokens: Some(input + output),
        reasoning_tokens: None,
        cache_creation_input_tokens: None,
        cache_read_input_tokens: None,
        cache_write_input_tokens: None,
    }
}

#[async_trait]
impl LLMProvider for MessagesProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let prefix = match &self.reply {
            Reply::Read(path) if call == 0 => {
                assert!(tools.iter().any(|tool| tool.function.name == "Read"));
                return Ok(Box::pin(futures::stream::iter([
                    Ok(LLMChunk::ReasoningToken("NATIVE_REASONING_ONLY".into())),
                    Ok(LLMChunk::Token("Starting α".into())),
                    Ok(tool_call("Read", json!({"file_path":path}))),
                    Ok(measured(20, 2)),
                    Ok(LLMChunk::Done),
                ])));
            }
            Reply::Read(_) => {
                assert_eq!(call, 1);
                assert!(messages.iter().any(|message| {
                    message.tool_call_id.as_deref() == Some(TOOL_CALL_ID)
                        && message.tool_success == Some(true)
                        && message.content.contains(READ_RESULT)
                }));
                None
            }
            Reply::AskWrite(path) => {
                assert_eq!(call, 0, "the Native approval must suspend this run");
                assert!(tools.iter().any(|tool| tool.function.name == "Write"));
                return Ok(Box::pin(futures::stream::iter([
                    Ok(tool_call(
                        "Write",
                        json!({"file_path":path,"content":"wait for approval"}),
                    )),
                    Ok(LLMChunk::Done),
                ])));
            }
            Reply::Text | Reply::Failure => {
                assert_eq!(call, 0);
                Some(LLMChunk::Token("A visible prefix".into()))
            }
        };
        let read = matches!(self.reply, Reply::Read(_));
        let fail = matches!(self.reply, Reply::Failure);
        let entered = self.entered.clone();
        let release = self.release.clone();
        let tail = futures::stream::once(async move {
            entered.notify_one();
            if let Err(error) = wait_for_provider_release(&release).await {
                return vec![Err(error)];
            }
            if fail {
                return vec![Err(LLMError::Auth("NATIVE_PROVIDER_FAILURE_ONLY".into()))];
            }
            let mut chunks = vec![Ok(LLMChunk::Token(if read {
                "Finished β".into()
            } else {
                " and a conclusion".into()
            }))];
            if read {
                chunks.push(Ok(measured(30, 3)));
            }
            chunks.push(Ok(LLMChunk::Done));
            chunks
        })
        .flat_map(futures::stream::iter);
        Ok(Box::pin(futures::stream::iter(prefix.map(Ok)).chain(tail)))
    }
}

fn completion_body(stream: bool) -> Value {
    json!({"model":"bamboo-agent","messages":[],"max_tokens":1024,"stream":stream})
}

fn completion_headers(input: &Value, key: &str, id: &str) -> Vec<(&'static str, String)> {
    let mut headers = receipt_headers(input, key);
    headers.push(("Bamboo-Activation", "completion".into()));
    headers.push(("Bamboo-Session-Id", id.into()));
    headers
}

async fn seed_workspace(state: &web::Data<AppState>, id: &str, workspace: &Path) {
    let mut session = Session::new(id, "test-model");
    session.title_generated = true;
    session.set_workspace_path_meta(workspace.to_string_lossy());
    state.storage.save_session(&session).await.unwrap();
}

async fn open_messages_stream(
    state: &web::Data<AppState>,
    headers: &[(&str, String)],
) -> (HeaderMap, Pin<Box<BoxBody>>) {
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .wrap(crate::config::build_cors("127.0.0.1", 9562))
            .configure(crate::configure_routes),
    )
    .await;
    let mut req = test::TestRequest::post()
        .uri(MESSAGES)
        .peer_addr("127.0.0.1:5700".parse().unwrap())
        .insert_header(("Origin", "http://127.0.0.1:1420"))
        .set_json(completion_body(true));
    for (name, value) in headers {
        req = req.insert_header((*name, value.as_str()));
    }
    let response = test::call_service(&app, req.to_request()).await;
    assert_eq!(response.status(), StatusCode::OK);
    let headers = response.headers().clone();
    assert_eq!(headers.get("content-type").unwrap(), "text/event-stream");
    assert_eq!(headers.get("cache-control").unwrap(), "no-store");
    assert!(headers
        .get("access-control-expose-headers")
        .unwrap()
        .to_str()
        .unwrap()
        .split(',')
        .any(|name| name.trim().eq_ignore_ascii_case("bamboo-run-id")));
    (
        headers,
        Box::pin(response.map_into_boxed_body().into_body()),
    )
}

async fn next_event(body: &mut Pin<Box<BoxBody>>) -> Option<Value> {
    tokio::time::timeout(
        Duration::from_secs(25),
        futures::future::poll_fn(|cx| match body.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(bytes))) => {
                let text = std::str::from_utf8(&bytes).unwrap();
                let (name, data) = text
                    .strip_prefix("event: ")
                    .unwrap()
                    .trim_end_matches("\n\n")
                    .split_once("\ndata: ")
                    .unwrap();
                let data: Value = serde_json::from_str(data).unwrap();
                assert_eq!(data["type"], name);
                Poll::Ready(Some(data))
            }
            Poll::Ready(Some(Err(error))) => panic!("incomplete Messages SSE body: {error}"),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }),
    )
    .await
    .expect("expected Messages SSE progress")
}

#[actix_web::test]
async fn selected_anthropic_messages_live_text_and_usage_survive_native_read_and_replay() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let workspace = home.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let read_path = workspace.join("proof.txt");
    std::fs::write(&read_path, READ_RESULT).unwrap();
    let provider = MessagesProvider::new(Reply::Read(read_path));
    let state = ReceiptApi::Messages
        .state(home.path(), provider.clone())
        .await;
    let id = "selected-anthropic-replay";
    seed_workspace(&state, id, &workspace).await;
    let sibling = chat(&state, id, "UNSELECTED_SIBLING_INPUT").await;
    let input = chat(&state, id, "Read the fixture").await;
    let headers = completion_headers(&input, "anthropic-read", id);
    let (response, mut body) = open_messages_stream(&state, &headers).await;
    let run = response.get("bamboo-run-id").unwrap().to_str().unwrap();
    let start = next_event(&mut body).await.unwrap();
    assert_eq!(start["type"], "message_start");
    assert_eq!(start["message"]["id"], format!("msg_{run}"));
    assert_eq!(start["message"]["role"], "assistant");
    assert_eq!(start["message"]["content"], json!([]));
    assert_eq!(start["message"]["usage"], unknown_usage());
    let block = next_event(&mut body).await.unwrap();
    assert_eq!(
        block,
        json!({"type":"content_block_start","index":0,
        "content_block":{"type":"text","text":""}})
    );
    let first_delta = next_event(&mut body).await.unwrap();
    assert_eq!(
        first_delta,
        json!({"type":"content_block_delta","index":0,
        "delta":{"type":"text_delta","text":"Starting α"}})
    );
    tokio::time::timeout(Duration::from_secs(20), provider.entered.notified())
        .await
        .expect("the Native Read result reaches the provider before it is released");
    provider.release.notify_one();

    let mut visible = "Starting α".to_owned();
    loop {
        let event = next_event(&mut body).await.unwrap();
        match event["type"].as_str().unwrap() {
            "content_block_delta" => {
                assert_eq!(event["index"], 0);
                assert_eq!(event["delta"]["type"], "text_delta");
                visible.push_str(event["delta"]["text"].as_str().unwrap());
            }
            "content_block_stop" => {
                assert_eq!(event["index"], 0);
                break;
            }
            other => panic!("unexpected Messages event {other}: {event}"),
        }
    }
    assert!(visible.ends_with("Finished β"));
    assert!(!visible.contains(READ_RESULT));
    assert!(!visible.contains("NATIVE_REASONING_ONLY"));
    assert!(!visible.contains("UNSELECTED_SIBLING_INPUT"));
    assert_eq!(
        next_event(&mut body).await.unwrap(),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},
               "usage":{"input_tokens":50,"output_tokens":5}})
    );
    assert_eq!(
        next_event(&mut body).await.unwrap(),
        json!({"type":"message_stop"})
    );
    assert!(next_event(&mut body).await.is_none());
    state.agent_runners.write().await.remove(id);
    let (status, response, result_headers) =
        request_headers(&state, MESSAGES, completion_body(false), &headers).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(result_headers.get("bamboo-run-id").unwrap(), run);
    assert_eq!(
        response,
        json!({"id":format!("msg_{run}"),"model":"bamboo-agent","role":"assistant","type":"message",
               "content":[{"type":"text","text":visible}],"stop_reason":"end_turn","stop_sequence":null,
               "usage":{"input_tokens":50,"output_tokens":5}})
    );
    assert!(!state
        .session_inbox
        .was_admitted(id, &durable_receipt(&sibling).id)
        .await
        .unwrap());
    let (status, receipt, _) = request_headers(
        &state,
        MESSAGES,
        anthropic_body(),
        &activation_headers(&input, "anthropic-read", id),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");
    assert_eq!(receipt["run_id"], run);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
}

fn unknown_usage() -> Value {
    json!({"input_tokens": null, "output_tokens": null})
}

#[actix_web::test]
async fn selected_anthropic_messages_reports_unknown_usage_and_rejects_request_overrides() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = MessagesProvider::new(Reply::Text);
    let state = ReceiptApi::Messages
        .state(home.path(), provider.clone())
        .await;
    let id = "selected-anthropic-validation";
    seed(&state, id).await;
    let input = chat(&state, id, "An actual input").await;
    let headers = completion_headers(&input, "anthropic-unknown", id);
    for fields in [
        json!({"model":"claude-sonnet"}),
        json!({"messages":[{"role":"user","content":"replacement"}]}),
        json!({"max_tokens":0}),
        json!({"max_tokens":null}),
        json!({"stream":null}),
        json!({"system":"different instructions"}),
        json!({"temperature":0.3}),
        json!({"tools":[{"name":"alternate","input_schema":{"type":"object"}}]}),
    ] {
        let mut body = completion_body(false);
        body.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let (status, error, _) = request_headers(&state, MESSAGES, body, &headers).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
        assert_eq!(error["type"], "error");
        assert_eq!(error["error"]["code"], "unsupported_bamboo_activation_body");
    }
    let without_receipt = headers
        .iter()
        .filter(|(name, _)| *name != "Bamboo-Input-Id")
        .cloned()
        .collect::<Vec<_>>();
    let (status, error, response) =
        request_headers(&state, MESSAGES, completion_body(false), &without_receipt).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    assert_eq!(error["type"], "error");
    assert_eq!(error["error"]["type"], "invalid_request_error");
    assert_eq!(error["error"]["code"], "invalid_bamboo_activation");
    assert_eq!(response.get("cache-control").unwrap(), "no-store");
    assert_eq!(response.get("content-type").unwrap(), "application/json");
    assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
    assert!(!state
        .session_inbox
        .was_admitted(id, &durable_receipt(&input).id)
        .await
        .unwrap());

    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::configure_routes),
    )
    .await;
    let token = state
        .codex_run_tokens
        .issue("anthropic-selected-worker")
        .unwrap();
    let authorization = ("Authorization", format!("Bearer {}", token.token));
    let mut selected = test::TestRequest::post()
        .uri(MESSAGES)
        .peer_addr("127.0.0.1:5700".parse().unwrap())
        .insert_header(authorization.clone())
        .set_json(completion_body(false));
    let mut remote = test::TestRequest::post()
        .uri(MESSAGES)
        .peer_addr("203.0.113.4:5700".parse().unwrap())
        .insert_header(("Host", "remote.example"))
        .set_json(completion_body(false));
    for (name, value) in &headers {
        selected = selected.insert_header((*name, value.as_str()));
        remote = remote.insert_header((*name, value.as_str()));
    }
    for (request, status, error_type) in [
        (selected, StatusCode::UNAUTHORIZED, "authentication_error"),
        (remote, StatusCode::FORBIDDEN, "permission_error"),
    ] {
        let response = test::call_service(&app, request.to_request()).await;
        assert_eq!(response.status(), status);
        assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
        let error: Value = test::read_body_json(response).await;
        assert_eq!(error["type"], "error");
        assert_eq!(error["error"]["type"], error_type);
    }
    let mut receipt = test::TestRequest::post()
        .uri(MESSAGES)
        .peer_addr("127.0.0.1:5700".parse().unwrap())
        .insert_header(authorization)
        .set_json(anthropic_body());
    for (name, value) in activation_headers(&input, "receipt-scoped", id) {
        receipt = receipt.insert_header((name, value));
    }
    let response = test::call_service(&app, receipt.to_request()).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let error: Value = test::read_body_json(response).await;
    assert!(error.get("type").is_none(), "{error}");
    assert_eq!(provider.calls.load(Ordering::SeqCst), 0);

    provider.release.notify_one();
    let (status, response, _) =
        request_headers(&state, MESSAGES, completion_body(false), &headers).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(response["usage"], unknown_usage());
    assert_eq!(response["stop_reason"], "end_turn");
    let (_, mut stream) = open_messages_stream(&state, &headers).await;
    let mut terminal = None;
    while let Some(event) = next_event(&mut stream).await {
        if event["type"] == "message_delta" {
            assert!(terminal.replace(event).is_none());
        }
    }
    let terminal = terminal.expect("expected one terminal Messages usage event");
    assert_eq!(terminal["usage"], unknown_usage());
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
}

#[actix_web::test]
async fn selected_anthropic_messages_cancellation_and_failure_send_error_events() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = MessagesProvider::new(Reply::Text);
    let state = ReceiptApi::Messages.state(home.path(), provider).await;
    let id = "selected-anthropic-cancel";
    seed(&state, id).await;
    let input = chat(&state, id, "Cancel this run").await;
    let headers = completion_headers(&input, "anthropic-cancel", id);
    let (response, mut stream) = open_messages_stream(&state, &headers).await;
    let run = response.get("bamboo-run-id").unwrap().to_str().unwrap();
    for kind in [
        "message_start",
        "content_block_start",
        "content_block_delta",
    ] {
        assert_eq!(next_event(&mut stream).await.unwrap()["type"], kind);
    }
    let (status, failure, _) = request_headers(
        &state,
        &format!("/api/v1/sessions/{id}/stop"),
        json!({}),
        &[("Bamboo-Run-Id", run.into())],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{failure}");
    let error = next_event(&mut stream).await.unwrap();
    assert_eq!(error["type"], "error");
    assert_eq!(error["error"]["code"], "selected_run_cancelled");
    assert!(next_event(&mut stream).await.is_none());

    let failure_home = tempfile::tempdir().unwrap();
    let provider = MessagesProvider::new(Reply::Failure);
    let state = ReceiptApi::Messages
        .state(failure_home.path(), provider.clone())
        .await;
    let id = "selected-anthropic-failure";
    seed(&state, id).await;
    let input = chat(&state, id, "The provider returns an error").await;
    let headers = completion_headers(&input, "anthropic-failure", id);
    provider.release.notify_one();
    let (status, error, _) =
        request_headers(&state, MESSAGES, completion_body(false), &headers).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{error}");
    assert_eq!(error["type"], "error");
    assert_eq!(error["error"]["type"], "api_error");
    assert_eq!(error["error"]["code"], "selected_run_failed");
    assert!(!error.to_string().contains("NATIVE_PROVIDER_FAILURE_ONLY"));
    let (_, mut stream) = open_messages_stream(&state, &headers).await;
    assert_eq!(
        next_event(&mut stream).await.unwrap()["type"],
        "message_start"
    );
    loop {
        let event = next_event(&mut stream).await.unwrap();
        match event["type"].as_str().unwrap() {
            "content_block_start" | "content_block_delta" => {}
            "error" => {
                assert_eq!(event, error);
                break;
            }
            kind => panic!("failed Messages stream produced unexpected {kind}"),
        }
    }
    assert!(next_event(&mut stream).await.is_none());
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
}

#[actix_web::test]
async fn selected_anthropic_messages_keeps_native_approval_outside_the_vendor_tool_loop() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let workspace = home.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let path = workspace.join("draft.txt");
    let provider = MessagesProvider::new(Reply::AskWrite(path.clone()));
    let state = ReceiptApi::Messages
        .state(home.path(), provider.clone())
        .await;
    state
        .permission_checker
        .permission_config()
        .unwrap()
        .set_ask_rules(["Write".into()]);
    let id = "selected-anthropic-approval";
    seed_workspace(&state, id, &workspace).await;
    let input = chat(&state, id, "Request approval for the draft").await;
    let headers = completion_headers(&input, "anthropic-approval", id);
    let (status, reply, _) =
        request_headers(&state, MESSAGES, completion_body(false), &headers).await;
    assert_eq!(status, StatusCode::CONFLICT, "{reply}");
    assert_eq!(reply["error"]["code"], "selected_run_suspended");
    let stored = state.storage.load_session(id).await.unwrap().unwrap();
    assert!(stored.has_runtime_wait());
    assert_eq!(stored.pending_question.unwrap().tool_name, "Write");
    assert!(!path.exists());

    let (_, mut stream) = open_messages_stream(&state, &headers).await;
    assert_eq!(
        next_event(&mut stream).await.unwrap()["type"],
        "message_start"
    );
    assert_eq!(next_event(&mut stream).await.unwrap(), reply);
    assert!(next_event(&mut stream).await.is_none());
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
}
