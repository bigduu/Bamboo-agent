//! Standard responses from the production Chat Completions activation route.
use super::*;

use std::{pin::Pin, task::Poll, time::Duration};

use actix_web::{
    body::{BoxBody, MessageBody},
    http::header::HeaderMap,
};
use bamboo_engine::external_agents::actor_adapter::CodexRunTokenAuthority;
use futures::StreamExt;

const PATH: &str = "/openai/v1/chat/completions";
const EXPECTED_USAGE: (u64, u64) = (123, 17);

struct CompletionProvider {
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    calls: AtomicU64,
    usage: Option<(u64, u64)>,
    fail: bool,
}

impl CompletionProvider {
    fn new(usage: Option<(u64, u64)>, fail: bool) -> Arc<Self> {
        Arc::new(Self {
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            calls: AtomicU64::new(0),
            usage,
            fail,
        })
    }
}

#[async_trait]
impl LLMProvider for CompletionProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        _: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let input = last_user_input(messages)
            .map(|message| message.content.as_str())
            .unwrap_or_default();
        let prefix = format!("Visible α for {input}");
        let entered = self.entered.clone();
        let release = self.release.clone();
        let usage = self.usage;
        let fail = self.fail;
        let tail = futures::stream::once(async move {
            entered.notify_one();
            if let Err(error) = wait_for_provider_release(&release).await {
                return vec![Err(error)];
            }
            if fail {
                return vec![Err(LLMError::Auth("PRIVATE_PROVIDER_FAILURE".into()))];
            }
            let mut chunks = vec![Ok(LLMChunk::Token(" and final β".into()))];
            if let Some((prompt, completion)) = usage {
                chunks.push(Ok(LLMChunk::ProviderUsage {
                    input_tokens: Some(prompt),
                    output_tokens: Some(completion),
                    total_tokens: Some(prompt + completion),
                    reasoning_tokens: Some(3),
                    cache_creation_input_tokens: None,
                    cache_read_input_tokens: Some(5),
                    cache_write_input_tokens: None,
                }));
            }
            chunks.push(Ok(LLMChunk::Done));
            chunks
        })
        .flat_map(futures::stream::iter);
        Ok(Box::pin(
            futures::stream::iter([
                Ok(LLMChunk::ReasoningToken(
                    "PRIVATE_SELECTED_REASONING".into(),
                )),
                Ok(LLMChunk::Token(prefix)),
            ])
            .chain(tail),
        ))
    }
}

fn completion_headers(input: &Value, key: &str, id: &str) -> Vec<(&'static str, String)> {
    let mut headers = activation_headers(input, key, id);
    headers
        .iter_mut()
        .find(|(name, _)| *name == "Bamboo-Activation")
        .unwrap()
        .1 = "completion".into();
    headers
}

async fn open_stream(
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
    let mut request = test::TestRequest::post()
        .uri(PATH)
        .peer_addr("127.0.0.1:5700".parse().unwrap())
        .insert_header(("Origin", "http://127.0.0.1:1420"))
        .set_json(json!({"model":"bamboo-agent","messages":[],"stream":true,
                         "stream_options":{"include_usage":true}}));
    for (name, value) in headers {
        request = request.insert_header((*name, value.as_str()));
    }
    let response = test::call_service(&app, request.to_request()).await;
    assert_eq!(response.status(), StatusCode::OK);
    let headers = response.headers().clone();
    assert_eq!(headers.get("content-type").unwrap(), "text/event-stream");
    assert_eq!(headers.get("cache-control").unwrap(), "no-store");
    let exposed = headers
        .get("access-control-expose-headers")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(exposed
        .split(',')
        .any(|name| name.trim().eq_ignore_ascii_case("bamboo-run-id")));
    (
        headers,
        Box::pin(response.map_into_boxed_body().into_body()),
    )
}

async fn frame(body: &mut Pin<Box<BoxBody>>) -> Option<String> {
    tokio::time::timeout(
        Duration::from_secs(20),
        futures::future::poll_fn(|cx| match body.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(bytes))) => Poll::Ready(Some(
                String::from_utf8(bytes.to_vec())
                    .unwrap()
                    .trim_end_matches("\n\n")
                    .to_owned(),
            )),
            Poll::Ready(Some(Err(error))) => panic!("incomplete HTTP SSE body: {error}"),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }),
    )
    .await
    .expect("expected selected HTTP stream progress")
}

fn data(frame: &str) -> Value {
    serde_json::from_str(frame.strip_prefix("data: ").unwrap()).unwrap()
}

#[actix_web::test]
async fn selected_chat_completion_json_uses_measured_usage_and_replays_after_runner_eviction() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = CompletionProvider::new(Some(EXPECTED_USAGE), false);
    let state = state(home.path(), provider.clone()).await;
    let id = "selected-chat-json";
    seed(&state, id).await;
    let sibling = chat(&state, id, "UNSELECTED_SIBLING").await;
    let input = chat(&state, id, "JSON_INPUT").await;
    let headers = completion_headers(&input, "json-result", id);
    let mut request = Box::pin(request_headers(&state, PATH, activation_body(), &headers));
    tokio::time::timeout(Duration::from_secs(30), async {
        tokio::select! {
            biased;
            early = &mut request => panic!("returned before the provider completed: {early:?}"),
            _ = provider.entered.notified() => {}
        }
    })
    .await
    .unwrap();

    let active_run = state.agent_runners.read().await[id].run_id.clone();
    let birth = input["session_created_at"].as_str().unwrap();
    let (status, _) = tokio::select! {
        early = &mut request => panic!("returned before the provider completed: {early:?}"),
        partial = output(&state, id, &active_run, Some(birth)) => partial,
    };
    assert_eq!(status, StatusCode::OK);
    let checkpoint_lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(home.path().join("selected-run-output-v1/lock"))
        .unwrap();
    fs2::FileExt::lock_exclusive(&checkpoint_lock).unwrap();
    provider.release.notify_one();
    let finalized = state.agent_runners.read().await[id].wait_for_exact_finalization();
    tokio::time::timeout(Duration::from_secs(15), finalized)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut request)
            .await
            .is_err()
    );
    state.agent_runners.write().await.remove(id);
    fs2::FileExt::unlock(&checkpoint_lock).unwrap();

    let (status, response, response_headers) = request.await;
    assert_eq!(status, StatusCode::OK, "{response}");
    let run = response_headers
        .get("bamboo-run-id")
        .unwrap()
        .to_str()
        .unwrap();
    assert_eq!(run, active_run);
    assert_eq!(response["id"], format!("chatcmpl-{run}"));
    assert_eq!(response["object"], "chat.completion");
    assert_eq!(response["model"], "bamboo-agent");
    assert!(response["created"].as_u64().unwrap() > 0);
    assert_eq!(
        response["choices"][0],
        json!({
            "index":0, "message":{"role":"assistant", "content":"Visible α for JSON_INPUT and final β"},
            "finish_reason":"stop"
        })
    );
    assert_eq!(
        response["usage"],
        json!({
            "prompt_tokens":123, "completion_tokens":17, "total_tokens":140
        })
    );
    assert!(!response.to_string().contains("PRIVATE_SELECTED_REASONING"));
    assert!(!state
        .session_inbox
        .was_admitted(id, &durable_receipt(&sibling).id)
        .await
        .unwrap());

    let (status, again, _) = request_headers(&state, PATH, activation_body(), &headers).await;
    assert_eq!((status, again), (StatusCode::OK, response));
    let receipt_headers = activation_headers(&input, "json-result", id);
    let (status, receipt, _) =
        request_headers(&state, PATH, activation_body(), &receipt_headers).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");
    assert_eq!(receipt["run_id"], run);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
}

#[actix_web::test]
async fn selected_chat_completion_sse_yields_live_text_then_standard_usage_and_end() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = CompletionProvider::new(Some(EXPECTED_USAGE), false);
    let state = state(home.path(), provider.clone()).await;
    let id = "selected-chat-live";
    seed(&state, id).await;
    let input = chat(&state, id, "SSE_INPUT").await;
    let headers = completion_headers(&input, "live-sse", id);
    let (response_headers, mut body) = open_stream(&state, &headers).await;
    let lead = data(&frame(&mut body).await.unwrap());
    assert_eq!(lead["choices"][0]["delta"], json!({"role":"assistant"}));
    assert!(lead["choices"][0]["finish_reason"].is_null());
    assert!(lead["usage"].is_null());
    let first = data(&frame(&mut body).await.unwrap());
    assert_eq!(
        first["choices"][0]["delta"]["content"],
        "Visible α for SSE_INPUT"
    );
    assert!(first["usage"].is_null());
    assert_eq!(first["id"], lead["id"]);
    assert_eq!(
        state.agent_runners.read().await[id].run_id,
        response_headers
            .get("bamboo-run-id")
            .unwrap()
            .to_str()
            .unwrap()
    );

    provider.release.notify_one();
    let last_text = data(&frame(&mut body).await.unwrap());
    assert_eq!(last_text["choices"][0]["delta"]["content"], " and final β");
    let stop = data(&frame(&mut body).await.unwrap());
    assert_eq!(stop["choices"][0]["finish_reason"], "stop");
    assert!(stop["usage"].is_null());
    let usage = data(&frame(&mut body).await.unwrap());
    assert_eq!(usage["choices"], json!([]));
    assert_eq!(usage["usage"]["total_tokens"], 140);
    for chunk in [first, last_text, stop, usage] {
        assert_eq!(chunk["object"], "chat.completion.chunk");
        assert_eq!(chunk["id"], lead["id"]);
        assert_eq!(chunk["created"], lead["created"]);
        assert!(!chunk.to_string().contains("PRIVATE_SELECTED_REASONING"));
    }
    assert_eq!(frame(&mut body).await.as_deref(), Some("data: [DONE]"));
    assert!(frame(&mut body).await.is_none());
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
}

#[actix_web::test]
async fn selected_chat_completion_surfaces_cancellation_and_provider_error() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = CompletionProvider::new(None, false);
    let state = state(home.path(), provider.clone()).await;
    let id = "selected-chat-cancel";
    seed(&state, id).await;
    let input = chat(&state, id, "VISIBLE_BEFORE_STOP").await;
    let headers = completion_headers(&input, "cancel-sse", id);
    let (response_headers, mut body) = open_stream(&state, &headers).await;
    let run = response_headers
        .get("bamboo-run-id")
        .unwrap()
        .to_str()
        .unwrap();
    let _role = frame(&mut body).await.unwrap();
    let partial = data(&frame(&mut body).await.unwrap());
    assert!(partial["choices"][0]["delta"]["content"]
        .as_str()
        .unwrap()
        .contains("VISIBLE_BEFORE_STOP"));
    let (status, error, _) = request_headers(
        &state,
        &format!("/api/v1/sessions/{id}/stop"),
        json!({}),
        &[("Bamboo-Run-Id", run.to_owned())],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{error}");
    let error = data(&frame(&mut body).await.unwrap());
    assert_eq!(error["error"]["code"], "selected_run_cancelled");
    assert!(frame(&mut body).await.is_none());
    let (status, replay, replay_headers) =
        request_headers(&state, PATH, activation_body(), &headers).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(replay, error);
    assert_eq!(replay_headers.get("bamboo-run-id").unwrap(), run);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);

    let home = tempfile::tempdir().unwrap();
    let provider = CompletionProvider::new(None, true);
    let failure_state = super::state(home.path(), provider.clone()).await;
    let id = "selected-chat-error";
    seed(&failure_state, id).await;
    let input = chat(&failure_state, id, "INPUT_FOR_ERROR").await;
    provider.release.notify_one();
    let (status, error, headers) = request_headers(
        &failure_state,
        PATH,
        activation_body(),
        &completion_headers(&input, "json-error", id),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{error}");
    assert_eq!(error["error"]["code"], "selected_run_failed");
    assert!(!error.to_string().contains("PRIVATE_PROVIDER_FAILURE"));
    assert!(headers.contains_key("bamboo-run-id"));
}

#[actix_web::test]
async fn selected_chat_completion_does_not_estimate_usage_or_admit_vendor_transcript() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = CompletionProvider::new(None, false);
    let state = state(home.path(), provider.clone()).await;
    let id = "selected-chat-no-usage";
    seed(&state, id).await;
    let input = chat(&state, id, "ONLY_ADMITTED_INPUT").await;
    let headers = completion_headers(&input, "no-usage", id);
    for invalid in [
        json!({"model":"bamboo-agent","messages":[{"role":"user","content":"UNADMITTED"}]}),
        json!({"model":"bamboo-agent","messages":[],"stream_options":{"include_usage":true}}),
        json!({"model":"bamboo-agent","messages":[],"temperature":0}),
    ] {
        let (status, reply, _) = request_headers(&state, PATH, invalid, &headers).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{reply}");
    }
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::configure_routes),
    )
    .await;
    let issued = state
        .codex_run_tokens
        .issue("completion-worker-only")
        .unwrap();
    let mut request = test::TestRequest::post()
        .uri(PATH)
        .peer_addr("127.0.0.1:5700".parse().unwrap())
        .insert_header(("Authorization", format!("Bearer {}", issued.token)))
        .set_json(activation_body());
    for (name, value) in &headers {
        request = request.insert_header((*name, value.as_str()));
    }
    assert_eq!(
        test::call_service(&app, request.to_request())
            .await
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
    provider.release.notify_one();
    let (status, response, _) = request_headers(&state, PATH, activation_body(), &headers).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert!(response["usage"].is_null());
    assert_eq!(
        response["choices"][0]["message"]["content"],
        "Visible α for ONLY_ADMITTED_INPUT and final β"
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
}

#[actix_web::test]
async fn selected_chat_completion_disconnect_leaves_the_accepted_run_available() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = CompletionProvider::new(None, false);
    let state = state(home.path(), provider.clone()).await;
    let id = "selected-chat-drop";
    seed(&state, id).await;
    let input = chat(&state, id, "READ_AFTER_DISCONNECT").await;
    let headers = completion_headers(&input, "disconnect", id);
    let (response_headers, mut body) = open_stream(&state, &headers).await;
    let run = response_headers
        .get("bamboo-run-id")
        .unwrap()
        .to_str()
        .unwrap();
    frame(&mut body).await.unwrap();
    let visible = data(&frame(&mut body).await.unwrap());
    assert_eq!(
        visible["choices"][0]["delta"]["content"],
        "Visible α for READ_AFTER_DISCONNECT"
    );
    drop(body);
    provider.release.notify_one();
    let (status, reply, _) = request_headers(&state, PATH, activation_body(), &headers).await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["id"], format!("chatcmpl-{run}"));
    assert_eq!(
        reply["choices"][0]["message"]["content"],
        "Visible α for READ_AFTER_DISCONNECT and final β"
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
}

struct WriteApprovalProvider {
    path: PathBuf,
}

#[async_trait]
impl LLMProvider for WriteApprovalProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        let tool_call_id = "selected-write-approval";
        if let Some(result) = messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some(tool_call_id))
        {
            panic!(
                "approval should have suspended the selected run: {}",
                result.content
            );
        }
        assert!(tools.iter().any(|tool| tool.function.name == "Write"));
        Ok(Box::pin(futures::stream::iter([
            Ok(LLMChunk::ToolCalls(vec![
                bamboo_agent_core::tools::ToolCall {
                    id: tool_call_id.into(),
                    tool_type: "function".into(),
                    function: bamboo_agent_core::tools::FunctionCall {
                        name: "Write".into(),
                        arguments: json!({"file_path": self.path, "content": "Pending approval"})
                            .to_string(),
                    },
                },
            ])),
            Ok(LLMChunk::Done),
        ])))
    }
}

#[actix_web::test]
async fn selected_chat_completion_waiting_for_write_approval_has_no_success_finish() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let workspace = home.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let path = workspace.join("draft.txt");
    let provider = Arc::new(WriteApprovalProvider { path: path.clone() });
    let state = state(home.path(), provider).await;
    state
        .permission_checker
        .permission_config()
        .unwrap()
        .set_ask_rules(["Write".into()]);
    let id = "selected-chat-suspended";
    let mut session = Session::new(id, "test-model");
    session.title_generated = true;
    session.set_workspace_path_meta(workspace.to_string_lossy());
    state.storage.save_session(&session).await.unwrap();
    let input = chat(&state, id, "Write a draft after approval").await;
    let headers = completion_headers(&input, "await-write", id);
    let (status, reply, _) = request_headers(&state, PATH, activation_body(), &headers).await;
    assert_eq!(status, StatusCode::CONFLICT, "{reply}");
    assert_eq!(reply["error"]["code"], "selected_run_suspended");
    let stored = state.storage.load_session(id).await.unwrap().unwrap();
    assert!(stored.has_runtime_wait());
    assert_eq!(stored.pending_question.unwrap().tool_name, "Write");
    assert!(!path.exists());

    let (_, mut stream) = open_stream(&state, &headers).await;
    let lead = data(&frame(&mut stream).await.unwrap());
    assert_eq!(lead["choices"][0]["delta"]["role"], "assistant");
    let error = data(&frame(&mut stream).await.unwrap());
    assert_eq!(error["error"]["code"], "selected_run_suspended");
    assert!(frame(&mut stream).await.is_none());
}
