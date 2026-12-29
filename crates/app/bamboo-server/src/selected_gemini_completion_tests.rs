use super::*;

use std::{pin::Pin, task::Poll, time::Duration};

use actix_web::{
    body::{BoxBody, MessageBody},
    http::header::HeaderMap,
};
use bamboo_engine::external_agents::actor_adapter::CodexRunTokenAuthority as _;
use futures::StreamExt;

const STREAM: &str = "/gemini/v1beta/models/bamboo-agent:streamGenerateContent?alt=sse";

struct CompletionProvider {
    usage: Option<(u64, u64)>,
    fail: bool,
    calls: AtomicU64,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

impl CompletionProvider {
    fn new(usage: Option<(u64, u64)>, fail: bool) -> Arc<Self> {
        Arc::new(Self {
            usage,
            fail,
            calls: AtomicU64::new(0),
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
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
        let user =
            last_user_input(messages).expect("the selected input reaches the configured provider");
        let prefix = [
            Ok(LLMChunk::ReasoningToken("GEMINI_PRIVATE_REASONING".into())),
            Ok(LLMChunk::Token(format!("Visible α for {}", user.content))),
        ];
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
                return vec![Err(LLMError::Auth("GEMINI_PRIVATE_PROVIDER_ERROR".into()))];
            }
            let mut chunks = vec![Ok(LLMChunk::Token(" and finished β".into()))];
            if let Some((input, output)) = usage {
                chunks.push(Ok(LLMChunk::ProviderUsage {
                    input_tokens: Some(input),
                    output_tokens: Some(output),
                    total_tokens: Some(input + output),
                    reasoning_tokens: Some(1),
                    cache_creation_input_tokens: None,
                    cache_read_input_tokens: None,
                    cache_write_input_tokens: None,
                }));
            }
            chunks.push(Ok(LLMChunk::Done));
            chunks
        })
        .flat_map(futures::stream::iter);
        Ok(Box::pin(futures::stream::iter(prefix).chain(tail)))
    }
}

fn completion_headers(input: &Value, key: &str, id: &str) -> Vec<(&'static str, String)> {
    let mut headers = receipt_headers(input, key);
    headers.push(("Bamboo-Activation", "completion".into()));
    headers.push(("Bamboo-Session-Id", id.into()));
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
    let mut req = test::TestRequest::post()
        .uri(STREAM)
        .peer_addr("127.0.0.1:5700".parse().unwrap())
        .insert_header(("Origin", "http://127.0.0.1:1420"))
        .set_json(json!({"contents":[{"role":"user","parts":[]}]}));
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
        .any(|header| header.trim().eq_ignore_ascii_case("bamboo-run-id")));
    (
        headers,
        Box::pin(response.map_into_boxed_body().into_body()),
    )
}

async fn next_response(body: &mut Pin<Box<BoxBody>>) -> Option<Value> {
    tokio::time::timeout(Duration::from_secs(40), async {
        loop {
            let bytes = futures::future::poll_fn(|cx| match body.as_mut().poll_next(cx) {
                Poll::Ready(Some(Ok(bytes))) => Poll::Ready(Some(bytes)),
                Poll::Ready(Some(Err(error))) => panic!("incomplete Gemini SSE body: {error}"),
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            })
            .await?;
            let text = std::str::from_utf8(&bytes).unwrap();
            let body: Value = serde_json::from_str(text.strip_prefix("data: ").unwrap()).unwrap();
            let candidate = &body["candidates"][0];
            if candidate["content"]["parts"]
                .as_array()
                .is_some_and(Vec::is_empty)
                && candidate.get("finishReason").is_none()
            {
                continue;
            }
            return Some(body);
        }
    })
    .await
    .expect("expected Gemini SSE progress")
}

fn text(response: &Value) -> &str {
    response["candidates"][0]["content"]["parts"][0]["text"]
        .as_str()
        .unwrap()
}

fn run_id(headers: &HeaderMap) -> &str {
    headers.get("bamboo-run-id").unwrap().to_str().unwrap()
}

fn error_reason(response: &Value) -> &str {
    response["error"]["details"][0]["reason"].as_str().unwrap()
}

#[actix_web::test]
async fn selected_gemini_completion_streams_live_and_replays_exact_measured_result() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    // Normalized input includes tool prompts and normalized output includes thinking.
    let provider = CompletionProvider::new(Some((15 + 2, 4 + 1)), false);
    let state = ReceiptApi::Gemini
        .state(home.path(), provider.clone())
        .await;
    let id = "gemini-completion-live";
    seed(&state, id).await;
    let sibling = chat(&state, id, "UNSELECTED_GEMINI_SIBLING").await;
    let input = chat(&state, id, "GEMINI_SELECTED_TEXT").await;
    let headers = completion_headers(&input, "gemini-exact-stream", id);
    let (response_headers, mut stream) = open_stream(&state, &headers).await;
    let run = run_id(&response_headers);
    let first = next_response(&mut stream).await.unwrap();
    assert_eq!(first["responseId"], run);
    assert_eq!(first["modelVersion"], "bamboo-agent");
    assert_eq!(first["candidates"][0]["index"], 0);
    assert_eq!(first["candidates"][0]["content"]["role"], "model");
    assert_eq!(text(&first), "Visible α for GEMINI_SELECTED_TEXT");
    assert!(first["candidates"][0].get("finishReason").is_none());
    assert!(first.get("usageMetadata").is_none());
    tokio::time::timeout(Duration::from_secs(20), provider.entered.notified())
        .await
        .expect("live text before the provider is released");
    provider.release.notify_one();

    let tail = next_response(&mut stream).await.unwrap();
    assert_eq!(tail["responseId"], run);
    assert_eq!(text(&tail), " and finished β");
    let terminal = next_response(&mut stream).await.unwrap();
    assert_eq!(terminal["responseId"], run);
    assert_eq!(terminal["candidates"][0]["finishReason"], "STOP");
    assert_eq!(terminal["candidates"][0]["content"]["parts"], json!([]));
    assert_eq!(terminal["usageMetadata"], json!({"totalTokenCount":22}));
    assert!(next_response(&mut stream).await.is_none());

    state.agent_runners.write().await.remove(id);
    let (status, reply, reply_headers) =
        request_headers(&state, GEMINI, gemini_body(), &headers).await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(run_id(&reply_headers), run);
    assert_eq!(reply["responseId"], run);
    assert_eq!(reply["candidates"][0]["finishReason"], "STOP");
    assert_eq!(reply["usageMetadata"], terminal["usageMetadata"]);
    assert_eq!(
        text(&reply),
        "Visible α for GEMINI_SELECTED_TEXT and finished β"
    );
    assert!(!reply.to_string().contains("GEMINI_PRIVATE_REASONING"));
    assert!(!state
        .session_inbox
        .was_admitted(id, &durable_receipt(&sibling).id)
        .await
        .unwrap());
    let (status, receipt, _) = request_headers(
        &state,
        GEMINI,
        gemini_body(),
        &activation_headers(&input, "gemini-exact-stream", id),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");
    assert_eq!(receipt["run_id"], run);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
}

#[actix_web::test]
async fn selected_gemini_completion_rejects_overrides_and_omits_unknown_usage() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = CompletionProvider::new(None, false);
    let state = ReceiptApi::Gemini
        .state(home.path(), provider.clone())
        .await;
    let id = "gemini-completion-validation";
    seed(&state, id).await;
    let input = chat(&state, id, "An admitted input").await;
    let headers = completion_headers(&input, "gemini-empty-usage", id);
    for fields in [
        json!({"contents":[{"role":"user","parts":[{"text":""}]}]}),
        json!({"contents":[{"role":"model","parts":[]}]}),
        json!({"contents":[{"role":"user","parts":[],"extra":null}]}),
        json!({"contents":[{"role":"user","parts":[]},{"role":"user","parts":[]}]}),
        json!({"contents":null}),
        json!({"tools":null}),
        json!({"tools":[{}]}),
        json!({"generationConfig":{"maxOutputTokens":1}}),
    ] {
        let mut body = gemini_body();
        body.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let (status, error, _) = request_headers(&state, STREAM, body, &headers).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
        assert_eq!(error["error"]["code"], 400);
        assert_eq!(error["error"]["status"], "INVALID_ARGUMENT");
        assert_eq!(error_reason(&error), "UNSUPPORTED_BAMBOO_ACTIVATION_BODY");
    }
    let (status, error, _) = request_headers(
        &state,
        "/gemini/v1beta/models/gemini-pro:generateContent",
        gemini_body(),
        &headers,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    assert_eq!(error_reason(&error), "UNSUPPORTED_BAMBOO_ACTIVATION_BODY");
    let incomplete = headers
        .iter()
        .filter(|(name, _)| *name != "Bamboo-Input-Id")
        .cloned()
        .collect::<Vec<_>>();
    let (status, error, _) = request_headers(&state, GEMINI, gemini_body(), &incomplete).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    assert_eq!(error_reason(&error), "INVALID_BAMBOO_ACTIVATION");
    assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
    assert_eq!(state.session_inbox.inspect(id).await.unwrap().pending, 1);

    provider.release.notify_one();
    let (status, reply, _) = request_headers(&state, GEMINI, gemini_body(), &headers).await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["candidates"][0]["finishReason"], "STOP");
    assert!(reply.get("usageMetadata").is_none());
    let (_, mut stream) = open_stream(&state, &headers).await;
    let replay = next_response(&mut stream).await.unwrap();
    assert_eq!(text(&reply), text(&replay));
    let terminal = next_response(&mut stream).await.unwrap();
    assert_eq!(terminal["candidates"][0]["finishReason"], "STOP");
    assert!(terminal.get("usageMetadata").is_none());
    assert!(next_response(&mut stream).await.is_none());
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
}

#[actix_web::test]
async fn selected_gemini_completion_preserves_scoped_refusals_with_gemini_error_shapes() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = CompletionProvider::new(None, false);
    let state = ReceiptApi::Gemini
        .state(home.path(), provider.clone())
        .await;
    let id = "gemini-completion-access";
    seed(&state, id).await;
    let input = chat(&state, id, "An owned input").await;
    let headers = completion_headers(&input, "gemini-scoped-caller", id);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::configure_routes),
    )
    .await;
    let token = state
        .codex_run_tokens
        .issue("gemini-completion-worker")
        .unwrap();
    let mut local = test::TestRequest::post()
        .uri(STREAM)
        .peer_addr("127.0.0.1:5700".parse().unwrap())
        .insert_header(("Authorization", format!("Bearer {}", token.token)))
        .set_json(gemini_body());
    let mut remote = test::TestRequest::post()
        .uri(GEMINI)
        .peer_addr("203.0.113.4:5700".parse().unwrap())
        .insert_header(("Host", "remote.example"))
        .set_json(gemini_body());
    for (name, value) in &headers {
        local = local.insert_header((*name, value.as_str()));
        remote = remote.insert_header((*name, value.as_str()));
    }
    for (request, status, name) in [
        (local, StatusCode::UNAUTHORIZED, "UNAUTHENTICATED"),
        (remote, StatusCode::FORBIDDEN, "PERMISSION_DENIED"),
    ] {
        let response = test::call_service(&app, request.to_request()).await;
        assert_eq!(response.status(), status);
        assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
        let error: Value = test::read_body_json(response).await;
        assert_eq!(error["error"]["code"], status.as_u16());
        assert_eq!(error["error"]["status"], name);
        assert!(error.get("candidates").is_none(), "{error}");
    }
    assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
    assert_eq!(state.session_inbox.inspect(id).await.unwrap().pending, 1);
}

#[actix_web::test]
async fn selected_gemini_completion_streams_cancellation_and_provider_failure_without_stop() {
    let _proof = HTTP_PROOF.lock().await;
    for (fail, reason, expected) in [
        (false, "SELECTED_RUN_CANCELLED", StatusCode::CONFLICT),
        (
            true,
            "SELECTED_RUN_FAILED",
            StatusCode::INTERNAL_SERVER_ERROR,
        ),
    ] {
        let home = tempfile::tempdir().unwrap();
        let provider = CompletionProvider::new(None, fail);
        let state = ReceiptApi::Gemini
            .state(home.path(), provider.clone())
            .await;
        let id = "gemini-completion-terminal";
        seed(&state, id).await;
        let input = chat(&state, id, "GEMINI_TERMINAL_PROOF").await;
        let headers = completion_headers(&input, "gemini-terminal", id);
        let (response_headers, mut stream) = open_stream(&state, &headers).await;
        let run = run_id(&response_headers);
        let live = next_response(&mut stream).await.unwrap();
        assert_eq!(live["responseId"], run);
        assert_eq!(text(&live), "Visible α for GEMINI_TERMINAL_PROOF");
        assert!(live["candidates"][0].get("finishReason").is_none());
        if fail {
            provider.release.notify_one();
        } else {
            let (status, reply, _) = request_headers(
                &state,
                &format!("/api/v1/sessions/{id}/stop"),
                json!({}),
                &[("Bamboo-Run-Id", run.into())],
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{reply}");
        }
        let error = next_response(&mut stream).await.unwrap();
        assert_eq!(error_reason(&error), reason);
        assert_eq!(error["error"]["code"], expected.as_u16());
        assert!(error.get("candidates").is_none(), "{error}");
        assert!(!error.to_string().contains("GEMINI_PRIVATE_PROVIDER_ERROR"));
        assert!(next_response(&mut stream).await.is_none());

        let (status, reply, headers) =
            request_headers(&state, GEMINI, gemini_body(), &headers).await;
        assert_eq!(status, expected, "{reply}");
        assert_eq!(reply, error);
        assert_eq!(run_id(&headers), run);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    }
}
