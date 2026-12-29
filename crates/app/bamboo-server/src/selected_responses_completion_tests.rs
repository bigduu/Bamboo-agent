use super::*;

use std::time::Duration;

use actix_web::{dev::ServerHandle, HttpResponse, HttpServer};
use futures::StreamExt;
use reqwest::{Response, StatusCode as HttpStatus};

const MEASURED: &str = "SELECTED_RESPONSES_MEASURED";
const TOTALS_ONLY: &str = "SELECTED_RESPONSES_TOTALS_ONLY";
const PARTIAL_DETAILS: &str = "SELECTED_RESPONSES_PARTIAL_DETAILS";
const UNKNOWN: &str = "SELECTED_RESPONSES_UNKNOWN";
const CANCELLED: &str = "SELECTED_RESPONSES_CANCEL";
const FAILED: &str = "SELECTED_RESPONSES_FAIL";
const PREFIX: &str = "Visible α for ";
const SUFFIX: &str = " and finished β";

#[derive(Default)]
struct ResponsesProvider {
    calls: AtomicU64,
    release: Arc<tokio::sync::Notify>,
}

#[async_trait]
impl LLMProvider for ResponsesProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        _: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let prompt = last_user_input(messages)
            .expect("the configured provider receives the selected Native input")
            .content
            .clone();
        let prefix = [
            Ok(LLMChunk::ReasoningToken(
                "PRIVATE_RESPONSES_REASONING".into(),
            )),
            Ok(LLMChunk::Token(format!("{PREFIX}{prompt}"))),
        ];
        let release = Arc::clone(&self.release);
        let tail = futures::stream::once(async move {
            if let Err(error) = wait_for_provider_release(&release).await {
                return vec![Err(error)];
            }
            if prompt == FAILED {
                return vec![Err(LLMError::Auth("PRIVATE_RESPONSES_FAILURE".into()))];
            }
            let mut chunks = vec![Ok(LLMChunk::Token(SUFFIX.into()))];
            if [MEASURED, TOTALS_ONLY, PARTIAL_DETAILS].contains(&prompt.as_str()) {
                let has_details = prompt != TOTALS_ONLY;
                chunks.push(Ok(LLMChunk::ProviderUsage {
                    input_tokens: Some(17),
                    output_tokens: Some(5),
                    total_tokens: Some(22),
                    reasoning_tokens: has_details.then_some(1),
                    cache_creation_input_tokens: None,
                    cache_read_input_tokens: has_details.then_some(4),
                    cache_write_input_tokens: (prompt == MEASURED).then_some(0),
                }));
            }
            chunks.push(Ok(LLMChunk::Done));
            chunks
        })
        .flat_map(futures::stream::iter);
        Ok(Box::pin(futures::stream::iter(prefix).chain(tail)))
    }
}

struct SocketHost {
    base_url: String,
    client: reqwest::Client,
    server: ServerHandle,
}

impl SocketHost {
    fn start(state: &web::Data<AppState>, provider: &Arc<ResponsesProvider>) -> Self {
        let state = state.clone();
        let release = web::Data::from(Arc::clone(&provider.release));
        let http = HttpServer::new(move || {
            App::new()
                .app_data(state.clone())
                .app_data(release.clone())
                .route(
                    "/__test/provider/release",
                    web::post().to(|release: web::Data<tokio::sync::Notify>| async move {
                        release.notify_one();
                        HttpResponse::NoContent().finish()
                    }),
                )
                .configure(crate::configure_routes)
        })
        .workers(1)
        .bind(("127.0.0.1", 0))
        .unwrap();
        let base_url = format!("http://{}", http.addrs()[0]);
        let running = http.run();
        let server = running.handle();
        actix_web::rt::spawn(running);
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(45))
            .build()
            .unwrap();
        Self {
            base_url,
            client,
            server,
        }
    }

    async fn request(&self, headers: &[(&str, String)], streaming: bool) -> Response {
        let request = self
            .client
            .post(format!("{}{RESPONSES}", self.base_url))
            .json(&json!({"model": "bamboo-agent", "input": [], "stream": streaming}));
        headers
            .iter()
            .fold(request, |request, (key, value)| request.header(*key, value))
            .send()
            .await
            .unwrap()
    }

    async fn stop_run(&self, id: &str, run: &str) {
        let result = self
            .client
            .post(format!("{}/api/v1/sessions/{id}/stop", self.base_url))
            .header("Bamboo-Run-Id", run)
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(result.status(), HttpStatus::OK);
    }
}

fn completion_headers(input: &Value, key: &str, id: &str) -> Vec<(&'static str, String)> {
    let mut headers = receipt_headers(input, key);
    headers.push(("Bamboo-Activation", "completion".into()));
    headers.push(("Bamboo-Session-Id", id.into()));
    headers
}

struct Frames {
    response: Response,
    pending: Vec<u8>,
}

impl Frames {
    fn open(response: Response) -> (String, Self) {
        assert_eq!(response.status(), HttpStatus::OK);
        assert_eq!(response.headers()["content-type"], "text/event-stream");
        assert_eq!(response.headers()["cache-control"], "no-store");
        let run = response.headers()["bamboo-run-id"].to_str().unwrap().into();
        (
            run,
            Self {
                response,
                pending: Vec::new(),
            },
        )
    }

    async fn next(&mut self) -> Option<Value> {
        loop {
            if let Some(end) = self.pending.windows(2).position(|bytes| bytes == b"\n\n") {
                let frame = self.pending.drain(..end + 2).collect::<Vec<_>>();
                let text = std::str::from_utf8(&frame).unwrap();
                let Some(data) = text.lines().find_map(|line| line.strip_prefix("data: ")) else {
                    assert!(text.starts_with(':'));
                    continue;
                };
                if data == "[DONE]" {
                    return Some(json!("[DONE]"));
                }
                let value: Value = serde_json::from_str(data).unwrap();
                assert_eq!(
                    text.lines().next().unwrap().strip_prefix("event: "),
                    value["type"].as_str()
                );
                return Some(value);
            }
            let Some(chunk) = self.response.chunk().await.unwrap() else {
                assert!(self.pending.is_empty(), "incomplete SSE frame");
                return None;
            };
            self.pending.extend_from_slice(&chunk);
        }
    }
}

async fn first_delta(stream: &mut Frames, run: &str, prompt: &str) {
    let mut frames = Vec::new();
    for (sequence, kind) in [
        "response.created",
        "response.in_progress",
        "response.output_item.added",
        "response.content_part.added",
        "response.output_text.delta",
    ]
    .into_iter()
    .enumerate()
    {
        let event = stream.next().await.unwrap();
        assert_eq!(event["type"], kind);
        assert_eq!(event["sequence_number"], sequence as u64);
        frames.push(event);
    }
    assert_eq!(frames[0]["response"]["id"], format!("resp_{run}"));
    assert_eq!(frames[0]["response"]["status"], "in_progress");
    assert_eq!(frames[0]["response"]["output"], json!([]));
    assert_eq!(frames[0]["response"]["tools"], json!([]));
    assert!(frames[0]["response"].get("usage").is_none());
    assert_eq!(frames[2]["item"]["id"], format!("msg_{run}"));
    assert_eq!(frames[3]["part"]["type"], "output_text");
    assert_eq!(frames[4]["delta"], format!("{PREFIX}{prompt}"));
    assert_eq!(frames[4]["logprobs"], json!([]));
}

#[actix_web::test]
async fn selected_responses_tcp_lifecycle_and_exact_replay() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = Arc::new(ResponsesProvider::default());
    let state = ReceiptApi::Responses
        .state(home.path(), provider.clone())
        .await;
    let id = "responses-completion-live";
    let key = "responses-exact-stream";
    seed(&state, id).await;
    let sibling = chat(&state, id, "UNSELECTED_RESPONSES_SIBLING").await;
    let input = chat(&state, id, MEASURED).await;
    let headers = completion_headers(&input, key, id);
    let host = SocketHost::start(&state, &provider);

    let (run, mut stream) = Frames::open(host.request(&headers, true).await);
    first_delta(&mut stream, &run, MEASURED).await;
    provider.release.notify_one();
    let mut terminal = None;
    for (sequence, kind) in [
        "response.output_text.delta",
        "response.output_text.done",
        "response.content_part.done",
        "response.output_item.done",
        "response.completed",
    ]
    .into_iter()
    .enumerate()
    {
        let event = stream.next().await.unwrap();
        assert_eq!(event["type"], kind);
        assert_eq!(event["sequence_number"], (sequence + 5) as u64);
        if sequence == 0 {
            assert_eq!(event["delta"], SUFFIX);
        }
        if kind == "response.completed" {
            terminal = Some(event["response"].clone());
        }
    }
    assert_eq!(stream.next().await.unwrap(), "[DONE]");
    assert!(stream.next().await.is_none());
    let terminal = terminal.unwrap();
    assert_eq!(terminal["status"], "completed");
    assert_eq!(terminal["id"], format!("resp_{run}"));
    assert_eq!(terminal["output"][0]["id"], format!("msg_{run}"));
    assert_eq!(
        terminal["output"][0]["content"][0]["text"],
        format!("{PREFIX}{MEASURED}{SUFFIX}")
    );
    assert_eq!(
        terminal["usage"],
        json!({"input_tokens":17,"output_tokens":5,"total_tokens":22,
            "input_tokens_details":{"cached_tokens":4,"cache_write_tokens":0},
            "output_tokens_details":{"reasoning_tokens":1}})
    );

    state.agent_runners.write().await.remove(id);
    let replay = host.request(&headers, false).await;
    assert_eq!(replay.status(), HttpStatus::OK);
    assert_eq!(replay.headers()["bamboo-run-id"], run.as_str());
    assert_eq!(replay.json::<Value>().await.unwrap(), terminal);
    assert!(!state
        .session_inbox
        .was_admitted(id, &durable_receipt(&sibling).id)
        .await
        .unwrap());
    assert!(!terminal.to_string().contains("PRIVATE_RESPONSES_REASONING"));

    // Remove the exact-run checkpoint inside this isolated fixture.
    let checkpoint = home.path().join("selected-run-output-v1");
    let records = std::fs::read_dir(checkpoint)
        .unwrap()
        .map(|record| record.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .collect::<Vec<_>>();
    assert_eq!(records.len(), 1);
    std::fs::remove_file(&records[0]).unwrap();
    let receipt = host
        .request(&activation_headers(&input, key, id), false)
        .await;
    assert_eq!(receipt.status(), HttpStatus::ACCEPTED);
    assert_eq!(receipt.json::<Value>().await.unwrap()["run_id"], run);
    let unavailable = host.request(&headers, false).await;
    assert_eq!(unavailable.status(), HttpStatus::GONE);
    assert_eq!(
        unavailable.json::<Value>().await.unwrap()["error"]["code"],
        "selected_output_unavailable"
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    host.server.stop(false).await;
}

#[actix_web::test]
async fn selected_responses_tcp_cancel_and_provider_failure_end_without_completion() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = Arc::new(ResponsesProvider::default());
    let state = ReceiptApi::Responses
        .state(home.path(), provider.clone())
        .await;
    let host = SocketHost::start(&state, &provider);
    for (id, prompt, status, code) in [
        (
            "responses-stop",
            CANCELLED,
            HttpStatus::CONFLICT,
            "selected_run_cancelled",
        ),
        (
            "responses-fail",
            FAILED,
            HttpStatus::INTERNAL_SERVER_ERROR,
            "selected_run_failed",
        ),
    ] {
        seed(&state, id).await;
        let input = chat(&state, id, prompt).await;
        let headers = completion_headers(&input, id, id);
        let (run, mut stream) = Frames::open(host.request(&headers, true).await);
        first_delta(&mut stream, &run, prompt).await;
        if prompt == CANCELLED {
            host.stop_run(id, &run).await;
        } else {
            provider.release.notify_one();
        }
        let terminal = stream.next().await.unwrap();
        assert_eq!(terminal["sequence_number"], 5);
        if prompt == CANCELLED {
            assert_eq!(terminal["type"], "error");
            assert_eq!(terminal["code"], code);
        } else {
            assert_eq!(terminal["type"], "response.failed");
            assert_eq!(terminal["response"]["id"], format!("resp_{run}"));
            assert_eq!(terminal["response"]["status"], "failed");
            assert_eq!(terminal["response"]["output"][0]["status"], "incomplete");
            assert_eq!(terminal["response"]["error"]["code"], "server_error");
        }
        assert!(stream.next().await.is_none());
        assert!(!terminal.to_string().contains("PRIVATE_RESPONSES_FAILURE"));
        state.agent_runners.write().await.remove(id);
        let replay = host.request(&headers, false).await;
        assert_eq!(replay.status(), status);
        assert_eq!(replay.headers()["bamboo-run-id"], run.as_str());
        assert_eq!(replay.json::<Value>().await.unwrap()["error"]["code"], code);
    }
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    host.server.stop(false).await;
}

#[actix_web::test]
async fn selected_responses_reports_only_measured_usage_and_rejects_caller_input() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = Arc::new(ResponsesProvider::default());
    let state = ReceiptApi::Responses
        .state(home.path(), provider.clone())
        .await;
    let host = SocketHost::start(&state, &provider);
    for (id, prompt) in [
        ("responses-no-usage", UNKNOWN),
        ("responses-totals", TOTALS_ONLY),
    ] {
        seed(&state, id).await;
        let input = chat(&state, id, prompt).await;
        let headers = completion_headers(&input, id, id);
        let empty = responses_body();
        for (field, value) in [
            ("model", json!("test-model")),
            (
                "input",
                json!([{"role":"user","content":"unauthorized new input"}]),
            ),
            ("previous_response_id", Value::Null),
            ("stream", Value::Null),
            ("tool_choice", json!("auto")),
        ] {
            let mut body = empty.clone();
            body[field] = value;
            let (status, body, _) = request_headers(&state, RESPONSES, body, &headers).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
            assert_eq!(body["error"]["type"], "invalid_request_error");
            assert_eq!(body["error"]["code"], "unsupported_bamboo_activation_body");
        }
        assert!(!state
            .session_inbox
            .was_admitted(id, &durable_receipt(&input).id)
            .await
            .unwrap());
        provider.release.notify_one();
        let result = host.request(&headers, false).await;
        assert_eq!(result.status(), HttpStatus::OK);
        let body = result.json::<Value>().await.unwrap();
        assert_eq!(body["status"], "completed");
        assert!(body.get("usage").is_none());
        if prompt == TOTALS_ONLY {
            assert_eq!(
                body["metadata"],
                json!({"bamboo_input_tokens":"17","bamboo_output_tokens":"5","bamboo_total_tokens":"22"})
            );
        } else {
            assert!(body.get("metadata").is_none());
        }
    }
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    host.server.stop(false).await;
}

#[actix_web::test]
async fn selected_responses_preserves_the_scoped_caller_boundary() {
    use bamboo_engine::external_agents::actor_adapter::CodexRunTokenAuthority as _;

    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = Arc::new(ResponsesProvider::default());
    let state = ReceiptApi::Responses
        .state(home.path(), provider.clone())
        .await;
    let id = "responses-completion-access";
    seed(&state, id).await;
    let input = chat(&state, id, MEASURED).await;
    let headers = completion_headers(&input, id, id);
    let token = state
        .codex_run_tokens
        .issue("responses-model-proxy")
        .unwrap();
    let mut scoped = headers.clone();
    scoped.push(("Authorization", format!("Bearer {}", token.token)));
    let (status, body, response_headers) =
        request_headers(&state, RESPONSES, responses_body(), &scoped).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["error"]["type"], "permission_error");
    assert_eq!(response_headers.get("cache-control").unwrap(), "no-store");
    state.codex_run_tokens.revoke(&token.token_id);
    let (status, body, _) = request_headers(&state, RESPONSES, responses_body(), &scoped).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    assert_eq!(body["error"]["type"], "authentication_error");
    assert!(!state
        .session_inbox
        .was_admitted(id, &durable_receipt(&input).id)
        .await
        .unwrap());
    assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
}

#[actix_web::test]
#[ignore = "requires the official OpenAI Python SDK via BAMBOO_RESPONSES_TEST_PYTHON"]
async fn selected_responses_official_sdk_over_http() {
    use std::process::Stdio;
    use tokio::io::AsyncWriteExt;

    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = Arc::new(ResponsesProvider::default());
    let state = ReceiptApi::Responses
        .state(home.path(), provider.clone())
        .await;
    let host = SocketHost::start(&state, &provider);
    let mut cases = serde_json::Map::new();
    for (name, prompt) in [
        ("measured", MEASURED),
        ("totals", TOTALS_ONLY),
        ("partial_details", PARTIAL_DETAILS),
        ("unknown", UNKNOWN),
        ("cancelled", CANCELLED),
        ("failed", FAILED),
    ] {
        let id = format!("responses-sdk-{name}");
        seed(&state, &id).await;
        let input = chat(&state, &id, prompt).await;
        let headers: std::collections::BTreeMap<_, _> =
            completion_headers(&input, &id, &id).into_iter().collect();
        cases.insert(
            name.into(),
            json!({"id": id, "prompt": prompt, "headers":headers}),
        );
    }
    let interpreter = std::env::var_os("BAMBOO_RESPONSES_TEST_PYTHON")
        .expect("set BAMBOO_RESPONSES_TEST_PYTHON to the SDK environment's Python executable");
    let mut child = tokio::process::Command::new(interpreter)
        .args(["-c", include_str!("selected_responses_sdk.py")])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let address = json!({"base_url":host.base_url,"cases":cases});
    child
        .stdin
        .take()
        .unwrap()
        .write_all(address.to_string().as_bytes())
        .await
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(120), child.wait_with_output())
        .await
        .expect("the loopback Responses SDK check timed out")
        .unwrap();
    assert!(
        result.status.success(),
        "official Responses SDK proof failed\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
    print!("{}", String::from_utf8_lossy(&result.stdout));
    assert_eq!(provider.calls.load(Ordering::SeqCst), 6);
    host.server.stop(false).await;
}
