//! Bounded text completion through the existing managed provider transport.

use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use bamboo_domain::{Message, ProviderTranscriptItemKind, ReasoningEffort, TokenUsage};
use futures::{future::BoxFuture, StreamExt};
use reqwest::{Client, RequestBuilder, Response};
use tokio::time::{timeout, timeout_at, Instant};

use crate::{
    provider::{scope_completion_diagnostics, CompletionDiagnostics, LLMError},
    retry::WorkPhysicalRequest,
    work_usage::{ObservedWorkUsage, WorkUsage, POST_DONE_USAGE_TIMEOUT},
    LLMChunk, LLMProvider, LLMRequestOptions,
};

const MAX_TEXT_BYTES: usize = 64 * 1024;
const MAX_STREAM_FRAMES: usize = 65_536;
pub(crate) const MAX_BODY_BYTES: usize = 1024 * 1024;
const MAX_REQUEST_TIME: Duration = Duration::from_secs(60);
const SESSION_CATEGORY_SUGGESTION: &str = "session_category_suggestion";
const CORRECTION_INTENT: &str = "correction_intent";
const PERSONAL_FOLLOWUP: &str = "personal_followup";
const PROJECT_GOAL: &str = "project_goal";

tokio::task_local! {
    static WORK_TEXT: Dispatch;
}

pub type Admission = Arc<dyn Fn() -> BoxFuture<'static, crate::provider::Result<()>> + Send + Sync>;

#[derive(Clone)]
struct Dispatch {
    client: Client,
    direct_magpie: Client,
    admit: Admission,
    admission_refused: Arc<AtomicBool>,
    physical_send_started: Arc<AtomicBool>,
}

pub(crate) fn active() -> bool {
    WORK_TEXT.try_with(|_| ()).is_ok()
}

pub(crate) async fn send(request: RequestBuilder) -> crate::provider::Result<Response> {
    let (client, mut request) = crate::http_client::build_provider_request(request)?;
    let gateway = crate::magpie::prepare(&mut request);
    let client = match WORK_TEXT.try_with(Clone::clone) {
        Ok(dispatch) => {
            if let Err(error) = (dispatch.admit)().await {
                dispatch.admission_refused.store(true, Ordering::Release);
                return Err(error);
            }
            dispatch
                .physical_send_started
                .store(true, Ordering::Release);
            if gateway.is_some() {
                dispatch.direct_magpie
            } else {
                dispatch.client
            }
        }
        Err(_) if crate::retry::non_replayable_recovery() => {
            let body = request
                .body()
                .and_then(reqwest::Body::as_bytes)
                .ok_or_else(|| {
                    LLMError::RequestFailed("recovery requires a buffered request body".into())
                })?
                .to_vec();
            // Prevent a custom client from replaying the inference POST on a
            // transport retry or a redirect that preserves the request body.
            request
                .headers_mut()
                .insert(reqwest::header::CONTENT_LENGTH, body.len().into());
            *request.body_mut() = Some(reqwest::Body::wrap_stream(futures::stream::once(async {
                Ok::<_, std::io::Error>(body)
            })));
            gateway.unwrap_or(client)
        }
        Err(_) => gateway.unwrap_or(client),
    };
    if let Some(diagnostics) = crate::provider::current_completion_diagnostics() {
        diagnostics.mark_transport_started();
    }
    let response = client.execute(request).await?;
    crate::http_client::observe_provider_response(&response);
    Ok(response)
}

/// A separate HTTP pool for reserved text calls. The configured provider
/// continues to build the request and parse its native reply.
pub struct WorkTextClient {
    normal: Client,
    direct_magpie: Client,
}

impl WorkTextClient {
    pub fn from_config(config: &crate::Config) -> crate::provider::Result<Self> {
        Ok(Self {
            normal: crate::http_client::build_work_text_client(config)?,
            direct_magpie: crate::http_client::build_direct_gateway_client(true)?,
        })
    }
}

pub struct Request<'a> {
    pub model: &'a str,
    pub messages: &'a [Message],
    pub input_cap: u32,
    pub output_cap: u32,
    pub remaining: Duration,
}

#[derive(Debug, PartialEq, Eq)]
pub enum WorkTextReply {
    Complete {
        text: Option<String>,
        exact_usage: Option<TokenUsage>,
    },
    OverCap(ObservedWorkUsage),
    /// A retained Host proof explicitly refused the only model send.
    NotSent,
    Unknown,
}

/// Facts from this one transport call, without provider text or errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkTextObservations {
    pub reasoning_seen: bool,
    /// UTF-8 bytes of ordinary text before Done, including rejected text.
    pub text_bytes: usize,
    pub unexpected_tools: bool,
    pub invalid_single_answer: bool,
    pub text_overflow: bool,
    /// CompletionDiagnostics retains only recognized codes or other/unavailable.
    pub finish_reason: &'static str,
}

impl Default for WorkTextObservations {
    fn default() -> Self {
        Self {
            reasoning_seen: false,
            text_bytes: 0,
            unexpected_tools: false,
            invalid_single_answer: false,
            text_overflow: false,
            finish_reason: "unavailable",
        }
    }
}

/// Consume one already admitted text-only request through a Host-managed
/// provider. Run the Host's exact admission proof at the physical send
/// boundary, including after asynchronous provider bootstrap.
pub async fn complete(
    client: &WorkTextClient,
    provider: &dyn LLMProvider,
    request: Request<'_>,
    admit: Admission,
) -> WorkTextReply {
    let mut observations = WorkTextObservations::default();
    let reply = complete_with_options(
        client,
        provider,
        request,
        admit,
        LLMRequestOptions {
            request_purpose: Some("semantic_patrol".into()),
            ..Default::default()
        },
        &mut observations,
    )
    .await;
    match reply {
        WorkTextReply::NotSent => WorkTextReply::Unknown,
        other => other,
    }
}

/// Summarize one Project Work through the bounded text-only Host transport.
pub async fn project_scan(
    client: &WorkTextClient,
    provider: &dyn LLMProvider,
    request: Request<'_>,
    admit: Admission,
    effort: Option<ReasoningEffort>,
) -> WorkTextReply {
    complete_with_options(
        client,
        provider,
        request,
        admit,
        LLMRequestOptions {
            request_purpose: Some("project_scan".into()),
            reasoning_effort: effort,
            ..Default::default()
        },
        &mut WorkTextObservations::default(),
    )
    .await
}

/// One explicit Work review over the same bounded managed transport. The role
/// selection supplies the admitted provider and its configured effort.
pub async fn review(
    client: &WorkTextClient,
    provider: &dyn LLMProvider,
    request: Request<'_>,
    admit: Admission,
    effort: Option<ReasoningEffort>,
) -> WorkTextReply {
    review_diagnosed(client, provider, request, admit, effort)
        .await
        .0
}

/// Preserve the original reply and its conservative usage classification,
/// returning only request-scoped, payload-free output observations alongside it.
pub async fn review_diagnosed(
    client: &WorkTextClient,
    provider: &dyn LLMProvider,
    request: Request<'_>,
    admit: Admission,
    effort: Option<ReasoningEffort>,
) -> (WorkTextReply, WorkTextObservations) {
    let mut observations = WorkTextObservations::default();
    let reply = complete_with_options(
        client,
        provider,
        request,
        admit,
        LLMRequestOptions {
            request_purpose: Some("work_review".into()),
            reasoning_effort: effort,
            ..Default::default()
        },
        &mut observations,
    )
    .await;
    (reply, observations)
}

/// Complete one stateless Project category suggestion through the single-send transport.
pub async fn session_category_suggestion(
    client: &WorkTextClient,
    provider: &dyn LLMProvider,
    request: Request<'_>,
) -> (WorkTextReply, WorkTextObservations) {
    single_answer(
        client,
        provider,
        request,
        SESSION_CATEGORY_SUGGESTION,
        Arc::new(|| Box::pin(async { Ok(()) })),
    )
    .await
}

/// One opt-in stateless nomination. Keep the managed provider's native
/// answer boundaries and tool observations even when it merges text.
pub async fn correction_intent(
    client: &WorkTextClient,
    provider: &dyn LLMProvider,
    request: Request<'_>,
) -> (WorkTextReply, WorkTextObservations) {
    single_answer(
        client,
        provider,
        request,
        CORRECTION_INTENT,
        Arc::new(|| Box::pin(async { Ok(()) })),
    )
    .await
}

/// A private follow-up consumes one reservation, never a redirect or retry.
/// The Host revalidates the specific owner and source at physical send time.
pub async fn personal_followup(
    client: &WorkTextClient,
    provider: &dyn LLMProvider,
    request: Request<'_>,
    admit: Admission,
) -> (WorkTextReply, WorkTextObservations) {
    single_answer(client, provider, request, PERSONAL_FOLLOWUP, admit).await
}

/// A Project Manager check has the same one-send and no-tools contract as a personal follow-up.
pub async fn project_goal(
    client: &WorkTextClient,
    provider: &dyn LLMProvider,
    request: Request<'_>,
    admit: Admission,
) -> (WorkTextReply, WorkTextObservations) {
    single_answer(client, provider, request, PROJECT_GOAL, admit).await
}

async fn single_answer(
    client: &WorkTextClient,
    provider: &dyn LLMProvider,
    request: Request<'_>,
    purpose: &'static str,
    admit: Admission,
) -> (WorkTextReply, WorkTextObservations) {
    let mut observations = WorkTextObservations::default();
    let reply = complete_with_options(
        client,
        provider,
        request,
        admit,
        LLMRequestOptions {
            request_purpose: Some(purpose.into()),
            reasoning_effort: Some(ReasoningEffort::Disabled),
            ..Default::default()
        },
        &mut observations,
    )
    .await;
    (reply, observations)
}

async fn complete_with_options(
    client: &WorkTextClient,
    provider: &dyn LLMProvider,
    request: Request<'_>,
    admit: Admission,
    options: LLMRequestOptions,
    observations: &mut WorkTextObservations,
) -> WorkTextReply {
    let Request {
        model,
        messages,
        input_cap,
        output_cap,
        remaining,
    } = request;
    if input_cap == 0 || output_cap == 0 || remaining.is_zero() {
        return WorkTextReply::Unknown;
    }
    let transport = WorkPhysicalRequest::default();
    let admission_refused = Arc::new(AtomicBool::new(false));
    let physical_send_started = Arc::new(AtomicBool::new(false));
    let require_finish = matches!(
        options.request_purpose.as_deref(),
        Some(CORRECTION_INTENT | PERSONAL_FOLLOWUP | PROJECT_GOAL)
    );
    let single_answer =
        require_finish || options.request_purpose.as_deref() == Some(SESSION_CATEGORY_SUGGESTION);
    let completion = if single_answer {
        CompletionDiagnostics::for_single_answer()
    } else {
        CompletionDiagnostics::default()
    };
    let reply = scope_completion_diagnostics(
        completion.clone(),
        timeout(
            remaining.min(MAX_REQUEST_TIME),
            WORK_TEXT.scope(
                Dispatch {
                    client: client.normal.clone(),
                    direct_magpie: client.direct_magpie.clone(),
                    admit,
                    admission_refused: admission_refused.clone(),
                    physical_send_started: physical_send_started.clone(),
                },
                transport.scope(async {
                    let Ok(mut stream) = provider
                        .chat_stream_with_options(
                            messages,
                            &[],
                            Some(output_cap),
                            model,
                            Some(&options),
                        )
                        .await
                    else {
                        return WorkTextReply::Unknown;
                    };
                    let mut usage = WorkUsage::default();
                    let mut text = Some(String::new());
                    let mut trailer_deadline = None;
                    for frame in 0..MAX_STREAM_FRAMES {
                        if frame % 64 == 0 {
                            tokio::task::yield_now().await;
                        }
                        let next = if let Some(deadline) = trailer_deadline {
                            if Instant::now() >= deadline {
                                return WorkTextReply::Unknown;
                            }
                            match timeout_at(deadline, stream.next()).await {
                                Ok(next) => next,
                                Err(_) => return WorkTextReply::Unknown,
                            }
                        } else {
                            stream.next().await
                        };
                        let chunk = match next {
                            Some(Ok(chunk)) => chunk,
                            None if usage.is_done() => {
                                return WorkTextReply::Complete {
                                    text: text.filter(|text| !text.is_empty()),
                                    exact_usage: usage.exact(),
                                };
                            }
                            _ => return WorkTextReply::Unknown,
                        };
                        let after_done = usage.is_done();
                        usage.observe(&chunk);
                        if let Some(report) = usage.over_cap(input_cap, output_cap) {
                            return WorkTextReply::OverCap(report);
                        }
                        match chunk {
                            LLMChunk::Done => {
                                if require_finish && after_done {
                                    observations.invalid_single_answer = true;
                                }
                                trailer_deadline.get_or_insert_with(|| {
                                    Instant::now() + POST_DONE_USAGE_TIMEOUT
                                });
                            }
                            LLMChunk::Token(token) if !after_done => {
                                observations.text_bytes =
                                    observations.text_bytes.saturating_add(token.len());
                                if let Some(output) = &mut text {
                                    if token.len() <= MAX_TEXT_BYTES - output.len() {
                                        output.push_str(&token);
                                    } else {
                                        observations.text_overflow = true;
                                        text = None;
                                    }
                                }
                            }
                            LLMChunk::Token(token) if single_answer && !token.is_empty() => {
                                observations.invalid_single_answer = true;
                            }
                            LLMChunk::ReasoningToken(token) if !after_done && !token.is_empty() => {
                                observations.reasoning_seen = true;
                            }
                            LLMChunk::ToolCalls(_) | LLMChunk::ToolCallsIndexed(_) => {
                                observations.unexpected_tools = true;
                                text = None;
                            }
                            LLMChunk::ProviderTranscriptItem(item)
                                if single_answer
                                    && (item.kind().is_discovery()
                                        || matches!(
                                            item.kind(),
                                            ProviderTranscriptItemKind::OpenAiFunctionCall
                                                | ProviderTranscriptItemKind::AnthropicToolUse
                                        )) =>
                            {
                                observations.unexpected_tools = true;
                            }
                            _ => {}
                        }
                    }
                    WorkTextReply::Unknown
                }),
            ),
        ),
    )
    .await
    .unwrap_or(WorkTextReply::Unknown);
    if single_answer {
        observations.invalid_single_answer |= completion.invalid_single_answer();
        observations.unexpected_tools |= completion.saw_provider_tool();
    }
    observations.finish_reason = completion.finish_reason();
    // A synthetic provider can signal completion with Done alone. For a
    // physical request, also require a native finish reason.
    if require_finish
        && physical_send_started.load(Ordering::Acquire)
        && observations.finish_reason == "unavailable"
    {
        observations.invalid_single_answer = true;
    }
    if reply == WorkTextReply::Unknown
        && admission_refused.load(Ordering::Acquire)
        && !physical_send_started.load(Ordering::Acquire)
    {
        WorkTextReply::NotSent
    } else {
        reply
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{http_client::build_http_client, Config, OpenAIProvider};
    use wiremock::{
        matchers::{method, path},
        Mock, MockServer, ResponseTemplate,
    };

    fn allow() -> Admission {
        Arc::new(|| Box::pin(async { Ok(()) }))
    }

    async fn run(server: &MockServer, input_cap: u32) -> WorkTextReply {
        let client = build_http_client(&Config::default()).unwrap();
        let provider = OpenAIProvider::new("controlled-key")
            .with_client(client)
            .with_base_url(server.uri());
        complete(
            &WorkTextClient::from_config(&Config::default()).unwrap(),
            &provider,
            Request {
                model: "configured-model",
                messages: &[Message::user("Evidence")],
                input_cap,
                output_cap: 64,
                remaining: Duration::from_secs(5),
            },
            allow(),
        )
        .await
    }

    #[tokio::test]
    async fn reads_exact_usage_from_the_existing_chat_transport() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                concat!(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"advice\"}}]}\n\n",
                    "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":12,",
                    "\"completion_tokens\":3,\"total_tokens\":15}}\n\n",
                    "data: [DONE]\n\n",
                ),
                "text/event-stream",
            ))
            .expect(1)
            .mount(&server)
            .await;
        assert_eq!(
            run(&server, 20).await,
            WorkTextReply::Complete {
                text: Some("advice".into()),
                exact_usage: Some(TokenUsage {
                    prompt_tokens: 12,
                    completion_tokens: 3,
                    total_tokens: 15,
                }),
            }
        );
        let requests = server.received_requests().await.unwrap();
        let body: serde_json::Value = requests[0].body_json().unwrap();
        assert_eq!(body["model"], "configured-model");
        assert_eq!(body["max_tokens"], 64);
        assert!(body["tools"].is_null() || body["tools"].as_array().is_some_and(Vec::is_empty));
        assert_eq!(body["stream_options"]["include_usage"], true);
    }

    #[tokio::test]
    async fn a_reservation_cannot_follow_a_redirect_or_retry_a_rate_limit() {
        for status in [307, 429] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/chat/completions"))
                .respond_with(
                    ResponseTemplate::new(status)
                        .insert_header("Location", format!("{}/second", server.uri())),
                )
                .expect(1)
                .mount(&server)
                .await;
            assert_eq!(run(&server, 20).await, WorkTextReply::Unknown);
            assert_eq!(server.received_requests().await.unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn proactive_checks_are_single_send_and_reject_patched_tools() {
        for purpose in [PERSONAL_FOLLOWUP, PROJECT_GOAL] {
            let client = WorkTextClient::from_config(&Config::default()).unwrap();
            for (status, patched, authorized) in [
                (307, false, true),
                (308, false, true),
                (503, false, true),
                (200, true, true),
                (200, false, false),
            ] {
                let server = MockServer::start().await;
                Mock::given(method("POST"))
                    .respond_with(
                        ResponseTemplate::new(status)
                            .insert_header("Location", format!("{}/second", server.uri())),
                    )
                    .mount(&server)
                    .await;
                let overrides = patched.then(|| {
                    serde_json::from_value(serde_json::json!({
                        "common":{"body_patch":[
                            {"path":"tools","op":"set","value":[{"type":"web_search"}]},
                            {"path":"tool_choice","op":"set","value":"required"}
                        ]}
                    }))
                    .unwrap()
                });
                let provider = OpenAIProvider::new("controlled-key")
                    .with_base_url(server.uri())
                    .with_request_overrides(overrides);
                let admission: Admission = if authorized {
                    allow()
                } else {
                    Arc::new(|| {
                        Box::pin(async { Err(LLMError::RequestFailed("withdrawn".into())) })
                    })
                };
                let (reply, _) = single_answer(
                    &client,
                    &provider,
                    Request {
                        model: "configured-model",
                        messages: &[Message::user("Private facts")],
                        input_cap: 1024,
                        output_cap: 128,
                        remaining: Duration::from_secs(5),
                    },
                    purpose,
                    admission,
                )
                .await;
                assert_eq!(
                    reply,
                    if authorized {
                        WorkTextReply::Unknown
                    } else {
                        WorkTextReply::NotSent
                    }
                );
                let requests = server.received_requests().await.unwrap();
                assert_eq!(
                    requests.len(),
                    usize::from(!patched && authorized),
                    "{status}"
                );
                for request in requests {
                    let body: serde_json::Value = request.body_json().unwrap();
                    // OpenAI-compatible chat serializes an empty tools array.
                    assert!(
                        body["tools"].is_null()
                            || body["tools"].as_array().is_some_and(Vec::is_empty)
                    );
                    assert!(body["tool_choice"].is_null());
                }
            }
        }
    }

    #[tokio::test]
    async fn oversized_raw_sse_cannot_reach_a_valid_terminal() {
        let server = MockServer::start().await;
        let body = format!(
            ": {}\n\ndata: {{\"choices\":[],\"usage\":{{\"prompt_tokens\":12,\"completion_tokens\":3}}}}\n\ndata: [DONE]\n\n",
            "x".repeat(MAX_BODY_BYTES),
        );
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream"))
            .expect(1)
            .mount(&server)
            .await;
        assert_eq!(run(&server, 20).await, WorkTextReply::Unknown);
    }

    #[tokio::test]
    async fn idle_stream_stops_at_its_request_timeout() {
        struct Idle;

        #[async_trait::async_trait]
        impl LLMProvider for Idle {
            async fn chat_stream(
                &self,
                _: &[Message],
                _: &[bamboo_domain::ToolSchema],
                _: Option<u32>,
                _: &str,
            ) -> crate::provider::Result<crate::LLMStream> {
                Ok(Box::pin(futures::stream::pending()))
            }
        }

        let remaining = Duration::from_millis(20);
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            complete(
                &WorkTextClient::from_config(&Config::default()).unwrap(),
                &Idle,
                Request {
                    model: "idle",
                    messages: &[],
                    input_cap: 100,
                    output_cap: 10,
                    remaining,
                },
                allow(),
            ),
        )
        .await;
        assert_eq!(result.unwrap(), WorkTextReply::Unknown);
    }

    #[tokio::test]
    async fn review_reports_positive_refusal_before_the_physical_request() {
        let server = MockServer::start().await;
        let provider = OpenAIProvider::new("controlled-key").with_base_url(server.uri());
        let admission: Admission = Arc::new(|| {
            Box::pin(async { Err(crate::LLMError::Auth("controlled refusal".into())) })
        });
        let reply = review(
            &WorkTextClient::from_config(&Config::default()).unwrap(),
            &provider,
            Request {
                model: "review",
                messages: &[Message::user("bounded evidence")],
                input_cap: 100,
                output_cap: 10,
                remaining: Duration::from_secs(1),
            },
            admission,
            Some(ReasoningEffort::Low),
        )
        .await;
        assert_eq!(reply, WorkTextReply::NotSent);
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    async fn diagnosed(server: &MockServer) -> (WorkTextReply, WorkTextObservations) {
        let provider = OpenAIProvider::new("controlled-key").with_base_url(server.uri());
        review_diagnosed(
            &WorkTextClient::from_config(&Config::default()).unwrap(),
            &provider,
            Request {
                model: "configured-model",
                messages: &[Message::user("recorded Work")],
                input_cap: 8192,
                output_cap: 1024,
                remaining: Duration::from_secs(3),
            },
            allow(),
            Some(ReasoningEffort::Max),
        )
        .await
    }

    #[tokio::test]
    async fn concurrent_review_diagnostics_preserve_known_usage_without_retaining_reasoning() {
        let first = MockServer::start().await;
        let second = MockServer::start().await;
        let ordinary = r#"{"summary":"已核对记录"}"#;
        for (server, delta, finish) in [
            (
                &first,
                serde_json::json!({"reasoning_content":"Private reasoning never becomes advice or a diagnostic payload."}),
                "length",
            ),
            (&second, serde_json::json!({"content":ordinary}), "stop"),
        ] {
            let body = format!(
                "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
                serde_json::json!({"choices":[{"delta":delta,"finish_reason":finish}]}),
                serde_json::json!({"choices":[],"usage":{"prompt_tokens":726,"completion_tokens":4,"total_tokens":730}})
            );
            Mock::given(method("POST"))
                .and(path("/chat/completions"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_raw(body, "text/event-stream")
                        .set_delay(Duration::from_millis(25)),
                )
                .expect(1)
                .mount(server)
                .await;
        }
        let ((reasoning_reply, reasoning), (text_reply, text)) =
            tokio::join!(diagnosed(&first), diagnosed(&second));
        assert_eq!(
            reasoning_reply,
            WorkTextReply::Complete {
                text: None,
                exact_usage: Some(TokenUsage {
                    prompt_tokens: 726,
                    completion_tokens: 4,
                    total_tokens: 730
                })
            }
        );
        assert!(reasoning.reasoning_seen);
        assert_eq!(reasoning.text_bytes, 0);
        assert_eq!(reasoning.finish_reason, "length");
        assert!(!format!("{reasoning:?}").contains("Private reasoning"));
        assert_eq!(
            text_reply,
            WorkTextReply::Complete {
                text: Some(ordinary.into()),
                exact_usage: Some(TokenUsage {
                    prompt_tokens: 726,
                    completion_tokens: 4,
                    total_tokens: 730
                })
            }
        );
        assert!(!text.reasoning_seen);
        assert_eq!(text.text_bytes, ordinary.len());
        assert_eq!(text.finish_reason, "stop");
        for server in [&first, &second] {
            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), 1);
            let body: serde_json::Value = requests[0].body_json().unwrap();
            assert_eq!(body["model"], "configured-model");
            assert_eq!(body["reasoning_effort"], "max");
            assert_eq!(body["max_completion_tokens"], 1024);
            assert!(body.get("max_tokens").is_none());
        }
    }

    #[tokio::test]
    async fn output_observations_keep_empty_reasoning_and_oversized_text_distinct() {
        for (reasoning, content) in [
            ("", "small".into()),
            (
                "checked",
                r#"{"summary":"Verified after reasoning."}"#.into(),
            ),
            ("checked", "x".repeat(MAX_TEXT_BYTES + 1)),
        ] {
            let server = MockServer::start().await;
            let body = format!(
                "data: {}\n\ndata: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
                serde_json::json!({"choices":[{"delta":{"reasoning_content":reasoning}}]}),
                serde_json::json!({"choices":[{"delta":{"content":content},"finish_reason":"untrusted private reason"}]}),
                serde_json::json!({"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":3,"total_tokens":15}})
            );
            Mock::given(method("POST"))
                .and(path("/chat/completions"))
                .respond_with(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream"))
                .expect(1)
                .mount(&server)
                .await;
            let (reply, observed) = diagnosed(&server).await;
            assert_eq!(observed.reasoning_seen, !reasoning.is_empty());
            assert_eq!(observed.text_bytes, content.len());
            assert_eq!(observed.text_overflow, content.len() > MAX_TEXT_BYTES);
            assert_eq!(observed.finish_reason, "other");
            assert!(!format!("{observed:?}").contains("private"));
            assert_eq!(
                reply,
                WorkTextReply::Complete {
                    text: (content.len() <= MAX_TEXT_BYTES).then_some(content),
                    exact_usage: Some(TokenUsage {
                        prompt_tokens: 12,
                        completion_tokens: 3,
                        total_tokens: 15
                    }),
                }
            );
        }
    }

    #[tokio::test]
    async fn authorization_revoked_during_provider_bootstrap_blocks_the_physical_send() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::sync::Notify;

        struct Bootstrap<'a> {
            inner: OpenAIProvider,
            entered: &'a Notify,
            resume: &'a Notify,
        }

        #[async_trait::async_trait]
        impl LLMProvider for Bootstrap<'_> {
            async fn chat_stream(
                &self,
                messages: &[Message],
                tools: &[bamboo_domain::ToolSchema],
                output: Option<u32>,
                model: &str,
            ) -> crate::provider::Result<crate::LLMStream> {
                self.entered.notify_one();
                self.resume.notified().await;
                self.inner.chat_stream(messages, tools, output, model).await
            }
        }

        let server = MockServer::start().await;
        let entered = Notify::new();
        let resume = Notify::new();
        let provider = Bootstrap {
            inner: OpenAIProvider::new("controlled-key").with_base_url(server.uri()),
            entered: &entered,
            resume: &resume,
        };
        let revoked = Arc::new(AtomicBool::new(false));
        let proof = revoked.clone();
        let guard: Admission = Arc::new(move || {
            let proof = proof.clone();
            Box::pin(async move {
                if proof.load(Ordering::SeqCst) {
                    return Err(crate::LLMError::RequestFailed("revoked".into()));
                }
                Ok(())
            })
        });
        let client = WorkTextClient::from_config(&Config::default()).unwrap();
        let messages = [Message::user("Scoped evidence")];
        let (result, ()) = tokio::join!(
            complete(
                &client,
                &provider,
                Request {
                    model: "configured-model",
                    messages: &messages,
                    input_cap: 100,
                    output_cap: 10,
                    remaining: Duration::from_secs(3),
                },
                guard
            ),
            async {
                entered.notified().await;
                revoked.store(true, Ordering::SeqCst);
                resume.notify_one();
            },
        );
        assert_eq!(result, WorkTextReply::Unknown);
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}
