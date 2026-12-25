use super::*;
use crate::retry::{observe_initial_http_retries, InitialHttpRetryObserver};
use futures::StreamExt;
use serde_json::json;
use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};

#[test]
fn authentication_and_access_denial_have_distinct_guidance() {
    let auth = anthropic_auth_error(reqwest::StatusCode::UNAUTHORIZED, "invalid API key".into())
        .to_string();
    assert!(auth.contains("HTTP 401") && auth.contains("Authentication was rejected"));
    let denied =
        anthropic_auth_error(reqwest::StatusCode::FORBIDDEN, "forbidden".into()).to_string();
    assert!(denied.contains("HTTP 403") && denied.contains("Access denied"));
    assert!(!denied.contains("API key"));
}

fn sse(body: impl Into<String>) -> ResponseTemplate {
    ResponseTemplate::new(200)
        .insert_header("content-type", "text/event-stream")
        .set_body_string(body.into())
}

fn gateway_error(error: Value) -> String {
    format!(
        "event: error\ndata: {}\n\n",
        json!({"type":"error","error":error})
    )
}

async fn open_stream(server: &MockServer, observer: Arc<InitialHttpRetryObserver>) -> LLMStream {
    let provider = AnthropicProvider::new("fixture-key").with_base_url(server.uri());
    observe_initial_http_retries(
        observer,
        provider.chat_stream(&[Message::user("one turn")], &[], Some(2048), "test-model"),
    )
    .await
    .unwrap()
}

async fn verify_gateway_retry(error: Value, expected: u16) {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(sse(format!(
            "event: ping\ndata: {{}}\n\n{}",
            gateway_error(error)
        )))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(sse("event: message_stop\ndata: {}\n\n"))
        .mount(&server)
        .await;
    let observer = Arc::new(InitialHttpRetryObserver::default());
    let stream = open_stream(&server, observer.clone()).await;
    let permit = observer.check_stream_retry().unwrap();
    let chunks = stream.collect::<Vec<_>>().await;
    assert!(observer.stream_retry_permit().is_none());
    let provider = AnthropicProvider::new("fixture-key").with_base_url(server.uri());
    let stale = permit
        .scope(provider.chat_stream(&[Message::user("one turn")], &[], Some(2048), "test-model"))
        .await;
    assert!(matches!(stale, Err(LLMError::RequestFailed(_))));
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2, "{chunks:?}");
    assert_eq!(requests[0].body, requests[1].body);
    assert_eq!(observer.last().unwrap().status, expected);
    assert!(matches!(
        chunks.as_slice(),
        [Ok(LLMChunk::TransportActivity), Ok(LLMChunk::Done)]
    ));
}

#[tokio::test]
async fn replacement_cannot_retry_a_lazy_opening_error_even_under_continuous_policy() {
    use crate::retry::{with_upstream_retry, UpstreamRetry};
    let server = MockServer::start().await;
    let error = gateway_error(json!({"type":"server_error","message":"Overloaded"}));
    Mock::given(method("POST"))
        .respond_with(sse(format!("event: message_start\ndata: {{}}\n\n{error}")))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(sse(error))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(sse("event: message_stop\ndata: {{}}\n\n"))
        .mount(&server)
        .await;

    let first = Arc::new(InitialHttpRetryObserver::default());
    let chunks = open_stream(&server, first.clone())
        .await
        .collect::<Vec<_>>()
        .await;
    assert!(matches!(chunks.last(), Some(Err(LLMError::Stream(_)))));
    let permit = first.check_stream_retry().unwrap();
    let replacement = Arc::new(InitialHttpRetryObserver::default());
    let mut stream = with_upstream_retry(
        UpstreamRetry::UntilCancelled,
        permit.scope(async { Ok(open_stream(&server, replacement.clone()).await) }),
    )
    .await
    .unwrap();
    assert!(first.stream_retry_permit().is_none());
    assert!(replacement.stream_retry_permit().is_none());
    assert!(matches!(
        stream.next().await,
        Some(Err(LLMError::RequestFailed(_)))
    ));
    assert!(replacement.last().is_none());
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn gateway_throttling_event_retries_before_output() {
    verify_gateway_retry(json!({"message":r#"gateway: id:1 event:error :HTTP_STATUS/429 data: {"code":"Throttling.ResourceExhausted","message":"Too many requests."}"#}),429).await;
}

#[tokio::test]
async fn gateway_dns_rejection_retries_before_output() {
    verify_gateway_retry(
        json!({"type":"api_error","message":"dial tcp: lookup gateway.example: no such host (502)"}),
        502,
    )
    .await;
}

#[tokio::test]
async fn gateway_server_error_event_retries_before_output() {
    verify_gateway_retry(json!({"code":"server_error","message":"<500> InternalError.Algo: engine abort","type":"api_error"}),500).await;
}

#[tokio::test]
async fn opening_service_overload_retries_with_reported_status() {
    verify_gateway_retry(
        json!({"type":"api_error","code":"ServiceOverloaded","status":429}),
        429,
    )
    .await;
    verify_gateway_retry(
        json!({"type":"api_error","code":"ServiceOverloaded","status":502}),
        502,
    )
    .await;
    verify_gateway_retry(
        json!({"type":"api_error","status":502,"message":"dial tcp: lookup example.invalid: no such host"}),
        502,
    )
    .await;
}

#[test]
fn gateway_codes_require_an_explicit_transient_error() {
    let classify = |error: Value| {
        stream_retry::transient_status(&json!({"type":"error","error":error})).map(|s| s.as_u16())
    };
    assert_eq!(
        stream_retry::transient_status(&json!({
            "type":"error","status":401,"error":{"type":"server_error","status_code":503}
        })),
        None
    );
    for code in [
        "Throttling",
        "ResourceExhausted",
        "ServiceOverloaded",
        "Throttling.ServiceOverloaded",
        "Throttling.ResourceExhausted",
        "rate_limit_error",
    ] {
        assert_eq!(classify(json!({"code":code})), Some(429));
    }
    assert_eq!(classify(json!({"type":"server_error"})), Some(500));
    assert_eq!(classify(json!({"status":529})), Some(529));
    assert_eq!(classify(json!({"code":"503"})), Some(503));
    for error in [
        json!({"message":"ServiceOverloaded"}),
        json!({"code":"ServiceOverloaded","status":400}),
        json!({"type":"server_error","status":403}),
        json!({"code":"ServiceOverloaded","type":"invalid_request_error"}),
        json!({"message":"429 tokens, 500 characters"}),
        json!({"message":"HTTP_STATUS/4290"}),
        json!({"message":"gateway.example: no such host (502)"}),
        json!({"message":"dial tcp: lookup a b: no such host (502)"}),
        json!({"message":"dial tcp: lookup : no such host (502)"}),
        json!({"message":"dial tcp: lookup gateway.example: no such host (502) extra"}),
        json!({"message":"dial tcp: lookup gateway.example: no such host (502)","status":403}),
        json!({"type":"authentication_error","message":"HTTP_STATUS/500"}),
        json!({"type":"invalid_request_error","code":"server_error"}),
        json!({"code":"server_error","status":403}),
        json!({"code":"bad_input","message":"<500>"}),
    ] {
        assert_eq!(classify(error), None);
    }
}

#[tokio::test]
async fn gateway_errors_after_content_usage_or_tool_start_never_replay() {
    for (event, data) in [
        (
            "content_block_start",
            json!({"index":0,"content_block":{"type":"text","text":""}}),
        ),
        (
            "content_block_start",
            json!({"index":0,"content_block":{"type":"tool_use","id":"t1","name":"Read","input":{}}}),
        ),
        (
            "content_block_delta",
            json!({"index":0,"delta":{"type":"text_delta","text":"visible"}}),
        ),
        (
            "content_block_delta",
            json!({"index":0,"delta":{"type":"thinking_delta","thinking":"reason"}}),
        ),
        (
            "message_start",
            json!({"message":{"usage":{"input_tokens":12}}}),
        ),
    ] {
        let server = MockServer::start().await;
        let rejection = gateway_error(json!({"code":"server_error"}));
        Mock::given(method("POST"))
            .respond_with(sse(format!("event: {event}\ndata: {data}\n\n{rejection}")))
            .mount(&server)
            .await;
        let observer = Arc::new(InitialHttpRetryObserver::default());
        let chunks = open_stream(&server, observer.clone())
            .await
            .collect::<Vec<_>>()
            .await;
        assert!(
            matches!(chunks.last(), Some(Err(LLMError::Stream(_)))),
            "{chunks:?}"
        );
        assert!(observer.last().is_none());
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn http_and_opening_rejections_share_one_backoff_and_attempt_limit() {
    use crate::retry::{InitialRequestBudget, RetryConfig};
    use std::time::Duration;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(sse(gateway_error(
            json!({"code":"server_error","message":"PRIVATE_FIXTURE"}),
        )))
        .mount(&server)
        .await;
    let config = RetryConfig {
        max_attempts: 3,
        base_delay: Duration::from_millis(20),
        max_delay: Duration::from_secs(1),
    };
    let observer = Arc::new(InitialHttpRetryObserver::default());
    let progress = Arc::new(Mutex::new(Vec::new()));
    let collected = progress.clone();
    observer.report_progress(move |event| collected.lock().unwrap().push(event));
    let client = Client::new();
    let url = server.uri();
    let mut stream = observe_initial_http_retries(observer.clone(), async {
        stream_retry::open(
            config,
            InitialRequestBudget::new(&config),
            move || client.post(&url),
            AnthropicStreamState::default,
        )
        .await
        .unwrap()
    })
    .await;
    assert!(observer.stream_retry_permit().is_none());
    let error = stream.next().await.unwrap().unwrap_err();
    assert!(
        matches!(&error, LLMError::RequestFailed(msg) if msg.contains("after 3 request") && !msg.contains("PRIVATE_FIXTURE")),
        "{error}"
    );
    assert!(stream.next().await.is_none());
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
    let retries = progress.lock().unwrap();
    assert_eq!(retries.len(), 2);
    assert_eq!((retries[0].status, retries[1].status), (503, 500));
    assert!((10..=20).contains(&retries[0].delay.as_millis()));
    assert!((20..=40).contains(&retries[1].delay.as_millis()));
}

#[tokio::test]
async fn gateway_throttle_preserves_a_single_physical_work_reservation() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(sse(gateway_error(json!({"type":"rate_limit_error"}))))
        .mount(&server)
        .await;
    let observer = Arc::new(InitialHttpRetryObserver::default());
    let mut stream = crate::retry::WorkPhysicalRequest::default()
        .scope(open_stream(&server, observer.clone()))
        .await;
    assert!(matches!(
        stream.next().await,
        Some(Err(LLMError::RequestFailed(_)))
    ));
    assert!(observer.last().is_none());
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn changed_selection_interrupts_opening_backoff_before_another_send() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            sse(gateway_error(json!({"code":"server_error"}))).insert_header("retry-after", "10"),
        )
        .mount(&server)
        .await;
    let observer = Arc::new(InitialHttpRetryObserver::default());
    let (selection, changes) = tokio::sync::watch::channel(0);
    observer.report_progress(move |_| {
        selection.send_replace(1);
    });
    let mut stream = observer
        .at_request_revision(0, changes, open_stream(&server, observer.clone()))
        .await
        .unwrap();
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(3), stream.next())
        .await
        .unwrap();
    assert!(
        matches!(outcome,Some(Err(LLMError::RequestFailed(msg))) if msg.contains("superseded"))
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}
