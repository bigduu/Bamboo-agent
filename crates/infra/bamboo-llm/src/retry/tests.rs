use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, Respond, ResponseTemplate};

#[tokio::test]
async fn stream_retry_permit_shares_the_original_deadline_and_single_send() {
    let permit = |deadline| {
        Arc::new(StreamRetryPermit {
            deadline,
            spent: AtomicBool::new(false),
        })
    };
    let expired = permit(Instant::now());
    let result = expired
        .scope(async {
            expired.spent.store(true, Ordering::SeqCst);
            Ok(())
        })
        .await;
    assert!(matches!(result, Err(LLMError::RequestFailed(_))));
    assert!(!expired.spent.load(Ordering::SeqCst));

    let observer = Arc::new(InitialHttpRetryObserver::default());
    let short = permit(Instant::now() + Duration::from_millis(100));
    let result = observe_initial_http_retries(
        observer.clone(),
        short.scope(async {
            claim_physical_request()?;
            std::future::pending::<Result<(), LLMError>>().await
        }),
    )
    .await;
    assert!(matches!(result, Err(LLMError::RequestFailed(_))));
    assert_eq!(observer.retry_counts(), (1, true));

    let valid = permit(Instant::now() + Duration::from_secs(5));
    valid
        .scope(async {
            assert!(single_attempt_required());
            claim_physical_request()
        })
        .await
        .unwrap();
    let blocked = Arc::new(InitialHttpRetryObserver::default());
    let fallback = observe_initial_http_retries(
        blocked.clone(),
        valid.scope(async { claim_physical_request() }),
    )
    .await;
    assert!(matches!(fallback, Err(LLMError::RequestFailed(_))));
    assert_eq!(blocked.retry_counts(), (0, true));
}

/// Fast retry config so tests stay deterministic and quick.
fn fast_config(max_attempts: u32) -> RetryConfig {
    RetryConfig {
        max_attempts,
        base_delay: Duration::from_millis(1),
        max_delay: Duration::from_millis(5),
    }
}

/// A responder that returns `first_status` for the first `fail_count`
/// requests, then `200 OK`, counting how many times it was hit.
struct FlakyResponder {
    fail_count: usize,
    first_status: u16,
    hits: Arc<AtomicUsize>,
}

impl Respond for FlakyResponder {
    fn respond(&self, _req: &wiremock::Request) -> ResponseTemplate {
        let n = self.hits.fetch_add(1, Ordering::SeqCst);
        if n < self.fail_count {
            ResponseTemplate::new(self.first_status)
        } else {
            ResponseTemplate::new(200).set_body_string("ok")
        }
    }
}

async fn run(config: &RetryConfig, server: &MockServer) -> reqwest::Result<reqwest::Response> {
    let client = reqwest::Client::new();
    let url = format!("{}/v1/test", server.uri());
    send_with_retry(config, "test", || {
        client.post(&url).json(&serde_json::json!({"a": 1}))
    })
    .await
}

#[tokio::test]
async fn work_budget_permits_one_physical_send_across_retry_and_fallback() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;
    let client = reqwest::Client::new();
    let config = fast_config(4);
    let scope = WorkPhysicalRequest::default();
    let response = scope
        .scope(send_provider_request(&config, "local-budget", || {
            client.post(server.uri())
        }))
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    let retry = scope
        .scope(send_provider_request(
            &config,
            "local-budget-fallback",
            || client.post(server.uri()),
        ))
        .await;
    assert!(matches!(retry, Err(LLMError::RequestFailed(_))));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn remaining_initial_attempt_cannot_send_after_the_original_deadline() {
    let remainder = RemainingInitialRequestAttempt {
        deadline: Some(Instant::now()),
        attempt_timeout: Duration::from_secs(60),
    };
    let response = remainder
        .send(|| panic!("expired bootstrap must not build a corrected request"))
        .await
        .unwrap();
    assert!(response.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn managed_transport_respects_gateway_backoff_and_correlates_response_headers() {
    use crate::providers::common::{log_identity, log_privacy_tests::EventCapture};

    const UPSTREAM_ID: &str = "fixture-raw-provider-id";
    const GATEWAY_ID: &str = "fixture-raw-gateway-id";
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("llm_provider-retry-after", "86400")
                .insert_header("llm_provider-request-id", UPSTREAM_ID)
                .insert_header("x-litellm-call-id", GATEWAY_ID),
        )
        .expect(1)
        .mount(&server)
        .await;
    let capture = EventCapture::default();
    let _guard = tracing::subscriber::set_default(capture.clone());
    tracing::callsite::rebuild_interest_cache();
    let client = reqwest::Client::new();
    let response = send_provider_request(&fast_config(2), "local-gateway", || {
        client.post(server.uri())
    })
    .await
    .unwrap();
    assert_eq!(response.status(), 429);
    assert_eq!(response.headers()["llm_provider-request-id"], UPSTREAM_ID);
    capture.assert_private(
        "LLM provider response headers received",
        &[UPSTREAM_ID, GATEWAY_ID],
    );
    let text = capture.text();
    assert!(text.contains(&log_identity(UPSTREAM_ID)));
    assert!(text.contains(&log_identity(GATEWAY_ID)));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn work_budget_unknown_headers_timeout_never_resends() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(200)))
        .mount(&server)
        .await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(30))
        .build()
        .unwrap();
    let scope = WorkPhysicalRequest::default();
    let response = scope
        .scope(send_provider_request(
            &fast_config(4),
            "local-budget-timeout",
            || client.post(server.uri()),
        ))
        .await;
    assert!(matches!(response, Err(LLMError::Http(error)) if error.is_timeout()));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn retries_503_then_succeeds() {
    let server = MockServer::start().await;
    let hits = Arc::new(AtomicUsize::new(0));
    Mock::given(method("POST"))
        .respond_with(FlakyResponder {
            fail_count: 1,
            first_status: 503,
            hits: hits.clone(),
        })
        .mount(&server)
        .await;

    let resp = run(&fast_config(3), &server).await.unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(hits.load(Ordering::SeqCst), 2, "one 503 then one success");
    // The success response's body survives the retry wrapper intact (the
    // headline streaming-safety guarantee: retry inspects status only, never
    // consumes the body, and returns the final Response whole).
    assert_eq!(resp.text().await.unwrap(), "ok");
}

async fn run_flaky(first_status: u16, fail_count: usize, max_attempts: u32) -> (u16, usize) {
    let server = MockServer::start().await;
    let hits = Arc::new(AtomicUsize::new(0));
    Mock::given(method("POST"))
        .respond_with(FlakyResponder {
            fail_count,
            first_status,
            hits: hits.clone(),
        })
        .mount(&server)
        .await;

    let resp = run(&fast_config(max_attempts), &server).await.unwrap();
    (resp.status().as_u16(), hits.load(Ordering::SeqCst))
}

#[tokio::test]
async fn retries_429_then_succeeds() {
    let (status, hits) = run_flaky(429, 2, 3).await;
    assert_eq!(status, 200);
    assert_eq!(hits, 3, "two 429s then one success");
}

#[tokio::test]
async fn http_529_retries_the_same_initial_request_on_both_transports() {
    for messages in [true, false] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(529).set_body_string("overloaded"))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_string("original response"))
            .mount(&server)
            .await;
        let client = reqwest::Client::new();
        let config = fast_config(2);
        let observer = Arc::new(InitialHttpRetryObserver::default());
        let build = || {
            client
                .post(server.uri())
                .json(&serde_json::json!({"model":"test"}))
        };
        let response = observe_initial_http_retries(observer.clone(), async {
            if messages {
                let budget = InitialRequestBudget::new(&config);
                send_anthropic_with_retry(&config, &budget, build)
                    .await
                    .map(InitialResponse::into_response)
            } else {
                send_provider_request(&config, "test", build).await
            }
        })
        .await
        .unwrap();

        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            (response.status().as_u16(), requests.len()),
            (200, 2),
            "messages={messages}"
        );
        assert_eq!(response.text().await.unwrap(), "original response");
        assert_eq!(requests[0].body, requests[1].body);
        assert_eq!(observer.last().unwrap().status, 529);
        assert_eq!(observer.retry_counts(), (1, false));
    }
}

#[tokio::test]
async fn http_529_keeps_server_delay_and_attempt_limits() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(529).insert_header("Retry-After", "60"))
        .mount(&server)
        .await;
    let client = reqwest::Client::new();
    let config = fast_config(3);
    let limits = InitialRequestLimits {
        total_budget: Duration::from_secs(5),
        attempt_timeout: Duration::from_secs(5),
    };
    let (response, _) =
        send_managed_request(&config, "test", limits, || client.post(server.uri())).await;
    assert_eq!(response.unwrap().status(), 529);
    let mut budget = InitialRequestBudget::new(&config);
    budget.deadline = Instant::now() + limits.total_budget;
    assert!(matches!(
        send_anthropic_with_retry(&config, &budget, || client.post(server.uri())).await,
        Err(LLMError::RequestFailed(_))
    ));
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
    assert_eq!(run_flaky(529, 3, 1).await, (529, 1));
    assert_eq!(run_flaky(529, 3, 3).await, (529, 3));
}

#[tokio::test]
async fn initial_retry_observer_records_only_status_and_delay() {
    let server = MockServer::start().await;
    let hits = Arc::new(AtomicUsize::new(0));
    Mock::given(method("POST"))
        .respond_with(FlakyResponder {
            fail_count: 1,
            first_status: 429,
            hits,
        })
        .mount(&server)
        .await;
    let observer = Arc::new(InitialHttpRetryObserver::default());

    let response = observe_initial_http_retries(observer.clone(), run(&fast_config(2), &server))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(observer.retry_counts(), (1, false));
    let retry = observer.last().expect("429 must be observed before retry");
    assert_eq!(retry.status, 429);
    assert!(retry.delay <= Duration::from_millis(5));
}

#[tokio::test]
async fn managed_retries_count_only_admitted_attempts() {
    for (status, expected) in [(503, (2, true)), (400, (0, false)), (200, (0, false))] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(status))
            .mount(&server)
            .await;
        let observer = Arc::new(InitialHttpRetryObserver::default());
        let client = reqwest::Client::new();
        observe_initial_http_retries(
            observer.clone(),
            send_provider_request(&fast_config(3), "test", || client.post(server.uri())),
        )
        .await
        .unwrap();
        assert_eq!(observer.retry_counts(), expected);
        assert_eq!(
            server.received_requests().await.unwrap().len(),
            expected.0 as usize + 1
        );
    }
}

#[tokio::test]
async fn concurrent_initial_retry_observers_are_isolated() {
    let first = Arc::new(InitialHttpRetryObserver::default());
    let second = Arc::new(InitialHttpRetryObserver::default());
    let ((), ()) = tokio::join!(
        observe_initial_http_retries(first.clone(), async {
            INITIAL_HTTP_RETRY_OBSERVER.with(|observer| {
                observer.record(StatusCode::TOO_MANY_REQUESTS, Duration::from_secs(60))
            });
            tokio::task::yield_now().await;
            assert_eq!(
                INITIAL_HTTP_RETRY_OBSERVER
                    .with(|observer| observer.last())
                    .unwrap()
                    .status,
                429
            );
        }),
        observe_initial_http_retries(second.clone(), async {
            INITIAL_HTTP_RETRY_OBSERVER.with(|observer| {
                observer.record(StatusCode::SERVICE_UNAVAILABLE, Duration::from_secs(1))
            });
            tokio::task::yield_now().await;
            assert_eq!(
                INITIAL_HTTP_RETRY_OBSERVER
                    .with(|observer| observer.last())
                    .unwrap()
                    .status,
                503
            );
        }),
    );
    assert_eq!(first.last().unwrap().status, 429);
    assert_eq!(second.last().unwrap().status, 503);
}

#[tokio::test]
async fn does_not_retry_400() {
    let (status, hits) = run_flaky(400, 99, 3).await;
    assert_eq!(status, 400);
    assert_eq!(hits, 1, "400 is not retried");
}

#[tokio::test]
async fn does_not_retry_401() {
    let (status, hits) = run_flaky(401, 99, 3).await;
    assert_eq!(status, 401);
    assert_eq!(hits, 1, "401 is not retried");
}

#[tokio::test]
async fn bounded_gives_up_after_max_attempts() {
    let (status, hits) = run_flaky(503, 99, 3).await;
    assert_eq!(status, 503);
    assert_eq!(hits, 3, "exactly max_attempts hits");
}

#[tokio::test]
async fn single_attempt_when_retries_disabled() {
    let (status, hits) = run_flaky(503, 99, 1).await;
    assert_eq!(status, 503);
    assert_eq!(hits, 1, "max_attempts=1 => no retry");
}

#[tokio::test]
async fn respects_retry_after_header() {
    let server = MockServer::start().await;
    let hits = Arc::new(AtomicUsize::new(0));

    // First response: 429 + Retry-After: 1 (second). Then 200.
    struct RetryAfterResponder {
        hits: Arc<AtomicUsize>,
    }
    impl Respond for RetryAfterResponder {
        fn respond(&self, _req: &wiremock::Request) -> ResponseTemplate {
            let n = self.hits.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                ResponseTemplate::new(429).insert_header("Retry-After", "1")
            } else {
                ResponseTemplate::new(200).set_body_string("ok")
            }
        }
    }

    Mock::given(method("POST"))
        .respond_with(RetryAfterResponder { hits: hits.clone() })
        .mount(&server)
        .await;

    // base/max delay are tiny (1-5ms), so a >=1s wait proves Retry-After won.
    let started = std::time::Instant::now();
    let resp = run(&fast_config(3), &server).await.unwrap();
    let elapsed = started.elapsed();

    assert_eq!(resp.status(), 200);
    assert_eq!(hits.load(Ordering::SeqCst), 2);
    assert!(
        elapsed >= Duration::from_millis(900),
        "Retry-After: 1s should dominate the tiny backoff (elapsed={elapsed:?})"
    );
}

#[test]
fn from_env_defaults_and_overrides() {
    // Default when unset.
    std::env::remove_var("BAMBOO_LLM_MAX_RETRIES");
    let cfg = RetryConfig::from_env();
    assert_eq!(cfg.max_attempts, DEFAULT_MAX_ATTEMPTS);
    assert_eq!(cfg.max_attempts, DEFAULT_MAX_RETRIES + 1);

    // retries -> attempts (initial + retries).
    std::env::set_var("BAMBOO_LLM_MAX_RETRIES", "5");
    let cfg = RetryConfig::from_env();
    assert_eq!(cfg.max_attempts, 6);

    // 0 retries => single attempt.
    std::env::set_var("BAMBOO_LLM_MAX_RETRIES", "0");
    let cfg = RetryConfig::from_env();
    assert_eq!(cfg.max_attempts, 1);

    std::env::remove_var("BAMBOO_LLM_MAX_RETRIES");
}

#[test]
fn status_classification() {
    for s in [429u16, 500, 502, 503, 504, 529] {
        assert!(
            is_retryable_status(StatusCode::from_u16(s).unwrap()),
            "{s} retryable"
        );
    }
    for s in [400u16, 401, 403, 404, 422, 501, 505, 200] {
        assert!(
            !is_retryable_status(StatusCode::from_u16(s).unwrap()),
            "{s} not retryable"
        );
    }
}
