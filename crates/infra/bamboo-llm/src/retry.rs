//! Retry initial provider HTTP requests without replaying partial streams.
//!
//! Managed requests share the retry loop with the bounded `send_with_retry`
//! helper. Anthropic can return an opening SSE rejection to the same budget
//! before output starts. Only an explicit connector recovery error makes a
//! 401 retryable.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use reqwest::{RequestBuilder, Response, StatusCode};
use tokio::time::Instant;

use crate::provider::LLMError;

mod anthropic;
mod budget;
mod connector;
mod decision;
mod diagnostics;
mod live_bootstrap;
mod policy;
mod scope;

pub(crate) use anthropic::{send_anthropic_with_retry, InitialResponse};
pub(crate) use budget::InitialRequestBudget;
pub(crate) use connector::is_connector_recovery;
#[cfg(test)]
use connector::CONNECTOR_BODY_LIMIT;
use decision::{
    backoff_delay, is_retryable_reqwest_error, is_retryable_status, parse_retry_after_with_date,
    retry_after_header, RetryDecision,
};
pub use diagnostics::{
    public_request_diagnostic, recent_initial_request_diagnostics,
    record_stream_timeout_diagnostic, InitialRequestDiagnostic, RequestStopReason,
};
use diagnostics::{AttemptObservation, CancellationObservation};
pub use live_bootstrap::{LiveBootstrapOffer, LIVE_BOOTSTRAP_OFFER_TTL};
use policy::continuous_request_retries;
pub use policy::{
    clear_published_policy, configure, global, initial_request_limits, policy_snapshot,
    upstream_retry_defaults, with_upstream_retry, InitialRequestLimits, RetryConfig, UpstreamRetry,
    UpstreamRetryDefaults,
};
#[cfg(test)]
use policy::{DEFAULT_MAX_ATTEMPTS, DEFAULT_MAX_RETRIES};
use scope::{
    claim_physical_request, single_attempt_required, ConnectionRetryListener, ManagedRequestScope,
    INITIAL_HTTP_RETRY_OBSERVER,
};
pub(crate) use scope::{non_replayable_recovery, work_request_budget_active};
pub use scope::{
    observe_initial_http_retries, InitialHttpRetry, InitialHttpRetryObserver, StreamRetryPermit,
    WorkPhysicalRequest,
};

/// Establish one managed provider HTTP response, leaving its successful body
/// unread. The owner must retain cancellation around this future. Only this
/// managed entry opts into the execution's continuous policy; the legacy
/// public `send_with_retry` helper keeps its caller-owned bootstrap contract.
pub async fn send_provider_request<F>(
    config: &RetryConfig,
    provider: &str,
    build: F,
) -> Result<Response, LLMError>
where
    F: Fn() -> RequestBuilder,
{
    send_provider_request_with_remaining_attempt(config, provider, build)
        .await
        .map(|(response, _)| response)
}

/// Authority to make one corrected physical send under the original bootstrap
/// policy. Consuming this value cannot start another transient retry loop.
pub(crate) struct RemainingInitialRequestAttempt {
    deadline: Option<Instant>,
    attempt_timeout: Duration,
}

impl RemainingInitialRequestAttempt {
    pub(crate) async fn send(
        self,
        build: impl FnOnce() -> RequestBuilder,
    ) -> Result<Option<Response>, LLMError> {
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Ok(None);
        }
        claim_physical_request()?;
        let _managed_request = ManagedRequestScope::enter();
        if let Ok(observer) = INITIAL_HTTP_RETRY_OBSERVER.try_with(Arc::clone) {
            observer.before_attempt().await;
        }
        let response = send_managed_attempt(self.deadline, self.attempt_timeout, None, build)
            .await
            .result?;
        check_work_text_response(response).map(Some)
    }
}

pub(crate) async fn send_provider_request_with_remaining_attempt(
    config: &RetryConfig,
    provider: &str,
    build: impl Fn() -> RequestBuilder,
) -> Result<(Response, Option<RemainingInitialRequestAttempt>), LLMError> {
    claim_physical_request()?;
    // Take the policy once instead of trusting a second independent read of the
    // limits: a configuration change between those reads would combine two
    // different policies in one request. A caller that passes an explicit
    // non-default config keeps it, so tests and custom callers are unaffected.
    let (limits, live) = policy_snapshot();
    let retry = if *config == RetryConfig::default() {
        live
    } else {
        *config
    };
    let (response, remaining_attempt) = send_managed_request(&retry, provider, limits, build).await;
    Ok((check_work_text_response(response?)?, remaining_attempt))
}

async fn send_managed_request(
    config: &RetryConfig,
    provider: &str,
    limits: InitialRequestLimits,
    build: impl Fn() -> RequestBuilder,
) -> (
    Result<Response, LLMError>,
    Option<RemainingInitialRequestAttempt>,
) {
    let continuous = continuous_request_retries();
    let original_deadline = Instant::now() + limits.total_budget;
    let deadline = (!continuous).then_some(original_deadline);
    let _managed_request = ManagedRequestScope::enter();
    let (response, attempts) = retry_initial_request(
        config,
        provider,
        continuous,
        0,
        None,
        |retry| send_managed_attempt(deadline, limits.attempt_timeout, retry, &build),
        |_, _| {},
    )
    .await;
    if let Ok(response) = &response {
        offer_stream_retry(response, original_deadline, attempts, config.max_attempts);
    }
    let remaining_attempt = (!single_attempt_required()
        && (continuous || attempts < config.max_attempts.max(1)))
    .then_some(RemainingInitialRequestAttempt {
        deadline,
        attempt_timeout: limits.attempt_timeout,
    });
    (response, remaining_attempt)
}

fn offer_stream_retry(response: &Response, deadline: Instant, attempts: u32, max_attempts: u32) {
    if attempts == 1
        && max_attempts > 1
        && response.status().is_success()
        && !single_attempt_required()
    {
        let _ = INITIAL_HTTP_RETRY_OBSERVER.try_with(|observer| {
            let _ = observer.stream_retry.set(Arc::new(StreamRetryPermit {
                deadline,
                spent: AtomicBool::new(false),
            }));
        });
    }
}

fn check_work_text_response(response: Response) -> Result<Response, LLMError> {
    if crate::work_text::active() && !response.status().is_success() {
        return Err(LLMError::Api(format!(
            "Work text request returned {}",
            response.status()
        )));
    }
    Ok(response)
}

// Carry the scheduled delay across the wait. Report it only when the retry
// actually starts, since cancellation or the deadline may prevent a send.
struct RetryStart {
    attempt: u32,
    delay: Duration,
}

impl RetryStart {
    fn record(self) {
        scope::retry_started();
        tracing::info!(
            attempt = self.attempt,
            retry_delay_ms = diagnostics::millis(self.delay),
            "LLM HTTP retry started"
        );
    }
}

// The timeout owns only the headers future, never the successful SSE body.
async fn send_managed_attempt(
    deadline: Option<Instant>,
    attempt_timeout: Duration,
    retry: Option<RetryStart>,
    build: impl FnOnce() -> RequestBuilder,
) -> RetryAttempt<Result<Response, LLMError>> {
    let started = Instant::now();
    if deadline.is_some_and(|deadline| started >= deadline) {
        scope::retry_exhausted();
        return RetryAttempt::final_result(Err(LLMError::RequestFailed(
            "initial upstream request time budget exhausted".into(),
        )));
    }
    if let Some(retry) = retry {
        retry.record();
    }
    let attempt_deadline = deadline
        .map(|deadline| deadline.min(started + attempt_timeout))
        .unwrap_or(started + attempt_timeout);
    match tokio::time::timeout_at(attempt_deadline, crate::work_text::send(build())).await {
        Ok(Ok(response)) => RetryAttempt::response(response, deadline),
        Ok(Err(error)) => {
            let retry =
                matches!(&error, LLMError::Http(error) if is_retryable_reqwest_error(error));
            RetryAttempt::transport_error(error, retry, deadline)
        }
        Err(_) => RetryAttempt::transport_error(
            LLMError::RequestFailed("initial response headers timed out".into()),
            true,
            deadline,
        )
        .with_headers_timeout(attempt_timeout),
    }
}

/// Send a request with transient-failure retry + exponential backoff.
///
/// `build` is invoked once per attempt to produce a *fresh* [`RequestBuilder`]
/// (headers + body), so this works even though `RequestBuilder` is not reusable
/// after `send`. The returned [`Response`] has an **unread** body, so the caller
/// can stream it exactly as before — retries apply only to establishing the
/// response, never to re-reading a partial stream.
///
/// On the final attempt the response (or error) is returned as-is regardless of
/// whether it is retryable, so existing error-handling (reasoning fallback,
/// Responses-API migration, `HTTP {status}: {body}` surfacing) is preserved.
pub async fn send_with_retry<F>(
    config: &RetryConfig,
    provider: &str,
    build: F,
) -> reqwest::Result<Response>
where
    F: Fn() -> RequestBuilder,
{
    // Legacy/custom callers keep their finite policy even when invoked from
    // a main execution that opted into managed continuous requests. The owner
    // still bounds headers, but must not reset this retry/hint policy by
    // replaying a whole turn. No active marker extends the outer watchdog.
    let _ = INITIAL_HTTP_RETRY_OBSERVER.try_with(|observer| {
        observer.budget_managed.store(true, Ordering::Relaxed);
    });
    let deadline = Instant::now() + initial_request_limits().total_budget;
    let build = &build;
    retry_initial_request(
        config,
        provider,
        false,
        0,
        None,
        |retry| async move {
            if let Some(retry) = retry {
                retry.record();
            }
            let sent = match crate::http_client::build_provider_request(build()) {
                Ok((client, request)) => client.execute(request).await,
                Err(error) => Err(error),
            };
            match sent {
                Ok(response) => {
                    crate::http_client::observe_provider_response(&response);
                    RetryAttempt::response(response, Some(deadline))
                }
                Err(error) => {
                    let retry = is_retryable_reqwest_error(&error);
                    RetryAttempt::transport_error(error, retry, Some(deadline))
                }
            }
        },
        |_, _| {},
    )
    .await
    .0
}

struct RetryAttempt<T> {
    result: T,
    retry: bool,
    status: Option<StatusCode>,
    // Only the timer around the headers future can identify this deadline.
    // A transport error can also be a timeout, with a different cause.
    headers_timeout: Option<Duration>,
    retry_after: Option<Duration>,
    deadline: Option<Instant>,
    observation: Option<AttemptObservation>,
}

impl<T> RetryAttempt<T> {
    fn with_headers_timeout(mut self, timeout: Duration) -> Self {
        self.headers_timeout = Some(timeout);
        self
    }

    fn final_result(result: T) -> Self {
        Self {
            result,
            retry: false,
            status: None,
            headers_timeout: None,
            retry_after: None,
            deadline: None,
            observation: None,
        }
    }
}

impl<E> RetryAttempt<Result<Response, E>> {
    fn response(response: Response, deadline: Option<Instant>) -> Self {
        let status = response.status();
        Self {
            retry: is_retryable_status(status),
            status: Some(status),
            headers_timeout: None,
            retry_after: parse_retry_after_with_date(&response),
            deadline,
            observation: None,
            result: Ok(response),
        }
    }

    fn transport_error(error: E, retry: bool, deadline: Option<Instant>) -> Self {
        Self {
            retry,
            deadline,
            ..Self::final_result(Err(error))
        }
    }
}

async fn retry_initial_request<T, F, Fut, D>(
    config: &RetryConfig,
    provider: &str,
    allow_continuous: bool,
    initial_index: u32,
    mut opening_failure: Option<RetryAttempt<T>>,
    attempt: F,
    on_decision: D,
) -> (T, u32)
where
    F: Fn(Option<RetryStart>) -> Fut,
    Fut: Future<Output = RetryAttempt<T>>,
    D: Fn(&mut RetryAttempt<T>, RetryDecision),
{
    let attempt_limit = if single_attempt_required() {
        Some(1)
    } else {
        (!allow_continuous).then_some(config.max_attempts.max(1))
    };
    let observer = INITIAL_HTTP_RETRY_OBSERVER.try_with(Arc::clone).ok();
    let mut connection_wait = ConnectionRetryObservation {
        listener: observer
            .as_ref()
            .and_then(|observer| observer.connection_retry.get())
            .map(Box::as_ref),
        waiting: false,
    };
    let mut index: u32 = initial_index;
    let mut after_backoff = None;
    loop {
        let mut outcome = if let Some(failure) = opening_failure.take() {
            // This attempt already consumed a send and returned its headers.
            failure
        } else {
            if let Some(observer) = &observer {
                observer.before_attempt().await;
            }
            attempt(after_backoff.take()).await
        };
        let decision = outcome.decision(config, index, attempt_limit);
        // Anthropic records its own final stop after live continuation is
        // resolved. A provisional stop can still become a successful retry.
        if outcome.observation.is_none()
            && !matches!(decision, RetryDecision::Return | RetryDecision::Retry(_))
        {
            scope::retry_exhausted();
        }
        on_decision(&mut outcome, decision);
        let RetryDecision::Retry(delay) = decision else {
            return (outcome.result, index.saturating_add(1));
        };
        if let Some(diagnostics) = crate::provider::current_completion_diagnostics() {
            diagnostics.record_retry(
                outcome.status.map(|status| status.as_u16()),
                outcome.headers_timeout.map(diagnostics::millis),
            );
        }
        if let Some(status) = outcome.status {
            connection_wait.clear();
            if let Some(observer) = &observer {
                observer.record(status, delay);
            }
            tracing::warn!(
                "[{provider}] transient HTTP {} on attempt {} (policy limit {:?}); retrying in {}ms",
                status.as_u16(),
                index.saturating_add(1),
                attempt_limit,
                delay.as_millis()
            );
        } else if let Some(timeout) = outcome.headers_timeout {
            connection_wait.wait(delay);
            let timeout_ms = diagnostics::millis(timeout);
            let next_attempt = index.saturating_add(2);
            tracing::warn!(
                retry_trigger = "headers_timeout",
                attempt_timeout_ms = timeout_ms,
                next_attempt,
                "[{provider}] response headers deadline of {timeout_ms}ms reached on attempt {}. Scheduling attempt {next_attempt} in {}ms",
                index.saturating_add(1),
                delay.as_millis()
            );
        } else {
            connection_wait.wait(delay);
            tracing::warn!(
                "[{provider}] transient transport error on attempt {} (policy limit {:?}); retrying in {}ms",
                index.saturating_add(1),
                attempt_limit,
                delay.as_millis()
            );
        }
        drop(outcome);
        if let Some(observer) = &observer {
            observer.retry_delay(delay).await;
        } else {
            tokio::time::sleep(delay).await;
        }
        index = index.saturating_add(1);
        after_backoff = Some(RetryStart {
            attempt: index.saturating_add(1),
            delay,
        });
    }
}

struct ConnectionRetryObservation<'a> {
    listener: Option<&'a ConnectionRetryListener>,
    waiting: bool,
}

impl ConnectionRetryObservation<'_> {
    fn wait(&mut self, delay: Duration) {
        if let Some(listener) = self.listener {
            self.waiting = true;
            listener(Some(delay));
        }
    }

    fn clear(&mut self) {
        if std::mem::take(&mut self.waiting) {
            if let Some(listener) = self.listener {
                listener(None);
            }
        }
    }
}

impl Drop for ConnectionRetryObservation<'_> {
    fn drop(&mut self) {
        self.clear();
    }
}

#[cfg(test)]
#[path = "retry/live_bootstrap_tests.rs"]
mod live_bootstrap_tests;

#[cfg(test)]
#[path = "retry/continuous_tests.rs"]
mod continuous_tests;

#[cfg(test)]
#[path = "retry/connector_tests.rs"]
mod connector_tests;

#[cfg(test)]
#[path = "retry/tls_terminal_tests.rs"]
mod tls_terminal_tests;

#[cfg(test)]
mod tests;
