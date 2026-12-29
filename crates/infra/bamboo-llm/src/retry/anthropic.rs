use super::{
    claim_physical_request, connector::read_connector_body, is_connector_recovery,
    is_retryable_reqwest_error, is_retryable_status, observe_initial_http_retries,
    parse_retry_after_with_date, retry_after_header, retry_initial_request,
    CancellationObservation, Duration, InitialRequestBudget, Instant, LLMError,
    ManagedRequestScope, Ordering, RequestBuilder, RequestStopReason, Response, RetryAttempt,
    RetryConfig, StatusCode,
};

/// Non-transient error bodies are bounded for auth classification and existing
/// compatibility fallbacks. Successful SSE bodies are never read by this policy.
#[derive(Debug)]
pub(crate) struct InitialResponse {
    response: Response,
    error_body: Option<String>,
}

impl InitialResponse {
    pub(crate) fn status(&self) -> StatusCode {
        self.response.status()
    }

    pub(crate) async fn text(self) -> reqwest::Result<String> {
        match self.error_body {
            Some(body) => Ok(body),
            None => self.response.text().await,
        }
    }

    pub(crate) fn retry_after(&self) -> Option<Duration> {
        parse_retry_after_with_date(&self.response)
    }

    pub(crate) fn into_response(self) -> Response {
        self.response
    }
}

pub(crate) async fn send_anthropic_with_retry<F>(
    config: &RetryConfig,
    budget: &InitialRequestBudget,
    build: F,
) -> Result<InitialResponse, LLMError>
where
    F: Fn() -> RequestBuilder,
{
    claim_physical_request()?;
    let _managed_request = ManagedRequestScope::enter();
    let mut cancellation = CancellationObservation {
        budget,
        completed: false,
    };
    let mut result = drive_anthropic_initial(config, budget, &build, None).await;
    if budget.accept_live_retry(config).await {
        result = drive_anthropic_initial(config, budget, &build, None).await;
    }
    cancellation.completed = true;
    if let Ok(response) = &result {
        super::offer_stream_retry(
            &response.response,
            budget.deadline,
            budget.attempts.load(Ordering::Relaxed),
            budget.max_attempts,
        );
    }
    result
}

impl InitialRequestBudget {
    /// Resume the original request after a gateway rejected it in the SSE
    /// preamble. Reuse the headers observation, including its start time and
    /// diagnostic ID. No new budget or outer turn is created.
    pub(crate) async fn retry_anthropic_opening<F>(
        &self,
        config: &RetryConfig,
        build: &F,
        status: StatusCode,
        retry_after: Option<Duration>,
    ) -> Result<InitialResponse, LLMError>
    where
        F: Fn() -> RequestBuilder,
    {
        let mut observation = self
            .latest
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| {
                LLMError::RequestFailed("Missing Anthropic request observation".into())
            })?;
        observation.diagnostic.status = Some(status.as_u16());
        observation.diagnostic.failure = "temporary upstream failure";
        let failure = self.failure(observation, None, retry_after);
        let resume = async {
            let _managed_request = ManagedRequestScope::enter();
            let mut cancellation = CancellationObservation {
                budget: self,
                completed: false,
            };
            let result = self
                .gateway
                .resume(drive_anthropic_initial(config, self, build, Some(failure)))
                .await;
            cancellation.completed = true;
            result
        };
        // The bootstrap scope ended when headers arrived. Keep retry progress
        // and selection changes tied to the original request during polling.
        if let Some(observer) = &self.observer {
            tokio::select! {
                biased;
                _ = observer.superseded.notified() => Err(LLMError::RequestFailed(
                    "Anthropic request superseded during retry".into()
                )),
                result = observe_initial_http_retries(observer.clone(), resume) => result,
            }
        } else {
            resume.await
        }
    }
}

async fn drive_anthropic_initial<F>(
    config: &RetryConfig,
    budget: &InitialRequestBudget,
    build: &F,
    opening_failure: Option<RetryAttempt<Result<InitialResponse, LLMError>>>,
) -> Result<InitialResponse, LLMError>
where
    F: Fn() -> RequestBuilder,
{
    let initial_index = budget
        .attempts
        .load(Ordering::Relaxed)
        .saturating_sub(u32::from(opening_failure.is_some()));
    retry_initial_request(
        config,
        "Anthropic",
        budget.is_continuous(),
        initial_index,
        opening_failure,
        |_| send_anthropic_attempt(budget, build),
        |outcome, decision| budget.decide(outcome, decision),
    )
    .await
    .0
}

async fn send_anthropic_attempt(
    budget: &InitialRequestBudget,
    build: impl FnOnce() -> RequestBuilder,
) -> RetryAttempt<Result<InitialResponse, LLMError>> {
    budget.clear_live_candidate();
    let attempt_started = Instant::now();
    let attempt_deadline = match budget.begin_attempt(attempt_started) {
        Ok(deadline) => deadline,
        Err((stop, failure)) => {
            return budget.failure(
                budget.observation(attempt_started, "send_headers", failure, None),
                Some(stop),
                None,
            )
        }
    };
    let sent = tokio::time::timeout_at(attempt_deadline, crate::work_text::send(build())).await;
    let mut response = match sent {
        Err(_) => {
            budget.record_live_candidate(None);
            return budget
                .failure(
                    budget.observation(
                        attempt_started,
                        "send_headers",
                        "initial response headers timed out",
                        None,
                    ),
                    None,
                    None,
                )
                .with_headers_timeout(budget.attempt_timeout);
        }
        Ok(Err(error)) => {
            let (retry, kind) = match &error {
                LLMError::Http(error) => (
                    is_retryable_reqwest_error(error),
                    crate::providers::common::http_error_kind(error),
                ),
                _ => (false, "local admission"),
            };
            let mut outcome = budget.failure(
                budget.observation(attempt_started, "send_headers", kind, None),
                (!retry).then_some(RequestStopReason::NonRetryableTransport),
                None,
            );
            if !retry {
                outcome.result = Err(error);
            }
            return outcome;
        }
        Ok(Ok(response)) => response,
    };
    let status = response.status();
    let transient = is_retryable_status(status);
    let retry_after = parse_retry_after_with_date(&response);
    let retry_after_known = retry_after_header(&response).is_none() || retry_after.is_some();
    if transient && retry_after_known {
        budget.record_live_candidate(retry_after);
    }
    let error_body = if !status.is_success() && !transient {
        let mut observation =
            budget.observation(attempt_started, "error_body", "none", Some(status));
        observation.diagnostic.event = "classify_error_body";
        budget.record(observation);
        match tokio::time::timeout_at(
            if budget.is_continuous() {
                attempt_deadline
            } else {
                budget.deadline
            },
            read_connector_body(&mut response),
        )
        .await
        {
            Ok(Ok(body)) => Some(body),
            result => {
                let (failure, stop) = if result.is_err() {
                    (
                        "upstream error body deadline exceeded",
                        if budget.is_continuous() {
                            RequestStopReason::UnclassifiedErrorBody
                        } else {
                            RequestStopReason::TimeBudgetExhausted
                        },
                    )
                } else {
                    (
                        "upstream error body read failed",
                        RequestStopReason::UnclassifiedErrorBody,
                    )
                };
                return budget.failure(
                    budget.observation(attempt_started, "error_body", failure, Some(status)),
                    Some(stop),
                    None,
                );
            }
        }
    } else {
        None
    };
    let connector_recovery = error_body
        .as_deref()
        .is_some_and(|body| is_connector_recovery(status, body));
    if connector_recovery || transient {
        return budget.failure(
            budget.observation(
                attempt_started,
                "response_status",
                if connector_recovery {
                    "connector database is temporarily recovering"
                } else {
                    "temporary upstream failure"
                },
                Some(status),
            ),
            // Fallback invocations share this absolute attempt count.
            budget
                .attempts_exhausted()
                .then_some(RequestStopReason::AttemptsExhausted),
            retry_after,
        );
    }
    let mut observation =
        budget.observation(attempt_started, "response_status", "none", Some(status));
    observation.diagnostic.event = "response_returned";
    observation.diagnostic.upstream_outcome = "response_received";
    let mut outcome = RetryAttempt::final_result(Ok(InitialResponse {
        response,
        error_body,
    }));
    outcome.observation = Some(observation);
    outcome
}
