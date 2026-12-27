use super::{Duration, Instant, Response, RetryAttempt, RetryConfig, StatusCode};

#[derive(Clone, Copy)]
pub(super) enum RetryDecision {
    Return,
    Retry(Duration),
    AttemptsExhausted,
    BudgetExhausted,
    DelayExceedsBudget,
    DelayTooLarge,
}

impl<T> RetryAttempt<T> {
    pub(super) fn decision(
        &self,
        config: &RetryConfig,
        index: u32,
        attempt_limit: Option<u32>,
    ) -> RetryDecision {
        if !self.retry {
            return RetryDecision::Return;
        }
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return RetryDecision::BudgetExhausted;
        }
        if attempt_limit.is_some_and(|limit| index.saturating_add(1) >= limit) {
            return RetryDecision::AttemptsExhausted;
        }
        let mut delay = backoff_delay(config, index).max(self.retry_after.unwrap_or_default());
        if attempt_limit.is_none() {
            delay = delay.max(Duration::from_millis(1));
        }
        let Some(next) = Instant::now().checked_add(delay) else {
            return RetryDecision::DelayTooLarge;
        };
        // Never shorten a server hint to squeeze another request into a budget.
        if self.deadline.is_some_and(|deadline| next >= deadline) {
            return RetryDecision::DelayExceedsBudget;
        }
        RetryDecision::Retry(delay)
    }
}

/// Whether an HTTP status code represents a *transient* upstream failure that is
/// worth retrying.
pub(super) fn is_retryable_status(status: StatusCode) -> bool {
    status == StatusCode::TOO_MANY_REQUESTS
        // Some providers report temporary overload as HTTP 529.
        || status.as_u16() == 529
        || matches!(
            status,
            StatusCode::INTERNAL_SERVER_ERROR
                | StatusCode::BAD_GATEWAY
                | StatusCode::SERVICE_UNAVAILABLE
                | StatusCode::GATEWAY_TIMEOUT
        )
}

/// Retry transient transport failures while establishing headers. Never infer
/// retries from the outer "error sending request" text: invalid URLs, headers
/// and serialization failures must remain terminal.
pub(super) fn is_retryable_reqwest_error(err: &reqwest::Error) -> bool {
    use std::error::Error;
    if err.is_builder() || err.is_decode() || err.is_body() {
        return false;
    }
    // Native TLS can erase the distinction between certificate validation
    // failures and network errors, while reqwest labels both as connect
    // failures. Stop when TLS hides the cause rather than retrying a permanent
    // trust or hostname failure forever. Ordinary typed network errors and
    // the separate headers timeout remain eligible for retry below.
    let retryable_io = |io: &std::io::Error| {
        matches!(
            io.kind(),
            std::io::ErrorKind::ConnectionRefused
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::NotConnected
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::UnexpectedEof
                | std::io::ErrorKind::TimedOut
                | std::io::ErrorKind::Interrupted
                | std::io::ErrorKind::WouldBlock
        )
    };
    let mut tls_source = err.source();
    let mut known_transient_connect_io = false;
    let mut opaque_connect_io = false;
    while let Some(cause) = tls_source {
        // A request-body stream may fail after its prefix was delivered.
        // Its error text must never be mistaken for a network failure.
        if cause
            .downcast_ref::<reqwest::Error>()
            .is_some_and(reqwest::Error::is_body)
        {
            return false;
        }
        if cause.downcast_ref::<native_tls::Error>().is_some() {
            return false;
        }
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            // A lost route is transient for a connect. The fallback for
            // failures at other stages keeps its existing narrower criteria.
            let transient = retryable_io(io)
                || matches!(
                    io.kind(),
                    std::io::ErrorKind::NetworkDown
                        | std::io::ErrorKind::NetworkUnreachable
                        | std::io::ErrorKind::HostUnreachable
                );
            known_transient_connect_io |= transient;
            opaque_connect_io |= !transient;
        }
        tls_source = cause.source();
    }
    if err.is_timeout() {
        return true;
    }
    if err.is_connect() {
        // Rustls certificate errors can arrive as opaque io::Error::Other.
        // Require positive evidence of a transient connection error before
        // retrying; unknown resolver or TLS errors can be permanent.
        return known_transient_connect_io && !opaque_connect_io;
    }
    let mut source = err.source();
    while let Some(cause) = source {
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            if retryable_io(io) {
                return true;
            }
        }
        // Hyper can represent EOF-before-headers without an io::Error source.
        // Inspect this narrow cause only; it is never copied into public logs.
        let text = cause.to_string().to_ascii_lowercase();
        if [
            "connection closed before message completed",
            "connection reset",
            "connection aborted",
            "broken pipe",
            "unexpected eof",
        ]
        .iter()
        .any(|marker| text.contains(marker))
        {
            return true;
        }
        source = cause.source();
    }
    false
}

pub(super) fn retry_after_header(response: &Response) -> Option<&reqwest::header::HeaderValue> {
    let headers = response.headers();
    headers
        .get(reqwest::header::RETRY_AFTER)
        .or_else(|| headers.get("llm_provider-retry-after"))
}

pub(super) fn parse_retry_after_with_date(response: &Response) -> Option<Duration> {
    let value = retry_after_header(response)?.to_str().ok()?.trim();
    if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) {
        // Saturate on numeric overflow to avoid retrying before the server permits it.
        return Some(Duration::from_secs(
            value.parse::<u64>().unwrap_or(u64::MAX),
        ));
    }
    httpdate::parse_http_date(value)
        .map(|date| {
            date.duration_since(std::time::SystemTime::now())
                .unwrap_or_default()
        })
        // Preserve the previously accepted numeric-zone RFC2822 form.
        .or_else(|_| {
            chrono::DateTime::parse_from_rfc2822(value).map(|date| {
                (date.with_timezone(&chrono::Utc) - chrono::Utc::now())
                    .to_std()
                    .unwrap_or_default()
            })
        })
        .ok()
}

/// Compute the exponential backoff delay for a given zero-based attempt index,
/// with full jitter, capped at `max_delay`.
pub(super) fn backoff_delay(config: &RetryConfig, attempt: u32) -> Duration {
    // base * 2^attempt, saturating, then capped.
    let factor = 1u64.checked_shl(attempt).unwrap_or(u64::MAX);
    let raw_ms = (config.base_delay.as_millis() as u64).saturating_mul(factor);
    let capped_ms = raw_ms.min(config.max_delay.as_millis() as u64);
    Duration::from_millis(jitter_ms(capped_ms))
}

/// Apply "full jitter": a random value in `[ceil(ms/2), ms]`. Keeps a sensible
/// floor so backoff still grows while spreading out concurrent retries.
fn jitter_ms(ms: u64) -> u64 {
    if ms == 0 {
        return 0;
    }
    // Cheap, dependency-free jitter source derived from the wall clock.
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    let half = ms / 2;
    let span = ms - half; // = ceil(ms/2)
    half + (nanos % (span + 1))
}
