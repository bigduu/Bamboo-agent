//! Anthropic-compatible gateways can return an opening rejection inside HTTP 200.
use super::*;
use crate::retry::{send_anthropic_with_retry, InitialRequestBudget, InitialResponse, RetryConfig};
use bamboo_domain::JsonFields;
use futures::{stream, StreamExt};
use reqwest::{RequestBuilder, StatusCode};

fn transient(status: u16) -> Option<StatusCode> {
    let status = StatusCode::from_u16(status).ok()?;
    (status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error()).then_some(status)
}

/// Interpret the error envelope at the parser boundary. Never search serialized
/// assistant output or an arbitrary error string for a bare three-digit number.
pub(super) fn transient_status(envelope: &Value) -> Option<StatusCode> {
    if envelope.get("type").is_some_and(|t| t != "error") {
        return None;
    }
    let error = envelope.get("error")?.as_object()?;
    let kind = error.str_field("type").unwrap_or("");
    if !matches!(kind, "" | "api_error" | "rate_limit_error" | "server_error") {
        return None;
    }
    let inferred = match error.get("code").unwrap_or(&Value::Null) {
        Value::Null => match kind {
            "rate_limit_error" => Some(StatusCode::TOO_MANY_REQUESTS),
            "server_error" => Some(StatusCode::INTERNAL_SERVER_ERROR),
            _ => None,
        },
        Value::String(code) => match code.as_str() {
            "server_error" => Some(StatusCode::INTERNAL_SERVER_ERROR),
            "rate_limit_error"
            | "Throttling"
            | "ResourceExhausted"
            | "ServiceOverloaded"
            | "Throttling.ServiceOverloaded"
            | "Throttling.ResourceExhausted" => Some(StatusCode::TOO_MANY_REQUESTS),
            _ => Some(transient(code.parse().ok()?)?),
        },
        value => Some(transient(value.as_u64()?.try_into().ok()?)?),
    };
    let mut reported = None;
    for field in ["status", "status_code", "http_status"] {
        for value in [error.get(field), envelope.get(field)]
            .into_iter()
            .flatten()
        {
            let status = transient(match value.as_str() {
                Some(s) => s.parse().ok()?,
                None => value.as_u64()?.try_into().ok()?,
            })?;
            reported.get_or_insert(status);
        }
    }
    if reported.is_some() {
        return reported;
    }
    let message = error.str_field("message").unwrap_or("");
    if let Some((_, tail)) = message.split_once("HTTP_STATUS/") {
        return transient(tail.split_whitespace().next()?.parse().ok()?);
    }
    if let Some((status, _)) = message.strip_prefix('<').and_then(|s| s.split_once('>')) {
        return transient(status.parse().ok()?);
    }
    if gateway_lookup_failed(message) {
        return Some(StatusCode::BAD_GATEWAY);
    }
    inferred
}

// This gateway omits the HTTP_STATUS marker. Require the complete lookup
// diagnostic and a single host so unrelated text ending in "(502)" stays terminal.
fn gateway_lookup_failed(message: &str) -> bool {
    let Some(host) = message
        .strip_prefix("dial tcp: lookup ")
        .and_then(|text| text.strip_suffix(": no such host (502)"))
    else {
        return false;
    };
    host.len() <= 253
        && host.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'-')
        })
}

struct Attempt {
    stream: LLMStream,
    state: Arc<Mutex<AnthropicStreamState>>,
    retry_after: Option<std::time::Duration>,
}

impl Attempt {
    async fn start(response: InitialResponse, parser: AnthropicStreamState) -> Result<Self> {
        let status = response.status();
        if !status.is_success() {
            let text = response.text().await.map_err(LLMError::Http)?;
            if status == 401 || status == 403 {
                return Err(anthropic_auth_error(status, text));
            }
            return Err(LLMError::Api(format!(
                "Anthropic API error: HTTP {status}: {text}"
            )));
        }

        let retry_after = response.retry_after();
        let diagnostics = parser.completion_diagnostics.clone();
        let state = Arc::new(Mutex::new(parser));
        // The retry is polled after the original provider call has returned.
        // Let the SSE parser capture the same usage and progress observer.
        let start = async { anthropic_response_stream(response.into_response(), state.clone()) };
        let stream = match diagnostics {
            Some(handle) => crate::provider::scope_completion_diagnostics(handle, start).await,
            None => start.await,
        };
        Ok(Self {
            stream,
            state,
            retry_after,
        })
    }
}

pub(super) async fn open(
    config: RetryConfig,
    budget: InitialRequestBudget,
    build: impl Fn() -> RequestBuilder + Send + Sync + 'static,
    new_state: impl Fn() -> AnthropicStreamState + Send + Sync + 'static,
) -> Result<LLMStream> {
    let response = send_anthropic_with_retry(&config, &budget, &build).await?;
    let first = Attempt::start(response, new_state()).await?;
    // Keep body reads lazy so the stream watchdog still observes raw bytes,
    // comments and pings. Drop the request body once replay becomes unsafe.
    let retry = Some(Box::new((budget, build, new_state)));
    Ok(Box::pin(stream::try_unfold(
        (first, retry),
        move |(mut attempt, mut retry)| async move {
            while let Some(item) = attempt.stream.next().await {
                if let Some(context) = retry.as_deref() {
                    let (started, failure) = {
                        let parser = bamboo_domain::poison::recover_silently(attempt.state.lock());
                        (parser.response_started, parser.opening_error)
                    };
                    if let (Err(_), Some(status)) = (&item, failure) {
                        let hint = attempt.retry_after;
                        drop(attempt);
                        let (budget, build, new_state) = context;
                        let response = budget
                            .retry_anthropic_opening(&config, build, status, hint)
                            .await?;
                        attempt = Attempt::start(response, new_state()).await?;
                        continue;
                    }
                    if started || !matches!(item, Ok(LLMChunk::TransportActivity)) {
                        retry = None;
                    }
                }
                return Ok(Some((item?, (attempt, retry))));
            }
            Ok(None)
        },
    )))
}
