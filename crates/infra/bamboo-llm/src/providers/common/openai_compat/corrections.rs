use crate::provider::Result;
use crate::retry::{send_provider_request_with_remaining_attempt, RetryConfig};
use reqwest::{RequestBuilder, Response, StatusCode};
use serde_json::{json, Value};
pub(crate) enum ChatCompletionsResponse {
    Streaming(Response),
    Rejected {
        status: StatusCode,
        body: String,
        corrected_disable: bool,
    },
}

pub(crate) enum ChatCompletionsCorrection {
    None,
    ReasoningDisable,
    CompressionTokenLimit,
}

/// Correct an explicit wire rejection once on the same Chat Completions route.
/// A metered Work reservation owns exactly one physical send.
pub(crate) async fn send_chat_completions(
    retry: &RetryConfig,
    provider: &str,
    request: impl Fn(&Value) -> RequestBuilder,
    mut body: Value,
    correction: ChatCompletionsCorrection,
) -> Result<ChatCompletionsResponse> {
    let (response, remaining_attempt) =
        send_provider_request_with_remaining_attempt(retry, provider, || request(&body)).await?;
    let status = response.status();
    if status.is_success() {
        if let Some(diagnostics) = crate::provider::current_completion_diagnostics() {
            diagnostics.observe_chat_input(&body);
        }
        return Ok(ChatCompletionsResponse::Streaming(response));
    }
    let rejection = response.text().await?;
    if let Some(attempt) = remaining_attempt.filter(|_| {
        status == StatusCode::BAD_REQUEST
            && !looks_like_responses_only_error(status, &rejection)
            && match &correction {
                ChatCompletionsCorrection::None => false,
                ChatCompletionsCorrection::ReasoningDisable => {
                    correct_rejected_chat_disable(&mut body, &rejection)
                }
                ChatCompletionsCorrection::CompressionTokenLimit => {
                    correct_rejected_compression_limit(&mut body, &rejection)
                }
            }
    }) {
        if let Some(response) = attempt
            .send(|| {
                tracing::info!(target: super::LOG_TARGET,"Retrying an explicitly rejected Chat Completions control");
                request(&body)
            })
            .await?
        {
            let status = response.status();
            if status.is_success() {
                if let Some(diagnostics) = crate::provider::current_completion_diagnostics() {
                    diagnostics.observe_chat_input(&body);
                }
                return Ok(ChatCompletionsResponse::Streaming(response));
            }
            return Ok(ChatCompletionsResponse::Rejected {
                status,
                body: response.text().await?,
                corrected_disable: matches!(
                    correction,
                    ChatCompletionsCorrection::ReasoningDisable
                ),
            });
        }
    }
    Ok(ChatCompletionsResponse::Rejected {
        status,
        body: rejection,
        corrected_disable: false,
    })
}

fn correct_rejected_compression_limit(body: &mut Value, rejection: &str) -> bool {
    let Ok(rejection) = serde_json::from_str::<Value>(rejection) else {
        return false;
    };
    let error = rejection.get("error").unwrap_or(&rejection);
    let param = error.get("param").and_then(Value::as_str);
    let code = error.get("code").and_then(Value::as_str);
    if !matches!(
        (param, code),
        (
            Some("max_tokens"),
            Some("unsupported_parameter" | "unknown_parameter")
        ) | (
            Some("max_completion_tokens"),
            Some("missing_required_parameter")
        )
    ) {
        return false;
    }
    if body.get("reasoning_effort").is_some() {
        return false;
    }
    use_chat_completion_limit(body)
}

pub(crate) fn use_chat_completion_limit(body: &mut Value) -> bool {
    let Some(fields) = body.as_object_mut() else {
        return false;
    };
    if fields.contains_key("max_completion_tokens") {
        return false;
    }
    let Some(limit) = fields.remove("max_tokens") else {
        return false;
    };
    fields.insert("max_completion_tokens".into(), limit);
    true
}

pub(crate) fn looks_like_responses_only_error(status: StatusCode, body: &str) -> bool {
    if !matches!(status.as_u16(), 400 | 404 | 405 | 409 | 415 | 422) {
        return false;
    }
    let body = body.to_ascii_lowercase();
    body.contains("/responses") || body.contains("responses api") || body.contains("use responses")
}

fn correct_rejected_chat_disable(body: &mut Value, rejection: &str) -> bool {
    let Some(body) = body.as_object_mut() else {
        return false;
    };
    if body.get("reasoning_effort").and_then(Value::as_str) != Some("none")
        || body.contains_key("enable_thinking")
    {
        return false;
    }

    let parsed = serde_json::from_str::<Value>(rejection).ok();
    let error = parsed
        .as_ref()
        .map(|root| root.get("error").unwrap_or(root));
    let message = error
        .and_then(|error| {
            error
                .get("message")
                .and_then(Value::as_str)
                .or_else(|| error.as_str())
        })
        .or_else(|| parsed.is_none().then_some(rejection))
        .unwrap_or_default()
        .to_ascii_lowercase();
    let param = error
        .and_then(|error| error.get("param"))
        .filter(|p| !p.is_null());
    let effort_param = param.and_then(Value::as_str) == Some("reasoning_effort");
    if param.is_some() && !effort_param {
        return false;
    }
    if !effort_param && !message.contains("reasoning_effort") {
        return false;
    }

    let invalid_value = effort_param
        && matches!(
            error
                .and_then(|error| error.get("code"))
                .and_then(Value::as_str),
            Some("invalid_value" | "unsupported_value")
        );
    let mentions_none = message
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .any(|word| word == "none");
    let rejects_none = mentions_none
        && ["unsupported", "not support", "invalid", "not allowed"]
            .iter()
            .any(|phrase| message.contains(phrase));
    let lists_enabled_levels = !mentions_none
        && message.contains("low")
        && message.contains("high")
        && [
            "only support",
            "be one of",
            "valid values",
            "allowed values",
        ]
        .iter()
        .any(|phrase| message.contains(phrase));
    if !(invalid_value || rejects_none || lists_enabled_levels) {
        return false;
    }

    body.remove("reasoning_effort");
    body.insert("enable_thinking".into(), json!(false));
    true
}
