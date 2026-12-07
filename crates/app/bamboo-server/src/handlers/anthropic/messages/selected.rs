//! Anthropic response projection for an already admitted Root run.

use std::time::Duration;

use actix_web::{
    body::{to_bytes, EitherBody, MessageBody},
    dev::{ServiceRequest, ServiceResponse},
    http::{header, Method, StatusCode},
    middleware::Next,
    web, Error, HttpRequest, HttpResponse,
};
use bamboo_domain::TokenUsage;
use bytes::Bytes;
use futures::{Stream, StreamExt};
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::{
    app_state::AppState,
    handlers::llm_compat::{
        activation,
        selected_output::{
            check_finish, response, visible_text, Observation, OutputError, MODEL, REVISED,
            UNAVAILABLE,
        },
    },
};

use super::super::stream::format_sse_event;

fn usage(usage: Option<TokenUsage>) -> Value {
    json!({
        "input_tokens": usage.map(|usage| usage.prompt_tokens),
        "output_tokens": usage.map(|usage| usage.completion_tokens),
    })
}

fn message(
    id: &str,
    content: Value,
    stop_reason: Option<&str>,
    measured: Option<TokenUsage>,
) -> Value {
    json!({
        "id": id, "type": "message", "role": "assistant", "model": MODEL,
        "content": content, "stop_reason": stop_reason, "stop_sequence": null,
        "usage": usage(measured),
    })
}

fn error_body(status: StatusCode, code: Option<&str>, message: &str) -> Value {
    let error_type = match status {
        StatusCode::UNAUTHORIZED => "authentication_error",
        StatusCode::FORBIDDEN => "permission_error",
        StatusCode::NOT_FOUND | StatusCode::GONE => "not_found_error",
        StatusCode::TOO_MANY_REQUESTS => "rate_limit_error",
        status if status.is_client_error() => "invalid_request_error",
        _ => "api_error",
    };
    let mut body = json!({"type": "error", "error": {"type": error_type, "message": message}});
    if let Some(code) = code {
        body["error"]["code"] = json!(code);
    }
    body
}

fn output_error(error: OutputError) -> Value {
    error_body(error.status, Some(error.code), error.message)
}

async fn admission_error(native: HttpResponse) -> HttpResponse {
    let (mut head, body) = native.into_parts();
    let status = match head.status() {
        status if status.is_client_error() || status.is_server_error() => status,
        _ => StatusCode::BAD_GATEWAY,
    };
    let details = to_bytes(body)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .unwrap_or_default();
    let error = &details["error"];
    let message = if status.is_client_error() {
        error["message"]
            .as_str()
            .or_else(|| error.as_str())
            .unwrap_or("The selected run was not admitted")
    } else {
        "The selected run could not be admitted"
    };
    let body = error_body(status, error["code"].as_str(), message);
    *head.status_mut() = status;
    let headers = head.headers_mut();
    headers.remove(header::CONTENT_LENGTH);
    headers.remove(header::TRANSFER_ENCODING);
    headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    head.set_body(body.to_string()).map_into_boxed_body()
}

/// Render an access decision that arrives before the selected Messages handler.
pub(crate) async fn selected_access_errors<B: MessageBody + 'static>(
    request: ServiceRequest,
    next: Next<B>,
) -> Result<ServiceResponse<EitherBody<B>>, Error> {
    let selected = request.method() == Method::POST
        && request.path() == "/anthropic/v1/messages"
        && activation::completion_requested(request.request());
    let response = next.call(request).await?;
    if !selected
        || !matches!(
            response.status(),
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
        )
    {
        return Ok(response.map_into_left_body());
    }
    let (request, response) = response.into_parts();
    let response = admission_error(response.map_into_boxed_body()).await;
    Ok(ServiceResponse::new(request, response).map_into_right_body())
}

pub(super) fn invalid_body() -> HttpResponse {
    let error = OutputError {
        status: StatusCode::BAD_REQUEST,
        code: "unsupported_bamboo_activation_body",
        message: "Messages completion requires model=bamboo-agent, empty messages/tools, a positive max_tokens, and optional stream",
    };
    HttpResponse::build(error.status)
        .insert_header(("Cache-Control", "no-store"))
        .json(output_error(error))
}

fn event(kind: &str, mut body: Value) -> Bytes {
    body["type"] = json!(kind);
    Bytes::from(format_sse_event(kind, body))
}

fn stream(
    observation: Observation,
    id: String,
) -> impl Stream<Item = Result<Bytes, actix_web::Error>> {
    async_stream::stream! {
        yield Ok(event("message_start", json!({"message": message(&id, json!([]), None, None)})));
        let mut updates = Box::pin(observation.updates(true));
        let mut sent = String::new();
        let mut heartbeat = tokio::time::interval_at(
            Instant::now() + Duration::from_secs(15),
            Duration::from_secs(15),
        );
        loop {
            let update = tokio::select! {
                update = updates.next() => update.unwrap_or(Err(UNAVAILABLE)),
                _ = heartbeat.tick() => {
                    yield Ok(event("ping", json!({})));
                    continue;
                }
            };
            let snapshot = match update {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    yield Ok(event("error", output_error(error)));
                    return;
                }
            };
            let finish = snapshot.final_status.map(|_| check_finish(&snapshot));
            let text = visible_text(&snapshot);
            let Some(delta) = text.strip_prefix(sent.as_str()) else {
                yield Ok(event("error", output_error(finish.and_then(Result::err).unwrap_or(REVISED))));
                return;
            };
            if !delta.is_empty() {
                if sent.is_empty() {
                    yield Ok(event("content_block_start", json!({
                        "index": 0, "content_block": {"type": "text", "text": ""},
                    })));
                }
                yield Ok(event("content_block_delta", json!({
                    "index": 0, "delta": {"type": "text_delta", "text": delta},
                })));
                sent = text;
            }
            if let Some(finish) = finish {
                if let Err(error) = finish {
                    yield Ok(event("error", output_error(error)));
                    return;
                }
                if !sent.is_empty() {
                    yield Ok(event("content_block_stop", json!({"index": 0})));
                }
                yield Ok(event("message_delta", json!({
                    "delta": {"stop_reason": "end_turn", "stop_sequence": null},
                    "usage": usage(snapshot.provider_usage),
                })));
                yield Ok(event("message_stop", json!({})));
                return;
            }
        }
    }
}

pub(super) async fn complete(
    state: web::Data<AppState>,
    http: HttpRequest,
    streaming: bool,
) -> HttpResponse {
    let run = match activation::activate_completion(state.clone(), http).await {
        Ok(run) => run,
        Err(response) => return admission_error(*response).await,
    };
    let observation = match Observation::open(state, &run).await {
        Ok(observation) => observation,
        Err(error) => return response(&run, error.status).json(output_error(error)),
    };
    let id = format!("msg_{}", run.run_id);
    if streaming {
        return response(&run, StatusCode::OK)
            .content_type("text/event-stream")
            .streaming(stream(observation, id));
    }

    let mut updates = Box::pin(observation.updates(false));
    let result = updates
        .next()
        .await
        .unwrap_or(Err(UNAVAILABLE))
        .and_then(|snapshot| {
            check_finish(&snapshot)?;
            let text = visible_text(&snapshot);
            let content = if text.is_empty() {
                json!([])
            } else {
                json!([{"type": "text", "text": text}])
            };
            Ok(message(
                &id,
                content,
                Some("end_turn"),
                snapshot.provider_usage,
            ))
        });
    match result {
        Ok(body) => response(&run, StatusCode::OK).json(body),
        Err(error) => response(&run, error.status).json(output_error(error)),
    }
}
