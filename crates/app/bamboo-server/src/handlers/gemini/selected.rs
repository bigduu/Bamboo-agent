//! Gemini response projection for a receipt-selected Root run.

use std::time::Duration;

use actix_web::{
    body::{EitherBody, MessageBody},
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

use super::request::GeminiCompletionBody;

fn response_body(run_id: &str, text: &str, finished: bool, usage: Option<TokenUsage>) -> Value {
    let parts = if text.is_empty() {
        json!([])
    } else {
        json!([{"text": text}])
    };
    let mut body = json!({
        "candidates": [{"index": 0, "content": {"role": "model", "parts": parts}}],
        "modelVersion": MODEL,
        "responseId": run_id,
    });
    if finished {
        body["candidates"][0]["finishReason"] = json!("STOP");
    }
    if let Some(usage) = usage {
        // The run retains normalized counts, including tool prompts and thinking.
        // Only the total corresponds to a Gemini field without that breakdown.
        body["usageMetadata"] = json!({"totalTokenCount": usage.total_tokens});
    }
    body
}

fn error_body(status: StatusCode, code: Option<&str>, message: &str) -> Value {
    let name = match status {
        StatusCode::UNAUTHORIZED => "UNAUTHENTICATED",
        StatusCode::FORBIDDEN => "PERMISSION_DENIED",
        StatusCode::NOT_FOUND | StatusCode::GONE => "NOT_FOUND",
        StatusCode::CONFLICT => "ABORTED",
        StatusCode::PAYLOAD_TOO_LARGE | StatusCode::TOO_MANY_REQUESTS => "RESOURCE_EXHAUSTED",
        StatusCode::NOT_IMPLEMENTED => "UNIMPLEMENTED",
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => "UNAVAILABLE",
        StatusCode::GATEWAY_TIMEOUT => "DEADLINE_EXCEEDED",
        status if status.is_client_error() => "INVALID_ARGUMENT",
        _ => "INTERNAL",
    };
    let mut body = json!({"error": {"code": status.as_u16(), "status": name, "message": message}});
    if let Some(code) = code {
        body["error"]["details"] = json!([{
            "@type": "type.googleapis.com/google.rpc.ErrorInfo",
            "domain": "bamboo-agent",
            "reason": code.to_ascii_uppercase(),
        }]);
    }
    body
}

fn output_error(error: OutputError) -> Value {
    error_body(error.status, Some(error.code), error.message)
}

pub(super) fn invalid_body() -> HttpResponse {
    HttpResponse::BadRequest()
        .insert_header((header::CACHE_CONTROL, "no-store"))
        .json(error_body(
            StatusCode::BAD_REQUEST,
            Some("unsupported_bamboo_activation_body"),
            "Selected Gemini completion requires URL model=bamboo-agent, empty contents or one user content with empty parts, and optional empty tools",
        ))
}

pub(crate) async fn selected_access_errors<B: MessageBody + 'static>(
    request: ServiceRequest,
    next: Next<B>,
) -> Result<ServiceResponse<EitherBody<B>>, Error> {
    let path = request.path();
    let selected = request.method() == Method::POST
        && path.starts_with("/gemini/v1beta/models/")
        && (path.ends_with(":generateContent") || path.ends_with(":streamGenerateContent"))
        && activation::completion_requested(request.request());
    activation::format_selected_access_errors(request, next, selected, error_body).await
}

fn frame(body: Value) -> Bytes {
    Bytes::from(format!("data: {body}\n\n"))
}

fn stream(observation: Observation, run_id: String) -> impl Stream<Item = Result<Bytes, Error>> {
    async_stream::stream! {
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
                    // Some Gemini SDKs attempt to parse SSE comment lines as JSON.
                    yield Ok(frame(response_body(&run_id, "", false, None)));
                    continue;
                }
            };
            let snapshot = match update {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    yield Ok(frame(output_error(error)));
                    return;
                }
            };
            let finish = snapshot.final_status.map(|_| check_finish(&snapshot));
            let text = visible_text(&snapshot);
            let Some(delta) = text.strip_prefix(sent.as_str()) else {
                yield Ok(frame(output_error(finish.and_then(Result::err).unwrap_or(REVISED))));
                return;
            };
            if !delta.is_empty() {
                yield Ok(frame(response_body(&run_id, delta, false, None)));
                sent = text;
            }
            if let Some(finish) = finish {
                let terminal = match finish {
                    Ok(()) => response_body(&run_id, "", true, snapshot.provider_usage),
                    Err(error) => output_error(error),
                };
                yield Ok(frame(terminal));
                return;
            }
        }
    }
}

pub(super) async fn complete(
    state: web::Data<AppState>,
    http: HttpRequest,
    model: &str,
    body: GeminiCompletionBody,
    streaming: bool,
) -> HttpResponse {
    if model != MODEL || body.contents.len() > 1 {
        return invalid_body();
    }
    let run = match activation::activate_completion(state.clone(), http).await {
        Ok(run) => run,
        Err(response) => return activation::format_admission_error(*response, error_body).await,
    };
    let observation = match Observation::open(state, &run).await {
        Ok(observation) => observation,
        Err(error) => return response(&run, error.status).json(output_error(error)),
    };
    if streaming {
        return response(&run, StatusCode::OK)
            .content_type("text/event-stream")
            .streaming(stream(observation, run.run_id.clone()));
    }

    let mut updates = Box::pin(observation.updates(false));
    let result = updates
        .next()
        .await
        .unwrap_or(Err(UNAVAILABLE))
        .and_then(|snapshot| {
            check_finish(&snapshot)?;
            let text = visible_text(&snapshot);
            Ok(response_body(
                &run.run_id,
                &text,
                true,
                snapshot.provider_usage,
            ))
        });
    match result {
        Ok(body) => response(&run, StatusCode::OK).json(body),
        Err(error) => response(&run, error.status).json(output_error(error)),
    }
}
