//! Gemini response projection for a receipt-selected Root run.

use actix_web::{http::StatusCode, web, Error, HttpRequest, HttpResponse};
use bamboo_domain::TokenUsage;
use bytes::Bytes;
use futures::{Stream, StreamExt};
use serde_json::{json, Value};
use tokio::time::MissedTickBehavior;

use crate::{
    app_state::AppState,
    handlers::llm_compat::{
        activation,
        selected_output::{response, visible_text, Observation, OutputError, OutputEvent, MODEL},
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

pub(crate) fn error_body(status: StatusCode, code: Option<&str>, message: &str) -> Value {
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
    activation::invalid_completion(error_body, "Selected Gemini completion requires URL model=bamboo-agent, empty contents or one user content with empty parts, and optional empty tools")
}

fn frame(body: Value) -> Bytes {
    Bytes::from(format!("data: {body}\n\n"))
}

fn stream(observation: Observation, run_id: String) -> impl Stream<Item = Result<Bytes, Error>> {
    async_stream::stream! {
        let mut events = Box::pin(observation.events(MissedTickBehavior::Burst));
        while let Some(event) = events.next().await {
            match event {
                OutputEvent::Heartbeat => {
    // Some Gemini SDKs attempt to parse SSE comment lines as JSON.
                        yield Ok(frame(response_body(&run_id, "", false, None)));
                }
                OutputEvent::Delta { delta, .. } =>                 yield Ok(frame(response_body(&run_id, &delta, false, None))),
                OutputEvent::Completed { snapshot, .. } =>                 yield Ok(frame(response_body(&run_id, "", true, snapshot.provider_usage))),
                OutputEvent::Failed { error, .. } => yield Ok(frame(output_error(error))),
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

    match observation.finished().await {
        Ok(snapshot) => response(&run, StatusCode::OK).json(response_body(
            &run.run_id,
            &visible_text(&snapshot),
            true,
            snapshot.provider_usage,
        )),
        Err(error) => response(&run, error.status).json(output_error(error)),
    }
}
