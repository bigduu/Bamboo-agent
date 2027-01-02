use actix_web::{web, HttpResponse};
use futures::StreamExt;

use crate::handlers::openai::forward::ForwardedRequest;
use crate::{app_state::AppState, error::AppError};
use bamboo_metrics::types::ForwardStatus;

use super::super::helpers::now_unix_ts;
use super::output::{build_completed_response, ResponseOutput, Update};

pub(super) async fn respond(
    app_state: web::Data<AppState>,
    mut forwarded: ForwardedRequest,
) -> Result<HttpResponse, AppError> {
    let mut parts = ResponseOutput::default();
    let mut upstream_response_id: Option<String> = None;
    let mut saw_done = false;
    let mut raw_completed_response: Option<serde_json::Value> = None;

    while let Some(chunk_result) = forwarded.chunks.next().await {
        match chunk_result.map(|chunk| parts.push(chunk)) {
            Ok(Update::Native { event_type, data }) => {
                if event_type == "response.completed" {
                    raw_completed_response = data.get("response").cloned();
                }
            }
            Ok(Update::Id(response_id)) => {
                upstream_response_id = Some(response_id);
            }
            Ok(Update::Done) => {
                saw_done = true;
                break;
            }
            Ok(Update::Text(_) | Update::ToolCall | Update::None) => {}
            Err(error) => {
                app_state
                    .metrics_service
                    .collector()
                    .forward_failed(forwarded.forward_id, error.to_string());
                return Err(AppError::InternalError(anyhow::anyhow!(
                    "Stream error: {}",
                    error
                )));
            }
        }
    }

    if !saw_done {
        let message = "Stream ended before a protocol completion event";
        app_state
            .metrics_service
            .collector()
            .forward_failed(forwarded.forward_id, message.to_string());
        return Err(AppError::InternalError(anyhow::anyhow!(message)));
    }

    let completion_tokens = parts.completion_tokens();
    let provider_usage = parts.usage;
    let response_id =
        upstream_response_id.unwrap_or_else(|| format!("resp_{}", uuid::Uuid::new_v4()));
    let message_id = format!("msg_{}", uuid::Uuid::new_v4());
    let created_at = now_unix_ts();

    let output = parts.into_items(&message_id);
    let response_usage = provider_usage.response_usage();
    let (metrics_usage, metrics_details) =
        provider_usage.metrics_usage(forwarded.estimated_prompt_tokens, completion_tokens);
    app_state
        .metrics_service
        .collector()
        .forward_completed_with_details(
            forwarded.forward_id,
            chrono::Utc::now(),
            Some(200),
            ForwardStatus::Success,
            Some(metrics_usage),
            metrics_details,
            None,
        );

    if let Some(mut raw_response) = raw_completed_response {
        if raw_response
            .get("usage")
            .is_none_or(serde_json::Value::is_null)
        {
            if let Some(usage) = response_usage.as_ref() {
                raw_response["usage"] = serde_json::to_value(usage).unwrap_or_default();
            }
        }
        return Ok(HttpResponse::Ok().json(raw_response));
    }

    let resp = build_completed_response(
        response_id,
        created_at,
        forwarded.display_model,
        output,
        response_usage,
    );

    Ok(HttpResponse::Ok().json(resp))
}
