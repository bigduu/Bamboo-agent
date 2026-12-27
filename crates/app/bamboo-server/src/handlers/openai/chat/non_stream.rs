use actix_web::{web, HttpResponse};

use crate::handlers::openai::forward::ForwardedRequest;
use crate::{app_state::AppState, error::AppError};
use bamboo_llm::api::models::{FunctionCall, ToolCall};
use bamboo_metrics::types::ForwardStatus;

use crate::handlers::llm_compat::usage::{build_estimated_usage, estimate_completion_tokens};
use crate::handlers::openai::helpers::build_completion_response;

pub(super) async fn respond(
    app_state: web::Data<AppState>,
    mut forwarded: ForwardedRequest,
) -> Result<HttpResponse, AppError> {
    use futures::StreamExt;
    let mut content = String::new();
    let mut tool_calls: Option<Vec<ToolCall>> = None;

    while let Some(chunk_result) = forwarded.chunks.next().await {
        match chunk_result {
            Ok(bamboo_llm::types::LLMChunk::ResponseId(_)) => {}
            Ok(bamboo_llm::types::LLMChunk::Token(text)) => {
                content.push_str(&text);
            }
            Ok(bamboo_llm::types::LLMChunk::ReasoningToken(_)) => {}
            Ok(bamboo_llm::types::LLMChunk::ToolCalls(calls)) => {
                tool_calls = Some(convert_tool_calls(calls));
            }
            // Indexed variant: drop indices, same behavior. #236.
            Ok(bamboo_llm::types::LLMChunk::ToolCallsIndexed(calls)) => {
                tool_calls = Some(convert_tool_calls(
                    calls.into_iter().map(|(_, call)| call).collect(),
                ));
            }
            Ok(bamboo_llm::types::LLMChunk::TransportActivity) => {}
            Ok(bamboo_llm::types::LLMChunk::ResponsesEvent { .. }) => {}
            Ok(bamboo_llm::types::LLMChunk::ProviderTranscriptItem(_)) => {}
            Ok(bamboo_llm::types::LLMChunk::CacheUsage { .. }) => {}
            Ok(bamboo_llm::types::LLMChunk::ProviderUsage { .. }) => {}
            Ok(bamboo_llm::types::LLMChunk::ProviderUsageReplace(_)) => {}
            Ok(bamboo_llm::types::LLMChunk::ReasoningSignature(_)) => {}
            Ok(bamboo_llm::types::LLMChunk::UsageSummary { .. }) => {}
            Ok(bamboo_llm::types::LLMChunk::Done) => break,
            Err(error) => {
                app_state.metrics_service.collector().forward_completed(
                    forwarded.forward_id,
                    chrono::Utc::now(),
                    None,
                    ForwardStatus::Error,
                    None,
                    Some(error.to_string()),
                );
                return Err(AppError::InternalError(anyhow::anyhow!(
                    "Stream error: {}",
                    error
                )));
            }
        }
    }

    let completion_tokens = estimate_completion_tokens(&content);
    let response = build_completion_response(content, tool_calls, &forwarded.display_model);
    let usage = build_estimated_usage(forwarded.estimated_prompt_tokens, completion_tokens);
    app_state.metrics_service.collector().forward_completed(
        forwarded.forward_id,
        chrono::Utc::now(),
        Some(200),
        ForwardStatus::Success,
        Some(usage),
        None,
    );
    Ok(HttpResponse::Ok().json(response))
}

fn convert_tool_calls(calls: Vec<bamboo_agent_core::tools::ToolCall>) -> Vec<ToolCall> {
    calls
        .into_iter()
        .map(|tool_call| ToolCall {
            id: tool_call.id,
            tool_type: tool_call.tool_type,
            function: FunctionCall {
                name: tool_call.function.name,
                arguments: tool_call.function.arguments,
            },
        })
        .collect()
}
