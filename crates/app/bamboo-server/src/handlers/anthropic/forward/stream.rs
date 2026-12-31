use super::super::stream::{
    format_sse_data, format_sse_event, map_completion_stream_chunk, AnthropicStreamState,
};
use super::{Endpoint, Forward};
use crate::error::AppError;
use crate::handlers::llm_compat::usage::{
    build_estimated_usage, estimate_text_tokens, forward_usage,
};
use crate::handlers::openai::helpers::stream_utils::convert_chunk_to_openai;
use actix_web::HttpResponse;
use async_stream::stream;
use bamboo_llm::types::{LLMChunk, ProviderUsageSnapshot};
use bamboo_llm::LLMStream;
use bamboo_metrics::types::ForwardStatus;
use bytes::Bytes;
use futures::StreamExt;
use serde_json::{json, Value};

impl Forward {
    pub(super) fn stream(self, endpoint: Endpoint, mut stream: LLMStream) -> HttpResponse {
        let Forward {
            metrics,
            forward_id,
            response_model: model,
            estimated_prompt_tokens,
        } = self;
        let body = stream! {
            let mut messages = match endpoint {
                Endpoint::Messages => Some(AnthropicStreamState::new(model.clone())),
                Endpoint::Complete => None,
            };
            let mut provider_usage = ProviderUsageSnapshot::default();
            let mut terminal_chunk = None;
            let mut completion_text = String::new();
            let done = Bytes::from_static(b"data: [DONE]\n\n");
            while let Some(result) = stream.next().await {
                let chunk = match result {
                    Ok(chunk) => chunk,
                    Err(error) => {
                        let message = format!("Stream error: {error}");
                        metrics.forward_failed(forward_id, message.clone());
                        let error = json!({
                            "type": "error",
                            "error": {"type": "api_error", "message": message}
                        });
                        let payload = match endpoint {
                            Endpoint::Messages => format_sse_event("error", error),
                            Endpoint::Complete => format_sse_data(error),
                        };
                        yield Ok::<Bytes,AppError>(Bytes::from(payload));
                        // Legacy Complete emitted its error terminator and
                        // then the EOF terminator. Preserve both on the wire.
                        if matches!(endpoint, Endpoint::Complete) {
                            yield Ok(done.clone());
                        }
                        yield Ok(done);
                        return;
                    }
                };
                if let LLMChunk::Token(text) = &chunk {
                    completion_text.push_str(text);
                }
                if messages.is_some() {
                    // Messages attaches final usage to its stop event. Legacy
                    // Complete maps Done immediately and keeps reading to EOF.
                    if matches!(chunk, LLMChunk::Done) {
                        terminal_chunk = convert_chunk_to_openai(chunk, &model);
                        break;
                    }
                    if let Some(snapshot) = chunk.provider_usage_snapshot() {
                        provider_usage = snapshot;
                    }
                }
                if let Some(chunk) = convert_chunk_to_openai(chunk, &model) {
                    let payload = match &mut messages {
                        Some(state) => state.handle_chunk(&chunk),
                        None => map_completion_stream_chunk(&chunk, &model),
                    };
                    if !payload.is_empty() {
                        yield Ok(Bytes::from(payload));
                    }
                }
            }
            if let Some(mut state) = messages {
                let (usage, details) = forward_usage(provider_usage, estimated_prompt_tokens, || {
                    estimate_text_tokens(&completion_text)
                });
                // A client may close the body as soon as message_stop arrives.
                metrics.forward_completed_with_details(
                    forward_id, chrono::Utc::now(), Some(200), ForwardStatus::Success, Some(usage), details, None,
                );
                state.set_final_usage(message_delta_usage(provider_usage));
                let payload = match terminal_chunk {
                    Some(chunk) => state.handle_chunk(&chunk),
                    None => state.finish(None),
                };
                yield Ok(Bytes::from(payload));
                yield Ok(done);
            } else {
                yield Ok(done);
                metrics.forward_succeeded(forward_id, build_estimated_usage(
                    estimated_prompt_tokens, estimate_text_tokens(&completion_text),
                ));
            }
        };
        HttpResponse::Ok()
            .content_type("text/event-stream")
            .streaming(body)
    }
}

fn message_delta_usage(usage: ProviderUsageSnapshot) -> Value {
    let fresh_input = usage.input_tokens.and_then(|total| {
        total
            .checked_sub(usage.cache_read_input_tokens.unwrap_or(0))?
            .checked_sub(usage.cache_creation_input_tokens.unwrap_or(0))
    });
    Value::Object(
        [
            ("input_tokens", fresh_input),
            ("output_tokens", Some(usage.output_tokens.unwrap_or(0))),
            (
                "cache_creation_input_tokens",
                usage.cache_creation_input_tokens,
            ),
            ("cache_read_input_tokens", usage.cache_read_input_tokens),
        ]
        .into_iter()
        .filter_map(|(name, count)| count.map(|count| (name.to_owned(), Value::from(count))))
        .collect(),
    )
}
