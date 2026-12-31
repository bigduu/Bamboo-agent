mod sse;

#[cfg(test)]
mod tests;

use actix_web::{Error as ActixError, HttpResponse};
use futures::StreamExt;

use bamboo_llm::{provider::LLMStream, LLMChunk};
use bamboo_metrics::MetricsCollector;

use crate::handlers::llm_compat::usage::{build_estimated_usage, estimate_text_tokens};

pub(super) fn response(
    mut stream: LLMStream,
    metrics: MetricsCollector,
    forward_id: String,
    estimated_prompt_tokens: u64,
) -> HttpResponse {
    let events = async_stream::stream! {
        let mut streamed_text = String::new();

        while let Some(chunk) = stream.next().await {
            match chunk {
                Ok(LLMChunk::ResponseId(_)) => {}
                Ok(LLMChunk::Token(token)) => {
                    streamed_text.push_str(&token);
                    yield sse::token_chunk_bytes(token);
                }
                Ok(LLMChunk::ReasoningToken(_)) => {}
                Ok(LLMChunk::ToolCalls(tool_calls)) => {
                    for tool_call in tool_calls {
                        yield sse::tool_call_chunk_bytes(tool_call);
                    }
                }
                // Indexed variant: drop indices, re-serialize the same way. #236.
                Ok(LLMChunk::ToolCallsIndexed(tool_calls)) => {
                    for (_, tool_call) in tool_calls {
                        yield sse::tool_call_chunk_bytes(tool_call);
                    }
                }
                Ok(LLMChunk::Done) => {
                    yield Ok::<_, ActixError>(sse::done_chunk_bytes());
                    break;
                }
                Ok(LLMChunk::TransportActivity)
                | Ok(LLMChunk::ResponsesEvent { .. })
                | Ok(LLMChunk::ProviderTranscriptItem(_))
                | Ok(LLMChunk::CacheUsage { .. })
                | Ok(LLMChunk::ProviderUsage { .. })
                | Ok(LLMChunk::ProviderUsageReplace(_))
                | Ok(LLMChunk::UsageSummary { .. })
                | Ok(LLMChunk::ReasoningSignature(_)) => {}
                Err(error) => {
                    metrics.forward_failed(forward_id, format!("Stream error: {error}"));
                    yield Err(sse::stream_error(format!("Stream error: {error}")));
                    return;
                }
            }
        }
        let completion_tokens = estimate_text_tokens(&streamed_text);
        metrics.forward_succeeded(
            forward_id, build_estimated_usage(estimated_prompt_tokens, completion_tokens),
        );
    };
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .streaming(events)
}
