use super::cache_usage;
use crate::provider::LLMStream;
use crate::providers::common::{
    log_identity,
    openai_compat::{
        openai_compat_chat_stream_from_sse, parse_openai_compat_sse_data_strict_multi,
    },
    openai_responses::ResponsesSseParser,
    request_overrides,
    responses_debug::append_responses_sse_record,
    sse::llm_stream_from_sse_multi_requiring_done,
};
use crate::types::LLMChunk;
use bamboo_domain::ReasoningEffort;
use serde_json::Value;

pub(super) fn responses(
    response: reqwest::Response,
    mut parser: ResponsesSseParser,
    model: &str,
) -> LLMStream {
    let completion_diagnostics = crate::provider::current_completion_diagnostics();
    let model_for_debug = model.to_string();
    let stream = llm_stream_from_sse_multi_requiring_done(
        response,
        move |event, data| {
            if let Some(diagnostics) = &completion_diagnostics {
                diagnostics.observe_sse(event, data);
            }
            let parsed = parser.handle_event_multi(event, data);
            append_responses_sse_record("OpenAI", &model_for_debug, event, data, &parsed);
            parsed
        },
        "OpenAI Responses",
    );
    cache_usage::observe(stream, request_overrides::ENDPOINT_RESPONSES)
}
pub(super) fn chat(
    response: reqwest::Response,
    model: &str,
    reasoning_effort: Option<ReasoningEffort>,
) -> LLMStream {
    let model_for_log = model.to_string();
    let requested_reasoning = reasoning_effort;
    let mut observed_reasoning_signal = false;
    let mut reasoning_chars = 0usize;
    let mut logged_summary = false;
    let completion_diagnostics = crate::provider::current_completion_diagnostics();
    let stream = openai_compat_chat_stream_from_sse(response, move |event, data| {
        if data.trim().is_empty() {
            return Ok(Vec::new());
        }
        if let Some(diagnostics) = &completion_diagnostics {
            diagnostics.observe_sse(event, data);
        }

        let mut reasoning_chunk_to_emit: Option<String> = None;
        if let Ok(v) = serde_json::from_str::<Value>(data) {
            if let Some(delta) = v
                .get("choices")
                .and_then(|choices| choices.get(0))
                .and_then(|choice| choice.get("delta"))
            {
                let has_answer_content = delta
                    .get("content")
                    .and_then(|value| value.as_str())
                    .is_some_and(|value| !value.is_empty());
                let reasoning_chunk = delta
                    .get("reasoning_content")
                    .and_then(|value| value.as_str())
                    .or_else(|| delta.get("reasoning").and_then(|value| value.as_str()));

                if let Some(reasoning_chunk) = reasoning_chunk {
                    observed_reasoning_signal = true;
                    reasoning_chars = reasoning_chars.saturating_add(reasoning_chunk.len());
                    if !reasoning_chunk.is_empty() && !has_answer_content {
                        reasoning_chunk_to_emit = Some(reasoning_chunk.to_string());
                    }
                }
            }
        }

        let mut chunks = parse_openai_compat_sse_data_strict_multi(data)?;
        if let Some(reasoning_chunk) = reasoning_chunk_to_emit {
            chunks.retain(|chunk| !matches!(chunk, LLMChunk::Token(token) if token.is_empty()));
            chunks.insert(0, LLMChunk::ReasoningToken(reasoning_chunk));
        }

        if chunks.iter().any(|chunk| matches!(chunk, LLMChunk::Done))
            && !logged_summary
            && (requested_reasoning.is_some() || observed_reasoning_signal)
        {
            tracing::info!(target: super::LOG_TARGET,
                "OpenAI chat_completions reasoning summary: model_hash={} requested_effort={} observed_reasoning_signal={} reasoning_text_chars={}",
                log_identity(&model_for_log),
                requested_reasoning
                    .map(ReasoningEffort::as_str)
                    .unwrap_or("none"),
                observed_reasoning_signal,
                reasoning_chars
            );
            logged_summary = true;
        }
        Ok(chunks)
    });

    cache_usage::observe(stream, request_overrides::ENDPOINT_CHAT_COMPLETIONS)
}
