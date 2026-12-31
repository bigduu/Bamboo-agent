use super::cache_usage;
use crate::provider::LLMStream;
use crate::providers::common::{
    log_identity,
    openai_compat::{openai_compat_chat_stream_from_sse, parse_chat_frame},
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
            let parsed =
                parser.handle_with_diagnostics(event, data, completion_diagnostics.as_ref());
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
        let mut reasoning_chunk_to_emit = None;
        let mut chunks = parse_chat_frame(data, |frame| {
            if let Some(diagnostics) = &completion_diagnostics {
                diagnostics.observe_event(event, frame);
            }
            let Some(delta) = frame.pointer("/choices/0/delta") else {
                return;
            };
            let primary = delta.get("reasoning_content").and_then(Value::as_str);
            let fallback = delta.get("reasoning").and_then(Value::as_str);
            observed_reasoning_signal |= primary.is_some() || fallback.is_some();
            let Some(reasoning) = [primary, fallback]
                .into_iter()
                .flatten()
                .find(|text| !text.is_empty())
            else {
                return;
            };
            reasoning_chars = reasoning_chars.saturating_add(reasoning.len());
            if delta
                .get("content")
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
            {
                reasoning_chunk_to_emit = Some(reasoning.to_owned());
            }
        })?;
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
