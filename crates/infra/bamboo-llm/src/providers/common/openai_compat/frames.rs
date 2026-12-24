use crate::provider::{LLMError, Result};
use crate::providers::common::sse::sse_error_is_present;
use crate::types::LLMChunk;
use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, Deserialize)]
pub struct OpenAICompatStreamChunk {
    #[allow(dead_code)]
    id: Option<String>,
    #[serde(default)]
    choices: Vec<OpenAICompatChoice>,
    /// Present only when `stream_options.include_usage` is requested; OpenAI-
    /// compatible APIs send it in a final chunk that has empty `choices`.
    #[serde(default)]
    usage: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct OpenAICompatChoice {
    delta: OpenAICompatDelta,
    #[allow(dead_code)]
    #[serde(rename = "finish_reason")]
    finish_reason: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
struct OpenAICompatDelta {
    content: Option<String>,
    #[allow(dead_code)]
    role: Option<String>,
    #[serde(rename = "tool_calls")]
    tool_calls: Option<Vec<OpenAICompatToolCallDelta>>,
}

#[derive(Debug, Deserialize)]
struct OpenAICompatToolCallDelta {
    /// The tool-call index, propagated into [`LLMChunk::ToolCallsIndexed`] so the
    /// engine accumulator routes argument fragments to the right call. #236.
    index: u32,
    id: Option<String>,
    #[serde(rename = "type")]
    tool_type: Option<String>,
    function: Option<OpenAICompatFunctionDelta>,
}

#[derive(Debug, Deserialize)]
struct OpenAICompatFunctionDelta {
    name: Option<String>,
    arguments: Option<String>,
}

/// Convert one OpenAI-compatible stream frame into every logical chunk it
/// carries.
///
/// Some compatible gateways attach `usage` to the same frame as content, tool
/// deltas, or `finish_reason`. Business output is emitted first, the cumulative
/// provider snapshot follows it, and [`LLMChunk::Done`] is always last so no
/// semantic chunk is stranded behind a terminal marker.
pub fn parse_openai_compat_chunk_multi(chunk: OpenAICompatStreamChunk) -> Vec<LLMChunk> {
    let mut chunks = Vec::new();
    let mut is_terminal = false;

    if let Some(choice) = chunk.choices.first() {
        if let Some(tool_calls) = &choice.delta.tool_calls {
            // Carry each delta's `index` so the engine accumulator can route
            // argument-only continuation fragments (which arrive with empty id/name)
            // to the matching call. A positional heuristic corrupts arguments when an
            // aggregator interleaves fragments across indices. #236.
            let calls: Vec<(u32, bamboo_domain::ToolCall)> = tool_calls
                .iter()
                .map(|tc| {
                    (
                        tc.index,
                        bamboo_domain::ToolCall {
                            id: tc.id.clone().unwrap_or_default(),
                            tool_type: tc
                                .tool_type
                                .clone()
                                .unwrap_or_else(|| "function".to_string()),
                            function: bamboo_domain::FunctionCall {
                                name: tc
                                    .function
                                    .as_ref()
                                    .and_then(|f| f.name.clone())
                                    .unwrap_or_default(),
                                arguments: tc
                                    .function
                                    .as_ref()
                                    .and_then(|f| f.arguments.clone())
                                    .unwrap_or_default(),
                            },
                        },
                    )
                })
                .collect();

            if !calls.is_empty() {
                chunks.push(LLMChunk::ToolCallsIndexed(calls));
            }
        }

        if let Some(content) = &choice.delta.content {
            chunks.push(LLMChunk::Token(content.clone()));
        }

        is_terminal = choice
            .finish_reason
            .as_deref()
            .is_some_and(|reason| !reason.trim().is_empty());
    }

    if let Some(usage) = &chunk.usage {
        if let Some(usage_chunk) = crate::cache::provider_usage_from_openai_usage(usage) {
            chunks.push(usage_chunk);
        }
    }

    if is_terminal {
        chunks.push(LLMChunk::Done);
    } else if chunks.is_empty() {
        chunks.push(LLMChunk::Token(String::new()));
    }

    chunks
}

fn require_single_openai_compat_chunk(mut chunks: Vec<LLMChunk>) -> Result<LLMChunk> {
    if chunks.len() != 1 {
        return Err(LLMError::Stream(format!(
            "OpenAI-compatible SSE frame produced {} logical chunks; use the multi-output parser",
            chunks.len()
        )));
    }
    Ok(chunks.remove(0))
}

/// Legacy single-output conversion.
///
/// Valid multi-semantic frames fail explicitly instead of silently discarding
/// content or usage. Production Chat adapters use
/// [`parse_openai_compat_chunk_multi`].
pub fn parse_openai_compat_chunk(chunk: OpenAICompatStreamChunk) -> Result<LLMChunk> {
    require_single_openai_compat_chunk(parse_openai_compat_chunk_multi(chunk))
}

/// Surface a mid-stream OpenAI-compatible `"error"` event as an [`LLMError::Api`].
///
/// OpenAI-compatible providers (OpenAI, GitHub Copilot, Bodhi) deliver
/// rate-limit / server / content-filter errors as ordinary SSE `data:` JSON
/// carrying a top-level `"error"` field, e.g.
/// `{"error":{"message":"rate limit exceeded","type":"rate_limit_error"}}`.
/// If the error object has a human-readable `"message"` string we surface it
/// directly; otherwise we fall back to the JSON form of the whole error
/// object so no detail is lost. Mirrors the error-event handling already used
/// by the Gemini (`gemini/stream.rs`) and Anthropic (`anthropic/sse.rs`)
/// parsers.
fn openai_compat_error_to_llm_error(error: &Value) -> LLMError {
    let message = error
        .get("message")
        .and_then(|m| m.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| error.to_string());
    LLMError::Api(message)
}

/// Parse an SSE `data:` payload in strict mode (OpenAI behavior).
///
/// - `"[DONE]"` -> `LLMChunk::Done`
/// - A JSON object with a top-level `"error"` field -> `Err(LLMError::Api(..))`
///   (rate limits, server errors, content-filter triggers, etc. — these arrive
///   as regular `data:` JSON and would otherwise be swallowed as an empty
///   token). See issue #26.
/// - Invalid JSON -> error
pub fn parse_openai_compat_sse_data_strict(data: &str) -> Result<LLMChunk> {
    require_single_openai_compat_chunk(parse_openai_compat_sse_data_strict_multi(data)?)
}

/// Strict OpenAI-compatible SSE parsing that preserves every logical chunk in
/// one frame.
pub fn parse_openai_compat_sse_data_strict_multi(data: &str) -> Result<Vec<LLMChunk>> {
    parse_chat_frame(data, |_| {})
}

pub(crate) fn parse_chat_frame(data: &str, observe: impl FnOnce(&Value)) -> Result<Vec<LLMChunk>> {
    if data.trim() == "[DONE]" {
        return Ok(vec![LLMChunk::Done]);
    }

    // Parse into a generic JSON value first so we can detect mid-stream error
    // events (which otherwise deserialize as a chunk with empty `choices` and
    // silently swallow the provider's error) before deserializing the stream
    // chunk type. See issue #26.
    let value: Value = serde_json::from_str(data)?;
    observe(&value);
    if let Some(error) = value.get("error").filter(|e| sse_error_is_present(e)) {
        return Err(openai_compat_error_to_llm_error(error));
    }
    let chunk: OpenAICompatStreamChunk = serde_json::from_value(value)?;
    Ok(parse_openai_compat_chunk_multi(chunk))
}

/// Parse an SSE `data:` payload in lenient mode (Copilot behavior).
///
/// - `"[DONE]"` -> `LLMChunk::Done`
/// - A JSON object with a top-level `"error"` field -> `Err(LLMError::Api(..))`
///   (surfaced even in lenient mode so provider errors are never silently
///   swallowed as empty tokens). See issue #26.
/// - Invalid JSON -> `LLMChunk::Token("")`
pub fn parse_openai_compat_sse_data_lenient(data: &str) -> Result<LLMChunk> {
    require_single_openai_compat_chunk(parse_openai_compat_sse_data_lenient_multi(data)?)
}

/// Lenient Copilot-compatible SSE parsing that preserves every logical chunk
/// in one valid frame while retaining the historical empty-token fallback for
/// malformed payloads.
pub fn parse_openai_compat_sse_data_lenient_multi(data: &str) -> Result<Vec<LLMChunk>> {
    match parse_openai_compat_sse_data_strict_multi(data) {
        Err(LLMError::Json(_)) => Ok(vec![LLMChunk::Token(String::new())]),
        result => result,
    }
}
