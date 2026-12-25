//! Gemini SSE stream parser.
//!
//! Gemini uses a simple SSE format where each event is a JSON object:
//! ```text
//! data: {"candidates":[{"content":{"parts":[{"text":"Hello"}],"role":"model"}}]}
//!
//! data: {"candidates":[{"content":{"parts":[{"functionCall":{"name":"search","args":{"q":"test"}}}],"role":"model"}}]}
//!
//! data: [DONE]
//! ```
//!
//! Gemini's `streamGenerateContent?alt=sse` sends **no** `[DONE]` sentinel — the
//! connection simply closes after the final chunk. A single Gemini event can
//! carry several logical outputs (the final `usageMetadata` folds a
//! prompt-cache hit AND output/thinking token usage into one JSON object), so
//! [`parse_gemini_sse_event`] returns a [`Vec<LLMChunk>`]: it emits every chunk
//! an event carries in order, and the caller flattens them. Nothing is deferred
//! to a later parse call — there is no later call (issue #27).

use crate::provider::{LLMError, Result};
use crate::providers::common::sse::sse_error_is_present;
use crate::types::{LLMChunk, ProviderUsageInvalidFields, ProviderUsageReplacement};
use bamboo_domain::{FunctionCall, ToolCall};
use serde_json::Value;

use crate::provider::CompletionDiagnostics;

mod text_frame;

/// Stateful parser for Gemini SSE streaming events.
///
/// Tracks partial tool calls by index so we can accumulate arguments across chunks.
#[derive(Default)]
pub struct GeminiStreamState {
    /// Counter for generating unique tool call IDs
    next_tool_id: usize,
    #[cfg(feature = "litellm-wire-types")]
    litellm_tool_ids: bool,
    #[cfg(feature = "litellm-wire-types")]
    native_replay: Option<super::litellm::replay::ReplayCapture>,
    /// Whether stream contained explicit thinking/thought signal.
    pub observed_thinking_signal: bool,
    /// Count of thought parts observed.
    pub thinking_parts_count: usize,
    /// Approximate characters contained in thought text chunks.
    pub thinking_text_chars: usize,
    /// Whether prompt-cache usage has already been emitted for this stream.
    /// Non-terminal content events may carry partial cumulative metadata, so
    /// only content-free or terminal events consume it; this flag prevents
    /// repeated final metadata from being double-counted.
    cache_usage_emitted: bool,
    /// Whether an [`LLMChunk::UsageSummary`] has already been emitted for this
    /// stream. It follows the same terminal/content-free and emit-once rules.
    usage_summary_emitted: bool,
    /// Cumulative provider fields retain absent, valid and malformed states.
    provider_usage: GeminiProviderUsage,
    pending_replacement: Option<ProviderUsageReplacement>,
    emit_legacy_provider_usage: bool,
    decode_observation: DecodeObservation,
}

#[derive(Default)]
struct DecodeObservation {
    diagnostics: Option<CompletionDiagnostics>,
    text_frames: u64,
    json_frames: u64,
}

impl Drop for DecodeObservation {
    fn drop(&mut self) {
        if let Some(diagnostics) = &self.diagnostics {
            diagnostics.record_gemini_decode_counts(self.text_frames, self.json_frames);
        }
    }
}

#[derive(Default)]
struct GeminiProviderUsage {
    snapshot: ProviderUsageReplacement,
    invalid_tool_prompt: bool,
    last_tool_prompt: Option<u64>,
}

impl GeminiProviderUsage {
    fn observe(&mut self, usage: &Value) -> ProviderUsageReplacement {
        if !usage.is_object() {
            self.snapshot = ProviderUsageReplacement {
                invalid_fields: ProviderUsageInvalidFields {
                    input_tokens: true,
                    output_tokens: true,
                    total_tokens: true,
                    reasoning_tokens: true,
                    cache_read_input_tokens: true,
                    ..Default::default()
                },
                ..Default::default()
            };
            self.invalid_tool_prompt = true;
            self.last_tool_prompt = None;
            return self.snapshot;
        }
        // The outer Option represents field presence; the inner Option
        // distinguishes a valid integer from an explicitly malformed value.
        let field = |key: &str| usage.get(key).map(Value::as_u64);
        let prompt = field("promptTokenCount");
        let tool = field("toolUsePromptTokenCount");
        let candidates = field("candidatesTokenCount");
        let thoughts = field("thoughtsTokenCount");
        if let Some(tool) = tool {
            self.invalid_tool_prompt = tool.is_none();
            self.last_tool_prompt = tool;
        }
        let (input, invalid_input) = match (prompt, tool) {
            (Some(None), _) | (_, Some(None)) => (None, true),
            (Some(Some(prompt)), Some(Some(tool))) => {
                let input = prompt.checked_add(tool);
                (input, input.is_none())
            }
            (Some(Some(prompt)), None)
                if !self.invalid_tool_prompt && self.last_tool_prompt.unwrap_or(0) == 0 =>
            {
                (Some(prompt), false)
            }
            (Some(Some(_)), None) => (None, self.snapshot.invalid_fields.input_tokens),
            (None, Some(Some(_))) => (None, self.snapshot.invalid_fields.input_tokens),
            (None, None) => (
                self.snapshot.input_tokens,
                self.snapshot.invalid_fields.input_tokens,
            ),
        };
        self.snapshot.input_tokens = input;
        self.snapshot.invalid_fields.input_tokens = invalid_input;
        if let Some(thoughts) = thoughts {
            self.snapshot.reasoning_tokens = thoughts;
            self.snapshot.invalid_fields.reasoning_tokens = thoughts.is_none();
        }
        let (output, invalid_output) = match (candidates, thoughts) {
            (Some(None), _) | (_, Some(None)) => (None, true),
            (Some(Some(candidates)), Some(Some(thoughts))) => {
                let output = candidates.checked_add(thoughts);
                (output, output.is_none())
            }
            (Some(Some(_)), None) | (None, Some(Some(_))) => {
                (None, self.snapshot.invalid_fields.output_tokens)
            }
            (None, None) => (
                self.snapshot.output_tokens,
                self.snapshot.invalid_fields.output_tokens,
            ),
        };
        self.snapshot.output_tokens = output;
        self.snapshot.invalid_fields.output_tokens = invalid_output;
        if let Some(cached) = field("cachedContentTokenCount") {
            self.snapshot.cache_read_input_tokens = cached;
            self.snapshot.invalid_fields.cache_read_input_tokens = cached.is_none();
        }
        if let Some(total) = field("totalTokenCount") {
            self.snapshot.total_tokens = total;
            self.snapshot.invalid_fields.total_tokens = total.is_none();
        }
        let frame_input_sum = match (prompt.flatten(), tool.flatten()) {
            (Some(prompt), Some(tool)) => prompt.checked_add(tool),
            (Some(prompt), None) => Some(prompt),
            (None, Some(tool)) => Some(tool),
            (None, None) => None,
        };
        let frame_output_sum = match (candidates.flatten(), thoughts.flatten()) {
            (Some(candidates), Some(thoughts)) => candidates.checked_add(thoughts),
            (Some(candidates), None) => Some(candidates),
            (None, Some(thoughts)) => Some(thoughts),
            (None, None) => None,
        };
        let input_overflow =
            prompt.flatten().is_some() && tool.flatten().is_some() && frame_input_sum.is_none();
        let output_overflow = candidates.flatten().is_some()
            && thoughts.flatten().is_some()
            && frame_output_sum.is_none();
        let input_floor = self
            .snapshot
            .input_tokens
            .unwrap_or(0)
            .max(self.snapshot.cache_read_input_tokens.unwrap_or(0))
            .max(prompt.flatten().unwrap_or(0))
            .max(tool.flatten().unwrap_or(0))
            .max(frame_input_sum.unwrap_or(0));
        let output_floor = self
            .snapshot
            .output_tokens
            .unwrap_or(0)
            .max(self.snapshot.reasoning_tokens.unwrap_or(0))
            .max(candidates.flatten().unwrap_or(0))
            .max(frame_output_sum.unwrap_or(0));
        self.snapshot.input_floor = Some(input_floor);
        self.snapshot.output_floor = Some(output_floor);
        let minimum = input_floor.checked_add(output_floor);
        if self.snapshot.total_tokens.is_some_and(|total| {
            input_overflow || output_overflow || minimum.is_none_or(|minimum| minimum > total)
        }) {
            // Once inconsistent, a total stays unknown until the provider
            // reports a new valid total; smaller partial frames cannot revive it.
            self.snapshot.total_tokens = None;
            self.snapshot.invalid_fields.total_tokens = true;
        }
        self.snapshot
    }
}

impl GeminiStreamState {
    pub(in crate::providers) fn with_diagnostics(
        diagnostics: Option<CompletionDiagnostics>,
    ) -> Self {
        Self {
            decode_observation: DecodeObservation {
                diagnostics,
                ..DecodeObservation::default()
            },
            ..Self::default()
        }
    }

    fn captures_native_replay(&self) -> bool {
        #[cfg(feature = "litellm-wire-types")]
        return self.native_replay.is_some();
        #[cfg(not(feature = "litellm-wire-types"))]
        return false;
    }

    #[cfg(feature = "litellm-wire-types")]
    pub(in crate::providers) fn enable_litellm_tool_ids(&mut self) {
        self.litellm_tool_ids = true;
    }

    #[cfg(feature = "litellm-wire-types")]
    pub(super) fn capture_native_replay(&mut self, scope: String) {
        self.native_replay = Some(super::litellm::replay::ReplayCapture::new(scope));
    }

    /// Generate a unique tool call ID.
    fn generate_tool_id(&mut self) -> String {
        let id = format!("gemini_{}", self.next_tool_id);
        self.next_tool_id += 1;
        id
    }
}

/// Emit a [`LLMChunk::CacheUsage`] once, from a Gemini chunk's `usageMetadata`
/// (`cachedContentTokenCount`).
fn take_gemini_cache_usage(state: &mut GeminiStreamState, value: &Value) -> Option<LLMChunk> {
    if state.cache_usage_emitted {
        return None;
    }
    let chunk = value
        .get("usageMetadata")
        .and_then(crate::cache::cache_usage_from_gemini_usage)?;
    state.cache_usage_emitted = true;
    Some(chunk)
}

/// Emit an [`LLMChunk::UsageSummary`] once, from a Gemini chunk's
/// `usageMetadata`: `candidatesTokenCount` maps to `output_tokens` and
/// `thoughtsTokenCount` maps to `thinking_tokens`. `thoughtsTokenCount` is
/// absent for non-thinking models (or when no thinking occurred), so it
/// defaults to `0`. Returns `None` when no output token count is reported.
///
/// This is the Gemini analogue of the usage emission Anthropic
/// (`message_delta` `usage`) and OpenAI Responses (`response.completed`
/// `usage`) already perform, so downstream cost accounting / budget
/// enforcement works for Gemini too (issue #27).
fn take_gemini_usage_summary(state: &mut GeminiStreamState, value: &Value) -> Option<LLMChunk> {
    if state.usage_summary_emitted {
        return None;
    }
    let usage = value.get("usageMetadata")?;
    let output_tokens = usage.get("candidatesTokenCount").and_then(Value::as_u64)?;
    let thinking_tokens = usage
        .get("thoughtsTokenCount")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    state.usage_summary_emitted = true;
    Some(LLMChunk::UsageSummary {
        output_tokens,
        thinking_tokens,
    })
}

/// Observe an accepted frame without consuming either legacy event.
fn observe_gemini_provider_usage(state: &mut GeminiStreamState, value: &Value) {
    state.pending_replacement = value
        .get("usageMetadata")
        .filter(|usage| {
            !usage.is_object()
                || [
                    "promptTokenCount",
                    "toolUsePromptTokenCount",
                    "candidatesTokenCount",
                    "thoughtsTokenCount",
                    "cachedContentTokenCount",
                    "totalTokenCount",
                ]
                .iter()
                .any(|key| usage.get(key).is_some())
        })
        .map(|usage| state.provider_usage.observe(usage));
}

/// Take legacy usage from a terminal or content-free Gemini event, returning
/// cache before summary. Each event is emitted at most once and neither is
/// deferred past the final SSE frame, which may be followed directly by EOF.
fn take_gemini_event_usage(state: &mut GeminiStreamState, value: &Value) -> Vec<LLMChunk> {
    observe_gemini_provider_usage(state, value);
    state.emit_legacy_provider_usage = true;
    let cache = take_gemini_cache_usage(state, value);
    let summary = take_gemini_usage_summary(state, value);
    let mut out = Vec::with_capacity(2);
    if let Some(cache) = cache {
        out.push(cache);
    }
    if let Some(summary) = summary {
        out.push(summary);
    }
    out
}

/// Production adapter adds the snapshot after the existing compatibility
/// chunks. Repeated cumulative events replace values downstream, never add.
pub(super) fn parse_with_provider_usage(
    state: &mut GeminiStreamState,
    event_type: &str,
    data: &str,
) -> Result<Vec<LLMChunk>> {
    let mut chunks = parse_gemini_sse_event(state, event_type, data)?;
    if let Some(replacement) = state.pending_replacement.take() {
        chunks.push(LLMChunk::ProviderUsageReplace(replacement));
        // Preserve the existing ProviderUsage variant for older consumers.
        // Its values come from the same cumulative state to avoid a partial
        // frame replacing a valid total with a misleading component.
        if state.emit_legacy_provider_usage {
            chunks.extend(replacement.legacy_chunk());
        }
    }
    Ok(chunks)
}

/// Parse a single Gemini SSE event into zero or more [`LLMChunk`]s.
///
/// Gemini sends JSON objects as data, not named events. The `event_type` parameter
/// is typically empty or "message" for Gemini streams.
///
/// Returns:
/// - `Ok(vec![chunk, ..])` for content-bearing events (text, tool calls) and
///   usage events. Only terminal content-bearing events emit legacy
///   `usageMetadata` events; a final event may yield both a `CacheUsage` and a
///   `UsageSummary`. Chunks have deterministic order: non-empty text/reasoning
///   tokens in part order, one `ToolCalls` chunk containing every function call
///   in part order, then `CacheUsage`, then `UsageSummary`
/// - `Ok(vec![])` for non-content events (empty data, metadata already emitted)
/// - `Err(_)` for malformed JSON or unexpected shapes
///
/// # Example
///
/// ```ignore
/// use crate::providers::gemini::{GeminiStreamState, parse_gemini_sse_event};
///
/// let mut state = GeminiStreamState::default();
/// let data = r#"{"candidates":[{"content":{"parts":[{"text":"Hello"}],"role":"model"}}]}"#;
///
/// let chunks = parse_gemini_sse_event(&mut state, "", data).unwrap();
/// ```
pub fn parse_gemini_sse_event(
    state: &mut GeminiStreamState,
    event_type: &str,
    raw_data: &str,
) -> Result<Vec<LLMChunk>> {
    parse_event(state, event_type, raw_data, None)
}

pub(in crate::providers) fn proxy_stream(
    response: reqwest::Response,
    #[cfg(feature = "litellm-wire-types")] typed: bool,
) -> crate::provider::LLMStream {
    let diagnostics = crate::provider::current_completion_diagnostics();
    let mut state = GeminiStreamState::with_diagnostics(
        diagnostics
            .clone()
            .filter(CompletionDiagnostics::observes_single_answer),
    );
    #[cfg(feature = "litellm-wire-types")]
    if typed {
        state.enable_litellm_tool_ids();
    }
    crate::providers::common::sse::llm_stream_from_sse_multi(response, move |event, data| {
        let chunks = parse_event(&mut state, event, data, diagnostics.as_ref())?;
        if let (Some(diagnostics), Some(usage)) = (&diagnostics, state.pending_replacement.take()) {
            diagnostics.record_pending_usage(
                bamboo_domain::ProviderProtocol::GeminiGenerateContentV1Beta,
                usage,
            );
        }
        Ok(chunks)
    })
}

fn parse_event(
    state: &mut GeminiStreamState,
    event_type: &str,
    raw_data: &str,
    observer: Option<&CompletionDiagnostics>,
) -> Result<Vec<LLMChunk>> {
    state.pending_replacement = None;
    state.emit_legacy_provider_usage = false;
    // Trim whitespace
    let data = raw_data.trim();

    // Empty data or [DONE] signal
    if data.is_empty() {
        return Ok(Vec::new());
    }

    if data == "[DONE]" {
        return Ok(vec![LLMChunk::Done]);
    }

    let single_answer = state
        .decode_observation
        .diagnostics
        .as_ref()
        .is_some_and(|diagnostics| diagnostics.observes_single_answer());
    if matches!(event_type, "" | "message") && !state.captures_native_replay() && !single_answer {
        // The strict subset has no usage/finish markers, tool calls, or
        // replay effects. Plain text borrows from the frame until it is sent.
        if let Some(text) = text_frame::decode(data) {
            state.decode_observation.text_frames += 1;
            return Ok(if text.is_empty() {
                Vec::new()
            } else {
                vec![LLMChunk::Token(text.into_owned())]
            });
        }
    }
    state.decode_observation.json_frames += 1;
    let value: Value = serde_json::from_str(data).map_err(|e| {
        LLMError::Stream(format!("Failed to parse Gemini SSE data: {}: {}", e, data))
    })?;
    // Share the decode with request diagnostics. Keep their JSON whitespace
    // acceptance distinct from the parser's existing Unicode trimming.
    if let Some(diagnostics) = observer.or(state.decode_observation.diagnostics.as_ref()) {
        if raw_data.trim_matches([' ', '\t', '\r', '\n']) == data {
            diagnostics.observe_event(event_type, &value);
        }
    }
    let mut chunks = parse_gemini_frame(state, &value, data)?;
    #[cfg(feature = "litellm-wire-types")]
    if let Some(item) = state
        .native_replay
        .as_mut()
        .and_then(|capture| capture.observe(&value, &chunks, data.len()))
    {
        chunks.push(item);
    }
    // Gemini's native API reports its terminal state in the candidate frame.
    // The bounded text request consumes that boundary before any usage trailer.
    if single_answer
        && value
            .pointer("/candidates/0/finishReason")
            .and_then(Value::as_str)
            .is_some_and(|reason| !reason.is_empty())
    {
        chunks.push(LLMChunk::Done);
    }
    Ok(chunks)
}

fn parse_gemini_frame(
    state: &mut GeminiStreamState,
    value: &Value,
    data: &str,
) -> Result<Vec<LLMChunk>> {
    // Check for a REAL error in the response. Guard against a benign no-error
    // marker (`{"error": null}` / `""` / `{}`) that some Gemini gateways emit on an
    // otherwise-normal chunk — `get("error")` returns `Some(Null)` for an explicit
    // null, which would otherwise abort a valid stream (#99, mirroring #26).
    let error_field = value.get("error");
    if let Some(error) = error_field.filter(|e| sse_error_is_present(e)) {
        let error_msg = error
            .get("message")
            .and_then(|m| m.as_str())
            .unwrap_or("Unknown Gemini API error");
        return Err(LLMError::Api(error_msg.to_string()));
    }

    // Extract candidates array
    let candidates = match value.get("candidates").and_then(|c| c.as_array()) {
        Some(candidates) => candidates,
        // No candidates is normally malformed — EXCEPT a standalone benign no-error
        // marker (`{"error": null}`), which carries an `error` key but no content;
        // treat that as a no-op instead of aborting the stream (#99). Route through
        // take_gemini_event_usage so any `usageMetadata` riding on the marker is
        // still emitted (empty when none is present).
        None if error_field.is_some() => return Ok(take_gemini_event_usage(state, value)),
        None => {
            return Err(LLMError::Stream(format!(
                "Missing candidates in Gemini response: {}",
                data
            )))
        }
    };

    if candidates.is_empty() {
        return Ok(take_gemini_event_usage(state, value));
    }

    // Get the first candidate (Gemini typically returns one)
    let candidate = &candidates[0];

    // Gemini defines an empty finishReason as "generation has not stopped".
    // Any non-empty reason is terminal (including safety/filter/tool errors, not
    // only STOP/MAX_TOKENS), so only such content-bearing events may consume the
    // legacy cache/summary metadata. Content-free usage events remain handled
    // by the early-return paths below. Snapshots are observed on every frame.
    let is_terminal_content_event = candidate
        .get("finishReason")
        .and_then(Value::as_str)
        .map(|finish_reason| !finish_reason.is_empty())
        .unwrap_or(false);

    // Extract content
    let content = match candidate.get("content") {
        Some(c) => c,
        None => return Ok(take_gemini_event_usage(state, value)),
    };

    // Extract parts array
    let parts = match content.get("parts").and_then(|p| p.as_array()) {
        Some(p) => p,
        None => return Ok(take_gemini_event_usage(state, value)),
    };

    if parts.is_empty() {
        return Ok(take_gemini_event_usage(state, value));
    }

    // Process EVERY part. A single Gemini chunk can carry multiple parts —
    // notably parallel `functionCall`s, or a thought part alongside text — so
    // reading only `parts[0]` silently drops the rest (e.g. all-but-one of a
    // set of parallel tool calls). Text parts emit tokens in order; all function
    // calls in the chunk are collected into a single `ToolCalls` chunk.
    let mut chunks = Vec::new();
    let mut tool_calls = Vec::new();

    for part in parts {
        // Signatures can accompany ordinary text and tool parts. Only a
        // thinking marker classifies text as reasoning.
        let is_thinking_part = part
            .get("thought")
            .and_then(|value| value.as_bool())
            .unwrap_or(false)
            || part.get("thinking").is_some();
        state.observed_thinking_signal |=
            is_thinking_part || part.get("thoughtSignature").is_some();

        if is_thinking_part {
            state.thinking_parts_count = state.thinking_parts_count.saturating_add(1);
            let text_len = part
                .get("text")
                .and_then(|value| value.as_str())
                .map(str::len)
                .unwrap_or(0);
            state.thinking_text_chars = state.thinking_text_chars.saturating_add(text_len);
        }

        // Text content.
        if let Some(text) = part.get("text").and_then(|t| t.as_str()) {
            if !text.is_empty() {
                chunks.push(if is_thinking_part {
                    LLMChunk::ReasoningToken(text.to_string())
                } else {
                    LLMChunk::Token(text.to_string())
                });
            }
            continue;
        }

        // Function call (tool call).
        if let Some(function_call) = part.get("functionCall") {
            let name = function_call
                .get("name")
                .and_then(|n| n.as_str())
                .ok_or_else(|| {
                    LLMError::Stream(format!(
                        "Missing function name in Gemini response: {}",
                        data
                    ))
                })?;

            let args = function_call
                .get("args")
                .cloned()
                .unwrap_or_else(|| Value::Object(serde_json::Map::new()));

            let args_str = serde_json::to_string(&args).map_err(|e| {
                LLMError::Stream(format!("Failed to serialize function args: {}", e))
            })?;

            let id = match function_call.get("id").and_then(Value::as_str) {
                #[cfg(feature = "litellm-wire-types")]
                native_id if state.litellm_tool_ids => {
                    // Native IDs can match the legacy counters, even in a later SSE frame.
                    native_id.filter(|id| !id.is_empty()).map_or_else(
                        || format!("gemini_{}", uuid::Uuid::new_v4().simple()),
                        str::to_owned,
                    )
                }
                _ => state.generate_tool_id(),
            };
            tool_calls.push(ToolCall {
                id,
                tool_type: "function".to_string(),
                function: FunctionCall {
                    name: name.to_string(),
                    arguments: args_str,
                },
            });
            continue;
        }

        // Unknown part type, skip it.
    }

    if !tool_calls.is_empty() {
        chunks.push(LLMChunk::ToolCalls(tool_calls));
    }

    if is_terminal_content_event {
        // A final Gemini event can carry both content and cumulative
        // usageMetadata. Preserve every content/tool chunk above, then append
        // emit-once usage in the documented cache-before-summary order before
        // the stream closes. Intermediate cumulative totals are intentionally
        // ignored so they cannot suppress the final totals.
        chunks.extend(take_gemini_event_usage(state, value));
    } else {
        // Observe only after successful content parsing, so a rejected frame
        // cannot corrupt later usage if a caller continues after an error.
        observe_gemini_provider_usage(state, value);
    }

    Ok(chunks)
}

#[cfg(test)]
mod tests;
