use super::{capture::NativeCapture, stream_retry, usage::AnthropicUsageSnapshot};
use crate::provider::{CompletionDiagnostics, LLMError, LLMStream, Result};
use crate::providers::common::log_identity;
use crate::types::LLMChunk;
use bamboo_domain::ReasoningEffort;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[derive(PartialEq, Eq)]
enum ThinkingPhase {
    Streaming,
    Signed,
    Invalid,
}

/// Stateful parser for Anthropic SSE streaming events.
///
/// Tracks tool_use blocks by index so we can emit partial ToolCall chunks with correct id/name.
#[derive(Default)]
pub struct AnthropicStreamState {
    pub(super) opening_error: Option<reqwest::StatusCode>,
    pub(super) response_started: bool,
    pub(crate) completion_diagnostics: Option<CompletionDiagnostics>,
    tool_uses_by_index: HashMap<usize, (String, String)>, // (id, name)
    thinking: HashMap<usize, ThinkingPhase>,
    thinking_blocks_started: usize,
    /// `redacted_thinking` blocks started (also counted in
    /// `thinking_blocks_started`). Their content is encrypted and cannot be
    /// replayed from `Message.reasoning`, so their presence invalidates the
    /// captured signature (#520).
    redacted_thinking_blocks_started: usize,
    /// Accumulated `signature_delta` payload for the turn's thinking block.
    thinking_signature: String,
    /// Set once a [`LLMChunk::ReasoningSignature`] has been emitted, so a later
    /// extra thinking/redacted block can retract it with an empty-string
    /// invalidation marker.
    thinking_signature_emitted: bool,
    thinking_chars_streamed: usize,
    saw_thinking_signal: bool,
    requested_reasoning_effort: Option<ReasoningEffort>,
    request_thinking_enabled: bool,
    native: NativeCapture,
    usage_snapshot: AnthropicUsageSnapshot,
}

pub(in crate::providers) fn anthropic_response_stream(
    response: reqwest::Response,
    state: Arc<Mutex<AnthropicStreamState>>,
) -> LLMStream {
    let parser_state = Arc::clone(&state);
    let stream =
        crate::providers::common::sse::llm_stream_from_sse_multi(response, move |event, data| {
            let mut state = parser_state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            parse_anthropic_sse_event_multi(&mut state, event, data)
        });
    finish_anthropic_stream(stream, state)
}

// The Messages stop event normally publishes usage. A transport error or EOF
// can arrive first, after the provider has already reported some counters.
pub(super) fn finish_anthropic_stream(
    upstream: LLMStream,
    state: Arc<Mutex<AnthropicStreamState>>,
) -> LLMStream {
    use futures::StreamExt;

    Box::pin(futures::stream::unfold(
        (upstream.fuse(), state, None),
        |(mut upstream, state, pending_error)| async move {
            if let Some(error) = pending_error {
                return Some((Err(error), (upstream, state, None)));
            }
            let error = match upstream.next().await {
                Some(Ok(chunk)) => return Some((Ok(chunk), (upstream, state, None))),
                Some(Err(error)) => Some(error),
                None => None,
            };
            let snapshot = state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .usage_snapshot
                .take_terminal();
            if let Some(snapshot) = snapshot {
                Some((Ok(snapshot), (upstream, state, error)))
            } else {
                error.map(|error| (Err(error), (upstream, state, None)))
            }
        },
    ))
}

impl AnthropicStreamState {
    pub(super) fn for_request(
        requested_reasoning_effort: Option<ReasoningEffort>,
        request_thinking_enabled: bool,
        completion_diagnostics: Option<CompletionDiagnostics>,
    ) -> Self {
        Self {
            requested_reasoning_effort,
            request_thinking_enabled,
            completion_diagnostics,
            ..Self::default()
        }
    }

    fn capture_block(&mut self, event_type: &str, value: &Value) {
        let index = value
            .get("index")
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok());

        if event_type == "content_block_delta" {
            if let Some(phase) = index.and_then(|index| self.thinking.get_mut(&index)) {
                if *phase != ThinkingPhase::Streaming {
                    *phase = ThinkingPhase::Invalid;
                    self.thinking_signature.clear();
                    self.native.invalidate();
                    return;
                }
                if value["delta"]["type"] == "signature_delta" {
                    *phase = ThinkingPhase::Signed;
                }
            }
        }
        self.native.observe(event_type, index, value);
    }

    /// A captured signature is replayable only when the turn produced exactly
    /// ONE `thinking` block and no `redacted_thinking`: `Message.reasoning`
    /// concatenates every block's text, and a signature covers only its own
    /// block's exact bytes — replaying a merged text under any single
    /// signature would fail Anthropic's verification (#520).
    fn thinking_signature_replayable(&self) -> bool {
        self.thinking_blocks_started == 1 && self.redacted_thinking_blocks_started == 0
    }
}

pub(super) fn parse_anthropic_sse_event_multi(
    state: &mut AnthropicStreamState,
    event_type: &str,
    data: &str,
) -> Result<Vec<LLMChunk>> {
    let normalized = parse_event(state, event_type, data, true)?;
    let mut chunks = Vec::new();
    if event_type == "message_stop" {
        chunks = state.native.take_items();
        chunks.extend(state.usage_snapshot.take_terminal());
    }
    chunks.extend(normalized);
    Ok(chunks)
}

/// Parse a normalized event without collecting a provider transcript.
pub fn parse_anthropic_sse_event(
    state: &mut AnthropicStreamState,
    event_type: &str,
    data: &str,
) -> Result<Option<LLMChunk>> {
    parse_event(state, event_type, data, false)
}

fn parse_event(
    state: &mut AnthropicStreamState,
    event_type: &str,
    data: &str,
    capture_native: bool,
) -> Result<Option<LLMChunk>> {
    // Even an empty block start may commit provider state before a normalized chunk.
    let opening = !state.response_started;
    state.response_started |= event_type != "ping";
    match event_type {
        "message_start" | "message_delta" => Ok(state.usage_snapshot.message_event(
            event_type,
            data,
            state.completion_diagnostics.as_ref(),
            &mut state.saw_thinking_signal,
        )),
        "message_stop" => {
            if state.request_thinking_enabled || state.saw_thinking_signal {
                tracing::info!(target: super::LOG_TARGET,
                    "Anthropic reasoning summary: requested_effort={} request_thinking_enabled={} observed_thinking_signal={} thinking_blocks_started={} thinking_chars_streamed={}",
                    state
                        .requested_reasoning_effort
                        .map(ReasoningEffort::as_str)
                        .unwrap_or("none"),
                    state.request_thinking_enabled,
                    state.saw_thinking_signal,
                    state.thinking_blocks_started,
                    state.thinking_chars_streamed
                );
            }

            if state.tool_uses_by_index.is_empty() {
                if let Some(diagnostics) = &state.completion_diagnostics {
                    diagnostics.record_messages_stop();
                }
            } else {
                tracing::warn!(target: super::LOG_TARGET,
                    open_tool_count = state.tool_uses_by_index.len(),
                    "Anthropic message_stop received with open tool_use blocks (possible incomplete tool arguments)"
                );
                state.tool_uses_by_index.clear();
            }

            state.thinking.clear();
            Ok(Some(LLMChunk::Done))
        }
        "error" => {
            let value = serde_json::from_str(data).unwrap_or(Value::Null);
            if opening {
                state.opening_error = stream_retry::transient_status(&value);
            }
            if let Some(diagnostics) = &state.completion_diagnostics {
                diagnostics.observe_event(event_type, &value);
            }
            Err(LLMError::Api(format!("Anthropic error event: {data}")))
        }

        "content_block_start" | "content_block_delta" | "content_block_stop" => {
            let value: Value = match serde_json::from_str(data) {
                Ok(value) => value,
                Err(error) => {
                    if capture_native {
                        state.native.invalidate();
                    }
                    if data.is_empty() {
                        return Ok(None);
                    }
                    return Err(error.into());
                }
            };
            if let Some(diagnostics) = &state.completion_diagnostics {
                diagnostics.observe_event(event_type, &value);
            }
            if capture_native {
                state.capture_block(event_type, &value);
            }
            Ok(match event_type {
                "content_block_start" => block_start(state, &value, data.len()),
                "content_block_delta" => block_delta(state, &value, data.len()),
                _ => block_stop(state, &value),
            })
        }
        _ => Ok(None),
    }
}

fn block_start(
    state: &mut AnthropicStreamState,
    v: &Value,
    payload_len: usize,
) -> Option<LLMChunk> {
    // Tolerate benign shape deviations (common with Anthropic→OpenAI
    // aggregators): skip the malformed event instead of returning a
    // stream error, which would discard the whole already-streamed
    // assistant turn. (#237)
    let Some(index) = v.get("index").and_then(|i| i.as_u64()) else {
        tracing::warn!(target: super::LOG_TARGET,
            "Anthropic content_block_start missing index; skipping payload_len={}",
            payload_len
        );
        return None;
    };
    let Some(content_block) = v.get("content_block") else {
        tracing::warn!(target: super::LOG_TARGET,
            "Anthropic content_block_start missing content_block; skipping index={} payload_len={}",
            index,
            payload_len
        );
        return None;
    };

    let block_type = content_block
        .get("type")
        .and_then(|t| t.as_str())
        .unwrap_or_default();
    if block_type == "server_tool_use" || block_type.ends_with("_tool_result") {
        if let Some(diagnostics) = &state.completion_diagnostics {
            diagnostics.record_provider_tool();
        }
    }

    if block_type == "thinking" || block_type == "redacted_thinking" {
        let index = index as usize;
        state.saw_thinking_signal = true;
        state.thinking_blocks_started = state.thinking_blocks_started.saturating_add(1);
        if block_type == "redacted_thinking" {
            state.redacted_thinking_blocks_started =
                state.redacted_thinking_blocks_started.saturating_add(1);
        }
        state
            .thinking
            .entry(index)
            .or_insert(ThinkingPhase::Streaming);
        tracing::info!(target: super::LOG_TARGET,
            "Anthropic thinking block started: index={} type={}",
            index,
            block_type
        );
        // A second thinking block (or any redacted one) means no single
        // signature can cover the accumulated reasoning text; if one was
        // already emitted for an earlier block, retract it with the
        // empty-string invalidation marker (#520).
        if state.thinking_signature_emitted && !state.thinking_signature_replayable() {
            state.thinking_signature_emitted = false;
            state.thinking_signature.clear();
            return Some(LLMChunk::ReasoningSignature(String::new()));
        }
        return None;
    }

    if block_type != "tool_use" {
        return None;
    }

    let Some(id) = content_block.get("id").and_then(|s| s.as_str()) else {
        tracing::warn!(target: super::LOG_TARGET,
            "Anthropic tool_use content_block missing id; skipping index={} payload_len={}",
            index,
            payload_len
        );
        return None;
    };
    let Some(name) = content_block.get("name").and_then(|s| s.as_str()) else {
        tracing::warn!(target: super::LOG_TARGET,
            "Anthropic tool_use content_block missing name; skipping index={} payload_len={}",
            index,
            payload_len
        );
        return None;
    };

    let index = index as usize;
    state
        .tool_uses_by_index
        .insert(index, (id.to_string(), name.to_string()));
    tracing::debug!(target: super::LOG_TARGET,
        "Anthropic tool_use started: index={}, tool_call_hash={}, tool_name_hash={}",
        index,
        log_identity(id),
        log_identity(name)
    );

    Some(LLMChunk::ToolCalls(vec![bamboo_domain::ToolCall {
        id: id.to_string(),
        tool_type: "function".to_string(),
        function: bamboo_domain::FunctionCall {
            name: name.to_string(),
            arguments: String::new(),
        },
    }]))
}

fn block_delta(
    state: &mut AnthropicStreamState,
    v: &Value,
    payload_len: usize,
) -> Option<LLMChunk> {
    let delta = v.get("delta")?;
    let delta_type = delta
        .get("type")
        .and_then(|t| t.as_str())
        .unwrap_or_default();

    match delta_type {
        "text_delta" => {
            let text = delta
                .get("text")
                .and_then(|t| t.as_str())
                .unwrap_or_default();
            Some(LLMChunk::Token(text.to_string()))
        }
        "input_json_delta" => {
            // Skip (don't abort the turn) on benign deviations — e.g. an
            // aggregator streaming an input_json_delta for an index it
            // never announced via content_block_start. (#237)
            let Some(index) = v.get("index").and_then(|i| i.as_u64()) else {
                tracing::warn!(target: super::LOG_TARGET,
                    "Anthropic input_json_delta missing index; skipping payload_len={} partial_len={}",
                    payload_len,
                    delta
                        .get("partial_json")
                        .and_then(|value| value.as_str())
                        .map(str::len)
                        .unwrap_or(0)
                );
                return None;
            };
            let partial = delta
                .get("partial_json")
                .and_then(|p| p.as_str())
                .unwrap_or_default();

            let index = index as usize;

            if state.native.is_server_tool(index) {
                return None;
            }
            let Some((id, name)) = state.tool_uses_by_index.get(&index) else {
                tracing::warn!(target: super::LOG_TARGET,
                    "Anthropic input_json_delta for unannounced tool_use index {index}; skipping payload_len={} partial_len={}",
                    payload_len,
                    partial.len()
                );
                return None;
            };
            tracing::trace!(target: super::LOG_TARGET,
                "Anthropic tool_use input_json_delta: index={}, tool_call_hash={}, tool_name_hash={}, chunk_len={}",
                index,
                log_identity(id),
                log_identity(name),
                partial.len()
            );

            Some(LLMChunk::ToolCalls(vec![bamboo_domain::ToolCall {
                id: id.clone(),
                tool_type: "function".to_string(),
                function: bamboo_domain::FunctionCall {
                    name: name.clone(),
                    arguments: partial.to_string(),
                },
            }]))
        }
        "thinking_delta" => {
            let index = usize::try_from(v.get("index")?.as_u64()?).ok()?;
            state.thinking.get(&index)?;
            let text = delta
                .get("thinking")
                .and_then(Value::as_str)
                .or_else(|| delta.get("text").and_then(Value::as_str))
                .unwrap_or_default();
            state.saw_thinking_signal = true;
            state.thinking_chars_streamed =
                state.thinking_chars_streamed.saturating_add(text.len());
            tracing::trace!(target: super::LOG_TARGET,
                "Anthropic thinking_delta: index={}, chunk_len={}", index, text.len());
            (!text.is_empty()).then(|| LLMChunk::ReasoningToken(text.to_owned()))
        }
        "signature_delta" => {
            let index = usize::try_from(v.get("index")?.as_u64()?).ok()?;
            if *state.thinking.get(&index)? != ThinkingPhase::Invalid {
                state
                    .thinking_signature
                    .push_str(delta.get("signature")?.as_str()?);
            }
            None
        }
        _ => None,
    }
}

fn block_stop(state: &mut AnthropicStreamState, v: &Value) -> Option<LLMChunk> {
    let index = usize::try_from(v.get("index")?.as_u64()?).ok()?;
    state.tool_uses_by_index.remove(&index);
    if state.thinking.remove(&index)? == ThinkingPhase::Invalid {
        state.thinking_signature.clear();
        return std::mem::take(&mut state.thinking_signature_emitted)
            .then(|| LLMChunk::ReasoningSignature(String::new()));
    }
    if state.thinking_signature_emitted
        || state.thinking_signature.is_empty()
        || !state.thinking_signature_replayable()
    {
        return None;
    }
    state.thinking_signature_emitted = true;
    Some(LLMChunk::ReasoningSignature(std::mem::take(
        &mut state.thinking_signature,
    )))
}
