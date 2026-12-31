use tokio::sync::mpsc;

use bamboo_agent_core::{AgentError, AgentEvent};
use bamboo_llm::{provider, LLMChunk};

use super::stream_state::StreamAccumulationState;

pub(super) async fn handle_chunk_result(
    chunk_result: provider::Result<LLMChunk>,
    state: &mut StreamAccumulationState,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    session_id: &str,
) -> Result<(), AgentError> {
    match chunk_result {
        Ok(LLMChunk::TransportActivity) => Ok(()),
        Ok(LLMChunk::ResponseId(response_id)) => {
            tracing::debug!(
                "[{}] Received upstream response_id={}",
                session_id,
                response_id
            );
            state.output.response_id = Some(response_id);
            Ok(())
        }
        Ok(LLMChunk::ResponsesEvent { event_type, data }) => {
            state.observe_responses_event(&event_type, &data);
            Ok(())
        }
        Ok(LLMChunk::ProviderTranscriptItem(item)) => {
            state.output.provider_transcript_items.push(item);
            Ok(())
        }
        Ok(LLMChunk::Token(token)) => {
            if token.is_empty() {
                return Ok(());
            }
            let visible_message_start = state.ensure_visible_message();
            state.append_token(&token);
            if let Some(event_tx) = event_tx {
                if let Some(identity) = visible_message_start {
                    if event_tx
                        .send(AgentEvent::VisibleMessageStart {
                            message_id: identity.message_id,
                            created_at: identity.created_at,
                        })
                        .await
                        .is_err()
                    {
                        tracing::warn!(
                            "[{}] event channel closed; dropping visible-message start",
                            session_id,
                        );
                    }
                }
                // `send().await` applies proper backpressure: it only yields
                // (waiting for capacity) while a subscriber is present, and
                // returns `Err` solely when the receiver has been dropped
                // (subscriber disconnected). A `try_send` or a bounded-timeout
                // send would *drop* the token under load — exactly the silent
                // loss this guards against — so the await is preserved. The
                // failure path (receiver gone) used to be swallowed by
                // `let _ =`; it now logs once per token only *after* the
                // subscriber is already gone (issue #23).
                if event_tx
                    .send(AgentEvent::Token { content: token })
                    .await
                    .is_err()
                {
                    tracing::warn!(
                        "[{}] event channel closed; dropping streamed token \
                         (subscriber disconnected)",
                        session_id,
                    );
                }
            }
            Ok(())
        }
        Ok(LLMChunk::ReasoningToken(token)) => {
            state.output.reasoning_content.push_str(&token);
            if let Some(event_tx) = event_tx {
                if event_tx
                    .send(AgentEvent::ReasoningToken { content: token })
                    .await
                    .is_err()
                {
                    tracing::warn!(
                        "[{}] event channel closed; dropping streamed reasoning token \
                         (subscriber disconnected)",
                        session_id,
                    );
                }
            }
            Ok(())
        }
        Ok(LLMChunk::ReasoningSignature(signature)) => {
            tracing::debug!(
                "[{}] Received reasoning signature (len={}, invalidation={})",
                session_id,
                signature.len(),
                signature.is_empty()
            );
            state.record_reasoning_signature(signature);
            Ok(())
        }
        Ok(LLMChunk::ToolCalls(partial_calls)) => {
            tracing::trace!(
                "[{}] Received {} tool call parts",
                session_id,
                partial_calls.len()
            );
            state.tool_calls.extend(partial_calls);
            Ok(())
        }
        Ok(LLMChunk::ToolCallsIndexed(partial_calls)) => {
            tracing::trace!(
                "[{}] Received {} indexed tool call parts",
                session_id,
                partial_calls.len()
            );
            state.tool_calls.extend_indexed(partial_calls);
            Ok(())
        }
        Ok(LLMChunk::Done) => {
            tracing::debug!("[{}] LLM stream completed", session_id);
            Ok(())
        }
        Ok(LLMChunk::CacheUsage {
            cache_creation_input_tokens,
            cache_read_input_tokens,
            input_tokens,
        }) => {
            tracing::debug!(
                "[{}] Cache usage: creation={}, read={}, input={}",
                session_id,
                cache_creation_input_tokens,
                cache_read_input_tokens,
                input_tokens
            );
            state.output.record_cache(
                cache_creation_input_tokens,
                cache_read_input_tokens,
                input_tokens,
            );
            Ok(())
        }
        Ok(LLMChunk::ProviderUsageReplace(usage)) => {
            state.output.replace_provider_usage(usage);
            Ok(())
        }
        Ok(LLMChunk::ProviderUsage {
            input_tokens,
            output_tokens,
            total_tokens,
            reasoning_tokens,
            cache_creation_input_tokens,
            cache_read_input_tokens,
            cache_write_input_tokens,
        }) => {
            tracing::debug!(
                "[{}] Provider usage: input={:?}, output={:?}, reasoning={:?}, \
                 total={:?}, cache_creation={:?}, cache_read={:?}, cache_write={:?}",
                session_id,
                input_tokens,
                output_tokens,
                reasoning_tokens,
                total_tokens,
                cache_creation_input_tokens,
                cache_read_input_tokens,
                cache_write_input_tokens
            );
            state
                .output
                .record_provider_usage(super::ProviderUsageSnapshot {
                    input_tokens,
                    output_tokens,
                    total_tokens,
                    reasoning_tokens,
                    cache_creation_input_tokens,
                    cache_read_input_tokens,
                    cache_write_input_tokens,
                });
            Ok(())
        }
        Ok(LLMChunk::UsageSummary {
            output_tokens,
            thinking_tokens,
        }) => {
            tracing::debug!(
                "[{}] Usage summary: output={}, thinking={}",
                session_id,
                output_tokens,
                thinking_tokens
            );
            state.output.record_usage(output_tokens, thinking_tokens);
            Ok(())
        }
        Err(error) => {
            let message = error.to_string();
            tracing::warn!("[{}] LLM stream error: {}", session_id, message);
            // Do not emit AgentEvent::Error here.
            // Round-level retry logic may recover from this transient stream failure.
            let _ = event_tx;
            Err(AgentError::LLM(message))
        }
    }
}
