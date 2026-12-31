use std::sync::LazyLock;
use std::time::Duration;

use futures::StreamExt;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use bamboo_agent_core::tools::result_handler::format_log_preview;
use bamboo_agent_core::{AgentError, AgentEvent, StreamTimeoutPhase};
use bamboo_domain::bounded_dedup::{BoundedFingerprintSet, DEFAULT_BOUNDED_FINGERPRINT_CAPACITY};
use bamboo_domain::StreamActivity;
use bamboo_llm::{LLMChunk, LLMStream};

use super::chunk_handling::handle_chunk_result;
use super::stream_state::StreamAccumulationState;
use super::{StreamHandlingFailure, StreamHandlingOutput, StreamTimeoutContext};
use crate::runtime::planned_update::StreamUpdateControl;

static REPORTED_INVALID_ARGUMENTS: LazyLock<BoundedFingerprintSet> =
    LazyLock::new(|| BoundedFingerprintSet::new(DEFAULT_BOUNDED_FINGERPRINT_CAPACITY));
const MAX_STAGED_REASONING_BYTES: usize = 256 * 1024;
const REASONING_ACTIVITY_INTERVAL: Duration = Duration::from_secs(5);

fn timeout_duration(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

// Keep the category and the timestamp together. A replacement request can
// restart the transport clock before its first chunk arrives.
struct Transport {
    at: tokio::time::Instant,
    activity: Option<StreamActivity>,
}

fn observed_activity(chunk: &LLMChunk, semantic: bool, answer_progress: bool) -> StreamActivity {
    if semantic {
        return StreamActivity::Semantic;
    }
    if answer_progress {
        // The response filter can coalesce withheld text with another observation.
        return StreamActivity::Unknown;
    }
    match chunk {
        LLMChunk::TransportActivity => StreamActivity::TransportMarker,
        LLMChunk::Token(_)
        | LLMChunk::ReasoningToken(_)
        | LLMChunk::ToolCalls(_)
        | LLMChunk::ToolCallsIndexed(_) => StreamActivity::EmptyDelta,
        LLMChunk::CacheUsage { .. }
        | LLMChunk::ProviderUsage { .. }
        | LLMChunk::ProviderUsageReplace(_)
        | LLMChunk::UsageSummary { .. } => StreamActivity::Usage,
        LLMChunk::ResponsesEvent { .. }
        | LLMChunk::ProviderTranscriptItem(_)
        | LLMChunk::ResponseId(_)
        | LLMChunk::ReasoningSignature(_)
        | LLMChunk::Done => StreamActivity::Protocol,
    }
}

/// A private watchdog expiry is not a generic turn retry. Preserve the
/// typed interruption and mark only the pre-output stage for independent
/// protocol and physical-send checks in the caller.
fn timed_out(
    state: StreamAccumulationState,
    context: &StreamTimeoutContext,
    still_private: bool,
    error: AgentError,
) -> StreamHandlingFailure {
    let mut partial = state.into_interrupted_output();
    if context.private_retry_available(still_private)
        && matches!(&error, AgentError::StreamTimeout(t) if !t.semantic_output_started()
            || context.private_idle_wait(still_private).is_some())
    {
        partial.private_stream_retry = Ok(());
    }
    StreamHandlingFailure {
        error,
        partial_output: Box::new(partial),
    }
}

fn timeout_error(
    timeout_context: &StreamTimeoutContext,
    session_id: &str,
    phase: StreamTimeoutPhase,
    deadline: Duration,
    now: tokio::time::Instant,
    transport: &Transport,
    last_semantic_at: Option<tokio::time::Instant>,
) -> AgentError {
    let mut timeout = timeout_context.timeout(
        phase,
        deadline,
        now.saturating_duration_since(transport.at),
        last_semantic_at.map(|last_semantic| now.saturating_duration_since(last_semantic)),
    );
    if let Some(activity) = transport.activity {
        timeout = timeout.with_last_activity(activity);
    }
    super::report_timeout(session_id, timeout)
}

fn preview_for_log(tool_name: &str, value: &str, max_chars: usize) -> String {
    // Streaming may end before the executor can recognize or repair JSON.
    // Decide from the tool identity even when the payload cannot be parsed.
    if bamboo_tools::executor::private_tool_arguments(tool_name) {
        return "[redacted]".to_string();
    }
    format_log_preview(value, max_chars)
}

pub(super) async fn consume_llm_stream_internal(
    stream: LLMStream,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    cancel_token: &CancellationToken,
    session_id: &str,
    timeout_context: &StreamTimeoutContext,
) -> Result<StreamHandlingOutput, AgentError> {
    consume_llm_stream_internal_with_partial(
        stream,
        event_tx,
        cancel_token,
        session_id,
        timeout_context,
        None,
        None,
    )
    .await
    .map_err(|failure| failure.error)
}

pub(crate) async fn consume_llm_stream_internal_with_partial(
    mut stream: LLMStream,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    cancel_token: &CancellationToken,
    session_id: &str,
    timeout_context: &StreamTimeoutContext,
    update: Option<&StreamUpdateControl>,
    mut reads: Option<&mut crate::runtime::runner::streamed_reads::StreamReads<'_>>,
) -> Result<StreamHandlingOutput, StreamHandlingFailure> {
    let mut state = StreamAccumulationState::default();
    let mut calls_changed = false;
    let mut staging = timeout_context.stage_initial_reasoning;
    let mut barrier = "not_staged";
    let mut last_pulse: Option<tokio::time::Instant> = None;
    let policy = timeout_context.policy;
    let stream_started_at = tokio::time::Instant::now();
    let mut activity = timeout_context.request_activity.clone();
    let mut started_at = timeout_context
        .request_started_at
        .unwrap_or(stream_started_at);
    let mut transport = Transport {
        at: stream_started_at,
        activity: None,
    };
    let mut last_semantic_at = None;
    let mut pauses = update.map(|control| control.paused.subscribe());
    let discarded = async {
        if let Some(control) = update {
            control.discard.cancelled().await;
        } else {
            std::future::pending().await
        }
    };
    tokio::pin!(discarded);

    loop {
        let paused = pauses
            .as_mut()
            .map_or(Duration::ZERO, |clock| *clock.borrow_and_update());
        let establishing = activity.as_ref().is_some_and(|clock| *clock.borrow() > 0);
        let transport_timeout = timeout_duration(policy.transport_idle_timeout_secs);
        let transport_deadline = transport.at + transport_timeout;
        let (semantic_phase, semantic_origin, semantic_timeout) = match last_semantic_at {
            Some(last_semantic) => (
                StreamTimeoutPhase::SemanticIdle,
                last_semantic,
                timeout_context.semantic_idle_wait(staging),
            ),
            None => (
                StreamTimeoutPhase::FirstSemantic,
                started_at,
                timeout_context.first_semantic_wait(staging),
            ),
        };
        let semantic_deadline = semantic_origin + semantic_timeout;
        let next_deadline = transport_deadline.min(semantic_deadline);

        // User cancellation wins, then committed update discard, a provider
        // frame, and the independent watchdog deadline.
        let chunk_result = tokio::select! {
            biased;
            _ = cancel_token.cancelled() => {
                return Err(StreamHandlingFailure {
                    error: AgentError::Cancelled,
                    partial_output: Box::new(state.into_interrupted_output()),
                });
            },
            _ = &mut discarded => {
                return Err(StreamHandlingFailure {
                    error: AgentError::Cancelled,
                    partial_output: Box::new(state.into_interrupted_output()),
                });
            },
            _ = async {
                if let Some(clock) = &mut pauses {
                    let _ = clock.changed().await;
                } else {
                    std::future::pending().await
                }
            } => continue,
            next = stream.next() => match next {
                Some(chunk_result) => chunk_result,
                None => break,
            },
            // The managed request owns backoff and replacement headers. Keep
            // polling the provider and cancellation, even with no idle timer.
            _ = async {
                if let Some(clock) = &mut activity {
                    if clock.changed().await.is_err() {
                        std::future::pending::<()>().await;
                    }
                } else {
                    std::future::pending().await
                }
            } => {
                started_at = tokio::time::Instant::now() - paused;
                transport = Transport { at: started_at, activity: None };
                continue;
            },
            _ = tokio::time::sleep_until(next_deadline + paused), if !establishing => {
                let now = tokio::time::Instant::now() - paused;
                // Polling the adapter can record a raw barrier without yielding
                // a chunk. Recheck the deadline before expiring the reservation.
                let current_wait = if last_semantic_at.is_some() {
                    timeout_context.semantic_idle_wait(staging)
                } else {
                    timeout_context.first_semantic_wait(staging)
                };
                if now < transport_deadline && now < semantic_origin + current_wait {
                    continue;
                }
                let (phase, deadline) = if transport_deadline <= semantic_deadline {
                    (StreamTimeoutPhase::TransportIdle, transport_timeout)
                } else {
                    (semantic_phase, semantic_timeout)
                };
                let error = timeout_error(
                    timeout_context, session_id, phase, deadline, now,
                    &transport, last_semantic_at,
                );
                return Err(timed_out(state, timeout_context, staging, error));
            }
            // Do useful work only while the provider is pending. Buffered
            // frames, cancellation, timeouts and an immediately ready EOF win.
            _ = async {
                if let Some(reads) = reads.as_deref_mut() {
                    if std::mem::take(&mut calls_changed) {
                        reads.offer(state.tool_calls.parts());
                    }
                    reads.drive().await;
                }
                std::future::pending::<()>().await
            } => unreachable!(),
        };

        calls_changed |= matches!(
            &chunk_result,
            Ok(LLMChunk::ToolCalls(_) | LLMChunk::ToolCallsIndexed(_))
        );
        if matches!(&chunk_result, Ok(LLMChunk::Done)) {
            reads = None;
        }
        let mut flush = false;
        let mut retry = Err("not_disconnect");
        let mut pulse = false;
        let answer_progress = timeout_context.take_answer_progress();
        if staging && answer_progress {
            barrier = "answer";
            staging = false;
            flush = !state.output.reasoning_content.is_empty();
        } else if staging {
            match &chunk_result {
                Ok(LLMChunk::ReasoningToken(token))
                    if state
                        .output
                        .reasoning_content
                        .len()
                        .saturating_add(token.len())
                        <= MAX_STAGED_REASONING_BYTES =>
                {
                    if !token.is_empty()
                        && last_pulse.is_none_or(|at| at.elapsed() >= REASONING_ACTIVITY_INTERVAL)
                    {
                        pulse = true;
                        last_pulse = Some(tokio::time::Instant::now());
                    }
                }
                // Usage is accounting only. Keep it in the accumulator and
                // charge it to the original attempt even if that attempt ends.
                Ok(
                    LLMChunk::TransportActivity
                    | LLMChunk::ResponseId(_)
                    | LLMChunk::ResponsesEvent { .. }
                    | LLMChunk::ProviderUsage { .. }
                    | LLMChunk::ProviderUsageReplace(_)
                    | LLMChunk::UsageSummary { .. }
                    | LLMChunk::CacheUsage { .. },
                ) => {}
                Ok(LLMChunk::Token(token)) if token.is_empty() => {}
                Ok(LLMChunk::ToolCallsIndexed(_)) => {}
                Err(error)
                    if error.is_stream_disconnect(timeout_context.stream_diagnostics.as_ref()) =>
                {
                    retry = Ok(())
                }
                _ => {
                    barrier = match &chunk_result {
                        Ok(LLMChunk::ReasoningToken(_)) => "staging_limit",
                        Ok(LLMChunk::ReasoningSignature(_)) => "signature",
                        Ok(LLMChunk::Token(_)) => "answer",
                        Ok(LLMChunk::ToolCalls(_)) => "tool_delta",
                        _ => "protocol_event",
                    };
                    staging = false;
                    flush = !state.output.reasoning_content.is_empty();
                }
            }
        } else if matches!(&chunk_result, Err(error) if error.is_stream_disconnect(timeout_context.stream_diagnostics.as_ref()))
        {
            retry = Err(barrier);
        }

        if let Ok(chunk) = &chunk_result {
            let now = tokio::time::Instant::now() - paused;
            let semantic = chunk.is_semantic_progress();
            transport = Transport {
                at: now,
                activity: Some(observed_activity(chunk, semantic, answer_progress)),
            };
            // A replacement can return headers and its first frame in the
            // same poll. That frame wins the select above, including a ping.
            let replaced = activity.as_mut().is_some_and(|clock| {
                clock.has_changed().unwrap_or(false) && *clock.borrow_and_update() == 0
            });
            if replaced {
                started_at = now;
            }
            if answer_progress || semantic {
                last_semantic_at = Some(now);
            } else if !replaced
                && now >= semantic_deadline
                && match last_semantic_at {
                    Some(last) => now >= last + timeout_context.semantic_idle_wait(staging),
                    None => now >= started_at + timeout_context.first_semantic_wait(staging),
                }
            {
                // A synchronously-ready stream of keepalives must not starve the
                // semantic timer merely because `stream.next()` is intentionally
                // ordered before the timer in the biased select. A semantic
                // chunk ready at the boundary is accepted above and resets it.
                // Never drop accounting or other metadata to permit a replay.
                let still_private = staging && matches!(chunk, LLMChunk::TransportActivity);
                let error = timeout_error(
                    timeout_context,
                    session_id,
                    semantic_phase,
                    semantic_timeout,
                    now,
                    &transport,
                    last_semantic_at,
                );
                return Err(timed_out(state, timeout_context, still_private, error));
            }
        }

        // A full event channel can stall delivery even when the provider is
        // ready. Keep normal backpressure, but let Stop interrupt the send.
        let handled = tokio::select! {
            biased;
            _ = cancel_token.cancelled() => Err(AgentError::Cancelled),
            _ = &mut discarded => Err(AgentError::Cancelled),
            result = async {
                // Activity is event-only. Never put a heartbeat into history.
                if let Some(tx) = event_tx.filter(|_| pulse) {
                    let _ = tx.send(AgentEvent::ReasoningToken {
                        content: String::new(),
                    }).await;
                }
                if let Some(tx) = event_tx.filter(|_| flush) {
                    let mut rest = state.output.reasoning_content.as_str();
                    while !rest.is_empty() {
                        let (chunk, next) = rest.split_at(rest.floor_char_boundary(8192.min(rest.len())));
                        if tx.send(AgentEvent::ReasoningToken {content: chunk.to_owned()}).await.is_err() {
                            break;
                        }
                        rest = next;
                    }
                }
                let events = event_tx.filter(|_| !staging);
                handle_chunk_result(chunk_result, &mut state, events, session_id).await
            } => result,
        };
        if let Err(error) = handled {
            let mut partial = state.into_interrupted_output();
            if matches!(error, AgentError::LLM(_)) {
                partial.private_stream_retry = retry;
            }
            return Err(StreamHandlingFailure {
                error,
                partial_output: Box::new(partial),
            });
        }
    }

    let output = state.into_output();

    for tool_call in &output.tool_calls {
        let args = tool_call.function.arguments.trim();
        if args.is_empty() {
            tracing::debug!(
                "[{}] Finalized tool call with empty arguments: tool_call_id={}, tool_name={}",
                session_id,
                tool_call.id,
                tool_call.function.name
            );
            continue;
        }

        if let Err(error) = serde_json::from_str::<serde_json::Value>(args) {
            // Repeated delivery can reuse the call ID. Changed input still merits a warning.
            if !REPORTED_INVALID_ARGUMENTS.insert_if_new(
                &(session_id, tool_call.id.as_str()),
                &(tool_call.function.name.as_str(), args),
            ) {
                continue;
            }
            tracing::warn!(
                "[{}] Finalized tool call has invalid JSON arguments: tool_call_id={}, tool_name={}, args_len={}, args_preview=\"{}\", error={}",
                session_id,
                tool_call.id,
                tool_call.function.name,
                args.len(),
                preview_for_log(&tool_call.function.name, args, 180),
                error
            );
        } else {
            tracing::debug!(
                "[{}] Finalized tool call ready: tool_call_id={}, tool_name={}, args_len={}",
                session_id,
                tool_call.id,
                tool_call.function.name,
                args.len()
            );
        }
    }

    Ok(output)
}

#[cfg(test)]
mod preview_tests {
    use super::preview_for_log;

    #[test]
    fn malformed_browser_arguments_never_log_prompt_or_keyboard_text() {
        for args in [
            r#"{"action":"dialog_respond","text":"private prompt""#,
            r#"{"action":"type","text":"private typing""#,
            r#"{"action":"key","key":"private key""#,
        ] {
            assert!(serde_json::from_str::<serde_json::Value>(args).is_err());
            assert_eq!(preview_for_log("browser", args, 180), "[redacted]");
            assert_eq!(preview_for_log("BROWSER", args, 180), "[redacted]");
            assert_eq!(preview_for_log("default::browser", args, 180), "[redacted]");
        }
        assert_eq!(
            preview_for_log("Bash", "echo ordinary", 180),
            "echo ordinary"
        );
    }
}
