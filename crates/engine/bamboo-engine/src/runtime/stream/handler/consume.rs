use std::sync::LazyLock;
use std::time::Duration;

use futures::StreamExt;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use bamboo_agent_core::{AgentError, AgentEvent, StreamTimeoutPhase};
use bamboo_domain::bounded_dedup::{BoundedFingerprintSet, DEFAULT_BOUNDED_FINGERPRINT_CAPACITY};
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

fn classify_semantic_progress(chunk: &LLMChunk) -> bool {
    chunk.is_semantic_progress()
}

// Chat gateways can report an upstream disconnect as an SSE error inside
// an accepted response. Do not search arbitrary error bodies for keywords.
fn disconnected(error: &bamboo_llm::LLMError) -> bool {
    let bamboo_llm::LLMError::Stream(message) = error else {
        return false;
    };
    let message = message.trim();
    if matches!(
        message,
        "unexpected EOF"
            | "connection reset by peer"
            | "Chat Completions stream ended before a protocol terminal event"
    ) {
        return true;
    }
    let reason = message.strip_prefix("API error: ").unwrap_or(message);
    // An unprefixed TCP read error already contains ": " after the peer address.
    let reason = if reason.starts_with("connection lost mid-reply (") {
        reason
    } else if let Some((source, detail)) = reason.split_once(": ") {
        if source.len() > 64
            || !source
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphabetic)
            || !source
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return false;
        }
        let source = source.to_ascii_lowercase();
        if [
            "auth",
            "invalid",
            "denied",
            "error",
            "forbidden",
            "request",
            "credential",
            "permission",
            "limit",
            "policy",
            "quota",
            "billing",
            "http",
        ]
        .iter()
        .any(|word| source.contains(word))
        {
            return false;
        }
        detail
    } else {
        reason
    };
    matches!(
        reason,
        "connection lost mid-reply (unexpected EOF)"
            | "connection lost mid-reply (connection reset by peer)"
    ) || tcp_read_timed_out(reason)
}

fn tcp_read_timed_out(reason: &str) -> bool {
    use std::net::SocketAddr;

    let Some((local, peer)) = reason
        .strip_prefix("connection lost mid-reply (read tcp ")
        .and_then(|s| s.strip_suffix(": operation timed out)"))
        .and_then(|s| s.split_once("->"))
    else {
        return false;
    };
    local.parse::<SocketAddr>().is_ok() && peer.parse::<SocketAddr>().is_ok()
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
        && matches!(&error, AgentError::StreamTimeout(t) if !t.semantic_output_started())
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
    last_transport_at: tokio::time::Instant,
    last_semantic_at: Option<tokio::time::Instant>,
) -> AgentError {
    timeout_context.timeout_error(
        session_id,
        phase,
        deadline,
        now.saturating_duration_since(last_transport_at),
        last_semantic_at.map(|last_semantic| now.saturating_duration_since(last_semantic)),
    )
}

fn preview_for_log(tool_name: &str, value: &str, max_chars: usize) -> String {
    let canonical = bamboo_domain::canonical_tool_name(tool_name);
    if canonical.eq_ignore_ascii_case("browser")
        || canonical.eq_ignore_ascii_case("browser_eval")
        || canonical.eq_ignore_ascii_case("session_message")
    {
        // This stream finalizer runs before executor-level argument repair.
        // Malformed browser and peer calls can contain private input or messages.
        return "[redacted]".to_string();
    }
    let mut iter = value.chars();
    let mut preview = String::new();
    for _ in 0..max_chars {
        match iter.next() {
            Some(ch) => preview.push(ch),
            None => break,
        }
    }
    if iter.next().is_some() {
        preview.push_str("...");
    }
    preview.replace('\n', "\\n").replace('\r', "\\r")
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

pub(super) async fn consume_llm_stream_internal_with_partial(
    mut stream: LLMStream,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    cancel_token: &CancellationToken,
    session_id: &str,
    timeout_context: &StreamTimeoutContext,
    update: Option<&StreamUpdateControl>,
    mut reads: Option<&mut crate::runtime::runner::streamed_reads::StreamReads<'_>>,
) -> Result<StreamHandlingOutput, StreamHandlingFailure> {
    let mut state = StreamAccumulationState::new();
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
    let mut last_transport_at = stream_started_at;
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
        let transport_deadline = last_transport_at + transport_timeout;
        let (semantic_phase, semantic_origin, semantic_timeout) = match last_semantic_at {
            Some(last_semantic) => (
                StreamTimeoutPhase::SemanticIdle,
                last_semantic,
                timeout_duration(policy.semantic_idle_timeout_secs),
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
                last_transport_at = started_at;
                continue;
            },
            _ = tokio::time::sleep_until(next_deadline + paused), if !establishing => {
                let now = tokio::time::Instant::now() - paused;
                // Polling the adapter can record a raw barrier without yielding
                // a chunk. Recheck the deadline before expiring the reservation.
                if last_semantic_at.is_none() && now < transport_deadline
                    && now < started_at + timeout_context.first_semantic_wait(staging)
                {
                    continue;
                }
                let (phase, deadline) = if transport_deadline <= semantic_deadline {
                    (StreamTimeoutPhase::TransportIdle, transport_timeout)
                } else {
                    (semantic_phase, semantic_timeout)
                };
                let error = timeout_error(
                    timeout_context, session_id, phase, deadline, now,
                    last_transport_at, last_semantic_at,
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
            flush = !state.reasoning().is_empty();
        } else if staging {
            match &chunk_result {
                Ok(LLMChunk::ReasoningToken(token))
                    if state.reasoning().len().saturating_add(token.len())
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
                    | LLMChunk::ProviderUsage { .. }
                    | LLMChunk::ProviderUsageReplace(_)
                    | LLMChunk::UsageSummary { .. }
                    | LLMChunk::CacheUsage { .. },
                ) => {}
                Ok(LLMChunk::Token(token)) if token.is_empty() => {}
                Ok(LLMChunk::ToolCallsIndexed(_)) => {}
                Err(error) if disconnected(error) => retry = Ok(()),
                _ => {
                    barrier = match &chunk_result {
                        Ok(LLMChunk::ReasoningToken(_)) => "staging_limit",
                        Ok(LLMChunk::ReasoningSignature(_)) => "signature",
                        Ok(LLMChunk::Token(_)) => "answer",
                        Ok(LLMChunk::ToolCalls(_)) => "tool_delta",
                        _ => "protocol_event",
                    };
                    staging = false;
                    flush = !state.reasoning().is_empty();
                }
            }
        } else if matches!(&chunk_result, Err(error) if disconnected(error)) {
            retry = Err(barrier);
        }

        if let Ok(chunk) = &chunk_result {
            let now = tokio::time::Instant::now() - paused;
            last_transport_at = now;
            // A replacement can return headers and its first frame in the
            // same poll. That frame wins the select above, including a ping.
            let replaced = activity.as_mut().is_some_and(|clock| {
                clock.has_changed().unwrap_or(false) && *clock.borrow_and_update() == 0
            });
            if replaced {
                started_at = now;
            }
            if answer_progress || classify_semantic_progress(chunk) {
                last_semantic_at = Some(now);
            } else if !replaced
                && now >= semantic_deadline
                && (last_semantic_at.is_some()
                    || now >= started_at + timeout_context.first_semantic_wait(staging))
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
                    last_transport_at,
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
                    let mut rest = state.reasoning();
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
