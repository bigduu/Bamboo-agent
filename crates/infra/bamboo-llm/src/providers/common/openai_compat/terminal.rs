use crate::provider::{LLMError, LLMStream, Result};
use crate::providers::common::sse::llm_stream_from_sse_multi;
use crate::types::LLMChunk;
use futures::{stream, StreamExt};
use reqwest::Response;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
/// Build an OpenAI-compatible **Chat Completions** stream with one globally
/// terminal [`LLMChunk::Done`].
///
/// Chat providers may signal completion twice: first with a choice
/// `finish_reason`, then with the `[DONE]` SSE sentinel. When
/// `stream_options.include_usage` is enabled, the cumulative usage trailer
/// arrives between those two signals. Stateless frame parsing therefore
/// produces `Done -> ProviderUsage -> Done`.
///
/// This Chat-only boundary defers `finish_reason` markers while usage may still
/// follow. An explicit `[DONE]` emits the one terminal marker immediately and
/// stops polling the HTTP body; when a provider omits `[DONE]`, a pending
/// nonblank `finish_reason` is finalized at normal EOF. EOF without either
/// marker is a stream error, even after apparently complete tool arguments.
/// The caller owns retry eligibility based on the output already received.
pub fn openai_compat_chat_stream_from_sse<H>(response: Response, mut handler: H) -> LLMStream
where
    H: FnMut(&str, &str) -> Result<Vec<LLMChunk>> + Send + 'static,
{
    let sentinel_seen = Arc::new(AtomicBool::new(false));
    let sentinel_seen_by_handler = Arc::clone(&sentinel_seen);
    let upstream = llm_stream_from_sse_multi(response, move |event, data| {
        if data.trim() == "[DONE]" {
            sentinel_seen_by_handler.store(true, Ordering::Release);
        }
        handler(event, data)
    });

    coordinate_openai_compat_chat_terminal(upstream, sentinel_seen)
}

pub(super) fn coordinate_openai_compat_chat_terminal(
    upstream: LLMStream,
    sentinel_seen: Arc<AtomicBool>,
) -> LLMStream {
    struct TerminalState {
        upstream: LLMStream,
        sentinel_seen: Arc<AtomicBool>,
        pending_finish: bool,
        finished: bool,
    }

    let state = TerminalState {
        upstream,
        sentinel_seen,
        pending_finish: false,
        finished: false,
    };

    Box::pin(stream::unfold(state, |mut state| async move {
        if state.finished {
            return None;
        }

        loop {
            match state.upstream.next().await {
                Some(Ok(LLMChunk::Done)) => {
                    if state.sentinel_seen.swap(false, Ordering::AcqRel) {
                        state.finished = true;
                        return Some((Ok(LLMChunk::Done), state));
                    }
                    state.pending_finish = true;
                    cooperative_yield_once().await;
                }
                Some(Ok(chunk)) => return Some((Ok(chunk), state)),
                Some(Err(error)) => {
                    state.finished = true;
                    return Some((Err(error), state));
                }
                None => {
                    state.finished = true;
                    let terminal = if state.pending_finish {
                        Ok(LLMChunk::Done)
                    } else {
                        Err(LLMError::Stream(
                            "Chat Completions stream ended before a protocol terminal event".into(),
                        ))
                    };
                    return Some((terminal, state));
                }
            }
        }
    }))
}

async fn cooperative_yield_once() {
    // Suppressed finish markers are intentionally invisible to consumers, but
    // an always-ready upstream can otherwise keep this `unfold` future inside
    // one poll forever. Force exactly one self-waking Pending boundary so
    // cancellation, timeouts, and sibling tasks remain observable.
    let mut yielded = false;
    futures::future::poll_fn(move |context| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            context.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await
}
