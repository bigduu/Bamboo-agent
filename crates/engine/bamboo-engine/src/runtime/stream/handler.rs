use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};

use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::runtime::planned_update::StreamUpdateControl;
use bamboo_agent_core::tools::ToolCall;
use bamboo_agent_core::{AgentError, AgentEvent, StreamTimeoutError, StreamTimeoutPhase};
use bamboo_config::StreamTimeoutConfig;
use bamboo_llm::retry::{InitialHttpRetry, InitialHttpRetryObserver};
use bamboo_llm::LLMStream;

mod chunk_handling;
mod consume;
mod stream_state;

/// Resolved identifiers and deadlines for one stream. Identifiers are sanitized
/// before they reach timeout diagnostics; prompts and provider payloads are
/// never retained here.
#[derive(Debug, Clone)]
pub struct StreamTimeoutContext {
    pub(crate) policy: StreamTimeoutConfig,
    pub(crate) provider: Option<String>,
    pub(crate) model: Option<String>,
    request_started_at: Option<Instant>,
    pub(crate) request_activity: Option<tokio::sync::watch::Receiver<u32>>,
    answer_progress: Option<Arc<AtomicBool>>,
    turn_retry_eligible: bool,
    pub(crate) stage_initial_reasoning: bool,
    pub(crate) stream_diagnostics: Option<bamboo_llm::provider::CompletionDiagnostics>,
    // Only a private managed attempt can borrow time from its one retry.
    // A direct Read may also stall while a private delta is still staged.
    private_first_wait: Option<PrivateFirstWait>,
}

#[derive(Debug, Clone)]
struct PrivateFirstWait {
    initial: Duration,
    full: Duration,
    // Only for the initial, scoped member attempt. The timer restarts on
    // progress and reverts to the configured idle limit at any barrier.
    staged_idle: Option<Duration>,
}

impl StreamTimeoutContext {
    pub fn new(policy: StreamTimeoutConfig, provider: Option<&str>, model: Option<&str>) -> Self {
        let policy = match policy.validate() {
            Ok(()) => policy,
            Err(error) => {
                tracing::warn!(
                    "invalid programmatic stream timeout policy ({error}); using safe defaults"
                );
                StreamTimeoutConfig::default()
            }
        };
        Self {
            policy,
            provider: provider.and_then(sanitize_identifier),
            model: model.and_then(sanitize_identifier),
            request_started_at: None,
            request_activity: None,
            answer_progress: None,
            turn_retry_eligible: false,
            stage_initial_reasoning: false,
            stream_diagnostics: None,
            private_first_wait: None,
        }
    }

    /// The response filter can temporarily withhold text while checking
    /// aliases. Only genuine non-empty upstream text advances the semantic
    /// clock and ends private retry eligibility. Pings remain transport only.
    pub(crate) fn observe_answer_before_masking(&mut self, stream: LLMStream) -> LLMStream {
        use futures::StreamExt;
        let progress = Arc::new(AtomicBool::new(false));
        self.answer_progress = Some(progress.clone());
        Box::pin(stream.inspect(move |item| {
            if matches!(item, Ok(bamboo_llm::LLMChunk::Token(text)) if !text.is_empty()) {
                progress.store(true, Ordering::Relaxed);
            }
        }))
    }

    fn take_answer_progress(&self) -> bool {
        self.answer_progress
            .as_ref()
            .is_some_and(|p| p.swap(false, Ordering::Relaxed))
    }

    /// Mark this as the primary turn response. Only that stream can safely ask
    /// the outer agent loop to replay a timeout that occurs before semantic
    /// output; auxiliary streams may run after durable turn side effects.
    pub(crate) fn allow_turn_retry_before_semantic_output(mut self) -> Self {
        self.turn_retry_eligible = true;
        self
    }

    /// Bind a fresh request-dispatch timestamp so the first-semantic deadline
    /// includes provider bootstrap time as documented.
    pub(crate) fn begin_request(mut self) -> Self {
        self.request_started_at = Some(Instant::now());
        self
    }

    /// Managed establishment has its own headers deadline/retry policy. Start
    /// the independent stream watchdog when the successful response arrives.
    pub(crate) fn managed_response_established(&mut self) {
        self.request_started_at = Some(Instant::now());
        self.disable_turn_retry();
    }

    /// Allocate one initial wait and one replacement inside the original
    /// connector and execution clocks. Leave short runs alone when even two
    /// minimum one-second waits and the backoff cannot fit. A replacement
    /// gets only the remaining time and never earns another replacement.
    pub(crate) fn allocate_private_wait(
        &mut self,
        remaining: Duration,
        backoff: Duration,
        initial_cap: Option<Duration>,
    ) {
        let wait = if self.stage_initial_reasoning {
            let share = remaining.saturating_sub(backoff) / 2;
            if share < Duration::from_secs(1) {
                return;
            }
            initial_cap.map_or(share, |cap| share.min(cap))
        } else {
            // A clock can expire while establishing the replacement. Even
            // then give a ready response a chance before the biased timer.
            remaining.max(Duration::from_millis(1))
        };
        let configured = Duration::from_secs(self.policy.first_semantic_timeout_secs);
        self.private_first_wait = Some(PrivateFirstWait {
            initial: wait.min(configured),
            full: remaining.max(Duration::from_millis(1)).min(configured),
            staged_idle: initial_cap
                .filter(|_| self.stage_initial_reasoning)
                .map(|_| wait),
        });
    }

    /// Bound the *gap* after private progress without abbreviating a
    /// healthy slow first token. The connector still owns both sends.
    pub(crate) fn cap_staged_idle(&mut self, cap: Duration) {
        if self.stage_initial_reasoning {
            if let Some(wait) = &mut self.private_first_wait {
                wait.staged_idle = Some(wait.staged_idle.unwrap_or(wait.initial).min(cap));
            }
        }
    }

    fn private_retry_available(&self, staging: bool) -> bool {
        staging
            && self.private_first_wait.is_some()
            && self
                .stream_diagnostics
                .as_ref()
                .is_none_or(|d| d.allows_private_stream_retry())
    }

    // A barrier can arrive as a normalized chunk or only in the wire
    // diagnostics. Return the reserved time to the same stream in either
    // case, without changing the origin or granting another send.
    fn first_semantic_wait(&self, staging: bool) -> Duration {
        match &self.private_first_wait {
            Some(wait) if self.private_retry_available(staging) => wait.initial,
            Some(wait) => wait.full,
            None => Duration::from_secs(self.policy.first_semantic_timeout_secs),
        }
    }

    fn private_idle_wait(&self, staging: bool) -> Option<Duration> {
        let idle = self.private_first_wait.as_ref()?.staged_idle?;
        self.private_retry_available(staging).then_some(idle)
    }

    fn semantic_idle_wait(&self, staging: bool) -> Duration {
        let configured = Duration::from_secs(self.policy.semantic_idle_timeout_secs);
        self.private_idle_wait(staging)
            .map_or(configured, |wait| wait.min(configured))
    }

    pub(crate) fn disable_turn_retry(&mut self) {
        self.turn_retry_eligible = false;
    }

    fn timeout_error(
        &self,
        session_id: &str,
        phase: StreamTimeoutPhase,
        deadline: Duration,
        last_transport: Duration,
        last_semantic: Option<Duration>,
    ) -> AgentError {
        self.timeout_error_with_http_retry(
            session_id,
            phase,
            deadline,
            last_transport,
            last_semantic,
            None,
        )
    }

    fn timeout_error_with_http_retry(
        &self,
        session_id: &str,
        phase: StreamTimeoutPhase,
        deadline: Duration,
        last_transport: Duration,
        last_semantic: Option<Duration>,
        http_retry: Option<InitialHttpRetry>,
    ) -> AgentError {
        let mut timeout = StreamTimeoutError::new(
            phase,
            deadline,
            self.provider.clone(),
            self.model.clone(),
            last_transport,
            last_semantic,
            self.turn_retry_eligible,
        );
        if let Some(retry) = http_retry {
            timeout = timeout.with_last_http_retry(retry.status, retry.delay);
        }
        tracing::warn!("[{}] LLM stream watchdog expired: {}", session_id, timeout,);
        AgentError::StreamTimeout(timeout)
    }
}

impl Default for StreamTimeoutContext {
    fn default() -> Self {
        Self::new(StreamTimeoutConfig::default(), None, None)
    }
}

/// Wait for a provider call to establish its response stream while preserving
/// cancellation and the existing transport-idle policy.
///
/// Provider implementations return [`LLMStream`] only after the initial HTTP
/// response has been established. Without this outer watchdog, a proxy that
/// accepts the request but never returns response headers can hold the agent
/// forever before the normal per-frame stream watchdog starts.
pub(crate) async fn await_stream_bootstrap<F, T>(
    future: F,
    cancel_token: &CancellationToken,
    session_id: &str,
    timeout_context: &StreamTimeoutContext,
) -> Result<T, AgentError>
where
    F: Future<Output = T>,
{
    await_stream_bootstrap_observed(
        future,
        cancel_token,
        session_id,
        timeout_context,
        Arc::new(InitialHttpRetryObserver::default()),
    )
    .await
}

pub(crate) async fn await_stream_bootstrap_observed<F, T>(
    future: F,
    cancel_token: &CancellationToken,
    session_id: &str,
    timeout_context: &StreamTimeoutContext,
    http_retry_observer: Arc<InitialHttpRetryObserver>,
) -> Result<T, AgentError>
where
    F: Future<Output = T>,
{
    let started_at = timeout_context
        .request_started_at
        .unwrap_or_else(Instant::now);
    let deadline = Duration::from_secs(timeout_context.policy.transport_idle_timeout_secs);
    let expires_at = started_at + deadline;
    bamboo_llm::retry::observe_initial_http_retries(http_retry_observer.clone(), async {
        tokio::select! {
            biased;
            _ = cancel_token.cancelled() => Err(AgentError::Cancelled),
            result = future => Ok(result),
            _ = async {
                tokio::time::sleep_until(expires_at).await;
                // A built-in request policy bounds each headers attempt itself.
                // Preserve cancellation, but do not cut short its configured
                // total budget or explicit continuous backoff. Providers that
                // never enter the managed send retain this outer watchdog.
                while http_retry_observer.request_policy_active() {
                    // Poll only this ephemeral phase marker. After managed
                    // send/backoff returns, a hung provider parser must still
                    // expire rather than inherit an unbounded bootstrap wait.
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            } => {
                let now = Instant::now();
                let mut context = timeout_context.clone();
                // An inner bounded request policy owns this attempt budget.
                // A shorter outer watchdog must not reset it through turn retry.
                context.turn_retry_eligible &= !http_retry_observer.request_budget_managed();
                Err(context.timeout_error_with_http_retry(
                    session_id,
                    StreamTimeoutPhase::Bootstrap,
                    deadline,
                    now.saturating_duration_since(started_at),
                    None,
                    http_retry_observer.last(),
                ))
            }
        }
    })
    .await
}

fn sanitize_identifier(value: &str) -> Option<String> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    let sanitized: String = value
        .chars()
        .take(120)
        .map(|character| match character {
            character if character.is_ascii_alphanumeric() => character,
            '-' | '_' | '.' | ':' | '/' | '@' => character,
            _ => '_',
        })
        .collect();
    (!sanitized.is_empty()).then_some(sanitized)
}

pub use bamboo_llm::types::ProviderUsageSnapshot;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VisibleMessageIdentity {
    pub message_id: String,
    pub created_at: DateTime<Utc>,
}

impl VisibleMessageIdentity {
    pub(crate) fn apply_to(
        self,
        mut message: bamboo_agent_core::Message,
    ) -> bamboo_agent_core::Message {
        message.id = self.message_id;
        message.created_at = self.created_at;
        message
    }
}

/// Publish an already consumed response through the existing visible-message
/// protocol. Final-answer checks use this after deciding which text to keep.
pub(crate) async fn publish_buffered_response(
    event_tx: &mpsc::Sender<AgentEvent>,
    identity: &VisibleMessageIdentity,
    content: &str,
    reasoning: Option<&str>,
) {
    let _ = event_tx
        .send(AgentEvent::VisibleMessageStart {
            message_id: identity.message_id.clone(),
            created_at: identity.created_at,
        })
        .await;
    if let Some(reasoning) = reasoning.filter(|text| !text.is_empty()) {
        let _ = event_tx
            .send(AgentEvent::ReasoningToken {
                content: reasoning.to_string(),
            })
            .await;
    }
    if !content.is_empty() {
        let _ = event_tx
            .send(AgentEvent::Token {
                content: content.to_string(),
            })
            .await;
    }
}

#[derive(Default)]
pub struct StreamHandlingOutput {
    pub response_id: Option<String>,
    /// Stable identity shared by the safe realtime text and persisted message.
    pub visible_message: Option<VisibleMessageIdentity>,
    pub content: String,
    pub reasoning_content: String,
    /// Provider-minted signature covering `reasoning_content`, present only
    /// when the turn's thinking arrived as exactly one signed Anthropic
    /// `thinking` block — see [`bamboo_llm::LLMChunk::ReasoningSignature`] (#520).
    pub reasoning_signature: Option<String>,
    pub token_count: usize,
    pub tool_calls: Vec<ToolCall>,
    pub output_tokens: u64,
    pub thinking_tokens: u64,
    pub cache_creation_input_tokens: u64,
    pub cache_read_input_tokens: u64,
    /// Merged authoritative provider snapshot, when at least one provider-usage
    /// chunk was observed. Repeated cumulative snapshots are idempotent, absent
    /// fields do not erase known values, and explicit zeros remain `Some(0)`.
    pub provider_usage: Option<ProviderUsageSnapshot>,
    /// Normalized non-cached ("fresh") input, disjoint from the adjacent cache
    /// counters. When a provider total is available this is derived from that
    /// total with a saturating, cache-subset policy; the raw total remains in
    /// [`Self::provider_usage`].
    pub input_tokens: u64,
    /// Validated native items awaiting atomic commit with this round's ordinary
    /// assistant message. Never exposed as streaming UI events.
    pub provider_transcript_items: Vec<bamboo_domain::ProviderTranscriptItem>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub(crate) struct PartialToolCallSnapshot {
    pub id: String,
    pub tool_type: String,
    pub name: String,
    pub arguments: String,
    pub index: Option<u32>,
}

/// Crate-private interrupted-stream payload.  Keeping this separate from the
/// public successful [`StreamHandlingOutput`] avoids a source-breaking public
/// field while retaining fragments that finalization intentionally drops or
/// normalizes.
pub(crate) struct InterruptedStreamOutput {
    pub visible_message: Option<VisibleMessageIdentity>,
    pub content: String,
    pub reasoning_content: String,
    pub partial_tool_calls: Vec<PartialToolCallSnapshot>,
    pub plain_text_only: bool,
    /// Proven while the stream error was still typed, before event delivery.
    pub private_stream_retry: Result<(), &'static str>,
    pub provider_usage: Option<ProviderUsageSnapshot>,
    pub input_tokens: u64,
    pub output_tokens: u64,
}

impl From<&bamboo_agent_core::tools::PartialToolCall> for PartialToolCallSnapshot {
    fn from(value: &bamboo_agent_core::tools::PartialToolCall) -> Self {
        Self {
            id: value.id.clone(),
            tool_type: value.tool_type.clone(),
            name: value.name.clone(),
            arguments: value.arguments.clone(),
            index: value.index,
        }
    }
}

/// A stream failure together with every semantic fragment accumulated before
/// the failure.  The agent round uses this to create a durable, explicitly
/// interrupted assistant record instead of losing already-visible output.
pub(crate) struct StreamHandlingFailure {
    pub error: AgentError,
    /// Failures are already the cold path; boxing the three-buffer snapshot
    /// keeps this error small without changing the preserved fragment data.
    pub partial_output: Box<InterruptedStreamOutput>,
}

pub async fn consume_llm_stream(
    stream: LLMStream,
    event_tx: &mpsc::Sender<AgentEvent>,
    cancel_token: &CancellationToken,
    session_id: &str,
) -> Result<StreamHandlingOutput, AgentError> {
    consume_llm_stream_with_context(
        stream,
        event_tx,
        cancel_token,
        session_id,
        &StreamTimeoutContext::default(),
    )
    .await
}

pub async fn consume_llm_stream_with_context(
    stream: LLMStream,
    event_tx: &mpsc::Sender<AgentEvent>,
    cancel_token: &CancellationToken,
    session_id: &str,
    timeout_context: &StreamTimeoutContext,
) -> Result<StreamHandlingOutput, AgentError> {
    consume::consume_llm_stream_internal(
        stream,
        Some(event_tx),
        cancel_token,
        session_id,
        timeout_context,
    )
    .await
}

pub(crate) async fn consume_llm_stream_for_round(
    stream: LLMStream,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    cancel_token: &CancellationToken,
    session_id: &str,
    timeout_context: &StreamTimeoutContext,
    update: Option<&StreamUpdateControl>,
    reads: Option<&mut crate::runtime::runner::streamed_reads::StreamReads<'_>>,
) -> Result<StreamHandlingOutput, StreamHandlingFailure> {
    consume::consume_llm_stream_internal_with_partial(
        stream,
        event_tx,
        cancel_token,
        session_id,
        timeout_context,
        update,
        reads,
    )
    .await
}

pub async fn consume_llm_stream_silent(
    stream: LLMStream,
    cancel_token: &CancellationToken,
    session_id: &str,
) -> Result<StreamHandlingOutput, AgentError> {
    consume_llm_stream_silent_with_context(
        stream,
        cancel_token,
        session_id,
        &StreamTimeoutContext::default(),
    )
    .await
}

pub async fn consume_llm_stream_silent_with_context(
    stream: LLMStream,
    cancel_token: &CancellationToken,
    session_id: &str,
    timeout_context: &StreamTimeoutContext,
) -> Result<StreamHandlingOutput, AgentError> {
    consume::consume_llm_stream_internal(stream, None, cancel_token, session_id, timeout_context)
        .await
}

pub(crate) async fn consume_llm_stream_silent_with_context_and_partial(
    stream: LLMStream,
    cancel_token: &CancellationToken,
    session_id: &str,
    timeout_context: &StreamTimeoutContext,
) -> Result<StreamHandlingOutput, StreamHandlingFailure> {
    consume::consume_llm_stream_internal_with_partial(
        stream,
        None,
        cancel_token,
        session_id,
        timeout_context,
        None,
        None,
    )
    .await
}

#[cfg(test)]
mod tests;
