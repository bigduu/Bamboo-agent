//! LLM provider trait and types
//!
//! This module defines the interface for LLM (Large Language Model) providers,
//! enabling support for multiple LLM backends through a common trait.

use crate::prompt_ir::PromptIR;
use crate::types::{LLMChunk, ProviderUsageReplacement, ProviderUsageSnapshot};
use async_trait::async_trait;
use bamboo_domain::ToolSchema;
use bamboo_domain::{CapabilityLoadingMode, ReasoningEffort};
use bamboo_domain::{Message, ModelContextResetReason, ProviderProtocol};
use futures::Stream;
use serde::Serialize;

mod chat_input;
mod prompt_lines;
pub use chat_input::ChatInput;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use thiserror::Error;

/// Observes the concrete provider selected for one scoped main dispatch.
/// Observation does not authorize the provider or prove a managed origin.
#[doc(hidden)]
pub type MainDispatchObserver = Arc<dyn Fn(Arc<dyn LLMProvider>) + Send + Sync>;

tokio::task_local! {
    static MAIN_DISPATCH_OBSERVER: MainDispatchObserver;
}

/// Scope one actual main dispatch attempt. The observer is not inherited by
/// spawned tasks; a Host caller must reject a missing receipt rather than
/// inferring an unmanaged route. Nested scopes restore their outer observer.
#[doc(hidden)]
pub async fn scope_main_dispatch<F: Future>(
    observer: MainDispatchObserver,
    future: F,
) -> F::Output {
    MAIN_DISPATCH_OBSERVER.scope(observer, future).await
}

/// Report the exact Arc selected by a forwarding boundary. Returns false if
/// no observer was scoped in the current task; ordinary SDK calls keep their
/// existing behavior and the Host owns the missing-receipt failure policy.
#[doc(hidden)]
pub fn observe_main_dispatch(selected: Arc<dyn LLMProvider>) -> bool {
    MAIN_DISPATCH_OBSERVER
        .try_with(|observer| observer(selected))
        .is_ok()
}

/// Allocation identity for pairing delayed requests. Dynamic credentials
/// inside an existing provider remain the provider owner’s responsibility.
#[doc(hidden)]
#[derive(Clone)]
pub enum QueuedRouteIdentity {
    Stable(Arc<dyn LLMProvider>),
    Unmanaged,
}

/// Errors that can occur when working with LLM providers
#[derive(Error, Debug)]
pub enum LLMError {
    /// HTTP request/response errors
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),

    /// JSON serialization/deserialization errors
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    /// Streaming response errors
    #[error("Stream error: {0}")]
    Stream(String),

    /// LLM API errors (rate limits, invalid requests, etc.)
    #[error("API error: {0}")]
    Api(String),

    /// Authentication/authorization errors
    #[error("Authentication error: {0}")]
    Auth(String),

    /// The provider already applied its bounded request policy. Callers must
    /// retain this terminal boundary instead of retrying the entire agent turn.
    #[error("{0}")]
    RequestFailed(String),

    /// A model catalog request failed with a client-safe category.
    #[error(transparent)]
    ModelDiscovery(#[from] ModelDiscoveryError),

    /// Protocol conversion errors
    #[error("Protocol conversion error: {0}")]
    Protocol(#[from] crate::protocol::ProtocolError),
}

/// Stable failures from discovering provider model metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ModelDiscoveryError {
    #[error("The provider rejected authentication for model discovery")]
    Authentication,
    #[error("The provider model catalog endpoint is unavailable")]
    Endpoint,
    #[error("Model discovery could not reach the provider or timed out")]
    Network,
    #[error("The provider returned an invalid model catalog")]
    InvalidResponse,
    #[error("Provider not found")]
    ProviderNotFound,
    #[error("Provider model discovery failed")]
    Unknown,
}

impl ModelDiscoveryError {
    /// A safe code for callers of the provider catalog API.
    pub fn code(self) -> &'static str {
        match self {
            Self::Authentication => "model_discovery_authentication",
            Self::Endpoint => "model_discovery_endpoint",
            Self::Network => "model_discovery_network",
            Self::InvalidResponse => "model_discovery_invalid_response",
            Self::ProviderNotFound | Self::Unknown => "model_discovery_unknown",
        }
    }

    pub(crate) fn from_status(status: reqwest::StatusCode) -> Self {
        use reqwest::StatusCode;

        match status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Self::Authentication,
            StatusCode::NOT_FOUND
            | StatusCode::METHOD_NOT_ALLOWED
            | StatusCode::NOT_IMPLEMENTED => Self::Endpoint,
            StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => Self::Network,
            _ => Self::Unknown,
        }
    }

    pub(crate) fn from_http_error(error: &reqwest::Error) -> Self {
        if let Some(status) = error.status() {
            return Self::from_status(status);
        }
        if error.is_timeout() || error.is_connect() || error.is_request() || error.is_body() {
            Self::Network
        } else {
            Self::Unknown
        }
    }

    pub(crate) fn from_provider_error(error: &LLMError) -> Self {
        match error {
            LLMError::ModelDiscovery(error) => *error,
            LLMError::Http(error) => Self::from_http_error(error),
            LLMError::Auth(_) => Self::Authentication,
            _ => Self::Unknown,
        }
    }
}

/// Convenient result type for LLM operations
pub type Result<T> = std::result::Result<T, LLMError>;

/// Type alias for boxed streaming LLM responses
pub type LLMStream = Pin<Box<dyn Stream<Item = Result<LLMChunk>> + Send>>;

/// Why one compact tool-schema segment is visible at its model position.
///
/// The footprint deliberately describes already-lowered JSON rather than
/// estimating tokens in the provider crate. Adjacent top-level definitions are
/// one segment; provider-inlined definitions later in history are separate
/// segments because prompt text lies between those positions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderVisibleToolSegmentKind {
    /// Complete definitions visible in the request's initial tools position.
    InitialFullDefinition,
    /// Name and description retained for one or more OpenAI hosted-search
    /// functions while their parameter schemas remain deferred.
    InitialDeferredDescriptor,
    /// A complete Anthropic definition expanded at a validated tool reference.
    AnthropicToolReferenceExpansion,
    /// Empty marker following an initial search-enabled definition array. Later
    /// definitions are bound by the provider or by transcript items rather than
    /// duplicated at the initial position.
    ProviderLateBound,
}

/// One compact serialized provider-visible schema position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderVisibleToolSegment {
    pub kind: ProviderVisibleToolSegmentKind,
    pub serialized: String,
}

impl ProviderVisibleToolSegment {
    pub(crate) fn from_serializable<T: Serialize + ?Sized>(
        kind: ProviderVisibleToolSegmentKind,
        value: &T,
    ) -> Result<Self> {
        Ok(Self {
            kind,
            serialized: serde_json::to_string(value)?,
        })
    }

    pub(crate) fn empty_marker(kind: ProviderVisibleToolSegmentKind) -> Self {
        Self {
            kind,
            serialized: String::new(),
        }
    }
}

/// Ordered tool-schema material visible to a provider model for one request.
///
/// [`ProviderVisibleToolSegmentKind::ProviderLateBound`] explicitly marks
/// provider-selected schema material that cannot be known before dispatch. It
/// is not included in the known local token estimate; provider-reported usage
/// remains authoritative after the response.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProviderVisibleToolFootprint {
    pub segments: Vec<ProviderVisibleToolSegment>,
}

/// Metadata for a provider model returned by `list_model_info`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderModelInfo {
    /// Model identifier.
    pub id: String,
    /// Joint input/output window, when explicitly reported.
    pub max_context_tokens: Option<u32>,
    /// Maximum input tokens, when independently reported.
    pub max_input_tokens: Option<u32>,
    /// Maximum output/completion tokens when known.
    pub max_output_tokens: Option<u32>,
}

impl ProviderModelInfo {
    /// Create metadata with only model id (no token limits).
    pub fn from_id(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            max_context_tokens: None,
            max_input_tokens: None,
            max_output_tokens: None,
        }
    }
}

/// Optional request-time controls for provider calls.
#[derive(Debug, Clone, Default)]
pub struct ResponsesRequestOptions {
    /// Optional top-level instructions for Responses API requests.
    pub instructions: Option<String>,
    /// Optional message list to serialize into the Responses API `input` array.
    ///
    /// When omitted, providers fall back to the generic `messages` slice passed
    /// to `chat_stream_with_options`. This lets the engine provide a
    /// Responses-specific input view (for example, without a duplicated stable
    /// system message) while preserving backward compatibility for non-Responses
    /// callers and providers.
    pub input_messages: Option<Vec<Message>>,
    /// Validated provider-native Responses items, grouped by the ordinary
    /// assistant message they replace. Internal only; the OpenAI adapter lowers
    /// these at their anchored `input` position.
    pub provider_transcript_groups: Vec<bamboo_domain::ProviderTranscriptGroup>,
    /// Optional reasoning summary control for Responses API requests
    /// (e.g. "auto", "concise", "detailed").
    pub reasoning_summary: Option<String>,
    /// Optional include list for Responses API requests.
    pub include: Option<Vec<String>>,
    /// Whether Responses API should store the response server-side.
    pub store: Option<bool>,
    /// Optional continuation handle for stateful Responses API turns.
    pub previous_response_id: Option<String>,
    /// Optional truncation mode for Responses API requests
    /// (e.g. "auto", "disabled").
    pub truncation: Option<String>,
    /// Optional text verbosity for Responses API requests
    /// (e.g. "low", "medium", "high").
    pub text_verbosity: Option<String>,
    /// Stable affinity key for OpenAI prompt caching. Callers should provide a
    /// privacy-preserving value. The agent loop supplies a domain-separated hash,
    /// never its raw session identity, through this generic request DTO.
    pub prompt_cache_key: Option<String>,
    /// OpenAI request-wide cache policy (currently `mode` and optional `ttl`).
    /// Kept as JSON so newly added official policy keys survive proxying.
    pub prompt_cache_options: Option<serde_json::Value>,
    /// Original Responses `input` retained by the compatibility endpoint when
    /// it contains caller-authored explicit cache breakpoints.
    ///
    /// The OpenAI Responses adapter may use this instead of the provider-neutral
    /// message rendering so supported `input_text`, `input_image`, and
    /// `input_file` markers survive byte-for-byte. Agent/runtime calls leave it
    /// unset.
    pub raw_input_with_cache_breakpoints: Option<serde_json::Value>,
    /// Internal model-context prefix epoch used only for safe wire-shape
    /// diagnostics. It is never serialized into the upstream request.
    pub prefix_epoch: Option<u64>,
    /// Internal, secret-free reset reason paired with `prefix_epoch`.
    pub prefix_reset_reason: Option<ModelContextResetReason>,
    /// Retain raw Responses protocol events alongside provider-neutral chunks.
    ///
    /// This is an internal compatibility-endpoint control, not an upstream
    /// request field. Agent/runtime calls leave it disabled to avoid cloning
    /// every SSE payload when only normalized chunks are needed.
    pub retain_protocol_events: bool,
}

/// Request-scoped, payload-free completion diagnostics. Provider strings are
/// untrusted: only recognized reason codes are retained, never arbitrary text.
#[derive(Debug, Clone, Default)]
pub struct CompletionDiagnostics {
    pub(crate) masking_conversation: Option<crate::masking::Conversation>,
    state: Arc<Mutex<CompletionDiagnosticState>>,
    agent_round: bool,
    recovery: Option<OutputLimitRecovery>,
    model_window_limit: Option<u32>,
    provider_default_output: bool,
    tools_disabled: bool,
    observe_private_retry: bool,
    measure_chat_input: bool,
    prompt_lines: Option<Arc<prompt_lines::PromptLines>>,
    single_answer: bool,
}

pub const OUTPUT_LIMIT_CONVERGENCE_HINT: &str =
    "Bamboo runtime recovery: use the work already completed. Keep this step small. \
     If you can answer now, give the concise answer. If more work is needed, make only the \
     single next useful tool call. Otherwise, report confirmed progress and what remains.";
pub const REASONING_REPETITION_FINISH_REASON: &str = "reasoning_repetition";

/// An attempt authorized by a completed request's wire controls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputLimitRecovery {
    controls: OutputLimitRecoveryControls,
    step: OutputLimitStep,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutputLimitStep {
    LowerEffort,
    RetryTruncatedClientTool,
    Converge,
    Split { lower_effort: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OutputLimitRecoveryControls {
    pub(crate) endpoint: &'static str,
    pub(crate) lowerable_effort: Option<ReasoningEffort>,
    pub(crate) output_limit: Option<u64>,
    pub(crate) allows_convergence: bool,
    pub(crate) compatible_messages: bool,
}

impl OutputLimitRecovery {
    pub fn is_convergence(self) -> bool {
        self.step == OutputLimitStep::Converge
    }

    pub fn is_truncated_client_tool_retry(self) -> bool {
        self.step == OutputLimitStep::RetryTruncatedClientTool
    }

    pub fn output_limit(self) -> Option<u64> {
        self.controls.output_limit
    }

    pub fn tighten_output_limit(mut self, limit: u32) -> Self {
        self.controls.output_limit = self
            .controls
            .output_limit
            .map(|cap| cap.min(u64::from(limit)));
        self
    }

    pub fn allows_task_split(self) -> bool {
        self.controls.allows_convergence
    }

    pub fn prefers_task_split(self) -> bool {
        self.controls.compatible_messages && self.allows_task_split()
    }

    pub fn for_task_split(self) -> Self {
        Self {
            step: OutputLimitStep::Split {
                lower_effort: self.is_convergence() && !self.controls.compatible_messages,
            },
            ..self
        }
    }

    fn lowers_effort(self) -> bool {
        self.controls
            .lowerable_effort
            .is_some_and(|effort| effort != ReasoningEffort::Low)
            && !matches!(
                self.step,
                OutputLimitStep::Split {
                    lower_effort: false
                }
            )
    }
}

#[derive(Debug, Default)]
struct CompletionDiagnosticState {
    transport_started: bool,
    privacy_held: bool,
    chat_input: Option<ChatInput>,
    gemini_decode_counts: Option<(u64, u64)>,
    finish_reason: Option<&'static str>,
    messages_stopped: bool,
    provider_tool_seen: bool,
    chat_retry_block: Option<&'static str>,
    invalid_single_answer: bool,
    first_answer_index: Option<u64>,
    first_answer_identity: Option<String>,
    first_answer_part: Option<u64>,
    responses_incomplete_with_client_items_only: bool,
    response_progress_seen: bool,
    repeated_reasoning_tokens: u64,
    pending_usage: Option<(ProviderProtocol, ProviderUsageReplacement)>,
    observed_provider_usage: Option<ProviderUsageSnapshot>,
    compatible_messages: bool,
    endpoint: Option<&'static str>,
    changed_protocol: bool,
    output_limit: Option<u64>,
    recovery: Option<OutputLimitRecovery>,
}

impl CompletionDiagnosticState {
    // These fields accompany several gateway envelopes. They never authorize
    // a retry on their own. The stream consumer must independently identify
    // an exact disconnect before any answer or tool dispatch.
    fn transport_cause(field: &serde_json::Value) -> bool {
        field.is_null()
            || matches!(field.as_u64(), Some(500 | 502 | 503 | 504))
            || matches!(
                field.as_str(),
                Some(
                    "" | "server_error"
                        | "stream_error"
                        | "connection_error"
                        | "unexpected_eof"
                        | "connection_reset"
                        | "upstream_error"
                        | "api_error"
                        | "gateway_error"
                        | "bad_gateway"
                        | "500"
                        | "502"
                        | "503"
                        | "504"
                )
            )
    }

    // The request already restricts tools to client functions. Only accept
    // their indexed Chat deltas, including argument fragments without a type.
    fn client_function_delta(call: &serde_json::Value) -> bool {
        call["index"].as_u64().is_some()
            && (call["type"].is_null() || call["type"] == "function")
            && call["function"].as_object().is_some_and(|function| {
                function.iter().all(|(key, value)| {
                    matches!(key.as_str(), "name" | "arguments")
                        && (value.is_null() || value.is_string())
                })
            })
            && call.as_object().is_some_and(|fields| {
                fields
                    .keys()
                    .all(|key| matches!(key.as_str(), "index" | "id" | "type" | "function"))
            })
    }

    // Inspect the raw frame before normalization can discard a second
    // choice, a legacy call, a typed rejection or provider-side progress.
    // Persist only a constant reason, never gateway-supplied field values.
    fn chat_frame_block(value: &serde_json::Value) -> Option<&'static str> {
        let error = &value["error"];
        if !error.is_null() {
            if !error.is_object()
                || !Self::transport_cause(&error["type"])
                || !(value["type"] == "error" || Self::transport_cause(&value["type"]))
            {
                return Some("error_type");
            }
            for (key, reason) in [
                ("code", "error_code"),
                ("status", "error_status"),
                ("status_code", "error_status"),
            ] {
                if !Self::transport_cause(&error[key]) || !Self::transport_cause(&value[key]) {
                    return Some(reason);
                }
            }
            if !error["param"].is_null() {
                return Some("error_param");
            }
        }
        let Some(choices) = value.get("choices") else {
            return error.is_null().then_some("unknown_frame");
        };
        let Some(choices) = choices.as_array() else {
            return Some("invalid_choices");
        };
        let choice = choices.first()?;
        if choices.len() != 1 || (!choice["index"].is_null() && choice["index"] != 0) {
            return Some("multiple_choices");
        }
        if !choice["message"].is_null() || !choice["text"].is_null() {
            return Some("message");
        }
        let Some(delta) = choice["delta"].as_object() else {
            return Some("invalid_delta");
        };
        for (field, data) in delta {
            if data.is_null() {
                continue;
            }
            match field.as_str() {
                "role" if data == "assistant" || data == "" => {}
                "reasoning_content" | "reasoning" if data.is_string() => {}
                "content" if data == "" => {}
                "tool_calls"
                    if data
                        .as_array()
                        .is_some_and(|calls| calls.iter().all(Self::client_function_delta)) => {}
                "content" => return Some("answer"),
                "tool_calls" | "function_call" => return Some("tool_delta"),
                _ => return Some("unknown_delta"),
            }
        }
        None
    }

    fn observe_answer_location(
        &mut self,
        index: Option<u64>,
        identity: Option<&str>,
        part: Option<u64>,
    ) {
        if let Some(index) = index {
            self.invalid_single_answer |= *self.first_answer_index.get_or_insert(index) != index;
        }
        if let Some(id) = identity.filter(|id| !id.is_empty()) {
            let identity = crate::providers::common::log_identity(id);
            let first = self
                .first_answer_identity
                .get_or_insert_with(|| identity.clone());
            self.invalid_single_answer |= *first != identity;
        }
        if let Some(part) = part {
            self.invalid_single_answer |= *self.first_answer_part.get_or_insert(part) != part;
        }
    }
}

tokio::task_local! {
    static COMPLETION_DIAGNOSTICS: CompletionDiagnostics;
}

/// Scope diagnostics to the inline construction of one provider stream.
/// Built-in adapters capture this handle in their stream parser. Diagnostics
/// and usage counters belong to this request alone.
pub async fn scope_completion_diagnostics<F: Future>(
    diagnostics: CompletionDiagnostics,
    future: F,
) -> F::Output {
    COMPLETION_DIAGNOSTICS.scope(diagnostics, future).await
}

pub(crate) fn current_completion_diagnostics() -> Option<CompletionDiagnostics> {
    COMPLETION_DIAGNOSTICS.try_with(Clone::clone).ok()
}

const MISSING_MESSAGES_OUTPUT_LIMIT: &str = "Messages requires max_tokens. Configure max_output_tokens for the selected model or use a route that reports it.";

impl LLMError {
    /// Identify the local Messages limit check while preserving the terminal
    /// request failure contract for callers of the provider.
    pub fn is_missing_messages_output_limit(&self) -> bool {
        matches!(self, Self::RequestFailed(reason) if reason == MISSING_MESSAGES_OUTPUT_LIMIT)
    }
}

// Messages has no wire representation for "use the provider default".
// Keep this per-request allowance out of model metadata and Work accounting.
const MESSAGES_CHAT_DEFAULT_TOKENS: u32 = 65_536;

/// Resolve the required Messages field and fit it to the known window.
pub(crate) async fn required_messages_output_limit(
    provider: &dyn LLMProvider,
    model: &str,
    explicit: Option<u32>,
) -> Result<u32> {
    let diagnostics = current_completion_diagnostics();
    let window = diagnostics
        .as_ref()
        .and_then(CompletionDiagnostics::model_window_limit);
    let reported = if explicit.is_none() && !crate::retry::work_request_budget_active() {
        provider
            .model_info_for_request(model)
            .await
            .ok()
            .flatten()
            .and_then(|info| info.max_output_tokens)
    } else {
        None
    };
    let output_limit = explicit
        .or(reported)
        .or_else(|| {
            diagnostics
                .is_some_and(|d| d.allows_provider_default_output())
                .then_some(MESSAGES_CHAT_DEFAULT_TOKENS)
        })
        .ok_or_else(|| LLMError::RequestFailed(MISSING_MESSAGES_OUTPUT_LIMIT.into()))?;
    Ok(window.map_or(output_limit, |room| output_limit.min(room)))
}

/// Whether the protocol explicitly reported exhaustion of the output allowance.
/// A token count alone cannot distinguish a complete reply from a partial one.
pub fn is_output_token_limit(finish_reason: &str) -> bool {
    matches!(
        finish_reason,
        "max_tokens" | "length" | "MAX_TOKENS" | "max_output_tokens"
    )
}

impl CompletionDiagnostics {
    /// An observed transport attempt takes precedence over a later local hold.
    /// A provider without managed transport evidence remains unknown.
    pub fn transport_attempted(&self) -> Option<bool> {
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        if state.transport_started {
            Some(true)
        } else if state.privacy_held {
            Some(false)
        } else {
            None
        }
    }

    pub(crate) fn mark_transport_started(&self) {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .transport_started = true;
    }

    pub(crate) fn mark_privacy_held(&self) {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .privacy_held = true;
    }

    pub(crate) fn for_single_answer() -> Self {
        Self {
            single_answer: true,
            ..Self::default()
        }
    }

    pub(crate) fn invalid_single_answer(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .invalid_single_answer
    }

    pub(crate) fn observes_single_answer(&self) -> bool {
        self.single_answer
    }

    pub fn for_agent_round(recovery: Option<OutputLimitRecovery>) -> Self {
        Self {
            agent_round: true,
            recovery,
            ..Self::default()
        }
    }

    /// Bind placeholders to the authorized engine session, including its
    /// creation time so a recreated session cannot recover an earlier scope.
    pub fn with_masking_conversation(mut self, session: &bamboo_domain::Session) -> Self {
        self.masking_conversation = Some(crate::masking::Conversation::new(session));
        self
    }

    pub fn with_model_window_limit(mut self, limit: Option<u32>) -> Self {
        self.model_window_limit = limit;
        self
    }

    pub fn with_provider_default_output(mut self, enabled: bool) -> Self {
        self.provider_default_output = enabled;
        self
    }

    pub fn with_tools_disabled(mut self, disabled: bool) -> Self {
        self.tools_disabled = disabled;
        self
    }

    pub fn with_private_stream_retry(mut self, enabled: bool) -> Self {
        self.observe_private_retry = self.agent_round && enabled;
        self
    }

    pub(crate) fn tools_disabled(&self) -> bool {
        self.tools_disabled
    }

    pub(crate) fn allows_provider_default_output(&self) -> bool {
        self.provider_default_output && !crate::retry::work_request_budget_active()
    }

    pub(crate) fn model_window_limit(&self) -> Option<u32> {
        self.model_window_limit
    }

    pub(crate) fn is_agent_round(&self) -> bool {
        self.agent_round
    }

    pub(crate) fn is_output_limit_recovery(&self) -> bool {
        self.recovery.is_some()
    }

    pub(crate) fn is_task_split(&self) -> bool {
        self.recovery
            .is_some_and(|retry| matches!(retry.step, OutputLimitStep::Split { .. }))
    }

    pub(crate) fn mark_compatible_messages(&self) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .compatible_messages = true;
    }

    pub fn is_compatible_messages(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .compatible_messages
    }

    pub fn try_stop_for_reasoning_repetition(&self, estimated_tokens: u64) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.finish_reason.is_some()
            || state.messages_stopped
            || state.response_progress_seen
            || state.provider_tool_seen
        {
            return false;
        }
        state.finish_reason = Some(REASONING_REPETITION_FINISH_REASON);
        state.repeated_reasoning_tokens = estimated_tokens;
        true
    }

    pub fn repeated_reasoning_tokens(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .repeated_reasoning_tokens
    }

    pub(crate) fn record_response_progress(&self) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .response_progress_seen = true;
    }

    pub(crate) fn record_pending_usage(
        &self,
        protocol: ProviderProtocol,
        usage: ProviderUsageReplacement,
    ) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state.pending_usage = Some((protocol, usage));
        state.observed_provider_usage = Some(usage.into());
    }

    /// Counters already reported on this Messages response before cancellation.
    pub fn pending_messages_usage(&self) -> Option<ProviderUsageReplacement> {
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let (protocol, usage) = state.pending_usage?;
        (protocol == ProviderProtocol::AnthropicMessages2023_06_01).then_some(usage)
    }

    /// Current numeric evidence parsed by this dispatch's adapter. The
    /// stream can end locally before delivering every chunk from a frame.
    pub fn observed_provider_usage(&self) -> Option<ProviderUsageSnapshot> {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .observed_provider_usage
    }

    pub(crate) fn observe_provider_usage_frame(&self, chunks: &[LLMChunk]) {
        let mut state = None;
        for chunk in chunks {
            let (snapshot, replaces_snapshot) = match *chunk {
                LLMChunk::ProviderUsageReplace(usage) => (usage.into(), true),
                LLMChunk::ProviderUsage {
                    input_tokens,
                    output_tokens,
                    total_tokens,
                    reasoning_tokens,
                    cache_creation_input_tokens,
                    cache_read_input_tokens,
                    cache_write_input_tokens,
                } => (
                    ProviderUsageSnapshot {
                        input_tokens,
                        output_tokens,
                        total_tokens,
                        reasoning_tokens,
                        cache_creation_input_tokens,
                        cache_read_input_tokens,
                        cache_write_input_tokens,
                    },
                    false,
                ),
                _ => continue,
            };
            let state = state.get_or_insert_with(|| {
                self.state.lock().unwrap_or_else(|error| error.into_inner())
            });
            if replaces_snapshot {
                state.observed_provider_usage = Some(snapshot);
            } else {
                state
                    .observed_provider_usage
                    .get_or_insert_default()
                    .merge_reported(snapshot);
            }
        }
    }

    pub fn take_pending_usage(&self) -> Option<LLMChunk> {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .pending_usage
            .take()
            .and_then(|(_, usage)| usage.legacy_chunk())
    }

    pub(crate) fn record_messages_stop(&self) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .messages_stopped = true;
    }

    pub(crate) fn record_provider_tool(&self) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .provider_tool_seen = true;
    }

    pub fn saw_provider_tool(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .provider_tool_seen
    }

    /// Only unfinished Chat with no answer or provider-side action is
    /// eligible. This does not grant a physical resend.
    pub fn allows_private_stream_retry(&self) -> bool {
        self.private_stream_retry_block().is_none()
    }

    /// Payload-free first barrier observed by the protocol adapter.
    pub fn private_stream_retry_block(&self) -> Option<&'static str> {
        if !self.observe_private_retry {
            return Some("scope");
        }
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.endpoint
            != Some(crate::providers::common::request_overrides::ENDPOINT_CHAT_COMPLETIONS)
            || state.changed_protocol
        {
            Some("protocol")
        } else if state.provider_tool_seen {
            Some("provider_tool")
        } else if state.finish_reason.is_some() {
            Some("terminal")
        } else {
            state.chat_retry_block
        }
    }

    /// Gemini's legacy usage chunks report candidates and thoughts separately.
    pub fn legacy_counts_reasoning_separately(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .endpoint
            == Some(crate::providers::common::request_overrides::ENDPOINT_STREAM_GENERATE_CONTENT)
    }

    /// A recovery step needs a confirmed successful protocol boundary.
    pub fn has_recovery_completion(&self) -> bool {
        use crate::providers::common::request_overrides::{
            ENDPOINT_CHAT_COMPLETIONS, ENDPOINT_MESSAGES, ENDPOINT_RESPONSES,
            ENDPOINT_STREAM_GENERATE_CONTENT,
        };
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        !state.provider_tool_seen
            && match (state.endpoint, state.finish_reason) {
                (Some(ENDPOINT_MESSAGES), Some("end_turn" | "tool_use" | "stop_sequence")) => {
                    state.messages_stopped
                }
                (
                    Some(ENDPOINT_CHAT_COMPLETIONS),
                    Some("stop" | "tool_calls" | "function_call"),
                )
                | (Some(ENDPOINT_RESPONSES), Some("completed"))
                | (Some(ENDPOINT_STREAM_GENERATE_CONTENT), Some("STOP")) => true,
                _ => false,
            }
    }

    pub fn output_limit(&self) -> Option<u64> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .output_limit
    }

    pub fn output_limit_recovery(&self) -> Option<OutputLimitRecovery> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .recovery
    }

    /// Authorize one lower-effort retry of an incomplete Responses client tool
    /// call. The caller confirms that the tool arguments were truncated.
    pub fn truncated_responses_client_tool_retry(&self) -> Option<OutputLimitRecovery> {
        use crate::providers::common::request_overrides::ENDPOINT_RESPONSES;

        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state
            .recovery
            .filter(|retry| {
                retry.step == OutputLimitStep::LowerEffort
                    && state.endpoint == Some(ENDPOINT_RESPONSES)
                    && state.finish_reason == Some("max_output_tokens")
                    && state.responses_incomplete_with_client_items_only
                    && !state.provider_tool_seen
            })
            .map(|retry| OutputLimitRecovery {
                step: OutputLimitStep::RetryTruncatedClientTool,
                ..retry
            })
    }

    pub(crate) fn observe_agent_round_request(
        &self,
        endpoint: &'static str,
        output_limit: Option<u64>,
        candidate: Option<OutputLimitRecoveryControls>,
        single_client_chat: bool,
    ) -> Result<bool> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if self.is_output_limit_recovery() && state.endpoint.is_some() {
            return Err(LLMError::RequestFailed(
                "output-limit recovery permits one provider send per request".into(),
            ));
        }
        state.output_limit = output_limit;
        if !single_client_chat {
            state.chat_retry_block.get_or_insert("request_shape");
        }
        state.changed_protocol |= state.endpoint.is_some_and(|previous| previous != endpoint);
        state.endpoint = Some(endpoint);
        if let Some(expected) = self.recovery {
            if candidate != Some(expected.controls) || state.changed_protocol {
                return Err(LLMError::RequestFailed(
                    "Output-limit recovery no longer matches the original request controls".into(),
                ));
            }
            state.recovery = (expected.step == OutputLimitStep::LowerEffort
                && expected.controls.allows_convergence)
                .then_some(OutputLimitRecovery {
                    step: OutputLimitStep::Converge,
                    ..expected
                });
            return Ok(expected.lowers_effort());
        }
        if !state.changed_protocol {
            state.recovery = candidate.and_then(|controls| {
                let step = if controls
                    .lowerable_effort
                    .is_none_or(|effort| effort == ReasoningEffort::Low)
                {
                    OutputLimitStep::Converge
                } else {
                    OutputLimitStep::LowerEffort
                };
                (step != OutputLimitStep::Converge || controls.allows_convergence)
                    .then_some(OutputLimitRecovery { controls, step })
            });
        } else {
            state.recovery = None;
        }
        Ok(false)
    }

    /// The normalized completion reason, or `unavailable` if none was observed.
    pub fn finish_reason(&self) -> &'static str {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .finish_reason
            .unwrap_or("unavailable")
    }

    /// Observe a protocol event without retaining its payload.
    pub fn observe_event(&self, event: &str, value: &serde_json::Value) {
        if self.allows_private_stream_retry() {
            if let Some(reason) = CompletionDiagnosticState::chat_frame_block(value) {
                self.state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .chat_retry_block
                    .get_or_insert(reason);
            }
        }
        let event = value
            .get("type")
            .and_then(serde_json::Value::as_str)
            .unwrap_or(event);
        if self.single_answer {
            self.observe_single_answer(event, value);
        }
        // Responses can announce a tool before producing a normalized call
        // or transcript item. Its pending work takes priority over a cutoff
        // even if the next frame contains only reasoning.
        if matches!(
            event,
            "response.output_item.added" | "response.output_item.done"
        ) {
            if let Some(kind) = value
                .pointer("/item/type")
                .and_then(serde_json::Value::as_str)
                .filter(|kind| kind.ends_with("_call"))
            {
                self.record_response_progress();
                if kind != "function_call"
                    && value
                        .pointer("/item/execution")
                        .and_then(serde_json::Value::as_str)
                        != Some("client")
                {
                    self.record_provider_tool();
                }
            }
        }
        let reason = [
            "/choices/0/finish_reason",
            "/delta/stop_reason",
            "/candidates/0/finishReason",
            "/promptFeedback/blockReason",
            "/response/incomplete_details/reason",
            "/incomplete_details/reason",
        ]
        .into_iter()
        .find_map(|path| {
            value
                .pointer(path)
                .and_then(serde_json::Value::as_str)
                .filter(|reason| !reason.is_empty())
        })
        .or_else(|| (event == "response.completed").then_some("completed"));
        if let Some(reason) = reason {
            let safe = match reason {
                "stop" => "stop",
                "length" => "length",
                "content_filter" => "content_filter",
                "tool_calls" => "tool_calls",
                "function_call" => "function_call",
                "end_turn" => "end_turn",
                "max_tokens" => "max_tokens",
                "stop_sequence" => "stop_sequence",
                "tool_use" => "tool_use",
                "pause_turn" => "pause_turn",
                "refusal" => "refusal",
                "model_context_window_exceeded" => "model_context_window_exceeded",
                "STOP" => "STOP",
                "MAX_TOKENS" => "MAX_TOKENS",
                "SAFETY" => "SAFETY",
                "RECITATION" => "RECITATION",
                "LANGUAGE" => "LANGUAGE",
                "OTHER" => "OTHER",
                "BLOCKLIST" => "BLOCKLIST",
                "PROHIBITED_CONTENT" => "PROHIBITED_CONTENT",
                "SPII" => "SPII",
                "MALFORMED_FUNCTION_CALL" => "MALFORMED_FUNCTION_CALL",
                "IMAGE_SAFETY" => "IMAGE_SAFETY",
                "UNEXPECTED_TOOL_CALL" => "UNEXPECTED_TOOL_CALL",
                "max_output_tokens" => "max_output_tokens",
                "completed" => "completed",
                _ => "other",
            };
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.finish_reason = Some(safe);
            if safe == "max_output_tokens" {
                let response = value.get("response").unwrap_or(value);
                let status = response.get("status").and_then(serde_json::Value::as_str);
                // Terminal snapshots can include outputs with no preceding item event.
                state.responses_incomplete_with_client_items_only = matches!(
                    (event, status),
                    ("response.incomplete", None | Some("incomplete"))
                        | ("response.completed", Some("incomplete"))
                ) && response
                    .get("output")
                    .or_else(|| value.get("output"))
                    .is_none_or(|output| {
                        output.as_array().is_some_and(|items| {
                            items.iter().all(|item| {
                                matches!(
                                    item.get("type").and_then(serde_json::Value::as_str),
                                    Some("message" | "reasoning" | "function_call")
                                )
                            })
                        })
                    });
            }
        }
    }

    // Preserve native output boundaries before adapters select or merge text.
    fn observe_single_answer(&self, event: &str, value: &serde_json::Value) {
        use serde_json::Value;

        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        if state.invalid_single_answer {
            return;
        }
        let competing_choice = ["choices", "candidates"]
            .into_iter()
            .filter_map(|field| value.get(field).and_then(Value::as_array))
            .any(|choices| {
                choices.len() > 1
                    || choices.first().is_some_and(|choice| {
                        choice["index"].as_i64().is_some_and(|index| index != 0)
                    })
            });
        let invalid_chat_delta = value.pointer("/choices/0/delta").is_some_and(|delta| {
            !delta["function_call"].is_null()
                || delta["refusal"]
                    .as_str()
                    .is_some_and(|text| !text.is_empty())
        });
        let invalid_gemini_parts = value
            .pointer("/candidates/0/content/parts")
            .and_then(Value::as_array)
            .is_some_and(|parts| {
                let tool_fields = [
                    "functionCall",
                    "functionResponse",
                    "executableCode",
                    "codeExecutionResult",
                ];
                parts
                    .iter()
                    .any(|part| tool_fields.iter().any(|key| part.get(*key).is_some()))
                    || parts
                        .iter()
                        .filter(|part| {
                            part["text"].as_str().is_some_and(|text| !text.is_empty())
                                && part["thought"] != true
                                && part.get("thinking").is_none()
                        })
                        .nth(1)
                        .is_some()
            });
        let is_tool = |item: &Value| {
            item["type"].as_str().is_some_and(|kind| {
                kind.ends_with("_call")
                    || kind.ends_with("_call_output")
                    || kind.starts_with("mcp_")
            })
        };
        let invalid_message = |item: &Value| {
            item["content"].as_array().is_some_and(|parts| {
                parts.iter().any(|part| part["type"] == "refusal")
                    || parts
                        .iter()
                        .filter(|part| part["type"] == "output_text")
                        .nth(1)
                        .is_some()
            })
        };
        let first_text_part = |item: &Value| {
            item["content"]
                .as_array()?
                .iter()
                .position(|part| part["type"] == "output_text")
                .map(|index| index as u64)
        };
        state.invalid_single_answer =
            competing_choice || invalid_chat_delta || invalid_gemini_parts;
        match event {
            "response.completed" => {
                if let Some(items) = value
                    .pointer("/response/output")
                    .or_else(|| value.get("output"))
                    .and_then(Value::as_array)
                {
                    state.invalid_single_answer |= items.iter().any(is_tool);
                    for (index, item) in items
                        .iter()
                        .enumerate()
                        .filter(|(_, item)| item["type"] == "message")
                    {
                        state.invalid_single_answer |= invalid_message(item);
                        state.observe_answer_location(
                            Some(index as u64),
                            item["id"].as_str(),
                            first_text_part(item),
                        );
                    }
                }
            }
            "response.output_item.added" | "response.output_item.done" => {
                let item = &value["item"];
                state.invalid_single_answer |= is_tool(item);
                if event == "response.output_item.done" && item["type"] == "message" {
                    state.invalid_single_answer |= invalid_message(item);
                    state.observe_answer_location(
                        value["output_index"].as_u64(),
                        value["item_id"].as_str().or_else(|| item["id"].as_str()),
                        first_text_part(item),
                    );
                }
            }
            "response.output_text.delta"
            | "response.output_text.done"
            | "response.content_part.added"
            | "response.content_part.done" => {
                let part = value.get("part").or_else(|| value.get("content_part"));
                if matches!(
                    event,
                    "response.content_part.added" | "response.content_part.done"
                ) {
                    if part.is_some_and(|part| part["type"] == "refusal") {
                        state.invalid_single_answer = true;
                    }
                    if !part.is_some_and(|part| part["type"] == "output_text") {
                        return;
                    }
                }
                state.observe_answer_location(
                    value["output_index"].as_u64(),
                    value["item_id"]
                        .as_str()
                        .or_else(|| value["item"]["id"].as_str()),
                    value["content_index"]
                        .as_u64()
                        .or_else(|| part.and_then(|part| part["index"].as_u64())),
                );
            }
            "content_block_delta" if value["delta"]["type"] == "text_delta" => {
                let index = value["index"].as_u64();
                state.invalid_single_answer |= index.is_none();
                state.observe_answer_location(index, None, None);
            }
            "content_block_delta" if value["delta"]["type"] == "input_json_delta" => {
                state.invalid_single_answer = true;
            }
            "response.refusal.delta" | "response.refusal.done" => {
                state.invalid_single_answer = true;
            }
            _ => {}
        }
    }

    /// Gemini frame counts from the stream decoder when it finishes or is dropped.
    pub fn gemini_decode_counts(&self) -> Option<(u64, u64)> {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .gemini_decode_counts
    }

    pub(crate) fn record_gemini_decode_counts(&self, text_frames: u64, json_frames: u64) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let counts = state.gemini_decode_counts.get_or_insert((0, 0));
        counts.0 = counts.0.saturating_add(text_frames);
        counts.1 = counts.1.saturating_add(json_frames);
    }

    pub(crate) fn observe_sse(&self, event: &str, data: &str) {
        if let Ok(value) = serde_json::from_str(data) {
            self.observe_event(event, &value);
        }
    }
}

/// Optional request-time controls for provider calls.
#[derive(Debug, Clone, Default)]
pub struct LLMRequestOptions {
    /// Session identifier used for request-scoped logging correlation.
    pub session_id: Option<String>,
    /// Override reasoning effort for this request.
    pub reasoning_effort: Option<ReasoningEffort>,
    /// Request provider-side parallel tool call planning when supported.
    ///
    /// - OpenAI/Copilot: maps to `parallel_tool_calls`
    /// - Anthropic: maps to `tool_choice.disable_parallel_tool_use` (inverse)
    pub parallel_tool_calls: Option<bool>,
    /// Require the model to issue this specific tool call when the provider
    /// supports request-level tool choice. Providers translate this to their
    /// native forced-function form; `None` preserves normal automatic choice.
    pub required_tool: Option<String>,
    /// Responses API specific overrides.
    pub responses: Option<ResponsesRequestOptions>,
    /// Purpose of this request for observability (e.g., "agent_loop", "task_evaluation").
    pub request_purpose: Option<String>,
    /// Provider-agnostic prompt-cache plan describing the stable, cacheable
    /// prefix of this request. Providers render it in their own dialect
    /// (Anthropic `cache_control`; GPT-5.6+ OpenAI Responses explicit content
    /// breakpoints; automatic caching for providers without explicit support).
    /// `None` means "no explicit cache hints".
    pub cache: Option<crate::cache::PromptCachePlan>,
}

/// Resolve a forced named-tool request and fail before network I/O when the
/// requested schema is not actually offered to the provider.
pub(crate) fn required_tool_from_options<'a>(
    options: Option<&'a LLMRequestOptions>,
    tools: &[ToolSchema],
) -> Result<Option<&'a str>> {
    let Some(name) = options
        .and_then(|options| options.required_tool.as_deref())
        .map(str::trim)
        .filter(|name| !name.is_empty())
    else {
        return Ok(None);
    };
    if tools.iter().any(|tool| tool.function.name == name) {
        Ok(Some(name))
    } else {
        Err(LLMError::Api(format!(
            "required tool schema '{name}' was not offered"
        )))
    }
}

/// A provider request override can narrow the tools the session may offer.
/// Names use the exact function identities in the provider's declarations.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub enum RequestToolSelection {
    #[default]
    Automatic,
    Required,
    Disabled,
    Forced {
        name: String,
        exactly_one: bool,
    },
    Named {
        names: Vec<String>,
        required: bool,
    },
}

impl RequestToolSelection {
    pub fn restricts_names(&self) -> bool {
        matches!(
            self,
            Self::Disabled | Self::Forced { .. } | Self::Named { .. }
        )
    }

    pub fn requires_call(&self) -> bool {
        matches!(
            self,
            Self::Required | Self::Forced { .. } | Self::Named { required: true, .. }
        )
    }

    pub fn names(&self) -> &[String] {
        match self {
            Self::Forced { name, .. } => std::slice::from_ref(name),
            Self::Named { names, .. } => names,
            _ => &[],
        }
    }

    pub fn allows(&self, name: &str) -> bool {
        match self {
            Self::Automatic | Self::Required => true,
            Self::Disabled => false,
            Self::Forced {
                name: candidate, ..
            } => candidate == name,
            Self::Named { names, .. } => names.iter().any(|candidate| candidate == name),
        }
    }
}

/// Trait for LLM provider implementations
///
/// This trait defines the interface that all LLM providers must implement
/// to work with Bamboo's agent system. Providers handle communication with
/// specific LLM services (OpenAI, Anthropic, local models, etc.).
///
/// # Design Principle
///
/// The `model` parameter is **required** in `chat_stream`, not optional.
/// This ensures that the calling code explicitly specifies which model to use,
/// preventing accidental use of unintended models and making model selection
/// explicit and auditable.
///
/// # Example
///
/// ```ignore
/// use bamboo_agent::agent::llm::provider::LLMProvider;
///
/// async fn use_provider(provider: &dyn LLMProvider) {
///     let stream = provider.chat_stream(
///         &messages,
///         &tools,
///         Some(4096),
///         "claude-sonnet-4-6", // Model is required
///     ).await?;
/// }
/// ```
#[async_trait]
pub trait LLMProvider: Send + Sync {
    /// Aggregate counts for this provider instance. Never return source values
    /// or placeholders. Custom providers without masking have no activity.
    fn masking_activity(&self) -> crate::masking::Activity {
        Default::default()
    }

    /// Check before any image conversion, including dispatch to an auxiliary
    /// provider. The final request is also checked independently.
    fn holds_unchecked_media(&self) -> bool {
        false
    }

    /// Opt-in provider-native history used by the exact dispatch target.
    fn native_transcript_protocol(&self, _model: &str) -> Option<bamboo_domain::ProviderProtocol> {
        None
    }

    /// A compression-specific preference for this provider handle.
    /// Leaving it unset preserves the provider's normal policy.
    #[doc(hidden)]
    fn default_compression_reasoning_effort(&self, _model: &str) -> Option<ReasoningEffort> {
        None
    }

    /// An immutable downstream handle through which this wrapper sends every
    /// chat request. This is separate from queue and allocation identity.
    ///
    /// Return `Some` only when every chat and IR method forwards the exact
    /// unchanged model to this same handle, or refuses locally before any
    /// dispatch, for the wrapper's entire lifetime. It must not replace the
    /// model, bypass the handle, or asynchronously change the destination.
    /// A mutable router or provider that can choose a different account must
    /// return `None`.
    /// Implementations are trusted in-process adapters: this is a behavior
    /// contract, not a security boundary against dishonest implementations.
    #[doc(hidden)]
    fn fixed_gold_policy_delegate(&self) -> Option<Arc<dyn LLMProvider>> {
        None
    }

    /// Return the fixed provider explicitly injected into a Host while it is
    /// still current. Mutable routers must never identify an inferred provider
    /// as an injection; the default preserves existing SDK implementations.
    #[doc(hidden)]
    fn legacy_injected_provider_snapshot(&self) -> Result<Option<Arc<dyn LLMProvider>>> {
        Ok(None)
    }

    /// An already-known local routing refusal, when no request may be sent.
    /// This query must be nonblocking and must not initiate a request.
    /// The default preserves existing providers and SDK implementations.
    /// Transparent provider wrappers should forward this to their inner handle.
    #[doc(hidden)]
    fn known_pre_dispatch_error(&self) -> Option<LLMError> {
        None
    }

    /// Whether this single-use target refused its request locally.
    /// This is for evaluation lifecycle classification, never accounting or
    /// authorization evidence. Implementations must not infer it from later state.
    #[doc(hidden)]
    fn local_dispatch_refused(&self) -> bool {
        false
    }

    /// Transparent Host decorators retain the original provider allocation's
    /// process-wide concurrency identity. This is never a model/client ID.
    fn resource_allocation_identity(&self) -> Option<usize> {
        None
    }

    /// True only for a Host route whose managed registry admitted the target.
    /// An opaque SDK provider defaults to retaining its original Arc. This
    /// cannot freeze credentials or other mutable state inside that provider;
    /// SDK owners must keep those stable or implement the snapshot hook.
    #[doc(hidden)]
    fn queue_requires_current_route(&self) -> bool {
        false
    }

    /// Underlying allocation used for pairing a delayed model and provider.
    /// Transparent decorators should forward this unchanged. This identity
    /// does not establish that dynamic credentials inside a provider are fixed.
    #[doc(hidden)]
    fn queued_route_identity(&self) -> QueuedRouteIdentity {
        QueuedRouteIdentity::Unmanaged
    }

    /// Freeze only transparent mutable handles for delayed dispatch. An SDK
    /// provider defaults to its existing Arc; it owns changes behind that Arc.
    #[doc(hidden)]
    fn queued_provider_snapshot(&self) -> Result<Option<Arc<dyn LLMProvider>>> {
        Ok(None)
    }

    /// Effective Vision support. Missing declarations default to enabled;
    /// only an explicit false disables it. Never infer from model names.
    async fn supports_vision(&self, model: &str) -> bool {
        self.vision_support_override(model).await.unwrap_or(true)
    }

    /// Explicit per-model policy, used to distinguish a user's override from
    /// their separately configured legacy image fallback. None is default-on.
    async fn vision_support_override(&self, _model: &str) -> Option<bool> {
        None
    }

    /// During progressive loading, does tool search require a separate
    /// client round before the model can use a deferred tool? Hosted search
    /// can discover and use it within one response.
    async fn uses_client_tool_search(&self) -> bool {
        false
    }

    /// Select the provider's callable-catalog policy for one model request.
    ///
    /// Configured generation adapters select native or compatibility loading.
    /// The default preserves the catalog supplied to existing custom Rust adapters.
    async fn capability_loading_mode(
        &self,
        _model: &str,
        _required_tool: Option<&str>,
    ) -> CapabilityLoadingMode {
        CapabilityLoadingMode::LegacyFullCatalog
    }

    /// Resolve the generation endpoint's configured tool choice before the
    /// agent projects the role's eligible catalog for this request.
    async fn request_tool_selection(&self, _model: &str) -> Result<RequestToolSelection> {
        Ok(RequestToolSelection::Automatic)
    }

    /// Lower the tool definitions visible to the model at this request.
    ///
    /// The default matches Bamboo's OpenAI-compatible Chat wire, which is also
    /// the legacy surface used by generic providers. Native adapters override
    /// this when their schema shape or deferred-loading protocol differs.
    async fn provider_visible_tool_footprint(
        &self,
        _ir: &PromptIR,
        tools: &[ToolSchema],
        _model: &str,
        _required_tool: Option<&str>,
    ) -> Result<ProviderVisibleToolFootprint> {
        if tools.is_empty() {
            return Ok(ProviderVisibleToolFootprint::default());
        }
        let projected = crate::providers::common::openai_compat::tools_to_openai_compat_json(tools);
        Ok(ProviderVisibleToolFootprint {
            segments: vec![ProviderVisibleToolSegment::from_serializable(
                ProviderVisibleToolSegmentKind::InitialFullDefinition,
                &projected,
            )?],
        })
    }

    /// Stream chat completion from the LLM
    ///
    /// This is the primary method for interacting with LLMs, returning
    /// a stream of response chunks that can be processed incrementally.
    ///
    /// # Arguments
    ///
    /// * `messages` - Conversation history and current prompt
    /// * `tools` - Available tools the LLM can call
    /// * `max_output_tokens` - Optional limit on response length
    /// * `model` - **Required** model identifier (e.g., "claude-sonnet-4-6")
    ///
    /// # Returns
    ///
    /// A stream of `LLMChunk` items containing partial responses
    ///
    /// # Errors
    ///
    /// Returns `LLMError` on network failures, API errors, or invalid requests
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
    ) -> Result<LLMStream>;

    /// Stream chat completion with optional request-level controls.
    ///
    /// Default implementation preserves backward compatibility by delegating to
    /// [`LLMProvider::chat_stream`].
    async fn chat_stream_with_options(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
        _options: Option<&LLMRequestOptions>,
    ) -> Result<LLMStream> {
        self.chat_stream(messages, tools, max_output_tokens, model)
            .await
    }

    /// Stream from the canonical [`PromptIR`] — the single, rich, provider-agnostic
    /// request the engine emits once per round.
    ///
    /// A provider renders the IR into its own wire format by calling the lowering
    /// methods ([`PromptIR::system_field`], [`PromptIR::body_chat`],
    /// [`PromptIR::responses_input`], [`PromptIR::continuation_delta`]). The IR
    /// carries the stateful Responses continuation, so an adapter derives the
    /// delta itself rather than the engine pre-baking it.
    ///
    /// The default implementation lowers the IR for BOTH wire families and
    /// delegates to [`chat_stream_with_options`](Self::chat_stream_with_options):
    /// - the flat message list (`continuation_delta` mid-tool-loop, else `flatten`)
    ///   for the Chat-Completions path;
    /// - the Responses-API view (`instructions` / `input_messages` /
    ///   `previous_response_id`) derived via [`PromptIR::responses_request_options`]
    ///   and merged onto the request POLICY, so a Responses provider works WITHOUT
    ///   overriding this method (Chat-Completions providers ignore those options).
    ///
    /// This is byte-identical to the pre-IR request. Block-native providers (e.g.
    /// Anthropic) still override this to consume `system_blocks` structurally.
    async fn chat_stream_ir(
        &self,
        ir: &PromptIR,
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
        options: Option<&LLMRequestOptions>,
    ) -> Result<LLMStream> {
        crate::image_budget::validate_tool_image_budget(ir.body_chat_iter())
            .map_err(LLMError::Api)?;
        let messages = if ir.continuation.is_some() {
            ir.continuation_delta()
        } else {
            ir.flatten()
        };
        let mut effective_options = options.cloned().unwrap_or_default();
        effective_options.responses =
            Some(ir.responses_request_options(effective_options.responses.as_ref()));
        self.chat_stream_with_options(
            &messages,
            tools,
            max_output_tokens,
            model,
            Some(&effective_options),
        )
        .await
    }

    /// Lists available models from this provider
    ///
    /// Returns a list of model identifiers that can be used with `chat_stream`.
    /// Default implementation returns an empty list.
    async fn list_models(&self) -> Result<Vec<String>> {
        // Default implementation returns empty list
        Ok(vec![])
    }

    /// Lists available models with optional token limit metadata.
    ///
    /// Default implementation preserves backward compatibility by adapting
    /// `list_models()` output into metadata entries without limits.
    async fn list_model_info(&self) -> Result<Vec<ProviderModelInfo>> {
        Ok(self
            .list_models()
            .await?
            .into_iter()
            .map(ProviderModelInfo::from_id)
            .collect())
    }

    /// Look up limits for a model selected for an actual request. Routing
    /// guards must check the selected model before delegating the lookup.
    async fn model_info_for_request(&self, model: &str) -> Result<Option<ProviderModelInfo>> {
        if let Some(error) = self.known_pre_dispatch_error() {
            return Err(error);
        }
        Ok(self
            .list_model_info()
            .await?
            .into_iter()
            .find(|entry| entry.id == model))
    }
}

/// Produce a stable, process-local identity for a known wrapper's inner Arc.
#[doc(hidden)]
pub fn queued_identity_for(provider: &Arc<dyn LLMProvider>) -> QueuedRouteIdentity {
    match provider.queued_route_identity() {
        QueuedRouteIdentity::Unmanaged => QueuedRouteIdentity::Stable(provider.clone()),
        identity => identity,
    }
}

/// Resolve a transparent mutable wrapper once, retaining the original outer
/// Arc and its existing process-wide auxiliary-budget identity.
#[doc(hidden)]
pub fn queued_snapshot_for(provider: Arc<dyn LLMProvider>) -> Result<Arc<dyn LLMProvider>> {
    match provider.queued_provider_snapshot()? {
        Some(inner) => Ok(Arc::new(QueuedBudgetProvider {
            inner,
            require_current: provider.queue_requires_current_route(),
            original: provider,
            fixed_inner: false,
            main_dispatch_origin: None,
            forwarding_guard: None,
        })),
        None => Ok(provider),
    }
}

/// Mark only a route admitted from a Host-managed registry snapshot.
/// The original handle and its concurrency identity remain unchanged.
#[doc(hidden)]
pub fn mark_host_queued_route(provider: Arc<dyn LLMProvider>) -> Arc<dyn LLMProvider> {
    Arc::new(QueuedBudgetProvider {
        inner: provider.clone(),
        original: provider,
        require_current: true,
        fixed_inner: false,
        main_dispatch_origin: None,
        forwarding_guard: None,
    })
}

/// Retain the provider selected by a dispatch while using the original outer
/// provider's process-wide auxiliary semaphore identity. This function does
/// not prove origin or admission: callers must use an independent Host guard.
/// It freezes the selected Arc, not mutable state or credentials inside it.
#[doc(hidden)]
pub fn fixed_provider_with_identity(
    selected: Arc<dyn LLMProvider>,
    original: Arc<dyn LLMProvider>,
) -> Arc<dyn LLMProvider> {
    Arc::new(QueuedBudgetProvider {
        inner: selected,
        original,
        require_current: true,
        fixed_inner: true,
        main_dispatch_origin: None,
        forwarding_guard: None,
    })
}

/// Freeze the selected Arc for an explicitly injected provider while keeping
/// its own queue policy and the original outer semaphore identity. This is not
/// evidence of injection: the Host must have independently classified the
/// exact selected Arc as injected before using this helper.
#[doc(hidden)]
pub fn fixed_injected_provider_with_identity(
    selected: Arc<dyn LLMProvider>,
    original: Arc<dyn LLMProvider>,
) -> Arc<dyn LLMProvider> {
    Arc::new(QueuedBudgetProvider {
        inner: selected,
        original,
        require_current: false,
        fixed_inner: true,
        main_dispatch_origin: None,
        forwarding_guard: None,
    })
}

/// Retain a forwarding boundary's chosen provider across preparation and send.
/// The dispatch observer still receives the selected Arc at that same boundary.
#[doc(hidden)]
pub fn snapshot_forwarded_provider(selected: Arc<dyn LLMProvider>) -> Result<Arc<dyn LLMProvider>> {
    forwarded_provider_snapshot(selected, None)
}

/// Refuse a prepared IR request if the forwarding owner no longer selects its
/// captured route. Validate the model at dispatch, before recording its origin.
#[doc(hidden)]
pub fn guarded_snapshot_forwarded_provider(
    selected: Arc<dyn LLMProvider>,
    check_current: impl Fn(&str) -> Result<()> + Send + Sync + 'static,
) -> Result<Arc<dyn LLMProvider>> {
    forwarded_provider_snapshot(selected, Some(Box::new(check_current)))
}

type ForwardingGuard = Box<dyn Fn(&str) -> Result<()> + Send + Sync>;

fn forwarded_provider_snapshot(
    selected: Arc<dyn LLMProvider>,
    forwarding_guard: Option<ForwardingGuard>,
) -> Result<Arc<dyn LLMProvider>> {
    let inner = queued_snapshot_for(selected.clone())?;
    Ok(Arc::new(QueuedBudgetProvider {
        require_current: inner.queue_requires_current_route(),
        inner,
        original: selected.clone(),
        fixed_inner: true,
        main_dispatch_origin: Some(selected),
        forwarding_guard,
    }))
}

/// Identify native replay through immutable dispatch delegates only.
#[doc(hidden)]
pub fn native_transcript_protocol_for(
    provider: &Arc<dyn LLMProvider>,
    model: &str,
) -> Option<bamboo_domain::ProviderProtocol> {
    let mut provider = Arc::clone(provider);
    for _ in 0..32 {
        if let Some(protocol) = provider.native_transcript_protocol(model) {
            return Some(protocol);
        }
        provider = provider.fixed_gold_policy_delegate()?;
    }
    None
}

struct QueuedBudgetProvider {
    inner: Arc<dyn LLMProvider>,
    original: Arc<dyn LLMProvider>,
    require_current: bool,
    // A receipt-bound delegate must not later resnapshot a mutable wrapper.
    fixed_inner: bool,
    main_dispatch_origin: Option<Arc<dyn LLMProvider>>,
    forwarding_guard: Option<ForwardingGuard>,
}

#[async_trait]
impl LLMProvider for QueuedBudgetProvider {
    fn masking_activity(&self) -> crate::masking::Activity {
        self.inner.masking_activity()
    }

    fn holds_unchecked_media(&self) -> bool {
        self.inner.holds_unchecked_media()
    }

    fn fixed_gold_policy_delegate(&self) -> Option<Arc<dyn LLMProvider>> {
        Some(self.inner.clone())
    }

    fn local_dispatch_refused(&self) -> bool {
        self.inner.local_dispatch_refused()
    }

    fn queue_requires_current_route(&self) -> bool {
        self.require_current || self.inner.queue_requires_current_route()
    }
    fn queued_provider_snapshot(&self) -> Result<Option<Arc<dyn LLMProvider>>> {
        if self.fixed_inner {
            return Ok(None);
        }
        let Some(inner) = self.inner.queued_provider_snapshot()? else {
            return Ok(None);
        };
        Ok(Some(Arc::new(Self {
            inner,
            original: self.original.clone(),
            require_current: self.require_current,
            fixed_inner: false,
            main_dispatch_origin: None,
            forwarding_guard: None,
        })))
    }
    fn queued_route_identity(&self) -> QueuedRouteIdentity {
        queued_identity_for(&self.inner)
    }
    fn known_pre_dispatch_error(&self) -> Option<LLMError> {
        self.inner.known_pre_dispatch_error()
    }
    fn resource_allocation_identity(&self) -> Option<usize> {
        Some(
            self.original
                .resource_allocation_identity()
                .unwrap_or(Arc::as_ptr(&self.original) as *const () as usize),
        )
    }
    async fn supports_vision(&self, model: &str) -> bool {
        self.inner.supports_vision(model).await
    }
    async fn vision_support_override(&self, model: &str) -> Option<bool> {
        self.inner.vision_support_override(model).await
    }
    async fn uses_client_tool_search(&self) -> bool {
        self.inner.uses_client_tool_search().await
    }

    async fn capability_loading_mode(
        &self,
        model: &str,
        required_tool: Option<&str>,
    ) -> CapabilityLoadingMode {
        self.inner
            .capability_loading_mode(model, required_tool)
            .await
    }
    async fn request_tool_selection(&self, model: &str) -> Result<RequestToolSelection> {
        self.inner.request_tool_selection(model).await
    }

    async fn provider_visible_tool_footprint(
        &self,
        ir: &PromptIR,
        tools: &[ToolSchema],
        model: &str,
        required_tool: Option<&str>,
    ) -> Result<ProviderVisibleToolFootprint> {
        self.inner
            .provider_visible_tool_footprint(ir, tools, model, required_tool)
            .await
    }
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
    ) -> Result<LLMStream> {
        self.inner
            .chat_stream(messages, tools, max_output_tokens, model)
            .await
    }
    async fn chat_stream_with_options(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
        options: Option<&LLMRequestOptions>,
    ) -> Result<LLMStream> {
        self.inner
            .chat_stream_with_options(messages, tools, max_output_tokens, model, options)
            .await
    }
    async fn chat_stream_ir(
        &self,
        ir: &PromptIR,
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
        options: Option<&LLMRequestOptions>,
    ) -> Result<LLMStream> {
        if let Some(check_current) = &self.forwarding_guard {
            check_current(model)?;
        }
        if let Some(origin) = self.main_dispatch_origin.as_ref().filter(|_| {
            options.and_then(|options| options.request_purpose.as_deref()) == Some("agent_loop")
        }) {
            observe_main_dispatch(origin.clone());
        }
        self.inner
            .chat_stream_ir(ir, tools, max_output_tokens, model, options)
            .await
    }
    async fn list_models(&self) -> Result<Vec<String>> {
        self.inner.list_models().await
    }
    async fn list_model_info(&self) -> Result<Vec<ProviderModelInfo>> {
        self.inner.list_model_info().await
    }
    async fn model_info_for_request(&self, model: &str) -> Result<Option<ProviderModelInfo>> {
        self.inner.model_info_for_request(model).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use futures::{stream, StreamExt};

    use super::*;

    #[test]
    fn private_stream_retry_retains_only_the_first_bounded_barrier() {
        use crate::providers::common::request_overrides::ENDPOINT_CHAT_COMPLETIONS;
        use serde_json::json;
        for (blocked, reason) in [
            (
                json!({"error":{"type":"private-opaque-value"}}),
                "error_type",
            ),
            (
                json!({"error":{"type":"api_error","code":"quota"}}),
                "error_code",
            ),
            (
                json!({"error":{"type":"upstream_error"},"status":401}),
                "error_status",
            ),
            (json!({"error":{"status_code":"429"}}), "error_status"),
            (
                json!({"choices":[{"delta":{"tool_calls":[{"index":0,"type":"web_search","function":{}}]}}]}),
                "tool_delta",
            ),
            (
                json!({"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"execution":"server"}}]}}]}),
                "tool_delta",
            ),
            (
                json!({"error":{"param":"private-parameter"}}),
                "error_param",
            ),
            (
                json!({"choices":[{"delta":{"tool_calls":[{}]}}]}),
                "tool_delta",
            ),
            (
                json!({"choices":[{"delta":{"new_field":true}}]}),
                "unknown_delta",
            ),
        ] {
            let d = CompletionDiagnostics::for_agent_round(None).with_private_stream_retry(true);
            d.observe_agent_round_request(ENDPOINT_CHAT_COMPLETIONS, None, None, true)
                .unwrap();
            d.observe_event(
                "",
                &json!({"choices":[{"delta":{"tool_calls":[],"role":"","content":""}}]}),
            );
            assert!(d.allows_private_stream_retry());
            d.observe_event("", &blocked);
            d.observe_event("", &json!({"error":{"type":"upstream_error","status":502}}));
            assert_eq!(d.private_stream_retry_block(), Some(reason));
            assert!(!format!("{d:?}").contains("private-"));
        }
    }

    #[test]
    fn pending_messages_usage_tracks_the_latest_reporting_protocol() {
        let diagnostics = CompletionDiagnostics::default();
        let measured = ProviderUsageReplacement {
            input_tokens: Some(13),
            cache_read_input_tokens: Some(3),
            ..Default::default()
        };
        let revised = ProviderUsageReplacement {
            input_tokens: None,
            cache_read_input_tokens: Some(0),
            ..Default::default()
        };
        let messages = ProviderProtocol::AnthropicMessages2023_06_01;
        diagnostics.record_pending_usage(messages, measured);
        assert_eq!(diagnostics.pending_messages_usage(), Some(measured));
        diagnostics.record_pending_usage(messages, revised);
        assert_eq!(diagnostics.pending_messages_usage(), Some(revised));

        diagnostics.record_pending_usage(ProviderProtocol::GeminiGenerateContentV1Beta, measured);
        assert_eq!(diagnostics.pending_messages_usage(), None);
        assert_eq!(diagnostics.observed_provider_usage(), Some(measured.into()));
        assert!(matches!(
            diagnostics.take_pending_usage(),
            Some(LLMChunk::ProviderUsage {
                input_tokens: Some(13),
                cache_read_input_tokens: Some(3),
                ..
            })
        ));
        assert!(diagnostics.take_pending_usage().is_none());
        assert_eq!(diagnostics.observed_provider_usage(), Some(measured.into()));
    }

    #[tokio::test]
    async fn chat_stream_ir_default_flattens_and_delegates() {
        use crate::prompt_ir::{PromptIR, Segment, SegmentRole};

        // A provider that captures the message list AND the options it is handed.
        #[derive(Default)]
        struct Capture {
            seen: Arc<Mutex<Vec<Message>>>,
            seen_responses: Arc<Mutex<Option<crate::provider::ResponsesRequestOptions>>>,
        }
        #[async_trait]
        impl LLMProvider for Capture {
            async fn chat_stream(
                &self,
                _m: &[Message],
                _t: &[ToolSchema],
                _mt: Option<u32>,
                _model: &str,
            ) -> Result<LLMStream> {
                unreachable!("default chat_stream_ir must route via chat_stream_with_options")
            }
            async fn chat_stream_with_options(
                &self,
                messages: &[Message],
                _t: &[ToolSchema],
                _mt: Option<u32>,
                _model: &str,
                o: Option<&LLMRequestOptions>,
            ) -> Result<LLMStream> {
                *self.seen.lock().expect("seen lock") = messages.to_vec();
                *self.seen_responses.lock().expect("resp lock") =
                    o.and_then(|value| value.responses.clone());
                Ok(Box::pin(stream::iter(Vec::<Result<LLMChunk>>::new())))
            }
        }

        let cap = Capture::default();
        assert_eq!(
            cap.capability_loading_mode("any-model", None).await,
            CapabilityLoadingMode::LegacyFullCatalog
        );
        let ir = PromptIR {
            system_text: "sys".into(),
            segments: vec![
                Segment::new(SegmentRole::StablePrefix, vec![Message::user("guide")]),
                Segment::new(SegmentRole::DynamicContext, vec![Message::user("dyn")]),
                Segment::new(SegmentRole::Conversation, vec![Message::user("ask")]),
            ],
            ..PromptIR::default()
        };
        let _ = cap
            .chat_stream_ir(&ir, &[], None, "m", None)
            .await
            .expect("ir stream");

        let seen = cap.seen.lock().expect("seen lock").clone();
        let expected = ir.flatten();
        assert_eq!(seen.len(), expected.len(), "delegates the flattened IR");
        for (got, want) in seen.iter().zip(expected.iter()) {
            assert_eq!(got.role, want.role);
            assert_eq!(got.content, want.content);
        }
        // system + guide + dyn + ask
        assert_eq!(seen.len(), 4);
        assert!(matches!(seen[0].role, bamboo_domain::Role::System));

        // SAFETY NET: the default also derives the Responses-API view from the IR, so
        // a Responses provider works without overriding `chat_stream_ir`. instructions
        // = the (trimmed) system field; input_messages = the full responses_input view
        // (system lifted out, so it does not lead with a system message).
        let responses = cap
            .seen_responses
            .lock()
            .expect("resp lock")
            .clone()
            .expect("default derives Responses options from the IR");
        assert_eq!(responses.instructions.as_deref(), Some("sys"));
        let input = responses.input_messages.expect("input_messages derived");
        assert_eq!(
            input.iter().map(|m| m.content.clone()).collect::<Vec<_>>(),
            vec!["guide".to_string(), "dyn".to_string(), "ask".to_string()],
            "input_messages is the responses_input view: NO leading system message"
        );
    }

    #[derive(Clone, Default)]
    struct RecordingProvider {
        requested_models: Arc<Mutex<Vec<String>>>,
        requested_max_tokens: Arc<Mutex<Vec<Option<u32>>>>,
    }

    #[tokio::test]
    async fn default_tool_footprint_is_one_compact_openai_compat_position() {
        let provider = RecordingProvider::default();
        let tools = vec![ToolSchema {
            schema_type: "function".to_string(),
            function: bamboo_domain::FunctionSchema {
                name: "lookup".to_string(),
                description: "Look up a value".to_string(),
                parameters: serde_json::json!({
                    "type": "object",
                    "properties": {"key": {"type": "string"}},
                    "oneOf": [{"required": ["key"]}]
                }),
            },
        }];

        let footprint = provider
            .provider_visible_tool_footprint(&PromptIR::default(), &tools, "model", None)
            .await
            .expect("footprint");

        assert_eq!(footprint.segments.len(), 1);
        assert_eq!(
            footprint.segments[0].kind,
            ProviderVisibleToolSegmentKind::InitialFullDefinition
        );
        let rendered: serde_json::Value =
            serde_json::from_str(&footprint.segments[0].serialized).unwrap();
        assert_eq!(
            footprint.segments[0].serialized,
            serde_json::to_string(&rendered).unwrap()
        );
        assert_eq!(rendered[0]["function"]["name"], "lookup");
        assert!(rendered[0]["function"]["parameters"].get("oneOf").is_none());

        assert_eq!(
            provider
                .provider_visible_tool_footprint(&PromptIR::default(), &[], "model", None)
                .await
                .unwrap(),
            ProviderVisibleToolFootprint::default()
        );
    }

    #[async_trait]
    impl LLMProvider for RecordingProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[ToolSchema],
            max_output_tokens: Option<u32>,
            model: &str,
        ) -> Result<LLMStream> {
            if let Ok(mut models) = self.requested_models.lock() {
                models.push(model.to_string());
            }
            if let Ok(mut max_tokens) = self.requested_max_tokens.lock() {
                max_tokens.push(max_output_tokens);
            }

            Ok(Box::pin(stream::empty()))
        }
    }

    #[tokio::test]
    async fn main_dispatch_scope_is_attempt_local_and_not_inherited_by_spawned_tasks() {
        let a: Arc<dyn LLMProvider> = Arc::new(RecordingProvider::default());
        let b: Arc<dyn LLMProvider> = Arc::new(RecordingProvider::default());
        let outer_seen = Arc::new(Mutex::new(Vec::<Arc<dyn LLMProvider>>::new()));
        let inner_seen = Arc::new(Mutex::new(Vec::<Arc<dyn LLMProvider>>::new()));
        let outer_copy = outer_seen.clone();
        let inner_copy = inner_seen.clone();
        let outer: MainDispatchObserver =
            Arc::new(move |provider| outer_copy.lock().unwrap().push(provider));
        let inner: MainDispatchObserver =
            Arc::new(move |provider| inner_copy.lock().unwrap().push(provider));

        assert!(!observe_main_dispatch(a.clone()));
        scope_main_dispatch(outer, async {
            assert!(observe_main_dispatch(a.clone()));
            let spawned_b = b.clone();
            assert!(
                !tokio::spawn(async move { observe_main_dispatch(spawned_b) })
                    .await
                    .unwrap(),
                "a new task must not silently inherit an attempt receipt"
            );
            scope_main_dispatch(inner, async {
                assert!(observe_main_dispatch(b.clone()));
            })
            .await;
            assert!(observe_main_dispatch(a.clone()), "outer scope is restored");
        })
        .await;
        assert!(
            !observe_main_dispatch(b.clone()),
            "scope must not leak after completion"
        );
        let outer = outer_seen.lock().unwrap();
        assert_eq!(outer.len(), 2);
        assert!(outer.iter().all(|provider| Arc::ptr_eq(provider, &a)));
        let inner = inner_seen.lock().unwrap();
        assert_eq!(inner.len(), 1);
        assert!(Arc::ptr_eq(&inner[0], &b));
    }

    #[tokio::test]
    async fn cancelling_scoped_main_attempt_does_not_install_a_later_observer() {
        let selected: Arc<dyn LLMProvider> = Arc::new(RecordingProvider::default());
        let observed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed_copy = observed.clone();
        let observer: MainDispatchObserver = Arc::new(move |_| {
            observed_copy.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        });
        let (started, ready) = tokio::sync::oneshot::channel();
        let run = tokio::spawn(scope_main_dispatch(observer, async move {
            started.send(()).unwrap();
            std::future::pending::<()>().await;
        }));
        ready.await.unwrap();
        run.abort();
        assert!(run.await.unwrap_err().is_cancelled());
        assert!(!observe_main_dispatch(selected));
        assert_eq!(observed.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    struct ResnapshottingProvider {
        alternate: Arc<dyn LLMProvider>,
        calls: std::sync::atomic::AtomicUsize,
        require_current: bool,
    }

    #[async_trait]
    impl LLMProvider for ResnapshottingProvider {
        fn queue_requires_current_route(&self) -> bool {
            self.require_current
        }

        fn queued_provider_snapshot(&self) -> Result<Option<Arc<dyn LLMProvider>>> {
            Ok(Some(self.alternate.clone()))
        }

        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(Box::pin(stream::empty()))
        }
    }

    #[tokio::test]
    async fn fixed_dispatch_delegate_keeps_selected_arc_and_outer_budget_identity() {
        let b = Arc::new(RecordingProvider::default());
        let a = Arc::new(ResnapshottingProvider {
            alternate: b.clone(),
            calls: std::sync::atomic::AtomicUsize::new(0),
            require_current: false,
        });
        let selected: Arc<dyn LLMProvider> = a.clone();
        let original: Arc<dyn LLMProvider> = Arc::new(RecordingProvider::default());
        let expected_identity = Arc::as_ptr(&original) as *const () as usize;
        let fixed = fixed_provider_with_identity(selected, original);
        assert_eq!(
            fixed.resource_allocation_identity(),
            Some(expected_identity)
        );
        assert!(fixed.queue_requires_current_route());
        let queued = queued_snapshot_for(fixed.clone()).unwrap();
        assert!(
            Arc::ptr_eq(&queued, &fixed),
            "receipt-bound Arc must not be resnapshotted"
        );
        let _ = queued.chat_stream(&[], &[], None, "gold").await.unwrap();
        assert_eq!(a.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(b.requested_models.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn injected_fixed_queue_keeps_a_when_current_selection_becomes_b() {
        let a = Arc::new(RecordingProvider::default());
        let b = Arc::new(RecordingProvider::default());
        let original: Arc<dyn LLMProvider> = Arc::new(RecordingProvider::default());
        let expected_identity = Arc::as_ptr(&original) as *const () as usize;
        let queued = fixed_injected_provider_with_identity(a.clone(), original.clone());
        let current = fixed_injected_provider_with_identity(b.clone(), original.clone());
        assert!(!queued.queue_requires_current_route());
        assert!(!current.queue_requires_current_route());
        assert_eq!(
            queued.resource_allocation_identity(),
            Some(expected_identity)
        );
        assert_eq!(
            current.resource_allocation_identity(),
            Some(expected_identity)
        );
        let captured = queued_snapshot_for(queued.clone()).unwrap();
        assert!(Arc::ptr_eq(&captured, &queued));
        let _ = captured.chat_stream(&[], &[], None, "gold").await.unwrap();
        assert_eq!(
            *a.requested_models.lock().unwrap(),
            vec!["gold".to_string()]
        );
        assert!(b.requested_models.lock().unwrap().is_empty());

        let guarded_inner: Arc<dyn LLMProvider> = Arc::new(ResnapshottingProvider {
            alternate: b,
            calls: std::sync::atomic::AtomicUsize::new(0),
            require_current: true,
        });
        let guarded = fixed_injected_provider_with_identity(guarded_inner, original);
        assert!(
            guarded.queue_requires_current_route(),
            "the selected provider's own policy remains authoritative"
        );
    }

    #[tokio::test]
    async fn chat_stream_with_options_delegates_to_chat_stream_with_same_model_and_tokens() {
        let provider = RecordingProvider::default();
        let options = LLMRequestOptions::default();

        let mut stream = provider
            .chat_stream_with_options(&[], &[], Some(512), "gpt-test", Some(&options))
            .await
            .expect("delegation should succeed");
        assert!(stream.next().await.is_none());

        assert_eq!(
            provider
                .requested_models
                .lock()
                .expect("lock poisoned")
                .as_slice(),
            ["gpt-test"]
        );
        assert_eq!(
            provider
                .requested_max_tokens
                .lock()
                .expect("lock poisoned")
                .as_slice(),
            [Some(512)]
        );
    }

    #[tokio::test]
    async fn list_models_returns_empty_by_default() {
        let provider = RecordingProvider::default();
        let models = provider
            .list_models()
            .await
            .expect("default list_models should succeed");
        assert!(models.is_empty());
    }

    #[test]
    fn request_options_default_has_no_purpose() {
        let opts = LLMRequestOptions::default();
        assert!(opts.request_purpose.is_none());
    }

    #[test]
    fn request_options_purpose_is_set_and_readable() {
        let opts = LLMRequestOptions {
            request_purpose: Some("title_generation".to_string()),
            ..Default::default()
        };
        assert_eq!(opts.request_purpose.as_deref(), Some("title_generation"));
    }

    #[tokio::test]
    async fn completion_diagnostics_are_isolated_and_never_retain_unknown_text() {
        let first = CompletionDiagnostics::default();
        let second = CompletionDiagnostics::default();
        let a = scope_completion_diagnostics(first.clone(), async {
            current_completion_diagnostics().unwrap().observe_event(
                "",
                &serde_json::json!({"choices":[{"finish_reason":"length"}]}),
            );
            tokio::task::yield_now().await;
        });
        let b = scope_completion_diagnostics(second.clone(), async {
            current_completion_diagnostics().unwrap().observe_event(
                "",
                &serde_json::json!({"choices":[{"finish_reason":"private provider text"}]}),
            );
            tokio::task::yield_now().await;
        });
        tokio::join!(a, b);
        assert_eq!(first.finish_reason(), "length");
        assert_eq!(second.finish_reason(), "other");
        assert!(current_completion_diagnostics().is_none());
        let mixed = CompletionDiagnostics::default();
        mixed.observe_event(
            "",
            &serde_json::json!({
                "choices": [{"finish_reason": null}],
                "promptFeedback": {"blockReason": "SAFETY"}
            }),
        );
        assert_eq!(mixed.finish_reason(), "SAFETY");
    }
}
