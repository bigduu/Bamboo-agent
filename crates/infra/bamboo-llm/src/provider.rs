//! LLM provider trait and types
//!
//! This module defines the interface for LLM (Large Language Model) providers,
//! enabling support for multiple LLM backends through a common trait.

use crate::prompt_ir::PromptIR;
use crate::types::LLMChunk;
use async_trait::async_trait;
use bamboo_domain::{
    CapabilityLoadingMode, Message, ModelContextResetReason, ReasoningEffort, ToolSchema,
};
use futures::Stream;
use serde::Serialize;
use std::pin::Pin;
use std::sync::Arc;
use thiserror::Error;

mod diagnostics;
mod queued;

pub(crate) use diagnostics::{
    current_completion_diagnostics, required_messages_output_limit, OutputLimitRecoveryControls,
};
pub use diagnostics::{
    is_output_token_limit, scope_completion_diagnostics, ChatInput, CompletionDiagnostics,
    OutputLimitRecovery, RequestStage, OUTPUT_LIMIT_CONVERGENCE_HINT,
    OUTPUT_LIMIT_TRUNCATED_TOOL_HINT, REASONING_REPETITION_FINISH_REASON,
};
pub use queued::{
    fixed_injected_provider_with_identity, fixed_provider_with_identity,
    guarded_snapshot_forwarded_provider, mark_host_queued_route, native_transcript_protocol_for,
    observe_main_dispatch, queued_identity_for, queued_snapshot_for, scope_main_dispatch,
    snapshot_forwarded_provider, MainDispatchObserver, QueuedRouteIdentity,
};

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
        .and_then(bamboo_domain::trim_nonempty)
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

/// A decorator can inherit model and tool metadata without handing callers
/// a dispatch handle. Dispatch, routing, admission and queue identity remain
/// separate, explicit decisions on each decorator.
#[doc(hidden)]
pub struct InheritedMetadata<'a>(&'a dyn LLMProvider);

impl<'a> InheritedMetadata<'a> {
    pub fn new(source: &'a dyn LLMProvider) -> Self {
        Self(source)
    }
}

// Only for immutable wrappers that dispatch every chat and IR request to
// the same handle and model. A route guard supplies its own status methods.
// Queue snapshots and allocation identity remain independent of this edge.
macro_rules! forward_fixed_delegate {
    ($field:ident) => {
        fn inherited_metadata(&self) -> Option<$crate::provider::InheritedMetadata<'_>> {
            Some($crate::provider::InheritedMetadata::new(
                self.$field.as_ref(),
            ))
        }
        fn masking_activity(&self) -> $crate::masking::Activity {
            self.$field.masking_activity()
        }
        fn holds_unchecked_media(&self) -> bool {
            self.$field.holds_unchecked_media()
        }
        fn fixed_gold_policy_delegate(&self) -> Option<std::sync::Arc<dyn $crate::LLMProvider>> {
            Some(self.$field.clone())
        }
    };
    ($field:ident, route_and_status) => {
        $crate::provider::forward_fixed_delegate!($field);
        fn local_dispatch_refused(&self) -> bool {
            self.$field.local_dispatch_refused()
        }
        fn queued_route_identity(&self) -> $crate::provider::QueuedRouteIdentity {
            $crate::provider::queued_identity_for(&self.$field)
        }
        fn known_pre_dispatch_error(&self) -> Option<$crate::provider::LLMError> {
            self.$field.known_pre_dispatch_error()
        }
    };
}
pub(crate) use forward_fixed_delegate;

/// Process-local key for resource budgets. This does not identify a dispatch route.
#[doc(hidden)]
pub fn allocation_identity_for(provider: &Arc<dyn LLMProvider>) -> usize {
    provider
        .resource_allocation_identity()
        .unwrap_or(Arc::as_ptr(provider) as *const () as usize)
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
    /// Opt in to forwarding the model catalog, vision override, and tool
    /// selection/projection defaults. Override an individual method when it
    /// needs a routing guard. Custom providers keep their existing defaults.
    #[doc(hidden)]
    fn inherited_metadata(&self) -> Option<InheritedMetadata<'_>> {
        None
    }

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
    async fn vision_support_override(&self, model: &str) -> Option<bool> {
        if let Some(source) = self.inherited_metadata() {
            return source.0.vision_support_override(model).await;
        }
        None
    }

    /// During progressive loading, does tool search require a separate
    /// client round before the model can use a deferred tool? Hosted search
    /// can discover and use it within one response.
    async fn uses_client_tool_search(&self) -> bool {
        if let Some(source) = self.inherited_metadata() {
            return source.0.uses_client_tool_search().await;
        }
        false
    }

    /// Select the provider's callable-catalog policy for one model request.
    ///
    /// Configured generation adapters select native or compatibility loading.
    /// The default preserves the catalog supplied to existing custom Rust adapters.
    async fn capability_loading_mode(
        &self,
        model: &str,
        required_tool: Option<&str>,
    ) -> CapabilityLoadingMode {
        if let Some(source) = self.inherited_metadata() {
            return source.0.capability_loading_mode(model, required_tool).await;
        }
        CapabilityLoadingMode::LegacyFullCatalog
    }

    /// Resolve the generation endpoint's configured tool choice before the
    /// agent projects the role's eligible catalog for this request.
    async fn request_tool_selection(&self, model: &str) -> Result<RequestToolSelection> {
        if let Some(source) = self.inherited_metadata() {
            return source.0.request_tool_selection(model).await;
        }
        Ok(RequestToolSelection::Automatic)
    }

    /// Lower the tool definitions visible to the model at this request.
    ///
    /// The default matches Bamboo's OpenAI-compatible Chat wire, which is also
    /// the legacy surface used by generic providers. Native adapters override
    /// this when their schema shape or deferred-loading protocol differs.
    async fn provider_visible_tool_footprint(
        &self,
        ir: &PromptIR,
        tools: &[ToolSchema],
        model: &str,
        required_tool: Option<&str>,
    ) -> Result<ProviderVisibleToolFootprint> {
        if let Some(source) = self.inherited_metadata() {
            return source
                .0
                .provider_visible_tool_footprint(ir, tools, model, required_tool)
                .await;
        }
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
        if let Some(source) = self.inherited_metadata() {
            return source.0.list_models().await;
        }
        Ok(vec![])
    }

    /// Lists available models with optional token limit metadata.
    ///
    /// Default implementation preserves backward compatibility by adapting
    /// `list_models()` output into metadata entries without limits.
    async fn list_model_info(&self) -> Result<Vec<ProviderModelInfo>> {
        if let Some(source) = self.inherited_metadata() {
            return source.0.list_model_info().await;
        }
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
        if let Some(source) = self.inherited_metadata() {
            return source.0.model_info_for_request(model).await;
        }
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

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use futures::{stream, StreamExt};

    use super::*;
    use crate::types::ProviderUsageReplacement;
    use bamboo_domain::ProviderProtocol;

    #[test]
    fn transport_attempt_takes_precedence_over_privacy_holds() {
        let d = CompletionDiagnostics::default();
        assert_eq!(d.transport_attempted(), None);
        d.mark_privacy_held();
        assert_eq!(d.transport_attempted(), Some(false));
        d.mark_transport_started();
        assert_eq!(d.transport_attempted(), Some(true));
        d.mark_privacy_held();
        assert_eq!(d.transport_attempted(), Some(true));
    }

    #[test]
    fn private_stream_retry_distinguishes_disconnect_evidence_from_answer_safety() {
        use crate::providers::common::request_overrides::ENDPOINT_CHAT_COMPLETIONS;
        use serde_json::json;

        let d = CompletionDiagnostics::for_agent_round(None).with_private_stream_retry(true);
        d.observe_agent_round_request(ENDPOINT_CHAT_COMPLETIONS, None, None, None, true)
            .unwrap();
        let stream_error = LLMError::Stream("formatted API failure".into());
        d.observe_event(
            "",
            &json!({"choices":[{"delta":{"content":"private-answer"}}]}),
        );
        assert!(!stream_error.is_stream_disconnect(Some(&d)));
        let message = "private-gateway: connection lost mid-reply (unexpected EOF)";
        d.observe_event("", &json!({"error":{"message":message}}));
        assert!(stream_error.is_stream_disconnect(Some(&d)));
        assert_eq!(d.private_stream_retry_block(), Some("answer"));
        assert!(!format!("{d:?}").contains("private-"));

        // An unrelated later error cannot inherit an earlier observation.
        d.observe_event(
            "",
            &json!({"error":{"message":message,"code":"authentication_error"}}),
        );
        assert!(!stream_error.is_stream_disconnect(Some(&d)));
        assert_eq!(d.private_stream_retry_block(), Some("answer"));
    }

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
            d.observe_agent_round_request(ENDPOINT_CHAT_COMPLETIONS, None, None, None, true)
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
        let tools = vec![ToolSchema::function(
            "lookup",
            "Look up a value",
            serde_json::json!({
                "type": "object",
                "properties": {"key": {"type": "string"}},
                "oneOf": [{"required": ["key"]}]
            }),
        )];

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
    async fn forwarded_dispatch_reports_only_the_approved_original_route() {
        let target = Arc::new(RecordingProvider::default());
        let selected: Arc<dyn LLMProvider> = Arc::new(ResnapshottingProvider {
            alternate: target.clone(),
            calls: Default::default(),
            require_current: false,
        });
        let forwarded =
            guarded_snapshot_forwarded_provider(selected.clone(), |model| match model {
                "allowed" => Ok(()),
                _ => Err(LLMError::RequestFailed("stale".into())),
            })
            .unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let captured = seen.clone();
        let observer: MainDispatchObserver =
            Arc::new(move |origin| captured.lock().unwrap().push(origin));
        let options = LLMRequestOptions {
            request_purpose: Some("agent_loop".into()),
            ..Default::default()
        };
        let ir = PromptIR::default();
        scope_main_dispatch(observer, async {
            assert!(matches!(
                forwarded
                    .chat_stream_ir(&ir, &[], None, "stale", Some(&options))
                    .await,
                Err(LLMError::RequestFailed(_))
            ));
            assert!(seen.lock().unwrap().is_empty());
            let _ = forwarded
                .chat_stream_ir(&ir, &[], None, "allowed", Some(&options))
                .await
                .unwrap();
        })
        .await;
        let origins = seen.lock().unwrap();
        assert_eq!(origins.len(), 1);
        assert!(Arc::ptr_eq(&origins[0], &selected));
        assert_eq!(*target.requested_models.lock().unwrap(), ["allowed"]);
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
