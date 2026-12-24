//! Anthropic provider and request-building helpers.

pub mod api_types;
pub mod conversion;
#[cfg(feature = "litellm-wire-types")]
mod litellm;
pub mod stream;
mod stream_retry;
mod tool_input;

pub use api_types::*;
pub use conversion::{
    convert_complete_request, convert_complete_response, convert_messages_request,
    convert_messages_response, format_model_display_name,
};
pub use stream::{
    format_sse_data, format_sse_event, map_completion_stream_chunk, AnthropicStreamAdapter,
};

mod cache;
mod replay;
mod request;
mod tools;
mod transport;
mod turns;

#[cfg(test)]
use cache::add_cache_control_to_block;
pub(super) use request::build_anthropic_proxy_request;
#[cfg(feature = "litellm-wire-types")]
pub(super) use request::finalize_litellm_anthropic_proxy_request;
use request::MessagesPrompt;
pub use request::{
    build_anthropic_request, build_anthropic_request_with_cache,
    build_anthropic_request_with_cache_blocks,
};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
pub use tools::validated_anthropic_loaded_tool_names;
pub(crate) use tools::{apply_required_tool_choice, tools_to_anthropic_json};
use tools::{supports_anthropic_tool_search, validated_anthropic_reference_definitions_in_order};
#[cfg(test)]
use tools::{ANTHROPIC_TOOL_SEARCH_NAME, ANTHROPIC_TOOL_SEARCH_TYPE};
#[cfg(test)]
use transport::remove_legacy_thinking_budget;
#[cfg(test)]
use turns::{message_to_anthropic_json, messages_to_anthropic_json};

use super::ProviderCore;
use crate::providers::common::log_identity;
use async_trait::async_trait;
use bamboo_domain::{CapabilityLoadingMode, ToolSchema};
use bamboo_domain::{
    Message, ProviderFamily, ProviderProtocol, ProviderTranscriptAuthor, ProviderTranscriptGroup,
    ProviderTranscriptItem, ProviderTranscriptOrigin,
};
use reqwest::{header::HeaderMap, Client};
#[cfg(test)]
use serde_json::json;
use serde_json::Value;

#[cfg(test)]
use crate::cache::MAX_ANTHROPIC_CACHE_BREAKPOINTS;
use crate::cache::{CacheTtl, PromptCachePlan};
use crate::prompt_ir::PromptIR;
use crate::provider::LLMRequestOptions;
use crate::provider::{
    LLMError, LLMProvider, LLMStream, ProviderVisibleToolFootprint, ProviderVisibleToolSegment,
    ProviderVisibleToolSegmentKind, Result,
};
use crate::providers::common::model_fetcher;
use crate::providers::common::request_overrides;
use crate::types::LLMChunk;
use bamboo_config::{KeywordMaskingConfig, RequestOverridesConfig};
use bamboo_domain::ReasoningEffort;

fn anthropic_auth_error(status: reqwest::StatusCode, body: String) -> LLMError {
    let guidance = if status == reqwest::StatusCode::FORBIDDEN {
        "Access denied. Check the account/model access permissions or gateway policy."
    } else {
        "Authentication was rejected. Check the configured credentials or gateway authentication service."
    };
    LLMError::Auth(format!(
        "Anthropic HTTP {}: {guidance} {body}",
        status.as_u16()
    ))
}

const LOG_TARGET: &str = module_path!();
pub(super) const ANTHROPIC_API_VERSION: &str = "2023-06-01";
const EXTENDED_CACHE_TTL_BETA: &str = "extended-cache-ttl-2025-04-11";
/// Per-response resource ceilings for the optional provider-native transcript
/// lane. The normalized token/tool stream is intentionally independent of
/// these budgets and continues when native capture is discarded.
///
/// Byte ceilings count retained UTF-8 bytes: a block's initial JSON plus later
/// string fragments. They are deliberately larger than an ordinary Anthropic
/// response while still placing a fixed upper bound on provider-controlled
/// capture state.
const ANTHROPIC_NATIVE_CAPTURE_MAX_BLOCKS: usize = 128;
const ANTHROPIC_NATIVE_CAPTURE_MAX_TEXT_BYTES_PER_BLOCK: usize = 1024 * 1024;
const ANTHROPIC_NATIVE_CAPTURE_MAX_THINKING_BYTES_PER_BLOCK: usize = 1024 * 1024;
const ANTHROPIC_NATIVE_CAPTURE_MAX_INPUT_JSON_BYTES_PER_BLOCK: usize = 1024 * 1024;
const ANTHROPIC_NATIVE_CAPTURE_MAX_TOTAL_BYTES: usize = 8 * 1024 * 1024;
fn is_official_anthropic_base_url(base_url: &str) -> bool {
    let normalized = base_url.trim_end_matches('/');
    normalized.eq_ignore_ascii_case("https://api.anthropic.com")
        || normalized.eq_ignore_ascii_case("https://api.anthropic.com/v1")
}

pub(super) fn apply_cache_ttl_header(headers: &mut HeaderMap, plan: Option<&PromptCachePlan>) {
    if !plan.is_some_and(|plan| plan.ttl == CacheTtl::Extended) {
        return;
    }
    let already_present = headers
        .get_all("anthropic-beta")
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|beta| beta.trim() == EXTENDED_CACHE_TTL_BETA);
    if !already_present {
        let value = headers
            .get_all("anthropic-beta")
            .iter()
            .filter_map(|value| value.to_str().ok())
            .filter(|value| !value.trim().is_empty())
            .chain(std::iter::once(EXTENDED_CACHE_TTL_BETA))
            .collect::<Vec<_>>()
            .join(", ");
        if let Ok(value) = reqwest::header::HeaderValue::from_str(&value) {
            headers.insert("anthropic-beta", value);
        }
    }
}

/// Anthropic Messages API provider.
pub struct AnthropicProvider {
    core: ProviderCore,
    #[cfg(feature = "litellm-wire-types")]
    litellm_messages: bool,
    max_tokens: Option<u32>,
    /// Whether to replay a prior turn's `reasoning` text as a `thinking` content
    /// block unconditionally (issue #520).
    ///
    /// The real Anthropic API requires `thinking` input blocks to carry a
    /// `signature` it can cryptographically verify as its own — bamboo never
    /// captures that signature (the SSE parser drops `signature_delta`), so any
    /// block we replay is either foreign (minted by a different provider, e.g.
    /// after a mid-session model switch) or an unsigned copy of Claude's own
    /// prior thinking. Real Anthropic 400s on both. The safe default is to omit
    /// the block entirely: Anthropic does not require prior-turn thinking to
    /// continue a conversation.
    ///
    /// Some Anthropic-compatible upstreams (e.g. GLM's `/anthropic` endpoint)
    /// have the opposite contract: they require the `thinking` block to be
    /// PRESENT on every assistant turn once thinking is enabled, but never
    /// validate its signature. Setting this to `true` restores the old
    /// unconditional-emission behavior for that class of upstream.
    thinking_replay_always: bool,
}

impl AnthropicProvider {
    pub(crate) const DEFAULT_BASE_URL: &'static str = "https://api.anthropic.com/v1";

    pub fn new(api_key: impl Into<String>) -> Self {
        Self::from_core(ProviderCore::new(api_key, Self::DEFAULT_BASE_URL))
    }

    pub(crate) fn from_core(core: ProviderCore) -> Self {
        Self {
            core,
            #[cfg(feature = "litellm-wire-types")]
            litellm_messages: false,
            max_tokens: None,
            thinking_replay_always: false,
        }
    }

    /// Configure keyword masking applied as a last-moment scan of every outbound
    /// request body (see [`crate::masking`]).
    pub fn with_masking(mut self, masking_config: KeywordMaskingConfig) -> Self {
        self.core.masking_config = masking_config.into();
        self
    }

    /// Overrides the internal HTTP client (e.g., to enable a proxy).
    pub fn with_client(mut self, client: Client) -> Self {
        self.core.client = client;
        self
    }

    pub fn with_base_url(mut self, url: impl Into<String>) -> Self {
        self.core.base_url = url.into();
        self
    }

    pub fn with_max_tokens(mut self, max_tokens: u32) -> Self {
        self.max_tokens = Some(max_tokens);
        self
    }

    /// Use the pinned LiteLLM wire types and Claude request rules for Messages.
    #[cfg(feature = "litellm-wire-types")]
    pub fn with_litellm_messages(mut self) -> Self {
        self.litellm_messages = true;
        self
    }

    /// Select Bamboo's original Messages wire adapter.
    #[cfg(feature = "litellm-wire-types")]
    pub fn without_litellm_wire_types(mut self) -> Self {
        self.litellm_messages = false;
        self
    }

    /// Configure default reasoning effort for requests sent through this provider.
    pub fn with_reasoning_effort(mut self, effort: Option<ReasoningEffort>) -> Self {
        self.core.default_reasoning_effort = effort;
        self
    }

    /// Configure request overrides for this provider.
    pub fn with_request_overrides(mut self, overrides: Option<RequestOverridesConfig>) -> Self {
        self.core.request_overrides = overrides;
        self
    }

    /// Opt into unconditional `thinking`-block replay (issue #520), for
    /// Anthropic-compatible upstreams (e.g. GLM) that require the block to be
    /// present regardless of signature. Real Anthropic should never set this —
    /// it will reject an unsigned/foreign thinking block with a 400.
    pub fn with_thinking_replay_always(mut self, always: bool) -> Self {
        self.thinking_replay_always = always;
        self
    }

    fn build_headers(
        &self,
        endpoint: &str,
        model: Option<&str>,
        session_id: Option<&str>,
    ) -> Result<HeaderMap> {
        use reqwest::header::{HeaderMap, HeaderValue, CONTENT_TYPE};

        let mut headers = HeaderMap::new();
        headers.insert(
            "x-api-key",
            HeaderValue::from_str(&self.core.api_key)
                .map_err(|e| LLMError::Auth(format!("Invalid API key: {}", e)))?,
        );
        headers.insert(
            "anthropic-version",
            HeaderValue::from_static(ANTHROPIC_API_VERSION),
        );
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        request_overrides::apply_overrides_to_session_headers(
            &mut headers,
            self.core.request_overrides.as_ref(),
            endpoint,
            model,
            session_id,
        );

        Ok(headers)
    }
}

#[async_trait]
impl LLMProvider for AnthropicProvider {
    fn masking_activity(&self) -> crate::masking::Activity {
        self.core.masking_config.activity.snapshot()
    }

    fn holds_unchecked_media(&self) -> bool {
        self.core
            .masking_config
            .config
            .presets_v2
            .as_ref()
            .is_some_and(|p| p.strict)
    }

    async fn capability_loading_mode(
        &self,
        model: &str,
        required_tool: Option<&str>,
    ) -> CapabilityLoadingMode {
        let choice = self.request_tool_selection(model).await;
        if required_tool.is_some() || choice.as_ref().is_ok_and(|choice| choice.restricts_names()) {
            return CapabilityLoadingMode::LegacyFullCatalog;
        }
        if is_official_anthropic_base_url(&self.core.base_url)
            && supports_anthropic_tool_search(model)
            && choice.is_ok()
        {
            CapabilityLoadingMode::Progressive
        } else {
            CapabilityLoadingMode::StickyFallback
        }
    }

    async fn request_tool_selection(
        &self,
        model: &str,
    ) -> Result<crate::provider::RequestToolSelection> {
        request_overrides::configured_tool_selection(
            self.core.request_overrides.as_ref(),
            request_overrides::ENDPOINT_MESSAGES,
            model,
        )
    }

    async fn provider_visible_tool_footprint(
        &self,
        ir: &PromptIR,
        tools: &[ToolSchema],
        model: &str,
        required_tool: Option<&str>,
    ) -> Result<ProviderVisibleToolFootprint> {
        let mode = self.capability_loading_mode(model, required_tool).await;
        if mode != CapabilityLoadingMode::Progressive {
            let projected = tools_to_anthropic_json(tools, mode);
            if projected.is_empty() {
                return Ok(ProviderVisibleToolFootprint::default());
            }
            return Ok(ProviderVisibleToolFootprint {
                segments: vec![ProviderVisibleToolSegment::from_serializable(
                    ProviderVisibleToolSegmentKind::InitialFullDefinition,
                    &projected,
                )?],
            });
        }

        let initial = tools_to_anthropic_json(tools, mode)
            .into_iter()
            .filter(|tool| tool.get("defer_loading").and_then(Value::as_bool) != Some(true))
            .collect::<Vec<_>>();
        let mut segments = vec![ProviderVisibleToolSegment::from_serializable(
            ProviderVisibleToolSegmentKind::InitialFullDefinition,
            &initial,
        )?];
        segments.push(ProviderVisibleToolSegment::empty_marker(
            ProviderVisibleToolSegmentKind::ProviderLateBound,
        ));

        for definition in validated_anthropic_reference_definitions_in_order(
            ir.provider_transcript_groups.iter(),
            tools,
        )? {
            segments.push(ProviderVisibleToolSegment::from_serializable(
                ProviderVisibleToolSegmentKind::AnthropicToolReferenceExpansion,
                &definition,
            )?);
        }

        Ok(ProviderVisibleToolFootprint { segments })
    }

    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
    ) -> Result<LLMStream> {
        self.chat_stream_with_options(messages, tools, max_output_tokens, model, None)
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
        self.stream_messages(
            MessagesPrompt::new(messages, tools),
            max_output_tokens,
            model,
            options,
        )
        .await
    }

    /// Render the canonical [`PromptIR`] into the Anthropic wire: the structured
    /// system field rides `system_blocks` (per-block `cache_control`), and the
    /// body is `ir.body_chat()`. Anthropic re-sends the full message array each
    /// turn (the prompt-cache breakpoints absorb the stable prefix) and never uses
    /// `previous_response_id`, so the IR continuation is not consulted here. Falls
    /// back to `ir.flatten()` when there are no structured system blocks (the
    /// zero-tools path), byte-identical to the legacy lanes rendering.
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
        let required_tool = options
            .and_then(|options| options.required_tool.as_deref())
            .map(str::trim)
            .filter(|name| !name.is_empty());
        let capability_loading_mode = self.capability_loading_mode(model, required_tool).await;
        let messages = if ir.system_blocks.is_empty() {
            ir.flatten()
        } else {
            ir.body_chat()
        };
        let prompt = MessagesPrompt {
            system_blocks: &ir.system_blocks,
            native_groups: &ir.provider_transcript_groups,
            mode: capability_loading_mode,
            ..MessagesPrompt::new(&messages, tools)
        };
        self.stream_messages(prompt, max_output_tokens, model, options)
            .await
    }

    async fn list_models(&self) -> Result<Vec<String>> {
        let headers = self.build_headers(request_overrides::ENDPOINT_MODELS, None, None)?;
        let url = format!("{}/models", self.core.base_url.trim_end_matches('/'));
        model_fetcher::fetch_model_list(&self.core.client, &url, headers, "Anthropic").await
    }

    async fn list_model_info(&self) -> Result<Vec<crate::provider::ProviderModelInfo>> {
        let headers = self.build_headers(request_overrides::ENDPOINT_MODELS, None, None)?;
        let url = format!("{}/models", self.core.base_url.trim_end_matches('/'));
        let models = self
            .core
            .model_info_cache
            .get(
                &self.core.client,
                &url,
                headers,
                "Anthropic",
                model_fetcher::ModelListFormat::Messages,
            )
            .await?;
        Ok(request_overrides::bind_catalog_limits(
            models,
            self.core.request_overrides.as_ref(),
            |_| &[request_overrides::ENDPOINT_MESSAGES],
        ))
    }
}

/// Stateful parser for Anthropic SSE streaming events.
///
/// Tracks tool_use blocks by index so we can emit partial ToolCall chunks with correct id/name.
#[derive(Default)]
pub struct AnthropicStreamState {
    opening_error: Option<reqwest::StatusCode>,
    response_started: bool,
    pub(crate) completion_diagnostics: Option<crate::provider::CompletionDiagnostics>,
    tool_uses_by_index: HashMap<usize, (String, String)>, // (id, name)
    thinking_blocks_by_index: HashSet<usize>,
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
    native_blocks_by_index: HashMap<usize, Value>,
    native_input_json_by_index: HashMap<usize, String>,
    /// Thinking blocks that have received a signature delta. This ordering
    /// guard intentionally outlives native transcript invalidation so the
    /// normalized reasoning lane still rejects deltas after a signature.
    thinking_signature_indices: HashSet<usize>,
    invalid_thinking_signature_indices: HashSet<usize>,
    native_open_indices: HashSet<usize>,
    native_capture_bytes: usize,
    native_capture_invalid: bool,
    usage_snapshot: AnthropicUsageSnapshot,
}

/// Anthropic reports uncached input, cache read and cache creation as disjoint
/// fields. Keep their presence until the terminal event; omitted is not zero.
#[derive(Default)]
struct AnthropicUsageSnapshot {
    fresh_input: Option<u64>,
    cache_creation: Option<u64>,
    cache_read: Option<u64>,
    output: Option<u64>,
    reasoning: Option<u64>,
    emitted: bool,
}

impl AnthropicUsageSnapshot {
    fn observe(&mut self, event_type: &str, data: &str) {
        if !matches!(event_type, "message_start" | "message_delta") {
            return;
        }
        let Ok(value) = serde_json::from_str::<Value>(data) else {
            return;
        };
        let usage = if event_type == "message_start" {
            value
                .get("message")
                .and_then(|message| message.get("usage"))
                .or_else(|| value.get("usage"))
        } else {
            value.get("usage")
        };
        let Some(usage) = usage.and_then(Value::as_object) else {
            return;
        };
        fn update(field: &mut Option<u64>, usage: &serde_json::Map<String, Value>, key: &str) {
            if let Some(value) = usage.get(key) {
                *field = value.as_u64();
            }
        }
        update(&mut self.fresh_input, usage, "input_tokens");
        update(
            &mut self.cache_creation,
            usage,
            "cache_creation_input_tokens",
        );
        update(&mut self.cache_read, usage, "cache_read_input_tokens");
        // Output usage on message_start is an intermediate value; deltas are
        // cumulative and the last observed delta is used at message_stop.
        if event_type == "message_delta" {
            update(&mut self.output, usage, "output_tokens");
            if let Some(details) = usage.get("output_tokens_details") {
                self.reasoning = details.get("thinking_tokens").and_then(Value::as_u64);
            } else if let Some(value) = usage
                .get("thinking_tokens")
                .or_else(|| usage.get("reasoning_tokens"))
            {
                self.reasoning = value.as_u64();
            }
        }
    }

    fn take_terminal(&mut self) -> Option<LLMChunk> {
        if std::mem::replace(&mut self.emitted, true) {
            return None;
        }
        self.usage().legacy_chunk()
    }

    fn usage(&self) -> crate::types::ProviderUsageReplacement {
        let input_tokens = self.fresh_input.and_then(|fresh| {
            fresh
                .checked_add(self.cache_creation?)?
                .checked_add(self.cache_read?)
        });
        crate::types::ProviderUsageReplacement {
            input_tokens,
            output_tokens: self.output,
            reasoning_tokens: self.reasoning,
            cache_creation_input_tokens: self.cache_creation,
            cache_read_input_tokens: self.cache_read,
            ..Default::default()
        }
    }
}

pub(super) fn anthropic_response_stream(
    response: reqwest::Response,
    state: Arc<Mutex<AnthropicStreamState>>,
) -> LLMStream {
    let parser_state = Arc::clone(&state);
    let stream =
        crate::providers::common::sse::llm_stream_from_sse_multi(response, move |event, data| {
            let mut state = parser_state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if !state.response_started && event != "ping" {
                // Even an empty block start commits this stream. It may have
                // recorded provider state before emitting a normalized chunk.
                state.response_started = true;
                if event == "error" {
                    state.opening_error = stream_retry::transient_status(data);
                }
            }
            parse_anthropic_sse_event_multi(&mut state, event, data)
        });
    finish_anthropic_stream(stream, state)
}

// The Messages stop event normally publishes usage. A transport error or EOF
// can arrive first, after the provider has already reported some counters.
fn finish_anthropic_stream(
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
    /// A captured signature is replayable only when the turn produced exactly
    /// ONE `thinking` block and no `redacted_thinking`: `Message.reasoning`
    /// concatenates every block's text, and a signature covers only its own
    /// block's exact bytes — replaying a merged text under any single
    /// signature would fail Anthropic's verification (#520).
    fn thinking_signature_replayable(&self) -> bool {
        self.thinking_blocks_started == 1 && self.redacted_thinking_blocks_started == 0
    }
}

#[derive(Clone, Copy)]
enum AnthropicNativeCaptureLimit {
    BlockCount,
    TextBytes,
    ThinkingBytes,
    InputJsonBytes,
    TotalBytes,
}

impl AnthropicNativeCaptureLimit {
    const fn as_str(self) -> &'static str {
        match self {
            Self::BlockCount => "block_count",
            Self::TextBytes => "text_bytes",
            Self::ThinkingBytes => "thinking_bytes",
            Self::InputJsonBytes => "input_json_bytes",
            Self::TotalBytes => "total_bytes",
        }
    }
}

fn invalidate_anthropic_native_capture_for_limit(
    state: &mut AnthropicStreamState,
    limit: AnthropicNativeCaptureLimit,
    observed_count: usize,
    observed_bytes: usize,
) {
    // This structured event doubles as the operational metric source. Keep it
    // strictly cardinality-safe and payload-free: no fragments, paths, tool
    // arguments, schemas, thinking, or provider output belong here.
    tracing::warn!(
        metric = "anthropic_native_capture_limit_exceeded",
        limit_kind = limit.as_str(),
        observed_count,
        observed_bytes,
        "Anthropic native transcript capture exceeded its resource budget"
    );
    state.native_capture_invalid = true;
    state.native_blocks_by_index.clear();
    state.native_input_json_by_index.clear();
    state.native_open_indices.clear();
    state.native_capture_bytes = 0;
}

fn reserve_anthropic_native_capture_bytes(
    state: &mut AnthropicStreamState,
    additional_bytes: usize,
    observed_count: usize,
) -> bool {
    let Some(observed_bytes) = state.native_capture_bytes.checked_add(additional_bytes) else {
        invalidate_anthropic_native_capture_for_limit(
            state,
            AnthropicNativeCaptureLimit::TotalBytes,
            observed_count,
            usize::MAX,
        );
        return false;
    };
    if observed_bytes > ANTHROPIC_NATIVE_CAPTURE_MAX_TOTAL_BYTES {
        invalidate_anthropic_native_capture_for_limit(
            state,
            AnthropicNativeCaptureLimit::TotalBytes,
            observed_count,
            observed_bytes,
        );
        return false;
    }
    state.native_capture_bytes = observed_bytes;
    true
}

fn append_anthropic_native_string_field(block: &mut Value, field: &str, fragment: &str) -> bool {
    let Some(object) = block.as_object_mut() else {
        return false;
    };
    let value = object
        .entry(field.to_string())
        .or_insert_with(|| Value::String(String::new()));
    let Value::String(current) = value else {
        return false;
    };
    current.push_str(fragment);
    true
}

fn capture_anthropic_native_event(state: &mut AnthropicStreamState, event_type: &str, data: &str) {
    let Ok(value) = serde_json::from_str::<Value>(data) else {
        if matches!(
            event_type,
            "content_block_start" | "content_block_delta" | "content_block_stop"
        ) {
            state.native_capture_invalid = true;
        }
        return;
    };
    let index = value
        .get("index")
        .and_then(Value::as_u64)
        .and_then(|value| usize::try_from(value).ok());

    // Signature ordering protects normalized reasoning replay as well as the
    // optional native transcript. Keep tracking this small control-plane state
    // even after the native lane has exceeded a resource limit.
    if event_type == "content_block_delta" {
        if let Some(index) = index {
            if state.thinking_signature_indices.contains(&index) {
                state.native_capture_invalid = true;
                state.invalid_thinking_signature_indices.insert(index);
                state.thinking_signature.clear();
                return;
            }
            if value
                .get("delta")
                .and_then(|delta| delta.get("type"))
                .and_then(Value::as_str)
                == Some("signature_delta")
                && state.thinking_blocks_by_index.contains(&index)
            {
                state.thinking_signature_indices.insert(index);
            }
        }
    } else if event_type == "content_block_stop" {
        if let Some(index) = index {
            state.thinking_signature_indices.remove(&index);
        }
    }

    if state.native_capture_invalid {
        return;
    }
    match event_type {
        "content_block_start" => {
            let Some((index, block)) = index.zip(value.get("content_block")) else {
                state.native_capture_invalid = true;
                return;
            };
            if !state.native_open_indices.insert(index) {
                state.native_capture_invalid = true;
            }
            let supported = matches!(
                block.get("type").and_then(Value::as_str),
                Some(
                    "text"
                        | "thinking"
                        | "redacted_thinking"
                        | "server_tool_use"
                        | "tool_search_tool_result"
                        | "tool_use"
                )
            );
            if !supported {
                state.native_capture_invalid = true;
                return;
            }
            let observed_count = state.native_blocks_by_index.len().saturating_add(1);
            if observed_count > ANTHROPIC_NATIVE_CAPTURE_MAX_BLOCKS {
                invalidate_anthropic_native_capture_for_limit(
                    state,
                    AnthropicNativeCaptureLimit::BlockCount,
                    observed_count,
                    state.native_capture_bytes,
                );
                return;
            }
            let block_type = block
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let initial_field_bytes = match block_type {
                "text" => block.get("text").and_then(Value::as_str).map(str::len),
                "thinking" => block.get("thinking").and_then(Value::as_str).map(str::len),
                _ => None,
            };
            let field_limit = match block_type {
                "text" => Some((
                    AnthropicNativeCaptureLimit::TextBytes,
                    ANTHROPIC_NATIVE_CAPTURE_MAX_TEXT_BYTES_PER_BLOCK,
                )),
                "thinking" => Some((
                    AnthropicNativeCaptureLimit::ThinkingBytes,
                    ANTHROPIC_NATIVE_CAPTURE_MAX_THINKING_BYTES_PER_BLOCK,
                )),
                _ => None,
            };
            if let (Some(observed_bytes), Some((limit, max_bytes))) =
                (initial_field_bytes, field_limit)
            {
                if observed_bytes > max_bytes {
                    invalidate_anthropic_native_capture_for_limit(
                        state,
                        limit,
                        observed_count,
                        observed_bytes,
                    );
                    return;
                }
            }
            let block_bytes = serde_json::to_vec(block)
                .map(|encoded| encoded.len())
                .unwrap_or(usize::MAX);
            if !reserve_anthropic_native_capture_bytes(state, block_bytes, observed_count) {
                return;
            }
            if state
                .native_blocks_by_index
                .insert(index, block.clone())
                .is_some()
            {
                state.native_capture_invalid = true;
            }
        }
        "content_block_delta" => {
            let Some((index, delta)) = index.zip(value.get("delta")) else {
                state.native_capture_invalid = true;
                return;
            };
            if !state.native_open_indices.contains(&index) {
                state.native_capture_invalid = true;
                return;
            }
            let Some(block_type) = state
                .native_blocks_by_index
                .get(&index)
                .and_then(|block| block.get("type"))
                .and_then(Value::as_str)
                .map(str::to_string)
            else {
                state.native_capture_invalid = true;
                return;
            };
            match delta.get("type").and_then(Value::as_str) {
                Some("text_delta") if block_type == "text" => {
                    let Some(fragment) = delta.get("text").and_then(Value::as_str) else {
                        state.native_capture_invalid = true;
                        return;
                    };
                    let current_bytes = state
                        .native_blocks_by_index
                        .get(&index)
                        .and_then(|block| block.get("text"))
                        .and_then(Value::as_str)
                        .map(str::len)
                        .unwrap_or(0);
                    let observed_bytes = current_bytes.saturating_add(fragment.len());
                    if observed_bytes > ANTHROPIC_NATIVE_CAPTURE_MAX_TEXT_BYTES_PER_BLOCK {
                        invalidate_anthropic_native_capture_for_limit(
                            state,
                            AnthropicNativeCaptureLimit::TextBytes,
                            state.native_blocks_by_index.len(),
                            observed_bytes,
                        );
                        return;
                    }
                    if !reserve_anthropic_native_capture_bytes(
                        state,
                        fragment.len(),
                        state.native_blocks_by_index.len(),
                    ) {
                        return;
                    }
                    if let Some(block) = state.native_blocks_by_index.get_mut(&index) {
                        if !append_anthropic_native_string_field(block, "text", fragment) {
                            state.native_capture_invalid = true;
                        }
                    }
                }
                Some("thinking_delta") if block_type == "thinking" => {
                    let Some(fragment) = delta
                        .get("thinking")
                        .or_else(|| delta.get("text"))
                        .and_then(Value::as_str)
                    else {
                        state.native_capture_invalid = true;
                        return;
                    };
                    let current_bytes = state
                        .native_blocks_by_index
                        .get(&index)
                        .and_then(|block| block.get("thinking"))
                        .and_then(Value::as_str)
                        .map(str::len)
                        .unwrap_or(0);
                    let observed_bytes = current_bytes.saturating_add(fragment.len());
                    if observed_bytes > ANTHROPIC_NATIVE_CAPTURE_MAX_THINKING_BYTES_PER_BLOCK {
                        invalidate_anthropic_native_capture_for_limit(
                            state,
                            AnthropicNativeCaptureLimit::ThinkingBytes,
                            state.native_blocks_by_index.len(),
                            observed_bytes,
                        );
                        return;
                    }
                    if !reserve_anthropic_native_capture_bytes(
                        state,
                        fragment.len(),
                        state.native_blocks_by_index.len(),
                    ) {
                        return;
                    }
                    if let Some(block) = state.native_blocks_by_index.get_mut(&index) {
                        if !append_anthropic_native_string_field(block, "thinking", fragment) {
                            state.native_capture_invalid = true;
                        }
                    }
                }
                Some("signature_delta") if block_type == "thinking" => {
                    let Some(fragment) = delta.get("signature").and_then(Value::as_str) else {
                        state.native_capture_invalid = true;
                        return;
                    };
                    if !reserve_anthropic_native_capture_bytes(
                        state,
                        fragment.len(),
                        state.native_blocks_by_index.len(),
                    ) {
                        return;
                    }
                    if let Some(block) = state.native_blocks_by_index.get_mut(&index) {
                        if !append_anthropic_native_string_field(block, "signature", fragment) {
                            state.native_capture_invalid = true;
                        }
                    }
                }
                Some("input_json_delta")
                    if matches!(block_type.as_str(), "server_tool_use" | "tool_use") =>
                {
                    let Some(fragment) = delta.get("partial_json").and_then(Value::as_str) else {
                        state.native_capture_invalid = true;
                        return;
                    };
                    let current_bytes = state
                        .native_input_json_by_index
                        .get(&index)
                        .map(String::len)
                        .unwrap_or(0);
                    let observed_bytes = current_bytes.saturating_add(fragment.len());
                    if observed_bytes > ANTHROPIC_NATIVE_CAPTURE_MAX_INPUT_JSON_BYTES_PER_BLOCK {
                        invalidate_anthropic_native_capture_for_limit(
                            state,
                            AnthropicNativeCaptureLimit::InputJsonBytes,
                            state.native_blocks_by_index.len(),
                            observed_bytes,
                        );
                        return;
                    }
                    if !reserve_anthropic_native_capture_bytes(
                        state,
                        fragment.len(),
                        state.native_blocks_by_index.len(),
                    ) {
                        return;
                    }
                    state
                        .native_input_json_by_index
                        .entry(index)
                        .or_default()
                        .push_str(fragment);
                }
                _ => state.native_capture_invalid = true,
            }
        }
        "content_block_stop" => {
            let Some(index) = index else {
                state.native_capture_invalid = true;
                return;
            };
            if !state.native_open_indices.remove(&index) {
                state.native_capture_invalid = true;
            }
            if let Some(input) = state.native_input_json_by_index.remove(&index) {
                match serde_json::from_str::<Value>(&input) {
                    Ok(input) if input.is_object() => {
                        if let Some(block) = state.native_blocks_by_index.get_mut(&index) {
                            block["input"] = input;
                        } else {
                            state.native_capture_invalid = true;
                        }
                    }
                    _ => state.native_capture_invalid = true,
                }
            }
        }
        _ => {}
    }
}

fn take_anthropic_provider_transcript_items(state: &mut AnthropicStreamState) -> Vec<LLMChunk> {
    let mut blocks = std::mem::take(&mut state.native_blocks_by_index)
        .into_iter()
        .collect::<Vec<_>>();
    blocks.sort_by_key(|(index, _)| *index);
    let invalid = std::mem::take(&mut state.native_capture_invalid)
        || !state.native_open_indices.is_empty()
        || !state.native_input_json_by_index.is_empty();
    state.native_open_indices.clear();
    state.native_input_json_by_index.clear();
    state.thinking_signature_indices.clear();
    state.invalid_thinking_signature_indices.clear();
    state.native_capture_bytes = 0;
    if invalid
        || !blocks.iter().any(|(_, block)| {
            matches!(
                block.get("type").and_then(Value::as_str),
                Some("server_tool_use" | "tool_search_tool_result")
            )
        })
    {
        return Vec::new();
    }
    let mut items = Vec::with_capacity(blocks.len());
    for (_, payload) in blocks {
        let author = match payload.get("type").and_then(Value::as_str) {
            Some("tool_search_tool_result") => ProviderTranscriptAuthor::ToolResult,
            _ => ProviderTranscriptAuthor::Model,
        };
        let Ok(item) = ProviderTranscriptItem::try_from_payload(
            ProviderFamily::Anthropic,
            ProviderProtocol::AnthropicMessages2023_06_01,
            ProviderTranscriptOrigin::Provider,
            author,
            payload,
        ) else {
            tracing::warn!("Anthropic discovery transcript failed closed during validation");
            return Vec::new();
        };
        items.push(item);
    }
    if ProviderTranscriptGroup::validate_items(&items).is_err() {
        tracing::warn!("Anthropic discovery transcript failed closed during group validation");
        return Vec::new();
    }
    items
        .into_iter()
        .map(LLMChunk::ProviderTranscriptItem)
        .collect()
}

fn parse_anthropic_sse_event_multi(
    state: &mut AnthropicStreamState,
    event_type: &str,
    data: &str,
) -> Result<Vec<LLMChunk>> {
    capture_anthropic_native_event(state, event_type, data);
    let normalized = parse_anthropic_sse_event(state, event_type, data)?;
    let mut chunks = if event_type == "message_stop" {
        take_anthropic_provider_transcript_items(state)
    } else {
        Vec::new()
    };
    if event_type == "message_stop" {
        chunks.extend(state.usage_snapshot.take_terminal());
    }
    chunks.extend(normalized);
    Ok(chunks)
}

// Count stops, not lost replies. The runner may recover a capped attempt.
// Keep no per-model or per-session state and avoid one warning per response.
static MAX_TOKENS_STOPS: AtomicU64 = AtomicU64::new(0);

fn max_tokens_summary(stops: &AtomicU64) -> Option<u64> {
    let total = stops.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
    (total == 1 || total.is_multiple_of(32)).then_some(total)
}

/// Parse a single Anthropic SSE event into an optional [`LLMChunk`].
///
/// Returns:
/// - `Ok(Some(chunk))` for content-bearing events (text deltas, tool calls, message_stop)
/// - `Ok(None)` for non-content events (message_start, pings, etc.)
/// - `Err(_)` for malformed JSON or unexpected shapes
pub fn parse_anthropic_sse_event(
    state: &mut AnthropicStreamState,
    event_type: &str,
    data: &str,
) -> Result<Option<LLMChunk>> {
    state.usage_snapshot.observe(event_type, data);
    if matches!(event_type, "message_start" | "message_delta") {
        if let Some(diagnostics) = &state.completion_diagnostics {
            diagnostics.record_pending_usage(
                ProviderProtocol::AnthropicMessages2023_06_01,
                state.usage_snapshot.usage(),
            );
        }
    }
    match event_type {
        "ping" => Ok(None),
        "message_start" => {
            if !data.is_empty() {
                if let Ok(v) = serde_json::from_str::<Value>(data) {
                    if let Some(usage) = v
                        .get("message")
                        .and_then(|m| m.get("usage"))
                        .or_else(|| v.get("usage"))
                        .and_then(|u| u.as_object())
                    {
                        let cache_creation = usage
                            .get("cache_creation_input_tokens")
                            .and_then(|v| v.as_u64())
                            .unwrap_or(0);
                        let cache_read = usage
                            .get("cache_read_input_tokens")
                            .and_then(|v| v.as_u64())
                            .unwrap_or(0);
                        // Non-cached fresh input — reported once, here in
                        // message_start. Disjoint from the two cache counts.
                        let input_tokens = usage
                            .get("input_tokens")
                            .and_then(|v| v.as_u64())
                            .unwrap_or(0);
                        if cache_creation > 0 || cache_read > 0 || input_tokens > 0 {
                            tracing::info!(
                                "Anthropic stream message_start input={} cache_creation={} cache_read={}",
                                input_tokens,
                                cache_creation,
                                cache_read,
                            );
                            return Ok(Some(LLMChunk::CacheUsage {
                                cache_creation_input_tokens: cache_creation,
                                cache_read_input_tokens: cache_read,
                                input_tokens,
                            }));
                        }
                    }
                }
            }
            Ok(None)
        }
        "message_delta" => {
            if !data.is_empty() {
                if let Some(diagnostics) = &state.completion_diagnostics {
                    diagnostics.observe_sse(event_type, data);
                }
                match serde_json::from_str::<Value>(data) {
                    Ok(v) => {
                        if let Some(stop_reason) = v
                            .get("delta")
                            .and_then(|delta| delta.get("stop_reason"))
                            .and_then(|reason| reason.as_str())
                        {
                            if stop_reason == "max_tokens" {
                                if let Some(total) = max_tokens_summary(&MAX_TOKENS_STOPS) {
                                    tracing::warn!(
                                        max_tokens_stops = total,
                                        "Anthropic streams stopped at the output limit since startup"
                                    );
                                }
                            } else {
                                tracing::debug!(stop_reason_hash = %log_identity(stop_reason), "Anthropic stream stop reason");
                            }
                        }

                        if let Some(usage) = v.get("usage").and_then(|u| u.as_object()) {
                            let output_tokens =
                                usage.get("output_tokens").and_then(|value| value.as_u64());
                            let thinking_tokens = usage
                                .get("thinking_tokens")
                                .and_then(|value| value.as_u64())
                                .or_else(|| {
                                    usage
                                        .get("reasoning_tokens")
                                        .and_then(|value| value.as_u64())
                                });
                            let cache_creation = usage
                                .get("cache_creation_input_tokens")
                                .and_then(|value| value.as_u64())
                                .unwrap_or(0);
                            let cache_read = usage
                                .get("cache_read_input_tokens")
                                .and_then(|value| value.as_u64())
                                .unwrap_or(0);
                            let input_tokens = usage
                                .get("input_tokens")
                                .and_then(|value| value.as_u64())
                                .unwrap_or(0);

                            if let Some(thinking_tokens) = thinking_tokens {
                                state.saw_thinking_signal = true;
                                tracing::info!(
                                    "Anthropic stream usage output_tokens={} thinking_tokens={}",
                                    output_tokens.unwrap_or(0),
                                    thinking_tokens
                                );
                            } else if let Some(output_tokens) = output_tokens {
                                tracing::debug!(
                                    "Anthropic stream usage output_tokens={output_tokens}"
                                );
                            }

                            // Emit CacheUsage if any cache activity. input_tokens
                            // is normally only present in message_start; pass it
                            // through if a delta echoes it (the handler de-dups).
                            if cache_creation > 0 || cache_read > 0 {
                                return Ok(Some(LLMChunk::CacheUsage {
                                    cache_creation_input_tokens: cache_creation,
                                    cache_read_input_tokens: cache_read,
                                    input_tokens,
                                }));
                            }

                            // Emit UsageSummary with output/thinking tokens.
                            if let Some(output_tokens) = output_tokens {
                                return Ok(Some(LLMChunk::UsageSummary {
                                    output_tokens,
                                    thinking_tokens: thinking_tokens.unwrap_or(0),
                                }));
                            }
                        }
                    }
                    Err(error) => {
                        tracing::debug!(
                            "Failed to parse Anthropic message_delta payload for logging: error_kind={:?} payload_len={}",
                            error.classify(),
                            data.len()
                        );
                    }
                }
            }
            Ok(None)
        }
        "message_stop" => {
            if state.request_thinking_enabled || state.saw_thinking_signal {
                tracing::info!(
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
                tracing::warn!(
                    open_tool_count = state.tool_uses_by_index.len(),
                    "Anthropic message_stop received with open tool_use blocks (possible incomplete tool arguments)"
                );
                state.tool_uses_by_index.clear();
            }

            state.thinking_blocks_by_index.clear();
            Ok(Some(LLMChunk::Done))
        }
        "error" => Err(LLMError::Api(format!("Anthropic error event: {data}"))),
        "content_block_start" => {
            if data.is_empty() {
                return Ok(None);
            }

            let v: Value = serde_json::from_str(data)?;
            // Tolerate benign shape deviations (common with Anthropic→OpenAI
            // aggregators): skip the malformed event instead of returning a
            // stream error, which would discard the whole already-streamed
            // assistant turn. (#237)
            let Some(index) = v.get("index").and_then(|i| i.as_u64()) else {
                tracing::warn!(
                    "Anthropic content_block_start missing index; skipping payload_len={}",
                    data.len()
                );
                return Ok(None);
            };
            let Some(content_block) = v.get("content_block") else {
                tracing::warn!(
                    "Anthropic content_block_start missing content_block; skipping index={} payload_len={}",
                    index,
                    data.len()
                );
                return Ok(None);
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
                state.thinking_blocks_by_index.insert(index);
                tracing::info!(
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
                    return Ok(Some(LLMChunk::ReasoningSignature(String::new())));
                }
                return Ok(None);
            }

            if block_type != "tool_use" {
                return Ok(None);
            }

            let Some(id) = content_block.get("id").and_then(|s| s.as_str()) else {
                tracing::warn!(
                    "Anthropic tool_use content_block missing id; skipping index={} payload_len={}",
                    index,
                    data.len()
                );
                return Ok(None);
            };
            let Some(name) = content_block.get("name").and_then(|s| s.as_str()) else {
                tracing::warn!(
                    "Anthropic tool_use content_block missing name; skipping index={} payload_len={}",
                    index,
                    data.len()
                );
                return Ok(None);
            };

            let index = index as usize;
            state
                .tool_uses_by_index
                .insert(index, (id.to_string(), name.to_string()));
            tracing::debug!(
                "Anthropic tool_use started: index={}, tool_call_hash={}, tool_name_hash={}",
                index,
                log_identity(id),
                log_identity(name)
            );

            Ok(Some(LLMChunk::ToolCalls(vec![bamboo_domain::ToolCall {
                id: id.to_string(),
                tool_type: "function".to_string(),
                function: bamboo_domain::FunctionCall {
                    name: name.to_string(),
                    arguments: String::new(),
                },
            }])))
        }
        "content_block_delta" => {
            if data.is_empty() {
                return Ok(None);
            }

            let v: Value = serde_json::from_str(data)?;
            if let Some(diagnostics) = state
                .completion_diagnostics
                .as_ref()
                .filter(|diagnostics| diagnostics.observes_single_answer())
            {
                diagnostics.observe_event(event_type, &v);
            }
            let Some(delta) = v.get("delta") else {
                return Ok(None);
            };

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
                    Ok(Some(LLMChunk::Token(text.to_string())))
                }
                "input_json_delta" => {
                    // Skip (don't abort the turn) on benign deviations — e.g. an
                    // aggregator streaming an input_json_delta for an index it
                    // never announced via content_block_start. (#237)
                    let Some(index) = v.get("index").and_then(|i| i.as_u64()) else {
                        tracing::warn!(
                            "Anthropic input_json_delta missing index; skipping payload_len={} partial_len={}",
                            data.len(),
                            delta
                                .get("partial_json")
                                .and_then(|value| value.as_str())
                                .map(str::len)
                                .unwrap_or(0)
                        );
                        return Ok(None);
                    };
                    let partial = delta
                        .get("partial_json")
                        .and_then(|p| p.as_str())
                        .unwrap_or_default();

                    let index = index as usize;
                    if state
                        .native_blocks_by_index
                        .get(&index)
                        .and_then(|block| block.get("type"))
                        .and_then(Value::as_str)
                        == Some("server_tool_use")
                    {
                        // Tool-search server calls are persisted through the
                        // native lane, not normalized into an executable host
                        // ToolCall. Their partial arguments may contain paths or
                        // search terms, so do not route them through the legacy
                        // "unannounced tool_use" warning that prints raw data.
                        return Ok(None);
                    }
                    let Some((id, name)) = state.tool_uses_by_index.get(&index) else {
                        tracing::warn!(
                            "Anthropic input_json_delta for unannounced tool_use index {index}; skipping payload_len={} partial_len={}",
                            data.len(),
                            partial.len()
                        );
                        return Ok(None);
                    };
                    tracing::trace!(
                        "Anthropic tool_use input_json_delta: index={}, tool_call_hash={}, tool_name_hash={}, chunk_len={}",
                        index,
                        log_identity(id),
                        log_identity(name),
                        partial.len()
                    );

                    Ok(Some(LLMChunk::ToolCalls(vec![bamboo_domain::ToolCall {
                        id: id.clone(),
                        tool_type: "function".to_string(),
                        function: bamboo_domain::FunctionCall {
                            name: name.clone(),
                            arguments: partial.to_string(),
                        },
                    }])))
                }
                "thinking_delta" => {
                    let Some(index) = v.get("index").and_then(|i| i.as_u64()) else {
                        return Ok(None);
                    };
                    let index = index as usize;

                    if state.thinking_blocks_by_index.contains(&index) {
                        state.saw_thinking_signal = true;
                        let delta_len = delta
                            .get("thinking")
                            .and_then(|value| value.as_str())
                            .map(str::len)
                            .or_else(|| {
                                delta
                                    .get("text")
                                    .and_then(|value| value.as_str())
                                    .map(str::len)
                            })
                            .unwrap_or(0);
                        state.thinking_chars_streamed =
                            state.thinking_chars_streamed.saturating_add(delta_len);
                        tracing::trace!(
                            "Anthropic thinking_delta: index={}, chunk_len={}",
                            index,
                            delta_len
                        );

                        let reasoning_chunk = delta
                            .get("thinking")
                            .and_then(|value| value.as_str())
                            .or_else(|| delta.get("text").and_then(|value| value.as_str()))
                            .unwrap_or("");
                        if !reasoning_chunk.is_empty() {
                            return Ok(Some(LLMChunk::ReasoningToken(reasoning_chunk.to_string())));
                        }
                    }
                    Ok(None)
                }
                "signature_delta" => {
                    // Provider-minted signature over the thinking block's exact
                    // text — required to replay the block to real Anthropic
                    // (#520). Accumulate defensively (the real API delivers it
                    // in one delta); emitted at this block's content_block_stop.
                    let Some(index) = v.get("index").and_then(|i| i.as_u64()) else {
                        return Ok(None);
                    };
                    let index = index as usize;
                    if state.invalid_thinking_signature_indices.contains(&index) {
                        state.thinking_signature.clear();
                        return Ok(None);
                    }
                    if state.thinking_blocks_by_index.contains(&index) {
                        if let Some(signature) = delta.get("signature").and_then(|s| s.as_str()) {
                            state.thinking_signature.push_str(signature);
                        }
                    }
                    Ok(None)
                }
                _ => Ok(None),
            }
        }
        "content_block_stop" => {
            // Keep memory bounded: once a content block is complete, we don't need its id/name.
            if data.is_empty() {
                return Ok(None);
            }

            let v: Value = serde_json::from_str(data)?;
            if let Some(index) = v.get("index").and_then(|i| i.as_u64()) {
                let index = index as usize;
                state.tool_uses_by_index.remove(&index);
                let was_thinking_block = state.thinking_blocks_by_index.remove(&index);
                if state.invalid_thinking_signature_indices.remove(&index) {
                    let signature_was_emitted = state.thinking_signature_emitted;
                    state.thinking_signature_emitted = false;
                    state.thinking_signature.clear();
                    return Ok(
                        signature_was_emitted.then(|| LLMChunk::ReasoningSignature(String::new()))
                    );
                }
                // The turn's single thinking block just closed with a captured
                // signature → surface it so the engine can persist it alongside
                // the accumulated reasoning text (#520). Multi-block/redacted
                // turns never emit (and retract on the extra block's start).
                if was_thinking_block
                    && !state.thinking_signature_emitted
                    && !state.thinking_signature.is_empty()
                    && state.thinking_signature_replayable()
                {
                    state.thinking_signature_emitted = true;
                    return Ok(Some(LLMChunk::ReasoningSignature(
                        state.thinking_signature.clone(),
                    )));
                }
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
#[path = "tests/provider.rs"]
mod anthropic_provider_tests;
#[cfg(test)]
#[path = "tests/edge_cases.rs"]
mod anthropic_request_building_edge_cases;
#[cfg(test)]
#[path = "tests/stream.rs"]
mod anthropic_stream_parse;
#[cfg(test)]
#[path = "tests/cache.rs"]
mod cache_tests;
#[cfg(test)]
#[path = "tests/capture.rs"]
mod capture_tests;
#[cfg(test)]
#[path = "tests/fixtures.rs"]
mod fixtures;
#[cfg(test)]
#[path = "tests/messages.rs"]
mod messages_tests;
#[cfg(test)]
#[path = "tests/replay.rs"]
mod replay_tests;
#[cfg(test)]
mod retry_tests;
#[cfg(test)]
#[path = "tests/tool_discovery.rs"]
mod tool_discovery_tests;
