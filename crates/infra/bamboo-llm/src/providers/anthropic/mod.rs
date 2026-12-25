//! Anthropic provider and request-building helpers.

pub mod api_types;
mod cache;
mod capture;
pub mod conversion;
#[cfg(feature = "litellm-wire-types")]
mod litellm;
mod replay;
mod request;
mod sse;
pub mod stream;
mod stream_retry;
mod tool_input;
mod tools;
mod transport;
mod turns;
mod usage;

pub use api_types::*;
pub use conversion::{
    convert_complete_request, convert_complete_response, convert_messages_request,
    convert_messages_response, format_model_display_name,
};
pub(super) use request::build_anthropic_proxy_request;
#[cfg(feature = "litellm-wire-types")]
pub(super) use request::finalize_litellm_anthropic_proxy_request;
pub use request::{
    build_anthropic_request, build_anthropic_request_with_cache,
    build_anthropic_request_with_cache_blocks,
};
pub(super) use sse::anthropic_response_stream;
pub use sse::{parse_anthropic_sse_event, AnthropicStreamState};
pub use stream::{
    format_sse_data, format_sse_event, map_completion_stream_chunk, AnthropicStreamAdapter,
};
pub use tools::validated_anthropic_loaded_tool_names;
pub(crate) use tools::{apply_required_tool_choice, tools_to_anthropic_json};

use super::ProviderCore;
use crate::cache::{CacheTtl, PromptCachePlan};
use crate::prompt_ir::PromptIR;
use crate::provider::{
    LLMError, LLMProvider, LLMRequestOptions, LLMStream, ProviderVisibleToolFootprint,
    ProviderVisibleToolSegment, ProviderVisibleToolSegmentKind, Result,
};
use crate::providers::common::{model_fetcher, request_overrides};
use crate::types::LLMChunk;
use async_trait::async_trait;
use bamboo_config::{KeywordMaskingConfig, RequestOverridesConfig};
use bamboo_domain::{CapabilityLoadingMode, Message, ReasoningEffort, ToolSchema};
use request::MessagesPrompt;
use reqwest::{header::HeaderMap, Client};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use tools::{supports_anthropic_tool_search, validated_anthropic_reference_definitions_in_order};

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

#[cfg(test)]
#[path = "tests/fixtures.rs"]
mod fixtures;
#[cfg(test)]
mod retry_tests;
#[cfg(test)]
mod tests;
