//! OpenAI API provider implementation.
//!
//! This module integrates with OpenAI's Responses and Chat Completions APIs,
//! including support for streaming responses and function calling.

mod cache_usage;
mod execution;
mod stream;
use execution::Inference;

const LOG_TARGET: &str = module_path!();

use super::ProviderCore;
use crate::providers::common::log_identity;
use async_trait::async_trait;
use reqwest::{
    header::{HeaderMap, HeaderValue, AUTHORIZATION},
    Client,
};
use serde_json::{json, Value};

use crate::prompt_ir::{PromptIR, SegmentRole};
use crate::provider::{
    LLMError, LLMProvider, LLMRequestOptions, LLMStream, ProviderVisibleToolFootprint,
    ProviderVisibleToolSegment, ProviderVisibleToolSegmentKind, ResponsesRequestOptions, Result,
};
#[cfg(test)]
use crate::types::LLMChunk;
use bamboo_config::{KeywordMaskingConfig, OpenAiWireProtocol, RequestOverridesConfig};
use bamboo_domain::{
    CapabilityLoadingMode, ContextBlockType, Message, ReasoningEffort, ToolSchema,
};

use super::common::model_fetcher;
#[cfg(feature = "litellm-wire-types")]
use super::common::openai_compat::build_litellm_chat_body;
use super::common::openai_compat::{build_openai_compat_body, tools_to_openai_compat_json};
use super::common::openai_responses::{
    supports_openai_explicit_prompt_cache,
    tools_to_progressive_responses_deferred_descriptors_json,
    tools_to_progressive_responses_footprint_json, tools_to_responses_json, ResponsesSseParser,
    ResponsesToolSearchExecution, ResponsesWirePrefixTracker,
};
use super::common::request_overrides;

/// A reference to the Chat endpoint in an unrelated parameter error is
/// insufficient. Look for an instruction to use it or an explicit requirement.
fn requests_chat_completions(body: &str) -> bool {
    let parsed = serde_json::from_str::<Value>(body).ok();
    let message = match parsed.as_ref() {
        Some(value) => {
            let error = value.get("error").unwrap_or(value);
            if error
                .get("param")
                .and_then(Value::as_str)
                .is_some_and(|param| !param.is_empty() && param != "model")
            {
                return false;
            }
            error
                .get("message")
                .unwrap_or(error)
                .as_str()
                .unwrap_or_default()
        }
        None => body,
    };
    let lower = message.to_ascii_lowercase();
    lower
        .split(['.', ';', ':', '\n', '?', '!'])
        .any(|sentence| {
            let sentence = sentence.trim();
            let target = [
                "use ",
                "please use ",
                "did you mean to use ",
                "this model only supports ",
                "this model requires ",
                "this model is only supported on ",
                "only supports ",
            ]
            .into_iter()
            .find_map(|prefix| sentence.strip_prefix(prefix));
            let Some(target) = target else { return false };
            let target = target.strip_prefix("the ").unwrap_or(target);
            let target = target.strip_suffix(" instead").unwrap_or(target);
            let target = target
                .strip_suffix(" endpoint")
                .or_else(|| target.strip_suffix(" api"))
                .unwrap_or(target);
            matches!(
                target.trim_matches('`'),
                "chat completions"
                    | "chat_completions"
                    | "/chat/completions"
                    | "v1/chat/completions"
                    | "/v1/chat/completions"
            )
        })
}

/// OpenAI model ID shared by first-run setup and the model's protocol rules.
pub const GPT_6_3_ASTRA: &str = "gpt-6.3-astra";

/// OpenAI API provider for Responses and Chat Completions.
pub struct OpenAIProvider {
    core: ProviderCore,
    #[cfg(feature = "litellm-wire-types")]
    litellm_chat_messages: bool,
    #[cfg(feature = "litellm-wire-types")]
    litellm_responses_events: bool,
    responses_only_models: Vec<String>,
    wire_protocol: OpenAiWireProtocol,
    pinned_inference_client: Option<Client>,
    tool_search_execution: Option<ResponsesToolSearchExecution>,
    explicit_prompt_cache: bool,
    wire_prefix_tracker: ResponsesWirePrefixTracker,
}

const OUTPUT_LIMIT_TARGET: &str = "bamboo_llm::openai_output_limits";

/// Observe each request builder after overrides and any retry correction.
/// Report the actual fields separately, without inferring server precedence.
fn observe_output_limits(
    protocol: &'static str,
    body: &Value,
    planned: Option<u32>,
    session: &str,
    purpose: &str,
) {
    if !tracing::enabled!(target: OUTPUT_LIMIT_TARGET, tracing::Level::DEBUG) {
        return;
    }
    let fields =
        ["max_tokens", "max_completion_tokens", "max_output_tokens"].map(|name| body.get(name));
    let mut present = fields.iter().flatten();
    let state = match (present.next(), present.next()) {
        (None, _) => "omitted",
        (_, Some(_)) => "multiple",
        (Some(value), None) if value.as_u64().is_some_and(|n| n > 0) => "present",
        _ => "invalid",
    };
    let [legacy, completion, output] = fields.map(|field| field.and_then(Value::as_u64));
    tracing::debug!(
        target: OUTPUT_LIMIT_TARGET,
        protocol,
        session_hash = %log_identity(session),
        purpose_hash = %log_identity(purpose),
        planned_max_output_tokens = planned,
        wire_limit_state = state,
        wire_max_tokens = legacy,
        wire_max_completion_tokens = completion,
        wire_max_output_tokens = output,
        "OpenAI output limit"
    );
}

impl OpenAIProvider {
    pub(crate) const DEFAULT_BASE_URL: &'static str = "https://api.openai.com/v1";

    /// Only log known effort labels from the final request body. Overrides can
    /// contain arbitrary values, which must not be copied into payload-free logs.
    fn wire_reasoning_effort_label(body: &Value, pointer: &str) -> &'static str {
        match body.pointer(pointer) {
            None => "unset",
            Some(value) => value
                .as_str()
                .and_then(ReasoningEffort::parse)
                .map(ReasoningEffort::as_str)
                .unwrap_or("invalid"),
        }
    }

    /// Creates a new OpenAI provider with an API key.
    pub fn new(api_key: impl Into<String>) -> Self {
        Self::from_core(ProviderCore::new(api_key, Self::DEFAULT_BASE_URL))
    }

    pub(crate) fn from_core(core: ProviderCore) -> Self {
        Self {
            core,
            #[cfg(feature = "litellm-wire-types")]
            litellm_chat_messages: false,
            #[cfg(feature = "litellm-wire-types")]
            litellm_responses_events: false,
            responses_only_models: vec![],
            wire_protocol: OpenAiWireProtocol::Legacy,
            pinned_inference_client: None,
            tool_search_execution: None,
            explicit_prompt_cache: true,
            wire_prefix_tracker: ResponsesWirePrefixTracker::default(),
        }
    }

    /// Configure keyword masking applied as a last-moment scan of every outbound
    /// request body (see [`crate::masking`]).
    pub fn with_masking(mut self, masking_config: KeywordMaskingConfig) -> Self {
        self.core.masking_config = masking_config.into();
        self
    }

    /// Sets a custom base URL (e.g., for proxies or alternative endpoints).
    pub fn with_base_url(mut self, url: impl Into<String>) -> Self {
        self.core.base_url = url.into();
        self
    }

    /// Overrides the internal HTTP client (e.g., to enable a proxy).
    pub fn with_client(mut self, client: Client) -> Self {
        self.core.client = client;
        self
    }

    /// Use the pinned LiteLLM message types for Chat Completions requests.
    #[cfg(feature = "litellm-wire-types")]
    pub fn with_litellm_chat_messages(mut self) -> Self {
        self.litellm_chat_messages = true;
        self
    }

    /// Decode Responses SSE envelopes and function calls with the pinned types.
    #[cfg(feature = "litellm-wire-types")]
    pub fn with_litellm_responses_events(mut self) -> Self {
        self.litellm_responses_events = true;
        self
    }

    /// Select Bamboo's original Chat and Responses wire adapters.
    #[cfg(feature = "litellm-wire-types")]
    pub fn without_litellm_wire_types(mut self) -> Self {
        self.litellm_chat_messages = false;
        self.litellm_responses_events = false;
        self
    }

    fn responses_sse_parser(
        &self,
        model: &str,
        reasoning_effort: Option<ReasoningEffort>,
        retain_protocol_events: bool,
    ) -> ResponsesSseParser {
        let parser = ResponsesSseParser::new_with_context("OpenAI", model, reasoning_effort)
            .with_protocol_events(retain_protocol_events);
        #[cfg(feature = "litellm-wire-types")]
        if self.litellm_responses_events {
            return parser.with_litellm_wire_types();
        }
        parser
    }

    /// Pin inference without changing redirect behavior for model discovery.
    pub(crate) fn with_pinned_inference_protocol(
        mut self,
        protocol: OpenAiWireProtocol,
        client: Client,
    ) -> Self {
        debug_assert_ne!(protocol, OpenAiWireProtocol::Legacy);
        self.wire_protocol = protocol;
        self.pinned_inference_client = Some(client);
        self
    }

    fn inference_client(&self) -> &Client {
        self.pinned_inference_client
            .as_ref()
            .unwrap_or(&self.core.client)
    }

    fn pinned_redirect_error(&self, status: reqwest::StatusCode) -> Option<LLMError> {
        (self.pinned_inference_client.is_some() && status.is_redirection()).then(|| {
            LLMError::RequestFailed(format!(
                "The pinned OpenAI inference endpoint returned HTTP {status}. Redirects are disabled for explicit protocols; configure the final base URL."
            ))
        })
    }

    fn responses_error(&self, status: reqwest::StatusCode, body: &str) -> LLMError {
        if self.wire_protocol == OpenAiWireProtocol::Responses
            && matches!(status.as_u16(), 400 | 404 | 405 | 409 | 415 | 422)
            && requests_chat_completions(body)
        {
            return LLMError::RequestFailed(
                "This provider instance is pinned to responses, but the upstream requires Chat Completions. Select chat_completions explicitly for this instance or choose a model that supports Responses.".into(),
            );
        }
        LLMError::Api(format!("HTTP {status}: {body}"))
    }

    /// Configure models that must use Responses API upstream in legacy mode.
    pub fn with_responses_only_models(mut self, models: Vec<String>) -> Self {
        self.responses_only_models = models;
        self
    }

    /// Select whether native Responses tool search runs at OpenAI or in Bamboo.
    /// Leaving this unset keeps the provider on the legacy full-catalog path.
    pub fn with_tool_search_execution(mut self, execution: ResponsesToolSearchExecution) -> Self {
        self.tool_search_execution = Some(execution);
        self
    }

    /// Retained for callers using the old setting. Agent requests on
    /// compatibility routes always use on-demand tool loading.
    pub fn with_sticky_tool_loading(self, _enabled: bool) -> Self {
        self
    }

    /// Configure default reasoning effort for requests sent through this provider.
    pub fn with_reasoning_effort(mut self, effort: Option<ReasoningEffort>) -> Self {
        self.core.default_reasoning_effort = effort;
        self
    }

    /// Enable or disable Bamboo-generated GPT-5.6+ prompt-cache
    /// controls for this provider instance.
    ///
    /// Disabling this does not remove a caller-supplied `prompt_cache_key`, so
    /// compatible upstreams can continue using their implicit prompt cache.
    pub fn with_explicit_prompt_cache(mut self, enabled: bool) -> Self {
        self.explicit_prompt_cache = enabled;
        self
    }

    /// Configure request overrides for this provider.
    pub fn with_request_overrides(mut self, overrides: Option<RequestOverridesConfig>) -> Self {
        self.core.request_overrides = overrides;
        self
    }

    fn build_headers(
        &self,
        endpoint: &str,
        model: Option<&str>,
        session_id: Option<&str>,
    ) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {}", self.core.api_key))
                .map_err(|e| LLMError::Auth(format!("Invalid API key: {}", e)))?,
        );
        request_overrides::apply_overrides_to_session_headers(
            &mut headers,
            self.core.request_overrides.as_ref(),
            endpoint,
            model,
            session_id,
        );
        Ok(headers)
    }

    fn build_chat_completions_body(
        &self,
        model: &str,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        reasoning_effort: Option<ReasoningEffort>,
        parallel_tool_calls: Option<bool>,
    ) -> Value {
        #[cfg(feature = "litellm-wire-types")]
        if self.litellm_chat_messages {
            return build_litellm_chat_body(
                model,
                messages,
                tools,
                None,
                max_output_tokens,
                reasoning_effort,
                parallel_tool_calls,
            );
        }
        build_openai_compat_body(
            model,
            messages,
            tools,
            None,
            max_output_tokens,
            reasoning_effort,
            parallel_tool_calls,
        )
    }

    fn matches_model_pattern(pattern: &str, model: &str) -> bool {
        let p = pattern.trim().to_ascii_lowercase();
        if p.is_empty() {
            return false;
        }

        let m = model.trim().to_ascii_lowercase();

        // Support a single trailing wildcard for simple prefix matching: "gpt-5*"
        if let Some(prefix) = p.strip_suffix('*') {
            return m.starts_with(prefix);
        }

        m == p
    }

    fn observe_responses_wire(
        &self,
        body: &Value,
        responses_options: Option<&ResponsesRequestOptions>,
        session_log_id: &str,
    ) {
        let diagnostic = self.wire_prefix_tracker.observe_final_body(
            body,
            responses_options.and_then(|options| options.prefix_epoch),
            responses_options
                .and_then(|options| options.prefix_reset_reason)
                .map(bamboo_domain::ModelContextResetReason::as_str),
        );
        tracing::info!(
            "[session_hash={}] Responses wire prefix: relation={} epoch={} reset_reason={} cache_key_hash={} top_level_hash={} input_items={} previous_input_items={} first_divergent_item={} first_divergent_type_hash={} final_cumulative_hash={}",
            log_identity(session_log_id),
            diagnostic.relation.as_str(),
            diagnostic
                .prefix_epoch
                .map(|epoch| epoch.to_string())
                .unwrap_or_else(|| "none".to_string()),
            diagnostic.reset_reason.as_deref().unwrap_or("none"),
            diagnostic.cache_key_sha256.as_deref().unwrap_or("absent"),
            diagnostic.top_level_sha256,
            diagnostic.input_item_count,
            diagnostic
                .previous_input_item_count
                .map(|count| count.to_string())
                .unwrap_or_else(|| "none".to_string()),
            diagnostic
                .first_divergent_item
                .map(|index| index.to_string())
                .unwrap_or_else(|| "none".to_string()),
            diagnostic
                .first_divergent_type
                .as_deref()
                .map(log_identity)
                .unwrap_or_else(|| "none".to_string()),
            diagnostic
                .cumulative_item_sha256
                .last()
                .map(String::as_str)
                .unwrap_or("empty"),
        );
    }

    fn uses_responses_api(&self, model: &str) -> bool {
        match self.wire_protocol {
            OpenAiWireProtocol::ChatCompletions => false,
            OpenAiWireProtocol::Responses => true,
            // Astra requires Responses for tool calls. Choose the same protocol
            // for the whole conversation, including turns without tools.
            OpenAiWireProtocol::Legacy if model == GPT_6_3_ASTRA => true,
            OpenAiWireProtocol::Legacy => self
                .responses_only_models
                .iter()
                .any(|p| Self::matches_model_pattern(p, model)),
        }
    }

    fn is_official_base_url(&self) -> bool {
        let normalized = self.core.base_url.trim_end_matches('/');
        normalized.eq_ignore_ascii_case("https://api.openai.com")
            || normalized.eq_ignore_ascii_case("https://api.openai.com/v1")
    }

    fn uses_native_chat_token_limit(&self) -> bool {
        reqwest::Url::parse(&self.core.base_url).is_ok_and(|url| {
            url.scheme() == "https"
                && url.host_str().is_some_and(|host| {
                    host == "api.openai.com" || host.ends_with(".openai.azure.com")
                })
        })
    }

    fn uses_legacy_compression_limit(&self, model: &str) -> bool {
        !self.uses_responses_api(model)
            && !self.uses_native_chat_token_limit()
            && self.core.default_reasoning_effort.is_none()
            && !request_overrides::chat_completions_controls_overridden(
                self.core.request_overrides.as_ref(),
                model,
            )
            && !crate::retry::work_request_budget_active()
    }
}

#[async_trait]
impl LLMProvider for OpenAIProvider {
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

    async fn request_tool_selection(
        &self,
        model: &str,
    ) -> Result<crate::provider::RequestToolSelection> {
        let endpoint = if self.uses_responses_api(model) {
            request_overrides::ENDPOINT_RESPONSES
        } else {
            request_overrides::ENDPOINT_CHAT_COMPLETIONS
        };
        request_overrides::configured_tool_selection(
            self.core.request_overrides.as_ref(),
            endpoint,
            model,
        )
    }

    async fn uses_client_tool_search(&self) -> bool {
        self.tool_search_execution == Some(ResponsesToolSearchExecution::Client)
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
        if choice.is_ok()
            && self.tool_search_execution.is_some()
            && self.is_official_base_url()
            && self.uses_responses_api(model)
        {
            CapabilityLoadingMode::Progressive
        } else {
            CapabilityLoadingMode::StickyFallback
        }
    }

    async fn provider_visible_tool_footprint(
        &self,
        _ir: &PromptIR,
        tools: &[ToolSchema],
        model: &str,
        required_tool: Option<&str>,
    ) -> Result<ProviderVisibleToolFootprint> {
        let mode = self.capability_loading_mode(model, required_tool).await;
        let (projected, deferred_descriptors, late_bound) = if self.uses_responses_api(model) {
            match mode {
                CapabilityLoadingMode::Progressive => {
                    let execution = self
                        .tool_search_execution
                        .unwrap_or(ResponsesToolSearchExecution::Client);
                    (
                        tools_to_progressive_responses_footprint_json(tools, execution),
                        tools_to_progressive_responses_deferred_descriptors_json(tools, execution),
                        true,
                    )
                }
                CapabilityLoadingMode::LegacyFullCatalog
                | CapabilityLoadingMode::StickyFallback
                | CapabilityLoadingMode::StickyFallbackForRootChat => {
                    (tools_to_responses_json(tools), Vec::new(), false)
                }
            }
        } else {
            (tools_to_openai_compat_json(tools), Vec::new(), false)
        };
        if projected.is_empty() {
            return Ok(ProviderVisibleToolFootprint::default());
        }
        let mut segments = vec![ProviderVisibleToolSegment::from_serializable(
            ProviderVisibleToolSegmentKind::InitialFullDefinition,
            &projected,
        )?];
        if !deferred_descriptors.is_empty() {
            segments.push(ProviderVisibleToolSegment::from_serializable(
                ProviderVisibleToolSegmentKind::InitialDeferredDescriptor,
                &deferred_descriptors,
            )?);
        }
        if late_bound {
            segments.push(ProviderVisibleToolSegment::empty_marker(
                ProviderVisibleToolSegmentKind::ProviderLateBound,
            ));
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
        let mut responses = ir.responses_request_options(effective_options.responses.as_ref());
        if self.explicit_prompt_cache
            && effective_options.request_purpose.as_deref() == Some("agent_loop")
            && supports_openai_explicit_prompt_cache(model)
            && ir.continuation.is_none()
            && responses.raw_input_with_cache_breakpoints.is_none()
            && effective_options.cache.as_ref().is_some_and(|plan| {
                let [guide_id] = plan.breakpoint_message_ids.as_slice() else {
                    return false;
                };
                ir.run(SegmentRole::StablePrefix).iter().any(|message| {
                    &message.id == guide_id
                        && message
                            .metadata
                            .as_ref()
                            .and_then(|metadata| metadata.pointer("/bamboo_context_block/type"))
                            .and_then(Value::as_str)
                            == Some(ContextBlockType::ToolGuide.as_str())
                })
            })
        {
            // Keep the fixed guide breakpoint and let OpenAI also place a
            // breakpoint at the latest eligible conversation boundary.
            let cache_options = responses
                .prompt_cache_options
                .get_or_insert_with(|| json!({}));
            if let Some(policy) = cache_options.as_object_mut() {
                policy.entry("mode").or_insert_with(|| json!("implicit"));
            }
        }
        effective_options.responses = Some(responses);

        // Chat-Completions models keep the existing route. If that route later
        // falls back to /responses after an upstream error, it also deliberately
        // stays Legacy because the model was not explicitly configured for the
        // native search contract.
        if !self.uses_responses_api(model) {
            return self
                .chat_stream_with_options(
                    &messages,
                    tools,
                    max_output_tokens,
                    model,
                    Some(&effective_options),
                )
                .await;
        }

        let reasoning_effort =
            self.core
                .reasoning_effort("openai", model, Some(&effective_options));

        let inference = Inference::new(
            self,
            &messages,
            tools,
            max_output_tokens,
            model,
            Some(&effective_options),
            reasoning_effort,
        )?;
        let mode = self
            .capability_loading_mode(model, inference.required_tool)
            .await;
        inference.responses(mode).await
    }

    async fn chat_stream_with_options(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
        options: Option<&LLMRequestOptions>,
    ) -> Result<LLMStream> {
        tracing::debug!("OpenAI provider using model_hash={}", log_identity(model));
        let request_reasoning_effort = options.and_then(|o| o.reasoning_effort);
        let request_purpose = options
            .and_then(|o| o.request_purpose.as_deref())
            .unwrap_or("unknown");
        // These text helpers request the cheapest effort internally. Astra
        // starts at low. Keep explicit user and provider settings unchanged.
        let reasoning_effort = match (model, request_purpose, request_reasoning_effort) {
            (
                GPT_6_3_ASTRA,
                "draft_completion" | "side_chat" | "session_category_suggestion",
                Some(ReasoningEffort::Disabled),
            ) => Some(ReasoningEffort::Low),
            _ => self.core.reasoning_effort("openai", model, options),
        };

        let inference = Inference::new(
            self,
            messages,
            tools,
            max_output_tokens,
            model,
            options,
            reasoning_effort,
        )?;
        if self.uses_responses_api(model) {
            inference
                .responses(CapabilityLoadingMode::LegacyFullCatalog)
                .await
        } else {
            inference.chat().await
        }
    }

    async fn list_models(&self) -> Result<Vec<String>> {
        let headers = self.build_headers(request_overrides::ENDPOINT_MODELS, None, None)?;
        let url = format!("{}/models", self.core.base_url.trim_end_matches('/'));
        model_fetcher::fetch_model_list(&self.core.client, &url, headers, "OpenAI").await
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
                "OpenAI",
                model_fetcher::ModelListFormat::Compatible,
            )
            .await?;
        Ok(request_overrides::bind_catalog_limits(
            models,
            self.core.request_overrides.as_ref(),
            |model| {
                if self.uses_responses_api(model) {
                    &[request_overrides::ENDPOINT_RESPONSES]
                } else if self.wire_protocol == OpenAiWireProtocol::ChatCompletions {
                    &[request_overrides::ENDPOINT_CHAT_COMPLETIONS]
                } else {
                    &[
                        request_overrides::ENDPOINT_CHAT_COMPLETIONS,
                        request_overrides::ENDPOINT_RESPONSES,
                    ]
                }
            },
        ))
    }
}

#[cfg(all(test, feature = "litellm-wire-types"))]
mod litellm_tests;

#[cfg(test)]
mod tests;
