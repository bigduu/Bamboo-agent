//! OpenAI API provider implementation.
//!
//! This module integrates with OpenAI's Responses and Chat Completions APIs,
//! including support for streaming responses and function calling.

mod cache_usage;

use crate::providers::common::log_identity;
use async_trait::async_trait;
use reqwest::{
    header::{HeaderMap, HeaderValue, AUTHORIZATION},
    Client,
};
use serde_json::{json, Value};

use crate::prompt_ir::{PromptIR, SegmentRole};
use crate::provider::{
    required_tool_from_options, LLMError, LLMProvider, LLMRequestOptions, LLMStream,
    ProviderVisibleToolFootprint, ProviderVisibleToolSegment, ProviderVisibleToolSegmentKind,
    ResponsesRequestOptions, Result,
};
use crate::types::LLMChunk;
use bamboo_config::{KeywordMaskingConfig, OpenAiWireProtocol, RequestOverridesConfig};
use bamboo_domain::{
    CapabilityLoadingMode, ContextBlockType, Message, ReasoningEffort, ToolSchema,
};

use super::common::model_fetcher;
#[cfg(feature = "litellm-wire-types")]
use super::common::openai_compat::build_litellm_chat_body;
use super::common::openai_compat::{
    build_openai_compat_body, looks_like_responses_only_error, openai_compat_chat_stream_from_sse,
    parse_openai_compat_sse_data_strict_multi, send_chat_completions, tools_to_openai_compat_json,
    use_chat_completion_limit, ChatCompletionsCorrection, ChatCompletionsResponse,
};
use super::common::openai_responses::{
    build_responses_body_with_capability_loading, retain_provider_transcript_family,
    select_responses_input_messages, supports_openai_explicit_prompt_cache,
    tools_to_progressive_responses_deferred_descriptors_json,
    tools_to_progressive_responses_footprint_json, tools_to_responses_json, ResponsesInputSource,
    ResponsesSseParser, ResponsesToolSearchExecution, ResponsesWirePrefixTracker,
};
use super::common::request_overrides;
use super::common::responses_debug::append_responses_sse_record;
use super::common::sse::llm_stream_from_sse_multi_requiring_done;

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
    client: Client,
    #[cfg(feature = "litellm-wire-types")]
    litellm_chat_messages: bool,
    #[cfg(feature = "litellm-wire-types")]
    litellm_responses_events: bool,
    model_info_cache: model_fetcher::ModelInfoCache,
    api_key: String,
    base_url: String,
    responses_only_models: Vec<String>,
    wire_protocol: OpenAiWireProtocol,
    pinned_inference_client: Option<Client>,
    tool_search_execution: Option<ResponsesToolSearchExecution>,
    summary_reasoning: crate::summary_reasoning::SummaryReasoning,
    default_reasoning_effort: Option<ReasoningEffort>,
    explicit_prompt_cache: bool,
    request_overrides: Option<RequestOverridesConfig>,
    masking_config: KeywordMaskingConfig,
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
        Self {
            client: crate::http_client::default_http_client(),
            #[cfg(feature = "litellm-wire-types")]
            litellm_chat_messages: false,
            #[cfg(feature = "litellm-wire-types")]
            litellm_responses_events: false,
            model_info_cache: model_fetcher::ModelInfoCache::default(),
            api_key: api_key.into(),
            base_url: "https://api.openai.com/v1".to_string(),
            responses_only_models: vec![],
            wire_protocol: OpenAiWireProtocol::Legacy,
            pinned_inference_client: None,
            tool_search_execution: None,
            summary_reasoning: Default::default(),
            default_reasoning_effort: None,
            explicit_prompt_cache: true,
            request_overrides: None,
            masking_config: KeywordMaskingConfig::default(),
            wire_prefix_tracker: ResponsesWirePrefixTracker::default(),
        }
    }

    /// Configure keyword masking applied as a last-moment scan of every outbound
    /// request body (see [`crate::masking`]).
    pub fn with_masking(mut self, masking_config: KeywordMaskingConfig) -> Self {
        self.masking_config = masking_config;
        self
    }

    /// Sets a custom base URL (e.g., for proxies or alternative endpoints).
    pub fn with_base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = url.into();
        self
    }

    /// Overrides the internal HTTP client (e.g., to enable a proxy).
    pub fn with_client(mut self, client: Client) -> Self {
        self.client = client;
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
            .unwrap_or(&self.client)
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
        self.default_reasoning_effort = effort;
        self
    }

    pub(crate) fn with_summary_reasoning(mut self, config: Option<&serde_json::Value>) -> Self {
        self.summary_reasoning = crate::summary_reasoning::SummaryReasoning::parse(config);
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
        self.request_overrides = overrides;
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
            HeaderValue::from_str(&format!("Bearer {}", self.api_key))
                .map_err(|e| LLMError::Auth(format!("Invalid API key: {}", e)))?,
        );
        request_overrides::apply_overrides_to_session_headers(
            &mut headers,
            self.request_overrides.as_ref(),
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
        let normalized = self.base_url.trim_end_matches('/');
        normalized.eq_ignore_ascii_case("https://api.openai.com")
            || normalized.eq_ignore_ascii_case("https://api.openai.com/v1")
    }

    fn uses_native_chat_token_limit(&self) -> bool {
        reqwest::Url::parse(&self.base_url).is_ok_and(|url| {
            url.scheme() == "https"
                && url.host_str().is_some_and(|host| {
                    host == "api.openai.com" || host.ends_with(".openai.azure.com")
                })
        })
    }

    fn uses_legacy_compression_limit(&self, model: &str) -> bool {
        !self.uses_responses_api(model)
            && !self.uses_native_chat_token_limit()
            && self.default_reasoning_effort.is_none()
            && !request_overrides::chat_completions_controls_overridden(
                self.request_overrides.as_ref(),
                model,
            )
            && !crate::retry::work_request_budget_active()
    }

    #[allow(clippy::too_many_arguments)]
    async fn chat_stream_via_responses(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
        reasoning_effort: Option<ReasoningEffort>,
        responses_options: Option<&ResponsesRequestOptions>,
        parallel_tool_calls: Option<bool>,
        cache_plan: Option<&crate::cache::PromptCachePlan>,
        required_tool: Option<&str>,
        reasoning_source: &str,
        request_purpose: &str,
        session_id: Option<&str>,
        capability_loading_mode: CapabilityLoadingMode,
    ) -> Result<LLMStream> {
        let session_log_id = session_id.unwrap_or("unknown-session");
        let completion_diagnostics = crate::provider::current_completion_diagnostics();
        let mut effective_responses_options = responses_options.cloned();
        if let Some(options) = effective_responses_options.as_mut() {
            retain_provider_transcript_family(options, bamboo_domain::ProviderFamily::OpenAi);
        }
        let responses_options = effective_responses_options.as_ref();
        let retain_protocol_events =
            responses_options.is_some_and(|options| options.retain_protocol_events);
        let input_selection = select_responses_input_messages(messages, responses_options);
        let input_source = match input_selection.source {
            ResponsesInputSource::Explicit => "explicit",
            ResponsesInputSource::Generic => "generic",
        };
        let generated_cache_plan = self.explicit_prompt_cache.then_some(cache_plan).flatten();
        let tool_search_execution = self
            .tool_search_execution
            .unwrap_or(ResponsesToolSearchExecution::Client);
        let mut body = build_responses_body_with_capability_loading(
            model,
            messages,
            tools,
            max_output_tokens,
            reasoning_effort,
            responses_options,
            parallel_tool_calls,
            generated_cache_plan,
            capability_loading_mode,
            tool_search_execution,
        );
        request_overrides::validate_budgeted_overrides(
            self.request_overrides.as_ref(),
            request_overrides::ENDPOINT_RESPONSES,
            Some(model),
        )?;
        request_overrides::apply_overrides_to_body(
            &mut body,
            self.request_overrides.as_ref(),
            request_overrides::ENDPOINT_RESPONSES,
            Some(model),
        );
        if let Some(name) = required_tool {
            body["tool_choice"] = json!({"type": "function", "name": name});
        }
        if request_purpose == "agent_loop" {
            super::common::openai_responses::scope_agent_tool_search_history(
                &mut body,
                tools,
                capability_loading_mode,
            );
        }
        // Last-moment scan: mask every text value in the fully-assembled body.
        request_overrides::mask_and_prepare_agent_request(
            &mut body,
            &self.masking_config,
            self.request_overrides.as_ref(),
            request_overrides::ENDPOINT_RESPONSES,
            model,
        )?;
        self.observe_responses_wire(&body, responses_options, session_log_id);
        let prompt_cache_affinity_hint = body
            .get("prompt_cache_key")
            .and_then(Value::as_str)
            .is_some_and(|value| !value.trim().is_empty());
        tracing::info!(
            "[session_hash={}] OpenAI request protocol=responses model_hash={} reasoning_effort={} wire_reasoning_effort={} reasoning_source={} request_reasoning_enabled={} planned_max_output_tokens={} input_source={} input_messages_before={} input_messages_after={} duplicate_system_fallback={} explicit_prompt_cache={} prompt_cache_affinity_hint={} cache_hit_guaranteed=false purpose_hash={}",
            log_identity(session_log_id),
            log_identity(model),
            reasoning_effort
                .map(ReasoningEffort::as_str)
                .unwrap_or("none"),
            Self::wire_reasoning_effort_label(&body, "/reasoning/effort"),
            reasoning_source,
            reasoning_effort.is_some(),
            max_output_tokens
                .map(|tokens| tokens.to_string())
                .unwrap_or_else(|| "none".to_string()),
            input_source,
            input_selection.original_len,
            input_selection.effective_len,
            input_selection.fallback_removed_duplicate_system,
            self.explicit_prompt_cache,
            prompt_cache_affinity_hint,
            log_identity(request_purpose)
        );

        let headers = self.build_headers(
            request_overrides::ENDPOINT_RESPONSES,
            Some(model),
            session_id,
        )?;
        // Retry the initial request on transient failures (issue #18); the
        // returned body is unread, so SSE streaming below is unaffected.
        let responses_url = format!("{}/responses", self.base_url);
        let response =
            crate::retry::send_provider_request(&crate::retry::global(), "OpenAI", || {
                observe_output_limits(
                    request_overrides::ENDPOINT_RESPONSES,
                    &body,
                    max_output_tokens,
                    session_log_id,
                    request_purpose,
                );
                self.inference_client()
                    .post(&responses_url)
                    .headers(headers.clone())
                    .json(&body)
            })
            .await?;

        if !response.status().is_success() {
            let status = response.status();
            if let Some(error) = self.pinned_redirect_error(status) {
                return Err(error);
            }
            let text = response.text().await?;

            // The upstream can no longer resolve the stateful continuation id —
            // e.g. the referenced turn was never stored (`store=false`), aged out
            // of retention, or belongs to another key/org. The full input array
            // is sent alongside the id, so retrying once WITHOUT the continuation
            // is lossless and keeps the session alive instead of hard-failing.
            let sent_previous_response_id = responses_options
                .and_then(|opts| opts.previous_response_id.as_deref())
                .map(str::trim)
                .is_some_and(|value| !value.is_empty());
            if sent_previous_response_id
                && crate::providers::common::looks_like_previous_response_not_found_error(
                    status, &text,
                )
            {
                tracing::warn!(
                    "OpenAI /responses could not find previous_response_id for model_hash {}; retrying without stateful continuation. upstream_response_bytes={}",
                    log_identity(model),
                    text.len()
                );

                let mut fallback_options = responses_options.cloned().unwrap_or_default();
                fallback_options.previous_response_id = None;
                let mut fallback_body = build_responses_body_with_capability_loading(
                    model,
                    messages,
                    tools,
                    max_output_tokens,
                    reasoning_effort,
                    Some(&fallback_options),
                    parallel_tool_calls,
                    generated_cache_plan,
                    capability_loading_mode,
                    tool_search_execution,
                );
                request_overrides::validate_budgeted_overrides(
                    self.request_overrides.as_ref(),
                    request_overrides::ENDPOINT_RESPONSES,
                    Some(model),
                )?;
                request_overrides::apply_overrides_to_body(
                    &mut fallback_body,
                    self.request_overrides.as_ref(),
                    request_overrides::ENDPOINT_RESPONSES,
                    Some(model),
                );
                if let Some(name) = required_tool {
                    fallback_body["tool_choice"] = json!({"type": "function", "name": name});
                }
                if request_purpose == "agent_loop" {
                    super::common::openai_responses::scope_agent_tool_search_history(
                        &mut fallback_body,
                        tools,
                        capability_loading_mode,
                    );
                }
                request_overrides::mask_and_prepare_agent_request(
                    &mut fallback_body,
                    &self.masking_config,
                    self.request_overrides.as_ref(),
                    request_overrides::ENDPOINT_RESPONSES,
                    model,
                )?;
                self.observe_responses_wire(
                    &fallback_body,
                    Some(&fallback_options),
                    session_log_id,
                );
                let fallback_headers = self.build_headers(
                    request_overrides::ENDPOINT_RESPONSES,
                    Some(model),
                    session_id,
                )?;
                let fallback =
                    crate::retry::send_provider_request(&crate::retry::global(), "OpenAI", || {
                        observe_output_limits(
                            request_overrides::ENDPOINT_RESPONSES,
                            &fallback_body,
                            max_output_tokens,
                            session_log_id,
                            request_purpose,
                        );
                        self.inference_client()
                            .post(&responses_url)
                            .headers(fallback_headers.clone())
                            .json(&fallback_body)
                    })
                    .await?;

                if !fallback.status().is_success() {
                    let fallback_status = fallback.status();
                    if let Some(error) = self.pinned_redirect_error(fallback_status) {
                        return Err(error);
                    }
                    let fallback_text = fallback.text().await?;
                    return Err(self.responses_error(fallback_status, &fallback_text));
                }

                let mut parser =
                    self.responses_sse_parser(model, reasoning_effort, retain_protocol_events);
                let model_for_debug = model.to_string();
                let completion_diagnostics = completion_diagnostics.clone();
                let stream = llm_stream_from_sse_multi_requiring_done(
                    fallback,
                    move |event, data| {
                        if let Some(diagnostics) = &completion_diagnostics {
                            diagnostics.observe_sse(event, data);
                        }
                        let parsed = parser.handle_event_multi(event, data);
                        append_responses_sse_record(
                            "OpenAI",
                            &model_for_debug,
                            event,
                            data,
                            &parsed,
                        );
                        parsed
                    },
                    "OpenAI Responses",
                );
                return Ok(cache_usage::observe(
                    stream,
                    request_overrides::ENDPOINT_RESPONSES,
                ));
            }

            return Err(self.responses_error(status, &text));
        }

        let mut parser = self.responses_sse_parser(model, reasoning_effort, retain_protocol_events);
        let model_for_debug = model.to_string();
        let stream = llm_stream_from_sse_multi_requiring_done(
            response,
            move |event, data| {
                if let Some(diagnostics) = &completion_diagnostics {
                    diagnostics.observe_sse(event, data);
                }
                let parsed = parser.handle_event_multi(event, data);
                append_responses_sse_record("OpenAI", &model_for_debug, event, data, &parsed);
                parsed
            },
            "OpenAI Responses",
        );
        Ok(cache_usage::observe(
            stream,
            request_overrides::ENDPOINT_RESPONSES,
        ))
    }
}

#[async_trait]
impl LLMProvider for OpenAIProvider {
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
            self.request_overrides.as_ref(),
            endpoint,
            model,
        )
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

        let reasoning_effort = self.summary_reasoning.effort(
            "openai",
            model,
            Some(&effective_options),
            self.default_reasoning_effort,
        );
        let required_tool = required_tool_from_options(Some(&effective_options), tools)?;
        let capability_loading_mode = self.capability_loading_mode(model, required_tool).await;
        let reasoning_source = if effective_options.reasoning_effort.is_some() {
            "request"
        } else if self.default_reasoning_effort.is_some() {
            "provider_default"
        } else {
            "none"
        };
        self.chat_stream_via_responses(
            &messages,
            tools,
            max_output_tokens,
            model,
            reasoning_effort,
            effective_options.responses.as_ref(),
            effective_options.parallel_tool_calls,
            effective_options.cache.as_ref(),
            required_tool,
            reasoning_source,
            effective_options
                .request_purpose
                .as_deref()
                .unwrap_or("unknown"),
            effective_options.session_id.as_deref(),
            capability_loading_mode,
        )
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
        tracing::debug!("OpenAI provider using model_hash={}", log_identity(model));
        let request_reasoning_effort = options.and_then(|o| o.reasoning_effort);
        let parallel_tool_calls = options.and_then(|o| o.parallel_tool_calls);
        let required_tool = required_tool_from_options(options, tools)?;
        let responses_options = options.and_then(|o| o.responses.as_ref());
        let cache_plan = options.and_then(|o| o.cache.as_ref());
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
            _ => self.summary_reasoning.effort(
                "openai",
                model,
                options,
                self.default_reasoning_effort,
            ),
        };
        let session_id = options.and_then(|options| options.session_id.as_deref());
        let session_log_id = session_id.unwrap_or("unknown-session");
        let reasoning_source = if request_reasoning_effort.is_some() {
            "request"
        } else if self.default_reasoning_effort.is_some() {
            "provider_default"
        } else {
            "none"
        };

        if self.uses_responses_api(model) {
            return self
                .chat_stream_via_responses(
                    messages,
                    tools,
                    max_output_tokens,
                    model,
                    reasoning_effort,
                    responses_options,
                    parallel_tool_calls,
                    cache_plan,
                    required_tool,
                    reasoning_source,
                    request_purpose,
                    session_id,
                    CapabilityLoadingMode::LegacyFullCatalog,
                )
                .await;
        }

        let mut body = self.build_chat_completions_body(
            model,
            messages,
            tools,
            max_output_tokens,
            reasoning_effort,
            parallel_tool_calls,
        );
        let compression = request_purpose == "compression";
        let legacy_compression_limit = compression && self.uses_legacy_compression_limit(model);
        if compression && !legacy_compression_limit {
            use_chat_completion_limit(&mut body);
        }
        request_overrides::validate_budgeted_overrides(
            self.request_overrides.as_ref(),
            request_overrides::ENDPOINT_CHAT_COMPLETIONS,
            Some(model),
        )?;
        request_overrides::apply_overrides_to_body(
            &mut body,
            self.request_overrides.as_ref(),
            request_overrides::ENDPOINT_CHAT_COMPLETIONS,
            Some(model),
        );
        if let Some(name) = required_tool {
            body["tool_choice"] = json!({"type": "function", "function": {"name": name}});
        }
        request_overrides::mask_and_prepare_agent_request(
            &mut body,
            &self.masking_config,
            self.request_overrides.as_ref(),
            request_overrides::ENDPOINT_CHAT_COMPLETIONS,
            model,
        )?;
        tracing::info!(
            "[session_hash={}] OpenAI request protocol=chat_completions model_hash={} reasoning_effort={} wire_reasoning_effort={} reasoning_source={} request_reasoning_enabled={} planned_max_output_tokens={} purpose_hash={}",
            log_identity(session_log_id),
            log_identity(model),
            reasoning_effort
                .map(ReasoningEffort::as_str)
                .unwrap_or("none"),
            Self::wire_reasoning_effort_label(&body, "/reasoning_effort"),
            reasoning_source,
            reasoning_effort.is_some(),
            max_output_tokens
                .map(|tokens| tokens.to_string())
                .unwrap_or_else(|| "none".to_string()),
            log_identity(request_purpose)
        );

        let headers = self.build_headers(
            request_overrides::ENDPOINT_CHAT_COMPLETIONS,
            Some(model),
            session_id,
        )?;
        let chat_url = format!("{}/chat/completions", self.base_url);
        let correction = match (request_purpose, request_reasoning_effort) {
            ("compression", Some(ReasoningEffort::Disabled)) if !self.is_official_base_url() => {
                ChatCompletionsCorrection::ReasoningDisable
            }
            ("compression", None) if reasoning_effort.is_none() && legacy_compression_limit => {
                ChatCompletionsCorrection::CompressionTokenLimit
            }
            _ => ChatCompletionsCorrection::None,
        };
        let response = match send_chat_completions(
            &crate::retry::global(),
            "OpenAI",
            |body| {
                observe_output_limits(
                    request_overrides::ENDPOINT_CHAT_COMPLETIONS,
                    body,
                    max_output_tokens,
                    session_log_id,
                    request_purpose,
                );
                self.inference_client()
                    .post(&chat_url)
                    .headers(headers.clone())
                    .json(body)
            },
            body,
            correction,
        )
        .await?
        {
            ChatCompletionsResponse::Streaming(response) => response,
            ChatCompletionsResponse::Rejected {
                status,
                body,
                corrected_disable: false,
            } if self.wire_protocol == OpenAiWireProtocol::Legacy
                && looks_like_responses_only_error(status, &body) =>
            {
                let chat_choice = self.request_tool_selection(model).await?;
                let responses_choice = request_overrides::configured_tool_selection(
                    self.request_overrides.as_ref(),
                    request_overrides::ENDPOINT_RESPONSES,
                    model,
                )?;
                if required_tool.map_or(chat_choice != responses_choice, |name| {
                    !chat_choice.allows(name) || !responses_choice.allows(name)
                }) {
                    return Err(LLMError::RequestFailed(
                        "OpenAI protocol fallback would change the configured tool choice; configure this model for Responses explicitly".into(),
                    ));
                }
                tracing::info!(
                    "OpenAI chat/completions rejected model_hash {}; retrying via /responses",
                    log_identity(model)
                );
                return self
                    .chat_stream_via_responses(
                        messages,
                        tools,
                        max_output_tokens,
                        model,
                        reasoning_effort,
                        responses_options,
                        parallel_tool_calls,
                        cache_plan,
                        required_tool,
                        reasoning_source,
                        request_purpose,
                        session_id,
                        CapabilityLoadingMode::LegacyFullCatalog,
                    )
                    .await;
            }
            ChatCompletionsResponse::Rejected { status, body, .. }
                if self.wire_protocol == OpenAiWireProtocol::ChatCompletions
                    && looks_like_responses_only_error(status, &body) =>
            {
                return Err(LLMError::RequestFailed(
                    "The upstream rejected Chat Completions and requested Responses. This provider instance is pinned to chat_completions; select responses explicitly if supported.".into(),
                ));
            }
            ChatCompletionsResponse::Rejected { status, body, .. } => {
                if let Some(error) = self.pinned_redirect_error(status) {
                    return Err(error);
                }
                return Err(LLMError::Api(format!("HTTP {status}: {body}")));
            }
        };

        let model_for_log = model.to_string();
        let requested_reasoning = reasoning_effort;
        let mut observed_reasoning_signal = false;
        let mut reasoning_chars = 0usize;
        let mut logged_summary = false;
        let completion_diagnostics = crate::provider::current_completion_diagnostics();
        let stream = openai_compat_chat_stream_from_sse(response, move |event, data| {
            if data.trim().is_empty() {
                return Ok(Vec::new());
            }
            if let Some(diagnostics) = &completion_diagnostics {
                diagnostics.observe_sse(event, data);
            }

            let mut reasoning_chunk_to_emit: Option<String> = None;
            if let Ok(v) = serde_json::from_str::<Value>(data) {
                if let Some(delta) = v
                    .get("choices")
                    .and_then(|choices| choices.get(0))
                    .and_then(|choice| choice.get("delta"))
                {
                    let has_answer_content = delta
                        .get("content")
                        .and_then(|value| value.as_str())
                        .is_some_and(|value| !value.is_empty());
                    let reasoning_chunk = delta
                        .get("reasoning_content")
                        .and_then(|value| value.as_str())
                        .or_else(|| delta.get("reasoning").and_then(|value| value.as_str()));

                    if let Some(reasoning_chunk) = reasoning_chunk {
                        observed_reasoning_signal = true;
                        reasoning_chars = reasoning_chars.saturating_add(reasoning_chunk.len());
                        if !reasoning_chunk.is_empty() && !has_answer_content {
                            reasoning_chunk_to_emit = Some(reasoning_chunk.to_string());
                        }
                    }
                }
            }

            let mut chunks = parse_openai_compat_sse_data_strict_multi(data)?;
            if let Some(reasoning_chunk) = reasoning_chunk_to_emit {
                chunks.retain(|chunk| !matches!(chunk, LLMChunk::Token(token) if token.is_empty()));
                chunks.insert(0, LLMChunk::ReasoningToken(reasoning_chunk));
            }

            if chunks.iter().any(|chunk| matches!(chunk, LLMChunk::Done))
                && !logged_summary
                && (requested_reasoning.is_some() || observed_reasoning_signal)
            {
                tracing::info!(
                    "OpenAI chat_completions reasoning summary: model_hash={} requested_effort={} observed_reasoning_signal={} reasoning_text_chars={}",
                    log_identity(&model_for_log),
                    requested_reasoning
                        .map(ReasoningEffort::as_str)
                        .unwrap_or("none"),
                    observed_reasoning_signal,
                    reasoning_chars
                );
                logged_summary = true;
            }
            Ok(chunks)
        });

        Ok(cache_usage::observe(
            stream,
            request_overrides::ENDPOINT_CHAT_COMPLETIONS,
        ))
    }

    async fn list_models(&self) -> Result<Vec<String>> {
        let headers = self.build_headers(request_overrides::ENDPOINT_MODELS, None, None)?;
        let url = format!("{}/models", self.base_url.trim_end_matches('/'));
        model_fetcher::fetch_model_list(&self.client, &url, headers, "OpenAI").await
    }

    async fn list_model_info(&self) -> Result<Vec<crate::provider::ProviderModelInfo>> {
        let headers = self.build_headers(request_overrides::ENDPOINT_MODELS, None, None)?;
        let url = format!("{}/models", self.base_url.trim_end_matches('/'));
        let models = self
            .model_info_cache
            .get(
                &self.client,
                &url,
                headers,
                "OpenAI",
                model_fetcher::ModelListFormat::Compatible,
            )
            .await?;
        Ok(request_overrides::bind_catalog_limits(
            models,
            self.request_overrides.as_ref(),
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
mod tests {
    mod output_limits;
    use super::*;
    use crate::prompt_ir::{Segment, SegmentRole};
    use crate::providers::common::openai_compat::parse_openai_compat_sse_data_strict;
    use bamboo_config::{
        BodyPatch, BodyPatchOp, PatchValue, RequestOverridesConfig, RequestScopeOverride,
    };
    use bamboo_domain::Message;
    use bamboo_domain::{
        FunctionSchema, ProviderFamily, ProviderProtocol, ProviderTranscriptAuthor,
        ProviderTranscriptItem, ProviderTranscriptOrigin, ToolSchema,
    };

    #[test]
    fn compression_limit_uses_the_modern_field_on_known_routes() {
        for url in [
            "https://api.openai.com:443/v1",
            "https://fixture.openai.azure.com/openai/v1",
        ] {
            let provider = OpenAIProvider::new("fixture").with_base_url(url);
            assert!(!provider.uses_legacy_compression_limit("summary-model"));
        }
        let make_gateway =
            || OpenAIProvider::new("fixture").with_base_url("https://gateway.example/api/v1");
        let responses = make_gateway().with_responses_only_models(vec!["summary-model".into()]);
        let patched = make_gateway().with_request_overrides(Some(
            serde_json::from_value(json!({
                "endpoints": {"chat_completions": {"body_patch": [
                    {"op": "set", "path": "/max_completion_tokens", "value": 512}
                ]}}
            }))
            .unwrap(),
        ));
        for provider in [
            responses,
            patched,
            make_gateway().with_reasoning_effort(Some(ReasoningEffort::High)),
        ] {
            assert!(!provider.uses_legacy_compression_limit("summary-model"));
        }
        assert!(make_gateway().uses_legacy_compression_limit("summary-model"));
    }

    #[tokio::test]
    async fn compression_restores_modern_limit_only_after_explicit_field_rejection() {
        use futures::StreamExt;
        use wiremock::matchers::{body_partial_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        for param in ["max_tokens", "messages"] {
            let (events, _scope) = output_limits::capture();
            let gateway = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/chat/completions"))
                .and(body_partial_json(json!({"max_tokens": 50})))
                .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                    "error": {"param": param, "code": "unsupported_parameter"}
                })))
                .expect(1)
                .mount(&gateway)
                .await;
            Mock::given(method("POST"))
                .and(path("/chat/completions"))
                .and(body_partial_json(json!({"max_completion_tokens": 50})))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "text/event-stream")
                        .set_body_string("data: {\"choices\":[{\"delta\":{\"content\":\"summary\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"),
                )
                .expect(u64::from(param == "max_tokens"))
                .mount(&gateway)
                .await;
            let provider = OpenAIProvider::new("fixture")
                .with_base_url(gateway.uri())
                .with_client(Client::builder().no_proxy().build().unwrap());
            let options = LLMRequestOptions {
                request_purpose: Some("compression".into()),
                ..Default::default()
            };
            let result = provider
                .chat_stream_with_options(
                    &[Message::user("Summarize this")],
                    &[],
                    Some(50),
                    "summary-model",
                    Some(&options),
                )
                .await;
            if param == "max_tokens" {
                let mut stream = result.unwrap();
                assert!(
                    matches!(stream.next().await, Some(Ok(LLMChunk::Token(text))) if text == "summary")
                );
                let requests = gateway.received_requests().await.unwrap();
                output_limits::assert_requests(&events, &requests, Some(50), "present");
                let mut initial: Value = requests[0].body_json().unwrap();
                initial.as_object_mut().unwrap().remove("max_tokens");
                initial["max_completion_tokens"] = json!(50);
                assert_eq!(requests[1].body_json::<Value>().unwrap(), initial);
            } else {
                assert!(matches!(result, Err(LLMError::Api(error)) if error.contains("HTTP 400")));
                assert_eq!(gateway.received_requests().await.unwrap().len(), 1);
            }
        }
    }

    // ===== Basic Tests (5 tests) =====

    #[test]
    fn test_new_provider() {
        let provider = OpenAIProvider::new("test_key");
        assert_eq!(provider.api_key, "test_key");
        assert_eq!(provider.base_url, "https://api.openai.com/v1");
        assert!(provider.explicit_prompt_cache);
    }

    #[test]
    fn test_with_base_url() {
        let provider =
            OpenAIProvider::new("test_key").with_base_url("https://custom.openai.com/v1");
        assert_eq!(provider.base_url, "https://custom.openai.com/v1");
    }

    #[test]
    fn test_default_values() {
        let provider = OpenAIProvider::new("test_key");
        assert_eq!(provider.base_url, "https://api.openai.com/v1");
    }

    #[tokio::test]
    async fn catalog_drops_limits_only_for_models_with_different_generation_headers() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/models"))
            .and(header("authorization", "Bearer catalog-account"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[
                {"id":"different-account","max_context_tokens":8192,"max_output_tokens":4096},
                {"id":"same-account","max_context_tokens":8192,"max_output_tokens":4096}
            ]})))
            .expect(1)
            .mount(&server)
            .await;
        let overrides = serde_json::from_value(json!({"rules":[{
            "model_pattern":"different-account", "endpoint":"chat_completions",
            "scope":{"headers":{"Authorization":"Bearer generation-account"}}
        }]}))
        .unwrap();
        let provider = OpenAIProvider::new("catalog-account")
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap())
            .with_request_overrides(Some(overrides));

        let models = provider.list_model_info().await.unwrap();
        assert_eq!(
            models[0],
            crate::provider::ProviderModelInfo::from_id("different-account")
        );
        assert_eq!(models[1].max_context_tokens, Some(8192));
        assert_eq!(models[1].max_output_tokens, Some(4096));
    }

    #[test]
    fn wire_reasoning_effort_label_reports_final_body_without_arbitrary_values() {
        for (body, pointer, expected) in [
            (
                json!({"reasoning_effort": "max"}),
                "/reasoning_effort",
                "max",
            ),
            (
                json!({"reasoning": {"effort": "xhigh"}}),
                "/reasoning/effort",
                "xhigh",
            ),
            (json!({}), "/reasoning_effort", "unset"),
            (
                json!({"reasoning_effort": "private-override-value"}),
                "/reasoning_effort",
                "invalid",
            ),
            (
                json!({"reasoning_effort": null}),
                "/reasoning_effort",
                "invalid",
            ),
        ] {
            assert_eq!(
                OpenAIProvider::wire_reasoning_effort_label(&body, pointer),
                expected
            );
        }
    }

    #[test]
    fn test_chained_builders() {
        let provider = OpenAIProvider::new("test_key")
            .with_base_url("https://custom.openai.com/v1")
            .with_explicit_prompt_cache(false);

        assert_eq!(provider.api_key, "test_key");
        assert_eq!(provider.base_url, "https://custom.openai.com/v1");
        assert!(!provider.explicit_prompt_cache);
    }

    #[test]
    fn responses_only_models_matches_exact_and_prefix() {
        let provider = OpenAIProvider::new("k")
            .with_responses_only_models(vec!["gpt-5.3-codex".to_string(), "gpt-5*".to_string()]);

        assert!(provider.uses_responses_api("gpt-5.3-codex"));
        assert!(provider.uses_responses_api("gpt-5.0-any"));
        assert!(provider.uses_responses_api("gpt-6.3-astra"));
        assert!(!provider.uses_responses_api("gateway/gpt-6.3-astra"));
        assert!(!provider.uses_responses_api("gpt-4o-mini"));
        let pinned = provider
            .with_pinned_inference_protocol(OpenAiWireProtocol::ChatCompletions, Client::new());
        assert!(!pinned.uses_responses_api("gpt-6.3-astra"));
    }

    fn footprint_schema(name: &str) -> ToolSchema {
        ToolSchema {
            schema_type: "function".to_string(),
            function: FunctionSchema {
                name: name.to_string(),
                description: format!("Use {name}"),
                parameters: json!({
                    "type": "object",
                    "properties": {"value": {"type": "string"}}
                }),
            },
        }
    }

    fn ir_with_openai_loaded_history() -> PromptIR {
        let mut session = bamboo_domain::Session::new("footprint-history", "gpt-5.6");
        let assistant = Message::assistant("", None);
        let anchor = assistant.id.clone();
        session.add_message(assistant.clone());
        let boundary = bamboo_domain::provider_transcript_boundary_sha256(
            Some("openai-footprint"),
            Some("openai"),
        )
        .unwrap();
        session
            .activate_provider_transcript_route(
                ProviderFamily::OpenAi,
                ProviderProtocol::OpenAiResponsesV1,
                &boundary,
            )
            .unwrap();
        let output = ProviderTranscriptItem::try_from_payload(
            ProviderFamily::OpenAi,
            ProviderProtocol::OpenAiResponsesV1,
            ProviderTranscriptOrigin::HostToolSearch,
            ProviderTranscriptAuthor::ToolResult,
            json!({
                "type":"tool_search_output","execution":"client","call_id":"search_1",
                "status":"completed","tools":[{
                    "type":"function","name":"Glob","description":"Find files",
                    "parameters":{"type":"object"},"strict":false,"defer_loading":true
                }]
            }),
        )
        .unwrap();
        session
            .append_provider_transcript_group(&anchor, None, vec![output])
            .unwrap();
        let additional = ProviderTranscriptItem::try_from_payload(
            ProviderFamily::OpenAi,
            ProviderProtocol::OpenAiResponsesV1,
            ProviderTranscriptOrigin::DeveloperContext,
            ProviderTranscriptAuthor::Host,
            json!({
                "type":"additional_tools","role":"developer","tools":[{
                    "type":"function","name":"extra_tool","description":"Extra",
                    "parameters":{"type":"object"},"strict":false
                }]
            }),
        )
        .unwrap();
        session
            .append_provider_transcript_group(&anchor, None, vec![additional])
            .unwrap();

        PromptIR {
            segments: vec![Segment::new(SegmentRole::Conversation, vec![assistant])],
            provider_transcript_groups: session.provider_transcript.groups().to_vec(),
            ..PromptIR::default()
        }
    }

    #[tokio::test]
    async fn responses_progressive_footprint_is_core_plus_search_for_client_and_server() {
        let tools = vec![
            footprint_schema("Read"),
            footprint_schema("Glob"),
            footprint_schema("Workspace"),
        ];
        let ir = ir_with_openai_loaded_history();
        for execution in [
            ResponsesToolSearchExecution::Client,
            ResponsesToolSearchExecution::Server,
        ] {
            let expected_execution = match execution {
                ResponsesToolSearchExecution::Client => "client",
                ResponsesToolSearchExecution::Server => "server",
            };
            let provider = OpenAIProvider::new("k")
                .with_responses_only_models(vec!["gpt-5*".to_string()])
                .with_tool_search_execution(execution);
            let footprint = provider
                .provider_visible_tool_footprint(&ir, &tools, "gpt-5.6", None)
                .await
                .unwrap();

            let marker_index = match execution {
                ResponsesToolSearchExecution::Client => {
                    assert_eq!(footprint.segments.len(), 2);
                    1
                }
                ResponsesToolSearchExecution::Server => {
                    assert_eq!(footprint.segments.len(), 3);
                    assert_eq!(
                        footprint.segments[1].kind,
                        ProviderVisibleToolSegmentKind::InitialDeferredDescriptor
                    );
                    let descriptors: Value =
                        serde_json::from_str(&footprint.segments[1].serialized).unwrap();
                    assert_eq!(descriptors.as_array().unwrap().len(), 1);
                    assert_eq!(descriptors[0]["type"], "function");
                    assert_eq!(descriptors[0]["name"], "Glob");
                    assert_eq!(descriptors[0]["description"], "Use Glob");
                    assert_eq!(descriptors[0]["defer_loading"], true);
                    assert_eq!(descriptors[0]["strict"], false);
                    assert!(descriptors[0].get("parameters").is_none());
                    assert!(!footprint.segments[1].serialized.contains("extra_tool"));
                    2
                }
            };
            assert_eq!(
                footprint.segments[0].kind,
                ProviderVisibleToolSegmentKind::InitialFullDefinition
            );
            assert_eq!(
                footprint.segments[marker_index],
                ProviderVisibleToolSegment::empty_marker(
                    ProviderVisibleToolSegmentKind::ProviderLateBound
                )
            );
            let projected: Value = serde_json::from_str(&footprint.segments[0].serialized).unwrap();
            let projected = projected.as_array().unwrap();
            assert_eq!(projected.len(), 2, "Core definition plus search");
            assert_eq!(projected[0]["name"], "Read");
            assert_eq!(projected[1]["type"], "tool_search");
            assert_eq!(projected[1]["execution"], expected_execution);
            assert!(projected.iter().all(|tool| tool["name"] != "Glob"));
            assert!(projected.iter().all(|tool| tool["name"] != "Workspace"));
            assert!(projected.iter().all(|tool| tool["name"] != "extra_tool"));
        }
    }

    #[tokio::test]
    async fn hosted_deferred_descriptor_ignores_hidden_parameters_but_tracks_description() {
        let provider = OpenAIProvider::new("k")
            .with_responses_only_models(vec!["gpt-5*".to_string()])
            .with_tool_search_execution(ResponsesToolSearchExecution::Server);
        let mut tools = vec![footprint_schema("Read"), footprint_schema("Glob")];

        let baseline = provider
            .provider_visible_tool_footprint(&PromptIR::default(), &tools, "gpt-5.6", None)
            .await
            .unwrap();
        let baseline_descriptor = baseline
            .segments
            .iter()
            .find(|segment| {
                segment.kind == ProviderVisibleToolSegmentKind::InitialDeferredDescriptor
            })
            .unwrap()
            .serialized
            .clone();

        tools[1].function.parameters = json!({
            "type": "object",
            "description": "hidden".repeat(50_000),
        });
        let huge_hidden_schema = provider
            .provider_visible_tool_footprint(&PromptIR::default(), &tools, "gpt-5.6", None)
            .await
            .unwrap();
        let huge_descriptor = huge_hidden_schema
            .segments
            .iter()
            .find(|segment| {
                segment.kind == ProviderVisibleToolSegmentKind::InitialDeferredDescriptor
            })
            .unwrap();
        assert_eq!(huge_descriptor.serialized, baseline_descriptor);
        assert!(!huge_descriptor.serialized.contains("hidden"));

        tools[1].function.description = "A different visible description".to_string();
        let changed_description = provider
            .provider_visible_tool_footprint(&PromptIR::default(), &tools, "gpt-5.6", None)
            .await
            .unwrap();
        let changed_descriptor = changed_description
            .segments
            .iter()
            .find(|segment| {
                segment.kind == ProviderVisibleToolSegmentKind::InitialDeferredDescriptor
            })
            .unwrap();
        assert_ne!(changed_descriptor.serialized, baseline_descriptor);
        assert!(changed_descriptor
            .serialized
            .contains("A different visible description"));
    }

    #[tokio::test]
    async fn responses_legacy_and_chat_sticky_footprints_match_their_top_level_lowering() {
        let full = vec![footprint_schema("Read"), footprint_schema("Glob")];
        let responses =
            OpenAIProvider::new("k").with_responses_only_models(vec!["gpt-5*".to_string()]);
        let legacy = responses
            .provider_visible_tool_footprint(&PromptIR::default(), &full, "gpt-5.6", None)
            .await
            .unwrap();
        assert_eq!(legacy.segments.len(), 1);
        assert_eq!(
            legacy.segments[0].kind,
            ProviderVisibleToolSegmentKind::InitialFullDefinition
        );
        assert_eq!(
            legacy.segments[0].serialized,
            serde_json::to_string(&tools_to_responses_json(&full)).unwrap()
        );

        let sticky_tools = vec![
            footprint_schema("Read"),
            bamboo_domain::discovery_control_fallback_schema(),
        ];
        let sticky = OpenAIProvider::new("k").with_sticky_tool_loading(true);
        assert_eq!(
            sticky.capability_loading_mode("gpt-4o-mini", None).await,
            CapabilityLoadingMode::StickyFallback
        );
        let sticky_footprint = sticky
            .provider_visible_tool_footprint(
                &PromptIR::default(),
                &sticky_tools,
                "gpt-4o-mini",
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            sticky_footprint.segments[0].serialized,
            serde_json::to_string(&tools_to_openai_compat_json(&sticky_tools)).unwrap()
        );

        let forced = responses
            .with_tool_search_execution(ResponsesToolSearchExecution::Server)
            .provider_visible_tool_footprint(&PromptIR::default(), &full, "gpt-5.6", Some("Glob"))
            .await
            .unwrap();
        assert_eq!(
            forced.segments[0].kind,
            ProviderVisibleToolSegmentKind::InitialFullDefinition
        );
        assert_eq!(
            forced.segments[0].serialized,
            serde_json::to_string(&tools_to_responses_json(&full)).unwrap()
        );
    }

    #[tokio::test]
    async fn progressive_loading_requires_official_explicit_responses_route_without_forcing() {
        let official =
            || OpenAIProvider::new("k").with_responses_only_models(vec!["gpt-5*".to_string()]);
        assert_eq!(
            official().capability_loading_mode("gpt-5.6", None).await,
            CapabilityLoadingMode::StickyFallback,
            "progressive loading requires explicit execution opt-in"
        );
        let client = official().with_tool_search_execution(ResponsesToolSearchExecution::Client);
        assert_eq!(
            client.capability_loading_mode("gpt-5.6", None).await,
            CapabilityLoadingMode::Progressive
        );
        assert_eq!(
            client
                .capability_loading_mode("gpt-5.6", Some("load_skill"))
                .await,
            CapabilityLoadingMode::LegacyFullCatalog
        );
        assert_eq!(
            client.capability_loading_mode("gpt-4o-mini", None).await,
            CapabilityLoadingMode::StickyFallback
        );
        let server = official().with_tool_search_execution(ResponsesToolSearchExecution::Server);
        assert_eq!(
            server.capability_loading_mode("gpt-5.6", None).await,
            CapabilityLoadingMode::Progressive
        );

        let custom = OpenAIProvider::new("k")
            .with_base_url("https://proxy.example/v1")
            .with_responses_only_models(vec!["gpt-5*".to_string()])
            .with_tool_search_execution(ResponsesToolSearchExecution::Client);
        assert_eq!(
            custom.capability_loading_mode("gpt-5.6", None).await,
            CapabilityLoadingMode::StickyFallback
        );
    }

    #[tokio::test]
    async fn unnamed_required_choice_retains_native_responses_tool_search() {
        let overrides: bamboo_config::RequestOverridesConfig = serde_json::from_value(json!({
            "endpoints":{"responses":{"body_patch":[{"path":"tool_choice","value":"required"}]}}
        }))
        .unwrap();
        for execution in [
            ResponsesToolSearchExecution::Client,
            ResponsesToolSearchExecution::Server,
        ] {
            let provider = OpenAIProvider::new("fixture")
                .with_responses_only_models(vec!["gpt-5*".into()])
                .with_tool_search_execution(execution)
                .with_request_overrides(Some(overrides.clone()));
            assert_eq!(
                provider.capability_loading_mode("gpt-5.6", None).await,
                CapabilityLoadingMode::Progressive
            );
        }
    }

    #[tokio::test]
    async fn compatibility_routes_default_to_on_demand_and_native_responses_search_wins() {
        let unset = OpenAIProvider::new("k");
        assert_eq!(
            unset.capability_loading_mode("gpt-4o-mini", None).await,
            CapabilityLoadingMode::StickyFallback
        );
        let disabled = unset.with_sticky_tool_loading(false);
        assert_eq!(
            disabled.capability_loading_mode("gpt-4o-mini", None).await,
            CapabilityLoadingMode::StickyFallback
        );

        let sticky = disabled.with_sticky_tool_loading(true);
        assert_eq!(
            sticky.capability_loading_mode("gpt-4o-mini", None).await,
            CapabilityLoadingMode::StickyFallback
        );
        assert_eq!(
            sticky
                .capability_loading_mode("gpt-4o-mini", Some("load_skill"))
                .await,
            CapabilityLoadingMode::LegacyFullCatalog
        );

        let responses_without_native =
            sticky.with_responses_only_models(vec!["gpt-5*".to_string()]);
        assert_eq!(
            responses_without_native
                .capability_loading_mode("gpt-5.6", None)
                .await,
            CapabilityLoadingMode::StickyFallback,
            "sticky fallback must not replace native Responses search"
        );
        let native = responses_without_native
            .with_tool_search_execution(ResponsesToolSearchExecution::Client);
        assert_eq!(
            native.capability_loading_mode("gpt-5.6", None).await,
            CapabilityLoadingMode::Progressive
        );
    }

    #[tokio::test]
    async fn sticky_loading_preserves_effective_chat_tool_choice_overrides() {
        let named_choice = json!({"type": "function", "function": {"name": "Glob"}});
        let allowed_choice = json!({
            "type": "allowed_tools",
            "allowed_tools": {"mode": "auto", "tools": [named_choice]}
        });
        let overrides = serde_json::from_value(json!({
            "rules": [
                {
                    "model_pattern": "fixture-*",
                    "endpoint": "chat_completions",
                    "scope": {"body_patch": [{"path": "tool_choice", "value": named_choice}]}
                },
                {
                    "model_pattern": "fixture-auto",
                    "endpoint": "chat_completions",
                    "scope": {"body_patch": [{"path": "/tool_choice", "value": "auto"}]}
                },
                {
                    "model_pattern": "fixture-allowed",
                    "endpoint": "chat_completions",
                    "scope": {"body_patch": [{"path": "tool_choice", "value": allowed_choice}]}
                },
                {
                    "model_pattern": "responses-override-only",
                    "endpoint": "responses",
                    "scope": {"body_patch": [{"path": "tool_choice", "value": named_choice}]}
                }
            ]
        }))
        .unwrap();
        let provider = OpenAIProvider::new("fixture").with_request_overrides(Some(overrides));

        for (model, expected) in [
            ("fixture-forced", CapabilityLoadingMode::LegacyFullCatalog),
            ("fixture-allowed", CapabilityLoadingMode::LegacyFullCatalog),
            ("fixture-auto", CapabilityLoadingMode::StickyFallback),
            (
                "responses-override-only",
                CapabilityLoadingMode::StickyFallback,
            ),
        ] {
            assert_eq!(
                provider.capability_loading_mode(model, None).await,
                expected,
                "model={model}"
            );
        }
    }

    #[test]
    fn client_or_server_tool_search_must_be_explicitly_configured() {
        let unset = OpenAIProvider::new("k");
        assert_eq!(unset.tool_search_execution, None);
        let client = unset.with_tool_search_execution(ResponsesToolSearchExecution::Client);
        assert_eq!(
            client.tool_search_execution,
            Some(ResponsesToolSearchExecution::Client)
        );
        let server = client.with_tool_search_execution(ResponsesToolSearchExecution::Server);
        assert_eq!(
            server.tool_search_execution,
            Some(ResponsesToolSearchExecution::Server)
        );
    }

    // ===== Request Building Tests (4 tests) =====

    #[test]
    fn test_authorization_header() {
        let provider = OpenAIProvider::new("sk-test-12345");

        // Verify the authorization header format
        let expected_auth = format!("Bearer {}", provider.api_key);
        assert_eq!(expected_auth, "Bearer sk-test-12345");
    }

    #[test]
    fn test_request_url_construction() {
        let provider = OpenAIProvider::new("test_key").with_base_url("https://api.custom.com/v1");

        let expected_url = format!("{}/chat/completions", provider.base_url);
        assert_eq!(expected_url, "https://api.custom.com/v1/chat/completions");
    }

    #[test]
    fn test_request_body_basic() {
        let messages = vec![Message::user("Hello")];
        let tools: Vec<ToolSchema> = vec![];

        let body =
            build_openai_compat_body("gpt-4o-mini", &messages, &tools, None, None, None, None);

        assert_eq!(body["model"], "gpt-4o-mini");
        assert_eq!(body["stream"], true);
        assert!(body["messages"].is_array());
        assert_eq!(body["messages"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn test_request_body_with_tools() {
        let messages = vec![Message::user("Search for weather")];
        let tools = vec![ToolSchema {
            schema_type: "function".to_string(),
            function: FunctionSchema {
                name: "search_weather".to_string(),
                description: "Search for weather information".to_string(),
                parameters: serde_json::json!({
                    "type": "object",
                    "properties": {
                        "location": { "type": "string" }
                    }
                }),
            },
        }];

        let body =
            build_openai_compat_body("gpt-4o-mini", &messages, &tools, None, None, None, None);

        assert_eq!(body["tools"].as_array().unwrap().len(), 1);
        assert_eq!(body["tools"][0]["type"], "function");
        assert_eq!(body["tools"][0]["function"]["name"], "search_weather");
    }

    // ===== Streaming Response Tests (4 tests) =====

    #[test]
    fn test_parse_simple_token() {
        let data = r#"{"id":"chatcmpl-123","choices":[{"delta":{"content":"Hello"},"finish_reason":null}]}"#;

        let chunk = parse_openai_compat_sse_data_strict(data).unwrap();

        match chunk {
            LLMChunk::Token(text) => assert_eq!(text, "Hello"),
            _ => panic!("Expected Token chunk"),
        }
    }

    #[test]
    fn test_parse_tool_call() {
        let data = r#"{"id":"chatcmpl-123","choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_abc123","type":"function","function":{"name":"search","arguments":"{\"q\":\"test\"}"}}]},"finish_reason":null}]}"#;

        let chunk = parse_openai_compat_sse_data_strict(data).unwrap();

        // The chat-completions path emits ToolCallsIndexed carrying the index. #236.
        match chunk {
            LLMChunk::ToolCallsIndexed(calls) => {
                assert_eq!(calls.len(), 1);
                assert_eq!(calls[0].0, 0);
                assert_eq!(calls[0].1.id, "call_abc123");
                assert_eq!(calls[0].1.tool_type, "function");
                assert_eq!(calls[0].1.function.name, "search");
                assert_eq!(calls[0].1.function.arguments, r#"{"q":"test"}"#);
            }
            _ => panic!("Expected ToolCallsIndexed chunk"),
        }
    }

    #[test]
    fn test_parse_done_signal() {
        let data = "[DONE]";

        let chunk = parse_openai_compat_sse_data_strict(data).unwrap();

        assert!(matches!(chunk, LLMChunk::Done));
    }

    #[test]
    fn test_parse_empty_delta() {
        let data = r#"{"id":"chatcmpl-123","choices":[{"delta":{},"finish_reason":null}]}"#;

        let chunk = parse_openai_compat_sse_data_strict(data).unwrap();

        match chunk {
            LLMChunk::Token(text) => assert!(text.is_empty()),
            _ => panic!("Expected empty Token chunk"),
        }
    }

    // ===== Error Handling Tests (2 tests) =====

    #[test]
    fn test_api_error_response() {
        // Test that we can handle API error format
        let error_response = r#"{"error":{"message":"Invalid API key","type":"invalid_request_error","code":"invalid_api_key"}}"#;

        // We can't test the full error flow without a mock server,
        // but we can verify the error format is parseable
        let parsed: serde_json::Result<serde_json::Value> = serde_json::from_str(error_response);
        assert!(parsed.is_ok());

        let error_json = parsed.unwrap();
        assert_eq!(error_json["error"]["message"], "Invalid API key");
        assert_eq!(error_json["error"]["code"], "invalid_api_key");
    }

    #[test]
    fn test_invalid_json_response() {
        let invalid_data = "{not valid json}";

        let result = parse_openai_compat_sse_data_strict(invalid_data);

        assert!(result.is_err());
    }

    // ===== Additional Edge Case Tests =====

    #[test]
    fn test_request_body_with_max_tokens() {
        let messages = vec![Message::user("Hello")];
        let tools: Vec<ToolSchema> = vec![];

        let body = build_openai_compat_body(
            "gpt-4o-mini",
            &messages,
            &tools,
            None,
            Some(4096),
            None,
            None,
        );

        assert_eq!(body["max_tokens"], 4096);
    }

    #[test]
    fn test_multiple_messages_request() {
        let messages = vec![
            Message::system("You are helpful"),
            Message::user("Hi"),
            Message::assistant("Hello!", None),
            Message::user("How are you?"),
        ];
        let tools: Vec<ToolSchema> = vec![];

        let body =
            build_openai_compat_body("gpt-4o-mini", &messages, &tools, None, None, None, None);

        assert_eq!(body["messages"].as_array().unwrap().len(), 4);
    }

    #[test]
    fn test_provider_immutability() {
        // Verify that builder methods work correctly
        let provider = OpenAIProvider::new("key1").with_base_url("https://custom.api.com");

        // Verify all settings are applied
        assert_eq!(provider.api_key, "key1");
        assert_eq!(provider.base_url, "https://custom.api.com");
    }

    #[test]
    fn test_tool_call_partial_delta() {
        // Test tool call with only name (no arguments yet)
        let data = r#"{"id":"chatcmpl-123","choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_123","type":"function","function":{"name":"search"}}]},"finish_reason":null}]}"#;

        let chunk = parse_openai_compat_sse_data_strict(data).unwrap();

        match chunk {
            LLMChunk::ToolCallsIndexed(calls) => {
                assert_eq!(calls[0].0, 0);
                assert_eq!(calls[0].1.id, "call_123");
                assert_eq!(calls[0].1.function.name, "search");
                // Arguments should be empty string when not provided
                assert_eq!(calls[0].1.function.arguments, "");
            }
            _ => panic!("Expected ToolCallsIndexed chunk"),
        }
    }

    #[test]
    fn test_multiple_tool_calls_in_single_chunk() {
        let data = r#"{"id":"chatcmpl-123","choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"search","arguments":"{}"}},{"index":1,"id":"call_2","type":"function","function":{"name":"lookup","arguments":"{}"}}]},"finish_reason":null}]}"#;

        let chunk = parse_openai_compat_sse_data_strict(data).unwrap();

        match chunk {
            LLMChunk::ToolCallsIndexed(calls) => {
                assert_eq!(calls.len(), 2);
                assert_eq!(calls[0].0, 0);
                assert_eq!(calls[0].1.function.name, "search");
                assert_eq!(calls[1].0, 1);
                assert_eq!(calls[1].1.function.name, "lookup");
            }
            _ => panic!("Expected ToolCallsIndexed chunk"),
        }
    }

    #[test]
    fn test_whitespace_in_done_signal() {
        let data = "  [DONE]  ";

        let chunk = parse_openai_compat_sse_data_strict(data).unwrap();

        assert!(matches!(chunk, LLMChunk::Done));
    }

    // ========== MODEL REQUIREMENT ARCHITECTURE TESTS ==========
    // These tests ensure the design principle:
    // "Provider must not have a default model field or with_model() method"

    /// Test: OpenAIProvider does NOT have a model field
    #[test]
    fn openai_provider_has_no_model_field() {
        // This test documents the provider structure:
        // pub struct OpenAIProvider {
        //     client: Client,
        //     api_key: String,
        //     base_url: String,
        //     // NO model field!
        // }
        //
        // If someone adds a model field, this test should be updated
        // to reflect the architecture change.
        let provider = OpenAIProvider::new("test_key");
        // Verify we can access known fields
        assert_eq!(provider.api_key, "test_key");
        assert_eq!(provider.base_url, "https://api.openai.com/v1");
        // There is NO provider.model field to access
    }

    /// Test: OpenAIProvider does NOT have with_model() method
    #[test]
    fn openai_provider_has_no_with_model_method() {
        let provider = OpenAIProvider::new("test_key");

        // Available builder method:
        let provider = provider.with_base_url("https://custom.api.com");

        // There is NO .with_model("gpt-4") method
        // Model is passed to chat_stream() as a parameter

        assert_eq!(provider.base_url, "https://custom.api.com");
    }

    // ===== /responses previous_response_not_found fallback (wiremock) =====

    use futures::StreamExt;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    const PREVIOUS_RESPONSE_NOT_FOUND_BODY: &str = r#"{"error":{"message":"Previous response with id 'resp_stale' not found.","type":"invalid_request_error","param":"previous_response_id","code":"previous_response_not_found"}}"#;

    const RESPONSES_SSE_OK: &str = "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_new\"}}\n\n";
    const CHAT_SSE_OK: &str =
        "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n";
    const SESSION_CACHE_KEY: &str =
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    async fn explicit_wire_fixture_provider(
        base_url: String,
        mode: Option<&str>,
        patterns: Vec<&str>,
    ) -> std::sync::Arc<dyn LLMProvider> {
        let mut instance = json!({
            "provider_type": "openai",
            "base_url": base_url,
            "api_key": "local-fixture",
            "responses_only_models": patterns,
        });
        if let Some(mode) = mode {
            instance["openai_wire_protocol"] = json!(mode);
        }
        crate::provider_factory::create_provider_from_instance(
            &bamboo_config::Config::default(),
            &serde_json::from_value(instance).unwrap(),
            std::env::temp_dir(),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn astra_routes_agent_tools_to_responses_without_a_configured_pattern() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/responses"))
            .respond_with(
                ResponseTemplate::new(200).set_body_raw(RESPONSES_SSE_OK, "text/event-stream"),
            )
            .expect(1)
            .mount(&server)
            .await;
        let provider =
            explicit_wire_fixture_provider(format!("{}/v1", server.uri()), None, vec![]).await;
        let ir = PromptIR {
            system_text: "Follow the project guide.".into(),
            segments: vec![Segment::new(
                SegmentRole::Conversation,
                vec![Message::user("Load the guide.")],
            )],
            ..Default::default()
        };
        let options = LLMRequestOptions {
            request_purpose: Some("agent_loop".into()),
            ..require_load_skill_options()
        };
        let stream = provider
            .chat_stream_ir(
                &ir,
                &[load_skill_tool()],
                Some(8192),
                "gpt-6.3-astra",
                Some(&options),
            )
            .await
            .unwrap();
        assert_eq!(collect_tokens(stream).await, "hi");
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        let body: Value = requests[0].body_json().unwrap();
        assert_eq!(body["model"], "gpt-6.3-astra");
        assert_eq!(body["instructions"], ir.system_text);
        assert_eq!(body["input"][0]["content"], "Load the guide.");
        assert_eq!(body["tools"][0]["name"], "load_skill");
        assert_eq!(
            body["tool_choice"],
            json!({"type":"function","name":"load_skill"})
        );
        assert_eq!(body["parallel_tool_calls"], false);
        assert_eq!(body["reasoning"], json!({"effort":"high"}));
        assert_eq!(body["max_output_tokens"], 8192);
        for field in [
            "messages",
            "max_tokens",
            "reasoning_effort",
            "service_tier",
            "temperature",
            "top_p",
        ] {
            assert!(body.get(field).is_none(), "unexpected field {field}");
        }
    }

    #[tokio::test]
    async fn astra_uses_low_only_for_automatic_text_helpers_that_disable_reasoning() {
        use ReasoningEffort::{Disabled, Max};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/responses"))
            .respond_with(
                ResponseTemplate::new(200).set_body_raw(RESPONSES_SSE_OK, "text/event-stream"),
            )
            .mount(&server)
            .await;
        let provider = responses_provider(&server);
        let cases = [
            (GPT_6_3_ASTRA, "draft_completion", Disabled, "low"),
            (
                GPT_6_3_ASTRA,
                "session_category_suggestion",
                Disabled,
                "low",
            ),
            (GPT_6_3_ASTRA, "side_chat", Disabled, "low"),
            (GPT_6_3_ASTRA, "side_chat", Max, "max"),
            (GPT_6_3_ASTRA, "agent_loop", Disabled, "none"),
            ("gpt-5.6-sol", "side_chat", Disabled, "none"),
        ];
        for (model, purpose, effort, _) in cases {
            let options = LLMRequestOptions {
                request_purpose: Some(purpose.into()),
                reasoning_effort: Some(effort),
                ..Default::default()
            };
            let stream = provider
                .chat_stream_with_options(
                    &[Message::user("hello")],
                    &[],
                    Some(128),
                    model,
                    Some(&options),
                )
                .await
                .unwrap();
            assert_eq!(collect_tokens(stream).await, "hi");
        }
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), cases.len());
        for (request, (model, purpose, _, expected)) in requests.iter().zip(cases) {
            let body: Value = request.body_json().unwrap();
            assert_eq!(body["model"], model);
            assert_eq!(body["reasoning"]["effort"], expected, "{model} {purpose}");
            assert_eq!(body["max_output_tokens"], 128);
        }
    }

    #[tokio::test]
    async fn explicit_openai_wire_protocol_pins_same_alias_to_distinct_http_endpoints() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(CHAT_SSE_OK),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/responses"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(RESPONSES_SSE_OK),
            )
            .expect(1)
            .mount(&server)
            .await;
        let alias = "gateway/same-alias";
        for (mode, patterns) in [("chat_completions", vec![alias]), ("responses", vec![])] {
            let provider = explicit_wire_fixture_provider(
                format!("{}/v1", server.uri()),
                Some(mode),
                patterns,
            )
            .await;
            let mut stream = provider
                .chat_stream(&[Message::user("hello")], &[], Some(1024), alias)
                .await
                .unwrap();
            let mut found = false;
            while let Some(chunk) = stream.next().await {
                if matches!(chunk.unwrap(), LLMChunk::Token(text) if text == "hi") {
                    found = true;
                }
            }
            assert!(found, "mode {mode} should produce fixture text");
        }
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].url.path(), "/v1/chat/completions");
        assert_eq!(requests[1].url.path(), "/v1/responses");
        for request in requests {
            assert_eq!(request.body_json::<Value>().unwrap()["model"], alias);
        }
    }

    #[tokio::test]
    async fn explicit_openai_chat_never_retries_responses_but_legacy_still_does() {
        for mode in [Some("chat_completions"), Some("legacy"), None] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/v1/chat/completions"))
                .respond_with(ResponseTemplate::new(400).set_body_string("Use the /responses API"))
                .expect(1)
                .mount(&server)
                .await;
            let should_fallback = mode != Some("chat_completions");
            Mock::given(method("POST"))
                .and(path("/v1/responses"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "text/event-stream")
                        .set_body_string(RESPONSES_SSE_OK),
                )
                .expect(u64::from(should_fallback))
                .mount(&server)
                .await;
            let provider =
                explicit_wire_fixture_provider(format!("{}/v1", server.uri()), mode, vec![]).await;
            let result = provider
                .chat_stream(
                    &[Message::user("hello")],
                    &[],
                    Some(1024),
                    "gateway/same-alias",
                )
                .await;
            if should_fallback {
                let mut stream = result.unwrap();
                while let Some(chunk) = stream.next().await {
                    chunk.unwrap();
                }
            } else {
                assert!(matches!(result, Err(LLMError::RequestFailed(message))
                    if message.contains("pinned to chat_completions")));
            }
            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), 1 + usize::from(should_fallback));
            assert_eq!(requests[0].url.path(), "/v1/chat/completions");
            if should_fallback {
                assert_eq!(requests[1].url.path(), "/v1/responses");
            }
        }
    }

    #[tokio::test]
    async fn explicit_openai_wire_disables_inference_redirects_but_not_catalog_redirects() {
        for (mode, source, target, status) in [
            (
                "chat_completions",
                "/v1/chat/completions",
                "/v1/responses",
                307,
            ),
            ("responses", "/v1/responses", "/v1/chat/completions", 308),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(source))
                .respond_with(ResponseTemplate::new(status).insert_header("location", target))
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path(target))
                .respond_with(ResponseTemplate::new(200))
                .expect(0)
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/v1/models"))
                .respond_with(ResponseTemplate::new(307).insert_header("location", "/catalog"))
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/catalog"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(json!({"data":[{"id":"fixture"}]})),
                )
                .expect(1)
                .mount(&server)
                .await;
            let provider =
                explicit_wire_fixture_provider(format!("{}/v1", server.uri()), Some(mode), vec![])
                    .await;
            assert_eq!(
                provider.list_models().await.unwrap(),
                vec!["fixture".to_owned()]
            );
            let result = provider
                .chat_stream(&[Message::user("hello")], &[], Some(1024), "fixture")
                .await;
            assert!(matches!(result, Err(LLMError::RequestFailed(message))
                if message.contains("Redirects are disabled") && message.contains("configure the final base URL")));
            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), 3);
            assert_eq!(requests[2].url.path(), source);
        }
    }

    #[tokio::test]
    async fn chat_to_responses_fallback_preserves_equivalent_tool_choices() {
        let chat_read = json!({"type":"function","function":{"name":"Read"}});
        let responses_read = json!({"type":"function","name":"Read"});
        let chat_allowed = json!({
            "type":"allowed_tools","allowed_tools":{"mode":"required","tools":[
                chat_read.clone(), {"type":"function","function":{"name":"Glob"}}
            ]}
        });
        let responses_allowed = json!({
            "type":"allowed_tools","mode":"required","tools":[
                {"type":"function","name":"Glob"}, responses_read.clone()
            ]
        });
        for (chat, responses, retry) in [
            (json!("required"), json!("required"), true),
            (json!("none"), json!("none"), true),
            (chat_read.clone(), responses_read.clone(), true),
            (chat_allowed, responses_allowed, true),
            (json!("required"), json!("auto"), false),
            (
                chat_read,
                json!({
                    "type":"allowed_tools","mode":"required","tools":[responses_read]
                }),
                false,
            ),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/chat/completions"))
                .respond_with(ResponseTemplate::new(400).set_body_string("Use the /responses API"))
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/responses"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "text/event-stream")
                        .set_body_string(RESPONSES_SSE_OK),
                )
                .expect(u64::from(retry))
                .mount(&server)
                .await;
            let overrides = serde_json::from_value(json!({
                "endpoints": {
                    "chat_completions": {"body_patch":[{"path":"tool_choice","value":chat}]},
                    "responses": {"body_patch":[{"path":"tool_choice","value":responses}]}
                }
            }))
            .unwrap();
            let provider = OpenAIProvider::new("fixture")
                .with_base_url(server.uri())
                .with_client(Client::builder().no_proxy().build().unwrap())
                .with_request_overrides(Some(overrides));
            let result = provider
                .chat_stream(
                    &[Message::user("Find a file")],
                    &[footprint_schema("Read"), footprint_schema("Glob")],
                    Some(1024),
                    "fixture",
                )
                .await;
            if retry {
                let mut stream = result.unwrap();
                while let Some(chunk) = stream.next().await {
                    chunk.unwrap();
                }
            } else {
                assert!(matches!(result, Err(LLMError::RequestFailed(message))
                    if message.contains("would change the configured tool choice")));
            }
            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), 1 + usize::from(retry));
            assert_eq!(
                requests[0].body_json::<Value>().unwrap()["tool_choice"],
                chat
            );
            if retry {
                assert_eq!(
                    requests[1].body_json::<Value>().unwrap()["tool_choice"],
                    responses
                );
            }
        }
    }

    #[tokio::test]
    async fn max_reasoning_effort_reaches_actual_http_requests_for_model_aliases() {
        for (endpoint, effort_pointer, sse) in [
            ("/chat/completions", "/reasoning_effort", CHAT_SSE_OK),
            ("/responses", "/reasoning/effort", RESPONSES_SSE_OK),
        ] {
            for model in [
                "deepseek-flash",
                "gpt-6.1-sol",
                "gemini-compatible-alias",
                "google/custom-route",
                "custom-route",
            ] {
                let server = MockServer::start().await;
                Mock::given(method("POST"))
                    .and(path(endpoint))
                    .respond_with(
                        ResponseTemplate::new(200)
                            .insert_header("content-type", "text/event-stream")
                            .set_body_string(sse),
                    )
                    .expect(1)
                    .mount(&server)
                    .await;

                let mut provider = OpenAIProvider::new("test-key")
                    .with_base_url(server.uri())
                    .with_client(Client::builder().no_proxy().build().unwrap());
                if endpoint == "/responses" {
                    provider = provider.with_responses_only_models(vec![model.to_string()]);
                }
                let options = LLMRequestOptions {
                    reasoning_effort: Some(ReasoningEffort::Max),
                    ..Default::default()
                };
                let mut stream = provider
                    .chat_stream_with_options(
                        &[Message::user("hello")],
                        &[],
                        Some(32_000),
                        model,
                        Some(&options),
                    )
                    .await
                    .expect("max request must succeed");
                while let Some(chunk) = stream.next().await {
                    chunk.expect("valid SSE response");
                }

                let requests = server.received_requests().await.unwrap();
                let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
                assert_eq!(body["model"], model);
                assert_eq!(
                    body.pointer(effort_pointer),
                    Some(&json!("max")),
                    "{endpoint} {model}"
                );
            }
        }
    }

    #[tokio::test]
    async fn rejected_max_reasoning_effort_is_not_retried_without_reasoning() {
        for endpoint in ["/chat/completions", "/responses"] {
            for provider_default in [false, true] {
                let server = MockServer::start().await;
                Mock::given(method("POST"))
                .and(path(endpoint))
                .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                    "error": {
                        "message": "Unsupported value: reasoning_effort 'max' is not supported with this model",
                        "type": "invalid_request_error",
                        "param": "reasoning_effort"
                    }
                })))
                .expect(1)
                .mount(&server)
                .await;
                let mut provider = OpenAIProvider::new("test-key")
                    .with_base_url(server.uri())
                    .with_client(Client::builder().no_proxy().build().unwrap())
                    .with_reasoning_effort(Some(if provider_default {
                        ReasoningEffort::Max
                    } else {
                        ReasoningEffort::High
                    }));
                if endpoint == "/responses" {
                    provider = provider.with_responses_only_models(vec!["gpt-5.6-sol".to_string()]);
                }
                let options = (!provider_default).then_some(LLMRequestOptions {
                    reasoning_effort: Some(ReasoningEffort::Max),
                    ..Default::default()
                });
                let error = match provider
                    .chat_stream_with_options(
                        &[Message::user("hello")],
                        &[],
                        None,
                        "gpt-5.6-sol",
                        options.as_ref(),
                    )
                    .await
                {
                    Ok(_) => panic!("rejected max must surface the upstream error"),
                    Err(error) => error,
                };
                assert!(error.to_string().contains("HTTP 400"));
                assert_eq!(
                    server.received_requests().await.unwrap().len(),
                    1,
                    "{endpoint}"
                );
            }
        }
    }

    fn load_skill_tool() -> ToolSchema {
        ToolSchema {
            schema_type: "function".to_string(),
            function: FunctionSchema {
                name: "load_skill".to_string(),
                description: "Load one skill".to_string(),
                parameters: serde_json::json!({"type": "object"}),
            },
        }
    }

    fn require_load_skill_options() -> LLMRequestOptions {
        LLMRequestOptions {
            required_tool: Some("load_skill".to_string()),
            parallel_tool_calls: Some(false),
            reasoning_effort: Some(bamboo_domain::ReasoningEffort::High),
            ..Default::default()
        }
    }

    /// Emulates the real OpenAI contract: a request chaining a stale (or never
    /// stored) `previous_response_id` fails with 400
    /// `previous_response_not_found`; a request without it streams normally.
    struct PreviousResponseNotFoundResponder;

    impl Respond for PreviousResponseNotFoundResponder {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let body: serde_json::Value =
                serde_json::from_slice(&request.body).expect("JSON request body");
            if body.get("previous_response_id").is_some() {
                ResponseTemplate::new(400).set_body_string(PREVIOUS_RESPONSE_NOT_FOUND_BODY)
            } else {
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(RESPONSES_SSE_OK)
            }
        }
    }

    fn responses_provider(server: &MockServer) -> OpenAIProvider {
        OpenAIProvider::new("test-key")
            .with_base_url(server.uri())
            .with_responses_only_models(vec!["gpt-5*".to_string()])
    }

    fn planned_agent_loop_options() -> LLMRequestOptions {
        LLMRequestOptions {
            session_id: Some("raw-session-must-not-reach-wire".to_string()),
            request_purpose: Some("agent_loop".to_string()),
            responses: Some(ResponsesRequestOptions {
                prompt_cache_key: Some(SESSION_CACHE_KEY.to_string()),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn prompt_cache_key_override(patch: BodyPatch) -> RequestOverridesConfig {
        RequestOverridesConfig {
            common: RequestScopeOverride {
                headers: Default::default(),
                body_patch: vec![patch],
            },
            endpoints: Default::default(),
            rules: Vec::new(),
        }
    }

    #[tokio::test]
    async fn agent_loop_cache_affinity_key_reaches_actual_responses_body_without_session_id() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/responses"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(RESPONSES_SSE_OK),
            )
            .expect(1)
            .mount(&server)
            .await;

        let provider = responses_provider(&server);
        let options = planned_agent_loop_options();
        let _stream = provider
            .chat_stream_with_options(
                &[Message::user("hello")],
                &[],
                None,
                "gpt-5.6-sol",
                Some(&options),
            )
            .await
            .expect("agent-loop Responses request");

        let requests = server.received_requests().await.expect("requests recorded");
        let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(body["prompt_cache_key"], SESSION_CACHE_KEY);
        assert!(!body.to_string().contains("raw-session-must-not-reach-wire"));
    }

    #[tokio::test]
    async fn responses_request_overrides_replace_or_remove_generated_affinity_key() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/responses"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(RESPONSES_SSE_OK),
            )
            .expect(2)
            .mount(&server)
            .await;

        let replace_provider = responses_provider(&server).with_request_overrides(Some(
            prompt_cache_key_override(BodyPatch {
                path: "prompt_cache_key".to_string(),
                op: BodyPatchOp::Set,
                value: Some(PatchValue::Json(json!("operator-key"))),
            }),
        ));
        let remove_provider = responses_provider(&server).with_request_overrides(Some(
            prompt_cache_key_override(BodyPatch {
                path: "prompt_cache_key".to_string(),
                op: BodyPatchOp::Remove,
                value: None,
            }),
        ));
        let options = planned_agent_loop_options();

        for provider in [&replace_provider, &remove_provider] {
            let _stream = provider
                .chat_stream_with_options(
                    &[Message::user("hello")],
                    &[],
                    None,
                    "gpt-5.6-sol",
                    Some(&options),
                )
                .await
                .expect("overridden Responses request");
        }

        let requests = server.received_requests().await.expect("requests recorded");
        let replaced: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
        let removed: serde_json::Value = serde_json::from_slice(&requests[1].body).unwrap();
        assert_eq!(replaced["prompt_cache_key"], "operator-key");
        assert!(removed.get("prompt_cache_key").is_none());
    }

    #[tokio::test]
    async fn responses_can_disable_generated_explicit_cache_without_dropping_key() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/responses"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(RESPONSES_SSE_OK),
            )
            .expect(1)
            .mount(&server)
            .await;

        let provider = responses_provider(&server).with_explicit_prompt_cache(false);
        let mut stable = Message::user("stable prefix");
        stable.id = "stable-message".to_string();
        let options = LLMRequestOptions {
            responses: Some(ResponsesRequestOptions {
                prompt_cache_key: Some("session-cache-key".to_string()),
                ..Default::default()
            }),
            cache: Some(crate::cache::PromptCachePlan {
                breakpoint_message_ids: vec!["stable-message".to_string()],
                ..Default::default()
            }),
            ..Default::default()
        };

        let _stream = provider
            .chat_stream_with_options(&[stable], &[], None, "gpt-5.6-sol", Some(&options))
            .await
            .expect("Responses request without generated explicit cache fields");

        let requests = server.received_requests().await.expect("requests recorded");
        let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(body["prompt_cache_key"], "session-cache-key");
        assert!(body.get("prompt_cache_options").is_none());
        assert!(!body.to_string().contains("prompt_cache_breakpoint"));
    }

    #[tokio::test]
    async fn responses_engine_default_preserves_explicit_caller_policy() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/responses"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(RESPONSES_SSE_OK),
            )
            .expect(1)
            .mount(&server)
            .await;

        let guide = bamboo_domain::ContextBlock::new(
            ContextBlockType::ToolGuide,
            bamboo_domain::ContextBlockPriority::High,
            bamboo_domain::ContextBlockStability::SessionStable,
            "Tool guide",
            "fixed caller guide",
        )
        .render_runtime_context_message();
        let mut options = planned_agent_loop_options();
        let explicit = json!({"mode": "explicit", "ttl": "12h"});
        options.responses.as_mut().unwrap().prompt_cache_options = Some(explicit.clone());
        let cache = crate::cache::PromptCachePlan {
            breakpoint_message_ids: vec![guide.id.clone()],
            ..Default::default()
        };
        options.cache = Some(cache.clone());
        let ir = PromptIR {
            segments: vec![crate::prompt_ir::Segment::new(
                SegmentRole::StablePrefix,
                vec![guide],
            )],
            cache,
            ..Default::default()
        };
        let _stream = responses_provider(&server)
            .chat_stream_ir(&ir, &[], None, "gpt-5.6-sol", Some(&options))
            .await
            .unwrap();

        let requests = server.received_requests().await.unwrap();
        let body: Value = requests[0].body_json().unwrap();
        assert_eq!(body["prompt_cache_options"], explicit);
        assert_eq!(
            body["input"][0]["content"][0]["prompt_cache_breakpoint"]["mode"],
            "explicit",
        );
    }

    #[tokio::test]
    async fn responses_direct_multi_marker_caller_keeps_explicit_default() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/responses"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(RESPONSES_SSE_OK),
            )
            .expect(1)
            .mount(&server)
            .await;

        let messages = (1..=4)
            .map(|index| Message::user(format!("fixed caller breakpoint {index}")))
            .collect::<Vec<_>>();
        let mut options = planned_agent_loop_options();
        options.cache = Some(crate::cache::PromptCachePlan {
            breakpoint_message_ids: messages.iter().map(|message| message.id.clone()).collect(),
            ..Default::default()
        });
        let _stream = responses_provider(&server)
            .chat_stream_with_options(&messages, &[], None, "gpt-5.6-sol", Some(&options))
            .await
            .unwrap();

        let requests = server.received_requests().await.unwrap();
        let body: Value = requests[0].body_json().unwrap();
        let markers = body["input"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|item| item["content"].as_array())
            .flatten()
            .filter(|part| part["prompt_cache_breakpoint"]["mode"] == "explicit")
            .count();
        assert_eq!(markers, 4);
        assert_eq!(body["prompt_cache_options"]["mode"], "explicit");
    }

    #[tokio::test]
    async fn chat_completions_forces_named_required_tool_on_wire() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(CHAT_SSE_OK),
            )
            .expect(1)
            .mount(&server)
            .await;
        let provider = OpenAIProvider::new("test-key").with_base_url(server.uri());
        let tools = vec![load_skill_tool()];
        let mut options = require_load_skill_options();
        options.session_id = Some("raw-session-must-not-reach-chat-wire".to_string());
        options.request_purpose = Some("agent_loop".to_string());
        options.responses = Some(ResponsesRequestOptions {
            prompt_cache_key: Some(SESSION_CACHE_KEY.to_string()),
            ..Default::default()
        });

        let _stream = provider
            .chat_stream_with_options(
                &[Message::user("activate")],
                &tools,
                None,
                "deepseek-v4-pro",
                Some(&options),
            )
            .await
            .expect("forced chat request");

        let requests = server.received_requests().await.expect("requests recorded");
        let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(
            body["tool_choice"],
            serde_json::json!({
                "type": "function",
                "function": {"name": "load_skill"}
            })
        );
        assert_eq!(body["parallel_tool_calls"], false);
        assert_eq!(body["reasoning_effort"], "high");
        assert!(body.get("prompt_cache_key").is_none());
        assert!(!body
            .to_string()
            .contains("raw-session-must-not-reach-chat-wire"));
    }

    #[tokio::test]
    async fn chat_completions_production_stream_defers_done_until_usage_trailer() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(
                        concat!(
                            "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"},\"finish_reason\":null}]}\n",
                            "\n",
                            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":null}\n",
                            "\n",
                            "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":1000,\"completion_tokens\":120,\"prompt_tokens_details\":{\"cached_tokens\":768},\"completion_tokens_details\":{\"reasoning_tokens\":20}}}\n",
                            "\n",
                            "data: [DONE]\n",
                            "\n",
                        ),
                    ),
            )
            .expect(1)
            .mount(&server)
            .await;
        let provider = OpenAIProvider::new("test-key").with_base_url(server.uri());

        let mut stream = provider
            .chat_stream(&[Message::user("hello")], &[], None, "gpt-4o")
            .await
            .expect("chat stream");
        let mut chunks = Vec::new();
        while let Some(chunk) = stream.next().await {
            chunks.push(chunk.expect("stream chunk"));
        }

        assert_eq!(chunks.len(), 3);
        assert!(matches!(&chunks[0], LLMChunk::Token(text) if text == "answer"));
        assert!(matches!(
            chunks[1],
            LLMChunk::ProviderUsage {
                input_tokens: Some(1000),
                output_tokens: Some(120),
                reasoning_tokens: Some(20),
                cache_read_input_tokens: Some(768),
                ..
            }
        ));
        assert!(matches!(chunks[2], LLMChunk::Done));
        assert_eq!(
            chunks
                .iter()
                .filter(|chunk| matches!(chunk, LLMChunk::Done))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn responses_sends_optional_subagent_schema_with_explicit_non_strict_mode() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/responses"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(RESPONSES_SSE_OK),
            )
            .expect(1)
            .mount(&server)
            .await;
        let provider = responses_provider(&server);
        let tools = vec![ToolSchema {
            schema_type: "function".into(),
            function: FunctionSchema {
                name: "SubAgent".into(),
                description: "Delegate a bounded task; omit unused routing fields".into(),
                parameters: serde_json::json!({
                    "type":"object", "additionalProperties":false,
                    "properties": {
                        "intent":{"type":"string"}, "target":{"type":"string"},
                        "role":{"type":"string"}, "message":{"type":"string"},
                        "reply_to":{"type":"string"}
                    }
                }),
            },
        }];
        let _stream = provider
            .chat_stream(&[Message::user("audit worktrees")], &tools, None, "gpt-5.2")
            .await
            .expect("ordinary Responses request");
        let requests = server.received_requests().await.expect("recorded requests");
        let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(body["tools"][0]["name"], "SubAgent");
        assert_eq!(body["tools"][0]["strict"], false);
        assert!(body["tools"][0]["parameters"].get("required").is_none());
        assert_eq!(
            body["tools"][0]["parameters"]["additionalProperties"],
            false
        );
        assert_eq!(body["tool_choice"], "auto");
    }

    #[tokio::test]
    async fn responses_forces_named_required_tool_on_wire() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/responses"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(RESPONSES_SSE_OK),
            )
            .expect(1)
            .mount(&server)
            .await;
        let provider = responses_provider(&server);
        let tools = vec![load_skill_tool()];
        let options = require_load_skill_options();

        let _stream = provider
            .chat_stream_with_options(
                &[Message::user("activate")],
                &tools,
                None,
                "gpt-5.2",
                Some(&options),
            )
            .await
            .expect("forced Responses request");

        let requests = server.received_requests().await.expect("requests recorded");
        let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(
            body["tool_choice"],
            serde_json::json!({"type": "function", "name": "load_skill"})
        );
        assert_eq!(body["parallel_tool_calls"], false);
        assert_eq!(body["reasoning"]["effort"], "high");
    }

    #[tokio::test]
    async fn required_tool_missing_from_schemas_fails_before_network() {
        let provider = OpenAIProvider::new("test-key");
        let result = provider
            .chat_stream_with_options(
                &[Message::user("activate")],
                &[],
                None,
                "deepseek-v4-pro",
                Some(&require_load_skill_options()),
            )
            .await;
        let error = match result {
            Ok(_) => panic!("missing required schema must fail closed"),
            Err(error) => error,
        };
        assert!(error
            .to_string()
            .contains("required tool schema 'load_skill' was not offered"));
    }

    fn options_with_previous_response_id(id: Option<&str>) -> LLMRequestOptions {
        LLMRequestOptions {
            responses: Some(ResponsesRequestOptions {
                previous_response_id: id.map(str::to_string),
                store: Some(false),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    async fn collect_tokens(mut stream: LLMStream) -> String {
        let mut text = String::new();
        while let Some(chunk) = stream.next().await {
            match chunk.expect("stream chunk") {
                LLMChunk::Token(token) => text.push_str(&token),
                LLMChunk::Done => break,
                _ => {}
            }
        }
        text
    }

    #[tokio::test]
    async fn responses_retries_without_previous_response_id_on_not_found() {
        let (events, _scope) = output_limits::capture();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/responses"))
            .respond_with(PreviousResponseNotFoundResponder)
            .expect(2)
            .mount(&server)
            .await;

        let masking = KeywordMaskingConfig {
            entries: vec![bamboo_config::KeywordEntry::regex(r"\p{Han}+")],
        };
        let sample = "hello 青熊示例";
        let preview = masking.preview_masking(sample).unwrap();
        let provider = responses_provider(&server)
            .with_client(crate::http_client::build_direct_gateway_client(false).unwrap())
            .with_masking(masking);
        let mut options = options_with_previous_response_id(Some("resp_stale"));
        options.session_id = Some("resumed-session".to_string());
        options.request_purpose = Some("agent_loop".to_string());
        options
            .responses
            .as_mut()
            .expect("Responses options")
            .prompt_cache_key = Some(SESSION_CACHE_KEY.to_string());
        let stream = provider
            .chat_stream_with_options(
                &[Message::user(sample)],
                &[],
                None,
                "gpt-5.6",
                Some(&options),
            )
            .await
            .expect("fallback retry without previous_response_id must succeed");

        assert_eq!(collect_tokens(stream).await, "hi");

        // First request chained the stale id; the retry dropped it but kept the
        // full input array, so no context was lost.
        let requests = server.received_requests().await.expect("requests recorded");
        output_limits::assert_requests(&events, &requests, None, "omitted");
        assert_eq!(requests.len(), 2);
        let first: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
        let second: serde_json::Value = serde_json::from_slice(&requests[1].body).unwrap();
        assert_eq!(first["previous_response_id"], "resp_stale");
        assert!(second.get("previous_response_id").is_none());
        assert_eq!(first["input"], second["input"]);
        assert!(first["input"].to_string().contains(&preview.text));
        assert!(!first.to_string().contains("青熊示例"));
        assert!(!second.to_string().contains("青熊示例"));
        assert_eq!(first["prompt_cache_key"], SESSION_CACHE_KEY);
        assert_eq!(second["prompt_cache_key"], SESSION_CACHE_KEY);
        assert!(!first.to_string().contains("resumed-session"));
        assert!(!second.to_string().contains("resumed-session"));
    }

    #[test]
    fn chat_only_guidance_requires_an_explicit_instruction_on_a_pinned_responses_instance() {
        let mut provider = OpenAIProvider::new("fixture");
        let status = reqwest::StatusCode::BAD_REQUEST;
        let hint = "Please use the Chat Completions API.";
        assert!(matches!(
            provider.responses_error(status, hint),
            LLMError::Api(_)
        ));
        provider.wire_protocol = OpenAiWireProtocol::Responses;
        assert!(matches!(
            provider.responses_error(reqwest::StatusCode::TOO_MANY_REQUESTS, hint),
            LLMError::Api(_)
        ));
        for other in [
            "Do not use Chat Completions.",
            "Unsupported parameter from /v1/chat/completions",
            "The parameter requires Chat Completions.",
            r#"{"error":{"message":"Use Chat Completions","param":"tools"}}"#,
            r#"{"error":{"message":"Invalid input","param":"Use Chat Completions"}}"#,
            "This model only supports Chat Completions and Responses.",
        ] {
            assert!(
                matches!(provider.responses_error(status, other), LLMError::Api(message) if message.ends_with(other))
            );
        }
        for directive in [
            hint,
            "Did you mean to use v1/chat/completions?",
            "This model is only supported on the Chat Completions endpoint.",
            r#"{"message":"This model requires the Chat Completions API."}"#,
        ] {
            assert!(matches!(
                provider.responses_error(status, directive),
                LLMError::RequestFailed(_)
            ));
        }
    }

    #[tokio::test]
    async fn responses_pin_explains_chat_only_rejection_without_switching_protocol() {
        for (stale, message) in [
            (false, "Use the /v1/chat/completions endpoint instead."),
            (
                true,
                r#"{"error":{"message":"This model only supports Chat Completions."}}"#,
            ),
        ] {
            let server = MockServer::start().await;
            if stale {
                Mock::given(method("POST"))
                    .and(path("/v1/responses"))
                    .respond_with(
                        ResponseTemplate::new(404)
                            .set_body_string(PREVIOUS_RESPONSE_NOT_FOUND_BODY),
                    )
                    .up_to_n_times(1)
                    .with_priority(1)
                    .expect(1)
                    .mount(&server)
                    .await;
            }
            Mock::given(method("POST"))
                .and(path("/v1/responses"))
                .respond_with(ResponseTemplate::new(400).set_body_string(message))
                .expect(1)
                .mount(&server)
                .await;
            let provider = explicit_wire_fixture_provider(
                format!("{}/v1", server.uri()),
                Some("responses"),
                vec![],
            )
            .await;
            let options = options_with_previous_response_id(stale.then_some("resp_stale"));
            let error = provider
                .chat_stream_with_options(
                    &[Message::user("hello")],
                    &[],
                    None,
                    "alias",
                    Some(&options),
                )
                .await
                .err()
                .expect("a protocol rejection must surface to the caller");

            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), 1 + usize::from(stale));
            assert!(requests
                .iter()
                .all(|request| request.url.path() == "/v1/responses"));
            assert!(matches!(error, LLMError::RequestFailed(message)
                if message.contains("pinned to responses") && message.contains("chat_completions")));
        }
    }

    #[tokio::test]
    async fn responses_does_not_retry_unrelated_400_errors() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/responses"))
            .respond_with(ResponseTemplate::new(400).set_body_string(
                r#"{"error":{"message":"The model `gpt-x` does not exist","type":"invalid_request_error","param":"model","code":"model_not_found"}}"#,
            ))
            .expect(1)
            .mount(&server)
            .await;

        let provider = responses_provider(&server);
        let options = options_with_previous_response_id(Some("resp_stale"));
        let error = match provider
            .chat_stream_with_options(
                &[Message::user("hello")],
                &[],
                None,
                "gpt-5.2",
                Some(&options),
            )
            .await
        {
            Ok(_) => panic!("unrelated 400 must not trigger the continuation fallback"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("model_not_found"));
    }

    #[tokio::test]
    async fn responses_does_not_retry_not_found_when_no_continuation_was_sent() {
        // A broken upstream that answers `previous_response_not_found` even though
        // no id was sent must NOT put the provider into a retry loop.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/responses"))
            .respond_with(
                ResponseTemplate::new(400).set_body_string(PREVIOUS_RESPONSE_NOT_FOUND_BODY),
            )
            .expect(1)
            .mount(&server)
            .await;

        let provider = responses_provider(&server);
        let options = options_with_previous_response_id(None);
        let error = match provider
            .chat_stream_with_options(
                &[Message::user("hello")],
                &[],
                None,
                "gpt-5.2",
                Some(&options),
            )
            .await
        {
            Ok(_) => panic!("no continuation sent → surface the upstream error as-is"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("previous_response_not_found"));
    }
}
