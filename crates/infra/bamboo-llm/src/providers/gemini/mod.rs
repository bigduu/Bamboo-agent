//! Google Gemini provider implementation.

#[cfg(feature = "litellm-wire-types")]
mod litellm;
mod stream;

pub use stream::{parse_gemini_sse_event, GeminiStreamState};

use super::{Inference, ProviderCore};
use crate::providers::common::log_identity;
use async_trait::async_trait;
use reqwest::{
    header::{HeaderMap, HeaderValue, CONTENT_TYPE},
    Client,
};
use serde_json::{json, Value};
pub(super) use stream::proxy_stream;

use crate::protocol::gemini::GeminiRequest;
use crate::protocol::ToProvider;
use crate::provider::{
    LLMError, LLMProvider, LLMRequestOptions, LLMStream, ProviderVisibleToolFootprint,
    ProviderVisibleToolSegment, ProviderVisibleToolSegmentKind, Result,
};
use crate::providers::common::model_fetcher;
use crate::providers::common::request_overrides;
use crate::types::LLMChunk;
use bamboo_config::{KeywordMaskingConfig, RequestOverridesConfig};
use bamboo_domain::{Message, ProviderTranscriptGroup, ReasoningEffort, ToolSchema};

pub(crate) fn apply_required_tool_choice(body: &mut Value, required_tool: Option<&str>) {
    if let Some(name) = required_tool {
        body["toolConfig"] = json!({
            "functionCallingConfig": {
                "mode": "ANY",
                "allowedFunctionNames": [name]
            }
        });
    }
}

pub(crate) fn apply_generation_config(
    request: &mut GeminiRequest,
    max_output_tokens: Option<u32>,
    reasoning_effort: Option<ReasoningEffort>,
) {
    if max_output_tokens.is_none() && reasoning_effort.is_none() {
        return;
    }
    let mut generation_config = serde_json::Map::new();
    if let Some(max_tokens) = max_output_tokens {
        generation_config.insert("maxOutputTokens".to_string(), json!(max_tokens));
    }
    if let Some(effort) = reasoning_effort {
        generation_config.insert(
            "thinkingConfig".to_string(),
            json!({ "thinkingLevel": effort.as_str().to_ascii_uppercase() }),
        );
    }
    request.generation_config = Some(Value::Object(generation_config));
}

/// Reasoning controls supported by a known Gemini model family.
#[doc(hidden)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum GeminiReasoningControl {
    Level,
    Budget,
    Unsupported,
    Unknown,
}

/// Use the same model classification for automatic effort and request conversion.
#[doc(hidden)]
pub fn reasoning_control_for_model(model: &str) -> GeminiReasoningControl {
    use GeminiReasoningControl::{Budget, Level, Unknown, Unsupported};

    let model = model
        .rsplit('/')
        .next()
        .unwrap_or(model)
        .to_ascii_lowercase();
    let Some(version) = model.strip_prefix("gemini-") else {
        return Unknown;
    };
    if matches!(
        version,
        "flash-latest" | "flash-lite-latest" | "pro-latest" | "robotics-er-2-preview"
    ) || version
        .split(['.', '-'])
        .next()
        .and_then(|major| major.parse::<u32>().ok())
        .is_some_and(|major| major >= 3)
    {
        Level
    } else if version.starts_with("2.5-") {
        Budget
    } else if version.starts_with("2.0-") || version.starts_with("1.") || version == "pro" {
        Unsupported
    } else {
        Unknown
    }
}

/// Google Gemini API provider.
pub struct GeminiProvider {
    core: ProviderCore,
    #[cfg(feature = "litellm-wire-types")]
    litellm_wire_types: bool,
}

impl GeminiProvider {
    pub(crate) const DEFAULT_BASE_URL: &'static str =
        "https://generativelanguage.googleapis.com/v1beta";

    /// Create a new Gemini provider with an API key.
    pub fn new(api_key: impl Into<String>) -> Self {
        Self::from_core(ProviderCore::new(api_key, Self::DEFAULT_BASE_URL))
    }

    pub(crate) fn from_core(core: ProviderCore) -> Self {
        Self {
            core,
            #[cfg(feature = "litellm-wire-types")]
            litellm_wire_types: false,
        }
    }

    /// Use the generated LiteLLM types for native Gemini requests.
    /// Signed turns from this provider replay through the native transcript.
    #[cfg(feature = "litellm-wire-types")]
    pub fn with_litellm_wire_types(mut self) -> Self {
        self.litellm_wire_types = true;
        self
    }

    /// Select Bamboo's original Gemini wire adapter.
    #[cfg(feature = "litellm-wire-types")]
    pub fn without_litellm_wire_types(mut self) -> Self {
        self.litellm_wire_types = false;
        self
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

    /// Set a custom base URL (e.g., for proxies or alternative endpoints).
    pub fn with_base_url(mut self, url: impl Into<String>) -> Self {
        self.core.base_url = url.into();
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

    fn build_headers(
        &self,
        endpoint: &str,
        model: Option<&str>,
        session_id: Option<&str>,
    ) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        // Authenticate via header rather than a `?key=` URL query parameter so
        // the API key never leaks into HTTP/proxy/debug logs (issue #12).
        // A malformed/non-ASCII key surfaces as `LLMError::Auth` instead of
        // being silently dropped (which would send an unauthenticated request
        // and produce a confusing 401) — mirrors the Anthropic sibling.
        headers.insert(
            "x-goog-api-key",
            HeaderValue::from_str(&self.core.api_key)
                .map_err(|e| LLMError::Auth(format!("Invalid API key: {}", e)))?,
        );
        // `x-goog-api-key` is intentionally overridable: `request_overrides`
        // (applied next) may replace it for per-endpoint/operator auth overrides.
        request_overrides::apply_overrides_to_session_headers(
            &mut headers,
            self.core.request_overrides.as_ref(),
            endpoint,
            model,
            session_id,
        );
        Ok(headers)
    }

    /// Build the `streamGenerateContent` URL for `model`. Auth travels via the
    /// `x-goog-api-key` header (see [`GeminiProvider::build_headers`]), so the
    /// API key never appears in this URL.
    fn stream_url(&self, model: &str) -> String {
        // Gemini returns a JSON array when `alt=sse` is omitted even though the
        // endpoint name is `streamGenerateContent`. The downstream adapter is
        // intentionally an SSE parser, so request the SSE representation
        // explicitly instead of silently producing an empty assistant turn.
        format!(
            "{}/models/{}:streamGenerateContent?alt=sse",
            self.core.base_url, model
        )
    }

    /// Build the `list_models` URL. Auth travels via the `x-goog-api-key`
    /// header (see [`GeminiProvider::build_headers`]), so the API key never
    /// appears in this URL.
    fn list_models_url(&self) -> String {
        format!("{}/models", self.core.base_url.trim_end_matches('/'))
    }
}

#[cfg(feature = "litellm-wire-types")]
#[derive(Default)]
pub(super) struct LiteLlmRequestOptions<'a> {
    replay: Option<litellm::replay::NativeReplay<'a>>,
    reasoning_overridden: bool,
}

impl<P> Inference<'_, P> {
    pub(super) fn gemini_body(
        &self,
        #[cfg(feature = "litellm-wire-types")] litellm_options: Option<LiteLlmRequestOptions<'_>>,
    ) -> Result<Value> {
        #[cfg(feature = "litellm-wire-types")]
        if let Some(options) = litellm_options {
            return litellm::build_request(
                self.messages,
                self.tools,
                self.limit,
                self.model,
                self.effort,
                options,
            );
        }
        let mut request: GeminiRequest = self.messages.to_vec().to_provider()?;
        if !self.tools.is_empty() {
            request.tools = Some(self.tools.to_vec().to_provider()?);
        }
        apply_generation_config(&mut request, self.limit, self.effort);
        serde_json::to_value(&request).map_err(LLMError::Json)
    }
}

#[async_trait]
impl LLMProvider for GeminiProvider {
    fn masking_activity(&self) -> crate::masking::Activity {
        self.core.masking_config.activity.snapshot()
    }

    fn holds_unchecked_media(&self) -> bool {
        self.core.holds_unchecked_media()
    }

    #[cfg(feature = "litellm-wire-types")]
    fn native_transcript_protocol(&self, model: &str) -> Option<bamboo_domain::ProviderProtocol> {
        // Raw native parts cannot be replayed exactly if operator patches or
        // keyword masking are allowed to rewrite them.
        (self.litellm_wire_types
            && !self.core.masking_config.config.active()
            && !request_overrides::gemini_contents_overridden(
                self.core.request_overrides.as_ref(),
                model,
            ))
        .then_some(litellm::replay::PROTOCOL)
    }

    async fn request_tool_selection(
        &self,
        model: &str,
    ) -> Result<crate::provider::RequestToolSelection> {
        request_overrides::configured_tool_selection(
            self.core.request_overrides.as_ref(),
            request_overrides::ENDPOINT_STREAM_GENERATE_CONTENT,
            model,
        )
    }

    async fn capability_loading_mode(
        &self,
        _model: &str,
        required_tool: Option<&str>,
    ) -> bamboo_domain::CapabilityLoadingMode {
        if required_tool.is_some() {
            bamboo_domain::CapabilityLoadingMode::LegacyFullCatalog
        } else {
            bamboo_domain::CapabilityLoadingMode::StickyFallback
        }
    }

    async fn provider_visible_tool_footprint(
        &self,
        _ir: &crate::prompt_ir::PromptIR,
        tools: &[ToolSchema],
        _model: &str,
        _required_tool: Option<&str>,
    ) -> Result<ProviderVisibleToolFootprint> {
        if tools.is_empty() {
            return Ok(ProviderVisibleToolFootprint::default());
        }
        let projected: Vec<crate::protocol::gemini::GeminiTool> = tools.to_vec().to_provider()?;
        Ok(ProviderVisibleToolFootprint {
            segments: vec![ProviderVisibleToolSegment::from_serializable(
                ProviderVisibleToolSegmentKind::InitialFullDefinition,
                &projected,
            )?],
        })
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
        self.stream_with_history(messages, tools, max_output_tokens, model, options, &[])
            .await
    }

    #[cfg(feature = "litellm-wire-types")]
    async fn chat_stream_ir(
        &self,
        ir: &crate::prompt_ir::PromptIR,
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
        self.stream_with_history(
            &messages,
            tools,
            max_output_tokens,
            model,
            options,
            &ir.provider_transcript_groups,
        )
        .await
    }

    async fn list_models(&self) -> Result<Vec<String>> {
        let headers = self.build_headers(request_overrides::ENDPOINT_MODELS, None, None)?;
        let url = self.list_models_url();
        model_fetcher::fetch_model_list(&self.core.client, &url, headers, "Gemini").await
    }

    async fn list_model_info(&self) -> Result<Vec<crate::provider::ProviderModelInfo>> {
        let headers = self.build_headers(request_overrides::ENDPOINT_MODELS, None, None)?;
        let url = self.list_models_url();
        let models = self
            .core
            .model_info_cache
            .get(
                &self.core.client,
                &url,
                headers,
                "Gemini",
                model_fetcher::ModelListFormat::Gemini,
            )
            .await?;
        Ok(request_overrides::bind_catalog_limits(
            models,
            self.core.request_overrides.as_ref(),
            |_| &[request_overrides::ENDPOINT_STREAM_GENERATE_CONTENT],
        ))
    }
}

impl GeminiProvider {
    async fn stream_with_history(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
        options: Option<&LLMRequestOptions>,
        #[cfg_attr(not(feature = "litellm-wire-types"), allow(unused_variables))]
        groups: &[ProviderTranscriptGroup],
    ) -> Result<LLMStream> {
        crate::image_budget::validate_tool_image_budget(messages).map_err(LLMError::Api)?;
        tracing::debug!("Gemini provider using model_hash={}", log_identity(model));
        let reasoning_effort = self.core.reasoning_effort("gemini", model, options);

        let inference = Inference::new(
            self,
            messages,
            tools,
            max_output_tokens,
            model,
            options,
            reasoning_effort,
        )?;
        let reasoning_source = self.core.reasoning_source(options);
        let request_purpose = inference.purpose();
        let session_log_id = inference.session();
        // Auth is supplied via the x-goog-api-key header (see build_headers).
        let url = self.stream_url(model);
        let headers = self.build_headers(
            request_overrides::ENDPOINT_STREAM_GENERATE_CONTENT,
            Some(model),
            inference.session_id(),
        )?;
        #[cfg(feature = "litellm-wire-types")]
        let scope = self
            .native_transcript_protocol(model)
            .map(|_| litellm::replay::signing_scope(&url, &headers));

        let mut request_json = inference.gemini_body(
            #[cfg(feature = "litellm-wire-types")]
            self.litellm_wire_types.then(|| LiteLlmRequestOptions {
                replay: scope
                    .as_deref()
                    .map(|scope| litellm::replay::NativeReplay { scope, groups }),
                reasoning_overridden: request_overrides::gemini_reasoning_overridden(
                    self.core.request_overrides.as_ref(),
                    model,
                ),
            }),
        )?;

        self.core.apply_body_overrides(
            &mut request_json,
            request_overrides::ENDPOINT_STREAM_GENERATE_CONTENT,
            model,
        )?;
        apply_required_tool_choice(&mut request_json, inference.required_tool);
        request_overrides::mask_and_prepare_agent_request(
            &mut request_json,
            &self.core.masking_config,
            self.core.request_overrides.as_ref(),
            request_overrides::ENDPOINT_STREAM_GENERATE_CONTENT,
            model,
        )?;
        let wire_limit = request_json.pointer("/generationConfig/maxOutputTokens");
        tracing::info!(
            wire_max_output_tokens = wire_limit.and_then(serde_json::Value::as_u64),
            wire_limit_state = match wire_limit {
                None => "omitted",
                Some(value) if value.as_u64().is_some_and(|n| n > 0) => "present",
                Some(_) => "invalid",
            },
            "[session_hash={}] Gemini request protocol=streamGenerateContent model_hash={} reasoning_effort={} reasoning_source={} request_reasoning_enabled={} planned_max_output_tokens={} purpose_hash={}",
            log_identity(session_log_id),
            log_identity(model),
            reasoning_effort
                .map(ReasoningEffort::as_str)
                .unwrap_or("none"),
            reasoning_source,
            reasoning_effort.is_some(),
            max_output_tokens
                .map(|tokens| tokens.to_string())
                .unwrap_or_else(|| "none".to_string()),
            log_identity(request_purpose)
        );
        tracing::debug!(
            message_count = messages.len(),
            tool_count = tools.len(),
            "Gemini request prepared"
        );

        // Retry the initial request on transient failures (issue #18); the
        // returned body is unread, so SSE streaming below is unaffected.
        let response =
            crate::retry::send_provider_request(&crate::retry::global(), "Gemini", || {
                self.core
                    .client
                    .post(&url)
                    .headers(headers.clone())
                    .json(&request_json)
            })
            .await?;

        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await.map_err(LLMError::Http)?;

            if status == 401 || status == 403 {
                return Err(LLMError::Auth(format!(
                    "Gemini authentication failed: {}. Please check your API key.",
                    text
                )));
            }

            return Err(LLMError::Api(format!(
                "Gemini API error: HTTP {}: {}",
                status, text
            )));
        }

        tracing::debug!("Gemini stream started successfully");

        let mut state =
            GeminiStreamState::with_diagnostics(crate::provider::current_completion_diagnostics());
        #[cfg(feature = "litellm-wire-types")]
        if self.litellm_wire_types {
            state.enable_litellm_tool_ids();
        }
        #[cfg(feature = "litellm-wire-types")]
        if let Some(scope) = scope {
            state.capture_native_replay(scope);
        }
        let model_for_log = model.to_string();
        let requested_reasoning_for_log = reasoning_effort;
        let mut logged_summary = false;
        let stream = crate::providers::common::sse::llm_stream_from_sse_multi(
            response,
            move |event, data| {
                let chunks = stream::parse_with_provider_usage(&mut state, event, data)?;

                if !logged_summary
                    && (requested_reasoning_for_log.is_some() || state.observed_thinking_signal)
                    && chunks.iter().any(|c| matches!(c, LLMChunk::Done))
                {
                    tracing::info!(
                        "Gemini reasoning summary: model_hash={} requested_effort={} observed_thinking_signal={} thinking_parts_count={} thinking_text_chars={}",
                        log_identity(&model_for_log),
                        requested_reasoning_for_log
                            .map(ReasoningEffort::as_str)
                            .unwrap_or("none"),
                        state.observed_thinking_signal,
                        state.thinking_parts_count,
                        state.thinking_text_chars
                    );
                    logged_summary = true;
                }

                Ok(chunks)
            },
        );

        Ok(stream)
    }
}

#[cfg(test)]
mod tests;
