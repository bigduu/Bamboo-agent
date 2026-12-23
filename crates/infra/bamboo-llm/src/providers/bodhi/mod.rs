//! Bodhi proxy provider.
//!
//! Routes LLM requests through a bodhi-server instance, which injects the real
//! API key before forwarding to the actual provider.  This keeps raw provider
//! credentials off the client.

use crate::providers::common::{llm_error_kind, log_identity};
use async_trait::async_trait;
use reqwest::{
    header::{HeaderMap, HeaderValue, AUTHORIZATION},
    Client,
};
use serde_json::{json, Value};

use crate::protocol::ToProvider;
use crate::provider::{
    LLMError, LLMProvider, LLMRequestOptions, LLMStream, ModelDiscoveryError,
    ProviderVisibleToolFootprint, ProviderVisibleToolSegment, ProviderVisibleToolSegmentKind,
    Result,
};
use crate::providers::common::model_fetcher;
#[cfg(feature = "litellm-wire-types")]
use crate::providers::common::openai_compat::build_litellm_chat_body;
use crate::providers::common::openai_compat::{
    build_openai_compat_body, openai_compat_chat_stream_from_sse,
    parse_openai_compat_sse_data_strict_multi, send_chat_completions, tools_to_openai_compat_json,
    ChatCompletionsCorrection, ChatCompletionsResponse,
};
use crate::providers::common::request_overrides;
use bamboo_config::{KeywordMaskingConfig, RequestOverridesConfig};
use bamboo_domain::{Message, ReasoningEffort, ToolSchema};

pub struct BodhiProvider {
    #[cfg(feature = "litellm-wire-types")]
    litellm_wire_types: bool,
    client: Client,
    model_info_cache: model_fetcher::ModelInfoCache,
    api_key: String,
    base_url: String,
    target_provider: String,
    summary_reasoning: crate::summary_reasoning::SummaryReasoning,
    default_reasoning_effort: Option<ReasoningEffort>,
    request_overrides: Option<RequestOverridesConfig>,
    masking_config: crate::masking::ProviderMasking,
}

impl BodhiProvider {
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            #[cfg(feature = "litellm-wire-types")]
            litellm_wire_types: false,
            client: crate::http_client::default_http_client(),
            model_info_cache: model_fetcher::ModelInfoCache::default(),
            api_key: api_key.into(),
            base_url: "http://localhost:8080".to_string(),
            target_provider: "openai".to_string(),
            summary_reasoning: Default::default(),
            default_reasoning_effort: None,
            request_overrides: None,
            masking_config: Default::default(),
        }
    }

    /// Configure keyword masking applied as a last-moment scan of every outbound
    /// request body (see [`crate::masking`]).
    pub fn with_masking(mut self, masking_config: KeywordMaskingConfig) -> Self {
        self.masking_config = masking_config.into();
        self
    }

    pub fn with_base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = url.into();
        self
    }

    pub fn with_client(mut self, client: Client) -> Self {
        self.client = client;
        self
    }

    pub fn with_target_provider(mut self, provider: impl Into<String>) -> Self {
        self.target_provider = provider.into();
        self
    }

    pub fn with_reasoning_effort(mut self, effort: Option<ReasoningEffort>) -> Self {
        self.default_reasoning_effort = effort;
        self
    }

    pub(crate) fn with_summary_reasoning(mut self, config: Option<&serde_json::Value>) -> Self {
        self.summary_reasoning = crate::summary_reasoning::SummaryReasoning::parse(config);
        self
    }

    pub fn with_request_overrides(mut self, overrides: Option<RequestOverridesConfig>) -> Self {
        self.request_overrides = overrides;
        self
    }

    /// Use the same pinned wire types as the direct provider adapters.
    #[cfg(feature = "litellm-wire-types")]
    pub fn with_litellm_wire_types(mut self) -> Self {
        self.litellm_wire_types = true;
        self
    }

    /// Select Bamboo's original wire adapters for this gateway.
    #[cfg(feature = "litellm-wire-types")]
    pub fn without_litellm_wire_types(mut self) -> Self {
        self.litellm_wire_types = false;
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
            reqwest::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        if self.target_provider == "anthropic" {
            headers.insert(
                "anthropic-version",
                HeaderValue::from_static(super::anthropic::ANTHROPIC_API_VERSION),
            );
        }
        request_overrides::apply_overrides_to_session_headers(
            &mut headers,
            self.request_overrides.as_ref(),
            endpoint,
            model,
            session_id,
        );
        // This hop authenticates to Bodhi. The gateway selects the upstream credential.
        for name in [
            "x-api-key",
            "api-key",
            "x-goog-api-key",
            "x-litellm-api-key",
            "proxy-authorization",
        ] {
            headers.remove(name);
        }
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {}", self.api_key))
                .map_err(|e| LLMError::Auth(format!("Invalid bodhi API key: {}", e)))?,
        );
        Ok(headers)
    }

    fn proxy_url(&self, suffix: &str) -> String {
        let base = self.base_url.trim_end_matches('/');
        format!("{}/proxy/{}/{}", base, self.target_provider, suffix)
    }
}

#[async_trait]
impl LLMProvider for BodhiProvider {
    fn masking_activity(&self) -> crate::masking::Activity {
        self.masking_config.activity.snapshot()
    }

    fn holds_unchecked_media(&self) -> bool {
        self.masking_config
            .config
            .presets_v2
            .as_ref()
            .is_some_and(|p| p.strict)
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
        let projected: Vec<Value> = match self.target_provider.as_str() {
            "openai" => tools_to_openai_compat_json(tools),
            "anthropic" => crate::providers::anthropic::tools_to_anthropic_json(
                tools,
                bamboo_domain::CapabilityLoadingMode::LegacyFullCatalog,
            ),
            "gemini" => {
                let tools: Vec<crate::protocol::gemini::GeminiTool> =
                    tools.to_vec().to_provider()?;
                tools
                    .into_iter()
                    .map(serde_json::to_value)
                    .collect::<std::result::Result<_, _>>()?
            }
            other => {
                return Err(LLMError::Auth(format!(
                    "Unknown bodhi target provider: {other}"
                )))
            }
        };
        if projected.is_empty() {
            return Ok(ProviderVisibleToolFootprint::default());
        }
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
        let request_reasoning_effort = options.and_then(|o| o.reasoning_effort);
        let reasoning_effort = self.summary_reasoning.effort(
            self.target_provider.as_str(),
            model,
            options,
            self.default_reasoning_effort,
        );
        let parallel_tool_calls = options.and_then(|o| o.parallel_tool_calls);
        let required_tool = crate::provider::required_tool_from_options(options, tools)?;
        let request_purpose = options
            .and_then(|o| o.request_purpose.as_deref())
            .unwrap_or("unknown");
        let session_id = options.and_then(|options| options.session_id.as_deref());
        let session_log_id = session_id.unwrap_or("unknown-session");

        tracing::info!(
            "[session_hash={}] Bodhi proxy request target_hash={} model_hash={} purpose_hash={}",
            log_identity(session_log_id),
            log_identity(&self.target_provider),
            log_identity(model),
            log_identity(request_purpose)
        );

        match self.target_provider.as_str() {
            "openai" => {
                self.proxy_openai(
                    messages,
                    tools,
                    max_output_tokens,
                    model,
                    session_id,
                    reasoning_effort,
                    parallel_tool_calls,
                    required_tool,
                    request_purpose == "compression"
                        && request_reasoning_effort == Some(ReasoningEffort::Disabled),
                )
                .await
            }
            "anthropic" => {
                self.proxy_anthropic(
                    messages,
                    tools,
                    max_output_tokens,
                    model,
                    session_id,
                    reasoning_effort,
                    required_tool,
                    options.and_then(|options| options.cache.as_ref()),
                )
                .await
            }
            "gemini" => {
                self.proxy_gemini(
                    messages,
                    tools,
                    max_output_tokens,
                    model,
                    session_id,
                    reasoning_effort,
                    required_tool,
                )
                .await
            }
            other => Err(LLMError::Auth(format!(
                "Unknown bodhi target provider: {}",
                other
            ))),
        }
    }

    async fn list_models(&self) -> Result<Vec<String>> {
        let url = self.proxy_url("v1/models");
        let headers = self.build_headers(request_overrides::ENDPOINT_MODELS, None, None)?;

        // Try to fetch models through the bodhi proxy.
        // If the bodhi server doesn't support this endpoint, return empty gracefully.
        match model_fetcher::fetch_model_list(&self.client, &url, headers, "Bodhi").await {
            Ok(models) => Ok(models),
            Err(error @ LLMError::ModelDiscovery(ModelDiscoveryError::InvalidResponse)) => {
                Err(error)
            }
            Err(e) => {
                tracing::debug!(
                    error_kind = llm_error_kind(&e),
                    "Bodhi proxy models endpoint not available"
                );
                Ok(vec![])
            }
        }
    }

    async fn list_model_info(&self) -> Result<Vec<crate::provider::ProviderModelInfo>> {
        use model_fetcher::ModelListFormat;
        let headers = self.build_headers(request_overrides::ENDPOINT_MODELS, None, None)?;
        let url = self.proxy_url("v1/models");
        let (format, generation_endpoints): (_, &'static [_]) = match self.target_provider.as_str()
        {
            "anthropic" => (
                ModelListFormat::Messages,
                &[request_overrides::ENDPOINT_MESSAGES],
            ),
            "gemini" => (
                ModelListFormat::Gemini,
                &[request_overrides::ENDPOINT_STREAM_GENERATE_CONTENT],
            ),
            _ => (
                ModelListFormat::Compatible,
                &[request_overrides::ENDPOINT_CHAT_COMPLETIONS],
            ),
        };
        match self
            .model_info_cache
            .get(&self.client, &url, headers, "Bodhi", format)
            .await
        {
            Ok(models) => Ok(request_overrides::bind_catalog_limits(
                models,
                self.request_overrides.as_ref(),
                |_| generation_endpoints,
            )),
            Err(error @ LLMError::ModelDiscovery(ModelDiscoveryError::InvalidResponse)) => {
                Err(error)
            }
            Err(error) => {
                tracing::debug!(
                    error_kind = llm_error_kind(&error),
                    "Bodhi proxy model metadata not available"
                );
                Ok(Vec::new())
            }
        }
    }
}

impl BodhiProvider {
    #[allow(clippy::too_many_arguments)]
    async fn proxy_openai(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
        session_id: Option<&str>,
        reasoning_effort: Option<ReasoningEffort>,
        parallel_tool_calls: Option<bool>,
        required_tool: Option<&str>,
        allow_disable_correction: bool,
    ) -> Result<LLMStream> {
        let build_body = build_openai_compat_body;
        #[cfg(feature = "litellm-wire-types")]
        let build_body = if self.litellm_wire_types {
            build_litellm_chat_body
        } else {
            build_body
        };
        let mut body = build_body(
            model,
            messages,
            tools,
            required_tool.map(|name| json!({"type": "function", "function": {"name": name}})),
            max_output_tokens,
            reasoning_effort,
            parallel_tool_calls,
        );
        // Last-moment scan: mask every text value in the fully-assembled body.
        request_overrides::mask_and_prepare_agent_request(
            &mut body,
            &self.masking_config,
            None,
            request_overrides::ENDPOINT_CHAT_COMPLETIONS,
            model,
        )?;

        let headers = self.build_headers(
            request_overrides::ENDPOINT_CHAT_COMPLETIONS,
            Some(model),
            session_id,
        )?;
        let url = self.proxy_url("v1/chat/completions");

        let response = match send_chat_completions(
            &crate::retry::global(),
            "Bodhi",
            |body| self.client.post(&url).headers(headers.clone()).json(body),
            body,
            if allow_disable_correction {
                ChatCompletionsCorrection::ReasoningDisable
            } else {
                ChatCompletionsCorrection::None
            },
        )
        .await?
        {
            ChatCompletionsResponse::Streaming(response) => response,
            ChatCompletionsResponse::Rejected { status, body, .. } => {
                return Err(LLMError::Api(format!(
                    "Bodhi/OpenAI proxy HTTP {status}: {body}"
                )));
            }
        };

        let completion_diagnostics = crate::provider::current_completion_diagnostics();
        let stream = openai_compat_chat_stream_from_sse(response, move |event, data| {
            if let Some(diagnostics) = &completion_diagnostics {
                diagnostics.observe_sse(event, data);
            }
            if data.trim().is_empty() {
                return Ok(Vec::new());
            }
            parse_openai_compat_sse_data_strict_multi(data)
        });

        Ok(stream)
    }

    #[allow(clippy::too_many_arguments)]
    async fn proxy_anthropic(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
        session_id: Option<&str>,
        reasoning_effort: Option<ReasoningEffort>,
        required_tool: Option<&str>,
        cache_plan: Option<&crate::cache::PromptCachePlan>,
    ) -> Result<LLMStream> {
        use crate::providers::anthropic::{
            anthropic_response_stream, apply_cache_ttl_header, apply_required_tool_choice,
            build_anthropic_proxy_request, AnthropicStreamState,
        };
        use std::sync::{Arc, Mutex};

        crate::image_budget::validate_tool_image_budget(messages).map_err(LLMError::Api)?;
        let max_tokens =
            crate::provider::required_messages_output_limit(self, model, max_output_tokens).await?;
        let mut body = build_anthropic_proxy_request(
            messages,
            tools,
            model,
            max_tokens,
            reasoning_effort,
            cache_plan,
            #[cfg(feature = "litellm-wire-types")]
            self.litellm_wire_types,
        )?;
        #[cfg(feature = "litellm-wire-types")]
        let prepared_budget = body
            .pointer("/thinking/budget_tokens")
            .and_then(Value::as_u64);
        apply_required_tool_choice(&mut body, required_tool);
        request_overrides::mask_and_prepare_agent_request(
            &mut body,
            &self.masking_config,
            None,
            request_overrides::ENDPOINT_MESSAGES,
            model,
        )?;
        #[cfg(feature = "litellm-wire-types")]
        if self.litellm_wire_types {
            crate::providers::anthropic::finalize_litellm_anthropic_proxy_request(
                &mut body,
                model,
                prepared_budget,
            )?;
        }

        let mut headers = self.build_headers(
            request_overrides::ENDPOINT_MESSAGES,
            Some(model),
            session_id,
        )?;
        apply_cache_ttl_header(&mut headers, cache_plan);
        let url = self.proxy_url("v1/messages");

        // Retry the initial request on transient failures (issue #18); the
        // returned body is unread, so SSE streaming below is unaffected.
        let response =
            crate::retry::send_provider_request(&crate::retry::global(), "Bodhi", || {
                self.client.post(&url).headers(headers.clone()).json(&body)
            })
            .await?;

        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await?;
            return Err(LLMError::Api(format!(
                "Bodhi/Anthropic proxy HTTP {}: {}",
                status, text
            )));
        }

        let mut state = AnthropicStreamState::default();
        state.completion_diagnostics = crate::provider::current_completion_diagnostics();
        Ok(anthropic_response_stream(
            response,
            Arc::new(Mutex::new(state)),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn proxy_gemini(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
        session_id: Option<&str>,
        reasoning_effort: Option<ReasoningEffort>,
        required_tool: Option<&str>,
    ) -> Result<LLMStream> {
        use crate::providers::gemini::{
            apply_required_tool_choice, build_gemini_request_body, parse_gemini_sse_event,
            GeminiStreamState,
        };

        crate::image_budget::validate_tool_image_budget(messages).map_err(LLMError::Api)?;
        let mut request_json = build_gemini_request_body(
            messages,
            tools,
            max_output_tokens,
            model,
            reasoning_effort,
            #[cfg(feature = "litellm-wire-types")]
            self.litellm_wire_types
                .then(crate::providers::gemini::LiteLlmRequestOptions::default),
        )?;
        apply_required_tool_choice(&mut request_json, required_tool);
        request_overrides::mask_and_prepare_agent_request(
            &mut request_json,
            &self.masking_config,
            None,
            request_overrides::ENDPOINT_STREAM_GENERATE_CONTENT,
            model,
        )?;

        let headers = self.build_headers(
            request_overrides::ENDPOINT_STREAM_GENERATE_CONTENT,
            Some(model),
            session_id,
        )?;
        let url = self.proxy_url(&format!(
            "v1beta/models/{}:streamGenerateContent?alt=sse",
            model
        ));

        // Retry the initial request on transient failures (issue #18); the
        // returned body is unread, so SSE streaming below is unaffected.
        let response =
            crate::retry::send_provider_request(&crate::retry::global(), "Bodhi", || {
                self.client
                    .post(&url)
                    .headers(headers.clone())
                    .json(&request_json)
            })
            .await?;

        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await?;
            return Err(LLMError::Api(format!(
                "Bodhi/Gemini proxy HTTP {}: {}",
                status, text
            )));
        }

        let completion_diagnostics = crate::provider::current_completion_diagnostics();
        let mut state = GeminiStreamState::with_diagnostics(
            completion_diagnostics
                .clone()
                .filter(|diagnostics| diagnostics.observes_single_answer()),
        );
        #[cfg(feature = "litellm-wire-types")]
        if self.litellm_wire_types {
            state.enable_litellm_tool_ids();
        }
        // Multi-chunk adapter: a final Gemini `usageMetadata` carries both a
        // cache hit and output/thinking usage in one event, and the stream sends
        // no [DONE], so both must be emitted from that single event (issue #27).
        let stream = crate::providers::common::sse::llm_stream_from_sse_multi(
            response,
            move |event, data| {
                if let Some(diagnostics) = completion_diagnostics
                    .as_ref()
                    .filter(|diagnostics| !diagnostics.observes_single_answer())
                {
                    diagnostics.observe_sse(event, data);
                }
                let chunks = parse_gemini_sse_event(&mut state, event, data)?;
                if let (Some(diagnostics), Some(usage)) =
                    (&completion_diagnostics, state.pending_provider_usage())
                {
                    // The legacy proxy emits usage at completion. Retain
                    // observed counts if the agent cuts the stream earlier.
                    diagnostics.record_pending_usage(
                        bamboo_domain::ProviderProtocol::GeminiGenerateContentV1Beta,
                        usage,
                    );
                }
                Ok(chunks)
            },
        );

        Ok(stream)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::LLMChunk;
    use bamboo_domain::FunctionSchema;
    use futures::StreamExt;
    use serde_json::Value;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    struct ThinkingToolChoiceResponder;

    impl Respond for ThinkingToolChoiceResponder {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let body: Value = serde_json::from_slice(&request.body).expect("JSON request body");
            if body["tool_choice"]["type"] == "tool" {
                ResponseTemplate::new(400).set_body_string(
                    r#"{"error":{"message":"Thinking mode does not support this tool_choice"}}"#,
                )
            } else {
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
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

    #[tokio::test]
    async fn tool_footprint_matches_each_bodhi_target_lowering() {
        let tools = vec![load_skill_tool()];
        let ir = crate::prompt_ir::PromptIR::default();

        let openai = BodhiProvider::new("k")
            .provider_visible_tool_footprint(&ir, &tools, "model", None)
            .await
            .unwrap();
        assert_eq!(
            openai.segments[0].serialized,
            serde_json::to_string(&tools_to_openai_compat_json(&tools)).unwrap()
        );

        let anthropic = BodhiProvider::new("k")
            .with_target_provider("anthropic")
            .provider_visible_tool_footprint(&ir, &tools, "model", None)
            .await
            .unwrap();
        assert_eq!(
            anthropic.segments[0].serialized,
            serde_json::to_string(&crate::providers::anthropic::tools_to_anthropic_json(
                &tools,
                bamboo_domain::CapabilityLoadingMode::LegacyFullCatalog,
            ))
            .unwrap()
        );

        let gemini = BodhiProvider::new("k")
            .with_target_provider("gemini")
            .provider_visible_tool_footprint(&ir, &tools, "model", None)
            .await
            .unwrap();
        let gemini: Value = serde_json::from_str(&gemini.segments[0].serialized).unwrap();
        assert_eq!(gemini[0]["functionDeclarations"][0]["name"], "load_skill");
        assert!(gemini[0]["functionDeclarations"][0]
            .get("parametersJsonSchema")
            .is_some());

        let error = BodhiProvider::new("k")
            .with_target_provider("unknown")
            .provider_visible_tool_footprint(&ir, &tools, "model", None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Unknown bodhi target provider"));
    }

    fn unsigned_tool_loop_messages() -> Vec<Message> {
        vec![
            Message::user("run a tool"),
            Message::assistant_with_reasoning(
                "",
                Some(vec![bamboo_domain::ToolCall {
                    id: "call_1".to_string(),
                    tool_type: "function".to_string(),
                    function: bamboo_domain::FunctionCall {
                        name: "search".to_string(),
                        arguments: r#"{"q":"test"}"#.to_string(),
                    },
                }]),
                Some("Foreign unsigned reasoning.".to_string()),
            ),
            Message::tool_result("call_1", r#"{"ok":true}"#),
        ]
    }

    #[tokio::test]
    async fn openai_proxy_stream_preserves_same_frame_text_and_usage() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/proxy/openai/v1/chat/completions"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(
                        concat!(
                            "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1000,\"completion_tokens\":120,\"prompt_tokens_details\":{\"cached_tokens\":768}}}\n",
                            "\n",
                        ),
                    ),
            )
            .expect(1)
            .mount(&server)
            .await;
        let provider = BodhiProvider::new("test-key").with_base_url(server.uri());

        let mut stream = provider
            .chat_stream(&[Message::user("hello")], &[], None, "gpt-4o")
            .await
            .expect("Bodhi OpenAI proxy stream");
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
    async fn proxy_distinguishes_invalid_catalogs_from_unavailable_legacy_routes() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/proxy/openai/v1/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"unexpected":[]})))
            .expect(2)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/proxy/gemini/v1/models"))
            .respond_with(ResponseTemplate::new(404))
            .expect(2)
            .mount(&server)
            .await;
        let provider = BodhiProvider::new("fixture")
            .with_base_url(server.uri())
            .with_client(Client::builder().no_proxy().build().unwrap());
        for result in [
            provider.list_models().await.map(|_| ()),
            provider.list_model_info().await.map(|_| ()),
        ] {
            assert!(matches!(
                result,
                Err(LLMError::ModelDiscovery(
                    ModelDiscoveryError::InvalidResponse
                ))
            ));
        }
        let legacy = provider.with_target_provider("gemini");
        assert!(legacy.list_models().await.unwrap().is_empty());
        assert!(legacy.list_model_info().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn proxy_targets_capture_request_scoped_finish_reasons() {
        for (target, body, expected) in [
            ("openai", "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"length\"}]}\n\ndata: [DONE]\n\n", "length"),
            ("anthropic", "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"max_tokens\"}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n", "max_tokens"),
            ("gemini", "data: {\"candidates\":[{\"finishReason\":\"MAX_TOKENS\"}]}\n\n", "MAX_TOKENS"),
        ] {
            let server = MockServer::start().await;
            if target == "anthropic" {
                Mock::given(method("GET"))
                    .and(path("/proxy/anthropic/v1/models"))
                    .respond_with(ResponseTemplate::new(200).set_body_json(
                        serde_json::json!({"data":[{"id":"model","max_tokens":9_000}]}),
                    ))
                    .expect(1)
                    .mount(&server)
                    .await;
            }
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(body))
                .expect(1).mount(&server).await;
            let provider = BodhiProvider::new("test-key").with_base_url(server.uri())
                .with_target_provider(target);
            let diagnostics = crate::provider::CompletionDiagnostics::default();
            let messages = [Message::user("describe")];
            let mut stream = crate::provider::scope_completion_diagnostics(
                diagnostics.clone(), provider.chat_stream(&messages, &[], None, "model"),
            ).await.unwrap();
            while let Some(chunk) = stream.next().await { chunk.unwrap(); }
            assert_eq!(diagnostics.finish_reason(), expected, "{target}");
            let request: Value = server.received_requests().await.unwrap()
                .into_iter()
                .find(|request| request.method.as_str() == "POST")
                .unwrap()
                .body_json()
                .unwrap();
            match target {
                "anthropic" => assert_eq!(request["max_tokens"], 9_000),
                "openai" => {
                    assert!(request.get("max_tokens").is_none());
                    assert!(request.get("max_completion_tokens").is_none());
                }
                "gemini" => assert!(request.pointer("/generationConfig/maxOutputTokens").is_none()),
                _ => unreachable!(),
            }
        }
    }

    #[tokio::test]
    async fn anthropic_proxy_reports_cumulative_cache_usage_before_done() {
        let server = MockServer::start().await;
        let body = concat!(
            "event: message_start\ndata: {\"message\":{\"usage\":{\"input_tokens\":8000,\"cache_creation_input_tokens\":0,\"cache_read_input_tokens\":0}}}\n\n",
            "event: message_delta\ndata: {\"usage\":{\"output_tokens\":4,\"cache_creation_input_tokens\":1100,\"cache_read_input_tokens\":64000}}\n\n",
            "event: message_delta\ndata: {\"usage\":{\"output_tokens\":9}}\n\n",
            "event: message_stop\ndata: {}\n\n",
        );
        Mock::given(method("POST"))
            .and(path("/proxy/anthropic/v1/messages"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream"))
            .expect(1)
            .mount(&server)
            .await;
        let provider = BodhiProvider::new("fixture-key")
            .with_base_url(server.uri())
            .with_target_provider("anthropic");
        let chunks = provider
            .chat_stream(&[Message::user("hello")], &[], Some(128), "fixture-model")
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(Result::unwrap)
            .filter(|chunk| matches!(chunk, LLMChunk::ProviderUsage { .. } | LLMChunk::Done))
            .collect::<Vec<_>>();
        assert!(matches!(
            chunks.as_slice(),
            [
                LLMChunk::ProviderUsage {
                    input_tokens: Some(73100),
                    output_tokens: Some(9),
                    cache_creation_input_tokens: Some(1100),
                    cache_read_input_tokens: Some(64000),
                    ..
                },
                LLMChunk::Done
            ]
        ));
    }

    #[tokio::test]
    async fn anthropic_proxy_returns_tool_choice_error_without_retrying() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/proxy/anthropic/v1/messages"))
            .respond_with(ThinkingToolChoiceResponder)
            .expect(1)
            .mount(&server)
            .await;
        let provider = BodhiProvider::new("test-key")
            .with_base_url(server.uri())
            .with_target_provider("anthropic")
            .with_reasoning_effort(Some(ReasoningEffort::High));
        let options = LLMRequestOptions {
            required_tool: Some("load_skill".to_string()),
            ..Default::default()
        };
        let result = provider
            .chat_stream_with_options(
                &[Message::user("activate")],
                &[load_skill_tool()],
                Some(1024),
                "custom-route",
                Some(&options),
            )
            .await;
        assert!(matches!(result, Err(LLMError::Api(message)) if message.contains("HTTP 400")));
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(body["output_config"]["effort"], "high");
        assert_eq!(body["tool_choice"]["type"], "tool");
    }

    #[tokio::test]
    async fn anthropic_required_tool_keeps_selected_max_without_budget_conversion() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/proxy/anthropic/v1/messages"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"),
            )
            .expect(1)
            .mount(&server)
            .await;
        let provider = BodhiProvider::new("test-key")
            .with_base_url(server.uri())
            .with_target_provider("anthropic")
            .with_reasoning_effort(Some(ReasoningEffort::Max));
        let tools = vec![load_skill_tool()];
        let options = LLMRequestOptions {
            required_tool: Some("load_skill".to_string()),
            ..Default::default()
        };

        let _stream = provider
            .chat_stream_with_options(
                &[Message::user("activate")],
                &tools,
                Some(2_048),
                "claude-sonnet-4-5",
                Some(&options),
            )
            .await
            .expect("selected max must be preserved with required tools");

        let requests = server.received_requests().await.expect("requests recorded");
        assert_eq!(requests.len(), 1);
        let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(body["thinking"]["type"], "adaptive");
        assert_eq!(body["max_tokens"], 2_048);
        assert_eq!(body["output_config"]["effort"], "max");
        assert_eq!(body["tool_choice"]["type"], "tool");
        assert_eq!(body["tool_choice"]["name"], "load_skill");
    }

    #[tokio::test]
    async fn anthropic_proxy_sends_max_and_returns_upstream_budget_error() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/proxy/anthropic/v1/messages"))
            .respond_with(
                ResponseTemplate::new(400)
                    .set_body_json(json!({"error":{"message":"Unsupported effort max"}})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let provider = BodhiProvider::new("test-key")
            .with_base_url(server.uri())
            .with_target_provider("anthropic")
            .with_reasoning_effort(Some(ReasoningEffort::Max));
        let result = provider
            .chat_stream(&[Message::user("hello")], &[], Some(2048), "custom-route")
            .await;
        assert!(
            matches!(result, Err(LLMError::Api(message)) if message.contains("Unsupported effort max"))
        );
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(body["output_config"]["effort"], "max");
    }

    #[tokio::test]
    async fn anthropic_unsigned_tool_turn_keeps_selected_max_without_budget_conversion() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/proxy/anthropic/v1/messages"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"),
            )
            .expect(1)
            .mount(&server)
            .await;
        let provider = BodhiProvider::new("test-key")
            .with_base_url(server.uri())
            .with_target_provider("anthropic")
            .with_reasoning_effort(Some(ReasoningEffort::Max));

        let _stream = provider
            .chat_stream(
                &unsigned_tool_loop_messages(),
                &[],
                Some(2_048),
                "claude-sonnet-4-5",
            )
            .await
            .expect("selected max must be preserved with unsigned history");

        let requests = server.received_requests().await.expect("requests recorded");
        assert_eq!(requests.len(), 1);
        let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(body["thinking"]["type"], "adaptive");
        assert_eq!(body["max_tokens"], 2_048);
        assert_eq!(body["output_config"]["effort"], "max");
    }
}
