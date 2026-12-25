//! Bodhi proxy provider.
//!
//! Routes LLM requests through a bodhi-server instance, which injects the real
//! API key before forwarding to the actual provider.  This keeps raw provider
//! credentials off the client.

use super::{Inference, ProviderCore};
use crate::providers::common::{llm_error_kind, log_identity};
use async_trait::async_trait;
use reqwest::{
    header::{HeaderMap, HeaderValue, AUTHORIZATION},
    Client,
};
use serde_json::Value;
mod proxy;

use crate::protocol::ToProvider;
use crate::provider::{
    LLMError, LLMProvider, LLMRequestOptions, LLMStream, ModelDiscoveryError,
    ProviderVisibleToolFootprint, ProviderVisibleToolSegment, ProviderVisibleToolSegmentKind,
    Result,
};
use crate::providers::common::model_fetcher;
use crate::providers::common::openai_compat::tools_to_openai_compat_json;
use crate::providers::common::request_overrides;
use bamboo_config::{KeywordMaskingConfig, RequestOverridesConfig};
use bamboo_domain::{Message, ReasoningEffort, ToolSchema};

pub struct BodhiProvider {
    core: ProviderCore,
    #[cfg(feature = "litellm-wire-types")]
    litellm_wire_types: bool,
    target_provider: String,
}

impl BodhiProvider {
    pub(crate) const DEFAULT_BASE_URL: &'static str = "http://localhost:8080";

    pub fn new(api_key: impl Into<String>) -> Self {
        Self::from_core(ProviderCore::new(api_key, Self::DEFAULT_BASE_URL))
    }

    pub(crate) fn from_core(core: ProviderCore) -> Self {
        Self {
            core,
            #[cfg(feature = "litellm-wire-types")]
            litellm_wire_types: false,
            target_provider: "openai".to_string(),
        }
    }

    /// Configure keyword masking applied as a last-moment scan of every outbound
    /// request body (see [`crate::masking`]).
    pub fn with_masking(mut self, masking_config: KeywordMaskingConfig) -> Self {
        self.core.masking_config = masking_config.into();
        self
    }

    pub fn with_base_url(mut self, url: impl Into<String>) -> Self {
        self.core.base_url = url.into();
        self
    }

    pub fn with_client(mut self, client: Client) -> Self {
        self.core.client = client;
        self
    }

    pub fn with_target_provider(mut self, provider: impl Into<String>) -> Self {
        self.target_provider = provider.into();
        self
    }

    pub fn with_reasoning_effort(mut self, effort: Option<ReasoningEffort>) -> Self {
        self.core.default_reasoning_effort = effort;
        self
    }

    pub fn with_request_overrides(mut self, overrides: Option<RequestOverridesConfig>) -> Self {
        self.core.request_overrides = overrides;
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
            self.core.request_overrides.as_ref(),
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
            HeaderValue::from_str(&format!("Bearer {}", self.core.api_key))
                .map_err(|e| LLMError::Auth(format!("Invalid bodhi API key: {}", e)))?,
        );
        Ok(headers)
    }

    fn proxy_url(&self, suffix: &str) -> String {
        let base = self.core.base_url.trim_end_matches('/');
        format!("{}/proxy/{}/{}", base, self.target_provider, suffix)
    }
}

#[async_trait]
impl LLMProvider for BodhiProvider {
    fn masking_activity(&self) -> crate::masking::Activity {
        self.core.masking_config.activity.snapshot()
    }

    fn holds_unchecked_media(&self) -> bool {
        self.core.holds_unchecked_media()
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
        let reasoning_effort =
            self.core
                .reasoning_effort(self.target_provider.as_str(), model, options);

        let inference = Inference::new(
            self,
            messages,
            tools,
            max_output_tokens,
            model,
            options,
            reasoning_effort,
        )?;
        tracing::info!(
            "[session_hash={}] Bodhi proxy request target_hash={} model_hash={} purpose_hash={}",
            log_identity(inference.session()),
            log_identity(&self.target_provider),
            log_identity(model),
            log_identity(inference.purpose())
        );

        match self.target_provider.as_str() {
            "openai" => inference.proxy_chat().await,
            "anthropic" => inference.proxy_messages().await,
            "gemini" => inference.proxy_gemini().await,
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
        match model_fetcher::fetch_model_list(&self.core.client, &url, headers, "Bodhi").await {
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
            .core
            .model_info_cache
            .get(&self.core.client, &url, headers, "Bodhi", format)
            .await
        {
            Ok(models) => Ok(request_overrides::bind_catalog_limits(
                models,
                self.core.request_overrides.as_ref(),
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

#[cfg(test)]
mod tests;
