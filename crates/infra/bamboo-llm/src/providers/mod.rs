// Keep these inherent methods on each public provider. Only the common
// ProviderCore fields belong here. Wire options stay with their protocols.
macro_rules! provider_builders {
    () => {
        /// Create a provider with its default endpoint and the supplied API key.
        pub fn new(api_key: impl Into<String>) -> Self {
            Self::from_core(ProviderCore::new(api_key, Self::DEFAULT_BASE_URL))
        }

        /// Overrides the internal HTTP client (e.g., to enable a proxy).
        pub fn with_client(mut self, client: Client) -> Self {
            self.core.client = client;
            self
        }

        /// Sets a custom base URL (e.g., for proxies or alternative endpoints).
        pub fn with_base_url(mut self, url: impl Into<String>) -> Self {
            self.core.base_url = url.into();
            self
        }

        /// Configure keyword masking applied as a last-moment scan of every outbound
        /// request body (see [`crate::masking`]).
        pub fn with_masking(mut self, masking_config: KeywordMaskingConfig) -> Self {
            self.core.masking_config = masking_config.into();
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
    };
}

pub mod anthropic;
pub mod bodhi;
pub mod common;
pub mod gemini;
pub mod openai;

pub use anthropic::AnthropicProvider;
pub use bodhi::BodhiProvider;
pub use gemini::GeminiProvider;
pub use openai::OpenAIProvider;

use crate::masking::ProviderMasking;
use crate::provider::{required_tool_from_options, LLMRequestOptions, Result};
use crate::summary_reasoning::SummaryReasoning;
use bamboo_config::{Config, ProviderInstanceConfig, RequestOverridesConfig};
use bamboo_domain::{Message, ReasoningEffort, ToolSchema};
use common::model_fetcher::{self, ModelInfoCache, ModelListFormat};
use common::request_overrides;
use reqwest::{header::HeaderMap, Client};

pub(crate) struct ProviderCore {
    client: Client,
    api_key: String,
    base_url: String,
    model_info_cache: ModelInfoCache,
    masking_config: ProviderMasking,
    request_overrides: Option<RequestOverridesConfig>,
    default_reasoning_effort: Option<ReasoningEffort>,
    summary_reasoning: SummaryReasoning,
}

impl ProviderCore {
    fn holds_unchecked_media(&self) -> bool {
        self.masking_config
            .config
            .presets_v2
            .as_ref()
            .is_some_and(|p| p.strict)
    }

    fn apply_header_overrides(
        &self,
        headers: &mut HeaderMap,
        endpoint: &str,
        model: Option<&str>,
        session_id: Option<&str>,
    ) {
        request_overrides::apply_overrides_to_session_headers(
            headers,
            self.request_overrides.as_ref(),
            endpoint,
            model,
            session_id,
        );
    }

    fn models_url(&self) -> String {
        format!("{}/models", self.base_url.trim_end_matches('/'))
    }

    fn apply_body_overrides(
        &self,
        body: &mut serde_json::Value,
        endpoint: &str,
        model: &str,
    ) -> Result<()> {
        let overrides = self.request_overrides.as_ref();
        common::request_overrides::validate_budgeted_overrides(overrides, endpoint, Some(model))?;
        common::request_overrides::apply_overrides_to_body(body, overrides, endpoint, Some(model));
        Ok(())
    }

    fn reasoning_source(&self, options: Option<&LLMRequestOptions>) -> &'static str {
        if options.and_then(|o| o.reasoning_effort).is_some() {
            "request"
        } else if self.default_reasoning_effort.is_some() {
            "provider_default"
        } else {
            "none"
        }
    }

    fn new(api_key: impl Into<String>, base_url: &str) -> Self {
        Self {
            client: crate::http_client::default_http_client(),
            api_key: api_key.into(),
            base_url: base_url.to_owned(),
            model_info_cache: ModelInfoCache::default(),
            masking_config: ProviderMasking::default(),
            request_overrides: None,
            default_reasoning_effort: None,
            summary_reasoning: SummaryReasoning::default(),
        }
    }

    pub(crate) fn from_instance(
        config: &Config,
        instance: &ProviderInstanceConfig,
        client: Client,
        default_url: &str,
    ) -> Self {
        Self {
            client,
            api_key: instance.api_key.clone(),
            base_url: instance
                .base_url
                .as_deref()
                .filter(|url| !url.is_empty())
                .unwrap_or(default_url)
                .to_owned(),
            model_info_cache: ModelInfoCache::default(),
            masking_config: config.keyword_masking.clone().into(),
            request_overrides: instance.request_overrides.clone(),
            default_reasoning_effort: instance.reasoning_effort,
            summary_reasoning: SummaryReasoning::parse(instance.extra.get("summary_reasoning")),
        }
    }

    fn reasoning_effort(
        &self,
        protocol: &str,
        model: &str,
        options: Option<&LLMRequestOptions>,
    ) -> Option<ReasoningEffort> {
        self.summary_reasoning
            .effort(protocol, model, options, self.default_reasoning_effort)
    }
}

// Both forms of discovery use the same transport. Names are fetched
// directly. Only metadata uses the route cache and generation header checks.
struct ModelCatalog<'a> {
    core: &'a ProviderCore,
    name: &'static str,
    url: String,
    headers: HeaderMap,
}

impl ModelCatalog<'_> {
    async fn ids(self) -> Result<Vec<String>> {
        model_fetcher::fetch_model_list(&self.core.client, &self.url, self.headers, self.name).await
    }

    async fn info(
        self,
        format: ModelListFormat,
    ) -> Result<Vec<crate::provider::ProviderModelInfo>> {
        let endpoints: &'static [_] = match format {
            ModelListFormat::Messages => &[request_overrides::ENDPOINT_MESSAGES],
            ModelListFormat::Gemini => &[request_overrides::ENDPOINT_STREAM_GENERATE_CONTENT],
            ModelListFormat::Compatible => &[request_overrides::ENDPOINT_CHAT_COMPLETIONS],
        };
        self.routed_info(format, |_| endpoints).await
    }

    async fn routed_info(
        self,
        format: ModelListFormat,
        generation_endpoints: impl Fn(&str) -> &'static [&'static str],
    ) -> Result<Vec<crate::provider::ProviderModelInfo>> {
        let models = self
            .core
            .model_info_cache
            .get(
                &self.core.client,
                &self.url,
                self.headers,
                self.name,
                format,
            )
            .await?;
        Ok(request_overrides::bind_catalog_limits(
            models,
            self.core.request_overrides.as_ref(),
            generation_endpoints,
        ))
    }
}

struct Inference<'a, P> {
    provider: &'a P,
    messages: &'a [Message],
    tools: &'a [ToolSchema],
    limit: Option<u32>,
    model: &'a str,
    options: Option<&'a LLMRequestOptions>,
    effort: Option<ReasoningEffort>,
    required_tool: Option<&'a str>,
}

impl<'a, P> Inference<'a, P> {
    fn new(
        provider: &'a P,
        messages: &'a [Message],
        tools: &'a [ToolSchema],
        limit: Option<u32>,
        model: &'a str,
        options: Option<&'a LLMRequestOptions>,
        effort: Option<ReasoningEffort>,
    ) -> Result<Self> {
        let required_tool = required_tool_from_options(options, tools)?;
        Ok(Self {
            provider,
            messages,
            tools,
            limit,
            model,
            options,
            effort,
            required_tool,
        })
    }

    fn purpose(&self) -> &str {
        self.options
            .and_then(|o| o.request_purpose.as_deref())
            .unwrap_or("unknown")
    }

    fn session_id(&self) -> Option<&str> {
        self.options.and_then(|o| o.session_id.as_deref())
    }

    fn session(&self) -> &str {
        self.session_id().unwrap_or("unknown-session")
    }
}

#[cfg(test)]
mod header_passthrough_tests;
#[cfg(test)]
mod masking_tests;
#[cfg(test)]
mod reasoning_passthrough_tests;
#[cfg(test)]
mod test_events;
