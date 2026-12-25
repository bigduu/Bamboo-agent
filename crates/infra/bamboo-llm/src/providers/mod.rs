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
use common::model_fetcher::ModelInfoCache;
use reqwest::Client;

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
