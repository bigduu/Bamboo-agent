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
use crate::provider::LLMRequestOptions;
use crate::summary_reasoning::SummaryReasoning;
use bamboo_config::{Config, ProviderInstanceConfig, RequestOverridesConfig};
use bamboo_domain::ReasoningEffort;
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

#[cfg(test)]
mod header_passthrough_tests;
#[cfg(test)]
mod masking_tests;
#[cfg(test)]
mod reasoning_passthrough_tests;
#[cfg(test)]
mod test_events;
