//! Ordinary Chat requests run against the same route table as the Host.

use actix_web::{test, web, App};
use bamboo_agent::server::{agent_routes, app_state::MemoryStore, AppState};
use bamboo_llm::{LLMChunk, LLMProvider, LLMStream, ProviderModelRouter, ProviderRegistry};
use serde_json::json;
use std::sync::Arc;

mod payloads;
mod sessions;

struct ReplyProvider;

#[async_trait::async_trait]
impl LLMProvider for ReplyProvider {
    async fn chat_stream(
        &self,
        _messages: &[bamboo_domain::Message],
        _tools: &[bamboo_domain::ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> bamboo_llm::provider::Result<LLMStream> {
        Ok(Box::pin(futures::stream::iter([
            Ok(LLMChunk::Token("fixture reply".into())),
            Ok(LLMChunk::Done),
        ])))
    }
}

pub(super) async fn chat_state() -> (tempfile::TempDir, web::Data<AppState>) {
    let data = tempfile::tempdir().unwrap();
    let mut config = bamboo_llm::Config::from_data_dir(Some(data.path().into()));
    config.provider = "openai".into();
    config.providers_mut().openai = Some(bamboo_config::OpenAIConfig {
        model: Some("seed-model".into()),
        ..Default::default()
    });
    let provider: Arc<dyn LLMProvider> = Arc::new(ReplyProvider);
    let mut state = AppState::new_with_provider_and_memory_store(
        data.path().into(),
        config,
        provider.clone(),
        MemoryStore::new(data.path().join("jiandu")),
    )
    .await
    .unwrap();
    state.provider_registry = Arc::new(ProviderRegistry::new(
        [("openai".into(), provider)].into_iter().collect(),
        "openai".into(),
    ));
    state.provider_router = Arc::new(ProviderModelRouter::new(state.provider_registry.clone()));
    (data, web::Data::new(state))
}
