//! E2E tests for Anthropic-compatible API endpoints.

use std::sync::Arc;

use crate::e2e::common::{
    provider_response, request_body, request_json, RecordedChatCall, RecordingProvider,
};
use actix_web::http::StatusCode;
use actix_web::{test, web, App};
use bamboo_agent::agent::Role;
use bamboo_agent::server::handlers::anthropic;
use serde_json::{json, Value};

mod complete_models;
mod image_hook;
mod messages;

async fn create_anthropic_state(
    recording_provider: &RecordingProvider,
    image_hook_enabled: bool,
) -> actix_web::web::Data<bamboo_agent::server::AppState> {
    let state = crate::e2e::common::create_test_app().await;

    {
        let mut config = state.config.write().await;
        config.anthropic_model_mapping.mappings.insert(
            "sonnet".to_string(),
            "claude-3-5-sonnet-20241022".to_string(),
        );
        config.hooks.image_fallback.enabled = image_hook_enabled;
        config.hooks.image_fallback.mode = "placeholder".to_string();
    }

    {
        let mut provider = state.provider.write().await;
        *provider = Arc::new(recording_provider.clone());
    }

    state
}

const MODEL: &str = "claude-3-5-sonnet-20241022";

async fn rejects_missing_body(uri: &str) {
    let provider = RecordingProvider::new(MODEL);
    let state = create_anthropic_state(&provider, false).await;
    request_body(
        state,
        test::TestRequest::post().uri(uri),
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
    )
    .await;
    assert!(provider.calls().is_empty());
}
