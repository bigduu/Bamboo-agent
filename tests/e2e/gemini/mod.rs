//! E2E tests for Gemini-compatible API endpoints.

use std::sync::Arc;

use crate::e2e::common::{
    provider_response, request_body, request_json, RecordedChatCall, RecordingProvider,
};
use actix_web::http::StatusCode;
use actix_web::{test, web, App};
use bamboo_agent::agent::Role;
use bamboo_agent::server::handlers::gemini;
use serde_json::{json, Value};

mod generate;
mod image_hook;
mod stream_endpoints;

async fn create_gemini_state(
    recording_provider: &RecordingProvider,
    image_hook_enabled: bool,
) -> actix_web::web::Data<bamboo_agent::server::AppState> {
    let state = crate::e2e::common::create_test_app().await;

    {
        let mut config = state.config.write().await;
        config
            .gemini_model_mapping
            .mappings
            .insert("flash".to_string(), "gemini-2.0-flash-exp".to_string());
        config.hooks.image_fallback.enabled = image_hook_enabled;
        config.hooks.image_fallback.mode = "placeholder".to_string();
    }

    {
        let mut provider = state.provider.write().await;
        *provider = Arc::new(recording_provider.clone());
    }

    state
}

const MODEL: &str = "gemini-2.0-flash-exp";

async fn rejects_missing_body(uri: &str) {
    let provider = RecordingProvider::new(MODEL);
    let state = create_gemini_state(&provider, false).await;
    request_body(
        state,
        test::TestRequest::post().uri(uri),
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
    )
    .await;
    assert!(provider.calls().is_empty());
}

async fn generate(payload: Value, model: &str, stream: bool) -> RecordedChatCall {
    let provider = RecordingProvider::new(MODEL);
    let state = create_gemini_state(&provider, false).await;
    let suffix = if stream {
        "streamGenerateContent"
    } else {
        "generateContent"
    };
    let uri = format!("/gemini/v1beta/models/{model}:{suffix}");
    let frames = provider_response(
        state,
        test::TestRequest::post().uri(&uri).set_json(payload),
        stream,
    )
    .await;
    let mut text = String::new();
    for f in &frames {
        let content = &f["candidates"][0]["content"];
        assert_eq!(content["role"], "model");
        for part in content["parts"].as_array().unwrap() {
            text.push_str(part["text"].as_str().unwrap());
        }
    }
    assert_eq!(text, "ok");
    assert_eq!(
        frames.last().unwrap()["candidates"][0]["finish_reason"],
        "STOP"
    );
    let calls = provider.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].model, MODEL);
    calls.into_iter().next().unwrap()
}
