//! Exercise saved OpenAI instance selection at the HTTP boundary, including registry reload.

use super::resolve_default_run_config;
use bamboo_agent_core::Message;
use bamboo_llm::{Config, LLMChunk, LLMProvider, ProviderRegistry};
use futures::StreamExt;
use serde_json::{json, Value};
use std::sync::Arc;
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, ResponseTemplate,
};

const ALIAS: &str = "shared-alias";
const CHAT: &str = "/v1/chat/completions";
const RESPONSES: &str = "/v1/responses";

fn terminal_events(endpoint: &str, cached: Option<u64>) -> String {
    let (mut usage, details) = match endpoint {
        CHAT => (
            json!({"prompt_tokens": 20, "completion_tokens": 1}),
            "prompt_tokens_details",
        ),
        RESPONSES => (
            json!({"input_tokens": 20, "output_tokens": 1}),
            "input_tokens_details",
        ),
        _ => unreachable!(),
    };
    if let Some(read) = cached {
        usage[details] = json!({"cached_tokens": read});
    }
    if endpoint == CHAT {
        let text = json!({"choices": [{"delta": {"content": "ok"}, "finish_reason": "stop"}]});
        let trailer = json!({"choices": [], "usage": usage});
        format!("data: {text}\n\ndata: {trailer}\n\ndata: [DONE]\n\n")
    } else {
        let delta = json!({"type": "response.output_text.delta", "delta": "ok"});
        let completed =
            json!({"type": "response.completed", "response": {"id": "resp_test", "usage": usage}});
        format!("event: response.output_text.delta\ndata: {delta}\n\nevent: response.completed\ndata: {completed}\n\n")
    }
}

async fn check_call(
    server: &MockServer,
    provider: &dyn LLMProvider,
    model: &str,
    endpoint: &str,
    cached: Option<u64>,
    retry: bool,
) {
    server.reset().await;
    if retry {
        Mock::given(method("POST"))
            .and(path(endpoint))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(1)
            .with_priority(1)
            .mount(server)
            .await;
    }
    Mock::given(method("POST"))
        .and(path(endpoint))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(terminal_events(endpoint, cached)),
        )
        .mount(server)
        .await;

    let mut stream = provider
        .chat_stream(&[Message::user("hello")], &[], None, model)
        .await
        .unwrap();
    let mut reports = Vec::new();
    let mut answer = String::new();
    while let Some(chunk) = stream.next().await {
        match chunk.unwrap() {
            LLMChunk::Token(text) => answer.push_str(&text),
            LLMChunk::ProviderUsage {
                input_tokens,
                cache_read_input_tokens,
                ..
            } => reports.push((input_tokens, cache_read_input_tokens)),
            _ => {}
        }
    }
    assert_eq!(answer, "ok");
    assert_eq!(reports, [(Some(20), cached)], "{endpoint}");
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), if retry { 2 } else { 1 });
    for request in requests {
        assert_eq!(request.url.path(), endpoint);
        let body = request.body_json::<Value>().unwrap();
        assert_eq!(body["model"], ALIAS);
        assert_eq!(body["messages"].is_array(), endpoint == CHAT);
        assert_eq!(body["input"].is_array(), endpoint == RESPONSES);
    }
}

#[tokio::test]
async fn default_and_summary_keep_distinct_openai_routes_after_pinning_the_same_alias() {
    let primary = MockServer::start().await;
    let summary = MockServer::start().await;
    let mut config = Config::default();
    config.features.provider_model_ref = true;
    config.default_provider_instance = Some("main-api".into());
    config.defaults = Some(
        serde_json::from_value(json!({
            "chat": {"provider": "main-api", "model": ALIAS},
            "task_summary": {"provider": "summary-api", "model": ALIAS}
        }))
        .unwrap(),
    );
    for (id, server, patterns) in [
        ("main-api", &primary, vec!["shared-*"]),
        ("summary-api", &summary, vec![]),
    ] {
        config.provider_instances.insert(
            id.into(),
            serde_json::from_value(json!({
                "provider_type": "openai", "base_url": format!("{}/v1", server.uri()),
                "api_key": "synthetic-test-key", "enabled": true, "model": ALIAS,
                "runtime_models": [ALIAS], "responses_only_models": patterns
            }))
            .unwrap(),
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(
        ProviderRegistry::from_config(&config, dir.path().into())
            .await
            .unwrap(),
    );

    // Before migration only the primary instance matches the saved wildcard.
    let legacy = resolve_default_run_config(&config, &registry);
    check_call(
        &primary,
        legacy.model_provider.as_deref().unwrap(),
        legacy.model_roster.model.as_deref().unwrap(),
        RESPONSES,
        None,
        false,
    )
    .await;
    let role = legacy.model_roster.summarization.unwrap();
    check_call(
        &summary,
        role.provider_override.as_deref().unwrap(),
        role.name.as_deref().unwrap(),
        CHAT,
        None,
        false,
    )
    .await;

    // Only the pins change. Keep the same IDs, alias, defaults and saved patterns.
    for (id, mode) in [
        ("main-api", "chat_completions"),
        ("summary-api", "responses"),
    ] {
        config
            .provider_instances
            .get_mut(id)
            .unwrap()
            .extra
            .insert("openai_wire_protocol".into(), json!(mode));
    }
    registry
        .reload_from_config(&config, dir.path().into())
        .await
        .unwrap();
    let pinned = resolve_default_run_config(&config, &registry);
    let role = pinned.model_roster.summarization.as_ref().unwrap();
    for (cached, retry) in [(Some(0), true), (None, false)] {
        check_call(
            &primary,
            pinned.model_provider.as_deref().unwrap(),
            pinned.model_roster.model.as_deref().unwrap(),
            CHAT,
            cached,
            retry,
        )
        .await;
        check_call(
            &summary,
            role.provider_override.as_deref().unwrap(),
            role.name.as_deref().unwrap(),
            RESPONSES,
            cached,
            retry,
        )
        .await;
    }
}
