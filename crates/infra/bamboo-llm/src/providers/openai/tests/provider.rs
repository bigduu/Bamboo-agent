use super::*;

#[test]
fn compression_limit_uses_the_modern_field_on_known_routes() {
    for url in [
        "https://api.openai.com:443/v1",
        "https://fixture.openai.azure.com/openai/v1",
    ] {
        let provider = OpenAIProvider::new("fixture").with_base_url(url);
        assert!(!provider.uses_legacy_compression_limit("summary-model"));
    }
    let make_gateway =
        || OpenAIProvider::new("fixture").with_base_url("https://gateway.example/api/v1");
    let responses = make_gateway().with_responses_only_models(vec!["summary-model".into()]);
    let patched = make_gateway().with_request_overrides(Some(
        serde_json::from_value(json!({
            "endpoints": {"chat_completions": {"body_patch": [
                {"op": "set", "path": "/max_completion_tokens", "value": 512}
            ]}}
        }))
        .unwrap(),
    ));
    for provider in [
        responses,
        patched,
        make_gateway().with_reasoning_effort(Some(ReasoningEffort::High)),
    ] {
        assert!(!provider.uses_legacy_compression_limit("summary-model"));
    }
    assert!(make_gateway().uses_legacy_compression_limit("summary-model"));
}

#[tokio::test]
async fn compression_restores_modern_limit_only_after_explicit_field_rejection() {
    use futures::StreamExt;
    use wiremock::matchers::{body_partial_json, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    for param in ["max_tokens", "messages"] {
        let (events, _scope) = output_limits::capture();
        let gateway = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .and(body_partial_json(json!({"max_tokens": 50})))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "error": {"param": param, "code": "unsupported_parameter"}
            })))
            .expect(1)
            .mount(&gateway)
            .await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .and(body_partial_json(json!({"max_completion_tokens": 50})))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string("data: {\"choices\":[{\"delta\":{\"content\":\"summary\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"),
            )
            .expect(u64::from(param == "max_tokens"))
            .mount(&gateway)
            .await;
        let provider = OpenAIProvider::new("fixture")
            .with_base_url(gateway.uri())
            .with_client(Client::builder().no_proxy().build().unwrap());
        let options = LLMRequestOptions {
            request_purpose: Some("compression".into()),
            ..Default::default()
        };
        let result = provider
            .chat_stream_with_options(
                &[Message::user("Summarize this")],
                &[],
                Some(50),
                "summary-model",
                Some(&options),
            )
            .await;
        if param == "max_tokens" {
            let mut stream = result.unwrap();
            assert!(
                matches!(stream.next().await, Some(Ok(LLMChunk::Token(text))) if text == "summary")
            );
            let requests = gateway.received_requests().await.unwrap();
            output_limits::assert_requests(&events, &requests, Some(50), "present");
            let mut initial: Value = requests[0].body_json().unwrap();
            initial.as_object_mut().unwrap().remove("max_tokens");
            initial["max_completion_tokens"] = json!(50);
            assert_eq!(requests[1].body_json::<Value>().unwrap(), initial);
        } else {
            assert!(matches!(result, Err(LLMError::Api(error)) if error.contains("HTTP 400")));
            assert_eq!(gateway.received_requests().await.unwrap().len(), 1);
        }
    }
}

// ===== Basic Tests (5 tests) =====

#[test]
fn test_new_provider() {
    let provider = OpenAIProvider::new("test_key");
    assert_eq!(provider.core.api_key, "test_key");
    assert_eq!(provider.core.base_url, "https://api.openai.com/v1");
    assert!(provider.explicit_prompt_cache);
}

#[tokio::test]
async fn catalog_drops_limits_only_for_models_with_different_generation_headers() {
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/models"))
        .and(header("authorization", "Bearer catalog-account"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[
            {"id":"different-account","max_context_tokens":8192,"max_output_tokens":4096},
            {"id":"same-account","max_context_tokens":8192,"max_output_tokens":4096}
        ]})))
        .expect(1)
        .mount(&server)
        .await;
    let overrides = serde_json::from_value(json!({"rules":[{
        "model_pattern":"different-account", "endpoint":"chat_completions",
        "scope":{"headers":{"Authorization":"Bearer generation-account"}}
    }]}))
    .unwrap();
    let provider = OpenAIProvider::new("catalog-account")
        .with_base_url(server.uri())
        .with_client(reqwest::Client::builder().no_proxy().build().unwrap())
        .with_request_overrides(Some(overrides));

    let models = provider.list_model_info().await.unwrap();
    assert_eq!(
        models[0],
        crate::provider::ProviderModelInfo::from_id("different-account")
    );
    assert_eq!(models[1].max_context_tokens, Some(8192));
    assert_eq!(models[1].max_output_tokens, Some(4096));
}

#[test]
fn wire_reasoning_effort_label_reports_final_body_without_arbitrary_values() {
    for (body, pointer, expected) in [
        (
            json!({"reasoning_effort": "max"}),
            "/reasoning_effort",
            "max",
        ),
        (
            json!({"reasoning": {"effort": "xhigh"}}),
            "/reasoning/effort",
            "xhigh",
        ),
        (json!({}), "/reasoning_effort", "unset"),
        (
            json!({"reasoning_effort": "private-override-value"}),
            "/reasoning_effort",
            "invalid",
        ),
        (
            json!({"reasoning_effort": null}),
            "/reasoning_effort",
            "invalid",
        ),
    ] {
        assert_eq!(
            OpenAIProvider::wire_reasoning_effort_label(&body, pointer),
            expected
        );
    }
}

#[test]
fn test_chained_builders() {
    let provider = OpenAIProvider::new("test_key")
        .with_base_url("https://custom.openai.com/v1")
        .with_explicit_prompt_cache(false);

    assert_eq!(provider.core.api_key, "test_key");
    assert_eq!(provider.core.base_url, "https://custom.openai.com/v1");
    assert!(!provider.explicit_prompt_cache);
}

#[test]
fn responses_only_models_matches_exact_and_prefix() {
    let provider = OpenAIProvider::new("k")
        .with_responses_only_models(vec!["gpt-5.3-codex".to_string(), "gpt-5*".to_string()]);

    assert!(provider.uses_responses_api("gpt-5.3-codex"));
    assert!(provider.uses_responses_api("gpt-5.0-any"));
    assert!(provider.uses_responses_api("gpt-6.3-astra"));
    assert!(!provider.uses_responses_api("gateway/gpt-6.3-astra"));
    assert!(!provider.uses_responses_api("gpt-4o-mini"));
    let pinned =
        provider.with_pinned_inference_protocol(OpenAiWireProtocol::ChatCompletions, Client::new());
    assert!(!pinned.uses_responses_api("gpt-6.3-astra"));
}
