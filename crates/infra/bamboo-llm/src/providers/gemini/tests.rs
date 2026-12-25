use super::*;

#[tokio::test]
async fn gemini_summary_reports_patched_and_omitted_output_limits() {
    use crate::providers::test_events::Events;
    use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"ok\"}]},\"finishReason\":\"STOP\"}]}\n\n",
            "text/event-stream",
        ))
        .expect(4)
        .mount(&server)
        .await;
    let events = Events::new("bamboo_llm::providers::gemini");
    let _scope = events.listen();
    let path = "/generationConfig/maxOutputTokens";
    for (planned, patches) in [
        (Some(4096), json!([{"op":"set","path":path,"value":512}])),
        (Some(4096), json!([{"op":"remove","path":path}])),
        (None, json!([])),
        (Some(4096), json!([{"op":"set","path":path,"value":0}])),
    ] {
        let provider = GeminiProvider::new("fixture")
            .with_base_url(server.uri())
            .with_request_overrides(Some(
                serde_json::from_value(json!({
                    "common": {"body_patch": patches}
                }))
                .unwrap(),
            ));
        drop(
            provider
                .chat_stream(&[Message::user("hello")], &[], planned, "custom-route")
                .await
                .unwrap(),
        );
    }
    let requests = server.received_requests().await.unwrap();
    let summaries = events.summaries("Gemini request protocol=");
    let cases = [
        ("4096", Some(512), "present"),
        ("4096", None, "omitted"),
        ("none", None, "omitted"),
        ("4096", Some(0), "invalid"),
    ];
    assert_eq!(summaries.len(), cases.len());
    assert_eq!(requests.len(), cases.len());
    for ((request, summary), (planned, expected, state)) in
        requests.iter().zip(summaries).zip(cases)
    {
        let body: Value = request.body_json().unwrap();
        let sent = body.pointer(path).map(|n| n.as_u64().unwrap());
        assert_eq!(sent, expected);
        assert!(summary["message"].contains(&format!("planned_max_output_tokens={planned} ")));
        assert_eq!(
            summary.get("wire_max_output_tokens").cloned(),
            sent.map(|n| n.to_string())
        );
        assert_eq!(summary["wire_limit_state"], format!("{state:?}"));
    }
}

#[tokio::test]
async fn tool_footprint_reuses_grouped_gemini_function_declarations() {
    let tools = vec!["lookup", "summarize"]
        .into_iter()
        .map(|name| ToolSchema {
            schema_type: "function".to_string(),
            function: bamboo_domain::FunctionSchema {
                name: name.to_string(),
                description: format!("Use {name}"),
                parameters: json!({"type":"object"}),
            },
        })
        .collect::<Vec<_>>();
    let expected: Vec<crate::protocol::gemini::GeminiTool> = tools.clone().to_provider().unwrap();
    let footprint = GeminiProvider::new("k")
        .provider_visible_tool_footprint(
            &crate::prompt_ir::PromptIR::default(),
            &tools,
            "gemini-test",
            None,
        )
        .await
        .unwrap();

    assert_eq!(footprint.segments.len(), 1);
    assert_eq!(
        footprint.segments[0].kind,
        ProviderVisibleToolSegmentKind::InitialFullDefinition
    );
    assert_eq!(
        footprint.segments[0].serialized,
        serde_json::to_string(&expected).unwrap()
    );
    let rendered: Value = serde_json::from_str(&footprint.segments[0].serialized).unwrap();
    assert_eq!(
        rendered[0]["functionDeclarations"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn generation_config_encodes_selected_effort_without_budget_or_capping() {
    for (effort, wire) in [
        (ReasoningEffort::Disabled, "NONE"),
        (ReasoningEffort::Low, "LOW"),
        (ReasoningEffort::Medium, "MEDIUM"),
        (ReasoningEffort::High, "HIGH"),
        (ReasoningEffort::Xhigh, "XHIGH"),
        (ReasoningEffort::Max, "MAX"),
    ] {
        let mut request: GeminiRequest = vec![Message::user("hello")].to_provider().unwrap();
        apply_generation_config(&mut request, Some(1), Some(effort));
        let config = request.generation_config.unwrap();
        assert_eq!(config["thinkingConfig"]["thinkingLevel"], wire);
        assert!(config["thinkingConfig"].get("thinkingBudget").is_none());
        assert_eq!(config["maxOutputTokens"], 1);
    }
}

#[test]
fn required_tool_choice_uses_gemini_any_allowlist_shape() {
    let mut body = json!({
        "generationConfig": {
            "thinkingConfig": {"thinkingBudget": 4096}
        }
    });
    apply_required_tool_choice(&mut body, Some("load_skill"));
    assert_eq!(
        body["toolConfig"],
        json!({
            "functionCallingConfig": {
                "mode": "ANY",
                "allowedFunctionNames": ["load_skill"]
            }
        })
    );
    assert_eq!(
        body["generationConfig"]["thinkingConfig"]["thinkingBudget"],
        4096
    );
}

#[test]
fn test_new_provider() {
    let provider = GeminiProvider::new("test_key");
    assert_eq!(provider.core.api_key, "test_key");
    assert_eq!(
        provider.core.base_url,
        "https://generativelanguage.googleapis.com/v1beta"
    );
}

#[test]
fn test_url_construction() {
    let provider =
        GeminiProvider::new("my_api_key_123").with_base_url("https://test.api.com/v1beta");

    // The API key must NOT appear in the URL; auth is sent via the
    // x-goog-api-key header (see test_build_headers_sends_api_key).
    // These assertions exercise the SAME helpers the production request
    // paths use (`stream_url` / `list_models_url`), so a regression that
    // reintroduces `?key=` in real code fails here.
    let stream_url = provider.stream_url("gemini-custom");
    assert_eq!(
        stream_url,
        "https://test.api.com/v1beta/models/gemini-custom:streamGenerateContent?alt=sse"
    );
    assert!(
        stream_url.ends_with("?alt=sse"),
        "streamGenerateContent must explicitly request SSE transport"
    );
    assert!(
        !stream_url.contains("key="),
        "API key must not be embedded in the stream URL"
    );

    let models_url = provider.list_models_url();
    assert_eq!(models_url, "https://test.api.com/v1beta/models");
    assert!(
        !models_url.contains("key="),
        "API key must not be embedded in the list_models URL"
    );
}

/// Header-based auth: the API key travels in `x-goog-api-key`, never in the
/// URL query string (issue #12).
#[test]
fn test_build_headers_sends_api_key() {
    let provider = GeminiProvider::new("my_api_key_123");

    let stream_headers = provider
        .build_headers(
            request_overrides::ENDPOINT_STREAM_GENERATE_CONTENT,
            None,
            None,
        )
        .expect("valid key should build headers");
    assert_eq!(
        stream_headers
            .get("x-goog-api-key")
            .expect("x-goog-api-key header should be set on streamGenerateContent requests")
            .to_str()
            .expect("valid header value"),
        "my_api_key_123"
    );

    let models_headers = provider
        .build_headers(request_overrides::ENDPOINT_MODELS, None, None)
        .expect("valid key should build headers");
    assert_eq!(
        models_headers
            .get("x-goog-api-key")
            .expect("x-goog-api-key header should be set on list_models requests")
            .to_str()
            .expect("valid header value"),
        "my_api_key_123"
    );
}

/// A malformed/non-ASCII key (e.g. one carrying a trailing newline) must
/// surface as `LLMError::Auth` instead of being silently dropped to an
/// unauthenticated request (which would otherwise produce a confusing 401).
#[test]
fn test_build_headers_rejects_invalid_api_key() {
    let provider = GeminiProvider::new("bad\nkey");
    let result = provider.build_headers(
        request_overrides::ENDPOINT_STREAM_GENERATE_CONTENT,
        None,
        None,
    );
    assert!(
        matches!(result, Err(LLMError::Auth(_))),
        "expected LLMError::Auth for invalid key"
    );
}
