use super::*;

#[tokio::test]
async fn astra_routes_agent_tools_to_responses_without_a_configured_pattern() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(RESPONSES_SSE_OK, "text/event-stream"),
        )
        .expect(1)
        .mount(&server)
        .await;
    let provider =
        explicit_wire_fixture_provider(format!("{}/v1", server.uri()), None, vec![]).await;
    let ir = PromptIR {
        system_text: "Follow the project guide.".into(),
        segments: vec![Segment::new(
            SegmentRole::Conversation,
            vec![Message::user("Load the guide.")],
        )],
        ..Default::default()
    };
    let options = LLMRequestOptions {
        request_purpose: Some("agent_loop".into()),
        ..require_load_skill_options()
    };
    let stream = provider
        .chat_stream_ir(
            &ir,
            &[load_skill_tool()],
            Some(8192),
            "gpt-6.3-astra",
            Some(&options),
        )
        .await
        .unwrap();
    assert_eq!(collect_tokens(stream).await, "hi");
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    let body: Value = requests[0].body_json().unwrap();
    assert_eq!(body["model"], "gpt-6.3-astra");
    assert_eq!(body["instructions"], ir.system_text);
    assert_eq!(body["input"][0]["content"], "Load the guide.");
    assert_eq!(body["tools"][0]["name"], "load_skill");
    assert_eq!(
        body["tool_choice"],
        json!({"type":"function","name":"load_skill"})
    );
    assert_eq!(body["parallel_tool_calls"], false);
    assert_eq!(body["reasoning"], json!({"effort":"high"}));
    assert_eq!(body["max_output_tokens"], 8192);
    for field in [
        "messages",
        "max_tokens",
        "reasoning_effort",
        "service_tier",
        "temperature",
        "top_p",
    ] {
        assert!(body.get(field).is_none(), "unexpected field {field}");
    }
}

#[tokio::test]
async fn astra_uses_low_only_for_automatic_text_helpers_that_disable_reasoning() {
    use ReasoningEffort::{Disabled, Max};
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(RESPONSES_SSE_OK, "text/event-stream"),
        )
        .mount(&server)
        .await;
    let provider = responses_provider(&server);
    let cases = [
        (GPT_6_3_ASTRA, "draft_completion", Disabled, "low"),
        (
            GPT_6_3_ASTRA,
            "session_category_suggestion",
            Disabled,
            "low",
        ),
        (GPT_6_3_ASTRA, "side_chat", Disabled, "low"),
        (GPT_6_3_ASTRA, "side_chat", Max, "max"),
        (GPT_6_3_ASTRA, "agent_loop", Disabled, "none"),
        ("gpt-5.6-sol", "side_chat", Disabled, "none"),
    ];
    for (model, purpose, effort, _) in cases {
        let options = LLMRequestOptions {
            request_purpose: Some(purpose.into()),
            reasoning_effort: Some(effort),
            ..Default::default()
        };
        let stream = provider
            .chat_stream_with_options(
                &[Message::user("hello")],
                &[],
                Some(128),
                model,
                Some(&options),
            )
            .await
            .unwrap();
        assert_eq!(collect_tokens(stream).await, "hi");
    }
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), cases.len());
    for (request, (model, purpose, _, expected)) in requests.iter().zip(cases) {
        let body: Value = request.body_json().unwrap();
        assert_eq!(body["model"], model);
        assert_eq!(body["reasoning"]["effort"], expected, "{model} {purpose}");
        assert_eq!(body["max_output_tokens"], 128);
    }
}

#[tokio::test]
async fn explicit_openai_wire_protocol_pins_same_alias_to_distinct_http_endpoints() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(CHAT_SSE_OK),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(RESPONSES_SSE_OK),
        )
        .expect(1)
        .mount(&server)
        .await;
    let alias = "gateway/same-alias";
    for (mode, patterns) in [("chat_completions", vec![alias]), ("responses", vec![])] {
        let provider =
            explicit_wire_fixture_provider(format!("{}/v1", server.uri()), Some(mode), patterns)
                .await;
        let mut stream = provider
            .chat_stream(&[Message::user("hello")], &[], Some(1024), alias)
            .await
            .unwrap();
        let mut found = false;
        while let Some(chunk) = stream.next().await {
            if matches!(chunk.unwrap(), LLMChunk::Token(text) if text == "hi") {
                found = true;
            }
        }
        assert!(found, "mode {mode} should produce fixture text");
    }
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].url.path(), "/v1/chat/completions");
    assert_eq!(requests[1].url.path(), "/v1/responses");
    for request in requests {
        assert_eq!(request.body_json::<Value>().unwrap()["model"], alias);
    }
}

#[tokio::test]
async fn explicit_openai_chat_never_retries_responses_but_legacy_still_does() {
    for mode in [Some("chat_completions"), Some("legacy"), None] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(400).set_body_string("Use the /responses API"))
            .expect(1)
            .mount(&server)
            .await;
        let should_fallback = mode != Some("chat_completions");
        Mock::given(method("POST"))
            .and(path("/v1/responses"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(RESPONSES_SSE_OK),
            )
            .expect(u64::from(should_fallback))
            .mount(&server)
            .await;
        let provider =
            explicit_wire_fixture_provider(format!("{}/v1", server.uri()), mode, vec![]).await;
        let result = provider
            .chat_stream(
                &[Message::user("hello")],
                &[],
                Some(1024),
                "gateway/same-alias",
            )
            .await;
        if should_fallback {
            let mut stream = result.unwrap();
            while let Some(chunk) = stream.next().await {
                chunk.unwrap();
            }
        } else {
            assert!(matches!(result, Err(LLMError::RequestFailed(message))
                if message.contains("pinned to chat_completions")));
        }
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1 + usize::from(should_fallback));
        assert_eq!(requests[0].url.path(), "/v1/chat/completions");
        if should_fallback {
            assert_eq!(requests[1].url.path(), "/v1/responses");
        }
    }
}

#[tokio::test]
async fn explicit_openai_wire_disables_inference_redirects_but_not_catalog_redirects() {
    for (mode, source, target, status) in [
        (
            "chat_completions",
            "/v1/chat/completions",
            "/v1/responses",
            307,
        ),
        ("responses", "/v1/responses", "/v1/chat/completions", 308),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(source))
            .respond_with(ResponseTemplate::new(status).insert_header("location", target))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(target))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/models"))
            .respond_with(ResponseTemplate::new(307).insert_header("location", "/catalog"))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/catalog"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"data":[{"id":"fixture"}]})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let provider =
            explicit_wire_fixture_provider(format!("{}/v1", server.uri()), Some(mode), vec![])
                .await;
        assert_eq!(
            provider.list_models().await.unwrap(),
            vec!["fixture".to_owned()]
        );
        let result = provider
            .chat_stream(&[Message::user("hello")], &[], Some(1024), "fixture")
            .await;
        assert!(matches!(result, Err(LLMError::RequestFailed(message))
            if message.contains("Redirects are disabled") && message.contains("configure the final base URL")));
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[2].url.path(), source);
    }
}

#[tokio::test]
async fn chat_to_responses_fallback_preserves_equivalent_tool_choices() {
    let chat_read = json!({"type":"function","function":{"name":"Read"}});
    let responses_read = json!({"type":"function","name":"Read"});
    let chat_allowed = json!({
        "type":"allowed_tools","allowed_tools":{"mode":"required","tools":[
            chat_read.clone(), {"type":"function","function":{"name":"Glob"}}
        ]}
    });
    let responses_allowed = json!({
        "type":"allowed_tools","mode":"required","tools":[
            {"type":"function","name":"Glob"}, responses_read.clone()
        ]
    });
    for (chat, responses, retry) in [
        (json!("required"), json!("required"), true),
        (json!("none"), json!("none"), true),
        (chat_read.clone(), responses_read.clone(), true),
        (chat_allowed, responses_allowed, true),
        (json!("required"), json!("auto"), false),
        (
            chat_read,
            json!({
                "type":"allowed_tools","mode":"required","tools":[responses_read]
            }),
            false,
        ),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(ResponseTemplate::new(400).set_body_string("Use the /responses API"))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/responses"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(RESPONSES_SSE_OK),
            )
            .expect(u64::from(retry))
            .mount(&server)
            .await;
        let overrides = serde_json::from_value(json!({
            "endpoints": {
                "chat_completions": {"body_patch":[{"path":"tool_choice","value":chat}]},
                "responses": {"body_patch":[{"path":"tool_choice","value":responses}]}
            }
        }))
        .unwrap();
        let provider = OpenAIProvider::new("fixture")
            .with_base_url(server.uri())
            .with_client(Client::builder().no_proxy().build().unwrap())
            .with_request_overrides(Some(overrides));
        let result = provider
            .chat_stream(
                &[Message::user("Find a file")],
                &[footprint_schema("Read"), footprint_schema("Glob")],
                Some(1024),
                "fixture",
            )
            .await;
        if retry {
            let mut stream = result.unwrap();
            while let Some(chunk) = stream.next().await {
                chunk.unwrap();
            }
        } else {
            assert!(matches!(result, Err(LLMError::RequestFailed(message))
                if message.contains("would change the configured tool choice")));
        }
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1 + usize::from(retry));
        assert_eq!(
            requests[0].body_json::<Value>().unwrap()["tool_choice"],
            chat
        );
        if retry {
            assert_eq!(
                requests[1].body_json::<Value>().unwrap()["tool_choice"],
                responses
            );
        }
    }
}

#[tokio::test]
async fn max_reasoning_effort_reaches_actual_http_requests_for_model_aliases() {
    for (endpoint, effort_pointer, sse) in [
        ("/chat/completions", "/reasoning_effort", CHAT_SSE_OK),
        ("/responses", "/reasoning/effort", RESPONSES_SSE_OK),
    ] {
        for model in [
            "deepseek-flash",
            "gpt-6.1-sol",
            "gemini-compatible-alias",
            "google/custom-route",
            "custom-route",
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(endpoint))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("content-type", "text/event-stream")
                        .set_body_string(sse),
                )
                .expect(1)
                .mount(&server)
                .await;

            let mut provider = OpenAIProvider::new("test-key")
                .with_base_url(server.uri())
                .with_client(Client::builder().no_proxy().build().unwrap());
            if endpoint == "/responses" {
                provider = provider.with_responses_only_models(vec![model.to_string()]);
            }
            let options = LLMRequestOptions {
                reasoning_effort: Some(ReasoningEffort::Max),
                ..Default::default()
            };
            let mut stream = provider
                .chat_stream_with_options(
                    &[Message::user("hello")],
                    &[],
                    Some(32_000),
                    model,
                    Some(&options),
                )
                .await
                .expect("max request must succeed");
            while let Some(chunk) = stream.next().await {
                chunk.expect("valid SSE response");
            }

            let requests = server.received_requests().await.unwrap();
            let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
            assert_eq!(body["model"], model);
            assert_eq!(
                body.pointer(effort_pointer),
                Some(&json!("max")),
                "{endpoint} {model}"
            );
        }
    }
}

#[tokio::test]
async fn rejected_max_reasoning_effort_is_not_retried_without_reasoning() {
    for endpoint in ["/chat/completions", "/responses"] {
        for provider_default in [false, true] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
            .and(path(endpoint))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "error": {
                    "message": "Unsupported value: reasoning_effort 'max' is not supported with this model",
                    "type": "invalid_request_error",
                    "param": "reasoning_effort"
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
            let mut provider = OpenAIProvider::new("test-key")
                .with_base_url(server.uri())
                .with_client(Client::builder().no_proxy().build().unwrap())
                .with_reasoning_effort(Some(if provider_default {
                    ReasoningEffort::Max
                } else {
                    ReasoningEffort::High
                }));
            if endpoint == "/responses" {
                provider = provider.with_responses_only_models(vec!["gpt-5.6-sol".to_string()]);
            }
            let options = (!provider_default).then_some(LLMRequestOptions {
                reasoning_effort: Some(ReasoningEffort::Max),
                ..Default::default()
            });
            let error = match provider
                .chat_stream_with_options(
                    &[Message::user("hello")],
                    &[],
                    None,
                    "gpt-5.6-sol",
                    options.as_ref(),
                )
                .await
            {
                Ok(_) => panic!("rejected max must surface the upstream error"),
                Err(error) => error,
            };
            assert!(error.to_string().contains("HTTP 400"));
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                1,
                "{endpoint}"
            );
        }
    }
}

#[test]
fn configured_routes_match_exact_names_and_trailing_wildcards_only() {
    let provider = OpenAIProvider::new("fixture").with_responses_only_models(vec![
        "  Alias  ".into(),
        "OpenAI/GPT-*".into(),
        "  ".into(),
        "x*".into(),
    ]);
    for model in [" ALIAS ", "openai/gpt-", "OpenAI/GPT-5", "x模型"] {
        assert!(provider.uses_responses_api(model), "{model}");
    }
    for model in ["", "é", "openai/gpt", "prefix-ALIAS", "alias-tail"] {
        assert!(!provider.uses_responses_api(model), "{model}");
    }
}
