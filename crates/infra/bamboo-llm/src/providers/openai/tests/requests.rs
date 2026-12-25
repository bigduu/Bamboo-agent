use super::*;

#[test]
fn test_request_body_with_tools() {
    let messages = vec![Message::user("Search for weather")];
    let tools = vec![ToolSchema {
        schema_type: "function".to_string(),
        function: FunctionSchema {
            name: "search_weather".to_string(),
            description: "Search for weather information".to_string(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "location": { "type": "string" }
                }
            }),
        },
    }];

    let body = build_openai_compat_body("gpt-4o-mini", &messages, &tools, None, None, None, None);

    assert_eq!(body["tools"].as_array().unwrap().len(), 1);
    assert_eq!(body["tools"][0]["type"], "function");
    assert_eq!(body["tools"][0]["function"]["name"], "search_weather");
}

#[test]
fn test_tool_call_partial_delta() {
    // Test tool call with only name (no arguments yet)
    let data = r#"{"id":"chatcmpl-123","choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_123","type":"function","function":{"name":"search"}}]},"finish_reason":null}]}"#;

    let chunk = parse_openai_compat_sse_data_strict(data).unwrap();

    match chunk {
        LLMChunk::ToolCallsIndexed(calls) => {
            assert_eq!(calls[0].0, 0);
            assert_eq!(calls[0].1.id, "call_123");
            assert_eq!(calls[0].1.function.name, "search");
            // Arguments should be empty string when not provided
            assert_eq!(calls[0].1.function.arguments, "");
        }
        _ => panic!("Expected ToolCallsIndexed chunk"),
    }
}

#[tokio::test]
async fn chat_completions_forces_named_required_tool_on_wire() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(CHAT_SSE_OK),
        )
        .expect(1)
        .mount(&server)
        .await;
    let provider = OpenAIProvider::new("test-key").with_base_url(server.uri());
    let tools = vec![load_skill_tool()];
    let mut options = require_load_skill_options();
    options.session_id = Some("raw-session-must-not-reach-chat-wire".to_string());
    options.request_purpose = Some("agent_loop".to_string());
    options.responses = Some(ResponsesRequestOptions {
        prompt_cache_key: Some(SESSION_CACHE_KEY.to_string()),
        ..Default::default()
    });

    let _stream = provider
        .chat_stream_with_options(
            &[Message::user("activate")],
            &tools,
            None,
            "deepseek-v4-pro",
            Some(&options),
        )
        .await
        .expect("forced chat request");

    let requests = server.received_requests().await.expect("requests recorded");
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(
        body["tool_choice"],
        serde_json::json!({
            "type": "function",
            "function": {"name": "load_skill"}
        })
    );
    assert_eq!(body["parallel_tool_calls"], false);
    assert_eq!(body["reasoning_effort"], "high");
    assert!(body.get("prompt_cache_key").is_none());
    assert!(!body
        .to_string()
        .contains("raw-session-must-not-reach-chat-wire"));
}

#[tokio::test]
async fn chat_completions_production_stream_defers_done_until_usage_trailer() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(
                    concat!(
                        "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"},\"finish_reason\":null}]}\n",
                        "\n",
                        "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":null}\n",
                        "\n",
                        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":1000,\"completion_tokens\":120,\"prompt_tokens_details\":{\"cached_tokens\":768},\"completion_tokens_details\":{\"reasoning_tokens\":20}}}\n",
                        "\n",
                        "data: [DONE]\n",
                        "\n",
                    ),
                ),
        )
        .expect(1)
        .mount(&server)
        .await;
    let provider = OpenAIProvider::new("test-key").with_base_url(server.uri());

    let mut stream = provider
        .chat_stream(&[Message::user("hello")], &[], None, "gpt-4o")
        .await
        .expect("chat stream");
    let mut chunks = Vec::new();
    while let Some(chunk) = stream.next().await {
        chunks.push(chunk.expect("stream chunk"));
    }

    assert_eq!(chunks.len(), 3);
    assert!(matches!(&chunks[0], LLMChunk::Token(text) if text == "answer"));
    assert!(matches!(
        chunks[1],
        LLMChunk::ProviderUsage {
            input_tokens: Some(1000),
            output_tokens: Some(120),
            reasoning_tokens: Some(20),
            cache_read_input_tokens: Some(768),
            ..
        }
    ));
    assert!(matches!(chunks[2], LLMChunk::Done));
    assert_eq!(
        chunks
            .iter()
            .filter(|chunk| matches!(chunk, LLMChunk::Done))
            .count(),
        1
    );
}

#[tokio::test]
async fn responses_sends_optional_subagent_schema_with_explicit_non_strict_mode() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(RESPONSES_SSE_OK),
        )
        .expect(1)
        .mount(&server)
        .await;
    let provider = responses_provider(&server);
    let tools = vec![ToolSchema {
        schema_type: "function".into(),
        function: FunctionSchema {
            name: "SubAgent".into(),
            description: "Delegate a bounded task; omit unused routing fields".into(),
            parameters: serde_json::json!({
                "type":"object", "additionalProperties":false,
                "properties": {
                    "intent":{"type":"string"}, "target":{"type":"string"},
                    "role":{"type":"string"}, "message":{"type":"string"},
                    "reply_to":{"type":"string"}
                }
            }),
        },
    }];
    let _stream = provider
        .chat_stream(&[Message::user("audit worktrees")], &tools, None, "gpt-5.2")
        .await
        .expect("ordinary Responses request");
    let requests = server.received_requests().await.expect("recorded requests");
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["tools"][0]["name"], "SubAgent");
    assert_eq!(body["tools"][0]["strict"], false);
    assert!(body["tools"][0]["parameters"].get("required").is_none());
    assert_eq!(
        body["tools"][0]["parameters"]["additionalProperties"],
        false
    );
    assert_eq!(body["tool_choice"], "auto");
}

#[tokio::test]
async fn responses_forces_named_required_tool_on_wire() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(RESPONSES_SSE_OK),
        )
        .expect(1)
        .mount(&server)
        .await;
    let provider = responses_provider(&server);
    let tools = vec![load_skill_tool()];
    let options = require_load_skill_options();

    let _stream = provider
        .chat_stream_with_options(
            &[Message::user("activate")],
            &tools,
            None,
            "gpt-5.2",
            Some(&options),
        )
        .await
        .expect("forced Responses request");

    let requests = server.received_requests().await.expect("requests recorded");
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(
        body["tool_choice"],
        serde_json::json!({"type": "function", "name": "load_skill"})
    );
    assert_eq!(body["parallel_tool_calls"], false);
    assert_eq!(body["reasoning"]["effort"], "high");
}

#[tokio::test]
async fn required_tool_missing_from_schemas_fails_before_network() {
    let provider = OpenAIProvider::new("test-key");
    let result = provider
        .chat_stream_with_options(
            &[Message::user("activate")],
            &[],
            None,
            "deepseek-v4-pro",
            Some(&require_load_skill_options()),
        )
        .await;
    let error = match result {
        Ok(_) => panic!("missing required schema must fail closed"),
        Err(error) => error,
    };
    assert!(error
        .to_string()
        .contains("required tool schema 'load_skill' was not offered"));
}
