use super::*;
use crate::types::LLMChunk;
use bamboo_domain::FunctionSchema;
use futures::StreamExt;
use serde_json::json;
use serde_json::Value;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

struct ThinkingToolChoiceResponder;

impl Respond for ThinkingToolChoiceResponder {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let body: Value = serde_json::from_slice(&request.body).expect("JSON request body");
        if body["tool_choice"]["type"] == "tool" {
            ResponseTemplate::new(400).set_body_string(
                r#"{"error":{"message":"Thinking mode does not support this tool_choice"}}"#,
            )
        } else {
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
        }
    }
}

fn load_skill_tool() -> ToolSchema {
    ToolSchema {
        schema_type: "function".to_string(),
        function: FunctionSchema {
            name: "load_skill".to_string(),
            description: "Load one skill".to_string(),
            parameters: serde_json::json!({"type": "object"}),
        },
    }
}

#[tokio::test]
async fn tool_footprint_matches_each_bodhi_target_lowering() {
    let tools = vec![load_skill_tool()];
    let ir = crate::prompt_ir::PromptIR::default();

    let openai = BodhiProvider::new("k")
        .provider_visible_tool_footprint(&ir, &tools, "model", None)
        .await
        .unwrap();
    assert_eq!(
        openai.segments[0].serialized,
        serde_json::to_string(&tools_to_openai_compat_json(&tools)).unwrap()
    );

    let anthropic = BodhiProvider::new("k")
        .with_target_provider("anthropic")
        .provider_visible_tool_footprint(&ir, &tools, "model", None)
        .await
        .unwrap();
    assert_eq!(
        anthropic.segments[0].serialized,
        serde_json::to_string(&crate::providers::anthropic::tools_to_anthropic_json(
            &tools,
            bamboo_domain::CapabilityLoadingMode::LegacyFullCatalog,
        ))
        .unwrap()
    );

    let gemini = BodhiProvider::new("k")
        .with_target_provider("gemini")
        .provider_visible_tool_footprint(&ir, &tools, "model", None)
        .await
        .unwrap();
    let gemini: Value = serde_json::from_str(&gemini.segments[0].serialized).unwrap();
    assert_eq!(gemini[0]["functionDeclarations"][0]["name"], "load_skill");
    assert!(gemini[0]["functionDeclarations"][0]
        .get("parametersJsonSchema")
        .is_some());

    let error = BodhiProvider::new("k")
        .with_target_provider("unknown")
        .provider_visible_tool_footprint(&ir, &tools, "model", None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Unknown bodhi target provider"));
}

fn unsigned_tool_loop_messages() -> Vec<Message> {
    vec![
        Message::user("run a tool"),
        Message::assistant_with_reasoning(
            "",
            Some(vec![bamboo_domain::ToolCall {
                id: "call_1".to_string(),
                tool_type: "function".to_string(),
                function: bamboo_domain::FunctionCall {
                    name: "search".to_string(),
                    arguments: r#"{"q":"test"}"#.to_string(),
                },
            }]),
            Some("Foreign unsigned reasoning.".to_string()),
        ),
        Message::tool_result("call_1", r#"{"ok":true}"#),
    ]
}

#[tokio::test]
async fn openai_proxy_stream_preserves_same_frame_text_and_usage() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/proxy/openai/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(
                    concat!(
                        "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1000,\"completion_tokens\":120,\"prompt_tokens_details\":{\"cached_tokens\":768}}}\n",
                        "\n",
                    ),
                ),
        )
        .expect(1)
        .mount(&server)
        .await;
    let provider = BodhiProvider::new("test-key").with_base_url(server.uri());

    let mut stream = provider
        .chat_stream(&[Message::user("hello")], &[], None, "gpt-4o")
        .await
        .expect("Bodhi OpenAI proxy stream");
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
async fn proxy_distinguishes_invalid_catalogs_from_unavailable_legacy_routes() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/proxy/openai/v1/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"unexpected":[]})))
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/proxy/gemini/v1/models"))
        .respond_with(ResponseTemplate::new(404))
        .expect(2)
        .mount(&server)
        .await;
    let provider = BodhiProvider::new("fixture")
        .with_base_url(server.uri())
        .with_client(Client::builder().no_proxy().build().unwrap());
    for result in [
        provider.list_models().await.map(|_| ()),
        provider.list_model_info().await.map(|_| ()),
    ] {
        assert!(matches!(
            result,
            Err(LLMError::ModelDiscovery(
                ModelDiscoveryError::InvalidResponse
            ))
        ));
    }
    let legacy = provider.with_target_provider("gemini");
    assert!(legacy.list_models().await.unwrap().is_empty());
    assert!(legacy.list_model_info().await.unwrap().is_empty());
}

#[tokio::test]
async fn proxy_targets_capture_request_scoped_finish_reasons() {
    for (target, body, expected) in [
        ("openai", "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"length\"}]}\n\ndata: [DONE]\n\n", "length"),
        ("anthropic", "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"max_tokens\"}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n", "max_tokens"),
        ("gemini", "data: {\"candidates\":[{\"finishReason\":\"MAX_TOKENS\"}]}\n\n", "MAX_TOKENS"),
    ] {
        let server = MockServer::start().await;
        if target == "anthropic" {
            Mock::given(method("GET"))
                .and(path("/proxy/anthropic/v1/models"))
                .respond_with(ResponseTemplate::new(200).set_body_json(
                    serde_json::json!({"data":[{"id":"model","max_tokens":9_000}]}),
                ))
                .expect(1)
                .mount(&server)
                .await;
        }
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(body))
            .expect(1).mount(&server).await;
        let provider = BodhiProvider::new("test-key").with_base_url(server.uri())
            .with_target_provider(target);
        let diagnostics = crate::provider::CompletionDiagnostics::default();
        let messages = [Message::user("describe")];
        let mut stream = crate::provider::scope_completion_diagnostics(
            diagnostics.clone(), provider.chat_stream(&messages, &[], None, "model"),
        ).await.unwrap();
        while let Some(chunk) = stream.next().await { chunk.unwrap(); }
        assert_eq!(diagnostics.finish_reason(), expected, "{target}");
        let request: Value = server.received_requests().await.unwrap()
            .into_iter()
            .find(|request| request.method.as_str() == "POST")
            .unwrap()
            .body_json()
            .unwrap();
        match target {
            "anthropic" => assert_eq!(request["max_tokens"], 9_000),
            "openai" => {
                assert!(request.get("max_tokens").is_none());
                assert!(request.get("max_completion_tokens").is_none());
            }
            "gemini" => assert!(request.pointer("/generationConfig/maxOutputTokens").is_none()),
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn anthropic_proxy_reports_cumulative_cache_usage_before_done() {
    let server = MockServer::start().await;
    let body = concat!(
        "event: message_start\ndata: {\"message\":{\"usage\":{\"input_tokens\":8000,\"cache_creation_input_tokens\":0,\"cache_read_input_tokens\":0}}}\n\n",
        "event: message_delta\ndata: {\"usage\":{\"output_tokens\":4,\"cache_creation_input_tokens\":1100,\"cache_read_input_tokens\":64000}}\n\n",
        "event: message_delta\ndata: {\"usage\":{\"output_tokens\":9}}\n\n",
        "event: message_stop\ndata: {}\n\n",
    );
    Mock::given(method("POST"))
        .and(path("/proxy/anthropic/v1/messages"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream"))
        .expect(1)
        .mount(&server)
        .await;
    let provider = BodhiProvider::new("fixture-key")
        .with_base_url(server.uri())
        .with_target_provider("anthropic");
    let chunks = provider
        .chat_stream(&[Message::user("hello")], &[], Some(128), "fixture-model")
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(Result::unwrap)
        .filter(|chunk| matches!(chunk, LLMChunk::ProviderUsage { .. } | LLMChunk::Done))
        .collect::<Vec<_>>();
    assert!(matches!(
        chunks.as_slice(),
        [
            LLMChunk::ProviderUsage {
                input_tokens: Some(73100),
                output_tokens: Some(9),
                cache_creation_input_tokens: Some(1100),
                cache_read_input_tokens: Some(64000),
                ..
            },
            LLMChunk::Done
        ]
    ));
}

#[tokio::test]
async fn anthropic_proxy_returns_tool_choice_error_without_retrying() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/proxy/anthropic/v1/messages"))
        .respond_with(ThinkingToolChoiceResponder)
        .expect(1)
        .mount(&server)
        .await;
    let provider = BodhiProvider::new("test-key")
        .with_base_url(server.uri())
        .with_target_provider("anthropic")
        .with_reasoning_effort(Some(ReasoningEffort::High));
    let options = LLMRequestOptions {
        required_tool: Some("load_skill".to_string()),
        ..Default::default()
    };
    let result = provider
        .chat_stream_with_options(
            &[Message::user("activate")],
            &[load_skill_tool()],
            Some(1024),
            "custom-route",
            Some(&options),
        )
        .await;
    assert!(matches!(result, Err(LLMError::Api(message)) if message.contains("HTTP 400")));
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["output_config"]["effort"], "high");
    assert_eq!(body["tool_choice"]["type"], "tool");
}

#[tokio::test]
async fn anthropic_required_tool_keeps_selected_max_without_budget_conversion() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/proxy/anthropic/v1/messages"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"),
        )
        .expect(1)
        .mount(&server)
        .await;
    let provider = BodhiProvider::new("test-key")
        .with_base_url(server.uri())
        .with_target_provider("anthropic")
        .with_reasoning_effort(Some(ReasoningEffort::Max));
    let tools = vec![load_skill_tool()];
    let options = LLMRequestOptions {
        required_tool: Some("load_skill".to_string()),
        ..Default::default()
    };

    let _stream = provider
        .chat_stream_with_options(
            &[Message::user("activate")],
            &tools,
            Some(2_048),
            "claude-sonnet-4-5",
            Some(&options),
        )
        .await
        .expect("selected max must be preserved with required tools");

    let requests = server.received_requests().await.expect("requests recorded");
    assert_eq!(requests.len(), 1);
    let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["thinking"]["type"], "adaptive");
    assert_eq!(body["max_tokens"], 2_048);
    assert_eq!(body["output_config"]["effort"], "max");
    assert_eq!(body["tool_choice"]["type"], "tool");
    assert_eq!(body["tool_choice"]["name"], "load_skill");
}

#[tokio::test]
async fn anthropic_proxy_sends_max_and_returns_upstream_budget_error() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/proxy/anthropic/v1/messages"))
        .respond_with(
            ResponseTemplate::new(400)
                .set_body_json(json!({"error":{"message":"Unsupported effort max"}})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let provider = BodhiProvider::new("test-key")
        .with_base_url(server.uri())
        .with_target_provider("anthropic")
        .with_reasoning_effort(Some(ReasoningEffort::Max));
    let result = provider
        .chat_stream(&[Message::user("hello")], &[], Some(2048), "custom-route")
        .await;
    assert!(
        matches!(result, Err(LLMError::Api(message)) if message.contains("Unsupported effort max"))
    );
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["output_config"]["effort"], "max");
}

#[tokio::test]
async fn anthropic_unsigned_tool_turn_keeps_selected_max_without_budget_conversion() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/proxy/anthropic/v1/messages"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"),
        )
        .expect(1)
        .mount(&server)
        .await;
    let provider = BodhiProvider::new("test-key")
        .with_base_url(server.uri())
        .with_target_provider("anthropic")
        .with_reasoning_effort(Some(ReasoningEffort::Max));

    let _stream = provider
        .chat_stream(
            &unsigned_tool_loop_messages(),
            &[],
            Some(2_048),
            "claude-sonnet-4-5",
        )
        .await
        .expect("selected max must be preserved with unsigned history");

    let requests = server.received_requests().await.expect("requests recorded");
    assert_eq!(requests.len(), 1);
    let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["thinking"]["type"], "adaptive");
    assert_eq!(body["max_tokens"], 2_048);
    assert_eq!(body["output_config"]["effort"], "max");
}

#[tokio::test]
async fn gemini_proxy_keeps_usage_when_the_consumer_stops_after_the_first_token() {
    let server = MockServer::start().await;
    let frame = json!({
        "candidates": [{"content": {"parts": [{"text": "partial"}]}}],
        "usageMetadata": {"promptTokenCount": 10, "candidatesTokenCount": 4, "totalTokenCount": 14}
    });
    Mock::given(method("POST"))
        .and(path(
            "/proxy/gemini/v1beta/models/alias:streamGenerateContent",
        ))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(format!("data: {frame}\n\n"), "text/event-stream"),
        )
        .expect(1)
        .mount(&server)
        .await;
    let provider = BodhiProvider::new("fixture")
        .with_base_url(server.uri())
        .with_target_provider("gemini");
    let diagnostics = crate::provider::CompletionDiagnostics::for_agent_round(None);
    let mut stream = crate::provider::scope_completion_diagnostics(
        diagnostics.clone(),
        provider.chat_stream(&[Message::user("sample")], &[], Some(128), "alias"),
    )
    .await
    .unwrap();
    assert!(matches!(stream.next().await, Some(Ok(LLMChunk::Token(text))) if text == "partial"));
    drop(stream);
    assert!(matches!(
        diagnostics.take_pending_usage(),
        Some(LLMChunk::ProviderUsage {
            input_tokens: Some(10),
            total_tokens: Some(14),
            ..
        })
    ));
    assert!(diagnostics.take_pending_usage().is_none());
}
