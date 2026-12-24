mod output_limits;
use super::*;
use crate::prompt_ir::{Segment, SegmentRole};
use crate::providers::common::openai_compat::parse_openai_compat_sse_data_strict;
use bamboo_config::{
    BodyPatch, BodyPatchOp, PatchValue, RequestOverridesConfig, RequestScopeOverride,
};
use bamboo_domain::Message;
use bamboo_domain::{
    FunctionSchema, ProviderFamily, ProviderProtocol, ProviderTranscriptAuthor,
    ProviderTranscriptItem, ProviderTranscriptOrigin, ToolSchema,
};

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

fn footprint_schema(name: &str) -> ToolSchema {
    ToolSchema {
        schema_type: "function".to_string(),
        function: FunctionSchema {
            name: name.to_string(),
            description: format!("Use {name}"),
            parameters: json!({
                "type": "object",
                "properties": {"value": {"type": "string"}}
            }),
        },
    }
}

fn ir_with_openai_loaded_history() -> PromptIR {
    let mut session = bamboo_domain::Session::new("footprint-history", "gpt-5.6");
    let assistant = Message::assistant("", None);
    let anchor = assistant.id.clone();
    session.add_message(assistant.clone());
    let boundary = bamboo_domain::provider_transcript_boundary_sha256(
        Some("openai-footprint"),
        Some("openai"),
    )
    .unwrap();
    session
        .activate_provider_transcript_route(
            ProviderFamily::OpenAi,
            ProviderProtocol::OpenAiResponsesV1,
            &boundary,
        )
        .unwrap();
    let output = ProviderTranscriptItem::try_from_payload(
        ProviderFamily::OpenAi,
        ProviderProtocol::OpenAiResponsesV1,
        ProviderTranscriptOrigin::HostToolSearch,
        ProviderTranscriptAuthor::ToolResult,
        json!({
            "type":"tool_search_output","execution":"client","call_id":"search_1",
            "status":"completed","tools":[{
                "type":"function","name":"Glob","description":"Find files",
                "parameters":{"type":"object"},"strict":false,"defer_loading":true
            }]
        }),
    )
    .unwrap();
    session
        .append_provider_transcript_group(&anchor, None, vec![output])
        .unwrap();
    let additional = ProviderTranscriptItem::try_from_payload(
        ProviderFamily::OpenAi,
        ProviderProtocol::OpenAiResponsesV1,
        ProviderTranscriptOrigin::DeveloperContext,
        ProviderTranscriptAuthor::Host,
        json!({
            "type":"additional_tools","role":"developer","tools":[{
                "type":"function","name":"extra_tool","description":"Extra",
                "parameters":{"type":"object"},"strict":false
            }]
        }),
    )
    .unwrap();
    session
        .append_provider_transcript_group(&anchor, None, vec![additional])
        .unwrap();

    PromptIR {
        segments: vec![Segment::new(SegmentRole::Conversation, vec![assistant])],
        provider_transcript_groups: session.provider_transcript.groups().to_vec(),
        ..PromptIR::default()
    }
}

#[tokio::test]
async fn responses_progressive_footprint_is_core_plus_search_for_client_and_server() {
    let tools = vec![
        footprint_schema("Read"),
        footprint_schema("Glob"),
        footprint_schema("Workspace"),
    ];
    let ir = ir_with_openai_loaded_history();
    for execution in [
        ResponsesToolSearchExecution::Client,
        ResponsesToolSearchExecution::Server,
    ] {
        let expected_execution = match execution {
            ResponsesToolSearchExecution::Client => "client",
            ResponsesToolSearchExecution::Server => "server",
        };
        let provider = OpenAIProvider::new("k")
            .with_responses_only_models(vec!["gpt-5*".to_string()])
            .with_tool_search_execution(execution);
        let footprint = provider
            .provider_visible_tool_footprint(&ir, &tools, "gpt-5.6", None)
            .await
            .unwrap();

        let marker_index = match execution {
            ResponsesToolSearchExecution::Client => {
                assert_eq!(footprint.segments.len(), 2);
                1
            }
            ResponsesToolSearchExecution::Server => {
                assert_eq!(footprint.segments.len(), 3);
                assert_eq!(
                    footprint.segments[1].kind,
                    ProviderVisibleToolSegmentKind::InitialDeferredDescriptor
                );
                let descriptors: Value =
                    serde_json::from_str(&footprint.segments[1].serialized).unwrap();
                assert_eq!(descriptors.as_array().unwrap().len(), 1);
                assert_eq!(descriptors[0]["type"], "function");
                assert_eq!(descriptors[0]["name"], "Glob");
                assert_eq!(descriptors[0]["description"], "Use Glob");
                assert_eq!(descriptors[0]["defer_loading"], true);
                assert_eq!(descriptors[0]["strict"], false);
                assert!(descriptors[0].get("parameters").is_none());
                assert!(!footprint.segments[1].serialized.contains("extra_tool"));
                2
            }
        };
        assert_eq!(
            footprint.segments[0].kind,
            ProviderVisibleToolSegmentKind::InitialFullDefinition
        );
        assert_eq!(
            footprint.segments[marker_index],
            ProviderVisibleToolSegment::empty_marker(
                ProviderVisibleToolSegmentKind::ProviderLateBound
            )
        );
        let projected: Value = serde_json::from_str(&footprint.segments[0].serialized).unwrap();
        let projected = projected.as_array().unwrap();
        assert_eq!(projected.len(), 2, "Core definition plus search");
        assert_eq!(projected[0]["name"], "Read");
        assert_eq!(projected[1]["type"], "tool_search");
        assert_eq!(projected[1]["execution"], expected_execution);
        assert!(projected.iter().all(|tool| tool["name"] != "Glob"));
        assert!(projected.iter().all(|tool| tool["name"] != "Workspace"));
        assert!(projected.iter().all(|tool| tool["name"] != "extra_tool"));
    }
}

#[tokio::test]
async fn hosted_deferred_descriptor_ignores_hidden_parameters_but_tracks_description() {
    let provider = OpenAIProvider::new("k")
        .with_responses_only_models(vec!["gpt-5*".to_string()])
        .with_tool_search_execution(ResponsesToolSearchExecution::Server);
    let mut tools = vec![footprint_schema("Read"), footprint_schema("Glob")];

    let baseline = provider
        .provider_visible_tool_footprint(&PromptIR::default(), &tools, "gpt-5.6", None)
        .await
        .unwrap();
    let baseline_descriptor = baseline
        .segments
        .iter()
        .find(|segment| segment.kind == ProviderVisibleToolSegmentKind::InitialDeferredDescriptor)
        .unwrap()
        .serialized
        .clone();

    tools[1].function.parameters = json!({
        "type": "object",
        "description": "hidden".repeat(50_000),
    });
    let huge_hidden_schema = provider
        .provider_visible_tool_footprint(&PromptIR::default(), &tools, "gpt-5.6", None)
        .await
        .unwrap();
    let huge_descriptor = huge_hidden_schema
        .segments
        .iter()
        .find(|segment| segment.kind == ProviderVisibleToolSegmentKind::InitialDeferredDescriptor)
        .unwrap();
    assert_eq!(huge_descriptor.serialized, baseline_descriptor);
    assert!(!huge_descriptor.serialized.contains("hidden"));

    tools[1].function.description = "A different visible description".to_string();
    let changed_description = provider
        .provider_visible_tool_footprint(&PromptIR::default(), &tools, "gpt-5.6", None)
        .await
        .unwrap();
    let changed_descriptor = changed_description
        .segments
        .iter()
        .find(|segment| segment.kind == ProviderVisibleToolSegmentKind::InitialDeferredDescriptor)
        .unwrap();
    assert_ne!(changed_descriptor.serialized, baseline_descriptor);
    assert!(changed_descriptor
        .serialized
        .contains("A different visible description"));
}

#[tokio::test]
async fn responses_legacy_and_chat_sticky_footprints_match_their_top_level_lowering() {
    let full = vec![footprint_schema("Read"), footprint_schema("Glob")];
    let responses = OpenAIProvider::new("k").with_responses_only_models(vec!["gpt-5*".to_string()]);
    let legacy = responses
        .provider_visible_tool_footprint(&PromptIR::default(), &full, "gpt-5.6", None)
        .await
        .unwrap();
    assert_eq!(legacy.segments.len(), 1);
    assert_eq!(
        legacy.segments[0].kind,
        ProviderVisibleToolSegmentKind::InitialFullDefinition
    );
    assert_eq!(
        legacy.segments[0].serialized,
        serde_json::to_string(&tools_to_responses_json(&full)).unwrap()
    );

    let sticky_tools = vec![
        footprint_schema("Read"),
        bamboo_domain::discovery_control_fallback_schema(),
    ];
    let sticky = OpenAIProvider::new("k").with_sticky_tool_loading(true);
    assert_eq!(
        sticky.capability_loading_mode("gpt-4o-mini", None).await,
        CapabilityLoadingMode::StickyFallback
    );
    let sticky_footprint = sticky
        .provider_visible_tool_footprint(&PromptIR::default(), &sticky_tools, "gpt-4o-mini", None)
        .await
        .unwrap();
    assert_eq!(
        sticky_footprint.segments[0].serialized,
        serde_json::to_string(&tools_to_openai_compat_json(&sticky_tools)).unwrap()
    );

    let forced = responses
        .with_tool_search_execution(ResponsesToolSearchExecution::Server)
        .provider_visible_tool_footprint(&PromptIR::default(), &full, "gpt-5.6", Some("Glob"))
        .await
        .unwrap();
    assert_eq!(
        forced.segments[0].kind,
        ProviderVisibleToolSegmentKind::InitialFullDefinition
    );
    assert_eq!(
        forced.segments[0].serialized,
        serde_json::to_string(&tools_to_responses_json(&full)).unwrap()
    );
}

#[tokio::test]
async fn progressive_loading_requires_official_explicit_responses_route_without_forcing() {
    let official =
        || OpenAIProvider::new("k").with_responses_only_models(vec!["gpt-5*".to_string()]);
    assert_eq!(
        official().capability_loading_mode("gpt-5.6", None).await,
        CapabilityLoadingMode::StickyFallback,
        "progressive loading requires explicit execution opt-in"
    );
    let client = official().with_tool_search_execution(ResponsesToolSearchExecution::Client);
    assert_eq!(
        client.capability_loading_mode("gpt-5.6", None).await,
        CapabilityLoadingMode::Progressive
    );
    assert_eq!(
        client
            .capability_loading_mode("gpt-5.6", Some("load_skill"))
            .await,
        CapabilityLoadingMode::LegacyFullCatalog
    );
    assert_eq!(
        client.capability_loading_mode("gpt-4o-mini", None).await,
        CapabilityLoadingMode::StickyFallback
    );
    let server = official().with_tool_search_execution(ResponsesToolSearchExecution::Server);
    assert_eq!(
        server.capability_loading_mode("gpt-5.6", None).await,
        CapabilityLoadingMode::Progressive
    );

    let custom = OpenAIProvider::new("k")
        .with_base_url("https://proxy.example/v1")
        .with_responses_only_models(vec!["gpt-5*".to_string()])
        .with_tool_search_execution(ResponsesToolSearchExecution::Client);
    assert_eq!(
        custom.capability_loading_mode("gpt-5.6", None).await,
        CapabilityLoadingMode::StickyFallback
    );
}

#[tokio::test]
async fn unnamed_required_choice_retains_native_responses_tool_search() {
    let overrides: bamboo_config::RequestOverridesConfig = serde_json::from_value(json!({
        "endpoints":{"responses":{"body_patch":[{"path":"tool_choice","value":"required"}]}}
    }))
    .unwrap();
    for execution in [
        ResponsesToolSearchExecution::Client,
        ResponsesToolSearchExecution::Server,
    ] {
        let provider = OpenAIProvider::new("fixture")
            .with_responses_only_models(vec!["gpt-5*".into()])
            .with_tool_search_execution(execution)
            .with_request_overrides(Some(overrides.clone()));
        assert_eq!(
            provider.capability_loading_mode("gpt-5.6", None).await,
            CapabilityLoadingMode::Progressive
        );
    }
}

#[tokio::test]
async fn compatibility_routes_default_to_on_demand_and_native_responses_search_wins() {
    let unset = OpenAIProvider::new("k");
    assert_eq!(
        unset.capability_loading_mode("gpt-4o-mini", None).await,
        CapabilityLoadingMode::StickyFallback
    );
    let disabled = unset.with_sticky_tool_loading(false);
    assert_eq!(
        disabled.capability_loading_mode("gpt-4o-mini", None).await,
        CapabilityLoadingMode::StickyFallback
    );

    let sticky = disabled.with_sticky_tool_loading(true);
    assert_eq!(
        sticky.capability_loading_mode("gpt-4o-mini", None).await,
        CapabilityLoadingMode::StickyFallback
    );
    assert_eq!(
        sticky
            .capability_loading_mode("gpt-4o-mini", Some("load_skill"))
            .await,
        CapabilityLoadingMode::LegacyFullCatalog
    );

    let responses_without_native = sticky.with_responses_only_models(vec!["gpt-5*".to_string()]);
    assert_eq!(
        responses_without_native
            .capability_loading_mode("gpt-5.6", None)
            .await,
        CapabilityLoadingMode::StickyFallback,
        "sticky fallback must not replace native Responses search"
    );
    let native =
        responses_without_native.with_tool_search_execution(ResponsesToolSearchExecution::Client);
    assert_eq!(
        native.capability_loading_mode("gpt-5.6", None).await,
        CapabilityLoadingMode::Progressive
    );
}

#[tokio::test]
async fn sticky_loading_preserves_effective_chat_tool_choice_overrides() {
    let named_choice = json!({"type": "function", "function": {"name": "Glob"}});
    let allowed_choice = json!({
        "type": "allowed_tools",
        "allowed_tools": {"mode": "auto", "tools": [named_choice]}
    });
    let overrides = serde_json::from_value(json!({
        "rules": [
            {
                "model_pattern": "fixture-*",
                "endpoint": "chat_completions",
                "scope": {"body_patch": [{"path": "tool_choice", "value": named_choice}]}
            },
            {
                "model_pattern": "fixture-auto",
                "endpoint": "chat_completions",
                "scope": {"body_patch": [{"path": "/tool_choice", "value": "auto"}]}
            },
            {
                "model_pattern": "fixture-allowed",
                "endpoint": "chat_completions",
                "scope": {"body_patch": [{"path": "tool_choice", "value": allowed_choice}]}
            },
            {
                "model_pattern": "responses-override-only",
                "endpoint": "responses",
                "scope": {"body_patch": [{"path": "tool_choice", "value": named_choice}]}
            }
        ]
    }))
    .unwrap();
    let provider = OpenAIProvider::new("fixture").with_request_overrides(Some(overrides));

    for (model, expected) in [
        ("fixture-forced", CapabilityLoadingMode::LegacyFullCatalog),
        ("fixture-allowed", CapabilityLoadingMode::LegacyFullCatalog),
        ("fixture-auto", CapabilityLoadingMode::StickyFallback),
        (
            "responses-override-only",
            CapabilityLoadingMode::StickyFallback,
        ),
    ] {
        assert_eq!(
            provider.capability_loading_mode(model, None).await,
            expected,
            "model={model}"
        );
    }
}

#[test]
fn client_or_server_tool_search_must_be_explicitly_configured() {
    let unset = OpenAIProvider::new("k");
    assert_eq!(unset.tool_search_execution, None);
    let client = unset.with_tool_search_execution(ResponsesToolSearchExecution::Client);
    assert_eq!(
        client.tool_search_execution,
        Some(ResponsesToolSearchExecution::Client)
    );
    let server = client.with_tool_search_execution(ResponsesToolSearchExecution::Server);
    assert_eq!(
        server.tool_search_execution,
        Some(ResponsesToolSearchExecution::Server)
    );
}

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

// ===== /responses previous_response_not_found fallback (wiremock) =====

use futures::StreamExt;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const PREVIOUS_RESPONSE_NOT_FOUND_BODY: &str = r#"{"error":{"message":"Previous response with id 'resp_stale' not found.","type":"invalid_request_error","param":"previous_response_id","code":"previous_response_not_found"}}"#;

const RESPONSES_SSE_OK: &str = "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_new\"}}\n\n";
const CHAT_SSE_OK: &str =
    "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n";
const SESSION_CACHE_KEY: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

async fn explicit_wire_fixture_provider(
    base_url: String,
    mode: Option<&str>,
    patterns: Vec<&str>,
) -> std::sync::Arc<dyn LLMProvider> {
    let mut instance = json!({
        "provider_type": "openai",
        "base_url": base_url,
        "api_key": "local-fixture",
        "responses_only_models": patterns,
    });
    if let Some(mode) = mode {
        instance["openai_wire_protocol"] = json!(mode);
    }
    crate::provider_factory::create_provider_from_instance(
        &bamboo_config::Config::default(),
        &serde_json::from_value(instance).unwrap(),
        std::env::temp_dir(),
    )
    .await
    .unwrap()
}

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

fn require_load_skill_options() -> LLMRequestOptions {
    LLMRequestOptions {
        required_tool: Some("load_skill".to_string()),
        parallel_tool_calls: Some(false),
        reasoning_effort: Some(bamboo_domain::ReasoningEffort::High),
        ..Default::default()
    }
}

/// Emulates the real OpenAI contract: a request chaining a stale (or never
/// stored) `previous_response_id` fails with 400
/// `previous_response_not_found`; a request without it streams normally.
struct PreviousResponseNotFoundResponder;

impl Respond for PreviousResponseNotFoundResponder {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let body: serde_json::Value =
            serde_json::from_slice(&request.body).expect("JSON request body");
        if body.get("previous_response_id").is_some() {
            ResponseTemplate::new(400).set_body_string(PREVIOUS_RESPONSE_NOT_FOUND_BODY)
        } else {
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(RESPONSES_SSE_OK)
        }
    }
}

fn responses_provider(server: &MockServer) -> OpenAIProvider {
    OpenAIProvider::new("test-key")
        .with_base_url(server.uri())
        .with_responses_only_models(vec!["gpt-5*".to_string()])
}

fn planned_agent_loop_options() -> LLMRequestOptions {
    LLMRequestOptions {
        session_id: Some("raw-session-must-not-reach-wire".to_string()),
        request_purpose: Some("agent_loop".to_string()),
        responses: Some(ResponsesRequestOptions {
            prompt_cache_key: Some(SESSION_CACHE_KEY.to_string()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn prompt_cache_key_override(patch: BodyPatch) -> RequestOverridesConfig {
    RequestOverridesConfig {
        common: RequestScopeOverride {
            headers: Default::default(),
            body_patch: vec![patch],
        },
        endpoints: Default::default(),
        rules: Vec::new(),
    }
}

#[tokio::test]
async fn agent_loop_cache_affinity_key_reaches_actual_responses_body_without_session_id() {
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
    let options = planned_agent_loop_options();
    let _stream = provider
        .chat_stream_with_options(
            &[Message::user("hello")],
            &[],
            None,
            "gpt-5.6-sol",
            Some(&options),
        )
        .await
        .expect("agent-loop Responses request");

    let requests = server.received_requests().await.expect("requests recorded");
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["prompt_cache_key"], SESSION_CACHE_KEY);
    assert!(!body.to_string().contains("raw-session-must-not-reach-wire"));
}

#[tokio::test]
async fn responses_request_overrides_replace_or_remove_generated_affinity_key() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(RESPONSES_SSE_OK),
        )
        .expect(2)
        .mount(&server)
        .await;

    let replace_provider = responses_provider(&server).with_request_overrides(Some(
        prompt_cache_key_override(BodyPatch {
            path: "prompt_cache_key".to_string(),
            op: BodyPatchOp::Set,
            value: Some(PatchValue::Json(json!("operator-key"))),
        }),
    ));
    let remove_provider = responses_provider(&server).with_request_overrides(Some(
        prompt_cache_key_override(BodyPatch {
            path: "prompt_cache_key".to_string(),
            op: BodyPatchOp::Remove,
            value: None,
        }),
    ));
    let options = planned_agent_loop_options();

    for provider in [&replace_provider, &remove_provider] {
        let _stream = provider
            .chat_stream_with_options(
                &[Message::user("hello")],
                &[],
                None,
                "gpt-5.6-sol",
                Some(&options),
            )
            .await
            .expect("overridden Responses request");
    }

    let requests = server.received_requests().await.expect("requests recorded");
    let replaced: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    let removed: serde_json::Value = serde_json::from_slice(&requests[1].body).unwrap();
    assert_eq!(replaced["prompt_cache_key"], "operator-key");
    assert!(removed.get("prompt_cache_key").is_none());
}

#[tokio::test]
async fn responses_can_disable_generated_explicit_cache_without_dropping_key() {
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

    let provider = responses_provider(&server).with_explicit_prompt_cache(false);
    let mut stable = Message::user("stable prefix");
    stable.id = "stable-message".to_string();
    let options = LLMRequestOptions {
        responses: Some(ResponsesRequestOptions {
            prompt_cache_key: Some("session-cache-key".to_string()),
            ..Default::default()
        }),
        cache: Some(crate::cache::PromptCachePlan {
            breakpoint_message_ids: vec!["stable-message".to_string()],
            ..Default::default()
        }),
        ..Default::default()
    };

    let _stream = provider
        .chat_stream_with_options(&[stable], &[], None, "gpt-5.6-sol", Some(&options))
        .await
        .expect("Responses request without generated explicit cache fields");

    let requests = server.received_requests().await.expect("requests recorded");
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["prompt_cache_key"], "session-cache-key");
    assert!(body.get("prompt_cache_options").is_none());
    assert!(!body.to_string().contains("prompt_cache_breakpoint"));
}

#[tokio::test]
async fn responses_engine_default_preserves_explicit_caller_policy() {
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

    let guide = bamboo_domain::ContextBlock::new(
        ContextBlockType::ToolGuide,
        bamboo_domain::ContextBlockPriority::High,
        bamboo_domain::ContextBlockStability::SessionStable,
        "Tool guide",
        "fixed caller guide",
    )
    .render_runtime_context_message();
    let mut options = planned_agent_loop_options();
    let explicit = json!({"mode": "explicit", "ttl": "12h"});
    options.responses.as_mut().unwrap().prompt_cache_options = Some(explicit.clone());
    let cache = crate::cache::PromptCachePlan {
        breakpoint_message_ids: vec![guide.id.clone()],
        ..Default::default()
    };
    options.cache = Some(cache.clone());
    let ir = PromptIR {
        segments: vec![crate::prompt_ir::Segment::new(
            SegmentRole::StablePrefix,
            vec![guide],
        )],
        cache,
        ..Default::default()
    };
    let _stream = responses_provider(&server)
        .chat_stream_ir(&ir, &[], None, "gpt-5.6-sol", Some(&options))
        .await
        .unwrap();

    let requests = server.received_requests().await.unwrap();
    let body: Value = requests[0].body_json().unwrap();
    assert_eq!(body["prompt_cache_options"], explicit);
    assert_eq!(
        body["input"][0]["content"][0]["prompt_cache_breakpoint"]["mode"],
        "explicit",
    );
}

#[tokio::test]
async fn responses_direct_multi_marker_caller_keeps_explicit_default() {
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

    let messages = (1..=4)
        .map(|index| Message::user(format!("fixed caller breakpoint {index}")))
        .collect::<Vec<_>>();
    let mut options = planned_agent_loop_options();
    options.cache = Some(crate::cache::PromptCachePlan {
        breakpoint_message_ids: messages.iter().map(|message| message.id.clone()).collect(),
        ..Default::default()
    });
    let _stream = responses_provider(&server)
        .chat_stream_with_options(&messages, &[], None, "gpt-5.6-sol", Some(&options))
        .await
        .unwrap();

    let requests = server.received_requests().await.unwrap();
    let body: Value = requests[0].body_json().unwrap();
    let markers = body["input"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["content"].as_array())
        .flatten()
        .filter(|part| part["prompt_cache_breakpoint"]["mode"] == "explicit")
        .count();
    assert_eq!(markers, 4);
    assert_eq!(body["prompt_cache_options"]["mode"], "explicit");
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

fn options_with_previous_response_id(id: Option<&str>) -> LLMRequestOptions {
    LLMRequestOptions {
        responses: Some(ResponsesRequestOptions {
            previous_response_id: id.map(str::to_string),
            store: Some(false),
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn collect_tokens(mut stream: LLMStream) -> String {
    let mut text = String::new();
    while let Some(chunk) = stream.next().await {
        match chunk.expect("stream chunk") {
            LLMChunk::Token(token) => text.push_str(&token),
            LLMChunk::Done => break,
            _ => {}
        }
    }
    text
}

#[tokio::test]
async fn responses_retries_without_previous_response_id_on_not_found() {
    let (events, _scope) = output_limits::capture();
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(PreviousResponseNotFoundResponder)
        .expect(2)
        .mount(&server)
        .await;

    let provider = responses_provider(&server);
    let mut options = options_with_previous_response_id(Some("resp_stale"));
    options.session_id = Some("resumed-session".to_string());
    options.request_purpose = Some("agent_loop".to_string());
    options
        .responses
        .as_mut()
        .expect("Responses options")
        .prompt_cache_key = Some(SESSION_CACHE_KEY.to_string());
    let stream = provider
        .chat_stream_with_options(
            &[Message::user("hello")],
            &[],
            None,
            "gpt-5.6",
            Some(&options),
        )
        .await
        .expect("fallback retry without previous_response_id must succeed");

    assert_eq!(collect_tokens(stream).await, "hi");

    // First request chained the stale id; the retry dropped it but kept the
    // full input array, so no context was lost.
    let requests = server.received_requests().await.expect("requests recorded");
    output_limits::assert_requests(&events, &requests, None, "omitted");
    assert_eq!(requests.len(), 2);
    let first: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    let second: serde_json::Value = serde_json::from_slice(&requests[1].body).unwrap();
    assert_eq!(first["previous_response_id"], "resp_stale");
    assert!(second.get("previous_response_id").is_none());
    assert_eq!(first["input"], second["input"]);
    assert_eq!(first["prompt_cache_key"], SESSION_CACHE_KEY);
    assert_eq!(second["prompt_cache_key"], SESSION_CACHE_KEY);
    assert!(!first.to_string().contains("resumed-session"));
    assert!(!second.to_string().contains("resumed-session"));
}

#[test]
fn chat_only_guidance_requires_an_explicit_instruction_on_a_pinned_responses_instance() {
    let mut provider = OpenAIProvider::new("fixture");
    let status = reqwest::StatusCode::BAD_REQUEST;
    let hint = "Please use the Chat Completions API.";
    assert!(matches!(
        provider.responses_error(status, hint),
        LLMError::Api(_)
    ));
    provider.wire_protocol = OpenAiWireProtocol::Responses;
    assert!(matches!(
        provider.responses_error(reqwest::StatusCode::TOO_MANY_REQUESTS, hint),
        LLMError::Api(_)
    ));
    for other in [
        "Do not use Chat Completions.",
        "Unsupported parameter from /v1/chat/completions",
        "The parameter requires Chat Completions.",
        r#"{"error":{"message":"Use Chat Completions","param":"tools"}}"#,
        r#"{"error":{"message":"Invalid input","param":"Use Chat Completions"}}"#,
        "This model only supports Chat Completions and Responses.",
    ] {
        assert!(
            matches!(provider.responses_error(status, other), LLMError::Api(message) if message.ends_with(other))
        );
    }
    for directive in [
        hint,
        "Did you mean to use v1/chat/completions?",
        "This model is only supported on the Chat Completions endpoint.",
        r#"{"message":"This model requires the Chat Completions API."}"#,
    ] {
        assert!(matches!(
            provider.responses_error(status, directive),
            LLMError::RequestFailed(_)
        ));
    }
}

#[tokio::test]
async fn responses_pin_explains_chat_only_rejection_without_switching_protocol() {
    for (stale, message) in [
        (false, "Use the /v1/chat/completions endpoint instead."),
        (
            true,
            r#"{"error":{"message":"This model only supports Chat Completions."}}"#,
        ),
    ] {
        let server = MockServer::start().await;
        if stale {
            Mock::given(method("POST"))
                .and(path("/v1/responses"))
                .respond_with(
                    ResponseTemplate::new(404).set_body_string(PREVIOUS_RESPONSE_NOT_FOUND_BODY),
                )
                .up_to_n_times(1)
                .with_priority(1)
                .expect(1)
                .mount(&server)
                .await;
        }
        Mock::given(method("POST"))
            .and(path("/v1/responses"))
            .respond_with(ResponseTemplate::new(400).set_body_string(message))
            .expect(1)
            .mount(&server)
            .await;
        let provider = explicit_wire_fixture_provider(
            format!("{}/v1", server.uri()),
            Some("responses"),
            vec![],
        )
        .await;
        let options = options_with_previous_response_id(stale.then_some("resp_stale"));
        let error = provider
            .chat_stream_with_options(
                &[Message::user("hello")],
                &[],
                None,
                "alias",
                Some(&options),
            )
            .await
            .err()
            .expect("a protocol rejection must surface to the caller");

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1 + usize::from(stale));
        assert!(requests
            .iter()
            .all(|request| request.url.path() == "/v1/responses"));
        assert!(matches!(error, LLMError::RequestFailed(message)
            if message.contains("pinned to responses") && message.contains("chat_completions")));
    }
}

#[tokio::test]
async fn responses_does_not_retry_unrelated_400_errors() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(ResponseTemplate::new(400).set_body_string(
            r#"{"error":{"message":"The model `gpt-x` does not exist","type":"invalid_request_error","param":"model","code":"model_not_found"}}"#,
        ))
        .expect(1)
        .mount(&server)
        .await;

    let provider = responses_provider(&server);
    let options = options_with_previous_response_id(Some("resp_stale"));
    let error = match provider
        .chat_stream_with_options(
            &[Message::user("hello")],
            &[],
            None,
            "gpt-5.2",
            Some(&options),
        )
        .await
    {
        Ok(_) => panic!("unrelated 400 must not trigger the continuation fallback"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("model_not_found"));
}

#[tokio::test]
async fn responses_does_not_retry_not_found_when_no_continuation_was_sent() {
    // A broken upstream that answers `previous_response_not_found` even though
    // no id was sent must NOT put the provider into a retry loop.
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(ResponseTemplate::new(400).set_body_string(PREVIOUS_RESPONSE_NOT_FOUND_BODY))
        .expect(1)
        .mount(&server)
        .await;

    let provider = responses_provider(&server);
    let options = options_with_previous_response_id(None);
    let error = match provider
        .chat_stream_with_options(
            &[Message::user("hello")],
            &[],
            None,
            "gpt-5.2",
            Some(&options),
        )
        .await
    {
        Ok(_) => panic!("no continuation sent → surface the upstream error as-is"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("previous_response_not_found"));
}
