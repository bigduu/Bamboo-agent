use super::super::{transport::remove_legacy_thinking_budget, usage::max_tokens_summary};
use super::*;
use bamboo_domain::DEFAULT_REASONING_EFFORT;
use bamboo_domain::{FunctionSchema, ToolSchema};
use serde_json::json;
use std::sync::atomic::AtomicU64;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

#[test]
fn reports_the_first_limit_and_periodic_cumulative_totals() {
    let stops = AtomicU64::new(0);
    let summaries: Vec<_> = (0..320)
        .filter_map(|_| max_tokens_summary(&stops))
        .collect();
    assert_eq!(
        summaries,
        [1, 32, 64, 96, 128, 160, 192, 224, 256, 288, 320]
    );
}

const THINKING_TOOL_CHOICE_ERROR: &str =
    r#"{"error":{"message":"Thinking mode does not support this tool_choice"}}"#;
const ANTHROPIC_SSE_OK: &str = "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";

#[tokio::test]
async fn messages_default_output_survives_unavailable_catalog_and_respects_the_window() {
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};
    use crate::retry::WorkPhysicalRequest;

    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/models"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/messages"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(ANTHROPIC_SSE_OK, "text/event-stream"),
        )
        .expect(4)
        .mount(&server)
        .await;
    let provider = AnthropicProvider::new("test-key")
        .with_client(reqwest::Client::builder().no_proxy().build().unwrap())
        .with_base_url(server.uri());
    let messages = [Message::user("Reply with OK.")];
    let automatic = CompletionDiagnostics::for_agent_round(None).with_provider_default_output(true);
    let limited = WorkPhysicalRequest::default()
        .scope(scope_completion_diagnostics(
            automatic.clone(),
            provider.chat_stream(&messages, &[], None, "unknown-model"),
        ))
        .await;
    assert!(matches!(limited, Err(error) if error.is_missing_messages_output_limit()));

    for (window, expected) in [
        (None, 65_536_u32),
        (Some(80_000), 65_536),
        (Some(32_768), 32_768),
        (Some(1_536), 1_536),
    ] {
        let diagnostics = CompletionDiagnostics::for_agent_round(None)
            .with_provider_default_output(true)
            .with_model_window_limit(window);
        drop(
            scope_completion_diagnostics(
                diagnostics.clone(),
                provider.chat_stream(&messages, &[], None, "unknown-model"),
            )
            .await
            .unwrap(),
        );
        let request = server.received_requests().await.unwrap().pop().unwrap();
        let body: Value = request.body_json().unwrap();
        assert_eq!(body["max_tokens"], expected);
        assert_eq!(diagnostics.output_limit(), Some(u64::from(expected)));
    }
}

#[tokio::test]
async fn messages_fit_configured_and_reported_output_limits_to_the_window() {
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};

    let events = crate::providers::test_events::Events::new("bamboo_llm::providers::anthropic");
    let _scope = events.listen();
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": [
            {"id":"known-model", "max_tokens":9_000},
            {"id":"unknown-model"}
        ]})))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/messages"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(ANTHROPIC_SSE_OK, "text/event-stream"),
        )
        .expect(5)
        .mount(&server)
        .await;

    let provider = AnthropicProvider::new("test-key").with_base_url(server.uri());
    let messages = [Message::user("Reply with OK.")];
    for window in [None, Some(80_000)] {
        let Err(error) = scope_completion_diagnostics(
            CompletionDiagnostics::default().with_model_window_limit(window),
            provider.chat_stream(&messages, &[], None, "unknown-model"),
        )
        .await
        else {
            panic!("Messages must require a known output cap");
        };
        assert!(error.to_string().contains("Configure max_output_tokens"));
    }

    drop(
        provider
            .chat_stream(&messages, &[], None, "known-model")
            .await
            .unwrap(),
    );
    drop(
        scope_completion_diagnostics(
            CompletionDiagnostics::default().with_model_window_limit(Some(8_000)),
            provider.chat_stream(&messages, &[], None, "known-model"),
        )
        .await
        .unwrap(),
    );
    drop(
        provider
            .with_max_tokens(5_000)
            .chat_stream(&messages, &[], Some(7_000), "unknown-model")
            .await
            .unwrap(),
    );

    let overrides = serde_json::from_value(json!({"common":{"body_patch":[
        {"op":"set","path":"/max_tokens","value":11_000}
    ]}}))
    .unwrap();
    let provider = AnthropicProvider::new("test-key")
        .with_base_url(server.uri())
        .with_request_overrides(Some(overrides));
    drop(
        scope_completion_diagnostics(
            CompletionDiagnostics::default().with_model_window_limit(Some(6_000)),
            provider.chat_stream(&messages, &[], None, "unknown-model"),
        )
        .await
        .unwrap(),
    );

    let lower = serde_json::from_value(json!({"common":{"body_patch":[
        {"op":"set","path":"/max_tokens","value":512}
    ]}}))
    .unwrap();
    drop(
        provider
            .with_request_overrides(Some(lower))
            .chat_stream(&messages, &[], Some(4096), "unknown-model")
            .await
            .unwrap(),
    );

    let requests = server.received_requests().await.unwrap();
    let output_limits = requests
        .iter()
        .filter(|request| request.method.as_str() == "POST")
        .map(|request| {
            let body: Value = request.body_json().unwrap();
            body["max_tokens"].as_u64().unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(output_limits, [9_000, 8_000, 5_000, 6_000, 512]);
    let summaries = events.summaries("Anthropic request model_hash=");
    assert_eq!(summaries.len(), output_limits.len());
    assert!(summaries.last().unwrap()["message"].contains("planned_max_tokens=4096 "));
    for (summary, sent) in summaries.iter().zip(output_limits) {
        assert_eq!(summary["wire_max_tokens"], sent.to_string());
    }
}

#[tokio::test]
async fn messages_preserve_configured_header_values_with_extended_cache_ttl() {
    let server = MockServer::start().await;
    for endpoint in ["/messages", "/proxy/anthropic/v1/messages"] {
        Mock::given(method("POST"))
            .and(path(endpoint))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(ANTHROPIC_SSE_OK),
            )
            .expect(2)
            .mount(&server)
            .await;
    }

    for (provider_type, configured_beta, expected_beta) in [
        (
            "anthropic",
            "feature-one, extended-cache-ttl-2025-04-11, feature-two",
            "feature-one, extended-cache-ttl-2025-04-11, feature-two",
        ),
        (
            "bodhi",
            "feature-one, feature-two",
            "feature-one, feature-two, extended-cache-ttl-2025-04-11",
        ),
    ] {
        let instance = serde_json::from_value(json!({
            "provider_type": provider_type,
            "target_provider": "anthropic",
            "api_key": "fixture-key",
            "base_url": server.uri(),
            "enabled": true,
            "request_overrides": {
                "common": { "headers": { "User-Agent": "Fixture/1.0" } },
                "endpoints": { "messages": { "headers": { "user-agent": "Fixture/2.0" } } },
                "rules": [{
                    "model_pattern": "claude-test",
                    "endpoint": "messages",
                    "scope": { "headers": {
                        "User-Agent": "Fixture/3.0",
                        "Anthropic-Version": "2026-10-21",
                        "anthropic-beta": configured_beta
                    } }
                }]
            }
        }))
        .unwrap();
        let mut config = bamboo_config::Config::default();
        config.keyword_masking = serde_json::from_value(json!({"presets_v2":{
            "actions":{"username":"mask"},"accounts":["1h"]
        }}))
        .unwrap();
        let provider = crate::provider_factory::create_provider_from_instance(
            &config,
            &instance,
            std::env::temp_dir(),
        )
        .await
        .unwrap();
        let _stream = provider
            .chat_stream_with_options(
                &[Message::user("hello 1h")],
                &[load_skill_tool()],
                Some(64),
                "claude-test",
                Some(&LLMRequestOptions {
                    cache: Some(PromptCachePlan {
                        cache_tools: true,
                        ttl: CacheTtl::Extended,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();

        let _stream = provider
            .chat_stream(&[Message::user("hello")], &[], Some(64), "other-model")
            .await
            .unwrap();
        let requests = server.received_requests().await.unwrap();
        let [configured, other_model] = &requests[requests.len() - 2..] else {
            unreachable!("each provider sends two requests");
        };
        assert_eq!(configured.headers["user-agent"], "Fixture/3.0");
        assert_eq!(configured.headers["anthropic-version"], "2026-10-21");
        assert_eq!(configured.headers["anthropic-beta"], expected_beta);
        assert_eq!(other_model.headers["user-agent"], "Fixture/2.0");
        assert_eq!(other_model.headers["anthropic-version"], "2023-06-01");
        assert!(!other_model.headers.contains_key("anthropic-beta"));
        let body: Value = serde_json::from_slice(&configured.body).unwrap();
        assert_eq!(body["tools"][0]["cache_control"]["ttl"], "1h");
        assert!(body["messages"].to_string().contains("[USER_"));
        match provider_type {
            "anthropic" => {
                assert_eq!(configured.headers["x-api-key"], "fixture-key");
                assert!(!configured.headers.contains_key("authorization"));
            }
            _ => {
                assert_eq!(configured.headers["authorization"], "Bearer fixture-key");
                assert!(!configured.headers.contains_key("x-api-key"));
            }
        }
    }
}

struct ThinkingToolChoiceResponder;

impl Respond for ThinkingToolChoiceResponder {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let body: Value = serde_json::from_slice(&request.body).expect("JSON request body");
        if body["tool_choice"]["type"] == "tool" {
            ResponseTemplate::new(400).set_body_string(THINKING_TOOL_CHOICE_ERROR)
        } else {
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(ANTHROPIC_SSE_OK)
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
async fn direct_and_bodhi_anthropic_requests_accept_composed_tool_schemas() {
    let server = MockServer::start().await;
    for endpoint in ["/messages", "/proxy/anthropic/v1/messages"] {
        Mock::given(method("POST"))
            .and(path(endpoint))
            .respond_with(|request: &Request| {
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                let schema = &body["tools"][0]["input_schema"];
                if ["oneOf", "anyOf", "allOf"]
                    .iter()
                    .any(|keyword| schema.get(keyword).is_some())
                {
                    return ResponseTemplate::new(400).set_body_json(json!({
                        "error": {
                            "type": "invalid_request_error",
                            "message": "tools.0.custom.input_schema: input_schema does not support oneOf, allOf, or anyOf at the top level"
                        }
                    }));
                }
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(ANTHROPIC_SSE_OK)
            })
            .expect(1)
            .mount(&server)
            .await;
    }
    let parameters = json!({
        "type": "object",
        "oneOf": [
            {
                "properties": {"location": {"type": "string"}},
                "required": ["location"]
            },
            {
                "properties": {"zip_code": {"type": "string"}},
                "required": ["zip_code"]
            }
        ],
        "allOf": [{
            "properties": {"units": {"type": "string", "enum": ["metric", "imperial"]}},
            "required": ["units"]
        }]
    });
    let tools = [ToolSchema {
        schema_type: "function".into(),
        function: FunctionSchema {
            name: "mcp__example__get_weather".into(),
            description: "Read the weather by location or zip code.".into(),
            parameters: parameters.clone(),
        },
    }];
    let messages = [Message::user("Check the weather")];
    let direct = AnthropicProvider::new("test-key").with_base_url(server.uri());
    let proxy = crate::providers::bodhi::BodhiProvider::new("test-key")
        .with_base_url(server.uri())
        .with_target_provider("anthropic");
    for provider in [&direct as &dyn LLMProvider, &proxy] {
        let _stream = provider
            .chat_stream(&messages, &tools, Some(64), "claude-opus-5-5")
            .await
            .expect("the endpoint accepts the compatible schema");
    }

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    for request in requests {
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        let tool = &body["tools"][0];
        assert_eq!(tool["name"], "mcp__example__get_weather");
        assert_eq!(
            tool["input_schema"],
            json!({
                "type": "object",
                "properties": {
                    "location": {"type": "string"},
                    "zip_code": {"type": "string"},
                    "units": {"type": "string", "enum": ["metric", "imperial"]}
                },
                "required": ["units"]
            })
        );
    }
    assert_eq!(tools[0].function.parameters, parameters);
}

#[tokio::test]
async fn progressive_loading_requires_official_endpoint_supported_model_and_no_required_tool() {
    let provider = AnthropicProvider::new("test-key");
    for model in [
        "claude-fable-5",
        "claude-mythos-5-20260830",
        "claude-opus-5",
        "claude-opus-4-8-20260830",
        "claude-opus-4-7",
        "claude-opus-4-6",
        "claude-opus-4-5",
        "claude-sonnet-4-6",
        "claude-sonnet-4-5-20250929",
        "claude-haiku-4-5",
    ] {
        assert_eq!(
            provider.capability_loading_mode(model, None).await,
            CapabilityLoadingMode::Progressive,
            "{model}"
        );
    }
    for model in [
        "claude-opus-4-1",
        "claude-sonnet-4-0",
        "claude-sonnet-4-50",
        "unknown-model",
    ] {
        assert_eq!(
            provider.capability_loading_mode(model, None).await,
            CapabilityLoadingMode::StickyFallback,
            "{model}"
        );
    }
    assert_eq!(
        provider
            .capability_loading_mode("claude-sonnet-4-6", Some("load_skill"))
            .await,
        CapabilityLoadingMode::LegacyFullCatalog
    );
    assert_eq!(
        AnthropicProvider::new("test-key")
            .with_base_url("https://compatible.example/v1")
            .capability_loading_mode("claude-sonnet-4-6", None)
            .await,
        CapabilityLoadingMode::StickyFallback
    );
}

#[tokio::test]
async fn any_tool_choice_retains_native_messages_tool_search() {
    let overrides = serde_json::from_value(json!({
        "endpoints":{"messages":{"body_patch":[
            {"path":"tool_choice","value":{"type":"any"}}
        ]}}
    }))
    .unwrap();
    let provider = AnthropicProvider::new("fixture").with_request_overrides(Some(overrides));
    assert_eq!(
        provider
            .capability_loading_mode("claude-sonnet-4-6", None)
            .await,
        CapabilityLoadingMode::Progressive
    );
}

#[tokio::test]
async fn provider_selected_mode_controls_deferred_catalog_shape() {
    let provider = AnthropicProvider::new("test-key");
    let tools = vec![
        ToolSchema {
            schema_type: "function".to_string(),
            function: FunctionSchema {
                name: "Read".to_string(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            },
        },
        load_skill_tool(),
    ];
    let render = |mode| {
        super::MessagesPrompt {
            mode,
            ..super::MessagesPrompt::new(&[Message::user("inspect")], &tools)
        }
        .body("claude-sonnet-4-6", 4096, true, None)
    };

    let progressive = render(
        provider
            .capability_loading_mode("claude-sonnet-4-6", None)
            .await,
    );
    assert_eq!(progressive["tools"].as_array().unwrap().len(), 3);
    assert_eq!(progressive["tools"][0]["name"], "Read");
    assert_eq!(progressive["tools"][1]["defer_loading"], true);
    assert_eq!(progressive["tools"][2]["type"], ANTHROPIC_TOOL_SEARCH_TYPE);

    for mode in [
        provider
            .capability_loading_mode("claude-opus-4-1", None)
            .await,
        provider
            .capability_loading_mode("claude-sonnet-4-6", Some("load_skill"))
            .await,
        AnthropicProvider::new("test-key")
            .with_base_url("https://compatible.example/v1")
            .capability_loading_mode("claude-sonnet-4-6", None)
            .await,
    ] {
        let legacy = render(mode);
        assert_eq!(legacy["tools"].as_array().unwrap().len(), 2);
        assert!(legacy.to_string().find("defer_loading").is_none());
        assert!(legacy
            .to_string()
            .find(ANTHROPIC_TOOL_SEARCH_TYPE)
            .is_none());
    }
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
async fn deepseek_messages_agent_requests_send_explicit_reasoning() {
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};

    let model = "dashscope.deepseek-v4.1-flash-1017";
    let cases = [
        (true, model, None, None, Some("adaptive"), Some("medium")),
        (
            true,
            model,
            None,
            Some(ReasoningEffort::High),
            Some("adaptive"),
            Some("high"),
        ),
        (
            true,
            model,
            Some(ReasoningEffort::Low),
            Some(ReasoningEffort::High),
            Some("adaptive"),
            Some("low"),
        ),
        (
            true,
            model,
            Some(ReasoningEffort::Disabled),
            Some(ReasoningEffort::High),
            Some("disabled"),
            None,
        ),
        (false, model, None, None, None, None),
        (true, "other-compatible-model", None, None, None, None),
        (
            true,
            "router.deepseek-v4-pro.claude-sonnet-4-6",
            None,
            None,
            None,
            None,
        ),
    ];
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/messages"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(ANTHROPIC_SSE_OK),
        )
        .expect(cases.len() as u64)
        .mount(&server)
        .await;
    for (agent_round, model, request_effort, provider_effort, mode, effort) in cases {
        let provider = AnthropicProvider::new("test-key")
            .with_base_url(server.uri())
            .with_reasoning_effort(provider_effort);
        let diagnostics = if agent_round {
            CompletionDiagnostics::for_agent_round(None)
        } else {
            CompletionDiagnostics::default()
        };
        let options = LLMRequestOptions {
            reasoning_effort: request_effort,
            ..Default::default()
        };
        drop(
            scope_completion_diagnostics(
                diagnostics,
                provider.chat_stream_with_options(
                    &[Message::user("Inspect the fixture.")],
                    &[],
                    Some(4096),
                    model,
                    Some(&options),
                ),
            )
            .await
            .unwrap(),
        );
        let requests = server.received_requests().await.unwrap();
        let body: Value = requests.last().unwrap().body_json().unwrap();
        assert_eq!(body.pointer("/thinking/type").and_then(Value::as_str), mode);
        assert_eq!(
            body.pointer("/output_config/effort")
                .and_then(Value::as_str),
            effort
        );
        assert_eq!(body["max_tokens"], 4096);
    }
}

#[tokio::test]
async fn deepseek_messages_default_respects_modern_effort_and_ignores_retired_budget() {
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/messages"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(ANTHROPIC_SSE_OK),
        )
        .expect(3)
        .mount(&server)
        .await;
    for (patch, mode, effort) in [
        (
            json!({"op":"set","path":"/output_config/effort","value":"none"}),
            None,
            Some("none"),
        ),
        (
            json!({"op":"set","path":"/thinking/budget_tokens","value":16384}),
            Some("adaptive"),
            Some(DEFAULT_REASONING_EFFORT.as_str()),
        ),
        (
            json!({"op":"set","path":"/thinking/type","value":"enabled"}),
            Some("enabled"),
            None,
        ),
    ] {
        let overrides = serde_json::from_value(json!({"common":{"body_patch":[patch]}})).unwrap();
        let provider = AnthropicProvider::new("test-key")
            .with_base_url(server.uri())
            .with_request_overrides(Some(overrides));
        drop(
            scope_completion_diagnostics(
                CompletionDiagnostics::for_agent_round(None),
                provider.chat_stream(
                    &[Message::user("Inspect the fixture.")],
                    &[],
                    Some(4096),
                    "deepseek-flash",
                ),
            )
            .await
            .unwrap(),
        );
        let requests = server.received_requests().await.unwrap();
        let body: Value = requests.last().unwrap().body_json().unwrap();
        assert_eq!(
            body.pointer("/output_config/effort")
                .and_then(Value::as_str),
            effort
        );
        assert_eq!(body.pointer("/thinking/type").and_then(Value::as_str), mode);
        assert!(body.pointer("/thinking/budget_tokens").is_none());
    }
}

#[tokio::test]
async fn messages_never_send_retired_budgets_from_saved_overrides() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/messages"))
        .respond_with(|request: &Request| {
            let body: Value = request.body_json().unwrap();
            if body.get("thinking_budget").is_some()
                || body.pointer("/thinking/budget_tokens").is_some()
            {
                return ResponseTemplate::new(400)
                    .set_body_string("Parameter thinking_budget is not supported.");
            }
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(ANTHROPIC_SSE_OK)
        })
        .expect(4)
        .mount(&server)
        .await;

    for (selected_effort, override_effort, expected_mode, expected_effort) in [
        (
            Some(ReasoningEffort::Max),
            None,
            Some("adaptive"),
            Some("max"),
        ),
        (None, None, None, None),
        (
            Some(ReasoningEffort::Disabled),
            None,
            Some("disabled"),
            None,
        ),
        (
            Some(ReasoningEffort::Max),
            Some("medium"),
            Some("adaptive"),
            Some("medium"),
        ),
    ] {
        let mut patches = vec![
            json!({"op":"set","path":"/thinking","value":{"type":"enabled","budget_tokens":16384}}),
            json!({"op":"remove","path":"/output_config"}),
            json!({"op":"set","path":"/stop_sequences","value":["done"]}),
        ];
        if let Some(effort) = override_effort {
            patches.push(json!({"op":"set","path":"/output_config/effort","value":effort}));
        }
        let overrides = serde_json::from_value(json!({
            "common":{"body_patch":[{"op":"set","path":"/thinking_budget","value":32768}]},
            "endpoints":{"messages":{"body_patch":patches}}
        }))
        .unwrap();
        let provider = AnthropicProvider::new("test-key")
            .with_base_url(server.uri())
            .with_request_overrides(Some(overrides));
        let options = LLMRequestOptions {
            reasoning_effort: selected_effort,
            ..Default::default()
        };
        drop(
            provider
                .chat_stream_with_options(
                    &[Message::user("Inspect the fixture.")],
                    &[],
                    Some(4096),
                    "custom-route",
                    Some(&options),
                )
                .await
                .unwrap(),
        );
        let requests = server.received_requests().await.unwrap();
        let body: Value = requests.last().unwrap().body_json().unwrap();
        assert!(body.get("thinking_budget").is_none());
        assert!(body.pointer("/thinking/budget_tokens").is_none());
        assert_eq!(
            body.pointer("/thinking/type").and_then(Value::as_str),
            expected_mode
        );
        assert_eq!(
            body.pointer("/output_config/effort")
                .and_then(Value::as_str),
            expected_effort
        );
        assert_eq!(body["max_tokens"], 4096);
        assert_eq!(body["stop_sequences"], json!(["done"]));
    }
}

#[test]
fn retiring_a_budget_keeps_other_output_config_and_thinking_settings() {
    let mut body = json!({
        "thinking": {"type": "adaptive", "display": "summarized"},
        "thinking_budget": 16_384,
        "output_config": {"format": {"type": "json_schema"}}
    });
    remove_legacy_thinking_budget(&mut body, Some(ReasoningEffort::Xhigh));
    assert_eq!(
        body,
        json!({
            "thinking": {"type": "adaptive", "display": "summarized"},
            "output_config": {"format": {"type": "json_schema"}, "effort": "xhigh"}
        })
    );
}

#[tokio::test]
async fn forced_named_tool_returns_error_without_changing_reasoning_or_tool_choice() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/messages"))
        .respond_with(ThinkingToolChoiceResponder)
        .expect(1)
        .mount(&server)
        .await;
    let provider = AnthropicProvider::new("test-key")
        .with_base_url(server.uri())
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
    assert_eq!(body["tool_choice"]["name"], "load_skill");
}

#[tokio::test]
async fn unsigned_tool_turn_keeps_selected_max_without_budget_conversion() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/messages"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(ANTHROPIC_SSE_OK),
        )
        .expect(1)
        .mount(&server)
        .await;
    let provider = AnthropicProvider::new("test-key")
        .with_base_url(server.uri())
        .with_reasoning_effort(Some(ReasoningEffort::Max));

    let _stream = provider
        .chat_stream(
            &unsigned_tool_loop_messages(),
            &[],
            Some(2_048),
            "claude-sonnet-4-5",
        )
        .await
        .expect("selected max must reach the request unchanged");

    let requests = server.received_requests().await.expect("requests recorded");
    assert_eq!(requests.len(), 1);
    let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["thinking"]["type"], "adaptive");
    assert_eq!(body["max_tokens"], 2_048);
    assert_eq!(body["output_config"]["effort"], "max");
}

#[tokio::test]
async fn compat_replay_keeps_max_and_surfaces_upstream_validation_error() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/messages"))
        .respond_with(
            ResponseTemplate::new(400)
                .set_body_json(json!({"error":{"message":"Unsupported effort max"}})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let provider = AnthropicProvider::new("test-key")
        .with_base_url(server.uri())
        .with_reasoning_effort(Some(ReasoningEffort::Max))
        .with_thinking_replay_always(true);
    let result = provider
        .chat_stream(
            &unsigned_tool_loop_messages(),
            &[],
            Some(2048),
            "custom-route",
        )
        .await;
    assert!(
        matches!(result, Err(LLMError::Api(message)) if message.contains("Unsupported effort max"))
    );
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["output_config"]["effort"], "max");
}

#[test]
fn test_new_provider() {
    for key in ["test_api_key", "test_key", "key"] {
        let provider = AnthropicProvider::new(key);
        assert_eq!(provider.core.api_key, key);
        assert_eq!(provider.core.base_url, "https://api.anthropic.com/v1");
        assert_eq!(provider.max_tokens, None);
    }
}

#[test]
fn test_chained_builders() {
    for limit in [2048, 4096] {
        let provider = AnthropicProvider::new("test_key")
            .with_base_url("https://custom.api.com")
            .with_max_tokens(limit);

        assert_eq!(provider.core.api_key, "test_key");
        assert_eq!(provider.core.base_url, "https://custom.api.com");
        assert_eq!(provider.max_tokens, Some(limit));
    }
}

#[test]
fn test_request_headers() {
    let provider = AnthropicProvider::new("test_key");
    let headers = provider
        .build_headers(
            request_overrides::ENDPOINT_MESSAGES,
            Some("claude-test"),
            None,
        )
        .unwrap();

    assert!(headers.contains_key("x-api-key"));
    assert_eq!(
        headers.get("x-api-key").unwrap().to_str().unwrap(),
        "test_key"
    );

    assert!(headers.contains_key("anthropic-version"));
    assert_eq!(
        headers.get("anthropic-version").unwrap().to_str().unwrap(),
        "2023-06-01"
    );

    assert!(headers.contains_key("content-type"));
    assert_eq!(
        headers.get("content-type").unwrap().to_str().unwrap(),
        "application/json"
    );
}

#[test]
fn test_headers_with_invalid_api_key() {
    // Test that headers with non-ASCII characters in API key fail
    let provider = AnthropicProvider::new("test\u{0000}key"); // null byte
    let result = provider.build_headers(request_overrides::ENDPOINT_MESSAGES, None, None);
    assert!(result.is_err());
}

#[test]
fn test_error_response_handling() {
    // Test error event parsing
    let mut state = AnthropicStreamState::default();
    let error_data =
        r#"{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#;

    let result = parse_anthropic_sse_event(&mut state, "error", error_data);
    assert!(result.is_err());

    match result {
        Err(LLMError::Api(msg)) => {
            assert!(msg.contains("Anthropic error event"));
        }
        _ => panic!("Expected LLMError::Api"),
    }
}
