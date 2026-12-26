use std::sync::Arc;

use bamboo_agent_core::tools::{FunctionCall, FunctionSchema, ToolCall, ToolSchema};
use bamboo_agent_core::{Message, Session};
use bamboo_config::RequestOverridesConfig;
use bamboo_domain::{DISCOVERY_CONTROL_FALLBACK_TOOL_NAME, SESSION_COORDINATION_TOOL_NAME};
use bamboo_llm::providers::BodhiProvider;
use bamboo_llm::{AnthropicProvider, GeminiProvider, LLMProvider, OpenAIProvider};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::runtime::config::AgentLoopConfig;

const MODEL: &str = "fixture-model";
const DENIED_SCHEMA_MARKER: &str = "PRIVATE_TOOL_DEFINITION_TEST_MARKER";
const CHILD_GUIDANCE_TITLE: &str = "Child Tool Availability";
const COORDINATION_GUIDANCE_TITLE: &str = "On-demand Session coordination";

fn schema(name: &str) -> ToolSchema {
    ToolSchema {
        schema_type: "function".into(),
        function: FunctionSchema {
            name: name.into(),
            description: if name == "load_skill" {
                DENIED_SCHEMA_MARKER.into()
            } else {
                format!("Use {name}")
            },
            parameters: json!({"type":"object","properties":{},"additionalProperties":false}),
        },
    }
}

fn record_discovery(session: &mut Session, definitions: &[ToolSchema]) {
    let mut assistant = Message::assistant(
        "",
        Some(vec![ToolCall {
            id: "discovery".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: DISCOVERY_CONTROL_FALLBACK_TOOL_NAME.into(),
                arguments: r#"{"query":"files"}"#.into(),
            },
        }]),
    );
    assistant.never_compress = true;
    assistant.metadata = Some(json!({
        "runtime_kind":"sticky_capability_discovery",
        "version":1,
    }));
    session.add_message(assistant);
    let mut result = Message::tool_result_with_status(
        "discovery",
        format!(
            "<loaded_tools>{}</loaded_tools>",
            json!({"tools": definitions})
        ),
        true,
    );
    result.never_compress = true;
    result.metadata = Some(json!({
        "runtime_kind":"sticky_capability_discovery",
        "version":1,
        "canonical_new_names":definitions.iter().map(|tool| &tool.function.name).collect::<Vec<_>>(),
    }));
    session.add_message(result);
}

async fn send(session: &mut Session, provider: &Arc<dyn LLMProvider>, catalog: &[ToolSchema]) {
    assert!(run_round(session, provider, catalog, None).await.is_err());
}

async fn run_round(
    session: &mut Session,
    provider: &Arc<dyn LLMProvider>,
    catalog: &[ToolSchema],
    output_limit_policy: Option<super::RoundRecoveryPolicy<'_>>,
) -> Result<super::RoundLlmExecutionOutput, super::AgentError> {
    run_round_for_model(session, provider, catalog, output_limit_policy, MODEL, None).await
}

async fn run_round_for_model(
    session: &mut Session,
    provider: &Arc<dyn LLMProvider>,
    catalog: &[ToolSchema],
    output_limit_policy: Option<super::RoundRecoveryPolicy<'_>>,
    model: &str,
    provider_type: Option<&str>,
) -> Result<super::RoundLlmExecutionOutput, super::AgentError> {
    let config = AgentLoopConfig {
        model_name: Some(model.into()),
        provider_type: provider_type.map(str::to_owned),
        reasoning_effort: session.reasoning_effort,
        ..Default::default()
    };
    let (events, _receiver) = tokio::sync::mpsc::channel(128);
    let session_id = session.id.clone();
    super::execute_llm_round(
        session,
        &config,
        provider,
        &events,
        &CancellationToken::new(),
        &session_id,
        model,
        catalog,
        None,
        None,
        output_limit_policy,
    )
    .await
}

#[tokio::test]
async fn ultra_bodhi_gemini_sends_supported_reasoning_for_dotted_models() {
    use wiremock::matchers::path;

    let server = MockServer::start().await;
    let provider: Arc<dyn LLMProvider> = Arc::new(
        BodhiProvider::new("fixture-key")
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap())
            .with_target_provider("gemini")
            .with_litellm_wire_types(),
    );

    for model in ["gemini-3.1-pro", "gemini-3.5-flash"] {
        let endpoint = format!("/proxy/gemini/v1beta/models/{model}:streamGenerateContent");
        Mock::given(method("POST"))
            .and(path(endpoint))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                concat!(
                    r#"data: {"candidates":[{"content":{"role":"model","parts":[{"text":"Ready."}]},"finishReason":"STOP"}]}"#,
                    "\n\n",
                ),
                "text/event-stream",
            ))
            .expect(1)
            .mount(&server)
            .await;

        let mut session = Session::new(format!("ultra-{model}"), model);
        session.add_message(Message::user("Check the route."));
        session.set_root_orchestration_only(true).unwrap();
        let round = run_round_for_model(&mut session, &provider, &[], None, model, Some("bodhi"))
            .await
            .unwrap();
        assert_eq!(round.stream_output.content, "Ready.");
    }

    let requests = capture(&server).await;
    assert_eq!(requests.len(), 2);
    for body in requests {
        assert_eq!(
            body["generationConfig"]["thinkingConfig"],
            json!({"thinkingLevel":"high","includeThoughts":true})
        );
    }
}

#[tokio::test]
async fn gemini_replays_signed_parallel_tool_turn_after_session_reload() {
    use bamboo_agent_core::storage::Storage;
    use bamboo_domain::{ProviderFamily, ProviderProtocol};
    use bamboo_storage::SessionStoreV2;

    const GEMINI_MODEL: &str = "gemini-3.5-flash";
    let native_parts = json!([
        {"thought": true, "text": "I need both results."},
        {"functionCall":{"id":"gemini_1","name":"lookup","args":{}},
            "thoughtSignature":"bW9kZWwtb3duZWQtc2lnbmF0dXJl"},
        {"functionCall":{"name":"lookup","args":{}}}
    ]);
    let frames = [
        json!({"candidates":[{"content":{"role":"model","parts":[native_parts[0]]}}]}),
        json!({"candidates":[{"content":{"role":"model","parts":[native_parts[1],native_parts[2]]}}]}),
        json!({"candidates":[{"finishReason":"STOP"}]}),
    ];
    let tool_stream: String = frames
        .iter()
        .map(|frame| format!("data: {frame}\n\n"))
        .collect();
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(move |request: &wiremock::Request| {
            let body: Value = request.body_json().unwrap();
            let replay = body["contents"].as_array().unwrap().iter().any(|content| {
                content["parts"].as_array().unwrap().iter().any(|part| part.get("functionResponse").is_some())
            });
            let stream = if replay {
                "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"Both looked up.\"}]},\"finishReason\":\"STOP\"}]}\n\n"
            } else {
                &tool_stream
            };
            ResponseTemplate::new(200).set_body_raw(stream, "text/event-stream")
        })
        .expect(3)
        .mount(&server)
        .await;
    struct SnapshottingProvider(Arc<dyn LLMProvider>);

    #[async_trait::async_trait]
    impl LLMProvider for SnapshottingProvider {
        fn queued_provider_snapshot(
            &self,
        ) -> bamboo_llm::provider::Result<Option<Arc<dyn LLMProvider>>> {
            bamboo_llm::provider::snapshot_forwarded_provider(Arc::clone(&self.0)).map(Some)
        }

        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> bamboo_llm::provider::Result<bamboo_llm::LLMStream> {
            panic!("signed Gemini replay must dispatch via the selected provider snapshot")
        }
    }

    let provider = |key: &str| -> Arc<dyn LLMProvider> {
        Arc::new(SnapshottingProvider(Arc::new(
            GeminiProvider::new(key)
                .with_base_url(server.uri())
                .with_client(reqwest::Client::builder().no_proxy().build().unwrap())
                .with_litellm_wire_types(),
        )))
    };
    let mut session = Session::new("gemini-replay", GEMINI_MODEL);
    session.add_message(Message::user("Look up both records."));
    let catalog = [schema("lookup")];
    let first = run_round_for_model(
        &mut session,
        &provider("original-key"),
        &catalog,
        None,
        GEMINI_MODEL,
        None,
    )
    .await
    .unwrap()
    .stream_output;
    assert_eq!(first.tool_calls.len(), 2);
    assert_eq!(first.tool_calls[0].id, "gemini_1");
    assert_ne!(first.tool_calls[0].id, first.tool_calls[1].id);
    let assistant = Message::assistant_with_reasoning(
        first.content,
        Some(first.tool_calls.clone()),
        Some(first.reasoning_content),
    );
    let anchor = assistant.id.clone();
    session.add_message(assistant);
    session
        .append_provider_transcript_group(&anchor, None, first.provider_transcript_items)
        .unwrap();
    assert_eq!(
        session.provider_transcript.active_family(),
        Some(ProviderFamily::Gemini)
    );
    assert_eq!(
        session.provider_transcript.active_protocol(),
        Some(ProviderProtocol::GeminiGenerateContentV1Beta)
    );
    for call in first.tool_calls.iter().rev() {
        session.add_message(Message::tool_result(&call.id, "looked up"));
    }
    let data_dir = tempfile::tempdir().unwrap();
    let store = SessionStoreV2::new(data_dir.path().to_path_buf())
        .await
        .unwrap();
    store.save_session(&session).await.unwrap();
    drop(store);
    let restarted = SessionStoreV2::new(data_dir.path().to_path_buf())
        .await
        .unwrap();
    for key in ["original-key", "different-key"] {
        let mut restored = restarted.load_session(&session.id).await.unwrap().unwrap();
        assert_eq!(
            run_round_for_model(
                &mut restored,
                &provider(key),
                &catalog,
                None,
                GEMINI_MODEL,
                None
            )
            .await
            .unwrap()
            .stream_output
            .content,
            "Both looked up."
        );
    }
    let requests = capture(&server).await;
    let parts = |body_index: usize, key: &str| {
        requests[body_index]["contents"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|content| {
                let parts = content["parts"].as_array().unwrap();
                parts
                    .iter()
                    .any(|part| part.get(key).is_some())
                    .then_some(&content["parts"])
            })
            .unwrap()
    };
    assert_eq!(parts(1, "functionCall"), &native_parts);
    let results = parts(1, "functionResponse").as_array().unwrap();
    assert_eq!(results[0]["functionResponse"]["id"], "gemini_1");
    assert!(results[1]["functionResponse"].get("id").is_none());
    assert_ne!(parts(2, "functionCall"), &native_parts);
}

async fn capture(server: &MockServer) -> Vec<Value> {
    server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|request| request.method.as_str() == "POST")
        .map(|request| request.body_json().unwrap())
        .collect()
}

#[tokio::test]
async fn messages_round_continues_after_a_tool_without_catalog_output_limits() {
    use wiremock::matchers::path;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    for prefix in ["", "/proxy/anthropic/v1"] {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("{prefix}/models")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[{"id":MODEL}]})))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(format!("{prefix}/messages")))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                concat!(
                    "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_ok\",\"role\":\"assistant\",\"content\":[]}}\n\n",
                    "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                    "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"OK\"}}\n\n",
                    "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                    "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
                    "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
                ),
                "text/event-stream",
            ))
            .expect(1)
            .mount(&server)
            .await;
        let provider: Arc<dyn LLMProvider> = if prefix.is_empty() {
            Arc::new(
                AnthropicProvider::new("fixture")
                    .with_base_url(server.uri())
                    .with_client(client.clone()),
            )
        } else {
            Arc::new(
                BodhiProvider::new("fixture")
                    .with_base_url(server.uri())
                    .with_client(client.clone())
                    .with_target_provider("anthropic"),
            )
        };
        let mut session = Session::new("messages-tool-followup", MODEL);
        session.add_message(Message::user("Read the file."));
        session.add_message(Message::assistant(
            "",
            Some(vec![ToolCall {
                id: "read_1".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "Read".into(),
                    arguments: "{}".into(),
                },
            }]),
        ));
        session.add_message(Message::tool_result_with_status(
            "read_1",
            "file contents",
            true,
        ));
        let result = run_round(&mut session, &provider, &[schema("Read")], None)
            .await
            .unwrap();
        assert_eq!(result.stream_output.content, "OK");
        let requests = capture(&server).await;
        assert_eq!(requests[0]["max_tokens"], 65_536);
        assert!(requests[0]["messages"].to_string().contains("tool_result"));
    }
}

async fn responses_limit_server(catalog: Value, posts: u64) -> MockServer {
    use wiremock::matchers::path;

    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(catalog))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            concat!(
                "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_ok\",\"delta\":\"OK\"}\n\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_ok\",\"status\":\"completed\"}}\n\n"
            ),
            "text/event-stream",
        ))
        .expect(posts)
        .mount(&server)
        .await;
    server
}

#[tokio::test]
async fn responses_round_omits_guessed_output_limits_and_keeps_reported_limits() {
    let server = responses_limit_server(
        json!({"data": [
            {"id": "unknown"},
            {"id": "window-only"},
            {"id": "reported", "max_context_tokens": 1_048_576, "max_output_tokens": 393_216}
        ]}),
        3,
    )
    .await;
    let provider: Arc<dyn LLMProvider> = Arc::new(
        OpenAIProvider::new("fixture-key")
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap())
            .with_responses_only_models(vec![
                "unknown".into(),
                "window-only".into(),
                "reported".into(),
            ]),
    );
    let directory = tempfile::tempdir().unwrap();
    let (events, _receiver) = tokio::sync::mpsc::channel(128);
    for model in ["unknown", "window-only", "reported"] {
        let config = AgentLoopConfig {
            model_name: Some(model.into()),
            provider_type: Some("openai".into()),
            app_data_dir: Some(directory.path().into()),
            legacy_model_limits: Some(json!([
                {"model_pattern": "window-only", "max_context_tokens": 65_536}
            ])),
            ..Default::default()
        };
        let mut session = Session::new(model, model);
        session.add_message(Message::user("Reply with OK."));
        let result = super::execute_llm_round(
            &mut session,
            &config,
            &provider,
            &events,
            &CancellationToken::new(),
            model,
            model,
            &[],
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(result.stream_output.content, "OK");
    }

    let requests = capture(&server).await;
    assert_eq!(requests.len(), 3);
    assert!(requests[0].get("max_output_tokens").is_none());
    assert!(requests[1].get("max_output_tokens").is_none());
    assert_eq!(requests[2]["max_output_tokens"], 393_216);
}

#[tokio::test]
async fn responses_output_limits_follow_the_selected_route_and_final_request() {
    let directory = tempfile::tempdir().unwrap();
    let model = "shared-alias";
    let (events, _receiver) = tokio::sync::mpsc::channel(128);
    // Each route publishes the same model name. Only the last request has a
    // prompt large enough to reduce the reported limit after tool projection.
    for (route, reported, configured, session_cap, patch, prompt) in [
        ("first", 16_384, None, None, None, 1),
        ("second", 60_000, None, None, None, 1),
        ("configured", 16_384, Some(4_096), None, None, 1),
        ("session", 16_384, Some(4_096), Some(2_048), None, 1),
        ("patched", 16_384, None, None, Some(512), 1),
        ("long", 60_000, None, None, None, 10_000),
    ] {
        let server = responses_limit_server(
            json!({"data":[{
                "id":model,"max_context_tokens":65_536,"max_output_tokens":reported
            }]}),
            1,
        )
        .await;
        let provider: Arc<dyn LLMProvider> = Arc::new(
            OpenAIProvider::new("fixture")
                .with_base_url(server.uri())
                .with_client(reqwest::Client::builder().no_proxy().build().unwrap())
                .with_responses_only_models(vec![model.into()])
                .with_request_overrides(
                    patch.map(|cap| body_override("max_output_tokens", json!(cap))),
                ),
        );
        let config = AgentLoopConfig {
            model_name: Some(model.into()),
            provider_name: Some(route.into()),
            provider_type: Some("openai".into()),
            app_data_dir: Some(directory.path().into()),
            legacy_model_limits: configured.map(|cap| {
                json!([{
                    "model_pattern":model, "max_context_tokens":65_536, "max_output_tokens":cap
                }])
            }),
            ..Default::default()
        };
        let mut session = Session::new(route, model);
        session.token_budget = session_cap
            .map(|cap| bamboo_compression::TokenBudget::new(65_536, cap, Default::default()));
        session.add_message(Message::user(" sample".repeat(prompt)));
        let result = super::execute_llm_round(
            &mut session,
            &config,
            &provider,
            &events,
            &CancellationToken::new(),
            route,
            model,
            &[schema("lookup")],
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(result.stream_output.content, "OK");
        let requests = capture(&server).await;
        let body = &requests[0];
        assert_eq!(body["model"], model);
        let budget = &session.resolved_token_budget.as_ref().unwrap().1;
        let expected = session_cap.or(configured).unwrap_or(reported);
        assert_eq!(budget.output_token_limit(), Some(expected), "{route}");
        let input = session
            .token_usage
            .as_ref()
            .unwrap()
            .context_pressure
            .as_ref()
            .unwrap()
            .estimated_input_tokens;
        let projected = budget.output_limit_for_input(input);
        if prompt > 1 {
            assert!(!body["tools"].as_array().unwrap().is_empty());
            assert!(input >= 10_000);
            assert!((1..reported).contains(&projected));
        } else {
            assert_eq!(projected, expected, "{route}");
        }
        assert_eq!(
            body["max_output_tokens"],
            patch.unwrap_or(projected),
            "{route}"
        );
    }
}

fn tool_names(body: &Value) -> Vec<&str> {
    body["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|entry| {
            if let Some(declarations) = entry["functionDeclarations"].as_array() {
                declarations
                    .iter()
                    .map(|definition| definition["name"].as_str().unwrap())
                    .collect()
            } else {
                vec![entry
                    .get("name")
                    .unwrap_or(&entry["function"]["name"])
                    .as_str()
                    .unwrap()]
            }
        })
        .collect()
}

fn body_override(path: &str, value: Value) -> RequestOverridesConfig {
    serde_json::from_value(json!({"common":{"body_patch":[{"path":path,"value":value}]}})).unwrap()
}

fn coordination_schema() -> ToolSchema {
    let mut coordination = schema(SESSION_COORDINATION_TOOL_NAME);
    coordination.function.parameters = json!({
        "type":"object","properties":{"action":{"type":"string","enum":["list_running","send"]}},
        "required":["action"],"additionalProperties":false,
    });
    coordination
}

fn assert_sticky_root_wire(
    rows: &[Value],
    event: &bamboo_domain::ModelContextEvent,
    expected_policy: &mut Option<String>,
    resumed: bool,
    native: Option<&Value>,
) {
    let stamp = format!("event_id: {}\nprefix_epoch: {}\n", event.id, event.epoch);
    assert!(event.rendered_text.contains(&stamp));
    let policy = event.rendered_text.replacen(&stamp, "", 1);
    let expected = expected_policy.get_or_insert_with(|| policy.clone());
    assert_eq!(expected.as_str(), policy.as_str());

    let users: Vec<_> = rows
        .iter()
        .filter(|row| row["role"] == "user")
        .filter_map(|row| row["content"].as_str())
        .collect();
    let matches = users.iter().filter(|&&text| text == policy.as_str());
    assert_eq!(matches.count(), 1);
    assert!(users.contains(&"Start"));
    assert!(!users.contains(&event.rendered_text.as_str()));
    assert!(rows.iter().all(|row| !matches!(
        row["type"].as_str(),
        Some("tool_search_call" | "tool_search_output")
    )));
    if resumed {
        assert!(users.contains(&"Continue"));
        let assistants: Vec<_> = rows
            .iter()
            .filter(|row| row["role"] == "assistant")
            .collect();
        assert_eq!(assistants.len(), 1);
        let reasoning: Vec<_> = rows
            .iter()
            .filter(|row| row["type"] == "reasoning")
            .collect();
        if let Some(output) = native {
            assert_eq!(reasoning, [&output[0]]);
            assert_eq!(assistants[0], &output[3]);
        } else {
            assert!(reasoning.is_empty());
            assert_eq!(assistants[0]["content"], "Done");
        }
    }
}

#[tokio::test]
async fn selected_root_prefix_on_sticky_openai_wires_preserves_native_replay_boundaries() {
    use bamboo_domain::{CapabilityLoadingMode, ContextBlockType};
    use wiremock::matchers::path;

    let _env_lock = crate::runtime::tests::isolate_prompt_safe_env_cache().await;
    // A completed server search gives the Responses parser an atomic native group.
    // Sticky fallback must replay its answer without reintroducing search tools.
    let output = json!([
        {"type":"reasoning","id":"rs_1","summary":[],"encrypted_content":"fixture"},
        {"type":"tool_search_call","id":"tsc_1","execution":"server","call_id":"search_1",
            "status":"completed","arguments":{"query":"files"}},
        {"type":"tool_search_output","id":"tso_1","execution":"server","call_id":"search_1",
            "status":"completed","tools":[]},
        {"type":"message","id":"msg_1","role":"assistant","status":"completed",
            "content":[{"type":"output_text","text":"Done","annotations":[]}]}
    ]);
    let completed = json!({"type":"response.completed","response":{"output":output}});
    let chat = json!({
        "id":"mock","object":"chat.completion.chunk","created":0,"model":MODEL,
        "choices":[{"index":0,"delta":{"content":"Done"},"finish_reason":"stop"}]
    });
    let mut expected_policy = None;
    for (endpoint, field, stream) in [
        (
            "/chat/completions",
            "messages",
            format!("data: {chat}\n\ndata: [DONE]\n\n"),
        ),
        (
            "/responses",
            "input",
            format!("event: response.completed\ndata: {completed}\n\n"),
        ),
    ] {
        let responses = field == "input";
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(endpoint))
            .respond_with(ResponseTemplate::new(200).set_body_raw(stream, "text/event-stream"))
            .expect(4)
            .mount(&server)
            .await;
        let provider: Arc<dyn LLMProvider> = Arc::new(
            OpenAIProvider::new("fixture")
                .with_base_url(server.uri())
                .with_client(reqwest::Client::builder().no_proxy().build().unwrap())
                .with_responses_only_models(if responses {
                    vec![MODEL.into()]
                } else {
                    vec![]
                }),
        );
        assert_eq!(
            provider.capability_loading_mode(MODEL, None).await,
            CapabilityLoadingMode::StickyFallback
        );
        assert_eq!(provider.native_transcript_protocol(MODEL), None);
        let mut root = Session::new("selected", MODEL);
        root.set_root_orchestration_prompt_enabled(true);
        root.add_message(Message::user("Start"));
        let tools = [schema("Read"), schema("session_loop")];
        let mut events = Vec::new();
        for (step, count) in [2, 2, 1, 2].into_iter().enumerate() {
            let round = run_round_for_model(
                &mut root,
                &provider,
                &tools[..count],
                None,
                MODEL,
                Some("openai"),
            )
            .await
            .unwrap();
            assert!(round.terminal_validation_error.is_none());
            let event = root
                .model_context_state
                .as_ref()
                .unwrap()
                .events
                .iter()
                .find(|event| event.block_type == ContextBlockType::RootOrchestration)
                .unwrap()
                .clone();
            events.push(event);
            if step == 0 {
                let reply = round.stream_output;
                assert_eq!(reply.content, "Done");
                let assistant = Message::assistant(reply.content, None);
                let anchor = assistant.id.clone();
                root.add_message(assistant);
                if responses {
                    assert_eq!(reply.provider_transcript_items.len(), 4);
                    root.append_provider_transcript_group(
                        anchor,
                        None,
                        reply.provider_transcript_items,
                    )
                    .unwrap();
                }
                root.add_message(Message::user("Continue"));
            }
        }
        assert_eq!(events[0], events[1]);
        assert!(events[1].epoch < events[2].epoch && events[2].epoch < events[3].epoch);
        let bodies = capture(&server).await;
        assert_eq!(bodies.len(), 4);
        assert_eq!(bodies[0]["tools"], bodies[3]["tools"]);
        assert_ne!(bodies[1]["tools"], bodies[2]["tools"]);
        for (step, (body, event)) in bodies.iter().zip(&events).enumerate() {
            // The first tool change invalidates native replay. Returning to the
            // original surface must not bring back the former epoch's items.
            assert_sticky_root_wire(
                body[field].as_array().unwrap(),
                event,
                &mut expected_policy,
                step > 0,
                (responses && step == 1).then_some(&output),
            );
        }
    }
}

#[tokio::test]
async fn chat_siblings_share_catalog_guidance_before_their_first_distinct_event() {
    use bamboo_agent_core::tools::Tool;

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(400).set_body_string("fixture request captured"))
        .expect(3)
        .mount(&server)
        .await;
    let provider: Arc<dyn LLMProvider> = Arc::new(
        OpenAIProvider::new("fixture")
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap()),
    );
    let catalog = [
        schema("Read"),
        bamboo_tools::tools::memory::SessionMemoryTool::new().to_schema(),
        coordination_schema(),
    ];
    let send_chat = async |session: &mut Session| {
        assert!(
            run_round_for_model(session, &provider, &catalog, None, MODEL, Some("openai"))
                .await
                .is_err()
        );
    };
    let parent = Session::new("parent", MODEL);
    let child = |id: &str| {
        let mut session = Session::new_child_of(id, &parent, MODEL, "Review");
        session.add_message(Message::user(format!("Review {id}")));
        session
    };
    let mut west = child("west-child");
    send_chat(&mut child("east-child")).await;
    send_chat(&mut west).await;
    record_discovery(&mut west, &catalog[1..]);
    send_chat(&mut west).await;
    let bodies = capture(&server).await;
    assert_eq!(bodies.len(), 3);
    assert_eq!(bodies[0]["tools"], bodies[1]["tools"]);
    assert_eq!(
        tool_names(&bodies[0]),
        ["Read", DISCOVERY_CONTROL_FALLBACK_TOOL_NAME]
    );
    let east = bodies[0]["messages"].as_array().unwrap();
    let west = bodies[1]["messages"].as_array().unwrap();
    let common = east.iter().zip(west).take_while(|(a, b)| a == b).count();
    for (messages, id) in [(east, "east-child"), (west, "west-child")] {
        let identity = messages[common]["content"].as_str().unwrap();
        assert!(identity.contains("context_type: session_identity") && identity.contains(id));
    }
    for title in ["On-demand memory", COORDINATION_GUIDANCE_TITLE] {
        for (i, body) in bodies.iter().enumerate() {
            let messages = body["messages"].as_array().unwrap();
            let mut hits = messages.iter().enumerate().filter(|(_, row)| {
                row["content"]
                    .as_str()
                    .is_some_and(|text| text.contains(title))
            });
            let (index, guide) = hits.next().expect("current guide");
            assert!(hits.next().is_none());
            assert!(index < common);
            assert_eq!(
                guide["content"]
                    .as_str()
                    .unwrap()
                    .contains("discover_capabilities"),
                i < 2
            );
        }
    }
    let loaded = bodies[2]["messages"].as_array().unwrap();
    let call = loaded
        .iter()
        .position(|row| row["role"] == "assistant")
        .unwrap();
    assert_eq!(loaded[call + 1]["role"], "tool");
    assert_eq!(loaded[call + 1]["tool_call_id"], "discovery");
}

#[tokio::test]
async fn running_coordination_guidance_precedes_the_user_without_disclosing_the_schema() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(400).set_body_string("fixture request captured"))
        .expect(3)
        .mount(&server)
        .await;
    let provider: Arc<dyn LLMProvider> = Arc::new(
        OpenAIProvider::new("fixture")
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap()),
    );
    let catalog = [schema("Read"), coordination_schema()];
    let mut session = Session::new("coordination-wire", MODEL);
    const USER_REQUEST: &str = "Check for overlapping implementation before editing.";
    session.add_message(Message::user(USER_REQUEST));

    send(&mut session, &provider, &catalog).await;
    record_discovery(&mut session, &catalog[1..]);
    send(&mut session, &provider, &catalog).await;
    send(&mut session, &provider, &catalog[..1]).await;

    let bodies = capture(&server).await;
    assert_eq!(bodies.len(), 3);
    let first = &bodies[0];
    assert_eq!(
        tool_names(first),
        ["Read", DISCOVERY_CONTROL_FALLBACK_TOOL_NAME]
    );
    assert!(!first["tools"].to_string().contains("list_running"));
    let messages = first["messages"].as_array().unwrap();
    let guide_index = messages
        .iter()
        .position(|message| {
            message["content"]
                .to_string()
                .contains(COORDINATION_GUIDANCE_TITLE)
        })
        .expect("on-demand tool hint in the provider request");
    let user_index = messages
        .iter()
        .position(|message| message["content"].to_string().contains(USER_REQUEST))
        .expect("user request in the provider request");
    assert!(guide_index < user_index);
    assert!(messages[guide_index]["content"]
        .to_string()
        .contains("Call `discover_capabilities` by itself"));
    let text = messages[guide_index]["content"].as_str().unwrap();
    assert!(
        text.len() <= 650,
        "directory guide was {} bytes",
        text.len()
    );
    let lookup = text.find("action=list_running").unwrap();
    let discovery = text.find("Call `discover_capabilities`").unwrap();
    assert!(lookup < discovery, "state the use case before discovery");
    for required in [
        "polling",
        "Keyed handoffs",
        "query=session_coordination",
        "can_send=true",
        "action=list_running",
        "action=send",
        "same operation ID and arguments",
        "Inbox admission only",
        "your own instructions and permissions",
    ] {
        assert!(text.contains(required), "missing {required}");
    }

    assert!(tool_names(&bodies[1]).contains(&SESSION_COORDINATION_TOOL_NAME));
    assert!(bodies[1].to_string().contains("list_running"));
    assert_eq!(tool_names(&bodies[2]), ["Read"]);
    assert!(!bodies[2].to_string().contains(COORDINATION_GUIDANCE_TITLE));
    assert!(!bodies[2].to_string().contains("list_running"));
    assert!(!session
        .messages
        .iter()
        .any(|message| message.content.contains(COORDINATION_GUIDANCE_TITLE)));
}

#[test]
fn directory_guide_does_not_promote_peer_sends_in_plan_mode() {
    use crate::runtime::runner::session_setup::prompt_envelope::build_session_coordination_context_block;
    use bamboo_domain::{CapabilityLoadingMode, PermissionMode};

    let session = Session::new("parent", "model");
    let catalog = [coordination_schema()];
    let discovery = [schema("discover_capabilities")];
    let deferred = build_session_coordination_context_block(
        &session,
        &catalog,
        &discovery,
        CapabilityLoadingMode::StickyFallback,
        PermissionMode::Plan,
    )
    .expect("read-only directory discovery");
    assert!(deferred.content.contains("query=session_coordination"));
    assert!(!deferred.content.contains("action=send"));
    assert!(build_session_coordination_context_block(
        &session,
        &catalog,
        &[],
        CapabilityLoadingMode::StickyFallback,
        PermissionMode::Plan,
    )
    .is_none());
    for mode in [
        CapabilityLoadingMode::Progressive,
        CapabilityLoadingMode::StickyFallback,
    ] {
        let block = build_session_coordination_context_block(
            &session,
            &catalog,
            &catalog,
            mode,
            PermissionMode::Plan,
        )
        .expect("read-only directory access");
        let body = block.content;
        assert!(body.contains("action=list_running") && body.contains("Keyed handoffs"));
        assert!(!body.contains("action=send"));
        assert!(body.contains("your own instructions and permissions"));
        assert_eq!(
            body.contains("native discovery"),
            mode == CapabilityLoadingMode::Progressive
        );
    }
}

#[tokio::test]
async fn native_search_accounts_for_running_coordination_as_deferred() {
    use bamboo_domain::CapabilityLoadingMode;
    use bamboo_llm::providers::common::openai_responses::ResponsesToolSearchExecution;
    use bamboo_llm::{PromptIR, ProviderVisibleToolSegmentKind};

    let openai = |execution| {
        OpenAIProvider::new("fixture")
            .with_responses_only_models(vec![MODEL.into()])
            .with_tool_search_execution(execution)
    };
    let providers: [(Box<dyn LLMProvider>, &str); 3] = [
        (
            Box::new(openai(ResponsesToolSearchExecution::Client)),
            MODEL,
        ),
        (
            Box::new(openai(ResponsesToolSearchExecution::Server)),
            MODEL,
        ),
        (
            Box::new(AnthropicProvider::new("fixture")),
            "claude-sonnet-4-6",
        ),
    ];
    let catalog = [schema("Read"), coordination_schema()];
    for ((provider, model), client) in providers.into_iter().zip([true, false, false]) {
        assert_eq!(provider.uses_client_tool_search().await, client);
        let mode = provider.capability_loading_mode(model, None).await;
        assert_eq!(mode, CapabilityLoadingMode::Progressive);
        let footprint = provider
            .provider_visible_tool_footprint(&PromptIR::default(), &catalog, model, None)
            .await
            .unwrap();
        let initial = footprint
            .segments
            .iter()
            .find(|segment| segment.kind == ProviderVisibleToolSegmentKind::InitialFullDefinition)
            .unwrap();
        assert!(initial.serialized.contains("Read"));
        assert!(!initial.serialized.contains(SESSION_COORDINATION_TOOL_NAME));
        assert!(footprint
            .segments
            .iter()
            .any(|segment| { segment.kind == ProviderVisibleToolSegmentKind::ProviderLateBound }));
    }
}

#[tokio::test]
async fn roles_use_on_demand_declarations_on_every_compatibility_wire() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(400).set_body_string("fixture request captured"))
        .mount(&server)
        .await;
    for path in ["/models", "/proxy/anthropic/v1/models"] {
        Mock::given(method("GET"))
            .and(wiremock::matchers::path(path))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": [
                {"id": MODEL, "max_tokens": 8_000}
            ]})))
            .mount(&server)
            .await;
    }
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let providers: Vec<Arc<dyn LLMProvider>> = vec![
        Arc::new(
            OpenAIProvider::new("fixture")
                .with_base_url(server.uri())
                .with_client(client.clone())
                .with_sticky_tool_loading(false),
        ),
        Arc::new(
            OpenAIProvider::new("fixture")
                .with_base_url(server.uri())
                .with_client(client.clone())
                .with_responses_only_models(vec![MODEL.into()]),
        ),
        Arc::new(
            AnthropicProvider::new("fixture")
                .with_base_url(server.uri())
                .with_client(client.clone()),
        ),
        Arc::new(
            GeminiProvider::new("fixture")
                .with_base_url(server.uri())
                .with_client(client.clone()),
        ),
        Arc::new(
            BodhiProvider::new("fixture")
                .with_base_url(server.uri())
                .with_client(client.clone()),
        ),
        Arc::new(
            BodhiProvider::new("fixture")
                .with_base_url(server.uri())
                .with_client(client.clone())
                .with_target_provider("anthropic"),
        ),
        Arc::new(
            BodhiProvider::new("fixture")
                .with_base_url(server.uri())
                .with_client(client)
                .with_target_provider("gemini"),
        ),
    ];
    let mut catalog = [
        "Read",
        "Glob",
        "GetFileInfo",
        "load_skill",
        "exec_command",
        "write_stdin",
        "session_message",
    ]
    .map(schema);
    catalog[6].function.parameters = json!({"type":"object", "properties":{
        "action":{"type":"string","enum":["list_targets","send"]}
    }});
    for (index, provider) in providers.iter().enumerate() {
        let mut session = Session::new(&format!("wire-role-{index}"), MODEL);
        session.add_message(Message::user("Find a file"));
        session.set_root_orchestration_only(true).unwrap();
        send(&mut session, provider, &catalog).await;
        record_discovery(
            &mut session,
            &[catalog[1].clone(), catalog[3].clone(), catalog[6].clone()],
        );
        send(&mut session, provider, &catalog).await;

        assert!(!serde_json::to_string(&session)
            .unwrap()
            .contains("Current Session capabilities: "));
        let mut child = Session::new(&format!("wire-child-{index}"), MODEL);
        child.kind = bamboo_domain::SessionKind::Child;
        child.add_message(Message::user("Review the assigned change"));
        send(&mut child, provider, &catalog[..2]).await;
    }
    let bodies = capture(&server).await;
    assert_eq!(bodies.len(), providers.len() * 3);
    for rounds in bodies.as_chunks::<3>().0 {
        assert_eq!(
            tool_names(&rounds[0]),
            [
                "Read",
                "exec_command",
                "write_stdin",
                "discover_capabilities"
            ]
        );
        assert_eq!(
            tool_names(&rounds[1]),
            [
                "Read",
                "Glob",
                "load_skill",
                "exec_command",
                "write_stdin",
                "session_message",
                "discover_capabilities"
            ]
        );
        for (round, expected) in rounds
            .iter()
            .zip(["discoverable", "callable", "unavailable"])
        {
            let wire = round.to_string();
            assert_eq!(wire.matches("Current Session capabilities: ").count(), 1);
            if expected == "unavailable" {
                assert!(!wire.contains("session_message.send"));
                assert!(wire.contains("parent_assignment"));
            } else {
                assert!(
                    wire.contains(&format!(r#"session_message.send\":\"{expected}\""#)),
                    "missing {expected}"
                );
            }
        }
        for round in &rounds[..2] {
            assert!(round
                .to_string()
                .contains("Use exec_command for authorized shell commands"));
        }
        assert_eq!(tool_names(&rounds[2]), ["Read", "discover_capabilities"]);
        assert!(rounds[2].to_string().contains(CHILD_GUIDANCE_TITLE));
        assert!(!rounds[0].to_string().contains(DENIED_SCHEMA_MARKER));
        assert!(rounds[1].to_string().contains(DENIED_SCHEMA_MARKER));
        assert!(!rounds[2].to_string().contains(DENIED_SCHEMA_MARKER));
    }
}

const OLD_SESSION_CONTROL_DESCRIPTION: &str = "An obsolete Session Control schema";
const SESSION_CONTROL_QUERY: &str = r#"{"query":"session_control","limit":1}"#;

struct SupervisorDiscoveryWireRun {
    session: Session,
    requests: Vec<Value>,
    calls: Vec<ToolCall>,
    outcome: crate::runtime::runner::Result<()>,
}

fn wire_tool_call(index: usize, id: &str, name: &str, arguments: &str) -> Value {
    json!({"index":index,"id":id,"type":"function","function":{"name":name,"arguments":arguments}})
}

fn scope_schema() -> ToolSchema {
    let mut control = schema("session_control");
    control.function.parameters = json!({
        "type":"object", "properties":{"action":{"const":"scope"}}, "required":["action"],
        "additionalProperties":false,
    });
    control
}

async fn run_supervisor_discovery_wire(
    max_rounds: u32,
    subsequent_replies: Vec<Value>,
) -> SupervisorDiscoveryWireRun {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    use bamboo_agent_core::storage::Storage;
    use bamboo_agent_core::tools::{ToolError, ToolExecutionContext, ToolExecutor, ToolResult};
    use bamboo_compression::{
        apply_compression_plan, build_message_summary_candidate_plan_with_fixed_tokens,
        finalize_compression_candidate_plan, TokenBudget,
    };
    use bamboo_domain::{
        AgentRuntimeState, CompressionEventKind, CompressionTriggerType, SessionPermissionMode,
        SupervisorReference, DEFAULT_SUPERVISOR_SESSION_ID,
    };
    use wiremock::matchers::path;

    use crate::session_app::approval_replay::framework_fixture::FixtureTools;

    struct RecordingExecutor {
        history: Arc<FixtureTools>,
        catalog: Vec<ToolSchema>,
        calls: Mutex<Vec<ToolCall>>,
        supervisor: SupervisorReference,
    }

    #[async_trait::async_trait]
    impl ToolExecutor for RecordingExecutor {
        async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
            self.calls.lock().unwrap().push(call.clone());
            Ok(ToolResult::text(true, "Fixture tool completed."))
        }

        async fn execute_with_context(
            &self,
            call: &ToolCall,
            ctx: ToolExecutionContext<'_>,
        ) -> Result<ToolResult, ToolError> {
            let observed = ctx
                .to_tool_ctx()
                .executing_supervisor_for(DEFAULT_SUPERVISOR_SESSION_ID)
                .expect("tool must enter with the original Supervisor authority");
            assert_eq!(observed.supervisor_reference(), self.supervisor);
            self.execute(call).await
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            let mut catalog = self.catalog.clone();
            catalog.extend(self.history.list_tools());
            catalog
        }

        fn exact_tool_owner(&self, name: &str) -> Option<&dyn ToolExecutor> {
            self.history.exact_tool_owner(name)
        }
    }

    let mut old_control = scope_schema();
    old_control.function.description = OLD_SESSION_CONTROL_DESCRIPTION.into();
    let monitor = schema("supervisor_log_monitor");

    let data_dir = tempfile::tempdir().unwrap();
    let store = bamboo_storage::SessionStoreV2::new(data_dir.path().to_path_buf())
        .await
        .unwrap();
    let identity = store.get_or_create_default_supervisor(MODEL).await.unwrap();
    let mut session = store
        .load_session(&identity.session_id)
        .await
        .unwrap()
        .unwrap();
    session.model = MODEL.into();
    session.set_root_orchestration_only(true).unwrap();
    session
        .agent_runtime_state
        .get_or_insert_with(AgentRuntimeState::default)
        .set_permission_mode(SessionPermissionMode::Default);
    session.add_message(Message::user("Earlier request"));
    let archived = session.messages.last().unwrap().id.clone();
    record_discovery(
        &mut session,
        &[old_control, monitor.clone(), schema("session_history")],
    );
    session.add_message(Message::assistant("Previous answer.", None));
    session.add_message(Message::user("Keep this request active."));
    let mut budget = TokenBudget::for_model(16_000);
    budget.compression_target_percent = 40;
    budget.working_reserve_tokens = 0;
    let candidate = build_message_summary_candidate_plan_with_fixed_tokens(
        &session,
        MODEL,
        Some(&budget),
        0.20,
        CompressionTriggerType::Auto,
        0,
    )
    .unwrap();
    let plan =
        finalize_compression_candidate_plan(&session, candidate, "Earlier review.".into()).unwrap();
    assert!(apply_compression_plan(&mut session, plan) > 0);
    store.save_session(&session).await.unwrap();
    drop(store);

    let store = Arc::new(
        bamboo_storage::SessionStoreV2::new(data_dir.path().to_path_buf())
            .await
            .unwrap(),
    );
    let mut session = store
        .load_session(&identity.session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        session.supervisor_incarnation_id(),
        Some(identity.incarnation_id)
    );
    assert!(session.root_orchestration_only_enabled());
    assert_eq!(
        session.compression_events.last().unwrap().kind,
        CompressionEventKind::MessageSummary
    );
    assert!(session
        .messages
        .iter()
        .any(|row| row.id == archived && row.compressed));
    assert!(session.messages.iter().any(|row| {
        row.tool_call_id.as_deref() == Some("discovery")
            && !row.compressed
            && row.content.contains(OLD_SESSION_CONTROL_DESCRIPTION)
    }));

    let mixed = json!({"tool_calls":[
        wire_tool_call(0, "mixed-discovery", DISCOVERY_CONTROL_FALLBACK_TOOL_NAME, SESSION_CONTROL_QUERY),
        wire_tool_call(1, "mixed-task", "Task", r#"{"tasks":[]}"#),
    ]});
    let replies = std::iter::once(mixed)
        .chain(subsequent_replies)
        .collect::<Vec<_>>();
    let expected_requests = replies.len() as u64;
    let requests = AtomicUsize::new(0);
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(move |_: &wiremock::Request| {
            let round = requests.fetch_add(1, Ordering::SeqCst);
            let Some(delta) = replies.get(round) else {
                return ResponseTemplate::new(400).set_body_string("unexpected fixture request");
            };
            let finish_reason = if delta.get("tool_calls").is_some() {
                "tool_calls"
            } else {
                "stop"
            };
            let chunk = json!({
                "id":format!("discovery-wire-{round}"), "object":"chat.completion.chunk",
                "choices":[{"index":0,"delta":delta,"finish_reason":finish_reason}]
            });
            ResponseTemplate::new(200).set_body_raw(
                format!("data: {chunk}\n\ndata: [DONE]\n\n"),
                "text/event-stream",
            )
        })
        .expect(expected_requests)
        .mount(&server)
        .await;
    let provider = Arc::new(
        OpenAIProvider::new("fixture")
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap()),
    );
    let mut task = schema("Task");
    task.function.parameters =
        bamboo_agent_core::Tool::parameters_schema(&bamboo_tools::TaskTool::new());
    let executor = Arc::new(RecordingExecutor {
        history: FixtureTools::new(&["session_history"]),
        catalog: vec![scope_schema(), task, monitor],
        calls: Mutex::new(Vec::new()),
        supervisor: SupervisorReference::from(&identity),
    });
    let (events, _receiver) = tokio::sync::mpsc::channel(256);
    let outcome = crate::runtime::runner::run_agent_loop_with_config(
        &mut session,
        "Read the scope and update the checklist.".into(),
        events,
        provider,
        executor.clone(),
        CancellationToken::new(),
        AgentLoopConfig {
            // Keep the saved message-summary boundary for this discovery test.
            context_management: bamboo_config::ContextManagementConfig {
                strategy: bamboo_config::ContextManagementStrategy::MessageSummary,
                ..Default::default()
            },
            storage: Some(store),
            model_name: Some(MODEL.into()),
            provider_type: Some("openai".into()),
            run_budget: bamboo_config::RunBudgetConfig {
                max_rounds: Some(max_rounds),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await;
    let requests = capture(&server).await;
    let calls = std::mem::take(&mut *executor.calls.lock().unwrap());
    SupervisorDiscoveryWireRun {
        session,
        requests,
        calls,
        outcome,
    }
}

fn assert_discovery_correction_request(request: &Value) {
    assert_eq!(tool_names(request), [DISCOVERY_CONTROL_FALLBACK_TOOL_NAME]);
    assert_eq!(request["parallel_tool_calls"], false);
    let wire = request.to_string();
    assert!(wire.contains("This request is for tool discovery only."));
    assert!(!wire.contains("Loaded tool definitions are in the tools for this request."));
    assert!(!wire.contains("Current delegation route observation:"));
}

fn assert_discovery_wire_tool_result(session: &Session, id: &str, success: bool) {
    let mut results = session
        .messages
        .iter()
        .filter(|row| row.tool_call_id.as_deref() == Some(id));
    assert_eq!(
        results.next().and_then(|row| row.tool_success),
        Some(success),
        "missing result: {id}"
    );
    assert!(results.next().is_none(), "duplicate result: {id}");
}

#[tokio::test]
async fn supervisor_rediscovers_history_after_compaction_before_reading_another_session() {
    let read = r#"{"action":"read_messages","session_id":"other"}"#;
    let SupervisorDiscoveryWireRun { session, requests, calls, outcome } = run_supervisor_discovery_wire(8, vec![
        json!({"tool_calls":[wire_tool_call(0, "lookup", DISCOVERY_CONTROL_FALLBACK_TOOL_NAME, SESSION_CONTROL_QUERY)]}),
        json!({"tool_calls":[wire_tool_call(0, "unloaded", "session_history", read)]}),
        json!({"tool_calls":[wire_tool_call(0, "find-history", DISCOVERY_CONTROL_FALLBACK_TOOL_NAME, r#"{"query":"session_history"}"#)]}),
        json!({"tool_calls":[wire_tool_call(0, "read-history", "session_history", read)]}),
        json!({"content":"Read the worker report."}),
    ]).await;
    outcome.unwrap();
    assert_eq!(requests.len(), 6);
    assert!(!tool_names(&requests[2]).contains(&"session_history"));
    let error = requests[3]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["tool_call_id"] == "unloaded")
        .and_then(|message| message["content"].as_str())
        .expect("rejection reaches the next provider request");
    assert!(error.contains("discover_capabilities"), "{error}");
    assert!(error.contains(r#"{"query":"session_history"}"#), "{error}");
    assert!(tool_names(&requests[4]).contains(&"session_history"));
    assert_discovery_wire_tool_result(&session, "unloaded", false);
    assert_discovery_wire_tool_result(&session, "find-history", true);
    assert_discovery_wire_tool_result(&session, "read-history", true);
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].id, "read-history");
}

fn history_read(id: &str) -> Value {
    wire_tool_call(
        0,
        id,
        "session_history",
        r#"{"action":"read_messages","session_id":"other"}"#,
    )
}

fn repeated_history_replies() -> Vec<Value> {
    vec![
        json!({"tool_calls":[wire_tool_call(0,"ctrl",DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,SESSION_CONTROL_QUERY)]}),
        json!({"tool_calls":[history_read("blocked-first")]}),
        json!({"tool_calls":[history_read("blocked-second"),
            wire_tool_call(1,"blocked-sibling","session_history",r#"{"action":"read_messages","session_id":"worker"}"#)]}),
    ]
}

#[tokio::test]
async fn supervisor_repeated_unloaded_rounds_request_only_discovery_then_resume() {
    let mut replies = repeated_history_replies();
    replies.push(json!({"tool_calls":[wire_tool_call(0,"find-history",
        DISCOVERY_CONTROL_FALLBACK_TOOL_NAME, r#"{"query":"session_history"}"#)]}));
    for n in 0..3 {
        replies.push(json!({"tool_calls":[history_read(&format!("read-{n}"))]}));
    }
    replies.push(json!({"content":"Read the reports."}));
    let run = run_supervisor_discovery_wire(12, replies).await;
    run.outcome.unwrap();
    assert_eq!(run.requests.len(), 9);
    assert!(tool_names(&run.requests[3]).contains(&"session_control"));
    assert_discovery_correction_request(&run.requests[4]);
    assert!(run.requests[4]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|message| message["content"]
            .as_str()
            .is_some_and(|text| text.starts_with("Two consecutive rounds")
                && text.contains(r#"{"query":"session_history"}"#))));
    for id in ["blocked-first", "blocked-second", "blocked-sibling"] {
        assert_discovery_wire_tool_result(&run.session, id, false);
    }
    assert_discovery_wire_tool_result(&run.session, "find-history", true);
    assert_eq!(run.calls.len(), 3);
    for n in 0..3 {
        let names = tool_names(&run.requests[5 + n]);
        assert!(names.contains(&"session_control"));
        assert!(names.contains(&"session_history"));
        assert_eq!(run.calls[n].id, format!("read-{n}"));
        assert_discovery_wire_tool_result(&run.session, &run.calls[n].id, true);
    }
}

#[tokio::test]
async fn supervisor_repeated_unloaded_rounds_stop_if_correction_is_ignored() {
    let mut replies = repeated_history_replies();
    replies.push(json!({"tool_calls":[history_read("still-ignored")]}));
    let run = run_supervisor_discovery_wire(10, replies).await;
    assert_discovery_correction_request(&run.requests[4]);
    assert!(
        matches!(run.outcome, Err(super::AgentError::Tool(error)) if error.contains("correction round"))
    );
    assert!(run.calls.is_empty());
    assert_discovery_wire_tool_result(&run.session, "still-ignored", false);
}

#[tokio::test]
async fn supervisor_discovery_must_load_the_repeated_tool() {
    let mut replies = repeated_history_replies();
    replies.push(json!({"tool_calls":[wire_tool_call(0,"wrong-query",
        DISCOVERY_CONTROL_FALLBACK_TOOL_NAME, SESSION_CONTROL_QUERY)]}));
    let run = run_supervisor_discovery_wire(10, replies).await;
    assert_discovery_correction_request(&run.requests[4]);
    assert!(matches!(run.outcome, Err(super::AgentError::Tool(error))
        if error.contains("did not load the requested tool")));
    assert!(run.calls.is_empty());
}

#[tokio::test]
async fn supervisor_mixed_refusals_interrupt_the_unloaded_streak() {
    let mut replies = repeated_history_replies();
    replies.insert(
        2,
        json!({"tool_calls":[history_read("blocked-mixed"),
        wire_tool_call(1, "unavailable", "noop", "{}")]}),
    );
    replies.push(json!({"content":"I could not read the report."}));
    let run = run_supervisor_discovery_wire(10, replies).await;
    run.outcome.unwrap();
    for request in &run.requests[2..] {
        assert!(tool_names(request).contains(&"session_control"));
    }
    assert!(run.calls.is_empty());
    assert_discovery_wire_tool_result(&run.session, "unavailable", false);
}

#[tokio::test]
async fn supervisor_round_limit_overrides_repeated_unloaded_correction() {
    let mut replies = repeated_history_replies();
    replies.push(json!({"content":"Stopped before loading history."}));
    let run = run_supervisor_discovery_wire(4, replies).await;
    run.outcome.unwrap();
    assert!(tool_names(&run.requests[4]).is_empty());
    assert!(!run.requests[4].to_string().contains("discovery only"));
    assert!(run.calls.is_empty());
}

#[tokio::test]
async fn supervisor_resumes_live_session_control_and_recovers_parallel_discovery_on_wire() {
    let SupervisorDiscoveryWireRun { session, requests, calls, outcome } = run_supervisor_discovery_wire(6, vec![
        json!({"tool_calls":[
            wire_tool_call(0, "lookup", DISCOVERY_CONTROL_FALLBACK_TOOL_NAME, SESSION_CONTROL_QUERY),
        ]}),
        json!({"tool_calls":[
            wire_tool_call(0, "scope", "session_control", r#"{"action":"scope"}"#),
            wire_tool_call(1, "task", "Task", r#"{"tasks":[{"id":"review","content":"Review the scope","status":"pending"}]}"#),
        ]}),
        json!({"content":"Checked the Session scope and updated the checklist."}),
    ]).await;
    outcome.unwrap();

    assert_eq!(requests.len(), 4);
    assert!(!tool_names(&requests[0]).contains(&"session_control"));
    assert!(tool_names(&requests[0]).contains(&"supervisor_log_monitor"));
    assert!(!requests[0]
        .to_string()
        .contains(OLD_SESSION_CONTROL_DESCRIPTION));
    let old_discovery = requests[0]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["tool_call_id"] == "discovery")
        .and_then(|message| message["content"].as_str())
        .expect("the reopened discovery result is retained on the wire");
    assert!(old_discovery.contains("Call discover_capabilities by itself"));
    assert!(old_discovery.contains(r#""query":"session_control""#));
    assert_eq!(requests[0]["parallel_tool_calls"], true);
    assert_discovery_correction_request(&requests[1]);
    assert_eq!(
        tool_names(&requests[2]),
        [
            "Task",
            "session_control",
            "supervisor_log_monitor",
            DISCOVERY_CONTROL_FALLBACK_TOOL_NAME
        ]
    );
    let current_control = requests[2]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["function"]["name"] == "session_control")
        .unwrap();
    assert_eq!(
        current_control["function"]["parameters"],
        scope_schema().function.parameters
    );
    assert_eq!(requests[2]["parallel_tool_calls"], true);

    for (id, success) in [
        ("mixed-discovery", false),
        ("mixed-task", false),
        ("lookup", true),
        ("scope", true),
        ("task", true),
    ] {
        assert_discovery_wire_tool_result(&session, id, success);
    }
    let plan = session.task_list.as_ref().expect("checklist recorded");
    assert_eq!(plan.items.len(), 1);
    assert_eq!(plan.items[0].id, "review");
    assert_eq!(plan.items[0].status, bamboo_domain::TaskItemStatus::Pending);
    assert_eq!(calls.len(), 2);
    let scope = calls.iter().find(|call| call.id == "scope").unwrap();
    assert_eq!(scope.function.name, "session_control");
    assert_eq!(
        serde_json::from_str::<Value>(&scope.function.arguments).unwrap(),
        json!({"action":"scope"})
    );
    assert!(calls
        .iter()
        .any(|call| call.id == "task" && call.function.name == "Task"));
}

#[tokio::test]
async fn supervisor_discovery_correction_stops_if_wire_returns_other_tools() {
    for mixes_discovery in [false, true] {
        let mut ignored_calls = vec![wire_tool_call(0, "ignored-task", "Task", r#"{"tasks":[]}"#)];
        if mixes_discovery {
            ignored_calls.push(wire_tool_call(
                1,
                "ignored-discovery",
                DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                SESSION_CONTROL_QUERY,
            ));
        }
        let run = run_supervisor_discovery_wire(6, vec![json!({"tool_calls":ignored_calls})]).await;
        assert!(matches!(
            run.outcome,
            Err(super::AgentError::Tool(error)) if error.contains("correction round")
        ));
        assert_eq!(run.requests.len(), 2, "only one correction is allowed");
        assert_discovery_correction_request(&run.requests[1]);
        assert!(
            run.calls.is_empty(),
            "no tool from either batch may execute"
        );
        assert_discovery_wire_tool_result(&run.session, "mixed-task", false);
        assert_discovery_wire_tool_result(&run.session, "ignored-task", false);
        if mixes_discovery {
            assert_discovery_wire_tool_result(&run.session, "ignored-discovery", false);
        }
    }
}

#[tokio::test]
async fn supervisor_discovery_correction_does_not_replace_round_limit_summary() {
    let summary = "Stopped at the round limit before checking Session scope.";
    let unexpected = wire_tool_call(0, "summary-tool", "Task", r#"{"tasks":[]}"#);
    let run = run_supervisor_discovery_wire(
        1,
        vec![json!({"content":summary,"tool_calls":[unexpected]})],
    )
    .await;
    run.outcome.unwrap();
    assert_eq!(run.requests.len(), 2);
    let summary_request = &run.requests[1];
    assert!(summary_request
        .to_string()
        .contains("Summarize the progress, verified outputs, and remaining work in text only"));
    assert!(!summary_request
        .to_string()
        .contains("This request is for tool discovery only."));
    assert!(tool_names(summary_request).is_empty());
    assert!(summary_request.get("parallel_tool_calls").is_none());
    assert_eq!(
        run.session
            .metadata
            .get("runtime.completion_reason")
            .map(String::as_str),
        Some("max_rounds_reached")
    );
    assert!(run
        .session
        .messages
        .iter()
        .any(|row| row.content == summary));
    assert!(run.calls.is_empty());
    assert_discovery_wire_tool_result(&run.session, "mixed-task", false);
    assert!(run.session.messages.iter().all(|message| {
        message.tool_call_id.as_deref() != Some("summary-tool")
            && message
                .tool_calls
                .as_ref()
                .is_none_or(|calls| calls.iter().all(|call| call.id != "summary-tool"))
    }));
}

#[tokio::test]
async fn explicit_round_cap_summary_has_no_tools_even_with_a_forced_provider_choice() {
    let summary = "Saved the partial artifact; verification remains.";
    check_round_cap_summary_wire("tool_calls", summary).await;
}

#[tokio::test]
async fn explicit_round_cap_summary_publishes_only_host_fallback_for_truncated_text() {
    let fallback = "The round limit was reached before a complete progress summary was available. \
                    Work completed so far remains available.";
    check_round_cap_summary_wire("length", fallback).await;
}

async fn check_round_cap_summary_wire(summary_finish_reason: &'static str, expected_summary: &str) {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use bamboo_agent_core::tools::{ToolError, ToolExecutor, ToolResult};
    use wiremock::matchers::path;

    struct Writer(std::path::PathBuf);

    #[async_trait::async_trait]
    impl ToolExecutor for Writer {
        async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
            std::fs::write(&self.0, &call.id).unwrap();
            Ok(ToolResult::text(true, "Partial artifact saved."))
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            vec![schema("Write")]
        }
    }

    let summary = "Saved the partial artifact; verification remains.";
    let data = tempfile::tempdir().unwrap();
    let artifact = data.path().join("partial.txt");
    let write_arguments = json!({"file_path":artifact,"content":"fixture"}).to_string();
    let requests = AtomicUsize::new(0);
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(move |_: &wiremock::Request| {
            let round = requests.fetch_add(1, Ordering::SeqCst);
            let delta = match round {
                0 => json!({"tool_calls":[wire_tool_call(0, "work-write", "Write", &write_arguments)]}),
                1 => json!({
                    "content":summary,
                    "tool_calls":[wire_tool_call(0, "over-cap-write", "Write", &write_arguments)],
                }),
                _ => return ResponseTemplate::new(400),
            };
            let finish_reason = if round == 0 {
                "tool_calls"
            } else {
                summary_finish_reason
            };
            let chunk = json!({
                "id":format!("round-cap-{round}"), "object":"chat.completion.chunk",
                "choices":[{"index":0,"delta":delta,"finish_reason":finish_reason}]
            });
            ResponseTemplate::new(200).set_body_raw(
                format!("data: {chunk}\n\ndata: [DONE]\n\n"),
                "text/event-stream",
            )
        })
        .expect(2)
        .mount(&server)
        .await;

    let provider = Arc::new(
        OpenAIProvider::new("fixture")
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap())
            .with_request_overrides(Some(body_override(
                "tool_choice",
                json!({"type":"function","function":{"name":"Write"}}),
            ))),
    );
    let mut session = Session::new("round-cap", MODEL);
    let (events, mut receiver) = tokio::sync::mpsc::channel(128);
    crate::runtime::runner::run_agent_loop_with_config(
        &mut session,
        "Write the artifact and verify it.".into(),
        events,
        provider,
        Arc::new(Writer(artifact.clone())),
        CancellationToken::new(),
        AgentLoopConfig {
            model_name: Some(MODEL.into()),
            provider_type: Some("openai".into()),
            run_budget: bamboo_config::RunBudgetConfig {
                max_rounds: Some(1),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let requests = capture(&server).await;
    assert_eq!(requests.len(), 2);
    assert_eq!(tool_names(&requests[0]), ["Write"]);
    assert_eq!(requests[0]["tool_choice"]["function"]["name"], "Write");
    assert!(tool_names(&requests[1]).is_empty());
    assert!(requests[1].get("tool_choice").is_none());
    assert!(requests[1].to_string().contains("Partial artifact saved."));
    assert_eq!(std::fs::read_to_string(artifact).unwrap(), "work-write");
    assert_eq!(
        session.metadata["runtime.completion_reason"],
        "max_rounds_reached"
    );
    let answer = session.messages.last().unwrap();
    assert_eq!(answer.role, bamboo_domain::Role::Assistant);
    assert_eq!(answer.content, expected_summary);
    assert_eq!(
        answer.metadata.as_ref().unwrap()["round_limit_summary"],
        true
    );
    assert!(answer.tool_calls.is_none());
    let transcript = serde_json::to_string(&session.messages).unwrap();
    assert!(!transcript.contains("over-cap-write"));
    if summary_finish_reason == "length" {
        assert!(!transcript.contains(summary));
        let mut visible_text = String::new();
        while let Ok(event) = receiver.try_recv() {
            if let bamboo_agent_core::AgentEvent::Token { content } = event {
                visible_text.push_str(&content);
            }
        }
        assert!(visible_text.contains(expected_summary));
        assert!(!visible_text.contains(summary));
    }
}

#[tokio::test]
async fn rejected_round_cap_summary_clears_responses_id_before_resume() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let requests = AtomicUsize::new(0);
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(wiremock::matchers::path("/responses"))
        .respond_with(move |_: &wiremock::Request| {
            let round = requests.fetch_add(1, Ordering::SeqCst);
            let frames = match round {
                0 => vec![
                    json!({"type":"response.output_text.delta","item_id":"msg_summary","delta":"Discard this partial summary."}),
                    json!({"type":"response.incomplete","response":{
                        "id":"resp_rejected","status":"incomplete","output":[],
                        "incomplete_details":{"reason":"max_output_tokens"}
                    }}),
                ],
                1 => vec![
                    json!({"type":"response.output_text.delta","item_id":"msg_resumed","delta":"Resumed."}),
                    json!({"type":"response.completed","response":{
                        "id":"resp_resumed","status":"completed","output":[]
                    }}),
                ],
                _ => return ResponseTemplate::new(400),
            };
            let mut body = String::new();
            for event in frames {
                let kind = event["type"].as_str().unwrap();
                body.push_str(&format!("event: {kind}\ndata: {event}\n\n"));
            }
            ResponseTemplate::new(200).set_body_raw(body, "text/event-stream")
        })
        .expect(2)
        .mount(&server)
        .await;
    let provider: Arc<dyn LLMProvider> = Arc::new(
        OpenAIProvider::new("fixture")
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap())
            .with_responses_only_models(vec![MODEL.into()]),
    );
    let mut session = Session::new("round-cap-resume", MODEL);
    session.add_message(Message::user("Prior request"));
    session.add_message(Message::assistant("Work performed before the cap.", None));
    session.add_message(Message::user("Summarize progress"));
    let key = super::stream_execution::SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY;
    session.metadata.insert(key.into(), "resp_old_work".into());

    let catalog = [schema("Read")];
    let summary = run_round(
        &mut session,
        &provider,
        &catalog,
        Some(super::RoundRecoveryPolicy {
            observation_tools: None,
            pending_observation: None,
            acceptance: Default::default(),
            disconnect: None,
            retry: None,
            remaining_run_tokens: None,
            previous_prompt_tokens: 0,
            task_split: None,
            standalone_discovery: false,
            round_cap_summary: true,
            private_delivery_reply: false,
            child_batch_wait: false,
            immediate_update: None,
            desktop: None,
        }),
    )
    .await
    .unwrap();
    assert!(matches!(
        summary.terminal_validation_error,
        Some(super::AgentError::OutputTokenLimit { .. })
    ));
    assert!(!session.metadata.contains_key(key));

    session.add_message(Message::assistant(
        "A complete summary was not available.",
        None,
    ));
    session.add_message(Message::user("Resume from saved work."));
    let resumed = run_round(&mut session, &provider, &catalog, None)
        .await
        .unwrap();
    assert_eq!(resumed.stream_output.content, "Resumed.");
    let bodies = capture(&server).await;
    assert!(bodies
        .iter()
        .all(|body| body.get("previous_response_id").is_none()));
    let resumed_input = bodies[1]["input"].to_string();
    assert!(resumed_input.contains("Work performed before the cap."));
    assert!(resumed_input.contains("Resume from saved work."));
    assert!(!resumed_input.contains("Discard this partial summary."));
}

#[tokio::test]
async fn task_capabilities_preserve_history_and_pending_outcomes_without_chat() {
    for responses in [false, true] {
        check_task_prefix(responses).await;
    }
}

async fn check_task_prefix(responses: bool) {
    use bamboo_domain::{TaskItem, TaskItemStatus, TaskList};

    let (server, provider, chat) = prefix_fixture(responses).await;
    let mut catalog = vec![schema("Task"), chat];
    let mut session = Session::new("task-prefix", MODEL);
    session.add_message(Message::user("First request"));
    for round in 0..6 {
        if (1..=3).contains(&round) {
            let id = format!("plan-{round}");
            session.add_message(Message::assistant(
                "",
                Some(vec![ToolCall {
                    id: id.clone(),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: "Task".into(),
                        arguments: "{}".into(),
                    },
                }]),
            ));
            session.add_message(Message::tool_result_with_status(
                id,
                format!("saved plan {round}"),
                true,
            ));
            let now = chrono::Utc::now();
            session.set_task_list(TaskList {
                session_id: session.id.clone(),
                title: "Checks".into(),
                created_at: now,
                updated_at: now,
                items: (1..=2)
                    .map(|step| TaskItem {
                        id: format!("step-{step}"),
                        description: format!("check {step}"),
                        status: if step < round {
                            TaskItemStatus::Completed
                        } else {
                            TaskItemStatus::Pending
                        },
                        ..Default::default()
                    })
                    .collect(),
            });
            session.set_task_list_version_meta(round.to_string());
        } else if round == 4 {
            session.add_message(Message::assistant("Complete", None));
            session.add_message(Message::user("Next request"));
        } else if round == 5 {
            // A Worker can finish after chat was withdrawn. Keep its input
            // last even if only Task is still available to the parent.
            catalog.truncate(1);
            session.add_message(Message::assistant("Before wake", None));
            for outcome in ["West finished", "East finished"] {
                let mut notice = Message::user(outcome);
                notice.metadata = Some(json!({
                    "runtime_kind":"child_completion_resume", "hidden_from_ui":true,
                }));
                session.add_message(notice);
            }
        }
        assert!(run_round_for_model(
            &mut session,
            &provider,
            &catalog,
            None,
            MODEL,
            Some("openai")
        )
        .await
        .is_err());
    }
    let requests = capture(&server).await;
    assert_eq!(requests.len(), 6);
    let title = "Current Session capabilities: ";
    let key = if responses { "input" } else { "messages" };
    let mut prior = &[][..];
    for (round, request) in requests.iter().enumerate() {
        assert_eq!(request.to_string().matches(title).count(), 1);
        let messages = request[key].as_array().unwrap();
        let index = |needle: &str| {
            messages
                .iter()
                .position(|m| m.to_string().contains(needle))
                .unwrap()
        };
        let routes = index(title);
        if round == 5 {
            assert!(!tool_names(request).contains(&"SubAgent"));
            assert!(messages[routes].to_string().contains("expected_version"));
            assert!(index("Before wake") < routes);
            assert!(routes < index("West finished"));
            assert!(routes < index("East finished"));
            continue;
        }
        assert_eq!(request["tools"], requests[0]["tools"]);
        if round == 0 {
            assert!(routes < index("First request"));
            continue;
        }
        let end = if round == 4 {
            index("Next request")
        } else {
            index(&format!("saved plan {round}"))
        };
        assert!(
            routes > end,
            "Task revision must not precede shared history"
        );
        let content = &messages[routes]["content"];
        let guide = content
            .as_str()
            .or_else(|| content[0]["text"].as_str())
            .unwrap();
        let facts = serde_json::Deserializer::from_str(guide.split_once(title).unwrap().1)
            .into_iter::<Value>()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(facts["Task"]["expected_version"], round.min(3));
        assert_eq!(facts["Task"]["ready_count"], 3usize.saturating_sub(round));
        assert!(messages.starts_with(prior));
        prior = &messages[..=end];
    }
    assert!(session.messages.iter().all(|m| !m.content.contains(title)));
}

#[tokio::test]
async fn team_followups_keep_chat_history_stable_when_targets_change() {
    for responses in [false, true] {
        check_team_followup_prefix(responses).await;
    }
}

async fn prefix_fixture(responses: bool) -> (MockServer, Arc<dyn LLMProvider>, ToolSchema) {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(400).set_body_string("fixture request captured"))
        .mount(&server)
        .await;
    let openai = OpenAIProvider::new("fixture")
        .with_base_url(server.uri())
        .with_client(reqwest::Client::builder().no_proxy().build().unwrap());
    let provider: Arc<dyn LLMProvider> = Arc::new(if responses {
        openai.with_responses_only_models(vec![MODEL.into()])
    } else {
        openai
    });
    let mut chat = schema("SubAgent");
    chat.function.parameters =
        json!({"type":"object","properties":{"intent":{"enum":["chat","wait"]}}});
    (server, provider, chat)
}

async fn check_team_followup_prefix(responses: bool) {
    use crate::session_app::child_completion_coordinator::team_continuity::TeamMember;
    use bamboo_domain::SessionMessageId;

    let (server, provider, chat) = prefix_fixture(responses).await;
    let catalog = [chat, schema("Read")];
    let mut config = AgentLoopConfig {
        model_name: Some(MODEL.into()),
        provider_type: Some("openai".into()),
        ..Default::default()
    };
    config.capability_observations.max_spawn_depth = Some(2);
    let mut session = Session::new("team-prefix", MODEL);
    session
        .session_inbox_admission_mut()
        .record(SessionMessageId::new(), 1);
    session.add_message(Message::user("First batch"));
    let append_pair = |s: &mut Session, name: &str| {
        s.add_message(Message::assistant(
            "",
            Some(vec![ToolCall {
                id: name.into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: name.into(),
                    arguments: "{}".into(),
                },
            }]),
        ));
        s.add_message(Message::tool_result_with_status(name, "ok", true));
    };
    let (tx, _rx) = tokio::sync::mpsc::channel(128);
    for round in 0..6 {
        match round {
            1 => {
                append_pair(&mut session, "SubAgent");
                session.add_message(Message::assistant("Done", None));
                session.add_message(Message::user("Second batch"));
            }
            2 => config.prior_team.push(TeamMember {
                target: "prior/0000111122223333".into(),
                role: "worker",
            }),
            3 => {
                config.prior_team.clear();
                append_pair(&mut session, "Read");
            }
            4 | 5 => {
                // A second wake must leave the previous outcome in its history.
                session.add_message(Message::assistant(format!("ack {round}"), None));
                for member in ["west", "east"] {
                    let mut notice = Message::user(format!("outcome {round} {member}"));
                    notice.metadata = Some(json!({
                        "runtime_kind":"child_completion_resume", "hidden_from_ui":true,
                    }));
                    session.add_message(notice);
                }
            }
            _ => {}
        }
        assert!(super::execute_llm_round(
            &mut session,
            &config,
            &provider,
            &tx,
            &CancellationToken::new(),
            "team-prefix",
            MODEL,
            &catalog,
            None,
            None,
            None,
        )
        .await
        .is_err());
    }
    let requests = capture(&server).await;
    assert_eq!(requests.len(), 6);
    let key = if responses { "input" } else { "messages" };
    let messages = |i: usize| requests[i][key].as_array().unwrap().as_slice();
    let title = "Current Session capabilities: ";
    let roster = "prior/0000111122223333";
    let initial = messages(0);
    assert!(initial
        .iter()
        .take_while(|m| !m.to_string().contains("First batch"))
        .any(|m| m.to_string().contains(title)));
    for i in 0..6 {
        assert_eq!(requests[i]["tools"], requests[0]["tools"]);
        assert_eq!(requests[i].to_string().matches(title).count(), 1);
        assert_eq!(requests[i].to_string().contains(roster), i == 2);
    }
    let end = messages(1)
        .iter()
        .position(|m| m.to_string().contains("Second batch"))
        .unwrap();
    for i in 2..6 {
        assert_eq!(&messages(1)[..=end], &messages(i)[..=end]);
    }
    for i in [4, 5] {
        let index = |name: &str| {
            messages(i)
                .iter()
                .position(|m| m.to_string().contains(name))
                .unwrap()
        };
        let guide = index(title);
        assert!(index(&format!("ack {i}")) < guide);
        assert!(guide < index(&format!("outcome {i} west")));
        assert!(guide < index(&format!("outcome {i} east")));
    }
    assert!(messages(2)[end + 1..]
        .iter()
        .any(|m| m.to_string().contains(roster)));
    let continued = messages(3);
    if responses {
        let read = continued
            .iter()
            .position(|m| m["type"] == "function_call_output" && m["call_id"] == "Read")
            .unwrap();
        assert_eq!(continued[read - 1]["call_id"], "Read");
    } else {
        let read = continued
            .iter()
            .position(|m| m["tool_call_id"] == "Read")
            .unwrap();
        assert_eq!(continued[read - 1]["tool_calls"][0]["id"], "Read");
    }
    assert!(!serde_json::to_string(&session).unwrap().contains(roster));
}

#[tokio::test]
async fn child_tool_guidance_matches_current_request_and_stays_out_of_history() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(400).set_body_string("fixture request captured"))
        .mount(&server)
        .await;
    let provider: Arc<dyn LLMProvider> = Arc::new(
        OpenAIProvider::new("fixture")
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap()),
    );
    let mut session = Session::new("child-tool-guidance", MODEL);
    session.kind = bamboo_domain::SessionKind::Child;
    session.reasoning_effort = Some(bamboo_domain::ReasoningEffort::Max);
    session.add_message(Message::user("Review the assigned change"));
    let read_only = ["Read", "Glob"].map(schema);
    send(&mut session, &provider, &read_only).await;
    record_discovery(&mut session, &read_only[1..]);
    send(&mut session, &provider, &read_only).await;
    let with_shell = ["Read", "exec_command", "write_stdin"].map(schema);
    send(&mut session, &provider, &with_shell).await;
    send(&mut session, &provider, &[]).await;
    let mut root = Session::new("root-tool-guidance-control", MODEL);
    root.add_message(Message::user("Inspect the change"));
    send(&mut root, &provider, &read_only).await;

    let requests = capture(&server).await;
    let [restricted, discovered, restored, no_tools, root] = requests.as_slice() else {
        panic!("expected five provider requests, got {}", requests.len());
    };
    assert_eq!(tool_names(restricted), ["Read", "discover_capabilities"]);
    assert_eq!(
        tool_names(discovered),
        ["Read", "Glob", "discover_capabilities"]
    );
    for request in [restricted, discovered] {
        let wire = request.to_string();
        assert_eq!(wire.matches(CHILD_GUIDANCE_TITLE).count(), 1);
        assert!(wire.contains("built-in shell command tool is unavailable on this request"));
        assert!(wire.contains("tell your parent the exact action and evidence needed"));
    }
    assert_eq!(
        tool_names(restored),
        ["Read", "exec_command", "write_stdin"]
    );
    for request in [restricted, discovered, restored, no_tools] {
        assert_eq!(request["reasoning_effort"], "max");
    }
    assert!(!restored.to_string().contains(CHILD_GUIDANCE_TITLE));
    assert!(tool_names(no_tools).is_empty());
    assert!(no_tools
        .to_string()
        .contains("This child request has no tools"));
    assert!(!root.to_string().contains(CHILD_GUIDANCE_TITLE));
    assert!(!serde_json::to_string(&session)
        .unwrap()
        .contains(CHILD_GUIDANCE_TITLE));
}

#[tokio::test]
async fn output_limit_split_does_not_advertise_discovery_on_gemini_wires() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(400).set_body_string("fixture request captured"))
        .mount(&server)
        .await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let providers: [Arc<dyn LLMProvider>; 2] = [
        Arc::new(
            GeminiProvider::new("fixture")
                .with_base_url(server.uri())
                .with_client(client.clone()),
        ),
        Arc::new(
            BodhiProvider::new("fixture")
                .with_base_url(server.uri())
                .with_client(client)
                .with_target_provider("gemini"),
        ),
    ];
    let catalog = ["Read", "Glob"].map(schema);
    for provider in &providers {
        let mut session = Session::new("split-wire", MODEL);
        session.add_message(Message::user("Read a file"));
        let result = run_round(
            &mut session,
            provider,
            &catalog,
            Some(super::RoundRecoveryPolicy {
                observation_tools: None,
                pending_observation: None,
                acceptance: Default::default(),
                disconnect: None,
                retry: None,
                remaining_run_tokens: None,
                previous_prompt_tokens: 0,
                task_split: Some(super::TaskSplitPrompt {
                    advisory: "Complete a smaller part of the request",
                    private_plan: false,
                }),
                round_cap_summary: false,
                standalone_discovery: false,
                private_delivery_reply: false,
                child_batch_wait: false,
                immediate_update: None,
                desktop: None,
            }),
        )
        .await;
        assert!(result.is_err(), "the fixture rejects the captured request");
    }
    let bodies = capture(&server).await;
    assert_eq!(bodies.len(), providers.len());
    for body in &bodies {
        assert_eq!(tool_names(body), ["Read"]);
    }
}

#[tokio::test]
async fn forced_openai_function_rejects_multiple_calls_before_dispatch() {
    let named = json!({"type":"function","function":{"name":"Read"}});
    let allowlist = json!({"type":"allowed_tools","allowed_tools":{"mode":"required","tools":[
        {"type":"function","function":{"name":"Read"}}
    ]}});
    let catalog = ["Read", "Glob"].map(schema);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    for (choice, call_count, should_reject) in [
        (named.clone(), 2, true),
        (named, 1, false),
        (allowlist, 2, false),
    ] {
        let tool_calls: Vec<_> = (0..call_count)
            .map(|index| {
                json!({
                    "index":index, "id":format!("read-{index}"), "type":"function",
                    "function":{"name":"Read","arguments":"{}"}
                })
            })
            .collect();
        let chunk = json!({
            "id":"forced-tool-response", "object":"chat.completion.chunk",
            "choices":[{"index":0,"delta":{"tool_calls":tool_calls},"finish_reason":"tool_calls"}]
        });
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(format!("data: {chunk}\n\ndata: [DONE]\n\n")),
            )
            .expect(1)
            .mount(&server)
            .await;
        let provider: Arc<dyn LLMProvider> = Arc::new(
            OpenAIProvider::new("fixture")
                .with_base_url(server.uri())
                .with_client(client.clone())
                .with_request_overrides(Some(body_override("tool_choice", choice))),
        );
        let mut session = Session::new("force-count-wire", MODEL);
        session.add_message(Message::user("Read a file"));
        let output = run_round(&mut session, &provider, &catalog, None)
            .await
            .expect("the fixture returns a completed generation");
        assert_eq!(output.stream_output.tool_calls.len(), call_count);
        if should_reject {
            assert!(matches!(
                output.terminal_validation_error,
                Some(super::AgentError::LLMNonRetryable(message)) if message.contains("exactly one")
            ));
        } else {
            assert!(output.terminal_validation_error.is_none());
        }
        let bodies = capture(&server).await;
        assert_eq!(tool_names(&bodies[0]), ["Read"]);
    }
}

#[tokio::test]
async fn named_and_allowlist_choices_reach_the_wire_only_with_eligible_declarations() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(400).set_body_string("fixture request captured"))
        .mount(&server)
        .await;
    for path in ["/models"] {
        Mock::given(method("GET"))
            .and(wiremock::matchers::path(path))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": [
                {"id": MODEL, "max_tokens": 8_000}
            ]})))
            .mount(&server)
            .await;
    }
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let catalog = ["Read", "Glob", "GetFileInfo", "load_skill"].map(schema);
    let named = json!({"type":"function","function":{"name":"Glob"}});
    let allowed = json!({"type":"allowed_tools","mode":"required","tools":[
        {"type":"function","name":"Glob"}, {"type":"function","name":"GetFileInfo"}
    ]});
    let anth = json!({"type":"tool","name":"Glob"});
    let gemini =
        json!({"functionCallingConfig":{"mode":"ANY","allowedFunctionNames":["GetFileInfo"]}});
    let providers: Vec<(Arc<dyn LLMProvider>, &str, Value, Vec<&str>)> = vec![
        (
            Arc::new(
                OpenAIProvider::new("fixture")
                    .with_base_url(server.uri())
                    .with_client(client.clone())
                    .with_request_overrides(Some(body_override("tool_choice", named.clone()))),
            ),
            "tool_choice",
            named,
            vec!["Glob"],
        ),
        (
            Arc::new(
                OpenAIProvider::new("fixture")
                    .with_base_url(server.uri())
                    .with_client(client.clone())
                    .with_responses_only_models(vec![MODEL.into()])
                    .with_request_overrides(Some(body_override("tool_choice", allowed.clone()))),
            ),
            "tool_choice",
            allowed,
            vec!["Glob", "GetFileInfo"],
        ),
        (
            Arc::new(
                AnthropicProvider::new("fixture")
                    .with_base_url(server.uri())
                    .with_client(client.clone())
                    .with_request_overrides(Some(body_override("tool_choice", anth.clone()))),
            ),
            "tool_choice",
            anth,
            vec!["Glob"],
        ),
        (
            Arc::new(
                GeminiProvider::new("fixture")
                    .with_base_url(server.uri())
                    .with_client(client.clone())
                    .with_request_overrides(Some(body_override("toolConfig", gemini.clone()))),
            ),
            "toolConfig",
            gemini,
            vec!["GetFileInfo"],
        ),
    ];
    for (provider, _, _, _) in &providers {
        let mut session = Session::new("constrained-wire", MODEL);
        session.add_message(Message::user("Find a file"));
        session.set_root_orchestration_only(true).unwrap();
        send(&mut session, provider, &catalog).await;
    }
    let mut forced = Session::new("forced-load-skill", MODEL);
    forced.add_message(Message::user("Run the selected skill"));
    forced.metadata.insert(
        bamboo_skills::runtime_metadata::SKILL_RUNTIME_SELECTION_SOURCE_KEY.into(),
        "explicit".into(),
    );
    forced.metadata.insert(
        bamboo_skills::runtime_metadata::SKILL_RUNTIME_SELECTED_SKILL_IDS_KEY.into(),
        r#"["fixture-skill"]"#.into(),
    );
    assert_eq!(
        super::required_tool_for_session(&forced),
        Some("load_skill")
    );
    send(&mut forced, &providers[0].0, &catalog).await;

    let denied: Arc<dyn LLMProvider> = Arc::new(
        OpenAIProvider::new("fixture")
            .with_base_url(server.uri())
            .with_client(client)
            .with_request_overrides(Some(body_override(
                "tool_choice",
                json!({
                    "type":"allowed_tools","allowed_tools":{"mode":"required","tools":[
                        {"type":"function","function":{"name":"Glob"}},
                        {"type":"function","function":{"name":"load_skill"}}
                    ]}
                }),
            ))),
    );
    let mut supervisor = Session::new(bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID, MODEL);
    supervisor.authority_identity = bamboo_domain::SessionAuthorityIdentity::Supervisor {
        incarnation_id: uuid::Uuid::new_v4(),
    };
    supervisor.set_root_orchestration_only(true).unwrap();
    supervisor.add_message(Message::user("Find a file"));
    send(&mut supervisor, &denied, &catalog).await;

    let bodies = capture(&server).await;
    assert_eq!(
        bodies.len(),
        providers.len(),
        "the denied choice must fail before HTTP"
    );
    for (body, (_, key, choice, names)) in bodies.iter().zip(providers) {
        assert_eq!(body[key], choice);
        assert_eq!(tool_names(body), names);
    }
}
