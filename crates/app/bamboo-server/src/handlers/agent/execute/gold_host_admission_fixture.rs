// Synthetic Host integration test using a local provider endpoint.

#[actix_web::test]
async fn host_execute_explicit_gold_rechecks_managed_session_target() {
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::time::Duration;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    let account = MockServer::start().await;
    let foreground = Arc::new(AtomicUsize::new(0));
    let calls = foreground.clone();
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(move |request: &Request| {
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
            let model = body["model"].as_str().expect("synthetic model");
            let (delta, delay) = match model {
                "test-model" if calls.fetch_add(1, AtomicOrdering::SeqCst) % 2 == 0 => (
                    json!({"tool_calls": [{
                        "index": 0, "id": "fixture-goal", "type": "function",
                        "function": {"name": "update_goal", "arguments": "{\"status\":\"complete\"}"}
                    }]}),
                    false,
                ),
                "test-model" => (json!({"content": "synthetic final answer"}), true),
                "explicit-gold" => (
                    json!({"tool_calls": [{
                        "index": 0, "id": "fixture-verdict", "type": "function",
                        "function": {"name": "report_gold_evaluation", "arguments":
                            "{\"decision\":\"achieved\",\"confidence\":\"high\",\"reasoning\":\"synthetic\",\"missing_information\":[]}"}
                    }]}),
                    false,
                ),
                other => panic!("unexpected synthetic model {other}"),
            };
            let frame = json!({"id":"fixture","object":"chat.completion.chunk","created":0,
                "model":model,"choices":[{"index":0,"delta":delta,"finish_reason":null}]});
            let response = ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(format!("data: {frame}\n\ndata: [DONE]\n\n"));
            if delay { response.set_delay(Duration::from_secs(1)) } else { response }
        })
        .mount(&account)
        .await;

    let home = tempfile::tempdir().unwrap();
    let mut config = bamboo_llm::Config::default();
    config.provider = "chat-a".into();
    config.default_provider_instance = Some("chat-a".into());
    config.http_proxy = "http://127.0.0.1:9".into();
    config.https_proxy.clear();
    config.proxy_auth = None;
    let memory = config.memory_mut().get_or_insert_with(Default::default);
    memory.auto_dream_enabled = false;
    memory.gardener_enabled = false;
    memory.dedup_gardener_enabled = false;
    memory.ledger_gardener_enabled = false;
    memory.ledger_distillation_enabled = false;
    memory.granularity_freshness_gardener_enabled = false;
    config.provider_instances.insert(
        "chat-a".into(),
        serde_json::from_value(json!({
            "provider_type":"openai", "enabled":true, "api_key":"synthetic-local-only",
            "base_url": account.uri(), "model":"test-model",
            "runtime_models":["test-model", "explicit-gold"]
        }))
        .unwrap(),
    );
    let mut app_state = crate::AppState::new_with_provider(
        home.path().to_path_buf(),
        config,
        Arc::new(LocalProvider),
    )
    .await
    .unwrap();
    app_state.stop_config_watcher_for_test();
    let state = web::Data::new(app_state);
    state
        .session_activation_router
        .set_spawner(Arc::new(ManualHttpOnly))
        .await;
    let initial = state.config.read().await.clone();
    let old = state
        .provider_registry
        .get("chat-a")
        .expect("managed instance initialized");
    let app = test::init_service(
        actix_web::App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let mut offset = 0usize;
    for revoked in [false, true] {
        if revoked {
            state
                .config
                .write()
                .await
                .provider_instances
                .get_mut("chat-a")
                .unwrap()
                .extra
                .insert("runtime_models".into(), json!(["test-model"]));
        }
        let live = state.config.read().await;
        let main_ref = bamboo_domain::ProviderModelRef::new("chat-a", "test-model");
        let gold_ref = bamboo_domain::ProviderModelRef::new("chat-a", "explicit-gold");
        assert!(state
            .provider_registry
            .provider_for_configured_model(&live, &main_ref)
            .is_ok());
        assert_eq!(
            state
                .provider_registry
                .provider_for_configured_model(&live, &gold_ref)
                .is_err(),
            revoked
        );
        assert!(Arc::ptr_eq(
            &old,
            &state.provider_registry.get("chat-a").unwrap()
        ));
        drop(live);
        let id = if revoked {
            "host-gold-revoked"
        } else {
            "host-gold-admitted"
        };
        let mut session = owned_http_session(&state, id);
        session.model_ref = Some(main_ref);
        session.metadata.insert(
            "gold_config".into(),
            json!({
                "enabled":true,"auto_continue_enabled":true,"goal":"synthetic goal",
                "model_name":"explicit-gold"
            })
            .to_string(),
        );
        state.storage.save_session(&session).await.unwrap();
        queue_owned_root(&state, id).await;
        let sender = state.get_session_event_sender(id).await;
        let mut events = sender.subscribe();
        let before = foreground.load(AtomicOrdering::SeqCst);
        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri(&format!("/api/v1/execute/{id}"))
                .set_json(json!({"model":"test-model"}))
                .to_request(),
        )
        .await;
        let status = response.status();
        let body: serde_json::Value = test::read_body_json(response).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        wait_for_owned_terminal(&state, id, body["run_id"].as_str().unwrap(), &mut events).await;
        assert_eq!(
            foreground.load(AtomicOrdering::SeqCst) - before,
            2,
            "foreground must run"
        );
        let requests = account.received_requests().await.unwrap();
        let gold: Vec<_> = requests[offset..]
            .iter()
            .filter(|request| {
                request.method.as_str() == "POST"
                    && request.url.path() == "/chat/completions"
                    && serde_json::from_slice::<serde_json::Value>(&request.body).unwrap()["model"]
                        == "explicit-gold"
            })
            .collect();
        offset = requests.len();
        if revoked {
            assert!(
                gold.is_empty(),
                "revoked Gold dispatched {} requests",
                gold.len()
            );
        } else {
            for checkpoint in ["checkpoint=post_round", "checkpoint=terminal"] {
                assert!(
                    gold.iter()
                        .any(|request| String::from_utf8_lossy(&request.body).contains(checkpoint)),
                    "admitted Gold missed {checkpoint}"
                );
            }
        }
    }
    *state.config.write().await = initial;
}

struct GoalClarificationProvider {
    needs_user_input: bool,
    foreground: std::sync::Mutex<Vec<Vec<bamboo_agent_core::Message>>>,
}

#[async_trait::async_trait]
impl LLMProvider for GoalClarificationProvider {
    async fn chat_stream(
        &self,
        messages: &[bamboo_agent_core::Message],
        tools: &[bamboo_agent_core::tools::ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        use bamboo_agent_core::tools::{FunctionCall, ToolCall};
        use serde_json::json;

        let mut foreground = self.foreground.lock().unwrap();
        let chunk = if tools
            .iter()
            .any(|schema| schema.function.name == "report_gold_evaluation")
        {
            let verdict = if foreground.len() > 1 {
                json!({"decision":"achieved", "confidence":"high", "reasoning":"fixture verified"})
            } else if self.needs_user_input {
                json!({"decision":"need_input", "confidence":"high", "reasoning":"only the user has the source file",
                    "missing_information":["the user-owned source file"]})
            } else {
                json!({"decision":"need_input", "confidence":"low", "reasoning":"the user did not choose a test runner",
                    "next_action":"Ask the user to choose a runner"})
            };
            LLMChunk::ToolCalls(vec![ToolCall {
                id: "goal-clarification-verdict".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "report_gold_evaluation".into(),
                    arguments: verdict.to_string(),
                },
            }])
        } else {
            foreground.push(messages.to_vec());
            LLMChunk::Token(
                if foreground.len() > 1 {
                    "Verified with the test runner already configured in the fixture."
                } else if self.needs_user_input {
                    "Please supply the source file only you have."
                } else {
                    "Which test runner should I use?"
                }
                .into(),
            )
        };
        Ok(Box::pin(futures::stream::iter([
            Ok(chunk),
            Ok(LLMChunk::Done),
        ])))
    }
}

#[actix_web::test]
async fn host_goal_continues_past_optional_clarification_and_waits_for_required_input() {
    use serde_json::json;

    for needs_user_input in [false, true] {
        let provider = Arc::new(GoalClarificationProvider {
            needs_user_input,
            foreground: Default::default(),
        });
        let (_home, state, _) = state_with_provider(None, provider.clone()).await;
        state
            .session_activation_router
            .set_spawner(Arc::new(ManualHttpOnly))
            .await;
        let id = "host-goal-clarification";
        state
            .storage
            .save_session(&owned_http_session(&state, id))
            .await
            .unwrap();
        let app = test::init_service(
            actix_web::App::new()
                .app_data(state.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;

        let response = test::call_service(&app, test::TestRequest::post().uri("/api/v1/chat")
            .set_json(json!({"session_id":id,"model":"test-model","message":"/goal Verify the fixture"})).to_request()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let chat: serde_json::Value = test::read_body_json(response).await;
        assert_eq!(chat["goal_command"]["should_execute"], true);

        let mut events = state.get_session_event_sender(id).await.subscribe();
        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri(&format!("/api/v1/execute/{id}"))
                .set_json(json!({"model":"test-model"}))
                .to_request(),
        )
        .await;
        let status = response.status();
        let execute: serde_json::Value = test::read_body_json(response).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{execute}");
        wait_for_owned_terminal(&state, id, execute["run_id"].as_str().unwrap(), &mut events).await;

        let reloaded = state.storage.load_session(id).await.unwrap().unwrap();
        let goal: serde_json::Value =
            serde_json::from_str(&reloaded.metadata["goal.state"]).unwrap();
        let foreground = provider.foreground.lock().unwrap();
        assert_eq!(foreground.len(), if needs_user_input { 1 } else { 2 });
        assert!(foreground[0]
            .iter()
            .any(|message| message.content.contains("Begin working toward it now.")));
        assert_eq!(goal["eval_history"][0]["decision"], "need_input");
        if needs_user_input {
            assert_eq!(goal["status"], "need_input");
            assert_eq!(goal["continuation_count"], 0);
        } else {
            let nudge = foreground[1]
                .iter()
                .find(|message| {
                    message
                        .content
                        .contains("The double-check did not establish that user input is required.")
                })
                .expect("the main model receives the continuation");
            assert!(!nudge.content.contains("Ask the user to choose a runner"));
            assert_eq!(goal["status"], "complete");
            assert_eq!(goal["continuation_count"], 1);
        }
    }
}

#[actix_web::test]
async fn host_goal_keeps_collecting_evidence_past_the_former_continuation_limit() {
    assert_host_goal_collects_all_evidence("continue").await;
}

#[actix_web::test]
async fn host_goal_continues_through_repeated_blocked_verdicts_with_a_next_action() {
    assert_host_goal_collects_all_evidence("blocked").await;
}

async fn assert_host_goal_collects_all_evidence(intermediate_decision: &'static str) {
    use bamboo_agent_core::tools::{FunctionCall, ToolCall};
    use bamboo_engine::model_config_helper::GOLD_CONFIG_METADATA_KEY;
    use bamboo_engine::runtime::goal_state::{read_goal_state, GoalRuntimeStatus};
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const PARTS: usize = 5;

    struct EvidenceProvider {
        file: std::path::PathBuf,
        foreground_rounds: AtomicUsize,
        intermediate_decision: &'static str,
    }

    #[async_trait::async_trait]
    impl LLMProvider for EvidenceProvider {
        async fn chat_stream(
            &self,
            _: &[bamboo_agent_core::Message],
            tools: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            let chunk = if tools
                .iter()
                .any(|schema| schema.function.name == "report_gold_evaluation")
            {
                let observed = self.foreground_rounds.load(Ordering::SeqCst) / 2;
                let verdict = if observed == PARTS {
                    json!({
                        "decision": "achieved",
                        "confidence": "high",
                        "reasoning": "all parts verified",
                    })
                } else {
                    json!({
                        "decision": self.intermediate_decision,
                        "confidence": "high",
                        "reasoning": "more parts remain",
                        "missing_information": ["the remaining evidence fragments"],
                        "next_action": "Read the next part of the evidence file",
                    })
                };
                LLMChunk::ToolCalls(vec![ToolCall {
                    id: format!("part-verdict-{observed}"),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: "report_gold_evaluation".into(),
                        arguments: verdict.to_string(),
                    },
                }])
            } else {
                let round = self.foreground_rounds.fetch_add(1, Ordering::SeqCst);
                assert!(round < PARTS * 2, "unexpected round after the last part");
                if round.is_multiple_of(2) {
                    assert!(tools.iter().any(|schema| schema.function.name == "Read"));
                    LLMChunk::ToolCalls(vec![ToolCall {
                        id: format!("read-part-{}", round / 2),
                        tool_type: "function".into(),
                        function: FunctionCall {
                            name: "Read".into(),
                            arguments: json!({
                                "file_path": self.file,
                                "offset": round / 2,
                                "limit": 1,
                            })
                            .to_string(),
                        },
                    }])
                } else {
                    LLMChunk::Token(format!("Verified part {}.", round / 2 + 1))
                }
            };
            Ok(Box::pin(futures::stream::iter([
                Ok(chunk),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    let evidence = tempfile::tempdir().unwrap();
    let workspace = evidence.path().canonicalize().unwrap();
    let file = workspace.join("evidence.txt");
    let contents = (0..PARTS)
        .map(|part| format!("verified-fixture-part-{part}\n"))
        .collect::<String>();
    std::fs::write(&file, contents).unwrap();
    let provider = Arc::new(EvidenceProvider {
        file,
        foreground_rounds: AtomicUsize::new(0),
        intermediate_decision,
    });
    let (_home, state, _) = state_with_provider(None, provider.clone()).await;
    state
        .session_activation_router
        .set_spawner(Arc::new(ManualHttpOnly))
        .await;
    let id = "host-goal-progress";
    let mut session = owned_http_session(&state, id);
    session.set_workspace_path_meta(workspace.to_string_lossy());
    session.metadata.insert(
        GOLD_CONFIG_METADATA_KEY.into(),
        json!({
            "enabled": true,
            "auto_continue_enabled": true,
            "goal": "Verify all five parts of the evidence file",
            "max_auto_continuations": 3,
        })
        .to_string(),
    );
    state.storage.save_session(&session).await.unwrap();
    let app = test::init_service(
        actix_web::App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let response = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/chat")
            .set_json(json!({
                "session_id": id,
                "model": "test-model",
                "message": "Check the evidence.",
            }))
            .to_request(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let mut events = state.get_session_event_sender(id).await.subscribe();
    let response = test::call_service(
        &app,
        test::TestRequest::post()
            .uri(&format!("/api/v1/execute/{id}"))
            .set_json(json!({"model": "test-model", "run_budget": {"max_rounds": 15}}))
            .to_request(),
    )
    .await;
    let status = response.status();
    let execute: serde_json::Value = test::read_body_json(response).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{execute}");
    wait_for_owned_terminal(&state, id, execute["run_id"].as_str().unwrap(), &mut events).await;

    let saved = state.storage.load_session(id).await.unwrap().unwrap();
    let goal = read_goal_state(&saved).expect("Gold persisted the goal review");
    assert_eq!(goal.status, GoalRuntimeStatus::Complete);
    assert_eq!(goal.stop_reason, None);
    assert_eq!(goal.continuation_count as usize, PARTS - 1);
    assert_eq!(goal.eval_history.len(), PARTS);
    assert!(goal.eval_history[..PARTS - 1]
        .iter()
        .all(|record| record.decision == intermediate_decision));
    assert_eq!(goal.eval_history[PARTS - 1].decision, "achieved");
    for part in 0..PARTS {
        let call_id = format!("read-part-{part}");
        let expected = format!("verified-fixture-part-{part}");
        assert!(
            saved.messages.iter().any(|message| {
                message.tool_call_id.as_deref() == Some(call_id.as_str())
                    && message.tool_success == Some(true)
                    && message.content.contains(&expected)
            }),
            "the real Read tool returned evidence for part {part}",
        );
    }
}
