use super::*;

#[test]
fn all_strategies_use_the_same_output_aware_range() {
    for (window, output, safety, input, trigger, target) in [
        (1_000_000, 32_000, 10_000, None, 800_000, 250_000),
        (200_000, 32_000, 2_000, None, 134_000, 50_000),
        (32_000, 8_000, 1_000, None, 18_400, 8_000),
        (1_000_000, 64_000, 1_000, Some(8_000), 6_000, 2_000),
    ] {
        for strategy in [
            ContextManagementStrategy::Summary,
            ContextManagementStrategy::MessageSummary,
            ContextManagementStrategy::RetrievalWindow,
        ] {
            let config = AgentLoopConfig {
                context_management: ContextManagementConfig {
                    strategy,
                    ..Default::default()
                },
                ..Default::default()
            };
            let mut budget = config.context_management.apply_compression_policy(
                TokenBudget::with_safety_margin(window, output, BudgetStrategy::default(), safety),
            );
            budget.max_input_tokens = input;
            budget.output_reserve_tokens = input.map(|_| safety);
            let range = budget.compression_thresholds();
            assert_eq!(range.trigger_tokens, trigger);
            assert_eq!(range.target_tokens, target);
            assert_eq!(
                super::super::retrieval_window_trigger_tokens(&config, &budget),
                trigger
            );
            assert_eq!(
                effective_retrieval_window_target_tokens(&budget, range.target_usage_percent),
                target
            );
            assert!(range.trigger_tokens < range.input_limit);
        }
    }
}

#[tokio::test]
async fn shared_range_compresses_both_summary_modes_at_eighty_percent_during_work() {
    let _env = isolate_prompt_safe_env_cache().await;
    for strategy in [
        ContextManagementStrategy::Summary,
        ContextManagementStrategy::MessageSummary,
    ] {
        let id = format!("shared-range-{strategy:?}");
        let mut session = bounded_compression_session(&id);
        session.token_budget = Some(TokenBudget::with_safety_margin(
            1_000_000,
            32_000,
            BudgetStrategy::default(),
            10_000,
        ));
        session.token_usage = Some(pressure_usage(800_000, 1_000_000));
        session
            .token_usage
            .as_mut()
            .unwrap()
            .cache_read_input_tokens = 790_000;
        session.task_list = Some(sample_task_list(&id, TaskItemStatus::InProgress));
        session.force_manual_compression = None;
        let (provider, calls) = prompt_capture_llm();
        let mut config = bounded_compression_config(Arc::clone(&provider));
        config.context_management.strategy = strategy;
        assert!(maybe_apply_host_context_compression(
            &mut session,
            &config,
            "test-model",
            &id,
            &[],
            &provider,
            None,
            "pre-turn"
        )
        .await
        .unwrap());
        assert!(
            !calls.lock().unwrap().is_empty(),
            "active tasks and cache hits must not suppress maintenance"
        );
        let event = session.compression_events.last().unwrap();
        assert!(event.usage_after_percent <= 25.0);
        assert_eq!(event.trigger_type, CompressionTriggerType::Auto);
        assert!(session
            .task_list
            .as_ref()
            .unwrap()
            .has_active_execution_tasks());
    }
}

#[tokio::test]
async fn shared_range_summary_trigger_includes_the_complete_provider_request() {
    let _env = isolate_prompt_safe_env_cache().await;
    let counter = TiktokenTokenCounter::default();
    let repeated = |unit: &str, tokens: u32| {
        let first = unit.repeat((tokens / counter.count_text(unit)) as usize);
        let repeats = (first.len() / unit.len()) as u64 * u64::from(tokens)
            / u64::from(counter.count_text(&first));
        unit.repeat(repeats as usize + 1)
    };
    let schemas = [ToolSchema {
        schema_type: "function".into(),
        function: FunctionSchema {
            name: "provider-footprint".into(),
            description: repeated("mandatory tool argument detail ", 10_000),
            parameters: serde_json::json!({"type":"object","properties":{}}),
        },
    }];
    for strategy in [
        ContextManagementStrategy::Summary,
        ContextManagementStrategy::MessageSummary,
    ] {
        let id = format!("shared-range-provider-trigger-{strategy:?}");
        let mut session = Session::new(&id, "test-model");
        session.add_message(Message::system("system"));
        session.add_message(Message::user("old requirement"));
        session.add_message(Message::assistant(
            repeated("compressible implementation evidence ", 75_000),
            None,
        ));
        session.add_message(Message::user("recent requirement"));
        session.add_message(Message::assistant("recent outcome", None));
        session.add_message(Message::user("current requirement"));
        let budget =
            TokenBudget::with_safety_margin(100_000, 4_000, BudgetStrategy::default(), 1_000);
        session.token_budget = Some(budget.clone());
        let (provider, calls) = prompt_capture_llm();
        let mut config = bounded_compression_config(Arc::clone(&provider));
        config.context_management.strategy = strategy;
        let preflight = super::super::retrieval_window_preflight(
            &session,
            &config,
            "test-model",
            &schemas,
            &provider,
            &budget,
            &counter,
        )
        .await
        .unwrap();
        assert!(counter.count_messages(&session.messages) < 80_000);
        assert!(preflight.active_tokens > 80_000);
        let (tx, mut rx) = tokio::sync::mpsc::channel(32);
        let cancel = CancellationToken::new();
        let prepared = prepare_round_context(
            &mut session,
            &config,
            "test-model",
            &id,
            &schemas,
            &provider,
            Some((&tx, &cancel)),
        )
        .await
        .unwrap();
        assert!(matches!(
            rx.try_recv(),
            Ok(AgentEvent::ContextCompressionStatus { status, .. }) if status == "started"
        ));
        let AgentEvent::TokenBudgetUpdated { usage } = rx.try_recv().unwrap() else {
            panic!("report context pressure before the summary model runs");
        };
        let pressure = usage.context_pressure.unwrap();
        let event = session.compression_events.last().unwrap();
        assert_eq!(pressure.window_tokens, 100_000);
        assert_eq!(pressure.trigger_tokens, 80_000);
        assert!(pressure.estimated_input_tokens > pressure.trigger_tokens);
        assert_eq!(pressure.usage_percent, event.usage_before_percent);
        let after = session
            .token_usage
            .as_ref()
            .unwrap()
            .context_pressure
            .unwrap();
        assert_eq!(after.usage_percent, event.usage_after_percent);
        let published_after = std::iter::from_fn(|| rx.try_recv().ok())
            .filter_map(|event| match event {
                AgentEvent::TokenBudgetUpdated { usage } => usage.context_pressure,
                _ => None,
            })
            .last()
            .expect("publish the committed context pressure");
        assert_eq!(published_after.usage_percent, after.usage_percent);
        assert_eq!(
            published_after.estimated_input_tokens,
            after.estimated_input_tokens
        );
        assert!(!calls.lock().unwrap().is_empty(), "strategy={strategy:?}");
        assert!(session.messages.iter().any(|message| message.compressed));
        let projected = super::super::super::stream_execution::project_request_usage(
            &session,
            &prepared.prepared_context,
            &config,
            &schemas,
            "test-model",
            &provider,
        )
        .await
        .unwrap();
        assert!(projected.input_tokens <= 25_000, "strategy={strategy:?}");
        assert!(
            session
                .compression_events
                .last()
                .unwrap()
                .usage_before_percent
                >= 80.0
        );
    }
}

#[tokio::test]
async fn shared_range_retrieval_receipt_uses_the_same_target_without_summary_calls() {
    let _env = isolate_prompt_safe_env_cache().await;
    let id = "shared-range-retrieval";
    let mut session = retrieval_window_session(id);
    let (persistence, checkpoints) = RetrievalCheckpointPersistence::succeeding();
    let mut config = retrieval_window_config(persistence);
    config.context_management.trigger_usage_ratio = 0.80;
    config.context_management.target_usage_ratio = 0.25;
    config
        .context_management
        .retrieval_window
        .min_recent_user_turns = 1;
    let (provider, calls) = recording_llm();
    let prepared = prepare_round_context(
        &mut session,
        &config,
        "test-model",
        id,
        &[retrieval_history_tool_schema()],
        &provider,
        None,
    )
    .await
    .unwrap();
    assert_eq!(checkpoints.lock().unwrap().len(), 1);
    assert!(calls.lock().unwrap().is_empty());
    let event = session.compression_events.last().unwrap();
    assert_eq!(event.retrieval_target_usage_percent, 25);
    assert_eq!(
        event.retrieval_target_tokens,
        prepared.budget.compression_thresholds().target_tokens
    );
    assert!(session.conversation_summary.is_none());
    assert!(!prepared.prepared_context.truncation_occurred);
}

#[tokio::test]
async fn shared_range_rejects_an_infeasible_input_budget_before_provider_dispatch() {
    let _env = isolate_prompt_safe_env_cache().await;
    for strategy in [
        ContextManagementStrategy::Summary,
        ContextManagementStrategy::MessageSummary,
        ContextManagementStrategy::RetrievalWindow,
    ] {
        let mut session = Session::new("shared-range-infeasible", "test-model");
        session.add_message(Message::system("system"));
        session.add_message(Message::user("request"));
        session.token_budget = Some(TokenBudget::with_safety_margin(
            100,
            99,
            BudgetStrategy::default(),
            0,
        ));
        let (provider, calls) = recording_llm();
        let config = AgentLoopConfig {
            context_management: ContextManagementConfig {
                strategy,
                ..Default::default()
            },
            ..Default::default()
        };
        let error = prepare_round_context(
            &mut session,
            &config,
            "test-model",
            "shared-range-infeasible",
            &[],
            &provider,
            None,
        )
        .await
        .err()
        .unwrap();
        assert!(error
            .to_string()
            .contains("compression range is infeasible"));
        assert!(calls.lock().unwrap().is_empty());
        assert!(session.compression_events.is_empty());
    }
}

#[tokio::test]
async fn shared_range_rejects_fixed_tool_schema_cost_before_summary_and_archive() {
    let _env = isolate_prompt_safe_env_cache().await;
    let mut session = Session::new("shared-range-fixed", "test-model");
    session.add_message(Message::system("system"));
    session.add_message(Message::user("earlier request"));
    session.add_message(Message::assistant("earlier answer", None));
    session.add_message(Message::user("current request"));
    session.token_budget = Some(TokenBudget::with_safety_margin(
        32_000,
        1_000,
        BudgetStrategy::default(),
        0,
    ));
    session.force_manual_compression = Some(String::new());
    let before = archive_state(&session);
    let (provider, calls) = prompt_capture_llm();
    let mut config = bounded_compression_config(Arc::clone(&provider));
    config.context_management.strategy = ContextManagementStrategy::MessageSummary;
    let schema = ToolSchema {
        schema_type: "function".into(),
        function: FunctionSchema {
            name: "mandatory-large-schema".into(),
            description: "mandatory provider schema detail ".repeat(4_000),
            parameters: serde_json::json!({"type":"object","properties":{}}),
        },
    };
    let (tx, mut rx) = mpsc::channel(16);
    assert!(!maybe_apply_host_context_compression(
        &mut session,
        &config,
        "test-model",
        "shared-range-fixed",
        &[schema],
        &provider,
        Some(&tx),
        "pre-turn"
    )
    .await
    .unwrap());
    assert_eq!(archive_state(&session), before);
    assert!(calls.lock().unwrap().is_empty());
    assert!(std::iter::from_fn(|| rx.try_recv().ok()).any(|event| matches!(event,
        AgentEvent::ContextCompressionStatus { status, .. } if status.starts_with("failed_candidate_plan:"))));
}

#[tokio::test]
async fn shared_range_summary_does_not_stop_after_cache_only_reaches_below_trigger() {
    let _env = isolate_prompt_safe_env_cache().await;
    let mut session = Session::new("shared-range-cache", "test-model");
    session.add_message(Message::system("system"));
    session.add_message(Message::user("initial request"));
    let counter = TiktokenTokenCounter::default();
    let repeated = |unit: &str, target: u32| {
        let first = unit.repeat((target / counter.count_text(unit)) as usize);
        let adjusted = ((first.len() / unit.len()) as u64 * u64::from(target)
            / u64::from(counter.count_text(&first))) as usize
            + 1;
        unit.repeat(adjusted)
    };
    let old_unit = "old tool line\n";
    let prose_unit = "durable design evidence ";
    for (call, output) in [
        ("old", repeated(old_unit, 24_000)),
        ("recent-one", "recent result".into()),
        ("recent-two", "latest result".into()),
    ] {
        let mut assistant = Message::assistant("", None);
        assistant.tool_calls = Some(vec![ToolCall {
            id: call.into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "Bash".into(),
                arguments: "{}".into(),
            },
        }]);
        session.add_message(assistant);
        session.add_message(Message::tool_result(call, output));
        if call == "old" {
            session.add_message(Message::assistant(repeated(prose_unit, 32_000), None));
        }
        session.add_message(Message::user(format!("continue after {call}")));
    }
    session.add_message(Message::assistant("latest outcome", None));
    let budget = TokenBudget::with_safety_margin(64_000, 512, BudgetStrategy::default(), 0);
    let before = counter.count_messages(&session.messages);
    let savings = super::super::estimate_prompt_cache_savings_with_fixed_tokens(
        &session, &budget, &counter, 0, 0,
    );
    let projected = before - savings;
    assert!(
        before > budget.compression_thresholds().trigger_tokens,
        "before={before}"
    );
    assert!(projected < budget.compression_thresholds().trigger_tokens);
    assert!(projected > budget.compression_thresholds().target_tokens);
    session.token_budget = Some(budget);
    let (provider, calls) = prompt_capture_llm();
    let config = bounded_compression_config(Arc::clone(&provider));
    assert!(maybe_apply_host_context_compression(
        &mut session,
        &config,
        "test-model",
        "shared-range-cache",
        &[],
        &provider,
        None,
        "pre-turn"
    )
    .await
    .unwrap());
    assert!(!calls.lock().unwrap().is_empty());
    assert!(!session.compression_events.is_empty());
}

struct CountingVisionProvider {
    vision_calls: Arc<AtomicUsize>,
    main_requests: Arc<Mutex<Vec<Vec<Message>>>>,
    explicit_native: bool,
}

#[async_trait::async_trait]
impl LLMProvider for CountingVisionProvider {
    async fn vision_support_override(&self, _model: &str) -> Option<bool> {
        self.explicit_native.then_some(true)
    }

    async fn chat_stream(
        &self,
        messages: &[Message],
        _tools: &[ToolSchema],
        _output: Option<u32>,
        model: &str,
    ) -> bamboo_llm::provider::Result<LLMStream> {
        let response = if model == "vision-single" {
            let call = self.vision_calls.fetch_add(1, Ordering::SeqCst) + 1;
            format!("VISION_DESCRIPTION_{call}")
        } else {
            self.main_requests.lock().unwrap().push(messages.to_vec());
            "main answer".into()
        };
        Ok(Box::pin(stream::iter(vec![
            Ok(LLMChunk::Token(response)),
            Ok(LLMChunk::Done),
        ])))
    }
}

#[tokio::test]
async fn shared_range_reuses_the_only_paid_vision_transform_for_actual_dispatch() {
    let _env = isolate_prompt_safe_env_cache().await;
    for strategy in [
        ContextManagementStrategy::Summary,
        ContextManagementStrategy::MessageSummary,
    ] {
        let id = format!("shared-range-vision-{strategy:?}");
        let mut session = bounded_compression_session(&id);
        session.token_budget = Some(TokenBudget::with_safety_margin(
            200_000,
            8_000,
            BudgetStrategy::default(),
            2_000,
        ));
        session.add_message(Message::user_with_parts(
            "latest image",
            vec![ContentPart::ImageUrl {
                image_url: ImageUrl {
                    url: "https://example.com/latest.png".into(),
                    detail: None,
                },
            }
            .into()],
        ));
        let (summary_provider, _) = prompt_capture_llm();
        let mut config = bounded_compression_config(summary_provider);
        config.model_name = Some("test-model".into());
        config.context_management.strategy = strategy;
        config.image_fallback = Some(ImageFallbackConfig {
            mode: ImageFallbackMode::Vision,
            vision_model: Some("vision-single".into()),
        });
        let vision_calls = Arc::new(AtomicUsize::new(0));
        let main_requests = Arc::new(Mutex::new(Vec::new()));
        let llm: Arc<dyn LLMProvider> = Arc::new(CountingVisionProvider {
            vision_calls: Arc::clone(&vision_calls),
            main_requests: Arc::clone(&main_requests),
            explicit_native: false,
        });
        let before = archive_state(&session);
        assert!(!maybe_apply_host_context_compression(
            &mut session,
            &config,
            "test-model",
            &id,
            &[],
            &llm,
            None,
            "mid-turn"
        )
        .await
        .unwrap());
        assert_eq!(archive_state(&session), before);
        assert_eq!(vision_calls.load(Ordering::SeqCst), 0);
        let (tx, _rx) = mpsc::channel(128);
        super::super::super::execute_llm_round(
            &mut session,
            &config,
            &llm,
            &tx,
            &tokio_util::sync::CancellationToken::new(),
            &id,
            "test-model",
            &[],
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(vision_calls.load(Ordering::SeqCst), 1);
        let requests = main_requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let sent = serde_json::to_string(&requests[0]).unwrap();
        assert!(sent.contains("VISION_DESCRIPTION_1"));
        assert!(!sent.contains("VISION_DESCRIPTION_2"));
        assert!(session.messages.last().unwrap().content_parts.is_some());
        assert!(!session.compression_events.is_empty());
    }
}

#[tokio::test]
async fn masking_holds_before_vision_and_chat_on_the_engine_request_path() {
    use bamboo_llm::providers::OpenAIProvider;
    use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};
    let _env = isolate_prompt_safe_env_cache().await;
    for (strict_main, strict_vision, block_chat, chat_status, vision_status) in [
        (true, false, false, "held", "not_attempted"),
        (false, true, false, "not_attempted", "held"),
        (false, false, true, "held", "failed"),
        (false, false, false, "attempted", "failed"),
    ] {
        let expected = usize::from(!strict_main && !strict_vision);
        let expected_chat = usize::from(expected == 1 && !block_chat);
        let chat = MockServer::start().await;
        let vision = MockServer::start().await;
        for (server, calls) in [(&chat, expected_chat), (&vision, expected)] {
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(400).set_body_string("fixture rejection"))
                .expect(calls as u64)
                .mount(server)
                .await;
        }
        let provider = |server: &MockServer, strict: bool, action: &str| -> Arc<dyn LLMProvider> {
            let policy = serde_json::from_value(
                serde_json::json!({"presets_v2":{"strict":strict,"actions":{"path":action}}}),
            )
            .unwrap();
            Arc::new(
                OpenAIProvider::new("fixture-key")
                    .with_base_url(server.uri())
                    .with_client(reqwest::Client::builder().no_proxy().build().unwrap())
                    .with_masking(policy),
            )
        };
        let with_role = |provider, model| {
            let reference = bamboo_domain::ProviderModelRef::new("fixture", model)
                .with_reasoning_effort(Some(bamboo_domain::ReasoningEffort::Low));
            bamboo_llm::ResolvedModel::from_ref(provider, &reference).provider
        };
        let main = with_role(
            provider(
                &chat,
                strict_main,
                if block_chat { "block" } else { "mask" },
            ),
            "test-model",
        );
        let auxiliary = with_role(provider(&vision, strict_vision, "mask"), "vision-fixture");
        let id = "masking-media";
        let mut session = Session::new(id, "test-model");
        session.token_budget = Some(TokenBudget::with_safety_margin(
            200_000,
            8_000,
            BudgetStrategy::default(),
            2_000,
        ));
        let sample = "/Users/demo_user/file.rs";
        // The same synthetic path is visible in the pixels of this screenshot.
        use base64::Engine as _;
        let pixels =
            base64::engine::general_purpose::STANDARD.encode(include_bytes!("masking-sample.png"));
        let url = format!("data:image/png;base64,{pixels}");
        session.add_message(original_image_message(sample, &url));
        let config = AgentLoopConfig {
            model_name: Some("test-model".into()),
            image_fallback: Some(ImageFallbackConfig {
                mode: ImageFallbackMode::Vision,
                vision_model: Some("vision-fixture".into()),
            }),
            legacy_vision_model_resolver: Some(Arc::new(move || {
                let target = bamboo_llm::ResolvedModel::new(auxiliary.clone(), "vision-fixture");
                Box::pin(async move { Ok(target) })
            })),
            ..Default::default()
        };
        let (tx, mut rx) = mpsc::channel(128);
        let error = super::super::super::execute_llm_round(
            &mut session,
            &config,
            &main,
            &tx,
            &tokio_util::sync::CancellationToken::new(),
            id,
            "test-model",
            &[],
            None,
            None,
            None,
        )
        .await
        .err()
        .expect("held locally or rejected by loopback");
        assert_eq!(
            error.to_string().contains(bamboo_llm::masking::MEDIA_HOLD),
            expected == 0,
            "{error}"
        );
        if expected == 0 {
            assert!(matches!(
                error,
                bamboo_agent_core::AgentError::LLMNonRetryable(_)
            ));
        }
        let main_calls = chat.received_requests().await.unwrap();
        let aux_calls = vision.received_requests().await.unwrap();
        assert_eq!(main_calls.len(), expected_chat);
        let mut outcomes = vec![];
        while let Ok(event) = rx.try_recv() {
            let value = serde_json::to_value(&event).unwrap();
            if value["type"] == "image_request_status" {
                assert!(!event.is_durable_change());
                assert!(event.is_replayable_session_state());
                outcomes.push(
                    serde_json::to_value(event.bind_connection_retry_run("round-1")).unwrap(),
                );
            }
        }
        assert_eq!(
            outcomes,
            [serde_json::json!({
                "type": "image_request_status", "session_id": id, "run_id": "round-1",
                "chat": chat_status, "vision": vision_status,
            })]
        );
        let posts: Vec<_> = aux_calls
            .iter()
            .filter(|r| r.method.as_str() == "POST")
            .collect();
        if expected == 0 {
            assert!(aux_calls.is_empty());
        }
        assert_eq!(
            posts.len(),
            expected,
            "{:?}",
            aux_calls
                .iter()
                .map(|r| (&r.method, r.url.path()))
                .collect::<Vec<_>>()
        );
        for req in aux_calls.iter().filter(|r| r.method.as_str() != "POST") {
            assert_eq!(req.method.as_str(), "GET");
            assert!(req.body.is_empty());
            assert!(!req.url.as_str().contains("demo_user"));
        }
        for req in posts {
            let body = String::from_utf8_lossy(&req.body);
            assert!(body.contains(&pixels));
            assert!(!body.contains("demo_user"));
        }
        if let Some(request) = main_calls.first() {
            let wire = String::from_utf8_lossy(&request.body);
            assert!(!wire.contains("demo_user") && wire.contains("[PATH_"));
            assert!(!wire.contains("base64,"));
        }
        assert!(session.messages.iter().any(|m| m.content.contains(sample)));
    }
}

fn original_image_message(text: &str, url: &str) -> Message {
    Message::user_with_parts(
        text,
        vec![
            ContentPart::Text { text: text.into() }.into(),
            ContentPart::ImageUrl {
                image_url: ImageUrl {
                    url: url.into(),
                    detail: Some("original".into()),
                },
            }
            .into(),
        ],
    )
}

#[tokio::test]
async fn summary_planning_counts_provider_fields_only_on_retained_rows() {
    let _env = isolate_prompt_safe_env_cache().await;
    for strategy in [
        ContextManagementStrategy::Summary,
        ContextManagementStrategy::MessageSummary,
    ] {
        for field in ["reasoning", "signature", "multipart", "archived"] {
            let id = format!("retained-{strategy:?}-{field}");
            let mut session = Session::new(&id, "test-model");
            session.token_budget = Some(TokenBudget::with_safety_margin(
                32_000,
                1_000,
                BudgetStrategy::default(),
                0,
            ));
            session.force_manual_compression = Some(String::new());
            session.add_message(Message::user("old question"));
            let mut old = Message::assistant("old answer", None);
            let extra = " evidence".repeat(10_000);
            if field == "archived" {
                old.reasoning = Some(extra.clone());
            }
            session.add_message(old);
            for _ in 0..2 {
                session.add_message(Message::user("recent question"));
                session.add_message(Message::assistant("recent answer", None));
            }
            let mut pinned = Message::assistant("protected reply", None);
            pinned.never_compress = true;
            if field == "reasoning" {
                pinned.reasoning = Some(extra.clone());
            }
            if field == "signature" {
                pinned.reasoning_signature = Some(extra.clone());
            }
            session.add_message(pinned);
            // A mirrored latest request fits once. Counting it twice would
            // falsely reject even the case with only archiveable reasoning.
            let text = " request".repeat(4_500);
            let mut parts = vec![ContentPart::Text { text: text.clone() }.into()];
            if field == "multipart" {
                parts.push(ContentPart::Text { text: extra }.into());
            }
            session.add_message(Message::user_with_parts(&text, parts));
            let before = serde_json::to_value(&session.messages).unwrap();
            let (summary, calls) = prompt_capture_llm();
            let mut config = bounded_compression_config(summary);
            config.context_management.strategy = strategy;
            let (tx, mut rx) = mpsc::channel(32);
            let applied = maybe_apply_host_context_compression(
                &mut session,
                &config,
                "test-model",
                &id,
                &[],
                &noop_llm(),
                Some(&tx),
                "pre-turn",
            )
            .await
            .unwrap();
            let statuses = std::iter::from_fn(|| rx.try_recv().ok())
                .filter_map(|event| match event {
                    AgentEvent::ContextCompressionStatus { status, .. } => Some(status),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let count = calls.lock().unwrap().len();
            if field == "archived" {
                assert!(applied && count > 0, "{id} {statuses:?}");
                assert!(session.messages[1].compressed);
                assert_eq!(
                    serde_json::to_value(&session.messages[6..]).unwrap(),
                    serde_json::json!(&before.as_array().unwrap()[6..])
                );
            } else {
                assert_eq!(count, 0, "{id} {statuses:?}");
                assert!(!applied);
                assert!(
                    statuses
                        .iter()
                        .any(|s| s.starts_with("failed_candidate_plan:")),
                    "{id} {statuses:?}"
                );
                assert!(session.compression_events.is_empty());
                assert!(session.conversation_summary.is_none());
                assert_eq!(serde_json::to_value(&session.messages).unwrap(), before);
            }
        }
    }
}

#[tokio::test]
async fn shared_range_infeasible_retained_native_image_skips_summary_generation() {
    let _env = isolate_prompt_safe_env_cache().await;
    let mut session = Session::new("shared-range-native-image", "test-model");
    session.add_message(Message::system("system"));
    session.add_message(Message::user("old requirement"));
    session.add_message(Message::assistant("old response", None));
    session.add_message(original_image_message(
        "latest image",
        "https://example.com/latest.png",
    ));
    session.token_budget = Some(TokenBudget::with_safety_margin(
        32_000,
        1_000,
        BudgetStrategy::default(),
        0,
    ));
    session.force_manual_compression = Some(String::new());
    let before = archive_state(&session);
    let (summary_provider, summary_calls) = prompt_capture_llm();
    let mut config = bounded_compression_config(summary_provider);
    config.context_management.strategy = ContextManagementStrategy::MessageSummary;
    let llm: Arc<dyn LLMProvider> = Arc::new(CountingVisionProvider {
        vision_calls: Arc::new(AtomicUsize::new(0)),
        main_requests: Arc::new(Mutex::new(Vec::new())),
        explicit_native: true,
    });
    let (tx, mut rx) = mpsc::channel(128);
    assert!(!maybe_apply_host_context_compression(
        &mut session,
        &config,
        "test-model",
        "shared-range-native-image",
        &[],
        &llm,
        Some(&tx),
        "pre-turn"
    )
    .await
    .unwrap());
    assert!(summary_calls.lock().unwrap().is_empty());
    assert_eq!(archive_state(&session), before);
    assert!(session.compression_events.is_empty());
    assert!(std::iter::from_fn(|| rx.try_recv().ok()).any(|event| matches!(event,
        AgentEvent::ContextCompressionStatus { status, .. } if status.starts_with("failed_candidate_plan:"))));
}

#[tokio::test]
async fn shared_range_summary_reserves_retained_native_image_cost() {
    assert_summary_reserves_retained_native_image_cost(ContextManagementStrategy::Summary).await;
}

#[tokio::test]
async fn shared_range_message_summary_reserves_retained_native_image_cost() {
    assert_summary_reserves_retained_native_image_cost(ContextManagementStrategy::MessageSummary)
        .await;
}

async fn assert_summary_reserves_retained_native_image_cost(strategy: ContextManagementStrategy) {
    let _env = isolate_prompt_safe_env_cache().await;
    let id = format!("shared-range-native-image-{strategy:?}");
    let mut session = Session::new(&id, "test-model");
    session.add_message(Message::system("system"));
    session.add_message(Message::user("old requirement"));
    session.add_message(Message::assistant(" evidence".repeat(34_000), None));
    let old_image = original_image_message("superseded image", "https://example.com/old.png");
    let old_image_id = old_image.id.clone();
    session.add_message(old_image);
    for _ in 0..3 {
        session.add_message(Message::user("recent requirement"));
        session.add_message(Message::assistant("recent result", None));
    }
    let caption = " latest constraint".repeat(600);
    let latest_image = original_image_message(&caption, "https://example.com/latest.png");
    let latest_image_id = latest_image.id.clone();
    session.add_message(latest_image);
    session.token_budget = Some(TokenBudget::with_safety_margin(
        64_000,
        1_000,
        BudgetStrategy::default(),
        0,
    ));
    session.force_manual_compression = Some(String::new());
    let (summary_provider, calls) =
        bounded_compression_llm_with_limits(BoundedFailureMode::FillFinalTarget, 128_000, 32_000);
    let mut config = bounded_compression_config(summary_provider);
    config.summary_target_ratio = 0.50;
    config.context_management.strategy = strategy;
    let llm: Arc<dyn LLMProvider> = Arc::new(CountingVisionProvider {
        vision_calls: Arc::new(AtomicUsize::new(0)),
        main_requests: Arc::new(Mutex::new(Vec::new())),
        explicit_native: true,
    });
    let applied = maybe_apply_host_context_compression(
        &mut session,
        &config,
        "test-model",
        &id,
        &[],
        &llm,
        None,
        "pre-turn",
    )
    .await
    .unwrap();
    assert!(
        applied,
        "{strategy:?} should fit an image plus a smaller summary"
    );
    let archived: Vec<_> = session
        .messages
        .iter()
        .filter(|m| m.compressed)
        .cloned()
        .collect();
    assert!(archived.iter().any(|m| m.id == old_image_id));
    assert!(session
        .messages
        .iter()
        .any(|m| m.id == latest_image_id && !m.compressed));
    let event = session.compression_events.last().unwrap();
    assert!(event.usage_after_percent <= 25.0);
    assert_eq!(
        event.source_tokens,
        TiktokenTokenCounter::default().count_messages(&archived)
    );
    let calls = calls.lock().unwrap();
    let terminal = calls.last().unwrap();
    assert!(terminal.messages[1].content.contains(&format!(
        "Target approximately {} tokens.",
        event.target_summary_tokens,
    )));
    assert_eq!(terminal.max_output_tokens, 32_000);
    assert!(event.actual_summary_tokens > 1_000);
    assert!(event.fixed_prompt_tokens < 10_000);
}

#[derive(Default)]
struct SmallImageAttachmentReader {
    reads: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl bamboo_agent_core::storage::AttachmentReader for SmallImageAttachmentReader {
    async fn read_attachment(
        &self,
        _session_id: &str,
        attachment_id: &str,
    ) -> io::Result<Option<(Vec<u8>, String)>> {
        use base64::Engine as _;

        self.reads.lock().unwrap().push(attachment_id.to_owned());
        if attachment_id != "tiny" {
            return Ok(None);
        }
        let png = base64::engine::general_purpose::STANDARD
            .decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/C1cAAAAASUVORK5CYII=")
            .unwrap();
        Ok(Some((png, "image/png".into())))
    }
}

#[tokio::test]
async fn shared_range_retained_native_image_uses_stored_original_dimensions() {
    let _env = isolate_prompt_safe_env_cache().await;
    let id = "shared-range-original-attachment";
    let mut session = Session::new(id, "test-model");
    session.add_message(Message::system("system"));
    session.add_message(original_image_message(
        "archive an old missing image",
        "bamboo-attachment://shared-range-original-attachment/missing",
    ));
    session.add_message(Message::assistant("old response", None));
    session.add_message(original_image_message(
        "retain the tiny original",
        "bamboo-attachment://shared-range-original-attachment/tiny",
    ));
    session.token_budget = Some(TokenBudget::with_safety_margin(
        32_000,
        1_000,
        BudgetStrategy::default(),
        0,
    ));
    session.force_manual_compression = Some(String::new());
    let (summary_provider, calls) = prompt_capture_llm();
    let mut config = bounded_compression_config(summary_provider);
    config.context_management.strategy = ContextManagementStrategy::MessageSummary;
    let reader = Arc::new(SmallImageAttachmentReader::default());
    config.attachment_reader = Some(reader.clone());
    assert!(maybe_apply_host_context_compression(
        &mut session,
        &config,
        "test-model",
        id,
        &[],
        &noop_llm(),
        None,
        "pre-turn",
    )
    .await
    .unwrap());
    assert!(!calls.lock().unwrap().is_empty());
    assert!(session.messages[1].compressed);
    assert_eq!(*reader.reads.lock().unwrap(), ["tiny", "tiny"]);
    assert!(
        session
            .compression_events
            .last()
            .unwrap()
            .usage_after_percent
            <= 25.0
    );
}

struct AdoptingSummaryPersistence {
    append_user: bool,
}

#[async_trait::async_trait]
impl RuntimeSessionPersistence for AdoptingSummaryPersistence {
    async fn save_runtime_session(&self, session: &mut Session) -> io::Result<()> {
        if self.append_user {
            session.add_message(Message::user("NEWLY_ADMITTED_USER_REQUIREMENT"));
        } else {
            session.updated_at += chrono::Duration::seconds(1);
        }
        Ok(())
    }
}

#[tokio::test]
async fn shared_range_prepared_reuse_detects_adopted_context_before_main_dispatch() {
    let _env = isolate_prompt_safe_env_cache().await;
    for (append_user, rebuild) in [(false, false), (true, false), (true, true), (false, true)] {
        let id = format!("shared-range-save-{append_user}-{rebuild}");
        let mut session = bounded_compression_session(&id);
        if rebuild {
            let mut event = bamboo_domain::CompressionEvent::new(
                1,
                1,
                82.0,
                12.0,
                10,
                CompressionTriggerType::Auto,
                0.,
                None,
                0,
            );
            event.kind = bamboo_domain::CompressionEventKind::RetrievalWindow;
            let first = session
                .messages
                .iter_mut()
                .find(|message| !matches!(message.role, Role::System))
                .unwrap();
            first.compressed = true;
            first.compressed_by_event_id = Some(event.id.clone());
            session.compression_events.push(event);
        }
        session.token_budget = Some(TokenBudget::with_safety_margin(
            200_000,
            8_000,
            BudgetStrategy::default(),
            2_000,
        ));
        session.add_message(Message::user_with_parts(
            "latest image",
            vec![ContentPart::ImageUrl {
                image_url: ImageUrl {
                    url: "https://example.com/latest.png".into(),
                    detail: None,
                },
            }
            .into()],
        ));
        let (summary_provider, _) = prompt_capture_llm();
        let mut config = bounded_compression_config(summary_provider);
        config.model_name = Some("test-model".into());
        config.persistence = Some(Arc::new(AdoptingSummaryPersistence { append_user }));
        config.image_fallback = Some(ImageFallbackConfig {
            mode: ImageFallbackMode::Vision,
            vision_model: Some("vision-single".into()),
        });
        let vision_calls = Arc::new(AtomicUsize::new(0));
        let main_requests = Arc::new(Mutex::new(Vec::new()));
        let llm: Arc<dyn LLMProvider> = Arc::new(CountingVisionProvider {
            vision_calls: Arc::clone(&vision_calls),
            main_requests: Arc::clone(&main_requests),
            explicit_native: false,
        });
        let (tx, _rx) = mpsc::channel(128);
        if append_user {
            let result = super::super::super::execute_llm_round(
                &mut session,
                &config,
                &llm,
                &tx,
                &tokio_util::sync::CancellationToken::new(),
                &id,
                "test-model",
                &[],
                None,
                None,
                None,
            )
            .await;
            assert!(result
                .err()
                .unwrap()
                .to_string()
                .contains("became stale during persistence"));
            assert!(main_requests.lock().unwrap().is_empty());
            assert!(session
                .messages
                .iter()
                .any(|message| message.content == "NEWLY_ADMITTED_USER_REQUIREMENT"));
        } else {
            // Verify this new summary/persistence handoff independently of the
            // existing final-dispatch ledger checkpoint/reprepare loop.
            let prepared = prepare_round_context(
                &mut session,
                &config,
                "test-model",
                &id,
                &[],
                &llm,
                Some((&tx, &CancellationToken::new())),
            )
            .await
            .unwrap();
            assert!(serde_json::to_string(&prepared.prepared_context.messages)
                .unwrap()
                .contains("VISION_DESCRIPTION_1"));
        }
        assert_eq!(
            session
                .compression_events
                .last()
                .unwrap()
                .rebuilt_from_history,
            rebuild
        );
        assert_eq!(vision_calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn pre_turn_fixed_schema_exceeding_the_input_limit_ends_the_fit_check() {
    let _env = isolate_prompt_safe_env_cache().await;
    for strategy in [
        ContextManagementStrategy::Summary,
        ContextManagementStrategy::MessageSummary,
    ] {
        let mut session = Session::new("no-fit", "test-model");
        for turn in 0..8 {
            session.add_message(Message::user(format!("question {turn}")));
            session.add_message(Message::assistant("answer", None));
        }
        session.add_message(Message::user("current request"));
        session.token_budget = Some(TokenBudget::with_safety_margin(
            32_000,
            1_000,
            BudgetStrategy::default(),
            0,
        ));
        let (provider, calls) = prompt_capture_llm();
        let mut config = bounded_compression_config(provider.clone());
        config.context_management.strategy = strategy;
        let registry = crate::runtime::context_compaction::ContextCompactions::default();
        config.context_compactions = Some(registry.clone());
        let schema = ToolSchema {
            schema_type: "function".into(),
            function: FunctionSchema {
                name: "mandatory-oversized-schema".into(),
                description: " required".repeat(40_000),
                parameters: serde_json::json!({"type":"object","properties":{}}),
            },
        };
        let before = archive_state(&session);
        let result = prepare_round_context(
            &mut session,
            &config,
            "test-model",
            "no-fit",
            &[schema],
            &provider,
            None,
        )
        .await;
        assert!(matches!(result, Err(AgentError::Budget(_))), "{result:?}");
        assert!(calls.lock().unwrap().is_empty());
        assert_eq!(before, archive_state(&session));
        let status = serde_json::to_value(registry.last(&session)).unwrap();
        assert_eq!(
            status["recovery"]["dispatch"], "cannot_fit",
            "{strategy:?} {status}"
        );
        assert_eq!(status["recovery"]["can_compress_less"], false);
    }
}
