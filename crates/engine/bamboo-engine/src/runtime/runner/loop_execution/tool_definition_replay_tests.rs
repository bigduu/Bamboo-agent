mod definition_replay {
    use super::*;
    use bamboo_agent_core::tools::{ToolExecutor, ToolResult, ToolSchema};
    use bamboo_domain::CapabilityLoadingMode::{Progressive, StickyFallback};
    use bamboo_llm::providers::common::openai_responses::{
        build_responses_body_with_capability_loading, loaded_tool_to_responses_json,
        ResponsesToolSearchExecution,
    };
    use serde_json::json;
    use std::sync::atomic::Ordering::SeqCst;

    struct Registry {
        definitions: [ToolSchema; 2],
        revision: AtomicUsize,
        executed: AtomicUsize,
    }

    impl Registry {
        fn new(lossy: bool) -> Self {
            let mut a = loading_test_schema_with_description("lookup", "Find an order");
            a.function.parameters = json!({"type":"object","properties":{
                "order":{"type":"string"},"region":{"type":"string"}
            }});
            let mut b = a.clone();
            if lossy {
                a.function.parameters["oneOf"] = json!([{"required":["order"]}]);
                b.function.parameters["oneOf"] = json!([{"required":["region"]}]);
                assert_eq!(
                    loaded_tool_to_responses_json(&a),
                    loaded_tool_to_responses_json(&b)
                );
            } else {
                b.function.description = "Find an order by region".into();
                b.function.parameters["required"] = json!(["region"]);
            }
            Self {
                definitions: [a, b],
                revision: AtomicUsize::new(0),
                executed: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait::async_trait]
    impl ToolExecutor for Registry {
        fn list_tools(&self) -> Vec<ToolSchema> {
            vec![
                self.definitions[self.revision.load(SeqCst)].clone(),
                loading_test_schema("hidden_lookup"),
            ]
        }

        async fn execute(
            &self,
            call: &ToolCall,
        ) -> bamboo_agent_core::tools::executor::Result<ToolResult> {
            let index = self.executed.fetch_add(1, SeqCst);
            assert_eq!(index, self.revision.load(SeqCst));
            assert_eq!(call.function.name, "lookup");
            assert_eq!(
                call.id,
                ["call_a", "call_b"][index],
                "stale call reached the executor"
            );
            Ok(ToolResult::text(true, ["result_a", "result_b"][index]))
        }
    }

    struct ReplayProvider {
        mode: CapabilityLoadingMode,
        next: AtomicUsize,
        registry: Arc<Registry>,
    }

    impl ReplayProvider {
        fn response(&self, step: usize) -> LLMStream {
            let action = match step {
                0 | 4 => {
                    let id = if step == 0 { "search_a" } else { "search_b" };
                    if self.mode == Progressive {
                        LLMChunk::ProviderTranscriptItem(native_client_search_item_for(
                            id, "lookup",
                        ))
                    } else {
                        LLMChunk::ToolCalls(vec![activation_call(
                            id,
                            bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
                            r#"{"query":"lookup","limit":1}"#,
                        )])
                    }
                }
                1 => LLMChunk::ToolCalls(vec![activation_call(
                    "call_a",
                    "lookup",
                    r#"{"order":"one"}"#,
                )]),
                3 => LLMChunk::ToolCalls(vec![activation_call(
                    "stale",
                    "lookup",
                    r#"{"region":"two"}"#,
                )]),
                5 => LLMChunk::ToolCalls(vec![activation_call(
                    "call_b",
                    "lookup",
                    r#"{"region":"two"}"#,
                )]),
                2 | 6 => LLMChunk::Token("done".to_string()),
                _ => panic!("unexpected request {step}"),
            };
            Box::pin(stream::iter(vec![Ok(action), Ok(LLMChunk::Done)]))
        }

        fn assert_execution_count(&self, step: usize) {
            assert_eq!(
                self.registry.executed.load(SeqCst),
                match step {
                    0 | 1 => 0,
                    2..=5 => 1,
                    6 => 2,
                    _ => panic!("unexpected request {step}"),
                }
            );
        }
    }

    #[async_trait::async_trait]
    impl LLMProvider for ReplayProvider {
        async fn capability_loading_mode(&self, _: &str, _: Option<&str>) -> CapabilityLoadingMode {
            self.mode
        }

        async fn uses_client_tool_search(&self) -> bool {
            self.mode == Progressive
        }

        async fn provider_visible_tool_footprint(
            &self,
            ir: &bamboo_llm::PromptIR,
            tools: &[ToolSchema],
            model: &str,
            required: Option<&str>,
        ) -> Result<bamboo_llm::ProviderVisibleToolFootprint, LLMError> {
            if self.mode == Progressive {
                CodexNativeSearchLoopProvider {
                    calls: AtomicUsize::new(0),
                }
                .provider_visible_tool_footprint(ir, tools, model, required)
                .await
            } else {
                CodexSearchLoopProvider {
                    calls: AtomicUsize::new(0),
                }
                .provider_visible_tool_footprint(ir, tools, model, required)
                .await
            }
        }

        async fn chat_stream(
            &self,
            messages: &[Message],
            tools: &[ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            assert_eq!(self.mode, StickyFallback);
            let step = self.next.fetch_add(1, SeqCst);
            self.assert_execution_count(step);
            assert!(tools.iter().all(|s| s.function.name != "hidden_lookup"));
            assert!(tools
                .iter()
                .any(|s| s.function.name == "discover_capabilities"));
            let active = tools.iter().find(|s| s.function.name == "lookup");
            match step {
                1 | 2 => assert_eq!(json!(active.unwrap()), json!(self.registry.definitions[0])),
                5 | 6 => assert_eq!(json!(active.unwrap()), json!(self.registry.definitions[1])),
                _ => assert!(
                    active.is_none(),
                    "definition exposed before search at step {step}"
                ),
            }
            if step == 4 {
                assert!(messages
                    .iter()
                    .any(|m| m.tool_call_id.as_deref() == Some("stale")
                        && m.content.contains("not callable")));
            }
            Ok(self.response(step))
        }

        async fn chat_stream_ir(
            &self,
            ir: &bamboo_llm::PromptIR,
            tools: &[ToolSchema],
            max: Option<u32>,
            model: &str,
            _: Option<&bamboo_llm::LLMRequestOptions>,
        ) -> Result<LLMStream, LLMError> {
            if self.mode == StickyFallback {
                return self.chat_stream(&ir.flatten(), tools, max, model).await;
            }
            let step = self.next.fetch_add(1, SeqCst);
            self.assert_execution_count(step);
            let options = ir.responses_request_options(None);
            let body = build_responses_body_with_capability_loading(
                model,
                &ir.flatten(),
                tools,
                None,
                None,
                Some(&options),
                None,
                None,
                Progressive,
                ResponsesToolSearchExecution::Client,
            );
            assert!(!body.to_string().contains("definition_receipts"));
            let initial = body["tools"].as_array().unwrap();
            assert!(initial
                .iter()
                .any(|t| t["type"] == "tool_search" && t["execution"] == "client"));
            assert!(initial
                .iter()
                .all(|t| t["name"] != "lookup" && t["name"] != "hidden_lookup"));
            let input = body["input"].as_array().unwrap();
            let outputs = input
                .iter()
                .filter(|t| t["type"] == "tool_search_output")
                .collect::<Vec<_>>();
            assert_eq!(
                outputs.len(),
                match step {
                    0 => 0,
                    1..=4 => 1,
                    _ => 2,
                },
                "step {step}, active transcript groups {}",
                ir.provider_transcript_groups.len()
            );
            for (index, output) in outputs.iter().enumerate() {
                assert_eq!(output["call_id"], ["search_a", "search_b"][index]);
                assert_eq!(
                    output["tools"],
                    json!([loaded_tool_to_responses_json(
                        &self.registry.definitions[index]
                    )])
                );
            }
            if step == 4 {
                assert!(input
                    .iter()
                    .any(|t| t["call_id"] == "stale"
                        && t["output"].to_string().contains("not callable")));
            }
            Ok(self.response(step))
        }
    }

    async fn run(
        session: &mut Session,
        mode: CapabilityLoadingMode,
        registry: Arc<Registry>,
        storage: Arc<dyn Storage>,
        start: usize,
    ) {
        let model = if mode == Progressive {
            "gpt-5.6"
        } else {
            "model"
        };
        let provider = Arc::new(ReplayProvider {
            mode,
            next: AtomicUsize::new(start),
            registry: registry.clone(),
        });
        let mut config = AgentLoopConfig {
            disabled_tools: std::collections::BTreeSet::from(["hidden_lookup".to_string()]),
            provider_name: Some("definition-fixture".into()),
            provider_type: (mode == Progressive).then(|| "openai".into()),
            model_name: Some(model.into()),
            storage: Some(storage.clone()),
            persistence: Some(Arc::new(TestPersistence(storage))),
            ..delegation_loop_config()
        };
        let (tx, _rx) = tokio::sync::mpsc::channel(256);
        let mut state = e2e_loop_state(&session.id);
        state.model_name = model.to_string();
        assert!(super::super::run_pipeline(
            session,
            &tx,
            provider.clone(),
            registry,
            &tokio_util::sync::CancellationToken::new(),
            &mut config,
            &mut state
        )
        .await
        .unwrap());
        assert_eq!(provider.next.load(SeqCst), if start == 0 { 3 } else { 7 });
    }

    async fn replay(mode: CapabilityLoadingMode, lossy: bool) {
        let registry = Arc::new(Registry::new(lossy));
        let mut session = Session::new(
            "definition-round",
            if mode == Progressive {
                "gpt-5.6"
            } else {
                "model"
            },
        );
        let storage = Arc::new(TestStorage::default());
        let callable = |s: &Session, catalog: &[ToolSchema]| {
            effective_callable_set_for_round(s, catalog, mode).contains_execution_name("lookup")
        };
        assert!(!callable(&session, &registry.list_tools()));
        session.add_message(Message::user("Find order one"));
        storage.save_session(&session).await.unwrap();
        run(&mut session, mode, registry.clone(), storage.clone(), 0).await;
        assert_eq!(registry.executed.load(SeqCst), 1);
        let checkpoint = storage.load_session(&session.id).await.unwrap().unwrap();
        assert!(callable(&checkpoint, &registry.definitions[..1]));
        assert!(!callable(&checkpoint, &registry.definitions[1..]));
        assert!(!callable(&checkpoint, &[]));
        let mut alias = registry.definitions[0].clone();
        alias.function.name = "Lookup".into();
        assert!(
            !effective_callable_set_for_round(&checkpoint, &[alias], mode)
                .contains_execution_name("Lookup")
        );
        storage.save_session(&session).await.unwrap();
        drop(session);
        let saved = storage
            .load_session("definition-round")
            .await
            .unwrap()
            .unwrap();
        let mut restored: Session =
            serde_json::from_slice(&serde_json::to_vec(&saved).unwrap()).unwrap();
        assert!(callable(&restored, &registry.definitions[..1]));
        registry.revision.store(1, SeqCst);
        assert!(!callable(&restored, &registry.list_tools()));
        restored.add_message(Message::user("Find an order in region two"));
        storage.save_session(&restored).await.unwrap();
        run(&mut restored, mode, registry.clone(), storage, 3).await;
        assert_eq!(registry.executed.load(SeqCst), 2);
        assert!(!callable(&restored, &registry.definitions[..1]));
        assert!(callable(&restored, &registry.definitions[1..]));
        assert!(restored
            .messages
            .iter()
            .any(|m| m.tool_call_id.as_deref() == Some("stale")
                && m.tool_success == Some(false)
                && m.content.contains("not callable")));
        if mode == Progressive {
            let mut pruned = restored.clone();
            pruned
                .messages
                .retain(|m| m.role != bamboo_agent_core::Role::Assistant);
            assert!(pruned.prune_provider_transcript() > 0);
            assert!(!callable(&pruned, &registry.definitions[1..]));
            let mut switched = restored.clone();
            switched
                .activate_provider_transcript_route(
                    bamboo_domain::ProviderFamily::OpenAi,
                    bamboo_domain::ProviderProtocol::OpenAiResponsesV1,
                    &"f".repeat(64),
                )
                .unwrap();
            assert!(!callable(&switched, &registry.definitions[1..]));
        } else {
            let first = restored
                .messages
                .iter()
                .find(|m| m.tool_call_id.as_deref() == Some("search_a"))
                .unwrap();
            assert_eq!(
                sticky_result_definition_values(first).unwrap(),
                vec![json!(registry.definitions[0])]
            );
            restored
                .messages
                .retain(|m| m.tool_call_id.as_deref() != Some("search_a"));
            assert!(callable(&restored, &registry.definitions[1..]));
            let mut invalid = restored.clone();
            let last = invalid
                .messages
                .iter_mut()
                .find(|m| m.tool_call_id.as_deref() == Some("search_b"))
                .unwrap();
            last.tool_success = Some(false);
            assert!(!callable(&invalid, &registry.definitions[1..]));
        }
        restored.reset_model_context_epoch(
            bamboo_domain::session::model_context::ModelContextResetReason::Compression,
        );
        // Sticky results are retained as message pairs across a native epoch reset.
        assert_eq!(
            callable(&restored, &registry.definitions[1..]),
            mode == StickyFallback
        );
        restored.messages.clear();
        assert!(!callable(&restored, &registry.definitions[1..]));
    }

    #[test]
    fn scoped_workflow_result_cannot_enable_any_other_workflow() {
        let mut session = Session::new("workflow-replay", "model");
        let generic = loading_test_schema("workflow_run");
        let mut scoped = generic.clone();
        scoped.function.parameters = json!({"type":"object","properties":{
            "workflow_id":{"enum":["review"]},"revision":{"enum":[7]}
        }});
        let mut replacement = scoped.clone();
        replacement.function.parameters["properties"]["workflow_id"]["enum"] = json!(["deploy"]);
        session.add_message(Message::assistant(
            "",
            Some(vec![activation_call(
                "find_workflow",
                "discover_capabilities",
                r#"{"query":"review","kinds":["workflow"]}"#,
            )]),
        ));
        session.add_message(sticky_fallback_tool_result(
            "find_workflow",
            format!("<loaded_tools>{}</loaded_tools>", json!({"tools":[scoped]})),
            true,
            &["workflow_run".into()],
        ));
        let callable = |s: &ToolSchema| {
            effective_callable_set_for_round(&session, std::slice::from_ref(s), StickyFallback)
                .contains_execution_name("workflow_run")
        };
        assert!(callable(&scoped));
        assert!(!callable(&generic));
        assert!(!callable(&replacement));
        assert_eq!(
            sticky_fallback_definition_delta(&session, std::slice::from_ref(&generic)).unwrap(),
            vec![json!(generic)]
        );
    }

    #[tokio::test]
    async fn native_replacement_after_restart_requires_rediscovery() {
        replay(Progressive, true).await;
        replay(Progressive, false).await;
    }

    #[tokio::test]
    async fn sticky_replacement_after_restart_requires_rediscovery() {
        replay(StickyFallback, false).await;
        replay(StickyFallback, true).await;
    }
}
