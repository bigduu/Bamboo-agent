use super::*;

struct UltraProvider {
    task: PathBuf,
    requests: Mutex<Vec<(Vec<Message>, BTreeSet<String>)>>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}
#[async_trait]
impl LLMProvider for UltraProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        let first = {
            let mut requests = self.requests.lock().unwrap();
            let first = requests.is_empty();
            requests.push((
                messages.to_vec(),
                tools
                    .iter()
                    .map(|tool| tool.function.name.clone())
                    .collect(),
            ));
            first
        };
        let chunks = if first {
            self.entered.notify_one();
            self.release.notified().await;
            vec![
                LLMChunk::ToolCalls(vec![
                    ToolCall::function(
                        "ultra-real-read",
                        "Read",
                        json!({"file_path":self.task}).to_string(),
                    ),
                    ToolCall::function(
                        "ultra-jiandu-recall",
                        "memory",
                        json!({"action":"session_read"}).to_string(),
                    ),
                ]),
                LLMChunk::Done,
            ]
        } else {
            let result = messages
                .iter()
                .find(|message| message.tool_call_id.as_deref() == Some("ultra-real-read"))
                .expect("actual allowed Root Read must return to the provider");
            assert_eq!(result.tool_success, Some(true), "{}", result.content);
            assert!(result.content.contains("ULTRA_VERIFIED_TASK"));
            let recalled = messages
                .iter()
                .find(|message| message.tool_call_id.as_deref() == Some("ultra-jiandu-recall"))
                .expect("the Jiandu recall must return to the provider");
            assert_eq!(recalled.tool_success, Some(true), "{}", recalled.content);
            assert!(recalled.content.contains("JIANDU_ROOT_RECALL_NOTE"));
            vec![
                LLMChunk::Token("Ultra verified the local task".into()),
                LLMChunk::Done,
            ]
        };
        Ok(Box::pin(futures::stream::iter(chunks.into_iter().map(Ok))))
    }
}
fn ultra_provider(home: &Path) -> Arc<UltraProvider> {
    let task = home.join("ultra-task.txt");
    std::fs::write(&task, "ULTRA_VERIFIED_TASK").unwrap();
    Arc::new(UltraProvider {
        task,
        requests: Mutex::default(),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    })
}
async fn reserve_root(
    state: &web::Data<AppState>,
    provider: &UltraProvider,
    id: &str,
) -> Arc<NativeExecutor> {
    bindings()
        .lock()
        .unwrap()
        .insert(id.into(), std::sync::Weak::new());
    let mut request =
        json!({"session_id":id,"message":"Verify the local task","model":"test-model"});
    if state.storage.load_session(id).await.unwrap().is_none() {
        request["thinking_mode"] = "ultra".into();
    }
    let (status, body) = http(state, "/api/v1/chat", request).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let root = state.storage.expect_session(id).await;
    assert!(registered_main(&root));
    assert_eq!(body["status"], "started", "{body}");
    bamboo_infrastructure::test_support::within_secs(30, provider.entered.notified()).await;
    let executor = bindings()
        .lock()
        .unwrap()
        .remove(id)
        .unwrap()
        .upgrade()
        .expect("actual Ultra execution must bind the finite Server host");
    assert_eq!(
        executor.run.reservation_id,
        body["run_id"].as_str().unwrap()
    );
    let current = executor.run.current.read().unwrap();
    assert!(current.execution_id.is_some() && current.current_input_id.is_some());
    drop(current);
    executor
}

// Pause at the actual provider boundary so each delivery is admitted on
// the next round of one HTTP execution, without replacing the registry.
struct InputProbe {
    mode: bamboo_domain::CapabilityLoadingMode,
    requests: tokio::sync::mpsc::UnboundedSender<(
        BTreeSet<String>,
        tokio::sync::oneshot::Sender<LLMChunk>,
    )>,
}

#[async_trait]
impl LLMProvider for InputProbe {
    async fn capability_loading_mode(
        &self,
        _: &str,
        _: Option<&str>,
    ) -> bamboo_domain::CapabilityLoadingMode {
        self.mode
    }

    async fn chat_stream(
        &self,
        _: &[Message],
        tools: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        let names = tools.iter().map(|t| t.function.name.clone()).collect();
        let (send, receive) = tokio::sync::oneshot::channel();
        self.requests.send((names, send)).unwrap();
        let reply = receive.await.unwrap();
        Ok(Box::pin(futures::stream::iter([
            Ok(reply),
            Ok(LLMChunk::Done),
        ])))
    }
}

#[actix_web::test]
async fn native_skill_schemas_follow_current_input_in_full_and_fallback_requests() {
    use bamboo_domain::{
        CapabilityLoadingMode, SessionMessageContent, SessionMessageId, SessionRuntimeInstruction,
        DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
    };
    use bamboo_infrastructure::test_support::within_secs;

    let _proof = HTTP_PROOF.lock().await;
    for (id, mode) in [
        (
            "native-input-full",
            CapabilityLoadingMode::LegacyFullCatalog,
        ),
        (
            "native-input-fallback",
            CapabilityLoadingMode::StickyFallback,
        ),
    ] {
        let home = tempfile::tempdir().unwrap();
        write_skill(home.path(), "native-proof", true);
        let (requests, mut incoming) = tokio::sync::mpsc::unbounded_channel();
        let state = state(home.path(), Arc::new(InputProbe { mode, requests })).await;
        seed(&state, id).await;
        let birth = state.storage.expect_session(id).await.created_at;
        bindings()
            .lock()
            .unwrap()
            .insert(id.into(), std::sync::Weak::new());
        let (status, receipt) = http(&state, "/api/v1/chat", json!({
            "session_id":id,"message":"Inspect the local proof files", "workspace_path":home.path()
        })).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");

        let next = SessionMessageEnvelope::user_input(id, "Inspect the next proof");
        for round in 0..3 {
            let (names, reply) = within_secs(30, incoming.recv()).await.unwrap();
            let executor = bindings().lock().unwrap()[id].upgrade().unwrap();
            assert_eq!(
                executor.run.reservation_id,
                receipt["run_id"].as_str().unwrap()
            );
            assert!(
                executor.owns_exact_tool("skills_list") && executor.owns_exact_tool("skills_read")
            );
            let input = executor
                .run
                .current
                .read()
                .unwrap()
                .current_input_id
                .clone();
            let expected = round != 1;
            assert_eq!(input.is_some(), expected, "{id} round {round}");
            if round == 2 {
                assert_eq!(input.as_deref(), Some(next.id.as_str()));
            }
            assert_eq!(
                names.contains(DISCOVERY_CONTROL_FALLBACK_TOOL_NAME),
                mode == CapabilityLoadingMode::StickyFallback
            );
            for name in ["skills_list", "skills_read"] {
                assert_eq!(names.contains(name), expected, "{id} round {round}: {name}");
            }
            if round == 0 {
                let notice = SessionMessageEnvelope::runtime_instruction(
                    SessionMessageId::stable("skill-input-test", &json!(id)),
                    "fixture".into(),
                    id.into(),
                    SessionRuntimeInstruction::with_content(
                        "fixture_notice".into(),
                        SessionMessageContent::text("Unrelated runtime notice"),
                        None,
                    ),
                    chrono::Utc::now(),
                    None,
                );
                state
                    .session_inbox
                    .trigger_runtime_for_target(&notice, birth)
                    .await
                    .unwrap();
            } else if round == 1 {
                state
                    .session_inbox
                    .deliver_with_activation_intent(
                        &next,
                        bamboo_domain::SessionActivationPolicy::RespectSpecificWait,
                        None,
                    )
                    .await
                    .unwrap();
            } else {
                reply
                    .send(LLMChunk::Token("Inspection complete".into()))
                    .unwrap();
                break;
            }
            let path = home.path().join(format!("proof-{round}.txt"));
            std::fs::write(&path, format!("local proof {round}")).unwrap();
            reply
                .send(LLMChunk::ToolCalls(vec![ToolCall::function(
                    format!("input-read-{round}"),
                    "Read",
                    json!({"file_path":path}).to_string(),
                )]))
                .unwrap();
        }
        bindings().lock().unwrap().remove(id);
        assert!(matches!(done(&state, id).await, AgentStatus::Completed));
    }
}

#[actix_web::test]
async fn native_skill_tools_explain_missing_current_user() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    write_skill(home.path(), "native-proof", true);
    let provider = ultra_provider(home.path());
    let state = state(home.path(), provider.clone()).await;
    let id = "native-skills-missing-user";
    seed(&state, id).await;
    let executor = reserve_root(&state, &provider, id).await;
    let execution_id = executor
        .run
        .current
        .read()
        .unwrap()
        .execution_id
        .clone()
        .unwrap();
    let host = NativeHost {
        run: executor.run.clone(),
    };
    host.observe_current_inputs(id, &execution_id, None)
        .unwrap();

    let available = executor.list_tools();
    let mut results = Vec::new();
    for (name, args) in [
        ("skills_list", json!({})),
        ("skills_read", json!({"package":"native-proof"})),
    ] {
        let call = ToolCall::function(format!("missing-user-{name}"), name, args.to_string());
        let result = executor
            .execute_with_context(
                &call,
                ToolExecutionContext {
                    session_id: Some(id),
                    ..ToolExecutionContext::none(&call.id)
                },
            )
            .await;
        results.push((name, result));
    }
    let (status, body) = http(&state, &format!("/api/v1/sessions/{id}/stop"), json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(matches!(done(&state, id).await, AgentStatus::Cancelled));
    for (name, result) in results {
        let error = result.expect_err("Skill tools require an active User input");
        assert!(
            error.to_string().contains("Wait for a new User request"),
            "{name}: {error}"
        );
        assert!(!available.iter().any(|tool| tool.function.name == name));
    }
}

#[actix_web::test]
async fn native_http_ultra_shares_standard_inventory_and_executes_jiandu_recall() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    write_skill(home.path(), "native-proof", true);
    let provider = ultra_provider(home.path());
    let state = state(home.path(), provider.clone()).await;
    let mut standard_inventory = None;
    for ultra in [false, true] {
        let id = if ultra {
            "ultra-memory-root"
        } else {
            "standard-memory-root"
        };
        let mut root = Session::new(id, "test-model");
        root.set_root_orchestration_only(ultra).unwrap();
        root.title_generated = true;
        state.storage.save_session(&root).await.unwrap();
        state
            .memory_store
            .write_session_topic(
                id,
                bamboo_memory::memory_store::DEFAULT_SESSION_TOPIC,
                "JIANDU_ROOT_RECALL_NOTE",
            )
            .await
            .unwrap();
        let executor = reserve_root(&state, &provider, id).await;
        assert_eq!(executor.run.policy.thinking_mode, root.root_thinking_mode());
        for name in [
            "Read",
            "Write",
            "exec_command",
            "memory",
            "skills_list",
            "skills_read",
        ] {
            assert!(executor.owns_exact_tool(name), "{name}");
        }
        for name in ["load_skill", "read_skill_resource"] {
            assert!(executor.exact_tool_owner(name).is_none(), "{name}");
        }
        let (messages, inventory) = provider.requests.lock().unwrap()[0].clone();
        for name in ["memory", "skills_list", "skills_read", "session_loop"] {
            assert!(inventory.contains(name), "{name}");
        }
        assert!(!inventory.contains("work_dispatch"));
        assert!(messages
            .iter()
            .all(|message| !message.content.contains("JIANDU_ROOT_RECALL_NOTE")));
        if let Some(standard) = &standard_inventory {
            assert_eq!(&inventory, standard);
        } else {
            standard_inventory = Some(inventory);
        }
        provider.release.notify_one();
        assert!(matches!(done(&state, id).await, AgentStatus::Completed));
        assert!(!executor.run.live.load(Ordering::Acquire));
        let finished = state.storage.expect_session(id).await;
        assert!(finished.messages.iter().any(|message| {
            message.tool_call_id.as_deref() == Some("ultra-jiandu-recall")
                && message.tool_success == Some(true)
                && message.content.contains("JIANDU_ROOT_RECALL_NOTE")
        }));
        provider.requests.lock().unwrap().clear();
    }
}

#[actix_web::test]
async fn native_http_ultra_executes_the_selected_skill() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let expected = write_skill(home.path(), "native-proof", false);
    let provider = provider(home.path(), 4096, false);
    let state = state(home.path(), provider.clone()).await;
    let id = "ultra-selected-skill";
    let mut root = Session::new(id, "test-model");
    root.set_root_orchestration_only(true).unwrap();
    root.title_generated = true;
    state.storage.save_session(&root).await.unwrap();
    let (status, receipt) = http(
        &state,
        "/__test/chat/admit",
        json!({
            "session_id":id,"message":"Use the selected Skill","workspace_path":home.path(),
            "workflow_selection":selection(&state,"native-proof").await,
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{receipt}");
    let input_id = receipt["message_id"].as_str().unwrap();
    assert!(state
        .session_inbox
        .inspect(id)
        .await
        .unwrap()
        .activation_pending());
    let current = state.storage.expect_session(id).await;
    assert!(current
        .messages
        .iter()
        .all(|message| message.id != input_id));
    assert_eq!(
        current.root_tool_authority_revision,
        root.root_tool_authority_revision
    );
    assert!(provider.trace.lock().unwrap().requests.is_empty());

    let (status, body) = http(
        &state,
        "/api/v1/chat",
        json!({"action":"resume","session_id":id}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert!(matches!(done(&state, id).await, AgentStatus::Completed));
    let trace = provider.trace.lock().unwrap();
    assert!(trace.failures.is_empty(), "{:?}", trace.failures);
    assert!(trace.task_completed);
    assert_eq!(
        trace.contents[&("native-proof".into(), "SKILL.md".into())],
        expected
    );
    let actual_user = trace.requests[0].iter().find(|m| m.id == input_id).unwrap();
    assert!(actual_user.content.contains("Explicit Skill"));
}

#[actix_web::test]
async fn native_http_ultra_fences_durable_mode_changes_and_inerts_old_instruction_state() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    write_skill(home.path(), "native-proof", true);
    let provider = ultra_provider(home.path());
    let state = state(home.path(), provider.clone()).await;
    let id = "ultra-legacy-and-revocation";
    let mut root = Session::new(id, "test-model");
    root.set_root_orchestration_only(true).unwrap();
    root.title_generated = true;
    for (key, value) in [
        ("skill_runtime_selected_skill_ids", "[\"native-proof\"]"),
        ("skill_runtime_selection_source", "explicit"),
        (
            "skill_runtime_last_load_summary",
            "OLD_SKILL_BYTES_MUST_STAY_INERT",
        ),
    ] {
        root.metadata.insert(key.into(), value.into());
    }
    state.storage.save_session(&root).await.unwrap();
    let executor = reserve_root(&state, &provider, id).await;
    let durable = state.storage.expect_session(id).await;
    assert_eq!(
        durable.metadata["skill_runtime_selection_source"],
        "explicit"
    );
    assert!(provider.requests.lock().unwrap()[0]
        .0
        .iter()
        .all(
            |message| !message.content.contains("OLD_SKILL_BYTES_MUST_STAY_INERT")
                && !message
                    .content
                    .contains("Required Explicit Workflow Activation")
        ));
    let mut forged = durable.clone();
    forged.root_orchestration_only = false;
    assert!(
        executor
            .run
            .policy
            .check_execution_session(&forged)
            .is_err(),
        "same-revision mode changes cannot pass the captured host fence"
    );
    executor.run.check_ordinary_durable_session().await.unwrap();
    let epoch = durable.root_mode_transition_epoch;
    let operation = format!(
        "/api/v1/sessions/{id}/root-mode-operations/{epoch}:{}",
        uuid::Uuid::new_v4()
    );
    let (status, body) = http(
        &state,
        &operation,
        json!({
            "birth_token":durable.root_mode_birth_token(),
            "expected_epoch":epoch,
            "thinking_mode":"standard",
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "committed");
    assert!(
        body["root_tool_authority_revision"].as_u64().unwrap() > executor.run.policy.root_revision
    );
    assert!(executor.run.check_ordinary_durable_session().await.is_err());
    let (status, body) = http(&state, &format!("/api/v1/sessions/{id}/stop"), json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    provider.release.notify_one();
    assert!(matches!(done(&state, id).await, AgentStatus::Cancelled));
    assert!(executor.run.check_live().is_err());
}
