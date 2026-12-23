use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
};

use actix_web::{http::StatusCode, test, web, App};
use bamboo_agent_core::{tools::ToolSchema, Message, Session};
use bamboo_config::ContextManagementStrategy;
use bamboo_domain::{
    ActorActivationFinish, CompressionEventKind, CompressionTriggerType, FunctionCall,
    ProviderFamily, ProviderModelRef, ProviderProtocol, ProviderTranscriptAuthor,
    ProviderTranscriptItem, ProviderTranscriptOrigin, ProviderTranscriptResetReason, ToolCall,
};
use bamboo_engine::execution::reserve_session_preparation;
use bamboo_engine::session_app::repository::SessionAccess;
use bamboo_llm::{Config, LLMChunk, LLMError, LLMProvider, LLMStream, ProviderRegistry};
use serde_json::{json, Value};

use bamboo_server::{routes::agent_routes, AppState};

const PROVIDER: &str = "compact-fixture";
const CHAT: &str = "compact-chat";
const SUMMARY: &str = "compact-summary";
const WINDOW: u32 = 256_000;
const HOOK_INSTRUCTION: &str = "Retain the synthetic compaction fixture marker";
const ID: &str = "compact-ordinary";
const ENDPOINT: &str = "/api/v1/sessions/compact-ordinary/compact";

#[derive(Default)]
struct SummaryOnly {
    oldest_prose: AtomicBool,
    history_maps: AtomicUsize,
    large_reduce: AtomicBool,
    pause_reduce: AtomicBool,
    review_calls: AtomicUsize,
    pause_review: AtomicBool,
    invalid_review: AtomicBool,
    summaries: AtomicUsize,
    chat_turns: AtomicUsize,
    supervisor: AtomicBool,
    hook_instruction_seen: AtomicBool,
    fail_once: AtomicBool,
    reject_effort: AtomicBool,
    return_empty_summary: AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl LLMProvider for SummaryOnly {
    async fn chat_stream(
        &self,
        messages: &[Message],
        _tools: &[ToolSchema],
        _max_tokens: Option<u32>,
        model: &str,
    ) -> Result<LLMStream, LLMError> {
        if model != SUMMARY {
            self.chat_turns.fetch_add(1, Ordering::SeqCst);
            if self.supervisor.load(Ordering::SeqCst) && model == CHAT {
                return Ok(Box::pin(futures::stream::iter([
                    Ok(LLMChunk::Token("Checked the previous turn.".into())),
                    Ok(LLMChunk::Done),
                ])));
            }
            return Err(LLMError::Api("Unexpected ordinary model turn".into()));
        }
        if messages[0]
            .content
            .starts_with("You are an independent bilingual reviewer")
        {
            self.review_calls.fetch_add(1, Ordering::SeqCst);
            assert!(_tools.is_empty() && messages.len() == 2);
            let data: Value = serde_json::from_str(&messages[1].content).unwrap();
            assert_eq!(
                data["users"],
                json!([{"source":0, "text":"Wait for approval before release. PROOF-713."}])
            );
            assert!(!messages[1].content.contains("Source checks"));
            if self.pause_review.swap(false, Ordering::SeqCst) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            let body = if self.invalid_review.swap(false, Ordering::SeqCst) {
                "private malformed provider output".into()
            } else {
                json!({"findings":[{"kind":"condition_lost","source":0,"original":"Wait for approval","summary":null}]}).to_string()
            };
            return Ok(Box::pin(futures::stream::iter([
                Ok(LLMChunk::ReasoningToken("private thinking".into())),
                Ok(LLMChunk::Token(body)),
                Ok(LLMChunk::Done),
            ])));
        }
        self.summaries.fetch_add(1, Ordering::SeqCst);
        if messages[0].content.starts_with("You are the map stage")
            && messages.iter().any(|m| {
                m.content.contains("Completed turn ") || m.content.contains(" context context")
            })
        {
            self.history_maps.fetch_add(1, Ordering::SeqCst);
        }
        for message in messages {
            if message.content.contains("Turn 0 context") {
                self.oldest_prose.store(true, Ordering::SeqCst);
            }
        }
        if messages
            .iter()
            .any(|message| message.content.contains(HOOK_INSTRUCTION))
        {
            self.hook_instruction_seen.store(true, Ordering::SeqCst);
        }
        if self.fail_once.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
            return Err(LLMError::Api("Synthetic summarization failure".into()));
        }
        if self.reject_effort.load(Ordering::SeqCst) {
            return Err(LLMError::Api(
                "Gemini does not support reasoning effort none for private-route".into(),
            ));
        }
        if self.return_empty_summary.load(Ordering::SeqCst) {
            return Ok(Box::pin(futures::stream::iter([Ok(LLMChunk::Done)])));
        }
        if messages.iter().any(|m| {
            m.content.contains("final reduce stage") || m.content.contains("multipart final stage")
        }) && self.pause_reduce.swap(false, Ordering::SeqCst)
        {
            self.entered.notify_one();
            self.release.notified().await;
        }
        if self.large_reduce.load(Ordering::SeqCst)
            && messages
                .iter()
                .any(|m| m.content.contains("final reduce stage"))
        {
            return Ok(Box::pin(futures::stream::iter([
                Ok(LLMChunk::Token(" result".repeat(
                    if self.supervisor.load(Ordering::SeqCst) {
                        70_000
                    } else {
                        3_500
                    },
                ))),
                Ok(LLMChunk::Done),
            ])));
        }
        Ok(Box::pin(futures::stream::iter([
            Ok(LLMChunk::Token(
                "The previous turns collected supporting context.".into(),
            )),
            Ok(LLMChunk::Done),
        ])))
    }
}

async fn fixture(
    strategy: ContextManagementStrategy,
) -> (
    tempfile::TempDir,
    web::Data<AppState>,
    Arc<SummaryOnly>,
    Session,
) {
    history_fixture(strategy, false).await
}

async fn history_fixture(
    strategy: ContextManagementStrategy,
    human: bool,
) -> (
    tempfile::TempDir,
    web::Data<AppState>,
    Arc<SummaryOnly>,
    Session,
) {
    fixture_with_limit(strategy, human, 4096).await
}

async fn fixture_with_limit(
    strategy: ContextManagementStrategy,
    human: bool,
    summary_output: u32,
) -> (
    tempfile::TempDir,
    web::Data<AppState>,
    Arc<SummaryOnly>,
    Session,
) {
    let home = tempfile::tempdir().unwrap();
    let mut config = Config::from_data_dir(Some(home.path().into()));
    config.provider = PROVIDER.into();
    config.defaults = Some(
        serde_json::from_value(json!({
            "chat": { "provider": PROVIDER, "model": CHAT },
            "task_summary": { "provider": PROVIDER, "model": SUMMARY },
        }))
        .unwrap(),
    );
    config.context_management.strategy = strategy;
    config
        .context_management
        .retrieval_window
        .min_recent_user_turns = 2;
    if cfg!(unix) {
        config.lifecycle_hooks = bamboo_config::LifecycleHooksConfig {
            enabled: true,
            pre_compact: vec![bamboo_config::LifecycleHookGroup {
                hooks: vec![bamboo_config::LifecycleHookHandler::Command {
                    command: format!(
                        r#"printf '%s' '{{"additional_context":"{HOOK_INSTRUCTION}"}}'"#
                    ),
                    timeout_ms: 1_000,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
    }
    std::fs::write(home.path().join("model_limits.json"), json!([
        {"model_pattern": CHAT, "max_context_tokens": WINDOW, "max_output_tokens": 4_096, "safety_margin": 1_000},
        {"model_pattern": SUMMARY, "max_context_tokens": WINDOW, "max_output_tokens": summary_output, "safety_margin": 1_000},
    ]).to_string()).unwrap();
    *config.memory_mut() = Some(bamboo_config::MemoryConfig {
        auto_dream_enabled: false,
        gardener_enabled: false,
        dedup_gardener_enabled: false,
        ..Default::default()
    });
    let probe = Arc::new(SummaryOnly::default());
    let state = AppState::new_with_provider(home.path().into(), config, probe.clone())
        .await
        .unwrap();
    state.provider_registry.replace_with(ProviderRegistry::new(
        HashMap::from([(PROVIDER.to_owned(), probe.clone() as Arc<dyn LLMProvider>)]),
        PROVIDER.to_owned(),
    ));
    let mut session = Session::new(ID, CHAT);
    session.model_ref = Some(ProviderModelRef::new(PROVIDER, CHAT));
    // Put pressure in older history, leaving the three latest turns
    // small enough to fit even with the ordinary Root's full tool catalog.
    for turn in 0..10 {
        let context = if turn < 7 {
            " context".repeat(10_000)
        } else {
            String::new()
        };
        let instruction = if human && turn == 0 {
            bamboo_domain::SessionMessageEnvelope::user_input(
                ID,
                "Wait for approval before release. PROOF-713.",
            )
            .to_provider_message()
            .unwrap()
        } else {
            Message::user(format!("Turn {turn}{context}"))
        };
        session.add_message(instruction);
        session.add_message(Message::assistant(format!("Completed turn {turn}."), None));
    }
    session.set_last_run_status("completed");
    session.synchronize_terminal_runtime_status();
    state.storage.save_session(&session).await.unwrap();
    (home, web::Data::new(state), probe, session)
}

#[actix_web::test]
async fn state_first_section_edit_persists_and_can_be_switched_off() {
    let _key = bamboo_config::encryption::set_test_encryption_key([0x44; 32]);
    let dir = tempfile::tempdir().unwrap();
    let state = web::Data::new(AppState::new(dir.path().into()).await.unwrap());
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    let sessions: Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/sessions")
            .to_request(),
    )
    .await;
    assert!(sessions["features"]
        .as_array()
        .unwrap()
        .contains(&json!("context_state_first")));
    let mut base: Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/bamboo/config")
            .to_request(),
    )
    .await;
    assert!(base.get("effective_context_strategy").is_none());
    assert_eq!(base["context_management"]["strategy"], "retrieval_window");
    let effective: Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/bamboo/config?effective_context_strategy=true")
            .to_request(),
    )
    .await;
    assert_eq!(effective["effective_context_strategy"], "retrieval_window");
    for strategy in [
        "state_first",
        "summary",
        "message_summary",
        "retrieval_window",
    ] {
        let mut context = json!({"strategy":strategy});
        if strategy == "state_first" {
            context["retrieval_window"] =
                json!({"history_tool_required":true,"fallback_strategy":"none"});
        }
        let saved: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::patch()
                .uri("/api/v1/bamboo/config/sections/core")
                .set_json(json!({"base":base,"changes":{"context_management":context}}))
                .to_request(),
        )
        .await;
        assert!(saved["data"].is_object(), "{saved}");
        base = saved["data"].clone();
        let current: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/bamboo/config?effective_context_strategy=true")
                .to_request(),
        )
        .await;
        assert_eq!(current["effective_context_strategy"], strategy);
        let disk: Value =
            serde_json::from_slice(&std::fs::read(dir.path().join("core.json")).unwrap()).unwrap();
        assert!(disk.get("effective_context_strategy").is_none());
        for config in [&base, &current, &disk] {
            assert_eq!(config["context_management"]["strategy"], strategy);
        }
    }
    state.shutdown().await;
}

#[actix_web::test]
async fn compact_session_dispatches_every_strategy_and_commits_without_a_chat_turn() {
    let _traces = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_env_filter("bamboo_engine::runtime::runner::round_lifecycle=debug")
            .with_test_writer()
            .finish(),
    );
    for (strategy, kind, prior_status) in [
        (
            ContextManagementStrategy::Summary,
            CompressionEventKind::Summary,
            "error",
        ),
        (
            ContextManagementStrategy::MessageSummary,
            CompressionEventKind::MessageSummary,
            "cancelled",
        ),
        (
            ContextManagementStrategy::RetrievalWindow,
            CompressionEventKind::RetrievalWindow,
            "completed",
        ),
        (
            ContextManagementStrategy::StateFirst,
            CompressionEventKind::RetrievalWindow,
            "completed",
        ),
    ] {
        let (_home, state, probe, mut before) = fixture(strategy).await;
        let mut pinned_discovery = Vec::new();
        let unanswered_poll = (strategy == ContextManagementStrategy::MessageSummary).then(|| {
            let poll = Message::assistant(
                "",
                Some(vec![ToolCall {
                    id: "previous-poll".into(),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: "write_stdin".into(),
                        arguments: r#"{"session_id":"previous-shell","chars":""}"#.into(),
                    },
                }]),
            );
            let id = poll.id.clone();
            before.messages.insert(2, poll);
            let call = Message::assistant(
                "",
                Some(vec![ToolCall {
                    id: "pinned-discovery".into(),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: "discover_capabilities".into(),
                        arguments: "{}".into(),
                    },
                }]),
            );
            let mut result = Message::tool_result("pinned-discovery", "Discovery guidance");
            result.never_compress = true;
            pinned_discovery.extend([call.id.clone(), result.id.clone()]);
            before.messages.splice(4..4, [call, result]);
            id
        });
        before.set_last_run_status(prior_status);
        if prior_status != "completed" {
            before.set_last_run_error("Previous chat diagnostic");
        }
        before.synchronize_terminal_runtime_status();
        state.storage.save_session(&before).await.unwrap();
        let before = state.storage.load_session(ID).await.unwrap().unwrap();
        let mut events = state.get_session_event_sender(ID).await.subscribe();
        let app =
            test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
        let response =
            test::call_service(&app, test::TestRequest::post().uri(ENDPOINT).to_request()).await;
        let status = response.status();
        let body: Value = test::read_body_json(response).await;
        assert_eq!(status, StatusCode::OK, "{strategy:?}: {body}");
        assert_eq!(body["status"], "compacted", "{strategy:?}: {body}");
        let previous = body["usage_before_percent"].as_f64().unwrap();
        let after = body["usage_after_percent"].as_f64().unwrap();
        assert!(previous > 25.0 && previous < 80.0, "{strategy:?}: {body}");
        assert!(after > 0.0 && after <= 25.0, "{strategy:?}: {body}");
        assert_eq!(body["token_usage"]["max_context_tokens"], WINDOW);
        let durable = state.storage.load_session(ID).await.unwrap().unwrap();
        if strategy == ContextManagementStrategy::StateFirst {
            use bamboo_agent_core::{Tool, ToolCtx, ToolOutcome};
            let source = durable
                .messages
                .iter()
                .find(|row| row.content == "Completed turn 0.")
                .unwrap();
            assert!(source.compressed);
            let history = bamboo_server_tools::SessionInspectorTool::current(
                state.session_store.clone(),
                state.storage.clone(),
            );
            let mut ctx = ToolCtx::none("lookup");
            ctx.session_id = Some(Arc::from(ID));
            let ToolOutcome::Completed(result) = history
                .invoke(
                    json!({"action":"read_slice","message_id":source.id,"max_chars":64}),
                    ctx,
                )
                .await
                .unwrap()
            else {
                panic!("expected bounded history read")
            };
            assert!(result.success);
            let detail: Value = serde_json::from_str(&result.result).unwrap();
            assert_eq!(detail["content"], "Completed turn 0.");
        }
        assert_previous_run(&durable, &before);
        let [event] = durable.compression_events.as_slice() else {
            panic!("expected one durable compression event");
        };
        assert_eq!(event.kind, kind);
        assert_eq!(body["compaction_id"], event.id);
        assert_eq!(body["strategy"], json!(kind));
        let observation =
            test::call_service(&app, test::TestRequest::get().uri(ENDPOINT).to_request()).await;
        assert_eq!(observation.status(), StatusCode::OK);
        assert_eq!(
            observation.headers().get("cache-control").unwrap(),
            "no-store"
        );
        let observation: Value = test::read_body_json(observation).await;
        assert_eq!(observation["configured_strategy"], json!(strategy));
        assert!(observation["active"].is_null());
        assert_eq!(observation["applied"]["id"], event.id);
        assert_eq!(observation["applied"]["strategy"], json!(kind));
        assert!(matches!(event.trigger_type, CompressionTriggerType::Manual));
        assert_eq!(json!(durable.token_usage), body["token_usage"]);
        let bamboo_agent_core::AgentEvent::TokenBudgetUpdated { usage } =
            events.try_recv().unwrap()
        else {
            panic!("expected the committed budget event");
        };
        assert_eq!(json!(usage), body["token_usage"]);
        for original in &before.messages {
            let saved = durable
                .messages
                .iter()
                .find(|message| message.id == original.id)
                .unwrap();
            assert_eq!(saved.content, original.content);
            assert_eq!(json!(saved.tool_calls), json!(original.tool_calls));
            if pinned_discovery.contains(&original.id) {
                assert_eq!(json!(saved), json!(original));
            }
            if unanswered_poll.as_deref() == Some(original.id.as_str()) {
                assert!(saved.compressed);
                assert_eq!(
                    saved.compressed_by_event_id.as_deref(),
                    Some(event.id.as_str())
                );
            }
        }
        if strategy == ContextManagementStrategy::MessageSummary {
            let active_tool_ids = durable
                .messages
                .iter()
                .filter(|message| !message.compressed)
                .filter(|message| {
                    message.role == bamboo_domain::Role::Tool || message.tool_calls.is_some()
                })
                .map(|message| message.id.clone())
                .collect::<Vec<_>>();
            assert_eq!(active_tool_ids, pinned_discovery);
        }
        assert_eq!(
            durable
                .messages
                .iter()
                .filter(|m| m.role == bamboo_domain::Role::User)
                .count(),
            10
        );
        assert_eq!(probe.chat_turns.load(Ordering::SeqCst), 0);
        let summary_calls = probe.summaries.load(Ordering::SeqCst);
        assert_eq!(summary_calls > 0, !strategy.archives_exact_history());
        if cfg!(unix) {
            assert_eq!(
                probe.hook_instruction_seen.load(Ordering::SeqCst),
                strategy == ContextManagementStrategy::Summary,
                "only the summary strategy uses the configured hook instructions",
            );
        }
        assert!(state.agent_runners.read().await.is_empty());
        assert!(state
            .session_activation_router
            .current_run_id(ID)
            .await
            .is_none());

        let response: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::post().uri(ENDPOINT).to_request(),
        )
        .await;
        assert_eq!(response["status"], "unchanged", "{strategy:?}: {response}");
        assert_eq!(probe.summaries.load(Ordering::SeqCst), summary_calls);
        let unchanged = state.storage.load_session(ID).await.unwrap().unwrap();
        assert_previous_run(&unchanged, &durable);

        if let Some(poll_id) = unanswered_poll {
            let original_poll = unchanged
                .messages
                .iter()
                .find(|message| message.id == poll_id)
                .unwrap();
            let failed_call = Message::assistant(
                "Interrupted after compaction",
                original_poll.tool_calls.clone(),
            );
            let failed_call_id = failed_call.id.clone();
            let native_items = [
                (
                    ProviderTranscriptAuthor::Model,
                    json!({
                        "type": "tool_search_call", "id": "tsc_poll", "execution": "server",
                        "call_id": "search_poll", "status": "completed",
                        "arguments": { "paths": ["shell"] },
                    }),
                ),
                (
                    ProviderTranscriptAuthor::ToolResult,
                    json!({
                        "type": "tool_search_output", "id": "tso_poll", "execution": "server",
                        "call_id": "search_poll", "status": "completed",
                        "tools": [{ "type": "function", "name": "write_stdin" }],
                    }),
                ),
                (
                    ProviderTranscriptAuthor::Model,
                    json!({
                        "type": "function_call", "call_id": "previous-poll",
                        "name": "write_stdin", "arguments": "{}",
                    }),
                ),
            ]
            .into_iter()
            .map(|(author, payload)| {
                ProviderTranscriptItem::try_from_payload(
                    ProviderFamily::OpenAi,
                    ProviderProtocol::OpenAiResponsesV1,
                    ProviderTranscriptOrigin::Provider,
                    author,
                    payload,
                )
                .unwrap()
            })
            .collect();
            // The session has already activated an Actor for compaction.
            // Persist the interruption through its current fenced writer.
            let mut preparation =
                reserve_session_preparation(&state.agent, &state.agent_runners, ID)
                    .await
                    .unwrap();
            preparation
                .bind_root_actor(&state.agent, &unchanged)
                .await
                .unwrap();
            let access = state
                .as_ref()
                .bind_response_writer(preparation.root_actor_writer())
                .unwrap()
                .unwrap();
            let interrupted = access
                .mutate_for_response(
                    ID,
                    Box::new(move |session| {
                        session.add_message(failed_call);
                        session
                            .append_provider_transcript_group(&failed_call_id, None, native_items)
                            .unwrap();
                        session.metadata.insert(
                            "responses.previous_response_id".into(),
                            "response-before-retry".into(),
                        );
                        session.set_last_run_status("error");
                        session.synchronize_terminal_runtime_status();
                        Ok(())
                    }),
                )
                .await
                .unwrap()
                .unwrap();
            preparation.finish(ActorActivationFinish::Succeeded).await;
            let native_epoch = interrupted.provider_transcript.epoch();

            for removed in [1, 0] {
                let retry = test::call_service(
                    &app,
                    test::TestRequest::post()
                        .uri("/api/v1/sessions/compact-ordinary/messages/truncate")
                        .set_json(json!({ "mode": "error_retry" }))
                        .to_request(),
                )
                .await;
                let status = retry.status();
                let body: Value = test::read_body_json(retry).await;
                assert_eq!(status, StatusCode::OK, "{body}");
                assert_eq!(body["messages_removed"], removed, "{body}");
                let retried = state.storage.load_session(ID).await.unwrap().unwrap();
                let retained_poll = retried
                    .messages
                    .iter()
                    .find(|message| message.id == poll_id)
                    .unwrap();
                assert_eq!(json!(retained_poll), json!(original_poll));
                assert_eq!(
                    json!(retried.compression_events),
                    json!(unchanged.compression_events)
                );
                assert_eq!(
                    json!(retried.conversation_summary),
                    json!(unchanged.conversation_summary)
                );
                assert!(retried.messages.last().unwrap().tool_calls.is_none());
                assert!(retried.token_usage.is_none());
                assert!(!retried
                    .metadata
                    .contains_key("responses.previous_response_id"));
                assert_eq!(
                    retried.provider_transcript.last_reset_reason(),
                    Some(ProviderTranscriptResetReason::ExplicitHistoryRewrite)
                );
                assert_eq!(retried.provider_transcript.epoch(), native_epoch + 1);
            }
        }
    }
}

#[actix_web::test]
async fn compact_retrieval_window_archives_above_target_only_when_the_input_fits() {
    for (role, tokens, expected_status) in [
        (bamboo_domain::Role::Assistant, 253_000, StatusCode::OK),
        (bamboo_domain::Role::User, 115_000, StatusCode::OK),
        (
            bamboo_domain::Role::User,
            253_000,
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
    ] {
        let (_home, state, probe, mut session) =
            fixture(ContextManagementStrategy::RetrievalWindow).await;
        let request = session
            .messages
            .iter()
            .rposition(|m| m.role == bamboo_domain::Role::User)
            .unwrap();
        let large = session
            .messages
            .iter_mut()
            .rfind(|m| m.role == role)
            .unwrap();
        large.content = " context".repeat(tokens);
        state.storage.save_session(&session).await.unwrap();
        let app =
            test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;

        let response =
            test::call_service(&app, test::TestRequest::post().uri(ENDPOINT).to_request()).await;
        let status = response.status();
        let body: Value = test::read_body_json(response).await;
        assert_eq!(status, expected_status, "{body}");
        let durable = state.storage.load_session(ID).await.unwrap().unwrap();
        assert_eq!(durable.last_run_status(), session.last_run_status());
        assert_eq!(durable.messages.len(), session.messages.len());
        for (actual, original) in durable.messages.iter().zip(&session.messages) {
            assert_eq!(actual.id, original.id);
            assert_eq!(actual.content, original.content);
        }
        assert!(durable.conversation_summary.is_none());
        assert_eq!(probe.chat_turns.load(Ordering::SeqCst), 0);
        assert_eq!(probe.summaries.load(Ordering::SeqCst), 0);

        if expected_status == StatusCode::OK {
            assert_eq!(body["status"], "compacted");
            assert_eq!(durable.compression_events.len(), 1);
            let event = &durable.compression_events[0];
            assert_eq!(event.trigger_type, CompressionTriggerType::Manual);
            let desired_target = WINDOW * u32::from(event.retrieval_target_usage_percent) / 100;
            assert_eq!(
                body["token_usage"]["total_tokens"].as_u64().unwrap() > u64::from(desired_target),
                role == bamboo_domain::Role::User,
                "only the request itself can keep this window above target"
            );
            assert!(
                event.retrieval_active_tokens_after <= event.retrieval_request_input_limit_tokens
            );
            assert!(
                body["usage_after_percent"].as_f64().unwrap()
                    < body["usage_before_percent"].as_f64().unwrap()
            );
            for (index, message) in durable.messages.iter().enumerate() {
                assert_eq!(message.compressed, index != request);
            }

            let repeated =
                test::call_service(&app, test::TestRequest::post().uri(ENDPOINT).to_request())
                    .await;
            assert_eq!(repeated.status(), StatusCode::OK);
            let body: Value = test::read_body_json(repeated).await;
            assert_eq!(body["status"], "unchanged");
            let reloaded = state.storage.load_session(ID).await.unwrap().unwrap();
            assert_eq!(reloaded.compression_events.len(), 1);
            assert_eq!(reloaded.compression_events[0].id, event.id);
        } else {
            assert!(body["error"]["message"]
                .as_str()
                .unwrap()
                .contains("protected active content"));
            assert!(durable.compression_events.is_empty());
            assert!(durable.messages.iter().all(|message| !message.compressed));
        }
    }
}

#[actix_web::test]
async fn compact_session_refuses_pending_work_before_calling_a_model() {
    let (_home, state, probe, mut session) = fixture(ContextManagementStrategy::Summary).await;
    session.set_last_run_status("pending");
    state.storage.save_session(&session).await.unwrap();
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    let response =
        test::call_service(&app, test::TestRequest::post().uri(ENDPOINT).to_request()).await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let stored = state.storage.load_session(ID).await.unwrap().unwrap();
    assert_eq!(stored.last_run_status().as_deref(), Some("pending"));
    assert!(stored.compression_events.is_empty());
    assert!(stored.messages.iter().all(|message| !message.compressed));
    assert_eq!(probe.summaries.load(Ordering::SeqCst), 0);
    assert_eq!(probe.chat_turns.load(Ordering::SeqCst), 0);
    assert!(state
        .session_activation_router
        .current_run_id(ID)
        .await
        .is_none());
}

#[actix_web::test]
async fn compact_session_reports_rejected_reasoning_without_retry_or_publication() {
    let (_home, state, probe, _) = fixture(ContextManagementStrategy::Summary).await;
    let before = state.storage.load_session(ID).await.unwrap().unwrap();
    probe.reject_effort.store(true, Ordering::SeqCst);
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    let post = || test::TestRequest::post().uri(ENDPOINT).to_request();
    let response = test::call_service(&app, post()).await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body: Value = test::read_body_json(response).await;
    assert_eq!(
        body["error"]["code"],
        "context_summary_reasoning_unsupported"
    );
    assert!(!body.to_string().contains("private-route"));
    assert_eq!(probe.summaries.load(Ordering::SeqCst), 1);
    assert_eq!(probe.chat_turns.load(Ordering::SeqCst), 0);
    let info: Value =
        test::call_and_read_body_json(&app, test::TestRequest::get().uri(ENDPOINT).to_request())
            .await;
    assert!(info["active"].is_null());
    assert_eq!(info["last_attempt"]["outcome"], "reasoning_unsupported");
    let stored = state.storage.load_session(ID).await.unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(stored).unwrap(),
        serde_json::to_value(before).unwrap()
    );
    probe.reject_effort.store(false, Ordering::SeqCst);
    assert_eq!(
        test::call_service(&app, post()).await.status(),
        StatusCode::OK
    );
}

#[actix_web::test]
async fn compact_session_reports_empty_summary_and_preserves_history() {
    let (_home, state, probe, _) = fixture(ContextManagementStrategy::Summary).await;
    let before = state.storage.load_session(ID).await.unwrap().unwrap();
    probe.return_empty_summary.store(true, Ordering::SeqCst);
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    let response =
        test::call_service(&app, test::TestRequest::post().uri(ENDPOINT).to_request()).await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body: Value = test::read_body_json(response).await;
    assert_eq!(body["error"]["code"], "context_summary_empty");
    assert_eq!(
        body["error"]["message"],
        "Context compression could not finish. Your conversation history was preserved."
    );
    assert_eq!(probe.summaries.load(Ordering::SeqCst), 1);
    assert_eq!(probe.chat_turns.load(Ordering::SeqCst), 0);
    let stored = state.storage.load_session(ID).await.unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(stored).unwrap(),
        serde_json::to_value(before).unwrap(),
    );
}

#[actix_web::test]
async fn compact_session_fences_duplicate_requests_and_leaves_failed_summary_unpublished() {
    let (_home, state, probe, _) = fixture(ContextManagementStrategy::Summary).await;
    let before = state.storage.load_session(ID).await.unwrap().unwrap();
    probe.fail_once.store(true, Ordering::SeqCst);
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    let first = test::call_service(&app, test::TestRequest::post().uri(ENDPOINT).to_request());
    let during = async {
        tokio::time::timeout(std::time::Duration::from_secs(15), probe.entered.notified())
            .await
            .expect("first request reached the summary provider");
        // Both independent maps belong to the original request. A second
        // writer must be rejected without starting any additional calls.
        let started = probe.summaries.load(Ordering::SeqCst);
        assert_eq!(started, 2);
        let duplicate =
            test::call_service(&app, test::TestRequest::post().uri(ENDPOINT).to_request()).await;
        assert_eq!(probe.summaries.load(Ordering::SeqCst), started);
        probe.release.notify_one();
        assert_eq!(duplicate.status(), StatusCode::CONFLICT);
    };
    let (failed, ()) = tokio::join!(first, during);
    assert_eq!(failed.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let stored = state.storage.load_session(ID).await.unwrap().unwrap();
    assert_previous_run(&stored, &before);
    assert_eq!(stored.agent_runtime_state, before.agent_runtime_state);
    assert!(stored.compression_events.is_empty());
    assert!(stored.messages.iter().all(|message| !message.compressed));
    assert!(stored.conversation_summary.is_none());
    assert_eq!(probe.summaries.load(Ordering::SeqCst), 2);
    assert_eq!(probe.chat_turns.load(Ordering::SeqCst), 0);
    assert!(state
        .session_activation_router
        .current_run_id(ID)
        .await
        .is_none());
}

fn assert_previous_run(current: &Session, before: &Session) {
    assert_eq!(current.last_run_status(), before.last_run_status());
    assert_eq!(current.last_run_error(), before.last_run_error());
    let mut current_runtime = current.agent_runtime_state.clone();
    if let (Some(current), Some(before)) = (&mut current_runtime, &before.agent_runtime_state) {
        // A successful compaction can append its own hook checkpoint.
        let added = current
            .checkpoints
            .strip_prefix(before.checkpoints.as_slice())
            .expect("prior hook checkpoints are retained");
        assert!(added
            .iter()
            .all(|checkpoint| checkpoint.hook_point == "BeforeCompression"));
        current.checkpoints.truncate(before.checkpoints.len());
    }
    assert_eq!(current_runtime, before.agent_runtime_state);
    for key in [
        "runtime.root_writer_observation_v1",
        "runtime.reconciled_activation_fence",
    ] {
        assert_eq!(current.metadata.get(key), before.metadata.get(key), "{key}");
    }
}

#[actix_web::test]
async fn dropping_compaction_preserves_the_run_and_releases_its_writer() {
    let (_home, state, probe, _) = fixture(ContextManagementStrategy::Summary).await;
    let before = state.storage.load_session(ID).await.unwrap().unwrap();
    probe.fail_once.store(true, Ordering::SeqCst);
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    let mut request = Box::pin(test::call_service(
        &app,
        test::TestRequest::post().uri(ENDPOINT).to_request(),
    ));
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        tokio::select! {
            _ = &mut request => panic!("compaction finished before the provider blocked"),
            _ = probe.entered.notified() => {}
        }
    })
    .await
    .expect("compaction reached its summary provider");
    let observation: Value =
        test::call_and_read_body_json(&app, test::TestRequest::get().uri(ENDPOINT).to_request())
            .await;
    let interrupted_id = observation["active"]["id"].as_str().unwrap().to_owned();
    assert_eq!(observation["active"]["phase"], "summarizing");
    assert_eq!(observation["active"]["strategy"], "summary");
    assert_eq!(observation["active"]["part"], 2);
    assert_eq!(probe.summaries.load(Ordering::SeqCst), 2);
    assert!(observation["active"]["total"].as_u64().unwrap() >= 2);
    assert!(observation["applied"].is_null());
    drop(request);

    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        while state
            .session_activation_router
            .current_run_id(ID)
            .await
            .is_some()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("detached cleanup released the logical owner");
    let after_drop = state.storage.load_session(ID).await.unwrap().unwrap();
    assert_previous_run(&after_drop, &before);
    assert_eq!(after_drop.agent_runtime_state, before.agent_runtime_state);
    assert!(after_drop.compression_events.is_empty());
    let observation: Value =
        test::call_and_read_body_json(&app, test::TestRequest::get().uri(ENDPOINT).to_request())
            .await;
    assert!(observation["active"].is_null());
    assert!(observation["applied"].is_null());

    let recovered = state
        .storage
        .reconcile_session_runtime(
            &after_drop,
            chrono::Utc::now(),
            None,
            Arc::new(|_| panic!("compaction is not a chat outcome")),
        )
        .await
        .unwrap();
    assert!(recovered.is_none());
    let retry: Value =
        test::call_and_read_body_json(&app, test::TestRequest::post().uri(ENDPOINT).to_request())
            .await;
    assert_eq!(retry["status"], "compacted", "{retry}");
    assert_ne!(retry["compaction_id"], interrupted_id);
    let durable = state.storage.load_session(ID).await.unwrap().unwrap();
    assert_previous_run(&durable, &before);
    assert_eq!(probe.chat_turns.load(Ordering::SeqCst), 0);
}

async fn append_turns(state: &web::Data<AppState>, current: &Session) {
    let mut owner = reserve_session_preparation(&state.agent, &state.agent_runners, ID)
        .await
        .unwrap();
    owner.bind_root_actor(&state.agent, current).await.unwrap();
    let writer = state
        .bind_response_writer(owner.root_actor_writer())
        .unwrap()
        .unwrap();
    writer
        .mutate_for_response(
            ID,
            Box::new(move |session| {
                for n in 0..10 {
                    let body = if n < 7 {
                        " continuation".repeat(10_000)
                    } else {
                        String::new()
                    };
                    session.add_message(Message::user(format!("more {n}{body}")));
                    session.add_message(Message::assistant(format!("finished {n}"), None));
                }
                session.set_last_run_status("completed");
                session.synchronize_terminal_runtime_status();
                Ok(())
            }),
        )
        .await
        .unwrap()
        .unwrap();
    owner.finish(ActorActivationFinish::Succeeded).await;
}

#[actix_web::test]
async fn compact_switch_on_the_same_persisted_chat() {
    use ContextManagementStrategy::{MessageSummary, RetrievalWindow, Summary};
    let strategies = [Summary, MessageSummary, RetrievalWindow];
    for from in strategies {
        for to in strategies {
            let (_home, state, probe, _) = fixture(from).await;
            let app =
                test::init_service(App::new().app_data(state.clone()).configure(agent_routes))
                    .await;
            let post = || test::TestRequest::post().uri(ENDPOINT).to_request();
            let first: Value = test::call_and_read_body_json(&app, post()).await;
            assert_eq!(first["strategy"], json!(from), "{first}");
            probe.oldest_prose.store(false, Ordering::SeqCst);
            let calls = probe.summaries.load(Ordering::SeqCst);
            state.config.write().await.context_management.strategy = to;
            let quiet = test::call_service(&app, post()).await;
            let quiet_code = quiet.status().as_u16();
            let quiet_body: Value = test::read_body_json(quiet).await;
            assert_eq!(quiet_code, 200, "{from:?} -> {to:?}: {quiet_body}");
            let current = state.storage.load_session(ID).await.unwrap().unwrap();
            if from == to {
                assert_eq!(quiet_body["status"], "unchanged");
                assert_eq!(current.compression_events.len(), 1);
            } else {
                assert_eq!(quiet_body["status"], "compacted", "{from:?} -> {to:?}");
                assert_eq!(quiet_body["strategy"], json!(to));
                assert_eq!(current.compression_events.len(), 2);
                assert!(
                    current
                        .compression_events
                        .last()
                        .unwrap()
                        .rebuilt_from_history
                );
                if to != RetrievalWindow {
                    assert!(probe.oldest_prose.load(Ordering::SeqCst));
                }
            }
            if to == RetrievalWindow {
                assert_eq!(probe.summaries.load(Ordering::SeqCst), calls);
                assert!(current.conversation_summary.is_none());
                assert!(current.messages.iter().rev().take(4).all(|m| !m.compressed));
            }
            append_turns(&state, &current).await;
            let before = state.storage.load_session(ID).await.unwrap().unwrap();
            let second = test::call_service(&app, post()).await;
            let code = second.status().as_u16();
            let body: Value = test::read_body_json(second).await;
            let obs: Value = test::call_and_read_body_json(
                &app,
                test::TestRequest::get().uri(ENDPOINT).to_request(),
            )
            .await;
            let saved = state.storage.load_session(ID).await.unwrap().unwrap();
            assert_eq!(code, 200, "{from:?} -> {to:?} {body}");
            assert_eq!(obs["configured_strategy"], json!(to));
            assert!(obs["active"].is_null());
            assert!(before.messages.iter().all(|m| saved
                .messages
                .iter()
                .any(|v| v.id == m.id && v.content == m.content)));
            assert_eq!(body["status"], "compacted");
            assert_eq!(body["strategy"], json!(to));
            assert_eq!(
                saved.compression_events.len(),
                current.compression_events.len() + 1
            );
            assert_eq!(body["compaction_id"], obs["applied"]["id"]);
            saved.reopened_compaction_history().unwrap();
        }
    }
}

#[actix_web::test]
async fn compact_message_failure_retry_and_switch_while_running() {
    use ContextManagementStrategy::{MessageSummary, RetrievalWindow};
    let (_home, state, probe, _) = fixture(MessageSummary).await;
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    let before = state.storage.load_session(ID).await.unwrap().unwrap();
    let post = || test::TestRequest::post().uri(ENDPOINT).to_request();
    probe.fail_once.store(true, Ordering::SeqCst);
    let pending = test::call_service(&app, post());
    let observe = async {
        tokio::time::timeout(std::time::Duration::from_secs(15), probe.entered.notified())
            .await
            .unwrap();
        state.config.write().await.context_management.strategy = RetrievalWindow;
        let info: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get().uri(ENDPOINT).to_request(),
        )
        .await;
        let duplicate = test::call_service(&app, post()).await;
        assert_eq!(info["configured_strategy"], json!(RetrievalWindow));
        assert_eq!(info["active"]["strategy"], json!(MessageSummary));
        assert_eq!(duplicate.status().as_u16(), 409);
        probe.release.notify_one();
    };
    let (failed, ()) = tokio::join!(pending, observe);
    let code = failed.status().as_u16();
    let failure: Value = test::read_body_json(failed).await;
    assert_eq!(code, 422);
    assert_eq!(
        json!(before),
        json!(state.storage.load_session(ID).await.unwrap().unwrap())
    );
    let info: Value =
        test::call_and_read_body_json(&app, test::TestRequest::get().uri(ENDPOINT).to_request())
            .await;
    let retry: Value = test::call_and_read_body_json(&app, post()).await;
    assert!(info["active"].is_null());
    assert_eq!(info["last_attempt"]["outcome"], "failed");
    assert!(failure["error"]["message"]
        .as_str()
        .unwrap()
        .contains("Synthetic"));
    assert_eq!(retry["strategy"], json!(RetrievalWindow));
}

async fn configure_summary_route(state: &AppState) {
    state.config.write().await.provider_instances.insert(
        PROVIDER.into(),
        serde_json::from_value(json!({"provider_type":"openai","model":CHAT,"enabled":true}))
            .unwrap(),
    );
}

#[actix_web::test]
async fn configured_strategy_switches_reuse_compatible_parts_and_rerun_reduction() {
    use ContextManagementStrategy::{MessageSummary, RetrievalWindow, Summary};
    let (_home, state, probe, original) = fixture(Summary).await;
    configure_summary_route(&state).await;
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    for (index, strategy) in [
        Summary,
        RetrievalWindow,
        MessageSummary,
        RetrievalWindow,
        Summary,
        MessageSummary,
    ]
    .into_iter()
    .enumerate()
    {
        state.config.write().await.context_management.strategy = strategy;
        let calls = probe.summaries.load(Ordering::SeqCst);
        probe.oldest_prose.store(false, Ordering::SeqCst);
        probe.history_maps.store(0, Ordering::SeqCst);
        probe.pause_reduce.store(index >= 4, Ordering::SeqCst);
        let observe = async {
            if index >= 4 {
                tokio::time::timeout(std::time::Duration::from_secs(15), probe.entered.notified())
                    .await
                    .unwrap();
                let info: Value = test::call_and_read_body_json(
                    &app,
                    test::TestRequest::get().uri(ENDPOINT).to_request(),
                )
                .await;
                probe.release.notify_one();
                assert!(
                    info["active"]["reused_parts"].as_u64().unwrap() > 0,
                    "{info}"
                );
            }
        };
        let (response, ()): (Value, ()) = tokio::join!(
            test::call_and_read_body_json(
                &app,
                test::TestRequest::post().uri(ENDPOINT).to_request()
            ),
            observe
        );
        assert_eq!(response["strategy"], json!(strategy), "{response}");
        let count = probe.summaries.load(Ordering::SeqCst) - calls;
        match strategy {
            RetrievalWindow => assert_eq!(count, 0),
            _ if index < 4 => {
                assert!(count > 1, "{response}");
                assert!(probe.history_maps.load(Ordering::SeqCst) > 0);
                assert!(probe.oldest_prose.load(Ordering::SeqCst));
            }
            // Full mode may still process live shared context and run
            // multipart reduction even after every history map was reused.
            _ => {
                assert!(count >= 1, "{response}");
                assert_eq!(probe.history_maps.load(Ordering::SeqCst), 0);
                assert!(!probe.oldest_prose.load(Ordering::SeqCst));
            }
        }
        let saved = state.storage.load_session(ID).await.unwrap().unwrap();
        assert_eq!(saved.compression_events.len(), index + 1);
        assert_eq!(
            json!(saved.reopened_compaction_history().unwrap().messages),
            json!(original.messages)
        );
    }
}

#[actix_web::test]
async fn compact_oversize_final_result_is_not_no_work() {
    let (_home, state, probe, mut session) =
        fixture(ContextManagementStrategy::MessageSummary).await;
    configure_summary_route(&state).await;
    let n = session.messages.len();
    // The full Root tool catalog shares the 64k target. Leave room to
    // actually run the reducer, between the small result and the 3,500-token
    // response. Both the no-publication and successful retry paths matter.
    session.messages[n - 2].content = " retain".repeat(46_000);
    state.storage.save_session(&session).await.unwrap();
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    for large in [true, false] {
        probe.large_reduce.store(large, Ordering::SeqCst);
        probe.pause_reduce.store(!large, Ordering::SeqCst);
        let calls = probe.summaries.load(Ordering::SeqCst);
        let observe = async {
            if !large {
                tokio::time::timeout(std::time::Duration::from_secs(15), probe.entered.notified())
                    .await
                    .unwrap();
                let info: Value = test::call_and_read_body_json(
                    &app,
                    test::TestRequest::get().uri(ENDPOINT).to_request(),
                )
                .await;
                probe.release.notify_one();
                assert_eq!(info["active"]["reused_parts"], json!(calls - 1), "{info}");
            }
        };
        let (response, ()) = tokio::join!(
            test::call_service(&app, test::TestRequest::post().uri(ENDPOINT).to_request()),
            observe
        );
        let code = response.status().as_u16();
        let body: Value = test::read_body_json(response).await;
        let saved = state.storage.load_session(ID).await.unwrap().unwrap();
        assert!(
            probe.summaries.load(Ordering::SeqCst) > calls,
            "expected a summary request (large={large}), got HTTP {code}: {body}"
        );
        if large {
            assert_eq!(code, 422, "{body}");
            assert_eq!(body["error"]["code"], "context_summary_target");
            assert!(body["error"]["message"]
                .as_str()
                .unwrap()
                .contains("target"));
            assert!(saved.compression_events.is_empty());
            assert!(probe.summaries.load(Ordering::SeqCst) > 1);
        } else {
            assert_eq!(probe.summaries.load(Ordering::SeqCst) - calls, 1);
            assert_eq!(code, 200);
            assert_eq!(body["status"], "compacted");
            assert_eq!(saved.compression_events.len(), 1);
        }
    }
}

#[actix_web::test]
async fn cancel_only_the_matching_manual_preparation_and_release_the_writer() {
    let (_home, state, probe, original) = fixture(ContextManagementStrategy::Summary).await;
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    let post = || test::TestRequest::post().uri(ENDPOINT).to_request();
    probe.fail_once.store(true, Ordering::SeqCst);
    let observe = async {
        tokio::time::timeout(std::time::Duration::from_secs(15), probe.entered.notified())
            .await
            .unwrap();
        let info: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get().uri(ENDPOINT).to_request(),
        )
        .await;
        assert_eq!(info["active"]["cancellable"], true);
        let id = info["active"]["id"].as_str().unwrap();
        for (attempt, status) in [("expired", 409), (id, 202)] {
            let url = format!("{ENDPOINT}/{attempt}/cancel");
            let response =
                test::call_service(&app, test::TestRequest::post().uri(&url).to_request()).await;
            assert_eq!(response.status().as_u16(), status);
        }
    };
    let (response, ()) = tokio::join!(test::call_service(&app, post()), observe);
    let error: Value = test::read_body_json(response).await;
    assert_eq!(error["error"]["code"], "context_compaction_cancelled");
    let status: Value =
        test::call_and_read_body_json(&app, test::TestRequest::get().uri(ENDPOINT).to_request())
            .await;
    assert_eq!(status["last_attempt"]["outcome"], "cancelled");
    assert!(status["active"].is_null());
    let saved = state.storage.load_session(ID).await.unwrap().unwrap();
    assert_eq!(json!(saved.messages), json!(original.messages));
    assert!(saved.compression_events.is_empty());
    state.config.write().await.context_management.strategy =
        ContextManagementStrategy::RetrievalWindow;
    let retry: Value = test::call_and_read_body_json(&app, post()).await;
    assert_eq!(retry["strategy"], "retrieval_window");
}

#[actix_web::test]
async fn alternating_strategies_rebuild_history_across_multiple_checkpoints() {
    use ContextManagementStrategy::{MessageSummary, RetrievalWindow, Summary};
    let (_home, state, probe, original) = fixture(Summary).await;
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    for (index, strategy) in [
        Summary,
        RetrievalWindow,
        MessageSummary,
        RetrievalWindow,
        Summary,
    ]
    .into_iter()
    .enumerate()
    {
        state.config.write().await.context_management.strategy = strategy;
        probe.oldest_prose.store(false, Ordering::SeqCst);
        let body: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::post().uri(ENDPOINT).to_request(),
        )
        .await;
        assert_eq!(body["strategy"], json!(strategy), "{body}");
        let saved = state.storage.load_session(ID).await.unwrap().unwrap();
        assert_eq!(saved.compression_events.len(), index + 1);
        let reopened = saved.reopened_compaction_history().unwrap();
        assert_eq!(json!(original.messages), json!(reopened.messages));
        assert_eq!(
            probe.oldest_prose.load(Ordering::SeqCst),
            strategy != RetrievalWindow
        );
    }
}

const HISTORY: &str = "/api/v1/sessions/compact-ordinary/compact/history";

#[actix_web::test]
async fn history_edits_undo_and_reopen_are_fenced_and_preserve_new_turns() {
    let (_home, state, probe, original) = fixture(ContextManagementStrategy::Summary).await;
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    let get = || test::TestRequest::get().uri(HISTORY).to_request();
    let post = |body: Value| {
        test::TestRequest::post()
            .uri(HISTORY)
            .set_json(body)
            .to_request()
    };
    let response =
        test::call_service(&app, test::TestRequest::post().uri(ENDPOINT).to_request()).await;
    assert_eq!(response.status(), 200);
    let response = test::call_service(&app, get()).await;
    assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
    let initial: Value = test::read_body_json(response).await;
    assert_eq!(initial["capabilities"]["edit"], true);
    assert_eq!(
        initial["current"]["info"],
        json!({"number":1,"origin":"generated"})
    );
    let projection = &initial["events"][0]["projection"];
    assert!(projection["before"].as_u64().unwrap() > projection["after"].as_u64().unwrap());
    assert!(initial["events"][0]["quality"].is_null());
    assert!(initial["events"][0]["parts"][0]["key"].is_string());
    assert!(initial["sources"]
        .as_array()
        .unwrap()
        .iter()
        .all(|v| v["can_pin"] == false));
    let paged: Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::get()
            .uri(&format!("{HISTORY}?limit=5"))
            .to_request(),
    )
    .await;
    for key in [
        "revision",
        "current",
        "review",
        "events",
        "versions",
        "capabilities",
    ] {
        assert_eq!(initial[key], paged[key], "{key}");
    }
    assert_eq!(paged["sources"], json!([]));
    assert_eq!(paged.get("next_cursor"), Some(&Value::Null));
    let before = probe.summaries.load(Ordering::SeqCst);
    let edit =
        || post(json!({"action":"edit","revision":initial["revision"],"content":"Checked."}));
    let response = test::call_service(&app, edit()).await;
    let status = response.status();
    assert_eq!(status, 200, "{:?}", test::read_body(response).await);
    assert_eq!(test::call_service(&app, edit()).await.status(), 409);
    let edited: Value = test::call_and_read_body_json(&app, get()).await;
    assert_eq!(edited["current"]["content"], "Checked.");
    assert_eq!(
        edited["current"]["info"],
        json!({"number":2,"origin":"edited"})
    );
    assert_eq!(edited["versions"][0]["info"], initial["current"]["info"]);
    assert_eq!(
        edited["versions"][0]["tokens"],
        initial["current"]["tokens"]
    );
    assert_eq!(edited["events"], initial["events"]);
    assert_eq!(
        edited["versions"][0]["content"],
        initial["current"]["content"]
    );
    let status: Value =
        test::call_and_read_body_json(&app, test::TestRequest::get().uri(ENDPOINT).to_request())
            .await;
    assert!(!status.to_string().contains("Checked."));
    let restore =
        |v: &Value| post(json!({"action":"restore","revision":v["revision"],"version":0}));
    let current = state.storage.load_session(ID).await.unwrap().unwrap();
    append_turns(&state, &current).await;
    assert_eq!(
        test::call_service(&app, restore(&edited)).await.status(),
        409
    );
    let latest: Value = test::call_and_read_body_json(&app, get()).await;
    assert_eq!(
        test::call_service(&app, restore(&latest)).await.status(),
        200
    );
    let restored: Value = test::call_and_read_body_json(&app, get()).await;
    assert_eq!(
        restored["current"]["info"],
        json!({"number":3,"origin":"restored","restored_from":1})
    );
    assert_eq!(
        restored["current"]["content"],
        initial["current"]["content"]
    );
    let mut latest = restored;
    for number in 4..=7 {
        let change = post(
            json!({"action":"edit", "revision":latest["revision"],"content":format!("Edit {number}")}),
        );
        assert_eq!(test::call_service(&app, change).await.status(), 200);
        latest = test::call_and_read_body_json(&app, get()).await;
        assert_eq!(latest["current"]["info"]["number"], number);
    }
    let numbers = latest["versions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["info"]["number"].as_u64().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(numbers, [6, 5, 4]);
    assert_eq!(
        test::call_service(
            &app,
            post(json!({"action":"reopen","revision":latest["revision"]}))
        )
        .await
        .status(),
        200
    );
    let reopened = state.storage.load_session(ID).await.unwrap().unwrap();
    assert!(reopened.conversation_summary.is_none() && reopened.compression_events.is_empty());
    assert!(reopened.messages.iter().all(|m| !m.compressed));
    assert_eq!(reopened.messages.len(), original.messages.len() + 20);
    assert_eq!(reopened.messages.last().unwrap().content, "finished 9");
    assert_eq!(probe.summaries.load(Ordering::SeqCst), before);
}

#[actix_web::test]
async fn history_rebuild_checks_key_and_strategy_and_preserves_failed_projection() {
    let (_home, state, probe, _) = fixture(ContextManagementStrategy::MessageSummary).await;
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    let get = || test::TestRequest::get().uri(HISTORY).to_request();
    assert_eq!(
        test::call_service(&app, test::TestRequest::post().uri(ENDPOINT).to_request())
            .await
            .status(),
        200
    );
    let initial: Value = test::call_and_read_body_json(&app, get()).await;
    let key = &initial["events"][0]["parts"][0]["key"];
    assert!(key.is_string());
    let rebuild = |key: &Value| {
        test::TestRequest::post()
            .uri(HISTORY)
            .set_json(json!({"action":"rebuild","revision":initial["revision"],"key":key}))
            .to_request()
    };
    let before = probe.summaries.load(Ordering::SeqCst);
    assert_eq!(
        test::call_service(&app, rebuild(&json!("wrong")))
            .await
            .status(),
        409
    );
    state.config.write().await.context_management.strategy =
        ContextManagementStrategy::RetrievalWindow;
    assert_eq!(test::call_service(&app, rebuild(key)).await.status(), 409);
    assert_eq!(probe.summaries.load(Ordering::SeqCst), before);
    state.config.write().await.context_management.strategy =
        ContextManagementStrategy::MessageSummary;
    probe.return_empty_summary.store(true, Ordering::SeqCst);
    assert_eq!(test::call_service(&app, rebuild(key)).await.status(), 422);
    let failed: Value = test::call_and_read_body_json(&app, get()).await;
    assert_eq!(initial["revision"], failed["revision"]);
    probe.return_empty_summary.store(false, Ordering::SeqCst);
    let response = test::call_service(&app, rebuild(key)).await;
    let status = response.status();
    assert_eq!(status, 200, "{:?}", test::read_body(response).await);
    let next: Value = test::call_and_read_body_json(&app, get()).await;
    assert_eq!(
        next["current"]["info"],
        json!({"number":2,"origin":"rebuilt"})
    );
    assert_eq!(next["events"][0]["parts"][0]["key"], *key);
    assert_eq!(next["events"][0]["parts"][0]["reused"], false);
    assert_ne!(next["revision"], initial["revision"]);
}

#[actix_web::test]
async fn history_pins_only_authentic_user_rows_and_retrieval_omits_the_body() {
    let (_home, state, probe, original) =
        history_fixture(ContextManagementStrategy::RetrievalWindow, true).await;
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    let get = || test::TestRequest::get().uri(HISTORY).to_request();
    assert_eq!(
        test::call_service(&app, test::TestRequest::post().uri(ENDPOINT).to_request())
            .await
            .status(),
        200
    );
    let history: Value = test::call_and_read_body_json(&app, get()).await;
    assert!(history["current"].is_null());
    assert!(history["review"].is_null());
    assert!(history["model_review"].is_null());
    assert_eq!(history["capabilities"]["edit"], false);
    assert!(history["events"][0]["quality"].is_null());
    assert!(
        history["events"][0]["projection"]["before"]
            .as_u64()
            .unwrap()
            > 0
    );
    let source = &original.messages[0].id;
    let pin = |v: &Value, id: &str, pinned: bool| {
        test::TestRequest::post()
            .uri(HISTORY)
            .set_json(json!({"revision":v["revision"],"action":"pin","source":id,"pinned":pinned}))
            .to_request()
    };
    for row in &original.messages[1..3] {
        assert_eq!(
            test::call_service(&app, pin(&history, &row.id, true))
                .await
                .status(),
            422
        );
    }
    let response = test::call_service(&app, pin(&history, source, true)).await;
    let status = response.status();
    assert_eq!(status, 200, "{:?}", test::read_body(response).await);
    let pinned: Value = test::call_and_read_body_json(&app, get()).await;
    assert_eq!(
        pinned["sources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == *source)
            .unwrap()["pinned"],
        true
    );
    assert_eq!(
        test::call_service(&app, pin(&pinned, source, false))
            .await
            .status(),
        200
    );
    assert_eq!(probe.summaries.load(Ordering::SeqCst), 0);
}

async fn long_archive() -> (tempfile::TempDir, web::Data<AppState>, Session) {
    use bamboo_engine::runtime::runner::{summary_pin_id, SUMMARY_PINS};
    use sha2::{Digest, Sha256};

    let (_home, state, _, _) = fixture(ContextManagementStrategy::RetrievalWindow).await;
    let mut session = Session::new("long-archive", CHAT);
    session.model_ref = Some(ProviderModelRef::new(PROVIDER, CHAT));
    // Overflow both windows independently. Even after restricting sources
    // to the 32 visible events, there are more than 128 eligible rows.
    for index in 0..34 {
        let mut event = bamboo_domain::CompressionEvent::new(
            6,
            3,
            80.0,
            30.0,
            0,
            CompressionTriggerType::Manual,
            0.,
            None,
            0,
        );
        if index != 0 {
            event.kind = CompressionEventKind::RetrievalWindow;
        }
        for _ in 0..3 {
            let instruction = bamboo_domain::SessionMessageEnvelope::user_input(
                &session.id,
                format!("Keep original PIN-{index}13"),
            )
            .to_provider_message()
            .unwrap();
            for mut row in [instruction, Message::assistant("next reply", None)] {
                row.compressed = true;
                row.compressed_by_event_id = Some(event.id.clone());
                session.add_message(row);
            }
        }
        session.compression_events.push(event);
    }
    // A hidden response in the second event cannot consume a visible slot.
    session.messages[11].metadata = Some(json!({"hidden_from_ui":true}));
    let original = &session.messages[0];
    let source = &original.id;
    let key = summary_pin_id(&session, original).unwrap();
    // The first summary predates the later retrieval windows. Only its
    // authentic fingerprint should resolve when the pin brings it back.
    let fingerprint = Sha256::new()
        .chain_update(serde_json::to_vec(&(&session.id, source, original.created_at)).unwrap())
        .chain_update(original.content.as_bytes())
        .chain_update([0])
        .chain_update(b"PIN-013")
        .finalize();
    session.compression_events[0].quality = Some(bamboo_domain::SummaryQuality {
        sources: 1,
        retained: 1,
        examples: vec![bamboo_domain::SummaryCheck {
            source: source.clone(),
            outcome: bamboo_domain::SummaryOutcome::Retained,
            fingerprint: hex::encode(fingerprint),
        }],
        ..Default::default()
    });
    session
        .metadata
        .insert(SUMMARY_PINS.into(), json!([key]).to_string());
    session.reopened_compaction_history().unwrap();
    state.storage.save_session(&session).await.unwrap();
    (_home, state, session)
}

const LONG_HISTORY: &str = "/api/v1/sessions/long-archive/compact/history";

#[actix_web::test]
async fn history_keeps_an_old_pin_and_its_owner_reachable_for_unpinning() {
    let (_home, state, session) = long_archive().await;
    let first = &session.compression_events[0];
    let source = &session.messages[0].id;
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    let uri = LONG_HISTORY;
    let get = || test::TestRequest::get().uri(uri).to_request();
    let expanded: Value = test::call_and_read_body_json(&app, get()).await;
    let events = expanded["events"].as_array().unwrap();
    let rows = expanded["sources"].as_array().unwrap();
    assert_eq!((rows.len(), events.len()), (128, 32));
    assert!(rows
        .iter()
        .all(|row| events.iter().any(|event| event["id"] == row["event"])));
    assert_eq!(
        events[0]["id"],
        session.compression_events.last().unwrap().id
    );
    assert!(rows.iter().any(|row| row["id"] == *source
        && row["pinned"] == true
        && row["can_pin"] == true
        && row["event"] == first.id));
    let owner = events.iter().find(|event| event["id"] == first.id).unwrap();
    assert_eq!(owner["quality"]["examples"][0]["code"], "PIN-013");
    assert!(!owner.to_string().contains("fingerprint"));
    let unpin = test::TestRequest::post()
        .uri(uri)
        .set_json(json!({
            "revision":expanded["revision"],"action":"pin","source":source,"pinned":false,
        }))
        .to_request();
    assert_eq!(test::call_service(&app, unpin).await.status(), 200);
    let updated: Value = test::call_and_read_body_json(&app, get()).await;
    assert!(!updated["sources"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["pinned"] == true));
}

#[actix_web::test]
async fn history_pages_reach_every_event_and_load_only_requested_sources() {
    let (_home, state, session) = long_archive().await;
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    let get = |params: &str| {
        test::TestRequest::get()
            .uri(&format!("{LONG_HISTORY}?{params}"))
            .to_request()
    };
    let response = test::call_service(&app, get("limit=5")).await;
    assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
    let initial: Value = test::read_body_json(response).await;
    let revision = initial["revision"].as_str().unwrap();
    assert_eq!(initial["sources"], json!([]));
    assert_eq!(initial["capabilities"]["pin"], true);
    let mut page = initial.clone();
    for (index, expected) in session.compression_events.rchunks(5).enumerate() {
        if index > 0 {
            let cursor = page["next_cursor"].as_str().unwrap();
            page = test::call_and_read_body_json(
                &app,
                get(&format!("limit=5&revision={revision}&cursor={cursor}")),
            )
            .await;
            assert_eq!(page.as_object().unwrap().len(), 4);
        }
        assert_eq!(page["session_id"], session.id);
        assert_eq!(page["revision"], revision);
        let events = page["events"].as_array().unwrap();
        assert_eq!(events.len(), expected.len());
        for (event, original) in events.iter().zip(expected.iter().rev()) {
            assert_eq!(event["id"], original.id);
        }
    }
    assert_eq!(page.get("next_cursor"), Some(&Value::Null));
    let owner = page["events"].as_array().unwrap().last().unwrap();
    assert_eq!(owner["quality"]["examples"][0]["code"], "PIN-013");

    let event = &session.compression_events[0].id;
    let params = format!("limit=3&revision={revision}&event={event}");
    let sources: Value = test::call_and_read_body_json(&app, get(&params)).await;
    let cursor = sources["next_cursor"].as_str().unwrap();
    let more: Value =
        test::call_and_read_body_json(&app, get(&format!("{params}&cursor={cursor}"))).await;
    assert_eq!(more.get("next_cursor"), Some(&Value::Null));
    for (page, expected) in [
        (&sources, &session.messages[3..6]),
        (&more, &session.messages[..3]),
    ] {
        assert_eq!(page.as_object().unwrap().len(), 5);
        assert_eq!(page["session_id"], session.id);
        assert_eq!(page["revision"], revision);
        assert_eq!(page["event"], *event);
        let rows = page["sources"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        for (row, original) in rows.iter().zip(expected.iter().rev()) {
            assert_eq!(row["id"], original.id);
            assert_eq!(row["event"], *event);
        }
    }
    assert_eq!(more["sources"][2]["pinned"], true);
    assert_eq!(more["sources"][2]["can_pin"], true);

    let second = &session.compression_events[1].id;
    let visible: Value = test::call_and_read_body_json(
        &app,
        get(&format!("limit=5&revision={revision}&event={second}")),
    )
    .await;
    assert_eq!(visible["sources"].as_array().unwrap().len(), 5);
    assert_eq!(visible["sources"][0]["id"], session.messages[10].id);
    assert_eq!(visible.get("next_cursor"), Some(&Value::Null));
}

#[actix_web::test]
async fn history_pages_reject_cross_stream_cursors_and_changed_archives() {
    let (_home, state, session) = long_archive().await;
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    let get = |params: &str| {
        test::TestRequest::get()
            .uri(&format!("{LONG_HISTORY}?{params}"))
            .to_request()
    };
    let initial: Value = test::call_and_read_body_json(&app, get("limit=5")).await;
    let revision = initial["revision"].as_str().unwrap();
    let cursor = initial["next_cursor"].as_str().unwrap();
    let event = &session.compression_events[0].id;
    let params = format!("limit=2&revision={revision}&event={event}");
    let sources: Value = test::call_and_read_body_json(&app, get(&params)).await;
    let source_cursor = sources["next_cursor"].as_str().unwrap();
    for invalid in [
        "limit=0".to_string(),
        "limit=33".to_string(),
        format!("limit=129&revision={revision}&event={event}"),
        format!("limit=5&cursor={cursor}"),
        format!("limit=5&event={event}"),
        format!("limit=5&revision={revision}&event=missing"),
        format!("limit=5&revision={revision}&cursor=broken"),
        format!("{params}&cursor={cursor}"),
        format!(
            "limit=2&revision={revision}&event={}&cursor={source_cursor}",
            session.compression_events[1].id
        ),
    ] {
        assert_eq!(
            test::call_service(&app, get(&invalid)).await.status(),
            StatusCode::BAD_REQUEST,
            "{invalid}"
        );
    }
    let unpin = test::TestRequest::post().uri(LONG_HISTORY)
        .set_json(json!({"revision":revision, "action":"pin", "source":session.messages[0].id, "pinned":false})).to_request();
    assert_eq!(test::call_service(&app, unpin).await.status(), 200);
    for stale in [
        format!("limit=5&revision={revision}&cursor={cursor}"),
        params,
    ] {
        assert_eq!(
            test::call_service(&app, get(&stale)).await.status(),
            StatusCode::CONFLICT
        );
    }
}

#[actix_web::test]
async fn history_resolves_checked_identifiers_only_from_authentic_sources() {
    let (_home, state, _, _) = history_fixture(ContextManagementStrategy::Summary, true).await;
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    assert_eq!(
        test::call_service(&app, test::TestRequest::post().uri(ENDPOINT).to_request())
            .await
            .status(),
        200
    );
    let data: Value =
        test::call_and_read_body_json(&app, test::TestRequest::get().uri(HISTORY).to_request())
            .await;
    let review = &data["review"];
    assert_eq!(review["constraints"], 1, "{review}");
    assert_eq!(review["findings"][0]["kind"], "constraint_missing");
    assert_eq!(
        review["findings"][0]["reference"],
        "Wait for approval before release"
    );
    let quality = &data["events"][0]["quality"];
    assert_eq!(quality["recovered"], 1, "{quality}");
    assert_eq!(quality["examples"][0]["code"], "PROOF-713");
    assert!(!quality.to_string().contains("fingerprint"));
    let saved = state.storage.load_session(ID).await.unwrap().unwrap();
    assert!(!serde_json::to_string(&saved.compression_events)
        .unwrap()
        .contains("PROOF-713"));
}

#[actix_web::test]
async fn review_tracks_the_current_version_after_edit_and_restore_without_changing_generation_stats(
) {
    let (_home, state, probe, original) =
        history_fixture(ContextManagementStrategy::Summary, true).await;
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    assert_eq!(
        test::call_service(&app, test::TestRequest::post().uri(ENDPOINT).to_request())
            .await
            .status(),
        200
    );
    let get = || test::TestRequest::get().uri(HISTORY).to_request();
    let initial: Value = test::call_and_read_body_json(&app, get()).await;
    let count = probe.summaries.load(Ordering::SeqCst);
    assert_eq!(
        initial["review"]["findings"][0]["source"],
        original.messages[0].id
    );
    let edit=test::TestRequest::post().uri(HISTORY).set_json(json!({"revision":initial["revision"],"action":"edit","content":"Wait for approval before release. PROOF-713."})).to_request();
    assert_eq!(test::call_service(&app, edit).await.status(), 200);
    let changed: Value = test::call_and_read_body_json(&app, get()).await;
    assert_eq!(changed["review"]["total"], 0);
    assert_eq!(changed["review"]["constraints"], 1);
    assert_eq!(changed["events"], initial["events"]);
    let restore = test::TestRequest::post()
        .uri(HISTORY)
        .set_json(json!({"revision":changed["revision"],"action":"restore","version":0}))
        .to_request();
    assert_eq!(test::call_service(&app, restore).await.status(), 200);
    let latest: Value = test::call_and_read_body_json(&app, get()).await;
    assert_eq!(latest["review"], initial["review"]);
    assert_eq!(probe.summaries.load(Ordering::SeqCst), count);
}

const REVIEW: &str = "/api/v1/sessions/compact-ordinary/compact/review";

#[actix_web::test]
async fn model_review_returns_early_rejects_duplicates_and_disappears_after_a_concurrent_edit() {
    use std::time::Duration;
    let (_home, state, probe, _) = history_fixture(ContextManagementStrategy::Summary, true).await;
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    let get = || test::TestRequest::get().uri(HISTORY).to_request();
    assert_eq!(
        test::call_service(&app, test::TestRequest::post().uri(ENDPOINT).to_request())
            .await
            .status(),
        200
    );
    let before: Value = test::call_and_read_body_json(&app, get()).await;
    let view = &before["model_review"];
    assert_eq!(view["status"], "idle", "{view}");
    assert_eq!(view["model"], SUMMARY);
    assert_eq!(probe.review_calls.load(Ordering::SeqCst), 0);
    let post = || {
        test::TestRequest::post()
            .uri(REVIEW)
            .set_json(json!({"revision":before["revision"],"ticket":view["ticket"]}))
            .to_request()
    };
    probe.pause_review.store(true, Ordering::SeqCst);
    let response = tokio::time::timeout(Duration::from_secs(5), test::call_service(&app, post()))
        .await
        .unwrap();
    assert_eq!(response.status(), 202);
    let start: Value = test::read_body_json(response).await;
    tokio::time::timeout(Duration::from_secs(5), probe.entered.notified())
        .await
        .unwrap();
    let status = || {
        test::TestRequest::get()
            .uri(&format!("{REVIEW}/{}", start["attempt"].as_str().unwrap()))
            .to_request()
    };
    let running: Value = test::call_and_read_body_json(&app, status()).await;
    assert_eq!(running["running"], true);
    assert_eq!(test::call_service(&app, post()).await.status(), 409);
    let edit = test::TestRequest::post()
        .uri(HISTORY)
        .set_json(
            json!({"revision":before["revision"],"action":"edit","content":"Wait for approval."}),
        )
        .to_request();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), test::call_service(&app, edit))
            .await
            .unwrap()
            .status(),
        200
    );
    probe.release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current: Value = test::call_and_read_body_json(&app, status()).await;
            if current["running"] == false {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(test::call_service(&app, post()).await.status(), 409);
    let latest: Value = test::call_and_read_body_json(&app, get()).await;
    assert_eq!(latest["current"]["content"], "Wait for approval.");
    assert_eq!(latest["model_review"]["status"], "idle");
    assert!(latest["model_review"]["findings"].is_null());
    assert_eq!(probe.review_calls.load(Ordering::SeqCst), 1);
}

#[actix_web::test]
async fn model_review_supports_exact_cancellation_and_retry_without_publishing_malformed_text() {
    use std::time::Duration;
    let (_home, state, probe, original) =
        history_fixture(ContextManagementStrategy::Summary, true).await;
    let app = test::init_service(App::new().app_data(state.clone()).configure(agent_routes)).await;
    let get = || test::TestRequest::get().uri(HISTORY).to_request();
    assert_eq!(
        test::call_service(&app, test::TestRequest::post().uri(ENDPOINT).to_request())
            .await
            .status(),
        200
    );
    let before: Value = test::call_and_read_body_json(&app, get()).await;
    let start = |v: &Value| {
        test::TestRequest::post().uri(REVIEW).set_json(json!({"revision":v["revision"],"ticket":v["model_review"]["ticket"],"previous":v["model_review"]["attempt"]})).to_request()
    };
    let cancel = |id: &str| {
        test::TestRequest::post()
            .uri(&format!("{REVIEW}/{id}/cancel"))
            .to_request()
    };
    let mut wrong = before.clone();
    wrong["model_review"]["ticket"] = json!("changed");
    assert_eq!(test::call_service(&app, start(&wrong)).await.status(), 409);
    probe.pause_review.store(true, Ordering::SeqCst);
    let first: Value = test::call_and_read_body_json(&app, start(&before)).await;
    tokio::time::timeout(Duration::from_secs(5), probe.entered.notified())
        .await
        .unwrap();
    assert_eq!(
        test::call_service(&app, cancel("another")).await.status(),
        409
    );
    let attempt = first["attempt"].as_str().unwrap();
    assert_eq!(
        test::call_service(&app, cancel(attempt)).await.status(),
        200
    );
    let mut snapshot: Value = test::call_and_read_body_json(&app, get()).await;
    assert_eq!(snapshot["model_review"]["status"], "cancelled");
    probe.invalid_review.store(true, Ordering::SeqCst);
    for expected in ["failed", "complete"] {
        assert_eq!(
            test::call_service(&app, start(&snapshot)).await.status(),
            202
        );
        assert_eq!(
            test::call_service(&app, cancel(attempt)).await.status(),
            409
        );
        snapshot = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let data: Value = test::call_and_read_body_json(&app, get()).await;
                if data["model_review"]["status"] != "running" {
                    break data;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(snapshot["model_review"]["status"], expected);
        assert!(!snapshot.to_string().contains("private"));
        assert_eq!(before["revision"], snapshot["revision"]);
        assert_eq!(before["events"], snapshot["events"]);
    }
    assert_eq!(
        snapshot["model_review"]["findings"][0]["source"],
        original.messages[0].id
    );
    let continued = state.storage.load_session(ID).await.unwrap().unwrap();
    append_turns(&state, &continued).await;
    let after: Value = test::call_and_read_body_json(&app, get()).await;
    assert_ne!(after["revision"], snapshot["revision"]);
    assert_eq!(after["model_review"], snapshot["model_review"]);
    state
        .config
        .write()
        .await
        .defaults
        .as_mut()
        .unwrap()
        .task_summary = None;
    let rerouted: Value = test::call_and_read_body_json(&app, get()).await;
    assert_eq!(rerouted["revision"], after["revision"]);
    assert_eq!(rerouted["model_review"]["model"], CHAT);
    assert_eq!(rerouted["model_review"]["status"], "idle");
    assert_ne!(
        rerouted["model_review"]["ticket"],
        after["model_review"]["ticket"]
    );
    assert_eq!(test::call_service(&app, start(&after)).await.status(), 409);
    assert_eq!(probe.review_calls.load(Ordering::SeqCst), 3);
    assert_eq!(probe.chat_turns.load(Ordering::SeqCst), 0);
}

// Transparent mutable handles are excluded from exact summary memoization.
struct SnapshottingProbe(Arc<SummaryOnly>);

#[async_trait::async_trait]
impl LLMProvider for SnapshottingProbe {
    fn queued_provider_snapshot(
        &self,
    ) -> bamboo_llm::provider::Result<Option<Arc<dyn LLMProvider>>> {
        Ok(Some(self.0.clone()))
    }

    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max: Option<u32>,
        model: &str,
    ) -> Result<LLMStream, LLMError> {
        self.0.chat_stream(messages, tools, max, model).await
    }
}

#[actix_web::test]
async fn supervisor_chat_rejected_summary_resumes_without_repeated_model_work() {
    use bamboo_agent_core::AgentEvent;
    use bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID as SID;
    let mut outcomes = vec![];
    use ContextManagementStrategy::{MessageSummary, Summary};
    for (strategy, choice, mutable) in [
        (Summary, None, false),
        (MessageSummary, None, false),
        (MessageSummary, None, true),
        (Summary, Some("continue"), false),
        (MessageSummary, Some("compress_less"), false),
        (Summary, Some("compress_less"), false),
    ] {
        let (_home, state, probe, _) = fixture_with_limit(strategy, false, 80_000).await;
        configure_summary_route(&state).await;
        probe.supervisor.store(true, Ordering::SeqCst);
        if mutable {
            let handle: Arc<dyn LLMProvider> = Arc::new(SnapshottingProbe(probe.clone()));
            state.provider_registry.replace_with(ProviderRegistry::new(
                HashMap::from([(PROVIDER.to_owned(), handle)]),
                PROVIDER.to_owned(),
            ));
        }
        probe.large_reduce.store(true, Ordering::SeqCst);
        state
            .storage
            .get_or_create_default_supervisor(CHAT)
            .await
            .unwrap();
        let mut original = state.storage.load_session(SID).await.unwrap().unwrap();
        original.model_ref = Some(ProviderModelRef::new(PROVIDER, CHAT));
        for turn in 0..24 {
            original.add_message(Message::user(format!("Turn {turn}")));
            let context = if turn < 20 {
                " context".repeat(10_000)
            } else {
                String::new()
            };
            original.add_message(Message::assistant(
                format!("Completed turn {turn}.{context}"),
                None,
            ));
        }
        original.set_last_run_status("completed");
        original.synchronize_terminal_runtime_status();
        state.storage.save_session(&original).await.unwrap();
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(bamboo_server::configure_routes),
        )
        .await;
        let mut notices = 0;
        let mut first_calls = 0;
        probe.pause_reduce.store(choice.is_some(), Ordering::SeqCst);
        let endpoint = format!("/api/v1/sessions/{SID}/compact");
        for turn in 1..=if choice.is_some() { 1 } else { 2 } {
            let mut events = state.get_session_event_sender(SID).await.subscribe();
            let response=test::call_service(&app,test::TestRequest::post().uri("/api/v1/chat").peer_addr("127.0.0.1:5700".parse().unwrap())
                .set_json(json!({"session_id":SID,"model":CHAT,"message":format!("Check result {turn}")})).to_request()).await;
            let status = response.status();
            let accepted: Value = test::read_body_json(response).await;
            assert_eq!(status, StatusCode::ACCEPTED, "{accepted}");
            if let Some(choice) = choice {
                tokio::time::timeout(std::time::Duration::from_secs(30), probe.entered.notified())
                    .await
                    .expect("final reduction started");
                let read = || {
                    test::TestRequest::get()
                        .uri(&endpoint)
                        .peer_addr("127.0.0.1:5700".parse().unwrap())
                        .to_request()
                };
                let before: Value = test::call_and_read_body_json(&app, read()).await;
                let id = before["active"]["id"].as_str().unwrap();
                assert_eq!(before["active"]["can_watch_recovery"], true, "{before}");
                let guest = || test::TestRequest::get().uri(&endpoint).to_request();
                let public: Value = test::call_and_read_body_json(&app, guest()).await;
                assert_eq!(public["active"]["can_watch_recovery"], false);
                let denied = test::TestRequest::post()
                    .uri(&format!("{endpoint}/{id}/recovery"))
                    .set_json(json!({"action":"watch"}))
                    .to_request();
                assert_eq!(
                    test::call_service(&app, denied).await.status(),
                    StatusCode::FORBIDDEN
                );
                let send = |id: &str, action: &str| {
                    test::TestRequest::post()
                        .uri(&format!("{endpoint}/{id}/recovery"))
                        .peer_addr("127.0.0.1:5700".parse().unwrap())
                        .set_json(json!({"action":action}))
                        .to_request()
                };
                assert_eq!(
                    test::call_service(&app, send("stale", "watch"))
                        .await
                        .status(),
                    StatusCode::CONFLICT
                );
                assert_eq!(
                    test::call_service(&app, send(id, "compress_less"))
                        .await
                        .status(),
                    StatusCode::CONFLICT
                );
                let watch = test::call_service(&app, send(id, "watch")).await;
                assert_eq!(watch.status(), StatusCode::ACCEPTED);
                probe.release.notify_one();
                let offer = tokio::time::timeout(std::time::Duration::from_secs(15), async {
                    loop {
                        let current: Value = test::call_and_read_body_json(&app, read()).await;
                        assert_eq!(current["active"]["id"], id, "{current}");
                        if current["active"]["recovery"]["dispatch"] == "awaiting_choice" {
                            break current;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(40)).await;
                    }
                })
                .await
                .unwrap();
                let public: Value = test::call_and_read_body_json(&app, guest()).await;
                assert!(public["active"]["recovery"].is_null());
                let decision = &offer["active"]["recovery"];
                let verified = decision["verified_input_tokens"].as_u64().unwrap();
                assert!(
                    verified <= 254000 && verified > decision["projected_tokens"].as_u64().unwrap()
                );
                assert_eq!(decision["trigger_tokens"], 204800);
                assert_eq!(decision["input_limit"], 254000);
                assert_eq!(decision["can_continue"], true, "{decision}");
                assert_eq!(decision["can_compress_less"], true);
                assert_eq!(probe.chat_turns.load(Ordering::SeqCst), 0);
                assert_eq!(
                    test::call_service(&app, send(id, choice)).await.status(),
                    StatusCode::ACCEPTED
                );
                assert_eq!(
                    test::call_service(&app, send(id, choice)).await.status(),
                    StatusCode::CONFLICT
                );
            }
            let saved = tokio::time::timeout(std::time::Duration::from_secs(90), async {
                loop {
                    let saved = state.storage.load_session(SID).await.unwrap().unwrap();
                    if saved.last_run_status().as_deref() == Some("error") {
                        panic!("{:?}", saved.last_run_error());
                    }
                    if saved.messages.len() >= original.messages.len() + 2 * turn
                        && saved.last_run_status().as_deref() == Some("completed")
                    {
                        break saved;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
                }
            })
            .await
            .unwrap();
            while let Ok(event) = events.try_recv() {
                if let AgentEvent::ContextCompressionStatus { status, .. } = event {
                    if status.starts_with("failed_postcondition:") {
                        notices += 1;
                    }
                }
            }
            let metric: Value = test::call_and_read_body_json(
                &app,
                test::TestRequest::get()
                    .uri(&format!("/api/v1/sessions/{SID}/compact"))
                    .to_request(),
            )
            .await;
            let calls = probe.summaries.load(Ordering::SeqCst);
            eprintln!(
                "RESULT {strategy:?} mutable={mutable} turn={turn} calls={calls} chat={} notices={notices}",
                probe.chat_turns.load(Ordering::SeqCst)
            );
            assert_eq!(saved.supervisor_management, original.supervisor_management);
            assert_eq!(
                saved.supervisor_incarnation_id(),
                original.supervisor_incarnation_id()
            );
            assert_eq!(
                saved
                    .messages
                    .iter()
                    .filter(|m| m.content == format!("Check result {turn}"))
                    .count(),
                1
            );
            if choice == Some("compress_less") {
                assert_eq!(probe.chat_turns.load(Ordering::SeqCst), 1);
                assert_eq!(saved.compression_events.len(), 1);
                assert_eq!(metric["applied"]["compressed_less"], true);
                let event = &saved.compression_events[0];
                assert!(event.compressed_less);
                let projection = event.projection.as_ref().unwrap();
                assert!(projection.after > 64_000 && projection.after < 204_800);
                assert!(projection.before > projection.after);
                assert!(!saved.messages.last().unwrap().compressed);
                continue;
            }
            assert!(saved.compression_events.is_empty());
            assert!(saved.conversation_summary.is_none());
            let diagnostic = &metric["last_attempt"]["recovery"];
            assert_eq!(diagnostic["dispatch"], "continuing", "{metric}");
            assert_eq!(diagnostic["reason"], "above_target");
            assert_eq!(diagnostic["target_tokens"], 64000);
            assert!(
                diagnostic["input_limit"].as_u64().unwrap()
                    > diagnostic["estimated_input_tokens"].as_u64().unwrap()
            );
            if turn == 1 {
                assert!(
                    diagnostic["projected_tokens"]
                        .as_u64()
                        .is_some_and(|n| n > 64000 && n < 204800),
                    "{metric}"
                );
            }
            assert!(!metric.to_string().contains("Check result"));
            for row in &original.messages {
                let current = saved
                    .messages
                    .iter()
                    .find(|m| m.id == row.id)
                    .expect("original row");
                assert_eq!(current.content, row.content);
                assert_eq!(current.compressed, row.compressed);
            }
            assert_eq!(probe.chat_turns.load(Ordering::SeqCst), turn);
            if turn == 1 {
                first_calls = calls;
                assert!(calls > 0);
            }
        }
        if choice.is_none() {
            outcomes.push((first_calls, probe.summaries.load(Ordering::SeqCst), notices));
        }
    }
    assert!(
        outcomes
            .iter()
            .all(|(first, all, count)| first == all && *count == 1),
        "{outcomes:?}"
    );
}
