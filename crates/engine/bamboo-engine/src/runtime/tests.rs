use std::sync::Arc;
use std::sync::{Mutex, OnceLock};
use tokio::sync::MutexGuard;

use async_trait::async_trait;
use bamboo_agent_core::composition::CompositionExecutor;
use bamboo_agent_core::storage::Storage;
use bamboo_agent_core::tools::{
    execute_tool_call, handle_tool_result_with_agentic_support, AgenticToolResult, FunctionCall,
    ToolCall, ToolError, ToolExecutor, ToolHandlingOutcome, ToolRegistry, ToolResult, ToolSchema,
};
use bamboo_agent_core::{AgentEvent, Message, Session};
use bamboo_domain::RuntimeSessionPersistence;
use bamboo_llm::{LLMChunk, LLMError, LLMProvider, LLMStream};
use bamboo_tools::BuiltinToolExecutor;
use futures::stream;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::{mpsc, RwLock};
use tokio_util::sync::CancellationToken;

use super::config::AgentLoopConfig;

/// Legacy executors supply unscoped text through the original API.
pub(crate) fn fixed_guidance(text: &'static str) -> Arc<dyn ToolExecutor> {
    struct Fixed(&'static str);
    #[async_trait]
    impl ToolExecutor for Fixed {
        async fn execute(&self, _: &ToolCall) -> Result<ToolResult, ToolError> {
            unreachable!()
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            Vec::new()
        }

        fn tool_guidance(&self) -> Option<String> {
            Some(self.0.to_owned())
        }
    }
    Arc::new(Fixed(text))
}

// All tests that mutate the process-wide environment cache share this lock.
// Only synchronous tests may use the blocking entry points.
static ENV_CACHE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub(crate) fn env_cache_lock_acquire() -> MutexGuard<'static, ()> {
    ENV_CACHE_LOCK.blocking_lock()
}

fn reset_prompt_safe_env_cache() {
    let empty_data_dir = tempfile::tempdir().expect("temp dir for empty config");
    let _ = bamboo_config::Config::from_data_dir(Some(empty_data_dir.path().to_path_buf()));
}

pub(crate) async fn isolate_prompt_safe_env_cache() -> MutexGuard<'static, ()> {
    let guard = ENV_CACHE_LOCK.lock().await;
    reset_prompt_safe_env_cache();
    guard
}

pub(crate) fn isolate_prompt_safe_env_cache_blocking() -> MutexGuard<'static, ()> {
    let guard = env_cache_lock_acquire();
    reset_prompt_safe_env_cache();
    guard
}

fn make_tool_call(id: &str, name: &str, arguments: &str) -> ToolCall {
    ToolCall {
        id: id.to_string(),
        tool_type: "function".to_string(),
        function: FunctionCall {
            name: name.to_string(),
            arguments: arguments.to_string(),
        },
    }
}

#[test]
fn agent_loop_config_default() {
    let config = AgentLoopConfig::default();
    assert!(config.system_prompt.is_none());
    assert!(config.additional_tool_schemas.is_empty());
    assert!(config.tool_registry.is_empty());
    assert!(config.skill_manager.is_none());
    assert!(config.selected_skill_ids.is_none());
    assert!(config.disabled_tools.is_empty());
    assert!(!config.skip_initial_user_message);
    // Issue #221: no budget configured anywhere means unlimited, matching
    // every other resource knob's opt-in-only default. The round cap follows
    // the same posture: `max_rounds: None` = unlimited (the historical
    // hard-coded 200-round default was removed).
    assert_eq!(config.run_budget, bamboo_config::RunBudgetConfig::default());
    assert_eq!(config.run_budget.max_rounds, None);
}

/// Issue #221 plumb-through (engine hop): `ExecuteRequestBuilder::run_budget`
/// is the exact setter the server's `agent_spawn::build_execute_request`
/// calls when the HTTP request carried an override — verify it lands
/// unmodified on the built `ExecuteRequest`, ready for
/// `AgentRuntime::execute` to merge against the config-level default.
#[test]
fn execute_request_builder_carries_run_budget_override_through_to_the_request() {
    use super::runtime::ExecuteRequestBuilder;
    use tokio_util::sync::CancellationToken;

    let (tx, _rx) = mpsc::channel(1);
    let override_budget = bamboo_config::RunBudgetConfig {
        max_total_tokens: Some(42_000),
        max_tool_calls: Some(7),
        max_subagents: None,
        max_rounds: Some(200),
    };

    let request = ExecuteRequestBuilder::new("hello", tx, CancellationToken::new())
        .run_budget(override_budget)
        .build();

    assert_eq!(request.run_budget, Some(override_budget));
}

/// Building WITHOUT `.run_budget(..)` leaves it `None` — `AgentRuntime::execute`
/// must read that as "use the config-level default", not "unlimited".
#[test]
fn execute_request_builder_defaults_run_budget_to_none() {
    use super::runtime::ExecuteRequestBuilder;
    use tokio_util::sync::CancellationToken;

    let (tx, _rx) = mpsc::channel(1);
    let request = ExecuteRequestBuilder::new("hello", tx, CancellationToken::new()).build();

    assert!(request.run_budget.is_none());
}

#[test]
fn execute_request_builder_keeps_role_overrides_independent() {
    use super::model_roster::{ModelRoster, RoleModel};
    use super::ExecuteRequestBuilder;

    let (tx, _) = mpsc::channel(1);
    let provider: Arc<dyn LLMProvider> = Arc::new(NeverCalledTranscriptProvider);
    let roster = ModelRoster {
        fast: RoleModel::from_parts(None, Some(provider.clone())),
        background: RoleModel::from_parts(Some("background".into()), None),
        summarization: Some(RoleModel::default()),
        ..Default::default()
    };
    let request = ExecuteRequestBuilder::new("test", tx, CancellationToken::new())
        .model("replaced")
        .model_roster(roster)
        .fast_model("fast")
        .background_model_provider(provider.clone())
        .build();
    let models = request.model_roster;
    assert!(models.model.is_none());
    assert!(models.summarization.is_none());
    for (role, name) in [(models.fast, "fast"), (models.background, "background")] {
        let role = role.unwrap();
        assert_eq!(role.name.as_deref(), Some(name));
        assert!(Arc::ptr_eq(&role.provider_override.unwrap(), &provider));
    }
}

#[test]
fn completed_tool_trace_observation_gate_requires_normal_durable_completion() {
    let successful: crate::runtime::runner::Result<()> = Ok(());
    let mut session = Session::new("reuse-observation-gate", "test-model");
    let mut completed = bamboo_domain::AgentRuntimeState::new(&session.id);
    completed.status = bamboo_domain::AgentStatusState::Completed;
    session.agent_runtime_state = Some(completed);

    assert!(super::runtime::should_observe_completed_tool_trace(
        &successful,
        true,
        &session,
    ));
    assert!(!super::runtime::should_observe_completed_tool_trace(
        &successful,
        false,
        &session,
    ));

    session.metadata.insert(
        "runtime.completion_reason".to_string(),
        "future_non_normal_reason".to_string(),
    );
    assert!(
        !super::runtime::should_observe_completed_tool_trace(&successful, true, &session),
        "any exceptional completion reason must not feed reuse discovery"
    );
    session.metadata.remove("runtime.completion_reason");

    session.metadata.insert(
        "runtime.suspend_reason".to_string(),
        "awaiting_clarification".to_string(),
    );
    if let Some(state) = session.agent_runtime_state.as_mut() {
        state.status = bamboo_domain::AgentStatusState::Suspended;
    }
    assert!(!super::runtime::should_observe_completed_tool_trace(
        &successful,
        true,
        &session,
    ));

    session.metadata.remove("runtime.suspend_reason");
    if let Some(state) = session.agent_runtime_state.as_mut() {
        state.status = bamboo_domain::AgentStatusState::Completed;
    }
    let cancelled: crate::runtime::runner::Result<()> =
        Err(bamboo_agent_core::AgentError::Cancelled);
    assert!(!super::runtime::should_observe_completed_tool_trace(
        &cancelled, true, &session,
    ));
}

#[tokio::test]
async fn need_clarification_sends_event() {
    let (event_tx, mut event_rx) = mpsc::channel(8);
    let tools: Arc<dyn ToolExecutor> = Arc::new(BuiltinToolExecutor::new());
    let mut session = Session::new("s1", "test-model");
    let tool_call = make_tool_call("call_parent", "smart_tool", "{}");
    let result = ToolResult {
        success: true,
        result: serde_json::to_string(&AgenticToolResult::NeedClarification {
            question: "Which file should I inspect?".to_string(),
            options: Some(vec!["src/main.rs".to_string(), "src/lib.rs".to_string()]),
        })
        .unwrap(),
        display_preference: None,
        images: Vec::new(),
    };

    let outcome = handle_tool_result_with_agentic_support(
        &result,
        &tool_call,
        &event_tx,
        &mut session,
        tools.as_ref(),
        bamboo_agent_core::tools::ToolExecutionSessionFlags::default(),
        None,
    )
    .await;

    assert_eq!(outcome, ToolHandlingOutcome::AwaitingClarification);
    let pending = session
        .pending_question
        .as_ref()
        .expect("agentic clarification should persist pending question");
    assert_eq!(pending.tool_call_id, "call_parent");
    assert_eq!(pending.tool_name, "smart_tool");
    assert_eq!(pending.question, "Which file should I inspect?");
    assert_eq!(
        pending.options,
        vec!["src/main.rs".to_string(), "src/lib.rs".to_string()]
    );
    assert_eq!(
        session
            .metadata
            .get("runtime.suspend_reason")
            .map(String::as_str),
        Some("awaiting_clarification")
    );

    let event = event_rx.recv().await.expect("missing clarification event");
    match event {
        AgentEvent::NeedClarification {
            question,
            options,
            tool_call_id,
            tool_name,
            ..
        } => {
            assert_eq!(question, "Which file should I inspect?");
            assert_eq!(
                options,
                Some(vec!["src/main.rs".to_string(), "src/lib.rs".to_string()])
            );
            assert_eq!(tool_call_id.as_deref(), Some("call_parent"));
            assert_eq!(tool_name.as_deref(), Some("smart_tool"));
        }
        other => panic!("unexpected event: {other:?}"),
    }
}

#[tokio::test]
async fn need_more_actions_executes_sub_actions() {
    let (event_tx, mut event_rx) = mpsc::channel(16);
    let tools: Arc<dyn ToolExecutor> = Arc::new(BuiltinToolExecutor::new());
    let mut session = Session::new("s2", "test-model");
    let file = tempfile::NamedTempFile::new().unwrap();
    tokio::fs::write(file.path(), "workspace context\n")
        .await
        .unwrap();
    let sub_action = make_tool_call(
        "call_sub",
        "Read",
        &serde_json::json!({
            "file_path": file.path()
        })
        .to_string(),
    );
    let parent_call = make_tool_call("call_parent", "smart_tool", "{}");
    let result = ToolResult {
        success: true,
        result: serde_json::to_string(&AgenticToolResult::NeedMoreActions {
            actions: vec![sub_action.clone()],
            reason: "Need workspace context".to_string(),
        })
        .unwrap(),
        display_preference: None,
        images: Vec::new(),
    };

    let outcome = handle_tool_result_with_agentic_support(
        &result,
        &parent_call,
        &event_tx,
        &mut session,
        tools.as_ref(),
        bamboo_agent_core::tools::ToolExecutionSessionFlags::default(),
        None,
    )
    .await;

    assert_eq!(outcome, ToolHandlingOutcome::Continue);
    assert!(session.messages.iter().any(|message| {
        message.tool_call_id.as_deref() == Some("call_sub") && !message.content.is_empty()
    }));

    let mut saw_sub_start = false;
    let mut saw_sub_complete = false;

    while let Ok(event) = event_rx.try_recv() {
        match event {
            AgentEvent::ToolStart { tool_call_id, .. } if tool_call_id == "call_sub" => {
                saw_sub_start = true;
            }
            AgentEvent::ToolComplete { tool_call_id, .. } if tool_call_id == "call_sub" => {
                saw_sub_complete = true;
            }
            _ => {}
        }
    }

    assert!(saw_sub_start);
    assert!(saw_sub_complete);
}

#[tokio::test]
async fn execute_tool_call_falls_back_when_composition_misses_tool() {
    let tools: Arc<dyn ToolExecutor> = Arc::new(BuiltinToolExecutor::new());
    let composition_executor = Arc::new(CompositionExecutor::new(Arc::new(ToolRegistry::new())));
    let file = tempfile::NamedTempFile::new().unwrap();
    tokio::fs::write(file.path(), "fallback\n").await.unwrap();
    let tool_call = make_tool_call(
        "call_sub",
        "Read",
        &serde_json::json!({
            "file_path": file.path(),
        })
        .to_string(),
    );

    let result = execute_tool_call(&tool_call, tools.as_ref(), Some(composition_executor))
        .await
        .expect("fallback execution should succeed");

    assert!(result.success);
    assert!(!result.result.is_empty());
}

struct CompletedTranscriptProvider;

#[async_trait]
impl LLMProvider for CompletedTranscriptProvider {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[bamboo_agent_core::tools::ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, LLMError> {
        Ok(Box::pin(stream::iter(vec![
            Ok(LLMChunk::Token("durable final answer".to_string())),
            Ok(LLMChunk::Done),
        ])))
    }
}

struct BirthCheckedDirectProvider {
    router: Arc<crate::session_activation::SessionActivationRouter>,
    target: Session,
    observed: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait]
impl LLMProvider for BirthCheckedDirectProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[bamboo_agent_core::tools::ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
    ) -> Result<LLMStream, LLMError> {
        let run_id = self.router.current_run_id(&self.target.id).await.unwrap();
        let router = self.router.clone();
        let target = self.target.clone();
        tokio::task::spawn_blocking(move || {
            let guard = bamboo_domain::SessionActivationPort::retain_expected_run_blocking(
                router.as_ref(),
                &target.id,
                target.created_at,
                &run_id,
            )
            .unwrap();
            assert!(guard.matches(&target.id, target.created_at, &run_id));
        })
        .await
        .unwrap();
        self.observed
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        CompletedTranscriptProvider
            .chat_stream(messages, tools, max_output_tokens, model)
            .await
    }
}

#[tokio::test]
async fn direct_registered_execution_binds_birth_before_provider_input() {
    let router = crate::session_activation::SessionActivationRouter::new();
    let mut session = Session::new("birth-bound-sdk-direct", "test-model");
    session.add_message(Message::user("complete this registered run"));
    let observed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let provider = Arc::new(BirthCheckedDirectProvider {
        router: router.clone(),
        target: session.clone(),
        observed: observed.clone(),
    });
    let (_temp, agent, storage) = build_direct_execute_agent_with_router(
        provider,
        None,
        None,
        bamboo_llm::Config::default(),
        Arc::new(bamboo_skills::SkillManager::new()),
        Some(router.clone()),
    )
    .await;
    storage.save_session(&session).await.unwrap();
    let lease = agent.begin_direct_execution(&session.id).await.unwrap();
    let run_id = router.current_run_id(&session.id).await.unwrap();
    let query = router.clone();
    let target = session.clone();
    let conflict = tokio::task::spawn_blocking(move || {
        bamboo_domain::SessionActivationPort::retain_expected_run_blocking(
            query.as_ref(),
            &target.id,
            target.created_at,
            &run_id,
        )
    })
    .await
    .unwrap()
    .err()
    .unwrap();
    assert_eq!(
        conflict.reason,
        bamboo_domain::SessionRunConflictReason::UnboundLifetime
    );
    let (event_tx, mut event_rx) = mpsc::channel(256);
    let drain = tokio::spawn(async move { while event_rx.recv().await.is_some() {} });
    agent
        .execute_direct_registered(
            &mut session,
            direct_request(event_tx, CancellationToken::new()),
            lease,
        )
        .await
        .unwrap();
    drain.await.unwrap();
    assert_eq!(observed.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(router.current_run_id(&session.id).await, None);
}

struct PartialThenTerminalErrorProvider;

#[async_trait]
impl LLMProvider for PartialThenTerminalErrorProvider {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[bamboo_agent_core::tools::ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, LLMError> {
        // An early indexed argument fragment has neither provider id nor tool
        // name yet.  Finalizing ToolCallAccumulator would drop it; the
        // interrupted-output snapshot must retain it verbatim without inventing
        // an id or exposing it as an executable Message::tool_calls entry.
        let partial_call = ToolCall {
            id: String::new(),
            tool_type: String::new(),
            function: FunctionCall {
                name: String::new(),
                arguments: r#"{"file_path""#.to_string(),
            },
        };
        Ok(Box::pin(stream::iter(vec![
            Ok(LLMChunk::Token("visible before failure".to_string())),
            Ok(LLMChunk::ToolCallsIndexed(vec![(0, partial_call)])),
            Err(LLMError::Api(
                "authentication error: intentional terminal stream failure".to_string(),
            )),
        ])))
    }
}

struct NeverCalledTranscriptProvider;

#[async_trait]
impl LLMProvider for NeverCalledTranscriptProvider {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[bamboo_agent_core::tools::ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, LLMError> {
        panic!("pre-cancelled direct execute must not call the provider")
    }
}

struct ImmediateTerminalErrorProvider;

#[async_trait]
impl LLMProvider for ImmediateTerminalErrorProvider {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[bamboo_agent_core::tools::ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, LLMError> {
        Err(LLMError::Api(
            "authentication error: original execution failure".to_string(),
        ))
    }
}

struct MidLoopThenPartialErrorProvider {
    calls: AtomicUsize,
}

struct CompletedReuseTraceProvider {
    calls: AtomicUsize,
}

struct RetryBeforeStreamThenSuccessProvider {
    calls: AtomicUsize,
}

struct EmptyAssistantResponseProvider {
    calls: AtomicUsize,
}

#[async_trait]
impl LLMProvider for EmptyAssistantResponseProvider {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, LLMError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(call, 0, "an empty assistant response must not be retried");
        Ok(Box::pin(stream::iter(vec![
            Ok(LLMChunk::ResponseId("resp_empty_740".to_string())),
            Ok(LLMChunk::Token(" \n ".to_string())),
            Ok(LLMChunk::Done),
        ])))
    }
}

struct AlwaysTransientProvider {
    calls: AtomicUsize,
}

struct BootstrapStallThenSuccessProvider {
    calls: AtomicUsize,
}

struct TransportStallThenSuccessProvider {
    calls: AtomicUsize,
}

#[async_trait]
impl LLMProvider for AlwaysTransientProvider {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, LLMError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(LLMError::Api(
            "temporary provider dispatch failure".to_string(),
        ))
    }
}

#[async_trait]
impl LLMProvider for BootstrapStallThenSuccessProvider {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, LLMError> {
        match self.calls.fetch_add(1, Ordering::SeqCst) {
            0 => std::future::pending::<Result<LLMStream, LLMError>>().await,
            1 => Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::Token("bootstrap retry recovered".to_string())),
                Ok(LLMChunk::Done),
            ]))),
            call => panic!("unexpected LLM call {call}"),
        }
    }
}

#[async_trait]
impl LLMProvider for TransportStallThenSuccessProvider {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, LLMError> {
        match self.calls.fetch_add(1, Ordering::SeqCst) {
            0 => Ok(Box::pin(stream::pending())),
            1 => Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::Token("transport retry recovered".to_string())),
                Ok(LLMChunk::Done),
            ]))),
            call => panic!("unexpected LLM call {call}"),
        }
    }
}

#[async_trait]
impl LLMProvider for RetryBeforeStreamThenSuccessProvider {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, LLMError> {
        match self.calls.fetch_add(1, Ordering::SeqCst) {
            0 => Err(LLMError::Api(
                "temporary provider dispatch failure".to_string(),
            )),
            1 => Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::Token("retry recovered".to_string())),
                Ok(LLMChunk::Done),
            ]))),
            call => panic!("unexpected LLM call {call}"),
        }
    }
}

#[async_trait]
impl LLMProvider for MidLoopThenPartialErrorProvider {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, LLMError> {
        match self.calls.fetch_add(1, Ordering::SeqCst) {
            0 => Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::ToolCalls(vec![make_tool_call(
                    "mid-loop-call",
                    "Read",
                    r#"{"file_path":"demo"}"#,
                )])),
                Ok(LLMChunk::Done),
            ]))),
            1 => {
                let fragment = ToolCall {
                    id: String::new(),
                    tool_type: String::new(),
                    function: FunctionCall {
                        name: String::new(),
                        arguments: "{\"next".to_string(),
                    },
                };
                Ok(Box::pin(stream::iter(vec![
                    Ok(LLMChunk::Token("second-round partial".to_string())),
                    Ok(LLMChunk::ToolCallsIndexed(vec![(0, fragment)])),
                    Err(LLMError::Api(
                        "authentication error: terminal second-round failure".to_string(),
                    )),
                ])))
            }
            call => panic!("unexpected LLM call {call}"),
        }
    }
}

#[async_trait]
impl LLMProvider for CompletedReuseTraceProvider {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, LLMError> {
        match self.calls.fetch_add(1, Ordering::SeqCst) {
            0 => Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::ToolCalls(vec![
                    make_tool_call("reuse-read", "Read", r#"{"file_path":"demo.txt"}"#),
                    make_tool_call("reuse-grep", "Grep", r#"{"pattern":"needle","path":"."}"#),
                ])),
                Ok(LLMChunk::Done),
            ]))),
            1 => Ok(Box::pin(stream::iter(vec![
                Ok(LLMChunk::Token("reuse trace completed".to_string())),
                Ok(LLMChunk::Done),
            ]))),
            call => panic!("unexpected LLM call {call}"),
        }
    }
}

struct SuccessfulReadToolExecutor;

struct SuccessfulReuseTraceToolExecutor;

#[async_trait]
impl ToolExecutor for SuccessfulReadToolExecutor {
    async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
        assert_eq!(call.id, "mid-loop-call");
        Ok(ToolResult {
            success: true,
            result: "mid-loop tool result".to_string(),
            display_preference: None,
            images: Vec::new(),
        })
    }

    fn list_tools(&self) -> Vec<ToolSchema> {
        vec![ToolSchema {
            schema_type: "function".to_string(),
            function: bamboo_agent_core::tools::FunctionSchema {
                name: "Read".to_string(),
                description: "test read".to_string(),
                parameters: serde_json::json!({"type": "object"}),
            },
        }]
    }
}

#[async_trait]
impl ToolExecutor for SuccessfulReuseTraceToolExecutor {
    async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
        assert!(matches!(call.function.name.as_str(), "Read" | "Grep"));
        Ok(ToolResult {
            success: true,
            result: format!("{} completed", call.function.name),
            display_preference: None,
            images: Vec::new(),
        })
    }

    fn list_tools(&self) -> Vec<ToolSchema> {
        ["Read", "Grep"]
            .into_iter()
            .map(|name| ToolSchema {
                schema_type: "function".to_string(),
                function: bamboo_agent_core::tools::FunctionSchema {
                    name: name.to_string(),
                    description: format!("test {name}"),
                    parameters: serde_json::json!({"type": "object"}),
                },
            })
            .collect()
    }
}

struct FailingCheckpointPersistence {
    attempts: AtomicUsize,
}

struct FailingCompletedCheckpointPersistence {
    attempts: AtomicUsize,
}

#[async_trait]
impl RuntimeSessionPersistence for FailingCheckpointPersistence {
    async fn save_runtime_session(&self, _session: &mut Session) -> std::io::Result<()> {
        Ok(())
    }

    async fn checkpoint_runtime_session(&self, session: &mut Session) -> std::io::Result<()> {
        if session.metadata.contains_key("llm_request_render") {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            Err(std::io::Error::other("intentional checkpoint failure"))
        } else {
            // The model-context ledger has its own fail-closed checkpoint test.
            // This mock targets only the shared post-execution checkpoint whose
            // failure must not replace the provider's original error.
            Ok(())
        }
    }
}

#[async_trait]
impl RuntimeSessionPersistence for FailingCompletedCheckpointPersistence {
    async fn save_runtime_session(&self, _session: &mut Session) -> std::io::Result<()> {
        Ok(())
    }

    async fn checkpoint_runtime_session(&self, session: &mut Session) -> std::io::Result<()> {
        if session
            .agent_runtime_state
            .as_ref()
            .is_some_and(|state| matches!(state.status, bamboo_domain::AgentStatusState::Completed))
        {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            Err(std::io::Error::other(
                "intentional final checkpoint failure",
            ))
        } else {
            Ok(())
        }
    }
}

pub(super) async fn build_direct_execute_agent(
    provider: Arc<dyn LLMProvider>,
    persistence_override: Option<Arc<dyn RuntimeSessionPersistence>>,
    tools_override: Option<Arc<dyn ToolExecutor>>,
) -> (tempfile::TempDir, crate::runtime::Agent, Arc<dyn Storage>) {
    build_direct_execute_agent_with_config(
        provider,
        persistence_override,
        tools_override,
        bamboo_llm::Config::default(),
    )
    .await
}

async fn build_direct_execute_agent_with_config(
    provider: Arc<dyn LLMProvider>,
    persistence_override: Option<Arc<dyn RuntimeSessionPersistence>>,
    tools_override: Option<Arc<dyn ToolExecutor>>,
    config: bamboo_llm::Config,
) -> (tempfile::TempDir, crate::runtime::Agent, Arc<dyn Storage>) {
    build_direct_execute_agent_with_config_and_skill_manager(
        provider,
        persistence_override,
        tools_override,
        config,
        Arc::new(bamboo_skills::SkillManager::new()),
    )
    .await
}

async fn build_direct_execute_agent_with_config_and_skill_manager(
    provider: Arc<dyn LLMProvider>,
    persistence_override: Option<Arc<dyn RuntimeSessionPersistence>>,
    tools_override: Option<Arc<dyn ToolExecutor>>,
    config: bamboo_llm::Config,
    skill_manager: Arc<bamboo_skills::SkillManager>,
) -> (tempfile::TempDir, crate::runtime::Agent, Arc<dyn Storage>) {
    build_direct_execute_agent_with_router(
        provider,
        persistence_override,
        tools_override,
        config,
        skill_manager,
        None,
    )
    .await
}

async fn build_direct_execute_agent_with_router(
    provider: Arc<dyn LLMProvider>,
    persistence_override: Option<Arc<dyn RuntimeSessionPersistence>>,
    tools_override: Option<Arc<dyn ToolExecutor>>,
    config: bamboo_llm::Config,
    skill_manager: Arc<bamboo_skills::SkillManager>,
    router: Option<Arc<crate::session_activation::SessionActivationRouter>>,
) -> (tempfile::TempDir, crate::runtime::Agent, Arc<dyn Storage>) {
    let temp = tempfile::tempdir().expect("tempdir");
    let session_store = Arc::new(
        bamboo_storage::SessionStoreV2::new(temp.path().join("sessions"))
            .await
            .expect("session store"),
    );
    let storage: Arc<dyn Storage> = session_store.clone();
    let persistence = persistence_override.unwrap_or_else(|| {
        Arc::new(bamboo_storage::LockedSessionStore::new(storage.clone()))
            as Arc<dyn RuntimeSessionPersistence>
    });
    let metrics = bamboo_metrics::MetricsCollector::spawn(
        Arc::new(bamboo_metrics::SqliteMetricsStorage::new(
            temp.path().join("metrics.db"),
        )),
        7,
    );
    let mut builder = crate::runtime::Agent::builder()
        .storage(storage.clone())
        .persistence(persistence)
        .attachment_reader(session_store)
        .skill_manager(skill_manager)
        .metrics_collector(metrics)
        .config(Arc::new(RwLock::new(config)))
        .provider(provider)
        .memory_store(bamboo_memory::memory_store::MemoryStore::new(
            temp.path().join("jiandu"),
        ))
        .default_tools(tools_override.unwrap_or_else(|| Arc::new(BuiltinToolExecutor::new())));
    if let Some(router) = router {
        builder = builder.activation_router(router);
    }
    let agent = builder.build().expect("direct execute agent");
    (temp, agent, storage)
}

fn direct_request(
    event_tx: mpsc::Sender<AgentEvent>,
    cancel_token: CancellationToken,
) -> crate::runtime::ExecuteRequest {
    crate::runtime::ExecuteRequestBuilder::new("", event_tx, cancel_token)
        .model("test-model")
        .build()
}

#[tokio::test]
async fn background_message_summary_requires_feature_flag() {
    use bamboo_compression::{BudgetStrategy, TokenBudget};
    use std::time::Duration;
    use tokio::sync::Notify;

    #[derive(Default)]
    struct SummaryProbe {
        summary_started: Notify,
        main_requests: AtomicUsize,
    }

    #[async_trait]
    impl LLMProvider for SummaryProbe {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[ToolSchema],
            _max_output_tokens: Option<u32>,
            model: &str,
        ) -> Result<LLMStream, LLMError> {
            if model == "flag-summary-model" {
                self.summary_started.notify_one();
                return std::future::pending().await;
            }
            self.main_requests.fetch_add(1, Ordering::SeqCst);
            Ok(Box::pin(stream::iter([
                Ok(LLMChunk::Token("main reply".into())),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    for enabled in [false, true] {
        let mut config = bamboo_llm::Config::default();
        assert!(!config.features.async_message_summary);
        config.context_management.strategy =
            bamboo_config::ContextManagementStrategy::MessageSummary;
        config.features.async_message_summary = enabled;
        let probe = Arc::new(SummaryProbe::default());
        let (directory, agent, storage) =
            build_direct_execute_agent_with_config(probe.clone(), None, None, config).await;
        let mut session = Session::new("async-message-summary-feature", "test-model");
        session.token_budget = Some(TokenBudget::with_safety_margin(
            32_000,
            1_000,
            BudgetStrategy::default(),
            0,
        ));
        session.add_message(Message::user("Earlier design requirements. ".repeat(500)));
        session.add_message(Message::assistant("Earlier design was verified.", None));
        session.add_message(Message::user("Continue with the current request."));
        session.force_manual_compression = Some(String::new());
        storage.save_session(&session).await.unwrap();
        let cancel = CancellationToken::new();
        let (event_tx, _events) = mpsc::channel(64);
        let request = crate::runtime::ExecuteRequestBuilder::new("", event_tx, cancel.clone())
            .model("test-model")
            .summarization_model("flag-summary-model")
            .summarization_model_provider(probe.clone())
            .app_data_dir(directory.path().to_path_buf())
            .build();
        {
            let execute = agent.execute(&mut session, request);
            tokio::pin!(execute);
            if enabled {
                tokio::time::timeout(Duration::from_secs(5), &mut execute)
                    .await
                    .expect("the enabled background job must not wait on a summary")
                    .unwrap();
                tokio::time::timeout(Duration::from_secs(5), probe.summary_started.notified())
                    .await
                    .expect("the enabled summary provider should be started");
                assert_eq!(probe.main_requests.load(Ordering::SeqCst), 1);
                cancel.cancel();
            } else {
                tokio::select! {
                    _ = &mut execute => panic!("the disabled flag must retain synchronous compression"),
                    started = tokio::time::timeout(Duration::from_secs(5), probe.summary_started.notified()) => {
                        started.expect("the synchronous summary provider should be started");
                    }
                }
                assert_eq!(probe.main_requests.load(Ordering::SeqCst), 0);
                cancel.cancel();
                let result = tokio::time::timeout(Duration::from_secs(5), &mut execute)
                    .await
                    .expect("cancellation must release the synchronous summary");
                assert!(matches!(
                    result,
                    Err(bamboo_agent_core::AgentError::Cancelled)
                ));
            }
        }
        assert!(session.compression_events.is_empty());
    }
}

struct RoundModelLimitProvider {
    section: Arc<bamboo_config::LiveSection<bamboo_config::ModelLimitsSection>>,
    output_limits: Mutex<Vec<Option<u32>>>,
}

#[async_trait]
impl LLMProvider for RoundModelLimitProvider {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, LLMError> {
        let call = {
            let mut limits = self.output_limits.lock().unwrap();
            limits.push(max_output_tokens);
            limits.len()
        };
        let chunks = match call {
            1 => {
                // Publish while the same execution is already inside its first
                // provider call. Only the next round may use the new snapshot.
                self.section
                    .commit(
                        self.section.snapshot().revision,
                        bamboo_config::ModelLimitsSection(vec![serde_json::json!({
                            "model_pattern": "test-model",
                            "max_context_tokens": 96_000,
                            "max_output_tokens": 8_000
                        })]),
                    )
                    .unwrap();
                vec![
                    Ok(LLMChunk::ToolCalls(vec![make_tool_call(
                        "mid-loop-call",
                        "Read",
                        r#"{"file_path":"demo"}"#,
                    )])),
                    Ok(LLMChunk::Done),
                ]
            }
            2 => vec![Ok(LLMChunk::Token("finished".into())), Ok(LLMChunk::Done)],
            _ => panic!("unexpected provider call {call}"),
        };
        Ok(Box::pin(stream::iter(chunks)))
    }
}

#[tokio::test]
async fn hosted_model_limit_snapshot_update_reaches_the_next_round_of_one_execution() {
    let dir = tempfile::tempdir().unwrap();
    let facade = bamboo_config::ConfigFacade::open_or_migrate(dir.path()).unwrap();
    let section = facade.registry().model_limits.clone();
    section
        .commit(
            section.snapshot().revision,
            bamboo_config::ModelLimitsSection(vec![serde_json::json!({
                "model_pattern": "test-model",
                "max_context_tokens": 48_000,
                "max_output_tokens": 4_000
            })]),
        )
        .unwrap();
    let provider = Arc::new(RoundModelLimitProvider {
        section: section.clone(),
        output_limits: Mutex::new(Vec::new()),
    });
    let session_store = Arc::new(
        bamboo_storage::SessionStoreV2::new(dir.path().join("sessions"))
            .await
            .unwrap(),
    );
    let storage: Arc<dyn Storage> = session_store.clone();
    let metrics = bamboo_metrics::MetricsCollector::spawn(
        Arc::new(bamboo_metrics::SqliteMetricsStorage::new(
            dir.path().join("metrics.db"),
        )),
        7,
    );
    let agent = crate::runtime::Agent::builder()
        .storage(storage.clone())
        .persistence(Arc::new(bamboo_storage::LockedSessionStore::new(
            storage.clone(),
        )))
        .attachment_reader(session_store)
        .skill_manager(Arc::new(bamboo_skills::SkillManager::new()))
        .metrics_collector(metrics)
        .config(Arc::new(RwLock::new(bamboo_llm::Config::default())))
        .model_limits_section(section)
        .provider(provider.clone())
        .memory_store(bamboo_memory::memory_store::MemoryStore::new(
            dir.path().join("jiandu"),
        ))
        .default_tools(Arc::new(SuccessfulReadToolExecutor))
        .build()
        .unwrap();
    let mut session = Session::new("hosted-model-limit-round-update", "test-model");
    session.add_message(Message::user("read once then finish"));
    storage.save_session(&session).await.unwrap();
    let (event_tx, _event_rx) = mpsc::channel(128);
    agent
        .execute_direct(
            &mut session,
            direct_request(event_tx, CancellationToken::new()),
        )
        .await
        .unwrap();

    assert_eq!(
        *provider.output_limits.lock().unwrap(),
        [Some(4_000), Some(8_000)]
    );
    assert_eq!(
        session.effective_token_budget().unwrap().max_context_tokens,
        96_000
    );
}

#[tokio::test]
async fn public_execute_direct_fails_closed_for_assigned_session_without_project_resolver() {
    let (_temp, agent, _storage) =
        build_direct_execute_agent(Arc::new(NeverCalledTranscriptProvider), None, None).await;
    let mut session = Session::new("direct-assigned-no-resolver", "test-model");
    session.set_project_id_meta("project-direct-no-resolver");
    session.add_message(Message::system("caller System"));
    session.add_message(Message::user("must not reach provider"));
    session.metadata.insert(
        crate::session_app::respond::PERMISSION_REEXECUTE_METADATA_KEY.to_string(),
        "retryable-tool-call".to_string(),
    );
    let (event_tx, mut event_rx) = mpsc::channel(8);

    let error = agent
        .execute_direct(
            &mut session,
            direct_request(event_tx, CancellationToken::new()),
        )
        .await
        .expect_err("assigned direct execution must require Project resolver authority");

    assert!(matches!(
        error,
        bamboo_agent_core::AgentError::ProjectContext(_)
    ));
    assert_eq!(session.messages[0].content, "caller System");
    assert_eq!(
        session
            .metadata
            .get(crate::session_app::respond::PERMISSION_REEXECUTE_METADATA_KEY)
            .map(String::as_str),
        Some("retryable-tool-call")
    );
    assert!(
        event_rx.try_recv().is_err(),
        "prep failure must emit no events"
    );
}

#[tokio::test]
async fn direct_execute_checkpoints_normal_completion_without_task_context() {
    let (_temp, agent, storage) =
        build_direct_execute_agent(Arc::new(CompletedTranscriptProvider), None, None).await;
    let mut session = Session::new("direct-normal-checkpoint", "test-model");
    session.add_message(Message::user("finish normally"));
    storage.save_session(&session).await.unwrap();

    let (event_tx, _event_rx) = mpsc::channel(32);
    agent
        .execute(
            &mut session,
            direct_request(event_tx, CancellationToken::new()),
        )
        .await
        .expect("normal execute");

    let saved = storage
        .load_session(&session.id)
        .await
        .unwrap()
        .expect("saved session");
    assert!(saved
        .messages
        .iter()
        .any(|message| message.content == "durable final answer"));
    assert!(saved.agent_runtime_state.as_ref().is_some_and(|state| {
        matches!(state.status, bamboo_domain::AgentStatusState::Completed)
    }));
}

#[tokio::test]
async fn direct_execute_observes_normal_completed_tool_trace_after_checkpoint() {
    let draft_temp = tempfile::tempdir().expect("draft tempdir");
    let skills_dir = draft_temp.path().join("skills");
    let skill_manager = Arc::new(bamboo_skills::SkillManager::with_config_and_reuse_drafts(
        bamboo_skills::SkillStoreConfig {
            skills_dir,
            project_dir: None,
            active_mode: None,
        },
        bamboo_skills::ReuseDraftConfig {
            repetition_threshold: 1,
            ..Default::default()
        },
    ));

    let provider = Arc::new(CompletedReuseTraceProvider {
        calls: AtomicUsize::new(0),
    });
    let (_session_temp, agent, storage) = build_direct_execute_agent_with_config_and_skill_manager(
        provider.clone(),
        None,
        Some(Arc::new(SuccessfulReuseTraceToolExecutor)),
        bamboo_llm::Config::default(),
        skill_manager,
    )
    .await;
    let mut session = Session::new("reuse-trace-runtime", "test-model");
    session.add_message(Message::user("repeat the successful trace"));
    storage.save_session(&session).await.unwrap();
    let (event_tx, _event_rx) = mpsc::channel(64);

    agent
        .execute(
            &mut session,
            direct_request(event_tx, CancellationToken::new()),
        )
        .await
        .expect("normal tool trace execute");

    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    let candidates_dir = draft_temp.path().join("reuse-drafts/candidates");
    let mut entries = tokio::fs::read_dir(&candidates_dir)
        .await
        .expect("candidate directory");
    let candidate = entries
        .next_entry()
        .await
        .expect("read candidate")
        .expect("one candidate");
    assert!(entries
        .next_entry()
        .await
        .expect("read trailing candidate")
        .is_none());
    for file_name in ["draft.json", "SKILL.md", "validation.json"] {
        assert!(
            candidate.path().join(file_name).is_file(),
            "missing {file_name}"
        );
    }
}

#[tokio::test]
async fn direct_execute_does_not_observe_tool_trace_when_final_checkpoint_fails() {
    let draft_temp = tempfile::tempdir().expect("draft tempdir");
    let skills_dir = draft_temp.path().join("skills");
    let skill_manager = Arc::new(bamboo_skills::SkillManager::with_config_and_reuse_drafts(
        bamboo_skills::SkillStoreConfig {
            skills_dir,
            project_dir: None,
            active_mode: None,
        },
        bamboo_skills::ReuseDraftConfig {
            repetition_threshold: 1,
            ..Default::default()
        },
    ));
    let provider = Arc::new(CompletedReuseTraceProvider {
        calls: AtomicUsize::new(0),
    });
    let persistence = Arc::new(FailingCompletedCheckpointPersistence {
        attempts: AtomicUsize::new(0),
    });
    let (_session_temp, agent, storage) = build_direct_execute_agent_with_config_and_skill_manager(
        provider.clone(),
        Some(persistence.clone()),
        Some(Arc::new(SuccessfulReuseTraceToolExecutor)),
        bamboo_llm::Config::default(),
        skill_manager,
    )
    .await;
    let mut session = Session::new("reuse-trace-checkpoint-failure", "test-model");
    session.add_message(Message::user("do not observe an undurable trace"));
    session.agent_runtime_state = Some(bamboo_domain::AgentRuntimeState::new(&session.id));
    storage.save_session(&session).await.unwrap();
    let (event_tx, _event_rx) = mpsc::channel(64);

    agent
        .execute(
            &mut session,
            direct_request(event_tx, CancellationToken::new()),
        )
        .await
        .expect("checkpoint failure must not replace normal execution result");

    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    assert_eq!(persistence.attempts.load(Ordering::SeqCst), 1);
    assert!(
        !draft_temp.path().join("reuse-drafts/candidates").exists(),
        "an uncheckpointed trace must not create a reuse candidate"
    );
}

#[tokio::test]
async fn retryable_pre_stream_error_does_not_delete_existing_interrupted_tail() {
    let provider = Arc::new(RetryBeforeStreamThenSuccessProvider {
        calls: AtomicUsize::new(0),
    });
    let (_temp, agent, storage) = build_direct_execute_agent(provider.clone(), None, None).await;
    let mut session = Session::new("retry-preserves-old-interrupted", "test-model");
    session.add_message(Message::user("base"));
    let mut old_interrupted = Message::assistant("old interrupted output", None);
    old_interrupted.id = "old-interrupted".to_string();
    old_interrupted.metadata = Some(serde_json::json!({
        "runtime_kind": "interrupted_assistant_output",
        "interrupted": true,
        "interruption_kind": "llm_error",
    }));
    session.add_message(old_interrupted);
    storage.save_session(&session).await.unwrap();
    let (event_tx, _event_rx) = mpsc::channel(64);

    agent
        .execute(
            &mut session,
            direct_request(event_tx, CancellationToken::new()),
        )
        .await
        .expect("retry should recover");

    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    let saved = storage
        .load_session(&session.id)
        .await
        .unwrap()
        .expect("saved session");
    assert!(saved
        .messages
        .iter()
        .any(|message| message.id == "old-interrupted"));
    assert!(saved
        .messages
        .iter()
        .any(|message| message.content == "retry recovered"));
}

#[tokio::test]
async fn direct_execute_surfaces_and_checkpoints_empty_response_without_retry() {
    let provider = Arc::new(EmptyAssistantResponseProvider {
        calls: AtomicUsize::new(0),
    });
    let (_temp, agent, storage) = build_direct_execute_agent(provider.clone(), None, None).await;
    let mut session = Session::new("direct-empty-response", "test-model");
    session.add_message(Message::user("durable base"));
    storage.save_session(&session).await.unwrap();
    session.add_message(Message::user("checkpoint this turn"));

    let (event_tx, mut event_rx) = mpsc::channel(64);
    let result = agent
        .execute(
            &mut session,
            direct_request(event_tx, CancellationToken::new()),
        )
        .await;

    assert!(matches!(
        &result,
        Err(bamboo_agent_core::AgentError::EmptyAssistantResponse {
            response_id: Some(response_id)
        }) if response_id == "resp_empty_740"
    ));
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        1,
        "the real provider pipeline must make exactly one billable call"
    );

    let terminal_event =
        crate::runtime::execution::agent_spawn::terminal_error_event_for_result(&result)
            .expect("terminal empty response must remain visible to event consumers");
    match terminal_event {
        AgentEvent::Error { message } => {
            assert!(message.contains("Empty assistant response from LLM"));
            assert!(message.contains("resp_empty_740"));
        }
        other => panic!("unexpected terminal event: {other:?}"),
    }

    let saved = storage
        .load_session(&session.id)
        .await
        .unwrap()
        .expect("saved session");
    assert!(
        saved
            .messages
            .iter()
            .any(|message| message.content == "checkpoint this turn"),
        "the shared execute boundary must checkpoint the terminal turn"
    );
    assert!(!saved.agent_runtime_state.as_ref().is_some_and(|state| {
        matches!(state.status, bamboo_domain::AgentStatusState::Completed)
    }));
    while let Ok(event) = event_rx.try_recv() {
        assert!(!matches!(event, AgentEvent::Complete { .. }));
    }
}

#[tokio::test]
async fn direct_execute_retries_transient_llm_errors_to_existing_limit() {
    let provider = Arc::new(AlwaysTransientProvider {
        calls: AtomicUsize::new(0),
    });
    let (_temp, agent, _storage) = build_direct_execute_agent(provider.clone(), None, None).await;
    let mut session = Session::new("direct-transient-retry-limit", "test-model");
    session.add_message(Message::user("retry transient failures"));
    let (event_tx, _event_rx) = mpsc::channel(64);

    let error = agent
        .execute(
            &mut session,
            direct_request(event_tx, CancellationToken::new()),
        )
        .await
        .expect_err("an always-transient provider must exhaust the retry limit");

    assert!(matches!(
        error,
        bamboo_agent_core::AgentError::LLM(message)
            if message.contains("temporary provider dispatch failure")
    ));
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        3,
        "genuine transient LLM failures keep the existing three-attempt limit"
    );
}

#[tokio::test]
async fn direct_execute_retries_a_stalled_stream_bootstrap() {
    let provider = Arc::new(BootstrapStallThenSuccessProvider {
        calls: AtomicUsize::new(0),
    });
    let mut config = bamboo_llm::Config::default();
    config.stream_timeout.transport_idle_timeout_secs = 1;
    let (_temp, agent, _storage) =
        build_direct_execute_agent_with_config(provider.clone(), None, None, config).await;
    let mut session = Session::new("direct-bootstrap-timeout-retry", "test-model");
    session.add_message(Message::user("retry a request that never returns headers"));
    let (event_tx, _event_rx) = mpsc::channel(64);

    agent
        .execute(
            &mut session,
            direct_request(event_tx, CancellationToken::new()),
        )
        .await
        .expect("retry-safe bootstrap timeout should recover");

    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        2,
        "the stalled bootstrap should be cancelled and replayed once"
    );
    assert!(session
        .messages
        .iter()
        .any(|message| message.content == "bootstrap retry recovered"));
}

#[tokio::test]
async fn direct_execute_retries_transport_idle_before_semantic_output() {
    let provider = Arc::new(TransportStallThenSuccessProvider {
        calls: AtomicUsize::new(0),
    });
    let mut config = bamboo_llm::Config::default();
    config.stream_timeout.transport_idle_timeout_secs = 1;
    let (_temp, agent, _storage) =
        build_direct_execute_agent_with_config(provider.clone(), None, None, config).await;
    let mut session = Session::new("direct-transport-idle-retry", "test-model");
    session.add_message(Message::user("retry a stream with no transport frames"));
    let (event_tx, _event_rx) = mpsc::channel(64);

    agent
        .execute(
            &mut session,
            direct_request(event_tx, CancellationToken::new()),
        )
        .await
        .expect("retry-safe transport idle timeout should recover");

    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        2,
        "the silent stream should be discarded and replayed once"
    );
    assert!(session
        .messages
        .iter()
        .any(|message| message.content == "transport retry recovered"));
}

#[tokio::test]
async fn direct_execute_persists_partial_stream_error_without_false_completion_or_tool_replay() {
    let (_temp, agent, storage) =
        build_direct_execute_agent(Arc::new(PartialThenTerminalErrorProvider), None, None).await;
    let mut session = Session::new("direct-partial-error", "test-model");
    session.add_message(Message::user("start streaming"));
    storage.save_session(&session).await.unwrap();

    let (event_tx, mut event_rx) = mpsc::channel(64);
    let error = agent
        .execute(
            &mut session,
            direct_request(event_tx, CancellationToken::new()),
        )
        .await
        .expect_err("stream must fail");
    assert!(matches!(
        error,
        bamboo_agent_core::AgentError::LLMNonRetryable(_)
    ));

    let saved = storage
        .load_session(&session.id)
        .await
        .unwrap()
        .expect("saved session");
    let interrupted = saved
        .messages
        .iter()
        .find(|message| {
            message
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("runtime_kind"))
                .and_then(serde_json::Value::as_str)
                == Some("interrupted_assistant_output")
        })
        .expect("interrupted partial assistant message");
    assert_eq!(interrupted.content, "visible before failure");
    assert!(
        interrupted.tool_calls.is_none(),
        "partial calls are not executable"
    );
    assert!(interrupted
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get("partial_tool_calls"))
        .is_some_and(|calls| calls.is_array()));
    let fragment = interrupted
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get("partial_tool_calls"))
        .and_then(serde_json::Value::as_array)
        .and_then(|calls| calls.first())
        .expect("raw partial tool-call fragment");
    assert_eq!(fragment["id"], "");
    assert_eq!(fragment["name"], "");
    assert_eq!(fragment["arguments"], r#"{"file_path""#);
    assert_eq!(fragment["index"], 0);
    assert!(!saved.agent_runtime_state.as_ref().is_some_and(|state| {
        matches!(state.status, bamboo_domain::AgentStatusState::Completed)
    }));
    while let Ok(event) = event_rx.try_recv() {
        assert!(!matches!(event, AgentEvent::Complete { .. }));
    }
}

#[tokio::test]
async fn direct_execute_cancel_checkpoints_committed_messages_without_false_completion() {
    let (_temp, agent, storage) =
        build_direct_execute_agent(Arc::new(NeverCalledTranscriptProvider), None, None).await;
    let mut durable = Session::new("direct-cancel-checkpoint", "test-model");
    durable.add_message(Message::user("base"));
    storage.save_session(&durable).await.unwrap();

    let mut session = durable;
    let tool_call = make_tool_call("committed-call", "Read", r#"{"file_path":"x"}"#);
    session.add_message(Message::assistant("", Some(vec![tool_call])));
    session.add_message(Message::tool_result("committed-call", "committed result"));
    let cancel = CancellationToken::new();
    cancel.cancel();
    let (event_tx, mut event_rx) = mpsc::channel(32);

    let error = agent
        .execute(&mut session, direct_request(event_tx, cancel))
        .await
        .expect_err("cancelled execute");
    assert!(matches!(error, bamboo_agent_core::AgentError::Cancelled));

    let saved = storage
        .load_session(&session.id)
        .await
        .unwrap()
        .expect("saved session");
    assert!(saved
        .messages
        .iter()
        .any(|message| message.content == "committed result"));
    assert!(!saved.agent_runtime_state.as_ref().is_some_and(|state| {
        matches!(state.status, bamboo_domain::AgentStatusState::Completed)
    }));
    while let Ok(event) = event_rx.try_recv() {
        assert!(!matches!(event, AgentEvent::Complete { .. }));
    }
}

#[tokio::test]
async fn direct_execute_mid_loop_error_persists_tool_round_and_interrupted_next_round() {
    let provider = Arc::new(MidLoopThenPartialErrorProvider {
        calls: AtomicUsize::new(0),
    });
    let (_temp, agent, storage) = build_direct_execute_agent(
        provider.clone(),
        None,
        Some(Arc::new(SuccessfulReadToolExecutor)),
    )
    .await;
    let mut session = Session::new("direct-mid-loop-error", "test-model");
    session.add_message(Message::user("run a tool then fail"));
    storage.save_session(&session).await.unwrap();
    let (event_tx, mut event_rx) = mpsc::channel(128);

    let error = agent
        .execute(
            &mut session,
            direct_request(event_tx, CancellationToken::new()),
        )
        .await
        .expect_err("second round must fail");
    assert!(matches!(
        error,
        bamboo_agent_core::AgentError::LLMNonRetryable(message)
            if message.contains("terminal second-round failure")
    ));
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);

    let saved = storage
        .load_session(&session.id)
        .await
        .unwrap()
        .expect("saved session");
    let assistant_tool_call = saved
        .messages
        .iter()
        .find(|message| {
            message
                .tool_calls
                .as_ref()
                .is_some_and(|calls| calls.iter().any(|call| call.id == "mid-loop-call"))
        })
        .expect("first-round assistant tool call");
    assert!(assistant_tool_call.content.is_empty());
    assert!(saved.messages.iter().any(|message| {
        message.tool_call_id.as_deref() == Some("mid-loop-call")
            && message.content == "mid-loop tool result"
    }));
    let interrupted = saved
        .messages
        .iter()
        .find(|message| {
            message
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("runtime_kind"))
                .and_then(serde_json::Value::as_str)
                == Some("interrupted_assistant_output")
        })
        .expect("second-round interrupted output");
    assert_eq!(interrupted.content, "second-round partial");
    assert!(interrupted.tool_calls.is_none());
    let fragment = interrupted
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get("partial_tool_calls"))
        .and_then(serde_json::Value::as_array)
        .and_then(|calls| calls.first())
        .expect("second-round raw tool fragment");
    assert_eq!(fragment["id"], "");
    assert_eq!(fragment["name"], "");
    assert_eq!(fragment["arguments"], "{\"next");
    assert_eq!(fragment["index"], 0);
    assert!(!saved.agent_runtime_state.as_ref().is_some_and(|state| {
        matches!(state.status, bamboo_domain::AgentStatusState::Completed)
    }));
    while let Ok(event) = event_rx.try_recv() {
        assert!(!matches!(event, AgentEvent::Complete { .. }));
    }
}

#[tokio::test]
async fn checkpoint_failure_does_not_mask_original_execution_error() {
    let persistence = Arc::new(FailingCheckpointPersistence {
        attempts: AtomicUsize::new(0),
    });
    let (_temp, agent, _storage) = build_direct_execute_agent(
        Arc::new(ImmediateTerminalErrorProvider),
        Some(persistence.clone()),
        None,
    )
    .await;
    let mut session = Session::new("direct-checkpoint-failure", "test-model");
    session.add_message(Message::user("fail"));
    let (event_tx, _event_rx) = mpsc::channel(32);

    let error = agent
        .execute(
            &mut session,
            direct_request(event_tx, CancellationToken::new()),
        )
        .await
        .expect_err("provider error");

    assert!(matches!(
        error,
        bamboo_agent_core::AgentError::LLM(message)
            if message.contains("original execution failure")
    ));
    assert_eq!(persistence.attempts.load(Ordering::SeqCst), 1);
}

// Observe the actual private execution config, only for explicitly keyed tests.
type ExecutionInputSnapshot = Option<Vec<(String, Option<bamboo_domain::SessionSkillRequest>)>>;
fn execution_input_taps(
) -> &'static Mutex<std::collections::HashMap<String, Vec<ExecutionInputSnapshot>>> {
    static TAPS: OnceLock<Mutex<std::collections::HashMap<String, Vec<ExecutionInputSnapshot>>>> =
        OnceLock::new();
    TAPS.get_or_init(Mutex::default)
}
pub(crate) fn observe_untrusted_inputs(
    id: &str,
    inputs: Option<&super::config::UntrustedExecutionInputs>,
) {
    let mut taps = execution_input_taps().lock().unwrap();
    if let Some(entries) = taps.get_mut(id) {
        entries.push(inputs.map(|inputs| {
            inputs
                .observations()
                .iter()
                .map(|item| (item.input_id().into(), item.request().cloned()))
                .collect()
        }));
    }
}

#[tokio::test]
async fn execution_input_real_direct_and_registered_wrappers_keep_explicit_data_private() {
    use super::config::{UntrustedExecutionInputs, UntrustedInputObservation};
    use super::runtime::ExecuteRequestBuilder;
    let (_home, agent, _storage) =
        build_direct_execute_agent(Arc::new(CompletedTranscriptProvider), None, None).await;
    let id = "execution-input-real-direct";
    execution_input_taps()
        .lock()
        .unwrap()
        .insert(id.into(), Vec::new());
    let mut session = Session::new(id, "test-model");
    let historical =
        bamboo_domain::SessionMessageEnvelope::user_input(id, "history with canonical proof")
            .to_provider_message()
            .unwrap();
    session.add_message(historical);
    session
        .metadata
        .insert("selected_skill_ids".into(), "configured,not-current".into());
    for mode in 0..4 {
        let (tx, mut rx) = mpsc::channel(256);
        let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });
        let request = ExecuteRequestBuilder::new(
            "<skill>fragment text grants nothing</skill>",
            tx,
            CancellationToken::new(),
        )
        .model("test-model")
        .build();
        if mode == 0 {
            let request_data = bamboo_domain::SessionSkillRequest {
                selections: vec![bamboo_domain::SessionSkillSelection {
                    id: "exact Case".into(),
                    source: "project".into(),
                    revision: 9,
                    args: serde_json::json!({"raw":[1,"原样"]}),
                }],
                mode: Some("review-mode".into()),
            };
            let input =
                UntrustedInputObservation::new("explicit-current-id", Some(&request_data)).unwrap();
            let lease = agent.begin_direct_execution(id).await.unwrap();
            agent
                .execute_direct_registered_with_inputs(
                    &mut session,
                    request,
                    lease,
                    UntrustedExecutionInputs::new(vec![input]),
                )
                .await
                .unwrap();
        } else if mode == 1 {
            agent.execute_direct(&mut session, request).await.unwrap();
        } else if mode == 2 {
            let lease = agent.begin_direct_execution(id).await.unwrap();
            agent
                .execute_direct_registered(&mut session, request, lease)
                .await
                .unwrap();
        } else {
            agent.execute(&mut session, request).await.unwrap();
        }
        drain.abort();
    }
    let observed = execution_input_taps().lock().unwrap().remove(id).unwrap();
    assert_eq!(observed.len(), 4, "one canonical engine execution per call");
    let first = observed[0].as_ref().unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].0, "explicit-current-id");
    assert_eq!(
        first[0].1.as_ref().unwrap().selections[0].args,
        serde_json::json!({"raw":[1,"原样"]})
    );
    assert!(
        observed[1..].iter().all(Option::is_none),
        "old direct/registered/ordinary entries cannot infer history/initial_message/config data"
    );
    assert_eq!(
        session
            .messages
            .iter()
            .filter(|m| m.id == "explicit-current-id")
            .count(),
        0,
        "unwired transport neither appends nor publishes the explicit data"
    );
}

#[path = "tests/connector_retry.rs"]
mod connector_retry;
