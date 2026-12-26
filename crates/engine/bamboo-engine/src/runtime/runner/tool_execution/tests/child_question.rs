// The server returns the agentic payload here. Exercise the real runner,
// execution-owned writer and durable parent question proof together.
use super::*;
use bamboo_domain::{
    ActorActivationClaim, ActorDirectoryPort, ChildActorRuntimeWrite, ParentQuestion,
    PendingQuestionSource, RuntimeSessionPersistence, PARENT_QUESTION_REQUEST_KEY,
};
use bamboo_storage::{LockedSessionStore, SessionStoreV2};
use chrono::Utc;

struct ChildTools;

#[async_trait::async_trait]
impl ToolExecutor for ChildTools {
    async fn execute(&self, call: &ToolCall) -> Result<ToolResult, bamboo_agent_core::ToolError> {
        match call.function.name.as_str() {
            "Read" => Ok(ToolResult::text(true, "1\tfixture")),
            "SubAgent" => {
                let args: serde_json::Value =
                    serde_json::from_str(&call.function.arguments).unwrap();
                assert_eq!(args["intent"], "ask_parent");
                let ask = bamboo_agent_core::tools::AgenticToolResult::NeedClarification {
                    question: args["message"].as_str().unwrap().into(),
                    options: None,
                };
                Ok(ToolResult::text(true, serde_json::to_string(&ask).unwrap()))
            }
            _ => unreachable!(),
        }
    }

    fn list_tools(&self) -> Vec<ToolSchema> {
        ["Read", "SubAgent"]
            .into_iter()
            .map(|name| ToolSchema {
                schema_type: "function".into(),
                function: FunctionSchema {
                    name: name.into(),
                    description: "Child handoff".into(),
                    parameters: json!({"type":"object"}),
                },
            })
            .collect()
    }
}

async fn check_child_question(with_read: bool) {
    let home = tempfile::tempdir().unwrap();
    let store = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
    let parent = Session::new("handoff-root", "model");
    store.save_session(&parent).await.unwrap();
    let mut child = Session::new_child_of("handoff-child", &parent, "model", "worker");
    store.save_session(&child).await.unwrap();
    let now = Utc::now();
    let activation = store
        .claim_activation(&ActorActivationClaim {
            actor_id: child.id.clone(),
            run_id: "handoff-run".into(),
            lease_owner: "fixture".into(),
            lease_expires_at: now + chrono::TimeDelta::minutes(1),
            inbox_generation: 0,
            placement_ref: None,
            now,
        })
        .await
        .unwrap();
    let owner = ChildActorRuntimeWrite::from_session(activation.fence(), &child).unwrap();
    store
        .start_activation(&owner.fence, Utc::now())
        .await
        .unwrap();
    let mut runtime = AgentRuntimeState::new(&owner.fence.run_id);
    child.agent_runtime_state = Some(runtime.clone());
    child.set_last_run_status("running");
    let writer = Arc::new(
        LockedSessionStore::new(store.clone())
            .bind_child_actor_writer(owner, store.clone(), Arc::new(|_| {}))
            .unwrap(),
    );
    let mut calls = Vec::new();
    if with_read {
        let mut read = tool_call_with_args("Read", json!({"file_path":"stock.txt"}));
        read.id = "read".into();
        calls.push(read);
    }
    let mut ask = tool_call_with_args(
        "SubAgent",
        json!({"intent":"ask_parent","message":"Which items?"}),
    );
    ask.id = "ask".into();
    calls.push(ask);
    child.add_message(Message::assistant("", Some(calls.clone())));
    writer.save_runtime_session(&mut child).await.unwrap();

    let config = crate::runtime::config::AgentLoopConfig {
        persistence: Some(writer.clone()),
        storage: Some(store.clone()),
        ..Default::default()
    };
    let tools: Arc<dyn ToolExecutor> = Arc::new(ChildTools);
    let schemas = tools.list_tools();
    let callable = legacy_effective_callable_set(&schemas);
    let (event_tx, mut events) = mpsc::channel(64);
    let llm: Arc<dyn LLMProvider> = Arc::new(BoundaryNoopProvider);
    let id = child.id.clone();
    let frame = crate::runtime::runner::round_frame::RoundFrame {
        model_name: "model",
        session_id: &id,
        round_id: "handoff",
        turn: 0,
        debug_enabled: false,
        event_tx: &event_tx,
        metrics_collector: None,
        config: &config,
        llm: &llm,
        tools: &tools,
    };
    let result = execute_round_tool_calls(RoundToolExecution {
        tool_calls: &calls,
        frame: &frame,
        session: &mut child,
        runtime_state: &mut runtime,
        policy_guard: &mut super::super::ToolPolicyGuard::default(),
        task_context: &mut None,
        compression_model_name: None,
        tool_schemas: &schemas,
        effective_callable_set: &callable,
    })
    .await
    .unwrap();
    assert!(result.awaiting_clarification);
    let published: Vec<_> = std::iter::from_fn(|| events.try_recv().ok()).collect();
    assert_eq!(
        published
            .iter()
            .filter(|e| matches!(
                e, AgentEvent::NeedClarification { tool_call_id: Some(id), .. } if id == "ask"
            ))
            .count(),
        1,
        "{published:?}"
    );
    let saved = store.load_session(&id).await.unwrap().unwrap();
    let question = ParentQuestion::for_pending(&parent, &saved).expect("canonical Child question");
    assert_eq!(question.tool_call_id, "ask");
    assert_eq!(question.tool_name, "SubAgent");
    assert_eq!(question.question, "Which items?");
    assert_eq!(
        saved.pending_question.as_ref().unwrap().source,
        PendingQuestionSource::DirectParent
    );
    if with_read {
        let read = saved
            .messages
            .iter()
            .find(|m| m.tool_call_id.as_deref() == Some("read"))
            .unwrap();
        assert_eq!(read.tool_success, Some(true));
        assert_eq!(read.metadata.as_ref().unwrap()["tool_name"], "Read");
    }

    // A single-tool question was saved before lifecycle accounting. The
    // in-memory occurrence must still be valid at the next checkpoint.
    writer.save_runtime_session(&mut child).await.unwrap();
    assert_eq!(
        ParentQuestion::for_pending(&parent, &child),
        Some(question.clone())
    );
    let mut forged = child.clone();
    forged
        .messages
        .iter_mut()
        .find(|m| m.id == question.tool_result_message_id)
        .unwrap()
        .metadata = Some(json!({"success":true}));
    assert!(writer.save_runtime_session(&mut forged).await.is_err());
    let current = store.load_session(&id).await.unwrap().unwrap();
    assert_eq!(
        ParentQuestion::for_pending(&parent, &current),
        Some(question)
    );
}

#[tokio::test]
async fn read_and_ask_parent_publish_one_canonical_question() {
    check_child_question(true).await;
}

#[tokio::test]
async fn standalone_ask_parent_survives_next_checkpoint() {
    check_child_question(false).await;
}

#[tokio::test]
async fn human_questions_keep_lifecycle_metadata_and_never_issue_parent_authority() {
    for name in ["legacy_question", "agentic_question"] {
        let (root, _, _) =
            suspended_batch(&[named_call("ask", name), named_call("tail", "after_batch")]).await;
        assert!(!root.metadata.contains_key(PARENT_QUESTION_REQUEST_KEY));
        let ask = root
            .messages
            .iter()
            .find(|m| m.tool_call_id.as_deref() == Some("ask"))
            .unwrap();
        assert_eq!(ask.metadata.as_ref().unwrap()["tool_name"], name);
    }
}
