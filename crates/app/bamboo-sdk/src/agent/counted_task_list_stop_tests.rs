use super::*;
use bamboo_agent_core::tools::{FunctionCall, ToolCall, ToolSchema};
use bamboo_domain::Storage;
use bamboo_engine::runtime::counted_loop::LoopStatus;
use bamboo_llm::{LLMChunk, LLMProvider, LLMStream};
use bamboo_storage::SessionStoreV2;
use futures::stream;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

const PROMPT: &str = "Finish the current Task plan.";

#[derive(Default)]
struct ScriptedProvider {
    complete_task: bool,
    calls: AtomicUsize,
}

#[async_trait]
impl LLMProvider for ScriptedProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, bamboo_llm::LLMError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        let chunk = if self.complete_task && call == 2 {
            assert!(tools.iter().any(|tool| tool.function.name == "Task"));
            LLMChunk::ToolCalls(vec![ToolCall {
                id: "task-completion".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "Task".into(),
                    arguments: serde_json::json!({
                        "updates": [{"id": "verify", "status": "completed"}]
                    })
                    .to_string(),
                },
            }])
        } else {
            if self.complete_task && call == 3 {
                assert!(messages.iter().any(|message| {
                    message.role == Role::Tool
                        && message.content.contains("Task status updates saved")
                }));
            }
            LLMChunk::Token(format!("Completed iteration response {call}."))
        };
        Ok(Box::pin(stream::iter([Ok(chunk), Ok(LLMChunk::Done)])))
    }
}

pub(super) async fn sdk_builder(home: &Path, provider: Arc<dyn LLMProvider>) -> AgentBuilder {
    let config = home.join("config.json");
    if !config.exists() {
        std::fs::write(
            config,
            r#"{"provider":"anthropic","providers":{"anthropic":{"api_key":"fixture","model":"claude-test"}}}"#,
        )
        .unwrap();
    }
    Agent::builder()
        .model("claude-test")
        .provider(provider)
        .tool_shared(BuiltinTool::Task.tool())
        .session_delivery(SessionActivationRouter::new())
        .test_memory_store(bamboo_memory::memory_store::MemoryStore::new(
            home.join("jiandu"),
        ))
        .with_defaults_for_data_dir(home.into())
        .await
        .unwrap()
}

pub(super) fn seed_task(session: &mut Session, status: TaskItemStatus) {
    session.set_task_list(TaskList {
        session_id: session.id.clone(),
        title: "Verification".into(),
        items: vec![TaskItem {
            id: "verify".into(),
            description: "Verify the work".into(),
            status,
            ..TaskItem::default()
        }],
        created_at: session.created_at,
        updated_at: session.created_at,
    });
    session.set_task_list_version_meta("1");
}

async fn execute(agent: &Agent, session: &mut Session, config: CountedLoopConfig) {
    session.add_message(Message::user(PROMPT));
    agent.storage().save_session(session).await.unwrap();
    let (events, mut received) = mpsc::channel(256);
    let request = ExecuteRequestBuilder::new(PROMPT, events, CancellationToken::new())
        .counted_loop(config)
        .build();
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        agent.execute(session, request),
    )
    .await
    .expect("scripted SDK loop settles")
    .unwrap();
    let completions = std::iter::from_fn(|| received.try_recv().ok())
        .filter(|event| matches!(event, AgentEvent::Complete { .. }))
        .count();
    assert_eq!(completions, 1);
}

#[tokio::test]
async fn task_completion_ends_a_real_counted_sdk_execution_at_the_second_iteration() {
    let home = tempfile::tempdir().unwrap();
    let provider = Arc::new(ScriptedProvider {
        complete_task: true,
        ..Default::default()
    });
    let agent = sdk_builder(home.path(), provider.clone())
        .await
        .build()
        .unwrap();
    let mut session = agent.new_session("sdk-counted-task-stop").unwrap();
    seed_task(&mut session, TaskItemStatus::InProgress);

    execute(
        &agent,
        &mut session,
        CountedLoopConfig::new(4, 8).until_task_list_complete(),
    )
    .await;
    assert_eq!(provider.calls.load(Ordering::SeqCst), 3);
    let live = inspect_loop(&session).unwrap();
    assert_eq!(live.status, Some(LoopStatus::Completed));
    assert_eq!((live.iterations_started, live.iterations_completed), (2, 2));
    let observation = live.task_list_stop.unwrap().last_observation.unwrap();
    assert_eq!(observation.iteration, 2);
    assert_eq!(observation.outcome, TaskListStopOutcome::Complete);
    assert!(observation
        .task_list_revision
        .is_some_and(|revision| revision > 1));

    drop(agent);
    let reopened = sdk_builder(home.path(), provider).await.build().unwrap();
    let durable = reopened.load_session(&session.id).await.unwrap().unwrap();
    let persisted = inspect_loop(&durable).unwrap();
    assert_eq!(persisted.generation, live.generation);
    assert_eq!(persisted.status, live.status);
    assert_eq!(persisted.task_list_stop, live.task_list_stop);
    assert_eq!(
        durable.task_list.unwrap().items[0].status,
        TaskItemStatus::Completed
    );
}

#[tokio::test]
async fn existing_count_and_incomplete_task_list_still_finish_at_the_configured_limit() {
    let home = tempfile::tempdir().unwrap();
    let provider = Arc::new(ScriptedProvider::default());
    let agent = sdk_builder(home.path(), provider.clone())
        .await
        .build()
        .unwrap();
    let mut plain = agent.new_session("sdk-plain-counted").unwrap();
    seed_task(&mut plain, TaskItemStatus::Completed);

    execute(&agent, &mut plain, CountedLoopConfig::new(2, 2)).await;
    let plain = inspect_loop(&plain).unwrap();
    assert_eq!(plain.iterations_completed, 2);
    assert!(plain.task_list_stop.is_none());
    let plain_json = serde_json::to_value(plain).unwrap();
    assert!(plain_json.get("task_list_stop").is_none());
    assert!(plain_json.get("workspace_file_stop").is_none());
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);

    let mut no_plan = agent.new_session("sdk-counted-without-plan").unwrap();
    execute(
        &agent,
        &mut no_plan,
        CountedLoopConfig::new(2, 2).until_task_list_complete(),
    )
    .await;
    let capped = inspect_loop(&no_plan).unwrap();
    assert_eq!(capped.status, Some(LoopStatus::Completed));
    assert_eq!(capped.iterations_completed, 2);
    assert_eq!(
        capped.task_list_stop.unwrap().last_observation,
        Some(TaskListStopObservation {
            iteration: 1,
            task_list_revision: None,
            outcome: TaskListStopOutcome::Incomplete,
        })
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst), 4);
}

enum TaskReadFault {
    Unavailable,
    Pending,
    CancelWithError,
}

struct FaultedTaskRead {
    store: Arc<SessionStoreV2>,
    fault: TaskReadFault,
    reads: Arc<AtomicUsize>,
    cancellation: CancellationToken,
}

#[async_trait]
impl Storage for FaultedTaskRead {
    async fn load_task_control_plane(&self, _: &str) -> io::Result<Option<Session>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        match self.fault {
            TaskReadFault::Pending => return std::future::pending().await,
            TaskReadFault::CancelWithError => self.cancellation.cancel(),
            TaskReadFault::Unavailable => {}
        }
        Err(io::Error::other("scripted Task read failure"))
    }

    async fn load_runtime_control_plane(&self, id: &str) -> io::Result<Option<Session>> {
        self.store.load_runtime_control_plane(id).await
    }

    async fn load_session(&self, id: &str) -> io::Result<Option<Session>> {
        self.store.load_session(id).await
    }

    async fn save_session(&self, session: &Session) -> io::Result<()> {
        self.store.save_session(session).await
    }

    async fn delete_session(&self, id: &str) -> io::Result<bool> {
        self.store.delete_session(id).await
    }
}

#[tokio::test]
async fn sdk_task_stop_records_read_failures_and_gives_simultaneous_cancellation_priority() {
    for (case, fault, expected) in [
        (
            "task-unavailable",
            TaskReadFault::Unavailable,
            Some(TaskListStopOutcome::Unavailable),
        ),
        (
            "task-timeout",
            TaskReadFault::Pending,
            Some(TaskListStopOutcome::TimedOut),
        ),
        ("task-cancel", TaskReadFault::CancelWithError, None),
    ] {
        let home = tempfile::tempdir().unwrap();
        let provider = Arc::new(ScriptedProvider::default());
        let reads = Arc::new(AtomicUsize::new(0));
        let cancellation = CancellationToken::new();
        let agent = sdk_builder(home.path(), provider.clone())
            .await
            .test_wrap_storage(|store| {
                Arc::new(FaultedTaskRead {
                    store,
                    fault,
                    reads: reads.clone(),
                    cancellation: cancellation.clone(),
                })
            })
            .build()
            .unwrap();
        let mut session = agent.new_session(case).unwrap();
        session.add_message(Message::user(PROMPT));
        agent.storage().save_session(&session).await.unwrap();
        let (events, mut received) = mpsc::channel(256);
        let request = ExecuteRequestBuilder::new(PROMPT, events, cancellation.clone())
            .counted_loop(CountedLoopConfig::new(3, 4).until_task_list_complete())
            .build();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            agent.execute(&mut session, request),
        )
        .await
        .expect("the registered SDK execution settles");
        let expected_status = if expected.is_some() {
            assert!(
                matches!(result, Err(AgentError::Tool(_))),
                "{case}: {result:?}"
            );
            LoopStatus::Failed
        } else {
            assert!(
                matches!(result, Err(AgentError::Cancelled)),
                "{case}: {result:?}"
            );
            LoopStatus::Cancelled
        };
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1, "{case}");
        assert_eq!(reads.load(Ordering::SeqCst), 1, "{case}");
        assert!(
            !std::iter::from_fn(|| received.try_recv().ok())
                .any(|event| matches!(event, AgentEvent::Complete { .. })),
            "{case}"
        );
        let durable = agent.load_session(case).await.unwrap().unwrap();
        let live = inspect_loop(&session).unwrap();
        let persisted = inspect_loop(&durable).unwrap();
        assert_eq!(persisted.generation, live.generation, "{case}");
        assert_eq!(persisted.status, Some(expected_status), "{case}");
        assert_eq!(persisted.iterations_started, 1, "{case}");
        assert_eq!(
            persisted.task_list_stop.unwrap().last_observation,
            expected.map(|outcome| TaskListStopObservation {
                iteration: 1,
                task_list_revision: None,
                outcome,
            }),
            "{case}"
        );
    }
}
