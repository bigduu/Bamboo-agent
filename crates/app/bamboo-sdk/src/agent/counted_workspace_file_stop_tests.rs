use super::{
    counted_task_list_stop_tests::{sdk_builder, seed_task},
    *,
};
use bamboo_agent_core::tools::{FunctionCall, ToolCall, ToolSchema};
use bamboo_engine::runtime::counted_loop::{read_loop_state, LoopStatus};
use bamboo_llm::{LLMChunk, LLMProvider, LLMStream};
use futures::stream;
use std::{
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

const PROMPT: &str = "Wait for the Workspace artifact.";
const MARKER: &str = "artifacts/ready.flag";

#[derive(Default)]
struct FileProvider {
    publish_at: Option<(usize, PathBuf)>,
    finish_task_in_first_round: bool,
    cancel: Option<CancellationToken>,
    calls: AtomicUsize,
}

#[async_trait]
impl LLMProvider for FileProvider {
    async fn chat_stream(
        &self,
        _messages: &[Message],
        tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, bamboo_llm::LLMError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if self.finish_task_in_first_round && call == 1 {
            assert!(tools.iter().any(|tool| tool.function.name == "Task"));
            return Ok(Box::pin(stream::iter([
                Ok(LLMChunk::ToolCalls(vec![ToolCall {
                    id: "complete-task-before-file".into(),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: "Task".into(),
                        arguments: serde_json::json!({
                            "updates": [{"id": "verify", "status": "completed"}]
                        })
                        .to_string(),
                    },
                }])),
                Ok(LLMChunk::Done),
            ])));
        }
        if let Some((_, marker)) = self.publish_at.as_ref().filter(|(at, _)| *at == call) {
            std::fs::write(marker, "ready\n").unwrap();
        }
        if let Some(cancel) = &self.cancel {
            cancel.cancel();
        }
        Ok(Box::pin(stream::iter([
            Ok(LLMChunk::Token(format!("Finished iteration {call}."))),
            Ok(LLMChunk::Done),
        ])))
    }
}

fn workspace(home: &Path) -> PathBuf {
    let workspace = home.join("workspace");
    std::fs::create_dir_all(workspace.join("artifacts")).unwrap();
    workspace.canonicalize().unwrap()
}

fn session_in(agent: &Agent, id: &str, workspace: &Path) -> Session {
    let mut session = agent.new_session(id).unwrap();
    session.set_workspace_path_meta(bamboo_config::paths::path_to_display_string(workspace));
    session
}

async fn execute(
    agent: &Agent,
    session: &mut Session,
    counted: CountedLoopConfig,
    cancel: CancellationToken,
) -> (Result<(), AgentError>, usize) {
    session.add_message(Message::user(PROMPT));
    agent.storage().save_session(session).await.unwrap();
    let (events, mut received) = mpsc::channel(256);
    let request = ExecuteRequestBuilder::new(PROMPT, events, cancel)
        .counted_loop(counted)
        .build();
    let result = tokio::time::timeout(Duration::from_secs(30), agent.execute(session, request))
        .await
        .expect("the registered SDK execution settles");
    let completions = std::iter::from_fn(|| received.try_recv().ok())
        .filter(|event| matches!(event, AgentEvent::Complete { .. }))
        .count();
    (result, completions)
}

#[tokio::test]
async fn workspace_file_stops_the_registered_loop_after_it_appears_and_survives_reopen() {
    let home = tempfile::tempdir().unwrap();
    let workspace = workspace(home.path());
    let workspace_path = bamboo_config::paths::path_to_display_string(&workspace);
    let projects = bamboo_projects::ProjectStore::open(home.path()).unwrap();
    let project = projects
        .create_with_project_path("Workspace file target", None, &workspace_path, Vec::new())
        .unwrap();
    let marker = workspace.join(MARKER);
    assert!(!marker.exists());
    let provider = Arc::new(FileProvider {
        publish_at: Some((2, marker.clone())),
        ..Default::default()
    });
    let agent = sdk_builder(home.path(), provider.clone())
        .await
        .project_id(project.id.to_string())
        .build()
        .unwrap();
    let mut session = agent.new_session("sdk-counted-file-present").unwrap();
    assert!(session.workspace_path_meta().is_none());
    let (result, completions) = execute(
        &agent,
        &mut session,
        CountedLoopConfig::new(4, 8).until_workspace_file_exists(MARKER),
        CancellationToken::new(),
    )
    .await;
    result.unwrap();
    assert_eq!(completions, 1);
    assert!(marker.is_file());
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        session.workspace_path_meta().as_deref(),
        Some(workspace_path.as_str())
    );
    assert_eq!(
        session
            .metadata
            .get(bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY)
            .map(String::as_str),
        Some("project_default")
    );
    let live = inspect_loop(&session).unwrap();
    assert_eq!(live.status, Some(LoopStatus::Completed));
    assert_eq!((live.iterations_started, live.iterations_completed), (2, 2));
    assert_eq!(
        live.workspace_file_stop,
        Some(WorkspaceFileStop {
            relative_path: MARKER.into(),
            last_observation: Some(WorkspaceFileStopObservation {
                iteration: 2,
                workspace_path: Some(workspace_path),
                outcome: WorkspaceFileStopOutcome::Present,
            }),
        })
    );

    drop(agent);
    let reopened = sdk_builder(home.path(), provider).await.build().unwrap();
    let durable = reopened.load_session(&session.id).await.unwrap().unwrap();
    assert_eq!(
        read_loop_state(&durable).unwrap().unwrap().schema_version,
        4
    );
    let persisted = inspect_loop(&durable).unwrap();
    assert_eq!(persisted.generation, live.generation);
    assert_eq!(persisted.workspace_file_stop, live.workspace_file_stop);
}

#[tokio::test]
async fn workspace_file_directory_uses_count_and_invalid_path_rejects_before_provider() {
    let home = tempfile::tempdir().unwrap();
    let workspace = workspace(home.path());
    std::fs::create_dir(workspace.join(MARKER)).unwrap();
    let provider = Arc::new(FileProvider::default());
    let agent = sdk_builder(home.path(), provider.clone())
        .await
        .build()
        .unwrap();
    let mut session = session_in(&agent, "sdk-counted-file-directory", &workspace);
    let (result, completions) = execute(
        &agent,
        &mut session,
        CountedLoopConfig::new(2, 4).until_workspace_file_exists(MARKER),
        CancellationToken::new(),
    )
    .await;
    result.unwrap();
    assert_eq!(completions, 1);
    let capped = inspect_loop(&session).unwrap();
    assert_eq!(capped.iterations_completed, 2);
    let observation = capped
        .workspace_file_stop
        .unwrap()
        .last_observation
        .unwrap();
    assert_eq!(observation.iteration, 1);
    assert_eq!(observation.outcome, WorkspaceFileStopOutcome::Missing);

    let mut invalid = session_in(&agent, "sdk-counted-file-invalid", &workspace);
    let (result, completions) = execute(
        &agent,
        &mut invalid,
        CountedLoopConfig::new(2, 4).until_workspace_file_exists("../ready.flag"),
        CancellationToken::new(),
    )
    .await;
    assert!(
        matches!(result, Err(AgentError::Budget(reason)) if reason.contains("Workspace-relative"))
    );
    assert_eq!(completions, 0);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    assert!(inspect_loop(&invalid).unwrap().generation.is_none());
}

#[tokio::test]
async fn workspace_file_does_not_replace_the_exhausted_round_budget() {
    let home = tempfile::tempdir().unwrap();
    let workspace = workspace(home.path());
    let marker = workspace.join(MARKER);
    let provider = Arc::new(FileProvider {
        publish_at: Some((2, marker.clone())),
        finish_task_in_first_round: true,
        ..Default::default()
    });
    let agent = sdk_builder(home.path(), provider.clone())
        .await
        .build()
        .unwrap();
    let mut session = session_in(&agent, "sdk-counted-file-round-limit", &workspace);
    seed_task(&mut session, TaskItemStatus::InProgress);
    let (result, completions) = execute(
        &agent,
        &mut session,
        CountedLoopConfig::new(2, 2).until_workspace_file_exists(MARKER),
        CancellationToken::new(),
    )
    .await;
    result.unwrap();
    assert!(marker.is_file());
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    let durable = agent.load_session(&session.id).await.unwrap().unwrap();
    assert_eq!(
        durable.task_list.as_ref().unwrap().items[0].status,
        TaskItemStatus::Completed
    );
    let state = inspect_loop(&durable).unwrap();
    assert_eq!(state.status, Some(LoopStatus::BudgetExhausted));
    assert_eq!((state.iterations_completed, state.rounds_started), (1, 2));
    assert!(state
        .workspace_file_stop
        .unwrap()
        .last_observation
        .is_none());
    assert_eq!(completions, 1);
}

#[cfg(unix)]
#[tokio::test]
async fn workspace_file_outside_the_effective_workspace_is_unavailable() {
    let home = tempfile::tempdir().unwrap();
    let workspace = workspace(home.path());
    let other = tempfile::tempdir().unwrap();
    let external = other.path().join("ready.flag");
    std::fs::write(&external, "ready\n").unwrap();
    std::os::unix::fs::symlink(&external, workspace.join(MARKER)).unwrap();
    let provider = Arc::new(FileProvider::default());
    let agent = sdk_builder(home.path(), provider.clone())
        .await
        .build()
        .unwrap();
    let mut session = session_in(&agent, "sdk-counted-file-unavailable", &workspace);
    let (result, completions) = execute(
        &agent,
        &mut session,
        CountedLoopConfig::new(3, 6).until_workspace_file_exists(MARKER),
        CancellationToken::new(),
    )
    .await;
    assert!(matches!(result, Err(AgentError::Tool(reason)) if reason.contains("unavailable")));
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    assert_eq!(completions, 0);
    let durable = agent.load_session(&session.id).await.unwrap().unwrap();
    let failed = inspect_loop(&durable).unwrap();
    assert_eq!(failed.status, Some(LoopStatus::Failed));
    let observation = failed
        .workspace_file_stop
        .unwrap()
        .last_observation
        .unwrap();
    assert_eq!(observation.iteration, 1);
    assert_eq!(observation.outcome, WorkspaceFileStopOutcome::Unavailable);
}

#[tokio::test]
async fn workspace_file_ready_in_the_cancelled_iteration_does_not_publish_completion() {
    let home = tempfile::tempdir().unwrap();
    let workspace = workspace(home.path());
    let marker = workspace.join(MARKER);
    let cancel = CancellationToken::new();
    let provider = Arc::new(FileProvider {
        publish_at: Some((1, marker.clone())),
        cancel: Some(cancel.clone()),
        ..Default::default()
    });
    let agent = sdk_builder(home.path(), provider.clone())
        .await
        .build()
        .unwrap();
    let mut session = session_in(&agent, "sdk-counted-file-cancelled", &workspace);
    let (result, completions) = execute(
        &agent,
        &mut session,
        CountedLoopConfig::new(3, 6).until_workspace_file_exists(MARKER),
        cancel,
    )
    .await;
    assert!(matches!(result, Err(AgentError::Cancelled)));
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    assert!(marker.is_file());
    assert_eq!(completions, 0);
    let persisted = agent.load_session(&session.id).await.unwrap().unwrap();
    let state = inspect_loop(&persisted).unwrap();
    assert_eq!(state.status, Some(LoopStatus::Cancelled));
    assert!(state
        .workspace_file_stop
        .unwrap()
        .last_observation
        .is_none());
}
