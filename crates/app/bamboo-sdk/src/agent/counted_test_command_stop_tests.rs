use super::*;
use bamboo_agent_core::tools::{FunctionCall, ToolCall, ToolSchema};
use bamboo_engine::runtime::counted_loop::{read_loop_state, LoopStatus};
use bamboo_llm::{LLMChunk, LLMProvider, LLMStream};
use futures::stream;
use serde_json::{json, Value};
use std::{
    path::Path,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

const PROMPT: &str = "Run the Workspace test.";
const TEST: &str = "test -f ready";
const INTERACTIVE_TEST: &str = "read -r token && test \"$token\" = ready";

enum Step {
    Exec(Value),
    Poll { start_round: usize, yield_ms: i64 },
    Finish,
    Cancel(CancellationToken),
}

struct ShellProvider {
    steps: Vec<Step>,
    calls: AtomicUsize,
}

fn tool_result(messages: &[Message], round: usize) -> Value {
    let call_id = format!("shell-{round}");
    let message = messages
        .iter()
        .find(|message| {
            message.role == Role::Tool && message.tool_call_id.as_deref() == Some(call_id.as_str())
        })
        .expect("the admitted shell call produced a result");
    serde_json::from_str(&message.content).expect("the native shell result is structured JSON")
}

#[async_trait]
impl LLMProvider for ShellProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        _model: &str,
    ) -> Result<LLMStream, bamboo_llm::LLMError> {
        let round = self.calls.fetch_add(1, Ordering::SeqCst);
        let shell_call = |name: &str, args: Value| {
            assert!(tools.iter().any(|tool| tool.function.name == name));
            LLMChunk::ToolCalls(vec![ToolCall {
                id: format!("shell-{round}"),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: name.into(),
                    arguments: args.to_string(),
                },
            }])
        };
        let chunk = match self.steps.get(round).expect("unexpected loop round") {
            Step::Exec(args) => shell_call("exec_command", args.clone()),
            Step::Poll {
                start_round,
                yield_ms,
            } => {
                let started = tool_result(messages, *start_round);
                assert_eq!(started["status"], "running");
                let handle = started["session_id"].as_str().expect("native shell handle");
                shell_call(
                    "write_stdin",
                    json!({ "session_id": handle, "chars": "ready\n", "yield_time_ms": yield_ms }),
                )
            }
            Step::Finish => LLMChunk::Token("Iteration finished.".into()),
            Step::Cancel(cancel) => {
                cancel.cancel();
                LLMChunk::Token("Cancelled.".into())
            }
        };
        Ok(Box::pin(stream::iter([Ok(chunk), Ok(LLMChunk::Done)])))
    }
}

async fn native_agent(home: &Path, provider: Arc<ShellProvider>) -> Agent {
    Agent::builder()
        .model("claude-test")
        .provider(provider)
        .session_delivery(SessionActivationRouter::new())
        .test_memory_store(bamboo_memory::memory_store::MemoryStore::new(
            home.join("jiandu"),
        ))
        .with_defaults_for_data_dir(home.into())
        .await
        .unwrap()
        .build()
        .unwrap()
}

async fn run(
    agent: &Agent,
    home: &Path,
    counted: CountedLoopConfig,
    cancel: CancellationToken,
) -> (Session, Result<(), AgentError>, usize) {
    let mut session = agent.new_session(uuid::Uuid::new_v4().to_string()).unwrap();
    session.set_workspace_path_meta(bamboo_config::paths::path_to_display_string(
        &home.canonicalize().unwrap(),
    ));
    session.add_message(Message::user(PROMPT));
    agent.storage().save_session(&session).await.unwrap();
    let (events, mut received) = mpsc::channel(256);
    let request = ExecuteRequestBuilder::new(PROMPT, events, cancel)
        .counted_loop(counted)
        .build();
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        agent.execute(&mut session, request),
    )
    .await
    .expect("the SDK run settles");
    let completions = std::iter::from_fn(|| received.try_recv().ok())
        .filter(|event| matches!(event, AgentEvent::Complete { .. }))
        .count();
    (session, result, completions)
}

fn provider(steps: Vec<Step>) -> Arc<ShellProvider> {
    Arc::new(ShellProvider {
        steps,
        calls: AtomicUsize::new(0),
    })
}

fn observation(session: &Session) -> Option<TestCommandStopObservation> {
    inspect_loop(session)
        .unwrap()
        .test_command_stop
        .unwrap()
        .last_observation
}

#[tokio::test]
async fn test_command_retries_after_nonzero_and_persists_the_success_on_reopen() {
    let home = tempfile::tempdir().unwrap();
    let provider = provider(vec![
        Step::Exec(json!({ "cmd": TEST })),
        Step::Finish,
        Step::Exec(json!({ "cmd": ": > ready" })),
        Step::Exec(json!({ "cmd": TEST, "workdir": "." })),
        Step::Finish,
    ]);
    let agent = native_agent(home.path(), provider.clone()).await;
    let (session, result, completions) = run(
        &agent,
        home.path(),
        CountedLoopConfig::new(3, 8).until_test_command_succeeds(TEST),
        CancellationToken::new(),
    )
    .await;
    result.unwrap();
    assert_eq!(completions, 1);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 5);
    assert_eq!(tool_result(&session.messages, 0)["exit_code"], 1);
    assert_eq!(tool_result(&session.messages, 3)["exit_code"], 0);
    let live = inspect_loop(&session).unwrap();
    assert_eq!(live.status, Some(LoopStatus::Completed));
    assert_eq!(live.iterations_completed, 2);
    assert_eq!(
        observation(&session),
        Some(TestCommandStopObservation {
            iteration: 2,
            outcome: TestCommandStopOutcome::Exited { exit_code: 0 },
        })
    );
    drop(agent);
    let reopened = native_agent(home.path(), provider).await;
    let durable = reopened.load_session(&session.id).await.unwrap().unwrap();
    let state = read_loop_state(&durable).unwrap().unwrap();
    assert_eq!(state.schema_version, 5);
    assert_eq!(
        inspect_loop(&durable).unwrap().test_command_stop,
        live.test_command_stop
    );
    assert_eq!(
        state
            .test_command_stop
            .as_ref()
            .unwrap()
            .command_sha256
            .len(),
        64
    );
    assert!(!serde_json::to_string(&state).unwrap().contains(TEST));
}

#[tokio::test]
async fn latest_matching_failure_wins_over_success_and_other_workspace_results() {
    let home = tempfile::tempdir().unwrap();
    std::fs::create_dir(home.path().join("nested")).unwrap();
    std::fs::write(home.path().join("nested/ready"), "").unwrap();
    std::fs::write(home.path().join("ready"), "").unwrap();
    let provider = provider(vec![
        Step::Exec(json!({ "cmd": TEST })),
        Step::Exec(json!({ "cmd": "rm ready" })),
        Step::Exec(json!({ "cmd": TEST })),
        Step::Exec(json!({ "cmd": TEST, "workdir": "nested" })),
        Step::Exec(json!({ "cmd": "test -f nested/ready" })),
        Step::Finish,
        Step::Finish,
    ]);
    let agent = native_agent(home.path(), provider.clone()).await;
    let (session, result, completions) = run(
        &agent,
        home.path(),
        CountedLoopConfig::new(2, 8).until_test_command_succeeds(TEST),
        CancellationToken::new(),
    )
    .await;
    result.unwrap();
    assert_eq!(completions, 1);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 7);
    for (round, exit_code) in [(0, 0), (1, 0), (2, 1), (3, 0), (4, 0)] {
        assert_eq!(
            tool_result(&session.messages, round)["exit_code"],
            exit_code
        );
    }
    assert_eq!(inspect_loop(&session).unwrap().iterations_completed, 2);
    assert_eq!(
        observation(&session),
        Some(TestCommandStopObservation {
            iteration: 2,
            outcome: TestCommandStopOutcome::NotObserved,
        })
    );
}

#[tokio::test]
async fn matching_native_poll_must_finish_in_the_same_iteration() {
    for same_iteration in [true, false] {
        let home = tempfile::tempdir().unwrap();
        let mut steps = vec![Step::Exec(json!({
            "cmd": INTERACTIVE_TEST, "interactive": true, "yield_time_ms": 250
        }))];
        if !same_iteration {
            steps.push(Step::Finish);
        }
        steps.extend([
            Step::Poll {
                start_round: 0,
                yield_ms: 10_000,
            },
            Step::Finish,
        ]);
        if !same_iteration {
            steps.push(Step::Finish);
        }
        let provider = provider(steps);
        let agent = native_agent(home.path(), provider.clone()).await;
        let (session, result, completions) = run(
            &agent,
            home.path(),
            CountedLoopConfig::new(3, 8).until_test_command_succeeds(INTERACTIVE_TEST),
            CancellationToken::new(),
        )
        .await;
        result.unwrap();
        assert_eq!(completions, 1);
        assert_eq!(
            tool_result(&session.messages, if same_iteration { 1 } else { 2 })["exit_code"],
            0
        );
        assert_eq!(provider.calls.load(Ordering::SeqCst), provider.steps.len());
        let expected = if same_iteration {
            TestCommandStopObservation {
                iteration: 1,
                outcome: TestCommandStopOutcome::Exited { exit_code: 0 },
            }
        } else {
            TestCommandStopObservation {
                iteration: 3,
                outcome: TestCommandStopOutcome::NotObserved,
            }
        };
        assert_eq!(
            inspect_loop(&session).unwrap().iterations_completed,
            expected.iteration
        );
        assert_eq!(observation(&session), Some(expected));
    }
}

#[tokio::test]
async fn a_rejected_native_poll_can_be_retried_in_the_same_iteration() {
    let home = tempfile::tempdir().unwrap();
    let provider = provider(vec![
        Step::Exec(json!({
            "cmd": INTERACTIVE_TEST, "interactive": true, "yield_time_ms": 250
        })),
        Step::Poll {
            start_round: 0,
            yield_ms: -1,
        },
        Step::Poll {
            start_round: 0,
            yield_ms: 10_000,
        },
        Step::Finish,
    ]);
    let agent = native_agent(home.path(), provider.clone()).await;
    let (session, result, completions) = run(
        &agent,
        home.path(),
        CountedLoopConfig::new(2, 6).until_test_command_succeeds(INTERACTIVE_TEST),
        CancellationToken::new(),
    )
    .await;
    result.unwrap();
    assert_eq!(completions, 1);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 4);
    assert!(session.messages.iter().any(|message| {
        message.tool_call_id.as_deref() == Some("shell-1")
            && message.content.contains("Invalid write_stdin args")
    }));
    assert_eq!(tool_result(&session.messages, 2)["exit_code"], 0);
    assert_eq!(
        observation(&session),
        Some(TestCommandStopObservation {
            iteration: 1,
            outcome: TestCommandStopOutcome::Exited { exit_code: 0 },
        })
    );
}

#[tokio::test]
async fn test_command_success_retains_the_exhausted_round_budget() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join("ready"), "").unwrap();
    let provider = provider(vec![Step::Exec(json!({ "cmd": TEST })), Step::Finish]);
    let agent = native_agent(home.path(), provider).await;
    let (session, result, completions) = run(
        &agent,
        home.path(),
        CountedLoopConfig::new(2, 2).until_test_command_succeeds(TEST),
        CancellationToken::new(),
    )
    .await;
    result.unwrap();
    assert_eq!(completions, 1);
    let status = inspect_loop(&session).unwrap();
    assert_eq!(status.status, Some(LoopStatus::BudgetExhausted));
    assert_eq!((status.iterations_completed, status.rounds_started), (1, 2));
    assert_eq!(
        observation(&session),
        Some(TestCommandStopObservation {
            iteration: 1,
            outcome: TestCommandStopOutcome::Exited { exit_code: 0 },
        })
    );
}

#[tokio::test]
async fn cancellation_precedes_a_successful_test_command() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join("ready"), "").unwrap();
    let cancel = CancellationToken::new();
    let provider = provider(vec![
        Step::Exec(json!({ "cmd": TEST })),
        Step::Cancel(cancel.clone()),
    ]);
    let agent = native_agent(home.path(), provider).await;
    let (session, result, completions) = run(
        &agent,
        home.path(),
        CountedLoopConfig::new(3, 8).until_test_command_succeeds(TEST),
        cancel,
    )
    .await;
    assert!(matches!(result, Err(AgentError::Cancelled)));
    assert_eq!(completions, 0);
    assert_eq!(tool_result(&session.messages, 0)["exit_code"], 0);
    assert_eq!(
        inspect_loop(&session).unwrap().status,
        Some(LoopStatus::Cancelled)
    );
    assert_eq!(observation(&session), None);
}
