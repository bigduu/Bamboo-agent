use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use bamboo_agent_core::tools::{FunctionCall, ToolCall};
use bamboo_agent_core::{AgentEvent, ToolSchema};
use bamboo_llm::{LLMChunk, LLMError, LLMProvider, LLMStream, ProviderRegistry};
use serde_json::{json, Value};

use super::*;

const LAST_POLL: &str = "poll-4";
const EXPLICIT_WAIT: &str = "wait-for-command";
const OUTPUT: &str = "command completed";
const CLI_TIMEOUT_SECS: u64 = 8;

#[tokio::test]
async fn a_ready_stop_wins_over_initial_or_resumed_admission() {
    let result = before_stop(std::future::ready(true), async {
        panic!("expired prompt admitted")
    })
    .await;
    assert_eq!(result, Err(true));
    let pending = before_stop(std::future::ready(false), std::future::pending::<()>());
    assert_eq!(pending.await, Err(false));
}

#[derive(Clone, Copy)]
enum WaitMode {
    QuietPolls,
    Explicit,
    Initial,
    Inference,
    Stdin,
    ProviderError,
    FinishWithLiveCommand,
}

impl WaitMode {
    fn wait_call(self) -> (&'static str, &'static str, usize) {
        match self {
            Self::QuietPolls => (LAST_POLL, "session_id", 5),
            Self::Explicit => (EXPLICIT_WAIT, "target", 2),
            Self::Initial => ("start", "", 1),
            Self::Inference | Self::ProviderError | Self::FinishWithLiveCommand => ("start", "", 2),
            Self::Stdin => ("write", "session_id", 2),
        }
    }
}

struct ExecWaitProvider {
    shell_schema: std::sync::OnceLock<Value>,
    gate: PathBuf,
    calls: AtomicUsize,
    inference_started: tokio::sync::Notify,
    mode: WaitMode,
    exit_code: u8,
    expect_deadline: bool,
}

fn tool_result(messages: &[Message], id: &str) -> Value {
    let message = messages
        .iter()
        .find(|message| message.tool_call_id.as_deref() == Some(id))
        .expect("the previous tool call must have a result");
    serde_json::from_str(&message.content).unwrap()
}

fn call(id: &str, name: &str, arguments: Value) -> LLMChunk {
    LLMChunk::ToolCalls(vec![ToolCall {
        id: id.into(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: name.into(),
            arguments: arguments.to_string(),
        },
    }])
}

#[async_trait::async_trait]
impl LLMProvider for ExecWaitProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        for name in ["exec_command", "write_stdin"] {
            assert!(tools.iter().any(|tool| tool.function.name == name));
        }
        assert!(!tools.iter().any(|tool| tool.function.name == "bash"));
        let exec = tools
            .iter()
            .find(|t| t.function.name == "exec_command")
            .unwrap();
        let forecast = &exec.function.parameters["properties"]["assumption"];
        assert_eq!(forecast["type"], "object");
        assert_eq!(
            self.shell_schema
                .get_or_init(|| exec.function.parameters.clone()),
            &exec.function.parameters
        );
        assert_eq!(
            exec.function.parameters["required"],
            serde_json::json!(["cmd"])
        );
        assert_eq!(
            forecast["anyOf"][0]["required"],
            serde_json::json!(["expected", "alternative"])
        );
        assert_eq!(
            forecast["anyOf"][1]["required"],
            serde_json::json!(["defer"])
        );
        let requests = messages
            .iter()
            .filter(|m| m.content.starts_with("Host verification decision\n"))
            .collect::<Vec<_>>();
        assert!(requests.len() <= 1);
        if let Some(request) = requests.first() {
            assert!(request.content.contains("assumption"));
        }
        let deadlines: Vec<_> = messages
            .iter()
            .filter(|message| message.content.starts_with("Host execution deadline\n"))
            .collect();
        if self.expect_deadline {
            assert_eq!(deadlines.len(), 1);
            let seconds = deadlines[0]
                .content
                .split_once("Time remaining: ")
                .and_then(|(_, time)| time.split_once('s'))
                .and_then(|(seconds, _)| seconds.parse::<u64>().ok())
                .expect("the CLI clock supplies the remaining time");
            assert!(seconds <= CLI_TIMEOUT_SECS);
        } else {
            assert!(deadlines.is_empty());
        }
        let comparison = messages
            .iter()
            .filter(|m| m.content.starts_with("Host performance comparison\n"))
            .collect::<Vec<_>>();
        assert_eq!(comparison.len(), 1);
        assert!(comparison[0].content.contains("BAMBOO_COMPARE_PY"));
        let assumptions = messages
            .iter()
            .filter(|m| m.content.starts_with("Host assumption check\n"))
            .collect::<Vec<_>>();
        assert_eq!(assumptions.len(), 1);
        assert!(assumptions[0].content.contains("check_assumption"));
        assert!(assumptions[0].content.contains("audit_assumptions"));
        assert!(assumptions[0].content.contains("compare_revision"));
        assert!(assumptions[0].content.contains("proxy=True"));
        assert!(assumptions[0].content.contains("BAMBOO_COMPARE_PY"));
        let copy_guidance = messages
            .iter()
            .filter(|m| m.content.starts_with("Host input protection\n"))
            .count();
        assert_eq!(
            copy_guidance,
            usize::from(matches!(self.mode, WaitMode::ProviderError))
        );
        let round = self.calls.fetch_add(1, Ordering::SeqCst);
        let (wait_call_id, _, terminal_round) = self.mode.wait_call();
        let chunk = match round {
            0 => {
                let gate = self.gate.to_string_lossy().replace('\'', "'\\''");
                let command = format!(
                    "test -r \"$BAMBOO_COMPARE_PY\" || exit 92; \
                     (printf started > '{gate}.started'; n=0; while [ ! -f '{gate}' ] && [ \"$n\" -lt 800 ]; do \
                     sleep 0.05; n=$((n+1)); done; [ -f '{gate}' ] || exit 90; \
                     printf changed > '{gate}.late'; printf '%s' '{OUTPUT}'; exit {}) & wait $!",
                    self.exit_code
                );
                let command = if matches!(self.mode, WaitMode::ProviderError) {
                    format!("test -n \"$BAMBOO_INPUT_COPY\" && test -s \"$BAMBOO_INPUT_COPY/source\" && printf changed > \"$BAMBOO_INPUT_COPY/source\" || exit 91; {command}")
                } else {
                    command
                };
                call(
                    "start",
                    "exec_command",
                    json!({"cmd": command, "yield_time_ms": if matches!(self.mode, WaitMode::Initial) { 30_000 } else { 250 }}),
                )
            }
            1 if matches!(
                self.mode,
                WaitMode::Inference | WaitMode::ProviderError | WaitMode::Stdin
            ) =>
            {
                let start = tool_result(messages, "start");
                assert_eq!(start["status"], "running");
                match self.mode {
                    WaitMode::Inference => {
                        self.inference_started.notify_one();
                        return Ok(Box::pin(futures::stream::pending()));
                    }
                    WaitMode::ProviderError => return Err(LLMError::Auth("test rejection".into())),
                    _ => call(
                        "write",
                        "write_stdin",
                        json!({"session_id": start["session_id"], "chars": "", "yield_time_ms": 30_000}),
                    ),
                }
            }
            1 if matches!(self.mode, WaitMode::FinishWithLiveCommand) => {
                let start = tool_result(messages, "start");
                assert_eq!(start["status"], "running");
                tokio::time::timeout(Duration::from_secs(5), async {
                    while !self.gate.with_extension("started").exists() {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("the verification process must actually start");
                LLMChunk::Token("Finished without waiting.".into())
            }
            1 if matches!(self.mode, WaitMode::Explicit) => {
                assert!(tools.iter().any(|tool| tool.function.name == "SubAgent"));
                let start = tool_result(messages, "start");
                assert_eq!(start["status"], "running");
                call(
                    EXPLICIT_WAIT,
                    "SubAgent",
                    json!({"intent": "wait", "target": start["session_id"]}),
                )
            }
            round if round == terminal_round => {
                let result = tool_result(messages, wait_call_id);
                match self.mode {
                    WaitMode::QuietPolls => assert_eq!(result["status"], "running"),
                    WaitMode::Explicit => {
                        assert_eq!(result["status"], "wait_requested");
                        assert_eq!(
                            result["session_id"],
                            tool_result(messages, "start")["session_id"]
                        );
                    }
                    _ => panic!("model called again after cancellation"),
                }
                let notification = messages
                    .iter()
                    .find(|m| {
                        m.content
                            .starts_with("Runtime notification: background exec command")
                    })
                    .expect("runner must deliver terminal evidence before calling the model");
                assert!(notification
                    .content
                    .contains(&format!(r#""exit_code":{}"#, self.exit_code)));
                assert!(notification.content.contains(OUTPUT));
                LLMChunk::Token("Received the terminal result.".into())
            }
            1..=4 => {
                let start = tool_result(messages, "start");
                assert_eq!(start["status"], "running");
                if round > 1 {
                    let previous = tool_result(messages, &format!("poll-{}", round - 1));
                    assert_eq!(previous["status"], "running");
                    assert_eq!(previous["output"], "");
                    assert_eq!(previous["polling"]["advisory"].is_string(), round == 4);
                }
                call(
                    &format!("poll-{round}"),
                    "write_stdin",
                    json!({"session_id": start["session_id"], "chars": "", "yield_time_ms": 250}),
                )
            }
            _ => panic!("unexpected provider round {round}"),
        };
        Ok(Box::pin(futures::stream::iter([
            Ok(chunk),
            Ok(LLMChunk::ProviderUsage {
                input_tokens: Some(10),
                output_tokens: Some(2),
                total_tokens: Some(12),
                reasoning_tokens: None,
                cache_creation_input_tokens: None,
                cache_read_input_tokens: None,
                cache_write_input_tokens: None,
            }),
            Ok(LLMChunk::Done),
        ])))
    }
}

async fn run_exec_wait(mode: WaitMode, should_time_out: bool, exit_code: u8) {
    let dir = tempfile::tempdir().unwrap();
    let session_id = format!("headless-exec-wait-{}", uuid::Uuid::new_v4());
    let scratch = tempfile::tempdir().unwrap();
    let scratch_root = scratch.path().canonicalize().unwrap();
    let recovery = tempfile::tempdir().unwrap();
    let provider = Arc::new(ExecWaitProvider {
        shell_schema: std::sync::OnceLock::new(),
        gate: scratch_root.join("release"),
        calls: AtomicUsize::new(0),
        inference_started: tokio::sync::Notify::new(),
        mode,
        exit_code,
        expect_deadline: should_time_out,
    });
    let config = crate::model_entrypoint_routing_tests::config(true, "chat-a");
    let state = AppState::new_with_provider_and_memory_store(
        dir.path().to_path_buf(),
        config.clone(),
        provider.clone(),
        bamboo_memory::memory_store::MemoryStore::new(dir.path().join("jiandu")),
    )
    .await
    .unwrap();
    *state.config.write().await = config;
    let registry = ProviderRegistry::new(
        [("chat-a".into(), provider.clone() as Arc<dyn LLMProvider>)].into(),
        "chat-a".into(),
    );
    registry.set_runtime_models([("chat-a".into(), vec!["main-a".into()])].into());
    state.provider_registry.replace_with(registry);

    let inputs = tempfile::tempdir().unwrap();
    let protected =
        matches!(mode, WaitMode::ProviderError).then(|| inputs.path().canonicalize().unwrap());
    let mut session = Session::new(&session_id, "main-a");
    if let Some(root) = &protected {
        std::fs::write(root.join("source"), "private original content").unwrap();
        session.workspace = Some(root.to_string_lossy().into_owned());
        session.set_workspace_path_meta(session.workspace.clone().unwrap());
    }
    bamboo_engine::session_app::provider_model::persist_model_ref(
        &mut session,
        &bamboo_domain::ProviderModelRef::new("chat-a", "main-a"),
    );
    state.storage.save_session(&session).await.unwrap();
    state.session_store.save_session(&session).await.unwrap();
    let sender = state.get_session_event_sender(&session_id).await;
    let mut events = sender.subscribe();
    let started = Instant::now();
    let control = RunControl::default();
    let export = tempfile::tempdir().unwrap();
    let artifacts = export.path().join("artifacts");
    let args = HeadlessArgs {
        prompt: "Run the command and check its exit status.".into(),
        session: Some(session_id.clone()),
        model: None,
        workspace: None,
        project_id: None,
        data_dir: dir.path().to_path_buf(),
        permission_mode: Some("auto".into()),
        stream_json: true,
        reasoning_effort: None,
        skill_mode: None,
        provider: None,
        timeout_secs: should_time_out.then_some(CLI_TIMEOUT_SECS),
        protect_workspace_originals: protected.clone(),
        artifacts_dir: Some(artifacts.clone()),
        recovery_dir: Some(recovery.path().canonicalize().unwrap()),
        recovery_roots: vec![scratch_root],
    };
    let run = async {
        execute(
            args,
            Some(web::Data::new(state)),
            OutputMode::StreamJson,
            &control,
        )
        .await
        .1
    };
    tokio::pin!(run);
    let (wait_call_id, target_key, rounds_before_completion) = mode.wait_call();
    let fixture_timeout = Duration::from_secs(CLI_TIMEOUT_SECS + 20);
    let result = tokio::time::timeout(fixture_timeout, async {
        let mut handle = None;
        loop {
            let event = tokio::select! {
                result = &mut run => panic!("headless exited before waiting: {result:?}"),
                event = events.recv() => event.unwrap(),
            };
            match event {
                AgentEvent::ToolStart {
                    tool_call_id,
                    arguments,
                    ..
                } if tool_call_id == wait_call_id => {
                    handle = arguments[target_key].as_str().map(str::to_owned);
                    if matches!(mode, WaitMode::Initial | WaitMode::Stdin) {
                        break;
                    }
                }
                AgentEvent::ToolComplete { tool_call_id, .. } if tool_call_id == wait_call_id => {
                    break
                }
                _ => {}
            }
        }
        if matches!(mode, WaitMode::Inference) {
            // ToolComplete can arrive before the next provider call. Keep
            // driving the run until that call reaches its pending stream.
            tokio::select! {
                result = &mut run => panic!("headless exited before pending inference: {result:?}"),
                _ = provider.inference_started.notified() => {}
            }
        }
        if !matches!(
            mode,
            WaitMode::ProviderError | WaitMode::FinishWithLiveCommand
        ) {
            tokio::select! {
                result = &mut run => panic!("headless exited with a live command: {result:?}"),
                _ = tokio::time::sleep(Duration::from_millis(750)) => {},
            }
            assert_eq!(
                provider.calls.load(Ordering::SeqCst),
                rounds_before_completion
            );
            assert!(provider.gate.with_extension("started").exists());
            if matches!(
                mode,
                WaitMode::Initial | WaitMode::Inference | WaitMode::Stdin
            ) {
                control.cancellation.cancel();
            } else if !should_time_out {
                tokio::fs::write(&provider.gate, b"release").await.unwrap();
            }
        }
        let result = run.await;
        // Release even on timeout. A surviving grandchild would mutate the workspace.
        tokio::fs::write(&provider.gate, b"release").await.unwrap();
        if let Some(handle) = handle {
            if let Some(job) =
                bamboo_tools::tools::exec_command::reserve_background_job(&session_id, &handle)
            {
                tokio::time::timeout(Duration::from_secs(3), job.completion())
                    .await
                    .unwrap();
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        result
    })
    .await
    .expect("headless run should finish");
    let report: Value =
        serde_json::from_slice(&std::fs::read(artifacts.join("run.json")).unwrap()).unwrap();
    if let Some(root) = protected {
        let id = report["settings"]["workspace_originals"]["id"]
            .as_str()
            .expect("snapshot receipt");
        let backup = dir.path().join(format!("originals-{id}/files/source"));
        assert_eq!(
            std::fs::read_to_string(backup).unwrap(),
            "private original content"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("source")).unwrap(),
            "private original content"
        );
        let transcript = std::fs::read_to_string(artifacts.join("trajectory.json")).unwrap();
        assert!(!transcript.contains("private original content"));
        assert!(!transcript.contains("Host input protection"));
    } else {
        assert!(report["settings"].get("workspace_originals").is_none());
    }
    if matches!(mode, WaitMode::FinishWithLiveCommand) {
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(report["status"], "finished");
        assert!(
            !provider.gate.with_extension("late").exists(),
            "verification outlived successful prompt"
        );
        assert_eq!(std::fs::read_dir(recovery.path()).unwrap().count(), 0);
    } else if should_time_out || !matches!(mode, WaitMode::QuietPolls | WaitMode::Explicit) {
        assert!(
            !provider.gate.with_extension("late").exists(),
            "command outlived its invocation"
        );
        assert!(artifacts.join("trajectory.json").is_file());
        let recovered = std::fs::read_dir(recovery.path())
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let manifest: Value =
            serde_json::from_slice(&std::fs::read(recovered.join("manifest.json")).unwrap())
                .unwrap();
        assert_eq!(manifest["status"], report["status"]);
        assert_eq!(manifest["verified"], false);
        let entry = &manifest["revisions"][0];
        assert_eq!(
            std::fs::read(recovered.join(entry["file"].as_str().unwrap())).unwrap(),
            b"started"
        );
        assert!(
            report["usage"]["total_tokens"]
                .as_u64()
                .is_some_and(|usage| usage >= 12),
            "{report}"
        );
        if should_time_out {
            assert_eq!(report["status"], "timed_out");
            assert!(result.unwrap_err().contains("cancelled"));
            assert!(started.elapsed() >= Duration::from_secs(CLI_TIMEOUT_SECS));
        } else if matches!(mode, WaitMode::ProviderError) {
            assert_eq!(report["status"], "error");
            assert!(result.is_err());
        } else {
            assert_eq!(report["status"], "cancelled");
            let error = result.unwrap_err();
            assert!(
                error.contains("cancelled") && !error.contains("unconfirmed"),
                "{error}"
            );
        }
        assert_eq!(
            provider.calls.load(Ordering::SeqCst),
            rounds_before_completion
        );
    } else {
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(std::fs::read_dir(recovery.path()).unwrap().count(), 0);
        assert_eq!(
            provider.calls.load(Ordering::SeqCst),
            rounds_before_completion + 1
        );
    }
}

#[tokio::test]
async fn headless_quiet_exec_waits_for_the_real_exit_after_the_poll_returns() {
    run_exec_wait(WaitMode::QuietPolls, false, 7).await;
}

#[tokio::test]
async fn headless_quiet_exec_wait_respects_cli_timeout() {
    run_exec_wait(WaitMode::QuietPolls, true, 7).await;
}

#[tokio::test]
async fn headless_explicit_wait_reports_success_and_failure_without_model_polling() {
    for exit_code in [0, 7] {
        run_exec_wait(WaitMode::Explicit, false, exit_code).await;
    }
}

#[tokio::test]
async fn headless_explicit_wait_obeys_the_run_deadline() {
    run_exec_wait(WaitMode::Explicit, true, 7).await;
}

#[tokio::test]
async fn headless_stop_reaps_the_group_during_initial_exec_inference_and_write_stdin() {
    for mode in [
        WaitMode::Initial,
        WaitMode::Inference,
        WaitMode::Stdin,
        WaitMode::ProviderError,
    ] {
        run_exec_wait(mode, false, 0).await;
    }
}

#[tokio::test]
async fn headless_success_reaps_unfinished_verification_before_returning() {
    run_exec_wait(WaitMode::FinishWithLiveCommand, false, 0).await;
}

#[tokio::test]
async fn a_later_cancelled_turn_cannot_stop_a_previous_turn_service() {
    use bamboo_agent_core::{Tool, ToolCtx, ToolOutcome};
    use bamboo_tools::tools::exec_command::{
        reserve_background_job, ExecCommandScope, ExecCommandTool,
    };

    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("release");
    let owner = format!("headless-turn-{}", uuid::Uuid::new_v4());
    let mut ctx = ToolCtx::none("test");
    ctx.session_id = Some(Arc::from(owner.as_str()));
    let tool = ExecCommandTool::new();
    // Linux /bin/sh can be dash, where a brace range is a single literal.
    let cmd = format!(
        "n=0; while [ \"$n\" -lt 400 ]; do [ ! -f '{}' ] || exit 0; \
         sleep 0.05; n=$((n+1)); done; exit 90",
        gate.to_string_lossy().replace('\'', "'\\''")
    );
    let launch = || tool.invoke(json!({"cmd": cmd, "yield_time_ms": 250}), ctx.clone());
    let previous = Arc::new(ExecCommandScope::default());
    let ToolOutcome::Completed(start) = previous.scope(launch()).await.unwrap() else {
        panic!("missing service handle");
    };
    drop(previous);
    let start: Value = serde_json::from_str(&start.result).unwrap();
    let handle = start["session_id"]
        .as_str()
        .unwrap_or_else(|| panic!("expected a running service: {start}"));
    let job = reserve_background_job(&owner, handle).expect("expected service ownership");

    let next = Arc::new(ExecCommandScope::default());
    next.cancel();
    assert!(
        next.scope(launch()).await.is_err(),
        "late dispatch was admitted"
    );
    assert!(next.drain().await);
    std::fs::write(&gate, b"release").unwrap();
    let completed = tokio::time::timeout(Duration::from_secs(3), job.completion())
        .await
        .unwrap();
    assert_eq!(completed.status, "completed");
    assert_eq!(completed.exit_code, Some(0));
}

#[test]
fn saved_pause_and_cancellation_prevent_successful_command_handoff() {
    let mut session = Session::new("headless-service", "test");
    assert!(saved_interruption(&session).is_none());
    session.set_pending_question(
        "request".into(),
        "permission".into(),
        "Continue?".into(),
        vec!["deny".into()],
        false,
    );
    assert!(matches!(
        saved_interruption(&session),
        Some(RunStatus::Paused)
    ));
    session.set_last_run_status("cancelled");
    assert!(matches!(
        saved_interruption(&session),
        Some(RunStatus::Cancelled)
    ));
    session.clear_pending_question();
    assert!(matches!(
        saved_interruption(&session),
        Some(RunStatus::Cancelled)
    ));
}
