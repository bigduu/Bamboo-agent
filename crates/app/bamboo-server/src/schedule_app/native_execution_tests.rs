use super::*;
use actix_web::{http::StatusCode, test, web, App};
use bamboo_agent_core::ToolSchema;
use bamboo_domain::{ActorDirectoryPort, ScheduleTrigger};
use bamboo_llm::{LLMChunk, LLMError, LLMProvider, LLMStream};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::OnceLock;
use tokio::sync::{Barrier, Notify};

type HandoffPause = (Arc<Barrier>, Arc<Barrier>);

fn legacy_occurrences() -> &'static Mutex<std::collections::HashSet<String>> {
    static RUNS: OnceLock<Mutex<std::collections::HashSet<String>>> = OnceLock::new();
    RUNS.get_or_init(Default::default)
}

// Only explicitly registered fixture occurrences simulate an older writer.
// The original completion, cancellation and recovery paths own the checkpoint.
pub(super) async fn restore_legacy_fixture(
    occurrence: &str,
    run: &str,
    session: &mut Session,
    hook: &ScheduledShellHook,
) {
    if legacy_occurrences().lock().unwrap().remove(occurrence) {
        let [handle]: [String; 1] =
            bamboo_tools::tools::bash_runtime::uncollected_polled_shells_for_session(&session.id)
                .try_into()
                .expect("one command in the legacy fixture");
        let job = crate::legacy_exec_tests::seed_wait(session, run, &handle).await;
        hook.arrange_bound_exec_self_resume(job, session);
    }
}

fn handoff_pauses() -> &'static Mutex<HashMap<String, HandoffPause>> {
    static PAUSES: OnceLock<Mutex<HashMap<String, HandoffPause>>> = OnceLock::new();
    PAUSES.get_or_init(Mutex::default)
}

fn interrupted_stop_attempts() -> &'static Mutex<HashMap<String, usize>> {
    static INTERRUPTS: OnceLock<Mutex<HashMap<String, usize>>> = OnceLock::new();
    INTERRUPTS.get_or_init(Mutex::default)
}

pub(super) fn interrupt_stop_attempt(run_id: &str) -> bool {
    let mut remaining = interrupted_stop_attempts().lock().unwrap();
    let Some(attempts) = remaining.get_mut(run_id) else {
        return false;
    };
    *attempts -= 1;
    if *attempts == 0 {
        remaining.remove(run_id);
    }
    true
}

pub(super) async fn pause_before_handoff(run_id: &str) {
    let pause = handoff_pauses().lock().unwrap().remove(run_id);
    if let Some((reached, release)) = pause {
        reached.wait().await;
        release.wait().await;
    }
}

struct QuietScheduledExec {
    command: String,
    calls: AtomicUsize,
    reached_early_followup: AtomicBool,
    tool_names: Mutex<Vec<String>>,
    allow_checkpoint: Notify,
}
const SCHEDULED_SHELL_MODEL: &str = "scheduled-shell-model";
const TAKEOVER_REQUEST: &str = "I'll take over this conversation now.";
const TAKEOVER_RESPONSE: &str = "Ready to continue with your message.";

fn scheduled_tool_names(tools: &[ToolSchema]) -> Vec<String> {
    let mut names: Vec<_> = tools
        .iter()
        .map(|tool| tool.function.name.clone())
        .collect();
    names.sort();
    names
}

fn shell_call(id: &str, name: &str, args: Value) -> bamboo_agent_core::tools::ToolCall {
    bamboo_agent_core::tools::ToolCall {
        id: id.to_owned(),
        tool_type: "function".into(),
        function: bamboo_agent_core::tools::FunctionCall {
            name: name.to_owned(),
            arguments: args.to_string(),
        },
    }
}

#[async_trait::async_trait]
impl LLMProvider for QuietScheduledExec {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        model: &str,
    ) -> Result<LLMStream, LLMError> {
        assert_eq!(model, SCHEDULED_SHELL_MODEL);
        let delta = match self.calls.fetch_add(1, SeqCst) {
            0 => {
                *self.tool_names.lock().unwrap() = scheduled_tool_names(tools);
                LLMChunk::ToolCalls(vec![shell_call(
                    "start-quiet-schedule",
                    "exec_command",
                    json!({"cmd":self.command,"yield_time_ms":250}),
                )])
            }
            1 => {
                self.allow_checkpoint.notified().await;
                let result = messages
                    .iter()
                    .find(|message| message.tool_call_id.as_deref() == Some("start-quiet-schedule"))
                    .expect("paired exec result");
                assert_eq!(result.tool_success, Some(true), "{}", result.content);
                let result: Value = serde_json::from_str(&result.content).unwrap();
                assert!(result["session_id"].is_string());
                LLMChunk::Token("Checkpointing the held command.".into())
            }
            2 if messages
                .iter()
                .any(|message| message.content == TAKEOVER_REQUEST) =>
            {
                LLMChunk::Token(TAKEOVER_RESPONSE.into())
            }
            2 => {
                let terminal = messages.iter().any(|message| {
                    message.content.contains("SCHEDULED_SHELL_FINISHED")
                        && message.tool_call_id.as_deref() != Some("start-quiet-schedule")
                        && !message.content.contains("printf")
                });
                if terminal {
                    assert_eq!(
                        *self.tool_names.lock().unwrap(),
                        scheduled_tool_names(tools)
                    );
                } else {
                    self.reached_early_followup.store(true, SeqCst);
                }
                LLMChunk::Token(if terminal {
                    "Observed the actual command result.".into()
                } else {
                    "The schedule asked the model again before command completion.".into()
                })
            }
            _ => panic!("expected exactly one scheduled shell invocation and continuation"),
        };
        Ok(Box::pin(futures::stream::iter([
            Ok(delta),
            Ok(LLMChunk::Done),
        ])))
    }
}

struct ScheduledShellRelease(std::path::PathBuf);
impl Drop for ScheduledShellRelease {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.0, b"release");
    }
}

fn scheduled_shell_config() -> bamboo_llm::Config {
    let mut config = bamboo_llm::Config::default();
    config.features.provider_model_ref = false;
    config
        .memory_mut()
        .get_or_insert_with(Default::default)
        .auto_dream_enabled = false;
    config
}

struct QuietScheduleFixture {
    state: web::Data<crate::AppState>,
    provider: Arc<QuietScheduledExec>,
    record: ScheduleRunRecord,
    session: Session,
}

async fn submit_quiet_scheduled_occurrence(
    home: &Path,
    release: &Path,
    pause: Option<HandoffPause>,
    provider_instance: Option<&str>,
) -> (web::Data<crate::AppState>, Arc<QuietScheduledExec>, String) {
    let workspace = release.parent().unwrap();
    std::fs::create_dir_all(workspace).unwrap();
    let quote = |path: &Path| path.to_string_lossy().replace('\'', "'\\''");
    let quoted_gate = quote(release);
    let invocations = quote(&workspace.join("invocations"));
    let provider = Arc::new(QuietScheduledExec {
        command: format!(
            "printf 'start\\n' >> '{invocations}'; i=0; while [ \"$i\" -lt 600 ] && [ ! -f '{quoted_gate}' ]; do sleep 0.05; i=$((i+1)); done; printf 'SCHEDULED_SHELL_FINISHED'"
        ),
        calls: Default::default(),
        reached_early_followup: Default::default(),
        tool_names: Default::default(),
        allow_checkpoint: Default::default(),
    });
    let state = crate::AppState::new_with_provider(
        home.to_path_buf(),
        scheduled_shell_config(),
        provider.clone(),
    )
    .await
    .unwrap();
    if let Some(instance) = provider_instance {
        let mut config = state.config.write().await;
        config.provider = instance.into();
        config.default_provider_instance = Some(instance.into());
        config.provider_instances.insert(
            instance.into(),
            serde_json::from_value(json!({
                "provider_type":"openai", "enabled":true, "model":SCHEDULED_SHELL_MODEL,
                "runtime_models":[SCHEDULED_SHELL_MODEL]
            }))
            .unwrap(),
        );
        let registry = bamboo_llm::ProviderRegistry::new(
            HashMap::from([(instance.into(), provider.clone() as Arc<dyn LLMProvider>)]),
            instance.into(),
        );
        registry.set_runtime_models(HashMap::from([(
            instance.into(),
            vec![SCHEDULED_SHELL_MODEL.into()],
        )]));
        state.provider_registry.replace_with(registry);
    }
    let state = web::Data::new(state);
    let project = state
        .project_store
        .create_with_project_path(
            "Scheduled commands",
            None,
            workspace.to_string_lossy(),
            Vec::new(),
        )
        .unwrap();
    let schedule = state
        .schedule_store
        .create_schedule_with_definition(
            "Quiet scheduled command".into(),
            true,
            ScheduleRunConfig {
                project_id: Some(project.id),
                model: Some(SCHEDULED_SHELL_MODEL.into()),
                task_message: Some("Execute the scripted command and report its output.".into()),
                auto_execute: true,
                terminal_marker: Some("Observed the actual command result.".into()),
                ..Default::default()
            },
            crate::schedule_app::store::ScheduleDefinitionChanges {
                trigger: Some(ScheduleTrigger::legacy_interval(3600, None)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let response = test::call_service(
        &app,
        test::TestRequest::post()
            .uri(&format!("/api/v1/schedules/{}/run", schedule.id))
            .to_request(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = test::read_body_json(response).await;
    let run_id = body["run_id"].as_str().unwrap().to_owned();
    if let Some(pause) = pause {
        handoff_pauses()
            .lock()
            .unwrap()
            .insert(run_id.clone(), pause);
    }
    legacy_occurrences().lock().unwrap().insert(run_id.clone());
    provider.allow_checkpoint.notify_one();
    (state, provider, run_id)
}

async fn start_quiet_scheduled_occurrence(home: &Path, release: &Path) -> QuietScheduleFixture {
    start_quiet_scheduled_occurrence_with_provider(home, release, None).await
}

async fn start_quiet_scheduled_occurrence_with_provider(
    home: &Path,
    release: &Path,
    provider_instance: Option<&str>,
) -> QuietScheduleFixture {
    let (state, provider, run_id) =
        submit_quiet_scheduled_occurrence(home, release, None, provider_instance).await;
    let start = std::time::Instant::now();
    let (record, session) = loop {
        let record = state.schedule_store.get_run_record(&run_id).await.unwrap();
        let session = match &record.session_id {
            Some(id) => state.storage.load_session(id).await.unwrap(),
            None => None,
        };
        if let Some(session) = session {
            let status = session.last_run_status();
            if status.as_deref() == Some("suspended") {
                assert_eq!(record.status, ScheduleRunStatus::Running);
                break (record, session);
            }
            assert!(
                !provider.reached_early_followup.load(SeqCst) && !record.status.is_terminal(),
                "scheduled command did not suspend: occurrence {:?}, session {:?}, hook saw {} provider requests, released {}",
                record.status, status, provider.calls.load(SeqCst), release.exists()
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "timed out waiting for the native shell handoff after {} provider requests",
            provider.calls.load(SeqCst)
        );
    };
    let runtime = session.agent_runtime_state.as_ref().unwrap();
    assert!(runtime.no_human_approver);
    assert_eq!(runtime.waiting_for_bash.as_ref().unwrap().bash_ids.len(), 1);
    assert_eq!(provider.calls.load(SeqCst), 2);
    assert_eq!(record.session_created_at, Some(session.created_at));
    assert_eq!(
        std::fs::read_to_string(release.with_file_name("invocations")).unwrap(),
        "start\n"
    );
    // The run status sidecar can lead Main and the Actor's lease retirement.
    let session = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let actor = state
                .session_store
                .inspect_actor(&session.id)
                .await
                .unwrap();
            if actor
                .activation
                .is_some_and(|activation| !activation.status.is_live())
            {
                let saved = state
                    .storage
                    .load_session(&session.id)
                    .await
                    .unwrap()
                    .unwrap();
                let checkpoint = ScheduleCheckpoint::for_occurrence(&saved, &record.run_id)
                    .unwrap()
                    .unwrap();
                assert_eq!(checkpoint.status, ScheduleRunStatus::Running);
                break saved;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the suspended execution releases its Actor lease");
    QuietScheduleFixture {
        state,
        provider,
        record,
        session,
    }
}

async fn wait_for_scheduled_terminal(
    state: &crate::AppState,
    expected: &ScheduleRunRecord,
) -> ScheduleRunRecord {
    let terminal = tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            let record = state
                .schedule_store
                .get_run_record(&expected.run_id)
                .await
                .unwrap();
            if record.status.is_terminal() {
                break record;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let finished = match terminal {
        Ok(finished) => finished,
        Err(error) => {
            let session = state
                .storage
                .load_session(expected.session_id.as_deref().unwrap())
                .await
                .unwrap()
                .unwrap();
            panic!("the original scheduled occurrence did not settle: {error}; status {:?}; wait {:?}; checkpoint {:?}",
                session.last_run_status(), session.has_runtime_wait(), session.metadata.get(CHECKPOINT_KEY));
        }
    };
    assert_eq!(finished.session_id, expected.session_id);
    assert_eq!(finished.session_created_at, expected.session_created_at);
    let schedule = state
        .schedule_store
        .get_schedule(&finished.schedule_id)
        .await
        .unwrap();
    assert_eq!(schedule.state.running_run_count, 0);
    assert_eq!(schedule.state.total_run_count, 1);
    assert_eq!(
        state
            .schedule_store
            .list_run_records_for_schedule(&finished.schedule_id)
            .await
            .len(),
        1
    );
    finished
}

#[tokio::test]
async fn scheduled_quiet_command_retains_occurrence_until_native_resume_finishes() {
    let home = tempfile::tempdir().unwrap();
    let release = ScheduledShellRelease(home.path().join("workspace/release"));
    let fixture = start_quiet_scheduled_occurrence(home.path(), &release.0).await;
    std::fs::write(&release.0, b"release").unwrap();
    let finished = wait_for_scheduled_terminal(&fixture.state, &fixture.record).await;
    assert_eq!(finished.status, ScheduleRunStatus::Success);
    let schedule = fixture
        .state
        .schedule_store
        .get_schedule(&finished.schedule_id)
        .await
        .unwrap();
    assert!(
        !schedule.enabled,
        "matching final response should stop the schedule"
    );
    assert!(schedule.state.next_fire_at.is_none());
    assert_eq!(
        finished.outcome_reason.as_deref(),
        Some("terminal_marker_matched")
    );
    assert_eq!(fixture.provider.calls.load(SeqCst), 3);
    assert!(!fixture.provider.reached_early_followup.load(SeqCst));
    let session = fixture
        .state
        .storage
        .load_session(&fixture.session.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(session.last_run_status().as_deref(), Some("completed"));
    assert!(!session.has_runtime_wait());
    assert!(session
        .messages
        .iter()
        .any(|message| message.content == "Observed the actual command result."));
    fixture.state.shutdown().await;
}

#[tokio::test]
async fn scheduled_quiet_command_stop_settles_the_exact_occurrence() {
    let home = tempfile::tempdir().unwrap();
    let release = ScheduledShellRelease(home.path().join("workspace/release"));
    let fixture = start_quiet_scheduled_occurrence(home.path(), &release.0).await;
    let app = test::init_service(
        App::new()
            .app_data(fixture.state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let cancel = || {
        test::TestRequest::post()
            .uri(&format!(
                "/api/v1/schedules/{}/runs/{}/cancel",
                fixture.record.schedule_id, fixture.record.run_id
            ))
            .to_request()
    };
    let response = test::call_service(&app, cancel()).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let finished = wait_for_scheduled_terminal(&fixture.state, &fixture.record).await;
    assert_eq!(finished.status, ScheduleRunStatus::Cancelled);
    assert_eq!(fixture.provider.calls.load(SeqCst), 2);
    let session = fixture
        .state
        .storage
        .load_session(&fixture.session.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(session.last_run_status().as_deref(), Some("cancelled"));
    assert!(!session.has_runtime_wait());
    let suspended: ScheduleCheckpoint =
        serde_json::from_str(&fixture.session.metadata[CHECKPOINT_KEY]).unwrap();
    assert!(BackgroundExecStopReceipt::confirms_run(
        &session,
        &suspended.run_id,
        fixture
            .session
            .conversation_reset_sha256()
            .unwrap()
            .as_deref()
    ));
    let duplicate = test::call_service(&app, cancel()).await;
    assert_eq!(duplicate.status(), StatusCode::OK);
    let recorded: Value = test::read_body_json(duplicate).await;
    assert_eq!(recorded["status"], "cancelled");
    let after_retry = wait_for_scheduled_terminal(&fixture.state, &fixture.record).await;
    assert_eq!(after_retry.completed_at, finished.completed_at);
    fixture.state.shutdown().await;
}

#[tokio::test]
async fn scheduled_quiet_command_honours_stop_during_handoff() {
    let home = tempfile::tempdir().unwrap();
    let gate = ScheduledShellRelease(home.path().join("workspace/release"));
    let reached = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let (state, provider, run_id) = submit_quiet_scheduled_occurrence(
        home.path(),
        &gate.0,
        Some((reached.clone(), release.clone())),
        None,
    )
    .await;
    let mut handoff = Box::pin(reached.wait());
    let start = std::time::Instant::now();
    while futures::poll!(&mut handoff).is_pending() {
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "the native wait commits before the old executor settles"
        );
    }
    let record = state.schedule_store.get_run_record(&run_id).await.unwrap();
    let session_id = record.session_id.as_deref().unwrap();
    let saved = state
        .storage
        .load_session(session_id)
        .await
        .unwrap()
        .unwrap();
    let [handle]: [String; 1] =
        bamboo_tools::tools::bash_runtime::uncollected_polled_shells_for_session(session_id)
            .try_into()
            .expect("one command before committing the legacy wait");
    assert_ne!(saved.last_run_status().as_deref(), Some("suspended"));
    assert_eq!(record.status, ScheduleRunStatus::Running);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let response = test::call_service(
        &app,
        test::TestRequest::post()
            .uri(&format!(
                "/api/v1/schedules/{}/runs/{}/cancel",
                record.schedule_id, run_id
            ))
            .to_request(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    interrupted_stop_attempts()
        .lock()
        .unwrap()
        .insert(run_id.clone(), 5);
    release.wait().await;
    let finished = wait_for_scheduled_terminal(&state, &record).await;
    assert_eq!(finished.status, ScheduleRunStatus::Cancelled);
    assert!(!interrupted_stop_attempts()
        .lock()
        .unwrap()
        .contains_key(&run_id));
    let stopped = state
        .storage
        .load_session(session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stopped.last_run_status().as_deref(), Some("cancelled"));
    assert!(!stopped.has_runtime_wait());
    assert!(bamboo_tools::tools::bash_runtime::get_shell(&handle)
        .is_none_or(|shell| shell.status() != "running"));
    assert_eq!(provider.calls.load(SeqCst), 2);
    assert!(!gate.0.exists());
    state.shutdown().await;
}

#[actix_web::test]
async fn scheduled_quiet_command_releases_the_occurrence_after_human_takeover() {
    let home = tempfile::tempdir().unwrap();
    let gate = ScheduledShellRelease(home.path().join("workspace/release"));
    let fixture = start_quiet_scheduled_occurrence_with_provider(
        home.path(),
        &gate.0,
        Some("scheduled-shell-account"),
    )
    .await;
    let id = &fixture.session.id;
    // Model an interrupted UI checkpoint whose sidecar led the Main input.
    let mut sidecar = fixture.session.clone();
    sidecar
        .agent_runtime_state
        .as_mut()
        .unwrap()
        .set_last_human_input(HumanInputMark::user(Utc::now()));
    fixture
        .state
        .storage
        .save_runtime_state(&sidecar)
        .await
        .unwrap();
    let native = fixture
        .state
        .schedule_manager
        .native_execution
        .as_ref()
        .unwrap();
    native.reconcile_finished().await;
    assert_eq!(
        fixture
            .state
            .schedule_store
            .get_run_record(&fixture.record.run_id)
            .await
            .unwrap()
            .status,
        ScheduleRunStatus::Running
    );
    let app = test::init_service(
        App::new()
            .app_data(fixture.state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let response = test::call_service(
        &app,
        test::TestRequest::post()
            .peer_addr("127.0.0.1:5700".parse().unwrap())
            .uri("/api/v1/chat")
            .set_json(json!({
                "session_id": id,
                "model": SCHEDULED_SHELL_MODEL,
                "message": TAKEOVER_REQUEST,
                "execution": {"model": SCHEDULED_SHELL_MODEL}
            }))
            .to_request(),
    )
    .await;
    let status = response.status();
    let body: Value = test::read_body_json(response).await;
    assert!(
        status.is_success(),
        "human Chat submission returned {status}: {body}"
    );
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let session = fixture
                .state
                .storage
                .load_session(id)
                .await
                .unwrap()
                .unwrap();
            if session
                .messages
                .iter()
                .any(|message| message.content == TAKEOVER_RESPONSE)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the human continuation reached the original conversation");

    let handle = background_wait_handle(&fixture.session).unwrap();
    assert_eq!(
        bamboo_tools::tools::bash_runtime::get_shell(handle)
            .unwrap()
            .status(),
        "running"
    );
    native.reconcile_finished().await;
    let finished = wait_for_scheduled_terminal(&fixture.state, &fixture.record).await;
    assert_eq!(finished.status, ScheduleRunStatus::Cancelled);
    assert_eq!(
        finished.outcome_reason.as_deref(),
        Some("native_schedule_wait_superseded")
    );
    assert_eq!(fixture.provider.calls.load(SeqCst), 3);
    assert!(!gate.0.exists());
    fixture.state.shutdown().await;
}

#[tokio::test]
async fn scheduled_quiet_command_reports_unavailable_policy_after_session_commit() {
    let home = tempfile::tempdir().unwrap();
    let release = ScheduledShellRelease(home.path().join("workspace/release"));
    let fixture = start_quiet_scheduled_occurrence(home.path(), &release.0).await;
    let mut suspended = fixture.session.clone();
    suspended.metadata.insert(POLICY_KEY.into(), "{}".into());
    fixture
        .state
        .storage
        .save_runtime_state(&suspended)
        .await
        .unwrap();
    std::fs::write(&release.0, b"release").unwrap();
    let finished = wait_for_scheduled_terminal(&fixture.state, &fixture.record).await;
    assert_eq!(finished.status, ScheduleRunStatus::Failed);
    assert_eq!(
        finished.outcome_reason.as_deref(),
        Some("native_schedule_resume_policy_unavailable")
    );
    assert_eq!(fixture.provider.calls.load(SeqCst), 2);
    let saved = fixture
        .state
        .storage
        .load_session(&fixture.session.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.last_run_status().as_deref(), Some("error"));
    assert!(saved.messages.iter().any(|message| message
        .content
        .contains("The recorded Schedule execution policy is unavailable.")));
    fixture.state.shutdown().await;
}

struct RecoveredScheduleProvider {
    calls: AtomicUsize,
    handle: String,
    tool_names: Vec<String>,
}

#[async_trait::async_trait]
impl LLMProvider for RecoveredScheduleProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _: Option<u32>,
        model: &str,
    ) -> Result<LLMStream, LLMError> {
        assert_eq!(self.calls.fetch_add(1, SeqCst), 0);
        assert_eq!(model, SCHEDULED_SHELL_MODEL);
        assert_eq!(self.tool_names, scheduled_tool_names(tools));
        assert!(messages.iter().any(|message| {
            message
                .content
                .contains("Completion is not confirmed by this notice")
                && message.content.contains(&self.handle)
        }));
        assert!(!messages
            .iter()
            .any(|message| message.content.contains("Observed terminal result")));
        Ok(Box::pin(futures::stream::iter([
            Ok(LLMChunk::Token(
                "The command outcome is unknown after restart.".into(),
            )),
            Ok(LLMChunk::Done),
        ])))
    }
}

#[tokio::test]
async fn scheduled_quiet_command_resumes_unknown_outcome_after_host_restart() {
    const CHILD_HOME: &str = "BAMBOO_TEST_SCHEDULED_SHELL_RESTART_HOME";
    if let Some(path) = std::env::var_os(CHILD_HOME) {
        let home = std::path::PathBuf::from(path);
        let fixture =
            start_quiet_scheduled_occurrence(&home, &home.join("workspace/release")).await;
        let handle = &fixture
            .session
            .agent_runtime_state
            .as_ref()
            .unwrap()
            .waiting_for_bash
            .as_ref()
            .unwrap()
            .bash_ids[0];
        std::fs::write(
            home.join("restart-receipt.json"),
            serde_json::to_vec(&json!({
                "record": fixture.record,
                "handle": handle,
                "tool_names": *fixture.provider.tool_names.lock().unwrap(),
            }))
            .unwrap(),
        )
        .unwrap();
        // End this dedicated test Host with the durable wait still selected.
        std::process::exit(0);
    }

    let home = tempfile::tempdir().unwrap();
    let release = ScheduledShellRelease(home.path().join("workspace/release"));
    let module = module_path!().split_once("::").unwrap().1;
    let exact_case =
        format!("{module}::scheduled_quiet_command_resumes_unknown_outcome_after_host_restart");
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
    child
        .args(["--exact", &exact_case, "--nocapture"])
        .env(CHILD_HOME, home.path())
        .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(40), child.output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let receipt: Value =
        serde_json::from_slice(&std::fs::read(home.path().join("restart-receipt.json")).unwrap())
            .unwrap();
    let record: ScheduleRunRecord = serde_json::from_value(receipt["record"].clone()).unwrap();
    let handle = receipt["handle"].as_str().unwrap();
    assert!(bamboo_tools::tools::bash_runtime::get_shell(handle).is_none());
    let provider = Arc::new(RecoveredScheduleProvider {
        calls: AtomicUsize::new(0),
        handle: handle.into(),
        tool_names: serde_json::from_value(receipt["tool_names"].clone()).unwrap(),
    });
    std::fs::write(&release.0, b"release").unwrap();
    let state = crate::AppState::new_with_provider(
        home.path().to_owned(),
        scheduled_shell_config(),
        provider.clone(),
    )
    .await
    .unwrap();
    let finished = wait_for_scheduled_terminal(&state, &record).await;
    assert_eq!(finished.status, ScheduleRunStatus::Success);
    assert_eq!(provider.calls.load(SeqCst), 1);
    assert_eq!(
        std::fs::read_to_string(home.path().join("workspace/invocations")).unwrap(),
        "start\n"
    );
    let session = state
        .storage
        .load_session(record.session_id.as_deref().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert!(!session.has_runtime_wait());
    assert!(session
        .messages
        .iter()
        .any(|message| message.content == "The command outcome is unknown after restart."));
    state.shutdown().await;
}
