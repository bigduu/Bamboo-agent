use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use bamboo_agent_core::{AgentEvent, Message, Role, Session, TokenUsage};
use bamboo_config::Config;
use bamboo_tools::permission::PermissionMode;
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{json, Value};

use super::HeadlessArgs;

const RUN_FILE: &str = "run.json";
const TRAJECTORY_FILE: &str = "trajectory.json";

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum RunStatus {
    Running,
    Error,
    Finished,
    TimedOut,
    Cancelled,
    Paused,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum RunStage {
    Startup,
    ModelResolution,
    SessionSetup,
    PromptAdmission,
    Execute,
    Agent,
    Respond,
}

#[derive(Serialize)]
struct ModelActivity {
    kind: &'static str,
    observed_at: DateTime<Utc>,
}

#[derive(Serialize)]
struct Failure {
    kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    http_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    diagnostic: Option<bamboo_domain::LlmRequestDiagnostic>,
}

// AgentEvent::Error carries display text only. Project known Bamboo labels,
// never a substring of the untrusted provider response or tool output.
fn agent_failure_kind(message: &str) -> &'static str {
    if message
        == "LLM error: Stream error: Chat Completions stream ended before a protocol terminal event"
    {
        return "incomplete_stream";
    }
    for (prefix, kind) in [
        ("LLM error: Stream error: ", "stream_error"),
        ("Stream timed out: ", "stream_timeout"),
        (
            "Empty assistant response from LLM (response_id=",
            "empty_response",
        ),
        (
            "LLM reached its output token limit (finish_reason=",
            "output_limit",
        ),
        (
            "LLM repeated its reasoning (response_id=",
            "repeated_reasoning",
        ),
        ("LLM overflow: ", "context_overflow"),
        ("LLM error: ", "llm_error"),
        ("Tool error: ", "tool_error"),
        ("Budget error: ", "budget_error"),
    ] {
        if message.starts_with(prefix) {
            return kind;
        }
    }
    "agent_error"
}

#[derive(Serialize)]
struct RunReport {
    schema_version: u8,
    bamboo_version: &'static str,
    invocation_id: String,
    session_id: Option<String>,
    run_id: Option<String>,
    status: RunStatus,
    stage: RunStage,
    first_model_activity: Option<ModelActivity>,
    #[serde(skip_serializing_if = "Option::is_none")]
    input_capture: Option<super::originals::CaptureReport>,
    failure: Option<Failure>,
    started_at: DateTime<Utc>,
    finished_at: Option<DateTime<Utc>>,
    settings: Option<Value>,
    usage: Option<TokenUsage>,
}

pub(super) struct RunArtifacts {
    directory: PathBuf,
    report: RunReport,
    first_message_id: Option<String>,
    previous_diagnostic: Option<uuid::Uuid>,
    configured_permission_mode: Option<PermissionMode>,
}

impl RunArtifacts {
    pub(super) fn record_input_capture(&mut self, report: super::originals::CaptureReport) {
        self.report.input_capture = Some(report);
    }

    pub(super) fn record_acceptance_review(
        &mut self,
        guidance: Option<usize>,
        after_commands: Option<usize>,
        checks: serde_json::Value,
    ) {
        if let Some(settings) = self.report.settings.as_mut() {
            settings["assumption_checks"] = checks;
            settings["acceptance_guidance_after_commands"] = json!(guidance);
            settings["acceptance_review_reason"] =
                json!(after_commands.map(|_| "last_batch_nonzero_exit"));
            settings["acceptance_review_requested"] = json!(after_commands.is_some());
            settings["acceptance_review_after_commands"] = json!(after_commands);
        }
    }

    pub(super) fn begin(directory: &Path) -> io::Result<Self> {
        fs::create_dir_all(directory)?;
        match fs::symlink_metadata(directory.join(TRAJECTORY_FILE)) {
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    TRAJECTORY_FILE,
                ))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let artifacts = Self {
            directory: directory.to_path_buf(),
            report: RunReport {
                schema_version: 1,
                bamboo_version: env!("CARGO_PKG_VERSION"),
                invocation_id: uuid::Uuid::new_v4().to_string(),
                session_id: None,
                run_id: None,
                status: RunStatus::Running,
                stage: RunStage::Startup,
                first_model_activity: None,
                input_capture: None,
                failure: None,
                started_at: Utc::now(),
                finished_at: None,
                settings: None,
                usage: None,
            },
            first_message_id: None,
            previous_diagnostic: None,
            configured_permission_mode: None,
        };
        write_json(&artifacts.directory, RUN_FILE, &artifacts.report, false)?;
        Ok(artifacts)
    }

    /// Attribute preflight failures to the resolved session without recording a turn.
    pub(super) fn bind_session(&mut self, session_id: &str) {
        self.report.session_id = Some(session_id.to_owned());
    }

    pub(super) fn admit_prompt(
        &mut self,
        session: &Session,
        message_id: String,
        args: &HeadlessArgs,
        config: &Config,
        configured_permission_mode: Option<PermissionMode>,
        originals: Option<&super::originals::Snapshot>,
    ) -> io::Result<()> {
        self.first_message_id = Some(message_id);
        self.previous_diagnostic = session.last_run_diagnostic().map(|d| d.diagnostic_id());
        self.configured_permission_mode = configured_permission_mode;
        self.report.settings = Some(json!({
            "workspace": session.workspace,
            "timeout_seconds": args.timeout_secs,
            "no_human_approver": true,
            "context_management": config.context_management,
            "run_budget": config.run_budget,
            "configured_disabled_tools": config.tools.disabled,
            "configured_disabled_skills": config.skills.disabled,
            "stream_timeout": config.stream_timeout,
        }));
        if let (Some(snapshot), Some(settings)) = (originals, self.report.settings.as_mut()) {
            settings["workspace_originals"] = snapshot.receipt();
        }
        self.update_session_settings(session);
        self.write_trajectory(session, false)?;
        write_json(&self.directory, RUN_FILE, &self.report, true)
    }

    pub(super) fn enter(&mut self, stage: RunStage) {
        self.report.stage = stage;
    }

    pub(super) fn rejected(&mut self, status: u16) {
        self.report.failure = Some(Failure {
            kind: "http_rejection",
            http_status: Some(status),
            diagnostic: None,
        });
    }

    pub(super) fn started(&mut self, run_id: Option<String>) {
        self.report.run_id = run_id;
        self.enter(RunStage::Agent);
        self.checkpoint();
    }

    pub(super) fn observe(&mut self, event: &AgentEvent) {
        if self.report.first_model_activity.is_some() {
            return;
        }
        let kind = match event {
            AgentEvent::Token { content } if !content.is_empty() => "text",
            // Headless recovery holds leading reasoning until replay is
            // unsafe. Its payload-free heartbeat is still model activity.
            AgentEvent::ReasoningToken { .. } => "reasoning",
            AgentEvent::ToolStart { .. } => "tool_start",
            AgentEvent::UpstreamRetryScheduled { .. } => "http_retry",
            AgentEvent::UpstreamConnectionRetry {
                waiting: true,
                run_id,
                ..
            } if run_id.is_none() || run_id == &self.report.run_id => "connection_retry",
            _ => return,
        };
        self.report.first_model_activity = Some(ModelActivity {
            kind,
            observed_at: Utc::now(),
        });
        self.checkpoint();
    }

    // An observation failure must not interrupt an already dispatched run.
    fn checkpoint(&self) {
        if write_json(&self.directory, RUN_FILE, &self.report, true).is_err() {
            eprintln!("Bamboo could not checkpoint run progress");
        }
    }

    fn failure(&self, session: Option<&Session>, message: &str) -> Failure {
        let mut diagnostic = None;
        let kind = match self.report.stage {
            RunStage::Startup => "startup_error",
            RunStage::ModelResolution => "model_resolution_error",
            RunStage::SessionSetup => "session_error",
            RunStage::PromptAdmission => self
                .report
                .input_capture
                .as_ref()
                .and_then(super::originals::CaptureReport::failure_kind)
                .unwrap_or("prompt_error"),
            RunStage::Execute => "execute_error",
            RunStage::Respond => "respond_error",
            RunStage::Agent => {
                // Ordinary roots can use the session ID as the engine run ID.
                // The host reservation ID is a different namespace. Rely on the
                // domain's runtime fingerprint and bind it to this prompt and
                // the unique error observed after admission.
                diagnostic = session
                    .filter(|s| Some(&s.id) == self.report.session_id.as_ref())
                    .filter(|s| {
                        s.messages
                            .iter()
                            .any(|m| Some(&m.id) == self.first_message_id.as_ref())
                    })
                    .and_then(Session::last_run_diagnostic)
                    .filter(|d| Some(d.diagnostic_id()) != self.previous_diagnostic)
                    .filter(|d| d.matches_error_message(message));
                agent_failure_kind(message)
            }
        };
        Failure {
            kind,
            http_status: None,
            diagnostic,
        }
    }

    pub(super) fn finish(
        mut self,
        session: Option<&Session>,
        status: RunStatus,
        usage: Option<TokenUsage>,
        error: Option<&str>,
    ) -> io::Result<()> {
        self.report.status = status;
        self.report.failure = match status {
            RunStatus::Error => Some(
                self.report
                    .failure
                    .take()
                    .unwrap_or_else(|| self.failure(session, error.unwrap_or_default())),
            ),
            RunStatus::TimedOut => Some(Failure {
                kind: "run_timeout",
                http_status: None,
                diagnostic: None,
            }),
            _ => None,
        };
        self.report.finished_at = Some(Utc::now());
        self.report.usage = usage;
        let trajectory = match session {
            Some(session) => {
                self.update_session_settings(session);
                self.write_trajectory(session, true)
            }
            None => Ok(()),
        };
        let report = write_json(&self.directory, RUN_FILE, &self.report, true);
        trajectory.and(report)
    }

    fn update_session_settings(&mut self, session: &Session) {
        let Some(settings) = self.report.settings.as_mut() else {
            return;
        };
        let target =
            bamboo_engine::session_app::provider_model::session_effective_model_ref(session);
        settings["provider"] = json!(target.as_ref().map(|target| &target.provider));
        settings["model"] = json!(target.as_ref().map(|target| &target.model));
        let effort = session
            .metadata
            .get("reasoning_effort_compat")
            .and_then(|value| bamboo_domain::reasoning::ReasoningEffort::parse(value))
            .or(session.reasoning_effort);
        settings["reasoning_effort"] = json!(effort);
        let session_mode = session
            .agent_runtime_state
            .as_ref()
            .map(|state| state.effective_permission_mode())
            .unwrap_or_default();
        settings["permission_mode"] = json!(self.configured_permission_mode.map(|mode| {
            bamboo_domain::resolve_permission_mode(session_mode, mode)
                .effective
                .as_str()
        }));
        settings["session_permission_mode"] = json!(session_mode);
        settings["skill_mode"] = json!(session.skill_mode());
        settings["root_orchestration_only"] = json!(session.root_orchestration_only);
    }

    fn write_trajectory(&self, session: &Session, replace: bool) -> io::Result<()> {
        let first = session
            .messages
            .iter()
            .position(|message| Some(&message.id) == self.first_message_id.as_ref())
            .ok_or_else(|| io::Error::other("run prompt is missing from the saved session"))?;
        let steps = trajectory_steps(&session.messages[first..]);
        let mut agent = json!({"name": "bamboo", "version": self.report.bamboo_version});
        if let Some(model) = self
            .report
            .settings
            .as_ref()
            .and_then(|settings| settings["model"].as_str())
        {
            agent["model_name"] = json!(model);
        }
        let mut metrics = json!({"total_steps": steps.len()});
        if let Some(usage) = self.report.usage {
            metrics["total_prompt_tokens"] = json!(usage.prompt_tokens);
            metrics["total_completion_tokens"] = json!(usage.completion_tokens);
        }
        let value = json!({
            "schema_version": "ATIF-v1.8",
            "session_id": self.report.invocation_id,
            "trajectory_id": self.report.invocation_id,
            "agent": agent,
            "steps": steps,
            "final_metrics": metrics,
            "extra": {
                "bamboo_session_id": session.id,
                "bamboo_run_id": self.report.run_id,
                "status": self.report.status,
            },
        });
        write_json(&self.directory, TRAJECTORY_FILE, &value, replace)
    }
}

fn write_json(
    directory: &Path,
    name: &str,
    value: &impl Serialize,
    replace: bool,
) -> io::Result<()> {
    let mut file = tempfile::NamedTempFile::new_in(directory)?;
    serde_json::to_writer_pretty(file.as_file_mut(), value)?;
    file.write_all(b"\n")?;
    file.as_file().sync_all()?;
    if replace {
        file.persist(directory.join(name))?;
    } else {
        file.persist_noclobber(directory.join(name))?;
    }
    Ok(())
}

fn trajectory_steps(messages: &[Message]) -> Vec<Value> {
    let mut steps: Vec<Value> = Vec::new();
    let mut pending: HashMap<&str, (usize, String)> = HashMap::new();
    let mut used_ids = HashSet::new();

    for message in messages {
        let source = match message.role {
            Role::System => "system",
            Role::User => "user",
            Role::Assistant => "agent",
            Role::Tool => {
                if let Some((index, id)) = message
                    .tool_call_id
                    .as_deref()
                    .and_then(|id| pending.remove(id))
                {
                    let step: &mut Value = &mut steps[index];
                    step["observation"]["results"].as_array_mut().expect("tool step has results")
                        .push(json!({
                            "source_call_id": id,
                            "content": message.content,
                            "extra": {"success": message.tool_success, "timestamp": message.created_at},
                        }));
                    continue;
                }
                "system"
            }
        };
        let mut step = json!({
            "step_id": steps.len() + 1,
            "timestamp": message.created_at,
            "source": source,
            "message": message.content,
        });
        if let Role::Assistant = message.role {
            if let Some(reasoning) = message
                .reasoning
                .as_deref()
                .filter(|value| !value.is_empty())
            {
                step["reasoning_content"] = json!(reasoning);
            }
            if let Some(calls) = message
                .tool_calls
                .as_ref()
                .filter(|calls| !calls.is_empty())
            {
                let calls: Vec<_> = calls
                    .iter()
                    .map(|call| {
                        let mut id = call.id.clone();
                        if id.is_empty() || !used_ids.insert(id.clone()) {
                            id = format!("bamboo-{}", uuid::Uuid::new_v4());
                            used_ids.insert(id.clone());
                        }
                        pending.insert(call.id.as_str(), (steps.len(), id.clone()));
                        let args = serde_json::from_str::<serde_json::Map<String, Value>>(
                            &call.function.arguments,
                        );
                        let mut value = json!({
                            "tool_call_id": id,
                            "function_name": call.function.name,
                            "arguments": {},
                        });
                        match args {
                            Ok(args) => value["arguments"] = json!(args),
                            Err(_) => {
                                value["extra"] = json!({"raw_arguments": call.function.arguments})
                            }
                        }
                        value
                    })
                    .collect();
                step["tool_calls"] = json!(calls);
                step["observation"] = json!({"results": []});
            }
        }
        steps.push(step);
    }
    steps
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::tools::{FunctionCall, ToolCall};

    #[test]
    fn acceptance_guidance_and_reporting_are_distinct_from_completion() {
        let folder = tempfile::tempdir().unwrap();
        let mut run = RunArtifacts::begin(folder.path()).unwrap();
        let counts = json!({"submitted": 0, "prompted": true});
        run.record_acceptance_review(None, None, counts.clone());
        assert!(run.report.settings.is_none());
        run.report.settings = Some(json!({"model":"test"}));
        run.record_acceptance_review(Some(4), None, counts.clone());
        let settings = run.report.settings.as_ref().unwrap();
        assert_eq!(settings["model"], "test");
        assert_eq!(settings["acceptance_guidance_after_commands"], 4);
        assert_eq!(settings["acceptance_review_requested"], false);
        assert!(settings["acceptance_review_reason"].is_null());
        assert!(settings["acceptance_review_after_commands"].is_null());
        run.record_acceptance_review(Some(4), Some(6), counts.clone());
        let settings = run.report.settings.as_ref().unwrap();
        assert_eq!(settings["assumption_checks"], counts);
        assert_eq!(settings["acceptance_review_after_commands"], 6);
        assert_eq!(settings["acceptance_review_requested"], true);
        assert_eq!(
            settings["acceptance_review_reason"],
            "last_batch_nonzero_exit"
        );
    }

    #[test]
    fn failure_receipt_requires_the_current_session_run_and_exact_error() {
        use bamboo_domain::{
            llm_diagnostic_session_hash, AgentRuntimeState, LlmRequestDiagnostic,
            StreamTimeoutDiagnostic,
        };
        let folder = tempfile::tempdir().unwrap();
        let mut run = RunArtifacts::begin(folder.path()).unwrap();
        let mut session = Session::new("current-session", "model");
        let run_id = uuid::Uuid::new_v4().to_string();
        session.agent_runtime_state = Some(AgentRuntimeState::new(session.id.clone()));
        let prompt = Message::user("current prompt");
        run.first_message_id = Some(prompt.id.clone());
        session.add_message(prompt);
        let id = uuid::Uuid::new_v4();
        let receipt = LlmRequestDiagnostic::from_stream_timeout(StreamTimeoutDiagnostic {
            schema_version: 1,
            kind: "stream_timeout".into(),
            diagnostic_id: id,
            error_id: id,
            observed_at: Utc::now(),
            provider: None,
            model: None,
            session_hash: llm_diagnostic_session_hash(&session.id),
            run_id: None,
            phase: "transport_idle".into(),
            deadline_ms: 30000,
            last_transport_ms_ago: 30001,
            last_semantic_ms_ago: None,
            semantic_output_started: false,
            retry_safe: true,
            last_http_status: None,
            retry_delay_ms: None,
        })
        .unwrap();
        let error = receipt.error_message();
        assert!(session.record_llm_request_diagnostic(receipt));
        session.set_last_run_error(error.clone());
        run.started(Some(run_id));
        assert!(run.failure(Some(&session), &error).diagnostic.is_none());
        run.report.session_id = Some(session.id.clone());
        assert!(run
            .failure(Some(&session), "different")
            .diagnostic
            .is_none());
        let failure = run.failure(Some(&session), &error);
        assert_eq!(failure.kind, "stream_timeout");
        assert_eq!(failure.diagnostic.unwrap().diagnostic_id(), id);
        run.previous_diagnostic = Some(id);
        assert!(run.failure(Some(&session), &error).diagnostic.is_none());
        run.previous_diagnostic = None;
        session.agent_runtime_state.as_mut().unwrap().run_id = "next-run".into();
        assert!(run.failure(Some(&session), &error).diagnostic.is_none());
    }

    #[test]
    fn staged_reasoning_records_activity_before_any_visible_text() {
        let folder = tempfile::tempdir().unwrap();
        let mut run = RunArtifacts::begin(folder.path()).unwrap();
        run.started(Some("staged".into()));
        run.observe(&AgentEvent::ReasoningToken {
            content: String::new(),
        });
        let report: Value =
            serde_json::from_slice(&fs::read(folder.path().join(RUN_FILE)).unwrap()).unwrap();
        assert_eq!(report["first_model_activity"]["kind"], "reasoning");
        let mut progress = crate::headless::ReasoningProgress::default();
        progress.observe("");
        assert!(progress.last_update.is_none());
        assert_eq!(progress.chars, 0);
        progress.observe("abc");
        assert!(progress.last_update.is_some());
        assert_eq!(progress.chars, 3);
    }

    #[test]
    fn first_activity_is_checkpointed_once_and_retains_no_payload() {
        let folder = tempfile::tempdir().unwrap();
        let mut run = RunArtifacts::begin(folder.path()).unwrap();
        run.started(Some("current".into()));
        run.observe(&AgentEvent::Token {
            content: String::new(),
        });
        run.observe(&AgentEvent::UpstreamConnectionRetry {
            run_id: Some("older".into()),
            waiting: true,
            retry_at: None,
        });
        assert!(run.report.first_model_activity.is_none());
        run.observe(&AgentEvent::ReasoningToken {
            content: "private reasoning".into(),
        });
        run.observe(&AgentEvent::Token {
            content: "private token".into(),
        });
        let raw = fs::read_to_string(folder.path().join(RUN_FILE)).unwrap();
        assert!(!raw.contains("private"));
        let report: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(report["run_id"], "current");
        assert_eq!(report["first_model_activity"]["kind"], "reasoning");
        assert!(report["first_model_activity"]["observed_at"].is_string());
    }

    #[test]
    fn only_errors_and_timeouts_keep_failure_details() {
        for (status, label, expected) in [
            (RunStatus::Finished, "finished", None),
            (RunStatus::Paused, "paused", None),
            (RunStatus::Cancelled, "cancelled", None),
            (RunStatus::TimedOut, "timed_out", Some("run_timeout")),
            (RunStatus::Error, "error", Some("http_rejection")),
        ] {
            let folder = tempfile::tempdir().unwrap();
            let mut run = RunArtifacts::begin(folder.path()).unwrap();
            run.enter(RunStage::Execute);
            run.rejected(409);
            run.finish(None, status, None, Some("private error"))
                .unwrap();
            let raw = fs::read_to_string(folder.path().join(RUN_FILE)).unwrap();
            assert!(!raw.contains("private"));
            let report: Value = serde_json::from_str(&raw).unwrap();
            assert_eq!(report["status"], label);
            assert_eq!(report["failure"]["kind"].as_str(), expected);
            if label == "error" {
                assert_eq!(report["failure"]["http_status"], 409);
            } else {
                assert!(report["failure"]["http_status"].is_null());
            }
        }
    }

    #[test]
    fn trajectory_preserves_tool_result_identity_and_message_order() {
        let mut result = Message::user("wrote answer");
        result.role = Role::Tool;
        result.tool_call_id = Some("write-1".into());
        result.tool_success = Some(true);
        let messages = [
            Message::user("write a file"),
            Message::assistant(
                "",
                Some(vec![ToolCall {
                    id: "write-1".into(),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: "Write".into(),
                        arguments: r#"{"path":"answer.txt"}"#.into(),
                    },
                }]),
            ),
            result,
            Message::assistant("done", None),
        ];
        let steps = trajectory_steps(&messages);

        assert_eq!(steps.len(), 3);
        assert_eq!(steps[0]["source"], "user");
        assert_eq!(steps[1]["tool_calls"][0]["arguments"]["path"], "answer.txt");
        assert_eq!(
            steps[1]["observation"]["results"][0]["source_call_id"],
            "write-1"
        );
        assert_eq!(
            steps[1]["observation"]["results"][0]["content"],
            "wrote answer"
        );
        assert_eq!(steps[2]["step_id"], 3);
    }

    #[test]
    fn artifact_directory_refuses_to_overwrite_an_existing_run() {
        let folder = tempfile::tempdir().unwrap();
        let run = RunArtifacts::begin(folder.path()).unwrap();
        let saved = fs::read(folder.path().join(RUN_FILE)).unwrap();

        assert!(matches!(
            RunArtifacts::begin(folder.path()),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists
        ));
        assert_eq!(fs::read(folder.path().join(RUN_FILE)).unwrap(), saved);
        run.finish(None, RunStatus::Error, None, None).unwrap();
    }
}
