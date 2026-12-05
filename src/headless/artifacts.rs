use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use bamboo_agent_core::{Message, Role, Session, TokenUsage};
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

#[derive(Serialize)]
struct RunReport {
    schema_version: u8,
    bamboo_version: &'static str,
    invocation_id: String,
    session_id: Option<String>,
    run_id: Option<String>,
    status: RunStatus,
    started_at: DateTime<Utc>,
    finished_at: Option<DateTime<Utc>>,
    settings: Option<Value>,
    usage: Option<TokenUsage>,
}

pub(super) struct RunArtifacts {
    directory: PathBuf,
    report: RunReport,
    first_message_id: Option<String>,
    configured_permission_mode: Option<PermissionMode>,
}

impl RunArtifacts {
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
                started_at: Utc::now(),
                finished_at: None,
                settings: None,
                usage: None,
            },
            first_message_id: None,
            configured_permission_mode: None,
        };
        write_json(&artifacts.directory, RUN_FILE, &artifacts.report, false)?;
        Ok(artifacts)
    }

    pub(super) fn admit_prompt(
        &mut self,
        session: &Session,
        message_id: String,
        args: &HeadlessArgs,
        config: &Config,
        configured_permission_mode: Option<PermissionMode>,
    ) -> io::Result<()> {
        self.report.session_id = Some(session.id.clone());
        self.first_message_id = Some(message_id);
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
        self.update_session_settings(session);
        self.write_trajectory(session, false)?;
        write_json(&self.directory, RUN_FILE, &self.report, true)
    }

    pub(super) fn set_run_id(&mut self, run_id: String) {
        self.report.run_id = Some(run_id);
    }

    pub(super) fn finish(
        mut self,
        session: Option<&Session>,
        status: RunStatus,
        usage: Option<TokenUsage>,
    ) -> io::Result<()> {
        self.report.status = status;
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
        run.finish(None, RunStatus::Error, None).unwrap();
    }
}
