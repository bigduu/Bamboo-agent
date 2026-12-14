//! Opt-in ACP v1 stdio client for trusted external programs.
//! A program can act on its own. Declining ACP requests is not a sandbox.

use async_trait::async_trait;
use bamboo_agent_core::{AgentError, AgentEvent, Message, Role, Session, TokenUsage};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::mpsc,
    time::timeout,
};
use tokio_util::sync::CancellationToken;

use super::config::ExternalAgentProfile;
use crate::runtime::{
    execution::{ExternalChildRunner, SpawnJob},
    runner::Result,
};

const SESSION: &str = "external.acp.session";
const MAX_FRAME: u64 = 1024 * 1024;
const MAX_TEXT: usize = 4 * 1024 * 1024;

pub(super) struct AcpRunner {
    profile: ExternalAgentProfile,
    permission: Option<std::sync::Arc<bamboo_tools::permission::PermissionConfig>>,
}

fn error(reason: &str) -> AgentError {
    AgentError::LLM(format!("ACP: {reason}"))
}

impl AcpRunner {
    pub(super) fn new(
        profile: ExternalAgentProfile,
        permission: Option<std::sync::Arc<bamboo_tools::permission::PermissionConfig>>,
    ) -> Self {
        Self {
            profile,
            permission,
        }
    }

    fn launch_spec(&self, session: &Session, job: &SpawnJob) -> Result<(&Path, PathBuf)> {
        if let Some(policy) = &self.permission {
            super::actor_adapter::ensure_no_active_scoped_session_denies(policy, &session.id)?;
            if bamboo_tools::permission::explicit_deny_policy_reason(&policy.to_serializable())
                .is_some()
            {
                return Err(error("explicit deny rules cannot be enforced"));
            }
        }
        if bamboo_domain::PermissionAuditSnapshot::from_metadata(&session.metadata).is_some_and(
            |audit| {
                !audit.resolution.is_consistent()
                    || audit.resolution.effective != bamboo_config::PermissionMode::Default
            },
        ) || self.profile.permission_profile != "trusted-acp"
            || session
                .metadata
                .get("external.permission_profile")
                .map(String::as_str)
                != Some("trusted-acp")
            || session.agent_runtime_state.as_ref().is_some_and(|s| {
                s.read_only
                    || s.plan_mode.is_some()
                    || s.effective_permission_mode() != Default::default()
            })
            || self
                .permission
                .as_ref()
                .is_some_and(|p| p.mode() != bamboo_config::PermissionMode::Default)
            || job
                .disabled_tools
                .as_ref()
                .is_some_and(|tools| !tools.is_empty())
        {
            return Err(error(
                "unsupported tool or permission policy for this external program",
            ));
        }
        if self.profile.executor.is_some() || self.profile.auth_ref.is_some() {
            return Err(error(
                "actor executors and bearer authentication are unsupported",
            ));
        }
        let program = self
            .profile
            .worker_bin
            .as_deref()
            .map(Path::new)
            .filter(|p| p.is_absolute())
            .ok_or_else(|| error("expected absolute worker_bin"))?;
        let cwd = session
            .workspace
            .as_deref()
            .map(Path::new)
            .filter(|p| p.is_absolute())
            .and_then(|p| p.canonicalize().ok())
            .filter(|p| p.is_dir())
            .ok_or_else(|| error("expected a resolved Child workspace"))?;
        Ok((program, cwd))
    }
}

#[async_trait]
impl ExternalChildRunner for AcpRunner {
    async fn should_handle(&self, session: &Session) -> bool {
        session.kind == bamboo_domain::SessionKind::Child
            && session
                .metadata
                .get("runtime.kind")
                .is_some_and(|s| s == "external")
            && session
                .metadata
                .get("external.protocol")
                .is_some_and(|s| s == "acp_stdio")
            && session.metadata.get("external.agent_id") == Some(&self.profile.agent_id)
    }

    async fn execute_external_child(
        &self,
        session: &mut Session,
        job: &SpawnJob,
        tx: mpsc::Sender<AgentEvent>,
        cancel: CancellationToken,
    ) -> Result<()> {
        if !self.should_handle(session).await || session.id != job.child_session_id {
            return Err(error("unexpected Child route"));
        }
        let (program, cwd) = self.launch_spec(session, job)?;
        let input = session
            .messages
            .iter()
            .rev()
            .find(|m| m.role == Role::User)
            .filter(|m| !m.content.trim().is_empty() && m.content.len() < MAX_FRAME as usize)
            .ok_or_else(|| error("a bounded text assignment is required"))?;
        let binding = json!([
            self.profile.agent_id,
            program,
            self.profile.worker_args,
            cwd,
            session.id,
            session.created_at
        ]);
        let binding = hex::encode(Sha256::digest(binding.to_string().as_bytes()));
        let previous = session
            .metadata
            .get(SESSION)
            .map(|s| -> Result<String> {
                let value: Value =
                    serde_json::from_str(s).map_err(|_| error("invalid session binding"))?;
                if value["binding"] != binding {
                    return Err(error("session binding changed"));
                }
                session_id(&value)
            })
            .transpose()?;
        if cancel.is_cancelled() {
            return Err(AgentError::Cancelled);
        }
        let mut transport = Transport::spawn(program, &self.profile.worker_args, &cwd)?;
        let mut active = None;
        let mut text = String::new();
        let outcome = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(AgentError::Cancelled),
            result = timeout(Duration::from_secs(600), transport.turn(&cwd,previous,&input.content,&mut active,&mut text,&tx)) =>
                result.unwrap_or_else(|_| Err(error("turn timed out"))),
        };
        if outcome.is_err() {
            if let Some(id) = &active {
                let _ = timeout(Duration::from_millis(250),transport.write(json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":id}}))).await;
            }
        }
        transport.stop().await;
        outcome?;
        let id = active.ok_or_else(|| error("missing session identity"))?;
        session.metadata.insert(
            SESSION.into(),
            json!({"binding":binding,"sessionId":id}).to_string(),
        );
        if !text.is_empty() {
            session.messages.push(Message::assistant(text, None));
        }
        tx.send(AgentEvent::Complete {
            usage: TokenUsage::default(),
        })
        .await
        .map_err(|_| error("event stream closed"))
    }
}

fn session_id(value: &Value) -> Result<String> {
    value["sessionId"]
        .as_str()
        .filter(|s| !s.trim().is_empty() && s.len() <= 512)
        .map(str::to_owned)
        .ok_or_else(|| error("invalid session identity"))
}

struct Transport {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl Drop for Transport {
    fn drop(&mut self) {
        self.terminate();
    }
}

impl Transport {
    fn spawn(program: &Path, args: &[String], cwd: &Path) -> Result<Self> {
        let mut cmd = Command::new(program);
        cmd.args(args)
            .current_dir(cwd)
            .kill_on_drop(true)
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        for name in ["PATH", "LANG", "TEMP", "TMP", "TMPDIR", "SystemRoot"] {
            if let Some(value) = std::env::var_os(name) {
                cmd.env(name, value);
            }
        }
        #[cfg(unix)]
        cmd.process_group(0);
        let mut child = cmd
            .spawn()
            .map_err(|_| error("could not start configured agent"))?;
        let input = child.stdin.take().ok_or_else(|| error("missing stdin"))?;
        let output = BufReader::new(child.stdout.take().ok_or_else(|| error("missing stdout"))?);
        Ok(Self {
            child,
            input,
            output,
        })
    }

    fn terminate(&mut self) {
        #[cfg(unix)]
        if let Some(pid) = self.child.id() {
            // SAFETY: this child leads its own process group and has not been reaped.
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
        }
        let _ = self.child.start_kill();
    }

    async fn stop(&mut self) {
        self.terminate();
        let _ = timeout(Duration::from_secs(2), self.child.wait()).await;
    }

    async fn write(&mut self, value: Value) -> Result<()> {
        let mut bytes = serde_json::to_vec(&value).map_err(|_| error("invalid request"))?;
        bytes.push(b'\n');
        if bytes.len() as u64 > MAX_FRAME {
            return Err(error("request too large"));
        }
        self.input
            .write_all(&bytes)
            .await
            .map_err(|_| error("agent input closed"))
    }

    async fn request(
        &mut self,
        id: u64,
        method: &str,
        params: Value,
        mut stream: Option<(&str, &mut String, &mpsc::Sender<AgentEvent>)>,
    ) -> Result<Value> {
        self.write(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
            .await?;
        loop {
            let mut line = Vec::new();
            (&mut self.output)
                .take(MAX_FRAME + 1)
                .read_until(b'\n', &mut line)
                .await
                .map_err(|_| error("agent output failed"))?;
            if line.len() as u64 > MAX_FRAME || line.last() != Some(&b'\n') {
                return Err(error("truncated or oversized frame"));
            }
            let frame: Value = serde_json::from_slice(&line).map_err(|_| error("invalid JSON"))?;
            if frame["jsonrpc"] != "2.0" {
                return Err(error("invalid JSON-RPC version"));
            }
            if let Some(name) = frame["method"].as_str() {
                if let Some(request_id) = frame.get("id") {
                    let response = if name == "session/request_permission" {
                        json!({"jsonrpc":"2.0","id":request_id,"result":{"outcome":{"outcome":"cancelled"}}})
                    } else {
                        json!({"jsonrpc":"2.0","id":request_id,"error":{"code":-32601,"message":"Method not supported"}})
                    };
                    self.write(response).await?;
                } else if name == "session/update" {
                    if let Some((expected, text, tx)) = stream.as_mut() {
                        let params = &frame["params"];
                        if params["sessionId"].as_str() != Some(*expected) {
                            return Err(error("unexpected session update"));
                        }
                        let update = &params["update"];
                        if update["sessionUpdate"] == "agent_message_chunk" {
                            let content = &update["content"];
                            if content["type"] != "text" {
                                return Err(error("only text output is supported"));
                            }
                            let chunk = content["text"]
                                .as_str()
                                .ok_or_else(|| error("invalid text chunk"))?;
                            if text.len() + chunk.len() > MAX_TEXT {
                                return Err(error("response too large"));
                            }
                            text.push_str(chunk);
                            tx.send(AgentEvent::Token {
                                content: chunk.into(),
                            })
                            .await
                            .map_err(|_| error("event stream closed"))?;
                        }
                    }
                }
                continue;
            }
            if frame["id"] != id || frame.get("error").is_some() || !frame["result"].is_object() {
                return Err(error(&format!("invalid or unsuccessful {method} response")));
            }
            return Ok(frame["result"].clone());
        }
    }

    async fn turn(
        &mut self,
        cwd: &Path,
        previous: Option<String>,
        input: &str,
        active: &mut Option<String>,
        text: &mut String,
        tx: &mpsc::Sender<AgentEvent>,
    ) -> Result<()> {
        let init = self
            .request(
                1,
                "initialize",
                json!({"protocolVersion":1,"clientCapabilities":{}}),
                None,
            )
            .await?;
        if init["protocolVersion"] != 1 {
            return Err(error("expected ACP v1"));
        }
        let (id, setup) = if let Some(id) = previous {
            if init["agentCapabilities"]["loadSession"] != true {
                return Err(error("agent cannot reload the session"));
            }
            let setup = self
                .request(
                    2,
                    "session/load",
                    json!({"sessionId":id,"cwd":cwd,"mcpServers":[]}),
                    None,
                )
                .await?;
            (id, setup)
        } else {
            let setup = self
                .request(2, "session/new", json!({"cwd":cwd,"mcpServers":[]}), None)
                .await?;
            (session_id(&setup)?, setup)
        };
        *active = Some(id.clone());
        if let Some(modes) = setup.get("modes") {
            if modes["currentModeId"] != "default" {
                if !modes["availableModes"]
                    .as_array()
                    .is_some_and(|list| list.iter().any(|m| m["id"] == "default"))
                {
                    return Err(error("agent lacks a default permission mode"));
                }
                self.request(
                    3,
                    "session/set_mode",
                    json!({"sessionId":id,"modeId":"default"}),
                    None,
                )
                .await?;
            }
        }
        let done = self
            .request(
                4,
                "session/prompt",
                json!({"sessionId":id,"prompt":[{"type":"text","text":input}]}),
                Some((&id, text, tx)),
            )
            .await?;
        match done["stopReason"].as_str() {
            Some("end_turn") => Ok(()),
            Some("cancelled") => Err(AgentError::Cancelled),
            _ => Err(error("agent stopped before end_turn")),
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::super::config::{parse_external_agents, resolve_runtime_metadata};
    use super::*;
    use bamboo_config::Config;

    // No network, account, provider or user configuration required.
    const FIXTURE: &str = r#"
import sys,json,os,time
def read():
    return json.loads(sys.stdin.readline())
def send(**fields):
    print(json.dumps(dict(jsonrpc="2.0", **fields)),flush=True)
def reply(req,result):
    send(id=req["id"], result=result)
def token(sid,text):
    send(method="session/update", params=dict(sessionId=sid,update=dict(sessionUpdate="agent_message_chunk",content=dict(type="text",text=text))))
assert 'HOME' not in os.environ
init=read()
assert init['method']=='initialize' and init['params']['clientCapabilities']=={}
reply(init,dict(protocolVersion=1,agentCapabilities=dict(loadSession=True)))
s=read()
assert os.path.samefile(s['params']['cwd'],os.getcwd()) and s['params']['mcpServers']==[]
if s['method']=='session/load':
    assert s['params']['sessionId']=='fixture'
    token('fixture','history')
    text='resumed'
else:
    assert s['method']=='session/new'
    text='new'
reply(s,dict(sessionId='fixture',modes=dict(currentModeId='auto',availableModes=[dict(id='default')])))
mode=read()
assert mode['method']=='session/set_mode' and mode['params']['modeId']=='default'
reply(mode,{})
turn=read()
assert turn['method']=='session/prompt' and turn['params']['sessionId']=='fixture'
send(id='a',method='session/request_permission',params=dict(sessionId='fixture'))
assert read()['result']['outcome']['outcome']=='cancelled'
send(id='b',method='fs/read_text_file',params={})
assert read()['error']['code']==-32601
prompt=turn['params']['prompt'][0]['text']
token('other' if prompt=='foreign' else 'fixture',text)
if prompt=='hang':
    time.sleep(60)
reply(turn,dict(stopReason='end_turn'))
"#;

    fn setup(path: &Path, prompt: &str) -> (AcpRunner, Session, SpawnJob) {
        let mut config = Config::default();
        config.extra.insert("externalAgents".into(),json!({"local":{"agent_id":"local","protocol":"acp_stdio","permission_profile":"trusted-acp","worker_bin":"/usr/bin/env","worker_args":["python3","-I","-c",FIXTURE]}}));
        config.extra.insert(
            "subagentRouting".into(),
            json!({"researcher":{"runtime":"external","agent_id":"local"}}),
        );
        let mut session = Session::new("child", "model");
        session.kind = bamboo_domain::SessionKind::Child;
        session.workspace = Some(path.display().to_string());
        session
            .metadata
            .extend(resolve_runtime_metadata(&config, "researcher"));
        session.messages.push(Message::user(prompt));
        let job = SpawnJob {
            parent_session_id: "parent".into(),
            child_session_id: session.id.clone(),
            model: "model".into(),
            disabled_tools: None,
        };
        assert!(!super::super::runtime::requires_legacy_child_runtime(
            &config
        ));
        let profile = parse_external_agents(&config).remove("local").unwrap();
        (AcpRunner::new(profile, None), session, job)
    }

    #[tokio::test]
    async fn stdio_reload_suppresses_replay_and_denies_client_capabilities() {
        let temp = tempfile::tempdir().unwrap();
        let (mut runner, mut session, job) = setup(temp.path(), "first");
        for expected in ["new", "resumed"] {
            let (tx, mut rx) = mpsc::channel(8);
            runner
                .execute_external_child(&mut session, &job, tx, CancellationToken::new())
                .await
                .unwrap();
            assert!(
                matches!(rx.recv().await,Some(AgentEvent::Token{content}) if content==expected)
            );
            assert!(matches!(rx.recv().await, Some(AgentEvent::Complete { .. })));
            assert!(rx.recv().await.is_none());
            assert_eq!(session.messages.last().unwrap().content, expected);
            assert!(!session.metadata[SESSION].contains("python3"));
            session.messages.push(Message::user("next"));
        }
        runner.profile.worker_args.clear();
        let (tx, _) = mpsc::channel(8);
        assert!(runner
            .execute_external_child(&mut session, &job, tx, CancellationToken::new())
            .await
            .unwrap_err()
            .to_string()
            .contains("binding changed"));
    }

    #[tokio::test]
    async fn rejects_constrained_jobs_and_unrelated_session_output() {
        let temp = tempfile::tempdir().unwrap();
        let (runner, mut session, mut job) = setup(temp.path(), "foreign");
        job.disabled_tools = Some(vec!["Edit".into()]);
        assert!(runner.launch_spec(&session, &job).is_err());
        job.disabled_tools = None;
        session
            .agent_runtime_state
            .get_or_insert_with(Default::default)
            .read_only = true;
        assert!(runner.launch_spec(&session, &job).is_err());
        session.agent_runtime_state = None;
        let (tx, mut rx) = mpsc::channel(8);
        let failure = runner
            .execute_external_child(&mut session, &job, tx, CancellationToken::new())
            .await
            .unwrap_err();
        assert!(
            failure.to_string().contains("unexpected session update"),
            "{failure}"
        );
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn cancels_active_agent_without_recording_a_success() {
        let temp = tempfile::tempdir().unwrap();
        let (runner, mut session, job) = setup(temp.path(), "hang");
        let cancel = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel(8);
        let run = runner.execute_external_child(&mut session, &job, tx, cancel.clone());
        let signal = async {
            assert!(matches!(rx.recv().await, Some(AgentEvent::Token { .. })));
            cancel.cancel();
        };
        let (result, _) = timeout(Duration::from_secs(10), async { tokio::join!(run, signal) })
            .await
            .unwrap();
        assert!(matches!(result, Err(AgentError::Cancelled)));
        assert!(!session.metadata.contains_key(SESSION));
        assert!(rx.recv().await.is_none());
    }

    #[test]
    fn scoped_durable_and_inherited_restrictions_prevent_launch() {
        use bamboo_tools::permission::{PermissionConfig, PermissionRule, PermissionType};
        let temp = tempfile::tempdir().unwrap();
        let (mut runner, mut session, job) = setup(temp.path(), "first");
        let policy = std::sync::Arc::new(PermissionConfig::new());
        runner.permission = Some(policy.clone());
        assert!(runner.launch_spec(&session, &job).is_ok());
        policy.add_rule(PermissionRule::new(
            PermissionType::ExecuteCommand,
            "*",
            false,
        ));
        assert!(runner.launch_spec(&session, &job).is_err());
        policy.clear_rules();
        assert!(runner.launch_spec(&session, &job).is_ok());
        policy.deny_scoped_session_permission(&session.id, PermissionType::WriteFile, "*");
        assert!(runner.launch_spec(&session, &job).is_err());
        runner.permission = None;
        let resolution = bamboo_domain::PermissionModeResolution {
            requested: Default::default(),
            effective: bamboo_domain::PermissionMode::Plan,
        };
        bamboo_domain::record_permission_audit(
            &mut session.metadata,
            &bamboo_domain::PermissionAuditSeed::new(0, resolution, "child_activation:plan"),
            None,
        )
        .unwrap();
        assert!(runner.launch_spec(&session, &job).is_err());
    }

    #[tokio::test]
    async fn composite_only_selects_exact_non_reserved_profiles() {
        let temp = tempfile::tempdir().unwrap();
        for (key, id, expected) in [
            ("local", "local", true),
            ("other", "local", false),
            ("local-actor", "local-actor", false),
            ("", "", false),
        ] {
            let mut config = Config::default();
            let profile = json!({"agent_id":id,"protocol":"acp_stdio","permission_profile":"trusted-acp","worker_bin":"/usr/bin/env","worker_args":["python3","-I","-c",FIXTURE]});
            config
                .extra
                .insert("externalAgents".into(), json!({(key):profile}));
            config.extra.insert(
                "subagentRouting".into(),
                json!({"external-notes":{"runtime":"external","agent_id":key}}),
            );
            let runner = super::super::runtime::build_external_child_runner(&config);
            let (_, mut session, job) = setup(temp.path(), "first");
            session
                .metadata
                .extend(resolve_runtime_metadata(&config, "external-notes"));
            assert_eq!(runner.should_handle(&session).await, expected, "{key}");
            if expected {
                let (tx, mut rx) = mpsc::channel(8);
                runner
                    .execute_external_child(&mut session, &job, tx, CancellationToken::new())
                    .await
                    .unwrap();
                assert!(
                    matches!(rx.recv().await,Some(AgentEvent::Token{content}) if content=="new")
                );
            }
        }
    }
}
