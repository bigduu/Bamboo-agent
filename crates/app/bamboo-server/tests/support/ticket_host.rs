use async_trait::async_trait;
use bamboo_agent_core::tools::{FunctionCall, ToolCall, ToolSchema};
use bamboo_domain::{Message, Role, WorkspaceBinding};
use bamboo_engine::execution::AgentStatus;
use bamboo_llm::{Config, LLMChunk, LLMError, LLMProvider, LLMStream, ProviderRegistry};
use bamboo_server::app_state::ticket_application::{ReadyWorkGrant, ReadyWorkPolicy};
use bamboo_server::AppState;
use bamboo_tickets::{
    Contract, ExecutionWorkspace, Operation, Principal, ProjectContextSnapshot, Snapshot,
    TicketKind, WorkState,
};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

const MODEL: &str = "patrol-ready-controlled-model";
const OBJECTIVE: &str = "Produce the bounded Patrol/Ready assembly result.";
const TASK_CALL: &str = "patrol-ready-completed-plan";
const WAIT: Duration = Duration::from_secs(20);
const MAX_ROUNDS: u32 = 4;

enum Reply {
    Task,
    Complete,
}

pub(super) struct Gate {
    messages: Vec<Message>,
    tools: Vec<ToolSchema>,
    reply: oneshot::Sender<Reply>,
}

impl Gate {
    pub(super) fn finish_task(self) {
        assert!(self.messages.iter().any(|m| m.content.contains(OBJECTIVE)));
        assert!(self.tools.iter().any(|t| t.function.name == "Task"));
        assert!(self.reply.send(Reply::Task).is_ok());
    }

    pub(super) fn finish_result(self) {
        assert!(self.messages.iter().any(|m| {
            m.role == Role::Tool
                && m.tool_call_id.as_deref() == Some(TASK_CALL)
                && m.tool_success == Some(true)
        }));
        assert!(self.reply.send(Reply::Complete).is_ok());
    }
}

struct ControlledProvider {
    requests: mpsc::UnboundedSender<Gate>,
    calls: AtomicUsize,
}

#[async_trait]
impl LLMProvider for ControlledProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        model: &str,
    ) -> Result<LLMStream, LLMError> {
        assert_eq!(model, MODEL);
        self.calls.fetch_add(1, Ordering::SeqCst);
        let (reply, receive) = oneshot::channel();
        self.requests
            .send(Gate {
                messages: messages.to_vec(),
                tools: tools.to_vec(),
                reply,
            })
            .map_err(|_| LLMError::Api("assembly observer closed".into()))?;
        let chunk = match receive
            .await
            .map_err(|_| LLMError::Api("assembly gate closed".into()))?
        {
            Reply::Task => LLMChunk::ToolCalls(vec![ToolCall {
                id: TASK_CALL.into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "Task".into(),
                    arguments: json!({"tasks":[{
                        "id":"assembly-result", "content":"Produce the bounded result",
                        "status":"completed"
                    }]})
                    .to_string(),
                },
            }]),
            Reply::Complete => LLMChunk::Token("Bounded result for human review.".into()),
        };
        Ok(Box::pin(futures::stream::iter([
            Ok(chunk),
            Ok(LLMChunk::Done),
        ])))
    }
}

fn git(path: &Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .arg("-C")
        .arg(path)
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().into()
}

fn workspace(root: &Path) -> ExecutionWorkspace {
    let repo = root.join("repo");
    let tree = root.join("worktree");
    std::fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-b", "fixture"]);
    std::fs::write(repo.join("result.txt"), "fixture\n").unwrap();
    git(&repo, &["add", "result.txt"]);
    git(
        &repo,
        &[
            "-c",
            "user.name=Assembly Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "-m",
            "fixture",
        ],
    );
    let base_commit = git(&repo, &["rev-parse", "HEAD"]);
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-b",
            "assembly-work",
            tree.to_str().unwrap(),
            &base_commit,
        ],
    );
    let worktree = tree.canonicalize().unwrap().to_string_lossy().into_owned();
    ExecutionWorkspace {
        repo: repo.canonicalize().unwrap().to_string_lossy().into_owned(),
        base_commit,
        branch: "assembly-work".into(),
        write_roots: vec![worktree.clone()],
        claims: BTreeSet::from([format!("worktree:{worktree}")]),
        worktree,
    }
}

async fn open(
    root: &Path,
    config: Config,
    provider: Arc<ControlledProvider>,
) -> Result<AppState, bamboo_server::AppError> {
    let state = AppState::new_with_provider_and_memory_store(
        root.to_path_buf(),
        config,
        provider.clone(),
        bamboo_memory::memory_store::MemoryStore::new(root.join("jiandu")),
    )
    .await?;
    state.provider_registry.replace_with(ProviderRegistry::new(
        HashMap::from([("openai".into(), provider as Arc<dyn LLMProvider>)]),
        "openai".into(),
    ));
    let config = state.config.read().await;
    assert!(config.subagents().broker.is_none());
    assert!(config.cluster_fabric.nodes.is_empty());
    drop(config);
    Ok(state)
}

pub(super) struct Host {
    state: AppState,
    provider: Arc<ControlledProvider>,
    requests: mpsc::UnboundedReceiver<Gate>,
}

impl Host {
    pub(super) fn state(&self) -> &AppState {
        &self.state
    }

    pub(super) fn snapshot(&self) -> Snapshot {
        self.state.tickets.service().unwrap().published().unwrap().1
    }

    pub(super) fn calls(&self) -> usize {
        self.provider.calls.load(Ordering::SeqCst)
    }

    pub(super) fn policy(
        project: bamboo_domain::ProjectId,
        grant: ReadyWorkGrant,
    ) -> ReadyWorkPolicy {
        ReadyWorkPolicy {
            project_id: project,
            grants: vec![grant],
            capacity: 1,
            max_rounds: MAX_ROUNDS,
            lifetime: Duration::from_secs(60),
        }
    }

    pub(super) async fn new(root: &Path) -> Result<Self, bamboo_server::AppError> {
        let (send, requests) = mpsc::unbounded_channel();
        let provider = Arc::new(ControlledProvider {
            requests: send,
            calls: AtomicUsize::new(0),
        });
        let mut config: Config = serde_json::from_value(json!({
            "provider":"openai",
            "features":{"ticket_mutation":true,"ticket_dispatch":true},
            "providers":{"openai":{"api_key":"fixture","model":MODEL}},
            "run_budget":{"max_rounds":MAX_ROUNDS},
            "subagents":{"max_concurrent":2}
        }))
        .unwrap();
        config
            .memory_mut()
            .get_or_insert_with(Default::default)
            .auto_dream_enabled = false;
        let state = open(root, config, provider.clone()).await?;
        Ok(Self {
            state,
            provider,
            requests,
        })
    }

    pub(super) async fn seed_work(
        &self,
        root: &Path,
    ) -> (bamboo_domain::ProjectId, ReadyWorkGrant) {
        let state = &self.state;
        let workspace = workspace(root);
        let manifest = state
            .project_store
            .create("Patrol/Ready assembly", None)
            .unwrap();
        let manifest = state
            .project_store
            .bind_workspace(
                &manifest.id,
                manifest.revision,
                WorkspaceBinding {
                    path: workspace.repo.clone(),
                    label: None,
                    git_common_dir: None,
                },
            )
            .unwrap();
        let owner = Principal::User {
            user_id: "assembly-host-owner".into(),
        };
        let (service, authority) = state.tickets.authority(owner.clone()).await.unwrap();
        let create = service
            .prepare_command(
                &authority,
                "assembly-create",
                vec![
                    Operation::Create {
                        temp_id: "work".into(),
                        kind: TicketKind::Work,
                        parent: None,
                        contract: Contract {
                            title: "Patrol/Ready assembly".into(),
                            objective: OBJECTIVE.into(),
                            constraints: vec!["Use the controlled local provider".into()],
                            acceptance: vec!["Human checks the submitted result".into()],
                            user_acceptance_required: true,
                            allowed_tools: BTreeSet::from(["Task".into()]),
                        },
                        depends_on: BTreeSet::new(),
                    },
                    Operation::AssociateProject {
                        ticket_id: "work".into(),
                        project_id: manifest.id.clone(),
                    },
                ],
            )
            .unwrap();
        let work_id = state
            .tickets
            .update(owner.clone(), &create)
            .await
            .unwrap()
            .ids["work"]
            .clone();
        let snapshot = service.published().unwrap().1;
        let work = &snapshot.tickets[&work_id];
        let ready = service
            .prepare_command(
                &authority,
                "assembly-ready",
                vec![
                    Operation::SetProjectContext {
                        work_id: work_id.clone(),
                        context: ProjectContextSnapshot {
                            project_id: manifest.id.clone(),
                            project_revision: manifest.revision,
                            resource_revision: manifest.resource_revision,
                            workspace_binding: manifest
                                .workspace_bindings
                                .iter()
                                .find(|binding| binding.path == workspace.repo)
                                .unwrap()
                                .clone(),
                            contract_revision: work.contract_revision,
                            contract: work.contract.clone(),
                            sources: BTreeMap::from([("assembly-spec".into(), "v1".into())]),
                        },
                    },
                    Operation::Ready {
                        work_id: work_id.clone(),
                    },
                ],
            )
            .unwrap();
        state.tickets.update(owner, &ready).await.unwrap();
        let snapshot = service.published().unwrap().1;
        let grant = ReadyWorkGrant {
            work_id: work_id.clone(),
            contract_revision: snapshot.tickets[&work_id].contract_revision,
            context_hash: snapshot.project.work_contexts[&work_id].clone(),
            workspace,
        };
        (manifest.id, grant)
    }

    pub(super) async fn next_request(&mut self) -> Gate {
        tokio::time::timeout(WAIT, self.requests.recv())
            .await
            .expect("native Worker reaches controlled provider")
            .unwrap()
    }

    pub(super) async fn assert_quiet(&mut self, calls: usize) {
        assert!(
            tokio::time::timeout(Duration::from_millis(30), self.requests.recv())
                .await
                .is_err()
        );
        assert_eq!(self.provider.calls.load(Ordering::SeqCst), calls);
    }

    pub(super) async fn wait_submitted_and_stopped(&self, work_id: &str) -> Snapshot {
        tokio::time::timeout(WAIT, async {
            loop {
                let snapshot = self.snapshot();
                let work = &snapshot.tickets[work_id];
                assert_ne!(work.state, WorkState::Accepted);
                if let Some(submission) = work
                    .current_submission
                    .as_ref()
                    .and_then(|id| snapshot.submissions.get(id))
                {
                    let assignment = &snapshot.assignments[&submission.assignment_id];
                    let child_id = &submission.runtime.session_id;
                    let child = self
                        .state()
                        .storage
                        .load_session(child_id)
                        .await
                        .unwrap()
                        .unwrap();
                    let stopped = child
                        .metadata
                        .get("runtime.local_task.state")
                        .map(String::as_str)
                        == Some("stopped");
                    let runner_done = self
                        .state()
                        .agent_runners
                        .read()
                        .await
                        .get(child_id)
                        .is_none_or(|r| !matches!(r.status, AgentStatus::Running));
                    if work.state == WorkState::Submitted
                        && assignment.process_stopped
                        && stopped
                        && runner_done
                        && self
                            .state()
                            .session_activation_router
                            .current_run_id(child_id)
                            .await
                            .is_none()
                    {
                        return snapshot;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("canonical submission and physical/logical runtime stop")
    }

    pub(super) async fn shutdown_and_drop(self) {
        self.state.shutdown().await;
        drop(self);
    }
}
