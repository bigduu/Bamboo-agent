//! A native Child asks its real direct parent through the installed SubAgent
//! tool. The provider is controlled; the tools, request authority, Inbox,
//! coordinator, local runner and canonical writers are the assembled server.
use super::AppState;
use async_trait::async_trait;
use bamboo_agent_core::tools::{ToolCall, ToolSchema};
use bamboo_agent_core::{Message, Role, Session};
use bamboo_domain::{
    ActorActivationStatus, ActorDirectoryPort, ParentQuestion, ParentQuestionOutcome,
    ParentQuestionResolution, PendingQuestionSource, ProviderModelRef, SessionMessageEnvelope,
};
use bamboo_engine::execution::{AgentStatus, SpawnJob};
use bamboo_llm::{Config, LLMChunk, LLMError, LLMProvider, LLMStream, ProviderRegistry};
use serde_json::json;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot};

const PROVIDER: &str = "local-conversation-test";
const MODEL: &str = "local-conversation-model";
const CHILD_INPUT: &str = "Native child: ask the direct parent which output label to use.";
const QUESTION: &str = "Which output label should I use for this task?";
const ANSWER: &str = "Use the exact label bamboo-local-answer-1794.";
const CHILD_RESULT: &str = "Child completed with bamboo-local-answer-1794.";
const ROOT_RESULT: &str = "Parent answered its direct child's canonical question.";
const ASK_CALL: &str = "native-child-ask-parent";
const REPLY_CALL: &str = "native-root-reply-to-child";
const WAIT: Duration = Duration::from_secs(40);

#[derive(Debug)]
enum Reply {
    Tool(ToolCall),
    Complete(&'static str),
}

#[derive(Debug)]
struct Request {
    process_id: u32,
    messages: Vec<Message>,
    tools: Vec<ToolSchema>,
    reply: oneshot::Sender<Reply>,
}

impl Request {
    fn assert_deadline(&self, expected: bool) {
        let count = self
            .messages
            .iter()
            .filter(|message| message.content.starts_with("Host execution deadline\n"))
            .count();
        assert_eq!(
            count,
            usize::from(expected),
            "caller clock must stay on the Root"
        );
    }

    fn is_child(&self) -> bool {
        self.messages
            .iter()
            .any(|message| message.content == CHILD_INPUT)
    }

    fn subagent(self, call_id: &str, arguments: serde_json::Value) {
        assert!(
            self.tools
                .iter()
                .any(|tool| tool.function.name == "SubAgent"),
            "assembled execution must expose its real SubAgent tool"
        );
        self.reply
            .send(Reply::Tool(ToolCall::function(
                call_id,
                "SubAgent",
                arguments.to_string(),
            )))
            .expect("live provider request");
    }

    fn complete(self, text: &'static str) {
        self.reply
            .send(Reply::Complete(text))
            .expect("live provider request");
    }
}

struct ConversationProvider {
    requests: mpsc::UnboundedSender<Request>,
    loading: bamboo_domain::CapabilityLoadingMode,
}

#[async_trait]
impl LLMProvider for ConversationProvider {
    async fn capability_loading_mode(
        &self,
        _: &str,
        _: Option<&str>,
    ) -> bamboo_domain::CapabilityLoadingMode {
        self.loading
    }

    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _max_output_tokens: Option<u32>,
        model: &str,
    ) -> Result<LLMStream, LLMError> {
        assert_eq!(
            model, MODEL,
            "all reasoning stays on the injected local model"
        );
        let (reply, receive) = oneshot::channel();
        self.requests
            .send(Request {
                process_id: std::process::id(),
                messages: messages.to_vec(),
                tools: tools.to_vec(),
                reply,
            })
            .expect("test provider observer");
        let chunk = match receive.await.expect("test releases provider boundary") {
            Reply::Tool(call) => LLMChunk::ToolCalls(vec![call]),
            Reply::Complete(text) => LLMChunk::Token(text.into()),
        };
        Ok(Box::pin(futures::stream::iter([
            Ok(chunk),
            Ok(LLMChunk::Done),
        ])))
    }
}

async fn next_request(
    requests: &mut mpsc::UnboundedReceiver<Request>,
    state: &AppState,
    parent_id: &str,
    child_id: &str,
) -> Request {
    match tokio::time::timeout(WAIT, requests.recv()).await {
        Ok(Some(request)) => request,
        result => {
            let parent = state.storage.load_session(parent_id).await.unwrap();
            let child = state.storage.load_session(child_id).await.unwrap();
            panic!("real parent/child execution did not reach provider: {result:?}; parent={parent:?}; child={child:?}");
        }
    }
}

fn question_from_messages(messages: &[Message]) -> ParentQuestion {
    let questions = messages
        .iter()
        .filter_map(|message| {
            let value = message.metadata.as_ref()?.get("session_message")?.clone();
            let envelope: SessionMessageEnvelope = serde_json::from_value(value).ok()?;
            let question = ParentQuestion::from_envelope(&envelope)?;
            assert_eq!(message.id, question.id.as_str());
            Some(question)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        questions.len(),
        1,
        "Root must receive exactly one authentic ParentQuestion"
    );
    questions.into_iter().next().unwrap()
}

async fn wait_until_finished(
    state: &AppState,
    parent_id: &str,
    child_id: &str,
    requests: &mut mpsc::UnboundedReceiver<Request>,
) {
    let result =
        tokio::time::timeout(WAIT, async {
            let mut completion_resume_seen = false;
            loop {
                if let Ok(request) = requests.try_recv() {
                    assert!(
                        !request.is_child(),
                        "answered Child must not be launched again"
                    );
                    assert!(
                        !completion_resume_seen,
                        "one Child terminal fact must resume Root at most once"
                    );
                    assert!(request.messages.iter().any(|message| {
                    message.content.contains(CHILD_RESULT)
                        && message.metadata.as_ref()
                            .and_then(|metadata| metadata.get("runtime_kind"))
                            .and_then(serde_json::Value::as_str)
                            == Some("child_completion_resume")
                }), "additional Root reasoning must consume the real canonical Child completion");
                    completion_resume_seen = true;
                    // Root finalization may legitimately wait for the answered
                    // Child to finish. Drive only its proven completion wake.
                    request.complete(ROOT_RESULT);
                }
                let parent = state.storage.expect_session(parent_id).await;
                let child = state.storage.expect_session(child_id).await;
                let runners_done = {
                    let runners = state.agent_runners.read().await;
                    [parent_id, child_id].into_iter().all(|id| {
                        runners
                            .get(id)
                            .is_some_and(|runner| !matches!(runner.status, AgentStatus::Running))
                    })
                };
                if parent.last_run_status().as_deref() == Some("completed")
                    && child.last_run_status().as_deref() == Some("completed")
                    && runners_done
                    && state
                        .session_activation_router
                        .current_run_id(parent_id)
                        .await
                        .is_none()
                    && state
                        .session_activation_router
                        .current_run_id(child_id)
                        .await
                        .is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
    if result.is_err() {
        for id in [parent_id, child_id] {
            let session = state.storage.expect_session(id).await;
            eprintln!(
                "unfinished {id}: status={:?}, error={:?}, metadata={:?}, router={:?}, runner={:?}, actor={:?}, inbox={:?}, messages={:?}",
                session.last_run_status(), session.last_run_error(), session.metadata,
                state.session_activation_router.current_run_id(id).await,
                state.agent_runners.read().await.get(id).map(|runner| &runner.status),
                state.session_store.inspect_actor(id).await,
                state.session_inbox.inspect(id).await,
                session.messages.iter().filter(|message| message.role == Role::Tool || message.role == Role::Assistant).collect::<Vec<_>>()
            );
        }
        panic!("both real executions must finish their durable publication and router handoff");
    }
}

#[tokio::test]
async fn native_child_real_subagent_question_parent_reply_and_inbox_resume_without_broker() {
    let home = tempfile::tempdir().unwrap();
    let (send, mut requests) = mpsc::unbounded_channel();
    let provider = Arc::new(ConversationProvider {
        requests: send,
        loading: bamboo_domain::CapabilityLoadingMode::LegacyFullCatalog,
    });
    let mut config = Config::from_data_dir(Some(home.path().to_path_buf()));
    config.provider = PROVIDER.into();
    config.subagents_mut().max_concurrent = Some(2);
    let state = AppState::new_with_provider(home.path().to_path_buf(), config, provider.clone())
        .await
        .expect("real native AppState assembly");
    // The supported shared-registry reload seam preserves the registry Arc
    // already captured by the native runner and both real coordinators.
    state.provider_registry.replace_with(ProviderRegistry::new(
        HashMap::from([(PROVIDER.into(), provider as Arc<dyn LLMProvider>)]),
        PROVIDER.into(),
    ));
    assert!(state.cluster_runtime.lock().await.is_idle());
    assert!(state
        .process_registry
        .get_running_processes()
        .await
        .unwrap()
        .is_empty());

    let project = state
        .project_store
        .create("Native direct-parent conversation", None)
        .unwrap();
    let workspace = home.path().join("workspace");
    std::fs::create_dir_all(&workspace).unwrap();
    let workspace = std::fs::canonicalize(workspace).unwrap();
    let parent_id = format!("local-conversation-root-{}", uuid::Uuid::new_v4());
    let child_id = format!("{parent_id}-child");
    let deadline_binding = state
        .child_completion_coordinator
        .bind_headless_run_deadline(
            parent_id.clone(),
            bamboo_engine::config::RunDeadline::new(Duration::from_secs(120)),
        );
    let mut parent = Session::new(&parent_id, MODEL);
    parent.model_ref = Some(ProviderModelRef::new(PROVIDER, MODEL));
    parent.set_provider_name(PROVIDER);
    parent.set_project_id_meta(project.id.to_string());
    parent.workspace = Some(workspace.to_string_lossy().into());
    parent.set_workspace_path_meta(workspace.to_string_lossy());
    parent.title = "Native direct-parent conversation".into();
    parent.title_generated = true;
    parent.add_message(Message::system(
        "Answer your direct child's question using its exact request id.",
    ));
    parent.add_message(Message::user(
        "Coordinate the existing child and give its requested label.",
    ));
    state.storage.save_session(&parent).await.unwrap();
    let mut child = Session::new_child_of(&child_id, &parent, MODEL, "Native question child");
    child.model_ref = Some(ProviderModelRef::new(PROVIDER, MODEL));
    child.set_provider_name(PROVIDER);
    child.set_project_id_meta(project.id.to_string());
    child.workspace = parent.workspace.clone();
    child.set_workspace_path_meta(workspace.to_string_lossy());
    child.set_last_run_status("queued");
    child.add_message(Message::system(
        "Ask your direct parent one clarification through SubAgent, then finish using its answer.",
    ));
    child.add_message(Message::user(CHILD_INPUT));
    state.storage.save_session(&child).await.unwrap();

    state
        .spawn_scheduler
        .enqueue_announced(
            SpawnJob {
                parent_session_id: parent_id.clone(),
                child_session_id: child_id.clone(),
                model: MODEL.into(),
                disabled_tools: None,
            },
            Some("Native question child".into()),
        )
        .await
        .unwrap();
    let ask = next_request(&mut requests, &state, &parent_id, &child_id).await;
    assert_eq!(ask.process_id, std::process::id());
    assert!(ask.is_child());
    ask.assert_deadline(false);
    ask.subagent(ASK_CALL, json!({"intent":"ask_parent", "message":QUESTION}));

    // No forged request, answer, completion source or stop marker is inserted.
    // The installed outbox reconciler activates the Root using durable input
    // emitted by the actual Child tool and its canonical writer.
    let root_reply = next_request(&mut requests, &state, &parent_id, &child_id).await;
    assert_eq!(root_reply.process_id, std::process::id());
    assert!(
        !root_reply.is_child(),
        "Child continued instead of suspending for its parent; tool results: {:?}",
        root_reply
            .messages
            .iter()
            .filter(|message| message.role == Role::Tool)
            .collect::<Vec<_>>()
    );
    root_reply.assert_deadline(true);
    let question = question_from_messages(&root_reply.messages);
    assert_eq!(question.question, QUESTION);
    assert_eq!(question.tool_call_id, ASK_CALL);
    assert_eq!(question.tool_name, "SubAgent");
    assert_eq!(question.child.session_id, child_id);
    assert_eq!(question.child.created_at, child.created_at);
    assert_eq!(question.parent.session_id, parent_id);
    assert_eq!(question.parent.created_at, parent.created_at);
    let waiting = state.storage.expect_session(&child_id).await;
    let current_parent = state.storage.expect_session(&parent_id).await;
    assert_eq!(
        waiting.pending_question.as_ref().unwrap().source,
        PendingQuestionSource::DirectParent
    );
    assert_eq!(
        ParentQuestion::for_pending(&current_parent, &waiting),
        Some(question.clone())
    );
    assert_eq!(waiting.last_run_status().as_deref(), Some("suspended"));
    assert_eq!(
        waiting
            .metadata
            .get("runtime.local_task.state")
            .map(String::as_str),
        Some("stopped")
    );
    assert!(state
        .session_inbox
        .was_admitted(&parent_id, &question.id)
        .await
        .unwrap());
    // The canonical compact reply schema deliberately omits target and role:
    // reply_to already binds the exact Child, parent, birth and question.
    root_reply.subagent(
        REPLY_CALL,
        json!({"intent":"chat", "reply_to":question.id, "message":ANSWER}),
    );

    let mut child_resumed = false;
    let mut root_finished = false;
    for _ in 0..2 {
        let request = next_request(&mut requests, &state, &parent_id, &child_id).await;
        assert_eq!(request.process_id, std::process::id());
        request.assert_deadline(!request.is_child());
        if request.is_child() {
            assert!(
                !child_resumed,
                "answer must launch exactly one Child successor"
            );
            child_resumed = true;
            assert_eq!(
                request
                    .messages
                    .iter()
                    .filter(|message| {
                        message.role == Role::Tool
                            && message.tool_call_id.as_deref() == Some(ASK_CALL)
                            && message.content.contains(ANSWER)
                    })
                    .count(),
                1,
                "Child must reason over the one canonically answered tool result"
            );
            request.complete(CHILD_RESULT);
        } else {
            assert!(
                !root_finished,
                "Root reply needs only one follow-up provider round"
            );
            root_finished = true;
            let tool_result = request
                .messages
                .iter()
                .find(|message| {
                    message.role == Role::Tool
                        && message.tool_call_id.as_deref() == Some(REPLY_CALL)
                })
                .expect("real Root reply tool result");
            assert_ne!(
                tool_result.tool_success,
                Some(false),
                "{}",
                tool_result.content
            );
            assert!(
                tool_result.content.contains("answer_recorded"),
                "{}",
                tool_result.content
            );
            request.complete(ROOT_RESULT);
        }
    }
    assert!(child_resumed && root_finished);
    wait_until_finished(&state, &parent_id, &child_id, &mut requests).await;
    drop(deadline_binding);
    assert!(state
        .child_completion_coordinator
        .headless_run_deadline_for(&parent_id)
        .is_none());

    let saved_parent = state.storage.expect_session(&parent_id).await;
    let saved_child = state.storage.expect_session(&child_id).await;
    assert!(saved_parent
        .messages
        .iter()
        .all(|message| !message.content.starts_with("Host execution deadline\n")));
    let resolution =
        ParentQuestionResolution::from_child(&saved_parent, &saved_child, &question.id)
            .expect("real reply must leave a canonical direct-parent resolution");
    assert_eq!(resolution.request, question);
    assert_eq!(
        resolution.outcome,
        ParentQuestionOutcome::Answer {
            text: ANSWER.into()
        }
    );
    assert!(saved_child.pending_question.is_none());
    assert!(!saved_child.metadata.contains_key("runtime.suspend_reason"));
    assert!(!saved_child
        .metadata
        .contains_key("clarification_resume_pending"));
    assert!(!saved_child
        .metadata
        .contains_key("execute.startup_handoff_at"));
    assert_eq!(
        saved_child
            .messages
            .iter()
            .filter(|message| message.content == CHILD_RESULT)
            .count(),
        1
    );
    assert_eq!(
        saved_parent
            .messages
            .iter()
            .filter(|message| message.id == question.id.as_str())
            .count(),
        1
    );
    assert_eq!(
        saved_parent
            .messages
            .iter()
            .filter(|message| message.content == ROOT_RESULT)
            .count(),
        1
    );
    let wake = resolution.answer_wake_envelope().unwrap();
    assert!(state
        .session_inbox
        .was_admitted(&child_id, &wake.id)
        .await
        .unwrap());
    assert_eq!(
        saved_child
            .messages
            .iter()
            .filter(|message| message.id == wake.id.as_str())
            .count(),
        1
    );
    for id in [&parent_id, &child_id] {
        let inbox = state.session_inbox.inspect(id).await.unwrap();
        assert_eq!(inbox.pending + inbox.claimed, 0);
    }
    let actor = state.session_store.inspect_actor(&child_id).await.unwrap();
    assert_eq!(actor.actor.current_attempt, 2);
    let activation = actor.activation.unwrap();
    assert_eq!(activation.status, ActorActivationStatus::Succeeded);
    assert!(activation.finished_at.is_some());
    assert!(activation.placement_ref.is_none());
    assert_eq!(
        saved_child
            .metadata
            .get("runtime.local_task.state")
            .map(String::as_str),
        Some("stopped")
    );
    uuid::Uuid::parse_str(&saved_child.metadata["runtime.local_task.instance"]).unwrap();
    let source: bamboo_engine::execution::ChildCompletionSource =
        serde_json::from_str(&saved_child.metadata["runtime.child_completion_source_v1"])
            .expect("real terminal checkpoint must publish a source, not a pending envelope");
    assert_eq!(source.activation_run_id, activation.run_id);
    assert_eq!(source.child_created_at, child.created_at);
    assert_eq!(source.status, "completed");
    assert!(matches!(
        requests.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert!(!home.path().join("broker").exists());
    assert!(!home.path().join("broker.json").exists());
    assert!(!home.path().join("subagents").exists());
    assert!(state
        .process_registry
        .get_running_processes()
        .await
        .unwrap()
        .is_empty());
    tokio::time::timeout(WAIT, state.shutdown())
        .await
        .expect("native question runtime shutdown");
}

async fn installed_root_subagent(
    state: &AppState,
    parent_id: &str,
    call_id: &str,
    args: serde_json::Value,
) -> serde_json::Value {
    use bamboo_agent_core::tools::{ToolExecutionContext, ToolOutcome};
    let call = ToolCall::function(call_id, "SubAgent", args.to_string());
    let mut ctx = ToolExecutionContext::none(&call.id);
    ctx.session_id = Some(parent_id);
    ctx.root_session_id = Some(parent_id);
    let diagnostic = bamboo_server_tools::sub_agent::test_diagnostics::install(parent_id, call_id);
    let outcome = tokio::time::timeout(
        WAIT,
        state
            .tools_for(crate::tools::ToolSurface::Root)
            .execute_with_context_outcome(&call, ctx),
    )
    .await
    .expect("installed SubAgent call must settle")
    .unwrap_or_else(|error| {
        panic!(
            "installed SubAgent call failed: {error}; private test diagnostic: {:?}",
            diagnostic.take()
        )
    });
    let ToolOutcome::Completed(result) = outcome else {
        panic!("compact SubAgent must return its canonical synchronous receipt");
    };
    assert!(result.success, "{}", result.result);
    serde_json::from_str(&result.result).expect("compact SubAgent receipt")
}

#[tokio::test]
async fn native_subagent_installed_root_surface_creates_inspects_and_cancels_real_child() {
    assert_installed_root_child_lifecycle(None).await;
}

#[tokio::test]
async fn native_subagent_named_profile_preflight_creates_inspects_and_cancels_real_child() {
    assert_installed_root_child_lifecycle(Some("native-profile")).await;
}

#[tokio::test]
async fn native_subagent_shared_brief_worker_and_read_only_explorer() {
    for role in ["worker", "explorer"] {
        assert_installed_root_child_lifecycle(Some(role)).await;
    }
}

async fn assert_installed_root_child_lifecycle(role: Option<&str>) {
    const BRIEF: &str = "release code = 测试-7249";
    const PRIVATE: &str = "PRIVATE-PARENT-NOT-FOR-CHILD";
    const READER: &str = "read_assignment_brief";
    let named_profile = role == Some("native-profile");
    let with_brief = matches!(role, Some("worker" | "explorer"));
    let home = tempfile::tempdir().unwrap();
    // The profile catalog deliberately rejects symlink ancestors. In particular,
    // macOS's default /var temp prefix is an alias, not a valid catalog root.
    // Author this fixture's data home as its physical path, just as the catalog
    // fixtures do; do not relax the production no-follow boundary.
    let home_dir = home.path().canonicalize().unwrap();
    let (send, mut requests) = mpsc::unbounded_channel();
    let provider = Arc::new(ConversationProvider {
        requests: send,
        loading: bamboo_domain::CapabilityLoadingMode::LegacyFullCatalog,
    });
    let mut config = Config::from_data_dir(Some(home_dir.clone()));
    config.provider = PROVIDER.into();
    config.subagents_mut().max_concurrent = Some(1);
    let state = AppState::new_with_provider(home_dir.clone(), config, provider.clone())
        .await
        .unwrap();
    state.provider_registry.replace_with(ProviderRegistry::new(
        HashMap::from([(PROVIDER.into(), provider as Arc<dyn LLMProvider>)]),
        PROVIDER.into(),
    ));
    let project = state
        .project_store
        .create("Native SubAgent entry", None)
        .unwrap();
    if named_profile {
        let agents = state
            .project_store
            .paths()
            .project_home(&project.id)
            .join("agents");
        std::fs::create_dir_all(&agents).unwrap();
        std::fs::write(
            agents.join("native-profile.md"),
            "---\nschema_version: 1\nname: native-profile\ndescription: Native profile admission test\ntools:\n  deny: [Bash, Read, Glob, Edit, Write]\n---\nReturn one bounded answer.\n",
        ).unwrap();
    }
    let workspace = home_dir.join("workspace");
    std::fs::create_dir_all(&workspace).unwrap();
    let workspace = std::fs::canonicalize(workspace).unwrap();
    let parent_id = format!("local-entry-root-{}", uuid::Uuid::new_v4());
    let mut parent = Session::new(&parent_id, MODEL);
    parent.model_ref = Some(ProviderModelRef::new(PROVIDER, MODEL));
    parent.set_provider_name(PROVIDER);
    parent.set_project_id_meta(project.id.to_string());
    parent.workspace = Some(workspace.to_string_lossy().into());
    parent.set_workspace_path_meta(workspace.to_string_lossy());
    parent.title_generated = true;
    parent.add_message(Message::user("Create, inspect, then cancel one child."));
    state.storage.save_session(&parent).await.unwrap();
    let catalog = crate::services::named_agent_catalog::discover(&state, &parent_id)
        .await
        .expect("native entry fixture must expose its host-authored profile catalog");
    assert_eq!(
        catalog.metadata().status,
        bamboo_skills::named_agents::ScopedNamedAgentCatalogStatus::Available,
        "native entry fixture catalog: {:?}",
        catalog.metadata()
    );
    if named_profile {
        let foreign = HashMap::from([
            ("runtime.kind".into(), "external".into()),
            ("external.protocol".into(), "actor".into()),
            ("external.agent_id".into(), "unregistered-remote".into()),
        ]);
        assert!(
            state
                .spawn_scheduler
                .validate_required_child_context_route(&foreign, "native-profile")
                .await
                .is_err(),
            "native preflight must not adopt an explicit foreign route"
        );
    }
    // This fixture explicitly authorizes exactly its Root lifecycle actions.
    // Inspect and direct-parent question/reply are not create permissions, and
    // neither permissions nor bypass flags are widened for the native Child.
    use bamboo_tools::permission::{PermissionMatcher, PermissionMatcherKind, PermissionType};
    for (kind, resource) in [
        (PermissionType::ExecuteCommand, "SubAgent create"),
        (PermissionType::ExecuteCommand, "SubAgent send_message"),
        (PermissionType::WriteFile, "SubAgent cancel"),
    ] {
        state
            .permission_checker
            .permission_config()
            .unwrap()
            .grant_typed_scoped_session_permission(
                &parent_id,
                kind,
                PermissionMatcher {
                    id: format!("native-entry-{resource}"),
                    kind: PermissionMatcherKind::ExactResource,
                    value: resource.into(),
                },
            )
            .unwrap();
    }

    // Only the Root is a fixture. The installed facade, canonical adapter,
    // admission scheduler and native backend own the Child's entire lifecycle.
    let mut arguments = json!({"intent":"chat", "message":CHILD_INPUT});
    if let Some(role) = role {
        arguments["role"] = json!(role);
    }
    let created = if with_brief {
        use bamboo_agent_core::tools::context::{
            with_executing_session_caller, AssistantToolCallBatch,
        };
        arguments["shared_brief"] = json!({"title":"Release table","text":BRIEF});
        let call = ToolCall::function("native-entry-create", "SubAgent", arguments.to_string());
        parent.add_message(Message::assistant(PRIVATE, Some(vec![call.clone()])));
        state.storage.save_session(&parent).await.unwrap();
        let batch = AssistantToolCallBatch::capture(&parent, &[call], |name| Some(name.to_owned()))
            .unwrap();
        let caller = Arc::new(bamboo_domain::SessionCallerReference::from(&parent));
        AssistantToolCallBatch::scope(
            Some(batch),
            with_executing_session_caller(
                Some(caller),
                installed_root_subagent(&state, &parent_id, "native-entry-create", arguments),
            ),
        )
        .await
    } else {
        installed_root_subagent(&state, &parent_id, "native-entry-create", arguments).await
    };
    let child_id = created["actor_id"].as_str().unwrap().to_owned();
    assert_eq!(created["observed_status"], "running_in_background");
    let child_call = next_request(&mut requests, &state, &parent_id, &child_id).await;
    assert_eq!(child_call.process_id, std::process::id());
    assert!(
        child_call
            .messages
            .iter()
            .any(|message| message.content.contains(CHILD_INPUT)),
        "real SubAgent creation must preserve the assignment in its rendered Child prompt"
    );
    let running = state.storage.expect_session(&child_id).await;
    assert_eq!(running.kind, bamboo_domain::SessionKind::Child);
    assert_eq!(
        running.parent_session_id.as_deref(),
        Some(parent_id.as_str())
    );
    assert_eq!(running.parent_created_at, Some(parent.created_at));
    assert_eq!(running.root_session_id, parent_id);
    assert_eq!(running.project_id_meta(), parent.project_id_meta());
    assert_eq!(running.workspace_path_meta(), parent.workspace_path_meta());
    assert_eq!(running.metadata["assignment_prompt"], CHILD_INPUT);
    assert_eq!(
        running.metadata.contains_key("child.named_profile.v1"),
        named_profile || role == Some("explorer"),
        "named-profile creation must retain its canonical profile binding"
    );
    if named_profile {
        use bamboo_engine::session_app::child_session::named_profile::validate_named_profile;
        validate_named_profile(&running).unwrap();
        let binding: serde_json::Value =
            serde_json::from_str(&running.metadata["child.named_profile.v1"]).unwrap();
        assert_eq!(binding["name"], "native-profile");
        assert_eq!(binding["source"], "project");
        assert_eq!(binding["project_id"], project.id.to_string());
        assert_eq!(binding["child_id"], child_id);
        assert_eq!(
            binding["child_created_at"],
            serde_json::to_value(running.created_at).unwrap()
        );
        assert_eq!(binding["tools"], json!([]));
        for denied in ["Bash", "Read", "Glob", "Edit", "Write"] {
            assert!(
                !child_call
                    .tools
                    .iter()
                    .any(|tool| tool.function.name == denied),
                "the actual native provider schema must honor profile denial of {denied}"
            );
        }
    }
    assert_eq!(running.last_run_status().as_deref(), Some("running"));
    let active = state.session_store.inspect_actor(&child_id).await.unwrap();
    let activation = active.activation.unwrap();
    assert_eq!(activation.status, ActorActivationStatus::Running);

    let inspected = installed_root_subagent(
        &state,
        &parent_id,
        "native-entry-inspect",
        json!({"intent":"inspect", "target":child_id, "message":"overview"}),
    )
    .await;
    assert_eq!(inspected["actor_id"], child_id);
    assert_eq!(inspected["observed_status"], "running");
    // Hold the first provider call across an actual direct-parent correction.
    // One read-only tool round gives the same owner a natural admission point.
    assert_eq!(
        child_call
            .tools
            .iter()
            .any(|tool| tool.function.name == READER),
        with_brief
    );
    let child_call = if with_brief {
        for value in [&created, &inspected] {
            assert!(!value.to_string().contains(BRIEF));
        }
        assert!(!serde_json::to_string(&running).unwrap().contains(BRIEF));
        for data in [
            serde_json::to_string(&child_call.messages).unwrap(),
            serde_json::to_string(&child_call.tools).unwrap(),
        ] {
            assert!(!data.contains(BRIEF) && !data.contains(PRIVATE));
        }
        assert!(child_call
            .messages
            .iter()
            .any(|m| m.content.contains("Release table")
                && m.content.contains(&format!("{} bytes", BRIEF.len()))));
        if role == Some("explorer") {
            assert!(!child_call.tools.iter().any(|schema| matches!(
                schema.function.name.as_str(),
                "SubAgent" | "Write" | "session_history"
            )));
        }
        child_call
            .reply
            .send(Reply::Tool(ToolCall::function("brief-read", READER, "{}")))
            .unwrap();
        let next = next_request(&mut requests, &state, &parent_id, &child_id).await;
        assert!(
            next.messages.iter().any(|m| m.role == Role::Tool
                && m.tool_call_id.as_deref() == Some("brief-read")
                && m.content.contains(BRIEF)),
            "{:?}",
            next.messages
                .iter()
                .filter(|m| m.role == Role::Tool)
                .collect::<Vec<_>>()
        );
        assert!(!serde_json::to_string(&next.messages)
            .unwrap()
            .contains(PRIVATE));
        next
    } else {
        child_call
    };
    let child_call =
        if named_profile || role == Some("explorer") {
            child_call
        } else {
            let receipt = installed_root_subagent(
                &state,
                &parent_id,
                "native-entry-correct",
                json!({"intent":"chat", "target":child_id, "message":ANSWER}),
            )
            .await;
            assert_eq!(receipt["actor_id"], child_id);
            assert_eq!(receipt["observed_status"], "message_delivered_live");
            let message_id = receipt["delivery_message_id"].as_str().unwrap();
            child_call.subagent(
                "native-entry-tree",
                json!({"intent":"inspect","message":"tree"}),
            );
            let next = next_request(&mut requests, &state, &parent_id, &child_id).await;
            assert!(
                next.messages
                    .iter()
                    .any(|m| m.content.contains(CHILD_INPUT)),
                "the second call must retain the original assignment: {:?}",
                next.messages
            );
            assert!(
                next.messages.iter().any(|m| m.role == Role::Tool
                    && m.tool_call_id.as_deref() == Some("native-entry-tree")),
                "{:?}",
                next.messages
            );
            assert_eq!(
                next.messages
                    .iter()
                    .filter(|m| m.content.contains(ANSWER))
                    .count(),
                1,
                "{:?}",
                next.messages
            );
            let saved = state.storage.expect_session(&child_id).await;
            assert_eq!(saved.created_at, running.created_at);
            assert_eq!(
                saved
                    .messages
                    .iter()
                    .filter(|m| m.id == message_id && m.content.contains(ANSWER))
                    .count(),
                1
            );
            let owner = state.session_store.inspect_actor(&child_id).await.unwrap();
            assert_eq!(owner.activation.unwrap().run_id, activation.run_id);
            next
        };
    let child_call = if with_brief && role == Some("worker") {
        // A live follow-up keeps the Worker and prior results. It must revoke
        // even a stale model's attempt to issue one more read in the same run.
        child_call
            .reply
            .send(Reply::Tool(ToolCall::function(
                "brief-after-update",
                READER,
                "{}",
            )))
            .unwrap();
        let next = next_request(&mut requests, &state, &parent_id, &child_id).await;
        let denied = next
            .messages
            .iter()
            .find(|m| {
                m.role == Role::Tool && m.tool_call_id.as_deref() == Some("brief-after-update")
            })
            .expect("a stale reader must receive a tool response");
        assert_ne!(denied.tool_success, Some(true));
        assert!(!denied.content.contains(BRIEF));
        next
    } else {
        child_call
    };
    let cancelled = installed_root_subagent(
        &state,
        &parent_id,
        "native-entry-cancel",
        json!({"intent":"control", "target":child_id, "message":"cancel"}),
    )
    .await;
    assert_eq!(cancelled["actor_id"], child_id);
    assert_eq!(cancelled["observed_status"], "cancelled");
    tokio::time::timeout(WAIT, async {
        loop {
            let saved = state.storage.expect_session(&child_id).await;
            if saved.last_run_status().as_deref() == Some("cancelled")
                && state
                    .session_activation_router
                    .current_run_id(&child_id)
                    .await
                    .is_none()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("real cancellation must finish canonical publication and router release");
    assert!(
        child_call.reply.is_closed(),
        "cancel must drop the active provider future"
    );
    drop(child_call);
    let stopped = state.storage.expect_session(&child_id).await;
    assert_eq!(stopped.created_at, running.created_at);
    assert_eq!(stopped.metadata["runtime.local_task.state"], "stopped");
    uuid::Uuid::parse_str(&stopped.metadata["runtime.local_task.instance"]).unwrap();
    let actor = state.session_store.inspect_actor(&child_id).await.unwrap();
    let activation = actor.activation.unwrap();
    assert_eq!(activation.status, ActorActivationStatus::Cancelled);
    assert!(activation.finished_at.is_some());
    assert!(activation.placement_ref.is_none());
    let source: bamboo_engine::execution::ChildCompletionSource =
        serde_json::from_str(&stopped.metadata["runtime.child_completion_source_v1"]).unwrap();
    assert_eq!(source.activation_run_id, activation.run_id);
    assert_eq!(source.child_created_at, stopped.created_at);
    assert_eq!(source.status, "cancelled");
    assert!(matches!(
        requests.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert!(state.cluster_runtime.lock().await.is_idle());
    assert!(state
        .process_registry
        .get_running_processes()
        .await
        .unwrap()
        .is_empty());
    assert!(!home.path().join("broker").exists());
    assert!(!home.path().join("broker.json").exists());
    assert!(!home.path().join("subagents").exists());
    tokio::time::timeout(WAIT, state.shutdown()).await.unwrap();
}

#[tokio::test]
async fn active_sibling_workers_on_real_native_assignments_without_granting_steer() {
    use bamboo_tools::permission::{PermissionMatcher, PermissionMatcherKind, PermissionType};
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().canonicalize().unwrap();
    let (send, mut requests) = mpsc::unbounded_channel();
    let provider = Arc::new(ConversationProvider {
        requests: send,
        loading: bamboo_domain::CapabilityLoadingMode::StickyFallback,
    });
    let mut config = Config::from_data_dir(Some(dir.clone()));
    config.provider = PROVIDER.into();
    config.subagents_mut().max_concurrent = Some(2);
    config.subagents_mut().max_admitted_per_root = std::num::NonZeroU32::new(2);
    let state = AppState::new_with_provider(dir.clone(), config, provider.clone())
        .await
        .unwrap();
    state.provider_registry.replace_with(ProviderRegistry::new(
        HashMap::from([(PROVIDER.into(), provider as Arc<dyn LLMProvider>)]),
        PROVIDER.into(),
    ));
    let mut parent = Session::new("sibling-root", MODEL);
    parent.model_ref = Some(ProviderModelRef::new(PROVIDER, MODEL));
    parent.set_provider_name(PROVIDER);
    parent.title_generated = true;
    let workspace = dir.join("workspace");
    std::fs::create_dir_all(&workspace).unwrap();
    parent.workspace = Some(workspace.to_string_lossy().into());
    parent.set_workspace_path_meta(workspace.to_string_lossy());
    parent.add_message(Message::user("Check two independent sources."));
    state.storage.save_session(&parent).await.unwrap();
    for (kind, resource) in [
        (PermissionType::ExecuteCommand, "SubAgent create"),
        (PermissionType::WriteFile, "SubAgent cancel"),
    ] {
        state
            .permission_checker
            .permission_config()
            .unwrap()
            .grant_typed_scoped_session_permission(
                &parent.id,
                kind,
                PermissionMatcher {
                    id: format!("native-{resource}"),
                    kind: PermissionMatcherKind::ExactResource,
                    value: resource.into(),
                },
            )
            .unwrap();
    }
    let mut active = Vec::new();
    for (call, task) in [
        ("create-first", "PRIVATE-SOURCE-A"),
        ("create-second", "SOURCE-B"),
    ] {
        let created = installed_root_subagent(
            &state,
            &parent.id,
            call,
            json!({"intent":"chat", "message":task}),
        )
        .await;
        let id = created["actor_id"].as_str().unwrap().to_owned();
        let request = next_request(&mut requests, &state, &parent.id, &id).await;
        assert!(request.messages.iter().any(|m| m.content.contains(task)));
        active.push((id, request));
    }
    let (first, second) = (&active[0], &active[1]);
    let guide = |req: &Request| {
        req.messages
            .iter()
            .map(|m| m.content.as_str())
            .collect::<Vec<_>>()
            .join("\n")
    };
    let prompt = guide(&second.1);
    assert!(
        prompt.contains("session_coordination") && prompt.contains("As Worker")
            || prompt.contains("Active sibling workers"),
        "{prompt}"
    );
    assert!(!guide(&first.1).contains("Active sibling workers"));
    assert!(!prompt.contains("PRIVATE-SOURCE-A"));
    let target = state.storage.expect_session(&first.0).await;
    let router = state.session_activation_router.clone();
    let run_id = router.current_run_id(&target.id).await.unwrap();
    let conflict = tokio::task::spawn_blocking(move || {
        use bamboo_domain::SessionActivationPort;
        router
            .retain_expected_run_blocking(&target.id, target.created_at, &run_id)
            .err()
            .unwrap()
            .reason
    })
    .await
    .unwrap();
    assert_eq!(
        conflict,
        bamboo_domain::SessionRunConflictReason::UnboundLifetime
    );
    let exposed = prompt.contains("Active sibling workers") && prompt.contains(&first.0);
    let caller = state.storage.expect_session(&second.0).await;
    let proof = state
        .tools_for(crate::tools::ToolSurface::Child)
        .framework_session_tool_for_exact("session_coordination")
        .unwrap();
    for (i, (id, request)) in active.into_iter().enumerate() {
        let cancelled = installed_root_subagent(
            &state,
            &parent.id,
            &format!("cancel-{i}"),
            json!({"intent":"control","target":id,"message":"cancel"}),
        )
        .await;
        assert_eq!(cancelled["observed_status"], "cancelled");
        assert!(request.reply.is_closed());
        assert!(proof
            .active_sibling_workers(&(&caller).into())
            .await
            .is_empty());
    }
    tokio::time::timeout(WAIT, state.shutdown()).await.unwrap();
    assert!(
        exposed,
        "second native Worker never saw the first on the wire: {prompt}"
    );
}
