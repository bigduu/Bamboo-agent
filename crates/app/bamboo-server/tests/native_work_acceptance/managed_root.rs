//! The production Supervisor tool, Inbox/Actor and Root resource owner.
use super::*;

#[path = "ci_wait.rs"]
mod ci_wait;
#[path = "manager_decisions.rs"]
mod manager_decisions;
#[cfg(unix)]
#[path = "owner_coding.rs"]
mod owner_coding;
#[path = "parallel_children.rs"]
mod parallel_children;
#[path = "project_dispatch.rs"]
mod project_dispatch;
#[path = "ticket_links.rs"]
mod ticket_links;
#[path = "worker_followups.rs"]
mod worker_followups;
use bamboo_agent_core::tools::{
    with_executing_session_caller, ExecutingSupervisorObservation, ToolExecutionContext,
    ToolExecutionSessionFlags, ToolOutcome, ToolSchema,
};
use bamboo_domain::{
    ActorActivationStatus, ActorDirectoryPort, Message, ReasoningEffort, RootThinkingMode, Session,
    SessionCallerReference, SessionKind,
};
use bamboo_engine::session_activation::{
    SessionActivationReserveOutcome, SessionActivationSpawner,
};
use bamboo_llm::{LLMError, LLMProvider, LLMRequestOptions, LLMStream};
use bamboo_server::{tools::ToolSurface, AppState};
use bamboo_tickets::{AssignmentState, Authority, Command, ExecutionWorkspace, TicketService};
use std::path::Path;

async fn dispatch(state: &AppState, caller: &Session, command: &Command, success: bool) -> Value {
    invoke_dispatch(state, caller, command, None, success).await
}

async fn invoke_dispatch(
    state: &AppState,
    caller: &Session,
    command: &Command,
    preflight: Option<Value>,
    success: bool,
) -> Value {
    let mut args = json!({
        "operation_id": command.operation_id,
        "expected_seq": command.expected_seq,
        "expected_epoch": command.expected_epoch,
        "operations": command.operations,
    });
    if let Some(requirements) = &preflight {
        args["preflight"] = requirements.clone();
    }
    let call = ToolCall {
        id: "managed-work-dispatch".into(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: "work_dispatch".into(),
            arguments: args.to_string(),
        },
    };
    let tools = state.tools_for(ToolSurface::Root);
    let schemas = std::sync::Arc::<[_]>::from(tools.list_tools());
    let (tx, _rx) = mpsc::channel(16);
    let ctx = ToolExecutionContext::for_dispatch(
        &caller.id,
        &caller.root_session_id,
        &call.id,
        &tx,
        &schemas,
        ToolExecutionSessionFlags::from_session(caller),
        false,
        None,
        None,
    )
    .with_executing_supervisor(
        ExecutingSupervisorObservation::capture_from_executing_session(caller),
    );
    let result = with_executing_session_caller(
        Some(Arc::new(SessionCallerReference::from(caller))),
        tools.execute_with_context_outcome(&call, ctx),
    )
    .await
    .unwrap();
    let ToolOutcome::Completed(result) = result else {
        panic!("expected dispatch receipt")
    };
    assert_eq!(result.success, success, "{}", result.result);
    let response: Value = serde_json::from_str(&result.result).unwrap();
    if success && preflight.is_none() {
        assert_eq!(response["errors"], json!([]));
    }
    response
}

fn prepare_start(
    service: &TicketService,
    owner: &Authority,
    supervisor: &Authority,
    label: &str,
    workspace: ExecutionWorkspace,
    constraints: Vec<String>,
) -> (String, Command) {
    let contract = Contract {
        title: "Managed native handoff".into(),
        objective: "Read the assigned fixture and report verified evidence.".into(),
        constraints,
        acceptance: vec!["Read the file and record the Task plan".into()],
        allowed_tools: BTreeSet::from(["Read".into(), "Task".into()]),
        user_acceptance_required: true,
    };
    let created = service
        .prepare_command(
            owner,
            &format!("{label}-create"),
            vec![Operation::Create {
                temp_id: "work".into(),
                kind: TicketKind::Work,
                parent: None,
                contract,
                depends_on: BTreeSet::new(),
            }],
        )
        .unwrap();
    let work = service.work_update(owner, &created).unwrap().ids["work"].clone();
    let ready = service
        .prepare_command(
            owner,
            &format!("{label}-ready"),
            vec![Operation::Ready {
                work_id: work.clone(),
            }],
        )
        .unwrap();
    service.work_update(owner, &ready).unwrap();
    let start = service
        .prepare_command(
            supervisor,
            &format!("{label}-start"),
            vec![Operation::Start {
                work_id: work.clone(),
                temp_id: "assignment".into(),
                workspace: Some(workspace),
            }],
        )
        .unwrap();
    (work, start)
}

#[actix_web::test]
async fn supervisor_work_start_admits_one_independent_root_and_submits_owned_result() {
    managed_work_root_submits_owned_result(false).await;
}

#[actix_web::test]
async fn supervisor_work_ultra_reaches_the_managed_root_and_its_model_requests() {
    managed_work_root_submits_owned_result(true).await;
}

struct AssertEffort {
    provider: Arc<LocalProvider>,
    expected: ReasoningEffort,
}

#[async_trait::async_trait]
impl LLMProvider for AssertEffort {
    async fn chat_stream(
        &self,
        _: &[Message],
        _: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        panic!("managed Work must retain request options");
    }

    async fn chat_stream_with_options(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
        options: Option<&LLMRequestOptions>,
    ) -> Result<LLMStream, LLMError> {
        assert_eq!(
            options.and_then(|options| options.reasoning_effort),
            Some(self.expected)
        );
        self.provider
            .chat_stream(messages, tools, max_output_tokens, model)
            .await
    }
}

async fn managed_work_root_submits_owned_result(ultra: bool) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let home = managed_work_home();
    let path = home.path().canonicalize().unwrap();
    let workspace = execution_workspace(&path);
    let (send, mut requests) = mpsc::unbounded_channel();
    let provider = Arc::new(LocalProvider {
        requests: send,
        calls: AtomicUsize::new(0),
        max_requests: 3,
    });
    let routed = Arc::new(AssertEffort {
        provider: provider.clone(),
        expected: if ultra {
            ReasoningEffort::Max
        } else {
            ReasoningEffort::Xhigh
        },
    });
    let state = web::Data::new(host(&path, routed).await);
    // The provider is already installed in the fixture registry. Leave the
    // synthetic plaintext key out of the config being persisted by the API.
    state
        .config
        .write()
        .await
        .providers_mut()
        .openai
        .as_mut()
        .unwrap()
        .api_key
        .clear();
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let saved = owner_post!(
        app,
        "/api/v1/bamboo/config",
        &json!({ "features": {
            "work_ultra_by_default": ultra,
            "work_execution": { "reasoning_effort": "xhigh" }
        } }),
        StatusCode::OK
    );
    assert_eq!(saved["features"]["work_ultra_by_default"], ultra);
    let readback: Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/bamboo/config")
            .to_request(),
    )
    .await;
    assert_eq!(readback["features"]["work_ultra_by_default"], ultra);
    assert_eq!(
        readback["features"]["work_execution"],
        json!({ "reasoning_effort": "xhigh", "max_parallel": null })
    );
    let owner_principal = Principal::User {
        user_id: "host-owner".into(),
    };
    let (service, owner) = state
        .tickets
        .authority(owner_principal.clone())
        .await
        .unwrap();
    let supervisor_id = service.published().unwrap().1.binding.supervisor_session_id;
    let supervisor = state
        .storage
        .load_execution_admission_snapshot(&supervisor_id)
        .await
        .unwrap()
        .unwrap();
    let project = state.project_store.create("Managed Work", None).unwrap();
    state
        .project_store
        .bind_workspace(
            &project.id,
            project.revision,
            WorkspaceBinding {
                path: workspace.worktree.clone(),
                label: None,
                git_common_dir: None,
            },
        )
        .unwrap();
    let (_, authority) = state
        .tickets
        .authority(Principal::Supervisor {
            session_id: supervisor_id.clone(),
        })
        .await
        .unwrap();
    let (work, start) = prepare_start(
        &service,
        &owner,
        &authority,
        "managed",
        workspace.clone(),
        Vec::new(),
    );

    let other_root = path.join("elsewhere");
    std::fs::create_dir(&other_root).unwrap();
    state.config.write().await.worktrees.default_root =
        Some(other_root.to_string_lossy().into_owned());
    let needs =
        json!({"execute":["read_files"],"verify":["handoff","read_sources"],"minimum_tokens":100});
    let preview = invoke_dispatch(&state, &supervisor, &start, Some(needs.clone()), false).await;
    assert!(preview.to_string().contains(other_root.to_str().unwrap()));
    let denied = dispatch(&state, &supervisor, &start, false).await;
    assert!(
        denied.to_string().contains(other_root.to_str().unwrap()),
        "{denied}"
    );
    assert!(!service
        .published()
        .unwrap()
        .1
        .receipts
        .contains_key(&start.operation_id));
    state.config.write().await.worktrees.default_root = None;
    let before = service.published().unwrap().0;
    let mut stale = supervisor.clone();
    stale.created_at -= chrono::Duration::seconds(1);
    let denied = invoke_dispatch(&state, &stale, &start, Some(needs.clone()), false).await;
    assert_eq!(denied["status_code"], 403);
    let preview = invoke_dispatch(&state, &supervisor, &start, Some(needs.clone()), true).await;
    assert_eq!(preview["status"], "preflight_only");
    assert_eq!(preview["route"]["executor"], "managed_worktree");
    assert_eq!(preview["route"]["inspect_recorded_reads"], true);
    assert_eq!(preview["reserved"], false);
    assert_eq!(preview["dispatched"], false);
    assert_eq!(service.published().unwrap().0, before);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
    let first_dispatch = dispatch(&state, &supervisor, &start, true).await;
    let replay = invoke_dispatch(&state, &supervisor, &start, Some(needs.clone()), false).await;
    assert_eq!(replay["status_code"], 409);
    assert!(
        matches!(
            first_dispatch["runtime"][0]["observation"]["status"].as_str(),
            Some("pending" | "admitted")
        ),
        "{first_dispatch}"
    );
    let assignment_id = first_dispatch["receipt"]["ids"]["assignment"]
        .as_str()
        .unwrap();
    let request = match tokio::time::timeout(WAIT, requests.recv()).await {
        Ok(Some(request)) => request,
        _ => {
            let snapshot = service.published().unwrap().1;
            let assignment = &snapshot.assignments[assignment_id];
            let intent = &snapshot.intents[&assignment.dispatch_key];
            let target = intent
                .immutable_spec
                .managed_root
                .as_ref()
                .unwrap()
                .session_id()
                .unwrap();
            let terminal = state
                .storage
                .load_execution_admission_snapshot(&target)
                .await
                .map(|root| root.map(|root| (root.last_run_status(), root.last_run_error())));
            panic!("managed Root did not reach provider: dispatch={first_dispatch}, state={:?}, terminal={terminal:?}", assignment.state);
        }
    };
    let snapshot = service.published().unwrap().1;
    let assignment = &snapshot.assignments[assignment_id];
    let intent = &snapshot.intents[&assignment.dispatch_key];
    let receipt = assignment.runtime.as_ref().unwrap();
    let admission = intent.managed_admission.as_ref().unwrap();
    assert_eq!(assignment.state, AssignmentState::Running);
    assert_eq!(admission.run_id, receipt.run_id);
    assert_eq!(admission.target_session_id, receipt.session_id);
    let root = state
        .storage
        .load_execution_admission_snapshot(&receipt.session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(root.kind, SessionKind::Root);
    assert_eq!(root.root_thinking_mode().enabled(), ultra);
    assert_eq!(root.reasoning_effort, Some(ReasoningEffort::Xhigh));
    assert_eq!(
        intent
            .immutable_spec
            .managed_root
            .as_ref()
            .unwrap()
            .thinking_mode,
        ultra.then_some(bamboo_domain::RootThinkingMode::Ultra)
    );
    assert_eq!(root.created_at, admission.target_created_at);
    assert_eq!(root.project_id_meta().as_deref(), Some(project.id.as_str()));
    assert_eq!(root.parent_session_id, None);
    assert_eq!(root.root_session_id, root.id);
    assert_local_worker_tools(&request.tools, &["Read", "Task"]);
    let facts = capabilities(&request);
    assert_eq!(facts["role"], "ticket_worker");
    assert_eq!(facts["scope"], "ticket_assignment");
    assert_eq!(facts["session_message.send"], "callable");
    assert_eq!(facts["thinking"], if ultra { "ultra" } else { "standard" });
    assert_eq!(facts["delegate_child"], "unavailable");
    assert!(facts.get("project_manager_work").is_none());
    assert!(request
        .messages
        .iter()
        .any(|message| message.content.contains(&work)));
    if ultra {
        let saved = owner_post!(
            app,
            "/api/v1/bamboo/config",
            &json!({ "features": { "work_ultra_by_default": false } }),
            StatusCode::OK
        );
        assert_eq!(saved["features"]["work_ultra_by_default"], false);
        assert_eq!(
            saved["features"]["work_execution"]["reasoning_effort"],
            "xhigh"
        );
    }
    assert_eq!(
        dispatch(&state, &supervisor, &start, true).await["receipt"],
        first_dispatch["receipt"]
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);

    let (_, competing) = prepare_start(
        &service,
        &owner,
        &authority,
        "competing",
        workspace.clone(),
        Vec::new(),
    );
    let held = service.published().unwrap().0;
    let busy = invoke_dispatch(&state, &supervisor, &competing, Some(needs), false).await;
    assert_eq!(busy["status_code"], 423, "{busy}");
    assert_eq!(service.published().unwrap().0, held);

    let call = |id: &str, name: &str, arguments: Value| ToolCall {
        id: id.into(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: name.into(),
            arguments: arguments.to_string(),
        },
    };
    request
        .reply
        .send(LLMChunk::ToolCalls(vec![
            call(
                "managed-read",
                "Read",
                json!({
                    "file_path": format!("{}/fixture.txt", root.workspace_path_meta().unwrap()),
                }),
            ),
            call(
                "managed-task",
                "Task",
                json!({"tasks":[
                    {"id":"verified","content":"Verify the isolated fixture","status":"completed"}
                ]}),
            ),
        ]))
        .unwrap();
    let second = tokio::time::timeout(WAIT, requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(second.messages.iter().any(|message| {
        message.role == Role::Tool
            && message.tool_call_id.as_deref() == Some("managed-read")
            && message.tool_success == Some(true)
            && message.content.contains("disposable native acceptance")
    }));
    let task_reply = second
        .messages
        .iter()
        .find(|message| message.tool_call_id.as_deref() == Some("managed-task"))
        .expect("provider saw the actual Task result");
    assert_eq!(
        task_reply.tool_success,
        Some(true),
        "{}",
        task_reply.content
    );
    assert_eq!(
        service.published().unwrap().1.assignments[assignment_id]
            .plan
            .steps[0]
            .status,
        Some(StepStatus::Completed)
    );
    second.reply.send(LLMChunk::Token(RESULT.into())).unwrap();
    let submitted = tokio::time::timeout(WAIT, async {
        loop {
            let snapshot = service.published().unwrap().1;
            if let Some(id) = &snapshot.tickets[&work].current_submission {
                break id.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("joined Root result should publish its Work Submission");
    let facts = service
        .work_submission_facts(&owner, &work, &submitted, None)
        .unwrap()
        .data;
    assert!(facts.assignment.process_stopped);
    let handoff = ticket_runtime::load_handoff_session(state.storage.as_ref(), &facts)
        .await
        .unwrap()
        .unwrap();
    let intent = facts.managed_intent.as_ref().unwrap();
    let reply = bamboo_orchestration::managed_work::terminal_reply(intent, receipt, &handoff)
        .unwrap()
        .unwrap();
    assert_eq!(reply.content, RESULT);
    assert_eq!(
        facts.submission.artifacts[0].sha256,
        content_hash(RESULT.as_bytes())
    );
    let accept = service
        .prepare_command(
            &owner,
            "managed-accept",
            vec![Operation::Accept {
                work_id: work.clone(),
                submission_id: submitted.clone(),
                evidence: vec!["Verified the exact handoff".into()],
            }],
        )
        .unwrap();
    assert!(service.work_update(&authority, &accept).is_err());
    owner_post!(app, "/api/v1/tickets/update", &accept, StatusCode::OK);
    let observed = ticket_links::supervisor_read(&state, &receipt.session_id).await;
    let link = &observed["ticket_link"];
    assert_eq!(link["ticket_id"], work, "{observed}");
    assert_eq!(link["ticket_state"], "accepted");
    assert_eq!(link["accepted"], true);
    assert_eq!(link["submission_id"], submitted);
    assert_eq!(link["is_current"], false);
    drop(app);
    state.shutdown().await;
    drop(service);
    drop(state);

    let reopened = host(&path, provider.clone()).await;
    let (service, owner) = reopened
        .tickets
        .authority(owner_principal.clone())
        .await
        .unwrap();
    assert_eq!(
        service.published().unwrap().1.tickets[&work].state,
        WorkState::Accepted
    );
    let recovered = service
        .work_submission_facts(&owner, &work, &submitted, None)
        .unwrap()
        .data;
    assert_eq!(
        recovered.managed_intent.as_ref().unwrap().managed_admission,
        intent.managed_admission
    );
    assert!(reopened
        .storage
        .delete_session(&receipt.session_id)
        .await
        .unwrap());
    let replacement = reopened
        .storage
        .recreate_root_session(&receipt.session_id, native_work::MODEL)
        .await
        .unwrap();
    assert_ne!(replacement.created_at, root.created_at);
    assert!(
        ticket_runtime::load_handoff_session(reopened.storage.as_ref(), &recovered)
            .await
            .unwrap()
            .is_none()
    );
    let supervisor = reopened
        .storage
        .load_execution_admission_snapshot(&supervisor_id)
        .await
        .unwrap()
        .unwrap();
    let replay = dispatch(&reopened, &supervisor, &start, true).await;
    assert_eq!(replay["receipt"], first_dispatch["receipt"]);
    assert_eq!(
        replay["runtime"][0]["observation"]["status"],
        "outcome_unknown"
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);

    let (_, authority) = reopened
        .tickets
        .authority(Principal::Supervisor {
            session_id: supervisor_id,
        })
        .await
        .unwrap();
    let (oversized_work, oversized) = prepare_start(
        &service,
        &owner,
        &authority,
        "oversized",
        workspace.clone(),
        vec!["x".repeat(17 * 1024)],
    );
    let refused = dispatch(&reopened, &supervisor, &oversized, false).await;
    assert_eq!(refused["error"], "context_budget_exceeded");
    assert_eq!(
        service.published().unwrap().1.tickets[&oversized_work].state,
        WorkState::Ready
    );

    let (cancel_work, cancel_start) = prepare_start(
        &service,
        &owner,
        &authority,
        "cancel",
        workspace,
        Vec::new(),
    );
    let dispatched = dispatch(&reopened, &supervisor, &cancel_start, true).await;
    let cancelled_id = dispatched["receipt"]["ids"]["assignment"].as_str().unwrap();
    let held = tokio::time::timeout(WAIT, requests.recv())
        .await
        .unwrap()
        .unwrap();
    let cancel = service
        .prepare_command(
            &owner,
            "cancel-exact-root",
            vec![Operation::Cancel {
                work_id: cancel_work.clone(),
            }],
        )
        .unwrap();
    reopened
        .tickets
        .update(owner_principal, &cancel)
        .await
        .unwrap();
    let stopped = tokio::time::timeout(WAIT, async {
        loop {
            let snapshot = service.published().unwrap().1;
            if snapshot.assignments[cancelled_id].process_stopped {
                break snapshot;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("exact cancelled Root must close before releasing Work claims");
    drop(held);
    assert_eq!(
        stopped.assignments[cancelled_id].state,
        AssignmentState::Cancelled
    );
    assert!(stopped.tickets[&cancel_work].current_submission.is_none());
    assert_eq!(provider.calls.load(Ordering::SeqCst), 3);
    reopened.shutdown().await;
}

struct HeldActivation {
    real: Option<Arc<bamboo_engine::ChildCompletionCoordinator>>,
    abandon_prepared: bool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl SessionActivationSpawner for HeldActivation {
    async fn reserve_activation(
        &self,
        id: &str,
        generation: u64,
    ) -> std::result::Result<SessionActivationReserveOutcome, bamboo_domain::SessionActivationError>
    {
        let reserved = match &self.real {
            Some(real) => real.reserve_activation(id, generation).await,
            None => Err(bamboo_domain::SessionActivationError::Internal(
                "controlled activation unavailable".into(),
            )),
        };
        if (self.real.is_none()
            || matches!(&reserved, Ok(SessionActivationReserveOutcome::Reserved(_))))
            && self.calls.fetch_add(1, Ordering::SeqCst) == 0
        {
            self.entered.notify_one();
            self.release.notified().await;
        }
        if self.abandon_prepared
            && matches!(&reserved, Ok(SessionActivationReserveOutcome::Reserved(_)))
        {
            // Dropping the actual two-phase launch runs its native Actor
            // rollback. No Root outer task has been attached.
            drop(reserved);
            return Err(bamboo_domain::SessionActivationError::Internal(
                "controlled abandonment of the reserved Root".into(),
            ));
        }
        reserved
    }
}

#[actix_web::test]
async fn supervisor_cancels_managed_root_before_work_admission_and_releases_its_claim() {
    let home = managed_work_home();
    let path = home.path().canonicalize().unwrap();
    let workspace = execution_workspace(&path);
    let (send, _requests) = mpsc::unbounded_channel();
    let provider = Arc::new(LocalProvider {
        requests: send,
        calls: AtomicUsize::new(0),
        max_requests: 0,
    });
    let state = host(&path, provider.clone()).await;
    let owner_principal = Principal::User {
        user_id: "host-owner".into(),
    };
    let (service, owner) = state
        .tickets
        .authority(owner_principal.clone())
        .await
        .unwrap();
    let supervisor_id = service.published().unwrap().1.binding.supervisor_session_id;
    let supervisor = state
        .storage
        .load_execution_admission_snapshot(&supervisor_id)
        .await
        .unwrap()
        .unwrap();
    let (_, authority) = state
        .tickets
        .authority(Principal::Supervisor {
            session_id: supervisor_id,
        })
        .await
        .unwrap();
    let project = state.project_store.create("Managed Work", None).unwrap();
    state
        .project_store
        .bind_workspace(
            &project.id,
            project.revision,
            WorkspaceBinding {
                path: workspace.worktree.clone(),
                label: None,
                git_common_dir: None,
            },
        )
        .unwrap();
    for (label, prepare_actor, abandon_prepared) in [
        ("staged-without-launch", false, false),
        ("abandoned-real-reservation", true, true),
        ("launched-real-run", true, false),
    ] {
        let gate = Arc::new(HeldActivation {
            real: prepare_actor.then(|| state.child_completion_coordinator.clone()),
            abandon_prepared,
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            calls: AtomicUsize::new(0),
        });
        state
            .session_activation_router
            .set_spawner(gate.clone())
            .await;
        let (work, start) = prepare_start(
            &service,
            &owner,
            &authority,
            label,
            workspace.clone(),
            Vec::new(),
        );
        let cancel_before_admission = async {
            tokio::time::timeout(WAIT, gate.entered.notified())
                .await
                .unwrap();
            let (_, snapshot) = service.published().unwrap();
            let assignment_id = snapshot.tickets[&work].active_assignment.clone().unwrap();
            let assignment = &snapshot.assignments[&assignment_id];
            let target = snapshot.intents[&assignment.dispatch_key]
                .immutable_spec
                .managed_root
                .as_ref()
                .unwrap()
                .session_id()
                .unwrap();
            let pending = state.session_inbox.inspect(&target).await.unwrap();
            assert_eq!(pending.pending, 1);
            assert!(assignment.runtime.is_none());
            assert!(!assignment.process_stopped);
            let activation = state
                .session_store
                .inspect_actor(&target)
                .await
                .unwrap()
                .activation;
            assert_eq!(
                activation
                    .as_ref()
                    .is_some_and(|actor| actor.status.is_live()),
                prepare_actor
            );
            let cancel = service
                .prepare_command(
                    &owner,
                    &format!("cancel-{label}"),
                    vec![Operation::Cancel {
                        work_id: work.clone(),
                    }],
                )
                .unwrap();
            state
                .tickets
                .update(owner_principal.clone(), &cancel)
                .await
                .unwrap();
            assert!(!service.published().unwrap().1.assignments[&assignment_id].process_stopped);
            gate.release.notify_one();
            (assignment_id, target)
        };
        let (_, (assignment, target)) = tokio::join!(
            dispatch(&state, &supervisor, &start, true),
            cancel_before_admission
        );
        tokio::time::timeout(WAIT, async {
            loop {
                let (_, snapshot) = service.published().unwrap();
                let assignment = &snapshot.assignments[&assignment];
                if assignment.process_stopped {
                    assert_eq!(assignment.state, AssignmentState::Cancelled);
                    assert!(assignment.runtime.is_none());
                    assert!(snapshot.intents[&assignment.dispatch_key]
                        .managed_admission
                        .is_none());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("confirmed unadmitted stop must release the Work claim");
        let activation = state
            .session_store
            .inspect_actor(&target)
            .await
            .unwrap()
            .activation;
        assert_eq!(activation.is_some(), prepare_actor);
        if abandon_prepared {
            assert_eq!(
                activation.as_ref().map(|actor| actor.status),
                Some(ActorActivationStatus::Cancelled)
            );
        }
        assert!(activation.is_none_or(|actor| !actor.status.is_live()));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
    }
    state.shutdown().await;
}

// Use the same executor and verified caller envelope as a normal model turn.
pub(super) async fn project_tool(
    state: &AppState,
    caller: &Session,
    name: &str,
    args: Value,
    success: bool,
) -> Value {
    let result = invoke_project_tool(state, caller, name, args)
        .await
        .unwrap();
    let ToolOutcome::Completed(result) = result else {
        panic!("expected a tool result")
    };
    assert_eq!(result.success, success, "{}", result.result);
    serde_json::from_str(&result.result).unwrap()
}

async fn invoke_project_tool(
    state: &AppState,
    caller: &Session,
    name: &str,
    args: Value,
) -> Result<ToolOutcome, bamboo_agent_core::tools::ToolError> {
    let call = ToolCall {
        id: format!("fixture-{name}"),
        tool_type: "function".into(),
        function: FunctionCall {
            name: name.into(),
            arguments: args.to_string(),
        },
    };
    let tools = state.tools_for(ToolSurface::Root);
    let schemas = std::sync::Arc::<[_]>::from(tools.list_tools());
    let (tx, _rx) = mpsc::channel(16);
    let ctx = ToolExecutionContext::for_dispatch(
        &caller.id,
        &caller.root_session_id,
        &call.id,
        &tx,
        &schemas,
        ToolExecutionSessionFlags::from_session(caller),
        false,
        None,
        None,
    )
    .with_executing_supervisor(
        ExecutingSupervisorObservation::capture_from_executing_session(caller),
    );
    with_executing_session_caller(
        Some(Arc::new(SessionCallerReference::from(caller))),
        tools.execute_with_context_outcome(&call, ctx),
    )
    .await
}

/// The local gate sees the full catalog. The Host's peer channel does not
/// widen the Assignment's native tools or grant Supervisor controls.
fn assert_local_worker_tools(tools: &[ToolSchema], native: &[&str]) {
    let names: BTreeSet<_> = tools
        .iter()
        .map(|tool| tool.function.name.as_str())
        .collect();
    assert_eq!(names.len(), tools.len(), "duplicate Worker tool");
    let mut expected: BTreeSet<_> = native.iter().copied().collect();
    expected.insert("session_message");
    assert_eq!(names, expected);

    let message = tools
        .iter()
        .find(|tool| tool.function.name == "session_message")
        .unwrap();
    let schema = &message.function.parameters;
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(schema["required"], json!(["action", "scope"]));
    let fields = &schema["properties"];
    assert_eq!(
        fields["action"]["enum"],
        json!(["list_targets", "send", "reply"])
    );
    assert_eq!(fields["scope"]["enum"], json!(["current_user"]));
    assert_eq!(
        fields["delivery_intent"]["enum"],
        json!(["queue_only", "trigger_turn"])
    );
    for name in ["target_session_id", "peer_ref", "reply_to"] {
        assert_eq!(fields[name]["type"], "string", "{name}");
    }
    assert!(fields.get("expected_run_id").is_none());
    assert!(fields.get("target_ref").is_none());
}

fn capabilities(request: &native_work::ModelRequest) -> Value {
    let mut blocks = request.messages.iter().filter_map(|m| {
        m.content
            .split_once("Current Session capabilities: ")
            .map(|(_, data)| data)
    });
    let data = blocks.next().expect("Session capability observation");
    assert!(
        blocks.next().is_none(),
        "old capability observation replayed"
    );
    let facts = serde_json::Deserializer::from_str(data)
        .into_iter::<Value>()
        .next()
        .unwrap()
        .unwrap();
    assert!(facts.to_string().len() < 640);
    facts
}

fn model_tool(request: native_work::ModelRequest, id: &str, name: &str, arguments: Value) {
    assert!(
        request.tools.iter().any(|tool| tool.function.name == name),
        "model is missing {name}"
    );
    request
        .reply
        .send(LLMChunk::ToolCalls(vec![ToolCall {
            id: id.into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: name.into(),
                arguments: arguments.to_string(),
            },
        }]))
        .unwrap();
}

async fn discover_project_tool(
    requests: &mut mpsc::UnboundedReceiver<native_work::ModelRequest>,
    request: native_work::ModelRequest,
    name: &str,
) -> native_work::ModelRequest {
    if request.tools.iter().any(|tool| tool.function.name == name) {
        return request;
    }
    model_tool(
        request,
        "discover-project-tool",
        "discover_capabilities",
        json!({"query": name}),
    );
    tokio::time::timeout(WAIT, requests.recv())
        .await
        .expect("follow-up model request after discovery")
        .unwrap()
}

fn model_tool_result(request: &native_work::ModelRequest, id: &str) -> Value {
    let result = request
        .messages
        .iter()
        .find(|message| message.tool_call_id.as_deref() == Some(id))
        .unwrap_or_else(|| panic!("missing model Tool result for {id}"));
    assert_eq!(result.tool_success, Some(true), "{}", result.content);
    serde_json::from_str(&result.content).unwrap()
}

#[actix_web::test]
async fn supervisor_can_discover_projects_beyond_the_first_page() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let (requests, _received) = mpsc::unbounded_channel();
    let state = Box::pin(host(
        &root,
        Arc::new(LocalProvider {
            requests,
            calls: AtomicUsize::new(0),
            max_requests: 0,
        }),
    ))
    .await;
    for index in 0..33 {
        state
            .project_store
            .create(format!("Route fixture #{index:02}"), None)
            .unwrap();
    }
    let supervisor = state
        .storage
        .load_root_authority(bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID)
        .await
        .unwrap()
        .unwrap();
    let first = project_tool(
        &state,
        &supervisor,
        "work_project_manager",
        json!({"action":"projects", "query":"ROUTE FIXTURE"}),
        true,
    )
    .await;
    assert_eq!(first["projects"].as_array().unwrap().len(), 32);
    assert_eq!(first["next_offset"], 32);
    let last = project_tool(
        &state,
        &supervisor,
        "work_project_manager",
        json!({"action":"projects", "query":"ROUTE FIXTURE", "offset":first["next_offset"]}),
        true,
    )
    .await;
    assert_eq!(last["projects"].as_array().unwrap().len(), 1);
    assert!(last["next_offset"].is_null());
    let unseen = &last["projects"][0];
    assert!(!first["projects"].as_array().unwrap().contains(unseen));
    let found = project_tool(
        &state,
        &supervisor,
        "work_project_manager",
        json!({"action":"projects", "query":unseen["name"]}),
        true,
    )
    .await;
    assert_eq!(found["projects"], json!([unseen]));
    state.shutdown().await;
}

#[actix_web::test]
async fn supervisor_prepares_top_level_work_for_a_project_worktree() {
    let directory = managed_work_home();
    let root = directory.path().canonicalize().unwrap();
    let (requests, mut received) = mpsc::unbounded_channel();
    let state = web::Data::new(
        Box::pin(host(
            &root,
            Arc::new(LocalProvider {
                requests,
                calls: AtomicUsize::new(0),
                max_requests: 2,
            }),
        ))
        .await,
    );
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let workspace = execution_workspace(&root);
    let project = state
        .project_store
        .create_with_project_path(
            "Worktree placement",
            None,
            workspace.repo.clone(),
            Vec::new(),
        )
        .unwrap();
    let opened = owner_post!(
        app,
        &format!("/api/v1/projects/{}/manager", project.id),
        &json!({}),
        StatusCode::OK
    );
    let manager = state
        .storage
        .load_session(opened["session_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    let supervisor = state
        .storage
        .load_root_authority(bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID)
        .await
        .unwrap()
        .unwrap();
    let (service, authority) = state
        .tickets
        .authority(Principal::Supervisor {
            session_id: supervisor.id.clone(),
        })
        .await
        .unwrap();
    let (work, start) = prepare_start(
        &service,
        &authority,
        &authority,
        "top-level",
        workspace.clone(),
        Vec::new(),
    );
    let inspect = json!({"action":"inspect","work_id":work});
    let prepare = json!({"action":"prepare_worktree","project_id":project.id,"work_id":work,"repo":workspace.repo,"worktree":workspace.worktree});
    let elsewhere = root.join("other-root");
    std::fs::create_dir(&elsewhere).unwrap();
    state.config.write().await.worktrees.default_root =
        Some(elsewhere.to_string_lossy().into_owned());
    let denied = dispatch(&state, &supervisor, &start, false).await;
    assert!(denied.to_string().contains(&workspace.worktree), "{denied}");
    assert!(
        denied.to_string().contains(elsewhere.to_str().unwrap()),
        "{denied}"
    );
    assert!(denied.to_string().contains(project.id.as_str()), "{denied}");
    let before = project_tool(
        &state,
        &manager,
        "project_manager_work",
        inspect.clone(),
        false,
    )
    .await;
    assert!(before.to_string().contains("not associated"), "{before}");
    let outside = project_tool(
        &state,
        &supervisor,
        "work_project_manager",
        prepare.clone(),
        false,
    )
    .await;
    assert!(
        outside.to_string().contains(elsewhere.to_str().unwrap()),
        "{outside}"
    );
    assert!(state
        .project_store
        .find_workspace_owner_for_path(&workspace.worktree)
        .unwrap()
        .is_none());
    state
        .config
        .write()
        .await
        .worktrees
        .project_roots
        .insert(project.id.to_string(), root.to_string_lossy().into_owned());
    let unrelated = native_work::execution_workspace_at(&root, "unrelated", "second source");
    let mut wrong_checkout = prepare.clone();
    wrong_checkout["worktree"] = json!(unrelated.worktree);
    project_tool(
        &state,
        &supervisor,
        "work_project_manager",
        wrong_checkout,
        false,
    )
    .await;
    assert!(state
        .project_store
        .find_workspace_owner_for_path(&unrelated.worktree)
        .unwrap()
        .is_none());
    assert!(!service
        .published()
        .unwrap()
        .1
        .project
        .links
        .contains_key(&work));
    let selected = project_tool(
        &state,
        &supervisor,
        "work_project_manager",
        prepare.clone(),
        true,
    )
    .await;
    let replay = project_tool(
        &state,
        &supervisor,
        "work_project_manager",
        prepare.clone(),
        true,
    )
    .await;
    assert_eq!(selected, replay);
    let other = state
        .project_store
        .create("Different Project", None)
        .unwrap();
    let mut moved = prepare.clone();
    moved["project_id"] = json!(other.id);
    let refused = project_tool(&state, &supervisor, "work_project_manager", moved, false).await;
    assert!(refused.to_string().contains("already linked"), "{refused}");
    let found = project_tool(&state, &manager, "project_manager_work", inspect, true).await;
    assert_eq!(found["ticket"]["id"], work);
    let workspace: ExecutionWorkspace =
        serde_json::from_value(selected["workspace"].clone()).unwrap();
    let start = service
        .prepare_command(
            &authority,
            "top-level-prepared",
            vec![Operation::Start {
                work_id: work.clone(),
                temp_id: "assignment".into(),
                workspace: Some(workspace),
            }],
        )
        .unwrap();
    state.config.write().await.worktrees.project_roots.clear();
    let denied = dispatch(&state, &supervisor, &start, false).await;
    assert!(
        denied.to_string().contains(elsewhere.to_str().unwrap()),
        "{denied}"
    );
    state
        .config
        .write()
        .await
        .worktrees
        .project_roots
        .insert(project.id.to_string(), root.to_string_lossy().into_owned());
    let started = dispatch(&state, &supervisor, &start, true).await;
    assert!(
        started["receipt"]["ids"]["assignment"].is_string(),
        "{started}"
    );
    let active = project_tool(&state, &supervisor, "work_project_manager", prepare, false).await;
    assert!(active.to_string().contains("unexecuted"), "{active}");
    let request = tokio::time::timeout(WAIT, received.recv())
        .await
        .unwrap()
        .unwrap();
    request
        .reply
        .send(LLMChunk::Token("Checked the fixture.".into()))
        .unwrap();
    state.shutdown().await;
}

#[actix_web::test]
async fn project_manager_creates_a_worker_without_a_ticket_or_worktree() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let (requests, mut received) = mpsc::unbounded_channel();
    let state = web::Data::new(
        Box::pin(host(
            &root,
            Arc::new(LocalProvider {
                requests,
                calls: AtomicUsize::new(0),
                max_requests: 2,
            }),
        ))
        .await,
    );
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let workspace = root.join("plain-project");
    std::fs::create_dir(&workspace).unwrap();
    let project = state
        .project_store
        .create_with_project_path(
            "Direct delegation",
            None,
            workspace.to_string_lossy(),
            Vec::new(),
        )
        .unwrap();
    let opened = owner_post!(
        app,
        &format!("/api/v1/projects/{}/manager", project.id),
        &json!({}),
        StatusCode::OK
    );
    let manager = state
        .storage
        .load_session(opened["session_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    let tool = "project_manager_work";
    let action = json!({
        "action": "create_session",
        "operation_id": uuid::Uuid::new_v4(),
        "title": "Independent inspection",
        "message": "Inspect this project for the release-note checklist.",
    });
    let mut foreign = action.clone();
    foreign["project_id"] = json!("foreign-project");
    project_tool(&state, &manager, tool, foreign, false).await;
    let before = project_tool(&state, &manager, tool, json!({"action":"list"}), true).await;
    assert_eq!(before["board"]["data"]["counts"]["total"], 0);
    let first = project_tool(&state, &manager, tool, action.clone(), true).await;
    assert_eq!(first["action"], "create_session");
    let next = project_tool(&state, &manager, tool, action, true).await;
    assert_eq!(first["target_session_id"], next["target_session_id"]);
    assert_eq!(first["receipt_id"], next["receipt_id"]);
    let id = first["target_session_id"].as_str().unwrap();
    let worker = state.storage.load_session(id).await.unwrap().unwrap();
    assert_eq!(
        worker.project_id_meta().as_deref(),
        Some(project.id.as_str())
    );
    assert_eq!(worker.root_session_id, id);
    assert!(worker.parent_session_id.is_none());
    assert!(worker.supervisor_management.is_none());
    let model = tokio::time::timeout(WAIT, received.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(model.messages.iter().any(|message| message
        .content
        .contains("Inspect this project for the release-note checklist.")));
    let facts = capabilities(&model);
    assert_eq!(facts["role"], "worker", "{facts}");
    assert_eq!(facts["scope"], "project_session");
    assert!(facts.get("project_manager_work").is_none());
    model
        .reply
        .send(LLMChunk::Token("Checked.".into()))
        .unwrap();
    let sessions = project_tool(
        &state,
        &manager,
        tool,
        json!({"action":"list_sessions"}),
        true,
    )
    .await;
    assert_eq!(
        sessions["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|s| s["session_id"] == id)
            .count(),
        1
    );
    let standalone = ticket_links::manager_read(&state, &manager, id).await;
    assert!(standalone["ticket_link"].is_null());
    assert!(standalone["followup_ref"].is_string());
    let after = project_tool(&state, &manager, tool, json!({"action":"list"}), true).await;
    assert_eq!(after["board"]["data"]["counts"]["total"], 0);

    // A published Worker with only a queued first input cannot accept
    // followups. The original task must enter the transcript first.
    let gate = Arc::new(HeldActivation {
        real: None,
        abandon_prepared: false,
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
        calls: AtomicUsize::new(0),
    });
    gate.release.notify_one();
    state.session_activation_router.set_spawner(gate).await;
    let queued = project_tool(
        &state,
        &manager,
        tool,
        json!({"action":"create_session", "operation_id":uuid::Uuid::new_v4(),
            "title":"Waiting for startup", "message":"Original task."}),
        true,
    )
    .await;
    assert_eq!(queued["activation"], "activation_pending", "{queued}");
    let inspection = project_tool(
        &state,
        &manager,
        tool,
        json!({"action":"inspect_sessions","session_ids":[queued["target_session_id"]]}),
        true,
    )
    .await;
    let row = &inspection["sessions"][0];
    assert_eq!(row["followup_blocker"], "first_input_pending", "{row}");
    assert!(row["next_action"].is_null());
    assert_eq!(
        inspection["worker_agenda"],
        json!({"review_result":[], "route_input":[], "inspect_status":[], "wait_for_change":[]})
    );
    assert!(row["followup_ref"].is_null());
    state.shutdown().await;
}

struct CompatibleHistoryProvider(LocalProvider);

#[async_trait::async_trait]
impl LLMProvider for CompatibleHistoryProvider {
    async fn capability_loading_mode(
        &self,
        _: &str,
        _: Option<&str>,
    ) -> bamboo_domain::CapabilityLoadingMode {
        bamboo_domain::CapabilityLoadingMode::StickyFallback
    }

    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
    ) -> Result<LLMStream, LLMError> {
        self.0
            .chat_stream(messages, tools, max_output_tokens, model)
            .await
    }
}

#[actix_web::test]
async fn ordinary_root_cannot_load_supervisor_control_through_discovery() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().canonicalize().unwrap();
    let (send, mut requests) = mpsc::unbounded_channel();
    let provider = Arc::new(CompatibleHistoryProvider(LocalProvider {
        requests: send,
        calls: AtomicUsize::new(0),
        max_requests: 2,
    }));
    let state = web::Data::new(Box::pin(host(&path, provider)).await);
    let mut root = Session::new("ordinary-discovery", native_work::MODEL);
    root.title = "Check scope".into();
    root.title_generated = true;
    root.set_workspace_path_meta(path.to_string_lossy().to_string());
    state.storage.save_session(&root).await.unwrap();
    let app = test::init_service(
        App::new()
            .app_data(state)
            .configure(bamboo_server::configure_routes),
    )
    .await;
    owner_post!(
        app,
        "/api/v1/chat",
        &json!({"session_id":root.id, "message":"Which control tools are available?", "model":native_work::MODEL}),
        StatusCode::ACCEPTED
    );
    let first = tokio::time::timeout(WAIT, requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(capabilities(&first)["role"], "root");
    assert!(!first
        .tools
        .iter()
        .any(|s| s.function.name == "session_control"));
    model_tool(
        first,
        "lookup-supervisor-only",
        "discover_capabilities",
        json!({"query":"session_control","limit":1}),
    );
    let after = tokio::time::timeout(WAIT, requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(after
        .messages
        .iter()
        .any(|m| m.tool_call_id.as_deref() == Some("lookup-supervisor-only")));
    assert!(!after
        .tools
        .iter()
        .any(|s| s.function.name == "session_control"));
    after
        .reply
        .send(LLMChunk::Token("No control port.".into()))
        .unwrap();
}

#[actix_web::test]
async fn project_manager_reads_old_project_sessions_with_an_empty_work_board() {
    const PREVIOUS_MANAGER_PROMPT: &str =
        "You are this Project's Project Manager. Use project_manager_work to list Work and its Sections. If the tool is deferred, discover it by name.";
    let home = tempfile::tempdir().unwrap();
    let path = home.path().canonicalize().unwrap();
    let (send, mut requests) = mpsc::unbounded_channel();
    let provider = Arc::new(CompatibleHistoryProvider(LocalProvider {
        requests: send,
        calls: AtomicUsize::new(0),
        max_requests: 4,
    }));
    let (project_id, manager_id) = {
        let state = web::Data::new(Box::pin(host(&path, provider.clone())).await);
        let workspace = path.join("project");
        std::fs::create_dir(&workspace).unwrap();
        let project = state
            .project_store
            .create_with_project_path(
                "Historical Project",
                None,
                workspace.to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        let other = state.project_store.create("Other Project", None).unwrap();
        let mut old = Session::new("old-project-chat", native_work::MODEL);
        old.title = "Release notes review".into();
        old.set_project_id_meta(project.id.to_string());
        old.set_last_run_status("completed");
        old.add_message(bamboo_domain::Message::system("private system prompt"));
        old.add_message(bamboo_domain::Message::user("Review the release notes."));
        let mut reply = bamboo_domain::Message::assistant_with_reasoning(
            "The release notes were approved.",
            None,
            Some("private model reasoning".into()),
        );
        reply.compressed = true;
        old.add_message(reply);
        let mut hidden = bamboo_domain::Message::assistant("private runtime note", None);
        hidden.metadata = Some(json!({"hidden_from_ui":true}));
        old.add_message(hidden);
        state.storage.save_session(&old).await.unwrap();

        let section = format!("section:{}", uuid::Uuid::new_v4());
        state
            .project_store
            .update(&project.id, project.revision, |project| {
                project.sidebar = Some(bamboo_domain::ProjectSidebar {
                    sections: vec![bamboo_domain::ProjectSidebarSection {
                        id: section.clone(),
                        name: "Documentation".into(),
                        description: None,
                    }],
                    session_sections: BTreeMap::from([(old.id.clone(), Some(section))]),
                    ..Default::default()
                });
                Ok(())
            })
            .unwrap();
        let mut recent = Session::new("recent-project-chat", native_work::MODEL);
        recent.title = "Current discussion".into();
        recent.set_project_id_meta(project.id.to_string());
        state.storage.save_session(&recent).await.unwrap();
        let mut foreign = Session::new("unrelated-project-chat", native_work::MODEL);
        foreign.set_project_id_meta(other.id.to_string());
        foreign.add_message(bamboo_domain::Message::user("outside Project dialogue"));
        state.storage.save_session(&foreign).await.unwrap();
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(bamboo_server::configure_routes),
        )
        .await;
        let manager = owner_post!(
            app,
            &format!("/api/v1/projects/{}/manager", project.id),
            &json!({}),
            StatusCode::OK
        );
        let manager_id = manager["session_id"].as_str().unwrap().to_owned();
        let mut saved_manager = state
            .storage
            .load_session(&manager_id)
            .await
            .unwrap()
            .unwrap();
        saved_manager
            .metadata
            .insert("base_system_prompt".into(), PREVIOUS_MANAGER_PROMPT.into());
        saved_manager
            .messages
            .iter_mut()
            .find(|message| message.role == Role::System)
            .unwrap()
            .content = PREVIOUS_MANAGER_PROMPT.into();
        state.storage.save_session(&saved_manager).await.unwrap();
        drop(app);
        state.shutdown().await;
        (project.id, manager_id)
    };

    let state = web::Data::new(Box::pin(host(&path, provider)).await);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let manager = state
        .storage
        .load_session(&manager_id)
        .await
        .unwrap()
        .unwrap();
    let tool = "project_manager_work";
    let board = project_tool(&state, &manager, tool, json!({"action":"list"}), true).await;
    assert_eq!(board["board"]["data"]["counts"]["total"], 0);
    let denied = json!({"action":"read_session","session_id":"unrelated-project-chat"});
    project_tool(&state, &manager, tool, denied, false).await;
    let selection = project_tool(
        &state,
        &manager,
        tool,
        json!({
            "action":"inspect_sessions","session_ids":["unrelated-project-chat","old-project-chat"]
        }),
        true,
    )
    .await;
    assert_eq!(selection["sessions"][0]["available"], false);
    assert!(selection["sessions"][1]["followup_ref"].is_null());
    assert_eq!(
        selection["sessions"][1]["followup_blocker"],
        "not_project_worker"
    );
    assert!(!selection.to_string().contains("outside Project dialogue"));
    assert!(!selection.to_string().contains("private "));
    worker_followups::grant_batch(&state, &manager);
    let denied = project_tool(&state, &manager, tool, json!({
        "action":"followup_sessions","instructions":(["unrelated-project-chat","old-project-chat"])
            .map(|id|json!({"session_id":id,"target_ref":"invalid","operation_id":uuid::Uuid::new_v4(),"message":"Continue."}))
    }),false).await;
    assert_eq!(denied["results"][0]["code"], "target_unavailable");
    assert_eq!(denied["results"][1]["code"], "not_project_worker");
    let old = state
        .storage
        .load_session("old-project-chat")
        .await
        .unwrap()
        .unwrap();
    project_tool(&state, &old, tool, json!({"action":"list_sessions"}), false).await;

    owner_post!(
        app,
        "/api/v1/chat",
        &json!({
            "session_id": manager_id,
            "message": "Find the old Project chat about release notes and tell me what it decided.",
            "model": native_work::MODEL,
        }),
        StatusCode::ACCEPTED
    );
    let first = tokio::time::timeout(WAIT, requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(first
        .messages
        .iter()
        .any(|message| message.content.contains(PREVIOUS_MANAGER_PROMPT)));
    assert!(
        first
            .messages
            .iter()
            .any(|message| message.content.contains("action=create_session")
                && message.content.contains("without creating a Ticket")),
        "existing Managers must get current guidance without overwriting the saved prompt"
    );
    let facts = capabilities(&first);
    assert_eq!(facts["role"], "project_manager");
    assert_eq!(facts["scope"], "this_project");
    for action in ["list", "start", "create_session", "followup_sessions"] {
        assert_eq!(facts["actions"][action], "callable", "{facts}");
    }
    let schema = first
        .tools
        .iter()
        .find(|schema| schema.function.name == tool)
        .unwrap();
    assert!(schema
        .function
        .description
        .contains("including completed chats without Tickets"));
    state.config.write().await.features.ticket_dispatch = false;
    model_tool(
        first,
        "list-project-chats",
        tool,
        json!({"action":"list_sessions","limit":1}),
    );

    let second = tokio::time::timeout(WAIT, requests.recv())
        .await
        .unwrap()
        .unwrap();
    let routes = capabilities(&second);
    assert_eq!(
        routes["actions"]["start"]["blocked"],
        "ticket_dispatch_disabled"
    );
    assert_eq!(routes["actions"]["list"], "callable");
    assert_eq!(routes["actions"]["create_session"], "callable");
    state.config.write().await.features.ticket_dispatch = true;
    let page = model_tool_result(&second, "list-project-chats");
    assert_eq!(page["project_id"], json!(project_id));
    assert_eq!(page["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(page["sessions"][0]["session_id"], "recent-project-chat");
    assert_eq!(
        page["next_session_cursor"]["session_id"],
        "recent-project-chat"
    );

    // An index entry can retain the previous Project or outlive a deletion
    // between two pages. The continuation must pass both without exposing them.
    let recent = state
        .session_store
        .get_index_entry("recent-project-chat")
        .await
        .unwrap();
    let stale_at = recent.updated_at - chrono::TimeDelta::nanoseconds(1);
    let mut removed = Session::new("removed-project-chat", native_work::MODEL);
    removed.set_project_id_meta(project_id.to_string());
    state.storage.save_session(&removed).await.unwrap();
    let mut deleted_entry = state
        .session_store
        .get_index_entry(&removed.id)
        .await
        .unwrap();
    assert!(state.storage.delete_session(&removed.id).await.unwrap());
    deleted_entry.updated_at = stale_at;
    state
        .session_store
        .edit_session_index_for_test(&removed.id, move |entry| *entry = Some(deleted_entry))
        .await
        .unwrap();
    state
        .session_store
        .edit_session_index_for_test("unrelated-project-chat", move |entry| {
            let entry = entry.as_mut().unwrap();
            entry.project_id = Some(project_id.to_string());
            entry.updated_at = stale_at;
        })
        .await
        .unwrap();
    model_tool(
        second,
        "page-project-chats",
        tool,
        json!({
            "action":"list_sessions","limit":1,"session_cursor":page["next_session_cursor"]
        }),
    );

    let third = tokio::time::timeout(WAIT, requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(capabilities(&third)["actions"]["start"], "callable");
    let page = model_tool_result(&third, "page-project-chats");
    assert_eq!(page["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(page["sessions"][0]["session_id"], "old-project-chat");
    assert_eq!(
        page["sessions"][0]["last_persisted_run_status"],
        "completed"
    );
    assert_eq!(page["sessions"][0]["section"]["name"], "Documentation");
    assert!(page["next_session_cursor"].is_null());
    assert!(!page.to_string().contains("unrelated-project-chat"));
    assert!(!page.to_string().contains("removed-project-chat"));
    model_tool(
        third,
        "read-project-chat",
        tool,
        json!({
            "action":"read_session","session_id":page["sessions"][0]["session_id"]
        }),
    );

    let fourth = tokio::time::timeout(WAIT, requests.recv())
        .await
        .unwrap()
        .unwrap();
    let read = model_tool_result(&fourth, "read-project-chat");
    assert_eq!(read["session"]["title"], "Release notes review");
    let dialogue = read["history"]["messages"].as_array().unwrap();
    assert_eq!(dialogue.len(), 2);
    assert_eq!(dialogue[0]["content"], "Review the release notes.");
    assert_eq!(dialogue[1]["content"], "The release notes were approved.");
    assert!(!read.to_string().contains("private "));
    fourth
        .reply
        .send(LLMChunk::Token("The release notes were approved.".into()))
        .unwrap();
    state.shutdown().await;
}

#[actix_web::test]
async fn existing_project_work_survives_restart_and_dispatches_into_section() {
    project_work_dispatch_after_restart(ProjectWorktreeSetup::Registered).await;
}

#[actix_web::test]
async fn project_work_dispatches_to_a_git_worktree_discovered_under_its_folder() {
    project_work_dispatch_after_restart(ProjectWorktreeSetup::SingleDiscovered).await;
}

#[actix_web::test]
async fn project_manager_lists_choices_and_rejects_out_of_scope_checkouts() {
    project_work_dispatch_after_restart(ProjectWorktreeSetup::MultipleDiscovered).await;
}

#[derive(PartialEq, Eq)]
enum ProjectWorktreeSetup {
    Registered,
    SingleDiscovered,
    MultipleDiscovered,
}

async fn project_work_dispatch_after_restart(setup: ProjectWorktreeSetup) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let home = managed_work_home();
    let path = home.path().canonicalize().unwrap();
    let container = path.join("project-folder");
    std::fs::create_dir(&container).unwrap();
    let workspace = execution_workspace(&container);
    let discover_worktree = setup != ProjectWorktreeSetup::Registered;
    let foreign_project = path.join("project-folder-other");
    let foreign = foreign_project.join("foreign");
    let overlapping_project = container.join("restored-other");
    let overlapping_worktree = overlapping_project.join("overlapping-worktree");
    let second = container.join("another-worktree");
    let detached = container.join("detached-worktree");
    if setup == ProjectWorktreeSetup::MultipleDiscovered {
        std::fs::create_dir(&foreign_project).unwrap();
        std::fs::create_dir(&overlapping_project).unwrap();
        let repo = Path::new(&workspace.repo);
        for (checkout, branch) in [
            (&second, "another"),
            (&foreign, "foreign"),
            (&overlapping_worktree, "overlapping"),
        ] {
            native_work::git(
                repo,
                &["worktree", "add", "-b", branch, checkout.to_str().unwrap()],
            );
        }
        native_work::git(
            repo,
            &["worktree", "add", "--detach", detached.to_str().unwrap()],
        );
        #[cfg(unix)]
        std::os::unix::fs::symlink(&foreign, container.join("foreign-alias")).unwrap();
    }
    let project_path = if discover_worktree {
        assert!(!container.join(".git").exists());
        container.to_str().unwrap().to_owned()
    } else {
        workspace.repo.clone()
    };
    let worktree_binding = WorkspaceBinding {
        path: workspace.worktree.clone(),
        label: None,
        git_common_dir: None,
    };
    let bindings = if discover_worktree {
        Vec::new()
    } else {
        vec![worktree_binding]
    };
    let (send, mut requests) = mpsc::unbounded_channel();
    let provider = Arc::new(LocalProvider {
        requests: send,
        calls: AtomicUsize::new(0),
        max_requests: 8,
    });
    let section = format!("section:{}", uuid::Uuid::new_v4());
    let source_pins = BTreeMap::from([("installation-requirements".into(), "revision-1".into())]);
    let (project_id, manager_id, work_id) = {
        let state = web::Data::new(Box::pin(host(&path, provider.clone())).await);
        let other = if setup == ProjectWorktreeSetup::MultipleDiscovered {
            let other = state
                .project_store
                .create_with_project_path(
                    "Other Project",
                    None,
                    overlapping_project.to_str().unwrap(),
                    vec![],
                )
                .unwrap();
            state
                .project_store
                .update_with_project_path(
                    &other.id,
                    other.revision,
                    foreign_project.to_str().unwrap(),
                    |_| Ok(()),
                )
                .unwrap()
        } else {
            state.project_store.create("Other Project", None).unwrap()
        };
        let project = state
            .project_store
            .create_with_project_path(
                "Project Manager acceptance",
                Some("Project description fixture for the installation project".into()),
                project_path.clone(),
                bindings,
            )
            .unwrap();
        state
            .project_store
            .update(&project.id, project.revision, |project| {
                project.sidebar = Some(bamboo_domain::ProjectSidebar {
                    sections: vec![
                        bamboo_domain::ProjectSidebarSection {
                            id: format!("section:{}", uuid::Uuid::new_v4()),
                            name: "Testing".into(),
                            description: Some("Unrelated Section description fixture".into()),
                        },
                        bamboo_domain::ProjectSidebarSection {
                            id: section.clone(),
                            name: "Documentation".into(),
                            description: Some("Documentation Section description fixture".into()),
                        },
                    ],
                    ..Default::default()
                });
                Ok(())
            })
            .unwrap();
        let (service, owner) = state
            .tickets
            .authority(Principal::User {
                user_id: "host-owner".into(),
            })
            .await
            .unwrap();
        let command = service
            .prepare_command(
                &owner,
                "manager-existing-work",
                vec![
                    Operation::Create {
                        temp_id: "work".into(),
                        kind: TicketKind::Work,
                        parent: None,
                        contract: Contract {
                            title: "Installation documentation".into(),
                            objective: "Prepare an installation acceptance checklist.".into(),
                            constraints: vec!["Cover a fresh installation on macOS ARM64.".into()],
                            acceptance: vec!["List the proposed installation checks.".into()],
                            allowed_tools: BTreeSet::from(["Task".into()]),
                            user_acceptance_required: true,
                        },
                        depends_on: BTreeSet::new(),
                    },
                    Operation::AssociateProject {
                        ticket_id: "work".into(),
                        project_id: project.id.clone(),
                    },
                ],
            )
            .unwrap();
        let work_id = service.work_update(&owner, &command).unwrap().ids["work"].clone();
        let current_project = state.project_store.get(&project.id).unwrap();
        let work = service.published().unwrap().1.tickets[&work_id].clone();
        let adopt_context = service
            .prepare_command(
                &owner,
                "project-manager-initial-adopted-context",
                vec![Operation::SetProjectContext {
                    work_id: work_id.clone(),
                    context: ProjectContextSnapshot {
                        project_id: project.id.clone(),
                        project_revision: current_project.revision,
                        resource_revision: current_project.resource_revision,
                        workspace_binding: current_project
                            .workspace_bindings
                            .first()
                            .cloned()
                            .unwrap_or_else(|| WorkspaceBinding {
                                path: project_path.clone(),
                                label: None,
                                git_common_dir: None,
                            }),
                        contract_revision: work.contract_revision,
                        contract: work.contract,
                        sources: source_pins.clone(),
                    },
                }],
            )
            .unwrap();
        state
            .tickets
            .update(owner.principal().clone(), &adopt_context)
            .await
            .unwrap();
        let mut ordinary = Session::new("ordinary-project-session", native_work::MODEL);
        ordinary.set_project_id_meta(project.id.to_string());
        state.storage.save_session(&ordinary).await.unwrap();
        let ordinary = state
            .storage
            .load_session(&ordinary.id)
            .await
            .unwrap()
            .unwrap();
        assert!(!ordinary.allows_model_tool_execution("project_manager_work"));
        assert!(!ordinary.allows_model_tool_execution("work_project_manager"));
        project_tool(
            &state,
            &ordinary,
            "project_manager_work",
            json!({"action":"list"}),
            false,
        )
        .await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(bamboo_server::configure_routes),
        )
        .await;
        let manager = owner_post!(
            app,
            &format!("/api/v1/projects/{}/manager", project.id),
            &json!({}),
            StatusCode::OK
        );
        let manager_id = manager["session_id"].as_str().unwrap().to_owned();
        let manager_session = state
            .storage
            .load_root_authority(&manager_id)
            .await
            .unwrap()
            .unwrap();
        for project_id in [Value::Null, json!(other.id)] {
            let response = test::call_service(
                &app,
                test::TestRequest::patch()
                    .uri(&format!("/api/v1/sessions/{manager_id}"))
                    .insert_header(("If-Match", manager_session.metadata_version.to_string()))
                    .set_json(json!({ "project_id": project_id }))
                    .peer_addr("127.0.0.1:5700".parse().unwrap())
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::CONFLICT);
            let body: Value = test::read_body_json(response).await;
            assert_eq!(body["error"]["code"], "project_manager_membership_fixed");
        }
        drop(app);
        state.shutdown().await;
        if setup == ProjectWorktreeSetup::MultipleDiscovered {
            // The supported backup recovery path can restore the old nested root
            // after another Project has registered the outer directory.
            std::fs::write(state.project_store.paths().manifest_path(&other.id), b"{").unwrap();
            let restored = state.project_store.get(&other.id).unwrap();
            assert_eq!(
                restored.project_path.as_deref(),
                overlapping_project.to_str()
            );
            let error = state
                .project_store
                .find_workspace_owner_for_path(overlapping_worktree.to_str().unwrap())
                .unwrap_err();
            assert!(error.to_string().contains("multiple project bindings"));
        }
        (project.id, manager_id, work_id)
    };
    let state = web::Data::new(Box::pin(host(&path, provider.clone())).await);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let manager = owner_post!(
        app,
        &format!("/api/v1/projects/{project_id}/manager"),
        &json!({}),
        StatusCode::OK
    );
    assert_eq!(manager["session_id"], manager_id);
    let manager = state
        .storage
        .load_session(&manager_id)
        .await
        .unwrap()
        .unwrap();
    assert!(manager.messages.iter().any(|message| message
        .content
        .contains("You are this Project's Project Manager")));
    let view = project_tool(
        &state,
        &manager,
        "project_manager_work",
        json!({"action":"list"}),
        true,
    )
    .await;
    assert_eq!(view["board"]["data"]["rows"][0]["ticket"]["id"], work_id);
    assert_eq!(view["sections"][1]["id"], section);
    let mut start = json!({
        "action": "start",
        "expected_record_revision": view["board"]["data"]["rows"][0]["ticket"]["record_revision"],
        "operation_id": uuid::Uuid::new_v4(),
        "work_id": work_id,
        "section_id": section,
    });
    if setup == ProjectWorktreeSetup::MultipleDiscovered {
        let page = project_tool(
            &state,
            &manager,
            "project_manager_work",
            json!({"action":"list_worktrees", "limit":1}),
            true,
        )
        .await;
        assert_eq!(page["worktrees"].as_array().unwrap().len(), 1);
        assert_eq!(page["worktrees"][0]["path"], json!(second));
        let page = project_tool(
            &state,
            &manager,
            "project_manager_work",
            json!({"action":"list_worktrees", "offset":page["next_offset"]}),
            true,
        )
        .await;
        assert_eq!(page["worktrees"].as_array().unwrap().len(), 1);
        assert_eq!(page["worktrees"][0]["path"], workspace.worktree);
        assert!(page["next_offset"].is_null());
        assert_eq!(page["inventory_incomplete"], false);

        let mut invalid_choices = vec![
            Value::Null,
            json!(project_path),
            json!(workspace.repo),
            json!(foreign),
            json!(overlapping_worktree),
            json!(detached),
        ];
        #[cfg(unix)]
        invalid_choices.push(json!(container.join("foreign-alias")));
        for invalid in invalid_choices {
            let mut request = start.clone();
            request["worktree"] = invalid;
            let refused =
                project_tool(&state, &manager, "project_manager_work", request, false).await;
            let error = refused["error"].as_str().unwrap();
            assert!(error.contains("resource_blocked"), "{error}");
            assert!(error.contains("list_worktrees"), "{error}");
        }
        start["worktree"] = json!(workspace.worktree);
    }
    let mut outside = start.clone();
    outside["work_id"] = json!("another-project-ticket");
    project_tool(&state, &manager, "project_manager_work", outside, false).await;
    let mut ungrouped = start.clone();
    ungrouped["section_id"] = Value::Null;
    let refused = project_tool(&state, &manager, "project_manager_work", ungrouped, false).await;
    assert!(refused["error"]
        .as_str()
        .unwrap()
        .contains("Project Section"));
    owner_post!(
        app,
        "/api/v1/chat",
        &json!({
            "session_id": manager.id,
            "message": format!("Start Work {work_id}. Choose an existing Section based on the card."),
            "model": native_work::MODEL,
        }),
        StatusCode::ACCEPTED
    );
    let intake = tokio::time::timeout(WAIT, requests.recv())
        .await
        .expect("Project Manager model request")
        .unwrap();
    assert!(intake.messages.iter().any(|message| message
        .content
        .contains("You are this Project's Project Manager")));
    assert!(!intake
        .tools
        .iter()
        .any(|tool| matches!(tool.function.name.as_str(), "Bash" | "work_dispatch")));
    let intake = discover_project_tool(&mut requests, intake, "project_manager_work").await;
    model_tool(
        intake,
        "inspect-project-ticket",
        "project_manager_work",
        json!({"action":"inspect", "work_id":work_id}),
    );
    let routing = tokio::time::timeout(WAIT, requests.recv())
        .await
        .expect("Project Manager model request with the original Work")
        .unwrap();
    let details = model_tool_result(&routing, "inspect-project-ticket");
    assert_eq!(details["ticket"]["id"], work_id);
    assert!(details["execution"]["current"].is_null());
    assert_eq!(details["execution"]["history"], json!([]));
    assert_eq!(
        details["ticket"]["contract"]["title"],
        "Installation documentation"
    );
    assert!(details["sections"]
        .as_array()
        .unwrap()
        .iter()
        .any(|choice| choice["id"] == section && choice["name"] == "Documentation"));
    let dispatch = project_dispatch::Dispatch {
        state: &state,
        provider: &provider,
        calls_before_start: provider.calls.load(Ordering::SeqCst),
        manager: &manager_id,
        work: &work_id,
        section: &section,
    };
    model_tool(
        routing,
        "start-project-ticket",
        "project_manager_work",
        start.clone(),
    );
    let first = dispatch.next(&mut requests, "manager or worker").await;
    let manager_first = first
        .messages
        .iter()
        .any(|message| message.tool_call_id.as_deref() == Some("start-project-ticket"));
    if manager_first {
        let result = model_tool_result(&first, "start-project-ticket");
        assert_eq!(result["errors"], json!([]), "{result}");
    }
    let remaining = if manager_first { "worker" } else { "manager" };
    let second = dispatch.next(&mut requests, remaining).await;
    let (routed, worker) = if manager_first {
        (first, second)
    } else {
        (second, first)
    };
    let launch = model_tool_result(&routed, "start-project-ticket");
    assert_eq!(launch["errors"], json!([]));
    routed
        .reply
        .send(LLMChunk::Token("The original Work is dispatched.".into()))
        .unwrap();
    let manager = state
        .storage
        .load_session(&manager_id)
        .await
        .unwrap()
        .unwrap();
    let replay = project_tool(
        &state,
        &manager,
        "project_manager_work",
        start.clone(),
        true,
    )
    .await;
    assert_eq!(launch["receipt"], replay["receipt"]);
    let assignment_id = launch["receipt"]["ids"]["assignment"].as_str().unwrap();
    let (service, owner) = state
        .tickets
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    assert_local_worker_tools(&worker.tools, &["Task"]);
    assert!(!worker.messages.iter().any(|message| message
        .content
        .contains("You are this Project's Project Manager")));
    for expected in [
        "Project description fixture for the installation project",
        "Current Section: Documentation",
        "Documentation Section description fixture",
    ] {
        assert!(
            worker
                .messages
                .iter()
                .any(|message| message.content.contains(expected)),
            "{expected}"
        );
    }
    assert!(!worker.messages.iter().any(|message| message
        .content
        .contains("Unrelated Section description fixture")));
    let snapshot = service.published().unwrap().1;
    assert_eq!(snapshot.assignments.len(), 1);
    let adopted = &snapshot.project.contexts[&snapshot.project.assignment_contexts[assignment_id]];
    assert_eq!(adopted.sources, source_pins);
    assert_eq!(adopted.workspace_binding.path, workspace.worktree);
    let receipt = snapshot.assignments[assignment_id]
        .runtime
        .as_ref()
        .unwrap();
    let session = state
        .storage
        .load_session(&receipt.session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(session.kind, SessionKind::Root);
    assert_eq!(
        session.workspace_path_meta().as_deref(),
        Some(workspace.worktree.as_str())
    );
    assert_eq!(
        session.project_id_meta().as_deref(),
        Some(project_id.as_str())
    );
    ticket_links::running(
        &state,
        &manager,
        &session,
        &work_id,
        assignment_id,
        &receipt.run_id,
    )
    .await;
    let manifest = state.project_store.get(&project_id).unwrap();
    if discover_worktree {
        assert!(manifest.workspace_bindings.is_empty());
        assert_eq!(
            manifest.project_path.as_deref(),
            Some(project_path.as_str())
        );
    }
    assert_eq!(
        manifest.sidebar.unwrap().session_sections[&session.id].as_deref(),
        Some(section.as_str())
    );
    assert_eq!(
        manifest.sidebar_section_bindings[&session.id].root_birth_token,
        session.root_mode_birth_token()
    );
    worker.reply.send(LLMChunk::ToolCalls(vec![ToolCall {
        id: "project-worker-task".into(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: "Task".into(),
            arguments: json!({"tasks":[{"id":"done","content":"Prepare installation checks","status":"completed"}]}).to_string(),
        },
    }])).unwrap();
    let completion = tokio::time::timeout(WAIT, requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(completion
        .messages
        .iter()
        .any(
            |message| message.tool_call_id.as_deref() == Some("project-worker-task")
                && message.tool_success == Some(true)
        ));
    completion
        .reply
        .send(LLMChunk::Token(RESULT.into()))
        .unwrap();

    let submission_id = tokio::time::timeout(WAIT, async {
        loop {
            if let Some(id) = &service.published().unwrap().1.tickets[&work_id].current_submission {
                break id.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("result published to the original Work");
    let other =
        ticket_links::submitted(&state, &manager, &work_id, &session.id, &submission_id).await;
    let facts = service
        .work_submission_facts(&owner, &work_id, &submission_id, None)
        .unwrap()
        .data;
    assert_eq!(facts.assignment.id, assignment_id);
    assert_eq!(
        service.published().unwrap().1.tickets[&work_id].state,
        WorkState::Submitted
    );
    assert_eq!(
        facts.submission.artifacts[0].sha256,
        content_hash(RESULT.as_bytes())
    );
    let card = owner_post!(
        app,
        "/api/v1/tickets/inspect",
        &json!({"ids":[work_id],"sections":["submissions"],"depth":0,"budget_bytes":65536,"fixed_commit":null}),
        StatusCode::OK
    );
    assert_eq!(card["data"][0]["ticket"]["id"], work_id);
    assert_eq!(card["data"][0]["submissions"][0]["id"], submission_id);
    let base_contract = service.published().unwrap().1.tickets[&work_id]
        .contract
        .clone();
    let populate = service
        .prepare_command(
            &owner,
            "project-manager-paginated-board",
            (0..24)
                .flat_map(|index| {
                    let temp = format!("paged-{index}");
                    let mut contract = base_contract.clone();
                    contract.title = format!("Paged Work {index}");
                    [
                        Operation::Create {
                            temp_id: temp.clone(),
                            kind: TicketKind::Work,
                            parent: None,
                            contract,
                            depends_on: BTreeSet::new(),
                        },
                        Operation::AssociateProject {
                            ticket_id: temp,
                            project_id: project_id.clone(),
                        },
                    ]
                })
                .collect(),
        )
        .unwrap();
    service.work_update(&owner, &populate).unwrap();
    let first = project_tool(
        &state,
        &manager,
        "project_manager_work",
        json!({"action":"list"}),
        true,
    )
    .await;
    assert_eq!(first["board"]["data"]["rows"].as_array().unwrap().len(), 24);
    let next = project_tool(&state, &manager, "project_manager_work",
        json!({"action":"list", "cursor":first["board"]["next_cursor"], "fixed_commit":first["board"]["snapshot"]["commit"]}), true).await;
    assert_eq!(next["board"]["data"]["rows"].as_array().unwrap().len(), 1);
    assert_eq!(next["board"]["snapshot"], first["board"]["snapshot"]);
    assert!(next["board"]["next_cursor"].is_null());
    let supervisor = state
        .storage
        .load_root_authority(bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID)
        .await
        .unwrap()
        .unwrap();
    let inspected = project_tool(
        &state,
        &supervisor,
        "work_project_manager",
        json!({"action":"inspect","project_id":project_id,"cursor":first["board"]["next_cursor"],
             "fixed_commit":first["board"]["snapshot"]["commit"]}),
        true,
    )
    .await;
    assert_eq!(inspected["board"], next["board"]);

    if setup == ProjectWorktreeSetup::Registered {
        let foreign = owner_post!(
            app,
            &format!("/api/v1/projects/{other}/manager"),
            &json!({}),
            StatusCode::OK
        );
        let foreign = state
            .storage
            .load_root_authority(foreign["session_id"].as_str().unwrap())
            .await
            .unwrap()
            .unwrap();
        let row = ticket_links::manager_read(&state, &foreign, &session.id).await;
        assert_eq!(row["available"], false);
        assert!(row["ticket_link"].is_null());
        let denied = project_tool(
            &state,
            &foreign,
            "project_manager_work",
            json!({"action":"inspect","work_id":work_id}),
            false,
        )
        .await;
        assert!(!denied.to_string().contains(&session.id));

        let reject = service
            .prepare_command(
                &owner,
                "reject-for-reassignment",
                vec![Operation::Reject {
                    work_id: work_id.clone(),
                    submission_id: submission_id.clone(),
                    reason: "Request a new attempt".into(),
                }],
            )
            .unwrap();
        service.work_update(&owner, &reject).unwrap();
        ticket_links::reassigned(
            &state,
            &manager,
            &session,
            &submission_id,
            start,
            &mut requests,
        )
        .await;
    }

    let deleted = test::call_service(
        &app,
        test::TestRequest::delete()
            .uri(&format!("/api/v1/sessions/{manager_id}"))
            .peer_addr("127.0.0.1:5700".parse().unwrap())
            .to_request(),
    )
    .await;
    assert_eq!(deleted.status(), StatusCode::OK);
    let uri = format!("/api/v1/projects/{project_id}/manager");
    let (left, right) = tokio::join!(
        async { owner_post!(app, &uri, &json!({}), StatusCode::OK) },
        async { owner_post!(app, &uri, &json!({}), StatusCode::OK) },
    );
    assert_eq!(left["session_id"], right["session_id"]);
    assert_ne!(left["session_id"], manager_id);
    assert!(state
        .storage
        .load_root_authority(&manager_id)
        .await
        .unwrap()
        .is_none());
    let replacement = state
        .storage
        .load_root_authority(left["session_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        replacement.project_id_meta().as_deref(),
        Some(project_id.as_str())
    );
    drop(app);
    state.shutdown().await;
}

#[actix_web::test]
async fn ordinary_project_session_drafts_work_through_the_named_ticket_creator() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let home = tempfile::tempdir().unwrap();
    let path = home.path().canonicalize().unwrap();
    let workspace = execution_workspace(&path);
    let (send, mut requests) = mpsc::unbounded_channel();
    let provider = Arc::new(LocalProvider {
        requests: send,
        calls: AtomicUsize::new(0),
        max_requests: 8,
    });
    let draft_report = json!({
        "status": "draft",
        "title": "Installation documentation",
        "objective": "Prepare an installation acceptance checklist",
        "acceptance": ["List the proposed installation checks"],
        "facts": ["The target is macOS ARM64."],
        "decisions": ["Cover fresh installations."],
        "open_questions": [],
    });
    let state = web::Data::new(Box::pin(host(&path, provider.clone())).await);
    let project = state
        .project_store
        .create_with_project_path(
            "Project Manager acceptance",
            Some("Project description fixture for the installation project".into()),
            workspace.repo.clone(),
            vec![WorkspaceBinding {
                path: workspace.worktree.clone(),
                label: None,
                git_common_dir: None,
            }],
        )
        .unwrap();
    let mut ordinary = Session::new("reporter", native_work::MODEL);
    ordinary.title = "Installation planning".into();
    ordinary.title_generated = true;
    ordinary.set_project_id_meta(project.id.to_string());
    ordinary.set_workspace_path_meta(workspace.repo.clone());
    ordinary.add_message(Message::user(
        "Use macOS ARM64 and cover a fresh installation.",
    ));
    ordinary.add_message(Message::assistant("I will use that scope.", None));
    state.storage.save_session(&ordinary).await.unwrap();
    let ordinary = state
        .storage
        .load_session(&ordinary.id)
        .await
        .unwrap()
        .unwrap();
    assert!(!ordinary
        .messages
        .iter()
        .any(|message| message.content.contains("Project Manager")));
    assert!(!ordinary.allows_model_tool_execution("project_manager_work"));
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    owner_post!(
        app,
        "/api/v1/chat",
        &json!({"session_id": ordinary.id, "message":"We should follow up separately on the installation acceptance checklist.", "model":native_work::MODEL}),
        StatusCode::ACCEPTED
    );
    let admission = tokio::time::timeout(WAIT, requests.recv())
        .await
        .expect("ordinary Project model request")
        .unwrap();
    assert!(admission.messages.iter().any(|message| message
        .content
        .contains("Project description fixture for the installation project")));
    assert!(!admission
        .messages
        .iter()
        .any(|message| message.content.contains("Section description fixture")));
    assert!(!admission.messages.iter().any(|message| message
        .content
        .contains("You are this Project's Project Manager")));
    assert_eq!(
        admission
            .messages
            .iter()
            .filter(|message| {
                message
                    .content
                    .contains("For work needing separate tracking")
            })
            .count(),
        1,
        "the ordinary Project turn gets one concise Ticket Creator cue"
    );
    assert!(!admission.tools.iter().any(|tool| matches!(
        tool.function.name.as_str(),
        "project_manager_work" | "project_ticket_create"
    )));
    let facts = capabilities(&admission);
    assert_eq!(facts["role"], "root");
    assert_eq!(facts["scope"], "project_session");
    assert!(facts.get("project_manager_work").is_none());
    assert!(facts.get("actions").is_none());
    let admission = discover_project_tool(&mut requests, admission, "SubAgent").await;
    assert_eq!(capabilities(&admission)["SubAgent.create"], "callable");
    model_tool(
        admission,
        "launch-ticket-creator",
        "SubAgent",
        json!({"role":"ticket-creator","message":"Draft the installation acceptance checklist follow-up."}),
    );
    let first = tokio::time::timeout(WAIT, requests.recv())
        .await
        .expect("SubAgent launch or Child request")
        .unwrap();
    let second = tokio::time::timeout(WAIT, requests.recv())
        .await
        .expect("SubAgent launch and Child request")
        .unwrap();
    let (launched, creator) = if first
        .messages
        .iter()
        .any(|message| message.tool_call_id.as_deref() == Some("launch-ticket-creator"))
    {
        (first, second)
    } else {
        (second, first)
    };
    let launch = model_tool_result(&launched, "launch-ticket-creator");
    let child_id = launch["actor_id"].as_str().expect("creator actor");
    assert!(creator.messages.iter().any(|message| {
        message.role == Role::System && message.content.contains("Create one Work draft")
    }));
    assert!(creator
        .messages
        .iter()
        .any(|message| message.content.contains("macOS ARM64")));
    assert!(!creator
        .messages
        .iter()
        .any(|message| message.content.contains("description fixture")));
    assert!(
        creator.tools.is_empty(),
        "Creator receives only drafting context"
    );
    model_tool(
        launched,
        "await-ticket-creator",
        "SubAgent",
        json!({"intent":"wait","target":child_id}),
    );
    creator
        .reply
        .send(LLMChunk::Token(draft_report.to_string()))
        .unwrap();
    let drafted = tokio::time::timeout(WAIT, requests.recv())
        .await
        .expect("Project model request after the Host saves the draft")
        .unwrap();
    assert!(drafted
        .messages
        .iter()
        .any(|message| message.content.contains("ticket_draft")));
    drafted
        .reply
        .send(LLMChunk::Token("Draft recorded.".into()))
        .unwrap();
    let ordinary = state
        .storage
        .load_session(&ordinary.id)
        .await
        .unwrap()
        .unwrap();
    project_tool(
        &state,
        &ordinary,
        "project_manager_work",
        json!({"action":"list"}),
        false,
    )
    .await;
    let (service, _) = state
        .tickets
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    let snapshot = service.published().unwrap().1;
    assert_eq!(snapshot.tickets.len(), 1);
    let work_id = snapshot.tickets.keys().next().unwrap().clone();
    assert_eq!(snapshot.project.links[&work_id], project.id);
    assert_eq!(snapshot.tickets[&work_id].state, WorkState::Draft);
    let brief = snapshot.tickets[&work_id].draft_brief.as_ref().unwrap();
    assert_eq!(brief.source_session_id, ordinary.id);
    assert!(brief.sources.len() >= 2);
    assert!(snapshot.assignments.is_empty());
    drop(app);
    state.shutdown().await;
}

#[actix_web::test]
async fn owner_binds_an_existing_project_session_and_submits_from_its_next_run() {
    existing_session_work_runs_under_its_original_identity(RootThinkingMode::Standard, false).await;
}

#[actix_web::test]
async fn owner_binds_an_existing_ultra_session_and_submits_from_its_next_run() {
    existing_session_work_runs_under_its_original_identity(RootThinkingMode::Ultra, false).await;
}

#[actix_web::test]
async fn owner_binding_reports_failed_admission_even_with_the_prior_run_id() {
    existing_session_work_runs_under_its_original_identity(RootThinkingMode::Standard, true).await;
}

async fn existing_session_work_runs_under_its_original_identity(
    thinking_mode: RootThinkingMode,
    admission_failure: bool,
) {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().canonicalize().unwrap();
    let workspace = execution_workspace(&path);
    let retained_file = std::path::Path::new(&workspace.worktree).join("already-in-progress.txt");
    std::fs::write(&retained_file, "ordinary session progress").unwrap();
    let (send, mut requests) = mpsc::unbounded_channel();
    let provider = Arc::new(LocalProvider {
        requests: send,
        calls: AtomicUsize::new(0),
        max_requests: 4,
    });
    let state = web::Data::new(host(&path, provider.clone()).await);
    let project = state
        .project_store
        .create_with_project_path(
            "Existing Work execution Session",
            None,
            workspace.repo.clone(),
            vec![WorkspaceBinding {
                path: workspace.worktree.clone(),
                label: None,
                git_common_dir: None,
            }],
        )
        .unwrap();
    let mut ordinary = Session::new("existing-project-conversation", native_work::MODEL);
    ordinary
        .set_root_orchestration_only(thinking_mode == RootThinkingMode::Ultra)
        .unwrap();
    ordinary.title = "Existing planning conversation".into();
    ordinary.title_generated = true;
    ordinary.task_list = Some(bamboo_domain::TaskList {
        session_id: ordinary.id.clone(),
        title: "Previous ordinary Task plan".into(),
        items: vec![bamboo_domain::TaskItem {
            id: "previous".into(),
            description: "An item from the ordinary Session".into(),
            status: bamboo_domain::TaskItemStatus::Completed,
            ..Default::default()
        }],
        created_at: ordinary.created_at,
        updated_at: ordinary.created_at,
    });
    ordinary.set_task_list_version_meta("17");
    ordinary.set_project_id_meta(project.id.to_string());
    ordinary.set_workspace_path_meta(workspace.worktree.clone());
    ordinary.model_ref = Some(bamboo_domain::ProviderModelRef::new(
        "openai",
        native_work::MODEL,
    ));
    state.storage.save_session(&ordinary).await.unwrap();
    let ordinary = state
        .storage
        .load_session(&ordinary.id)
        .await
        .unwrap()
        .unwrap();
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let (service, owner) = state
        .tickets
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    let create = service
        .prepare_command(
            &owner,
            "existing-session-work",
            vec![
                Operation::Create {
                    temp_id: "work".into(),
                    kind: TicketKind::Work,
                    parent: None,
                    contract: Contract {
                        title: "Verify the existing solution".into(),
                        objective: "Review the solution in the Project worktree".into(),
                        acceptance: vec!["Report the verification result".into()],
                        constraints: Vec::new(),
                        allowed_tools: BTreeSet::from(["Task".into()]),
                        user_acceptance_required: true,
                    },
                    depends_on: BTreeSet::new(),
                },
                Operation::AssociateProject {
                    ticket_id: "work".into(),
                    project_id: project.id.clone(),
                },
            ],
        )
        .unwrap();
    let work_id = service.work_update(&owner, &create).unwrap().ids["work"].clone();
    let bind = json!({
        "operation_id": uuid::Uuid::new_v4(),
        "project_id": project.id,
        "work_id": work_id,
        "expected_record_revision": service.published().unwrap().1.tickets[&work_id].record_revision,
        "session_id": ordinary.id,
        "session_created_at": ordinary.created_at
    });
    let endpoint = "/api/v1/tickets/bind-work-session";

    owner_post!(
        app,
        "/api/v1/chat",
        &json!({"session_id": ordinary.id, "message": "Keep the original planning detail", "model": native_work::MODEL}),
        StatusCode::ACCEPTED
    );
    let prior_request = tokio::time::timeout(WAIT, requests.recv())
        .await
        .unwrap()
        .unwrap();
    owner_post!(app, endpoint, &bind, StatusCode::LOCKED);
    assert!(service.published().unwrap().1.assignments.is_empty());
    prior_request
        .reply
        .send(LLMChunk::Token("Original planning answer.".into()))
        .unwrap();
    let prior_run = tokio::time::timeout(WAIT, async {
        loop {
            if !state
                .session_activation_router
                .has_activation_owner_or_reservation(&ordinary.id)
                .await
            {
                let session = state
                    .storage
                    .load_session(&ordinary.id)
                    .await
                    .unwrap()
                    .unwrap();
                if session.last_run_status().as_deref() == Some("completed") {
                    break session.agent_runtime_state.unwrap().run_id;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("ordinary session must finish its first real Run");

    let mut stale = bind.clone();
    stale["session_created_at"] = json!(ordinary.created_at - chrono::Duration::seconds(1));
    owner_post!(app, endpoint, &stale, StatusCode::FORBIDDEN);
    assert!(service.published().unwrap().1.assignments.is_empty());

    if admission_failure {
        let gate = Arc::new(HeldActivation {
            real: Some(state.child_completion_coordinator.clone()),
            abandon_prepared: false,
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            calls: AtomicUsize::new(0),
        });
        state
            .session_activation_router
            .set_spawner(gate.clone())
            .await;
        let worktree_git = std::path::Path::new(&workspace.worktree).join(".git");
        let moved_git = worktree_git.with_file_name("held-fixture-git");
        let invalidate_worktree = async {
            tokio::time::timeout(WAIT, gate.entered.notified())
                .await
                .unwrap();
            std::fs::rename(&worktree_git, &moved_git).unwrap();
            gate.release.notify_one();
        };
        let (published, ()) = tokio::join!(
            async { owner_post!(app, endpoint, &bind, StatusCode::OK) },
            invalidate_worktree,
        );
        let assignment_id = published["receipt"]["ids"]["assignment"].as_str().unwrap();
        let failed = tokio::time::timeout(WAIT, async {
            loop {
                let session = state
                    .storage
                    .load_session(&ordinary.id)
                    .await
                    .unwrap()
                    .unwrap();
                if session.last_run_status().as_deref() == Some("error") {
                    break session;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("changed worktree should fail the prepared Run before Work admission");
        assert_eq!(
            failed.agent_runtime_state.as_ref().unwrap().run_id,
            prior_run
        );
        let snapshot = service.published().unwrap().1;
        let assignment = &snapshot.assignments[assignment_id];
        assert!(assignment.runtime.is_none());
        let observation = ticket_links::supervisor_read(&state, &ordinary.id).await;
        assert!(observation["ticket_link"].is_null());
        assert_eq!(observation["followup_blocker"], "tracked_work");
        assert!(matches!(
            state
                .tickets
                .query_dispatch(&assignment.dispatch_key)
                .await
                .unwrap(),
            ticket_runtime::DispatchObservation::OutcomeUnknown { receipt: None, .. }
        ));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        std::fs::rename(&moved_git, &worktree_git).unwrap();
        drop(app);
        state.shutdown().await;
        return;
    }

    let published = owner_post!(app, endpoint, &bind, StatusCode::OK);
    assert_eq!(published["errors"], json!([]), "{published}");
    let assignment_id = published["receipt"]["ids"]["assignment"].as_str().unwrap();
    let request = match tokio::time::timeout(WAIT, requests.recv()).await {
        Ok(Some(request)) => request,
        _ => {
            let session = state
                .storage
                .load_session(&ordinary.id)
                .await
                .unwrap()
                .unwrap();
            panic!(
                "Work did not reach original Session: {published}; {:?}",
                session.last_run_error()
            )
        }
    };
    assert!(request
        .messages
        .iter()
        .any(|message| message.content.contains("Original planning answer.")));
    assert!(request
        .messages
        .iter()
        .any(|message| message.content.contains(&work_id)));
    assert_local_worker_tools(&request.tools, &["Task"]);
    let snapshot = service.published().unwrap().1;
    let assignment = &snapshot.assignments[assignment_id];
    let receipt = assignment.runtime.clone().unwrap();
    assert_eq!(assignment.state, AssignmentState::Running);
    assert_eq!(receipt.session_id, ordinary.id);
    assert_ne!(receipt.run_id, prior_run);
    let link = ticket_links::supervisor_read(&state, &ordinary.id).await;
    assert_eq!(
        link["ticket_link"]["execution_kind"], "bound_root",
        "{link}"
    );
    assert_eq!(link["ticket_link"]["run_id"], receipt.run_id);
    assert_eq!(link["ticket_link"]["ticket_id"], work_id);
    assert_eq!(
        owner_post!(app, endpoint, &bind, StatusCode::OK)["receipt"],
        published["receipt"],
    );
    owner_post!(app, endpoint, &stale, StatusCode::CONFLICT);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);

    model_tool(
        request,
        "existing-work-task",
        "Task",
        json!({"tasks":[{"id":"check","content":"Review the original result","status":"completed"}]}),
    );
    let reply = tokio::time::timeout(WAIT, requests.recv())
        .await
        .unwrap()
        .unwrap();
    let task = reply
        .messages
        .iter()
        .find(|msg| msg.tool_call_id.as_deref() == Some("existing-work-task"))
        .unwrap();
    assert_eq!(task.tool_success, Some(true), "{}", task.content);
    reply.reply.send(LLMChunk::Token(RESULT.into())).unwrap();
    let submitted = tokio::time::timeout(WAIT, async {
        loop {
            let snapshot = service.published().unwrap().1;
            if let Some(submission) = &snapshot.tickets[&work_id].current_submission {
                break submission.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("original Session's Run must submit to the chosen Work");
    let facts = service
        .work_submission_facts(&owner, &work_id, &submitted, None)
        .unwrap()
        .data;
    assert!(facts.assignment.process_stopped);
    assert_eq!(
        facts.submission.artifacts[0].sha256,
        content_hash(RESULT.as_bytes())
    );
    assert_eq!(
        service.published().unwrap().1.tickets[&work_id].state,
        WorkState::Submitted
    );
    let saved = state
        .storage
        .load_session(&ordinary.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.created_at, ordinary.created_at);
    assert_eq!(saved.title, ordinary.title);
    assert_eq!(saved.workspace_path_meta(), ordinary.workspace_path_meta());
    assert_eq!(saved.model_ref, ordinary.model_ref);
    assert_eq!(saved.root_thinking_mode(), thinking_mode);
    assert_eq!(
        saved.root_mode_transition_epoch,
        ordinary.root_mode_transition_epoch
    );
    assert_eq!(saved.conversation_reset, ordinary.conversation_reset);
    let work_plan = saved.task_list.as_ref().expect("Work LocalPlan projection");
    assert_eq!(work_plan.items[0].id, "check");
    assert!(
        saved
            .task_list_version_meta()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > 17
    );
    assert!(saved
        .messages
        .iter()
        .any(|message| message.content == "Original planning answer."));
    assert_eq!(
        std::fs::read_to_string(retained_file).unwrap(),
        "ordinary session progress"
    );
    assert_eq!(
        state
            .session_store
            .list_index_entries()
            .await
            .iter()
            .filter(|entry| entry.kind == SessionKind::Root)
            .count(),
        2
    );
    drop(app);
    state.shutdown().await;
}

#[actix_web::test]
async fn manager_replan_checks_scope_cycles_and_revision_without_changing_other_cards() {
    let directory = managed_work_home();
    let root = directory.path().canonicalize().unwrap();
    let (requests, _received) = mpsc::unbounded_channel();
    let state = web::Data::new(
        Box::pin(host(
            &root,
            Arc::new(LocalProvider {
                requests,
                calls: AtomicUsize::new(0),
                max_requests: 2,
            }),
        ))
        .await,
    );
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let workspace = execution_workspace(&root);
    let project = state
        .project_store
        .create_with_project_path("Replan", None, workspace.repo.clone(), Vec::new())
        .unwrap();
    let opened = owner_post!(
        app,
        &format!("/api/v1/projects/{}/manager", project.id),
        &json!({}),
        StatusCode::OK
    );
    let manager = state
        .storage
        .load_session(opened["session_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();

    let (service, owner) = state
        .tickets
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    let create = |id: &bamboo_domain::ProjectId, title: &str| {
        super::project_scan::create_work(&service, &owner, id, title, true, None, &[])
    };
    let dependent = create(&project.id, "Implementation");
    let migration = create(&project.id, "Migration");
    let independent = create(&project.id, "Documentation");
    let other = state.project_store.create("Other", None).unwrap();
    let foreign = create(&other.id, "Outside");
    let (_, before) = service.published().unwrap();
    let command = |id: &str, dep: &str| {
        json!({"action":"replan","work_id":id,
        "expected_record_revision":before.tickets[id].record_revision,
        "reason":"Apply migration before implementation","add_dependencies":[dep]})
    };
    let tool = "project_manager_work";
    let gate = project_tool(
        &state,
        &manager,
        tool,
        command(&dependent, &migration),
        true,
    )
    .await;
    assert_eq!(
        gate["permission_request"]["resource"],
        "project_manager_work replan"
    );
    assert_eq!(service.published().unwrap().1.seq, before.seq);
    state
        .permission_checker
        .permission_config()
        .unwrap()
        .grant_scoped_session_permission(
            &manager.id,
            bamboo_tools::permission::PermissionType::ExecuteCommand,
            "project_manager_work replan",
        );
    project_tool(&state, &manager, tool, command(&dependent, &foreign), false).await;
    project_tool(
        &state,
        &manager,
        tool,
        command(&dependent, &migration),
        true,
    )
    .await;
    project_tool(
        &state,
        &manager,
        tool,
        command(&dependent, &independent),
        false,
    )
    .await;
    project_tool(
        &state,
        &manager,
        tool,
        command(&migration, &dependent),
        false,
    )
    .await;
    let (_, after) = service.published().unwrap();
    let ready = |id: &str| {
        bamboo_orchestration::project_scan::eligible(&after, &project.id, &after.tickets[id])
    };
    assert!(!ready(&dependent));
    assert!(ready(&migration) && ready(&independent));
    assert_eq!(
        after.tickets[&independent].record_revision,
        before.tickets[&independent].record_revision
    );
    assert_eq!(
        after.tickets[&dependent].depends_on,
        BTreeSet::from([migration.clone()])
    );
    assert!(manager.task_list.is_none());
    let preview = project_tool(
        &state,
        &manager,
        tool,
        json!({"action":"list_sessions"}),
        true,
    )
    .await;
    let suggestions = preview["assignments"].as_array().unwrap();
    assert_eq!(suggestions.len(), 2, "{preview}");
    assert!(suggestions
        .iter()
        .all(
            |row| (row["ticket_id"] == independent || row["ticket_id"] == migration)
                && row["committed"] == false
        ));
    assert_eq!(after.seq, service.published().unwrap().1.seq);
    let mut scoped = after.tickets[&independent].clone();
    scoped.contract.allowed_tools.insert("Write".into());
    assert!(!bamboo_orchestration::project_scan::eligible(
        &after,
        &project.id,
        &scoped
    ));
    scoped.required_new_files.insert("report.md".into());
    assert!(bamboo_orchestration::project_scan::eligible(
        &after,
        &project.id,
        &scoped
    ));
    scoped.contract.allowed_tools.insert("exec_command".into());
    assert!(!bamboo_orchestration::project_scan::eligible(
        &after,
        &project.id,
        &scoped
    ));
    let change = |id: &str, op: &str| {
        let mut request = json!({"action":"manage","work_id":id,"change":{"op":op},"reason":"review card",
            "expected_record_revision":service.published().unwrap().1.tickets[id].record_revision});
        if op == "update_contract" {
            request["change"]["allowed_tools"] = json!(["Task", "Read"]);
        }
        request
    };
    let pause = change(&independent, "pause");
    let gate = project_tool(&state, &manager, tool, pause.clone(), true).await;
    assert_eq!(
        gate["permission_request"]["resource"], "project_manager_work manage pause",
        "{gate}"
    );
    assert_eq!(after.seq, service.published().unwrap().1.seq);
    for op in [
        "pause",
        "resume",
        "cancel",
        "reopen",
        "reject",
        "update_contract",
    ] {
        state
            .permission_checker
            .permission_config()
            .unwrap()
            .grant_scoped_session_permission(
                &manager.id,
                bamboo_tools::permission::PermissionType::ExecuteCommand,
                &format!("project_manager_work manage {op}"),
            );
        project_tool(&state, &manager, tool, change(&foreign, op), false).await;
    }
    let mut bad = change(&independent, "update_contract");
    bad["change"]["allowed_tools"] = json!(["Task", "exec_command"]);
    project_tool(&state, &manager, tool, bad, false).await;
    let stale = change(&independent, "cancel");
    let result = project_tool(&state, &manager, tool, pause.clone(), true).await;
    assert!(service.published().unwrap().1.tickets[&independent].paused);
    assert_eq!(
        project_tool(&state, &manager, tool, pause, true).await["committed_seq"],
        result["committed_seq"]
    );
    project_tool(&state, &manager, tool, stale, false).await;
    let preview = project_tool(
        &state,
        &manager,
        tool,
        json!({"action":"list_sessions"}),
        true,
    )
    .await;
    assert_eq!(preview["assignments"].as_array().unwrap().len(), 1);
    assert_eq!(preview["assignments"][0]["ticket_id"], migration);
    for (op, expected) in [
        ("resume", WorkState::Ready),
        ("update_contract", WorkState::Ready),
        ("cancel", WorkState::Cancelled),
        ("reopen", WorkState::Ready),
    ] {
        project_tool(&state, &manager, tool, change(&independent, op), true).await;
        assert_eq!(
            service.published().unwrap().1.tickets[&independent].state,
            expected
        );
    }
    let final_board = service.published().unwrap().1;
    assert!(final_board.tickets[&independent]
        .contract
        .allowed_tools
        .contains("Read"));
    assert!(
        final_board.tickets[&independent]
            .contract
            .user_acceptance_required
    );
    assert_eq!(
        final_board.tickets[&foreign].record_revision,
        after.tickets[&foreign].record_revision
    );
    state.shutdown().await;
}

#[actix_web::test]
async fn native_board_run_is_revision_bound_and_returns_the_exact_submission_for_rework() {
    let directory = managed_work_home();
    let root = directory.path().canonicalize().unwrap();
    let workspace = execution_workspace(&root);
    let (requests, mut worker) = mpsc::unbounded_channel();
    let state = web::Data::new(
        Box::pin(host(
            &root,
            Arc::new(LocalProvider {
                requests,
                calls: AtomicUsize::new(0),
                max_requests: 3,
            }),
        ))
        .await,
    );
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let project = state
        .project_store
        .create_with_project_path(
            "Native",
            None,
            workspace.repo.clone(),
            vec![WorkspaceBinding {
                path: workspace.worktree.clone(),
                label: None,
                git_common_dir: None,
            }],
        )
        .unwrap();
    let (service, owner) = state
        .tickets
        .authority(Principal::User {
            user_id: "host-owner".into(),
        })
        .await
        .unwrap();
    let id = super::project_scan::create_work(
        &service,
        &owner,
        &project.id,
        "Native execution",
        true,
        None,
        &[],
    );
    let board = service.published().unwrap().1;
    let target = json!({"project_id":project.id,"scope_id":board.binding.scope_id,"work_id":id,"record_revision":board.tickets[&id].record_revision,"authority_epoch":board.authority_epoch});
    let choices = owner_post!(
        app,
        "/api/v1/tickets/project-board",
        &json!({"project_id":project.id, "limit":10, "include_cancelled":false, "include_archived":false}),
        StatusCode::OK
    );
    assert_eq!(
        choices["owner_actions"][&id],
        json!(["start", "pause", "cancel", "set_artifact_verification"])
    );
    let scoped = choices["scoped_actions_v2"][&id].as_array().unwrap();
    assert!(scoped
        .iter()
        .all(|a| a["target_id"] == id && a["revision"] == target["record_revision"]));
    let allowed: Vec<_> = scoped
        .iter()
        .filter(|a| a["allowed"] == true && a["responsible"] == "user")
        .map(|a| a["action"].clone())
        .collect();
    assert_eq!(json!(allowed), choices["owner_actions"][&id]);
    let uri = "/api/v1/tickets/project-run";
    let options = owner_post!(app, uri, &json!({"target":target}), StatusCode::OK);
    assert_eq!(options["target"], target);
    assert_eq!(options["coding_available"], false);
    let mut run = options["worktrees"][0].clone();
    assert_eq!(run["worktree"], workspace.worktree, "{options}");
    run["operation_id"] = json!(uuid::Uuid::new_v4());
    run["project_revision"] = options["project_revision"].clone();
    let mut forged = run.clone();
    forged["coding"] = json!("allow_host_commands");
    owner_post!(
        app,
        uri,
        &json!({"target":target,"start":forged}),
        StatusCode::FORBIDDEN
    );
    let mut wrong = run.clone();
    wrong["head"] = json!("0".repeat(40));
    owner_post!(
        app,
        uri,
        &json!({"target":target,"start":wrong}),
        StatusCode::CONFLICT
    );
    let mut old = target.clone();
    old["record_revision"] = json!(0);
    owner_post!(
        app,
        uri,
        &json!({"target":old,"start":run}),
        StatusCode::CONFLICT
    );
    assert_eq!(service.published().unwrap().1.seq, board.seq);
    let start = json!({"target":target,"start":run});
    let first = owner_post!(app, uri, &start, StatusCode::OK);
    assert!(first["assignment_id"].is_string(), "{first}");
    assert_eq!(first["errors"], json!([]));
    let again = owner_post!(app, uri, &start, StatusCode::OK);
    assert_eq!(again["assignment_id"], first["assignment_id"]);
    assert_eq!(service.published().unwrap().1.assignments.len(), 1);
    let req = tokio::time::timeout(WAIT, worker.recv())
        .await
        .unwrap()
        .unwrap();
    let opened = owner_post!(
        app,
        &format!("/api/v1/projects/{}/manager", project.id),
        &json!({}),
        StatusCode::OK
    );
    let manager = state
        .storage
        .load_session(opened["session_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    use bamboo_domain::{ConditionWait, Observation};
    use bamboo_engine::session_app::child_completion_coordinator::HostConditions;
    let inspect = json!({"action":"inspect","work_id":id});
    let active = project_tool(
        &state,
        &manager,
        "project_manager_work",
        inspect.clone(),
        true,
    )
    .await;
    let plan: ConditionWait = serde_json::from_value(json!({"mode":"any","deadline_ms":30000,
      "conditions":[active["wait_condition"],{"kind":"ticket_accepted","target":id}]}))
    .unwrap();
    assert_eq!(
        plan.conditions[0].kind,
        bamboo_domain::ConditionKind::TicketChanged
    );
    let mut status = [Observation::Unavailable; 2];
    state
        .tickets
        .observe(&manager, &plan, &mut status, &mut Default::default())
        .await;
    assert_eq!(status, [Observation::Pending; 2]);
    let delivery = ConditionWait {
        mode: bamboo_domain::WaitMode::All,
        delivery: true,
        ..plan.clone()
    };
    assert!(bamboo_orchestration::conditions::validate(&delivery).is_err());
    model_tool(
        req,
        "review",
        "Task",
        json!({"tasks":[{"id":"review","content":"Verify result","status":"completed"}]}),
    );
    tokio::time::timeout(WAIT, worker.recv())
        .await
        .unwrap()
        .unwrap()
        .reply
        .send(LLMChunk::Token(RESULT.into()))
        .unwrap();
    let ticket = tokio::time::timeout(WAIT, async {
        loop {
            let card = service.published().unwrap().1.tickets[&id].clone();
            if card.current_submission.is_some() && card.active_assignment.is_none() {
                break card;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    state
        .tickets
        .observe(&manager, &plan, &mut status, &mut Default::default())
        .await;
    assert_eq!(status, [Observation::Satisfied, Observation::Pending]);
    let submitted = project_tool(
        &state,
        &manager,
        "project_manager_work",
        inspect.clone(),
        true,
    )
    .await;
    assert_eq!(
        submitted["review"]["submission_id"],
        json!(ticket.current_submission)
    );
    assert_eq!(submitted["review"]["assignment_id"], first["assignment_id"]);
    assert!(submitted["review"]["worker_evidence"]
        .as_array()
        .is_some_and(|v| !v.is_empty()));
    assert_eq!(submitted["review"]["user_acceptance_required"], true);
    state
        .permission_checker
        .permission_config()
        .unwrap()
        .grant_scoped_session_permission(
            &manager.id,
            bamboo_tools::permission::PermissionType::ExecuteCommand,
            "project_manager_work manage reject",
        );
    let mut reject = json!({"action":"manage","work_id":id,"expected_record_revision":ticket.record_revision,
        "reason":"Add missing validation","change":{"op":"reject","submission_id":"wrong"}});
    project_tool(
        &state,
        &manager,
        "project_manager_work",
        reject.clone(),
        false,
    )
    .await;
    reject["change"]["submission_id"] = json!(ticket.current_submission);
    project_tool(&state, &manager, "project_manager_work", reject, true).await;
    let after = service.published().unwrap().1;
    assert_eq!(after.tickets[&id].state, WorkState::Ready);
    assert!(after.tickets[&id].current_submission.is_none());
    assert!(after.tickets[&id].accepted_submission.is_none());
    let returned = project_tool(&state, &manager, "project_manager_work", inspect, true).await;
    assert!(returned["review"].is_null());
    state.shutdown().await;
}

#[actix_web::test]
async fn supervisor_allocates_a_dedicated_checkout_once_per_ticket() {
    let directory = managed_work_home();
    let root = directory.path().canonicalize().unwrap();
    let (requests, mut received) = mpsc::unbounded_channel();
    let state = Box::pin(host(
        &root,
        Arc::new(LocalProvider {
            requests,
            calls: AtomicUsize::new(0),
            max_requests: 0,
        }),
    ))
    .await;
    let workspace = execution_workspace(&root);
    let project = state
        .project_store
        .create_with_project_path("Allocation", None, workspace.repo.clone(), Vec::new())
        .unwrap();
    let supervisor = state
        .storage
        .load_root_authority(bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID)
        .await
        .unwrap()
        .unwrap();
    let (service, authority) = state
        .tickets
        .authority(Principal::Supervisor {
            session_id: supervisor.id.clone(),
        })
        .await
        .unwrap();
    let allocate = |label| {
        let (work, _) = prepare_start(
            &service,
            &authority,
            &authority,
            label,
            workspace.clone(),
            vec![],
        );
        let revision = service.published().unwrap().1.tickets[&work].record_revision;
        json!({"action":"allocate_worktree","project_id":project.id,"work_id":work,"repo":workspace.repo,"expected_record_revision":revision})
    };
    let first = allocate("first");
    let invoke =
        |args, success| project_tool(&state, &supervisor, "work_project_manager", args, success);
    let grant = |args: Value| async {
        let gate = invoke(args, true).await;
        let resource = gate["permission_request"]["resource"]
            .as_str()
            .expect("allocation requires explicit permission");
        assert!(resource.starts_with("work_project_manager allocate_worktree "));
        state
            .permission_checker
            .permission_config()
            .unwrap()
            .grant_scoped_session_permission(
                &supervisor.id,
                bamboo_tools::permission::PermissionType::ExecuteCommand,
                resource,
            );
    };
    grant(first.clone()).await;
    let error = invoke(first.clone(), false).await;
    assert!(error.to_string().contains("root"), "{error}");
    let dest = root.join("allocations");
    std::fs::create_dir(&dest).unwrap();
    state
        .config
        .write()
        .await
        .worktrees
        .project_roots
        .insert(project.id.to_string(), dest.to_string_lossy().into_owned());
    let mut stale = first.clone();
    stale["expected_record_revision"] = json!(123456);
    grant(stale.clone()).await;
    invoke(stale.clone(), false).await;
    let mut foreign = first.clone();
    foreign["repo"] = json!(workspace.worktree);
    grant(foreign.clone()).await;
    invoke(foreign, false).await;
    assert_eq!(std::fs::read_dir(&dest).unwrap().count(), 0);
    let concurrent =
        || invoke_project_tool(&state, &supervisor, "work_project_manager", first.clone());
    let (left, right) = tokio::join!(concurrent(), concurrent());
    let won = [left.unwrap(), right.unwrap()]
        .into_iter()
        .find_map(|outcome| match outcome {
            ToolOutcome::Completed(result) if result.success => Some(result.result),
            _ => None,
        })
        .expect("one allocation must commit");
    let selected: Value = serde_json::from_str(&won).unwrap();
    let replay = invoke(first.clone(), true).await;
    assert_eq!(selected, replay);
    // A stale guess is not a retry, even after a binding exists.
    invoke(stale, false).await;
    let other = allocate("second");
    grant(other.clone()).await;
    let second = invoke(other, true).await;
    assert_ne!(
        selected["workspace"]["worktree"],
        second["workspace"]["worktree"]
    );
    assert_ne!(
        selected["workspace"]["branch"],
        second["workspace"]["branch"]
    );
    let seq = service.published().unwrap().1.seq;
    let again = invoke(first.clone(), true).await;
    assert_eq!(again["workspace"], selected["workspace"]);
    assert_eq!(service.published().unwrap().1.seq, seq);
    let path = Path::new(selected["workspace"]["worktree"].as_str().unwrap());
    assert_eq!(path.parent(), Some(dest.as_path()));
    assert_eq!(
        native_work::git(path, &["rev-parse", "HEAD"]),
        workspace.base_commit
    );
    assert_eq!(
        selected["workspace"]["branch"],
        native_work::git(path, &["branch", "--show-current"])
    );
    assert_eq!(std::fs::read_dir(&dest).unwrap().count(), 2);
    std::fs::write(path.join("fixture.txt"), "preserve").unwrap();
    invoke(first, false).await;
    assert_eq!(
        std::fs::read_to_string(path.join("fixture.txt")).unwrap(),
        "preserve"
    );
    // Simulate interruption after Git succeeded and before Ticket commit.
    // Even a clean checkout at the deterministic path is not ours to adopt.
    let interrupted = allocate("interrupted");
    let snapshot = service.published().unwrap().1;
    let work_id = interrupted["work_id"].as_str().unwrap();
    let identity = serde_json::to_vec(&(
        &project.id,
        &snapshot.binding.scope_id,
        work_id,
        &workspace.repo,
    ))
    .unwrap();
    let name = format!("ticket-{}", &content_hash(&identity)[..24]);
    let orphan = dest.join(&name);
    native_work::git(
        Path::new(&workspace.repo),
        &[
            "worktree",
            "add",
            "-b",
            &format!("bamboo/{name}"),
            orphan.to_str().unwrap(),
            "HEAD",
        ],
    );
    grant(interrupted.clone()).await;
    invoke(interrupted.clone(), false).await;
    assert_eq!(service.published().unwrap().1.seq, snapshot.seq);
    assert_eq!(
        native_work::git(&orphan, &["rev-parse", "HEAD"]),
        workspace.base_commit
    );
    let recovered = invoke(
        json!({
            "action":"prepare_worktree", "project_id":project.id, "work_id":work_id,
            "repo":workspace.repo,"worktree":orphan
        }),
        true,
    )
    .await;
    assert_eq!(recovered["workspace"]["worktree"], orphan.to_str().unwrap());
    assert!(received.try_recv().is_err());
}
