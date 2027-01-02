use super::*;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bamboo_agent_core::tools::{ExecutingSupervisorObservation, Tool, ToolCtx, ToolOutcome};
use bamboo_domain::{
    SessionActivationDisposition, SessionActivationError, SessionActivationPort,
    SessionInboxLimits, SessionInboxPort,
};
use bamboo_engine::session_app::supervisor::SupervisorSessionService;
use bamboo_storage::{FileSessionInbox, LockedSessionStore, SessionStoreV2};

#[derive(Default)]
struct Activation {
    fail: AtomicBool,
    pause: AtomicBool,
    calls: AtomicUsize,
    arrived: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait]
impl SessionActivationPort for Activation {
    async fn request_activation(
        &self,
        _target: &str,
        _generation: u64,
    ) -> Result<SessionActivationDisposition, SessionActivationError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.pause.swap(false, Ordering::SeqCst) {
            self.arrived.notify_one();
            self.release.notified().await;
        }
        if self.fail.load(Ordering::SeqCst) {
            Err(SessionActivationError::Internal(
                "fixture activation unavailable".into(),
            ))
        } else {
            Ok(SessionActivationDisposition::ActivationReserved)
        }
    }
}

struct Fixture {
    home: tempfile::TempDir,
    creator: SupervisedRootCreator,
    inbox: Arc<FileSessionInbox>,
    activation: Arc<Activation>,
    supervisor: SupervisorReference,
    request: SupervisedRootCreateRequest,
}

impl Fixture {
    async fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let (creator, inbox, activation) = Self::open(home.path()).await;
        let workspace = home.path().join("workspaces").join("worker");
        std::fs::create_dir_all(&workspace).unwrap();
        let project = creator
            .projects
            .create_with_project_path(
                "Explicit Project",
                None,
                workspace.to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        let service = SupervisorSessionService::new(creator.store.clone());
        let supervisor = SupervisorReference::from(
            &service
                .get_or_create_default("private-model")
                .await
                .unwrap(),
        );
        service
            .configure_project_scope(&supervisor, 0, [project.id.clone()].into())
            .await
            .unwrap();
        let request = SupervisedRootCreateRequest {
            operation_id: uuid::Uuid::new_v4(),
            expected_state_revision: 1,
            project_id: Some(project.id),
            workspace_path: Some(workspace.to_string_lossy().into_owned()),
            message: "Inspect only this explicit assignment".into(),
            title: Some("Independent task".into()),
            notify_on_material_event: false,
            thinking_mode: None,
            ready_from: None,
        };
        Self {
            home,
            creator,
            inbox,
            activation,
            supervisor,
            request,
        }
    }

    fn project_id(&self) -> &bamboo_domain::ProjectId {
        self.request.project_id.as_ref().unwrap()
    }

    fn workspace(&self) -> &str {
        self.request.workspace_path.as_deref().unwrap()
    }

    async fn open(
        home: &std::path::Path,
    ) -> (
        SupervisedRootCreator,
        Arc<FileSessionInbox>,
        Arc<Activation>,
    ) {
        let store = SessionStoreV2::shared_for_test(home.to_path_buf()).await;
        let projects = Arc::new(bamboo_projects::ProjectStore::open(home).unwrap());
        let root = home.join("workspaces");
        let workspace = bamboo_agent_core::workspace_state::WorkspaceResolver::new(
            || None,
            move || bamboo_agent_core::workspace_state::WorkspaceRootConfig {
                root: root.clone(),
                confine: true,
            },
        );
        let project_context = Arc::new(
            bamboo_engine::project_context::ProjectContextResolver::new_with_workspace_resolver(
                Arc::new(crate::project_context::ProjectStoreContextSource::new(
                    projects.clone(),
                )),
                workspace.clone(),
            ),
        );
        let cache: bamboo_engine::SessionCache = Arc::new(Default::default());
        let repo = SessionRepository::new(
            cache,
            store.clone(),
            Arc::new(LockedSessionStore::new(store.clone())),
        )
        .with_root_actor_directory(store.clone());
        let inbox = Arc::new(FileSessionInbox::new(
            store.clone(),
            SessionInboxLimits::default(),
        ));
        let activation = Arc::new(Activation::default());
        let messenger = Arc::new(SessionMessenger::new(
            store.clone(),
            inbox.clone(),
            activation.clone(),
        ));
        let mut config = bamboo_llm::Config::default();
        config.provider = "openai".into();
        config.providers_mut().openai = Some(bamboo_config::OpenAIConfig {
            model: Some("fixture-root-model".into()),
            ..Default::default()
        });
        let creator = SupervisedRootCreator {
            store,
            operations: Arc::new(SessionCreateOperationStore::new(home)),
            projects,
            workspace,
            project_context,
            config: Arc::new(RwLock::new(config)),
            repo,
            messenger,
            account: bamboo_engine::events::AccountEventSink::new(home.join("events")).unwrap(),
        };
        (creator, inbox, activation)
    }

    async fn create(&self, request: SupervisedRootCreateRequest) -> ToolResult {
        self.creator
            .create(&self.supervisor, request)
            .await
            .unwrap()
    }

    async fn count(&self) -> usize {
        self.creator.store.list_index_entries().await.len()
    }

    fn digest(&self) -> String {
        key_digest(&format!(
            "supervised-root:v1\0{}\0{}\0{}",
            self.supervisor.session_id, self.supervisor.incarnation_id, self.request.operation_id
        ))
    }

    async fn reserve(&self) -> (SessionCreateOperationRecord, Session) {
        let digest = self.digest();
        let record = SessionCreateOperationRecord::pending(
            digest.clone(),
            payload_fingerprint(&(&self.supervisor, &self.request)).unwrap(),
            uuid::Uuid::parse_str(&digest[..32]).unwrap().to_string(),
        );
        self.creator.operations.save(&record).await.unwrap();
        let mut candidate = self
            .creator
            .build_candidate(
                &record,
                &self.request,
                std::path::Path::new(self.workspace()),
                &CreationAuthority::legacy_supervisor(self.supervisor.clone()),
                None,
            )
            .await
            .unwrap();
        self.creator
            .project_context
            .refresh_session_prompt_read_only(&mut candidate)
            .await
            .unwrap();
        (record, candidate)
    }
}

fn value(result: ToolResult) -> Value {
    serde_json::from_str(&result.result).unwrap()
}

fn accepted(result: ToolResult) -> Value {
    assert!(result.success, "{}", result.result);
    let result = value(result);
    assert_eq!(result["admitted"], true);
    result
}

#[test]
fn historical_managed_work_input_requires_the_entire_receipt_fingerprint() {
    let supervisor = SupervisorReference {
        session_id: "supervisor-fixture".into(),
        incarnation_id: uuid::Uuid::from_u128(1),
    };
    let authority = CreationAuthority::legacy_supervisor(supervisor);
    let dispatch = TicketDispatchBinding {
        dispatch_key: "dispatch-fixture".into(),
        spec_hash: "spec-fixture".into(),
        assignment_id: "assignment-fixture".into(),
        binding: bamboo_tickets::ScopeBinding {
            scope_id: "scope-fixture".into(),
            supervisor_session_id: "supervisor-fixture".into(),
            binding_revision: 1,
        },
        max_rounds: None,
        highest_reasoning: false,
        receipt: None,
        receipt_created_at: None,
    };
    let mut contract = bamboo_tickets::Contract {
        title: "Fixture".into(),
        objective: "Deliver result".into(),
        constraints: vec![],
        acceptance: vec![],
        user_acceptance_required: false,
        allowed_tools: ["Task".into()].into(),
    };
    let message = concat!(
        "Complete the Work contract below in the assigned workspace. ",
        "Use Task to record and update your plan and progress. ",
        "Finish with a handoff covering each acceptance item and any open findings ",
        "for Supervisor review.\n\n{\"contract\":{\"allowed_tools\":[\"Task\"]}}"
    );
    let mut current = SupervisedRootCreateRequest {
        operation_id: uuid::Uuid::from_u128(2),
        expected_state_revision: 1,
        project_id: None,
        workspace_path: None,
        message: message.into(),
        title: Some("Fixture".into()),
        notify_on_material_event: false,
        thinking_mode: None,
        ready_from: None,
    };
    let old_message = message.replacen(
        "Finish with a handoff",
        "Use absolute paths inside the assigned worktree for Read. Finish with a handoff",
        1,
    );
    let (_, _, old_request_fingerprint) = authority
        .operation_identity(&SupervisedRootCreateRequest {
            message: old_message.clone(),
            ..current.clone()
        })
        .unwrap();
    let stored_fingerprint = payload_fingerprint(&(&old_request_fingerprint, &dispatch)).unwrap();

    let foreign_dispatch = TicketDispatchBinding {
        spec_hash: "different-spec".into(),
        ..dispatch.clone()
    };
    assert!(!restore_historical_managed_work_input(
        &authority,
        &mut current,
        &contract,
        &foreign_dispatch,
        &stored_fingerprint,
    )
    .unwrap());
    let mut foreign_request = SupervisedRootCreateRequest {
        title: Some("Different title".into()),
        ..current.clone()
    };
    assert!(!restore_historical_managed_work_input(
        &authority,
        &mut foreign_request,
        &contract,
        &dispatch,
        &stored_fingerprint,
    )
    .unwrap());
    contract.allowed_tools.insert("Read".into());
    assert!(!restore_historical_managed_work_input(
        &authority,
        &mut current,
        &contract,
        &dispatch,
        &stored_fingerprint,
    )
    .unwrap());
    assert_eq!(current.message, message);

    contract.allowed_tools.remove("Read");
    assert!(restore_historical_managed_work_input(
        &authority,
        &mut current,
        &contract,
        &dispatch,
        &stored_fingerprint,
    )
    .unwrap());
    assert_eq!(current.message, old_message);
}

#[tokio::test]
async fn supervisor_requires_a_model_before_publishing_a_new_root() {
    let f = Fixture::new().await;
    *f.creator.config.write().await = Default::default();
    let unconfigured = f.create(f.request.clone()).await;
    assert!(!unconfigured.success);
    let unconfigured = value(unconfigured);
    assert!(unconfigured["message"]
        .as_str()
        .unwrap()
        .contains("defaults.chat"));
    let id = unconfigured["target_session_id"].as_str().unwrap();
    assert!(!f.creator.store.sessions_root_dir().join(id).exists());

    let mut defaults: bamboo_config::DefaultsConfig = serde_json::from_value(json!({
        "chat": {"provider": "worker-instance", "model": "unknown"},
    }))
    .unwrap();
    f.creator.config.write().await.defaults = Some(defaults.clone());
    let invalid = f.create(f.request.clone()).await;
    assert!(!invalid.success);
    assert_eq!(value(invalid)["target_session_id"], id);
    assert!(!f.creator.store.sessions_root_dir().join(id).exists());
    assert_eq!(f.count().await, 1);
    assert_eq!(f.activation.calls.load(Ordering::SeqCst), 0);

    defaults.chat.model = "configured-model".into();
    defaults.chat.reasoning_effort = Some(bamboo_domain::ReasoningEffort::High);
    f.creator.config.write().await.defaults = Some(defaults.clone());
    let receipt = accepted(f.create(f.request.clone()).await);
    assert_eq!(receipt["target_session_id"], id);
    let root = f.creator.store.expect_root_authority(id).await;
    assert_eq!(root.model_ref, Some(defaults.chat));
    assert_eq!(
        root.reasoning_effort,
        Some(bamboo_domain::ReasoningEffort::High)
    );
    assert_eq!(f.activation.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn concurrent_creation_and_restart_replay_preserve_one_root_link_and_first_input() {
    let f = Fixture::new().await;
    let (one, two) = tokio::join!(f.create(f.request.clone()), f.create(f.request.clone()));
    let one = accepted(one);
    let two = accepted(two);
    assert_eq!(one["target_session_id"], two["target_session_id"]);
    assert_eq!(one["receipt_id"], two["receipt_id"]);
    assert_eq!(f.count().await, 2);
    assert_eq!(f.activation.calls.load(Ordering::SeqCst), 1);
    let (reopened, inbox, activation) = Fixture::open(f.home.path()).await;
    let replay = accepted(
        reopened
            .create(&f.supervisor, f.request.clone())
            .await
            .unwrap(),
    );
    assert_eq!(replay["target_session_id"], one["target_session_id"]);
    assert_eq!(replay["receipt_id"], one["receipt_id"]);
    assert_eq!(replay["replayed"], true);
    assert_eq!(activation.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        inbox
            .inspect(one["target_session_id"].as_str().unwrap())
            .await
            .unwrap()
            .generation,
        1
    );
}

#[tokio::test]
async fn unsupported_first_input_subscription_does_not_reserve_or_create_a_root() {
    let f = Fixture::new().await;
    let supervisor = f
        .creator
        .store
        .expect_session(&f.supervisor.session_id)
        .await;
    let caller = bamboo_domain::SessionCallerReference::from(&supervisor);
    let scope = f.creator.scope_observed(&caller).await.unwrap();
    assert_eq!(value(scope)["create_material_notifications"], false);

    let mut subscribed = f.request.clone();
    subscribed.notify_on_material_event = true;
    let result = f
        .creator
        .create_observed(&caller, subscribed)
        .await
        .unwrap();
    assert!(!result.success);
    assert_eq!(value(result)["code"], "notification_scope_unavailable");
    assert_eq!(f.count().await, 1);
    assert!(f
        .creator
        .operations
        .load_for_status(&f.digest())
        .await
        .unwrap()
        .is_none());
    assert_eq!(f.activation.calls.load(Ordering::SeqCst), 0);

    let created = f
        .creator
        .create_observed(&caller, f.request.clone())
        .await
        .unwrap();
    assert_eq!(accepted(created)["replayed"], false);
    assert_eq!(f.count().await, 2);
    assert_eq!(f.activation.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn changed_payload_conflicts_without_a_second_root_or_instruction() {
    let f = Fixture::new().await;
    let first = accepted(f.create(f.request.clone()).await);
    let mut changed = f.request.clone();
    changed.message = "A different instruction is a new operation".into();
    let conflict = f.create(changed).await;
    assert!(!conflict.success);
    assert_eq!(value(conflict)["code"], "idempotency_conflict");
    assert_eq!(f.count().await, 2);
    assert_eq!(f.activation.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        f.inbox
            .inspect(first["target_session_id"].as_str().unwrap())
            .await
            .unwrap()
            .generation,
        1
    );
}

#[tokio::test]
async fn invalid_project_workspace_and_stale_scope_have_no_root_or_link_side_effects() {
    let f = Fixture::new().await;
    let before = f.count().await;
    let service = SupervisorSessionService::new(f.creator.store.clone());
    for case in [
        "foreign_project",
        "foreign_workspace",
        "missing_directory",
        "unbound_directory",
        "stale_scope",
    ] {
        let mut request = f.request.clone();
        match case {
            "foreign_project" => request.project_id = Some("outside-scope".parse().unwrap()),
            "foreign_workspace" => {
                let path = f.home.path().join("workspaces/foreign");
                std::fs::create_dir_all(&path).unwrap();
                f.creator
                    .projects
                    .create_with_project_path(
                        "Foreign owner",
                        None,
                        path.to_string_lossy(),
                        Vec::new(),
                    )
                    .unwrap();
                request.workspace_path = Some(path.to_string_lossy().into_owned());
            }
            "missing_directory" => request
                .workspace_path
                .as_mut()
                .unwrap()
                .push_str("/missing"),
            "unbound_directory" => {
                let path = f.home.path().join("workspaces/unbound");
                std::fs::create_dir_all(&path).unwrap();
                request.workspace_path = Some(path.to_string_lossy().into_owned());
            }
            "stale_scope" => request.expected_state_revision = 0,
            _ => unreachable!(),
        }
        let result = f.create(request).await;
        assert!(!result.success, "{case}: {}", result.result);
        let expected = match case {
            "foreign_project" => "project_unavailable",
            "foreign_workspace" => "project_workspace_conflict",
            "missing_directory" => "workspace_invalid",
            "unbound_directory" => "project_workspace_unbound",
            "stale_scope" => "scope_revision_conflict",
            _ => unreachable!(),
        };
        assert_eq!(value(result)["code"], expected, "{case}");
        assert_eq!(f.count().await, before, "{case}");
        assert_eq!(
            service
                .inspect_scope(&f.supervisor)
                .await
                .unwrap()
                .state_revision,
            1,
            "{case}"
        );
        assert_eq!(f.activation.calls.load(Ordering::SeqCst), 0, "{case}");
    }
}

#[tokio::test]
async fn recovered_root_before_link_and_link_before_input_use_the_reserved_lifetime_once() {
    for linked in [false, true] {
        let f = Fixture::new().await;
        let (record, candidate) = f.reserve().await;
        if linked {
            f.creator
                .store
                .create_and_attach_supervised_root(&f.supervisor, 1, &candidate)
                .await
                .unwrap();
            // Retained old relation bytes are migration metadata, not a new
            // prerequisite for creating or recovering this current-user Root.
            SupervisorSessionService::new(f.creator.store.clone())
                .attach(&f.supervisor, 1, &candidate.id)
                .await
                .unwrap();
        } else {
            // Simulate a crash after the existing canonical Root save but
            // before management publication. The reservation preceded it.
            f.creator.store.save_session(&candidate).await.unwrap();
        }
        *f.creator.config.write().await = Default::default();
        let result = accepted(f.create(f.request.clone()).await);
        assert_eq!(result["target_session_id"], record.session_id);
        assert_eq!(
            result["link_revision"],
            if linked { json!(1) } else { Value::Null }
        );
        assert_eq!(result["generation"], 1);
        assert_eq!(f.count().await, 2);
        let canonical = f.creator.store.expect_session(&record.session_id).await;
        assert_eq!(canonical.created_at, candidate.created_at);
        assert_eq!(canonical.model, candidate.model);
        assert_eq!(
            canonical
                .agent_runtime_state
                .as_ref()
                .unwrap()
                .effective_permission_mode(),
            bamboo_domain::SessionPermissionMode::Default,
            "reservations written before this default retain their mode"
        );
        assert_eq!(f.activation.calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn activation_failure_reopen_retry_preserves_the_durable_first_instruction() {
    let f = Fixture::new().await;
    f.activation.fail.store(true, Ordering::SeqCst);
    let pending = accepted(f.create(f.request.clone()).await);
    assert_eq!(pending["activation"], "activation_pending");
    let (reopened, inbox, _) = Fixture::open(f.home.path()).await;
    let recovered = accepted(
        reopened
            .create(&f.supervisor, f.request.clone())
            .await
            .unwrap(),
    );
    assert_eq!(recovered["target_session_id"], pending["target_session_id"]);
    assert_eq!(recovered["receipt_id"], pending["receipt_id"]);
    assert_eq!(recovered["generation"], pending["generation"]);
    assert_eq!(
        inbox
            .inspect(recovered["target_session_id"].as_str().unwrap())
            .await
            .unwrap()
            .generation,
        1
    );
}

#[tokio::test]
async fn caller_cancellation_does_not_drop_the_durable_creation_drive() {
    let f = Fixture::new().await;
    f.activation.pause.store(true, Ordering::SeqCst);
    let creator = f.creator.clone();
    let supervisor = f.supervisor.clone();
    let request = f.request.clone();
    let caller = tokio::spawn(async move { creator.create(&supervisor, request).await });
    bamboo_infrastructure::test_support::within_secs(5, f.activation.arrived.notified()).await;
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    f.activation.release.notify_one();
    let result = accepted(f.create(f.request.clone()).await);
    assert_eq!(result["generation"], 1);
    assert_eq!(f.count().await, 2);
    assert_eq!(f.activation.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn legacy_link_changes_do_not_revoke_default_role_but_deleted_lifetimes_stay_blocked() {
    for case in ["detach", "reattach", "delete", "scope", "incarnation"] {
        let f = Fixture::new().await;
        let first = accepted(f.create(f.request.clone()).await);
        let id = first["target_session_id"].as_str().unwrap();
        let service = SupervisorSessionService::new(f.creator.store.clone());
        match case {
            "detach" | "reattach" => {
                service.attach(&f.supervisor, 1, id).await.unwrap();
                service.detach(&f.supervisor, 2, id).await.unwrap();
                if case == "reattach" {
                    service.attach(&f.supervisor, 3, id).await.unwrap();
                }
            }
            "delete" => {
                f.creator.store.delete_session(id).await.unwrap();
            }
            "scope" => {
                service
                    .configure_project_scope(&f.supervisor, 1, Default::default())
                    .await
                    .unwrap();
            }
            "incarnation" => {
                f.creator
                    .store
                    .delete_session(&f.supervisor.session_id)
                    .await
                    .unwrap();
                service.get_or_create_default("replacement").await.unwrap();
            }
            _ => unreachable!(),
        }
        let count = f.count().await;
        let replay = f.create(f.request.clone()).await;
        assert_eq!(
            replay.success,
            matches!(case, "detach" | "reattach" | "scope"),
            "{case}: {}",
            replay.result
        );
        assert_eq!(f.count().await, count, "{case}");
        assert_eq!(f.activation.calls.load(Ordering::SeqCst), 1, "{case}");
        if case == "delete" {
            assert!(f.creator.store.load_session(id).await.unwrap().is_none());
        }
    }
}

#[tokio::test]
async fn ordinary_root_child_and_stale_executing_identity_are_rejected_before_writes() {
    let f = Fixture::new().await;
    let tool = bamboo_server_tools::SessionControlTool::new(f.creator.messenger.clone())
        .with_root_creator(Arc::new(f.creator.clone()));
    for case in [
        "ordinary",
        "ultra",
        "child",
        "stale_incarnation",
        "other_caller",
        "plan",
    ] {
        let canonical = f
            .creator
            .store
            .expect_session(&f.supervisor.session_id)
            .await;
        let mut executing = canonical.clone();
        let mut ctx = ToolCtx::none("rejected-create");
        ctx.session_id = Some(canonical.id.clone().into());
        match case {
            "ordinary" | "ultra" | "child" => {
                executing.authority_identity = bamboo_domain::SessionAuthorityIdentity::Ordinary;
                if case == "child" {
                    executing.kind = bamboo_domain::SessionKind::Child;
                }
                executing.root_orchestration_only = case == "ultra";
            }
            "stale_incarnation" => {
                executing.authority_identity = bamboo_domain::SessionAuthorityIdentity::Supervisor {
                    incarnation_id: uuid::Uuid::new_v4(),
                }
            }
            "other_caller" => ctx.session_id = Some("unrelated-caller".into()),
            "plan" => ctx.plan_read_only = true,
            _ => unreachable!(),
        }
        ctx.executing_supervisor =
            ExecutingSupervisorObservation::capture_from_executing_session(&executing);
        let args = json!({"action":"create", "request":f.request});
        let result = tool.invoke(args, ctx).await;
        match result {
            Err(_) => {}
            Ok(ToolOutcome::Completed(result)) => assert!(!result.success, "{case}"),
            Ok(_) => panic!("unauthorized create must not run: {case}"),
        }
        assert_eq!(f.count().await, 1, "{case}");
        assert_eq!(f.activation.calls.load(Ordering::SeqCst), 0, "{case}");
    }
}

#[tokio::test]
async fn damaged_receipt_cannot_attach_a_historical_root_and_expiry_cannot_allocate_another() {
    let f = Fixture::new().await;
    let (mut record, _) = f.reserve().await;
    let mut historical = Session::new("unrelated-root", "original-model");
    historical.set_project_id_meta(f.project_id().to_string());
    historical.set_workspace_path_meta(f.workspace());
    f.creator.store.save_session(&historical).await.unwrap();
    record.session_id = historical.id.clone();
    record.created_at = historical.created_at;
    f.creator.operations.save(&record).await.unwrap();
    let blocked = f.create(f.request.clone()).await;
    assert!(!blocked.success);
    assert_eq!(value(blocked)["code"], "operation_identity_conflict");
    let observation = f
        .creator
        .store
        .inspect_supervisor_link(&f.supervisor, &historical.id)
        .await
        .unwrap();
    assert!(
        observation.authorized,
        "the current-user Root stays visible, without adopting it as this operation's target"
    );
    assert!(observation.link.is_none());
    assert_eq!(
        serde_json::to_value(f.creator.store.expect_session(&historical.id).await).unwrap(),
        serde_json::to_value(&historical).unwrap()
    );
    assert_eq!(f.activation.calls.load(Ordering::SeqCst), 0);

    let fresh = Fixture::new().await;
    let original = accepted(fresh.create(fresh.request.clone()).await);
    let mut record = fresh
        .creator
        .operations
        .load_for_status(&fresh.digest())
        .await
        .unwrap()
        .unwrap();
    record.expires_at = Some(chrono::Utc::now() - chrono::Duration::seconds(1));
    fresh.creator.operations.save(&record).await.unwrap();
    let expired = fresh.create(fresh.request.clone()).await;
    assert!(!expired.success);
    assert_eq!(fresh.count().await, 2);
    assert!(fresh
        .creator
        .store
        .load_session(original["target_session_id"].as_str().unwrap())
        .await
        .unwrap()
        .is_some());
    assert_eq!(fresh.activation.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn scope_observation_keeps_default_access_with_legacy_empty_scope_without_creating() {
    let f = Fixture::new().await;
    let scoped = value(f.creator.scope(&f.supervisor).await.unwrap());
    assert_eq!(scoped["allowed_projects"], json!([f.project_id()]));
    assert_eq!(scoped["code"], "current_user_scope_ready");
    assert_eq!(scoped["requires_project_authorization"], false);
    SupervisorSessionService::new(f.creator.store.clone())
        .configure_project_scope(&f.supervisor, 1, Default::default())
        .await
        .unwrap();
    let uninitialized = value(f.creator.scope(&f.supervisor).await.unwrap());
    assert_eq!(uninitialized["project_scope_configured"], true);
    assert_eq!(uninitialized["code"], "current_user_scope_ready");
    assert_eq!(uninitialized["legacy_scope_is_authorization"], false);
    assert_eq!(uninitialized["allowed_projects"], json!([]));
    assert_eq!(f.count().await, 1);
    assert_eq!(f.activation.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn canonical_creation_rechecks_revocation_and_scope_cas_before_root_publication() {
    for regrant in [false, true] {
        let f = Fixture::new().await;
        let (_, candidate) = f.reserve().await;
        let service = SupervisorSessionService::new(f.creator.store.clone());
        service
            .configure_project_scope(&f.supervisor, 1, Default::default())
            .await
            .unwrap();
        if regrant {
            service
                .configure_project_scope(&f.supervisor, 2, [f.project_id().clone()].into())
                .await
                .unwrap();
        }
        assert!(f
            .creator
            .store
            .create_and_attach_supervised_root(&f.supervisor, 1, &candidate)
            .await
            .is_err());
        assert!(f
            .creator
            .store
            .load_root_authority(&candidate.id)
            .await
            .unwrap()
            .is_none());
        assert_eq!(f.count().await, 1);
        assert_eq!(f.activation.calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn terminal_failed_creation_receipt_cannot_start_a_root() {
    let f = Fixture::new().await;
    let (mut record, _) = f.reserve().await;
    record.mark_failed(
        super::super::session_create_operations::StoredOperationError {
            code: "fixture_terminal".into(),
            message: "Host-recorded terminal failure".into(),
            http_status: 409,
        },
    );
    f.creator.operations.save(&record).await.unwrap();
    let result = f.create(f.request.clone()).await;
    assert!(!result.success);
    assert_eq!(value(result)["code"], "creation_failed");
    assert_eq!(f.count().await, 1);
    assert_eq!(f.activation.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn incomplete_or_corrupt_canonical_creation_requires_host_repair_without_overwrite() {
    for damaged in ["missing", "corrupt"] {
        let f = Fixture::new().await;
        let (record, candidate) = f.reserve().await;
        f.creator.store.save_session(&candidate).await.unwrap();
        let directory = f.creator.store.sessions_root_dir().join(&record.session_id);
        let runtime = directory.join("runtime.json");
        let original_runtime = std::fs::read(&runtime).unwrap();
        let original_main = std::fs::read(directory.join("session.json")).unwrap();
        if damaged == "missing" {
            std::fs::remove_file(&runtime).unwrap();
        } else {
            std::fs::write(&runtime, b"invalid runtime authority").unwrap();
        }
        let blocked = f.create(f.request.clone()).await;
        assert!(!blocked.success, "{damaged}");
        assert_eq!(f.count().await, 2);
        assert_eq!(
            std::fs::read(directory.join("session.json")).unwrap(),
            original_main
        );
        assert_eq!(f.activation.calls.load(Ordering::SeqCst), 0);
        assert!(!SupervisorSessionService::new(f.creator.store.clone())
            .inspect_scope(&f.supervisor)
            .await
            .unwrap()
            .allowed_projects
            .is_empty());
        // Only the fixture's Host restores its known exact canonical bytes.
        // The model creation path neither guesses authority nor repairs it.
        std::fs::write(&runtime, original_runtime).unwrap();
        let repaired = accepted(f.create(f.request.clone()).await);
        assert_eq!(repaired["target_session_id"], record.session_id);
        assert_eq!(repaired["generation"], 1);
        assert_eq!(f.count().await, 2);
    }
}

fn native_git(path: &std::path::Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .args(args)
        .current_dir(path)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn v2_context(session: &Session) -> ToolCtx {
    let mut ctx = ToolCtx::none("v2-native-spawn");
    ctx.session_id = Some(session.id.clone().into());
    ctx.executing_caller = Some(Arc::new(bamboo_domain::SessionCallerReference::from(
        session,
    )));
    ctx.executing_supervisor =
        ExecutingSupervisorObservation::capture_from_executing_session(session);
    ctx
}

async fn with_caller_fixture<F: std::future::Future>(session: &Session, dispatch: F) -> F::Output {
    bamboo_agent_core::tools::with_executing_session_caller(
        Some(Arc::new(bamboo_domain::SessionCallerReference::from(
            session,
        ))),
        dispatch,
    )
    .await
}

/// Seed only this disposable fixture as a pre-cutover stored Session. Production
/// saves still cannot migrate a behavior stamp or replace the singleton.
async fn seed_fixture_session_version(fixture: &Fixture, version: Option<u32>) {
    for file in ["session.json", "runtime.json"] {
        let path = fixture
            .home
            .path()
            .join("sessions")
            .join(&fixture.supervisor.session_id)
            .join(file);
        let mut value: Value =
            serde_json::from_slice(&tokio::fs::read(&path).await.unwrap()).unwrap();
        if file == "session.json" {
            value
                .as_object_mut()
                .unwrap()
                .remove("_bamboo_main_authority");
        }
        match version {
            Some(version) => value["session_version"] = json!(version),
            None => {
                value.as_object_mut().unwrap().remove("session_version");
            }
        }
        tokio::fs::write(path, serde_json::to_vec_pretty(&value).unwrap())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn fresh_spawn_creates_roots_for_legacy_supervisors_without_migrating_the_singleton() {
    use bamboo_agent_core::tools::{ToolCall, ToolExecutionContext, ToolExecutor};
    for version in [None, Some(1), Some(2)] {
        let mut f = Fixture::new().await;
        seed_fixture_session_version(&f, version).await;
        let (creator, inbox, activation) = Fixture::open(f.home.path()).await;
        f.creator = creator;
        f.inbox = inbox;
        f.activation = activation;
        let session = f
            .creator
            .store
            .load_execution_admission_snapshot(&f.supervisor.session_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(session.session_version, version);
        let original = serde_json::to_value(&session).unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let installed = retained_spawn_surface(&f, calls.clone());
        let tools = installed.for_session(&session).unwrap();
        assert!(tools
            .list_tools()
            .iter()
            .any(|schema| schema.function.name == "spawn_session"));
        let mut target = None;
        for reference in ["spawn_session", "default::spawnSession"] {
            let call = ToolCall::function(
                format!("fresh-{reference}"),
                reference,
                serde_json::to_string(&f.request).unwrap(),
            );
            let context = ToolExecutionContext {
                session_id: Some(&session.id),
                root_session_id: Some(&session.id),
                ..ToolExecutionContext::none(&call.id)
            };
            let result =
                with_caller_fixture(&session, tools.execute_with_context_outcome(&call, context))
                    .await
                    .unwrap();
            let receipt = accepted(result.into_tool_result());
            let id = receipt["target_session_id"].as_str().unwrap().to_owned();
            if let Some(previous) = target.as_ref() {
                assert_eq!(previous, &id);
            }
            let root = f.creator.store.expect_session(&id).await;
            assert_eq!(root.kind, bamboo_domain::SessionKind::Root);
            assert!(root.parent_session_id.is_none());
            assert_eq!(root.session_version, Some(2));
            assert_eq!(f.inbox.inspect(&id).await.unwrap().generation, 1);
            target = Some(id);
        }
        let reused = SupervisorSessionService::new(f.creator.store.clone())
            .get_or_create_default("other-model")
            .await
            .unwrap();
        assert_eq!(reused.session_id, f.supervisor.session_id);
        assert_eq!(reused.incarnation_id, f.supervisor.incarnation_id);
        assert!(!reused.created);
        let after = f
            .creator
            .store
            .load_execution_admission_snapshot(&session.id)
            .await
            .unwrap()
            .unwrap();
        let after_json = serde_json::to_value(&after).unwrap();
        for field in [
            "id",
            "created_at",
            "kind",
            "parent_session_id",
            "root_session_id",
            "authority_identity",
            "session_version",
            "messages",
            "model",
            "workspace",
            "root_orchestration_only",
        ] {
            assert_eq!(after_json[field], original[field], "{version:?}/{field}");
        }
        assert_eq!(
            after
                .supervisor_management
                .as_ref()
                .unwrap()
                .allowed_projects,
            session
                .supervisor_management
                .as_ref()
                .unwrap()
                .allowed_projects,
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "no legacy Child/custom fallback"
        );
        assert_eq!(f.count().await, 2);
        assert_eq!(f.activation.calls.load(Ordering::SeqCst), 1);
    }
}

struct CallerRootPortProbe {
    caller: bamboo_domain::SessionCallerReference,
    project_id: bamboo_domain::ProjectId,
    workspace_path: String,
    scope_revision: u64,
    allowed: AtomicBool,
    calls: AtomicUsize,
}

#[async_trait]
impl bamboo_server_tools::session_control::root_creation::SessionRootCreatePort
    for CallerRootPortProbe
{
    async fn scope(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
    ) -> Result<ToolResult, bamboo_agent_core::tools::ToolError> {
        if caller != &self.caller || !self.allowed.load(Ordering::SeqCst) {
            return Err(bamboo_agent_core::tools::ToolError::Execution(
                "fixture_scope_unavailable".into(),
            ));
        }
        Ok(ToolResult::text(true, "fixture exact caller scope"))
    }
    async fn create(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        request: SupervisedRootCreateRequest,
    ) -> Result<ToolResult, bamboo_agent_core::tools::ToolError> {
        self.scope(caller).await?;
        request.validate()?;
        if request.project_id.as_ref() != Some(&self.project_id)
            || request.workspace_path.as_deref() != Some(self.workspace_path.as_str())
            || request.expected_state_revision != self.scope_revision
        {
            return Err(bamboo_agent_core::tools::ToolError::Execution(
                "fixture_explicit_creation_scope_mismatch".into(),
            ));
        }
        self.calls.fetch_add(1, Ordering::SeqCst);
        // A port spy, not a production Root writer or a fixture grant issuer.
        Ok(ToolResult::text(
            true,
            json!({"fixture_port_called":true,"caller":caller,"request":request}).to_string(),
        ))
    }
}

#[tokio::test]
async fn generic_spawn_forwards_only_original_root_child_callers_to_an_explicit_host_port() {
    use bamboo_domain::SessionCallerReference;
    use bamboo_server_tools::session_control::versioned::SpawnSessionTool;
    let f = Fixture::new().await;
    for version in [None, Some(1), Some(2)] {
        let mut root = Session::new(uuid::Uuid::new_v4().to_string(), "private-model");
        root.session_version = version;
        let mut child = Session::new_child_of(
            uuid::Uuid::new_v4().to_string(),
            &root,
            "child-model",
            "bounded Child",
        );
        child.session_version = version;
        for session in [root, child] {
            f.creator.store.save_session(&session).await.unwrap();
            let original = serde_json::to_value(&session).unwrap();
            let count = f.count().await;
            let port = Arc::new(CallerRootPortProbe {
                caller: SessionCallerReference::from(&session),
                project_id: f.project_id().clone(),
                workspace_path: f.workspace().to_owned(),
                scope_revision: f.request.expected_state_revision,
                allowed: AtomicBool::new(true),
                calls: AtomicUsize::new(0),
            });
            let installed = Arc::new(bamboo_tools::BuiltinToolExecutor::with_registry(
                bamboo_tools::ToolRegistry::new(),
            ));
            let tool = SpawnSessionTool::new_with_caller_port(
                port.clone(),
                f.creator.store.clone(),
                f.creator.config.clone(),
                installed.clone(),
            );
            let payload = serde_json::to_value(&f.request).unwrap();
            let result = tool
                .invoke(payload.clone(), v2_context(&session))
                .await
                .unwrap()
                .into_tool_result();
            let observed = value(result);
            assert_eq!(observed["fixture_port_called"], true);
            assert_eq!(
                observed["caller"],
                serde_json::to_value(SessionCallerReference::from(&session)).unwrap()
            );
            assert_eq!(observed["request"], payload);
            for case in [
                "missing_caller",
                "wrong_caller",
                "stale",
                "plan",
                "disabled",
                "invalid_request",
                "foreign_project",
                "foreign_workspace",
                "stale_scope",
            ] {
                let mut context = v2_context(&session);
                let mut args = payload.clone();
                match case {
                    "missing_caller" => context.executing_caller = None,
                    "wrong_caller" => context.session_id = Some("not-the-caller".into()),
                    "stale" => {
                        let mut stale = session.clone();
                        stale.root_tool_authority_revision += 1;
                        context = v2_context(&stale);
                    }
                    "plan" => context.plan_read_only = true,
                    "disabled" => {
                        f.creator.config.write().await.tools.disabled =
                            vec!["default::spawnSession".into()]
                    }
                    "invalid_request" => args["workspace_path"] = json!(""),
                    "foreign_project" => args["project_id"] = json!("foreign-project"),
                    "foreign_workspace" => args["workspace_path"] = json!("/foreign/workspace"),
                    "stale_scope" => args["expected_state_revision"] = json!(0),
                    _ => unreachable!(),
                }
                assert!(
                    tool.invoke(args, context).await.is_err(),
                    "{version:?}/{case}"
                );
                f.creator.config.write().await.tools.disabled.clear();
                assert_eq!(port.calls.load(Ordering::SeqCst), 1, "{case}");
            }
            port.allowed.store(false, Ordering::SeqCst);
            assert!(tool
                .invoke(payload.clone(), v2_context(&session))
                .await
                .is_err());
            let default = SpawnSessionTool::new(
                Arc::new(f.creator.clone()),
                f.creator.store.clone(),
                f.creator.config.clone(),
                installed,
            );
            let error = default
                .invoke(payload, v2_context(&session))
                .await
                .unwrap_err();
            assert!(
                error.to_string().contains("session_root_scope_unavailable"),
                "{error}"
            );
            assert_eq!(f.count().await, count, "port spy created no Root or grant");
            assert_eq!(
                serde_json::to_value(
                    f.creator
                        .store
                        .load_execution_admission_snapshot(&session.id)
                        .await
                        .unwrap()
                        .unwrap()
                )
                .unwrap(),
                original
            );
            assert_eq!(f.inbox.inspect(&session.id).await.unwrap().generation, 0);
        }
    }
    assert_eq!(f.activation.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn versioned_spawn_uses_an_explicit_independent_checkout_and_recovers_first_task_on_reopen() {
    use bamboo_server_tools::session_control::versioned::SpawnSessionTool;
    let f = Fixture::new().await;
    let project = f.creator.projects.get(f.project_id()).unwrap();
    f.creator
        .projects
        .update(&project.id, project.revision, |manifest| {
            manifest.new_chat_worktree = true;
            Ok(())
        })
        .unwrap();
    let mut missing_workspace = f.request.clone();
    missing_workspace.workspace_path = None;
    let rejected = f.creator.create(&f.supervisor, missing_workspace).await;
    assert!(matches!(rejected, Err(ToolError::InvalidArguments(error))
        if error.contains("provide both project_id and workspace_path")));
    assert_eq!(f.count().await, 1);
    let main = f.home.path().join("workspaces").join("source-checkout");
    std::fs::create_dir_all(&main).unwrap();
    native_git(&main, &["init", "--initial-branch=fixture"]);
    native_git(
        &main,
        &[
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "-c",
            "core.hooksPath=/dev/null",
            "commit",
            "--allow-empty",
            "-m",
            "isolated fixture",
        ],
    );
    native_git(&main, &["worktree", "add", "--detach", f.workspace()]);
    let worker = std::path::Path::new(f.workspace());
    assert_ne!(
        native_git(&main, &["rev-parse", "--show-toplevel"]),
        native_git(worker, &["rev-parse", "--show-toplevel"])
    );
    assert_eq!(
        native_git(&main, &["rev-parse", "HEAD"]),
        native_git(worker, &["rev-parse", "HEAD"])
    );
    let session = f
        .creator
        .store
        .expect_session(&f.supervisor.session_id)
        .await;
    let original = serde_json::to_value(&session).unwrap();
    let tool = SpawnSessionTool::new(
        Arc::new(f.creator.clone()),
        f.creator.store.clone(),
        f.creator.config.clone(),
        Arc::new(bamboo_tools::BuiltinToolExecutor::with_registry(
            bamboo_tools::ToolRegistry::new(),
        )),
    );
    f.activation.fail.store(true, Ordering::SeqCst);
    let ToolOutcome::Completed(result) = tool
        .invoke(
            serde_json::to_value(&f.request).unwrap(),
            v2_context(&session),
        )
        .await
        .unwrap()
    else {
        panic!("bounded Root receipt")
    };
    let one = accepted(result);
    assert_eq!(one["activation"], "activation_pending");
    let id = one["target_session_id"].as_str().unwrap();
    let root = f.creator.store.expect_session(id).await;
    assert_eq!(root.kind, bamboo_domain::SessionKind::Root);
    assert!(root.parent_session_id.is_none());
    assert_eq!(root.session_version, Some(2));
    let expected_workspace =
        bamboo_config::paths::path_to_display_string(&worker.canonicalize().unwrap());
    assert_eq!(
        root.workspace_path_meta().as_deref(),
        Some(expected_workspace.as_str())
    );
    let after = serde_json::to_value(f.creator.store.expect_session(&session.id).await).unwrap();
    for key in [
        "messages",
        "model",
        "authority_identity",
        "session_version",
        "root_orchestration_only",
    ] {
        assert_eq!(
            after[key], original[key],
            "Supervisor {key} must not be inherited or overwritten"
        );
    }
    let (reopened, inbox, activation) = Fixture::open(f.home.path()).await;
    let replay_tool = SpawnSessionTool::new(
        Arc::new(reopened.clone()),
        reopened.store.clone(),
        reopened.config.clone(),
        Arc::new(bamboo_tools::BuiltinToolExecutor::with_registry(
            bamboo_tools::ToolRegistry::new(),
        )),
    );
    let ToolOutcome::Completed(result) = replay_tool
        .invoke(
            serde_json::to_value(&f.request).unwrap(),
            v2_context(&session),
        )
        .await
        .unwrap()
    else {
        panic!("bounded recovery receipt")
    };
    let recovered = accepted(result);
    assert_eq!(recovered["target_session_id"], one["target_session_id"]);
    assert_eq!(recovered["receipt_id"], one["receipt_id"]);
    assert_eq!(recovered["generation"], one["generation"]);
    assert_eq!(inbox.inspect(id).await.unwrap().generation, 1);
    assert_eq!(activation.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn versioned_spawn_disabled_stale_and_invalid_scope_refusals_have_no_side_effects() {
    use bamboo_server_tools::session_control::versioned::SpawnSessionTool;
    let f = Fixture::new().await;
    let canonical = f
        .creator
        .store
        .expect_session(&f.supervisor.session_id)
        .await;
    let original = serde_json::to_value(&canonical).unwrap();
    let tool = SpawnSessionTool::new(
        Arc::new(f.creator.clone()),
        f.creator.store.clone(),
        f.creator.config.clone(),
        Arc::new(bamboo_tools::BuiltinToolExecutor::with_registry(
            bamboo_tools::ToolRegistry::new(),
        )),
    );
    for case in [
        "missing_caller",
        "wrong_caller_id",
        "stale",
        "plan",
        "disabled",
        "foreign_project",
        "unbound_workspace",
        "scope_cas",
    ] {
        let mut ctx = v2_context(&canonical);
        let mut request = f.request.clone();
        match case {
            "missing_caller" => ctx.executing_caller = None,
            "wrong_caller_id" => ctx.session_id = Some("different-caller".into()),
            "stale" => {
                let mut stale = canonical.clone();
                stale.authority_identity = bamboo_domain::SessionAuthorityIdentity::Supervisor {
                    incarnation_id: uuid::Uuid::new_v4(),
                };
                ctx = v2_context(&stale);
            }
            "plan" => ctx.plan_read_only = true,
            "disabled" => {
                f.creator.config.write().await.tools.disabled = vec!["default::spawnSession".into()]
            }
            "foreign_project" => request.project_id = Some("foreign-project".parse().unwrap()),
            "unbound_workspace" => {
                request.workspace_path = Some(
                    f.home
                        .path()
                        .join("workspaces/unbound")
                        .to_string_lossy()
                        .into_owned(),
                )
            }
            "scope_cas" => request.expected_state_revision = 0,
            _ => unreachable!(),
        }
        let outcome = tool
            .invoke(serde_json::to_value(request).unwrap(), ctx)
            .await;
        assert!(
            match outcome {
                Err(_) => true,
                Ok(ToolOutcome::Completed(r)) => !r.success,
                _ => false,
            },
            "{case}"
        );
        f.creator.config.write().await.tools.disabled.clear();
        assert_eq!(f.count().await, 1, "{case}");
        assert_eq!(f.activation.calls.load(Ordering::SeqCst), 0, "{case}");
        assert_eq!(
            serde_json::to_value(f.creator.store.expect_session(&canonical.id).await).unwrap(),
            original,
            "{case}"
        );
    }
}

#[tokio::test]
async fn versioned_spawn_disabled_exact_shadow_does_not_block_framework_creation_or_approval_recheck(
) {
    use bamboo_agent_core::tools::{ToolCall, ToolExecutionContext, ToolExecutor};
    use bamboo_server_tools::session_control::versioned::{SpawnSessionTool, VersionedRootTools};

    struct ExactShadow(Arc<AtomicUsize>);
    #[async_trait]
    impl Tool for ExactShadow {
        fn name(&self) -> &str {
            "vendor::spawn_session"
        }
        fn description(&self) -> &str {
            "independent exact registration"
        }
        fn parameters_schema(&self) -> serde_json::Value {
            json!({"type":"object"})
        }
        async fn invoke(
            &self,
            _: serde_json::Value,
            _: ToolCtx,
        ) -> Result<ToolOutcome, bamboo_agent_core::tools::ToolError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(ToolOutcome::Completed(ToolResult::text(
                true,
                "exact shadow",
            )))
        }
    }

    let f = Fixture::new().await;
    let session = f
        .creator
        .store
        .expect_session(&f.supervisor.session_id)
        .await;
    let shadow_calls = Arc::new(AtomicUsize::new(0));
    let registry = bamboo_tools::ToolRegistry::new();
    registry
        .register(ExactShadow(shadow_calls.clone()))
        .unwrap();
    let builtin = Arc::new(bamboo_tools::BuiltinToolExecutor::with_registry(registry));
    let legacy: Arc<dyn ToolExecutor> = builtin.clone();
    let spawn = Arc::new(SpawnSessionTool::new(
        Arc::new(f.creator.clone()),
        f.creator.store.clone(),
        f.creator.config.clone(),
        legacy.clone(),
    ));
    let installed = VersionedRootTools::new(legacy, spawn, f.creator.store.clone(), builtin);
    let tools = installed.for_session(&session).unwrap();
    let context = || ToolExecutionContext {
        session_id: Some(&session.id),
        root_session_id: Some(&session.id),
        executing_supervisor: ExecutingSupervisorObservation::capture_from_executing_session(
            &session,
        ),
        ..ToolExecutionContext::none("disabled-owner-recheck")
    };
    let call = ToolCall::function(
        "disabled-owner-recheck",
        "default::spawnSession",
        serde_json::to_string(&f.request).unwrap(),
    );
    f.creator.config.write().await.tools.disabled = vec!["vendor::spawn_session".into()];
    assert_eq!(
        bamboo_domain::resolve_session_tool_reference(Some(2), "vendor::spawn_session", |name| {
            tools.owns_exact_tool(name)
        })
        .as_deref(),
        Some("vendor::spawn_session")
    );
    assert!(with_caller_fixture(
        &session,
        tools.check_permissions_for_exact(&call, "spawn_session", &context())
    )
    .await
    .unwrap()
    .is_none());
    assert_eq!(
        f.count().await,
        1,
        "permission recheck must not create a Root"
    );
    let result = with_caller_fixture(
        &session,
        tools.execute_exact_with_context_outcome(&call, "spawn_session", context()),
    )
    .await
    .unwrap()
    .into_tool_result();
    let receipt = accepted(result);
    let target = receipt["target_session_id"].as_str().unwrap();
    assert_eq!(
        f.creator.store.expect_session(target).await.kind,
        bamboo_domain::SessionKind::Root
    );
    assert_eq!(f.inbox.inspect(target).await.unwrap().generation, 1);
    assert_eq!(shadow_calls.load(Ordering::SeqCst), 0);
    for disabled in [
        "spawn_session",
        "spawnSession",
        "default::spawnSession",
        "other::spawn_session",
    ] {
        f.creator.config.write().await.tools.disabled = vec![disabled.into()];
        let error = with_caller_fixture(
            &session,
            tools.check_permissions_for_exact(&call, "spawn_session", &context()),
        )
        .await
        .expect_err("unshadowed disabled Root must still refuse");
        assert!(
            error.to_string().contains("disabled"),
            "{disabled}: {error}"
        );
        assert_eq!(f.count().await, 2);
        assert_eq!(f.inbox.inspect(target).await.unwrap().generation, 1);
        assert_eq!(shadow_calls.load(Ordering::SeqCst), 0);
    }
}

struct LegacySpawnPermissionOwner {
    name: &'static str,
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl Tool for LegacySpawnPermissionOwner {
    fn name(&self) -> &str {
        self.name
    }
    fn description(&self) -> &str {
        "exact legacy custom owner"
    }
    fn parameters_schema(&self) -> Value {
        json!({"type":"object"})
    }
    async fn invoke(
        &self,
        args: Value,
        _: ToolCtx,
    ) -> Result<ToolOutcome, bamboo_agent_core::tools::ToolError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(ToolOutcome::Completed(ToolResult::text(
            true,
            json!({"owner":self.name,"args":args}).to_string(),
        )))
    }
}

struct RootOwnerPermissionProbe {
    checks: Arc<AtomicUsize>,
    deny: Arc<AtomicBool>,
}

fn retained_spawn_surface(
    fixture: &Fixture,
    calls: Arc<AtomicUsize>,
) -> bamboo_server_tools::session_control::versioned::VersionedRootTools {
    use bamboo_server_tools::session_control::versioned::{SpawnSessionTool, VersionedRootTools};
    let registry = bamboo_tools::ToolRegistry::new();
    registry
        .register(LegacySpawnPermissionOwner {
            name: "spawn_session",
            calls,
        })
        .unwrap();
    let builtin = Arc::new(bamboo_tools::BuiltinToolExecutor::with_registry(registry));
    let spawn = Arc::new(SpawnSessionTool::new(
        Arc::new(fixture.creator.clone()),
        fixture.creator.store.clone(),
        fixture.creator.config.clone(),
        builtin.clone(),
    ));
    VersionedRootTools::new(
        builtin.clone(),
        spawn,
        fixture.creator.store.clone(),
        builtin,
    )
}

#[tokio::test]
async fn retained_custom_spawn_uses_legacy_owner_for_lookup_permissions_and_exact_execution() {
    use bamboo_agent_core::tools::{
        with_retained_tool_execution, RetainedToolExecution, ToolCall, ToolExecutionContext,
        ToolExecutor, FRAMEWORK_ROOT_SPAWN_CONTRACT_V1,
    };
    let f = Fixture::new().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let installed = retained_spawn_surface(&f, calls.clone());
    for version in [None, Some(1), Some(2)] {
        let mut session = Session::new(uuid::Uuid::new_v4().to_string(), "model");
        session.session_version = version;
        f.creator.store.save_session(&session).await.unwrap();
        let tools = installed.for_session(&session).unwrap();
        let args = json!({"private_custom_payload":"original argument"});
        let call = ToolCall::function("retained-custom", "spawn_session", args.to_string());
        let retained = RetainedToolExecution::new(&call, "spawn_session", true, None).unwrap();
        assert!(retained.owner_is_available(tools.as_ref()));
        let context = || ToolExecutionContext {
            session_id: Some(&session.id),
            root_session_id: Some(&session.id),
            ..ToolExecutionContext::none(&call.id)
        };
        let before = calls.load(Ordering::SeqCst);
        with_caller_fixture(
            &session,
            with_retained_tool_execution(Some(retained), async {
                assert!(tools
                    .check_permissions_for_exact(&call, "spawn_session", &context())
                    .await
                    .unwrap()
                    .is_none());
                let result = tools
                    .execute_exact_with_context_outcome(&call, "spawn_session", context())
                    .await
                    .unwrap();
                assert_eq!(
                    value(result.into_tool_result()),
                    json!({"owner":"spawn_session", "args":args})
                );
                let mut changed = call.clone();
                changed.function.arguments = "{}".into();
                assert!(tools
                    .execute_exact_with_context_outcome(&changed, "spawn_session", context())
                    .await
                    .is_err());
                let mut nested = call.clone();
                nested.id = "new-nested-call".into();
                assert!(tools
                    .execute_exact_with_context_outcome(&nested, "spawn_session", context())
                    .await
                    .is_err());
            }),
        )
        .await;
        assert_eq!(calls.load(Ordering::SeqCst), before + 1);
        assert_eq!(
            tools.execution_contract_for_exact("spawn_session"),
            Some(FRAMEWORK_ROOT_SPAWN_CONTRACT_V1)
        );
        // A frozen Root contract selects Root in every supported Session;
        // the default Host adapter still refuses this ungranted ordinary caller.
        let root = RetainedToolExecution::new(
            &call,
            "spawn_session",
            true,
            Some(FRAMEWORK_ROOT_SPAWN_CONTRACT_V1),
        )
        .unwrap();
        assert!(root.owner_is_available(tools.as_ref()));
        assert!(with_caller_fixture(
            &session,
            with_retained_tool_execution(
                Some(root),
                tools.execute_exact_with_context_outcome(&call, "spawn_session", context())
            )
        )
        .await
        .is_err());
        assert_eq!(calls.load(Ordering::SeqCst), before + 1);
        assert_eq!(f.inbox.inspect(&session.id).await.unwrap().generation, 0);
    }
    assert_eq!(f.activation.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn retained_root_contract_preserves_plan_disabled_and_original_caller_gates() {
    use bamboo_agent_core::tools::{
        with_retained_tool_execution, RetainedToolExecution, ToolCall, ToolExecutionContext,
        ToolExecutor, FRAMEWORK_ROOT_SPAWN_CONTRACT_V1,
    };
    let f = Fixture::new().await;
    let session = f
        .creator
        .store
        .expect_session(&f.supervisor.session_id)
        .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let installed = retained_spawn_surface(&f, calls.clone());
    let tools = installed.for_session(&session).unwrap();
    let call = ToolCall::function(
        "retained-Root",
        "default::spawnSession",
        serde_json::to_string(&f.request).unwrap(),
    );
    for case in ["plan", "disabled", "missing_caller"] {
        f.creator.config.write().await.tools.disabled = if case == "disabled" {
            vec!["spawn_session".into()]
        } else {
            vec![]
        };
        let mut context = ToolExecutionContext {
            session_id: Some(&session.id),
            root_session_id: Some(&session.id),
            executing_supervisor: ExecutingSupervisorObservation::capture_from_executing_session(
                &session,
            ),
            ..ToolExecutionContext::none(&call.id)
        };
        context.plan_read_only = case == "plan";
        if case == "missing_caller" {
            context.executing_supervisor = None;
        }
        let root = RetainedToolExecution::new(
            &call,
            "spawn_session",
            true,
            Some(FRAMEWORK_ROOT_SPAWN_CONTRACT_V1),
        )
        .unwrap();
        assert!(root.owner_is_available(tools.as_ref()));
        let caller = (case != "missing_caller")
            .then(|| Arc::new(bamboo_domain::SessionCallerReference::from(&session)));
        bamboo_agent_core::tools::with_executing_session_caller(
            caller,
            with_retained_tool_execution(Some(root), async {
                assert!(tools
                    .check_permissions_for_exact(&call, "spawn_session", &context)
                    .await
                    .is_err());
                assert!(tools
                    .execute_exact_with_context_outcome(&call, "spawn_session", context)
                    .await
                    .is_err());
            }),
        )
        .await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(f.count().await, 1);
    }
    assert_eq!(f.activation.calls.load(Ordering::SeqCst), 0);
}

#[async_trait]
impl bamboo_tools::permission::PermissionChecker for RootOwnerPermissionProbe {
    async fn needs_confirmation(
        &self,
        _: bamboo_tools::permission::PermissionType,
        _: &str,
    ) -> bool {
        true
    }
    async fn request_confirmation(
        &self,
        context: bamboo_tools::permission::PermissionContext,
    ) -> Result<bool, bamboo_tools::permission::PermissionError> {
        self.checks.fetch_add(1, Ordering::SeqCst);
        if self.deny.load(Ordering::SeqCst) {
            Err(bamboo_tools::permission::PermissionError::Denied(
                "Host denied exact Root operation".into(),
            ))
        } else {
            Err(bamboo_tools::permission::PermissionError::confirmation_required(context))
        }
    }
    fn grant_session_permission(&self, _: bamboo_tools::permission::PermissionType, _: String) {
        panic!("classification and pending/denied approval cannot install a grant");
    }
}

#[tokio::test]
async fn retained_legacy_custom_owner_keeps_arguments_and_permission_route_after_fresh_cutover() {
    use bamboo_agent_core::tools::{
        with_retained_tool_execution, RetainedToolExecution, ToolCall, ToolExecutionContext,
        ToolExecutor,
    };
    use bamboo_server_tools::session_control::versioned::{SpawnSessionTool, VersionedRootTools};
    let f = Fixture::new().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let checks = Arc::new(AtomicUsize::new(0));
    let registry = bamboo_tools::ToolRegistry::new();
    for name in ["spawn_session", "spawnSession", "vendor::spawn_session"] {
        registry
            .register(LegacySpawnPermissionOwner {
                name,
                calls: calls.clone(),
            })
            .unwrap();
    }
    let builtin = Arc::new(
        bamboo_tools::BuiltinToolExecutor::with_registry_and_permissions(
            registry,
            Arc::new(RootOwnerPermissionProbe {
                checks: checks.clone(),
                deny: Arc::new(AtomicBool::new(true)),
            }),
        ),
    );
    let legacy: Arc<dyn ToolExecutor> = builtin.clone();
    let spawn = Arc::new(SpawnSessionTool::new(
        Arc::new(f.creator.clone()),
        f.creator.store.clone(),
        f.creator.config.clone(),
        legacy.clone(),
    ));
    let installed: Arc<dyn ToolExecutor> = Arc::new(VersionedRootTools::new(
        legacy,
        spawn,
        f.creator.store.clone(),
        builtin,
    ));
    for version in [None, Some(1)] {
        let mut session = Session::new(uuid::Uuid::new_v4().to_string(), "private-model");
        session.session_version = version;
        f.creator.store.save_session(&session).await.unwrap();
        let before_count = f.count().await;
        let bound = installed.for_session(&session).unwrap();
        for tools in [&installed, &bound] {
            for name in ["spawn_session", "spawnSession", "vendor::spawn_session"] {
                for args in [
                    json!({"payload":"custom"}),
                    serde_json::to_value(&f.request).unwrap(),
                ] {
                    let call = ToolCall::function(
                        uuid::Uuid::new_v4().to_string(),
                        name,
                        args.to_string(),
                    );
                    let context = || ToolExecutionContext {
                        session_id: Some(&session.id),
                        root_session_id: Some(&session.id),
                        ..ToolExecutionContext::none(&call.id)
                    };
                    if name == "spawn_session" {
                        assert!(tools
                            .check_permissions_for(&call, &context())
                            .await
                            .is_err());
                    } else {
                        assert!(tools
                            .check_permissions_for(&call, &context())
                            .await
                            .unwrap()
                            .is_none());
                    }
                    let retained = RetainedToolExecution::new(&call, name, true, None).unwrap();
                    with_retained_tool_execution(Some(retained), async {
                        assert!(tools
                            .check_permissions_for_exact(&call, name, &context())
                            .await
                            .unwrap()
                            .is_none());
                        assert!(tools
                            .check_permissions_for_resolved(&call, name, &args, &context())
                            .await
                            .unwrap()
                            .is_none());
                        let result = tools
                            .execute_exact_with_context_outcome(&call, name, context())
                            .await
                            .unwrap()
                            .into_tool_result();
                        assert!(result.success);
                        assert_eq!(value(result), json!({"owner":name,"args":args}));
                    })
                    .await;
                }
            }
        }
        assert_eq!(f.count().await, before_count);
        assert_eq!(
            serde_json::to_value(f.creator.store.expect_session(&session.id).await).unwrap(),
            serde_json::to_value(&session).unwrap()
        );
        assert_eq!(f.inbox.inspect(&session.id).await.unwrap().generation, 0);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 24);
    assert_eq!(checks.load(Ordering::SeqCst), 0);
    assert_eq!(f.activation.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn versioned_spawn_framework_owner_keeps_typed_approval_and_deny_before_side_effects() {
    use bamboo_agent_core::tools::{ToolCall, ToolExecutionContext, ToolExecutor};
    use bamboo_server_tools::session_control::versioned::{SpawnSessionTool, VersionedRootTools};
    let f = Fixture::new().await;
    let session = f
        .creator
        .store
        .expect_session(&f.supervisor.session_id)
        .await;
    let original = serde_json::to_value(&session).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let checks = Arc::new(AtomicUsize::new(0));
    let deny = Arc::new(AtomicBool::new(false));
    let registry = bamboo_tools::ToolRegistry::new();
    registry
        .register(LegacySpawnPermissionOwner {
            name: "spawn_session",
            calls: calls.clone(),
        })
        .unwrap();
    let builtin = Arc::new(
        bamboo_tools::BuiltinToolExecutor::with_registry_and_permissions(
            registry,
            Arc::new(RootOwnerPermissionProbe {
                checks: checks.clone(),
                deny: deny.clone(),
            }),
        ),
    );
    let legacy: Arc<dyn ToolExecutor> = builtin.clone();
    let spawn = Arc::new(SpawnSessionTool::new(
        Arc::new(f.creator.clone()),
        f.creator.store.clone(),
        f.creator.config.clone(),
        legacy.clone(),
    ));
    let installed = VersionedRootTools::new(legacy, spawn, f.creator.store.clone(), builtin);
    let tools = installed.for_session(&session).unwrap();
    let args = serde_json::to_value(&f.request).unwrap();
    let call = ToolCall::function(
        "framework-Root-owner-approval",
        "default::spawnSession",
        args.to_string(),
    );
    let (event_tx, mut event_rx) = tokio::sync::mpsc::channel(16);
    let context = || ToolExecutionContext {
        session_id: Some(&session.id),
        root_session_id: Some(&session.id),
        event_tx: Some(&event_tx),
        executing_supervisor: ExecutingSupervisorObservation::capture_from_executing_session(
            &session,
        ),
        ..ToolExecutionContext::none(&call.id)
    };
    // The public unbound exact gate still rejects a missing original caller
    // before the additional permission gate is entered. Supervisor flags alone
    // cannot reconstruct a generic caller observation.
    let checks_before = checks.load(Ordering::SeqCst);
    let mut missing_observation = context();
    missing_observation.executing_supervisor = None;
    assert!(installed
        .check_permissions_for_exact(&call, "spawn_session", &missing_observation)
        .await
        .is_err());
    assert!(installed
        .execute_exact_with_context_outcome(&call, "spawn_session", missing_observation)
        .await
        .is_err());
    assert_eq!(checks.load(Ordering::SeqCst), checks_before);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    f.creator.config.write().await.tools.disabled = vec!["spawn_session".into()];
    assert!(with_caller_fixture(
        &session,
        installed.check_permissions_for_exact(&call, "spawn_session", &context())
    )
    .await
    .is_err());
    assert!(with_caller_fixture(
        &session,
        installed.execute_exact_with_context_outcome(&call, "spawn_session", context())
    )
    .await
    .is_err());
    assert_eq!(checks.load(Ordering::SeqCst), checks_before);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    f.creator.config.write().await.tools.disabled.clear();

    let asks = with_caller_fixture(&session, async {
        [
            tools
                .check_permissions_for(&call, &context())
                .await
                .unwrap()
                .unwrap(),
            tools
                .check_permissions_for_exact(&call, "spawn_session", &context())
                .await
                .unwrap()
                .unwrap(),
            tools
                .check_permissions_for_resolved(&call, "spawn_session", &args, &context())
                .await
                .unwrap()
                .unwrap(),
            tools
                .execute_exact_with_context_outcome(&call, "spawn_session", context())
                .await
                .unwrap(),
        ]
    })
    .await;
    for outcome in asks {
        let payload = value(outcome.into_tool_result());
        assert_eq!(payload["status"], "awaiting_permission_approval");
        let request: bamboo_tools::permission::PermissionRequest =
            serde_json::from_value(payload["permission_request"].clone()).unwrap();
        assert_eq!(request.tool_name, "spawn_session");
        assert_eq!(request.request_id, call.id);
        assert_eq!(request.session_id, session.id);
        assert!(request.resource.contains(&f.project_id().to_string()));
        assert!(request.resource.contains(f.workspace()));
        let event = event_rx.try_recv().unwrap();
        assert!(
            matches!(event, bamboo_agent_core::AgentEvent::ToolApprovalRequested { tool_call_id, parameters, .. } if tool_call_id == call.id && parameters == args)
        );
    }
    deny.store(true, Ordering::SeqCst);
    let result = with_caller_fixture(
        &session,
        tools.execute_exact_with_context_outcome(&call, "spawn_session", context()),
    )
    .await;
    assert!(
        matches!(result, Err(bamboo_agent_core::tools::ToolError::Execution(ref error)) if error.contains("Host denied exact Root operation")),
        "{result:?}"
    );
    assert_eq!(checks.load(Ordering::SeqCst), 5);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "framework ownership cannot run the custom legacy implementation"
    );
    assert_eq!(f.count().await, 1);
    assert_eq!(f.activation.calls.load(Ordering::SeqCst), 0);
    assert_eq!(f.inbox.inspect(&session.id).await.unwrap().generation, 0);
    assert_eq!(
        serde_json::to_value(f.creator.store.expect_session(&session.id).await).unwrap(),
        original
    );
}

#[tokio::test]
async fn role_neutral_root_creation_adapter_preserves_existing_host_scope_and_caller_lifetime() {
    use bamboo_domain::SessionCallerReference;
    use bamboo_server_tools::session_control::root_creation::{
        SessionRootCreatePort, SupervisorRootCreateAdapter,
    };
    let f = Fixture::new().await;
    let adapter =
        SupervisorRootCreateAdapter::new(Arc::new(f.creator.clone()), f.creator.store.clone());
    let supervisor = f
        .creator
        .store
        .load_execution_admission_snapshot(&f.supervisor.session_id)
        .await
        .unwrap()
        .unwrap();
    let caller = SessionCallerReference::from(&supervisor);
    let current_scope = adapter.scope(&caller).await.unwrap();
    assert!(current_scope.success);
    let mut stale = caller.clone();
    stale.root_tool_authority_revision += 1;
    assert!(adapter.scope(&stale).await.is_err());
    let root = Session::new("role-neutral-no-grant", "model");
    let child = Session::new_child_of("role-neutral-child-no-grant", &root, "model", "short child");
    for session in [root, child] {
        f.creator.store.save_session(&session).await.unwrap();
        let before = f.count().await;
        let caller = SessionCallerReference::from(&session);
        let error = adapter
            .create(&caller, f.request.clone())
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("session_root_scope_unavailable"),
            "{error}"
        );
        assert_eq!(f.count().await, before);
    }
}

#[path = "host_root_create_app_tests.rs"]
mod host_app;

#[tokio::test]
async fn saved_goal_is_frozen_for_one_creation_and_only_sent_as_inbox_metadata() {
    use bamboo_domain::{RuntimeSessionPersistence, SessionCallerReference, SessionMessageBody};
    let enable_notices = |inbox: &FileSessionInbox| {
        inbox.enable_material_notifications(
            bamboo_orchestration::managed_session::project_handoff_notice,
            bamboo_orchestration::managed_session::project_managed_notice,
        );
    };
    let f = Fixture::new().await;
    enable_notices(&f.inbox);
    let store = &f.creator.store;
    let id = &f.supervisor.session_id;
    let supervisor = store.load_session(id).await.unwrap().unwrap();
    let caller = SessionCallerReference::from(&supervisor);
    let mut plan = bamboo_tools::TaskTool::task_list_from_args(&json!({"tasks":[
        {"id":"C","content":"count c","status":"pending"},
        {"id":"D","content":"count d","status":"pending"},
        {"id":"E","content":"unrelated","status":"pending"},
        {"id":"F","content":"count f","status":"pending"},
        {"id":"G","content":"sum cdf","status":"pending","dependsOn":["C","D","F"],"completionCriteria":["exact sum"]}
    ]}),id).unwrap();
    plan.items[0].notes = "private note".into();
    assert!(f
        .creator
        .repo
        .update_task_list_control_plane(id, &plan, "7")
        .await
        .unwrap());
    let mut request = f.request.clone();
    request.message.insert_str(
        0,
        bamboo_orchestration::managed_session::goal::READY_INSTRUCTION,
    );
    request.notify_on_material_event = true;
    request.thinking_mode = Some(RootThinkingMode::Ultra);
    request.ready_from = Some(bamboo_domain::GoalTaskSource {
        task_version: 6,
        targets: vec!["G".into()],
        verify_results: false,
        rework: Vec::new(),
    });
    assert!(f
        .creator
        .create_observed(&caller, request.clone())
        .await
        .unwrap_err()
        .to_string()
        .contains("version changed"));
    assert!(f
        .creator
        .operations
        .load_for_status(&f.digest())
        .await
        .unwrap()
        .is_none());
    assert_eq!(f.count().await, 1);
    request.ready_from.as_mut().unwrap().task_version = 7;
    let created = accepted(
        f.creator
            .create_observed(&caller, request.clone())
            .await
            .unwrap(),
    );
    let target = created["target_session_id"].as_str().unwrap();
    let operation = f
        .creator
        .operations
        .load_for_status(&f.digest())
        .await
        .unwrap()
        .unwrap();
    let frozen = operation.goal_tasks.as_ref().unwrap();
    let args = frozen.task_arguments();
    assert_eq!(args["tasks"].as_array().unwrap().len(), 4);
    assert_eq!(args["tasks"][3]["dependsOn"], json!(["C", "D", "F"]));
    assert_eq!(args["tasks"][3]["completionCriteria"], json!(["exact sum"]));
    assert!(!args.to_string().contains("private note") && !args.to_string().contains("unrelated"));
    // The Project Manager's execution can advance and reopen independently
    // of the source version and the frozen dispatch. Use the actual Host
    // receipt and guarded, message-free storage view here.
    {
        use bamboo_domain::{FunctionCall, Message, TaskItemStatus, ToolCall};
        use bamboo_orchestration::managed_session::board::task_progress::TaskProgress;
        let mut source = store.load_session(id).await.unwrap().unwrap();
        let call = ToolCall {
            id: "delegate".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "session_control".into(),
                arguments: json!({"action":"create","request":request,
                    "goal":{"scope":"project","ready_from":request.ready_from}})
                .to_string(),
            },
        };
        source.add_message(Message::assistant("Sending the plan", Some(vec![call])));
        source.add_message(Message::tool_result("delegate", created.to_string()));
        let mut execution = bamboo_tools::TaskTool::task_list_from_args(&args, target).unwrap();
        execution.items[0].notes = "Manager private".into();
        for (version, status) in [
            ("1", TaskItemStatus::Completed),
            ("2", TaskItemStatus::InProgress),
        ] {
            execution.items[0].status = status.clone();
            assert!(f
                .creator
                .repo
                .update_task_list_control_plane(target, &execution, version)
                .await
                .unwrap());
            let progress = TaskProgress::read(&source, Some(store.as_ref()))
                .await
                .unwrap();
            assert!(progress.unavailable().is_empty());
            let display = progress.display(source.own_task_list().unwrap().clone());
            assert_eq!(display.items[0].status, status);
            assert_eq!(display.items[0].notes, "private note");
            assert_eq!(display.items[2].status, TaskItemStatus::Pending);
            assert!(progress.prompt(&display).contains("unrelated"));
            assert!(!progress.prompt(&display).contains("Manager private"));
            assert_eq!(
                source.own_task_list().unwrap().items[0].status,
                TaskItemStatus::Pending
            );
        }
        source.set_task_list_version_meta("8");
        assert!(TaskProgress::read(&source, Some(store.as_ref()))
            .await
            .is_none());
    }
    plan.items[4].depends_on[2] = "E".into();
    // A concurrent edit cannot slip between snapshot selection and
    // reservation. After release a new selector sees the edit, but the
    // admitted request below still replays the original operation.
    let (started, held) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    let reserving = store.with_supervisor_dispatch_reservation(
        &caller,
        request.ready_from.as_ref(),
        |_, snapshot| async move {
            assert_eq!(snapshot.as_ref(), Some(frozen));
            started.send(()).unwrap();
            resume.await.unwrap();
            Ok(())
        },
    );
    let editing = async {
        held.await.unwrap();
        let edit = f
            .creator
            .repo
            .update_task_list_control_plane(id, &plan, "8");
        tokio::pin!(edit);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut edit)
                .await
                .is_err()
        );
        release.send(()).unwrap();
        assert!(edit.await.unwrap());
    };
    let (result, ()) = tokio::join!(reserving, editing);
    result.unwrap();
    let (restarted, inbox, activation) = Fixture::open(f.home.path()).await;
    enable_notices(&inbox);
    let again = accepted(
        restarted
            .create_observed(&caller, request.clone())
            .await
            .unwrap(),
    );
    assert_eq!(again["receipt_id"], created["receipt_id"]);
    assert_eq!(activation.calls.load(Ordering::SeqCst), 0);
    request.ready_from.as_mut().unwrap().task_version = 8;
    let conflict = restarted
        .create_observed(&caller, request.clone())
        .await
        .unwrap();
    assert!(!conflict.success && conflict.result.contains("idempotency_conflict"));
    let envelope = inbox.claim(target, 1).await.unwrap().remove(0).envelope;
    let SessionMessageBody::Content(body) = &envelope.body else {
        panic!()
    };
    assert_eq!(body.goal_tasks.as_ref(), Some(frozen));
    let rendered = envelope.to_provider_message().unwrap();
    assert_eq!(rendered.content, request.message);
    assert!(!rendered.content.contains("sum cdf"));
    assert!(bamboo_domain::is_matching_session_message(
        &rendered, &envelope
    ));
    assert_eq!(f.count().await, 2);
}
