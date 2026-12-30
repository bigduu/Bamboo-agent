//! Canonical admission through actual Repository-issued Root Actor bindings.
use super::*;
use bamboo_domain::{
    ActorActivationFinish, ActorDirectoryPort, Message, RootActorExecutionBinding,
    RuntimeSessionPersistence, SessionAuthorityConflict,
};
use bamboo_storage::SessionStoreV2;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(8);

fn repository(storage: Arc<dyn Storage>, directory: Arc<SessionStoreV2>) -> SessionRepository {
    SessionRepository::new(
        Arc::default(),
        storage.clone(),
        Arc::new(LockedSessionStore::new(storage)),
    )
    .with_root_actor_directory(directory)
}

async fn finish(binding: &mut RootActorExecutionBinding) {
    binding
        .directory
        .finish_activation(
            &binding.owner.fence,
            chrono::Utc::now(),
            ActorActivationFinish::Succeeded,
        )
        .await
        .unwrap();
    binding.disarm_abandonment();
}

#[tokio::test]
async fn bound_root_admission_reads_full_canonical_history_with_stale_index() {
    let home = tempfile::tempdir().unwrap();
    let stale = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
    let publisher = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
    let mut root = Session::new("bound-root-admission-stale-index", "model");
    root.add_message(Message::assistant("completed iteration", None));
    root.add_message(Message::user("pending repeat input"));
    root.metadata
        .insert("runtime.admission_fixture".into(), "durable-current".into());
    publisher.save_session(&root).await.unwrap();
    let host = repository(stale.clone(), publisher.clone());
    let mut cache_sentinel = root.clone();
    cache_sentinel.messages.clear();
    cache_sentinel.add_message(Message::user("cache must not be published by admission"));
    host.cache.insert(
        root.id.clone(),
        Arc::new(crate::SessionSnapshot::new(cache_sentinel.clone())),
    );
    let mut binding = host
        .bind_root_actor_execution(&root, "canonical-admission-run")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stale.load_session(&root.id).await.unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    let main = home
        .path()
        .join("sessions")
        .join(&root.id)
        .join("session.json");
    let runtime = main.with_file_name("runtime.json");
    let before = [
        std::fs::read(&main).unwrap(),
        std::fs::read(&runtime).unwrap(),
        std::fs::read(publisher.index_path()).unwrap(),
    ];
    let loaded = binding
        .persistence
        .load_runtime_admission_snapshot(&root.id)
        .await
        .expect("bound Root admission must use the full canonical reader")
        .unwrap();
    assert_eq!(loaded.created_at, binding.owner.created_at);
    assert_eq!(
        serde_json::to_value(&loaded.messages).unwrap(),
        serde_json::to_value(&root.messages).unwrap()
    );
    assert_eq!(
        loaded.messages.last().unwrap().content,
        "pending repeat input"
    );
    assert_eq!(
        loaded.metadata["runtime.admission_fixture"],
        "durable-current"
    );
    assert!(binding
        .persistence
        .load_runtime_admission_snapshot("another-root")
        .await
        .is_err());
    assert_eq!(
        serde_json::to_value(read_cached_session(host.cache(), &root.id).unwrap()).unwrap(),
        serde_json::to_value(cache_sentinel).unwrap()
    );
    assert_eq!(
        [
            std::fs::read(&main).unwrap(),
            std::fs::read(&runtime).unwrap(),
            std::fs::read(publisher.index_path()).unwrap(),
        ],
        before
    );
    assert_eq!(
        stale.load_session(&root.id).await.unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    finish(&mut binding).await;
    assert!(binding
        .persistence
        .load_runtime_admission_snapshot(&root.id)
        .await
        .is_err());
}

struct PausedRootAdmissionStorage {
    inner: Arc<SessionStoreV2>,
    reached: tokio::sync::Barrier,
    release: tokio::sync::Barrier,
}

impl PausedRootAdmissionStorage {
    async fn pause(&self, loaded: Option<Session>) -> std::io::Result<Option<Session>> {
        self.reached.wait().await;
        self.release.wait().await;
        Ok(loaded)
    }
}

#[async_trait::async_trait]
impl Storage for PausedRootAdmissionStorage {
    fn supports_root_actor_runtime_write(&self) -> bool {
        true
    }
    async fn save_session(&self, session: &Session) -> std::io::Result<()> {
        self.inner.save_session(session).await
    }
    async fn delete_session(&self, id: &str) -> std::io::Result<bool> {
        self.inner.delete_session(id).await
    }
    async fn load_root_authority(&self, id: &str) -> std::io::Result<Option<Session>> {
        self.inner.load_root_authority(id).await
    }
    async fn load_session(&self, id: &str) -> std::io::Result<Option<Session>> {
        self.pause(self.inner.load_session(id).await?).await
    }
    async fn load_execution_admission_snapshot(
        &self,
        id: &str,
    ) -> std::io::Result<Option<Session>> {
        self.pause(self.inner.load_execution_admission_snapshot(id).await?)
            .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bound_root_admission_rechecks_fence_after_snapshot_materialization() {
    assert_replaced_owner_rejected(RuntimeRead::Admission).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bound_root_runtime_rechecks_fence_after_snapshot_materialization() {
    assert_replaced_owner_rejected(RuntimeRead::Session).await;
}

async fn assert_replaced_owner_rejected(read: RuntimeRead) {
    for rebirth in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let store = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
        let mut root = Session::new("bound-root-admission-race", "model");
        root.add_message(Message::user("original Root history"));
        store.save_session(&root).await.unwrap();
        let paused = Arc::new(PausedRootAdmissionStorage {
            inner: store.clone(),
            reached: tokio::sync::Barrier::new(2),
            release: tokio::sync::Barrier::new(2),
        });
        let host = repository(paused.clone(), store.clone());
        let mut binding = host
            .bind_root_actor_execution(&root, "original-admission-run")
            .await
            .unwrap()
            .unwrap();
        let reader = binding.persistence.clone();
        let id = root.id.clone();
        let reading = tokio::spawn(async move {
            match read {
                RuntimeRead::Admission => reader.load_runtime_admission_snapshot(&id).await,
                RuntimeRead::Session => reader.load_runtime_session(&id).await,
            }
        });
        tokio::time::timeout(WAIT, paused.reached.wait())
            .await
            .expect("actual bound read reached its materialized snapshot");
        store
            .finish_activation(
                &binding.owner.fence,
                chrono::Utc::now(),
                ActorActivationFinish::Cancelled,
            )
            .await
            .unwrap();
        binding.disarm_abandonment();
        if rebirth {
            assert!(store.delete_session(&root.id).await.unwrap());
            let mut recreated = store
                .recreate_root_session(&root.id, "new-model")
                .await
                .unwrap();
            assert_ne!(recreated.created_at, root.created_at);
            recreated.add_message(Message::user("new Root private history"));
            store.save_session(&recreated).await.unwrap();
            root = recreated;
        }
        let replacement_host = repository(store.clone(), store.clone());
        let mut replacement = replacement_host
            .bind_root_actor_execution(&root, "replacement-admission-run")
            .await
            .unwrap()
            .unwrap();
        let main = home
            .path()
            .join("sessions")
            .join(&root.id)
            .join("session.json");
        let runtime = main.with_file_name("runtime.json");
        let before = [
            std::fs::read(&main).unwrap(),
            std::fs::read(&runtime).unwrap(),
            std::fs::read(store.index_path()).unwrap(),
        ];
        paused.release.wait().await;
        let result = tokio::time::timeout(WAIT, reading).await.unwrap().unwrap();
        let error = result.expect_err("superseded Root reader cannot release a snapshot");
        assert!(error
            .get_ref()
            .is_some_and(|cause| cause.is::<SessionAuthorityConflict>()));
        assert!(host.cache().is_empty());
        assert_eq!(
            [
                std::fs::read(&main).unwrap(),
                std::fs::read(&runtime).unwrap(),
                std::fs::read(store.index_path()).unwrap(),
            ],
            before
        );
        assert_eq!(
            store
                .inspect_actor(&root.id)
                .await
                .unwrap()
                .activation
                .unwrap()
                .fence(),
            replacement.owner.fence
        );
        finish(&mut replacement).await;
    }
}

struct FaultyRootAdmissionStorage {
    inner: Arc<SessionStoreV2>,
    fault: &'static str,
}

pub(super) fn changed_generation(mut session: Session) -> Session {
    session.conversation_reset = Some(bamboo_domain::ConversationResetState {
        schema_version: 1,
        conversation_revision: 1,
        receipts: vec![bamboo_domain::ConversationResetReceipt {
            operation_id: format!("0:{}", uuid::Uuid::new_v4()),
            birth_token: session.root_mode_birth_token(),
            expected_snapshot_sha256: "a".repeat(64),
            previous_revision: 0,
            conversation_revision: 1,
            retained_system_messages: 0,
            reset_at: session.updated_at,
        }],
    });
    session
}

#[async_trait::async_trait]
impl Storage for FaultyRootAdmissionStorage {
    fn supports_root_actor_runtime_write(&self) -> bool {
        true
    }
    async fn save_session(&self, session: &Session) -> std::io::Result<()> {
        self.inner.save_session(session).await
    }
    async fn delete_session(&self, id: &str) -> std::io::Result<bool> {
        self.inner.delete_session(id).await
    }
    async fn load_root_authority(&self, id: &str) -> std::io::Result<Option<Session>> {
        self.inner.load_root_authority(id).await
    }
    async fn load_session(&self, id: &str) -> std::io::Result<Option<Session>> {
        let loaded = self.inner.load_session(id).await?;
        Ok(if self.fault == "generation" {
            loaded.map(changed_generation)
        } else {
            loaded
        })
    }
    async fn load_execution_admission_snapshot(
        &self,
        id: &str,
    ) -> std::io::Result<Option<Session>> {
        if self.fault == "io" {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "injected canonical read failure",
            ));
        }
        if self.fault == "absent" {
            return Ok(None);
        }
        let mut loaded = self
            .inner
            .load_execution_admission_snapshot(id)
            .await?
            .unwrap();
        match self.fault {
            "id" => loaded.id = "another-root".into(),
            "birth" => loaded.created_at += chrono::Duration::seconds(1),
            "kind" => loaded.kind = bamboo_domain::SessionKind::Child,
            "generation" => loaded = changed_generation(loaded),
            _ => unreachable!(),
        }
        Ok(Some(loaded))
    }
}

#[tokio::test]
async fn bound_root_admission_rejects_changed_identity_and_read_failures() {
    for fault in ["id", "birth", "kind", "generation", "absent", "io"] {
        let home = tempfile::tempdir().unwrap();
        let store = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
        let root = Session::new("bound-root-admission-fault", "model");
        store.save_session(&root).await.unwrap();
        let storage = Arc::new(FaultyRootAdmissionStorage {
            inner: store.clone(),
            fault,
        });
        let host = repository(storage, store.clone());
        let mut binding = host
            .bind_root_actor_execution(&root, "fault-admission-run")
            .await
            .unwrap()
            .unwrap();
        let main = home
            .path()
            .join("sessions")
            .join(&root.id)
            .join("session.json");
        let runtime = main.with_file_name("runtime.json");
        let before = [
            std::fs::read(&main).unwrap(),
            std::fs::read(&runtime).unwrap(),
            std::fs::read(store.index_path()).unwrap(),
        ];
        let error = binding
            .persistence
            .load_runtime_admission_snapshot(&root.id)
            .await
            .expect_err("invalid bound Root admission must remain rejected");
        if fault == "io" {
            assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
        } else {
            assert!(error
                .get_ref()
                .is_some_and(|cause| cause.is::<SessionAuthorityConflict>()));
        }
        if fault == "generation" {
            let error = binding
                .persistence
                .load_runtime_session(&root.id)
                .await
                .expect_err("bound runtime read cannot adopt another conversation");
            assert!(error
                .get_ref()
                .is_some_and(|cause| cause.is::<SessionAuthorityConflict>()));
        }
        assert!(host.cache().is_empty());
        assert_eq!(
            [
                std::fs::read(&main).unwrap(),
                std::fs::read(&runtime).unwrap(),
                std::fs::read(store.index_path()).unwrap(),
            ],
            before,
            "fault={fault}"
        );
        finish(&mut binding).await;
    }
}

#[tokio::test]
async fn work_root_admits_exact_dispatch_before_current_user_peer_at_running_safe_point() {
    use crate::ticket_runtime::{TicketDispatchBinding, TICKET_DISPATCH_KEY};
    use crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY;
    use bamboo_domain::session::inbox::SupervisorInput;
    use bamboo_domain::{
        SessionActivationPolicy, SessionCallerReference, SessionInboxPort,
        SessionMessageDeliveryIntent, SessionMessageEnvelope, SessionMessageKind,
        SessionMessageSource, SupervisorReference,
    };
    use bamboo_storage::FileSessionInbox;

    let home = tempfile::tempdir().unwrap();
    let store = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
    let inbox = Arc::new(FileSessionInbox::new(store.clone(), Default::default()));
    let supervisor: SupervisorReference = (&store
        .get_or_create_default_supervisor("model")
        .await
        .unwrap())
        .into();
    let manager = store
        .load_session(&supervisor.session_id)
        .await
        .unwrap()
        .unwrap();
    let dispatch = serde_json::to_string(&TicketDispatchBinding {
        dispatch_key: "dispatch".into(),
        spec_hash: "spec".into(),
        assignment_id: "work".into(),
        binding: bamboo_tickets::ScopeBinding {
            scope_id: "scope".into(),
            supervisor_session_id: manager.id.clone(),
            binding_revision: 1,
        },
        max_rounds: None,
        highest_reasoning: false,
        receipt: None,
        receipt_created_at: None,
    })
    .unwrap();
    let mut worker = Session::new("work-root", "model");
    worker.set_project_id_meta("work-project");
    worker
        .set_pending_injected_messages(vec![serde_json::json!({"content":"ignored legacy input"})]);
    worker
        .metadata
        .insert(TICKET_DISPATCH_KEY.into(), dispatch.clone());
    let peer = Session::new("peer", "model");
    store.save_session(&worker).await.unwrap();
    store.save_session(&peer).await.unwrap();

    let mut note = SessionMessageEnvelope::user_input(&worker.id, "peer observation");
    note.kind = SessionMessageKind::PeerMessage;
    note.source = SessionMessageSource::Session {
        session_id: peer.id.clone(),
    };
    note.id = bamboo_domain::session_peer_message_id(
        &peer.id,
        peer.created_at,
        &worker.id,
        worker.created_at,
        "note",
    );
    note.correlation_id = Some("note".into());
    note.thread_id = Some(note.id.to_string());
    inbox
        .deliver_current_user_peer_message(
            &note,
            &SessionCallerReference::from(&peer),
            &worker,
            None,
            SessionMessageDeliveryIntent::QueueOnly,
        )
        .await
        .unwrap();
    let unrelated = SessionMessageEnvelope::user_input(&worker.id, "separate user instruction");
    inbox
        .deliver_with_activation_intent(
            &unrelated,
            SessionActivationPolicy::RespectSpecificWait,
            None,
        )
        .await
        .unwrap();
    let target = store
        .inspect_supervisor_current_user_target(&supervisor, &worker.id)
        .await
        .unwrap();
    let mut first = SessionMessageEnvelope::user_input(&worker.id, "reserved Work instruction");
    first.kind = SessionMessageKind::PeerMessage;
    first.source = SessionMessageSource::Session {
        session_id: manager.id.clone(),
    };
    first.id = bamboo_domain::supervisor_current_user_message_id(&supervisor, &target, "dispatch");
    first.correlation_id = Some("dispatch".into());
    inbox
        .deliver_supervisor_input(
            &SessionCallerReference::from(&manager),
            &supervisor,
            &target,
            &first,
            SupervisorInput::BoundTicket {
                expected_dispatch: &dispatch,
            },
        )
        .await
        .unwrap();

    let run = "work-run";
    let mut binding = repository(store.clone(), store.clone())
        .bind_root_actor_execution(&worker, run)
        .await
        .unwrap()
        .unwrap();
    let owner = &binding.persistence;
    let initial = owner
        .admit_root_inbox(&mut worker, inbox.clone(), Some(run))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(initial.merged, 0);
    let work = owner
        .admit_managed_work_input(&mut worker, inbox.clone(), run, &first.id)
        .await
        .unwrap();
    assert_eq!(work.admission_error, None);
    assert_eq!(work.merged, 1);
    assert_eq!(work.committed_messages[0].id, first.id.as_str());
    // A running Actor alone cannot consume peer input until Work admission
    // has installed the assignment's local plan and cleared any waits.
    worker.agent_runtime_state = Some(bamboo_domain::AgentRuntimeState::new(run));
    for blocked in ["before-plan", "waiting"] {
        if blocked == "waiting" {
            worker
                .metadata
                .insert(TICKET_LOCAL_PLAN_KEY.into(), "work".into());
            worker
                .metadata
                .insert("runtime.suspend_reason".into(), "human".into());
        }
        let turn = owner
            .admit_root_inbox_for_turn(&mut worker, inbox.clone(), Some(run))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(turn.merged, 0);
        assert!(!inbox.was_admitted(&worker.id, &note.id).await.unwrap());
    }
    worker.metadata.remove("runtime.suspend_reason");
    let mut full = worker.clone();
    let inputs = &mut full
        .runtime_metadata
        .as_mut()
        .unwrap()
        .supervised_root_outcomes
        .as_mut()
        .unwrap()
        .facts
        .last_mut()
        .unwrap()
        .inputs;
    assert_eq!(inputs.len(), 1);
    inputs.resize(
        bamboo_domain::session::MAX_SUPERVISED_ROOT_OUTCOME_INPUTS,
        inputs[0].clone(),
    );
    let capped = owner
        .admit_root_inbox_for_turn(&mut full, inbox.clone(), Some(run))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(capped.merged, 0);
    assert!(capped.admission_error.is_none());

    let config = crate::runtime::config::AgentLoopConfig {
        storage: Some(store.clone()),
        persistence: Some(owner.clone()),
        guidance_active_run_id: Some(run.into()),
        work_peer_inbox: Some(inbox.clone()),
        ..Default::default()
    };
    let mut state = worker.agent_runtime_state.clone().unwrap();
    let (_, _, messages) =
        crate::runtime::runner::round_prelude::refresh_round_boundary_with_observation(
            &mut worker,
            &mut state,
            &config,
            None,
            &tokio_util::sync::CancellationToken::new(),
            None,
            run,
            true,
        )
        .await
        .unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].id, note.id.as_str());
    assert!(worker.has_pending_injected_messages());
    assert!(inbox.was_admitted(&worker.id, &note.id).await.unwrap());
    assert!(!inbox.was_admitted(&worker.id, &unrelated.id).await.unwrap());
    assert_eq!(inbox.inspect(&worker.id).await.unwrap().pending, 1);
    assert_eq!(worker.metadata[TICKET_DISPATCH_KEY], dispatch);
    finish(&mut binding).await;
}
