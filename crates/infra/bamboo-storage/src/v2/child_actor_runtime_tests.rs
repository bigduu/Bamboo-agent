//! Real native Child publication and owned Inbox boundaries, independent of Worker IPC.
use super::default_actor_context_tests::DefaultWriteHook;
use super::*;
use bamboo_domain::{
    ActorActivationClaim, ActorActivationFinish, ActorDirectoryPort, ChildActorRuntimeSave,
    ChildActorRuntimeWrite, Message, RootActorRuntimeWrite, RuntimeSessionPersistence,
    SessionActivationPolicy, SessionChildOutcome, SessionInboxConsumerId, SessionInboxLeaseRequest,
    SessionInboxLimits, SessionInboxOwnedClaim, SessionInboxPort, SessionMessageBody,
    SessionMessageContent, SessionMessageEnvelope, SessionMessageId, SessionMessageKind,
    SessionMessageSource, SessionProviderMessage, Storage,
};
use chrono::Duration as LeaseDuration;
use std::sync::Mutex as StdMutex;

const ROOT: &str = "native-child-root";
const CHILD: &str = "native-child";
const WAIT: Duration = Duration::from_secs(10);

#[tokio::test]
async fn child_model_call_usage_replays_once_and_rejects_superseded_writers() {
    use bamboo_domain::{
        ModelCallStatus, ModelTokenUsage, ProviderModelCallUsage, ProviderUsageEvidence,
    };
    use uuid::Uuid;

    let call = ProviderModelCallUsage {
        call_id: Uuid::new_v4(),
        provider_id: Some("synthetic-provider".into()),
        model_id: Some("model".into()),
        status: ModelCallStatus::Success,
        usage: ProviderUsageEvidence::Confirmed {
            counts: ModelTokenUsage {
                input_tokens: Some(13),
                cache_read_input_tokens: Some(0),
                ..Default::default()
            },
            total_tokens: None,
        },
    };
    let (data, owner, base, directory) = {
        let f = Fixture::new().await;
        let unbound = crate::LockedSessionStore::new(f.a.clone());
        assert!(!unbound.records_model_call_usage());
        let bound = Arc::new(
            unbound
                .bind_child_actor_writer(f.owner.clone(), f.a.clone(), f.publisher())
                .unwrap(),
        );
        assert!(bound.records_model_call_usage());
        for (session_id, birth) in [
            (ROOT, f.base.created_at),
            (CHILD, f.base.created_at + LeaseDuration::seconds(1)),
        ] {
            assert_eq!(
                bound
                    .commit_model_call_usage(session_id, birth, call.clone())
                    .await
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput,
            );
        }
        let (first, second) = tokio::join!(
            bound.commit_model_call_usage(CHILD, f.base.created_at, call.clone()),
            f.b.commit_child_model_call_usage(&f.owner, call.clone())
        );
        first.unwrap();
        second.unwrap();
        let directory = f.directory();
        (f._home, f.owner, f.base, directory)
    };

    let reopened = SessionStoreV2::new(data.path().into()).await.unwrap();
    reopened
        .commit_child_model_call_usage(&owner, call.clone())
        .await
        .unwrap();
    let original = reopened
        .load_child_model_call_usage(ROOT, CHILD, call.call_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(original.root_session_id, ROOT);
    assert_eq!(original.child_session_id, CHILD);
    assert_eq!(original.session_created_at, base.created_at);
    assert_eq!(original.run_id, owner.fence.run_id);
    assert_eq!(original.activation_attempt, owner.fence.attempt);
    assert_eq!(original.call, call);
    let conflicting = ProviderModelCallUsage {
        usage: ProviderUsageEvidence::Unavailable,
        ..call.clone()
    };
    assert_eq!(
        reopened
            .commit_child_model_call_usage(&owner, conflicting)
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::AlreadyExists,
    );

    reopened
        .finish_activation(&owner.fence, Utc::now(), ActorActivationFinish::Succeeded)
        .await
        .unwrap();
    let now = Utc::now();
    let activation = reopened
        .claim_activation(&ActorActivationClaim {
            actor_id: CHILD.into(),
            run_id: "local-run-b".into(),
            lease_owner: "tokio-owner-b".into(),
            lease_expires_at: now + LeaseDuration::minutes(1),
            inbox_generation: 0,
            placement_ref: None,
            now,
        })
        .await
        .unwrap();
    let replacement = ChildActorRuntimeWrite::from_session(activation.fence(), &base).unwrap();
    reopened
        .start_activation(&replacement.fence, Utc::now())
        .await
        .unwrap();
    let next = ProviderModelCallUsage {
        call_id: Uuid::new_v4(),
        status: ModelCallStatus::Cancelled,
        usage: ProviderUsageEvidence::Unavailable,
        ..call.clone()
    };
    for stale_call in [call.clone(), next.clone()] {
        assert_eq!(
            reopened
                .commit_child_model_call_usage(&owner, stale_call)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::WouldBlock,
        );
    }
    assert_eq!(
        reopened
            .load_child_model_call_usage(ROOT, CHILD, next.call_id)
            .await
            .unwrap(),
        None,
    );
    assert_eq!(
        reopened
            .commit_child_model_call_usage(&replacement, call.clone())
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::AlreadyExists,
    );
    reopened
        .commit_child_model_call_usage(&replacement, next.clone())
        .await
        .unwrap();
    let accepted = reopened
        .load_child_model_call_usage(ROOT, CHILD, next.call_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(accepted.run_id, replacement.fence.run_id);
    assert_eq!(accepted.activation_attempt, replacement.fence.attempt);
    assert_eq!(accepted.call, next);
    assert_eq!(
        reopened
            .load_child_model_call_usage(ROOT, CHILD, call.call_id)
            .await
            .unwrap(),
        Some(original),
    );
    reopened
        .finish_activation(
            &replacement.fence,
            Utc::now(),
            ActorActivationFinish::Cancelled,
        )
        .await
        .unwrap();
    drop(reopened);
    let cold = SessionStoreV2::new(data.path().into()).await.unwrap();
    let first = cold
        .load_child_run_model_usage(ROOT, CHILD, base.created_at, &owner.fence.run_id)
        .await
        .unwrap();
    assert_eq!(first.total.calls, 1);
    assert_eq!(first.total.confirmed_calls, 1);
    assert_eq!(first.total.input_tokens.tokens, 13);
    assert_eq!(first.total.cache_read_input_tokens.measured_calls, 1);
    assert_eq!(first.total.cache_read_input_tokens.tokens, 0);
    assert_eq!(first.by_model[0].usage, first.total);
    let cancelled = cold
        .load_child_run_model_usage(ROOT, CHILD, base.created_at, &replacement.fence.run_id)
        .await
        .unwrap();
    assert_eq!(cancelled.total.calls, 1);
    assert_eq!(cancelled.total.confirmed_calls, 0);
    assert_eq!(cancelled.total.input_tokens.measured_calls, 0);
    assert_eq!(
        std::fs::read_dir(directory)
            .unwrap()
            .filter(|entry| entry
                .as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("child-model-call-usage-"))
            .count(),
        2,
    );
}

#[tokio::test]
async fn task_status_update_uses_the_current_native_child_writer() {
    use bamboo_domain::{TaskItem, TaskItemStatus};

    let fixture = Fixture::new().await;
    let now = Utc::now();
    let original = TaskList {
        session_id: ROOT.into(),
        title: "Legacy plan copy".into(),
        items: vec![TaskItem {
            id: "step".into(),
            description: "Work item".into(),
            ..TaskItem::default()
        }],
        created_at: now,
        updated_at: now,
    };
    let mut root = fixture.a.load_session(ROOT).await.unwrap().unwrap();
    root.set_task_list(original.clone());
    root.set_task_list_version_meta("7");
    fixture.a.save_runtime_state(&root).await.unwrap();
    let mut child = fixture.base.clone();
    child.set_task_list(original.clone());
    fixture.save(&mut child, true).await.unwrap();
    let bound = crate::LockedSessionStore::new(fixture.a.clone())
        .bind_child_actor_writer(
            fixture.owner.clone(),
            fixture.a.clone(),
            fixture.publisher(),
        )
        .unwrap();
    let observed = bound
        .load_runtime_control_plane(CHILD)
        .await
        .unwrap()
        .unwrap();
    assert!(observed.task_list_version_meta().is_none());
    let mut update = original;
    update.session_id = CHILD.into();
    update.items[0].status = TaskItemStatus::InProgress;
    let bound = Arc::new(bound);
    assert_eq!(
        RuntimeSessionPersistence::commit_task_status_updates(&bound, &observed, &update, 2)
            .await
            .unwrap(),
        Some(2),
    );

    let observed = bound
        .load_runtime_control_plane(CHILD)
        .await
        .unwrap()
        .unwrap();
    fixture
        .b
        .finish_activation(
            &fixture.owner.fence,
            Utc::now(),
            ActorActivationFinish::Cancelled,
        )
        .await
        .unwrap();
    update.items[0].status = TaskItemStatus::Completed;
    assert!(
        RuntimeSessionPersistence::commit_task_status_updates(&bound, &observed, &update, 3)
            .await
            .is_err()
    );
    for (id, version, status) in [
        (ROOT, "7", TaskItemStatus::Pending),
        (CHILD, "2", TaskItemStatus::InProgress),
    ] {
        let saved = fixture
            .a
            .load_runtime_control_plane(id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved.task_list_version_meta().as_deref(), Some(version));
        let task_list = saved.task_list.unwrap();
        assert_eq!(task_list.session_id, id);
        assert_eq!(task_list.items[0].status, status);
    }
}

struct Release(Arc<DefaultWriteHook>);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}

struct Fixture {
    a: Arc<SessionStoreV2>,
    b: Arc<SessionStoreV2>,
    raw: Arc<crate::FileSessionInbox>,
    bound: Arc<dyn SessionInboxPort>,
    base: Session,
    owner: ChildActorRuntimeWrite,
    seen: Arc<StdMutex<Vec<Session>>>,
    _home: tempfile::TempDir,
}
impl Fixture {
    async fn new() -> Self {
        Self::with_duration(LeaseDuration::minutes(1)).await
    }
    async fn with_duration(duration: LeaseDuration) -> Self {
        let home = tempfile::tempdir().unwrap();
        let a = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
        let root = Session::new(ROOT, "model");
        a.save_session(&root).await.unwrap();
        let mut base = Session::new_child_of(CHILD, &root, "model", "native Child");
        base.add_message(Message::user("original Child assignment"));
        a.save_session(&base).await.unwrap();
        let b = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
        let now = Utc::now();
        let activation = a
            .claim_activation(&ActorActivationClaim {
                actor_id: CHILD.into(),
                run_id: "local-run-a".into(),
                lease_owner: "tokio-owner-a".into(),
                lease_expires_at: now + duration,
                inbox_generation: 0,
                placement_ref: None,
                now,
            })
            .await
            .unwrap();
        a.start_activation(&activation.fence(), Utc::now())
            .await
            .unwrap();
        let owner = ChildActorRuntimeWrite::from_session(activation.fence(), &base).unwrap();
        let raw = Arc::new(crate::FileSessionInbox::new(
            a.clone(),
            SessionInboxLimits::default(),
        ));
        let bound = a.bind_child_actor_inbox(&owner, raw.clone()).unwrap();
        Self {
            a,
            b,
            raw,
            bound,
            base,
            owner,
            seen: Arc::default(),
            _home: home,
        }
    }
    fn directory(&self) -> PathBuf {
        self.a.sessions_dir.join(ROOT).join("children").join(CHILD)
    }

    async fn claim_root(&self, root: &Session) -> RootActorRuntimeWrite {
        let now = Utc::now();
        let activation = self
            .a
            .claim_activation(&ActorActivationClaim {
                actor_id: ROOT.into(),
                run_id: "root-run".into(),
                lease_owner: "root-worker".into(),
                lease_expires_at: now + LeaseDuration::minutes(30),
                inbox_generation: 0,
                placement_ref: None,
                now,
            })
            .await
            .unwrap();
        let fence = activation.fence();
        self.a.start_activation(&fence, Utc::now()).await.unwrap();
        RootActorRuntimeWrite {
            fence,
            created_at: root.created_at,
            conversation_generation: root.conversation_generation_observation(),
        }
    }

    fn publisher(&self) -> bamboo_domain::RootActorRuntimePublisher {
        let seen = self.seen.clone();
        Arc::new(move |saved| {
            seen.lock().unwrap().push(saved.clone());
        })
    }
    async fn save(&self, candidate: &mut Session, runtime_only: bool) -> io::Result<()> {
        self.a
            .save_child_actor_runtime(ChildActorRuntimeSave {
                owner: &self.owner,
                session: candidate,
                runtime_only,
                inherited: None,
                finalized_wait: None,
                input: None,
                publish: self.publisher(),
            })
            .await
    }
    async fn input(&self) -> (SessionMessageEnvelope, SessionInboxOwnedClaim) {
        let input = SessionMessageEnvelope::user_input(CHILD, "new typed Child input");
        self.raw
            .deliver_with_activation_intent(
                &input,
                SessionActivationPolicy::InterruptSpecificWait,
                None,
            )
            .await
            .unwrap();
        let claim = self
            .bound
            .claim_owned(
                CHILD,
                1,
                Some(&self.owner.fence.run_id),
                &SessionInboxLeaseRequest {
                    consumer: SessionInboxConsumerId::new(),
                    now: Utc::now(),
                    duration: LeaseDuration::seconds(5),
                },
            )
            .await
            .unwrap()
            .remove(0);
        (input, claim)
    }
    fn candidate(&self, claim: &SessionInboxOwnedClaim) -> Session {
        let mut session = self.base.clone();
        session.add_message(claim.claim.envelope.to_provider_message().unwrap());
        session
            .session_inbox_admission_mut()
            .record(claim.claim.envelope.id.clone(), claim.claim.generation);
        session
    }
    async fn checkpoint(&self, claim: &SessionInboxOwnedClaim) -> io::Result<()> {
        self.a
            .save_child_actor_runtime(ChildActorRuntimeSave {
                owner: &self.owner,
                session: &mut self.candidate(claim),
                runtime_only: false,
                inherited: None,
                finalized_wait: None,
                input: Some((self.bound.clone(), claim.clone())),
                publish: self.publisher(),
            })
            .await
    }
}

fn held(store: &SessionStoreV2, inbox: Option<&Path>) {
    let mut paths = vec![
        store.bamboo_home_dir.join(SESSION_LIFECYCLE_LOCK_FILE),
        store
            .bamboo_home_dir
            .join(RUNTIME_TASK_TRANSACTION_LOCK_FILE),
        store.session_write_lock_path(CHILD),
    ];
    if let Some(inbox) = inbox {
        paths.push(inbox.join("inbox/.session-inbox.lock"));
    }
    for path in paths {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let result = FileExt::try_lock_exclusive(&file);
        if result.is_ok() {
            FileExt::unlock(&file).unwrap();
        }
        assert_eq!(
            result.unwrap_err().raw_os_error(),
            fs2::lock_contended_error().raw_os_error(),
            "physical guard released: {}",
            path.display()
        );
    }
}

#[tokio::test]
async fn child_snapshot_reuse_retains_runtime_and_persists_new_transcript() {
    use bamboo_domain::{AgentRuntimeState, AgentStatusState};
    let f = Fixture::new().await;
    let mut child = f.base.clone();
    let mut state = AgentRuntimeState::new(&f.owner.fence.run_id);
    state.status = AgentStatusState::Running;
    child.agent_runtime_state = Some(state);
    child.set_last_run_status("running");
    f.save(&mut child, false).await.unwrap();
    let path = f.directory().join(RUNTIME_SIDECAR_FILE);
    let before = std::fs::read(&path).unwrap();
    let stable = child.updated_at;
    child.add_message(Message::assistant("more text", None));
    child.updated_at = stable;
    f.save(&mut child, false).await.unwrap();
    let saved = f.b.load_session(CHILD).await.unwrap().unwrap();
    assert_eq!(saved.messages.last().unwrap().content, "more text");
    assert_eq!(saved.last_run_status().as_deref(), Some("running"));
    child.set_last_run_status("completed");
    child.agent_runtime_state.as_mut().unwrap().status = AgentStatusState::Completed;
    f.save(&mut child, false).await.unwrap();
    assert_ne!(std::fs::read(&path).unwrap(), before);
    let saved = f.b.load_session(CHILD).await.unwrap().unwrap();
    assert_eq!(saved.last_run_status().as_deref(), Some("completed"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn running_child_tail_reopens_and_folds_back_on_finalization() {
    use bamboo_domain::{AgentRuntimeState, AgentStatusState};
    let f = Fixture::new().await;
    let mut child = f.base.clone();
    let mut state = AgentRuntimeState::new(&f.owner.fence.run_id);
    state.status = AgentStatusState::Running;
    child.agent_runtime_state = Some(state);
    child.set_last_run_status("running");
    let path = f.directory().join("session.json");
    for text in ["first short update", "second short update"] {
        child.add_message(Message::assistant(text, None));
        f.save(&mut child, false).await.unwrap();
        let raw: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert!(raw["messages"]["tail"]["rows"]
            .as_str()
            .unwrap()
            .contains(text));
        let reopened = f.b.load_session(CHILD).await.unwrap().unwrap();
        assert_eq!(reopened.messages.last().unwrap().content, text);
        assert_eq!(reopened.messages.len(), child.messages.len());
    }
    child.agent_runtime_state.as_mut().unwrap().status = AgentStatusState::Completed;
    child.set_last_run_status("completed");
    f.save(&mut child, false).await.unwrap();
    let raw: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert!(raw["messages"].get("tail").is_none());
    let reopened = f.b.load_session(CHILD).await.unwrap().unwrap();
    assert_eq!(
        reopened.messages.last().unwrap().content,
        "second short update"
    );
    assert_eq!(reopened.messages.len(), child.messages.len());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn child_full_and_runtime_publish_exact_canonical_snapshot_with_held_guards() {
    for runtime_only in [false, true] {
        let f = Fixture::new().await;
        let mut candidate = f.base.clone();
        candidate.conversation_summary = Some(bamboo_domain::ConversationSummary::new(
            "owned summary",
            1,
            1,
        ));
        if !runtime_only {
            candidate.add_message(Message::assistant("native answer", None));
        }
        let store = f.a.clone();
        let seen = f.seen.clone();
        f.a.save_child_actor_runtime(ChildActorRuntimeSave {
            owner: &f.owner,
            session: &mut candidate,
            runtime_only,
            inherited: None,
            finalized_wait: None,
            input: None,
            publish: Arc::new(move |saved| {
                held(&store, None);
                seen.lock().unwrap().push(saved.clone());
            }),
        })
        .await
        .unwrap();
        let durable = f.b.load_session(CHILD).await.unwrap().unwrap();
        let published = f.seen.lock().unwrap()[0].clone();
        assert_eq!(
            serde_json::to_value(&durable).unwrap(),
            serde_json::to_value(&published).unwrap()
        );
        assert_eq!(
            durable.conversation_summary.unwrap().content,
            "owned summary"
        );
        assert_eq!(
            durable.messages.len(),
            f.base.messages.len() + usize::from(!runtime_only)
        );
    }
}

#[tokio::test]
async fn child_default_and_root_writers_remain_unprivileged() {
    let f = Fixture::new().await;
    let mut changed = f.base.clone();
    changed.add_message(Message::assistant("unfenced", None));
    assert!(f.a.save_session(&changed).await.is_err());
    changed.conversation_summary = Some(bamboo_domain::ConversationSummary::new("unfenced", 1, 1));
    assert!(f.a.save_runtime_state(&changed).await.is_err());
    let root_owner = RootActorRuntimeWrite {
        fence: f.owner.fence.clone(),
        created_at: f.base.created_at,
        conversation_generation: f.base.conversation_generation_observation(),
    };
    assert!(f
        .a
        .save_root_actor_runtime(&root_owner, &changed, false, f.publisher())
        .await
        .is_err());
    assert!(f
        .a
        .publish_root_actor_runtime_event(&root_owner, Box::new(|check| check()))
        .await
        .is_err());
    let root_bound =
        f.a.bind_root_actor_inbox(&root_owner, f.raw.clone())
            .unwrap();
    assert!(root_bound
        .claim_owned(
            CHILD,
            1,
            Some("local-run-a"),
            &SessionInboxLeaseRequest {
                consumer: SessionInboxConsumerId::new(),
                now: Utc::now(),
                duration: LeaseDuration::seconds(1),
            }
        )
        .await
        .is_err());
    assert!(f.seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn child_capability_rejects_changed_birth_project_parent_root_and_depth() {
    let f = Fixture::new().await;
    let before = std::fs::read(f.directory().join("session.json")).unwrap();
    for change in 0..6 {
        let mut owner = f.owner.clone();
        match change {
            0 => owner.created_at += LeaseDuration::seconds(1),
            1 => owner.parent_created_at += LeaseDuration::seconds(1),
            2 => owner.parent_session_id = "unrelated-parent".into(),
            3 => owner.root_session_id = "unrelated-root".into(),
            4 => owner.spawn_depth += 1,
            _ => owner.project_id = Some("wrong-project".into()),
        }
        let mut candidate = f.base.clone();
        candidate.add_message(Message::assistant("rejected", None));
        assert!(f
            .a
            .save_child_actor_runtime(ChildActorRuntimeSave {
                owner: &owner,
                session: &mut candidate,
                runtime_only: false,
                inherited: None,
                finalized_wait: None,
                input: None,
                publish: f.publisher(),
            })
            .await
            .is_err());
    }
    assert_eq!(
        std::fs::read(f.directory().join("session.json")).unwrap(),
        before
    );
    assert!(f.seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn child_owner_rejects_reborn_canonical_parent_without_repair() {
    let f = Fixture::new().await;
    let reborn_at = Utc::now() + LeaseDuration::seconds(1);
    for name in ["session.json", RUNTIME_SIDECAR_FILE] {
        let path = f.a.sessions_dir.join(ROOT).join(name);
        let mut value: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        value["created_at"] = serde_json::to_value(reborn_at).unwrap();
        std::fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
    }
    let mut candidate = f.base.clone();
    candidate.add_message(Message::assistant("stale parent", None));
    assert!(f.save(&mut candidate, false).await.is_err());
    assert!(f
        .a
        .publish_child_actor_runtime_event(&f.owner, Box::new(|check| check()))
        .await
        .is_err());
    assert!(f.seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn child_finished_generation_cannot_write_publish_or_claim_after_successor() {
    let f = Fixture::new().await;
    let locked = crate::LockedSessionStore::new(f.a.clone());
    let bound_writer = locked
        .bind_child_actor_writer(f.owner.clone(), f.a.clone(), f.publisher())
        .unwrap();
    assert!(bound_writer.load_runtime_session(ROOT).await.is_err());
    f.a.finish_activation(&f.owner.fence, Utc::now(), ActorActivationFinish::Cancelled)
        .await
        .unwrap();
    let now = Utc::now();
    let successor =
        f.b.claim_activation(&ActorActivationClaim {
            actor_id: CHILD.into(),
            run_id: "local-run-b".into(),
            lease_owner: "tokio-owner-b".into(),
            lease_expires_at: now + LeaseDuration::minutes(1),
            inbox_generation: 0,
            placement_ref: None,
            now,
        })
        .await
        .unwrap();
    f.b.start_activation(&successor.fence(), Utc::now())
        .await
        .unwrap();
    assert!(bound_writer.load_runtime_session(CHILD).await.is_err());
    assert!(f
        .bound
        .claim_child_input(CHILD, "local-run-a", &SessionInboxConsumerId::new())
        .await
        .is_err());
    let mut candidate = f.base.clone();
    candidate.add_message(Message::assistant("obsolete", None));
    assert!(f.save(&mut candidate, false).await.is_err());
    assert!(f
        .a
        .publish_child_actor_runtime_event(&f.owner, Box::new(|check| check()))
        .await
        .is_err());
    assert!(f
        .bound
        .claim_owned(
            CHILD,
            1,
            Some("local-run-a"),
            &SessionInboxLeaseRequest {
                consumer: SessionInboxConsumerId::new(),
                now: Utc::now(),
                duration: LeaseDuration::seconds(1),
            }
        )
        .await
        .is_err());
    assert_eq!(
        f.b.inspect_actor(CHILD)
            .await
            .unwrap()
            .activation
            .unwrap()
            .fence(),
        successor.fence()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn child_owned_input_checkpoint_appends_cursor_acks_and_reads_back_once() {
    let f = Fixture::new().await;
    let (input, claim) = f.input().await;
    f.checkpoint(&claim).await.unwrap();
    assert!(f.raw.was_admitted(CHILD, &input.id).await.unwrap());
    assert!(!f
        .directory()
        .join("inbox/cur")
        .join(&claim.claim.claim_id)
        .exists());
    let durable = f.b.load_session(CHILD).await.unwrap().unwrap();
    assert_eq!(
        durable
            .messages
            .iter()
            .filter(|m| bamboo_domain::is_matching_session_message(m, &input))
            .count(),
        1
    );
    assert!(durable
        .session_inbox_admission()
        .unwrap()
        .contains(&input.id));
    assert_eq!(
        durable
            .session_inbox_admission()
            .unwrap()
            .last_admitted_sequence,
        claim.claim.generation
    );
    assert_eq!(
        serde_json::to_value(&f.seen.lock().unwrap()[0]).unwrap(),
        serde_json::to_value(&durable).unwrap()
    );
    let replay = f
        .raw
        .deliver_with_activation_intent(
            &input,
            SessionActivationPolicy::InterruptSpecificWait,
            None,
        )
        .await
        .unwrap();
    assert_eq!(replay.generation, claim.claim.generation);
    assert!(f.bound.release_owned(CHILD, &claim).await.is_err());
}

#[tokio::test]
async fn child_owned_input_stale_lease_and_wrong_run_never_ack() {
    let f = Fixture::new().await;
    let (input, old) = f.input().await;
    assert!(f
        .bound
        .claim_owned(
            CHILD,
            1,
            Some("wrong-run"),
            &SessionInboxLeaseRequest {
                consumer: SessionInboxConsumerId::new(),
                now: Utc::now(),
                duration: LeaseDuration::seconds(1),
            }
        )
        .await
        .is_err());
    let current = f
        .bound
        .renew_owned(
            CHILD,
            &old,
            &SessionInboxLeaseRequest {
                consumer: old.lease.consumer.clone(),
                now: Utc::now(),
                duration: LeaseDuration::seconds(6),
            },
        )
        .await
        .unwrap();
    assert!(f.checkpoint(&old).await.is_err());
    assert!(f.bound.ack_owned(CHILD, &old, Utc::now()).await.is_err());
    assert!(!f.raw.was_admitted(CHILD, &input.id).await.unwrap());
    f.checkpoint(&current).await.unwrap();
    assert!(f.raw.was_admitted(CHILD, &input.id).await.unwrap());
}

#[tokio::test]
async fn bound_locked_child_persistence_consumes_owned_inbox_through_runtime_hook() {
    let f = Fixture::new().await;
    let locked = crate::LockedSessionStore::new(f.a.clone());
    let bound = locked
        .bind_child_actor_writer(f.owner.clone(), f.a.clone(), f.publisher())
        .unwrap();
    let input = SessionMessageEnvelope::user_input(CHILD, "runtime boundary input");
    f.raw
        .deliver_with_activation_intent(
            &input,
            SessionActivationPolicy::InterruptSpecificWait,
            None,
        )
        .await
        .unwrap();
    let mut session = f.base.clone();
    let admission = bound
        .admit_root_inbox(&mut session, f.raw.clone(), Some("local-run-a"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(admission.merged, 1);
    assert!(
        admission.admission_error.is_none(),
        "{:?}",
        admission.admission_error
    );
    assert!(f.raw.was_admitted(CHILD, &input.id).await.unwrap());
    session.add_message(Message::assistant("runtime answer", None));
    bound
        .checkpoint_runtime_session(&mut session)
        .await
        .unwrap();
    let durable = f.b.load_session(CHILD).await.unwrap().unwrap();
    assert_eq!(durable.messages.last().unwrap().content, "runtime answer");
    let next = bound
        .admit_root_inbox(&mut session, f.raw.clone(), Some("local-run-a"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.merged, 0);
}

#[tokio::test]
async fn native_child_claim_requires_its_bound_run_and_respects_activation_expiry() {
    let f = Fixture::with_duration(LeaseDuration::seconds(4)).await;
    let expiry =
        f.a.inspect_actor(CHILD)
            .await
            .unwrap()
            .activation
            .unwrap()
            .lease_expires_at;
    let input = SessionMessageEnvelope::user_input(CHILD, "bounded claim");
    f.raw
        .deliver_with_activation_intent(
            &input,
            SessionActivationPolicy::InterruptSpecificWait,
            None,
        )
        .await
        .unwrap();
    let consumer = SessionInboxConsumerId::new();
    assert!(f
        .raw
        .claim_child_input(CHILD, "local-run-a", &consumer)
        .await
        .is_err());
    assert!(f
        .bound
        .claim_child_input(ROOT, "local-run-a", &consumer)
        .await
        .is_err());
    assert!(f
        .bound
        .claim_child_input(CHILD, "wrong-run", &consumer)
        .await
        .is_err());
    assert!(f
        .bound
        .claim_root_input(CHILD, "local-run-a", None, &consumer)
        .await
        .is_err());
    let claim = f
        .bound
        .claim_child_input(CHILD, "local-run-a", &consumer)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claim.claim.envelope, input);
    assert_eq!(claim.lease.consumer, consumer);
    assert_eq!(claim.lease.expires_at, expiry);
    assert!(!f.raw.was_admitted(CHILD, &input.id).await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn child_input_lease_starts_after_waiting_for_inbox_guards() {
    async fn check(queued: bool) {
        let f = Fixture::new().await;
        let bound = crate::LockedSessionStore::new(f.a.clone())
            .bind_child_actor_writer(f.owner.clone(), f.a.clone(), f.publisher())
            .unwrap();
        let input = SessionMessageEnvelope::user_input(CHILD, "follow-up");
        if queued {
            f.raw
                .deliver_with_activation_intent(
                    &input,
                    SessionActivationPolicy::InterruptSpecificWait,
                    None,
                )
                .await
                .unwrap();
        }
        let delayed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let once = delayed.clone();
        let inbox = f
            .raw
            .with_owned_filesystem_hook_for_test(Arc::new(move |event, _| {
                // Stall only the first acquisition past the ordinary five-second
                // lease. The live Child still owns its full activation.
                if event == "acquire" && !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(5100));
                }
                Ok(())
            }));
        let mut session = f.base.clone();
        let admission = bound
            .admit_root_inbox(&mut session, Arc::new(inbox), Some("local-run-a"))
            .await
            .unwrap()
            .unwrap();
        assert!(delayed.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(admission.admission_error, None, "queued={queued}");
        assert_eq!(admission.merged, usize::from(queued));
        assert_eq!(f.raw.was_admitted(CHILD, &input.id).await.unwrap(), queued);
        let durable = f.b.load_session(CHILD).await.unwrap().unwrap();
        assert_eq!(
            durable
                .messages
                .iter()
                .filter(|m| bamboo_domain::is_matching_session_message(m, &input))
                .count(),
            usize::from(queued)
        );
        let next = bound
            .admit_root_inbox(&mut session, f.raw.clone(), Some("local-run-a"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(next.admission_error, None);
        assert_eq!(next.merged, 0);
    }
    tokio::join!(check(false), check(true));
}

fn nested_outcome(child_id: &str, text: String) -> SessionMessageEnvelope {
    SessionMessageEnvelope {
        id: SessionMessageId::new(),
        source: SessionMessageSource::Runtime {
            subsystem: "child_completion_coordinator".into(),
        },
        target_session_id: CHILD.into(),
        kind: SessionMessageKind::ChildOutcome,
        body: SessionMessageBody::ChildOutcome(SessionChildOutcome {
            child_session_id: child_id.into(),
            status: "completed".into(),
            result: Some(text.clone()),
            error: None,
            provider_message: Some(SessionProviderMessage {
                content: SessionMessageContent::text(text),
                metadata: Default::default(),
                never_compress: false,
            }),
        }),
        created_at: Utc::now(),
        thread_id: None,
        in_reply_to: None,
        attempt: None,
        correlation_id: Some(format!("child_completion:{child_id}")),
    }
}

#[tokio::test]
async fn native_child_defers_fresh_nested_outcomes_at_the_provider_boundary() {
    let f = Fixture::new().await;
    let bound = crate::LockedSessionStore::new(f.a.clone())
        .bind_child_actor_writer(f.owner.clone(), f.a.clone(), f.publisher())
        .unwrap();
    let limit = 8 * 1024;
    let raw = Arc::new(crate::FileSessionInbox::new(
        f.a.clone(),
        SessionInboxLimits {
            max_payload_bytes: limit,
            ..SessionInboxLimits::default()
        },
    ));
    let replay = nested_outcome("exact-replay", "r".repeat(1500));
    let first = nested_outcome("first-nested", "a".repeat(1500));
    let input = SessionMessageEnvelope::user_input(CHILD, "ordinary direction ".repeat(150));
    let second = nested_outcome("second-nested", "b".repeat(1500));
    let deferred = nested_outcome("deferred-nested", "c".repeat(1500));
    let tail = nested_outcome("later-nested", "small result".into());
    let size = |envelope: &SessionMessageEnvelope| serde_json::to_vec(envelope).unwrap().len();
    let admitted_bytes = size(&first) + size(&second);
    assert!(admitted_bytes + size(&tail) <= limit);
    for envelope in [&replay, &input, &deferred] {
        assert!(admitted_bytes + size(envelope) > limit);
    }
    let delivered = [&replay, &first, &input, &second, &deferred, &tail];
    let mut receipts = Vec::new();
    for envelope in delivered {
        let policy = if envelope.kind == SessionMessageKind::ChildOutcome {
            SessionActivationPolicy::RespectSpecificWait
        } else {
            SessionActivationPolicy::InterruptSpecificWait
        };
        let receipt = raw
            .deliver_with_activation_intent(envelope, policy, None)
            .await
            .unwrap();
        receipts.push(receipt);
    }

    // Model the durable state left by a checkpoint interrupted before ACK.
    let mut session = f.base.clone();
    session.add_message(replay.to_provider_message().unwrap());
    session
        .session_inbox_admission_mut()
        .record(replay.id.clone(), receipts[0].generation);
    f.save(&mut session, false).await.unwrap();
    assert!(!raw.was_admitted(CHILD, &replay.id).await.unwrap());

    let ids = |admission: bamboo_domain::RootInboxAdmission| {
        assert!(admission.admission_error.is_none(), "{admission:?}");
        assert_eq!(admission.merged, admission.committed_messages.len());
        admission
            .committed_messages
            .into_iter()
            .map(|message| message.id)
            .collect::<Vec<_>>()
    };
    let initial = bound
        .admit_root_inbox(&mut session, raw.clone(), Some(&f.owner.fence.run_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ids(initial),
        [&first, &input, &second].map(|envelope| envelope.id.to_string())
    );
    assert!(raw.was_admitted(CHILD, &replay.id).await.unwrap());
    let snapshot = f.b.load_session(CHILD).await.unwrap().unwrap();
    assert_eq!(
        snapshot
            .session_inbox_admission()
            .unwrap()
            .last_admitted_sequence,
        receipts[3].generation
    );
    for envelope in [&deferred, &tail] {
        assert!(!raw.was_admitted(CHILD, &envelope.id).await.unwrap());
        assert!(snapshot
            .messages
            .iter()
            .all(|m| m.id != envelope.id.as_str()));
    }
    let leases = raw
        .inspect_owned_leases(CHILD, 8, Utc::now())
        .await
        .unwrap();
    assert_eq!(leases.len(), 1);
    assert_eq!(leases[0].generation, receipts[4].generation);
    assert!(leases[0].expired);
    assert_eq!(leases[0].failure_count, 0);
    assert!(leases[0].retry_after.is_none());

    let subsequent = bound
        .admit_root_inbox(&mut session, raw.clone(), Some(&f.owner.fence.run_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ids(subsequent),
        [&deferred, &tail].map(|envelope| envelope.id.to_string())
    );
    let snapshot = f.b.load_session(CHILD).await.unwrap().unwrap();
    for envelope in delivered {
        assert!(raw.was_admitted(CHILD, &envelope.id).await.unwrap());
        let mut matching = snapshot
            .messages
            .iter()
            .filter(|m| m.id == envelope.id.as_str());
        assert!(bamboo_domain::is_matching_session_message(
            matching.next().unwrap(),
            envelope
        ));
        assert!(matching.next().is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aborted_child_input_publisher_keeps_started_job_and_inbox_physically_locked() {
    let f = Fixture::new().await;
    let (input, claim) = f.input().await;
    let recovery_claim = claim.clone();
    let hook = DefaultWriteHook::install(
        &f.a,
        "session.json",
        DurableWritePhase::BeforeReplace,
        false,
    );
    let _release = Release(hook.clone());
    let task = {
        let store = f.a.clone();
        let owner = f.owner.clone();
        let mut candidate = f.candidate(&claim);
        let inbox = f.bound.clone();
        tokio::spawn(async move {
            store
                .save_child_actor_runtime(ChildActorRuntimeSave {
                    owner: &owner,
                    session: &mut candidate,
                    runtime_only: false,
                    inherited: None,
                    finalized_wait: None,
                    input: Some((inbox, claim)),
                    publish: Arc::new(|_| {}),
                })
                .await
        })
    };
    hook.wait();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    held(&f.a, Some(&f.directory()));
    assert!(!f.raw.was_admitted(CHILD, &input.id).await.unwrap());
    hook.release();
    tokio::time::timeout(WAIT, async {
        loop {
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(f.a.session_write_lock_path(CHILD))
                .unwrap();
            if FileExt::try_lock_exclusive(&file).is_ok() {
                FileExt::unlock(&file).unwrap();
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        !f.raw.was_admitted(CHILD, &input.id).await.unwrap(),
        "aborted waiter cannot skip ACK protocol"
    );
    let durable = f.b.load_session(CHILD).await.unwrap().unwrap();
    assert_eq!(
        durable
            .messages
            .iter()
            .filter(|m| bamboo_domain::is_matching_session_message(m, &input))
            .count(),
        1
    );
    f.checkpoint(&recovery_claim).await.unwrap();
    assert!(f.raw.was_admitted(CHILD, &input.id).await.unwrap());
    let recovered = f.b.load_session(CHILD).await.unwrap().unwrap();
    assert_eq!(
        recovered
            .messages
            .iter()
            .filter(|m| bamboo_domain::is_matching_session_message(m, &input))
            .count(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_child_owner_is_rechecked_at_actual_filesystem_replace() {
    let f = Fixture::with_duration(LeaseDuration::seconds(2)).await;
    let before_main = std::fs::read(f.directory().join("session.json")).unwrap();
    let before_runtime = std::fs::read(f.directory().join(RUNTIME_SIDECAR_FILE)).unwrap();
    let deadline =
        f.a.inspect_actor(CHILD)
            .await
            .unwrap()
            .activation
            .unwrap()
            .lease_expires_at;
    let hook = DefaultWriteHook::install(
        &f.a,
        RUNTIME_SIDECAR_FILE,
        DurableWritePhase::BeforeReplace,
        false,
    );
    let _release = Release(hook.clone());
    let task = {
        let store = f.a.clone();
        let owner = f.owner.clone();
        let mut candidate = f.base.clone();
        candidate.add_message(Message::assistant("expired response", None));
        let publish = f.publisher();
        tokio::spawn(async move {
            store
                .save_child_actor_runtime(ChildActorRuntimeSave {
                    owner: &owner,
                    session: &mut candidate,
                    runtime_only: false,
                    inherited: None,
                    finalized_wait: None,
                    input: None,
                    publish,
                })
                .await
        })
    };
    hook.wait();
    held(&f.a, None);
    tokio::time::timeout(WAIT, async {
        while Utc::now() <= deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    hook.release();
    assert!(task.await.unwrap().is_err());
    assert_eq!(
        std::fs::read(f.directory().join("session.json")).unwrap(),
        before_main
    );
    assert_eq!(
        std::fs::read(f.directory().join(RUNTIME_SIDECAR_FILE)).unwrap(),
        before_runtime
    );
    assert!(f.seen.lock().unwrap().is_empty());
}

fn native_question(f: &Fixture) -> Session {
    use bamboo_domain::{AgentRuntimeState, FunctionCall, PendingQuestionSource, ToolCall};
    let mut child = f.base.clone();
    child.agent_runtime_state = Some(AgentRuntimeState::new(&f.owner.fence.run_id));
    child.set_last_run_status("running");
    child.add_message(Message::assistant(
        "",
        Some(vec![ToolCall {
            id: "native-question-call".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "AskUserQuestion".into(),
                arguments: "{}".into(),
            },
        }]),
    ));
    child.add_message(Message::tool_result_with_status(
        "native-question-call",
        "Clarification needed: Which option?",
        true,
    ));
    child.set_pending_question_with_source(
        "native-question-call".into(),
        "AskUserQuestion".into(),
        "Which option?".into(),
        vec!["A".into(), "B".into()],
        false,
        PendingQuestionSource::AgenticClarification,
    );
    child.metadata.insert(
        "runtime.suspend_reason".into(),
        "awaiting_clarification".into(),
    );
    child
}

#[tokio::test]
async fn native_child_question_full_checkpoint_normalizes_and_replays_exact_request() {
    use bamboo_domain::{ParentQuestion, PendingQuestionSource, PARENT_QUESTION_REQUEST_KEY};
    let f = Fixture::new().await;
    let parent = f.a.load_session(ROOT).await.unwrap().unwrap();
    let mut candidate = native_question(&f);
    let mut stale_agentic = candidate.clone();
    f.save(&mut candidate, false).await.unwrap();
    let canonical = f.b.load_session(CHILD).await.unwrap().unwrap();
    assert_eq!(
        candidate.pending_question.as_ref().unwrap().source,
        PendingQuestionSource::DirectParent
    );
    let request = ParentQuestion::for_pending(&parent, &canonical).unwrap();
    assert_eq!(request.parent.created_at, f.owner.parent_created_at);
    assert_eq!(request.child.created_at, f.owner.created_at);
    assert_eq!(
        request.tool_result_message_id,
        candidate.messages.last().unwrap().id
    );
    assert_eq!(
        candidate.metadata[PARENT_QUESTION_REQUEST_KEY],
        canonical.metadata[PARENT_QUESTION_REQUEST_KEY]
    );
    assert_eq!(
        ParentQuestion::for_pending(&parent, &candidate),
        Some(request.clone())
    );
    assert_eq!(
        ParentQuestion::for_pending(&parent, f.seen.lock().unwrap().last().unwrap()),
        Some(request.clone())
    );
    f.save(&mut stale_agentic, false).await.unwrap();
    assert_eq!(
        ParentQuestion::for_pending(&parent, &stale_agentic),
        Some(request.clone())
    );
    f.save(&mut candidate, true).await.unwrap();
    let replay = f.b.load_session(CHILD).await.unwrap().unwrap();
    assert_eq!(ParentQuestion::for_pending(&parent, &replay), Some(request));
    assert!(!replay
        .metadata
        .contains_key("runtime.actor_parent_question_handoff"));
}

#[tokio::test]
async fn native_child_question_rejects_wrong_run_and_invalid_paired_occurrences() {
    use bamboo_domain::PARENT_QUESTION_REQUEST_KEY;
    for case in [
        "run",
        "no_run",
        "no_call",
        "result_text",
        "failed_result",
        "duplicate_result",
    ] {
        let f = Fixture::new().await;
        let mut candidate = native_question(&f);
        match case {
            "run" => candidate.agent_runtime_state.as_mut().unwrap().run_id = "other-run".into(),
            "no_run" => candidate.agent_runtime_state = None,
            "no_call" => {
                candidate.messages.remove(1);
            }
            "result_text" => {
                candidate.messages.last_mut().unwrap().content = "unpaired text".into()
            }
            "failed_result" => candidate.messages.last_mut().unwrap().tool_success = Some(false),
            "duplicate_result" => candidate
                .messages
                .push(candidate.messages.last().unwrap().clone()),
            _ => unreachable!(),
        }
        let before = std::fs::read(f.directory().join("session.json")).unwrap();
        let before_runtime = std::fs::read(f.directory().join(RUNTIME_SIDECAR_FILE)).unwrap();
        assert!(f.save(&mut candidate, false).await.is_err(), "{case}");
        assert_eq!(
            std::fs::read(f.directory().join("session.json")).unwrap(),
            before,
            "{case}"
        );
        assert_eq!(
            std::fs::read(f.directory().join(RUNTIME_SIDECAR_FILE)).unwrap(),
            before_runtime,
            "{case}"
        );
        assert!(!candidate.metadata.contains_key(PARENT_QUESTION_REQUEST_KEY));
        assert!(f.seen.lock().unwrap().is_empty(), "{case}");
    }
}

#[tokio::test]
async fn native_child_question_runtime_only_requires_canonical_paired_history() {
    use bamboo_domain::{ParentQuestion, PARENT_QUESTION_REQUEST_KEY};
    let f = Fixture::new().await;
    let mut candidate = native_question(&f);
    assert!(f.save(&mut candidate, true).await.is_err());
    let unchanged = f.b.load_session(CHILD).await.unwrap().unwrap();
    assert!(unchanged.pending_question.is_none());
    assert!(!unchanged.metadata.contains_key(PARENT_QUESTION_REQUEST_KEY));

    // A data collector may already have checkpointed the exact call/result
    // before the suspension checkpoint. Only then may a runtime save issue it.
    let mut history = candidate.clone();
    history.pending_question = None;
    history.metadata.remove("runtime.suspend_reason");
    f.save(&mut history, false).await.unwrap();
    let main_before = std::fs::read(f.directory().join("session.json")).unwrap();
    f.save(&mut candidate, true).await.unwrap();
    assert_eq!(
        std::fs::read(f.directory().join("session.json")).unwrap(),
        main_before
    );
    let parent = f.a.load_session(ROOT).await.unwrap().unwrap();
    let canonical = f.b.load_session(CHILD).await.unwrap().unwrap();
    assert_eq!(
        ParentQuestion::for_pending(&parent, &candidate),
        ParentQuestion::for_pending(&parent, &canonical)
    );
    assert!(ParentQuestion::for_pending(&parent, &canonical).is_some());
}

#[tokio::test]
async fn native_child_question_default_writers_never_issue_parent_requests() {
    use bamboo_domain::{PendingQuestionSource, PARENT_QUESTION_REQUEST_KEY};
    let f = Fixture::new().await;
    let mut cold_child = native_question(&f);
    cold_child.id = "unbound-clarification".into();
    f.a.save_session(&cold_child).await.unwrap();
    let saved = f.a.load_session(&cold_child.id).await.unwrap().unwrap();
    assert_eq!(
        saved.pending_question.unwrap().source,
        PendingQuestionSource::AgenticClarification
    );
    assert!(!saved.metadata.contains_key(PARENT_QUESTION_REQUEST_KEY));

    let mut root = Session::new("unbound-clarification-root", "model");
    root.messages = cold_child.messages;
    root.pending_question = cold_child.pending_question;
    root.metadata = cold_child.metadata;
    f.a.save_session(&root).await.unwrap();
    let saved = f.a.load_session(&root.id).await.unwrap().unwrap();
    assert_eq!(
        saved.pending_question.unwrap().source,
        PendingQuestionSource::AgenticClarification
    );
    assert!(!saved.metadata.contains_key(PARENT_QUESTION_REQUEST_KEY));
}

#[tokio::test]
async fn parent_answer_preserves_a_committed_child_title() {
    let f = Fixture::new().await;
    let mut candidate = native_question(&f);
    f.save(&mut candidate, false).await.unwrap();
    let mut parent = f.a.load_session(ROOT).await.unwrap().unwrap();
    let request = bamboo_domain::ParentQuestion::for_pending(&parent, &candidate).unwrap();
    parent.add_message(request.envelope().to_provider_message().unwrap());
    f.b.save_session(&parent).await.unwrap();

    f.b.inspect_actor(CHILD).await.unwrap();
    let mut renamed = f.b.load_session(CHILD).await.unwrap().unwrap();
    renamed.title = "Renamed while waiting for the parent".into();
    renamed.title_version += 1;
    renamed.metadata_version += 1;
    renamed.updated_at = Utc::now();
    f.b.save_manual_title(&renamed).await.unwrap();
    let (answered, newly_answered) =
        f.b.answer_parent_question(&request, "A", |_| {})
            .await
            .unwrap()
            .unwrap();
    assert!(newly_answered);
    assert_eq!(answered.title, renamed.title);
    assert_eq!(answered.messages.last().unwrap().content, "A");
    let committed = f.a.load_session(CHILD).await.unwrap().unwrap();
    assert_eq!(committed.title, renamed.title);
    assert_eq!(committed.messages.last().unwrap().content, "A");
}

#[tokio::test]
async fn native_child_question_fast_parent_answer_wins_over_stale_final_checkpoint() {
    use bamboo_domain::{ParentQuestion, ParentQuestionResolution, PARENT_QUESTION_RESOLUTION_KEY};
    let f = Fixture::new().await;
    let mut candidate = native_question(&f);
    let mut stale_agentic = candidate.clone();
    f.save(&mut candidate, false).await.unwrap();
    let mut parent = f.a.load_session(ROOT).await.unwrap().unwrap();
    let request = ParentQuestion::for_pending(&parent, &candidate).unwrap();
    parent.add_message(request.envelope().to_provider_message().unwrap());
    f.b.save_session(&parent).await.unwrap();
    let (answered, newly_answered) =
        f.b.answer_parent_question(&request, "A", |_| {})
            .await
            .unwrap()
            .expect("canonical parent answer must support an activated native Child");
    assert!(newly_answered);
    let resolution = ParentQuestionResolution::from_child(&parent, &answered, &request.id).unwrap();
    assert!(
        !f.b.answer_parent_question(&request, "A", |_| {})
            .await
            .unwrap()
            .unwrap()
            .1
    );
    f.save(&mut stale_agentic, false).await.unwrap();
    assert_eq!(stale_agentic.messages.last().unwrap().content, "A");
    assert_eq!(
        stale_agentic.metadata[PARENT_QUESTION_RESOLUTION_KEY],
        answered.metadata[PARENT_QUESTION_RESOLUTION_KEY]
    );
    assert_eq!(
        ParentQuestionResolution::from_child(&parent, &stale_agentic, &request.id),
        Some(resolution.clone())
    );
    f.save(&mut candidate, true).await.unwrap();
    let final_child = f.b.load_session(CHILD).await.unwrap().unwrap();
    assert_eq!(final_child.messages.last().unwrap().content, "A");
    assert_eq!(
        ParentQuestionResolution::from_child(&parent, &final_child, &request.id),
        Some(resolution)
    );
    // A different ask cannot silently reuse the old request's authority or
    // deadline. Request rollover remains outside the existing protocol.
    let mut later = native_question(&f);
    later.pending_question.as_mut().unwrap().tool_call_id = "later-question-call".into();
    later.messages[1].tool_calls.as_mut().unwrap()[0].id = "later-question-call".into();
    later.messages.last_mut().unwrap().tool_call_id = Some("later-question-call".into());
    let before = std::fs::read(f.directory().join("session.json")).unwrap();
    let before_runtime = std::fs::read(f.directory().join(RUNTIME_SIDECAR_FILE)).unwrap();
    assert!(f.save(&mut later, false).await.is_err());
    assert_eq!(
        std::fs::read(f.directory().join("session.json")).unwrap(),
        before
    );
    assert_eq!(
        std::fs::read(f.directory().join(RUNTIME_SIDECAR_FILE)).unwrap(),
        before_runtime
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_child_question_expired_owner_cannot_publish_issued_request() {
    use bamboo_domain::PARENT_QUESTION_REQUEST_KEY;
    let f = Fixture::with_duration(LeaseDuration::seconds(2)).await;
    let mut candidate = native_question(&f);
    let before = std::fs::read(f.directory().join("session.json")).unwrap();
    let before_runtime = std::fs::read(f.directory().join(RUNTIME_SIDECAR_FILE)).unwrap();
    let deadline =
        f.a.inspect_actor(CHILD)
            .await
            .unwrap()
            .activation
            .unwrap()
            .lease_expires_at;
    let hook = DefaultWriteHook::install(
        &f.a,
        RUNTIME_SIDECAR_FILE,
        DurableWritePhase::BeforeReplace,
        false,
    );
    let _release = Release(hook.clone());
    let store = f.a.clone();
    let owner = f.owner.clone();
    let publish = f.publisher();
    let job = tokio::spawn(async move {
        store
            .save_child_actor_runtime(ChildActorRuntimeSave {
                owner: &owner,
                session: &mut candidate,
                runtime_only: false,
                inherited: None,
                finalized_wait: None,
                input: None,
                publish,
            })
            .await
    });
    hook.wait();
    held(&f.a, None);
    while Utc::now() <= deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    hook.release();
    assert!(tokio::time::timeout(WAIT, job)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    assert_eq!(
        std::fs::read(f.directory().join("session.json")).unwrap(),
        before
    );
    assert_eq!(
        std::fs::read(f.directory().join(RUNTIME_SIDECAR_FILE)).unwrap(),
        before_runtime
    );
    assert!(f.seen.lock().unwrap().is_empty());
    let saved = f.b.load_session(CHILD).await.unwrap().unwrap();
    assert!(!saved.metadata.contains_key(PARENT_QUESTION_REQUEST_KEY));
}

struct PausedChildReadStorage {
    inner: Arc<SessionStoreV2>,
    reached: tokio::sync::Barrier,
    release: tokio::sync::Barrier,
    pause_after_read: bool,
}
#[async_trait::async_trait]
impl Storage for PausedChildReadStorage {
    fn supports_child_actor_runtime_write(&self) -> bool {
        true
    }
    async fn save_child_actor_runtime(&self, request: ChildActorRuntimeSave<'_>) -> io::Result<()> {
        self.inner.save_child_actor_runtime(request).await
    }
    async fn publish_child_actor_runtime_event(
        &self,
        owner: &ChildActorRuntimeWrite,
        publish: bamboo_domain::RootActorRuntimeEventPublisher,
    ) -> io::Result<()> {
        self.inner
            .publish_child_actor_runtime_event(owner, publish)
            .await
    }
    async fn save_session(&self, session: &Session) -> io::Result<()> {
        self.inner.save_session(session).await
    }
    async fn delete_session(&self, id: &str) -> io::Result<bool> {
        self.inner.delete_session(id).await
    }
    async fn load_session(&self, id: &str) -> io::Result<Option<Session>> {
        self.paused_load(id, false).await
    }
    async fn load_runtime_control_plane(&self, id: &str) -> io::Result<Option<Session>> {
        self.paused_load(id, true).await
    }
}
impl PausedChildReadStorage {
    async fn paused_load(&self, id: &str, control_plane: bool) -> io::Result<Option<Session>> {
        if !self.pause_after_read {
            self.reached.wait().await;
            self.release.wait().await;
        }
        let loaded = if control_plane {
            self.inner.load_runtime_control_plane(id).await?
        } else {
            self.inner.load_session(id).await?
        };
        if self.pause_after_read {
            self.reached.wait().await;
            self.release.wait().await;
        }
        Ok(loaded)
    }
}

#[derive(Clone, Copy)]
enum ReadSnapshot {
    Full,
    Control,
    Admission,
}

async fn paused_bound_read(
    f: &Fixture,
    pause_after_read: bool,
    kind: ReadSnapshot,
) -> (
    Arc<PausedChildReadStorage>,
    tokio::task::JoinHandle<io::Result<Option<Session>>>,
) {
    let paused = Arc::new(PausedChildReadStorage {
        inner: f.a.clone(),
        reached: tokio::sync::Barrier::new(2),
        release: tokio::sync::Barrier::new(2),
        pause_after_read,
    });
    let bound = crate::LockedSessionStore::new(paused.clone())
        .bind_child_actor_writer(f.owner.clone(), f.a.clone(), f.publisher())
        .unwrap();
    let read = tokio::spawn(async move {
        match kind {
            ReadSnapshot::Full => bound.load_runtime_session(CHILD).await,
            ReadSnapshot::Control => bound.load_runtime_control_plane(CHILD).await,
            ReadSnapshot::Admission => bound.load_runtime_admission_snapshot(CHILD).await,
        }
    });
    tokio::time::timeout(WAIT, paused.reached.wait())
        .await
        .unwrap();
    (paused, read)
}

#[tokio::test]
async fn child_bound_read_rejects_takeover_during_snapshot_materialization() {
    for (pause_after_read, kind) in [
        (false, ReadSnapshot::Full),
        (true, ReadSnapshot::Full),
        (false, ReadSnapshot::Control),
        (true, ReadSnapshot::Control),
        (false, ReadSnapshot::Admission),
        (true, ReadSnapshot::Admission),
    ] {
        let f = Fixture::new().await;
        let (paused, read) = paused_bound_read(&f, pause_after_read, kind).await;
        f.b.finish_activation(&f.owner.fence, Utc::now(), ActorActivationFinish::Cancelled)
            .await
            .unwrap();
        let now = Utc::now();
        let successor =
            f.b.claim_activation(&ActorActivationClaim {
                actor_id: CHILD.into(),
                run_id: "read-successor-run".into(),
                lease_owner: "read-successor-owner".into(),
                lease_expires_at: now + LeaseDuration::minutes(1),
                inbox_generation: 0,
                placement_ref: None,
                now,
            })
            .await
            .unwrap();
        f.b.start_activation(&successor.fence(), Utc::now())
            .await
            .unwrap();
        paused.release.wait().await;
        let error = tokio::time::timeout(WAIT, read)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(error
            .get_ref()
            .is_some_and(|cause| cause.is::<bamboo_domain::SessionAuthorityConflict>()));
        assert_eq!(
            f.b.inspect_actor(CHILD)
                .await
                .unwrap()
                .activation
                .unwrap()
                .fence(),
            successor.fence()
        );
        assert!(f.seen.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn child_bound_read_rejects_delete_rebirth_during_snapshot_materialization() {
    for (pause_after_read, kind) in [
        (false, ReadSnapshot::Full),
        (true, ReadSnapshot::Full),
        (false, ReadSnapshot::Control),
        (true, ReadSnapshot::Control),
        (false, ReadSnapshot::Admission),
        (true, ReadSnapshot::Admission),
    ] {
        let f = Fixture::new().await;
        let (paused, read) = paused_bound_read(&f, pause_after_read, kind).await;
        assert!(f.b.delete_session(CHILD).await.unwrap());
        let parent = f.b.load_session(ROOT).await.unwrap().unwrap();
        let mut reborn = Session::new_child_of(CHILD, &parent, "new-model", "new Child birth");
        assert_ne!(reborn.created_at, f.owner.created_at);
        reborn.add_message(Message::user("successor-private transcript"));
        f.b.save_session(&reborn).await.unwrap();
        paused.release.wait().await;
        let error = tokio::time::timeout(WAIT, read)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(error
            .get_ref()
            .is_some_and(|cause| cause.is::<bamboo_domain::SessionAuthorityConflict>()));
        let canonical = f.b.load_session(CHILD).await.unwrap().unwrap();
        assert_eq!(canonical.created_at, reborn.created_at);
        assert_eq!(
            canonical.messages.last().unwrap().content,
            "successor-private transcript"
        );
        assert!(
            !f.directory()
                .join("actor-authority.initialized.json")
                .exists(),
            "rejected read must not initialize new Actor authority"
        );
        assert!(f.seen.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn child_bound_control_plane_read_allows_only_own_child_and_shared_task_root() {
    let f = Fixture::new().await;
    let bound = crate::LockedSessionStore::new(f.a.clone())
        .bind_child_actor_writer(f.owner.clone(), f.a.clone(), f.publisher())
        .unwrap();
    let child = bound
        .load_runtime_control_plane(CHILD)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child.created_at, f.owner.created_at);
    assert!(child.messages.is_empty());
    let root = bound
        .load_runtime_control_plane(ROOT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(root.created_at, f.owner.parent_created_at);
    assert!(root.messages.is_empty());
    assert!(bound
        .load_runtime_control_plane("unrelated-session")
        .await
        .is_err());
    // Snapshot reads never inherit the Task-only Root exception.
    assert!(bound.load_runtime_session(ROOT).await.is_err());
    assert!(bound.load_runtime_admission_snapshot(ROOT).await.is_err());
    let admitted = bound
        .load_runtime_admission_snapshot(CHILD)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(admitted.created_at, f.owner.created_at);
    assert_eq!(
        serde_json::to_value(&admitted.messages).unwrap(),
        serde_json::to_value(&f.base.messages).unwrap()
    );
    f.b.finish_activation(&f.owner.fence, Utc::now(), ActorActivationFinish::Cancelled)
        .await
        .unwrap();
    assert!(bound.load_runtime_control_plane(CHILD).await.is_err());
    assert!(bound.load_runtime_control_plane(ROOT).await.is_err());
    assert!(bound.load_runtime_admission_snapshot(CHILD).await.is_err());
}

#[tokio::test]
async fn token_rechecks_live_sidecar_and_does_not_project_durable_reads() {
    let f = Fixture::new().await;
    let check = || {
        f.a.publish_child_actor_token(&f.owner, Box::new(|validate| validate()))
    };
    check().await.unwrap();
    let path = f.directory().join(RUNTIME_SIDECAR_FILE);
    let original = std::fs::read(&path).unwrap();
    let mut changed: Session = serde_json::from_slice(&original).unwrap();
    changed.parent_session_id = Some("different".into());
    std::fs::write(&path, serde_json::to_vec(&changed).unwrap()).unwrap();
    assert!(check().await.is_err());
    std::fs::write(&path, original).unwrap();
    check().await.unwrap();
    let proof =
        child_actor_runtime::ChildActorWriteProof::new(f.a.sessions_dir.clone(), f.owner.clone())
            .unwrap();
    assert_eq!(
        proof.validate().unwrap().messages[0].content,
        "original Child assignment"
    );
    let marker = f.directory().join("actor-authority.initialized.json");
    std::fs::remove_file(marker).unwrap();
    assert!(check().await.is_err());
}

/// Run with cargo test --release -p bamboo-storage --lib actor_checkpoint_cost -- --ignored --nocapture
#[tokio::test]
#[ignore = "measures real checkpoint and receipt writes on temporary storage"]
async fn actor_checkpoint_cost() {
    use bamboo_domain::{ModelCallStatus, ProviderModelCallUsage, ProviderUsageEvidence};

    let samples: usize =
        std::env::var("BAMBOO_CHECKPOINT_SAMPLES").map_or(8, |n| n.parse().unwrap());
    assert!(samples > 0);
    for mib in [0, 10, 35] {
        let f = Fixture::with_duration(LeaseDuration::minutes(30)).await;
        let mut root = f.a.load_session(ROOT).await.unwrap().unwrap();
        let mut child = f.base.clone();
        if mib > 0 {
            root.add_message(Message::user("r".repeat(mib * 1024 * 1024)));
            child.add_message(Message::user("c".repeat(1024 * 1024)));
            f.a.save_session(&root).await.unwrap();
            f.save(&mut child, false).await.unwrap();
            f.seen.lock().unwrap().clear();
        }
        let owner = f.claim_root(&root).await;
        for op in [
            "child_receipt",
            "root_receipt",
            "child_runtime",
            "child_full",
            "root_runtime",
            "root_full",
        ] {
            let mut elapsed = Vec::new();
            for i in 0..=samples {
                let call = ProviderModelCallUsage {
                    call_id: uuid::Uuid::new_v4(),
                    provider_id: None,
                    model_id: None,
                    status: ModelCallStatus::Success,
                    usage: ProviderUsageEvidence::Unavailable,
                };
                let runtime_only = op.ends_with("runtime");
                if op == "child_full" {
                    child.add_message(Message::assistant(format!("child {i}"), None));
                }
                if op == "root_full" {
                    root.add_message(Message::assistant(format!("root {i}"), None));
                }
                let expected = if op.starts_with("root") {
                    root.messages.len()
                } else {
                    child.messages.len()
                };
                let publish: bamboo_domain::RootActorRuntimePublisher = Arc::new(move |saved| {
                    assert_eq!(saved.messages.len(), expected);
                });
                let start = Instant::now();
                match op {
                    "child_receipt" => f.a.commit_child_model_call_usage(&f.owner, call).await,
                    "root_receipt" => f.a.commit_root_model_call_usage(&owner, call).await,
                    "child_full" | "child_runtime" => {
                        f.a.save_child_actor_runtime(ChildActorRuntimeSave {
                            owner: &f.owner,
                            session: &mut child,
                            runtime_only,
                            inherited: None,
                            finalized_wait: None,
                            input: None,
                            publish,
                        })
                        .await
                    }
                    _ => {
                        f.a.save_root_actor_runtime(&owner, &root, runtime_only, publish)
                            .await
                    }
                }
                .unwrap();
                if i != 0 {
                    elapsed.push(start.elapsed().as_micros());
                }
            }
            println!("checkpoint root_mib={mib} op={op} us={elapsed:?}");
        }
        for session in [root, child] {
            let loaded = f.b.load_session(&session.id).await.unwrap().unwrap();
            assert_eq!(loaded.messages.len(), session.messages.len());
            assert_eq!(loaded.messages[0].content, session.messages[0].content);
        }
    }
}

#[tokio::test]
async fn warm_child_proofs_recheck_parent_payload_and_live_witnesses() {
    let f = Fixture::new().await;
    let mut root = f.a.load_session(ROOT).await.unwrap().unwrap();
    root.add_message(Message::user("r".repeat(128 * 1024)));
    f.a.save_session(&root).await.unwrap();
    let mut child = f.base.clone();
    child.add_message(Message::user("c".repeat(128 * 1024)));
    f.save(&mut child, false).await.unwrap();
    f.save(&mut child, true).await.unwrap();
    let proof =
        child_actor_runtime::ChildActorWriteProof::new(f.a.sessions_dir.clone(), f.owner.clone())
            .unwrap();
    proof.check_owner().unwrap();
    history_log::PREFIX_READS.set((0, 0));
    proof.check_owner().unwrap();
    assert_eq!(history_log::PREFIX_READS.get(), (0, 2));
    assert_eq!(
        f.seen.lock().unwrap().last().unwrap().messages[1].content,
        child.messages[1].content
    );

    let path = std::fs::read_dir(f.a.sessions_dir.join(ROOT))
        .unwrap()
        .flatten()
        .find(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("session.messages-")
        })
        .unwrap()
        .path();
    let original = std::fs::read(&path).unwrap();
    let mut broken = original.clone();
    let offset = broken
        .windows(16)
        .position(|s| s == b"rrrrrrrrrrrrrrrr")
        .unwrap();
    broken[offset] = 0;
    let restore = path.clone();
    let result =
        f.a.publish_child_actor_runtime_event(
            &f.owner,
            Box::new(move |check| {
                check()?;
                std::fs::write(path, broken)?;
                check()
            }),
        )
        .await;
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::WouldBlock);
    std::fs::write(restore, original).unwrap();
    let marker = f.directory().join("actor-authority.initialized.json");
    let result =
        f.a.publish_child_actor_runtime_event(
            &f.owner,
            Box::new(move |check| {
                check()?;
                std::fs::remove_file(marker)?;
                check()
            }),
        )
        .await;
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::WouldBlock);
}

#[tokio::test]
async fn root_runtime_guard_publishes_complete_history_even_from_a_control_only_caller() {
    struct Heartbeat;
    #[async_trait::async_trait]
    impl bamboo_domain::RootActorHeartbeat for Heartbeat {
        async fn renew_if_due(&self) -> Result<(), bamboo_domain::ActorDirectoryError> {
            Ok(())
        }
    }
    let f = Fixture::new().await;
    let mut root = f.a.load_session(ROOT).await.unwrap().unwrap();
    root.add_message(Message::user("r".repeat(1024 * 1024)));
    f.a.save_session(&root).await.unwrap();
    let owner = f.claim_root(&root).await;
    let path = f.a.sessions_dir.join(ROOT).join("session.json");
    let initial = std::fs::read(&path).unwrap();
    let heartbeat: Arc<dyn bamboo_domain::RootActorHeartbeat> = Arc::new(Heartbeat);
    let _registration =
        f.a.register_root_heartbeat(&owner, Arc::downgrade(&heartbeat));

    // A runtime-only caller can omit Main history. Publication cannot.
    let runtime = root.clone_without_transcript();
    f.a.save_root_actor_runtime(&owner, &runtime, true, f.publisher())
        .await
        .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), initial);
    let proof = f.a.root_executions.main_for(&owner).unwrap();
    assert!(proof.fields(&path).unwrap().messages.is_empty());
    assert_eq!(
        proof.snapshot(&path).unwrap().messages.len(),
        root.messages.len()
    );
    root.add_message(Message::assistant("new reply", None));
    f.a.save_root_actor_runtime(&owner, &root, false, f.publisher())
        .await
        .unwrap();
    let saved = f.b.load_session(ROOT).await.unwrap().unwrap();
    let published = f.seen.lock().unwrap();
    assert_eq!(published.len(), 2);
    assert_eq!(published[0].messages.len(), 1);
    assert_eq!(published[0].messages[0].content, root.messages[0].content);
    assert_eq!(saved.messages.len(), 2);
    assert_eq!(saved.messages[1].content, "new reply");
    assert_eq!(
        serde_json::to_value(&published[1]).unwrap(),
        serde_json::to_value(&saved).unwrap()
    );
}
