//! Root-bound owned input uses the actual full writer, ACK, and physical locks.
//! Production capability issuance is proved separately by the Host fixtures.

use super::default_actor_context_tests::DefaultWriteHook;
use super::*;
use bamboo_domain::{
    ActorActivationClaim, ActorDirectoryPort, Message, RootActorRuntimeWrite,
    SessionActivationPolicy, SessionInboxConsumerId, SessionInboxError, SessionInboxLeaseRequest,
    SessionInboxLimits, SessionInboxOwnedClaim, SessionInboxPort, SessionInboxReceipt,
    SessionMessageEnvelope, Storage,
};
use chrono::Duration as LeaseDuration;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex as StdMutex,
};

const ROOT: &str = "owned-root-input";
const WAIT: Duration = Duration::from_secs(8);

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
    owner: RootActorRuntimeWrite,
    root_expires_at: DateTime<Utc>,
    input: SessionMessageEnvelope,
    publications: Arc<StdMutex<Vec<Session>>>,
    _temp: tempfile::TempDir,
}

impl Fixture {
    async fn new(root_duration: LeaseDuration) -> Self {
        Self::new_with_chat_mode(root_duration, false).await
    }

    async fn new_with_chat_mode(root_duration: LeaseDuration, condition_mode: bool) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let a = SessionStoreV2::shared_for_test(temp.path()).await;
        let mut base = Session::new(ROOT, "controlled-model");
        base.add_message(Message::user("original Root transcript"));
        a.save_session(&base).await.unwrap();
        let b = SessionStoreV2::shared_for_test(temp.path()).await;
        let raw = Arc::new(crate::FileSessionInbox::new(
            a.clone(),
            SessionInboxLimits::default(),
        ));
        let input = SessionMessageEnvelope::user_input(ROOT, "exact owned Root input");
        let policy = SessionActivationPolicy::InterruptSpecificWait;
        if condition_mode {
            raw.deliver_with_root_chat_mode(
                &input,
                policy,
                &bamboo_domain::RootChatModePrecondition {
                    birth_token: base.root_mode_birth_token(),
                    epoch: base.root_mode_transition_epoch,
                    tool_authority_revision: base.root_tool_authority_revision,
                    root_orchestration_prompt: None,
                },
            )
            .await
            .unwrap();
        } else {
            raw.deliver_with_activation_intent(&input, policy, None)
                .await
                .unwrap();
        }
        let now = Utc::now();
        let root_expires_at = now + root_duration;
        let activation = a
            .claim_activation(&ActorActivationClaim {
                actor_id: ROOT.into(),
                run_id: "run-a".into(),
                lease_owner: "fixture-root-a".into(),
                lease_expires_at: root_expires_at,
                inbox_generation: 0,
                placement_ref: None,
                now,
            })
            .await
            .unwrap();
        a.start_activation(&activation.fence(), Utc::now())
            .await
            .unwrap();
        let owner = RootActorRuntimeWrite {
            fence: activation.fence(),
            created_at: base.created_at,
            conversation_generation: base.conversation_generation_observation(),
        };
        let bound = a.bind_root_actor_inbox(&owner, raw.clone()).unwrap();
        Self {
            a,
            b,
            raw,
            bound,
            base,
            owner,
            root_expires_at,
            input,
            publications: Arc::default(),
            _temp: temp,
        }
    }

    fn directory(&self) -> PathBuf {
        self.a.bamboo_home_dir.join("sessions").join(ROOT)
    }

    fn publisher(&self) -> bamboo_domain::storage::RootActorRuntimePublisher {
        let publications = self.publications.clone();
        Arc::new(move |session| publications.lock().unwrap().push(session.clone()))
    }

    async fn claim(&self, duration: LeaseDuration) -> SessionInboxOwnedClaim {
        let now = Utc::now();
        let duration = duration.min(self.root_expires_at - now - LeaseDuration::milliseconds(100));
        let request = SessionInboxLeaseRequest {
            consumer: SessionInboxConsumerId::new(),
            now,
            duration,
        };
        let mut claims = self
            .bound
            .claim_owned(ROOT, 1, Some("run-a"), &request)
            .await
            .unwrap();
        assert_eq!(claims.len(), 1);
        let claim = claims.remove(0);
        assert_eq!(claim.claim.envelope, self.input);
        assert!(claim.lease.expires_at <= self.root_expires_at);
        claim
    }

    fn candidate(&self, claim: &SessionInboxOwnedClaim) -> Session {
        let mut candidate = self.base.clone();
        candidate.add_message(claim.claim.envelope.to_provider_message().unwrap());
        candidate
            .session_inbox_admission_mut()
            .record(claim.claim.envelope.id.clone(), claim.claim.generation);
        candidate.updated_at = Utc::now();
        candidate
    }

    async fn checkpoint(&self, claim: &SessionInboxOwnedClaim) -> io::Result<()> {
        self.a
            .save_root_actor_input(
                &self.owner,
                &self.candidate(claim),
                self.bound.clone(),
                claim,
                self.publisher(),
            )
            .await
    }

    async fn assert_unadmitted(&self) {
        assert!(!self.raw.was_admitted(ROOT, &self.input.id).await.unwrap());
        let main: Session = serde_json::from_slice(
            &crate::v2::cold_main::read(self.directory().join("session.json"))
                .await
                .unwrap(),
        )
        .unwrap();
        assert!(!main
            .messages
            .iter()
            .any(|message| message.id == self.input.id.as_str()));
        assert!(main
            .session_inbox_admission()
            .is_none_or(|a| !a.contains(&self.input.id)));
        assert!(self.publications.lock().unwrap().is_empty());
    }
}

async fn expire(deadline: DateTime<Utc>) {
    tokio::time::timeout(WAIT, async {
        while Utc::now() <= deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("lease expires in actual wall time");
}

fn discussion_input(instruction: &str) -> SessionMessageEnvelope {
    use bamboo_domain::{
        SessionMessageBody, SessionMessageContent, SessionMessageKind, SessionMessageSource,
        SessionRuntimeInstruction,
    };
    let mut envelope = SessionMessageEnvelope::user_input(ROOT, "discussion");
    envelope.source = SessionMessageSource::Runtime {
        subsystem: "discussion".into(),
    };
    envelope.kind = SessionMessageKind::RuntimeInstruction;
    envelope.body =
        SessionMessageBody::RuntimeInstruction(SessionRuntimeInstruction::with_content(
            instruction.into(),
            SessionMessageContent::text("discussion_mention_v1"),
            None,
        ));
    envelope
}

#[tokio::test]
async fn discussion_mention_probe_respects_order_intent_and_running_owner() {
    let f = Fixture::new(LeaseDuration::minutes(1)).await;
    let birth = f.base.created_at;
    f.raw
        .trigger_runtime_for_target(&discussion_input("participation"), birth)
        .await
        .unwrap();
    f.raw
        .queue_runtime_for_target(&discussion_input("discussion_mention_v1"), birth)
        .await
        .unwrap();
    assert!(!f
        .bound
        .has_ready_discussion_mention(&f.base, 4)
        .await
        .unwrap());
    f.raw
        .trigger_runtime_for_target(&discussion_input("discussion_mention_v1"), birth)
        .await
        .unwrap();
    assert!(!f
        .bound
        .has_ready_discussion_mention(&f.base, 3)
        .await
        .unwrap());
    assert!(f
        .bound
        .has_ready_discussion_mention(&f.base, 4)
        .await
        .unwrap());
    assert_eq!(f.raw.inspect(ROOT).await.unwrap().pending, 4);
    f.a.finish_activation(
        &f.owner.fence,
        Utc::now(),
        bamboo_domain::ActorActivationFinish::Cancelled,
    )
    .await
    .unwrap();
    assert!(f
        .bound
        .has_ready_discussion_mention(&f.base, 4)
        .await
        .is_err());
    assert_eq!(f.raw.inspect(ROOT).await.unwrap().pending, 4);
}

#[tokio::test]
async fn discussion_mention_probe_cannot_skip_a_deferred_child_outcome() {
    use bamboo_domain::{
        SessionChildOutcome, SessionMessageBody, SessionMessageKind, SessionMessageSource,
    };
    let f = Fixture::new(LeaseDuration::minutes(1)).await;
    for child in ["child-a", "child-b"] {
        let mut envelope = SessionMessageEnvelope::user_input(ROOT, "child result");
        envelope.source = SessionMessageSource::Session {
            session_id: child.into(),
        };
        envelope.kind = SessionMessageKind::ChildOutcome;
        envelope.body = SessionMessageBody::ChildOutcome(SessionChildOutcome {
            child_session_id: child.into(),
            status: "completed".into(),
            result: Some("x".repeat(3000)),
            error: None,
            provider_message: None,
        });
        f.raw
            .deliver_with_activation_intent(
                &envelope,
                SessionActivationPolicy::RespectSpecificWait,
                None,
            )
            .await
            .unwrap();
    }
    f.raw
        .trigger_runtime_for_target(
            &discussion_input("discussion_mention_v1"),
            f.base.created_at,
        )
        .await
        .unwrap();
    let small = Arc::new(crate::FileSessionInbox::new(
        f.a.clone(),
        SessionInboxLimits {
            max_payload_bytes: 5000,
            ..Default::default()
        },
    ));
    let limited = f.a.bind_root_actor_inbox(&f.owner, small).unwrap();
    assert!(!limited
        .has_ready_discussion_mention(&f.base, 4)
        .await
        .unwrap());
    assert!(f
        .bound
        .has_ready_discussion_mention(&f.base, 4)
        .await
        .unwrap());
    assert_eq!(f.raw.inspect(ROOT).await.unwrap().pending, 4);
}

#[tokio::test]
async fn owned_user_handoff_writes_only_runtime_for_the_exact_committed_input() {
    use bamboo_domain::session::runtime_metadata_access::{
        PENDING_TURN_ID_KEY, STARTUP_HANDOFF_AT_KEY,
    };

    let f = Fixture::new(LeaseDuration::seconds(30)).await;
    let claim = f.claim(LeaseDuration::seconds(5)).await;
    f.checkpoint(&claim).await.unwrap();
    assert!(f.raw.was_admitted(ROOT, &f.input.id).await.unwrap());
    f.publications.lock().unwrap().clear();
    let main = f.directory().join("session.json");
    let search = f.directory().join(SEARCH_INDEX_REVISION_FILE);
    let before = fs::read(&main).await.unwrap();
    let search_before = fs::read(&search).await.unwrap();
    let wrong_input = SessionMessageEnvelope::user_input(ROOT, "different User input");
    assert!(!f
        .a
        .checkpoint_root_user_handoff(&f.owner, &wrong_input, |_| true, |_| panic!("wrong input"))
        .await
        .unwrap());
    let publish = f.publisher();
    assert!(f
        .a
        .checkpoint_root_user_handoff(&f.owner, &f.input, |_| true, |session| publish(session))
        .await
        .unwrap());

    assert_eq!(fs::read(&main).await.unwrap(), before);
    assert_eq!(fs::read(&search).await.unwrap(), search_before);
    let durable = f.b.expect_session(ROOT).await;
    assert_eq!(durable.last_run_status().as_deref(), Some("pending"));
    assert_eq!(durable.metadata[PENDING_TURN_ID_KEY], f.input.id.as_str());
    assert!(durable.metadata.contains_key(STARTUP_HANDOFF_AT_KEY));
    assert!(durable
        .session_inbox_admission()
        .unwrap()
        .contains(&f.input.id));
    assert_eq!(durable.messages.last().unwrap().id, f.input.id.as_str());
    let index = f.a.get_index_entry(ROOT).await.unwrap();
    assert_eq!(index.last_run_status.as_deref(), Some("pending"));
    assert_eq!(index.message_count, durable.messages.len());
    let publications = f.publications.lock().unwrap();
    assert_eq!(publications.len(), 1);
    assert_eq!(
        publications[0].last_run_status().as_deref(),
        Some("pending")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_user_handoff_rechecks_root_expiry_before_runtime_replace() {
    assert_expired_user_handoff(DurableWritePhase::BeforeReplace).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_user_handoff_keeps_durable_runtime_but_refuses_expired_cache_publication() {
    assert_expired_user_handoff(DurableWritePhase::AfterReplace).await;
}

async fn assert_expired_user_handoff(phase: DurableWritePhase) {
    let f = Arc::new(Fixture::new(LeaseDuration::seconds(5)).await);
    let claim = f.claim(LeaseDuration::seconds(4)).await;
    f.checkpoint(&claim).await.unwrap();
    let path = f.directory().join(RUNTIME_SIDECAR_FILE);
    let before = fs::read(&path).await.unwrap();
    let hook = DefaultWriteHook::install(&f.a, RUNTIME_SIDECAR_FILE, phase, false);
    let _release = Release(hook.clone());
    let writer = f.clone();
    let job = tokio::spawn(async move {
        writer
            .a
            .checkpoint_root_user_handoff(
                &writer.owner,
                &writer.input,
                |_| true,
                |_| panic!("expired"),
            )
            .await
    });
    hook.wait();
    expire(f.root_expires_at).await;
    hook.release();
    assert!(job.await.unwrap().is_err());
    let after = fs::read(path).await.unwrap();
    if matches!(phase, DurableWritePhase::BeforeReplace) {
        assert_eq!(after, before);
    } else {
        let saved: Session = serde_json::from_slice(&after).unwrap();
        assert_eq!(saved.last_run_status().as_deref(), Some("pending"));
        assert_eq!(
            saved.metadata[bamboo_domain::session::runtime_metadata_access::PENDING_TURN_ID_KEY],
            f.input.id.as_str()
        );
    }
    assert!(f.raw.was_admitted(ROOT, &f.input.id).await.unwrap());
}

fn held(f: &Fixture) {
    for path in [
        f.a.bamboo_home_dir.join(SESSION_LIFECYCLE_LOCK_FILE),
        f.a.bamboo_home_dir.join(RUNTIME_TASK_TRANSACTION_LOCK_FILE),
        f.a.session_write_lock_path(ROOT),
        f.directory().join("inbox/.session-inbox.lock"),
    ] {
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
            result.unwrap_err().kind(),
            io::ErrorKind::WouldBlock,
            "actual Root/Input guard was released: {}",
            path.display()
        );
    }
}

#[tokio::test]
async fn supervised_root_input_and_final_outcome_share_owned_main_and_receipt() {
    for finite in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let store = SessionStoreV2::shared_for_test(temp.path()).await;
        let mut root = Session::new(ROOT, "controlled-model");
        root.set_project_id_meta("synthetic-project");
        store.save_session(&root).await.unwrap();
        let supervisor: bamboo_domain::SupervisorReference = (&store
            .get_or_create_default_supervisor("model")
            .await
            .unwrap())
            .into();
        let source = store.expect_session(&supervisor.session_id).await;
        let caller = bamboo_domain::SessionCallerReference::from(&source);
        if finite {
            let binding = bamboo_domain::HostSessionScopeBinding {
                schema_version: bamboo_domain::HOST_SESSION_SCOPE_VERSION,
                grant_id: uuid::Uuid::new_v4(),
                revision: 1,
                caller: bamboo_domain::HostScopeSessionObservation::capture(&source, vec![])
                    .unwrap(),
                targets: std::collections::BTreeMap::from([(
                    ROOT.into(),
                    bamboo_domain::HostSessionTargetScope {
                        observation: bamboo_domain::HostScopeSessionObservation::capture(
                            &root,
                            vec![],
                        )
                        .unwrap(),
                        rights: [bamboo_domain::HostSessionRight::SendPeer].into(),
                    },
                )]),
                creates: std::collections::BTreeMap::new(),
            };
            store.install_host_session_scope(0, binding).await.unwrap();
        }
        let target = store
            .inspect_supervisor_current_user_target(&supervisor, ROOT)
            .await
            .unwrap();
        let operation = "root-outcome-operation";
        let mut message = SessionMessageEnvelope::user_input(ROOT, "supervised input");
        message.id =
            bamboo_domain::supervisor_current_user_message_id(&supervisor, &target, operation);
        message.source = bamboo_domain::SessionMessageSource::Session {
            session_id: supervisor.session_id.clone(),
        };
        message.kind = bamboo_domain::SessionMessageKind::PeerMessage;
        message.correlation_id = Some(operation.into());
        let raw = Arc::new(crate::FileSessionInbox::new(
            store.clone(),
            SessionInboxLimits::default(),
        ));
        let receipt = raw
            .deliver_supervisor_current_user_followup(&caller, &supervisor, &target, &message)
            .await
            .unwrap();
        let now = Utc::now();
        let activation = store
            .claim_activation(&ActorActivationClaim::local_for(
                ROOT.into(),
                "supervised-run-1".into(),
                "synthetic-root-owner".into(),
                now,
                LeaseDuration::seconds(90),
            ))
            .await
            .unwrap();
        store
            .start_activation(&activation.fence(), Utc::now())
            .await
            .unwrap();
        let owner = RootActorRuntimeWrite {
            fence: activation.fence(),
            created_at: root.created_at,
            conversation_generation: root.conversation_generation_observation(),
        };
        let bound = store.bind_root_actor_inbox(&owner, raw.clone()).unwrap();
        let request = SessionInboxLeaseRequest {
            consumer: SessionInboxConsumerId::new(),
            now: Utc::now(),
            duration: LeaseDuration::seconds(30),
        };
        let claim = bound
            .claim_owned(ROOT, 1, Some(&owner.fence.run_id), &request)
            .await
            .unwrap()
            .remove(0);
        let mut candidate = root.clone();
        candidate.add_message(message.to_provider_message().unwrap());
        candidate
            .session_inbox_admission_mut()
            .record(message.id.clone(), receipt.generation);
        store
            .save_root_actor_input(&owner, &candidate, bound, &claim, Arc::new(|_| {}))
            .await
            .unwrap();
        assert!(raw.was_admitted(ROOT, &message.id).await.unwrap());
        let mut committed = store.expect_session(ROOT).await;
        let facts = committed
            .runtime_metadata
            .as_ref()
            .unwrap()
            .supervised_root_outcomes
            .as_ref()
            .unwrap();
        assert_eq!(facts.facts.len(), 1);
        assert_eq!(facts.facts[0].run_id, owner.fence.run_id);
        assert_eq!(facts.facts[0].inputs[0].receipt_id, receipt.id);
        assert_eq!(facts.facts[0].inputs[0].generation, receipt.generation);
        assert!(facts.facts[0].inputs[0].supervisor_origin.is_some());
        assert!(facts.facts[0].result.is_none());

        committed.set_last_run_status("completed");
        store
            .save_finalized_root_actor_runtime(&owner, &mut committed, None, Arc::new(|_| {}))
            .await
            .unwrap();
        let reopened = SessionStoreV2::shared_for_test(temp.path()).await;
        let after = reopened.expect_session(ROOT).await;
        let facts = after
            .runtime_metadata
            .unwrap()
            .supervised_root_outcomes
            .unwrap();
        assert_eq!(facts.facts[0].run_id, owner.fence.run_id);
        assert_eq!(facts.facts[0].inputs[0].receipt_id, receipt.id);
        assert_eq!(
            facts.facts[0].result,
            Some(bamboo_domain::SupervisedRootOutcomeResult::Completed)
        );
        let reopened_inbox =
            crate::FileSessionInbox::new(reopened.clone(), SessionInboxLimits::default());
        if finite {
            // The new registry has no Host grant. A formerly finite operation
            // must not fall through to default current-user sending after reopen.
            assert!(reopened_inbox
                .deliver_supervised_root_outcome(
                    &caller,
                    &supervisor,
                    ROOT,
                    facts.facts[0].sequence,
                    &receipt.id,
                    Utc::now(),
                )
                .await
                .is_err());
            assert_eq!(
                reopened_inbox
                    .inspect(&supervisor.session_id)
                    .await
                    .unwrap()
                    .generation,
                0
            );
            let current_root = reopened.expect_session(ROOT).await;
            let current_source = reopened.expect_session(&supervisor.session_id).await;
            let binding = bamboo_domain::HostSessionScopeBinding {
                schema_version: bamboo_domain::HOST_SESSION_SCOPE_VERSION,
                grant_id: uuid::Uuid::new_v4(),
                revision: 1,
                caller: bamboo_domain::HostScopeSessionObservation::capture(
                    &current_source,
                    vec![],
                )
                .unwrap(),
                targets: std::collections::BTreeMap::from([(
                    ROOT.into(),
                    bamboo_domain::HostSessionTargetScope {
                        observation: bamboo_domain::HostScopeSessionObservation::capture(
                            &current_root,
                            vec![],
                        )
                        .unwrap(),
                        rights: [bamboo_domain::HostSessionRight::SendPeer].into(),
                    },
                )]),
                creates: std::collections::BTreeMap::new(),
            };
            reopened
                .install_host_session_scope(0, binding)
                .await
                .unwrap();
        }
        let delivered = reopened_inbox
            .deliver_supervised_root_outcome(
                &caller,
                &supervisor,
                ROOT,
                facts.facts[0].sequence,
                &receipt.id,
                Utc::now(),
            )
            .await
            .unwrap();
        let replay = reopened_inbox
            .deliver_supervised_root_outcome(
                &caller,
                &supervisor,
                ROOT,
                facts.facts[0].sequence,
                &receipt.id,
                Utc::now() + LeaseDuration::seconds(1),
            )
            .await
            .unwrap();
        assert_eq!(delivered.delivery, replay.delivery);
        let pending = raw.inspect(&supervisor.session_id).await.unwrap();
        assert_eq!(
            (pending.generation, pending.pending + pending.claimed),
            (1, 1)
        );
        let notice = raw
            .claim(&supervisor.session_id, 1)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(notice.envelope.id, delivered.delivery.id);
        let bamboo_domain::SessionMessageBody::RuntimeInstruction(notice) = &notice.envelope.body
        else {
            panic!("Root outcome must be a typed runtime instruction");
        };
        let data = notice.data.as_ref().unwrap();
        assert_eq!(data["target_session_id"], ROOT);
        assert_eq!(data["run_id"], owner.fence.run_id);
        assert_eq!(data["inputs"][0]["receipt_id"], receipt.id.as_str());
        assert_eq!(data["inputs"][0]["generation"], receipt.generation);
        assert_eq!(data["inputs"][0]["operation_id"], operation);
        assert_eq!(data["status"], "completed");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn root_owned_full_checkpoint_commits_typed_input_cursor_and_ack_before_return() {
    let f = Fixture::new(LeaseDuration::seconds(30)).await;
    let claim = f.claim(LeaseDuration::seconds(5)).await;
    f.checkpoint(&claim).await.unwrap();
    assert!(f.raw.was_admitted(ROOT, &f.input.id).await.unwrap());
    assert!(!f
        .directory()
        .join("inbox/cur")
        .join(&claim.claim.claim_id)
        .exists());
    let durable = f.b.expect_session(ROOT).await;
    assert_eq!(
        durable
            .messages
            .iter()
            .filter(|message| bamboo_domain::is_matching_session_message(message, &f.input))
            .count(),
        1
    );
    assert_eq!(durable.messages.len(), f.base.messages.len() + 1);
    let admission = durable.session_inbox_admission().unwrap();
    assert!(admission.contains(&f.input.id));
    assert_eq!(admission.last_admitted_sequence, claim.claim.generation);
    let side: Session =
        serde_json::from_slice(&std::fs::read(f.directory().join(RUNTIME_SIDECAR_FILE)).unwrap())
            .unwrap();
    assert!(side.messages.is_empty());
    assert!(
        side.session_inbox_admission().is_none(),
        "Main alone owns message+admission atomicity"
    );
    let publications = f.publications.lock().unwrap();
    assert_eq!(publications.len(), 1);
    assert_eq!(
        serde_json::to_value(&publications[0].messages).unwrap(),
        serde_json::to_value(&durable.messages).unwrap()
    );
    drop(publications);
    let redelivery = f
        .raw
        .deliver_with_activation_intent(
            &f.input,
            SessionActivationPolicy::InterruptSpecificWait,
            None,
        )
        .await
        .unwrap();
    assert_eq!(redelivery.generation, claim.claim.generation);
    assert!(
        f.bound.release_owned(ROOT, &claim).await.is_err(),
        "release never reverses a committed ACK"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn root_claim_lease_expiring_behind_write_lock_leaves_input_available() {
    let f = Fixture::new(LeaseDuration::seconds(30)).await;
    let write_lock =
        f.a.acquire_session_write_lock(ROOT, SaveKind::Full)
            .await
            .unwrap();
    let request = SessionInboxLeaseRequest {
        consumer: SessionInboxConsumerId::new(),
        now: Utc::now(),
        duration: LeaseDuration::milliseconds(250),
    };
    let deadline = request.expires_at().unwrap();
    let inbox = f.bound.clone();
    let mut claim =
        tokio::spawn(async move { inbox.claim_owned(ROOT, 1, Some("run-a"), &request).await });
    assert!(tokio::time::timeout(Duration::from_millis(30), &mut claim)
        .await
        .is_err());
    expire(deadline).await;
    drop(write_lock);
    let result = tokio::time::timeout(WAIT, claim).await.unwrap().unwrap();
    assert!(matches!(
        result,
        Err(bamboo_domain::SessionInboxError::ClaimLeaseExpired)
    ));
    f.assert_unadmitted().await;

    let claim = f.claim(LeaseDuration::seconds(5)).await;
    f.checkpoint(&claim).await.unwrap();
    assert!(f.raw.was_admitted(ROOT, &f.input.id).await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_root_input_lease_starts_after_waiting_for_the_writer() {
    let f = Fixture::new(LeaseDuration::seconds(30)).await;
    let write_lock =
        f.a.acquire_session_write_lock(ROOT, SaveKind::Full)
            .await
            .unwrap();
    let inbox = f.bound.clone();
    let start = Utc::now();
    let mut claim = tokio::spawn(async move {
        inbox
            .claim_root_input(ROOT, "run-a", None, &SessionInboxConsumerId::new())
            .await
    });
    assert!(tokio::time::timeout(Duration::from_millis(50), &mut claim)
        .await
        .is_err());
    expire(start + LeaseDuration::seconds(5)).await;
    let released_at = Utc::now();
    drop(write_lock);

    let claim = tokio::time::timeout(WAIT, claim)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .expect("the queued input remains claimable");
    assert_eq!(claim.claim.envelope, f.input);
    assert!(claim.lease.expires_at >= released_at + LeaseDuration::seconds(5));
    assert!(claim.lease.expires_at <= f.root_expires_at);
    f.checkpoint(&claim).await.unwrap();
    assert!(f.raw.was_admitted(ROOT, &f.input.id).await.unwrap());
}

#[tokio::test]
async fn root_interjection_claim_skips_ordinary_and_deferred_inputs_under_the_writer() {
    let f = Fixture::new(LeaseDuration::seconds(60)).await;
    let consumer = SessionInboxConsumerId::new();
    for marker in [
        "session-guidance-after-run",
        "session-guidance-after-run:other",
        "session-guidance",
    ] {
        let mut input = SessionMessageEnvelope::user_input(ROOT, marker);
        input.correlation_id = Some(marker.into());
        f.raw
            .deliver_with_activation_intent(
                &input,
                SessionActivationPolicy::InterruptSpecificWait,
                None,
            )
            .await
            .unwrap();
    }
    assert!(f
        .bound
        .claim_root_interjection(ROOT, "wrong-run", &consumer)
        .await
        .is_err());
    let claim = f
        .bound
        .claim_root_interjection(ROOT, "run-a", &consumer)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        claim.claim.envelope.correlation_id.as_deref(),
        Some("session-guidance")
    );
    let other = SessionInboxConsumerId::new();
    assert!(f
        .bound
        .claim_root_interjection(ROOT, "run-a", &other)
        .await
        .unwrap()
        .is_none());
    let ordinary = f
        .bound
        .claim_root_input(ROOT, "run-a", None, &other)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ordinary.claim.envelope.id, f.input.id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_root_recovers_selected_input_when_its_initial_transport_lease_expires() {
    check_initial_claim_after_expiry(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_root_keeps_a_missing_selected_input_unresolved_with_a_neighbor_pending() {
    check_initial_claim_after_expiry(true).await;
}

async fn check_initial_claim_after_expiry(remove_selected_before_retry: bool) {
    let f = Fixture::new(LeaseDuration::seconds(60)).await;
    let neighbor = SessionMessageEnvelope::user_input(ROOT, "next ordinary input");
    let next = f
        .raw
        .deliver_with_activation_intent(
            &neighbor,
            SessionActivationPolicy::InterruptSpecificWait,
            None,
        )
        .await
        .unwrap();
    let observed = Arc::new(StdMutex::new(None::<(PathBuf, DateTime<Utc>)>));
    let expired = observed.clone();
    let unavailable = f._temp.path().join("unavailable-transport");
    let parked = unavailable.clone();
    let inbox = f
        .raw
        .with_owned_filesystem_hook_for_test(Arc::new(move |operation, path| {
            if remove_selected_before_retry && operation == "acquire" {
                if let Some((selected, _)) = expired.lock().unwrap().as_ref() {
                    // Model the originally selected transport disappearing between
                    // guarded attempts. The neighboring queue entry stays intact.
                    std::fs::rename(selected, &parked)?;
                }
            }
            if operation == "rotate"
                && path
                    .parent()
                    .and_then(Path::file_name)
                    .is_some_and(|name| name == "new")
                && expired.lock().unwrap().is_none()
            {
                let wrapper: serde_json::Value = serde_json::from_slice(&std::fs::read(path)?)?;
                let deadline: DateTime<Utc> = serde_json::from_value(
                    wrapper["session_inbox_lease"]["token"]["expires_at"].clone(),
                )?;
                *expired.lock().unwrap() = Some((path.to_owned(), deadline));
                tokio::runtime::Handle::current().block_on(expire(deadline));
            }
            Ok(())
        }));
    let bound =
        f.a.bind_root_actor_inbox(&f.owner, Arc::new(inbox))
            .unwrap();
    let consumer = SessionInboxConsumerId::new();
    let result = bound.claim_root_input(ROOT, "run-a", None, &consumer).await;
    let deadline = observed
        .lock()
        .unwrap()
        .as_ref()
        .expect("the first durable lease reached the move")
        .1;
    if remove_selected_before_retry {
        assert!(
            unavailable.is_file(),
            "the second claim reacquired the guards"
        );
        assert!(matches!(result, Err(SessionInboxError::OwnedLeaseExpired)));
        f.assert_unadmitted().await;
    } else {
        let claim = result
            .unwrap()
            .expect("the original input remains available");
        assert_eq!(claim.claim.envelope.id, f.input.id);
        assert_eq!(claim.lease.epoch, 2);
        assert!(claim.lease.expires_at > deadline);
        f.checkpoint(&claim).await.unwrap();
        let saved = f.b.expect_session(ROOT).await;
        assert_eq!(
            saved
                .messages
                .iter()
                .filter(|m| m.id == f.input.id.as_str())
                .count(),
            1
        );
        assert!(f.raw.was_admitted(ROOT, &f.input.id).await.unwrap());
    }
    assert!(!f.raw.was_admitted(ROOT, &neighbor.id).await.unwrap());
    let next_claim = f
        .bound
        .claim_root_input(ROOT, "run-a", Some(&next), &consumer)
        .await
        .unwrap()
        .expect("neighbor remains independently claimable");
    assert_eq!(next_claim.claim.envelope.id, neighbor.id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_root_receipt_can_recover_expired_ack_without_appending_twice() {
    let f = Fixture::new(LeaseDuration::seconds(30)).await;
    let claim = f.claim(LeaseDuration::seconds(3)).await;
    let deadline = claim.lease.expires_at;
    let hook = Arc::new(move |event: &str, path: &Path| {
        if event == "replace"
            && path
                .parent()
                .and_then(Path::file_name)
                .is_some_and(|part| part == "admitted")
        {
            tokio::runtime::Handle::current().block_on(expire(deadline));
        }
        Ok(())
    });
    let inbox = f.raw.with_owned_filesystem_hook_for_test(hook);
    let bound =
        f.a.bind_root_actor_inbox(&f.owner, Arc::new(inbox))
            .unwrap();
    let error =
        f.a.save_root_actor_input(&f.owner, &f.candidate(&claim), bound, &claim, f.publisher())
            .await
            .unwrap_err();
    assert!(SessionInboxError::is_owned_lease_expired(&error), "{error}");
    assert!(!f.raw.was_admitted(ROOT, &f.input.id).await.unwrap());
    let durable = f.b.expect_session(ROOT).await;
    assert!(durable
        .messages
        .iter()
        .any(|message| bamboo_domain::is_matching_session_message(message, &f.input)));

    let receipt = SessionInboxReceipt {
        id: f.input.id.clone(),
        generation: claim.claim.generation,
    };
    let consumer = SessionInboxConsumerId::new();
    let retry = f
        .bound
        .claim_root_input(ROOT, "run-a", Some(&receipt), &consumer)
        .await
        .unwrap()
        .expect("retry the exact delivery after expiry");
    assert!(retry.lease.epoch > claim.lease.epoch);
    f.checkpoint(&retry).await.unwrap();
    assert!(f.raw.was_admitted(ROOT, &f.input.id).await.unwrap());
    assert!(f
        .bound
        .claim_root_input(ROOT, "run-a", Some(&receipt), &consumer)
        .await
        .unwrap()
        .is_none());
    let after = f.b.expect_session(ROOT).await;
    assert_eq!(
        after
            .messages
            .iter()
            .filter(|message| bamboo_domain::is_matching_session_message(message, &f.input))
            .count(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn root_owned_ack_cleans_up_committed_claim_after_only_inbox_lease_expires() {
    for root_expires in [false, true] {
        let f = Fixture::new(if root_expires {
            LeaseDuration::seconds(2)
        } else {
            LeaseDuration::seconds(30)
        })
        .await;
        let claim = f.claim(LeaseDuration::seconds(2)).await;
        let cur = f.directory().join("inbox/cur").join(&claim.claim.claim_id);
        let deadline = if root_expires {
            f.root_expires_at
        } else {
            claim.lease.expires_at
        };
        let expected_cur = cur.clone();
        let inbox_expiry = claim.lease.expires_at;
        let hooked = f
            .raw
            .with_owned_filesystem_hook_for_test(Arc::new(move |event, path| {
                if event == "remove" && path == expected_cur {
                    assert!(
                        Utc::now() < inbox_expiry,
                        "Inbox lease was live at receipt publication"
                    );
                    tokio::runtime::Handle::current().block_on(expire(deadline));
                }
                Ok(())
            }));
        let bound =
            f.a.bind_root_actor_inbox(&f.owner, Arc::new(hooked))
                .unwrap();
        let result =
            f.a.save_root_actor_input(&f.owner, &f.candidate(&claim), bound, &claim, f.publisher())
                .await;
        assert!(
            Utc::now() >= deadline,
            "the real cur cleanup crossed the lease boundary"
        );
        assert!(f.raw.was_admitted(ROOT, &f.input.id).await.unwrap());
        if root_expires {
            assert!(result.is_err(), "an expired Root cannot remove cur");
            assert!(cur.exists());
        } else {
            result.expect("the live Root can clean up its already-admitted claim");
            assert!(!cur.exists());
        }
        let durable = f.b.expect_session(ROOT).await;
        assert_eq!(durable.created_at, f.base.created_at);
        assert_eq!(
            durable
                .messages
                .iter()
                .filter(|message| bamboo_domain::is_matching_session_message(message, &f.input))
                .count(),
            1
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn root_owned_ack_rechecks_root_deadline_after_input_proof() {
    let f = Fixture::new(LeaseDuration::seconds(2)).await;
    let claim = f.claim(LeaseDuration::seconds(2)).await;
    f.checkpoint(&claim).await.unwrap();
    let proof = super::root_actor_runtime::RootActorWriteProof::new(f.directory(), f.owner.clone());
    let deadline = f.root_expires_at;
    let error = tokio::task::spawn_blocking(move || {
        proof.validate_inbox_cleanup(|durable| {
            assert!(
                Utc::now() < deadline,
                "Root starts cleanup with a live lease"
            );
            assert!(durable.messages.iter().any(|message| {
                bamboo_domain::is_matching_session_message(message, &claim.claim.envelope)
            }));
            tokio::runtime::Handle::current().block_on(expire(deadline));
            Ok(())
        })
    })
    .await
    .unwrap()
    .expect_err("Root expiry during canonical proof must fence cleanup");
    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    assert!(error
        .to_string()
        .contains("Root lease expired before Inbox cleanup"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn root_owned_renew_fences_old_token_and_release_preserves_input_without_failure() {
    let f = Fixture::new(LeaseDuration::seconds(30)).await;
    let first = f.claim(LeaseDuration::seconds(2)).await;
    let renewal = SessionInboxLeaseRequest {
        consumer: first.lease.consumer.clone(),
        now: Utc::now(),
        duration: LeaseDuration::seconds(5),
    };
    let renewed = f.bound.renew_owned(ROOT, &first, &renewal).await.unwrap();
    assert_eq!(renewed.claim, first.claim);
    assert!(renewed.lease.expires_at > first.lease.expires_at);
    assert!(renewed.lease.expires_at <= f.root_expires_at);
    assert!(f.checkpoint(&first).await.is_err());
    assert!(f.bound.ack_owned(ROOT, &first, Utc::now()).await.is_err());
    assert!(f.bound.release_owned(ROOT, &first).await.is_err());
    f.assert_unadmitted().await;
    f.bound.release_owned(ROOT, &renewed).await.unwrap();
    let retry = f.claim(LeaseDuration::seconds(5)).await;
    assert_eq!(retry.claim.envelope, renewed.claim.envelope);
    assert_eq!(retry.claim.generation, renewed.claim.generation);
    assert_eq!(
        retry.claim.activation_policy,
        renewed.claim.activation_policy
    );
    assert!(retry.lease.epoch > renewed.lease.epoch);
    let path = f.directory().join("inbox/cur").join(&retry.claim.claim_id);
    let before = std::fs::read(&path).unwrap();
    assert!(f.bound.release_owned(ROOT, &renewed).await.is_err());
    assert_eq!(
        std::fs::read(path).unwrap(),
        before,
        "old token release cannot change the live successor incarnation"
    );
    let leases = f
        .raw
        .inspect_owned_leases(ROOT, 1, Utc::now())
        .await
        .unwrap();
    assert_eq!(leases.len(), 1);
    assert_eq!(leases[0].failure_count, 0);
    assert!(leases[0].last_error_code.is_none());
    assert!(leases[0].retry_after.is_none());
    f.checkpoint(&retry).await.unwrap();
    assert!(f.raw.was_admitted(ROOT, &f.input.id).await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn root_owned_final_full_write_rejects_real_root_or_input_expiry() {
    for file in [RUNTIME_SIDECAR_FILE, "session.json"] {
        for root_expiry in [false, true] {
            let (ready, prepared) = tokio::sync::oneshot::channel();
            let writer = tokio::spawn(async move {
                // Issue the short leases in the task that immediately uses them.
                let f = Arc::new(
                    Fixture::new(if root_expiry {
                        LeaseDuration::seconds(2)
                    } else {
                        LeaseDuration::seconds(30)
                    })
                    .await,
                );
                let before_main = std::fs::read(f.directory().join("session.json")).unwrap();
                let before_runtime =
                    std::fs::read(f.directory().join(RUNTIME_SIDECAR_FILE)).unwrap();
                let hook =
                    DefaultWriteHook::install(&f.a, file, DurableWritePhase::BeforeReplace, false);
                let release = Release(hook.clone());
                let claim = f
                    .claim(if root_expiry {
                        LeaseDuration::seconds(5)
                    } else {
                        LeaseDuration::seconds(2)
                    })
                    .await;
                assert!(
                    ready
                        .send((
                            f.clone(),
                            claim.clone(),
                            before_main,
                            before_runtime,
                            hook,
                            release
                        ))
                        .is_ok(),
                    "expiry fixture receiver closed"
                );
                f.checkpoint(&claim).await
            });
            let (f, claim, before_main, before_runtime, hook, _release) = prepared.await.unwrap();
            hook.wait();
            let authority_path = f.directory().join("actor-authority.json");
            let authority = std::fs::read(&authority_path).unwrap();
            let entry: bamboo_domain::ActorDirectoryEntry =
                serde_json::from_slice(&authority).unwrap();
            let inbox = f.directory().join("inbox");
            let claim_path = inbox.join("cur").join(&claim.claim.claim_id);
            let token = std::fs::read(&claim_path).unwrap();
            let before_expiry = Utc::now();
            let activation = actor_directory::current_live(&entry, &f.owner.fence, before_expiry)
                .expect("Root lease expired before the actual replacement barrier");
            assert_eq!(activation.lease_expires_at, f.root_expires_at);
            f.raw
                .locked_owned_claim(&inbox, ROOT, &claim, before_expiry, false)
                .expect("input lease expired before the actual replacement barrier");
            assert!(Utc::now() < claim.lease.expires_at);
            let deadline = if root_expiry {
                activation.lease_expires_at
            } else {
                claim.lease.expires_at
            };
            held(&f);
            expire(deadline).await;
            assert_eq!(std::fs::read(&authority_path).unwrap(), authority);
            assert_eq!(std::fs::read(&claim_path).unwrap(), token);
            // Only wall time changed: the identical token still validates at
            // its recorded live time, and is rejected at the actual new time.
            f.raw
                .locked_owned_claim(&inbox, ROOT, &claim, before_expiry, false)
                .unwrap();
            assert!(f
                .raw
                .locked_owned_claim(&inbox, ROOT, &claim, Utc::now(), false)
                .is_err());
            if root_expiry {
                assert!(actor_directory::current_live(&entry, &f.owner.fence, Utc::now()).is_err());
            } else {
                actor_directory::current_live(&entry, &f.owner.fence, Utc::now())
                    .expect("Root remains live while only the input lease expires");
            }
            hook.release();
            assert!(tokio::time::timeout(WAIT, writer)
                .await
                .unwrap()
                .unwrap()
                .is_err());
            assert_eq!(
                std::fs::read(f.directory().join("session.json")).unwrap(),
                before_main
            );
            if file == RUNTIME_SIDECAR_FILE {
                assert_eq!(
                    std::fs::read(f.directory().join(RUNTIME_SIDECAR_FILE)).unwrap(),
                    before_runtime
                );
            }
            // At Main BeforeReplace a preceding runtime write was legal. Main
            // input/cursor, shared publication and ACK must still be absent.
            f.assert_unadmitted().await;
            assert!(f
                .directory()
                .join("inbox/cur")
                .join(&claim.claim.claim_id)
                .exists());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aborted_root_input_job_retains_real_joint_guards_and_rejects_after_reclaim_deadline() {
    let f = Arc::new(Fixture::new(LeaseDuration::seconds(2)).await);
    let claim = f.claim(LeaseDuration::seconds(5)).await;
    let hook = DefaultWriteHook::install(
        &f.a,
        "session.json",
        DurableWritePhase::BeforeReplace,
        false,
    );
    let _release = Release(hook.clone());
    let run = f.clone();
    let current = claim.clone();
    let writer = tokio::spawn(async move { run.checkpoint(&current).await });
    hook.wait();
    held(&f);
    writer.abort();
    assert!(writer.await.unwrap_err().is_cancelled());
    held(&f);
    expire(f.root_expires_at).await;
    let other = f.b.clone();
    let claimant = tokio::spawn(async move {
        let now = Utc::now();
        other
            .claim_activation(&ActorActivationClaim::local_for(
                ROOT.into(),
                "run-b".into(),
                "fixture-root-b".into(),
                now,
                LeaseDuration::seconds(30),
            ))
            .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !claimant.is_finished(),
        "B cannot reclaim through a still-running physical checkpoint"
    );
    held(&f);
    hook.release();
    let activation = tokio::time::timeout(WAIT, claimant)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    f.assert_unadmitted().await;
    checkpoint_successor_once(&f, &claim, &activation).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canonical_mode_bound_input_without_ack_releases_after_terminal_ack_recovery() {
    let f = Arc::new(Fixture::new_with_chat_mode(LeaseDuration::seconds(2), true).await);
    let claim = f.claim(LeaseDuration::seconds(5)).await;
    let hook =
        DefaultWriteHook::install(&f.a, "session.json", DurableWritePhase::AfterReplace, false);
    let _release = Release(hook.clone());
    let run = f.clone();
    let current = claim.clone();
    let writer = tokio::spawn(async move { run.checkpoint(&current).await });
    hook.wait();
    held(&f);
    writer.abort();
    assert!(writer.await.unwrap_err().is_cancelled());
    held(&f);
    expire(f.root_expires_at).await;
    let other = f.b.clone();
    let claimant = tokio::spawn(async move {
        let now = Utc::now();
        other
            .claim_activation(&ActorActivationClaim::local_for(
                ROOT.into(),
                "run-b".into(),
                "fixture-root-b".into(),
                now,
                LeaseDuration::seconds(30),
            ))
            .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !claimant.is_finished(),
        "B cannot reclaim through a still-running physical checkpoint"
    );
    held(&f);
    hook.release();
    let activation = tokio::time::timeout(WAIT, claimant)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    // Main replacement finished in the physical job before caller abort.
    // ACK never ran, so the exact typed input remains recoverable in cur.
    assert!(!f.raw.was_admitted(ROOT, &f.input.id).await.unwrap());
    assert!(f.publications.lock().unwrap().is_empty());
    let canonical = f.b.expect_session(ROOT).await;
    assert_eq!(
        canonical
            .messages
            .iter()
            .filter(|message| bamboo_domain::is_matching_session_message(message, &f.input))
            .count(),
        1
    );
    let cursor = canonical.session_inbox_admission().unwrap();
    assert!(cursor.contains(&f.input.id));
    let pin = cursor.root_chat_mode_pin.as_ref().unwrap();
    assert_eq!(pin.message_id, f.input.id);
    assert_eq!(pin.generation, claim.claim.generation);
    let mode_change = RootModeOperationRequest {
        session_id: ROOT.into(),
        operation_id: format!("{}:{}", pin.expected.epoch, uuid::Uuid::new_v4()),
        birth_token: pin.expected.birth_token.clone(),
        expected_epoch: pin.expected.epoch,
        requested_enabled: true,
        action: RootModeOperationAction::Select,
    };
    assert_eq!(
        f.b.root_mode_operation(&mode_change).await.unwrap(),
        RootModeOperationDecision::ChatModePinned {
            message_id: f.input.id.clone(),
        }
    );
    // A selected higher-generation receipt can bypass A's expired claim.
    // Its own ACK and terminal result cannot retire A's unresolved pin.
    let fence = activation.fence();
    f.b.start_activation(&fence, Utc::now()).await.unwrap();
    let owner = RootActorRuntimeWrite {
        fence,
        created_at: f.base.created_at,
        conversation_generation: f.base.conversation_generation_observation(),
    };
    let next = SessionMessageEnvelope::user_input(ROOT, "separately selected input");
    let next_receipt = f
        .raw
        .deliver_with_activation_intent(&next, SessionActivationPolicy::InterruptSpecificWait, None)
        .await
        .unwrap();
    let bound = f.b.bind_root_actor_inbox(&owner, f.raw.clone()).unwrap();
    let selected = bound
        .claim_root_input(
            ROOT,
            &owner.fence.run_id,
            Some(&next_receipt),
            &SessionInboxConsumerId::new(),
        )
        .await
        .unwrap()
        .unwrap();
    let mut later = canonical.clone();
    later.add_message(next.to_provider_message().unwrap());
    later
        .session_inbox_admission_mut()
        .record(next.id, next_receipt.generation);
    f.b.save_root_actor_input(&owner, &later, bound, &selected, Arc::new(|_| {}))
        .await
        .unwrap();
    later.set_last_run_status("suspended");
    later.metadata.insert(
        "runtime.suspend_reason".into(),
        "awaiting_clarification".into(),
    );
    f.b.save_finalized_root_actor_runtime(&owner, &mut later, None, Arc::new(|_| {}))
        .await
        .unwrap();
    assert_eq!(
        later
            .session_inbox_admission()
            .unwrap()
            .root_chat_mode_pin
            .as_ref(),
        Some(pin)
    );
    later.metadata.remove("runtime.suspend_reason");
    later.add_message(Message::assistant("Reply under the pinned mode", None));
    later.set_last_run_status("completed");
    f.b.save_finalized_root_actor_runtime(&owner, &mut later, None, Arc::new(|_| {}))
        .await
        .unwrap();
    assert!(
        later
            .session_inbox_admission()
            .unwrap()
            .root_chat_mode_pin
            .as_ref()
            .unwrap()
            .terminal_checkpointed
    );
    assert!(!f.raw.was_admitted(ROOT, &f.input.id).await.unwrap());
    assert_eq!(
        f.b.root_mode_operation(&mode_change).await.unwrap(),
        RootModeOperationDecision::ChatModePinned {
            message_id: f.input.id.clone()
        }
    );
    checkpoint_successor_once(&f, &claim, &activation).await;
    let recovered = f.b.expect_session(ROOT).await;
    assert_eq!(recovered.last_run_status().as_deref(), Some("completed"));
    assert!(matches!(
        f.a.root_mode_operation(&mode_change).await.unwrap(),
        RootModeOperationDecision::Terminal(_)
    ));
    let released = f.b.expect_session(ROOT).await;
    assert!(released
        .session_inbox_admission()
        .unwrap()
        .root_chat_mode_pin
        .is_none());
}

#[tokio::test]
async fn historical_chat_checkpoint_without_ack_recovers_after_a_mode_change() {
    let f = Fixture::new_with_chat_mode(LeaseDuration::seconds(30), true).await;
    let claim = f.claim(LeaseDuration::seconds(20)).await;
    // Recreate the earlier Host's on-disk boundary: an exact Main row and
    // cursor, with the original owned V5 transport and no pin or ACK.
    let old_main = compact_main::serialize_main(&f.candidate(&claim)).unwrap();
    fs::write(f.directory().join("session.json"), old_main)
        .await
        .unwrap();
    let changed =
        f.b.root_mode_operation(&RootModeOperationRequest {
            session_id: ROOT.into(),
            operation_id: format!("0:{}", uuid::Uuid::new_v4()),
            birth_token: f.base.root_mode_birth_token(),
            expected_epoch: 0,
            requested_enabled: true,
            action: RootModeOperationAction::Select,
        })
        .await
        .unwrap();
    assert!(matches!(changed, RootModeOperationDecision::Terminal(_)));
    let current = f.b.expect_session(ROOT).await;
    assert!(current.root_orchestration_only_enabled());

    f.a.save_root_actor_input(&f.owner, &current, f.bound.clone(), &claim, f.publisher())
        .await
        .unwrap();
    let saved = f.b.expect_session(ROOT).await;
    assert!(f.raw.was_admitted(ROOT, &f.input.id).await.unwrap());
    assert!(saved.root_orchestration_only_enabled());
    assert!(saved
        .session_inbox_admission()
        .unwrap()
        .root_chat_mode_pin
        .is_none());
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|message| bamboo_domain::is_matching_session_message(message, &f.input))
            .count(),
        1,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_ack_job_rechecks_expiry_after_wait_and_retains_joint_guards_on_abort() {
    let f = Arc::new(Fixture::new(LeaseDuration::seconds(2)).await);
    let claim = f.claim(LeaseDuration::seconds(5)).await;
    let entered = Arc::new(tokio::sync::Notify::new());
    let pause = Arc::new((StdMutex::new(false), std::sync::Condvar::new()));
    struct ReleaseAck(Arc<(StdMutex<bool>, std::sync::Condvar)>);
    impl Drop for ReleaseAck {
        fn drop(&mut self) {
            *self.0 .0.lock().unwrap() = true;
            self.0 .1.notify_all();
        }
    }
    let release = ReleaseAck(pause.clone());
    let signal = entered.clone();
    let wait = pause.clone();
    let hooked = f
        .raw
        .with_owned_filesystem_hook_for_test(Arc::new(move |event, path| {
            if event == "replace"
                && path
                    .parent()
                    .and_then(Path::file_name)
                    .is_some_and(|name| name == "admitted")
            {
                signal.notify_one();
                let (lock, cv) = &*wait;
                let (released, timeout) = cv
                    .wait_timeout_while(lock.lock().unwrap(), WAIT, |released| !*released)
                    .unwrap();
                if timeout.timed_out() && !*released {
                    return Err(io::Error::other("ACK fixture release timed out"));
                }
            }
            Ok(())
        }));
    let bound =
        f.a.bind_root_actor_inbox(&f.owner, Arc::new(hooked))
            .unwrap();
    let run = f.clone();
    let current = claim.clone();
    let writer = tokio::spawn(async move {
        run.a
            .save_root_actor_input(
                &run.owner,
                &run.candidate(&current),
                bound,
                &current,
                run.publisher(),
            )
            .await
    });
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .unwrap();
    // This is the actual receipt BeforeReplace, after Main/cache publication.
    held(&f);
    writer.abort();
    assert!(writer.await.unwrap_err().is_cancelled());
    held(&f);
    expire(f.root_expires_at).await;
    let other = f.b.clone();
    let claimant = tokio::spawn(async move {
        let now = Utc::now();
        other
            .claim_activation(&ActorActivationClaim::local_for(
                ROOT.into(),
                "run-b".into(),
                "fixture-root-b".into(),
                now,
                LeaseDuration::seconds(30),
            ))
            .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !claimant.is_finished(),
        "B cannot reclaim through a still-running physical checkpoint"
    );
    held(&f);
    drop(release);
    let activation = tokio::time::timeout(WAIT, claimant)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    // Main finished, but the actual expired ACK job must not mint a receipt.
    // The exact typed input remains recoverable in cur.
    assert!(!f.raw.was_admitted(ROOT, &f.input.id).await.unwrap());
    assert_eq!(
        f.publications.lock().unwrap().len(),
        1,
        "cache publication was legal before ACK expiry"
    );
    let canonical = f.b.expect_session(ROOT).await;
    assert_eq!(
        canonical
            .messages
            .iter()
            .filter(|message| bamboo_domain::is_matching_session_message(message, &f.input))
            .count(),
        1
    );
    assert!(canonical
        .session_inbox_admission()
        .unwrap()
        .contains(&f.input.id));
    checkpoint_successor_once(&f, &claim, &activation).await;
}

async fn checkpoint_successor_once(
    f: &Fixture,
    claim: &SessionInboxOwnedClaim,
    activation: &bamboo_domain::ActorActivation,
) {
    assert!(activation.attempt > f.owner.fence.attempt);
    assert!(activation.lease_epoch > f.owner.fence.lease_epoch);
    f.b.start_activation(&activation.fence(), Utc::now())
        .await
        .unwrap();
    let b_owner = RootActorRuntimeWrite {
        fence: activation.fence(),
        created_at: f.base.created_at,
        conversation_generation: f.base.conversation_generation_observation(),
    };
    let raw_b = Arc::new(crate::FileSessionInbox::new(
        f.b.clone(),
        SessionInboxLimits::default(),
    ));
    let b_inbox = f.b.bind_root_actor_inbox(&b_owner, raw_b.clone()).unwrap();
    let request = SessionInboxLeaseRequest {
        consumer: SessionInboxConsumerId::new(),
        now: Utc::now(),
        duration: LeaseDuration::seconds(5),
    };
    let b_claim = b_inbox
        .claim_owned(ROOT, 1, Some("run-b"), &request)
        .await
        .unwrap()
        .remove(0);
    assert!(b_claim.lease.epoch > claim.lease.epoch);
    let b_path = f
        .directory()
        .join("inbox/cur")
        .join(&b_claim.claim.claim_id);
    let before = std::fs::read(&b_path).unwrap();
    assert!(f.bound.release_owned(ROOT, &claim).await.is_err());
    assert!(f.bound.renew_owned(ROOT, &claim, &request).await.is_err());
    assert!(f.bound.ack_owned(ROOT, &claim, Utc::now()).await.is_err());
    assert_eq!(std::fs::read(b_path).unwrap(), before);
    let published = Arc::new(AtomicUsize::new(0));
    let mark = published.clone();
    let mut candidate = f.b.expect_session(ROOT).await;
    if !candidate
        .messages
        .iter()
        .any(|message| bamboo_domain::is_matching_session_message(message, &b_claim.claim.envelope))
    {
        candidate.add_message(b_claim.claim.envelope.to_provider_message().unwrap());
        candidate
            .session_inbox_admission_mut()
            .record(b_claim.claim.envelope.id.clone(), b_claim.claim.generation);
    }
    f.b.save_root_actor_input(
        &b_owner,
        &candidate,
        b_inbox,
        &b_claim,
        Arc::new(move |_| {
            mark.fetch_add(1, Ordering::SeqCst);
        }),
    )
    .await
    .unwrap();
    assert_eq!(published.load(Ordering::SeqCst), 1);
    assert!(raw_b.was_admitted(ROOT, &f.input.id).await.unwrap());
    let durable = f.b.expect_session(ROOT).await;
    assert_eq!(
        durable
            .messages
            .iter()
            .filter(|message| bamboo_domain::is_matching_session_message(message, &f.input))
            .count(),
        1
    );
}

#[tokio::test]
async fn root_chat_mode_team_ack_replays_only_the_exact_input() {
    use bamboo_domain::{RootChatModePrecondition, SessionMessageBody, SessionMessageId};
    let mut f = Fixture::new(LeaseDuration::minutes(1)).await;
    let initial = f.claim(LeaseDuration::seconds(5)).await;
    f.checkpoint(&initial).await.unwrap();
    f.base = f.a.expect_session(ROOT).await;
    let mode = RootChatModePrecondition {
        root_orchestration_prompt: Some(false),
        birth_token: f.base.root_mode_birth_token(),
        epoch: f.base.root_mode_transition_epoch,
        tool_authority_revision: f.base.root_tool_authority_revision,
    };
    let policy = SessionActivationPolicy::RespectSpecificWait;
    let mut input = SessionMessageEnvelope::user_input(ROOT, "Split the work");
    let SessionMessageBody::Content(content) = &mut input.body else {
        unreachable!()
    };
    content.root_orchestration_prompt = Some(true);
    let receipt = f
        .raw
        .deliver_with_root_chat_mode(&input, policy, &mode)
        .await
        .unwrap();
    f.input = input.clone();
    let claim = f.claim(LeaseDuration::seconds(5)).await;
    // The Host applies this choice when preparing its checkpoint candidate.
    f.base.set_root_orchestration_prompt_enabled(true);
    f.checkpoint(&claim).await.unwrap();
    let cold = crate::FileSessionInbox::new(f.b.clone(), SessionInboxLimits::default());
    assert!(cold.was_admitted(ROOT, &input.id).await.unwrap());
    assert!(f
        .b
        .expect_session(ROOT)
        .await
        .root_orchestration_prompt_enabled());
    assert_eq!(
        cold.deliver_with_root_chat_mode(&input, policy, &mode)
            .await
            .unwrap(),
        receipt
    );
    let mut changed = input.clone();
    let SessionMessageBody::Content(content) = &mut changed.body else {
        unreachable!()
    };
    content.root_orchestration_prompt = Some(false);
    let mut new_id = input.clone();
    new_id.id = SessionMessageId::parse("a-different-message").unwrap();
    for candidate in [&changed, &new_id] {
        assert!(matches!(
            cold.deliver_with_root_chat_mode(candidate, policy, &mode)
                .await,
            Err(SessionInboxError::RootChatModeConflict)
        ));
    }
    for stale in [
        RootChatModePrecondition {
            epoch: mode.epoch + 1,
            ..mode.clone()
        },
        RootChatModePrecondition {
            birth_token: "a".repeat(64),
            ..mode.clone()
        },
        RootChatModePrecondition {
            tool_authority_revision: mode.tool_authority_revision + 1,
            ..mode.clone()
        },
    ] {
        assert!(matches!(
            cold.deliver_with_root_chat_mode(&input, policy, &stale)
                .await,
            Err(SessionInboxError::RootChatModeConflict)
        ));
    }
    let backlog = cold.inspect(ROOT).await.unwrap();
    assert_eq!(backlog.generation, receipt.generation);
    assert_eq!(backlog.pending + backlog.claimed, 0);
}

#[tokio::test]
async fn root_receipt_claim_uses_current_writer_run_and_existing_checkpoint_ack() {
    let f = Fixture::new(LeaseDuration::seconds(30)).await;
    let selected = bamboo_domain::SessionInboxReceipt {
        id: f.input.id.clone(),
        generation: 1,
    };
    let now = Utc::now();
    let request = SessionInboxLeaseRequest {
        consumer: SessionInboxConsumerId::new(),
        now,
        duration: LeaseDuration::seconds(5),
    };
    for run in [None, Some("another-run")] {
        assert!(f
            .bound
            .claim_owned_receipt(ROOT, &selected, run, &request)
            .await
            .is_err());
    }
    f.assert_unadmitted().await;
    let claim = f
        .bound
        .claim_owned_receipt(ROOT, &selected, Some("run-a"), &request)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claim.claim.envelope, f.input);
    assert!(claim.lease.expires_at <= f.root_expires_at);
    f.checkpoint(&claim).await.unwrap();
    assert!(f.raw.was_admitted(ROOT, &selected.id).await.unwrap());
    assert_eq!(f.publications.lock().unwrap().len(), 1);
    assert!(f
        .bound
        .claim_owned_receipt(ROOT, &selected, Some("run-a"), &request)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn root_receipt_claim_rejects_stale_actor_and_lease_beyond_actor_deadline() {
    let f = Fixture::new(LeaseDuration::seconds(30)).await;
    let selected = bamboo_domain::SessionInboxReceipt {
        id: f.input.id.clone(),
        generation: 1,
    };
    let now = Utc::now();
    let overlong = SessionInboxLeaseRequest {
        consumer: SessionInboxConsumerId::new(),
        now,
        duration: LeaseDuration::minutes(1),
    };
    assert!(f
        .bound
        .claim_owned_receipt(ROOT, &selected, Some("run-a"), &overlong)
        .await
        .is_err());
    f.a.finish_activation(
        &f.owner.fence,
        Utc::now(),
        bamboo_domain::ActorActivationFinish::Cancelled,
    )
    .await
    .unwrap();
    let request = SessionInboxLeaseRequest {
        duration: LeaseDuration::seconds(5),
        ..overlong
    };
    assert!(f
        .bound
        .claim_owned_receipt(ROOT, &selected, Some("run-a"), &request)
        .await
        .is_err());
    f.assert_unadmitted().await;
    let backlog = f.raw.inspect(ROOT).await.unwrap();
    assert_eq!((backlog.pending, backlog.claimed), (1, 0));
}

#[tokio::test]
async fn incremental_active_root_is_readable_before_and_after_background_snapshot() -> io::Result<()>
{
    let f = Fixture::new(LeaseDuration::minutes(2)).await;
    let path = f.directory().join("session.json");
    let mut session = f.base.clone();
    let mut run = bamboo_domain::AgentRuntimeState::new("run-a");
    run.status = bamboo_domain::AgentStatusState::Running;
    session.agent_runtime_state = Some(run);
    for i in 0..3 {
        session.add_message(Message::assistant(format!("checkpoint {i}"), None));
        session.metadata.insert("live-round".into(), i.to_string());
        f.a.save_root_actor_runtime(&f.owner, &session, false, f.publisher())
            .await?;
        let stored = std::fs::read(&path)?;
        assert!(stored.contains(&0));
        if i == 2 {
            let marker = std::fs::read(f.directory().join(RUNTIME_SIDECAR_FILE))?;
            assert!(joint_runtime::linked(&marker), "expected joint transaction");
            let mut wrong = session.clone();
            wrong.agent_runtime_state.as_mut().unwrap().run_id = "another run".into();
            assert!(joint_runtime::project(&wrong, &marker).is_err());
            assert_eq!(
                f.b.read_runtime_sidecar(ROOT).await?.unwrap().metadata["live-round"],
                "2"
            );
        }
        let loaded = f.b.load_session(ROOT).await?.unwrap();
        assert_eq!(loaded.metadata["live-round"], i.to_string());
        assert_eq!(loaded.messages.len(), session.messages.len());
        assert_eq!(
            loaded.messages.last().unwrap().content,
            format!("checkpoint {i}")
        );
    }
    let before = cold_main::read(&path).await?;
    f.a.flush_search_index().await;
    assert!(!std::fs::read(&path)?.contains(&0));
    assert_eq!(cold_main::read(&path).await?, before);
    assert!(!joint_runtime::linked(&std::fs::read(
        f.directory().join(RUNTIME_SIDECAR_FILE)
    )?));
    let reopened = SessionStoreV2::new(f.a.bamboo_home_dir.clone()).await?;
    assert_eq!(
        reopened.load_session(ROOT).await?.unwrap().messages.len(),
        4
    );
    let side = f.directory().join(RUNTIME_SIDECAR_FILE);
    let valid = std::fs::read(&side)?;
    for broken in [b"\0BRT".as_slice(), b"\0BRT9[]"] {
        std::fs::write(&side, broken)?;
        let result = reopened.read_runtime_sidecar(ROOT).await;
        std::fs::write(&side, &valid)?;
        assert!(matches!(result, Err(e) if e.kind() == io::ErrorKind::InvalidData));
    }
    Ok(())
}

#[tokio::test]
async fn root_input_observation_only_elides_an_empty_initialized_queue() {
    let f = Fixture::new(LeaseDuration::minutes(2)).await;
    let empty = || async {
        f.a.inspect_root_input(&f.owner, f.bound.as_ref())
            .await
            .unwrap()
            .1
    };
    assert!(!empty().await, "pending input");
    let claim = f.claim(LeaseDuration::seconds(15)).await;
    assert!(!empty().await, "leased input");
    f.checkpoint(&claim).await.unwrap();
    assert!(empty().await);
    assert!(
        !f.a.inspect_root_input(&f.owner, f.raw.as_ref())
            .await
            .unwrap()
            .1
    );
    let dir = f.directory().join("inbox");
    let watermark = dir.join("interrupt-generation");
    let original = std::fs::read(&watermark).unwrap();
    std::fs::write(&watermark, b"0").unwrap();
    assert!(!empty().await, "incomplete upgrade");
    std::fs::write(&watermark, original).unwrap();
    let unknown = dir.join("cur/unknown");
    std::fs::write(&unknown, b"?").unwrap();
    assert!(!empty().await);
    std::fs::remove_file(unknown).unwrap();
    let lock = std::fs::File::options()
        .read(true)
        .write(true)
        .open(dir.join(".session-inbox.lock"))
        .unwrap();
    fs2::FileExt::lock_exclusive(&lock).unwrap();
    assert!(!tokio::time::timeout(WAIT, empty()).await.unwrap());
    drop(lock);
    assert!(empty().await);
    let other = crate::FileSessionInbox::new(f.b.clone(), SessionInboxLimits::default());
    let next = SessionMessageEnvelope::user_input(ROOT, "from another store");
    let delivery = other.deliver(&next).await.unwrap();
    assert!(!empty().await);
    // Physical presence alone never authorizes activation.
    assert!(f
        .bound
        .claim_root_input(ROOT, "run-a", None, &SessionInboxConsumerId::new())
        .await
        .unwrap()
        .is_none());
    other
        .mark_activation_eligible(
            ROOT,
            delivery.generation,
            SessionActivationPolicy::InterruptSpecificWait,
        )
        .await
        .unwrap();
    assert!(!empty().await);
    let claimed = f
        .bound
        .claim_root_input(ROOT, "run-a", None, &SessionInboxConsumerId::new())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.claim.envelope, next);
}

#[tokio::test]
async fn root_input_observation_rejects_superseded_owner_even_when_empty() {
    let f = Fixture::new(LeaseDuration::minutes(2)).await;
    let claim = f.claim(LeaseDuration::seconds(15)).await;
    f.checkpoint(&claim).await.unwrap();
    let mut stale = f.owner.clone();
    stale.fence.attempt += 1;
    let inbox = f.a.bind_root_actor_inbox(&stale, f.raw.clone()).unwrap();
    assert!(f
        .a
        .inspect_root_input(&stale, inbox.as_ref())
        .await
        .is_err());
}

#[tokio::test]
async fn cancelled_root_input_observation_never_claims_or_blocks_the_next_reader() {
    let f = Fixture::new(LeaseDuration::minutes(2)).await;
    let guard =
        f.a.acquire_session_write_lock(ROOT, SaveKind::Full)
            .await
            .unwrap();
    {
        let blocked = f.a.inspect_root_input(&f.owner, f.bound.as_ref());
        assert!(tokio::time::timeout(Duration::from_millis(30), blocked)
            .await
            .is_err());
    }
    drop(guard);
    let (_, empty) = tokio::time::timeout(WAIT, f.a.inspect_root_input(&f.owner, f.bound.as_ref()))
        .await
        .unwrap()
        .unwrap();
    assert!(!empty);
    f.assert_unadmitted().await;
    let claim = f.claim(LeaseDuration::seconds(15)).await;
    f.checkpoint(&claim).await.unwrap();
    assert!(
        f.a.inspect_root_input(&f.owner, f.bound.as_ref())
            .await
            .unwrap()
            .1
    );
}

#[tokio::test]
async fn root_input_observation_is_bound_but_a_claim_still_rejects_ambiguous_placement(
) -> io::Result<()> {
    let f = Fixture::new(LeaseDuration::minutes(2)).await;
    let claim = f.claim(LeaseDuration::seconds(15)).await;
    f.checkpoint(&claim).await?;
    let next = SessionMessageEnvelope::user_input(ROOT, "second");
    let duplicate = f.a.sessions_dir.join("other").join("children").join(ROOT);
    std::fs::create_dir_all(&duplicate)?;
    let main = duplicate.join("session.json");
    std::fs::write(&main, b"{}")?;
    // No global lookup is needed to observe an empty, already bound queue.
    assert!(
        f.a.inspect_root_input(&f.owner, f.bound.as_ref())
            .await
            .unwrap()
            .1
    );
    assert!(f.a.inspect_actor(ROOT).await.is_err());
    std::fs::remove_file(&main)?;
    f.raw.deliver(&next).await.unwrap();
    std::fs::write(main, b"{}")?;
    assert!(f
        .a
        .inspect_root_input(&f.owner, f.bound.as_ref())
        .await
        .is_err());
    Ok(())
}

#[tokio::test]
async fn root_input_observation_never_recreates_missing_authority() -> io::Result<()> {
    let f = Fixture::new(LeaseDuration::minutes(2)).await;
    let claim = f.claim(LeaseDuration::seconds(15)).await;
    f.checkpoint(&claim).await?;
    let marker = f.directory().join("actor-authority.initialized.json");
    std::fs::remove_file(&marker)?;
    assert!(f
        .a
        .inspect_root_input(&f.owner, f.bound.as_ref())
        .await
        .is_err());
    assert!(!marker.exists());
    Ok(())
}

#[tokio::test]
async fn root_input_observation_refreshes_each_control_revision_even_when_empty() {
    let f = Fixture::new(LeaseDuration::minutes(2)).await;
    let claim = f.claim(LeaseDuration::seconds(15)).await;
    f.checkpoint(&claim).await.unwrap();
    let mut current = f.b.expect_session(ROOT).await;
    for title in ["first live update", "second live update"] {
        current.title = title.into();
        current.metadata_version += 1;
        f.b.save_runtime_state(&current).await.unwrap();
        let (observed, _) =
            f.a.inspect_root_input(&f.owner, f.bound.as_ref())
                .await
                .unwrap();
        assert_eq!(
            observed.actor.observed_metadata_version,
            current.metadata_version
        );
    }
    assert!(
        f.a.inspect_root_input(&f.owner, f.bound.as_ref())
            .await
            .unwrap()
            .1
    );
    current.metadata_version += 2;
    f.b.save_runtime_state(&current).await.unwrap();
    assert!(matches!(
        f.a.inspect_root_input(&f.owner, f.bound.as_ref()).await,
        Err(bamboo_domain::ActorDirectoryError::ProjectTransitionBlocked)
    ));
}

#[tokio::test]
async fn empty_root_turn_checks_the_current_pair_and_never_consumes_input() -> io::Result<()> {
    let f = Fixture::new(LeaseDuration::minutes(2)).await;
    let observe = || f.a.observe_empty_root_turn(&f.owner, f.bound.as_ref());
    let controls = || f.a.observe_root_turn_controls(&f.owner, f.bound.as_ref());
    assert!(!controls().await.unwrap().unwrap().1.inbox_empty);
    assert!(observe().await.unwrap().is_none());
    let claim = f.claim(LeaseDuration::seconds(15)).await;
    assert!(!controls().await.unwrap().unwrap().1.inbox_empty);
    assert!(observe().await.unwrap().is_none());
    f.checkpoint(&claim).await?;
    assert!(f
        .a
        .observe_root_turn_controls(&f.owner, f.raw.as_ref())
        .await
        .unwrap()
        .is_none());
    assert!(f
        .a
        .observe_empty_root_turn(&f.owner, f.raw.as_ref())
        .await
        .unwrap()
        .is_none());
    let (_, latest) = observe().await.unwrap().unwrap();
    let mut disk = f.b.load_session(ROOT).await?.unwrap();
    assert_eq!(serde_json::to_value(&latest)?, serde_json::to_value(&disk)?);
    let (_, projected) = controls().await.unwrap().unwrap();
    assert!(projected.inbox_empty);
    assert_eq!(
        serde_json::to_value(projected.session)?,
        serde_json::to_value(disk.clone_without_transcript())?
    );

    disk.metadata_version += 1;
    disk.title = "changed during a tool".into();
    f.b.save_runtime_state(&disk).await?;
    assert!(controls().await.unwrap().is_none());
    assert!(
        observe().await.unwrap().is_none(),
        "directory must advance the control revision"
    );
    f.a.inspect_actor(ROOT).await.unwrap();
    let (entry, updated) = observe().await.unwrap().unwrap();
    assert_eq!(updated.title, disk.title);
    assert_eq!(entry.actor.observed_metadata_version, disk.metadata_version);
    assert_eq!(
        controls().await.unwrap().unwrap().1.session.title,
        disk.title
    );

    let proof = f
        .directory()
        .join(root_context::ROOT_TOOL_AUTHORITY_PROOF_FILE);
    let original = std::fs::read(&proof)?;
    std::fs::write(&proof, b"{}")?;
    assert!(controls().await.is_err());
    assert!(
        observe().await.is_err(),
        "actor ownership alone cannot grant tools"
    );
    assert_eq!(std::fs::read(&proof)?, b"{}");
    std::fs::write(&proof, original)?;
    let next = SessionMessageEnvelope::user_input(ROOT, "next");
    f.raw.deliver(&next).await.unwrap();
    assert!(observe().await.unwrap().is_none());
    assert!(observe().await.unwrap().is_none());
    assert!(!controls().await.unwrap().unwrap().1.inbox_empty);
    assert_eq!(f.raw.inspect(ROOT).await.unwrap().pending, 1);
    // A metadata revision gap normally requests a fallback. Revocation
    // must still fail the observation first, even with pending input.
    disk.metadata_version += 1;
    f.b.save_runtime_state(&disk).await?;
    assert!(controls().await.unwrap().is_none());
    assert!(f.b.revoke_root_lifetime(ROOT).await?);
    assert!(controls().await.is_err());
    assert!(observe().await.is_err());
    Ok(())
}

#[tokio::test]
async fn running_checkpoint_rechecks_owner_proof_and_revocation_before_publication(
) -> io::Result<()> {
    let f = Fixture::new(LeaseDuration::minutes(2)).await;
    let mut live = f.base.clone();
    let mut run = bamboo_domain::AgentRuntimeState::new("run-a");
    run.status = bamboo_domain::AgentStatusState::Running;
    live.agent_runtime_state = Some(run);
    live.add_message(Message::assistant("private until confirmed", None));
    let main = f.directory().join("session.json");
    let bytes = std::fs::read(&main)?;
    let proof = f
        .directory()
        .join(root_context::ROOT_TOOL_AUTHORITY_PROOF_FILE);
    let original = std::fs::read(&proof)?;
    let mut stale = f.owner.clone();
    stale.fence.lease_epoch += 1;
    for case in 0..3 {
        let owner = match case {
            0 => &stale,
            1 => {
                std::fs::write(&proof, b"{}")?;
                &f.owner
            }
            _ => {
                std::fs::write(&proof, &original)?;
                assert!(f.b.revoke_root_lifetime(ROOT).await?);
                &f.owner
            }
        };
        let mut candidate = live.clone();
        let bound = crate::session_merge::LockedSessionStore::new(f.a.clone())
            .bind_root_actor_writer(owner.clone(), f.publisher())?;
        assert!(bound
            .checkpoint_runtime_session(&mut candidate)
            .await
            .is_err());
        assert_eq!(
            serde_json::to_value(&candidate)?,
            serde_json::to_value(&live)?
        );
        assert_eq!(std::fs::read(&main)?, bytes);
        assert!(f.publications.lock().unwrap().is_empty());
    }
    Ok(())
}

struct Heartbeat;
#[async_trait::async_trait]
impl bamboo_domain::RootActorHeartbeat for Heartbeat {
    async fn renew_if_due(&self) -> Result<(), bamboo_domain::ActorDirectoryError> {
        Ok(())
    }
}

#[tokio::test]
async fn root_turn_controls_preserve_main_cursor_and_recheck_both_histories() -> io::Result<()> {
    use bamboo_domain::session::provider_transcript::{ProviderFamily, ProviderProtocol};
    let f = Fixture::new(LeaseDuration::minutes(2)).await;
    let claim = f.claim(LeaseDuration::seconds(15)).await;
    f.checkpoint(&claim).await?;
    let heartbeat: Arc<dyn bamboo_domain::RootActorHeartbeat> = Arc::new(Heartbeat);
    let _registration =
        f.a.register_root_heartbeat(&f.owner, Arc::downgrade(&heartbeat));
    let mut live = f.b.load_session(ROOT).await?.unwrap();
    let mut run = bamboo_domain::AgentRuntimeState::new("run-a");
    run.status = bamboo_domain::AgentStatusState::Running;
    run.set_permission_mode(bamboo_domain::SessionPermissionMode::Auto);
    live.agent_runtime_state = Some(run);
    let family = ProviderFamily::OpenAi;
    let protocol = ProviderProtocol::OpenAiResponsesV1;
    live.activate_provider_transcript_route(family, protocol, &"a".repeat(64))
        .unwrap();
    let message = Message::assistant("large answer".repeat(9000), None);
    let anchor = message.id.clone();
    live.add_message(message);
    let items = super::actor_transcript_tests::items(family, "native-answer");
    live.append_provider_transcript_group(anchor, None, items)
        .unwrap();
    f.a.save_root_actor_runtime(&f.owner, &live, false, f.publisher())
        .await?;
    let controls = || f.a.observe_root_turn_controls(&f.owner, f.bound.as_ref());
    for _ in 0..2 {
        let (_, projected) = controls().await.unwrap().unwrap();
        let (_, full) =
            f.a.observe_empty_root_turn(&f.owner, f.bound.as_ref())
                .await
                .unwrap()
                .unwrap();
        assert!(projected.inbox_empty);
        assert!(
            projected.session.messages.is_empty()
                && projected.session.provider_transcript.is_empty()
        );
        assert!(projected
            .session
            .session_inbox_admission()
            .unwrap()
            .contains(&f.input.id));
        assert_eq!(full.messages.len(), live.messages.len());
        assert_eq!(full.provider_transcript, live.provider_transcript);
        assert_eq!(
            serde_json::to_value(projected.session)?,
            serde_json::to_value(full.clone_without_transcript())?
        );
    }
    f.a.flush_search_index().await;
    for marker in ["original Root transcript", "native-answer-call"] {
        let (path, mut bytes, offset) = std::fs::read_dir(f.directory())?
            .filter_map(Result::ok)
            .filter(|entry| history_log::is_log(&entry.file_name().to_string_lossy()))
            .find_map(|entry| {
                let bytes = std::fs::read(entry.path()).ok()?;
                let offset = memchr::memmem::find(&bytes, marker.as_bytes())?;
                Some((entry.path(), bytes, offset))
            })
            .expect("committed history row");
        assert!(controls().await.unwrap().unwrap().1.inbox_empty);
        bytes[offset] ^= 1;
        std::fs::write(&path, &bytes)?;
        assert!(controls().await.is_err(), "same-size edit of {marker}");
        bytes[offset] ^= 1;
        std::fs::write(path, bytes)?;
    }
    assert!(controls().await.unwrap().unwrap().1.inbox_empty);
    Ok(())
}

#[tokio::test]
async fn registered_root_shares_only_validated_main_during_one_activation() -> io::Result<()> {
    let f = Fixture::new(LeaseDuration::minutes(2)).await;
    let heartbeat: Arc<dyn bamboo_domain::RootActorHeartbeat> = Arc::new(Heartbeat);
    let registration =
        f.a.register_root_heartbeat(&f.owner, Arc::downgrade(&heartbeat));
    let mut live = f.base.clone();
    let mut run = bamboo_domain::AgentRuntimeState::new("run-a");
    run.status = bamboo_domain::AgentStatusState::Running;
    run.set_permission_mode(bamboo_domain::SessionPermissionMode::Auto);
    live.agent_runtime_state = Some(run);
    live.add_message(Message::assistant("confirmed", None));
    bamboo_domain::RootCheckpointWriter::checkpoint_running_root(
        f.a.as_ref(),
        &f.owner,
        Box::new(live),
        f.publisher(),
    )
    .await?;
    let path = f.directory().join("session.json");
    assert!(std::fs::read(&path)?.contains(&0));
    let proof = |owner| f.a.root_executions.proof(f.directory(), owner).main_proof();
    let snapshot = proof(&f.owner).snapshot(&path)?;
    assert_eq!(snapshot.messages.last().unwrap().content, "confirmed");
    assert!(proof(&f.owner).fields(&path)?.messages.is_empty());
    let runtime = f.directory().join(RUNTIME_SIDECAR_FILE);
    let marker = joint_runtime::reference(&snapshot)?.unwrap();
    std::fs::write(&runtime, &marker)?;
    f.a.publish_root_observation_usage(
        &f.owner,
        bamboo_domain::ProviderModelCallUsage {
            call_id: uuid::Uuid::new_v4(),
            provider_id: None,
            model_id: None,
            status: bamboo_domain::ModelCallStatus::Success,
            usage: bamboo_domain::ProviderUsageEvidence::Unavailable,
        },
    )
    .await?;
    let control =
        f.a.load_tool_control_plane(ROOT, Some(&f.owner))
            .await?
            .unwrap();
    let plain = f.b.load_runtime_control_plane(ROOT).await?.unwrap();
    assert_eq!(
        serde_json::to_value(control.as_ref())?,
        serde_json::to_value(&plain)?
    );

    // A receipt can precede a control-only edit. The same active Main proof
    // must never hide a changed Runtime or a damaged link.
    assert_eq!(
        plain
            .agent_runtime_state
            .as_ref()
            .unwrap()
            .effective_permission_mode(),
        bamboo_domain::SessionPermissionMode::Auto
    );
    let mut updated = plain;
    updated
        .agent_runtime_state
        .as_mut()
        .unwrap()
        .set_permission_mode(bamboo_domain::SessionPermissionMode::Default);
    std::fs::write(&runtime, serde_json::to_vec(&updated)?)?;
    let current =
        f.a.load_tool_control_plane(ROOT, Some(&f.owner))
            .await?
            .unwrap();
    assert_eq!(
        current
            .agent_runtime_state
            .as_ref()
            .unwrap()
            .effective_permission_mode(),
        bamboo_domain::SessionPermissionMode::Default
    );
    // The old immutable view is still available but has no authority
    // over the next observation, even with the same activation and Main.
    assert_eq!(
        control
            .agent_runtime_state
            .as_ref()
            .unwrap()
            .effective_permission_mode(),
        bamboo_domain::SessionPermissionMode::Auto
    );
    let proof_path = f
        .directory()
        .join(root_context::ROOT_TOOL_AUTHORITY_PROOF_FILE);
    let bytes = std::fs::read(&proof_path)?;
    std::fs::write(&proof_path, b"{}")?;
    assert!(f
        .a
        .load_tool_control_plane(ROOT, Some(&f.owner))
        .await
        .is_err());
    std::fs::write(&proof_path, bytes)?;
    std::fs::write(&runtime, b"\0invalid")?;
    assert!(f
        .a
        .load_tool_control_plane(ROOT, Some(&f.owner))
        .await
        .is_err());
    let mut stale = f.owner.clone();
    stale.fence.run_id.push_str("-other");
    assert!(!proof(&stale).fields(&path)?.messages.is_empty());
    drop(registration);
    assert!(!proof(&f.owner).fields(&path)?.messages.is_empty());
    Ok(())
}
