use super::*;
use bamboo_domain::{
    AdmissionGate, Session, SessionChildOutcome, SessionMessageBody, SessionMessageContent,
    SessionMessageKind, SessionRuntimeInstruction, Storage,
};
use tempfile::TempDir;

async fn fixture() -> (TempDir, Arc<SessionStoreV2>, FileSessionInbox) {
    let temp = TempDir::new().unwrap();
    let store = SessionStoreV2::shared_for_test(temp.path()).await;
    store
        .save_session(&Session::new("parent", "model"))
        .await
        .unwrap();
    let inbox = FileSessionInbox::new(store.clone(), SessionInboxLimits::default());
    (temp, store, inbox)
}

async fn reopen(temp: &TempDir) -> FileSessionInbox {
    let store = SessionStoreV2::shared_for_test(temp.path()).await;
    FileSessionInbox::new(store, SessionInboxLimits::default())
}

async fn only_pending_transport(dir: &Path) -> PathBuf {
    let mut entries = tokio::fs::read_dir(dir.join("new")).await.unwrap();
    let path = entries.next_entry().await.unwrap().unwrap().path();
    assert!(entries.next_entry().await.unwrap().is_none());
    path
}

fn root_chat_mode(root: &Session) -> bamboo_domain::RootChatModePrecondition {
    bamboo_domain::RootChatModePrecondition {
        birth_token: root.root_mode_birth_token(),
        epoch: root.root_mode_transition_epoch,
        tool_authority_revision: root.root_tool_authority_revision,
        root_orchestration_prompt: None,
    }
}

#[tokio::test]
async fn task_retry_checks_snapshot_and_idle_inbox_under_the_root_writer() {
    use bamboo_domain::{
        AgentRuntimeState, SessionPermissionMode, TaskItem, TaskItemStatus, TaskList,
        TaskRequestGuard,
    };
    let (_temp, store, inbox) = fixture().await;
    let mut root = store.expect_session("parent").await;
    root.agent_runtime_state = Some(AgentRuntimeState::new("idle-run"));
    root.set_task_list(TaskList {
        session_id: root.id.clone(),
        title: "Plan".into(),
        created_at: root.created_at,
        updated_at: root.created_at,
        items: vec![TaskItem::new(
            "step".into(),
            "Check".into(),
            TaskItemStatus::Blocked,
        )],
    });
    root.set_task_list_version_meta("4");
    store.save_session(&root).await.unwrap();
    let root = store.expect_session("parent").await;
    let reviewed = TaskRequestGuard::capture(&root).unwrap();
    let input = SessionMessageEnvelope::user_input(&root.id, "retry step");
    let mut changed = root.clone();
    changed
        .agent_runtime_state
        .as_mut()
        .unwrap()
        .set_permission_mode(SessionPermissionMode::Bypass);
    store.save_runtime_state(&changed).await.unwrap();
    assert!(matches!(
        inbox.deliver_task_retry(&input, &reviewed).await,
        Err(SessionInboxError::RootChatModeConflict)
    ));
    let current = store.expect_session("parent").await;
    let newer = TaskRequestGuard::capture(&current).unwrap();
    assert_ne!(reviewed, newer);
    changed = current;
    changed.task_list.as_mut().unwrap().items[0].description = "different target".into();
    assert!(!newer.matches(&changed));
    changed.set_task_list_version_meta("5");
    store.save_runtime_state(&changed).await.unwrap();
    assert!(matches!(
        inbox.deliver_task_retry(&input, &newer).await,
        Err(SessionInboxError::RootChatModeConflict)
    ));
    assert_eq!(inbox.inspect(&root.id).await.unwrap().generation, 0);
    let current = store.expect_session("parent").await;
    let latest = TaskRequestGuard::capture(&current).unwrap();
    let accepted = inbox.deliver_task_retry(&input, &latest).await.unwrap();
    assert_eq!(accepted.id, input.id);
    let next = SessionMessageEnvelope::user_input(&root.id, "another retry");
    assert!(matches!(
        inbox.deliver_task_retry(&next, &latest).await,
        Err(SessionInboxError::RootChatModeConflict)
    ));
    assert_eq!(inbox.inspect(&root.id).await.unwrap().pending, 1);
}

#[tokio::test]
async fn root_chat_mode_receipt_replays_its_checked_version_after_reopen() {
    let (temp, store, inbox) = fixture().await;
    let root = store.expect_session("parent").await;
    let mode = root_chat_mode(&root);
    let policy = SessionActivationPolicy::RespectSpecificWait;
    let envelope = SessionMessageEnvelope::user_input(&root.id, "Mode checked input");
    for stale in [
        bamboo_domain::RootChatModePrecondition {
            root_orchestration_prompt: Some(true),
            ..mode.clone()
        },
        bamboo_domain::RootChatModePrecondition {
            epoch: mode.epoch + 1,
            ..mode.clone()
        },
        bamboo_domain::RootChatModePrecondition {
            tool_authority_revision: mode.tool_authority_revision + 1,
            ..mode.clone()
        },
    ] {
        assert!(matches!(
            inbox
                .deliver_with_root_chat_mode(&envelope, policy, &stale)
                .await,
            Err(SessionInboxError::RootChatModeConflict)
        ));
    }
    assert_eq!(inbox.inspect(&root.id).await.unwrap().generation, 0);
    let receipt = inbox
        .deliver_with_root_chat_mode(&envelope, policy, &mode)
        .await
        .unwrap();
    let cold = reopen(&temp).await;
    assert_eq!(
        cold.deliver_with_root_chat_mode(&envelope, policy, &mode)
            .await
            .unwrap(),
        receipt
    );
    let dir = cold.inbox_dir(&root.id).await.unwrap();
    let mut queue = tokio::fs::read_dir(dir.join("new")).await.unwrap();
    let entry = queue.next_entry().await.unwrap().unwrap();
    let bytes = tokio::fs::read(entry.path()).await.unwrap();
    let (stored, _) = FileSessionInbox::decode_owned_wrapper(&bytes).unwrap();
    let intent = FileSessionInbox::activation_intent(&stored.body)
        .unwrap()
        .unwrap();
    assert_eq!(intent.root_chat_mode(), Some(&mode));
    assert_eq!(intent.policy().unwrap(), policy);
    assert_eq!(
        serde_json::from_value::<SessionMessageEnvelope>(stored.body).unwrap(),
        envelope
    );
    assert!(queue.next_entry().await.unwrap().is_none());
    assert_eq!(cold.inspect(&root.id).await.unwrap().pending, 1);
}

#[tokio::test]
async fn root_chat_mode_excludes_an_independent_mode_writer_through_inbox_publication() {
    use bamboo_domain::{
        RootModeOperationAction, RootModeOperationDecision, RootModeOperationRequest,
    };
    use std::sync::{mpsc, Mutex};
    use std::time::Duration;

    let (temp, store, inbox) = fixture().await;
    let second = SessionStoreV2::shared_for_test(temp.path()).await;
    let root = store.expect_session("parent").await;
    let mode = root_chat_mode(&root);
    let input = SessionMessageEnvelope::user_input(&root.id, "Already composed");
    let policy = SessionActivationPolicy::RespectSpecificWait;
    let (notice, arrived) = tokio::sync::oneshot::channel();
    let (release, paused) = mpsc::channel();
    let pause = Mutex::new(Some((notice, paused)));
    let guarded = inbox.with_owned_filesystem_hook_for_test(Arc::new(move |phase, _| {
        if phase == "maildir_replace" {
            if let Some((notice, paused)) = pause.lock().unwrap().take() {
                let _ = notice.send(());
                paused
                    .recv_timeout(Duration::from_secs(10))
                    .map_err(std::io::Error::other)?;
            }
        }
        Ok(())
    }));
    let expected = mode.clone();
    let delivery = tokio::spawn(async move {
        guarded
            .deliver_with_root_chat_mode(&input, policy, &expected)
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), arrived)
        .await
        .unwrap()
        .unwrap();
    let operation = RootModeOperationRequest {
        session_id: root.id.clone(),
        operation_id: format!("{}:{}", mode.epoch, uuid::Uuid::new_v4()),
        birth_token: mode.birth_token.clone(),
        expected_epoch: mode.epoch,
        requested_enabled: true,
        action: RootModeOperationAction::Select,
    };
    let mode_store = second.clone();
    let select = tokio::spawn(async move { mode_store.root_mode_operation(&operation).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        while second.persistence_metrics().waiting_saves == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("mode selection must contend while the Inbox publication holds the writer");
    assert!(!select.is_finished());
    release.send(()).unwrap();
    assert_eq!(delivery.await.unwrap().unwrap().generation, 1);
    assert!(matches!(
        select.await.unwrap().unwrap(),
        RootModeOperationDecision::Terminal(_)
    ));
    let late = SessionMessageEnvelope::user_input(&root.id, "Arrives after the mode change");
    assert!(matches!(
        inbox
            .deliver_with_root_chat_mode(&late, policy, &mode)
            .await,
        Err(SessionInboxError::RootChatModeConflict)
    ));
    assert_eq!(inbox.inspect(&root.id).await.unwrap().generation, 1);
}

fn peer_envelope(source: &str, target: &str) -> SessionMessageEnvelope {
    let mut envelope = SessionMessageEnvelope::user_input(target, "peer feedback");
    envelope.source = SessionMessageSource::Session {
        session_id: source.into(),
    };
    envelope.kind = SessionMessageKind::PeerMessage;
    envelope.thread_id = Some("peer-thread".into());
    envelope.correlation_id = Some("peer-operation".into());
    envelope
}

#[tokio::test]
async fn peer_admission_preserves_legacy_lineage_precise_intent_and_ack_retry() {
    let (_temp, store, inbox) = fixture().await;
    let parent = store.expect_session("parent").await;
    // Existing owned-tree membership accepts a legacy child without this witness.
    let child = Session::new_child("a-child", "parent", "model", "child");
    assert!(child.parent_created_at.is_none());
    store.save_session(&child).await.unwrap();
    let source = bamboo_domain::ActorSession::from_session(&child).unwrap();
    let target = bamboo_domain::ActorSession::from_session(&parent).unwrap();
    let staged = staged_child();
    inbox.deliver(&staged).await.unwrap();
    let envelope = peer_envelope(&child.id, &parent.id);
    let receipt = inbox
        .deliver_peer_message(&envelope, &source, &target, None)
        .await
        .unwrap();
    assert_eq!(
        inbox
            .deliver_peer_message(&envelope, &source, &target, None)
            .await
            .unwrap(),
        receipt
    );
    let claims = inbox.claim("parent", 128).await.unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].envelope, envelope);
    assert_eq!(
        claims[0].activation_policy,
        SessionActivationPolicy::InterruptSpecificWait
    );
    inbox.ack("parent", &claims[0]).await.unwrap();
    assert_eq!(
        inbox
            .deliver_peer_message(&envelope, &source, &target, None)
            .await
            .unwrap(),
        receipt
    );
    let backlog = inbox.inspect("parent").await.unwrap();
    assert_eq!(backlog.pending, 1);
    assert_eq!(backlog.coordinator_generation, 0);
    assert!(!backlog.activation_pending());
    assert!(inbox.claim("parent", 128).await.unwrap().is_empty());
}

#[test]
fn peer_admission_retains_authority_through_commit_with_lifecycle_writer_queued() {
    use super::owned_lifetime_tests::{Fixture, Parked};
    let fixture = Fixture::new();
    let child = Session::new_child("a-child", "target", "model", "child");
    let (source, target) = fixture.runtime.block_on(async {
        fixture.store.save_session(&child).await.unwrap();
        let parent = fixture.store.expect_session("target").await;
        (
            bamboo_domain::ActorSession::from_session(&child).unwrap(),
            bamboo_domain::ActorSession::from_session(&parent).unwrap(),
        )
    });
    let envelope = peer_envelope(&child.id, "target");
    let delivery = envelope.clone();
    let mut parked = Parked::start(
        fixture.inbox.clone(),
        "acquire",
        fixture.dir.clone(),
        move |inbox| async move {
            inbox
                .deliver_peer_message(&delivery, &source, &target, None)
                .await
                .map(|_| ())
        },
    );
    fixture.assert_physical_locks(false);
    let writer_store = fixture.store.clone();
    let mut writer = Box::pin(writer_store.delete_session_recursive("a-child", true));
    fixture.runtime.block_on(std::future::poll_fn(|cx| {
        use std::future::Future;
        assert!(writer.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    }));
    // Polling once registers the waiting writer on this same Store before
    // resuming admission; no scheduler timing assumption is needed.
    parked.result().unwrap();
    assert!(fixture.runtime.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(10), writer)
            .await
            .unwrap()
            .unwrap()
    }));
    let claims = fixture
        .runtime
        .block_on(fixture.other.claim("target", 1))
        .unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].envelope, envelope);
    assert_eq!(
        claims[0].activation_policy,
        SessionActivationPolicy::InterruptSpecificWait
    );
}

async fn peer_reply_proof_fixture(
    store: &SessionStoreV2,
    root_id: &str,
) -> (
    Session,
    Session,
    SessionMessageEnvelope,
    SessionMessageEnvelope,
) {
    let root = store.expect_session(root_id).await;
    let mut source = Session::new_child("a-child", root_id, "model", "reply source");
    let original = peer_envelope(root_id, &source.id);
    source.add_message(original.to_provider_message().unwrap());
    store.save_session(&source).await.unwrap();
    let mut reply = peer_envelope(&source.id, root_id);
    reply.in_reply_to = Some(original.id.clone());
    reply.thread_id = original.thread_id.clone();
    (source, root, original, reply)
}

#[test]
fn peer_reply_proof_remains_locked_through_commit_against_clear_and_full_save() {
    use super::owned_lifetime_tests::{Fixture, Parked};
    use std::future::Future;
    use std::time::Duration;

    for clear in [true, false] {
        let fixture = Fixture::new();
        let (mut child, root, original, reply) = fixture
            .runtime
            .block_on(peer_reply_proof_fixture(&fixture.store, "target"));
        let source = bamboo_domain::ActorSession::from_session(&child).unwrap();
        let target = bamboo_domain::ActorSession::from_session(&root).unwrap();
        let delivery = reply.clone();
        let proof = original.clone();
        // This is the actual started Maildir job immediately before commit,
        // after canonical proof validation and acquisition of Inbox authority.
        let mut parked = Parked::start(
            fixture.inbox.clone(),
            "maildir",
            fixture.dir.clone(),
            move |inbox| async move {
                inbox
                    .deliver_peer_message(&delivery, &source, &target, Some(&proof))
                    .await
                    .map(|_| ())
            },
        );
        fixture.assert_physical_locks(true);
        child.messages.clear();
        let writer_store = fixture.store.clone();
        let mut writer = Box::pin(async move {
            if clear {
                assert!(writer_store.clear_session(&child.id).await?);
                Ok(())
            } else {
                writer_store.save_session(&child).await
            }
        });
        fixture.runtime.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(10),
                std::future::poll_fn(|cx| {
                    assert!(writer.as_mut().poll(cx).is_pending());
                    // Clear queues immediately on lifecycle exclusive. A full save
                    // first performs async shared lock work; wait for its existing
                    // metric to prove it reached the held source Session lock.
                    if clear || fixture.store.persistence_metrics().waiting_saves == 1 {
                        std::task::Poll::Ready(())
                    } else {
                        std::task::Poll::Pending
                    }
                }),
            )
            .await
            .unwrap();
        });
        parked.result().unwrap();
        fixture.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(10), writer)
                .await
                .unwrap()
                .unwrap();
        });
        let current = fixture
            .runtime
            .block_on(fixture.store.load_session("a-child"))
            .unwrap()
            .unwrap();
        assert!(!current
            .messages
            .iter()
            .any(|message| { bamboo_domain::is_matching_session_message(message, &original) }));
        let claims = fixture
            .runtime
            .block_on(fixture.other.claim("target", 1))
            .unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].envelope, reply);
        assert_eq!(
            claims[0].activation_policy,
            SessionActivationPolicy::InterruptSpecificWait
        );
    }
}

#[tokio::test]
async fn peer_reply_revalidates_canonical_proof_before_returning_duplicate_ack_receipt() {
    let (_temp, store, inbox) = fixture().await;
    let (mut child, root, original, reply) = peer_reply_proof_fixture(&store, "parent").await;
    let source = bamboo_domain::ActorSession::from_session(&child).unwrap();
    let target = bamboo_domain::ActorSession::from_session(&root).unwrap();
    let receipt = inbox
        .deliver_peer_message(&reply, &source, &target, Some(&original))
        .await
        .unwrap();
    assert_eq!(
        inbox
            .deliver_peer_message(&reply, &source, &target, Some(&original))
            .await
            .unwrap(),
        receipt
    );
    let claim = inbox.claim("parent", 1).await.unwrap().remove(0);
    inbox.ack("parent", &claim).await.unwrap();
    assert!(inbox.was_admitted("parent", &reply.id).await.unwrap());
    child.messages.clear();
    store.save_session(&child).await.unwrap();
    let before = inbox.inspect("parent").await.unwrap();
    // Birth, ancestry, reply ID and durable receipt are all unchanged. The
    // removed canonical source transcript must still revoke this retry proof.
    assert!(inbox
        .deliver_peer_message(&reply, &source, &target, Some(&original))
        .await
        .is_err());
    assert_eq!(inbox.inspect("parent").await.unwrap(), before);
    assert!(inbox.was_admitted("parent", &reply.id).await.unwrap());
    assert!(inbox.claim("parent", 1).await.unwrap().is_empty());
}

#[tokio::test]
async fn peer_reply_rejects_route_and_canonical_proof_mismatches_without_inbox_effects() {
    for case in [
        "missing_reply_id",
        "different_reply_id",
        "different_thread",
        "different_original_source",
        "different_original_target",
        "forged_presentation",
        "omitted_proof",
    ] {
        let (_temp, store, inbox) = fixture().await;
        let (mut child, root, mut original, mut reply) =
            peer_reply_proof_fixture(&store, "parent").await;
        match case {
            "missing_reply_id" => reply.in_reply_to = None,
            "different_reply_id" => {
                reply.in_reply_to = Some(SessionMessageEnvelope::user_input("parent", "other").id);
            }
            "different_thread" => reply.thread_id = Some("unrelated-thread".into()),
            "different_original_source" => {
                original.source = SessionMessageSource::Session {
                    session_id: "other-root".into(),
                };
            }
            "different_original_target" => original.target_session_id = root.id.clone(),
            "forged_presentation" | "omitted_proof" => {}
            _ => unreachable!(),
        }
        // Route mismatch cases have an otherwise exact canonical transcript.
        // Presentation forgery retains the complete canonical metadata marker.
        child.messages = vec![original.to_provider_message().unwrap()];
        if case == "forged_presentation" {
            child.messages[0].content.push_str(" forged suffix");
        }
        store.save_session(&child).await.unwrap();
        let source = bamboo_domain::ActorSession::from_session(&child).unwrap();
        let target = bamboo_domain::ActorSession::from_session(&root).unwrap();
        let before = inbox.inspect("parent").await.unwrap();
        let proof = (case != "omitted_proof").then_some(&original);
        assert!(
            inbox
                .deliver_peer_message(&reply, &source, &target, proof)
                .await
                .is_err(),
            "{case} must not authorize a reply"
        );
        assert_eq!(inbox.inspect("parent").await.unwrap(), before, "{case}");
        assert!(!inbox.was_admitted("parent", &reply.id).await.unwrap());
    }
}

async fn v1_only_mark(inbox: &FileSessionInbox, generation: u64) -> Result<(), SessionInboxError> {
    let _lifecycle = inbox.lock_lifecycle().await?;
    let dir = inbox.inbox_dir("parent").await?;
    let _guard = inbox.lock_operation(&dir).await?;
    let path = dir.join(ACTIVATION_GENERATION_FILE);
    let raw = tokio::fs::read_to_string(&path)
        .await
        .map_err(|_| SessionInboxError::Storage("v1 read failed".into()))?;
    let current = raw
        .trim()
        .parse::<u64>()
        .map_err(|_| SessionInboxError::Storage("v1 parse failed".into()))?;
    if generation > current {
        atomic_write(&path, generation.to_string().as_bytes())
            .await
            .map_err(|_| SessionInboxError::Storage("v1 write failed".into()))?;
    }
    Ok(())
}

fn staged_child() -> SessionMessageEnvelope {
    let mut envelope = SessionMessageEnvelope::user_input("parent", "child result");
    envelope.source = SessionMessageSource::Session {
        session_id: "child".into(),
    };
    envelope.kind = SessionMessageKind::ChildOutcome;
    envelope.body = SessionMessageBody::ChildOutcome(SessionChildOutcome {
        child_session_id: "child".into(),
        status: "completed".into(),
        result: Some("child result".into()),
        error: None,
        provider_message: None,
    });
    envelope
}

fn staged_bash() -> SessionMessageEnvelope {
    let mut envelope = SessionMessageEnvelope::user_input("parent", "bash result");
    envelope.source = SessionMessageSource::Runtime {
        subsystem: "bash".into(),
    };
    envelope.kind = SessionMessageKind::RuntimeInstruction;
    envelope.body =
        SessionMessageBody::RuntimeInstruction(SessionRuntimeInstruction::with_content(
            "bash_completion".into(),
            SessionMessageContent::text("bash result"),
            None,
        ));
    envelope
}

#[tokio::test]
async fn pending_child_lookup_keeps_permissions_and_excludes_acknowledged_outcomes() {
    let (_temp, _store, inbox) = fixture().await;
    let child = staged_child();
    let receipt = inbox.deliver(&child).await.unwrap();
    let mut other = staged_child();
    if let SessionMessageBody::ChildOutcome(outcome) = &mut other.body {
        outcome.child_session_id = "other-child".into();
    }
    inbox.deliver(&other).await.unwrap();
    inbox.deliver(&staged_bash()).await.unwrap();
    let before = inbox.inspect("parent").await.unwrap();
    assert_eq!(
        inbox
            .pending_child_outcomes("parent", "child")
            .await
            .unwrap(),
        vec![child.clone()]
    );
    assert!(inbox
        .pending_child_outcomes("parent", "missing")
        .await
        .unwrap()
        .is_empty());
    let after = inbox.inspect("parent").await.unwrap();
    assert_eq!(after.generation, before.generation);
    assert_eq!(after.coordinator_generation, 0);
    assert_eq!(after.activation_generation, 0);
    assert!(inbox.claim("parent", 128).await.unwrap().is_empty());

    inbox
        .mark_message_activation_eligible(
            "parent",
            &receipt,
            SessionActivationPolicy::InterruptSpecificWait,
        )
        .await
        .unwrap();
    let claim = inbox.claim("parent", 128).await.unwrap().remove(0);
    let dir = inbox.inbox_dir("parent").await.unwrap();
    let path = dir.join("cur").join(&claim.claim_id);
    let transport = tokio::fs::read(&path).await.unwrap();
    assert_eq!(
        inbox
            .pending_child_outcomes("parent", "child")
            .await
            .unwrap(),
        vec![child]
    );
    assert_eq!(tokio::fs::read(&path).await.unwrap(), transport);
    inbox.ack("parent", &claim).await.unwrap();
    assert!(inbox
        .pending_child_outcomes("parent", "child")
        .await
        .unwrap()
        .is_empty());

    // An ACK can survive a crash before cur removal. Lookup remains read-only
    // and must not return that already consumed canonical envelope.
    tokio::fs::write(&path, &transport).await.unwrap();
    assert!(inbox
        .pending_child_outcomes("parent", "child")
        .await
        .unwrap()
        .is_empty());
    assert_eq!(tokio::fs::read(&path).await.unwrap(), transport);
    let malformed = dir.join("new").join("malformed.json");
    tokio::fs::write(&malformed, b"unchanged").await.unwrap();
    assert!(inbox
        .pending_child_outcomes("parent", "child")
        .await
        .is_err());
    assert_eq!(tokio::fs::read(&malformed).await.unwrap(), b"unchanged");
}

#[tokio::test]
async fn pending_child_lookup_skips_invalid_bodies_without_mutating_or_granting_them() {
    let mut mismatched = staged_bash();
    mismatched.kind = SessionMessageKind::ChildOutcome;
    let mut empty_history = staged_child();
    let SessionMessageBody::ChildOutcome(outcome) = &mut empty_history.body else {
        unreachable!()
    };
    outcome.provider_message = Some(bamboo_domain::SessionProviderMessage {
        content: SessionMessageContent::text(""),
        metadata: serde_json::Map::new(),
        never_compress: false,
    });
    let mut forged_history = empty_history.clone();
    let SessionMessageBody::ChildOutcome(outcome) = &mut forged_history.body else {
        unreachable!()
    };
    let presentation = outcome.provider_message.as_mut().unwrap();
    presentation.content = SessionMessageContent::text("forged history");
    presentation.metadata.insert(
        "session_message".into(),
        serde_json::json!({"forged": true}),
    );
    let invalid_bodies = [
        serde_json::json!({"unrelated": "not an envelope"}),
        serde_json::to_value(mismatched).unwrap(),
        serde_json::to_value(empty_history).unwrap(),
        serde_json::to_value(forged_history).unwrap(),
    ];
    for queue in ["new", "cur"] {
        for body in &invalid_bodies {
            assert!(
                !serde_json::from_value::<SessionMessageEnvelope>(body.clone())
                    .is_ok_and(|envelope| envelope.validate().is_ok())
            );
            let (_temp, _store, inbox) = fixture().await;
            let child = staged_child();
            let receipt = inbox.deliver(&child).await.unwrap();
            let dir = inbox.inbox_dir("parent").await.unwrap();
            let good_path = only_pending_transport(&dir).await;
            let good_bytes = tokio::fs::read(&good_path).await.unwrap();
            let mut wrapper = FileSessionInbox::wrapper(&staged_bash(), 2, None);
            wrapper.body = body.clone();
            let bad_bytes = serde_json::to_vec(&wrapper).unwrap();
            let bad_path = dir
                .join(queue)
                .join("00000000000000000002-invalid-body.json");
            tokio::fs::create_dir_all(bad_path.parent().unwrap())
                .await
                .unwrap();
            tokio::fs::write(&bad_path, &bad_bytes).await.unwrap();

            assert_eq!(
                inbox
                    .pending_child_outcomes("parent", "child")
                    .await
                    .unwrap(),
                vec![child.clone()]
            );
            assert!(inbox
                .pending_child_outcomes("parent", "missing")
                .await
                .unwrap()
                .is_empty());
            assert_eq!(tokio::fs::read(&bad_path).await.unwrap(), bad_bytes);
            assert_eq!(tokio::fs::read(&good_path).await.unwrap(), good_bytes);
            assert_eq!(
                FileSessionInbox::read_activation_watermark(&dir)
                    .await
                    .unwrap(),
                (0, false)
            );
            assert_eq!(
                FileSessionInbox::read_interrupt_generation(&dir)
                    .await
                    .unwrap(),
                0
            );
            assert!(!FileSessionInbox::admitted_path(&dir, &receipt.id).exists());
            assert_eq!(
                FileSessionInbox::count_json(&dir.join("admitted"))
                    .await
                    .unwrap(),
                0
            );
            assert!(!dir.join("corrupt").exists());
        }
    }
}

#[tokio::test]
async fn pending_child_lookup_preserves_transport_authority_and_receipt_errors() {
    for failure in ["target", "intent", "lease", "receipt", "io"] {
        let (_temp, _store, inbox) = fixture().await;
        let child = staged_child();
        inbox.deliver(&child).await.unwrap();
        let dir = inbox.inbox_dir("parent").await.unwrap();
        let path = only_pending_transport(&dir).await;
        let mut transport: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(&path).await.unwrap()).unwrap();
        match failure {
            "target" => transport["body"]["target_session_id"] = serde_json::json!("other"),
            "intent" => {
                transport["body"][COORDINATOR_INTENT_KEY] =
                    serde_json::to_value(SessionInboxActivationIntent::new(
                        SessionActivationPolicy::InterruptSpecificWait,
                    ))
                    .unwrap();
            }
            "lease" => transport["session_inbox_lease"] = serde_json::json!({"version": 0}),
            "receipt" => {
                let receipt = FileSessionInbox::admitted_path(&dir, &child.id);
                tokio::fs::create_dir_all(receipt.parent().unwrap())
                    .await
                    .unwrap();
                tokio::fs::write(
                    receipt,
                    serde_json::to_vec(&serde_json::json!({
                        "id": child.id,
                        "generation": 2,
                        "semantic_digest": FileSessionInbox::semantic_digest(&child).unwrap()
                    }))
                    .unwrap(),
                )
                .await
                .unwrap();
            }
            "io" => {
                tokio::fs::remove_file(&path).await.unwrap();
                tokio::fs::create_dir(&path).await.unwrap();
            }
            _ => unreachable!(),
        }
        if failure != "io" {
            tokio::fs::write(&path, serde_json::to_vec(&transport).unwrap())
                .await
                .unwrap();
        }
        let error = inbox
            .pending_child_outcomes("parent", "child")
            .await
            .unwrap_err();
        if failure == "io" {
            assert!(matches!(error, SessionInboxError::Storage(_)));
        } else {
            assert!(matches!(error, SessionInboxError::InvalidClaim(_)));
        }
        assert!(!dir.join("corrupt").exists());
    }
}

#[tokio::test]
async fn immediate_restart_recovery_never_promotes_staged_child_or_bash_siblings() {
    for policy in [
        SessionActivationPolicy::RespectSpecificWait,
        SessionActivationPolicy::InterruptSpecificWait,
    ] {
        let (temp, _store, inbox) = fixture().await;
        let child = staged_child();
        let first = inbox.deliver(&child).await.unwrap();
        let immediate = SessionMessageEnvelope::user_input("parent", "steer only this turn");
        let second = inbox
            .deliver_with_activation_intent(&immediate, policy, None)
            .await
            .unwrap();
        let bash = staged_bash();
        let third = inbox.deliver(&bash).await.unwrap();
        assert_eq!(
            (first.generation, second.generation, third.generation),
            (1, 2, 3)
        );

        // Simulate a crash immediately after the message rename: no activation
        // prefix exists, yet only the immediate message is restart-eligible.
        let dir = inbox.inbox_dir("parent").await.unwrap();
        assert_eq!(
            FileSessionInbox::read_activation_watermark(&dir)
                .await
                .unwrap(),
            (0, true)
        );
        assert!(!dir.join(INTERRUPT_GENERATION_FILE).exists());
        let restarted = reopen(&temp).await;
        let backlog = restarted.inspect("parent").await.unwrap();
        assert!(backlog.activation_pending());
        assert_eq!(backlog.activation_generation, 2);
        assert_eq!(backlog.coordinator_generation, 0);
        assert_eq!(
            backlog.interrupt_pending(),
            policy == SessionActivationPolicy::InterruptSpecificWait
        );
        let claims = restarted.claim("parent", 128).await.unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].envelope.id, immediate.id);
        assert_eq!(claims[0].activation_policy, policy);
        assert_eq!(
            restarted
                .deliver_with_activation_intent(&immediate, policy, None)
                .await
                .unwrap(),
            second
        );
        restarted.ack("parent", &claims[0]).await.unwrap();
        let after_ack = reopen(&temp).await;
        assert_eq!(
            after_ack
                .deliver_with_activation_intent(&immediate, policy, None)
                .await
                .unwrap(),
            second
        );
        let remaining = after_ack.inspect("parent").await.unwrap();
        assert_eq!(remaining.pending + remaining.claimed, 2);
        assert!(!remaining.activation_pending());
        assert!(!remaining.interrupt_pending());

        // The older generation is still inert until its coordinator releases
        // exactly that prefix; the later Bash sibling remains staged.
        after_ack
            .mark_activation_eligible("parent", 1, SessionActivationPolicy::RespectSpecificWait)
            .await
            .unwrap();
        let released = after_ack.claim("parent", 128).await.unwrap();
        assert_eq!(released.len(), 1);
        assert_eq!(released[0].envelope.id, child.id);
        assert_eq!(
            released[0].activation_policy,
            SessionActivationPolicy::RespectSpecificWait
        );
        after_ack.ack("parent", &released[0]).await.unwrap();
        assert!(!after_ack
            .inspect("parent")
            .await
            .unwrap()
            .activation_pending());
        after_ack
            .mark_activation_eligible("parent", 3, SessionActivationPolicy::RespectSpecificWait)
            .await
            .unwrap();
        let released = after_ack.claim("parent", 128).await.unwrap();
        assert_eq!(released.len(), 1);
        assert_eq!(released[0].envelope.id, bash.id);
        assert_eq!(
            released[0].activation_policy,
            SessionActivationPolicy::RespectSpecificWait
        );
    }
}

#[tokio::test]
async fn failed_watermark_write_cannot_erase_committed_immediate_intent() {
    let (temp, _store, mut inbox) = fixture().await;
    let envelope = SessionMessageEnvelope::user_input("parent", "immediate");
    let receipt = inbox
        .deliver_with_activation_intent(
            &envelope,
            SessionActivationPolicy::RespectSpecificWait,
            None,
        )
        .await
        .unwrap();
    let dir = inbox.inbox_dir("parent").await.unwrap();
    inbox.activation_write_failure = true;
    assert!(inbox
        .mark_activation_eligible(
            "parent",
            receipt.generation,
            SessionActivationPolicy::RespectSpecificWait
        )
        .await
        .is_err());
    assert_eq!(
        FileSessionInbox::read_activation_watermark(&dir)
            .await
            .unwrap(),
        (0, true)
    );
    let restarted = reopen(&temp).await;
    assert!(restarted
        .inspect("parent")
        .await
        .unwrap()
        .activation_pending());
    let claims = restarted.claim("parent", 1).await.unwrap();
    assert_eq!(claims[0].envelope.id, receipt.id);
    assert_eq!(
        restarted
            .deliver_with_activation_intent(
                &envelope,
                SessionActivationPolicy::RespectSpecificWait,
                None
            )
            .await
            .unwrap(),
        receipt
    );
}

#[tokio::test]
async fn exact_id_retry_binds_staged_and_immediate_policy_before_and_after_ack() {
    let (temp, _store, inbox) = fixture().await;
    let staged = SessionMessageEnvelope::user_input("parent", "staged");
    inbox.deliver(&staged).await.unwrap();
    assert!(matches!(
        inbox
            .deliver_with_activation_intent(
                &staged,
                SessionActivationPolicy::InterruptSpecificWait,
                None
            )
            .await,
        Err(SessionInboxError::InvalidClaim(_))
    ));
    let immediate = SessionMessageEnvelope::user_input("parent", "immediate");
    let receipt = inbox
        .deliver_with_activation_intent(
            &immediate,
            SessionActivationPolicy::RespectSpecificWait,
            None,
        )
        .await
        .unwrap();
    for after_ack in [false, true] {
        if after_ack {
            let claims = inbox.claim("parent", 128).await.unwrap();
            assert_eq!(claims.len(), 1);
            inbox.ack("parent", &claims[0]).await.unwrap();
        }
        let restarted = reopen(&temp).await;
        assert!(matches!(
            restarted.deliver(&immediate).await,
            Err(SessionInboxError::InvalidClaim(_))
        ));
        assert!(matches!(
            restarted
                .deliver_with_activation_intent(
                    &immediate,
                    SessionActivationPolicy::InterruptSpecificWait,
                    None
                )
                .await,
            Err(SessionInboxError::InvalidClaim(_))
        ));
        assert_eq!(
            restarted
                .deliver_with_activation_intent(
                    &immediate,
                    SessionActivationPolicy::RespectSpecificWait,
                    None
                )
                .await
                .unwrap(),
            receipt
        );
    }
    let remaining = inbox.inspect("parent").await.unwrap();
    assert_eq!(remaining.generation, 2);
    assert_eq!(remaining.pending + remaining.claimed, 1);
    assert!(!remaining.activation_pending());
}

#[tokio::test]
async fn cancelled_before_publication_has_no_intent_and_cancel_after_preserves_exact_receipt() {
    let (temp, _store, mut inbox) = fixture().await;
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    inbox.admission_commit_pause = Some((entered.clone(), release.clone()));
    let envelope = SessionMessageEnvelope::user_input("parent", "cancel before");
    let gate = AdmissionGate::default();
    let delivery = tokio::spawn({
        let inbox = inbox.clone();
        let envelope = envelope.clone();
        let gate = gate.clone();
        async move {
            inbox
                .deliver_with_activation_intent(
                    &envelope,
                    SessionActivationPolicy::InterruptSpecificWait,
                    Some(&gate),
                )
                .await
        }
    });
    entered.notified().await;
    gate.cancel_if_pending();
    release.notify_one();
    assert!(matches!(
        delivery.await.unwrap(),
        Err(SessionInboxError::AdmissionCancelled)
    ));
    assert!(!reopen(&temp)
        .await
        .inspect("parent")
        .await
        .unwrap()
        .activation_pending());
    let dir = inbox.inbox_dir("parent").await.unwrap();
    assert_eq!(
        FileSessionInbox::read_activation_watermark(&dir)
            .await
            .unwrap(),
        (0, true)
    );
    inbox.admission_commit_pause = None;
    let committed = SessionMessageEnvelope::user_input("parent", "cancel after");
    let committed_gate = AdmissionGate::default();
    let receipt = inbox
        .deliver_with_activation_intent(
            &committed,
            SessionActivationPolicy::InterruptSpecificWait,
            Some(&committed_gate),
        )
        .await
        .unwrap();
    committed_gate.cancel_if_pending();
    let restarted = reopen(&temp).await;
    assert!(restarted
        .inspect("parent")
        .await
        .unwrap()
        .activation_pending());
    assert_eq!(
        restarted
            .deliver_with_activation_intent(
                &committed,
                SessionActivationPolicy::InterruptSpecificWait,
                Some(&committed_gate)
            )
            .await
            .unwrap(),
        receipt
    );
    assert_eq!(restarted.claim("parent", 128).await.unwrap().len(), 1);
}

#[tokio::test]
async fn immediate_upgrade_preserves_legacy_prefix_and_fences_v1_only_writers() {
    let (temp, _store, inbox) = fixture().await;
    let first = inbox.deliver(&staged_child()).await.unwrap();
    inbox
        .mark_activation_eligible(
            "parent",
            first.generation,
            SessionActivationPolicy::RespectSpecificWait,
        )
        .await
        .unwrap();
    let dir = inbox.inbox_dir("parent").await.unwrap();
    let path = dir.join(ACTIVATION_GENERATION_FILE);
    assert_eq!(
        tokio::fs::read_to_string(&path)
            .await
            .unwrap()
            .trim()
            .parse::<u64>()
            .unwrap(),
        1
    );
    assert_eq!(
        FileSessionInbox::read_activation_watermark(&dir)
            .await
            .unwrap(),
        (1, false)
    );
    let staged = inbox.deliver(&staged_bash()).await.unwrap();
    let immediate = SessionMessageEnvelope::user_input("parent", "immediate");
    let receipt = inbox
        .deliver_with_activation_intent(
            &immediate,
            SessionActivationPolicy::RespectSpecificWait,
            None,
        )
        .await
        .unwrap();
    let upgraded = tokio::fs::read(&path).await.unwrap();
    assert_eq!(
        FileSessionInbox::read_activation_watermark(&dir)
            .await
            .unwrap(),
        (1, true)
    );
    // The previous version reads this integer before writing a larger prefix
    // or claiming anything. Its exact parser rejects the v2 body, so it cannot
    // release the intervening staged generation as part of immediate wakeup.
    assert!(std::str::from_utf8(&upgraded)
        .unwrap()
        .trim()
        .parse::<u64>()
        .is_err());
    assert!(v1_only_mark(&inbox, receipt.generation).await.is_err());
    assert_eq!(tokio::fs::read(&path).await.unwrap(), upgraded);
    let restarted = reopen(&temp).await;
    let claims = restarted.claim("parent", 128).await.unwrap();
    assert_eq!(
        claims
            .iter()
            .map(|claim| claim.generation)
            .collect::<Vec<_>>(),
        vec![first.generation, receipt.generation]
    );
    assert!(!claims
        .iter()
        .any(|claim| claim.generation == staged.generation));
    restarted
        .mark_activation_eligible(
            "parent",
            staged.generation,
            SessionActivationPolicy::RespectSpecificWait,
        )
        .await
        .unwrap();
    assert_eq!(
        FileSessionInbox::read_activation_watermark(&dir)
            .await
            .unwrap(),
        (staged.generation, true)
    );
    // A downgraded control file cannot authorize an already published intent.
    atomic_write(&path, staged.generation.to_string().as_bytes())
        .await
        .unwrap();
    assert!(matches!(
        restarted.inspect("parent").await,
        Err(SessionInboxError::InvalidClaim(_))
    ));
}

#[tokio::test]
async fn malformed_intent_errors_are_static_and_zero_generation_is_never_eligible() {
    let (_temp, _store, inbox) = fixture().await;
    let dir = inbox.inbox_dir("parent").await.unwrap();
    let envelope = SessionMessageEnvelope::user_input("parent", "legacy");
    let zero = FileSessionInbox::wrapper(&envelope, 0, None);
    Mailbox::at(&dir).deliver(&zero).await.unwrap();
    assert!(inbox.claim("parent", 128).await.unwrap().is_empty());
    assert!(!inbox.inspect("parent").await.unwrap().activation_pending());
    let malformed = serde_json::json!({"session_inbox_activation_intent": {"version": 1, "policy": "private-sentinel"}});
    let error = FileSessionInbox::activation_intent(&malformed)
        .unwrap_err()
        .to_string();
    assert!(!error.contains("private-sentinel"));
    assert!(error.contains("invalid SessionInbox activation intent"));
}

#[tokio::test]
async fn intent_scan_bounds_actual_growth_after_stat_and_keeps_malformed_file() {
    let (_temp, _store, mut inbox) = fixture().await;
    inbox.limits.max_payload_bytes = 1024;
    let envelope = SessionMessageEnvelope::user_input("parent", "immediate");
    inbox
        .deliver_with_activation_intent(
            &envelope,
            SessionActivationPolicy::RespectSpecificWait,
            None,
        )
        .await
        .unwrap();
    let dir = inbox.inbox_dir("parent").await.unwrap();
    let path = only_pending_transport(&dir).await;
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    inbox.intent_scan_pause = Some((entered.clone(), release.clone()));
    let reading = tokio::spawn({
        let inbox = inbox.clone();
        async move { inbox.inspect("parent").await }
    });
    entered.notified().await;
    let mut bytes = b"private-growth-sentinel-invalid-json".to_vec();
    bytes.resize(inbox.max_transport_bytes() + 128, b'x');
    tokio::fs::write(&path, &bytes).await.unwrap();
    release.notify_one();
    let error = reading.await.unwrap().unwrap_err().to_string();
    assert!(error.contains("inbox activation scan exceeds byte limit"));
    assert!(!error.contains("private-growth-sentinel"));
    assert_eq!(
        tokio::fs::metadata(&path).await.unwrap().len(),
        bytes.len() as u64
    );
    inbox.intent_scan_pause = None;
    // The metadata precheck also fails closed and does not quarantine/delete.
    assert!(inbox.inspect("parent").await.is_err());
    assert!(path.exists());
}

#[tokio::test]
async fn immediate_pretty_transport_bound_rejects_before_message_publication() {
    let (_temp, _store, mut inbox) = fixture().await;
    inbox.limits.max_payload_bytes = 1024;
    let mut data = serde_json::json!("private-transport-sentinel");
    for _ in 0..100 {
        data = serde_json::json!({"n": data});
    }
    let mut envelope = staged_bash();
    if let SessionMessageBody::RuntimeInstruction(instruction) = &mut envelope.body {
        instruction.data = Some(data);
    }
    assert!(serde_json::to_vec(&envelope).unwrap().len() <= inbox.limits.max_payload_bytes);
    let error = inbox
        .deliver_with_activation_intent(
            &envelope,
            SessionActivationPolicy::RespectSpecificWait,
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, SessionInboxError::PayloadTooLarge { .. }));
    assert!(!error.to_string().contains("private-transport-sentinel"));
    let backlog = inbox.inspect("parent").await.unwrap();
    assert_eq!(backlog.pending + backlog.claimed, 0);
    assert!(!backlog.activation_pending());
}

fn coordinator_result() -> SessionMessageEnvelope {
    let mut child = staged_child();
    child.source = SessionMessageSource::Runtime {
        subsystem: "child_completion_coordinator".into(),
    };
    child
}

#[tokio::test]
async fn deferred_child_outcome_wakes_normally_at_batch_or_storage_capacity() {
    for (max_backlog, max_claim_batch) in [(2, 4), (4, 2)] {
        let (_temp, store, _) = fixture().await;
        let inbox = FileSessionInbox::new(
            store,
            SessionInboxLimits {
                max_backlog,
                max_claim_batch,
                ..Default::default()
            },
        );
        let first = inbox.deliver(&coordinator_result()).await.unwrap();
        assert!(inbox
            .defer_child_outcome("parent", &first, true)
            .await
            .unwrap());
        let last = inbox.deliver(&coordinator_result()).await.unwrap();
        assert!(!inbox
            .defer_child_outcome("parent", &last, true)
            .await
            .unwrap());
        assert!(inbox
            .defer_child_outcome("parent", &first, false)
            .await
            .unwrap());
        inbox
            .mark_message_activation_eligible(
                "parent",
                &last,
                SessionActivationPolicy::InterruptSpecificWait,
            )
            .await
            .unwrap();
        assert!(inbox.inspect("parent").await.unwrap().activation_pending());
        assert_eq!(inbox.claim("parent", 4).await.unwrap().len(), 2);
    }
}

#[tokio::test]
async fn deferred_child_outcome_survives_restart_and_owned_ack_without_waking_siblings() {
    let (temp, _store, inbox) = fixture().await;
    inbox.deliver(&staged_bash()).await.unwrap();
    let child = coordinator_result();
    let receipt = inbox.deliver(&child).await.unwrap();
    let sibling = inbox.deliver(&coordinator_result()).await.unwrap();
    assert!(!inbox
        .defer_child_outcome("parent", &receipt, false)
        .await
        .unwrap());
    assert!(inbox.claim("parent", 8).await.unwrap().is_empty());
    assert!(inbox
        .defer_child_outcome("parent", &receipt, true)
        .await
        .unwrap());
    let inbox = reopen(&temp).await;
    assert!(inbox
        .defer_child_outcome("parent", &receipt, false)
        .await
        .unwrap());
    assert!(!inbox
        .defer_child_outcome("parent", &sibling, false)
        .await
        .unwrap());
    assert_eq!(inbox.deliver(&child).await.unwrap(), receipt);
    let backlog = inbox.inspect("parent").await.unwrap();
    assert_eq!(backlog.pending, 3);
    assert_eq!(backlog.coordinator_generation, 0);
    assert!(!backlog.activation_pending());
    let request = bamboo_domain::SessionInboxLeaseRequest {
        consumer: bamboo_domain::SessionInboxConsumerId::new(),
        now: Utc::now(),
        duration: chrono::Duration::minutes(5),
    };
    let claims = inbox
        .claim_owned("parent", 8, Some("independent"), &request)
        .await
        .unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].claim.envelope, child);
    assert_eq!(
        claims[0].claim.activation_policy,
        SessionActivationPolicy::RespectSpecificWait
    );
    let inbox = reopen(&temp).await;
    let readiness = inbox
        .inspect_wake_readiness("parent", request.now + chrono::Duration::minutes(6))
        .await
        .unwrap();
    assert!(readiness.ready.is_none() && readiness.next_due_at.is_none());
    inbox
        .ack_owned("parent", &claims[0], request.now)
        .await
        .unwrap();
    let inbox = reopen(&temp).await;
    assert!(inbox.was_admitted("parent", &child.id).await.unwrap());
    assert_eq!(
        inbox.existing_staged_delivery(&child).await.unwrap(),
        Some(receipt.clone())
    );
    assert!(!inbox
        .defer_child_outcome("parent", &receipt, false)
        .await
        .unwrap());
    inbox
        .mark_message_activation_eligible(
            "parent",
            &receipt,
            SessionActivationPolicy::InterruptSpecificWait,
        )
        .await
        .unwrap();
    let backlog = inbox.inspect("parent").await.unwrap();
    assert_eq!(backlog.pending, 2);
    assert!(!backlog.activation_pending());
}

#[tokio::test]
async fn deferred_child_outcome_allows_only_exact_monotonic_promotion() {
    use SessionActivationPolicy::{InterruptSpecificWait, RespectSpecificWait};
    for policy in [RespectSpecificWait, InterruptSpecificWait] {
        let (temp, _store, inbox) = fixture().await;
        inbox.deliver(&staged_bash()).await.unwrap();
        let child = coordinator_result();
        let receipt = inbox.deliver(&child).await.unwrap();
        let wrong = SessionInboxReceipt {
            generation: 1,
            ..receipt.clone()
        };
        assert!(inbox
            .defer_child_outcome("parent", &wrong, true)
            .await
            .is_err());
        assert!(inbox
            .defer_child_outcome("parent", &receipt, true)
            .await
            .unwrap());
        let inbox = reopen(&temp).await;
        assert!(inbox
            .inspect_wake_readiness("parent", Utc::now())
            .await
            .unwrap()
            .ready
            .is_none());
        inbox
            .mark_message_activation_eligible("parent", &receipt, policy)
            .await
            .unwrap();
        let inbox = reopen(&temp).await;
        for allow_new in [false, true] {
            assert!(!inbox
                .defer_child_outcome("parent", &receipt, allow_new)
                .await
                .unwrap());
        }
        let ready = inbox
            .inspect_wake_readiness("parent", Utc::now())
            .await
            .unwrap()
            .ready
            .unwrap();
        assert_eq!(ready.id, receipt.id);
        assert_eq!(ready.coordinator_message_policy, Some(policy));
        assert_eq!(ready.coordinator_generation, 0);
        let claims = inbox.claim("parent", 8).await.unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].activation_policy, policy);
        inbox.ack("parent", &claims[0]).await.unwrap();
        assert_eq!(inbox.deliver(&child).await.unwrap(), receipt);
    }
}

#[tokio::test]
async fn deferred_child_outcome_requires_a_staged_success_from_the_coordinator() {
    let (_temp, _store, inbox) = fixture().await;
    let mut failed = coordinator_result();
    if let SessionMessageBody::ChildOutcome(outcome) = &mut failed.body {
        outcome.status = "error".into();
    }
    let mut foreign = coordinator_result();
    foreign.source = staged_bash().source;
    for envelope in [
        staged_child(),
        staged_bash(),
        failed,
        foreign,
        SessionMessageEnvelope::user_input("parent", "hello"),
    ] {
        let receipt = inbox.deliver(&envelope).await.unwrap();
        assert!(!inbox
            .defer_child_outcome("parent", &receipt, true)
            .await
            .unwrap());
    }
    assert!(inbox.claim("parent", 8).await.unwrap().is_empty());
    let policy = SessionActivationPolicy::InterruptSpecificWait;
    let immediate = inbox
        .deliver_with_activation_intent(&coordinator_result(), policy, None)
        .await
        .unwrap();
    assert!(!inbox
        .defer_child_outcome("parent", &immediate, true)
        .await
        .unwrap());
    let covered = inbox.deliver(&coordinator_result()).await.unwrap();
    let deferred = inbox.deliver(&coordinator_result()).await.unwrap();
    assert!(inbox
        .defer_child_outcome("parent", &deferred, true)
        .await
        .unwrap());
    inbox
        .mark_activation_eligible("parent", deferred.generation, policy)
        .await
        .unwrap();
    assert!(inbox
        .defer_child_outcome("parent", &deferred, true)
        .await
        .unwrap());
    assert!(!inbox
        .defer_child_outcome("parent", &covered, true)
        .await
        .unwrap());
    let backlog = inbox.inspect("parent").await.unwrap();
    assert!(backlog.interrupt_pending());
    assert_eq!(backlog.interrupt_generation, covered.generation);
}

#[tokio::test]
async fn exact_promotion_survives_restart_without_releasing_staged_siblings_or_changing_retries() {
    for original in [None, Some(SessionActivationPolicy::RespectSpecificWait)] {
        let (temp, _store, inbox) = fixture().await;
        inbox.deliver(&staged_bash()).await.unwrap();
        let child = staged_child();
        let receipt = match original {
            Some(policy) => {
                inbox
                    .deliver_with_activation_intent(&child, policy, None)
                    .await
            }
            None => inbox.deliver(&child).await,
        }
        .unwrap();
        if original.is_none() {
            assert_eq!(
                inbox.existing_staged_delivery(&child).await.unwrap(),
                Some(receipt.clone())
            );
            assert!(inbox
                .existing_staged_delivery(&staged_child())
                .await
                .unwrap()
                .is_none());
            assert_eq!(
                inbox.inspect("parent").await.unwrap().generation,
                receipt.generation
            );
            let mut mismatch = child.clone();
            mismatch.body = staged_child().body;
            if let SessionMessageBody::ChildOutcome(outcome) = &mut mismatch.body {
                outcome.result = Some("changed result".into());
            }
            assert!(inbox.existing_staged_delivery(&mismatch).await.is_err());
        }
        inbox.deliver(&staged_bash()).await.unwrap();
        for policy in [
            SessionActivationPolicy::RespectSpecificWait,
            SessionActivationPolicy::InterruptSpecificWait,
            SessionActivationPolicy::RespectSpecificWait,
        ] {
            inbox
                .mark_message_activation_eligible("parent", &receipt, policy)
                .await
                .unwrap();
        }
        let restarted = reopen(&temp).await;
        let backlog = restarted.inspect("parent").await.unwrap();
        assert_eq!(backlog.coordinator_generation, 0);
        assert_eq!(backlog.activation_generation, receipt.generation);
        assert!(
            backlog.interrupt_pending(),
            "a later Respect cannot downgrade the grant"
        );
        let retry = match original {
            Some(policy) => {
                restarted
                    .deliver_with_activation_intent(&child, policy, None)
                    .await
            }
            None => restarted.deliver(&child).await,
        }
        .unwrap();
        assert_eq!(retry, receipt);
        assert!(
            restarted
                .deliver_with_activation_intent(
                    &child,
                    SessionActivationPolicy::InterruptSpecificWait,
                    None
                )
                .await
                .is_err(),
            "promotion must not rewrite immutable delivery intent"
        );
        let claims = restarted.claim("parent", 128).await.unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].envelope, child);
        assert_eq!(
            claims[0].activation_policy,
            SessionActivationPolicy::InterruptSpecificWait
        );
        restarted.ack("parent", &claims[0]).await.unwrap();
        let after_ack = reopen(&temp).await;
        if original.is_none() {
            assert_eq!(
                after_ack.existing_staged_delivery(&child).await.unwrap(),
                Some(receipt.clone())
            );
        }
        after_ack
            .mark_message_activation_eligible(
                "parent",
                &receipt,
                SessionActivationPolicy::InterruptSpecificWait,
            )
            .await
            .unwrap();
        let retry = match original {
            Some(policy) => {
                after_ack
                    .deliver_with_activation_intent(&child, policy, None)
                    .await
            }
            None => after_ack.deliver(&child).await,
        }
        .unwrap();
        assert_eq!(retry, receipt);
        let backlog = after_ack.inspect("parent").await.unwrap();
        assert_eq!(backlog.pending, 2);
        assert_eq!(backlog.claimed, 0);
        assert!(
            !backlog.activation_pending(),
            "ACK promotion must not resurrect work"
        );
        let mut wrong = receipt.clone();
        wrong.generation += 1;
        assert!(after_ack
            .mark_message_activation_eligible(
                "parent",
                &wrong,
                SessionActivationPolicy::InterruptSpecificWait
            )
            .await
            .is_err());
    }
}

#[tokio::test]
async fn exact_promotion_preserves_owned_claim_identity_and_ack_across_restart() {
    for before_claim in [false, true] {
        let (temp, _store, inbox) = fixture().await;
        let child = staged_child();
        let receipt = inbox.deliver(&child).await.unwrap();
        inbox
            .mark_message_activation_eligible(
                "parent",
                &receipt,
                SessionActivationPolicy::RespectSpecificWait,
            )
            .await
            .unwrap();
        if before_claim {
            inbox
                .mark_message_activation_eligible(
                    "parent",
                    &receipt,
                    SessionActivationPolicy::InterruptSpecificWait,
                )
                .await
                .unwrap();
        }
        let request = bamboo_domain::SessionInboxLeaseRequest {
            consumer: bamboo_domain::SessionInboxConsumerId::new(),
            now: Utc::now(),
            duration: chrono::Duration::minutes(5),
        };
        let claim = inbox
            .claim_owned("parent", 1, None, &request)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(
            claim.claim.activation_policy,
            if before_claim {
                SessionActivationPolicy::InterruptSpecificWait
            } else {
                SessionActivationPolicy::RespectSpecificWait
            }
        );
        let restarted = reopen(&temp).await;
        restarted
            .mark_message_activation_eligible(
                "parent",
                &receipt,
                SessionActivationPolicy::InterruptSpecificWait,
            )
            .await
            .unwrap();
        assert!(restarted
            .inspect("parent")
            .await
            .unwrap()
            .interrupt_pending());
        assert_eq!(restarted.deliver(&child).await.unwrap(), receipt);
        let repeated = restarted
            .claim_owned("parent", 1, None, &request)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(
            repeated, claim,
            "promotion must not invalidate an existing lease"
        );
        restarted
            .ack_owned("parent", &claim, request.now)
            .await
            .unwrap();
        restarted
            .mark_message_activation_eligible(
                "parent",
                &receipt,
                SessionActivationPolicy::InterruptSpecificWait,
            )
            .await
            .unwrap();
        assert!(!restarted
            .inspect("parent")
            .await
            .unwrap()
            .activation_pending());
    }
}

#[tokio::test]
async fn exact_promotion_rejects_wrong_pending_identity_and_cancelled_deliveries() {
    let (_temp, _store, inbox) = fixture().await;
    let child = staged_child();
    let receipt = inbox.deliver(&child).await.unwrap();
    inbox.deliver(&staged_bash()).await.unwrap();
    for wrong in [
        SessionInboxReceipt {
            id: receipt.id.clone(),
            generation: receipt.generation + 1,
        },
        SessionInboxReceipt {
            id: SessionMessageId::new(),
            generation: receipt.generation,
        },
        SessionInboxReceipt {
            id: receipt.id.clone(),
            generation: 0,
        },
    ] {
        assert!(inbox
            .mark_message_activation_eligible(
                "parent",
                &wrong,
                SessionActivationPolicy::InterruptSpecificWait
            )
            .await
            .is_err());
    }
    assert!(!inbox.inspect("parent").await.unwrap().activation_pending());
    let mut guidance = SessionMessageEnvelope::user_input("parent", "withdrawn");
    guidance.correlation_id = Some("session-guidance".into());
    let cancelled = inbox.deliver(&guidance).await.unwrap();
    assert!(inbox.cancel_guidance("parent", &guidance.id).await.unwrap());
    assert!(inbox
        .mark_message_activation_eligible(
            "parent",
            &cancelled,
            SessionActivationPolicy::InterruptSpecificWait
        )
        .await
        .is_err());
    assert!(!inbox.inspect("parent").await.unwrap().activation_pending());
}

async fn explicit_peer_fixture() -> (
    TempDir,
    Arc<SessionStoreV2>,
    FileSessionInbox,
    bamboo_domain::ActorSession,
    bamboo_domain::ActorSession,
) {
    let (temp, store, inbox) = fixture().await;
    let parent = store.expect_session("parent").await;
    let child = Session::new_child_of("sender", &parent, "model", "task");
    store.save_session(&child).await.unwrap();
    let source = bamboo_domain::ActorSession::from_session(&child).unwrap();
    let target = bamboo_domain::ActorSession::from_session(&parent).unwrap();
    (temp, store, inbox, source, target)
}

#[tokio::test]
async fn queue_only_survives_reopen_and_ack_without_wake_and_binds_intent_to_digest() {
    let (temp, _store, inbox, source, target) = explicit_peer_fixture().await;
    let envelope = peer_envelope("sender", "parent");
    let receipt = inbox
        .deliver_peer_message_with_intent(
            &envelope,
            &source,
            &target,
            None,
            SessionMessageDeliveryIntent::QueueOnly,
        )
        .await
        .unwrap();
    assert!(receipt.pending);
    let reopened = reopen(&temp).await;
    assert_eq!(
        reopened
            .deliver_peer_message_with_intent(
                &envelope,
                &source,
                &target,
                None,
                SessionMessageDeliveryIntent::QueueOnly
            )
            .await
            .unwrap(),
        receipt
    );
    let backlog = reopened.inspect("parent").await.unwrap();
    assert_eq!(backlog.pending, 1);
    assert!(!backlog.activation_pending());
    assert!(!backlog.interrupt_pending());
    assert_eq!(
        reopened
            .inspect_wake_readiness("parent", Utc::now())
            .await
            .unwrap()
            .ready,
        None
    );
    assert!(matches!(
        reopened
            .deliver_peer_message_with_intent(
                &envelope,
                &source,
                &target,
                None,
                SessionMessageDeliveryIntent::TriggerTurn
            )
            .await,
        Err(SessionInboxError::InvalidClaim(_))
    ));
    let claims = reopened
        .claim_for_turn("parent", 8, Some("manual-run"))
        .await
        .unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].envelope, envelope);
    assert_eq!(
        claims[0].activation_policy,
        SessionActivationPolicy::RespectSpecificWait
    );
    reopened.ack("parent", &claims[0]).await.unwrap();
    let dir = reopened.inbox_dir("parent").await.unwrap();
    let raw: serde_json::Value = serde_json::from_slice(
        &tokio::fs::read(FileSessionInbox::admitted_path(&dir, &envelope.id))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(raw[ACTIVATION_INTENT_KEY]["delivery"], "queue_only");
    assert_eq!(
        raw["semantic_digest"],
        FileSessionInbox::delivery_digest(
            &envelope,
            Some(SessionInboxActivationIntent::with_delivery(
                SessionMessageDeliveryIntent::QueueOnly
            ))
        )
        .unwrap()
    );
    assert_ne!(
        raw["semantic_digest"],
        FileSessionInbox::semantic_digest(&envelope).unwrap()
    );
    let reopened = reopen(&temp).await;
    let replay = reopened
        .deliver_peer_message_with_intent(
            &envelope,
            &source,
            &target,
            None,
            SessionMessageDeliveryIntent::QueueOnly,
        )
        .await
        .unwrap();
    assert!(!replay.pending);
    assert_eq!(replay.delivery, receipt.delivery);
    assert!(reopened
        .deliver_peer_message_with_intent(
            &envelope,
            &source,
            &target,
            None,
            SessionMessageDeliveryIntent::TriggerTurn
        )
        .await
        .is_err());
    assert!(reopened
        .deliver_peer_message(&envelope, &source, &target, None)
        .await
        .is_err());
    assert_eq!(reopened.inspect("parent").await.unwrap().pending, 0);
}

#[tokio::test]
async fn explicit_intents_do_not_promote_staged_siblings_or_inherit_interrupt_grants() {
    let (_temp, _store, inbox, source, target) = explicit_peer_fixture().await;
    let staged = staged_child();
    inbox.deliver(&staged).await.unwrap();
    let queued = peer_envelope("sender", "parent");
    let queue_receipt = inbox
        .deliver_peer_message_with_intent(
            &queued,
            &source,
            &target,
            None,
            SessionMessageDeliveryIntent::QueueOnly,
        )
        .await
        .unwrap();
    let trigger = peer_envelope("sender", "parent");
    let trigger_receipt = inbox
        .deliver_peer_message_with_intent(
            &trigger,
            &source,
            &target,
            None,
            SessionMessageDeliveryIntent::TriggerTurn,
        )
        .await
        .unwrap();
    for receipt in [&queue_receipt.delivery, &trigger_receipt.delivery] {
        for allow_new in [false, true] {
            assert!(!inbox
                .defer_child_outcome("parent", receipt, allow_new)
                .await
                .unwrap());
        }
    }
    let ready = inbox
        .inspect_wake_readiness("parent", Utc::now())
        .await
        .unwrap()
        .ready
        .unwrap();
    assert_eq!(ready.id, trigger.id);
    assert_eq!(
        ready.activation_policy,
        SessionActivationPolicy::RespectSpecificWait
    );
    let claims = inbox
        .claim_for_turn("parent", 8, Some("active-run"))
        .await
        .unwrap();
    assert_eq!(claims.len(), 2);
    assert_eq!(claims[0].envelope, queued);
    assert_eq!(claims[1].envelope, trigger);
    assert!(claims
        .iter()
        .all(|claim| claim.activation_policy == SessionActivationPolicy::RespectSpecificWait));
    inbox.ack("parent", &claims[1]).await.unwrap();
    assert!(!inbox.inspect("parent").await.unwrap().activation_pending());
    assert_eq!(
        inbox
            .inspect_wake_readiness("parent", Utc::now())
            .await
            .unwrap()
            .ready,
        None
    );
    // A coordinator can release its own staged prefix, but cannot turn an
    // explicit QueueOnly into a wake or upgrade either explicit wait policy.
    inbox
        .mark_activation_eligible(
            "parent",
            trigger_receipt.delivery.generation,
            SessionActivationPolicy::InterruptSpecificWait,
        )
        .await
        .unwrap();
    assert!(inbox
        .mark_message_activation_eligible(
            "parent",
            &queue_receipt.delivery,
            SessionActivationPolicy::InterruptSpecificWait,
        )
        .await
        .is_err());
    let claims = inbox
        .claim_for_turn("parent", 8, Some("active-run"))
        .await
        .unwrap();
    let staged_claim = claims
        .iter()
        .find(|claim| claim.envelope.id == staged.id)
        .unwrap();
    inbox.ack("parent", staged_claim).await.unwrap();
    let queued_claim = claims
        .iter()
        .find(|claim| claim.envelope.id == queued.id)
        .unwrap();
    assert_eq!(
        queued_claim.activation_policy,
        SessionActivationPolicy::RespectSpecificWait
    );
    assert!(!inbox.inspect("parent").await.unwrap().activation_pending());
    assert_eq!(
        inbox
            .inspect_wake_readiness("parent", Utc::now())
            .await
            .unwrap()
            .ready,
        None
    );
}

#[tokio::test]
async fn queue_only_owned_claim_expiry_does_not_schedule_recovery_or_change_policy() {
    let (temp, _store, inbox, source, target) = explicit_peer_fixture().await;
    let envelope = peer_envelope("sender", "parent");
    inbox
        .deliver_peer_message_with_intent(
            &envelope,
            &source,
            &target,
            None,
            SessionMessageDeliveryIntent::QueueOnly,
        )
        .await
        .unwrap();
    let now = Utc::now();
    let request = bamboo_domain::SessionInboxLeaseRequest {
        consumer: bamboo_domain::SessionInboxConsumerId::new(),
        now,
        duration: chrono::Duration::seconds(10),
    };
    let first = inbox
        .claim_owned("parent", 1, Some("run-1"), &request)
        .await
        .unwrap()
        .remove(0);
    let later = now + chrono::Duration::seconds(20);
    let reopened = reopen(&temp).await;
    let readiness = reopened
        .inspect_wake_readiness("parent", later)
        .await
        .unwrap();
    assert_eq!(readiness.ready, None);
    assert_eq!(readiness.next_due_at, None);
    let request = bamboo_domain::SessionInboxLeaseRequest {
        consumer: bamboo_domain::SessionInboxConsumerId::new(),
        now: later,
        duration: chrono::Duration::seconds(10),
    };
    let second = reopened
        .claim_owned("parent", 1, Some("run-2"), &request)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(second.claim.envelope, envelope);
    assert!(second.lease.epoch > first.lease.epoch);
    assert_eq!(
        second.claim.activation_policy,
        SessionActivationPolicy::RespectSpecificWait
    );
    assert!(reopened.ack_owned("parent", &first, later).await.is_err());
    reopened.ack_owned("parent", &second, later).await.unwrap();
    assert_eq!(reopened.inspect("parent").await.unwrap().pending, 0);
}

#[tokio::test]
async fn acknowledged_trigger_left_in_cur_cannot_wake_queue_only_backlog() {
    let (temp, store, mut inbox, source, target) = explicit_peer_fixture().await;
    let queued = peer_envelope("sender", "parent");
    inbox
        .deliver_peer_message_with_intent(
            &queued,
            &source,
            &target,
            None,
            SessionMessageDeliveryIntent::QueueOnly,
        )
        .await
        .unwrap();
    let trigger = peer_envelope("sender", "parent");
    inbox
        .deliver_peer_message_with_intent(
            &trigger,
            &source,
            &target,
            None,
            SessionMessageDeliveryIntent::TriggerTurn,
        )
        .await
        .unwrap();
    let request = bamboo_domain::SessionInboxLeaseRequest {
        consumer: bamboo_domain::SessionInboxConsumerId::new(),
        now: Utc::now(),
        duration: chrono::Duration::seconds(10),
    };
    let claims = inbox
        .claim_owned("parent", 8, Some("manual-run"), &request)
        .await
        .unwrap();
    assert_eq!(claims.len(), 2);
    assert_eq!(claims[1].claim.envelope, trigger);
    let mut saved = store.expect_session("parent").await;
    saved.add_message(trigger.to_provider_message().unwrap());
    saved
        .session_inbox_admission_mut()
        .record(trigger.id.clone(), claims[1].claim.generation);
    store.save_session(&saved).await.unwrap();
    inbox.owned_ack_after_receipt_failure = true;
    assert!(inbox
        .ack_owned("parent", &claims[1], request.now)
        .await
        .is_err());
    assert!(inbox.was_admitted("parent", &trigger.id).await.unwrap());
    // The physical cur entry stays present; both wake APIs must exclude the
    // exact durable ACK and keep the unacknowledged QueueOnly inert.
    let reopened = reopen(&temp).await;
    let backlog = reopened.inspect("parent").await.unwrap();
    assert_eq!(backlog.claimed, 2);
    assert!(!backlog.activation_pending());
    assert!(!backlog.interrupt_pending());
    assert_eq!(
        reopened
            .inspect_wake_readiness("parent", request.now)
            .await
            .unwrap()
            .ready,
        None
    );
    // A mismatched receipt cannot be used to suppress otherwise real work.
    let dir = reopened.inbox_dir("parent").await.unwrap();
    let receipt_path = FileSessionInbox::admitted_path(&dir, &trigger.id);
    let mut raw: serde_json::Value =
        serde_json::from_slice(&tokio::fs::read(&receipt_path).await.unwrap()).unwrap();
    raw["generation"] = serde_json::json!(claims[1].claim.generation + 1);
    tokio::fs::write(&receipt_path, serde_json::to_vec(&raw).unwrap())
        .await
        .unwrap();
    assert!(reopened.inspect("parent").await.is_err());
    assert!(reopened
        .inspect_wake_readiness("parent", request.now)
        .await
        .is_err());
}

#[tokio::test]
async fn explicit_peer_promotion_preserves_policy_after_ack_and_reopen() {
    for intent in [
        SessionMessageDeliveryIntent::QueueOnly,
        SessionMessageDeliveryIntent::TriggerTurn,
    ] {
        let (temp, _store, inbox, source, target) = explicit_peer_fixture().await;
        let envelope = peer_envelope("sender", "parent");
        let receipt = inbox
            .deliver_peer_message_with_intent(&envelope, &source, &target, None, intent)
            .await
            .unwrap()
            .delivery;
        for after_ack in [false, true] {
            let reopened = reopen(&temp).await;
            for policy in [
                SessionActivationPolicy::RespectSpecificWait,
                SessionActivationPolicy::InterruptSpecificWait,
            ] {
                let allowed = intent == SessionMessageDeliveryIntent::TriggerTurn
                    && policy == SessionActivationPolicy::RespectSpecificWait;
                assert_eq!(
                    reopened
                        .mark_message_activation_eligible("parent", &receipt, policy)
                        .await
                        .is_ok(),
                    allowed,
                    "{intent:?} {policy:?} after_ack={after_ack}"
                );
            }
            if !after_ack {
                let claim = reopened
                    .claim_for_turn("parent", 1, Some("active-run"))
                    .await
                    .unwrap()
                    .remove(0);
                reopened.ack("parent", &claim).await.unwrap();
            }
        }
    }
}

struct SteerRunPort {
    current: std::sync::Mutex<Option<String>>,
    calls: std::sync::atomic::AtomicUsize,
    live: Arc<std::sync::atomic::AtomicUsize>,
    notified: Arc<std::sync::atomic::AtomicUsize>,
}

impl SteerRunPort {
    fn new(run_id: Option<&str>) -> Arc<Self> {
        Arc::new(Self {
            current: std::sync::Mutex::new(run_id.map(str::to_owned)),
            calls: Default::default(),
            live: Default::default(),
            notified: Default::default(),
        })
    }
}

struct SteerJobGuard {
    target: String,
    run_id: String,
    live: Arc<std::sync::atomic::AtomicUsize>,
    notified: Arc<std::sync::atomic::AtomicUsize>,
}

impl Drop for SteerJobGuard {
    fn drop(&mut self) {
        self.live.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl bamboo_domain::SessionRunDeliveryGuard for SteerJobGuard {
    fn matches(&self, target: &str, _: chrono::DateTime<Utc>, expected: &str) -> bool {
        self.target == target && self.run_id == expected
    }
    fn notify_committed_delivery(&self, _: u64) -> bool {
        self.notified
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        true
    }
}

#[async_trait::async_trait]
impl bamboo_domain::SessionActivationPort for SteerRunPort {
    fn retain_expected_run_blocking(
        &self,
        target: &str,
        _: chrono::DateTime<Utc>,
        expected: &str,
    ) -> Result<Arc<dyn bamboo_domain::SessionRunDeliveryGuard>, bamboo_domain::SessionRunConflict>
    {
        use bamboo_domain::{SessionRunConflict, SessionRunConflictReason};
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let current = self.current.lock().unwrap();
        if current.as_deref() != Some(expected) {
            return Err(SessionRunConflict {
                reason: if current.is_some() {
                    SessionRunConflictReason::RunChanged
                } else {
                    SessionRunConflictReason::NoActiveRun
                },
                expected_run_id: expected.into(),
                observed_run_id: current.clone(),
            });
        }
        self.live.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(Arc::new(SteerJobGuard {
            target: target.into(),
            run_id: expected.into(),
            live: self.live.clone(),
            notified: self.notified.clone(),
        }))
    }
    async fn notify_active_delivery(&self, _: &str, _: u64) -> bool {
        panic!("steer must not signal an unfenced owner")
    }
    async fn request_activation(
        &self,
        _: &str,
        _: u64,
    ) -> Result<bamboo_domain::SessionActivationDisposition, bamboo_domain::SessionActivationError>
    {
        panic!("steer must not activate a successor")
    }
}

fn steer_files(dir: &std::path::Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    fn visit(
        base: &std::path::Path,
        dir: &std::path::Path,
        files: &mut std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>,
    ) {
        if !dir.exists() {
            return;
        }
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                visit(base, &entry.path(), files);
            } else {
                files.insert(
                    entry.path().strip_prefix(base).unwrap().to_owned(),
                    std::fs::read(entry.path()).unwrap(),
                );
            }
        }
    }
    let mut files = std::collections::BTreeMap::new();
    visit(dir, dir, &mut files);
    files
}

#[tokio::test]
async fn native_project_exact_run_peer_replays_without_retargeting() {
    use std::sync::atomic::Ordering::SeqCst;

    let (_temp, store, inbox) = fixture().await;
    let mut sender = Session::new("project-sender", "model");
    let mut target = Session::new("project-target", "model");
    let mut foreign = Session::new("foreign-target", "model");
    sender.set_project_id_meta("shared");
    target.set_project_id_meta("shared");
    foreign.set_project_id_meta("foreign");
    for session in [&sender, &target, &foreign] {
        store.save_session(session).await.unwrap();
    }
    let caller = bamboo_domain::SessionCallerReference::from(&sender);
    let envelope = super::host_scope_tests::message(&sender, &target);
    let foreign_envelope = super::host_scope_tests::message(&sender, &foreign);
    let run = SteerRunPort::new(Some("run-a"));

    assert!(store
        .load_same_project_root_peer(&caller, &foreign.id)
        .await
        .is_err());
    assert!(inbox
        .deliver_project_root_peer_for_run(&caller, &foreign_envelope, "run-a", run.clone())
        .await
        .is_err());
    assert_eq!(run.calls.load(SeqCst), 0);
    assert!(matches!(
        inbox
            .deliver_project_root_peer_for_run(&caller, &envelope, "stale-run", run.clone())
            .await,
        Err(SessionInboxError::ExpectedRunConflict(_))
    ));
    assert_eq!(inbox.inspect(&target.id).await.unwrap().pending, 0);

    let first = inbox
        .deliver_project_root_peer_for_run(&caller, &envelope, "run-a", run.clone())
        .await
        .unwrap();
    assert!(!first.replayed && first.active_delivery_notified);
    assert_eq!(run.notified.load(SeqCst), 1);
    *run.current.lock().unwrap() = Some("run-b".into());
    let retry = inbox
        .deliver_project_root_peer_for_run(&caller, &envelope, "run-a", run.clone())
        .await
        .unwrap();
    assert_eq!(retry.delivery, first.delivery);
    assert!(retry.replayed && !retry.active_delivery_notified);
    assert_eq!(run.notified.load(SeqCst), 1);
    assert!(inbox
        .deliver_project_root_peer_for_run(&caller, &envelope, "run-b", run)
        .await
        .is_err());
    assert!(inbox
        .claim_for_turn(&target.id, 1, Some("run-b"))
        .await
        .unwrap()
        .is_empty());
    let mut claims = inbox
        .claim_for_turn(&target.id, 1, Some("run-a"))
        .await
        .unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims.remove(0).envelope.id, envelope.id);
    assert!(!inbox
        .inspect(&target.id)
        .await
        .unwrap()
        .activation_pending());
}

#[tokio::test]
async fn finite_scope_exact_run_peer_respects_native_project_boundary_and_never_falls_through() {
    use std::sync::atomic::Ordering::SeqCst;

    for same_project in [false, true] {
        let (_temp, store, inbox) = fixture().await;
        let mut sender = Session::new("finite-sender", "model");
        let mut target = Session::new("finite-target", "model");
        sender.set_project_id_meta("project-a");
        target.set_project_id_meta(if same_project {
            "project-a"
        } else {
            "project-b"
        });
        for session in [&sender, &target] {
            store.save_session(session).await.unwrap();
        }
        let caller = bamboo_domain::SessionCallerReference::from(&sender);
        let envelope = super::host_scope_tests::message(&sender, &target);
        let token =
            super::host_scope_tests::install(&store, &sender, vec![], &target, vec![]).await;
        let run = SteerRunPort::new(Some("run-a"));
        assert!(inbox
            .deliver_project_root_peer_for_run(&caller, &envelope, "run-a", run.clone())
            .await
            .is_err());
        assert_eq!(run.calls.load(SeqCst), 0);
        let exact = inbox
            .deliver_host_scoped_peer_for_run(&token, &caller, &envelope, "run-a", run.clone())
            .await;
        if same_project {
            let exact = exact.unwrap();
            assert!(exact.active_delivery_notified && !exact.replayed);
            assert_eq!(run.notified.load(SeqCst), 1);
        } else {
            assert!(exact.is_err());
            assert_eq!(run.calls.load(SeqCst), 0);
            assert_eq!(inbox.inspect(&target.id).await.unwrap().pending, 0);
            // The separate, pre-existing scoped sender keeps broader grants.
            let receipt = inbox
                .deliver_host_scoped_peer_message(
                    &token,
                    &caller,
                    &envelope,
                    SessionMessageDeliveryIntent::QueueOnly,
                )
                .await
                .unwrap();
            assert!(receipt.pending);
        }
    }
}

#[tokio::test]
async fn same_tree_delivery_rechecks_ticket_binding_before_writing_or_notifying() {
    let (_temp, store, inbox, child, root) = explicit_peer_fixture().await;
    let sender = store.expect_session(&child.actor_id).await;
    let mut peer = store.expect_session(&root.actor_id).await;
    let caller = bamboo_domain::SessionCallerReference::from(&sender);
    let envelope = super::host_scope_tests::message(&sender, &peer);
    let run = SteerRunPort::new(Some("peer-run"));
    peer.metadata.insert(
        bamboo_domain::session::inbox::TICKET_DISPATCH_KEY.into(),
        "pending".into(),
    );
    peer.metadata_version += 1;
    store.save_session(&peer).await.unwrap();
    let denied = inbox
        .deliver_unscoped_peer_for_run(&caller, &envelope, &child, &root, "peer-run", run.clone())
        .await
        .unwrap_err();
    assert!(denied.to_string().contains("tracked_work"), "{denied}");
    let denied = inbox
        .deliver_unscoped_peer_message(&caller, &envelope, &child, &root, None)
        .await
        .unwrap_err();
    assert!(denied.to_string().contains("tracked_work"), "{denied}");
    assert_eq!(run.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(inbox.inspect(&peer.id).await.unwrap().generation, 0);
}

#[tokio::test]
async fn observed_same_tree_exact_run_peer_preserves_root_and_child_directions() {
    use std::sync::atomic::Ordering::SeqCst;

    let (_temp, store, inbox, child, root) = explicit_peer_fixture().await;
    for (source, target) in [(&root, &child), (&child, &root)] {
        let sender = store.expect_session(&source.actor_id).await;
        let peer = store.expect_session(&target.actor_id).await;
        let caller = bamboo_domain::SessionCallerReference::from(&sender);
        let mut stale = caller.clone();
        stale.created_at += chrono::Duration::seconds(1);
        let envelope = super::host_scope_tests::message(&sender, &peer);
        let run = SteerRunPort::new(Some("peer-run"));
        assert!(inbox
            .deliver_unscoped_peer_for_run(
                &stale,
                &envelope,
                source,
                target,
                "peer-run",
                run.clone()
            )
            .await
            .is_err());
        assert_eq!(run.calls.load(SeqCst), 0);
        let accepted = inbox
            .deliver_unscoped_peer_for_run(
                &caller,
                &envelope,
                source,
                target,
                "peer-run",
                run.clone(),
            )
            .await
            .unwrap();
        assert!(accepted.active_delivery_notified);
        assert_eq!(run.notified.load(SeqCst), 1);
        assert!(inbox.claim(&peer.id, 1).await.unwrap().is_empty());
        let mut claims = inbox
            .claim_for_turn(&peer.id, 1, Some("peer-run"))
            .await
            .unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims.remove(0).envelope.id, envelope.id);
    }
}

#[tokio::test]
async fn peer_steer_replays_exact_receipt_after_replacement_and_ack_without_retargeting() {
    use std::sync::atomic::Ordering::SeqCst;
    let (temp, store, inbox, source, target) = explicit_peer_fixture().await;
    let envelope = peer_envelope("sender", "parent");
    let run = SteerRunPort::new(Some("run-a"));
    let first = inbox
        .deliver_peer_steer(&envelope, &source, &target, "run-a", run.clone())
        .await
        .unwrap();
    assert!(!first.replayed && first.active_delivery_notified);
    assert_eq!(run.calls.load(SeqCst), 2);
    assert_eq!(run.live.load(SeqCst), 0);
    *run.current.lock().unwrap() = Some("run-b".into());
    let retry = inbox
        .deliver_peer_steer(&envelope, &source, &target, "run-a", run.clone())
        .await
        .unwrap();
    assert_eq!(retry.delivery, first.delivery);
    assert!(retry.replayed && !retry.active_delivery_notified);
    assert_eq!(run.calls.load(SeqCst), 2);
    assert!(inbox
        .claim_for_turn("parent", 1, Some("run-b"))
        .await
        .unwrap()
        .is_empty());
    assert!(inbox.claim("parent", 1).await.unwrap().is_empty());
    assert!(!inbox.inspect("parent").await.unwrap().activation_pending());
    assert!(inbox
        .deliver_peer_steer(&envelope, &source, &target, "run-b", run.clone())
        .await
        .is_err());
    let claim = inbox
        .claim_for_turn("parent", 1, Some("run-a"))
        .await
        .unwrap()
        .remove(0);
    let mut checkpoint = store.expect_session("parent").await;
    checkpoint.add_message(envelope.to_provider_message().unwrap());
    checkpoint
        .session_inbox_admission_mut()
        .record(envelope.id.clone(), claim.generation);
    store.save_session(&checkpoint).await.unwrap();
    inbox.ack("parent", &claim).await.unwrap();
    let reopened = reopen(&temp).await;
    let restarted = SteerRunPort::new(None);
    let retry = reopened
        .deliver_peer_steer(&envelope, &source, &target, "run-a", restarted.clone())
        .await
        .unwrap();
    assert_eq!(retry.delivery, first.delivery);
    assert!(retry.replayed && !retry.active_delivery_notified);
    assert_eq!(restarted.calls.load(SeqCst), 0);
    assert_eq!(run.notified.load(SeqCst), 1);

    // Once the acknowledged Root is ticket-bound, the old Run receipt
    // still replays without any notification or successor activation.
    let mut bound = store.expect_session("parent").await;
    bound.metadata.insert(
        bamboo_domain::session::inbox::TICKET_DISPATCH_KEY.into(),
        "pending".into(),
    );
    bound.metadata_version += 1;
    store.save_session(&bound).await.unwrap();
    let bound_retry = reopened
        .deliver_peer_steer(&envelope, &source, &target, "run-a", restarted.clone())
        .await
        .unwrap();
    assert_eq!(bound_retry.delivery, first.delivery);
    assert!(bound_retry.replayed && !bound_retry.active_delivery_notified);
    assert_eq!(restarted.calls.load(SeqCst), 0);
    assert!(reopened
        .deliver_peer_steer(&envelope, &source, &target, "run-b", restarted)
        .await
        .is_err());
}

#[tokio::test]
async fn peer_steer_stale_or_unauthorized_new_operation_has_no_logical_inbox_effects() {
    for actual in [None, Some("replacement")] {
        let (_temp, _store, inbox, source, target) = explicit_peer_fixture().await;
        let envelope = peer_envelope("sender", "parent");
        inbox.inspect("parent").await.unwrap();
        let dir = inbox.inbox_dir("parent").await.unwrap();
        let before = steer_files(&dir);
        let run = SteerRunPort::new(actual);
        assert!(matches!(
            inbox
                .deliver_peer_steer(&envelope, &source, &target, "run-a", run.clone())
                .await,
            Err(SessionInboxError::ExpectedRunConflict(_))
        ));
        assert_eq!(steer_files(&dir), before);
        let mut stale = source.clone();
        stale.session_created_at += chrono::Duration::seconds(1);
        let calls = run.calls.load(std::sync::atomic::Ordering::SeqCst);
        assert!(inbox
            .deliver_peer_steer(&envelope, &stale, &target, "run-a", run.clone())
            .await
            .is_err());
        assert_eq!(run.calls.load(std::sync::atomic::Ordering::SeqCst), calls);
        assert_eq!(steer_files(&dir), before);
    }
}

#[tokio::test]
async fn peer_steer_rechecks_owner_at_actual_rename_after_preflight_race() {
    let (_temp, _store, mut inbox, source, target) = explicit_peer_fixture().await;
    let envelope = peer_envelope("sender", "parent");
    let run = SteerRunPort::new(Some("run-a"));
    let changed = run.clone();
    inbox.owned_fs_hook = Some(Arc::new(move |phase, _| {
        if phase == "maildir_replace" {
            *changed.current.lock().unwrap() = Some("replacement".into());
        }
        Ok(())
    }));
    assert!(matches!(
        inbox
            .deliver_peer_steer(&envelope, &source, &target, "run-a", run.clone())
            .await,
        Err(SessionInboxError::ExpectedRunConflict(
            bamboo_domain::SessionRunConflict {
                reason: bamboo_domain::SessionRunConflictReason::RunChanged,
                ..
            }
        ))
    ));
    let backlog = inbox.inspect("parent").await.unwrap();
    assert_eq!((backlog.pending, backlog.claimed), (0, 0));
    assert!(!backlog.activation_pending());
    assert!(!inbox.was_admitted("parent", &envelope.id).await.unwrap());
    assert_eq!(run.notified.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn peer_steer_publication_error_releases_guard_without_notification_or_delivery() {
    use std::sync::atomic::Ordering::SeqCst;
    let (_temp, store, mut inbox, source, target) = explicit_peer_fixture().await;
    let envelope = peer_envelope("sender", "parent");
    let original = serde_json::to_value(store.expect_session("parent").await).unwrap();
    let run = SteerRunPort::new(Some("run-a"));
    let observed = run.clone();
    inbox.owned_fs_hook = Some(Arc::new(move |phase, _| {
        if phase == "expected_run_matched" {
            assert_eq!(observed.live.load(SeqCst), 1);
            assert_eq!(observed.notified.load(SeqCst), 0);
            return Err(std::io::Error::other(
                "injected final publication I/O failure",
            ));
        }
        Ok(())
    }));
    assert!(matches!(
        inbox
            .deliver_peer_steer(&envelope, &source, &target, "run-a", run.clone())
            .await,
        Err(SessionInboxError::Storage(_))
    ));
    assert_eq!(run.live.load(SeqCst), 0);
    assert_eq!(run.notified.load(SeqCst), 0);
    let dir = inbox.inbox_dir("parent").await.unwrap();
    assert_eq!(std::fs::read_dir(dir.join("new")).unwrap().count(), 0);
    let backlog = inbox.inspect("parent").await.unwrap();
    assert_eq!((backlog.pending, backlog.claimed), (0, 0));
    assert!(!backlog.activation_pending());
    assert!(!inbox.was_admitted("parent", &envelope.id).await.unwrap());
    assert_eq!(
        serde_json::to_value(store.expect_session("parent").await).unwrap(),
        original
    );
    inbox.owned_fs_hook = None;
    let accepted = inbox
        .deliver_peer_steer(&envelope, &source, &target, "run-a", run.clone())
        .await
        .unwrap();
    assert!(!accepted.replayed);
    assert_eq!(accepted.delivery.generation, 2);
    assert!(accepted.active_delivery_notified);
    assert_eq!(run.notified.load(SeqCst), 1);
}

#[tokio::test]
async fn peer_steer_rejects_impossible_replayed_generations_without_owner_check_or_repair() {
    for acknowledged in [false, true] {
        for generation in [0_u64, 20] {
            let (_temp, store, inbox, source, target) = explicit_peer_fixture().await;
            let envelope = peer_envelope("sender", "parent");
            inbox
                .deliver_peer_steer(
                    &envelope,
                    &source,
                    &target,
                    "run-a",
                    SteerRunPort::new(Some("run-a")),
                )
                .await
                .unwrap();
            let dir = inbox.inbox_dir("parent").await.unwrap();
            if acknowledged {
                let claim = inbox
                    .claim_for_turn("parent", 1, Some("run-a"))
                    .await
                    .unwrap()
                    .remove(0);
                let mut checkpoint = store.expect_session("parent").await;
                checkpoint.add_message(envelope.to_provider_message().unwrap());
                checkpoint
                    .session_inbox_admission_mut()
                    .record(envelope.id.clone(), claim.generation);
                store.save_session(&checkpoint).await.unwrap();
                inbox.ack("parent", &claim).await.unwrap();
                let path = FileSessionInbox::admitted_path(&dir, &envelope.id);
                let mut raw: serde_json::Value =
                    serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
                raw["generation"] = serde_json::json!(generation);
                std::fs::write(path, serde_json::to_vec(&raw).unwrap()).unwrap();
            } else {
                let path = std::fs::read_dir(dir.join("new"))
                    .unwrap()
                    .next()
                    .unwrap()
                    .unwrap()
                    .path();
                let name = path.file_name().unwrap().to_string_lossy();
                let suffix = name.split_once('-').unwrap().1;
                std::fs::rename(
                    &path,
                    dir.join("new").join(format!("{generation:020}-{suffix}")),
                )
                .unwrap();
            }
            let before = steer_files(&dir);
            let restarted = SteerRunPort::new(None);
            assert!(inbox
                .deliver_peer_steer(&envelope, &source, &target, "run-a", restarted.clone())
                .await
                .is_err());
            assert_eq!(restarted.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
            assert_eq!(steer_files(&dir), before);
        }
    }
}

#[test]
fn peer_steer_final_publication_job_retains_run_and_peer_authority_after_shutdown() {
    use super::owned_lifetime_tests::{Fixture, Parked};
    use std::sync::atomic::Ordering::SeqCst;
    let fixture = Fixture::new();
    let (source, target) = fixture.runtime.block_on(async {
        let root = fixture.store.expect_session("target").await;
        let child = Session::new_child_of("sender", &root, "model", "task");
        fixture.store.save_session(&child).await.unwrap();
        (
            bamboo_domain::ActorSession::from_session(&child).unwrap(),
            bamboo_domain::ActorSession::from_session(&root).unwrap(),
        )
    });
    let envelope = peer_envelope("sender", "target");
    let wrapper = FileSessionInbox::wrapper(
        &envelope,
        1,
        Some(SessionInboxActivationIntent::for_expected_run("run-a").unwrap()),
    );
    let path = fixture
        .dir
        .join("new")
        .join(format!("{:020}-{}.json", 1, wrapper.id.0));
    let run = SteerRunPort::new(Some("run-a"));
    let delivery_run = run.clone();
    let delivery = envelope.clone();
    let mut parked = Parked::start(
        fixture.inbox.clone(),
        "expected_run_matched",
        path,
        move |inbox| async move {
            inbox
                .deliver_peer_steer(&delivery, &source, &target, "run-a", delivery_run)
                .await
                .map(|_| ())
        },
    );
    parked.shutdown();
    fixture.assert_physical_locks(true);
    assert_eq!(run.live.load(SeqCst), 1);
    assert_eq!(run.notified.load(SeqCst), 0);
    parked.barrier.release();
    let claims = fixture
        .runtime
        .block_on(fixture.inbox.claim_for_turn("target", 1, Some("run-a")))
        .unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].envelope, envelope);
    assert_eq!(run.live.load(SeqCst), 0);
    assert_eq!(run.notified.load(SeqCst), 1);
}
