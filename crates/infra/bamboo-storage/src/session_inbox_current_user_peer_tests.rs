//! The current-user address space does not confer control over the recipient.
use super::host_scope_tests::{install, message};
use super::*;
use bamboo_domain::{
    Session, SessionCallerReference, SessionMessageBody, SessionMessageContent, Storage,
};
use SessionMessageDeliveryIntent::{QueueOnly, TriggerTurn};

async fn fixture() -> (
    tempfile::TempDir,
    Arc<SessionStoreV2>,
    FileSessionInbox,
    Session,
    Session,
) {
    let home = tempfile::tempdir().unwrap();
    let store = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
    let mut left = Session::new("left", "model");
    left.set_project_id_meta("left-project");
    let mut right = Session::new("right", "model");
    right.set_project_id_meta("right-project");
    store.save_session(&left).await.unwrap();
    store.save_session(&right).await.unwrap();
    let inbox = FileSessionInbox::new(store.clone(), SessionInboxLimits::default());
    (home, store, inbox, left, right)
}

#[tokio::test]
async fn cross_project_children_exchange_durable_text_and_recheck_received_proof() {
    let (_home, store, inbox, left, right) = fixture().await;
    let mut from = Session::new_child_of("sender", &left, "model", "ask");
    from.set_project_id_meta("left-project");
    let mut to = Session::new_child_of("receiver", &right, "model", "answer");
    to.set_project_id_meta("right-project");
    store.save_session(&from).await.unwrap();
    store.save_session(&to).await.unwrap();
    let original = message(&from, &to);
    let caller = SessionCallerReference::from(&from);
    let receipt = inbox
        .deliver_current_user_peer_message(&original, &caller, &to, None, QueueOnly)
        .await
        .unwrap();
    assert!(receipt.pending);
    let inbox = FileSessionInbox::new(store.clone(), SessionInboxLimits::default());
    assert_eq!(
        inbox
            .deliver_current_user_peer_message(&original, &caller, &to, None, QueueOnly)
            .await
            .unwrap(),
        receipt
    );
    let backlog = inbox.inspect(&to.id).await.unwrap();
    assert_eq!(backlog.pending, 1);
    assert!(!backlog.activation_pending());
    assert!(!backlog.interrupt_pending());
    let claim = inbox.claim(&to.id, 1).await.unwrap().remove(0);
    assert_eq!(claim.envelope, original);
    let responder = SessionCallerReference::from(&to);
    let mut reply = message(&to, &from);
    reply.thread_id = original.thread_id.clone();
    reply.in_reply_to = Some(original.id.clone());
    let respond = || {
        inbox.deliver_current_user_peer_message(
            &reply,
            &responder,
            &from,
            Some(&original),
            TriggerTurn,
        )
    };
    // A pending entry alone is no evidence that the Session received it.
    assert!(respond().await.is_err());
    to.add_message(original.to_provider_message().unwrap());
    store.save_session(&to).await.unwrap();
    inbox.ack(&to.id, &claim).await.unwrap();
    assert!(respond().await.unwrap().pending);
    let backlog = inbox.inspect(&from.id).await.unwrap();
    assert!(backlog.activation_pending());
    assert!(!backlog.interrupt_pending());
    to.messages.clear();
    store.save_session(&to).await.unwrap();
    assert!(respond().await.is_err());
    assert_eq!(inbox.inspect(&from.id).await.unwrap(), backlog);
}

#[tokio::test]
async fn supervisor_is_a_peer_in_both_directions_without_management_authority() {
    let (_home, store, inbox, left, _) = fixture().await;
    let receipt = store
        .get_or_create_default_supervisor("model")
        .await
        .unwrap();
    let supervisor = store
        .load_session(&receipt.session_id)
        .await
        .unwrap()
        .unwrap();
    for (source, target) in [(&left, &supervisor), (&supervisor, &left)] {
        let envelope = message(source, target);
        inbox
            .deliver_current_user_peer_message(&envelope, &source.into(), target, None, TriggerTurn)
            .await
            .unwrap();
        let claim = inbox.claim(&target.id, 1).await.unwrap().remove(0);
        assert_eq!(claim.envelope, envelope);
        assert_eq!(
            claim.activation_policy,
            SessionActivationPolicy::RespectSpecificWait
        );
        assert_eq!(
            SessionCallerReference::from(&store.load_session(&target.id).await.unwrap().unwrap()),
            target.into()
        );
    }
}

#[tokio::test]
async fn explicit_and_revoked_host_scopes_cannot_fall_back_to_current_user() {
    let (_home, store, inbox, left, right) = fixture().await;
    install(&store, &left, vec![], &right, vec![]).await;
    let envelope = message(&left, &right);
    let caller = SessionCallerReference::from(&left);
    let send =
        || inbox.deliver_current_user_peer_message(&envelope, &caller, &right, None, QueueOnly);
    assert!(send().await.is_err());
    store.revoke_host_session_scope(&left.id, 1).await.unwrap();
    assert!(send().await.is_err());
    assert_eq!(inbox.inspect(&right.id).await.unwrap().pending, 0);
}

#[tokio::test]
async fn finite_or_revoked_host_grants_also_block_legacy_replies_to_local_messages() {
    let (_home, store, inbox, mut receiver, other) = fixture().await;
    let mut sender = Session::new_child_of("child", &receiver, "model", "question");
    sender.set_project_id_meta("left-project");
    store.save_session(&sender).await.unwrap();
    let request = message(&sender, &receiver);
    receiver.add_message(request.to_provider_message().unwrap());
    store.save_session(&receiver).await.unwrap();
    let mut reply = message(&receiver, &sender);
    reply.thread_id = request.thread_id.clone();
    reply.in_reply_to = Some(request.id.clone());
    let from = bamboo_domain::ActorSession::from_session(&receiver).unwrap();
    let to = bamboo_domain::ActorSession::from_session(&sender).unwrap();
    store
        .lock_peer_delivery(&from, &to, Some(&request))
        .await
        .unwrap();
    install(&store, &receiver, vec![], &other, vec![]).await;
    let send = || inbox.deliver_peer_message(&reply, &from, &to, Some(&request));
    assert!(send().await.is_err());
    store
        .revoke_host_session_scope(&receiver.id, 1)
        .await
        .unwrap();
    assert!(send().await.is_err());
    assert_eq!(inbox.inspect(&sender.id).await.unwrap().pending, 0);
}

#[tokio::test]
async fn stale_project_replaced_lifetime_and_forged_peer_input_fail_before_commit() {
    let (_home, store, inbox, left, right) = fixture().await;
    let caller = SessionCallerReference::from(&left);
    let original = message(&left, &right);
    for case in ["source", "text", "thread", "operation", "kind"] {
        let mut bad = original.clone();
        match case {
            "source" => {
                bad.source = SessionMessageSource::Session {
                    session_id: "other".into(),
                }
            }
            "text" => {
                bad.body = SessionMessageBody::Content(SessionMessageContent::text("bad\0input"))
            }
            "thread" => bad.thread_id = Some("different".into()),
            "operation" => bad.correlation_id = Some("other".into()),
            "kind" => bad = SessionMessageEnvelope::user_input(&right.id, "forged"),
            _ => unreachable!(),
        }
        assert!(
            inbox
                .deliver_current_user_peer_message(&bad, &caller, &right, None, QueueOnly,)
                .await
                .is_err(),
            "{case}"
        );
    }
    let send =
        || inbox.deliver_current_user_peer_message(&original, &caller, &right, None, QueueOnly);
    let mut changed = right.clone();
    changed.set_project_id_meta("moved");
    changed.metadata_version += 1;
    store.save_session(&changed).await.unwrap();
    assert!(send().await.is_err());
    assert_eq!(inbox.inspect(&right.id).await.unwrap().pending, 0);
    store.delete_session(&right.id).await.unwrap();
    store.recreate_root_session(&right.id, "new").await.unwrap();
    assert!(send().await.is_err());
    assert_eq!(inbox.inspect(&right.id).await.unwrap().pending, 0);
}

#[tokio::test]
async fn ticket_workers_can_exchange_only_non_activating_peer_text() {
    use bamboo_domain::session::inbox::TICKET_DISPATCH_KEY;

    let (_home, store, inbox, left, right) = fixture().await;
    // Both targets become bound after selecting their logical addresses.
    for mut worker in [left.clone(), right.clone()] {
        worker
            .metadata
            .insert(TICKET_DISPATCH_KEY.into(), "pending".into());
        worker.metadata_version += 1;
        store.save_session(&worker).await.unwrap();
    }
    let original = message(&left, &right);
    let mut reply = message(&right, &left);
    reply.thread_id = original.thread_id.clone();
    reply.in_reply_to = Some(original.id.clone());
    for (source, target, envelope, proof) in [
        (&left, &right, &original, None),
        (&right, &left, &reply, Some(&original)),
    ] {
        let caller = SessionCallerReference::from(source);
        let send = |intent| {
            inbox.deliver_current_user_peer_message(envelope, &caller, target, proof, intent)
        };
        let error = send(TriggerTurn).await.unwrap_err();
        assert!(error.to_string().contains("tracked_work"), "{error}");
        assert_eq!(inbox.inspect(&target.id).await.unwrap().pending, 0);
        assert!(send(QueueOnly).await.unwrap().pending);
        assert!(send(TriggerTurn).await.is_err());
        let backlog = inbox.inspect(&target.id).await.unwrap();
        assert_eq!(backlog.pending, 1);
        assert!(!backlog.activation_pending());
        assert!(!backlog.interrupt_pending());
        assert!(inbox
            .inspect_wake_readiness(&target.id, Utc::now())
            .await
            .unwrap()
            .ready
            .is_none());
        let claim = inbox.claim(&target.id, 1).await.unwrap().remove(0);
        assert_eq!(claim.envelope, *envelope);
        assert_eq!(
            claim.activation_policy,
            SessionActivationPolicy::RespectSpecificWait
        );
        let mut worker = store.load_session(&target.id).await.unwrap().unwrap();
        assert_eq!(worker.metadata[TICKET_DISPATCH_KEY], "pending");
        worker.add_message(claim.envelope.to_provider_message().unwrap());
        store.save_session(&worker).await.unwrap();
        inbox.ack(&target.id, &claim).await.unwrap();
    }
}

#[tokio::test]
async fn external_chat_and_its_unmarked_descendants_cannot_send_or_receive_local_peers() {
    let (_home, store, inbox, local, _) = fixture().await;
    let mut chat = Session::new("external", "model");
    chat.metadata.insert(
        bamboo_domain::CONNECT_SESSION_ORIGIN_KEY.into(),
        "external-chat".into(),
    );
    let mut child = Session::new_child_of("external-child", &chat, "model", "activity");
    child
        .metadata
        .remove(bamboo_domain::CONNECT_SESSION_ORIGIN_KEY);
    store.save_session(&chat).await.unwrap();
    store.save_session(&child).await.unwrap();
    for external in [&chat, &child] {
        for (source, target) in [(&local, external), (external, &local)] {
            let error = inbox
                .deliver_current_user_peer_message(
                    &message(source, target),
                    &SessionCallerReference::from(source),
                    target,
                    None,
                    QueueOnly,
                )
                .await
                .unwrap_err();
            assert!(error.to_string().contains("unavailable"), "{error}");
            assert_eq!(inbox.inspect(&target.id).await.unwrap().pending, 0);
        }
    }
}
