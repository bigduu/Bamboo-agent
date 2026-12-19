//! Parent-outcome writes and ordinary Root input admission over a real V2
//! store and bound repository. Server ParentRequest decisions have separate
//! Host fixtures.

use std::{io, sync::Arc, time::Duration};

use bamboo_agent_core::tools::context::{root_actor_tool_writer, with_root_actor_tool_writer};
use bamboo_domain::{
    ActorActivation, ActorActivationFinish, ActorActivationStatus, ActorDirectoryPort, Message,
    Role, RootActorExecutionBinding, RuntimeSessionPersistence, Session, SessionActivationPolicy,
    SessionChildOutcome, SessionInboxConsumerId, SessionInboxLeaseRequest, SessionInboxLimits,
    SessionInboxPort, SessionMessageBody, SessionMessageEnvelope, SessionMessageId,
    SessionMessageKind, SessionMessageSource, Storage,
};
use bamboo_engine::{read_cached_session, SessionRepository, SessionSnapshot};
use bamboo_storage::{LockedSessionStore, SessionStoreV2};
use chrono::Utc;
use tokio::sync::oneshot;

#[path = "support/root_parent_outcome_fixture.rs"]
mod fixture;
use fixture::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_parent_outcome_borrows_actual_root_capability_without_finishing_provider_owner() {
    let f = Fixture::new().await;
    let binding = f.bind(&f.host_a, "provider-a").await;
    let before = f.current().await;
    assert_eq!(before.status, ActorActivationStatus::Running);
    assert!(root_actor_tool_writer().is_none());

    let writer = f.host_a.bind_parent_outcome_writer(ROOT).await.unwrap();
    let borrowed = writer.repository().root_actor_writer().unwrap();
    assert_eq!(borrowed.fence, binding.owner.fence);
    assert_eq!(borrowed.created_at, binding.owner.created_at);
    commit(writer.repository(), "HOST_PARENT_CURRENT")
        .await
        .unwrap();
    writer.finish().await.unwrap();

    let after = f.current().await;
    assert_eq!(after.fence(), before.fence());
    assert_eq!(after.status, ActorActivationStatus::Running);
    assert_eq!(after.lease_expires_at, before.lease_expires_at);
    assert_eq!(after.finished_at, None);
    f.assert_marker(&f.host_a, "HOST_PARENT_CURRENT").await;
    finish(binding).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "60-second production lease witness; explicitly required by the fixed native owner"]
async fn surviving_old_runtime_scope_cannot_borrow_successor_or_publish_main_and_cache() {
    assert_stale_runtime_is_fenced(Fixture::new().await, Duration::from_secs(60)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_parent_control_commits_and_finishes_while_unbound_runtime_cannot_mint() {
    let f = Fixture::new().await;
    let binding = f.bind(&f.host_a, "initial-provider").await;
    let original_fence = binding.owner.fence.clone();
    finish(binding).await;
    let before = f.current().await;
    let bytes = f.main_bytes();
    let cache = cache_value(&f.host_a);
    with_root_actor_tool_writer(None, async {
        assert!(matches!(root_actor_tool_writer(), Some(None)));
        assert!(f.host_a.bind_parent_outcome_writer(ROOT).await.is_err());
    })
    .await;
    assert_eq!(f.current().await.fence(), before.fence());
    assert_eq!(f.main_bytes(), bytes);
    assert_eq!(cache_value(&f.host_a), cache);

    let writer = f.host_a.bind_parent_outcome_writer(ROOT).await.unwrap();
    let owner = writer.repository().root_actor_writer().unwrap();
    assert!(owner.fence.attempt > original_fence.attempt);
    assert_eq!(f.current().await.fence(), owner.fence);
    assert_eq!(f.current().await.status, ActorActivationStatus::Running);
    commit(writer.repository(), "IDLE_PARENT_TERMINAL")
        .await
        .unwrap();
    writer.finish().await.unwrap();
    f.assert_marker(&f.host_a, "IDLE_PARENT_TERMINAL").await;
    let terminal = f.current().await;
    assert_eq!(terminal.fence(), owner.fence);
    assert_eq!(terminal.status, ActorActivationStatus::Succeeded);
    assert!(terminal.finished_at.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn weak_host_route_rebinds_activated_parent_deadline_cas_without_keeping_host_alive() {
    let f = Fixture::new().await;
    let binding = f.bind(&f.host_a, "initial-provider").await;
    let route = f.host_a.downgrade_parent_outcome_route();
    finish(binding).await;

    // This mirrors the deadline job's fresh repository: no inherited owner,
    // directory or writer registry until the original weak route is rebound.
    let fresh = repository(f.b.clone());
    assert!(!fresh.root_actor_execution_required(&f.root));
    let rebound = route
        .rebind(fresh)
        .expect("live Host route restores authority routing");
    assert!(rebound.root_actor_execution_required(&f.root));
    let writer = rebound.bind_parent_outcome_writer(ROOT).await.unwrap();
    let control = writer.repository().root_actor_writer().unwrap();
    // Decision semantics remain the existing caller's CAS; this fixture only
    // proves that its full Main/cache publication uses the named Root writer.
    commit(writer.repository(), "DEADLINE_DENY_TERMINAL")
        .await
        .unwrap();
    writer.finish().await.unwrap();
    f.assert_marker(&rebound, "DEADLINE_DENY_TERMINAL").await;
    assert_eq!(f.current().await.fence(), control.fence);
    assert_eq!(f.current().await.status, ActorActivationStatus::Succeeded);

    // Drop both borrowed/control bindings and every route-bearing repository.
    // The fixture's store Arc may remain; it must not keep the Host registry.
    drop(rebound);
    drop(f.host_a);
    assert!(route.rebind(repository(f.b.clone())).is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn root_input_ack_recovery_preserves_a_later_owned_prompt_checkpoint() {
    let f = Fixture::new().await;
    let binding = f.bind(&f.host_a, "prompt-recovery").await;
    let raw = Arc::new(bamboo_storage::FileSessionInbox::new(
        f.a.clone(),
        SessionInboxLimits::default(),
    ));
    let envelope = SessionMessageEnvelope::user_input(ROOT, "prompt turn")
        .with_root_chat_prompt("PROMPT_A".into())
        .unwrap();
    raw.deliver_with_activation_intent(
        &envelope,
        SessionActivationPolicy::InterruptSpecificWait,
        None,
    )
    .await
    .unwrap();
    let inbox =
        f.a.bind_root_actor_inbox(&binding.owner, raw.clone())
            .unwrap();
    let claim = inbox
        .claim_owned(
            ROOT,
            1,
            Some("prompt-recovery"),
            &SessionInboxLeaseRequest {
                consumer: SessionInboxConsumerId::new(),
                now: Utc::now(),
                duration: chrono::Duration::seconds(2),
            },
        )
        .await
        .unwrap()
        .remove(0);

    // A full actual Root checkpoint reached Main before its exact input ACK.
    let mut committed = f.a.load_session(ROOT).await.unwrap().unwrap();
    committed.messages.insert(0, Message::system("PROMPT_A"));
    committed.add_message(envelope.to_provider_message().unwrap());
    committed
        .session_inbox_admission_mut()
        .record(envelope.id.clone(), claim.claim.generation);
    f.a.save_root_actor_runtime(&binding.owner, &committed, false, Arc::new(|_| {}))
        .await
        .unwrap();
    assert!(!raw.was_admitted(ROOT, &envelope.id).await.unwrap());

    // Another owned context update is committed before the lost ACK recovers.
    committed
        .messages
        .retain(|message| message.role != Role::System);
    committed.messages.insert(0, Message::system("PROMPT_B"));
    f.a.save_root_actor_runtime(&binding.owner, &committed, false, Arc::new(|_| {}))
        .await
        .unwrap();
    while Utc::now() < claim.lease.expires_at {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let mut recovered = f.a.load_session(ROOT).await.unwrap().unwrap();
    let admission = binding
        .persistence
        .admit_root_inbox(&mut recovered, raw.clone(), Some("prompt-recovery"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(admission.merged, 0);
    assert!(admission.admission_error.is_none(), "{admission:?}");
    assert!(raw.was_admitted(ROOT, &envelope.id).await.unwrap());
    let canonical = f.a.load_session(ROOT).await.unwrap().unwrap();
    let cached = read_cached_session(f.host_a.cache(), ROOT).unwrap();
    for session in [&recovered, &canonical, &cached] {
        assert_eq!(count(session, "PROMPT_A"), 0);
        assert_eq!(count(session, "PROMPT_B"), 1);
        assert_eq!(count(session, "prompt turn"), 1);
        assert_eq!(session.messages[0].content, "PROMPT_B");
        assert_eq!(
            session
                .messages
                .iter()
                .filter(|message| message.role == Role::System)
                .count(),
            1
        );
    }
    finish(binding).await;
}

fn child_outcome(child_id: &str, result: String) -> SessionMessageEnvelope {
    SessionMessageEnvelope {
        id: SessionMessageId::new(),
        source: SessionMessageSource::Runtime {
            subsystem: "child_completion_coordinator".into(),
        },
        target_session_id: ROOT.into(),
        kind: SessionMessageKind::ChildOutcome,
        body: SessionMessageBody::ChildOutcome(SessionChildOutcome {
            child_session_id: child_id.into(),
            status: "completed".into(),
            result: Some(result),
            error: None,
            provider_message: None,
        }),
        created_at: Utc::now(),
        thread_id: None,
        in_reply_to: None,
        attempt: None,
        correlation_id: Some(format!("child_completion:{child_id}")),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_root_defers_over_budget_child_outcomes_at_the_provider_boundary() {
    let f = Fixture::new().await;
    let binding = f.bind(&f.host_a, "child-outcome-budget").await;
    let limit = 8 * 1024;
    let raw = Arc::new(bamboo_storage::FileSessionInbox::new(
        f.a.clone(),
        SessionInboxLimits {
            max_payload_bytes: limit,
            ..SessionInboxLimits::default()
        },
    ));
    let first = child_outcome("first-child", "a".repeat(3 * 1024));
    let input = SessionMessageEnvelope::user_input(ROOT, "ordinary direction ".repeat(150));
    let second = child_outcome("second-child", "b".repeat(3 * 1024));
    let deferred = child_outcome("deferred-child", "c".repeat(3 * 1024));
    let tail = child_outcome("small-later-child", "small result".into());
    let size = |envelope: &SessionMessageEnvelope| serde_json::to_vec(envelope).unwrap().len();
    let initial_outcomes = size(&first) + size(&second);
    assert!(initial_outcomes + size(&tail) <= limit);
    assert!(initial_outcomes + size(&input) > limit);
    assert!(initial_outcomes + size(&deferred) > limit);
    let delivered = [&first, &input, &second, &deferred, &tail];
    let mut receipts = Vec::with_capacity(delivered.len());
    for envelope in delivered {
        let receipt = raw.deliver(envelope).await.unwrap();
        let policy = if envelope.kind == SessionMessageKind::ChildOutcome {
            SessionActivationPolicy::RespectSpecificWait
        } else {
            SessionActivationPolicy::InterruptSpecificWait
        };
        raw.mark_activation_eligible(ROOT, receipt.generation, policy)
            .await
            .unwrap();
        receipts.push(receipt);
    }

    let mut live = f.a.load_session(ROOT).await.unwrap().unwrap();
    let initial = binding
        .persistence
        .admit_root_inbox(&mut live, raw.clone(), Some("child-outcome-budget"))
        .await
        .unwrap()
        .unwrap();
    assert!(initial.admission_error.is_none(), "{initial:?}");
    let ids = |admission: &bamboo_domain::RootInboxAdmission| {
        admission
            .committed_messages
            .iter()
            .map(|message| message.id.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(initial.merged, 3);
    assert_eq!(
        ids(&initial),
        [&first, &input, &second].map(|envelope| envelope.id.to_string())
    );
    let first_snapshot = f.b.load_session(ROOT).await.unwrap().unwrap();
    for envelope in [&deferred, &tail] {
        assert!(!raw.was_admitted(ROOT, &envelope.id).await.unwrap());
        assert!(first_snapshot
            .messages
            .iter()
            .all(|message| message.id != envelope.id.as_str()));
    }
    let leases = raw.inspect_owned_leases(ROOT, 8, Utc::now()).await.unwrap();
    assert_eq!(leases.len(), 1);
    let lease = &leases[0];
    assert_eq!(lease.generation, receipts[3].generation);
    assert!(
        lease.expired,
        "the deferred lease is immediately reclaimable"
    );
    assert_eq!(lease.failure_count, 0);
    assert!(lease.retry_after.is_none());

    let subsequent = binding
        .persistence
        .admit_root_inbox(&mut live, raw.clone(), Some("child-outcome-budget"))
        .await
        .unwrap()
        .unwrap();
    assert!(subsequent.admission_error.is_none(), "{subsequent:?}");
    assert_eq!(subsequent.merged, 2);
    assert_eq!(
        ids(&subsequent),
        [&deferred, &tail].map(|envelope| envelope.id.to_string())
    );
    let final_snapshot = f.b.load_session(ROOT).await.unwrap().unwrap();
    for envelope in delivered {
        assert!(raw.was_admitted(ROOT, &envelope.id).await.unwrap());
        let mut matching = final_snapshot
            .messages
            .iter()
            .filter(|message| message.id == envelope.id.as_str());
        assert!(bamboo_domain::is_matching_session_message(
            matching.next().unwrap(),
            envelope
        ));
        assert!(matching.next().is_none());
    }
    finish(binding).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_root_admits_an_older_outcome_that_exceeds_the_current_batch_on_its_own() {
    let f = Fixture::new().await;
    let binding = f.bind(&f.host_a, "older-child-outcome").await;
    let limit = 8 * 1024;
    let older_inbox = bamboo_storage::FileSessionInbox::new(
        f.a.clone(),
        SessionInboxLimits {
            max_payload_bytes: 2 * limit,
            ..SessionInboxLimits::default()
        },
    );
    let older = child_outcome("older-large-child", "large result ".repeat(800));
    let following = child_outcome("following-small-child", "small result".into());
    assert!(serde_json::to_vec(&older).unwrap().len() > limit);
    for envelope in [&older, &following] {
        let receipt = older_inbox.deliver(envelope).await.unwrap();
        older_inbox
            .mark_activation_eligible(
                ROOT,
                receipt.generation,
                SessionActivationPolicy::RespectSpecificWait,
            )
            .await
            .unwrap();
    }

    let raw = Arc::new(bamboo_storage::FileSessionInbox::new(
        f.a.clone(),
        SessionInboxLimits {
            max_payload_bytes: limit,
            ..SessionInboxLimits::default()
        },
    ));
    let mut live = f.a.load_session(ROOT).await.unwrap().unwrap();
    for (expected, pending) in [(&older, Some(&following)), (&following, None)] {
        let result = binding
            .persistence
            .admit_root_inbox(&mut live, raw.clone(), Some("older-child-outcome"))
            .await
            .unwrap()
            .unwrap();
        assert!(result.admission_error.is_none(), "{result:?}");
        assert_eq!(result.merged, 1);
        assert!(bamboo_domain::is_matching_session_message(
            &result.committed_messages[0],
            expected
        ));
        assert!(raw.was_admitted(ROOT, &expected.id).await.unwrap());
        if let Some(pending) = pending {
            assert!(!raw.was_admitted(ROOT, &pending.id).await.unwrap());
        }
    }
    finish(binding).await;
}
