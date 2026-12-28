use super::*;
use crate::external_agents::runtime::CompositeExternalChildRunner;
use crate::session_app::child_completion_coordinator::session_resume_lock;
use bamboo_domain::{AgentRuntimeState, AgentStatusState, ChildWaitPolicy, SuspensionState};

async fn waiting_worker(harness: &Harness) -> Session {
    let worker = harness.child("worker", "Collect both findings").await;
    let first = harness.child_of(&worker, "one", "First finding").await;
    let second = harness.child_of(&worker, "two", "Second finding").await;
    harness
        .store
        .begin_host_run(&worker, "prior")
        .await
        .unwrap();
    let (worker, pending) = harness
        .store
        .register_child_wait_control_plane(
            &worker,
            &[(first.id, None), (second.id, None)],
            ChildWaitPolicy::All,
            false,
            Arc::new(|_| {}),
        )
        .await
        .unwrap();
    assert_eq!(pending, 2);
    assert_eq!(worker.host_run_id(), Some("prior"));
    harness
        .store
        .load_session(&worker.id)
        .await
        .unwrap()
        .unwrap()
}

async fn clear_wait(harness: &Harness, expected: &Session) -> io::Result<bool> {
    let mut updated = expected.clone();
    updated.metadata.remove("runtime.suspend_reason");
    updated
        .agent_runtime_state
        .as_mut()
        .unwrap()
        .waiting_for_children = None;
    harness
        .store
        .compare_exchange_child_wait_control_plane(expected, &mut updated, true, Arc::new(|_| {}))
        .await
}

#[tokio::test]
async fn overlapping_completion_waits_for_the_successor_host_without_bypassing_fencing() {
    let home = tempfile::tempdir().unwrap();
    let harness = Harness::open(home.path(), &root_id(), ProviderControl::new().provider, 1).await;
    let mut worker = waiting_worker(&harness).await;
    let prior = worker.clone();
    // The reserved snapshot predates registration. Absence of a wait in
    // that snapshot does not authorize clobbering a newer durable wait.
    worker
        .agent_runtime_state
        .as_mut()
        .unwrap()
        .waiting_for_children = None;
    worker.metadata.remove("runtime.suspend_reason");
    let run = "reactivation";
    let registration = harness.router.register_run(&worker.id, run).await.unwrap();
    let lease = session_resume_lock(&worker.id);
    let mut startup = ChildStartupWait::new(Some(&lease));
    let runner = CompositeExternalChildRunner::new(vec![harness.runner.clone()]);
    let persistence = runner
        .prepare_child_startup(&worker, run, CancellationToken::new(), &mut startup)
        .await
        .unwrap()
        .unwrap();

    // Stop in the exact interval between Actor claim and begin_host_run.
    // The old Host is still fenced here, even for a matching wait.
    let error = clear_wait(&harness, &prior).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Host runtime writer was superseded"),
        "{error}"
    );
    let completion = async {
        let lock = session_resume_lock(&prior.id);
        let _held = lock.lock().await;
        let durable = harness
            .store
            .load_session(&prior.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(durable.host_run_id(), Some(run));
        assert!(clear_wait(&harness, &durable).await.unwrap());
        assert!(
            !clear_wait(&harness, &durable).await.unwrap(),
            "a duplicate cannot clear twice"
        );
    };
    tokio::pin!(completion);
    assert!(futures::poll!(&mut completion).is_pending());
    assert!(lease.try_lock().is_err());
    startup.reconcile(&mut worker, run);
    assert_eq!(
        worker
            .agent_runtime_state
            .as_ref()
            .unwrap()
            .waiting_for_children,
        prior
            .agent_runtime_state
            .as_ref()
            .unwrap()
            .waiting_for_children,
    );
    harness.store.begin_host_run(&worker, run).await.unwrap();
    worker.set_host_run_id(run);
    worker.set_last_run_status("running");
    persistence.save_runtime_session(&mut worker).await.unwrap();
    drop(startup);
    tokio::time::timeout(WAIT, completion).await.unwrap();
    let latest = harness
        .store
        .load_session(&worker.id)
        .await
        .unwrap()
        .unwrap();
    assert!(latest
        .agent_runtime_state
        .as_ref()
        .unwrap()
        .waiting_for_children
        .is_none());
    runner.abandon_child_execution(&latest, run).await.unwrap();
    registration.finish(0).await.unwrap();
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn waiting_for_capacity_allows_completion_and_does_not_rearm_a_cleared_wait() {
    let home = tempfile::tempdir().unwrap();
    let harness = Harness::open(home.path(), &root_id(), ProviderControl::new().provider, 1).await;
    let mut worker = waiting_worker(&harness).await;
    let run = "queued-reactivation";
    let state = worker.agent_runtime_state.as_mut().unwrap();
    state.status = AgentStatusState::Suspended;
    state.suspension = Some(SuspensionState {
        reason: "waiting_for_children".into(),
        suspended_at: chrono::Utc::now(),
        resumable: true,
        hook_point: Some("AfterToolExecution".into()),
    });
    worker.metadata.insert(
        "agent.runtime.state".into(),
        serde_json::to_string(state).unwrap(),
    );
    let registration = harness.router.register_run(&worker.id, run).await.unwrap();
    let lease = session_resume_lock(&worker.id);
    let mut startup = ChildStartupWait::new(Some(&lease));
    let slot = harness
        .runner
        .admission
        .clone()
        .acquire_many_owned(harness.runner.admission.available_permits() as u32)
        .await
        .unwrap();
    let persistence = {
        let prepare = harness.runner.prepare_child_startup(
            &worker,
            run,
            CancellationToken::new(),
            &mut startup,
        );
        tokio::pin!(prepare);
        assert!(futures::poll!(&mut prepare).is_pending());
        {
            let _held = lease
                .try_lock()
                .expect("descendant callback must not wait for its own slot");
            assert!(clear_wait(&harness, &worker).await.unwrap());
        }
        drop(slot);
        tokio::time::timeout(WAIT, prepare)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    };
    startup.reconcile(&mut worker, run);
    let assert_clear = |session: &Session| {
        let state = session.agent_runtime_state.as_ref().unwrap();
        assert!(state.waiting_for_children.is_none());
        assert!(state.suspension.is_none());
        assert_ne!(state.status, AgentStatusState::Suspended);
        assert!(!session.metadata.contains_key("runtime.suspend_reason"));
        if let Some(mirror) = session.metadata.get("agent.runtime.state") {
            let mirror = serde_json::from_str::<AgentRuntimeState>(mirror).unwrap();
            assert!(mirror.waiting_for_children.is_none());
            assert!(mirror.suspension.is_none());
            assert_ne!(mirror.status, AgentStatusState::Suspended);
        }
    };
    assert!(worker.metadata.contains_key("agent.runtime.state"));
    assert_clear(&worker);
    harness.store.begin_host_run(&worker, run).await.unwrap();
    worker.set_host_run_id(run);
    worker.set_last_run_status("running");
    persistence.save_runtime_session(&mut worker).await.unwrap();
    drop(startup);
    let latest = harness
        .store
        .load_session(&worker.id)
        .await
        .unwrap()
        .unwrap();
    assert_clear(&latest);
    harness
        .runner
        .abandon_child_execution(&latest, run)
        .await
        .unwrap();
    registration.finish(0).await.unwrap();
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancelling_during_a_completion_releases_capacity_before_actor_claim() {
    cancel_while_locked(false).await;
}

#[tokio::test]
async fn shutdown_can_drain_preparations_while_a_completion_holds_the_lock() {
    cancel_while_locked(true).await;
}

async fn cancel_while_locked(shutdown: bool) {
    let home = tempfile::tempdir().unwrap();
    let harness = Harness::open(home.path(), &root_id(), ProviderControl::new().provider, 1).await;
    let worker = waiting_worker(&harness).await;
    let run = "cancelled-reactivation";
    let registration = harness.router.register_run(&worker.id, run).await.unwrap();
    let lease = session_resume_lock(&worker.id);
    let held = lease.lock().await;
    let mut startup = ChildStartupWait::new(Some(&lease));
    let cancel = CancellationToken::new();
    let before = harness.runner.admission.available_permits();
    {
        let prepare =
            harness
                .runner
                .prepare_child_startup(&worker, run, cancel.clone(), &mut startup);
        tokio::pin!(prepare);
        assert!(futures::poll!(&mut prepare).is_pending());
        assert_eq!(harness.runner.admission.available_permits(), before - 1);
        let abort = async {
            if shutdown {
                harness.runner.shutdown().await.unwrap();
            } else {
                cancel.cancel();
            }
        };
        let (_, result) = tokio::time::timeout(WAIT, async { tokio::join!(abort, prepare) })
            .await
            .unwrap();
        assert!(matches!(
            result,
            Err(ChildPreparationError::ResumeWaitCancelled)
        ));
    }
    assert_eq!(harness.runner.admission.available_permits(), before);
    drop(held);
    assert!(lease.try_lock().is_ok());
    let latest = harness
        .store
        .load_session(&worker.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(latest.host_run_id(), Some("prior"));
    assert!(latest
        .agent_runtime_state
        .as_ref()
        .unwrap()
        .waiting_for_children
        .is_some());
    registration.finish(0).await.unwrap();
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn ordinary_inbox_follow_up_returns_to_the_lock_holder_before_startup() {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let mut harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 1).await;
    let child = harness.child("follow-up", "first input").await;
    harness.launch(&child).await.unwrap();
    control.next().await.complete("first result");
    assert_eq!(harness.completion().await.1, "completed");
    harness.assert_terminal(&child, "completed").await;
    let lease = session_resume_lock(&child.id);
    let held = lease.lock().await;
    let envelope = SessionMessageEnvelope::user_input(&child.id, "ordinary follow-up");
    let admission = harness.messenger.admit(envelope.clone()).await.unwrap();
    harness
        .messenger
        .prepare_activation(&admission)
        .await
        .unwrap();
    let before = harness.runner.admission.available_permits();
    tokio::time::timeout(WAIT, async {
        harness
            .router
            .reconcile_wake(&child.id, chrono::Utc::now())
            .await
            .unwrap();
        // Reserved activation returns to a caller that may still hold the
        // lock (e.g. Bash completion), without awaiting Child readiness.
        while harness.runner.admission.available_permits() == before {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        control.calls.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    drop(held);
    let call = control.next().await;
    assert!(
        lease.try_lock().is_ok(),
        "running an Agent must not retain the lock"
    );
    assert!(call.sees("first result"));
    assert!(call.messages.iter().any(|m| m.id == envelope.id.as_str()));
    call.complete("second result");
    assert_eq!(harness.completion().await.1, "completed");
    let saved = harness.assert_terminal(&child, "completed").await;
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|m| m.id == envelope.id.as_str())
            .count(),
        1
    );
    let inbox = harness.inbox.inspect(&child.id).await.unwrap();
    assert_eq!(inbox.pending + inbox.claimed, 0);
    harness.runner.shutdown().await.unwrap();
}

#[tokio::test]
async fn pending_clarification_still_blocks_inbox_reactivation_before_startup() {
    let home = tempfile::tempdir().unwrap();
    let mut control = ProviderControl::new();
    let harness = Harness::open(home.path(), &root_id(), control.provider.clone(), 1).await;
    let mut child = harness.child("clarify", "initial task").await;
    child.set_pending_question(
        "clarify-call".into(),
        "AskUserQuestion".into(),
        "Which input?".into(),
        vec!["first".into(), "second".into()],
        false,
    );
    child.set_last_run_status("suspended");
    child.metadata.insert(
        "runtime.suspend_reason".into(),
        "awaiting_clarification".into(),
    );
    harness.store.save_session(&child).await.unwrap();
    let lease = session_resume_lock(&child.id);
    let _held = lease.lock().await;
    let envelope = SessionMessageEnvelope::user_input(&child.id, "unrelated steering");
    let admission = harness.messenger.admit(envelope).await.unwrap();
    harness
        .messenger
        .prepare_activation(&admission)
        .await
        .unwrap();
    tokio::time::timeout(
        WAIT,
        harness.router.reconcile_wake(&child.id, chrono::Utc::now()),
    )
    .await
    .unwrap()
    .unwrap();
    let latest = harness
        .store
        .load_session(&child.id)
        .await
        .unwrap()
        .unwrap();
    assert!(latest.has_pending_question());
    assert!(harness.router.current_run_id(&child.id).await.is_none());
    assert_eq!(harness.inbox.inspect(&child.id).await.unwrap().pending, 1);
    assert!(matches!(
        control.calls.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    tokio::time::timeout(WAIT, harness.runner.shutdown())
        .await
        .unwrap()
        .unwrap();
}
