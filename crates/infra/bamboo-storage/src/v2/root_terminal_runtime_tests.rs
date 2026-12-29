//! Fresh synthetic Roots, actual Actor/Runtime/Main commits, no real Sessions.
use super::*;
use crate::v2::{default_actor_context_tests::DefaultWriteHook, DurableWritePhase};
use bamboo_domain::{
    Message, SessionInboxConsumerId, SessionInboxLeaseRequest, SessionInboxLimits,
    SessionInboxPort, SessionMessageEnvelope, Storage, SuspensionState,
};
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
async fn root_terminal_unactivated_legacy_host_is_unknown_after_actual_main_fault() {
    for phase in [
        DurableWritePhase::BeforeReplace,
        DurableWritePhase::AfterReplace,
    ] {
        let home = tempfile::tempdir().unwrap();
        let store = SessionStoreV2::new(home.path().into()).await.unwrap();
        let mut root = Session::new("unactivated-root", "model");
        root.session_version = None;
        root.agent_runtime_state = Some(AgentRuntimeState::new("legacy-run-A"));
        root.agent_runtime_state.as_mut().unwrap().status = AgentStatusState::Initializing;
        root.set_last_run_status("running");
        store.save_session(&root).await.unwrap();
        root.set_last_run_status("completed");
        let fault = DefaultWriteHook::install(&store, "session.json", phase, true);
        fault.release();
        assert!(store.save_session(&root).await.is_err());
        *store.default_write_hook.lock().unwrap() = None;
        store.flush_search_index().await;
        drop(store);
        let reopened = SessionStoreV2::new(home.path().into()).await.unwrap();
        let observed = reopened.load_session(&root.id).await.unwrap().unwrap();
        let path = home.path().join("sessions/unactivated-root/runtime.json");
        let before = fs::read(&path).await.unwrap();
        assert!(reopened
            .reconcile_session_runtime(
                &observed,
                Utc::now(),
                None,
                Arc::new(|_| panic!("unactivated legacy Root has no current run proof"))
            )
            .await
            .unwrap()
            .is_none());
        assert_eq!(fs::read(&path).await.unwrap(), before);
        assert!(!path.with_file_name("actor-authority.json").exists());
        reopened.flush_search_index().await;
    }
}

struct Fixture {
    home: tempfile::TempDir,
    store: Arc<SessionStoreV2>,
    root: Session,
    owner: RootActorRuntimeWrite,
    expires: DateTime<Utc>,
}
impl Fixture {
    async fn new(supervised: bool, seconds: i64) -> Self {
        let home = tempfile::tempdir().unwrap();
        let store = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
        let mut root = Session::new("root-terminal-fixture", "model");
        root.set_project_id_meta("synthetic-project");
        root.session_version = None; // compatible legacy requires no migration
        root.add_message(Message::user("retained original input"));
        root.agent_runtime_state = Some(AgentRuntimeState::new(&root.id));
        root.agent_runtime_state
            .as_mut()
            .unwrap()
            .round
            .current_round = 8;
        root.agent_runtime_state
            .as_mut()
            .unwrap()
            .tools
            .active_tool_calls = 1;
        root.set_last_run_status("running");
        store.save_session(&root).await.unwrap();
        let raw = Arc::new(crate::FileSessionInbox::new(
            store.clone(),
            SessionInboxLimits::default(),
        ));
        let input = if supervised {
            let supervisor: bamboo_domain::SupervisorReference = (&store
                .get_or_create_default_supervisor("model")
                .await
                .unwrap())
                .into();
            let source = store
                .load_session(&supervisor.session_id)
                .await
                .unwrap()
                .unwrap();
            let target = store
                .inspect_supervisor_current_user_target(&supervisor, &root.id)
                .await
                .unwrap();
            let mut message =
                SessionMessageEnvelope::user_input(&root.id, "actual supervised Root input");
            message.id = bamboo_domain::supervisor_current_user_message_id(
                &supervisor,
                &target,
                "terminal-operation",
            );
            message.source = bamboo_domain::SessionMessageSource::Session {
                session_id: supervisor.session_id.clone(),
            };
            message.kind = bamboo_domain::SessionMessageKind::PeerMessage;
            message.correlation_id = Some("terminal-operation".into());
            let receipt = raw
                .deliver_supervisor_current_user_followup(
                    &bamboo_domain::SessionCallerReference::from(&source),
                    &supervisor,
                    &target,
                    &message,
                )
                .await
                .unwrap();
            Some((message, receipt.generation))
        } else {
            None
        };
        let now = Utc::now();
        let expires = now + chrono::Duration::seconds(seconds);
        let activation = store
            .claim_root_activation_observed(
                &ActorActivationClaim {
                    actor_id: root.id.clone(),
                    run_id: "root-run-A".into(),
                    lease_owner: "private-owner-A".into(),
                    lease_expires_at: expires,
                    inbox_generation: 0,
                    placement_ref: None,
                    now,
                },
                &root,
            )
            .await
            .unwrap();
        store
            .start_activation(&activation.fence(), now)
            .await
            .unwrap();
        let owner = RootActorRuntimeWrite {
            fence: activation.fence(),
            created_at: root.created_at,
            conversation_generation: root.conversation_generation_observation(),
        };
        if let Some((message, generation)) = input {
            let bound = store.bind_root_actor_inbox(&owner, raw.clone()).unwrap();
            let claim = bound
                .claim_owned(
                    &root.id,
                    1,
                    Some(&owner.fence.run_id),
                    &SessionInboxLeaseRequest {
                        consumer: SessionInboxConsumerId::new(),
                        now: Utc::now(),
                        duration: chrono::Duration::seconds(30)
                            .min(expires - Utc::now() - chrono::Duration::milliseconds(100)),
                    },
                )
                .await
                .unwrap()
                .remove(0);
            root.add_message(message.to_provider_message().unwrap());
            root.session_inbox_admission_mut()
                .record(message.id.clone(), generation);
            store
                .save_root_actor_input(&owner, &root, bound, &claim, Arc::new(|_| {}))
                .await
                .unwrap();
        } else {
            store
                .save_root_actor_runtime(&owner, &root, true, Arc::new(|_| {}))
                .await
                .unwrap();
        }
        root = store.load_session(&root.id).await.unwrap().unwrap();
        Self {
            home,
            store,
            root,
            owner,
            expires,
        }
    }
    fn path(&self, name: &str) -> PathBuf {
        self.home
            .path()
            .join("sessions")
            .join(&self.root.id)
            .join(name)
    }
    async fn current(&self) -> Session {
        self.store
            .load_session(&self.root.id)
            .await
            .unwrap()
            .unwrap()
    }
    async fn reconcile(&self, cutoff: DateTime<Utc>) -> io::Result<Option<Session>> {
        self.store
            .reconcile_session_runtime(&self.current().await, cutoff, None, Arc::new(|_| {}))
            .await
    }
    async fn successor(&self, run: &str) -> RootActorRuntimeWrite {
        let current = self.current().await;
        let now = Utc::now();
        let a = self
            .store
            .claim_root_activation_observed(
                &ActorActivationClaim {
                    actor_id: current.id.clone(),
                    run_id: run.into(),
                    lease_owner: run.into(),
                    lease_expires_at: now + chrono::Duration::minutes(5),
                    inbox_generation: 0,
                    placement_ref: None,
                    now,
                },
                &current,
            )
            .await
            .unwrap();
        self.store.start_activation(&a.fence(), now).await.unwrap();
        RootActorRuntimeWrite {
            fence: a.fence(),
            created_at: current.created_at,
            conversation_generation: current.conversation_generation_observation(),
        }
    }
}
async fn assert_title_preserves_observation(store: &SessionStoreV2, mut session: Session) {
    let before = session.metadata.get(ROOT_OBSERVATION).cloned();
    session.title = "title cannot mint a run observation".into();
    session.title_version += 1;
    session.metadata_version += 1;
    session.updated_at = Utc::now();
    store.save_manual_title(&session).await.unwrap();
    let saved = store.load_session(&session.id).await.unwrap().unwrap();
    assert_eq!(saved.metadata.get(ROOT_OBSERVATION), before.as_ref());
}
fn assert_typed(s: &Session, status: &str, typed: AgentStatusState) {
    assert_eq!(s.last_run_status().as_deref(), Some(status));
    let state = s.agent_runtime_state.as_ref().unwrap();
    assert_eq!(state.status, typed);
    assert_eq!(state.round.current_round, 8);
    assert_eq!(state.tools.active_tool_calls, 0);
    let mirror: AgentRuntimeState =
        serde_json::from_str(&s.metadata["agent.runtime.state"]).unwrap();
    assert_eq!(&mirror, state);
    assert_eq!(
        s.host_run_id(),
        None,
        "Root uses its private writer witness, not Child UUID admission"
    );
}
#[tokio::test]
async fn root_terminal_owned_finish_matrix_and_duplicate_reopen_preserve_main() {
    for initial in [AgentStatusState::Initializing, AgentStatusState::Running] {
        for (finish, status, typed) in [
            (
                ActorActivationFinish::Succeeded,
                "completed",
                AgentStatusState::Completed,
            ),
            (
                ActorActivationFinish::Cancelled,
                "cancelled",
                AgentStatusState::Cancelled,
            ),
            (
                ActorActivationFinish::Failed,
                "error",
                AgentStatusState::Failed,
            ),
        ] {
            let f = Fixture::new(false, 300).await;
            let mut running = f.current().await;
            running.agent_runtime_state.as_mut().unwrap().status = initial;
            f.store
                .save_root_actor_runtime(&f.owner, &running, true, Arc::new(|_| {}))
                .await
                .unwrap();
            let main = fs::read(f.path("session.json")).await.unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let count = calls.clone();
            let publish: bamboo_domain::storage::RootActorRuntimePublisher = Arc::new(move |s| {
                assert_eq!(s.agent_runtime_state.as_ref().unwrap().status, typed);
                count.fetch_add(1, Ordering::SeqCst);
            });
            let finished = f
                .store
                .finish_root_activation_observed(
                    &f.owner,
                    Utc::now(),
                    finish,
                    Some(publish.clone()),
                )
                .await
                .unwrap();
            let authority = f.store.inspect_actor(&f.root.id).await.unwrap();
            assert_typed(&f.current().await, status, typed);
            assert_eq!(
                f.store
                    .finish_root_activation_observed(&f.owner, Utc::now(), finish, Some(publish))
                    .await
                    .unwrap(),
                finished
            );
            assert_eq!(f.store.inspect_actor(&f.root.id).await.unwrap(), authority);
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            let reopened = SessionStoreV2::new(f.home.path().into()).await.unwrap();
            assert_typed(
                &reopened.load_session(&f.root.id).await.unwrap().unwrap(),
                status,
                typed,
            );
            assert_eq!(fs::read(f.path("session.json")).await.unwrap(), main);
            assert!(!f.current().await.metadata[ROOT_OBSERVATION].contains("private-owner-A"));
        }
    }
}
#[tokio::test]
async fn root_terminal_full_save_real_faults_use_only_confirmed_main_outcome() {
    for supervised in [false, true] {
        for (file, phase) in [
            ("runtime.json", DurableWritePhase::BeforeReplace),
            ("runtime.json", DurableWritePhase::AfterReplace),
            ("session.json", DurableWritePhase::BeforeReplace),
            ("session.json", DurableWritePhase::AfterReplace),
        ] {
            let f = Fixture::new(supervised, 300).await;
            let mut final_save = f.current().await;
            final_save.add_message(Message::assistant("exact Root result", None));
            final_save.set_last_run_status("completed");
            final_save.synchronize_terminal_runtime_status();
            let hook = DefaultWriteHook::install(&f.store, file, phase, true);
            hook.release();
            assert!(f
                .store
                .save_finalized_root_actor_runtime(
                    &f.owner,
                    &mut final_save,
                    None,
                    Arc::new(|_| {})
                )
                .await
                .is_err());
            *f.store.default_write_hook.lock().unwrap() = None;
            let main = fs::read(f.path("session.json")).await.unwrap();
            f.store
                .finish_root_activation_observed(
                    &f.owner,
                    Utc::now(),
                    ActorActivationFinish::Failed,
                    None,
                )
                .await
                .unwrap();
            let positive =
                supervised && file == "session.json" && phase == DurableWritePhase::AfterReplace;
            assert_typed(
                &f.current().await,
                if positive { "completed" } else { "error" },
                if positive {
                    AgentStatusState::Completed
                } else {
                    AgentStatusState::Failed
                },
            );
            let reopened = SessionStoreV2::new(f.home.path().into()).await.unwrap();
            let expected = reopened.load_session(&f.root.id).await.unwrap().unwrap();
            reopened
                .reconcile_session_runtime(
                    &expected,
                    Utc::now() - chrono::Duration::hours(1),
                    None,
                    Arc::new(|_| {}),
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                fs::read(f.path("session.json")).await.unwrap(),
                main,
                "repair rewrote immutable Main"
            );
        }
    }
}
#[tokio::test]
async fn root_terminal_main_cancel_failure_and_suspension_override_diagnostic_only() {
    for (status, typed, activation) in [
        (
            "cancelled",
            AgentStatusState::Cancelled,
            ActorActivationStatus::Cancelled,
        ),
        (
            "error",
            AgentStatusState::Failed,
            ActorActivationStatus::Failed,
        ),
        (
            "suspended",
            AgentStatusState::Suspended,
            ActorActivationStatus::Succeeded,
        ),
    ] {
        let f = Fixture::new(true, 300).await;
        let mut final_save = f.current().await;
        final_save.set_last_run_status(status);
        if status == "suspended" {
            let state = final_save.agent_runtime_state.as_mut().unwrap();
            state.status = typed;
            state.suspension = Some(SuspensionState {
                reason: "awaiting_clarification".into(),
                suspended_at: Utc::now(),
                resumable: true,
                hook_point: None,
            });
        } else {
            final_save.synchronize_terminal_runtime_status();
        }
        f.store
            .save_finalized_root_actor_runtime(&f.owner, &mut final_save, None, Arc::new(|_| {}))
            .await
            .unwrap();
        let main = fs::read(f.path("session.json")).await.unwrap();
        let finished = f
            .store
            .finish_root_activation_observed(
                &f.owner,
                Utc::now(),
                ActorActivationFinish::Failed,
                None,
            )
            .await
            .unwrap();
        assert_eq!(finished.status, activation);
        let after = f.current().await;
        assert_eq!(after.last_run_status().as_deref(), Some(status));
        assert_eq!(after.agent_runtime_state.as_ref().unwrap().status, typed);
        if status == "suspended" {
            assert!(after.has_runtime_wait());
        }
        f.reconcile(Utc::now() - chrono::Duration::hours(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fs::read(f.path("session.json")).await.unwrap(), main);
    }
}

#[tokio::test]
async fn terminal_recovery_reports_a_persisted_invalid_project_id() {
    use crate::v2::TerminalRecoveryCandidate;

    let f = Fixture::new(false, 300).await;
    let runtime = f.path("runtime.json");
    let original = fs::read(&runtime).await.unwrap();
    let mut invalid: Session = serde_json::from_slice(&original).unwrap();
    invalid.set_project_id_meta("invalid project");
    let damaged = serde_json::to_vec(&invalid).unwrap();
    fs::write(&runtime, &damaged).await.unwrap();

    let expected = f.current().await;
    assert_eq!(
        expected.project_id_meta().as_deref(),
        Some("invalid project")
    );
    let indexed = f.store.get_index_entry(&expected.id).await.unwrap();
    assert!(matches!(
        f.store.recovery_candidates(&indexed).await.terminal,
        TerminalRecoveryCandidate::Inspect(Some(_))
    ));
    assert_eq!(
        f.store
            .observed_runtime_actor(&f.path("actor-authority.json"), &expected)
            .await
            .unwrap_err(),
        ActorDirectoryError::InvalidIdentity
    );
    let failure = f
        .store
        .reconcile_session_runtime(
            &expected,
            Utc::now(),
            None,
            Arc::new(|_| panic!("an invalid Actor projection must never publish")),
        )
        .await
        .unwrap_err();
    assert_eq!(
        crate::v2::terminal_recovery_blocked_detail(&failure),
        Some("project_id is malformed")
    );
    assert_eq!(fs::read(&runtime).await.unwrap(), damaged);
}

#[tokio::test]
async fn root_terminal_main_outcome_survives_multiple_presentation_commits() {
    let f = Fixture::new(true, 300).await;
    let mut final_save = f.current().await;
    final_save.set_last_run_status("completed");
    final_save.synchronize_terminal_runtime_status();
    f.store
        .save_finalized_root_actor_runtime(&f.owner, &mut final_save, None, Arc::new(|_| {}))
        .await
        .unwrap();
    let main = fs::read(f.path("session.json")).await.unwrap();

    for title in ["First renamed title", "Second renamed title"] {
        let mut next = f.current().await;
        next.title = title.into();
        next.title_generated = true;
        next.title_version += 1;
        next.metadata_version += 1;
        next.updated_at = Utc::now();
        f.store.save_manual_title(&next).await.unwrap();
    }
    let finished = f
        .store
        .finish_root_activation_observed(&f.owner, Utc::now(), ActorActivationFinish::Failed, None)
        .await
        .unwrap();
    assert_eq!(finished.status, ActorActivationStatus::Succeeded);
    let session = f.current().await;
    assert_eq!(session.title, "Second renamed title");
    assert_typed(&session, "completed", AgentStatusState::Completed);
    assert_eq!(fs::read(f.path("session.json")).await.unwrap(), main);
}

#[tokio::test]
async fn root_terminal_checkpoint_rejects_a_newer_actor_observation_in_presentation() {
    let f = Fixture::new(false, 300).await;
    let mut terminal = f.current().await;
    terminal.add_message(Message::assistant("first Root result", None));
    terminal.set_last_run_status("completed");
    terminal.synchronize_terminal_runtime_status();
    f.store
        .save_finalized_root_actor_runtime(&f.owner, &mut terminal, None, Arc::new(|_| {}))
        .await
        .unwrap();
    assert!(f
        .store
        .has_root_terminal_checkpoint_for_run(&f.current().await, &f.owner.fence.run_id)
        .await
        .unwrap());
    f.store
        .finish_root_activation_observed(
            &f.owner,
            Utc::now(),
            ActorActivationFinish::Succeeded,
            None,
        )
        .await
        .unwrap();
    let main_before = fs::read(f.path("session.json")).await.unwrap();

    let successor = f.successor("root-run-B").await;
    let mut next = f.current().await;
    next.add_message(Message::assistant("second Root result", None));
    next.set_last_run_status("completed");
    next.synchronize_terminal_runtime_status();
    let fault = DefaultWriteHook::install(
        &f.store,
        "session.json",
        DurableWritePhase::BeforeReplace,
        true,
    );
    fault.release();
    assert!(f
        .store
        .save_finalized_root_actor_runtime(&successor, &mut next, None, Arc::new(|_| {}))
        .await
        .is_err());
    *f.store.default_write_hook.lock().unwrap() = None;

    let mut rename = f.current().await;
    rename.title = "New title after the Runtime write".into();
    rename.title_version += 1;
    rename.metadata_version += 1;
    rename.updated_at = Utc::now();
    f.store.save_manual_title(&rename).await.unwrap();

    let mut main: Session = serde_json::from_slice(
        &crate::v2::cold_main::read(f.path("session.json"))
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(SessionStoreV2::root_runtime_matches_activation(&main, &f.owner.fence).unwrap());
    crate::v2::session_metadata::overlay(f.path("session.json").parent().unwrap(), &mut main)
        .await
        .unwrap();
    assert!(SessionStoreV2::root_runtime_matches_activation(&main, &successor.fence).unwrap());
    let observed = f.current().await;
    assert_eq!(observed.last_run_status().as_deref(), Some("completed"));
    assert!(!f
        .store
        .has_root_terminal_checkpoint_for_run(&observed, &successor.fence.run_id)
        .await
        .unwrap());
    assert_eq!(fs::read(f.path("session.json")).await.unwrap(), main_before);
}

#[tokio::test]
async fn stopped_loop_profile_edits_keep_the_root_writer_and_failed_finish_valid() {
    let f = Fixture::new(false, 300).await;
    let session = f
        .store
        .save_paced_loop_metadata(&f.root, r#"{"stopped":true,"iteration":15}"#.into())
        .await
        .unwrap();
    let mut child = Session::new_child_of("profile-child", &session, "model", "Child");
    child.set_project_id_meta("synthetic-project");
    f.store.save_session(&child).await.unwrap();
    f.store.ensure_actor(&child.id).await.unwrap();
    let child_actor = f.path("children/profile-child/actor-authority.json");
    let child_before = fs::read(&child_actor).await.unwrap();
    let read_actor = || -> ActorDirectoryEntry {
        serde_json::from_slice(&std::fs::read(f.path("actor-authority.json")).unwrap()).unwrap()
    };
    let before = read_actor();
    for model in ["first-change", "second-change"] {
        let observed = f.current().await;
        f.store
            .update_session_execution_profile(&observed, |current| {
                current.model = model.into();
                current.metadata_version += 1;
                current.advance_model_selection_revision().unwrap();
                current.updated_at = Utc::now();
                Ok::<_, ()>(())
            })
            .await
            .unwrap()
            .unwrap();
    }
    let current = f.current().await;
    assert_eq!(current.metadata_version, session.metadata_version + 2);
    assert_eq!(fs::read(child_actor).await.unwrap(), child_before);
    let after = read_actor();
    assert_eq!(after.activation, before.activation);
    assert_eq!(
        after.actor.observed_metadata_version,
        current.metadata_version
    );
    assert_eq!(after.revision, before.revision + 2);
    let saved = f
        .store
        .save_root_actor_runtime(&f.owner, &current, true, Arc::new(|_| {}))
        .await;
    let finished = f
        .store
        .finish_root_activation_observed(&f.owner, Utc::now(), ActorActivationFinish::Failed, None)
        .await;
    assert!(
        saved.is_ok() && finished.is_ok(),
        "save={saved:?} finish={finished:?}"
    );
    assert_eq!(finished.unwrap().status, ActorActivationStatus::Failed);
    let loaded = f.current().await;
    assert_eq!(loaded.model, "second-change");
    assert_eq!(
        loaded.metadata[bamboo_domain::session::PACED_LOOP_METADATA_KEY],
        session.metadata[bamboo_domain::session::PACED_LOOP_METADATA_KEY]
    );
    assert_typed(&loaded, "error", AgentStatusState::Failed);
    let next = f.successor("next-root-run").await;
    assert_ne!(next.fence, f.owner.fence);
}

#[tokio::test]
async fn profile_edit_cannot_certify_a_prior_project_round_trip_or_skip_a_revision() {
    for damage in ["round-trip", "skip", "rebind"] {
        let f = Fixture::new(false, 300).await;
        if damage == "round-trip" {
            for project in ["other-project", "synthetic-project"] {
                let mut update = f.current().await;
                update.set_project_id_meta(project);
                update.metadata_version += 1;
                f.store.save_runtime_state(&update).await.unwrap();
            }
        }
        let before = f.current().await;
        let actor = fs::read(f.path("actor-authority.json")).await.unwrap();
        let result = f
            .store
            .update_session_execution_profile(&before, |current| {
                current.model = "unexpected".into();
                current.metadata_version += if damage == "skip" { 2 } else { 1 };
                if damage == "rebind" {
                    current.set_project_id_meta("other-project");
                }
                current.advance_model_selection_revision().unwrap();
                Ok::<_, ()>(())
            })
            .await;
        assert!(result.is_err(), "{damage}");
        assert_eq!(
            fs::read(f.path("actor-authority.json")).await.unwrap(),
            actor
        );
        let after = f.current().await;
        assert_eq!(after.metadata_version, before.metadata_version);
        assert_eq!(after.model, before.model);
        assert_eq!(
            after.metadata[ROOT_OBSERVATION],
            before.metadata[ROOT_OBSERVATION]
        );
    }
}

#[tokio::test]
async fn profile_edit_after_idle_project_change_leaves_the_old_actor_historical() {
    let f = Fixture::new(false, 300).await;
    f.store
        .finish_root_activation_observed(&f.owner, Utc::now(), ActorActivationFinish::Failed, None)
        .await
        .unwrap();
    let mut idle = f.current().await;
    idle.set_project_id_meta("other-project");
    idle.metadata_version += 1;
    f.store.save_session(&idle).await.unwrap();
    let actor = fs::read(f.path("actor-authority.json")).await.unwrap();
    f.store
        .update_session_execution_profile(&idle, |current| {
            current.model = "new-model".into();
            current.metadata_version += 1;
            current.advance_model_selection_revision().unwrap();
            Ok::<_, ()>(())
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f.current().await.model, "new-model");
    assert_eq!(
        fs::read(f.path("actor-authority.json")).await.unwrap(),
        actor
    );
}

#[tokio::test]
async fn root_terminal_scope_observation_survives_actor_refresh_without_project_aba() {
    for mode in ["one-ui", "two-ui", "project-aba", "manual-title"] {
        let f = Fixture::new(false, 300).await;
        f.store
            .finish_root_activation_observed(
                &f.owner,
                Utc::now(),
                ActorActivationFinish::Failed,
                None,
            )
            .await
            .unwrap();
        let original_marker = f.current().await.metadata[ROOT_OBSERVATION].clone();
        let steps = if mode == "one-ui" { 1 } else { 2 };
        for step in 0..steps {
            let mut current = f.current().await;
            current.metadata_version += 1;
            current.title = format!("ordinary UI revision {step}");
            if mode == "project-aba" {
                current.set_project_id_meta(if step == 0 {
                    "other-project"
                } else {
                    "synthetic-project"
                });
            }
            current.agent_runtime_state.as_mut().unwrap().status = AgentStatusState::Initializing;
            current.metadata.insert(
                "agent.runtime.state".into(),
                serde_json::to_string(current.agent_runtime_state.as_ref().unwrap()).unwrap(),
            );
            if mode == "manual-title" {
                // Seed only the old typed split before the actual title lane.
                let mut zombie = f.current().await;
                zombie.agent_runtime_state = current.agent_runtime_state.clone();
                zombie.metadata.insert(
                    "agent.runtime.state".into(),
                    current.metadata["agent.runtime.state"].clone(),
                );
                f.store.save_runtime_state(&zombie).await.unwrap();
                current.title_version += 1;
                current.title_generated = false;
                current.updated_at = Utc::now();
                let committed = f.store.save_manual_title_committed(&current).await.unwrap();
                f.store
                    .validate_title_observations(&committed)
                    .await
                    .unwrap();
                assert_eq!(
                    serde_json::to_value(&committed).unwrap(),
                    serde_json::to_value(f.current().await).unwrap()
                );
            } else {
                f.store.save_runtime_state(&current).await.unwrap();
            }
            // A fresh directory observation is not permission to refresh the
            // older writer marker or forget the Project transition history.
            f.store.inspect_actor(&f.root.id).await.unwrap();
            if mode != "manual-title" {
                assert_eq!(
                    f.current().await.metadata[ROOT_OBSERVATION],
                    original_marker
                );
            }
        }
        if mode == "project-aba" {
            let mut title = f.current().await;
            title.title = "title cannot launder Project ABA".into();
            title.title_version += 1;
            title.metadata_version += 1;
            title.updated_at = Utc::now();
            f.store.save_manual_title(&title).await.unwrap();
            assert_eq!(
                f.current().await.metadata[ROOT_OBSERVATION],
                original_marker
            );
        }
        let before = fs::read(f.path("runtime.json")).await.unwrap();
        let repaired = f
            .reconcile(Utc::now() - chrono::Duration::hours(1))
            .await
            .unwrap();
        assert_eq!(
            repaired.is_some(),
            matches!(mode, "one-ui" | "manual-title")
        );
        if matches!(mode, "one-ui" | "manual-title") {
            assert_typed(&f.current().await, "error", AgentStatusState::Failed);
        } else {
            assert!(f
                .store
                .finish_root_activation_observed(
                    &f.owner,
                    Utc::now(),
                    ActorActivationFinish::Failed,
                    None
                )
                .await
                .is_err());
            assert_eq!(fs::read(f.path("runtime.json")).await.unwrap(), before);
        }
    }
}

#[tokio::test]
async fn root_terminal_first_write_failure_is_attributed_and_late_a_cannot_touch_c() {
    let f = Fixture::new(false, 300).await;
    f.store
        .finish_root_activation_observed(&f.owner, Utc::now(), ActorActivationFinish::Failed, None)
        .await
        .unwrap();
    let previous = f.current().await;
    let b = f.successor("root-run-B").await;
    assert_title_preserves_observation(&f.store, f.current().await).await;
    assert!(f
        .store
        .finish_root_activation_observed(&f.owner, Utc::now(), ActorActivationFinish::Failed, None)
        .await
        .is_err());
    assert!(f
        .store
        .reconcile_session_runtime(
            &previous,
            Utc::now() + chrono::Duration::seconds(1),
            None,
            Arc::new(|_| panic!("late A publication"))
        )
        .await
        .unwrap()
        .is_none());
    // No B-owned checkpoint has run. The actual B owner must establish its own
    // lifetime before its terminal fact, rather than leaving A marker/running.
    f.store
        .finish_root_activation_observed(&b, Utc::now(), ActorActivationFinish::Cancelled, None)
        .await
        .unwrap();
    assert_typed(&f.current().await, "cancelled", AgentStatusState::Cancelled);
    let expected = f.current().await;
    let _c = f.successor("root-run-C").await;
    let before = fs::read(f.path("runtime.json")).await.unwrap();
    assert!(f
        .store
        .reconcile_session_runtime(
            &expected,
            Utc::now() + chrono::Duration::seconds(1),
            None,
            Arc::new(|_| panic!("C overwritten"))
        )
        .await
        .unwrap()
        .is_none());
    assert_eq!(fs::read(f.path("runtime.json")).await.unwrap(), before);
}

#[tokio::test]
async fn planned_update_pre_startup_retry_preserves_original_runtime_observation() {
    let f = Fixture::new(false, 300).await;
    let now = Utc::now();
    let mut parked = f.current().await;
    let reason = bamboo_domain::PLANNED_UPDATE_SUSPEND_REASON;
    let state = parked.agent_runtime_state.as_mut().unwrap();
    state.status = AgentStatusState::Suspended;
    state.suspension = Some(SuspensionState {
        reason: reason.into(),
        suspended_at: now,
        resumable: true,
        hook_point: None,
    });
    parked
        .metadata
        .insert("runtime.suspend_reason".into(), reason.into());
    parked.set_last_run_status("suspended");
    f.store
        .save_root_actor_runtime(&f.owner, &parked, false, Arc::new(|_| {}))
        .await
        .unwrap();
    f.store
        .finish_root_activation_observed(&f.owner, now, ActorActivationFinish::Succeeded, None)
        .await
        .unwrap();

    let predecessor = &f.owner.fence;
    let parked = f.current().await;
    assert!(SessionStoreV2::root_runtime_matches_activation(&parked, predecessor).unwrap());
    let runtime_path = f.path("runtime.json");
    let runtime_before = fs::read(&runtime_path).await.unwrap();
    let claim = |run_id: &str, now| ActorActivationClaim {
        actor_id: parked.id.clone(),
        run_id: run_id.into(),
        lease_owner: bamboo_domain::new_root_planned_update_lease_owner(predecessor),
        lease_expires_at: now + chrono::Duration::seconds(60),
        inbox_generation: 0,
        placement_ref: None,
        now,
    };
    let mut unrelated = claim("unrelated", now);
    unrelated.lease_owner = "unrelated-owner".into();
    assert!(matches!(
        f.store
            .claim_root_activation_observed_after(&unrelated, &parked, Some(predecessor))
            .await,
        Err(ActorDirectoryError::StaleFence)
    ));
    let first = f
        .store
        .claim_root_activation_observed_after(&claim("first", now), &parked, Some(predecessor))
        .await
        .unwrap();
    let first = f.store.start_activation(&first.fence(), now).await.unwrap();
    assert!(matches!(
        f.store
            .claim_root_activation_observed_after(
                &claim("overlap", now),
                &parked,
                Some(predecessor)
            )
            .await,
        Err(ActorDirectoryError::Busy)
    ));
    let owner_for = |activation: &ActorActivation| RootActorRuntimeWrite {
        fence: activation.fence(),
        created_at: parked.created_at,
        conversation_generation: parked.conversation_generation_observation(),
    };
    let cancelled = f
        .store
        .finish_root_activation_observed(
            &owner_for(&first),
            now,
            ActorActivationFinish::Cancelled,
            None,
        )
        .await
        .unwrap();
    assert_eq!(cancelled.status, ActorActivationStatus::Cancelled);
    assert_eq!(fs::read(&runtime_path).await.unwrap(), runtime_before);

    let second = f
        .store
        .claim_root_activation_observed_after(&claim("second", now), &parked, Some(predecessor))
        .await
        .unwrap();
    assert_eq!(second.lease_epoch, first.lease_epoch + 1);
    let third = f
        .store
        .claim_root_activation_observed_after(
            &claim("third", second.lease_expires_at),
            &parked,
            Some(predecessor),
        )
        .await
        .unwrap();
    assert_eq!(third.lease_epoch, second.lease_epoch + 1);
    assert_eq!(fs::read(&runtime_path).await.unwrap(), runtime_before);

    // A replacement may write the Runtime sidecar, then die before it starts.
    // The next claim must survive a second death before replacing this copy.
    let mut initializing = parked.clone();
    initializing.metadata.remove("runtime.suspend_reason");
    initializing.set_last_run_status("running");
    let state = initializing.agent_runtime_state.as_mut().unwrap();
    state.status = AgentStatusState::Initializing;
    state.suspension = None;
    f.store
        .start_activation(&third.fence(), second.lease_expires_at)
        .await
        .unwrap();
    f.store
        .save_root_actor_runtime(&owner_for(&third), &initializing, true, Arc::new(|_| {}))
        .await
        .unwrap();
    let initializing = f.current().await;
    assert!(
        SessionStoreV2::root_has_unstarted_planned_update_projection(&initializing, &third)
            .unwrap()
    );
    let initializing_bytes = fs::read(&runtime_path).await.unwrap();
    f.store
        .finish_root_activation_observed(
            &owner_for(&third),
            second.lease_expires_at,
            ActorActivationFinish::Cancelled,
            None,
        )
        .await
        .unwrap();
    assert_eq!(fs::read(&runtime_path).await.unwrap(), initializing_bytes);

    let fourth = f
        .store
        .claim_root_activation_observed_after(
            &claim("fourth", third.lease_expires_at),
            &initializing,
            Some(predecessor),
        )
        .await
        .unwrap();
    assert!(
        SessionStoreV2::root_has_unstarted_planned_update_projection(&initializing, &fourth)
            .unwrap()
    );
    assert!(matches!(
        f.store
            .claim_root_activation_observed(
                &claim("ordinary", fourth.lease_expires_at),
                &initializing,
            )
            .await,
        Err(ActorDirectoryError::Busy)
    ));
    let mut forged = claim("supplied-carry", fourth.lease_expires_at);
    forged.lease_owner = fourth.lease_owner.clone();
    assert!(matches!(
        f.store
            .claim_root_activation_observed_after(&forged, &initializing, Some(predecessor))
            .await,
        Err(ActorDirectoryError::StaleFence)
    ));
    let fifth = f
        .store
        .claim_root_activation_observed_after(
            &claim("fifth", fourth.lease_expires_at),
            &initializing,
            Some(predecessor),
        )
        .await
        .unwrap();
    assert_eq!(fifth.lease_epoch, fourth.lease_epoch + 1);
    assert_eq!(fs::read(&runtime_path).await.unwrap(), initializing_bytes);

    f.store
        .start_activation(&fifth.fence(), fourth.lease_expires_at)
        .await
        .unwrap();
    f.store
        .save_root_actor_runtime(&owner_for(&fifth), &initializing, true, Arc::new(|_| {}))
        .await
        .unwrap();
    let entered = f
        .store
        .checkpoint_activation(&fifth.fence(), fourth.lease_expires_at, 0)
        .await
        .unwrap();
    let current = f.current().await;
    assert!(
        !SessionStoreV2::root_has_unstarted_planned_update_projection(&current, &entered).unwrap()
    );
    assert!(matches!(
        f.store
            .claim_root_activation_observed_after(
                &claim("replay-after-entry", entered.lease_expires_at),
                &current,
                Some(predecessor),
            )
            .await,
        Err(ActorDirectoryError::StaleFence)
    ));

    let mut finished = current;
    finished.set_last_run_status("completed");
    finished.synchronize_terminal_runtime_status();
    f.store
        .save_root_actor_runtime(&owner_for(&fifth), &finished, false, Arc::new(|_| {}))
        .await
        .unwrap();
    f.store
        .finish_root_activation_observed(
            &owner_for(&fifth),
            fourth.lease_expires_at,
            ActorActivationFinish::Succeeded,
            None,
        )
        .await
        .unwrap();
    let next = f.successor("ordinary-after-update").await;
    let mut running = f.current().await;
    running.set_last_run_status("running");
    f.store
        .save_root_actor_runtime(&next, &running, false, Arc::new(|_| {}))
        .await
        .unwrap();
    assert!(SessionStoreV2::root_completed_planned_update(
        &f.current().await,
        predecessor
    ));
}
fn runner_child_wait(root: &mut Session) -> bamboo_domain::WaitingForChildrenState {
    let wait = bamboo_domain::WaitingForChildrenState::for_children(
        vec!["first".into(), "sibling".into()],
        bamboo_domain::ChildWaitPolicy::All,
        Utc::now(),
    );
    root.agent_runtime_state
        .as_mut()
        .unwrap()
        .waiting_for_children = Some(wait.clone());
    root.metadata.insert(
        "runtime.suspend_reason".into(),
        "waiting_for_children".into(),
    );
    wait
}

#[tokio::test]
async fn runner_child_wait_failed_first_publication_retries_at_finalization() -> io::Result<()> {
    let f = Fixture::new(false, 300).await;
    let writer = crate::LockedSessionStore::new(f.store.clone())
        .bind_root_actor_writer(f.owner.clone(), Arc::new(|_| {}))?;
    let mut live = f.current().await;
    let wait = runner_child_wait(&mut live);
    let fault = DefaultWriteHook::install(
        &f.store,
        "runtime.json",
        DurableWritePhase::BeforeReplace,
        true,
    );
    fault.release();
    let error = writer.merge_save_runtime(&mut live).await.unwrap_err();
    *f.store.default_write_hook.lock().unwrap() = None;
    assert!(error
        .to_string()
        .contains("injected default publication failure"));
    assert!(f
        .current()
        .await
        .agent_runtime_state
        .unwrap()
        .waiting_for_children
        .is_none());

    live.set_last_run_status("suspended");
    writer.merge_save_finalized_runtime(&mut live).await?;
    let saved = f.current().await;
    assert_eq!(saved.last_run_status().as_deref(), Some("suspended"));
    assert_eq!(
        saved.agent_runtime_state.unwrap().waiting_for_children,
        Some(wait)
    );
    Ok(())
}

#[tokio::test]
async fn runner_child_wait_keeps_a_durable_replacement_and_a_distinct_first_arm() -> io::Result<()>
{
    use bamboo_domain::RuntimeSessionPersistence;
    let f = Fixture::new(false, 300).await;
    let writer = crate::LockedSessionStore::new(f.store.clone())
        .bind_root_actor_writer(f.owner.clone(), Arc::new(|_| {}))?;
    let mut live = f.current().await;
    let mut sibling = runner_child_wait(&mut live);
    writer.merge_save_runtime(&mut live).await?;
    assert!(writer.inherited_child_wait().is_none());
    let mut stale = live.clone();

    // A separate Store changes the durable obligation before either late save.
    sibling.child_session_ids.remove(0);
    let mut updated = live.clone();
    updated
        .agent_runtime_state
        .as_mut()
        .unwrap()
        .waiting_for_children = Some(sibling.clone());
    SessionStoreV2::new(f.home.path().into())
        .await?
        .save_root_actor_runtime(&f.owner, &updated, true, Arc::new(|_| {}))
        .await?;
    writer.checkpoint_runtime_session(&mut live).await?;
    assert_eq!(
        live.agent_runtime_state
            .unwrap()
            .waiting_for_children
            .as_ref(),
        Some(&sibling)
    );
    writer.merge_save_finalized_runtime(&mut stale).await?;
    assert_eq!(
        f.current()
            .await
            .agent_runtime_state
            .unwrap()
            .waiting_for_children,
        Some(sibling)
    );

    // Even an identical child set registered at another time is a new wait.
    let mut distinct = runner_child_wait(&mut stale);
    distinct.registered_at += chrono::Duration::seconds(1);
    stale
        .agent_runtime_state
        .as_mut()
        .unwrap()
        .waiting_for_children = Some(distinct.clone());
    writer.merge_save_finalized_runtime(&mut stale).await?;
    assert_eq!(
        f.current()
            .await
            .agent_runtime_state
            .unwrap()
            .waiting_for_children,
        Some(distinct)
    );
    Ok(())
}

#[tokio::test]
async fn root_terminal_wait_pending_and_later_idle_gate_are_preserved() {
    for mode in ["wait", "pending", "idle"] {
        let f = Fixture::new(false, 300).await;
        let mut current = f.current().await;
        if mode == "wait" {
            let state = current.agent_runtime_state.as_mut().unwrap();
            state.status = AgentStatusState::Suspended;
            state.suspension = Some(SuspensionState {
                reason: "awaiting_clarification".into(),
                suspended_at: Utc::now(),
                resumable: true,
                hook_point: None,
            });
            current.set_last_run_status("suspended");
        } else if mode == "pending" {
            current.add_message(Message::user("a new pending input"));
            current.set_last_run_status("pending");
        }
        f.store
            .save_root_actor_runtime(&f.owner, &current, false, Arc::new(|_| {}))
            .await
            .unwrap();
        f.store
            .finish_root_activation_observed(
                &f.owner,
                Utc::now(),
                ActorActivationFinish::Succeeded,
                None,
            )
            .await
            .unwrap();
        if mode == "idle" {
            current = f.current().await;
            current.agent_runtime_state.as_mut().unwrap().status = AgentStatusState::Idle;
            current.metadata.insert(
                "agent.runtime.state".into(),
                serde_json::to_string(current.agent_runtime_state.as_ref().unwrap()).unwrap(),
            );
            f.store.save_runtime_state(&current).await.unwrap();
        }
        let before = f.current().await;
        f.reconcile(Utc::now() - chrono::Duration::hours(1))
            .await
            .unwrap();
        let after = f.current().await;
        assert_eq!(
            serde_json::to_value(&after).unwrap(),
            serde_json::to_value(&before).unwrap()
        );
        if mode == "wait" {
            assert_eq!(
                after.agent_runtime_state.as_ref().unwrap().status,
                AgentStatusState::Suspended
            );
        }
        if mode == "pending" {
            assert_eq!(after.last_run_status().as_deref(), Some("pending"));
        }
        if mode == "idle" {
            assert_eq!(
                after.agent_runtime_state.as_ref().unwrap().status,
                AgentStatusState::Idle
            );
        }
    }
}
#[tokio::test]
async fn root_terminal_observation_cannot_be_injected_copied_or_legacy_fallback_on_corruption() {
    let f = Fixture::new(false, 300).await;
    let marker = f.root.metadata[ROOT_OBSERVATION].clone();
    let mut forged = f.current().await;
    forged
        .metadata
        .insert(ROOT_OBSERVATION.into(), "bad injection".into());
    f.store.save_runtime_state(&forged).await.unwrap();
    assert_eq!(f.current().await.metadata[ROOT_OBSERVATION], marker);
    let copied = f
        .store
        .copy_session(&f.root.id, "root-terminal-copy")
        .await
        .unwrap()
        .unwrap();
    assert!(!copied.metadata.contains_key(ROOT_OBSERVATION));
    assert_title_preserves_observation(&f.store, copied).await;
    f.store
        .finish_root_activation_observed(&f.owner, Utc::now(), ActorActivationFinish::Failed, None)
        .await
        .unwrap();
    let mut broken = f.current().await;
    let (rel, _, guards) = f.store.lock_actor_runtime(&f.root.id).await.unwrap();
    broken
        .metadata
        .insert(ROOT_OBSERVATION.into(), "{bad".into());
    f.store
        .write_actor_bytes(
            &f.path("runtime.json"),
            serde_json::to_vec_pretty(&crate::v2::runtime_sidecar_snapshot(&broken)).unwrap(),
            &guards,
        )
        .await
        .unwrap();
    drop(guards);
    let _ = rel;
    let before = fs::read(f.path("runtime.json")).await.unwrap();
    assert!(f.reconcile(Utc::now()).await.is_err());
    assert_eq!(fs::read(f.path("runtime.json")).await.unwrap(), before);
}
#[tokio::test]
async fn root_terminal_main_corrects_same_fence_diagnostic_without_unretiring_or_protecting_b() {
    for retired in [false, true] {
        let f = Fixture::new(true, 300).await;
        let mut completed = f.current().await;
        completed.set_last_run_status("completed");
        completed.synchronize_terminal_runtime_status();
        f.store
            .save_finalized_root_actor_runtime(&f.owner, &mut completed, None, Arc::new(|_| {}))
            .await
            .unwrap();
        // Simulate the older Host's diagnostic after its actual Main committed.
        f.store
            .finish_activation(&f.owner.fence, Utc::now(), ActorActivationFinish::Failed)
            .await
            .unwrap();
        if retired {
            f.store.retire_actor(&f.root.id, Utc::now()).await.unwrap();
        }
        let before = f.store.inspect_actor(&f.root.id).await.unwrap();
        f.reconcile(Utc::now() - chrono::Duration::hours(1))
            .await
            .unwrap()
            .unwrap();
        let after = f.store.inspect_actor(&f.root.id).await.unwrap();
        assert_eq!(
            after.activation.as_ref().unwrap().status,
            ActorActivationStatus::Succeeded
        );
        assert_eq!(
            after.activation.as_ref().unwrap().finished_at,
            before.activation.as_ref().unwrap().finished_at
        );
        assert_eq!(after.revision, before.revision + 1);
        assert_typed(&f.current().await, "completed", AgentStatusState::Completed);
        f.reconcile(Utc::now()).await.unwrap();
        assert_eq!(f.store.inspect_actor(&f.root.id).await.unwrap(), after);
        if retired {
            assert_eq!(after.actor.state, ActorLogicalState::Retired);
            let now = Utc::now();
            assert!(f
                .store
                .claim_activation(&ActorActivationClaim {
                    actor_id: f.root.id.clone(),
                    run_id: "forbidden".into(),
                    lease_owner: "forbidden".into(),
                    lease_expires_at: now + chrono::Duration::minutes(1),
                    inbox_generation: 0,
                    placement_ref: None,
                    now
                })
                .await
                .is_err());
        } else {
            let b = f.successor("root-run-B").await;
            f.store
                .finish_root_activation_observed(
                    &b,
                    Utc::now(),
                    ActorActivationFinish::Failed,
                    None,
                )
                .await
                .unwrap();
            assert_typed(&f.current().await, "error", AgentStatusState::Failed);
        }
    }
}
#[tokio::test]
async fn interrupted_root_requires_expired_current_owner_without_final_checkpoint() {
    let f = Fixture::new(false, 2).await;
    let checkpoint = f.current().await;
    assert!(!f
        .store
        .has_expired_interrupted_root(&checkpoint)
        .await
        .unwrap());
    while Utc::now() <= f.expires {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(f
        .store
        .has_expired_interrupted_root(&checkpoint)
        .await
        .unwrap());

    let owner = f.successor("manual-resume-successor").await;
    assert!(!f
        .store
        .has_expired_interrupted_root(&checkpoint)
        .await
        .unwrap());

    let mut candidate = checkpoint.clone();
    candidate.add_message(Message::user("must reject invented resumed input"));
    let original = serde_json::to_value(&f.current().await.messages).unwrap();
    assert!(f
        .store
        .save_interrupted_root_startup(&owner, &mut candidate, &checkpoint, Arc::new(|_| {}))
        .await
        .is_err());
    assert_eq!(
        serde_json::to_value(&f.current().await.messages).unwrap(),
        original
    );

    // Disk can still carry a legacy Root budget, which ordinary session reads
    // already clear. It is not a conflicting change to the stopped run.
    let runtime_path = f.path("runtime.json");
    let mut legacy: Session =
        serde_json::from_slice(&fs::read(&runtime_path).await.unwrap()).unwrap();
    legacy.token_budget = Some(bamboo_domain::TokenBudget::for_model(1000));
    fs::write(&runtime_path, serde_json::to_vec(&legacy).unwrap())
        .await
        .unwrap();

    let observed = f.current().await;
    let mut candidate = observed.clone();
    f.store
        .save_interrupted_root_startup(&owner, &mut candidate, &observed, Arc::new(|_| {}))
        .await
        .unwrap();
    assert_eq!(serde_json::to_value(&candidate.messages).unwrap(), original);
}

#[tokio::test]
async fn root_terminal_live_main_requires_expiry_and_fixed_restart_cutoff_renewal_wins() {
    for renewed in [false, true] {
        let f = Fixture::new(true, 10).await;
        let mut completed = f.current().await;
        completed.set_last_run_status("completed");
        completed.synchronize_terminal_runtime_status();
        f.store
            .save_finalized_root_actor_runtime(&f.owner, &mut completed, None, Arc::new(|_| {}))
            .await
            .unwrap();
        assert!(f
            .reconcile(Utc::now() + chrono::Duration::seconds(1))
            .await
            .unwrap()
            .is_none());
        while Utc::now() <= f.expires {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            f.reconcile(Utc::now() - chrono::Duration::hours(1))
                .await
                .unwrap()
                .is_none(),
            "new live Run excluded from pre-startup recovery"
        );
        if renewed {
            f.store
                .renew_activation(
                    &f.owner.fence,
                    Utc::now(),
                    Utc::now() + chrono::Duration::minutes(5),
                )
                .await
                .unwrap();
        }
        let result = f
            .reconcile(Utc::now() + chrono::Duration::seconds(1))
            .await
            .unwrap();
        assert_eq!(result.is_some(), !renewed);
        let status = f
            .store
            .inspect_actor(&f.root.id)
            .await
            .unwrap()
            .activation
            .unwrap()
            .status;
        assert_eq!(
            status,
            if renewed {
                ActorActivationStatus::Running
            } else {
                ActorActivationStatus::Succeeded
            }
        );
        if !renewed {
            assert!(f
                .store
                .renew_activation(
                    &f.owner.fence,
                    Utc::now(),
                    Utc::now() + chrono::Duration::minutes(5)
                )
                .await
                .is_err());
        }
    }
}

#[tokio::test]
async fn root_terminal_uncertain_actor_and_runtime_writes_require_real_confirmation() {
    use crate::v2::actor_directory_lifetime_tests::ActorWriteHook;
    for (file, phase) in [
        ("actor-authority.json", DurableWritePhase::BeforeReplace),
        ("actor-authority.json", DurableWritePhase::AfterReplace),
        ("runtime.json", DurableWritePhase::BeforeReplace),
        ("runtime.json", DurableWritePhase::AfterReplace),
    ] {
        let f = Fixture::new(false, 300).await;
        let count = Arc::new(AtomicUsize::new(0));
        let mark = count.clone();
        let hook = ActorWriteHook::install(&f.store, file, phase, true);
        hook.release();
        assert!(f
            .store
            .finish_root_activation_observed(
                &f.owner,
                Utc::now(),
                ActorActivationFinish::Failed,
                Some(Arc::new(move |_| {
                    mark.fetch_add(1, Ordering::SeqCst);
                }))
            )
            .await
            .is_err());
        assert_eq!(
            count.load(Ordering::SeqCst),
            0,
            "uncertain commit cannot publish cache"
        );
        let observed = f.store.inspect_actor(&f.root.id).await.unwrap();
        if file == "actor-authority.json" && phase == DurableWritePhase::BeforeReplace {
            assert_eq!(
                observed.activation.unwrap().status,
                ActorActivationStatus::Running
            );
            assert!(f
                .reconcile(Utc::now() + chrono::Duration::seconds(1))
                .await
                .unwrap()
                .is_none());
            f.store
                .finish_root_activation_observed(
                    &f.owner,
                    Utc::now(),
                    ActorActivationFinish::Failed,
                    None,
                )
                .await
                .unwrap();
        } else {
            assert_eq!(
                observed.activation.unwrap().status,
                ActorActivationStatus::Failed
            );
            f.reconcile(Utc::now() - chrono::Duration::hours(1))
                .await
                .unwrap()
                .unwrap();
            assert!(
                hook.reconfirmed() > 0,
                "actual authority/runtime durability must be confirmed"
            );
        }
        assert_typed(&f.current().await, "error", AgentStatusState::Failed);
        let reopened = SessionStoreV2::new(f.home.path().into()).await.unwrap();
        assert_typed(
            &reopened.load_session(&f.root.id).await.unwrap().unwrap(),
            "error",
            AgentStatusState::Failed,
        );
    }
}

#[tokio::test]
async fn root_terminal_reset_context_cannot_reuse_previous_marker_or_actual_old_owner() {
    use bamboo_domain::{
        conversation_reset_snapshot_sha256, prepare_conversation_reset,
        ConversationResetPreparation, ConversationResetReadSafety, ConversationResetRequest,
    };
    let f = Fixture::new(false, 300).await;
    f.store
        .finish_root_activation_observed(&f.owner, Utc::now(), ActorActivationFinish::Failed, None)
        .await
        .unwrap();
    let old = f.current().await;
    let old_marker = old.metadata[ROOT_OBSERVATION].clone();
    // Synthetic future producer, exactly as the existing generation fixtures.
    // This is not a reset API or a bypass on any real Session.
    let mut source = old.clone();
    // The future producer must first migrate the legacy control-plane mirror;
    // reset deliberately refuses to reinterpret it. Only this synthetic source
    // is changed; the canonical old generation remains untouched below.
    source.metadata.remove("agent.runtime.state");
    let request = ConversationResetRequest {
        session_id: source.id.clone(),
        operation_id: format!("0:{}", Uuid::new_v4()),
        expected_birth_token: source.root_mode_birth_token(),
        expected_conversation_revision: 0,
        expected_snapshot_sha256: conversation_reset_snapshot_sha256(&source).unwrap(),
    };
    let preparation = prepare_conversation_reset(
        &source,
        &Default::default(),
        &request,
        ConversationResetReadSafety::IdleObserved,
        Utc::now(),
    )
    .unwrap();
    let ConversationResetPreparation::Prepared(prepared) = preparation else {
        panic!("synthetic settled ordinary Root reset preparation: {preparation:?}");
    };
    let mut next = prepared.proposed_session;
    next.conversation_reset = Some(prepared.proposed_state);
    next.agent_runtime_state = Some(AgentRuntimeState::new(&next.id));
    next.agent_runtime_state.as_mut().unwrap().status = AgentStatusState::Initializing;
    next.set_last_run_status("running");
    next.clear_last_run_error();
    next.metadata.insert(ROOT_OBSERVATION.into(), old_marker);
    f.store.flush_search_index().await;
    let held = f.store.lock_session_lifecycle_exclusive().await.unwrap();
    fs::write(
        f.path("session.json"),
        crate::v2::compact_main::serialize_main(&next).unwrap(),
    )
    .await
    .unwrap();
    fs::write(
        f.path("runtime.json"),
        serde_json::to_vec_pretty(&crate::v2::runtime_sidecar_snapshot(&next)).unwrap(),
    )
    .await
    .unwrap();
    SessionStoreV2::write_staged_root_tool_proof(
        &f.path("session.json").parent().unwrap().to_path_buf(),
        &next,
    )
    .await
    .unwrap();
    drop(held);
    let before = fs::read(f.path("runtime.json")).await.unwrap();
    assert!(f
        .reconcile(Utc::now() + chrono::Duration::seconds(1))
        .await
        .unwrap()
        .is_none());
    assert!(f
        .store
        .finish_root_activation_observed(&f.owner, Utc::now(), ActorActivationFinish::Failed, None)
        .await
        .is_err());
    assert_eq!(fs::read(f.path("runtime.json")).await.unwrap(), before);
    assert_eq!(
        f.current().await.agent_runtime_state.unwrap().status,
        AgentStatusState::Initializing
    );
}
