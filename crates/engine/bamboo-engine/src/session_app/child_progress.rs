//! Reuse the Child wait watchdog and the lifetime-bound runtime Inbox. A
//! quiet run permits one check, never a synthetic completion or cancellation.
use super::*;
use crate::execution::child_completion::CHILD_PROGRESS_INSTRUCTION;
use bamboo_orchestration::supervision::{intervention, Activity, Intervention};

#[derive(Clone, Copy)]
pub(super) enum WaitNotice<'a> {
    Stop(&'a UnconfirmedChildStop),
    Progress(&'a ProgressCheck),
    DeliveryTimeout(&'a Session),
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct ProgressCheck {
    pub(super) child_id: String,
    birth: DateTime<Utc>,
    launch: u64,
    run: String,
    activity: DateTime<Utc>,
    action: Intervention,
}

impl ProgressCheck {
    pub(super) fn observe(
        parent: &Session,
        wait: &WaitingForChildrenState,
        child: &Session,
        runner: &AgentRunner,
        activity: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Option<Self> {
        // A single remaining lane needs proof that the wait was broad.
        // Read that receipt only after confirming an actionable observation.
        if wait.wait_for != ChildWaitPolicy::All
            || !wait.child_session_ids.contains(&child.id)
            || wait.provisional_deliveries.contains_key(&child.id)
            || !matches!(runner.status, AgentStatus::Running)
            || runner.cancel_token.is_cancelled()
            || runner.completed_at.is_some()
            || runner.exact_execution_finalized()
            || child.host_run_id() != Some(&runner.run_id)
            || !child.host_run_matches_launch()
            || child.last_run_status().as_deref() != Some("running")
            || !child.authority_identity.is_ordinary()
            || child.parent_created_at != Some(parent.created_at)
            || !waited_child_matches_parent(child, parent)
            || child.root_session_id != parent.root_session_id
            || child.project_id_meta() != parent.project_id_meta()
            || !child_completion_recovery::ordinary_child_result_candidate(child)
            || !crate::session_app::child_session::result_projection::ordinary_result_contract(
                child,
            )
            || child.has_runtime_wait()
            || child.has_pending_injected_messages()
            || UnconfirmedChildStop::observe(parent, child).is_some()
        {
            return None;
        }
        let live = Activity {
            last_event: Some(activity),
            tool_running: runner.last_tool_phase.as_deref() == Some("begin"),
            stop_unconfirmed: false,
        };
        // Silence alone cannot advance a delegated graph. Keep explicit
        // stalls, blockers, budget and approval signals on the normal path.
        let live = if parked_host_dispatch(parent, wait) {
            Activity {
                last_event: None,
                ..live
            }
        } else {
            live
        };
        let action = intervention(child, live, now).filter(|action| action.warrants_notice())?;
        Some(Self {
            child_id: child.id.clone(),
            birth: child.created_at,
            launch: child.child_launch_generation(),
            run: runner.run_id.clone(),
            // New activity ends a quiet interval. It must not create another
            // notification for the same blocker or budget in a live run.
            activity: if action == Intervention::CheckProgress {
                activity
            } else {
                runner.started_at
            },
            action,
        })
    }

    pub(super) fn notice(
        &self,
        parent: &Session,
    ) -> Result<SessionMessageEnvelope, bamboo_domain::ConversationGenerationError> {
        // The same run, evidence and cause keep a single receipt even if the
        // Parent registers another wait or the process is reopened.
        let id = SessionMessageId::stable(
            CHILD_PROGRESS_INSTRUCTION,
            &serde_json::json!([
                parent.id,
                parent.created_at,
                parent.conversation_reset_sha256()?,
                self.child_id,
                self.birth,
                self.launch,
                self.run,
                self.activity,
                self.action
            ]),
        );
        let message = child_wait_watchdog_resume_message(format!(
            "Child {} remains outstanding. {} Advance independent tasks, then wait for any remaining results. Do not start a replacement on this observation.",
            self.child_id, self.action.guidance()));
        Ok(progress_notice(parent, id, message, self.activity))
    }
}

pub(super) fn delivery_timeout_notice(
    parent: &Session,
    child: &Session,
) -> Result<SessionMessageEnvelope, bamboo_domain::ConversationGenerationError> {
    let id = SessionMessageId::stable(
        CHILD_PROGRESS_INSTRUCTION,
        &serde_json::json!([
            parent.id,
            parent.created_at,
            parent.conversation_reset_sha256()?,
            child.id,
            child.created_at,
            child.child_launch_generation(),
            child.host_run_id(),
            "delivery_timeout"
        ]),
    );
    let message = child_wait_watchdog_resume_message(format!(
        "Delivery of the latest result from Child {} timed out. This revision is unconfirmed. Keep its target pending, inspect the child's current status and request reconciliation before retrying. Do not use earlier results or the raw transcript as proof.",
        child.id
    ));
    Ok(progress_notice(parent, id, message, child.updated_at))
}

fn progress_notice(
    parent: &Session,
    id: SessionMessageId,
    message: Message,
    at: DateTime<Utc>,
) -> SessionMessageEnvelope {
    let presentation = session_provider_message(&message);
    SessionMessageEnvelope::runtime_instruction(
        id,
        CHILD_WAIT_WATCHDOG_SUBSYSTEM.into(),
        parent.id.clone(),
        SessionRuntimeInstruction {
            instruction: CHILD_PROGRESS_INSTRUCTION.into(),
            content: Some(presentation.content.clone()),
            data: None,
            provider_message: Some(presentation),
        },
        at,
        None,
    )
}

impl ChildCompletionCoordinator {
    pub(super) async fn timeout_still_current(
        &self,
        parent: &Session,
        wait: &WaitingForChildrenState,
        observed: &Session,
        child: &Session,
    ) -> bool {
        if child.parent_created_at != Some(parent.created_at)
            || !waited_child_matches_parent(child, parent)
            || !wait.child_session_ids.contains(&child.id)
            || wait.provisional_deliveries.contains_key(&child.id)
            || !child_completion_recovery::ordinary_child_replay_candidate(child)
            || child.raw_metadata("runtime.local_task.state") != Some("stopped")
            || child.host_run_id().is_none_or(str::is_empty)
            || child.raw_metadata("runtime.local_task.run_id") != child.host_run_id()
            || child
                .raw_metadata("runtime.local_task.child_birth")
                .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
                .is_none_or(|birth| birth != child.created_at)
            || child.raw_metadata("runtime.local_task.instance").is_none()
            || ChildReplayObservation::read(child, "error")
                != ChildReplayObservation::read(observed, "error")
        {
            return false;
        }
        // Parent source bindings need the transcript, not the sweep's index.
        let Some(snapshot) = self.load_session(&parent.id).await else {
            return false;
        };
        snapshot.created_at == parent.created_at
            && snapshot.check_conversation_generation(parent).is_ok()
            && read_runtime_state(&snapshot).waiting_for_children.as_ref() == Some(wait)
            && ChildCompletionSource::delivery_timed_out(child, &snapshot)
    }

    pub(super) async fn progress_still_current(
        &self,
        parent: &Session,
        wait: &WaitingForChildrenState,
        child: &Session,
        check: &ProgressCheck,
    ) -> bool {
        let Some(snapshot) = self.load_session(&parent.id).await else {
            return false;
        };
        if snapshot.created_at != parent.created_at
            || snapshot.check_conversation_generation(parent).is_err()
            || read_runtime_state(&snapshot).waiting_for_children.as_ref() != Some(wait)
            || !parent_work::permits_progress_check(&snapshot, wait)
        {
            return false;
        }
        let Some(runner) = self.agent_runners.read().await.get(&child.id).cloned() else {
            return false;
        };
        let now = Utc::now();
        let scheduler = self.spawn_scheduler.read().await.upgrade();
        let activity = activity_at(
            &runner,
            scheduler.as_deref(),
            &child.id,
            child.created_at,
            now,
        );
        drop(scheduler);
        // The sweep sees only the control plane. Re-evaluate against the
        // transcript that carries the original dispatch and persisted join.
        ProgressCheck::observe(&snapshot, wait, child, &runner, activity, now).as_ref()
            == Some(check)
    }
}

/// Initial watchdog observation and pre-delivery recheck must include the
/// same shell activity, fenced to the same run and child birth.
pub(super) fn activity_at(
    runner: &AgentRunner,
    scheduler: Option<&SpawnScheduler>,
    child_id: &str,
    birth: DateTime<Utc>,
    now: DateTime<Utc>,
) -> DateTime<Utc> {
    let shell =
        scheduler.and_then(|s| s.shell_wait_activity_at(child_id, &runner.run_id, birth, now));
    runner
        .last_activity_at()
        .max(shell)
        .unwrap_or(runner.started_at)
}

#[cfg(test)]
mod dispatch_tests {
    use super::*;
    use bamboo_domain::{
        ActorActivationFence, FunctionCall, SupervisedRootOutcomeInput,
        SupervisedRootOutcomeInputOrigin, SupervisedRootOutcomeResult, SupervisedRootOutcomes,
        SupervisorCurrentUserTarget, SupervisorReference, ToolCall,
    };
    use serde_json::json;

    fn delegated_wait() -> (Session, WaitingForChildrenState) {
        let mut parent = Session::new("manager", "model");
        let target = SupervisorCurrentUserTarget::capture(&parent).unwrap();
        let supervisor = SupervisorReference {
            session_id: bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID.into(),
            incarnation_id: uuid::Uuid::new_v4(),
        };
        let operation_id = SessionMessageId::parse("op").unwrap();
        let receipt_id = bamboo_domain::supervisor_current_user_message_id(
            &supervisor,
            &target,
            operation_id.as_str(),
        );
        let fence = ActorActivationFence {
            schema_version: bamboo_domain::ACTOR_DIRECTORY_SCHEMA_VERSION,
            actor_id: parent.id.clone(),
            activation_id: "activation-1".into(),
            attempt: 1,
            run_id: "run-1".into(),
            lease_owner: "owner".into(),
            lease_epoch: 1,
        };
        let mut ledger = SupervisedRootOutcomes::new(&parent.id, parent.created_at).unwrap();
        ledger.reserve(&fence, None).unwrap();
        parent
            .session_inbox_admission_mut()
            .record(receipt_id.clone(), 1);
        ledger
            .record_input(
                &fence,
                SupervisedRootOutcomeInput {
                    receipt_id,
                    generation: 1,
                    supervisor_origin: Some(SupervisedRootOutcomeInputOrigin::CurrentUser {
                        supervisor,
                        supervisor_created_at: Utc::now(),
                        caller: None,
                        requires_host_scope: None,
                        notify_on_material_event: true,
                        target,
                        operation_id,
                    }),
                },
            )
            .unwrap();
        let mut intent = Message::assistant(
            "",
            Some(
                ["child", "other"]
                    .into_iter()
                    .map(|id| ToolCall {
                        id: id.into(),
                        tool_type: "function".into(),
                        function: FunctionCall {
                            name: "SubAgent".into(),
                            arguments: json!({"message":"read"}).to_string(),
                        },
                    })
                    .collect(),
            ),
        );
        intent.metadata =
            Some(json!({"tool_origin":crate::runtime::runner::legacy_read_only::ORIGIN}));
        parent.add_message(intent);
        for id in ["child", "other"] {
            let mut receipt = Message::tool_result(
                id,
                json!({"actor_id":id,"observed_status":"running_in_background"}).to_string(),
            );
            receipt.metadata = Some(json!({"tool_name":"SubAgent"}));
            parent.add_message(receipt);
        }
        let mut runtime = AgentRuntimeState::new(&parent.id);
        runtime.status = AgentStatusState::Suspended;
        let wait = crate::session_app::child_wait_policy::runner_wait(
            vec!["child".into(), "other".into()],
            ChildWaitPolicy::All,
            Utc::now(),
        );
        runtime.waiting_for_children = Some(wait.clone());
        parent.agent_runtime_state = Some(runtime.clone());
        parent.set_last_run_status("suspended");
        parent
            .runtime_metadata
            .get_or_insert_with(Default::default)
            .supervised_root_outcomes = Some(ledger.clone());
        bamboo_orchestration::managed_session::goal::mark_join(
            &mut parent,
            &runtime,
            &wait.child_session_ids,
        );
        ledger
            .finalize_from_main(&fence, SupervisedRootOutcomeResult::Suspended, &parent)
            .unwrap();
        parent
            .runtime_metadata
            .as_mut()
            .unwrap()
            .supervised_root_outcomes = Some(ledger);
        (parent, wait)
    }

    #[test]
    fn delegated_wait_ignores_silence_only_for_its_own_join() {
        let (mut parent, wait) = delegated_wait();
        assert!(parked_host_dispatch(&parent, &wait));
        let mut other = wait.clone();
        other.registered_at += chrono::TimeDelta::seconds(1);
        assert!(!parked_host_dispatch(&parent, &other));
        let mut targeted = wait.clone();
        targeted.registered_by_tool_call_id = Some("manual".into());
        assert!(!parked_host_dispatch(&parent, &targeted));
        parent.messages[0].metadata = None;
        assert!(!parked_host_dispatch(&parent, &wait));
    }

    #[tokio::test]
    async fn delegated_wait_rechecks_the_full_transcript_before_waking_a_quiet_manager() {
        let (_home, _store, _, coordinator, _, _) =
            super::super::tests::completion_inbox_fixture().await;
        let (parent, wait) = delegated_wait();
        // Reproduce the watchdog's two views. Supply the full fixture via
        // the coordinator cache without writing an unfenced Root ledger.
        let mut control = parent.clone();
        control.messages.clear();
        coordinator.sessions.insert(
            parent.id.clone(),
            Arc::new(crate::SessionSnapshot::new(parent.clone())),
        );
        let mut child = Session::new_child_of("child", &parent, "m", "Child");
        let mut runner = AgentRunner::new();
        let now = Utc::now();
        runner.status = AgentStatus::Running;
        runner.started_at = now - chrono::TimeDelta::seconds(180);
        let activity = now - chrono::TimeDelta::seconds(160);
        runner.last_event_at = Some(activity);
        child.set_host_run_id(&runner.run_id);
        child.set_last_run_status("running");
        let check =
            ProgressCheck::observe(&control, &wait, &child, &runner, activity, now).unwrap();
        coordinator
            .agent_runners
            .write()
            .await
            .insert(child.id.clone(), runner);
        assert!(
            !coordinator
                .progress_still_current(&control, &wait, &child, &check)
                .await
        );
        // An explicit stall remains actionable on exactly the same join.
        child.metadata.insert(
            bamboo_orchestration::conditions::PROGRESS.into(),
            json!({"stalled":true}).to_string(),
        );
        assert!(
            coordinator
                .progress_still_current(&control, &wait, &child, &check)
                .await
        );
    }
}
