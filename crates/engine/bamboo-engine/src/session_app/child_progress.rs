//! Reuse the Child wait watchdog and the lifetime-bound runtime Inbox. A
//! quiet run permits one check, never a synthetic completion or cancellation.
use super::*;
use crate::execution::child_completion::CHILD_PROGRESS_INSTRUCTION;
use bamboo_orchestration::supervision::{intervention, Activity, Intervention};

#[derive(Clone, Copy)]
pub(super) enum WaitNotice<'a> {
    Stop(&'a UnconfirmedChildStop),
    Progress(&'a ProgressCheck),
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
            || (wait.child_session_ids.len() == 1 && wait.registered_by_tool_call_id.is_none())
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
        let presentation = session_provider_message(&message);
        Ok(SessionMessageEnvelope {
            id,
            source: SessionMessageSource::Runtime {
                subsystem: CHILD_WAIT_WATCHDOG_SUBSYSTEM.into(),
            },
            target_session_id: parent.id.clone(),
            kind: SessionMessageKind::RuntimeInstruction,
            body: SessionMessageBody::RuntimeInstruction(SessionRuntimeInstruction {
                instruction: CHILD_PROGRESS_INSTRUCTION.into(),
                content: Some(presentation.content.clone()),
                data: None,
                provider_message: Some(presentation),
            }),
            created_at: self.activity,
            thread_id: None,
            in_reply_to: None,
            attempt: None,
            correlation_id: None,
        })
    }
}

impl ChildCompletionCoordinator {
    pub(super) async fn progress_still_current(
        &self,
        parent: &Session,
        wait: &WaitingForChildrenState,
        child: &Session,
        check: &ProgressCheck,
    ) -> bool {
        if wait.child_session_ids.len() == 1 {
            let Some(snapshot) = self.load_session(&parent.id).await else {
                return false;
            };
            if snapshot.created_at != parent.created_at
                || snapshot.check_conversation_generation(parent).is_err()
                || read_runtime_state(&snapshot).waiting_for_children.as_ref() != Some(wait)
                || !parent_work::has_broad_wait_receipt(&snapshot, wait)
            {
                return false;
            }
        }
        let Some(runner) = self.agent_runners.read().await.get(&child.id).cloned() else {
            return false;
        };
        let now = Utc::now();
        let shell = self
            .spawn_scheduler
            .read()
            .await
            .upgrade()
            .and_then(|scheduler| {
                scheduler.shell_wait_activity_at(&child.id, &runner.run_id, child.created_at, now)
            });
        let activity = runner
            .last_activity_at()
            .max(shell)
            .unwrap_or(runner.started_at);
        ProgressCheck::observe(parent, wait, child, &runner, activity, now).as_ref() == Some(check)
    }
}
