//! A stale or duplicate launch exits quietly. Only an exact reserved owner
//! may run without a trailing user message.
use super::*;
use crate::runtime::execution::session_events::ReplayableSessionEventPublisher;
use bamboo_agent_core::Session;

pub(super) struct Launch<'a> {
    pub(super) ctx: &'a SpawnContext,
    pub(super) job: &'a SpawnJob,
    pub(super) publisher: &'a ReplayableSessionEventPublisher,
}

impl Launch<'_> {
    pub(super) async fn publish(&self, status: &str, reason: &str) {
        publish_child_completion_parts(
            self.publisher,
            self.ctx.completion_handler.clone(),
            self.job.parent_session_id.clone(),
            self.job.child_session_id.clone(),
            status.to_owned(),
            Some(reason.to_owned()),
        )
        .await;
    }

    pub(super) async fn load(&self, startup: Option<&ChildStartup>) -> Result<Session, String> {
        let storage = self.ctx.agent.storage();
        let load = || storage.load_session(&self.job.child_session_id);
        let mut loaded = load().await;
        if let Err(error) = &loaded {
            if startup
                .is_some_and(|startup| startup.retry_io(self.job, "load Child session", error))
            {
                loaded = load().await;
            }
        }
        let error = match loaded {
            Ok(Some(session)) => return Ok(session),
            Ok(None) => "child session not found".to_owned(),
            Err(e) => format!("failed to load child session: {e}"),
        };
        if startup.is_none() {
            self.publish("error", &error).await;
        }
        Err(error)
    }

    pub(super) async fn validate_reserved(
        &self,
        identity: Option<(String, bool)>,
    ) -> Result<bool, String> {
        let ctx = self.ctx;
        let job = self.job;
        let Some((reserved_run_id, exact_target)) = identity else {
            return Ok(false);
        };
        let exact_runner = ctx
            .agent_runners
            .read()
            .await
            .get(&job.child_session_id)
            .is_some_and(|runner| {
                runner.run_id == reserved_run_id
                    && matches!(
                        runner.status,
                        crate::runtime::execution::AgentStatus::Running
                    )
            });
        let exact_owner = match ctx.agent.activation_router() {
            Some(router) => {
                router
                    .owns_run(&job.child_session_id, &reserved_run_id)
                    .await
            }
            None => false,
        };
        let authorized_prefix = match ctx.agent.session_inbox() {
            Some(inbox) => inbox
                .inspect(&job.child_session_id)
                .await
                .map_err(|error| {
                    format!(
                        "inspect reserved child SessionInbox {}: {error}",
                        job.child_session_id
                    )
                })?
                .activation_pending(),
            None => false,
        };
        if !exact_target || !exact_runner || !exact_owner || !authorized_prefix {
            return Err(format!(
                "reserved child activation {} failed ownership/prefix validation for {}",
                reserved_run_id, job.child_session_id
            ));
        }

        Ok(true)
    }

    pub(super) async fn prepare(
        &self,
        mut session: Session,
        reserved_activation: bool,
    ) -> Result<Option<Session>, String> {
        let ctx = self.ctx;
        let job = self.job;
        if session.kind != SessionKind::Child {
            let error = "spawn job child session is not kind=child".to_string();
            // Persist the terminal status so the session index never reports this
            // child as pending/running — a wait registered over it later (or the
            // orphan safety net) would otherwise hang on a status that no future
            // completion can ever advance.
            if !reserved_activation {
                session.set_last_run_status("error");
                session.set_last_run_error(error.clone());
                session.synchronize_terminal_runtime_status();
                let _ = ctx
                    .agent
                    .persistence()
                    .save_runtime_session(&mut session)
                    .await;
            }

            self.publish("error", &error).await;
            return Err(error);
        }
        clear_prior_suspend(&mut session)?;
        // Ensure last message is user (otherwise nothing to do).
        let last_is_user = session
            .messages
            .last()
            .map(|m| matches!(m.role, Role::User))
            .unwrap_or(false);
        if !last_is_user && !reserved_activation {
            if session.last_run_status().as_deref() == Some("pending") {
                session.cancel_child_launch_generation();
            }
            session.set_last_run_status("skipped");
            session.set_last_run_error("No pending message to execute");
            session.synchronize_terminal_runtime_status();
            let _ = ctx
                .agent
                .persistence()
                .save_runtime_session(&mut session)
                .await;
            ctx.sessions_cache.insert(
                job.child_session_id.clone(),
                Arc::new(crate::SessionSnapshot::new(session)),
            );

            self.publish("skipped", "No pending message to execute")
                .await;
            return Ok(None);
        }
        Ok(Some(session))
    }
}

fn clear_prior_suspend(session: &mut Session) -> Result<(), String> {
    // Clear suspend leftovers from a PRIOR run (issue #546): a child that
    // suspended (clarification/approval), was answered through the parent via
    // `send_message`/`run`, and is now re-enqueued still carries the old
    // `runtime.suspend_reason` + pending question — none of the re-run entry
    // points perform respond.rs's clear. The terminal mapping below must only
    // observe suspend state stamped by THIS run, otherwise a genuinely
    // completed re-run is published as non-terminal "suspended" and the
    // parent stalls until the wait lease expires.
    let prior_suspend_reason = session.metadata.remove("runtime.suspend_reason");
    session.clear_pending_question();
    // The explicit queued rerun consumes the prior question/approval handoff,
    // just as the legacy metadata path above does. A child/Bash wait and plan
    // approval remain independently owned, and any wait created by this run is
    // still honored by final-save below.
    if session.last_run_status().as_deref() == Some("pending")
        && matches!(
            prior_suspend_reason.as_deref(),
            Some("awaiting_clarification" | "awaiting_parent_approval")
        )
    {
        if let Some(mut state) = crate::runtime::runner::state_bridge::read_runtime_state(session) {
            if state
                .suspension
                .as_ref()
                .is_none_or(|s| Some(s.reason.as_str()) == prior_suspend_reason.as_deref())
            {
                state.suspension = None;
                if state.status == AgentStatusState::Suspended
                    && state.waiting_for_children.is_none()
                    && !state.has_background_wait()
                {
                    state.status = AgentStatusState::Idle;
                }
                crate::runtime::runner::state_bridge::write_runtime_state(session, &state);
                session.metadata.insert(
                    "agent.runtime.state".into(),
                    serde_json::to_string(&state).map_err(|e| e.to_string())?,
                );
            }
        }
    }

    Ok(())
}

pub(super) fn refusal(error: &ChildPreparationError) -> Option<(&'static str, &'static str)> {
    use ChildPreparationError::*;
    match error {
        RootActivationBudget => Some(("error", ROOT_CHILD_ACTIVATION_BUDGET_MESSAGE)),
        ResumeWaitCancelled => Some(("cancelled", RESUME_WAIT_CANCELLED_MESSAGE)),
        RootWaitCancelled => Some(("cancelled", ROOT_WAIT_CANCELLED_MESSAGE)),
        RootAdmissionLimit => Some(("error", ROOT_CHILD_ADMISSION_LIMIT_MESSAGE)),
        RequiresRecovery(_) => None,
    }
}

/// The backend has no proof of safe cleanup. Consume the reservation's
/// registration exactly once to keep a successor out of this execution.
pub(super) async fn quarantine(
    ctx: &SpawnContext,
    session: &Session,
    run_id: &str,
    execution_reservation: &mut SessionExecutionReservation,
) {
    ctx.external_child_runner
        .quarantine_child_execution(session, run_id);
    let (_, registration) = execution_reservation.disarm_for_execution();
    if let Some(registration) = registration {
        registration.quarantine().await;
    } else if let Some(router) = ctx.agent.activation_router() {
        router.begin_finalization(&session.id, run_id).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_definite_refusals_release_a_child_reservation() {
        use ChildPreparationError::*;
        assert_eq!(
            refusal(&RootAdmissionLimit),
            Some(("error", ROOT_CHILD_ADMISSION_LIMIT_MESSAGE))
        );
        assert_eq!(
            refusal(&RootActivationBudget),
            Some(("error", ROOT_CHILD_ACTIVATION_BUDGET_MESSAGE))
        );
        assert_eq!(
            refusal(&RootWaitCancelled),
            Some(("cancelled", ROOT_WAIT_CANCELLED_MESSAGE))
        );
        assert_eq!(
            refusal(&ResumeWaitCancelled),
            Some(("cancelled", RESUME_WAIT_CANCELLED_MESSAGE))
        );
        for reason in [
            RESUME_WAIT_CANCELLED_MESSAGE,
            ROOT_CHILD_ACTIVATION_BUDGET_MESSAGE,
            ROOT_WAIT_CANCELLED_MESSAGE,
            ROOT_CHILD_ADMISSION_LIMIT_MESSAGE,
        ] {
            assert_eq!(refusal(&RequiresRecovery(reason.into())), None);
        }
    }
}
