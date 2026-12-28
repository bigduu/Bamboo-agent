//! Round hooks, suspension reconciliation and graceful budget exits.
use super::*;

pub(super) async fn run_hook(
    point: AgentHookPoint,
    turn_counter: u32,
    session: &mut Session,
    state: &mut LoopRunState,
    config: &AgentLoopConfig,
    event_tx: &mpsc::Sender<AgentEvent>,
) -> Result<(), AgentError> {
    if !config.hook_runner.has_hooks_for(point) {
        return Ok(());
    }
    let outcome = config
        .hook_runner
        .run_hooks(
            point,
            &HookPayload::Round {
                round: turn_counter + 1,
            },
            session,
            &mut state.runtime_state,
            Some(event_tx),
        )
        .await;
    let result = crate::runtime::hooks::apply_hook_outcome(
        point,
        outcome,
        session,
        &mut state.runtime_state,
    );
    // The outer failure handler must see the hook's state even on error.
    state_bridge::write_runtime_state(session, &state.runtime_state);
    result
}

fn mark_suspended(runtime: &mut AgentRuntimeState, reason: &str, point: &str) {
    runtime.status = AgentStatusState::Suspended;
    runtime.suspension = Some(SuspensionState {
        reason: reason.to_owned(),
        suspended_at: Utc::now(),
        resumable: true,
        hook_point: Some(point.to_owned()),
    });
}

#[derive(Clone, Copy)]
pub(super) enum DurableWait {
    Children,
    Bash,
}

impl DurableWait {
    pub(super) async fn suspend(
        self,
        session: &mut Session,
        runtime_state: &AgentRuntimeState,
        persistence: Option<&Arc<dyn bamboo_domain::RuntimeSessionPersistence>>,
        now: chrono::DateTime<Utc>,
        count: usize,
    ) -> TurnOutcome {
        state_bridge::write_runtime_state(session, runtime_state);
        let reason = match self {
            Self::Children => "waiting_for_children",
            Self::Bash => "waiting_for_bash",
        };
        session
            .metadata
            .insert("runtime.suspend_reason".into(), reason.into());
        session.updated_at = now;
        if let Some(persistence) = persistence {
            if let Err(error) = persistence.save_runtime_session(session).await {
                match self {
                    Self::Children => tracing::warn!(
                        "[{}] suspend-to-wait failed to persist parent wait on {} child(ren): {}",
                        session.id,
                        count,
                        error
                    ),
                    Self::Bash => tracing::warn!(
                        "[{}] suspend-to-wait-bash failed to persist bash wait on {} shell(s): {}",
                        session.id,
                        count,
                        error
                    ),
                }
            }
        }
        TurnOutcome {
            should_break: true,
            sent_complete: false,
        }
    }

    fn admits(self, message: &Message) -> bool {
        let Some(kind) = message
            .metadata
            .as_ref()
            .and_then(|m| m.get("runtime_kind"))
            .and_then(|v| v.as_str())
        else {
            return false;
        };
        match self {
            Self::Children => matches!(kind, "child_completion_resume" | "guardian_review_resume"),
            Self::Bash => kind == crate::runtime::config::BASH_COMPLETION_RESUME_KIND,
        }
    }

    // A coordinator can append a resume before the suspended runner finishes
    // saving. Compare against the original live IDs and keep persisted order.
    fn preserve_resumes(self, current: &mut Vec<Message>, saved: Vec<Message>) -> usize {
        let existing: std::collections::HashSet<_> =
            current.iter().map(|message| message.id.as_str()).collect();
        let pending: Vec<_> = saved
            .into_iter()
            .filter(|m| self.admits(m) && !existing.contains(m.id.as_str()))
            .collect();
        let appended = pending.len();
        current.extend(pending);
        appended
    }
}

pub(super) async fn reconcile_suspension(
    session: &mut Session,
    state: &mut LoopRunState,
    config: &AgentLoopConfig,
) {
    let wait = match session
        .metadata
        .get("runtime.suspend_reason")
        .map(String::as_str)
    {
        Some("waiting_for_conditions") => {
            // Only the condition coordinator can consume the saved lease.
            state.runtime_state.status = AgentStatusState::Suspended;
            return;
        }
        Some(
            reason @ ("awaiting_clarification"
            | "awaiting_parent_approval"
            | "waiting_for_children"
            | "waiting_for_bash"),
        ) => {
            mark_suspended(&mut state.runtime_state, reason, "AfterToolExecution");
            match reason {
                "waiting_for_children" => DurableWait::Children,
                "waiting_for_bash" => DurableWait::Bash,
                _ => return,
            }
        }
        _ => return,
    };
    let Some(storage) = config.storage.as_ref() else {
        return;
    };
    let Ok(Some(persisted)) = storage.load_session(&state.session_id).await else {
        return;
    };
    if let Some(runtime) = persisted.agent_runtime_state {
        match wait {
            DurableWait::Children => reconcile_child_wait_at_suspend(
                session,
                &mut state.runtime_state,
                runtime.waiting_for_children,
            ),
            DurableWait::Bash => {
                // A missing bash record can be a failed persist, not a completion.
                if runtime.waiting_for_bash.is_some() {
                    state.runtime_state.waiting_for_bash = runtime.waiting_for_bash;
                }
            }
        }
    }
    let appended = wait.preserve_resumes(&mut session.messages, persisted.messages);
    if appended > 0 {
        match wait {
            DurableWait::Children => tracing::info!(
                "[{}] Preserved {} hidden child-completion resume message(s) during parent suspension save",
                state.session_id, appended
            ),
            DurableWait::Bash => tracing::info!(
                "[{}] Preserved {} hidden bash-completion resume message(s) during suspension save",
                state.session_id, appended
            ),
        }
    }
}

pub(super) async fn finish(
    session: &mut Session,
    state: &mut LoopRunState,
    config: &AgentLoopConfig,
    event_tx: &mpsc::Sender<AgentEvent>,
) {
    // Harvest results that are already ready, but never turn run finalization
    // into a barrier on an auxiliary evaluator. Unfinished and queued work is
    // cancelled below; generation checks still reject any completed stale
    // snapshot before it can mutate the task list.
    poll_completed_task_evaluation(state).await;
    apply_completed_task_evaluation(session, event_tx, config, state).await;
    poll_completed_gold_evaluation(state).await;
    apply_completed_gold_evaluation(session, config, state).await;

    // An explicit peer/user SessionInbox delivery may interrupt a specific
    // child/Bash wait for one reasoning turn, but it never transfers or erases
    // ownership of that wait. Re-read the durable control plane at terminal so
    // a completion that cleared the wait during this run wins over the stale
    // live snapshot; otherwise restore the suspended gate for the remaining
    // work.
    if !session.metadata.contains_key("runtime.suspend_reason") {
        if let Some(storage) = config.storage.as_ref() {
            if let Ok(Some(persisted)) = storage.load_session(&state.session_id).await {
                if let Some(persisted_state) = persisted.agent_runtime_state {
                    state.runtime_state.waiting_for_children = persisted_state.waiting_for_children;
                    state.runtime_state.waiting_for_bash = persisted_state.waiting_for_bash;
                    state.runtime_state.waiting_for_conditions =
                        persisted_state.waiting_for_conditions;
                }
            }
        }
        let reason = if state.runtime_state.waiting_for_children.is_some() {
            Some(("waiting_for_children", "ChildCompletion"))
        } else if state.runtime_state.waiting_for_conditions.is_some() {
            Some(("waiting_for_conditions", "ConditionCompletion"))
        } else if state.runtime_state.waiting_for_bash.is_some() {
            Some(("waiting_for_bash", "BashCompletion"))
        } else {
            None
        };
        if let Some((reason, hook_point)) = reason {
            mark_suspended(&mut state.runtime_state, reason, hook_point);
            session
                .metadata
                .insert("runtime.suspend_reason".into(), reason.to_owned());
            state_bridge::write_runtime_state(session, &state.runtime_state);
        }
    }
    let evaluation_stop_reason = if session.metadata.contains_key("runtime.suspend_reason") {
        "run_suspended"
    } else {
        "run_completed"
    };
    abort_in_flight_evaluations(state, event_tx, evaluation_stop_reason).await;
}

pub(super) enum NextRound {
    Ordinary,
    BudgetSummary,
    RoundCapSummary,
    Stop,
}

fn add_summary(session: &mut Session, kind: &str, prompt: String) {
    // One visible user message keeps strict provider role alternation intact.
    let mut summary = Message::user(prompt);
    summary.metadata = Some(serde_json::json!({"runtime_kind":kind}));
    session.add_message(summary);
}

/// Ordinary runs may spend a final summary turn. Counted runs never exceed
/// their cap. A simultaneous resource and round limit reports the resource.
pub(super) async fn next_round(
    session: &mut Session,
    state: &LoopRunState,
    config: &AgentLoopConfig,
    event_tx: &mpsc::Sender<AgentEvent>,
    turn_counter: u32,
    budget_summary_used: bool,
) -> Result<NextRound, AgentError> {
    let exceeded = check_run_budget_exceeded(&state.runtime_state.round, &config.run_budget);
    let cap = config
        .run_budget
        .max_rounds
        .filter(|max| turn_counter >= *max);
    if (config.effective_counted_loop().is_some() || config.loop_control.is_some())
        && (exceeded.is_some() || cap.is_some())
    {
        crate::runtime::counted_loop::exhaust_budget(session, config).await?;
        return Ok(NextRound::Stop);
    }
    if let Some(exceeded) = exceeded {
        if budget_summary_used {
            tracing::warn!(
                "[{}] Run budget exceeded ({} limit={} actual={}) — stopping the run before completion.",
                state.session_id, exceeded.kind, exceeded.limit, exceeded.actual,
            );
            return Ok(NextRound::Stop);
        }
        tracing::warn!(
            "[{}] Run budget exceeded ({} limit={} actual={}) — granting one summary turn before stopping.",
            state.session_id, exceeded.kind, exceeded.limit, exceeded.actual,
        );
        session
            .metadata
            .insert("runtime.completion_reason".into(), "budget_exceeded".into());
        session.metadata.insert(
            "runtime.budget_exceeded_kind".to_string(),
            exceeded.kind.to_string(),
        );
        add_summary(
            session,
            "run_budget_summary",
            format!(
                "The run's resource budget ({}, limit={}, reached={}) was exceeded; the \
             task was stopped before completion. Stop working now and summarize your \
             progress so far and what remains.",
                exceeded.kind, exceeded.limit, exceeded.actual
            ),
        );
        let _ = event_tx
            .send(AgentEvent::BudgetExceeded {
                session_id: state.session_id.clone(),
                kind: exceeded.kind.to_string(),
                limit: exceeded.limit,
                actual: exceeded.actual,
            })
            .await;
        return Ok(NextRound::BudgetSummary);
    }
    if let Some(max_rounds) = cap {
        tracing::warn!(
            "[{}] Reached max rounds ({}) — granting one summary turn before stopping.",
            state.session_id,
            max_rounds
        );
        session.metadata.insert(
            "runtime.completion_reason".into(),
            "max_rounds_reached".into(),
        );
        add_summary(
            session,
            "max_rounds_summary",
            format!(
                "Reached the maximum of {0} rounds; the task was stopped before \
             completion. Summarize the progress, verified outputs, and remaining \
             work in text only. Do not call tools or claim unfinished work is complete.",
                max_rounds
            ),
        );
        return Ok(NextRound::RoundCapSummary);
    }
    Ok(NextRound::Ordinary)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resume(kind: &str) -> Message {
        let mut message = Message::user(kind.to_owned());
        message.metadata = Some(serde_json::json!({ "runtime_kind": kind }));
        message
    }

    #[test]
    fn suspension_keeps_only_missing_resumes_for_its_coordinator_in_saved_order() {
        let child = resume("child_completion_resume");
        let guardian = resume("guardian_review_resume");
        let bash = resume(crate::runtime::config::BASH_COMPLETION_RESUME_KIND);
        let known = resume("child_completion_resume");
        let saved = vec![
            guardian.clone(),
            Message::user("ordinary input"),
            known.clone(),
            bash.clone(),
            child.clone(),
        ];
        let mut messages = vec![known.clone()];
        assert_eq!(
            DurableWait::Children.preserve_resumes(&mut messages, saved.clone()),
            2
        );
        assert_eq!(
            DurableWait::Children.preserve_resumes(&mut messages, saved.clone()),
            0
        );
        assert_eq!(DurableWait::Bash.preserve_resumes(&mut messages, saved), 1);
        assert_eq!(
            messages.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
            [
                known.id.as_str(),
                guardian.id.as_str(),
                child.id.as_str(),
                bash.id.as_str()
            ]
        );
    }
}
