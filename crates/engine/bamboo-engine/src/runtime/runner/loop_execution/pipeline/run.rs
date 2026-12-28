//! Run ownership, round admission and the single accounting boundary.
use super::*;
use crate::runtime::runner::{
    self, loop_execution as execution,
    prompt_context::PromptMemoryExposureProvenance,
    round_lifecycle::{DisconnectRetry, RoundLlmExecutionOutput},
    tool_execution::ToolPolicyGuard,
};
use bamboo_agent_core::tools::ToolSchema;
use bamboo_llm::provider::OutputLimitRecovery;
use std::{ops::ControlFlow, sync::OnceLock};

mod admission;
mod recovery;
mod reply;
mod request;
mod response;
mod tools;

/// Mutable state owned by one invocation. No observation, retry allowance or
/// background evaluator is shared with the next run of the same session.
struct Pipeline<'a> {
    session: &'a mut Session,
    event_tx: &'a mpsc::Sender<AgentEvent>,
    llm: Arc<dyn LLMProvider>,
    tools: Arc<dyn ToolExecutor>,
    cancel_token: &'a CancellationToken,
    config: &'a mut AgentLoopConfig,
    state: &'a mut LoopRunState,
    delivery: &'a mut DeliveryReplies,
    receipt: &'a mut ObservationReceipt,
    supervisor_inherited_wait: Option<WaitingForChildrenState>,
    opening_human_input: bool,
    ordinary_root: bool,
    sent_complete: bool,
    turn_counter: u32,
    worker_text_timeout_retried: bool,
    acceptance: execution::acceptance::AcceptanceReview,
    disconnect_retried: bool,
    discovery_correction_used: bool,
    discovery_correction_pending: Option<DiscoveryCorrection>,
    last_unloaded: Option<String>,
    max_rounds_summary_used: bool,
    budget_summary_used: bool,
    tool_policy_guard: ToolPolicyGuard,
    no_tool_call_continuation_streak: u32,
    team_schedule: bamboo_orchestration::parent_work::TeamSchedule,
    mention_continuation_available: bool,
    pending_observation: Option<Observation>,
    split_recovery: Option<SplitRecovery>,
    recovery_token_limit: Option<u64>,
}

/// Every attempt shares the same admission, usage totals and disconnect receipt.
/// A retry never takes the next round's input or resets a billed attempt.
struct Round {
    id: String,
    split_request: Option<(SplitStage, String)>,
    prompt_memory_exposure: PromptMemoryExposureProvenance,
    fresh_human_input: bool,
    correction: Option<DiscoveryCorrection>,
    previous_unloaded: Option<String>,
    child_batch_wait: bool,
    delivery_eligible: bool,
    acceptance_stage: AcceptanceStage,
    observation_progress_hint: Option<String>,
    interrupted_for_update: AtomicBool,
    had_tool_calls: bool,
    overflow_recovery_attempted: bool,
    output_limit_recovery: Option<OutputLimitRecovery>,
    previous_prompt_tokens: u64,
    disconnect: OnceLock<DisconnectRetry>,
    activity: RoundActivity,
}

impl Round {
    fn reporting_only(&self) -> bool {
        self.acceptance_stage == AcceptanceStage::Review
    }

    fn spent(&self, state: &LoopRunState) -> RoundRuntimeState {
        let mut spent = state.runtime_state.round.clone();
        self.activity.apply_to_round(&mut spent);
        spent
    }

    fn record_text_completion(&self, session: &Session, state: &LoopRunState) {
        record_no_tool_calls_round_completed(
            state.metrics_collector.as_ref(),
            &self.id,
            &state.session_id,
            session,
            self.activity.token_usage(),
        );
    }
}

/// Request setup and checkpoint errors leave before accounting. A completed
/// stream with a hook suspension still contributes usage without a failure row.
enum AttemptError {
    Setup(AgentError),
    Terminal(AgentError),
    HookSuspension(AgentError),
}
impl From<AgentError> for AttemptError {
    fn from(error: AgentError) -> Self {
        Self::Terminal(error)
    }
}

type AttemptResult<T> = Result<T, AttemptError>;

enum SettledRound {
    Interrupted,
    HookSuspension(AgentError),
    Terminal(AgentError),
    Complete(TurnOutcome),
    Missing,
}

/// Only pre-stream setup/checkpoint failures bypass the usage commit. An
/// interrupt or a deliberate hook suspension wins over a late writer failure.
fn settle_attempts(
    result: AttemptResult<Option<TurnOutcome>>,
    settlement: Result<(), AgentError>,
    interrupted: bool,
) -> Result<SettledRound, AgentError> {
    match (result, settlement) {
        (Err(AttemptError::Setup(error)), _) => Err(error),
        _ if interrupted => Ok(SettledRound::Interrupted),
        (Err(AttemptError::HookSuspension(error)), _) => Ok(SettledRound::HookSuspension(error)),
        (_, Err(error)) | (Err(AttemptError::Terminal(error)), _) => {
            Ok(SettledRound::Terminal(error))
        }
        (Ok(Some(outcome)), Ok(())) => Ok(SettledRound::Complete(outcome)),
        (Ok(None), Ok(())) => Ok(SettledRound::Missing),
    }
}

pub(super) async fn run_pipeline_inner(
    session: &mut Session,
    event_tx: &mpsc::Sender<AgentEvent>,
    llm: Arc<dyn LLMProvider>,
    tools: Arc<dyn ToolExecutor>,
    cancel_token: &CancellationToken,
    config: &mut AgentLoopConfig,
    state: &mut LoopRunState,
    delivery: &mut DeliveryReplies,
    receipt: &mut ObservationReceipt,
) -> runner::Result<bool> {
    if config.run_budget.max_rounds == Some(0) {
        return Err(AgentError::Budget(
            "run_budget.max_rounds must be at least 1".to_string(),
        ));
    }

    // A trusted Supervisor may journal one observation reasoning turn while
    // its original work/Planner wait remains armed. A newly discovered or
    // replaced wait must not inherit that intermediate-publication allowance.
    let supervisor_inherited_wait = session
        .supervisor_incarnation_id()
        .and_then(|_| state.runtime_state.waiting_for_children.clone());
    let opening_human_input =
        session.supervisor_incarnation_id().is_some() && opening_has_human_input(session);
    let ordinary_root = SessionCallerReference::from(&*session).is_ordinary_root();

    config.capability_observations.project_worker = false;
    let acceptance = execution::acceptance::AcceptanceReview::new(session);
    for key in [
        "runtime.completion_reason",
        "runtime.final_evidence_check",
        "runtime.budget_exceeded_kind",
    ] {
        session.metadata.remove(key);
    }
    let tool_policy_guard = ToolPolicyGuard::new(
        config.max_tool_calls_per_round,
        config.max_consecutive_failures_per_tool,
    );
    let recovery_token_limit = config.run_budget.max_total_tokens;
    let mut run = Pipeline {
        session,
        event_tx,
        llm,
        tools,
        cancel_token,
        config,
        state,
        delivery,
        receipt,
        supervisor_inherited_wait,
        opening_human_input,
        ordinary_root,
        sent_complete: false,
        turn_counter: 0,
        worker_text_timeout_retried: false,
        acceptance,
        disconnect_retried: false,
        discovery_correction_used: false,
        discovery_correction_pending: None,
        last_unloaded: None,
        max_rounds_summary_used: false,
        budget_summary_used: false,
        tool_policy_guard,
        no_tool_call_continuation_streak: 0,
        team_schedule: Default::default(),
        mention_continuation_available: true,
        pending_observation: None,
        split_recovery: None,
        recovery_token_limit,
    };
    while let Some(mut round) = run.begin_round().await? {
        let Some(outcome) = run.execute_round(&mut round).await? else {
            break;
        };
        if run.finish_round(&round, outcome).await?.is_break() {
            break;
        }
    }
    boundary::finish(run.session, run.state, run.config, run.event_tx).await;
    Ok(run.sent_complete)
}

impl<'run> Pipeline<'run> {
    // Publish the Send bound here so callers need not resolve the entire
    // provider and tool future tree again at the outer pipeline boundary.
    fn scoped_attempts<'a>(
        &'a mut self,
        round: &'a mut Round,
    ) -> impl std::future::Future<Output = AttemptResult<Option<TurnOutcome>>> + Send + use<'a, 'run>
    {
        boxed_for_debug(|| self.run_attempts(round))
    }

    async fn execute_round(
        &mut self,
        round: &mut Round,
    ) -> Result<Option<TurnOutcome>, AgentError> {
        if let Some(host) = self.config.sdk_skill_execution_host.as_ref() {
            host.observe_current_inputs(
                &self.state.session_id,
                &self.state.execution_id,
                self.state.current_inputs.as_ref(),
            )?;
        }
        let current_inputs = self.state.current_inputs.take();

        let (result, current_inputs) =
            crate::runtime::managers::lifecycle::scope_input_request_data(
                current_inputs,
                self.scoped_attempts(round),
            )
            .await;
        self.state.current_inputs = current_inputs;
        // Settle on every exit, including a setup failure. The original
        // control-flow error wins over a secondary observation error.
        let settlement = self.receipt.settle().await;
        let settled = settle_attempts(
            result,
            settlement,
            round.interrupted_for_update.load(Ordering::Relaxed),
        )?;
        round
            .activity
            .commit_to_runtime(&mut self.state.runtime_state);
        let (error, reason) = match settled {
            SettledRound::Interrupted => {
                crate::runtime::planned_update::mark_suspended(
                    self.session,
                    &mut self.state.runtime_state,
                );
                return Ok(None);
            }
            SettledRound::HookSuspension(error) => return Err(error),
            SettledRound::Complete(outcome) => return Ok(Some(outcome)),
            SettledRound::Terminal(error) => (error, "terminal_error"),
            SettledRound::Missing => (
                AgentError::LLM(format!(
                    "[{}] turn {} completed without outcome",
                    self.state.session_id,
                    self.turn_counter + 1
                )),
                "run_stopped",
            ),
        };
        state_bridge::write_runtime_state(self.session, &self.state.runtime_state);
        record_turn_failure(
            self.state.metrics_collector.as_ref(),
            &round.id,
            &self.state.session_id,
            self.session.messages.len() as u32,
            round.activity.token_usage(),
            &error,
        );
        abort_in_flight_evaluations(self.state, self.event_tx, reason).await;
        Err(error)
    }

    async fn finish_round(
        &mut self,
        round: &Round,
        outcome: TurnOutcome,
    ) -> Result<ControlFlow<()>, AgentError> {
        // --- Overflow recovery state ---
        if !round.overflow_recovery_attempted {
            self.state.overflow_recovery.reset_after_stable_round();
        }

        self.state.runtime_state.memory.overflow_recovery_total =
            self.state.overflow_recovery.total_recoveries as u32;
        self.state
            .runtime_state
            .memory
            .overflow_recovery_consecutive =
            self.state.overflow_recovery.consecutive_recoveries as u32;

        boundary::reconcile_suspension(self.session, self.state, self.config).await;
        if !self.config.hook_runner.is_empty() {
            crate::runtime::hooks::merge_session_hook_checkpoints(
                self.session,
                &mut self.state.runtime_state,
            );
        }

        boundary::run_hook(
            AgentHookPoint::AfterRound,
            self.turn_counter,
            self.session,
            self.state,
            self.config,
            self.event_tx,
        )
        .await?;
        state_bridge::write_runtime_state(self.session, &self.state.runtime_state);

        self.sent_complete |= outcome.sent_complete;
        if outcome.should_break {
            return Ok(ControlFlow::Break(()));
        }
        if self.split_recovery.is_some() {
            self.turn_counter = self.turn_counter.saturating_add(1);
            return Ok(ControlFlow::Continue(()));
        }

        // Counted loops have their own explicit progress bound.
        if self.config.effective_counted_loop().is_none()
            && advance_no_tool_call_streak(
                &mut self.no_tool_call_continuation_streak,
                round.had_tool_calls,
            )
        {
            tracing::warn!(
                session_id = %self.state.session_id,
                consecutive_rounds = self.no_tool_call_continuation_streak,
                round = self.turn_counter + 1,
                "stopping run: consecutive no-tool-call rounds requested continuation \
                 without producing work"
            );
            self.state.runtime_state.status = AgentStatusState::Completed;
            state_bridge::write_runtime_state(self.session, &self.state.runtime_state);
            // Publish the terminal event the ordinary completion path would
            // have published. Breaking out of the loop skips that path, and the
            // caller has nothing to publish on this branch — without this the
            // run ends with an open SSE stream and a client that never sees it
            // finish.
            if !execution::defers_terminal_complete(self.config) {
                let usage = round.activity.token_usage();
                let usage = to_event_token_usage(usage.prompt_tokens, usage.completion_tokens);
                if self.delivery.pending()
                    || (self.ordinary_root && self.state.task_context.is_some())
                {
                    self.state.terminal_usage_after_task = Some(usage);
                } else {
                    let _ = self.event_tx.send(AgentEvent::Complete { usage }).await;
                }
            }
            self.sent_complete = true;
            return Ok(ControlFlow::Break(()));
        }

        self.schedule_evaluations(round);
        self.turn_counter += 1;

        match boundary::next_round(
            self.session,
            self.state,
            self.config,
            self.event_tx,
            self.turn_counter,
            self.budget_summary_used,
        )
        .await?
        {
            boundary::NextRound::Ordinary => return Ok(ControlFlow::Continue(())),
            boundary::NextRound::Stop => return Ok(ControlFlow::Break(())),
            boundary::NextRound::RoundCapSummary => self.max_rounds_summary_used = true,
            boundary::NextRound::BudgetSummary => self.budget_summary_used = true,
        }
        self.discovery_correction_pending = None;
        Ok(ControlFlow::Continue(()))
    }

    fn schedule_evaluations(&mut self, round: &Round) {
        if let Err(error) = spawn_task_evaluation_if_needed(
            self.turn_counter as usize,
            self.session,
            self.event_tx,
            self.config,
            self.state,
            self.state
                .auxiliary_models
                .fast_model_provider
                .clone()
                .unwrap_or_else(|| self.llm.clone()),
            self.cancel_token.clone(),
        ) {
            tracing::warn!(
                "[{}] Failed to spawn async task evaluation after round {}: {}",
                self.state.session_id,
                self.turn_counter + 1,
                error
            );
        }
        // A no-tool Goal response already went through its terminal check.
        if round.had_tool_calls || !self.config.goal_loop_active() {
            let gold_provider = select_gold_evaluation_provider(
                self.config,
                &self.llm,
                self.state.auxiliary_models.fast_model_provider.as_ref(),
            );
            if let Err(error) = spawn_gold_evaluation_if_needed(
                self.turn_counter as usize,
                self.session,
                self.event_tx,
                self.config,
                self.state,
                gold_provider,
                self.cancel_token.clone(),
            ) {
                tracing::warn!(
                    "[{}] Failed to spawn async Gold evaluation after round {}: {}",
                    self.state.session_id,
                    self.turn_counter + 1,
                    error
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn writer_failure() -> Result<(), AgentError> {
        Err(AgentError::LLM("writer".into()))
    }

    #[test]
    fn settlement_orders_setup_interrupt_hook_and_observation_errors() {
        let setup = Err(AttemptError::Setup(AgentError::Cancelled));
        assert!(matches!(
            settle_attempts(setup, writer_failure(), true),
            Err(AgentError::Cancelled)
        ));
        let hook = || Err(AttemptError::HookSuspension(AgentError::Cancelled));
        assert!(matches!(
            settle_attempts(hook(), writer_failure(), true),
            Ok(SettledRound::Interrupted)
        ));
        assert!(matches!(
            settle_attempts(hook(), writer_failure(), false),
            Ok(SettledRound::HookSuspension(AgentError::Cancelled))
        ));
        let terminal = Err(AttemptError::Terminal(AgentError::Cancelled));
        assert!(
            matches!(settle_attempts(terminal,writer_failure(),false),Ok(SettledRound::Terminal(AgentError::LLM(error))) if error=="writer")
        );
        assert!(matches!(
            settle_attempts(Ok(None), Ok(()), false),
            Ok(SettledRound::Missing)
        ));
    }
}
