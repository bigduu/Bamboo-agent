//! Check run gates before consuming a model turn, then admit durable input.
use super::*;

impl Pipeline<'_> {
    pub(super) async fn begin_round(&mut self) -> Result<Option<Round>, AgentError> {
        let mut correction = self.discovery_correction_pending.take();
        if !self.may_start_round().await? {
            return Ok(None);
        }
        let split_request = self
            .split_recovery
            .as_mut()
            .map(SplitRecovery::next_request)
            .transpose()?;

        self.check_delegation().await?;
        if split_request.is_none() {
            self.refresh_evaluations().await;
        }
        let round_id = self.open_round().await?;
        // --- Turn-boundary refresh, cancellation, and prompt context ---
        // Admit durable input and refresh the current Project and ledger before
        // provider dispatch. The shared prelude checks cancellation first.
        let (prompt_memory_exposure, observation, admitted_messages) = boxed_for_debug(|| {
            runner::round_prelude::refresh_round_boundary_with_observation(
                self.session,
                &mut self.state.runtime_state,
                self.config,
                Some(self.event_tx),
                self.cancel_token,
                self.state.metrics_collector.as_ref(),
                &self.state.execution_id,
                self.turn_counter > 0
                    || self.config.initial_untrusted_inputs().is_some()
                    || self.state.current_inputs.is_some(),
            )
        })
        .await?;
        // Use this boundary's newly admitted inputs, never replayed history or
        // hook-authored User text, to reset the unchanged-observation streak.
        let fresh_human_input = observation.new_inputs().is_some_and(|batch| {
            batch.records().iter().any(|input| {
                (input.source == bamboo_domain::SessionMessageSource::User
                    && input.kind == bamboo_domain::SessionMessageKind::UserInput)
                    || input.wrapper.as_deref() == Some("root_chat_turn_v1")
            })
        });
        let delivery_opening =
            self.turn_counter == 0 && !self.opening_human_input && !fresh_human_input;
        self.delivery
            .observe_admission(self.session, delivery_opening, &admitted_messages);
        if self.turn_counter == 0 || !admitted_messages.is_empty() {
            let inputs = if self.turn_counter == 0 {
                &self.session.messages
            } else {
                &admitted_messages
            };
            self.config.capability_observations.project_worker =
                runner::session_setup::capabilities::project_assignment(
                    self.session,
                    self.config,
                    inputs,
                )
                .await;
        }
        if split_request.is_some() && fresh_human_input {
            return Err(AgentError::LLMNonRetryable(
                "output-limit task recovery stopped after new user input; confirmed progress is in the session".into(),
            ));
        }
        observation.update_current(
            &mut self.state.current_inputs,
            &self.state.session_id,
            &self.state.execution_id,
        );

        let resumed_progress_question = crate::session_app::no_progress::resume_after_user_message(
            self.session,
            &mut self.state.runtime_state,
        );
        if fresh_human_input || resumed_progress_question {
            self.last_unloaded = None;
            if matches!(correction, Some(DiscoveryCorrection::Unloaded(_))) {
                correction = None;
            }
            self.acceptance = execution::acceptance::AcceptanceReview::new(self.session);
            self.tool_policy_guard.reset_observation_progress();
        }
        // Any intervening round breaks the streak, even one without tool calls.
        let previous_unloaded = self.last_unloaded.take();
        let standalone_discovery = correction.is_some();
        // A completion or other new input may have resolved the dependency.
        let child_batch_wait =
            self.tool_policy_guard.take_child_batch_advice() && admitted_messages.is_empty();

        self.observe_background_completions(admitted_messages);
        // Evaluate feedback after the real tool batch and any newly admitted
        // Human input. Keep quiet-command feedback advisory.
        // Existing waits are reconciled when the run exits.
        let quiet_poll_active = !self.max_rounds_summary_used
            && runner::tool_execution::quiet_poll_guard_active(
                self.session,
                &self.state.runtime_state,
                self.config,
            );
        let delivery_eligible = self.ordinary_root
            && split_request.is_none()
            && !self.max_rounds_summary_used
            && !self.budget_summary_used
            && !ToolExecutionSessionFlags::from_session_and_configured_mode(
                self.session,
                self.config.permission_mode.unwrap_or_default(),
            )
            .plan_read_only;
        let acceptance_stage = self.acceptance.stage(
            &self.session.id,
            self.config,
            delivery_eligible
                && !self.delivery.private_reply
                && !self.delivery.pending()
                && !standalone_discovery
                && self.session.pending_question.is_none()
                && self.config.paced_loop_turn.is_none()
                && !self.cancel_token.is_cancelled()
                && self.session.allows_model_tool_execution("exec_command")
                && can_extend_ordinary_run(
                    self.session,
                    self.config,
                    &self.state.runtime_state,
                    self.turn_counter,
                    self.acceptance.rounds_to_reserve(),
                ),
        );
        let observation_progress_hint = match &correction {
            Some(DiscoveryCorrection::Unloaded(name)) => Some(format!(
                "Two consecutive rounds requested the same unloaded tool. Call discover_capabilities alone with {}.",
                serde_json::json!({"query": name}),
            )),
            _ => self.tool_policy_guard.feedback_for_next_round(quiet_poll_active, delivery_eligible),
        };

        self.announce_round(&round_id).await?;
        Ok(Some(Round {
            id: round_id,
            split_request,
            prompt_memory_exposure,
            fresh_human_input,
            correction,
            previous_unloaded,
            child_batch_wait,
            delivery_eligible,
            acceptance_stage,
            observation_progress_hint,
            interrupted_for_update: AtomicBool::new(false),
            had_tool_calls: false,
            overflow_recovery_attempted: false,
            output_limit_recovery: self.split_recovery.as_ref().map(|split| split.retry),
            previous_prompt_tokens: self
                .split_recovery
                .as_ref()
                .map_or(0, |split| split.prompt_floor),
            disconnect: OnceLock::new(),
            activity: RoundActivity::default(),
        }))
    }

    async fn may_start_round(&mut self) -> Result<bool, AgentError> {
        crate::runtime::goal_restart::disarm_before_round(self.session, self.config).await?;
        if self.split_recovery.is_none()
            && crate::runtime::planned_update::pause_before_model_round(
                self.session,
                self.config,
                self.cancel_token,
            )
            .await?
        {
            crate::runtime::planned_update::mark_suspended(
                self.session,
                &mut self.state.runtime_state,
            );
            return Ok(false);
        }
        if (self.split_recovery.is_some() || self.config.effective_counted_loop().is_some())
            && self.cancel_token.is_cancelled()
        {
            return Err(AgentError::Cancelled);
        }
        // Startup has already admitted this run's input. A runtime-only wakeup
        // cannot spend model calls while the Human progress question is pending,
        // including auxiliary evaluations and prompt-memory work below.
        if crate::session_app::no_progress::resume_after_user_message(
            self.session,
            &mut self.state.runtime_state,
        ) {
            self.tool_policy_guard.reset_observation_progress();
        }
        if crate::session_app::no_progress::retain_pending_pause(
            self.session,
            &mut self.state.runtime_state,
        ) {
            return Ok(false);
        }
        boxed_for_debug(|| {
            crate::runtime::loop_control::scoped::drain(
                self.session,
                self.config,
                self.turn_counter,
            )
        })
        .await?;
        if !boxed_for_debug(|| {
            crate::runtime::counted_loop::before_round(
                self.session,
                self.config,
                &self.state.execution_id,
            )
        })
        .await?
        {
            return Ok(false);
        }
        if self.split_recovery.is_some()
            && (check_run_budget_exceeded(&self.state.runtime_state.round, &self.config.run_budget)
                .is_some()
                || self
                    .config
                    .run_budget
                    .max_rounds
                    .is_some_and(|max| self.turn_counter >= max))
        {
            return Err(AgentError::Budget(
                "output-limit task recovery reached the run budget; confirmed progress is in the session".into(),
            ));
        }

        Ok(true)
    }

    async fn check_delegation(&mut self) -> Result<(), AgentError> {
        if let Some(message) = self.tool_policy_guard.delegation_failure_message() {
            // The preceding round has already persisted every tool response and
            // accounted for its usage. Stop before another model request rather
            // than recording a phantom round or retrying a terminal tool error.
            let error = if self.cancel_token.is_cancelled() {
                AgentError::Cancelled
            } else {
                AgentError::Tool(message)
            };
            if let Some(metrics) = self.state.metrics_collector.as_ref() {
                metrics.session_completed(
                    self.state.session_id.clone(),
                    map_turn_error_status(&error).1,
                    Utc::now(),
                );
            }
            state_bridge::write_runtime_state(self.session, &self.state.runtime_state);
            abort_in_flight_evaluations(self.state, self.event_tx, "delegation_failure_limit")
                .await;
            return Err(error);
        }

        Ok(())
    }

    async fn refresh_evaluations(&mut self) {
        refresh_auxiliary_models_for_round(self.state, self.config);
        poll_completed_task_evaluation(self.state).await;
        apply_completed_task_evaluation(self.session, self.event_tx, self.config, self.state).await;
        start_queued_task_evaluation_if_idle(
            self.state,
            self.session,
            self.event_tx,
            self.llm.clone(),
            self.cancel_token.clone(),
            self.config.auxiliary_evaluation_max_concurrency,
        );
        poll_completed_gold_evaluation(self.state).await;
        apply_completed_gold_evaluation(self.session, self.config, self.state).await;
        let gold_provider = select_gold_evaluation_provider(
            self.config,
            &self.llm,
            self.state.auxiliary_models.fast_model_provider.as_ref(),
        );
        start_queued_gold_evaluation_if_idle(
            self.state,
            self.session,
            self.event_tx,
            gold_provider,
            self.config,
            self.cancel_token.clone(),
            self.config.auxiliary_evaluation_max_concurrency,
        );
    }

    async fn open_round(&mut self) -> Result<String, AgentError> {
        self.state.runtime_state.round.current_round = self.turn_counter;

        let round_id = runner::round_prelude::build_round_id(
            &self.state.session_id,
            &self.state.execution_id,
            self.turn_counter as usize,
        );
        self.state.runtime_state.round.last_round_id = Some(round_id.clone());
        if self.config.effective_counted_loop().is_some() {
            // A prelude may fail before normal round finalization mirrors this
            // snapshot. Keep the Session on this owned round so the outer
            // failure correction retains its exact run/round fence.
            state_bridge::write_runtime_state(self.session, &self.state.runtime_state);
        }

        boundary::run_hook(
            AgentHookPoint::BeforeRound,
            self.turn_counter,
            self.session,
            self.state,
            self.config,
            self.event_tx,
        )
        .await?;

        Ok(round_id)
    }

    fn observe_background_completions(&mut self, admitted_messages: Vec<Message>) {
        for message in admitted_messages {
            let Some(handle) = self
                .tool_policy_guard
                .observe_background_exec_completion(&self.session.id, &message)
            else {
                continue;
            };
            if self
                .state
                .runtime_state
                .waiting_for_bash
                .as_ref()
                .is_some_and(|wait| matches!(wait.bash_ids.as_slice(), [id] if id == handle))
            {
                if let Some(saved) = self.session.agent_runtime_state.as_ref() {
                    self.state
                        .runtime_state
                        .waiting_for_bash
                        .clone_from(&saved.waiting_for_bash);
                }
            }
        }
    }

    async fn announce_round(&mut self, round_id: &str) -> Result<(), AgentError> {
        // --- Task round state ---
        if let Some(ctx) = self.state.task_context.as_mut() {
            ctx.current_round = self.turn_counter;
            ctx.max_rounds = self.config.run_budget.max_rounds;
        }

        // --- Debug log ---
        if self.state.debug_logger.enabled {
            tracing::debug!(
                "[{}] round_start: {}",
                self.state.session_id,
                serde_json::json!({
                    "round": self.turn_counter + 1,
                    "round_cap": self.config.run_budget.max_rounds,
                    "message_count": self.session.messages.len(),
                })
            );
        }

        // --- Runner progress event ---
        let _ = self
            .event_tx
            .send(AgentEvent::RunnerProgress {
                session_id: self.state.session_id.clone(),
                round_count: self.turn_counter,
            })
            .await;

        execution::session_model::refresh(self.session, self.state, self.config, &mut self.llm)
            .await?;

        // --- Metrics: round started ---
        runner::metrics_lifecycle::record_round_started(
            self.state.metrics_collector.as_ref(),
            round_id,
            &self.state.session_id,
            &self.state.model_name,
        );

        Ok(())
    }
}
