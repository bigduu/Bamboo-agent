use super::*;

/// One tail fence per request. Rollback must never remove an interrupted
/// message from before this attempt, even when dispatch failed early.
pub(super) struct Attempt {
    pub(super) index: usize,
    pub(super) limit: usize,
    pub(super) tail: Option<String>,
}

impl Pipeline<'_> {
    async fn prepare_tools(&mut self, round: &Round) -> Result<Vec<ToolSchema>, AgentError> {
        if let Some(host) = self.config.sdk_skill_execution_host.as_ref() {
            // A preset-bound direct call already has its tool. Avoid ranking
            // unrelated automatic suggestions on this one request. Explicit
            // selections, active workflows and other hosts keep their prompt.
            let direct = round.delivery_eligible
                && !round.acceptance_stage.buffers_reply()
                && self.config.selected_skill_ids.as_ref().is_none_or(Vec::is_empty)
                && !self.session.metadata.contains_key("selected_skill_ids")
                && !self.session.metadata.contains_key(bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY)
                && runner::desktop::eligible(self.session)
                && runner::desktop::Launch::immediate(
                    self.session,
                    &runner::session_setup::tool_schemas::resolve_available_tool_schemas_for_session(
                        self.config, self.tools.as_ref(), self.session,
                    ),
                ).is_some();
            let context = if direct {
                tracing::debug!(
                    target: "bamboo_engine::runtime::runner::desktop",
                    session_id = %self.session.id,
                    "Nova direct tool prompt"
                );
                host.render_direct_tool_prompt(self.session, &self.state.execution_id)
                    .await?
            } else {
                host.render_skill_prompt(self.session, &self.state.execution_id)
                    .await?
            };
            if context.is_empty() {
                self.session.metadata.remove("skill.context");
            } else {
                self.session
                    .metadata
                    .insert("skill.context".into(), context);
            }
            runner::session_setup::refresh_prompt_snapshot(self.session);
        }
        self.config.team_recheck = None;
        // Observe eligible routes before deciding whether a planning receipt
        // has renewed a target, even when the ready rows kept their IDs.
        let tool_schemas = runner::session_setup::capabilities::round_schemas(
            self.session,
            self.config,
            self.tools.as_ref(),
        )
        .await;
        if round.delivery_eligible
            && !round.correction.is_some()
            && !round.acceptance_stage.buffers_reply()
            && !round.reporting_only()
            && !self.delivery.private_reply
            && !self.delivery.pending()
            && self.session.pending_question.is_none()
        {
            if round.fresh_human_input {
                self.team_schedule = Default::default();
            }
            self.config.team_recheck = runner::session_setup::capabilities::reconsider_team(
                self.session,
                &mut self.team_schedule,
                &self.config.prior_team,
            );
        }

        if self.config.goal_loop_active() {
            let goal = crate::runtime::goal_state::ensure_goal_state(
                self.session,
                self.config.active_goal().expect("active goal"),
            );
            crate::runtime::goal_state::write_goal_state(self.session, goal);
        }

        Ok(tool_schemas)
    }

    pub(super) async fn run_attempts(
        &mut self,
        round: &mut Round,
    ) -> AttemptResult<Option<TurnOutcome>> {
        let tool_schemas = self
            .prepare_tools(round)
            .await
            .map_err(AttemptError::Setup)?;
        let extra_attempts = if self.config.goal_loop_active() {
            self.config
                .gold_config
                .as_ref()
                .map_or(0, |gold| gold.recovery.max_attempts.min(10)) as usize
        } else {
            0
        };
        let attempt_limit = if round.reporting_only()
            || round.split_request.is_some()
            || round.correction.is_some()
            || self.max_rounds_summary_used
        {
            1
        } else {
            MAX_LLM_TURN_ATTEMPTS + extra_attempts
        };
        // Ordinary chat has no command scope. A headless invocation must
        // still own the session.
        let may_resume = self.ordinary_root
            && !self.disconnect_retried
            && attempt_limit > 1
            && !self.budget_summary_used
            && !self.config.goal_loop_active()
            && self.config.loop_control.is_none()
            && self.config.effective_counted_loop().is_none()
            && bamboo_tools::tools::exec_command::ExecCommandScope::current()
                .is_none_or(|scope| scope.owns_live_root(&self.session.id));

        for index in 1..=attempt_limit {
            if index > 1 {
                self.receipt.settle().await?;
            }
            self.receipt.drain_diagnostic().await;
            if self.config.goal_loop_active() && extra_attempts > 0 {
                if let Some(delay) = crate::runtime::goal_recovery::pending_delay(
                    self.session,
                    Utc::now().timestamp_millis(),
                ) {
                    self.wait_for_retry(delay).await?;
                }
            }
            let attempt = Attempt {
                index,
                limit: attempt_limit,
                tail: self.session.messages.last().map(|m| m.id.clone()),
            };
            let output = match self
                .request_model(round, &attempt, &tool_schemas, may_resume)
                .await
            {
                Ok(output) => output,
                Err(AgentError::Cancelled)
                    if round.interrupted_for_update.load(Ordering::Relaxed) =>
                {
                    break
                }
                Err(error)
                    if round.reporting_only()
                        || round.output_limit_recovery.is_some()
                        || round.correction.is_some()
                        || self.max_rounds_summary_used =>
                {
                    return Err(error.into())
                }
                Err(error) => match self
                    .recover_request(round, &attempt, &tool_schemas, error)
                    .await?
                {
                    Some(output) => output,
                    None => continue,
                },
            };
            self.pending_observation = None;
            if let Some(outcome) = self.process_response(round, &attempt, output).await? {
                return Ok(Some(outcome));
            }
        }
        Ok(None)
    }

    async fn request_model(
        &mut self,
        round: &Round,
        attempt: &Attempt,
        tool_schemas: &[ToolSchema],
        may_resume: bool,
    ) -> Result<RoundLlmExecutionOutput, AgentError> {
        let remaining_run_tokens = self
            .recovery_token_limit
            .map(|limit| limit.saturating_sub(run_tokens_used(&round.spent(self.state))));
        let ordinary = attempt.index == 1
            && round.split_request.is_none()
            && round.output_limit_recovery.is_none()
            && !round.correction.is_some()
            && !self.max_rounds_summary_used
            && !self.delivery.private_reply
            && !round.reporting_only();
        // Both consumers borrow the turn's policy guard. A foreground
        // launch needs it exclusively to apply normal tool policy.
        let (desktop, observation_tools) = if ordinary
            && self.pending_observation.is_none()
            && !round.acceptance_stage.buffers_reply()
            && runner::desktop::eligible(self.session)
        {
            tracing::debug!(
                target: "bamboo_engine::runtime::runner::desktop",
                session_id = %self.session.id,
                "Nova round admitted"
            );
            (
                Some((
                    &self.tools,
                    &mut self.tool_policy_guard,
                    self.turn_counter as usize,
                )),
                None,
            )
        } else {
            (
                None,
                ordinary.then_some(runner::round_lifecycle::ObservationPlan {
                    tools: &self.tools,
                    policy: &self.tool_policy_guard,
                    receipt: self.receipt,
                }),
            )
        };
        let recovery_policy = RoundRecoveryPolicy {
            desktop: None,
            child_batch_wait: round.child_batch_wait
                && ordinary
                && round.delivery_eligible
                && !self.delivery.pending()
                && self.session.pending_question.is_none(),
            observation_tools,
            pending_observation: self.pending_observation,
            acceptance: round.acceptance_stage,
            disconnect: (may_resume
                && round.output_limit_recovery.is_none()
                && (attempt.index == 1 || round.disconnect.get().is_some()))
            .then_some(&round.disconnect),
            retry: round.output_limit_recovery,
            remaining_run_tokens,
            previous_prompt_tokens: round.previous_prompt_tokens,
            task_split: round
                .split_request
                .as_ref()
                .map(|(stage, advisory)| TaskSplitPrompt {
                    advisory,
                    private_plan: *stage == SplitStage::Plan,
                }),
            standalone_discovery: round.correction.is_some(),
            round_cap_summary: self.max_rounds_summary_used,
            private_delivery_reply: self.delivery.private_reply,
            immediate_update: (attempt.index == 1
                && self.split_recovery.is_none()
                && round.output_limit_recovery.is_none()
                && !round.correction.is_some()
                && !self.max_rounds_summary_used)
                .then_some(&round.interrupted_for_update),
        };
        let split_tools;
        let request_tools = match round.split_request.as_ref() {
            Some((SplitStage::Plan | SplitStage::Report, _)) => &[],
            Some((SplitStage::Work, _)) => {
                split_tools = tool_schemas
                    .iter()
                    .filter(|schema| {
                        !execution::output_limit_split::forbidden_tool(&schema.function.name)
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                split_tools.as_slice()
            }
            None => tool_schemas,
        };
        boxed_for_debug(|| {
            execution::session_model::execute(
                self.session,
                self.state,
                self.config,
                &mut self.llm,
                self.event_tx,
                self.cancel_token,
                request_tools,
                round.observation_progress_hint.as_deref(),
                Some(runner::round_lifecycle::PromptMemoryExposureFrame {
                    round_id: &round.id,
                    provenance: &round.prompt_memory_exposure,
                }),
                Some(recovery_policy),
                desktop,
            )
        })
        .await
    }
}
