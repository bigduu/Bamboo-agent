//! A retry discards the current draft, restoring its ledger before the
//! next projection. A successful checkpoint instead adopts the writer's view.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Omit {
    Team,
    Evidence,
    Resume,
    Progress,
}

impl Omit {
    fn next(team: bool, evidence: bool, resume: bool, progress: bool) -> Option<Self> {
        if team {
            Some(Self::Team)
        } else if evidence {
            Some(Self::Evidence)
        } else if resume {
            Some(Self::Resume)
        } else if progress {
            Some(Self::Progress)
        } else {
            None
        }
    }
}

enum Checkpoint<'a> {
    Ready,
    Paired(&'a dyn RuntimeSessionPersistence),
    Reuse,
    Refit,
}

impl<'a> Call<'a> {
    pub(super) async fn fit(
        &self,
        session: &mut Session,
        context: PreparedRoundContext,
    ) -> Outcome {
        let PreparedRoundContext {
            mut budget,
            mut prepared_context,
            mut evidence,
        } = context;
        let config = self.config;
        let llm = self.llm;
        let round = self.round;
        let frame = self.frame;
        let base_tool_schemas = self.base_tool_schemas;
        let continuation_enabled = self.continuation_enabled;
        let model = self.frame.model;
        let session_id = self.frame.session_id;

        let RoundRecoveryPolicy {
            task_split,
            standalone_discovery,
            acceptance,
            child_batch_wait,
            retry: recovery,
            ..
        } = self.policy;
        let tools_disabled = self.policy.tools_disabled();
        let buffer_acceptance = acceptance.buffers_reply();
        let resuming = self.resume.is_some();
        let mut refit_pass = 0;
        let mut checkpoint_reprepares = 0usize;
        let mut observation_progress_hint = frame.observation_progress_hint;
        let mut consider_team = !standalone_discovery
            && !tools_disabled
            && task_split.is_none()
            && !resuming
            && !buffer_acceptance
            && observation_progress_hint.is_none()
            && (config.team_recheck.is_some() || child_batch_wait);
        // Keep recovery advice out of durable history. The first request may
        // have spent a substantial part of its budget on private inference.
        // Avoid asking the model to reconstruct any lost private reasoning.
        let mut resume_hint = (resuming && config.run_deadline.is_some()).then_some(
        "Host inference recovery\nUse completed results already present. Do not repeat side effects. Take the smallest useful authorized step now. Save verifiable progress before extended analysis, or finish concisely if the evidence suffices.",
    );
        let convergence_hint = task_split.map(|split| split.advisory).or_else(|| {
            recovery
                .is_some_and(|retry| retry.is_convergence())
                .then_some(OUTPUT_LIMIT_CONVERGENCE_HINT)
        });

        let (mut draft, mut request) = loop {
            let (required_tool, loading_mode, selection) = if tools_disabled {
                (
                    None,
                    CapabilityLoadingMode::LegacyFullCatalog,
                    RequestToolSelection::Disabled,
                )
            } else {
                let required_tool = required_tool_for_session(session);
                let (loading_mode, selection) =
                    request_tool_policy(llm.as_ref(), model, required_tool).await?;
                (required_tool, loading_mode, selection)
            };
            let effective_schemas =
                select_request_tool_schemas(session, base_tool_schemas, &selection, loading_mode)?;
            let tool_schemas = effective_schemas.as_ref();
            // Keep only the winning projection across refits. A borrowed view
            // means the dispatch catalog itself is the exact wire representation.
            let projected = match request_tool_schemas_for_loading_mode(
                session,
                tool_schemas,
                loading_mode,
                task_split.is_none(),
            ) {
                Cow::Borrowed(_) => None,
                Cow::Owned(schemas) => Some(schemas),
            };
            let wire_schemas = projected.as_deref().unwrap_or(tool_schemas);
            let projected = if standalone_discovery {
                Some(discovery_correction_schemas(wire_schemas)?.to_vec())
            } else {
                projected
            };
            let wire_schemas = projected.as_deref().unwrap_or(tool_schemas);
            // Owned (not borrowed) so the immutable borrow of `session` ends here and
            // the drift diagnostic below can take `&mut session`.
            let previous_response_id = if continuation_enabled {
                session_previous_response_id(session).map(str::to_string)
            } else {
                None
            };
            // Capability discovery and summary-only requests can narrow the
            // catalog after preparation. Re-check the actual wire on every pass,
            // including after a checkpoint rebase, before using archived bytes.
            if evidence.is_some()
                && (previous_response_id.is_some()
                    || standalone_discovery
                    || tools_disabled
                    || !history_slice_callable(session, wire_schemas))
            {
                evidence = None;
            }
            let request_context = evidence
                .as_ref()
                .map_or(&prepared_context, |item| &item.context);
            let team_hint = if consider_team && recovery.is_none() {
                use crate::runtime::runner::session_setup::capabilities;
                capabilities::team_advisory(
                    session,
                    config,
                    tool_schemas,
                    wire_schemas,
                    loading_mode,
                )
                .or_else(|| {
                    if child_batch_wait {
                        capabilities::child_wait_advisory(
                            session,
                            config,
                            tool_schemas,
                            wire_schemas,
                            loading_mode,
                        )
                    } else {
                        None
                    }
                })
            } else {
                None
            };
            let mut draft = RequestDraft::begin(session);
            let session = &mut *draft.session;
            let (prepared_envelope, history) = request_envelope::build(
                session,
                request_envelope::Inputs {
                    prepared_context: request_context,
                    config,
                    tool_schemas,
                    wire_tool_schemas: wire_schemas,
                    model,
                    loading_mode,
                    native_protocol: native_transcript_protocol_for(llm, model),
                    client_search: loading_mode == CapabilityLoadingMode::Progressive
                        && llm.uses_client_tool_search().await,
                    standalone_discovery,
                },
                observation_progress_hint
                    .into_iter()
                    .chain(team_hint.as_deref())
                    .chain(convergence_hint)
                    .chain(resume_hint)
                    .chain(acceptance.advisory()),
                None,
            );
            // `prepare_round_context` reserves the already-durable ledger history. The
            // reconciliation above can append a new host-state snapshot, so verify the
            // exact final IR again before checkpoint/provider dispatch. Failing closed
            // preserves the context-window contract without committing an unsendable
            // ledger candidate.
            let tool_footprint = match llm
                .provider_visible_tool_footprint(
                    &prepared_envelope.ir,
                    wire_schemas,
                    model,
                    required_tool,
                )
                .await
            {
                Ok(footprint) => footprint,
                Err(error) => {
                    if evidence.take().is_some() {
                        continue;
                    }
                    return Err(AgentError::LLM(format!(
                    "provider-visible tool footprint projection failed before dispatch: {error}"
                )));
                }
            };
            let mut final_usage =
                measure_request_usage(session, &prepared_envelope, &tool_footprint);
            if round.fit_at_dispatch {
                // Optional scheduling advice must give way before history refitting.
                if team_hint.is_some()
                    && (final_usage.ledger_rendered_bytes > MAX_MODEL_CONTEXT_RENDERED_BYTES
                        || final_usage.input_tokens > budget.max_request_input_tokens())
                {
                    consider_team = false;
                    continue;
                }
                if final_usage.ledger_rendered_bytes > MAX_MODEL_CONTEXT_RENDERED_BYTES {
                    round
                        .deadline
                        .finish(crate::runtime::context_compaction::recovery::Dispatch::CannotFit);
                    return Err(AgentError::Budget(format!(
                    "projected model-context ledger exceeds byte limit: ledger_bytes={}, ledger_byte_limit={MAX_MODEL_CONTEXT_RENDERED_BYTES}",
                    final_usage.ledger_rendered_bytes
                )));
                }
                if final_usage.input_tokens > budget.max_request_input_tokens() {
                    final_usage.prepared_message_input_tokens =
                        history.message_tokens(&prepared_context.messages);
                    draft.restore();
                    prepared_context = lifecycle::context_preparation::refit_provider_request(
                        draft.session,
                        config,
                        prepared_context,
                        &budget,
                        &final_usage,
                        &mut refit_pass,
                        &round.deadline,
                    )?;
                    lifecycle::context_preparation::verify_fitted_history(
                        draft.session,
                        &prepared_context,
                        &round.deadline,
                        &mut None,
                    )?;
                    continue;
                }
                tracing::debug!(target:"bamboo.request_preparation",phase="dispatch_fit",
                refit_pass, "Budget checked against the outgoing request");
            }
            drop(history);
            let output_plan = lifecycle::token_budget::RoundOutputPlan::resolve(
                &budget,
                final_usage.input_tokens,
                recovery.and_then(|retry| retry.output_limit()),
                config.run_budget.max_total_tokens,
            );
            let window_limit = output_plan.window_limit;
            let output_limit = output_plan.output_limit();
            let mut request_input_limit = u64::from(output_plan.input_limit);
            if bamboo_domain::ChildContextBinding::from_session(session)
                .map_err(|error| AgentError::Budget(error.to_string()))?
                .is_some()
            {
                request_input_limit =
                    request_input_limit.min(u64::from(prepared_context.token_usage.budget_limit));
            }
            let retry_exceeds_run_budget = output_plan.retry_exceeds_run_budget(
                frame.output_limit_recovery,
                resuming,
                final_usage.input_tokens,
            );
            let cannot_fit = u64::from(final_usage.input_tokens) > request_input_limit
                || window_limit == Some(0)
                || output_limit == Some(0);

            let evidence_over_budget = evidence.as_ref().is_some_and(|item| {
                let reserve = lifecycle::context_preparation::late_bound_tool_schema_reserve(
                    session,
                    wire_schemas,
                    &final_usage,
                    &TiktokenTokenCounter::default(),
                );
                !reserve.is_ok_and(|tokens| {
                    final_usage.input_tokens.saturating_add(tokens) <= item.input_ceiling
                })
            });
            if cannot_fit
                || evidence_over_budget
                || final_usage.ledger_rendered_bytes > MAX_MODEL_CONTEXT_RENDERED_BYTES
                || retry_exceeds_run_budget
            {
                // Remove one optional addition per pass, in priority order.
                match Omit::next(
                    team_hint.is_some(),
                    evidence.is_some(),
                    resume_hint.is_some(),
                    observation_progress_hint.is_some(),
                ) {
                    Some(Omit::Team) => consider_team = false,
                    Some(Omit::Evidence) => evidence = None,
                    Some(Omit::Resume) => resume_hint = None,
                    Some(Omit::Progress) => observation_progress_hint = None,
                    None => {
                        return self.reject_fit(
                            &budget,
                            &final_usage,
                            request_input_limit,
                            window_limit,
                            cannot_fit,
                            retry_exceeds_run_budget,
                        )
                    }
                }
                continue;
            }
            let observation_checkpoint = match self
                .checkpoint(
                    &mut draft,
                    &mut checkpoint_reprepares,
                    CheckpointInputs {
                        ledger_changed: prepared_envelope.ledger_changed,
                        has_evidence: evidence.is_some(),
                        truncated: prepared_context.truncation_occurred,
                        has_previous: previous_response_id.is_some(),
                        budget: &budget,
                    },
                )
                .await?
            {
                Checkpoint::Ready => {
                    draft.accept();
                    None
                }
                Checkpoint::Paired(writer) => Some(writer),
                Checkpoint::Reuse => continue,
                Checkpoint::Refit => {
                    let reprepared = self
                        .reprepare(draft.session, effective_schemas.as_ref())
                        .await?;
                    refit_pass = 0;
                    budget = reprepared.budget;
                    prepared_context = reprepared.prepared_context;
                    evidence = reprepared.evidence;
                    continue;
                }
            };
            let fallback_discovery = wire_schemas.iter().any(|tool| {
                tool.function.name == bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME
            });

            let tool_dispatch = RoundToolDispatch {
                desktop_error: None,
                reads: Vec::new(),
                mode: loading_mode,
                catalog: effective_schemas.into_owned(),
                fallback_discovery,
                selection,
            };

            break (
                draft,
                Fitted {
                    prepared_context,
                    budget,
                    prepared_envelope,
                    previous_response_id,
                    final_usage,
                    output_plan,
                    required_tool,
                    tool_dispatch,
                    projected_schemas: projected,
                    observation_checkpoint,
                },
            );
        };
        if let Some(recovered) = evidence {
            tracing::debug!(%session_id, recovered_messages = recovered.context.messages.len() - request.prepared_context.messages.len(), "recovered an archived evidence turn for this request");
            request.prepared_context = recovered.context;
        }
        self.send(&mut draft, request).await
    }

    fn reject_fit(
        &self,
        budget: &TokenBudget,
        final_usage: &ProjectedRequestUsage,
        request_input_limit: u64,
        window_limit: Option<u32>,
        cannot_fit: bool,
        retry_exceeds_run_budget: bool,
    ) -> Outcome {
        let resuming = self.resume.is_some();
        let recovery = self.policy.retry;
        if retry_exceeds_run_budget {
            return Err(AgentError::Budget(
                if resuming {
                    "stream retry would exceed the remaining run token budget"
                } else {
                    "output-limit retry would exceed the remaining run token budget"
                }
                .into(),
            ));
        }
        if budget.output_token_limit() == Some(0) {
            return Err(AgentError::Budget(
                "resolved model limits permit no output tokens".into(),
            ));
        }
        if cannot_fit
            && (window_limit.is_some() || budget.context_window_is_estimate)
            && recovery.is_none()
            && final_usage.ledger_rendered_bytes <= MAX_MODEL_CONTEXT_RENDERED_BYTES
        {
            return Err(AgentError::LLMOverflow(format!(
                    "projected input {} leaves too little output space in the model window (input limit {})",
                    final_usage.input_tokens, request_input_limit
                )));
        }
        Err(AgentError::Budget(format!(
                "final known provider-visible request exceeds ledger-safe limits: message_input_tokens={}, tool_schema_input_tokens={}, input_tokens={}, input_limit={request_input_limit}, tool_schema_known_segments={}, tool_schema_late_bound_segments={}, tool_schema_bytes={}, tool_schema_chars={}, ledger_bytes={}, ledger_byte_limit={MAX_MODEL_CONTEXT_RENDERED_BYTES}",
                final_usage.message_input_tokens,
                final_usage.tool_schema_input_tokens,
                final_usage.input_tokens,
                final_usage.tool_schema_segment_count,
                final_usage.tool_schema_late_bound_segment_count,
                final_usage.tool_schema_serialized_bytes,
                final_usage.tool_schema_serialized_chars,
                final_usage.ledger_rendered_bytes,
            )))
    }

    async fn checkpoint(
        &self,
        draft: &mut RequestDraft<'_>,
        attempts: &mut usize,
        inputs: CheckpointInputs<'_>,
    ) -> Result<Checkpoint<'a>, AgentError> {
        let config = self.config;
        let llm = self.llm;
        let model = self.frame.model;
        let cancel_token = self.frame.cancel_token;

        let RoundRecoveryPolicy {
            retry: recovery,
            pending_observation,
            standalone_discovery,
            task_split,
            ..
        } = self.policy;
        let tools_disabled = self.policy.tools_disabled();
        let resuming = self.resume.is_some();
        // Context events and provider-native changes must be durable before
        // dispatch. Even an unchanged ledger must flush a pending observation.
        let pending = pending_observation.filter(|_| *attempts == 0);

        if !inputs.ledger_changed && pending.is_none() {
            return Ok(Checkpoint::Ready);
        }
        let Some(persistence) = config.persistence.as_ref() else {
            return Ok(Checkpoint::Ready);
        };
        let session = &*draft.session;
        if *attempts >= MAX_FINAL_REQUEST_CHECKPOINT_REPREPARES {
            return Err(AgentError::LLM(format!(
                        "model-context request could not stabilize after {MAX_FINAL_REQUEST_CHECKPOINT_REPREPARES} append-safe checkpoint reprepares"
                    )));
        }
        // Capture what this checkpoint could adopt that the provider would
        // observe. The comparison below separates a bookkeeping-only
        // checkpoint from one that genuinely moved the request.
        let reusable_fit = recovery.is_none()
            && !resuming
            && !standalone_discovery
            && !tools_disabled
            && session.kind == bamboo_domain::SessionKind::Root
            && session.authority_identity.is_ordinary()
            && session
                .messages
                .last()
                .is_some_and(|m| m.role == Role::Tool)
            && !inputs.has_evidence
            && !inputs.truncated
            && session.force_manual_compression.is_none()
            && session
                .messages
                .iter()
                .all(|m| !m.compressed && m.content_parts.is_none() && m.image_ocr.is_none())
            && draft.transcript_extension();
        let paired_read = reusable_fit
            && !inputs.has_previous
            && task_split.is_none()
            && pending.is_some_and(|round| round.complete(draft.session));
        if paired_read && !child_may_report(draft.session) {
            return Ok(Checkpoint::Paired(persistence.as_ref()));
        }
        // Settle a team observation before starting the provider.
        // An append then uses the same bounded reprepare as any
        // other pre-dispatch checkpoint, without replaying Read.
        let fit = if paired_read {
            CheckpointFit::TeamObservation
        } else if reusable_fit {
            CheckpointFit::Reusable
        } else {
            CheckpointFit::Rebuild
        };
        let change = draft
            .checkpoint(persistence.as_ref(), fit)
            .await
            .map_err(|error| {
                let message = format!(
                    "model-context ledger checkpoint failed before provider dispatch: {error}"
                );
                if paired_read {
                    AgentError::LLMNonRetryable(message)
                } else {
                    AgentError::LLM(message)
                }
            })?;
        if cancel_token.is_cancelled() {
            return Err(AgentError::Cancelled);
        }
        let session = &mut *draft.session;
        *attempts += 1;
        // Changed input invalidates both text fitting and paid descriptions.
        if change == RequestChange::Transcript {
            if recovery.is_some() {
                return Err(AgentError::LLMNonRetryable(
                    "output-limit recovery context changed before dispatch".into(),
                ));
            }
            config.vision_description_reuse.clear();
        } else if change == RequestChange::Unchanged
            && lifecycle::token_budget::resolve_token_budget(session, config, model, llm.as_ref())
                .await
                == *inputs.budget
        {
            if cancel_token.is_cancelled() {
                return Err(AgentError::Cancelled);
            }
            // Reconcile again, including fresh tool authority, provider-visible
            // footprint and final budget checks. Only the fit is carried over.
            tracing::debug!(target:"bamboo.request_preparation",phase="reuse_text_fit","retained unchanged post-checkpoint context");
            return Ok(Checkpoint::Reuse);
        }
        Ok(Checkpoint::Refit)
    }

    async fn reprepare(
        &self,
        session: &mut Session,
        effective_schemas: &[ToolSchema],
    ) -> Result<PreparedRoundContext, AgentError> {
        let config = self.config;
        let llm = self.llm;
        let round = self.round;
        let base_tool_schemas = self.base_tool_schemas;
        let model = self.frame.model;
        let session_id = self.frame.session_id;
        let event_tx = self.frame.event_tx;
        let cancel_token = self.frame.cancel_token;

        if self.policy.retry.is_some() {
            Box::pin(
                lifecycle::context_preparation::prepare_output_limit_recovery_context(
                    session,
                    config,
                    model,
                    session_id,
                    base_tool_schemas,
                    llm,
                ),
            )
            .await
        } else {
            Box::pin(
                lifecycle::context_preparation::prepare_round_context_with_summary_deadline(
                    session,
                    config,
                    model,
                    session_id,
                    effective_schemas,
                    llm,
                    Some((event_tx, cancel_token)),
                    round,
                ),
            )
            .await
        }
    }
}

struct CheckpointInputs<'a> {
    ledger_changed: bool,
    has_evidence: bool,
    truncated: bool,
    has_previous: bool,
    budget: &'a TokenBudget,
}

#[cfg(test)]
mod tests {
    use super::Omit;
    #[test]
    fn removes_only_the_first_available_optional_input() {
        for mask in 0u8..16 {
            let next = Omit::next(mask & 1 != 0, mask & 2 != 0, mask & 4 != 0, mask & 8 != 0);
            let order = [Omit::Team, Omit::Evidence, Omit::Resume, Omit::Progress];
            assert_eq!(next, order.get(mask.trailing_zeros() as usize).copied());
        }
    }
}
