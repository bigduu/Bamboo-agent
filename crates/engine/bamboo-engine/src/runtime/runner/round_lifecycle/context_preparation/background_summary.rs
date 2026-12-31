use super::{
    archived_message_tokens_saved, await_summary_step, base_compression_instructions,
    commit_message_summary_plan, context_compression_status, finalize_compression_candidate_plan,
    make_context_summarizer, projected_summary_request_tokens, publish_applied_compaction_usage,
    queued_identity_for, resolve_summary_model_route, set_compaction_usage, AgentError, AgentEvent,
    AgentLoopConfig, Arc, CancellationToken, Instant, LLMProvider, PreparedContext,
    QueuedRouteIdentity, Session, SummaryInterruption, SummaryModelRoute, SummaryRequestBudget,
    TokenBudget, TokenCounter, ToolSchema, AUTOMATIC_MESSAGE_SUMMARY_DEADLINE,
};
use crate::runtime::context_compaction::{
    BackgroundMessageSummaries, BackgroundSummaryContent, BackgroundSummaryOutput,
};
use crate::runtime::runner::round_lifecycle::stream_execution::RequestProjection;
use bamboo_compression::{
    context_window_usage_percent, normalized_summary_target_ratio, CompressionCandidatePlan,
};
use bamboo_llm::provider::queued_snapshot_for;
use tokio::sync::mpsc;

// BackgroundMessageSummaries cancels by dropping the generation future,
// both for Stop and when a foreground recovery supersedes it.
struct PendingGeneration<'a>(Option<&'a super::logging::SummaryTiming>);

impl Drop for PendingGeneration<'_> {
    fn drop(&mut self) {
        if let Some(timing) = self.0 {
            timing.interrupted("background", "cancelled");
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn start(
    jobs: &BackgroundMessageSummaries,
    session: &Session,
    config: &AgentLoopConfig,
    candidate: CompressionCandidatePlan,
    pressure: Option<super::Pressure>,
    route: SummaryModelRoute,
    exact: Option<String>,
    existing_summary: Option<String>,
    instructions: Option<String>,
    pass_id: String,
    cancel: Option<&CancellationToken>,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
) {
    let QueuedRouteIdentity::Stable(identity) = queued_identity_for(&route.provider) else {
        return;
    };
    let provider = match queued_snapshot_for(route.provider) {
        Ok(provider) => provider,
        Err(error) => {
            tracing::debug!(%error, "Could not snapshot the background summary route");
            return;
        }
    };
    let effort = provider.default_compression_reasoning_effort(&route.model);
    let identity = Arc::downgrade(&identity);
    let model = route.model;
    let configured_limit =
        super::super::token_budget::auxiliary_configured_model_limit(config, &model).await;
    let safe_window_percent = config.summary_safe_window_percent;
    let candidate = candidate.at_message_summary_checkpoint(session.messages.len());
    let started = Instant::now();
    let deadline = tokio::time::Instant::now() + AUTOMATIC_MESSAGE_SUMMARY_DEADLINE;
    let progress = config.context_compactions.as_ref().map(|registry| {
        let attempt = registry.background(session, pass_id.clone());
        attempt.select_strategy(super::ContextManagementStrategy::MessageSummary);
        if let Some(pressure) = &pressure {
            attempt.arm_deadline(pressure.diagnostic.clone());
        }
        attempt
    });
    let segments = crate::llm_summarizer::SegmentHistory::new(
        config.storage.clone(),
        session,
        route.digest,
        true,
        progress.as_ref().map(|a| a.reused_parts.clone()),
    );
    // Do not keep a finished chat's event channel alive while the model runs.
    let tx = event_tx.map(mpsc::Sender::downgrade);
    jobs.start(session, cancel, async move {
        let notify = |status: &str| {
            if let Some(sender) = tx.as_ref().and_then(mpsc::WeakSender::upgrade) {
                let _ = sender.try_send(context_compression_status("background", status));
            }
        };
        notify("background_started");
        let timing = super::logging::SummaryTiming::start(&pass_id);
        let mut pending = PendingGeneration(Some(&timing));
        let generate = async {
            if let Some(text) = exact {
                return Ok(BackgroundSummaryContent::Exact(text));
            }
            let model_budget = super::super::token_budget::resolve_auxiliary_provider_budget(
                configured_limit.as_ref(),
                &model,
                provider.as_ref(),
            )
            .await;
            let budget = SummaryRequestBudget::from_token_budget(
                &model_budget,
                safe_window_percent,
                candidate.target_summary_tokens,
                candidate.summary_target_ratio,
            );
            let mut summarizer = make_context_summarizer(
                provider,
                model.clone(),
                existing_summary,
                instructions.clone(),
                Vec::new(),
            )
            .with_request_budget(budget)
            .with_logical_pass_context(pass_id.clone(), "background");
            summarizer.segments = segments;
            {
                let observed = progress.clone();
                let stage = timing.clone();
                summarizer = summarizer.with_progress_callback(Arc::new(move |step| {
                    stage.stage(&step.stage);
                    let Some(attempt) = observed.as_ref() else {
                        return;
                    };
                    let part = step.stage_index;
                    let total = step.stage_count;
                    attempt.set_phase(if step.stage.ends_with("reduce") {
                        super::CompactionPhase::Merging { part, total }
                    } else {
                        super::CompactionPhase::Summarizing { part, total }
                    });
                }));
            }
            summarizer
                .summarize_with_report(&candidate.messages_to_summarize)
                .await
                .map(|report| BackgroundSummaryContent::Generated {
                    report,
                    parts: summarizer.take_map_receipts(),
                })
        };
        let generated = tokio::time::timeout_at(deadline, generate).await;
        pending.0 = None;
        let content = match generated {
            Ok(Ok(output)) => output,
            Ok(Err(error)) => {
                let (outcome, status) = if super::summary_reasoning_rejected(&error) {
                    ("reasoning_unsupported", "failed_summary_reasoning")
                } else {
                    ("background_failed", "failed_background")
                };
                if let Some(attempt) = &progress {
                    attempt.record_outcome(outcome);
                }
                notify(status);
                tracing::warn!(%pass_id, %error, "Background message-summary generation failed");
                return None;
            }
            Err(_) => {
                if let Some(attempt) = &progress {
                    attempt.timed_out(&timing.current_stage(), timing.elapsed_ms(), None);
                    attempt.record_outcome("timed_out");
                }
                notify("failed_summary_deadline");
                timing.interrupted("background", "failed_summary_deadline");
                return None;
            }
        };
        notify("background_ready");
        Some(BackgroundSummaryOutput {
            pressure,
            route_digest: route.digest,
            safe_window_percent,
            candidate,
            content,
            model,
            provider: identity,
            effort,
            instructions,
            pass_id,
            latency_ms: started.elapsed().as_millis() as u64,
        })
    });
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn adopt(
    session: &mut Session,
    config: &AgentLoopConfig,
    model_name: &str,
    tool_schemas: &[ToolSchema],
    llm: &Arc<dyn LLMProvider>,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
    current_input_tokens: u32,
    phase: &str,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    cancel: Option<&CancellationToken>,
    output: BackgroundSummaryOutput,
) -> Result<Option<PreparedContext>, AgentError> {
    let BackgroundSummaryOutput {
        pressure,
        route_digest,
        safe_window_percent,
        candidate,
        content,
        model,
        provider,
        effort,
        instructions,
        pass_id,
        latency_ms,
    } = output;
    let Ok(Some(route)) = resolve_summary_model_route(config, llm) else {
        return Ok(None);
    };
    let QueuedRouteIdentity::Stable(identity) = queued_identity_for(&route.provider) else {
        return Ok(None);
    };
    if route.digest != route_digest
        || config.summary_safe_window_percent != safe_window_percent
        || route.model != model
        || !std::sync::Weak::ptr_eq(&provider, &Arc::downgrade(&identity))
        || route
            .provider
            .default_compression_reasoning_effort(&route.model)
            != effort
        || base_compression_instructions(session, config) != instructions
        || normalized_summary_target_ratio(config.summary_target_ratio)
            != candidate.summary_target_ratio
    {
        tracing::info!(%pass_id, "Background summary configuration changed before adoption");
        return Ok(None);
    }
    let progress = config.context_compactions.as_ref().map(|registry| {
        let attempt = registry.background(session, pass_id.clone());
        attempt.select_strategy(super::ContextManagementStrategy::MessageSummary);
        attempt.set_phase(super::CompactionPhase::Validating);
        attempt
    });
    let rejected = |outcome| {
        if let Some(attempt) = &progress {
            attempt.record_outcome(outcome);
        }
        if let Some(tx) = event_tx {
            let status = if outcome == "skipped" {
                "skipped"
            } else {
                "failed_background"
            };
            let _ = tx.try_send(context_compression_status("background", status));
        }
    };
    let finalized = match content {
        BackgroundSummaryContent::Exact(text) => {
            // The current transcript can include a new suffix. Recheck source
            // identity, work boundaries and policy before projecting it.
            if config
                .hook_runner
                .has_hooks_for(bamboo_domain::AgentHookPoint::BeforeCompression)
                || super::super::continuity::exact_prose(session, &candidate, budget).as_ref()
                    != Some(&text)
            {
                rejected("skipped");
                return Ok(None);
            }
            finalize_compression_candidate_plan(session, candidate, text).map(|mut plan| {
                plan.exact_prose = true;
                plan
            })
        }
        BackgroundSummaryContent::Generated { report, parts } => {
            let (checked, quality) = super::super::continuity::review::generated(
                session,
                &candidate,
                budget.compression_window_tokens(),
                report.content,
            );
            finalize_compression_candidate_plan(session, candidate, checked).map(|mut plan| {
                plan.summary_budget_clamped |= report.budget_clamped;
                plan.summary_budget_clamp_reason = report
                    .budget_clamp_reason
                    .or(plan.summary_budget_clamp_reason);
                plan.quality = quality;
                plan.summary_parts = parts;
                plan.summarization_map_calls = report.map_calls;
                plan.summarization_reduce_calls = report.reduce_calls;
                plan.summarization_fallback_used = report.fallback_used;
                plan.model_used = Some(model);
                plan
            })
        }
    };
    let mut plan = match finalized {
        Ok(plan) => plan,
        Err(_) => {
            rejected("skipped");
            tracing::info!(%pass_id, "Background summary checkpoint no longer matches");
            return Ok(None);
        }
    };
    plan.logical_pass_id = Some(pass_id.clone());
    let session_id = session.id.clone();
    let projection = projected_summary_request_tokens(
        session,
        &plan,
        RequestProjection::new(config, model_name, tool_schemas, llm),
        &session_id,
        budget,
        counter,
        None,
    );
    let (projected_tokens, prepared) = match await_summary_step(projection, cancel, None).await {
        Ok(Ok(projection)) => projection,
        Ok(Err(_)) => {
            rejected("background_failed");
            tracing::info!(%pass_id, "Background summary could not project the live request");
            return Ok(None);
        }
        Err(SummaryInterruption::Cancelled) => return Err(AgentError::Cancelled),
        Err(SummaryInterruption::Deadline) => unreachable!("adoption has no generation deadline"),
    };
    let target_tokens = budget.compression_thresholds().target_tokens;
    if projected_tokens > target_tokens
        || projected_tokens >= current_input_tokens
        || prepared.truncation_occurred
    {
        tracing::info!(
            %pass_id, projected_tokens, target_tokens, current_input_tokens,
            "Background summary does not reach the target with the live suffix"
        );
        if projected_tokens > target_tokens {
            let diagnostic = super::Recovery::new(
                session,
                super::ContextManagementStrategy::MessageSummary,
                "background",
                budget,
                current_input_tokens,
                Some(
                    plan.planned_retained_tokens
                        .saturating_add(plan.fixed_prompt_tokens),
                ),
            )
            .rejected("projection", projected_tokens);
            super::summary_recovery::reject(
                session,
                config,
                progress.as_deref(),
                pressure,
                diagnostic,
            );
        }
        rejected("skipped");
        return Ok(None);
    }
    let window = budget.compression_window_tokens();
    plan.active_usage_before_percent = context_window_usage_percent(current_input_tokens, window);
    plan.active_usage_after_percent = context_window_usage_percent(projected_tokens, window);
    plan.projection = Some(bamboo_domain::CompressionProjection {
        before: current_input_tokens,
        after: projected_tokens,
    });
    plan.context_pressure_after = budget.context_pressure(projected_tokens);
    plan.compression_ratio = if projected_tokens == 0 {
        0.0
    } else {
        f64::from(current_input_tokens) / f64::from(projected_tokens)
    };
    plan.latency_ms = latency_ms;
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(AgentError::Cancelled);
    }
    if let Some(attempt) = &progress {
        attempt.saving();
    }
    let changed = commit_message_summary_plan(session, config, &plan)
        .await
        .inspect_err(|_| rejected("failed_checkpoint"))?;
    if changed == 0 {
        rejected("skipped");
        return Ok(None);
    }
    set_compaction_usage(session, &prepared, budget, projected_tokens);
    let tokens_saved = archived_message_tokens_saved(session, &plan);
    if let Some(tx) = event_tx {
        let _ = tx.try_send(context_compression_status(phase, "completed"));
        let _ = tx.try_send(super::summary_receipt(
            changed,
            tokens_saved,
            plan.active_usage_before_percent,
            plan.active_usage_after_percent,
            &plan.trigger_type,
        ));
        publish_applied_compaction_usage(session, tx);
    }
    if let Some(collector) = config.metrics_collector.as_ref() {
        collector.context_compressed(
            &session_id,
            session
                .agent_runtime_state
                .as_ref()
                .and_then(|state| state.round.last_round_id.clone())
                .unwrap_or(session_id.clone()),
            changed as u32,
            tokens_saved,
            plan.active_usage_before_percent,
            plan.active_usage_after_percent,
            super::summary_trigger_label(&plan.trigger_type),
            latency_ms,
        );
    }
    tracing::info!(%session_id, %pass_id, changed, projected_tokens, "Applied background message summary");
    Ok(Some(prepared))
}
