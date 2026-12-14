use super::{
    archived_message_tokens_saved, await_summary_step, base_compression_instructions,
    commit_message_summary_plan, context_compression_status, finalize_compression_candidate_plan,
    make_context_summarizer, projected_summary_request_tokens, publish_applied_compaction_usage,
    queued_identity_for, resolve_summary_model_route, set_compaction_usage, AgentError, AgentEvent,
    AgentLoopConfig, Arc, CancellationToken, CompressionTriggerType, Instant, LLMProvider,
    PreparedContext, QueuedRouteIdentity, Session, SummaryInterruption, SummaryModelRoute,
    SummaryRequestBudget, TokenBudget, TokenCounter, ToolSchema,
    AUTOMATIC_MESSAGE_SUMMARY_DEADLINE,
};
use crate::runtime::context_compaction::{BackgroundMessageSummaries, BackgroundSummaryOutput};
use bamboo_compression::{
    context_window_usage_percent, normalized_summary_target_ratio, CompressionCandidatePlan,
};
use bamboo_llm::provider::queued_snapshot_for;
use tokio::sync::mpsc;

#[allow(clippy::too_many_arguments)]
pub(super) async fn start(
    jobs: &BackgroundMessageSummaries,
    session: &Session,
    config: &AgentLoopConfig,
    candidate: CompressionCandidatePlan,
    route: SummaryModelRoute,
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
        let generate = async {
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
            if let Some(attempt) = progress.clone() {
                summarizer = summarizer.with_progress_callback(Arc::new(move |step| {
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
                .map(|report| (report, summarizer.take_map_receipts()))
        };
        let (report, parts) = match tokio::time::timeout_at(deadline, generate).await {
            Ok(Ok(report)) => report,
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
                    attempt.record_outcome("background_failed");
                }
                notify("failed_background");
                tracing::warn!(%pass_id, "Background message-summary generation timed out");
                return None;
            }
        };
        notify("background_ready");
        Some(BackgroundSummaryOutput {
            route_digest: route.digest,
            safe_window_percent,
            candidate,
            report,
            parts,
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
        route_digest,
        safe_window_percent,
        candidate,
        report,
        parts,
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
        tracing::debug!(%pass_id, "Background summary configuration changed before adoption");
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
    let (checked, quality) = super::super::continuity::review::generated(
        session,
        &candidate,
        budget.compression_window_tokens(),
        report.content,
    );
    let mut plan = match finalize_compression_candidate_plan(session, candidate, checked) {
        Ok(plan) => plan,
        Err(error) => {
            rejected("skipped");
            tracing::debug!(%pass_id, %error, "Background summary checkpoint no longer matches");
            return Ok(None);
        }
    };
    plan.logical_pass_id = Some(pass_id.clone());
    let session_id = session.id.clone();
    let projection = projected_summary_request_tokens(
        session,
        &plan,
        config,
        model_name,
        &session_id,
        tool_schemas,
        llm,
        budget,
        counter,
        None,
    );
    let (projected_tokens, prepared) = match await_summary_step(projection, cancel, None).await {
        Ok(Ok(projection)) => projection,
        Ok(Err(error)) => {
            rejected("background_failed");
            tracing::debug!(%pass_id, %error, "Background summary could not project the live request");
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
        tracing::debug!(
            %pass_id, projected_tokens, target_tokens, current_input_tokens,
            "Background summary does not reach the target with the live suffix"
        );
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
    let trigger_type = match plan.trigger_type {
        CompressionTriggerType::Auto => "auto",
        CompressionTriggerType::Manual => "manual",
        CompressionTriggerType::CriticalOverflow => "critical",
    };
    if let Some(tx) = event_tx {
        let _ = tx.try_send(context_compression_status(phase, "completed"));
        let _ = tx.try_send(AgentEvent::ContextSummarized {
            summary: session
                .conversation_summary
                .as_ref()
                .map(|summary| summary.content.chars().take(200).collect())
                .unwrap_or_default(),
            messages_summarized: changed,
            tokens_saved,
            usage_before_percent: plan.active_usage_before_percent,
            usage_after_percent: plan.active_usage_after_percent,
            trigger_type: trigger_type.into(),
        });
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
            trigger_type,
            latency_ms,
        );
    }
    tracing::info!(%session_id, %pass_id, changed, projected_tokens, "Applied background message summary");
    Ok(Some(prepared))
}
