//! Speculate on one history slice after an idle turn, never on the main
//! request path. The durable cache and foreground packing are authoritative.
use super::token_budget::resolve_auxiliary_token_budget;
use crate::llm_summarizer::{IdlePolicy, LlmSummarizer, SegmentHistory, SummaryRequestBudget};
use crate::runtime::config::AgentLoopConfig;
use bamboo_compression::{
    build_forced_compression_candidate_plan_with_fixed_tokens,
    build_message_summary_candidate_plan_with_fixed_tokens,
};
use bamboo_config::ContextManagementStrategy;
use bamboo_domain::{
    storage::SummarySegmentScope, AgentHookPoint, CompressionTriggerType, Session,
};
use bamboo_llm::provider::queued_snapshot_for;
use tokio_util::sync::CancellationToken;

fn near_trigger(session: &Session) -> bool {
    let Some(budget) = session.effective_token_budget() else {
        return false;
    };
    let Some(usage) = &session.token_usage else {
        return false;
    };
    let Some(pressure) = &usage.context_pressure else {
        return false;
    };
    let range = budget.compression_thresholds();
    let measured = pressure.estimated_input_tokens;
    !usage.truncation_occurred
        && pressure.window_tokens == budget.compression_window_tokens()
        && pressure.trigger_tokens == range.trigger_tokens
        && measured > range.target_tokens
        && measured.saturating_add(range.headroom) >= range.trigger_tokens
        && measured < range.trigger_tokens
        && measured.saturating_add(range.headroom) < range.input_limit
}

pub(crate) fn on_success(
    config: &AgentLoopConfig,
) -> Option<impl FnOnce(&Session, &CancellationToken)> {
    on_success_with_slots(config, &crate::llm_summarizer::MAP_PACKING_SLOTS)
}

pub(crate) fn on_success_with_slots(
    config: &AgentLoopConfig,
    slots: &'static tokio::sync::Semaphore,
) -> Option<impl FnOnce(&Session, &CancellationToken)> {
    let jobs = config.segment_warmups.clone()?;
    let storage = config.storage.clone()?;
    let resolver = config.auxiliary_model_resolver.clone()?;
    let strategy = config.context_management.strategy;
    let live = config
        .session_model_router
        .as_ref()
        .map(|router| router.config.clone());
    if strategy == ContextManagementStrategy::RetrievalWindow
        || config.resume_auxiliary_resolver.is_some()
        || config
            .hook_runner
            .has_hooks_for(AgentHookPoint::BeforeCompression)
        || config.persistence.is_none()
    {
        return None;
    }
    let prose = strategy == ContextManagementStrategy::MessageSummary;
    let summaries = config.background_message_summaries.clone();
    let ratio = config.summary_target_ratio;
    let safe_window = config.summary_safe_window_percent;
    let instructions = config.compression_instructions.clone();
    let app_data_dir = config.app_data_dir.clone();
    let model_limits_section = config.model_limits_section.clone();
    let legacy_model_limits = config.legacy_model_limits.clone();
    Some(move |session: &Session, stop: &CancellationToken| {
        if !near_trigger(session)
            || session.has_pending_question()
            || session.force_manual_compression.is_some()
            || summaries.as_ref().is_some_and(|j| j.busy(&session.id))
        {
            return;
        }
        let Some(scope) = SummarySegmentScope::for_session(session) else {
            return;
        };
        let Some(budget) = session.effective_token_budget().cloned() else {
            return;
        };
        let count = session.messages.len();
        let last = session.messages.last().map(|m| m.id.clone());
        jobs.start(&session.id, stop, async move {
            let Ok(Some(saved)) = storage.load_session(&scope.session_id).await else {
                return;
            };
            if SummarySegmentScope::for_session(&saved).as_ref() != Some(&scope)
                || saved.messages.len() != count
                || saved.messages.last().map(|m| &m.id) != last.as_ref()
                || saved.has_pending_question()
                || saved.force_manual_compression.is_some()
                || bamboo_domain::validate_message_summary_tool_protocol(&saved).is_err()
                || saved
                    .last_run_status()
                    .as_deref()
                    .is_some_and(|s| s != "completed")
            {
                return;
            }
            // An interactive user may have disabled speculation or changed
            // strategy during the idle delay. A busy live config is a miss.
            if let Some(current) = live.as_ref() {
                let Ok(current) = current.try_read() else {
                    return;
                };
                if !current.features.background_summary_segments
                    || current.context_management.strategy != strategy
                {
                    return;
                }
            }
            let models = resolver();
            let (Some(route), Some(model), Some(provider), None) = (
                models.summarization_route_digest,
                models.summarization_model_name,
                models.summarization_model_provider,
                models.summarization_model_error,
            ) else {
                return;
            };
            let Ok(provider) = queued_snapshot_for(provider) else {
                return;
            };
            let instructions = saved
                .compression_instructions
                .as_deref()
                .or(instructions.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let history = SegmentHistory::new(Some(storage), &saved, Some(route), prose, None);
            let policy = IdlePolicy::recent(&saved.compression_events, &model, prose, ratio);
            let planned = tokio::task::spawn_blocking(move || {
                let plan = if prose {
                    build_message_summary_candidate_plan_with_fixed_tokens
                } else {
                    build_forced_compression_candidate_plan_with_fixed_tokens
                };
                plan(
                    &saved,
                    &saved.model,
                    Some(&budget),
                    ratio,
                    CompressionTriggerType::Auto,
                    0,
                )
            })
            .await;
            let Ok(Ok(plan)) = planned else { return };
            if plan.source_tokens < 2048 {
                return;
            }
            let settings = AgentLoopConfig {
                app_data_dir,
                model_limits_section,
                legacy_model_limits,
                ..Default::default()
            };
            let limits = resolve_auxiliary_token_budget(&settings, &model, provider.as_ref()).await;
            let budget = SummaryRequestBudget::from_token_budget(
                &limits,
                safe_window,
                plan.target_summary_tokens,
                plan.summary_target_ratio,
            );
            let mut summarizer = LlmSummarizer::new(provider, model, None, None)
                .with_custom_instructions(instructions)
                .with_heuristic_fallback_on_error(false)
                .with_request_budget(budget);
            summarizer.segments = history;
            if summarizer
                .warm_segment(&plan.messages_to_summarize, &policy, slots)
                .await
                .is_err()
            {
                tracing::debug!("Optional background history map unavailable");
            }
        });
    })
}
