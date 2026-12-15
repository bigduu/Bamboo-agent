//! A pressure fingerprint only defers proactive work. It never permits
//! a provider request, supplies cached text or authorizes an archive.
use super::*;
use std::time::Duration;

pub(super) fn pressure(
    session: &Session,
    config: &AgentLoopConfig,
    model: &str,
    route: &SummaryModelRoute,
    instructions: &Option<String>,
    diagnostic: Recovery,
) -> Option<Pressure> {
    let mut hash = DefaultHasher::new();
    (
        &session.id,
        session.created_at,
        session.conversation_revision(),
        session.compression_events.last().map(|e| &e.id),
        session.root_tool_authority_revision,
        model,
        &route.model,
        route.digest,
        instructions,
    )
        .hash(&mut hash);
    (
        config.summary_target_ratio.to_bits(),
        config.summary_safe_window_percent,
        route
            .provider
            .default_compression_reasoning_effort(&route.model),
    )
        .hash(&mut hash);
    // Late tool discovery may reprepare the same provider input with a
    // different schema list. Account for tool costs via the input and
    // retained bands, and authority changes via the tool revision.
    serde_json::to_vec(&(&session.model_ref, &session.authority_identity))
        .ok()?
        .hash(&mut hash);
    Some(Pressure::new(hash.finish(), diagnostic))
}

pub(super) fn reject(
    session: &Session,
    config: &AgentLoopConfig,
    attempt: Option<&ContextCompaction>,
    pressure: Option<Pressure>,
    diagnostic: Recovery,
) {
    let (Some(pressure), Some(registry)) = (pressure, &config.context_compactions) else {
        return;
    };
    if let Some(attempt) = attempt {
        attempt.diagnostic(diagnostic.clone());
    }
    registry.remember(session, pressure, diagnostic);
}

/// A client can watch the current operation before generation finishes.
/// Without a live observer there is no new wait on the ordinary chat path.
/// Stop and the remaining round budget still bound this whole future.
#[allow(clippy::too_many_arguments)]
pub(super) async fn choose(
    attempt: &ContextCompaction,
    diagnostic: Recovery,
    session: &Session,
    config: &AgentLoopConfig,
    model: &str,
    tools: &[ToolSchema],
    llm: &Arc<dyn LLMProvider>,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
    plan: &CompressionPlan,
    projected: u32,
    events: Option<&mpsc::Sender<AgentEvent>>,
) -> Option<PreparedContext> {
    let original = original_input(session, config, model, tools, llm, budget, counter).await?;
    if !diagnostic.material_saving(projected, original) || !model_is_current(session, config) {
        return None;
    }
    let choice = attempt.offer(diagnostic, original);
    if let Some(tx) = events {
        let _ = tx.try_send(context_compression_status("pre-turn", "awaiting_recovery"));
    }
    if !matches!(
        tokio::time::timeout(Duration::from_secs(30), choice).await,
        Ok(Ok(RecoveryAction::CompressLess))
    ) {
        // Normal preparation rechecks the original request. No approval
        // or a disconnected observer never authorizes an archive.
        return None;
    }
    let (current, prepared) = projected_summary_request_tokens(
        session,
        plan,
        config,
        model,
        &session.id,
        tools,
        llm,
        budget,
        counter,
        None,
    )
    .await
    .ok()?;
    (current == projected && !prepared.truncation_occurred).then_some(prepared)
}

pub(super) fn model_is_current(session: &Session, config: &AgentLoopConfig) -> bool {
    config
        .session_model_router
        .as_ref()
        .and_then(|router| router.sessions.get(&session.id))
        .is_none_or(|entry| {
            let current = entry.read();
            current.created_at == session.created_at
                && current.model_selection_revision().unwrap_or_default()
                    == config.session_model_revision.unwrap_or_default()
        })
}

async fn original_input(
    session: &Session,
    config: &AgentLoopConfig,
    model: &str,
    tools: &[ToolSchema],
    llm: &Arc<dyn LLMProvider>,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
) -> Option<u32> {
    let mut staged = session.clone();
    let ledger = enforce_model_context_ledger_retention(&mut staged, budget, counter);
    let Ok(mut prepared) = fit_context(&staged, config, budget, counter, ledger.tokens) else {
        return None;
    };
    if prepared.truncation_occurred
        || transforms::apply_message_transforms(config, &mut prepared, llm, &session.id, model)
            .await
            .is_err()
    {
        return None;
    }
    let Ok(usage) = super::super::stream_execution::project_request_usage(
        &staged, &prepared, config, tools, model, llm,
    )
    .await
    else {
        return None;
    };
    let Ok(late) = late_bound_tool_schema_reserve(&staged, tools, &usage, counter) else {
        return None;
    };
    (!prepared.truncation_occurred
        && usage.ledger_rendered_bytes <= MAX_MODEL_CONTEXT_RENDERED_BYTES)
        .then(|| usage.input_tokens.saturating_add(late))
}
