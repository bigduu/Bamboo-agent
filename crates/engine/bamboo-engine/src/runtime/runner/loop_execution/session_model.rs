//! Apply an explicitly saved Session profile at a primary request boundary.
use bamboo_domain::future::boxed_for_debug;
use bamboo_domain::ResultContext;
use std::sync::Arc;

use bamboo_agent_core::{AgentError, Session};
use bamboo_domain::ProviderModelRef;
use bamboo_llm::LLMProvider;

use super::startup::LoopRunState;
use crate::model_config_helper::{
    get_reasoning_effort_for_provider, resolve_provider_type, try_resolve_primary_model,
};
use crate::runtime::config::AgentLoopConfig;
use crate::runtime::runner::image_fallback;

/// The published cache makes a same-Host PATCH visible even during retry
/// backoff. The ordinary round prelude also adopts the durable selection.
pub(super) async fn refresh(
    session: &mut Session,
    state: &mut LoopRunState,
    config: &mut AgentLoopConfig,
    llm: &mut Arc<dyn LLMProvider>,
) -> Result<(), AgentError> {
    let Some(router) = config.session_model_router.as_ref() else {
        return Ok(());
    };
    if let Some(entry) = router.sessions.get(&session.id) {
        let cached = entry.read();
        if cached.model_selection_revision() > session.model_selection_revision() {
            session.adopt_model_selection(&cached);
        }
    }
    let revision = session.model_selection_revision();
    if revision == config.session_model_revision || revision.is_none() {
        return Ok(());
    }

    let runtime = &mut state.runtime_state;
    let current_model = &mut state.model_name;
    let live = router.config.read().await;
    let requested = session.model_ref.clone().unwrap_or_else(|| {
        ProviderModelRef::new(
            session
                .provider_name()
                .or_else(|| config.provider_name.clone())
                .unwrap_or_else(|| live.effective_default_provider().into()),
            &session.model,
        )
    });
    let same_route = config.provider_name.as_deref() == Some(requested.provider.as_str())
        && current_model == &requested.model;
    if !same_route {
        let selected = try_resolve_primary_model(&live, &router.registry, &requested)
            .map_err_context("Session model selection", AgentError::LLMNonRetryable)?;
        let provider = selected.target.provider;
        *current_model = selected.target.model;
        *llm = selected.provider;
        config.provider_type = resolve_provider_type(&live, &provider, &router.registry);
        config.provider_name = Some(provider.clone());
        config.model_name = Some(current_model.clone());
        config.auxiliary_model_resolver = Some(crate::model_areas::live_auxiliary_model_resolver(
            router.config.clone(),
            router.registry.clone(),
            provider.clone(),
        ));
        config.vision_model_resolver = Some(image_fallback::configured_vision_resolver(
            router.config.clone(),
            config.app_data_dir.clone(),
            provider.clone(),
        ));
        config.legacy_vision_model_resolver = config
            .image_fallback
            .as_ref()
            .filter(|fallback| fallback.mode == crate::ImageFallbackMode::Vision)
            .map(|fallback| {
                let source = bamboo_llm::provider_registry::LegacyVisionProviderSource::capture(
                    &live,
                    &provider,
                    llm.clone(),
                    selected.managed_origin.clone(),
                )
                .ok()
                .map(Arc::new);
                image_fallback::legacy_vision_resolver(
                    live.clone(),
                    provider.clone(),
                    llm.clone(),
                    fallback.vision_model.clone(),
                    config.app_data_dir.clone(),
                    true,
                    source,
                )
            });
        config.resume_auxiliary_resolver = None;
        config.background_model_resolver = None;
        config.host_gold_run = None;
        config.gold_target_resolver = selected.managed_origin.map(|origin| {
            let live = router.config.clone();
            let main = llm.clone();
            let provider = provider.clone();
            Arc::new(move |model: &str, delegate: Arc<dyn LLMProvider>| {
                bamboo_llm::gold_admission::guarded_gold_target_with_origin(
                    live.clone(),
                    origin.clone(),
                    ProviderModelRef::new(&provider, model),
                    main.clone(),
                    delegate,
                )
            }) as crate::runtime::config::GoldTargetResolver
        });
        // Rebuild provider-specific wire history from the canonical conversation.
        session.invalidate_provider_transcript(
            bamboo_domain::ProviderTranscriptResetReason::ProviderSwitch,
        );
        session.clear_responses_continuation();
        runtime.llm.responses_previous_id = None;
        runtime.llm.model_name.clone_from(&config.model_name);
        runtime.llm.provider_name.clone_from(&config.provider_name);
    }
    let provider = config
        .provider_name
        .as_deref()
        .unwrap_or(&requested.provider);
    let role_effort = live
        .defaults
        .as_ref()
        .map(|d| &d.chat)
        .filter(|target| target.provider == provider && target.model == *current_model)
        .and_then(|target| target.reasoning_effort);
    config.reasoning_effort = session
        .reasoning_effort
        .or(requested.reasoning_effort)
        .or(role_effort)
        .or_else(|| get_reasoning_effort_for_provider(&live, provider));
    drop(live);
    if !same_route {
        super::pipeline::refresh_auxiliary_models_for_round(state, config);
    }
    config.session_model_revision = revision;
    Ok(())
}

/// Replan only when preflight or the provider retry driver suppressed an unsent request.
#[allow(clippy::too_many_arguments)]
pub(super) async fn execute(
    session: &mut Session,
    state: &mut LoopRunState,
    config: &mut AgentLoopConfig,
    llm: &mut Arc<dyn LLMProvider>,
    event_tx: &tokio::sync::mpsc::Sender<bamboo_agent_core::AgentEvent>,
    cancel_token: &tokio_util::sync::CancellationToken,
    tools: &[bamboo_agent_core::tools::ToolSchema],
    direct_tool: Option<&Arc<dyn bamboo_agent_core::tools::ToolExecutor>>,
    progress: Option<&str>,
    memory: Option<crate::runtime::runner::round_lifecycle::PromptMemoryExposureFrame<'_>>,
    recovery: Option<crate::runtime::runner::round_lifecycle::RoundRecoveryPolicy<'_>>,
    mut desktop: Option<(
        &Arc<dyn bamboo_agent_core::tools::ToolExecutor>,
        &mut super::super::tool_execution::ToolPolicyGuard,
        usize,
    )>,
) -> Result<crate::runtime::runner::round_lifecycle::RoundLlmExecutionOutput, AgentError> {
    loop {
        if cancel_token.is_cancelled() {
            return Err(AgentError::Cancelled);
        }
        refresh(session, state, config, llm).await?;
        if let Some(executor) = direct_tool {
            super::super::goal_dispatch::reopen_changed_results(
                session,
                config,
                &mut state.task_context,
                event_tx,
            )
            .await?;
            if let Some(output) = super::team_check::host_tool(
                session,
                config,
                executor.as_ref(),
                tools,
                llm.as_ref(),
                &state.model_name,
            )
            .await
            {
                if cancel_token.is_cancelled() {
                    return Err(AgentError::Cancelled);
                }
                return Ok(output);
            }
        }
        super::super::goal_dispatch::retract_unreported(
            session,
            config,
            &mut state.task_context,
            event_tx,
        )
        .await?;
        if super::super::goal_dispatch::awaiting_snapshot(session) {
            return Err(AgentError::Tool("Host cannot safely initialize the saved Task graph. Check the first input, native Task and SubAgent availability and dispatch policy before retrying.".into()));
        }
        // An opted-in deterministic Goal can only finish from the native
        // verified receipt path above. A model stream could otherwise announce
        // an uncommitted result before any final-message validator runs.
        if super::super::goal_dispatch::owns_verdict(session) {
            return Err(AgentError::Tool("Host could not confirm the current Goal receipts and Task board. No verified decision was published.".into()));
        }
        let launch = desktop
            .as_mut()
            .zip(memory)
            .map(
                |((tools, guard, turn), mem)| super::super::desktop::Dispatch {
                    tools,
                    turn: *turn,
                    model_name: &state.model_name,
                    round_id: mem.round_id,
                    state: tokio::sync::Mutex::new((
                        &mut state.runtime_state,
                        &mut **guard,
                        &mut state.task_context,
                    )),
                },
            );
        let result = bamboo_compression::counter::with_request_counts(boxed_for_debug(|| {
            crate::runtime::runner::round_lifecycle::execute_llm_round(
                session,
                config,
                llm,
                event_tx,
                cancel_token,
                &state.session_id,
                &state.model_name,
                tools,
                progress,
                memory,
                recovery.map(|p| super::super::round_lifecycle::RoundRecoveryPolicy {
                    desktop: launch
                        .as_ref()
                        .map(|d| d as &dyn super::super::desktop::EarlyDispatch),
                    ..p
                }),
            )
        }))
        .await;
        if !matches!(result, Err(AgentError::ModelSelectionChanged)) {
            return result;
        }
    }
}
