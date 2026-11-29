//! Resume execution port adapter.
//!
//! Bridges the application-layer `ResumeExecutionPort` trait to server
//! infrastructure (storage, runner lifecycle, agent spawning).
//!
//! `AppStateResumeRef` is a newtype wrapper around `Data<AppState>` to satisfy
//! Rust's orphan rules (can't impl a foreign trait on a foreign type).

use async_trait::async_trait;
use bamboo_agent_core::AgentEvent;
use bamboo_engine::execution::{reserve_session_execution, SessionExecutionReserveOutcome};
use bamboo_engine::model_areas::resolve_global_area_models;
use bamboo_engine::model_config_helper::{
    resolve_gold_config, resolve_provider_routing_key, resolve_provider_type,
    GOLD_CONFIG_METADATA_KEY,
};
use bamboo_engine::session_app::approval_replay::{
    apply_permission_replay_result, find_permission_replay_target,
    refresh_retained_approval_replay_posture, repark_permission_replay,
    resolve_permission_replay_owner, restore_permission_replay_authorization,
    restore_permission_replay_caller, restore_permission_replay_execution,
    validate_permission_replay_authority, ApprovalReplayDecision, PermissionReplayTarget,
};
use bamboo_engine::session_app::execute::consume_pending_clarification_resume;
use bamboo_engine::session_app::provider_model::{persist_model_ref, session_effective_model_ref};
use bamboo_engine::session_app::respond::{
    PERMISSION_REEXECUTE_GENERATION_METADATA_KEY, PERMISSION_REEXECUTE_METADATA_KEY,
};
use bamboo_engine::session_app::resume::{ResumeExecutionPort, ResumeSpawnRequest};
use tokio::sync::{broadcast, oneshot};

use super::session_events::get_or_create_event_sender;
use super::AppState;
use crate::handlers::agent::execute::runtime::spawn_event_forwarder_with_root_actor;
use crate::handlers::agent::execute::runtime::SpawnAgentExecution;

/// Newtype wrapper that implements `ResumeExecutionPort`.
///
/// Needed because Rust's orphan rules prevent implementing
/// `bamboo_engine::session_app::resume::ResumeExecutionPort` directly on
/// `actix_web::web::Data<AppState>`.
pub struct AppStateResumeRef(pub actix_web::web::Data<AppState>);

impl AppStateResumeRef {
    /// Start the successor independently of the client, and report whether
    /// the physical claim reached Main before either the tool or model starts.
    pub(crate) async fn dispatch_once_response(
        &self,
        request: ResumeSpawnRequest,
        approval: Option<std::sync::Arc<bamboo_domain::SupervisorApprovalCommit>>,
    ) -> std::io::Result<()> {
        let (ack, claimed) = oneshot::channel();
        let owner = Self(self.0.clone());
        tokio::spawn(async move {
            owner
                .spawn_resume_with_origin(request, true, approval, Some(ack))
                .await;
        });
        claimed.await.map_err(|_| {
            std::io::Error::other("Permission response was saved but its execution could not start; retry the same decision")
        })?
    }
}

#[cfg(test)]
#[path = "supervisor_approval_tests.rs"]
pub(crate) mod supervisor_tests;

#[async_trait]
impl ResumeExecutionPort for AppStateResumeRef {
    async fn load_session(&self, session_id: &str) -> Option<bamboo_agent_core::Session> {
        AppState::load_session(&self.0, session_id).await
    }

    async fn save_and_cache_session(&self, session: &mut bamboo_agent_core::Session) {
        AppState::save_and_cache_session(&self.0, session).await;
    }

    async fn reserve_session_execution(
        &self,
        session_id: &str,
        event_sender: &broadcast::Sender<AgentEvent>,
    ) -> SessionExecutionReserveOutcome {
        reserve_session_execution(
            &self.0.agent,
            &self.0.agent_runners,
            &self.0.session_event_senders,
            session_id,
            event_sender,
        )
        .await
    }

    async fn get_or_create_event_sender(&self, session_id: &str) -> broadcast::Sender<AgentEvent> {
        get_or_create_event_sender(&self.0.session_event_senders, session_id).await
    }

    async fn prepare_response_execution(
        &self,
        reservation: &mut bamboo_engine::execution::SessionExecutionReservation,
    ) -> std::io::Result<()> {
        use bamboo_engine::session_app::repository::SessionAccess;
        let session = self
            .0
            .session_repo
            .inspect_for_response(reservation.session_id())
            .await
            .map_err(std::io::Error::other)?
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::NotFound, "response session missing")
            })?;
        reservation.bind_root_actor(&self.0.agent, &session).await
    }

    fn dispatch_resume_execution(
        &self,
        request: ResumeSpawnRequest,
    ) -> Result<(), ResumeSpawnRequest> {
        let owner = Self(self.0.clone());
        tokio::spawn(async move {
            ResumeExecutionPort::spawn_resume_execution(&owner, request).await;
        });
        Ok(())
    }

    fn dispatch_configured_resume_execution(
        &self,
        request: ResumeSpawnRequest,
    ) -> Result<(), ResumeSpawnRequest> {
        let owner = Self(self.0.clone());
        tokio::spawn(async move {
            ResumeExecutionPort::spawn_configured_resume_execution(&owner, request).await;
        });
        Ok(())
    }

    async fn spawn_resume_execution(&self, request: ResumeSpawnRequest) {
        self.spawn_resume_with_origin(request, false, None, None)
            .await;
    }

    async fn spawn_configured_resume_execution(&self, request: ResumeSpawnRequest) {
        self.spawn_resume_with_origin(request, true, None, None)
            .await;
    }
}

impl AppStateResumeRef {
    async fn spawn_resume_with_origin(
        &self,
        request: ResumeSpawnRequest,
        from_config: bool,
        approval: Option<std::sync::Arc<bamboo_domain::SupervisorApprovalCommit>>,
        claim_ack: Option<oneshot::Sender<std::io::Result<()>>>,
    ) {
        let ResumeSpawnRequest {
            session_id,
            mut session,
            mut execution_reservation,
            event_sender,
            config,
        } = request;
        if let Err(error) = execution_reservation.ensure_registered().await {
            tracing::warn!(
                %session_id,
                run_id = %execution_reservation.run_id(),
                %error,
                "cannot resume server session without exact router ownership"
            );
            return;
        }

        if let Err(error) = execution_reservation
            .bind_root_actor(&self.0.agent, &session)
            .await
        {
            tracing::warn!(%session_id, %error, "Root resume Actor binding rejected before execution");
            execution_reservation.abandon().await;
            return;
        }

        // Prepare the same execution-local Workspace bridge before response
        // publication or approved-tool replay can produce side effects.
        let workspace_agent = match self.0.workspace_handoffs.bind_legacy_execution(
            &self.0.agent,
            &session,
            &execution_reservation,
        ) {
            Ok(agent) => agent,
            Err(error) => {
                tracing::warn!(%session_id, %error,
                    "Root resume Workspace binding rejected before execution");
                execution_reservation.abandon().await;
                return;
            }
        };
        let workspace_agent = if from_config {
            std::sync::Arc::new(workspace_agent.with_config_derived_image_fallback())
        } else {
            workspace_agent
        };
        let execution_binding = Some((
            workspace_agent,
            self.0
                .tools_for(if session.kind == bamboo_agent_core::SessionKind::Child {
                    crate::tools::ToolSurface::Child
                } else {
                    crate::tools::ToolSurface::Root
                }),
        ));

        let config_snapshot = self.0.config.read().await.clone();
        let model = session.model.clone();
        let session_model_ref = session_effective_model_ref(&session);
        let requested_provider = session_model_ref
            .as_ref()
            .map(|model_ref| model_ref.provider.as_str())
            .unwrap_or(config.provider_name.as_str());
        let resolved_provider_name = match resolve_provider_routing_key(
            &config_snapshot,
            requested_provider,
            &self.0.provider_registry,
        ) {
            Ok(provider) => provider,
            Err(error) => {
                tracing::error!(
                    %session_id,
                    provider = requested_provider,
                    %error,
                    "resume provider target is unavailable; refusing to fall back"
                );
                execution_reservation.abandon().await;
                return;
            }
        };
        if let Some(mut model_ref) = session_model_ref {
            model_ref.provider = resolved_provider_name.clone();
            persist_model_ref(&mut session, &model_ref);
        }
        let (provider_override, provider_override_managed_registry) = match self
            .0
            .provider_registry
            .get_with_origin(&resolved_provider_name)
        {
            Some(provider) => provider,
            None => {
                tracing::error!(
                    %session_id,
                    provider = %resolved_provider_name,
                    "resume provider disappeared after resolution; refusing to fall back"
                );
                execution_reservation.abandon().await;
                return;
            }
        };
        let legacy_vision_provider_source =
            bamboo_llm::provider_registry::LegacyVisionProviderSource::capture(
                &config_snapshot,
                &resolved_provider_name,
                provider_override.clone(),
                provider_override_managed_registry.clone(),
            )
            .ok()
            .map(std::sync::Arc::new);
        let resolved_provider_type = resolve_provider_type(
            &config_snapshot,
            &resolved_provider_name,
            &self.0.provider_registry,
        );
        // Auxiliary models are global (config-derived), never session-bound.
        let areas = resolve_global_area_models(
            &config_snapshot,
            &resolved_provider_name,
            &self.0.provider_registry,
        );
        let resolved_fast_model = config
            .fast_model
            .clone()
            .or_else(|| areas.fast.as_ref().map(|m| m.model_name.clone()));
        let resolved_fast_provider = areas.fast.map(|m| m.provider);
        let resolved_background_model = config
            .background_model
            .clone()
            .or_else(|| areas.background.as_ref().map(|m| m.model_name.clone()));
        let resolved_bg_provider = config
            .background_model_provider
            .clone()
            .or_else(|| areas.background.map(|m| m.provider));
        let resolved_summarization_model = config
            .summarization_model
            .clone()
            .or_else(|| areas.summarization.as_ref().map(|m| m.model_name.clone()));
        let resolved_summarization_provider = config
            .summarization_model_provider
            .clone()
            .or_else(|| areas.summarization.map(|m| m.provider));
        let is_child_session = session.kind == bamboo_agent_core::SessionKind::Child;
        let reasoning_effort = session.reasoning_effort;
        let reasoning_effort_source = session
            .metadata
            .get("reasoning_effort_source")
            .cloned()
            .unwrap_or_default();

        let image_fallback = config.image_fallback.clone();
        let gold_config = resolve_gold_config(
            &config_snapshot,
            session
                .metadata
                .get(GOLD_CONFIG_METADATA_KEY)
                .map(String::as_str),
        )
        .or(config.gold_config.clone());

        let (mpsc_tx, mpsc_rx) = tokio::sync::mpsc::channel::<bamboo_agent_core::AgentEvent>(100);

        let state = self.0.clone();
        let mut history_commit_barrier = spawn_event_forwarder_with_root_actor(
            state.clone(),
            session_id.clone(),
            execution_reservation.run_id().to_string(),
            mpsc_rx,
            event_sender,
            gold_config.clone(),
            execution_reservation.root_actor_writer(),
        );
        let response_events = execution_reservation.take_root_response_events();
        if !response_events.is_empty() {
            for event in response_events {
                if mpsc_tx.send(event).await.is_err() {
                    execution_reservation.abandon().await;
                    return;
                }
            }
            if !history_commit_barrier
                .send_and_wait(&mpsc_tx, session_id.clone())
                .await
            {
                tracing::warn!(%session_id, "Root response publication was not confirmed");
                execution_reservation.abandon().await;
                return;
            }
        }

        let model_roster = bamboo_engine::ModelRoster {
            model: Some(model),
            provider_name: Some(resolved_provider_name.clone()),
            provider_type: resolved_provider_type,
            fast: bamboo_engine::RoleModel::from_parts(resolved_fast_model, resolved_fast_provider),
            background: bamboo_engine::RoleModel::from_parts(
                resolved_background_model,
                resolved_bg_provider,
            ),
            summarization: bamboo_engine::RoleModel::from_parts(
                resolved_summarization_model,
                resolved_summarization_provider,
            ),
        };

        // If the user just approved a permission prompt, the gated tool call was
        // intercepted before it ran — its result is only a placeholder. Typed
        // replay restores authorization from the committed receipt. Re-execute
        // the tool, write back its output, then start the loop. This happens off
        // the /respond path and streams via the same mpsc → forwarder,
        // so the re-run shows up live and the model sees genuine output instead of
        // inferring it. The common (non-permission) resume path is unchanged.
        let reexecute_tool_call_id = session
            .metadata
            .get(PERMISSION_REEXECUTE_METADATA_KEY)
            .cloned();
        let reexecute_request_generation = session
            .metadata
            .get(PERMISSION_REEXECUTE_GENERATION_METADATA_KEY)
            .cloned();
        let reexecute_tool_call_id = match reexecute_tool_call_id {
            None => {
                if reexecute_request_generation.is_some() {
                    tracing::error!(
                        %session_id,
                        "orphaned permission replay generation marker; refusing to resume"
                    );
                    return;
                }
                // Keep the durable startup marker armed across every async
                // preparation step. Clear it only in the in-memory snapshot at
                // the synchronous handoff to the spawned runner; the runner's
                // first checkpoint durably acknowledges takeover.
                let Some(execution_reservation) = claim_once_response_handoff(
                    &state,
                    &mut session,
                    execution_reservation,
                    approval.as_deref(),
                    claim_ack,
                )
                .await
                else {
                    return;
                };
                record_owned_permission_continuation(&mut session, &execution_reservation);
                consume_pending_clarification_resume(&mut session);
                SpawnAgentExecution {
                    state: state.clone(),
                    session_id,
                    session,
                    execution_reservation,
                    is_child_session,
                    provider_name: resolved_provider_name,
                    provider_override: Some(provider_override.clone()),
                    provider_override_managed_registry,
                    legacy_vision_provider_source,
                    model_roster,
                    reasoning_effort,
                    reasoning_effort_source,
                    disabled_tools: config.disabled_tools,
                    disabled_skill_ids: config.disabled_skill_ids,
                    mpsc_tx,
                    history_commit_barrier,
                    image_fallback,
                    gold_config,
                    app_data_dir: Some(state.app_data_dir.clone()),
                    // Resume has no per-request override channel; the
                    // config-level default (issue #221) still applies.
                    run_budget: None,
                }
                .spawn_with_native_inputs(None, execution_binding);
                return;
            }
            Some(id) => id,
        };

        tokio::spawn(async move {
            let mut session = session;

            if let Some(replay_target) = find_pending_tool_call(
                &session,
                &reexecute_tool_call_id,
                reexecute_request_generation.as_deref(),
            ) {
                if reexecute_request_generation.is_none()
                    && replay_target.request_generation().is_some()
                {
                    tracing::error!(
                        %session_id,
                        tool_call_id = %reexecute_tool_call_id,
                        "typed permission replay is missing its generation marker; refusing to resume"
                    );
                    return;
                }
                let tool_call = replay_target.tool_call().clone();
                let tool_name = tool_call.function.name.clone();
                let executor = state.tools_for(crate::tools::ToolSurface::Root);
                let executor = executor.for_session(&session).unwrap_or(executor);
                let replay_owner = match resolve_permission_replay_owner(
                    &session,
                    &replay_target,
                    executor.as_ref(),
                ) {
                    Ok(owner) => owner,
                    Err(error) => {
                        tracing::error!(%session_id, %error, "retained permission operation refused; pending markers preserved");
                        return;
                    }
                };
                if replay_owner.is_none() && reexecute_request_generation.is_some() {
                    tracing::error!(%session_id, %tool_name, "approved replay has no registered execution owner; markers retained");
                    return;
                }
                let executing_supervisor = match validate_permission_replay_authority(
                    &session,
                    &replay_target,
                    replay_owner.as_deref().unwrap_or(&tool_name),
                ) {
                    Ok(observation) => observation,
                    Err(error) => {
                        tracing::error!(%session_id, %error, "Supervisor approval replay binding failed closed");
                        return;
                    }
                };
                let executing_caller = match restore_permission_replay_caller(
                    &session,
                    &replay_target,
                ) {
                    Ok(observation) => observation,
                    Err(error) => {
                        tracing::error!(%session_id, %error, "original caller replay binding failed closed; markers preserved");
                        return;
                    }
                };
                let retained_execution = match restore_permission_replay_execution(
                    &session,
                    &replay_target,
                    replay_owner.as_deref().unwrap_or(&tool_name),
                ) {
                    Ok(execution) => execution,
                    Err(error) => {
                        tracing::error!(%session_id, %error, "retained contract refused; markers preserved");
                        return;
                    }
                };
                let configured_mode = state
                    .permission_checker
                    .permission_config()
                    .map(|config| config.mode())
                    .unwrap_or_default();
                let decision = match refresh_retained_approval_replay_posture(
                    state.storage.as_ref(),
                    &mut session,
                    configured_mode,
                    replay_owner.as_deref(),
                    retained_execution.as_ref(),
                )
                .await
                {
                    Ok(decision) => decision,
                    Err(error) => {
                        // The durable marker remains intact so a later retry can
                        // re-check policy; no ToolStart or executor entry occurs.
                        tracing::error!(
                            %session_id,
                            tool_call_id = %reexecute_tool_call_id,
                            %error,
                            "approval replay posture refresh failed closed"
                        );
                        return;
                    }
                };
                let blocked_by_tool_authority = matches!(
                    decision,
                    ApprovalReplayDecision::BlockedByRootToolAuthority
                        | ApprovalReplayDecision::BlockedByUnavailableTool
                );
                let Some(reservation) = claim_once_response_handoff(
                    &state,
                    &mut session,
                    execution_reservation,
                    approval.as_deref(),
                    claim_ack,
                )
                .await
                else {
                    return;
                };
                execution_reservation = reservation;

                session.metadata.remove(PERMISSION_REEXECUTE_METADATA_KEY);
                session
                    .metadata
                    .remove(PERMISSION_REEXECUTE_GENERATION_METADATA_KEY);

                let (content, success) = match decision {
                    ApprovalReplayDecision::BlockedByPlan(_) => (
                        format!(
                            "Plan mode blocked approved mutating tool '{tool_name}'; the stale approval was not executed"
                        ),
                        false,
                    ),
                    ApprovalReplayDecision::BlockedByRootToolAuthority => (
                        format!(
                            "Root orchestration policy blocked approved tool '{tool_name}'; the stale approval was not executed"
                        ),
                        false,
                    ),
                    ApprovalReplayDecision::BlockedByUnavailableTool => (
                        format!(
                            "Approved tool '{tool_name}' is no longer available; the stale approval was not executed"
                        ),
                        false,
                    ),
                    ApprovalReplayDecision::Execute(flags) => {
                        let replay_owner = replay_owner
                            .as_deref()
                            .expect("Execute requires a registered execution owner");
                        let Some(permission_config) =
                            state.permission_checker.permission_config()
                        else {
                            tracing::error!(
                                %session_id,
                                tool_call_id = %reexecute_tool_call_id,
                                "typed approval replay has no permission configuration; refusing to resume"
                            );
                            return;
                        };
                        if let Err(error) = restore_permission_replay_authorization(
                            permission_config.as_ref(),
                            &session,
                            &replay_target,
                            replay_owner,
                        ) {
                            tracing::error!(
                                %session_id,
                                tool_call_id = %reexecute_tool_call_id,
                                %error,
                                "typed approval replay authorization recovery failed closed"
                            );
                            return;
                        }
                        let is_mutating = bamboo_tools::orchestrator::classify_tool(&tool_name)
                            == bamboo_tools::orchestrator::ToolMutability::Mutating;

                        if let Some(persistence) = execution_reservation.execution_persistence() {
                            match persistence.load_runtime_session(&session_id).await {
                                Ok(Some(_)) => {}
                                result => {
                                    tracing::warn!(%session_id, ?result, "Root replay lost its execution owner before tool handoff");
                                    return;
                                }
                            }
                        }

                        // Only an admitted replay emits lifecycle start.
                        let mut emitter = bamboo_tools::ToolEmitter::new(
                            &tool_call.id,
                            &tool_name,
                            is_mutating,
                        );
                        emitter.set_auto_approved(true);
                        let _ = mpsc_tx
                            .send(emitter.begin().clone().into_agent_event())
                            .await;
                        let exec_result = bamboo_tools::permission::with_permission_replay_generation(
                            session.id.as_str(),
                            reexecute_tool_call_id.as_str(),
                            reexecute_request_generation.as_deref(),
                            bamboo_agent_core::tools::with_retained_tool_execution(
                                retained_execution,
                                bamboo_agent_core::tools::with_executing_session_caller(
                                executing_caller.map(std::sync::Arc::new),
                                executor.execute_exact_with_context_outcome(
                                    &tool_call,
                                    replay_owner,
                                bamboo_agent_core::tools::ToolExecutionContext {
                                    executing_supervisor,
                                    session_id: Some(session.id.as_str()),
                                    root_session_id: Some(
                                        if session.root_session_id.trim().is_empty() {
                                            session.id.as_str()
                                        } else {
                                            session.root_session_id.as_str()
                                        },
                                    ),
                                    tool_call_id: reexecute_tool_call_id.as_str(),
                                    event_tx: Some(&mpsc_tx),
                                    available_tool_schemas: None,
                                    bypass_permissions: flags.bypass_permissions,
                                    auto_approve_permissions: flags.auto_approve_permissions,
                                    plan_read_only: flags.plan_read_only,
                                    can_async_resume: false,
                                    bash_completion_sink: None,
                                    pre_parsed_args: None,
                                },
                                ),
                                ),
                            ),
                        )
                        .await.map(bamboo_agent_core::tools::ToolOutcome::into_tool_result);

                        match exec_result {
                            Ok(tool_result) => {
                                match repark_permission_replay(
                                    &mut session,
                                    &replay_target,
                                    &tool_result,
                                    replay_owner,
                                ) {
                                    Ok(Some(reparked)) => {
                                        let _ = mpsc_tx
                                            .send(
                                                emitter
                                                    .finish(Some(
                                                        "Awaiting additional permission approval"
                                                            .to_string(),
                                                    ))
                                                    .clone()
                                                    .into_agent_event(),
                                            )
                                            .await;
                                        let _ = mpsc_tx
                                            .send(bamboo_agent_core::AgentEvent::ToolComplete {
                                                tool_call_id: tool_call.id.clone(),
                                                result: tool_result,
                                            })
                                            .await;
                                        let _ = mpsc_tx
                                            .send(bamboo_agent_core::AgentEvent::NeedClarification {
                                                question: reparked.question,
                                                options: (!reparked.options.is_empty())
                                                    .then_some(reparked.options),
                                                tool_call_id: Some(tool_call.id.clone()),
                                                tool_name: Some(tool_name.clone()),
                                                allow_custom: reparked.allow_custom,
                                                source: Some(
                                                    bamboo_agent_core::PendingQuestionSource::PauseTool,
                                                ),
                                            })
                                            .await;
                                        if let Some(persistence) = execution_reservation.execution_persistence() {
                                            if let Err(error) = persistence.save_finalized_runtime_session(&mut session).await {
                                                tracing::warn!(%session_id, %error, "Root replay pause checkpoint rejected");
                                                return;
                                            }
                                        } else { state.save_and_cache_session(&mut session).await; }
                                        if !history_commit_barrier.send_and_wait(&mpsc_tx, session_id.clone()).await {
                                            tracing::warn!(%session_id, "Root replay pause history publication was not confirmed");
                                            return;
                                        }
                                        execution_reservation.finish_root_actor(bamboo_domain::ActorActivationFinish::Succeeded).await;
                                        execution_reservation.abandon().await;
                                        return;
                                    }
                                    Ok(None) => {}
                                    Err(error) => {
                                        tracing::error!(
                                            %session_id,
                                            tool_call_id = %reexecute_tool_call_id,
                                            %error,
                                            "additional permission replay could not be re-parked; refusing to resume"
                                        );
                                        return;
                                    }
                                }
                                let _ = mpsc_tx
                                    .send(
                                        emitter
                                            .finish(Some(
                                                "Re-executed after approval".to_string(),
                                            ))
                                            .clone()
                                            .into_agent_event(),
                                    )
                                    .await;
                                let _ = mpsc_tx
                                    .send(bamboo_agent_core::AgentEvent::ToolComplete {
                                        tool_call_id: tool_call.id.clone(),
                                        result: tool_result.clone(),
                                    })
                                    .await;
                                (tool_result.result, tool_result.success)
                            }
                            Err(error) => {
                                let message =
                                    format!("Tool re-execution after approval failed: {error}");
                                let _ = mpsc_tx
                                    .send(
                                        emitter.error(message.clone()).clone().into_agent_event(),
                                    )
                                    .await;
                                (message, false)
                            }
                        }
                    }
                };

                tracing::info!(
                    "[{}] Resolved approved tool replay '{}' ({}) -> success={}",
                    session_id,
                    tool_name,
                    reexecute_tool_call_id,
                    success
                );
                if !apply_tool_result(&mut session, &replay_target, content, success) {
                    tracing::error!(
                        %session_id,
                        tool_call_id = %reexecute_tool_call_id,
                        "approved tool replay result target changed unexpectedly; refusing to resume"
                    );
                    return;
                }
                record_owned_permission_continuation(&mut session, &execution_reservation);
                if let Some(persistence) = execution_reservation.execution_persistence() {
                    if let Err(error) = persistence.save_runtime_session(&mut session).await {
                        tracing::warn!(%session_id, %error, "Root replay checkpoint rejected before continuation");
                        return;
                    }
                } else if blocked_by_tool_authority {
                    if let Err(error) = state
                        .session_repo
                        .save_replay_resolution(&mut session)
                        .await
                    {
                        tracing::error!(%session_id, %error, "blocked approval replay result failed to persist; refusing to resume");
                        return;
                    }
                } else {
                    state.save_and_cache_session(&mut session).await;
                }
            } else {
                tracing::error!(
                    %session_id,
                    tool_call_id = %reexecute_tool_call_id,
                    request_generation = ?reexecute_request_generation,
                    "permission replay target missing or generation-mismatched; markers retained and resume refused"
                );
                return;
            }

            consume_pending_clarification_resume(&mut session);
            SpawnAgentExecution {
                state: state.clone(),
                session_id,
                session,
                execution_reservation,
                is_child_session,
                provider_name: resolved_provider_name,
                provider_override: Some(provider_override),
                provider_override_managed_registry,
                legacy_vision_provider_source,
                model_roster,
                reasoning_effort,
                reasoning_effort_source,
                disabled_tools: config.disabled_tools,
                disabled_skill_ids: config.disabled_skill_ids,
                mpsc_tx,
                history_commit_barrier,
                image_fallback,
                gold_config,
                app_data_dir: Some(state.app_data_dir.clone()),
                // Resume has no per-request override channel; the
                // config-level default (issue #221) still applies.
                run_budget: None,
            }
            .spawn_with_native_inputs(None, execution_binding);
        });
    }
}

/// The next owned checkpoint publishes a remembered choice's continuation.
fn record_owned_permission_continuation(
    session: &mut bamboo_domain::Session,
    reservation: &bamboo_engine::execution::SessionExecutionReservation,
) {
    if reservation.root_actor_writer().is_none() {
        return;
    }
    if let Some(response) = bamboo_domain::pending_permission_continuation(session) {
        response.record_continuation_claim(session);
    }
}

async fn claim_once_response_handoff(
    state: &AppState,
    session: &mut bamboo_domain::Session,
    reservation: bamboo_engine::execution::SessionExecutionReservation,
    approval: Option<&bamboo_domain::SupervisorApprovalCommit>,
    ack: Option<oneshot::Sender<std::io::Result<()>>>,
) -> Option<bamboo_engine::execution::SessionExecutionReservation> {
    let has_handoff = session
        .metadata
        .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY);
    let Some(ack) = ack else {
        if has_handoff {
            reservation.abandon().await;
            return None;
        }
        return Some(reservation);
    };
    // Settings updates take this lock before the canonical Session guards.
    // Recheck the delegated control policy in the storage validator while
    // both are retained through Main publication.
    let permission = if approval.is_some() {
        Some(state.permission_io_lock.lock().await)
    } else {
        None
    };
    let owner = reservation.root_actor_writer();
    let result = state
        .storage
        .claim_once_response_handoff(session, owner.as_ref(), approval)
        .await;
    drop(permission);
    if let Err(error) = result {
        tracing::warn!(session_id = %session.id, %error, "Once response handoff checkpoint failed");
        reservation.abandon().await;
        let _ = ack.send(Err(error));
        return None;
    }
    if let Some(occurrence) = session
        .metadata
        .remove(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY)
        .and_then(|raw| serde_json::from_str::<bamboo_domain::ResponseOccurrence>(&raw).ok())
    {
        occurrence.record_continuation_claim(session);
    }
    let _ = ack.send(Ok(()));
    Some(reservation)
}

/// Find the concrete approved invocation, newest-first and generation-bound.
fn find_pending_tool_call(
    session: &bamboo_agent_core::Session,
    tool_call_id: &str,
    request_generation: Option<&str>,
) -> Option<PermissionReplayTarget> {
    find_permission_replay_target(session, tool_call_id, request_generation)
}

/// Overwrite only the exact generation-bound tool-result message.
fn apply_tool_result(
    session: &mut bamboo_agent_core::Session,
    target: &PermissionReplayTarget,
    content: String,
    success: bool,
) -> bool {
    apply_permission_replay_result(session, target, content, success)
}

#[cfg(test)]
mod replay_target_tests {
    use bamboo_agent_core::tools::{FunctionCall, ToolCall};
    use bamboo_agent_core::{Message, Session};

    use super::{apply_tool_result, find_pending_tool_call};

    fn append_permission_round(
        session: &mut Session,
        call_id: &str,
        generation: &str,
        arguments: &str,
        result_id: &str,
    ) {
        session.add_message(Message::assistant(
            "",
            Some(vec![ToolCall {
                id: call_id.to_string(),
                tool_type: "function".to_string(),
                function: FunctionCall {
                    name: "Write".to_string(),
                    arguments: arguments.to_string(),
                },
            }]),
        ));
        let mut result = Message::tool_result(
            call_id,
            serde_json::json!({
                "status": "awaiting_permission_approval",
                "permission_request": { "request_generation": generation }
            })
            .to_string(),
        );
        result.id = result_id.to_string();
        session.add_message(result);
    }

    #[test]
    fn app_state_replay_targets_current_generation_when_provider_reuses_id() {
        let mut session = Session::new("session", "model");
        append_permission_round(
            &mut session,
            "reused",
            "generation-old",
            r#"{"content":"old"}"#,
            "result-old",
        );
        append_permission_round(
            &mut session,
            "reused",
            "generation-current",
            r#"{"content":"current"}"#,
            "result-current",
        );

        let target = find_pending_tool_call(&session, "reused", Some("generation-current"))
            .expect("current generation target");
        assert_eq!(
            target.tool_call().function.arguments,
            r#"{"content":"current"}"#
        );
        assert!(apply_tool_result(
            &mut session,
            &target,
            "executed current".to_string(),
            true,
        ));
        assert!(session.messages[1].content.contains("generation-old"));
        assert_eq!(session.messages[3].content, "executed current");
    }
}
