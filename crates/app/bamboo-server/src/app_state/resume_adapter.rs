//! Resume execution port adapter.
//!
//! Bridges the application-layer `ResumeExecutionPort` trait to server
//! infrastructure (storage, runner lifecycle, agent spawning).
//!
//! `AppStateResumeRef` is a newtype wrapper around `Data<AppState>` to satisfy
//! Rust's orphan rules (can't impl a foreign trait on a foreign type).

pub(crate) mod replay;

use async_trait::async_trait;
use bamboo_agent_core::AgentEvent;
use bamboo_domain::io_error::not_found;
use bamboo_engine::execution::{reserve_session_execution, SessionExecutionReserveOutcome};
use bamboo_engine::model_areas::resolve_global_area_models;
use bamboo_engine::model_config_helper::{
    resolve_gold_config, resolve_provider_routing_key, resolve_provider_type,
    GOLD_CONFIG_METADATA_KEY,
};
#[cfg(test)]
use bamboo_engine::session_app::approval_replay::{
    apply_permission_replay_result as apply_tool_result,
    find_permission_replay_target as find_pending_tool_call,
};
use bamboo_engine::session_app::execute::consume_pending_clarification_resume;
use bamboo_engine::session_app::provider_model::{persist_model_ref, session_effective_model_ref};
#[cfg(test)]
use bamboo_engine::session_app::respond::PERMISSION_REEXECUTE_METADATA_KEY;
use bamboo_engine::session_app::resume::{ResumeExecutionPort, ResumeSpawnRequest};
use replay::{Origin, PendingReplay, Successor};
use tokio::sync::{broadcast, oneshot};

use super::session_events::get_or_create_event_sender;
use super::AppState;
use crate::handlers::agent::execute::runtime::spawn_event_forwarder_with_root_actor;
use crate::handlers::agent::execute::runtime::{spawn_agent_execution, SpawnAgentExecution};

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
            .ok_or_else(|| not_found("response session missing"))?;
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
            mut config,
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
        let is_child_session = session.kind == bamboo_agent_core::SessionKind::Child;
        let reasoning_effort = session.reasoning_effort;
        let reasoning_effort_source = session
            .metadata
            .get("reasoning_effort_source")
            .cloned()
            .unwrap_or_default();

        let image_fallback = config.image_fallback.take();
        let gold_config = resolve_gold_config(
            &config_snapshot,
            session.raw_metadata(GOLD_CONFIG_METADATA_KEY),
        )
        .or(config.gold_config.take());

        let (mpsc_tx, mpsc_rx) = tokio::sync::mpsc::channel::<bamboo_agent_core::AgentEvent>(100);

        let state = self.0.clone();
        let history_commit_barrier = spawn_event_forwarder_with_root_actor(
            state.clone(),
            session_id.clone(),
            execution_reservation.run_id().to_string(),
            mpsc_rx,
            event_sender,
            gold_config.clone(),
            execution_reservation.root_actor_writer(),
        );
        let model_roster = bamboo_engine::ModelRoster {
            model: Some(model),
            provider_name: Some(resolved_provider_name.clone()),
            provider_type: resolved_provider_type,
            fast: bamboo_engine::RoleModel::from_area(config.fast_model.take(), None, areas.fast),
            background: bamboo_engine::RoleModel::from_area(
                config.background_model.take(),
                config.background_model_provider.take(),
                areas.background,
            ),
            summarization: bamboo_engine::RoleModel::from_area(
                config.summarization_model.take(),
                config.summarization_model_provider.take(),
                areas.summarization,
            ),
        };

        // If the user just approved a permission prompt, the gated tool call was
        // intercepted before it ran — its result is only a placeholder. Typed
        // replay restores authorization from the committed receipt. Re-execute
        // the tool, write back its output, then start the loop. This happens off
        // the /respond path and streams via the same mpsc → forwarder,
        // so the re-run shows up live and the model sees genuine output instead of
        // inferring it. The common (non-permission) resume path is unchanged.
        let next = Successor {
            session_id,
            session,
            execution_reservation,
            config,
            mpsc_tx,
            history_commit_barrier,
        };
        let start = move |state: &actix_web::web::Data<AppState>, next: Successor| {
            let Successor {
                session_id,
                mut session,
                execution_reservation,
                config,
                mpsc_tx,
                history_commit_barrier,
            } = next;
            // Only clear the in-memory startup marker at synchronous handoff.
            // The runner’s first checkpoint makes its takeover durable.
            consume_pending_clarification_resume(&mut session);
            spawn_agent_execution(SpawnAgentExecution {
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
                inputs: None,
                native_binding: execution_binding,
                upstream_retry: Default::default(),
                live_bootstrap_resume: false,
                image_fallback_from_config: false,
                reconsider_title_after_reply: true,
                // Resume has no per-request override channel; the
                // config-level default (issue #221) still applies.
                run_budget: None,
            });
        };
        let (next, call_id, generation) = match next.prepare(false).await {
            None => return,
            Some(PendingReplay::Approved {
                next,
                call_id,
                generation,
            }) => (next, call_id, generation),
            Some(PendingReplay::Ordinary(mut next)) => {
                // A plain server resume claims the saved response immediately before
                // handing the in-memory snapshot to its runner.
                let Some(reservation) = claim_once_response_handoff(
                    &state,
                    &mut next.session,
                    next.execution_reservation,
                    approval.as_deref(),
                    claim_ack,
                )
                .await
                else {
                    return;
                };
                next.execution_reservation = reservation;
                record_owned_permission_continuation(
                    &mut next.session,
                    &next.execution_reservation,
                );
                start(&state, next);
                return;
            }
        };
        let router = state.session_activation_router.clone();
        let root = next.session_id.clone();
        let cancel = next.execution_reservation.cancel_token().clone();
        let replay = async move {
            let origin = Origin::Server {
                state: &state,
                approval: approval.as_deref(),
                claim_ack,
            };
            if let Some(next) = next.replay(origin, call_id, generation).await {
                start(&state, next);
            }
        };
        tokio::spawn(router.scope_headless_approval(&root, &cancel, replay));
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

#[cfg(test)]
mod replay_target_tests {
    use bamboo_agent_core::tools::ToolCall;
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
            Some(vec![ToolCall::function(
                call_id.to_string(),
                "Write",
                arguments.to_string(),
            )]),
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
