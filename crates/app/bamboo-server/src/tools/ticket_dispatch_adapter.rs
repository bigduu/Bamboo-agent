//! Deterministic Host adapter. All launches use the existing Child scheduler;
//! no model, worker wait, or second placement policy runs in this adapter.
use std::sync::Arc;

use bamboo_engine::session_app::child_session::{
    create_ticket_child_action, named_profile::named_profile_tool_names, CreateChildInput,
};
use bamboo_engine::ticket_runtime::{self, DispatchObservation, TICKET_DISPATCH_KEY};
use bamboo_engine::ticket_worker_plan::tickets::{
    Authority, DispatchSpec, Error, Principal, Result, TicketService,
};

use super::ChildSessionAdapter;

/// Host configuration, never deserialized from a tool/client request. Dispatch
/// is disabled by default; a configured local worker route is still required.
#[derive(Clone, Debug, Default)]
pub struct TicketDispatchPolicy {
    pub enabled: bool,
    pub worker_role: String,
    pub workspace: String,
    pub max_rounds: Option<u32>,
    pub reasoning_effort: Option<bamboo_domain::ReasoningEffort>,
    pub highest_reasoning: bool,
    pub admission_fence: Option<bamboo_orchestration::ReadyAdmissionFence>,
}

impl ChildSessionAdapter {
    pub(crate) fn supports_native_ticket_budget(&self) -> bool {
        self.scheduler
            .acquire()
            .is_some_and(|scheduler| scheduler.supports_native_ticket_budget())
    }

    pub async fn query_ticket_dispatch(
        &self,
        service: &TicketService,
        key: &str,
        spec: &DispatchSpec,
    ) -> Result<DispatchObservation> {
        ticket_runtime::query_dispatch(self.storage.as_ref(), service, key, spec).await
    }

    /// Same key/spec returns the canonical Child/Run rather than constructing
    /// another attempt. An uncertain old activation is never enqueued again.
    pub async fn ensure_ticket_dispatch(
        &self,
        service: Arc<TicketService>,
        key: &str,
        spec: &DispatchSpec,
        policy: &TicketDispatchPolicy,
        preflight: futures::future::BoxFuture<'_, std::result::Result<(), String>>,
    ) -> Result<DispatchObservation> {
        let mut dispatch = ticket_runtime::dispatch_binding(&service, key, spec)?;
        if policy.max_rounds == Some(0) {
            return Err(Error::InvalidTransition("zero Host round ceiling".into()));
        }
        if policy.max_rounds.is_some() && !self.supports_native_ticket_budget() {
            return Err(Error::ScopeDenied(
                "Ready Work requires the assembled native Tokio backend".into(),
            ));
        }
        dispatch.max_rounds = policy.max_rounds;
        let (binding, parent) = ticket_runtime::verified_scope_binding_for_service(
            self.storage.as_ref(),
            &service,
            &dispatch.binding.supervisor_session_id,
        )
        .await?;
        if binding != dispatch.binding {
            return Err(Error::ScopeDenied("Supervisor binding changed".into()));
        }
        if !policy.enabled {
            return Err(Error::AuthorityUnavailable(
                "Ticket dispatch feature is disabled".into(),
            ));
        }
        if policy.worker_role.is_empty() || policy.workspace.is_empty() {
            return Err(Error::InvalidTransition(
                "Ticket dispatch requires a configured local worker and workspace".into(),
            ));
        }
        let scheduler = self
            .scheduler
            .acquire()
            .ok_or_else(|| Error::AuthorityUnavailable("Child scheduler is unavailable".into()))?;
        scheduler.set_ticket_service(Some(service.clone()));
        let child_id = ticket_runtime::ticket_child_id(key);
        let guard = scheduler.lock_child_launch(&child_id).await;
        if let (Some(cap), Some(child)) = (
            policy.max_rounds,
            self.storage.load_runtime_control_plane(&child_id).await?,
        ) {
            let canonical = ticket_runtime::read_dispatch(&child)?
                .ok_or_else(|| Error::ScopeDenied("canonical dispatch ceiling missing".into()))?;
            if canonical.max_rounds.is_none_or(|old| old == 0 || old > cap) {
                return Err(Error::ScopeDenied(
                    "pending dispatch does not retain the Host round ceiling".into(),
                ));
            }
        }
        match self.query_ticket_dispatch(&service, key, spec).await? {
            DispatchObservation::Missing => {
                dispatch.highest_reasoning = policy.highest_reasoning;
                ticket_runtime::require_dispatch_permission(&service, &dispatch)?;
                if let Some(workspace) = &spec.workspace {
                    bamboo_engine::ticket_worker_plan::files::verify_workspace(workspace.clone())
                        .await?;
                } else if spec
                    .contract
                    .allowed_tools
                    .iter()
                    .any(|tool| matches!(tool.as_str(), "Read" | "Write"))
                {
                    return Err(Error::ScopeDenied(
                        "Ticket file tools require an explicit isolated Git worktree".into(),
                    ));
                }
                let mut metadata = self.resolve_runtime_metadata(&policy.worker_role).await;
                metadata.insert(
                    TICKET_DISPATCH_KEY.into(),
                    serde_json::to_string(&dispatch)?,
                );
                // Use the same saved role selection as ordinary SubAgent/Plan.
                // The engine resolver owns fallback policy; this Host only
                // passes the full selection to the canonical Work creator.
                let model_ref = self.resolve_subagent_model(&policy.worker_role).await;
                if let Some(fence) = &policy.admission_fence {
                    fence.check()?;
                }
                create_ticket_child_action(
                    self,
                    CreateChildInput {
                        parent_session: parent.clone(),
                        child_id: child_id.clone(),
                        title: spec.contract.title.clone(),
                        responsibility: spec.contract.objective.clone(),
                        assignment_prompt: String::new(),
                        subagent_type: policy.worker_role.clone(),
                        workspace: spec
                            .workspace
                            .as_ref()
                            .map_or_else(|| policy.workspace.clone(), |w| w.worktree.clone()),
                        workspace_source: bamboo_engine::project_context::WorkspaceSource::Explicit,
                        model_override: model_ref.as_ref().map(|model| model.model.clone()),
                        model_ref_override: model_ref,
                        runtime_metadata: metadata,
                        read_only: false,
                        auto_run: false,
                        reasoning_effort: policy.reasoning_effort,
                        lifecycle: None,
                        resident_name: None,
                        resident_context: None,
                        disabled_tools: None,
                        context_fork: None,
                    },
                    &service,
                    &Authority::from_verified_host(binding, Principal::Runtime),
                    &spec.assignment_id,
                )
                .await
                .map_err(|e| Error::InvalidTransition(e.to_string()))?;
            }
            DispatchObservation::Pending { .. } => {
                ticket_runtime::require_dispatch_permission(&service, &dispatch)?;
            }
            completed => return Ok(completed),
        }
        let child = self
            .storage
            .load_session(&child_id)
            .await?
            .ok_or_else(|| Error::AuthorityUnavailable("prepared Child missing".into()))?;
        if scheduler.supports_native_child_startup(&child) {
            // Check the frozen profile before reserving or enqueueing a native
            // Run. The executor still applies the live ceiling at startup.
            let profile_tools = named_profile_tool_names(&child).map_err(|_| {
                Error::ScopeDenied("Invalid frozen named worker profile for native Work.".into())
            })?;
            if let Some(tools) = profile_tools {
                let intersection = tools
                    .iter()
                    .map(String::as_str)
                    .filter(|tool| spec.contract.allowed_tools.contains(*tool));
                bamboo_tickets::validate_native_tool_ceiling(intersection).map_err(|_| {
                    Error::ScopeDenied(
                        "Native Work requires Task. Configure the Work worker without this incompatible named worker profile."
                            .into(),
                    )
                })?;
            }
        }
        // The scheduler obtains this same guard for its exact-generation
        // reservation. Release before enqueue and retain the durable generation.
        drop(guard);
        if let Some(fence) = &policy.admission_fence {
            fence.check()?;
        }
        let live_fence = policy.admission_fence.clone();
        let admission_service = service.clone();
        let admission_dispatch = dispatch.clone();
        let admission_check = move || {
            if let Some(fence) = &live_fence {
                fence.check().map_err(|error| error.to_string())?;
            }
            // Bounded canonical in-memory facts only; no Host I/O or await is
            // allowed inside this final check and the queue send.
            ticket_runtime::require_dispatch_permission(&admission_service, &admission_dispatch)
                .map_err(|error| error.to_string())
        };
        self.admit_child_run_revalidated(&parent, &child, None, Some(&admission_check), preflight)
            .await
            .map_err(|e| Error::AuthorityUnavailable(e.to_string()))?;
        self.query_ticket_dispatch(&service, key, spec).await
    }
}
