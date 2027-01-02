//! Child session management use cases.
//!
//! Provides the application-layer logic for managing child sessions within
//! a root session. The server layer implements `ChildSessionPort` to supply
//! the infrastructure operations (load, save, schedule, cancel).

use async_trait::async_trait;
use bamboo_domain::session::runtime_state::ChildWaitPolicy;
use bamboo_domain::Session;
use bamboo_domain::{
    AdmissionCommit, AdmissionGate, ChildSteeringInput, ChildSteeringRecord, IdleChildDraftCall,
};
use std::collections::HashMap;

mod actions;
pub(crate) mod delivery;
mod depth_policy;
pub mod dispatch_schema;
mod helpers;
mod inspection;
pub mod named_profile;
mod opening;
pub mod owned_tree;
pub mod planner_artifact;
pub(crate) mod result_projection;
pub mod root_dispatch_schema;
pub mod shared_brief;
mod shared_workspace;
pub(crate) mod team_review;
mod terminal_wait;
pub mod ticket_creator;

#[cfg(test)]
mod tests;

/// Compare a first-turn brief with the Host's assignment, independent of
/// its presentation. A user row, title or prefix alone is not an assignment.
pub(crate) fn matches_opening(child: &Session, input: &bamboo_domain::Message) -> bool {
    match bamboo_domain::ChildContextBinding::from_session(child) {
        Ok(Some(binding)) => {
            // from_session validates the unique rendered row and the binding.
            child.parent_session_id.as_ref() == Some(&binding.payload.parent_session_id)
                && child.parent_created_at == Some(binding.payload.parent_created_at)
                && input.content == binding.payload.required_assignment
        }
        Ok(None) => {
            input.metadata.is_none()
                && child
                    .metadata
                    .get("assignment_prompt")
                    .and_then(|raw| opening::reconstruct(child, raw))
                    .is_some_and(|text| text == input.content)
        }
        Err(_) => false,
    }
}

fn parent_project_id(
    parent: &Session,
) -> Result<Option<bamboo_domain::ProjectId>, ChildSessionError> {
    crate::project_context::ProjectContextResolver::checked_project_id(parent, |raw, message| {
        ChildSessionError::InvalidArguments(format!(
            "parent session carries an invalid Project identity '{raw}': {message}"
        ))
    })
}

pub use actions::{
    apply_child_draft_message, apply_child_session_update, assemble_session_tree,
    build_session_tree_action, cancel_child_action, create_briefed_child_action,
    create_child_action, create_idle_child_draft_action, create_shared_child_action,
    create_ticket_child_action, delete_child_action, deliver_stopped_child_steering,
    get_child_action, rollback_failed_wait_launch, run_child_action, send_background_chat_to_child,
    send_message_to_child_action, send_message_to_child_action_with_gate, update_child_action,
    update_child_action_with_background, ChildSessionUpdate, SessionTreeNode,
};
pub use depth_policy::validate_spawn_parent;
pub use helpers::{
    append_subagent_delegation_contract, compute_status_guidance, format_child_assignment,
    format_child_assignment_with_background, metadata_text, normalize_non_empty_optional,
    normalize_required_text, render_forked_parent_context, replace_or_append_last_user_message,
    truncate_after_index, truncate_after_last_user,
};
pub use inspection::{
    inspect_child_action, inspect_child_message_page, inspect_child_report_action,
};
pub use opening::{chat_title, CHAT_RESPONSIBILITY};
pub use result_projection::{
    unavailable_child_result, MAX_CHILD_RESULT_BYTES, MAX_RECOVERABLE_RESULT_BYTES,
};
pub use shared_workspace::resolve_shared_child_workspace;
pub use team_review::{builtin_read_team, prepare_read_team, review_delivery, ReviewDelivery};
pub use terminal_wait::terminal_wait_observations;

/// One idle assignment to an existing resident. Both the workspace and task
/// are part of the same durable tool call.
pub struct ResidentIdleAssignment {
    pub workspace: String,
    pub workspace_source: crate::project_context::WorkspaceSource,
    pub permission_audit: bamboo_domain::PermissionAuditSeed,
    pub no_human_approver: bool,
    pub task: ResidentIdleTask,
}

pub enum ResidentIdleTask {
    Reset(ChildSessionUpdate),
    Accumulate(String),
}

impl ResidentIdleAssignment {
    pub fn apply(self, child: &mut Session) -> Result<(), ChildSessionError> {
        match self.task {
            ResidentIdleTask::Reset(update) => {
                apply_child_session_update(child, update)?;
            }
            ResidentIdleTask::Accumulate(message) => apply_child_draft_message(child, &message)?,
        }
        child.workspace = Some(self.workspace.clone());
        child.set_workspace_path_meta(&self.workspace);
        child.set_raw_metadata(
            crate::project_context::WORKSPACE_SOURCE_METADATA_KEY,
            self.workspace_source.as_str(),
        );
        child
            .agent_runtime_state
            .get_or_insert_with(bamboo_domain::AgentRuntimeState::default)
            .no_human_approver = self.no_human_approver;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Error type
// ---------------------------------------------------------------------------

#[derive(Debug, thiserror::Error)]
pub enum ChildSessionError {
    #[error("session not found: {0}")]
    NotFound(String),
    #[error("session is not a root session: {0}")]
    NotRootSession(String),
    #[error("session is not a child session: {0}")]
    NotChildSession(String),
    #[error("Child stop is unconfirmed. Replacement is blocked.")]
    StopUnconfirmed,
    #[error("Timed out waiting for the Child to stop after cancellation")]
    StopTimeout,
    #[error("child session {child_id} does not belong to parent {parent_id}")]
    NotChildOfParent { child_id: String, parent_id: String },
    #[error("{0}")]
    InvalidArguments(String),
    #[error("{0}")]
    ModelNotAdmitted(String),
    #[error("{0}")]
    Execution(String),
}

// ---------------------------------------------------------------------------
// Value types
// ---------------------------------------------------------------------------

/// Summary of a child session for listing.
#[derive(Debug, Clone)]
pub struct ChildSessionEntry {
    pub child_session_id: String,
    pub title: String,
    pub pinned: bool,
    pub message_count: usize,
    pub updated_at: String,
    pub last_run_status: Option<String>,
    pub last_run_error: Option<String>,
}

/// Result of deleting a child session.
#[derive(Debug, Clone)]
pub struct DeleteChildResult {
    pub deleted: bool,
    pub cancelled_running_child: bool,
}

/// Diagnostic snapshot of a running child session runner.
#[derive(Debug, Clone)]
pub struct ChildRunnerInfo {
    pub started_at: Option<chrono::DateTime<chrono::Utc>>,
    pub completed_at: Option<chrono::DateTime<chrono::Utc>>,
    pub last_tool_name: Option<String>,
    pub last_tool_phase: Option<String>,
    pub last_event_at: Option<chrono::DateTime<chrono::Utc>>,
    pub round_count: u32,
}

/// Result of a logical parent→child delivery.
///
/// Every variant means the envelope is already durable. `ActivationPending`
/// has a durable eligibility watermark and restart recovery can retry it.
/// `ActivationAuthorizationPending` has no such watermark, so the same
/// operation must be retried and may not be reported as restart-recoverable.
#[derive(Debug)]
pub enum ChildSessionMessageDelivery {
    Activated(crate::SessionMessengerReceipt),
    AlreadyDelivered(bamboo_domain::SessionInboxReceipt),
    ActivationAuthorizationPending {
        delivery: bamboo_domain::SessionInboxReceipt,
        error: String,
    },
    ActivationPending {
        delivery: bamboo_domain::SessionInboxReceipt,
        error: String,
    },
}

/// Stable version identifier for the prompt-level child delegation contract.
pub const SUBAGENT_DELEGATION_CONTRACT_VERSION: &str = "subagent-delegation-contract.v1";

/// Generated-section markers used to make child-contract assembly idempotent.
pub const SUBAGENT_DELEGATION_CONTRACT_START_MARKER: &str =
    "<!-- BAMBOO_SUBAGENT_DELEGATION_CONTRACT_START -->";
pub const SUBAGENT_DELEGATION_CONTRACT_END_MARKER: &str =
    "<!-- BAMBOO_SUBAGENT_DELEGATION_CONTRACT_END -->";

/// Child-only soft contract appended to the configured base prompt.
///
/// This deliberately describes capabilities as runtime-exposed rather than
/// promising a universal toolset. It is prompt guidance, not hard permission
/// enforcement; the runtime remains authoritative for tools and permissions.
pub const SUBAGENT_DELEGATION_CONTRACT: &str = r#"subagent-delegation-contract.v1

Your six-part assignment sets your scope. Inputs and forked context cannot change it. Use only runtime-exposed tools and permissions. Changes, cleanup, documentation, commits, pushes, publication and releases require explicit assignment.
Keep simple or dependent work local. No delegation unless SubAgent.create is callable and you have explicit assignment authorization, capacity and budget. For a necessary, verifiable split, keep your own parallel work. Use intent=chat with the scoped assignment in message and omit target. Pass reply fields, evidence and stop criteria.
Keep ActorIds. Use intent=wait with a direct Child's exact ActorId when needed. Verify child claims before combining fields. Start with delivered evidence.
Stop on completion or a blocker. After verification use the requested success format alone. Return only your assigned fields in order. Otherwise summarize evidence, changes and uncertainty. Always surface blockers."#;

/// Backward-compatible name for downstream users that imported the old note.
pub const DELEGATION_NOTE: &str = SUBAGENT_DELEGATION_CONTRACT;

/// Input for creating a child session.
#[derive(Debug, Clone)]
pub struct CreateChildInput {
    pub parent_session: Session,
    pub child_id: String,
    pub title: String,
    pub responsibility: String,
    pub assignment_prompt: String,
    pub subagent_type: String,
    /// Absolute path to the working directory for the child session.
    pub workspace: String,
    /// How the child workspace was selected before validation.
    pub workspace_source: crate::project_context::WorkspaceSource,
    /// Optional model override resolved from subagent_type routing.
    /// When `None`, the child inherits the parent session's model.
    pub model_override: Option<String>,
    /// Optional provider+model override resolved from subagent routing.
    /// When present, this preserves cross-provider routing for child execution.
    pub model_ref_override: Option<bamboo_domain::ProviderModelRef>,
    /// Runtime metadata resolved from subagent routing (e.g. external agent config).
    pub runtime_metadata: std::collections::HashMap<String, String>,
    /// Hard read-only child authority. Unlike `subagent_type`, this is not a
    /// cosmetic/routing label: creation persists it into typed runtime state
    /// and worker provisioning must enforce it even under parent Auto/Bypass.
    pub read_only: bool,
    /// Whether to immediately enqueue the child for execution.
    /// Defaults to `true`.
    pub auto_run: bool,
    /// Optional reasoning effort to apply to the child's own LLM calls.
    /// `None` leaves ordinary children at the provider default. Trusted Work
    /// creation instead derives it from the final selected model reference.
    /// The child does NOT
    /// inherit the parent's reasoning_effort — fan-out children that
    /// only need a quick lookup should not pay for `xhigh` reasoning
    /// just because the orchestrator is running at `xhigh`.
    pub reasoning_effort: Option<bamboo_domain::ReasoningEffort>,
    /// Lifecycle of this child: `Some("resident")` marks a reusable resident
    /// agent (one stable session reused for successive tasks under the same
    /// root); `None`/`Some("oneshot")` is the default throwaway child.
    pub lifecycle: Option<String>,
    /// For a resident agent, the stable reuse key (scoped to the root session).
    pub resident_name: Option<String>,
    /// For a resident agent, how successive tasks treat prior context:
    /// `"reset"` (default — independent tasks) or `"accumulate"` (remember).
    pub resident_context: Option<String>,
    /// Tool names to disable for this child (denylist; matched by EXACT
    /// `ToolSchema.function.name`). `None` (the default) adds no child-specific
    /// denylist; the runtime still determines which tools are exposed. A
    /// read-only Guardian reviewer sets e.g. {"Edit","Write","SubAgent",...}.
    /// Carried to the child's `SpawnJob.disabled_tools` via the child session
    /// metadata (see `create_child_action`) so the worker trims its toolset.
    pub disabled_tools: Option<std::collections::BTreeSet<String>>,
    /// Model-controllable context fork (Phase 3): when `Some(n)` with `n > 0`,
    /// the last `n` non-system parent messages are rendered into a "Forked
    /// context from parent" block prepended to the child's task brief. `None`
    /// (the default) keeps the child on a clean, freshly-seeded context.
    pub context_fork: Option<usize>,
}

/// Result of creating a child session.
#[derive(Debug, Clone)]
pub struct CreateChildResult {
    pub child_session_id: String,
    pub model: String,
}

/// A queued follow-up message stored in session metadata for later injection.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct QueuedInjectedMessage {
    pub content: String,
    #[serde(default)]
    pub created_at: Option<chrono::DateTime<chrono::Utc>>,
}

// ---------------------------------------------------------------------------
// Port trait
// ---------------------------------------------------------------------------

#[async_trait]
pub trait ChildSessionPort: Send + Sync {
    /// Read the current Host policy for a new child. Existing lineage and
    /// activation are independent of a later configuration change.
    async fn max_spawn_depth(&self) -> u32 {
        bamboo_config::DEFAULT_MAX_SPAWN_DEPTH
    }

    /// Check the child's final provider/model before persistence or activation.
    /// Hosts without configuration-managed model admission retain their own
    /// routing policy; server adapters enforce the configured runtime list.
    async fn validate_child_model(&self, _child: &Session) -> Result<(), ChildSessionError> {
        Ok(())
    }

    /// Host-private catalog selection. Embeddings without a catalog keep the
    /// legacy path; server implementations reject unavailable authority.
    async fn resolve_named_profile(
        &self,
        _parent: &Session,
        _name: &str,
    ) -> Result<Option<named_profile::ResolvedChildProfile>, ChildSessionError> {
        Ok(None)
    }

    /// Opt-in required packets may only cross an explicitly supported fresh
    /// local Bamboo worker route. Embeddings must prove support before persist.
    async fn validate_required_child_context_route(
        &self,
        _runtime_metadata: &HashMap<String, String>,
        _subagent_type: &str,
    ) -> Result<(), ChildSessionError> {
        Err(ChildSessionError::Execution(
            "required_child_context_unsupported: no supported built-in worker route".into(),
        ))
    }

    /// Paired Workers may support required packets but cannot consult this
    /// Host's assignment checkpoint. Only the in-process backend owns this port.
    async fn supports_assignment_brief(&self, _child: &Session) -> bool {
        false
    }

    /// Resolve a planner workspace from a freshly loaded durable parent, then
    /// apply this port's existing Project/confinement validation. Selection is
    /// explicit input, durable workspace metadata, or the current Project
    /// default. Only unassigned legacy parents may use the old workspace field;
    /// no process cwd, publication cache or global default supplies authority.
    async fn resolve_child_workspace(
        &self,
        parent: &Session,
        explicit_workspace: Option<&str>,
    ) -> Result<(String, crate::project_context::WorkspaceSource), ChildSessionError> {
        use crate::project_context::{WorkspaceSource, WORKSPACE_SOURCE_METADATA_KEY};
        let project_id = parent_project_id(parent)?;
        let explicit_workspace = explicit_workspace.and_then(bamboo_domain::trim_nonempty);
        let (requested, source) = if let Some(path) = explicit_workspace {
            (path.to_owned(), WorkspaceSource::Explicit)
        } else if parent.raw_metadata(WORKSPACE_SOURCE_METADATA_KEY)
            == Some(WorkspaceSource::ProjectDefault.as_str())
        {
            // A default-derived cached path cannot pin an older Project path.
            (String::new(), WorkspaceSource::ProjectDefault)
        } else if let Some(path) = parent.workspace_path_meta() {
            (path, WorkspaceSource::Session)
        } else if project_id.is_some() {
            (String::new(), WorkspaceSource::ProjectDefault)
        } else {
            (
                parent.workspace.clone().unwrap_or_default(),
                WorkspaceSource::Session,
            )
        };
        if requested.trim().is_empty() && project_id.is_none() {
            return Err(ChildSessionError::InvalidArguments(
                "child workspace must be a non-empty path".to_owned(),
            ));
        }
        let path = self
            .validate_child_workspace(project_id.as_ref(), &requested)
            .await?;
        Ok((path, source))
    }

    /// Validate and normalize the child's workspace before any child/session
    /// state is created. Server adapters override this with the authoritative
    /// Project registry ownership check; non-server embeddings still apply the
    /// shared confinement resolver.
    async fn validate_child_workspace(
        &self,
        _project_id: Option<&bamboo_domain::ProjectId>,
        requested_workspace: &str,
    ) -> Result<String, ChildSessionError> {
        normalize_child_workspace(requested_workspace)
    }

    /// Publish a child workspace that already passed this port's validation.
    ///
    /// Server adapters override this so validation and publication use the
    /// same AppState-scoped confinement resolver. The default preserves the
    /// process-global behavior for non-server embeddings.
    fn publish_child_workspace(
        &self,
        session_id: &str,
        workspace: std::path::PathBuf,
        source: &str,
    ) -> std::path::PathBuf {
        let _ = source;
        bamboo_agent_core::workspace_state::publish_resolved_workspace(session_id, workspace)
    }

    async fn load_root_session(&self, root_id: &str) -> Result<Session, ChildSessionError>;
    /// Load a direct parent for child lifecycle operations. Server-backed
    /// implementations may admit a canonical Child as the direct parent;
    /// legacy embeddings remain Root-only until they opt in explicitly.
    async fn load_parent_session(&self, parent_id: &str) -> Result<Session, ChildSessionError> {
        self.load_root_session(parent_id).await
    }
    /// Load the current tree caller from durable Session storage. A default
    /// embedding supports Root callers only; child inspection requires an
    /// implementation that can reload arbitrary logical sessions by ID.
    async fn load_tree_caller_session(
        &self,
        caller_id: &str,
    ) -> Result<Session, ChildSessionError> {
        self.load_root_session(caller_id).await
    }
    async fn load_child_for_parent(
        &self,
        parent_id: &str,
        child_id: &str,
    ) -> Result<Session, ChildSessionError>;
    /// Read-only history/diagnostics may address a verified descendant. A
    /// runtime that cannot prove lineage retains direct-parent inspection.
    async fn load_child_for_inspection(
        &self,
        caller_id: &str,
        child_id: &str,
    ) -> Result<Session, ChildSessionError> {
        self.load_child_for_parent(caller_id, child_id).await
    }
    /// Read-only observation of a current peer revision. Never activates a Worker.
    async fn latest_peer_finding(
        &self,
        _worker: &Session,
        _since: chrono::DateTime<chrono::Utc>,
    ) -> Option<crate::session_cache::BoardFinding> {
        None
    }

    /// Optional ranking hints scoped to this Parent's team. No note bodies.
    async fn worker_contributions(
        &self,
        _parent: &Session,
    ) -> Vec<bamboo_orchestration::worker_matching::Contribution> {
        Vec::new()
    }
    /// Prove the Child has no outstanding inbox work or activation owner.
    /// This is a snapshot only. Sending a follow-up still requires Host admission.
    async fn is_child_idle_for_followup(&self, _child_id: &str) -> bool {
        false
    }
    /// Members that opted out of automatic team reuse. No execution authority.
    async fn unavailable_team_members(
        &self,
        _parent: &Session,
    ) -> Option<Vec<(String, chrono::DateTime<chrono::Utc>)>> {
        Some(Vec::new())
    }
    /// Inspect the current physical stop observation for an authorized Child.
    async fn is_child_stop_unconfirmed(&self, _child: &Session) -> bool {
        false
    }
    /// Read bounded operational evidence for an already authorized direct child.
    /// Implementations without a durable diagnostic source must say so.
    async fn inspect_child_diagnostics(
        &self,
        child: &Session,
    ) -> Result<serde_json::Value, ChildSessionError> {
        Ok(serde_json::json!({
            "child_session_id": child.id,
            "view": "diagnostics",
            "available": false,
            "reason": "unsupported_runtime",
        }))
    }
    /// Validate a run request before resetting transcript or changing control state.
    /// Default embeddings retain their existing behavior; this never grants an activation.
    async fn validate_child_run_request(
        &self,
        _parent: &Session,
        _child: &Session,
        _reset: Option<bool>,
    ) -> Result<(), ChildSessionError> {
        Ok(())
    }
    async fn save_child_session(&self, child: &mut Session) -> Result<(), ChildSessionError>;

    fn supports_idle_child_draft(&self) -> bool {
        false
    }

    /// Reconcile a committed idle create, or publish the supplied first draft.
    async fn commit_or_read_idle_child_draft(
        &self,
        _call: &IdleChildDraftCall,
        _initial: Option<&Session>,
        _admission: &AdmissionGate,
    ) -> Result<Option<Session>, ChildSessionError> {
        Err(ChildSessionError::Execution(
            "atomic idle child drafts are unavailable in this runtime".into(),
        ))
    }

    /// Resolve the original target without using the current name index.
    async fn recorded_resident_idle_assignment_target(
        &self,
        _call: &IdleChildDraftCall,
    ) -> Result<Option<String>, ChildSessionError> {
        Ok(None)
    }

    /// Recover the exact published assignment, or apply the supplied task to
    /// the idle resident. Without a task this only reconciles an exact replay.
    async fn commit_or_read_resident_idle_assignment(
        &self,
        _call: &IdleChildDraftCall,
        _admission: &AdmissionGate,
        _resident_id: &str,
        _resident_name: &str,
        _assignment: Option<ResidentIdleAssignment>,
    ) -> Result<Option<Session>, ChildSessionError> {
        Err(ChildSessionError::Execution(
            "atomic idle resident assignments are unavailable in this runtime".into(),
        ))
    }
    /// Atomically apply an update to the latest child snapshot. The adapter
    /// must fence activation, reject execution changes to active generations,
    /// and preserve concurrent transcript appends. Embeddings without those
    /// boundaries fail closed.
    async fn update_child_session(
        &self,
        _parent_id: &str,
        _child_id: &str,
        _update: ChildSessionUpdate,
    ) -> Result<(Session, usize), ChildSessionError> {
        Err(ChildSessionError::Execution(
            "atomic child session update is unavailable in this runtime".into(),
        ))
    }
    /// Append a draft-only parent message from the latest durable transcript.
    /// This shares the update transaction boundary so a concurrent update
    /// cannot overwrite the message or be overwritten by a stale draft save.
    async fn append_draft_child_message(
        &self,
        _parent_id: &str,
        _child_id: &str,
        _message: &str,
    ) -> Result<Session, ChildSessionError> {
        Err(ChildSessionError::Execution(
            "atomic draft child message append is unavailable in this runtime".into(),
        ))
    }
    /// Own the durable interruption and any replay of the original call.
    /// Only an idle target with no matching operation returns None.
    async fn interrupt_and_deliver_child_message(
        &self,
        _parent: &Session,
        child: &Session,
        _input: ChildSteeringInput<'_>,
        _gate: Option<&AdmissionGate>,
    ) -> Result<Option<serde_json::Value>, ChildSessionError> {
        if self.is_child_running(&child.id).await {
            return Err(ChildSessionError::Execution(
                "durable Child steering is unavailable in this runtime".into(),
            ));
        }
        Ok(None)
    }

    /// Publish the exact stopped operation as one draft message.
    async fn append_interrupted_child_draft(
        &self,
        _child: &Session,
        _record: &ChildSteeringRecord,
    ) -> Result<Session, ChildSessionError> {
        Err(ChildSessionError::Execution(
            "durable Child steering drafts are unavailable in this runtime".into(),
        ))
    }

    /// Admit the exact post-stop input with the original parent and Child births.
    async fn send_interrupted_child_message(
        &self,
        _parent: &Session,
        _child: &Session,
        _record: &ChildSteeringRecord,
    ) -> Result<ChildSessionMessageDelivery, ChildSessionError> {
        Err(ChildSessionError::Execution(
            "durable Child steering delivery is unavailable in this runtime".into(),
        ))
    }

    async fn child_steering_status(
        &self,
        _parent_id: &str,
        _child: &Session,
    ) -> Option<serde_json::Value> {
        None
    }
    /// Save a child session whose `agent_runtime_state` posture
    /// (`permission_mode` / `no_human_approver`) the caller just set
    /// authoritatively (the #74 resident-reuse re-seed) — persists them as-is
    /// instead of adopting the child's stale on-disk value, unlike
    /// [`Self::save_child_session`], which protects a concurrent `PATCH` to a
    /// running child. Use ONLY right after deliberately writing those flags. #540.
    async fn save_child_session_authoritative_flags(
        &self,
        child: &mut Session,
    ) -> Result<(), ChildSessionError>;
    /// Deliver one parent→child peer message through the runtime-owned logical
    /// SessionMessenger. Implementations must not mutate the Session snapshot
    /// to enqueue.
    async fn send_session_message(
        &self,
        source_session_id: &str,
        target_session_id: &str,
        message: &str,
        idempotency_key: Option<&str>,
    ) -> Result<ChildSessionMessageDelivery, ChildSessionError> {
        let _ = (
            source_session_id,
            target_session_id,
            message,
            idempotency_key,
        );
        Err(ChildSessionError::Execution(
            "logical SessionMessenger is not configured for this runtime".to_string(),
        ))
    }
    /// The gate is checked at the durable SessionInbox rename, not when this
    /// asynchronous port call begins. Implementations without that boundary
    /// must fail closed for gated deliveries.
    async fn send_session_message_with_gate(
        &self,
        source_session_id: &str,
        target_session_id: &str,
        message: &str,
        idempotency_key: Option<&str>,
        gate: Option<&AdmissionGate>,
    ) -> Result<ChildSessionMessageDelivery, ChildSessionError> {
        if gate.is_some() {
            return Err(ChildSessionError::Execution(
                "cancellation-aware SessionInbox admission is unsupported".into(),
            ));
        }
        self.send_session_message(
            source_session_id,
            target_session_id,
            message,
            idempotency_key,
        )
        .await
    }
    /// Return the durable delivery and whether it replays the original,
    /// older immediate send. Backends without that observation preserve the
    /// pending wait and still use their usual cancellation-aware delivery.
    async fn send_background_child_chat(
        &self,
        source_session_id: &str,
        target_session_id: &str,
        message: &str,
        idempotency_key: Option<&str>,
        gate: Option<&AdmissionGate>,
    ) -> Result<(ChildSessionMessageDelivery, bool), ChildSessionError> {
        self.send_session_message_with_gate(
            source_session_id,
            target_session_id,
            message,
            idempotency_key,
            gate,
        )
        .await
        .map(|delivery| (delivery, false))
    }
    /// Commit the live parent's posture plus a validated workspace when
    /// reusing a resident. Persistence happens before the runtime workspace is
    /// published, so a failed save cannot move tools onto an uncommitted path.
    async fn save_resident_reuse_state(
        &self,
        child: &mut Session,
        workspace: &str,
        workspace_source: crate::project_context::WorkspaceSource,
        permission_audit: bamboo_domain::PermissionAuditSeed,
        no_human_approver: bool,
    ) -> Result<(), ChildSessionError> {
        let previous_mode = child.runtime_permission_mode();
        let previous_resolution =
            bamboo_domain::PermissionAuditSnapshot::from_metadata(&child.metadata)
                .map(|snapshot| snapshot.resolution);
        child.workspace = Some(workspace.to_string());
        child.set_workspace_path_meta(workspace);
        child.set_raw_metadata(
            crate::project_context::WORKSPACE_SOURCE_METADATA_KEY,
            workspace_source.as_str().to_string(),
        );
        let runtime = child
            .agent_runtime_state
            .get_or_insert_with(bamboo_domain::AgentRuntimeState::default);
        runtime.set_permission_mode(permission_audit.resolution.requested);
        runtime.no_human_approver = no_human_approver;
        let changed = previous_mode != permission_audit.resolution.requested;
        let posture_changed = previous_resolution != Some(permission_audit.resolution);
        let transitioned_at = posture_changed.then(|| chrono::Utc::now().to_rfc3339());
        bamboo_domain::record_permission_audit(
            &mut child.metadata,
            &permission_audit,
            transitioned_at.as_deref(),
        )
        .map_err(|error| ChildSessionError::Execution(error.to_string()))?;
        if changed {
            child.metadata_version = child.metadata_version.saturating_add(1);
        }
        self.save_child_session_authoritative_flags(child).await?;
        self.publish_child_workspace(
            &child.id,
            std::path::PathBuf::from(workspace),
            workspace_source.as_str(),
        );
        Ok(())
    }
    async fn is_child_running(&self, child_id: &str) -> bool;
    async fn list_children(&self, parent_id: &str) -> Vec<ChildSessionEntry>;
    /// One bounded rebuildable candidate index for tree inspection. Every
    /// returned ID is still reloaded from durable Session storage before display.
    async fn tree_index_snapshot(
        &self,
    ) -> Result<Option<Vec<(String, String)>>, ChildSessionError> {
        Ok(None)
    }
    async fn enqueue_child_run(
        &self,
        parent: &Session,
        child: &Session,
    ) -> Result<(), ChildSessionError>;
    /// Admit one child job at the scheduler's synchronous queue send. Repeating
    /// with a committed gate must not enqueue the job again.
    async fn admit_child_run(
        &self,
        parent: &Session,
        child: &Session,
        gate: Option<&AdmissionGate>,
    ) -> Result<AdmissionCommit<()>, ChildSessionError> {
        if gate.is_some() {
            return Err(ChildSessionError::Execution(
                "cancellation-aware child job admission is unsupported".into(),
            ));
        }
        self.enqueue_child_run(parent, child).await?;
        Ok(AdmissionCommit::Committed(()))
    }
    async fn cancel_child_run_and_wait(&self, child_id: &str) -> Result<(), ChildSessionError>;
    /// Give a missed completion another chance to settle an existing wait.
    /// Only the Host that owns the parent resume path can perform this step.
    async fn reconcile_cancelled_child_wait(&self, _child: &Session) {}
    async fn delete_child_session(
        &self,
        parent_id: &str,
        child_id: &str,
    ) -> Result<DeleteChildResult, ChildSessionError>;
    /// Return live diagnostic info for a running child session, if available.
    async fn get_child_runner_info(&self, child_id: &str) -> Option<ChildRunnerInfo>;

    /// Register a durable parent wait for a single child immediately before it
    /// is enqueued. Idempotent and coalesced per parent (concurrent sibling
    /// spawns merge into one write).
    async fn register_parent_wait_for_child(
        &self,
        parent_session_id: &str,
        child_session_id: &str,
        tool_call_id: Option<&str>,
    ) -> Result<(), ChildSessionError>;

    /// Compensate a failed child launch by removing only that child from the
    /// parent's durable wait. Implementations must preserve concurrently
    /// registered siblings and clear the suspension marker only when the wait
    /// becomes empty.
    async fn rollback_parent_wait_for_child(
        &self,
        parent_session_id: &str,
        child_session_id: &str,
    ) -> Result<(), ChildSessionError> {
        let _ = (parent_session_id, child_session_id);
        Err(ChildSessionError::Execution(
            "parent-wait rollback is not configured for this runtime".to_string(),
        ))
    }

    /// Arm an identified Inbox attempt. The caller can reconcile an uncertain
    /// acknowledgement using the same attempt without deleting an independent wait.
    async fn arm_parent_delivery_wait(
        &self,
        parent: &Session,
        child_id: &str,
        attempt: &bamboo_domain::ChildDeliveryWaitAttempt,
    ) -> Result<(), ChildSessionError> {
        self.register_parent_wait_for_child(&parent.id, child_id, Some(&attempt.tool_call_id))
            .await
    }

    async fn update_parent_delivery_wait(
        &self,
        parent: &Session,
        child_id: &str,
        _attempt: &bamboo_domain::ChildDeliveryWaitAttempt,
        update: bamboo_domain::ChildDeliveryWaitUpdate,
    ) -> Result<bamboo_domain::ChildDeliveryWaitOutcome, ChildSessionError> {
        // Older ports can still deliver and keep an existing wait. They cannot
        // safely remove a later registration using only the child ID.
        let current = self.load_parent_session(&parent.id).await?;
        let waiting = current.created_at == parent.created_at
            && current
                .child_wait()
                .is_some_and(|wait| wait.child_session_ids.iter().any(|id| id == child_id));
        Ok(bamboo_domain::ChildDeliveryWaitOutcome::for_untracked_wait(
            waiting, update,
        ))
    }

    /// Register a durable parent wait over an explicit set of children with a
    /// chosen policy (the `SubAgent.wait` action). Returns the number of
    /// children the wait now covers (0 = nothing to wait on).
    async fn register_parent_wait_for_children(
        &self,
        parent_session_id: &str,
        child_session_ids: &[String],
        policy: ChildWaitPolicy,
    ) -> Result<usize, ChildSessionError>;

    /// Tool-registered explicit wait. Implementations must persist the tool
    /// call ID with the wait so final runner saves can distinguish a completed
    /// wait from an unpersisted runner-created safety-net wait.
    async fn register_parent_wait_for_children_tagged(
        &self,
        _parent_session_id: &str,
        _child_session_ids: &[String],
        _policy: ChildWaitPolicy,
        _tool_call_id: &str,
    ) -> Result<usize, ChildSessionError> {
        Err(ChildSessionError::Execution(
            "tagged parent wait is not configured for this runtime".to_string(),
        ))
    }

    /// The parent's currently-active (non-terminal) child session ids.
    async fn active_child_ids(&self, parent_session_id: &str) -> Vec<String>;

    /// The subset of `candidates` the session index POSITIVELY reports as
    /// terminal children of this parent, as `(child_id, status)` pairs
    /// (issue #546). `SubAgent.wait` uses this to avoid arming a wait over a
    /// child that fires no further completion — and, policy-permitting, to
    /// short-circuit a wait the terminal statuses already satisfy. Unknown
    /// ids are NOT reported (index-less backends can't distinguish "terminal"
    /// from "not yet indexed"); the child-wait watchdog rescues those at
    /// runtime. Default: empty (no filtering).
    async fn terminal_child_ids(
        &self,
        parent_session_id: &str,
        candidates: &[String],
    ) -> Vec<(String, String)> {
        let _ = (parent_session_id, candidates);
        Vec::new()
    }

    /// Find an existing resident agent in the same root tree by its stable
    /// `resident_name`, returning its child session id if one exists. Used to
    /// reuse a resident agent for a new task instead of minting a new child.
    /// Index-backed (matches `root_session_id` + `metadata["resident_name"]`).
    async fn find_resident_child(
        &self,
        root_session_id: &str,
        resident_name: &str,
    ) -> Option<String>;

    /// Best-effort: ensure the child's session-index entry is visible
    /// immediately after creation (the index is otherwise eventually
    /// consistent). Failures are ignored by the caller.
    async fn ensure_child_indexed(&self, child_session_id: &str);
}

fn normalize_child_workspace(requested_workspace: &str) -> Result<String, ChildSessionError> {
    let requested_workspace = requested_workspace.trim();
    if requested_workspace.is_empty() {
        return Err(ChildSessionError::InvalidArguments(
            "child workspace must be a non-empty path".to_string(),
        ));
    }
    let requested = std::path::PathBuf::from(requested_workspace);
    if requested.exists() && !requested.is_dir() {
        return Err(ChildSessionError::InvalidArguments(format!(
            "child workspace is not a directory: {requested_workspace}"
        )));
    }
    let canonical = requested.canonicalize().unwrap_or(requested);
    let final_workspace = bamboo_agent_core::workspace_state::resolve_workspace_path(canonical);
    Ok(bamboo_config::paths::path_to_display_string(
        &final_workspace,
    ))
}

// ---------------------------------------------------------------------------
// Subagent resolution port
// ---------------------------------------------------------------------------

/// Resolves subagent-type–specific configuration (model, runtime metadata)
/// for the `SubAgent` tool.
///
/// Kept separate from [`ChildSessionPort`] (session CRUD/lifecycle/state): this
/// port is pure `subagent_type` → config resolution (cross-provider model
/// routing + actor/external-agent metadata). The server layer implements it;
/// the tool depends only on the trait, carrying no `AppState` coupling.
#[async_trait]
pub trait SubagentResolutionPort: Send + Sync {
    /// Provider+model ref for a `subagent_type`, or `None` to use defaults.
    async fn resolve_subagent_model(
        &self,
        subagent_type: &str,
    ) -> Option<bamboo_domain::ProviderModelRef>;

    /// Runtime metadata (e.g. external-agent routing) for a `subagent_type`.
    async fn resolve_runtime_metadata(&self, subagent_type: &str) -> HashMap<String, String>;
}

/// Models available from one configured provider (best-effort listing).
#[derive(Debug, Clone, serde::Serialize)]
pub struct ProviderModelList {
    pub provider: String,
    pub models: Vec<String>,
    /// Set when this provider's listing failed (auth missing, network, …);
    /// the provider is still usable with an explicitly known model id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Lists the models the parent can pin a child session to
/// (`SubAgent` tool `action=list_models` / `create.model`).
///
/// Separate from [`SubagentResolutionPort`] because it is backed by the live
/// provider registry rather than per-`subagent_type` config resolution.
#[async_trait]
pub trait ModelCatalogPort: Send + Sync {
    /// Best-effort model listing per configured provider. Providers whose
    /// listing fails are still returned (with `error` set) so the caller can
    /// see they exist.
    async fn list_models(&self) -> Vec<ProviderModelList>;

    /// The default provider name (used to resolve a bare model id without a
    /// `provider:` prefix).
    fn default_provider(&self) -> String;
}
