use async_trait::async_trait;
use bamboo_engine::session_app::child_session::shared_brief::Source as BriefSource;
use dashmap::DashMap;
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use uuid::Uuid;

type SynchronousLaunchLocks = Arc<DashMap<String, Arc<tokio::sync::Mutex<()>>>>;

// Both the admission and the optional source belong to this one detached
// launch. A different call cannot inherit this locator.
struct LaunchGate(bamboo_domain::AdmissionGate, Option<Box<BriefSource>>);

impl LaunchGate {
    fn cancel_if_pending(&self) {
        self.0.cancel_if_pending();
    }

    fn is_cancelled(&self) -> bool {
        self.0.is_cancelled()
    }
}

struct CancelPendingLaunch {
    gate: Arc<LaunchGate>,
    armed: bool,
}

impl Drop for CancelPendingLaunch {
    fn drop(&mut self) {
        if self.armed {
            self.gate.cancel_if_pending();
        }
    }
}

fn cancelled_launch_error() -> ChildSessionError {
    ChildSessionError::Execution("SubAgent tool cancelled before child delivery".to_string())
}

fn canonical_idle_draft_args(mut args: serde_json::Value) -> serde_json::Value {
    if args.get("action").is_none() {
        args["action"] = json!("create");
    }
    args.sort_all_objects();
    args
}

fn child_context_packet_counts(
    child: &bamboo_domain::Session,
) -> Result<Option<serde_json::Value>, ToolError> {
    let binding =
        bamboo_domain::ChildContextBinding::from_session(child).map_err(ToolError::execution)?;
    Ok(binding.map(|binding| {
        json!({
            "background_admitted": binding.payload.background.len(),
            "background_omitted": binding.payload.background_omitted,
            "child_created_at": child.created_at,
            "assignment_sha256": binding.assignment_sha256,
        })
    }))
}

struct SynchronousLaunchGuard {
    locks: SynchronousLaunchLocks,
    parent_id: String,
    mutex: Arc<tokio::sync::Mutex<()>>,
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Drop for SynchronousLaunchGuard {
    fn drop(&mut self) {
        drop(self.guard.take());
        // The map and this guard are the only holders when no peer is queued.
        // Remove the idle slot so long-lived servers do not retain one mutex
        // for every parent session that has ever launched a child.
        self.locks.remove_if(&self.parent_id, |_, current| {
            Arc::ptr_eq(current, &self.mutex) && Arc::strong_count(current) == 2
        });
    }
}

use crate::parent_request_reply::{
    ParentRequestMessageReceipt, ParentRequestReplyPort, ParentRequestReplyState,
};
#[cfg(feature = "test-utils")]
#[path = "sub_agent_test_diagnostics.rs"]
pub mod test_diagnostics;

mod delivery;
use crate::sub_agent_facade::{self as facade, NormalizedCall, Projection};
use bamboo_agent_core::tools::{Tool, ToolCtx, ToolError, ToolOutcome, ToolResult};
use bamboo_domain::session::runtime_state::ChildWaitPolicy;
use bamboo_domain::ReasoningEffort;
use bamboo_engine::session_app::child_session::{
    self, ChildSessionError, ChildSessionPort, CreateChildInput, ModelCatalogPort,
    SubagentResolutionPort,
};

// ---------------------------------------------------------------------------
// Args enum
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct CreateRequest {
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    description: String,
    #[serde(default)]
    responsibility: Option<String>,
    prompt: String,
    /// Exact validated named profile on a supported fresh local route;
    /// a genuinely unknown name retains the legacy routing/display label.
    #[serde(default)]
    subagent_type: Option<String>,
    /// Working directory for the child. Optional: defaults to the parent
    /// session's workspace when omitted.
    #[serde(default)]
    workspace: Option<String>,
    #[serde(default)]
    auto_run: Option<bool>,
    write_paths: Option<Vec<String>>,
    max_total_secs: Option<std::num::NonZeroU32>,
    /// When `true`, the parent suspends immediately and waits for THIS child
    /// to finish (the legacy one-shot behavior). Defaults to `false`:
    /// `create` runs the child in the background and returns right away so
    /// the parent can spawn more children. Call `action=wait` once, after
    /// spawning everything, to suspend until they finish.
    #[serde(default)]
    wait: Option<bool>,
    /// Optional reasoning effort for the child session. When omitted, the
    /// selected sub-agent model preference applies before the provider
    /// default (it does NOT inherit the parent's reasoning_effort). The
    /// LLM should pass an explicit value (e.g. `"low"` for cheap fan-outs,
    /// `"high"`/`"max"` for hard reasoning) when it has a preference.
    #[serde(default)]
    reasoning_effort: Option<ReasoningEffort>,
    /// Optional explicit model for the child, `"provider:model"`
    /// (e.g. `"anthropic:claude-sonnet-4-6"`) or a bare model id (resolved
    /// against the parent's provider, falling back to the default
    /// provider). Takes precedence over per-`subagent_type` model routing.
    /// Call `list_models` to see what is available.
    #[serde(default)]
    model: Option<String>,
    /// Lifecycle: `"oneshot"` (default) creates a fresh throwaway child for
    /// this task. `"resident"` reuses a long-lived agent identified by
    /// `name` (scoped to this conversation): the FIRST resident create spins
    /// one up; later creates with the same `name` route the new task to that
    /// same agent instead of spawning another — so repeated similar work
    /// (e.g. an "essayist" handling many essays) stays one agent/one entry,
    /// not N. Use resident for recurring task types; one-shot for
    /// independent throwaway work.
    #[serde(default)]
    lifecycle: Option<String>,
    /// Resident reuse key (required when `lifecycle="resident"`; defaults to
    /// `subagent_type`). The stable name of the resident agent to create or
    /// reuse, e.g. `"essayist"`.
    #[serde(default)]
    name: Option<String>,
    /// For a resident agent, how successive tasks treat prior context:
    /// `"reset"` (default — each task is independent, prior context cleared)
    /// or `"accumulate"` (the agent remembers earlier tasks). Set on first
    /// create; honored on reuse.
    #[serde(default)]
    context: Option<String>,
    /// Phase 3 model-controllable context fork: when `> 0`, carry the last N
    /// of the parent's messages into the child's task brief. `None`/0 (the
    /// default) gives the child a clean, freshly-seeded context.
    #[serde(default)]
    fork_last_messages: Option<usize>,
    /// Opt-in complete instructions for a fresh built-in local worker.
    #[serde(default)]
    context_packet: Option<Box<bamboo_domain::ChildContextPacket>>,
}

#[derive(Debug, Deserialize)]
struct InspectRequest {
    child_session_id: String,
    /// Overview is metadata only. Other views return bounded, durable
    /// transcript previews or UTF-8 content slices.
    #[serde(default)]
    view: Option<String>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    message_id: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    max_bytes: Option<usize>,
    #[serde(default)]
    expected_child_created_at: Option<String>,
    #[serde(default)]
    expected_assignment_sha256: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
enum SubAgentArgs {
    Create(CreateRequest),
    /// Only constructed from a validated compact message. Legacy steering and
    /// the direct member route have separate delivery and retry semantics.
    #[serde(skip)]
    ContinueChat {
        target: String,
        message: String,
    },
    /// Suspend the parent run until its background child sessions finish.
    ///
    /// Spawn children with `action=create` (which no longer suspends), then call
    /// this once. By default it waits on every currently-active child; pass
    /// explicit `child_session_ids` to wait on a subset. If no children are
    /// active it is a no-op (the parent keeps running).
    Wait {
        #[serde(default)]
        child_session_ids: Option<Vec<String>>,
        /// Wait release policy: `all` (default) retains the wait until every
        /// tracked child is terminal; `any` releases on the first;
        /// `first_error` releases early on any error/timeout/cancel. Each child
        /// outcome can wake the parent to reason while an unfinished wait stays armed.
        #[serde(default)]
        wait_for: Option<ChildWaitPolicy>,
    },

    Get(InspectRequest),
    Update {
        child_session_id: String,
        #[serde(default)]
        title: Option<String>,
        #[serde(default)]
        responsibility: Option<String>,
        #[serde(default)]
        prompt: Option<String>,
        #[serde(default)]
        subagent_type: Option<String>,
        #[serde(default)]
        reset_after_update: Option<bool>,
        #[serde(default)]
        auto_run: Option<bool>,
        /// Optional explicit model for the existing child session. Accepts the
        /// same `provider:model` or bare model id form as create.
        #[serde(default)]
        model: Option<String>,
        /// Optional reasoning effort to apply to the existing child session.
        /// `Some(level)` overrides the current value; `None` (the default)
        /// leaves it unchanged.
        #[serde(default)]
        reasoning_effort: Option<ReasoningEffort>,
    },
    Run {
        child_session_id: String,
        #[serde(default)]
        reset_to_last_user: Option<bool>,
    },
    SendMessage {
        child_session_id: String,
        message: String,
        #[serde(default)]
        auto_run: Option<bool>,
        #[serde(default)]
        interrupt_running: Option<bool>,
    },
    Cancel {
        child_session_id: String,
    },
    Delete {
        child_session_id: String,
    },
    /// Enumerate the models the parent can pin a child to via
    /// `create.model`. Read-only; best-effort per configured provider.
    ListModels,
}

// ---------------------------------------------------------------------------
// Normalization helpers (ported from legacy SpawnSessionTool)
// ---------------------------------------------------------------------------

fn normalize_required_text(value: Option<String>, field_name: &str) -> Result<String, ToolError> {
    let Some(value) = value else {
        return Err(ToolError::InvalidArguments(format!(
            "{field_name} must be non-empty"
        )));
    };
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(ToolError::InvalidArguments(format!(
            "{field_name} must be non-empty"
        )));
    }
    Ok(trimmed.to_string())
}

fn normalize_title(title: Option<String>, legacy_description: String) -> Result<String, ToolError> {
    let title = title.and_then(|value| {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    });
    let legacy_description = {
        let trimmed = legacy_description.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    };
    normalize_required_text(title.or(legacy_description), "title")
}

pub(super) fn tool_result(value: serde_json::Value) -> Result<ToolResult, ToolError> {
    Ok(ToolResult::text(true, value.to_string()).with_display_preference("Collapsible"))
}

fn parent_question_result(
    child: &bamboo_domain::Session,
    question: &str,
) -> Result<ToolResult, ToolError> {
    if bamboo_orchestration::session_capabilities::has_parent_question_record(child) {
        return Ok(ToolResult::text(
            false,
            "Your question was not sent. This member cannot send another question. \
             Continue only if you have enough information for this assignment. \
             Otherwise report what is missing.",
        ));
    }
    let result = serde_json::to_string(&bamboo_agent_core::AgenticToolResult::NeedClarification {
        question: question.to_owned(),
        options: None,
    })
    .map_err(|_| ToolError::execution("ask_parent question cannot be encoded"))?;
    Ok(ToolResult::text(true, result))
}

fn bounded_child_result(view: &str, value: serde_json::Value) -> Result<ToolResult, ToolError> {
    let result = tool_result(value)?;
    let limit = if view == "full_result" {
        facade::FULL_RESULT_WIRE_BYTES
    } else {
        child_session::MAX_CHILD_RESULT_BYTES
    };
    if result.result.len() <= limit
        && serde_json::to_vec(&result).is_ok_and(|bytes| bytes.len() <= limit)
    {
        return Ok(result);
    }
    tool_result(child_session::unavailable_child_result(
        view,
        "result_budget_exceeded",
    ))
}

fn tracks_child(parent: &bamboo_domain::Session, child_session_id: &str) -> bool {
    parent
        .agent_runtime_state
        .as_ref()
        .and_then(|state| state.waiting_for_children.as_ref())
        .is_some_and(|wait| {
            wait.child_session_ids
                .iter()
                .any(|id| id == child_session_id)
        })
}

// Some(call) makes the wait durable before admission. A failure can undo
// only a new wait: an existing wait may belong to an earlier delivery.
// Background fan-out never reads or rewrites the parent wait.
async fn enqueue_child(
    sessions: &dyn ChildSessionPort,
    parent: &bamboo_domain::Session,
    child_session_id: &str,
    wait_for_call: Option<&str>,
    launch_gate: Option<&LaunchGate>,
) -> Result<(), ToolError> {
    let child = sessions
        .load_child_for_parent(&parent.id, child_session_id)
        .await
        .map_err(tool_error_from_child_session)?;

    let (had_wait, registration) = if let Some(call) = wait_for_call {
        let before = sessions
            .load_parent_session(&parent.id)
            .await
            .map_err(tool_error_from_child_session)?;
        let had_wait = tracks_child(&before, child_session_id);
        let result = sessions
            .register_parent_wait_for_child(&parent.id, child_session_id, Some(call))
            .await;
        (had_wait, result)
    } else {
        (false, Ok(()))
    };

    // An error registering the wait never crosses the admission boundary.
    let error = match registration {
        Err(error) => error,
        Ok(()) => {
            let admit = sessions.admit_child_run(parent, &child, launch_gate.map(|gate| &gate.0));
            let admission = match launch_gate {
                Some(gate) => tokio::select! {
                    biased;
                    _ = gate.0.cancelled() => Ok(bamboo_domain::AdmissionCommit::Cancelled),
                    result = admit => result,
                },
                None => admit.await,
            };
            match admission {
                Ok(bamboo_domain::AdmissionCommit::Committed(()))
                | Ok(bamboo_domain::AdmissionCommit::AlreadyCommitted) => return Ok(()),
                Ok(bamboo_domain::AdmissionCommit::Cancelled) => cancelled_launch_error(),
                Err(error) if launch_gate.is_some_and(|gate| gate.0.is_committed()) => {
                    if wait_for_call.is_some() {
                        tracing::warn!(child_session_id, %error, "child job was admitted despite a later port error");
                    } else {
                        tracing::warn!(child_session_id, %error, "background child job was admitted despite a later port error");
                    }
                    return Ok(());
                }
                Err(error) => error,
            }
        }
    };
    if had_wait {
        return Err(tool_error_from_child_session(error));
    }

    // Failed or cancelled pending children must be terminal before the
    // end-of-turn orphan scan can register a new wait, including background jobs.
    let mut error = mark_failed_child_enqueue(sessions, parent, &child, error).await;
    if wait_for_call.is_some() {
        error = child_session::rollback_failed_wait_launch(
            sessions,
            &parent.id,
            child_session_id,
            error,
        )
        .await;
    }
    Err(tool_error_from_child_session(error))
}

async fn mark_failed_child_enqueue(
    sessions: &dyn ChildSessionPort,
    parent: &bamboo_agent_core::Session,
    expected: &bamboo_agent_core::Session,
    error: ChildSessionError,
) -> ChildSessionError {
    let status_update = async {
        let mut child = sessions
            .load_child_for_parent(&parent.id, &expected.id)
            .await?;
        if child.created_at != expected.created_at
            || child.parent_created_at != expected.parent_created_at
            || child.host_run_id() != expected.host_run_id()
            || child.child_launch_generation() != expected.child_launch_generation()
            || child.last_run_status().as_deref() != Some("pending")
        {
            return Ok(());
        }
        child.cancel_child_launch_generation();
        child.set_last_run_status("error");
        child.set_last_run_error(format!("Child launch failed: {error}"));
        child.synchronize_terminal_runtime_status();
        child.updated_at = chrono::Utc::now();
        sessions.save_child_session(&mut child).await
    }
    .await;
    match status_update {
        Ok(()) => error,
        Err(status_error) => ChildSessionError::Execution(format!(
            "{error}; failed to persist terminal child launch status: {status_error}"
        )),
    }
}

pub(crate) fn waiting_for_children_tool_result(
    mut value: serde_json::Value,
) -> Result<ToolResult, ToolError> {
    if let Some(object) = value.as_object_mut() {
        object.insert("runtime_control".to_string(), json!("waiting_for_children"));
        // Don't clobber a caller-provided policy (e.g. action=wait with
        // wait_for=any); only default it when absent.
        object
            .entry("wait_for".to_string())
            .or_insert_with(|| json!("all"));
        object.insert(
            "note".to_string(),
            json!("Child session queued. The parent run is suspended and will resume automatically when the child finishes or times out."),
        );
    }

    Ok(ToolResult::text(true, value.to_string())
        .with_display_preference("runtime_control:waiting_for_children"))
}

/// Split an explicit `SubAgent.wait` id list into `(targets, dropped)`:
/// `dropped` = `(id, status)` pairs the index positively reported terminal
/// (waiting on them could never be satisfied — issue #546), `targets` =
/// everything else, including unknown ids (kept: the watchdog rescues a bogus
/// id at runtime; an index-less backend reports nothing terminal and filters
/// nothing).
fn partition_wait_targets(
    requested: Vec<String>,
    known_terminal: &[(String, String)],
) -> (Vec<String>, Vec<(String, String)>) {
    let mut targets = Vec::new();
    let mut dropped = Vec::new();
    for id in requested {
        match known_terminal
            .iter()
            .find(|(terminal_id, _)| *terminal_id == id)
        {
            Some((_, status)) => dropped.push((id, status.clone())),
            None => targets.push(id),
        }
    }
    (targets, dropped)
}

/// Whether the dropped (already-terminal) ids of an explicit wait ALREADY
/// satisfy the requested policy, so the wait must short-circuit to a
/// non-suspending result instead of arming over the remainder (issue #546):
/// `any` is satisfied by any terminal child; `first_error` by any error-like
/// terminal child. For `all`, waiting on the remainder is equivalent, so the
/// residual wait proceeds.
fn wait_already_satisfied_by_dropped(
    policy: ChildWaitPolicy,
    dropped: &[(String, String)],
) -> bool {
    match policy {
        ChildWaitPolicy::All => false,
        ChildWaitPolicy::Any => !dropped.is_empty(),
        ChildWaitPolicy::FirstError => dropped
            .iter()
            .any(|(_, status)| matches!(status.as_str(), "error" | "timeout" | "cancelled")),
    }
}

/// Map a `ChildSessionError` to a `ToolError`.
fn tool_error_from_child_session(error: ChildSessionError) -> ToolError {
    match error {
        ChildSessionError::NotFound(id) => ToolError::Execution(format!("session not found: {id}")),
        ChildSessionError::NotRootSession(id) => {
            ToolError::Execution(format!("session is not a root session: {id}"))
        }
        ChildSessionError::InvalidArguments(msg) | ChildSessionError::ModelNotAdmitted(msg) => {
            ToolError::InvalidArguments(msg)
        }
        ChildSessionError::Execution(msg) => ToolError::Execution(msg),
        other => ToolError::Execution(other.to_string()),
    }
}

fn resident_reuse_posture(
    parent: &bamboo_domain::Session,
) -> (bamboo_domain::PermissionAuditSeed, bool) {
    let (parent_permission_mode, parent_no_human, parent_plan_active) = parent
        .agent_runtime_state
        .as_ref()
        .map(|s| {
            (
                s.effective_permission_mode(),
                s.no_human_approver,
                s.plan_mode.is_some(),
            )
        })
        .unwrap_or_default();
    let inherited_audit = bamboo_domain::PermissionAuditSnapshot::from_metadata(&parent.metadata);
    let policy_revision = inherited_audit
        .as_ref()
        .map(|audit| audit.policy_revision)
        .unwrap_or_default();
    let inherited_effective = if parent_plan_active {
        bamboo_domain::PermissionMode::Plan
    } else {
        inherited_audit
            .as_ref()
            .filter(|audit| {
                audit.resolution.requested == parent_permission_mode
                    && audit.resolution.is_consistent()
            })
            .map(|audit| audit.resolution.effective)
            .unwrap_or_else(|| {
                bamboo_domain::resolve_permission_mode(
                    parent_permission_mode,
                    bamboo_domain::PermissionMode::Default,
                )
                .effective
            })
    };
    let resolution = bamboo_domain::PermissionModeResolution {
        requested: parent_permission_mode,
        effective: inherited_effective,
    };
    let permission_audit =
        bamboo_domain::PermissionAuditSeed::bamboo_runtime(policy_revision, resolution);
    (permission_audit, parent_no_human)
}

fn require_resident_project_identity(
    parent_project_id: Option<&bamboo_domain::ProjectId>,
    child: &bamboo_agent_core::Session,
) -> Result<(), ToolError> {
    let child_project_id =
        match bamboo_engine::project_context::ProjectContextResolver::session_project_identity(
            child,
        ) {
            bamboo_engine::project_context::SessionProjectIdentity::Assigned(project_id) => {
                Some(project_id)
            }
            bamboo_engine::project_context::SessionProjectIdentity::Unassigned => None,
            bamboo_engine::project_context::SessionProjectIdentity::Invalid { raw, message } => {
                return Err(ToolError::InvalidArguments(format!(
                    "resident session carries an invalid Project identity '{raw}': {message}"
                )));
            }
        };
    if child_project_id.as_ref() != parent_project_id {
        return Err(ToolError::InvalidArguments(format!(
            "resident_project_scope_conflict: resident Project '{}' does not match parent Project '{}'",
            child_project_id
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_else(|| "unassigned".to_string()),
            parent_project_id
                .map(ToString::to_string)
                .unwrap_or_else(|| "unassigned".to_string()),
        )));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Tool struct
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct SubAgentTool {
    /// Child-session CRUD/lifecycle operations (load/save/run/cancel/…).
    sessions: Arc<dyn ChildSessionPort>,
    /// Subagent-type resolution (model, runtime metadata, active ids).
    resolver: Arc<dyn SubagentResolutionPort>,
    /// Optional model catalog consulted by `action=list_models` and used to
    /// resolve a bare `create.model` id to a provider. `None` keeps the tool
    /// constructible without a live provider registry (tests, embedded use).
    catalog: Option<Arc<dyn ModelCatalogPort>>,
    /// Serialize wait-owning calls on this tool instance from inspection
    /// through launch/rollback. Two calls for the same child must not both
    /// observe an absent wait and later undo each other's registration.
    synchronous_launch_locks: SynchronousLaunchLocks,
    /// Presentation only. Invocation checks the live caller independently.
    child_catalog: bool,
    /// Per-run, read-only canonical Host path for a logical Worker Child.
    owned_tree_host: Option<(bamboo_subagent::executor::HostBridge, String, bool)>,
    forwarded_parent_work: bool,
    /// Private, single-activation receipt. Never expose it to the model.
    parent_work_recheck: Arc<std::sync::Mutex<Option<bamboo_domain::SessionMessageId>>>,
    /// Server-owned direct-parent resolver; absent in unbound tools.
    parent_request_replies: Option<Arc<dyn ParentRequestReplyPort>>,
}

impl SubAgentTool {
    pub fn new(
        sessions: Arc<dyn ChildSessionPort>,
        resolver: Arc<dyn SubagentResolutionPort>,
    ) -> Self {
        Self {
            sessions,
            resolver,
            catalog: None,
            synchronous_launch_locks: Arc::new(DashMap::new()),
            child_catalog: false,
            owned_tree_host: None,
            forwarded_parent_work: false,
            parent_work_recheck: Arc::default(),
            parent_request_replies: None,
        }
    }

    /// Attach a model catalog, enabling `action=list_models` and bare-model
    /// resolution for `create.model`.
    pub fn with_model_catalog(mut self, catalog: Arc<dyn ModelCatalogPort>) -> Self {
        self.catalog = Some(catalog);
        self
    }

    /// Select the built-in Child catalog without changing the shared Host ports.
    pub fn for_child_catalog(mut self) -> Self {
        self.child_catalog = true;
        self
    }

    /// Bind only this run's active logical Child to the Host's canonical tree.
    pub fn with_owned_tree_host(
        mut self,
        bridge: bamboo_subagent::executor::HostBridge,
        actor_id: String,
        forwarded_idle_drafts: bool,
    ) -> Self {
        self.owned_tree_host = Some((bridge, actor_id, forwarded_idle_drafts));
        self.parent_work_recheck = Arc::default();
        self.for_child_catalog()
    }

    pub fn with_forwarded_parent_work(mut self, enabled: bool) -> Self {
        self.forwarded_parent_work = enabled;
        self
    }

    pub fn with_parent_request_replies(mut self, replies: Arc<dyn ParentRequestReplyPort>) -> Self {
        self.parent_request_replies = Some(replies);
        self
    }
}

/// Parse an explicit `create.model` or `update.model` spec into a
/// `ProviderModelRef`.
///
/// `"provider:model"` is explicit; a bare model id falls back to the parent
/// session's provider, then the catalog's default provider.
fn parse_model_spec(
    spec: &str,
    parent: &bamboo_agent_core::Session,
    default_provider: Option<String>,
) -> Result<bamboo_domain::ProviderModelRef, ToolError> {
    let spec = spec.trim();
    if spec.is_empty() {
        return Err(ToolError::invalid_arguments(
            "model must be non-empty when provided",
        ));
    }
    if let Some((provider, model)) = spec.split_once(':') {
        let (provider, model) = (provider.trim(), model.trim());
        if provider.is_empty() || model.is_empty() {
            return Err(ToolError::InvalidArguments(format!(
                "model '{spec}' must be 'provider:model' with both parts non-empty"
            )));
        }
        return Ok(bamboo_domain::ProviderModelRef::new(provider, model));
    }
    // Bare model id: inherit the parent's provider, else the default provider.
    let provider = parent
        .model_ref
        .as_ref()
        .map(|r| r.provider.clone())
        .filter(|p| !p.trim().is_empty())
        .or(default_provider)
        .ok_or_else(|| {
            ToolError::InvalidArguments(format!(
                "model '{spec}' has no provider prefix and no default provider is known; \
                 use 'provider:model' (see action=list_models)"
            ))
        })?;
    Ok(bamboo_domain::ProviderModelRef::new(provider, spec))
}

/// Compatibility export of the migration default. Creation reads the Host's
/// current `subagents.max_spawn_depth` through the shared child-session policy.
pub use bamboo_config::DEFAULT_MAX_SPAWN_DEPTH;

/// The `SubAgent` tool description. Exposed standalone so a nested worker's
/// SubAgent proxy can advertise the identical tool to its own LLM (no drift).
pub fn subagent_tool_description() -> &'static str {
    facade::description()
}

/// Full Root parameters. Both local and Host-routed Child catalogs derive
/// from this schema and omit only writable Root condition waits.
pub fn subagent_parameters_schema() -> serde_json::Value {
    facade::parameters_schema()
}

#[async_trait]
impl Tool for SubAgentTool {
    fn name(&self) -> &str {
        "SubAgent"
    }

    fn description(&self) -> &str {
        subagent_tool_description()
    }

    fn parameters_schema(&self) -> serde_json::Value {
        let mut schema = subagent_parameters_schema();
        if self.child_catalog {
            schema["properties"]
                .as_object_mut()
                .expect("SubAgent parameters have named properties")
                .retain(|name, _| !matches!(name.as_str(), "until" | "shared_brief"));
        }
        schema
    }

    async fn invoke(
        &self,
        args: serde_json::Value,
        ctx: ToolCtx,
    ) -> Result<ToolOutcome, ToolError> {
        #[cfg(feature = "test-utils")]
        let diagnostic = test_diagnostics::capture(&ctx);
        let mut args = args;
        let brief = BriefSource::take(&mut args, &ctx)?;
        if brief.is_some() && (self.child_catalog || self.owned_tree_host.is_some()) {
            return Err(ToolError::invalid_arguments(
                "shared_brief requires a local Root chat",
            ));
        }
        // Only a bridge needs the original wire input. Local chat can move
        // the complete message through validation and delivery without copying it.
        let forwarded = self
            .owned_tree_host
            .as_ref()
            .map(|host| (host, args.clone()));
        let normalized = facade::normalize(args)?;
        let command = normalized.command();
        let projection = normalized.projection();
        let wants_interrupt = command.is_some_and(|args| {
            args["action"] == "send_message" && args["interrupt_running"] == true
        });
        // Provider call IDs can repeat on different Assistant messages. Bind
        // the operation before detaching or forwarding to the canonical Host.
        let steering_call_id = wants_interrupt
            .then(|| {
                let session_id = ctx.session_id()?;
                let (assistant_id, _) =
                    bamboo_agent_core::tools::context::assistant_tool_call_for_dispatch(
                        session_id,
                        &ctx.tool_call_id,
                        self.name(),
                    )?;
                Some(
                    bamboo_domain::SessionMessageId::stable(
                        "child_steering_call",
                        &json!({
                            "assistant_message_id": assistant_id.as_ref(),
                            "tool_call_id": ctx.tool_call_id.as_ref(),
                        }),
                    )
                    .to_string(),
                )
            })
            .flatten();
        if wants_interrupt
            && steering_call_id.is_none()
            && ctx
                .session_id()
                .is_some_and(|id| ctx.executing_caller_for(id).is_some())
        {
            return Err(ToolError::execution(
                "Child interruption requires its original Assistant tool call",
            ));
        }
        let captures_draft = self.sessions.supports_idle_child_draft()
            || self
                .owned_tree_host
                .as_ref()
                .is_some_and(|(_, _, supported)| *supported);
        let original_draft = if captures_draft {
            ctx.session_id().and_then(|id| {
                let caller = ctx
                    .executing_caller_for(id)
                    .filter(|caller| bamboo_domain::IdleChildDraftCall::supports_parent(caller))?;
                let (message_id, arguments) =
                    bamboo_agent_core::tools::context::assistant_tool_call_for_dispatch(
                        id,
                        &ctx.tool_call_id,
                        self.name(),
                    )?;
                let (original, _) =
                    bamboo_agent_core::tools::parse_tool_args_best_effort(&arguments);
                let NormalizedCall::Command {
                    args,
                    projection: None,
                } = facade::normalize(original).ok()?
                else {
                    return None;
                };
                bamboo_domain::IdleChildDraftCall::is_idle_create_request(
                    &args,
                    caller.is_ordinary_root(),
                )
                .then(|| (message_id, canonical_idle_draft_args(args)))
            })
        } else {
            None
        };
        let draft_assistant_message = if let Some((message_id, original)) = original_draft {
            if projection.is_some()
                || command.cloned().map(canonical_idle_draft_args).as_ref() != Some(&original)
            {
                return Err(ToolError::invalid_arguments(
                    "idle Child draft call conflicts with different input",
                ));
            }
            Some(message_id)
        } else {
            None
        };
        // Reject before forwarding or spawning outside this task's scope.
        if !bamboo_agent_core::tools::suspension_allowed() && normalized.may_suspend() {
            return Err(ToolError::execution(
                "suspension_disabled: SubAgent operation may create or wait for child work",
            ));
        }
        if let Some(until) = command
            .filter(|_| projection == Some(Projection::Wait))
            .and_then(|args| args.get("until"))
            .filter(|value| value.is_object())
        {
            ctx.session_id()
                .and_then(|id| ctx.executing_caller_for(id))
                .filter(|caller| {
                    caller.kind == bamboo_domain::SessionKind::Root
                        && !ctx.plan_read_only
                        && self.owned_tree_host.is_none()
                })
                .ok_or_else(|| {
                    ToolError::invalid_arguments("Conditions require a live writable Root")
                })?;
            return Ok(ToolOutcome::Completed(
                ToolResult::text(true, json!({"status":"waiting","until":until}).to_string())
                    .with_display_preference(bamboo_orchestration::conditions::DISPLAY),
            ));
        }
        if projection == Some(Projection::Tree) {
            let parent_id = ctx
                .session_id()
                .ok_or_else(|| ToolError::execution("SubAgent requires a current session"))?;
            let cursor = command
                .and_then(|args| args.get("cursor"))
                .and_then(serde_json::Value::as_str);
            if let Some((bridge, actor_id, _)) = &self.owned_tree_host {
                if parent_id != actor_id {
                    return Err(ToolError::execution(
                        "Owned tree caller differs from the active logical Child",
                    ));
                }
                let page = bridge
                    .owned_tree_call(cursor)
                    .await
                    .map_err(ToolError::Execution)?;
                return Ok(ToolOutcome::Completed(ToolResult::text(
                    true,
                    page.to_string(),
                )));
            }
            return facade::inspect_tree(self.sessions.as_ref(), parent_id, cursor).await;
        }
        if let Some(((bridge, actor_id, forwarded_idle_drafts), mut host_args)) = forwarded {
            if ctx.session_id() != Some(actor_id.as_str()) {
                return Err(ToolError::execution(
                    "SubAgent caller differs from the active logical Child",
                ));
            }
            let mut local_work = None;
            let assistant_message_id = if *forwarded_idle_drafts
                && projection.is_none()
                && command.is_some_and(|args| {
                    bamboo_domain::IdleChildDraftCall::is_idle_create_request(args, false)
                }) {
                let message_id = draft_assistant_message.ok_or_else(|| {
                    ToolError::execution(
                        "forwarded idle Child draft requires the original Assistant checkpoint",
                    )
                })?;
                Some(
                    bamboo_domain::SessionMessageId::parse(message_id.as_ref())
                        .map_err(ToolError::execution)?,
                )
            } else if self.forwarded_parent_work
                && projection == Some(Projection::Wait)
                && command.is_some_and(|args| args.get("child_session_ids").is_none())
            {
                use bamboo_engine::session_app::child_completion_coordinator::worker_parent_work;
                let selected = self
                    .sessions
                    .load_parent_session(actor_id)
                    .await
                    .ok()
                    .and_then(|worker| worker_parent_work(&worker));
                selected.and_then(|(ids, work)| {
                    let checkpoint =
                        facade::forwarded_wait_checkpoint(actor_id, &ctx.tool_call_id)?;
                    host_args = json!({"intent":"wait", "parent_work_outcomes":ids});
                    if work["newly_ready"] == true {
                        // An old Host never issued a receipt. Leave its wire
                        // request unchanged and let its normal wait fence win.
                        if let Some(receipt) = self.parent_work_recheck.lock().ok().and_then(|slot| slot.clone()) {
                            host_args["parent_work_recheck"] = json!({
                                "receipt": receipt,
                                "readiness": bamboo_domain::SessionMessageId::stable("worker-ready", &work["ready_task_ids"])
                            });
                        }
                    }
                    local_work = Some(work);
                    Some(checkpoint)
                })
            } else {
                None
            };
            // A remote Host may still return generic delegation advice for
            // every failure. Keep the local read projection and redact the
            // bridge detail just as we do for an in-process inspection.
            let inspection = projection.filter(|_| host_args["intent"] == "inspect");
            let result = bridge
                .subagent_call_with_assistant(
                    host_args,
                    steering_call_id.as_deref().unwrap_or(&ctx.tool_call_id),
                    assistant_message_id.as_ref(),
                )
                .await
                .map_err(|message| match inspection {
                    Some(view) => facade::operation_failure(view, ToolError::Execution(message)),
                    None => ToolError::Execution(message),
                })?;
            if local_work.is_some() && result["success"] == true {
                if let Ok(mut slot) = self.parent_work_recheck.lock() {
                    *slot = serde_json::from_value(result["parent_work_recheck"].clone()).ok();
                }
            }
            let result: ToolResult = serde_json::from_value(result).map_err(|_| {
                ToolError::execution("canonical SubAgent returned an invalid result")
            })?;
            if let Some(work) = local_work {
                return facade::finish_forwarded_wait(result, work);
            }
            return Ok(ToolOutcome::Completed(result));
        }
        // Both chat destinations use the same cancellation and admission boundary.
        let owns_launch = normalized.owns_launch();
        if owns_launch || draft_assistant_message.is_some() {
            let gate = Arc::new(LaunchGate(Default::default(), brief.map(Box::new)));
            let mut cancel_on_drop = CancelPendingLaunch {
                gate: gate.clone(),
                armed: true,
            };
            let result = if owns_launch {
                let owner = self.clone();
                tokio::spawn(async move {
                    let mut ctx = ctx;
                    if let Some(id) = steering_call_id {
                        ctx.tool_call_id = Arc::from(id);
                    }
                    owner.invoke_inner(normalized, ctx, Some(gate), None).await
                })
                .await
                .map_err(|error| {
                    ToolError::Execution(format!("SubAgent launch owner failed: {error}"))
                })?
            } else {
                self.invoke_inner(normalized, ctx, Some(gate), draft_assistant_message)
                    .await
            };
            cancel_on_drop.armed = false;
            #[cfg(feature = "test-utils")]
            test_diagnostics::record(&diagnostic, &result);
            return facade::finish(projection, result);
        }
        let NormalizedCall::Command { args, .. } = normalized else {
            unreachable!("member messages always own the launch")
        };
        if projection == Some(Projection::ParentQuestionAsk) {
            // Only the canonical Host callback is allowed to produce an
            // agentic clarification. A standalone/local Child tool without
            // that bridge must not park itself on an unrouteable question.
            if self.parent_request_replies.is_none() {
                return Err(ToolError::execution(
                    "ask_parent requires a canonical Host-backed Child run",
                ));
            }
            let caller_id = ctx.session_id().ok_or_else(|| {
                ToolError::execution("ask_parent requires an active Child Session")
            })?;
            let child = self
                .sessions
                .load_tree_caller_session(caller_id)
                .await
                .map_err(tool_error_from_child_session)?;
            let child_actor = bamboo_domain::ActorSession::from_session(&child)
                .map_err(|_| ToolError::execution("ask_parent Child identity is invalid"))?;
            let parent_id = child
                .parent_session_id
                .as_deref()
                .ok_or_else(|| ToolError::execution("ask_parent requires a direct parent"))?;
            if child.id != caller_id
                || child.kind != bamboo_domain::SessionKind::Child
                || child.pending_question.is_some()
                || ctx.plan_read_only
                || child
                    .subagent_type()
                    .as_deref()
                    .is_some_and(|role| matches!(role, "planner" | "guardian"))
                || child.has_plan_overlay()
            {
                return Err(ToolError::execution(
                    "ask_parent is unavailable for this Child run",
                ));
            }
            let parent = self
                .sessions
                .load_parent_session(parent_id)
                .await
                .map_err(tool_error_from_child_session)?;
            let parent_actor = bamboo_domain::ActorSession::from_session(&parent)
                .map_err(|_| ToolError::execution("ask_parent direct parent is invalid"))?;
            if child_actor.parent_actor_id.as_deref() != Some(parent.id.as_str())
                || child_actor.root_actor_id != parent_actor.root_actor_id
                || child_actor.project_id != parent_actor.project_id
                || parent_actor.spawn_depth.checked_add(1) != Some(child_actor.spawn_depth)
            {
                return Err(ToolError::execution(
                    "ask_parent direct-parent lineage changed",
                ));
            }
            let question = args["question"]
                .as_str()
                .ok_or_else(|| ToolError::execution("ask_parent question is missing"))?;
            return Ok(ToolOutcome::Completed(parent_question_result(
                &child, question,
            )?));
        }
        if projection == Some(Projection::ParentRequestReply) {
            let caller = ctx.session_id().ok_or_else(|| {
                ToolError::execution("SubAgent requires a current parent Session")
            })?;
            let request_id = args["reply_to"]
                .as_str()
                .ok_or_else(|| ToolError::execution("Canonical ParentRequest id is missing"))?;
            let resolver = self.parent_request_replies.as_ref().ok_or_else(|| {
                ToolError::execution("Direct-parent reply authority is unavailable")
            })?;
            let message = args["message"].as_str().ok_or_else(|| {
                ToolError::execution("Canonical ParentRequest reply message is missing")
            })?;
            let receipt = resolver
                .resolve_message(caller, request_id, message)
                .await
                .map_err(ToolError::Execution)?;
            let payload = match receipt {
                ParentRequestMessageReceipt::Permission(receipt) => {
                    let state = match receipt.state {
                        ParentRequestReplyState::Recorded => "decision_recorded",
                        ParentRequestReplyState::AlreadyResolved => "already_resolved",
                    };
                    json!({"request_id":request_id,"decision":receipt.decision,"state":state})
                }
                ParentRequestMessageReceipt::Clarification(receipt) => {
                    let state = match receipt.state {
                        ParentRequestReplyState::Recorded => "answer_recorded",
                        ParentRequestReplyState::AlreadyResolved => "already_resolved",
                    };
                    json!({"request_id":request_id,"answer":receipt.answer,"state":state})
                }
            };
            return Ok(ToolOutcome::Completed(ToolResult::text(
                true,
                payload.to_string(),
            )));
        }
        if projection == Some(Projection::ForcedPermissionAudit) {
            let caller_id = ctx
                .session_id()
                .ok_or_else(|| ToolError::execution("SubAgent requires a current session"))?;
            return facade::inspect_forced_permission_audit(self.sessions.as_ref(), caller_id)
                .await;
        }
        if args["action"] == "cancel" {
            let result = self.invoke_cancel(args, ctx, projection).await;
            #[cfg(feature = "test-utils")]
            test_diagnostics::record(&diagnostic, &result);
            return result;
        }
        if matches!(
            projection,
            Some(Projection::Content | Projection::FullResult | Projection::Messages)
        ) {
            // A full_result request has no max_bytes. It must either fit in
            // one call or fail explicitly without returning a partial answer.
            // Retry only a paged read with a smaller slice when JSON escaping makes
            // the projected result exceed the wire budget or this dispatch's
            // configured output cap using the runtime's own token counter.
            // Each attempt repeats authorization and cursor/snapshot checks;
            // no caller-supplied cursor is changed.
            use bamboo_compression::TokenCounter;
            let output_cap =
                bamboo_agent_core::tools::observed_tool_output_cap(&ctx).filter(|cap| *cap > 0);
            let counter = bamboo_compression::TiktokenTokenCounter::default();
            let mut page_args = args;
            loop {
                let result = self
                    .invoke_inner(
                        NormalizedCall::Command {
                            args: page_args.clone(),
                            projection,
                        },
                        ctx.clone(),
                        None,
                        None,
                    )
                    .await;
                #[cfg(feature = "test-utils")]
                test_diagnostics::record(&diagnostic, &result);
                let projected = facade::finish(projection, result);
                let current = page_args["max_bytes"].as_u64().unwrap_or(4);
                let over_wire = matches!(&projected,
                    Err(ToolError::InvalidArguments(message)) if message == facade::OBSERVATION_LIMIT_ERROR);
                let over_output = matches!(&projected,
                    Ok(ToolOutcome::Completed(result))
                        if output_cap.is_some_and(|cap| counter.count_text(&result.result) > cap));
                if projection == Some(Projection::Content)
                    && (over_wire || over_output)
                    && current > 4
                {
                    page_args["max_bytes"] = json!((current / 2).max(4));
                    continue;
                }
                if over_output && projection == Some(Projection::FullResult) {
                    return Err(ToolError::execution("Full Child result exceeds max_tool_output_tokens. Use inspect with view=result and follow next_cursor."));
                }
                if over_output {
                    return Err(ToolError::execution("SubAgent content page exceeds the tool output budget; increase max_tool_output_tokens"));
                }
                return projected;
            }
        }
        let result = self
            .invoke_inner(
                NormalizedCall::Command { args, projection },
                ctx,
                None,
                None,
            )
            .await;
        #[cfg(feature = "test-utils")]
        test_diagnostics::record(&diagnostic, &result);
        facade::finish(projection, result)
    }
}

struct ParsedSubAgentInvocation<'a> {
    parent_session_id: &'a str,
    parsed: SubAgentArgs,
    report_args: Option<serde_json::Value>,
    has_result_selectors: bool,
}

fn invocation_session_id(ctx: &ToolCtx) -> Result<&str, ToolError> {
    ctx.session_id()
        .ok_or_else(|| ToolError::execution("SubAgent requires a session_id in tool context"))
}

fn parse_subagent_invocation<'a>(
    args: serde_json::Value,
    ctx: &'a ToolCtx,
) -> Result<ParsedSubAgentInvocation<'a>, ToolError> {
    let parent_session_id = invocation_session_id(ctx)?;

    // Backward compatibility: legacy SubAgent calls did not include an
    // "action" field and always meant "create". If action is missing,
    // default to "create" before deserializing the tagged enum.
    let mut args = args;
    if args.get("action").is_none() {
        args["action"] = json!("create");
    }

    let has_packet = args.get("context_packet").is_some();
    if has_packet && !args["context_packet"].is_object() {
        return Err(ToolError::InvalidArguments(
            bamboo_domain::ChildContextPacketError::Invalid.to_string(),
        ));
    }
    if has_packet
        && serde_json::to_vec(&args).map_or(true, |bytes| {
            bytes.len() > bamboo_domain::MAX_CHILD_PACKET_INPUT_BYTES
        })
    {
        return Err(ToolError::InvalidArguments(
            bamboo_domain::ChildContextPacketError::Budget.to_string(),
        ));
    }
    let report_args = matches!(
        args["view"].as_str(),
        Some("result_binding" | "typed_result" | "full_result")
    )
    .then(|| args.clone());
    let has_result_selectors = args.get("expected_child_created_at").is_some()
        || args.get("expected_assignment_sha256").is_some();
    let parsed: SubAgentArgs = serde_json::from_value(args).map_err(|error| {
        ToolError::InvalidArguments(if has_packet {
            bamboo_domain::ChildContextPacketError::Invalid.to_string()
        } else {
            format!("Invalid SubAgent args: {error}")
        })
    })?;

    Ok(ParsedSubAgentInvocation {
        parent_session_id,
        parsed,
        report_args,
        has_result_selectors,
    })
}

mod actions;
mod create;

struct CreateContext<'a> {
    parent_session_id: &'a str,
    ctx: &'a ToolCtx,
    compact: bool,
    launch_gate: Option<&'a LaunchGate>,
    draft_request: Option<(
        Arc<str>,
        serde_json::Value,
        &'a bamboo_domain::AdmissionGate,
    )>,
}

impl SubAgentArgs {
    // The production Root tool is a shared instance. Keep its synchronous
    // launch transactions sequential, including explicit `wait`, so a
    // failed same-child launch cannot roll back another call's wait.
    // Independent one-shot background creates retain concurrent fan-out;
    // resident reuse is gated because it can target an existing child.
    fn serializes_launch(&self) -> bool {
        match self {
            Self::Create(create) => {
                create.auto_run.unwrap_or(true)
                    && (create.wait.unwrap_or(false)
                        || create.lifecycle.as_deref() == Some("resident"))
            }
            Self::Update { auto_run, .. } => auto_run.unwrap_or(false),
            Self::Run { .. } | Self::Wait { .. } | Self::ContinueChat { .. } => true,
            Self::SendMessage { auto_run, .. } => auto_run.unwrap_or(true),
            _ => false,
        }
    }
}

impl SubAgentTool {
    fn invoke_inner<'a>(
        &'a self,
        call: NormalizedCall,
        ctx: ToolCtx,
        launch_gate: Option<Arc<LaunchGate>>,
        draft_assistant_message: Option<Arc<str>>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<ToolOutcome, ToolError>> + Send + 'a>,
    > {
        Box::pin(self.invoke_inner_async(call, ctx, launch_gate, draft_assistant_message))
    }

    fn invoke_cancel<'a>(
        &'a self,
        args: serde_json::Value,
        ctx: ToolCtx,
        projection: Option<Projection>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<ToolOutcome, ToolError>> + Send + 'a>,
    > {
        Box::pin(async move {
            let ParsedSubAgentInvocation {
                parent_session_id,
                parsed,
                ..
            } = match parse_subagent_invocation(args, &ctx) {
                Ok(parsed) => parsed,
                Err(error) => return facade::finish(projection, Err(error)),
            };
            // Keep the typed reason until the compact facade has selected a
            // bounded response. Legacy actions retain their existing errors.
            let reject = if projection == Some(Projection::Cancel) {
                facade::cancel_rejection
            } else {
                tool_error_from_child_session
            };
            let SubAgentArgs::Cancel { child_session_id } = parsed else {
                unreachable!("cancel route is selected only for normalized cancel args");
            };
            let parent = self
                .sessions
                .as_ref()
                .load_parent_session(parent_session_id)
                .await
                .map_err(reject)?;
            let result = child_session::cancel_child_action(
                self.sessions.as_ref(),
                &parent.id,
                child_session_id,
            )
            .await
            .map_err(reject)?;
            facade::finish(projection, tool_result(result).map(ToolOutcome::Completed))
        })
    }

    async fn launch_guard(&self, parent_id: &str) -> SynchronousLaunchGuard {
        let mutex = self
            .synchronous_launch_locks
            .entry(parent_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        // Construct the lease before awaiting the mutex so cancellation
        // of a queued invocation still releases an otherwise idle slot.
        let mut lease = SynchronousLaunchGuard {
            locks: self.synchronous_launch_locks.clone(),
            parent_id: parent_id.to_owned(),
            mutex,
            guard: None,
        };
        lease.guard = Some(lease.mutex.clone().lock_owned().await);

        lease
    }
    async fn invoke_inner_async(
        &self,
        call: NormalizedCall,
        ctx: ToolCtx,
        launch_gate: Option<Arc<LaunchGate>>,
        draft_assistant_message: Option<Arc<str>>,
    ) -> Result<ToolOutcome, ToolError> {
        if launch_gate.as_ref().is_some_and(|gate| gate.is_cancelled()) {
            return Err(tool_error_from_child_session(cancelled_launch_error()));
        }
        let compact = call.projection().is_some();
        let draft_request = draft_assistant_message
            .zip(launch_gate.as_ref())
            .zip(call.command())
            .map(|((message_id, gate), args)| {
                (message_id, canonical_idle_draft_args(args.clone()), &gate.0)
            });
        let ParsedSubAgentInvocation {
            parent_session_id,
            parsed,
            report_args,
            has_result_selectors,
        } = match call {
            NormalizedCall::Chat(message) => {
                ParsedSubAgentInvocation::member_message(message, &ctx)?
            }
            NormalizedCall::Command { args, .. } => parse_subagent_invocation(args, &ctx)?,
        };

        // `list_models` is read-only and session-independent.
        if let SubAgentArgs::ListModels = parsed {
            let Some(catalog) = self.catalog.as_ref() else {
                return Err(ToolError::execution(
                    "model catalog is not configured on this server",
                ));
            };
            let providers = catalog.list_models().await;
            return tool_result(json!({
            "default_provider": catalog.default_provider(),
            "providers": providers,
            "usage": "Pass create.model as 'provider:model' (or a bare model id to use the parent's provider).",
        }))
        .map(ToolOutcome::Completed);
        }

        // Inspection only needs the trusted current session id. A nested
        // child is also a direct parent of its own children, while the
        // lifecycle path below still loads the root session as before.

        if let SubAgentArgs::Get(request) = &parsed {
            return self
                .inspect(
                    request,
                    &ctx,
                    compact,
                    parent_session_id,
                    report_args,
                    has_result_selectors,
                )
                .await;
        }
        let parent = self
            .sessions
            .as_ref()
            .load_parent_session(parent_session_id)
            .await
            .map_err(tool_error_from_child_session)?;

        use bamboo_domain::session::tool_authority::TICKET_CREATOR_ROLE;
        if let SubAgentArgs::Create(create) = &parsed {
            let ticket_creator = create.subagent_type.as_deref() == Some(TICKET_CREATOR_ROLE);
            // A Project Manager works directly and delegates as a secondary
            // option. Restricting it to the ticket-creator role made the exposed
            // SubAgent unusable for every other corrected call; the role catalog
            // and the permission gate stay authoritative for what may run.
            if ticket_creator && (ctx.plan_read_only || parent.project_id_meta().is_none()) {
                return Err(ToolError::invalid_arguments(
                    "Ticket Creator requires a writable Project Session",
                ));
            }
        }

        let _launch_guard = if parsed.serializes_launch() {
            Some(self.launch_guard(&parent.id).await)
        } else {
            None
        };

        match parsed {
            SubAgentArgs::Create(request) => {
                self.create(
                    &parent,
                    request,
                    CreateContext {
                        ctx: &ctx,
                        parent_session_id,
                        launch_gate: launch_gate.as_deref(),
                        compact,
                        draft_request,
                    },
                )
                .await
            }
            SubAgentArgs::Wait {
                child_session_ids,
                wait_for,
            } => {
                self.wait(
                    &parent,
                    parent_session_id,
                    &ctx,
                    compact,
                    child_session_ids,
                    wait_for,
                )
                .await
            }
            SubAgentArgs::Get(_) => unreachable!("get returns before loading the root"),
            SubAgentArgs::Update {
                child_session_id,
                title,
                responsibility,
                prompt,
                subagent_type,
                reset_after_update,
                auto_run,
                model,
                reasoning_effort,
            } => {
                let model_ref_override = match model.as_deref() {
                    Some(spec) => Some(parse_model_spec(
                        spec,
                        &parent,
                        self.catalog
                            .as_ref()
                            .map(|catalog| catalog.default_provider()),
                    )?),
                    None => None,
                };
                let result = child_session::update_child_action(
                    self.sessions.as_ref(),
                    &parent.id,
                    child_session_id.clone(),
                    title,
                    responsibility,
                    prompt,
                    subagent_type,
                    reset_after_update,
                    model_ref_override,
                    reasoning_effort,
                    auto_run.unwrap_or(false),
                )
                .await
                .map_err(tool_error_from_child_session)?;

                let should_auto_run = auto_run.unwrap_or(false);
                if should_auto_run {
                    enqueue_child(
                        self.sessions.as_ref(),
                        &parent,
                        &child_session_id,
                        Some(ctx.tool_call_id.as_ref()),
                        launch_gate.as_deref(),
                    )
                    .await?;
                }

                if should_auto_run {
                    waiting_for_children_tool_result(result)
                } else {
                    tool_result(result)
                }
            }
            SubAgentArgs::Run {
                child_session_id,
                reset_to_last_user,
            } => {
                self.run(
                    &parent,
                    child_session_id,
                    reset_to_last_user,
                    &ctx,
                    launch_gate.as_deref(),
                )
                .await
            }
            SubAgentArgs::ContinueChat { target, message } => {
                let gate = launch_gate.as_deref().map(|gate| &gate.0);
                let receipt = child_session::send_background_chat_to_child(
                    self.sessions.as_ref(),
                    &parent,
                    target,
                    message,
                    ctx.tool_call_id.as_ref(),
                    gate,
                )
                .await
                .map_err(|error| match error {
                    ChildSessionError::NotFound(_)
                    | ChildSessionError::NotChildSession(_)
                    | ChildSessionError::NotChildOfParent { .. } => {
                        ToolError::InvalidArguments(facade::CHAT_TARGET_HINT.into())
                    }
                    other => tool_error_from_child_session(other),
                })?;
                tool_result(receipt)
            }
            SubAgentArgs::SendMessage {
                child_session_id,
                message,
                auto_run,
                interrupt_running,
            } => {
                let should_auto_run = auto_run.unwrap_or(true);
                let gate = launch_gate.as_deref().map(|gate| &gate.0);
                let result = child_session::send_message_to_child_action_with_gate(
                    self.sessions.as_ref(),
                    &parent,
                    child_session_id,
                    message,
                    auto_run,
                    interrupt_running,
                    Some(ctx.tool_call_id.as_ref()),
                    should_auto_run,
                    gate,
                )
                .await
                .map_err(tool_error_from_child_session)?;
                let queued = should_auto_run
                    && result.get("parent_wait_cleanup").is_none()
                    && result["parent_wait_registered"].as_bool() != Some(false)
                    && result
                        .get("status")
                        .and_then(|value| value.as_str())
                        .is_some_and(|status| status == "queued");
                if queued {
                    waiting_for_children_tool_result(result)
                } else {
                    tool_result(result)
                }
            }
            SubAgentArgs::Cancel { child_session_id } => {
                let result = child_session::cancel_child_action(
                    self.sessions.as_ref(),
                    &parent.id,
                    child_session_id,
                )
                .await
                .map_err(tool_error_from_child_session)?;
                tool_result(result)
            }
            SubAgentArgs::Delete { child_session_id } => {
                let result = child_session::delete_child_action(
                    self.sessions.as_ref(),
                    &parent.id,
                    child_session_id,
                )
                .await
                .map_err(tool_error_from_child_session)?;
                tool_result(result)
            }
            // Handled by the session-independent short-circuit above.
            SubAgentArgs::ListModels => unreachable!("list_models short-circuits earlier"),
        }
        .map(ToolOutcome::Completed)
    }
}

// ---------------------------------------------------------------------------
// Tests
//
// Pure unit tests for the framework-agnostic helpers live here. Integration
// tests that wire `SubAgentTool` to a real `ChildSessionAdapter` live in
// `bamboo-server` (`tools/sub_agent_tests.rs`), where the adapter + AppState
// types are available.
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parent_question_slot_preserves_the_first_answer_and_exact_replay() {
        use bamboo_agent_core::tools::{tool_result_requires_suspension, try_parse_agentic_result};
        use bamboo_domain::{
            session::{PendingQuestionSource, ToolCall},
            Message, ParentQuestion, ParentQuestionResolution, Session,
            PARENT_QUESTION_REQUEST_KEY, PARENT_QUESTION_RESOLUTION_KEY,
        };

        let root = Session::new("root", "model");
        let mut child = Session::new_child_of("member", &root, "model", "review");
        child.advance_child_launch_generation().unwrap();
        let question = "Which entry?";
        let answer = "private synthetic answer";
        let first = parent_question_result(&child, question).unwrap();
        assert!(tool_result_requires_suspension(&first));
        child.messages.push(Message::assistant(
            "",
            Some(vec![ToolCall::function(
                "ask",
                "SubAgent",
                json!({"intent":"ask_parent","message":question}).to_string(),
            )]),
        ));
        child.messages.push(Message::tool_result_with_status(
            "ask",
            format!("Clarification needed: {question}"),
            true,
        ));
        child.set_pending_question_with_source(
            "ask".into(),
            "SubAgent".into(),
            question.into(),
            vec![],
            true,
            PendingQuestionSource::DirectParent,
        );
        child.metadata.insert(
            "runtime.suspend_reason".into(),
            "awaiting_clarification".into(),
        );
        let request = ParentQuestion::issue_at(&root, &child, chrono::Utc::now()).unwrap();
        let resolution =
            ParentQuestionResolution::answered(&request, request.issued_at, answer).unwrap();
        child.metadata.insert(
            PARENT_QUESTION_REQUEST_KEY.into(),
            serde_json::to_string(&request).unwrap(),
        );
        child.metadata.insert(
            PARENT_QUESTION_RESOLUTION_KEY.into(),
            serde_json::to_string(&resolution).unwrap(),
        );
        child.pending_question = None;
        child.metadata.remove("runtime.suspend_reason");
        child.messages.last_mut().unwrap().content = answer.into();

        for (reuse, next) in [
            (false, question),
            (false, "Which date?"),
            (true, "Which bill?"),
        ] {
            if reuse {
                child.advance_child_launch_generation().unwrap();
            }
            let denied = parent_question_result(&child, next).unwrap();
            assert!(!denied.success);
            assert!(try_parse_agentic_result(&denied).is_none());
            assert!(!denied.result.contains(answer) && !denied.result.contains(next));
            assert!(denied.result.contains("missing"));
            assert_eq!(
                ParentQuestionResolution::from_child(&root, &child, &request.id).as_ref(),
                Some(&resolution)
            );
        }
        let fresh = Session::new_child_of("fresh", &root, "model", "review");
        assert!(tool_result_requires_suspension(
            &parent_question_result(&fresh, question).unwrap()
        ));
        for key in [PARENT_QUESTION_REQUEST_KEY, PARENT_QUESTION_RESOLUTION_KEY] {
            let mut damaged = child.clone();
            damaged.metadata.remove(key);
            assert!(!parent_question_result(&damaged, question).unwrap().success);
        }
    }

    #[test]
    fn partition_wait_targets_drops_only_known_terminal_ids() {
        let (targets, dropped) = partition_wait_targets(
            vec!["done".into(), "running".into(), "unknown".into()],
            &[("done".to_string(), "completed".to_string())],
        );
        assert_eq!(targets, vec!["running".to_string(), "unknown".to_string()]);
        assert_eq!(dropped, vec![("done".to_string(), "completed".to_string())]);

        // Index-less backend: nothing reported terminal → nothing filtered.
        let (targets, dropped) = partition_wait_targets(vec!["a".into(), "b".into()], &[]);
        assert_eq!(targets, vec!["a".to_string(), "b".to_string()]);
        assert!(dropped.is_empty());

        // Everything already finished → nothing left to wait on.
        let (targets, dropped) = partition_wait_targets(
            vec!["a".into(), "b".into()],
            &[
                ("a".to_string(), "completed".to_string()),
                ("b".to_string(), "error".to_string()),
            ],
        );
        assert!(targets.is_empty());
        assert_eq!(dropped.len(), 2);
    }

    #[test]
    fn wait_short_circuits_when_dropped_ids_satisfy_the_policy() {
        let completed = [("a".to_string(), "completed".to_string())];
        let errored = [("a".to_string(), "timeout".to_string())];

        // `all`: waiting on the remainder is equivalent — never short-circuit.
        assert!(!wait_already_satisfied_by_dropped(
            ChildWaitPolicy::All,
            &completed
        ));
        assert!(!wait_already_satisfied_by_dropped(
            ChildWaitPolicy::All,
            &errored
        ));

        // `any`: ANY terminal child satisfies the wait before it is armed.
        assert!(wait_already_satisfied_by_dropped(
            ChildWaitPolicy::Any,
            &completed
        ));
        assert!(!wait_already_satisfied_by_dropped(
            ChildWaitPolicy::Any,
            &[]
        ));

        // `first_error`: only an error-like terminal child short-circuits; a
        // completed one still waits on the remainder (all-complete fallback).
        assert!(wait_already_satisfied_by_dropped(
            ChildWaitPolicy::FirstError,
            &errored
        ));
        assert!(!wait_already_satisfied_by_dropped(
            ChildWaitPolicy::FirstError,
            &completed
        ));
    }

    #[test]
    fn normalize_title_accepts_legacy_description() {
        let title = normalize_title(None, "Search refs".to_string()).unwrap();
        assert_eq!(title, "Search refs");
    }

    #[test]
    fn normalize_title_prefers_title_over_description() {
        let title =
            normalize_title(Some("Real title".to_string()), "Legacy desc".to_string()).unwrap();
        assert_eq!(title, "Real title");
    }

    #[test]
    fn normalize_title_rejects_both_empty() {
        let err = normalize_title(None, "".to_string()).unwrap_err();
        assert!(matches!(err, ToolError::InvalidArguments(msg) if msg.contains("title")));
    }

    #[test]
    fn subagent_tool_fits_the_shared_root_and_child_prompt_budget() {
        let tool = json!({
            "type": "function",
            "function": {
                "name": "SubAgent",
                "description": subagent_tool_description(),
                "parameters": subagent_parameters_schema(),
            }
        });
        let bytes = serde_json::to_vec(&tool).unwrap().len();
        assert!(bytes <= 7680, "SubAgent definition grew to {bytes} bytes");
    }

    #[test]
    fn subagent_schema_advertises_the_actual_compact_logical_caller() {
        let schema = subagent_parameters_schema();
        assert!(schema.get("required").is_none());
        assert_eq!(schema["additionalProperties"], false);
        assert_eq!(
            schema["properties"]["intent"]["enum"],
            json!(["chat", "inspect", "control", "ask_parent", "wait"])
        );
        let actual: std::collections::BTreeSet<_> = schema["properties"]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            actual,
            std::collections::BTreeSet::from([
                "intent",
                "target",
                "role",
                "model",
                "reasoning_effort",
                "message",
                "reply_to",
                "until",
                "write_paths",
                "shared_brief",
                "max_total_secs",
            ])
        );
        assert_eq!(
            schema["properties"]["until"]["required"],
            json!(["conditions", "deadline_ms"])
        );
        assert_eq!(schema["properties"]["write_paths"]["maxItems"], 16);
        let limit = &schema["properties"]["max_total_secs"];
        assert_eq!(limit["type"], "integer");
        assert_eq!(limit["minimum"], 1);
        assert_eq!(limit["maximum"], u32::MAX);
        for physical_or_runtime in ["workspace", "worker_bin", "endpoint", "action", "auto_run"] {
            assert!(schema["properties"].get(physical_or_runtime).is_none());
        }
    }

    #[test]
    fn update_deserializes_explicit_model() {
        let parsed: SubAgentArgs = serde_json::from_value(json!({
            "action": "update",
            "child_session_id": "child-1",
            "model": "easycli:gpt-5.6-luna"
        }))
        .expect("valid update args");

        match parsed {
            SubAgentArgs::Update { model, .. } => {
                assert_eq!(model.as_deref(), Some("easycli:gpt-5.6-luna"));
            }
            other => panic!("expected update args, got {other:?}"),
        }
    }

    #[test]
    fn subagent_model_facing_capability_text_is_runtime_scoped() {
        let description = subagent_tool_description();
        assert!(description.contains("tools and permissions exposed to it by the runtime"));
        assert!(!description.contains("full toolset"));
        assert!(!description.contains("full agent"));

        let schema = subagent_parameters_schema();
        let label_description = schema["properties"]["role"]["description"]
            .as_str()
            .expect("role description");
        assert!(label_description.contains("runtime exposes to the child"));
        for role in ["explorer", "implementer", "reviewer"] {
            assert!(label_description.contains(role));
        }
        assert!(label_description.contains("no builtin role is implicitly selected"));
        assert!(!label_description.contains("full agent"));
    }

    // ---- parse_model_spec ----

    fn parent_session(
        model_ref: Option<bamboo_domain::ProviderModelRef>,
    ) -> bamboo_agent_core::Session {
        let mut session = bamboo_agent_core::Session::new("p1", "gpt-test");
        session.model_ref = model_ref;
        session
    }

    #[test]
    fn model_spec_provider_colon_model_is_explicit() {
        let parent = parent_session(None);
        let r = parse_model_spec("anthropic:claude-sonnet-4-6", &parent, None).unwrap();
        assert_eq!(r.provider, "anthropic");
        assert_eq!(r.model, "claude-sonnet-4-6");
    }

    #[test]
    fn model_spec_bare_inherits_parent_provider() {
        let parent = parent_session(Some(bamboo_domain::ProviderModelRef::new(
            "openai", "gpt-test",
        )));
        let r = parse_model_spec("o4-mini", &parent, Some("anthropic".to_string())).unwrap();
        assert_eq!(r.provider, "openai"); // parent wins over default
        assert_eq!(r.model, "o4-mini");
    }

    #[test]
    fn model_spec_bare_falls_back_to_default_provider() {
        let parent = parent_session(None);
        let r =
            parse_model_spec("claude-haiku-4-5", &parent, Some("anthropic".to_string())).unwrap();
        assert_eq!(r.provider, "anthropic");
    }

    #[test]
    fn model_spec_bare_without_any_provider_errors() {
        let parent = parent_session(None);
        let err = parse_model_spec("mystery-model", &parent, None).unwrap_err();
        assert!(matches!(err, ToolError::InvalidArguments(msg) if msg.contains("provider")));
    }

    #[test]
    fn model_spec_rejects_malformed() {
        let parent = parent_session(None);
        assert!(parse_model_spec("  ", &parent, None).is_err());
        assert!(parse_model_spec("anthropic:", &parent, None).is_err());
        assert!(parse_model_spec(":model", &parent, None).is_err());
    }
}
