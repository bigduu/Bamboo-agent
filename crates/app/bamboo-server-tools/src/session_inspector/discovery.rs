//! Bounded Session discovery over an installed Host authority adapter.
//!
//! A cursor locates a page; it never grants access. The compatibility adapter
//! below uses the existing Supervisor relationship readers. Other callers need
//! an explicitly installed adapter with equivalent final-read authorization.

use std::sync::Arc;

use async_trait::async_trait;
use bamboo_agent_core::tools::{ExecutingSupervisorObservation, ToolCtx, ToolError};
use bamboo_domain::{
    ProjectId, Role, Session, SessionCallerReference, Storage, SupervisorCurrentUserTarget,
    SupervisorReference, TaskItemStatus,
};
use bamboo_engine::ticket_runtime::{
    links::{supervisor_link, TicketLink, TicketSource},
    TICKET_DISPATCH_KEY,
};
use bamboo_orchestration::worker_matching::{assess, Route, WorkerMatch};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const MAX_DIRECTORY_PAGE_SIZE: usize = 20;
pub const MAX_PROGRESS_EXCERPT_CHARS: usize = 8_000;
const MAX_QUERY_BYTES: usize = 128;
pub(super) const MAX_CURSOR_BYTES: usize = 4_096;

#[derive(Debug, Clone, Default)]
pub struct AuthorizedSessionListRequest {
    pub query: Option<String>,
    pub limit: Option<usize>,
    pub cursor: Option<String>,
}

impl AuthorizedSessionListRequest {
    pub fn validate(&self) -> Result<(), ToolError> {
        if self
            .limit
            .is_some_and(|limit| !(1..=MAX_DIRECTORY_PAGE_SIZE).contains(&limit))
        {
            return Err(arguments("list limit must be between 1 and 20"));
        }
        if self
            .query
            .as_ref()
            .is_some_and(|query| query.len() > MAX_QUERY_BYTES)
            || self
                .cursor
                .as_ref()
                .is_some_and(|cursor| cursor.len() > MAX_CURSOR_BYTES)
        {
            return Err(arguments("list query or cursor exceeds its bound"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct AuthorizedSessionInspectRequest {
    pub session_id: String,
    pub max_chars: Option<usize>,
}

impl AuthorizedSessionInspectRequest {
    pub fn validate(&self) -> Result<(), ToolError> {
        bamboo_domain::validate_supervisor_target_id(&self.session_id).map_err(arguments)?;
        if self
            .max_chars
            .is_some_and(|limit| !(1..=MAX_PROGRESS_EXCERPT_CHARS).contains(&limit))
        {
            return Err(arguments("inspect max_chars must be between 1 and 8000"));
        }
        Ok(())
    }
}

/// An already authorized metadata observation, not a reusable read/write grant.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuthorizedSessionTarget {
    pub session_id: String,
    pub project_id: Option<ProjectId>,
    pub created_at: DateTime<Utc>,
    pub metadata_version: u64,
    pub link_revision: u64,
    /// Host scopes have no Supervisor link. Their link_revision is zero and
    /// this field records the explicitly installed Host authorization revision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization_revision: Option<u64>,
    /// Canonical target selection for a later management intent, not a grant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_user_target: Option<SupervisorCurrentUserTarget>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AuthorizedSessionPage {
    pub caller_session_id: String,
    pub scope_revision: u64,
    pub sessions: Vec<AuthorizedSessionTarget>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct PersistedTaskCounts {
    pub pending: usize,
    pub in_progress: usize,
    pub completed: usize,
    pub blocked: usize,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct VisibleAssistantExcerpt {
    pub message_id: Option<String>,
    pub content: String,
    pub truncated: bool,
}

/// Session-scoped persisted evidence. It does not attest an active owner, a
/// particular accepted input's output, or successful task completion.
#[derive(Debug, Serialize, Deserialize)]
pub struct SessionProgressObservation {
    pub session_id: String,
    pub project_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub source_updated_at: DateTime<Utc>,
    pub observed_at: DateTime<Utc>,
    pub metadata_version: u64,
    pub scope_revision: u64,
    pub title: String,
    pub last_persisted_status: String,
    pub has_pending_question: bool,
    pub task_counts: PersistedTaskCounts,
    pub latest_visible_assistant_excerpt: Option<VisibleAssistantExcerpt>,
    pub status_is_live: bool,
    pub input_specific: bool,
    pub completion_verified: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orchestration: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ticket_link: Option<TicketLink>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_match: Option<WorkerMatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intervention: Option<bamboo_orchestration::supervision::Intervention>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub followup_blocker: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_user_target: Option<SupervisorCurrentUserTarget>,
}

/// One role-neutral capability surface. Hosts install an adapter; neither the
/// caller's role/title nor model arguments can select or manufacture a grant.
#[async_trait]
pub trait SessionDiscoveryPort: Send + Sync {
    async fn list(
        &self,
        ctx: &ToolCtx,
        request: AuthorizedSessionListRequest,
    ) -> Result<AuthorizedSessionPage, ToolError>;

    async fn inspect(
        &self,
        ctx: &ToolCtx,
        request: AuthorizedSessionInspectRequest,
    ) -> Result<SessionProgressObservation, ToolError>;
}

pub struct SupervisorSessionDiscovery {
    storage: Arc<dyn Storage>,
    tickets: TicketSource,
}

impl SupervisorSessionDiscovery {
    pub fn new(storage: Arc<dyn Storage>) -> Self {
        Self::with_tickets(storage, TicketSource::new())
    }

    pub(super) fn with_tickets(storage: Arc<dyn Storage>, tickets: TicketSource) -> Self {
        Self { storage, tickets }
    }

    async fn caller(&self, ctx: &ToolCtx) -> Result<CallerSnapshot, ToolError> {
        let id = ctx.session_id().ok_or_else(authority_required)?;
        let observation = ctx
            .executing_supervisor_for(id)
            .ok_or_else(authority_required)?;
        let reference = observation.supervisor_reference();
        let session = self
            .storage
            .load_execution_admission_snapshot(id)
            .await
            .map_err(authority_unavailable)?
            .ok_or_else(authority_required)?;
        if ExecutingSupervisorObservation::capture_from_executing_session(&session)
            != Some(observation)
        {
            return Err(authority_required());
        }
        let scope = self
            .storage
            .inspect_supervisor_current_user_scope(&reference)
            .await
            .map_err(authority_unavailable)?;
        if scope.created_at != session.created_at
            || Some(scope.orchestration_revision) != session.supervisor_orchestration_revision()
        {
            return Err(authority_required());
        }
        let original = ctx
            .executing_caller_for(id)
            .ok_or_else(authority_required)?;
        if !original.matches_session(&session) {
            return Err(authority_required());
        }
        let original_caller_sha256 = Some(caller_fingerprint(original)?);
        let state = session.supervisor_management.clone();
        if let Some(state) = &state {
            state
                .validate(reference.incarnation_id)
                .map_err(authority_unavailable)?;
        }
        Ok(CallerSnapshot {
            binding: CallerBinding {
                reference,
                created_at: session.created_at,
                tool_revision: session.root_tool_authority_revision,
                business_revision: scope.orchestration_revision,
                session_version: session.session_version,
                scope_revision: state.as_ref().map_or(0, |state| state.revision),
                original_caller_sha256,
            },
        })
    }

    async fn unchanged(&self, ctx: &ToolCtx, binding: &CallerBinding) -> Result<(), ToolError> {
        if self.caller(ctx).await?.binding != *binding {
            return Err(stale(
                "caller or scope changed during discovery; start a new page",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CallerBinding {
    reference: SupervisorReference,
    created_at: DateTime<Utc>,
    tool_revision: u64,
    business_revision: u64,
    session_version: Option<u32>,
    scope_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    original_caller_sha256: Option<String>,
}

struct CallerSnapshot {
    binding: CallerBinding,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DirectoryCursor {
    version: u8,
    caller: CallerBinding,
    query: Option<String>,
    limit: usize,
    after: String,
}

#[async_trait]
impl SessionDiscoveryPort for SupervisorSessionDiscovery {
    async fn list(
        &self,
        ctx: &ToolCtx,
        request: AuthorizedSessionListRequest,
    ) -> Result<AuthorizedSessionPage, ToolError> {
        request.validate()?;
        let caller = self.caller(ctx).await?;
        let query = request
            .query
            .as_deref()
            .map(str::trim)
            .filter(|query| !query.is_empty())
            .map(str::to_lowercase);
        let limit = request.limit.unwrap_or(MAX_DIRECTORY_PAGE_SIZE);
        let after = request
            .cursor
            .as_ref()
            .map(|value| {
                let cursor: DirectoryCursor = serde_json::from_str(value)
                    .map_err(|_| arguments("malformed authorized Session cursor"))?;
                if cursor.version != 2
                    || cursor.caller != caller.binding
                    || cursor.query != query
                    || cursor.limit != limit
                {
                    return Err(stale(
                        "cursor caller, scope or query changed; start a new page",
                    ));
                }
                bamboo_domain::validate_supervisor_target_id(&cursor.after).map_err(arguments)?;
                Ok(cursor.after)
            })
            .transpose()?;

        let page = self
            .storage
            .list_supervisor_current_user_targets(
                &caller.binding.reference,
                query.as_deref(),
                after.as_deref(),
                limit,
            )
            .await
            .map_err(authority_unavailable)?;
        if page.scope.supervisor != caller.binding.reference
            || page.scope.created_at != caller.binding.created_at
            || page.scope.orchestration_revision != caller.binding.business_revision
            || page.scope.legacy_state_revision != caller.binding.scope_revision
        {
            return Err(stale("canonical Supervisor directory caller changed"));
        }
        let sessions = page
            .targets
            .into_iter()
            .map(|target| AuthorizedSessionTarget {
                session_id: target.session_id.clone(),
                project_id: target.project_id.clone(),
                created_at: target.created_at,
                metadata_version: target.metadata_version,
                link_revision: 0,
                authorization_revision: Some(page.scope.orchestration_revision),
                current_user_target: Some(target),
            })
            .collect();
        self.unchanged(ctx, &caller.binding).await?;
        let next_cursor = if let Some(after) = page.next_after {
            Some(
                serde_json::to_string(&DirectoryCursor {
                    version: 2,
                    caller: caller.binding.clone(),
                    query,
                    limit,
                    after,
                })
                .map_err(authority_unavailable)?,
            )
        } else {
            None
        };
        Ok(AuthorizedSessionPage {
            caller_session_id: caller.binding.reference.session_id,
            scope_revision: caller.binding.scope_revision,
            sessions,
            next_cursor,
        })
    }

    async fn inspect(
        &self,
        ctx: &ToolCtx,
        request: AuthorizedSessionInspectRequest,
    ) -> Result<SessionProgressObservation, ToolError> {
        request.validate()?;
        let caller = self.caller(ctx).await?;
        // History and the followup selector must describe the same protected
        // target lifetime. Two separate reads can pair old progress with a
        // deleted/recreated Session's new selector.
        let (session, target) = if request.session_id == caller.binding.reference.session_id {
            let own = self
                .storage
                .load_supervisor_managed_session(&caller.binding.reference, &request.session_id)
                .await
                .map_err(authority_unavailable)?
                .ok_or_else(|| authority_unavailable("canonical caller is unavailable"))?;
            (own, None)
        } else {
            let (session, target) = self
                .storage
                .load_supervisor_current_user_observed_session(
                    &caller.binding.reference,
                    &request.session_id,
                )
                .await
                .map_err(authority_unavailable)?;
            (session, Some(target))
        };
        self.unchanged(ctx, &caller.binding).await?;
        let mut result = progress_observation(
            &session,
            caller.binding.scope_revision,
            request.max_chars.unwrap_or(2_000),
        );
        result.orchestration = if target.is_none() {
            Some(bamboo_engine::session_app::delivery::snapshot(&session).await)
        } else {
            bamboo_orchestration::status::bounded_wait(&session, result.observed_at)
        };
        if session.metadata.contains_key(TICKET_DISPATCH_KEY) {
            result.followup_blocker = Some("tracked_work".into());
            result.ticket_link =
                supervisor_link(&self.tickets, &caller.binding.reference, &session);
        }
        if target.is_some() {
            // This is persisted history, not a live idle check or an implicit
            // invitation to reuse user-opened Sessions.
            let route = if result.followup_blocker.is_some() {
                Route::InspectTicket
            } else if session
                .metadata
                .get("session.origin.v1")
                .is_some_and(|s| s == "supervisor_created")
                && session.kind == bamboo_domain::SessionKind::Root
                && !session
                    .agent_runtime_state
                    .as_ref()
                    .is_some_and(|s| s.last_human_input.is_some())
            {
                Route::VerifyOwner
            } else {
                Route::OutsideScope
            };
            result.worker_match = Some(assess(&session, route, None, None));
            result.intervention = bamboo_orchestration::supervision::intervention(
                &session,
                Default::default(),
                Utc::now(),
            );
        }
        result.current_user_target = target;
        Ok(result)
    }
}

pub(super) fn progress_observation(
    session: &Session,
    scope_revision: u64,
    max_chars: usize,
) -> SessionProgressObservation {
    let mut task_counts = PersistedTaskCounts::default();
    if let Some(list) = &session.task_list {
        for task in &list.items {
            match task.status {
                TaskItemStatus::Pending => task_counts.pending += 1,
                TaskItemStatus::InProgress => task_counts.in_progress += 1,
                TaskItemStatus::Completed => task_counts.completed += 1,
                TaskItemStatus::Blocked => task_counts.blocked += 1,
            }
        }
    }
    let latest_visible_assistant_excerpt = session
        .messages
        .iter()
        .rev()
        .find(|message| {
            message.role == Role::Assistant
                && !message.content.trim().is_empty()
                && !message.metadata.as_ref().is_some_and(|metadata| {
                    metadata
                        .get("hidden_from_ui")
                        .and_then(serde_json::Value::as_bool)
                        == Some(true)
                })
        })
        .map(|message| VisibleAssistantExcerpt {
            message_id: (message.id.len() <= 256).then(|| message.id.clone()),
            content: message.content.chars().take(max_chars).collect(),
            truncated: message.content.chars().count() > max_chars,
        });
    let last_persisted_status = match session.last_run_status().as_deref() {
        Some("pending") => "pending",
        Some("running") => "running",
        Some("completed") => "completed",
        Some("error") => "error",
        Some("cancelled") => "cancelled",
        Some("suspended") => "suspended",
        Some("skipped") => "skipped",
        Some("timeout") => "timeout",
        _ => "unknown",
    };
    SessionProgressObservation {
        session_id: session.id.clone(),
        project_id: session.project_id_meta(),
        created_at: session.created_at,
        source_updated_at: session.updated_at,
        observed_at: Utc::now(),
        metadata_version: session.metadata_version,
        scope_revision,
        title: session.title.chars().take(256).collect(),
        last_persisted_status: last_persisted_status.into(),
        has_pending_question: session.has_pending_question(),
        task_counts,
        latest_visible_assistant_excerpt,
        status_is_live: false,
        input_specific: false,
        completion_verified: false,
        // Bounded metadata rights do not grant task IDs, wait targets, or checkout access.
        orchestration: None,
        ticket_link: None,
        worker_match: None,
        intervention: None,
        followup_blocker: None,
        current_user_target: None,
    }
}

pub(super) fn caller_fingerprint(caller: &SessionCallerReference) -> Result<String, ToolError> {
    // Includes the complete original conversation-reset state without putting
    // its bounded receipt ledger or caller workspace bytes into model context.
    let bytes = serde_json::to_vec(caller).map_err(authority_unavailable)?;
    Ok(hex::encode(Sha256::digest(bytes)))
}

pub(super) fn arguments(message: impl std::fmt::Display) -> ToolError {
    ToolError::InvalidArguments(format!("session_discovery_invalid_request: {message}"))
}
pub(super) fn authority_required() -> ToolError {
    ToolError::Execution(
        "session_discovery_authority_required: original authorized caller identity is required"
            .into(),
    )
}
pub(super) fn authority_unavailable(message: impl std::fmt::Display) -> ToolError {
    ToolError::Execution(format!(
        "session_discovery_authority_unavailable: {message}"
    ))
}
pub(super) fn stale(message: &str) -> ToolError {
    ToolError::Execution(format!("session_discovery_cursor_stale: {message}"))
}
