use serde::{Deserialize, Serialize};

use bamboo_domain::reasoning::ReasoningEffort;
use bamboo_domain::{ProviderModelRef, RootThinkingMode};
use bamboo_engine::config::GoldConfig;
use bamboo_storage::{SessionIndexEntry, SessionPlacement};

use bamboo_engine::model_config_helper::parse_session_gold_config;

/// What a session is doing right now, as far as an observer can tell.
///
/// `is_running` alone is the runner's own liveness, and a Root **yields** while
/// it waits for delegated children or a background shell. During those windows
/// no runner is executing, so `is_running` reads `false` even though real work is
/// in flight — clients then have nothing to distinguish "waiting" from
/// "finished", and the last message (often a tool call) becomes the only signal.
///
/// This label is a *derived* observation for presentation. It never grants
/// control authority, and it deliberately reports a wait rather than an outcome:
/// only `last_run_status` decides that a run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionActivity {
    /// A runner is executing this session right now.
    Running,
    /// Yielded while delegated children execute, including the gap between the
    /// last child finishing and this Root resuming.
    WaitingChildren,
    /// Yielded while a background shell executes; its result resumes the run.
    WaitingBash,
    /// Blocked on the user (a pending question).
    WaitingUser,
    /// The last run reached a terminal status.
    Terminal,
    /// Nothing in flight and no terminal status recorded.
    Idle,
}

impl SessionActivity {
    /// Precedence, strongest evidence first.
    ///
    /// A live runner outranks everything it contradicts. A pending question is a
    /// wait the user must break, so it outranks the delegation mirrors — a Root
    /// that yielded *and* has a question is waiting on the user. A terminal
    /// `last_run_status` outranks the wait mirrors, so a wait that outlived its
    /// run can never keep a finished session looking busy; that is the same rule
    /// the execution reducer applies client-side.
    pub(crate) fn derive(
        is_running: bool,
        has_pending_question: bool,
        last_run_status: Option<&str>,
        running_child_count: u32,
        waiting_for_children: bool,
        waiting_for_bash: bool,
    ) -> Self {
        if is_running {
            return Self::Running;
        }
        if has_pending_question {
            return Self::WaitingUser;
        }
        if matches!(
            last_run_status,
            Some("completed" | "error" | "failed" | "timeout" | "cancelled" | "skipped")
        ) {
            return Self::Terminal;
        }
        // A counted running child is fresher than the persisted wait: it covers
        // the delegation itself, while the mirror also covers the gap after the
        // last child stops and before this Root's runner resumes.
        if running_child_count > 0 || waiting_for_children {
            return Self::WaitingChildren;
        }
        if waiting_for_bash {
            return Self::WaitingBash;
        }
        Self::Idle
    }
}

/// Minimal public workflow lifecycle identity. Durable activation metadata also
/// contains the immutable arguments, context fingerprint and dynamic provider
/// output used by the runtime; none of those payloads belong in a session
/// summary response.
#[derive(Debug, Serialize)]
pub struct SessionActiveWorkflow {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub source: bamboo_skills::WorkflowSource,
    pub revision: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    pub kind: bamboo_skills::WorkflowKind,
    pub invoked_by: bamboo_skills::WorkflowInvokedBy,
    pub activated_at: chrono::DateTime<chrono::Utc>,
    pub status: bamboo_skills::WorkflowActivationStatus,
}

impl SessionActiveWorkflow {
    pub fn from_active(
        active: bamboo_skills::ActiveWorkflow,
        catalog_entry: Option<&bamboo_skills::WorkflowCatalogEntry>,
    ) -> Self {
        Self {
            id: active.id,
            name: catalog_entry.map(|entry| entry.name.clone()),
            source: active.source,
            revision: active.revision,
            version: catalog_entry.map(|entry| entry.version.clone()),
            kind: active.kind,
            invoked_by: active.invoked_by,
            activated_at: active.activated_at,
            status: active.status,
        }
    }
}

/// Deserialize an explicitly-present nullable Project id while preserving the
/// distinction between an absent field (`None`, no-op) and JSON `null`
/// (`Some(None)`, explicit unassign).
fn deserialize_project_reassignment<'de, D>(
    deserializer: D,
) -> Result<Option<Option<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer).map(Some)
}

/// Preserve explicit JSON null for PATCH fields where presence matters.
fn deserialize_present_json_value<'de, D>(
    deserializer: D,
) -> Result<Option<serde_json::Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    serde_json::Value::deserialize(deserializer).map(Some)
}

#[derive(Debug, Serialize)]
pub struct SessionSummary {
    pub id: String,
    /// Authoritative detail-only assessment; absent index/list data is not a
    /// reason to disable a legacy session.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_compatibility: Option<bamboo_domain::SessionCompatibilityReport>,
    /// Detail-only observation for offering an explicit interrupted resume.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume_interrupted: Option<bool>,
    /// Present on detail reads when the Host can retarget this conversation between requests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_model_selection: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chat_transport: Option<&'static str>,
    #[serde(default)]
    pub project_id: Option<bamboo_domain::ProjectId>,
    pub category: Option<String>,
    pub kind: bamboo_agent_core::SessionKind,
    pub title: String,
    pub title_version: u64,
    pub title_generated: bool,
    pub pinned: bool,
    pub parent_session_id: Option<String>,
    pub root_session_id: String,
    pub spawn_depth: u32,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_ref: Option<ProviderModelRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<ReasoningEffort>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_schedule_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_run_id: Option<String>,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub updated_at: chrono::DateTime<chrono::Utc>,
    pub last_activity_at: chrono::DateTime<chrono::Utc>,
    pub message_count: usize,
    pub has_attachments: bool,
    pub is_running: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_error: Option<String>,
    /// Detail-only receipt from the same canonical Session/error/run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_diagnostic: Option<bamboo_domain::LlmRequestDiagnostic>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_usage: Option<bamboo_agent_core::TokenBudgetUsage>,
    /// Creation provenance only. Current management or a Ticket assignment
    /// cannot be inferred from this presentation hint.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_origin: Option<&'static str>,
    /// SubAgent profile id mirrored from `session.metadata["subagent_type"]`.
    /// Allows the frontend to render role badges on child-session lists
    /// without loading every session.json. Always `None` for root sessions
    /// and for legacy children created before this field was introduced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent_type: Option<String>,
    /// Child lifecycle mirrored from `session.metadata["lifecycle"]`:
    /// `"resident"` for a reusable resident agent, else absent (one-shot).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<String>,
    /// For a resident agent, the stable reuse key mirrored from
    /// `session.metadata["resident_name"]` (so the frontend can group residents).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resident_name: Option<String>,
    /// Whether the session currently has a pending question awaiting user response.
    /// Sourced from `SessionIndexEntry.has_pending_question` for list endpoints
    /// and from `session.has_pending_question()` for detail endpoints.
    #[serde(default)]
    pub has_pending_question: bool,
    /// Active plan mode runtime state mirrored into the lightweight session summary.
    /// Lets the frontend render plan-mode UI without loading full session history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_mode: Option<bamboo_domain::PlanModeState>,
    /// Public-safe durable workflow identity restored from the authoritative
    /// session metadata. List rows intentionally leave this empty; the detail
    /// endpoint hydrates it from `session.json` so browser refreshes do not
    /// depend on an already-consumed account-feed event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_workflow: Option<SessionActiveWorkflow>,
    /// Durable Root tool authority. Session detail sets this from the
    /// authoritative record; index-only list rows omit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_orchestration_only: Option<bool>,
    /// Detail-only projection from durable Root authority, not the list index.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_mode: Option<RootThinkingMode>,
    /// The Root-mode CAS epoch, lifetime token and tool revision are detail-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_mode_transition_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_mode_birth_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_tool_authority_revision: Option<u64>,
    /// Number of child sessions currently running under this session.
    /// Computed dynamically at query time by scanning running sessions.
    #[serde(default)]
    pub running_child_count: u32,
    /// Derived presentation label answering "what is this session doing now?".
    /// `is_running` alone cannot express a yielded run, so this is the field
    /// clients should prefer over inferring liveness from `is_running` plus
    /// `last_run_status`. It carries no control authority.
    pub activity: SessionActivity,
    /// Persisted wait discriminants, kept only so [`Self::refresh_activity`] can
    /// re-derive after `running_child_count` is computed. Clients read `activity`,
    /// never these raw runtime mirrors.
    #[serde(skip)]
    wait_for_children: bool,
    #[serde(skip)]
    wait_for_bash: bool,
    /// Total number of child sessions in this root session's flattened tree.
    ///
    /// This lets list clients render an expansion affordance without eagerly
    /// loading every child summary. Child sessions report zero.
    #[serde(default)]
    pub subagent_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gold_config: Option<GoldConfig>,
    /// Compatibility indicator for clients that predate typed permission
    /// modes. It is true for both Bypass and Auto.
    #[serde(default)]
    pub bypass_permissions: bool,
    /// First-class session permission mode. Unlike the compatibility boolean,
    /// this distinguishes legacy Bypass from zero-prompt Auto.
    #[serde(default)]
    pub permission_mode: bamboo_domain::SessionPermissionMode,
    /// Independent Sessions dispatched by this Supervisor inherit its mode.
    /// List entries are hints; detail confirms the durable Supervisor identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor_dispatch_inherits_permission_mode: Option<bool>,
    /// An index hint to refresh the Supervisor's permission detail. Use the
    /// exact ETag encoding to preserve revisions beyond JS's safe integer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor_permission_etag: Option<String>,
    /// Which machine this session's agent runs on (deployment kind + host).
    /// Always present: a session with no stamped placement (root sessions,
    /// local children, legacy rows) defaults to this backend's own local host,
    /// so the frontend can always render a "machine" badge.
    pub placement: SessionPlacement,
}

impl SessionSummary {
    /// Common HTTP presentation only; Domain owns the compatibility decision.
    pub(crate) fn execution_conflict(
        session: &bamboo_domain::Session,
    ) -> Option<actix_web::HttpResponse> {
        let error = session.check_execution_compatibility().err()?;
        Some(actix_web::HttpResponse::Conflict().json(serde_json::json!({
            "error": {"type":"api_error", "code":"session_execution_incompatible", "message":error.to_string()},
            "session_id":session.id,
            "compatibility":error.compatibility,
        })))
    }

    pub(crate) fn from_entry(entry: SessionIndexEntry, is_running: bool) -> Self {
        let project_id = entry.project_id.as_deref().and_then(|raw| {
            raw.trim()
                .parse::<bamboo_domain::ProjectId>()
                .map_err(|error| {
                    tracing::warn!(
                        session_id = %entry.id,
                        %error,
                        "ignoring malformed legacy Project id in session index"
                    );
                })
                .ok()
        });
        let permission_mode = if entry.permission_mode
            == bamboo_domain::SessionPermissionMode::Default
            && entry.bypass_permissions
        {
            // Old index rows only carried the boolean. Interpret that bounded
            // legacy representation as Bypass, never as Auto.
            bamboo_domain::SessionPermissionMode::Bypass
        } else {
            entry.permission_mode
        };
        let supervisor_dispatch_inherits_permission_mode = (entry.kind
            == bamboo_domain::SessionKind::Root
            && entry.id == bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID)
            .then_some(true);
        let wait_for_children = entry.waiting_for_children;
        let wait_for_bash = entry.waiting_for_bash;
        let worker_origin = match (
            entry.kind,
            entry.parent_session_id.as_ref(),
            entry.session_origin.as_deref(),
        ) {
            (bamboo_domain::SessionKind::Root, None, Some("supervisor_created")) => {
                Some("supervisor")
            }
            (
                bamboo_domain::SessionKind::Root,
                None,
                Some(bamboo_orchestration::managed_session::project_worker::WORKER_ORIGIN),
            ) => Some("project_manager"),
            _ => None,
        };
        let mut summary = Self {
            worker_origin,
            id: entry.id,
            execution_compatibility: None,
            resume_interrupted: None,
            live_model_selection: None,
            chat_transport: entry
                .rel_path
                .starts_with("local-chats/")
                .then_some("local-jsonl"),
            project_id,
            category: entry
                .category
                .filter(|_| entry.kind == bamboo_agent_core::SessionKind::Root),
            kind: entry.kind,
            title: entry.title,
            title_version: entry.title_version,
            title_generated: entry.title_generated,
            pinned: entry.pinned,
            parent_session_id: entry.parent_session_id,
            root_session_id: entry.root_session_id,
            spawn_depth: entry.spawn_depth,
            model: entry.model,
            model_ref: entry.model_ref,
            provider: None,
            reasoning_effort: entry.reasoning_effort,
            workspace_path: entry.workspace_path,
            created_by_schedule_id: entry.created_by_schedule_id,
            schedule_run_id: entry.schedule_run_id,
            created_at: entry.created_at,
            updated_at: entry.updated_at,
            last_activity_at: entry.last_activity_at,
            message_count: entry.message_count,
            has_attachments: entry.has_attachments,
            is_running,
            last_run_status: entry.last_run_status,
            last_run_error: entry.last_run_error,
            last_run_diagnostic: None,
            token_usage: entry.token_usage,
            subagent_type: entry.subagent_type,
            lifecycle: entry.lifecycle,
            resident_name: entry.resident_name,
            has_pending_question: entry.has_pending_question,
            plan_mode: entry.plan_mode,
            active_workflow: None,
            root_orchestration_only: None,
            thinking_mode: None,
            root_mode_transition_epoch: None,
            root_mode_birth_token: None,
            root_tool_authority_revision: None,
            running_child_count: 0,
            // Derived from the fields just moved in; callers that add their own
            // `running_child_count` call `refresh_activity()` afterwards.
            activity: SessionActivity::Idle,
            wait_for_children,
            wait_for_bash,
            subagent_count: 0,
            gold_config: parse_session_gold_config(entry.gold_config_json.as_deref()),
            bypass_permissions: entry.bypass_permissions
                || permission_mode != bamboo_domain::SessionPermissionMode::Default,
            permission_mode,
            supervisor_dispatch_inherits_permission_mode,
            supervisor_permission_etag: entry
                .supervisor_profile_revision
                .map(|revision| format!("\"{revision}\"")),
            placement: entry.placement.unwrap_or_else(local_placement),
        };
        summary.refresh_activity();
        summary
    }

    /// Re-derive [`Self::activity`] from this summary's own observed fields.
    ///
    /// Call after assigning `running_child_count` (or any other input), so the
    /// label always agrees with the row it travels with.
    pub(crate) fn refresh_activity(&mut self) {
        self.activity = SessionActivity::derive(
            self.is_running,
            self.has_pending_question,
            self.last_run_status.as_deref(),
            self.running_child_count,
            self.wait_for_children,
            self.wait_for_bash,
        );
    }

    /// Use the same durable Session for each persisted activity input on detail reads.
    pub(crate) fn adopt_activity_waits(&mut self, session: &bamboo_domain::Session) {
        self.has_pending_question = session.has_pending_question();
        self.last_run_status = session
            .last_run_status()
            .filter(|value| !value.trim().is_empty());
        (self.wait_for_children, self.wait_for_bash) = session.persisted_wait_presence();
        self.refresh_activity();
    }
}

/// The default placement for a session that was never stamped: this backend's
/// own machine, deployment kind `"local"`. Covers root sessions, local children,
/// and legacy rows so the frontend always has a machine to display.
pub(crate) fn local_placement() -> SessionPlacement {
    SessionPlacement {
        kind: "local".to_string(),
        host: bamboo_config::local_hostname().to_string(),
    }
}

/// Query parameters for `GET /api/v1/sessions`.
///
/// All fields are optional so existing clients that omit them stay working: the
/// server applies a bounded default page instead of materializing every session
/// (the index grows without limit as session count grows forever — #252).
#[derive(Debug, Default, Deserialize)]
pub struct ListSessionsQuery {
    /// Page size. Server-clamped to `1..=MAX_SESSIONS_PAGE`; omitted → the
    /// server default page size (never unbounded).
    #[serde(default)]
    pub limit: Option<usize>,
    /// Number of (newest-first) sessions to skip before this page. Omitted → 0.
    #[serde(default)]
    pub offset: Option<usize>,
    /// Optional session-kind filter, applied before pagination.
    #[serde(default)]
    pub kind: Option<bamboo_agent_core::SessionKind>,
    /// Optional flattened tree-root filter, applied before pagination.
    #[serde(default)]
    pub root_session_id: Option<String>,
    /// Match the Session's recorded Project membership before pagination.
    #[serde(default)]
    pub project_id: Option<bamboo_domain::ProjectId>,
    /// Match a category name exactly after trimming. Requires a Project.
    #[serde(default)]
    pub category: Option<String>,
    /// Match uncategorized Roots. Requires a Project and an omitted category.
    #[serde(default)]
    pub uncategorized: bool,
}

#[derive(Debug, Serialize)]
pub struct ListSessionsResponse {
    pub sessions: Vec<SessionSummary>,
    /// Total sessions matching the query before pagination.
    pub total: usize,
    /// The page size actually applied (the server-clamped default/max), so a
    /// client can see the effective bound even when it sent no `limit`.
    pub limit: usize,
    /// The offset applied to this page.
    pub offset: usize,
    /// Offset to request the next page, or `None` when this is the last page.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_offset: Option<usize>,
    /// Capabilities this build serves, so a frontend released independently can
    /// gate an optional request instead of probing and collecting a 404.
    ///
    /// An older server simply omits this field; consumers must read absence as
    /// "no optional capability" and make no speculative request.
    pub features: Vec<&'static str>,
}

/// Snapshot of an actively running session for frontend boot/reconnect replay.
#[derive(Debug, Serialize)]
pub struct RunningSessionEntry {
    pub session_id: String,
    pub run_id: String,
    pub started_at: String,
    pub round_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_tool_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_tool_phase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_event_at: Option<String>,
    /// Recent critical events replayed for late subscribers.
    pub last_critical_events: Vec<bamboo_agent_core::AgentEvent>,
    /// IDs of child sessions currently running under this session.
    pub running_child_session_ids: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct RunningSessionsResponse {
    pub sessions: Vec<RunningSessionEntry>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CreateSessionRequest {
    /// Stable first-class Project membership for the new root session.
    #[serde(default)]
    pub project_id: Option<bamboo_domain::ProjectId>,
    #[serde(default)]
    pub title: Option<String>,
    /// Explicit title lifecycle. UI placeholder titles send `false`; omitted
    /// legacy requests with a non-empty title fail safe as finalized.
    #[serde(default)]
    pub title_generated: Option<bool>,
    #[serde(default)]
    pub system_prompt: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub model_ref: Option<ProviderModelRef>,
    #[serde(default)]
    pub reasoning_effort: Option<ReasoningEffort>,
    #[serde(default)]
    pub gold_config: Option<serde_json::Value>,
    /// Optional workspace path, same semantics as `POST /chat`'s
    /// `workspace_path` (#480): sets the session's default working directory
    /// at creation time (connect sets workspace this way — see
    /// `connect::bridge::create_connect_session`).
    #[serde(default)]
    pub workspace_path: Option<String>,
    /// Optional initial session-scoped permission mode (`default` | `bypass`
    /// | `auto`). When omitted the durable permission-policy default
    /// (`default_session_permission_mode`) is stamped instead. The typed mode
    /// plus its legacy mirror are written once here; later changes go through
    /// the CAS-guarded PATCH contract like any other session.
    #[serde(default)]
    pub permission_mode: Option<bamboo_domain::SessionPermissionMode>,
    /// Category written with the new Root. An omitted or null value preserves
    /// the typed request serialization used by existing idempotency receipts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct CreateSessionResponse {
    pub session: SessionSummary,
}

/// Response for `POST /api/v1/sessions/{session_id}/copy`.
#[derive(Debug, Serialize)]
pub struct CopySessionResponse {
    pub session: SessionSummary,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionCreateOperationStatus {
    Pending,
    Succeeded,
    Failed,
    Expired,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SessionCreateOperationError {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Serialize)]
pub struct SessionCreateOperationResponse {
    pub status: SessionCreateOperationStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<SessionCreateOperationError>,
}

#[derive(Debug, Serialize)]
pub struct GetSessionResponse {
    pub session: SessionSummary,
}

#[derive(Debug, Serialize)]
pub struct SessionSystemPromptResponse {
    pub session_id: String,
    pub base_system_prompt: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enhancement_prompt: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instruction_context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env_context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skill_context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_guide_context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dream_notebook: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_memory_note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_memory_index: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub relevant_durable_memories: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_dream: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub global_dream_fallback: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_memory_observability: Option<bamboo_agent_core::PromptMemoryObservability>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub external_memory: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(rename = "task_list", alias = "todo_list")]
    pub task_list: Option<String>,
    pub effective_system_prompt: String,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum SessionPatchBody {
    Category(#[serde(deserialize_with = "deserialize_category_patch_object")] CategorySessionPatch),
    General(Box<PatchSessionRequest>),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CategorySessionPatch {
    #[serde(deserialize_with = "Option::<String>::deserialize")]
    pub category: Option<String>,
}

fn deserialize_category_patch_object<'de, D>(
    deserializer: D,
) -> Result<CategorySessionPatch, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct CategoryObject;

    impl<'de> serde::de::Visitor<'de> for CategoryObject {
        type Value = CategorySessionPatch;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("an object containing category")
        }

        fn visit_map<M: serde::de::MapAccess<'de>>(
            self,
            fields: M,
        ) -> Result<Self::Value, M::Error> {
            CategorySessionPatch::deserialize(serde::de::value::MapAccessDeserializer::new(fields))
        }
    }

    deserializer.deserialize_map(CategoryObject)
}

#[derive(Debug, Deserialize)]
pub struct PatchSessionRequest {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub pinned: Option<bool>,
    /// Explicit Project reassignment: absent = no-op, string = validate+assign,
    /// JSON null = unassign. Empty strings are rejected.
    #[serde(default, deserialize_with = "deserialize_project_reassignment")]
    pub project_id: Option<Option<String>>,
    /// Immediately switch the session's persisted execution workspace.
    ///
    /// Assigned sessions may select only an existing path already bound to
    /// their Project. This never changes `project_id` and requires `If-Match`.
    #[serde(default)]
    pub workspace_path: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub model_ref: Option<ProviderModelRef>,
    #[serde(default)]
    pub reasoning_effort: Option<ReasoningEffort>,
    #[serde(default)]
    pub clear_reasoning_effort: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_present_json_value")]
    pub thinking_mode: Option<serde_json::Value>,
    #[serde(default)]
    pub gold_config: Option<serde_json::Value>,
    /// Legacy toggle for per-session Bypass. New clients should use
    /// `permission_mode`; this boolean can never select Auto.
    #[serde(default)]
    pub bypass_permissions: Option<bool>,
    /// Set the first-class session permission behavior. Clients must send this
    /// or the legacy boolean, never both in the same request.
    #[serde(default)]
    pub permission_mode: Option<bamboo_domain::SessionPermissionMode>,
    /// Optional precondition for the dispatch scope shown by the client.
    #[serde(default)]
    pub expected_supervisor_dispatch_inheritance: Option<bool>,
    // Preserve key presence to reject malformed category-only requests.
    // Keep it after the legacy fields so sequence input retains its positions.
    #[serde(default, deserialize_with = "deserialize_present_json_value")]
    pub category: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
pub struct ActivateDiscoverableToolsRequest {
    #[serde(default)]
    pub tools: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct DiscoverableToolsResponse {
    pub session_id: String,
    pub tools: Vec<serde_json::Value>,
    pub activated: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct CleanupRequest {
    pub mode: String,
    #[serde(default)]
    pub keep_pinned: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    #[test]
    fn session_patch_category_is_an_explicit_object_field() {
        for (expression, expected_title) in [(r#"["Support"]"#, Some("Support")), ("[null]", None)]
        {
            let decoded: SessionPatchBody = serde_json::from_str(expression).unwrap();
            let SessionPatchBody::General(fields) = decoded else {
                panic!("legacy PATCH array must keep using the legacy fields");
            };
            assert_eq!(fields.title.as_deref(), expected_title);
            assert!(fields.category.is_none());
        }

        for (expression, expected) in [
            (r#"{"category":"Support"}"#, Some("Support")),
            (r#"{"category":null}"#, None),
        ] {
            let decoded: SessionPatchBody = serde_json::from_str(expression).unwrap();
            let SessionPatchBody::Category(patch) = decoded else {
                panic!("named category mutation must use the category fields");
            };
            assert_eq!(patch.category.as_deref(), expected);
        }
        assert!(serde_json::from_str::<SessionPatchBody>(
            r#"{"category":"Support","category":null}"#
        )
        .is_err());
    }

    #[test]
    fn test_create_session_request_minimal() {
        let json = r#"{}"#;
        let req: CreateSessionRequest = serde_json::from_str(json).unwrap();

        assert!(req.title.is_none());
        assert!(req.title_generated.is_none());
        assert!(req.system_prompt.is_none());
        assert!(req.model.is_none());
        assert!(req.reasoning_effort.is_none());
    }

    #[test]
    fn test_create_session_request_full() {
        let json = r#"{"title":"Test Session","title_generated":false,"system_prompt":"You are helpful","model":"gpt-4","reasoning_effort":"high"}"#;
        let req: CreateSessionRequest = serde_json::from_str(json).unwrap();

        assert_eq!(req.title, Some("Test Session".to_string()));
        assert_eq!(req.title_generated, Some(false));
        assert_eq!(req.system_prompt, Some("You are helpful".to_string()));
        assert_eq!(req.model, Some("gpt-4".to_string()));
        assert_eq!(req.reasoning_effort, Some(ReasoningEffort::High));
    }

    #[test]
    fn test_session_requests_accept_explicit_none_reasoning() {
        let create: CreateSessionRequest =
            serde_json::from_str(r#"{"reasoning_effort":"none"}"#).unwrap();
        let patch: PatchSessionRequest =
            serde_json::from_str(r#"{"reasoning_effort":"none"}"#).unwrap();

        assert_eq!(create.reasoning_effort, Some(ReasoningEffort::Disabled));
        assert_eq!(patch.reasoning_effort, Some(ReasoningEffort::Disabled));
    }

    #[test]
    fn test_create_session_request_debug() {
        let req = CreateSessionRequest {
            project_id: None,
            title: Some("Test".to_string()),
            title_generated: None,
            system_prompt: None,
            model: None,
            provider: None,
            model_ref: None,
            reasoning_effort: None,
            gold_config: None,
            workspace_path: None,
            permission_mode: None,
            category: None,
        };

        let debug_str = format!("{:?}", req);
        assert!(debug_str.contains("CreateSessionRequest"));
    }

    #[test]
    fn test_patch_session_request_partial() {
        let json = r#"{"title":"New Title"}"#;
        let req: PatchSessionRequest = serde_json::from_str(json).unwrap();

        assert_eq!(req.title, Some("New Title".to_string()));
        assert!(req.pinned.is_none());
        assert!(req.workspace_path.is_none());
        assert!(req.model.is_none());
        assert!(req.reasoning_effort.is_none());
        assert!(req.clear_reasoning_effort.is_none());
        assert!(req.permission_mode.is_none());
    }

    #[test]
    fn test_patch_session_request_both() {
        let json =
            r#"{"title":"New Title","pinned":true,"model":"gpt-5","reasoning_effort":"medium"}"#;
        let req: PatchSessionRequest = serde_json::from_str(json).unwrap();

        assert_eq!(req.title, Some("New Title".to_string()));
        assert_eq!(req.pinned, Some(true));
        assert!(req.workspace_path.is_none());
        assert_eq!(req.model, Some("gpt-5".to_string()));
        assert_eq!(req.reasoning_effort, Some(ReasoningEffort::Medium));
    }

    #[test]
    fn test_patch_session_request_workspace_path() {
        let req: PatchSessionRequest =
            serde_json::from_str(r#"{"workspace_path":"/workspaces/zenith"}"#).unwrap();

        assert_eq!(req.workspace_path.as_deref(), Some("/workspaces/zenith"));
        assert!(req.project_id.is_none());
    }

    #[test]
    fn test_patch_session_request_empty() {
        let json = r#"{}"#;
        let req: PatchSessionRequest = serde_json::from_str(json).unwrap();

        assert!(req.title.is_none());
        assert!(req.pinned.is_none());
        assert!(req.workspace_path.is_none());
        assert!(req.model.is_none());
        assert!(req.reasoning_effort.is_none());
        assert!(req.clear_reasoning_effort.is_none());
        assert!(req.permission_mode.is_none());
    }

    #[test]
    fn test_patch_session_request_auto_permission_mode() {
        let req: PatchSessionRequest =
            serde_json::from_str(r#"{"permission_mode":"auto"}"#).unwrap();

        assert_eq!(
            req.permission_mode,
            Some(bamboo_domain::SessionPermissionMode::Auto)
        );
        assert!(req.bypass_permissions.is_none());
    }

    #[test]
    fn test_cleanup_request_minimal() {
        let json = r#"{"mode":"all"}"#;
        let req: CleanupRequest = serde_json::from_str(json).unwrap();

        assert_eq!(req.mode, "all");
        assert!(!req.keep_pinned);
    }

    #[test]
    fn test_cleanup_request_with_keep_pinned() {
        let json = r#"{"mode":"old","keep_pinned":true}"#;
        let req: CleanupRequest = serde_json::from_str(json).unwrap();

        assert_eq!(req.mode, "old");
        assert!(req.keep_pinned);
    }

    #[test]
    fn test_list_sessions_response_serialization() {
        let response = ListSessionsResponse {
            sessions: vec![],
            total: 0,
            limit: 200,
            offset: 0,
            next_offset: None,
            features: vec!["worktree_merge_state"],
        };

        let json = serde_json::to_string(&response).unwrap();
        assert!(json.contains("\"sessions\":[]"));
        // Pagination metadata is present so clients can page (#252). `next_offset`
        // is omitted when absent.
        assert!(json.contains("\"total\":0"));
        assert!(json.contains("\"limit\":200"));
        assert!(json.contains("\"offset\":0"));
        assert!(!json.contains("next_offset"));
    }

    #[test]
    fn test_create_session_response_serialization() {
        let summary = SessionSummary {
            execution_compatibility: None,
            resume_interrupted: None,
            live_model_selection: None,
            chat_transport: None,
            id: "test-id".to_string(),
            project_id: Some("project-1".parse().unwrap()),
            category: Some("Support".into()),
            bypass_permissions: false,
            permission_mode: bamboo_domain::SessionPermissionMode::Default,
            supervisor_dispatch_inherits_permission_mode: None,
            supervisor_permission_etag: None,
            placement: local_placement(),
            kind: bamboo_agent_core::SessionKind::Root,
            title: "Test".to_string(),
            title_version: 0,
            title_generated: true,
            pinned: false,
            parent_session_id: None,
            root_session_id: "root-id".to_string(),
            spawn_depth: 0,
            model: "gpt-4".to_string(),
            model_ref: None,
            provider: None,
            reasoning_effort: Some(ReasoningEffort::Medium),
            workspace_path: Some("/workspaces/zenith".to_string()),
            created_by_schedule_id: None,
            schedule_run_id: None,
            created_at: Utc::now(),
            updated_at: Utc::now(),
            last_activity_at: Utc::now(),
            message_count: 0,
            has_attachments: false,
            is_running: false,
            last_run_status: None,
            last_run_error: None,
            last_run_diagnostic: None,
            token_usage: None,
            worker_origin: None,
            subagent_type: None,
            lifecycle: None,
            resident_name: None,
            has_pending_question: false,
            plan_mode: None,
            active_workflow: None,
            root_orchestration_only: None,
            thinking_mode: None,
            root_mode_transition_epoch: None,
            root_mode_birth_token: None,
            root_tool_authority_revision: None,
            running_child_count: 0,
            activity: SessionActivity::Idle,
            wait_for_children: false,
            wait_for_bash: false,
            subagent_count: 0,
            gold_config: None,
        };

        let response = CreateSessionResponse { session: summary };

        let json = serde_json::to_string(&response).unwrap();
        assert!(json.contains("\"session\""));
        assert!(json.contains("\"test-id\""));
        assert!(json.contains("\"title_generated\":true"));
        assert!(json.contains("\"workspace_path\":\"/workspaces/zenith\""));
    }

    #[test]
    fn test_get_session_response_serialization() {
        let summary = SessionSummary {
            execution_compatibility: None,
            resume_interrupted: None,
            live_model_selection: None,
            chat_transport: None,
            id: "session-123".to_string(),
            project_id: Some("project-1".parse().unwrap()),
            category: None,
            bypass_permissions: false,
            permission_mode: bamboo_domain::SessionPermissionMode::Default,
            supervisor_dispatch_inherits_permission_mode: None,
            supervisor_permission_etag: None,
            placement: local_placement(),
            kind: bamboo_agent_core::SessionKind::Child,
            title: "My Session".to_string(),
            title_version: 0,
            title_generated: true,
            pinned: true,
            parent_session_id: Some("parent-id".to_string()),
            root_session_id: "root-id".to_string(),
            spawn_depth: 1,
            model: "gpt-4.1".to_string(),
            model_ref: None,
            provider: None,
            reasoning_effort: None,
            workspace_path: Some("/workspaces/zenith".to_string()),
            created_by_schedule_id: None,
            schedule_run_id: None,
            created_at: Utc::now(),
            updated_at: Utc::now(),
            last_activity_at: Utc::now(),
            message_count: 5,
            has_attachments: true,
            is_running: false,
            last_run_status: Some("success".to_string()),
            last_run_error: None,
            last_run_diagnostic: None,
            token_usage: None,
            worker_origin: None,
            subagent_type: None,
            lifecycle: None,
            resident_name: None,
            has_pending_question: false,
            plan_mode: None,
            active_workflow: None,
            root_orchestration_only: None,
            thinking_mode: None,
            root_mode_transition_epoch: None,
            root_mode_birth_token: None,
            root_tool_authority_revision: None,
            running_child_count: 0,
            activity: SessionActivity::Idle,
            wait_for_children: false,
            wait_for_bash: false,
            subagent_count: 0,
            gold_config: None,
        };

        let response = GetSessionResponse { session: summary };

        let json = serde_json::to_string(&response).unwrap();
        assert!(json.contains("\"session-123\""));
        assert!(json.contains("\"My Session\""));
        assert!(json.contains("\"pinned\":true"));
    }

    #[test]
    fn test_session_system_prompt_response_minimal() {
        let response = SessionSystemPromptResponse {
            session_id: "session-id".to_string(),
            base_system_prompt: "You are helpful".to_string(),
            enhancement_prompt: None,
            project_context: None,
            workspace_context: None,
            instruction_context: None,
            env_context: None,
            skill_context: None,
            tool_guide_context: None,
            dream_notebook: None,
            session_memory_note: None,
            project_memory_index: None,
            relevant_durable_memories: None,
            project_dream: None,
            global_dream_fallback: None,
            prompt_memory_observability: None,
            external_memory: None,
            task_list: None,
            effective_system_prompt: "You are helpful".to_string(),
        };

        let json = serde_json::to_string(&response).unwrap();
        assert!(json.contains("\"session_id\""));
        assert!(json.contains("\"You are helpful\""));
        assert!(!json.contains("\"enhancement_prompt\""));
    }

    #[test]
    fn test_session_system_prompt_response_full() {
        let response = SessionSystemPromptResponse {
            session_id: "session-id".to_string(),
            base_system_prompt: "Base".to_string(),
            enhancement_prompt: Some("Enhancement".to_string()),
            project_context: Some("Project".to_string()),
            workspace_context: Some("Workspace".to_string()),
            instruction_context: Some("Instruction".to_string()),
            env_context: Some("Env".to_string()),
            skill_context: Some("Skill".to_string()),
            tool_guide_context: Some("Tool guide".to_string()),
            dream_notebook: Some("Dream".to_string()),
            session_memory_note: Some("Session note".to_string()),
            project_memory_index: Some("Project index".to_string()),
            relevant_durable_memories: Some("Relevant memories".to_string()),
            project_dream: Some("Project dream".to_string()),
            global_dream_fallback: Some("Global fallback".to_string()),
            prompt_memory_observability: Some(bamboo_agent_core::PromptMemoryObservability {
                project_prompt_injection_enabled: true,
                relevant_recall_enabled: true,
                relevant_recall_rerank_enabled: false,
                project_first_dream_enabled: true,
                latest_user_query_present: true,
                resolved_project_key: Some("project-key".to_string()),
                session_notes_status: "loaded".to_string(),
                project_memory_index_status: "loaded".to_string(),
                relevant_memory_status: "lexical".to_string(),
                project_dream_status: "loaded".to_string(),
                global_dream_fallback_status: "skipped_project_memory_or_dream_present".to_string(),
                dream_source: "project".to_string(),
                session_topic_count: 1,
                truncated_session_topic_count: 0,
                relevant_memory_count: 2,
                session_note_section_chars: 12,
                project_memory_index_section_chars: 34,
                relevant_memory_section_chars: 56,
                project_dream_section_chars: 78,
                global_dream_fallback_section_chars: 0,
                context_pressure_warning_chars: 0,
                external_memory_section_chars: 180,
            }),
            external_memory: Some("Memory".to_string()),
            task_list: Some("Task".to_string()),
            effective_system_prompt: "Full prompt".to_string(),
        };

        let json = serde_json::to_string(&response).unwrap();
        assert!(json.contains("\"enhancement_prompt\""));
        assert!(json.contains("\"workspace_context\""));
        assert!(json.contains("\"skill_context\""));
        assert!(json.contains("\"project_memory_index\""));
        assert!(json.contains("\"relevant_durable_memories\""));
        assert!(json.contains("\"project_dream\""));
        assert!(json.contains("\"global_dream_fallback\""));
        assert!(json.contains("\"prompt_memory_observability\""));
    }

    #[test]
    fn test_session_summary_debug() {
        let summary = SessionSummary {
            execution_compatibility: None,
            resume_interrupted: None,
            live_model_selection: None,
            chat_transport: None,
            id: "test".to_string(),
            project_id: None,
            category: None,
            bypass_permissions: false,
            permission_mode: bamboo_domain::SessionPermissionMode::Default,
            supervisor_dispatch_inherits_permission_mode: None,
            supervisor_permission_etag: None,
            placement: local_placement(),
            kind: bamboo_agent_core::SessionKind::Root,
            title: "Test".to_string(),
            title_version: 0,
            title_generated: true,
            pinned: false,
            parent_session_id: None,
            root_session_id: "root".to_string(),
            spawn_depth: 0,
            model: "gpt-4o".to_string(),
            model_ref: None,
            provider: None,
            reasoning_effort: Some(ReasoningEffort::Low),
            workspace_path: None,
            created_by_schedule_id: None,
            schedule_run_id: None,
            created_at: Utc::now(),
            updated_at: Utc::now(),
            last_activity_at: Utc::now(),
            message_count: 0,
            has_attachments: false,
            is_running: false,
            last_run_status: None,
            last_run_error: None,
            last_run_diagnostic: None,
            token_usage: None,
            worker_origin: None,
            subagent_type: None,
            lifecycle: None,
            resident_name: None,
            has_pending_question: false,
            plan_mode: None,
            active_workflow: None,
            root_orchestration_only: None,
            thinking_mode: None,
            root_mode_transition_epoch: None,
            root_mode_birth_token: None,
            root_tool_authority_revision: None,
            running_child_count: 0,
            activity: SessionActivity::Idle,
            wait_for_children: false,
            wait_for_bash: false,
            subagent_count: 0,
            gold_config: None,
        };

        let debug_str = format!("{:?}", summary);
        assert!(debug_str.contains("SessionSummary"));
        assert!(debug_str.contains("test"));
    }

    #[test]
    fn test_cleanup_request_debug() {
        let req = CleanupRequest {
            mode: "all".to_string(),
            keep_pinned: true,
        };

        let debug_str = format!("{:?}", req);
        assert!(debug_str.contains("CleanupRequest"));
    }
}
