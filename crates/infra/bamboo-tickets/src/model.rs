use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeBinding {
    pub scope_id: String,
    pub supervisor_session_id: String,
    pub binding_revision: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TicketKind {
    Goal,
    Work,
    Step,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkState {
    Draft,
    Ready,
    Active,
    Submitted,
    Accepted,
    Blocked,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Contract {
    pub title: String,
    pub objective: String,
    pub constraints: Vec<String>,
    pub acceptance: Vec<String>,
    pub user_acceptance_required: bool,
    pub allowed_tools: BTreeSet<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DraftSource {
    pub message_id: String,
    pub content_sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DraftBrief {
    pub source_session_id: String,
    pub facts: Vec<String>,
    pub decisions: Vec<String>,
    pub open_questions: Vec<String>,
    /// Explicit source inputs, relative to the isolated execution worktree.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub required_files: BTreeSet<String>,
    pub sources: Vec<DraftSource>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Ticket {
    pub id: String,
    pub scope_id: String,
    pub kind: TicketKind,
    pub parent: Option<String>,
    pub depends_on: BTreeSet<String>,
    pub record_revision: u64,
    pub contract_revision: u64,
    pub generation: u64,
    pub contract: Contract,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft_brief: Option<DraftBrief>,
    /// Explicit owner requirement for one managed artifact in each new submission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_artifact_sha256: Option<String>,
    /// Owner-declared paths that this Assignment may create and must deliver.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub required_new_files: BTreeSet<String>,
    /// User planning metadata; medium is the legacy default, not a runtime grant.
    #[serde(default, skip_serializing_if = "crate::planning::is_default_priority")]
    pub priority: bamboo_domain::TaskPriority,
    /// User-desired deadline with an explicit RFC 3339 offset, never a model ETA.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_completion_at: Option<String>,
    pub state: WorkState,
    pub blocked: Option<BlockReason>,
    /// Explicit user pause survives stop confirmation until an explicit resume.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paused: bool,
    pub archived: bool,
    pub active_assignment: Option<String>,
    pub current_submission: Option<String>,
    pub accepted_submission: Option<String>,
    pub updated_seq: u64,
    pub import_source: Option<ImportSource>,
}

impl Ticket {
    /// One eligibility rule for owner inspection and the ledger transaction.
    /// This is not a grant. The Host must select the exact Run separately.
    pub fn supports_owner_coding(&self) -> bool {
        self.kind == TicketKind::Work
            && self.contract.user_acceptance_required
            && self.contract.allowed_tools.contains("Read")
            && !self.contract.allowed_tools.contains("Write")
            && self.required_new_files.is_empty()
            && self.expected_artifact_sha256.is_none()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BlockReason {
    pub reason: String,
    pub resume_state: WorkState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssignmentState {
    Planned,
    DispatchPending,
    Admitted,
    Running,
    Submitted,
    Blocked,
    Failed,
    Cancelling,
    Cancelled,
    OutcomeUnknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DependencyInput {
    pub work_id: String,
    pub submission_id: String,
    pub contract_revision: u64,
    pub artifact_hashes: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LocalPlan {
    pub plan_revision: u64,
    pub steps: Vec<LocalStep>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalStep {
    pub id: String,
    pub parent: Option<String>,
    pub title: String,
    pub completed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<StepStatus>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepStatus {
    Pending,
    InProgress,
    Completed,
    Blocked,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionWorkspace {
    pub repo: String,
    pub base_commit: String,
    pub branch: String,
    pub worktree: String,
    pub write_roots: Vec<String>,
    /// Canonical resource keys; capacity leases do not release these claims.
    pub claims: BTreeSet<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Assignment {
    pub id: String,
    pub work_id: String,
    pub generation: u64,
    pub contract_revision: u64,
    pub authority_epoch: u64,
    pub record_revision: u64,
    pub state: AssignmentState,
    pub dispatch_key: String,
    pub runtime: Option<RuntimeReceipt>,
    /// Host-confirmed owned-process termination, independent of business state.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub process_stopped: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub awaiting_request: Option<String>,
    pub dependency_inputs: Vec<DependencyInput>,
    pub plan: LocalPlan,
    pub workspace: Option<ExecutionWorkspace>,
    pub allowed_tools: BTreeSet<String>,
    pub effects: BTreeMap<String, Effect>,
    pub updated_seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeReceipt {
    pub dispatch_key: String,
    pub spec_hash: String,
    pub run_id: String,
    pub session_id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectState {
    Planned,
    Started,
    Succeeded,
    FailedBeforeEffect,
    OutcomeUnknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Effect {
    pub action_fingerprint: String,
    pub state: EffectState,
    pub provider_receipt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact: Option<Artifact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_intent: Option<FileWriteIntent>,
}

/// Complete Host-created request, committed before a workspace replacement.
/// Schema 4 prevents older writers from discarding this recovery evidence.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileWriteIntent {
    /// Pre-render identity for exact callback replay, even after reconciliation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proposal_sha256: Option<String>,
    pub principal: String,
    pub canonical_request: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Artifact {
    pub uri: String,
    pub sha256: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactVerificationStatus {
    Pending,
    Passed,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmissionArtifactVerification {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub required_new_files: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub missing_new_files: BTreeSet<String>,
    pub status: ArtifactVerificationStatus,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Submission {
    pub id: String,
    pub work_id: String,
    pub assignment_id: String,
    pub generation: u64,
    pub contract_revision: u64,
    pub runtime: RuntimeReceipt,
    pub dependency_inputs: Vec<DependencyInput>,
    pub artifacts: Vec<Artifact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_verification: Option<SubmissionArtifactVerification>,
    pub evidence: Vec<String>,
    pub effects: BTreeMap<String, Effect>,
    pub stale: bool,
    pub updated_seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Action {
    pub kind: String,
    pub target: String,
    pub data_hash: String,
    pub amount: Option<String>,
    pub permissions: BTreeSet<String>,
    pub risk: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RequestKind {
    Question,
    Approval { action: Action, fingerprint: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestStatus {
    Open,
    Answered,
    Approved,
    Denied,
    Superseded,
    Expired,
    Consumed,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PendingRequest {
    pub id: String,
    pub work_id: String,
    pub assignment_id: Option<String>,
    pub generation: u64,
    pub contract_revision: u64,
    pub prompt_revision: u64,
    pub kind: RequestKind,
    pub prompt: String,
    pub status: RequestStatus,
    pub answer: Option<String>,
    pub consumed_attempt: Option<String>,
    /// Host-derived context hash for replaying an exact yielded Task callback.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_packet_hash: Option<String>,
    pub updated_seq: u64,
}

impl PendingRequest {
    /// Compare versions after resolving the request's Work independently.
    pub fn matches_work_revision(&self, work: &Ticket) -> bool {
        self.generation == work.generation && self.contract_revision == work.contract_revision
    }

    pub fn matches_assignment(&self, assignment: &Assignment) -> bool {
        self.assignment_id.as_deref() == Some(assignment.id.as_str())
            && self.work_id == assignment.work_id
            && self.generation == assignment.generation
            && self.contract_revision == assignment.contract_revision
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DispatchIntent {
    pub assignment_id: String,
    pub dispatch_key: String,
    pub immutable_spec: DispatchSpec,
    pub spec_hash: String,
    pub receipt: Option<RuntimeReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub managed_admission: Option<bamboo_domain::ManagedRootAdmission>,
}

/// The selected ordinary Root and its idle checkpoint before Work takes ownership.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExistingWorkRoot {
    pub session: bamboo_domain::SessionCallerReference,
    pub metadata_version: u64,
    pub updated_at: chrono::DateTime<chrono::Utc>,
    pub work_record_revision: u64,
    pub prior_activation_id: Option<String>,
    pub prior_run_id: Option<String>,
    pub prior_writer_fence: Option<String>,
    /// Work's LocalPlan version starts at zero. Its Session projection must
    /// still advance past any prior ordinary Task version.
    pub task_projection_base: u64,
}

impl ExistingWorkRoot {
    pub fn matches_checkpoint(&self, session: &bamboo_domain::Session) -> bool {
        self.session.matches_session(session)
            && self.metadata_version == session.metadata_version
            && self.updated_at == session.updated_at
            && self.prior_run_id.as_deref() == Self::run_id(session)
            && self.prior_writer_fence == bamboo_domain::session::root_writer_fence(session)
            && Self::next_task_projection_base(session).ok() == Some(self.task_projection_base)
    }

    pub fn next_task_projection_base(session: &bamboo_domain::Session) -> crate::Result<u64> {
        match session.task_list_version_meta() {
            None => Ok(0),
            Some(version) => version
                .parse::<u64>()
                .ok()
                .and_then(|version| version.checked_add(1))
                .ok_or_else(|| crate::Error::blocked("Session Task version cannot advance")),
        }
    }

    /// The bound writer can fail before the Work Run is installed in the
    /// Session's ordinary runtime state. Its durable fence still advances.
    pub fn has_new_execution(&self, session: &bamboo_domain::Session) -> bool {
        self.prior_run_id.as_deref() != Self::run_id(session)
            || bamboo_domain::session::root_writer_fence(session)
                .is_some_and(|fence| self.prior_writer_fence.as_deref() != Some(fence.as_str()))
    }

    pub fn run_id(session: &bamboo_domain::Session) -> Option<&str> {
        session
            .agent_runtime_state
            .as_ref()
            .map(|runtime| runtime.run_id.as_str())
    }
}

/// Owner-selected GitHub change for one correction in the admitted coding Run.
/// The Assignment's checkout supplies the source branch and exact revision.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PullRequestCorrection {
    pub repository: String,
    pub pull_request: u32,
    pub base: String,
}

/// Frozen Host selection for one explicit Work dispatch. New Roots are
/// reserved by the creation store. Existing Roots retain their original birth.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedWorkRoot {
    /// Exact owner request for this managed Root only. Omitted on normal
    /// starts, so existing dispatch identities retain their original bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_coding_operation: Option<uuid::Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correction: Option<PullRequestCorrection>,
    pub operation_id: uuid::Uuid,
    pub caller: bamboo_domain::SessionCallerReference,
    pub scope_revision: u64,
    pub project_id: bamboo_domain::ProjectId,
    pub model: bamboo_domain::ProviderModelRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_mode: Option<bamboo_domain::RootThinkingMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub existing: Option<ExistingWorkRoot>,
}

/// Additional native tools available only on an explicitly approved local Run.
pub const MANAGED_CODING_TOOLS: [&str; 3] = ["Edit", "exec_command", "write_stdin"];

impl ManagedWorkRoot {
    pub fn session_id(&self) -> Result<String, &'static str> {
        match &self.existing {
            Some(target) if target.session.is_ordinary_root() => {
                bamboo_domain::validate_supervisor_target_id(&target.session.session_id)
                    .map_err(|_| "invalid existing Work Root id")?;
                Ok(target.session.session_id.clone())
            }
            Some(_) => Err("existing Work requires an ordinary Root"),
            None => bamboo_domain::host_session_create_identity(&self.caller, self.operation_id)
                .map(|(_, session_id)| session_id),
        }
    }

    pub fn supervisor(&self) -> Option<bamboo_domain::SupervisorReference> {
        let bamboo_domain::SessionAuthorityIdentity::Supervisor { incarnation_id } =
            self.caller.authority_identity
        else {
            return None;
        };
        Some(bamboo_domain::SupervisorReference {
            session_id: self.caller.session_id.clone(),
            incarnation_id,
        })
    }

    pub fn input_id(&self, session_id: &str) -> Option<bamboo_domain::SessionMessageId> {
        let supervisor = self.supervisor()?;
        let operation = self.operation_id.to_string();
        match &self.existing {
            Some(target) if target.session.session_id == session_id => {
                Some(bamboo_domain::supervisor_current_user_message_id_for_birth(
                    &supervisor,
                    session_id,
                    target.session.created_at,
                    &operation,
                ))
            }
            Some(_) => None,
            None => Some(bamboo_domain::supervisor_followup_message_id(
                &supervisor,
                session_id,
                &operation,
            )),
        }
    }

    /// Match the dispatch's exact selected input and admitted Session lifetime.
    pub fn matches_admission(
        &self,
        receipt: &RuntimeReceipt,
        admission: &bamboo_domain::ManagedRootAdmission,
    ) -> bool {
        self.session_id().as_deref() == Ok(receipt.session_id.as_str())
            && admission.target_session_id == receipt.session_id
            && self.existing.as_ref().is_none_or(|target| {
                target.session.created_at == admission.target_created_at
                    && target.prior_run_id.as_deref() != Some(admission.run_id.as_str())
            })
            && admission.run_id == receipt.run_id
            && admission.input.generation != 0
            && self.input_id(&receipt.session_id).as_ref() == Some(&admission.input.receipt_id)
            && admission.input.operation_id.as_str() == self.operation_id.to_string()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DispatchSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_context_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub managed_root: Option<ManagedWorkRoot>,
    pub binding: ScopeBinding,
    pub work_id: String,
    pub assignment_id: String,
    pub generation: u64,
    pub contract_revision: u64,
    pub authority_epoch: u64,
    pub contract: Contract,
    pub dependency_inputs: Vec<DependencyInput>,
    pub workspace: Option<ExecutionWorkspace>,
}

/// One observation of a User control command. A matching commit proves only
/// admission to the Ticket ledger. Runtime stop and resource release are separate.
#[derive(Debug, Serialize)]
pub struct OwnerControlReceipt {
    pub operation_id: String,
    pub authority_epoch: u64,
    pub observed_seq: u64,
    pub committed_seq: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationReceipt {
    pub operation_id: String,
    pub principal: String,
    pub request_hash: String,
    /// Immutable canonical request for host-generated retries after restart.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub canonical_request: String,
    pub committed_seq: u64,
    pub ids: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MessageResolution {
    pub message_id: String,
    pub ingress_seq: u64,
    pub message_hash: String,
    pub groups: Vec<ResolutionGroup>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingress: Option<crate::HumanIngressRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub basis: Option<crate::ResolutionBasis>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proposal: Option<crate::MessageProposal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proposal_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_seq: Option<u64>,
}

impl MessageResolution {
    pub fn is_pending_human(&self) -> bool {
        self.ingress.is_some()
            && (self.proposal.is_none()
                || self
                    .groups
                    .iter()
                    .any(|g| g.status == ResolutionStatus::Proposed))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResolutionGroup {
    pub operation_id: String,
    pub status: ResolutionStatus,
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub item_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt: Option<OperationReceipt>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResolutionStatus {
    Proposed,
    Committed,
    NeedsClarification,
    Rejected,
    Stale,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ImportSource {
    pub session_id: String,
    pub task_id: String,
    pub snapshot_hash: String,
    pub original_state: String,
    /// Full canonical legacy Session snapshot, verified and stored by Host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact: Option<Artifact>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Snapshot {
    pub schema: u32,
    /// Optional host-configured accounting; schema 8 fences older writers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_budget: Option<crate::WorkTokenBudget>,
    /// Last non-accounting Ticket commit. Budget writes still advance `seq`
    /// and HEAD, but cannot manufacture new execution evidence or invalidate
    /// their own already-authorized diagnostic request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_facts_seq: Option<u64>,
    /// Explicit project membership and immutable adopted context; absent in legacy scopes.
    #[serde(default, skip_serializing_if = "crate::ProjectTicketState::is_empty")]
    pub project: crate::ProjectTicketState,
    /// Scope-local planning only; schema 6 fences older writers.
    #[serde(default, skip_serializing_if = "crate::SprintPlanningState::is_empty")]
    pub sprint: crate::SprintPlanningState,
    pub binding: ScopeBinding,
    pub seq: u64,
    pub graph_revision: u64,
    pub authority_epoch: u64,
    pub tickets: BTreeMap<String, Ticket>,
    pub assignments: BTreeMap<String, Assignment>,
    pub requests: BTreeMap<String, PendingRequest>,
    pub submissions: BTreeMap<String, Submission>,
    pub receipts: BTreeMap<String, OperationReceipt>,
    pub intents: BTreeMap<String, DispatchIntent>,
    pub resolutions: BTreeMap<String, MessageResolution>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration: Option<crate::migration::MigrationReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub legacy_attachment: Option<ImportSource>,
}

impl Snapshot {
    pub fn empty(binding: ScopeBinding) -> Self {
        Self {
            schema: 1,
            execution_budget: None,
            execution_facts_seq: None,
            project: Default::default(),
            sprint: Default::default(),
            binding,
            seq: 0,
            graph_revision: 0,
            authority_epoch: 0,
            tickets: BTreeMap::new(),
            assignments: BTreeMap::new(),
            requests: BTreeMap::new(),
            submissions: BTreeMap::new(),
            receipts: BTreeMap::new(),
            intents: BTreeMap::new(),
            resolutions: BTreeMap::new(),
            migration: None,
            legacy_attachment: None,
        }
    }

    pub fn execution_facts_revision(&self) -> u64 {
        self.execution_facts_seq.unwrap_or(self.seq)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Command {
    pub operation_id: String,
    pub binding: ScopeBinding,
    pub expected_seq: u64,
    pub expected_epoch: u64,
    pub operations: Vec<Operation>,
    /// Original adapter input for generated IDs. It confers no authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<CommandSource>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "adapter", rename_all = "snake_case", deny_unknown_fields)]
pub enum CommandSource {
    WorkerTask { arguments: serde_json::Value },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Operation {
    AssociateProject {
        ticket_id: String,
        project_id: bamboo_domain::ProjectId,
    },
    SetProjectContext {
        work_id: String,
        context: crate::ProjectContextSnapshot,
    },
    SetDraftBrief {
        work_id: String,
        brief: DraftBrief,
    },
    ResolveDraftQuestions {
        work_id: String,
        expected_record_revision: u64,
        resolution: String,
    },
    SetArtifactVerification {
        work_id: String,
        expected_sha256: Option<String>,
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        required_new_files: BTreeSet<String>,
    },
    Create {
        temp_id: String,
        kind: TicketKind,
        parent: Option<String>,
        contract: Contract,
        depends_on: BTreeSet<String>,
    },
    /// Explicit owner replacement of planning metadata. A null deadline clears it;
    /// omission is rejected so stale clients cannot accidentally clear a value.
    SetPlanningMetadata {
        ticket_id: String,
        expected_record_revision: u64,
        priority: bamboo_domain::TaskPriority,
        #[serde(deserialize_with = "crate::planning::required_nullable_deadline")]
        expected_completion_at: Option<String>,
    },
    Ready {
        work_id: String,
    },
    UpdateContract {
        work_id: String,
        contract: Contract,
    },
    SetDependencies {
        work_id: String,
        depends_on: BTreeSet<String>,
    },
    Start {
        work_id: String,
        temp_id: String,
        workspace: Option<ExecutionWorkspace>,
    },
    Admitted {
        assignment_id: String,
        receipt: RuntimeReceipt,
    },
    ManagedAdmitted {
        assignment_id: String,
        receipt: RuntimeReceipt,
        admission: bamboo_domain::ManagedRootAdmission,
    },
    Running {
        assignment_id: String,
    },
    ReplacePlan {
        assignment_id: String,
        expected_plan_revision: u64,
        steps: Vec<LocalStep>,
    },
    Ask {
        work_id: String,
        temp_id: String,
        prompt: String,
        action: Option<Action>,
    },
    YieldForInput {
        assignment_id: String,
        request_id: String,
        packet_hash: String,
    },
    Answer {
        request_id: String,
        prompt_revision: u64,
        answer: String,
    },
    DecideApproval {
        request_id: String,
        prompt_revision: u64,
        fingerprint: String,
        approve: bool,
    },
    ConsumeApproval {
        request_id: String,
        fingerprint: String,
        attempt_id: String,
    },
    RecordEffect {
        assignment_id: String,
        attempt_id: String,
        effect: Effect,
    },
    Submit {
        assignment_id: String,
        temp_id: String,
        artifacts: Vec<Artifact>,
        evidence: Vec<String>,
    },
    Accept {
        work_id: String,
        submission_id: String,
        evidence: Vec<String>,
    },
    AcceptGoal {
        goal_id: String,
        evidence: Vec<String>,
    },
    Reject {
        work_id: String,
        submission_id: String,
        reason: String,
    },
    Cancel {
        work_id: String,
    },
    Pause {
        work_id: String,
        reason: String,
    },
    ConfirmStopped {
        assignment_id: String,
        effects_reconciled: bool,
    },
    RuntimeStopped {
        assignment_id: String,
        receipt: RuntimeReceipt,
        completed: bool,
    },
    ReconcileCompleted {
        assignment_id: String,
        receipt: RuntimeReceipt,
    },
    OutcomeUnknown {
        assignment_id: String,
        reason: String,
    },
    Reopen {
        work_id: String,
    },
    Archive {
        ticket_id: String,
        archived: bool,
    },
    ResolveMessage {
        resolution: MessageResolution,
    },
    Import {
        temp_id: String,
        contract: Contract,
        source: ImportSource,
    },
    AttachLegacy {
        source: ImportSource,
    },
}

impl Operation {
    /// Create an independent work item without a parent or dependencies.
    pub fn create_work(temp_id: String, contract: Contract) -> Self {
        Self::Create {
            temp_id,
            kind: TicketKind::Work,
            parent: None,
            contract,
            depends_on: BTreeSet::new(),
        }
    }
}
