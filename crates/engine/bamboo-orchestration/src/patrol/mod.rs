//! Deterministic, explicitly driven patrol policy. No worker loop or authority store.
//!
//! Outer Host adapters project **current** Ticket/Assignment/RuntimeReceipt facts,
//! authorize every read and provider admission, and persist the checkpoint with CAS.
//! These references confer no grant. There is no Ticket mutation, worker dispatch,
//! tool execution, acceptance, credential lookup or fallback to a Supervisor model.
//! All port calls happen outside Ticket locks. Concrete I/O adapters live in the Host.

pub mod budget;
pub mod calls;
pub mod checkpoint;
pub mod delivery;
pub mod diagnostic_input;
pub mod evidence;
pub mod host;
pub mod program;
pub mod staged;

use bamboo_domain::patrol_model_limits::{
    MAX_EVIDENCE_BYTES, MAX_EVIDENCE_REFS, MAX_OUTPUT_TOKENS, MAX_PROVIDER_INPUT_TOKENS,
};
use serde::{Deserialize, Serialize};

/// Epoch milliseconds from the Host's clock, including across process restarts.
pub trait Clock {
    fn now_ms(&self) -> u64;
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub project_id: String,
    pub work_id: String,
    pub assignment_id: String,
    pub generation: u64,
    /// Original immutable DispatchSpec epoch: a recovery identity, never a grant.
    pub authority_epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Policy {
    pub check_interval_ms: u64,
    pub heartbeat_timeout_ms: u64,
    pub progress_timeout_ms: u64,
    pub max_expected_wait_ms: u64,
    pub diagnostic_timeout_ms: u64,
    pub cooldown_ms: u64,
    pub max_diagnostic_attempts: u16,
    pub max_escalation_deliveries: u16,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            check_interval_ms: 30_000,
            heartbeat_timeout_ms: 120_000,
            progress_timeout_ms: 600_000,
            max_expected_wait_ms: 3_600_000,
            diagnostic_timeout_ms: 60_000,
            cooldown_ms: 300_000,
            max_diagnostic_attempts: 2,
            max_escalation_deliveries: 3,
        }
    }
}

/// Independent model selection. None disables semantic diagnostics; no fallback.
/// Protocol-specific adaptation belongs to the outer provider adapter.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Model {
    pub provider: String,
    pub model: String,
    pub max_input_tokens: u32,
    pub max_output_tokens: u32,
    pub max_evidence_bytes: usize,
    pub max_evidence_refs: usize,
}

impl Model {
    fn exceeds_token_caps(&self, input_tokens: u32, output_tokens: u32) -> bool {
        input_tokens > self.max_input_tokens || output_tokens > self.max_output_tokens
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    /// Host-verified meaningful progress; heartbeats and recovery ACKs never increment it.
    pub sequence: u64,
    pub at_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitKind {
    User,
    Dependency,
    /// A live tool receipt, e.g. a compile, with a finite Host-validated deadline.
    RunningTool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExpectedWait {
    pub kind: WaitKind,
    pub issued_at_ms: u64,
    /// End of this bounded patrol diagnostic allowance. A Host may tighten an
    /// existing wait deadline; this never creates a business timeout or stop proof.
    pub until_ms: u64,
    pub progress_sequence: u64,
    pub evidence_ref: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObservationKind {
    Snapshot,
    Delta { previous_cursor: u64 },
}

/// Bounded, trusted Host projection, never model- or UI-supplied execution facts.
/// The Host binds progress/heartbeat/wait to the canonical runtime receipt and
/// refuses ended or fenced attempts. `terminal` means authoritative Ticket state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Observation {
    pub scope: Scope,
    pub kind: ObservationKind,
    pub source_revision: u64,
    pub cursor: u64,
    /// Changes relevant to diagnosis, excluding mere heartbeat/poll/ACK updates.
    pub evidence_revision: u64,
    /// A canonical start timestamp, never an observation time or Ticket sequence.
    /// None means that production measurement is currently unavailable.
    pub started_at_ms: Option<u64>,
    pub heartbeat_at_ms: Option<u64>,
    pub progress: Option<Progress>,
    pub expected_wait: Option<ExpectedWait>,
    pub repeated_errors: bool,
    /// Started/OutcomeUnknown effects or an unconfirmed execution outcome.
    pub execution_unknown: bool,
    pub terminal: bool,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    NoProgress,
    RepeatedErrors,
    MissingHeartbeat,
    WaitExpired,
    ExecutionUnknown,
    EvidenceUnknown,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub struct IncidentId {
    pub scope: Scope,
    /// One incident per meaningful-progress boundary, across repeated events/restarts.
    pub progress_sequence: u64,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum OperationKind {
    Diagnostic(u16),
    Escalation,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub struct OperationId {
    pub incident: IncidentId,
    pub kind: OperationKind,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct EvidenceRef {
    /// Opaque, Host-authorized reference, not a path or retrieval capability.
    pub id: String,
    pub revision: u64,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DiagnosticInput {
    pub scope: Scope,
    pub source_revision: u64,
    pub since_cursor: u64,
    pub through_cursor: u64,
    pub summary: String,
    pub references: Vec<EvidenceRef>,
    /// Exact prompt tokens or the verified provider ceiling for this input.
    pub input_tokens: u32,
    #[serde(default, skip_serializing_if = "InputTokenBasis::is_exact")]
    pub input_token_basis: InputTokenBasis,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum InputTokenBasis {
    #[default]
    Exact,
    ProviderCeiling,
}

impl InputTokenBasis {
    fn is_exact(&self) -> bool {
        *self == Self::Exact
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DiagnosticRequest {
    pub operation: OperationId,
    pub model: Model,
    pub input: DiagnosticInput,
    pub deadline_ms: u64,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BudgetBlock {
    Work,
    Daily,
    Total,
    Unavailable,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Reservation {
    pub operation: OperationId,
    /// Exact immutable request authorized by the ledger. A CAS failure followed
    /// by a changed model/cap/input must not repurpose the old reservation.
    pub request: Box<DiagnosticRequest>,
    pub receipt: String,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Usage {
    Known {
        input_tokens: u32,
        output_tokens: u32,
    },
    /// An independently observed dimension exceeds its reserved ceiling.
    /// Incomplete or inconsistent sibling counts cannot authorize a refund.
    OverCap {
        input_tokens: Option<u64>,
        output_tokens: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        total_tokens: Option<u64>,
    },
    /// Checkpoint marker for the original live call. It is never ledger usage.
    AwaitingProvider,
    Unknown,
}

impl Usage {
    fn valid_for(&self, model: &Model) -> bool {
        match *self {
            Self::OverCap {
                input_tokens,
                output_tokens,
                total_tokens,
            } => {
                input_tokens.is_some_and(|input| input > u64::from(model.max_input_tokens))
                    || output_tokens
                        .is_some_and(|output| output > u64::from(model.max_output_tokens))
                    || total_tokens.is_some_and(|total| {
                        total
                            > u64::from(model.max_input_tokens) + u64::from(model.max_output_tokens)
                    })
            }
            _ => true,
        }
    }
}

/// No wallet in patrol: this port uses the authoritative cumulative Work ledger.
/// Reserve atomically checks Work + defined daily window + total execution limits,
/// charging the request's hard input/output caps before any provider submission.
/// Reserve/settle are idempotent by operation AND immutable request. A changed
/// request for an existing operation must be refused, retaining its old charge.
/// Unknown usage, cancellation or a
/// crash retains the reservation; it must never become free retry credit. Prices
/// and amounts are not inferred from rounds or these token ceilings.
pub trait BudgetPort {
    fn reserve(&mut self, request: &DiagnosticRequest) -> Result<Reservation, BudgetBlock>;
    /// An observed over-cap count is evidence of an accounting breach. Keep
    /// the original charge and record the breach rather than refunding it.
    fn settle(&mut self, reservation: &Reservation, usage: Usage) -> Result<(), PortError>;
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SupervisorReason {
    ReconcileReceipt,
    DeterministicAnomaly,
    Replan,
    ResourceConflict,
    AcceptanceDispute,
    AuthorityChange,
    Uncertain,
    PersistentAnomaly,
    DiagnosticTimeout,
    DiagnosticUnavailable,
    BudgetBlocked,
    InvalidDiagnostic,
}

/// Suggestions only. Deliberately no Done, repair, dispatch, tool or grant variant.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Advice {
    Observe,
    Escalate(SupervisorReason),
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Diagnosis {
    pub advice: Advice,
    pub evidence: Vec<String>,
    pub uncertain: bool,
    pub note: String,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DiagnosticRecord {
    pub operation: OperationId,
    pub source_revision: u64,
    pub through_cursor: u64,
    pub at_ms: u64,
    pub diagnosis: Diagnosis,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DiagnosticStatus {
    Pending,
    Finished {
        diagnosis: Diagnosis,
        usage: Usage,
    },
    Failed {
        usage: Usage,
    },
    /// Includes a crash before submit/ACK: reconcile this key; never submit a new one.
    OutcomeUnknown,
}

/// Trusted, nonblocking runtime/provider adapter for one restricted read-only
/// diagnostic session. submit/status perform fresh Host scope/provider admission
/// and expose no tools. All evidence is already authorized/bounded by the Host.
/// submit is idempotent; status only reconciles the original operation and must
/// not start work. The watchdog bounds the session independently of its own claims.
pub trait ReadOnlyDiagnosticProvider {
    fn identity(&self) -> (&str, &str);
    fn submit(&mut self, request: &DiagnosticRequest) -> Result<(), PortError>;
    fn status(&mut self, operation: &OperationId) -> Result<DiagnosticStatus, PortError>;
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Escalation {
    pub operation: OperationId,
    pub reason: SupervisorReason,
    pub source_revision: u64,
    pub cursor: u64,
    pub deliveries: u16,
    pub queued: bool,
    pub next_delivery_ms: u64,
}

/// Idempotently queue one visible decision item. This does not itself call an
/// LLM or imply recovery. Supervisor consumption still needs current Host grant,
/// admission and the same cumulative budget; a rejected queue stays visible here.
pub trait EscalationPort {
    fn queue_escalation(&mut self, escalation: &Escalation) -> Result<(), PortError>;
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Block {
    Budget(BudgetBlock),
    Provider,
    Input,
    SessionTimeout,
    UnknownUsage,
    AttemptLimit,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Open,
    /// Saved before submit. Recovery calls status, never re-submits this operation.
    Diagnosing {
        request: Box<DiagnosticRequest>,
        reservation: Reservation,
    },
    Cooldown {
        until_ms: u64,
    },
    Blocked(Block),
    Resolved {
        at_ms: u64,
        cursor: u64,
    },
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Incident {
    pub id: IncidentId,
    pub reason: Reason,
    pub opened_at_ms: u64,
    pub opened_cursor: u64,
    pub source_revision: u64,
    pub attempts: u16,
    pub last_diagnostic_cursor: u64,
    pub last_diagnostic_evidence_revision: Option<u64>,
    pub last_diagnosis: Option<DiagnosticRecord>,
    /// A receipt to reconcile, never a second balance. An unavailable ledger
    /// cannot prevent the program from surfacing a timeout or retaining a charge.
    pub pending_settlement: Option<Reservation>,
    /// Completed usage paired with that exact receipt. Legacy checkpoints
    /// without usage retain their full charge and reconcile as Unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_settlement_usage: Option<Usage>,
    pub phase: Phase,
    pub escalation: Option<Escalation>,
}

/// Patrol bookkeeping only. Does not copy Ticket state, owner/lease or balance.
/// Persist this alongside the existing Host checkpoint/incident contract, not in
/// a new database. No recovered checkpoint is authority to execute or read.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    pub scope: Scope,
    pub cursor: u64,
    pub source_revision: u64,
    pub last_check_ms: u64,
    pub next_check_ms: u64,
    pub incident: Option<Incident>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StoredCheckpoint {
    pub version: u64,
    pub checkpoint: Checkpoint,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PortError {
    Unavailable,
    Denied,
    Conflict,
    OutcomeUnknown,
}

/// CAS save must durably succeed before returning. Conflict/unknown outcomes
/// stop this tick before external effects. Host serializes a scope through CAS.
pub trait CheckpointPort {
    fn load(&mut self, scope: &Scope) -> Result<Option<StoredCheckpoint>, PortError>;
    fn save(
        &mut self,
        expected_version: Option<u64>,
        checkpoint: &Checkpoint,
    ) -> Result<u64, PortError>;
}

pub trait ObservationPort {
    /// Re-read canonical authority/receipt. Gaps require a bounded snapshot;
    /// Project/generation/epoch mismatch must fail, never recover a revoked grant.
    fn observation(&mut self, scope: &Scope, after_cursor: u64) -> Result<Observation, PortError>;
    /// Incremental, Host-authorized summary plus last tool/wait/workspace/error/
    /// resource evidence. Missing/invalid references fail closed; no full history.
    fn diagnostic_input(
        &mut self,
        scope: &Scope,
        since_cursor: u64,
        through: &Observation,
    ) -> Result<DiagnosticInput, PortError>;
}

pub trait Host: CheckpointPort + ObservationPort + BudgetPort + EscalationPort {}
impl<T: CheckpointPort + ObservationPort + BudgetPort + EscalationPort> Host for T {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Healthy,
    ExpectedWait,
    Incident,
    Diagnosing,
    Cooldown,
    Blocked,
    NeedsSupervisor,
    Resolved,
    ResyncRequired,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report {
    pub status: Status,
    pub incident: Option<IncidentId>,
    pub next_check_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    InvalidConfiguration,
    InvalidObservation,
    InvalidCheckpoint,
    ClockRegression,
    Port(PortError),
}

impl From<PortError> for Error {
    fn from(error: PortError) -> Self {
        Self::Port(error)
    }
}

pub struct Patrol {
    policy: Policy,
    model: Option<Model>,
}

// A checkpoint transition is shared by program-only and diagnostic patrols.
// Only tick_inner owns the capabilities to perform the side effects below.
enum TickStep {
    Report(Status),
    Prepare,
    Reconcile,
    Deliver,
}

impl Patrol {
    pub fn new(policy: Policy, model: Option<Model>) -> Result<Self, Error> {
        if [
            policy.check_interval_ms,
            policy.heartbeat_timeout_ms,
            policy.progress_timeout_ms,
            policy.max_expected_wait_ms,
            policy.diagnostic_timeout_ms,
            policy.cooldown_ms,
        ]
        .iter()
        .any(|n| *n == 0 || *n > 86_400_000)
            || !(1..=8).contains(&policy.max_diagnostic_attempts)
            || !(1..=8).contains(&policy.max_escalation_deliveries)
            || model.as_ref().is_some_and(|model| !valid_model(model))
        {
            return Err(Error::InvalidConfiguration);
        }
        Ok(Self { policy, model })
    }

    /// One bounded pass, driven by the existing event/reconcile caller. Even
    /// when semantic work is blocked, the program reads current execution facts.
    pub fn tick(
        &self,
        scope: &Scope,
        clock: &dyn Clock,
        host: &mut dyn Host,
        provider: &mut dyn ReadOnlyDiagnosticProvider,
    ) -> Result<Report, Error> {
        self.tick_inner(scope, clock, host, provider, None)
    }

    fn tick_inner(
        &self,
        scope: &Scope,
        clock: &dyn Clock,
        host: &mut dyn Host,
        provider: &mut dyn ReadOnlyDiagnosticProvider,
        mut stage: Option<&mut staged::Stage>,
    ) -> Result<Report, Error> {
        let (mut cp, mut version) = self.begin_tick(scope, clock, host)?;
        let observation = host.observation(scope, cp.cursor)?;
        let now = cp.last_check_ms;
        let staged = stage.is_some();
        let step = self.advance(
            &mut cp,
            &observation,
            Some(&mut |incident, reservation| {
                reconcile_usage_without_advice(incident, reservation, host, provider, staged);
            }),
        )?;
        let outcome = match step {
            TickStep::Report(status) => status,
            TickStep::Prepare => {
                self.prepare(
                    cp.incident.as_mut().ok_or(Error::InvalidCheckpoint)?,
                    &observation,
                    now,
                    host,
                    provider,
                    stage.as_deref_mut(),
                )?;
                if stage.as_ref().is_some_and(|stage| stage.demand.is_some()) {
                    // Staging an input demand returns without saving.
                    cp.next_check_ms = self.next_check_ms(&cp);
                    return Ok(report(&cp, status(&cp)));
                }
                // Persist the operation and its attempt before any provider side effect.
                self.save(host, &mut version, &mut cp)?;
                let incident = cp.incident.as_mut().ok_or(Error::InvalidCheckpoint)?;
                if let Phase::Diagnosing {
                    request,
                    reservation,
                } = &incident.phase
                {
                    if let Some(stage) = stage {
                        stage.submission = Some(reservation.clone());
                    } else if provider.submit(request).is_err() {
                        let receipt = reservation.clone();
                        settle_usage(incident, &receipt, Usage::Unknown, host);
                        block_diagnostic(incident, Block::Provider, &observation, now);
                    }
                }
                status(&cp)
            }
            TickStep::Reconcile | TickStep::Deliver => {
                if matches!(step, TickStep::Reconcile) {
                    self.reconcile_diagnostic(
                        cp.incident.as_mut().ok_or(Error::InvalidCheckpoint)?,
                        &observation,
                        now,
                        host,
                        provider,
                        staged,
                    )?;
                }
                if !staged {
                    self.deliver_escalation(&mut cp, &mut version, host)?;
                }
                status(&cp)
            }
        };
        self.save(host, &mut version, &mut cp)?;
        Ok(report(&cp, outcome))
    }

    fn deliver_escalation(
        &self,
        cp: &mut Checkpoint,
        version: &mut Option<u64>,
        host: &mut dyn Host,
    ) -> Result<(), Error> {
        let now = cp.last_check_ms;
        let Some(escalation) = cp.incident.as_mut().and_then(|i| i.escalation.as_mut()) else {
            return Ok(());
        };
        if escalation.queued
            || now < escalation.next_delivery_ms
            || escalation.deliveries >= self.policy.max_escalation_deliveries
        {
            return Ok(());
        }
        escalation.deliveries += 1;
        escalation.next_delivery_ms = now.saturating_add(self.policy.cooldown_ms);
        // Save the bounded attempt before queue delivery. A restart retries the
        // same key. Recompute the deadline once the delivery outcome is known.
        let before_delivery = cp.next_check_ms;
        self.save(host, version, cp)?;
        let escalation = cp
            .incident
            .as_mut()
            .and_then(|i| i.escalation.as_mut())
            .ok_or(Error::InvalidCheckpoint)?;
        escalation.queued = host.queue_escalation(escalation).is_ok();
        cp.next_check_ms = before_delivery;
        Ok(())
    }

    fn advance(
        &self,
        cp: &mut Checkpoint,
        o: &Observation,
        mut settle: Option<&mut dyn FnMut(&mut Incident, &Reservation)>,
    ) -> Result<TickStep, Error> {
        use TickStep::*;
        let now = cp.last_check_ms;
        validate_observation(o, &cp.scope, now)?;
        if needs_resync(cp, o) {
            return Ok(Report(Status::ResyncRequired));
        }
        cp.cursor = o.cursor;
        cp.source_revision = o.source_revision;
        let detected = self.assess_observation(o, cp);
        let program_only = settle.is_none();
        let mut retried = false;
        if let Some(incident) = cp.incident.as_mut() {
            let diagnosing = matches!(incident.phase, Phase::Diagnosing { .. });
            // A program pass cannot settle a reservation or overwrite a live
            // diagnostic, even when the new observation shows progress.
            if program_only && (diagnosing || incident.pending_settlement.is_some()) {
                return Ok(Report(Status::NeedsSupervisor));
            }
            if !diagnosing {
                if let (Some(reconcile), Some(reservation)) =
                    (settle.as_mut(), incident.pending_settlement.clone())
                {
                    reconcile(incident, &reservation);
                    retried = true;
                }
            }
            let resumed = o.progress.is_some_and(|p| {
                p.sequence > incident.id.progress_sequence && p.at_ms >= incident.opened_at_ms
            }) && !o.execution_unknown;
            let resolved = matches!(incident.phase, Phase::Resolved { .. });
            let recovering = !resolved && (o.terminal || resumed);
            let unknown = !resolved && o.execution_unknown && incident.escalation.is_none();
            if recovering || unknown {
                // Settle the original receipt without applying a late diagnosis.
                if let (Some(reconcile), Phase::Diagnosing { reservation, .. }) =
                    (settle, &incident.phase)
                {
                    let receipt = reservation.clone();
                    reconcile(incident, &receipt);
                }
                if recovering {
                    incident.phase = Phase::Resolved {
                        at_ms: now,
                        cursor: cp.cursor,
                    };
                    return Ok(Report(Status::Resolved));
                }
            }
            if resolved && retried {
                // Persist clearing the old receipt before opening another incident.
                return Ok(Report(if detected.is_some() {
                    Status::Blocked
                } else {
                    Status::Resolved
                }));
            }
        }
        let resolved = cp
            .incident
            .as_ref()
            .is_none_or(|i| matches!(i.phase, Phase::Resolved { .. }));
        if detected.is_none() {
            if o.expected_wait.is_some() && (program_only || resolved) {
                return Ok(Report(Status::ExpectedWait));
            }
            if resolved {
                return Ok(Report(Status::Healthy));
            }
        }
        let reason = detected
            .or_else(|| cp.incident.as_ref().map(|i| i.reason))
            .ok_or(Error::InvalidCheckpoint)?;
        if resolved {
            let sequence = o.progress.map_or(0, |p| p.sequence);
            if cp
                .incident
                .as_ref()
                .is_none_or(|i| sequence > i.id.progress_sequence)
            {
                cp.incident = Some(open_incident(reason, o, now));
                return Ok(Report(Status::Incident));
            }
            return Ok(Report(Status::Resolved));
        }
        let incident = cp.incident.as_mut().ok_or(Error::InvalidCheckpoint)?;
        incident.reason = reason;
        // Unknown side effects always require original-receipt reconciliation.
        if o.execution_unknown && incident.escalation.is_none() {
            block_diagnostic(incident, Block::UnknownUsage, o, now);
        }
        if retried || incident.escalation.is_some() {
            return Ok(Deliver);
        }
        match incident.phase {
            Phase::Diagnosing { .. } => return Ok(Reconcile),
            Phase::Blocked(_) if !program_only => return Ok(Deliver),
            Phase::Cooldown { until_ms } if now < until_ms => return Ok(Deliver),
            _ if detected.is_none() => return Ok(Deliver),
            _ => {}
        }
        let supervisor = match reason {
            Reason::ExecutionUnknown | Reason::MissingHeartbeat => {
                SupervisorReason::ReconcileReceipt
            }
            Reason::WaitExpired | Reason::EvidenceUnknown => SupervisorReason::DeterministicAnomaly,
            _ if program_only || self.model.is_none() => SupervisorReason::DiagnosticUnavailable,
            _ if incident.attempts >= self.policy.max_diagnostic_attempts => {
                block_diagnostic(incident, Block::AttemptLimit, o, now);
                return Ok(Deliver);
            }
            _ if incident.last_diagnostic_evidence_revision == Some(o.evidence_revision) => {
                SupervisorReason::PersistentAnomaly
            }
            _ => return Ok(Prepare),
        };
        escalate(incident, supervisor, o, now);
        Ok(Deliver)
    }

    fn save<H: CheckpointPort + ?Sized>(
        &self,
        host: &mut H,
        version: &mut Option<u64>,
        checkpoint: &mut Checkpoint,
    ) -> Result<(), Error> {
        checkpoint.next_check_ms = self.next_check_ms(checkpoint);
        *version = Some(host.save(*version, checkpoint)?);
        Ok(())
    }

    fn next_check_ms(&self, cp: &Checkpoint) -> u64 {
        let mut next = cp.next_check_ms;
        if let Some(incident) = &cp.incident {
            let deadline = match &incident.phase {
                Phase::Diagnosing { request, .. } => Some(request.deadline_ms),
                Phase::Cooldown { until_ms } => Some(*until_ms),
                _ => None,
            };
            if let Some(deadline) = deadline.filter(|at| *at > cp.last_check_ms) {
                next = next.min(deadline);
            }
            if let Some(escalation) = &incident.escalation {
                if !matches!(incident.phase, Phase::Resolved { .. })
                    && !escalation.queued
                    && escalation.deliveries < self.policy.max_escalation_deliveries
                    && escalation.next_delivery_ms > cp.last_check_ms
                {
                    next = next.min(escalation.next_delivery_ms);
                }
            }
        }
        next
    }

    fn begin_tick<H: CheckpointPort + ?Sized>(
        &self,
        scope: &Scope,
        clock: &dyn Clock,
        host: &mut H,
    ) -> Result<(Checkpoint, Option<u64>), Error> {
        if !valid_scope(scope) {
            return Err(Error::InvalidObservation);
        }
        let now = clock.now_ms();
        let stored = host.load(scope)?;
        let version = stored.as_ref().map(|s| s.version);
        let mut cp = stored.map(|s| s.checkpoint).unwrap_or_else(|| Checkpoint {
            scope: scope.clone(),
            cursor: 0,
            source_revision: 0,
            last_check_ms: now,
            next_check_ms: now,
            incident: None,
        });
        validate_checkpoint(&cp, scope)?;
        if now < cp.last_check_ms {
            return Err(Error::ClockRegression);
        }
        cp.last_check_ms = now;
        cp.next_check_ms = now.saturating_add(self.policy.check_interval_ms);
        Ok((cp, version))
    }

    fn assess_observation(&self, o: &Observation, cp: &mut Checkpoint) -> Option<Reason> {
        let now = cp.last_check_ms;
        if o.terminal {
            return None;
        }
        if o.execution_unknown {
            return Some(Reason::ExecutionUnknown);
        }
        if let Some(wait) = &o.expected_wait {
            if wait.progress_sequence != o.progress.map_or(0, |p| p.sequence)
                || wait.issued_at_ms > now
                || wait.until_ms <= wait.issued_at_ms
                || wait.until_ms - wait.issued_at_ms > self.policy.max_expected_wait_ms
                || !valid_id(&wait.evidence_ref)
            {
                return Some(Reason::EvidenceUnknown);
            }
            if now < wait.until_ms {
                // The same observation may resolve a previous incident. Keep
                // the new wait's deadline even when recovery returns early.
                cp.next_check_ms = cp.next_check_ms.min(wait.until_ms);
                return None;
            }
            return Some(Reason::WaitExpired);
        }
        if o.repeated_errors {
            return Some(Reason::RepeatedErrors);
        }
        if o.started_at_ms.is_none() {
            return Some(Reason::EvidenceUnknown);
        }
        if o.heartbeat_at_ms
            .is_some_and(|at| now.saturating_sub(at) >= self.policy.heartbeat_timeout_ms)
        {
            return Some(Reason::MissingHeartbeat);
        }
        if o.progress.is_some_and(|progress| {
            now.saturating_sub(progress.at_ms) >= self.policy.progress_timeout_ms
        }) {
            return Some(Reason::NoProgress);
        }
        // A start is not a heartbeat or a meaningful-progress measurement.
        // Producers that cannot persist either measurement remain unknown even
        // after a long execution; never diagnose its absence as measured loss.
        let (Some(heartbeat), Some(progress)) = (o.heartbeat_at_ms, o.progress) else {
            return Some(Reason::EvidenceUnknown);
        };
        // An unchanged revision may skip checks until this timestamp. A fresh
        // heartbeat must never push the progress deadline further out.
        cp.next_check_ms = cp
            .next_check_ms
            .min(heartbeat.saturating_add(self.policy.heartbeat_timeout_ms))
            .min(
                progress
                    .at_ms
                    .saturating_add(self.policy.progress_timeout_ms),
            );
        None
    }

    fn prepare(
        &self,
        incident: &mut Incident,
        o: &Observation,
        now: u64,
        host: &mut dyn Host,
        provider: &dyn ReadOnlyDiagnosticProvider,
        stage: Option<&mut staged::Stage>,
    ) -> Result<(), Error> {
        let model = self.model.as_ref().ok_or(Error::InvalidConfiguration)?;
        if provider.identity() != (model.provider.as_str(), model.model.as_str()) {
            block_diagnostic(incident, Block::Provider, o, now);
            return Ok(());
        }
        let input = if let Some(stage) = stage {
            let Some(input) = stage.input(model, o, incident.last_diagnostic_cursor) else {
                return Ok(());
            };
            input
        } else {
            host.diagnostic_input(&o.scope, incident.last_diagnostic_cursor, o)
        };
        let input = match input {
            Ok(input) if valid_input(&input, model, o, incident.last_diagnostic_cursor) => input,
            _ => {
                block_diagnostic(incident, Block::Input, o, now);
                return Ok(());
            }
        };
        let request = DiagnosticRequest {
            operation: OperationId {
                incident: incident.id.clone(),
                kind: OperationKind::Diagnostic(incident.attempts + 1),
            },
            model: model.clone(),
            input,
            deadline_ms: now.saturating_add(self.policy.diagnostic_timeout_ms),
        };
        match host.reserve(&request) {
            Ok(reservation)
                if reservation.operation == request.operation
                    && reservation.request.operation == reservation.operation
                    && reservation.request.input.scope == o.scope
                    && valid_id(&reservation.receipt) =>
            {
                incident.attempts += 1;
                if reservation.request.as_ref() != &request {
                    // A pre-checkpoint crash can leave an orphan reservation.
                    // Retain its charge and reconcile it, never reuse its token
                    // ceiling/model/input for this now-different request.
                    settle_usage(incident, &reservation, Usage::Unknown, host);
                    block_diagnostic(incident, Block::UnknownUsage, o, now);
                    return Ok(());
                }
                incident.last_diagnostic_evidence_revision = Some(o.evidence_revision);
                incident.pending_settlement = Some(reservation.clone());
                incident.phase = Phase::Diagnosing {
                    request: Box::new(request),
                    reservation,
                };
            }
            Ok(_) => return Err(Error::InvalidCheckpoint),
            Err(reason) => {
                block_diagnostic(incident, Block::Budget(reason), o, now);
            }
        }
        Ok(())
    }

    fn reconcile_diagnostic(
        &self,
        incident: &mut Incident,
        o: &Observation,
        now: u64,
        host: &mut dyn Host,
        provider: &mut dyn ReadOnlyDiagnosticProvider,
        staged_status: bool,
    ) -> Result<(), Error> {
        let Phase::Diagnosing {
            request,
            reservation,
        } = &incident.phase
        else {
            return Err(Error::InvalidCheckpoint);
        };
        let unavailable = if now >= request.deadline_ms {
            Some(Block::SessionTimeout)
        } else if self.model.as_ref() != Some(&request.model)
            || provider.identity()
                != (
                    request.model.provider.as_str(),
                    request.model.model.as_str(),
                )
        {
            Some(Block::Provider)
        } else {
            None
        };
        if let Some(block) = unavailable {
            let receipt = reservation.clone();
            reconcile_usage_without_advice(incident, &receipt, host, provider, staged_status);
            block_diagnostic(incident, block, o, now);
            return Ok(());
        }

        let (usage, result) = match provider.status(&request.operation) {
            Ok(DiagnosticStatus::Pending) => return Ok(()),
            Err(_) if staged_status => return Ok(()),
            Ok(DiagnosticStatus::Finished { diagnosis, usage }) => (usage, Ok(diagnosis)),
            Ok(DiagnosticStatus::Failed { usage }) => (usage, Err(Block::Provider)),
            Ok(DiagnosticStatus::OutcomeUnknown) | Err(_) => {
                (Usage::Unknown, Err(Block::UnknownUsage))
            }
        };
        // Checkpoint validation binds the receipt to this exact request. Keep
        // one copy only when settling, including when the charge must be retried.
        let reservation = reservation.clone();
        let settled = settle_usage(incident, &reservation, usage, host);
        let diagnosis = match result {
            Err(block) => {
                block_diagnostic(incident, block, o, now);
                return Ok(());
            }
            Ok(_) if !settled => {
                block_diagnostic(incident, Block::Budget(BudgetBlock::Unavailable), o, now);
                return Ok(());
            }
            Ok(value) => value,
        };
        let request = reservation.request;
        let usage_valid = matches!(usage, Usage::Known{input_tokens,output_tokens} if !request.model.exceeds_token_caps(input_tokens,output_tokens));
        let valid = !diagnosis.note.is_empty()
            && diagnosis.note.len() <= 4096
            && !diagnosis.evidence.is_empty()
            && diagnosis.evidence.len() <= request.model.max_evidence_refs
            && diagnosis
                .evidence
                .iter()
                .all(|id| request.input.references.iter().any(|r| r.id == *id));
        incident.last_diagnostic_cursor = request.input.through_cursor;
        if !usage_valid || !valid {
            // Invalid reported usage is a diagnostic failure even though its
            // charge is treated as unknown.
            incident.phase = Phase::Blocked(if usage_valid {
                Block::Input
            } else {
                Block::UnknownUsage
            });
            escalate(incident, SupervisorReason::InvalidDiagnostic, o, now);
            return Ok(());
        }

        if diagnosis.uncertain {
            escalate(incident, SupervisorReason::Uncertain, o, now);
        } else if let Advice::Escalate(reason) = diagnosis.advice {
            escalate(incident, reason, o, now);
        }
        incident.last_diagnosis = Some(DiagnosticRecord {
            operation: request.operation,
            source_revision: request.input.source_revision,
            through_cursor: request.input.through_cursor,
            at_ms: now,
            diagnosis,
        });
        incident.phase = Phase::Cooldown {
            until_ms: now.saturating_add(self.policy.cooldown_ms),
        };
        Ok(())
    }
}

fn valid_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256
}

fn settle_usage(
    incident: &mut Incident,
    reservation: &Reservation,
    usage: Usage,
    host: &mut dyn Host,
) -> bool {
    let usage = if usage == Usage::AwaitingProvider || !usage.valid_for(&reservation.request.model)
    {
        Usage::Unknown
    } else {
        usage
    };
    let settled = host.settle(reservation, usage).is_ok();
    incident.pending_settlement = (!settled).then(|| reservation.clone());
    incident.pending_settlement_usage = (!settled).then_some(usage);
    settled
}

fn reconcile_usage_without_advice(
    incident: &mut Incident,
    reservation: &Reservation,
    host: &mut dyn Host,
    provider: &mut dyn ReadOnlyDiagnosticProvider,
    staged_status: bool,
) {
    let usage = match incident.pending_settlement_usage {
        Some(Usage::AwaitingProvider) if !staged_status => return,
        Some(usage) if usage != Usage::AwaitingProvider => usage,
        None if !matches!(incident.phase, Phase::Diagnosing { .. }) => Usage::Unknown,
        _ if staged_status => match provider.status(&reservation.operation) {
            Ok(DiagnosticStatus::Pending) | Err(_) => {
                incident.pending_settlement = Some(reservation.clone());
                incident.pending_settlement_usage = Some(Usage::AwaitingProvider);
                return;
            }
            Ok(DiagnosticStatus::Finished { usage, .. } | DiagnosticStatus::Failed { usage }) => {
                usage
            }
            Ok(DiagnosticStatus::OutcomeUnknown) => Usage::Unknown,
        },
        _ => Usage::Unknown,
    };
    settle_usage(incident, reservation, usage, host);
}
fn valid_scope(scope: &Scope) -> bool {
    valid_id(&scope.project_id)
        && valid_id(&scope.work_id)
        && valid_id(&scope.assignment_id)
        && scope.generation > 0
        && scope.authority_epoch > 0
}

fn validate_checkpoint(cp: &Checkpoint, scope: &Scope) -> Result<(), Error> {
    if &cp.scope != scope || cp.next_check_ms < cp.last_check_ms {
        return Err(Error::InvalidCheckpoint);
    }
    let Some(i) = &cp.incident else {
        return Ok(());
    };
    let diagnostic_operation = |op: &OperationId| {
        op.incident == i.id
            && matches!(op.kind, OperationKind::Diagnostic(n) if n > 0 && n <= i.attempts)
    };
    if &i.id.scope != scope
        || i.opened_cursor > cp.cursor
        || i.source_revision > cp.source_revision
        || i.opened_at_ms > cp.last_check_ms
        || i.attempts > 8
        || i.last_diagnostic_cursor > cp.cursor
        || i.last_diagnostic_evidence_revision
            .is_some_and(|r| r > cp.source_revision)
        || i.pending_settlement.as_ref().is_some_and(|r| {
            !diagnostic_operation(&r.operation)
                || r.request.operation != r.operation
                || r.request.input.scope != *scope
                || !valid_id(&r.receipt)
        })
        || i.pending_settlement_usage.is_some_and(|usage| {
            matches!(i.phase, Phase::Diagnosing { .. })
                || i.pending_settlement
                    .as_ref()
                    .is_none_or(|r| !usage.valid_for(&r.request.model))
        })
        || i.last_diagnosis.as_ref().is_some_and(|r| {
            !diagnostic_operation(&r.operation)
                || r.source_revision > cp.source_revision
                || r.through_cursor > cp.cursor
                || r.at_ms > cp.last_check_ms
        })
        || i.escalation.as_ref().is_some_and(|e| {
            e.operation.incident != i.id
                || e.operation.kind != OperationKind::Escalation
                || e.deliveries > 8
                || e.source_revision > cp.source_revision
                || e.cursor > cp.cursor
                || (e.queued && e.deliveries == 0)
        })
    {
        return Err(Error::InvalidCheckpoint);
    }
    match &i.phase {
        Phase::Diagnosing {
            request,
            reservation,
        } if i.attempts == 0
            || request.operation.incident != i.id
            || request.operation.kind != OperationKind::Diagnostic(i.attempts)
            || reservation.operation != request.operation
            || reservation.request.as_ref() != request.as_ref()
            || !valid_id(&reservation.receipt)
            || request.input.scope != *scope
            || request.input.source_revision > cp.source_revision
            || request.input.through_cursor > cp.cursor
            || request.input.since_cursor > request.input.through_cursor
            || request.input.since_cursor != i.last_diagnostic_cursor
            || request.deadline_ms <= i.opened_at_ms =>
        {
            return Err(Error::InvalidCheckpoint)
        }
        Phase::Resolved { at_ms, cursor } if *at_ms > cp.last_check_ms || *cursor > cp.cursor => {
            return Err(Error::InvalidCheckpoint)
        }
        _ => {}
    }
    Ok(())
}

fn validate_observation(o: &Observation, scope: &Scope, now: u64) -> Result<(), Error> {
    if &o.scope != scope
        || o.cursor == 0
        || o.source_revision == 0
        || o.evidence_revision > o.source_revision
        || o.started_at_ms.is_some_and(|at| at > now)
        || o.heartbeat_at_ms.is_some_and(|at| at > now)
        || o.progress.is_some_and(|p| {
            p.sequence == 0 || p.at_ms > now || o.started_at_ms.is_some_and(|start| p.at_ms < start)
        })
    {
        return Err(Error::InvalidObservation);
    }
    Ok(())
}

fn valid_model(model: &Model) -> bool {
    valid_id(&model.provider)
        && valid_id(&model.model)
        && (1..=MAX_PROVIDER_INPUT_TOKENS).contains(&model.max_input_tokens)
        && (1..=MAX_OUTPUT_TOKENS).contains(&model.max_output_tokens)
        && (1..=MAX_EVIDENCE_BYTES).contains(&model.max_evidence_bytes)
        && (1..=MAX_EVIDENCE_REFS).contains(&model.max_evidence_refs)
}

fn valid_input_tokens(input_tokens: u32, model: &Model) -> bool {
    (1..=model.max_input_tokens).contains(&input_tokens)
}

fn valid_input(input: &DiagnosticInput, model: &Model, o: &Observation, since: u64) -> bool {
    valid_input_tokens(input.input_tokens, model) && valid_input_evidence(input, model, o, since)
}

fn valid_input_evidence(
    input: &DiagnosticInput,
    model: &Model,
    o: &Observation,
    since: u64,
) -> bool {
    input.scope == o.scope
        && input.source_revision == o.source_revision
        && input.since_cursor == since
        && input.through_cursor == o.cursor
        && input.since_cursor <= input.through_cursor
        && !input.summary.is_empty()
        && input
            .summary
            .len()
            .saturating_add(input.references.iter().map(|r| r.id.len()).sum::<usize>())
            <= model.max_evidence_bytes
        && !input.references.is_empty()
        && input.references.len() <= model.max_evidence_refs
        && input
            .references
            .iter()
            .all(|r| valid_id(&r.id) && r.revision > 0 && r.revision <= o.source_revision)
        && input.references.iter().enumerate().all(|(index, r)| {
            !input.references[..index]
                .iter()
                .any(|other| other.id == r.id)
        })
}

fn needs_resync(cp: &Checkpoint, o: &Observation) -> bool {
    o.cursor < cp.cursor
        || o.source_revision < cp.source_revision
        || matches!(o.kind, ObservationKind::Delta { previous_cursor }
            if o.cursor > cp.cursor && previous_cursor != cp.cursor)
}

fn open_incident(reason: Reason, observation: &Observation, now: u64) -> Incident {
    Incident {
        id: IncidentId {
            scope: observation.scope.clone(),
            progress_sequence: observation.progress.map_or(0, |p| p.sequence),
        },
        reason,
        opened_at_ms: now,
        opened_cursor: observation.cursor,
        source_revision: observation.source_revision,
        attempts: 0,
        last_diagnostic_cursor: observation.cursor,
        last_diagnostic_evidence_revision: None,
        last_diagnosis: None,
        pending_settlement: None,
        pending_settlement_usage: None,
        phase: Phase::Open,
        escalation: None,
    }
}

fn block_diagnostic(incident: &mut Incident, block: Block, o: &Observation, now: u64) {
    let reason = match block {
        Block::Budget(_) => SupervisorReason::BudgetBlocked,
        Block::Provider => SupervisorReason::DiagnosticUnavailable,
        Block::Input => SupervisorReason::InvalidDiagnostic,
        Block::SessionTimeout => SupervisorReason::DiagnosticTimeout,
        Block::UnknownUsage => SupervisorReason::ReconcileReceipt,
        Block::AttemptLimit => SupervisorReason::PersistentAnomaly,
    };
    incident.phase = Phase::Blocked(block);
    escalate(incident, reason, o, now);
}

fn escalate(incident: &mut Incident, reason: SupervisorReason, o: &Observation, now: u64) {
    if incident.escalation.is_none() {
        incident.escalation = Some(Escalation {
            operation: OperationId {
                incident: incident.id.clone(),
                kind: OperationKind::Escalation,
            },
            reason,
            source_revision: o.source_revision,
            cursor: o.cursor,
            deliveries: 0,
            queued: false,
            next_delivery_ms: now,
        });
    }
}

fn status(cp: &Checkpoint) -> Status {
    let Some(incident) = &cp.incident else {
        return Status::Healthy;
    };
    if matches!(incident.phase, Phase::Resolved { .. }) {
        return Status::Resolved;
    }
    if incident.escalation.is_some() {
        return Status::NeedsSupervisor;
    }
    match incident.phase {
        Phase::Open => Status::Incident,
        Phase::Diagnosing { .. } => Status::Diagnosing,
        Phase::Cooldown { .. } => Status::Cooldown,
        Phase::Blocked(_) => Status::Blocked,
        Phase::Resolved { .. } => Status::Resolved,
    }
}

fn report(cp: &Checkpoint, status: Status) -> Report {
    Report {
        status,
        incident: cp.incident.as_ref().map(|i| i.id.clone()),
        next_check_ms: cp.next_check_ms,
    }
}
