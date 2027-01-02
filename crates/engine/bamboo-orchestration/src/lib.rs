//! Bounded Ready Work orchestration over the existing canonical Ticket ledger.
//!
//! A process-local Host policy grants one initial attempt per Work. This crate
//! owns selection and wake/retry state only; the Host checks current eligibility
//! and dispatches through its existing worker runtime. Durable retry metadata
//! uses a narrow Host storage port, never a second Task/lease or recovered grant.
pub mod autonomy;
pub mod batch;
pub mod conditions;
pub mod delivery;
pub mod delivery_targets;
pub mod discovery;
pub mod dispatch;
pub mod handoff;
pub mod managed_session;
pub mod managed_work;
pub mod parent_work;
pub mod patrol;
pub mod process;
pub mod project_scan;
pub mod scheduling;
pub mod scoped_actions;
pub mod session_capabilities;
pub mod status;
pub mod supervision;
pub mod ticket_actions;
pub mod ticket_links;
pub mod ticket_progress;
pub mod verification;
pub mod work_lifetime;
pub mod work_review;
pub mod worker_matching;
pub mod world;
pub mod write_scope;

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use async_trait::async_trait;
use bamboo_tickets::{
    AssignmentState, Authority, ClaimCandidate, ClaimDecision, Command, DispatchSpec, Error,
    ExecutionWorkspace, Operation, Result, ScopeBinding, Snapshot, SnapshotRef, TicketService,
    WorkState, CLAIM_CANDIDATE_LIMIT,
};
use tokio::{
    sync::{MutexGuard, Notify},
    task::JoinHandle,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

pub mod ready_recovery;
mod ready_status;
use ready_recovery::{ReadyRecovery, RetryContext, RetryGate, RetryPermit};
use ready_status::AdmissionPass;
pub use ready_status::{ReadyAdmissionIssue, ReadyPolicyObserver, ReadyPolicyStatus};

const RECONCILE_INTERVAL: Duration = Duration::from_secs(5);
const MIN_WAKE_INTERVAL: Duration = Duration::from_millis(100);
const TRANSIENT_ATTEMPT_LIMIT: u8 = 3;

/// Scope-wide Work admission applies to direct and scheduled Starts.
pub fn check_work_dispatch_capacity(snapshot: &Snapshot, limit: Option<NonZeroU32>) -> Result<()> {
    if let Some(limit) = limit {
        if snapshot.occupied_dispatch_slots() >= limit.get() as usize {
            return Err(Error::ResourceBlocked(format!(
                "Parallel Work limit reached ({limit}). Retry when a slot is available."
            )));
        }
    }
    Ok(())
}

/// One explicitly authorized initial attempt, never a client/model DTO.
#[derive(Clone, Debug)]
pub struct ReadyWorkGrant {
    pub work_id: String,
    pub contract_revision: u64,
    pub context_hash: String,
    pub workspace: ExecutionWorkspace,
}

/// A finite single-Project Host decision, never persisted or deserialized.
/// Generation-zero Work only: retries, continuations, cumulative Work budgets
/// and foreground/background fairness remain outside this slice.
#[derive(Clone, Debug)]
pub struct ReadyWorkPolicy {
    pub project_id: bamboo_domain::ProjectId,
    pub grants: Vec<ReadyWorkGrant>,
    pub capacity: usize,
    /// Initial native run ceiling; this is not a cumulative money budget.
    pub max_rounds: u32,
    pub lifetime: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadyBlockKind {
    Configuration,
    Permission,
    Resource,
    Transient,
    OutcomeUnknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadyReconcile {
    Disabled,
    Idle,
    Deferred {
        work_id: String,
        next_check_at_ms: u64,
        attempts: u8,
        reason: String,
    },
    CapacityBlocked {
        occupied: usize,
        capacity: usize,
    },
    Blocked {
        work_id: String,
        kind: ReadyBlockKind,
        reason: String,
    },
    Dispatched {
        work_id: String,
        dispatch_key: String,
    },
}

/// A typed observation of the Host's existing dispatch path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadyDispatch {
    Observed {
        dispatch_key: String,
    },
    Blocked {
        kind: ReadyBlockKind,
        reason: String,
    },
}

/// A process-local tighten-only check carried to the outer Host's real commit
/// and Child-admission points. It is never serialized or recovered as a grant.
#[derive(Clone)]
pub struct ReadyAdmissionFence {
    expires: Instant,
    retry: Option<ready_recovery::RetryDeadline>,
    revoked: CancellationToken,
    patrol_policy: Option<Arc<ReadyWorkPolicy>>,
}

impl std::fmt::Debug for ReadyAdmissionFence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadyAdmissionFence")
            .field("expires", &self.expires)
            .finish_non_exhaustive()
    }
}

impl ReadyAdmissionFence {
    /// Match the currently adopted execution to the original Ready decision
    /// before preparing or releasing semantic evidence.
    pub fn check_semantic_scope(&self, snapshot: &Snapshot, scope: &patrol::Scope) -> Result<()> {
        self.check()?;
        let denied = || Error::denied("Semantic patrol differs from the Ready grant");
        let policy = self.patrol_policy.as_ref().ok_or_else(denied)?;
        let grant = policy
            .grants
            .iter()
            .find(|grant| grant.work_id == scope.work_id)
            .ok_or_else(denied)?;
        let work = snapshot.tickets.get(&scope.work_id).ok_or_else(denied)?;
        let assignment = snapshot
            .assignments
            .get(&scope.assignment_id)
            .ok_or_else(denied)?;
        if scope.project_id != policy.project_id.as_str()
            || snapshot.project.links.get(&work.id) != Some(&policy.project_id)
            || work.active_assignment.as_ref() != Some(&assignment.id)
            || work.contract_revision != grant.contract_revision
            || assignment.work_id != work.id
            || assignment.contract_revision != grant.contract_revision
            || assignment.generation != scope.generation
            || assignment.authority_epoch != scope.authority_epoch
            || assignment.workspace.as_ref() != Some(&grant.workspace)
            || snapshot.project.assignment_contexts.get(&assignment.id) != Some(&grant.context_hash)
        {
            return Err(denied());
        }
        Ok(())
    }

    /// A staged program notice has no retry admission or model permission.
    /// Its caller must cancel this gate on drop; the Inbox checks its deadline
    /// under the actual synchronous publication mutex, including late disk jobs.
    pub fn patrol_notice_gate(&self) -> Result<bamboo_domain::AdmissionGate> {
        self.check()?;
        Error::block_if(
            self.retry.is_some(),
            "Patrol notice cannot use a retry admission fence",
        )?;
        Ok(bamboo_domain::AdmissionGate::with_deadline(
            self.expires.into_std(),
        ))
    }

    pub fn check(&self) -> Result<()> {
        if self.revoked.is_cancelled() {
            return Err(Error::blocked("Host policy revoked before admission"));
        }
        if Instant::now() >= self.expires {
            return Err(Error::blocked("Host policy expired before admission"));
        }
        if let Some(retry) = &self.retry {
            retry.check()?;
        }
        Ok(())
    }
}

/// Trusted Host seam; implementations re-read live authority/resources and use
/// the canonical Start receipt and worker runtime, never a second Task or lease.
#[async_trait]
pub trait ReadyWorkHost: Send + Sync {
    async fn authority(&self) -> Result<(Arc<TicketService>, Authority)>;
    async fn check_budget(&self, max_rounds: u32) -> Result<()>;
    async fn work_dispatch_capacity(&self) -> Option<NonZeroU32> {
        None
    }
    /// Observe only the Works selected by this already installed Host policy.
    /// The Host may stage a bounded decision notice or a diagnostic under
    /// this live fence and the canonical Work budget. The pass grants no
    /// additional execution authority.
    async fn reconcile_program_patrol(
        &self,
        _selection: &patrol::program::ProgramSelection<'_>,
        _fence: &ReadyAdmissionFence,
    ) -> Result<()> {
        Ok(())
    }
    /// Candidate preflight for a fresh Start, never a replacement for the
    /// immutable dispatch checks required when ensuring an existing intent.
    async fn preflight(&self, command: &Command) -> Result<()>;
    /// Revalidate the original spec against current Host resources before any
    /// pending admission; do not substitute the Work's newer context candidate.
    async fn ensure(
        &self,
        key: &str,
        spec: &DispatchSpec,
        max_rounds: u32,
    ) -> Result<ReadyDispatch>;
    async fn dispatch(&self, command: &Command, max_rounds: u32) -> Result<ReadyDispatch>;
    /// Concrete Hosts check this again after internal awaits, before a new
    /// Start and before admitting a prepared canonical Child.
    async fn dispatch_fenced(
        &self,
        command: &Command,
        max_rounds: u32,
        fence: &ReadyAdmissionFence,
    ) -> Result<ReadyDispatch> {
        fence.check()?;
        self.dispatch(command, max_rounds).await
    }
    async fn ensure_fenced(
        &self,
        key: &str,
        spec: &DispatchSpec,
        max_rounds: u32,
        fence: &ReadyAdmissionFence,
    ) -> Result<ReadyDispatch> {
        fence.check()?;
        self.ensure(key, spec, max_rounds).await
    }
}

struct InstalledPolicy {
    policy: Arc<ReadyWorkPolicy>,
    binding: ScopeBinding,
    epoch: u64,
    expires: Instant,
    revoked: CancellationToken,
    failures: BTreeMap<String, u8>,
    stopped: BTreeMap<String, ReadyReconcile>,
    admission_issues: Option<Vec<ReadyAdmissionIssue>>,
}

struct Worker {
    shutdown: CancellationToken,
    handle: JoinHandle<()>,
}

#[derive(Default)]
struct PolicyGeneration {
    revoked: CancellationToken,
    active: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct PolicyControl {
    current: Arc<PolicyGeneration>,
    // An aborted revoke must not orphan an older synchronous admission call.
    // Calls hold their generation strongly until their active guard is dropped.
    retired: Vec<Weak<PolicyGeneration>>,
}

/// Process-local policy, bounded reconciliation and one event-driven worker.
#[derive(Default)]
pub struct ReadyWorkScheduler {
    state: tokio::sync::Mutex<Option<InstalledPolicy>>,
    // Captured before install's first await. Replacing this root on revoke
    // invalidates old policies/fences without waiting for an async Host call.
    revocation: Mutex<PolicyControl>,
    wake: Arc<Notify>,
    worker: Mutex<Option<Worker>>,
    recovery: Option<ReadyRecovery>,
}

impl ReadyWorkScheduler {
    /// Permission observation only; it proves no execution or progress. Never
    /// wait behind queue backpressure: an owner must still be able to revoke.
    pub fn policy_is_active(&self) -> Option<bool> {
        self.policy_status(None).map(|status| status.active)
    }

    /// Host-only retry metadata; installing this store does not install a policy.
    pub fn with_recovery(
        store: Arc<dyn ready_recovery::ReadyRetryStore>,
        clock: Arc<dyn ready_recovery::ReadyRetryClock>,
    ) -> Self {
        Self {
            recovery: Some(ReadyRecovery::new(store, clock)),
            ..Self::default()
        }
    }

    fn current_generation(&self) -> Arc<PolicyGeneration> {
        self.revocation
            .lock()
            .expect("Ready policy revocation")
            .current
            .clone()
    }

    // Both install and reconcile enter the generation before taking state.
    // Keep the generation active through the entire operation so revoke can
    // wait for any in-flight synchronous admission, even after cancellation.
    async fn lock_policy<'a>(
        &'a self,
        generation: &'a PolicyGeneration,
        revoked: &CancellationToken,
    ) -> Option<(MutexGuard<'a, ()>, MutexGuard<'a, Option<InstalledPolicy>>)> {
        let active = tokio::select! {
            biased;
            _ = revoked.cancelled() => return None,
            active = generation.active.lock() => active,
        };
        if revoked.is_cancelled() {
            return None;
        }
        let state = tokio::select! {
            biased;
            _ = revoked.cancelled() => return None,
            state = self.state.lock() => state,
        };
        // A completed lock future can win a cross-thread cancellation race.
        // Never let an old pass use or clear a newer explicit installation.
        (!revoked.is_cancelled()).then_some((active, state))
    }

    pub async fn install(&self, host: &dyn ReadyWorkHost, policy: ReadyWorkPolicy) -> Result<()> {
        self.install_observed(host, policy).await.map(drop)
    }

    /// Install with an observation handle that does not keep the grant alive.
    pub async fn install_observed(
        &self,
        host: &dyn ReadyWorkHost,
        policy: ReadyWorkPolicy,
    ) -> Result<ReadyPolicyObserver> {
        let mut work_ids = BTreeSet::new();
        if !(1..=3).contains(&policy.capacity)
            || policy.grants.is_empty()
            || policy.grants.len() > CLAIM_CANDIDATE_LIMIT
            || policy.max_rounds == 0
            || policy.lifetime.is_zero()
            || policy.lifetime > Duration::from_secs(3600)
            || policy.grants.iter().any(|grant| {
                !work_ids.insert(&grant.work_id)
                    || grant.work_id.is_empty()
                    || grant.work_id.len() > 256
                    || grant.contract_revision == 0
                    || grant.context_hash.len() != 64
                    || !grant
                        .context_hash
                        .bytes()
                        .all(|byte| byte.is_ascii_hexdigit())
            })
        {
            return Err(Error::invalid("invalid bounded Ready Work policy"));
        }
        let generation = self.current_generation();
        let revoked = generation.revoked.child_token();
        let installation_revoked = || Error::blocked("Host policy revoked before installation");
        let (_active, mut state) = self
            .lock_policy(&generation, &revoked)
            .await
            .ok_or_else(installation_revoked)?;
        if state
            .as_ref()
            .is_some_and(|old| !old.revoked.is_cancelled())
        {
            return Err(Error::invalid("revoke the previous Host policy first"));
        }
        // An old revoked policy grants nothing, even while a new explicit
        // installation is still checking current Host authority and budgets.
        *state = None;
        let validation = async {
            let (service, _) = host.authority().await?;
            let snapshot = service.published()?.1;
            host.check_budget(policy.max_rounds).await?;
            Ok::<_, Error>(snapshot)
        };
        let snapshot = tokio::select! {
            biased;
            _ = revoked.cancelled() => return Err(installation_revoked()),
            result = validation => result?,
        };
        let policy = Arc::new(policy);
        let observer = ReadyPolicyObserver(Arc::downgrade(&policy));
        *state = Some(InstalledPolicy {
            admission_issues: None,
            expires: Instant::now() + policy.lifetime,
            revoked,
            policy,
            binding: snapshot.binding,
            epoch: snapshot.authority_epoch,
            failures: BTreeMap::new(),
            stopped: BTreeMap::new(),
        });
        drop(state);
        self.wake();
        Ok(observer)
    }

    /// Cancel current/pending installs and admission waits, then drain the old
    /// generation's in-flight synchronous commit. A new explicit install cannot
    /// delay this barrier. Already admitted execution retains the existing
    /// stop/ACK/resource protocol; its Task is not cancelled.
    pub async fn revoke(&self) {
        let pending = {
            let mut control = self.revocation.lock().expect("Ready policy revocation");
            control.retired.retain(|old| old.strong_count() > 0);
            let previous = std::mem::take(&mut control.current);
            previous.revoked.cancel();
            control.retired.push(Arc::downgrade(&previous));
            control
                .retired
                .iter()
                .filter_map(Weak::upgrade)
                .collect::<Vec<_>>()
        };
        self.wake();
        for generation in pending {
            let _active = generation.active.lock().await;
        }
    }

    pub fn wake(&self) {
        self.wake.notify_one();
    }

    /// At most one existing intent reconciliation or one new Start per pass.
    /// A scope conflict requires fresh eligibility, never a refreshed CAS alone.
    pub async fn reconcile(&self, host: &dyn ReadyWorkHost) -> Result<ReadyReconcile> {
        let generation = self.current_generation();
        let cancelled = generation.revoked.child_token();
        let Some((_active, mut state)) = self.lock_policy(&generation, &cancelled).await else {
            return Ok(ReadyReconcile::Disabled);
        };
        let Some(installed) = state.as_mut() else {
            return Ok(ReadyReconcile::Disabled);
        };
        if installed.revoked.is_cancelled() || Instant::now() >= installed.expires {
            *state = None;
            return Ok(ReadyReconcile::Disabled);
        }
        // Dropping an unfinished pass must not expose partial or stale reports.
        installed.admission_issues = None;
        let mut pass = AdmissionPass::default();
        let revoked = installed.revoked.clone();
        let result = tokio::select! {
            biased;
            _ = revoked.cancelled() => Ok(ReadyReconcile::Disabled),
            result = self.reconcile_installed(host, installed, &mut pass) => result,
        };
        match &result {
            Ok(ReadyReconcile::Disabled) => *state = None,
            Ok(report) => installed.admission_issues = Some(pass.finish(report)),
            Err(_) => {}
        }
        result
    }

    async fn reconcile_installed(
        &self,
        host: &dyn ReadyWorkHost,
        installed: &mut InstalledPolicy,
        pass: &mut AdmissionPass,
    ) -> Result<ReadyReconcile> {
        let policy = Arc::clone(&installed.policy);
        host.check_budget(policy.max_rounds).await?;
        let (service, authority) = host.authority().await?;
        let (_, snapshot) = service.published()?;
        if snapshot.binding != installed.binding || snapshot.authority_epoch != installed.epoch {
            return Ok(ReadyReconcile::Disabled);
        }
        let mut patrol_fence = self.admission_fence(installed, None);
        patrol_fence.patrol_policy = Some(policy.clone());
        let work_ids: Vec<_> = policy
            .grants
            .iter()
            .map(|grant| grant.work_id.clone())
            .collect();
        let selection = patrol::program::ProgramSelection {
            project_id: &policy.project_id,
            work_ids: &work_ids,
        };
        if let Err(error) = host
            .reconcile_program_patrol(&selection, &patrol_fence)
            .await
        {
            // A degraded observer never changes Work facts or blocks otherwise
            // legal dispatch. Keep the actual error visible for the next pass.
            tracing::warn!(%error, "Ready Work patrol remains unavailable");
        }
        patrol_fence.check()?;
        // Patrol accounting may advance HEAD while preserving the execution
        // facts. Any later Start or retry still uses a fresh canonical view.
        let (commit, snapshot) = service.published()?;
        if snapshot.binding != installed.binding || snapshot.authority_epoch != installed.epoch {
            return Ok(ReadyReconcile::Disabled);
        }
        let mut candidates = Vec::new();
        let mut pending_wait = None;
        let mut objectives = snapshot.objective_scope();
        for grant in &policy.grants {
            if let Some(report) = installed.stopped.get(&grant.work_id) {
                pass.record(report.clone());
                continue;
            }
            let Some(work) = snapshot.tickets.get(&grant.work_id) else {
                continue;
            };
            if !objectives.is_open(work) {
                continue;
            }
            let active = work
                .active_assignment
                .as_ref()
                .and_then(|id| snapshot.assignments.get(id));
            let pending = active.filter(|assignment| {
                assignment.state == AssignmentState::DispatchPending
                    && assignment.runtime.is_none()
                    && assignment.authority_epoch == installed.epoch
                    && assignment.generation == 1
            });
            if pending.is_none()
                && (work.generation != 0
                    || work.state != WorkState::Ready
                    || work.paused
                    || work.archived
                    || work.active_assignment.is_some())
            {
                if self.recovery.is_some()
                    && active.is_some_and(|assignment| {
                        assignment.state == AssignmentState::OutcomeUnknown
                    })
                {
                    let report = ReadyReconcile::Blocked {
                        work_id: work.id.clone(), kind: ReadyBlockKind::OutcomeUnknown,
                        reason: "canonical execution outcome is unknown; original receipt reconciliation required".into(),
                    };
                    pending_wait.get_or_insert(report.clone());
                    pass.record(report);
                }
                continue;
            }
            let permit = if let Some(recovery) = &self.recovery {
                match recovery
                    .check(RetryContext {
                        binding: &installed.binding,
                        project_id: &policy.project_id,
                        grant,
                        max_rounds: policy.max_rounds,
                        remaining: installed.expires.saturating_duration_since(Instant::now()),
                        snapshot: &snapshot,
                        pending_key: pending.map(|assignment| assignment.dispatch_key.as_str()),
                    })
                    .await
                    .unwrap_or_else(|error| {
                        RetryGate::Report(ReadyReconcile::Blocked {
                            work_id: work.id.clone(),
                            kind: ReadyBlockKind::Resource,
                            reason: format!("durable retry metadata unavailable: {error}"),
                        })
                    }) {
                    RetryGate::Permit(permit) => Some(permit),
                    RetryGate::Report(report) => {
                        if pending.is_some() {
                            pending_wait.get_or_insert(report.clone());
                        }
                        pass.record(report);
                        continue;
                    }
                }
            } else {
                None
            };
            let eligible = async {
                // A committed pending attempt keeps its adopted context. A
                // newer Work candidate is only eligible for a future Start.
                let context_hash = match pending {
                    Some(assignment) => snapshot.project.assignment_contexts.get(&assignment.id),
                    None => snapshot.project.work_contexts.get(&work.id),
                };
                Error::deny_if(
                    snapshot.project.links.get(&work.id) != Some(&policy.project_id)
                        || context_hash != Some(&grant.context_hash)
                        || work.contract_revision != grant.contract_revision,
                    "Host Project/context decision is stale",
                )?;
                if pending.is_none() {
                    if !dispatch::eligible_in(
                        &mut objectives,
                        &policy.project_id,
                        work,
                        dispatch::Route::Ready,
                    ) {
                        return Err(Error::blocked("Ticket prerequisites are not satisfied"));
                    }
                    let command = Command {
                        operation_id: String::new(),
                        binding: snapshot.binding.clone(),
                        expected_seq: snapshot.seq,
                        expected_epoch: snapshot.authority_epoch,
                        source: None,
                        operations: vec![Operation::Start {
                            work_id: work.id.clone(),
                            temp_id: "assignment".into(),
                            workspace: Some(grant.workspace.clone()),
                        }],
                    };
                    host.preflight(&command).await?;
                }
                // Pending attempts reach ensure_fenced with their immutable
                // spec; the Host checks that spec's live resources before send.
                Error::block_if(
                    !scheduling::workspace_available(
                        &snapshot,
                        &grant.workspace,
                        pending.map(|own| own.id.as_str()),
                    ),
                    "workspace still has an execution/effect owner",
                )?;
                if let Some(assignment) = pending {
                    let intent = &snapshot.intents[&assignment.dispatch_key];
                    Error::deny_if(
                        intent.immutable_spec.project_context_hash.as_ref()
                            != Some(&grant.context_hash)
                            || intent.immutable_spec.workspace.as_ref() != Some(&grant.workspace),
                        "pending intent differs from Host decision",
                    )?;
                }
                Ok(())
            }
            .await;
            if let Err(error) = eligible {
                // Board and Project revisions are independent. A new board
                // commit fences the whole selection before Start reservation.
                // On the same board a stale Project resource blocks only this
                // grant, leaving unrelated grants eligible.
                if matches!(error, Error::RevisionConflict) && service.published_commit()? != commit
                {
                    return Err(error);
                }
                let report = self
                    .dispatch_report(installed, &work.id, permit, Err(error), &service)
                    .await?;
                if pending.is_some() {
                    return Ok(report);
                }
                pass.record(report);
                continue;
            }
            if let Some(assignment) = pending {
                let intent = &snapshot.intents[&assignment.dispatch_key];
                let permit = if let (Some(recovery), Some(permit)) = (&self.recovery, permit) {
                    Some(
                        recovery
                            .reserve_intent(
                                permit,
                                &assignment.dispatch_key,
                                &intent.immutable_spec,
                            )
                            .await?,
                    )
                } else {
                    None
                };
                self.check_admission_time(installed, permit.as_ref())?;
                host.check_budget(policy.max_rounds).await?;
                self.check_admission_time(installed, permit.as_ref())?;
                let fence = self.admission_fence(installed, permit.as_ref());
                let result = host
                    .ensure_fenced(
                        &assignment.dispatch_key,
                        &intent.immutable_spec,
                        policy.max_rounds,
                        &fence,
                    )
                    .await;
                return self
                    .dispatch_report(installed, &work.id, permit, result, &service)
                    .await;
            }
            // Keep retry authorization attached to the candidate through ranking.
            candidates.push((work, &grant.workspace, permit));
        }

        // Present only the winning candidate to the ledger for its own
        // capacity and eligibility checks. No need to clone discarded workspaces.
        let selected = if candidates.len() > 1 {
            let schedule = scheduling::Schedule::new(&snapshot);
            candidates
                .into_iter()
                .min_by_key(|(work, _, _)| schedule.rank(work))
        } else {
            candidates.pop()
        };
        let candidate = selected
            .as_ref()
            .map(|(work, workspace, _)| ClaimCandidate {
                work_id: work.id.clone(),
                workspace: Some((*workspace).clone()),
            });
        let observed = SnapshotRef {
            commit,
            seq: snapshot.seq,
            authority_epoch: snapshot.authority_epoch,
        };
        let operation_id = format!("host-ready/{}/{}", snapshot.authority_epoch, snapshot.seq);
        let capacity = host
            .work_dispatch_capacity()
            .await
            .map_or(policy.capacity, |limit| {
                policy.capacity.min(limit.get() as usize)
            });
        match service.prepare_ready_claim(
            &authority,
            &observed,
            &operation_id,
            candidate.as_slice(),
            capacity,
        )? {
            ClaimDecision::CapacityBlocked { occupied, capacity } => {
                Ok(pending_wait.unwrap_or(ReadyReconcile::CapacityBlocked { occupied, capacity }))
            }
            ClaimDecision::NoEligibleWork => Ok(pass.first.take().unwrap_or(ReadyReconcile::Idle)),
            ClaimDecision::Prepared(command) => {
                let work_id = match &command.operations[0] {
                    Operation::Start { work_id, .. } => work_id,
                    _ => unreachable!(),
                };
                if Instant::now() >= installed.expires {
                    return Ok(ReadyReconcile::Disabled);
                }
                host.check_budget(policy.max_rounds).await?;
                let permit = if let Some(recovery) = &self.recovery {
                    let permit = selected
                        .filter(|(work, _, _)| &work.id == work_id)
                        .and_then(|(_, _, permit)| permit)
                        .ok_or_else(|| {
                            Error::unavailable("selected Work has no durable retry check")
                        })?;
                    Some(recovery.reserve_start(permit, &command).await?)
                } else {
                    None
                };
                self.check_admission_time(installed, permit.as_ref())?;
                let fence = self.admission_fence(installed, permit.as_ref());
                let result = host
                    .dispatch_fenced(&command, policy.max_rounds, &fence)
                    .await;
                // Only a new Start may return its reservation on a revision
                // conflict. A pending intent has already committed to the ledger.
                if matches!(result, Err(Error::RevisionConflict)) {
                    if let (Some(recovery), Some(permit)) = (&self.recovery, permit) {
                        recovery.conflict(permit).await?;
                    }
                    return Err(Error::RevisionConflict);
                }
                self.dispatch_report(installed, work_id, permit, result, &service)
                    .await
            }
        }
    }

    fn check_admission_time(
        &self,
        installed: &InstalledPolicy,
        permit: Option<&RetryPermit>,
    ) -> Result<()> {
        if installed.revoked.is_cancelled() {
            return Err(Error::blocked("Host policy revoked before admission"));
        }
        if Instant::now() >= installed.expires {
            return Err(Error::blocked("Host policy expired before admission"));
        }
        if let (Some(recovery), Some(permit)) = (&self.recovery, permit) {
            recovery.check_time(permit)?;
        }
        Ok(())
    }

    fn admission_fence(
        &self,
        installed: &InstalledPolicy,
        permit: Option<&RetryPermit>,
    ) -> ReadyAdmissionFence {
        ReadyAdmissionFence {
            expires: installed.expires,
            revoked: installed.revoked.clone(),
            patrol_policy: None,
            retry: self
                .recovery
                .as_ref()
                .zip(permit)
                .map(|(recovery, permit)| recovery.deadline(permit)),
        }
    }

    async fn dispatch_report(
        &self,
        installed: &mut InstalledPolicy,
        work_id: &str,
        permit: Option<RetryPermit>,
        result: Result<ReadyDispatch>,
        service: &TicketService,
    ) -> Result<ReadyReconcile> {
        let (kind, reason) = match result {
            Ok(ReadyDispatch::Observed { dispatch_key }) => {
                if let (Some(recovery), Some(permit)) = (&self.recovery, permit) {
                    recovery
                        .observed(permit, &dispatch_key, &service.published()?.1)
                        .await?;
                }
                return Ok(ReadyReconcile::Dispatched {
                    work_id: work_id.to_owned(),
                    dispatch_key,
                });
            }
            Ok(ReadyDispatch::Blocked { kind, reason }) => (kind, reason),
            Err(error) => (classify_block(&error), error.to_string()),
        };
        if let (Some(recovery), Some(permit)) = (&self.recovery, permit) {
            recovery
                .failure(permit, kind, reason, &service.published()?.1)
                .await
        } else {
            Ok(remember_failure(installed, work_id, kind, reason))
        }
    }

    pub fn spawn(self: &Arc<Self>, host: Weak<dyn ReadyWorkHost>, shutdown: CancellationToken) {
        let mut slot = self.worker.lock().expect("Ready worker handle");
        if slot.is_some() {
            return;
        }
        let shutdown = shutdown.child_token();
        let cancel = shutdown.clone();
        let weak = Arc::downgrade(self);
        let wake = self.wake.clone();
        let handle = tokio::spawn(async move {
            let mut interval = tokio::time::interval(RECONCILE_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    _ = wake.notified() => {},
                    _ = interval.tick() => {},
                }
                let (Some(scheduler), Some(host)) = (weak.upgrade(), host.upgrade()) else {
                    break;
                };
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    result = scheduler.reconcile(host.as_ref()) => if let Err(error) = result {
                        tracing::debug!(%error, "Ready Work retained for bounded reconciliation");
                    },
                }
                drop((scheduler, host));
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(MIN_WAKE_INTERVAL) => {},
                }
            }
        });
        *slot = Some(Worker { shutdown, handle });
    }

    /// Stop and join this worker only; never cancel the Host's parent token.
    pub async fn shutdown(&self) {
        let worker = self.worker.lock().expect("Ready worker handle").take();
        if let Some(worker) = worker {
            worker.shutdown.cancel();
            let _ = worker.handle.await;
        }
    }
}

fn remember_failure(
    installed: &mut InstalledPolicy,
    work_id: &str,
    kind: ReadyBlockKind,
    reason: String,
) -> ReadyReconcile {
    let failures = installed.failures.entry(work_id.into()).or_default();
    if kind == ReadyBlockKind::Transient {
        *failures = failures.saturating_add(1);
    }
    let report = ReadyReconcile::Blocked {
        work_id: work_id.into(),
        kind,
        reason,
    };
    if matches!(
        kind,
        ReadyBlockKind::Configuration | ReadyBlockKind::Permission | ReadyBlockKind::OutcomeUnknown
    ) || *failures >= TRANSIENT_ATTEMPT_LIMIT
    {
        installed.stopped.insert(work_id.into(), report.clone());
    }
    report
}

fn classify_block(error: &Error) -> ReadyBlockKind {
    match error {
        Error::ScopeDenied(_) => ReadyBlockKind::Permission,
        Error::InvalidTransition(_)
        | Error::ContextBudgetExceeded
        | Error::Json(_)
        | Error::RevisionConflict
        | Error::DependencyCycle => ReadyBlockKind::Configuration,
        Error::Io(error) if error.kind() == std::io::ErrorKind::NotFound => {
            ReadyBlockKind::Configuration
        }
        Error::Io(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
            ReadyBlockKind::Permission
        }
        Error::ResourceBlocked(_) => ReadyBlockKind::Resource,
        _ => ReadyBlockKind::Transient,
    }
}
