use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{Arc, Mutex},
};

use crate::{
    canonical_bytes, content_hash, model::*, store::FileStore, Error, Health, PublicationFault,
    Result,
};

pub(crate) type ManagedRootSelection<'a> = dyn Fn(&DispatchSpec) -> Result<ManagedWorkRoot> + 'a;
pub(crate) type ManagedInputValidation<'a> = dyn Fn(&crate::WorkContextPacket) -> Result<()> + 'a;
pub(crate) type WorkStartCheck = dyn Fn(&Snapshot) -> Result<()> + Send + Sync;

pub(crate) struct ManagedStart<'a> {
    pub select_root: &'a ManagedRootSelection<'a>,
    pub validate_input: &'a ManagedInputValidation<'a>,
}

/// Constructed only by the embedding trusted host after validating its current
/// Supervisor/Runtime proof. Deliberately has no Deserialize implementation.
#[derive(Clone, Debug)]
pub struct Authority {
    pub(crate) binding: ScopeBinding,
    pub(crate) principal: Principal,
}

#[derive(Clone, Debug)]
pub enum Principal {
    Supervisor {
        session_id: String,
    },
    User {
        user_id: String,
    },
    Runtime,
    Worker {
        assignment_id: String,
        generation: u64,
        run_id: String,
        session_id: String,
    },
}

impl Authority {
    pub fn principal(&self) -> &Principal {
        &self.principal
    }
    /// This Rust port is host-only. Never map client JSON directly to this call.
    pub fn from_verified_host(binding: ScopeBinding, principal: Principal) -> Self {
        Self { binding, principal }
    }
    pub(crate) fn identity(&self) -> String {
        match &self.principal {
            Principal::Supervisor { session_id } => format!("supervisor:{session_id}"),
            Principal::User { user_id } => format!("user:{user_id}"),
            Principal::Runtime => "runtime".into(),
            Principal::Worker {
                assignment_id,
                generation,
                run_id,
                session_id,
            } => format!("worker:{assignment_id}:{generation}:{run_id}:{session_id}"),
        }
    }
    pub(crate) fn supervisor(&self) -> Result<()> {
        match &self.principal {
            Principal::Supervisor { session_id }
                if session_id == &self.binding.supervisor_session_id =>
            {
                Ok(())
            }
            Principal::User { .. } => Ok(()),
            _ => Err(Error::ScopeDenied(
                "Supervisor/User authority required".into(),
            )),
        }
    }
    fn runtime(&self) -> Result<()> {
        if matches!(self.principal, Principal::Runtime) {
            Ok(())
        } else {
            Err(Error::ScopeDenied(
                "trusted Runtime authority required".into(),
            ))
        }
    }
    pub(crate) fn user(&self) -> Result<()> {
        if matches!(self.principal, Principal::User { .. }) {
            Ok(())
        } else {
            Err(Error::ScopeDenied("explicit User decision required".into()))
        }
    }
    pub(crate) fn worker(&self, assignment: &Assignment) -> Result<()> {
        match (&self.principal, &assignment.runtime) {
            (
                Principal::Worker {
                    assignment_id,
                    generation,
                    run_id,
                    session_id,
                },
                Some(receipt),
            ) if assignment_id == &assignment.id
                && generation == &assignment.generation
                && run_id == &receipt.run_id
                && session_id == &receipt.session_id =>
            {
                Ok(())
            }
            _ => Err(Error::ScopeDenied(
                "worker execution identity mismatch".into(),
            )),
        }
    }
}

#[derive(Clone)]
pub struct TicketService {
    pub(crate) inner: Arc<Mutex<FileStore>>,
    pub(crate) work_start_check: Option<Arc<WorkStartCheck>>,
}

impl TicketService {
    pub fn open(root: impl AsRef<Path>, binding: ScopeBinding) -> Result<Self> {
        Self::from_store(FileStore::open(root.as_ref(), binding)?)
    }

    /// Host-only compatibility for the now mode-independent Supervisor role.
    /// The Host must first verify canonical Supervisor identity. Existing
    /// positive binding revisions are preserved only within that exact scope
    /// and Supervisor namespace. Normal writer-restart reconciliation still runs;
    /// this preserves the binding and never rebinds old Work or receipts.
    /// Ordinary/Worker/offline callers retain the exact `open` contract.
    pub fn open_supervisor_mode_compatible(
        root: impl AsRef<Path>,
        binding: ScopeBinding,
    ) -> Result<Self> {
        Self::from_store(FileStore::open_supervisor_mode_compatible(
            root.as_ref(),
            binding,
        )?)
    }

    /// Create only an empty scope; never attach, import or recover existing bytes.
    pub fn initialize_empty(root: impl AsRef<Path>, binding: ScopeBinding) -> Result<Self> {
        Self::from_store(FileStore::initialize_empty(root.as_ref(), binding)?)
    }

    fn from_store(mut store: FileStore) -> Result<Self> {
        if store.health == Health::Writable {
            if let Err(error) =
                validate_snapshot(&store.published.as_ref().expect("healthy store snapshot").1)
            {
                store.health = Health::ReadOnly {
                    reason: error.to_string(),
                };
            }
        }
        if store.health == Health::Writable {
            let mut snapshot = store
                .published
                .as_ref()
                .expect("healthy store snapshot")
                .1
                .clone();
            validate_snapshot(&snapshot)?;
            snapshot.authority_epoch = snapshot
                .authority_epoch
                .checked_add(1)
                .ok_or_else(|| Error::AuthorityUnavailable("epoch overflow".into()))?;
            snapshot.seq += 1;
            // Old running permissions never survive a writer restart. Admission
            // reconciliation must revalidate them; unknown effects stay isolated.
            for assignment in snapshot.assignments.values_mut() {
                if matches!(
                    assignment.state,
                    AssignmentState::DispatchPending
                        | AssignmentState::Admitted
                        | AssignmentState::Running
                        | AssignmentState::Cancelling
                ) || assignment.state == AssignmentState::Blocked && !assignment.process_stopped
                {
                    assignment.state = AssignmentState::OutcomeUnknown;
                    assignment.updated_seq = snapshot.seq;
                    assignment.record_revision += 1;
                    if let Some(work) = snapshot.tickets.get_mut(&assignment.work_id) {
                        if work.active_assignment.as_deref() == Some(&assignment.id)
                            && work.state == WorkState::Active
                        {
                            work.state = WorkState::Blocked;
                            work.blocked = Some(BlockReason {
                                reason:
                                    "writer restarted; Runtime execution requires reconciliation"
                                        .into(),
                                resume_state: WorkState::Ready,
                            });
                            touch(work, snapshot.seq);
                        }
                    }
                }
            }
            for request in snapshot.requests.values_mut() {
                if matches!(request.kind, RequestKind::Approval { .. })
                    && matches!(
                        request.status,
                        RequestStatus::Open | RequestStatus::Approved
                    )
                {
                    request.status = RequestStatus::Expired;
                    request.updated_seq = snapshot.seq;
                }
            }
            store.publish(snapshot)?;
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(store)),
            work_start_check: None,
        })
    }

    /// Install the trusted Host's admission policy before publishing this service.
    /// It observes the projected scope under the existing transaction.
    pub fn with_work_start_check(
        mut self,
        check: impl Fn(&Snapshot) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.work_start_check = Some(Arc::new(check));
        self
    }

    /// Signal the Host after a durable execution-facts publication. The
    /// notifier runs under the transaction lock and must only wake a reader.
    pub fn with_execution_change_notifier(self, notify: impl Fn() + Send + Sync + 'static) -> Self {
        self.inner
            .lock()
            .expect("store mutex")
            .execution_change_notifier = Some(Arc::new(notify));
        self
    }

    pub fn health(&self) -> Health {
        self.inner.lock().expect("store mutex").health.clone()
    }

    /// Diagnostic only: never grants access to a mismatched published scope.
    pub fn binding_mismatch(&self) -> bool {
        self.inner.lock().expect("store mutex").binding_mismatch
    }

    /// Trusted host view only; Worker-facing reads use the bounded scoped API.
    pub fn published(&self) -> Result<(String, Snapshot)> {
        self.inner
            .lock()
            .expect("store mutex")
            .published
            .clone()
            .ok_or_else(|| Error::AuthorityUnavailable("no verified published snapshot".into()))
    }

    /// Verify the Host scope without cloning every Ticket and its history.
    pub fn published_binding(&self) -> Result<ScopeBinding> {
        self.inner
            .lock()
            .expect("store mutex")
            .published
            .as_ref()
            .map(|(_, snapshot)| snapshot.binding.clone())
            .ok_or_else(|| Error::AuthorityUnavailable("no verified published snapshot".into()))
    }

    pub fn fixed_snapshot(&self, commit: &str) -> Result<Snapshot> {
        self.inner
            .lock()
            .expect("store mutex")
            .load_snapshot(commit)
    }

    pub fn export(&self, destination: impl AsRef<Path>) -> Result<String> {
        self.inner
            .lock()
            .expect("store mutex")
            .export(destination.as_ref())
    }

    /// Host computes the content hash from verified output bytes, never from
    /// a Worker's declared URI/hash. Publication occurs with the Submission.
    pub fn store_artifact(&self, authority: &Authority, bytes: &[u8]) -> Result<Artifact> {
        let store = self.inner.lock().expect("store mutex");
        let snapshot = &store
            .published
            .as_ref()
            .ok_or_else(|| Error::AuthorityUnavailable("no verified snapshot".into()))?
            .1;
        validate_authority(authority, snapshot)?;
        authority.runtime()?;
        store.store_artifact(bytes)
    }

    /// Own submissions and versioned dependency inputs only for a Worker;
    /// Supervisor/User reads still require a referenced scope Artifact.
    pub fn read_artifact(
        &self,
        authority: &Authority,
        artifact: &Artifact,
        budget: usize,
    ) -> Result<Vec<u8>> {
        let store = self.inner.lock().expect("store mutex");
        let snapshot = &store
            .published
            .as_ref()
            .ok_or_else(|| Error::AuthorityUnavailable("no verified snapshot".into()))?
            .1;
        validate_authority(authority, snapshot)?;
        let permitted = (!matches!(authority.principal, Principal::Worker { .. })
            && (snapshot
                .migration
                .as_ref()
                .and_then(|r| r.supervisor_snapshot.as_ref())
                == Some(artifact)
                || snapshot
                    .legacy_attachment
                    .as_ref()
                    .and_then(|s| s.artifact.as_ref())
                    == Some(artifact)
                || snapshot.tickets.values().any(|work| {
                    work.import_source
                        .as_ref()
                        .and_then(|s| s.artifact.as_ref())
                        == Some(artifact)
                })))
            || snapshot.assignments.values().any(|assignment| {
                assignment
                    .effects
                    .values()
                    .any(|effect| effect.artifact.as_ref() == Some(artifact))
                    && match &authority.principal {
                        Principal::Worker { assignment_id, .. } => assignment.id == *assignment_id,
                        _ => true,
                    }
            })
            || snapshot.submissions.values().any(|submission| {
                submission.artifacts.contains(artifact)
                    && match &authority.principal {
                        Principal::Worker { assignment_id, .. } => {
                            submission.assignment_id == *assignment_id
                                || snapshot.assignments[assignment_id]
                                    .dependency_inputs
                                    .iter()
                                    .any(|input| input.submission_id == submission.id)
                        }
                        _ => true,
                    }
            });
        if !permitted {
            return Err(Error::ScopeDenied(
                "Artifact is not a readable scope reference".into(),
            ));
        }
        store.read_artifact(artifact, budget)
    }

    pub(crate) fn snapshot_parent(&self, commit: &str) -> Result<Option<String>> {
        self.inner
            .lock()
            .expect("store mutex")
            .parent_commit(commit)
    }

    pub fn set_publication_fault(&self, fault: Option<PublicationFault>) {
        self.inner.lock().expect("store mutex").set_fault(fault);
    }

    #[cfg(feature = "test-utils")]
    pub fn set_operation_publication_fault(&self, prefix: String, fault: PublicationFault) {
        self.inner
            .lock()
            .expect("store mutex")
            .set_operation_fault(prefix, fault);
    }

    /// Check one exact owner request without admitting work or running Host callbacks.
    /// A missing receipt at the requested sequence can race a still pending update.
    pub fn owner_control_receipt(
        &self,
        authority: &Authority,
        command: &Command,
    ) -> Result<OwnerControlReceipt> {
        if !matches!(authority.principal, Principal::User { .. }) {
            return Err(Error::ScopeDenied("User authority required".into()));
        }
        if !matches!(
            command.operations.as_slice(),
            [Operation::Pause { .. }
                | Operation::Ready { .. }
                | Operation::Cancel { .. }
                | Operation::Reopen { .. }
                | Operation::Accept { .. }
                | Operation::Reject { .. }]
        ) {
            return Err(invalid("expected one owner Work control"));
        }
        let store = self.inner.lock().expect("store mutex");
        // After an uncertain HEAD publication the last in-memory snapshot
        // cannot establish absence. Wait for store recovery before answering.
        if store.health != Health::Writable {
            return Err(Error::AuthorityUnavailable(
                "control receipt requires a healthy store".into(),
            ));
        }
        let (_, snapshot) = store
            .published
            .as_ref()
            .ok_or_else(|| Error::AuthorityUnavailable("no verified snapshot".into()))?;
        let (_, receipt) = command_receipt(snapshot, authority, command)?;
        if command.expected_epoch != snapshot.authority_epoch || command.expected_seq > snapshot.seq
        {
            return Err(Error::RevisionConflict);
        }
        Ok(OwnerControlReceipt {
            operation_id: command.operation_id.clone(),
            authority_epoch: snapshot.authority_epoch,
            observed_seq: snapshot.seq,
            committed_seq: receipt.map(|r| r.committed_seq),
        })
    }

    pub fn execute(&self, authority: &Authority, command: &Command) -> Result<OperationReceipt> {
        self.execute_with_root_selection(authority, command, None)
    }

    pub(crate) fn execute_with_root_selection(
        &self,
        authority: &Authority,
        command: &Command,
        managed_start: Option<ManagedStart<'_>>,
    ) -> Result<OperationReceipt> {
        let mut store = self.inner.lock().expect("store mutex");
        let snapshot = &store
            .published
            .as_ref()
            .ok_or_else(|| Error::AuthorityUnavailable("no verified snapshot".into()))?
            .1;
        let (hash, receipt) = command_receipt(snapshot, authority, command)?;
        if let Some(receipt) = receipt {
            return Ok(receipt.clone());
        }
        if store.health != Health::Writable {
            return Err(Error::AuthorityUnavailable(format!("{:?}", store.health)));
        }
        if command.expected_seq != snapshot.seq
            || command.expected_epoch != snapshot.authority_epoch
        {
            return Err(Error::RevisionConflict);
        }
        if command.operations.is_empty() || command.operations.len() > 64 {
            return Err(Error::InvalidTransition(
                "operation batch must contain 1..=64 operations".into(),
            ));
        }
        let (mut next, ids) =
            self.project_operations(&store, snapshot, authority, command, managed_start)?;
        let receipt = OperationReceipt {
            operation_id: command.operation_id.clone(),
            principal: authority.identity(),
            request_hash: hash,
            canonical_request: String::from_utf8(canonical_bytes(command)?)
                .expect("canonical JSON is UTF-8"),
            committed_seq: next.seq,
            ids,
        };
        next.receipts
            .insert(command.operation_id.clone(), receipt.clone());
        #[cfg(feature = "test-utils")]
        store.publish_operation(next, &command.operation_id)?;
        #[cfg(not(feature = "test-utils"))]
        store.publish(next)?;
        Ok(receipt)
    }

    /// Validate a single new Start using the same projection as publication.
    /// No ID, claim, authority, receipt or capacity escapes the projection.
    /// Host selection runs under the Ticket lock and must have no side effects.
    pub fn preview_start(
        &self,
        authority: &Authority,
        command: &Command,
        managed: Option<(&ManagedRootSelection<'_>, &ManagedInputValidation<'_>)>,
    ) -> Result<()> {
        let [Operation::Start { workspace, .. }] = command.operations.as_slice() else {
            return Err(invalid("preview requires one Start"));
        };
        if workspace.is_some() != managed.is_some() {
            return Err(invalid("preview needs the matching Supervisor route"));
        }
        let store = self.inner.lock().expect("store mutex");
        let snapshot = &store
            .published
            .as_ref()
            .ok_or_else(|| Error::AuthorityUnavailable("no verified snapshot".into()))?
            .1;
        if command_receipt(snapshot, authority, command)?.1.is_some() {
            return Err(Error::IdempotencyConflict);
        }
        if store.health != Health::Writable {
            return Err(Error::AuthorityUnavailable(format!("{:?}", store.health)));
        }
        if command.expected_seq != snapshot.seq
            || command.expected_epoch != snapshot.authority_epoch
        {
            return Err(Error::RevisionConflict);
        }
        let managed = managed.map(|(select_root, validate_input)| ManagedStart {
            select_root,
            validate_input,
        });
        self.project_operations(&store, snapshot, authority, command, managed)?;
        Ok(())
    }

    fn project_operations(
        &self,
        store: &FileStore,
        snapshot: &Snapshot,
        authority: &Authority,
        command: &Command,
        managed_start: Option<ManagedStart<'_>>,
    ) -> Result<(Snapshot, BTreeMap<String, String>)> {
        let mut next = snapshot.clone();
        next.seq += 1;
        let ids = apply_operations(
            &mut next,
            authority,
            &command.operations,
            store.root(),
            managed_start.as_ref().map(|start| start.select_root),
            self.work_start_check.as_deref(),
        )?;
        validate_snapshot(&next)?;
        validate_new_assignment_contexts(
            snapshot,
            &next,
            store,
            managed_start.map(|start| start.validate_input),
        )?;
        validate_answer_contexts(snapshot, &next, store)?;
        Ok((next, ids))
    }

    /// Builds repeatable commands for a trusted host ingress/tool adapter.
    /// Replayed logical operations retain the original CAS request, not a new one.
    pub fn prepare_command(
        &self,
        authority: &Authority,
        operation_id: &str,
        operations: Vec<Operation>,
    ) -> Result<Command> {
        self.prepare_request(authority, operation_id, operations, None)
    }

    /// The original adapter input determines replay, including fields which do
    /// not change its projected operations. Generated operations remain frozen.
    pub fn prepare_source_command(
        &self,
        authority: &Authority,
        operation_id: &str,
        operations: Vec<Operation>,
        source: CommandSource,
    ) -> Result<Command> {
        validate_command_source(authority, &source)?;
        self.prepare_request(authority, operation_id, operations, Some(source))
    }

    fn prepare_request(
        &self,
        authority: &Authority,
        operation_id: &str,
        operations: Vec<Operation>,
        source: Option<CommandSource>,
    ) -> Result<Command> {
        let (_, snapshot) = self.published()?;
        validate_authority(authority, &snapshot)?;
        if let Some(receipt) = snapshot.receipts.get(operation_id) {
            if receipt.principal != authority.identity() {
                return Err(Error::ScopeDenied("receipt subject".into()));
            }
            if receipt.canonical_request.is_empty() {
                return Err(Error::AuthorityUnavailable(
                    "legacy receipt lacks canonical request; retry needs original command".into(),
                ));
            }
            let original: Command = serde_json::from_str(&receipt.canonical_request)
                .map_err(|_| Error::IdempotencyConflict)?;
            let same_input = match &source {
                Some(source) => source_matches(&original, source)?,
                None => canonical_bytes(&original.operations)? == canonical_bytes(&operations)?,
            };
            if !same_input {
                return Err(Error::IdempotencyConflict);
            }
            return Ok(original);
        }
        Ok(Command {
            operation_id: operation_id.into(),
            binding: snapshot.binding,
            expected_seq: snapshot.seq,
            expected_epoch: snapshot.authority_epoch,
            operations,
            source,
        })
    }

    /// Read an immutable original command before regenerating any adapter IDs.
    /// Scope/subject and the complete canonical input are checked first. The
    /// caller may replay this exact command, never replace its typed operations.
    pub fn replay_source_command(
        &self,
        authority: &Authority,
        operation_id: &str,
        source: &CommandSource,
    ) -> Result<Option<Command>> {
        let (_, snapshot) = self.published()?;
        validate_authority(authority, &snapshot)?;
        let Some(receipt) = snapshot.receipts.get(operation_id) else {
            return Ok(None);
        };
        if receipt.principal != authority.identity() {
            return Err(Error::ScopeDenied("receipt subject".into()));
        }
        validate_command_source(authority, source)?;
        if receipt.canonical_request.is_empty() {
            return Err(Error::AuthorityUnavailable(
                "legacy receipt lacks canonical request; retry needs original command".into(),
            ));
        }
        let original: Command = serde_json::from_str(&receipt.canonical_request)
            .map_err(|_| Error::IdempotencyConflict)?;
        if !source_matches(&original, source)? {
            return Err(Error::IdempotencyConflict);
        }
        Ok(Some(original))
    }

    /// Checks the tool entry, not just the final result. A lease is not permission.
    pub fn authorize_tool(&self, authority: &Authority, tool: &str) -> Result<()> {
        let (_, snapshot) = self.published()?;
        validate_authority(authority, &snapshot)?;
        let Principal::Worker { assignment_id, .. } = &authority.principal else {
            return Err(Error::ScopeDenied("Worker permit required".into()));
        };
        let assignment = assignment(&snapshot, assignment_id)?;
        authority.worker(assignment)?;
        active_permit(&snapshot, assignment)?;
        if !assignment.allowed_tools.contains(tool) {
            return Err(Error::ScopeDenied(
                "tool is outside contract capability".into(),
            ));
        }
        Ok(())
    }
}

// Receipt reads and mutation retries must agree on the canonical command and its subject.
fn command_receipt<'a>(
    snapshot: &'a Snapshot,
    authority: &Authority,
    command: &Command,
) -> Result<(String, Option<&'a OperationReceipt>)> {
    validate_authority(authority, snapshot)?;
    if command.binding != snapshot.binding {
        return Err(Error::ScopeDenied("command scope".into()));
    }
    if command.operation_id.is_empty() || command.operation_id.len() > 256 {
        return Err(Error::InvalidTransition("invalid operation id".into()));
    }
    if let Some(source) = &command.source {
        validate_command_source(authority, source)?;
    }
    let hash = content_hash(&canonical_bytes(command)?);
    if snapshot
        .migration
        .as_ref()
        .is_some_and(|r| r.request.operation_id == command.operation_id)
    {
        return Err(Error::IdempotencyConflict);
    }
    let existing = snapshot.receipts.get(&command.operation_id);
    if let Some(receipt) = existing {
        if receipt.principal != authority.identity() {
            return Err(Error::ScopeDenied("receipt subject".into()));
        }
        if receipt.request_hash != hash {
            return Err(Error::IdempotencyConflict);
        }
    }
    Ok((hash, existing))
}

fn validate_command_source(authority: &Authority, source: &CommandSource) -> Result<()> {
    if !matches!(authority.principal, Principal::Worker { .. }) {
        return Err(Error::ScopeDenied(
            "Worker adapter input requires Worker identity".into(),
        ));
    }
    match source {
        CommandSource::WorkerTask { arguments } if arguments.is_object() => {}
        _ => return Err(invalid("adapter arguments must be an object")),
    }
    if canonical_bytes(source)?.len() > 65536 {
        return Err(invalid("adapter input exceeds 64 KiB"));
    }
    Ok(())
}

fn source_matches(command: &Command, source: &CommandSource) -> Result<bool> {
    let stored = command.source.as_ref().ok_or_else(|| {
        Error::AuthorityUnavailable(
            "legacy adapter receipt lacks original input; retry needs original command".into(),
        )
    })?;
    Ok(canonical_bytes(stored)? == canonical_bytes(source)?)
}

pub(crate) fn validate_authority(authority: &Authority, snapshot: &Snapshot) -> Result<()> {
    if authority.binding != snapshot.binding {
        return Err(Error::ScopeDenied("scope binding changed".into()));
    }
    match &authority.principal {
        Principal::Supervisor { session_id }
            if session_id != &snapshot.binding.supervisor_session_id =>
        {
            Err(Error::ScopeDenied("Supervisor identity".into()))
        }
        Principal::User { user_id } if user_id.is_empty() => {
            Err(Error::ScopeDenied("User identity".into()))
        }
        Principal::Worker { assignment_id, .. } => {
            authority.worker(assignment(snapshot, assignment_id)?)
        }
        _ => Ok(()),
    }
}

fn invalid(reason: &str) -> Error {
    Error::InvalidTransition(reason.into())
}
fn ticket<'a>(snapshot: &'a Snapshot, id: &str) -> Result<&'a Ticket> {
    snapshot
        .tickets
        .get(id)
        .ok_or_else(|| invalid("ticket not found"))
}
fn assignment<'a>(snapshot: &'a Snapshot, id: &str) -> Result<&'a Assignment> {
    snapshot
        .assignments
        .get(id)
        .ok_or_else(|| invalid("assignment not found"))
}
fn resolve(id: &str, ids: &BTreeMap<String, String>) -> String {
    ids.get(id).cloned().unwrap_or_else(|| id.into())
}
fn allocate(temp_id: &str, ids: &mut BTreeMap<String, String>) -> Result<String> {
    if temp_id.is_empty() || ids.contains_key(temp_id) {
        return Err(invalid("duplicate/empty temporary id"));
    }
    let id = uuid::Uuid::new_v4().to_string();
    ids.insert(temp_id.into(), id.clone());
    Ok(id)
}
pub(crate) fn touch(ticket: &mut Ticket, seq: u64) {
    ticket.record_revision += 1;
    ticket.updated_seq = seq;
}
pub(crate) fn active_permit(snapshot: &Snapshot, assignment: &Assignment) -> Result<()> {
    current_attempt(snapshot, assignment)?;
    if assignment.process_stopped {
        return Err(Error::ScopeDenied("Worker process has stopped".into()));
    }
    Ok(())
}

fn current_attempt(snapshot: &Snapshot, assignment: &Assignment) -> Result<()> {
    let work = ticket(snapshot, &assignment.work_id)?;
    if assignment.authority_epoch != snapshot.authority_epoch
        || assignment.contract_revision != work.contract_revision
        || assignment.generation != work.generation
        || work.active_assignment.as_deref() != Some(&assignment.id)
        || work.state != WorkState::Active
        || !matches!(
            assignment.state,
            AssignmentState::Admitted | AssignmentState::Running
        )
    {
        return Err(Error::ScopeDenied(
            "run permission is stale or inactive".into(),
        ));
    }
    Ok(())
}

fn has_open_request(snapshot: &Snapshot, work_id: &str) -> bool {
    snapshot
        .requests
        .values()
        .any(|r| r.work_id == work_id && r.status == RequestStatus::Open)
}

fn invalidate_work(snapshot: &mut Snapshot, work_id: &str) {
    invalidate_requests(snapshot, work_id);
    invalidate_dependents(snapshot, work_id);
    invalidate_parent_goals(snapshot, work_id);
}

fn invalidate_requests(snapshot: &mut Snapshot, work_id: &str) {
    for request in snapshot
        .requests
        .values_mut()
        .filter(|r| r.work_id == work_id)
    {
        if matches!(
            request.status,
            RequestStatus::Open | RequestStatus::Approved
        ) {
            request.status = RequestStatus::Superseded;
            request.updated_seq = snapshot.seq;
        }
    }
}

fn invalidate_parent_goals(snapshot: &mut Snapshot, ticket_id: &str) {
    let mut next = snapshot
        .tickets
        .get(ticket_id)
        .and_then(|t| t.parent.clone());
    // A batch can still contain invalid parents until validate_snapshot.
    // Do not follow cycles or assume that its references already resolve.
    let mut visited = BTreeSet::new();
    while let Some(id) = next {
        if !visited.insert(id.clone()) {
            break;
        }
        let Some(parent) = snapshot.tickets.get_mut(&id) else {
            break;
        };
        next = parent.parent.clone();
        if parent.state == WorkState::Accepted {
            parent.blocked = Some(BlockReason {
                reason: "child acceptance changed; Goal needs independent review".into(),
                resume_state: WorkState::Submitted,
            });
            parent.state = WorkState::Blocked;
            touch(parent, snapshot.seq);
        }
    }
}

fn invalidate_dependents(snapshot: &mut Snapshot, work_id: &str) {
    let mut affected = BTreeSet::new();
    let mut frontier = vec![work_id];
    while let Some(id) = frontier.pop() {
        for consumer in snapshot.dependency_consumers(id) {
            if affected.insert(consumer.to_owned()) {
                frontier.push(consumer);
            }
        }
    }
    for id in affected {
        if let Some(work) = snapshot.tickets.get_mut(&id) {
            if work.state != WorkState::Cancelled {
                work.blocked = Some(BlockReason {
                    reason: "accepted dependency input revoked; review required".into(),
                    resume_state: work.state,
                });
                work.state = WorkState::Blocked;
                work.accepted_submission = None;
                touch(work, snapshot.seq);
            }
            if let Some(assignment_id) = &work.active_assignment {
                let assignment = snapshot
                    .assignments
                    .get_mut(assignment_id)
                    .expect("active assignment");
                if !assignment.process_stopped {
                    assignment.request_cancellation(snapshot.seq);
                }
            }
        }
        invalidate_requests(snapshot, &id);
        invalidate_parent_goals(snapshot, &id);
    }
}

impl Snapshot {
    /// Deterministic failure detaches the submission before returning the Work
    /// to Ready. Keep its identity available for a single bounded correction
    /// only as long as the execution and all inputs still match.
    pub fn failed_verification(&self, work_id: &str) -> Option<&Submission> {
        let work = self.tickets.get(work_id)?;
        if work.id != work_id
            || work.kind != TicketKind::Work
            || work.state != WorkState::Ready
            || work.generation == 0
            || !crate::submission_verification::has_policy(work)
            || work.active_assignment.is_some()
            || work.current_submission.is_some()
            || work.accepted_submission.is_some()
            || work.paused
            || work.archived
            || work.blocked.is_some()
            || work.scope_id != self.binding.scope_id
        {
            return None;
        }
        let mut candidates = self.submissions.iter().filter(|(_, s)| {
            s.work_id == work.id
                && s.contract_revision == work.contract_revision
                && s.generation == work.generation
                && !s.stale
        });
        let (id, submission) = candidates.next()?;
        let check = submission.artifact_verification.as_ref()?;
        let attempt = crate::controls::matching_attempt(self, work, submission)?;
        (submission.id == *id
            && candidates.next().is_none()
            && check.status == ArtifactVerificationStatus::Failed
            && crate::submission_verification::matches_policy(check, work)
            && attempt.authority_epoch == self.authority_epoch
            && attempt.state == AssignmentState::Submitted
            && attempt.process_stopped
            && attempt.dependency_inputs == submission.dependency_inputs
            && dependencies(self, work).ok()? == submission.dependency_inputs)
            .then_some(submission)
    }

    /// Reuse the ledger's exact dependency fence for read-only delivery checks.
    /// The caller must already have scoped visibility of this Ticket.
    pub fn delivery_submission(&self, work_id: &str, id: &str) -> Option<&Submission> {
        let work = self.tickets.get(work_id)?;
        let submission = self.submissions.get(id)?;
        (matches!(work.state, WorkState::Submitted | WorkState::Accepted)
            && work.current_submission.as_deref() == Some(id)
            && work.id == work_id
            && submission.id == id
            && submission.work_id == work_id
            && !submission.stale
            && submission.generation == work.generation
            && submission.contract_revision == work.contract_revision
            && dependencies(self, work).ok()? == submission.dependency_inputs
            && submission.effects_settled())
        .then_some(submission)
    }
}

fn dependencies(snapshot: &Snapshot, work: &Ticket) -> Result<Vec<DependencyInput>> {
    work.depends_on
        .iter()
        .map(|id| {
            let prerequisite = ticket(snapshot, id)?;
            let submission = snapshot.accepted_input(id).ok_or_else(|| {
                Error::ResourceBlocked(format!("dependency {id} is not accepted"))
            })?;
            Ok(DependencyInput {
                work_id: id.clone(),
                submission_id: submission.id.clone(),
                contract_revision: prerequisite.contract_revision,
                artifact_hashes: submission
                    .artifacts
                    .iter()
                    .map(|a| a.sha256.clone())
                    .collect(),
            })
        })
        .collect()
}

mod dispatch;
mod draft;
mod lifecycle;
mod requests;
mod review;

/// All operations in a commit share the staged snapshot and local identifiers.
/// Only operations which explicitly accept temporary references resolve them.
struct Batch<'a> {
    snapshot: &'a mut Snapshot,
    authority: &'a Authority,
    ids: BTreeMap<String, String>,
    select_root: Option<&'a ManagedRootSelection<'a>>,
    work_start_check: Option<&'a WorkStartCheck>,
}

impl Batch<'_> {
    fn apply(&mut self, operation: &Operation) -> Result<()> {
        use Operation::*;
        match operation {
            AssociateProject {
                ticket_id,
                project_id,
            } => {
                self.authority.supervisor()?;
                crate::project::associate(self.snapshot, &resolve(ticket_id, &self.ids), project_id)
            }
            SetProjectContext { work_id, context } => {
                self.authority.supervisor()?;
                crate::project::set_context(self.snapshot, &resolve(work_id, &self.ids), context)
            }
            SetDraftBrief { work_id, brief } => self.set_draft_brief(work_id, brief),
            ResolveDraftQuestions {
                work_id,
                expected_record_revision,
                resolution,
            } => self.resolve_draft_questions(work_id, *expected_record_revision, resolution),
            SetArtifactVerification {
                work_id,
                expected_sha256,
                required_new_files,
            } => crate::submission_verification::configure(
                self.snapshot,
                self.authority,
                &resolve(work_id, &self.ids),
                expected_sha256.as_deref(),
                required_new_files,
            ),
            Create {
                temp_id,
                kind,
                parent,
                contract,
                depends_on,
            } => self.create(temp_id, *kind, parent.as_deref(), contract, depends_on),
            SetPlanningMetadata {
                ticket_id,
                expected_record_revision,
                priority,
                expected_completion_at,
            } => crate::planning::set(
                self.snapshot,
                self.authority,
                &resolve(ticket_id, &self.ids),
                *expected_record_revision,
                priority,
                expected_completion_at.as_deref(),
            ),
            Ready { work_id } => self.mark_ready(work_id),
            UpdateContract { work_id, contract } => self.update_contract(work_id, contract),
            SetDependencies {
                work_id,
                depends_on,
            } => self.set_dependencies(work_id, depends_on),
            Start {
                work_id,
                temp_id,
                workspace,
            } => self.start(work_id, temp_id, workspace.as_ref()),
            Admitted {
                assignment_id,
                receipt,
            } => self.admit(assignment_id, receipt, None),
            ManagedAdmitted {
                assignment_id,
                receipt,
                admission,
            } => self.admit(assignment_id, receipt, Some(admission)),
            Running { assignment_id } => self.mark_running(assignment_id),
            ReplacePlan {
                assignment_id,
                expected_plan_revision,
                steps,
            } => self.replace_plan(assignment_id, *expected_plan_revision, steps),
            Ask {
                work_id,
                temp_id,
                prompt,
                action,
            } => self.ask(work_id, temp_id, prompt, action.as_ref()),
            YieldForInput {
                assignment_id,
                request_id,
                packet_hash,
            } => self.yield_for_input(assignment_id, request_id, packet_hash),
            Answer {
                request_id,
                prompt_revision,
                answer,
            } => self.answer(request_id, *prompt_revision, answer),
            DecideApproval {
                request_id,
                prompt_revision,
                fingerprint,
                approve,
            } => self.decide_approval(request_id, *prompt_revision, fingerprint, *approve),
            ConsumeApproval {
                request_id,
                fingerprint,
                attempt_id,
            } => self.consume_approval(request_id, fingerprint, attempt_id),
            RecordEffect {
                assignment_id,
                attempt_id,
                effect,
            } => self.record_effect(assignment_id, attempt_id, effect),
            Submit {
                assignment_id,
                temp_id,
                artifacts,
                evidence,
            } => self.submit(assignment_id, temp_id, artifacts, evidence),
            Accept {
                work_id,
                submission_id,
                evidence,
            } => self.accept(work_id, submission_id, evidence),
            AcceptGoal { goal_id, evidence } => self.accept_goal(goal_id, evidence),
            Reject {
                work_id,
                submission_id,
                reason,
            } => self.reject(work_id, submission_id, reason),
            Cancel { work_id } => self.cancel(work_id),
            Pause { work_id, reason } => self.pause(work_id, reason),
            ConfirmStopped {
                assignment_id,
                effects_reconciled,
            } => self.confirm_stopped(assignment_id, *effects_reconciled),
            RuntimeStopped {
                assignment_id,
                receipt,
                completed,
            } => self.runtime_stopped(assignment_id, receipt, *completed),
            ReconcileCompleted {
                assignment_id,
                receipt,
            } => self.reconcile_completed(assignment_id, receipt),
            OutcomeUnknown {
                assignment_id,
                reason,
            } => self.outcome_unknown(assignment_id, reason),
            Reopen { work_id } => self.reopen(work_id),
            Archive {
                ticket_id,
                archived,
            } => self.archive(ticket_id, *archived),
            ResolveMessage { resolution } => self.resolve_message(resolution),
            Import {
                temp_id,
                contract,
                source,
            } => self.import(temp_id, contract, source),
            AttachLegacy { source } => self.attach_legacy(source),
        }
    }
}

fn has_unresolved_effects(effects: &BTreeMap<String, Effect>) -> bool {
    effects.values().any(|effect| {
        matches!(
            effect.state,
            EffectState::Started | EffectState::OutcomeUnknown
        )
    })
}

impl ExecutionWorkspace {
    /// Claims are canonical keys. Directory overlap is by path component.
    pub fn overlaps(&self, other: &Self) -> bool {
        !self.claims.is_disjoint(&other.claims)
            || self.write_roots.iter().any(|root| {
                other
                    .write_roots
                    .iter()
                    .any(|old| Path::new(root).starts_with(old) || Path::new(old).starts_with(root))
            })
    }
}

impl Assignment {
    fn touch(&mut self, seq: u64) {
        self.record_revision += 1;
        self.updated_seq = seq;
    }

    fn request_cancellation(&mut self, seq: u64) {
        // Cancellation must not erase an unresolved outcome.
        if self.state != AssignmentState::OutcomeUnknown {
            self.state = AssignmentState::Cancelling;
        }
        self.touch(seq);
    }

    pub fn resources_settled(&self) -> bool {
        self.process_stopped && !has_unresolved_effects(&self.effects)
    }
}

pub(crate) fn holds_resources(a: &Assignment) -> bool {
    !a.resources_settled()
        && matches!(
            a.state,
            AssignmentState::DispatchPending
                | AssignmentState::Blocked
                | AssignmentState::Admitted
                | AssignmentState::Running
                | AssignmentState::Cancelling
                | AssignmentState::OutcomeUnknown
                | AssignmentState::Submitted
        )
}

impl Snapshot {
    /// Confirm that a local continuation can use this exact checkout. The
    /// Host still verifies current Project, Work and Git identity separately.
    pub fn verify_handoff_checkout_released(
        &self,
        prior_attempt: Option<&Assignment>,
        canonical_checkout: &Path,
    ) -> Result<()> {
        if prior_attempt.is_some_and(|attempt| !attempt.resources_settled()) {
            return Err(Error::ResourceBlocked(
                "Pause the Work and wait for Bamboo to confirm the attempt has stopped and its effects have settled".into(),
            ));
        }
        let checkout_claim = format!("worktree:{}", canonical_checkout.display());
        let overlaps_checkout = |root: &str| {
            let root = Path::new(root);
            canonical_checkout.starts_with(root) || root.starts_with(canonical_checkout)
        };
        if self
            .assignments
            .values()
            .filter(|assignment| holds_resources(assignment))
            .filter_map(|assignment| assignment.workspace.as_ref())
            .any(|workspace| {
                workspace.claims.contains(&checkout_claim)
                    || overlaps_checkout(&workspace.worktree)
                    || workspace
                        .write_roots
                        .iter()
                        .any(|root| overlaps_checkout(root))
            })
        {
            return Err(Error::ResourceBlocked(
                "Work checkout has an active or unconfirmed owner".into(),
            ));
        }
        Ok(())
    }
}

/// Both typed commands and semantic groups must validate the complete native
/// context before publishing a new assignment or retaining its resource claims.
pub(crate) fn validate_new_assignment_contexts(
    before: &Snapshot,
    next: &Snapshot,
    store: &FileStore,
    validate_managed_input: Option<&ManagedInputValidation<'_>>,
) -> Result<()> {
    for assignment in next.assignments.values().filter(|a| {
        !before.assignments.contains_key(&a.id)
            && next.tickets[&a.work_id].active_assignment.as_deref() == Some(a.id.as_str())
    }) {
        crate::submission_verification::verify_output_paths(
            store,
            &next.tickets[&assignment.work_id],
            assignment,
        )?;
        let packet = crate::query::build_context_packet(
            next,
            assignment,
            crate::WORK_CONTEXT_BYTES_LIMIT,
            |artifact, budget| store.read_artifact(artifact, budget),
        )?;
        if next.intents[&assignment.dispatch_key]
            .immutable_spec
            .managed_root
            .is_some()
        {
            let validate = validate_managed_input
                .ok_or_else(|| invalid("managed Work input validation missing"))?;
            validate(&packet)?;
        }
    }
    Ok(())
}

/// Known answers and candidate Project context must fit the next generation's
/// complete packet before either is published. Reuse its builder/artifact budget.
pub(crate) fn validate_answer_contexts(
    before: &Snapshot,
    next: &Snapshot,
    store: &FileStore,
) -> Result<()> {
    let works = next
        .requests
        .values()
        .filter(|request| {
            request.kind == RequestKind::Question
                && request.status == RequestStatus::Answered
                && (before
                    .requests
                    .get(&request.id)
                    .is_none_or(|old| old.answer != request.answer)
                    || (before.project.work_contexts.get(&request.work_id)
                        != next.project.work_contexts.get(&request.work_id)
                        && next.tickets.get(&request.work_id).is_some_and(|work| {
                            work.contract_revision == request.contract_revision
                        })))
        })
        .map(|request| request.work_id.clone())
        .collect::<BTreeSet<_>>();
    for work_id in works {
        let work = &next.tickets[&work_id];
        let previous = next
            .assignments
            .values()
            .filter(|assignment| {
                assignment.work_id == work_id
                    && assignment.contract_revision == work.contract_revision
            })
            .max_by_key(|assignment| assignment.generation);
        let assignment_id = "00000000-0000-0000-0000-000000000000".to_string();
        // Answer capacity is not Start admission. Pending prerequisites have
        // no known artifact packet yet; Start validates their complete inputs.
        let mut available = work.clone();
        available.depends_on.retain(|id| {
            next.tickets
                .get(id)
                .is_some_and(|upstream| upstream.state == WorkState::Accepted)
        });
        let assignment = Assignment {
            id: assignment_id.clone(),
            work_id: work_id.clone(),
            generation: work.generation + 1,
            contract_revision: work.contract_revision,
            authority_epoch: next.authority_epoch,
            record_revision: 1,
            state: AssignmentState::DispatchPending,
            dispatch_key: format!(
                "{}/{}/{}",
                next.binding.scope_id,
                assignment_id,
                work.generation + 1
            ),
            runtime: None,
            process_stopped: false,
            awaiting_request: None,
            dependency_inputs: dependencies(next, &available)?,
            plan: LocalPlan {
                plan_revision: 0,
                steps: vec![],
            },
            workspace: previous.and_then(|a| a.workspace.clone()),
            allowed_tools: work.contract.allowed_tools.clone(),
            effects: BTreeMap::new(),
            updated_seq: next.seq,
        };
        let mut projected = next.clone();
        // Count the context the next real Start will adopt; never publish this projection.
        projected.project.assignment_contexts.remove(&assignment_id);
        if let Some(context_hash) = next.project.work_contexts.get(&work_id) {
            projected
                .project
                .assignment_contexts
                .insert(assignment_id.clone(), context_hash.clone());
        }
        let projected_work = projected.tickets.get_mut(&work_id).expect("answer Work");
        projected_work.generation = assignment.generation;
        projected_work.state = WorkState::Active;
        projected_work.active_assignment = Some(assignment_id);
        crate::query::build_context_packet(
            &projected,
            &assignment,
            crate::WORK_CONTEXT_BYTES_LIMIT,
            |artifact, budget| store.read_artifact(artifact, budget),
        )?;
    }
    Ok(())
}

fn validate_contract(contract: &Contract) -> Result<()> {
    if contract.title.trim().is_empty()
        || contract.objective.trim().is_empty()
        || contract.acceptance.is_empty()
        || contract
            .acceptance
            .iter()
            .any(|item| item.trim().is_empty())
    {
        return Err(invalid(
            "contract must include title, objective and acceptance",
        ));
    }
    validate_native_tool_ceiling(contract.allowed_tools.iter().map(String::as_str))?;
    if canonical_bytes(contract)?.len() > crate::WORK_CONTEXT_BYTES_LIMIT {
        return Err(Error::ContextBudgetExceeded);
    }
    Ok(())
}

/// Keep direct service/HTTP contracts within the native Worker tool ceiling.
pub fn validate_native_tool_ceiling<'a>(tools: impl Iterator<Item = &'a str>) -> Result<()> {
    let mut task = false;
    for tool in tools {
        if !matches!(tool, "Task" | "Read" | "Write") {
            return Err(Error::ScopeDenied(
                "unsupported Ticket native ceiling".into(),
            ));
        }
        task |= tool == "Task";
    }
    if !task {
        return Err(Error::ScopeDenied(
            "unsupported Ticket native ceiling".into(),
        ));
    }
    Ok(())
}

fn validate_request(snapshot: &Snapshot, id: &str, prompt_revision: u64) -> Result<()> {
    let request = snapshot
        .requests
        .get(id)
        .ok_or_else(|| invalid("request missing"))?;
    let work = ticket(snapshot, &request.work_id)?;
    if request.status != RequestStatus::Open
        || request.prompt_revision != prompt_revision
        || request.generation != work.generation
        || request.contract_revision != work.contract_revision
        || work.state == WorkState::Cancelled
    {
        return Err(invalid("request is superseded, answered or expired"));
    }
    Ok(())
}

fn validate_plan(steps: &[LocalStep]) -> Result<()> {
    if steps.len() > 256 {
        return Err(invalid("LocalPlan exceeds 256 Steps"));
    }
    let ids: BTreeSet<_> = steps.iter().map(|s| s.id.as_str()).collect();
    if ids.len() != steps.len() || ids.contains("") {
        return Err(invalid("duplicate/empty Step id"));
    }
    for step in steps {
        if step
            .status
            .is_some_and(|status| (status == StepStatus::Completed) != step.completed)
        {
            return Err(invalid("Step status/completed mismatch"));
        }
        let mut seen = BTreeSet::new();
        let mut next = Some(step.id.as_str());
        while let Some(id) = next {
            if !seen.insert(id) {
                return Err(Error::DependencyCycle);
            }
            let step = steps
                .iter()
                .find(|s| s.id == id)
                .ok_or_else(|| invalid("Step parent outside LocalPlan"))?;
            next = step.parent.as_deref();
        }
    }
    Ok(())
}

fn validate_workspace(workspace: &ExecutionWorkspace) -> Result<()> {
    if workspace.repo.is_empty()
        || workspace.base_commit.len() < 40
        || workspace.branch.is_empty()
        || workspace.claims.is_empty()
    {
        return Err(invalid(
            "code Assignment needs explicit repo/base/branch/resource claims",
        ));
    }
    let root = Path::new(&workspace.worktree).canonicalize()?;
    if !Path::new(&workspace.worktree).is_absolute()
        || Path::new(&workspace.worktree) != root
        || !root.is_dir()
    {
        return Err(invalid("worktree must be a canonical absolute directory"));
    }
    for path in &workspace.write_roots {
        let path = Path::new(path);
        if !path.is_absolute()
            || path
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
            || !path.is_dir()
            || path.canonicalize()? != path
            || !path.starts_with(&root)
        {
            return Err(Error::ScopeDenied("write root escapes worktree".into()));
        }
    }
    Ok(())
}

fn validate_artifact(artifact: &Artifact) -> Result<()> {
    if artifact.sha256.len() != 64
        || !artifact.sha256.bytes().all(|b| b.is_ascii_hexdigit())
        || !artifact.uri.starts_with("artifact://")
        || artifact.uri[11..].is_empty()
        || artifact.uri.contains("..")
        || artifact.uri.contains('%')
        || artifact.uri.contains('\\')
    {
        return Err(invalid("artifact URI/hash invalid"));
    }
    Ok(())
}

fn valid_effect_transition(from: EffectState, to: EffectState) -> bool {
    from == to
        || matches!(
            (from, to),
            (
                EffectState::Planned,
                EffectState::Started | EffectState::FailedBeforeEffect
            ) | (
                EffectState::Started,
                EffectState::Succeeded | EffectState::OutcomeUnknown
            )
        )
}

pub(crate) fn validate_snapshot(snapshot: &Snapshot) -> Result<()> {
    crate::execution_budget::validate(snapshot)?;
    crate::project::validate(snapshot)?;
    crate::sprint::validate(snapshot)?;
    crate::planning::validate(snapshot)?;
    crate::migration::validate_migration(snapshot)?;
    crate::file_reconciliation::validate_file_intents(snapshot)?;
    crate::resolution::validate_history(snapshot)?;
    crate::submission_verification::validate(snapshot)?;
    for (id, work) in &snapshot.tickets {
        if id != &work.id {
            return Err(invalid("Ticket manifest identity mismatch"));
        }
        if work.scope_id != snapshot.binding.scope_id {
            return Err(Error::ScopeDenied("cross-scope Ticket".into()));
        }
        if work.paused && (work.state != WorkState::Blocked || work.blocked.is_none()) {
            return Err(invalid("paused Work requires an explicit blocked reason"));
        }
        if let Some(parent) = &work.parent {
            let parent = ticket(snapshot, parent)?;
            if !matches!(
                (parent.kind, work.kind),
                (TicketKind::Goal, TicketKind::Goal | TicketKind::Work)
                    | (TicketKind::Work, TicketKind::Step)
                    | (TicketKind::Step, TicketKind::Step)
            ) {
                return Err(invalid("invalid containment kinds"));
            }
        }
        let mut seen = BTreeSet::new();
        let mut next = Some(work.id.as_str());
        while let Some(id) = next {
            if !seen.insert(id) {
                return Err(Error::DependencyCycle);
            }
            next = ticket(snapshot, id)?.parent.as_deref();
        }
        if !work.depends_on.is_empty() && work.kind != TicketKind::Work {
            return Err(invalid("only Work can have execution dependencies"));
        }
        let mut frontier: Vec<_> = work.depends_on.iter().map(String::as_str).collect();
        let mut visited = BTreeSet::new();
        while let Some(id) = frontier.pop() {
            if id == work.id {
                return Err(Error::DependencyCycle);
            }
            if visited.insert(id) {
                let prerequisite = ticket(snapshot, id)?;
                if prerequisite.kind != TicketKind::Work {
                    return Err(invalid("dependency prerequisite must be Work"));
                }
                frontier.extend(prerequisite.depends_on.iter().map(String::as_str));
            }
        }
        if let Some(id) = &work.active_assignment {
            if assignment(snapshot, id)?.work_id != work.id {
                return Err(invalid("active assignment mismatch"));
            }
        }
    }
    for a in snapshot.assignments.values() {
        ticket(snapshot, &a.work_id)?;
        if let Some(id) = &a.awaiting_request {
            let r = snapshot
                .requests
                .get(id)
                .ok_or_else(|| invalid("Assignment question reference missing"))?;
            if r.kind != RequestKind::Question
                || r.assignment_id.as_deref() != Some(a.id.as_str())
                || r.work_id != a.work_id
                || r.generation != a.generation
                || r.contract_revision != a.contract_revision
                || r.worker_packet_hash.as_ref().is_none_or(|h| h.len() != 64)
            {
                return Err(invalid("Assignment question binding invalid"));
            }
        }
        let intent = snapshot
            .intents
            .get(&a.dispatch_key)
            .ok_or_else(|| invalid("Assignment missing atomic DispatchIntent"))?;
        if intent.assignment_id != a.id
            || intent.spec_hash != content_hash(&canonical_bytes(&intent.immutable_spec)?)
        {
            return Err(invalid("DispatchIntent mismatch"));
        }
        match (
            &intent.immutable_spec.managed_root,
            &intent.managed_admission,
        ) {
            (None, None) => {}
            (Some(_), None) if intent.receipt.is_none() && a.runtime.is_none() => {}
            (Some(target), Some(admission))
                if intent.receipt == a.runtime
                    && a.runtime
                        .as_ref()
                        .is_some_and(|r| target.matches_admission(r, admission)) => {}
            _ => return Err(invalid("managed DispatchIntent admission mismatch")),
        }
    }
    Ok(())
}

pub(crate) fn apply_operations(
    snapshot: &mut Snapshot,
    authority: &Authority,
    operations: &[Operation],
    root: &Path,
    select_root: Option<&ManagedRootSelection<'_>>,
    work_start_check: Option<&WorkStartCheck>,
) -> Result<BTreeMap<String, String>> {
    let mut batch = Batch {
        snapshot,
        authority,
        ids: BTreeMap::new(),
        select_root,
        work_start_check,
    };
    for operation in operations {
        if let Operation::Start {
            workspace: Some(workspace),
            ..
        } = operation
        {
            for write_root in &workspace.write_roots {
                let path = Path::new(write_root).canonicalize()?;
                if root.starts_with(&path) || path.starts_with(root) {
                    return Err(Error::ScopeDenied(
                        "Ticket authority cannot be in a Worker write root".into(),
                    ));
                }
            }
        }
        batch.apply(operation)?;
        crate::submission_verification::after_operation(batch.snapshot, operation);
    }
    Ok(batch.ids)
}
