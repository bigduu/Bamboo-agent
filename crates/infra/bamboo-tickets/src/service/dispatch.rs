use super::*;

impl Batch<'_> {
    pub(super) fn start(
        &mut self,
        work_id: &str,
        temp_id: &str,
        workspace: Option<&ExecutionWorkspace>,
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.supervisor()?;
        let work_id = resolve(work_id, &self.ids);
        let work = ticket(snapshot, &work_id)?;
        validate_start(snapshot, work, workspace, self.work_start_check)?;
        let context_ref = crate::project::context_for_start(snapshot, work, workspace)?;
        let inputs = dependencies(snapshot, work)?;
        let id = allocate(temp_id, &mut self.ids)?;
        let generation = work.generation + 1;
        let mut spec = DispatchSpec {
            project_context_hash: context_ref,
            managed_root: None,
            binding: snapshot.binding.clone(),
            work_id: work_id.clone(),
            assignment_id: id.clone(),
            generation,
            contract_revision: work.contract_revision,
            authority_epoch: snapshot.authority_epoch,
            contract: work.contract.clone(),
            dependency_inputs: inputs,
            workspace: workspace.cloned(),
        };
        if let Some(select_root) = self.select_root {
            spec.managed_root = Some(select_managed_root(
                snapshot,
                self.authority,
                select_root,
                &spec,
                work,
            )?);
        }
        record_dispatch(snapshot, spec)
    }

    pub(super) fn admit(
        &mut self,
        assignment_id: &str,
        receipt: &RuntimeReceipt,
        managed: Option<&bamboo_domain::ManagedRootAdmission>,
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.runtime()?;
        let a = assignment(snapshot, assignment_id)?;
        let intent = snapshot
            .intents
            .get(&a.dispatch_key)
            .ok_or_else(|| Error::invalid("missing intent"))?;
        if receipt.dispatch_key != a.dispatch_key
            || receipt.spec_hash != intent.spec_hash
            || receipt.run_id.is_empty()
            || receipt.session_id.is_empty()
        {
            return Err(Error::invalid(
                "Runtime receipt does not match immutable dispatch",
            ));
        }
        match (&intent.immutable_spec.managed_root, managed) {
            (None, None) => {}
            (Some(target), Some(admission)) if target.matches_admission(receipt, admission) => {}
            _ => {
                return Err(Error::invalid(
                    "Runtime receipt lacks its exact managed Root input",
                ))
            }
        }
        if let Some(previous) = &a.runtime {
            if previous != receipt || intent.managed_admission.as_ref() != managed {
                return Err(Error::IdempotencyConflict);
            }
            return Ok(());
        }
        if a.state != AssignmentState::DispatchPending
            || ticket(snapshot, &a.work_id)?.state == WorkState::Cancelled
        {
            return Err(Error::invalid("assignment is not dispatchable"));
        }
        for other in snapshot
            .assignments
            .values()
            .filter(|other| other.id != a.id && holds_resources(other))
        {
            if a.workspace
                .as_ref()
                .zip(other.workspace.as_ref())
                .is_some_and(|(a, b)| !a.claims.is_disjoint(&b.claims))
            {
                return Err(Error::blocked("workspace claim already owned"));
            }
            if other
                .runtime
                .as_ref()
                .is_some_and(|r| r.session_id == receipt.session_id)
            {
                return Err(Error::blocked("Session already has a writable Assignment"));
            }
        }
        let a = snapshot
            .assignments
            .get_mut(assignment_id)
            .expect("assignment");
        a.runtime = Some(receipt.clone());
        a.state = AssignmentState::Admitted;
        a.touch(snapshot.seq);
        let intent = snapshot.intents.get_mut(&a.dispatch_key).expect("intent");
        intent.receipt = Some(receipt.clone());
        intent.managed_admission = managed.cloned();
        Ok(())
    }

    pub(super) fn mark_running(&mut self, assignment_id: &str) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        self.authority.runtime()?;
        let a = assignment(snapshot, assignment_id)?;
        if a.state != AssignmentState::Admitted {
            return Err(Error::invalid("running requires admitted"));
        }
        active_permit(snapshot, a)?;
        let a = snapshot
            .assignments
            .get_mut(assignment_id)
            .expect("assignment");
        a.state = AssignmentState::Running;
        a.touch(snapshot.seq);
        Ok(())
    }

    pub(super) fn replace_plan(
        &mut self,
        assignment_id: &str,
        expected_plan_revision: u64,
        steps: &[LocalStep],
    ) -> Result<()> {
        let snapshot = &mut *self.snapshot;
        let a = assignment(snapshot, assignment_id)?;
        self.authority.worker(a)?;
        active_permit(snapshot, a)?;
        if expected_plan_revision != a.plan.plan_revision {
            return Err(Error::RevisionConflict);
        }
        validate_plan(steps)?;
        let a = snapshot
            .assignments
            .get_mut(assignment_id)
            .expect("assignment");
        a.plan.steps = steps.to_vec();
        a.plan.plan_revision += 1;
        a.touch(snapshot.seq);
        Ok(())
    }
}
fn validate_start(
    snapshot: &Snapshot,
    work: &Ticket,
    workspace: Option<&ExecutionWorkspace>,
    work_start_check: Option<&WorkStartCheck>,
) -> Result<()> {
    if work.kind != TicketKind::Work
        || work.state != WorkState::Ready
        || work.active_assignment.is_some()
    {
        return Err(Error::invalid(
            "start requires ready Work without an active Assignment",
        ));
    }
    if !snapshot.objective_open(work) {
        return Err(Error::blocked("Work or its enclosing Goal is inactive"));
    }
    if let Some(check) = work_start_check {
        check(snapshot)?;
    }
    validate_contract(&work.contract)?;
    if work
        .contract
        .allowed_tools
        .iter()
        .any(|tool| matches!(tool.as_str(), "Read" | "Write"))
        && workspace.is_none_or(|w| w.write_roots.is_empty())
    {
        return Err(Error::invalid(
            "file tools require nonempty canonical workspace write roots",
        ));
    }
    if let Some(workspace) = workspace {
        validate_workspace(workspace)?;
        let canonical = Path::new(&workspace.worktree)
            .canonicalize()?
            .to_string_lossy()
            .into_owned();
        if !workspace.claims.contains(&format!("worktree:{canonical}")) {
            return Err(Error::invalid(
                "code Assignment requires canonical worktree resource claim",
            ));
        }

        if snapshot
            .assignments
            .values()
            .filter(|a| holds_resources(a))
            .filter_map(|a| a.workspace.as_ref())
            .any(|other| workspace.overlaps(other))
        {
            return Err(Error::blocked(
                "workspace has an unconfirmed or active owner",
            ));
        }
    }
    Ok(())
}

fn select_managed_root(
    snapshot: &Snapshot,
    authority: &Authority,
    select_root: &ManagedRootSelection<'_>,
    spec: &DispatchSpec,
    work: &Ticket,
) -> Result<ManagedWorkRoot> {
    if spec.contract.allowed_tools.contains("Write") && work.required_new_files.is_empty() {
        return Err(Error::ScopeDenied(
            "Managed Write requires explicit required_new_files on this Ticket".into(),
        ));
    }
    let target = select_root(spec)?;
    if target.correction.is_some() && target.owner_coding_operation.is_none() {
        return Err(Error::denied(
            "PR correction requires an owner coding grant",
        ));
    }
    if let Some(owner_operation) = target.owner_coding_operation {
        if owner_operation.is_nil()
            || target.existing.is_some()
            || spec.workspace.is_none()
            || spec.project_context_hash.is_none()
            || snapshot.project.links.get(&spec.work_id) != Some(&target.project_id)
            || !work.supports_owner_coding()
        {
            return Err(Error::ScopeDenied("Coding requires a dedicated Project Work Run and owner review without a bounded file contract".into()));
        }
        // Exact replays return their original receipt before selection. Never
        // redirect a consumed owner operation to a new checkout or Ticket.
        if snapshot.intents.values().any(|intent| {
            intent
                .immutable_spec
                .managed_root
                .as_ref()
                .is_some_and(|root| root.owner_coding_operation == Some(owner_operation))
        }) {
            return Err(Error::IdempotencyConflict);
        }
    }
    let source = target
        .supervisor()
        .ok_or_else(|| Error::invalid("managed Root source"))?;
    let same_supervisor = matches!(
        authority.principal(), Principal::Supervisor { session_id }
            if *session_id == source.session_id
                && snapshot.binding.scope_id == format!("supervisor/{}", source.incarnation_id)
    );
    if !same_supervisor || target.session_id().is_err() {
        return Err(Error::denied("managed Root source differs from Work scope"));
    }
    if snapshot
        .project
        .links
        .get(&spec.work_id)
        .is_some_and(|project_id| project_id != &target.project_id)
    {
        return Err(Error::denied(
            "managed Root Project differs from the Work Project",
        ));
    }
    Ok(target)
}

/// The assignment and the persisted intent must describe the same frozen input.
fn record_dispatch(snapshot: &mut Snapshot, spec: DispatchSpec) -> Result<()> {
    let spec_hash = content_hash(&canonical_bytes(&spec)?);
    let seq = snapshot.seq;
    let id = spec.assignment_id.clone();
    let work_id = spec.work_id.clone();
    let generation = spec.generation;
    let dispatch_key = format!("{}/{}/{generation}", spec.binding.scope_id, id);
    let mut allowed_tools = spec.contract.allowed_tools.clone();
    if spec
        .managed_root
        .as_ref()
        .is_some_and(|target| target.owner_coding_operation.is_some())
    {
        allowed_tools.extend(MANAGED_CODING_TOOLS.map(str::to_owned));
    }
    snapshot.assignments.insert(
        id.clone(),
        Assignment {
            id: id.clone(),
            work_id: work_id.clone(),
            generation,
            contract_revision: spec.contract_revision,
            authority_epoch: spec.authority_epoch,
            record_revision: 1,
            state: AssignmentState::DispatchPending,
            dispatch_key: dispatch_key.clone(),
            runtime: None,
            process_stopped: false,
            awaiting_request: None,
            dependency_inputs: spec.dependency_inputs.clone(),
            plan: LocalPlan {
                plan_revision: 0,
                steps: Vec::new(),
            },
            workspace: spec.workspace.clone(),
            allowed_tools,
            effects: BTreeMap::new(),
            updated_seq: seq,
        },
    );
    if let Some(context_ref) = spec.project_context_hash.clone() {
        snapshot
            .project
            .assignment_contexts
            .insert(id.clone(), context_ref);
    }
    snapshot.intents.insert(
        dispatch_key.clone(),
        DispatchIntent {
            assignment_id: id.clone(),
            dispatch_key,
            immutable_spec: spec,
            spec_hash,
            receipt: None,
            managed_admission: None,
        },
    );
    let work = snapshot.tickets.get_mut(&work_id).expect("work");
    work.generation = generation;
    work.active_assignment = Some(id);
    work.state = WorkState::Active;
    work.current_submission = None;
    touch(work, seq);
    Ok(())
}
