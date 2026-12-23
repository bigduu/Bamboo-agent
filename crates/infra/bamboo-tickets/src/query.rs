use crate::{service::validate_authority, *};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const WORK_CONTEXT_BYTES_LIMIT: usize = 65536;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SnapshotRef {
    pub commit: String,
    pub seq: u64,
    pub authority_epoch: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReadEnvelope<T> {
    pub snapshot: SnapshotRef,
    pub index_seq: u64,
    pub coverage: String,
    pub truncated: bool,
    pub omitted_count: usize,
    pub next_cursor: Option<ReadCursor>,
    pub data: T,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReadCursor {
    pub commit: String,
    pub query_hash: String,
    pub offset: usize,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SearchFilter {
    pub query: String,
    pub kind: Option<TicketKind>,
    pub state: Option<WorkState>,
    pub updated_after: Option<u64>,
    pub updated_before: Option<u64>,
    pub include_archived: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TicketSummary {
    pub id: String,
    pub kind: TicketKind,
    pub title: String,
    pub state: WorkState,
    pub record_revision: u64,
    pub contract_revision: u64,
    pub generation: u64,
    pub updated_seq: u64,
    pub blocked: Option<BlockReason>,
}

impl From<&Ticket> for TicketSummary {
    fn from(ticket: &Ticket) -> Self {
        Self {
            id: ticket.id.clone(),
            kind: ticket.kind,
            title: ticket.contract.title.clone(),
            state: ticket.state,
            record_revision: ticket.record_revision,
            contract_revision: ticket.contract_revision,
            generation: ticket.generation,
            updated_seq: ticket.updated_seq,
            blocked: ticket.blocked.clone(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Overview {
    pub ticket_count: usize,
    pub work_count: usize,
    pub states: BTreeMap<String, usize>,
    pub open_questions: usize,
    pub open_approvals: usize,
    pub needs_acceptance: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_ingress: Option<PendingIngress>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PendingIngress {
    pub count: usize,
    pub oldest: Option<PendingIngressMessage>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PendingIngressMessage {
    pub message_id: String,
    pub proposal_saved: bool,
}

impl PendingIngress {
    fn from_snapshot(snapshot: &Snapshot, authority: &Authority) -> Self {
        let mut count = 0;
        let oldest = snapshot
            .resolutions
            .values()
            .filter(|record| {
                record.is_pending_human()
                    && match authority.principal() {
                        Principal::User { user_id } => record
                            .ingress
                            .as_ref()
                            .is_some_and(|r| &r.user_id == user_id),
                        _ => true,
                    }
            })
            .inspect(|_| count += 1)
            .min_by_key(|record| record.ingress_seq)
            .map(|record| PendingIngressMessage {
                message_id: record.message_id.clone(),
                proposal_saved: record.proposal.is_some(),
            });
        Self { count, oldest }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TicketView {
    pub ticket: Ticket,
    pub assignments: Vec<Assignment>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub managed_admissions: BTreeMap<String, bamboo_domain::ManagedRootAdmission>,
    /// Original dispatch epochs for visible owner assignments advanced by reconciliation.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub dispatch_authority_epochs: BTreeMap<String, u64>,
    pub requests: Vec<PendingRequest>,
    pub submissions: Vec<Submission>,
    /// Opt-in owner control facts; absence on an older producer is unsupported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub controls: Option<WorkControlFacts>,
    #[serde(default = "all_inspect_sections")]
    pub sections: BTreeSet<InspectSection>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InspectSection {
    Assignments,
    Requests,
    Submissions,
    Controls,
}

/// Legacy default history sections. Owner control facts require explicit opt-in.
pub fn all_inspect_sections() -> BTreeSet<InspectSection> {
    BTreeSet::from([
        InspectSection::Assignments,
        InspectSection::Requests,
        InspectSection::Submissions,
    ])
}

/// Rank only the visible payloads, across all rows. Managed admissions
/// travel with assignments. The shared JSON framing is included in the
/// exact retry budget, but is not a selectable history section.
fn largest_inspect_section(rows: &[TicketView]) -> Result<&'static str> {
    let mut ticket = 0usize;
    let mut assignments = 0usize;
    let mut requests = 0usize;
    let mut submissions = 0usize;
    let mut controls = 0usize;
    for row in rows {
        ticket += serde_json::to_vec(&row.ticket)?.len();
        if !row.assignments.is_empty() {
            assignments += serde_json::to_vec(&row.assignments)?.len();
        }
        if !row.managed_admissions.is_empty() {
            assignments += serde_json::to_vec(&row.managed_admissions)?.len();
        }
        if !row.dispatch_authority_epochs.is_empty() {
            assignments += serde_json::to_vec(&row.dispatch_authority_epochs)?.len();
        }
        if !row.requests.is_empty() {
            requests += serde_json::to_vec(&row.requests)?.len();
        }
        if !row.submissions.is_empty() {
            submissions += serde_json::to_vec(&row.submissions)?.len();
        }
        if let Some(facts) = &row.controls {
            controls += serde_json::to_vec(facts)?.len();
        }
    }
    Ok([
        ("ticket", ticket),
        ("assignments", assignments),
        ("requests", requests),
        ("submissions", submissions),
        ("controls", controls),
    ]
    .into_iter()
    .max_by_key(|(_, size)| *size)
    .expect("nonempty section list")
    .0)
}

pub struct InspectOptions {
    pub sections: BTreeSet<InspectSection>,
    pub depth: usize,
    pub budget_bytes: usize,
    pub fixed_commit: Option<String>,
}

/// Exact ledger facts for a handoff, including a retained superseded attempt.
/// The Host uses the binding and receipt to read the corresponding execution.
pub struct SubmissionFacts {
    pub binding: ScopeBinding,
    pub work_state: WorkState,
    pub current: bool,
    pub accepted: bool,
    pub assignment: Assignment,
    pub submission: Submission,
    pub managed_intent: Option<DispatchIntent>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ContextArtifact {
    pub source: DependencyInput,
    pub artifact: Artifact,
    pub utf8: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AnsweredInput {
    pub request_id: String,
    pub work_id: String,
    pub assignment_id: Option<String>,
    pub generation: u64,
    pub contract_revision: u64,
    pub prompt_revision: u64,
    pub prompt: String,
    pub answer: String,
    pub updated_seq: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkContextPacket {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_context: Option<crate::ProjectContextSnapshot>,
    pub contract_ref: String,
    pub contract_revision: u64,
    pub generation: u64,
    pub assignment_id: String,
    pub binding: ScopeBinding,
    pub contract: Contract,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft_brief: Option<DraftBrief>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<ExecutionWorkspace>,
    pub inputs: Vec<DependencyInput>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub input_artifacts: Vec<ContextArtifact>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub answers: Vec<AnsweredInput>,
    pub result_contract: String,
    /// Historical guidance that may be omitted to preserve the required context.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rework_hint: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkChange {
    pub seq: u64,
    pub entity: String,
    pub id: String,
}

pub(crate) fn visible(authority: &Authority, snapshot: &Snapshot) -> Result<BTreeSet<String>> {
    validate_authority(authority, snapshot)?;
    if let Principal::Worker { assignment_id, .. } = &authority.principal {
        let assignment = &snapshot.assignments[assignment_id];
        Ok(std::iter::once(assignment.work_id.clone())
            .chain(
                assignment
                    .dependency_inputs
                    .iter()
                    .map(|i| i.work_id.clone()),
            )
            .collect())
    } else {
        Ok(snapshot.tickets.keys().cloned().collect())
    }
}

fn can_read_private(authority: &Authority, assignment_id: &str) -> bool {
    match &authority.principal {
        Principal::Worker {
            assignment_id: own, ..
        } => own == assignment_id,
        _ => true,
    }
}

fn can_read_work_private(authority: &Authority, snapshot: &Snapshot, work_id: &str) -> bool {
    match &authority.principal {
        Principal::Worker { assignment_id, .. } => {
            snapshot.assignments[assignment_id].work_id == work_id
        }
        _ => true,
    }
}

pub(crate) fn envelope<T>(
    commit: String,
    snapshot: &Snapshot,
    authority: &Authority,
    data: T,
    omitted: usize,
    cursor: Option<ReadCursor>,
) -> ReadEnvelope<T> {
    ReadEnvelope {
        snapshot: SnapshotRef {
            commit,
            seq: snapshot.seq,
            authority_epoch: snapshot.authority_epoch,
        },
        index_seq: snapshot.seq,
        coverage: if matches!(authority.principal, Principal::Worker { .. }) {
            "capability_refs".into()
        } else {
            "authoritative_scope".into()
        },
        truncated: omitted > 0,
        omitted_count: omitted,
        next_cursor: cursor,
        data,
    }
}

impl TicketService {
    /// Current decision input for the verified owner or Supervisor only.
    /// The projection must not expose this private board to a scoped Worker.
    pub fn supervisor_snapshot(&self, authority: &Authority) -> Result<(String, Snapshot)> {
        authority.supervisor()?;
        let (commit, snapshot) = self.published()?;
        validate_authority(authority, &snapshot)?;
        Ok((commit, snapshot))
    }

    pub fn work_overview(&self, authority: &Authority) -> Result<ReadEnvelope<Overview>> {
        let (commit, snapshot) = self.published()?;
        let refs = visible(authority, &snapshot)?;
        let mut states = BTreeMap::new();
        for ticket in snapshot.tickets.values().filter(|t| refs.contains(&t.id)) {
            let state = serde_json::to_value(ticket.state)?
                .as_str()
                .expect("state string")
                .to_string();
            *states.entry(state).or_insert(0) += 1;
        }
        let requests: Vec<_> = snapshot
            .requests
            .values()
            .filter(|r| {
                can_read_work_private(authority, &snapshot, &r.work_id)
                    && r.status == RequestStatus::Open
            })
            .collect();
        let data = Overview {
            ticket_count: refs.len(),
            work_count: snapshot
                .tickets
                .values()
                .filter(|t| refs.contains(&t.id) && t.kind == TicketKind::Work)
                .count(),
            states,
            open_questions: requests
                .iter()
                .filter(|r| r.kind == RequestKind::Question)
                .count(),
            open_approvals: requests
                .iter()
                .filter(|r| matches!(r.kind, RequestKind::Approval { .. }))
                .count(),
            needs_acceptance: snapshot
                .tickets
                .values()
                .filter(|t| refs.contains(&t.id) && t.state == WorkState::Submitted)
                .count(),
            pending_ingress: matches!(
                authority.principal(),
                Principal::Supervisor { .. } | Principal::User { .. }
            )
            .then(|| PendingIngress::from_snapshot(&snapshot, authority)),
        };
        Ok(envelope(commit, &snapshot, authority, data, 0, None))
    }

    pub fn work_search(
        &self,
        authority: &Authority,
        filter: &SearchFilter,
        limit: usize,
        cursor: Option<&ReadCursor>,
        fixed_commit: Option<&str>,
    ) -> Result<ReadEnvelope<Vec<TicketSummary>>> {
        if !(1..=100).contains(&limit) || filter.query.len() > 512 {
            return Err(Error::InvalidTransition(
                "search limit 1..100, query <=512 bytes".into(),
            ));
        }
        let query_hash = content_hash(&canonical_bytes(filter)?);
        let (commit, snapshot) =
            self.query_snapshot(authority, &query_hash, cursor, fixed_commit)?;
        let refs = visible(authority, &snapshot)?;
        let query = filter.query.to_lowercase();
        let rows: Vec<_> = snapshot
            .tickets
            .values()
            .filter(|t| {
                refs.contains(&t.id)
                    && (filter.include_archived || !t.archived)
                    && filter.kind.is_none_or(|k| t.kind == k)
                    && filter.state.is_none_or(|s| t.state == s)
                    && filter.updated_after.is_none_or(|s| t.updated_seq > s)
                    && filter.updated_before.is_none_or(|s| t.updated_seq < s)
                    && (t.id.contains(&query)
                        || t.contract.title.to_lowercase().contains(&query)
                        || t.contract.objective.to_lowercase().contains(&query))
            })
            .map(TicketSummary::from)
            .collect();
        page(
            commit, &snapshot, authority, &rows, limit, cursor, query_hash,
        )
    }

    pub(crate) fn query_snapshot(
        &self,
        authority: &Authority,
        query_hash: &str,
        cursor: Option<&ReadCursor>,
        fixed_commit: Option<&str>,
    ) -> Result<(String, Snapshot)> {
        validate_authority(authority, &self.published()?.1)?;
        if let Some(cursor) = cursor {
            if cursor.query_hash != query_hash || fixed_commit.is_some_and(|h| h != cursor.commit) {
                return Err(Error::ResyncRequired);
            }
            Ok((
                cursor.commit.clone(),
                self.fixed_snapshot(&cursor.commit)
                    .map_err(|_| Error::ResyncRequired)?,
            ))
        } else if let Some(commit) = fixed_commit {
            Ok((
                commit.to_string(),
                self.fixed_snapshot(commit)
                    .map_err(|_| Error::ResyncRequired)?,
            ))
        } else {
            self.published()
        }
    }

    pub fn work_inspect(
        &self,
        authority: &Authority,
        ids: &[String],
        depth: usize,
        budget_bytes: usize,
        fixed_commit: Option<&str>,
    ) -> Result<ReadEnvelope<Vec<TicketView>>> {
        self.work_inspect_sections(
            authority,
            ids,
            &InspectOptions {
                sections: all_inspect_sections(),
                depth,
                budget_bytes,
                fixed_commit: fixed_commit.map(str::to_owned),
            },
        )
        // Preserve the original all-sections API for callers matching this error.
        .map_err(|error| match error {
            Error::InspectBudgetExceeded { .. } => Error::ContextBudgetExceeded,
            other => other,
        })
    }

    pub fn work_submission_facts(
        &self,
        authority: &Authority,
        work_id: &str,
        submission_id: &str,
        fixed_commit: Option<&str>,
    ) -> Result<ReadEnvelope<SubmissionFacts>> {
        authority.supervisor()?;
        let (commit, snapshot) =
            self.query_snapshot(authority, "submission", None, fixed_commit)?;
        validate_authority(authority, &snapshot)?;
        let missing =
            || Error::InvalidTransition("submission absent for this Work at snapshot".into());
        let work = snapshot
            .tickets
            .get(work_id)
            .filter(|ticket| ticket.kind == TicketKind::Work)
            .ok_or_else(missing)?;
        let submission = snapshot
            .submissions
            .get(submission_id)
            .filter(|submission| submission.work_id == work.id)
            .ok_or_else(missing)?;
        let assignment = snapshot
            .assignments
            .get(&submission.assignment_id)
            .filter(|assignment| {
                assignment.work_id == work.id
                    && assignment.generation == submission.generation
                    && assignment.contract_revision == submission.contract_revision
                    && assignment.runtime.as_ref() == Some(&submission.runtime)
            })
            .ok_or_else(|| Error::ScopeDenied("submission assignment identity mismatch".into()))?;
        let facts = SubmissionFacts {
            binding: snapshot.binding.clone(),
            work_state: work.state,
            current: work.current_submission.as_deref() == Some(submission_id),
            accepted: work.accepted_submission.as_deref() == Some(submission_id),
            assignment: assignment.clone(),
            submission: submission.clone(),
            managed_intent: snapshot
                .intents
                .get(&assignment.dispatch_key)
                .filter(|intent| intent.immutable_spec.managed_root.is_some())
                .cloned(),
        };
        Ok(envelope(commit, &snapshot, authority, facts, 0, None))
    }

    /// Ticket/contract is always present. The response declares selected
    /// sections so an omitted request/attempt history cannot look empty.
    pub fn work_inspect_sections(
        &self,
        authority: &Authority,
        ids: &[String],
        options: &InspectOptions,
    ) -> Result<ReadEnvelope<Vec<TicketView>>> {
        self.inspect_snapshot(authority, ids, options)
            .map(|(page, _)| page)
    }

    /// Host-only owner controls must evaluate the same immutable commit as the
    /// visible rows. Never return a private snapshot to a capability-scoped reader.
    pub fn owner_inspect_snapshot(
        &self,
        authority: &Authority,
        ids: &[String],
        options: &InspectOptions,
    ) -> Result<(ReadEnvelope<Vec<TicketView>>, Snapshot)> {
        authority.user()?;
        self.inspect_snapshot(authority, ids, options)
    }

    fn inspect_snapshot(
        &self,
        authority: &Authority,
        ids: &[String],
        options: &InspectOptions,
    ) -> Result<(ReadEnvelope<Vec<TicketView>>, Snapshot)> {
        let (depth, budget_bytes, fixed_commit) = (
            options.depth,
            options.budget_bytes,
            options.fixed_commit.as_deref(),
        );
        if ids.len() > 32 || depth > 4 || !(128..=WORK_CONTEXT_BYTES_LIMIT).contains(&budget_bytes)
        {
            return Err(Error::InvalidTransition(
                "inspect <=32 IDs, depth<=4, budget 128..65536".into(),
            ));
        }
        if options.sections.contains(&InspectSection::Controls) {
            authority.user()?;
        }
        let (commit, snapshot) = self.query_snapshot(authority, "inspect", None, fixed_commit)?;
        let refs = visible(authority, &snapshot)?;
        let mut selected: BTreeSet<_> = ids.iter().cloned().collect();
        for _ in 0..depth {
            let children: Vec<_> = snapshot
                .tickets
                .values()
                .filter(|t| t.parent.as_ref().is_some_and(|p| selected.contains(p)))
                .map(|t| t.id.clone())
                .collect();
            selected.extend(children);
        }
        if !selected.is_subset(&refs) {
            return Err(Error::ScopeDenied("inspect outside capability refs".into()));
        }
        let mut data = Vec::new();
        for id in selected {
            let mut ticket = snapshot
                .tickets
                .get(&id)
                .ok_or_else(|| Error::InvalidTransition("inspect ID absent at snapshot".into()))?
                .clone();
            let assignments: Vec<_> = snapshot
                .assignments
                .values()
                .filter(|a| {
                    options.sections.contains(&InspectSection::Assignments)
                        && a.work_id == id
                        && can_read_private(authority, &a.id)
                })
                .cloned()
                .collect();
            let requests = snapshot
                .requests
                .values()
                .filter(|r| {
                    options.sections.contains(&InspectSection::Requests)
                        && r.work_id == id
                        && can_read_work_private(authority, &snapshot, &id)
                })
                .cloned()
                .collect();
            let submissions = snapshot
                .submissions
                .values()
                .filter(|s| {
                    options.sections.contains(&InspectSection::Submissions)
                        && s.work_id == id
                        && (can_read_private(authority, &s.assignment_id)
                            || ticket.accepted_submission.as_deref() == Some(&s.id))
                })
                .cloned()
                .collect();
            if !can_read_work_private(authority, &snapshot, &id) {
                ticket.active_assignment = None;
                ticket.current_submission = ticket.accepted_submission.clone();
                ticket.import_source = None;
            }
            let controls = (ticket.kind == TicketKind::Work
                && options.sections.contains(&InspectSection::Controls))
            .then(|| crate::controls::facts(&snapshot, &ticket));
            let managed_admissions = assignments
                .iter()
                .filter_map(|assignment| {
                    snapshot
                        .intents
                        .get(&assignment.dispatch_key)
                        .and_then(|intent| intent.managed_admission.clone())
                        .map(|admission| (assignment.id.clone(), admission))
                })
                .collect();
            let dispatch_authority_epochs = if authority.user().is_ok() {
                assignments
                    .iter()
                    .filter_map(|assignment| {
                        let intent = snapshot.intents.get(&assignment.dispatch_key)?;
                        let spec = &intent.immutable_spec;
                        (intent.assignment_id == assignment.id
                            && spec.assignment_id == assignment.id
                            && spec.authority_epoch < assignment.authority_epoch)
                            .then(|| (assignment.id.clone(), spec.authority_epoch))
                    })
                    .collect()
            } else {
                BTreeMap::new()
            };
            data.push(TicketView {
                ticket,
                assignments,
                managed_admissions,
                dispatch_authority_epochs,
                requests,
                submissions,
                controls,
                sections: options.sections.clone(),
            });
        }
        let minimum_budget_bytes = canonical_bytes(&data)?.len();
        if minimum_budget_bytes > budget_bytes {
            return Err(Error::InspectBudgetExceeded {
                minimum_budget_bytes,
                largest_section: largest_inspect_section(&data)?,
            });
        }
        Ok((
            envelope(commit, &snapshot, authority, data, 0, None),
            snapshot,
        ))
    }

    /// Derive changes from fixed immutable commits, never a second authoritative stream.
    pub fn work_changes(
        &self,
        authority: &Authority,
        since_seq: u64,
        limit: usize,
        cursor: Option<&ReadCursor>,
    ) -> Result<ReadEnvelope<Vec<WorkChange>>> {
        if !(1..=100).contains(&limit) {
            return Err(Error::InvalidTransition("changes limit 1..100".into()));
        }
        // Old cursor offsets cannot survive adding Sprint rows to historical commits.
        let hash = content_hash(&canonical_bytes(
            &serde_json::json!({"changes_since":since_seq,"changes_projection":2}),
        )?);
        let (commit, snapshot) = self.query_snapshot(authority, &hash, cursor, None)?;
        if since_seq > snapshot.seq {
            return Err(Error::ResyncRequired);
        }
        let refs = visible(authority, &snapshot)?;
        let include_sprints = authority.supervisor().is_ok();
        let mut next = Some(commit.clone());
        let mut changes = Vec::new();
        let mut scanned = 0;
        while let Some(current) = next {
            let state = self
                .fixed_snapshot(&current)
                .map_err(|_| Error::ResyncRequired)?;
            if state.seq <= since_seq {
                break;
            }
            scanned += 1;
            if scanned > 256 {
                return Err(Error::ResyncRequired);
            }
            for ticket in state
                .tickets
                .values()
                .filter(|t| refs.contains(&t.id) && t.updated_seq == state.seq)
            {
                changes.push(WorkChange {
                    seq: state.seq,
                    entity: "ticket".into(),
                    id: ticket.id.clone(),
                });
            }
            if include_sprints {
                for sprint in state
                    .sprint
                    .sprints
                    .values()
                    .filter(|s| s.updated_seq == state.seq)
                {
                    changes.push(WorkChange {
                        seq: state.seq,
                        entity: "sprint".into(),
                        id: sprint.id.as_str().into(),
                    });
                }
            }
            for a in state.assignments.values().filter(|a| {
                refs.contains(&a.work_id)
                    && can_read_private(authority, &a.id)
                    && a.updated_seq == state.seq
            }) {
                changes.push(WorkChange {
                    seq: state.seq,
                    entity: "assignment".into(),
                    id: a.id.clone(),
                });
            }
            for r in state.requests.values().filter(|r| {
                can_read_work_private(authority, &snapshot, &r.work_id)
                    && r.updated_seq == state.seq
            }) {
                changes.push(WorkChange {
                    seq: state.seq,
                    entity: "request".into(),
                    id: r.id.clone(),
                });
            }
            for s in state.submissions.values().filter(|s| {
                refs.contains(&s.work_id)
                    && can_read_private(authority, &s.assignment_id)
                    && s.updated_seq == state.seq
            }) {
                changes.push(WorkChange {
                    seq: state.seq,
                    entity: "submission".into(),
                    id: s.id.clone(),
                });
            }
            next = self
                .snapshot_parent(&current)
                .map_err(|_| Error::ResyncRequired)?;
        }
        changes.sort_by(|a, b| (&a.seq, &a.entity, &a.id).cmp(&(&b.seq, &b.entity, &b.id)));
        page(commit, &snapshot, authority, &changes, limit, cursor, hash)
    }

    pub fn child_context_packet(
        &self,
        authority: &Authority,
        assignment_id: &str,
        budget_bytes: usize,
    ) -> Result<WorkContextPacket> {
        let (_, snapshot) = self.published()?;
        validate_authority(authority, &snapshot)?;
        let assignment = snapshot
            .assignments
            .get(assignment_id)
            .ok_or_else(|| Error::InvalidTransition("assignment absent".into()))?;
        if !can_read_private(authority, assignment_id) {
            return Err(Error::ScopeDenied("sibling context denied".into()));
        }
        build_context_packet(&snapshot, assignment, budget_bytes, |artifact, budget| {
            self.read_artifact(authority, artifact, budget)
        })
    }

    pub fn work_update(
        &self,
        authority: &Authority,
        command: &Command,
    ) -> Result<OperationReceipt> {
        self.execute(authority, command)
    }

    /// Committed intent/assignment receipt, never a Worker completion claim.
    pub fn work_dispatch(
        &self,
        authority: &Authority,
        command: &Command,
    ) -> Result<OperationReceipt> {
        self.dispatch_with_root_selection(authority, command, None)
    }

    /// Trusted Host selection runs only for a new Start, on the exact spec
    /// about to be published under the existing Work transaction.
    pub fn dispatch_managed_work(
        &self,
        authority: &Authority,
        command: &Command,
        select_root: &dyn Fn(&DispatchSpec) -> Result<ManagedWorkRoot>,
        validate_input: &dyn Fn(&WorkContextPacket) -> Result<()>,
    ) -> Result<OperationReceipt> {
        self.dispatch_with_root_selection(
            authority,
            command,
            Some(crate::service::ManagedStart {
                select_root,
                validate_input,
            }),
        )
    }

    fn dispatch_with_root_selection(
        &self,
        authority: &Authority,
        command: &Command,
        managed_start: Option<crate::service::ManagedStart<'_>>,
    ) -> Result<OperationReceipt> {
        if command.operations.iter().any(|op| {
            !matches!(
                op,
                Operation::Start { .. }
                    | Operation::UpdateContract { .. }
                    | Operation::Cancel { .. }
                    | Operation::Pause { .. }
                    | Operation::Ready { .. }
                    | Operation::Reopen { .. }
            ) && !(managed_start.is_some() && matches!(op, Operation::SetProjectContext { .. }))
        }) {
            return Err(Error::InvalidTransition(
                "dispatch accepts start/steer/cancel/retry only".into(),
            ));
        }
        self.execute_with_root_selection(authority, command, managed_start)
    }
}

pub(crate) fn page<T: Clone>(
    commit: String,
    snapshot: &Snapshot,
    authority: &Authority,
    rows: &[T],
    limit: usize,
    cursor: Option<&ReadCursor>,
    query_hash: String,
) -> Result<ReadEnvelope<Vec<T>>> {
    let offset = cursor.map_or(0, |c| c.offset);
    if offset > rows.len() {
        return Err(Error::ResyncRequired);
    }
    let end = offset.saturating_add(limit).min(rows.len());
    let omitted = rows.len() - end;
    let next = (omitted > 0).then(|| ReadCursor {
        commit: commit.clone(),
        query_hash,
        offset: end,
    });
    Ok(envelope(
        commit,
        snapshot,
        authority,
        rows[offset..end].to_vec(),
        omitted,
        next,
    ))
}

/// The same complete packet is checked before Start publication and before
/// native admission; callers supply their already-verified artifact reader.
pub(crate) fn build_context_packet(
    snapshot: &Snapshot,
    assignment: &Assignment,
    budget_bytes: usize,
    mut read_artifact: impl FnMut(&Artifact, usize) -> Result<Vec<u8>>,
) -> Result<WorkContextPacket> {
    let assignment_id = assignment.id.as_str();
    let work = &snapshot.tickets[&assignment.work_id];
    if work.contract_revision != assignment.contract_revision
        || work.generation != assignment.generation
        || work.state != WorkState::Active
        || work.active_assignment.as_deref() != Some(assignment_id)
        || assignment.dependency_inputs.iter().any(|i| {
            snapshot.tickets.get(&i.work_id).is_none_or(|upstream| {
                upstream.state != WorkState::Accepted
                    || upstream.accepted_submission.as_deref() != Some(i.submission_id.as_str())
                    || upstream.contract_revision != i.contract_revision
            })
        })
    {
        return Err(Error::RevisionConflict);
    }
    if !(128..=WORK_CONTEXT_BYTES_LIMIT).contains(&budget_bytes) {
        return Err(Error::ContextBudgetExceeded);
    }
    let mut input_artifacts = Vec::new();
    let mut input_bytes = 0usize;
    for input in &assignment.dependency_inputs {
        let submission = snapshot
            .submissions
            .get(&input.submission_id)
            .ok_or(Error::RevisionConflict)?;
        if submission.work_id != input.work_id
            || submission.contract_revision != input.contract_revision
            || submission
                .artifacts
                .iter()
                .map(|a| a.sha256.clone())
                .collect::<Vec<_>>()
                != input.artifact_hashes
        {
            return Err(Error::RevisionConflict);
        }
        for artifact in &submission.artifacts {
            let bytes = read_artifact(artifact, budget_bytes)?;
            input_bytes = input_bytes.saturating_add(bytes.len());
            if input_bytes > budget_bytes {
                return Err(Error::ContextBudgetExceeded);
            }
            let utf8 = String::from_utf8(bytes).map_err(|_| {
                Error::AuthorityUnavailable(
                    "input Artifact requires a supported lossless UTF-8 resolver".into(),
                )
            })?;
            input_artifacts.push(ContextArtifact {
                source: input.clone(),
                artifact: artifact.clone(),
                utf8,
            });
        }
    }
    let mut result_contract = "Submit exact assignment/generation/contract/input versions, artifact hashes and evidence. Completion means submitted.".to_owned();
    crate::submission_verification::append_worker_requirement(work, &mut result_contract);
    let mut packet = WorkContextPacket {
        project_context: snapshot
            .project
            .assignment_contexts
            .get(assignment_id)
            .and_then(|hash| snapshot.project.contexts.get(hash))
            .cloned(),
        contract_ref: work.id.clone(),
        contract_revision: work.contract_revision,
        generation: assignment.generation,
        assignment_id: assignment_id.into(),
        binding: snapshot.binding.clone(),
        contract: work.contract.clone(),
        draft_brief: work.draft_brief.clone(),
        inputs: assignment.dependency_inputs.clone(),
        input_artifacts,
        workspace: assignment.workspace.clone(),
        answers: snapshot
            .requests
            .values()
            .filter(|r| {
                r.work_id == work.id
                    && r.contract_revision == assignment.contract_revision
                    && r.generation < assignment.generation
                    && r.kind == RequestKind::Question
                    && r.status == RequestStatus::Answered
            })
            .map(|r| AnsweredInput {
                request_id: r.id.clone(),
                work_id: r.work_id.clone(),
                assignment_id: r.assignment_id.clone(),
                generation: r.generation,
                contract_revision: r.contract_revision,
                prompt_revision: r.prompt_revision,
                prompt: r.prompt.clone(),
                answer: r.answer.clone().expect("answered question"),
                updated_seq: r.updated_seq,
            })
            .collect(),
        result_contract,
        rework_hint: None,
    };
    if canonical_bytes(&packet)?.len() > budget_bytes {
        return Err(Error::ContextBudgetExceeded);
    }
    if let Some(hint) = crate::submission_verification::rework_hint(snapshot, work) {
        packet.rework_hint = Some(hint);
        if canonical_bytes(&packet)?.len() > budget_bytes {
            packet.rework_hint = None;
        }
    }
    Ok(packet)
}
