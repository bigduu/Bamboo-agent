//! Current, scoped, read-only objective projections. Never infer authority from
//! a row or load transcripts, artifact contents, prompts or historic attempts.
use bamboo_domain::{ProjectId, TaskPriority};
use bamboo_tickets::{
    canonical_bytes, content_hash, ArtifactVerificationStatus, AssignmentState, Authority, Error,
    ReadCursor, ReadEnvelope, RequestKind, RequestStatus, Result, Snapshot, SnapshotRef, Ticket,
    TicketKind, TicketService, WorkState,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const PAGE_SIZE: usize = 16;
const MAX_ROWS: usize = 32;
const MAX_BYTES: usize = 32 * 1024;
const MAX_EDGES: usize = 16;
const PREVIEW_BYTES: usize = 256;

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum View {
    #[default]
    Global,
    Objective,
    Focus,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct WorldRequest {
    pub view: View,
    pub id: Option<String>,
    pub limit: usize,
    pub cursor: Option<ReadCursor>,
    pub fixed_commit: Option<String>,
}

impl Default for WorldRequest {
    fn default() -> Self {
        Self {
            view: View::Global,
            id: None,
            limit: PAGE_SIZE,
            cursor: None,
            fixed_commit: None,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct WorldView {
    pub view: View,
    pub total: usize,
    pub offset: usize,
    pub occupied_slots: usize,
    pub rows: Vec<WorldRow>,
}

#[derive(Debug, Serialize)]
pub struct WorldRow {
    pub id: String,
    pub kind: TicketKind,
    pub parent: Option<String>,
    pub project_id: Option<ProjectId>,
    pub title: String,
    pub state: WorkState,
    pub priority: TaskPriority,
    pub record_revision: u64,
    pub contract_revision: u64,
    pub generation: u64,
    pub complete: bool,
    pub paused: bool,
    pub archived: bool,
    pub blocked: Option<String>,
    pub preview_truncated: bool,
    pub dependencies_ready: bool,
    pub depends_on: Vec<String>,
    pub omitted_dependencies: usize,
    pub open_questions: usize,
    pub open_approvals: usize,
    pub user_acceptance_required: bool,
    pub outcomes: usize,
    pub completed_outcomes: usize,
    pub attempt: Option<Attempt>,
    pub evidence: Option<Evidence>,
    pub opportunity: Option<crate::discovery::Opportunity>,
    pub verification: Option<crate::verification::Assessment>,
}

#[derive(Debug, Serialize)]
pub struct Attempt {
    pub id: String,
    pub state: AssignmentState,
    pub session_id: Option<String>,
    pub run_id: Option<String>,
    pub process_stopped: bool,
    pub steps: usize,
    pub completed_steps: usize,
}

#[derive(Debug, Serialize)]
pub struct Evidence {
    pub submission_id: String,
    pub artifact_verification: Option<ArtifactVerificationStatus>,
    pub checks: usize,
    pub artifacts: usize,
}

/// Select and authorize one current board for both the HTTP and tool adapters.
pub fn read(
    service: &TicketService,
    authority: &Authority,
    request: &WorldRequest,
) -> Result<ReadEnvelope<WorldView>> {
    let (commit, snapshot) = service.supervisor_snapshot(authority)?;
    project(&commit, &snapshot, request)
}

/// For internal controllers already holding a validated, authorized board.
/// An old cursor must not turn this decision input into a historical read.
pub fn project(
    commit: &str,
    snapshot: &Snapshot,
    request: &WorldRequest,
) -> Result<ReadEnvelope<WorldView>> {
    let hash = content_hash(&canonical_bytes(&("world_v1", request.view, &request.id))?);
    if !(1..=MAX_ROWS).contains(&request.limit) {
        return Err(Error::InvalidTransition("world limit must be 1..32".into()));
    }
    if request.fixed_commit.as_deref().is_some_and(|c| c != commit)
        || request
            .cursor
            .as_ref()
            .is_some_and(|c| c.commit != commit || c.query_hash != hash || c.offset == 0)
    {
        return Err(Error::ResyncRequired);
    }
    let index = Index::build(snapshot)?;
    let selected = index.select(snapshot, request)?;
    let offset = request.cursor.as_ref().map_or(0, |c| c.offset);
    if offset > 0 && offset >= selected.len() {
        return Err(Error::ResyncRequired);
    }
    let mut rows = Vec::new();
    let mut bytes = 0;
    for ticket in selected.iter().skip(offset).take(request.limit) {
        let row = index.row(snapshot, ticket);
        bytes += serde_json::to_vec(&row)?.len() + 1;
        if bytes > MAX_BYTES {
            if rows.is_empty() {
                return Err(Error::ContextBudgetExceeded);
            }
            break;
        }
        rows.push(row);
    }
    let end = offset + rows.len();
    let omitted = selected.len() - end;
    Ok(ReadEnvelope {
        snapshot: SnapshotRef {
            commit: commit.into(),
            seq: snapshot.seq,
            authority_epoch: snapshot.authority_epoch,
        },
        index_seq: snapshot.seq,
        coverage: "authoritative_scope".into(),
        truncated: omitted > 0,
        omitted_count: omitted,
        next_cursor: (omitted > 0).then(|| ReadCursor {
            commit: commit.into(),
            query_hash: hash,
            offset: end,
        }),
        data: WorldView {
            view: request.view,
            total: selected.len(),
            offset,
            occupied_slots: snapshot.occupied_dispatch_slots(),
            rows,
        },
    })
}

#[derive(Clone, Copy, Default)]
struct Counts {
    outcomes: usize,
    completed: usize,
    questions: usize,
    approvals: usize,
}

struct Index<'a> {
    opportunities: BTreeMap<String, crate::discovery::Opportunity>,
    complete: BTreeSet<String>,
    children: BTreeMap<&'a str, Vec<&'a Ticket>>,
    counts: BTreeMap<&'a str, Counts>,
}

impl<'a> Index<'a> {
    fn build(snapshot: &'a Snapshot) -> Result<Self> {
        let mut index = Self {
            complete: snapshot.completed_objectives(),
            opportunities: crate::discovery::discover(snapshot),
            children: BTreeMap::new(),
            counts: BTreeMap::new(),
        };
        let mut roots = Vec::new();
        for (key, ticket) in &snapshot.tickets {
            if key != &ticket.id
                || ticket.scope_id != snapshot.binding.scope_id
                || ticket
                    .depends_on
                    .iter()
                    .any(|id| !snapshot.tickets.contains_key(id))
            {
                return Err(Error::ResyncRequired);
            }
            if let Some(parent) = ticket.parent.as_deref() {
                index.children.entry(parent).or_default().push(ticket);
            } else {
                roots.push(ticket);
            }
            let work = ticket.kind == TicketKind::Work;
            index.counts.insert(
                &ticket.id,
                Counts {
                    outcomes: usize::from(work),
                    completed: usize::from(work && index.complete.contains(&ticket.id)),
                    ..Counts::default()
                },
            );
        }
        for request in snapshot
            .requests
            .values()
            .filter(|r| r.status == RequestStatus::Open)
        {
            let work = snapshot
                .tickets
                .get(&request.work_id)
                .ok_or(Error::ResyncRequired)?;
            if request.generation != work.generation
                || request.contract_revision != work.contract_revision
            {
                continue;
            }
            let counts = index
                .counts
                .get_mut(request.work_id.as_str())
                .ok_or(Error::ResyncRequired)?;
            match request.kind {
                RequestKind::Question => counts.questions += 1,
                RequestKind::Approval { .. } => counts.approvals += 1,
            }
        }
        // Aggregate each containment edge once. Never recurse into unbounded
        // nesting or mistake an orphaned goal for a complete empty page.
        index.expand(&mut roots);
        if roots.len() != snapshot.tickets.len() {
            return Err(Error::ResyncRequired);
        }
        for child in roots.into_iter().rev() {
            if let Some(parent) = child.parent.as_deref() {
                crate::discovery::roll_up(&mut index.opportunities, parent, &child.id);
                let counts = index.counts[child.id.as_str()];
                let parent = index.counts.get_mut(parent).ok_or(Error::ResyncRequired)?;
                parent.outcomes += counts.outcomes;
                parent.completed += counts.completed;
                parent.questions += counts.questions;
                parent.approvals += counts.approvals;
            }
        }
        Ok(index)
    }

    fn expand(&self, tickets: &mut Vec<&'a Ticket>) {
        let mut i = 0;
        while i < tickets.len() {
            if let Some(children) = self.children.get(tickets[i].id.as_str()) {
                tickets.extend_from_slice(children);
            }
            i += 1;
        }
    }

    fn select(&self, snapshot: &'a Snapshot, request: &WorldRequest) -> Result<Vec<&'a Ticket>> {
        match (request.view, request.id.as_deref()) {
            (View::Global, None) => Ok(snapshot
                .tickets
                .values()
                .filter(|t| t.parent.is_none())
                .collect()),
            (View::Global, _) | (_, None) => Err(Error::InvalidTransition(
                "only objective and focus require a Ticket id".into(),
            )),
            (view, Some(id)) => {
                let root = snapshot
                    .tickets
                    .get(id)
                    .ok_or_else(|| Error::InvalidTransition("Ticket not found".into()))?;
                let mut rows = vec![root];
                if matches!(view, View::Objective) {
                    self.expand(&mut rows);
                } else {
                    for id in &root.depends_on {
                        rows.push(snapshot.tickets.get(id).ok_or(Error::ResyncRequired)?);
                    }
                }
                Ok(rows)
            }
        }
    }

    fn row(&self, snapshot: &Snapshot, ticket: &Ticket) -> WorldRow {
        let counts = &self.counts[ticket.id.as_str()];
        let outcome = snapshot.outcome(&ticket.id);
        let attempt = outcome.as_ref().and_then(|o| o.attempt).map(|a| Attempt {
            id: a.id.clone(),
            state: a.state,
            session_id: a.runtime.as_ref().map(|r| r.session_id.clone()),
            run_id: a.runtime.as_ref().map(|r| r.run_id.clone()),
            process_stopped: a.process_stopped,
            steps: a.plan.steps.len(),
            completed_steps: a.plan.steps.iter().filter(|s| s.completed).count(),
        });
        let evidence = outcome.and_then(|o| o.evidence).map(|s| Evidence {
            submission_id: s.id.clone(),
            artifact_verification: s.artifact_verification.as_ref().map(|a| a.status),
            checks: s.evidence.len(),
            artifacts: s.artifacts.len(),
        });
        let mut preview_truncated = false;
        let mut preview = |s: &str| {
            preview_truncated |= s.len() > PREVIEW_BYTES;
            s[..s.floor_char_boundary(PREVIEW_BYTES)].to_owned()
        };
        WorldRow {
            id: ticket.id.clone(),
            kind: ticket.kind,
            parent: ticket.parent.clone(),
            project_id: snapshot.project.links.get(&ticket.id).cloned(),
            title: preview(&ticket.contract.title),
            state: ticket.state,
            priority: ticket.priority.clone(),
            record_revision: ticket.record_revision,
            contract_revision: ticket.contract_revision,
            generation: ticket.generation,
            complete: self.complete.contains(&ticket.id),
            paused: ticket.paused,
            archived: ticket.archived,
            blocked: ticket.blocked.as_ref().map(|b| preview(&b.reason)),
            preview_truncated,
            dependencies_ready: snapshot.dependencies_ready(ticket),
            depends_on: ticket.depends_on.iter().take(MAX_EDGES).cloned().collect(),
            omitted_dependencies: ticket.depends_on.len().saturating_sub(MAX_EDGES),
            open_questions: counts.questions,
            open_approvals: counts.approvals,
            user_acceptance_required: ticket.contract.user_acceptance_required,
            outcomes: counts.outcomes,
            completed_outcomes: counts.completed,
            attempt,
            evidence,
            opportunity: self.opportunities.get(&ticket.id).cloned(),
            verification: crate::verification::assess_with_completion(snapshot, ticket, || {
                self.complete.contains(&ticket.id)
            }),
        }
    }
}
