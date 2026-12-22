//! Advisory discovery over the complete authorized board. Never grant a
//! dispatch, accept work, or revive paused projects from a dependency edge.
use bamboo_domain::SessionMessageId;
use bamboo_tickets::{RequestStatus, Snapshot, Ticket, TicketKind, WorkState};
use serde::Serialize;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Reverify,
    SharedBlocker,
    Unblocked,
    Unowned,
}

#[derive(Clone, Debug, Serialize)]
pub struct Opportunity {
    pub id: String,
    pub kind: Kind,
    pub work_id: String,
    pub affected: usize,
    pub suggestion_only: bool,
}

impl Opportunity {
    fn new(board: &Snapshot, work: &Ticket, kind: Kind, affected: &[&str]) -> Self {
        let inputs: Vec<_> = work
            .depends_on
            .iter()
            .map(|id| (id, board.accepted_input(id).map(|s| &s.id)))
            .collect();
        let id = SessionMessageId::stable(
            "objective-opportunity-v1",
            &json!([
                board.binding,
                board.authority_epoch,
                work.id,
                work.generation,
                work.contract_revision,
                work.current_submission,
                kind,
                affected,
                inputs
            ]),
        )
        .to_string();
        Self {
            id,
            kind,
            work_id: work.id.clone(),
            affected: affected.len(),
            suggestion_only: true,
        }
    }

    fn rank(&self) -> (Kind, std::cmp::Reverse<usize>, &str) {
        (self.kind, std::cmp::Reverse(self.affected), &self.work_id)
    }
}

fn candidate(work: &Ticket) -> bool {
    work.kind == TicketKind::Work
        && !work.archived
        && !work.paused
        && work.active_assignment.is_none()
        && !matches!(
            work.state,
            WorkState::Cancelled | WorkState::Active | WorkState::Draft
        )
}

/// One recommendation per Work, shared upstream demand counted once per
/// dependent. This index carries no titles, tool output or transcript text.
pub fn discover(board: &Snapshot) -> BTreeMap<String, Opportunity> {
    let open: BTreeSet<_> = board
        .requests
        .values()
        .filter(|r| {
            r.status == RequestStatus::Open
                && board.tickets.get(&r.work_id).is_some_and(|t| {
                    t.generation == r.generation && t.contract_revision == r.contract_revision
                })
        })
        .map(|r| r.work_id.as_str())
        .collect();
    let mut demand: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut items = BTreeMap::new();
    for work in board
        .tickets
        .values()
        .filter(|w| candidate(w) && !open.contains(w.id.as_str()))
    {
        if work.current_submission.is_some() {
            if board
                .outcome(&work.id)
                .is_some_and(|o| o.evidence.is_none())
            {
                items.insert(
                    work.id.clone(),
                    Opportunity::new(board, work, Kind::Reverify, &[]),
                );
            }
            continue;
        }
        if work.state != WorkState::Ready
            || work.blocked.is_some()
            || work
                .draft_brief
                .as_ref()
                .is_some_and(|b| !b.open_questions.is_empty())
        {
            continue;
        }
        if board.dependencies_ready(work) {
            let kind = if work.depends_on.is_empty() {
                Kind::Unowned
            } else {
                Kind::Unblocked
            };
            items.insert(work.id.clone(), Opportunity::new(board, work, kind, &[]));
        } else {
            for id in work
                .depends_on
                .iter()
                .filter(|id| board.accepted_input(id).is_none())
            {
                demand.entry(id).or_default().push(&work.id);
            }
        }
    }
    for (id, consumers) in demand {
        if consumers.len() < 2 {
            continue;
        }
        if let Some(work) = board
            .tickets
            .get(id)
            .filter(|w| candidate(w) && !open.contains(id))
        {
            if !items
                .get(id)
                .is_some_and(|item| item.kind == Kind::Reverify)
            {
                items.insert(
                    id.into(),
                    Opportunity::new(board, work, Kind::SharedBlocker, &consumers),
                );
            }
        }
    }
    items
}

pub(crate) fn roll_up(items: &mut BTreeMap<String, Opportunity>, parent: &str, child: &str) {
    let Some(next) = items.get(child) else { return };
    if items.get(parent).is_none_or(|p| next.rank() < p.rank()) {
        items.insert(parent.into(), next.clone());
    }
}

/// Limit unsolicited advice to siblings or direct dependencies of work this
/// human turn opted into following. Visibility alone never enrolls a target.
pub(crate) fn related(
    board: &Snapshot,
    tracked: &BTreeMap<String, Option<String>>,
) -> Option<Opportunity> {
    let mut parents = BTreeSet::new();
    let mut dependencies = BTreeSet::new();
    for work in tracked.keys().filter_map(|id| board.tickets.get(id)) {
        if work.archived || work.paused || work.state == WorkState::Cancelled {
            continue;
        }
        if let Some(parent) = work.parent.as_deref() {
            if board.tickets.get(parent).is_some_and(|goal| {
                !goal.archived && !goal.paused && goal.state != WorkState::Cancelled
            }) {
                parents.insert(parent);
            }
        }
        dependencies.extend(work.depends_on.iter().map(String::as_str));
    }
    if parents.is_empty() && dependencies.is_empty() {
        return None;
    }
    discover(board)
        .into_values()
        .filter(|item| {
            !tracked.contains_key(&item.work_id)
                && (dependencies.contains(item.work_id.as_str())
                    || board.tickets[&item.work_id]
                        .parent
                        .as_deref()
                        .is_some_and(|id| parents.contains(id)))
        })
        .min_by(|a, b| a.rank().cmp(&b.rank()))
}
