//! One deterministic Work order for host dispatch and previews. Selection
//! never authorizes a start. Retries of committed intents bypass this queue.
use crate::project_scan::{order, ready_card};
use bamboo_tickets::{ExecutionWorkspace, Snapshot, Ticket};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap},
};

/// Once eight other starts have committed since a card's latest update,
/// serve it FIFO. A budget write or a replayed Start cannot age the queue.
const FIFO_AFTER: usize = 8;

fn waiting_before(board: &Snapshot) -> Option<u64> {
    if board.assignments.len() < FIFO_AFTER {
        return None;
    }
    // An assignment ID is allocated by its original Start. Bound the
    // memory used to recover the last eight dispatches after restart.
    let mut recent = BinaryHeap::with_capacity(FIFO_AFTER + 1);
    for receipt in board.receipts.values() {
        for id in receipt.ids.values() {
            if board.assignments.contains_key(id) {
                recent.push(Reverse(receipt.committed_seq));
                if recent.len() > FIFO_AFTER {
                    recent.pop();
                }
            }
        }
    }
    (recent.len() == FIFO_AFTER).then(|| recent.peek().unwrap().0)
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub enum Rank<'a> {
    Waiting(u64, &'a str),
    Normal(u8, Reverse<usize>, u64, &'a str),
}

/// Count a downstream Ready card only when the candidate is its *last*
/// outstanding dependency. Project-local edges keep a preview from leaking
/// changes to a different project's backlog.
pub struct Schedule<'a> {
    pub(crate) objectives: bamboo_tickets::ObjectiveScope<'a>,
    waiting_before: Option<u64>,
    unlocks: BTreeMap<&'a str, usize>,
}

impl<'a> Schedule<'a> {
    pub fn new(board: &'a Snapshot) -> Self {
        let mut unlocks = BTreeMap::new();
        let mut objectives = board.objective_scope();
        for (id, project) in &board.project.links {
            let Some(card) = board.tickets.get(id) else {
                continue;
            };
            if card.depends_on.is_empty()
                || !ready_card(board, project, card)
                || !objectives.is_open(card)
                || card.current_submission.is_some()
                || card
                    .draft_brief
                    .as_ref()
                    .is_some_and(|brief| !brief.open_questions.is_empty())
            {
                continue;
            }
            let mut missing = card
                .depends_on
                .iter()
                .filter(|id| board.accepted_input(id).is_none());
            if let (Some(last), None) = (missing.next(), missing.next()) {
                if board.project.links.get(last) == Some(project) {
                    *unlocks.entry(last.as_str()).or_default() += 1;
                }
            }
        }
        Self {
            objectives,
            waiting_before: waiting_before(board),
            unlocks,
        }
    }

    pub fn rank<'t>(&self, card: &'t Ticket) -> Rank<'t> {
        let (priority, updated, id) = order(card);
        if self.waiting_before.is_some_and(|seq| updated < seq) {
            Rank::Waiting(updated, id)
        } else {
            Rank::Normal(
                priority,
                Reverse(self.unlocks.get(id).copied().unwrap_or_default()),
                updated,
                id,
            )
        }
    }
}

/// Preflight includes unsettled effects even when physical execution stopped.
/// Recovery may retain its own exact reservation. Start still validates the
/// actual claims under the Ticket transaction.
pub fn workspace_available(
    board: &Snapshot,
    candidate: &ExecutionWorkspace,
    own: Option<&str>,
) -> bool {
    !board.assignments.values().any(|assignment| {
        Some(assignment.id.as_str()) != own
            && !assignment.resources_settled()
            && assignment
                .workspace
                .as_ref()
                .is_some_and(|old| candidate.overlaps(old))
    })
}
