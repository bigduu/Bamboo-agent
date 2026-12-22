//! One deterministic Work order for host dispatch and previews. Selection
//! never authorizes a start. Retries of committed intents bypass this queue.
use crate::project_scan::{eligible, order, ready_card};
use bamboo_domain::ProjectId;
use bamboo_tickets::{ExecutionWorkspace, Snapshot, Ticket};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
};

/// Bound priority inversion in units of ledger progress. Once a card has
/// waited this many revisions since its last update, it joins the FIFO lane.
/// No wall-clock read, persistent queue or new authority is needed for replay.
const FIFO_AFTER: u64 = 128;

#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub enum Rank<'a> {
    Waiting(u64, &'a str),
    Normal(u8, Reverse<usize>, u64, &'a str),
}

/// Count a downstream Ready card only when the candidate is its *last*
/// outstanding dependency. Project-local edges keep a preview from leaking
/// changes to a different project's backlog.
pub struct Schedule<'a> {
    seq: u64,
    unlocks: BTreeMap<&'a str, usize>,
}

impl<'a> Schedule<'a> {
    pub fn new(board: &'a Snapshot) -> Self {
        let mut unlocks = BTreeMap::new();
        for (id, project) in &board.project.links {
            let Some(card) = board.tickets.get(id) else {
                continue;
            };
            if card.depends_on.is_empty()
                || !ready_card(board, project, card)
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
            seq: board.seq,
            unlocks,
        }
    }

    pub fn rank<'t>(&self, card: &'t Ticket) -> Rank<'t> {
        let (priority, updated, id) = order(card);
        if self.seq.saturating_sub(updated) >= FIFO_AFTER {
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

/// Choose the next project to inspect from the Host's due scan permits.
/// Workspace and admission are rechecked by the selected project's scan.
pub fn preferred_scan_project(board: &Snapshot, due: &BTreeSet<ProjectId>) -> Option<ProjectId> {
    let schedule = Schedule::new(board);
    board
        .project
        .links
        .iter()
        .filter_map(|(id, project)| {
            if !due.contains(project) {
                return None;
            }
            let card = board.tickets.get(id)?;
            eligible(board, project, card).then(|| (schedule.rank(card), project))
        })
        .min()
        .map(|(_, id)| id.clone())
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
