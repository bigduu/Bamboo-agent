//! Decision for a single, authorized snapshot. Positions refer to the response,
//! never to an executable target. No polling or implicit grants.
use super::progress::{pending_input, terminal};
use bamboo_domain::Session;
use serde::Serialize;
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerAction {
    ReviewResult,
    RouteInput,
    InspectStatus,
    WaitForChange,
}

impl WorkerAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReviewResult => "review_result",
            Self::RouteInput => "route_input",
            Self::InspectStatus => "inspect_status",
            Self::WaitForChange => "wait_for_change",
        }
    }

    pub fn observe(worker: &Session, live: Option<&str>) -> Self {
        if pending_input(worker).is_some() {
            Self::RouteInput
        } else if terminal(worker, live).is_some() {
            Self::ReviewResult
        } else if live.is_some() {
            Self::WaitForChange
        } else {
            Self::InspectStatus
        }
    }
}

/// Each group contains zero-based row indices in first-seen order. Keep
/// missing and unowned rows in the caller's response but out of the agenda.
#[derive(Debug, Default, Eq, PartialEq, Serialize)]
pub struct WorkerAgenda {
    pub review_result: Vec<usize>,
    pub route_input: Vec<usize>,
    pub inspect_status: Vec<usize>,
    pub wait_for_change: Vec<usize>,
}

impl WorkerAgenda {
    /// The Host bounds the input to one page or an explicit inspection batch.
    pub fn decide<'a>(rows: impl IntoIterator<Item = (usize, &'a str, WorkerAction)>) -> Self {
        let mut seen = BTreeSet::new();
        let mut agenda = Self::default();
        for (index, id, action) in rows {
            if id.is_empty() || !seen.insert(id) {
                continue;
            }
            match action {
                WorkerAction::ReviewResult => &mut agenda.review_result,
                WorkerAction::RouteInput => &mut agenda.route_input,
                WorkerAction::InspectStatus => &mut agenda.inspect_status,
                WorkerAction::WaitForChange => &mut agenda.wait_for_change,
            }
            .push(index);
        }
        agenda
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use WorkerAction::*;

    #[test]
    fn ready_results_survive_pending_siblings_and_duplicate_observations() {
        let rows = [
            (0, "c", ReviewResult),
            (1, "b", WaitForChange),
            (2, "a", ReviewResult),
            (3, "c", ReviewResult),
            (5, "q", RouteInput),
            (6, "unknown", InspectStatus),
        ];
        let agenda = WorkerAgenda::decide(rows);
        assert_eq!(agenda.review_result, [0, 2]);
        assert_eq!(agenda.wait_for_change, [1]);
        assert_eq!(agenda.route_input, [5]);
        assert_eq!(agenda.inspect_status, [6]);
        assert_eq!(WorkerAgenda::decide(rows), agenda);
        assert_eq!(WorkerAgenda::decide([]), WorkerAgenda::default());
    }

    #[test]
    fn active_run_precedes_stale_completion_but_an_open_request_needs_the_owner() {
        let mut worker = Session::new("worker", "model");
        assert_eq!(WorkerAction::observe(&worker, None), InspectStatus);
        for outcome in ["completed", "failed", "cancelled", "error", "timeout"] {
            worker.set_last_run_status(outcome);
            assert_eq!(WorkerAction::observe(&worker, None), ReviewResult);
            assert_eq!(WorkerAction::observe(&worker, Some("new")), WaitForChange);
        }
        worker.set_pending_question(
            "q".into(),
            "ask_user".into(),
            "private".into(),
            vec![],
            true,
        );
        assert_eq!(WorkerAction::observe(&worker, Some("new")), RouteInput);
        assert_eq!(WorkerAction::observe(&worker, None), RouteInput);
    }
}
