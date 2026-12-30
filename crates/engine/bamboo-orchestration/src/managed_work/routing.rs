//! The model describes needs, never grants. The Host supplies the current
//! Ticket, ownership, workspace and budget facts before publishing a Start.
use bamboo_tickets::{Error, Result, Snapshot, Ticket, TicketKind, WorkState};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Execution {
    Task,
    ReadFiles,
    CreateFiles,
    EditExisting,
    RunCommand,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verification {
    Handoff,
    ReadSources,
    Artifact,
    RunTests,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Requirements {
    pub execute: BTreeSet<Execution>,
    pub verify: BTreeSet<Verification>,
    pub minimum_tokens: std::num::NonZeroU32,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Executor {
    TaskChild,
    ManagedWorktree,
}

#[derive(Debug, Serialize)]
pub struct Route {
    pub executor: Executor,
    pub inspect_exact_submission: bool,
    pub inspect_recorded_reads: bool,
    pub check_artifact_verification: bool,
    pub user_acceptance_required: bool,
}

pub(crate) fn file_scope_matches(work: &Ticket) -> bool {
    let tools = &work.contract.allowed_tools;
    tools.contains("Write") != work.required_new_files.is_empty()
        && (tools.contains("Read")
            || work
                .draft_brief
                .as_ref()
                .is_none_or(|b| b.required_files.is_empty()))
}

pub fn select(
    snapshot: &Snapshot,
    work_id: &str,
    has_workspace: bool,
    needs: Option<&Requirements>,
    now_ms: u64,
) -> Result<Route> {
    let work = snapshot
        .tickets
        .get(work_id)
        .filter(|w| w.kind == TicketKind::Work)
        .ok_or_else(|| Error::InvalidTransition("expected an existing Work".into()))?;
    if work.state != WorkState::Ready
        || work.active_assignment.is_some()
        || !snapshot.objective_open(work)
        || work.blocked.is_some()
        || work.current_submission.is_some()
    {
        return Err(Error::ResourceBlocked(
            "Inspect the current Work and assignment before starting".into(),
        ));
    }
    let route = match_tools(work, has_workspace, needs)?;
    if let Some(budget) = snapshot
        .execution_budget
        .as_ref()
        .filter(|b| b.limits.is_some())
    {
        if !snapshot.project.links.contains_key(work_id) {
            return Err(Error::ScopeDenied(
                "Token limits require an attributable Work Project".into(),
            ));
        }
        let floor = needs.map_or(1, |n| u64::from(n.minimum_tokens.get()));
        if let Some(reason) = budget.check_capacity(work_id, floor, now_ms)? {
            return Err(Error::ResourceBlocked(format!(
                "Ticket token admission blocked ({reason:?}); check owner budget and usage"
            )));
        }
    }
    Ok(route)
}

fn match_tools(work: &Ticket, has_workspace: bool, needs: Option<&Requirements>) -> Result<Route> {
    let tools = &work.contract.allowed_tools;
    bamboo_tickets::validate_native_tool_ceiling(tools.iter().map(String::as_str))?;
    if !file_scope_matches(work) {
        return Err(Error::ScopeDenied("Required inputs need Read and Managed Write needs explicit required_new_files on this Ticket".into()));
    }
    let mut reads = work
        .draft_brief
        .as_ref()
        .is_some_and(|brief| !brief.required_files.is_empty());
    let artifact = work.expected_artifact_sha256.is_some() || !work.required_new_files.is_empty();
    if let Some(needs) = needs {
        if needs.execute.is_empty() || needs.verify.is_empty() {
            return Err(Error::InvalidTransition(
                "Specify both execution and verification requirements".into(),
            ));
        }
        if needs.execute.contains(&Execution::EditExisting)
            || needs.execute.contains(&Execution::RunCommand)
        {
            return Err(Error::ScopeDenied("Standard Ticket execution cannot edit existing files or run commands. Ask the owner to authorize a coding Run on the exact Project checkout.".into()));
        }
        if needs.execute.contains(&Execution::CreateFiles) && !tools.contains("Write") {
            return Err(Error::ScopeDenied(
                "Creation requires owner-declared new files and Write".into(),
            ));
        }
        if needs.verify.contains(&Verification::RunTests) {
            return Err(Error::ScopeDenied("Standard Ticket verification cannot run tests. Ask the owner to authorize a coding Run and check the exact revision before accepting.".into()));
        }
        if needs.verify.contains(&Verification::Artifact) && !artifact {
            return Err(Error::ScopeDenied(
                "Artifact verification requires a declared file or expected digest".into(),
            ));
        }
        reads |= needs.verify.contains(&Verification::ReadSources);
        if (reads || needs.execute.contains(&Execution::ReadFiles)) && !tools.contains("Read") {
            return Err(Error::ScopeDenied(
                "Reading sources requires Read in the current Ticket contract".into(),
            ));
        }
    }
    let executor = if has_workspace {
        Executor::ManagedWorktree
    } else if tools.len() == 1 {
        Executor::TaskChild
    } else {
        return Err(Error::ScopeDenied(
            "Prepare an explicit isolated worktree for file tools".into(),
        ));
    };
    Ok(Route {
        executor,
        inspect_exact_submission: true,
        inspect_recorded_reads: reads,
        check_artifact_verification: artifact,
        user_acceptance_required: work.contract.user_acceptance_required,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_tickets::ScopeBinding;
    use serde_json::json;

    #[test]
    fn a_create_contract_never_implies_edit_test_or_read_capability() {
        let mut board = Snapshot::empty(ScopeBinding {
            scope_id: "scope".into(),
            supervisor_session_id: "manager".into(),
            binding_revision: 1,
        });
        board.tickets.insert(
            "a".into(),
            serde_json::from_value(json!({
                "id":"a","scope_id":"scope","kind":"work","depends_on":[],
                "record_revision":1,"contract_revision":1,"generation":0,"state":"ready",
                "archived":false,"updated_seq":1,
                "contract":{"title":"Create file","objective":"Produce output","constraints":[],
                    "acceptance":["Report digest"],"allowed_tools":["Task","Write"],
                    "user_acceptance_required":true},"required_new_files":["new.txt"]
            }))
            .unwrap(),
        );
        let needs = |execute: Execution, verify: Verification| Requirements {
            execute: BTreeSet::from([execute]),
            verify: BTreeSet::from([verify]),
            minimum_tokens: 1.try_into().unwrap(),
        };
        let create = needs(Execution::CreateFiles, Verification::Artifact);
        let route = select(&board, "a", true, Some(&create), 0).unwrap();
        assert!(matches!(route.executor, Executor::ManagedWorktree));
        assert!(route.check_artifact_verification && route.user_acceptance_required);
        assert!(select(&board, "a", false, Some(&create), 0).is_err());
        for need in [
            needs(Execution::EditExisting, Verification::Artifact),
            needs(Execution::RunCommand, Verification::Handoff),
            needs(Execution::CreateFiles, Verification::RunTests),
            needs(Execution::CreateFiles, Verification::ReadSources),
        ] {
            assert!(matches!(
                select(&board, "a", true, Some(&need), 0),
                Err(Error::ScopeDenied(_))
            ));
        }
        board.tickets.get_mut("a").unwrap().active_assignment = Some("old".into());
        assert!(matches!(
            select(&board, "a", true, Some(&create), 0),
            Err(Error::ResourceBlocked(_))
        ));
        let work = board.tickets.get_mut("a").unwrap();
        work.active_assignment = None;
        work.required_new_files.clear();
        assert!(select(&board, "a", true, None, 0).is_err());
        board
            .tickets
            .get_mut("a")
            .unwrap()
            .contract
            .allowed_tools
            .remove("Write");
        assert!(matches!(
            select(&board, "a", false, None, 0).unwrap().executor,
            Executor::TaskChild
        ));
    }
}
