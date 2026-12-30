//! Model output is an inert, bounded proposal. Only a revision-checked owner
//! action can materialize it. The ledger is the sole owner of the resulting DAG.
use super::*;
use bamboo_tickets::{Contract, Operation, TicketKind};
use std::collections::BTreeSet;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Item {
    title: String,
    objective: String,
    acceptance: String,
    // One-based positions in this proposal, never model-supplied Ticket IDs.
    depends_on: Vec<usize>,
}

pub(super) fn valid(items: &[Item]) -> bool {
    let mut titles = BTreeSet::new();
    (1..=6).contains(&items.len())
        && items.iter().enumerate().all(|(index, item)| {
            let mut seen = BTreeSet::new();
            safe(&item.title, 100)
                && titles.insert(item.title.trim().to_lowercase())
                && safe(&item.objective, 400)
                && safe(&item.acceptance, 400)
                && item
                    .depends_on
                    .iter()
                    .all(|n| *n > 0 && *n <= index && seen.insert(*n))
        })
}

fn operations(project_id: &ProjectId, goal: &Goal, items: &[Item]) -> Vec<Operation> {
    let name = |index: usize| format!("item_{index}");
    let mut operations = Vec::with_capacity(items.len() * 3);
    for (i, item) in items.iter().enumerate() {
        let id = name(i + 1);
        operations.push(Operation::Create {
            temp_id: id.clone(),
            kind: TicketKind::Work,
            parent: None,
            contract: Contract {
                title: item.title.clone(),
                objective: item.objective.clone(),
                constraints: vec![
                    format!("Project goal {}: {}", goal.id, goal.target.objective),
                    format!("Project acceptance: {}", goal.target.acceptance),
                ],
                acceptance: vec![item.acceptance.clone()],
                allowed_tools: BTreeSet::from(["Task".into(), "Read".into()]),
                user_acceptance_required: true,
            },
            depends_on: item.depends_on.iter().map(|n| name(*n)).collect(),
        });
        operations.push(Operation::AssociateProject {
            ticket_id: id.clone(),
            project_id: project_id.clone(),
        });
        operations.push(Operation::Ready { work_id: id });
    }
    operations
}

impl TicketApplication {
    // Caller holds the Project goal write guard throughout this operation.
    pub(super) async fn approve_plan(
        &self,
        project: &ProjectManifest,
        entry: &mut Entry,
    ) -> Result<(), Error> {
        let goal = &entry.goal;
        if !entry.running()
            || goal.expired(Utc::now())
            || goal.mode != Mode::Manage
            || !goal.target.ticket_ids.is_empty()
            || !valid(&goal.proposed_plan)
        {
            return Err(Error::Conflict);
        }
        let fence = DispatchFence {
            identity: entry.identity.clone().ok_or(Error::Forbidden)?,
            expires: goal.expires_at.ok_or(Error::Forbidden)?,
            stop: entry.lease.clone().ok_or(Error::Forbidden)?,
        };
        let (service, authority) = self
            .authority(project_manager::coordinator())
            .await
            .map_err(|_| Error::Unavailable)?;
        // The immutable operation ID also covers a crash after Ticket commit
        // but before publication of the updated goal. A different DAG conflicts.
        let key = format!("goal-plan-v1-{}", goal.id);
        let command = service
            .prepare_command(
                &authority,
                &key,
                operations(&project.id, goal, &goal.proposed_plan),
            )
            .map_err(|_| Error::Conflict)?;
        let (_, board) = service.published().map_err(|_| Error::Unavailable)?;
        if !board.receipts.contains_key(&key)
            && (board.seq != command.expected_seq
                || !evidence::cards::empty_project(&board, &project.id)
                    .map_err(|_| Error::Conflict)?)
        {
            return Err(Error::Conflict);
        }
        fence
            .verify(self, project)
            .await
            .map_err(|_| Error::Forbidden)?;
        let receipt = self
            .update_guarded(project_manager::coordinator(), &command, || {
                let lease = project_manager::native_run::retain_project(self, project)?;
                fence.validate_commit(self)?;
                Ok(lease)
            })
            .await
            .map_err(|e| match e {
                bamboo_tickets::Error::RevisionConflict
                | bamboo_tickets::Error::IdempotencyConflict => Error::Conflict,
                bamboo_tickets::Error::ScopeDenied(_) => Error::Forbidden,
                _ => Error::Unavailable,
            })?;
        entry.goal.planned_tickets = (1..=goal.proposed_plan.len())
            .map(|i| receipt.ids[&format!("item_{i}")].clone())
            .collect();
        entry.goal.proposed_plan.clear();
        entry.goal.blocker = None;
        entry.schedule_check(Utc::now());
        Ok(())
    }
}
