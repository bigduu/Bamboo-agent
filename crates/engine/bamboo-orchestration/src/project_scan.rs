//! Program-owned eligibility for Project Work and optional display summaries.

use bamboo_domain::{Message, ProjectId, TaskPriority};
use bamboo_tickets::{Snapshot, Ticket, TicketKind, WorkState};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

pub const INPUT_TOKENS: u32 = 4096;
pub const OUTPUT_TOKENS: u32 = 256;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Blocker {
    OpenQuestions,
    Dependencies,
    ToolContract,
    WorkspaceUnavailable,
    WorktreeChoiceRequired,
    WorktreeBusy,
    SectionChoiceRequired,
    DispatchUnavailable { reason: String },
    RequiredFileUnavailable { path: String },
}

pub fn ready_card(snapshot: &Snapshot, project: &ProjectId, ticket: &Ticket) -> bool {
    snapshot.project.links.get(&ticket.id) == Some(project)
        && ticket.kind == TicketKind::Work
        && ticket.state == WorkState::Ready
        && !ticket.archived
        && !ticket.paused
        && ticket.blocked.is_none()
        && ticket.active_assignment.is_none()
}

pub(crate) fn prerequisite_blocker(snapshot: &Snapshot, ticket: &Ticket) -> Option<Blocker> {
    if ticket
        .draft_brief
        .as_ref()
        .is_some_and(|brief| !brief.open_questions.is_empty())
    {
        return Some(Blocker::OpenQuestions);
    }
    if !snapshot.dependencies_ready(ticket) {
        return Some(Blocker::Dependencies);
    }
    None
}

pub fn blocker(snapshot: &Snapshot, ticket: &Ticket) -> Option<Blocker> {
    if !snapshot.objective_open(ticket) {
        return Some(Blocker::DispatchUnavailable {
            reason: "inactive_objective".into(),
        });
    }
    open_work_blocker(snapshot, ticket)
}

pub(crate) fn open_work_blocker(snapshot: &Snapshot, ticket: &Ticket) -> Option<Blocker> {
    if let Some(blocker) = prerequisite_blocker(snapshot, ticket) {
        return Some(blocker);
    }
    if !crate::managed_work::supports_contract(&ticket.contract)
        || !crate::managed_work::routing::file_scope_matches(ticket)
    {
        return Some(Blocker::ToolContract);
    }
    None
}

pub fn eligible(snapshot: &Snapshot, project: &ProjectId, ticket: &Ticket) -> bool {
    crate::dispatch::eligible(snapshot, project, ticket, crate::dispatch::Route::Scan)
}

/// Cheap scheduling observation. The Host still verifies the current Project,
/// filesystem inputs, exact revision and dispatch capacity at admission.
#[derive(Default)]
pub struct ScanReadiness {
    occupied_slots: usize,
    candidates: BTreeMap<ProjectId, BTreeMap<String, u64>>,
    order: Vec<ProjectId>,
}

impl ScanReadiness {
    pub fn observe(snapshot: &Snapshot, projects: &BTreeSet<ProjectId>) -> Self {
        let mut observed = Self {
            occupied_slots: snapshot.occupied_dispatch_slots(),
            ..Self::default()
        };
        let mut schedule = crate::scheduling::Schedule::new(snapshot);
        let mut best = BTreeMap::new();
        for (id, project) in &snapshot.project.links {
            if !projects.contains(project) {
                continue;
            }
            if let Some(work) = snapshot.tickets.get(id).filter(|work| {
                crate::dispatch::eligible_in(
                    &mut schedule.objectives,
                    project,
                    work,
                    crate::dispatch::Route::Scan,
                )
            }) {
                let rank = schedule.rank(work);
                let slot = best.entry(project).or_insert_with(|| schedule.rank(work));
                if rank < *slot {
                    *slot = rank;
                }
                observed
                    .candidates
                    .entry(project.clone())
                    .or_default()
                    .insert(id.clone(), work.record_revision);
            }
        }
        let mut ordered: Vec<_> = best.into_iter().map(|(id, rank)| (rank, id)).collect();
        ordered.sort_unstable();
        observed.order = ordered.into_iter().map(|(_, id)| id.clone()).collect();
        observed
    }

    /// A scheduling hint only. Scan rechecks authority, the current
    /// board and physical resources after claiming a due Project.
    pub fn preferred_project(&self, due: &BTreeSet<ProjectId>) -> Option<ProjectId> {
        self.order
            .iter()
            .find(|project| due.contains(*project))
            .cloned()
    }

    pub fn should_rescan(
        &self,
        previous: &Self,
        project: &ProjectId,
        start_committed: bool,
    ) -> bool {
        self.candidates.get(project).is_some_and(|ready| {
            start_committed
                || self.occupied_slots < previous.occupied_slots
                || ready.iter().any(|(id, revision)| {
                    previous
                        .candidates
                        .get(project)
                        .and_then(|cards| cards.get(id))
                        != Some(revision)
                })
        })
    }
}

pub fn order(ticket: &Ticket) -> (u8, u64, &str) {
    let priority = match ticket.priority {
        TaskPriority::Critical => 0,
        TaskPriority::High => 1,
        TaskPriority::Medium => 2,
        TaskPriority::Low => 3,
    };
    (priority, ticket.updated_seq, &ticket.id)
}

pub fn summary_messages(ticket: &Ticket) -> Option<[Message; 2]> {
    let input = serde_json::to_string(&json!({
        "title": ticket.contract.title,
        "objective": ticket.contract.objective,
        "acceptance": ticket.contract.acceptance,
    }))
    .ok()?;
    (input.len() <= 3000).then(|| {
        [
            Message::system(concat!(
                "Summarize the requested deliverable in the language of this Work card. ",
                "Write one short plain sentence for the board."
            )),
            Message::user(input),
        ]
    })
}

pub fn parse_summary(text: &str) -> Option<String> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Reply {
        summary: String,
    }
    let text = text.trim();
    let summary = if text.starts_with('{') {
        serde_json::from_str::<Reply>(text).ok()?.summary
    } else {
        text.to_owned()
    };
    let summary = summary.trim();
    (!summary.is_empty()
        && summary.len() <= 400
        && !summary.starts_with(['{', '}', '[', '"', '`'])
        && !summary.chars().any(char::is_control))
    .then(|| summary.to_owned())
}

#[cfg(test)]
mod tests {
    use super::parse_summary;

    #[test]
    fn board_summary_accepts_plain_text_and_ignores_old_dispatch_decisions() {
        let summary = "核查 Playwright 用例中的项目切换与看板用量断言。";
        assert_eq!(parse_summary(summary).as_deref(), Some(summary));
        assert_eq!(
            parse_summary(r#"{"summary":"Write help."}"#).as_deref(),
            Some("Write help.")
        );
        assert_eq!(
            parse_summary(r#"{"dispatchable":false,"reason":"No."}"#),
            None
        );
        assert_eq!(parse_summary(r#""summary":"Write help."}"#), None);
        assert_eq!(parse_summary("Multiple\nlines"), None);
    }
}
