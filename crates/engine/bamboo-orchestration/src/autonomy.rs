//! Reconcile a Supervisor's own admitted work before idle. This is an observation
//! and a bounded opportunity to plan, never an execution grant.
use bamboo_domain::{ConditionWait, Session, SessionCallerReference, SessionMessageId, WaitMode};
use bamboo_tickets::{Command, Operation, Snapshot, WorkState};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

mod replan;

pub const JOURNAL: &str = "runtime.supervisor_objectives_v1";
const LIMIT: usize = 8;
const MAX_DECISIONS: usize = 12;

#[derive(Default, Serialize, Deserialize)]
struct Journal {
    owner: String,
    operations: Vec<String>,
    decisions: Vec<String>,
    reason: String,
    #[serde(default)]
    recovery: replan::History,
}

fn owner(session: &Session) -> Option<String> {
    session.supervisor_incarnation_id()?;
    let input = session
        .agent_runtime_state
        .as_ref()?
        .last_human_input
        .as_ref()?;
    Some(
        SessionMessageId::stable(
            "supervisor-objectives",
            &json!([SessionCallerReference::from(session), input]),
        )
        .to_string(),
    )
}

fn load(session: &Session) -> Option<Journal> {
    let journal: Journal = serde_json::from_str(session.metadata.get(JOURNAL)?).ok()?;
    (journal.owner == owner(session)?
        && journal.recovery.valid()
        && journal.operations.len() <= LIMIT
        && journal.decisions.len() <= MAX_DECISIONS)
        .then_some(journal)
}

pub fn tracking(session: &Session) -> bool {
    load(session).is_some_and(|j| !j.operations.is_empty() && j.decisions.len() < MAX_DECISIONS)
}

/// Only successful native work_update/work_dispatch results reach this point.
/// Revalidate the operation against the authoritative ledger at every decision.
pub fn enroll(session: &mut Session, result: &str) {
    let Some(owner) = owner(session) else { return };
    let Ok(value) = serde_json::from_str::<Value>(result) else {
        return;
    };
    let receipts: Vec<&Value> = match value["status"].as_str() {
        Some("committed" | "accepted_for_dispatch") => vec![&value["receipt"]],
        Some("resolved") => value["resolution"]["groups"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|group| group["status"] == "committed")
            .map(|group| &group["receipt"])
            .collect(),
        _ => return,
    };
    let mut journal = load(session).unwrap_or_else(|| Journal {
        owner,
        ..Default::default()
    });
    for receipt in receipts {
        let Some(id) = receipt["operation_id"]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 256)
        else {
            continue;
        };
        if !journal.operations.iter().any(|op| op == id) && journal.operations.len() < LIMIT {
            journal.operations.push(id.into());
        }
    }
    session
        .metadata
        .insert(JOURNAL.into(), json!(journal).to_string());
}

#[derive(Debug)]
pub enum Decision {
    Reconsider(String),
    Await(ConditionWait),
    Stop,
}

fn selected(board: &Snapshot, journal: &Journal) -> BTreeMap<String, Option<String>> {
    let mut ids = BTreeMap::new();
    for op in &journal.operations {
        let Some(receipt) = board.receipts.get(op) else {
            continue;
        };
        let direct =
            receipt.principal == format!("supervisor:{}", board.binding.supervisor_session_id);
        if !direct
            && !board.resolutions.values().any(|resolution| {
                resolution
                    .ingress
                    .as_ref()
                    .is_some_and(|input| receipt.principal == format!("user:{}", input.user_id))
                    && resolution.groups.iter().any(|g| {
                        g.status == bamboo_tickets::ResolutionStatus::Committed
                            && g.operation_id == *op
                            && g.receipt.as_ref() == Some(receipt)
                    })
            })
        {
            continue;
        }
        let Ok(command) = serde_json::from_str::<Command>(&receipt.canonical_request) else {
            continue;
        };
        if command.binding != board.binding
            || command.expected_epoch != board.authority_epoch
            || command.operation_id != *op
        {
            continue;
        }
        for operation in command.operations {
            let (work_id, attempt) = match operation {
                Operation::Ready { work_id } => (work_id, None),
                Operation::Start {
                    work_id, temp_id, ..
                } => {
                    let Some(id) = receipt.ids.get(&temp_id) else {
                        continue;
                    };
                    (work_id, Some(id))
                }
                _ => continue,
            };
            let resolved = receipt.ids.get(&work_id).unwrap_or(&work_id);
            let Some(work) = board.tickets.get(resolved) else {
                continue;
            };
            if let Some(assignment_id) = attempt {
                let Some(a) = board.assignments.get(assignment_id) else {
                    continue;
                };
                if a.work_id != work.id
                    || a.contract_revision != work.contract_revision
                    || a.generation != work.generation
                    || a.authority_epoch != board.authority_epoch
                {
                    continue;
                }
            } else if work.updated_seq != receipt.committed_seq {
                continue;
            }
            if ids.len() < LIMIT || ids.contains_key(resolved) {
                ids.insert(resolved.clone(), attempt.cloned());
            }
        }
    }
    ids
}

pub fn reconcile(session: &mut Session, board: &Snapshot, capacity: usize) -> Decision {
    let Some(mut journal) = load(session) else {
        return Decision::Stop;
    };
    if journal.decisions.len() >= MAX_DECISIONS
        || board.binding.supervisor_session_id != session.id
        || board.binding.scope_id
            != format!(
                "supervisor/{}",
                session.supervisor_incarnation_id().expect("verified owner")
            )
    {
        return Decision::Stop;
    }
    let caller = SessionCallerReference::from(&*session);
    let mut recovery = Vec::new();
    let mut checks = Vec::new();
    let mut actions = Vec::new();
    let mut ready = Vec::new();
    let mut reviews = Vec::new();
    let available = capacity.saturating_sub(board.occupied_dispatch_slots());
    for (id, attempt) in selected(board, &journal) {
        let Some(outcome) = board.outcome(&id) else {
            continue;
        };
        let work = outcome.work;
        if work.paused || work.archived || outcome.accepted {
            continue;
        }
        if work.blocked.is_some() {
            if let Some(advice) = journal.recovery.observe(board, work, attempt.as_deref()) {
                recovery.push(format!("Work {id:?}. {}", advice.instruction()));
            }
            continue;
        }
        let Some(condition) = crate::ticket_progress::condition(&caller, board, work) else {
            continue;
        };
        match work.state {
            WorkState::Ready
                if board.dependencies_ready(work)
                    && work.active_assignment.is_none()
                    && work
                        .draft_brief
                        .as_ref()
                        .is_none_or(|b| b.open_questions.is_empty()) =>
            {
                if available > 0 {
                    ready.push(id);
                    actions.push(condition);
                    continue;
                } else if let Some(slot) =
                    crate::ticket_progress::capacity_condition(&caller, board, work)
                {
                    checks.push(slot);
                    continue;
                }
            }
            WorkState::Submitted
                if outcome.evidence.is_some()
                    && outcome.attempt.is_some_and(|a| a.process_stopped) =>
            {
                reviews.push(id);
                actions.push(condition);
                continue;
            }
            WorkState::Active | WorkState::Submitted | WorkState::Ready => {}
            _ => continue,
        }
        checks.push(condition);
    }
    let key =
        SessionMessageId::stable("objective-plan", &json!([ready, reviews, actions])).to_string();
    // A new failure must not reissue an unchanged sibling's ready/review offer.
    // Charge a combined offer once against the same objective-wide decision cap.
    let fresh = !actions.is_empty() && !journal.decisions.contains(&key);
    let result = if fresh || !recovery.is_empty() {
        let key = if fresh {
            key
        } else {
            SessionMessageId::stable("objective-replan", &json!(journal.recovery)).to_string()
        };
        journal.decisions.push(key);
        let mut advice = if fresh {
            format!("Current objective has ready work {ready:?} and review candidates {reviews:?}. Recheck the exact current state and capabilities. Advance authorized independent work within the original request. Verify submissions against original criteria. Respect user holds and explicit acceptance. If an action is unavailable, report its blocker. Never repeat an uncertain action.")
        } else {
            String::new()
        };
        if !recovery.is_empty() {
            if fresh {
                advice.push(' ');
            }
            advice.push_str(&recovery.join(" "));
            advice.push_str(" Preserve successful independent work. Check current state, capabilities, remaining budget and user authority before any revised plan. This observation does not authorize retries or override holds.");
        }
        Decision::Reconsider(advice)
    } else if checks.is_empty() {
        Decision::Stop
    } else {
        let key = SessionMessageId::stable("objective-wait", &json!(checks)).to_string();
        if journal.decisions.contains(&key) {
            Decision::Stop
        } else {
            journal.decisions.push(key);
            Decision::Await(ConditionWait {
                mode: WaitMode::Any,
                quorum: None,
                deadline_ms: 900_000,
                conditions: checks,
                delivery: false,
                delivery_task: None,
                delivery_v3: None,
                checkout: None,
                head: None,
                base: None,
                repository: None,
            })
        }
    };
    journal.reason = match &result {
        Decision::Stop => "no_new_action",
        Decision::Await(_) => "waiting_for_ticket_change",
        Decision::Reconsider(_) if !recovery.is_empty() => "replan",
        Decision::Reconsider(_) => "ready_or_review",
    }
    .into();
    session
        .metadata
        .insert(JOURNAL.into(), json!(journal).to_string());
    result
}
