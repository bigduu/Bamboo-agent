//! Read-only Project projection. The model sees neither the private board
//! nor any free-form Ticket, request, artifact or Worker text.
use super::super::{
    project_manager::{
        self,
        goal_dispatch::{self, Origin, Workers},
    },
    TicketApplication,
};
use bamboo_domain::{ProjectManifest, Session, SessionCallerReference};
use bamboo_engine::auto_dream::extraction_sources_are_secret_safe;
use bamboo_tickets::{Error, Health, Result, Snapshot};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

pub(super) mod cards;
#[cfg(test)]
mod tests;

const MAX_TICKETS: usize = 12;
const MAX_WORKERS: usize = 6;
const MAX_BYTES: usize = 8192;

pub(super) struct Observation {
    pub(super) data: Value,
    pub(super) marker: String,
    pub(super) attention: Option<String>,
    pub(super) accepted: bool,
    pub(super) counts: super::Counts,
    pub(super) candidates: Vec<(String, u64)>,
    origin: Option<Origin>,
}

impl Observation {
    pub(super) async fn dispatch(
        &self,
        app: &TicketApplication,
        work_id: &str,
        record_revision: u64,
        fence: &super::DispatchFence,
    ) -> Result<()> {
        if !fence.valid()
            || !self
                .candidates
                .iter()
                .any(|(id, rev)| id == work_id && *rev == record_revision)
        {
            return Err(Error::RevisionConflict);
        }
        self.origin
            .as_ref()
            .ok_or(Error::RevisionConflict)?
            .start(app, work_id, record_revision, fence)
            .await
    }
}

fn unavailable() -> Error {
    Error::denied("Selected Project Work is unavailable")
}

async fn current_board(app: &TicketApplication) -> Result<Option<Snapshot>> {
    // An empty installation may still have independent Workers. Never try
    // to initialize a scope or silently follow a replacement Supervisor.
    let board = if app.service.get().is_some() {
        let (service, authority) = app.authority(project_manager::coordinator()).await?;
        if service.health() != Health::Writable {
            return Err(Error::unavailable("Ticket recovery required"));
        }
        Some(service.supervisor_snapshot(&authority)?.1)
    } else {
        None
    };
    Ok(board)
}

// Scope validation precedes Manager creation. An abandoned binding must
// neither prevent an explicit first grant nor be repaired by a resume.
pub(super) async fn validate_selection(
    app: &TicketApplication,
    project: &ProjectManifest,
    work_ids: &[String],
) -> Result<()> {
    let board = current_board(app).await?;
    project_view(
        project,
        None,
        board.as_ref(),
        work_ids,
        Workers::default(),
        false,
    )?;
    Ok(())
}

pub(super) async fn observe(
    app: &TicketApplication,
    project: &ProjectManifest,
    work_ids: &[String],
) -> Result<Observation> {
    observe_for_check(app, project, work_ids, false).await
}

fn assignments_settled(board: &Snapshot, project: &bamboo_domain::ProjectId) -> bool {
    // Stopping the process and publishing its result are separate writes.
    // A crash between them leaves the current assignment attached, even
    // when its resources have all been released. Submit clears that link.
    board.project.links.iter().all(|(id, linked)| {
        linked != project
            || board
                .tickets
                .get(id)
                .is_some_and(|work| work.active_assignment.is_none())
    }) && board
        .assignments
        .values()
        .all(|a| board.project.links.get(&a.work_id) != Some(project) || a.resources_settled())
}

pub(super) async fn observe_for_check(
    app: &TicketApplication,
    project: &ProjectManifest,
    work_ids: &[String],
    monitor_only: bool,
) -> Result<Observation> {
    let host = app.project_work_host()?;
    let verify = || {
        let current = project_manager::active_project(&host.creator.projects, &project.id)?;
        if current.revision != project.revision
            || current.project_manager != project.project_manager
        {
            return Err(Error::RevisionConflict);
        }
        Ok(())
    };
    verify()?;
    let manager = if let Some(binding) = &project.project_manager {
        let current = app
            .storage
            .load_runtime_control_plane(&binding.session_id.to_string())
            .await?
            .filter(|s| project_manager::manager_matches(project, s));
        if current.is_none() {
            // A concurrent replacement is stale. A missing Root under
            // an unchanged manifest is a lost grant and needs a report.
            verify()?;
            return Err(Error::denied("Project Manager missing"));
        }
        current
    } else {
        None
    };
    let workers = match &manager {
        Some(manager) if work_ids.is_empty() => {
            goal_dispatch::workers(app, project, manager).await?
        }
        _ => Workers::default(),
    };
    let board = current_board(app).await?;
    if monitor_only {
        // Inspect the whole Project, even for a single-Ticket goal. Neither
        // missing scope authority nor an unconfirmed stop proves quiescence.
        let settled = match &board {
            Some(board) => assignments_settled(board, &project.id),
            None => super::super::initialization::scope_is_empty(&app.root.join("tickets"))?,
        };
        if !settled {
            return Err(Error::denied(
                "Outstanding Project work requires owner review",
            ));
        }
    }
    let dispatch = !monitor_only && app.require_managed_work_enabled().await.is_ok();
    let observation = project_view(
        project,
        manager.as_ref(),
        board.as_ref(),
        work_ids,
        workers,
        dispatch,
    )?;
    verify()?;
    Ok(observation)
}

fn project_view(
    project: &ProjectManifest,
    manager: Option<&Session>,
    board: Option<&Snapshot>,
    work_ids: &[String],
    mut workers: Workers,
    dispatch: bool,
) -> Result<Observation> {
    let manager_pending = manager.is_some_and(|m| {
        bamboo_orchestration::managed_session::project_worker::progress::pending_input(m).is_some()
    });
    let manager = manager.filter(|manager| {
        !manager
            .agent_runtime_state
            .as_ref()
            .is_some_and(|s| s.read_only || s.plan_mode.is_some())
    });
    let origin = manager
        .zip(board)
        .filter(|_| dispatch)
        .map(|(manager, board)| Origin::new(project, manager, board));
    let mut marker = Sha256::new();
    marker.update(serde_json::to_vec(&(
        &project.id,
        project.revision,
        manager.map(SessionCallerReference::from),
        manager_pending,
        board.map(|s| (&s.binding, s.authority_epoch)),
        &workers.changes,
    ))?);
    let summary = match board {
        Some(board) => {
            cards::summarize(board, &project.id, work_ids, origin.is_some(), &mut marker)?
        }
        None if work_ids.is_empty() => cards::Summary::default(),
        None => return Err(unavailable()),
    };
    let needs_attention = summary.attention || !workers.attention.is_empty();
    let attention = needs_attention.then(|| {
        super::digest((
            hex::encode(summary.attention_marker.finalize()),
            &workers.attention,
        ))
    });
    let pending_progress = summary.pending || workers.pending;
    let accepted = !manager_pending
        && summary.total != 0
        && summary.total == summary.accepted
        && !needs_attention
        && !pending_progress;
    let worker_count = workers.rows.len();
    workers.rows.truncate(MAX_WORKERS);
    let mut data = json!({
        "scope": if work_ids.is_empty() { "project" } else { "selected" },
        "board": match (board.is_some(), summary.total) {
            (false, _) => "unavailable",
            (_, 0) => "empty",
            _ => "available",
        },
        "ticket_count": summary.total, "accepted_count": summary.accepted,
        "accepted": accepted, "needs_attention": needs_attention, "pending_progress": pending_progress,
        "omitted_tickets": summary.total, "tickets": [],
        "omitted_workers": worker_count - workers.rows.len(), "workers": workers.rows,
    });
    // Budget the exact JSON encoding. A hidden or truncated row must never
    // become a model-selectable Start, even if the rest of its ID is known.
    let mut budget = MAX_BYTES.saturating_sub(serde_json::to_vec(&data)?.len());
    let mut candidates = vec![];
    let mut tickets = vec![];
    let mut ids = vec![];
    for row in summary.rows {
        let bytes = serde_json::to_vec(&row.data)?.len() + 1;
        if bytes > budget {
            continue;
        }
        budget -= bytes;
        ids.push(row.work.id.as_str());
        if row.candidate {
            candidates.push((row.work.id.clone(), row.work.record_revision));
        }
        tickets.push(row.data);
    }
    if !extraction_sources_are_secret_safe(&ids) {
        return Err(unavailable());
    }
    data["omitted_tickets"] = json!(summary.total - tickets.len());
    data["tickets"] = Value::Array(tickets);
    marker.update(serde_json::to_vec(&data)?);
    Ok(Observation {
        data,
        marker: hex::encode(marker.finalize()),
        attention,
        accepted,
        counts: super::Counts {
            ticket_count: summary.total,
            accepted_count: summary.accepted,
            worker_count,
            pending: pending_progress,
            needs_attention,
            observed_at: chrono::Utc::now(),
        },
        candidates,
        origin,
    })
}
