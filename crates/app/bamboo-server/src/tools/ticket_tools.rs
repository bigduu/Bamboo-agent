//! Bounded model tools over the same application service as HTTP.
//! The original executing Supervisor observation is required on every call.
use crate::{
    app_state::ticket_application::TicketApplication,
    handlers::agent::tickets::{ChangesRequest, InspectRequest, SearchRequest},
};
use async_trait::async_trait;
use bamboo_agent_core::tools::{
    Tool, ToolClass, ToolCtx, ToolError, ToolExecutor, ToolOutcome, ToolResult,
};
use bamboo_tickets::*;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::{Arc, Weak};

mod project_work;
mod schema;
pub mod semantic_schema;
#[cfg(test)]
mod tests;

pub const NAMES: &[&str] = &[
    "work_overview",
    "work_search",
    "work_inspect",
    "work_changes",
    "work_update",
    "work_dispatch",
    // Work Review needs the Host read-only Project identity proof.
    #[cfg(unix)]
    "work_review",
];

/// Production definition reused by opt-in proposal-only live model evaluation.
pub fn work_update_parameters() -> Value {
    schema::parameters("work_update")
}

pub fn overlay(
    mut base: Arc<dyn ToolExecutor>,
    app: Arc<TicketApplication>,
) -> Arc<dyn ToolExecutor> {
    // Install the guarded definitions before explicit initialization so an
    // already-built runtime can use the scope as soon as the owner creates it.
    // Every invocation still validates the original Supervisor and live binding.
    for &name in NAMES {
        base = Arc::new(super::OverlayToolExecutor::new(
            base,
            Arc::new(TicketTool {
                app: Arc::downgrade(&app),
                name,
            }),
        ));
    }
    project_work::overlay(base, &app)
}

pub struct TicketTool {
    // Tool surfaces can outlive their Host through runtime back-references.
    // An invocation upgrades once and retains its Host until every await ends.
    app: Weak<TicketApplication>,
    name: &'static str,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Mutation {
    operation_id: String,
    expected_seq: u64,
    expected_epoch: u64,
    operations: Vec<Operation>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Review {
    #[serde(default)]
    mode: bamboo_orchestration::work_review::WorkReviewMode,
    project_id: String,
    work_id: String,
    assignment_id: String,
    operation_id: uuid::Uuid,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SemanticMutation {
    message_id: String,
    proposal: MessageProposal,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OverviewRequest {
    world: Option<bamboo_orchestration::world::WorldRequest>,
    message_id: Option<String>,
}

impl TicketTool {
    fn mutating(&self) -> bool {
        matches!(self.name, "work_update" | "work_dispatch" | "work_review")
    }

    async fn call(&self, args: Value, ctx: &ToolCtx) -> Result<Value> {
        let caller = ctx
            .session_id()
            .ok_or_else(|| Error::ScopeDenied("executing Supervisor context missing".into()))?;
        let reference = ctx
            .executing_supervisor_for(caller)
            .ok_or_else(|| {
                Error::ScopeDenied("original executing Supervisor lifetime missing".into())
            })?
            .supervisor_reference();
        if self.mutating() && ctx.plan_read_only {
            return Err(Error::ScopeDenied("Plan mode is read-only".into()));
        }
        let principal = Principal::Supervisor {
            session_id: caller.into(),
        };
        let app = self.app.upgrade().ok_or_else(|| {
            Error::AuthorityUnavailable("Ticket application is no longer available".into())
        })?;
        let (service, authority) = app.authority(principal.clone()).await?;
        let binding = service.published_binding()?;
        if binding.scope_id != format!("supervisor/{}", reference.incarnation_id)
            || binding.supervisor_session_id != reference.session_id
        {
            return Err(Error::ScopeDenied(
                "executing Supervisor lifetime changed".into(),
            ));
        }
        match self.name {
            "work_overview" => {
                let request: OverviewRequest = decode(args)?;
                if let Some(world) = request.world {
                    if request.message_id.is_some() {
                        return Err(Error::InvalidTransition(
                            "choose a world view or a message_id".into(),
                        ));
                    }
                    return Ok(serde_json::to_value(bamboo_orchestration::world::read(
                        &service, &authority, &world,
                    )?)?);
                }
                let pending = app
                    .pending_message(request.message_id, ctx.plan_read_only)
                    .await?;
                let mut overview = serde_json::to_value(service.work_overview(&authority)?)?;
                overview["pending_message"] = pending;
                Ok(overview)
            }
            "work_search" => {
                let request: SearchRequest = decode(args)?;
                Ok(serde_json::to_value(service.work_search(
                    &authority,
                    &request.filter,
                    request.limit,
                    request.cursor.as_ref(),
                    request.fixed_commit.as_deref(),
                )?)?)
            }
            "work_inspect" => {
                let request: InspectRequest = decode(args)?;
                request.read(&app, &service, &authority).await
            }
            "work_changes" => {
                let request: ChangesRequest = decode(args)?;
                Ok(serde_json::to_value(service.work_changes(
                    &authority,
                    request.since_seq,
                    request.limit,
                    request.cursor.as_ref(),
                )?)?)
            }
            "work_review" => {
                let request: Review = decode(args)?;
                let original = ctx.executing_caller_for(caller).cloned().ok_or_else(|| {
                    Error::ScopeDenied("original Work Review caller missing".into())
                })?;
                app.review_work(
                    reference,
                    original,
                    &request.project_id,
                    &request.work_id,
                    &request.assignment_id,
                    request.operation_id,
                    request.mode,
                )
                .await
            }
            "work_update" | "work_dispatch" => {
                let mut args = args;
                // Runtime-only observation preference, outside the canonical mutation.
                if let Some(value) = args
                    .as_object_mut()
                    .and_then(|args| args.remove("follow_progress"))
                {
                    if !value.is_boolean() {
                        return Err(Error::InvalidTransition(
                            "follow_progress must be boolean".into(),
                        ));
                    }
                }
                if self.name == "work_update" && args.get("message_id").is_some() {
                    let request: SemanticMutation = decode(args)?;
                    return app
                        .resolve_message(&request.message_id, &request.proposal)
                        .await;
                }
                // Explicit null or malformed preflight must never fall through to a write.
                let preflight = if self.name == "work_dispatch" {
                    args.as_object_mut()
                        .and_then(|args| args.remove("preflight"))
                        .map(decode)
                        .transpose()?
                } else {
                    None
                };
                let request: Mutation = decode(args)?;
                if request.operations.iter().any(|op| {
                    matches!(op, Operation::Create { contract, .. }
                        | Operation::UpdateContract { contract, .. }
                        if !contract.user_acceptance_required)
                }) {
                    return Err(Error::ScopeDenied(
                        "model contracts must require explicit User acceptance".into(),
                    ));
                }
                if self.name == "work_update"
                    && request.operations.iter().any(|op| {
                        !matches!(
                            op,
                            Operation::Create { .. }
                                | Operation::Ready { .. }
                                | Operation::UpdateContract { .. }
                                | Operation::SetDependencies { .. }
                                | Operation::Ask { .. }
                                | Operation::Accept { .. }
                                | Operation::AcceptGoal { .. }
                                | Operation::Reject { .. }
                                | Operation::Reopen { .. }
                                | Operation::Archive { .. }
                        )
                    })
                {
                    return Err(Error::ScopeDenied("model update cannot publish Host ingress, Worker results or User decisions".into()));
                }
                let command = Command {
                    operation_id: request.operation_id,
                    binding,
                    expected_seq: request.expected_seq,
                    expected_epoch: request.expected_epoch,
                    operations: request.operations,
                    source: None,
                };
                if self.name == "work_dispatch" {
                    app.dispatch_from_supervisor(
                        principal,
                        &command,
                        ctx.executing_caller_for(caller),
                        preflight,
                    )
                    .await
                } else {
                    Ok(
                        json!({"status":"committed", "receipt":app.update(principal, &command).await?}),
                    )
                }
            }
            _ => Err(Error::InvalidTransition("unknown Ticket tool".into())),
        }
    }
}

fn decode<T: serde::de::DeserializeOwned>(value: Value) -> Result<T> {
    serde_json::from_value(value)
        .map_err(|e| Error::InvalidTransition(format!("invalid typed arguments: {e}")))
}

#[async_trait]
impl Tool for TicketTool {
    fn name(&self) -> &str {
        self.name
    }
    fn description(&self) -> &str {
        match self.name {
            "work_overview" => "Read the current Ticket snapshot, pending ingress count and any unresolved canonical Human input from the latest admitted chat turn. Use message_id to inspect an exact earlier Human input when asked to resume it. Use the fixed candidate Ticket and request versions for semantic updates. Replay a saved proposal verbatim when retrying it. Pending Human inputs do not block independent Supervisor mutations. Partial coverage cannot establish that a matching Ticket is absent. Alternatively use world to read global roots, an objective with descendants, or a focus Ticket and direct dependencies. Follow next_cursor and restart on resync_required. Preview text and check counts do not verify delivery or grant authority.",
            "work_search" => "Search authoritative Ticket summaries by lexical text/ID, kind, state, updated seq or archive status. Reuse the fixed commit/cursor across pages; report coverage/truncation.",
            "work_inspect" => "Inspect up to 32 scope IDs and selected sections within a byte budget. Use ticket_link.ticket_id in ids. The assignments section records the admitted Session and Run for each attempt. Only ticket.active_assignment identifies the current one. Before reviewing an exact handoff, pass its submission_id with one Ticket ID, depth 0, and empty sections. This reads the matching committed plan, artifact digests and exact terminal message reference. Add source_path for recorded Read digests and byte ranges for one Ticket file. A source digest identifies the full file even when a recorded page covers only part of it. Match each acceptance item to a performed check and evidence for this submission. For code changes, verify the cited commit, diff and check run where available. Report which checks were unavailable. A Task status is descriptive progress; judge the actual delivery against the Ticket contract.",
            "work_changes" => "Read stable published changes after since_seq. Retain the cursor high watermark; resync_required requires a fresh overview/snapshot.",
            "work_review" => "For a submission use mode auto to request a metered independent opinion only for gaps in recorded checks or progress. Inspect evidence.routing for the decision. Auto deduplicates per submission. Manual (default) reviews any current attempt using a stable operation UUID for retries. Work Review or Fast provides advice only. Verify the actual delivery before owner acceptance.",
            "work_update" => semantic_schema::work_update_guidance(),
            _ => "For a single Start first supply preflight to check execution, verification, workspace and budget without committing. On a fit repeat the same Start without preflight to dispatch. Start a Task Ticket with optional Read and create-only Write for explicit required_new_files in an independent Session with its explicit isolated worktree. The receipt records the dispatch. Use Ticket inspection and exact Session progress to verify its delivery before owner acceptance. Pause stays blocked after stop and ready resumes a stopped pause. Reopen/start requires confirmed stop and reconciled effects.",
        }
    }
    fn parameters_schema(&self) -> Value {
        schema::parameters(self.name)
    }
    fn classify(&self, _: &Value) -> ToolClass {
        if self.mutating() {
            ToolClass::MUTATING_SERIAL
        } else {
            ToolClass::READONLY_PARALLEL
        }
    }
    async fn invoke(
        &self,
        args: Value,
        ctx: ToolCtx,
    ) -> std::result::Result<ToolOutcome, ToolError> {
        let (success, value) = match self.call(args, &ctx).await {
            Ok(value) => (true, value),
            Err(error) => {
                let mut response =
                    json!({"error":error.to_string(), "status_code":error.status_code()});
                if let Error::InspectBudgetExceeded {
                    minimum_budget_bytes,
                    largest_section,
                } = error
                {
                    response["largest_section"] = json!(largest_section);
                    response["minimum_budget_bytes"] = json!(minimum_budget_bytes);
                    response["max_budget_bytes"] = json!(WORK_CONTEXT_BYTES_LIMIT);
                    response["hint"] = json!(if minimum_budget_bytes <= WORK_CONTEXT_BYTES_LIMIT {
                        "Retry the same selection with budget_bytes set to minimum_budget_bytes."
                    } else {
                        "This selection exceeds the maximum budget. Use one ID at depth 0 with sections=[] for the ticket, then request individual history sections or an exact handoff by submission_id."
                    });
                }
                (false, response)
            }
        };
        Ok(ToolOutcome::Completed(ToolResult::text(
            success,
            value.to_string(),
        )))
    }
}
