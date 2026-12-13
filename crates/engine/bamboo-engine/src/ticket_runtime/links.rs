//! Join a Host-authorized Session to one admitted Ticket attempt. Never
//! infer a Ticket from a title, Project alone, latest Run, or Session ID.
use super::{read_dispatch, ticket_child_id, TICKET_DISPATCH_KEY};
use bamboo_domain::{Session, SessionKind, SupervisorReference};
use bamboo_tickets::{Snapshot, TicketService};
use std::sync::{Arc, OnceLock, Weak};

pub use bamboo_orchestration::ticket_links::{ExecutionKind, TicketLink};

/// The service can be initialized after the default tool surface is built.
pub type TicketSource = Weak<OnceLock<Arc<TicketService>>>;

/// Called only by the authenticated Supervisor inspector on the protected
/// Session it just read. Do not load a Ticket snapshot for ordinary history.
pub fn supervisor_link(
    source: &TicketSource,
    caller: &SupervisorReference,
    session: &Session,
) -> Option<TicketLink> {
    if !session.metadata.contains_key(TICKET_DISPATCH_KEY) {
        return None;
    }
    let (_, snapshot) = source.upgrade()?.get()?.published().ok()?;
    if snapshot.binding.supervisor_session_id != caller.session_id
        || snapshot.binding.scope_id != format!("supervisor/{}", caller.incarnation_id)
        || snapshot.binding.binding_revision == 0
    {
        return None;
    }
    session_link(&snapshot, session)
}

/// Resolve both navigation directions through the same dispatch and lifetime
/// proof. Project callers additionally restrict the Ticket and Root to their
/// own active Project. An unadmitted Root has no verified Run to disclose.
pub fn session_link(snapshot: &Snapshot, session: &Session) -> Option<TicketLink> {
    let dispatch = read_dispatch(session).ok()??;
    let assignment = snapshot.assignments.get(&dispatch.assignment_id)?;
    let intent = snapshot.intents.get(&dispatch.dispatch_key)?;
    if dispatch.binding != snapshot.binding
        || dispatch.assignment_id != assignment.id
        || dispatch.dispatch_key != intent.dispatch_key
        || dispatch.spec_hash != intent.spec_hash
    {
        return None;
    }
    if intent.immutable_spec.managed_root.is_some() {
        if dispatch.receipt.is_some() || dispatch.receipt_created_at.is_some() {
            return None;
        }
    } else if session.kind != SessionKind::Child
        || session.id != ticket_child_id(&dispatch.dispatch_key)
        || session.parent_session_id.as_ref() != Some(&snapshot.binding.supervisor_session_id)
        || session.root_session_id != snapshot.binding.supervisor_session_id
        || session
            .metadata
            .get(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)
            != Some(&assignment.id)
        || dispatch.receipt != assignment.runtime
        || dispatch.receipt_created_at != Some(session.created_at)
    {
        return None;
    }
    bamboo_orchestration::ticket_links::admitted_link(snapshot, assignment, intent, session)
}
