//! Request-local description of the current Session. These observations can
//! narrow guidance. They cannot authorize a call, a target or a new Session.
use bamboo_domain::{PermissionMode, Session, SessionKind};
use serde::Serialize;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionRole {
    Supervisor,
    ProjectManager,
    Root,
    Worker,
    TicketWorker,
    Child,
    RestrictedChild,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Availability {
    Callable,
    Discoverable,
    Unavailable,
    Blocked(Blocker),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Blocker {
    ReadOnly,
    DepthLimit,
    RoleLimit,
    ProjectBinding,
    HostScope,
    ProjectWorkspace,
    SuspensionDisabled,
    TicketDispatchDisabled,
}

/// Availability of the Project's own Manager actions. This is a read model,
/// never a grant or an instruction to create a workspace.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ManagerScope {
    BoardOnly,
    BoundWorkspaces,
    Workspace,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct HostObservations {
    pub manager_scope: Option<ManagerScope>,
    pub suspension_disabled: bool,
    pub ticket_dispatch_enabled: bool,
    pub project_worker: bool,
    pub has_creation_permit: bool,
    pub max_spawn_depth: Option<u32>,
}

#[derive(Debug)]
pub struct SessionCapabilities {
    pub role: SessionRole,
    pub permission: PermissionMode,
    pub depth: u32,
    pub max_depth: Option<u32>,
    host: HostObservations,
}

impl SessionCapabilities {
    pub fn observe(
        session: &Session,
        host: HostObservations,
        configured: PermissionMode,
        active_run: Option<&str>,
        ticket_execution: bool,
        native_leaf: bool,
    ) -> Self {
        let runtime = session.agent_runtime_state.as_ref();
        let requested = runtime
            .map(|s| s.effective_permission_mode())
            .unwrap_or_default();
        let read_only = runtime.is_some_and(|s| s.plan_mode.is_some() || s.read_only);
        let permission =
            bamboo_domain::resolve_permission_mode_with_read_only(requested, configured, read_only)
                .effective;
        let role = if session.supervisor_incarnation_id().is_some() {
            SessionRole::Supervisor
        } else if ticket_execution {
            SessionRole::TicketWorker
        } else if session.kind == SessionKind::Child {
            if native_leaf {
                SessionRole::RestrictedChild
            } else {
                SessionRole::Child
            }
        } else if session.is_project_manager_session() && host.manager_scope.is_some() {
            SessionRole::ProjectManager
        } else if host.project_worker || active_worker(session, active_run) {
            SessionRole::Worker
        } else {
            SessionRole::Root
        };
        Self {
            role,
            permission,
            depth: session.spawn_depth,
            max_depth: host.max_spawn_depth,
            host,
        }
    }

    /// Only an eligible route can be blocked. Never turn an omitted tool into
    /// a discoverable candidate or infer eligibility from a role name.
    pub fn delegation(&self, exposure: Availability) -> Availability {
        if matches!(
            exposure,
            Availability::Unavailable | Availability::Blocked(_)
        ) {
            return exposure;
        }
        if self.permission == PermissionMode::Plan {
            Availability::Blocked(Blocker::ReadOnly)
        } else if self.role == SessionRole::RestrictedChild {
            Availability::Blocked(Blocker::RoleLimit)
        } else {
            exposure
        }
    }

    pub fn create_root(&self, exposure: Availability) -> Availability {
        let route = self.delegation(exposure);
        if matches!(route, Availability::Callable | Availability::Discoverable)
            && self.role != SessionRole::Supervisor
            && !self.host.has_creation_permit
        {
            return Availability::Blocked(Blocker::HostScope);
        }
        route
    }

    pub fn manager_action(&self, exposure: Availability, action: &str) -> Availability {
        let route = self.delegation(exposure);
        if !matches!(route, Availability::Callable | Availability::Discoverable) {
            return route;
        }
        match action {
            "start" if !self.host.ticket_dispatch_enabled => {
                Availability::Blocked(Blocker::TicketDispatchDisabled)
            }
            "start" if self.host.manager_scope == Some(ManagerScope::BoardOnly) => {
                Availability::Blocked(Blocker::ProjectWorkspace)
            }
            "create_session" | "followup_sessions"
                if self.host.manager_scope != Some(ManagerScope::Workspace) =>
            {
                Availability::Blocked(Blocker::ProjectWorkspace)
            }
            _ => route,
        }
    }

    pub fn suspending_child_action(&self, exposure: Availability) -> Availability {
        let route = self.delegation(exposure);
        if matches!(route, Availability::Callable | Availability::Discoverable)
            && self.host.suspension_disabled
        {
            return Availability::Blocked(Blocker::SuspensionDisabled);
        }
        route
    }

    pub fn ask_parent(&self, session: &Session, exposure: Availability) -> Availability {
        let route = self.suspending_child_action(exposure);
        if matches!(route, Availability::Callable | Availability::Discoverable)
            && (session.pending_question.is_some()
                || session.parent_session_id.is_none()
                || matches!(
                    session.subagent_type().as_deref(),
                    Some("planner" | "guardian")
                ))
        {
            return Availability::Blocked(Blocker::RoleLimit);
        }
        route
    }

    /// A creation limit does not prohibit waiting on an existing direct Child.
    pub fn create_child(&self, exposure: Availability) -> Availability {
        let route = self.suspending_child_action(exposure);
        if matches!(route, Availability::Callable | Availability::Discoverable)
            && self.max_depth.is_some_and(|max| self.depth >= max)
        {
            return Availability::Blocked(Blocker::DepthLimit);
        }
        route
    }
}

// The Worker relationship is for this run only. A resume can carry the
// original managed input through an approval or background wait.
fn active_worker(session: &Session, run: Option<&str>) -> bool {
    let Some(history) = session
        .runtime_metadata
        .as_ref()
        .and_then(|m| m.supervised_root_outcomes.as_ref())
    else {
        return false;
    };
    history.root_session_id == session.id
        && history.root_created_at == session.created_at
        && history.facts.last().is_some_and(|fact| {
            Some(fact.run_id.as_str()) == run
                && fact.result.is_none()
                && (fact
                    .inputs
                    .iter()
                    .any(|input| input.supervisor_origin.is_some())
                    || history.material_inputs(fact).next().is_some())
        })
}
