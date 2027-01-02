//! Request-local description of the current Session. These observations can
//! narrow guidance. They cannot authorize a call, a target or a new Session.
use bamboo_domain::{PermissionMode, Session, SessionKind};
use serde::Serialize;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionRole {
    Supervisor,

    Root,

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
    ParentQuestionLimit,
    ProjectBinding,
    HostScope,
    ProjectWorkspace,
    SuspensionDisabled,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct HostObservations {
    pub suspension_disabled: bool,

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

/// The canonical Child checkpoint admits only an exact replay once either
/// record exists. Reuse does not clear those records. Their presence alone
/// can block a new ask, never prove an answer or authorize a replay.
pub fn has_parent_question_record(session: &Session) -> bool {
    session
        .metadata
        .contains_key(bamboo_domain::PARENT_QUESTION_REQUEST_KEY)
        || session
            .metadata
            .contains_key(bamboo_domain::PARENT_QUESTION_RESOLUTION_KEY)
}

impl SessionCapabilities {
    pub fn observe(
        session: &Session,
        host: HostObservations,
        configured: PermissionMode,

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
        } else if session.kind == SessionKind::Child {
            if native_leaf {
                SessionRole::RestrictedChild
            } else {
                SessionRole::Child
            }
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
    pub fn writable(&self, exposure: Availability) -> Availability {
        if matches!(
            exposure,
            Availability::Unavailable | Availability::Blocked(_)
        ) {
            return exposure;
        }
        if self.permission == PermissionMode::Plan {
            Availability::Blocked(Blocker::ReadOnly)
        } else {
            exposure
        }
    }

    /// A native leaf may exchange messages without creating or controlling workers.
    pub fn delegation(&self, exposure: Availability) -> Availability {
        match self.writable(exposure) {
            Availability::Callable | Availability::Discoverable
                if self.role == SessionRole::RestrictedChild =>
            {
                Availability::Blocked(Blocker::RoleLimit)
            }
            route => route,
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

    /// Call only after the facade has exposed wait on this turn. The Host
    /// still checks ownership of every individual target.
    pub fn wait_targets(&self) -> &'static [&'static str] {
        use SessionRole::*;
        if self.suspending_child_action(Availability::Callable) != Availability::Callable {
            return &[];
        }
        match self.role {
            Supervisor => &[
                "direct_child",
                "own_task",
                "approval_resolved",
                "question_answered",
            ],
            Root => &["direct_child", "own_task", "workspace_delivery"],
            Child => &["direct_child"],
            RestrictedChild => &[],
        }
    }

    pub fn suspending_child_action(&self, exposure: Availability) -> Availability {
        self.suspension_gate(self.delegation(exposure))
    }

    /// Only the scoped inspection port can supply these two routes to a
    /// RestrictedChild. Other delegation and control surfaces remain blocked.
    pub fn bounded_delegation(&self, exposure: Availability, create: bool) -> Availability {
        if self.role != SessionRole::RestrictedChild {
            return Availability::Unavailable;
        }
        let route = self.suspension_gate(self.writable(exposure));
        if create {
            self.depth_gate(route)
        } else {
            route
        }
    }

    fn suspension_gate(&self, route: Availability) -> Availability {
        if matches!(route, Availability::Callable | Availability::Discoverable)
            && self.host.suspension_disabled
        {
            return Availability::Blocked(Blocker::SuspensionDisabled);
        }
        route
    }

    pub fn ask_parent(&self, session: &Session, exposure: Availability) -> Availability {
        let route = self.suspending_child_action(exposure);
        if !matches!(route, Availability::Callable | Availability::Discoverable) {
            return route;
        }
        if session.pending_question.is_some()
            || session.parent_session_id.is_none()
            || matches!(
                session.subagent_type().as_deref(),
                Some("planner" | "guardian")
            )
        {
            return Availability::Blocked(Blocker::RoleLimit);
        }
        if has_parent_question_record(session) {
            return Availability::Blocked(Blocker::ParentQuestionLimit);
        }
        route
    }

    /// A creation limit does not prohibit waiting on an existing direct Child.
    pub fn create_child(&self, exposure: Availability) -> Availability {
        self.depth_gate(self.suspending_child_action(exposure))
    }

    fn depth_gate(&self, route: Availability) -> Availability {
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

#[cfg(test)]
mod role_tests {
    use super::*;

    #[test]
    fn bounded_delegation_preserves_the_role_and_separates_wait_from_depth() {
        use Availability::*;
        let root = Session::new("root", "model");
        let child = Session::new_child_of("member", &root, "model", "member");
        let observe = |max_spawn_depth, suspension_disabled, permission| {
            SessionCapabilities::observe(
                &child,
                HostObservations {
                    max_spawn_depth,
                    suspension_disabled,
                    ..Default::default()
                },
                permission,
                true,
            )
        };
        let policy = observe(None, false, PermissionMode::default());
        for route in [Callable, Discoverable] {
            assert_eq!(policy.bounded_delegation(route, true), route);
            assert_eq!(policy.create_child(route), Blocked(Blocker::RoleLimit));
            assert_eq!(policy.delegation(route), Blocked(Blocker::RoleLimit));
            assert_eq!(
                policy.ask_parent(&child, route),
                Blocked(Blocker::RoleLimit)
            );
        }
        assert_eq!(policy.bounded_delegation(Unavailable, true), Unavailable);
        let limit = Some(child.spawn_depth);
        let at_limit = observe(limit, false, PermissionMode::default());
        let no_wait = observe(limit, true, PermissionMode::default());
        let plan = observe(limit, true, PermissionMode::Plan);
        for route in [Callable, Discoverable] {
            assert_eq!(
                at_limit.bounded_delegation(route, true),
                Blocked(Blocker::DepthLimit)
            );
            assert_eq!(at_limit.bounded_delegation(route, false), route);
            assert_eq!(
                no_wait.bounded_delegation(route, false),
                Blocked(Blocker::SuspensionDisabled)
            );
            assert_eq!(
                plan.bounded_delegation(route, true),
                Blocked(Blocker::ReadOnly)
            );
            assert_eq!(
                plan.bounded_delegation(route, false),
                Blocked(Blocker::ReadOnly)
            );
        }
    }

    #[test]
    fn parent_question_slot_survives_reuse_without_blocking_other_routes() {
        use Availability::*;
        let root = Session::new("root", "model");
        let mut child = Session::new_child_of("member", &root, "model", "review");
        let other = Session::new_child_of("other", &root, "model", "review");
        let policy =
            SessionCapabilities::observe(&child, Default::default(), Default::default(), false);
        assert_eq!(policy.ask_parent(&child, Callable), Callable);
        for key in [
            bamboo_domain::PARENT_QUESTION_REQUEST_KEY,
            bamboo_domain::PARENT_QUESTION_RESOLUTION_KEY,
        ] {
            // Neither a torn record nor a new launch frees a durable slot.
            child.metadata.insert(key.into(), "invalid".into());
            child.advance_child_launch_generation().unwrap();
            for route in [Callable, Discoverable] {
                assert_eq!(
                    policy.ask_parent(&child, route),
                    Blocked(Blocker::ParentQuestionLimit)
                );
                assert_eq!(policy.ask_parent(&other, route), route);
                assert_eq!(policy.suspending_child_action(route), route);
            }
            assert_eq!(policy.ask_parent(&child, Unavailable), Unavailable);
            let blocked = Blocked(Blocker::ReadOnly);
            assert_eq!(policy.ask_parent(&child, blocked), blocked);
            child.metadata.remove(key);
        }
    }
}
