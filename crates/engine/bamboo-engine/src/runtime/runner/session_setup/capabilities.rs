//! One read model for the request, downstream of role, Host, provider and
//! disabled-tool selection. No authority, inventories or cached grants here.
use super::tool_schemas::{offers_session_control_action, resolve_tool_schemas_for_round};
use crate::project_context::{ProjectContextResolver, SessionProjectIdentity};
use crate::runtime::config::AgentLoopConfig;
use crate::session_app::child_session::named_profile::{has_named_profile, NATIVE_LEAF_ROLE_HINT};
use bamboo_agent_core::tools::{ToolExecutor, ToolSchema};
use bamboo_agent_core::{
    ContextBlock, ContextBlockPriority, ContextBlockStability, ContextBlockType, Session,
};
use bamboo_domain::{
    CapabilityLoadingMode, EffectiveCallableSet, SessionCallerReference, SessionKind,
    DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
};
use bamboo_orchestration::session_capabilities::{
    Availability::{self, Blocked, Callable, Discoverable, Unavailable},
    Blocker, SessionCapabilities, SessionRole,
};
use serde_json::{json, Value};

/// Only an admitted peer assignment or a new Human instruction changes the
/// role. Child outcomes and internal messages can also render as User text.
#[derive(serde::Deserialize)]
struct AssignmentInput<'a> {
    id: &'a str,
    target_session_id: &'a str,
    source: bamboo_domain::SessionMessageSource,
    kind: bamboo_domain::SessionMessageKind,
    correlation_id: Option<&'a str>,
}

fn assignment_input(message: &bamboo_agent_core::Message) -> Option<AssignmentInput<'_>> {
    use bamboo_domain::{SessionMessageKind as Kind, SessionMessageSource as Source};
    use serde::Deserialize;

    let envelope = message.metadata.as_ref()?.get("session_message")?;
    let input = AssignmentInput::deserialize(envelope).ok()?;
    if input.id != message.id {
        return None;
    }
    match (&input.source, input.kind) {
        (Source::Session { .. }, Kind::PeerMessage) | (Source::User, Kind::UserInput) => {
            Some(input)
        }
        (Source::Runtime { subsystem }, Kind::RuntimeInstruction)
            if subsystem == "chat" && envelope["body"]["instruction"] == "root_chat_turn_v1" =>
        {
            Some(input)
        }
        _ => None,
    }
}

pub(crate) async fn project_assignment(
    worker: &Session,
    config: &AgentLoopConfig,
    admitted: &[bamboo_agent_core::Message],
) -> bool {
    use bamboo_orchestration::managed_session::project_worker;

    if worker.metadata.get("session.origin.v1").map(String::as_str)
        != Some(project_worker::WORKER_ORIGIN)
    {
        return false;
    }
    let Some(input) = admitted.iter().rev().find_map(assignment_input) else {
        return config.capability_observations.project_worker;
    };
    let (bamboo_domain::SessionMessageSource::Session { session_id: sender }, Some(operation)) =
        (input.source, input.correlation_id)
    else {
        return false;
    };
    if input.target_session_id != worker.id
        || !worker
            .session_inbox_admission()
            .is_some_and(|state| state.contains_str(input.id))
    {
        return false;
    }
    let (Some(storage), Some(resolver), SessionProjectIdentity::Assigned(project)) = (
        config.storage.as_ref(),
        config.project_context_resolver.as_ref(),
        ProjectContextResolver::session_project_identity(worker),
    ) else {
        return false;
    };
    let Ok(manager) = storage
        .load_same_project_root_peer(&SessionCallerReference::from(worker), &sender)
        .await
    else {
        return false;
    };
    let caller = SessionCallerReference::from(&manager);
    if project_worker::followup_reference(&caller, &project, worker).is_err()
        || resolver.manager_scope(&manager).await.is_none()
    {
        return false;
    }
    if worker
        .metadata
        .get(project_worker::FIRST_INPUT_KEY)
        .map(String::as_str)
        == Some(input.id)
    {
        return uuid::Uuid::parse_str(operation)
            .ok()
            .and_then(|op| bamboo_domain::host_root_first_input_identity(&caller, op, worker).ok())
            .is_some_and(|(expected, _)| expected.as_str() == input.id);
    }
    let expected = bamboo_domain::HostSessionPeerIdentity::for_running_peer(
        &caller,
        &worker.id,
        worker.created_at,
        operation,
    );
    expected.message_id.as_str() == input.id
}

pub(crate) async fn round_schemas(
    session: &mut Session,
    config: &mut AgentLoopConfig,
    tools: &dyn ToolExecutor,
) -> Vec<ToolSchema> {
    let host = &mut config.capability_observations;
    if let Some(router) = &config.session_model_router {
        host.max_spawn_depth = Some(
            router
                .config
                .read()
                .await
                .subagents()
                .effective_max_spawn_depth(),
        );
    }
    host.manager_scope = match &config.project_context_resolver {
        Some(resolver) if session.is_project_manager_session() => {
            resolver.manager_scope(session).await
        }
        _ => None,
    };
    let schemas = resolve_tool_schemas_for_round(config, tools, session);
    // Ask the actual installed port. A grant alone cannot tell us whether
    // the Host can deliver the first input. Keep this hint bounded and omit
    // all operation IDs, paths and target rights from the request.
    config.capability_observations.has_creation_permit = false;
    if session.supervisor_incarnation_id().is_none()
        && schemas.iter().any(|s| s.function.name == "spawn_session")
    {
        let bound = tools.for_session(session);
        if let Some(proof) = bound
            .as_deref()
            .unwrap_or(tools)
            .framework_session_tool_for_exact("spawn_session")
        {
            let caller = SessionCallerReference::from(&*session);
            config.capability_observations.has_creation_permit = tokio::time::timeout(
                std::time::Duration::from_millis(250),
                proof.root_creation_available(&caller),
            )
            .await
            .unwrap_or(false);
        }
    }
    schemas
}

struct RequestRoutes<'a> {
    session: &'a Session,
    eligible: &'a [ToolSchema],
    wire: &'a [ToolSchema],
    native: Option<EffectiveCallableSet>,
    fallback: bool,
    policy: SessionCapabilities,
}

impl<'a> RequestRoutes<'a> {
    fn new(
        session: &'a Session,
        config: &AgentLoopConfig,
        eligible: &'a [ToolSchema],
        wire: &'a [ToolSchema],
        mode: CapabilityLoadingMode,
    ) -> Self {
        // In native mode deferred definitions can be present on the wire
        // before a validated lookup. Fallback sends only callable definitions.
        let native = (mode == CapabilityLoadingMode::Progressive).then(|| {
            crate::runtime::runner::loop_execution::effective_callable_set_for_round(
                session, eligible, mode,
            )
        });
        let policy = SessionCapabilities::observe(
            session,
            bamboo_orchestration::session_capabilities::HostObservations {
                suspension_disabled: crate::runtime::loop_control::suspension::active(config)
                    || !bamboo_agent_core::tools::suspension_allowed(),
                ..config.capability_observations
            },
            config.permission_mode.unwrap_or_default(),
            config.guidance_active_run_id.as_deref(),
            config.ticket_worker_plan.is_some(),
            has_named_profile(session) || session.metadata.contains_key(NATIVE_LEAF_ROLE_HINT),
        );
        Self {
            session,
            eligible,
            wire,
            native,
            policy,
            fallback: super::super::round_lifecycle::uses_sticky_fallback(mode)
                && wire
                    .iter()
                    .any(|s| s.function.name == DISCOVERY_CONTROL_FALLBACK_TOOL_NAME),
        }
    }

    fn exposure(&self, name: &str, action: Option<&str>) -> Availability {
        let Some(schema) = self
            .eligible
            .iter()
            .find(|s| s.function.name == name && self.session.allows_model_tool_execution(name))
        else {
            return Unavailable;
        };
        if let Some(action) = action {
            let supported = if name == "session_control" {
                offers_session_control_action(schema, action)
            } else {
                schema
                    .function
                    .parameters
                    .pointer(if name == "SubAgent" {
                        "/properties/intent/enum"
                    } else {
                        "/properties/action/enum"
                    })
                    .and_then(Value::as_array)
                    .is_some_and(|actions| actions.iter().any(|a| a == action))
            };
            if !supported {
                return Unavailable;
            }
        }
        let on_wire = self.wire.iter().any(|s| s.function.name == name);
        match &self.native {
            Some(set) if on_wire && !set.contains_execution_name(name) => Discoverable,
            _ if on_wire => Callable,
            _ if self.fallback => Discoverable,
            _ => Unavailable,
        }
    }

    fn route(&self, name: &str, action: Option<&str>) -> Availability {
        let exposure = self.exposure(name, action);
        match (name, action) {
            ("project_manager_work", Some(action)) => self.policy.manager_action(exposure, action),
            ("SubAgent", Some("chat")) => self.policy.create_child(exposure),
            ("SubAgent", Some("wait" | "ask_parent")) => {
                self.policy.suspending_child_action(exposure)
            }
            _ => self.policy.delegation(exposure),
        }
    }

    fn project_guidance(&self) -> Option<ContextBlock> {
        let manager = "project_manager_work";
        if self.policy.role == SessionRole::ProjectManager {
            let supports = |action| self.route(manager, Some(action)) == Callable;
            let mut tips = String::new();
            if supports("create_session") {
                tips.push_str("Use project_manager_work with action=create_session and the first instruction to start an independent Worker in this Project without creating a Ticket. Report a creation blocker without dispatching a Ticket as a fallback. ");
            }
            if supports("list_sessions") && supports("followup_sessions") {
                tips.push_str("Use list_sessions and followup_sessions with each observed followup_ref. Bind live corrections to running_run_id. Check each receipt separately and continue independent work when one is blocked. ");
            }
            if supports("start") {
                tips.push_str("Use start only to dispatch a tracked Ticket (legacy Work ID).");
            }
            return (!tips.is_empty()).then(|| {
                ContextBlock::new(
                    ContextBlockType::ToolGuide,
                    ContextBlockPriority::High,
                    ContextBlockStability::RoundDynamic,
                    "Project Manager Sessions and Tickets",
                    tips,
                )
            });
        }
        if !matches!(self.policy.role, SessionRole::Root | SessionRole::Worker)
            || self.session.is_project_manager_session()
            || !matches!(
                ProjectContextResolver::session_project_identity(self.session),
                SessionProjectIdentity::Assigned(_)
            )
        {
            return None;
        }
        let hint = match self.route("SubAgent", Some("chat")) {
            Callable => "For work needing separate tracking, later follow-up, or handoff, call SubAgent with role=ticket-creator and wait for its Work receipt.",
            Discoverable if self.fallback => "For work needing separate tracking, later follow-up, or handoff, call discover_capabilities with query=SubAgent to load it, then use SubAgent with role=ticket-creator and wait for its Work receipt.",
            Discoverable => "For work needing separate tracking, later follow-up, or handoff, use tool discovery to load SubAgent, then call it with role=ticket-creator and wait for its Work receipt.",
            _ => return None,
        };
        Some(ContextBlock::new(
            ContextBlockType::ToolGuide,
            ContextBlockPriority::High,
            ContextBlockStability::RoundDynamic,
            "Project Work",
            hint,
        ))
    }

    fn observation(&self) -> Value {
        let policy = &self.policy;
        let role = policy.role;
        let mut facts = json!({
            "role":role,
            "permission":policy.permission.as_str(),
            "depth":policy.depth,
            "scope":match role {
                SessionRole::Supervisor => "current_user",
                SessionRole::ProjectManager => "this_project",
                SessionRole::TicketWorker => "ticket_assignment",
                SessionRole::Child | SessionRole::RestrictedChild => "parent_assignment",
                _ => match ProjectContextResolver::session_project_identity(self.session) {
                    SessionProjectIdentity::Assigned(_) => "project_session",
                    SessionProjectIdentity::Unassigned => "standalone",
                    SessionProjectIdentity::Invalid { .. } => "invalid_project",
                },
            }
        });
        if self.session.kind == SessionKind::Root {
            facts["thinking"] = json!(self.session.root_thinking_mode());
        }
        if let Some(limit) = policy.max_depth {
            facts["max_depth"] = json!(limit);
        }
        if role == SessionRole::RestrictedChild {
            facts["ceiling"] = json!("native_leaf");
            if let Some(label) = self
                .session
                .metadata
                .get(NATIVE_LEAF_ROLE_HINT)
                .filter(|label| {
                    !label.is_empty()
                        && label.len() <= 64
                        && label
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
                })
            {
                facts["profile"] = json!(label);
            }
        }
        let child = self.route("SubAgent", None);
        let create = self.route("SubAgent", Some("chat"));
        if role == SessionRole::Supervisor {
            facts["main_execution"] = json!({
                "spawn_session": self.route("spawn_session", None),
                "session_control.create": self.route("session_control", Some("create")),
                "session_control.followup": self.route("session_control", Some("followup")),
                "session_message.send": self.route("session_message", Some("send")),
                "work_dispatch": self.route("work_dispatch", None),
                "work_project_manager": self.route("work_project_manager", None),
            });
            facts["auxiliary"] = json!({"SubAgent": child});
        } else if self.session.is_project_manager_session() {
            if role != SessionRole::ProjectManager {
                facts["board"] = json!(Blocked(Blocker::ProjectBinding));
            } else {
                let tool = "project_manager_work";
                facts[tool] = json!(self.route(tool, None));
                if self.route(tool, None) == Callable {
                    for action in ["list", "start", "create_session", "followup_sessions"] {
                        facts["actions"][action] = json!(self.route(tool, Some(action)));
                    }
                }
            }
        } else {
            let spawn = policy.create_root(self.exposure("spawn_session", None));
            if spawn != Unavailable {
                facts["spawn_session"] = json!(spawn);
            }
            let send = self.route("session_message", Some("send"));
            if send != Unavailable {
                facts["session_message.send"] = json!(send);
            }
        }
        // Tool-level eligibility and permission to start another Child differ.
        if child != Unavailable {
            facts["SubAgent.create"] = json!(create);
            if child == Callable {
                facts["SubAgent.wait"] = json!(self.route("SubAgent", Some("wait")));
                let inspect = self.route("SubAgent", Some("inspect"));
                if inspect != Unavailable {
                    facts["SubAgent.inspect"] = json!(inspect);
                }
                if self.session.kind == SessionKind::Child {
                    facts["SubAgent.ask_parent"] =
                        json!(self.route("SubAgent", Some("ask_parent")));
                }
            } else if child != create {
                facts["SubAgent.existing"] = json!(child);
            }
        } else if role != SessionRole::Supervisor {
            facts["delegate_child"] = json!(Unavailable);
        }
        facts
    }
}

#[derive(Default)]
pub(crate) struct SessionGuidance {
    pub routes: Option<ContextBlock>,
    pub project: Option<ContextBlock>,
}

/// Current routes stay out of the durable ledger and all persisted grants.
/// Action details are disclosed through the provider's own tool definitions.
pub(crate) fn guidance(
    session: &Session,
    config: &AgentLoopConfig,
    eligible: &[ToolSchema],
    wire: &[ToolSchema],
    mode: CapabilityLoadingMode,
) -> SessionGuidance {
    let supervisor = session.supervisor_incarnation_id().is_some();
    if !supervisor
        && session.kind == SessionKind::Root
        && !session.is_project_manager_session()
        && config.ticket_worker_plan.is_none()
        && config.capability_observations.max_spawn_depth.is_none()
        && !eligible.iter().any(|s| {
            matches!(
                s.function.name.as_str(),
                "SubAgent" | "spawn_session" | "session_message"
            )
        })
    {
        // Minimal SDK embeddings without a delegation surface.
        return SessionGuidance::default();
    }
    let routes = RequestRoutes::new(session, config, eligible, wire, mode);
    let facts = routes.observation();
    let (title, mut content) = if supervisor {
        (
            "Supervisor Delegation Routes",
            format!("Current delegation route observation: {facts}"),
        )
    } else {
        (
            "Session Capabilities",
            format!("Current Session capabilities: {facts}"),
        )
    };
    if supervisor
        && ["projects", "inspect", "send"].into_iter().all(|action| {
            matches!(
                routes.route("work_project_manager", Some(action)),
                Callable | Discoverable
            )
        })
    {
        content.push_str(" For a Project's status or next steps, use work_project_manager to locate and inspect its board. Send Project planning and execution requests to its Project Manager. Use the direct Work and Session routes for standalone assignments or when the user explicitly asks you to own execution coordination.");
    }
    if !supervisor {
        if facts
            .as_object()
            .is_some_and(|map| map.values().any(|state| state == "discoverable"))
        {
            content.push_str(if routes.fallback {
                " Load a discoverable tool by exact name with discover_capabilities alone, then call it next round."
            } else {
                " Use native tool discovery by exact name before calling a discoverable tool."
            });
        }
        content.push_str(" The Host checks each target and action.");
    }
    SessionGuidance {
        project: routes.project_guidance(),
        routes: Some(ContextBlock::new(
            if supervisor {
                ContextBlockType::RootOrchestration
            } else {
                ContextBlockType::ToolGuide
            },
            ContextBlockPriority::High,
            ContextBlockStability::RoundDynamic,
            title,
            content,
        )),
    }
}

#[cfg(test)]
#[path = "capabilities_tests.rs"]
mod tests;
