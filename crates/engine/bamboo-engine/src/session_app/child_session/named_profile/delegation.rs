//! Optional local handoff to one kind of inspection member. A role name,
//! a native tool declaration or a Worker replica hint cannot authorize it.
use super::super::{ChildSessionError, ChildSessionPort, CreateChildInput};
use super::{read_binding, BuiltinDelegate, NamedAgentProfileSource, ResolvedChildProfile};
use bamboo_domain::{ChildContextBinding, Session, SessionKind};
use serde_json::{json, Value};

fn denied() -> ChildSessionError {
    ChildSessionError::Execution(super::DELEGATION_UNAVAILABLE.into())
}

fn ordinary(session: &Session) -> bool {
    session.authority_identity.is_ordinary()
        && !session.is_project_manager_session()
        && session.supervisor_management.is_none()
        && !crate::ticket_runtime::is_managed_work_root(session)
        && ![
            bamboo_domain::CONNECT_SESSION_ORIGIN_KEY,
            bamboo_domain::TICKET_DISPATCH_KEY,
            crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY,
            bamboo_subagent::proto::WORKFLOW_USAGE_REQUESTED_KEY,
            super::NATIVE_LEAF_ROLE_HINT,
            "lifecycle",
        ]
        .iter()
        .any(|key| session.metadata.contains_key(*key))
}

fn writable(session: &Session) -> bool {
    session
        .agent_runtime_state
        .as_ref()
        .is_some_and(|runtime| !runtime.read_only && runtime.plan_mode.is_none())
        && !bamboo_domain::PermissionAuditSnapshot::from_metadata(&session.metadata)
            .is_some_and(|audit| audit.resolution.effective == bamboo_domain::PermissionMode::Plan)
}

/// A stored request is only a ceiling. Activation separately requires the local
/// service, its immutable task, current permissions and a canonical SubAgent.
pub(crate) fn target(session: &Session) -> Option<BuiltinDelegate> {
    let role = read_binding(session).ok()??.delegate_to_builtin?;
    (session.kind == SessionKind::Child
        && session.metadata.get("spawned_by")?.as_str() == "SubAgent"
        && session.metadata.get("external.agent_id")?.as_str()
            == crate::external_agents::config::LOCAL_ACTOR_AGENT_ID
        && ordinary(session)
        && writable(session)
        && ChildContextBinding::from_session(session).ok()?.is_some())
    .then_some(role)
}

/// Run after the canonical parent reload and destination lookup, before
/// adding the automatic task packet. Never fall back to an unbound Worker.
pub(in crate::session_app::child_session) async fn prepare(
    port: &dyn ChildSessionPort,
    input: &CreateChildInput,
    mut destination: Option<&mut ResolvedChildProfile>,
    shared_local: bool,
) -> Result<(), ChildSessionError> {
    let parent = &input.parent_session;
    let compact = shared_local
        && input.lifecycle.is_none()
        && input.resident_name.is_none()
        && input.context_fork.is_none()
        && !input
            .runtime_metadata
            .contains_key(bamboo_domain::CHILD_PACKET_INPUT_KEY);
    if let Some(profile) = destination.as_deref_mut() {
        if !compact
            || !ordinary(parent)
            || profile.identity.source == NamedAgentProfileSource::Builtin
        {
            profile.delegate_to_builtin = None;
        }
    }
    let Some(owner) = read_binding(parent)? else {
        return Ok(());
    };
    let Some(allowed) = owner.delegate_to_builtin else {
        return Ok(());
    };
    if !compact
        || target(parent) != Some(allowed)
        || input.subagent_type != allowed.name()
        || !destination.is_some_and(|profile| {
            profile.identity.source == NamedAgentProfileSource::Builtin
                && profile.identity.name == allowed.name()
        })
    {
        return Err(denied());
    }
    // A deleted, edited or shadowed coordinator can still read previous
    // results, but no longer launch fresh work using the frozen selection.
    let current = port
        .resolve_named_profile(parent, &owner.name)
        .await?
        .ok_or_else(denied)?;
    if current.delegate_to_builtin != Some(allowed)
        || current.identity.revision != owner.revision
        || serde_json::to_value(current.identity.source).map_err(|_| denied())? != owner.source
    {
        return Err(denied());
    }
    Ok(())
}

pub(crate) const CONTRACT: &str = "bamboo.subagent.builtin-inspection.v1";

pub(crate) fn parameters(role: BuiltinDelegate) -> Value {
    json!({
        "type":"object", "additionalProperties":false, "required":["intent"],
        "properties":{
            "intent":{"type":"string","enum":["chat","wait"]},
            "role":{"type":"string","enum":[role],"description":"Required for new chat only."},
            "message":{"type":"string","description":"Complete authorized inspection task for new chat only."},
            "target":{"type":"string","description":"Required for wait only. Copy the direct Child actor_id."}
        }
    })
}

pub(crate) fn accepts(role: BuiltinDelegate, args: &Value) -> bool {
    let Some(fields) = args.as_object() else {
        return false;
    };
    match args["intent"].as_str() {
        Some("chat") => {
            fields.len() == 3
                && args["role"] == role.name()
                && args["message"]
                    .as_str()
                    .is_some_and(|s| !s.trim().is_empty())
        }
        Some("wait") => {
            fields.len() == 2
                && args["target"]
                    .as_str()
                    .is_some_and(|id| bamboo_domain::SessionMessageId::parse(id).is_ok())
        }
        _ => false,
    }
}
