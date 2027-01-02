//! Host-selected profile application on the existing strict local Child route.
//! The persisted selection is an audit/replay binding, not a new storage grant.
use bamboo_domain::{
    session::tool_authority::TICKET_CREATOR_ROLE, ProviderModelRef, Role, Session,
};
use bamboo_skills::named_agents::{
    BuiltinDelegate, NamedAgentDefinition, NamedAgentProfileIdentity, NamedAgentProfileSource,
};
use serde::{Deserialize, Serialize};

use super::ChildSessionError;

pub(crate) mod delegation;

/// Fixed refusal for an unavailable inspection grant. Never append catalog,
/// workspace or capability details to this model-facing identifier.
pub const DELEGATION_UNAVAILABLE: &str = "named_delegation_unavailable";

pub const NAMED_PROFILE_BINDING_KEY: &str = "child.named_profile.v1";
/// Display-only label on the Worker replica with a Host-installed native tool
/// ceiling. Distinct from the durable binding and never a role selector.
pub const NATIVE_LEAF_ROLE_HINT: &str = "runtime.native_leaf_role";
/// Host creator signal derived from the existing explicit create.model input.
pub const PROFILE_EXPLICIT_MODEL_KEY: &str = "child.named_profile.explicit_model.v1";
const NATIVE_NAMES: [&str; 9] = [
    "Bash",
    "exec_command",
    "write_stdin",
    "bash",
    "Edit",
    "Glob",
    "Read",
    "ViewImage",
    "Write",
];
const INSPECTION_TOOLS: [&str; 3] = ["Read", "Glob", "ViewImage"];

/// Apply only while resolving source declarations; frozen grants stay exact.
fn declares_tool(declarations: &[String], tool: &str) -> bool {
    declarations.iter().any(|name| match name.as_str() {
        "Bash" => matches!(tool, "Bash" | "exec_command" | "write_stdin"),
        name => name == tool,
    })
}

/// Only the host catalog producer constructs this value. No request decoder,
/// serialization or Debug output exposes its private instruction body.
#[derive(Clone, PartialEq, Eq)]
pub struct ResolvedChildProfile {
    identity: NamedAgentProfileIdentity,
    prompt: String,
    model: Option<ProviderModelRef>,
    tools: Vec<String>,
    delegate_to_builtin: Option<BuiltinDelegate>,
    inspection_role: bool,
    parent_id: String,
    parent_created_at: chrono::DateTime<chrono::Utc>,
    parent_project: crate::project_context::SessionProjectIdentity,
}

impl std::fmt::Debug for ResolvedChildProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedChildProfile")
            .field("identity", &self.identity)
            .finish_non_exhaustive()
    }
}

fn rejected() -> ChildSessionError {
    ChildSessionError::Execution("named_profile_invalid_or_unsupported".into())
}

fn hash(text: &str) -> String {
    bamboo_domain::sha256_hex(text.as_bytes())
}

/// Host-only creation from the exact preflight snapshot. No model tool can supply it.
pub async fn create_profile_child(
    port: &dyn super::ChildSessionPort,
    input: super::CreateChildInput,
    profile: ResolvedChildProfile,
) -> Result<super::CreateChildResult, super::ChildSessionError> {
    super::actions::create_profile_child_action(port, input, profile).await
}

/// Existing committed Child seal; rejects changed input/output and pending delivery.
/// A Host activation is distinct from the local SDK runtime's run identifier.
pub fn committed_child_activation(child: &Session) -> Option<String> {
    crate::execution::ChildCompletionSource::from_committed_session(child)
        .map(|source| source.activation_run_id)
        .filter(|id| !id.is_empty())
}

impl ResolvedChildProfile {
    pub fn from_catalog(
        identity: NamedAgentProfileIdentity,
        definition: &NamedAgentDefinition,
        parent: &Session,
        default_provider: &str,
    ) -> Result<Self, ChildSessionError> {
        if definition.name() != identity.name
            || definition.revision() != identity.revision
            || definition
                .tool_allow()
                .iter()
                .chain(definition.tool_deny())
                .any(|name| !NATIVE_NAMES.contains(&name.as_str()))
        {
            return Err(rejected());
        }
        let model = definition
            .model_hint()
            .map(|hint| {
                let (provider, model) = hint.split_once(':').unwrap_or_else(|| {
                    (
                        parent
                            .model_ref
                            .as_ref()
                            .map(|model| model.provider.as_str())
                            .or_else(|| parent.raw_metadata("provider_name"))
                            .unwrap_or(default_provider),
                        hint,
                    )
                });
                if provider.trim().is_empty() || model.trim().is_empty() {
                    return Err(rejected());
                }
                Ok(ProviderModelRef {
                    provider: provider.to_owned(),
                    model: model.to_owned(),
                    reasoning_effort: None,
                })
            })
            .transpose()?;
        let inspection_role = matches!(
            identity.name.as_str(),
            "explorer" | "reviewer" | "independent-reviewer"
        );
        if identity.name == TICKET_CREATOR_ROLE
            && (identity.source != NamedAgentProfileSource::Builtin
                || parent.project_id_meta().is_none())
        {
            return Err(rejected());
        }
        let allowed = definition.tool_allow();
        let denied = definition.tool_deny();
        let foreground_denied = denied.iter().any(|name| name == "bash");
        let tools = NATIVE_NAMES
            .iter()
            .copied()
            .filter(|&name| {
                let shell = matches!(name, "exec_command" | "write_stdin");
                // An empty allow list keeps the existing role defaults.
                // ViewImage is selected by an explicit profile declaration.
                let default_grant = allowed.is_empty() && name != "ViewImage";
                (shell || default_grant || declares_tool(allowed, name))
                    && !matches!(name, "Bash" | "bash")
                    && !declares_tool(denied, name)
                    && !(foreground_denied && shell)
                    && (!inspection_role || shell || INSPECTION_TOOLS.contains(&name))
            })
            .map(str::to_owned)
            .collect();
        Ok(Self {
            identity,
            prompt: definition.system_prompt().to_owned(),
            model,
            tools,
            delegate_to_builtin: definition.delegate_to_builtin(),
            inspection_role,
            parent_id: parent.id.clone(),
            parent_created_at: parent.created_at,
            parent_project:
                crate::project_context::ProjectContextResolver::session_project_identity(parent),
        })
    }

    pub(super) fn model(&self) -> Option<&ProviderModelRef> {
        self.model.as_ref()
    }

    pub(super) fn ticket_creator(&self) -> bool {
        self.identity.name == TICKET_CREATOR_ROLE
    }

    /// Upper bound for route selection. Binding and invocation may narrow it.
    pub fn supports_tool(&self, name: &str) -> bool {
        self.tools.iter().any(|tool| tool == name)
    }

    /// Whether this role can be selected for an explicitly read-only Workflow.
    pub fn is_inspection_role(&self) -> bool {
        self.inspection_role
    }

    /// Inspection profiles with reader-only grants use read-only execution.
    pub fn read_only(&self) -> bool {
        self.ticket_creator()
            || self.inspection_role
                && self
                    .tools
                    .iter()
                    .all(|tool| INSPECTION_TOOLS.contains(&tool.as_str()))
    }

    pub(super) fn append_prompt(&self, base: &str) -> String {
        format!(
            "{base}\n\n## Selected child role: {}\n{}",
            self.identity.name, self.prompt
        )
    }

    pub(super) fn builtin_chat_member(&self) -> bool {
        self.identity.source == NamedAgentProfileSource::Builtin
            && matches!(
                self.identity.name.as_str(),
                "implementer" | "explorer" | "reviewer" | "independent-reviewer"
            )
    }

    pub(super) fn bind(
        self,
        child: &mut Session,
        parent: &Session,
    ) -> Result<(), ChildSessionError> {
        if parent.id != self.parent_id
            || parent.created_at != self.parent_created_at
            || crate::project_context::ProjectContextResolver::session_project_identity(parent)
                != self.parent_project
        {
            return Err(rejected());
        }
        let base = child
            .metadata
            .get("base_system_prompt")
            .ok_or_else(rejected)?;
        let mut tools = self.tools;
        if let Some(binding) = read_binding(parent)? {
            tools.retain(|tool| binding.tools.contains(tool));
            if binding.delegate_to_builtin.is_some() {
                // Native inspection only. Preserve the independent peer port.
                tools.retain(|tool| INSPECTION_TOOLS.contains(&tool.as_str()));
            }
        }
        let delegate_to_builtin = self.delegate_to_builtin.filter(|_| {
            child
                .agent_runtime_state
                .as_ref()
                .is_some_and(|r| !r.read_only)
        });
        let binding = Binding {
            version: if delegate_to_builtin.is_some() { 2 } else { 1 },
            delegate_to_builtin,
            name: self.identity.name,
            source: serde_json::to_value(self.identity.source).map_err(|_| rejected())?,
            project_id: self.identity.project_id.map(|id| id.to_string()),
            scope_project_id: crate::project_context::ProjectContextResolver::checked_project_id(
                child,
                |_, _| rejected(),
            )?
            .map(|id| id.to_string()),
            revision: self.identity.revision,
            child_id: child.id.clone(),
            child_created_at: child.created_at,
            parent_id: parent.id.clone(),
            root_id: child.root_session_id.clone(),
            model: child.model.clone(),
            model_ref: child.model_ref.clone(),
            read_only: child.runtime_read_only(),
            prompt_sha256: hash(base),
            tools,
        };
        child.set_raw_metadata(
            NAMED_PROFILE_BINDING_KEY,
            serde_json::to_string(&binding).map_err(|_| rejected())?,
        );
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delegate_to_builtin: Option<BuiltinDelegate>,
    name: String,
    source: serde_json::Value,
    project_id: Option<String>,
    scope_project_id: Option<String>,
    revision: String,
    child_id: String,
    child_created_at: chrono::DateTime<chrono::Utc>,
    parent_id: String,
    root_id: String,
    model: String,
    model_ref: Option<ProviderModelRef>,
    read_only: bool,
    prompt_sha256: String,
    tools: Vec<String>,
}

fn read_binding(session: &Session) -> Result<Option<Binding>, ChildSessionError> {
    let Some(raw) = session.metadata.get(NAMED_PROFILE_BINDING_KEY) else {
        return Ok(None);
    };
    if raw.len() > 4096 {
        return Err(rejected());
    }
    let binding: Binding = serde_json::from_str(raw).map_err(|_| rejected())?;
    let project = crate::project_context::ProjectContextResolver::session_project_identity(session);
    let project = match project {
        crate::project_context::SessionProjectIdentity::Assigned(id) => Some(id.to_string()),
        crate::project_context::SessionProjectIdentity::Unassigned => None,
        crate::project_context::SessionProjectIdentity::Invalid { .. } => return Err(rejected()),
    };
    let source_valid =
        binding.source == "builtin" || binding.source == "global" || binding.source == "project";
    if !matches!(
        (binding.version, binding.delegate_to_builtin),
        (1, None) | (2, Some(_))
    ) || (binding.delegate_to_builtin.is_some()
        && (binding.source == "builtin"
            || binding.read_only
            || session.subagent_type().as_deref() != Some(binding.name.as_str())))
        || !source_valid
        || binding.child_id != session.id
        || binding.child_created_at != session.created_at
        || session.parent_session_id.as_deref() != Some(binding.parent_id.as_str())
        || binding.root_id != session.root_session_id
        || binding.model != session.model
        || binding.model_ref != session.model_ref
        || binding.scope_project_id != project
        || (binding.source == "project" && binding.project_id != project)
        || (binding.source != "project" && binding.project_id.is_some())
        || binding.name.is_empty()
        || binding.name.len() > 64
        || binding.revision.len() != 64
        || !binding.revision.bytes().all(|b| b.is_ascii_hexdigit())
        || binding.tools.len() > NATIVE_NAMES.len()
        || binding
            .tools
            .iter()
            .any(|t| !NATIVE_NAMES.contains(&t.as_str()))
        || binding
            .tools
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != binding.tools.len()
        || binding.read_only != session.runtime_read_only()
        || session
            .metadata
            .get("base_system_prompt")
            .is_none_or(|base| hash(base) != binding.prompt_sha256)
        || session
            .messages
            .iter()
            .find(|m| m.role == Role::System)
            .is_none_or(|message| {
                !message
                    .content
                    .contains(session.metadata.get("base_system_prompt").unwrap())
            })
    {
        return Err(rejected());
    }
    Ok(Some(binding))
}

/// Validate the frozen producer observation without reopening the catalog.
pub fn validate_named_profile(session: &Session) -> Result<(), ChildSessionError> {
    read_binding(session).map(|_| ())
}

pub fn named_profile_tool_names(
    session: &Session,
) -> Result<Option<Vec<String>>, ChildSessionError> {
    read_binding(session).map(|binding| binding.map(|binding| binding.tools))
}

pub fn has_named_profile(session: &Session) -> bool {
    session.metadata.contains_key(NAMED_PROFILE_BINDING_KEY)
}

/// Host-generated packet for ordinary named assignments. Ticket creators
/// and callers with explicit context use their own packets.
pub(super) fn default_context() -> bamboo_domain::ChildContextPacket {
    chat_context_v3()
}

// Frozen for v3 presentation and replay. Extend the default above, leaving
// this packet unchanged so new fields require a complete assignment frame.
pub(super) fn chat_context_v3() -> bamboo_domain::ChildContextPacket {
    bamboo_domain::ChildContextPacket {
                version: 1,
                objective: "Complete the task described in task_brief.".into(),
                constraints: Vec::new(),
                acceptance: vec!["Complete the assigned task; report concrete evidence, verification and remaining blockers.".into()],
                non_goals: Vec::new(),
                necessary_user_instructions: Vec::new(),
                recorded_decisions: Vec::new(),
                source_user_message_ids: Vec::new(),
                background_message_ids: Vec::new(),
            }
}

/// Match the entire installed packet, including the initial task (also on
/// follow-up), parent lifetime and child budget. A required packet with
/// extra constraints or background needs a model turn before any Read.
pub(super) fn default_read_context(parent: &Session, child: &Session) -> Option<String> {
    let binding = read_binding(child).ok()??;
    let role = child.subagent_type()?;
    if binding.source != "builtin"
        || binding.name != role
        || !matches!(
            role.as_str(),
            "implementer" | "explorer" | "reviewer" | "independent-reviewer"
        )
        || !binding.tools.iter().any(|tool| tool == "Read")
    {
        return None;
    }
    let packet = bamboo_domain::ChildContextBinding::from_session(child).ok()??;
    let context = default_context();
    let resolved = context
        .resolve(parent, child.metadata.get("assignment_prompt")?)
        .ok()?;
    let assignment =
        super::opening::reconstruct_assignment(child, &resolved.required_brief, Some(&context))?;
    let mut expected =
        bamboo_domain::ChildContextBinding::new(parent, &child.id, assignment, resolved).ok()?;
    expected.bind_host_budget(child).ok()?;
    (expected.assignment_sha256 == packet.assignment_sha256)
        .then_some(expected.payload.required_assignment)
}

/// A reviewer tag in a chat message does not confer this role. Require the
/// matching frozen inspection profile and its actual, inherited Read grant.
pub(super) fn bound_read_reviewer(session: &Session) -> bool {
    let Some(role) = session.subagent_type() else {
        return false;
    };
    matches!(role.as_str(), "reviewer" | "independent-reviewer")
        && read_binding(session).is_ok_and(|binding| {
            binding.is_some_and(|b| b.name == role && b.tools.iter().any(|t| t == "Read"))
        })
}

/// A free-form role on an ordinary compact chat is a label. It must not
/// disable host report checks, confer a profile, or replace a named profile.
/// The caller still verifies the live parent, Read-only contract, launch
/// receipt and assignment. Keep private and special-purpose roles out.
pub(super) fn supports_member_report(parent: &Session, child: &Session) -> bool {
    let Some(role) = child.subagent_type() else {
        return false;
    };
    match role.as_str() {
        "worker" | "explorer" => read_binding(child).is_ok_and(|binding| {
            binding.is_none_or(|b| b.name == role && b.tools.iter().any(|t| t == "Read"))
        }),
        "reviewer" | "independent-reviewer" => {
            bound_read_reviewer(child) && super::delivery::requires_full_read(parent)
        }
        ""
        | "guardian"
        | "planner"
        | TICKET_CREATOR_ROLE
        | crate::execution::child_completion::LOCAL_CHAT_DELEGATION_ROLE => false,
        _ => {
            if child.raw_metadata("spawned_by") != Some("SubAgent")
                || role.len() > 128
                || role.trim() != role
                || !super::delivery::dispatch_only(parent)
            {
                return false;
            }
            match read_binding(child) {
                Ok(None) => role != "implementer",
                Ok(Some(b)) => {
                    b.name == role
                        && b.tools.iter().any(|t| t == "Read")
                        && ((role == "implementer" && b.source == "builtin")
                            || b.tools
                                .iter()
                                .all(|t| INSPECTION_TOOLS.contains(&t.as_str())))
                }
                Err(_) => false,
            }
        }
    }
}

pub(crate) fn is_ticket_creator(session: &Session) -> bool {
    read_binding(session).is_ok_and(|binding| {
        binding.is_some_and(|binding| {
            binding.name == TICKET_CREATOR_ROLE
                && binding.source == "builtin"
                && binding.read_only
                && binding.tools.is_empty()
                && binding.scope_project_id.is_some()
        })
    })
}

#[cfg(test)]
pub(crate) use tests::{builtin_profile, test_coordinator, test_explorer};

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::Message;
    use bamboo_skills::named_agents::{
        NamedAgentLimits, NamedAgentProfileStatus, ScopedNamedAgentCatalog,
    };

    fn definition(name: &str, tools: &str) -> String {
        format!("---\nschema_version: 1\nname: {name}\ndescription: Safe role metadata\nmodel_hint: openai:role-model\n{tools}\n---\nPRIVATE_ROLE_BODY\n")
    }

    fn selected(home: &std::path::Path, name: &str, parent: &Session) -> ResolvedChildProfile {
        let catalog =
            ScopedNamedAgentCatalog::discover(home, None, NamedAgentLimits::default()).unwrap();
        let identity = catalog
            .metadata()
            .entries
            .iter()
            .find(|row| {
                row.status == NamedAgentProfileStatus::Selectable
                    && row.identity.as_ref().is_some_and(|i| i.name == name)
            })
            .unwrap()
            .identity
            .clone()
            .unwrap();
        ResolvedChildProfile::from_catalog(
            identity.clone(),
            catalog.get(&identity).unwrap(),
            parent,
            "openai",
        )
        .unwrap()
    }

    fn bound(profile: ResolvedChildProfile, parent: &Session) -> Session {
        let mut child = Session::new_child_of("profile-child", parent, "role-model", "role");
        if let Some(project) = parent.project_id_meta() {
            child.set_project_id_meta(project);
        }
        child.model_ref = profile.model.clone();
        child
            .agent_runtime_state
            .get_or_insert_with(Default::default)
            .read_only = profile.read_only();
        let prompt = profile.append_prompt("GLOBAL_CUSTOM_BASE");
        child
            .metadata
            .insert("base_system_prompt".into(), prompt.clone());
        child.add_message(Message::system(prompt));
        profile.bind(&mut child, parent).unwrap();
        child
    }

    pub(crate) fn builtin_profile(parent: &Session, name: &str) -> ResolvedChildProfile {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        let catalog = ScopedNamedAgentCatalog::discover_with_builtins(
            &home,
            None,
            NamedAgentLimits::default(),
        )
        .unwrap();
        let id = catalog
            .metadata()
            .entries
            .iter()
            .find_map(|row| row.identity.as_ref().filter(|id| id.name == name))
            .unwrap()
            .clone();
        ResolvedChildProfile::from_catalog(id.clone(), catalog.get(&id).unwrap(), parent, "openai")
            .unwrap()
    }

    fn builtin(parent: &Session, name: &str, task: &str) -> Session {
        let profile = builtin_profile(parent, name);
        let mut child = bound(profile, parent);
        child.set_subagent_type(name);
        child
            .metadata
            .insert("assignment_prompt".into(), task.into());
        child
            .metadata
            .insert("responsibility".into(), "check".into());
        child
    }

    fn install_context(
        parent: &Session,
        mut child: Session,
        context: bamboo_domain::ChildContextPacket,
    ) -> Session {
        let data = context
            .resolve(parent, &child.metadata["assignment_prompt"])
            .unwrap();
        let assignment = super::super::helpers::format_child_assignment(
            &child.title,
            "check",
            &child.subagent_type().unwrap(),
            &data.required_brief,
        );
        let mut binding =
            bamboo_domain::ChildContextBinding::new(parent, &child.id, assignment, data).unwrap();
        binding.bind_host_budget(&child).unwrap();
        binding.install(&mut child).unwrap();
        child.add_message(binding.assignment_message());
        child
    }

    pub(crate) fn test_explorer(parent: &Session, task: &str) -> Session {
        install_context(parent, builtin(parent, "explorer", task), default_context())
    }

    pub(crate) fn test_coordinator(parent: &Session) -> Session {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        std::fs::create_dir(home.join("agents")).unwrap();
        std::fs::write(
            home.join("agents/coordinator.md"),
            definition(
                "coordinator",
                "delegate_to_builtin: explorer\ntools:\n  allow: [Read]\n  deny: [Bash]",
            ),
        )
        .unwrap();
        let mut child = bound(selected(&home, "coordinator", parent), parent);
        child.set_subagent_type("coordinator");
        child
            .metadata
            .insert("spawned_by".into(), "SubAgent".into());
        child.metadata.insert(
            "external.agent_id".into(),
            crate::external_agents::config::LOCAL_ACTOR_AGENT_ID.into(),
        );
        child
            .metadata
            .insert("assignment_prompt".into(), "Check one input".into());
        install_context(parent, child, default_context())
    }

    #[test]
    fn bounded_delegation_requires_a_complete_local_opt_in() {
        let root = Session::new("root", "model");
        let member = test_coordinator(&root);
        assert_eq!(delegation::target(&member), Some(BuiltinDelegate::Explorer));
        assert!(delegation::target(&test_explorer(&root, "Check")).is_none());
        let mut old = member.clone();
        let mut binding = read_binding(&old).unwrap().unwrap();
        binding.version = 1;
        old.metadata.insert(
            NAMED_PROFILE_BINDING_KEY.into(),
            serde_json::to_string(&binding).unwrap(),
        );
        assert!(validate_named_profile(&old).is_err());
        binding.delegate_to_builtin = None;
        old.metadata.insert(
            NAMED_PROFILE_BINDING_KEY.into(),
            serde_json::to_string(&binding).unwrap(),
        );
        validate_named_profile(&old).unwrap();
        assert_eq!(delegation::target(&old), None);
        for key in [
            NATIVE_LEAF_ROLE_HINT,
            "external.agent_id",
            bamboo_domain::CONNECT_SESSION_ORIGIN_KEY,
            bamboo_domain::TICKET_DISPATCH_KEY,
            crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY,
            "lifecycle",
            bamboo_domain::CHILD_PACKET_BINDING_KEY,
        ] {
            let mut changed = member.clone();
            changed.metadata.insert(key.into(), "other".into());
            assert!(delegation::target(&changed).is_none(), "{key}");
        }
        let mut swapped = member;
        swapped.set_subagent_type("other");
        assert!(validate_named_profile(&swapped).is_err());
    }

    #[test]
    fn compact_chat_reconstructs_only_the_bound_default_task() {
        use super::super::opening::{chat_title, Opening, CHAT_RESPONSIBILITY};
        let parent = Session::new("parent", "model");
        let task = "Read ledger.log";
        let mut child = builtin(&parent, "explorer", task);
        child.title = chat_title(task);
        child
            .metadata
            .insert("responsibility".into(), CHAT_RESPONSIBILITY.into());
        for version in ["v2", "v3"] {
            let mut child = child.clone();
            Opening::Member.record(&mut child);
            let data = default_context().resolve(&parent, task).unwrap();
            let text = if version == "v2" {
                child
                    .metadata
                    .insert("child.chat_opening".into(), version.into());
                format!(
                    "Delegated child assignment\n\n<task-brief>\n{}\n</task-brief>",
                    data.required_brief
                )
            } else {
                task.to_owned()
            };
            let mut binding =
                bamboo_domain::ChildContextBinding::new(&parent, &child.id, text.clone(), data)
                    .unwrap();
            binding.bind_host_budget(&child).unwrap();
            binding.install(&mut child).unwrap();
            child.add_message(binding.assignment_message());
            assert_eq!(default_read_context(&parent, &child).unwrap(), text);
            for (key, value) in [
                ("responsibility", "unrelated"),
                ("assignment_prompt", "Read ledger.log and more"),
                (
                    "child.chat_opening",
                    if version == "v2" { "v3" } else { "v2" },
                ),
            ] {
                let mut changed = child.clone();
                changed.metadata.insert(key.into(), value.into());
                assert!(
                    default_read_context(&parent, &changed).is_none(),
                    "{version}: {key}"
                );
            }
            child.messages.last_mut().unwrap().content.push('!');
            assert!(default_read_context(&parent, &child).is_none());
        }
    }

    #[test]
    fn direct_read_requires_the_exact_default_builtin_packet() {
        let parent = Session::new("parent", "model");
        for name in ["implementer", "explorer", "reviewer"] {
            let child = builtin(&parent, name, "Read ledger.log");
            assert!(default_read_context(&parent, &child).is_none());
            let install = |context| install_context(&parent, child.clone(), context);
            let member = install(default_context());
            assert_eq!(
                default_read_context(&parent, &member).unwrap(),
                member.messages.last().unwrap().content
            );
            let mut context = default_context();
            context.constraints.push("Wait for approval.".into());
            assert!(default_read_context(&parent, &install(context)).is_none());
            let mut tampered = member.clone();
            tampered
                .messages
                .last_mut()
                .unwrap()
                .content
                .push_str(" extra");
            assert!(default_read_context(&parent, &tampered).is_none());
            let mut tampered = member.clone();
            tampered
                .metadata
                .insert("assignment_prompt".into(), "Read other.log".into());
            assert!(default_read_context(&parent, &tampered).is_none());
            let mut other = parent.clone();
            other.created_at += chrono::Duration::seconds(1);
            assert!(default_read_context(&other, &member).is_none());
            let mut custom = member;
            let raw = custom.metadata.get_mut(NAMED_PROFILE_BINDING_KEY).unwrap();
            let mut value: serde_json::Value = serde_json::from_str(raw).unwrap();
            value["source"] = serde_json::json!("global");
            *raw = value.to_string();
            assert!(default_read_context(&parent, &custom).is_none());
        }
    }

    #[test]
    fn compact_labels_require_an_ordinary_dispatch_and_keep_reserved_roles_bound() {
        let mut parent = Session::new("parent", "model");
        let mut child = Session::new_child_of("member", &parent, "model", "Member");
        child.set_subagent_type("analyst");
        child
            .metadata
            .insert("spawned_by".into(), "SubAgent".into());
        assert!(!supports_member_report(&parent, &child));
        parent.add_message(Message::user(
            "Use two agents in parallel via SubAgent, use only Read on local files, then wait. Do not read files yourself. Reply in one line DATA=<filename>.log:<result> with one integer.",
        ));
        for label in ["analyst", "auditor", "数据提取"] {
            child.set_subagent_type(label);
            assert!(supports_member_report(&parent, &child));
        }
        child.metadata.remove("spawned_by");
        assert!(!supports_member_report(&parent, &child));
        child
            .metadata
            .insert("spawned_by".into(), "SubAgent".into());
        for name in [
            "reviewer",
            "independent-reviewer",
            "implementer",
            "guardian",
            "planner",
            TICKET_CREATOR_ROLE,
            crate::execution::child_completion::LOCAL_CHAT_DELEGATION_ROLE,
        ] {
            child.set_subagent_type(name);
            assert!(!supports_member_report(&parent, &child));
        }
        child.set_subagent_type("analyst");
        child
            .metadata
            .insert(NAMED_PROFILE_BINDING_KEY.into(), "{}".into());
        assert!(!supports_member_report(&parent, &child));

        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        let catalog = ScopedNamedAgentCatalog::discover_with_builtins(
            &home,
            None,
            NamedAgentLimits::default(),
        )
        .unwrap();
        let id = catalog
            .metadata()
            .entries
            .iter()
            .find_map(|row| row.identity.as_ref().filter(|id| id.name == "implementer"))
            .unwrap()
            .clone();
        let profile = ResolvedChildProfile::from_catalog(
            id.clone(),
            catalog.get(&id).unwrap(),
            &parent,
            "openai",
        )
        .unwrap();
        let mut child = bound(profile, &parent);
        child
            .metadata
            .insert("spawned_by".into(), "SubAgent".into());
        child.set_subagent_type("implementer");
        assert!(supports_member_report(&parent, &child));
        child.set_subagent_type("analyst");
        assert!(!supports_member_report(&parent, &child));
        child.set_subagent_type("implementer");
        child.model = "changed".into();
        assert!(!supports_member_report(&parent, &child));
    }

    #[test]
    fn parent_work_excludes_a_completed_builtin_ticket_creator() {
        let home = tempfile::tempdir().unwrap();
        let mut parent = Session::new("parent", "model");
        parent.set_project_id_meta("assigned-project");
        let catalog = ScopedNamedAgentCatalog::discover_with_builtins(
            &home.path().canonicalize().unwrap(),
            None,
            NamedAgentLimits::default(),
        )
        .unwrap();
        let identity = catalog
            .metadata()
            .entries
            .iter()
            .find_map(|row| {
                row.identity
                    .as_ref()
                    .filter(|id| id.name == TICKET_CREATOR_ROLE)
            })
            .unwrap()
            .clone();
        let profile = ResolvedChildProfile::from_catalog(
            identity.clone(),
            catalog.get(&identity).unwrap(),
            &parent,
            "openai",
        )
        .unwrap();
        let mut creator = bound(profile, &parent);
        creator.set_last_run_status("completed");
        assert!(is_ticket_creator(&creator));
        assert!(!super::super::result_projection::ordinary_completed_child(
            &creator
        ));
    }

    #[test]
    fn exact_selection_composes_custom_base_and_survives_source_reload() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        std::fs::create_dir(home.join("agents")).unwrap();
        let file = home.join("agents/implementer.md");
        std::fs::write(
            &file,
            definition(
                "implementer",
                "tools:\n  allow: [Read, Write]\n  deny: [Edit]",
            ),
        )
        .unwrap();
        let parent = Session::new("profile-parent", "parent-model");
        let profile = selected(&home, "implementer", &parent);
        assert!(!profile.builtin_chat_member());
        assert!(!format!("{profile:?}").contains("PRIVATE_ROLE_BODY"));
        let child = bound(profile, &parent);
        assert!(child.messages[0].content.contains("GLOBAL_CUSTOM_BASE"));
        assert!(child.messages[0].content.contains("PRIVATE_ROLE_BODY"));
        assert_eq!(child.model_ref.as_ref().unwrap().model, "role-model");
        assert_eq!(
            named_profile_tool_names(&child).unwrap().unwrap(),
            ["exec_command", "write_stdin", "Read", "Write"]
        );
        let binding = child.metadata[NAMED_PROFILE_BINDING_KEY].clone();
        assert!(!binding.contains("PRIVATE_ROLE_BODY"));
        std::fs::write(&file, definition("implementer", "tools:\n  allow: [Read]")).unwrap();
        validate_named_profile(&child).unwrap();
        assert_eq!(child.metadata[NAMED_PROFILE_BINDING_KEY], binding);
        let later = bound(selected(&home, "implementer", &parent), &parent);
        assert_ne!(later.metadata[NAMED_PROFILE_BINDING_KEY], binding);
        assert_eq!(
            named_profile_tool_names(&later).unwrap().unwrap(),
            ["exec_command", "write_stdin", "Read"]
        );
    }

    #[test]
    fn inspection_roles_allow_shell_and_binding_changes_fail_closed() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        std::fs::create_dir(home.join("agents")).unwrap();
        let parent = Session::new("profile-parent", "parent-model");
        for name in ["explorer", "reviewer", "independent-reviewer"] {
            std::fs::write(
                home.join(format!("agents/{name}.md")),
                definition(
                    name,
                    "tools:\n  allow: [Read, Glob, ViewImage, Write, Bash, exec_command, write_stdin]",
                ),
            )
            .unwrap();
            let mut child = bound(selected(&home, name, &parent), &parent);
            child.set_subagent_type(name.to_owned());
            assert_eq!(bound_read_reviewer(&child), name != "explorer");
            let mut wrong_role = child.clone();
            wrong_role.set_subagent_type(
                if name == "reviewer" {
                    "independent-reviewer"
                } else {
                    "reviewer"
                }
                .to_owned(),
            );
            assert!(!bound_read_reviewer(&wrong_role));
            let mut unbound = child.clone();
            unbound.metadata.remove(NAMED_PROFILE_BINDING_KEY);
            assert!(!bound_read_reviewer(&unbound));
            assert!(!read_binding(&child).unwrap().unwrap().read_only);
            assert_eq!(
                named_profile_tool_names(&child).unwrap().unwrap(),
                ["exec_command", "write_stdin", "Glob", "Read", "ViewImage"]
            );
            for case in 0..4 {
                let mut changed = child.clone();
                match case {
                    0 => changed.model = "other-model".into(),
                    1 => changed.created_at += chrono::Duration::nanoseconds(1),
                    2 => {
                        changed
                            .agent_runtime_state
                            .get_or_insert_with(Default::default)
                            .read_only = true;
                    }
                    _ => changed.messages[0].content = "role removed".into(),
                }
                assert!(validate_named_profile(&changed).is_err());
                assert!(!bound_read_reviewer(&changed));
            }
        }
    }

    #[test]
    fn reviewer_without_a_frozen_read_grant_cannot_report_a_read() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        std::fs::create_dir(home.join("agents")).unwrap();
        std::fs::write(
            home.join("agents/reviewer.md"),
            definition("reviewer", "tools:\n  allow: [Glob]\n  deny: [Read]"),
        )
        .unwrap();
        let parent = Session::new("profile-parent", "parent-model");
        let mut child = bound(selected(&home, "reviewer", &parent), &parent);
        child.set_subagent_type("reviewer".to_owned());
        assert!(validate_named_profile(&child).is_ok());
        assert!(!bound_read_reviewer(&child));
    }

    #[test]
    fn image_access_respects_read_only_profiles_and_explicit_denials() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        std::fs::create_dir(home.join("agents")).unwrap();
        let file = home.join("agents/explorer.md");
        let parent = Session::new("profile-parent", "parent-model");
        let create_child = |tools: &str| {
            std::fs::write(&file, definition("explorer", tools)).unwrap();
            bound(selected(&home, "explorer", &parent), &parent)
        };
        let implicit = create_child("tools:\n  deny: [Bash]");
        let denied = create_child("tools:\n  allow: [Read]\n  deny: [Bash, ViewImage]");
        let allowed = create_child("tools:\n  allow: [Read, ViewImage]\n  deny: [Bash]");

        assert!(read_binding(&denied).unwrap().unwrap().read_only);
        assert!(read_binding(&allowed).unwrap().unwrap().read_only);
        assert_eq!(
            named_profile_tool_names(&implicit).unwrap().unwrap(),
            ["Glob", "Read"]
        );
        assert_eq!(
            named_profile_tool_names(&denied).unwrap().unwrap(),
            ["Read"]
        );
        assert_eq!(
            named_profile_tool_names(&allowed).unwrap().unwrap(),
            ["Read", "ViewImage"]
        );
    }

    #[test]
    fn legacy_bash_declarations_cover_exec_sessions_without_overriding_denials() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        std::fs::create_dir(home.join("agents")).unwrap();
        let parent = Session::new("profile-parent", "parent-model");
        for (declarations, expected) in [
            (
                "tools:\n  allow: [Bash, exec_command, write_stdin, Edit, Glob, Read, Write]",
                vec![
                    "exec_command",
                    "write_stdin",
                    "Edit",
                    "Glob",
                    "Read",
                    "Write",
                ],
            ),
            (
                "tools:\n  allow: [Bash]",
                vec!["exec_command", "write_stdin"],
            ),
            (
                "tools:\n  allow: [exec_command, write_stdin]",
                vec!["exec_command", "write_stdin"],
            ),
            (
                "tools:\n  allow: [exec_command, write_stdin, Read]\n  deny: [Bash]",
                vec!["Read"],
            ),
            (
                "tools:\n  allow: [Bash]\n  deny: [exec_command]",
                vec!["write_stdin"],
            ),
            (
                "tools:\n  deny: [bash]",
                vec!["Edit", "Glob", "Read", "Write"],
            ),
        ] {
            std::fs::write(
                home.join("agents/implementer.md"),
                definition("implementer", declarations),
            )
            .unwrap();
            let child = bound(selected(&home, "implementer", &parent), &parent);
            assert_eq!(named_profile_tool_names(&child).unwrap().unwrap(), expected);
            validate_named_profile(&child).unwrap();
        }
    }

    #[test]
    fn frozen_legacy_bash_binding_remains_exact() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        std::fs::create_dir(home.join("agents")).unwrap();
        std::fs::write(
            home.join("agents/implementer.md"),
            definition("implementer", "tools:\n  allow: [Bash]"),
        )
        .unwrap();
        let parent = Session::new("profile-parent", "parent-model");
        let mut child = bound(selected(&home, "implementer", &parent), &parent);
        let mut binding = read_binding(&child).unwrap().unwrap();
        binding.tools = vec!["Bash".into()];
        child.metadata.insert(
            NAMED_PROFILE_BINDING_KEY.into(),
            serde_json::to_string(&binding).unwrap(),
        );
        assert_eq!(named_profile_tool_names(&child).unwrap().unwrap(), ["Bash"]);
        validate_named_profile(&child).unwrap();
    }

    #[test]
    fn unsupported_composition_declarations_do_not_become_native_grants() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        std::fs::create_dir(home.join("agents")).unwrap();
        std::fs::write(
            home.join("agents/composer.md"),
            definition("composer", "tools:\n  allow: [SubAgent]"),
        )
        .unwrap();
        let catalog =
            ScopedNamedAgentCatalog::discover(&home, None, NamedAgentLimits::default()).unwrap();
        let identity = catalog.metadata().entries[0].identity.clone().unwrap();
        assert!(ResolvedChildProfile::from_catalog(
            identity.clone(),
            catalog.get(&identity).unwrap(),
            &Session::new("parent", "model"),
            "openai"
        )
        .is_err());
    }

    #[test]
    fn workflow_committed_activation_validates_native_host_idle_snapshot() {
        let mut child = Session::new_child("child", "parent", "model", "reviewer");
        child.agent_runtime_state = Some(bamboo_domain::AgentRuntimeState::new(""));
        child.add_message(Message::user("assignment"));
        child.add_message(Message::assistant("report", None));
        child.set_last_run_status("completed");
        crate::execution::ChildCompletionSource::prepare(
            &mut child,
            "host-activation",
            &Default::default(),
        );
        assert_eq!(
            committed_child_activation(&child).as_deref(),
            Some("host-activation")
        );
        for change in 0..3 {
            let mut changed = child.clone();
            match change {
                0 => changed.messages[0].content = "new input".into(),
                1 => changed.messages[1].content = "new output".into(),
                _ => changed.created_at += chrono::Duration::nanoseconds(1),
            }
            assert!(committed_child_activation(&changed).is_none());
        }
        crate::execution::ChildCompletionSource::defer_for_durable_delivery(
            &mut child,
            "host-activation",
        )
        .unwrap();
        assert!(committed_child_activation(&child).is_none());
    }

    #[test]
    fn workflow_pinned_profile_rejects_replaced_parent_or_changed_project() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        std::fs::create_dir(home.join("agents")).unwrap();
        std::fs::write(
            home.join("agents/reviewer.md"),
            definition("reviewer", "tools:\n  allow: [Read]"),
        )
        .unwrap();
        let parent = Session::new("parent", "model");
        let mut reborn = parent.clone();
        reborn.created_at += chrono::Duration::nanoseconds(1);
        let mut moved = parent.clone();
        moved.set_project_id_meta("different-project");
        for replaced in [reborn, moved] {
            let profile = selected(&home, "reviewer", &parent);
            let mut child = Session::new_child_of("child", &replaced, "model", "role");
            child
                .metadata
                .insert("base_system_prompt".into(), "base".into());
            assert!(profile.bind(&mut child, &replaced).is_err());
        }
    }

    #[test]
    fn accepted_large_profile_body_is_composed_complete() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        std::fs::create_dir(home.join("agents")).unwrap();
        let body = "Preserve bounded instructions. "
            .repeat(1024)
            .trim_end()
            .to_owned();
        assert!(body.len() > 16 * 1024);
        assert!(body.len() <= NamedAgentLimits::default().max_prompt_bytes);
        std::fs::write(
            home.join("agents/implementer.md"),
            definition("implementer", "tools:\n  allow: [Read]")
                .replace("PRIVATE_ROLE_BODY", &body),
        )
        .unwrap();
        let parent = Session::new("parent", "model");
        let child = bound(selected(&home, "implementer", &parent), &parent);
        assert!(child.messages[0].content.ends_with(&body));
        assert!(child.messages[0].content.contains("GLOBAL_CUSTOM_BASE"));
        validate_named_profile(&child).unwrap();
    }

    #[test]
    fn builtin_binding_retains_assigned_scope_without_a_source_project() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        let catalog = ScopedNamedAgentCatalog::discover_with_builtins(
            &home,
            None,
            NamedAgentLimits::default(),
        )
        .unwrap();
        let identity = catalog
            .metadata()
            .entries
            .iter()
            .find_map(|row| row.identity.as_ref().filter(|id| id.name == "explorer"))
            .unwrap()
            .clone();
        assert!(identity.project_id.is_none());
        let mut parent = Session::new("parent", "model");
        parent.set_project_id_meta("assigned-project");
        let profile = ResolvedChildProfile::from_catalog(
            identity.clone(),
            catalog.get(&identity).unwrap(),
            &parent,
            "openai",
        )
        .unwrap();
        let child = bound(profile, &parent);
        let binding = read_binding(&child).unwrap().unwrap();
        assert_eq!(binding.source, "builtin");
        assert!(binding.project_id.is_none());
        assert_eq!(
            binding.scope_project_id.as_deref(),
            Some("assigned-project")
        );
        assert!(!binding.read_only);
        let mut source_project = child.clone();
        let mut value: serde_json::Value =
            serde_json::from_str(&source_project.metadata[NAMED_PROFILE_BINDING_KEY]).unwrap();
        value["project_id"] = "assigned-project".into();
        source_project
            .metadata
            .insert(NAMED_PROFILE_BINDING_KEY.into(), value.to_string());
        assert!(validate_named_profile(&source_project).is_err());
        let mut foreign_scope = child;
        foreign_scope.set_project_id_meta("foreign-project");
        assert!(validate_named_profile(&foreign_scope).is_err());
    }
}
