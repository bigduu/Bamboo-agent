//! Application-layer action functions for child session management.

use bamboo_domain::{
    AdmissionGate, ChildDeliveryWaitAttempt, ChildDeliveryWaitOutcome, ChildDeliveryWaitUpdate,
    ChildSteeringInput, ChildSteeringPhase, ChildSteeringRecord, IdleChildDraftCall, Session,
};
use chrono::Utc;
use serde_json::json;
use std::{future::Future, pin::Pin};

use crate::execution::child_completion::{
    is_local_chat_delegation_parent, LOCAL_CHAT_DELEGATION_ROLE,
};

use super::helpers::{
    compute_status_guidance, format_child_assignment_with_background, metadata_text,
    normalize_non_empty_optional, normalize_required_text, replace_or_append_last_user_message,
    truncate_after_index, truncate_after_last_user,
};
use super::{
    ChildSessionEntry, ChildSessionError, ChildSessionPort, CreateChildInput, CreateChildResult,
};

pub async fn create_child_action(
    port: &dyn ChildSessionPort,
    input: CreateChildInput,
) -> Result<CreateChildResult, ChildSessionError> {
    create_unbound_child(port, input, false, None).await
}

/// Compact delegation: reuse the canonical creator with a shared-directory
/// constraint. No new persistence, placement or lifecycle protocol is added.
pub async fn create_shared_child_action(
    port: &dyn ChildSessionPort,
    input: CreateChildInput,
) -> Result<CreateChildResult, ChildSessionError> {
    create_unbound_child(port, input, true, None).await
}

pub async fn create_idle_child_draft_action(
    port: &dyn ChildSessionPort,
    input: CreateChildInput,
    call: &IdleChildDraftCall,
    admission: &AdmissionGate,
) -> Result<CreateChildResult, ChildSessionError> {
    let valid_lifecycle = match (input.lifecycle.as_deref(), input.resident_name.as_deref()) {
        (Some("resident"), name) => {
            input.parent_session.kind == bamboo_domain::SessionKind::Root
                && name.is_some_and(|name| !name.trim().is_empty())
        }
        (_, None) => true,
        (_, Some(_)) => false,
    };
    if input.auto_run || !valid_lifecycle || input.child_id != call.child_id() {
        return Err(ChildSessionError::InvalidArguments(
            "idle draft creation requires a fresh Child of the caller".into(),
        ));
    }
    create_unbound_child(port, input, false, Some((call, admission))).await
}

async fn create_unbound_child(
    port: &dyn ChildSessionPort,
    input: CreateChildInput,
    shared_workspace: bool,
    idle_draft: Option<(&IdleChildDraftCall, &AdmissionGate)>,
) -> Result<CreateChildResult, ChildSessionError> {
    if input
        .runtime_metadata
        .contains_key(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)
    {
        return Err(ChildSessionError::InvalidArguments(
            "Ticket LocalPlan binding requires the trusted work-child entry point".into(),
        ));
    }
    create_child_action_inner(port, input, None, None, shared_workspace, idle_draft, None).await
}

pub async fn create_briefed_child_action(
    port: &dyn ChildSessionPort,
    input: CreateChildInput,
    brief: super::shared_brief::Source,
) -> Result<CreateChildResult, ChildSessionError> {
    create_child_action_inner(port, input, None, None, true, None, Some(brief)).await
}

/// Host-only fresh work assignment creation; no model tool deserializes this port.
pub async fn create_ticket_child_action(
    port: &dyn ChildSessionPort,
    mut input: CreateChildInput,
    service: &bamboo_tickets::TicketService,
    authority: &bamboo_tickets::Authority,
    assignment_id: &str,
) -> Result<CreateChildResult, ChildSessionError> {
    if !matches!(authority.principal(), bamboo_tickets::Principal::Runtime) {
        return Err(ChildSessionError::Execution(
            "Ticket child creation requires trusted Runtime".into(),
        ));
    }
    let packet = service
        .child_context_packet(authority, assignment_id, 65536)
        .map_err(|e| ChildSessionError::Execution(e.to_string()))?;
    if input.parent_session.id != packet.binding.supervisor_session_id
        || input.auto_run
        || input.lifecycle.as_deref() == Some("resident")
        || input.context_fork.unwrap_or(0) > 0
    {
        return Err(ChildSessionError::InvalidArguments(
            "Ticket child requires fresh one-shot, exact Supervisor and explicit dispatch".into(),
        ));
    }
    // Required human text keeps its per-line and aggregate bounds. Preserve
    // the complete Host packet without making all of its fields one line.
    let packet_text = serde_json::to_string_pretty(&packet)
        .map_err(|e| ChildSessionError::Execution(e.to_string()))?;
    input.assignment_prompt = packet_text.clone();
    input.runtime_metadata.insert(
        crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY.into(),
        assignment_id.into(),
    );
    let required_packet = bamboo_domain::ChildContextPacket {
        version: 1,
        objective: packet.contract.objective.clone(),
        constraints: packet.contract.constraints.clone(),
        acceptance: packet
            .contract
            .acceptance
            .iter()
            .cloned()
            .chain(std::iter::once(packet.result_contract.clone()))
            .collect(),
        non_goals: vec![
            "Do not change the Work contract, Supervisor TaskList or any sibling plan".into(),
        ],
        necessary_user_instructions: Vec::new(),
        recorded_decisions: vec![packet_text],
        source_user_message_ids: Vec::new(),
        background_message_ids: Vec::new(),
    };
    input.runtime_metadata.insert(
        bamboo_domain::CHILD_PACKET_INPUT_KEY.into(),
        serde_json::to_string(&required_packet)
            .map_err(|e| ChildSessionError::Execution(e.to_string()))?,
    );
    create_child_action_inner(port, input, Some(packet), None, false, None, None).await
}

pub(super) async fn create_profile_child_action(
    port: &dyn ChildSessionPort,
    input: CreateChildInput,
    profile: super::named_profile::ResolvedChildProfile,
) -> Result<CreateChildResult, ChildSessionError> {
    if input
        .runtime_metadata
        .contains_key(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)
    {
        return Err(ChildSessionError::InvalidArguments(
            "invalid Workflow child input".into(),
        ));
    }
    create_child_action_inner(port, input, None, Some(profile), false, None, None).await
}

async fn create_child_action_inner(
    port: &dyn ChildSessionPort,
    mut input: CreateChildInput,
    ticket_context: Option<bamboo_tickets::WorkContextPacket>,
    pinned_profile: Option<super::named_profile::ResolvedChildProfile>,
    shared_workspace: bool,
    idle_draft: Option<(&IdleChildDraftCall, &AdmissionGate)>,
    brief: Option<super::shared_brief::Source>,
) -> Result<CreateChildResult, ChildSessionError> {
    use crate::runner::refresh_prompt_snapshot;
    use bamboo_agent_core::Message;

    let creation_started = std::time::Instant::now();
    if input
        .runtime_metadata
        .contains_key(super::shared_brief::KEY)
    {
        return Err(super::shared_brief::unavailable());
    }
    input.parent_session = super::validate_spawn_parent(port, &input.parent_session).await?;
    // A Host-scheduled computation can only narrow the parent's authority.
    input.read_only |= crate::runtime::runner::goal_dispatch::read_only_assignment(
        &input.parent_session,
        &input.assignment_prompt,
    );
    if shared_workspace {
        // Recompute from this creator's own durable reload, not the tool's
        // earlier observation. A parent change must not leave a stale pin.
        (input.workspace, input.workspace_source) =
            super::resolve_shared_child_workspace(port, &input.parent_session).await?;
    }

    let workflow_usage_requested = pinned_profile.is_some()
        && input
            .runtime_metadata
            .get(bamboo_subagent::proto::WORKFLOW_USAGE_REQUESTED_KEY)
            .is_some_and(|v| v == "true");
    let mut profile = match pinned_profile {
        Some(profile) => Some(profile),
        None if input.subagent_type == LOCAL_CHAT_DELEGATION_ROLE
            && is_local_chat_delegation_parent(&input.parent_session) =>
        {
            None
        }
        None => {
            port.resolve_named_profile(&input.parent_session, &input.subagent_type)
                .await?
        }
    };
    let ticket_creator = profile
        .as_ref()
        .is_some_and(super::named_profile::ResolvedChildProfile::ticket_creator);
    if input.subagent_type == bamboo_domain::session::tool_authority::TICKET_CREATOR_ROLE
        && !ticket_creator
    {
        return Err(ChildSessionError::Execution(
            "The built-in Ticket Creator is unavailable".into(),
        ));
    }
    let requested_total = input
        .runtime_metadata
        .contains_key(bamboo_orchestration::work_lifetime::REQUESTED_CHILD_TOTAL_SECS);
    let explicit_model = shared_workspace
        && input
            .runtime_metadata
            .contains_key(super::named_profile::PROFILE_EXPLICIT_MODEL_KEY);
    let local = input
        .runtime_metadata
        .get("external.agent_id")
        .map(String::as_str)
        == Some(crate::external_agents::config::LOCAL_ACTOR_AGENT_ID);
    super::named_profile::delegation::prepare(
        port,
        &input,
        profile.as_mut(),
        shared_workspace && local,
    )
    .await?;
    let mut opening =
        super::opening::Opening::select(&input, shared_workspace && local, profile.as_ref());
    if explicit_model || requested_total {
        use bamboo_orchestration::work_lifetime::UNSUPPORTED_CHILD_TOTAL;
        if explicit_model && (profile.is_some() || !local) {
            return Err(ChildSessionError::ModelNotAdmitted(
                "compact model selection requires an unprofiled built-in Bamboo route".into(),
            ));
        }
        if !local {
            return Err(ChildSessionError::InvalidArguments(
                UNSUPPORTED_CHILD_TOTAL.into(),
            ));
        }
        // The local-actor label alone can also select a legacy executor.
        // Named profiles already require this preflight with their packet below.
        if profile.is_none() {
            port.validate_required_child_context_route(
                &input.runtime_metadata,
                &input.subagent_type,
            )
            .await
            .map_err(|error| {
                if explicit_model {
                    ChildSessionError::ModelNotAdmitted(error.to_string())
                } else {
                    ChildSessionError::InvalidArguments(UNSUPPORTED_CHILD_TOTAL.into())
                }
            })?;
        }
    } else if opening == super::opening::Opening::Worker
        && port
            .validate_required_child_context_route(&input.runtime_metadata, &input.subagent_type)
            .await
            .is_err()
    {
        // A local-actor label can also route to a paired or remote Worker.
        // An optional presentation change must never reject an existing route.
        opening = super::opening::Opening::Framed;
    }
    if let Some(profile) = &profile {
        if input.lifecycle.as_deref() == Some("resident")
            || input.resident_name.is_some()
            || input.context_fork.unwrap_or_default() > 0
        {
            return Err(ChildSessionError::InvalidArguments(
                "named_profile_requires_fresh_local_child".into(),
            ));
        }
        input.read_only |= profile.read_only()
            || bamboo_domain::PermissionAuditSnapshot::from_metadata(
                &input.parent_session.metadata,
            )
            .is_some_and(|audit| audit.resolution.effective == bamboo_domain::PermissionMode::Plan)
            || input
                .parent_session
                .agent_runtime_state
                .as_ref()
                .is_some_and(|r| r.read_only || r.plan_mode.is_some());
        if let Some(model) = profile.model().filter(|_| {
            !input
                .runtime_metadata
                .contains_key(super::named_profile::PROFILE_EXPLICIT_MODEL_KEY)
        }) {
            input.model_override = Some(model.model.clone());
            input.model_ref_override = Some(model.clone());
        }
        // The strict route protects the complete assignment in task_brief.
        // Do not duplicate it as the default objective: both fields are rendered
        // and counted against the required-context budget.
        if ticket_creator {
            let parent = port.load_parent_session(&input.parent_session.id).await?;
            let packet = super::ticket_creator::draft_context(&parent)?;
            input.runtime_metadata.insert(
                bamboo_domain::CHILD_PACKET_INPUT_KEY.into(),
                serde_json::to_string(&packet).map_err(|_| {
                    ChildSessionError::InvalidArguments("invalid_ticket_creator_context".into())
                })?,
            );
        } else if !input
            .runtime_metadata
            .contains_key(bamboo_domain::CHILD_PACKET_INPUT_KEY)
        {
            let packet = super::named_profile::default_context();
            input.runtime_metadata.insert(
                bamboo_domain::CHILD_PACKET_INPUT_KEY.into(),
                serde_json::to_string(&packet).map_err(|_| {
                    ChildSessionError::InvalidArguments("invalid_child_context_packet".into())
                })?,
            );
        }
        if let Some(raw) = input.parent_session.metadata.get("disabled_tools") {
            let parent_denied: std::collections::BTreeSet<String> = serde_json::from_str(raw)
                .map_err(|_| {
                    ChildSessionError::Execution("named_profile_parent_tools_invalid".into())
                })?;
            input
                .disabled_tools
                .get_or_insert_with(Default::default)
                .extend(parent_denied);
        }
    }

    // Resolve only from the durable parent, before constructing or persisting a
    // child. The observation is content identity, not task/permission CAS.
    enum Assignment {
        Required(Box<bamboo_domain::ChildContextBinding>),
        Plain(String),
    }
    let assignment = if let Some(raw) = input
        .runtime_metadata
        .get(bamboo_domain::CHILD_PACKET_INPUT_KEY)
    {
        if input.lifecycle.as_deref() == Some("resident")
            || input.context_fork.unwrap_or_default() > 0
        {
            return Err(ChildSessionError::InvalidArguments(
                "required_child_context_unsupported: fresh one-shot only".into(),
            ));
        }
        if raw.len() > bamboo_domain::MAX_CHILD_PACKET_INPUT_BYTES {
            return Err(ChildSessionError::InvalidArguments(
                bamboo_domain::ChildContextPacketError::Budget.to_string(),
            ));
        }
        let packet: bamboo_domain::ChildContextPacket =
            serde_json::from_str(raw).map_err(|_| {
                ChildSessionError::InvalidArguments(
                    bamboo_domain::ChildContextPacketError::Invalid.to_string(),
                )
            })?;
        if [&input.title, &input.responsibility, &input.subagent_type]
            .into_iter()
            .any(|text| text.lines().any(|line| line.len() > 2048))
        {
            return Err(ChildSessionError::InvalidArguments(
                bamboo_domain::ChildContextPacketError::Budget.to_string(),
            ));
        }
        let parent = port.load_parent_session(&input.parent_session.id).await?;
        if parent.created_at != input.parent_session.created_at {
            return Err(ChildSessionError::InvalidArguments(
                "invalid_child_context_packet: parent lifetime changed".into(),
            ));
        }
        let binding = opening
            .bind_required(&input, &parent, &packet)
            .map_err(|error| ChildSessionError::InvalidArguments(error.to_string()))?;
        port.validate_required_child_context_route(&input.runtime_metadata, &input.subagent_type)
            .await?;
        Assignment::Required(Box::new(binding))
    } else {
        Assignment::Plain(opening.render(&input, &input.assignment_prompt))
    };

    let inherited_project_id =
        match crate::project_context::ProjectContextResolver::session_project_identity(
            &input.parent_session,
        ) {
            crate::project_context::SessionProjectIdentity::Assigned(project_id) => {
                Some(project_id)
            }
            crate::project_context::SessionProjectIdentity::Unassigned => None,
            crate::project_context::SessionProjectIdentity::Invalid { raw, message } => {
                return Err(ChildSessionError::InvalidArguments(format!(
                    "parent session carries an invalid Project identity '{raw}': {message}"
                )));
            }
        };
    // A native Work retains the Supervisor's tree identity. Its explicit
    // execution workspace is authorized by the frozen Work Project instead.
    let ticket_workspace = ticket_context
        .as_ref()
        .and_then(|packet| packet.workspace.as_ref());
    let workspace_project_id = if let (Some(workspace), Some(context)) = (
        ticket_workspace,
        ticket_context
            .as_ref()
            .and_then(|packet| packet.project_context.as_ref()),
    ) {
        if inherited_project_id
            .as_ref()
            .is_some_and(|id| id != &context.project_id)
            || std::path::Path::new(&input.workspace)
                .canonicalize()
                .map_err(|error| ChildSessionError::Execution(error.to_string()))?
                != std::path::Path::new(&workspace.worktree)
        {
            return Err(ChildSessionError::InvalidArguments(
                "Work workspace differs from its frozen Project or execution path".into(),
            ));
        }
        Some(context.project_id.clone())
    } else {
        inherited_project_id.clone()
    };
    let final_workspace = port
        .validate_child_workspace(workspace_project_id.as_ref(), &input.workspace)
        .await?;
    if ticket_workspace.is_some_and(|workspace| {
        let actual = std::path::Path::new(&final_workspace);
        // Host display paths omit Windows verbatim prefixes. Normalize the
        // candidate, keeping the frozen canonical spec as the authority.
        !actual.is_absolute()
            || actual.canonicalize().ok().as_deref()
                != Some(std::path::Path::new(&workspace.worktree))
    }) {
        return Err(ChildSessionError::InvalidArguments(
            "Work workspace validation relocated the frozen execution path".into(),
        ));
    }
    if shared_workspace {
        // Host policy can change across the async preparation above. Retain
        // the second validation, but never accept its relocation as sharing.
        super::shared_workspace::require_same_workspace(&input.workspace, &final_workspace)?;
    }

    // Use `new_child_of` so the child inherits the parent's tree root and a
    // depth of parent+1. For a root parent this is identical to the old
    // flat-tree behavior; for a child parent it enables nesting while keeping
    // `root_session_id` constant across the whole tree (completion/SSE keying).
    let mut child = Session::new_child_of(
        input.child_id.clone(),
        &input.parent_session,
        input
            .model_ref_override
            .as_ref()
            .map(|model_ref| model_ref.model.clone())
            .or_else(|| input.model_override.clone())
            .unwrap_or_else(|| input.parent_session.model.clone()),
        input.title.clone(),
    );
    // Project is stable tree identity: every child/resident/guardian inherits
    // it even when the requested workspace differs from its parent.
    if let Some(project_id) = inherited_project_id {
        child.set_project_id_meta(project_id.to_string());
    }

    if let Some(model_ref) = input.model_ref_override.clone() {
        child.model_ref = Some(model_ref.clone());
        child
            .metadata
            .insert("provider_name".to_string(), model_ref.provider);
    } else if let Some(mut parent_model_ref) = input.parent_session.model_ref.clone() {
        // A legacy bare override inherits provider identity, not the parent's
        // model ID. Keep the structured ref aligned with the actual spawn model.
        parent_model_ref.model = child.model.clone();
        child.model_ref = Some(parent_model_ref.clone());
        child.set_provider_name(parent_model_ref.provider);
    } else if let Some(parent_provider) = input.parent_session.provider_name() {
        child.set_provider_name(parent_provider);
    }

    // Work has no model-facing effort argument. Use its final selected ref,
    // after any named profile override, rather than borrowing the discarded
    // role's effort for another account/model. Ordinary children retain their
    // explicit-override/provider-default contract and never inherit parent effort.
    child.reasoning_effort = input.reasoning_effort.or_else(|| {
        ticket_context.as_ref()?;
        input.model_ref_override.as_ref()?.reasoning_effort
    });

    // Children inherit the parent's exact permission posture. Auto must remain
    // distinct from legacy Bypass so forced confirmations do not reappear at a
    // child boundary.
    let inherited_permission_mode = input
        .parent_session
        .agent_runtime_state
        .as_ref()
        .map(|state| state.effective_permission_mode())
        .unwrap_or_default();
    let child_runtime = child
        .agent_runtime_state
        .get_or_insert_with(bamboo_domain::AgentRuntimeState::default);
    child_runtime.set_permission_mode(inherited_permission_mode);
    child_runtime.read_only = input.read_only;
    let parent_audit =
        bamboo_domain::PermissionAuditSnapshot::from_metadata(&input.parent_session.metadata);
    let parent_plan_active = input
        .parent_session
        .agent_runtime_state
        .as_ref()
        .is_some_and(|state| state.plan_mode.is_some());
    let effective = if input.read_only || parent_plan_active {
        bamboo_domain::PermissionMode::Plan
    } else {
        parent_audit
            .as_ref()
            .filter(|audit| {
                audit.resolution.requested == inherited_permission_mode
                    && audit.resolution.is_consistent()
            })
            .map(|audit| audit.resolution.effective)
            .unwrap_or_else(|| {
                bamboo_domain::resolve_permission_mode(
                    inherited_permission_mode,
                    bamboo_domain::PermissionMode::Default,
                )
                .effective
            })
    };
    let resolution = bamboo_domain::PermissionModeResolution {
        requested: inherited_permission_mode,
        effective,
    };
    bamboo_domain::record_permission_audit(
        &mut child.metadata,
        &bamboo_domain::PermissionAuditSeed::new(
            parent_audit
                .as_ref()
                .map(|audit| audit.policy_revision)
                .unwrap_or_default(),
            resolution,
            format!("child_activation:{}", resolution.effective.as_str()),
        ),
        Some(&Utc::now().to_rfc3339()),
    )
    .map_err(|error| ChildSessionError::Execution(error.to_string()))?;

    // #73: children inherit "no interactive human approver" too — if the run has
    // no human to answer approvals (headless / scheduled / deployed), neither do
    // its sub-agents, so their gated actions must be model-reviewed locally
    // rather than escalated to a human who will never answer (300s fail-deny).
    if input
        .parent_session
        .agent_runtime_state
        .as_ref()
        .is_some_and(|state| state.no_human_approver)
    {
        child
            .agent_runtime_state
            .get_or_insert_with(bamboo_domain::AgentRuntimeState::default)
            .no_human_approver = true;
    }

    child
        .metadata
        .insert("spawned_by".to_string(), "SubAgent".to_string());
    child.set_subagent_type(input.subagent_type.clone());
    child
        .metadata
        .insert("responsibility".to_string(), input.responsibility.clone());
    child.metadata.insert(
        "assignment_prompt".to_string(),
        input.assignment_prompt.clone(),
    );
    // Resident-agent tagging (plain metadata, like `responsibility` above). Only
    // a resident carries these; their presence is how a later create reuses this
    // session instead of minting a new one. Mirrored into the session index so
    // the lookup + the frontend can read them without loading session.json.
    if input.lifecycle.as_deref() == Some("resident") {
        child
            .metadata
            .insert("lifecycle".to_string(), "resident".to_string());
        if let Some(name) = input.resident_name.clone().filter(|n| !n.trim().is_empty()) {
            child.metadata.insert("resident_name".to_string(), name);
        }
        child.metadata.insert(
            "resident_context".to_string(),
            input
                .resident_context
                .clone()
                .filter(|c| matches!(c.as_str(), "reset" | "accumulate"))
                .unwrap_or_else(|| "reset".to_string()),
        );
    }
    child.set_last_run_status("pending");
    child
        .advance_child_launch_generation()
        .ok_or_else(|| ChildSessionError::Execution("child launch generation exhausted".into()))?;
    if input.auto_run {
        child.mark_child_auto_run_launch_intent();
    }
    child.clear_last_run_error();

    // Apply runtime metadata (e.g. external agent routing).
    for (key, value) in input.runtime_metadata {
        if key != bamboo_domain::CHILD_PACKET_INPUT_KEY
            && key != super::named_profile::PROFILE_EXPLICIT_MODEL_KEY
        {
            child.metadata.insert(key, value);
        }
    }

    // Profile selection and runtime metadata now contain the final model
    // authority. Reject it before publishing workspace or persisting a child.
    opening.record(&mut child);
    port.validate_child_model(&child)
        .await
        .map_err(|error| match error {
            ChildSessionError::InvalidArguments(detail) => {
                ChildSessionError::ModelNotAdmitted(detail)
            }
            other => other,
        })?;

    if let Some(source) = &brief {
        if !matches!(
            opening,
            super::opening::Opening::Worker | super::opening::Opening::Member
        ) || !port.supports_assignment_brief(&child).await
        {
            return Err(super::shared_brief::unavailable());
        }
        source.validate(&input.parent_session, &child)?;
    }

    // Publish the path that already passed the host's confinement and Project
    // ownership checks without applying process-global policy a second time.
    let stored_workspace = std::path::PathBuf::from(final_workspace);
    let stored_workspace = if idle_draft.is_some() {
        stored_workspace
    } else {
        port.publish_child_workspace(&child.id, stored_workspace, input.workspace_source.as_str())
    };
    child.workspace = Some(stored_workspace.to_string_lossy().to_string());
    child.set_workspace_path_meta(bamboo_config::paths::path_to_display_string(
        &stored_workspace,
    ));
    child.metadata.insert(
        crate::project_context::WORKSPACE_SOURCE_METADATA_KEY.to_string(),
        input.workspace_source.as_str().to_string(),
    );

    // Preserve the configured global custom template/fallback, then append the
    // child-only contract idempotently. Deliberately do not inherit the parent
    // session's per-session prompt: it can contain root-only private policy and
    // has never been the child-base source. Runtime context enhancement is
    // applied uniformly by the runner to the resulting child base.
    let base_prompt = {
        let global = crate::prompt_defaults::read_global_default_system_prompt_template();
        if global.trim().is_empty() {
            crate::context::DEFAULT_BASE_PROMPT.to_string()
        } else {
            global
        }
    };
    let base_prompt = match profile.as_ref() {
        Some(profile) => profile.append_prompt(&base_prompt),
        None => base_prompt,
    };
    let system_prompt = opening.system(&base_prompt);

    child
        .metadata
        .insert("base_system_prompt".to_string(), system_prompt.clone());

    let mut system_message = Message::system(&system_prompt);
    if workflow_usage_requested {
        system_message.metadata =
            Some(json!({(bamboo_subagent::proto::WORKFLOW_USAGE_REQUESTED_KEY): true}));
    }
    child.add_message(system_message);

    // Child sessions get more aggressive compression: trigger at 70% instead
    // of the default 85%, target 35% instead of 40%. This prevents long child
    // tasks from exhausting the context window before the parent can intervene.
    if let Some(parent_budget) = input.parent_session.effective_token_budget() {
        let mut child_budget = parent_budget.clone();
        child_budget.compression_trigger_percent = 70;
        child_budget.compression_target_percent = 35;
        child.token_budget = Some(child_budget);
    }

    refresh_prompt_snapshot(&mut child);
    match assignment {
        Assignment::Required(mut binding) => {
            binding
                .bind_host_budget(&child)
                .map_err(|error| ChildSessionError::InvalidArguments(error.to_string()))?;
            binding
                .install(&mut child)
                .map_err(|error| ChildSessionError::InvalidArguments(error.to_string()))?;
            child.add_message(binding.assignment_message());
            for message in binding.background_messages() {
                child.add_message(message);
            }
        }
        Assignment::Plain(text) => child.add_message(Message::user(text)),
    }

    if let Some(ticket_context) = ticket_context.as_ref() {
        // The new work path never inherits Root Tasks. Its authoritative empty
        // LocalPlan was created atomically with Assignment + DispatchIntent.
        child.task_list = None;
        if !child
            .messages
            .iter()
            .any(|m| m.role == bamboo_domain::Role::System)
        {
            child.messages.insert(0, Message::system("Only this Work's own Task steps may be written through the Host. The Work contract and inputs are readonly."));
        }
        let system = child
            .messages
            .iter_mut()
            .find(|m| m.role == bamboo_domain::Role::System)
            .unwrap();
        let metadata = system.metadata.get_or_insert_with(|| json!({}));
        metadata
            .as_object_mut()
            .ok_or_else(|| ChildSessionError::Execution("invalid System metadata".into()))?
            .insert(
                crate::ticket_worker_plan::TICKET_PLAN_PACKET_KEY.into(),
                json!(ticket_context),
            );
        child.metadata.insert(
            "ticket.work_contract_ref.v1".into(),
            serde_json::to_string(ticket_context)
                .map_err(|e| ChildSessionError::Execution(e.to_string()))?,
        );
    }

    // Persist any per-child tool denylist so the spawn path (enqueue_child_run
    // → SpawnJob.disabled_tools) can trim the runtime-exposed toolset (e.g. a
    // read-only Guardian reviewer). Most children add no child-specific denylist.
    if let Some(ref disabled) = input.disabled_tools {
        if !disabled.is_empty() {
            child.metadata.insert(
                "disabled_tools".to_string(),
                serde_json::to_string(disabled).unwrap_or_default(),
            );
        }
    }

    if let Some(profile) = profile {
        profile.bind(&mut child, &input.parent_session)?;
    }
    if let Some(source) = brief {
        source.install(&mut child)?;
    }

    let prepared = creation_started.elapsed();
    let model = child.model.clone();
    if let Some((call, admission)) = idle_draft {
        child = port
            .commit_or_read_idle_child_draft(call, Some(&child), admission)
            .await?
            .ok_or_else(|| {
                ChildSessionError::Execution("idle draft publication has no receipt".into())
            })?;
    } else {
        port.save_child_session(&mut child).await?;
    }
    let persisted = creation_started.elapsed();
    if input.auto_run {
        port.enqueue_child_run(&input.parent_session, &child)
            .await?;
    }

    tracing::debug!(target: "bamboo.team_timing", phase = "member_creation",
        prepare_us = prepared.as_micros() as u64, save_us = (persisted - prepared).as_micros() as u64,
        enqueue_us = creation_started.elapsed().saturating_sub(persisted).as_micros() as u64,
        "Child creation completed");
    Ok(CreateChildResult {
        child_session_id: child.id,
        model,
    })
}

/// A node in the materialized parent→child session graph (Phase 6: persistent
/// multi-level nesting graph). `children` are the transitive descendants.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct SessionTreeNode {
    pub session_id: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_run_status: Option<String>,
    pub depth: u32,
    pub children: Vec<SessionTreeNode>,
}

/// Assemble the transitive parent→child tree rooted at `root_id` from a
/// pre-fetched adjacency map (pure — unit-testable without a port). Bounded by
/// `max_depth`; a first-visit guard breaks cycles (a re-encountered session
/// becomes a leaf rather than recursing forever).
pub fn assemble_session_tree(
    root_id: &str,
    root_title: &str,
    adjacency: &std::collections::HashMap<String, Vec<ChildSessionEntry>>,
    max_depth: u32,
) -> SessionTreeNode {
    fn build(
        id: &str,
        title: &str,
        status: Option<String>,
        depth: u32,
        max_depth: u32,
        adjacency: &std::collections::HashMap<String, Vec<ChildSessionEntry>>,
        visited: &mut std::collections::HashSet<String>,
    ) -> SessionTreeNode {
        let first_visit = visited.insert(id.to_string());
        let mut children = Vec::new();
        if first_visit && depth < max_depth {
            if let Some(kids) = adjacency.get(id) {
                for kid in kids {
                    children.push(build(
                        &kid.child_session_id,
                        &kid.title,
                        kid.last_run_status.clone(),
                        depth + 1,
                        max_depth,
                        adjacency,
                        visited,
                    ));
                }
            }
        }
        SessionTreeNode {
            session_id: id.to_string(),
            title: title.to_string(),
            last_run_status: status,
            depth,
            children,
        }
    }
    let mut visited = std::collections::HashSet::new();
    build(
        root_id,
        root_title,
        None,
        0,
        max_depth,
        adjacency,
        &mut visited,
    )
}

/// Materialize the full transitive parent→child session graph rooted at
/// `root_id` from the persisted session index (Phase 6). BFS-fetches each
/// level's children via [`ChildSessionPort::list_children`] (a first-visit guard
/// and a hard node cap protect against cycles / runaway trees), then assembles the
/// tree. The graph is derived from durable index state, so it survives restarts.
pub async fn build_session_tree_action(
    port: &dyn ChildSessionPort,
    root_id: &str,
    max_depth: u32,
) -> SessionTreeNode {
    use std::collections::{HashMap, HashSet, VecDeque};
    const NODE_CAP: usize = 5000;

    let root_title = port
        .load_root_session(root_id)
        .await
        .map(|s| s.title)
        .unwrap_or_default();

    let mut adjacency: HashMap<String, Vec<ChildSessionEntry>> = HashMap::new();
    let mut visited: HashSet<String> = HashSet::new();
    let mut queue: VecDeque<(String, u32)> = VecDeque::new();
    queue.push_back((root_id.to_string(), 0));

    while let Some((id, depth)) = queue.pop_front() {
        if depth >= max_depth || adjacency.len() >= NODE_CAP || !visited.insert(id.clone()) {
            continue;
        }
        let kids = port.list_children(&id).await;
        for kid in &kids {
            queue.push_back((kid.child_session_id.clone(), depth + 1));
        }
        adjacency.insert(id, kids);
    }

    assemble_session_tree(root_id, &root_title, &adjacency, max_depth)
}

pub async fn get_child_action(
    port: &dyn ChildSessionPort,
    parent_id: &str,
    child_session_id: String,
) -> Result<serde_json::Value, ChildSessionError> {
    let child = port
        .load_child_for_inspection(parent_id, &child_session_id)
        .await?;

    let status = child.last_run_status();
    let runner_info = port.get_child_runner_info(&child.id).await;
    let mut truncated_fields = Vec::new();
    let title = bounded_overview_field(Some(child.title.clone()), "title", &mut truncated_fields);
    let model = bounded_overview_field(Some(child.model.clone()), "model", &mut truncated_fields);
    let error = bounded_overview_field(
        child.last_run_error(),
        "last_run_error",
        &mut truncated_fields,
    );
    let responsibility = bounded_overview_field(
        metadata_text(&child, "responsibility"),
        "responsibility",
        &mut truncated_fields,
    );
    let subagent_type = bounded_overview_field(
        metadata_text(&child, "subagent_type"),
        "subagent_type",
        &mut truncated_fields,
    );
    let prompt = bounded_overview_field(
        metadata_text(&child, "assignment_prompt"),
        "prompt",
        &mut truncated_fields,
    );
    let latest_user_message = bounded_overview_field(
        child
            .messages
            .iter()
            .rfind(|message| matches!(message.role, bamboo_agent_core::Role::User))
            .map(|message| message.content.clone()),
        "latest_user_message",
        &mut truncated_fields,
    );
    use bamboo_orchestration::supervision::{intervention, Activity};
    let stop_unconfirmed = port.is_child_stop_unconfirmed(&child).await;
    let activity = Activity {
        stop_unconfirmed,
        last_event: runner_info
            .as_ref()
            .filter(|info| info.completed_at.is_none())
            .and_then(|info| info.last_event_at),
        tool_running: runner_info.as_ref().is_some_and(|info| {
            info.completed_at.is_none() && info.last_tool_phase.as_deref() == Some("begin")
        }),
    };
    let action = intervention(&child, activity, Utc::now());
    let guidance = if stop_unconfirmed {
        "The Host could not confirm that this Child stopped. Verify that the original execution has stopped before retrying the assignment or starting a replacement."
            .to_owned()
    } else {
        compute_status_guidance(
            status.as_deref(),
            runner_info.as_ref(),
            child.has_pending_injected_messages(),
        )
    };
    let guidance = bounded_overview_field(Some(guidance), "guidance", &mut truncated_fields);

    let mut result = json!({
        "child_session_id": child.id,
        "title": title,
        "model": model,
        "model_ref": child.model_ref,
        "reasoning_effort": child.reasoning_effort,
        "pinned": child.pinned,
        "message_count": child.messages.len(),
        "is_running": port.is_child_running(&child.id).await,
        "last_run_status": bounded_overview_field(status.clone(), "last_run_status", &mut truncated_fields),
        "last_run_error": error,
        "responsibility": responsibility,
        "subagent_type": subagent_type,
        "prompt": prompt,
        "latest_user_message": latest_user_message,
        "runtime_kind": bounded_overview_field(metadata_text(&child, "runtime.kind"), "runtime_kind", &mut truncated_fields),
        "external_protocol": bounded_overview_field(metadata_text(&child, "external.protocol"), "external_protocol", &mut truncated_fields),
        "external_agent_id": bounded_overview_field(metadata_text(&child, "external.agent_id"), "external_agent_id", &mut truncated_fields),
        "a2a_context_id": bounded_overview_field(metadata_text(&child, "a2a.context_id"), "a2a_context_id", &mut truncated_fields),
        "a2a_latest_task_id": bounded_overview_field(metadata_text(&child, "a2a.latest_task_id"), "a2a_latest_task_id", &mut truncated_fields),
        "a2a_last_state": bounded_overview_field(metadata_text(&child, "a2a.last_state"), "a2a_last_state", &mut truncated_fields),
        "runner_started_at": runner_info.as_ref().and_then(|r| r.started_at.map(|t| t.to_rfc3339())),
        "runner_completed_at": runner_info.as_ref().and_then(|r| r.completed_at.map(|t| t.to_rfc3339())),
        "last_tool_name": bounded_overview_field(runner_info.as_ref().and_then(|r| r.last_tool_name.clone()), "last_tool_name", &mut truncated_fields),
        "last_tool_phase": bounded_overview_field(runner_info.as_ref().and_then(|r| r.last_tool_phase.clone()), "last_tool_phase", &mut truncated_fields),
        "last_event_at": runner_info.as_ref().and_then(|r| r.last_event_at.map(|t| t.to_rfc3339())),
        "round_count": runner_info.as_ref().map(|r| r.round_count).unwrap_or(0),
        "has_pending_injected_messages": child.has_pending_injected_messages(),
        "guidance": guidance,
        "truncated_fields": truncated_fields,
        "inspection_hint": "This overview contains metadata and bounded previews, not the child transcript. Use view=messages for paginated previews and view=result for bounded final-answer slices.",
    });
    if let Some(action) = action {
        result["intervention"] = json!(action);
        result["next_action"] = json!(action.guidance());
    }
    if let Some(steering) = port.child_steering_status(parent_id, &child).await {
        result["steering"] = steering;
    }
    Ok(result)
}

fn bounded_overview_field(
    value: Option<String>,
    field: &'static str,
    truncated_fields: &mut Vec<&'static str>,
) -> Option<String> {
    const MAX_BYTES: usize = 2048;
    value.map(|value| {
        if value.len() <= MAX_BYTES {
            return value;
        }
        let mut end = MAX_BYTES;
        while !value.is_char_boundary(end) {
            end -= 1;
        }
        truncated_fields.push(field);
        value[..end].to_string()
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn update_child_action(
    port: &dyn ChildSessionPort,
    parent_id: &str,
    child_session_id: String,
    title: Option<String>,
    responsibility: Option<String>,
    prompt: Option<String>,
    subagent_type: Option<String>,
    reset_after_update: Option<bool>,
    model_ref_override: Option<bamboo_domain::ProviderModelRef>,
    reasoning_effort: Option<bamboo_domain::ReasoningEffort>,
    auto_run: bool,
) -> Result<serde_json::Value, ChildSessionError> {
    update_child_action_with_background(
        port,
        parent_id,
        child_session_id,
        title,
        responsibility,
        prompt,
        subagent_type,
        reset_after_update,
        model_ref_override,
        reasoning_effort,
        None,
        auto_run,
    )
    .await
}

/// Background-aware form used by resident reuse with `fork_last_messages`.
/// The canonical raw assignment prompt remains in metadata; rendered fork text
/// only belongs to this task frame, so later reuse cannot compound it.
#[allow(clippy::too_many_arguments)]
pub async fn update_child_action_with_background(
    port: &dyn ChildSessionPort,
    parent_id: &str,
    child_session_id: String,
    title: Option<String>,
    responsibility: Option<String>,
    prompt: Option<String>,
    subagent_type: Option<String>,
    reset_after_update: Option<bool>,
    model_ref_override: Option<bamboo_domain::ProviderModelRef>,
    reasoning_effort: Option<bamboo_domain::ReasoningEffort>,
    assignment_background: Option<String>,
    auto_run: bool,
) -> Result<serde_json::Value, ChildSessionError> {
    let update = ChildSessionUpdate {
        title: normalize_non_empty_optional(title, "title")?,
        responsibility: normalize_non_empty_optional(responsibility, "responsibility")?,
        prompt: normalize_non_empty_optional(prompt, "prompt")?,
        subagent_type: normalize_non_empty_optional(subagent_type, "subagent_type")?,
        reset_after_update,
        model_ref_override,
        reasoning_effort,
        assignment_background,
        auto_run,
    };

    if update.title.is_none()
        && !update.refreshes_assignment()
        && update.model_ref_override.is_none()
        && update.reasoning_effort.is_none()
    {
        return Err(ChildSessionError::InvalidArguments(
            "update requires at least one field: title/responsibility/prompt/subagent_type/model/reasoning_effort"
                .to_string(),
        ));
    }

    let (child, messages_removed) = port
        .update_child_session(parent_id, &child_session_id, update)
        .await?;

    Ok(json!({
        "child_session_id": child.id,
        "title": child.title,
        "model": child.model,
        "model_ref": child.model_ref,
        "reasoning_effort": child.reasoning_effort.map(|effort| effort.as_str()),
        "messages_removed": messages_removed,
        "last_run_status": metadata_text(&child, "last_run_status"),
        "note": "Child session updated in place. Use action=run to execute the same child session.",
    }))
}

/// The fields of one update request. The server applies this to the latest
/// durable child while holding both the launch fence and session write lock.
#[derive(Clone)]
pub struct ChildSessionUpdate {
    pub title: Option<String>,
    pub responsibility: Option<String>,
    pub prompt: Option<String>,
    pub subagent_type: Option<String>,
    pub reset_after_update: Option<bool>,
    pub model_ref_override: Option<bamboo_domain::ProviderModelRef>,
    pub reasoning_effort: Option<bamboo_domain::ReasoningEffort>,
    pub assignment_background: Option<String>,
    pub auto_run: bool,
}

impl ChildSessionUpdate {
    pub fn refreshes_assignment(&self) -> bool {
        self.responsibility.is_some() || self.prompt.is_some() || self.subagent_type.is_some()
    }

    pub fn changes_execution(&self) -> bool {
        self.refreshes_assignment()
            || self.model_ref_override.is_some()
            || self.reasoning_effort.is_some()
            || self.auto_run
    }
}

pub fn apply_child_draft_message(
    child: &mut Session,
    message: &str,
) -> Result<(), ChildSessionError> {
    child.add_message(bamboo_domain::Message::user(message.to_owned()));
    child.set_last_run_status("pending");
    child
        .advance_child_launch_generation()
        .ok_or_else(|| ChildSessionError::Execution("child launch generation exhausted".into()))?;
    child.clear_last_run_error();
    child.updated_at = Utc::now();
    Ok(())
}

pub fn apply_child_session_update(
    child: &mut Session,
    update: ChildSessionUpdate,
) -> Result<usize, ChildSessionError> {
    let should_refresh_assignment = update.refreshes_assignment();
    if super::named_profile::has_named_profile(child)
        && (should_refresh_assignment
            || update.assignment_background.is_some()
            || update.model_ref_override.is_some()
            || update.reasoning_effort.is_some())
    {
        return Err(ChildSessionError::InvalidArguments(
            "named_profile_contract_is_frozen; create a new Child to select another profile or model".into()));
    }
    if (should_refresh_assignment || update.assignment_background.is_some())
        && bamboo_domain::ChildContextBinding::from_session(child)
            .map_err(|error| ChildSessionError::Execution(error.to_string()))?
            .is_some()
    {
        return Err(ChildSessionError::InvalidArguments(
            "required_child_context_unsupported: immutable assignment cannot be updated in place; create a new Child".into()));
    }

    if let Some(model_ref) = update.model_ref_override {
        apply_model_ref_override(child, model_ref)?;
    }

    if let Some(effort) = update.reasoning_effort {
        child.reasoning_effort = Some(effort);
    }

    if let Some(title) = update.title {
        if child.title != title {
            child.title = title;
            child.title_generated = false;
            child.title_version = child.title_version.saturating_add(1);
            child.metadata_version = child.metadata_version.saturating_add(1);
        }
    }

    let mut messages_removed = 0usize;

    if should_refresh_assignment {
        let effective_responsibility = normalize_required_text(
            update
                .responsibility
                .or_else(|| metadata_text(child, "responsibility")),
            "responsibility",
        )?;
        let effective_subagent_type = normalize_required_text(
            update
                .subagent_type
                .or_else(|| metadata_text(child, "subagent_type")),
            "subagent_type",
        )?;
        let effective_prompt = normalize_required_text(
            update
                .prompt
                .or_else(|| metadata_text(child, "assignment_prompt")),
            "prompt",
        )?;

        child.metadata.insert(
            "responsibility".to_string(),
            effective_responsibility.clone(),
        );
        child
            .metadata
            .insert("subagent_type".to_string(), effective_subagent_type.clone());
        child
            .metadata
            .insert("assignment_prompt".to_string(), effective_prompt.clone());
        child.set_last_run_status("pending");
        child.advance_child_launch_generation().ok_or_else(|| {
            ChildSessionError::Execution("child launch generation exhausted".into())
        })?;
        child.clear_last_run_error();

        // Reset against the previous input before appending a new assignment
        // after an immutable Inbox receipt. A draft may have no input yet.
        if update.reset_after_update.unwrap_or(true) {
            if let Some(index) = super::helpers::last_user_index(child) {
                messages_removed = truncate_after_index(child, index);
            }
        }
        let assignment = format_child_assignment_with_background(
            &child.title,
            &effective_responsibility,
            &effective_subagent_type,
            &effective_prompt,
            update.assignment_background.as_deref(),
        );
        // An in-place reassignment can preserve the old input's message ID.
        child.metadata.remove(super::shared_brief::KEY);
        super::opening::Opening::Framed.record(child);
        let user_index = replace_or_append_last_user_message(child, assignment);
        debug_assert!(child.messages[user_index]
            .metadata_value("session_message")
            .is_none());
    }

    if update.auto_run {
        if !should_refresh_assignment {
            child.set_last_run_status("pending");
            child.advance_child_launch_generation().ok_or_else(|| {
                ChildSessionError::Execution("child launch generation exhausted".into())
            })?;
            child.clear_last_run_error();
        }
        child.mark_child_auto_run_launch_intent();
    }

    child.updated_at = Utc::now();
    Ok(messages_removed)
}

fn apply_model_ref_override(
    child: &mut Session,
    model_ref: bamboo_domain::ProviderModelRef,
) -> Result<(), ChildSessionError> {
    let provider = model_ref.provider.trim();
    let model = model_ref.model.trim();
    if provider.is_empty() || model.is_empty() {
        return Err(ChildSessionError::InvalidArguments(
            "model provider and id must both be non-empty".to_string(),
        ));
    }
    let model_ref = bamboo_domain::ProviderModelRef {
        provider: provider.to_string(),
        model: model.to_string(),
        reasoning_effort: model_ref.reasoning_effort,
    };
    child.model = model_ref.model.clone();
    child.set_provider_name(model_ref.provider.clone());
    child.model_ref = Some(model_ref);
    Ok(())
}

/// Prepare an existing child for a fresh run without making it runnable. The
/// caller must durably arm any synchronous parent wait before enqueueing it.
pub async fn run_child_action(
    port: &dyn ChildSessionPort,
    parent: &Session,
    child_session_id: String,
    reset_to_last_user: Option<bool>,
) -> Result<serde_json::Value, ChildSessionError> {
    let mut child = port
        .load_child_for_parent(&parent.id, &child_session_id)
        .await?;

    if port.is_child_running(&child.id).await {
        return Ok(json!({
            "child_session_id": child.id,
            "status": "already_running",
            "note": "Child session is already running.",
        }));
    }

    port.validate_child_run_request(parent, &child, reset_to_last_user)
        .await?;
    port.validate_child_model(&child).await?;
    let mut messages_removed = 0usize;
    if reset_to_last_user.unwrap_or(true) {
        messages_removed = truncate_after_last_user(&mut child)?;
    }

    child.set_last_run_status("pending");
    child
        .advance_child_launch_generation()
        .ok_or_else(|| ChildSessionError::Execution("child launch generation exhausted".into()))?;
    child.mark_child_auto_run_launch_intent();
    child.clear_last_run_error();
    child.updated_at = Utc::now();
    port.save_child_session(&mut child).await?;

    Ok(json!({
        "child_session_id": child.id,
        "status": "queued",
        "messages_removed": messages_removed,
        "note": "Queued existing child session for retry in place.",
    }))
}

#[allow(clippy::too_many_arguments)]
pub async fn send_message_to_child_action(
    port: &dyn ChildSessionPort,
    parent: &Session,
    child_session_id: String,
    message: String,
    auto_run: Option<bool>,
    interrupt_running: Option<bool>,
    idempotency_key: Option<&str>,
    wait_if_queued: bool,
) -> Result<serde_json::Value, ChildSessionError> {
    send_message_to_child_action_with_gate(
        port,
        parent,
        child_session_id,
        message,
        auto_run,
        interrupt_running,
        idempotency_key,
        wait_if_queued,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn send_message_to_child_action_with_gate(
    port: &dyn ChildSessionPort,
    parent: &Session,
    child_session_id: String,
    message: String,
    auto_run: Option<bool>,
    interrupt_running: Option<bool>,
    idempotency_key: Option<&str>,
    wait_if_queued: bool,
    admission_gate: Option<&bamboo_domain::AdmissionGate>,
) -> Result<serde_json::Value, ChildSessionError> {
    send_message_to_child(
        port,
        parent,
        child_session_id,
        message,
        auto_run,
        interrupt_running,
        idempotency_key,
        DeliveryWait::legacy(wait_if_queued),
        admission_gate,
    )
    .await
}

/// Deliver a compact chat follow-up while the parent continues.
pub async fn send_background_chat_to_child(
    port: &dyn ChildSessionPort,
    parent: &Session,
    child_session_id: String,
    message: String,
    tool_call_id: &str,
    admission_gate: Option<&AdmissionGate>,
) -> Result<serde_json::Value, ChildSessionError> {
    send_message_to_child(
        port,
        parent,
        child_session_id,
        message,
        Some(true),
        None,
        Some(tool_call_id),
        DeliveryWait::BackgroundChat,
        admission_gate,
    )
    .await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DeliveryWait {
    WaitIfQueued,
    Continue,
    BackgroundChat,
}

impl DeliveryWait {
    fn legacy(wait_if_queued: bool) -> Self {
        if wait_if_queued {
            Self::WaitIfQueued
        } else {
            Self::Continue
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn send_message_to_child(
    port: &dyn ChildSessionPort,
    parent: &Session,
    child_session_id: String,
    message: String,
    auto_run: Option<bool>,
    interrupt_running: Option<bool>,
    idempotency_key: Option<&str>,
    wait: DeliveryWait,
    admission_gate: Option<&AdmissionGate>,
) -> Result<serde_json::Value, ChildSessionError> {
    // A slash cannot occur in a stored ActorId. Only compact chat (already
    // serialized by the Host launch guard) recognizes an explicit prior route.
    let prior = wait == DeliveryWait::BackgroundChat && child_session_id.starts_with("prior/");
    let child = if prior {
        use crate::session_app::child_completion_coordinator::team_continuity::resolve_prior_chat;
        let unavailable = || ChildSessionError::NotChildSession(child_session_id.clone());
        let call_id = idempotency_key.ok_or_else(unavailable)?;
        tokio::time::timeout(
            std::time::Duration::from_millis(500),
            resolve_prior_chat(port, parent, &child_session_id, &message, call_id),
        )
        .await
        .ok()
        .flatten()
        .ok_or_else(unavailable)?
    } else {
        port.load_child_for_parent(&parent.id, &child_session_id)
            .await?
    };

    // Reject before an interrupt can stop the admitted Ticket run, or a
    // draft can append instructions outside the assignment.
    if child
        .metadata
        .contains_key(crate::ticket_runtime::TICKET_DISPATCH_KEY)
    {
        return Err(ChildSessionError::InvalidArguments(
            "tracked_work: use the Ticket for this Child".into(),
        ));
    }

    // Preserve the historical existence/ownership error priority above, then
    // validate before any runner query or interrupt. Ordinary corrective
    // content stays byte-for-byte raw through draft and SessionInbox paths.
    if message.trim().is_empty() {
        return Err(ChildSessionError::InvalidArguments(
            "message must be non-empty".to_string(),
        ));
    }

    let should_auto_run = auto_run.unwrap_or(true);
    if interrupt_running == Some(true) {
        let generated;
        let tool_call_id = match idempotency_key {
            Some(key) => key,
            None => {
                generated = uuid::Uuid::new_v4().to_string();
                &generated
            }
        };
        if let Some(result) = port
            .interrupt_and_deliver_child_message(
                parent,
                &child,
                ChildSteeringInput {
                    tool_call_id,
                    message: &message,
                    auto_run: should_auto_run,
                    wait_if_queued: wait == DeliveryWait::WaitIfQueued,
                },
                admission_gate,
            )
            .await?
        {
            return Ok(result);
        }
    }
    let is_running = port.is_child_running(&child.id).await;
    if prior && is_running {
        return Err(ChildSessionError::NotChildSession(child_session_id));
    }
    if is_running && interrupt_running == Some(true) {
        return Err(ChildSessionError::Execution(
            "Child started while preparing steering; retry the interruption".into(),
        ));
    }
    port.validate_child_model(&child).await?;
    deliver_child_message(
        port,
        parent,
        &child,
        &message,
        should_auto_run,
        is_running,
        idempotency_key,
        wait,
        admission_gate,
        None,
    )
    .await
}

/// Drive the existing Inbox policy or append one exact draft from a durable
/// stop receipt. Startup recovery and the live owner use the same entry point.
pub async fn deliver_stopped_child_steering(
    port: &dyn ChildSessionPort,
    parent: &Session,
    child: &Session,
    record: &ChildSteeringRecord,
) -> Result<serde_json::Value, ChildSessionError> {
    let ChildSteeringPhase::Stopped { message } = &record.phase else {
        return Err(ChildSessionError::Execution(
            "Child steering stop has not been confirmed".into(),
        ));
    };
    if !record.key.matches_sessions(parent, child) {
        return Err(ChildSessionError::Execution(
            "Child steering target changed".into(),
        ));
    }
    if !record.auto_run {
        let child = port.append_interrupted_child_draft(child, record).await?;
        return Ok(draft_message_result(&child, message));
    }
    let is_running = port.is_child_running(&child.id).await;
    deliver_child_message(
        port,
        parent,
        child,
        message,
        true,
        is_running,
        Some(&record.key.tool_call_id),
        DeliveryWait::legacy(record.wait_if_queued),
        None,
        Some(record),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn deliver_child_message(
    port: &dyn ChildSessionPort,
    parent: &Session,
    child: &Session,
    message: &str,
    should_auto_run: bool,
    is_running: bool,
    idempotency_key: Option<&str>,
    wait: DeliveryWait,
    delivery_gate: Option<&AdmissionGate>,
    steering: Option<&ChildSteeringRecord>,
) -> Result<serde_json::Value, ChildSessionError> {
    // `interrupt_running` is meaningful only for an actually-running child.
    // On an idle child, `auto_run=false` must retain the historical draft-only
    // behavior regardless of that otherwise-inert flag.
    if should_route_child_message_through_inbox(is_running, should_auto_run) {
        let delivery_started = std::time::Instant::now();
        let wait_if_queued = wait == DeliveryWait::WaitIfQueued;
        // An idle child's SessionInbox delivery can reserve and execute its
        // activation inside send_session_message. Arm the parent's durable wait
        // first, then remove it if delivery did not actually queue a new run.
        // Live messages intentionally retain their non-suspending semantics.
        let armed_wait = wait_if_queued && !is_running;
        let generated_key =
            (armed_wait && idempotency_key.is_none()).then(|| uuid::Uuid::new_v4().to_string());
        let delivery_key = idempotency_key.or(generated_key.as_deref());
        let attempt = delivery_key
            .filter(|key| {
                armed_wait
                    || wait == DeliveryWait::BackgroundChat
                    || (wait_if_queued
                        && parent
                            .agent_runtime_state
                            .as_ref()
                            .and_then(|rt| rt.waiting_for_children.as_ref())
                            .and_then(|wait| wait.provisional_deliveries.get(&child.id))
                            .is_some_and(|items| {
                                items.iter().any(|item| {
                                    item.attempt.tool_call_id == *key
                                        && item.attempt.child_created_at == child.created_at
                                })
                            }))
            })
            .map(|key| ChildDeliveryWaitAttempt::new(key, child.created_at));
        let arm = attempt.as_ref().filter(|_| armed_wait);
        if let Some(attempt) = arm {
            if let Err(error) = port
                .arm_parent_delivery_wait(parent, &child.id, attempt)
                .await
            {
                return Err(rollback_failed_delivery_wait(
                    port,
                    parent,
                    &child.id,
                    Some(attempt),
                    error,
                )
                .await);
            }
        }
        if delivery_gate.is_some_and(bamboo_domain::AdmissionGate::is_cancelled) {
            let error = ChildSessionError::Execution(
                "SubAgent tool cancelled before child delivery".into(),
            );
            return Err(rollback_failed_delivery_wait(port, parent, &child.id, arm, error).await);
        }
        let send = async {
            if wait == DeliveryWait::BackgroundChat {
                port.send_background_child_chat(
                    &parent.id,
                    &child.id,
                    message,
                    delivery_key,
                    delivery_gate,
                )
                .await
            } else if let Some(record) = steering {
                port.send_interrupted_child_message(parent, child, record)
                    .await
                    .map(|delivery| (delivery, false))
            } else {
                port.send_session_message_with_gate(
                    &parent.id,
                    &child.id,
                    message,
                    delivery_key,
                    delivery_gate,
                )
                .await
                .map(|delivery| (delivery, false))
            }
        };
        // The detached owner must not hold a newly armed parent wait while a
        // pre-commit inbox lock or temp write remains blocked. The durable
        // rename runs synchronously under this same gate; after it commits,
        // cancellation cannot win this select and activation keeps its owner.
        let delivery = match delivery_gate {
            Some(gate) => tokio::select! {
                biased;
                _ = gate.cancelled() => Err(ChildSessionError::Execution(
                    "SubAgent tool cancelled before child delivery".to_string(),
                )),
                result = send => result,
            },
            None => send.await,
        };
        let (delivery, replayed_legacy_delivery) = match delivery {
            Ok(delivery) => delivery,
            Err(error) => {
                return Err(
                    rollback_failed_delivery_wait(port, parent, &child.id, arm, error).await,
                )
            }
        };
        let delivered = delivery_started.elapsed();
        let (delivery, activation, status, note, activation_error) = match delivery {
            super::ChildSessionMessageDelivery::Activated(receipt) => {
                let (status, note) = match receipt.activation {
                    bamboo_domain::SessionActivationDisposition::ActiveNotified => (
                        "message_delivered_live",
                        "Message durably delivered and the owning active loop was notified.",
                    ),
                    bamboo_domain::SessionActivationDisposition::ActivationReserved => (
                        "queued",
                        "Message durably delivered and exactly one session activation was reserved.",
                    ),
                    bamboo_domain::SessionActivationDisposition::ActivationCoalesced => (
                        "message_queued",
                        "Message durably delivered; activation coalesced with existing session work.",
                    ),
                };
                (
                    receipt.delivery,
                    Some(receipt.activation),
                    status,
                    note,
                    None,
                )
            }
            super::ChildSessionMessageDelivery::ActivationPending { delivery, error } => (
                delivery,
                None,
                "activation_pending",
                "Message is durable; activation is pending and will be retried from the inbox watermark.",
                Some(error),
            ),
            super::ChildSessionMessageDelivery::AlreadyDelivered(delivery) => (
                delivery,
                None,
                "already_delivered",
                "The original Inbox operation already published this message.",
                None,
            ),
            super::ChildSessionMessageDelivery::ActivationAuthorizationPending {
                delivery,
                error,
            } => (
                delivery,
                None,
                "activation_retry_required",
                "Message is durable, but activation authorization was not persisted. The same message ID must be retried; restart alone cannot wake this delivery.",
                Some(error),
            ),
        };
        let reserved =
            activation == Some(bamboo_domain::SessionActivationDisposition::ActivationReserved);
        let wait_result = match attempt.as_ref() {
            Some(attempt) if replayed_legacy_delivery => {
                // The older delivery's receipt is exact. Its wait still
                // needs its own recorded rollback before it can be released.
                release_delivery_wait(port, parent, &child.id, attempt, false).await
            }
            _ if wait == DeliveryWait::BackgroundChat => Ok(ChildDeliveryWaitOutcome::NoWait),
            Some(attempt) if reserved => {
                port.update_parent_delivery_wait(
                    parent,
                    &child.id,
                    attempt,
                    ChildDeliveryWaitUpdate::ActivationReserved,
                )
                .await
            }
            Some(attempt) => {
                release_delivery_wait(port, parent, &child.id, attempt, armed_wait).await
            }
            None => Ok(ChildDeliveryWaitOutcome::NoWait),
        };
        let mut result = json!({
            "child_session_id": child.id,
            "status": status,
            "auto_run": !matches!(
                activation,
                Some(bamboo_domain::SessionActivationDisposition::ActiveNotified)
            ),
            "message": message,
            "message_id": delivery.id.to_string(),
            "inbox_generation": delivery.generation,
            "activation_error": activation_error,
            "message_count": child.messages.len(),
            "note": note,
        });
        tracing::debug!(target: "bamboo.team_timing", phase = "member_delivery",
            delivery_us = delivered.as_micros() as u64,
            confirmation_us = delivery_started.elapsed().saturating_sub(delivered).as_micros() as u64,
            "Child delivery wait resolved");
        let cleanup_code = match wait_result {
            Ok(ChildDeliveryWaitOutcome::PreviousAttemptUnconfirmed) => {
                Some("previous_delivery_wait_unconfirmed")
            }
            Ok(ChildDeliveryWaitOutcome::NoWait) if reserved && wait_if_queued => {
                result["parent_wait_registered"] = json!(false);
                None
            }
            Ok(_) => None,
            Err(error) => {
                tracing::warn!(parent_session_id = %parent.id, child_session_id = %child.id,
                    message_id = %delivery.id, %error, "Could not confirm the parent wait after Child Inbox delivery");
                Some(if reserved && wait_if_queued {
                    "parent_wait_confirmation_failed"
                } else {
                    "parent_wait_rollback_failed"
                })
            }
        };
        if let Some(code) = cleanup_code {
            result["parent_wait_cleanup"] = json!({"status":"unconfirmed", "code":code});
            if let Some(key) = generated_key {
                result["parent_wait_cleanup"]["retry_key"] = json!(key);
            }
        }
        return Ok(result);
    }

    // Explicit `auto_run=false` on an idle child retains its historical
    // draft-only behavior. All runnable/live delivery paths above converge on
    // SessionMessenger and never rewrite a snapshot to enqueue. The draft's
    // multi-file Session save still needs its own final-commit cancellation
    // fence (#1328); this fast check only avoids work already cancelled here.
    if delivery_gate.is_some_and(bamboo_domain::AdmissionGate::is_cancelled) {
        return Err(ChildSessionError::Execution(
            "SubAgent tool cancelled before child delivery".to_string(),
        ));
    }
    let child = port
        .append_draft_child_message(&parent.id, &child.id, message)
        .await?;

    Ok(draft_message_result(&child, message))
}

fn draft_message_result(child: &Session, message: &str) -> serde_json::Value {
    json!({
        "child_session_id": child.id,
        "status": "pending",
        "auto_run": false,
        "message": message,
        "message_count": child.messages.len(),
        "note": "Follow-up message appended. Use action=run to execute the child session.",
    })
}

async fn release_delivery_wait(
    port: &dyn ChildSessionPort,
    parent: &Session,
    child_id: &str,
    attempt: &ChildDeliveryWaitAttempt,
    armed: bool,
) -> Result<ChildDeliveryWaitOutcome, ChildSessionError> {
    if armed {
        // Persist the negative activation before removal. A failed removal can
        // then be retried across a Host restart without guessing a past outcome.
        port.update_parent_delivery_wait(
            parent,
            child_id,
            attempt,
            ChildDeliveryWaitUpdate::MarkUnreserved,
        )
        .await?;
    }
    port.update_parent_delivery_wait(
        parent,
        child_id,
        attempt,
        ChildDeliveryWaitUpdate::ReleaseUnreserved,
    )
    .await
}

async fn rollback_failed_delivery_wait(
    port: &dyn ChildSessionPort,
    parent: &Session,
    child_id: &str,
    attempt: Option<&ChildDeliveryWaitAttempt>,
    error: ChildSessionError,
) -> ChildSessionError {
    if let Some(attempt) = attempt {
        if let Err(rollback_error) =
            release_delivery_wait(port, parent, child_id, attempt, true).await
        {
            return ChildSessionError::Execution(format!(
                "{error}; parent-wait rollback failed: {rollback_error}"
            ));
        }
    }
    error
}

/// Undo only this child's wait entry when a launch fails after the wait was
/// armed. Keep the original failure visible even if compensation also fails.
pub async fn rollback_failed_wait_launch(
    port: &dyn ChildSessionPort,
    parent_session_id: &str,
    child_session_id: &str,
    error: ChildSessionError,
) -> ChildSessionError {
    match port
        .rollback_parent_wait_for_child(parent_session_id, child_session_id)
        .await
    {
        Ok(()) => error,
        Err(rollback_error) => ChildSessionError::Execution(format!(
            "{error}; parent-wait rollback failed: {rollback_error}"
        )),
    }
}

fn should_route_child_message_through_inbox(is_running: bool, should_auto_run: bool) -> bool {
    is_running || should_auto_run
}

pub fn cancel_child_action<'a>(
    port: &'a dyn ChildSessionPort,
    parent_id: &'a str,
    child_session_id: String,
) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, ChildSessionError>> + Send + 'a>> {
    Box::pin(cancel_child_action_inner(port, parent_id, child_session_id))
}

async fn cancel_child_action_inner(
    port: &dyn ChildSessionPort,
    parent_id: &str,
    child_session_id: String,
) -> Result<serde_json::Value, ChildSessionError> {
    // Keep the lifetime and generation that authorized this cancellation.
    let original = port
        .load_child_for_parent(parent_id, &child_session_id)
        .await?;
    port.cancel_child_run_and_wait(&child_session_id).await?;

    // RELOAD after the wait — writing the pre-wait snapshot would clobber
    // whatever the finishing run persisted (its terminal status AND any
    // messages it appended). And if the child completed naturally while the
    // cancel was in flight, keep that truth instead of mislabeling it.
    let mut child = port
        .load_child_for_parent(parent_id, &child_session_id)
        .await?;
    if child.created_at != original.created_at
        || child.parent_created_at != original.parent_created_at
        || child.child_launch_generation() != original.child_launch_generation()
        || child.host_run_id() != original.host_run_id()
    {
        return Err(ChildSessionError::StopUnconfirmed);
    }
    let latest_status = child.last_run_status().unwrap_or_default();
    if matches!(
        latest_status.as_str(),
        "completed" | "error" | "timeout" | "skipped"
    ) {
        return Ok(json!({
            "child_session_id": child_session_id,
            "status": latest_status,
            "note": "Child reached a natural terminal state while the cancel was in flight; its real outcome was kept.",
        }));
    }
    if latest_status != "cancelled" {
        child.set_last_run_status("cancelled");
        child.set_last_run_error("Cancelled by parent");
        child.synchronize_terminal_runtime_status();
        port.save_child_session(&mut child).await?;
    }
    port.reconcile_cancelled_child_wait(&child).await;
    Ok(json!({
        "child_session_id": child_session_id,
        "status": "cancelled",
    }))
}

pub async fn delete_child_action(
    port: &dyn ChildSessionPort,
    parent_id: &str,
    child_session_id: String,
) -> Result<serde_json::Value, ChildSessionError> {
    // Load child first to get its ID (port.delete_child_session handles cancellation + cleanup)
    let child = port
        .load_child_for_parent(parent_id, &child_session_id)
        .await?;
    let result = port.delete_child_session(parent_id, &child.id).await?;

    if !result.deleted {
        return Err(ChildSessionError::Execution(format!(
            "child session was not deleted: {}",
            child.id
        )));
    }

    Ok(json!({
        "child_session_id": child.id,
        "deleted": true,
        "cancelled_running_child": result.cancelled_running_child,
    }))
}

#[cfg(test)]
mod tree_tests {
    use super::super::ChildSessionEntry;
    use super::assemble_session_tree;
    use std::collections::HashMap;

    fn entry(id: &str, title: &str) -> ChildSessionEntry {
        ChildSessionEntry {
            child_session_id: id.to_string(),
            title: title.to_string(),
            pinned: false,
            message_count: 0,
            updated_at: String::new(),
            last_run_status: Some("completed".to_string()),
            last_run_error: None,
        }
    }

    #[test]
    fn assembles_multi_level_tree() {
        let mut adj: HashMap<String, Vec<ChildSessionEntry>> = HashMap::new();
        adj.insert(
            "root".into(),
            vec![entry("c1", "child 1"), entry("c2", "child 2")],
        );
        adj.insert("c1".into(), vec![entry("g1", "grandchild")]);

        let tree = assemble_session_tree("root", "Root", &adj, 8);
        assert_eq!(tree.session_id, "root");
        assert_eq!(tree.depth, 0);
        assert_eq!(tree.children.len(), 2);
        let c1 = tree.children.iter().find(|n| n.session_id == "c1").unwrap();
        assert_eq!(c1.depth, 1);
        assert_eq!(c1.children.len(), 1);
        assert_eq!(c1.children[0].session_id, "g1");
        assert_eq!(c1.children[0].depth, 2);
        let c2 = tree.children.iter().find(|n| n.session_id == "c2").unwrap();
        assert!(c2.children.is_empty());
    }

    #[test]
    fn depth_cap_stops_descent() {
        let mut adj: HashMap<String, Vec<ChildSessionEntry>> = HashMap::new();
        adj.insert("root".into(), vec![entry("c1", "c1")]);
        adj.insert("c1".into(), vec![entry("g1", "g1")]);
        let tree = assemble_session_tree("root", "Root", &adj, 1);
        assert_eq!(tree.children.len(), 1);
        assert!(
            tree.children[0].children.is_empty(),
            "depth cap stops expansion at depth 1"
        );
    }

    #[test]
    fn cycle_is_broken_by_first_visit_guard() {
        let mut adj: HashMap<String, Vec<ChildSessionEntry>> = HashMap::new();
        adj.insert("a".into(), vec![entry("b", "b")]);
        adj.insert("b".into(), vec![entry("a", "a")]); // cycle a → b → a
        let tree = assemble_session_tree("a", "A", &adj, 100);
        assert_eq!(tree.children.len(), 1);
        let b = &tree.children[0];
        assert_eq!(b.session_id, "b");
        assert_eq!(b.children.len(), 1);
        let a2 = &b.children[0];
        assert_eq!(a2.session_id, "a");
        assert!(a2.children.is_empty(), "cycle must terminate as a leaf");
    }
}

#[cfg(test)]
mod update_model_tests {
    use super::apply_model_ref_override;

    #[test]
    fn model_override_updates_all_session_model_authority() {
        let mut child = bamboo_domain::Session::new("child", "old-model");
        child.model_ref = Some(bamboo_domain::ProviderModelRef::new(
            "old-provider",
            "old-model",
        ));
        child.set_provider_name("old-provider");

        apply_model_ref_override(
            &mut child,
            bamboo_domain::ProviderModelRef::new(" new-provider ", " new-model "),
        )
        .expect("valid model override");

        assert_eq!(child.model, "new-model");
        assert_eq!(child.provider_name().as_deref(), Some("new-provider"));
        assert_eq!(
            child
                .model_ref
                .as_ref()
                .map(|model_ref| model_ref.to_pair()),
            Some(("new-provider", "new-model"))
        );
    }

    #[test]
    fn model_override_rejects_empty_provider_or_model() {
        let mut child = bamboo_domain::Session::new("child", "old-model");
        assert!(apply_model_ref_override(
            &mut child,
            bamboo_domain::ProviderModelRef::new("", "new-model")
        )
        .is_err());
        assert!(apply_model_ref_override(
            &mut child,
            bamboo_domain::ProviderModelRef::new("provider", "  ")
        )
        .is_err());
    }
}

#[cfg(test)]
mod send_message_tests {
    use super::should_route_child_message_through_inbox;

    #[test]
    fn running_auto_run_interrupt_matrix_preserves_idle_draft_contract() {
        for (is_running, auto_run, interrupt_running, expected_inbox) in [
            (false, false, false, false),
            (false, false, true, false),
            (false, true, false, true),
            (false, true, true, true),
            (true, false, false, true),
            (true, false, true, false),
            (true, true, false, true),
            (true, true, true, true),
        ] {
            let effective_running = is_running && !interrupt_running;
            assert_eq!(
                should_route_child_message_through_inbox(effective_running, auto_run),
                expected_inbox,
                "is_running={is_running} auto_run={auto_run} interrupt_running={interrupt_running}"
            );
        }
    }
}
