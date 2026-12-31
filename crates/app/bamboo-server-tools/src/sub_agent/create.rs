use super::*;
use bamboo_domain::{ProjectId, Session};
use bamboo_engine::project_context::{
    ProjectContextResolver, SessionProjectIdentity, WorkspaceSource,
};

struct ChildScope {
    project: Option<ProjectId>,
    workspace: String,
    source: WorkspaceSource,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Launch {
    Idle,
    Background,
    Wait,
}

impl Launch {
    fn requested(auto_run: Option<bool>, wait: Option<bool>) -> Self {
        if !auto_run.unwrap_or(true) {
            Self::Idle
        } else if wait.unwrap_or(false) {
            Self::Wait
        } else {
            Self::Background
        }
    }

    async fn enqueue(
        self,
        sessions: &dyn ChildSessionPort,
        parent: &Session,
        id: &str,
        ctx: &ToolCtx,
        gate: Option<&LaunchGate>,
    ) -> Result<(), ToolError> {
        if self == Self::Idle {
            return Ok(());
        }
        enqueue_child(
            sessions,
            parent,
            id,
            (self == Self::Wait).then_some(ctx.tool_call_id.as_ref()),
            gate,
        )
        .await
    }
}

// The response describes the durable child, which may differ from the
// proposed ID or the requested model on draft replay and resident reuse.
struct PreparedChild {
    id: String,
    model: String,
    model_ref: Option<bamboo_domain::ProviderModelRef>,
    reasoning_effort: Option<ReasoningEffort>,
    packet_counts: Option<serde_json::Value>,
    label_only: bool,
    reused: bool,
    wait: bool,
}

impl PreparedChild {
    fn recorded(child: Session, reused: bool) -> Result<Self, ToolError> {
        let packet_counts = if reused {
            None
        } else {
            child_context_packet_counts(&child)?
        };
        Ok(Self {
            id: child.id,
            model: child.model,
            model_ref: child.model_ref,
            reasoning_effort: child.reasoning_effort,
            packet_counts,
            label_only: false,
            reused,
            wait: false,
        })
    }
}

fn role_is_label_only(child: &Session, role: &str) -> bool {
    // Use the creator's stored decision. Even an unreadable binding counts
    // as present here, and the catalog may have changed since creation.
    !role.is_empty()
        && role != facade::DEFAULT_ROLE
        && child.subagent_type().as_deref() == Some(role)
        && !child_session::named_profile::has_named_profile(child)
}

type Draft<'a> = (
    bamboo_domain::IdleChildDraftCall,
    &'a bamboo_domain::AdmissionGate,
);

impl SubAgentTool {
    async fn child_scope(
        &self,
        parent: &Session,
        workspace: Option<String>,
        recovered_assignment: Option<&Session>,
        compact: bool,
    ) -> Result<ChildScope, ToolError> {
        let parent_project_id = match ProjectContextResolver::session_project_identity(parent) {
            SessionProjectIdentity::Assigned(project_id) => Some(project_id),
            SessionProjectIdentity::Unassigned => None,
            SessionProjectIdentity::Invalid { raw, message } => {
                return Err(ToolError::InvalidArguments(format!(
                    "parent session carries an invalid Project identity '{raw}': {message}"
                )));
            }
        };
        let (workspace, workspace_source) = if let Some(recovered) = recovered_assignment {
            (
                recovered.workspace.clone().unwrap_or_default(),
                WorkspaceSource::Session,
            )
        } else if compact {
            child_session::resolve_shared_child_workspace(self.sessions.as_ref(), parent)
                .await
                .map_err(tool_error_from_child_session)?
        } else {
            // workspace is optional: default to the parent's workspace.
            let explicit_workspace = workspace
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty());
            let workspace_was_explicit = explicit_workspace.is_some();
            let parent_workspace_is_project_default = parent
                .metadata
                .get(bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY)
                .map(String::as_str)
                == Some(WorkspaceSource::ProjectDefault.as_str());
            let requested_workspace = explicit_workspace
                .or_else(|| {
                    (!parent_workspace_is_project_default)
                        .then(|| parent.workspace.clone())
                        .flatten()
                })
                .unwrap_or_default();
            let workspace_source = if workspace_was_explicit {
                WorkspaceSource::Explicit
            } else if parent_workspace_is_project_default
                || (requested_workspace.is_empty() && parent_project_id.is_some())
            {
                WorkspaceSource::ProjectDefault
            } else {
                // A Project default was already handled above.
                WorkspaceSource::Session
            };
            // This must precede resident lookup/cancellation and every
            // child/session mutation. Reused residents bypass
            // `create_child_action`, while new children and guardians use
            // it as a second fail-closed boundary.
            let workspace = self
                .sessions
                .validate_child_workspace(parent_project_id.as_ref(), &requested_workspace)
                .await
                .map_err(tool_error_from_child_session)?;

            (workspace, workspace_source)
        };

        Ok(ChildScope {
            project: parent_project_id,
            workspace,
            source: workspace_source,
        })
    }

    // Cancellation consumes the admission gate. Once the previous run is
    // stopped, the owning task must finish delivery even if the caller leaves.
    async fn prepare_resident<'a>(
        &self,
        parent: &Session,
        existing_id: &str,
        scope: &ChildScope,
        mut resident_delivery_gate: Option<&'a LaunchGate>,
    ) -> Result<Option<&'a LaunchGate>, ToolError> {
        // A resident is stable Project identity. A root may
        // have been explicitly reassigned since this resident
        // was created; never silently pull the old child across
        // that boundary. This check precedes cancellation and
        // every child/session mutation.
        let mut child = self
            .sessions
            .load_child_for_parent(&parent.id, existing_id)
            .await
            .map_err(tool_error_from_child_session)?;
        require_resident_project_identity(scope.project.as_ref(), &child)?;
        self.sessions
            .validate_child_model(&child)
            .await
            .map_err(tool_error_from_child_session)?;

        // A resident processes tasks serially. If it is still running
        // a previous task, stop it first: otherwise `reset` would
        // truncate the session while the runner writes back (a
        // corrupting race + a possible duplicate spawn job), and
        // `accumulate` would queue a message into a run that may end
        // before picking it up (the task would never execute). After
        // cancel the resident is idle, so both paths apply cleanly.
        if self.sessions.is_child_running(existing_id).await {
            if let Some(gate) = resident_delivery_gate {
                match gate
                    .0
                    .commit(|| Ok::<(), std::convert::Infallible>(()))
                    .unwrap_or_else(|never| match never {})
                {
                    bamboo_domain::AdmissionCommit::Cancelled => {
                        return Err(tool_error_from_child_session(cancelled_launch_error()));
                    }
                    bamboo_domain::AdmissionCommit::Committed(())
                    | bamboo_domain::AdmissionCommit::AlreadyCommitted => {}
                }
            }
            // Stopping the old run is the first irreversible
            // effect. The detached owner must finish delivery,
            // and this spent gate cannot guard another queue
            // or Inbox admission.
            resident_delivery_gate = None;
            self.sessions
                .cancel_child_run_and_wait(existing_id)
                .await
                .map_err(tool_error_from_child_session)?;
            child = self
                .sessions
                .load_child_for_parent(&parent.id, existing_id)
                .await
                .map_err(tool_error_from_child_session)?;
            require_resident_project_identity(scope.project.as_ref(), &child)?;
        }
        // #74: re-seed the reused resident's posture from the LIVE
        // parent. The resident-reuse path bypasses
        // `create_child_action` (which seeds `bypass_permissions` /
        // `no_human_approver` on the child's first run), so without
        // this a resident created under one posture keeps a stale
        // flag when reused under another (e.g. parent flipped from
        // headless to interactive, or toggled bypass). Mirror BOTH
        // flags so the reused resident matches the current parent.
        let (permission_audit, parent_no_human) = resident_reuse_posture(parent);
        // Commit posture + the newly requested, already
        // authorized workspace before publishing runtime state
        // or enqueueing the next resident task.
        self.sessions
            .save_resident_reuse_state(
                &mut child,
                &scope.workspace,
                scope.source,
                permission_audit,
                parent_no_human,
            )
            .await
            .map_err(tool_error_from_child_session)?;

        Ok(resident_delivery_gate)
    }

    async fn create_fresh(
        &self,
        parent: &Session,
        input: CreateChildInput,
        call: &CreateContext<'_>,
        draft_call: Option<Draft<'_>>,
        launch: Launch,
    ) -> Result<PreparedChild, ToolError> {
        let fresh_role = (call.compact && input.lifecycle.is_none() && draft_call.is_none())
            .then(|| input.subagent_type.clone());
        let result = if call.compact {
            let sessions = self.sessions.as_ref();
            match call.launch_gate.and_then(|gate| gate.1.as_deref()).cloned() {
                Some(source) => {
                    Box::pin(child_session::create_briefed_child_action(
                        sessions, input, source,
                    ))
                    .await
                }
                None => Box::pin(child_session::create_shared_child_action(sessions, input)).await,
            }
            .map_err(|error| match error {
                ChildSessionError::ModelNotAdmitted(_) => {
                    ToolError::InvalidArguments(facade::MODEL_NOT_ADMITTED_ERROR.into())
                }
                other => tool_error_from_child_session(other),
            })
        } else if let Some((call, admission)) = draft_call {
            let sessions = self.sessions.clone();
            let admission = admission.clone();
            tokio::spawn(async move {
                child_session::create_idle_child_draft_action(
                    sessions.as_ref(),
                    input,
                    &call,
                    &admission,
                )
                .await
            })
            .await
            .map_err(|error| {
                ToolError::Execution(format!("SubAgent idle draft owner failed: {error}"))
            })?
            .map_err(tool_error_from_child_session)
        } else {
            Box::pin(child_session::create_child_action(
                self.sessions.as_ref(),
                input,
            ))
            .await
            .map_err(tool_error_from_child_session)
        }?;
        let child_id = result.child_session_id;

        let child = self
            .sessions
            .load_child_for_parent(&parent.id, &child_id)
            .await
            .map_err(tool_error_from_child_session)?;
        let label_only = fresh_role.is_some_and(|role| role_is_label_only(&child, &role));
        let mut prepared = PreparedChild::recorded(child, false)?;
        prepared.label_only = label_only;
        prepared.id = child_id;
        prepared.wait = launch == Launch::Wait;
        // Make completion reconciliation possible before a very short job runs.
        self.sessions.ensure_child_indexed(&prepared.id).await;
        launch
            .enqueue(
                self.sessions.as_ref(),
                parent,
                &prepared.id,
                call.ctx,
                call.launch_gate,
            )
            .await?;
        Ok(prepared)
    }

    pub(super) async fn create(
        &self,
        parent: &Session,
        request: CreateRequest,
        call: CreateContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        let CreateContext {
            ctx,
            parent_session_id,
            launch_gate,
            compact,
            ref draft_request,
        } = call;
        let CreateRequest {
            title,
            description,
            responsibility,
            prompt,
            subagent_type,
            workspace,
            auto_run,
            wait,
            reasoning_effort,
            model,
            lifecycle,
            name,
            context,
            fork_last_messages,
            context_packet,
            write_paths,
            max_total_secs,
        } = request;
        if write_paths.is_some() && !compact {
            return Err(ToolError::invalid_arguments(
                "Use a new compact chat for write_paths",
            ));
        }
        if let Some(packet) = &context_packet {
            packet.validate().map_err(ToolError::invalid_arguments)?;
            if lifecycle.as_deref().is_some_and(|value| value != "oneshot")
                || name.is_some()
                || context.is_some()
                || fork_last_messages.unwrap_or_default() > 0
            {
                return Err(ToolError::invalid_arguments(
                    "required_child_context_unsupported: fresh one-shot only",
                ));
            }
        }
        // Resident reuse bypasses the creator, so it shares the same
        // Host policy and canonical parent validation here.
        let parent = child_session::validate_spawn_parent(self.sessions.as_ref(), parent)
            .await
            .map_err(tool_error_from_child_session)?;
        let draft_call = draft_request
            .as_ref()
            .map(|(message_id, request, admission)| {
                if ctx
                    .executing_caller_for(&parent.id)
                    .is_some_and(|caller| !caller.matches_session(&parent))
                {
                    return Err(ToolError::execution("idle Child draft parent changed"));
                }
                let call = bamboo_domain::IdleChildDraftCall::new(
                    &parent,
                    message_id,
                    &ctx.tool_call_id,
                    request,
                )
                .map_err(ToolError::invalid_arguments)?;
                Ok((call, *admission))
            })
            .transpose()?;
        let title = normalize_title(title, description)?;
        let responsibility = normalize_required_text(responsibility, "responsibility")?;
        let prompt = if compact {
            if prompt.trim().is_empty() {
                return Err(ToolError::invalid_arguments("message must be non-empty"));
            }
            prompt
        } else {
            normalize_required_text(Some(prompt), "prompt")?
        };
        // Known catalog names are applied by the canonical creator.
        // Unknown names retain the old routing/display label.
        let subagent_type = subagent_type
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| facade::DEFAULT_ROLE.to_string());
        let is_resident = lifecycle.as_deref().map(str::trim) == Some("resident");
        let resident_name = is_resident.then(|| {
            name.as_deref()
                .and_then(bamboo_domain::trim_nonempty_owned)
                .unwrap_or_else(|| subagent_type.clone())
        });
        let recorded_resident = match (&draft_call, &resident_name) {
            (Some((call, _)), Some(_)) => self
                .sessions
                .recorded_resident_idle_assignment_target(call)
                .await
                .map_err(tool_error_from_child_session)?,
            _ => None,
        };
        // A published call can be reconciled even after the workspace
        // or model from its original request is no longer available.
        let recovered_assignment = match (&draft_call, &recorded_resident, &resident_name) {
            (Some((call, admission)), Some(id), Some(name)) => self
                .sessions
                .commit_or_read_resident_idle_assignment(call, admission, id, name, None)
                .await
                .map_err(tool_error_from_child_session)?,
            _ => None,
        };
        if recovered_assignment.is_none()
            && (lifecycle.as_deref() == Some("resident") || name.is_some())
            && self
                .sessions
                .resolve_named_profile(&parent, &subagent_type)
                .await
                .map_err(tool_error_from_child_session)?
                .is_some()
        {
            return Err(ToolError::invalid_arguments(
                "named_profile_requires_fresh_local_child",
            ));
        }

        let scope = self
            .child_scope(&parent, workspace, recovered_assignment.as_ref(), compact)
            .await?;
        if recovered_assignment.is_none() && parent.model.trim().is_empty() {
            return Err(ToolError::execution("parent session model is empty"));
        }

        let launch = Launch::requested(auto_run, wait);
        let should_auto_run = launch != Launch::Idle;
        let requested_wait = launch == Launch::Wait;
        // Resident routing: `lifecycle="resident"` reuses the existing
        // resident agent of the same `name` in this root tree (one stable
        // agent/entry for recurring work) instead of minting a new child.
        // `reset` (default) replaces the resident's task and reruns it;
        // `accumulate` appends the task to its history. The FIRST resident
        // create (none found yet) falls through to a normal create tagged
        // as resident.
        let resident_context = context
            .as_deref()
            .map(str::trim)
            .filter(|c| matches!(*c, "reset" | "accumulate"))
            .unwrap_or("reset")
            .to_string();
        let existing_resident = match (recorded_resident, resident_name.as_deref()) {
            (Some(id), _) => Some(id),
            (None, Some(name)) => self.sessions.find_resident_child(&parent.id, name).await,
            (None, None) => None,
        };

        // Resolve the exact receipt after the name lookup so a
        // concurrent original call cannot be mistaken for reuse.
        let replayed_draft = if let Some((call, admission)) = &draft_call {
            self.sessions
                .commit_or_read_idle_child_draft(call, None, admission)
                .await
                .map_err(tool_error_from_child_session)?
        } else {
            None
        };
        let draft_reconciled = replayed_draft.is_some();
        let resident_background = existing_resident
            .as_ref()
            .and(fork_last_messages)
            .filter(|n| *n > 0)
            .and_then(|n| child_session::render_forked_parent_context(&parent, n));
        let idle_reassignment = match (
            recovered_assignment,
            &draft_call,
            &existing_resident,
            &resident_name,
        ) {
            (Some(child), _, _, _) => Some(child),
            (None, Some((call, admission)), Some(id), Some(name)) if !draft_reconciled => {
                use child_session::{ChildSessionUpdate, ResidentIdleAssignment, ResidentIdleTask};
                let task = if resident_context == "accumulate" {
                    ResidentIdleTask::Accumulate(
                        child_session::format_child_assignment_with_background(
                            &title,
                            &responsibility,
                            &subagent_type,
                            &prompt,
                            resident_background.as_deref(),
                        ),
                    )
                } else {
                    ResidentIdleTask::Reset(ChildSessionUpdate {
                        title: Some(title.clone()),
                        responsibility: Some(responsibility.clone()),
                        prompt: Some(prompt.clone()),
                        subagent_type: Some(subagent_type.clone()),
                        reset_after_update: Some(true),
                        model_ref_override: None,
                        reasoning_effort,
                        assignment_background: resident_background.clone(),
                        auto_run: false,
                    })
                };
                let (permission_audit, no_human_approver) = resident_reuse_posture(&parent);
                self.sessions
                    .commit_or_read_resident_idle_assignment(
                        call,
                        admission,
                        id,
                        name,
                        Some(ResidentIdleAssignment {
                            workspace: scope.workspace.clone(),
                            workspace_source: scope.source,
                            permission_audit,
                            no_human_approver,
                            task,
                        }),
                    )
                    .await
                    .map_err(tool_error_from_child_session)?
            }
            _ => None,
        };

        let draft_observed_status = replayed_draft
            .as_ref()
            .or(idle_reassignment.as_ref())
            .and_then(bamboo_domain::Session::last_run_status);

        let prepared = if let Some(child) = replayed_draft {
            PreparedChild::recorded(child, false)?
        } else if let Some(child) = idle_reassignment {
            PreparedChild::recorded(child, true)?
        } else if let Some(existing_id) = existing_resident {
            let resident_delivery_gate = self
                .prepare_resident(
                    &parent,
                    &existing_id,
                    &scope,
                    if should_auto_run { launch_gate } else { None },
                )
                .await?;
            // Reuse: reset => update (truncate + new task) then rerun;
            // accumulate => send the task as a new message (auto-runs).
            // A requested context fork is rendered for this task
            // frame only. It never enters `assignment_prompt`
            // metadata, so later resident reuse cannot compound it.
            let wait_armed = if resident_context == "accumulate" {
                let assignment = child_session::format_child_assignment_with_background(
                    &title,
                    &responsibility,
                    &subagent_type,
                    &prompt,
                    resident_background.as_deref(),
                );
                let delivery = child_session::send_message_to_child_action_with_gate(
                    self.sessions.as_ref(),
                    &parent,
                    existing_id.clone(),
                    assignment,
                    Some(should_auto_run),
                    Some(false),
                    Some(ctx.tool_call_id.as_ref()),
                    requested_wait,
                    resident_delivery_gate.map(|gate| &gate.0),
                )
                .await
                .map_err(tool_error_from_child_session)?;
                if delivery.get("parent_wait_cleanup").is_some() {
                    return tool_result(delivery);
                }
                if !requested_wait {
                    false
                } else {
                    match delivery.get("status").and_then(|status| status.as_str()) {
                        Some("queued") => {
                            delivery["parent_wait_registered"].as_bool() != Some(false)
                        }
                        Some("message_queued") => {
                            let current = self
                                .sessions
                                .load_parent_session(&parent.id)
                                .await
                                .map_err(tool_error_from_child_session)?;
                            tracks_child(&current, &existing_id)
                        }
                        _ => false,
                    }
                }
            } else {
                child_session::update_child_action_with_background(
                    self.sessions.as_ref(),
                    &parent.id,
                    existing_id.clone(),
                    Some(title.clone()),
                    Some(responsibility.clone()),
                    Some(prompt.clone()),
                    Some(subagent_type.clone()),
                    Some(true),
                    None,
                    reasoning_effort,
                    resident_background,
                    should_auto_run,
                )
                .await
                .map_err(tool_error_from_child_session)?;

                launch
                    .enqueue(
                        self.sessions.as_ref(),
                        &parent,
                        &existing_id,
                        ctx,
                        resident_delivery_gate,
                    )
                    .await?;
                requested_wait
            };
            let (model, model_ref, child_reasoning_effort) = self
                .sessions
                .load_child_for_parent(&parent.id, &existing_id)
                .await
                .map(|child| (child.model, child.model_ref, child.reasoning_effort))
                .unwrap_or_default();

            PreparedChild {
                id: existing_id,
                model,
                model_ref,
                reasoning_effort: child_reasoning_effort,
                reused: true,
                wait: wait_armed,
                packet_counts: None,
                label_only: false,
            }
        } else {
            let child_id = draft_call.as_ref().map_or_else(
                || Uuid::new_v4().to_string(),
                |(call, _)| call.child_id().to_owned(),
            );
            // Model precedence: explicit `model` arg > per-subagent_type
            // routing (resolver) > engine defaults (None).
            let model_ref_override = match model.as_deref().and_then(bamboo_domain::trim_nonempty) {
                Some(spec) => Some(parse_model_spec(
                    spec,
                    &parent,
                    self.catalog.as_ref().map(|c| c.default_provider()),
                )?),
                None => self.resolver.resolve_subagent_model(&subagent_type).await,
            };
            let model_override = model_ref_override
                .as_ref()
                .map(|model_ref| model_ref.model.clone());
            let effective_reasoning_effort = reasoning_effort.or_else(|| {
                model_ref_override
                    .as_ref()
                    .and_then(|model_ref| model_ref.reasoning_effort)
            });
            let mut runtime_metadata = self.resolver.resolve_runtime_metadata(&subagent_type).await;
            if let Some(seconds) = max_total_secs {
                runtime_metadata.insert(
                    bamboo_orchestration::work_lifetime::REQUESTED_CHILD_TOTAL_SECS.into(),
                    seconds.to_string(),
                );
            }
            if let Some(paths) = write_paths {
                runtime_metadata.insert(
                    bamboo_orchestration::write_scope::KEY.into(),
                    json!(paths).to_string(),
                );
            }
            if model
                .as_deref()
                .is_some_and(|model| !model.trim().is_empty())
            {
                runtime_metadata.insert(
                    child_session::named_profile::PROFILE_EXPLICIT_MODEL_KEY.into(),
                    "true".into(),
                );
            }
            if let Some(packet) = &context_packet {
                runtime_metadata.insert(
                    bamboo_domain::CHILD_PACKET_INPUT_KEY.into(),
                    serde_json::to_string(packet).map_err(|_| {
                        ToolError::InvalidArguments(
                            bamboo_domain::ChildContextPacketError::Invalid.to_string(),
                        )
                    })?,
                );
            }
            let input = CreateChildInput {
                parent_session: parent.clone(),
                child_id,
                title: title.clone(),
                responsibility: responsibility.clone(),
                assignment_prompt: prompt.clone(),
                subagent_type: subagent_type.clone(),
                workspace: scope.workspace,
                workspace_source: scope.source,
                model_override,
                model_ref_override,
                runtime_metadata,
                read_only: false,
                // Both synchronous and background launches use
                // the same guarded admission after this save.
                auto_run: false,
                reasoning_effort: effective_reasoning_effort,
                lifecycle: resident_name.as_ref().map(|_| "resident".to_string()),
                resident_name: resident_name.clone(),
                resident_context: resident_name.as_ref().map(|_| resident_context.clone()),
                disabled_tools: None,
                // Phase 3: model-controllable context fork — carry
                // the last N parent messages into the child's brief.
                context_fork: fork_last_messages.filter(|n| *n > 0),
            };

            self.create_fresh(&parent, input, &call, draft_call, launch)
                .await?
        };

        let PreparedChild {
            id: child_session_id,
            model: child_model,
            model_ref: child_model_ref,
            reused,
            reasoning_effort: child_reasoning_effort,
            wait: should_wait,
            packet_counts,
            label_only,
        } = prepared;
        // Synchronous launches were indexed before enqueue; retain the
        // original best-effort indexing for background creations too.
        self.sessions.ensure_child_indexed(&child_session_id).await;

        ctx.emit_tool_token(if reused {
            format!("Reused resident agent: {child_session_id}")
        } else if draft_reconciled {
            format!("Recovered existing Child draft {child_session_id}")
        } else {
            format!("Spawned child session: {child_session_id}")
        })
        .await;

        // `wait=true` preserves the legacy one-shot behavior: register a
        // wait for THIS child and suspend now. Default (`wait=false`) runs
        // the child in the background and returns immediately, so the
        // parent can keep spawning; it suspends later via `action=wait`.
        let status = if !should_auto_run {
            "created"
        } else if should_wait {
            "queued"
        } else {
            "running_in_background"
        };
        let note = if draft_reconciled {
            "The original Child creation is already recorded. Use get to inspect its current state."
        } else if should_wait {
            "Child session queued (typically 30-120 seconds); the parent is suspended until it finishes. Use send_message (not create) to correct a child in place."
        } else if should_auto_run {
            "Child session is running in the background (typically 30-120 seconds). Spawn any other children you need, then call action=wait once. Each completion wakes you to process its result while unfinished children remain tracked. Use send_message to correct a child in place."
        } else {
            "Child session created (not started). Use action=run to start it. Use send_message (not create) to correct a child in place."
        };
        let mut payload = json!({
            "title": title.clone(),
            "description": title,
            "responsibility": responsibility,
            "prompt": prompt,
            "subagent_type": subagent_type,
            "child_session_id": child_session_id,
            "parent_session_id": parent_session_id,
            "model": child_model,
            "model_ref": child_model_ref,
            "reasoning_effort": child_reasoning_effort.map(|effort| effort.as_str()),
            "status": status,
            "lifecycle": resident_name.as_ref().map(|_| "resident"),
            "resident_name": resident_name.clone(),
            "reused": reused,
            "context_packet": packet_counts,
            "note": note,
        });
        if let Some(status) = draft_observed_status {
            payload["observed_status"] = json!(status);
        }
        if label_only {
            payload["named_profile_applied"] = json!(false);
        }
        if should_wait {
            waiting_for_children_tool_result(payload)
        } else {
            tool_result(payload)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn label_only_requires_the_recorded_role_and_no_binding() {
        let parent = Session::new("parent", "model");
        let mut child = Session::new_child_of("child", &parent, "model", "task");
        assert!(!role_is_label_only(&child, "auditor"));
        child.set_subagent_type("worker");
        assert!(!role_is_label_only(&child, "worker"));
        assert!(!role_is_label_only(&child, "auditor"));
        child.set_subagent_type("auditor");
        assert!(role_is_label_only(&child, "auditor"));
        child.metadata.insert(
            child_session::named_profile::NAMED_PROFILE_BINDING_KEY.into(),
            "unreadable".into(),
        );
        assert!(!role_is_label_only(&child, "auditor"));
    }

    #[test]
    fn launch_defaults_and_parent_lock_are_independent_for_residents() {
        let mut ctx = ToolCtx::none("tool");
        ctx.session_id = Some("parent".into());
        for auto_run in [None, Some(true), Some(false)] {
            for wait in [None, Some(true), Some(false)] {
                for lifecycle in [None, Some("oneshot"), Some("resident")] {
                    // No action tag is the legacy create form.
                    let mut args = json!({"prompt":"task"});
                    if let Some(value) = auto_run {
                        args["auto_run"] = json!(value);
                    }
                    if let Some(value) = wait {
                        args["wait"] = json!(value);
                    }
                    if let Some(value) = lifecycle {
                        args["lifecycle"] = json!(value);
                    }
                    let call = parse_subagent_invocation(args, &ctx).unwrap();
                    let SubAgentArgs::Create(request) = &call.parsed else {
                        panic!("unexpected action")
                    };
                    let expected = match (auto_run, wait) {
                        (Some(false), _) => Launch::Idle,
                        (_, Some(true)) => Launch::Wait,
                        _ => Launch::Background,
                    };
                    assert_eq!(Launch::requested(request.auto_run, request.wait), expected);
                    assert_eq!(
                        call.parsed.serializes_launch(),
                        match expected {
                            Launch::Idle => false,
                            Launch::Wait => true,
                            Launch::Background => lifecycle == Some("resident"),
                        }
                    );
                }
            }
        }
    }

    #[test]
    fn inspection_preserves_present_null_selectors_and_exact_report_arguments() {
        let mut ctx = ToolCtx::none("tool");
        ctx.session_id = Some("parent".into());
        for view in [
            "overview",
            "messages",
            "result_binding",
            "typed_result",
            "full_result",
        ] {
            let args = json!({"action":"get","child_session_id":"child","view":view,
                            "expected_child_created_at":null,"limit":2,"cursor":"next"});
            let call = parse_subagent_invocation(args.clone(), &ctx).unwrap();
            assert!(call.has_result_selectors);
            let SubAgentArgs::Get(get) = call.parsed else {
                panic!("unexpected action")
            };
            assert_eq!(get.limit, Some(2));
            assert_eq!(get.cursor.as_deref(), Some("next"));
            assert_eq!(get.expected_child_created_at, None);
            assert_eq!(
                call.report_args,
                (!matches!(view, "overview" | "messages")).then_some(args)
            );
        }
    }
}
