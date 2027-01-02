//! Reload under the session lock. The earlier preview is never the source
//! of truth for permissions, workspace, or queued Root history.
use super::*;
use crate::handlers::agent::paced_loop;
use bamboo_domain::{Message, Session};
use bamboo_engine::session_app::{
    chat::prepare_chat_turn_from_authoritative_session_with_workspace_policy,
    errors::ChatError,
    types::{ChatTurnInput, ChatWorkspaceFallbackPolicy},
};
use preview::Preview;

pub(super) type Runners = std::collections::HashMap<String, crate::app_state::AgentRunner>;
pub(super) type RunnerGuard = tokio::sync::OwnedRwLockReadGuard<Runners>;

pub(super) struct Prepared {
    pub(super) session: Session,
    pub(super) checkpoint: Checkpoint,
    pub(super) config: bamboo_config::Config,
    pub(super) workspace_source: &'static str,
    pub(super) retire_workflow: bool,
    pub(super) source_scope_guard: Option<RunnerGuard>,
    pub(super) session_was_created: bool,
    pub(super) goal_command: Option<GoalCommand>,
    pub(super) loop_prompt: bool,
    pub(super) queued_delegation: Option<bool>,
    pub(super) failed_turn: Option<bamboo_engine::config::FailedTurn>,
}

// The same fields must be withheld on the initial save and restored after
// hook denial. Other hook mutations intentionally survive a denied request.
pub(super) struct Checkpoint {
    workflow: WorkflowMetadataCheckpoint,
    authority: RootToolAuthorityCheckpoint,
    pub(super) root_input_messages: Option<Vec<Message>>,
}

impl Checkpoint {
    pub(super) fn restore(&self, session: &mut Session) {
        self.workflow.restore(session);
        self.authority.restore(session);
        if let Some(messages) = &self.root_input_messages {
            session.messages = messages.clone();
        }
    }
}

fn has_workflow_authority(session: &Session) -> bool {
    let metadata = &session.metadata;
    metadata.contains_key(bamboo_skills::WORKFLOW_SELECTION_METADATA_KEY)
        || metadata
            .get(bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY)
            .is_some_and(|raw| {
                serde_json::from_str::<bamboo_skills::ActiveWorkflow>(raw)
                    .map(|workflow| {
                        workflow.status != bamboo_skills::WorkflowActivationStatus::Deactivated
                    })
                    .unwrap_or(true)
            })
        || metadata.contains_key(bamboo_skills::ACTIVE_WORKFLOW_SNAPSHOT_METADATA_KEY)
        || metadata.contains_key(bamboo_skills::runtime_metadata::SKILL_RUNTIME_PINNED_SNAPSHOT_KEY)
}

fn preparation_error(session_id: &str, error: ChatError) -> HttpResponse {
    use bamboo_domain::RootToolAuthorityError;
    match error {
        ChatError::InvalidWorkflowSelection(error) => json_error(StatusCode::BAD_REQUEST, error),
        ChatError::RootToolAuthority(error) => {
            let (status, code) = match error {
                RootToolAuthorityError::NotRoot => {
                    (StatusCode::BAD_REQUEST, "root_orchestration_requires_root")
                }
                RootToolAuthorityError::LegacyPlanActive
                | RootToolAuthorityError::WorkflowSelected => {
                    (StatusCode::CONFLICT, "root_orchestration_incompatible_mode")
                }
                RootToolAuthorityError::RevisionOverflow
                | RootToolAuthorityError::StaleSnapshot => (
                    StatusCode::CONFLICT,
                    "root_orchestration_authority_conflict",
                ),
            };
            HttpResponse::build(status).json(crate::error::api_error_body!(
                code,
                error.to_string(),
                "session_id": session_id,
            ))
        }

        ChatError::InvalidProjectIdentity { raw, message } => {
            preview::invalid_identity(session_id, &raw, &message)
        }
        ChatError::ProjectIdentityConflict { expected, actual } => {
            HttpResponse::Conflict().json(crate::error::api_error_body!(
                "session_project_changed",
                "Session Project membership changed while preparing chat",
                "session_id": session_id,
                "expected_project_id": expected,
                "actual_project_id": actual,
            ))
        }
        error => {
            tracing::error!("Chat turn preparation failed: {error}");
            json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to prepare chat: {error}"),
            )
        }
    }
}

impl Chat<'_> {
    pub(super) fn busy(&self, runners: &Runners) -> bool {
        let Chat {
            state, session_id, ..
        } = *self;
        let runner_is_active = workflow_runner_is_active(runners.get(session_id));
        let startup_is_active = crate::handlers::agent::events::execute_startup_is_in_flight(
            state.as_ref(),
            session_id,
        );

        runner_is_active || startup_is_active
    }

    pub(super) fn conflict(&self, loop_prompt: bool) -> HttpResponse {
        if loop_prompt {
            paced_loop::busy_chat_response()
        } else {
            workflow_activation_running_conflict_response(self.session_id)
        }
    }

    fn check_preconditions(
        &self,
        session: Option<&Session>,
        loop_prompt: bool,
    ) -> ResponseResult<()> {
        let Chat {
            session_id,
            http_request,
            req,
            delivery,
            ..
        } = *self;
        if let Some(birth) = http_request.headers().get("Bamboo-Session-Created-At") {
            let birth = birth
                .to_str()
                .ok()
                .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok());
            if !session.is_some_and(|session| birth.is_some_and(|v| session.created_at == v)) {
                return Err(Box::new(json_error(
                    StatusCode::CONFLICT,
                    "The selected session lifetime changed before input admission",
                )));
            }
        }
        if let Some(mode) = req.expected_root_mode.as_ref() {
            if session.is_none_or(|session| !mode.matches_session(session)) {
                return Err(Box::new(ingress::root_chat_mode_conflict(session_id)));
            }
        }
        if delivery
            .task_retry()
            .is_some_and(|retry| session.is_none_or(|session| !retry.matches(session)))
        {
            return Err(Box::new(ingress::task_retry_conflict()));
        }
        if loop_prompt {
            let Some(existing) = session else {
                return Err(Box::new(json_error(
                    StatusCode::NOT_FOUND,
                    "Session not found",
                )));
            };
            paced_loop::validate_natural_session(existing)?;
        }
        // An existing Root changes tool authority through the recoverable
        // mode-only operation. Keeping an unfenced inline path would allow a late
        // chat POST to undo a recovery result after the client has read detail.
        if let Some(response) =
            session.and_then(crate::handlers::agent::sessions::SessionSummary::execution_conflict)
        {
            return Err(Box::new(response));
        }

        Ok(())
    }

    fn workspace_source(
        &self,
        input: &mut ChatTurnInput,
        authoritative_session: Option<&Session>,
    ) -> ResponseResult<&'static str> {
        let req = self.req;
        let authoritative_workspace_present = authoritative_session
            .and_then(crate::project_context::session_workspace_override)
            .is_some();
        if req.project_id.is_none() {
            use bamboo_engine::project_context::{ProjectContextResolver, SessionProjectIdentity};
            input.project_id = authoritative_session.and_then(|session| {
                match ProjectContextResolver::session_project_identity(session) {
                    SessionProjectIdentity::Assigned(id) => Some(id),
                    SessionProjectIdentity::Unassigned | SessionProjectIdentity::Invalid { .. } => {
                        None
                    }
                }
            });
        }
        input.workspace_path = req
            .workspace_path
            .as_deref()
            .map(|requested| self.explicit_workspace(input.project_id.as_ref(), requested))
            .transpose()?;
        Ok(if req.workspace_path.is_some() {
            "request"
        } else if authoritative_workspace_present {
            "session"
        } else if input.project_id.is_some() {
            "project_default"
        } else if input.default_workspace_path.is_some() {
            "configured_default"
        } else {
            "session_fallback"
        })
    }

    // A plain follow-up must not revoke a live Native Source before its input
    // is admitted. Compare after Project-default resolution, before the first
    // save or hook. Idle legacy paths may still be repaired without resolving
    // the unavailable old directory.

    async fn guard_scope_change(
        &self,
        session: &Session,
        previous: Option<(Option<String>, Option<String>)>,
    ) -> ResponseResult<Option<RunnerGuard>> {
        let Chat {
            state, session_id, ..
        } = *self;
        let Some((workspace, project)) = previous else {
            return Ok(None);
        };
        if workspace == session.workspace_path_meta() && project == session.project_id_meta() {
            return Ok(None);
        }
        let runners = state.agent_runners.clone().read_owned().await;
        let active = workflow_runner_is_active(runners.get(session_id))
            || state.workflow_runs.scope_change_is_blocked(session_id)
            || crate::handlers::agent::events::execute_startup_is_in_flight(
                state.as_ref(),
                session_id,
            );
        if active {
            let same_workspace = workspace
                .as_deref()
                .map(std::fs::canonicalize)
                .transpose()
                .ok()
                .zip(crate::skill_runtime::workspace_identity(session).ok())
                .is_some_and(|(before, after)| before == after);
            if project != session.project_id_meta() || !same_workspace {
                return Err(Box::new(HttpResponse::Conflict().json(
                    crate::error::api_error_body!(
                        "session_project_running_conflict",
                        "A running or starting session cannot change Project or Workspace",
                        "session_id": session_id,
                    ),
                )));
            }
        }
        // The session lock excludes HTTP startup. Retain the runners read
        // guard through the owned commit to exclude other reservations
        // between this check and publication, including caller disconnect.

        Ok(Some(runners))
    }

    pub(super) async fn prepare(
        &self,
        preview: Preview,
        _lock: &bamboo_storage::session_merge::SessionLockGuard,
    ) -> ResponseResult<Prepared> {
        let Chat {
            state,
            req,
            session_id,
            delivery,
            ..
        } = *self;
        let Preview {
            mut input,
            config: config_snapshot,
            defaults,
            global_default_prompt,
            session_fallback_path,
            goal_command,
            loop_prompt,
        } = preview;
        #[cfg(test)]
        let barrier = self.barrier;
        // Reject an already-running session before doing catalog or hook work. A
        // second check immediately before publication below closes the race with a
        // reservation that appears while this request is being prepared.

        if req.workflow_selection.is_some() || loop_prompt {
            let runners = state.agent_runners.read().await;
            if self.busy(&runners) {
                return Err(self.conflict(loop_prompt).into());
            }
        }
        #[cfg(test)]
        let finish_reload = begin(barrier, Phase::Reload);
        let authoritative_session = match state.persistence.storage().load_session(session_id).await
        {
            Ok(session) => session,
            Err(error) => {
                tracing::error!(%error, "failed to load authoritative chat session");
                return Err(Box::new(json_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Failed to load authoritative chat session",
                )));
            }
        };
        #[cfg(test)]
        finish_reload();

        self.check_preconditions(authoritative_session.as_ref(), loop_prompt)?;
        if let (Some(session), Some(mode)) = (&authoritative_session, &req.expected_root_mode) {
            // An accepted input can change its own Team precondition. Recover
            // its receipt before saving any new chat settings. The ID alone
            // never authorizes a replay: Inbox verifies the content and intent.
            if mode.root_orchestration_prompt.is_some() && session.accepts_queued_root_delegation()
            {
                if let Some(receipt) = Box::pin(ingress::replay_team_input(
                    state,
                    session,
                    req,
                    self.http_request,
                    &config_snapshot,
                ))
                .await?
                {
                    return Err(Box::new(created_chat_response(
                        session.id.clone(),
                        Some(&receipt),
                        true,
                        Some(session.created_at),
                        None,
                    )));
                }
            }
            if !mode.matches_publication(session) {
                return Err(Box::new(ingress::root_chat_mode_conflict(session_id)));
            }
        }
        let existing_root = authoritative_session.as_ref().is_some_and(|session| {
            session.kind == bamboo_domain::SessionKind::Root && session.parent_session_id.is_none()
        });
        let existing_ordinary_root = existing_root
            && authoritative_session
                .as_ref()
                .is_some_and(|session| !session.model_orchestration_only_enabled());

        let existing_workflow_authority = authoritative_session
            .as_ref()
            .is_some_and(has_workflow_authority);
        if input.root_orchestration_only.is_some() && existing_root {
            return Err(Box::new(
                HttpResponse::build(StatusCode::PRECONDITION_REQUIRED)
                    .json(crate::error::api_error_body!(
                        "root_mode_operation_required",
                        "Change an existing Root mode with a recoverable mode operation before chat",
                        "session_id": session_id,
                    )),
            ));
        }

        request::bind_turn_model(
            &mut input,
            authoritative_session.as_ref(),
            delivery.options(),
            defaults.as_ref(),
            &config_snapshot,
        )?;
        if authoritative_session.is_none() && config_snapshot.features.chat_ultra_by_default {
            // Explicit first-turn choices take precedence over the saved default.
            input.root_orchestration_only.get_or_insert(true);
        }
        let root_input_messages = if let Some(session) = authoritative_session.as_ref() {
            match state.session_store.root_actor_input_required(session).await {
                Ok(true) => Some(session.messages.clone()),
                Ok(false) => None,
                Err(error) => {
                    return Err(Box::new(json_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("Failed to classify Root input: {error}"),
                    )))
                }
            }
        } else {
            None
        };
        // Once an Actor owns the context, only its exact human input checkpoint
        // can rotate both lanes. A stable ID already selects the Inbox before
        // first activation: bind its choice there from the first delivery, even
        // for the current value. Retrying across activation must keep one digest.
        let ordinary = authoritative_session.as_ref().map_or_else(
            || {
                session_id != bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID
                    && !input.root_orchestration_only.unwrap_or(false)
            },
            |session| session.accepts_queued_root_delegation(),
        );
        if ordinary
            && root_input_messages.is_some()
            && goal_command.is_some()
            && input.root_orchestration_prompt.is_some_and(|choice| {
                authoritative_session
                    .as_ref()
                    .is_some_and(|session| session.root_orchestration_prompt_enabled() != choice)
            })
        {
            return Err(Box::new(delegation_control_conflict()));
        }
        let queued_delegation = if ordinary
            && (root_input_messages.is_some()
                || req.message_id.is_some()
                || req
                    .expected_root_mode
                    .as_ref()
                    .is_some_and(|mode| mode.root_orchestration_prompt.is_some()))
            && goal_command.is_none()
            && delivery.task_retry().is_none()
        {
            input.root_orchestration_prompt.take()
        } else {
            None
        };

        // Seed the new session only. A replay sees an existing session, so
        // only an explicit choice belongs in the stable Inbox envelope.
        if ordinary
            && authoritative_session.is_none()
            && queued_delegation.is_none()
            && config_snapshot.features.chat_team_by_default
            && !config_snapshot.features.chat_ultra_by_default
        {
            input.root_orchestration_prompt.get_or_insert(true);
        }
        let checkpoint = Checkpoint {
            workflow: WorkflowMetadataCheckpoint::capture(authoritative_session.as_ref()),
            authority: RootToolAuthorityCheckpoint::capture(authoritative_session.as_ref()),
            root_input_messages,
        };
        // Only this fresh chat can use the failure seen under the persistence
        // lock. Delivery to an already-running session may hand off much later.
        let failed_turn = if matches!(
            delivery,
            Delivery::Start {
                task_retry: None,
                ..
            }
        ) && checkpoint.root_input_messages.is_some()
            && req.message_id.is_none()
            && !loop_prompt
        {
            authoritative_session
                .as_ref()
                .and_then(bamboo_engine::config::FailedTurn::capture)
        } else {
            None
        };
        let source_scope_checkpoint = authoritative_session
            .as_ref()
            .map(|session| (session.workspace_path_meta(), session.project_id_meta()));

        let workspace_source = self.workspace_source(&mut input, authoritative_session.as_ref())?;
        let mut session = prepare_chat_turn_from_authoritative_session_with_workspace_policy(
            authoritative_session,
            input,
            &global_default_prompt,
            crate::app_state::DEFAULT_BASE_PROMPT,
            ChatWorkspaceFallbackPolicy::Authoritative {
                session_fallback_path,
            },
        )
        .map_err(|error| preparation_error(session_id, error))?;
        let session_was_created = session
            .raw_metadata(bamboo_engine::session_app::chat::SESSION_START_SOURCE_METADATA_KEY)
            == Some("startup");
        // Explicit Workflow removal retires the snapshot and live pin with
        // admission of the user turn in either ordinary Root thinking mode.
        let retire_workflow = existing_ordinary_root
            && existing_workflow_authority
            && req.workflow_selection.is_none()
            && req
                .selected_skill_ids
                .as_ref()
                .is_some_and(|ids| ids.iter().all(|id| id.trim().is_empty()));
        if req.workflow_selection.is_some() && session.model_orchestration_only_enabled() {
            return Err(Box::new(HttpResponse::Conflict().json(
                crate::error::api_error_body!(
                    "root_orchestration_incompatible_mode",
                    "Delegate Workflow execution to an authorized Session",
                    "session_id": session_id,
                ),
            )));
        }
        #[cfg(test)]
        let finish_refresh = begin(barrier, Phase::ProjectRefresh);
        if let Err(error) = state
            .project_context_resolver
            .refresh_session_prompt_read_only(&mut session)
            .await
        {
            return Err(Box::new(project_context_error_response(error)));
        }
        #[cfg(test)]
        finish_refresh();
        // Referenced User inputs enter the Inbox before the final save. They
        // cannot switch to the RuntimeInstruction wrapper without changing their
        // receipt identity. Reject before even the base prompt metadata is saved.
        if req.expected_root_mode.is_none()
            && delivery.task_retry().is_none()
            && ingress::has_input_references(req)
            && checkpoint
                .root_input_messages
                .as_ref()
                .is_some_and(|original| changed_root_chat_prompt(&session, original).is_some())
            && goal_command.is_none()
        {
            return Err(Box::new(HttpResponse::Conflict().json(crate::error::api_error_body!(
                "root_chat_prompt_conflict",
                "This Root cannot change its system prompt in a referenced turn. Keep the current prompt or send the change separately without message_id, thread_id, in_reply_to or correlation_id.",
                "session_id": session_id,
            ))));
        }

        let source_scope_guard = self
            .guard_scope_change(&session, source_scope_checkpoint)
            .await?;
        Ok(Prepared {
            session,
            checkpoint,
            config: config_snapshot,
            workspace_source,
            retire_workflow,
            source_scope_guard,
            session_was_created,
            goal_command,
            loop_prompt,
            queued_delegation,
            failed_turn,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_restores_only_transactional_state_and_actor_owned_history() {
        for root in [false, true] {
            let mut session = Session::new("chat", "demo");
            session
                .metadata
                .insert("workflow.current".into(), "initial".into());
            session.root_tool_authority_revision = 7;
            let checkpoint = Checkpoint {
                workflow: WorkflowMetadataCheckpoint::capture(Some(&session)),
                authority: RootToolAuthorityCheckpoint::capture(Some(&session)),
                root_input_messages: root.then(Vec::new),
            };
            session
                .metadata
                .insert("workflow.current".into(), "staged".into());
            session
                .metadata
                .insert("skill_runtime_staged".into(), "pending".into());
            session.metadata.insert("hook.effect".into(), "keep".into());
            session.root_orchestration_only = true;
            session.root_tool_authority_revision = 8;
            session.messages.push(Message::user("uncommitted"));
            for _ in 0..2 {
                checkpoint.restore(&mut session);
                assert_eq!(session.metadata["workflow.current"], "initial");
                assert!(!session.metadata.contains_key("skill_runtime_staged"));
                assert_eq!(session.metadata["hook.effect"], "keep");
                assert_eq!(session.root_tool_authority_revision, 7);
                assert!(!session.root_orchestration_only);
                assert_eq!(session.messages.is_empty(), root);
            }
        }
    }

    #[test]
    fn project_defaults_are_not_reused_as_session_overrides() {
        use bamboo_engine::project_context::{WorkspaceSource, WORKSPACE_SOURCE_METADATA_KEY};
        let mut session = Session::new("chat", "demo");
        assert_eq!(
            crate::project_context::session_workspace_override(&session),
            None
        );
        session.set_workspace_path_meta("/example");
        for source in [
            WorkspaceSource::ProjectDefault,
            WorkspaceSource::Explicit,
            WorkspaceSource::Session,
        ] {
            session
                .metadata
                .insert(WORKSPACE_SOURCE_METADATA_KEY.into(), source.as_str().into());
            let expected = (source != WorkspaceSource::ProjectDefault).then_some("/example");
            assert_eq!(
                crate::project_context::session_workspace_override(&session).as_deref(),
                expected
            );
        }
    }
}
