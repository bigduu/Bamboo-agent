//! Validate identity and delivery authority before changing worker state.
//! A warm store is evidence about identity and receipts. The host still
//! supplies the authoritative conversation for each activation.
use super::*;

impl BambooRuntimeExecutor {
    async fn logical_session_id(&self, run: &RunSpec) -> Result<String, String> {
        let logical_identity = &run.logical_session;
        if self.child_creation_identity
            && logical_identity
                .as_ref()
                .is_none_or(|identity| identity.creation.is_none())
        {
            return Err("required Child creation identity is missing".into());
        }
        if let Some(identity) = logical_identity
            .as_ref()
            .filter(|identity| identity.creation.is_some())
        {
            let creation = identity.creation.as_ref().unwrap();
            let mut candidate = Session::new(identity.session_id.clone(), "");
            candidate.kind = SessionKind::Child;
            candidate.parent_session_id = identity.parent_session_id.clone();
            candidate.root_session_id = identity.root_session_id.clone();
            candidate.created_at = creation.created_at;
            candidate.spawn_depth = creation.spawn_depth;
            if bamboo_domain::ActorSession::from_session(&candidate).is_err()
                || creation.spawn_depth != self.spawn_depth
            {
                return Err("invalid Child creation lineage or provisioned depth".into());
            }
        }
        let logical_session_id = logical_identity
            .as_ref()
            .map(|identity| {
                if identity.creation.is_some() {
                    identity.session_id.as_str()
                } else {
                    identity.session_id.trim()
                }
            })
            .filter(|id| !id.is_empty())
            .map(ToOwned::to_owned)
            // Backward-compatible fallback for an older host protocol.
            .unwrap_or_else(|| {
                tracing::warn!(
                    telemetry_event =
                        "session_inbox.legacy_runspec_identity_fallback",
                    worker_id = %self.child_id,
                    "RunSpec omitted logical Session identity"
                );
                format!("{}-run-{}", self.child_id, uuid::Uuid::new_v4())
            });
        match self.agent.storage().load_session(&logical_session_id).await {
            Ok(Some(current)) => {
                let Some(identity) = logical_identity.as_ref() else {
                    return Err("legacy activation cannot adopt an existing worker Session".into());
                };
                let Some(creation) = identity.creation.as_ref() else {
                    return Err(
                        "legacy activation lacks the existing Child creation identity".into(),
                    );
                };
                if current.kind != SessionKind::Child
                    || current.id != identity.session_id
                    || current.parent_session_id != identity.parent_session_id
                    || current.root_session_id != identity.root_session_id
                    || current.created_at != creation.created_at
                    || current.spawn_depth != creation.spawn_depth
                    || current.project_id_meta().as_deref()
                        != run.project_id.as_ref().map(|id| id.as_str())
                {
                    return Err("worker cache Child creation identity or Project mismatch".into());
                }
            }
            Ok(None) => {}
            Err(_) => return Err("canonical worker Child creation identity unavailable".into()),
        }

        Ok(logical_session_id)
    }

    pub(super) async fn prepare_activation(
        &self,
        run: &RunSpec,
        workspace: Option<&str>,
        reasoning_effort: Option<bamboo_domain::ReasoningEffort>,
    ) -> Result<Session, String> {
        let logical_session_id = self.logical_session_id(run).await?;
        self.validate_initial_messages(run, &logical_session_id)?;
        let mut session = Session::new(logical_session_id, self.model.clone().unwrap_or_default());
        // Per-Run authority replaces the prior warm activation's selection;
        // omission takes the existing ordinary default path, not a latched value.
        session.reasoning_effort = reasoning_effort;
        if let Some(identity) = &run.logical_session {
            if let Some(creation) = identity.creation.as_ref() {
                session.created_at = creation.created_at;
            }
            session.parent_session_id = identity.parent_session_id.clone();
            session.root_session_id = if identity.root_session_id.trim().is_empty() {
                session.id.clone()
            } else {
                identity.root_session_id.clone()
            };
            session.kind = SessionKind::Child;
            session.title_generated = true;
        }
        if let Some(project_id) = run.project_id.as_ref() {
            session.set_project_id_meta(project_id.as_str());
        }

        self.install_permissions(&mut session, run, workspace)?;
        restore_context(&mut session, run, self.required_child_context)?;
        bamboo_engine::session_app::execution_prep::prepare_session_for_execution(
            &mut session,
            None,
            self.model.as_deref(),
        );

        bamboo_domain::future::boxed_for_debug(|| {
            self.seed_worker_session(&mut session, &run.initial_session_messages)
        })
        .await?;
        Ok(session)
    }

    fn install_permissions(
        &self,
        session: &mut Session,
        run: &RunSpec,
        remote_workspace: Option<&str>,
    ) -> Result<(), String> {
        let config = self.permission_config.as_ref();
        let mut effective_workspace = remote_workspace.or(self.workspace.as_deref());
        let (permission_resolution, policy_revision) = if let Some(context) = &run.permission_policy
        {
            let (requested, effective) = context
                .resolved_modes()
                .map_err(|error| format!("invalid activation permission posture: {error}"))?;
            let config = config.ok_or(
                "activation carries a permission policy but worker enforcement is disabled",
            )?;
            let policy = serde_json::from_value::<
                bamboo_tools::permission::SerializablePermissionConfig,
            >(context.policy.clone())
            .map_err(|error| format!("invalid activation permission policy: {error}"))?;
            config.publish_persistent_policy(context.revision, &policy);
            if remote_workspace.is_none() {
                effective_workspace = context.workspace_path.as_deref().or(effective_workspace);
            }
            session.metadata.insert(
                "permission.session_grants_inherited".into(),
                context.inherit_session_grants.to_string(),
            );
            (
                bamboo_domain::PermissionModeResolution {
                    requested,
                    effective,
                },
                context.revision,
            )
        } else {
            (
                self.provisioned_permission,
                config
                    .map(|config| config.policy_revision())
                    .unwrap_or_default(),
            )
        };
        if let Some(config) = config {
            config.set_mode(bamboo_runtime_execution_permission_mode(
                self.read_only_child,
                self.paired_permissions,
                permission_resolution,
            ));
        }
        bamboo_domain::record_permission_audit(
            &mut session.metadata,
            &bamboo_domain::PermissionAuditSeed::bamboo_runtime(
                policy_revision,
                permission_resolution,
            ),
            Some(&chrono::Utc::now().to_rfc3339()),
        )
        .map_err(|error| format!("worker permission audit allocation failed closed: {error}"))?;
        if let Some(workspace) = effective_workspace {
            // The prompt reads metadata, pathless file tools read the process-local
            // registry, and permission checks need the same published workspace.
            let workspace = bamboo_agent_core::workspace_state::publish_resolved_workspace(
                &session.id,
                PathBuf::from(workspace),
            )
            .to_string_lossy()
            .into_owned();
            if let Some(verified) = remote_workspace {
                if workspace != verified {
                    return Err("remote_environment_snapshot_changed".into());
                }
                // The prompt envelope reads typed metadata, while pathless
                // tools read the process-local workspace registry.
                session.set_workspace_path_meta(workspace.clone());
            }
            session.workspace = Some(workspace.clone());
            if let Some(config) = config {
                config.register_session_workspace(session.id.clone(), workspace);
            }
        }

        // Nested workers inherit depth, bypass and the unattended reviewer.
        session.spawn_depth = self.spawn_depth;
        let runtime = session
            .agent_runtime_state
            .get_or_insert_with(bamboo_domain::AgentRuntimeState::default);
        runtime.set_permission_mode(permission_resolution.requested);
        runtime.read_only = self.read_only_child;

        if self.no_human_review.is_some() {
            runtime.no_human_approver = true;
        }
        Ok(())
    }
}

fn restore_context(session: &mut Session, run: &RunSpec, required: bool) -> Result<(), String> {
    let invalid = || bamboo_domain::ChildContextPacketError::Invalid.to_string();
    let messages = run
        .messages
        .iter()
        .cloned()
        .map(serde_json::from_value::<Message>);
    let rehydrated = if required {
        let messages = messages
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| invalid())?;
        let binding = bamboo_domain::ChildContextBinding::from_messages(
            &session.id,
            &run.assignment,
            &messages,
        )
        .map_err(|error| error.to_string())?;
        if session.parent_session_id.as_deref() != Some(binding.payload.parent_session_id.as_str())
        {
            return Err(invalid());
        }
        binding
            .install(session)
            .map_err(|error| error.to_string())?;
        messages
    } else {
        messages.filter_map(Result::ok).collect()
    };
    session.messages = rehydrated;
    // Even a legacy history containing only system messages needs a user turn.
    if !session
        .messages
        .iter()
        .any(|m| matches!(m.role, Role::User))
    {
        session.add_message(Message::user(run.assignment.clone()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::subagent_worker::tests::protocol_run;
    #[test]
    fn only_legacy_snapshots_may_drop_bad_messages_and_recover_the_assignment() {
        let mut run = protocol_run("child", "active", vec![]);
        run.messages = vec![
            serde_json::to_value(Message::system("context")).unwrap(),
            serde_json::Value::Null,
        ];
        let mut session = Session::new("child", "");
        assert_eq!(
            restore_context(&mut session, &run, true).unwrap_err(),
            bamboo_domain::ChildContextPacketError::Invalid.to_string()
        );
        assert!(session.messages.is_empty());
        restore_context(&mut session, &run, false).unwrap();
        assert_eq!(session.messages.len(), 2);
        assert!(matches!(session.messages[0].role, Role::System));
        assert!(matches!(session.messages[1].role, Role::User));
        assert_eq!(session.messages[1].content, run.assignment);
        run.messages = vec![serde_json::to_value(Message::user("existing")).unwrap()];
        restore_context(&mut session, &run, false).unwrap();
        assert_eq!(session.messages.len(), 1);
        assert_eq!(session.messages[0].content, "existing");
    }
}
