//! Resolve the worker's capabilities and the Host history it may write.
//! Complete this before taking a delivery subscription or minting a token.
use super::*;
use bamboo_subagent::proto::ChildCreationIdentity;

pub(super) struct History {
    pub(super) plain_actor_store: Option<Arc<bamboo_storage::SessionStoreV2>>,
    pub(super) readonly_actor: bool,
    pub(super) local_history_tools: Option<Vec<String>>,
}

impl ActorChildRunner {
    pub(super) async fn bind_child_context(
        &self,
        session: &Session,
        job: &SpawnJob,
        spec: &mut ProvisionSpec,
        creation: Option<&ChildCreationIdentity>,
        required: bool,
    ) -> Result<(), AgentError> {
        spec.reusable = !required;
        spec.capabilities.required_child_context = required;
        if !required {
            return Ok(());
        }
        self.validate_required_child_context_route(session)
            .await
            .map_err(AgentError::LLM)?;
        let names = self
            .native_tool_ceiling
            .as_ref()
            .unwrap()
            .observe(session)
            .await
            .map_err(AgentError::LLM)?;
        let birth =
            creation.ok_or_else(|| AgentError::LLM("native_tool_ceiling_birth_missing".into()))?;
        spec.capabilities.native_tool_ceiling_required = true;
        spec.capabilities.native_tool_ceiling = Some(bamboo_subagent::proto::NativeToolCeiling {
            version: 1,
            child_session_id: session.id.clone(),
            parent_session_id: job.parent_session_id.clone(),
            root_session_id: session.root_session_id.clone(),
            created_at: birth.created_at,
            spawn_depth: birth.spawn_depth,
            project_id: project_id_for_actor_run(session)?,
            tools: names,
        });
        // Positive native names are a leaf surface, never an expansion path.
        spec.capabilities.mcp = None;
        spec.capabilities.mcp_proxy = None;
        spec.capabilities.skills_dir = None;
        spec.capabilities.nested_spawn = false;
        spec.validate()
            .map_err(|_| AgentError::LLM("native_tool_ceiling_invalid".into()))?;

        Ok(())
    }

    pub(super) async fn prepare_history(
        &self,
        session: &Session,
        spec: &mut ProvisionSpec,
        actor_directory_store: Option<Arc<bamboo_storage::SessionStoreV2>>,
    ) -> Result<History, AgentError> {
        let strict_local = spec.capabilities.required_child_context
            && matches!(spec.placement, Placement::Local)
            && matches!(spec.executor, ExecutorSpec::BambooRuntime);
        let named = crate::session_app::child_session::named_profile::has_named_profile(session);
        let glob_only = spec
            .capabilities
            .native_tool_ceiling
            .as_ref()
            .is_some_and(|ceiling| ceiling.tools == ["Glob"]);
        // Eligibility uses the actual Host callable ceiling, after the strict
        // built-in route and birth capability checks. A role label is not a grant.
        let first_reply_store = actor_directory_store.filter(|_| {
            strict_local
                && named
                && spec.capabilities.native_tool_ceiling_required
                && spec
                    .capabilities
                    .native_tool_ceiling
                    .as_ref()
                    .is_some_and(|ceiling| {
                        ceiling.tools.is_empty()
                            || (spec.capabilities.read_only_enforced() && glob_only)
                    })
        });
        let plain_actor_store = if let Some(store) = first_reply_store {
            let root = bamboo_agent_core::storage::Storage::load_session(
                store.as_ref(),
                &session.root_session_id,
            )
            .await
            .map_err(|_| plain_actor_unsupported())?
            .ok_or_else(|| plain_actor_unsupported())?;
            if root.id != session.root_session_id || root.kind != bamboo_domain::SessionKind::Root {
                return Err(plain_actor_unsupported());
            }
            if root.root_orchestration_only_enabled() {
                if !plain_initial_history(session)
                    && (spec
                        .capabilities
                        .native_tool_ceiling
                        .as_ref()
                        .is_none_or(|ceiling| !ceiling.tools.is_empty())
                        || (!plain_completed_history(session) && pre_ack_input(session)?.is_none()))
                {
                    return Err(plain_actor_unsupported());
                }
                Some(store)
            } else if glob_only {
                // Ordinary Glob remains legacy. Observe only its own mapped
                // initialization signals; never require a whole-tree snapshot.
                require_unowned_glob(store.as_ref(), session).await?;
                None
            } else {
                // Public bounded observation is only a no-replay check. It is
                // never an activation grant. Ordinary first runs stay legacy.
                let observed = store
                    .actor_subtree_snapshot(
                        ActorSnapshotPrincipal::host_owner(),
                        &session.root_session_id,
                        &session.id,
                        ActorSnapshotLimits::default(),
                    )
                    .await
                    .map_err(|_| plain_actor_unsupported())?;
                if observed
                    .nodes
                    .iter()
                    .any(|node| node.actor_id == session.id && node.activation.is_some())
                {
                    return Err(plain_actor_unsupported());
                }
                None
            }
        } else {
            None
        };

        let readonly_actor = plain_actor_store.is_some() && glob_only;
        let local_history_tools = (plain_actor_store.is_none()
            && strict_local
            && (named
                || session
                    .metadata
                    .contains_key(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)))
        .then_some(spec.capabilities.native_tool_ceiling.as_ref())
        .flatten()
        .filter(|ceiling| {
            bamboo_subagent::proto::LocalToolMessages::supports_tools(
                &ceiling.tools,
                spec.capabilities.read_only_enforced(),
            )
        })
        .map(|ceiling| ceiling.tools.clone());
        if plain_actor_store.is_some() && !readonly_actor {
            self.require_initial_input_release_worker().await?;
            spec.capabilities.initial_input_release_required = true;
            spec.validate().map_err(|_| plain_actor_unsupported())?;
        }

        Ok(History {
            plain_actor_store,
            readonly_actor,
            local_history_tools,
        })
    }

    pub(super) fn run_permissions(
        &self,
        session: &Session,
        spec: &ProvisionSpec,
    ) -> Result<
        (
            Option<PermissionPolicyContext>,
            Option<ExpectedPermissionPosture>,
        ),
        AgentError,
    > {
        let requested_permission_mode = session
            .agent_runtime_state
            .as_ref()
            .map(|state| state.effective_permission_mode())
            .unwrap_or_default();
        // Policy is captured per activation (not only when a worker is
        // provisioned), so reused local workers and resident remote/broker
        // workers observe the latest durable revision and bypass flag at the
        // next run boundary. Session grants are intentionally not inherited.
        let permission_policy = if let Some(config) = self.permission_config.as_ref() {
            ensure_no_active_scoped_session_denies(config, &session.id)?;
            let read_only_overlay = session
                .agent_runtime_state
                .as_ref()
                .is_some_and(|state| state.plan_mode.is_some())
                || spec.capabilities.read_only_enforced()
                || executor_has_read_only_permission_profile(&spec.executor);
            let resolution = bamboo_domain::resolve_permission_mode_with_read_only(
                requested_permission_mode,
                config.mode(),
                read_only_overlay,
            );
            let policy = serde_json::to_value(config.to_serializable()).map_err(|error| {
                AgentError::LLM(format!(
                    "failed to serialize permission policy for external executor: {error}"
                ))
            })?;
            Some(PermissionPolicyContext {
                revision: config.policy_revision(),
                requested_mode: resolution.requested.as_str().to_string(),
                effective_mode: resolution.effective.as_str().to_string(),
                bypass_permissions: resolution.bypass_permissions(),
                auto_approve_permissions: resolution.suppress_approval_prompts(),
                session_id: session.id.clone(),
                workspace_path: session.workspace.clone(),
                environment_lease: None,
                inherit_session_grants: false,
                policy,
            })
        } else {
            None
        };
        let provisioned_permission =
            spec.capabilities.permission_resolution().map_err(|error| {
                AgentError::LLM(format!("invalid provisioned permission posture: {error}"))
            })?;
        let policy_resolution = permission_policy
            .as_ref()
            .map(|context| {
                context.resolved_modes().map(|(requested, effective)| {
                    bamboo_domain::PermissionModeResolution {
                        requested,
                        effective,
                    }
                })
            })
            .transpose()
            .map_err(|error| {
                AgentError::LLM(format!("invalid host permission posture: {error}"))
            })?;
        let host_audit = bamboo_domain::PermissionAuditSnapshot::from_metadata(&session.metadata);
        let has_explicit_deny = self.permission_config.as_ref().is_some_and(|config| {
            bamboo_tools::permission::explicit_deny_policy_reason(&config.to_serializable())
                .is_some()
        });
        let expected_executor_mapping = expected_permission_executor_mapping(
            &spec.executor,
            policy_resolution.unwrap_or(provisioned_permission),
            has_explicit_deny,
        )?;
        let expected_permission_posture =
            expected_executor_mapping.map(|executor_mapping| ExpectedPermissionPosture {
                policy_revision: permission_policy
                    .as_ref()
                    .map(|context| context.revision)
                    .or_else(|| host_audit.as_ref().map(|audit| audit.policy_revision))
                    .unwrap_or_default(),
                resolution: policy_resolution.unwrap_or(provisioned_permission),
                expected_audit_revision: host_audit.as_ref().map(|audit| audit.audit_revision),
                executor_mapping,
            });

        Ok((permission_policy, expected_permission_posture))
    }
}
