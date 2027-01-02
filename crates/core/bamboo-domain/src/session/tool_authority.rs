//! Durable Root thinking-mode selection and role-specific tool authority.

use super::{model_context::ModelContextResetReason, Session, SessionKind};
use crate::SESSION_COORDINATION_TOOL_NAME;

/// Root product policy, independent of a model call's `ReasoningEffort`.
/// Ultra coordinates parallel work and keeps verification at the Root.
/// It is projected from existing durable Root authority, never persisted twice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RootThinkingMode {
    Standard,
    Ultra,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("thinking_mode and root orchestration enabled selection conflict")]
pub struct RootThinkingModeConflict;

impl RootThinkingMode {
    /// Optional DTO field: omission is allowed, explicit null is not a mode.
    pub fn deserialize_selection<'de, D>(deserializer: D) -> Result<Option<Self>, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        <Self as serde::Deserialize>::deserialize(deserializer).map(Some)
    }

    pub fn from_enabled(enabled: bool) -> Self {
        if enabled {
            Self::Ultra
        } else {
            Self::Standard
        }
    }

    pub fn enabled(self) -> bool {
        self == Self::Ultra
    }

    /// Normalize canonical and legacy selectors before existing admission.
    pub fn resolve_selection(
        mode: Option<Self>,
        enabled: Option<bool>,
    ) -> Result<Option<bool>, RootThinkingModeConflict> {
        if let (Some(mode), Some(enabled)) = (mode, enabled) {
            if mode.enabled() != enabled {
                return Err(RootThinkingModeConflict);
            }
        }
        Ok(mode.map(Self::enabled).or(enabled))
    }
}

/// The tool names used by the historical ordinary Ultra allowlist.
#[deprecated(note = "Check the current Session tool eligibility instead")]
pub const ROOT_ORCHESTRATION_TOOLS: [&str; 17] = [
    "SubAgent",
    "spawn_session",
    "Task",
    "session_history_current",
    "session_history",
    "session_message",
    SESSION_COORDINATION_TOOL_NAME,
    "Read",
    "Grep",
    "Glob",
    "GetFileInfo",
    "ViewImage",
    "Edit",
    "Write",
    "exec_command",
    "write_stdin",
    "browser",
];

#[deprecated(note = "Check the current Session tool eligibility instead")]
#[allow(deprecated)]
pub fn orchestration_only_allows_execution_name(execution_name: &str) -> bool {
    ROOT_ORCHESTRATION_TOOLS.contains(&execution_name)
}

/// Exact Supervisor surface, independent of an ordinary Root's thinking mode.
/// These are delegation or bounded business views, never raw workspace/file,
/// process, Skill, Workflow or external-provider execution. Concrete Session
/// ports still require their live Host instance proof; names grant nothing.
pub const SUPERVISOR_ORCHESTRATION_TOOLS: [&str; 23] = [
    "SubAgent",
    "spawn_session",
    "Task",
    "session_history_current",
    "session_history",
    "session_message",
    SESSION_COORDINATION_TOOL_NAME,
    "team_board",
    "session_control",
    "supervisor_log_monitor",
    "personal_ledger",
    "personal_followup",
    "ticket_create",
    "ticket_get",
    "ticket_list",
    "work_overview",
    "work_search",
    "work_inspect",
    "work_changes",
    "work_update",
    "work_dispatch",
    "work_review",
    "work_project_manager",
];

/// This marker only controls schema exposure. The server separately checks the
/// manager's canonical Project binding and exact Session lifetime.
pub const PROJECT_MANAGER_SESSION_HINT: &str = "runtime.project_manager_session";
pub const TICKET_CREATOR_ROLE: &str = "ticket-creator";

/// Exact Project Manager surface. The Manager is a worker first: it owns its
/// Project's board through `project_manager_work` and may inspect or edit the
/// Project workspace directly. Delegation stays available but auxiliary — the
/// facade, not a narrow allow-list, decides which child roles are admitted, so
/// an exposed `SubAgent` can never become a tool that is shown but unusable.
pub const PROJECT_MANAGER_TOOLS: [&str; 17] = [
    "project_manager_work",
    "SubAgent",
    "session_history_current",
    "session_history",
    "session_message",
    "Read",
    "Grep",
    "Glob",
    "GetFileInfo",
    "ViewImage",
    "Edit",
    "Write",
    "exec_command",
    "write_stdin",
    "browser",
    "memory",
    "load_skill",
];

/// Server Work operations are exposed only to the trusted Supervisor.
pub fn supervisor_work_tool(execution_name: &str) -> bool {
    execution_name.starts_with("work_") && SUPERVISOR_ORCHESTRATION_TOOLS.contains(&execution_name)
}

#[deprecated(note = "Check the current Session tool eligibility instead")]
#[allow(deprecated)]
pub fn orchestration_only_allows_execution_name_for_supervisor(
    execution_name: &str,
    executing_supervisor: bool,
) -> bool {
    if executing_supervisor {
        SUPERVISOR_ORCHESTRATION_TOOLS.contains(&execution_name)
    } else {
        orchestration_only_allows_execution_name(execution_name)
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum RootToolAuthorityError {
    #[error("only a Root Session may select orchestration-only tool authority")]
    NotRoot,
    #[error("Root tool authority revision cannot advance")]
    RevisionOverflow,
    #[error("Root tool authority snapshot is stale or inconsistent")]
    StaleSnapshot,
    #[error("orchestration-only Root cannot enter while legacy Plan mode is active")]
    LegacyPlanActive,
    #[error("orchestration-only Root cannot use a selected Skill or Workflow")]
    WorkflowSelected,
}

impl Session {
    /// A trusted Supervisor's delegation-only business authority is independent
    /// of thinking mode. Callers still need Storage's canonical identity proof.
    /// Thinking-mode counters are not business permission epochs. Existing
    /// positive Work binding revisions remain in their canonical Ticket store;
    /// the Host verifies their unchanged Supervisor namespace separately.
    pub fn supervisor_orchestration_revision(&self) -> Option<u64> {
        self.supervisor_incarnation_id().map(|_| 1)
    }

    pub fn root_thinking_mode(&self) -> RootThinkingMode {
        RootThinkingMode::from_enabled(self.root_orchestration_only_enabled())
    }

    pub fn root_orchestration_only_enabled(&self) -> bool {
        self.kind == SessionKind::Root
            && self.parent_session_id.is_none()
            && self.root_orchestration_only
    }

    /// Called only by a host-owned selection, never by a model tool.
    pub fn set_root_orchestration_only(
        &mut self,
        enabled: bool,
    ) -> Result<(), RootToolAuthorityError> {
        if self.kind != SessionKind::Root || self.parent_session_id.is_some() {
            return Err(RootToolAuthorityError::NotRoot);
        }
        if enabled && self.model_orchestration_only_enabled() {
            self.validate_root_orchestration_compatibility()?;
        }
        if self.root_orchestration_only == enabled {
            return Ok(());
        }
        let next = self
            .root_tool_authority_revision
            .checked_add(1)
            .ok_or(RootToolAuthorityError::RevisionOverflow)?;
        self.root_orchestration_only = enabled;
        self.root_tool_authority_revision = next;
        if self.model_context_state.is_some() {
            self.reset_model_context_epoch(ModelContextResetReason::CacheScopeChanged);
        }
        Ok(())
    }

    /// Check the prerequisites for a delegation-only Supervisor execution.
    pub fn validate_root_orchestration_compatibility(&self) -> Result<(), RootToolAuthorityError> {
        if self.has_plan_overlay() {
            return Err(RootToolAuthorityError::LegacyPlanActive);
        }
        if self.selected_skill_ids().is_some_and(|ids| !ids.is_empty()) {
            return Err(RootToolAuthorityError::WorkflowSelected);
        }
        Ok(())
    }

    /// The Supervisor delegates execution in both thinking modes. An ordinary
    /// Root's thinking mode controls reasoning and delegation guidance.
    pub fn model_orchestration_only_enabled(&self) -> bool {
        self.supervisor_incarnation_id().is_some()
    }

    /// True only for the canonical Project Manager Session of an active Project.
    /// The marker alone grants nothing: the Session must be its own Root and
    /// carry a Project assignment.
    pub fn is_project_manager_session(&self) -> bool {
        self.kind == super::SessionKind::Root
            && self.metadata.get(PROJECT_MANAGER_SESSION_HINT) == Some(&self.id)
            && self.project_id_meta().is_some()
    }

    /// Defense in depth at both catalog projection and final dispatch.
    pub fn allows_model_tool_execution(&self, execution_name: &str) -> bool {
        if matches!(
            execution_name,
            "ticket_create" | "ticket_list" | "ticket_get" | "ticket_followup"
        ) {
            return self.kind == super::SessionKind::Root
                && !self.is_project_manager_session()
                && (crate::SessionCallerReference::from(self).is_ordinary_root()
                    || (execution_name != "ticket_followup"
                        && self.supervisor_incarnation_id().is_some()));
        }
        if self.is_project_manager_session() {
            return PROJECT_MANAGER_TOOLS.contains(&execution_name);
        }
        if execution_name == "project_manager_work" {
            return false;
        }
        if self.model_orchestration_only_enabled() {
            return SUPERVISOR_ORCHESTRATION_TOOLS.contains(&execution_name);
        }
        !supervisor_work_tool(execution_name)
            && execution_name != "supervisor_log_monitor"
            && crate::tool_names::personal_tool_contract(execution_name).is_none()
    }

    /// Refresh a running snapshot from the durable control plane before tool
    /// dispatch. An older snapshot can never loosen a selected Root policy.
    pub fn adopt_root_tool_authority_from(
        &mut self,
        latest: &Session,
    ) -> Result<(), RootToolAuthorityError> {
        // A tool policy revision is meaningful only within the same Session
        // lifetime. A deleted Root ID can be recreated with a fresh birth, so
        // matching the ID and revision alone would authorize an old SDK run.
        fn root_id(session: &Session) -> &str {
            if session.kind == SessionKind::Root && session.root_session_id.is_empty() {
                session.id.as_str()
            } else {
                session.root_session_id.as_str()
            }
        }
        if !super::compatibility::same_session_tool_contract(
            self.session_version,
            latest.session_version,
        ) || self.id != latest.id
            || self.kind != latest.kind
            || self.created_at != latest.created_at
            || self.authority_identity != latest.authority_identity
            || self.parent_session_id != latest.parent_session_id
            || root_id(self) != root_id(latest)
            || self.spawn_depth != latest.spawn_depth
            || (self.root_orchestration_only && self.root_tool_authority_revision == 0)
            || (latest.root_orchestration_only && latest.root_tool_authority_revision == 0)
            || latest.root_tool_authority_revision < self.root_tool_authority_revision
            || (latest.root_tool_authority_revision == self.root_tool_authority_revision
                && latest.root_orchestration_only != self.root_orchestration_only)
            || latest.root_mode_transition_epoch < self.root_mode_transition_epoch
            || (latest.root_mode_transition_epoch == self.root_mode_transition_epoch
                && latest.root_mode_operations != self.root_mode_operations)
        {
            return Err(RootToolAuthorityError::StaleSnapshot);
        }
        let selections = latest.root_tool_authority_revision - self.root_tool_authority_revision;
        self.root_orchestration_only = latest.root_orchestration_only;
        self.root_tool_authority_revision = latest.root_tool_authority_revision;
        self.root_mode_transition_epoch = latest.root_mode_transition_epoch;
        self.root_mode_operations = latest.root_mode_operations.clone();
        if selections > 0 {
            // A running snapshot may miss several selections, including a
            // round trip to the same mode. Adopt the durable invalidation;
            // resetting the local ledger once could retain an older epoch.
            self.model_context_state = latest.model_context_state.clone();
            self.provider_transcript.invalidate_repeated(
                super::provider_transcript::ProviderTranscriptResetReason::CacheScopeChanged,
                selections,
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::{AgentRuntimeState, ModelContextState, PlanModeState, PlanModeStatus};
    use crate::ProjectId;

    #[test]
    fn supervisor_direct_files_and_processes_require_delegation_in_both_modes() {
        use crate::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
        let mut supervisor = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
        supervisor.authority_identity = SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        for ultra in [false, true, false] {
            supervisor.set_root_orchestration_only(ultra).unwrap();
            let restored: Session =
                serde_json::from_value(serde_json::to_value(&supervisor).unwrap()).unwrap();
            for name in [
                "Read",
                "Grep",
                "Glob",
                "GetFileInfo",
                "ViewImage",
                "Write",
                "Edit",
                "NotebookEdit",
                "apply_patch",
                "Bash",
                "exec_command",
                "write_stdin",
                "load_skill",
                "workflow_run",
                "browser",
                "browser_eval",
                "mcp__vendor__Read",
                "default::Read",
                "vendor::Read",
                "Plan",
            ] {
                assert!(
                    !restored.allows_model_tool_execution(name),
                    "Supervisor mode={ultra} must delegate {name}"
                );
            }
            for name in ["SubAgent", "Task", "session_control", "session_history"] {
                assert!(restored.allows_model_tool_execution(name), "{name}");
            }
            let child = Session::new_child_of("worker", &restored, "model", "worker");
            assert!(child.authority_identity.is_ordinary());
            assert!(child.allows_model_tool_execution("Read"));
            assert!(child.allows_model_tool_execution("Edit"));
            assert!(child.allows_model_tool_execution("exec_command"));
            assert!(!child.allows_model_tool_execution("ticket_create"));
            assert!(restored.allows_model_tool_execution("ticket_create"));
        }
        let mut ordinary = Session::new("ordinary", "model");
        for ultra in [false, true] {
            ordinary.set_root_orchestration_only(ultra).unwrap();
            assert!(ordinary.allows_model_tool_execution("Read"));
            assert_eq!(ordinary.supervisor_incarnation_id(), None);
            assert!(!ordinary.allows_model_tool_execution("work_dispatch"));
            for name in ["ticket_list", "ticket_get", "ticket_create"] {
                assert!(ordinary.allows_model_tool_execution(name));
            }
        }
    }

    #[test]
    fn supervisor_delegation_first_does_not_depend_on_ultra_or_leak_to_children() {
        use crate::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
        let mut supervisor = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
        supervisor.authority_identity = SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        for ultra in [false, true, false] {
            supervisor.set_root_orchestration_only(ultra).unwrap();
            let restored: Session =
                serde_json::from_value(serde_json::to_value(&supervisor).unwrap()).unwrap();
            for name in SUPERVISOR_ORCHESTRATION_TOOLS {
                assert!(
                    restored.allows_model_tool_execution(name),
                    "{ultra}: {name}"
                );
            }
            for name in [
                "exec_command",
                "write_stdin",
                "Bash",
                "Edit",
                "Write",
                "apply_patch",
                "load_skill",
                "workflow_run",
                "mcp__vendor__read",
                "default::Read",
            ] {
                assert!(
                    !restored.allows_model_tool_execution(name),
                    "Supervisor {ultra}: {name}"
                );
            }
            let child = Session::new_child_of("worker", &restored, "model", "worker");
            assert!(child.authority_identity.is_ordinary());
            assert!(child.allows_model_tool_execution("Edit"));
            assert!(child.allows_model_tool_execution("exec_command"));
            assert!(!child.allows_model_tool_execution("ticket_create"));
            assert!(restored.allows_model_tool_execution("ticket_create"));
        }
        let mut ordinary = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
        ordinary.metadata.insert("role".into(), "supervisor".into());
        assert!(ordinary.allows_model_tool_execution("Edit"));
        ordinary.set_root_orchestration_only(true).unwrap();
        assert!(!ordinary.allows_model_tool_execution("work_dispatch"));
        assert!(!ordinary.allows_model_tool_execution("ticket_create"));
        assert!(ordinary.allows_model_tool_execution("session_history"));
    }

    #[test]
    fn trusted_supervisor_session_management_survives_thinking_mode_selection() {
        use crate::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
        let mut supervisor = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
        supervisor.authority_identity = SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        for ultra in [false, true] {
            supervisor.set_root_orchestration_only(ultra).unwrap();
            let restored: Session =
                serde_json::from_value(serde_json::to_value(&supervisor).unwrap()).unwrap();
            for name in ["session_control", "session_history"] {
                assert!(
                    restored.allows_model_tool_execution(name),
                    "trusted Supervisor lost {name} in {:?}",
                    restored.root_thinking_mode()
                );
            }
        }
    }

    #[test]
    fn ultra_management_exception_requires_canonical_supervisor_and_exact_tool() {
        use crate::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
        let mut supervisor = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
        supervisor.authority_identity = SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        supervisor.set_root_orchestration_only(true).unwrap();
        for mutation in [
            |s: &mut Session| s.authority_identity = SessionAuthorityIdentity::Ordinary,
            |s: &mut Session| s.id = "other".into(),
            |s: &mut Session| s.root_session_id = "other".into(),
            |s: &mut Session| s.spawn_depth = 1,
            |s: &mut Session| {
                s.authority_identity = SessionAuthorityIdentity::Supervisor {
                    incarnation_id: uuid::Uuid::nil(),
                }
            },
        ] {
            let mut invalid = supervisor.clone();
            mutation(&mut invalid);
            invalid.metadata.insert("role".into(), "supervisor".into());
            assert!(!invalid.allows_model_tool_execution("work_dispatch"));
            assert!(invalid.allows_model_tool_execution("session_history"));
        }
        for name in [
            "default::session_control",
            "vendor::session_control",
            "exec_command",
            "Write",
        ] {
            assert!(!supervisor.allows_model_tool_execution(name), "{name}");
        }
        let child = Session::new_child_of("child", &supervisor, "model", "child");
        assert_eq!(child.supervisor_incarnation_id(), None);
        let mut ordinary = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
        ordinary.set_root_orchestration_only(true).unwrap();
        ordinary.metadata.insert("role".into(), "supervisor".into());
        assert!(!ordinary.allows_model_tool_execution("work_dispatch"));
        assert!(!ordinary.allows_model_tool_execution("ticket_create"));
        assert!(ordinary.allows_model_tool_execution("session_history"));
    }

    #[test]
    fn thinking_mode_is_a_derived_root_policy_independent_of_effort() {
        use crate::ReasoningEffort;
        let mut root = Session::new("ultra-root", "model");
        root.reasoning_effort = Some(ReasoningEffort::Max);
        root.set_root_orchestration_prompt_enabled(true);
        assert_eq!(root.root_thinking_mode(), RootThinkingMode::Standard);
        root.set_root_orchestration_only(true).unwrap();
        let persisted = serde_json::to_value(&root).unwrap();
        assert!(
            persisted.get("thinking_mode").is_none(),
            "no second persisted authority"
        );
        let reloaded: Session = serde_json::from_value(persisted.clone()).unwrap();
        assert_eq!(reloaded.root_thinking_mode(), RootThinkingMode::Ultra);
        assert_eq!(reloaded.reasoning_effort, Some(ReasoningEffort::Max));
        assert_eq!(
            serde_json::to_value(&reloaded).unwrap(),
            persisted,
            "projection never writes"
        );
        let mut child = Session::new_child_of("ultra-child", &reloaded, "model", "child");
        assert_eq!(child.root_thinking_mode(), RootThinkingMode::Standard);
        assert_eq!(child.reasoning_effort, None);
        child.root_orchestration_only = true;
        assert_eq!(
            child.root_thinking_mode(),
            RootThinkingMode::Standard,
            "raw child bool has no authority"
        );
        assert_eq!(
            child.set_root_orchestration_only(true),
            Err(RootToolAuthorityError::NotRoot)
        );
        assert_eq!(
            serde_json::to_string(&RootThinkingMode::Ultra).unwrap(),
            "\"ultra\""
        );
        assert_eq!(
            serde_json::from_str::<RootThinkingMode>("\"standard\"").unwrap(),
            RootThinkingMode::Standard
        );
        assert!(serde_json::from_str::<RootThinkingMode>("\"max\"").is_err());
        assert!(serde_json::from_str::<ReasoningEffort>("\"ultra\"").is_err());
    }

    #[test]
    fn canonical_and_legacy_thinking_selectors_share_one_boolean_request() {
        assert_eq!(RootThinkingMode::resolve_selection(None, None), Ok(None));
        for enabled in [false, true] {
            let mode = RootThinkingMode::from_enabled(enabled);
            assert_eq!(
                RootThinkingMode::resolve_selection(Some(mode), None),
                Ok(Some(enabled))
            );
            assert_eq!(
                RootThinkingMode::resolve_selection(None, Some(enabled)),
                Ok(Some(enabled))
            );
            assert_eq!(
                RootThinkingMode::resolve_selection(Some(mode), Some(enabled)),
                Ok(Some(enabled))
            );
            assert_eq!(
                RootThinkingMode::resolve_selection(Some(mode), Some(!enabled)),
                Err(RootThinkingModeConflict)
            );
        }
    }

    #[test]
    fn root_selection_is_persistent_and_child_does_not_inherit_it() {
        let mut root = Session::new("root", "model");
        root.set_root_orchestration_only(true).unwrap();
        assert_eq!(root.root_tool_authority_revision, 1);
        let reloaded: Session =
            serde_json::from_str(&serde_json::to_string(&root).unwrap()).unwrap();
        assert!(reloaded.root_orchestration_only_enabled());
        let mut child = Session::new_child_of("child", &reloaded, "model", "child");
        assert!(!child.root_orchestration_only_enabled());
        assert_eq!(child.root_tool_authority_revision, 0);
        assert_eq!(
            child.set_root_orchestration_only(false),
            Err(RootToolAuthorityError::NotRoot)
        );
        assert!(child.allows_model_tool_execution("Bash"));
    }

    #[test]
    fn ordinary_root_thinking_modes_have_the_same_tool_eligibility() {
        let mut root = Session::new("root", "model");
        for (ultra, revision) in [(false, 0), (true, 1), (true, 1), (false, 2)] {
            root.set_root_orchestration_only(ultra).unwrap();
            assert_eq!(root.root_tool_authority_revision, revision);
            assert!(!root.model_orchestration_only_enabled());
            for tool in [
                "memory",
                "browser_eval",
                "load_skill",
                "workflow_run",
                "mcp__x__read",
            ] {
                assert!(root.allows_model_tool_execution(tool), "{tool}");
            }
            for tool in [
                "project_manager_work",
                "work_overview",
                "work_dispatch",
                "supervisor_log_monitor",
                "personal_ledger",
                "personal_followup",
            ] {
                assert!(!root.allows_model_tool_execution(tool), "{tool}");
            }
        }
    }

    #[test]
    fn durable_refresh_adopts_current_thinking_mode_and_rejects_stale_snapshots() {
        let mut running = Session::new("root", "model");
        let mut durable = running.clone();
        durable.set_root_orchestration_only(true).unwrap();
        running.adopt_root_tool_authority_from(&durable).unwrap();
        assert_eq!(running.root_thinking_mode(), RootThinkingMode::Ultra);
        assert!(running.allows_model_tool_execution("memory"));
        assert_eq!(
            durable.adopt_root_tool_authority_from(&Session::new("root", "model")),
            Err(RootToolAuthorityError::StaleSnapshot)
        );
        durable.set_root_orchestration_only(false).unwrap();
        running.adopt_root_tool_authority_from(&durable).unwrap();
        assert_eq!(running.root_thinking_mode(), RootThinkingMode::Standard);
        assert!(running.allows_model_tool_execution("memory"));
    }

    #[test]
    fn durable_refresh_rejects_a_different_birth_identity_or_lineage() {
        let running = Session::new("root", "model");
        let mut other_birth = running.clone();
        other_birth.created_at += chrono::Duration::microseconds(1);
        assert_eq!(
            running.clone().adopt_root_tool_authority_from(&other_birth),
            Err(RootToolAuthorityError::StaleSnapshot)
        );

        let mut other_identity = running.clone();
        other_identity.authority_identity = super::super::SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        assert_eq!(
            running
                .clone()
                .adopt_root_tool_authority_from(&other_identity),
            Err(RootToolAuthorityError::StaleSnapshot)
        );

        let mut other_lineage = running.clone();
        other_lineage.root_session_id = "another-root".into();
        assert_eq!(
            running
                .clone()
                .adopt_root_tool_authority_from(&other_lineage),
            Err(RootToolAuthorityError::StaleSnapshot)
        );
        other_lineage = running.clone();
        other_lineage.spawn_depth = 1;
        assert_eq!(
            running
                .clone()
                .adopt_root_tool_authority_from(&other_lineage),
            Err(RootToolAuthorityError::StaleSnapshot)
        );

        // Legacy Roots can omit this derived field without changing lineage.
        let mut legacy = running.clone();
        legacy.root_session_id.clear();
        legacy.adopt_root_tool_authority_from(&running).unwrap();
    }

    #[test]
    fn supervisor_selection_rejects_legacy_plan_or_workflow_that_needs_other_tools() {
        let mut root = Session::new(crate::DEFAULT_SUPERVISOR_SESSION_ID, "model");
        root.authority_identity = crate::SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        let runtime = AgentRuntimeState {
            plan_mode: Some(PlanModeState {
                entered_at: chrono::Utc::now(),
                pre_permission_mode: "default".to_string(),
                plan_file_path: None,
                status: PlanModeStatus::Exploring,
            }),
            ..AgentRuntimeState::default()
        };
        root.agent_runtime_state = Some(runtime);
        assert_eq!(
            root.set_root_orchestration_only(true),
            Err(RootToolAuthorityError::LegacyPlanActive)
        );
        root.agent_runtime_state = None;
        root.set_selected_skill_ids(vec!["workflow".to_string()]);
        assert_eq!(
            root.set_root_orchestration_only(true),
            Err(RootToolAuthorityError::WorkflowSelected)
        );
        root.clear_selected_skill_ids();
        root.set_root_orchestration_only(true).unwrap();
        root.set_selected_skill_ids(vec!["workflow".to_string()]);
        assert_eq!(
            root.validate_root_orchestration_compatibility(),
            Err(RootToolAuthorityError::WorkflowSelected)
        );
    }

    #[test]
    fn live_authority_adoption_resets_prior_model_context_epoch() {
        for enabled in [false, true] {
            let mut running = Session::new("root", "model");
            if !enabled {
                running.set_root_orchestration_only(true).unwrap();
            }
            running.model_context_state = Some(ModelContextState {
                prefix_epoch: 4,
                cache_scope_sha256: Some("prior-provider-scope".to_string()),
                ..ModelContextState::default()
            });
            let mut durable = running.clone();
            durable.set_root_orchestration_only(enabled).unwrap();
            running.adopt_root_tool_authority_from(&durable).unwrap();
            let context = running.model_context_state.as_ref().unwrap();
            assert_eq!(context.prefix_epoch, 5);
            assert!(context.cache_scope_sha256.is_none());
            assert_eq!(
                context.last_reset_reason,
                Some(ModelContextResetReason::CacheScopeChanged)
            );
        }
    }

    #[test]
    fn live_authority_adoption_preserves_all_missed_mode_resets() {
        let mut running = Session::new("root", "model");
        running.model_context_state = Some(ModelContextState {
            prefix_epoch: 4,
            cache_scope_sha256: Some("old scope".into()),
            ..Default::default()
        });
        running
            .activate_provider_transcript_route(
                super::super::provider_transcript::ProviderFamily::OpenAi,
                super::super::provider_transcript::ProviderProtocol::OpenAiResponsesV1,
                &"a".repeat(64),
            )
            .unwrap();
        let mut durable = running.clone();
        durable.set_root_orchestration_only(true).unwrap();
        // A prepared round between selections makes the second reset a new
        // ledger boundary rather than the existing pending-reset coalescing.
        durable
            .model_context_state
            .as_mut()
            .unwrap()
            .cache_scope_sha256 = Some("new scope".into());
        durable.set_root_orchestration_only(false).unwrap();
        assert_eq!(running.root_thinking_mode(), durable.root_thinking_mode());
        running.adopt_root_tool_authority_from(&durable).unwrap();
        assert_eq!(running.model_context_state, durable.model_context_state);
        assert_eq!(
            running.model_context_state.as_ref().unwrap().prefix_epoch,
            6
        );
        assert_eq!(running.provider_transcript, durable.provider_transcript);
        // A recovery-only epoch advance must preserve current owner work.
        running
            .model_context_state
            .as_mut()
            .unwrap()
            .cache_scope_sha256 = Some("owner scope".into());
        let owner_context = running.model_context_state.clone();
        durable.root_mode_transition_epoch += 1;
        running.adopt_root_tool_authority_from(&durable).unwrap();
        assert_eq!(running.model_context_state, owner_context);
    }

    fn project_manager() -> Session {
        let mut manager = Session::new("manager", "model");
        manager.set_project_id_meta(ProjectId::new().to_string());
        manager
            .metadata
            .insert(PROJECT_MANAGER_SESSION_HINT.to_string(), manager.id.clone());
        manager
    }

    /// The Project Manager works directly. Its exposed surface must contain the
    /// tools that let it do the work, and must never expose a delegation route
    /// it cannot use: that combination is what made a Manager delegate, get
    /// rejected, and lose the run (#3884, #3796).
    #[test]
    fn project_manager_exposes_work_tools_and_only_usable_delegation() {
        let manager = project_manager();
        assert!(manager.is_project_manager_session());
        for name in [
            "project_manager_work",
            "SubAgent",
            "Read",
            "Grep",
            "Glob",
            "GetFileInfo",
            "ViewImage",
            "Edit",
            "Write",
            "exec_command",
            "write_stdin",
            "session_history_current",
            "session_message",
        ] {
            assert!(
                manager.allows_model_tool_execution(name),
                "Project Manager lost {name}"
            );
        }
        // Supervisor-only Work routes stay out: the Manager owns exactly its
        // own Project through project_manager_work.
        for name in [
            "work_dispatch",
            "work_update",
            "work_project_manager",
            "session_control",
            "supervisor_log_monitor",
            "personal_ledger",
            "personal_followup",
        ] {
            assert!(
                !manager.allows_model_tool_execution(name),
                "Project Manager must not reach {name}"
            );
        }
    }

    /// The marker is not authority on its own: it needs a real Project binding
    /// and the Session's own Root identity.
    #[test]
    fn project_manager_marker_without_project_or_root_grants_nothing() {
        let mut unbound = Session::new("manager", "model");
        unbound
            .metadata
            .insert(PROJECT_MANAGER_SESSION_HINT.to_string(), unbound.id.clone());
        assert!(!unbound.is_project_manager_session());
        assert!(!unbound.allows_model_tool_execution("project_manager_work"));

        let mut stale = project_manager();
        // A hint pointing at another Session's ID is stale, not authority.
        stale.metadata.insert(
            PROJECT_MANAGER_SESSION_HINT.to_string(),
            "another-session".to_string(),
        );
        assert!(!stale.is_project_manager_session());
        assert!(!stale.allows_model_tool_execution("project_manager_work"));
    }

    /// Ordinary Project Sessions must not inherit the Manager surface.
    #[test]
    fn ordinary_project_session_keeps_no_manager_authority() {
        let mut ordinary = Session::new("ordinary", "model");
        ordinary.set_project_id_meta(ProjectId::new().to_string());
        assert!(!ordinary.is_project_manager_session());
        assert!(!ordinary.allows_model_tool_execution("project_manager_work"));
        assert!(ordinary.allows_model_tool_execution("Edit"));
    }
}
