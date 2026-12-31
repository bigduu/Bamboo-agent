//! Optional Host port for creating a new, explicitly scoped Ordinary Root.

use async_trait::async_trait;
use bamboo_agent_core::tools::{ToolError, ToolResult};
use bamboo_domain::{
    ProjectId, RootThinkingMode, SessionCallerReference, Storage, SupervisorReference,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupervisedRootCreateRequest {
    pub operation_id: uuid::Uuid,
    pub expected_state_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<ProjectId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    pub message: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub notify_on_material_event: bool,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "RootThinkingMode::deserialize_selection"
    )]
    pub thinking_mode: Option<RootThinkingMode>,
    /// Only Goal::prepare can opt a tool request into automatic dispatch.
    /// Serialize the selector for operation identity, never accept it on request.
    #[serde(default, skip_deserializing, skip_serializing_if = "Option::is_none")]
    pub ready_from: Option<bamboo_domain::GoalTaskSource>,
}

/// One independent Manager per objective, even when every objective belongs
/// to the same Project. Destination selection is explicit on this route.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Goal {
    scope: GoalScope,
    #[serde(default, deserialize_with = "super::deserialize_present")]
    ready_from: Option<bamboo_domain::GoalTaskSource>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum GoalScope {
    Standalone,
    Project,
}

impl Goal {
    pub(super) fn prepare(
        self,
        request: &mut SupervisedRootCreateRequest,
    ) -> Result<(), ToolError> {
        request.validate()?;
        match (self.scope, request.project_id.is_some()) {
            (GoalScope::Standalone,false) | (GoalScope::Project,true) => {},
            _ => return Err(ToolError::InvalidArguments(
                "goal.scope=project requires a verified project_id and workspace_path from scope. For intentionally unassigned work use goal.scope=standalone and omit both fields. Never infer a Project.".into()
            )),
        }
        // Keep this input stable across retries. The Host fingerprints these
        // bytes and checks the original caller, workspace and subscription.
        use bamboo_orchestration::managed_session::goal;
        let instruction = if let Some(source) = self.ready_from {
            request.ready_from = Some(source);
            request.thinking_mode.get_or_insert(RootThinkingMode::Ultra);
            goal::READY_INSTRUCTION
        } else {
            goal::INSTRUCTION
        };
        request.message.insert_str(0, instruction);
        request.notify_on_material_event = true;
        request.validate()
    }
}

impl SupervisedRootCreateRequest {
    pub fn validate(&self) -> Result<(), ToolError> {
        if let Some(source) = &self.ready_from {
            if self.thinking_mode != Some(RootThinkingMode::Ultra)
                || !self.notify_on_material_event
                || !self
                    .message
                    .starts_with(bamboo_orchestration::managed_session::goal::READY_INSTRUCTION)
            {
                return Err(ToolError::InvalidArguments(
                    "goal.ready_from requires an Ultra Manager with material notifications".into(),
                ));
            }
            source
                .validate()
                .map_err(|error| ToolError::InvalidArguments(error.into()))?;
        }
        if self.project_id.is_some() != self.workspace_path.is_some() {
            return Err(ToolError::invalid_arguments("provide both project_id and workspace_path for Project work, or omit both for a standalone Session"));
        }
        if self.operation_id.is_nil()
            || self
                .workspace_path
                .as_ref()
                .is_some_and(|path| path.trim().is_empty() || path.len() > 4096)
            || self.message.trim().is_empty()
            || self.message.len() > bamboo_engine::session_messaging::MAX_SUPERVISOR_FOLLOWUP_BYTES
            || self.title.as_ref().is_some_and(|title| {
                title.trim().is_empty() || title.chars().count() > 256 || title.len() > 1024
            })
        {
            return Err(ToolError::invalid_arguments("create requires a non-nil operation UUID, instruction (1..=16384 UTF-8 bytes), optional workspace (1..=4096 UTF-8 bytes), and optional non-empty title (at most 256 characters/1024 bytes)"));
        }
        Ok(())
    }
}

/// Only a Host with canonical Root creation, Project/workspace validation and
/// scoped management/Inbox writers installs this port. Arguments contain no
/// caller identity, pre-existing target, permissions or private prompt.
#[async_trait]
pub trait SupervisedRootCreatePort: Send + Sync {
    async fn scope(&self, supervisor: &SupervisorReference) -> Result<ToolResult, ToolError>;
    async fn create(
        &self,
        supervisor: &SupervisorReference,
        request: SupervisedRootCreateRequest,
    ) -> Result<ToolResult, ToolError>;

    /// Model-facing calls retain the complete original execution observation.
    /// Unsupported/custom legacy ports cannot reconstruct it from a new read.
    async fn scope_observed(
        &self,
        _caller: &SessionCallerReference,
    ) -> Result<ToolResult, ToolError> {
        Err(ToolError::execution(
            "original-caller Root scope is unsupported",
        ))
    }

    async fn create_observed(
        &self,
        _caller: &SessionCallerReference,
        _request: SupervisedRootCreateRequest,
    ) -> Result<ToolResult, ToolError> {
        Err(ToolError::execution(
            "original-caller Root creation is unsupported",
        ))
    }
}

/// Role-neutral Host seam. A caller reference identifies the original lifetime;
/// the implementation must authorize its current Project/workspace scope and
/// reuse the canonical Root/Inbox/idempotency writers. It is not a model grant.
#[async_trait]
pub trait SessionRootCreatePort: Send + Sync {
    /// Read-only observation. A successful probe is never a creation permit.
    async fn creation_available(&self, caller: &SessionCallerReference) -> bool {
        self.scope(caller).await.is_ok_and(|scope| scope.success)
    }

    async fn scope(&self, caller: &SessionCallerReference) -> Result<ToolResult, ToolError>;
    async fn create(
        &self,
        caller: &SessionCallerReference,
        request: SupervisedRootCreateRequest,
    ) -> Result<ToolResult, ToolError>;
}

/// Compatibility adapter for the currently installed Host authorization. Keep
/// every existing singleton/scope/birth/Project/Inbox guard in the old writer.
/// Other callers require a separately installed, scoped Host implementation.
pub struct SupervisorRootCreateAdapter {
    creator: Arc<dyn SupervisedRootCreatePort>,
    storage: Arc<dyn Storage>,
}

impl SupervisorRootCreateAdapter {
    pub fn new(creator: Arc<dyn SupervisedRootCreatePort>, storage: Arc<dyn Storage>) -> Self {
        Self { creator, storage }
    }

    async fn authorize(
        &self,
        caller: &SessionCallerReference,
    ) -> Result<SupervisorReference, ToolError> {
        let canonical = self
            .storage
            .load_execution_admission_snapshot(&caller.session_id)
            .await
            .map_err(|error| {
                ToolError::Execution(format!("Session Root authority read failed: {error}"))
            })?
            .ok_or_else(|| ToolError::execution("Session Root caller is unavailable"))?;
        canonical
            .check_execution_compatibility()
            .map_err(ToolError::execution)?;
        if !caller.matches_session(&canonical) {
            return Err(ToolError::execution(
                "Session Root caller lifetime or authority changed",
            ));
        }
        let incarnation_id = canonical.supervisor_incarnation_id().ok_or_else(|| {
            ToolError::execution("session_root_scope_unavailable: this Host has no Root creation grant adapter for the caller")
        })?;
        Ok(SupervisorReference {
            session_id: canonical.id,
            incarnation_id,
        })
    }
}

#[async_trait]
impl SessionRootCreatePort for SupervisorRootCreateAdapter {
    async fn scope(&self, caller: &SessionCallerReference) -> Result<ToolResult, ToolError> {
        self.creator.scope(&self.authorize(caller).await?).await
    }

    async fn create(
        &self,
        caller: &SessionCallerReference,
        request: SupervisedRootCreateRequest,
    ) -> Result<ToolResult, ToolError> {
        let supervisor = self.authorize(caller).await?;
        self.creator.create(&supervisor, request).await
    }
}

pub(super) fn request_schema() -> Value {
    json!({
        "type":"object", "additionalProperties":false,
        "properties": {
            "operation_id":{"type":"string", "format":"uuid", "description":"Fresh non-nil UUID for one creation. Reuse exactly this UUID and every request field after an uncertain response; never allocate another operation to recover it."},
            "expected_state_revision":{"type":"integer", "minimum":0, "description":"Exact management state_revision returned by scope. A new operation must reload scope after a conflict; exact retries keep the original request."},
            "project_id":{"type":["string","null"], "minLength":1, "description":"For Project work, use the verified Project ID from scope. This saved assignment determines the new Session's Project memory scope. Omit both location fields for a standalone assignment."},
            "workspace_path":{"type":["string","null"], "minLength":1, "maxLength":4096, "description":"For Project work, use its registered project_path or the requested workspace already bound to that Project. Omit both location fields to use the standalone Session's own workspace."},
            "message":{"type":"string", "minLength":1, "maxLength":16384, "description":"One explicit first instruction, at most 16 KiB UTF-8. No private caller history is copied."},
            "title":{"type":["string","null"], "minLength":1, "maxLength":256},
            "notify_on_material_event":{"type":"boolean", "default":false, "description":"Set true for new Supervisor work when scope.create_material_notifications is true. Subscribe on the initial instruction to durable blocker and Worker summary notices from its exact Run. Keep this flag on exact retries."},
            "thinking_mode":{"type":"string", "enum":["standard","ultra"], "description":"Omit to start a Standard Root. The canonical Supervisor may choose Ultra for a Root that coordinates its own SubAgents. The new Root can execute shell commands under its own tool policy and permissions. Keep this selection on exact retries."}
        },
        "required":["operation_id","expected_state_revision","message"]
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manager_requires_an_explicit_destination_and_reuses_one_operation() {
        use super::super::SessionControlArgs;
        let request = json!({"operation_id":uuid::Uuid::new_v4(),"expected_state_revision":4,"message":"Review compatibility"});
        let prepare = |goal: Value,
                       request: Value|
         -> Result<SupervisedRootCreateRequest, String> {
            let SessionControlArgs::Create { mut request, goal } =
                serde_json::from_value(json!({"action":"create","request":request,"goal":goal}))
                    .map_err(|e| e.to_string())?
            else {
                unreachable!()
            };
            goal.unwrap()
                .prepare(&mut request)
                .map_err(|e| e.to_string())?;
            Ok(request)
        };
        let assigned = json!({"scope":"project"});
        let independent = json!({"scope":"standalone"});
        for invalid in [
            json!(null),
            json!({}),
            json!({"scope":"auto"}),
            assigned.clone(),
        ] {
            assert!(prepare(invalid, request.clone()).is_err());
        }
        let selector = json!({"task_version": 3, "targets":["G"]});
        let snapshot = json!({"scope":"standalone","ready_from":selector});
        let ready = prepare(snapshot.clone(), request.clone()).unwrap();
        assert_eq!(ready.thinking_mode, Some(RootThinkingMode::Ultra));
        assert!(ready.notify_on_material_event && !ready.message.contains("task_version"));
        assert_eq!(
            serde_json::to_value(&ready).unwrap()["ready_from"],
            selector
        );
        let mut checked = snapshot.clone();
        checked["ready_from"]["verify_results"] = json!(true);
        let enabled = prepare(checked.clone(), request.clone()).unwrap();
        assert_eq!(
            serde_json::to_value(&enabled).unwrap()["ready_from"],
            checked["ready_from"]
        );
        assert_eq!(ready.message, enabled.message);
        checked["ready_from"]["verify_results"] = json!(false);
        let disabled = prepare(checked, request.clone()).unwrap();
        assert_eq!(
            serde_json::to_value(&disabled).unwrap()["ready_from"],
            selector
        );
        for bad in [
            json!(null),
            json!({"task_version":3,"targets":["G"],"verify_results":"true"}),
            json!({"task_version":3,"targets":["G"],"verify_results":null}),
            json!({"task_version":0,"targets":["G"]}),
            json!({"task_version":3,"targets":[]}),
            json!({"task_version":3,"targets":["G","G"]}),
            json!({"task_version":3,"targets":["G"],"session_id":"foreign"}),
        ] {
            assert!(prepare(
                json!({"scope":"standalone","ready_from":bad}),
                request.clone()
            )
            .is_err());
        }
        let mut direct = request.clone();
        direct["ready_from"] = selector;
        assert!(serde_json::from_value::<SupervisedRootCreateRequest>(direct).is_err());
        let mut standard = request.clone();
        standard["thinking_mode"] = json!("standard");
        assert!(prepare(snapshot, standard).is_err());
        let first = prepare(independent.clone(), request.clone()).unwrap();
        assert!(first.notify_on_material_event && first.project_id.is_none());
        assert!(first.message.contains("SubAgent intent=wait"));
        assert!(first.message.contains("Never repeat an uncertain write"));
        assert!(
            first.message.contains("Task graph") && first.message.ends_with("Review compatibility")
        );
        let retry = prepare(independent.clone(), request.clone()).unwrap();
        assert_eq!(
            serde_json::to_value(first).unwrap(),
            serde_json::to_value(retry).unwrap()
        );
        let mut explicit = request;
        explicit["project_id"] = json!("only-project");
        assert!(prepare(assigned.clone(), explicit.clone()).is_err());
        explicit["workspace_path"] = json!("/verified");
        assert!(prepare(independent, explicit.clone()).is_err());
        let bound = prepare(assigned.clone(), explicit.clone()).unwrap();
        assert_eq!(bound.project_id.unwrap().as_str(), "only-project");
        assert_eq!(bound.workspace_path.as_deref(), Some("/verified"));
        explicit["message"] = json!("x".repeat(16384));
        assert!(prepare(assigned, explicit).is_err());
    }

    #[test]
    fn standalone_location_is_optional_and_bound_requests_keep_their_wire_encoding() {
        let mut bound = json!({
            "operation_id":uuid::Uuid::new_v4(), "expected_state_revision":1,
            "project_id":"explicit-project", "workspace_path":"/explicit/worker",
            "message":"inspect", "title":null
        });
        let parsed: SupervisedRootCreateRequest = serde_json::from_value(bound.clone()).unwrap();
        parsed.validate().unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), bound);

        bound["project_id"] = Value::Null;
        let incomplete: SupervisedRootCreateRequest =
            serde_json::from_value(bound.clone()).unwrap();
        assert!(incomplete.validate().is_err());

        bound["workspace_path"] = Value::Null;
        let standalone: SupervisedRootCreateRequest =
            serde_json::from_value(bound.clone()).unwrap();
        standalone.validate().unwrap();
        let fields = bound.as_object_mut().unwrap();
        fields.remove("project_id");
        fields.remove("workspace_path");
        assert_eq!(serde_json::to_value(standalone).unwrap(), bound);
    }

    #[test]
    fn creation_request_rejects_authority_fields_empty_values_and_utf8_overflow() {
        let request = json!({
            "operation_id":uuid::Uuid::new_v4(), "expected_state_revision":1,
            "project_id":"explicit-project", "workspace_path":"/explicit/worker", "message":"inspect"
        });
        let parsed: SupervisedRootCreateRequest = serde_json::from_value(request.clone()).unwrap();
        parsed.validate().unwrap();
        for (field, value) in [
            ("operation_id", json!(uuid::Uuid::nil())),
            ("workspace_path", json!(" ")),
            ("message", json!(" ")),
            ("message", json!("界".repeat(5462))),
            ("title", json!("x".repeat(257))),
        ] {
            let mut invalid = request.clone();
            invalid[field] = value;
            let parsed: SupervisedRootCreateRequest = serde_json::from_value(invalid).unwrap();
            assert!(parsed.validate().is_err(), "{field}");
        }
        for field in [
            "supervisor",
            "target_session_id",
            "permission_mode",
            "root_orchestration_only",
            "system_prompt",
            "model_ref",
        ] {
            let mut invalid = request.clone();
            invalid[field] = json!("untrusted");
            assert!(
                serde_json::from_value::<SupervisedRootCreateRequest>(invalid).is_err(),
                "{field}"
            );
        }
    }
}
