use bamboo_domain::ResultContext;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::RwLock;

use bamboo_llm::Config;
use bamboo_skills::access_control::{SkillAccessError, SkillSessionPort};
use bamboo_skills::runtime_metadata::validate_pinned_activation_metadata;
use bamboo_skills::{SessionSkillScope, SkillError, SkillManager, SkillStore};

use bamboo_agent_core::tools::ToolError;
use bamboo_agent_core::Session;
use bamboo_domain::ProjectId;

mod assembly;
mod catalog;
mod load_skill;
mod output_budget;
mod read_resource;

#[cfg(test)]
mod tests;

pub use assembly::{assemble_legacy_skill_tools, LegacySkillContextRegistry};
pub use catalog::{
    SelectedSkillSource, SkillInputFactory, SkillInputSession, SkillScopeLease, SkillsListTool,
    SkillsReadTool, MAX_SKILLS_LIST_BYTES,
};
pub use load_skill::LoadSkillTool;
pub use output_budget::skill_response_byte_budget;
pub use read_resource::ReadSkillResourceTool;

/// Shared calling conventions for scoped skill executors. Each host supplies
/// name resolution, ownership and dispatch. A child also supplies all three
/// permission methods so caller identity is checked before forwarding.
#[doc(hidden)]
#[macro_export]
macro_rules! impl_skill_executor {
    ($executor:ty, forward_permissions; $($method:item)*) => {
        $crate::impl_skill_executor! {
            $executor, checked_permissions;
            async fn check_permissions_for(
                &self,
                call: &ToolCall,
                ctx: &ToolExecutionContext<'_>,
            ) -> Result<Option<ToolOutcome>, ToolError> {
                self.tools.check_permissions_for(call, ctx).await
            }
            async fn check_permissions_for_exact(
                &self,
                call: &ToolCall,
                name: &str,
                ctx: &ToolExecutionContext<'_>,
            ) -> Result<Option<ToolOutcome>, ToolError> {
                self.tools
                    .check_permissions_for_exact(call, name, ctx)
                    .await
            }
            async fn check_permissions_for_resolved(
                &self,
                call: &ToolCall,
                name: &str,
                args: &serde_json::Value,
                ctx: &ToolExecutionContext<'_>,
            ) -> Result<Option<ToolOutcome>, ToolError> {
                self.tools
                    .check_permissions_for_resolved(call, name, args, ctx)
                    .await
            }
            $($method)*
        }
    };
    ($executor:ty, checked_permissions; $($method:item)*) => {
        #[::async_trait::async_trait]
        impl ::bamboo_agent_core::tools::ToolExecutor for $executor {
            async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
                self.execute_with_context(call, ToolExecutionContext::none(&call.id))
                    .await
            }
            async fn execute_with_context(
                &self,
                call: &ToolCall,
                ctx: ToolExecutionContext<'_>,
            ) -> Result<ToolResult, ToolError> {
                self.execute_with_context_outcome(call, ctx)
                    .await
                    .map(ToolOutcome::into_tool_result)
            }
            async fn execute_exact_with_context_outcome(
                &self,
                call: &ToolCall,
                name: &str,
                ctx: ToolExecutionContext<'_>,
            ) -> Result<ToolOutcome, ToolError> {
                self.dispatch(call, name, ctx).await
            }
            $($method)*
            $crate::forward_skill_tool_metadata!(tools);
        }
    };
}

/// Forward only synchronous metadata. Each Skill wrapper retains its own
/// caller checks, tool visibility and exact-owner routing.
#[doc(hidden)]
#[macro_export]
macro_rules! forward_skill_tool_metadata {
    ($inner:ident) => {
        fn tool_guidance(&self) -> Option<String> {
            self.$inner.tool_guidance()
        }
        fn tool_guidance_for(&self, exposed: &[&str]) -> Option<String> {
            self.$inner.tool_guidance_for(exposed)
        }
        fn tool_mutability(&self, name: &str) -> ::bamboo_agent_core::ToolMutability {
            self.$inner.tool_mutability(name)
        }
        fn call_mutability(
            &self,
            call: &::bamboo_agent_core::tools::ToolCall,
        ) -> ::bamboo_agent_core::ToolMutability {
            self.$inner.call_mutability(call)
        }
        fn tool_concurrency_safe(&self, name: &str) -> bool {
            self.$inner.tool_concurrency_safe(name)
        }
        fn call_concurrency_safe(&self, call: &::bamboo_agent_core::tools::ToolCall) -> bool {
            self.$inner.call_concurrency_safe(call)
        }
        fn call_parallel_classification(
            &self,
            call: &::bamboo_agent_core::tools::ToolCall,
        ) -> (::bamboo_agent_core::ToolMutability, bool) {
            self.$inner.call_parallel_classification(call)
        }
    };
}

/// Trusted, ephemeral invocation intent tied to one accepted host input.
#[derive(Clone, serde::Serialize)]
pub struct SkillCatalogInvocation {
    pub input_id: String,
    pub skills: std::collections::BTreeSet<String>,
}

/// Fresh actual-caller view. Ceiling is SDK/host authority, not UI selection.
/// None is unrestricted only after successful resolution of a known caller.
#[derive(Clone, serde::Serialize)]
pub struct SkillCatalogCaller {
    pub caller_id: String,
    pub session_id: String,
    pub input_id: String,
    pub ceiling: Option<std::collections::BTreeSet<String>>,
    pub invocation: Option<SkillCatalogInvocation>,
    pub mode: Option<String>,
    pub context_window: Option<i64>,
    pub metadata_tokens: Option<std::num::NonZeroUsize>,
    pub response_bytes: usize,
}

/// The host must resolve its actual caller and accepted Input N on every call.
/// Unknown, stale or unavailable bindings return Err; no runtime is wired here.
#[async_trait]
pub trait SkillCatalogCallerResolver: Send + Sync {
    async fn resolve(
        &self,
        ctx: &bamboo_agent_core::tools::ToolCtx,
    ) -> Result<SkillCatalogCaller, ToolError>;

    /// Resolve the actual preappend caller while its existing Session owner is
    /// borrowed. Implementations must read actual authority nonblockingly and
    /// never acquire/reenter Session or Config owners. Unknown, stale, busy or
    /// unavailable bindings deny. This is not an accepted-input or Source grant.
    /// Only the unwired borrowed-owner factory uses this additive contract;
    /// existing list/read and self-owned preparation retain async `resolve`.
    fn resolve_preappend(
        &self,
        _ctx: &bamboo_agent_core::tools::ToolCtx,
    ) -> Result<SkillCatalogCaller, ToolError> {
        Err(ToolError::execution(
            "Current preappend caller resolution is unavailable",
        ))
    }

    /// Synchronous acceptance check for the unwired preappend factory only.
    /// Read the same actual authority source nonblockingly and compare its full
    /// current caller/input binding, ceiling, invocation, mode and limits with
    /// `expected`. Unknown, changed, busy or unavailable authority must deny.
    /// Do not trust `expected` alone, block, await or reenter Config/Session
    /// owners: those owners remain held, but Source publication has released.
    /// This is an acceptance instant, not a lease for subsequent consumption.
    /// Existing list/read paths continue to use `resolve` exclusively.
    fn validate_current(
        &self,
        _ctx: &bamboo_agent_core::tools::ToolCtx,
        _expected: &SkillCatalogCaller,
    ) -> Result<(), ToolError> {
        Err(ToolError::execution(
            "Current Skill caller authority validation is unavailable",
        ))
    }
}

pub(super) const MAX_RESOURCE_CONTENT_CHARS: usize = 50_000;

#[derive(Clone)]
pub(super) struct SkillToolAccess {
    pub(super) skill_manager: Arc<SkillManager>,
    config: Arc<RwLock<Config>>,
    pub(super) session_repo: bamboo_engine::SessionRepository,
    project_store: Option<Arc<bamboo_projects::ProjectStore>>,
}

fn skill_store_error(error: SkillError) -> ToolError {
    ToolError::Execution(format!("Failed to resolve session skill store: {error}"))
}

impl SkillToolAccess {
    pub(super) fn new(
        skill_manager: Arc<SkillManager>,
        config: Arc<RwLock<Config>>,
        session_repo: bamboo_engine::SessionRepository,
    ) -> Self {
        Self {
            skill_manager,
            config,
            session_repo,
            project_store: None,
        }
    }

    pub(super) fn with_project_store(
        mut self,
        project_store: Arc<bamboo_projects::ProjectStore>,
    ) -> Self {
        self.project_store = Some(project_store);
        self
    }

    pub(super) async fn session_for_context(&self, session_id: Option<&str>) -> Option<Session> {
        self.session_repo.load(session_id?).await
    }

    pub(super) async fn skill_store(
        &self,
        session_id: Option<&str>,
    ) -> Result<Arc<SkillStore>, ToolError> {
        let scope = self.session_skill_scope(session_id).await?;
        scope
            .store(&self.skill_manager)
            .await
            .map_err(skill_store_error)
    }

    /// Resolve using the same owned Session already validated by the caller.
    #[cfg(test)]
    pub(super) async fn skill_store_for_session(
        &self,
        session: &Session,
    ) -> Result<Arc<SkillStore>, ToolError> {
        let scope = self.skill_scope_for_session(session)?;
        scope
            .store(&self.skill_manager)
            .await
            .map_err(skill_store_error)
    }

    async fn session_skill_scope(
        &self,
        session_id: Option<&str>,
    ) -> Result<SessionSkillScope, ToolError> {
        let session_id = session_id.ok_or_else(|| {
            ToolError::execution("Skill runtime tools require a session_id in tool context")
        })?;
        let session = self
            .session_for_context(Some(session_id))
            .await
            .ok_or_else(|| {
                ToolError::Execution(format!(
                    "Session '{session_id}' not found while resolving skill workspace"
                ))
            })?;
        self.skill_scope_for_session(&session)
    }

    fn skill_scope_for_session(&self, session: &Session) -> Result<SessionSkillScope, ToolError> {
        let session_id = &session.id;
        let workspace = session.workspace_path_meta().map(PathBuf::from);
        let project = match session.project_id_meta() {
            Some(raw_project_id) => {
                let project_id = ProjectId::parse(&raw_project_id).map_err(|error| {
                    ToolError::Execution(format!(
                        "Session '{session_id}' has invalid Project identity: {error}"
                    ))
                })?;
                let project_store = self.project_store.as_ref().ok_or_else(|| {
                    ToolError::execution("Assigned Project skill resolution is unavailable")
                })?;
                project_store
                    .get(&project_id)
                    .map_err_context("Assigned Project is unavailable", ToolError::Execution)?;
                Some((
                    project_id.clone(),
                    project_store.paths().project_home(&project_id),
                ))
            }
            None => None,
        };
        Ok(SessionSkillScope { workspace, project })
    }

    pub(super) async fn pin_current_activation(
        &self,
        session_id: &str,
        selected_skill_ids: &[String],
        selected_skill_mode: Option<&str>,
    ) -> Result<(), ToolError> {
        let scope = self.session_skill_scope(Some(session_id)).await?;
        let result = match scope.project {
            Some((project_id, project_home)) => {
                self.skill_manager
                    .pin_current_activation_for_project_workspace(
                        &project_id,
                        &project_home,
                        scope.workspace.as_deref(),
                        session_id,
                        selected_skill_ids,
                        selected_skill_mode,
                    )
                    .await
            }
            None => {
                self.skill_manager
                    .pin_current_activation_for_workspace(
                        session_id,
                        scope.workspace.as_deref(),
                        selected_skill_ids,
                        selected_skill_mode,
                    )
                    .await
            }
        };
        result
            .map(|_| ())
            .map_err_context("Failed to pin workflow activation", ToolError::Execution)
    }
}

/// Validate Bamboo runner-owned immutable activation metadata. Returns `false`
/// only for legacy/direct-tool callers that have no generation marker and may
/// establish their pin lazily.
pub(super) async fn validate_runtime_activation(
    access: &SkillToolAccess,
    store: &SkillStore,
    session_id: &str,
    skill_id: &str,
) -> Result<bool, ToolError> {
    let session = access
        .session_for_context(Some(session_id))
        .await
        .ok_or_else(|| ToolError::Execution(format!("Session '{session_id}' not found")))?;
    let descriptor = store.activation_descriptor(session_id).await;
    let validated =
        validate_pinned_activation_metadata(&session.metadata, descriptor.as_ref(), Some(skill_id))
            .map_err(ToolError::Execution)?;
    if validated {
        bamboo_skills::access_control::ensure_skill_enabled(access, skill_id)
            .await
            .map_err(skill_access_error_to_tool_error)?;
    }
    Ok(validated)
}

pub(super) async fn validate_runtime_activation_descriptor(
    access: &SkillToolAccess,
    descriptor: &bamboo_skills::SkillActivationDescriptor,
    session_id: &str,
    skill_id: &str,
) -> Result<bool, ToolError> {
    let session = access
        .session_for_context(Some(session_id))
        .await
        .ok_or_else(|| ToolError::Execution(format!("Session '{session_id}' not found")))?;
    validate_pinned_activation_metadata(&session.metadata, Some(descriptor), Some(skill_id))
        .map_err(ToolError::Execution)
}

#[async_trait]
impl SkillSessionPort for SkillToolAccess {
    async fn load_session_metadata(&self, session_id: &str) -> Option<HashMap<String, String>> {
        self.session_for_context(Some(session_id))
            .await
            .map(|session| session.metadata.clone())
    }

    async fn save_metadata_updates(
        &self,
        session_id: &str,
        updates: &[(String, Option<String>)],
    ) -> Result<(), String> {
        let mut session = self
            .session_repo
            .try_load(session_id)
            .await
            .stringify_err()?
            .ok_or_else(|| format!("Session '{session_id}' not found"))?;

        for (key, value) in updates {
            if let Some(val) = value {
                session.metadata.insert(key.clone(), val.clone());
            } else {
                session.metadata.remove(key);
            }
        }

        self.session_repo.save(&mut session).await.stringify_err()?;

        Ok(())
    }

    async fn disabled_skill_ids(&self) -> HashSet<String> {
        let config = self.config.read().await;
        config.disabled_skill_ids().into_iter().collect()
    }
}

pub(super) fn skill_access_error_to_tool_error(error: SkillAccessError) -> ToolError {
    match error {
        SkillAccessError::NotAllowed(msg)
        | SkillAccessError::NotLoaded(msg)
        | SkillAccessError::SessionRequired(msg)
        | SkillAccessError::SessionNotFound(msg)
        | SkillAccessError::PersistenceError(msg) => ToolError::Execution(msg),
    }
}

#[cfg(test)]
mod catalog_tests;
