use super::{procedure, Binding, Check, CHECKS};
use crate::{project_context::ProjectContextResolver, runtime::config::AgentLoopConfig};
use bamboo_agent_core::{storage::Storage, tools::ToolExecutor, Session, ToolCtx};
use bamboo_domain::{ProjectId, SessionCallerReference};
use bamboo_memory::memory_store::MemoryStore;
use bamboo_tools::tools::exec_command::StartObserver;
use std::{
    path::Path,
    sync::{Arc, OnceLock},
    time::Duration,
};

#[derive(Clone)]
pub(in crate::runtime::runner::tool_execution) struct Attempt {
    pub(super) binding: Binding,
    pub(super) check: Check,
    pub(super) id: String,
    pub(super) generation: String,
}

impl std::fmt::Debug for Attempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Attempt(..)")
    }
}

/// Created only for a literal recognized validation command. A synthetic
/// result, denied permission or non-native executor cannot fill the slot.
pub(in crate::runtime::runner::tool_execution) struct Start {
    pub(in crate::runtime::runner::tool_execution) attempt: OnceLock<Attempt>,
    call_id: String,
    caller: SessionCallerReference,
    project: ProjectId,
    check: Check,
    storage: Arc<dyn Storage>,
    resolver: Arc<ProjectContextResolver>,
    store: MemoryStore,
}

impl Start {
    pub(in crate::runtime::runner::tool_execution) fn prepare(
        session: Option<&Session>,
        config: &AgentLoopConfig,
        tools: &dyn ToolExecutor,
        plan: bool,
        name: &str,
        args: &serde_json::Value,
        call_id: &str,
    ) -> Option<Arc<Self>> {
        if name != "exec_command" || plan || args["interactive"] == true || args["service"] == true
        {
            return None;
        }
        let &check = CHECKS.iter().find(|(cmd, _, _)| args["cmd"] == *cmd)?;
        let session = session?;
        let caller = SessionCallerReference::from(session);
        if !caller.is_ordinary_root()
            || !session.allows_model_tool_execution("memory")
            || tools.exact_tool_owner("memory").is_none()
            || !tools
                .exact_tool_owner(name)?
                .local_tool_is_native_builtin(name)
        {
            return None;
        }
        Some(Arc::new(Self {
            attempt: OnceLock::new(),
            call_id: call_id.into(),
            caller,
            check,
            project: ProjectContextResolver::memory_read_identity_for_session(session)?,
            storage: config.storage.clone()?,
            resolver: config.project_context_resolver.clone()?,
            store: config.project_dream_store.clone()?,
        }))
    }

    async fn capture(&self, directory: &Path) -> Option<Attempt> {
        let binding = Binding::resolve(
            self.project.clone(),
            &self.caller,
            self.storage.as_ref(),
            &self.resolver,
        )
        .await?;
        if binding.workspace != directory {
            return None;
        }
        let (store, scope) = binding.scoped(&self.store);
        let claim = store
            .reflect_guarded(scope, &binding.birth, procedure(self.check))
            .await
            .ok()?;
        Some(Attempt {
            binding,
            check: self.check,
            id: claim.reflection.id,
            generation: claim.generation,
        })
    }
}

#[async_trait::async_trait]
impl StartObserver for Start {
    async fn before_spawn(&self, ctx: &ToolCtx, command: &str, directory: &Path) {
        if self.attempt.get().is_some()
            || ctx.plan_read_only
            || ctx.tool_call_id.as_ref() != self.call_id
            || ctx.session_id() != Some(self.caller.session_id.as_str())
            || ctx.executing_caller.as_deref() != Some(&self.caller)
            || command != self.check.0
        {
            return;
        }
        // Optional collection must never hold up an authorized command
        // indefinitely. Missing generations disable evidence for this run.
        if let Ok(Some(attempt)) =
            tokio::time::timeout(Duration::from_millis(150), self.capture(directory)).await
        {
            let _ = self.attempt.set(attempt);
        }
    }
}
