//! Learn only the outcome the native shell can attest to. A successful exit
//! supplies no evidence for a model-authored reflection or an unrelated task.
use super::per_call::ToolExecutionOutcome;
use crate::project_context::{ProjectContextResolver, WorkspaceBindingStatus};
use crate::runtime::config::AgentLoopConfig;
use crate::runtime::counted_loop::{capture_native_shell, ShellInvocation, TestCommandStopOutcome};
use bamboo_agent_core::{tools::ToolExecutor, Session};
use bamboo_domain::{ProjectId, SessionCallerReference};
use bamboo_memory::memory_store::{
    Experience, Feedback, LearningKind, MemoryScope, MemoryStore, SectionId,
};
use std::{collections::HashMap, path::PathBuf};

pub(super) mod relevance;
mod start;
pub(super) use start::{Attempt, Start};
mod repair;
pub(in crate::runtime::runner) use repair::with_repair_writer;

// Only literals from this table can enter a lesson, never arguments, stdout,
// paths, environment, or the user's query. No wrappers or command composition.
const CHECKS: &[(&str, &str, &str)] = &[
    ("cargo test", "test", "测试"),
    ("cargo test --locked", "test", "测试"),
    ("cargo check", "cargo check", "编译检查"),
    ("cargo check --locked", "cargo check", "编译检查"),
    ("cargo fmt --check", "format", "格式检查"),
    ("npm test", "test", "测试"),
    ("pnpm test", "test", "测试"),
    ("go test ./...", "test", "测试"),
    ("pytest", "test", "测试"),
    ("python -m pytest", "test", "测试"),
];
type Check = (&'static str, &'static str, &'static str);

fn procedure((cmd, en, zh): Check) -> Experience {
    Experience {
        kind: LearningKind::Procedure,
        title: format!("Project check: {cmd}"),
        content: format!("Validation command at the project root: `{cmd}`. Check the current exit status before relying on it."),
        triggers: vec![cmd.into(), en.into(), zh.into()],
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Binding {
    birth: String,
    project: ProjectId,
    section: Option<SectionId>,
    workspace: PathBuf,
}

impl Binding {
    async fn current(session: &Session, config: &AgentLoopConfig) -> Option<Self> {
        let project = ProjectContextResolver::memory_read_identity_for_session(session)?;
        let caller = SessionCallerReference::from(session);
        Self::resolve(
            project,
            &caller,
            config.storage.as_deref()?,
            config.project_context_resolver.as_deref()?,
        )
        .await
    }

    async fn resolve(
        project: ProjectId,
        caller: &SessionCallerReference,
        storage: &dyn bamboo_agent_core::storage::Storage,
        resolver: &ProjectContextResolver,
    ) -> Option<Self> {
        if !caller.is_ordinary_root() {
            return None;
        }
        let live = ProjectContextResolver::live_memory_root(
            storage,
            &project,
            &caller.session_id,
            Some(caller),
        )
        .await?;
        if !live.allows_model_tool_execution("memory") {
            return None;
        }
        let context = resolver.resolve(&live, None).await.ok()??;
        let workspace = context.workspace?;
        if context.binding_status != WorkspaceBindingStatus::Registered
            || context.project.project_path.as_ref() != Some(&workspace)
        {
            return None;
        }
        let section = context
            .descriptions
            .section
            .map(|section| SectionId::parse(section.id))
            .transpose()
            .ok()?;
        Some(Self {
            birth: live.root_mode_birth_token(),
            project,
            section,
            workspace,
        })
    }

    fn scoped(&self, store: &MemoryStore) -> (MemoryStore, MemoryScope) {
        match &self.section {
            Some(section) => (
                store.for_section(&self.project, section),
                MemoryScope::Section,
            ),
            None => (store.for_project(&self.project), MemoryScope::Project),
        }
    }
}

impl Attempt {
    async fn record(
        &self,
        store: &MemoryStore,
        session: &Session,
        passed: bool,
    ) -> std::io::Result<()> {
        let (store, scope) = self.binding.scoped(store);
        // Retries in one Root can supply at most one success and one failure.
        // A later failure still suspends a rule even after a successful retry.
        let (suffix, feedback) = if passed {
            ("pass", Feedback::Verified)
        } else {
            ("fail", Feedback::Failed)
        };
        let event = format!("shell_{}_{suffix}", self.binding.birth);
        if store.skipped_for_input(session, scope, &self.id, &self.generation)? {
            return Ok(());
        }
        store
            .record_feedback_guarded(scope, &self.id, &self.generation, &event, feedback)
            .await?;
        Ok(())
    }
}

/// Lives only for the current run. Unknown, expired or moved handles never
/// produce feedback, even when a poll returns a successful terminal reply.
#[derive(Default, Debug, Clone)]
pub(super) struct Learning {
    repair: Option<Box<repair::Failure>>,
    pending: HashMap<String, Attempt>,
}

impl Learning {
    pub(super) async fn observe(
        &mut self,
        session: &Session,
        config: &AgentLoopConfig,
        tools: &dyn ToolExecutor,
        plan_read_only: bool,
        outcome: &ToolExecutionOutcome,
    ) {
        let start = outcome
            .portable_tool
            .as_ref()
            .and_then(|t| t.validation.as_deref().cloned());
        self.finish(session, config, tools, plan_read_only, outcome, start)
            .await;
    }

    async fn finish(
        &mut self,
        session: &Session,
        config: &AgentLoopConfig,
        tools: &dyn ToolExecutor,
        plan_read_only: bool,
        outcome: &ToolExecutionOutcome,
        start: Option<Attempt>,
    ) {
        let Some(tool) = outcome.portable_tool.as_ref() else {
            return;
        };
        let name = tool.execution_name();
        let args = tool.input();
        let Some(store) = config.project_dream_store.as_ref() else {
            return;
        };
        if !matches!(name, "exec_command" | "write_stdin")
            || plan_read_only
            || !outcome.post_tool_hook_eligible
            || outcome.rejected_before_dispatch
            || outcome.managed_running_violation
            || outcome.needs_human.is_some()
            || !session.allows_model_tool_execution("memory")
            || tools.exact_tool_owner("memory").is_none()
        {
            return;
        }
        let check = if name == "exec_command" {
            if args["interactive"] == true {
                return;
            }
            let Some(&check) = CHECKS.iter().find(|(cmd, _, _)| args["cmd"] == *cmd) else {
                return;
            };
            Some(check)
        } else {
            let Some(handle) = args["session_id"].as_str() else {
                return;
            };
            if !self.pending.contains_key(handle) {
                return;
            }
            if args["chars"].as_str().is_some_and(|text| !text.is_empty()) || args["eof"] == true {
                self.pending.remove(handle);
                return;
            }
            None
        };
        let Some(receipt) =
            capture_native_shell(&session.id, name, args, tools, outcome.result.as_ref().ok())
        else {
            return;
        };
        let attempt = match (receipt.invocation, check) {
            (
                ShellInvocation::Start {
                    directory: Some(path),
                },
                Some(check),
            ) => {
                let Some(attempt) = start else {
                    return;
                };
                if attempt.check != check
                    || Binding::current(session, config).await.as_ref() != Some(&attempt.binding)
                    || bamboo_config::paths::path_to_display_string(&attempt.binding.workspace)
                        != path
                {
                    return;
                }
                if let Some(handle) = receipt.pending_handle {
                    if self.pending.len() < 32 {
                        self.pending.insert(handle, attempt);
                    }
                    return;
                }
                attempt
            }
            (ShellInvocation::Poll(handle), None) => {
                if receipt.pending_handle.as_ref() == Some(&handle) {
                    return;
                }
                let Some(attempt) = self.pending.remove(&handle) else {
                    return;
                };
                if Binding::current(session, config).await.as_ref() != Some(&attempt.binding) {
                    return;
                }
                attempt
            }
            _ => return,
        };
        if let TestCommandStopOutcome::Exited { exit_code } = receipt.outcome {
            if let Err(error) = attempt.record(store, session, exit_code == 0).await {
                tracing::warn!(kind = ?error.kind(), "could not record validation evidence");
            }
        }
    }
}

#[cfg(test)]
pub(super) mod tests;
