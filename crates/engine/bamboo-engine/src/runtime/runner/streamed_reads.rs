//! Private native Reads driven by provider backpressure. Work belongs to
//! this stream only. Dropping the response drops all unpublished results.
use super::{observation::Observation, tool_execution::ToolPolicyGuard};
use crate::runtime::config::AgentLoopConfig;
use bamboo_agent_core::tools::{
    PartialToolCall, ToolExecutionContext, ToolExecutionSessionFlags, ToolExecutor,
};
use bamboo_domain::{AgentHookPoint, Session, SessionCallerReference};
use bamboo_tools::tools::read::PreparedRead;
use futures::{future::BoxFuture, stream::FuturesUnordered, FutureExt, StreamExt};
use std::sync::Arc;

// Bound discarded work as well as retained file data (four 256 KiB inputs).
const MAX_READS: usize = 4;
type Pending<'a> = BoxFuture<'a, Option<Arc<PreparedRead>>>;

pub(crate) struct StreamReads<'a> {
    config: &'a AgentLoopConfig,
    tools: &'a Arc<dyn ToolExecutor>,
    policy: &'a ToolPolicyGuard,
    caller: SessionCallerReference,
    workspace: String,
    offered: [bool; MAX_READS],
    pending: FuturesUnordered<Pending<'a>>,
    pub(super) completed: Vec<Arc<PreparedRead>>,
}

impl<'a> StreamReads<'a> {
    pub(super) fn new(
        config: &'a AgentLoopConfig,
        session: &Session,
        tools: &'a Arc<dyn ToolExecutor>,
        policy: &'a ToolPolicyGuard,
    ) -> Option<Self> {
        if !Observation::ordinary_read(config, session)
            || !Observation::private_access(config, session)
            || !session.allows_model_tool_execution("Read")
            || config
                .hook_runner
                .has_hooks_for(AgentHookPoint::AfterModelCallUsage)
        {
            return None;
        }
        Some(Self {
            config,
            tools,
            policy,
            caller: SessionCallerReference::from(session),
            workspace: session
                .workspace_path_meta()
                .or_else(|| session.workspace.clone())?,
            offered: [false; MAX_READS],
            pending: FuturesUnordered::new(),
            completed: Vec::new(),
        })
    }

    /// Inspect only a bounded tool-only prefix during the checkpoint wait.
    /// Never finalize or synthesize IDs here. The raw frames belong to the
    /// normal stream consumer. It may finish a split argument or invalidate
    /// this candidate, but cannot schedule the same slot a second time.
    pub(super) fn offer_prefix(
        &mut self,
        frames: &[bamboo_llm::provider::Result<bamboo_llm::LLMChunk>],
    ) {
        use bamboo_llm::LLMChunk;
        let mut calls = bamboo_agent_core::ToolCallAccumulator::new();
        let mut remaining = MAX_READS * 16 * 1024;
        for frame in frames {
            let mut push = |index: Option<u32>, call: &bamboo_domain::ToolCall| {
                remaining = remaining
                    .checked_sub(call.id.len())?
                    .checked_sub(call.tool_type.len())?
                    .checked_sub(call.function.name.len())?
                    .checked_sub(call.function.arguments.len())?;
                if let Some(index) = index {
                    calls.update_indexed(index, call.clone());
                } else {
                    calls.update(call.clone());
                }
                (calls.parts().len() <= MAX_READS).then_some(())
            };
            match frame {
                Ok(LLMChunk::ToolCalls(parts)) => {
                    if parts.iter().any(|call| push(None, call).is_none()) {
                        return;
                    }
                }
                Ok(LLMChunk::ToolCallsIndexed(parts)) => {
                    if parts.iter().any(|(i, call)| push(Some(*i), call).is_none()) {
                        return;
                    }
                }
                Err(_) | Ok(LLMChunk::ProviderTranscriptItem(_)) => return,
                Ok(LLMChunk::Token(text)) if !text.is_empty() => return,
                _ => {}
            }
        }
        self.offer(calls.parts());
    }

    /// Both indexed deltas and whole calls flow through Bamboo's accumulator.
    /// A closed object is only a candidate. Never repair a partial argument.
    pub(crate) fn offer(&mut self, parts: &[PartialToolCall]) {
        let cap = self.config.max_tool_calls_per_round.min(MAX_READS);
        if parts.len() > cap || parts.iter().any(|p| p.name != "Read") {
            return;
        }
        // One offer is a single observation. Siblings share only this read,
        // never executor permits, another frame or formal tool admission.
        let mut permission = None;
        for (i, part) in parts.iter().enumerate() {
            if self.offered[i] || part.index.is_some_and(|n| n as usize != i) {
                continue;
            }
            let Some((call, args)) = part.complete_object() else {
                continue;
            };
            self.offered[i] = true;
            if !self.policy.permits_read_candidate(&call)
                || !bamboo_tools::parallel::ToolCallRuntime::supports_parallel(self.tools, &call)
                || parts.iter().filter(|p| p.id == call.id).count() != 1
            {
                continue;
            }
            let caller = self.caller.clone();
            let workspace = self.workspace.clone();
            let permission = permission
                .get_or_insert_with(|| {
                    Self::permission(self.config, caller.clone(), workspace.clone()).shared()
                })
                .clone();
            let tools = self.tools;
            self.pending.push(Box::pin(async move {
                let flags = permission.await?;
                let ctx = ToolExecutionContext {
                    session_id: Some(&caller.session_id),
                    root_session_id: Some(&caller.root_session_id),
                    auto_approve_permissions: flags.auto_approve_permissions,
                    bypass_permissions: flags.bypass_permissions,
                    plan_read_only: flags.plan_read_only,
                    pre_parsed_args: Some(&args),
                    ..ToolExecutionContext::none(&call.id)
                };
                let executor = tools.exact_tool_owner("Read")?;
                if !executor.local_tool_is_native_builtin("Read")
                    || !executor.permits_streamed_read(&call, &ctx).await
                {
                    return None;
                }
                PreparedRead::prepare(caller, workspace, call, args).await
            }));
        }
    }

    async fn permission(
        config: &AgentLoopConfig,
        caller: SessionCallerReference,
        workspace: String,
    ) -> Option<ToolExecutionSessionFlags> {
        let owner = config.persistence.as_ref()?.root_actor_writer()?;
        let started = std::time::Instant::now();
        let latest = config
            .storage
            .as_ref()?
            .load_tool_control_plane(&caller.session_id, Some(&owner))
            .await
            .ok()??;
        tracing::debug!(target: "bamboo.session_persistence", phase="private_read_authority",
            elapsed_us=started.elapsed().as_micros() as u64, "Read candidate authority observed");
        if !caller.matches_session(&latest)
            || latest
                .workspace_path_meta()
                .or_else(|| latest.workspace.clone())
                .as_ref()
                != Some(&workspace)
            || latest.agent_runtime_state.is_none()
            || !latest.allows_model_tool_execution("Read")
            || !Observation::ordinary_read(config, &latest)
            || !Observation::private_access(config, &latest)
        {
            return None;
        }
        Some(ToolExecutionSessionFlags::from_session_and_configured_mode(
            &latest,
            config.permission_mode.unwrap_or_default(),
        ))
    }

    pub(crate) async fn drive(&mut self) {
        while let Some(result) = self.pending.next().await {
            if let Some(read) = result {
                self.completed.push(read);
            }
        }
    }
}
