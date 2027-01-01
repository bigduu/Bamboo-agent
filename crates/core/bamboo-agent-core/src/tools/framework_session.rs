//! In-process Host proof for a concrete framework Session tool instance.
//!
//! Neither a schema name nor an execution-contract string can mint this value.
//! The trusted Host factory binds an actual Tool Arc and its complete native
//! permission chain. This is deliberately not a transport or persisted grant.

use super::{
    Tool, ToolCall, ToolClass, ToolCtx, ToolError, ToolExecutionContext, ToolExecutor, ToolOutcome,
    ToolSchema,
};
use async_trait::async_trait;
use serde_json::Value;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FrameworkSessionToolKind {
    History,
    CurrentHistory,
    SpawnRoot,
    Message,
    Coordination,
    TeamBoard,
}
impl FrameworkSessionToolKind {
    pub const ALL: [Self; 6] = [
        Self::History,
        Self::CurrentHistory,
        Self::SpawnRoot,
        Self::Message,
        Self::Coordination,
        Self::TeamBoard,
    ];
    pub const fn execution_name(self) -> &'static str {
        match self {
            Self::History => "session_history",
            Self::CurrentHistory => "session_history_current",
            Self::SpawnRoot => "spawn_session",
            Self::TeamBoard => "team_board",
            Self::Message => "session_message",
            Self::Coordination => bamboo_domain::SESSION_COORDINATION_TOOL_NAME,
        }
    }
    pub fn from_execution_name(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|kind| kind.execution_name() == name)
    }
    pub const fn is_reader(self) -> bool {
        matches!(self, Self::History | Self::CurrentHistory)
    }
}

/// Restriction-only checks, separate from the one native permission evaluation.
#[async_trait]
pub trait FrameworkSessionToolGuard: Send + Sync {
    /// Observed sibling IDs for a new assignment. Never authorizes contact.
    async fn active_sibling_workers(
        &self,
        _caller: &bamboo_domain::SessionCallerReference,
    ) -> Vec<String> {
        Vec::new()
    }

    /// Read-only route hint for an ordinary caller. Unknown Hosts fail closed.
    async fn root_creation_available(
        &self,
        _caller: &bamboo_domain::SessionCallerReference,
    ) -> bool {
        false
    }

    async fn check(
        &self,
        kind: FrameworkSessionToolKind,
        call: &ToolCall,
        args: &Value,
        ctx: &ToolCtx,
    ) -> Result<(), ToolError>;
}

#[derive(Clone)]
pub struct HostFrameworkSessionTool {
    kind: FrameworkSessionToolKind,
    tool: Arc<dyn Tool>,
    permissions: Arc<dyn ToolExecutor>,
    guard: Arc<dyn FrameworkSessionToolGuard>,
}
impl HostFrameworkSessionTool {
    /// Trusted Rust Host construction only. Supply the instance constructed by
    /// the Host, never recover authorization from a model/configuration name.
    pub fn from_host_instance(
        kind: FrameworkSessionToolKind,
        tool: Arc<dyn Tool>,
        permissions: Arc<dyn ToolExecutor>,
        guard: Arc<dyn FrameworkSessionToolGuard>,
    ) -> Result<Self, ToolError> {
        let proof = Self {
            kind,
            tool,
            permissions,
            guard,
        };
        ToolError::fail_if(
            proof.tool.name() != kind.execution_name() || !proof.is_current(),
            "framework_session_instance_unavailable",
        )?;
        Ok(proof)
    }
    pub fn kind(&self) -> FrameworkSessionToolKind {
        self.kind
    }
    pub fn schema(&self) -> ToolSchema {
        self.tool.to_schema()
    }
    pub fn classify(&self, args: &Value) -> ToolClass {
        self.tool.classify(args)
    }
    pub fn execution_contract(&self) -> Option<&'static str> {
        self.tool.execution_contract()
    }
    pub fn instance(&self) -> Arc<dyn Tool> {
        self.tool.clone()
    }
    pub fn is_current(&self) -> bool {
        self.permissions
            .tool_instance_for_exact(self.kind.execution_name())
            .is_some_and(|current| Arc::ptr_eq(&current, &self.tool))
    }
    pub fn rebind(&self, permissions: Arc<dyn ToolExecutor>) -> Result<Self, ToolError> {
        Self::from_host_instance(
            self.kind,
            self.tool.clone(),
            permissions,
            self.guard.clone(),
        )
    }
    pub async fn root_creation_available(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
    ) -> bool {
        self.kind == FrameworkSessionToolKind::SpawnRoot
            && self.is_current()
            && self.guard.root_creation_available(caller).await
            && self.is_current()
    }
    pub async fn active_sibling_workers(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
    ) -> Vec<String> {
        if self.kind != FrameworkSessionToolKind::Coordination || !self.is_current() {
            return Vec::new();
        }
        let ids = self.guard.active_sibling_workers(caller).await;
        if self.is_current() {
            ids
        } else {
            Vec::new()
        }
    }
    pub async fn check_restrictions(
        &self,
        call: &ToolCall,
        args: &Value,
        ctx: &ToolCtx,
    ) -> Result<(), ToolError> {
        ToolError::fail_if(!self.is_current(), "framework_session_instance_changed")?;
        ToolError::fail_if(
            ctx.plan_read_only && self.classify(args).mutability == super::ToolMutability::Mutating,
            "framework_session_read_only: mutating Session operation is blocked",
        )?;
        self.guard.check(self.kind, call, args, ctx).await?;
        ToolError::fail_if(!self.is_current(), "framework_session_instance_changed")?;
        Ok(())
    }
    pub async fn check_permissions(
        &self,
        call: &ToolCall,
        args: &Value,
        ctx: &ToolExecutionContext<'_>,
    ) -> Result<Option<ToolOutcome>, ToolError> {
        self.check_restrictions(call, args, &ctx.to_tool_ctx())
            .await?;
        self.permissions
            .check_permissions_for_resolved(call, self.kind.execution_name(), args, ctx)
            .await
    }
    /// The caller rechecks its live Actor immediately before this invocation,
    /// after the one native gate and restriction checks have awaited. No second
    /// permission evaluation or alias resolution happens here.
    pub async fn invoke_after_checks(
        &self,
        args: Value,
        ctx: ToolCtx,
    ) -> Result<ToolOutcome, ToolError> {
        ToolError::fail_if(!self.is_current(), "framework_session_instance_changed")?;
        self.tool.invoke(args, ctx).await
    }
}
