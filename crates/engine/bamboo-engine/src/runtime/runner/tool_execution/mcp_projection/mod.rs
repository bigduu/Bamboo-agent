//! Opt-in, single-operation Host adapter. The model supplies no program, tool
//! selector, destination, credentials or permission flags in its arguments.
mod reduce;
#[cfg(test)]
mod tests;

use super::output_compressor::tee;
use crate::runtime::config::DisabledFilterResolver;
use async_trait::async_trait;
use bamboo_agent_core::storage::Storage;
use bamboo_agent_core::tools::{observed_tool_output_cap, FunctionSchema, ToolExecutionContext};
use bamboo_agent_core::{ToolCall, ToolError, ToolExecutor, ToolResult, ToolSchema};
use bamboo_compression::{TiktokenTokenCounter, TokenCounter};
use bamboo_domain::{Session, SessionCallerReference};
use bamboo_mcp::{
    McpCallResult, McpServerManager, McpStructuredContent, McpToolExecutor, ResolvedMcpCall,
};
use bamboo_tools::permission::{
    PermissionConfig, PermissionDecisionSource, PermissionEvaluation, PermissionOutcome,
    PermissionType, RiskLevel,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{io::Write, path::PathBuf, sync::Arc, time::Duration};

const MAX_EVIDENCE_BYTES: usize = 1024 * 1024;
const MAX_REPORT_BYTES: usize = 64 * 1024;
const MAX_REPORT_TOKENS: u32 = 8192;

fn denied() -> ToolError {
    ToolError::Execution("MCP read projection is not authorized".into())
}

/// A single reviewed, argument-free PR status read, bound to one ordinary
/// Root session and one immutable publication. Install on the regular tool
/// stack in place of the raw MCP executor for this operation. Never obtain
/// the reviewed ticket or endpoint from model input or server instructions.
///
/// The Host verifies the exact server, tool, behavior and credential-free
/// HTTPS endpoint (or loopback HTTP). Authentication stays in the manager.
/// The server must also declare `readOnlyHint: true` and `destructiveHint: false`.
/// These hints grant no authority. The current policy must explicitly allow
/// an `HttpRequest` for this endpoint by session grant or remembered rule.
/// Refreshing the publication requires a new review. Normal runner eligibility,
/// including loading a deferred tool, is still required. Pass the same live
/// disabled-filter resolver to this adapter and the execution request.
///
/// The model supplies `{}`. The source returns `structuredContent` containing
/// `heads: [{pr, head}]` (up to 256) and `checks: [{pr, head, check, state}]`
/// (up to 2,048). IDs are positive safe JSON integers. A head is `commit:`
/// followed by 40 lowercase hex digits. Each source must provide authoritative
/// current heads and encode partial failures as `error`. Other states are
/// `passed`, `pending` and `failed`. Extra fields and text stay in screened
/// evidence. Only current failures are returned, with zero-based source rows,
/// omissions and errors. Pending, missing or conflicting checks and partial
/// errors mark the report incomplete. An empty list never authorizes a merge.
///
/// Evidence is the decoded MCP result, up to 1 MiB. Its absolute path is
/// under the session tee directory with normal Read authorization and tee
/// expiry. Failed screening, storage or budget checks cannot return a raw
/// result. Reports allow up to 64 KiB and 8,192 tokens or a tighter active cap.
///
/// # Host integration
///
/// Supply the resulting request to `AgentRuntime::execute` for this session.
///
/// ```no_run
/// use bamboo_agent_core::{ToolError, ToolExecutor};
/// use bamboo_engine::runner::McpReadProjection;
/// use bamboo_mcp::CompositeToolExecutor;
/// use std::{sync::Arc, time::Duration};
/// # fn reviewed_request(
/// #     manager: Arc<bamboo_mcp::McpServerManager>, reviewed: bamboo_mcp::ResolvedMcpCall,
/// #     endpoint: &str, session: &bamboo_domain::Session,
/// #     storage: Arc<dyn bamboo_agent_core::storage::Storage>,
/// #     permissions: Arc<bamboo_tools::permission::PermissionConfig>,
/// #     filters: bamboo_engine::DisabledFilterResolver,
/// #     builtin: Arc<dyn ToolExecutor>, request: bamboo_engine::ExecuteRequestBuilder,
/// # ) -> Result<bamboo_engine::ExecuteRequest, ToolError> {
/// let read = McpReadProjection::for_reviewed_pr_checks(
///     manager, reviewed, endpoint, session, storage, permissions, filters.clone(),
///     Duration::from_secs(20),
/// )?;
/// let tools = CompositeToolExecutor::new(builtin, Arc::new(read));
/// let request = request.disabled_filter_resolver(filters).tools(Arc::new(tools)).build();
/// # Ok(request)
/// # }
/// ```
pub struct McpReadProjection {
    manager: Arc<McpServerManager>,
    reviewed: ResolvedMcpCall,
    endpoint: String,
    caller: SessionCallerReference,
    storage: Arc<dyn Storage>,
    permissions: Arc<PermissionConfig>,
    filters: DisabledFilterResolver,
    timeout: Duration,
    tee_root: PathBuf,
}

impl McpReadProjection {
    /// Bind an operator-reviewed read. No permission is granted here.
    #[allow(clippy::too_many_arguments)]
    pub fn for_reviewed_pr_checks(
        manager: Arc<McpServerManager>,
        reviewed: ResolvedMcpCall,
        endpoint: &str,
        session: &Session,
        storage: Arc<dyn Storage>,
        permissions: Arc<PermissionConfig>,
        filters: DisabledFilterResolver,
        timeout: Duration,
    ) -> Result<Self, ToolError> {
        let url = url::Url::parse(endpoint).map_err(|_| denied())?;
        let caller = SessionCallerReference::from(session);
        if !caller.is_ordinary_root()
            || !session.allows_model_tool_execution(reviewed.canonical_name())
            || !reviewed.supports_projected_read(endpoint)
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || !(url.scheme() == "https"
                || (url.scheme() == "http"
                    && matches!(url.host_str(), Some("127.0.0.1" | "[::1]"))))
            || timeout.is_zero()
            || timeout > Duration::from_secs(120)
        {
            return Err(denied());
        }
        let adapter = Self {
            manager,
            reviewed,
            endpoint: endpoint.into(),
            caller,
            storage,
            permissions,
            filters,
            timeout,
            tee_root: bamboo_config::paths::bamboo_dir().join("tee"),
        };
        adapter.current().then_some(adapter).ok_or_else(denied)
    }

    fn current(&self) -> bool {
        self.manager
            .snapshot()
            .resolve_call(self.reviewed.canonical_name())
            .is_some_and(|ticket| ticket.same_published_tool(&self.reviewed))
    }

    async fn authorize(&self, call: &ToolCall) -> Result<u32, ToolError> {
        let session = self
            .storage
            .load_execution_admission_snapshot(&self.caller.session_id)
            .await
            .map_err(|_| denied())?
            .ok_or_else(denied)?;
        let name = self.reviewed.canonical_name();
        let (disabled, _) = (self.filters)();
        if disabled.iter().any(|reference| {
            bamboo_domain::resolve_disabled_tool_reference_name(reference, |candidate| {
                candidate == name
            })
            .as_deref()
                == Some(name)
        }) || !self.caller.matches_session(&session)
            || session.check_execution_compatibility().is_err()
            || !session.allows_model_tool_execution(self.reviewed.canonical_name())
            || session
                .agent_runtime_state
                .as_ref()
                .is_none_or(|state| state.plan_mode.is_some())
            || !self.current()
        {
            return Err(denied());
        }
        let decision = self.permissions.evaluate(PermissionEvaluation {
            request_id: call.id.clone(),
            session_id: session.id.clone(),
            workspace_path: session.workspace.clone(),
            tool_name: self.reviewed.canonical_name().into(),
            tool_args: json!({}),
            permission_type: PermissionType::HttpRequest,
            resource: self.endpoint.clone(),
            operation_summary: "Read current pull request checks".into(),
            risk_level: RiskLevel::High,
            // Require a positive policy decision, even in Auto or Bypass.
            bypass_requested: false,
            auto_approve_requested: false,
            platform_hard_deny: None,
            consume_once: false,
            supported_decisions: Vec::new(),
        });
        if !matches!(
            decision,
            PermissionOutcome::Allow {
                source: PermissionDecisionSource::RememberedSession
                    | PermissionDecisionSource::RememberedRule { .. },
                ..
            }
        ) {
            return Err(denied());
        }
        Ok(session
            .effective_token_budget()
            .map_or(0, |b| b.max_tool_output_tokens))
    }

    async fn run(
        &self,
        call: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        let tool = ctx.to_tool_ctx();
        let name = self.reviewed.canonical_name();
        // The runner has already resolved EffectiveCallableSet. This full
        // round catalog includes deferred tools and is only a negative check.
        if ctx.tool_call_id != call.id
            || call.id.is_empty()
            || ctx.root_session_id != Some(self.caller.root_session_id.as_str())
            || tool.executing_caller.as_deref() != Some(&self.caller)
            || ctx.plan_read_only
            || call.function.name != name
            || !tool
                .available_tool_schemas
                .iter()
                .any(|schema| schema.function.name == name)
        {
            return Err(denied());
        }
        let cap = observed_tool_output_cap(&tool).unwrap_or(0);
        let before = self.authorize(call).await?;
        let mut dispatch_cap = 0;
        let result = McpToolExecutor::from_manager(self.manager.clone())
            .execute_reviewed_read(call, &self.reviewed, &self.endpoint, async {
                let Ok(cap) = self.authorize(call).await else {
                    return false;
                };
                dispatch_cap = cap;
                true
            })
            .await?;
        // Never retain or surface a response after a mid-flight revocation.
        let received = self.authorize(call).await?;
        let original = bounded_evidence(&result)?;
        let evidence = tee::stage_projection(&self.tee_root, &self.caller.session_id, &original)
            .await
            .map_err(|message| ToolError::Execution(message.into()))?;
        let report = match &result.structured_content {
            _ if result.is_error => Err("MCP operation returned an error"),
            McpStructuredContent::Value(snapshot) => reduce::reduce(snapshot),
            _ => Err("missing structured MCP snapshot"),
        };
        let success = report.is_ok();
        let report = match report {
            Ok(value) => json!(value),
            Err(message) => json!({"error":message, "incomplete":true}),
        };
        let rendered = json!({
            "report":report,
            "evidence":{"file":evidence.read_path(), "sha256":hex::encode(Sha256::digest(original.as_bytes())),
                "bytes":original.len(), "publication":self.reviewed.publication_id().get()}
        })
        .to_string();
        let tokens = TiktokenTokenCounter::default().count_text(&rendered);
        let after = self.authorize(call).await?;
        let limit = [cap, before, dispatch_cap, received, after]
            .into_iter()
            .filter(|n| *n > 0)
            .fold(MAX_REPORT_TOKENS, u32::min);
        if rendered.len() > MAX_REPORT_BYTES || tokens > limit {
            return Err(ToolError::Execution(
                "MCP projection exceeds the active output limit".into(),
            ));
        }
        // No await between the final gates, publication and returning the report.
        evidence
            .publish()
            .map_err(|message| ToolError::Execution(message.into()))?;
        Ok(ToolResult::text(success, rendered))
    }
}

#[async_trait]
impl ToolExecutor for McpReadProjection {
    fn list_tools(&self) -> Vec<ToolSchema> {
        if !self.current() {
            return Vec::new();
        }
        vec![ToolSchema {
            schema_type: "function".into(),
            function: FunctionSchema {
                name: self.reviewed.canonical_name().into(),
                description: "List failed checks at current PR heads. Inspect omissions and errors before drawing conclusions.".into(),
                parameters: json!({"type":"object","properties":{},"additionalProperties":false}),
            }
        }]
    }

    async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
        self.execute_with_context(call, ToolExecutionContext::none(&call.id))
            .await
    }

    async fn execute_with_context(
        &self,
        call: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        // Keep the runner's observation, lifecycle, hook and cancellation scope.
        // Never detach a transport request or log arguments, endpoint or content.
        let mut audit = Audit {
            publication: self.reviewed.publication_id().get(),
            operation: hex::encode(Sha256::digest(
                [self.caller.session_id.as_bytes(), &[0], call.id.as_bytes()].concat(),
            )),
            outcome: "cancelled",
        };
        match tokio::time::timeout(self.timeout, self.run(call, ctx)).await {
            Ok(result) => {
                audit.outcome = if result.as_ref().is_ok_and(|r| r.success) {
                    "completed"
                } else {
                    "rejected"
                };
                result
            }
            Err(_) => {
                audit.outcome = "timeout";
                Err(ToolError::Execution("MCP projection timed out".into()))
            }
        }
    }
}

struct Audit {
    publication: u64,
    operation: String,
    outcome: &'static str,
}
impl Drop for Audit {
    fn drop(&mut self) {
        tracing::info!(publication = self.publication, operation = %self.operation, outcome = self.outcome, "MCP read projection");
    }
}

fn bounded_evidence(result: &McpCallResult) -> Result<String, ToolError> {
    struct Limited(Vec<u8>);
    impl Write for Limited {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if self.0.len().saturating_add(bytes.len()) > MAX_EVIDENCE_BYTES {
                return Err(std::io::Error::other("MCP evidence limit"));
            }
            self.0.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = Limited(Vec::new());
    serde_json::to_writer(&mut writer, result)
        .map_err(|_| ToolError::Execution("MCP evidence size limit exceeded".into()))?;
    String::from_utf8(writer.0).map_err(|_| ToolError::Execution("invalid MCP evidence".into()))
}
