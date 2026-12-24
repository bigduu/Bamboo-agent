use async_trait::async_trait;
use bamboo_agent_core::tools::input_guard::{check_parsed_tool_input, check_raw_tool_input};
use bamboo_agent_core::tools::{
    mcp_task_handoff_enabled, suspension_allowed, AsyncWaitKind, RunningCompletion, RunningHandle,
};
use bamboo_agent_core::{
    parse_tool_args_best_effort, ToolCall, ToolError, ToolExecutionContext, ToolExecutor,
    ToolOutcome, ToolResult, ToolResultImage, ToolSchema,
};
use bamboo_domain::{resolve_tool_reference_name, SessionMessageId};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::oneshot;
use tracing::{debug, error, warn};

use crate::error::McpError;
use crate::manager::log_privacy::{diagnostic_id, error_kind, error_text_len};
use crate::manager::{McpServerManager, ResolvedMcpCall};
use crate::tool_index::ToolIndex;
use crate::types::{McpContentItem, McpContentMetadata, McpStructuredContent};

/// MCP tool executor that delegates to the MCP server manager
pub struct McpToolExecutor {
    manager: Arc<McpServerManager>,
    authority_matches: bool,
}

impl McpToolExecutor {
    pub fn new(manager: Arc<McpServerManager>, index: Arc<ToolIndex>) -> Self {
        let authority_matches = manager.has_same_authority(&index);
        Self {
            manager,
            authority_matches,
        }
    }

    pub fn from_manager(manager: Arc<McpServerManager>) -> Self {
        Self {
            manager,
            authority_matches: true,
        }
    }

    /// Invoke one Host-reviewed, argument-free read and retain its typed result
    /// before model formatting. The Host enforces session policy before
    /// calling and supplies a fresh check polled after the QoS wait.
    pub async fn execute_reviewed_read(
        &self,
        call: &ToolCall,
        reviewed: &ResolvedMcpCall,
        endpoint: &str,
        recheck: impl std::future::Future<Output = bool> + Send,
    ) -> Result<crate::McpCallResult, ToolError> {
        if call.function.name != reviewed.canonical_name()
            || !reviewed.supports_projected_read(endpoint)
            || call.function.arguments.len() > 64
            || !matches!(serde_json::from_str::<serde_json::Value>(&call.function.arguments),
                Ok(serde_json::Value::Object(map)) if map.is_empty())
        {
            return Err(ToolError::InvalidArguments(
                "Expected a reviewed MCP read with empty arguments".into(),
            ));
        }
        let (resolved, args) = self.prepare_call(call)?;
        if !reviewed.same_published_tool(&resolved) || args != serde_json::json!({}) {
            return Err(ToolError::Execution("MCP read binding expired".into()));
        }
        self.manager
            .call_reviewed_read(reviewed, args, recheck)
            .await
            .map_err(|_| ToolError::Execution("MCP read failed".into()))
    }

    /// Convert MCP result content into a text string plus any returned images.
    ///
    /// Text and resource items are joined into the result string as before;
    /// image items are collected separately (with a short textual marker left in
    /// the string) so they can be forwarded to vision-capable models instead of
    /// being flattened to a `[Image: …]` placeholder.
    fn format_result_content(content: &[McpContentItem]) -> (String, Vec<ToolResultImage>) {
        let mut parts = Vec::new();
        let mut images = Vec::new();
        for item in content {
            match item {
                McpContentItem::Text { text, metadata } => {
                    parts.push(Self::append_content_metadata(text.clone(), metadata));
                }
                McpContentItem::Image {
                    data,
                    mime_type,
                    metadata,
                } => {
                    images.push(ToolResultImage {
                        mime_type: mime_type.clone(),
                        data: data.clone(),
                    });
                    parts.push(Self::append_content_metadata(
                        format!("[image returned: {mime_type}]"),
                        metadata,
                    ));
                }
                McpContentItem::Audio { .. } => {
                    parts.push(Self::serialized_content_block("audio content", item));
                }
                McpContentItem::ResourceLink { .. } => {
                    parts.push(Self::serialized_content_block("resource link", item));
                }
                McpContentItem::Resource { resource, metadata } => {
                    if let Some(text) = &resource.text {
                        let rendered = format!("[Resource {}]: {}", resource.uri, text);
                        if resource.meta.is_some()
                            || metadata.annotations.is_some()
                            || metadata.meta.is_some()
                        {
                            parts.push(format!(
                                "{rendered}\n{}",
                                Self::serialized_content_block("embedded resource metadata", item)
                            ));
                        } else {
                            parts.push(rendered);
                        }
                    } else {
                        // Binary embedded resources have no native ToolResult
                        // carrier. Preserve the base64 payload and all metadata
                        // in an explicit JSON content block for the model.
                        parts.push(Self::serialized_content_block("embedded resource", item));
                    }
                }
            }
        }
        (parts.join("\n"), images)
    }

    fn append_content_metadata(mut rendered: String, metadata: &McpContentMetadata) -> String {
        if metadata.annotations.is_none() && metadata.meta.is_none() {
            return rendered;
        }
        let encoded = serde_json::to_string(metadata)
            .unwrap_or_else(|error| format!("{{\"serializationError\":\"{error}\"}}"));
        rendered.push_str("\n[MCP content metadata]: ");
        rendered.push_str(&encoded);
        rendered
    }

    fn serialized_content_block(label: &str, item: &McpContentItem) -> String {
        let encoded = serde_json::to_string(item)
            .unwrap_or_else(|error| format!("{{\"serializationError\":\"{error}\"}}"));
        format!("[MCP {label}]: {encoded}")
    }

    fn append_structured_content(
        mut text: String,
        structured_content: &McpStructuredContent,
    ) -> String {
        let Some(mut value) = structured_content.to_json_value() else {
            return text;
        };
        // Keep the text fallback stable when Cargo unifies serde_json/preserve_order.
        value.sort_all_objects();
        let encoded = serde_json::to_string(&value)
            .unwrap_or_else(|error| format!("[unserializable structured content: {error}]"));
        if text.trim() == encoded {
            return text;
        }
        if !text.is_empty() {
            text.push('\n');
            text.push_str("[structured content]: ");
        }
        text.push_str(&encoded);
        text
    }
    fn prepare_call(
        &self,
        call: &ToolCall,
    ) -> std::result::Result<(ResolvedMcpCall, serde_json::Value), ToolError> {
        let tool_name = &call.function.name;
        if !self.authority_matches {
            return Err(ToolError::NotFound(
                "MCP executor uses a detached tool-index authority".to_string(),
            ));
        }
        let snapshot = self.manager.snapshot();
        let resolved = match snapshot.resolve_call(tool_name) {
            Some(resolved) => resolved,
            None => {
                return Err(ToolError::NotFound(format!(
                    "MCP tool '{}' not found",
                    tool_name
                )));
            }
        };

        let server_id = diagnostic_id("server", &[resolved.server_id()]);
        let owner_id = diagnostic_id("owner", &[resolved.server_id(), resolved.original_name()]);
        let call_id = diagnostic_id("call", &[&call.id]);
        debug!(%server_id, %owner_id, %call_id, phase = "execute", "Executing MCP tool");

        check_raw_tool_input(resolved.canonical_name(), &call.function.arguments)?;
        // Parse arguments
        let args_raw = call.function.arguments.trim();
        let (mut args, parse_warning) = parse_tool_args_best_effort(&call.function.arguments);
        if parse_warning.is_some() {
            warn!(
                %server_id, %owner_id, %call_id,
                phase = "parse_arguments", error_kind = "argument_parse_fallback",
                args_len = args_raw.len(),
                "MCP tool argument parsing fallback applied"
            );
        }

        check_parsed_tool_input(resolved.canonical_name(), &args)?;
        if let Some(tool) = snapshot.tool(resolved.server_id(), resolved.original_name()) {
            crate::arg_coercion::coerce_args_to_schema(&mut args, &tool.parameters);
        }
        Ok((resolved, args))
    }

    async fn execute_prepared(
        manager: Arc<McpServerManager>,
        resolved: ResolvedMcpCall,
        args: serde_json::Value,
        original_call_id: String,
        task_started: Option<oneshot::Sender<()>>,
    ) -> std::result::Result<ToolResult, ToolError> {
        match manager
            .call_resolved_tool_with_task_start(&resolved, args, task_started)
            .await
        {
            Ok(result) => {
                let (text, images) = Self::format_result_content(&result.content);
                let text = Self::append_structured_content(text, &result.structured_content);
                if result.is_error {
                    // Errors are textual; don't forward images.
                    Ok(ToolResult {
                        success: false,
                        result: text,
                        display_preference: None,
                        images: Vec::new(),
                    })
                } else {
                    Ok(ToolResult {
                        success: true,
                        result: text,
                        display_preference: None,
                        images,
                    })
                }
            }
            Err(McpError::ServerNotFound(id)) => Err(ToolError::NotFound(format!(
                "MCP server '{}' not found",
                id
            ))),
            Err(McpError::ToolNotFound(name)) => {
                Err(ToolError::NotFound(format!("Tool '{}' not found", name)))
            }
            Err(e) => {
                let server_id = diagnostic_id("server", &[resolved.server_id()]);
                let owner_id =
                    diagnostic_id("owner", &[resolved.server_id(), resolved.original_name()]);
                let call_id = diagnostic_id("call", &[&original_call_id]);
                error!(
                    %server_id, %owner_id, %call_id, phase = "execute",
                    error_kind = error_kind(&e), error_text_len = error_text_len(&e),
                    "MCP tool execution failed"
                );
                Err(ToolError::Execution(format!("MCP error: {}", e)))
            }
        }
    }
}

#[async_trait]
impl ToolExecutor for McpToolExecutor {
    async fn execute(&self, call: &ToolCall) -> std::result::Result<ToolResult, ToolError> {
        let (resolved, args) = self.prepare_call(call)?;
        Self::execute_prepared(self.manager.clone(), resolved, args, call.id.clone(), None).await
    }

    async fn execute_with_context_outcome(
        &self,
        call: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> std::result::Result<ToolOutcome, ToolError> {
        if !mcp_task_handoff_enabled(&call.id)
            || !suspension_allowed()
            || ctx.session_id.is_none()
            || ctx.plan_read_only
        {
            return self.execute(call).await.map(ToolOutcome::Completed);
        }

        let (resolved, args) = self.prepare_call(call)?;
        let (started, confirmation) = oneshot::channel();
        let mut execution = Box::pin(Self::execute_prepared(
            self.manager.clone(),
            resolved,
            args,
            call.id.clone(),
            Some(started),
        ));
        let confirmed = tokio::select! {
            biased;
            result = &mut execution => return result.map(ToolOutcome::Completed),
            confirmation = confirmation => confirmation.is_ok(),
        };
        if !confirmed {
            return execution.await.map(ToolOutcome::Completed);
        }

        let handle = SessionMessageId::new();
        Ok(ToolOutcome::Running(RunningHandle {
            tool_call_id: call.id.clone(),
            ack: ToolResult::text(
                true,
                serde_json::json!({"status":"running","handle":handle}).to_string(),
            ),
            completion: RunningCompletion::McpTask {
                handle,
                future: Box::pin(async move {
                    execution
                        .await
                        .unwrap_or_else(|error| ToolResult::text(false, error.to_string()))
                }),
            },
            wait_kind: AsyncWaitKind::AsyncTools,
            // The unspawned completion owns the remote cancellation guard.
            kill: Box::new(|| {}),
        }))
    }

    fn list_tools(&self) -> Vec<ToolSchema> {
        if self.authority_matches {
            self.manager.snapshot().list_tools()
        } else {
            Vec::new()
        }
    }

    fn owns_exact_tool(&self, tool_name: &str) -> bool {
        self.authority_matches && self.manager.snapshot().contains_exact_alias(tool_name)
    }

    fn exact_tool_owner(&self, name: &str) -> Option<&dyn ToolExecutor> {
        self.owns_exact_tool(name).then_some(self)
    }

    fn local_mcp_skill(
        &self,
        name: &str,
        include_instructions: bool,
    ) -> Result<Option<bamboo_agent_core::tools::executor::McpSkillTool>, ToolError> {
        let snapshot = self.manager.snapshot();
        let alias = snapshot
            .lookup(name)
            .ok_or_else(|| ToolError::NotFound(name.into()))?;
        match self.manager.skill_mode(&alias.server_id) {
            Some(false) => Ok(None),
            None => Err(ToolError::Execution(
                "MCP settings are changing. Retry.".into(),
            )),
            Some(true) => Ok(Some(bamboo_agent_core::tools::executor::McpSkillTool {
                instructions: if include_instructions {
                    snapshot
                        .server_info(&alias.server_id)
                        .and_then(|info| info.instructions)
                } else {
                    None
                },
                server: alias.server_id,
                tool: alias.original_name,
            })),
        }
    }

    async fn local_mcp_prompts(
        &self,
        name: &str,
        requested: Option<(&str, &serde_json::Map<String, serde_json::Value>)>,
    ) -> Result<serde_json::Value, ToolError> {
        self.manager
            .skill_prompts(name, requested)
            .await
            .map_err(|_| {
                ToolError::Execution(
                    "MCP prompt unavailable. Check the name and required string arguments.".into(),
                )
            })
    }

    fn tool_guidance(&self) -> Option<String> {
        self.server_guidance(None)
    }

    fn tool_guidance_for(&self, exposed: &[&str]) -> Option<String> {
        self.server_guidance(Some(exposed))
    }
}

impl McpToolExecutor {
    fn server_guidance(&self, exposed: Option<&[&str]>) -> Option<String> {
        if !self.authority_matches {
            return None;
        }
        // Resolve aliases and instructions against one publication. lookup()
        // alone also accepts legacy aliases, which are not provider schemas.
        let snapshot = self.manager.snapshot();
        let selected = exposed.map(|names| {
            names
                .iter()
                .filter(|name| snapshot.contains_exact_alias(name))
                .filter_map(|name| snapshot.lookup(name).map(|alias| alias.server_id))
                .collect::<HashSet<_>>()
        });
        if selected.as_ref().is_some_and(HashSet::is_empty) {
            return None;
        }
        let blocks: Vec<_> = snapshot
            .connected_server_instructions()
            .into_iter()
            .filter(|(server, _)| {
                selected.as_ref().is_none_or(|ids| ids.contains(server))
                    && self.manager.skill_mode(server) == Some(false)
            })
            .map(|(server_id, instructions)| {
                format!("### MCP server `{server_id}`\n\n{instructions}")
            })
            .collect();
        (!blocks.is_empty()).then(|| {
            format!(
                "## Connected MCP server instructions\n\n{}",
                blocks.join("\n\n")
            )
        })
    }
}

/// Composite tool executor that tries built-in tools first, then MCP
pub struct CompositeToolExecutor {
    builtin: Arc<dyn ToolExecutor>,
    mcp: Arc<dyn ToolExecutor>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CompositeRoute {
    Builtin { execution_name: String },
    Secondary { execution_name: String },
    LegacyFallback,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CompositeOwner {
    Builtin,
    Secondary,
    None,
}

impl CompositeToolExecutor {
    pub fn new(builtin: Arc<dyn ToolExecutor>, mcp: Arc<dyn ToolExecutor>) -> Self {
        Self { builtin, mcp }
    }

    /// Resolve once against both children. Builtin wins duplicate exact names;
    /// the secondary wins an exact shadow before builtin alias fallback.
    fn route(&self, reference: &str) -> CompositeRoute {
        let mut owners = HashMap::<String, CompositeOwner>::new();
        let mut selected_owner = CompositeOwner::None;
        let resolved = resolve_tool_reference_name(reference, |candidate| {
            let owner = *owners.entry(candidate.to_string()).or_insert_with(|| {
                if self.builtin.owns_exact_tool(candidate) {
                    CompositeOwner::Builtin
                } else if self.mcp.owns_exact_tool(candidate) {
                    CompositeOwner::Secondary
                } else {
                    CompositeOwner::None
                }
            });
            if owner != CompositeOwner::None {
                selected_owner = owner;
                true
            } else {
                false
            }
        });
        let Some(execution_name) = resolved else {
            return CompositeRoute::LegacyFallback;
        };
        match selected_owner {
            CompositeOwner::Builtin => CompositeRoute::Builtin { execution_name },
            CompositeOwner::Secondary => CompositeRoute::Secondary { execution_name },
            CompositeOwner::None => CompositeRoute::LegacyFallback,
        }
    }

    fn call_with_execution_name(call: &ToolCall, execution_name: &str) -> ToolCall {
        let mut resolved_call = call.clone();
        resolved_call.function.name = execution_name.to_string();
        resolved_call
    }
}

#[async_trait]
impl ToolExecutor for CompositeToolExecutor {
    async fn execute(&self, call: &ToolCall) -> std::result::Result<ToolResult, ToolError> {
        self.execute_with_context_outcome(call, ToolExecutionContext::none(&call.id))
            .await
            .map(ToolOutcome::into_tool_result)
    }

    async fn execute_with_context(
        &self,
        call: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> std::result::Result<ToolResult, ToolError> {
        self.execute_with_context_outcome(call, ctx)
            .await
            .map(ToolOutcome::into_tool_result)
    }

    /// Outcome-aware dispatch. MUST be overridden here (not left to the trait
    /// default) so a builtin tool's `ToolOutcome::NeedsHuman`/`Running` survives to
    /// the engine's outcome-aware loop. The default would call
    /// `execute_with_context(...).map(Completed)`, and this composite's
    /// `execute_with_context` collapses the builtin outcome via `into_tool_result`
    /// (dropping the `PendingQuestion`) — so an interactive tool like
    /// `conclusion_with_options` would never suspend on the live overlay→composite
    /// stack. Mirror `execute_with_context`: try built-in first, fall through to MCP
    /// on `NotFound`.
    async fn execute_with_context_outcome(
        &self,
        call: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> std::result::Result<ToolOutcome, ToolError> {
        match self.route(&call.function.name) {
            CompositeRoute::Builtin { execution_name } => {
                self.builtin
                    .execute_exact_with_context_outcome(call, &execution_name, ctx)
                    .await
            }
            CompositeRoute::Secondary { execution_name } => {
                self.mcp
                    .execute_exact_with_context_outcome(call, &execution_name, ctx)
                    .await
            }
            CompositeRoute::LegacyFallback => {
                match self.builtin.execute_with_context_outcome(call, ctx).await {
                    Ok(outcome) => return Ok(outcome),
                    Err(ToolError::NotFound(_)) => {}
                    Err(error) => return Err(error),
                }
                self.mcp.execute_with_context_outcome(call, ctx).await
            }
        }
    }

    async fn execute_exact_with_context_outcome(
        &self,
        call: &ToolCall,
        execution_name: &str,
        ctx: ToolExecutionContext<'_>,
    ) -> std::result::Result<ToolOutcome, ToolError> {
        if self.builtin.owns_exact_tool(execution_name) {
            self.builtin
                .execute_exact_with_context_outcome(call, execution_name, ctx)
                .await
        } else if self.mcp.owns_exact_tool(execution_name) {
            self.mcp
                .execute_exact_with_context_outcome(call, execution_name, ctx)
                .await
        } else {
            Err(ToolError::NotFound(format!(
                "Tool '{}' not found",
                execution_name
            )))
        }
    }

    /// Delegate the permission gate to the built-in executor, which is where the
    /// real `PermissionChecker` lives (issue #341). This MUST be overridden (not
    /// left to the trait default) because in the live server the overlay chain
    /// (`memory`, `SubAgent`, `scheduler`, …) is stacked ON TOP OF this composite:
    /// each overlay calls `base.check_permissions_for` before invoking its tool,
    /// and that chain bottoms out here. Falling back to the default `Ok(None)`
    /// would silently skip the gate for every overlay tool in production. MCP
    /// tools carry no gate, and the built-in check returns `Ok(None)` for any
    /// name it doesn't classify, so delegating solely to `builtin` is correct for
    /// both surfaces.
    async fn check_permissions_for(
        &self,
        call: &ToolCall,
        ctx: &ToolExecutionContext<'_>,
    ) -> std::result::Result<Option<ToolOutcome>, ToolError> {
        match self.route(&call.function.name) {
            CompositeRoute::Builtin { execution_name } => {
                self.builtin
                    .check_permissions_for_exact(call, &execution_name, ctx)
                    .await
            }
            CompositeRoute::Secondary { execution_name } => {
                let args = ctx
                    .pre_parsed_args
                    .cloned()
                    .unwrap_or_else(|| parse_tool_args_best_effort(&call.function.arguments).0);
                self.builtin
                    .check_permissions_for_resolved(call, &execution_name, &args, ctx)
                    .await
            }
            CompositeRoute::LegacyFallback => self.builtin.check_permissions_for(call, ctx).await,
        }
    }

    async fn check_permissions_for_exact(
        &self,
        call: &ToolCall,
        execution_name: &str,
        ctx: &ToolExecutionContext<'_>,
    ) -> std::result::Result<Option<ToolOutcome>, ToolError> {
        if self.builtin.owns_exact_tool(execution_name) {
            self.builtin
                .check_permissions_for_exact(call, execution_name, ctx)
                .await
        } else if self.mcp.owns_exact_tool(execution_name) {
            let args = ctx
                .pre_parsed_args
                .cloned()
                .unwrap_or_else(|| parse_tool_args_best_effort(&call.function.arguments).0);
            self.builtin
                .check_permissions_for_resolved(call, execution_name, &args, ctx)
                .await
        } else {
            Err(ToolError::NotFound(format!(
                "Tool '{}' not found",
                execution_name
            )))
        }
    }

    async fn check_permissions_for_resolved(
        &self,
        call: &ToolCall,
        execution_name: &str,
        args: &serde_json::Value,
        ctx: &ToolExecutionContext<'_>,
    ) -> std::result::Result<Option<ToolOutcome>, ToolError> {
        // The builtin executor hosts the real permission policy for every live
        // surface, including MCP and the server overlays stacked above this
        // composite. Preserve that architecture while forwarding the exact
        // identity and effective arguments selected by the routing layer.
        self.builtin
            .check_permissions_for_resolved(call, execution_name, args, ctx)
            .await
    }

    fn exact_tool_owner(&self, name: &str) -> Option<&dyn ToolExecutor> {
        if self.builtin.owns_exact_tool(name) {
            self.builtin.exact_tool_owner(name)
        } else if self.mcp.owns_exact_tool(name) {
            self.mcp.exact_tool_owner(name)
        } else {
            None
        }
    }

    fn list_tools(&self) -> Vec<ToolSchema> {
        let mut tools = self.builtin.list_tools();
        let mut names: HashSet<String> = tools
            .iter()
            .map(|schema| schema.function.name.clone())
            .collect();
        tools.extend(
            self.mcp
                .list_tools()
                .into_iter()
                .filter(|schema| names.insert(schema.function.name.clone())),
        );
        tools
    }

    fn owns_exact_tool(&self, tool_name: &str) -> bool {
        self.builtin.owns_exact_tool(tool_name) || self.mcp.owns_exact_tool(tool_name)
    }

    fn tool_mutability(&self, tool_name: &str) -> bamboo_agent_core::ToolMutability {
        match self.route(tool_name) {
            CompositeRoute::Builtin { execution_name } => {
                self.builtin.tool_mutability(&execution_name)
            }
            CompositeRoute::Secondary { execution_name } => {
                self.mcp.tool_mutability(&execution_name)
            }
            CompositeRoute::LegacyFallback => bamboo_agent_core::classify_tool(tool_name),
        }
    }

    fn call_mutability(&self, call: &ToolCall) -> bamboo_agent_core::ToolMutability {
        self.call_parallel_classification(call).0
    }

    fn tool_concurrency_safe(&self, tool_name: &str) -> bool {
        match self.route(tool_name) {
            CompositeRoute::Builtin { execution_name } => {
                self.builtin.tool_concurrency_safe(&execution_name)
            }
            CompositeRoute::Secondary { execution_name } => {
                self.mcp.tool_concurrency_safe(&execution_name)
            }
            CompositeRoute::LegacyFallback => {
                bamboo_agent_core::classify_tool(tool_name)
                    == bamboo_agent_core::ToolMutability::ReadOnly
            }
        }
    }

    fn call_concurrency_safe(&self, call: &ToolCall) -> bool {
        self.call_parallel_classification(call).1
    }

    fn call_parallel_classification(
        &self,
        call: &ToolCall,
    ) -> (bamboo_agent_core::ToolMutability, bool) {
        match self.route(&call.function.name) {
            CompositeRoute::Builtin { execution_name } => self
                .builtin
                .call_parallel_classification(&Self::call_with_execution_name(
                    call,
                    &execution_name,
                )),
            CompositeRoute::Secondary { execution_name } => {
                self.mcp
                    .call_parallel_classification(&Self::call_with_execution_name(
                        call,
                        &execution_name,
                    ))
            }
            CompositeRoute::LegacyFallback => {
                let mutability = bamboo_agent_core::classify_tool(&call.function.name);
                (
                    mutability,
                    mutability == bamboo_agent_core::ToolMutability::ReadOnly,
                )
            }
        }
    }

    fn tool_guidance(&self) -> Option<String> {
        join_guidance(self.builtin.tool_guidance(), self.mcp.tool_guidance())
    }

    fn tool_guidance_for(&self, exposed: &[&str]) -> Option<String> {
        // Exact builtin ownership takes precedence over an identical MCP alias.
        let (builtin, secondary): (Vec<_>, Vec<_>) = exposed
            .iter()
            .copied()
            .partition(|name| self.builtin.owns_exact_tool(name));
        join_guidance(
            self.builtin.tool_guidance_for(&builtin),
            self.mcp.tool_guidance_for(&secondary),
        )
    }
}

fn join_guidance(first: Option<String>, second: Option<String>) -> Option<String> {
    match (first, second) {
        (Some(a), Some(b)) => Some(format!("{a}\n\n{b}")),
        (a, b) => a.or(b),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::McpContentItem;
    use bamboo_agent_core::{FunctionCall, FunctionSchema};
    use mockall::mock;
    use mockall::predicate::*;

    // Mock McpTransport for testing
    mock! {
        pub ToolExecutor {}

        #[async_trait]
        impl ToolExecutor for ToolExecutor {
            async fn execute(&self, call: &ToolCall) -> std::result::Result<ToolResult, ToolError>;
            fn list_tools(&self) -> Vec<ToolSchema>;
        }
    }

    /// Minimal stub executor with a fixed `tool_guidance`, for composite tests.
    struct GuidanceStub(Option<&'static str>);

    #[async_trait]
    impl ToolExecutor for GuidanceStub {
        async fn execute(&self, _call: &ToolCall) -> std::result::Result<ToolResult, ToolError> {
            Err(ToolError::NotFound("stub".into()))
        }
        fn list_tools(&self) -> Vec<ToolSchema> {
            Vec::new()
        }
        fn tool_guidance(&self) -> Option<String> {
            self.0.map(str::to_string)
        }
    }

    struct RoutingStub {
        exact_names: Vec<&'static str>,
        label: &'static str,
        apply_patch_alias: bool,
        error: Option<ToolError>,
        classification: (bamboo_agent_core::ToolMutability, bool),
        executed: Arc<std::sync::Mutex<Vec<String>>>,
        permission_checked: Arc<std::sync::Mutex<Vec<(String, serde_json::Value)>>>,
        permission_reresolution: Option<(&'static str, &'static str)>,
        classified: Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl RoutingStub {
        fn new(exact_names: Vec<&'static str>, label: &'static str) -> Self {
            Self {
                exact_names,
                label,
                apply_patch_alias: false,
                error: None,
                classification: (bamboo_agent_core::ToolMutability::Mutating, false),
                executed: Arc::new(std::sync::Mutex::new(Vec::new())),
                permission_checked: Arc::new(std::sync::Mutex::new(Vec::new())),
                permission_reresolution: None,
                classified: Arc::new(std::sync::Mutex::new(Vec::new())),
            }
        }

        fn schema(name: &str) -> ToolSchema {
            ToolSchema {
                schema_type: "function".to_string(),
                function: FunctionSchema {
                    name: name.to_string(),
                    description: "routing stub".to_string(),
                    parameters: serde_json::json!({"type":"object"}),
                },
            }
        }
    }

    #[async_trait]
    impl ToolExecutor for RoutingStub {
        async fn execute(&self, call: &ToolCall) -> std::result::Result<ToolResult, ToolError> {
            let exact = self.owns_exact_tool(&call.function.name);
            let accepted_alias = self.apply_patch_alias
                && call.function.name == "apply_patch"
                && self.owns_exact_tool("Edit");
            if !exact && !accepted_alias {
                return Err(ToolError::NotFound(call.function.name.clone()));
            }
            self.executed
                .lock()
                .unwrap()
                .push(call.function.name.clone());
            if let Some(error) = &self.error {
                return Err(error.clone());
            }
            Ok(ToolResult {
                success: true,
                result: self.label.to_string(),
                display_preference: None,
                images: Vec::new(),
            })
        }

        async fn check_permissions_for(
            &self,
            call: &ToolCall,
            _ctx: &ToolExecutionContext<'_>,
        ) -> std::result::Result<Option<ToolOutcome>, ToolError> {
            let args = parse_tool_args_best_effort(&call.function.arguments).0;
            let permission_name = self
                .permission_reresolution
                .filter(|(reference, _)| *reference == call.function.name)
                .map(|(_, alias)| alias)
                .unwrap_or(&call.function.name);
            self.permission_checked
                .lock()
                .unwrap()
                .push((permission_name.to_string(), args));
            Ok(None)
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            self.exact_names
                .iter()
                .map(|name| Self::schema(name))
                .collect()
        }

        fn owns_exact_tool(&self, tool_name: &str) -> bool {
            self.exact_names.contains(&tool_name)
        }

        fn tool_guidance_for(&self, exposed: &[&str]) -> Option<String> {
            exposed
                .iter()
                .any(|name| self.owns_exact_tool(name))
                .then(|| self.label.to_owned())
        }

        fn call_parallel_classification(
            &self,
            call: &ToolCall,
        ) -> (bamboo_agent_core::ToolMutability, bool) {
            self.classified
                .lock()
                .unwrap()
                .push(call.function.name.clone());
            self.classification
        }
    }

    #[tokio::test]
    async fn secondary_exact_apply_patch_beats_builtin_alias_across_all_routes() {
        let mut builtin = RoutingStub::new(vec!["Edit"], "builtin-edit");
        builtin.apply_patch_alias = true;
        let builtin_executed = builtin.executed.clone();
        let builtin_permissions = builtin.permission_checked.clone();

        let mut secondary = RoutingStub::new(vec!["apply_patch"], "secondary-exact");
        secondary.classification = (bamboo_agent_core::ToolMutability::ReadOnly, true);
        let secondary_executed = secondary.executed.clone();
        let secondary_permissions = secondary.permission_checked.clone();

        let composite = CompositeToolExecutor::new(Arc::new(builtin), Arc::new(secondary));
        let call = create_test_tool_call("apply_patch", r#"{"path":"custom"}"#);

        let result = composite
            .execute(&call)
            .await
            .expect("secondary exact owner must execute");
        assert_eq!(result.result, "secondary-exact");
        assert!(builtin_executed.lock().unwrap().is_empty());
        assert_eq!(
            secondary_executed.lock().unwrap().as_slice(),
            ["apply_patch"]
        );
        assert_eq!(
            composite.call_parallel_classification(&call),
            (bamboo_agent_core::ToolMutability::ReadOnly, true)
        );

        composite
            .check_permissions_for(&call, &ToolExecutionContext::none(&call.id))
            .await
            .expect("secondary permission check");
        assert_eq!(
            builtin_permissions.lock().unwrap().as_slice(),
            [(
                "apply_patch".to_string(),
                serde_json::json!({"path": "custom"})
            )]
        );
        assert!(secondary_permissions.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn stacked_composites_keep_the_selected_builtin_exact_identity() {
        let mut builtin = RoutingStub::new(vec!["custom_tool"], "builtin-custom");
        builtin.permission_reresolution = Some(("default::custom_tool", "legacy_alias_owner"));
        let builtin = Arc::new(builtin);
        let builtin_executed = builtin.executed.clone();
        let builtin_permissions = builtin.permission_checked.clone();
        let builtin_classified = builtin.classified.clone();

        let mut secondary = RoutingStub::new(vec!["legacy_alias_owner"], "secondary-alias");
        secondary.classification = (bamboo_agent_core::ToolMutability::ReadOnly, true);
        let secondary_executed = secondary.executed.clone();
        let secondary_permissions = secondary.permission_checked.clone();
        let secondary_classified = secondary.classified.clone();
        let call = create_test_tool_call("default::custom_tool", r#"{"path":"selected-owner"}"#);
        let ctx = ToolExecutionContext::none(&call.id);

        builtin
            .check_permissions_for(&call, &ctx)
            .await
            .expect("raw permission repro");
        assert_eq!(
            builtin_permissions.lock().unwrap().as_slice(),
            [(
                "legacy_alias_owner".to_string(),
                serde_json::json!({"path": "selected-owner"})
            )],
            "the generic raw gate demonstrates the re-resolution mismatch"
        );
        builtin_permissions.lock().unwrap().clear();

        let inner = Arc::new(CompositeToolExecutor::new(builtin, Arc::new(secondary)));
        let composite = CompositeToolExecutor::new(inner, Arc::new(GuidanceStub(None)));
        let result = composite
            .execute(&call)
            .await
            .expect("selected builtin exact owner executes");
        assert_eq!(result.result, "builtin-custom");
        composite
            .check_permissions_for(&call, &ctx)
            .await
            .expect("selected builtin exact owner permission check");
        assert_eq!(
            composite.call_parallel_classification(&call),
            (bamboo_agent_core::ToolMutability::Mutating, false)
        );

        assert_eq!(builtin_executed.lock().unwrap().as_slice(), ["custom_tool"]);
        assert_eq!(
            builtin_permissions.lock().unwrap().as_slice(),
            [(
                "custom_tool".to_string(),
                serde_json::json!({"path": "selected-owner"})
            )]
        );
        assert_eq!(
            builtin_classified.lock().unwrap().as_slice(),
            ["custom_tool"]
        );
        assert!(secondary_executed.lock().unwrap().is_empty());
        assert!(secondary_permissions.lock().unwrap().is_empty());
        assert!(secondary_classified.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn unshadowed_apply_patch_preserves_builtin_alias_fallback() {
        let mut builtin = RoutingStub::new(vec!["Edit"], "builtin-edit");
        builtin.apply_patch_alias = true;
        let composite = CompositeToolExecutor::new(
            Arc::new(builtin),
            Arc::new(RoutingStub::new(Vec::new(), "secondary")),
        );

        let result = composite
            .execute(&create_test_tool_call("apply_patch", "{}"))
            .await
            .expect("unshadowed alias must retain builtin behavior");
        assert_eq!(result.result, "builtin-edit");
    }

    #[tokio::test]
    async fn namespace_fallback_executes_the_selected_secondary_exact_identity() {
        let secondary = RoutingStub::new(vec!["custom_tool"], "secondary-custom");
        let composite = CompositeToolExecutor::new(
            Arc::new(RoutingStub::new(Vec::new(), "builtin")),
            Arc::new(secondary),
        );

        let result = composite
            .execute(&create_test_tool_call("default::custom_tool", "{}"))
            .await
            .expect("namespace fallback must execute secondary exact identity");
        assert_eq!(result.result, "secondary-custom");
    }

    #[tokio::test]
    async fn selected_exact_owner_errors_never_fall_through() {
        for error in [
            ToolError::NotFound("secondary exact missing".to_string()),
            ToolError::Execution("secondary exact denied".to_string()),
        ] {
            let mut builtin = RoutingStub::new(vec!["Edit"], "builtin-fallback");
            builtin.apply_patch_alias = true;
            let builtin_executed = builtin.executed.clone();
            let mut secondary = RoutingStub::new(vec!["apply_patch"], "secondary");
            secondary.error = Some(error.clone());
            let composite = CompositeToolExecutor::new(Arc::new(builtin), Arc::new(secondary));

            let actual = composite
                .execute(&create_test_tool_call("apply_patch", "{}"))
                .await
                .expect_err("selected exact owner error must propagate");
            assert_eq!(actual.to_string(), error.to_string());
            assert!(builtin_executed.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn duplicate_exact_names_are_builtin_first_and_listed_once() {
        let builtin = RoutingStub::new(vec!["duplicate"], "builtin");
        let secondary = RoutingStub::new(vec!["duplicate"], "secondary");
        let secondary_executed = secondary.executed.clone();
        let composite = CompositeToolExecutor::new(Arc::new(builtin), Arc::new(secondary));

        let result = composite
            .execute(&create_test_tool_call("duplicate", "{}"))
            .await
            .expect("builtin duplicate owner must win");
        assert_eq!(result.result, "builtin");
        assert!(secondary_executed.lock().unwrap().is_empty());
        assert_eq!(
            composite
                .list_tools()
                .iter()
                .filter(|schema| schema.function.name == "duplicate")
                .count(),
            1
        );
    }

    #[test]
    fn composite_tool_guidance_respects_exact_builtin_shadows() {
        let tools = CompositeToolExecutor::new(
            Arc::new(RoutingStub::new(vec!["opaque"], "builtin")),
            Arc::new(RoutingStub::new(vec!["opaque", "other"], "server")),
        );
        assert_eq!(
            tools.tool_guidance_for(&["opaque"]).as_deref(),
            Some("builtin")
        );
        assert_eq!(
            tools.tool_guidance_for(&["other"]).as_deref(),
            Some("server")
        );
        assert!(tools.tool_guidance_for(&[]).is_none());
    }

    #[test]
    fn composite_tool_guidance_merges_builtin_and_mcp() {
        // Both present → joined with a blank line, builtin first.
        let both = CompositeToolExecutor::new(
            Arc::new(GuidanceStub(Some("BUILTIN"))),
            Arc::new(GuidanceStub(Some("MCP"))),
        );
        assert_eq!(both.tool_guidance().as_deref(), Some("BUILTIN\n\nMCP"));

        assert_eq!(both.tool_guidance_for(&[]), both.tool_guidance());

        // Only MCP present → just that.
        let mcp_only = CompositeToolExecutor::new(
            Arc::new(GuidanceStub(None)),
            Arc::new(GuidanceStub(Some("MCP"))),
        );
        assert_eq!(mcp_only.tool_guidance().as_deref(), Some("MCP"));

        // Neither present → None (no empty section leaks into the prompt).
        let neither =
            CompositeToolExecutor::new(Arc::new(GuidanceStub(None)), Arc::new(GuidanceStub(None)));
        assert!(neither.tool_guidance().is_none());
    }

    #[test]
    fn default_tool_guidance_is_none() {
        // The trait default contributes nothing unless an executor opts in.
        assert!(GuidanceStub(None).tool_guidance().is_none());
    }

    /// A builtin stub that returns an interactive `NeedsHuman` outcome (mirrors
    /// `conclusion_with_options`), used to prove the composite forwards it.
    struct NeedsHumanBuiltin;

    #[async_trait]
    impl ToolExecutor for NeedsHumanBuiltin {
        async fn execute(&self, _call: &ToolCall) -> std::result::Result<ToolResult, ToolError> {
            Err(ToolError::NotFound("stub".into()))
        }
        async fn execute_with_context_outcome(
            &self,
            _call: &ToolCall,
            _ctx: ToolExecutionContext<'_>,
        ) -> std::result::Result<ToolOutcome, ToolError> {
            Ok(ToolOutcome::NeedsHuman {
                question: bamboo_agent_core::PendingQuestion {
                    tool_call_id: "test-id".into(),
                    tool_name: "conclusion_with_options".into(),
                    question: "Pick one".into(),
                    options: vec!["A".into(), "B".into()],
                    allow_custom: false,
                    source: bamboo_agent_core::PendingQuestionSource::default(),
                },
                result: ToolResult {
                    success: true,
                    result: "{}".into(),
                    display_preference: Some("conclusion_with_options".into()),
                    images: Vec::new(),
                },
            })
        }
        fn list_tools(&self) -> Vec<ToolSchema> {
            Vec::new()
        }
    }

    /// Regression (PR #211 review): the composite MUST override
    /// `execute_with_context_outcome` and forward the inner outcome. The trait
    /// default would call `execute_with_context(...).map(Completed)`, and the
    /// composite's `execute_with_context` collapses the builtin outcome via
    /// `into_tool_result` (dropping the `PendingQuestion`) — so an interactive tool
    /// would never suspend on the live overlay→composite→builtin stack.
    #[tokio::test]
    async fn composite_preserves_builtin_needs_human_outcome() {
        let composite =
            CompositeToolExecutor::new(Arc::new(NeedsHumanBuiltin), Arc::new(GuidanceStub(None)));
        let call = create_test_tool_call("conclusion_with_options", "{}");
        let outcome = composite
            .execute_with_context_outcome(&call, ToolExecutionContext::none("test-id"))
            .await
            .expect("outcome ok");
        assert!(
            matches!(outcome, ToolOutcome::NeedsHuman { .. }),
            "composite must preserve the builtin NeedsHuman outcome, got {outcome:?}"
        );
    }

    /// A builtin stub whose permission gate always denies, to prove the composite
    /// delegates `check_permissions_for` to its builtin instead of the trait
    /// default (`Ok(None)`) — the default would silently skip the gate for the
    /// overlay chain stacked over the composite in production (issue #341).
    struct GateDenyingBuiltin;

    #[async_trait]
    impl ToolExecutor for GateDenyingBuiltin {
        async fn execute(&self, _call: &ToolCall) -> std::result::Result<ToolResult, ToolError> {
            Err(ToolError::NotFound("stub".into()))
        }
        async fn check_permissions_for(
            &self,
            _call: &ToolCall,
            _ctx: &ToolExecutionContext<'_>,
        ) -> std::result::Result<Option<ToolOutcome>, ToolError> {
            Err(ToolError::Execution("denied-by-builtin-gate".into()))
        }
        fn list_tools(&self) -> Vec<ToolSchema> {
            Vec::new()
        }
    }

    #[tokio::test]
    async fn composite_delegates_permission_gate_to_builtin() {
        let composite =
            CompositeToolExecutor::new(Arc::new(GateDenyingBuiltin), Arc::new(GuidanceStub(None)));
        let call = create_test_tool_call("memory", r#"{"action":"purge"}"#);
        let ctx = ToolExecutionContext::none("test-id");
        let result = composite.check_permissions_for(&call, &ctx).await;
        assert!(
            matches!(result, Err(ToolError::Execution(ref m)) if m.contains("denied-by-builtin-gate")),
            "composite must delegate the gate to its builtin, got: {result:?}"
        );
    }

    #[test]
    fn format_result_content_collects_images_and_keeps_text() {
        let content = vec![
            McpContentItem::Text {
                text: "screenshot 1280x536".to_string(),
                metadata: McpContentMetadata::default(),
            },
            McpContentItem::Image {
                data: "abc123".to_string(),
                mime_type: "image/jpeg".to_string(),
                metadata: McpContentMetadata::default(),
            },
        ];
        let (text, images) = McpToolExecutor::format_result_content(&content);
        assert!(text.contains("screenshot 1280x536"));
        assert_eq!(images.len(), 1);
        assert_eq!(images[0].mime_type, "image/jpeg");
        assert_eq!(images[0].data, "abc123");
    }

    fn create_test_tool_call(name: &str, args: &str) -> ToolCall {
        ToolCall {
            id: "test-id".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: name.to_string(),
                arguments: args.to_string(),
            },
        }
    }

    #[test]
    fn test_format_result_text() {
        let content = vec![
            McpContentItem::Text {
                text: "Hello".to_string(),
                metadata: McpContentMetadata::default(),
            },
            McpContentItem::Text {
                text: "World".to_string(),
                metadata: McpContentMetadata::default(),
            },
        ];
        let (text, images) = McpToolExecutor::format_result_content(&content);
        assert_eq!(text, "Hello\nWorld");
        assert!(images.is_empty());
    }

    #[test]
    fn test_format_result_image() {
        let content = vec![McpContentItem::Image {
            data: "base64imagedata".to_string(),
            mime_type: "image/png".to_string(),
            metadata: McpContentMetadata::default(),
        }];
        // The image is no longer flattened to a placeholder; it is collected
        // separately, with a short marker left in the text.
        let (text, images) = McpToolExecutor::format_result_content(&content);
        assert_eq!(text, "[image returned: image/png]");
        assert_eq!(images.len(), 1);
        assert_eq!(images[0].mime_type, "image/png");
        assert_eq!(images[0].data, "base64imagedata");
    }

    #[test]
    fn test_format_result_resource_with_text() {
        let content = vec![McpContentItem::Resource {
            resource: crate::types::McpResource {
                uri: "file:///test.txt".to_string(),
                mime_type: Some("text/plain".to_string()),
                text: Some("File content".to_string()),
                blob: None,
                meta: None,
            },
            metadata: McpContentMetadata::default(),
        }];
        let (text, _images) = McpToolExecutor::format_result_content(&content);
        assert_eq!(text, "[Resource file:///test.txt]: File content");
    }

    #[test]
    fn test_format_result_resource_without_text() {
        let content = vec![McpContentItem::Resource {
            resource: crate::types::McpResource {
                uri: "file:///test.bin".to_string(),
                mime_type: None,
                text: None,
                blob: Some("base64data".to_string()),
                meta: None,
            },
            metadata: McpContentMetadata::default(),
        }];
        let (text, _images) = McpToolExecutor::format_result_content(&content);
        assert!(text.starts_with("[MCP embedded resource]: "));
        assert!(text.contains("\"blob\":\"base64data\""));
    }

    #[test]
    fn non_native_content_and_metadata_reach_the_model_without_data_loss() {
        let audio: McpContentItem = serde_json::from_value(serde_json::json!({
            "type": "audio",
            "data": "UklGRg==",
            "mimeType": "audio/wav",
            "annotations": {"audience": ["assistant"]},
            "_meta": {"example.com/trace": "trace-1"}
        }))
        .expect("audio block");
        let link: McpContentItem = serde_json::from_value(serde_json::json!({
            "type": "resource_link",
            "uri": "file:///report.json",
            "name": "report",
            "icons": [{"src": "data:image/png;base64,AA=="}],
            "_meta": {"example.com/link": true}
        }))
        .expect("resource link block");
        let blob: McpContentItem = serde_json::from_value(serde_json::json!({
            "type": "resource",
            "resource": {
                "uri": "file:///payload.bin",
                "blob": "AAEC",
                "_meta": {"example.com/checksum": "abc"}
            },
            "annotations": {"priority": 1.0}
        }))
        .expect("embedded blob block");

        let (text, images) = McpToolExecutor::format_result_content(&[audio, link, blob]);
        assert!(images.is_empty());
        for preserved in [
            "UklGRg==",
            "audio/wav",
            "example.com/trace",
            "data:image/png;base64,AA==",
            "example.com/link",
            "AAEC",
            "example.com/checksum",
            "\"priority\":1.0",
        ] {
            assert!(
                text.contains(preserved),
                "formatted content omitted {preserved}: {text}"
            );
        }
    }

    #[test]
    fn test_format_result_mixed() {
        let content = vec![
            McpContentItem::Text {
                text: "Result:".to_string(),
                metadata: McpContentMetadata::default(),
            },
            McpContentItem::Image {
                data: "img".to_string(),
                mime_type: "image/png".to_string(),
                metadata: McpContentMetadata::default(),
            },
        ];
        let (text, images) = McpToolExecutor::format_result_content(&content);
        assert!(text.contains("Result:"));
        assert!(text.contains("[image returned:"));
        assert_eq!(images.len(), 1);
    }

    #[test]
    fn structured_content_is_preserved_without_duplicating_text_fallback() {
        let structured = McpStructuredContent::Value(serde_json::json!({
            "temperature": 22.5,
            "condition": "clear"
        }));
        let encoded = r#"{"condition":"clear","temperature":22.5}"#;
        assert_eq!(
            McpToolExecutor::append_structured_content(String::new(), &structured),
            encoded
        );
        assert_eq!(
            McpToolExecutor::append_structured_content(encoded.to_string(), &structured),
            encoded
        );
        assert_eq!(
            McpToolExecutor::append_structured_content(
                "Weather result".to_string(),
                &McpStructuredContent::Null,
            ),
            "Weather result\n[structured content]: null"
        );
    }

    #[tokio::test]
    async fn test_composite_executor_fallback() {
        let mut mock_builtin = MockToolExecutor::new();
        let mut mock_mcp = MockToolExecutor::new();

        // Built-in returns NotFound, so it should fall through to MCP
        mock_builtin
            .expect_execute()
            .returning(|_| Err(ToolError::NotFound("not found".to_string())));

        mock_mcp.expect_execute().returning(|_| {
            Ok(ToolResult {
                success: true,
                result: "MCP result".to_string(),
                display_preference: None,
                images: Vec::new(),
            })
        });

        mock_builtin
            .expect_list_tools()
            .returning(std::vec::Vec::new);
        mock_mcp.expect_list_tools().returning(std::vec::Vec::new);

        let composite = CompositeToolExecutor::new(Arc::new(mock_builtin), Arc::new(mock_mcp));

        let call = create_test_tool_call("test_tool", "{}");
        let result = composite.execute(&call).await.unwrap();
        assert!(result.success);
        assert_eq!(result.result, "MCP result");
    }

    #[tokio::test]
    async fn test_composite_executor_builtin_success() {
        let mut mock_builtin = MockToolExecutor::new();
        let mut mock_mcp = MockToolExecutor::new();

        // Built-in succeeds, MCP should not be called
        mock_builtin.expect_execute().returning(|_| {
            Ok(ToolResult {
                success: true,
                result: "Built-in result".to_string(),
                display_preference: None,
                images: Vec::new(),
            })
        });

        mock_builtin.expect_list_tools().returning(|| {
            vec![ToolSchema {
                schema_type: "function".to_string(),
                function: FunctionSchema {
                    name: "builtin_tool".to_string(),
                    description: "A built-in tool".to_string(),
                    parameters: serde_json::json!({}),
                },
            }]
        });
        mock_mcp.expect_list_tools().returning(Vec::new);

        let composite = CompositeToolExecutor::new(Arc::new(mock_builtin), Arc::new(mock_mcp));

        let call = create_test_tool_call("test_tool", "{}");
        let result = composite.execute(&call).await.unwrap();
        assert!(result.success);
        assert_eq!(result.result, "Built-in result");
    }

    #[tokio::test]
    async fn test_composite_executor_builtin_error() {
        let mut mock_builtin = MockToolExecutor::new();
        let mut mock_mcp = MockToolExecutor::new();

        // Built-in returns error (not NotFound), should propagate
        mock_builtin
            .expect_execute()
            .returning(|_| Err(ToolError::Execution("Built-in error".to_string())));

        mock_builtin.expect_list_tools().returning(|| {
            vec![ToolSchema {
                schema_type: "function".to_string(),
                function: FunctionSchema {
                    name: "builtin_tool".to_string(),
                    description: "A built-in tool".to_string(),
                    parameters: serde_json::json!({}),
                },
            }]
        });
        mock_mcp.expect_list_tools().returning(Vec::new);

        let composite = CompositeToolExecutor::new(Arc::new(mock_builtin), Arc::new(mock_mcp));

        let call = create_test_tool_call("test_tool", "{}");
        let result = composite.execute(&call).await;
        assert!(result.is_err());
        match result.unwrap_err() {
            ToolError::Execution(msg) => assert_eq!(msg, "Built-in error"),
            _ => panic!("Expected Execution error"),
        }
    }

    #[test]
    fn test_composite_list_tools() {
        let mut mock_builtin = MockToolExecutor::new();
        let mut mock_mcp = MockToolExecutor::new();

        mock_builtin.expect_list_tools().returning(|| {
            vec![ToolSchema {
                schema_type: "function".to_string(),
                function: FunctionSchema {
                    name: "builtin_tool".to_string(),
                    description: "Built-in tool".to_string(),
                    parameters: serde_json::json!({}),
                },
            }]
        });

        mock_mcp.expect_list_tools().returning(|| {
            vec![ToolSchema {
                schema_type: "function".to_string(),
                function: FunctionSchema {
                    name: "mcp_tool".to_string(),
                    description: "MCP tool".to_string(),
                    parameters: serde_json::json!({}),
                },
            }]
        });

        let composite = CompositeToolExecutor::new(Arc::new(mock_builtin), Arc::new(mock_mcp));

        let tools = composite.list_tools();
        assert_eq!(tools.len(), 2);
        assert_eq!(tools[0].function.name, "builtin_tool");
        assert_eq!(tools[1].function.name, "mcp_tool");
    }
}
