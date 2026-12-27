use async_trait::async_trait;
use bamboo_agent_core::tools::input_guard::{check_parsed_tool_input, check_raw_tool_input};

use bamboo_agent_core::tools::{
    parse_tool_args_best_effort, Tool, ToolCall, ToolError, ToolExecutionContext, ToolExecutor,
    ToolOutcome, ToolResult, ToolSchema,
};
use bamboo_domain::resolve_tool_reference_name;

#[derive(Clone, Debug, PartialEq, Eq)]
enum OverlayRoute {
    Overlay,
    BaseExact(String),
    BaseFallback,
}

/// Tool executor that overlays a single tool on top of an existing executor.
///
/// This is used to add server-only tools (like `SubAgent`) without mutating the
/// underlying built-in/MCP executor.
pub struct OverlayToolExecutor {
    base: std::sync::Arc<dyn ToolExecutor>,
    overlay: std::sync::Arc<dyn Tool>,
    native_subagent: bool,
    additional_permission_gate: Option<std::sync::Arc<dyn ToolExecutor>>,
    session_behavior_version: Option<Option<u32>>,
}

impl OverlayToolExecutor {
    pub fn new(base: std::sync::Arc<dyn ToolExecutor>, overlay: std::sync::Arc<dyn Tool>) -> Self {
        Self {
            base,
            overlay,
            native_subagent: false,
            additional_permission_gate: None,
            session_behavior_version: None,
        }
    }

    /// Only the host's concrete SubAgent can accept a deterministic review
    /// continuation. An overlay with the same name and schema is not proof.
    pub fn native_subagent(
        base: std::sync::Arc<dyn ToolExecutor>,
        tool: std::sync::Arc<crate::SubAgentTool>,
    ) -> Self {
        Self {
            native_subagent: true,
            ..Self::new(base, tool)
        }
    }

    /// Add an owner-specific operation gate while retaining every base gate.
    pub fn with_additional_permission_gate(
        mut self,
        gate: std::sync::Arc<dyn ToolExecutor>,
    ) -> Self {
        self.additional_permission_gate = Some(gate);
        self
    }

    async fn check_overlay_permissions(
        &self,
        call: &ToolCall,
        args: &serde_json::Value,
        ctx: &ToolExecutionContext<'_>,
    ) -> Result<Option<ToolOutcome>, ToolError> {
        let base_check =
            self.base
                .check_permissions_for_resolved(call, self.overlay.name(), args, ctx);
        let selected_contract = self.local_execution_contract(self.overlay.name());
        let send_contract =
            bamboo_tools::scoped_session_send_permission::framework_session_send_contract(
                self.overlay.name(),
            );
        let outcome = if send_contract.is_some()
            && selected_contract == send_contract
            && bamboo_tools::scoped_session_send_permission::is_framework_send(
                self.overlay.name(),
                args.get("action").and_then(serde_json::Value::as_str),
            ) {
            bamboo_tools::scoped_session_send_permission::with_framework_scoped_session_send_restriction(
                call,
                args,
                selected_contract,
                base_check,
            )
            .await?
        } else if self.overlay.name() == "session_loop"
            && selected_contract
                == Some(bamboo_tools::session_loop_permission::SESSION_LOOP_EXECUTION_CONTRACT)
            && bamboo_tools::session_loop_permission::is_session_loop_mutation(args)
        {
            bamboo_tools::session_loop_permission::with_framework_session_loop_permission(
                call,
                args,
                selected_contract,
                base_check,
            )
            .await?
        } else {
            base_check.await?
        };
        if let Some(outcome) = outcome {
            return Ok(Some(outcome));
        }
        match &self.additional_permission_gate {
            Some(gate) => {
                gate.check_permissions_for_resolved(call, self.overlay.name(), args, ctx)
                    .await
            }
            None => Ok(None),
        }
    }

    /// Resolve the args to hand the overlay tool, parsing the raw JSON at most
    /// once (issue #106). When the dispatch loop already parsed them (threaded via
    /// `ctx.pre_parsed_args`), reuse that value — the malformed-args fallback
    /// `warn!` was already emitted (or not) at the dispatch site, so it is never
    /// re-emitted here. Otherwise parse leniently, warning once on fallback,
    /// preserving the original single-parse-per-consumer behavior.
    fn resolve_args(&self, call: &ToolCall, ctx: &ToolExecutionContext<'_>) -> serde_json::Value {
        if let Some(pre_parsed) = ctx.pre_parsed_args {
            return pre_parsed.clone();
        }
        let args_raw = call.function.arguments.trim();
        let (args, parse_warning) = parse_tool_args_best_effort(&call.function.arguments);
        if let Some(warning) = parse_warning {
            // A repaired JSON warning contains a preview of the arguments.
            // Browser calls can carry typed input or in-memory file bytes, and
            // browser_eval can carry page source. A repaired preview must not
            // reach logs, including for namespaced calls resolved here.
            let private_arguments = [
                "browser",
                "browser_eval",
                "session_message",
                "session_coordination",
                "session_loop",
                "spawn_session",
                "work_overview",
                "work_search",
                "work_inspect",
                "work_changes",
                "work_update",
                "work_dispatch",
                "project_manager_work",
                "work_project_manager",
            ]
            .iter()
            .any(|name| self.overlay.name().eq_ignore_ascii_case(name));
            let warning_for_log = if private_arguments {
                "[redacted]"
            } else {
                warning.as_str()
            };
            tracing::warn!(
                "Overlay tool argument parsing fallback applied: tool_call_id={}, tool_name={}, args_len={}, warning={}",
                call.id,
                call.function.name,
                args_raw.len(),
                warning_for_log
            );
        }
        args
    }

    /// Resolve against the complete overlay + base catalog. Exact base
    /// identities are considered before any compatibility alias can select the
    /// overlay; an intentional same-name overlay replacement retains precedence.
    fn route(&self, reference: &str) -> OverlayRoute {
        let contains = |candidate: &str| {
            candidate == self.overlay.name() || self.base.owns_exact_tool(candidate)
        };
        let resolved = match self.session_behavior_version {
            Some(version) => {
                bamboo_domain::resolve_session_tool_reference(version, reference, contains)
            }
            None => resolve_tool_reference_name(reference, contains),
        };
        if resolved.is_none()
            && self.session_behavior_version.is_some()
            && bamboo_domain::independent_root_spawn_reference(reference)
        {
            // A retained version is already bound, including None/v1. Keep an
            // unresolved Root reference exact so raw fallback cannot reinterpret
            // the bound invocation through a lower executor as a Child.
            return OverlayRoute::BaseExact("spawn_session".into());
        }
        match resolved {
            Some(execution_name) if execution_name == self.overlay.name() => OverlayRoute::Overlay,
            Some(execution_name) => OverlayRoute::BaseExact(execution_name),
            None => OverlayRoute::BaseFallback,
        }
    }

    async fn execute_overlay_outcome(
        &self,
        call: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> Result<ToolOutcome, ToolError> {
        check_raw_tool_input(self.overlay.name(), &call.function.arguments)?;
        let args = self.resolve_args(call, &ctx);
        check_parsed_tool_input(self.overlay.name(), &args)?;
        if let Some(outcome) = self.check_overlay_permissions(call, &args, &ctx).await? {
            return Ok(outcome);
        }
        self.overlay.invoke(args, ctx.to_tool_ctx()).await
    }
}

#[async_trait]
impl ToolExecutor for OverlayToolExecutor {
    fn for_session(
        &self,
        session: &bamboo_domain::Session,
    ) -> Option<std::sync::Arc<dyn ToolExecutor>> {
        self.base.for_session(session).map(|base| {
            std::sync::Arc::new(Self {
                base,
                overlay: self.overlay.clone(),
                native_subagent: self.native_subagent,
                additional_permission_gate: self.additional_permission_gate.clone(),
                session_behavior_version: Some(session.session_version),
            }) as std::sync::Arc<dyn ToolExecutor>
        })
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
        self.execute_with_context_outcome(call, ctx)
            .await
            .map(ToolOutcome::into_tool_result)
    }

    async fn execute_with_context_outcome(
        &self,
        call: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> Result<ToolOutcome, ToolError> {
        match self.route(&call.function.name) {
            OverlayRoute::Overlay => self.execute_overlay_outcome(call, ctx).await,
            OverlayRoute::BaseExact(execution_name) => {
                self.base
                    .execute_exact_with_context_outcome(call, &execution_name, ctx)
                    .await
            }
            OverlayRoute::BaseFallback => self.base.execute_with_context_outcome(call, ctx).await,
        }
    }

    async fn execute_exact_with_context_outcome(
        &self,
        call: &ToolCall,
        execution_name: &str,
        ctx: ToolExecutionContext<'_>,
    ) -> Result<ToolOutcome, ToolError> {
        if execution_name == self.overlay.name() {
            self.execute_overlay_outcome(call, ctx).await
        } else if self.base.owns_exact_tool(execution_name) {
            self.base
                .execute_exact_with_context_outcome(call, execution_name, ctx)
                .await
        } else {
            Err(ToolError::NotFound(format!(
                "Tool '{}' not found",
                execution_name
            )))
        }
    }

    /// Delegate the permission gate to the base executor so stacked overlays
    /// chain down to the built-in executor's real check (issue #341). A wrapper
    /// must never silently answer "allowed" — it defers to whatever it wraps.
    async fn check_permissions_for(
        &self,
        call: &ToolCall,
        ctx: &ToolExecutionContext<'_>,
    ) -> Result<Option<ToolOutcome>, ToolError> {
        match self.route(&call.function.name) {
            OverlayRoute::Overlay => {
                let args = ctx
                    .pre_parsed_args
                    .cloned()
                    .unwrap_or_else(|| parse_tool_args_best_effort(&call.function.arguments).0);
                self.check_overlay_permissions(call, &args, ctx).await
            }
            OverlayRoute::BaseExact(execution_name) => {
                self.base
                    .check_permissions_for_exact(call, &execution_name, ctx)
                    .await
            }
            OverlayRoute::BaseFallback => self.base.check_permissions_for(call, ctx).await,
        }
    }

    async fn check_permissions_for_exact(
        &self,
        call: &ToolCall,
        execution_name: &str,
        ctx: &ToolExecutionContext<'_>,
    ) -> Result<Option<ToolOutcome>, ToolError> {
        if execution_name == self.overlay.name() {
            let args = ctx
                .pre_parsed_args
                .cloned()
                .unwrap_or_else(|| parse_tool_args_best_effort(&call.function.arguments).0);
            self.check_overlay_permissions(call, &args, ctx).await
        } else if self.base.owns_exact_tool(execution_name) {
            self.base
                .check_permissions_for_exact(call, execution_name, ctx)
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
    ) -> Result<Option<ToolOutcome>, ToolError> {
        if execution_name == self.overlay.name() {
            self.check_overlay_permissions(call, args, ctx).await
        } else {
            self.base
                .check_permissions_for_resolved(call, execution_name, args, ctx)
                .await
        }
    }

    fn exact_tool_owner(&self, name: &str) -> Option<&dyn ToolExecutor> {
        if name == self.overlay.name() {
            Some(self)
        } else {
            self.base.exact_tool_owner(name)
        }
    }

    fn local_tool_is_native_builtin(&self, name: &str) -> bool {
        self.native_subagent && name == "SubAgent"
    }

    fn local_execution_contract(&self, name: &str) -> Option<&'static str> {
        (name == self.overlay.name())
            .then(|| self.overlay.execution_contract())
            .flatten()
    }

    fn local_tool_instance(
        &self,
        name: &str,
    ) -> Option<std::sync::Arc<dyn bamboo_agent_core::tools::Tool>> {
        (name == self.overlay.name()).then(|| self.overlay.clone())
    }

    fn list_tools(&self) -> Vec<ToolSchema> {
        let mut tools = self.base.list_tools();

        // Ensure overlay tool is present exactly once.
        let overlay_schema = self.overlay.to_schema();
        let overlay_name = overlay_schema.function.name.clone();
        tools.retain(|t| t.function.name != overlay_name);
        tools.push(overlay_schema);

        tools.sort_by_key(|t| t.function.name.clone());
        tools
    }

    // An overlay adds one host tool and keeps the base executor's live
    // guidance. Query it on demand so disconnected servers disappear.
    fn tool_guidance(&self) -> Option<String> {
        self.base.tool_guidance()
    }
    fn tool_guidance_for(&self, exposed: &[&str]) -> Option<String> {
        let visible: Vec<_> = exposed
            .iter()
            .copied()
            .filter(|name| *name != self.overlay.name())
            .collect();
        self.base.tool_guidance_for(&visible)
    }

    fn owns_exact_tool(&self, tool_name: &str) -> bool {
        tool_name == self.overlay.name() || self.base.owns_exact_tool(tool_name)
    }

    fn tool_mutability(&self, tool_name: &str) -> bamboo_agent_core::ToolMutability {
        match self.route(tool_name) {
            OverlayRoute::Overlay => self.overlay.classify(&serde_json::Value::Null).mutability,
            OverlayRoute::BaseExact(execution_name) => self.base.tool_mutability(&execution_name),
            OverlayRoute::BaseFallback => self.base.tool_mutability(tool_name),
        }
    }

    fn call_mutability(&self, call: &ToolCall) -> bamboo_agent_core::ToolMutability {
        self.call_parallel_classification(call).0
    }

    fn tool_concurrency_safe(&self, tool_name: &str) -> bool {
        match self.route(tool_name) {
            OverlayRoute::Overlay => {
                self.overlay
                    .classify(&serde_json::Value::Null)
                    .parallel_safe
            }
            OverlayRoute::BaseExact(execution_name) => {
                self.base.tool_concurrency_safe(&execution_name)
            }
            OverlayRoute::BaseFallback => self.base.tool_concurrency_safe(tool_name),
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
            OverlayRoute::Overlay => {
                let args = parse_tool_args_best_effort(&call.function.arguments).0;
                let class = self.overlay.classify(&args);
                (class.mutability, class.parallel_safe)
            }
            OverlayRoute::BaseExact(execution_name) => {
                let mut exact_call = call.clone();
                exact_call.function.name = execution_name;
                self.base.call_parallel_classification(&exact_call)
            }
            OverlayRoute::BaseFallback => self.base.call_parallel_classification(call),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use serde_json::json;

    use bamboo_agent_core::tools::{FunctionCall, FunctionSchema, ToolCtx};

    struct BaseExecutor;

    #[async_trait]
    impl ToolExecutor for BaseExecutor {
        async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
            Err(ToolError::Execution(format!(
                "base executor called for {}",
                call.function.name
            )))
        }

        async fn execute_with_context(
            &self,
            call: &ToolCall,
            _ctx: ToolExecutionContext<'_>,
        ) -> Result<ToolResult, ToolError> {
            self.execute(call).await
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            Vec::new()
        }
    }

    #[test]
    fn nested_overlays_keep_current_mcp_guidance_once() {
        struct LiveBase(std::sync::atomic::AtomicBool);
        #[async_trait]
        impl ToolExecutor for LiveBase {
            async fn execute(&self, _: &ToolCall) -> Result<ToolResult, ToolError> {
                unreachable!()
            }

            fn list_tools(&self) -> Vec<ToolSchema> {
                Vec::new()
            }

            fn tool_guidance(&self) -> Option<String> {
                self.0
                    .load(std::sync::atomic::Ordering::Relaxed)
                    .then(|| "Nova: Plan ahead by label".to_owned())
            }

            fn tool_guidance_for(&self, exposed: &[&str]) -> Option<String> {
                assert!(!exposed.contains(&"workspace") && !exposed.contains(&"SubAgent"));
                if exposed.contains(&"opaque") {
                    self.tool_guidance()
                } else {
                    None
                }
            }
        }

        let base = std::sync::Arc::new(LiveBase(std::sync::atomic::AtomicBool::new(false)));
        let inner = OverlayToolExecutor::new(
            base.clone(),
            std::sync::Arc::new(NamedOverlayTool("workspace")),
        );
        let outer = OverlayToolExecutor::new(
            std::sync::Arc::new(inner),
            std::sync::Arc::new(SubAgentOverlayTool),
        );
        for ready in [false, true, false] {
            base.0.store(ready, std::sync::atomic::Ordering::Relaxed);
            assert_eq!(
                outer.tool_guidance().as_deref(),
                ready.then_some("Nova: Plan ahead by label")
            );
            assert!(outer
                .tool_guidance_for(&["workspace", "SubAgent"])
                .is_none());
            assert_eq!(
                outer.tool_guidance_for(&["workspace", "SubAgent", "opaque"]),
                outer.tool_guidance()
            );
        }
    }

    struct BrowserPermissionGate;

    #[async_trait]
    impl ToolExecutor for BrowserPermissionGate {
        async fn execute(&self, _call: &ToolCall) -> Result<ToolResult, ToolError> {
            unreachable!("the overlay owns browser calls")
        }

        async fn check_permissions_for_resolved(
            &self,
            _call: &ToolCall,
            execution_name: &str,
            args: &serde_json::Value,
            _ctx: &ToolExecutionContext<'_>,
        ) -> Result<Option<ToolOutcome>, ToolError> {
            bamboo_tools::permission::check_permissions(execution_name, args)
                .map_err(|_| ToolError::InvalidArguments("invalid browser arguments".into()))?;
            Ok(None)
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            Vec::new()
        }
    }

    struct SubAgentOverlayTool;

    #[async_trait]
    impl Tool for SubAgentOverlayTool {
        fn name(&self) -> &str {
            "SubAgent"
        }

        fn description(&self) -> &str {
            "overlay sub agent"
        }

        fn parameters_schema(&self) -> serde_json::Value {
            json!({"type":"object","properties":{}})
        }

        fn classify(&self, _args: &serde_json::Value) -> bamboo_agent_core::ToolClass {
            bamboo_agent_core::ToolClass::READONLY_PARALLEL
        }

        async fn invoke(
            &self,
            _args: serde_json::Value,
            _ctx: ToolCtx,
        ) -> Result<ToolOutcome, ToolError> {
            Ok(ToolOutcome::Completed(ToolResult {
                success: true,
                result: "overlay".to_string(),
                display_preference: None,
                images: Vec::new(),
            }))
        }
    }

    fn make_call(name: &str) -> ToolCall {
        ToolCall {
            id: "call_1".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: name.to_string(),
                arguments: "{}".to_string(),
            },
        }
    }

    #[tokio::test]
    async fn oversized_overlay_arguments_are_rejected_before_invocation() {
        let overlay = OverlayToolExecutor::new(
            std::sync::Arc::new(BaseExecutor),
            std::sync::Arc::new(SubAgentOverlayTool),
        );
        let mut call = make_call("sub_task");
        call.function.arguments = json!({"prompt": "x".repeat(256 * 1024)}).to_string();
        assert!(matches!(
            overlay.execute(&call).await,
            Err(ToolError::InvalidArguments(_))
        ));

        call.function.arguments = "{}".into();
        let args = json!({"prompt": "x".repeat(256 * 1024)});
        let mut ctx = ToolExecutionContext::none(&call.id);
        ctx.pre_parsed_args = Some(&args);
        assert!(matches!(
            overlay.execute_with_context(&call, ctx).await,
            Err(ToolError::InvalidArguments(_))
        ));
    }

    #[tokio::test]
    async fn overlay_executor_routes_spawn_alias_to_overlay_tool() {
        let overlay = OverlayToolExecutor::new(
            std::sync::Arc::new(BaseExecutor),
            std::sync::Arc::new(SubAgentOverlayTool),
        );

        let result = overlay
            .execute(&make_call("sub_task"))
            .await
            .expect("spawn alias should route to overlay");

        assert!(result.success);
        assert_eq!(result.result, "overlay");
    }

    #[tokio::test]
    async fn overlay_executor_keeps_non_overlay_calls_on_base_executor() {
        let overlay = OverlayToolExecutor::new(
            std::sync::Arc::new(BaseExecutor),
            std::sync::Arc::new(SubAgentOverlayTool),
        );

        let err = overlay
            .execute(&make_call("Read"))
            .await
            .expect_err("non-overlay call should stay on base executor");

        assert!(
            matches!(err, ToolError::Execution(msg) if msg.contains("base executor called for Read"))
        );
    }

    struct ExactBaseExecutor {
        name: &'static str,
        result: Result<&'static str, ToolError>,
    }

    #[async_trait]
    impl ToolExecutor for ExactBaseExecutor {
        async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
            if call.function.name != self.name {
                return Err(ToolError::NotFound(call.function.name.clone()));
            }
            let result = self.result.clone()?;
            Ok(ToolResult {
                success: true,
                result: result.to_string(),
                display_preference: None,
                images: Vec::new(),
            })
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            vec![ToolSchema {
                schema_type: "function".to_string(),
                function: FunctionSchema {
                    name: self.name.to_string(),
                    description: "exact base tool".to_string(),
                    parameters: json!({"type":"object"}),
                },
            }]
        }

        fn owns_exact_tool(&self, tool_name: &str) -> bool {
            tool_name == self.name
        }

        fn call_parallel_classification(
            &self,
            call: &ToolCall,
        ) -> (bamboo_agent_core::ToolMutability, bool) {
            assert_eq!(call.function.name, self.name);
            (bamboo_agent_core::ToolMutability::Mutating, false)
        }
    }

    struct NamedOverlayTool(&'static str);

    #[async_trait]
    impl Tool for NamedOverlayTool {
        fn name(&self) -> &str {
            self.0
        }

        fn description(&self) -> &str {
            "named overlay"
        }

        fn parameters_schema(&self) -> serde_json::Value {
            json!({"type":"object"})
        }

        async fn invoke(
            &self,
            _args: serde_json::Value,
            _ctx: ToolCtx,
        ) -> Result<ToolOutcome, ToolError> {
            Ok(ToolOutcome::Completed(ToolResult {
                success: true,
                result: format!("overlay:{}", self.0),
                display_preference: None,
                images: Vec::new(),
            }))
        }
    }

    #[tokio::test]
    async fn exact_base_spawn_session_beats_overlay_alias_through_stacked_overlays() {
        let base: std::sync::Arc<dyn ToolExecutor> = std::sync::Arc::new(ExactBaseExecutor {
            name: "spawn_session",
            result: Ok("exact-base"),
        });
        let subagent: std::sync::Arc<dyn ToolExecutor> = std::sync::Arc::new(
            OverlayToolExecutor::new(base, std::sync::Arc::new(SubAgentOverlayTool)),
        );
        let stacked =
            OverlayToolExecutor::new(subagent, std::sync::Arc::new(NamedOverlayTool("memory")));

        assert!(stacked.owns_exact_tool("spawn_session"));
        let exact = stacked
            .execute(&make_call("spawn_session"))
            .await
            .expect("base exact owner must win");
        assert_eq!(exact.result, "exact-base");

        let alias = stacked
            .execute(&make_call("sub_task"))
            .await
            .expect("unshadowed alias must reach SubAgent overlay");
        assert_eq!(alias.result, "overlay");
    }

    struct ReResolvingPermissionBase {
        executed: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        permission_checked: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        classified: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl ToolExecutor for ReResolvingPermissionBase {
        async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
            if call.function.name != "spawn_session" {
                return Err(ToolError::NotFound(call.function.name.clone()));
            }
            self.executed
                .lock()
                .unwrap()
                .push(call.function.name.clone());
            Ok(ToolResult {
                success: true,
                result: "exact-base".to_string(),
                display_preference: None,
                images: Vec::new(),
            })
        }

        async fn check_permissions_for(
            &self,
            call: &ToolCall,
            _ctx: &ToolExecutionContext<'_>,
        ) -> Result<Option<ToolOutcome>, ToolError> {
            let permission_name = if call.function.name == "default::spawn_session" {
                "SubAgent"
            } else {
                &call.function.name
            };
            self.permission_checked
                .lock()
                .unwrap()
                .push(permission_name.to_string());
            Ok(None)
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            vec![ToolSchema {
                schema_type: "function".to_string(),
                function: FunctionSchema {
                    name: "spawn_session".to_string(),
                    description: "exact base tool".to_string(),
                    parameters: json!({"type":"object"}),
                },
            }]
        }

        fn owns_exact_tool(&self, tool_name: &str) -> bool {
            tool_name == "spawn_session"
        }

        fn call_parallel_classification(
            &self,
            call: &ToolCall,
        ) -> (bamboo_agent_core::ToolMutability, bool) {
            self.classified
                .lock()
                .unwrap()
                .push(call.function.name.clone());
            (bamboo_agent_core::ToolMutability::Mutating, false)
        }
    }

    #[tokio::test]
    async fn stacked_overlays_keep_base_exact_owner_for_permission_and_classification() {
        let executed = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let permission_checked = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let classified = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let base = std::sync::Arc::new(ReResolvingPermissionBase {
            executed: executed.clone(),
            permission_checked: permission_checked.clone(),
            classified: classified.clone(),
        });
        let call = make_call("default::spawn_session");
        let ctx = ToolExecutionContext::none(&call.id);

        base.check_permissions_for(&call, &ctx)
            .await
            .expect("raw permission mismatch repro");
        assert_eq!(permission_checked.lock().unwrap().as_slice(), ["SubAgent"]);
        permission_checked.lock().unwrap().clear();

        let subagent: std::sync::Arc<dyn ToolExecutor> = std::sync::Arc::new(
            OverlayToolExecutor::new(base, std::sync::Arc::new(SubAgentOverlayTool)),
        );
        let stacked =
            OverlayToolExecutor::new(subagent, std::sync::Arc::new(NamedOverlayTool("memory")));

        let result = stacked
            .execute(&call)
            .await
            .expect("stacked exact base owner executes");
        assert_eq!(result.result, "exact-base");
        stacked
            .check_permissions_for(&call, &ctx)
            .await
            .expect("stacked exact base owner permission check");
        assert_eq!(
            stacked.call_parallel_classification(&call),
            (bamboo_agent_core::ToolMutability::Mutating, false)
        );

        assert_eq!(executed.lock().unwrap().as_slice(), ["spawn_session"]);
        assert_eq!(
            permission_checked.lock().unwrap().as_slice(),
            ["spawn_session"]
        );
        assert_eq!(classified.lock().unwrap().as_slice(), ["spawn_session"]);
    }

    #[tokio::test]
    async fn exact_base_not_found_is_not_reinterpreted_as_overlay_alias() {
        let overlay = OverlayToolExecutor::new(
            std::sync::Arc::new(ExactBaseExecutor {
                name: "spawn_session",
                result: Err(ToolError::NotFound("exact owner failed".to_string())),
            }),
            std::sync::Arc::new(SubAgentOverlayTool),
        );

        let error = overlay
            .execute(&make_call("spawn_session"))
            .await
            .expect_err("exact owner error must propagate");
        assert!(matches!(error, ToolError::NotFound(message) if message == "exact owner failed"));
    }

    #[tokio::test]
    async fn namespace_fallback_dispatches_the_resolved_exact_base_identity() {
        let overlay = OverlayToolExecutor::new(
            std::sync::Arc::new(ExactBaseExecutor {
                name: "custom_tool",
                result: Ok("base-custom"),
            }),
            std::sync::Arc::new(SubAgentOverlayTool),
        );
        let call = make_call("default::custom_tool");

        let result = overlay
            .execute(&call)
            .await
            .expect("namespace fallback must execute base exact identity");
        assert_eq!(result.result, "base-custom");
        assert_eq!(
            overlay.call_parallel_classification(&call),
            (bamboo_agent_core::ToolMutability::Mutating, false)
        );
    }

    #[tokio::test]
    async fn same_name_overlay_replacement_keeps_overlay_precedence() {
        let overlay = OverlayToolExecutor::new(
            std::sync::Arc::new(ExactBaseExecutor {
                name: "SubAgent",
                result: Ok("base-subagent"),
            }),
            std::sync::Arc::new(SubAgentOverlayTool),
        );

        let result = overlay
            .execute(&make_call("SubAgent"))
            .await
            .expect("same-name overlay must replace base");
        assert_eq!(result.result, "overlay");
        assert_eq!(
            overlay
                .list_tools()
                .iter()
                .filter(|schema| schema.function.name == "SubAgent")
                .count(),
            1
        );
    }

    #[test]
    fn alias_classification_uses_the_selected_overlay_identity() {
        let overlay = OverlayToolExecutor::new(
            std::sync::Arc::new(BaseExecutor),
            std::sync::Arc::new(SubAgentOverlayTool),
        );

        assert_eq!(
            overlay.call_parallel_classification(&make_call("sub_task")),
            (bamboo_agent_core::ToolMutability::ReadOnly, true)
        );
    }

    struct ResolvedPermissionBase {
        seen: std::sync::Arc<std::sync::Mutex<Option<(String, serde_json::Value)>>>,
    }

    #[async_trait]
    impl ToolExecutor for ResolvedPermissionBase {
        async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
            Err(ToolError::NotFound(call.function.name.clone()))
        }

        async fn check_permissions_for(
            &self,
            _call: &ToolCall,
            _ctx: &ToolExecutionContext<'_>,
        ) -> Result<Option<ToolOutcome>, ToolError> {
            panic!("overlay must use the resolved permission seam")
        }

        async fn check_permissions_for_resolved(
            &self,
            _call: &ToolCall,
            execution_name: &str,
            args: &serde_json::Value,
            _ctx: &ToolExecutionContext<'_>,
        ) -> Result<Option<ToolOutcome>, ToolError> {
            *self.seen.lock().unwrap() = Some((execution_name.to_string(), args.clone()));
            Ok(None)
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            Vec::new()
        }
    }

    #[tokio::test]
    async fn alias_permission_gate_receives_overlay_identity_and_effective_args() {
        let seen = std::sync::Arc::new(std::sync::Mutex::new(None));
        let overlay = OverlayToolExecutor::new(
            std::sync::Arc::new(ResolvedPermissionBase { seen: seen.clone() }),
            std::sync::Arc::new(SubAgentOverlayTool),
        );
        let call = make_call_with_args("sub_task", r#"{"prompt":"inspect"}"#);

        overlay.execute(&call).await.expect("execute overlay alias");

        let recorded = seen.lock().unwrap().clone().expect("permission record");
        assert_eq!(recorded.0, "SubAgent");
        assert_eq!(recorded.1, json!({"prompt": "inspect"}));
    }

    // ---- issue #341: overlay tools must hit the base permission gate ---------

    use std::sync::atomic::{AtomicBool, Ordering};

    fn make_call_with_args(name: &str, args: &str) -> ToolCall {
        ToolCall {
            id: "call_1".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: name.to_string(),
                arguments: args.to_string(),
            },
        }
    }

    /// An overlay tool named `memory` that records whether it was actually
    /// invoked, so a test can prove the permission gate blocked it BEFORE it ran.
    struct RecordingMemoryOverlayTool {
        invoked: std::sync::Arc<AtomicBool>,
    }

    #[async_trait]
    impl Tool for RecordingMemoryOverlayTool {
        fn name(&self) -> &str {
            "memory"
        }

        fn description(&self) -> &str {
            "overlay memory tool"
        }

        fn parameters_schema(&self) -> serde_json::Value {
            json!({"type":"object","properties":{"action":{"type":"string"}}})
        }

        async fn invoke(
            &self,
            _args: serde_json::Value,
            _ctx: ToolCtx,
        ) -> Result<ToolOutcome, ToolError> {
            self.invoked.store(true, Ordering::SeqCst);
            Ok(ToolOutcome::Completed(ToolResult {
                success: true,
                result: "purged".to_string(),
                display_preference: None,
                images: Vec::new(),
            }))
        }
    }

    #[tokio::test]
    async fn overlay_memory_purge_is_denied_by_base_permission_gate() {
        // Full composition: an OverlayToolExecutor over a real BuiltinToolExecutor
        // that carries a permission checker (deny-dangerous). A destructive
        // `memory purge` overlay call must now route through the base's permission
        // check (which classifies it as a durable WriteFile) and be DENIED instead
        // of silently invoked — the exact hole issue #341 fixed.
        let invoked = std::sync::Arc::new(AtomicBool::new(false));
        let base = bamboo_tools::BuiltinToolExecutor::new_with_permissions(std::sync::Arc::new(
            bamboo_tools::permission::DenyDangerousPermissionChecker,
        ));
        let overlay = OverlayToolExecutor::new(
            std::sync::Arc::new(base),
            std::sync::Arc::new(RecordingMemoryOverlayTool {
                invoked: invoked.clone(),
            }),
        );

        let call = make_call_with_args("memory", r#"{"action":"purge"}"#);
        let result = overlay.execute(&call).await;

        assert!(
            matches!(result, Err(ToolError::Execution(_))),
            "gated overlay call must be denied, got: {result:?}"
        );
        assert!(
            !invoked.load(Ordering::SeqCst),
            "overlay tool must NOT run when the permission gate denies it"
        );
    }

    #[tokio::test]
    async fn overlay_read_only_memory_action_passes_gate_and_runs() {
        // Control: a read-only `memory query` is NOT classified as a write, so the
        // gate is a no-op and the overlay tool still runs — proving the gate only
        // blocks the actions it should, not every overlay call.
        let invoked = std::sync::Arc::new(AtomicBool::new(false));
        let base = bamboo_tools::BuiltinToolExecutor::new_with_permissions(std::sync::Arc::new(
            bamboo_tools::permission::DenyDangerousPermissionChecker,
        ));
        let overlay = OverlayToolExecutor::new(
            std::sync::Arc::new(base),
            std::sync::Arc::new(RecordingMemoryOverlayTool {
                invoked: invoked.clone(),
            }),
        );

        let call = make_call_with_args("memory", r#"{"action":"query"}"#);
        let result = overlay
            .execute(&call)
            .await
            .expect("read-only overlay action should pass the gate");

        assert!(result.success);
        assert_eq!(result.result, "purged");
        assert!(
            invoked.load(Ordering::SeqCst),
            "read-only overlay action must actually run"
        );
    }

    /// A base executor whose permission gate always denies, and whose execute
    /// paths would panic if reached — proves the overlay consults the base's
    /// `check_permissions_for` and short-circuits on `Err` before invoking.
    struct GateDenyingBaseExecutor;

    #[async_trait]
    impl ToolExecutor for GateDenyingBaseExecutor {
        async fn execute(&self, _call: &ToolCall) -> Result<ToolResult, ToolError> {
            panic!("base execute must not be reached for a denied overlay call");
        }

        async fn execute_with_context(
            &self,
            _call: &ToolCall,
            _ctx: ToolExecutionContext<'_>,
        ) -> Result<ToolResult, ToolError> {
            panic!("base execute_with_context must not be reached for a denied overlay call");
        }

        async fn check_permissions_for(
            &self,
            _call: &ToolCall,
            _ctx: &ToolExecutionContext<'_>,
        ) -> Result<Option<ToolOutcome>, ToolError> {
            Err(ToolError::Execution("denied-by-base-gate".to_string()))
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            Vec::new()
        }
    }

    #[tokio::test]
    async fn overlay_call_short_circuits_on_base_gate_error_before_invoke() {
        // Minimal proof of routing: the overlay call reaches the base's
        // `check_permissions_for`, and its `Err` is returned before the overlay
        // tool's `invoke` runs (the overlay tool records if it ran).
        let invoked = std::sync::Arc::new(AtomicBool::new(false));
        let overlay = OverlayToolExecutor::new(
            std::sync::Arc::new(GateDenyingBaseExecutor),
            std::sync::Arc::new(RecordingMemoryOverlayTool {
                invoked: invoked.clone(),
            }),
        );

        let call = make_call_with_args("memory", r#"{"action":"purge"}"#);
        let err = overlay
            .execute(&call)
            .await
            .expect_err("base gate error must short-circuit the overlay call");

        assert!(
            matches!(err, ToolError::Execution(msg) if msg.contains("denied-by-base-gate")),
            "overlay must return the base gate's error verbatim"
        );
        assert!(
            !invoked.load(Ordering::SeqCst),
            "overlay tool must NOT run when the base gate errors"
        );
    }

    #[tokio::test]
    async fn overlay_check_permissions_for_delegates_to_base() {
        // The overlay's own `check_permissions_for` delegates to the base, so a
        // wrapper stacked over this overlay chains down to the real check.
        let overlay = OverlayToolExecutor::new(
            std::sync::Arc::new(GateDenyingBaseExecutor),
            std::sync::Arc::new(RecordingMemoryOverlayTool {
                invoked: std::sync::Arc::new(AtomicBool::new(false)),
            }),
        );

        let call = make_call_with_args("memory", r#"{"action":"purge"}"#);
        let ctx = ToolExecutionContext::none(&call.id);
        let result = overlay.check_permissions_for(&call, &ctx).await;

        assert!(
            matches!(result, Err(ToolError::Execution(ref msg)) if msg.contains("denied-by-base-gate")),
            "overlay check_permissions_for must return the base's decision, got: {result:?}"
        );
    }

    // ---- issue #106: overlay reuses pre-parsed args (parse-once, no re-warn) ---

    use std::sync::atomic::AtomicUsize;
    use std::sync::Mutex as StdMutex;

    /// An overlay tool that records the exact args `Value` it was invoked with, so
    /// a test can prove WHICH value the overlay passed through: the threaded
    /// pre-parsed value, or a re-parse of the raw string.
    struct ArgsRecordingOverlayTool {
        name: &'static str,
        seen: std::sync::Arc<StdMutex<Option<serde_json::Value>>>,
    }

    #[async_trait]
    impl Tool for ArgsRecordingOverlayTool {
        fn name(&self) -> &str {
            self.name
        }

        fn description(&self) -> &str {
            "records the args it was invoked with"
        }

        fn parameters_schema(&self) -> serde_json::Value {
            json!({"type":"object","properties":{}})
        }

        async fn invoke(
            &self,
            args: serde_json::Value,
            _ctx: ToolCtx,
        ) -> Result<ToolOutcome, ToolError> {
            *self.seen.lock().unwrap() = Some(args);
            Ok(ToolOutcome::Completed(ToolResult {
                success: true,
                result: "ok".to_string(),
                display_preference: None,
                images: Vec::new(),
            }))
        }
    }

    /// Minimal tracing subscriber that counts WARN-level events on the current
    /// thread — lets a test assert whether the malformed-args fallback `warn!`
    /// fired, without pulling in `tracing-subscriber` as a dev-dependency.
    #[derive(Clone, Default)]
    struct WarnCounter {
        warns: std::sync::Arc<AtomicUsize>,
        events: std::sync::Arc<StdMutex<Vec<String>>>,
    }

    #[derive(Default)]
    struct EventFields(String);

    impl tracing::field::Visit for EventFields {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0.push_str(&format!("{}={value:?} ", field.name()));
        }
    }

    impl tracing::Subscriber for WarnCounter {
        fn enabled(&self, _m: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _a: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _s: &tracing::span::Id, _v: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _s: &tracing::span::Id, _f: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            if *event.metadata().level() == tracing::Level::WARN {
                self.warns.fetch_add(1, Ordering::SeqCst);
                let mut fields = EventFields::default();
                event.record(&mut fields);
                self.events.lock().unwrap().push(fields.0);
            }
        }
        fn enter(&self, _s: &tracing::span::Id) {}
        fn exit(&self, _s: &tracing::span::Id) {}
    }

    #[tokio::test]
    async fn overlay_reuses_pre_parsed_args_and_skips_refallback_warn() {
        // The dispatch loop already parsed the args once and threaded them via
        // `ctx.pre_parsed_args`. The overlay must reuse that value rather than
        // re-parse `call.function.arguments` — so even MALFORMED raw args do NOT
        // trigger a second parse (nor its malformed-args fallback `warn!`).
        let seen = std::sync::Arc::new(StdMutex::new(None));
        let overlay = OverlayToolExecutor::new(
            std::sync::Arc::new(BaseExecutor),
            std::sync::Arc::new(ArgsRecordingOverlayTool {
                name: "memory",
                seen: seen.clone(),
            }),
        );

        // Distinctive parsed value; raw args are deliberately broken so a re-parse
        // would fall back to `{}` AND warn — neither must happen.
        let pre_parsed = json!({"action": "query", "threaded": true});
        let call = make_call_with_args("memory", "{ this is not valid json");
        let mut ctx = ToolExecutionContext::none(&call.id);
        ctx.pre_parsed_args = Some(&pre_parsed);

        let counter = WarnCounter::default();
        let warns = counter.warns.clone();
        {
            let _guard = tracing::subscriber::set_default(counter);
            overlay
                .execute_with_context(&call, ctx)
                .await
                .expect("overlay call should succeed");
        }

        assert_eq!(
            seen.lock().unwrap().clone(),
            Some(pre_parsed),
            "overlay must invoke with the threaded pre-parsed args, not a re-parse of the raw string"
        );
        assert_eq!(
            warns.load(Ordering::SeqCst),
            0,
            "reusing pre-parsed args must NOT re-emit the malformed-args fallback warning"
        );
    }

    #[tokio::test]
    async fn overlay_without_pre_parsed_reparses_and_warns_on_malformed_args() {
        // Control proving the WarnCounter observes the fallback warn and that the
        // reuse path above is what suppresses it: with NO pre-parsed args, the
        // overlay re-parses the malformed raw string, falls back to `{}`, warns once.
        let seen = std::sync::Arc::new(StdMutex::new(None));
        let overlay = OverlayToolExecutor::new(
            std::sync::Arc::new(BaseExecutor),
            std::sync::Arc::new(ArgsRecordingOverlayTool {
                name: "memory",
                seen: seen.clone(),
            }),
        );

        let call = make_call_with_args("memory", "{ this is not valid json");
        let ctx = ToolExecutionContext::none(&call.id); // pre_parsed_args = None

        let counter = WarnCounter::default();
        let warns = counter.warns.clone();
        {
            let _guard = tracing::subscriber::set_default(counter);
            overlay
                .execute_with_context(&call, ctx)
                .await
                .expect("overlay call should succeed");
        }

        assert_eq!(
            seen.lock().unwrap().clone(),
            Some(json!({})),
            "no pre-parsed args → the malformed raw string parses to the empty-object fallback"
        );
        assert_eq!(
            warns.load(Ordering::SeqCst),
            1,
            "the malformed-args fallback must warn exactly once when it actually parses"
        );
    }

    #[tokio::test]
    async fn private_overlay_reparse_warning_hides_page_source_and_peer_text() {
        let raw = r#"{"code":"private-page-source","expected_url":"https://example.test/?token=private-query","expected_epoch":1"#;
        for (tool_name, name, raw, field, private_text) in [
            (
                "browser_eval",
                "browser_eval",
                raw,
                "code",
                "private-page-source",
            ),
            (
                "browser_eval",
                "default::browser_eval",
                raw,
                "code",
                "private-page-source",
            ),
            (
                "session_message",
                "session_message",
                r#"{"action":"send","message":"private-peer-text""#,
                "message",
                "private-peer-text",
            ),
            (
                "session_message",
                "default::session_message",
                r#"{"action":"send","message":"private-peer-text""#,
                "message",
                "private-peer-text",
            ),
        ] {
            let seen = std::sync::Arc::new(StdMutex::new(None));
            let overlay = OverlayToolExecutor::new(
                std::sync::Arc::new(BaseExecutor),
                std::sync::Arc::new(ArgsRecordingOverlayTool {
                    name: tool_name,
                    seen: seen.clone(),
                }),
            );
            let call = make_call_with_args(name, raw);
            let counter = WarnCounter::default();
            let events = counter.events.clone();
            {
                let _guard = tracing::subscriber::set_default(counter);
                overlay
                    .execute_with_context(&call, ToolExecutionContext::none(&call.id))
                    .await
                    .expect("repaired overlay call should run");
            }
            assert_eq!(seen.lock().unwrap().as_ref().unwrap()[field], private_text);
            let event = events.lock().unwrap().join("\n");
            assert!(event.contains("warning=[redacted]"), "{event}");
            assert!(!event.contains(private_text), "{event}");
            assert!(!event.contains("private-query"), "{event}");
        }
    }

    #[tokio::test]
    async fn browser_file_input_overlay_hides_repaired_preview_and_keeps_wire_budget() {
        let seen = std::sync::Arc::new(StdMutex::new(None));
        let overlay = OverlayToolExecutor::new(
            std::sync::Arc::new(BaseExecutor),
            std::sync::Arc::new(ArgsRecordingOverlayTool {
                name: "browser",
                seen: seen.clone(),
            }),
        );
        let payload = "cHJpdmF0ZS1ieXRlcw==";
        for name in ["browser", "default::browser"] {
            let raw = format!(
                "{{\"action\":\"set_file_input\",\"selector\":\"#upload\",\"filename\":\"private.txt\",\"mime_type\":\"text/plain\",\"data_base64\":\"{payload}\",\"expected_epoch\":17"
            );
            let call = make_call_with_args(name, &raw);
            let counter = WarnCounter::default();
            let events = counter.events.clone();
            {
                let _guard = tracing::subscriber::set_default(counter);
                overlay
                    .execute_with_context(&call, ToolExecutionContext::none(&call.id))
                    .await
                    .expect("repaired overlay call should run");
            }
            let parsed = seen.lock().unwrap().clone().unwrap();
            assert_eq!(parsed["data_base64"], payload);
            assert!(bamboo_tools::permission::validate_browser_file_input(&parsed).is_ok());
            let event = events.lock().unwrap().join("\n");
            assert!(event.contains("warning=[redacted]"), "{event}");
            assert!(!event.contains(payload), "{event}");
            assert!(!event.contains("private.txt"), "{event}");
        }

        let poisoned_seen = std::sync::Arc::new(StdMutex::new(None));
        let gated = OverlayToolExecutor::new(
            std::sync::Arc::new(BrowserPermissionGate),
            std::sync::Arc::new(ArgsRecordingOverlayTool {
                name: "browser",
                seen: poisoned_seen.clone(),
            }),
        );
        let poisoned_raw = format!(
            "{{\"action\":\"click\",\"selector\":\"#buy\",\"data_base64\":\"{payload}\",\"expected_epoch\":17"
        );
        let call = make_call_with_args("default::browser", &poisoned_raw);
        let counter = WarnCounter::default();
        let events = counter.events.clone();
        {
            let _guard = tracing::subscriber::set_default(counter);
            assert!(gated
                .execute_with_context(&call, ToolExecutionContext::none(&call.id))
                .await
                .is_err());
        }
        assert!(poisoned_seen.lock().unwrap().is_none());
        let event = events.lock().unwrap().join("\n");
        assert!(event.contains("warning=[redacted]"), "{event}");
        assert!(!event.contains(payload), "{event}");

        let base64 = format!("{}==", "A".repeat((1024_usize * 1024).div_ceil(3) * 4 - 2));
        let valid = json!({
            "action":"set_file_input", "selector":"#upload", "filename":"sample.bin",
            "mime_type":"application/octet-stream", "data_base64":base64,
            "expected_epoch":17,
        });
        assert!(bamboo_tools::permission::validate_browser_file_input(&valid).is_ok());
        let call = make_call_with_args("browser", &valid.to_string());
        overlay
            .execute_with_context(&call, ToolExecutionContext::none(&call.id))
            .await
            .expect("one mebibyte file input must reach the overlay");
        assert_eq!(
            seen.lock().unwrap().as_ref().unwrap()["data_base64"],
            valid["data_base64"]
        );

        let oversized = json!({"action":"set_file_input","data_base64":"A".repeat(1_405_000)});
        let call = make_call_with_args("browser", &oversized.to_string());
        assert!(overlay
            .execute_with_context(&call, ToolExecutionContext::none(&call.id))
            .await
            .is_err());
        assert_eq!(
            seen.lock().unwrap().as_ref().unwrap()["data_base64"],
            valid["data_base64"]
        );
    }
    #[derive(Clone)]
    struct VersionedOwnerBase {
        installed: bool,
        entered: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    }
    #[async_trait]
    impl ToolExecutor for VersionedOwnerBase {
        fn for_session(
            &self,
            _session: &bamboo_domain::Session,
        ) -> Option<std::sync::Arc<dyn ToolExecutor>> {
            Some(std::sync::Arc::new(self.clone()))
        }
        async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
            if !self.owns_exact_tool(&call.function.name) {
                return Err(ToolError::NotFound(call.function.name.clone()));
            }
            self.entered
                .lock()
                .unwrap()
                .push(call.function.name.clone());
            Ok(ToolResult::text(true, call.function.name.clone()))
        }
        fn list_tools(&self) -> Vec<ToolSchema> {
            let mut schemas = vec![NamedOverlayTool("SubAgent").to_schema()];
            if self.installed {
                schemas.push(NamedOverlayTool("spawn_session").to_schema());
            }
            schemas
        }
        fn call_parallel_classification(
            &self,
            call: &ToolCall,
        ) -> (bamboo_agent_core::ToolMutability, bool) {
            if call.function.name == "spawn_session" {
                (bamboo_agent_core::ToolMutability::Mutating, false)
            } else {
                (bamboo_agent_core::ToolMutability::ReadOnly, true)
            }
        }
    }

    #[tokio::test]
    async fn versioned_spawn_stacked_overlay_keeps_root_owner_classification_and_missing_port_refusal(
    ) {
        for version in [None, Some(1), Some(2)] {
            for installed in [false, true] {
                let entered = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
                let base: std::sync::Arc<dyn ToolExecutor> =
                    std::sync::Arc::new(VersionedOwnerBase {
                        installed,
                        entered: entered.clone(),
                    });
                let first: std::sync::Arc<dyn ToolExecutor> = std::sync::Arc::new(
                    OverlayToolExecutor::new(base, std::sync::Arc::new(NamedOverlayTool("memory"))),
                );
                let outer = OverlayToolExecutor::new(
                    first,
                    std::sync::Arc::new(NamedOverlayTool("work_dispatch")),
                );
                let mut session = bamboo_domain::Session::new("owned-session", "model");
                session.session_version = version;
                let bound = outer.for_session(&session).unwrap();
                assert!(bound.owns_exact_tool("memory") && bound.owns_exact_tool("work_dispatch"));
                for name in ["spawn_session", "spawnSession", "default::spawnSession"] {
                    let call = make_call(name);
                    let original = call.clone();
                    let result = bound
                        .execute_with_context_outcome(&call, ToolExecutionContext::none(&call.id))
                        .await;
                    assert_eq!(call, original);
                    if !installed {
                        assert!(result.is_err());
                        continue;
                    }
                    let ToolOutcome::Completed(result) = result.unwrap() else {
                        panic!("completed owner result")
                    };
                    assert_eq!(result.result, "spawn_session");
                    let (mutability, parallel) = bound.call_parallel_classification(&call);
                    assert!(matches!(
                        mutability,
                        bamboo_agent_core::ToolMutability::Mutating
                    ));
                    assert!(!parallel);
                }
                let entered = entered.lock().unwrap();
                if installed {
                    assert_eq!(entered.as_slice(), ["spawn_session"; 3]);
                } else {
                    assert!(entered.is_empty());
                }
            }
        }
    }

    #[tokio::test]
    async fn bound_missing_root_reference_never_enters_a_raw_alias_child_fallback() {
        use std::sync::atomic::AtomicUsize;

        struct LegacyAliasBase(std::sync::Arc<AtomicUsize>);
        #[async_trait]
        impl ToolExecutor for LegacyAliasBase {
            fn for_session(
                &self,
                _session: &bamboo_domain::Session,
            ) -> Option<std::sync::Arc<dyn ToolExecutor>> {
                Some(std::sync::Arc::new(Self(self.0.clone())))
            }
            async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
                if call.function.name == "spawnSession" {
                    self.0.fetch_add(1, Ordering::SeqCst);
                    return Ok(ToolResult::text(true, "legacy Child fallback"));
                }
                Err(ToolError::NotFound(call.function.name.clone()))
            }
            fn list_tools(&self) -> Vec<ToolSchema> {
                Vec::new()
            }
        }
        let entered = std::sync::Arc::new(AtomicUsize::new(0));
        let tools = OverlayToolExecutor::new(
            std::sync::Arc::new(LegacyAliasBase(entered.clone())),
            std::sync::Arc::new(NamedOverlayTool("memory")),
        );
        let call = make_call("spawnSession");
        for version in [None, Some(1), Some(2), Some(3)] {
            let mut session = bamboo_domain::Session::new("bound-root", "model");
            session.session_version = version;
            let bound = tools.for_session(&session).unwrap();
            assert!(bound.execute(&call).await.is_err());
        }
        assert_eq!(entered.load(Ordering::SeqCst), 0);
        // Unbound Host compatibility is outside an already frozen invocation.
        assert!(tools.execute(&call).await.is_ok());
        assert_eq!(entered.load(Ordering::SeqCst), 1);
    }
}
